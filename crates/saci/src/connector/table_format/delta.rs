//! Delta Lake: the log, its replay, snapshot loading, the schema codec and the
//! commit.
//!
//! saci reads reader versions 1 to 3 (column mapping by name or id, deletion
//! vectors, `timestampNtz`) and writes writer versions 1 and 2, or 7 with the
//! features `appendOnly`, `invariants`, `timestampNtz`, `deletionVectors` and
//! `vacuumProtocolCheck`. A log it cannot replay is refused by name rather
//! than read wrong.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use bytes::Bytes;
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use super::delta_dv::{DeletionVectorDescriptor, load_deletion_vector};
use super::delta_read::{
    COLUMN_ID_KEY, ColumnRename, DeltaReadPlan, MappingMode, PHYSICAL_NAME_KEY,
};
use super::{
    ColumnStats, DataFileEntry, ListedFile, StatValue, TableCommit, TableOp, TableSnapshot,
    TableStorage, blocking,
};
use crate::error::SaciError;

pub(super) use super::delta_checkpoint::maybe_checkpoint;

const LOG_DIR: &str = "_delta_log";
const LAST_CHECKPOINT: &str = "_delta_log/_last_checkpoint";

/// Reader features this reader implements.
const READER_FEATURES: &[&str] = &[
    "columnMapping",
    "deletionVectors",
    "timestampNtz",
    "vacuumProtocolCheck",
];

/// Writer features this writer can keep honest.
const WRITER_FEATURES: &[&str] = &[
    "appendOnly",
    "invariants",
    "timestampNtz",
    "deletionVectors",
    "vacuumProtocolCheck",
];

// ── Actions ───────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Protocol {
    pub min_reader_version: u32,
    pub min_writer_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reader_features: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_features: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct Format {
    pub provider: String,
    #[serde(default)]
    pub options: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct MetaData {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub format: Format,
    pub schema_string: String,
    #[serde(default)]
    pub partition_columns: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_time: Option<i64>,
    #[serde(default)]
    pub configuration: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Add {
    pub path: String,
    #[serde(default)]
    pub partition_values: BTreeMap<String, Option<String>>,
    #[serde(default)]
    pub size: u64,
    #[serde(default)]
    pub modification_time: i64,
    #[serde(default)]
    pub stats: Option<String>,
    #[serde(default)]
    pub deletion_vector: Option<DeletionVectorDescriptor>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Remove {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletion_timestamp: Option<i64>,
    #[serde(default)]
    pub data_change: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extended_file_metadata: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_values: Option<BTreeMap<String, Option<String>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletion_vector: Option<DeletionVectorDescriptor>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Txn {
    pub app_id: String,
    pub version: i64,
}

/// One line of a commit file. Every key the reader does not use is ignored.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Action {
    pub protocol: Option<Protocol>,
    pub meta_data: Option<MetaData>,
    pub add: Option<Add>,
    pub remove: Option<Remove>,
    pub txn: Option<Txn>,
    pub checkpoint_metadata: Option<Json>,
    pub sidecar: Option<Json>,
}

// ── Paths ─────────────────────────────────────────────────────────────────

/// Percent-encode a table-relative path for `add.path`: every byte outside
/// `[A-Za-z0-9/._~=-]` becomes `%XX`.
pub(super) fn uri_encode(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for &b in path.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'_' | b'~' | b'=' | b'-') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Decode a percent-encoded `add.path`, refusing an absolute one.
pub(super) fn uri_decode(path: &str) -> Result<String, SaciError> {
    let absolute = path.starts_with('/')
        || path.split_once(':').is_some_and(|(scheme, _)| {
            !scheme.is_empty()
                && scheme.starts_with(|c: char| c.is_ascii_alphabetic())
                && scheme
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-'))
        });
    if absolute {
        return Err(SaciError::generic(format!(
            "delta: absolute add.path '{path}' is not supported"
        )));
    }
    let bytes = path.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Some(byte) = path
                .get(i + 1..i + 3)
                .and_then(|h| u8::from_str_radix(h, 16).ok())
        {
            out.push(byte);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out)
        .map_err(|_| SaciError::generic(format!("delta: add.path '{path}' is not valid UTF-8")))
}

fn commit_path(version: u64) -> String {
    format!("{LOG_DIR}/{version:020}.json")
}

/// What one file in `_delta_log` is.
enum LogFile {
    Commit(u64),
    /// A classic checkpoint: a whole file, or one `part` of `of` parts.
    Checkpoint {
        version: u64,
        part: Option<(u32, u32)>,
    },
    /// A UUID-named (V2) checkpoint.
    V2Checkpoint,
    Other,
}

fn parse_log_name(rel_path: &str) -> LogFile {
    let name = rel_path.rsplit('/').next().unwrap_or(rel_path);
    if name.len() < 21 || !name.is_char_boundary(20) {
        return LogFile::Other;
    }
    let (digits, rest) = name.split_at(20);
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return LogFile::Other;
    }
    let Ok(version) = digits.parse::<u64>() else {
        return LogFile::Other;
    };
    if rest == ".json" {
        return LogFile::Commit(version);
    }
    let Some(tail) = rest.strip_prefix(".checkpoint.") else {
        return LogFile::Other;
    };
    if tail == "parquet" {
        return LogFile::Checkpoint {
            version,
            part: None,
        };
    }
    let fields: Vec<&str> = tail.split('.').collect();
    match fields.as_slice() {
        [part, total, "parquet"]
            if part.len() == 10
                && total.len() == 10
                && part
                    .bytes()
                    .chain(total.bytes())
                    .all(|b| b.is_ascii_digit()) =>
        {
            match (part.parse(), total.parse()) {
                (Ok(p), Ok(t)) => LogFile::Checkpoint {
                    version,
                    part: Some((p, t)),
                },
                _ => LogFile::Other,
            }
        }
        [_, "json" | "parquet"] => LogFile::V2Checkpoint,
        _ => LogFile::Other,
    }
}

fn unsupported_v2() -> SaciError {
    SaciError::generic("delta: reader feature 'v2Checkpoint' is not supported")
}

/// The checkpoint files of one version.
#[derive(Default)]
struct CheckpointSet {
    whole: bool,
    /// `(total, part numbers seen)` of multi-part checkpoints, by total.
    parts: HashMap<u32, Vec<u32>>,
}

impl CheckpointSet {
    fn complete(&self) -> bool {
        self.whole
            || self
                .parts
                .iter()
                .any(|(total, seen)| seen.len() == *total as usize)
    }

    /// The paths of the complete set, in part order.
    fn files(&self, version: u64) -> Vec<String> {
        if self.whole {
            return vec![format!("{LOG_DIR}/{version:020}.checkpoint.parquet")];
        }
        let total = self
            .parts
            .iter()
            .find(|(total, seen)| seen.len() == **total as usize)
            .map_or(0, |(total, _)| *total);
        (1..=total)
            .map(|p| format!("{LOG_DIR}/{version:020}.checkpoint.{p:010}.{total:010}.parquet"))
            .collect()
    }
}

/// A parsed `_delta_log` listing.
struct Log {
    /// Commit file by version.
    commits: BTreeMap<u64, ListedFile>,
    checkpoints: BTreeMap<u64, CheckpointSet>,
}

impl Log {
    fn parse(listing: Vec<ListedFile>) -> Result<Self, SaciError> {
        let mut log = Self {
            commits: BTreeMap::new(),
            checkpoints: BTreeMap::new(),
        };
        for file in listing {
            match parse_log_name(&file.path) {
                LogFile::Commit(v) => {
                    log.commits.insert(v, file);
                }
                LogFile::Checkpoint { version, part } => {
                    let set = log.checkpoints.entry(version).or_default();
                    match part {
                        None => set.whole = true,
                        Some((p, total)) => {
                            let seen = set.parts.entry(total).or_default();
                            if !seen.contains(&p) {
                                seen.push(p);
                            }
                        }
                    }
                }
                LogFile::V2Checkpoint => return Err(unsupported_v2()),
                LogFile::Other => {}
            }
        }
        Ok(log)
    }

    fn latest(&self) -> Option<u64> {
        let commit = self.commits.keys().next_back().copied();
        let cp = self.checkpoints.keys().next_back().copied();
        commit.max(cp)
    }

    fn has_version(&self, v: u64) -> bool {
        self.commits.contains_key(&v) || self.checkpoints.contains_key(&v)
    }

    /// The newest complete checkpoint at or below `target`.
    fn checkpoint_at_or_below(&self, target: u64) -> Option<(u64, Vec<String>)> {
        self.checkpoints
            .range(..=target)
            .rev()
            .find(|(_, set)| set.complete())
            .map(|(v, set)| (*v, set.files(*v)))
    }
}

// ── Schema codec ──────────────────────────────────────────────────────────

/// The Delta JSON type of an Arrow type.
fn to_delta_type(dt: &DataType) -> Result<Json, SaciError> {
    let name = |s: &str| Ok(Json::String(s.to_string()));
    match dt {
        DataType::Boolean => name("boolean"),
        DataType::Int8 => name("byte"),
        DataType::Int16 => name("short"),
        DataType::Int32 => name("integer"),
        DataType::Int64 => name("long"),
        DataType::Float32 => name("float"),
        DataType::Float64 => name("double"),
        DataType::Utf8 | DataType::LargeUtf8 => name("string"),
        DataType::Binary | DataType::LargeBinary => name("binary"),
        DataType::Date32 => name("date"),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => name("timestamp"),
        DataType::Timestamp(TimeUnit::Microsecond, None) => name("timestamp_ntz"),
        DataType::Decimal128(p, s) if *p <= 38 => name(&format!("decimal({p},{s})")),
        DataType::List(item) | DataType::LargeList(item) => Ok(serde_json::json!({
            "type": "array",
            "elementType": to_delta_type(item.data_type())?,
            "containsNull": item.is_nullable(),
        })),
        DataType::Map(entries, _) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Err(no_equivalent(dt));
            };
            let [key, value] = kv.as_ref() else {
                return Err(no_equivalent(dt));
            };
            Ok(serde_json::json!({
                "type": "map",
                "keyType": to_delta_type(key.data_type())?,
                "valueType": to_delta_type(value.data_type())?,
                "valueContainsNull": value.is_nullable(),
            }))
        }
        DataType::Struct(fields) => Ok(serde_json::json!({
            "type": "struct",
            "fields": fields_to_json(fields)?,
        })),
        other => Err(no_equivalent(other)),
    }
}

fn no_equivalent(dt: &DataType) -> SaciError {
    SaciError::configuration(format!(
        "table schema: Arrow type {dt} has no Delta Lake equivalent"
    ))
}

fn fields_to_json(fields: &Fields) -> Result<Vec<Json>, SaciError> {
    fields
        .iter()
        .map(|f| {
            let metadata: serde_json::Map<String, Json> = f
                .metadata()
                .iter()
                .map(|(k, v)| (k.clone(), Json::String(v.clone())))
                .collect();
            Ok(serde_json::json!({
                "name": f.name(),
                "type": to_delta_type(f.data_type())?,
                "nullable": f.is_nullable(),
                "metadata": metadata,
            }))
        })
        .collect()
}

/// The `schemaString` of `schema`.
pub(super) fn schema_to_string(schema: &Schema) -> Result<String, SaciError> {
    let doc = serde_json::json!({
        "type": "struct",
        "fields": fields_to_json(schema.fields())?,
    });
    serde_json::to_string(&doc)
        .map_err(|e| SaciError::generic(format!("table schema serialize: {e}")))
}

fn from_delta_type(ty: &Json) -> Result<DataType, SaciError> {
    if let Some(s) = ty.as_str() {
        return match s {
            "boolean" => Ok(DataType::Boolean),
            "byte" => Ok(DataType::Int8),
            "short" => Ok(DataType::Int16),
            "integer" => Ok(DataType::Int32),
            "long" => Ok(DataType::Int64),
            "float" => Ok(DataType::Float32),
            "double" => Ok(DataType::Float64),
            "string" => Ok(DataType::Utf8),
            "binary" => Ok(DataType::Binary),
            "date" => Ok(DataType::Date32),
            "timestamp" => Ok(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some("UTC".into()),
            )),
            "timestamp_ntz" => Ok(DataType::Timestamp(TimeUnit::Microsecond, None)),
            "decimal" => Ok(DataType::Decimal128(10, 0)),
            "void" | "variant" => Err(SaciError::generic(format!(
                "delta: column type '{s}' is not supported"
            ))),
            other if other.starts_with("decimal(") && other.ends_with(')') => {
                let (p, scale) = other[8..other.len() - 1].split_once(',').ok_or_else(|| {
                    SaciError::generic(format!("table schema: invalid decimal type '{other}'"))
                })?;
                let p: u8 = p.trim().parse().map_err(|_| {
                    SaciError::generic(format!(
                        "table schema: invalid decimal precision in '{other}'"
                    ))
                })?;
                let scale: i8 = scale.trim().parse().map_err(|_| {
                    SaciError::generic(format!("table schema: invalid decimal scale in '{other}'"))
                })?;
                if p == 0 || p > 38 {
                    return Err(SaciError::generic(format!(
                        "delta: decimal precision {p} is not supported"
                    )));
                }
                Ok(DataType::Decimal128(p, scale))
            }
            other => Err(SaciError::generic(format!(
                "table schema: unsupported type '{other}'"
            ))),
        };
    }
    let obj = ty
        .as_object()
        .ok_or_else(|| SaciError::generic(format!("table schema: invalid type descriptor {ty}")))?;
    let missing = |what: &str| SaciError::generic(format!("table schema: {what}"));
    match obj.get("type").and_then(Json::as_str) {
        Some("array") => {
            let elem = obj
                .get("elementType")
                .ok_or_else(|| missing("array missing elementType"))?;
            let nullable = obj
                .get("containsNull")
                .and_then(Json::as_bool)
                .unwrap_or(true);
            Ok(DataType::List(Arc::new(Field::new(
                "item",
                from_delta_type(elem)?,
                nullable,
            ))))
        }
        Some("map") => {
            let key = obj
                .get("keyType")
                .ok_or_else(|| missing("map missing keyType"))?;
            let value = obj
                .get("valueType")
                .ok_or_else(|| missing("map missing valueType"))?;
            let nullable = obj
                .get("valueContainsNull")
                .and_then(Json::as_bool)
                .unwrap_or(true);
            let entries = Field::new(
                "key_value",
                DataType::Struct(Fields::from(vec![
                    Field::new("key", from_delta_type(key)?, false),
                    Field::new("value", from_delta_type(value)?, nullable),
                ])),
                false,
            );
            Ok(DataType::Map(Arc::new(entries), false))
        }
        Some("struct") => {
            let fields = obj
                .get("fields")
                .and_then(Json::as_array)
                .ok_or_else(|| missing("struct missing 'fields' array"))?;
            Ok(DataType::Struct(Fields::from(fields_from_json(fields)?)))
        }
        _ => Err(SaciError::generic(format!(
            "table schema: invalid type descriptor {ty}"
        ))),
    }
}

/// Arrow fields of a Delta `fields` array. Field metadata becomes Arrow
/// metadata strings, minus the column-mapping keys, which describe where a
/// column lives rather than what it is.
fn fields_from_json(fields: &[Json]) -> Result<Vec<Field>, SaciError> {
    fields
        .iter()
        .map(|f| {
            let name = f
                .get("name")
                .and_then(Json::as_str)
                .ok_or_else(|| SaciError::generic("table schema field missing 'name'"))?;
            let ty = f
                .get("type")
                .ok_or_else(|| SaciError::generic("table schema field missing 'type'"))?;
            let nullable = f.get("nullable").and_then(Json::as_bool).unwrap_or(true);
            let metadata: HashMap<String, String> = f
                .get("metadata")
                .and_then(Json::as_object)
                .map(|m| {
                    m.iter()
                        .filter(|(k, _)| {
                            k.as_str() != COLUMN_ID_KEY && k.as_str() != PHYSICAL_NAME_KEY
                        })
                        .map(|(k, v)| {
                            let text = v.as_str().map_or_else(|| v.to_string(), str::to_string);
                            (k.clone(), text)
                        })
                        .collect()
                })
                .unwrap_or_default();
            Ok(Field::new(name, from_delta_type(ty)?, nullable).with_metadata(metadata))
        })
        .collect()
}

/// The logical Arrow schema of a `schemaString` and, when `mode` maps columns,
/// the tree that finds them in a file.
fn parse_schema(
    schema_string: &str,
    mode: Option<MappingMode>,
) -> Result<(Arc<Schema>, Option<Arc<ColumnRename>>), SaciError> {
    let doc: Json = serde_json::from_str(schema_string)
        .map_err(|e| SaciError::generic(format!("table schema parse: {e}")))?;
    let fields = doc
        .get("fields")
        .and_then(Json::as_array)
        .ok_or_else(|| SaciError::generic("table schema missing 'fields' array"))?;
    let schema = Arc::new(Schema::new(fields_from_json(fields)?));
    let rename = mode
        .map(|m| ColumnRename::from_fields(m, fields).map(Arc::new))
        .transpose()?;
    Ok((schema, rename))
}

/// Refuse a schema or partitioning the Delta writer cannot represent.
pub(super) fn validate_schema(
    what: &str,
    schema: &Schema,
    partition_by: &[String],
) -> Result<(), SaciError> {
    for field in schema.fields() {
        to_delta_type(field.data_type())?;
    }
    for col in partition_by {
        let field = schema.field_with_name(col).map_err(|_| {
            SaciError::configuration(format!(
                "{what}: partition_by column '{col}' does not exist in declared schema"
            ))
        })?;
        // For these types Arrow's text is the Delta partition serialization.
        let ok = matches!(
            field.data_type(),
            DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Boolean
                | DataType::Date32
        );
        if !ok {
            return Err(SaciError::configuration(format!(
                "{what}: table_format kind=\"delta\" cannot partition by column '{col}' of type {}; use a string, integer, boolean or date column",
                field.data_type()
            )));
        }
    }
    Ok(())
}

fn has_timestamp_ntz(dt: &DataType) -> bool {
    match dt {
        DataType::Timestamp(_, None) => true,
        DataType::List(f) | DataType::LargeList(f) => has_timestamp_ntz(f.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| has_timestamp_ntz(f.data_type())),
        DataType::Map(entries, _) => has_timestamp_ntz(entries.data_type()),
        _ => false,
    }
}

// ── Statistics ────────────────────────────────────────────────────────────

fn epoch_date() -> NaiveDate {
    NaiveDate::from_ymd_opt(1970, 1, 1).expect("1970-01-01 is a date")
}

fn pow10(scale: i8) -> Option<i128> {
    u32::try_from(scale)
        .ok()
        .and_then(|s| 10i128.checked_pow(s))
}

/// A decimal bound read from a JSON number. A number with up to 15 digits is
/// exact as a float; a longer one is widened so it stays a bound.
fn decimal_from_json(v: &Json, precision: u8, scale: i8, is_upper: bool) -> Option<i128> {
    let unit = pow10(scale)?;
    if let Some(i) = v.as_i64() {
        return i128::from(i).checked_mul(unit);
    }
    let scaled = v.as_f64()? * unit as f64;
    if !scaled.is_finite() {
        return None;
    }
    if precision <= 15 {
        return Some(scaled.round() as i128);
    }
    let margin = (scaled.abs() * 4e-16).ceil() as i128 + 1;
    Some(if is_upper {
        scaled.ceil() as i128 + margin
    } else {
        scaled.floor() as i128 - margin
    })
}

fn json_to_stat(v: &Json, dt: &DataType, is_upper: bool) -> Option<StatValue> {
    match dt {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => v
            .as_i64()
            .or_else(|| v.as_f64().filter(|f| f.fract() == 0.0).map(|f| f as i64))
            .map(StatValue::Int),
        DataType::Date32 => {
            let date = NaiveDate::parse_from_str(v.as_str()?, "%Y-%m-%d").ok()?;
            Some(StatValue::Int(
                date.signed_duration_since(epoch_date()).num_days(),
            ))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let text = v.as_str()?;
            let micros = DateTime::parse_from_rfc3339(text)
                .map(|d| d.timestamp_micros())
                .or_else(|_| {
                    NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f")
                        .map(|d| d.and_utc().timestamp_micros())
                })
                .ok()?;
            // Writers keep milliseconds, so the maximum may sit up to 999 µs below the data.
            Some(StatValue::Int(if is_upper { micros + 999 } else { micros }))
        }
        DataType::Float32 | DataType::Float64 => v.as_f64().map(StatValue::Float),
        DataType::Decimal128(p, s) => {
            decimal_from_json(v, *p, *s, is_upper).map(StatValue::Decimal)
        }
        DataType::Utf8 | DataType::LargeUtf8 => v.as_str().map(|s| StatValue::Utf8(s.to_string())),
        _ => None,
    }
}

/// `numRecords` and the typed per-column statistics of an `add.stats` string.
fn parse_stats(
    raw: &str,
    schema: &Schema,
    rename: Option<&ColumnRename>,
) -> Option<(u64, BTreeMap<String, ColumnStats>)> {
    let doc: Json = serde_json::from_str(raw).ok()?;
    let rows = doc.get("numRecords").and_then(Json::as_u64).unwrap_or(0);
    let mut columns = BTreeMap::new();
    for field in schema.fields() {
        let key = rename
            .and_then(|r| r.physical(field.name()))
            .unwrap_or(field.name());
        let lookup = |section: &str| doc.get(section).and_then(|m| m.get(key));
        let lower = lookup("minValues").and_then(|v| json_to_stat(v, field.data_type(), false));
        let upper = lookup("maxValues").and_then(|v| json_to_stat(v, field.data_type(), true));
        let nulls = lookup("nullCount").and_then(Json::as_u64);
        if lower.is_none() && upper.is_none() && nulls.is_none() {
            continue;
        }
        columns.insert(
            field.name().clone(),
            ColumnStats {
                null_count: nulls.unwrap_or(0),
                nan_count: None,
                lower,
                upper,
            },
        );
    }
    Some((rows, columns))
}

fn decimal_to_json(v: i128, scale: i8) -> String {
    let Some(unit) = pow10(scale).filter(|u| *u > 1) else {
        return v.to_string();
    };
    let digits = v.unsigned_abs();
    let unit = unit as u128;
    format!(
        "{}{}.{:0width$}",
        if v < 0 { "-" } else { "" },
        digits / unit,
        digits % unit,
        width = scale as usize
    )
}

/// A timestamp bound as ISO-8601 to the millisecond: a minimum rounds down and
/// a maximum up, so both still bound the data.
fn timestamp_bound(value: i64, unit: TimeUnit, tz: bool, is_upper: bool) -> Option<String> {
    let micros = match unit {
        TimeUnit::Second => value.checked_mul(1_000_000)?,
        TimeUnit::Millisecond => value.checked_mul(1_000)?,
        TimeUnit::Microsecond => value,
        TimeUnit::Nanosecond => {
            if is_upper {
                value.div_euclid(1_000) + i64::from(value.rem_euclid(1_000) != 0)
            } else {
                value.div_euclid(1_000)
            }
        }
    };
    let millis = if is_upper {
        micros.div_euclid(1_000) + i64::from(micros.rem_euclid(1_000) != 0)
    } else {
        micros.div_euclid(1_000)
    };
    let when = DateTime::<Utc>::from_timestamp_millis(millis)?;
    Some(if tz {
        when.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
    } else {
        when.naive_utc().format("%Y-%m-%dT%H:%M:%S%.3f").to_string()
    })
}

/// A bound as the JSON fragment `add.stats` carries for a column of type `dt`.
fn stat_json(v: &StatValue, dt: &DataType, is_upper: bool) -> Option<String> {
    match (v, dt) {
        (StatValue::Int(i), DataType::Date32) => {
            let date = epoch_date().checked_add_signed(chrono::Duration::try_days(*i)?)?;
            Some(Json::String(date.format("%Y-%m-%d").to_string()).to_string())
        }
        (StatValue::Int(i), DataType::Timestamp(unit, tz)) => {
            timestamp_bound(*i, *unit, tz.is_some(), is_upper).map(|t| Json::String(t).to_string())
        }
        (StatValue::Int(i), _) => Some(i.to_string()),
        (StatValue::Float(f), _) => f.is_finite().then(|| f.to_string()),
        (StatValue::Decimal(d), DataType::Decimal128(_, s)) => Some(decimal_to_json(*d, *s)),
        (StatValue::Utf8(s), _) => Some(Json::String(s.clone()).to_string()),
        _ => None,
    }
}

/// The `add.stats` string of `entry`: the text it was read with, or the typed
/// statistics rendered in the forms Delta defines.
pub(super) fn render_stats(entry: &DataFileEntry, schema: &Schema) -> String {
    if let Some(raw) = &entry.raw_stats {
        return raw.clone();
    }
    let section = |upper: bool| {
        let items: Vec<String> = entry
            .columns
            .iter()
            .filter_map(|(name, stats)| {
                let field = schema.field_with_name(name).ok()?;
                let bound = if upper { &stats.upper } else { &stats.lower };
                let text = stat_json(bound.as_ref()?, field.data_type(), upper)?;
                Some(format!("{}:{text}", Json::String(name.clone())))
            })
            .collect();
        format!("{{{}}}", items.join(","))
    };
    let nulls: Vec<String> = entry
        .columns
        .iter()
        .map(|(name, s)| format!("{}:{}", Json::String(name.clone()), s.null_count))
        .collect();
    format!(
        "{{\"numRecords\":{},\"tightBounds\":true,\"minValues\":{},\"maxValues\":{},\"nullCount\":{{{}}}}}",
        entry.num_records,
        section(false),
        section(true),
        nulls.join(",")
    )
}

// ── Replay ────────────────────────────────────────────────────────────────

/// A file in the log: its decoded path and the id of its deletion vector.
type ReplayKey = (String, String);

fn replay_key(path: &str, dv: Option<&DeletionVectorDescriptor>) -> ReplayKey {
    (
        path.to_string(),
        dv.map(DeletionVectorDescriptor::unique_id)
            .unwrap_or_default(),
    )
}

/// What a snapshot keeps of the log beyond the active files.
#[derive(Debug, Clone)]
pub(crate) struct DeltaState {
    pub(super) protocol: Protocol,
    pub(super) metadata: MetaData,
    pub(super) rename: Option<Arc<ColumnRename>>,
    /// Files removed and not yet expired, for the next checkpoint.
    pub(super) removes: BTreeMap<ReplayKey, Remove>,
    /// `txn` actions: the latest version per application.
    pub(super) txns: BTreeMap<String, i64>,
    /// Data file modification times by decoded path.
    pub(super) mod_times: HashMap<String, i64>,
}

struct Replay {
    protocol: Option<Protocol>,
    metadata: Option<MetaData>,
    schema: Option<Arc<Schema>>,
    rename: Option<Arc<ColumnRename>>,
    files: HashMap<ReplayKey, DataFileEntry>,
    removes: BTreeMap<ReplayKey, Remove>,
    txns: BTreeMap<String, i64>,
    mod_times: HashMap<String, i64>,
}

fn mapping_mode(config: &BTreeMap<String, String>) -> Result<Option<MappingMode>, SaciError> {
    match config.get("delta.columnMapping.mode").map(String::as_str) {
        None | Some("none") => Ok(None),
        Some("name") => Ok(Some(MappingMode::Name)),
        Some("id") => Ok(Some(MappingMode::Id)),
        Some(other) => Err(SaciError::generic(format!(
            "delta: column mapping mode '{other}' is not supported"
        ))),
    }
}

/// Refuse a protocol this reader cannot honour.
fn check_readable(protocol: &Protocol) -> Result<(), SaciError> {
    if protocol.min_reader_version > 3 {
        return Err(SaciError::generic(format!(
            "delta: minReaderVersion {} is not supported",
            protocol.min_reader_version
        )));
    }
    if protocol.min_reader_version >= 3 {
        for feature in protocol.reader_features.iter().flatten() {
            if feature == "v2Checkpoint" {
                return Err(unsupported_v2());
            }
            if !READER_FEATURES.contains(&feature.as_str()) {
                return Err(SaciError::generic(format!(
                    "delta: reader feature '{feature}' is not supported"
                )));
            }
        }
    }
    Ok(())
}

impl Replay {
    fn empty() -> Self {
        Self {
            protocol: None,
            metadata: None,
            schema: None,
            rename: None,
            files: HashMap::new(),
            removes: BTreeMap::new(),
            txns: BTreeMap::new(),
            mod_times: HashMap::new(),
        }
    }

    /// Continue from an earlier snapshot of the same table.
    fn from_snapshot(snapshot: TableSnapshot) -> Result<Self, SaciError> {
        let state = snapshot
            .delta
            .ok_or_else(|| SaciError::generic("delta: cached snapshot carries no log state"))?;
        let state = Arc::try_unwrap(state).unwrap_or_else(|shared| (*shared).clone());
        let files = snapshot
            .files
            .into_iter()
            .map(|e| (replay_key(&e.path, e.deletion_vector.as_ref()), e))
            .collect();
        Ok(Self {
            protocol: Some(state.protocol),
            metadata: Some(state.metadata),
            schema: snapshot.schema,
            rename: state.rename,
            files,
            removes: state.removes,
            txns: state.txns,
            mod_times: state.mod_times,
        })
    }

    fn set_metadata(&mut self, metadata: MetaData) -> Result<(), SaciError> {
        let mode = mapping_mode(&metadata.configuration)?;
        let (schema, rename) = parse_schema(&metadata.schema_string, mode)?;
        self.schema = Some(schema);
        self.rename = rename;
        self.metadata = Some(metadata);
        Ok(())
    }

    /// Apply the actions of one commit or checkpoint. Protocol and metadata
    /// come first, so a file's partition and statistics keys are read with the
    /// column names of its own version.
    fn apply(&mut self, actions: Vec<Action>) -> Result<(), SaciError> {
        for action in &actions {
            if action.checkpoint_metadata.is_some() || action.sidecar.is_some() {
                return Err(unsupported_v2());
            }
        }
        let mut rest = Vec::with_capacity(actions.len());
        for action in actions {
            if let Some(p) = action.protocol {
                self.protocol = Some(p);
            }
            if let Some(m) = action.meta_data {
                self.set_metadata(m)?;
            }
            rest.push((action.txn, action.remove, action.add));
        }
        for (txn, remove, add) in rest {
            if let Some(t) = txn {
                self.txns.insert(t.app_id, t.version);
            }
            if let Some(r) = remove {
                let key = replay_key(&uri_decode(&r.path)?, r.deletion_vector.as_ref());
                self.files.remove(&key);
                self.removes.insert(key, r);
            }
            if let Some(a) = add {
                self.add(a)?;
            }
        }
        Ok(())
    }

    fn add(&mut self, add: Add) -> Result<(), SaciError> {
        let path = uri_decode(&add.path)?;
        let key = replay_key(&path, add.deletion_vector.as_ref());
        let rename = self.rename.as_deref();
        let partition_values = add
            .partition_values
            .into_iter()
            .map(|(k, v)| {
                (
                    rename.and_then(|r| r.logical(&k)).map_or(k, str::to_string),
                    v,
                )
            })
            .collect();
        self.removes.remove(&key);
        self.mod_times.insert(path.clone(), add.modification_time);
        self.files.insert(
            key,
            DataFileEntry {
                path,
                size: add.size,
                num_records: 0,
                partition_values,
                columns: BTreeMap::new(),
                deletion_vector: add.deletion_vector,
                raw_stats: add.stats,
            },
        );
        Ok(())
    }

    fn finish(mut self, version: u64) -> Result<TableSnapshot, SaciError> {
        let protocol = self
            .protocol
            .ok_or_else(|| SaciError::generic("delta: log has no protocol action"))?;
        let metadata = self
            .metadata
            .ok_or_else(|| SaciError::generic("delta: log has no metaData action"))?;
        let schema = self
            .schema
            .ok_or_else(|| SaciError::generic("delta: log has no table schema"))?;
        check_readable(&protocol)?;
        let rename = self.rename;
        for entry in self.files.values_mut() {
            if entry.columns.is_empty()
                && let Some(raw) = &entry.raw_stats
                && let Some((rows, columns)) = parse_stats(raw, &schema, rename.as_deref())
            {
                entry.num_records = rows;
                entry.columns = columns;
            }
        }
        let mut files: Vec<DataFileEntry> = self.files.into_values().collect();
        files.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(TableSnapshot {
            version: Some(version),
            schema: Some(schema),
            partition_columns: metadata.partition_columns.clone(),
            files,
            table_id: Some(metadata.id.clone()),
            delta: Some(Arc::new(DeltaState {
                protocol,
                metadata,
                rename,
                removes: self.removes,
                txns: self.txns,
                mod_times: self.mod_times,
            })),
            iceberg: None,
        })
    }
}

fn parse_commit(version: u64, bytes: &Bytes) -> Result<Vec<Action>, SaciError> {
    let text = std::str::from_utf8(bytes)
        .map_err(|e| SaciError::generic(format!("delta log {version} utf8: {e}")))?;
    text.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|line| {
            serde_json::from_str::<Action>(line)
                .map_err(|e| SaciError::generic(format!("delta log {version} parse: {e}")))
        })
        .collect()
}

// ── Loading ───────────────────────────────────────────────────────────────

fn empty_snapshot() -> TableSnapshot {
    TableSnapshot {
        version: None,
        schema: None,
        partition_columns: Vec::new(),
        files: Vec::new(),
        table_id: None,
        delta: None,
        iceberg: None,
    }
}

/// Load a snapshot: the latest, or `version`, or the one in force at
/// `timestamp_as_of`. With `cached`, an earlier snapshot of the same table, the
/// latest is built by replaying only the commits after it.
pub(super) async fn load_snapshot(
    storage: &dyn TableStorage,
    version: Option<u64>,
    timestamp_as_of: Option<i64>,
    cached: Option<TableSnapshot>,
) -> Result<TableSnapshot, SaciError> {
    if let Some(cached) = cached
        && version.is_none()
        && timestamp_as_of.is_none()
        && cached.delta.is_some()
        && cached.version.is_some()
    {
        return load_incremental(storage, cached).await;
    }
    load_full(storage, version, timestamp_as_of).await
}

async fn load_incremental(
    storage: &dyn TableStorage,
    cached: TableSnapshot,
) -> Result<TableSnapshot, SaciError> {
    let Some(have) = cached.version else {
        return load_full(storage, None, None).await;
    };
    let listing = storage.list_from(LOG_DIR, &commit_path(have)).await?;
    let mut versions: Vec<u64> = listing
        .iter()
        .filter_map(|f| match parse_log_name(&f.path) {
            LogFile::Commit(v) if v > have => Some(v),
            _ => None,
        })
        .collect();
    versions.sort_unstable();
    if versions.is_empty() {
        return Ok(cached);
    }
    let contiguous = versions
        .iter()
        .enumerate()
        .all(|(i, v)| *v == have + 1 + i as u64);
    if !contiguous {
        return load_full(storage, None, None).await;
    }
    let texts = fetch_commits(storage, &versions).await?;
    let last = *versions.last().unwrap_or(&have);
    blocking(move || {
        let mut replay = Replay::from_snapshot(cached)?;
        for (v, bytes) in versions.iter().zip(&texts) {
            replay.apply(parse_commit(*v, bytes)?)?;
        }
        replay.finish(last)
    })
    .await
}

/// GET every path, `width` requests in flight at all times, in order. The
/// futures are the trait's boxed ones, built before the stream sees them: an
/// async closure over `&dyn TableStorage` defeats `Send` inference in the
/// `Source`/`Sink` futures that await this.
pub(super) async fn get_many(
    storage: &dyn TableStorage,
    paths: &[String],
    width: usize,
) -> Result<Vec<Option<Bytes>>, SaciError> {
    use futures_util::stream::{self, StreamExt as _, TryStreamExt as _};

    let gets: Vec<_> = paths.iter().map(|p| storage.get_bytes(p)).collect();
    stream::iter(gets)
        .buffered(width.max(1))
        .try_collect()
        .await
}

async fn fetch_commits(
    storage: &dyn TableStorage,
    versions: &[u64],
) -> Result<Vec<Bytes>, SaciError> {
    let paths: Vec<String> = versions.iter().map(|v| commit_path(*v)).collect();
    get_many(storage, &paths, 8)
        .await?
        .into_iter()
        .zip(versions)
        .map(|(bytes, v)| {
            bytes.ok_or_else(|| SaciError::generic(format!("delta: log is missing version {v}")))
        })
        .collect()
}

/// The version `_last_checkpoint` names, when it is a plain checkpoint hint.
async fn read_hint(storage: &dyn TableStorage) -> Result<Option<u64>, SaciError> {
    let Some(raw) = storage.get_bytes(LAST_CHECKPOINT).await? else {
        return Ok(None);
    };
    let Ok(doc) = serde_json::from_slice::<Json>(&raw) else {
        return Ok(None);
    };
    if doc.get("v2Checkpoint").is_some() {
        return Err(unsupported_v2());
    }
    Ok(doc.get("version").and_then(Json::as_u64))
}

async fn load_full(
    storage: &dyn TableStorage,
    version: Option<u64>,
    timestamp_as_of: Option<i64>,
) -> Result<TableSnapshot, SaciError> {
    // `_last_checkpoint` is a hint: one GET lets the listing start at the
    // checkpoint instead of at version 0. A time-travel by timestamp needs
    // every commit's modification time, so it lists everything.
    let mut log = None;
    if timestamp_as_of.is_none()
        && let Some(hint) = read_hint(storage).await?
        && version.is_none_or(|v| hint <= v)
    {
        let listing = storage
            .list_from(LOG_DIR, &format!("{LOG_DIR}/{hint:020}"))
            .await?;
        let parsed = Log::parse(listing)?;
        if parsed
            .checkpoints
            .get(&hint)
            .is_some_and(CheckpointSet::complete)
        {
            log = Some(parsed);
        }
    }
    let log = match log {
        Some(log) => log,
        None => Log::parse(storage.list_prefix(LOG_DIR).await?)?,
    };

    let Some(latest) = log.latest() else {
        if version.is_some() || timestamp_as_of.is_some() {
            return Err(SaciError::configuration(
                "delta: table has no committed versions",
            ));
        }
        return Ok(empty_snapshot());
    };
    // A commit file time at or before `ts` picks a first candidate. Missing one
    // is not final: a table with in-commit timestamps resolves `ts` by those.
    let mut mtime_missed = false;
    let mut target = match (version, timestamp_as_of) {
        (Some(v), _) => {
            if !log.has_version(v) {
                return Err(SaciError::configuration(format!(
                    "delta: requested version {v} does not exist"
                )));
            }
            v
        }
        (None, Some(ts)) => by_mtime(&log, ts).unwrap_or_else(|_| {
            mtime_missed = true;
            latest
        }),
        (None, None) => latest,
    };
    let mut snapshot = assemble(storage, &log, target).await?;
    if let Some(ts) = timestamp_as_of {
        let adjusted =
            adjust_for_in_commit_timestamps(storage, &log, &snapshot, ts, latest, mtime_missed)
                .await?;
        if adjusted != target {
            target = adjusted;
            snapshot = assemble(storage, &log, target).await?;
        }
    }
    Ok(snapshot)
}

/// Replay the log up to `target`: the newest complete checkpoint at or below
/// it, then the commits after.
async fn assemble(
    storage: &dyn TableStorage,
    log: &Log,
    target: u64,
) -> Result<TableSnapshot, SaciError> {
    let checkpoint = log.checkpoint_at_or_below(target);
    let start = checkpoint.as_ref().map_or(0, |(v, _)| v + 1);
    if checkpoint.is_none()
        && let Some(first) = log.commits.keys().next()
        && *first != 0
    {
        return Err(SaciError::generic(format!(
            "delta: log starts at version {first} with no usable checkpoint; the table cannot be reconstructed"
        )));
    }
    let versions: Vec<u64> = (start..=target).collect();
    for v in &versions {
        if !log.commits.contains_key(v) {
            return Err(SaciError::generic(format!(
                "delta: log is missing version {v}"
            )));
        }
    }
    let parts = checkpoint.map(|(_, files)| files).unwrap_or_default();
    let (checkpoint_actions, texts) = futures_util::future::try_join(
        super::delta_checkpoint::read_checkpoint(storage, &parts),
        fetch_commits(storage, &versions),
    )
    .await?;
    blocking(move || {
        let mut replay = Replay::empty();
        if !checkpoint_actions.is_empty() {
            replay.apply(checkpoint_actions)?;
        }
        for (v, bytes) in versions.iter().zip(&texts) {
            replay.apply(parse_commit(*v, bytes)?)?;
        }
        replay.finish(target)
    })
    .await
}

/// Commit modification times by version, never decreasing: a file system that
/// restores older times on a later commit must not reorder the history.
fn commit_times(log: &Log) -> Vec<(u64, i64)> {
    let mut out = Vec::with_capacity(log.commits.len());
    let mut floor = i64::MIN;
    for (v, file) in &log.commits {
        floor = floor.max(file.last_modified_ms);
        out.push((*v, floor));
    }
    out
}

/// The latest version whose commit file was written at or before `ts`.
fn by_mtime(log: &Log, ts: i64) -> Result<u64, SaciError> {
    commit_times(log)
        .into_iter()
        .rev()
        .find(|(_, t)| *t <= ts)
        .map(|(v, _)| v)
        .ok_or_else(|| {
            SaciError::configuration("delta: no snapshot exists at or before timestamp_as_of")
        })
}

/// Tables with in-commit timestamps carry the commit time in the commit itself,
/// which a file copy or restore does not disturb. From the version that enabled
/// the feature on, `ts` is resolved against those timestamps.
async fn adjust_for_in_commit_timestamps(
    storage: &dyn TableStorage,
    log: &Log,
    snapshot: &TableSnapshot,
    ts: i64,
    latest: u64,
    mtime_missed: bool,
) -> Result<u64, SaciError> {
    let no_snapshot =
        || SaciError::configuration("delta: no snapshot exists at or before timestamp_as_of");
    let candidate = snapshot.version.unwrap_or(0);
    // The candidate stands when it came from a commit file time and in-commit
    // timestamps do not apply; a missed time has no candidate to stand.
    let keep = || {
        if mtime_missed {
            Err(no_snapshot())
        } else {
            Ok(candidate)
        }
    };
    let Some(state) = snapshot.delta.as_deref() else {
        return keep();
    };
    let config = &state.metadata.configuration;
    if config
        .get("delta.enableInCommitTimestamps")
        .map(String::as_str)
        != Some("true")
    {
        return keep();
    }
    let enabled_at: u64 = config
        .get("delta.inCommitTimestampEnablementVersion")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let enabled_ts: Option<i64> = config
        .get("delta.inCommitTimestampEnablementTimestamp")
        .and_then(|v| v.parse().ok());
    if candidate < enabled_at {
        return keep();
    }
    if enabled_ts.is_none_or(|t| ts >= t) {
        // Binary search the last version in [enabled_at, latest] at or before ts.
        let (mut lo, mut hi) = (enabled_at, latest);
        let mut best: Option<u64> = None;
        while lo <= hi {
            let mid = lo + (hi - lo) / 2;
            if in_commit_timestamp(storage, mid).await? <= ts {
                best = Some(mid);
                lo = mid + 1;
            } else {
                if mid == 0 {
                    break;
                }
                hi = mid - 1;
            }
        }
        if let Some(best) = best {
            return Ok(best);
        }
    }
    // Before the feature existed the commit file times are the only clock.
    commit_times(log)
        .into_iter()
        .rev()
        .find(|(v, t)| *v < enabled_at && *t <= ts)
        .map(|(v, _)| v)
        .ok_or_else(no_snapshot)
}

async fn in_commit_timestamp(storage: &dyn TableStorage, version: u64) -> Result<i64, SaciError> {
    let bytes = storage
        .get_bytes(&commit_path(version))
        .await?
        .ok_or_else(|| SaciError::generic(format!("delta: log is missing version {version}")))?;
    let first = bytes
        .split(|b| *b == b'\n')
        .find(|l| !l.iter().all(u8::is_ascii_whitespace))
        .ok_or_else(|| SaciError::generic(format!("delta log {version} is empty")))?;
    let doc: Json = serde_json::from_slice(first)
        .map_err(|e| SaciError::generic(format!("delta log {version} parse: {e}")))?;
    doc.get("commitInfo")
        .and_then(|c| c.get("inCommitTimestamp"))
        .and_then(Json::as_i64)
        .ok_or_else(|| {
            SaciError::generic(format!(
                "delta log {version} has no inCommitTimestamp in its first action"
            ))
        })
}

// ── Reading ───────────────────────────────────────────────────────────────

/// What reading `entry` needs: renamed columns and its deleted rows, or `None`
/// when the file reads as it is.
pub(super) async fn read_plan(
    storage: &dyn TableStorage,
    state: &DeltaState,
    entry: &DataFileEntry,
) -> Result<Option<DeltaReadPlan>, SaciError> {
    if state.rename.is_none() && entry.deletion_vector.is_none() {
        return Ok(None);
    }
    let deleted = match &entry.deletion_vector {
        Some(dv) => Some(load_deletion_vector(storage, dv).await?),
        None => None,
    };
    Ok(Some(DeltaReadPlan::new(state.rename.clone(), deleted)))
}

// ── Writing ───────────────────────────────────────────────────────────────

/// Refuse to write what this writer cannot keep correct.
pub(super) fn check_writable(snapshot: &TableSnapshot, op: TableOp) -> Result<(), SaciError> {
    let Some(state) = snapshot.delta.as_deref() else {
        return Ok(());
    };
    // Column mapping first: a mapped table's protocol (writer version 5, or a
    // `columnMapping` feature) would otherwise hide the reason behind a number.
    if state.rename.is_some() {
        return Err(SaciError::generic(
            "delta: writing to a table with column mapping is not supported",
        ));
    }
    let protocol = &state.protocol;
    match protocol.min_writer_version {
        1 | 2 => {}
        7 => {
            for feature in protocol.writer_features.iter().flatten() {
                if !WRITER_FEATURES.contains(&feature.as_str()) {
                    return Err(SaciError::generic(format!(
                        "delta: writer feature '{feature}' is not supported"
                    )));
                }
            }
        }
        n => {
            return Err(SaciError::generic(format!(
                "delta: writing to a table with minWriterVersion {n} is not supported"
            )));
        }
    }
    if let Some(schema) = &snapshot.schema {
        for field in schema.fields() {
            for key in field.metadata().keys() {
                if key == "delta.invariants"
                    || key == "delta.generationExpression"
                    || key.starts_with("delta.identity.")
                {
                    return Err(SaciError::generic(format!(
                        "delta: column '{}' has {key}, which writes do not enforce; writing is not supported",
                        field.name()
                    )));
                }
            }
        }
    }
    let config = &state.metadata.configuration;
    if config.get("delta.enableChangeDataFeed").map(String::as_str) == Some("true") {
        return Err(SaciError::generic(
            "delta: delta.enableChangeDataFeed=true is not supported for writes",
        ));
    }
    if config.get("delta.appendOnly").map(String::as_str) == Some("true")
        && matches!(op, TableOp::Overwrite | TableOp::Merge)
    {
        return Err(SaciError::generic(
            "delta: the table is append-only (delta.appendOnly=true); overwrite and merge are not supported",
        ));
    }
    Ok(())
}

struct Planned {
    protocol: Option<Protocol>,
    metadata: Option<MetaData>,
}

pub(super) fn same_shape(a: &Schema, b: &Schema) -> bool {
    a.fields().len() == b.fields().len()
        && a.fields().iter().zip(b.fields().iter()).all(|(x, y)| {
            x.name() == y.name()
                && x.is_nullable() == y.is_nullable()
                && same_type(x.data_type(), y.data_type())
        })
}

/// Types equal as Delta sees them: `Utf8` and `LargeUtf8` are both `string`.
fn same_type(a: &DataType, b: &DataType) -> bool {
    to_delta_type(a).ok() == to_delta_type(b).ok() && to_delta_type(a).is_ok()
}

fn initial_protocol(ntz: bool) -> Protocol {
    if ntz {
        Protocol {
            min_reader_version: 3,
            min_writer_version: 7,
            reader_features: Some(vec!["timestampNtz".into()]),
            writer_features: Some(vec!["timestampNtz".into()]),
        }
    } else {
        Protocol {
            min_reader_version: 1,
            min_writer_version: 2,
            reader_features: None,
            writer_features: None,
        }
    }
}

/// The protocol a table needs to hold a timestamp-NTZ column, or `None` when
/// the current one already does. A legacy table keeps the features its old
/// version implied.
fn upgrade_for_ntz(current: &Protocol) -> Option<Protocol> {
    let has =
        |features: &Option<Vec<String>>| features.iter().flatten().any(|f| f == "timestampNtz");
    if current.min_reader_version >= 3
        && current.min_writer_version >= 7
        && has(&current.reader_features)
        && has(&current.writer_features)
    {
        return None;
    }
    let mut reader: Vec<String> = current.reader_features.clone().unwrap_or_default();
    let mut writer: Vec<String> = current.writer_features.clone().unwrap_or_default();
    if current.min_writer_version < 7 {
        // Writer versions 2 and up imply appendOnly and invariants.
        if current.min_writer_version >= 2 {
            writer.extend(["appendOnly".to_string(), "invariants".to_string()]);
        }
        if current.min_reader_version >= 2 {
            reader.push("columnMapping".to_string());
        }
    }
    reader.push("timestampNtz".to_string());
    writer.push("timestampNtz".to_string());
    reader.dedup();
    writer.dedup();
    Some(Protocol {
        min_reader_version: 3,
        min_writer_version: 7,
        reader_features: Some(reader),
        writer_features: Some(writer),
    })
}

const WRITE_PARTITION_COLUMNS: &str = "delta.writePartitionColumnsToParquet";

fn plan(snapshot: &TableSnapshot, c: &TableCommit<'_>, now_ms: i64) -> Result<Planned, SaciError> {
    let existing = snapshot.delta.as_deref();
    let ntz = c
        .schema
        .fields()
        .iter()
        .any(|f| has_timestamp_ntz(f.data_type()));
    let protocol = match existing {
        None => Some(initial_protocol(ntz)),
        Some(st) if ntz => upgrade_for_ntz(&st.protocol),
        Some(_) => None,
    };

    if existing.is_some() && snapshot.partition_columns != c.partition_columns {
        return Err(SaciError::configuration(format!(
            "table_format: partition_by {:?} does not match the table's partition columns {:?}",
            c.partition_columns, snapshot.partition_columns
        )));
    }
    let wants_materialized = c.materialize_partition_columns && !c.partition_columns.is_empty();
    let schema_changed = snapshot
        .schema
        .as_deref()
        .is_none_or(|s| !same_shape(s, c.schema));
    let config_changed = wants_materialized
        && existing.is_none_or(|st| {
            st.metadata
                .configuration
                .get(WRITE_PARTITION_COLUMNS)
                .map(String::as_str)
                != Some("true")
        });
    let metadata = if existing.is_none() || schema_changed || config_changed {
        let mut configuration = existing
            .map(|st| st.metadata.configuration.clone())
            .unwrap_or_default();
        if wants_materialized {
            configuration.insert(WRITE_PARTITION_COLUMNS.to_string(), "true".to_string());
        }
        Some(MetaData {
            id: existing.map_or_else(
                || uuid::Uuid::now_v7().to_string(),
                |st| st.metadata.id.clone(),
            ),
            name: existing.and_then(|st| st.metadata.name.clone()),
            description: existing.and_then(|st| st.metadata.description.clone()),
            format: Format {
                provider: "parquet".to_string(),
                options: BTreeMap::new(),
            },
            schema_string: schema_to_string(c.schema)?,
            partition_columns: c.partition_columns.to_vec(),
            created_time: Some(
                existing
                    .and_then(|st| st.metadata.created_time)
                    .unwrap_or(now_ms),
            ),
            configuration,
        })
    } else {
        None
    };
    Ok(Planned { protocol, metadata })
}

fn operation(op: TableOp) -> (&'static str, Json) {
    match op {
        TableOp::Append => ("WRITE", serde_json::json!({"mode": "Append"})),
        TableOp::Overwrite => ("WRITE", serde_json::json!({"mode": "Overwrite"})),
        TableOp::Merge => ("MERGE", serde_json::json!({})),
        TableOp::Compact => ("OPTIMIZE", serde_json::json!({})),
    }
}

fn line(value: &impl Serialize, what: &str) -> Result<String, SaciError> {
    serde_json::to_string(value)
        .map_err(|e| SaciError::generic(format!("delta serialize {what}: {e}")))
}

/// `{"<kind>": <fields>}`, with the fields that are `null` left out: the
/// protocol marks an absent optional field by omitting it.
fn action(kind: &str, mut fields: Json) -> Json {
    if let Some(map) = fields.as_object_mut() {
        map.retain(|_, v| !v.is_null());
    }
    serde_json::json!({ kind: fields })
}

/// Write the next commit: `Some(version)` when it landed, `None` when another
/// writer took the version first.
pub(super) async fn commit(
    storage: &dyn TableStorage,
    c: &TableCommit<'_>,
) -> Result<Option<u64>, SaciError> {
    let next = c.snapshot.version.map_or(0, |v| v + 1);
    let now_ms = Utc::now().timestamp_millis();
    let data_change = c.op != TableOp::Compact;
    let planned = plan(c.snapshot, c, now_ms)?;

    let mut lines = Vec::with_capacity(c.added.len() + c.removed.len() + 3);
    if let Some(p) = &planned.protocol {
        lines.push(line(&serde_json::json!({ "protocol": p }), "protocol")?);
    }
    if let Some(m) = &planned.metadata {
        lines.push(line(&serde_json::json!({ "metaData": m }), "metaData")?);
    }
    for rem in c.removed {
        lines.push(line(
            &action(
                "remove",
                serde_json::json!({
                    "path": uri_encode(&rem.path),
                    "deletionTimestamp": now_ms,
                    "dataChange": data_change,
                    "extendedFileMetadata": true,
                    "partitionValues": rem.partition_values,
                    "size": rem.size,
                    "deletionVector": rem.deletion_vector,
                }),
            ),
            "remove",
        )?);
    }
    for add in c.added {
        lines.push(line(
            &action(
                "add",
                serde_json::json!({
                    "path": uri_encode(&add.path),
                    "partitionValues": add.partition_values,
                    "size": add.size,
                    "modificationTime": now_ms,
                    "dataChange": data_change,
                    "stats": render_stats(add, c.schema),
                    "deletionVector": add.deletion_vector,
                }),
            ),
            "add",
        )?);
    }
    let (name, params) = operation(c.op);
    lines.push(line(
        &serde_json::json!({ "commitInfo": {
            "timestamp": now_ms,
            "operation": name,
            "operationParameters": params,
            "engineInfo": concat!("saci/", env!("CARGO_PKG_VERSION")),
            "isBlindAppend": c.op == TableOp::Append,
        }}),
        "commitInfo",
    )?);

    let payload = format!("{}\n", lines.join("\n"));
    let created = storage
        .put_if_not_exists(&commit_path(next), payload.into_bytes())
        .await?;
    Ok(created.then_some(next))
}

/// The snapshot as it stands after `c` landed as `version`, without reading the
/// log again. `None` for the commit that creates the table.
pub(super) fn after_commit(
    snapshot: &TableSnapshot,
    c: &TableCommit<'_>,
    version: u64,
) -> Option<TableSnapshot> {
    let state = snapshot.delta.as_deref()?;
    let now_ms = Utc::now().timestamp_millis();
    let planned = plan(snapshot, c, now_ms).ok()?;
    let mut state = state.clone();
    let mut schema = snapshot.schema.clone();
    if let Some(p) = planned.protocol {
        state.protocol = p;
    }
    if let Some(m) = planned.metadata {
        schema = Some(Arc::new(c.schema.clone()));
        state.metadata = m;
    }

    let key = |e: &DataFileEntry| replay_key(&e.path, e.deletion_vector.as_ref());
    let removed: std::collections::HashSet<ReplayKey> = c.removed.iter().map(key).collect();
    let mut files: Vec<DataFileEntry> = snapshot
        .files
        .iter()
        .filter(|e| !removed.contains(&key(e)))
        .cloned()
        .collect();
    for rem in c.removed {
        state.removes.insert(
            key(rem),
            Remove {
                path: uri_encode(&rem.path),
                deletion_timestamp: Some(now_ms),
                data_change: c.op != TableOp::Compact,
                extended_file_metadata: Some(true),
                partition_values: Some(rem.partition_values.clone()),
                size: Some(rem.size),
                deletion_vector: rem.deletion_vector.clone(),
            },
        );
    }
    for add in c.added {
        state.removes.remove(&key(add));
        state.mod_times.insert(add.path.clone(), now_ms);
        files.push(add.clone());
    }
    files.sort_by(|a, b| a.path.cmp(&b.path));
    Some(TableSnapshot {
        version: Some(version),
        schema,
        partition_columns: state.metadata.partition_columns.clone(),
        files,
        table_id: Some(state.metadata.id.clone()),
        delta: Some(Arc::new(state)),
        iceberg: None,
    })
}

#[cfg(all(test, feature = "codec-parquet"))]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;
    use std::time::{Duration, UNIX_EPOCH};

    use arrow_array::{
        Array, Int64Array, RecordBatch, StringArray, StructArray, TimestampMicrosecondArray,
    };
    use async_trait::async_trait;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use serde_json::json;
    use tempfile::TempDir;

    use super::super::{
        LoadScope, LocalTableStorage, StagedTableFile, TableFormatKind, TableFormatSinkConfig,
        TableWriteMode, commit_table_write, compute_file_stats, encode_table_file,
        load_snapshot as load_table, partition_dir_from_map, unique_token,
    };
    use super::*;
    use crate::codec::Codec;
    use crate::codec::parquet::ParquetCodec;
    use crate::connector::compression::FileCompression;

    const T0: i64 = 1_700_000_000_000;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    fn codec() -> Arc<dyn Codec> {
        Arc::new(ParquetCodec::new())
    }

    fn sink_config() -> TableFormatSinkConfig {
        TableFormatSinkConfig {
            kind: TableFormatKind::Delta,
            write_mode: TableWriteMode::Append,
            merge_keys: Vec::new(),
            schema_evolution: false,
            compact_min_files: None,
            compact_target_bytes: 134_217_728,
            max_commit_retries: 3,
        }
    }

    fn ids_batch(ids: &[i64]) -> RecordBatch {
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids.to_vec()))])
            .expect("batch")
    }

    fn parquet_bytes(batch: &RecordBatch) -> Vec<u8> {
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), None).expect("writer");
        writer.write(batch).expect("write");
        writer.close().expect("close");
        out
    }

    /// Write one data file holding `ids` and stage it.
    async fn stage(storage: &LocalTableStorage, ids: &[i64]) -> StagedTableFile {
        let batch = ids_batch(ids);
        let rel = format!("part-{}.parquet", unique_token());
        let bytes = encode_table_file(
            &codec(),
            &schema(),
            std::slice::from_ref(&batch),
            FileCompression::None,
            &rel,
        )
        .expect("encode");
        let entry = compute_file_stats(&[batch], rel.clone(), bytes.len() as u64, BTreeMap::new());
        storage.put_bytes(&rel, bytes).await.expect("put data file");
        StagedTableFile::Written {
            entry,
            schema: schema(),
        }
    }

    /// Append one file of `ids`: the commit's version.
    async fn append(
        storage: &LocalTableStorage,
        cache: &mut Option<TableSnapshot>,
        ids: &[i64],
    ) -> u64 {
        let mut staged = vec![stage(storage, ids).await];
        commit_table_write(
            storage,
            &sink_config(),
            &codec(),
            FileCompression::None,
            &schema(),
            &[],
            &mut staged,
            ".parquet",
            cache,
            None,
        )
        .await
        .expect("commit")
    }

    /// A table of `commits` appends (versions `0..commits`).
    async fn table_of(root: &Path, commits: u64) -> LocalTableStorage {
        let storage = LocalTableStorage::new(root);
        let mut cache = None;
        for v in 0..commits {
            assert_eq!(append(&storage, &mut cache, &[v as i64]).await, v);
        }
        storage
    }

    async fn load(
        storage: &dyn TableStorage,
        version: Option<u64>,
        ts: Option<i64>,
    ) -> Result<TableSnapshot, SaciError> {
        load_table(
            storage,
            TableFormatKind::Delta,
            version,
            ts,
            LoadScope::Files(None),
            None,
        )
        .await
    }

    async fn version_at(storage: &dyn TableStorage, ts: i64) -> Result<u64, SaciError> {
        let snap = load(storage, None, Some(ts)).await?;
        Ok(snap.version.expect("a snapshot has a version"))
    }

    fn commit_file(root: &Path, version: u64) -> PathBuf {
        root.join(format!("_delta_log/{version:020}.json"))
    }

    fn checkpoint_file(root: &Path, version: u64) -> PathBuf {
        root.join(format!("_delta_log/{version:020}.checkpoint.parquet"))
    }

    fn remove_commits(root: &Path, versions: std::ops::RangeInclusive<u64>) {
        for v in versions {
            std::fs::remove_file(commit_file(root, v)).expect("remove a commit file");
        }
    }

    fn write_commit(root: &Path, version: u64, lines: &[Json]) {
        std::fs::create_dir_all(root.join("_delta_log")).expect("log dir");
        let body: String = lines.iter().map(|l| format!("{l}\n")).collect();
        std::fs::write(commit_file(root, version), body).expect("write commit");
    }

    fn protocol_line(reader: u32, writer: u32) -> Json {
        json!({"protocol": {"minReaderVersion": reader, "minWriterVersion": writer}})
    }

    fn metadata_line(schema_string: &str, partitions: &[&str], config: &[(&str, &str)]) -> Json {
        let configuration: serde_json::Map<String, Json> = config
            .iter()
            .map(|(k, v)| ((*k).to_string(), json!(v)))
            .collect();
        json!({"metaData": {
            "id": "foreign-table",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema_string,
            "partitionColumns": partitions,
            "createdTime": 0,
            "configuration": configuration,
        }})
    }

    fn add_line(path: &str) -> Json {
        json!({"add": {
            "path": path, "partitionValues": {}, "size": 1,
            "modificationTime": 0, "dataChange": true,
        }})
    }

    /// A table that holds only its creating commit: `protocol` and `metaData`.
    fn create_table(root: &Path, config: &[(&str, &str)]) {
        let text = schema_to_string(&schema()).expect("schema string");
        write_commit(
            root,
            0,
            &[protocol_line(1, 2), metadata_line(&text, &[], config)],
        );
    }

    fn set_mtime(root: &Path, version: u64, ms: i64) {
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(commit_file(root, version))
            .expect("open commit");
        file.set_modified(UNIX_EPOCH + Duration::from_millis(ms as u64))
            .expect("set mtime");
    }

    fn hint(root: &Path) -> Json {
        serde_json::from_slice(&std::fs::read(root.join("_delta_log/_last_checkpoint")).unwrap())
            .expect("_last_checkpoint is JSON")
    }

    /// The reads and listings a storage served.
    struct Counting {
        inner: LocalTableStorage,
        gets: Mutex<Vec<String>>,
        lists: Mutex<Vec<String>>,
    }

    impl Counting {
        fn new(root: &Path) -> Self {
            Self {
                inner: LocalTableStorage::new(root),
                gets: Mutex::new(Vec::new()),
                lists: Mutex::new(Vec::new()),
            }
        }

        fn take_gets(&self) -> Vec<String> {
            let mut gets = std::mem::take(&mut *self.gets.lock().unwrap());
            gets.sort();
            gets
        }

        fn take_lists(&self) -> Vec<String> {
            std::mem::take(&mut *self.lists.lock().unwrap())
        }
    }

    #[async_trait]
    impl TableStorage for Counting {
        async fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedFile>, SaciError> {
            self.lists
                .lock()
                .unwrap()
                .push(format!("list_prefix {prefix}"));
            self.inner.list_prefix(prefix).await
        }

        async fn list_from(&self, prefix: &str, after: &str) -> Result<Vec<ListedFile>, SaciError> {
            self.lists
                .lock()
                .unwrap()
                .push(format!("list_from {prefix} {after}"));
            self.inner.list_from(prefix, after).await
        }

        async fn get_bytes(&self, rel_path: &str) -> Result<Option<Bytes>, SaciError> {
            self.gets.lock().unwrap().push(rel_path.to_string());
            self.inner.get_bytes(rel_path).await
        }

        async fn get_range(
            &self,
            rel_path: &str,
            start: u64,
            len: u64,
        ) -> Result<Option<Bytes>, SaciError> {
            self.gets.lock().unwrap().push(format!("range {rel_path}"));
            self.inner.get_range(rel_path, start, len).await
        }

        async fn put_bytes(&self, rel_path: &str, bytes: Vec<u8>) -> Result<(), SaciError> {
            self.inner.put_bytes(rel_path, bytes).await
        }

        async fn put_if_not_exists(
            &self,
            rel_path: &str,
            bytes: Vec<u8>,
        ) -> Result<bool, SaciError> {
            self.inner.put_if_not_exists(rel_path, bytes).await
        }

        fn relative_to_root(&self, uri: &str) -> Option<String> {
            self.inner.relative_to_root(uri)
        }

        fn location(&self) -> String {
            self.inner.location()
        }
    }

    // ── Commits ───────────────────────────────────────────────────────────

    fn log_actions(root: &Path, version: u64) -> Vec<Json> {
        std::fs::read_to_string(commit_file(root, version))
            .expect("commit file")
            .lines()
            .map(|l| serde_json::from_str(l).expect("one JSON action per line"))
            .collect()
    }

    fn action_kinds(actions: &[Json]) -> Vec<&str> {
        actions
            .iter()
            .filter_map(|a| a.as_object().and_then(|o| o.keys().next()))
            .map(String::as_str)
            .collect()
    }

    #[tokio::test]
    async fn commit_is_spec_shaped() {
        let dir = TempDir::new().expect("temp dir");
        let storage = LocalTableStorage::new(dir.path());
        let part_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("cat", DataType::Utf8, false),
        ]));
        // The file holds no partition column; its directory carries the value.
        let parts = BTreeMap::from([("cat".to_string(), Some("a/b".to_string()))]);
        let columns = vec!["cat".to_string()];
        let batch = ids_batch(&[1, 2]);
        let rel = format!(
            "{}/part-{}.parquet",
            partition_dir_from_map(&columns, &parts),
            unique_token()
        );
        let bytes = encode_table_file(
            &codec(),
            &schema(),
            std::slice::from_ref(&batch),
            FileCompression::None,
            &rel,
        )
        .expect("encode");
        let entry = compute_file_stats(&[batch], rel.clone(), bytes.len() as u64, parts);
        storage.put_bytes(&rel, bytes).await.expect("data file");
        let mut staged = vec![StagedTableFile::Written {
            entry,
            schema: schema(),
        }];
        commit_table_write(
            &storage,
            &sink_config(),
            &codec(),
            FileCompression::None,
            &part_schema,
            &columns,
            &mut staged,
            ".parquet",
            &mut None,
            None,
        )
        .await
        .expect("create");

        let log = log_actions(dir.path(), 0);
        assert_eq!(
            action_kinds(&log),
            ["protocol", "metaData", "add", "commitInfo"]
        );
        assert_eq!(
            log[0]["protocol"],
            json!({"minReaderVersion": 1, "minWriterVersion": 2})
        );
        let meta = &log[1]["metaData"];
        assert_eq!(
            meta["format"],
            json!({"provider": "parquet", "options": {}})
        );
        assert_eq!(meta["configuration"], json!({}));
        assert_eq!(meta["partitionColumns"], json!(["cat"]));
        assert!(meta["createdTime"].is_i64(), "{meta}");
        assert!(uuid::Uuid::parse_str(meta["id"].as_str().expect("id")).is_ok());
        assert!(
            meta["schemaString"]
                .as_str()
                .expect("schema")
                .contains("\"cat\""),
            "the table schema keeps the partition column"
        );

        let add = &log[2]["add"];
        let path = add["path"].as_str().expect("path");
        assert!(path.starts_with("cat=a%252Fb/part-"), "{path}");
        assert_eq!(add["partitionValues"], json!({"cat": "a/b"}));
        assert_eq!(add["dataChange"], true);
        let stats: Json =
            serde_json::from_str(add["stats"].as_str().expect("stats")).expect("json");
        assert_eq!(stats["numRecords"], 2);
        assert_eq!(stats["tightBounds"], true);
        let info = &log[3]["commitInfo"];
        assert_eq!(info["operation"], "WRITE");
        assert_eq!(info["isBlindAppend"], true);
        assert!(
            info["engineInfo"]
                .as_str()
                .is_some_and(|e| e.starts_with("saci/")),
            "{info}"
        );

        // Reading undoes both encodings: the path keeps the Hive escape, the
        // partition value is the raw text.
        let snap = load(&storage, None, None).await.expect("snapshot");
        assert!(
            snap.files[0].path.starts_with("cat=a%2Fb/part-"),
            "{:?}",
            snap.files[0].path
        );
        assert_eq!(
            snap.files[0].partition_values.get("cat"),
            Some(&Some("a/b".to_string()))
        );
        assert!(
            storage
                .get_bytes(&snap.files[0].path)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn a_timestamp_ntz_column_makes_the_protocol_3_7() {
        let dir = TempDir::new().expect("temp dir");
        let storage = LocalTableStorage::new(dir.path());
        let ntz = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&ntz),
            vec![Arc::new(TimestampMicrosecondArray::from(vec![5, 9]))],
        )
        .expect("batch");
        let rel = "part-0.parquet".to_string();
        let bytes = encode_table_file(
            &codec(),
            &ntz,
            std::slice::from_ref(&batch),
            FileCompression::None,
            &rel,
        )
        .expect("encode");
        let entry = compute_file_stats(&[batch], rel.clone(), bytes.len() as u64, BTreeMap::new());
        storage.put_bytes(&rel, bytes).await.expect("data file");
        let mut staged = vec![StagedTableFile::Written {
            entry,
            schema: Arc::clone(&ntz),
        }];
        commit_table_write(
            &storage,
            &sink_config(),
            &codec(),
            FileCompression::None,
            &ntz,
            &[],
            &mut staged,
            ".parquet",
            &mut None,
            None,
        )
        .await
        .expect("create");
        let log = log_actions(dir.path(), 0);
        assert_eq!(
            log[0]["protocol"],
            json!({
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": ["timestampNtz"],
                "writerFeatures": ["timestampNtz"],
            })
        );
        let schema_text = log[1]["metaData"]["schemaString"].as_str().expect("schema");
        assert!(schema_text.contains("timestamp_ntz"), "{schema_text}");
    }

    // ── Checkpoints ───────────────────────────────────────────────────────

    #[tokio::test]
    async fn checkpoint_written_every_ten_commits() {
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path();
        let storage = LocalTableStorage::new(root);
        let mut cache = None;
        for v in 0..=10u64 {
            assert_eq!(append(&storage, &mut cache, &[v as i64]).await, v);
            assert_eq!(
                checkpoint_file(root, v).exists(),
                v == 10,
                "checkpoint at {v}"
            );
        }
        let last = hint(root);
        assert_eq!(last["version"], 10);
        assert_eq!(last["numOfAddFiles"], 11);

        let before = load(&storage, None, None).await.expect("before");
        assert_eq!(before.files.len(), 11);
        remove_commits(root, 0..=9);
        let after = load(&storage, None, None)
            .await
            .expect("from the checkpoint");
        assert_eq!(after.version, Some(10));
        assert_eq!(
            after.files, before.files,
            "the checkpoint holds the whole state"
        );

        // A custom interval moves the cadence.
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path();
        create_table(root, &[("delta.checkpointInterval", "3")]);
        let storage = LocalTableStorage::new(root);
        let mut cache = None;
        for v in 1..=7u64 {
            assert_eq!(append(&storage, &mut cache, &[v as i64]).await, v);
        }
        for v in 0..=7u64 {
            assert_eq!(
                checkpoint_file(root, v).exists(),
                v == 3 || v == 6,
                "checkpoint at {v}"
            );
        }
        assert_eq!(hint(root)["version"], 6);
        let before = load(&storage, None, None).await.expect("before");
        remove_commits(root, 0..=5);
        let after = load(&storage, None, None)
            .await
            .expect("from the checkpoint");
        assert_eq!(after.version, Some(7));
        assert_eq!(after.files.len(), 7);
        assert_eq!(after.files, before.files);
    }

    #[tokio::test]
    async fn last_checkpoint_without_file_falls_back_to_listing() {
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path();
        let storage = table_of(root, 13).await;
        let expected = load(&storage, None, None).await.expect("expected");
        assert_eq!(expected.version, Some(12));
        assert!(checkpoint_file(root, 10).exists());

        // The hint is newer than the version asked for: it is not used.
        let at_five = load(&storage, Some(5), None).await.expect("version 5");
        assert_eq!(at_five.files.len(), 6);

        // The hint names a checkpoint that is not there.
        std::fs::remove_file(checkpoint_file(root, 10)).expect("remove checkpoint");
        let snap = load(&storage, None, None).await.expect("replays the log");
        assert_eq!(snap.files, expected.files);

        // The hint is beyond the end of the log, or not a hint at all.
        for text in [r#"{"version": 99, "size": 1}"#, "not json"] {
            std::fs::write(root.join("_delta_log/_last_checkpoint"), text).expect("hint");
            let snap = load(&storage, None, None).await.expect("ignores the hint");
            assert_eq!(snap.files, expected.files, "{text}");
        }
    }

    #[tokio::test]
    async fn listing_cost_after_checkpoint() {
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path();
        table_of(root, 14).await;
        assert!(checkpoint_file(root, 10).exists());

        let counting = Counting::new(root);
        let snap = load(&counting, None, None).await.expect("snapshot");
        assert_eq!(snap.version, Some(13));
        assert_eq!(snap.files.len(), 14);
        let mut expected = vec![
            "_delta_log/_last_checkpoint".to_string(),
            "_delta_log/00000000000000000010.checkpoint.parquet".to_string(),
            "_delta_log/00000000000000000011.json".to_string(),
            "_delta_log/00000000000000000012.json".to_string(),
            "_delta_log/00000000000000000013.json".to_string(),
        ];
        expected.sort();
        assert_eq!(
            counting.take_gets(),
            expected,
            "one hint, the checkpoint, three commits"
        );
        assert_eq!(
            counting.take_lists(),
            ["list_from _delta_log _delta_log/00000000000000000010"],
            "the listing starts at the checkpoint"
        );

        // With the earlier snapshot in hand only the new commit is read.
        let storage = LocalTableStorage::new(root);
        append(&storage, &mut None, &[14]).await;
        let newer = load_table(
            &counting,
            TableFormatKind::Delta,
            None,
            None,
            LoadScope::Files(None),
            Some(snap),
        )
        .await
        .expect("incremental");
        assert_eq!(newer.version, Some(14));
        assert_eq!(newer.files.len(), 15);
        assert_eq!(
            counting.take_gets(),
            ["_delta_log/00000000000000000014.json"],
            "only the commit after the cached one"
        );
        assert_eq!(
            counting.take_lists(),
            ["list_from _delta_log _delta_log/00000000000000000013.json"]
        );
    }

    #[tokio::test]
    async fn log_without_checkpoint_starting_after_zero_is_refused() {
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path();
        let storage = table_of(root, 3).await;
        remove_commits(root, 0..=0);
        let err = load(&storage, None, None)
            .await
            .expect_err("version 0 is gone");
        assert_eq!(
            err.message(),
            "delta: log starts at version 1 with no usable checkpoint; the table cannot be reconstructed"
        );

        let dir = TempDir::new().expect("temp dir");
        let root = dir.path();
        let storage = table_of(root, 4).await;
        remove_commits(root, 1..=1);
        let err = load(&storage, None, None).await.expect_err("a gap");
        assert_eq!(err.message(), "delta: log is missing version 1");
    }

    async fn load_error(root: &Path) -> String {
        load(&LocalTableStorage::new(root), None, None)
            .await
            .expect_err("the log must be refused")
            .message()
            .to_string()
    }

    #[tokio::test]
    async fn unknown_reader_feature_and_v2_checkpoint_are_refused_by_name() {
        let text = schema_to_string(&schema()).expect("schema string");
        let with_protocol = |protocol: Json| {
            let dir = TempDir::new().expect("temp dir");
            write_commit(
                dir.path(),
                0,
                &[
                    protocol,
                    metadata_line(&text, &[], &[]),
                    add_line("a.parquet"),
                ],
            );
            dir
        };

        let dir = with_protocol(json!({"protocol": {
            "minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["timestampNtz", "fooBar"], "writerFeatures": ["fooBar"],
        }}));
        assert!(
            load_error(dir.path())
                .await
                .contains("reader feature 'fooBar' is not supported")
        );

        let dir = with_protocol(json!({"protocol": {
            "minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["v2Checkpoint"], "writerFeatures": ["v2Checkpoint"],
        }}));
        assert!(load_error(dir.path()).await.contains("'v2Checkpoint'"));

        let dir = with_protocol(protocol_line(4, 7));
        assert!(
            load_error(dir.path())
                .await
                .contains("minReaderVersion 4 is not supported")
        );

        // A V2 `_last_checkpoint`.
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path();
        table_of(root, 2).await;
        std::fs::write(
            root.join("_delta_log/_last_checkpoint"),
            r#"{"version": 1, "v2Checkpoint": {"path": "x.json"}}"#,
        )
        .expect("hint");
        assert!(load_error(root).await.contains("'v2Checkpoint'"));

        // A UUID-named checkpoint.
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path();
        table_of(root, 2).await;
        std::fs::write(
            root.join("_delta_log/00000000000000000001.checkpoint.80a8c6b4-7e9a-4cb1-a2d9-0123456789ab.json"),
            "{}",
        )
        .expect("v2 checkpoint");
        assert!(load_error(root).await.contains("'v2Checkpoint'"));

        // A classic checkpoint whose rows name a V2 sidecar's manifest.
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path();
        table_of(root, 2).await;
        let version = Field::new("version", DataType::Int64, true);
        let metadata = StructArray::new(
            Fields::from(vec![version]),
            vec![Arc::new(Int64Array::from(vec![1]))],
            None,
        );
        let cp_schema = Arc::new(Schema::new(vec![Field::new(
            "checkpointMetadata",
            metadata.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(cp_schema, vec![Arc::new(metadata)]).expect("batch");
        std::fs::write(checkpoint_file(root, 1), parquet_bytes(&batch)).expect("checkpoint");
        assert!(load_error(root).await.contains("'v2Checkpoint'"));
    }

    /// Replace the checkpoint at `version` by two parts holding alternate rows.
    fn split_checkpoint(root: &Path, version: u64) {
        let single = checkpoint_file(root, version);
        let bytes = Bytes::from(std::fs::read(&single).expect("checkpoint"));
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .and_then(|b| b.build())
            .expect("reader");
        let batches: Vec<RecordBatch> = reader.map(|b| b.expect("batch")).collect();
        let schema = batches[0].schema();
        let mut parts: [Vec<RecordBatch>; 2] = [Vec::new(), Vec::new()];
        let mut n = 0;
        for batch in &batches {
            for row in 0..batch.num_rows() {
                parts[n % 2].push(batch.slice(row, 1));
                n += 1;
            }
        }
        assert!(parts.iter().all(|p| !p.is_empty()), "both parts hold rows");
        for (i, rows) in parts.iter().enumerate() {
            let mut out = Vec::new();
            let mut writer =
                ArrowWriter::try_new(&mut out, Arc::clone(&schema), None).expect("writer");
            for batch in rows {
                writer.write(batch).expect("write");
            }
            writer.close().expect("close");
            let name = format!(
                "_delta_log/{version:020}.checkpoint.{:010}.{:010}.parquet",
                i + 1,
                2
            );
            std::fs::write(root.join(name), out).expect("part");
        }
        std::fs::remove_file(single).expect("remove the single file");
    }

    #[tokio::test]
    async fn multi_part_checkpoint_replays_and_incomplete_set_is_ignored() {
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path();
        let storage = table_of(root, 13).await;
        let expected = load(&storage, None, None).await.expect("expected");
        assert_eq!(expected.files.len(), 13);

        split_checkpoint(root, 10);
        let snap = load(&storage, None, None).await.expect("from two parts");
        assert_eq!(snap.files, expected.files);

        // Only the parts and the commits after them remain.
        remove_commits(root, 0..=10);
        let snap = load(&storage, None, None)
            .await
            .expect("parts alone hold the state");
        assert_eq!(snap.version, Some(12));
        assert_eq!(snap.files, expected.files);

        // One part missing: the set is incomplete, so there is no checkpoint.
        std::fs::remove_file(root.join(format!(
            "_delta_log/{:020}.checkpoint.{:010}.{:010}.parquet",
            10, 2, 2
        )))
        .expect("remove part 2");
        let err = load(&storage, None, None)
            .await
            .expect_err("no usable checkpoint");
        assert_eq!(
            err.message(),
            "delta: log starts at version 11 with no usable checkpoint; the table cannot be reconstructed"
        );
    }

    // ── Time travel by timestamp ──────────────────────────────────────────

    #[tokio::test]
    async fn timestamp_as_of_uses_file_mtime_when_commitinfo_is_absent() {
        let text = schema_to_string(&schema()).expect("schema string");
        let foreign = |mtimes: [i64; 3]| {
            let dir = TempDir::new().expect("temp dir");
            let root = dir.path();
            write_commit(
                root,
                0,
                &[
                    protocol_line(1, 2),
                    metadata_line(&text, &[], &[]),
                    add_line("a0.parquet"),
                ],
            );
            write_commit(root, 1, &[add_line("a1.parquet")]);
            write_commit(root, 2, &[add_line("a2.parquet")]);
            for (v, t) in mtimes.iter().enumerate() {
                set_mtime(root, v as u64, T0 + t);
            }
            dir
        };

        let dir = foreign([1_000, 2_000, 3_000]);
        let storage = LocalTableStorage::new(dir.path());
        assert_eq!(version_at(&storage, T0 + 2_500).await.unwrap(), 1);
        assert_eq!(version_at(&storage, T0 + 3_000).await.unwrap(), 2);
        assert_eq!(version_at(&storage, T0 + 1_000).await.unwrap(), 0);
        let err = version_at(&storage, T0 + 999)
            .await
            .expect_err("before the first commit");
        assert!(
            err.message()
                .contains("no snapshot exists at or before timestamp_as_of"),
            "{err}"
        );

        // Version 2's file is older than version 1's: it is clamped, not reordered.
        let dir = foreign([1_000, 5_000, 3_000]);
        let storage = LocalTableStorage::new(dir.path());
        assert_eq!(version_at(&storage, T0 + 5_001).await.unwrap(), 2);
        assert_eq!(version_at(&storage, T0 + 4_999).await.unwrap(), 0);
    }

    fn ict_commit_info(ms: i64) -> Json {
        json!({"commitInfo": {"timestamp": ms, "inCommitTimestamp": ms, "operation": "WRITE"}})
    }

    fn ict_protocol() -> Json {
        json!({"protocol": {
            "minReaderVersion": 1, "minWriterVersion": 7,
            "writerFeatures": ["inCommitTimestamp"],
        }})
    }

    #[tokio::test]
    async fn timestamp_as_of_uses_in_commit_timestamp_after_enablement() {
        let text = schema_to_string(&schema()).expect("schema string");
        let enabled_at = (T0 + 2_000).to_string();
        let ict_config = |version: &'static str, ts: &str| {
            vec![
                (
                    "delta.enableInCommitTimestamps".to_string(),
                    "true".to_string(),
                ),
                (
                    "delta.inCommitTimestampEnablementVersion".to_string(),
                    version.to_string(),
                ),
                (
                    "delta.inCommitTimestampEnablementTimestamp".to_string(),
                    ts.to_string(),
                ),
            ]
        };
        let meta = |config: &[(String, String)]| {
            let pairs: Vec<(&str, &str)> = config
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            metadata_line(&text, &[], &pairs)
        };

        // Enabled at version 1; the commit files' own times (1.0 to 1.7 s) are
        // earlier than the in-commit ones (2 to 4 s) and must not decide from
        // version 1 on.
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path();
        write_commit(
            root,
            0,
            &[
                protocol_line(1, 2),
                metadata_line(&text, &[], &[]),
                add_line("a0.parquet"),
            ],
        );
        write_commit(
            root,
            1,
            &[
                ict_commit_info(T0 + 2_000),
                ict_protocol(),
                meta(&ict_config("1", &enabled_at)),
                add_line("a1.parquet"),
            ],
        );
        write_commit(
            root,
            2,
            &[ict_commit_info(T0 + 3_000), add_line("a2.parquet")],
        );
        write_commit(
            root,
            3,
            &[ict_commit_info(T0 + 4_000), add_line("a3.parquet")],
        );
        for (v, t) in [1_000, 1_500, 1_600, 1_700].iter().enumerate() {
            set_mtime(root, v as u64, T0 + t);
        }
        let storage = LocalTableStorage::new(root);
        assert_eq!(version_at(&storage, T0 + 3_500).await.unwrap(), 2);
        assert_eq!(version_at(&storage, T0 + 2_000).await.unwrap(), 1);
        // Before the enablement timestamp the commit file times are the clock.
        assert_eq!(version_at(&storage, T0 + 1_999).await.unwrap(), 0);
        let err = version_at(&storage, T0 + 500)
            .await
            .expect_err("before everything");
        assert!(err.message().contains("no snapshot exists"), "{err}");

        // Enabled from the start, and every file time is newer than the
        // timestamp asked for (the table was copied): the in-commit times answer.
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path();
        let config = [("delta.enableInCommitTimestamps", "true")];
        write_commit(
            root,
            0,
            &[
                ict_commit_info(T0 + 1_000),
                ict_protocol(),
                metadata_line(&text, &[], &config),
                add_line("a0.parquet"),
            ],
        );
        write_commit(
            root,
            1,
            &[ict_commit_info(T0 + 2_000), add_line("a1.parquet")],
        );
        write_commit(
            root,
            2,
            &[ict_commit_info(T0 + 3_000), add_line("a2.parquet")],
        );
        for v in 0..3 {
            set_mtime(root, v, T0 + 9_000_000);
        }
        let storage = LocalTableStorage::new(root);
        assert_eq!(version_at(&storage, T0 + 2_500).await.unwrap(), 1);
        assert_eq!(version_at(&storage, T0 + 3_000).await.unwrap(), 2);
        let err = version_at(&storage, T0 + 500)
            .await
            .expect_err("before the first commit");
        assert!(err.message().contains("no snapshot exists"), "{err}");

        // Enablement at version 2 (5 s); a timestamp before it resolves by the
        // file times of the versions before it, even though version 2 and 3
        // files are old enough to be picked by their times alone.
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path();
        write_commit(
            root,
            0,
            &[
                protocol_line(1, 2),
                metadata_line(&text, &[], &[]),
                add_line("a0.parquet"),
            ],
        );
        write_commit(root, 1, &[add_line("a1.parquet")]);
        let later = (T0 + 5_000).to_string();
        write_commit(
            root,
            2,
            &[
                ict_commit_info(T0 + 5_000),
                ict_protocol(),
                meta(&ict_config("2", &later)),
                add_line("a2.parquet"),
            ],
        );
        write_commit(
            root,
            3,
            &[ict_commit_info(T0 + 6_000), add_line("a3.parquet")],
        );
        for (v, t) in [1_000, 2_000, 2_100, 2_200].iter().enumerate() {
            set_mtime(root, v as u64, T0 + t);
        }
        let storage = LocalTableStorage::new(root);
        assert_eq!(version_at(&storage, T0 + 2_500).await.unwrap(), 1);
        assert_eq!(version_at(&storage, T0 + 5_500).await.unwrap(), 2);
        assert_eq!(version_at(&storage, T0 + 6_000).await.unwrap(), 3);
        assert_eq!(version_at(&storage, T0 + 1_500).await.unwrap(), 0);
    }

    // ── Reading what other writers wrote ──────────────────────────────────

    #[cfg(feature = "connector-file")]
    mod source_reads {
        use arrow_array::cast::AsArray;
        use arrow_array::types::Int64Type;

        use super::*;
        use crate::connector::file::{FileSource, FileSourceConfig};
        use crate::connector::table_format::TableFormatSourceConfig;
        use crate::io::Source;

        async fn read_all(
            root: &Path,
            declared: Arc<Schema>,
            filter: Option<&str>,
        ) -> Vec<RecordBatch> {
            let config = FileSourceConfig {
                hive_partitioning: true,
                partition_filter: filter.map(str::to_string),
                table_format: Some(TableFormatSourceConfig {
                    kind: TableFormatKind::Delta,
                    version: None,
                    timestamp_as_of: None,
                    schema_evolution: true,
                }),
                ..FileSourceConfig::new(root)
            };
            let mut source = FileSource::new_async(config, Some(declared), codec())
                .await
                .expect("source");
            let mut out = Vec::new();
            while let Some(batch) = source.next_batch().await.expect("batch") {
                out.push(batch);
            }
            out
        }

        fn all_ids(batches: &[RecordBatch]) -> Vec<i64> {
            let mut ids: Vec<i64> = batches
                .iter()
                .flat_map(|b| {
                    b.column_by_name("id")
                        .expect("id")
                        .as_primitive::<Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect();
            ids.sort_unstable();
            ids
        }

        #[tokio::test]
        async fn dv_rows_are_not_returned() {
            let dir = TempDir::new().expect("temp dir");
            let root = dir.path();
            let storage = LocalTableStorage::new(root);
            // 2500 rows span several record batches.
            let ids: Vec<i64> = (0..2500).collect();
            let big = parquet_bytes(&ids_batch(&ids));
            let small = parquet_bytes(&ids_batch(&[10_000, 10_001, 10_002]));
            storage
                .put_bytes("big.parquet", big.clone())
                .await
                .expect("big");
            storage
                .put_bytes("small.parquet", small.clone())
                .await
                .expect("small");

            let deleted = [1u64, 1500, 2400];
            let mut map = roaring::RoaringTreemap::new();
            map.extend(deleted);
            let mut data = 1_681_511_377u32.to_le_bytes().to_vec();
            map.serialize_into(&mut data).expect("serialize");
            let mut crc = flate2::Crc::new();
            crc.update(&data);
            let mut file = vec![1u8];
            file.extend((data.len() as u32).to_be_bytes());
            file.extend(&data);
            file.extend(crc.sum().to_be_bytes());
            storage
                .put_bytes("dv/vector.bin", file)
                .await
                .expect("dv file");

            let text = schema_to_string(&schema()).expect("schema string");
            write_commit(
                root,
                0,
                &[
                    json!({"protocol": {
                        "minReaderVersion": 3, "minWriterVersion": 7,
                        "readerFeatures": ["deletionVectors"], "writerFeatures": ["deletionVectors"],
                    }}),
                    metadata_line(&text, &[], &[]),
                    json!({"add": {
                        "path": "big.parquet", "partitionValues": {}, "size": big.len(),
                        "modificationTime": 0, "dataChange": true,
                        "deletionVector": {
                            "storageType": "p",
                            "pathOrInlineDv": format!("{}/dv/vector.bin", storage.location()),
                            "offset": 1, "sizeInBytes": data.len(), "cardinality": 3,
                        },
                    }}),
                    json!({"add": {
                        "path": "small.parquet", "partitionValues": {}, "size": small.len(),
                        "modificationTime": 0, "dataChange": true,
                    }}),
                ],
            );

            let batches = read_all(root, schema(), None).await;
            let mut expected: Vec<i64> = (0..2500)
                .filter(|i| !deleted.contains(&(*i as u64)))
                .collect();
            expected.extend([10_000, 10_001, 10_002]);
            assert_eq!(all_ids(&batches), expected);
        }

        fn mapped_schema() -> String {
            let column = |name: &str, ty: &str, id: u32, physical: &str| {
                json!({"name": name, "type": ty, "nullable": true, "metadata": {
                    "delta.columnMapping.id": id,
                    "delta.columnMapping.physicalName": physical,
                }})
            };
            json!({"type": "struct", "fields": [
                column("full_name", "string", 1, "col-aaa"),
                column("age", "long", 2, "col-bbb"),
                column("added_later", "long", 3, "col-ccc"),
                column("region", "string", 4, "col-ddd"),
            ]})
            .to_string()
        }

        fn declared() -> Arc<Schema> {
            Arc::new(Schema::new(vec![
                Field::new("full_name", DataType::Utf8, true),
                Field::new("age", DataType::Int64, true),
                Field::new("added_later", DataType::Int64, true),
                Field::new("region", DataType::Utf8, true),
            ]))
        }

        /// A table the way Spark lays out a column-mapped one: files hold
        /// physical names and field ids, the log holds the logical schema.
        fn column_mapped_table(root: &Path, mode: &str) {
            let with_id = |id: i32| {
                std::collections::HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    id.to_string(),
                )])
            };
            let file_schema = Arc::new(Schema::new(vec![
                Field::new("col-aaa", DataType::Utf8, true).with_metadata(with_id(1)),
                Field::new("col-bbb", DataType::Int64, true).with_metadata(with_id(2)),
            ]));
            let file = |names: Vec<&str>, ages: Vec<i64>| {
                parquet_bytes(
                    &RecordBatch::try_new(
                        Arc::clone(&file_schema),
                        vec![
                            Arc::new(StringArray::from(names)),
                            Arc::new(Int64Array::from(ages)),
                        ],
                    )
                    .expect("batch"),
                )
            };
            std::fs::create_dir_all(root.join("ab")).expect("dir");
            std::fs::create_dir_all(root.join("cd")).expect("dir");
            let eu = file(vec!["ada", "bob"], vec![36, 41]);
            let us = file(vec!["cy"], vec![29]);
            std::fs::write(root.join("ab/eu.parquet"), &eu).expect("eu");
            std::fs::write(root.join("cd/us.parquet"), &us).expect("us");
            write_commit(
                root,
                0,
                &[
                    protocol_line(2, 5),
                    metadata_line(
                        &mapped_schema(),
                        &["region"],
                        &[
                            ("delta.columnMapping.mode", mode),
                            ("delta.columnMapping.maxColumnId", "4"),
                        ],
                    ),
                    json!({"add": {
                        "path": "ab/eu.parquet", "partitionValues": {"col-ddd": "eu"},
                        "size": eu.len(), "modificationTime": 0, "dataChange": true,
                        "stats": r#"{"numRecords":2,"minValues":{"col-bbb":36},"maxValues":{"col-bbb":41},"nullCount":{"col-bbb":0}}"#,
                    }}),
                    json!({"add": {
                        "path": "cd/us.parquet", "partitionValues": {"col-ddd": "us"},
                        "size": us.len(), "modificationTime": 0, "dataChange": true,
                    }}),
                ],
            );
        }

        #[tokio::test]
        async fn column_mapping_name_and_id_read_logical_names() {
            for mode in ["name", "id"] {
                let dir = TempDir::new().expect("temp dir");
                let root = dir.path();
                column_mapped_table(root, mode);

                // The snapshot speaks logical names: schema, partition values, statistics.
                let snap = load(&LocalTableStorage::new(root), None, None)
                    .await
                    .expect("snapshot");
                let names: Vec<&str> = snap
                    .schema
                    .as_ref()
                    .expect("schema")
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect();
                assert_eq!(
                    names,
                    ["full_name", "age", "added_later", "region"],
                    "{mode}"
                );
                let eu = &snap.files[0];
                assert_eq!(
                    eu.partition_values,
                    BTreeMap::from([("region".to_string(), Some("eu".to_string()))])
                );
                assert_eq!(eu.num_records, 2);
                assert_eq!(eu.columns["age"].lower, Some(StatValue::Int(36)), "{mode}");
                assert_eq!(eu.columns["age"].upper, Some(StatValue::Int(41)), "{mode}");

                // Reading returns the logical columns; a column the file lacks is null.
                let all = read_all(root, declared(), None).await;
                assert_eq!(
                    all.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    3,
                    "{mode}"
                );
                let eu_only = read_all(root, declared(), Some("region = 'eu'")).await;
                assert_eq!(
                    eu_only.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    2,
                    "{mode}"
                );
                for batch in &eu_only {
                    assert!(batch.schema().field_with_name("col-aaa").is_err(), "{mode}");
                    let region = batch
                        .column_by_name("region")
                        .expect("region")
                        .as_string::<i32>();
                    assert!(
                        (0..batch.num_rows()).all(|i| region.value(i) == "eu"),
                        "{mode}"
                    );
                    let later = batch.column_by_name("added_later").expect("added_later");
                    assert_eq!(later.null_count(), batch.num_rows(), "{mode}");
                    let ages: Vec<i64> = batch
                        .column_by_name("age")
                        .expect("age")
                        .as_primitive::<Int64Type>()
                        .values()
                        .to_vec();
                    assert_eq!(ages, [36, 41], "{mode}");
                }

                let err = check_writable(&snap, TableOp::Append).expect_err("not writable");
                assert!(err.message().contains("column mapping"), "{mode}: {err}");
            }

            // The table-features form of the protocol is refused the same way.
            let dir = TempDir::new().expect("temp dir");
            let config = [("delta.columnMapping.mode", "name")];
            write_commit(
                dir.path(),
                0,
                &[
                    json!({"protocol": {
                        "minReaderVersion": 3, "minWriterVersion": 7,
                        "readerFeatures": ["columnMapping"], "writerFeatures": ["columnMapping"],
                    }}),
                    metadata_line(&mapped_schema(), &["region"], &config),
                ],
            );
            let snap = load(&LocalTableStorage::new(dir.path()), None, None)
                .await
                .expect("snapshot");
            let err = check_writable(&snap, TableOp::Append).expect_err("not writable");
            assert!(err.message().contains("column mapping"), "{err}");
        }
    }

    /// The snapshot of a table that holds only its creating commit.
    async fn created(
        protocol: Json,
        schema_string: &str,
        config: &[(&str, &str)],
    ) -> TableSnapshot {
        let dir = TempDir::new().expect("temp dir");
        write_commit(
            dir.path(),
            0,
            &[protocol, metadata_line(schema_string, &[], config)],
        );
        load(&LocalTableStorage::new(dir.path()), None, None)
            .await
            .expect("snapshot")
    }

    #[tokio::test]
    async fn write_refusals_by_name() {
        let text = schema_to_string(&schema()).expect("schema string");
        let refusal = |snap: &TableSnapshot, op: TableOp| {
            check_writable(snap, op)
                .expect_err("not writable")
                .message()
                .to_string()
        };

        let snap = created(protocol_line(1, 4), &text, &[]).await;
        let e = refusal(&snap, TableOp::Append);
        assert!(e.contains("minWriterVersion 4"), "{e}");

        let features = json!({"protocol": {
            "minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": ["rowTracking"],
        }});
        let snap = created(features, &text, &[]).await;
        let e = refusal(&snap, TableOp::Append);
        assert!(e.contains("writer feature 'rowTracking'"), "{e}");

        let snap = created(protocol_line(1, 2), &text, &[("delta.appendOnly", "true")]).await;
        for op in [TableOp::Overwrite, TableOp::Merge] {
            let e = refusal(&snap, op);
            assert!(e.contains("append-only"), "{op:?}: {e}");
        }
        check_writable(&snap, TableOp::Compact).expect("compaction changes no data");
        check_writable(&snap, TableOp::Append).expect("an append-only table takes appends");

        let config = [("delta.enableChangeDataFeed", "true")];
        let snap = created(protocol_line(1, 2), &text, &config).await;
        let e = refusal(&snap, TableOp::Append);
        assert!(e.contains("enableChangeDataFeed"), "{e}");

        let invariant = json!({"type": "struct", "fields": [{
            "name": "id", "type": "long", "nullable": false,
            "metadata": {"delta.invariants": "{\"expression\":{\"expression\":\"id > 0\"}}"},
        }]})
        .to_string();
        let snap = created(protocol_line(1, 2), &invariant, &[]).await;
        let e = refusal(&snap, TableOp::Append);
        assert!(e.contains("delta.invariants"), "{e}");
    }
}
