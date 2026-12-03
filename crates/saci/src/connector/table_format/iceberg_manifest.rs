//! The Avro layer of Apache Iceberg v2: manifest lists and manifests, their
//! object container files, partition tuples and the bound encoding.
//!
//! `apache-avro` encodes datums and reads container files. The container file
//! itself is framed by hand so the schema text in its header is exactly the
//! literal written here: `apache-avro`'s own writer re-serialises a parsed
//! schema and would drop `adjust-to-utc`, the only thing that tells `timestamp`
//! from `timestamptz`.

use std::collections::{BTreeMap, HashSet};
use std::io::Write as _;

use apache_avro::types::Value;
use apache_avro::writer::datum::GenericDatumWriter;
use apache_avro::{Reader, Schema as AvroSchema};
use serde_json::{Value as Json, json};

use super::StatValue;
use super::iceberg::{IType, IcebergSchema, PartitionSpec};
use crate::error::SaciError;

/// A manifest entry that is part of the table as of an earlier snapshot.
pub(super) const STATUS_EXISTING: i32 = 0;
/// A manifest entry added by the snapshot that wrote its manifest.
pub(super) const STATUS_ADDED: i32 = 1;
/// A manifest entry removed by the snapshot that wrote its manifest.
pub(super) const STATUS_DELETED: i32 = 2;

/// Bounds longer than this are left out: a bound that large is not worth its
/// space, and omitted means unknown.
const MAX_BOUND_BYTES: usize = 128;
/// Records per Avro block.
const BLOCK_RECORDS: usize = 4096;

fn avro_error(what: &str, e: impl std::fmt::Display) -> SaciError {
    SaciError::generic(format!("iceberg: {what}: {e}"))
}

// ── Partition values ──────────────────────────────────────────────────────

/// One value of a partition tuple, as stored: independent of the Avro type that
/// carried it.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum PartVal {
    Null,
    Bool(bool),
    /// Int, long, date, time and timestamp.
    Int(i64),
    Float(f64),
    /// An unscaled decimal.
    Decimal(i128),
    Str(String),
    Bytes(Vec<u8>),
}

impl PartVal {
    /// Decode a value of any Avro representation.
    pub(super) fn from_avro(v: &Value) -> Result<Self, SaciError> {
        Ok(match v {
            Value::Null => Self::Null,
            Value::Union(_, inner) => Self::from_avro(inner)?,
            Value::Boolean(b) => Self::Bool(*b),
            Value::Int(i) | Value::Date(i) | Value::TimeMillis(i) => Self::Int(i64::from(*i)),
            Value::Long(i)
            | Value::TimeMicros(i)
            | Value::TimestampMillis(i)
            | Value::TimestampMicros(i)
            | Value::TimestampNanos(i)
            | Value::LocalTimestampMillis(i)
            | Value::LocalTimestampMicros(i)
            | Value::LocalTimestampNanos(i) => Self::Int(*i),
            Value::Float(f) => Self::Float(f64::from(*f)),
            Value::Double(f) => Self::Float(*f),
            Value::String(s) => Self::Str(s.clone()),
            Value::Bytes(b) | Value::Fixed(_, b) => Self::Bytes(b.clone()),
            Value::Uuid(u) => Self::Bytes(u.as_bytes().to_vec()),
            Value::Decimal(d) => {
                let bytes =
                    Vec::<u8>::try_from(d).map_err(|e| avro_error("partition decimal", e))?;
                Self::Decimal(be_signed(&bytes)?)
            }
            other => {
                return Err(SaciError::generic(format!(
                    "iceberg: a partition value of Avro kind {other:?} is not supported"
                )));
            }
        })
    }

    /// The statistic this value stands for, for bounds and pruning.
    pub(super) fn to_stat(&self) -> Option<StatValue> {
        Some(match self {
            Self::Null => return None,
            Self::Bool(b) => StatValue::Bool(*b),
            Self::Int(i) => StatValue::Int(*i),
            Self::Float(f) => StatValue::Float(*f),
            Self::Decimal(d) => StatValue::Decimal(*d),
            Self::Str(s) => StatValue::Utf8(s.clone()),
            Self::Bytes(b) => StatValue::Binary(b.clone()),
        })
    }

    fn rank(&self, other: &Self) -> Option<std::cmp::Ordering> {
        match (self, other) {
            (Self::Bool(a), Self::Bool(b)) => Some(a.cmp(b)),
            (Self::Int(a), Self::Int(b)) => Some(a.cmp(b)),
            (Self::Float(a), Self::Float(b)) => a.partial_cmp(b),
            (Self::Decimal(a), Self::Decimal(b)) => Some(a.cmp(b)),
            (Self::Str(a), Self::Str(b)) => Some(a.cmp(b)),
            (Self::Bytes(a), Self::Bytes(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }
}

/// The Avro value of `v` as a field of `ty`, wrapped in the `["null", T]` union
/// every partition field is declared with.
fn part_to_avro(ty: &IType, v: &PartVal) -> Result<Value, SaciError> {
    let inner = match (ty, v) {
        (_, PartVal::Null) => return Ok(Value::Union(0, Box::new(Value::Null))),
        (IType::Boolean, PartVal::Bool(b)) => Value::Boolean(*b),
        (IType::Int | IType::Date, PartVal::Int(i)) => {
            Value::Int(i32::try_from(*i).map_err(|_| {
                SaciError::generic(format!("iceberg: partition value {i} exceeds int"))
            })?)
        }
        (IType::Long | IType::Time | IType::Timestamp | IType::Timestamptz, PartVal::Int(i)) => {
            Value::Long(*i)
        }
        (IType::Float, PartVal::Float(f)) => Value::Float(*f as f32),
        (IType::Double, PartVal::Float(f)) => Value::Double(*f),
        (IType::Decimal { p, .. }, PartVal::Decimal(d)) => {
            Value::Fixed(decimal_len(*p), sign_extend(*d, decimal_len(*p)))
        }
        (IType::Decimal { p, .. }, PartVal::Bytes(b)) => {
            Value::Fixed(decimal_len(*p), sign_extend(be_signed(b)?, decimal_len(*p)))
        }
        (IType::String, PartVal::Str(s)) => Value::String(s.clone()),
        (IType::Binary, PartVal::Bytes(b)) => Value::Bytes(b.clone()),
        (IType::Fixed(n), PartVal::Bytes(b)) => Value::Fixed(*n as usize, b.clone()),
        (IType::Uuid, PartVal::Bytes(b)) => Value::Fixed(16, b.clone()),
        (ty, v) => {
            return Err(SaciError::generic(format!(
                "iceberg: partition value {v:?} does not fit a field of type {}",
                ty.name()
            )));
        }
    };
    Ok(Value::Union(1, Box::new(inner)))
}

/// Bytes a decimal of `precision` needs: the fewest whose two's complement
/// range holds 10^precision - 1.
pub(super) fn decimal_len(precision: u8) -> usize {
    let max = 10u128.pow(u32::from(precision.min(38))) - 1;
    (1..=16usize)
        .find(|n| (1u128 << (8 * n - 1)) > max)
        .unwrap_or(16)
}

/// `value` as `len` big-endian two's-complement bytes.
fn sign_extend(value: i128, len: usize) -> Vec<u8> {
    let full = value.to_be_bytes();
    full[16 - len.min(16)..].to_vec()
}

/// A big-endian two's-complement integer of up to 16 bytes.
fn be_signed(bytes: &[u8]) -> Result<i128, SaciError> {
    if bytes.is_empty() || bytes.len() > 16 {
        return Err(SaciError::generic(format!(
            "iceberg: a decimal of {} bytes is not supported",
            bytes.len()
        )));
    }
    let fill = if bytes[0] & 0x80 != 0 { 0xFF } else { 0x00 };
    let mut full = [fill; 16];
    full[16 - bytes.len()..].copy_from_slice(bytes);
    Ok(i128::from_be_bytes(full))
}

/// The shortest big-endian two's-complement form of `value`.
fn minimal_be(value: i128) -> Vec<u8> {
    let full = value.to_be_bytes();
    let mut start = 0;
    while start < 15 {
        let redundant = (full[start] == 0x00 && full[start + 1] & 0x80 == 0)
            || (full[start] == 0xFF && full[start + 1] & 0x80 != 0);
        if !redundant {
            break;
        }
        start += 1;
    }
    full[start..].to_vec()
}

// ── Bounds ────────────────────────────────────────────────────────────────

/// A column bound in the spec's single-value serialisation, or `None` when it
/// cannot be written (NaN, a value outside the type, or over 128 bytes).
pub(super) fn encode_bound(ty: &IType, v: &StatValue) -> Option<Vec<u8>> {
    let bytes = match (ty, v) {
        (IType::Boolean, StatValue::Bool(b)) => vec![u8::from(*b)],
        (IType::Int | IType::Date, StatValue::Int(i)) => {
            i32::try_from(*i).ok()?.to_le_bytes().to_vec()
        }
        (IType::Long | IType::Time | IType::Timestamp | IType::Timestamptz, StatValue::Int(i)) => {
            i.to_le_bytes().to_vec()
        }
        (IType::Float, StatValue::Float(f)) if !f.is_nan() => (*f as f32).to_le_bytes().to_vec(),
        (IType::Double, StatValue::Float(f)) if !f.is_nan() => f.to_le_bytes().to_vec(),
        (IType::Decimal { .. }, StatValue::Decimal(d)) => minimal_be(*d),
        (IType::String, StatValue::Utf8(s)) => s.as_bytes().to_vec(),
        (IType::Binary | IType::Fixed(_) | IType::Uuid, StatValue::Binary(b)) => b.clone(),
        _ => return None,
    };
    (bytes.len() <= MAX_BOUND_BYTES).then_some(bytes)
}

/// The statistic a serialised bound stands for; `None` for a malformed or
/// unsupported one.
pub(super) fn decode_bound(ty: &IType, bytes: &[u8]) -> Option<StatValue> {
    Some(match ty {
        IType::Boolean => StatValue::Bool(*bytes.first()? != 0),
        IType::Int | IType::Date => {
            StatValue::Int(i64::from(i32::from_le_bytes(bytes.try_into().ok()?)))
        }
        IType::Long | IType::Time | IType::Timestamp | IType::Timestamptz => {
            StatValue::Int(i64::from_le_bytes(bytes.try_into().ok()?))
        }
        IType::Float => StatValue::Float(f64::from(f32::from_le_bytes(bytes.try_into().ok()?))),
        IType::Double => StatValue::Float(f64::from_le_bytes(bytes.try_into().ok()?)),
        IType::Decimal { .. } => StatValue::Decimal(be_signed(bytes).ok()?),
        IType::String => StatValue::Utf8(String::from_utf8(bytes.to_vec()).ok()?),
        IType::Binary | IType::Fixed(_) | IType::Uuid => StatValue::Binary(bytes.to_vec()),
        _ => return None,
    })
}

// ── Manifest lists and manifests as values ────────────────────────────────

/// One bound pair over a partition field, as a manifest list summarises it.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct FieldSummary {
    pub contains_null: bool,
    pub contains_nan: Option<bool>,
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
}

/// An entry of a manifest list.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct ManifestFile {
    pub path: String,
    pub length: i64,
    pub spec_id: i32,
    /// 0 for data, 1 for deletes.
    pub content: i32,
    pub sequence_number: i64,
    pub min_sequence_number: i64,
    pub added_snapshot_id: i64,
    pub added_files: i32,
    pub existing_files: i32,
    pub deleted_files: i32,
    pub added_rows: i64,
    pub existing_rows: i64,
    pub deleted_rows: i64,
    pub partitions: Option<Vec<FieldSummary>>,
}

/// A data or delete file of a manifest entry.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct DataFile {
    /// 0 data, 1 position deletes, 2 equality deletes.
    pub content: i32,
    pub path: String,
    pub format: String,
    /// The partition tuple, in spec field order.
    pub partition: Vec<PartVal>,
    pub record_count: i64,
    pub size: i64,
    pub value_counts: BTreeMap<i32, i64>,
    pub null_value_counts: BTreeMap<i32, i64>,
    pub nan_value_counts: BTreeMap<i32, i64>,
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
    pub referenced_data_file: Option<String>,
}

/// An entry of a manifest. After a read the three optional numbers carry the
/// values inherited from the manifest; on a write `None` means "inherit".
#[derive(Debug, Clone, PartialEq)]
pub(super) struct ManifestEntry {
    pub status: i32,
    pub snapshot_id: Option<i64>,
    pub sequence_number: Option<i64>,
    pub file_sequence_number: Option<i64>,
    pub file: DataFile,
}

/// The key/value header of a manifest, as bytes: a rewrite copies it as it was.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct ManifestHeader {
    pub schema: Vec<u8>,
    pub schema_id: Vec<u8>,
    pub spec: Vec<u8>,
    pub spec_id: Vec<u8>,
    pub content: Vec<u8>,
}

/// A manifest read from storage.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct ParsedManifest {
    pub header: ManifestHeader,
    pub entries: Vec<ManifestEntry>,
}

// ── Reading ───────────────────────────────────────────────────────────────

fn record(v: &Value) -> Result<&[(String, Value)], SaciError> {
    match v {
        Value::Record(fields) => Ok(fields),
        Value::Union(_, inner) => record(inner),
        other => Err(SaciError::generic(format!(
            "iceberg: expected an Avro record, found {other:?}"
        ))),
    }
}

fn field<'a>(fields: &'a [(String, Value)], name: &str) -> Option<&'a Value> {
    fields.iter().find(|(n, _)| n == name).map(|(_, v)| v)
}

fn present(v: &Value) -> Option<&Value> {
    match v {
        Value::Null => None,
        Value::Union(_, inner) => present(inner),
        other => Some(other),
    }
}

fn as_i64(v: &Value) -> Option<i64> {
    match present(v)? {
        Value::Int(i) | Value::Date(i) | Value::TimeMillis(i) => Some(i64::from(*i)),
        Value::Long(i)
        | Value::TimeMicros(i)
        | Value::TimestampMillis(i)
        | Value::TimestampMicros(i)
        | Value::TimestampNanos(i)
        | Value::LocalTimestampMillis(i)
        | Value::LocalTimestampMicros(i)
        | Value::LocalTimestampNanos(i) => Some(*i),
        _ => None,
    }
}

fn as_bytes(v: &Value) -> Option<Vec<u8>> {
    match present(v)? {
        Value::Bytes(b) | Value::Fixed(_, b) => Some(b.clone()),
        _ => None,
    }
}

fn required_i64(fields: &[(String, Value)], name: &str) -> Result<i64, SaciError> {
    field(fields, name)
        .and_then(as_i64)
        .ok_or_else(|| SaciError::generic(format!("iceberg: Avro record has no '{name}'")))
}

fn required_str(fields: &[(String, Value)], name: &str) -> Result<String, SaciError> {
    match field(fields, name).and_then(present) {
        Some(Value::String(s)) => Ok(s.clone()),
        _ => Err(SaciError::generic(format!(
            "iceberg: Avro record has no '{name}'"
        ))),
    }
}

fn opt_i64(fields: &[(String, Value)], name: &str) -> Option<i64> {
    field(fields, name).and_then(as_i64)
}

fn int_map(fields: &[(String, Value)], name: &str) -> Result<BTreeMap<i32, i64>, SaciError> {
    let mut out = BTreeMap::new();
    if let Some(Value::Array(items)) = field(fields, name).and_then(present) {
        for item in items {
            let kv = record(item)?;
            let key = required_i64(kv, "key")?;
            out.insert(
                i32::try_from(key)
                    .map_err(|_| SaciError::generic("iceberg: column id out of range"))?,
                required_i64(kv, "value")?,
            );
        }
    }
    Ok(out)
}

fn bytes_map(fields: &[(String, Value)], name: &str) -> Result<BTreeMap<i32, Vec<u8>>, SaciError> {
    let mut out = BTreeMap::new();
    if let Some(Value::Array(items)) = field(fields, name).and_then(present) {
        for item in items {
            let kv = record(item)?;
            let key = required_i64(kv, "key")?;
            if let Some(value) = field(kv, "value").and_then(as_bytes) {
                out.insert(
                    i32::try_from(key)
                        .map_err(|_| SaciError::generic("iceberg: column id out of range"))?,
                    value,
                );
            }
        }
    }
    Ok(out)
}

/// Parse a manifest list.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] when the container or a record is malformed.
pub(super) fn read_manifest_list(bytes: &[u8]) -> Result<Vec<ManifestFile>, SaciError> {
    let reader = Reader::new(bytes).map_err(|e| avro_error("manifest list header", e))?;
    let mut out = Vec::new();
    for value in reader {
        let value = value.map_err(|e| avro_error("manifest list record", e))?;
        let r = record(&value)?;
        let partitions = match field(r, "partitions").and_then(present) {
            Some(Value::Array(items)) => {
                let mut summaries = Vec::with_capacity(items.len());
                for item in items {
                    let s = record(item)?;
                    summaries.push(FieldSummary {
                        contains_null: matches!(
                            field(s, "contains_null").and_then(present),
                            Some(Value::Boolean(true))
                        ),
                        contains_nan: match field(s, "contains_nan").and_then(present) {
                            Some(Value::Boolean(b)) => Some(*b),
                            _ => None,
                        },
                        lower: field(s, "lower_bound").and_then(as_bytes),
                        upper: field(s, "upper_bound").and_then(as_bytes),
                    });
                }
                Some(summaries)
            }
            _ => None,
        };
        let to_i32 = |name: &str| -> Result<i32, SaciError> {
            i32::try_from(required_i64(r, name)?)
                .map_err(|_| SaciError::generic(format!("iceberg: '{name}' out of range")))
        };
        let sequence_number = opt_i64(r, "sequence_number").unwrap_or(0);
        out.push(ManifestFile {
            path: required_str(r, "manifest_path")?,
            length: required_i64(r, "manifest_length")?,
            spec_id: to_i32("partition_spec_id")?,
            content: opt_i64(r, "content").map_or(Ok(0), |c| {
                i32::try_from(c).map_err(|_| SaciError::generic("iceberg: 'content' out of range"))
            })?,
            sequence_number,
            min_sequence_number: opt_i64(r, "min_sequence_number").unwrap_or(sequence_number),
            added_snapshot_id: required_i64(r, "added_snapshot_id")?,
            added_files: to_i32("added_files_count")?,
            existing_files: to_i32("existing_files_count")?,
            deleted_files: to_i32("deleted_files_count")?,
            added_rows: required_i64(r, "added_rows_count")?,
            existing_rows: required_i64(r, "existing_rows_count")?,
            deleted_rows: required_i64(r, "deleted_rows_count")?,
            partitions,
        });
    }
    Ok(out)
}

/// Parse a manifest. `from` supplies what an entry leaves to its manifest: its
/// snapshot id and its sequence numbers.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] when the container or a record is malformed.
pub(super) fn read_manifest(
    bytes: &[u8],
    from: &ManifestFile,
) -> Result<ParsedManifest, SaciError> {
    let reader = Reader::new(bytes).map_err(|e| avro_error("manifest header", e))?;
    let meta = reader.user_metadata();
    let header = ManifestHeader {
        schema: meta.get("schema").cloned().unwrap_or_default(),
        schema_id: meta.get("schema-id").cloned().unwrap_or_default(),
        spec: meta.get("partition-spec").cloned().unwrap_or_default(),
        spec_id: meta.get("partition-spec-id").cloned().unwrap_or_default(),
        content: meta.get("content").cloned().unwrap_or_default(),
    };
    let mut entries = Vec::new();
    for value in reader {
        let value = value.map_err(|e| avro_error("manifest entry", e))?;
        let r = record(&value)?;
        let status = i32::try_from(required_i64(r, "status")?)
            .map_err(|_| SaciError::generic("iceberg: manifest entry status out of range"))?;
        let df = record(
            field(r, "data_file")
                .ok_or_else(|| SaciError::generic("iceberg: manifest entry has no data_file"))?,
        )?;
        let partition = match field(df, "partition") {
            Some(p) => record(p)?
                .iter()
                .map(|(_, v)| PartVal::from_avro(v))
                .collect::<Result<Vec<_>, _>>()?,
            None => Vec::new(),
        };
        let inherited_seq = from.sequence_number;
        let sequence_number = opt_i64(r, "sequence_number").or(Some(inherited_seq));
        entries.push(ManifestEntry {
            status,
            snapshot_id: opt_i64(r, "snapshot_id").or(Some(from.added_snapshot_id)),
            sequence_number,
            file_sequence_number: opt_i64(r, "file_sequence_number").or(sequence_number),
            file: DataFile {
                content: opt_i64(df, "content").map_or(0, |c| c as i32),
                path: required_str(df, "file_path")?,
                format: required_str(df, "file_format")?,
                partition,
                record_count: required_i64(df, "record_count")?,
                size: required_i64(df, "file_size_in_bytes")?,
                value_counts: int_map(df, "value_counts")?,
                null_value_counts: int_map(df, "null_value_counts")?,
                nan_value_counts: int_map(df, "nan_value_counts")?,
                lower_bounds: bytes_map(df, "lower_bounds")?,
                upper_bounds: bytes_map(df, "upper_bounds")?,
                referenced_data_file: match field(df, "referenced_data_file").and_then(present) {
                    Some(Value::String(s)) => Some(s.clone()),
                    _ => None,
                },
            },
        });
    }
    Ok(ParsedManifest { header, entries })
}

// ── Writing ───────────────────────────────────────────────────────────────

fn put_long(buf: &mut Vec<u8>, v: i64) {
    let mut n = ((v << 1) ^ (v >> 63)) as u64;
    while n >= 0x80 {
        buf.push((n & 0x7F) as u8 | 0x80);
        n >>= 7;
    }
    buf.push(n as u8);
}

fn put_bytes(buf: &mut Vec<u8>, bytes: &[u8]) {
    put_long(buf, bytes.len() as i64);
    buf.extend_from_slice(bytes);
}

/// An Avro object container file: `schema_json` byte-exact in the header,
/// `meta` after it, the datums in deflated blocks.
fn container(
    schema_json: &str,
    meta: &[(&str, Vec<u8>)],
    datums: &[Vec<u8>],
) -> Result<Vec<u8>, SaciError> {
    let sync = *uuid::Uuid::now_v7().as_bytes();
    let mut out = b"Obj\x01".to_vec();
    put_long(&mut out, 2 + meta.len() as i64);
    put_bytes(&mut out, b"avro.schema");
    put_bytes(&mut out, schema_json.as_bytes());
    put_bytes(&mut out, b"avro.codec");
    put_bytes(&mut out, b"deflate");
    for (key, value) in meta {
        put_bytes(&mut out, key.as_bytes());
        put_bytes(&mut out, value);
    }
    put_long(&mut out, 0);
    out.extend_from_slice(&sync);
    for block in datums.chunks(BLOCK_RECORDS) {
        let mut raw = Vec::with_capacity(block.iter().map(Vec::len).sum());
        for datum in block {
            raw.extend_from_slice(datum);
        }
        let mut deflate =
            flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
        deflate
            .write_all(&raw)
            .map_err(|e| avro_error("deflating a block", e))?;
        let packed = deflate
            .finish()
            .map_err(|e| avro_error("deflating a block", e))?;
        put_long(&mut out, block.len() as i64);
        put_long(&mut out, packed.len() as i64);
        out.extend_from_slice(&packed);
        out.extend_from_slice(&sync);
    }
    Ok(out)
}

/// Encode each value of `values` as a datum of `schema_json`.
fn datums(schema_json: &str, values: &[Value]) -> Result<Vec<Vec<u8>>, SaciError> {
    let schema = AvroSchema::parse_str(schema_json).map_err(|e| avro_error("schema literal", e))?;
    let writer = GenericDatumWriter::builder(&schema)
        .validate(false)
        .build()
        .map_err(|e| avro_error("datum writer", e))?;
    values
        .iter()
        .map(|value| {
            let mut buf = Vec::new();
            writer
                .write_value_ref(&mut buf, value)
                .map_err(|e| avro_error("encoding a record", e))?;
            Ok(buf)
        })
        .collect()
}

fn union(v: Option<Value>) -> Value {
    match v {
        None => Value::Union(0, Box::new(Value::Null)),
        Some(v) => Value::Union(1, Box::new(v)),
    }
}

fn nullable(name: &str, ty: Json, id: i64) -> Json {
    json!({"name": name, "type": ["null", ty], "default": null, "field-id": id})
}

/// The `manifest_file` record schema.
fn list_schema() -> String {
    json!({
        "type": "record",
        "name": "manifest_file",
        "fields": [
            {"name": "manifest_path", "type": "string", "field-id": 500},
            {"name": "manifest_length", "type": "long", "field-id": 501},
            {"name": "partition_spec_id", "type": "int", "field-id": 502},
            {"name": "content", "type": "int", "field-id": 517},
            {"name": "sequence_number", "type": "long", "field-id": 515},
            {"name": "min_sequence_number", "type": "long", "field-id": 516},
            {"name": "added_snapshot_id", "type": "long", "field-id": 503},
            {"name": "added_files_count", "type": "int", "field-id": 504},
            {"name": "existing_files_count", "type": "int", "field-id": 505},
            {"name": "deleted_files_count", "type": "int", "field-id": 506},
            {"name": "added_rows_count", "type": "long", "field-id": 512},
            {"name": "existing_rows_count", "type": "long", "field-id": 513},
            {"name": "deleted_rows_count", "type": "long", "field-id": 514},
            nullable("partitions", json!({
                "type": "array",
                "items": {
                    "type": "record",
                    "name": "r508",
                    "fields": [
                        {"name": "contains_null", "type": "boolean", "field-id": 509},
                        nullable("contains_nan", json!("boolean"), 518),
                        nullable("lower_bound", json!("bytes"), 510),
                        nullable("upper_bound", json!("bytes"), 511)
                    ]
                },
                "element-id": 508
            }), 507),
            nullable("key_metadata", json!("bytes"), 519)
        ]
    })
    .to_string()
}

/// Write a manifest list for snapshot `snapshot_id`.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] when a record cannot be encoded.
pub(super) fn write_manifest_list(
    manifests: &[ManifestFile],
    snapshot_id: i64,
    parent: Option<i64>,
    sequence_number: i64,
) -> Result<Vec<u8>, SaciError> {
    let values: Vec<Value> = manifests
        .iter()
        .map(|m| {
            let partitions = m.partitions.as_ref().map(|summaries| {
                Value::Array(
                    summaries
                        .iter()
                        .map(|s| {
                            Value::Record(vec![
                                ("contains_null".into(), Value::Boolean(s.contains_null)),
                                (
                                    "contains_nan".into(),
                                    union(s.contains_nan.map(Value::Boolean)),
                                ),
                                (
                                    "lower_bound".into(),
                                    union(s.lower.clone().map(Value::Bytes)),
                                ),
                                (
                                    "upper_bound".into(),
                                    union(s.upper.clone().map(Value::Bytes)),
                                ),
                            ])
                        })
                        .collect(),
                )
            });
            Value::Record(vec![
                ("manifest_path".into(), Value::String(m.path.clone())),
                ("manifest_length".into(), Value::Long(m.length)),
                ("partition_spec_id".into(), Value::Int(m.spec_id)),
                ("content".into(), Value::Int(m.content)),
                ("sequence_number".into(), Value::Long(m.sequence_number)),
                (
                    "min_sequence_number".into(),
                    Value::Long(m.min_sequence_number),
                ),
                ("added_snapshot_id".into(), Value::Long(m.added_snapshot_id)),
                ("added_files_count".into(), Value::Int(m.added_files)),
                ("existing_files_count".into(), Value::Int(m.existing_files)),
                ("deleted_files_count".into(), Value::Int(m.deleted_files)),
                ("added_rows_count".into(), Value::Long(m.added_rows)),
                ("existing_rows_count".into(), Value::Long(m.existing_rows)),
                ("deleted_rows_count".into(), Value::Long(m.deleted_rows)),
                ("partitions".into(), union(partitions)),
                ("key_metadata".into(), union(None)),
            ])
        })
        .collect();
    let schema = list_schema();
    let encoded = datums(&schema, &values)?;
    let meta = [
        ("snapshot-id", snapshot_id.to_string().into_bytes()),
        (
            "parent-snapshot-id",
            parent
                .map_or_else(|| "null".to_string(), |p| p.to_string())
                .into_bytes(),
        ),
        ("sequence-number", sequence_number.to_string().into_bytes()),
        ("format-version", b"2".to_vec()),
    ];
    container(&schema, &meta, &encoded)
}

/// A `key`/`value` record array with `logicalType` `map`, the form Iceberg
/// gives a map whose keys are not strings.
fn map_array(
    record_name: &str,
    key_id: i64,
    value_type: Json,
    value_id: i64,
    outer_id: i64,
    name: &str,
) -> Json {
    nullable(
        name,
        json!({
            "type": "array",
            "logicalType": "map",
            "items": {
                "type": "record",
                "name": record_name,
                "fields": [
                    {"name": "key", "type": "int", "field-id": key_id},
                    {"name": "value", "type": value_type, "field-id": value_id}
                ]
            }
        }),
        outer_id,
    )
}

/// The Avro type of a partition field of result type `ty`. A named type
/// (decimal, fixed, uuid) is defined once per schema and referenced by name
/// after.
fn partition_avro_type(ty: &IType, defined: &mut HashSet<String>) -> Result<Json, SaciError> {
    let mut once = |name: String, definition: Json| {
        if defined.insert(name.clone()) {
            definition
        } else {
            json!(name)
        }
    };
    Ok(match ty {
        IType::Boolean => json!("boolean"),
        IType::Int => json!("int"),
        IType::Long => json!("long"),
        IType::Float => json!("float"),
        IType::Double => json!("double"),
        IType::Date => json!({"type": "int", "logicalType": "date"}),
        IType::Time => json!({"type": "long", "logicalType": "time-micros"}),
        IType::Timestamp => {
            json!({"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": false})
        }
        IType::Timestamptz => {
            json!({"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": true})
        }
        IType::String => json!("string"),
        IType::Binary => json!("bytes"),
        IType::Uuid => once(
            "uuid_fixed".to_string(),
            json!({"type": "fixed", "name": "uuid_fixed", "size": 16, "logicalType": "uuid"}),
        ),
        IType::Fixed(n) => once(
            format!("fixed_{n}"),
            json!({"type": "fixed", "name": format!("fixed_{n}"), "size": n}),
        ),
        IType::Decimal { p, s } => {
            let name = format!("decimal_{p}_{s}");
            once(
                name.clone(),
                json!({
                    "type": "fixed",
                    "name": name,
                    "size": decimal_len(*p),
                    "logicalType": "decimal",
                    "precision": p,
                    "scale": s
                }),
            )
        }
        other => {
            return Err(SaciError::configuration(format!(
                "iceberg: a partition field of type {} is not supported",
                other.name()
            )));
        }
    })
}

/// The `manifest_entry` record schema for tuples of `spec` over `schema`.
fn entry_schema(spec: &PartitionSpec, schema: &IcebergSchema) -> Result<String, SaciError> {
    let mut defined = HashSet::new();
    let mut partition_fields = Vec::new();
    for f in &spec.fields {
        let ty = f.result_type(schema)?;
        let avro = partition_avro_type(&ty, &mut defined)?;
        partition_fields.push(json!({
            "field-id": f.field_id,
            "name": f.name,
            "type": ["null", avro],
            "default": null
        }));
    }
    Ok(json!({
        "type": "record",
        "name": "manifest_entry",
        "fields": [
            {"name": "status", "type": "int", "field-id": 0},
            nullable("snapshot_id", json!("long"), 1),
            nullable("sequence_number", json!("long"), 3),
            nullable("file_sequence_number", json!("long"), 4),
            {"name": "data_file", "field-id": 2, "type": {
                "type": "record",
                "name": "r2",
                "fields": [
                    {"name": "content", "type": "int", "field-id": 134},
                    {"name": "file_path", "type": "string", "field-id": 100},
                    {"name": "file_format", "type": "string", "field-id": 101},
                    {"name": "partition", "field-id": 102, "type": {
                        "type": "record",
                        "name": "r102",
                        "fields": partition_fields
                    }},
                    {"name": "record_count", "type": "long", "field-id": 103},
                    {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
                    map_array("k117_v118", 117, json!("long"), 118, 108, "column_sizes"),
                    map_array("k119_v120", 119, json!("long"), 120, 109, "value_counts"),
                    map_array("k121_v122", 121, json!("long"), 122, 110, "null_value_counts"),
                    map_array("k138_v139", 138, json!("long"), 139, 137, "nan_value_counts"),
                    map_array("k126_v127", 126, json!("bytes"), 127, 125, "lower_bounds"),
                    map_array("k129_v130", 129, json!("bytes"), 130, 128, "upper_bounds"),
                    nullable("key_metadata", json!("bytes"), 131),
                    nullable("split_offsets", json!({
                        "type": "array", "items": "long", "element-id": 133
                    }), 132),
                    nullable("equality_ids", json!({
                        "type": "array", "items": "int", "element-id": 136
                    }), 135),
                    nullable("sort_order_id", json!("int"), 140),
                    nullable("referenced_data_file", json!("string"), 143)
                ]
            }}
        ]
    })
    .to_string())
}

fn int_pairs<V>(map: &BTreeMap<i32, V>, value: impl Fn(&V) -> Value) -> Option<Value> {
    (!map.is_empty()).then(|| {
        Value::Array(
            map.iter()
                .map(|(k, v)| {
                    Value::Record(vec![
                        ("key".into(), Value::Int(*k)),
                        ("value".into(), value(v)),
                    ])
                })
                .collect(),
        )
    })
}

/// Write a manifest whose partition tuples follow `spec`. `header` carries the
/// `schema*` and `partition-spec*` text to record, `data` selects the
/// `content` header.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] for a spec this build cannot type, and
/// [`SaciError::Generic`] when an entry cannot be encoded.
pub(super) fn write_manifest(
    header: &ManifestHeader,
    spec: &PartitionSpec,
    schema: &IcebergSchema,
    entries: &[ManifestEntry],
) -> Result<Vec<u8>, SaciError> {
    let types: Vec<IType> = spec
        .fields
        .iter()
        .map(|f| f.result_type(schema))
        .collect::<Result<_, _>>()?;
    let schema_json = entry_schema(spec, schema)?;
    let mut values = Vec::with_capacity(entries.len());
    for e in entries {
        if e.file.partition.len() != types.len() {
            return Err(SaciError::generic(format!(
                "iceberg: a partition tuple of {} values for a spec of {} fields",
                e.file.partition.len(),
                types.len()
            )));
        }
        let partition = Value::Record(
            spec.fields
                .iter()
                .zip(&types)
                .zip(&e.file.partition)
                .map(|((f, ty), v)| Ok((f.name.clone(), part_to_avro(ty, v)?)))
                .collect::<Result<Vec<_>, SaciError>>()?,
        );
        let f = &e.file;
        let data_file = Value::Record(vec![
            ("content".into(), Value::Int(f.content)),
            ("file_path".into(), Value::String(f.path.clone())),
            ("file_format".into(), Value::String(f.format.clone())),
            ("partition".into(), partition),
            ("record_count".into(), Value::Long(f.record_count)),
            ("file_size_in_bytes".into(), Value::Long(f.size)),
            ("column_sizes".into(), union(None)),
            (
                "value_counts".into(),
                union(int_pairs(&f.value_counts, |v| Value::Long(*v))),
            ),
            (
                "null_value_counts".into(),
                union(int_pairs(&f.null_value_counts, |v| Value::Long(*v))),
            ),
            (
                "nan_value_counts".into(),
                union(int_pairs(&f.nan_value_counts, |v| Value::Long(*v))),
            ),
            (
                "lower_bounds".into(),
                union(int_pairs(&f.lower_bounds, |v| Value::Bytes(v.clone()))),
            ),
            (
                "upper_bounds".into(),
                union(int_pairs(&f.upper_bounds, |v| Value::Bytes(v.clone()))),
            ),
            ("key_metadata".into(), union(None)),
            ("split_offsets".into(), union(None)),
            ("equality_ids".into(), union(None)),
            ("sort_order_id".into(), union(None)),
            (
                "referenced_data_file".into(),
                union(f.referenced_data_file.clone().map(Value::String)),
            ),
        ]);
        values.push(Value::Record(vec![
            ("status".into(), Value::Int(e.status)),
            ("snapshot_id".into(), union(e.snapshot_id.map(Value::Long))),
            (
                "sequence_number".into(),
                union(e.sequence_number.map(Value::Long)),
            ),
            (
                "file_sequence_number".into(),
                union(e.file_sequence_number.map(Value::Long)),
            ),
            ("data_file".into(), data_file),
        ]));
    }
    let encoded = datums(&schema_json, &values)?;
    let meta = [
        ("schema", header.schema.clone()),
        ("schema-id", header.schema_id.clone()),
        ("partition-spec", header.spec.clone()),
        ("partition-spec-id", header.spec_id.clone()),
        ("format-version", b"2".to_vec()),
        (
            "content",
            if header.content.is_empty() {
                b"data".to_vec()
            } else {
                header.content.clone()
            },
        ),
    ];
    container(&schema_json, &meta, &encoded)
}

// ── Partition summaries ───────────────────────────────────────────────────

/// Summarise the tuples of one manifest, field by field, in the form a
/// manifest list holds.
pub(super) fn summarize<'a>(
    types: &[IType],
    tuples: impl IntoIterator<Item = &'a [PartVal]>,
) -> Vec<FieldSummary> {
    let mut out: Vec<(bool, bool, Option<PartVal>, Option<PartVal>)> =
        vec![(false, false, None, None); types.len()];
    for tuple in tuples {
        for (slot, v) in out.iter_mut().zip(tuple) {
            match v {
                PartVal::Null => slot.0 = true,
                PartVal::Float(f) if f.is_nan() => slot.1 = true,
                v => {
                    if slot
                        .2
                        .as_ref()
                        .is_none_or(|lo| v.rank(lo).is_some_and(|o| o.is_lt()))
                    {
                        slot.2 = Some(v.clone());
                    }
                    if slot
                        .3
                        .as_ref()
                        .is_none_or(|hi| v.rank(hi).is_some_and(|o| o.is_gt()))
                    {
                        slot.3 = Some(v.clone());
                    }
                }
            }
        }
    }
    out.into_iter()
        .zip(types)
        .map(|((has_null, has_nan, lo, hi), ty)| FieldSummary {
            contains_null: has_null,
            contains_nan: matches!(ty, IType::Float | IType::Double).then_some(has_nan),
            lower: lo
                .and_then(|v| v.to_stat())
                .and_then(|s| encode_bound(ty, &s)),
            upper: hi
                .and_then(|v| v.to_stat())
                .and_then(|s| encode_bound(ty, &s)),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::super::iceberg::{IField, PField};
    use super::*;

    fn timestamp_schema() -> (PartitionSpec, IcebergSchema) {
        let field = |id, name: &str, ty| IField {
            id,
            name: name.to_string(),
            required: false,
            ty,
            doc: None,
        };
        let schema = IcebergSchema {
            schema_id: 0,
            fields: vec![
                field(1, "at", IType::Timestamptz),
                field(2, "price", IType::Decimal { p: 9, s: 2 }),
                field(3, "day", IType::Date),
            ],
        };
        let spec = PartitionSpec {
            spec_id: 0,
            fields: vec![
                PField {
                    source_id: 1,
                    field_id: 1000,
                    name: "at".into(),
                    transform: "identity".into(),
                },
                PField {
                    source_id: 2,
                    field_id: 1001,
                    name: "price".into(),
                    transform: "identity".into(),
                },
            ],
        };
        (spec, schema)
    }

    fn entry(partition: Vec<PartVal>) -> ManifestEntry {
        ManifestEntry {
            status: STATUS_ADDED,
            snapshot_id: Some(7),
            sequence_number: None,
            file_sequence_number: None,
            file: DataFile {
                content: 0,
                path: "s3://b/t/data/f.parquet".into(),
                format: "PARQUET".into(),
                partition,
                record_count: 5,
                size: 500,
                value_counts: BTreeMap::from([(1, 5)]),
                null_value_counts: BTreeMap::from([(1, 0)]),
                nan_value_counts: BTreeMap::new(),
                lower_bounds: BTreeMap::from([(1, vec![1, 0, 0, 0, 0, 0, 0, 0])]),
                upper_bounds: BTreeMap::from([(1, vec![9, 0, 0, 0, 0, 0, 0, 0])]),
                referenced_data_file: None,
            },
        }
    }

    fn listed(path: &str) -> ManifestFile {
        ManifestFile {
            path: path.into(),
            length: 1,
            spec_id: 0,
            content: 0,
            sequence_number: 3,
            min_sequence_number: 3,
            added_snapshot_id: 7,
            added_files: 1,
            existing_files: 0,
            deleted_files: 0,
            added_rows: 5,
            existing_rows: 0,
            deleted_rows: 0,
            partitions: None,
        }
    }

    #[test]
    fn ocf_framing_round_trips() {
        let (spec, schema) = timestamp_schema();
        let header = ManifestHeader {
            schema: b"{\"type\":\"struct\"}".to_vec(),
            schema_id: b"0".to_vec(),
            spec: b"[]".to_vec(),
            spec_id: b"0".to_vec(),
            content: b"data".to_vec(),
        };
        let tuple = vec![
            PartVal::Int(1_700_000_000_000_000),
            PartVal::Decimal(12_345),
        ];
        let bytes = write_manifest(&header, &spec, &schema, &[entry(tuple.clone())]).unwrap();

        let reader = Reader::new(&bytes[..]).unwrap();
        let meta = reader.user_metadata();
        for key in [
            "schema",
            "schema-id",
            "partition-spec",
            "partition-spec-id",
            "format-version",
            "content",
        ] {
            assert!(meta.contains_key(key), "header lacks {key}");
        }
        assert_eq!(meta["format-version"], b"2");
        assert_eq!(meta["content"], b"data");
        // The literal is in the header as written, logical types and all.
        let text = String::from_utf8_lossy(&bytes);
        for needle in [
            "\"field-id\":100",
            "\"logicalType\":\"map\"",
            "\"element-id\":133",
            "\"adjust-to-utc\":true",
            "\"name\":\"decimal_9_2\"",
        ] {
            assert!(text.contains(needle), "the header lacks {needle}");
        }

        // And back, with the manifest's own numbers filled in.
        let parsed = read_manifest(&bytes, &listed("m")).unwrap();
        assert_eq!(parsed.header.spec_id, b"0");
        assert_eq!(parsed.entries.len(), 1);
        let e = &parsed.entries[0];
        assert_eq!(e.status, STATUS_ADDED);
        assert_eq!(
            (e.snapshot_id, e.sequence_number, e.file_sequence_number),
            (Some(7), Some(3), Some(3))
        );
        assert_eq!(e.file.partition, tuple);
        assert_eq!(e.file.lower_bounds[&1], vec![1, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(e.file.path, "s3://b/t/data/f.parquet");

        // A list too, with the partition summaries.
        let mut m = listed("s3://b/t/metadata/m.avro");
        m.partitions = Some(summarize(
            &[IType::Timestamptz, IType::Decimal { p: 9, s: 2 }],
            [tuple.as_slice()],
        ));
        let list = write_manifest_list(std::slice::from_ref(&m), 7, None, 3).unwrap();
        let read = read_manifest_list(&list).unwrap();
        assert_eq!(read, vec![m]);
        let reader = Reader::new(&list[..]).unwrap();
        assert_eq!(reader.user_metadata()["snapshot-id"], b"7");
        assert_eq!(reader.user_metadata()["parent-snapshot-id"], b"null");
    }

    #[test]
    fn partval_and_bounds() {
        // Date and timestamp values read the same however Avro typed them.
        assert_eq!(PartVal::from_avro(&Value::Int(5)).unwrap(), PartVal::Int(5));
        assert_eq!(
            PartVal::from_avro(&Value::Date(5)).unwrap(),
            PartVal::Int(5)
        );
        assert_eq!(
            PartVal::from_avro(&Value::Long(7)).unwrap(),
            PartVal::Int(7)
        );
        assert_eq!(
            PartVal::from_avro(&Value::TimestampMicros(7)).unwrap(),
            PartVal::Int(7)
        );
        assert_eq!(
            PartVal::from_avro(&Value::Union(0, Box::new(Value::Null))).unwrap(),
            PartVal::Null
        );
        assert_eq!(
            PartVal::from_avro(&Value::Union(1, Box::new(Value::String("eu".into())))).unwrap(),
            PartVal::Str("eu".into())
        );

        // A transform this build does not know is refused when a rewrite needs its type.
        let (_, schema) = timestamp_schema();
        let unknown = PField {
            source_id: 1,
            field_id: 1000,
            name: "x".into(),
            transform: "frobnicate".into(),
        };
        let e = unknown.result_type(&schema).unwrap_err();
        assert_eq!(e.category(), "configuration");
        assert!(e.message().contains("frobnicate"), "{e}");
        let bucket = PField {
            transform: "bucket[16]".into(),
            ..unknown.clone()
        };
        assert_eq!(bucket.result_type(&schema).unwrap(), IType::Int);
        let day = PField {
            transform: "day".into(),
            ..unknown
        };
        assert_eq!(day.result_type(&schema).unwrap(), IType::Date);

        let decimal = IType::Decimal { p: 9, s: 2 };
        let cases: Vec<(IType, StatValue, Vec<u8>)> = vec![
            (IType::Long, StatValue::Int(1), vec![1, 0, 0, 0, 0, 0, 0, 0]),
            (IType::Int, StatValue::Int(-1), vec![0xFF, 0xFF, 0xFF, 0xFF]),
            (decimal.clone(), StatValue::Decimal(-1), vec![0xFF]),
            (decimal.clone(), StatValue::Decimal(0), vec![0x00]),
            (decimal.clone(), StatValue::Decimal(128), vec![0x00, 0x80]),
            (decimal.clone(), StatValue::Decimal(-128), vec![0x80]),
            (decimal, StatValue::Decimal(-129), vec![0xFF, 0x7F]),
            (IType::String, StatValue::Utf8("é".into()), vec![0xC3, 0xA9]),
            (
                IType::Float,
                StatValue::Float(1.5),
                vec![0x00, 0x00, 0xC0, 0x3F],
            ),
            (IType::Boolean, StatValue::Bool(true), vec![1]),
        ];
        for (ty, stat, bytes) in cases {
            assert_eq!(
                encode_bound(&ty, &stat),
                Some(bytes.clone()),
                "{ty:?} {stat:?}"
            );
            assert_eq!(decode_bound(&ty, &bytes), Some(stat), "{ty:?}");
        }
        assert_eq!(
            encode_bound(&IType::Double, &StatValue::Float(f64::NAN)),
            None
        );
        assert_eq!(
            encode_bound(&IType::String, &StatValue::Utf8("x".repeat(129))),
            None
        );
        assert_eq!(encode_bound(&IType::Int, &StatValue::Int(i64::MAX)), None);

        // Partition summaries bound the non-null values.
        let tuples = [
            vec![PartVal::Str("b".into())],
            vec![PartVal::Null],
            vec![PartVal::Str("a".into())],
        ];
        let s = summarize(&[IType::String], tuples.iter().map(Vec::as_slice));
        assert!(s[0].contains_null);
        assert_eq!(s[0].lower.as_deref(), Some(&b"a"[..]));
        assert_eq!(s[0].upper.as_deref(), Some(&b"b"[..]));
    }

    #[test]
    fn reads_pyiceberg_manifest() {
        let bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/iceberg/pyiceberg-v2-data.avro"
        ));
        let parsed = read_manifest(bytes, &listed("m")).unwrap();
        assert_eq!(parsed.entries.len(), 2);
        let e = &parsed.entries[0];
        assert_eq!(
            e.file.path,
            "s3://bucket/table/data/category=c0/00000.parquet"
        );
        assert_eq!((e.file.record_count, e.file.size), (100, 1000));
        assert_eq!(e.status, STATUS_ADDED);
        assert_eq!((e.snapshot_id, e.sequence_number), (Some(7), Some(1)));
        assert_eq!(
            e.file.null_value_counts,
            BTreeMap::from([(1, 0), (2, 0), (3, 1)])
        );
        assert_eq!(e.file.nan_value_counts, BTreeMap::from([(3, 0)]));
        assert_eq!(e.file.partition, [PartVal::Str("c0".into())]);
        assert_eq!(
            decode_bound(&IType::Long, &e.file.lower_bounds[&1]),
            Some(StatValue::Int(0))
        );
        assert_eq!(
            decode_bound(&IType::String, &e.file.lower_bounds[&2]),
            Some(StatValue::Utf8("c0".into()))
        );
        assert_eq!(
            decode_bound(&IType::Long, &e.file.upper_bounds[&1]),
            Some(StatValue::Int(0x32))
        );
        let second = &parsed.entries[1];
        assert_eq!(second.file.record_count, 101);
        assert_eq!(second.file.partition, [PartVal::Str("c1".into())]);
        assert_eq!(parsed.header.spec_id, b"0");
        assert!(String::from_utf8_lossy(&parsed.header.spec).contains("\"category\""));
    }
}
