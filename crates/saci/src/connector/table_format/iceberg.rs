//! Apache Iceberg v2 file-system tables: `metadata/v<N>.metadata.json`,
//! Avro manifests and manifest lists, Parquet data files and position deletes.
//!
//! Metadata is kept as a `serde_json::Value` and a commit changes only the keys
//! it owns, so what other engines wrote (`refs`, `statistics`,
//! `identifier-field-ids`) survives. A commit is `put_if_not_exists` of the next
//! `v<N>.metadata.json`; losing that race is `Ok(None)`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Read as _;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Int32Array, Int64Array,
    RecordBatch, RecordBatchOptions, StringArray, TimestampMicrosecondArray, new_null_array,
};
use arrow_cast::{CastOptions, can_cast_types, cast_with_options};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use arrow_select::filter::filter_record_batch;
use bytes::Bytes;
use chrono::{DateTime, NaiveDate};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Value as Json, json};

use super::iceberg_manifest::{
    DataFile, ManifestEntry, ManifestFile, ManifestHeader, PartVal, STATUS_ADDED, STATUS_DELETED,
    STATUS_EXISTING, decode_bound, encode_bound, read_manifest, read_manifest_list, summarize,
    write_manifest, write_manifest_list,
};
use super::{
    ColumnStats, DataFileEntry, LoadScope, TableCommit, TableOp, TableSnapshot, TableStorage,
    blocking,
};
use crate::connector::partition::{PartitionFilter, synth_partition_column};
use crate::error::SaciError;

#[cfg(test)]
mod tests;

const FIELD_ID: &str = "PARQUET:field_id";
const METADATA_DIR: &str = "metadata";
const HINT: &str = "metadata/version-hint.text";
/// Manifests of one spec below this size are merged once enough pile up.
const SMALL_MANIFEST_BYTES: i64 = 8 * 1024 * 1024;
/// Small manifests that trigger a merge.
const MERGE_THRESHOLD: usize = 100;
/// `metadata-log` entries kept.
const METADATA_LOG_CAP: usize = 100;
/// Manifests fetched at once.
const MANIFESTS_IN_FLIGHT: usize = 16;
/// Parquet field ids of a position-delete file's columns.
const POS_DELETE_PATH_NAME: &str = "file_path";
const POS_DELETE_POS_NAME: &str = "pos";

fn configuration(msg: impl Into<String>) -> SaciError {
    SaciError::configuration(msg.into())
}

fn generic(msg: impl Into<String>) -> SaciError {
    SaciError::generic(msg.into())
}

// ── Types ─────────────────────────────────────────────────────────────────

/// An Iceberg type.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum IType {
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Decimal {
        p: u8,
        s: u8,
    },
    Date,
    Time,
    Timestamp,
    Timestamptz,
    String,
    Uuid,
    Fixed(u32),
    Binary,
    Struct(Vec<IField>),
    List {
        element_id: i32,
        element_required: bool,
        element: Box<IType>,
    },
    Map {
        key_id: i32,
        key: Box<IType>,
        value_id: i32,
        value_required: bool,
        value: Box<IType>,
    },
}

/// A named, numbered field of a struct or of the schema.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct IField {
    pub id: i32,
    pub name: String,
    pub required: bool,
    pub ty: IType,
    pub doc: Option<String>,
}

impl IType {
    /// The type as Iceberg spells it.
    pub(super) fn name(&self) -> String {
        match self {
            Self::Boolean => "boolean".into(),
            Self::Int => "int".into(),
            Self::Long => "long".into(),
            Self::Float => "float".into(),
            Self::Double => "double".into(),
            Self::Decimal { p, s } => format!("decimal({p}, {s})"),
            Self::Date => "date".into(),
            Self::Time => "time".into(),
            Self::Timestamp => "timestamp".into(),
            Self::Timestamptz => "timestamptz".into(),
            Self::String => "string".into(),
            Self::Uuid => "uuid".into(),
            Self::Fixed(n) => format!("fixed[{n}]"),
            Self::Binary => "binary".into(),
            Self::Struct(_) => "struct".into(),
            Self::List { .. } => "list".into(),
            Self::Map { .. } => "map".into(),
        }
    }

    fn is_primitive(&self) -> bool {
        !matches!(self, Self::Struct(_) | Self::List { .. } | Self::Map { .. })
    }

    /// Types a partition identity may be taken over on write.
    fn identity_ok(&self) -> bool {
        matches!(
            self,
            Self::Boolean
                | Self::Int
                | Self::Long
                | Self::String
                | Self::Date
                | Self::Timestamp
                | Self::Timestamptz
                | Self::Decimal { .. }
        )
    }
}

/// The columns of a table schema.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct IcebergSchema {
    pub schema_id: i32,
    pub fields: Vec<IField>,
}

impl IcebergSchema {
    pub(super) fn field_by_name(&self, name: &str) -> Option<&IField> {
        self.fields.iter().find(|f| f.name == name)
    }

    pub(super) fn field_by_id(&self, id: i32) -> Option<&IField> {
        self.fields.iter().find(|f| f.id == id)
    }

    /// The largest field id, nested ones included.
    fn max_id(&self) -> i32 {
        fn walk(ty: &IType, max: &mut i32) {
            match ty {
                IType::Struct(fields) => {
                    for f in fields {
                        *max = (*max).max(f.id);
                        walk(&f.ty, max);
                    }
                }
                IType::List {
                    element_id,
                    element,
                    ..
                } => {
                    *max = (*max).max(*element_id);
                    walk(element, max);
                }
                IType::Map {
                    key_id,
                    key,
                    value_id,
                    value,
                    ..
                } => {
                    *max = (*max).max(*key_id).max(*value_id);
                    walk(key, max);
                    walk(value, max);
                }
                _ => {}
            }
        }
        let mut max = 0;
        for f in &self.fields {
            max = max.max(f.id);
            walk(&f.ty, &mut max);
        }
        max
    }

    /// The schema as plain Arrow: no field-id metadata.
    pub(super) fn to_arrow(&self) -> Result<Arc<Schema>, SaciError> {
        Ok(Arc::new(Schema::new(arrow_fields(&self.fields)?)))
    }
}

fn arrow_fields(fields: &[IField]) -> Result<Vec<Field>, SaciError> {
    fields
        .iter()
        .map(|f| Ok(Field::new(&f.name, to_arrow(&f.ty)?, !f.required)))
        .collect()
}

/// The Arrow type a table type reads as.
pub(super) fn to_arrow(ty: &IType) -> Result<DataType, SaciError> {
    Ok(match ty {
        IType::Boolean => DataType::Boolean,
        IType::Int => DataType::Int32,
        IType::Long => DataType::Int64,
        IType::Float => DataType::Float32,
        IType::Double => DataType::Float64,
        IType::Decimal { p, s } => {
            if *p == 0 || *p > 38 {
                return Err(configuration(format!(
                    "iceberg: decimal({p}, {s}) is wider than the 38 digits Arrow holds"
                )));
            }
            DataType::Decimal128(*p, *s as i8)
        }
        IType::Date => DataType::Date32,
        IType::Time => DataType::Time64(TimeUnit::Microsecond),
        IType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
        IType::Timestamptz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        IType::String => DataType::Utf8,
        IType::Uuid => DataType::FixedSizeBinary(16),
        IType::Fixed(n) => DataType::FixedSizeBinary(i32::try_from(*n).map_err(|_| {
            configuration(format!("iceberg: fixed[{n}] is wider than Arrow holds"))
        })?),
        IType::Binary => DataType::Binary,
        IType::Struct(fields) => DataType::Struct(Fields::from(arrow_fields(fields)?)),
        IType::List {
            element_required,
            element,
            ..
        } => DataType::List(Arc::new(Field::new(
            "element",
            to_arrow(element)?,
            !element_required,
        ))),
        IType::Map {
            key,
            value,
            value_required,
            ..
        } => DataType::Map(
            Arc::new(Field::new(
                "key_value",
                DataType::Struct(Fields::from(vec![
                    Field::new("key", to_arrow(key)?, false),
                    Field::new("value", to_arrow(value)?, !value_required),
                ])),
                false,
            )),
            false,
        ),
    })
}

/// The table type an Arrow type is written as, with every id `0` until
/// [`assign_ids`] numbers it. `column` names it in the refusal.
fn from_arrow(column: &str, dt: &DataType) -> Result<IType, SaciError> {
    let refuse = || {
        configuration(format!(
            "iceberg: column '{column}' has Arrow type {dt:?}, which an Iceberg v2 table cannot hold (supported: Boolean, Int32, Int64, Float32, Float64, Decimal128, Date32, Time64(µs), Timestamp(µs) with no zone or UTC, Utf8, Binary, FixedSizeBinary, List, Struct)"
        ))
    };
    Ok(match dt {
        DataType::Boolean => IType::Boolean,
        DataType::Int32 => IType::Int,
        DataType::Int64 => IType::Long,
        DataType::Float32 => IType::Float,
        DataType::Float64 => IType::Double,
        DataType::Decimal128(p, s) if (1..=38).contains(p) && (0..=*p as i8).contains(s) => {
            IType::Decimal { p: *p, s: *s as u8 }
        }
        DataType::Date32 => IType::Date,
        DataType::Time64(TimeUnit::Microsecond) => IType::Time,
        DataType::Timestamp(TimeUnit::Microsecond, None) => IType::Timestamp,
        DataType::Timestamp(TimeUnit::Microsecond, Some(tz))
            if matches!(tz.as_ref(), "UTC" | "+00:00" | "Z" | "utc") =>
        {
            IType::Timestamptz
        }
        DataType::Utf8 => IType::String,
        DataType::Binary => IType::Binary,
        DataType::FixedSizeBinary(n) => IType::Fixed(u32::try_from(*n).map_err(|_| refuse())?),
        DataType::List(item) => IType::List {
            element_id: 0,
            element_required: !item.is_nullable(),
            element: Box::new(from_arrow(&format!("{column}.element"), item.data_type())?),
        },
        DataType::Struct(fields) => IType::Struct(
            fields
                .iter()
                .map(|f| {
                    Ok(IField {
                        id: 0,
                        name: f.name().clone(),
                        required: !f.is_nullable(),
                        ty: from_arrow(&format!("{column}.{}", f.name()), f.data_type())?,
                        doc: None,
                    })
                })
                .collect::<Result<_, SaciError>>()?,
        ),
        _ => return Err(refuse()),
    })
}

/// Parse a type from table metadata.
pub(super) fn parse_type(v: &Json) -> Result<IType, SaciError> {
    match v {
        Json::String(s) => {
            let s = s.trim();
            Ok(match s {
                "boolean" => IType::Boolean,
                "int" => IType::Int,
                "long" => IType::Long,
                "float" => IType::Float,
                "double" => IType::Double,
                "date" => IType::Date,
                "time" => IType::Time,
                "timestamp" => IType::Timestamp,
                "timestamptz" => IType::Timestamptz,
                "string" => IType::String,
                "uuid" => IType::Uuid,
                "binary" => IType::Binary,
                _ => {
                    if let Some(n) = s.strip_prefix("fixed[").and_then(|r| r.strip_suffix(']')) {
                        IType::Fixed(
                            n.trim()
                                .parse()
                                .map_err(|_| generic(format!("iceberg: bad fixed type '{s}'")))?,
                        )
                    } else if let Some(args) =
                        s.strip_prefix("decimal(").and_then(|r| r.strip_suffix(')'))
                    {
                        let (p, sc) = args
                            .split_once(',')
                            .ok_or_else(|| generic(format!("iceberg: bad decimal type '{s}'")))?;
                        let bad = |_| generic(format!("iceberg: bad decimal type '{s}'"));
                        IType::Decimal {
                            p: p.trim().parse().map_err(bad)?,
                            s: sc.trim().parse().map_err(bad)?,
                        }
                    } else {
                        return Err(configuration(format!(
                            "iceberg: type '{s}' is not part of Iceberg v2 or is not supported"
                        )));
                    }
                }
            })
        }
        Json::Object(o) => match o.get("type").and_then(Json::as_str) {
            Some("struct") => Ok(IType::Struct(parse_fields(o.get("fields"))?)),
            Some("list") => Ok(IType::List {
                element_id: json_i32(o.get("element-id"), "element-id")?,
                element_required: o
                    .get("element-required")
                    .and_then(Json::as_bool)
                    .unwrap_or(false),
                element: Box::new(parse_type(
                    o.get("element")
                        .ok_or_else(|| generic("iceberg: a list type has no element"))?,
                )?),
            }),
            Some("map") => Ok(IType::Map {
                key_id: json_i32(o.get("key-id"), "key-id")?,
                key: Box::new(parse_type(
                    o.get("key")
                        .ok_or_else(|| generic("iceberg: a map type has no key"))?,
                )?),
                value_id: json_i32(o.get("value-id"), "value-id")?,
                value_required: o
                    .get("value-required")
                    .and_then(Json::as_bool)
                    .unwrap_or(false),
                value: Box::new(parse_type(
                    o.get("value")
                        .ok_or_else(|| generic("iceberg: a map type has no value"))?,
                )?),
            }),
            other => Err(generic(format!("iceberg: unknown type kind {other:?}"))),
        },
        other => Err(generic(format!("iceberg: bad type {other}"))),
    }
}

fn json_i32(v: Option<&Json>, what: &str) -> Result<i32, SaciError> {
    v.and_then(Json::as_i64)
        .and_then(|n| i32::try_from(n).ok())
        .ok_or_else(|| generic(format!("iceberg: metadata has no integer '{what}'")))
}

fn parse_fields(v: Option<&Json>) -> Result<Vec<IField>, SaciError> {
    v.and_then(Json::as_array)
        .ok_or_else(|| generic("iceberg: a struct has no fields"))?
        .iter()
        .map(|f| {
            Ok(IField {
                id: json_i32(f.get("id"), "id")?,
                name: f
                    .get("name")
                    .and_then(Json::as_str)
                    .ok_or_else(|| generic("iceberg: a field has no name"))?
                    .to_string(),
                required: f.get("required").and_then(Json::as_bool).unwrap_or(false),
                ty: parse_type(
                    f.get("type")
                        .ok_or_else(|| generic("iceberg: a field has no type"))?,
                )?,
                doc: f.get("doc").and_then(Json::as_str).map(str::to_string),
            })
        })
        .collect()
}

/// A type as table metadata writes it.
pub(super) fn type_json(ty: &IType) -> Json {
    match ty {
        IType::Struct(fields) => json!({"type": "struct", "fields": fields_json(fields)}),
        IType::List {
            element_id,
            element_required,
            element,
        } => json!({
            "type": "list",
            "element-id": element_id,
            "element-required": element_required,
            "element": type_json(element)
        }),
        IType::Map {
            key_id,
            key,
            value_id,
            value_required,
            value,
        } => json!({
            "type": "map",
            "key-id": key_id,
            "key": type_json(key),
            "value-id": value_id,
            "value-required": value_required,
            "value": type_json(value)
        }),
        primitive => Json::String(primitive.name().replace(", ", ",")),
    }
}

fn fields_json(fields: &[IField]) -> Json {
    Json::Array(
        fields
            .iter()
            .map(|f| {
                let mut o = json!({
                    "id": f.id,
                    "name": f.name,
                    "required": f.required,
                    "type": type_json(&f.ty)
                });
                if let (Some(doc), Some(map)) = (&f.doc, o.as_object_mut()) {
                    map.insert("doc".into(), Json::String(doc.clone()));
                }
                o
            })
            .collect(),
    )
}

fn schema_json(schema: &IcebergSchema, identifier_field_ids: Option<&Json>) -> Json {
    let mut o = json!({
        "type": "struct",
        "schema-id": schema.schema_id,
        "fields": fields_json(&schema.fields)
    });
    if let (Some(ids), Some(map)) = (identifier_field_ids, o.as_object_mut()) {
        map.insert("identifier-field-ids".into(), ids.clone());
    }
    o
}

fn parse_schema(v: &Json) -> Result<IcebergSchema, SaciError> {
    Ok(IcebergSchema {
        schema_id: v
            .get("schema-id")
            .and_then(Json::as_i64)
            .and_then(|n| i32::try_from(n).ok())
            .unwrap_or(0),
        fields: parse_fields(v.get("fields"))?,
    })
}

// ── Partition specs ───────────────────────────────────────────────────────

/// One field of a partition spec.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct PField {
    pub source_id: i32,
    pub field_id: i32,
    pub name: String,
    pub transform: String,
}

/// A partition spec.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct PartitionSpec {
    pub spec_id: i32,
    pub fields: Vec<PField>,
}

impl PField {
    /// The type of this field's partition values over `schema`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] for a transform this build does not
    /// know and for a source column the schema lacks.
    pub(super) fn result_type(&self, schema: &IcebergSchema) -> Result<IType, SaciError> {
        let source = || {
            schema
                .field_by_id(self.source_id)
                .map(|f| f.ty.clone())
                .ok_or_else(|| {
                    configuration(format!(
                        "iceberg: partition field '{}' names source column {}, which the schema lacks",
                        self.name, self.source_id
                    ))
                })
        };
        let t = self.transform.as_str();
        match t {
            "identity" | "void" => source(),
            "year" | "month" | "hour" => Ok(IType::Int),
            "day" => Ok(IType::Date),
            _ if t.starts_with("bucket[") => Ok(IType::Int),
            _ if t.starts_with("truncate[") => source(),
            other => Err(configuration(format!(
                "iceberg: partition transform '{other}' is not supported"
            ))),
        }
    }
}

impl PartitionSpec {
    fn parse(v: &Json) -> Result<Self, SaciError> {
        let fields = v
            .get("fields")
            .and_then(Json::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .map(|f| {
                Ok(PField {
                    source_id: json_i32(f.get("source-id"), "source-id")?,
                    field_id: json_i32(f.get("field-id"), "field-id")?,
                    name: f
                        .get("name")
                        .and_then(Json::as_str)
                        .ok_or_else(|| generic("iceberg: a partition field has no name"))?
                        .to_string(),
                    transform: f
                        .get("transform")
                        .and_then(Json::as_str)
                        .ok_or_else(|| generic("iceberg: a partition field has no transform"))?
                        .to_string(),
                })
            })
            .collect::<Result<_, SaciError>>()?;
        Ok(Self {
            spec_id: v
                .get("spec-id")
                .and_then(Json::as_i64)
                .and_then(|n| i32::try_from(n).ok())
                .unwrap_or(0),
            fields,
        })
    }

    fn fields_json(&self) -> Json {
        Json::Array(
            self.fields
                .iter()
                .map(|f| {
                    json!({
                        "name": f.name,
                        "transform": f.transform,
                        "source-id": f.source_id,
                        "field-id": f.field_id
                    })
                })
                .collect(),
        )
    }

    fn json(&self) -> Json {
        json!({"spec-id": self.spec_id, "fields": self.fields_json()})
    }

    /// The names of the identity-partitioned source columns.
    fn identity_columns(&self, schema: &IcebergSchema) -> Vec<String> {
        self.fields
            .iter()
            .filter(|f| f.transform == "identity")
            .filter_map(|f| schema.field_by_id(f.source_id).map(|c| c.name.clone()))
            .collect()
    }
}

// ── Field ids ─────────────────────────────────────────────────────────────

/// What [`assign_ids`] settled.
#[derive(Debug, Clone)]
pub(super) struct Assigned {
    pub schema: IcebergSchema,
    pub last_column_id: i32,
    /// The table's schema, or a new table's, differs from the one it was based on.
    pub changed: bool,
}

fn promotable(from: &IType, to: &IType) -> bool {
    match (from, to) {
        (IType::Int, IType::Long) | (IType::Float, IType::Double) => true,
        (IType::Decimal { p: p1, s: s1 }, IType::Decimal { p: p2, s: s2 }) => s1 == s2 && p2 > p1,
        _ => false,
    }
}

fn same_shape(a: &IType, b: &IType) -> bool {
    match (a, b) {
        (IType::Struct(x), IType::Struct(y)) => {
            x.len() == y.len()
                && x.iter().zip(y).all(|(f, g)| {
                    f.name == g.name && f.required == g.required && same_shape(&f.ty, &g.ty)
                })
        }
        (
            IType::List {
                element_required: r1,
                element: e1,
                ..
            },
            IType::List {
                element_required: r2,
                element: e2,
                ..
            },
        ) => r1 == r2 && same_shape(e1, e2),
        (
            IType::Map {
                key: k1,
                value_required: r1,
                value: v1,
                ..
            },
            IType::Map {
                key: k2,
                value_required: r2,
                value: v2,
                ..
            },
        ) => r1 == r2 && same_shape(k1, k2) && same_shape(v1, v2),
        (IType::Fixed(16), IType::Uuid) | (IType::Uuid, IType::Fixed(16)) => true,
        _ => a == b,
    }
}

/// Number the ids of a type new to the table, pre-order.
fn number(ty: &IType, next: &mut i32) -> IType {
    match ty {
        IType::Struct(fields) => IType::Struct(number_fields(fields, next)),
        IType::List {
            element_required,
            element,
            ..
        } => {
            let element_id = *next;
            *next += 1;
            IType::List {
                element_id,
                element_required: *element_required,
                element: Box::new(number(element, next)),
            }
        }
        IType::Map {
            key,
            value_required,
            value,
            ..
        } => {
            let key_id = *next;
            let value_id = *next + 1;
            *next += 2;
            IType::Map {
                key_id,
                key: Box::new(number(key, next)),
                value_id,
                value_required: *value_required,
                value: Box::new(number(value, next)),
            }
        }
        other => other.clone(),
    }
}

fn number_fields(fields: &[IField], next: &mut i32) -> Vec<IField> {
    fields
        .iter()
        .map(|f| {
            let id = *next;
            *next += 1;
            IField {
                id,
                name: f.name.clone(),
                required: f.required,
                ty: number(&f.ty, next),
                doc: f.doc.clone(),
            }
        })
        .collect()
}

/// Settle the ids of `incoming` against the table it writes to.
///
/// Columns match by name. A table column keeps its id and its optionality; a new
/// column takes the next id after `last_column_id`, in pre-order. Without
/// `evolution` the two column sets must be equal; with it the sink may add
/// nullable columns, omit optional ones and widen `int`, `float` and `decimal`.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] naming the column that cannot be
/// reconciled.
pub(super) fn assign_ids(
    incoming: &Schema,
    base: Option<(&IcebergSchema, i32)>,
    evolution: bool,
) -> Result<Assigned, SaciError> {
    let inc: Vec<IField> = incoming
        .fields()
        .iter()
        .map(|f| {
            Ok(IField {
                id: 0,
                name: f.name().clone(),
                required: !f.is_nullable(),
                ty: from_arrow(f.name(), f.data_type())?,
                doc: None,
            })
        })
        .collect::<Result<_, SaciError>>()?;
    let Some((base, last_column_id)) = base else {
        let mut next = 1;
        let fields = number_fields(&inc, &mut next);
        return Ok(Assigned {
            schema: IcebergSchema {
                schema_id: 0,
                fields,
            },
            last_column_id: next - 1,
            changed: true,
        });
    };
    let mut next = last_column_id + 1;
    let mut fields: Vec<IField> = Vec::with_capacity(base.fields.len());
    for existing in &base.fields {
        match inc.iter().find(|f| f.name == existing.name) {
            Some(f) => {
                if existing.required && !f.required {
                    return Err(configuration(format!(
                        "iceberg: column '{}' is required in the table, but the sink's column is nullable",
                        existing.name
                    )));
                }
                fields.push(IField {
                    ty: merge_type(&existing.name, &f.ty, &existing.ty, evolution)?,
                    ..existing.clone()
                });
            }
            None if evolution && !existing.required => fields.push(existing.clone()),
            None => {
                return Err(configuration(format!(
                    "iceberg: the table has column '{}' that the sink does not write{}",
                    existing.name,
                    if existing.required {
                        " (it is required)"
                    } else {
                        " (set schema_evolution=#true to leave out optional columns)"
                    }
                )));
            }
        }
    }
    for f in &inc {
        if base.field_by_name(&f.name).is_some() {
            continue;
        }
        if !evolution {
            return Err(configuration(format!(
                "iceberg: the sink writes column '{}', which the table lacks (set schema_evolution=#true to add it)",
                f.name
            )));
        }
        if f.required {
            return Err(configuration(format!(
                "iceberg: new column '{}' must be nullable: rows already in the table have no value for it",
                f.name
            )));
        }
        let id = next;
        next += 1;
        fields.push(IField {
            id,
            name: f.name.clone(),
            required: false,
            ty: number(&f.ty, &mut next),
            doc: None,
        });
    }
    let schema = IcebergSchema {
        schema_id: base.schema_id,
        fields,
    };
    let changed = schema.fields != base.fields;
    let mut out = schema;
    if changed {
        out.schema_id = base.schema_id + 1;
    }
    let last = last_column_id.max(out.max_id());
    Ok(Assigned {
        schema: out,
        last_column_id: last,
        changed,
    })
}

/// The type a column has once `incoming` is written over `existing`: the
/// table's, or the wider of the two when evolution allows.
fn merge_type(
    column: &str,
    incoming: &IType,
    existing: &IType,
    evolution: bool,
) -> Result<IType, SaciError> {
    if existing.is_primitive() && incoming.is_primitive() {
        if same_shape(incoming, existing) {
            return Ok(existing.clone());
        }
        if promotable(incoming, existing) {
            return Ok(existing.clone());
        }
        if promotable(existing, incoming) {
            if evolution {
                return Ok(incoming.clone());
            }
            return Err(configuration(format!(
                "iceberg: column '{column}' is {} in the table and {} in the sink (set schema_evolution=#true to widen it)",
                existing.name(),
                incoming.name()
            )));
        }
    } else if same_shape(incoming, existing) {
        return Ok(existing.clone());
    }
    Err(configuration(format!(
        "iceberg: column '{column}' is {} in the table and {} in the sink",
        existing.name(),
        incoming.name()
    )))
}

// ── The write plan ────────────────────────────────────────────────────────

/// What a sink needs to write data files an Iceberg table can read: the table's
/// field ids resolved against the sink's schema.
#[derive(Debug, Clone)]
pub(crate) struct WritePlan {
    schema: Arc<Schema>,
    ids: IcebergSchema,
    last_column_id: i32,
    base_schema_id: Option<i32>,
}

impl WritePlan {
    /// The table schema as plain Arrow: what merge and compaction read onto.
    pub(crate) fn arrow_schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }

    /// `batch`'s schema with the table's field ids, as `PARQUET:field_id`
    /// metadata, on every column and on struct children and list elements. The
    /// batch's types stay.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when the batch has a column the plan
    /// does not know.
    pub(crate) fn file_schema(&self, batch: &Arc<Schema>) -> Result<Arc<Schema>, SaciError> {
        let fields = batch
            .fields()
            .iter()
            .map(|f| {
                let known = self.ids.field_by_name(f.name()).ok_or_else(|| {
                    configuration(format!(
                        "iceberg: column '{}' is not part of the table schema the sink resolved",
                        f.name()
                    ))
                })?;
                with_ids(f, known)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Arc::new(Schema::new_with_metadata(
            fields,
            batch.metadata().clone(),
        )))
    }

    /// `parts` written the way a snapshot load writes partition values, so a
    /// sink's values compare equal to the table's: a sink formats a timestamp
    /// as Arrow displays it, a load as Iceberg's text form.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Generic`] when a value does not parse as its
    /// column's type.
    pub(crate) fn canonical_partition_values(
        &self,
        parts: &BTreeMap<String, Option<String>>,
    ) -> Result<BTreeMap<String, Option<String>>, SaciError> {
        parts
            .iter()
            .map(|(name, text)| {
                let Some(field) = self.ids.field_by_name(name) else {
                    return Ok((name.clone(), text.clone()));
                };
                let value = part_from_text(name, &field.ty, text.as_deref())?;
                let canonical = part_text(&field.ty, &value).unwrap_or_else(|| text.clone());
                Ok((name.clone(), canonical))
            })
            .collect()
    }
}

fn tagged(field: &Field, id: i32) -> Field {
    let mut metadata = field.metadata().clone();
    metadata.insert(FIELD_ID.to_string(), id.to_string());
    field.clone().with_metadata(metadata)
}

/// `field` with the ids of `ids`, recursively.
fn with_ids(field: &Field, ids: &IField) -> Result<Field, SaciError> {
    let data_type = match (field.data_type(), &ids.ty) {
        (DataType::Struct(children), IType::Struct(known)) => DataType::Struct(Fields::from(
            children
                .iter()
                .map(|c| {
                    let k = known.iter().find(|k| k.name == *c.name()).ok_or_else(|| {
                        configuration(format!(
                            "iceberg: struct column '{}' has child '{}' the table lacks",
                            ids.name,
                            c.name()
                        ))
                    })?;
                    with_ids(c, k)
                })
                .collect::<Result<Vec<_>, SaciError>>()?,
        )),
        (
            DataType::List(item),
            IType::List {
                element_id,
                element,
                element_required,
            },
        ) => {
            let inner = IField {
                id: *element_id,
                name: item.name().clone(),
                required: *element_required,
                ty: (**element).clone(),
                doc: None,
            };
            DataType::List(Arc::new(with_ids(item, &inner)?))
        }
        (other, _) => other.clone(),
    };
    Ok(tagged(
        &Field::new(field.name(), data_type, field.is_nullable())
            .with_metadata(field.metadata().clone()),
        ids.id,
    ))
}

// ── Discovery ─────────────────────────────────────────────────────────────

/// A metadata file found for the table.
struct Found {
    /// Path under the table root.
    path: String,
    n: u64,
    /// `v<N>.metadata.json`: a file saci may extend. Catalog-named files are
    /// read, never written over.
    managed: bool,
    bytes: Bytes,
}

/// How a metadata file name reads. `None` for a name that is not metadata and
/// for a bare UUID name (a Java temp file).
fn parse_meta_name(name: &str) -> Result<Option<(u64, bool)>, SaciError> {
    let Some(stem) = name.strip_suffix(".metadata.json") else {
        return Ok(None);
    };
    let (stem, gz) = match stem.strip_suffix(".gz") {
        Some(s) => (s, true),
        None => (stem, false),
    };
    if let Some(digits) = stem.strip_prefix('v')
        && !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
    {
        return Ok(digits.parse().ok().map(|n| (n, !gz)));
    }
    if let Some((digits, rest)) = stem.split_once('-')
        && !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && uuid::Uuid::parse_str(rest).is_ok()
    {
        return Ok(digits.parse().ok().map(|n| (n, false)));
    }
    if uuid::Uuid::parse_str(stem).is_ok() {
        return Ok(None);
    }
    Err(configuration(format!(
        "iceberg: metadata file '{name}' is not named v<N>.metadata.json or <N>-<uuid>.metadata.json"
    )))
}

fn gunzip(bytes: &[u8], path: &str) -> Result<Bytes, SaciError> {
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(bytes)
        .read_to_end(&mut out)
        .map_err(|e| generic(format!("iceberg: {path} is not valid gzip: {e}")))?;
    Ok(Bytes::from(out))
}

async fn fetch_meta(storage: &dyn TableStorage, path: &str) -> Result<Option<Bytes>, SaciError> {
    let Some(bytes) = storage.get_bytes(path).await? else {
        return Ok(None);
    };
    if path.ends_with(".gz.metadata.json") {
        return Ok(Some(gunzip(&bytes, path)?));
    }
    Ok(Some(bytes))
}

/// `v<n>.metadata.json` (or its gzip form), when it exists.
async fn fetch_version(
    storage: &dyn TableStorage,
    n: u64,
) -> Result<Option<(String, bool, Bytes)>, SaciError> {
    let plain = format!("{METADATA_DIR}/v{n}.metadata.json");
    if let Some(bytes) = fetch_meta(storage, &plain).await? {
        return Ok(Some((plain, true, bytes)));
    }
    let zipped = format!("{METADATA_DIR}/v{n}.gz.metadata.json");
    Ok(fetch_meta(storage, &zipped)
        .await?
        .map(|bytes| (zipped, false, bytes)))
}

/// Find the table's current metadata file: the hint, then each next version
/// that exists; without a usable hint, the highest name in the listing.
async fn discover(storage: &dyn TableStorage) -> Result<Option<Found>, SaciError> {
    let hint = match storage.get_bytes(HINT).await? {
        Some(raw) => std::str::from_utf8(&raw)
            .ok()
            .and_then(|t| t.trim().parse::<u64>().ok()),
        None => None,
    };
    if let Some(h) = hint
        && let Some((path, managed, bytes)) = fetch_version(storage, h).await?
    {
        let mut best = Found {
            path,
            n: h,
            managed,
            bytes,
        };
        while let Some((path, managed, bytes)) = fetch_version(storage, best.n + 1).await? {
            best = Found {
                path,
                n: best.n + 1,
                managed,
                bytes,
            };
        }
        return Ok(Some(best));
    }
    let mut best: Option<(u64, String, bool)> = None;
    for listed in storage.list_prefix(METADATA_DIR).await? {
        let name = listed
            .path
            .strip_prefix(METADATA_DIR)
            .and_then(|r| r.strip_prefix('/'))
            .unwrap_or(&listed.path);
        if name.contains('/') {
            continue;
        }
        let Some((n, managed)) = parse_meta_name(name)? else {
            continue;
        };
        if best.as_ref().is_none_or(|(b, _, _)| n > *b) {
            best = Some((n, listed.path.clone(), managed));
        }
    }
    let Some((n, path, managed)) = best else {
        return Ok(None);
    };
    let bytes = fetch_meta(storage, &path)
        .await?
        .ok_or_else(|| generic(format!("iceberg: {path} vanished while it was read")))?;
    Ok(Some(Found {
        path,
        n,
        managed,
        bytes,
    }))
}

// ── The loaded table ──────────────────────────────────────────────────────

/// What a load keeps for the commit that may follow it, and for the readers.
#[derive(Debug)]
pub(crate) struct LoadedTable {
    meta: Json,
    /// `N` of the current `v<N>.metadata.json`.
    n: u64,
    /// The file is `v<N>.metadata.json`, which saci may extend.
    managed: bool,
    /// Path of the metadata file under the table root.
    path: String,
    location: String,
    /// The schema the loaded snapshot is read with.
    schema: IcebergSchema,
    /// The table's current schema, and its last column id.
    current: IcebergSchema,
    last_column_id: i32,
    specs: Vec<PartitionSpec>,
    default_spec_id: i32,
    /// The manifest list of the loaded snapshot, in full.
    manifests: Vec<ManifestFile>,
    /// Index into `manifests` by data file path, for the files a load read.
    manifest_of: HashMap<String, usize>,
    /// Sorted deleted row positions by data file path.
    deletes: HashMap<String, Arc<Vec<u64>>>,
}

impl LoadedTable {
    fn default_spec(&self) -> Result<&PartitionSpec, SaciError> {
        self.specs
            .iter()
            .find(|s| s.spec_id == self.default_spec_id)
            .ok_or_else(|| generic("iceberg: the default partition spec is not listed"))
    }

    fn spec(&self, id: i32) -> Result<&PartitionSpec, SaciError> {
        self.specs
            .iter()
            .find(|s| s.spec_id == id)
            .ok_or_else(|| generic(format!("iceberg: partition spec {id} is not listed")))
    }
}

/// The path under the table root of `uri`: the table's own `location` stripped,
/// else the storage's own root.
fn rel_of(storage: &dyn TableStorage, location: &str, uri: &str) -> Result<String, SaciError> {
    let loc = location.trim_end_matches('/');
    if let Some(rest) = uri.strip_prefix(loc).and_then(|r| r.strip_prefix('/')) {
        return Ok(rest.to_string());
    }
    storage.relative_to_root(uri).ok_or_else(|| {
        generic(format!(
            "iceberg: path '{uri}' is outside the table location '{loc}'"
        ))
    })
}

struct Meta {
    json: Json,
    found: Found,
    location: String,
    current: IcebergSchema,
    last_column_id: i32,
    specs: Vec<PartitionSpec>,
    default_spec_id: i32,
}

fn parse_meta(found: Found) -> Result<Meta, SaciError> {
    let json: Json = serde_json::from_slice(&found.bytes)
        .map_err(|e| generic(format!("iceberg: {} is not valid JSON: {e}", found.path)))?;
    let version = json.get("format-version").and_then(Json::as_i64);
    if version != Some(2) {
        return Err(configuration(format!(
            "iceberg: format-version {} is not supported (only 2)",
            version.map_or_else(|| "(missing)".to_string(), |v| v.to_string())
        )));
    }
    let location = json
        .get("location")
        .and_then(Json::as_str)
        .ok_or_else(|| generic("iceberg: metadata has no location"))?
        .to_string();
    let schemas = json
        .get("schemas")
        .and_then(Json::as_array)
        .ok_or_else(|| generic("iceberg: metadata has no schemas"))?;
    let current_id = json
        .get("current-schema-id")
        .and_then(Json::as_i64)
        .unwrap_or(0);
    let current = schemas
        .iter()
        .find(|s| s.get("schema-id").and_then(Json::as_i64) == Some(current_id))
        .ok_or_else(|| generic("iceberg: the current schema is not listed"))
        .and_then(parse_schema)?;
    let specs = json
        .get("partition-specs")
        .and_then(Json::as_array)
        .map(|a| a.iter().map(PartitionSpec::parse).collect())
        .transpose()?
        .unwrap_or_default();
    let last_column_id = json
        .get("last-column-id")
        .and_then(Json::as_i64)
        .and_then(|n| i32::try_from(n).ok())
        .unwrap_or_else(|| current.max_id());
    Ok(Meta {
        default_spec_id: json
            .get("default-spec-id")
            .and_then(Json::as_i64)
            .and_then(|n| i32::try_from(n).ok())
            .unwrap_or(0),
        json,
        found,
        location,
        current,
        last_column_id,
        specs,
    })
}

/// The id a new `schemas` entry takes: one past the largest listed, so a table
/// whose current schema is not the newest (after a rollback) never repeats one.
pub(super) fn next_schema_id(meta: &Json) -> i32 {
    meta.get("schemas")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(|s| s.get("schema-id").and_then(Json::as_i64))
        .max()
        .map_or(0, |m| i32::try_from(m + 1).unwrap_or(i32::MAX))
}

fn schema_by_id(meta: &Json, id: i64) -> Result<IcebergSchema, SaciError> {
    meta.get("schemas")
        .and_then(Json::as_array)
        .and_then(|a| {
            a.iter()
                .find(|s| s.get("schema-id").and_then(Json::as_i64) == Some(id))
        })
        .ok_or_else(|| generic(format!("iceberg: schema {id} is not listed")))
        .and_then(parse_schema)
}

/// The snapshot a load reads: `version` (a snapshot id), the last one at or
/// before `timestamp_as_of`, or the current one.
fn select_snapshot(
    meta: &Json,
    version: Option<u64>,
    timestamp_as_of: Option<i64>,
) -> Result<Option<&Json>, SaciError> {
    let snapshots: &[Json] = meta
        .get("snapshots")
        .and_then(Json::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let by_id = |id: i64| {
        snapshots
            .iter()
            .find(|s| s.get("snapshot-id").and_then(Json::as_i64) == Some(id))
    };
    if let Some(v) = version {
        let id = i64::try_from(v)
            .map_err(|_| configuration(format!("iceberg: snapshot {v} does not exist")))?;
        return by_id(id)
            .map(Some)
            .ok_or_else(|| configuration(format!("iceberg: snapshot {v} does not exist")));
    }
    if let Some(ts) = timestamp_as_of {
        let id = meta
            .get("snapshot-log")
            .and_then(Json::as_array)
            .and_then(|log| {
                log.iter().rfind(|e| {
                    e.get("timestamp-ms")
                        .and_then(Json::as_i64)
                        .is_some_and(|t| t <= ts)
                })
            })
            .and_then(|e| e.get("snapshot-id").and_then(Json::as_i64))
            .ok_or_else(|| {
                configuration("iceberg: no snapshot exists at or before timestamp_as_of")
            })?;
        return by_id(id).map(Some).ok_or_else(|| {
            generic(format!(
                "iceberg: snapshot-log names snapshot {id}, which is not listed"
            ))
        });
    }
    let current = meta
        .get("current-snapshot-id")
        .and_then(Json::as_i64)
        .filter(|id| *id >= 0)
        .or_else(|| {
            meta.get("refs")
                .and_then(|r| r.get("main"))
                .and_then(|m| m.get("snapshot-id"))
                .and_then(Json::as_i64)
        });
    match current {
        None => Ok(None),
        Some(id) => by_id(id)
            .map(Some)
            .ok_or_else(|| generic(format!("iceberg: current snapshot {id} is not listed"))),
    }
}

/// The identity values of a partition tuple as the text a [`DataFileEntry`]
/// holds, keyed by source column. Other transforms and binary values are left
/// out.
fn partition_values(
    spec: &PartitionSpec,
    schema: &IcebergSchema,
    tuple: &[PartVal],
) -> BTreeMap<String, Option<String>> {
    let mut out = BTreeMap::new();
    for (f, v) in spec.fields.iter().zip(tuple) {
        if f.transform != "identity" {
            continue;
        }
        let Some(col) = schema.field_by_id(f.source_id) else {
            continue;
        };
        if let Some(text) = part_text(&col.ty, v) {
            out.insert(col.name.clone(), text);
        }
    }
    out
}

/// `Some(None)` for null, `None` for a value with no text form.
fn part_text(ty: &IType, v: &PartVal) -> Option<Option<String>> {
    Some(Some(match (ty, v) {
        (_, PartVal::Null) => return Some(None),
        (IType::Boolean, PartVal::Bool(b)) => b.to_string(),
        (IType::Int | IType::Long, PartVal::Int(i)) => i.to_string(),
        (IType::Float | IType::Double, PartVal::Float(f)) => f.to_string(),
        (IType::Date, PartVal::Int(days)) => {
            NaiveDate::from_num_days_from_ce_opt(i32::try_from(*days).ok()?.checked_add(719_163)?)?
                .format("%Y-%m-%d")
                .to_string()
        }
        (IType::Timestamp, PartVal::Int(us)) => DateTime::from_timestamp_micros(*us)?
            .naive_utc()
            .format("%Y-%m-%dT%H:%M:%S%.6f")
            .to_string(),
        (IType::Timestamptz, PartVal::Int(us)) => format!(
            "{}+00:00",
            DateTime::from_timestamp_micros(*us)?
                .naive_utc()
                .format("%Y-%m-%dT%H:%M:%S%.6f")
        ),
        (IType::Time, PartVal::Int(us)) => {
            let secs = us.div_euclid(1_000_000);
            format!(
                "{:02}:{:02}:{:02}.{:06}",
                secs / 3600,
                (secs / 60) % 60,
                secs % 60,
                us.rem_euclid(1_000_000)
            )
        }
        (IType::Decimal { s, .. }, PartVal::Decimal(d)) => decimal_text(*d, *s),
        (IType::String, PartVal::Str(s)) => s.clone(),
        _ => return None,
    }))
}

/// An unscaled decimal with its point placed.
pub(super) fn decimal_text(unscaled: i128, scale: u8) -> String {
    let negative = unscaled < 0;
    let digits = unscaled.unsigned_abs().to_string();
    let scale = usize::from(scale);
    let body = if scale == 0 {
        digits
    } else {
        let padded = format!("{digits:0>width$}", width = scale + 1);
        let (int, frac) = padded.split_at(padded.len() - scale);
        format!("{int}.{frac}")
    };
    if negative { format!("-{body}") } else { body }
}

/// The text of `v` read as a partition value of `ty`, as a [`PartVal`].
fn part_from_text(name: &str, ty: &IType, text: Option<&str>) -> Result<PartVal, SaciError> {
    let Some(text) = text else {
        return Ok(PartVal::Null);
    };
    let arrow = to_arrow(ty)?;
    let array = synth_partition_column(name, Some(text), &arrow, 1)?;
    let bad = || {
        generic(format!(
            "iceberg: partition value '{text}' of '{name}' is not a {}",
            ty.name()
        ))
    };
    Ok(match &arrow {
        DataType::Boolean => PartVal::Bool(
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(bad)?
                .value(0),
        ),
        DataType::Int32 => PartVal::Int(i64::from(
            array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(bad)?
                .value(0),
        )),
        DataType::Int64 => PartVal::Int(
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(bad)?
                .value(0),
        ),
        DataType::Date32 => PartVal::Int(i64::from(
            array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(bad)?
                .value(0),
        )),
        DataType::Timestamp(TimeUnit::Microsecond, _) => PartVal::Int(
            array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(bad)?
                .value(0),
        ),
        DataType::Decimal128(..) => PartVal::Decimal(
            array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or_else(bad)?
                .value(0),
        ),
        DataType::Utf8 => PartVal::Str(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(bad)?
                .value(0)
                .to_string(),
        ),
        other => {
            return Err(configuration(format!(
                "iceberg: a partition value of Arrow type {other:?} is not supported"
            )));
        }
    })
}

/// Statistics of one data file by column name, from the maps keyed by id.
fn file_columns(file: &DataFile, schema: &IcebergSchema) -> BTreeMap<String, ColumnStats> {
    let mut out = BTreeMap::new();
    for f in schema.fields.iter().filter(|f| f.ty.is_primitive()) {
        let Some(nulls) = file.null_value_counts.get(&f.id) else {
            continue;
        };
        out.insert(
            f.name.clone(),
            ColumnStats {
                null_count: u64::try_from(*nulls).unwrap_or(0),
                nan_count: file
                    .nan_value_counts
                    .get(&f.id)
                    .and_then(|n| u64::try_from(*n).ok()),
                lower: file
                    .lower_bounds
                    .get(&f.id)
                    .and_then(|b| decode_bound(&f.ty, b)),
                upper: file
                    .upper_bounds
                    .get(&f.id)
                    .and_then(|b| decode_bound(&f.ty, b)),
            },
        );
    }
    out
}

fn check_format(file: &DataFile) -> Result<(), SaciError> {
    if file.format.eq_ignore_ascii_case("parquet") {
        Ok(())
    } else {
        Err(configuration(format!(
            "iceberg: file '{}' is {}, and only PARQUET is supported",
            file.path, file.format
        )))
    }
}

/// Whether `filter` rules out every file of a manifest, by its partition summary.
fn manifest_pruned(
    filter: &PartitionFilter,
    spec: &PartitionSpec,
    schema: &IcebergSchema,
    arrow: &Schema,
    m: &ManifestFile,
) -> bool {
    let Some(summaries) = &m.partitions else {
        return false;
    };
    let (mut lower, mut upper) = (BTreeMap::new(), BTreeMap::new());
    for (f, s) in spec.fields.iter().zip(summaries) {
        if f.transform != "identity" {
            continue;
        }
        let Some(col) = schema.field_by_id(f.source_id) else {
            continue;
        };
        if let (Some(lo), Some(hi)) = (
            s.lower.as_deref().and_then(|b| decode_bound(&col.ty, b)),
            s.upper.as_deref().and_then(|b| decode_bound(&col.ty, b)),
        ) {
            lower.insert(col.name.clone(), lo);
            upper.insert(col.name.clone(), hi);
        }
    }
    !filter
        .matches_stats(&[], &lower, &upper, Some(arrow))
        .unwrap_or(true)
}

/// Load a snapshot of the table at `storage`.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] for an unsupported table or an unknown
/// version, and [`SaciError::Generic`] for corrupt metadata.
pub(super) async fn load_snapshot(
    storage: &dyn TableStorage,
    version: Option<u64>,
    timestamp_as_of: Option<i64>,
    scope: LoadScope<'_>,
) -> Result<TableSnapshot, SaciError> {
    let Some(found) = discover(storage).await? else {
        if version.is_some() || timestamp_as_of.is_some() {
            return Err(configuration(
                "iceberg: the table has no committed snapshot",
            ));
        }
        return Ok(TableSnapshot {
            version: None,
            schema: None,
            partition_columns: Vec::new(),
            files: Vec::new(),
            table_id: None,
            delta: None,
            iceberg: None,
        });
    };
    let meta = parse_meta(found)?;
    let snapshot = select_snapshot(&meta.json, version, timestamp_as_of)?;
    let schema = match snapshot {
        Some(s) => match s.get("schema-id").and_then(Json::as_i64) {
            Some(id) => schema_by_id(&meta.json, id)?,
            None => meta.current.clone(),
        },
        None => meta.current.clone(),
    };
    let snapshot_id = snapshot.and_then(|s| s.get("snapshot-id").and_then(Json::as_i64));
    let manifests = match snapshot {
        Some(s) => {
            let list = s
                .get("manifest-list")
                .and_then(Json::as_str)
                .ok_or_else(|| {
                    configuration(
                        "iceberg: a snapshot without a manifest-list (format 1) is not supported",
                    )
                })?;
            let rel = rel_of(storage, &meta.location, list)?;
            let bytes = storage
                .get_bytes(&rel)
                .await?
                .ok_or_else(|| generic(format!("iceberg: manifest list {rel} is missing")))?;
            blocking(move || read_manifest_list(&bytes)).await?
        }
        None => Vec::new(),
    };
    let default_spec = meta
        .specs
        .iter()
        .find(|s| s.spec_id == meta.default_spec_id)
        .cloned()
        .unwrap_or(PartitionSpec {
            spec_id: meta.default_spec_id,
            fields: Vec::new(),
        });
    let mut loaded = LoadedTable {
        n: meta.found.n,
        managed: meta.found.managed,
        path: meta.found.path.clone(),
        location: meta.location.clone(),
        schema: schema.clone(),
        current: meta.current.clone(),
        last_column_id: meta.last_column_id,
        specs: meta.specs.clone(),
        default_spec_id: meta.default_spec_id,
        manifests,
        manifest_of: HashMap::new(),
        deletes: HashMap::new(),
        meta: meta.json,
    };
    let arrow = schema.to_arrow()?;
    let mut files = Vec::new();
    let (filter, rows) = match scope {
        LoadScope::Header => (None, None),
        LoadScope::Files(f) => (f, Some(false)),
        LoadScope::Rows(f) => (f, Some(true)),
    };
    if let Some(with_deletes) = rows {
        read_files(
            storage,
            &mut loaded,
            &schema,
            &arrow,
            filter,
            with_deletes,
            &mut files,
        )
        .await?;
    }
    Ok(TableSnapshot {
        version: snapshot_id.and_then(|id| u64::try_from(id).ok()),
        schema: Some(arrow),
        partition_columns: default_spec.identity_columns(&schema),
        files,
        table_id: loaded
            .meta
            .get("table-uuid")
            .and_then(Json::as_str)
            .map(str::to_string),
        delta: None,
        iceberg: Some(Arc::new(loaded)),
    })
}

/// Data (and, for `with_deletes`, position delete) manifests into `files` and
/// the table's `manifest_of` and `deletes`.
async fn read_files(
    storage: &dyn TableStorage,
    table: &mut LoadedTable,
    schema: &IcebergSchema,
    arrow: &Schema,
    filter: Option<&PartitionFilter>,
    with_deletes: bool,
    files: &mut Vec<DataFileEntry>,
) -> Result<(), SaciError> {
    let mut wanted: Vec<usize> = Vec::new();
    for (i, m) in table.manifests.iter().enumerate() {
        if m.content != 0 && !with_deletes {
            continue;
        }
        if m.added_files + m.existing_files == 0 {
            continue;
        }
        if let Some(f) = filter
            && manifest_pruned(f, table.spec(m.spec_id)?, schema, arrow, m)
        {
            continue;
        }
        wanted.push(i);
    }
    let paths = wanted
        .iter()
        .map(|&i| rel_of(storage, &table.location, &table.manifests[i].path))
        .collect::<Result<Vec<_>, _>>()?;
    let bodies = super::delta::get_many(storage, &paths, MANIFESTS_IN_FLIGHT).await?;
    let parsed = futures_util::future::try_join_all(wanted.iter().zip(bodies).zip(&paths).map(
        |((&i, body), path)| {
            let mf = table.manifests[i].clone();
            let path = path.clone();
            async move {
                let bytes =
                    body.ok_or_else(|| generic(format!("iceberg: manifest {path} is missing")))?;
                blocking(move || read_manifest(&bytes, &mf)).await
            }
        },
    ))
    .await?;

    // Data files by absolute URI, for the deletes that name them.
    struct Data {
        rel: String,
        spec_id: i32,
        tuple: Vec<PartVal>,
        seq: i64,
    }
    let mut data: HashMap<String, Data> = HashMap::new();
    let mut delete_files: Vec<(ManifestEntry, i32)> = Vec::new();
    for (&i, manifest) in wanted.iter().zip(parsed) {
        let spec = table.spec(table.manifests[i].spec_id)?.clone();
        for entry in manifest.entries {
            if entry.status == STATUS_DELETED {
                continue;
            }
            match entry.file.content {
                0 => {
                    check_format(&entry.file)?;
                    let rel = rel_of(storage, &table.location, &entry.file.path)?;
                    files.push(DataFileEntry {
                        path: rel.clone(),
                        size: u64::try_from(entry.file.size).unwrap_or(0),
                        num_records: u64::try_from(entry.file.record_count).unwrap_or(0),
                        partition_values: partition_values(&spec, schema, &entry.file.partition),
                        columns: file_columns(&entry.file, schema),
                        deletion_vector: None,
                        raw_stats: None,
                    });
                    table.manifest_of.insert(rel.clone(), i);
                    if with_deletes {
                        data.insert(
                            entry.file.path.clone(),
                            Data {
                                rel,
                                spec_id: spec.spec_id,
                                tuple: entry.file.partition.clone(),
                                seq: entry.sequence_number.unwrap_or(0),
                            },
                        );
                    }
                }
                1 => delete_files.push((entry, spec.spec_id)),
                _ => {
                    return Err(configuration(
                        "iceberg: equality delete files (merge-on-read) are not supported",
                    ));
                }
            }
        }
    }
    let mut deletes: HashMap<String, Vec<u64>> = HashMap::new();
    for (entry, spec_id) in delete_files {
        check_format(&entry.file)?;
        let rel = rel_of(storage, &table.location, &entry.file.path)?;
        let bytes = storage
            .get_bytes(&rel)
            .await?
            .ok_or_else(|| generic(format!("iceberg: delete file {rel} is missing")))?;
        let pairs = blocking(move || read_position_deletes(bytes)).await?;
        let seq = entry.sequence_number.unwrap_or(0);
        for (path, pos) in pairs {
            let Some(d) = data.get(&path) else { continue };
            let applies = d.spec_id == spec_id
                && d.tuple == entry.file.partition
                && seq >= d.seq
                && entry
                    .file
                    .referenced_data_file
                    .as_deref()
                    .is_none_or(|r| r == path);
            if applies {
                deletes.entry(d.rel.clone()).or_default().push(pos);
            }
        }
    }
    table.deletes = deletes
        .into_iter()
        .map(|(rel, mut positions)| {
            positions.sort_unstable();
            positions.dedup();
            (rel, Arc::new(positions))
        })
        .collect();
    Ok(())
}

/// The `(data file path, row position)` pairs of a position-delete Parquet file.
fn read_position_deletes(bytes: Bytes) -> Result<Vec<(String, u64)>, SaciError> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .and_then(|b| b.build())
        .map_err(|e| generic(format!("iceberg: position delete file: {e}")))?;
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|e| generic(format!("iceberg: position delete file: {e}")))?;
        let column = |name: &str, ty: &DataType| -> Result<ArrayRef, SaciError> {
            let a = batch.column_by_name(name).ok_or_else(|| {
                generic(format!(
                    "iceberg: position delete file has no '{name}' column"
                ))
            })?;
            cast_with_options(a, ty, &CastOptions::default())
                .map_err(|e| generic(format!("iceberg: position delete column '{name}': {e}")))
        };
        let paths = column(POS_DELETE_PATH_NAME, &DataType::Utf8)?;
        let positions = column(POS_DELETE_POS_NAME, &DataType::Int64)?;
        let (Some(paths), Some(positions)) = (
            paths.as_any().downcast_ref::<StringArray>(),
            positions.as_any().downcast_ref::<Int64Array>(),
        ) else {
            return Err(generic(
                "iceberg: position delete columns have unexpected types",
            ));
        };
        for i in 0..batch.num_rows() {
            if paths.is_null(i) || positions.is_null(i) {
                continue;
            }
            if let Ok(pos) = u64::try_from(positions.value(i)) {
                out.push((paths.value(i).to_string(), pos));
            }
        }
    }
    Ok(out)
}

// ── Validation and the write plan ─────────────────────────────────────────

/// Refuse at sink construction what the table cannot take.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] naming the column or setting.
pub(super) fn validate_sink(
    what: &str,
    include_partition_columns: bool,
    schema: &Schema,
    partition_by: &[String],
) -> Result<(), SaciError> {
    for f in schema.fields() {
        from_arrow(f.name(), f.data_type())
            .map_err(|e| configuration(format!("{what}: {}", e.message())))?;
    }
    if !include_partition_columns {
        return Err(configuration(format!(
            "{what}: table_format kind=\"iceberg\" needs include_partition_columns=#true: the spec requires every column in the data file"
        )));
    }
    for column in partition_by {
        let field = schema.field_with_name(column).map_err(|_| {
            configuration(format!(
                "{what}: partition_by column '{column}' does not exist in the declared schema"
            ))
        })?;
        let ty = from_arrow(column, field.data_type())?;
        if !ty.identity_ok() {
            return Err(configuration(format!(
                "{what}: partition_by column '{column}' has type {}, which cannot be an Iceberg identity partition (use boolean, int, long, string, date, timestamp, timestamptz or decimal)",
                ty.name()
            )));
        }
    }
    Ok(())
}

/// The table's default spec must be exactly the identity fields of
/// `partition_by`, in order.
fn check_spec(
    spec: &PartitionSpec,
    schema: &IcebergSchema,
    partition_by: &[String],
) -> Result<(), SaciError> {
    let table: Vec<Option<&str>> = spec
        .fields
        .iter()
        .map(|f| {
            (f.transform == "identity")
                .then(|| schema.field_by_id(f.source_id).map(|c| c.name.as_str()))
                .flatten()
        })
        .collect();
    let sink: Vec<Option<&str>> = partition_by.iter().map(|c| Some(c.as_str())).collect();
    if table != sink {
        return Err(configuration(format!(
            "iceberg: the table is partitioned by {:?} (spec {}), the sink by {:?}; saci does not evolve partition specs",
            spec.fields
                .iter()
                .map(|f| format!("{}({})", f.transform, f.name))
                .collect::<Vec<_>>(),
            spec.spec_id,
            partition_by
        )));
    }
    Ok(())
}

/// Resolve the field ids a sink writes with against the table as it is now.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] when the sink's schema or partitioning
/// cannot be written to the table.
pub(super) async fn resolve_write_plan(
    storage: &dyn TableStorage,
    schema: &Arc<Schema>,
    partition_by: &[String],
    schema_evolution: bool,
) -> Result<WritePlan, SaciError> {
    let meta = match discover(storage).await? {
        Some(found) => Some(parse_meta(found)?),
        None => None,
    };
    let base = meta.as_ref().map(|m| (&m.current, m.last_column_id));
    let mut assigned = assign_ids(schema, base, schema_evolution)?;
    if let (true, Some(m)) = (assigned.changed, &meta) {
        assigned.schema.schema_id = next_schema_id(&m.json);
    }
    if let Some(m) = &meta {
        let spec = m
            .specs
            .iter()
            .find(|s| s.spec_id == m.default_spec_id)
            .ok_or_else(|| generic("iceberg: the default partition spec is not listed"))?;
        check_spec(spec, &m.current, partition_by)?;
    }
    Ok(WritePlan {
        schema: assigned.schema.to_arrow()?,
        ids: assigned.schema,
        last_column_id: assigned.last_column_id,
        base_schema_id: meta.as_ref().map(|m| m.current.schema_id),
    })
}

// ── Commit ────────────────────────────────────────────────────────────────

/// The changes one commit makes to table metadata.
struct MetaUpdate<'a> {
    sequence_number: i64,
    now_ms: i64,
    last_column_id: i32,
    /// The schema in force after the commit, and whether it is a new entry.
    schema: &'a IcebergSchema,
    schema_is_new: bool,
    snapshot: Json,
}

/// A fresh table's metadata, before its first snapshot.
fn new_table_metadata(location: &str, spec: &PartitionSpec, now_ms: i64) -> Json {
    let last_partition_id = spec.fields.iter().map(|f| f.field_id).max().unwrap_or(999);
    json!({
        "format-version": 2,
        "table-uuid": uuid::Uuid::now_v7().to_string(),
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": now_ms,
        "last-column-id": 0,
        "current-schema-id": 0,
        "schemas": [],
        "default-spec-id": spec.spec_id,
        "partition-specs": [spec.json()],
        "last-partition-id": last_partition_id,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {"write.format.default": "parquet"},
        "current-snapshot-id": -1,
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": []
    })
}

/// `prev` with the keys a commit owns changed and every other key as it was.
fn metadata_for_commit(prev: &Json, prev_file: Option<(&str, i64)>, u: &MetaUpdate<'_>) -> Json {
    let mut meta = prev.clone();
    let snapshot_id = u.snapshot.get("snapshot-id").cloned().unwrap_or(Json::Null);
    let Some(o) = meta.as_object_mut() else {
        return meta;
    };
    o.insert("last-sequence-number".into(), json!(u.sequence_number));
    o.insert("last-updated-ms".into(), json!(u.now_ms));
    o.insert("last-column-id".into(), json!(u.last_column_id));
    if u.schema_is_new {
        let identifier = o
            .get("schemas")
            .and_then(Json::as_array)
            .and_then(|a| a.last())
            .and_then(|s| s.get("identifier-field-ids"))
            .cloned();
        let entry = schema_json(u.schema, identifier.as_ref());
        if let Some(Json::Array(schemas)) = o.get_mut("schemas") {
            schemas.push(entry);
        }
    }
    o.insert("current-schema-id".into(), json!(u.schema.schema_id));
    o.insert("current-snapshot-id".into(), snapshot_id.clone());
    if let Some(Json::Array(snapshots)) = o.get_mut("snapshots") {
        snapshots.push(u.snapshot.clone());
    }
    if let Some(Json::Array(log)) = o.get_mut("snapshot-log") {
        log.push(json!({"timestamp-ms": u.now_ms, "snapshot-id": snapshot_id}));
    }
    if let Some((file, ms)) = prev_file
        && let Some(Json::Array(log)) = o.get_mut("metadata-log")
    {
        log.push(json!({"timestamp-ms": ms, "metadata-file": file}));
        if log.len() > METADATA_LOG_CAP {
            let drop = log.len() - METADATA_LOG_CAP;
            log.drain(..drop);
        }
    }
    let refs = o.entry("refs".to_string()).or_insert_with(|| json!({}));
    if let Some(refs) = refs.as_object_mut() {
        let main = refs
            .entry("main".to_string())
            .or_insert_with(|| json!({"type": "branch"}));
        if let Some(main) = main.as_object_mut() {
            main.insert("snapshot-id".into(), snapshot_id);
            main.entry("type".to_string())
                .or_insert_with(|| json!("branch"));
        }
    }
    meta
}

fn new_snapshot_id(taken: &HashSet<i64>) -> i64 {
    loop {
        let u = uuid::Uuid::now_v7().as_u128();
        let id = (((u >> 64) as u64) ^ (u as u64)) as i64 & i64::MAX;
        if id != 0 && !taken.contains(&id) {
            return id;
        }
    }
}

/// Where the manifests of one commit go and how they are named.
struct Emit<'a> {
    storage: &'a dyn TableStorage,
    location: &'a str,
    specs: &'a [PartitionSpec],
    schema: &'a IcebergSchema,
    snapshot_id: i64,
    sequence_number: i64,
    next: usize,
    /// `(path under the root, bytes)` of what a commit writes before its metadata.
    files: Vec<(String, Vec<u8>)>,
}

impl Emit<'_> {
    fn next_manifest_path(&mut self) -> (String, String) {
        let k = self.next;
        self.next += 1;
        let rel = format!("{METADATA_DIR}/{}-m{k}.avro", uuid::Uuid::now_v7());
        let uri = format!("{}/{rel}", self.location.trim_end_matches('/'));
        (rel, uri)
    }

    fn spec(&self, id: i32) -> Result<&PartitionSpec, SaciError> {
        self.specs
            .iter()
            .find(|s| s.spec_id == id)
            .ok_or_else(|| generic(format!("iceberg: partition spec {id} is not listed")))
    }

    /// Write `entries` as one manifest of spec `spec_id` and return its list entry.
    fn manifest(
        &mut self,
        header: &ManifestHeader,
        spec_id: i32,
        content: i32,
        entries: Vec<ManifestEntry>,
    ) -> Result<ManifestFile, SaciError> {
        let spec = self.spec(spec_id)?.clone();
        let types = spec
            .fields
            .iter()
            .map(|f| f.result_type(self.schema))
            .collect::<Result<Vec<_>, _>>()?;
        let bytes = write_manifest(header, &spec, self.schema, &entries)?;
        let (rel, uri) = self.next_manifest_path();
        let live = |e: &&ManifestEntry| e.status != STATUS_DELETED;
        let count = |status: i32| entries.iter().filter(|e| e.status == status).count() as i32;
        let rows = |status: i32| {
            entries
                .iter()
                .filter(|e| e.status == status)
                .map(|e| e.file.record_count)
                .sum::<i64>()
        };
        let min_seq = entries
            .iter()
            .filter(live)
            .filter_map(|e| e.sequence_number)
            .min()
            .unwrap_or(self.sequence_number);
        let partitions = Some(summarize(
            &types,
            entries
                .iter()
                .filter(live)
                .map(|e| e.file.partition.as_slice()),
        ));
        let mf = ManifestFile {
            path: uri,
            length: bytes.len() as i64,
            spec_id,
            content,
            sequence_number: self.sequence_number,
            min_sequence_number: min_seq,
            added_snapshot_id: self.snapshot_id,
            added_files: count(STATUS_ADDED),
            existing_files: count(STATUS_EXISTING),
            deleted_files: count(STATUS_DELETED),
            added_rows: rows(STATUS_ADDED),
            existing_rows: rows(STATUS_EXISTING),
            deleted_rows: rows(STATUS_DELETED),
            partitions,
        };
        self.files.push((rel, bytes));
        Ok(mf)
    }

    async fn read(
        &self,
        mf: &ManifestFile,
        location: &str,
    ) -> Result<super::iceberg_manifest::ParsedManifest, SaciError> {
        let rel = rel_of(self.storage, location, &mf.path)?;
        let bytes = self
            .storage
            .get_bytes(&rel)
            .await?
            .ok_or_else(|| generic(format!("iceberg: manifest {rel} is missing")))?;
        let mf = mf.clone();
        blocking(move || read_manifest(&bytes, &mf)).await
    }
}

/// An entry carried into a new manifest unchanged, its numbers made explicit.
fn carried(e: &ManifestEntry, status: i32, snapshot_id: i64) -> ManifestEntry {
    ManifestEntry {
        status,
        snapshot_id: if status == STATUS_DELETED {
            Some(snapshot_id)
        } else {
            e.snapshot_id
        },
        sequence_number: e.sequence_number,
        file_sequence_number: e.file_sequence_number,
        file: e.file.clone(),
    }
}

/// Merge the small manifests of each spec into one manifest of EXISTING
/// entries once `threshold` of them pile up. The big ones, the delete manifests
/// and the ones this commit wrote stay.
async fn merge_if_needed(
    emit: &mut Emit<'_>,
    location: &str,
    list: Vec<ManifestFile>,
    threshold: usize,
) -> Result<Vec<ManifestFile>, SaciError> {
    let small = |m: &ManifestFile| {
        m.content == 0 && m.length < SMALL_MANIFEST_BYTES && m.added_snapshot_id != emit.snapshot_id
    };
    let mut by_spec: BTreeMap<i32, Vec<usize>> = BTreeMap::new();
    for (i, m) in list.iter().enumerate() {
        if small(m) {
            by_spec.entry(m.spec_id).or_default().push(i);
        }
    }
    let mut merged_away: HashSet<usize> = HashSet::new();
    let mut merged: Vec<(usize, ManifestFile)> = Vec::new();
    for (spec_id, group) in by_spec {
        if group.len() < threshold {
            continue;
        }
        let mut entries = Vec::new();
        let mut header = None;
        for &i in &group {
            let parsed = emit.read(&list[i], location).await?;
            header.get_or_insert(parsed.header.clone());
            entries.extend(
                parsed
                    .entries
                    .iter()
                    .filter(|e| e.status != STATUS_DELETED)
                    .map(|e| carried(e, STATUS_EXISTING, emit.snapshot_id)),
            );
        }
        let Some(header) = header else { continue };
        let mf = emit.manifest(&header, spec_id, 0, entries)?;
        merged_away.extend(group.iter().copied());
        merged.push((group[0], mf));
    }
    let mut out = Vec::with_capacity(list.len());
    let mut merged = merged.into_iter().peekable();
    for (i, m) in list.into_iter().enumerate() {
        while merged.peek().is_some_and(|(at, _)| *at == i) {
            if let Some((_, mf)) = merged.next() {
                out.push(mf);
            }
        }
        if !merged_away.contains(&i) {
            out.push(m);
        }
    }
    Ok(out)
}

fn summary_total(prev: Option<&Json>, key: &str, added: i64, removed: i64) -> Option<String> {
    let base = match prev {
        Some(p) => p.get(key).and_then(Json::as_str)?.parse::<i64>().ok()?,
        None => 0,
    };
    Some((base + added - removed).to_string())
}

/// Commit `c` to the table: one new snapshot, written as the next metadata
/// file. `Ok(None)` when another writer took that file first.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] for a table saci may not write,
/// [`SaciError::Store`] when the table's schema moved since the sink resolved
/// its field ids, and [`SaciError::Generic`] for corrupt metadata.
pub(super) async fn commit(
    storage: &dyn TableStorage,
    c: &TableCommit<'_>,
) -> Result<Option<u64>, SaciError> {
    let plan = c
        .plan
        .ok_or_else(|| configuration("iceberg: a commit needs the sink's write plan"))?;
    let base = c.snapshot.iceberg.as_deref();
    if let Some(b) = base
        && !b.managed
    {
        return Err(configuration(format!(
            "iceberg: the table's current metadata file is {}; this is a catalog-managed table and saci writes only tables whose files are v<N>.metadata.json",
            b.path
        )));
    }
    // The ids the sink wrote with must still be the ones the table gives.
    let mut assigned = assign_ids(c.schema, base.map(|b| (&b.current, b.last_column_id)), true)?;
    if let (true, Some(b)) = (assigned.changed, base) {
        assigned.schema.schema_id = next_schema_id(&b.meta);
    }
    if assigned.schema != plan.ids
        || assigned.last_column_id != plan.last_column_id
        || base.map(|b| b.current.schema_id) != plan.base_schema_id
    {
        return Err(SaciError::store(
            "iceberg: table schema changed since the sink resolved field ids; rerun",
        ));
    }
    let now = chrono::Utc::now().timestamp_millis();
    let location = match base {
        Some(b) => b.location.clone(),
        None => storage.location(),
    };
    let default_spec = match base {
        Some(b) => b.default_spec()?.clone(),
        None => PartitionSpec {
            spec_id: 0,
            fields: c
                .partition_columns
                .iter()
                .enumerate()
                .map(|(i, name)| {
                    let source = assigned.schema.field_by_name(name).ok_or_else(|| {
                        configuration(format!(
                            "iceberg: partition column '{name}' is not in the schema"
                        ))
                    })?;
                    Ok(PField {
                        source_id: source.id,
                        field_id: 1000 + i as i32,
                        name: name.clone(),
                        transform: "identity".to_string(),
                    })
                })
                .collect::<Result<_, SaciError>>()?,
        },
    };
    check_spec(&default_spec, &assigned.schema, c.partition_columns)?;
    for f in &default_spec.fields {
        let ty = f.result_type(&assigned.schema)?;
        if !ty.identity_ok() {
            return Err(configuration(format!(
                "iceberg: partition column '{}' of type {} cannot be an identity partition",
                f.name,
                ty.name()
            )));
        }
    }

    let prev_meta = base.map(|b| &b.meta);
    let taken: HashSet<i64> = prev_meta
        .and_then(|m| m.get("snapshots"))
        .and_then(Json::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|s| s.get("snapshot-id").and_then(Json::as_i64))
                .collect()
        })
        .unwrap_or_default();
    let snapshot_id = new_snapshot_id(&taken);
    let prev_seq = prev_meta
        .and_then(|m| m.get("last-sequence-number"))
        .and_then(Json::as_i64)
        .unwrap_or(0);
    let sequence_number = prev_seq + 1;
    let prev_updated = prev_meta
        .and_then(|m| m.get("last-updated-ms"))
        .and_then(Json::as_i64)
        .unwrap_or(i64::MIN / 2);
    let now_ms = now.max(prev_updated + 1);

    let specs: Vec<PartitionSpec> = match base {
        Some(b) => b.specs.clone(),
        None => vec![default_spec.clone()],
    };
    let mut emit = Emit {
        storage,
        location: &location,
        specs: &specs,
        schema: &assigned.schema,
        snapshot_id,
        sequence_number,
        next: 0,
        files: Vec::new(),
    };

    // 1. The previous list: stale DELETED-only manifests go, the ones holding a
    //    removed file are rewritten.
    let removed: HashSet<&str> = c.removed.iter().map(|f| f.path.as_str()).collect();
    let mut affected: Vec<usize> = Vec::new();
    if !removed.is_empty() {
        let Some(b) = base else {
            return Err(generic(
                "iceberg: files to remove from a table that does not exist",
            ));
        };
        for path in &removed {
            let Some(&i) = b.manifest_of.get(*path) else {
                return Err(generic(format!(
                    "iceberg: cannot remove {path}: removed files require Files scope"
                )));
            };
            if !affected.contains(&i) {
                affected.push(i);
            }
        }
        affected.sort_unstable();
    }
    let mut list: Vec<ManifestFile> = Vec::new();
    if let Some(b) = base {
        for (i, m) in b.manifests.iter().enumerate() {
            if affected.contains(&i) {
                let parsed = emit.read(m, &location).await?;
                let entries: Vec<ManifestEntry> = parsed
                    .entries
                    .iter()
                    .filter(|e| e.status != STATUS_DELETED)
                    .map(|e| {
                        let gone = rel_of(storage, &location, &e.file.path)
                            .is_ok_and(|rel| removed.contains(rel.as_str()));
                        carried(
                            e,
                            if gone {
                                STATUS_DELETED
                            } else {
                                STATUS_EXISTING
                            },
                            snapshot_id,
                        )
                    })
                    .collect();
                let mut mf = emit.manifest(&parsed.header, m.spec_id, m.content, entries)?;
                if mf.existing_files == 0 {
                    mf.min_sequence_number = m.min_sequence_number;
                }
                list.push(mf);
            } else if m.content == 0 && m.added_files == 0 && m.existing_files == 0 {
                continue;
            } else {
                list.push(m.clone());
            }
        }
    }
    let mut list = merge_if_needed(&mut emit, &location, list, MERGE_THRESHOLD).await?;

    // 2. The manifest of files this commit adds.
    let column_ids: BTreeMap<&str, (i32, &IType)> = assigned
        .schema
        .fields
        .iter()
        .filter(|f| f.ty.is_primitive())
        .map(|f| (f.name.as_str(), (f.id, &f.ty)))
        .collect();
    if !c.added.is_empty() {
        let mut entries = Vec::with_capacity(c.added.len());
        for f in c.added {
            let partition = default_spec
                .fields
                .iter()
                .map(|pf| {
                    let source = assigned.schema.field_by_id(pf.source_id).ok_or_else(|| {
                        generic(format!(
                            "iceberg: partition source {} is not a column",
                            pf.source_id
                        ))
                    })?;
                    let text = f
                        .partition_values
                        .get(&source.name)
                        .and_then(Option::as_deref);
                    part_from_text(&source.name, &source.ty, text)
                })
                .collect::<Result<Vec<_>, SaciError>>()?;
            entries.push(ManifestEntry {
                status: STATUS_ADDED,
                snapshot_id: Some(snapshot_id),
                sequence_number: None,
                file_sequence_number: None,
                file: data_file(&location, f, partition, &column_ids),
            });
        }
        let header = ManifestHeader {
            schema: schema_json(&assigned.schema, None).to_string().into_bytes(),
            schema_id: assigned.schema.schema_id.to_string().into_bytes(),
            spec: default_spec.fields_json().to_string().into_bytes(),
            spec_id: default_spec.spec_id.to_string().into_bytes(),
            content: b"data".to_vec(),
        };
        let mf = emit.manifest(&header, default_spec.spec_id, 0, entries)?;
        list.push(mf);
    }

    // 3. The list, the snapshot and the metadata.
    let list_rel = format!(
        "{METADATA_DIR}/snap-{snapshot_id}-1-{}.avro",
        uuid::Uuid::now_v7()
    );
    let list_uri = format!("{}/{list_rel}", location.trim_end_matches('/'));
    let parent = base
        .and_then(|b| b.meta.get("current-snapshot-id").and_then(Json::as_i64))
        .filter(|id| *id >= 0);
    let list_bytes = {
        let list = list.clone();
        blocking(move || write_manifest_list(&list, snapshot_id, parent, sequence_number)).await?
    };
    emit.files.push((list_rel, list_bytes));

    let added_files = c.added.len() as i64;
    let removed_files = c.removed.len() as i64;
    let added_rows: i64 = c.added.iter().map(|f| f.num_records as i64).sum();
    let removed_rows: i64 = c.removed.iter().map(|f| f.num_records as i64).sum();
    let added_size: i64 = c.added.iter().map(|f| f.size as i64).sum();
    let removed_size: i64 = c.removed.iter().map(|f| f.size as i64).sum();
    let prev_summary = parent
        .and_then(|id| {
            prev_meta?
                .get("snapshots")?
                .as_array()?
                .iter()
                .find(|s| s.get("snapshot-id").and_then(Json::as_i64) == Some(id))
        })
        .and_then(|s| s.get("summary"));
    let operation = match c.op {
        TableOp::Append => "append",
        TableOp::Overwrite | TableOp::Merge if removed_files > 0 => "overwrite",
        TableOp::Overwrite | TableOp::Merge => "append",
        TableOp::Compact => "replace",
    };
    let mut summary = serde_json::Map::new();
    summary.insert("operation".into(), json!(operation));
    summary.insert("added-data-files".into(), json!(added_files.to_string()));
    summary.insert(
        "deleted-data-files".into(),
        json!(removed_files.to_string()),
    );
    summary.insert("added-records".into(), json!(added_rows.to_string()));
    summary.insert("deleted-records".into(), json!(removed_rows.to_string()));
    summary.insert("added-files-size".into(), json!(added_size.to_string()));
    summary.insert("removed-files-size".into(), json!(removed_size.to_string()));
    for (key, added, gone) in [
        ("total-data-files", added_files, removed_files),
        ("total-records", added_rows, removed_rows),
        ("total-files-size", added_size, removed_size),
    ] {
        if let Some(total) = summary_total(prev_summary, key, added, gone) {
            summary.insert(key.into(), json!(total));
        }
    }
    summary.insert("engine-name".into(), json!("saci"));
    let mut snapshot = json!({
        "snapshot-id": snapshot_id,
        "sequence-number": sequence_number,
        "timestamp-ms": now_ms,
        "manifest-list": list_uri,
        "summary": Json::Object(summary),
        "schema-id": assigned.schema.schema_id
    });
    if let (Some(parent), Some(o)) = (parent, snapshot.as_object_mut()) {
        o.insert("parent-snapshot-id".into(), json!(parent));
    }
    let update = MetaUpdate {
        sequence_number,
        now_ms,
        last_column_id: assigned.last_column_id,
        schema: &assigned.schema,
        schema_is_new: assigned.changed,
        snapshot,
    };
    let n = base.map_or(0, |b| b.n);
    let next_meta = match base {
        Some(b) => {
            let prev_file = format!("{}/{}", location.trim_end_matches('/'), b.path);
            metadata_for_commit(
                &b.meta,
                Some((
                    &prev_file,
                    b.meta
                        .get("last-updated-ms")
                        .and_then(Json::as_i64)
                        .unwrap_or(now_ms),
                )),
                &update,
            )
        }
        None => {
            let mut fresh = new_table_metadata(&location, &default_spec, now_ms);
            // The first schema entry is the schema itself, not a change to one.
            let entry = schema_json(&assigned.schema, None);
            if let Some(Json::Array(schemas)) = fresh.get_mut("schemas") {
                schemas.push(entry);
            }
            let update = MetaUpdate {
                schema_is_new: false,
                ..update
            };
            metadata_for_commit(&fresh, None, &update)
        }
    };
    let meta_bytes = serde_json::to_vec(&next_meta)
        .map_err(|e| generic(format!("iceberg: cannot serialise metadata: {e}")))?;

    // Orphans of a lost race stay unreferenced.
    for (rel, bytes) in std::mem::take(&mut emit.files) {
        storage.put_bytes(&rel, bytes).await?;
    }
    let next = n + 1;
    if !storage
        .put_if_not_exists(&format!("{METADATA_DIR}/v{next}.metadata.json"), meta_bytes)
        .await?
    {
        return Ok(None);
    }
    if let Err(e) = storage.put_bytes(HINT, next.to_string().into_bytes()).await {
        #[cfg(feature = "tracing")]
        tracing::warn!(error = %e, "iceberg: version-hint.text was not updated");
        #[cfg(not(feature = "tracing"))]
        let _ = e;
    }
    Ok(Some(snapshot_id as u64))
}

/// The manifest record of a data file this commit adds.
fn data_file(
    location: &str,
    f: &DataFileEntry,
    partition: Vec<PartVal>,
    columns: &BTreeMap<&str, (i32, &IType)>,
) -> DataFile {
    let mut out = DataFile {
        content: 0,
        path: format!("{}/{}", location.trim_end_matches('/'), f.path),
        format: "PARQUET".to_string(),
        partition,
        record_count: f.num_records as i64,
        size: f.size as i64,
        value_counts: BTreeMap::new(),
        null_value_counts: BTreeMap::new(),
        nan_value_counts: BTreeMap::new(),
        lower_bounds: BTreeMap::new(),
        upper_bounds: BTreeMap::new(),
        referenced_data_file: None,
    };
    for (name, stats) in &f.columns {
        let Some(&(id, ty)) = columns.get(name.as_str()) else {
            continue;
        };
        out.value_counts.insert(id, f.num_records as i64);
        out.null_value_counts.insert(id, stats.null_count as i64);
        if let Some(nan) = stats.nan_count {
            out.nan_value_counts.insert(id, nan as i64);
        }
        if let Some(bytes) = stats.lower.as_ref().and_then(|s| encode_bound(ty, s)) {
            out.lower_bounds.insert(id, bytes);
        }
        if let Some(bytes) = stats.upper.as_ref().and_then(|s| encode_bound(ty, s)) {
            out.upper_bounds.insert(id, bytes);
        }
    }
    out
}

// ── Reading a data file ───────────────────────────────────────────────────

/// How one table column is produced from a file's batches.
#[derive(Debug, Clone)]
enum Source {
    /// The file column at this index, cast to the table type when they differ.
    Column(usize),
    /// The file has none: the identity partition value.
    Constant(Option<String>),
    /// The file has none, and the column is optional.
    Nulls,
}

struct Target {
    id: i32,
    name: String,
    ty: DataType,
    nullable: bool,
}

/// Brings the batches of one data file to the table's current shape: columns
/// matched by field id, renamed, promoted, filled in, and the rows a position
/// delete removed dropped.
#[derive(Debug)]
pub(crate) struct FileConformer {
    target: Arc<Schema>,
    columns: Vec<(i32, String, DataType, bool)>,
    constants: BTreeMap<String, Option<String>>,
    deletes: Option<Arc<Vec<u64>>>,
    offset: u64,
    mapping: Option<Vec<Source>>,
}

impl FileConformer {
    /// The conformer for `entry`, or `None` when `snap` is not an Iceberg table.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when the table's schema cannot be
    /// read as Arrow.
    pub(crate) fn new(
        snap: &TableSnapshot,
        entry: &DataFileEntry,
    ) -> Result<Option<Self>, SaciError> {
        let Some(table) = snap.iceberg.as_deref() else {
            return Ok(None);
        };
        let targets = table
            .schema
            .fields
            .iter()
            .map(|f| {
                Ok(Target {
                    id: f.id,
                    name: f.name.clone(),
                    ty: to_arrow(&f.ty)?,
                    nullable: !f.required,
                })
            })
            .collect::<Result<Vec<_>, SaciError>>()?;
        let target = Arc::new(Schema::new(
            targets
                .iter()
                .map(|t| Field::new(&t.name, t.ty.clone(), t.nullable))
                .collect::<Vec<_>>(),
        ));
        Ok(Some(Self {
            target,
            columns: targets
                .into_iter()
                .map(|t| (t.id, t.name, t.ty, t.nullable))
                .collect(),
            constants: entry.partition_values.clone(),
            deletes: table.deletes.get(&entry.path).cloned(),
            offset: 0,
            mapping: None,
        }))
    }

    fn plan_for(&self, file: &Schema) -> Result<Vec<Source>, SaciError> {
        let ids: Vec<Option<i32>> = file
            .fields()
            .iter()
            .map(|f| f.metadata().get(FIELD_ID).and_then(|v| v.parse().ok()))
            .collect();
        let by_id = ids.iter().any(Option::is_some);
        let mut out = Vec::with_capacity(self.columns.len());
        for (id, name, ty, nullable) in &self.columns {
            let found = if by_id {
                ids.iter().position(|i| *i == Some(*id))
            } else {
                file.index_of(name).ok()
            };
            match found {
                Some(i) => {
                    let file_ty = file.field(i).data_type();
                    if file_ty != ty {
                        let nested = matches!(
                            ty,
                            DataType::Struct(_) | DataType::List(_) | DataType::Map(..)
                        );
                        let ok = if nested {
                            plain(file_ty) == plain(ty)
                        } else {
                            can_cast_types(file_ty, ty)
                        };
                        if !ok {
                            return Err(configuration(format!(
                                "iceberg: column '{name}' is {file_ty:?} in a data file and {ty:?} in the table"
                            )));
                        }
                    }
                    out.push(Source::Column(i));
                }
                None => match self.constants.get(name) {
                    Some(v) => out.push(Source::Constant(v.clone())),
                    None if *nullable => out.push(Source::Nulls),
                    None => {
                        return Err(configuration(format!(
                            "iceberg: required column '{name}' is missing from a data file"
                        )));
                    }
                },
            }
        }
        Ok(out)
    }

    /// Conform one batch; `None` when every row of it is deleted.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] for a file column the table cannot
    /// read, and [`SaciError::Generic`] for a failed cast.
    pub(crate) fn apply(&mut self, batch: RecordBatch) -> Result<Option<RecordBatch>, SaciError> {
        if self.mapping.is_none() {
            self.mapping = Some(self.plan_for(batch.schema_ref())?);
        }
        let Some(mapping) = &self.mapping else {
            return Err(generic("iceberg: no column mapping for a data file"));
        };
        let rows = batch.num_rows();
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
        let cast = CastOptions {
            safe: false,
            ..Default::default()
        };
        for ((_, name, ty, _), source) in self.columns.iter().zip(mapping) {
            columns.push(match source {
                Source::Column(i) => {
                    let array = batch.column(*i);
                    if array.data_type() == ty {
                        Arc::clone(array)
                    } else {
                        cast_with_options(array, ty, &cast).map_err(|e| {
                            generic(format!(
                                "iceberg: column '{name}' cannot be read as {ty:?}: {e}"
                            ))
                        })?
                    }
                }
                Source::Constant(v) => synth_partition_column(name, v.as_deref(), ty, rows)?,
                Source::Nulls => new_null_array(ty, rows),
            });
        }
        let out = RecordBatch::try_new_with_options(
            Arc::clone(&self.target),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|e| generic(format!("iceberg: conformed batch: {e}")))?;
        let start = self.offset;
        self.offset += rows as u64;
        let Some(deleted) = &self.deletes else {
            return Ok(Some(out));
        };
        let lo = deleted.partition_point(|&p| p < start);
        let hi = deleted.partition_point(|&p| p < start + rows as u64);
        if lo == hi {
            return Ok(Some(out));
        }
        let mut keep = vec![true; rows];
        for &p in &deleted[lo..hi] {
            keep[(p - start) as usize] = false;
        }
        let kept = filter_record_batch(&out, &BooleanArray::from(keep))
            .map_err(|e| generic(format!("iceberg: applying position deletes: {e}")))?;
        Ok((kept.num_rows() > 0).then_some(kept))
    }
}

/// `dt` without field metadata and with list items named alike, so two nested
/// types compare by names, types and nullability only.
fn plain(dt: &DataType) -> DataType {
    match dt {
        DataType::Struct(fields) => DataType::Struct(Fields::from(
            fields
                .iter()
                .map(|f| Field::new(f.name(), plain(f.data_type()), f.is_nullable()))
                .collect::<Vec<_>>(),
        )),
        DataType::List(item) => DataType::List(Arc::new(Field::new(
            "element",
            plain(item.data_type()),
            item.is_nullable(),
        ))),
        DataType::Map(entries, sorted) => DataType::Map(
            Arc::new(Field::new(
                "key_value",
                plain(entries.data_type()),
                entries.is_nullable(),
            )),
            *sorted,
        ),
        other => other.clone(),
    }
}
