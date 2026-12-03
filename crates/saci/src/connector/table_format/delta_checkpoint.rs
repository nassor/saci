//! Delta Lake checkpoints: writing the classic single-file checkpoint, and
//! reading classic and multi-part ones.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{ListBuilder, MapBuilder, MapFieldNames, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
    new_null_array,
};
use arrow_buffer::NullBuffer;
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Fields, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use super::delta::{
    Action, Add, DeltaState, Format, MetaData, Protocol, Remove, Txn, render_stats, uri_encode,
};
use super::delta_dv::DeletionVectorDescriptor;
use super::{DataFileEntry, TableSnapshot, TableStorage, blocking};
use crate::error::SaciError;

/// Commits between checkpoints when `delta.checkpointInterval` says nothing.
const DEFAULT_INTERVAL: u64 = 10;
/// Add rows per record batch of a checkpoint.
const ADD_CHUNK: usize = 10_000;
/// Tombstones are kept this long unless `delta.deletedFileRetentionDuration` says otherwise.
const DEFAULT_RETENTION_MS: i64 = 7 * 24 * 3_600_000;

// ── Schema of a checkpoint ────────────────────────────────────────────────

fn string_map_names() -> MapFieldNames {
    MapFieldNames {
        entry: "key_value".into(),
        key: "key".into(),
        value: "value".into(),
    }
}

/// `map<string,string>` exactly as [`MapBuilder`] builds it.
fn map_type() -> DataType {
    let mut b = MapBuilder::new(
        Some(string_map_names()),
        StringBuilder::new(),
        StringBuilder::new(),
    );
    b.finish().data_type().clone()
}

fn list_of_strings() -> DataType {
    let mut b = ListBuilder::new(StringBuilder::new());
    b.finish().data_type().clone()
}

fn dv_fields() -> Fields {
    Fields::from(vec![
        Field::new("storageType", DataType::Utf8, true),
        Field::new("pathOrInlineDv", DataType::Utf8, true),
        Field::new("offset", DataType::Int32, true),
        Field::new("sizeInBytes", DataType::Int32, true),
        Field::new("cardinality", DataType::Int64, true),
    ])
}

fn txn_fields() -> Fields {
    Fields::from(vec![
        Field::new("appId", DataType::Utf8, true),
        Field::new("version", DataType::Int64, true),
        Field::new("lastUpdated", DataType::Int64, true),
    ])
}

fn add_fields() -> Fields {
    Fields::from(vec![
        Field::new("path", DataType::Utf8, true),
        Field::new("partitionValues", map_type(), true),
        Field::new("size", DataType::Int64, true),
        Field::new("modificationTime", DataType::Int64, true),
        Field::new("dataChange", DataType::Boolean, true),
        Field::new("stats", DataType::Utf8, true),
        Field::new("tags", map_type(), true),
        Field::new("deletionVector", DataType::Struct(dv_fields()), true),
        Field::new("baseRowId", DataType::Int64, true),
        Field::new("defaultRowCommitVersion", DataType::Int64, true),
        Field::new("clusteringProvider", DataType::Utf8, true),
    ])
}

fn remove_fields() -> Fields {
    Fields::from(vec![
        Field::new("path", DataType::Utf8, true),
        Field::new("deletionTimestamp", DataType::Int64, true),
        Field::new("dataChange", DataType::Boolean, true),
        Field::new("extendedFileMetadata", DataType::Boolean, true),
        Field::new("partitionValues", map_type(), true),
        Field::new("size", DataType::Int64, true),
        Field::new("stats", DataType::Utf8, true),
        Field::new("tags", map_type(), true),
        Field::new("deletionVector", DataType::Struct(dv_fields()), true),
        Field::new("baseRowId", DataType::Int64, true),
        Field::new("defaultRowCommitVersion", DataType::Int64, true),
    ])
}

fn format_fields() -> Fields {
    Fields::from(vec![
        Field::new("provider", DataType::Utf8, true),
        Field::new("options", map_type(), true),
    ])
}

fn metadata_fields() -> Fields {
    Fields::from(vec![
        Field::new("id", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("description", DataType::Utf8, true),
        Field::new("format", DataType::Struct(format_fields()), true),
        Field::new("schemaString", DataType::Utf8, true),
        Field::new("partitionColumns", list_of_strings(), true),
        Field::new("createdTime", DataType::Int64, true),
        Field::new("configuration", map_type(), true),
    ])
}

fn protocol_fields() -> Fields {
    Fields::from(vec![
        Field::new("minReaderVersion", DataType::Int32, true),
        Field::new("minWriterVersion", DataType::Int32, true),
        Field::new("readerFeatures", list_of_strings(), true),
        Field::new("writerFeatures", list_of_strings(), true),
    ])
}

fn checkpoint_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("txn", DataType::Struct(txn_fields()), true),
        Field::new("add", DataType::Struct(add_fields()), true),
        Field::new("remove", DataType::Struct(remove_fields()), true),
        Field::new("metaData", DataType::Struct(metadata_fields()), true),
        Field::new("protocol", DataType::Struct(protocol_fields()), true),
    ]))
}

// ── Array builders ────────────────────────────────────────────────────────

fn strings<'a>(values: impl IntoIterator<Item = Option<&'a str>>) -> ArrayRef {
    Arc::new(StringArray::from_iter(values))
}

/// A `map<string,string>` array: `None` is a null map.
fn maps<'a>(
    rows: impl IntoIterator<Item = Option<&'a BTreeMap<String, Option<String>>>>,
) -> Result<ArrayRef, SaciError> {
    let mut b = MapBuilder::new(
        Some(string_map_names()),
        StringBuilder::new(),
        StringBuilder::new(),
    );
    for row in rows {
        match row {
            Some(map) => {
                for (k, v) in map {
                    b.keys().append_value(k);
                    b.values().append_option(v.as_deref());
                }
                b.append(true)
            }
            None => b.append(false),
        }
        .map_err(|e| SaciError::generic(format!("delta checkpoint map: {e}")))?;
    }
    Ok(Arc::new(b.finish()))
}

fn string_lists(rows: &[Option<&[String]>]) -> ArrayRef {
    let mut b = ListBuilder::new(StringBuilder::new());
    for row in rows {
        match row {
            Some(items) => {
                for item in *items {
                    b.values().append_value(item);
                }
                b.append(true);
            }
            None => b.append(false),
        }
    }
    Arc::new(b.finish())
}

fn struct_array(
    fields: Fields,
    children: Vec<ArrayRef>,
    valid: Option<Vec<bool>>,
) -> Result<ArrayRef, SaciError> {
    StructArray::try_new(fields, children, valid.map(NullBuffer::from))
        .map(|a| Arc::new(a) as ArrayRef)
        .map_err(|e| SaciError::generic(format!("delta checkpoint struct: {e}")))
}

fn dv_array(dvs: &[Option<&DeletionVectorDescriptor>]) -> Result<ArrayRef, SaciError> {
    let valid: Vec<bool> = dvs.iter().map(Option::is_some).collect();
    let children: Vec<ArrayRef> = vec![
        strings(dvs.iter().map(|d| d.map(|d| d.storage_type.as_str()))),
        strings(dvs.iter().map(|d| d.map(|d| d.path_or_inline_dv.as_str()))),
        Arc::new(Int32Array::from_iter(
            dvs.iter().map(|d| d.and_then(|d| d.offset)),
        )),
        Arc::new(Int32Array::from_iter(
            dvs.iter().map(|d| d.map(|d| d.size_in_bytes)),
        )),
        Arc::new(Int64Array::from_iter(
            dvs.iter().map(|d| d.map(|d| d.cardinality)),
        )),
    ];
    struct_array(dv_fields(), children, Some(valid))
}

fn nulls(dt: &DataType, n: usize) -> ArrayRef {
    new_null_array(dt, n)
}

/// One batch holding `rows` of exactly one action kind: the named column is
/// the filled struct, the other four are null.
fn batch(schema: &Arc<Schema>, column: &str, filled: ArrayRef) -> Result<RecordBatch, SaciError> {
    let n = filled.len();
    let columns = schema
        .fields()
        .iter()
        .map(|f| {
            if f.name() == column {
                Arc::clone(&filled)
            } else {
                nulls(f.data_type(), n)
            }
        })
        .collect();
    RecordBatch::try_new(Arc::clone(schema), columns)
        .map_err(|e| SaciError::generic(format!("delta checkpoint batch: {e}")))
}

fn add_batch(
    schema: &Arc<Schema>,
    files: &[DataFileEntry],
    mod_times: &std::collections::HashMap<String, i64>,
    table_schema: &Schema,
) -> Result<RecordBatch, SaciError> {
    let n = files.len();
    let paths: Vec<String> = files.iter().map(|f| uri_encode(&f.path)).collect();
    let stats: Vec<String> = files
        .iter()
        .map(|f| render_stats(f, table_schema))
        .collect();
    let children: Vec<ArrayRef> = vec![
        strings(paths.iter().map(|p| Some(p.as_str()))),
        maps(files.iter().map(|f| Some(&f.partition_values)))?,
        Arc::new(Int64Array::from_iter(
            files.iter().map(|f| Some(f.size as i64)),
        )),
        Arc::new(Int64Array::from_iter(
            files.iter().map(|f| mod_times.get(&f.path).copied()),
        )),
        // A checkpoint holds state, not changes.
        Arc::new(BooleanArray::from(vec![false; n])),
        strings(stats.iter().map(|s| Some(s.as_str()))),
        maps((0..n).map(|_| None))?,
        dv_array(
            &files
                .iter()
                .map(|f| f.deletion_vector.as_ref())
                .collect::<Vec<_>>(),
        )?,
        nulls(&DataType::Int64, n),
        nulls(&DataType::Int64, n),
        nulls(&DataType::Utf8, n),
    ];
    batch(schema, "add", struct_array(add_fields(), children, None)?)
}

fn remove_batch(schema: &Arc<Schema>, removes: &[&Remove]) -> Result<RecordBatch, SaciError> {
    let n = removes.len();
    let children: Vec<ArrayRef> = vec![
        strings(removes.iter().map(|r| Some(r.path.as_str()))),
        Arc::new(Int64Array::from_iter(
            removes.iter().map(|r| r.deletion_timestamp),
        )),
        Arc::new(BooleanArray::from_iter(
            removes.iter().map(|r| Some(r.data_change)),
        )),
        Arc::new(BooleanArray::from_iter(
            removes.iter().map(|r| r.extended_file_metadata),
        )),
        maps(removes.iter().map(|r| r.partition_values.as_ref()))?,
        Arc::new(Int64Array::from_iter(
            removes.iter().map(|r| r.size.map(|s| s as i64)),
        )),
        nulls(&DataType::Utf8, n),
        maps((0..n).map(|_| None))?,
        dv_array(
            &removes
                .iter()
                .map(|r| r.deletion_vector.as_ref())
                .collect::<Vec<_>>(),
        )?,
        nulls(&DataType::Int64, n),
        nulls(&DataType::Int64, n),
    ];
    batch(
        schema,
        "remove",
        struct_array(remove_fields(), children, None)?,
    )
}

fn protocol_batch(schema: &Arc<Schema>, p: &Protocol) -> Result<RecordBatch, SaciError> {
    let children: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![p.min_reader_version as i32])),
        Arc::new(Int32Array::from(vec![p.min_writer_version as i32])),
        string_lists(&[p.reader_features.as_deref()]),
        string_lists(&[p.writer_features.as_deref()]),
    ];
    batch(
        schema,
        "protocol",
        struct_array(protocol_fields(), children, None)?,
    )
}

fn metadata_batch(schema: &Arc<Schema>, m: &MetaData) -> Result<RecordBatch, SaciError> {
    let options: BTreeMap<String, Option<String>> = m
        .format
        .options
        .iter()
        .map(|(k, v)| (k.clone(), Some(v.clone())))
        .collect();
    let configuration: BTreeMap<String, Option<String>> = m
        .configuration
        .iter()
        .map(|(k, v)| (k.clone(), Some(v.clone())))
        .collect();
    let format = struct_array(
        format_fields(),
        vec![
            strings([Some(m.format.provider.as_str())]),
            maps([Some(&options)])?,
        ],
        None,
    )?;
    let children: Vec<ArrayRef> = vec![
        strings([Some(m.id.as_str())]),
        strings([m.name.as_deref()]),
        strings([m.description.as_deref()]),
        format,
        strings([Some(m.schema_string.as_str())]),
        string_lists(&[Some(m.partition_columns.as_slice())]),
        Arc::new(Int64Array::from(vec![m.created_time])),
        maps([Some(&configuration)])?,
    ];
    batch(
        schema,
        "metaData",
        struct_array(metadata_fields(), children, None)?,
    )
}

fn txn_batch(schema: &Arc<Schema>, txns: &BTreeMap<String, i64>) -> Result<RecordBatch, SaciError> {
    let n = txns.len();
    let children: Vec<ArrayRef> = vec![
        strings(txns.keys().map(|k| Some(k.as_str()))),
        Arc::new(Int64Array::from_iter(txns.values().map(|v| Some(*v)))),
        nulls(&DataType::Int64, n),
    ];
    batch(schema, "txn", struct_array(txn_fields(), children, None)?)
}

// ── Writing ───────────────────────────────────────────────────────────────

/// `delta.deletedFileRetentionDuration` in milliseconds: `interval N <unit>`
/// with a unit of day, hour or week; anything else is the default.
fn retention_ms(config: &BTreeMap<String, String>) -> i64 {
    let parse = |text: &str| {
        let mut it = text.split_whitespace();
        let (Some("interval"), Some(n), Some(unit), None) =
            (it.next(), it.next(), it.next(), it.next())
        else {
            return None;
        };
        let n: i64 = n.parse().ok()?;
        let unit_ms = match unit.trim_end_matches('s') {
            "hour" => 3_600_000,
            "day" => 24 * 3_600_000,
            "week" => 7 * 24 * 3_600_000,
            _ => return None,
        };
        n.checked_mul(unit_ms)
    };
    config
        .get("delta.deletedFileRetentionDuration")
        .and_then(|v| parse(v))
        .unwrap_or(DEFAULT_RETENTION_MS)
}

/// The checkpoint interval: the positive integer `delta.checkpointInterval`,
/// else ten commits.
fn interval(config: &BTreeMap<String, String>) -> u64 {
    config
        .get("delta.checkpointInterval")
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|n| *n > 0)
        .unwrap_or(DEFAULT_INTERVAL)
}

struct Built {
    bytes: Vec<u8>,
    actions: usize,
    adds: usize,
}

fn build(snapshot: &TableSnapshot, state: &DeltaState, now_ms: i64) -> Result<Built, SaciError> {
    let schema = checkpoint_schema();
    let table_schema = snapshot
        .schema
        .as_deref()
        .ok_or_else(|| SaciError::generic("delta checkpoint: snapshot has no schema"))?;
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, Arc::clone(&schema), None)
        .map_err(|e| SaciError::generic(format!("delta checkpoint writer: {e}")))?;
    let mut write = |b: RecordBatch| {
        writer
            .write(&b)
            .map_err(|e| SaciError::generic(format!("delta checkpoint write: {e}")))
    };
    let retention = retention_ms(&state.metadata.configuration);
    let live_removes: Vec<&Remove> = state
        .removes
        .values()
        .filter(|r| r.deletion_timestamp.is_none_or(|t| t + retention > now_ms))
        .collect();

    write(protocol_batch(&schema, &state.protocol)?)?;
    write(metadata_batch(&schema, &state.metadata)?)?;
    if !state.txns.is_empty() {
        write(txn_batch(&schema, &state.txns)?)?;
    }
    for chunk in snapshot.files.chunks(ADD_CHUNK) {
        write(add_batch(&schema, chunk, &state.mod_times, table_schema)?)?;
    }
    if !live_removes.is_empty() {
        write(remove_batch(&schema, &live_removes)?)?;
    }
    writer
        .close()
        .map_err(|e| SaciError::generic(format!("delta checkpoint close: {e}")))?;
    Ok(Built {
        bytes: out,
        actions: 2 + state.txns.len() + snapshot.files.len() + live_removes.len(),
        adds: snapshot.files.len(),
    })
}

/// After commit `snapshot.version`, write a checkpoint when it falls on the
/// table's interval: `_delta_log/<version>.checkpoint.parquet`, then the
/// `_last_checkpoint` hint that names it.
pub(in crate::connector::table_format) async fn maybe_checkpoint(
    storage: &dyn TableStorage,
    snapshot: &TableSnapshot,
) -> Result<(), SaciError> {
    let (Some(version), Some(state)) = (snapshot.version, snapshot.delta.as_deref()) else {
        return Ok(());
    };
    if version == 0 || version % interval(&state.metadata.configuration) != 0 {
        return Ok(());
    }
    let owned = snapshot.clone();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let built = blocking(move || {
        let Some(state) = owned.delta.clone() else {
            return Err(SaciError::generic(
                "delta checkpoint: snapshot has no log state",
            ));
        };
        build(&owned, &state, now_ms)
    })
    .await?;
    let size_in_bytes = built.bytes.len();
    storage
        .put_bytes(
            &format!("_delta_log/{version:020}.checkpoint.parquet"),
            built.bytes,
        )
        .await?;
    let hint = serde_json::json!({
        "version": version,
        "size": built.actions,
        "sizeInBytes": size_in_bytes,
        "numOfAddFiles": built.adds,
    });
    storage
        .put_bytes("_delta_log/_last_checkpoint", hint.to_string().into_bytes())
        .await
}

// ── Reading ───────────────────────────────────────────────────────────────

/// Read the files of one checkpoint, in part order, as actions.
pub(in crate::connector::table_format) async fn read_checkpoint(
    storage: &dyn TableStorage,
    parts: &[String],
) -> Result<Vec<Action>, SaciError> {
    if parts.is_empty() {
        return Ok(Vec::new());
    }
    let files: Vec<Bytes> = super::delta::get_many(storage, parts, 4)
        .await?
        .into_iter()
        .zip(parts)
        .map(|(bytes, p)| {
            bytes
                .ok_or_else(|| SaciError::generic(format!("delta: checkpoint part {p} is missing")))
        })
        .collect::<Result<_, _>>()?;
    blocking(move || {
        let mut actions = Vec::new();
        for bytes in files {
            actions.extend(parse_checkpoint(bytes)?);
        }
        Ok(actions)
    })
    .await
}

fn named<'a>(s: &'a StructArray, name: &str) -> Option<&'a ArrayRef> {
    s.column_by_name(name)
}

fn as_strings(col: Option<&ArrayRef>) -> Option<ArrayRef> {
    col.and_then(|c| cast(c, &DataType::Utf8).ok())
}

fn as_int64(col: Option<&ArrayRef>) -> Option<ArrayRef> {
    col.and_then(|c| cast(c, &DataType::Int64).ok())
}

fn string_at(col: &Option<ArrayRef>, i: usize) -> Option<String> {
    let arr = col.as_ref()?.as_string_opt::<i32>()?;
    (!arr.is_null(i)).then(|| arr.value(i).to_string())
}

fn int_at(col: &Option<ArrayRef>, i: usize) -> Option<i64> {
    let arr = col.as_ref()?.as_primitive_opt::<Int64Type>()?;
    (!arr.is_null(i)).then(|| arr.value(i))
}

fn bool_at(col: Option<&ArrayRef>, i: usize) -> Option<bool> {
    let arr = col?.as_boolean_opt()?;
    (!arr.is_null(i)).then(|| arr.value(i))
}

fn map_at(col: Option<&ArrayRef>, i: usize) -> Option<BTreeMap<String, Option<String>>> {
    let map = col?.as_map_opt()?;
    if map.is_null(i) {
        return None;
    }
    let entries = map.value(i);
    let keys = as_strings(Some(entries.column(0)))?;
    let values = as_strings(Some(entries.column(1)))?;
    let (keys, values) = (keys.as_string::<i32>(), values.as_string::<i32>());
    Some(
        (0..entries.len())
            .map(|j| {
                (
                    keys.value(j).to_string(),
                    (!values.is_null(j)).then(|| values.value(j).to_string()),
                )
            })
            .collect(),
    )
}

fn list_at(col: Option<&ArrayRef>, i: usize) -> Option<Vec<String>> {
    let list = col?.as_list_opt::<i32>()?;
    if list.is_null(i) {
        return None;
    }
    let values = as_strings(Some(&list.value(i)))?;
    let values = values.as_string::<i32>();
    Some(
        (0..values.len())
            .map(|j| values.value(j).to_string())
            .collect(),
    )
}

fn dv_at(col: Option<&ArrayRef>, i: usize) -> Option<DeletionVectorDescriptor> {
    let dv = col?.as_struct_opt()?;
    if dv.is_null(i) {
        return None;
    }
    let storage_type = as_strings(named(dv, "storageType"));
    let path = as_strings(named(dv, "pathOrInlineDv"));
    let offset = named(dv, "offset").and_then(|c| cast(c, &DataType::Int32).ok());
    let size = named(dv, "sizeInBytes").and_then(|c| cast(c, &DataType::Int32).ok());
    let cardinality = as_int64(named(dv, "cardinality"));
    Some(DeletionVectorDescriptor {
        storage_type: string_at(&storage_type, i)?,
        path_or_inline_dv: string_at(&path, i)?,
        offset: offset
            .as_ref()
            .and_then(|a| a.as_primitive_opt::<Int32Type>())
            .and_then(|a| (!a.is_null(i)).then(|| a.value(i))),
        size_in_bytes: size
            .as_ref()
            .and_then(|a| a.as_primitive_opt::<Int32Type>())
            .map(|a| a.value(i))?,
        cardinality: int_at(&cardinality, i)?,
    })
}

fn parse_checkpoint(bytes: Bytes) -> Result<Vec<Action>, SaciError> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .and_then(|b| b.build())
        .map_err(|e| SaciError::generic(format!("delta checkpoint read: {e}")))?;
    let mut actions = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|e| SaciError::generic(format!("delta checkpoint read: {e}")))?;
        let col = |name: &str| batch.column_by_name(name).and_then(|c| c.as_struct_opt());
        for name in ["sidecar", "checkpointMetadata"] {
            if let Some(s) = col(name)
                && s.null_count() < s.len()
            {
                return Err(SaciError::generic(
                    "delta: reader feature 'v2Checkpoint' is not supported",
                ));
            }
        }
        if let Some(s) = col("protocol") {
            let min_reader = as_int64(named(s, "minReaderVersion"));
            let min_writer = as_int64(named(s, "minWriterVersion"));
            for i in (0..s.len()).filter(|i| !s.is_null(*i)) {
                actions.push(Action {
                    protocol: Some(Protocol {
                        min_reader_version: int_at(&min_reader, i).unwrap_or(1) as u32,
                        min_writer_version: int_at(&min_writer, i).unwrap_or(2) as u32,
                        reader_features: list_at(named(s, "readerFeatures"), i),
                        writer_features: list_at(named(s, "writerFeatures"), i),
                    }),
                    ..Action::default()
                });
            }
        }
        if let Some(s) = col("metaData") {
            let id = as_strings(named(s, "id"));
            let name = as_strings(named(s, "name"));
            let description = as_strings(named(s, "description"));
            let schema_string = as_strings(named(s, "schemaString"));
            let created = as_int64(named(s, "createdTime"));
            let format = named(s, "format").and_then(|f| f.as_struct_opt());
            let provider = format.and_then(|f| as_strings(named(f, "provider")));
            for i in (0..s.len()).filter(|i| !s.is_null(*i)) {
                actions.push(Action {
                    meta_data: Some(MetaData {
                        id: string_at(&id, i).unwrap_or_default(),
                        name: string_at(&name, i),
                        description: string_at(&description, i),
                        format: Format {
                            provider: string_at(&provider, i).unwrap_or_else(|| "parquet".into()),
                            options: format
                                .and_then(|f| map_at(named(f, "options"), i))
                                .unwrap_or_default()
                                .into_iter()
                                .filter_map(|(k, v)| v.map(|v| (k, v)))
                                .collect(),
                        },
                        schema_string: string_at(&schema_string, i).ok_or_else(|| {
                            SaciError::generic("delta checkpoint: metaData has no schemaString")
                        })?,
                        partition_columns: list_at(named(s, "partitionColumns"), i)
                            .unwrap_or_default(),
                        created_time: int_at(&created, i),
                        configuration: map_at(named(s, "configuration"), i)
                            .unwrap_or_default()
                            .into_iter()
                            .filter_map(|(k, v)| v.map(|v| (k, v)))
                            .collect(),
                    }),
                    ..Action::default()
                });
            }
        }
        if let Some(s) = col("txn") {
            let app = as_strings(named(s, "appId"));
            let version = as_int64(named(s, "version"));
            for i in (0..s.len()).filter(|i| !s.is_null(*i)) {
                if let (Some(app_id), Some(v)) = (string_at(&app, i), int_at(&version, i)) {
                    actions.push(Action {
                        txn: Some(Txn { app_id, version: v }),
                        ..Action::default()
                    });
                }
            }
        }
        if let Some(s) = col("remove") {
            let path = as_strings(named(s, "path"));
            let ts = as_int64(named(s, "deletionTimestamp"));
            let size = as_int64(named(s, "size"));
            for i in (0..s.len()).filter(|i| !s.is_null(*i)) {
                actions.push(Action {
                    remove: Some(Remove {
                        path: string_at(&path, i).unwrap_or_default(),
                        deletion_timestamp: int_at(&ts, i),
                        data_change: bool_at(named(s, "dataChange"), i).unwrap_or(false),
                        extended_file_metadata: bool_at(named(s, "extendedFileMetadata"), i),
                        partition_values: map_at(named(s, "partitionValues"), i),
                        size: int_at(&size, i).map(|v| v as u64),
                        deletion_vector: dv_at(named(s, "deletionVector"), i),
                    }),
                    ..Action::default()
                });
            }
        }
        if let Some(s) = col("add") {
            let path = as_strings(named(s, "path"));
            let size = as_int64(named(s, "size"));
            let modified = as_int64(named(s, "modificationTime"));
            let stats = as_strings(named(s, "stats"));
            for i in (0..s.len()).filter(|i| !s.is_null(*i)) {
                actions.push(Action {
                    add: Some(Add {
                        path: string_at(&path, i).unwrap_or_default(),
                        partition_values: map_at(named(s, "partitionValues"), i)
                            .unwrap_or_default(),
                        size: int_at(&size, i).unwrap_or(0) as u64,
                        modification_time: int_at(&modified, i).unwrap_or(0),
                        stats: string_at(&stats, i),
                        deletion_vector: dv_at(named(s, "deletionVector"), i),
                    }),
                    ..Action::default()
                });
            }
        }
    }
    Ok(actions)
}
