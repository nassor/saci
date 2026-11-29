//! Open lakehouse table formats (Delta Lake & Apache Iceberg) over local
//! filesystems and `object_store::ObjectStore`.
//!
//! Provides ACID log commits with optimistic concurrency control, partition and
//! min/max column statistics tracking, schema evolution, time-travel snapshot
//! reads (`version` and `timestamp_as_of`), automatic small-file compaction, and
//! `append` / `overwrite` / `merge` (`MERGE INTO`) write modes.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use async_trait::async_trait;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use crate::codec::Codec;
use crate::connector::compression::{FileCompression, compress_bytes, decompress_file};
use crate::connector::partition::{
    array_value_to_json, augment_batch_with_partitions, encode_hive_value,
    reader_schema_for_partitioned_file, strip_partition_columns,
};
use crate::error::SaciError;
use crate::schema::{EvolutionPolicy, check_schema_compatibility, evolve_batch};

/// Supported open lakehouse table formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TableFormatKind {
    /// Delta Lake (`_delta_log/%020d.json`).
    Delta,
    /// Apache Iceberg v2 (`metadata/vN.metadata.json`).
    Iceberg,
}

/// Write disposition for lakehouse table sinks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TableWriteMode {
    /// Append new data files to the table.
    #[default]
    Append,
    /// Replace existing active files (scoped to written partitions when partitioned).
    Overwrite,
    /// Keyed `MERGE INTO` upsert/delete against existing active files.
    Merge,
}

/// Lakehouse table options for [`FileSource`](crate::connector::file::FileSource)
/// and [`S3Source`](crate::connector::s3::S3Source).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableFormatSourceConfig {
    /// Table format (`"delta"` or `"iceberg"`).
    pub kind: TableFormatKind,
    /// Read a specific committed snapshot/table version (time travel).
    #[serde(default)]
    pub version: Option<u64>,
    /// Read the latest snapshot committed at or before this Unix millisecond
    /// timestamp (time travel).
    #[serde(default)]
    pub timestamp_as_of: Option<i64>,
    /// Allow older data files to evolve onto the declared schema on read.
    #[serde(default)]
    pub schema_evolution: bool,
}

impl TableFormatSourceConfig {
    /// Validate source table format options.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when mutually exclusive time-travel
    /// options (`version` and `timestamp_as_of`) are both set.
    pub fn validate(&self, what: &str) -> Result<(), SaciError> {
        if self.version.is_some() && self.timestamp_as_of.is_some() {
            return Err(SaciError::configuration(format!(
                "{what}: table_format 'version' and 'timestamp_as_of' are mutually exclusive"
            )));
        }
        Ok(())
    }
}

/// Lakehouse table options for [`FileSink`](crate::connector::file::FileSink)
/// and [`S3Sink`](crate::connector::s3::S3Sink).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableFormatSinkConfig {
    /// Table format (`"delta"` or `"iceberg"`).
    pub kind: TableFormatKind,
    /// Write mode (`"append"`, `"overwrite"`, or `"merge"`).
    #[serde(default)]
    pub write_mode: TableWriteMode,
    /// Join/key column names required when `write_mode = "merge"`.
    #[serde(default, deserialize_with = "crate::config::one_or_many")]
    pub merge_keys: Vec<String>,
    /// Allow additive nullable columns and compatible type widenings across commits.
    #[serde(default)]
    pub schema_evolution: bool,
    /// Automatically compact partitions with at least this many active files (`>= 2`).
    #[serde(default)]
    pub compact_min_files: Option<usize>,
    /// Maximum optimistic-concurrency commit retries on version conflict (default `10`).
    #[serde(default = "default_max_commit_retries")]
    pub max_commit_retries: usize,
}

impl TableFormatSinkConfig {
    /// Validate sink table format options.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `write_mode="merge"` omits
    /// `merge_keys` or `compact_min_files` is less than `2`.
    pub fn validate(&self, what: &str) -> Result<(), SaciError> {
        if self.write_mode == TableWriteMode::Merge && self.merge_keys.is_empty() {
            return Err(SaciError::configuration(format!(
                "{what}: table_format write_mode=\"merge\" requires non-empty 'merge_keys'"
            )));
        }
        if let Some(min_files) = self.compact_min_files
            && min_files < 2
        {
            return Err(SaciError::configuration(format!(
                "{what}: table_format 'compact_min_files' must be at least 2, got {min_files}"
            )));
        }
        Ok(())
    }
}

/// A staged partitioned data file awaiting a Delta or Iceberg commit:
/// `(relative_path, byte_size, partition_values, batches)`.
pub type StagedTableFile = (
    String,
    u64,
    BTreeMap<String, Option<String>>,
    Vec<RecordBatch>,
);

fn default_max_commit_retries() -> usize {
    10
}

/// One active data file entry tracked in a table snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DataFileEntry {
    /// Relative path from the table root.
    pub path: String,
    /// File byte size.
    pub size: u64,
    /// Row count inside this file.
    pub num_records: usize,
    /// Partition column values for this file.
    #[serde(default)]
    pub partition_values: BTreeMap<String, Option<String>>,
    /// Per-column minimum values.
    #[serde(default)]
    pub min_values: BTreeMap<String, Json>,
    /// Per-column maximum values.
    #[serde(default)]
    pub max_values: BTreeMap<String, Json>,
    /// Per-column null counts.
    #[serde(default)]
    pub null_counts: BTreeMap<String, usize>,
    /// Modification timestamp in Unix milliseconds.
    #[serde(default)]
    pub modification_time: i64,
}

/// Loaded state of a Delta Lake or Apache Iceberg table at a given version.
#[derive(Debug, Clone)]
pub struct TableSnapshot {
    /// Current committed version (`None` if table has no commits yet).
    pub version: Option<u64>,
    /// Active table Arrow schema.
    pub schema: Option<Arc<Schema>>,
    /// Declared partition columns.
    pub partition_columns: Vec<String>,
    /// Active data files in this snapshot.
    pub files: Vec<DataFileEntry>,
    /// Persistent Delta table UUID or Iceberg table UUID.
    pub table_id: Option<String>,
}

/// Storage backend abstraction over local directories and `object_store`.
#[async_trait]
pub trait TableStorage: Send + Sync {
    /// List relative file paths under `prefix`.
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>, SaciError>;
    /// Read bytes at `rel_path`, returning `Ok(None)` when absent.
    async fn get_bytes(&self, rel_path: &str) -> Result<Option<Vec<u8>>, SaciError>;
    /// Write or overwrite bytes at `rel_path`.
    async fn put_bytes(&self, rel_path: &str, bytes: Vec<u8>) -> Result<(), SaciError>;
    /// Atomically create `rel_path` only if it does not yet exist.
    /// Returns `Ok(true)` if created, `Ok(false)` on conflict.
    async fn put_if_not_exists(&self, rel_path: &str, bytes: Vec<u8>) -> Result<bool, SaciError>;
}

/// Local filesystem table storage rooted at a directory.
#[derive(Debug, Clone)]
pub struct LocalTableStorage {
    root: PathBuf,
}

impl LocalTableStorage {
    /// Create a local table storage rooted at `root`.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    fn resolve(&self, rel_path: &str) -> PathBuf {
        let mut p = self.root.clone();
        for seg in rel_path.split('/').filter(|s| !s.is_empty()) {
            p.push(seg);
        }
        p
    }
}

#[async_trait]
impl TableStorage for LocalTableStorage {
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>, SaciError> {
        let base = self.resolve(prefix);
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            if !base.exists() {
                return Ok(Vec::new());
            }
            let mut out = Vec::new();
            collect_local_files(&root, &base, &mut out)?;
            out.sort();
            Ok(out)
        })
        .await
        .map_err(|e| SaciError::generic(format!("table list spawn_blocking: {e}")))?
    }

    async fn get_bytes(&self, rel_path: &str) -> Result<Option<Vec<u8>>, SaciError> {
        let path = self.resolve(rel_path);
        tokio::task::spawn_blocking(move || match std::fs::read(&path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(SaciError::generic(format!("table read {:?}: {e}", path))),
        })
        .await
        .map_err(|e| SaciError::generic(format!("table read spawn_blocking: {e}")))?
    }

    async fn put_bytes(&self, rel_path: &str, bytes: Vec<u8>) -> Result<(), SaciError> {
        let path = self.resolve(rel_path);
        tokio::task::spawn_blocking(move || {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| SaciError::generic(format!("table mkdir {:?}: {e}", parent)))?;
            }
            let parent = path.parent().unwrap_or_else(|| Path::new("."));
            let mut tmp = tempfile::NamedTempFile::new_in(parent)
                .map_err(|e| SaciError::generic(format!("table temp file in {:?}: {e}", parent)))?;
            tmp.write_all(&bytes)
                .map_err(|e| SaciError::generic(format!("table write {:?}: {e}", path)))?;
            tmp.as_file()
                .sync_all()
                .map_err(|e| SaciError::generic(format!("table sync {:?}: {e}", path)))?;
            tmp.persist(&path)
                .map_err(|e| SaciError::generic(format!("table persist {:?}: {e}", path)))?;
            Ok(())
        })
        .await
        .map_err(|e| SaciError::generic(format!("table write spawn_blocking: {e}")))?
    }

    async fn put_if_not_exists(&self, rel_path: &str, bytes: Vec<u8>) -> Result<bool, SaciError> {
        let path = self.resolve(rel_path);
        tokio::task::spawn_blocking(move || {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| SaciError::generic(format!("table mkdir {:?}: {e}", parent)))?;
            }
            let parent = path.parent().unwrap_or_else(|| Path::new("."));
            let mut tmp = tempfile::NamedTempFile::new_in(parent).map_err(|e| {
                SaciError::generic(format!("table atomic temp in {:?}: {e}", parent))
            })?;
            tmp.write_all(&bytes)
                .map_err(|e| SaciError::generic(format!("table atomic write {:?}: {e}", path)))?;
            tmp.as_file()
                .sync_all()
                .map_err(|e| SaciError::generic(format!("table atomic sync {:?}: {e}", path)))?;
            match tmp.persist_noclobber(&path) {
                Ok(_) => Ok(true),
                Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
                Err(e) => Err(SaciError::generic(format!(
                    "table atomic persist {:?}: {}",
                    path, e.error
                ))),
            }
        })
        .await
        .map_err(|e| SaciError::generic(format!("table atomic spawn_blocking: {e}")))?
    }
}

fn collect_local_files(root: &Path, dir: &Path, out: &mut Vec<String>) -> Result<(), SaciError> {
    let entries = std::fs::read_dir(dir)
        .map_err(|e| SaciError::generic(format!("table read_dir {:?}: {e}", dir)))?;
    for entry in entries {
        let entry = entry.map_err(|e| SaciError::generic(format!("table dir entry: {e}")))?;
        let path = entry.path();
        if path.is_dir() {
            collect_local_files(root, &path, out)?;
        } else if path.is_file()
            && let Ok(rel) = path.strip_prefix(root)
        {
            out.push(rel.to_string_lossy().replace('\\', "/"));
        }
    }
    Ok(())
}

/// `object_store::ObjectStore`-backed table storage rooted at `prefix`.
#[cfg(feature = "connector-s3")]
#[derive(Clone)]
pub struct ObjectTableStorage {
    store: Arc<dyn object_store::ObjectStore>,
    prefix: object_store::path::Path,
}

#[cfg(feature = "connector-s3")]
impl ObjectTableStorage {
    /// Create an object-store table storage rooted at `prefix`.
    pub fn new(
        store: Arc<dyn object_store::ObjectStore>,
        prefix: impl Into<object_store::path::Path>,
    ) -> Self {
        Self {
            store,
            prefix: prefix.into(),
        }
    }

    fn full_path(&self, rel_path: &str) -> object_store::path::Path {
        let mut p = self.prefix.clone();
        for seg in rel_path.split('/').filter(|s| !s.is_empty()) {
            p = p.join(seg);
        }
        p
    }

    fn strip_prefix(&self, full: &object_store::path::Path) -> String {
        let pfx = self.prefix.as_ref().trim_matches('/');
        let s = full.as_ref();
        if pfx.is_empty() {
            s.to_string()
        } else if s == pfx {
            String::new()
        } else if let Some(rest) = s.strip_prefix(pfx).and_then(|r| r.strip_prefix('/')) {
            rest.to_string()
        } else {
            s.to_string()
        }
    }
}

#[cfg(feature = "connector-s3")]
#[async_trait]
impl TableStorage for ObjectTableStorage {
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>, SaciError> {
        use futures_util::StreamExt as _;
        let full_prefix = self.full_path(prefix);
        let mut stream = self.store.list(Some(&full_prefix));
        let mut out = Vec::new();
        while let Some(meta) = stream.next().await {
            let meta =
                meta.map_err(|e| SaciError::generic(format!("table list {full_prefix}: {e}")))?;
            if meta.size > 0 {
                out.push(self.strip_prefix(&meta.location));
            }
        }
        out.sort();
        Ok(out)
    }

    async fn get_bytes(&self, rel_path: &str) -> Result<Option<Vec<u8>>, SaciError> {
        use object_store::ObjectStoreExt as _;
        let path = self.full_path(rel_path);
        match self.store.get(&path).await {
            Ok(res) => {
                let bytes = res
                    .bytes()
                    .await
                    .map_err(|e| SaciError::generic(format!("table read {path}: {e}")))?;
                Ok(Some(bytes.to_vec()))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(SaciError::generic(format!("table get {path}: {e}"))),
        }
    }

    async fn put_bytes(&self, rel_path: &str, bytes: Vec<u8>) -> Result<(), SaciError> {
        use object_store::{ObjectStoreExt as _, PutPayload};
        let path = self.full_path(rel_path);
        self.store
            .put(&path, PutPayload::from(bytes))
            .await
            .map(|_| ())
            .map_err(|e| SaciError::generic(format!("table put {path}: {e}")))
    }

    async fn put_if_not_exists(&self, rel_path: &str, bytes: Vec<u8>) -> Result<bool, SaciError> {
        use object_store::{PutMode, PutOptions, PutPayload};
        let path = self.full_path(rel_path);
        match self
            .store
            .put_opts(
                &path,
                PutPayload::from(bytes),
                PutOptions::from(PutMode::Create),
            )
            .await
        {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
            Err(e) => Err(SaciError::generic(format!("table atomic put {path}: {e}"))),
        }
    }
}

/// Compute row count and per-column min/max/null statistics for `batches`.
pub fn compute_file_stats(
    batches: &[RecordBatch],
    rel_path: String,
    size: u64,
    partition_values: BTreeMap<String, Option<String>>,
) -> DataFileEntry {
    let mut num_records = 0usize;
    let mut min_values: BTreeMap<String, Json> = BTreeMap::new();
    let mut max_values: BTreeMap<String, Json> = BTreeMap::new();
    let mut null_counts: BTreeMap<String, usize> = BTreeMap::new();

    for batch in batches {
        num_records += batch.num_rows();
        let schema = batch.schema();
        for (col_idx, field) in schema.fields().iter().enumerate() {
            let col = batch.column(col_idx);
            let name = field.name();
            *null_counts.entry(name.clone()).or_insert(0) += col.null_count();
            for row in 0..batch.num_rows() {
                if let Some(val) = array_value_to_json(col.as_ref(), row) {
                    update_min(&mut min_values, name, &val);
                    update_max(&mut max_values, name, &val);
                }
            }
        }
    }

    DataFileEntry {
        path: rel_path,
        size,
        num_records,
        partition_values,
        min_values,
        max_values,
        null_counts,
        modification_time: Utc::now().timestamp_millis(),
    }
}

fn cmp_json(a: &Json, b: &Json) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (Json::Number(x), Json::Number(y)) => {
            if let (Some(xi), Some(yi)) = (
                x.as_i64()
                    .map(i128::from)
                    .or_else(|| x.as_u64().map(i128::from)),
                y.as_i64()
                    .map(i128::from)
                    .or_else(|| y.as_u64().map(i128::from)),
            ) {
                return Some(xi.cmp(&yi));
            }
            x.as_f64()?.partial_cmp(&y.as_f64()?)
        }
        (Json::String(x), Json::String(y)) => Some(x.cmp(y)),
        (Json::Bool(x), Json::Bool(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

fn update_min(map: &mut BTreeMap<String, Json>, key: &str, candidate: &Json) {
    match map.get(key) {
        Some(existing) => {
            if matches!(
                cmp_json(candidate, existing),
                Some(std::cmp::Ordering::Less)
            ) {
                map.insert(key.to_string(), candidate.clone());
            }
        }
        None => {
            map.insert(key.to_string(), candidate.clone());
        }
    }
}

fn update_max(map: &mut BTreeMap<String, Json>, key: &str, candidate: &Json) {
    match map.get(key) {
        Some(existing) => {
            if matches!(
                cmp_json(candidate, existing),
                Some(std::cmp::Ordering::Greater)
            ) {
                map.insert(key.to_string(), candidate.clone());
            }
        }
        None => {
            map.insert(key.to_string(), candidate.clone());
        }
    }
}

// ── Schema JSON encoding (Delta Lake & Iceberg) ───────────────────────────────

fn datatype_to_delta_json(dt: &DataType) -> Result<Json, SaciError> {
    Ok(match dt {
        DataType::Boolean => Json::String("boolean".to_string()),
        DataType::Int8 => Json::String("byte".to_string()),
        DataType::Int16 => Json::String("short".to_string()),
        DataType::Int32 => Json::String("integer".to_string()),
        DataType::Int64 => Json::String("long".to_string()),
        DataType::UInt8 => Json::String("uint8".to_string()),
        DataType::UInt16 => Json::String("uint16".to_string()),
        DataType::UInt32 => Json::String("uint32".to_string()),
        DataType::UInt64 => Json::String("uint64".to_string()),
        DataType::Float32 => Json::String("float".to_string()),
        DataType::Float64 => Json::String("double".to_string()),
        DataType::Utf8 => Json::String("string".to_string()),
        DataType::LargeUtf8 => Json::String("large_string".to_string()),
        DataType::Binary => Json::String("binary".to_string()),
        DataType::LargeBinary => Json::String("large_binary".to_string()),
        DataType::Date32 => Json::String("date".to_string()),
        DataType::Date64 => Json::String("date64".to_string()),
        DataType::Time32(TimeUnit::Second) => Json::String("time32_seconds".to_string()),
        DataType::Time32(TimeUnit::Millisecond) => Json::String("time32_millis".to_string()),
        DataType::Time64(TimeUnit::Microsecond) => Json::String("time64_micros".to_string()),
        DataType::Time64(TimeUnit::Nanosecond) => Json::String("time64_nanos".to_string()),
        DataType::Timestamp(TimeUnit::Second, None) => {
            Json::String("timestamp_seconds_ntz".to_string())
        }
        DataType::Timestamp(TimeUnit::Second, Some(_)) => {
            Json::String("timestamp_seconds".to_string())
        }
        DataType::Timestamp(TimeUnit::Millisecond, None) => {
            Json::String("timestamp_millis_ntz".to_string())
        }
        DataType::Timestamp(TimeUnit::Millisecond, Some(_)) => {
            Json::String("timestamp_millis".to_string())
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            Json::String("timestamp_ntz".to_string())
        }
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            Json::String("timestamp".to_string())
        }
        DataType::Timestamp(TimeUnit::Nanosecond, None) => {
            Json::String("timestamp_nanos_ntz".to_string())
        }
        DataType::Timestamp(TimeUnit::Nanosecond, Some(_)) => {
            Json::String("timestamp_nanos".to_string())
        }
        DataType::Decimal128(p, s) => Json::String(format!("decimal({p},{s})")),
        DataType::List(item) => serde_json::json!({
            "type": "array",
            "elementType": datatype_to_delta_json(item.data_type())?,
            "containsNull": item.is_nullable(),
        }),
        DataType::Struct(fields) => serde_json::json!({
            "type": "struct",
            "fields": fields_to_json(fields)?,
        }),
        other => {
            return Err(SaciError::configuration(format!(
                "table schema: unsupported Arrow data type {other:?}"
            )));
        }
    })
}

fn delta_json_to_datatype(v: &Json) -> Result<DataType, SaciError> {
    if let Some(s) = v.as_str() {
        return match s {
            "boolean" => Ok(DataType::Boolean),
            "byte" => Ok(DataType::Int8),
            "short" => Ok(DataType::Int16),
            "integer" => Ok(DataType::Int32),
            "long" => Ok(DataType::Int64),
            "uint8" => Ok(DataType::UInt8),
            "uint16" => Ok(DataType::UInt16),
            "uint32" => Ok(DataType::UInt32),
            "uint64" => Ok(DataType::UInt64),
            "float" => Ok(DataType::Float32),
            "double" => Ok(DataType::Float64),
            "string" => Ok(DataType::Utf8),
            "large_string" => Ok(DataType::LargeUtf8),
            "binary" => Ok(DataType::Binary),
            "large_binary" => Ok(DataType::LargeBinary),
            "date" => Ok(DataType::Date32),
            "date64" => Ok(DataType::Date64),
            "time32_seconds" => Ok(DataType::Time32(TimeUnit::Second)),
            "time32_millis" => Ok(DataType::Time32(TimeUnit::Millisecond)),
            "time64_micros" => Ok(DataType::Time64(TimeUnit::Microsecond)),
            "time64_nanos" => Ok(DataType::Time64(TimeUnit::Nanosecond)),
            "timestamp_seconds_ntz" => Ok(DataType::Timestamp(TimeUnit::Second, None)),
            "timestamp_seconds" => Ok(DataType::Timestamp(TimeUnit::Second, Some("UTC".into()))),
            "timestamp_millis_ntz" => Ok(DataType::Timestamp(TimeUnit::Millisecond, None)),
            "timestamp_millis" => Ok(DataType::Timestamp(
                TimeUnit::Millisecond,
                Some("UTC".into()),
            )),
            "timestamp_ntz" => Ok(DataType::Timestamp(TimeUnit::Microsecond, None)),
            "timestamp" => Ok(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some("UTC".into()),
            )),
            "timestamp_nanos_ntz" => Ok(DataType::Timestamp(TimeUnit::Nanosecond, None)),
            "timestamp_nanos" => Ok(DataType::Timestamp(
                TimeUnit::Nanosecond,
                Some("UTC".into()),
            )),
            other if other.starts_with("decimal(") && other.ends_with(')') => {
                let inner = &other[8..other.len() - 1];
                let (p, s) = inner.split_once(',').ok_or_else(|| {
                    SaciError::generic(format!("table schema: invalid decimal type '{other}'"))
                })?;
                let p = p.trim().parse::<u8>().map_err(|_| {
                    SaciError::generic(format!("table schema: invalid decimal precision '{p}'"))
                })?;
                let s = s.trim().parse::<i8>().map_err(|_| {
                    SaciError::generic(format!("table schema: invalid decimal scale '{s}'"))
                })?;
                Ok(DataType::Decimal128(p, s))
            }
            other => Err(SaciError::generic(format!(
                "table schema: unsupported type '{other}'"
            ))),
        };
    }
    if let Some(obj) = v.as_object() {
        let kind = obj.get("type").and_then(Json::as_str);
        if kind == Some("array") {
            let elem = obj
                .get("elementType")
                .ok_or_else(|| SaciError::generic("table schema: array missing elementType"))?;
            let contains_null = obj
                .get("containsNull")
                .and_then(Json::as_bool)
                .unwrap_or(true);
            return Ok(DataType::List(Arc::new(Field::new(
                "item",
                delta_json_to_datatype(elem)?,
                contains_null,
            ))));
        }
        if kind == Some("struct") {
            let fields = obj
                .get("fields")
                .and_then(Json::as_array)
                .ok_or_else(|| SaciError::generic("table schema: struct missing 'fields' array"))?;
            return Ok(DataType::Struct(fields_from_json(fields)?.into()));
        }
    }
    Err(SaciError::generic(format!(
        "table schema: invalid type descriptor {v}"
    )))
}

fn fields_to_json(fields: &arrow_schema::Fields) -> Result<Vec<Json>, SaciError> {
    fields
        .iter()
        .map(|f| {
            Ok(serde_json::json!({
                "name": f.name(),
                "type": datatype_to_delta_json(f.data_type())?,
                "nullable": f.is_nullable(),
                "metadata": {}
            }))
        })
        .collect()
}

fn fields_from_json(fields: &[Json]) -> Result<Vec<Field>, SaciError> {
    let mut arrow_fields = Vec::with_capacity(fields.len());
    for f in fields {
        let name = f
            .get("name")
            .and_then(Json::as_str)
            .ok_or_else(|| SaciError::generic("table schema field missing 'name'"))?;
        let ty = f
            .get("type")
            .ok_or_else(|| SaciError::generic("table schema field missing 'type'"))?;
        let nullable = f.get("nullable").and_then(Json::as_bool).unwrap_or(true);
        arrow_fields.push(Field::new(name, delta_json_to_datatype(ty)?, nullable));
    }
    Ok(arrow_fields)
}

fn schema_to_json_string(schema: &Schema) -> Result<String, SaciError> {
    let doc = serde_json::json!({
        "type": "struct",
        "fields": fields_to_json(schema.fields())?,
    });
    serde_json::to_string(&doc)
        .map_err(|e| SaciError::generic(format!("table schema serialize: {e}")))
}

fn schema_from_json_string(raw: &str) -> Result<Arc<Schema>, SaciError> {
    let doc: Json = serde_json::from_str(raw)
        .map_err(|e| SaciError::generic(format!("table schema parse: {e}")))?;
    let fields = doc
        .get("fields")
        .and_then(Json::as_array)
        .ok_or_else(|| SaciError::generic("table schema missing 'fields' array"))?;
    Ok(Arc::new(Schema::new(fields_from_json(fields)?)))
}

// ── Delta Lake Log Replay & Commit ────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeltaAdd {
    path: String,
    partition_values: BTreeMap<String, Option<String>>,
    size: u64,
    modification_time: i64,
    data_change: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stats: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeltaStats {
    num_records: usize,
    min_values: BTreeMap<String, Json>,
    max_values: BTreeMap<String, Json>,
    null_count: BTreeMap<String, usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeltaRemove {
    path: String,
    deletion_timestamp: i64,
    data_change: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeltaMetadata {
    id: String,
    format: DeltaFormat,
    schema_string: String,
    partition_columns: Vec<String>,
    created_time: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DeltaFormat {
    provider: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeltaProtocol {
    min_reader_version: u32,
    min_writer_version: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeltaCommitInfo {
    timestamp: i64,
    operation: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum DeltaAction {
    Protocol(DeltaProtocol),
    MetaData(DeltaMetadata),
    Add(DeltaAdd),
    Remove(DeltaRemove),
    CommitInfo(DeltaCommitInfo),
}

fn delta_log_path(version: u64) -> String {
    format!("_delta_log/{version:020}.json")
}

fn parse_delta_version(rel_path: &str) -> Option<u64> {
    let fname = rel_path.rsplit('/').next()?;
    let stem = fname.strip_suffix(".json")?;
    if stem.len() == 20 && stem.chars().all(|c| c.is_ascii_digit()) {
        stem.parse::<u64>().ok()
    } else {
        None
    }
}

async fn load_delta_snapshot(
    storage: &dyn TableStorage,
    target_version: Option<u64>,
    timestamp_as_of: Option<i64>,
) -> Result<TableSnapshot, SaciError> {
    let entries = storage.list_prefix("_delta_log").await?;
    let mut versions: Vec<(u64, String)> = entries
        .into_iter()
        .filter_map(|p| parse_delta_version(&p).map(|v| (v, p)))
        .collect();
    versions.sort_by_key(|(v, _)| *v);

    if versions.is_empty() {
        if target_version.is_some() || timestamp_as_of.is_some() {
            return Err(SaciError::configuration(
                "delta: table has no committed versions",
            ));
        }
        return Ok(TableSnapshot {
            version: None,
            schema: None,
            partition_columns: Vec::new(),
            files: Vec::new(),
            table_id: None,
        });
    }

    let mut current_version = None;
    let mut schema: Option<Arc<Schema>> = None;
    let mut partition_columns = Vec::new();
    let mut table_id = None;
    let mut active: BTreeMap<String, DataFileEntry> = BTreeMap::new();

    for (ver, path) in versions {
        if let Some(max_v) = target_version
            && ver > max_v
        {
            break;
        }
        let Some(raw) = storage.get_bytes(&path).await? else {
            continue;
        };
        let text = String::from_utf8(raw)
            .map_err(|e| SaciError::generic(format!("delta log {path} utf8: {e}")))?;

        let mut actions = Vec::new();
        let mut commit_ts: Option<i64> = None;
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            let action: DeltaAction = serde_json::from_str(line)
                .map_err(|e| SaciError::generic(format!("delta log {path} parse: {e}")))?;
            if let DeltaAction::CommitInfo(info) = &action {
                commit_ts = Some(info.timestamp);
            }
            actions.push(action);
        }

        if let Some(ts_limit) = timestamp_as_of
            && let Some(ts) = commit_ts
            && ts > ts_limit
        {
            break;
        }

        current_version = Some(ver);
        for action in actions {
            match action {
                DeltaAction::Protocol(_) | DeltaAction::CommitInfo(_) => {}
                DeltaAction::MetaData(meta) => {
                    table_id = Some(meta.id);
                    partition_columns = meta.partition_columns;
                    schema = Some(schema_from_json_string(&meta.schema_string)?);
                }
                DeltaAction::Add(add) => {
                    let stats = add
                        .stats
                        .as_deref()
                        .and_then(|s| serde_json::from_str::<DeltaStats>(s).ok());
                    let entry = DataFileEntry {
                        path: add.path.clone(),
                        size: add.size,
                        num_records: stats.as_ref().map_or(0, |s| s.num_records),
                        partition_values: add.partition_values,
                        min_values: stats
                            .as_ref()
                            .map_or_else(BTreeMap::new, |s| s.min_values.clone()),
                        max_values: stats
                            .as_ref()
                            .map_or_else(BTreeMap::new, |s| s.max_values.clone()),
                        null_counts: stats
                            .as_ref()
                            .map_or_else(BTreeMap::new, |s| s.null_count.clone()),
                        modification_time: add.modification_time,
                    };
                    active.insert(add.path, entry);
                }
                DeltaAction::Remove(rem) => {
                    active.remove(&rem.path);
                }
            }
        }
    }

    if let Some(wanted) = target_version
        && current_version != Some(wanted)
    {
        return Err(SaciError::configuration(format!(
            "delta: requested version {wanted} does not exist"
        )));
    }
    if timestamp_as_of.is_some() && current_version.is_none() {
        return Err(SaciError::configuration(
            "delta: no snapshot exists at or before timestamp_as_of",
        ));
    }

    Ok(TableSnapshot {
        version: current_version,
        schema,
        partition_columns,
        files: active.into_values().collect(),
        table_id,
    })
}

struct DeltaCommit<'a> {
    next_version: u64,
    snapshot: &'a TableSnapshot,
    schema: &'a Schema,
    partition_columns: &'a [String],
    added: &'a [DataFileEntry],
    removed: &'a [DataFileEntry],
    operation: &'a str,
    data_change: bool,
}

async fn write_delta_commit(
    storage: &dyn TableStorage,
    commit: DeltaCommit<'_>,
) -> Result<bool, SaciError> {
    let DeltaCommit {
        next_version,
        snapshot,
        schema,
        partition_columns,
        added,
        removed,
        operation,
        data_change,
    } = commit;
    let now_ms = Utc::now().timestamp_millis();
    let mut lines = Vec::new();

    if next_version == 0 {
        let p = DeltaAction::Protocol(DeltaProtocol {
            min_reader_version: 1,
            min_writer_version: 2,
        });
        lines.push(
            serde_json::to_string(&p)
                .map_err(|e| SaciError::generic(format!("delta serialize protocol: {e}")))?,
        );
    }

    let need_metadata = next_version == 0
        || snapshot
            .schema
            .as_ref()
            .is_none_or(|s| s.fields() != schema.fields())
        || snapshot.partition_columns != partition_columns;
    if need_metadata {
        let meta = DeltaAction::MetaData(DeltaMetadata {
            id: snapshot
                .table_id
                .clone()
                .unwrap_or_else(|| format!("saci-delta-{now_ms}")),
            format: DeltaFormat {
                provider: "parquet".to_string(),
            },
            schema_string: schema_to_json_string(schema)?,
            partition_columns: partition_columns.to_vec(),
            created_time: now_ms,
        });
        lines.push(
            serde_json::to_string(&meta)
                .map_err(|e| SaciError::generic(format!("delta serialize metadata: {e}")))?,
        );
    }

    for rem in removed {
        let r = DeltaAction::Remove(DeltaRemove {
            path: rem.path.clone(),
            deletion_timestamp: now_ms,
            data_change,
        });
        lines.push(
            serde_json::to_string(&r)
                .map_err(|e| SaciError::generic(format!("delta serialize remove: {e}")))?,
        );
    }

    for add in added {
        let stats_json = serde_json::to_string(&DeltaStats {
            num_records: add.num_records,
            min_values: add.min_values.clone(),
            max_values: add.max_values.clone(),
            null_count: add.null_counts.clone(),
        })
        .map_err(|e| SaciError::generic(format!("delta serialize stats: {e}")))?;
        let a = DeltaAction::Add(DeltaAdd {
            path: add.path.clone(),
            partition_values: add.partition_values.clone(),
            size: add.size,
            modification_time: add.modification_time,
            data_change,
            stats: Some(stats_json),
        });
        lines.push(
            serde_json::to_string(&a)
                .map_err(|e| SaciError::generic(format!("delta serialize add: {e}")))?,
        );
    }

    let info = DeltaAction::CommitInfo(DeltaCommitInfo {
        timestamp: now_ms,
        operation: operation.to_string(),
    });
    lines.push(
        serde_json::to_string(&info)
            .map_err(|e| SaciError::generic(format!("delta serialize commitInfo: {e}")))?,
    );

    let payload = format!("{}\n", lines.join("\n"));
    let created = storage
        .put_if_not_exists(&delta_log_path(next_version), payload.into_bytes())
        .await?;
    if created {
        let ckpt = serde_json::json!({
            "version": next_version,
            "size": added.len() + removed.len(),
        });
        let _ = storage
            .put_bytes(
                "_delta_log/_last_checkpoint",
                serde_json::to_vec(&ckpt).unwrap_or_default(),
            )
            .await;
    }
    Ok(created)
}

// ── Apache Iceberg v2 Metadata & Manifests ───────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct IcebergMetadata {
    format_version: u32,
    table_uuid: String,
    last_updated_ms: i64,
    current_schema_id: u32,
    schema_string: String,
    partition_columns: Vec<String>,
    current_snapshot_id: u64,
    snapshots: Vec<IcebergSnapshotEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct IcebergSnapshotEntry {
    snapshot_id: u64,
    timestamp_ms: i64,
    operation: String,
    manifest_list: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IcebergManifest {
    snapshot_id: u64,
    files: Vec<DataFileEntry>,
}

static TABLE_NONCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn next_table_nonce() -> u64 {
    TABLE_NONCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

fn iceberg_metadata_path(version: u64) -> String {
    format!("metadata/v{version}.metadata.json")
}

fn iceberg_manifest_path(version: u64, now_ms: i64) -> String {
    let nonce = next_table_nonce();
    format!("metadata/snap-{version}-{now_ms}-{nonce:08x}.manifest.json")
}

fn parse_iceberg_version(rel_path: &str) -> Option<u64> {
    let fname = rel_path.rsplit('/').next()?;
    let inner = fname.strip_prefix('v')?.strip_suffix(".metadata.json")?;
    inner.parse::<u64>().ok()
}

async fn load_iceberg_snapshot(
    storage: &dyn TableStorage,
    target_version: Option<u64>,
    timestamp_as_of: Option<i64>,
) -> Result<TableSnapshot, SaciError> {
    let entries = storage.list_prefix("metadata").await?;
    let mut versions: Vec<(u64, String)> = entries
        .into_iter()
        .filter_map(|p| parse_iceberg_version(&p).map(|v| (v, p)))
        .collect();
    versions.sort_by_key(|(v, _)| *v);

    if versions.is_empty() {
        if target_version.is_some() || timestamp_as_of.is_some() {
            return Err(SaciError::configuration(
                "iceberg: table has no committed metadata versions",
            ));
        }
        return Ok(TableSnapshot {
            version: None,
            schema: None,
            partition_columns: Vec::new(),
            files: Vec::new(),
            table_id: None,
        });
    }

    let (_, latest_path) = versions.last().expect("non-empty");
    let latest_bytes = storage
        .get_bytes(latest_path)
        .await?
        .ok_or_else(|| SaciError::generic(format!("iceberg: missing {latest_path}")))?;
    let latest_meta: IcebergMetadata = serde_json::from_slice(&latest_bytes)
        .map_err(|e| SaciError::generic(format!("iceberg metadata parse: {e}")))?;

    let chosen_version = if let Some(wanted) = target_version {
        if !versions.iter().any(|(v, _)| *v == wanted) {
            return Err(SaciError::configuration(format!(
                "iceberg: requested version {wanted} does not exist"
            )));
        }
        wanted
    } else if let Some(ts_limit) = timestamp_as_of {
        let snap = latest_meta
            .snapshots
            .iter()
            .rev()
            .find(|s| s.timestamp_ms <= ts_limit)
            .ok_or_else(|| {
                SaciError::configuration("iceberg: no snapshot exists at or before timestamp_as_of")
            })?;
        snap.snapshot_id
    } else {
        latest_meta.current_snapshot_id
    };

    let chosen_path = iceberg_metadata_path(chosen_version);
    let chosen_bytes = storage
        .get_bytes(&chosen_path)
        .await?
        .ok_or_else(|| SaciError::generic(format!("iceberg: missing {chosen_path}")))?;
    let chosen_meta: IcebergMetadata = serde_json::from_slice(&chosen_bytes)
        .map_err(|e| SaciError::generic(format!("iceberg metadata parse: {e}")))?;

    let snap_entry = chosen_meta
        .snapshots
        .iter()
        .find(|s| s.snapshot_id == chosen_meta.current_snapshot_id)
        .ok_or_else(|| SaciError::generic("iceberg: current_snapshot_id not in snapshots"))?;
    let manifest_bytes = storage
        .get_bytes(&snap_entry.manifest_list)
        .await?
        .ok_or_else(|| {
            SaciError::generic(format!(
                "iceberg: missing manifest {}",
                snap_entry.manifest_list
            ))
        })?;
    let manifest: IcebergManifest = serde_json::from_slice(&manifest_bytes)
        .map_err(|e| SaciError::generic(format!("iceberg manifest parse: {e}")))?;

    Ok(TableSnapshot {
        version: Some(chosen_version),
        schema: Some(schema_from_json_string(&chosen_meta.schema_string)?),
        partition_columns: chosen_meta.partition_columns,
        files: manifest.files,
        table_id: Some(chosen_meta.table_uuid),
    })
}

async fn write_iceberg_commit(
    storage: &dyn TableStorage,
    next_version: u64,
    snapshot: &TableSnapshot,
    schema: &Schema,
    partition_columns: &[String],
    next_files: &[DataFileEntry],
    operation: &str,
) -> Result<bool, SaciError> {
    let now_ms = Utc::now().timestamp_millis();
    let manifest_rel = iceberg_manifest_path(next_version, now_ms);
    let manifest = IcebergManifest {
        snapshot_id: next_version,
        files: next_files.to_vec(),
    };
    let manifest_bytes = serde_json::to_vec_pretty(&manifest)
        .map_err(|e| SaciError::generic(format!("iceberg manifest serialize: {e}")))?;
    storage.put_bytes(&manifest_rel, manifest_bytes).await?;

    let mut snapshots = if let Some(prev_ver) = snapshot.version {
        let prev_bytes = storage
            .get_bytes(&iceberg_metadata_path(prev_ver))
            .await?
            .ok_or_else(|| SaciError::generic("iceberg: previous metadata vanished"))?;
        let prev_meta: IcebergMetadata = serde_json::from_slice(&prev_bytes)
            .map_err(|e| SaciError::generic(format!("iceberg metadata parse: {e}")))?;
        prev_meta.snapshots
    } else {
        Vec::new()
    };

    snapshots.push(IcebergSnapshotEntry {
        snapshot_id: next_version,
        timestamp_ms: now_ms,
        operation: operation.to_string(),
        manifest_list: manifest_rel,
    });

    let meta = IcebergMetadata {
        format_version: 2,
        table_uuid: snapshot
            .table_id
            .clone()
            .unwrap_or_else(|| format!("saci-iceberg-{now_ms}")),
        last_updated_ms: now_ms,
        current_schema_id: 0,
        schema_string: schema_to_json_string(schema)?,
        partition_columns: partition_columns.to_vec(),
        current_snapshot_id: next_version,
        snapshots,
    };
    let meta_bytes = serde_json::to_vec_pretty(&meta)
        .map_err(|e| SaciError::generic(format!("iceberg metadata serialize: {e}")))?;
    let created = storage
        .put_if_not_exists(&iceberg_metadata_path(next_version), meta_bytes)
        .await?;
    if created {
        let _ = storage
            .put_bytes(
                "metadata/version-hint.text",
                next_version.to_string().into_bytes(),
            )
            .await;
    }
    Ok(created)
}

// ── Public Snapshot / Write / Merge / Compact Operations ──────────────────────

/// Load a Delta Lake or Apache Iceberg snapshot (latest or time-travel).
pub async fn load_snapshot(
    storage: &dyn TableStorage,
    kind: TableFormatKind,
    version: Option<u64>,
    timestamp_as_of: Option<i64>,
) -> Result<TableSnapshot, SaciError> {
    if version.is_some() && timestamp_as_of.is_some() {
        return Err(SaciError::configuration(
            "table_format: 'version' and 'timestamp_as_of' are mutually exclusive",
        ));
    }
    match kind {
        TableFormatKind::Delta => load_delta_snapshot(storage, version, timestamp_as_of).await,
        TableFormatKind::Iceberg => load_iceberg_snapshot(storage, version, timestamp_as_of).await,
    }
}

/// Encode `batches` using `codec` and `compression` into raw bytes.
pub fn encode_table_file(
    codec: &Arc<dyn Codec>,
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    compression: FileCompression,
    path_hint: &str,
) -> Result<Vec<u8>, SaciError> {
    let buffer = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
    struct SharedBuf(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer =
        codec.open_writer(Box::new(SharedBuf(Arc::clone(&buffer))), Arc::clone(schema))?;
    for batch in batches {
        writer.write_batch(batch)?;
    }
    writer.finish()?;
    let raw = std::mem::take(&mut *buffer.lock().unwrap());
    compress_bytes(&raw, compression, Some(path_hint))
}

/// Decode a data file from `storage` using `codec`, decompressing and injecting
/// Hive/table partition columns if needed.
pub async fn decode_table_file(
    storage: &dyn TableStorage,
    file: &DataFileEntry,
    codec: &Arc<dyn Codec>,
    compression: FileCompression,
    declared: Option<&Arc<Schema>>,
    schema_evolution: bool,
) -> Result<Vec<RecordBatch>, SaciError> {
    let bytes = storage
        .get_bytes(&file.path)
        .await?
        .ok_or_else(|| SaciError::generic(format!("table data file missing: {}", file.path)))?;
    let codec = Arc::clone(codec);
    let file_path = file.path.clone();
    let part_pairs: Vec<(String, Option<String>)> = file
        .partition_values
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let declared_clone = declared.cloned();

    tokio::task::spawn_blocking(move || {
        let mut tmp = tempfile::tempfile()
            .map_err(|e| SaciError::generic(format!("table decode temp: {e}")))?;
        tmp.write_all(&bytes)
            .map_err(|e| SaciError::generic(format!("table decode write: {e}")))?;
        let decompressed = decompress_file(tmp, compression, Some(&file_path))?;
        let raw_batches = if codec.format() == "csv" {
            let reader_file = decompressed;
            let sub_target = declared_clone
                .as_ref()
                .map(|s| reader_schema_for_partitioned_file(s, &part_pairs));
            let can_fallback = matches!(
                (&declared_clone, &sub_target),
                (Some(full), Some(sub)) if sub.fields().len() != full.fields().len()
            );
            let backup = if can_fallback {
                reader_file.try_clone().ok()
            } else {
                None
            };
            let read_csv = |f: std::fs::File,
                            target: Option<Arc<Schema>>|
             -> Result<Vec<RecordBatch>, SaciError> {
                let mut r = codec.open_reader(f.into(), target)?;
                let mut batches = Vec::new();
                while let Some(b) = r.next_batch()? {
                    batches.push(b);
                }
                Ok(batches)
            };
            match read_csv(reader_file, sub_target) {
                Ok(batches) => batches,
                Err(first_err) => {
                    if let (Some(mut b_file), Some(full)) = (backup, &declared_clone) {
                        use std::io::Seek as _;
                        if b_file.seek(std::io::SeekFrom::Start(0)).is_ok()
                            && let Ok(batches) = read_csv(b_file, Some(Arc::clone(full)))
                        {
                            batches
                        } else {
                            return Err(first_err);
                        }
                    } else {
                        return Err(first_err);
                    }
                }
            }
        } else {
            let reader_target = if schema_evolution || !part_pairs.is_empty() {
                None
            } else {
                declared_clone.clone()
            };
            let mut reader = codec.open_reader(decompressed.into(), reader_target)?;
            let mut batches = Vec::new();
            while let Some(b) = reader.next_batch()? {
                batches.push(b);
            }
            batches
        };

        let mut out = Vec::new();
        for batch in raw_batches {
            let augmented =
                augment_batch_with_partitions(batch, declared_clone.as_ref(), &part_pairs)?;
            let final_batch = match (&declared_clone, schema_evolution) {
                (Some(target), true) => {
                    evolve_batch(&augmented, target, EvolutionPolicy::compatible())?
                }
                _ => augmented,
            };
            if final_batch.num_rows() > 0 {
                out.push(final_batch);
            }
        }
        Ok(out)
    })
    .await
    .map_err(|e| SaciError::generic(format!("table decode spawn_blocking: {e}")))?
}

fn validate_or_evolve_schema(
    existing: Option<&Arc<Schema>>,
    incoming: &Arc<Schema>,
    allow_evolution: bool,
) -> Result<Arc<Schema>, SaciError> {
    let Some(existing) = existing else {
        return Ok(Arc::clone(incoming));
    };
    if existing.fields() == incoming.fields() {
        return Ok(Arc::clone(existing));
    }
    if !allow_evolution {
        return Err(SaciError::configuration(format!(
            "table_format: incoming schema {:?} does not match committed table schema {:?} (set schema_evolution=#true to evolve)",
            incoming.fields(),
            existing.fields()
        )));
    }
    check_schema_compatibility(
        existing.as_ref(),
        incoming.as_ref(),
        EvolutionPolicy::compatible(),
    )?;
    // Merge: keep incoming fields plus any historical nullable fields not in incoming
    let mut fields: Vec<Field> = incoming
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    for old_f in existing.fields() {
        if incoming.field_with_name(old_f.name()).is_err() {
            let mut nullable_old = old_f.as_ref().clone();
            nullable_old = nullable_old.with_nullable(true);
            fields.push(nullable_old);
        }
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// Merge existing and incoming batches keyed by `merge_keys`.
/// Rows in `incoming` with a string column `__op` equal to `"D"` or `"d"` delete matching keys.
pub fn merge_batches(
    existing: &[RecordBatch],
    incoming: &[RecordBatch],
    schema: &Arc<Schema>,
    merge_keys: &[String],
) -> Result<RecordBatch, SaciError> {
    if merge_keys.is_empty() {
        return Err(SaciError::configuration(
            "table_format: write_mode=\"merge\" requires non-empty 'merge_keys'",
        ));
    }
    let existing_aligned: Vec<RecordBatch> = existing
        .iter()
        .map(|b| evolve_batch(b, schema, EvolutionPolicy::compatible()))
        .collect::<Result<Vec<_>, _>>()?;
    let incoming_aligned: Vec<RecordBatch> = incoming
        .iter()
        .map(|b| evolve_batch(b, schema, EvolutionPolicy::compatible()))
        .collect::<Result<Vec<_>, _>>()?;

    let existing_all = if existing_aligned.is_empty() {
        RecordBatch::new_empty(Arc::clone(schema))
    } else {
        concat_batches(schema, &existing_aligned)
            .map_err(|e| SaciError::generic(format!("merge concat existing: {e}")))?
    };
    let incoming_all = if incoming_aligned.is_empty() {
        RecordBatch::new_empty(Arc::clone(schema))
    } else {
        concat_batches(schema, &incoming_aligned)
            .map_err(|e| SaciError::generic(format!("merge concat incoming: {e}")))?
    };

    let fmt_opts = FormatOptions::default();
    let extract_keys = |batch: &RecordBatch| -> Result<Vec<String>, SaciError> {
        let mut fmts = Vec::with_capacity(merge_keys.len());
        for k in merge_keys {
            let idx = batch.schema().index_of(k).map_err(|_| {
                SaciError::configuration(format!("merge_keys column '{k}' missing from schema"))
            })?;
            let fmt = ArrayFormatter::try_new(batch.column(idx).as_ref(), &fmt_opts)
                .map_err(|e| SaciError::generic(format!("merge key format '{k}': {e}")))?;
            fmts.push((batch.column(idx), fmt));
        }
        let mut keys = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            use std::fmt::Write as _;
            let mut key = String::new();
            for (col, fmt) in &fmts {
                if col.is_null(row) {
                    key.push_str("N;");
                } else {
                    let val = fmt.value(row).to_string();
                    let _ = write!(key, "V{}:{val};", val.len());
                }
            }
            keys.push(key);
        }
        Ok(keys)
    };

    let incoming_keys = extract_keys(&incoming_all)?;
    let mut incoming_deletes = Vec::with_capacity(incoming_all.num_rows());
    for batch in incoming {
        if let Some(op_col) = batch.column_by_name("__op") {
            let is_delete_row = |row: usize| -> bool {
                if let Some(op_arr) = op_col.as_any().downcast_ref::<arrow_array::StringArray>() {
                    !op_arr.is_null(row)
                        && matches!(
                            op_arr.value(row).to_ascii_uppercase().as_str(),
                            "D" | "DELETE"
                        )
                } else if let Some(op_arr) = op_col
                    .as_any()
                    .downcast_ref::<arrow_array::LargeStringArray>()
                {
                    !op_arr.is_null(row)
                        && matches!(
                            op_arr.value(row).to_ascii_uppercase().as_str(),
                            "D" | "DELETE"
                        )
                } else {
                    false
                }
            };
            for row in 0..batch.num_rows() {
                incoming_deletes.push(is_delete_row(row));
            }
        } else {
            incoming_deletes.resize(incoming_deletes.len() + batch.num_rows(), false);
        }
    }

    // Build final incoming rows (last occurrence wins per key; __op == "D" deletes)
    let mut incoming_last: HashMap<String, (usize, bool)> = HashMap::new();
    for (row, key) in incoming_keys.iter().enumerate() {
        let is_delete = incoming_deletes.get(row).copied().unwrap_or(false);
        incoming_last.insert(key.clone(), (row, is_delete));
    }

    let touched_keys: HashSet<String> = incoming_last.keys().cloned().collect();
    let existing_keys = extract_keys(&existing_all)?;
    let mut keep_existing_indices: Vec<u32> = Vec::new();
    for (row, key) in existing_keys.iter().enumerate() {
        if !touched_keys.contains(key) {
            keep_existing_indices.push(row as u32);
        }
    }
    let kept_existing = if keep_existing_indices.is_empty() {
        RecordBatch::new_empty(Arc::clone(schema))
    } else {
        let idx = arrow_array::UInt32Array::from(keep_existing_indices);
        take_record_batch(&existing_all, &idx)
            .map_err(|e| SaciError::generic(format!("merge take existing: {e}")))?
    };

    let mut keep_incoming_indices: Vec<u32> = incoming_last
        .values()
        .filter(|(_, is_del)| !*is_del)
        .map(|(row, _)| *row as u32)
        .collect();
    keep_incoming_indices.sort_unstable();
    let kept_incoming = if keep_incoming_indices.is_empty() {
        RecordBatch::new_empty(Arc::clone(schema))
    } else {
        let idx = arrow_array::UInt32Array::from(keep_incoming_indices);
        take_record_batch(&incoming_all, &idx)
            .map_err(|e| SaciError::generic(format!("merge take incoming: {e}")))?
    };

    concat_batches(schema, &[kept_existing, kept_incoming])
        .map_err(|e| SaciError::generic(format!("merge concat result: {e}")))
}

/// Commit a staged set of written files/batches to a Delta Lake or Apache Iceberg table
/// with optimistic concurrency control, optional `MERGE INTO`, and optional compaction.
#[allow(clippy::too_many_arguments)]
pub async fn commit_table_write(
    storage: &dyn TableStorage,
    cfg: &TableFormatSinkConfig,
    codec: &Arc<dyn Codec>,
    compression: FileCompression,
    incoming_schema: &Arc<Schema>,
    partition_columns: &[String],
    staged: Vec<StagedTableFile>,
    suffix: &str,
) -> Result<u64, SaciError> {
    cfg.validate("table_format")?;

    let strip_partitions = !partition_columns.is_empty()
        && staged.first().and_then(|s| s.3.first()).is_some_and(|b| {
            let s = b.schema();
            partition_columns.iter().any(|c| s.index_of(c).is_err())
        });

    let mut added_entries: Vec<DataFileEntry> = staged
        .iter()
        .map(|(path, size, parts, batches)| {
            compute_file_stats(batches, path.clone(), *size, parts.clone())
        })
        .collect();

    let mut committed_version = 0u64;
    let retries = cfg.max_commit_retries.max(1);

    for attempt in 0..retries {
        let snapshot = load_snapshot(storage, cfg.kind, None, None).await?;
        let effective_schema = validate_or_evolve_schema(
            snapshot.schema.as_ref(),
            incoming_schema,
            cfg.schema_evolution,
        )?;
        let next_ver = snapshot.version.map_or(0, |v| v + 1);

        let (removed, final_added, next_active, op_name) = match cfg.write_mode {
            TableWriteMode::Append => {
                let mut next_active = snapshot.files.clone();
                next_active.extend(added_entries.clone());
                (Vec::new(), added_entries.clone(), next_active, "WRITE")
            }
            TableWriteMode::Overwrite => {
                let written_parts: HashSet<BTreeMap<String, Option<String>>> = added_entries
                    .iter()
                    .map(|e| e.partition_values.clone())
                    .collect();
                let mut removed = Vec::new();
                let mut surviving = Vec::new();
                for f in &snapshot.files {
                    if partition_columns.is_empty() || written_parts.contains(&f.partition_values) {
                        removed.push(f.clone());
                    } else {
                        surviving.push(f.clone());
                    }
                }
                surviving.extend(added_entries.clone());
                (removed, added_entries.clone(), surviving, "OVERWRITE")
            }
            TableWriteMode::Merge => {
                // Group incoming batches by partition_values
                let mut by_part: BTreeMap<BTreeMap<String, Option<String>>, Vec<RecordBatch>> =
                    BTreeMap::new();
                for (_, _, parts, batches) in &staged {
                    by_part
                        .entry(parts.clone())
                        .or_default()
                        .extend(batches.clone());
                }
                let mut removed = Vec::new();
                let mut new_files = Vec::new();
                let mut surviving = Vec::new();
                for f in &snapshot.files {
                    if by_part.contains_key(&f.partition_values) {
                        removed.push(f.clone());
                    } else {
                        surviving.push(f.clone());
                    }
                }
                for (seq_idx, (parts, inc_batches)) in by_part.into_iter().enumerate() {
                    let part_pairs: Vec<(String, Option<String>)> =
                        parts.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                    let inc_augmented: Vec<RecordBatch> = if part_pairs.is_empty() {
                        inc_batches
                    } else {
                        inc_batches
                            .into_iter()
                            .map(|b| {
                                augment_batch_with_partitions(
                                    b,
                                    Some(&effective_schema),
                                    &part_pairs,
                                )
                            })
                            .collect::<Result<Vec<_>, _>>()?
                    };
                    let mut existing_batches = Vec::new();
                    for rem in removed.iter().filter(|r| r.partition_values == parts) {
                        let decoded = decode_table_file(
                            storage,
                            rem,
                            codec,
                            compression,
                            Some(&effective_schema),
                            true,
                        )
                        .await?;
                        existing_batches.extend(decoded);
                    }
                    let merged = merge_batches(
                        &existing_batches,
                        &inc_augmented,
                        &effective_schema,
                        &cfg.merge_keys,
                    )?;
                    if merged.num_rows() > 0 {
                        let write_batch = if strip_partitions {
                            strip_partition_columns(&merged, partition_columns)?
                        } else {
                            merged
                        };
                        let write_schema = write_batch.schema();
                        let part_dir = partition_dir_from_map(partition_columns, &parts);
                        let fname = format!(
                            "merge-{}-{next_ver:06}-{seq_idx:04}-{:08x}{suffix}",
                            Utc::now().format("%Y%m%dT%H%M%S%.3fZ"),
                            next_table_nonce()
                        );
                        let rel = if part_dir.is_empty() {
                            fname
                        } else {
                            format!("{part_dir}/{fname}")
                        };
                        let bytes = encode_table_file(
                            codec,
                            &write_schema,
                            std::slice::from_ref(&write_batch),
                            compression,
                            &rel,
                        )?;
                        let size = bytes.len() as u64;
                        storage.put_bytes(&rel, bytes).await?;
                        let entry = compute_file_stats(&[write_batch], rel, size, parts);
                        new_files.push(entry.clone());
                        surviving.push(entry);
                    }
                }
                added_entries = new_files.clone();
                (removed, new_files, surviving, "MERGE")
            }
        };

        let created = match cfg.kind {
            TableFormatKind::Delta => {
                write_delta_commit(
                    storage,
                    DeltaCommit {
                        next_version: next_ver,
                        snapshot: &snapshot,
                        schema: &effective_schema,
                        partition_columns,
                        added: &final_added,
                        removed: &removed,
                        operation: op_name,
                        data_change: true,
                    },
                )
                .await?
            }
            TableFormatKind::Iceberg => {
                write_iceberg_commit(
                    storage,
                    next_ver,
                    &snapshot,
                    &effective_schema,
                    partition_columns,
                    &next_active,
                    op_name,
                )
                .await?
            }
        };
        if created {
            committed_version = next_ver;
            break;
        }
        if attempt + 1 == retries {
            return Err(SaciError::generic(format!(
                "table_format: optimistic commit failed after {retries} concurrent retries"
            )));
        }
    }

    if let Some(min_files) = cfg.compact_min_files
        && min_files >= 2
        && let Some(compacted_ver) = maybe_compact_table(
            storage,
            cfg,
            codec,
            compression,
            partition_columns,
            strip_partitions,
            min_files,
            suffix,
        )
        .await?
    {
        committed_version = compacted_ver;
    }

    Ok(committed_version)
}

type PartitionCompactionGroup = (BTreeMap<String, Option<String>>, Vec<DataFileEntry>);

#[allow(clippy::too_many_arguments)]
async fn maybe_compact_table(
    storage: &dyn TableStorage,
    cfg: &TableFormatSinkConfig,
    codec: &Arc<dyn Codec>,
    compression: FileCompression,
    partition_columns: &[String],
    strip_partitions: bool,
    min_files: usize,
    suffix: &str,
) -> Result<Option<u64>, SaciError> {
    let snapshot = load_snapshot(storage, cfg.kind, None, None).await?;
    let Some(schema) = snapshot.schema.as_ref() else {
        return Ok(None);
    };
    let mut by_part: BTreeMap<BTreeMap<String, Option<String>>, Vec<DataFileEntry>> =
        BTreeMap::new();
    for f in &snapshot.files {
        by_part
            .entry(f.partition_values.clone())
            .or_default()
            .push(f.clone());
    }
    let targets: Vec<PartitionCompactionGroup> = by_part
        .into_iter()
        .filter(|(_, files)| files.len() >= min_files)
        .collect();
    if targets.is_empty() {
        return Ok(None);
    }

    let next_ver = snapshot.version.map_or(0, |v| v + 1);
    let mut removed = Vec::new();
    let mut added = Vec::new();
    let mut untouched: Vec<DataFileEntry> = snapshot
        .files
        .iter()
        .filter(|f| !targets.iter().any(|(p, _)| p == &f.partition_values))
        .cloned()
        .collect();

    for (seq_idx, (parts, files)) in targets.into_iter().enumerate() {
        let mut all_batches = Vec::new();
        for f in &files {
            removed.push(f.clone());
            let decoded =
                decode_table_file(storage, f, codec, compression, Some(schema), true).await?;
            all_batches.extend(decoded);
        }
        if all_batches.is_empty() {
            continue;
        }
        let combined = concat_batches(schema, &all_batches)
            .map_err(|e| SaciError::generic(format!("table compaction concat: {e}")))?;
        let write_batch = if strip_partitions {
            strip_partition_columns(&combined, partition_columns)?
        } else {
            combined
        };
        let write_schema = write_batch.schema();
        let part_dir = partition_dir_from_map(partition_columns, &parts);
        let fname = format!(
            "compact-{}-{next_ver:06}-{seq_idx:04}-{:08x}{suffix}",
            Utc::now().format("%Y%m%dT%H%M%S%.3fZ"),
            next_table_nonce()
        );
        let rel = if part_dir.is_empty() {
            fname
        } else {
            format!("{part_dir}/{fname}")
        };
        let bytes = encode_table_file(
            codec,
            &write_schema,
            std::slice::from_ref(&write_batch),
            compression,
            &rel,
        )?;
        let size = bytes.len() as u64;
        storage.put_bytes(&rel, bytes).await?;
        let entry = compute_file_stats(&[write_batch], rel, size, parts);
        added.push(entry.clone());
        untouched.push(entry);
    }

    let created = match cfg.kind {
        TableFormatKind::Delta => {
            write_delta_commit(
                storage,
                DeltaCommit {
                    next_version: next_ver,
                    snapshot: &snapshot,
                    schema,
                    partition_columns,
                    added: &added,
                    removed: &removed,
                    operation: "OPTIMIZE",
                    data_change: false,
                },
            )
            .await?
        }
        TableFormatKind::Iceberg => {
            write_iceberg_commit(
                storage,
                next_ver,
                &snapshot,
                schema,
                partition_columns,
                &untouched,
                "replace",
            )
            .await?
        }
    };
    Ok(created.then_some(next_ver))
}

fn partition_dir_from_map(
    partition_columns: &[String],
    parts: &BTreeMap<String, Option<String>>,
) -> String {
    partition_columns
        .iter()
        .map(|col| {
            let val = parts.get(col).and_then(|v| v.as_deref());
            match val {
                Some(v) => format!("{col}={}", encode_hive_value(v)),
                None => format!("{col}=__HIVE_DEFAULT_PARTITION__"),
            }
        })
        .collect::<Vec<_>>()
        .join("/")
}

#[cfg(all(test, feature = "codec-parquet"))]
mod tests {
    use super::*;
    use crate::codec::parquet::ParquetCodec;
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field};
    use tempfile::TempDir;

    fn schema_v1() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]))
    }

    fn schema_v2() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("note", DataType::Utf8, true),
        ]))
    }

    fn batch_v1(ids: &[i64], names: &[&str]) -> RecordBatch {
        RecordBatch::try_new(
            schema_v1(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(names.to_vec())),
            ],
        )
        .expect("batch")
    }

    #[tokio::test]
    async fn delta_acid_append_merge_time_travel_and_compaction() {
        let dir = TempDir::new().expect("temp dir");
        let storage = LocalTableStorage::new(dir.path());
        let codec: Arc<dyn Codec> = Arc::new(ParquetCodec::new());

        let write_one = |name: &str, b: &RecordBatch| {
            let bytes = encode_table_file(
                &codec,
                &b.schema(),
                std::slice::from_ref(b),
                FileCompression::None,
                name,
            )
            .expect("encode");
            (name.to_string(), bytes.len() as u64, bytes, b.clone())
        };

        // Commit 0: initial append
        let (p0, s0, b0_bytes, b0) = write_one("part-0.parquet", &batch_v1(&[1, 2], &["a", "b"]));
        storage.put_bytes(&p0, b0_bytes).await.expect("put");
        let cfg = TableFormatSinkConfig {
            kind: TableFormatKind::Delta,
            write_mode: TableWriteMode::Append,
            merge_keys: Vec::new(),
            schema_evolution: true,
            compact_min_files: None,
            max_commit_retries: 5,
        };
        let v0 = commit_table_write(
            &storage,
            &cfg,
            &codec,
            FileCompression::None,
            &schema_v1(),
            &[],
            vec![(p0, s0, BTreeMap::new(), vec![b0])],
            ".parquet",
        )
        .await
        .expect("commit v0");
        assert_eq!(v0, 0);

        // Commit 1: MERGE INTO (update id=2, insert id=3)
        let b1 = batch_v1(&[2, 3], &["b2", "c"]);
        let merge_cfg = TableFormatSinkConfig {
            kind: TableFormatKind::Delta,
            write_mode: TableWriteMode::Merge,
            merge_keys: vec!["id".to_string()],
            schema_evolution: true,
            compact_min_files: None,
            max_commit_retries: 5,
        };
        let v1 = commit_table_write(
            &storage,
            &merge_cfg,
            &codec,
            FileCompression::None,
            &schema_v1(),
            &[],
            vec![("staged.parquet".to_string(), 0, BTreeMap::new(), vec![b1])],
            ".parquet",
        )
        .await
        .expect("commit v1 merge");
        assert_eq!(v1, 1);

        // Time-travel v0 still has 2 rows; v1 has 3 rows with id=2 updated
        let snap0 = load_snapshot(&storage, TableFormatKind::Delta, Some(0), None)
            .await
            .expect("snap0");
        assert_eq!(snap0.files.iter().map(|f| f.num_records).sum::<usize>(), 2);

        let snap1 = load_snapshot(&storage, TableFormatKind::Delta, None, None)
            .await
            .expect("snap1");
        assert_eq!(snap1.files.iter().map(|f| f.num_records).sum::<usize>(), 3);

        // Commit 2: schema evolution + compaction
        let b2 = RecordBatch::try_new(
            schema_v2(),
            vec![
                Arc::new(Int64Array::from(vec![4])),
                Arc::new(StringArray::from(vec!["d"])),
                Arc::new(StringArray::from(vec![Some("note-4")])),
            ],
        )
        .expect("b2");
        let (p2, s2, b2_bytes, b2) = write_one("part-2.parquet", &b2);
        storage.put_bytes(&p2, b2_bytes).await.expect("put p2");
        let compact_cfg = TableFormatSinkConfig {
            kind: TableFormatKind::Delta,
            write_mode: TableWriteMode::Append,
            merge_keys: Vec::new(),
            schema_evolution: true,
            compact_min_files: Some(2),
            max_commit_retries: 5,
        };
        let v_compact = commit_table_write(
            &storage,
            &compact_cfg,
            &codec,
            FileCompression::None,
            &schema_v2(),
            &[],
            vec![(p2, s2, BTreeMap::new(), vec![b2])],
            ".parquet",
        )
        .await
        .expect("commit v2 + compact");
        assert_eq!(v_compact, 3);

        let final_snap = load_snapshot(&storage, TableFormatKind::Delta, None, None)
            .await
            .expect("final snap");
        assert_eq!(final_snap.files.len(), 1);
        assert_eq!(final_snap.files[0].num_records, 4);
    }

    #[tokio::test]
    async fn iceberg_acid_append_overwrite_and_time_travel() {
        let dir = TempDir::new().expect("temp dir");
        let storage = LocalTableStorage::new(dir.path());
        let codec: Arc<dyn Codec> = Arc::new(ParquetCodec::new());

        let b0 = batch_v1(&[10, 20], &["x", "y"]);
        let bytes0 = encode_table_file(
            &codec,
            &schema_v1(),
            std::slice::from_ref(&b0),
            FileCompression::None,
            "d0.parquet",
        )
        .expect("encode");
        storage
            .put_bytes("d0.parquet", bytes0.clone())
            .await
            .expect("put");
        let append_cfg = TableFormatSinkConfig {
            kind: TableFormatKind::Iceberg,
            write_mode: TableWriteMode::Append,
            merge_keys: Vec::new(),
            schema_evolution: false,
            compact_min_files: None,
            max_commit_retries: 5,
        };
        let v0 = commit_table_write(
            &storage,
            &append_cfg,
            &codec,
            FileCompression::None,
            &schema_v1(),
            &[],
            vec![(
                "d0.parquet".to_string(),
                bytes0.len() as u64,
                BTreeMap::new(),
                vec![b0],
            )],
            ".parquet",
        )
        .await
        .expect("v0");
        assert_eq!(v0, 0);

        let b1 = batch_v1(&[30], &["z"]);
        let bytes1 = encode_table_file(
            &codec,
            &schema_v1(),
            std::slice::from_ref(&b1),
            FileCompression::None,
            "d1.parquet",
        )
        .expect("encode");
        storage
            .put_bytes("d1.parquet", bytes1.clone())
            .await
            .expect("put");
        let overwrite_cfg = TableFormatSinkConfig {
            kind: TableFormatKind::Iceberg,
            write_mode: TableWriteMode::Overwrite,
            merge_keys: Vec::new(),
            schema_evolution: false,
            compact_min_files: None,
            max_commit_retries: 5,
        };
        let v1 = commit_table_write(
            &storage,
            &overwrite_cfg,
            &codec,
            FileCompression::None,
            &schema_v1(),
            &[],
            vec![(
                "d1.parquet".to_string(),
                bytes1.len() as u64,
                BTreeMap::new(),
                vec![b1],
            )],
            ".parquet",
        )
        .await
        .expect("v1");
        assert_eq!(v1, 1);

        let snap0 = load_snapshot(&storage, TableFormatKind::Iceberg, Some(0), None)
            .await
            .expect("snap0");
        assert_eq!(snap0.files.iter().map(|f| f.num_records).sum::<usize>(), 2);
        let snap1 = load_snapshot(&storage, TableFormatKind::Iceberg, None, None)
            .await
            .expect("snap1");
        assert_eq!(snap1.files.iter().map(|f| f.num_records).sum::<usize>(), 1);
    }

    #[test]
    fn multi_batch_merge_handles_deletes_in_later_batches() {
        let target_schema = schema_v1();
        let inc_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("__op", DataType::Utf8, true),
        ]));
        let mk_inc = |ids: &[i64], names: &[&str], ops: &[Option<&str>]| {
            RecordBatch::try_new(
                Arc::clone(&inc_schema),
                vec![
                    Arc::new(Int64Array::from(ids.to_vec())),
                    Arc::new(StringArray::from(names.to_vec())),
                    Arc::new(StringArray::from(ops.to_vec())),
                ],
            )
            .expect("inc")
        };

        let existing = vec![batch_v1(&[1, 2, 3, 4], &["one", "two", "three", "four"])];
        let incoming = vec![
            mk_inc(&[1], &["one-updated"], &[None]),
            mk_inc(&[2], &["ignored"], &[Some("D")]),
            mk_inc(&[4, 5], &["ignored", "five"], &[Some("delete"), Some("U")]),
        ];

        let merged = merge_batches(&existing, &incoming, &target_schema, &["id".to_string()])
            .expect("merge succeeds");
        assert_eq!(merged.num_rows(), 3);
        let ids = merged
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values();
        let names: Vec<&str> = (0..merged.num_rows())
            .map(|r| {
                merged
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(r)
            })
            .collect();
        assert_eq!(ids, &[3, 1, 5]);
        assert_eq!(names, &["three", "one-updated", "five"]);
    }

    #[test]
    fn delta_schema_round_trips_extended_arrow_types_and_rejects_unsupported() {
        let struct_fields: arrow_schema::Fields = vec![
            Field::new("street", DataType::Utf8, true),
            Field::new("zip", DataType::Int32, false),
        ]
        .into();
        let rich = Schema::new(vec![
            Field::new(
                "ts_ns_utc",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new(
                "ts_s_ntz",
                DataType::Timestamp(TimeUnit::Second, None),
                true,
            ),
            Field::new("t64_ns", DataType::Time64(TimeUnit::Nanosecond), false),
            Field::new("raw", DataType::LargeBinary, true),
            Field::new("addr", DataType::Struct(struct_fields), true),
        ]);
        let json_str = schema_to_json_string(&rich).expect("serialize");
        let parsed = schema_from_json_string(&json_str).expect("deserialize");
        assert_eq!(parsed.fields(), rich.fields());

        let bad = Schema::new(vec![Field::new(
            "dur",
            DataType::Duration(TimeUnit::Second),
            false,
        )]);
        let err = schema_to_json_string(&bad).expect_err("unsupported type fails");
        assert_eq!(err.category(), "configuration");
    }

    #[tokio::test]
    async fn iceberg_manifest_paths_are_unique_across_commit_attempts() {
        let dir = TempDir::new().expect("temp dir");
        let storage = LocalTableStorage::new(dir.path());
        let snap = TableSnapshot {
            version: None,
            schema: None,
            partition_columns: Vec::new(),
            files: Vec::new(),
            table_id: None,
        };
        assert!(
            write_iceberg_commit(&storage, 0, &snap, &schema_v1(), &[], &[], "append")
                .await
                .expect("first commit")
        );
        // Simulate a concurrent loser attempting version 0: its manifest path
        // uses a distinct nonce, so metadata/v0's manifest is untouched.
        let winning_meta: IcebergMetadata = serde_json::from_slice(
            &storage
                .get_bytes(&iceberg_metadata_path(0))
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let winning_manifest = winning_meta.snapshots[0].manifest_list.clone();

        assert!(
            !write_iceberg_commit(&storage, 0, &snap, &schema_v1(), &[], &[], "append")
                .await
                .expect("loser conflict")
        );
        let all_metadata = storage.list_prefix("metadata").await.unwrap();
        let manifests: Vec<_> = all_metadata
            .iter()
            .filter(|p| p.contains(".manifest.json"))
            .collect();
        assert_eq!(manifests.len(), 2);
        assert!(
            storage
                .get_bytes(&winning_manifest)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn cmp_json_orders_mixed_i64_and_large_u64_exactly() {
        let neg = serde_json::json!(-1_i64);
        let min_i64 = serde_json::json!(i64::MIN);
        let huge_u64 = serde_json::json!(u64::MAX);
        assert_eq!(cmp_json(&neg, &huge_u64), Some(std::cmp::Ordering::Less));
        assert_eq!(cmp_json(&huge_u64, &neg), Some(std::cmp::Ordering::Greater));
        assert_eq!(
            cmp_json(&min_i64, &huge_u64),
            Some(std::cmp::Ordering::Less)
        );
    }

    #[test]
    fn merge_batches_handles_control_char_keys_and_large_utf8_deletes() {
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Utf8, true),
            Field::new("k2", DataType::Utf8, true),
            Field::new("val", DataType::Int64, false),
        ]));
        let inc_schema = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Utf8, true),
            Field::new("k2", DataType::Utf8, true),
            Field::new("val", DataType::Int64, false),
            Field::new("__op", DataType::LargeUtf8, true),
        ]));

        // Two distinct pairs that would collide under naive `\x1f` / `\x00NULL` joining.
        let existing = RecordBatch::try_new(
            Arc::clone(&target_schema),
            vec![
                Arc::new(StringArray::from(vec![Some("a\x1fb"), Some("\x00NULL")])),
                Arc::new(StringArray::from(vec![Some("c"), None])),
                Arc::new(Int64Array::from(vec![10, 20])),
            ],
        )
        .expect("existing");

        let incoming = RecordBatch::try_new(
            Arc::clone(&inc_schema),
            vec![
                Arc::new(StringArray::from(vec![Some("a"), Some("\x00NULL")])),
                Arc::new(StringArray::from(vec![Some("b\x1fc"), None])),
                Arc::new(Int64Array::from(vec![30, 0])),
                Arc::new(arrow_array::LargeStringArray::from(vec![None, Some("D")])),
            ],
        )
        .expect("incoming");

        let merged = merge_batches(
            &[existing],
            &[incoming],
            &target_schema,
            &["k1".to_string(), "k2".to_string()],
        )
        .expect("merge succeeds");
        // ("a\x1fb", "c") kept (10), ("\x00NULL", None) deleted via LargeUtf8, ("a", "b\x1fc") inserted (30).
        assert_eq!(merged.num_rows(), 2);
        let vals = merged
            .column_by_name("val")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values();
        assert_eq!(vals, &[10, 30]);
    }

    #[tokio::test]
    async fn table_format_config_rejects_conflicting_time_travel_and_small_compaction() {
        let bad_src = TableFormatSourceConfig {
            kind: TableFormatKind::Delta,
            version: Some(0),
            timestamp_as_of: Some(1_700_000_000_000),
            schema_evolution: false,
        };
        let err = bad_src
            .validate("FileSource")
            .expect_err("version + timestamp_as_of must fail");
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("mutually exclusive"));

        let dir = TempDir::new().expect("temp dir");
        let storage = LocalTableStorage::new(dir.path());
        let snap_err = load_snapshot(
            &storage,
            TableFormatKind::Iceberg,
            Some(0),
            Some(1_700_000_000_000),
        )
        .await
        .expect_err("load_snapshot rejects both");
        assert_eq!(snap_err.category(), "configuration");

        let bad_sink = TableFormatSinkConfig {
            kind: TableFormatKind::Delta,
            write_mode: TableWriteMode::Append,
            merge_keys: Vec::new(),
            schema_evolution: false,
            compact_min_files: Some(1),
            max_commit_retries: 5,
        };
        let sink_err = bad_sink
            .validate("S3Sink")
            .expect_err("compact_min_files < 2 must fail");
        assert_eq!(sink_err.category(), "configuration");
        assert!(sink_err.message().contains("compact_min_files"));
    }
}
