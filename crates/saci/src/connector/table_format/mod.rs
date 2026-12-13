//! Open lakehouse table formats (Delta Lake & Apache Iceberg v2) over local
//! filesystems and `object_store::ObjectStore`.
//!
//! Provides ACID log commits with optimistic concurrency control, partition and
//! typed min/max column statistics, schema evolution, time-travel snapshot
//! reads (`version` and `timestamp_as_of`), small-file compaction, and
//! `append` / `overwrite` / `merge` (`MERGE INTO`) write modes.
//!
//! This module holds what both formats share: the configuration, the snapshot
//! and file types, the storage abstraction, and the commit pipeline that stages
//! files, resolves schemas and retries on a lost race. `delta` and
//! `iceberg` implement a format each behind the same contract: `load_snapshot`
//! and `commit` over a `TableCommit`.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::codec::{BatchWriter, Codec, ReadInput};
use crate::connector::compression::{
    DEFAULT_MAX_DECOMPRESSED_BYTES, FileCompression, SharedBuffer, compress_bytes, decompress_file,
};
use crate::connector::partition::{
    PartitionFilter, augment_batch_with_partitions, encode_hive_value, full_table_schema,
    strip_partition_columns,
};
use crate::error::SaciError;
use crate::schema::{EvolutionPolicy, check_schema_compatibility, evolve_batch};

mod delta;
mod delta_checkpoint;
mod delta_dv;
mod delta_read;
mod iceberg;
mod iceberg_manifest;
mod merge;
mod stats;
mod storage;

#[cfg(test)]
mod tests;

pub use delta_dv::DeletionVectorDescriptor;
pub use merge::merge_batches;
use stats::FileStatsBuilder;
pub use stats::compute_file_stats;
pub use storage::LocalTableStorage;
#[cfg(feature = "connector-s3")]
pub use storage::ObjectTableStorage;
#[cfg(feature = "connector-s3")]
pub(crate) use storage::join_encoded;

/// Supported open lakehouse table formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TableFormatKind {
    /// Delta Lake (`_delta_log/%020d.json`).
    Delta,
    /// Apache Iceberg v2 (`metadata/vN.metadata.json`).
    Iceberg,
}

impl TableFormatKind {
    fn name(self) -> &'static str {
        match self {
            Self::Delta => "delta",
            Self::Iceberg => "iceberg",
        }
    }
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
    /// Read a specific committed table version (Delta) or snapshot id (Iceberg).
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

    /// [`validate`](Self::validate), and the data files' format: both table
    /// formats hold Parquet, and an Iceberg source reads it uncompressed.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] for a non-Parquet `codec_format`, or
    /// an outer `compression`.
    pub fn validate_for_source(
        &self,
        what: &str,
        codec_format: &str,
        compression: FileCompression,
    ) -> Result<(), SaciError> {
        self.validate(what)?;
        if codec_format != "parquet" {
            return Err(SaciError::configuration(format!(
                "{what}: table_format kind=\"{}\" reads Parquet data files; format \"{codec_format}\" is not supported (use format=\"parquet\")",
                self.kind.name()
            )));
        }
        if compression != FileCompression::None {
            return Err(SaciError::configuration(format!(
                "{what}: table_format kind=\"{}\" data files are plain Parquet; remove 'compression'",
                self.kind.name()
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
    /// Automatically compact partitions with at least this many small files (`>= 2`).
    #[serde(default)]
    pub compact_min_files: Option<usize>,
    /// Files at or above this many bytes are left alone by compaction, and a
    /// compacted file is packed up to it (default 128 MiB).
    #[serde(default = "default_compact_target_bytes")]
    pub compact_target_bytes: usize,
    /// Retries after the first commit attempt when another writer takes the
    /// version (default `10`; `0` tries once).
    #[serde(default = "default_max_commit_retries")]
    pub max_commit_retries: usize,
}

impl TableFormatSinkConfig {
    /// Validate sink table format options.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `write_mode="merge"` omits
    /// `merge_keys`, `compact_min_files` is less than `2`, or
    /// `compact_target_bytes` is `0`.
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
        if self.compact_target_bytes < 1 {
            return Err(SaciError::configuration(format!(
                "{what}: table_format 'compact_target_bytes' must be at least 1"
            )));
        }
        Ok(())
    }

    /// [`validate`](Self::validate), then refuse what the table format cannot
    /// write: a data file format other than Parquet, an outer `compression`, a
    /// schema or partition column it cannot represent, a merge key missing from
    /// the schema, and a merge whose keys leave out a `partition_by` column.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] naming the first refusal.
    pub fn validate_for_sink(
        &self,
        what: &str,
        codec_format: &str,
        compression_active: bool,
        include_partition_columns: bool,
        schema: &Schema,
        partition_by: &[String],
    ) -> Result<(), SaciError> {
        self.validate(what)?;
        let kind = self.kind.name();
        if codec_format != "parquet" {
            return Err(SaciError::configuration(format!(
                "{what}: table_format kind=\"{kind}\" writes Parquet data files; format \"{codec_format}\" is not supported (use format=\"parquet\")"
            )));
        }
        if compression_active {
            return Err(SaciError::configuration(format!(
                "{what}: table_format kind=\"{kind}\" data files are plain Parquet; remove 'compression' (Parquet's own codec option compresses inside the file)"
            )));
        }
        for key in &self.merge_keys {
            if schema.field_with_name(key).is_err() {
                return Err(SaciError::configuration(format!(
                    "{what}: table_format: merge_keys column '{key}' is not in the sink schema"
                )));
            }
        }
        // A merge looks for a key only in the incoming row's own partition.
        if self.write_mode == TableWriteMode::Merge
            && let Some(column) = partition_by.iter().find(|c| !self.merge_keys.contains(c))
        {
            return Err(SaciError::configuration(format!(
                "{what}: table_format: write_mode \"merge\" needs every partition_by column in merge_keys; '{column}' is missing"
            )));
        }
        match self.kind {
            TableFormatKind::Delta => delta::validate_schema(what, schema, partition_by),
            TableFormatKind::Iceberg => {
                iceberg::validate_sink(what, include_partition_columns, schema, partition_by)
            }
        }
    }
}

fn default_max_commit_retries() -> usize {
    10
}

fn default_compact_target_bytes() -> usize {
    134_217_728
}

// ── Files and snapshots ───────────────────────────────────────────────────

/// A column's value at one end of a file's range, typed.
///
/// `Int` carries integer, long, date, time and timestamp values in the
/// column's own unit.
#[derive(Debug, Clone, PartialEq)]
pub enum StatValue {
    /// A boolean.
    Bool(bool),
    /// An integer, date, time or timestamp in the column's unit.
    Int(i64),
    /// A float or double.
    Float(f64),
    /// An unscaled decimal.
    Decimal(i128),
    /// A string.
    Utf8(String),
    /// Raw bytes.
    Binary(Vec<u8>),
}

/// Per-column statistics of one data file.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnStats {
    /// Nulls in the column.
    pub null_count: u64,
    /// NaNs in a float column.
    pub nan_count: Option<u64>,
    /// The smallest value, when known.
    pub lower: Option<StatValue>,
    /// The largest value, when known.
    pub upper: Option<StatValue>,
}

/// One active data file entry tracked in a table snapshot.
#[derive(Debug, Clone, PartialEq)]
pub struct DataFileEntry {
    /// Path from the table root, `/`-separated and not percent-encoded; Hive
    /// directories in it are already [`encode_hive_value`]-escaped.
    pub path: String,
    /// File byte size.
    pub size: u64,
    /// Row count inside this file.
    pub num_records: u64,
    /// Partition column values for this file.
    pub partition_values: BTreeMap<String, Option<String>>,
    /// Per-column statistics, by column name.
    pub columns: BTreeMap<String, ColumnStats>,
    /// Rows a Delta deletion vector marks deleted.
    pub deletion_vector: Option<DeletionVectorDescriptor>,
    /// The `stats` text this entry was read with, kept to rewrite it verbatim.
    pub raw_stats: Option<String>,
}

impl DataFileEntry {
    /// The partition values as `(column, value)` pairs.
    #[must_use]
    pub fn partition_pairs(&self) -> Vec<(String, Option<String>)> {
        self.partition_values
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }
}

/// Loaded state of a Delta Lake or Apache Iceberg table at a given version.
#[derive(Debug, Clone)]
pub struct TableSnapshot {
    /// The committed version (Delta) or snapshot id (Iceberg); `None` for a
    /// table with no commits yet.
    pub version: Option<u64>,
    /// Active table Arrow schema, logical and without field-id metadata.
    pub schema: Option<Arc<Schema>>,
    /// Declared partition columns.
    pub partition_columns: Vec<String>,
    /// Active data files in this snapshot.
    pub files: Vec<DataFileEntry>,
    /// Persistent Delta table UUID or Iceberg table UUID.
    pub table_id: Option<String>,
    pub(crate) delta: Option<Arc<delta::DeltaState>>,
    pub(crate) iceberg: Option<Arc<iceberg::LoadedTable>>,
}

/// How much of the table a snapshot load reads.
#[derive(Debug, Clone, Copy)]
pub enum LoadScope<'a> {
    /// Metadata only: enough to append.
    Header,
    /// The data files (those a filter does not prune), not delete files.
    Files(Option<&'a PartitionFilter>),
    /// The data files and the row deletes that apply to them.
    Rows(Option<&'a PartitionFilter>),
}

/// What a commit does to the table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TableOp {
    Append,
    Overwrite,
    Merge,
    Compact,
}

/// One commit: the snapshot it builds on, the schema it leaves, and the files it
/// adds and removes.
pub(crate) struct TableCommit<'a> {
    pub snapshot: &'a TableSnapshot,
    pub schema: &'a Schema,
    pub partition_columns: &'a [String],
    pub materialize_partition_columns: bool,
    pub added: &'a [DataFileEntry],
    pub removed: &'a [DataFileEntry],
    pub op: TableOp,
    pub plan: Option<&'a iceberg::WritePlan>,
}

/// A file listing entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedFile {
    /// Path relative to the table root.
    pub path: String,
    /// Last modification time, Unix milliseconds (`0` when the store reports none).
    pub last_modified_ms: i64,
}

/// Storage backend abstraction over local directories and `object_store`.
#[async_trait]
pub trait TableStorage: Send + Sync {
    /// List the files under `prefix`, sorted by path.
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedFile>, SaciError>;
    /// List the files under `prefix` whose path sorts after `after`.
    async fn list_from(&self, prefix: &str, after: &str) -> Result<Vec<ListedFile>, SaciError>;
    /// Read the bytes at `rel_path`, returning `Ok(None)` when absent.
    async fn get_bytes(&self, rel_path: &str) -> Result<Option<Bytes>, SaciError>;
    /// Read `len` bytes at `start`, returning `Ok(None)` when the file is absent.
    async fn get_range(
        &self,
        rel_path: &str,
        start: u64,
        len: u64,
    ) -> Result<Option<Bytes>, SaciError>;
    /// Write or overwrite bytes at `rel_path`.
    async fn put_bytes(&self, rel_path: &str, bytes: Vec<u8>) -> Result<(), SaciError>;
    /// Atomically create `rel_path` only if it does not yet exist.
    /// Returns `Ok(true)` if created, `Ok(false)` on conflict.
    async fn put_if_not_exists(&self, rel_path: &str, bytes: Vec<u8>) -> Result<bool, SaciError>;
    /// `uri` relative to the table root, or `None` when it lies outside it.
    fn relative_to_root(&self, uri: &str) -> Option<String>;
    /// The table root as an absolute URI (`file:///…`, `s3://bucket/prefix`).
    fn location(&self) -> String;
}

/// Run blocking work off the async executor.
pub(crate) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, SaciError> + Send + 'static,
) -> Result<T, SaciError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| SaciError::generic(format!("table task failed: {e}")))?
}

/// A token unique across processes and time-ordered, for file names.
pub(super) fn unique_token() -> String {
    uuid::Uuid::now_v7().simple().to_string()
}

pub(crate) use iceberg::WritePlan;

/// What an Iceberg sink needs before it writes a data file: the table's field
/// ids resolved against the sink's schema. A Delta sink needs nothing, so this
/// is `None` for it.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] when the sink's schema or partitioning
/// cannot be written to the existing table.
pub(crate) async fn resolve_write_plan(
    storage: &dyn TableStorage,
    cfg: &TableFormatSinkConfig,
    schema: &Arc<Schema>,
    partition_by: &[String],
) -> Result<Option<WritePlan>, SaciError> {
    match cfg.kind {
        TableFormatKind::Delta => Ok(None),
        TableFormatKind::Iceberg => {
            iceberg::resolve_write_plan(storage, schema, partition_by, cfg.schema_evolution)
                .await
                .map(Some)
        }
    }
}

/// Load a Delta Lake or Apache Iceberg snapshot (latest or time-travel).
///
/// `scope` bounds what an Iceberg load reads and `cached`, an earlier snapshot
/// of the same table, lets a Delta load replay only the commits after it; each
/// format ignores the other's argument.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] when `version` and `timestamp_as_of`
/// are both given or name nothing, and the format's own error when the table's
/// metadata cannot be read or is not supported.
pub async fn load_snapshot(
    storage: &dyn TableStorage,
    kind: TableFormatKind,
    version: Option<u64>,
    timestamp_as_of: Option<i64>,
    scope: LoadScope<'_>,
    cached: Option<TableSnapshot>,
) -> Result<TableSnapshot, SaciError> {
    if version.is_some() && timestamp_as_of.is_some() {
        return Err(SaciError::configuration(
            "table_format: 'version' and 'timestamp_as_of' are mutually exclusive",
        ));
    }
    match kind {
        TableFormatKind::Delta => {
            delta::load_snapshot(storage, version, timestamp_as_of, cached).await
        }
        TableFormatKind::Iceberg => {
            iceberg::load_snapshot(storage, version, timestamp_as_of, scope).await
        }
    }
}

// ── Staging ───────────────────────────────────────────────────────────────

/// What a sink holds between flushes and the table commit.
pub enum StagedTableFile {
    /// A data file already written to storage: append and overwrite stage its
    /// statistics only, never its rows.
    Written {
        /// The file, with its statistics.
        entry: DataFileEntry,
        /// The schema of the batches it was written from.
        schema: Arc<Schema>,
    },
    /// Rows a merge applies when the table commits.
    Rows {
        /// The partition these rows belong to.
        partition_values: BTreeMap<String, Option<String>>,
        /// Their schema.
        schema: Arc<Schema>,
        /// The rows.
        batches: Vec<RecordBatch>,
    },
}

impl StagedTableFile {
    fn schema(&self) -> &Arc<Schema> {
        match self {
            Self::Written { schema, .. } | Self::Rows { schema, .. } => schema,
        }
    }

    /// Rows held in memory for a merge; a written file holds none.
    #[must_use]
    pub fn buffered_rows(&self) -> usize {
        match self {
            Self::Written { .. } => 0,
            Self::Rows { batches, .. } => batches.iter().map(RecordBatch::num_rows).sum(),
        }
    }
}

// ── Reading a file ────────────────────────────────────────────────────────

/// What reading one table data file needs beyond the codec: Delta column
/// renames and deletion vectors, or Iceberg schema conformance and position
/// deletes.
#[derive(Debug)]
pub(crate) enum FileReadPlan {
    /// Read as is.
    Plain,
    /// A Delta file.
    Delta(delta_read::DeltaReadPlan),
    /// An Iceberg file.
    Iceberg(iceberg::FileConformer),
}

/// The plan for reading `entry` of `snap`.
pub(crate) async fn file_read_plan(
    storage: &dyn TableStorage,
    snap: &TableSnapshot,
    entry: &DataFileEntry,
) -> Result<FileReadPlan, SaciError> {
    if let Some(state) = &snap.delta {
        return Ok(delta::read_plan(storage, state, entry)
            .await?
            .map_or(FileReadPlan::Plain, FileReadPlan::Delta));
    }
    Ok(
        iceberg::FileConformer::new(snap, entry)?
            .map_or(FileReadPlan::Plain, FileReadPlan::Iceberg),
    )
}

impl FileReadPlan {
    /// Bring one batch read from the file to the table's logical shape; `None`
    /// when every row of the batch is deleted.
    pub(crate) fn apply(&mut self, batch: RecordBatch) -> Result<Option<RecordBatch>, SaciError> {
        match self {
            Self::Plain => Ok(Some(batch)),
            Self::Delta(plan) => plan.apply(batch),
            Self::Iceberg(conformer) => conformer.apply(batch),
        }
    }
}

// ── Encoding and decoding data files ──────────────────────────────────────

/// A data file being encoded: batches go in, one document comes out.
pub(crate) struct TableFileWriter {
    writer: Box<dyn BatchWriter>,
    buffer: SharedBuffer,
}

impl TableFileWriter {
    pub(crate) fn new(codec: &Arc<dyn Codec>, schema: Arc<Schema>) -> Result<Self, SaciError> {
        let buffer = SharedBuffer::default();
        let writer = codec.open_writer(Box::new(buffer.clone()), schema)?;
        Ok(Self { writer, buffer })
    }

    pub(crate) fn write(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
        self.writer.write_batch(batch)
    }

    pub(crate) fn finish(
        self,
        compression: FileCompression,
        path_hint: &str,
    ) -> Result<Vec<u8>, SaciError> {
        self.writer.finish()?;
        compress_bytes(self.buffer.take(), compression, Some(path_hint))
    }
}

/// Encode `batches` using `codec` and `compression` into raw bytes.
///
/// # Errors
///
/// Returns the codec's or the compressor's error.
pub fn encode_table_file(
    codec: &Arc<dyn Codec>,
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
    compression: FileCompression,
    path_hint: &str,
) -> Result<Vec<u8>, SaciError> {
    let mut writer = TableFileWriter::new(codec, Arc::clone(schema))?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.finish(compression, path_hint)
}

/// Decode a data file from `storage` using `codec`, applying `plan`, injecting
/// partition columns, and evolving onto `declared`.
pub(crate) async fn decode_table_file(
    storage: &dyn TableStorage,
    file: &DataFileEntry,
    codec: &Arc<dyn Codec>,
    compression: FileCompression,
    declared: Option<&Arc<Schema>>,
    schema_evolution: bool,
    plan: FileReadPlan,
) -> Result<Vec<RecordBatch>, SaciError> {
    let bytes = storage
        .get_bytes(&file.path)
        .await?
        .ok_or_else(|| SaciError::generic(format!("table data file missing: {}", file.path)))?;
    let codec = Arc::clone(codec);
    let file_path = file.path.clone();
    let part_pairs = file.partition_pairs();
    let declared = declared.cloned();
    blocking(move || {
        let input: ReadInput = if compression
            .resolve(Some(&file_path), Some(&bytes))
            .is_some()
        {
            let mut tmp = tempfile::tempfile()
                .map_err(|e| SaciError::generic(format!("table decode temp: {e}")))?;
            std::io::Write::write_all(&mut tmp, &bytes)
                .map_err(|e| SaciError::generic(format!("table decode write: {e}")))?;
            decompress_file(
                tmp,
                compression,
                Some(&file_path),
                DEFAULT_MAX_DECOMPRESSED_BYTES,
            )?
            .into()
        } else {
            Vec::from(bytes).into()
        };
        let mut reader = codec.open_reader(input, None)?;
        let mut plan = plan;
        let mut out = Vec::new();
        while let Some(raw) = reader.next_batch()? {
            let Some(batch) = plan.apply(raw)? else {
                continue;
            };
            let augmented = augment_batch_with_partitions(batch, declared.as_ref(), &part_pairs)?;
            let ready = match (&declared, schema_evolution) {
                (Some(target), true) => {
                    evolve_batch(&augmented, target, EvolutionPolicy::compatible())?
                }
                _ => augmented,
            };
            if ready.num_rows() > 0 {
                out.push(ready);
            }
        }
        Ok(out)
    })
    .await
}

// ── Schema ────────────────────────────────────────────────────────────────

/// The table schema a commit leaves: the existing one, or the incoming one with
/// the table's older columns kept as nullable when evolution is allowed.
fn validate_or_evolve_schema(
    existing: Option<&Arc<Schema>>,
    incoming: &Arc<Schema>,
    allow_evolution: bool,
) -> Result<Arc<Schema>, SaciError> {
    let Some(existing) = existing else {
        return Ok(Arc::clone(incoming));
    };
    if delta::same_shape(existing, incoming) {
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
    // Keep the incoming fields (carrying the table's field metadata) plus any
    // historical column the incoming schema lacks, as nullable.
    let mut fields: Vec<Field> = incoming
        .fields()
        .iter()
        .map(|f| match existing.field_with_name(f.name()) {
            Ok(old) => f.as_ref().clone().with_metadata(old.metadata().clone()),
            Err(_) => f.as_ref().clone(),
        })
        .collect();
    for old in existing.fields() {
        if incoming.field_with_name(old.name()).is_err() {
            fields.push(old.as_ref().clone().with_nullable(true));
        }
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// The Hive directory of a partition: `col=value` segments, values escaped.
pub(crate) fn partition_dir_from_map(
    partition_columns: &[String],
    parts: &BTreeMap<String, Option<String>>,
) -> String {
    partition_columns
        .iter()
        .map(|col| match parts.get(col).and_then(|v| v.as_deref()) {
            Some(v) => format!("{col}={}", encode_hive_value(v)),
            None => format!(
                "{col}={}",
                crate::connector::partition::HIVE_DEFAULT_PARTITION
            ),
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn data_file_path(part_dir: &str, file_name: &str) -> String {
    if part_dir.is_empty() {
        file_name.to_string()
    } else {
        format!("{part_dir}/{file_name}")
    }
}

// ── The commit pipeline ───────────────────────────────────────────────────

/// What the pipeline needs to rewrite files of a table it commits to.
struct Rewrite<'a> {
    storage: &'a dyn TableStorage,
    codec: &'a Arc<dyn Codec>,
    compression: FileCompression,
    /// The table schema, with partition columns.
    schema: &'a Arc<Schema>,
    partition_columns: &'a [String],
    /// Partition columns are left out of the files.
    strip: bool,
    suffix: &'a str,
    plan: Option<&'a iceberg::WritePlan>,
}

impl Rewrite<'_> {
    /// Encode `batches` as one data file at `<partition dir>/<prefix>-<token><suffix>`
    /// and put it in storage.
    async fn write_file(
        &self,
        prefix: &str,
        parts: &BTreeMap<String, Option<String>>,
        batches: Vec<RecordBatch>,
    ) -> Result<DataFileEntry, SaciError> {
        let rel = data_file_path(
            &partition_dir_from_map(self.partition_columns, parts),
            &format!("{prefix}-{}{}", unique_token(), self.suffix),
        );
        let (codec, compression) = (Arc::clone(self.codec), self.compression);
        let (strip, columns, plan) = (
            self.strip,
            self.partition_columns.to_vec(),
            self.plan.cloned(),
        );
        let parts = parts.clone();
        let rel_job = rel.clone();
        let (bytes, entry) = blocking(move || {
            let batches = batches
                .iter()
                .map(|b| {
                    if strip {
                        strip_partition_columns(b, &columns)
                    } else {
                        Ok(b.clone())
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            let Some(first) = batches.first() else {
                return Err(SaciError::generic("table_format: a data file with no rows"));
            };
            let schema = match &plan {
                Some(p) => p.file_schema(&first.schema())?,
                None => first.schema(),
            };
            let bytes = encode_table_file(&codec, &schema, &batches, compression, &rel_job)?;
            let entry = compute_file_stats(&batches, rel_job, bytes.len() as u64, parts);
            Ok((bytes, entry))
        })
        .await?;
        self.storage.put_bytes(&rel, bytes).await?;
        Ok(entry)
    }
}

/// Commit a staged set of written files/batches to a Delta Lake or Apache Iceberg table
/// with optimistic concurrency control, optional `MERGE INTO`, and optional compaction.
///
/// On a landed commit `staged` is cleared and `cache` holds the table as the
/// commit left it, so the next call replays only what came after. A failure
/// leaves `staged` untouched for a retry. Maintenance after the commit
/// (checkpoint, compaction) never fails it: its error is logged.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn commit_table_write(
    storage: &dyn TableStorage,
    cfg: &TableFormatSinkConfig,
    codec: &Arc<dyn Codec>,
    compression: FileCompression,
    declared: &Arc<Schema>,
    partition_columns: &[String],
    staged: &mut Vec<StagedTableFile>,
    suffix: &str,
    cache: &mut Option<TableSnapshot>,
    plan: Option<&iceberg::WritePlan>,
) -> Result<u64, SaciError> {
    cfg.validate("table_format")?;
    let first_schema = staged
        .first()
        .map(|s| Arc::clone(s.schema()))
        .ok_or_else(|| SaciError::generic("table_format: nothing is staged to commit"))?;
    if cfg.kind == TableFormatKind::Iceberg && plan.is_none() {
        return Err(SaciError::configuration(
            "table_format kind=\"iceberg\" needs the sink's resolved write plan",
        ));
    }
    let full_schema = full_table_schema(&first_schema, declared, partition_columns);
    let strip = !partition_columns.is_empty()
        && partition_columns
            .iter()
            .any(|c| first_schema.index_of(c).is_err());
    let materialize = !partition_columns.is_empty() && !strip;
    let (op, scope_needs) = match cfg.write_mode {
        TableWriteMode::Append => (TableOp::Append, 0),
        TableWriteMode::Overwrite => (TableOp::Overwrite, 1),
        TableWriteMode::Merge => (TableOp::Merge, 2),
    };
    let added_entries: Vec<DataFileEntry> = staged
        .iter()
        .filter_map(|s| match s {
            StagedTableFile::Written { entry, .. } => Some(entry.clone()),
            StagedTableFile::Rows { .. } => None,
        })
        .collect();

    let rewrite = Rewrite {
        storage,
        codec,
        compression,
        schema: &full_schema,
        partition_columns,
        strip,
        suffix,
        plan,
    };
    // The partitions an overwrite replaces, written as a snapshot load writes them.
    let written = match cfg.write_mode {
        TableWriteMode::Overwrite => added_entries
            .iter()
            .map(|e| table_partition_values(plan, &e.partition_values))
            .collect::<Result<HashSet<_>, _>>()?,
        TableWriteMode::Append | TableWriteMode::Merge => HashSet::new(),
    };
    let attempts = cfg.max_commit_retries + 1;
    let mut landed = None;
    for attempt in 0..attempts {
        let scope = match scope_needs {
            0 => LoadScope::Header,
            1 => LoadScope::Files(None),
            _ => LoadScope::Rows(None),
        };
        let snapshot = load_snapshot(storage, cfg.kind, None, None, scope, cache.take()).await?;
        let schema = match plan {
            Some(p) => p.arrow_schema(),
            None => validate_or_evolve_schema(
                snapshot.schema.as_ref(),
                &full_schema,
                cfg.schema_evolution,
            )?,
        };
        delta::check_writable(&snapshot, op)?;

        let overwritten;
        let merged;
        let (removed, added): (&[DataFileEntry], &[DataFileEntry]) = match cfg.write_mode {
            TableWriteMode::Append => (&[], &added_entries),
            TableWriteMode::Overwrite => {
                overwritten = snapshot
                    .files
                    .iter()
                    .filter(|f| {
                        partition_columns.is_empty() || written.contains(&f.partition_values)
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                (&overwritten, &added_entries)
            }
            TableWriteMode::Merge => {
                merged = merge_files(
                    &Rewrite {
                        schema: &schema,
                        ..rewrite
                    },
                    cfg,
                    &snapshot,
                    staged,
                )
                .await?;
                (&merged.0, &merged.1)
            }
        };
        let commit = TableCommit {
            snapshot: &snapshot,
            schema: &schema,
            partition_columns,
            materialize_partition_columns: materialize,
            added,
            removed,
            op,
            plan,
        };
        let result = match cfg.kind {
            TableFormatKind::Delta => delta::commit(storage, &commit).await?,
            TableFormatKind::Iceberg => iceberg::commit(storage, &commit).await?,
        };
        if let Some(version) = result {
            *cache = delta::after_commit(&snapshot, &commit, version);
            landed = Some(version);
            break;
        }
        if attempt + 1 == attempts {
            return Err(SaciError::generic(format!(
                "table_format: optimistic commit failed after {attempts} attempts; another writer took the version each time"
            )));
        }
        // Another writer won the version: the next attempt replays after it.
        *cache = Some(snapshot);
    }
    let version = landed.ok_or_else(|| {
        SaciError::generic("table_format: the commit loop ended without a commit")
    })?;
    staged.clear();

    if let Some(snapshot) = cache.as_ref()
        && let Err(e) = delta::maybe_checkpoint(storage, snapshot).await
    {
        log_maintenance_failure(&e);
    }
    if cfg.compact_min_files.is_some() {
        match maybe_compact_table(&rewrite, cfg, cache).await {
            Ok(Some(compacted)) => return Ok(compacted),
            Ok(None) => {}
            Err(e) => log_maintenance_failure(&e),
        }
    }
    Ok(version)
}

/// `parts` as a snapshot load writes partition values, so a sink's values
/// compare equal to the table's. An Iceberg load writes a timestamp in
/// Iceberg's text form where a sink writes it as Arrow displays it; a Delta
/// load keeps the text a writer gave.
fn table_partition_values(
    plan: Option<&iceberg::WritePlan>,
    parts: &BTreeMap<String, Option<String>>,
) -> Result<BTreeMap<String, Option<String>>, SaciError> {
    match plan {
        Some(p) => p.canonical_partition_values(parts),
        None => Ok(parts.clone()),
    }
}

fn log_maintenance_failure(error: &SaciError) {
    #[cfg(feature = "tracing")]
    tracing::warn!(error = %error, "table maintenance failed");
    #[cfg(not(feature = "tracing"))]
    let _ = error;
}

/// Apply the merge of `staged` rows to the files of `snapshot`: the files to
/// remove (those holding a touched key) and the files to add (their surviving
/// rows, and the new rows once per partition).
async fn merge_files(
    rw: &Rewrite<'_>,
    cfg: &TableFormatSinkConfig,
    snapshot: &TableSnapshot,
    staged: &[StagedTableFile],
) -> Result<(Vec<DataFileEntry>, Vec<DataFileEntry>), SaciError> {
    let mut by_part: BTreeMap<&BTreeMap<String, Option<String>>, Vec<RecordBatch>> =
        BTreeMap::new();
    for s in staged {
        if let StagedTableFile::Rows {
            partition_values,
            batches,
            ..
        } = s
        {
            by_part
                .entry(partition_values)
                .or_default()
                .extend(batches.iter().cloned());
        }
    }
    let mut removed = Vec::new();
    let mut added = Vec::new();
    for (parts, incoming_batches) in by_part {
        let pairs: Vec<(String, Option<String>)> =
            parts.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let aligned = incoming_batches
            .into_iter()
            .map(|b| {
                if pairs.is_empty() {
                    Ok(b)
                } else {
                    augment_batch_with_partitions(b, Some(rw.schema), &pairs)
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        let incoming = merge::prepare_incoming(&aligned, rw.schema, &cfg.merge_keys)?;
        let table_parts = table_partition_values(rw.plan, parts)?;
        for file in snapshot
            .files
            .iter()
            .filter(|f| f.partition_values == table_parts)
        {
            let plan = file_read_plan(rw.storage, snapshot, file).await?;
            let existing = decode_table_file(
                rw.storage,
                file,
                rw.codec,
                rw.compression,
                Some(rw.schema),
                true,
                plan,
            )
            .await?;
            let Some(kept) = merge::drop_touched(&existing, &incoming, &cfg.merge_keys)? else {
                continue;
            };
            removed.push(file.clone());
            if !kept.is_empty() {
                added.push(rw.write_file("merge", parts, kept).await?);
            }
        }
        if let Some(rows) = merge::upserts(&incoming)? {
            added.push(rw.write_file("merge", parts, vec![rows]).await?);
        }
    }
    Ok((removed, added))
}

/// Bins of small files to compact: per partition, the files under `target`
/// bytes (when there are at least `min_files` of them) packed in path order into
/// bins of at most `target` bytes, keeping the bins of two or more files.
fn compaction_bins(
    files: &[DataFileEntry],
    target: u64,
    min_files: usize,
) -> Vec<Vec<&DataFileEntry>> {
    let mut by_part: BTreeMap<&BTreeMap<String, Option<String>>, Vec<&DataFileEntry>> =
        BTreeMap::new();
    for f in files.iter().filter(|f| f.size < target) {
        by_part.entry(&f.partition_values).or_default().push(f);
    }
    let mut bins = Vec::new();
    for (_, mut candidates) in by_part {
        if candidates.len() < min_files {
            continue;
        }
        candidates.sort_by(|a, b| a.path.cmp(&b.path));
        let mut current: Vec<&DataFileEntry> = Vec::new();
        let mut bytes = 0u64;
        for f in candidates {
            if !current.is_empty() && bytes + f.size > target {
                bins.push(std::mem::take(&mut current));
                bytes = 0;
            }
            bytes += f.size;
            current.push(f);
        }
        bins.push(current);
    }
    bins.retain(|b| b.len() >= 2);
    bins
}

/// Compact the table's small files when a partition has `compact_min_files` of
/// them. Each bin is rewritten one input file at a time into a single output,
/// committed with `dataChange=false`; only one input file's decoded batches are
/// held at a time.
async fn maybe_compact_table(
    rw: &Rewrite<'_>,
    cfg: &TableFormatSinkConfig,
    cache: &mut Option<TableSnapshot>,
) -> Result<Option<u64>, SaciError> {
    let Some(min_files) = cfg.compact_min_files else {
        return Ok(None);
    };
    // The commit before this one may have created the table or changed its
    // schema, so an Iceberg sink's field ids are resolved again against the
    // table as committed.
    let fresh_plan = match rw.plan {
        Some(_) => Some(
            iceberg::resolve_write_plan(rw.storage, rw.schema, rw.partition_columns, true).await?,
        ),
        None => None,
    };
    let rw = &Rewrite {
        plan: fresh_plan.as_ref(),
        ..*rw
    };
    let snapshot = match cache.take() {
        Some(s) => s,
        None => {
            load_snapshot(
                rw.storage,
                cfg.kind,
                None,
                None,
                LoadScope::Rows(None),
                None,
            )
            .await?
        }
    };
    let schema = match rw.plan {
        Some(p) => p.arrow_schema(),
        None => snapshot
            .schema
            .clone()
            .unwrap_or_else(|| Arc::clone(rw.schema)),
    };
    delta::check_writable(&snapshot, TableOp::Compact)?;
    let target = cfg.compact_target_bytes as u64;
    let bins = compaction_bins(&snapshot.files, target, min_files);
    if bins.is_empty() {
        *cache = Some(snapshot);
        return Ok(None);
    }
    let mut removed = Vec::new();
    let mut added = Vec::new();
    for bin in &bins {
        let parts = &bin[0].partition_values;
        let rel = data_file_path(
            &partition_dir_from_map(rw.partition_columns, parts),
            &format!("compact-{}{}", unique_token(), rw.suffix),
        );
        let mut writer: Option<TableFileWriter> = None;
        let mut stats = FileStatsBuilder::new(parts.clone());
        for file in bin {
            let plan = file_read_plan(rw.storage, &snapshot, file).await?;
            let decoded = decode_table_file(
                rw.storage,
                file,
                rw.codec,
                rw.compression,
                Some(&schema),
                true,
                plan,
            )
            .await?;
            let prepared = decoded
                .iter()
                .map(|b| {
                    if rw.strip {
                        strip_partition_columns(b, rw.partition_columns)
                    } else {
                        Ok(b.clone())
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            let mut w = match writer.take() {
                Some(w) => w,
                None => {
                    let Some(first) = prepared.first() else {
                        removed.push((*file).clone());
                        continue;
                    };
                    let file_schema = match rw.plan {
                        Some(p) => p.file_schema(&first.schema())?,
                        None => first.schema(),
                    };
                    TableFileWriter::new(rw.codec, file_schema)?
                }
            };
            for b in &prepared {
                w.write(b)?;
                stats.absorb(b);
            }
            writer = Some(w);
            removed.push((*file).clone());
        }
        if let Some(w) = writer {
            let compression = rw.compression;
            let hint = rel.clone();
            let bytes = blocking(move || w.finish(compression, &hint)).await?;
            let entry = stats.finish(rel.clone(), bytes.len() as u64);
            rw.storage.put_bytes(&rel, bytes).await?;
            added.push(entry);
        }
    }
    let commit = TableCommit {
        snapshot: &snapshot,
        schema: &schema,
        partition_columns: rw.partition_columns,
        materialize_partition_columns: !rw.strip && !rw.partition_columns.is_empty(),
        added: &added,
        removed: &removed,
        op: TableOp::Compact,
        plan: rw.plan,
    };
    let landed = match cfg.kind {
        TableFormatKind::Delta => delta::commit(rw.storage, &commit).await?,
        TableFormatKind::Iceberg => iceberg::commit(rw.storage, &commit).await?,
    };
    if let Some(version) = landed {
        *cache = delta::after_commit(&snapshot, &commit, version);
        if let Some(snapshot) = cache.as_ref()
            && let Err(e) = delta::maybe_checkpoint(rw.storage, snapshot).await
        {
            log_maintenance_failure(&e);
        }
    }
    Ok(landed)
}
