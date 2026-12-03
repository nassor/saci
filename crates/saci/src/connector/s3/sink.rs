//! [`S3Sink`]: rows accumulated in memory, uploaded to S3 as one object when a
//! flush threshold fires.
//!
//! The open object lives behind a [`tokio::sync::Mutex`], so the
//! `flush.max_age_ms` ticker task and `Sink::write_batch` both reach it.
//! Whichever threshold fires first — enough rows, enough encoded bytes, or
//! enough wall-clock time since the object took its first batch — encodes the
//! object, uploads it, and opens the next one.
//!
//! # Failure semantics
//!
//! The object keeps its accepted batches, and the encoder is only a cache of
//! them. That is what makes every failure leave a state the caller can rely
//! on:
//!
//! - A failed `write_batch` does not keep its own batch, whether the encoder or
//!   the upload failed: the service's retry wrapper re-drives the same batch,
//!   so keeping it would write its rows twice. Rows an earlier call
//!   accepted stay pending until an upload answers `Ok`.
//! - A failed `finish` keeps everything; calling it again uploads it.
//! - `seq` advances only after an upload answers `Ok`, so keys have no gaps. A
//!   retried upload of the same object computes the same key, because the
//!   timestamp is fixed once an upload was sent, so one that landed but
//!   reported failure is overwritten rather than duplicated.
//! - A dropped (cancelled) call is taken back the same way on the next call:
//!   a dropped `write_batch` loses its own batch (its caller never learned the
//!   outcome and re-drives it), a dropped `finish` or ticker upload loses
//!   nothing, and no row is written twice.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

use crate::codec::{BatchWriter, Codec};
use crate::connector::compression::{FileCompression, SharedBuffer, compress_bytes};
use crate::connector::partition::split_batch_by_partitions;
use crate::connector::s3::config::{Flush, S3SinkConfig};
use crate::connector::table_format::{
    ObjectTableStorage, StagedTableFile, TableFormatKind, TableFormatSinkConfig, TableSnapshot,
    TableWriteMode, WritePlan, blocking, commit_table_write, compute_file_stats,
    resolve_write_plan,
};
use crate::error::SaciError;
use crate::io::Sink;

/// Everything both `write_batch` and the ticker read. Immutable after
/// construction, so it needs no lock.
struct SinkShared {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    /// The table root as an absolute URI, for the table format's file paths.
    table_uri: String,
    suffix: String,
    flush: Flush,
    codec: Arc<dyn Codec>,
    schema: Arc<Schema>,
    compression: FileCompression,
    partition_by: Vec<String>,
    include_partition_columns: bool,
    table_format: Option<TableFormatSinkConfig>,
}

/// A writer holding exactly `batches`, encoded in order: the object's cache of
/// what it holds, which a failed upload rebuilds from the batches.
fn encode_batches(
    codec: &Arc<dyn Codec>,
    default_schema: &Arc<Schema>,
    batches: &[RecordBatch],
    plan: Option<&WritePlan>,
) -> Result<Encoder, SaciError> {
    let schema = batches
        .first()
        .map_or_else(|| Arc::clone(default_schema), |b| b.schema());
    let schema = match plan {
        Some(plan) => plan.file_schema(&schema)?,
        None => schema,
    };
    let buffer = SharedBuffer::default();
    let writer = codec.open_writer(Box::new(buffer.clone()), schema)?;
    let mut encoder = Encoder { writer, buffer };
    for batch in batches {
        encoder.writer.write_batch(batch)?;
    }
    Ok(encoder)
}

impl SinkShared {
    fn encode(
        &self,
        batches: &[RecordBatch],
        plan: Option<&WritePlan>,
    ) -> Result<Encoder, SaciError> {
        encode_batches(&self.codec, &self.schema, batches, plan)
    }

    fn storage(&self) -> ObjectTableStorage {
        ObjectTableStorage::new(
            Arc::clone(&self.store),
            object_store::path::Path::from(self.prefix.as_str()),
            self.table_uri.clone(),
        )
    }
}

/// The format's writer and the bytes it has produced so far.
struct Encoder {
    writer: Box<dyn BatchWriter>,
    buffer: SharedBuffer,
}

impl Encoder {
    /// Write the format's trailer and drain the finished object.
    fn finish(self) -> Result<Vec<u8>, SaciError> {
        self.writer.finish()?;
        Ok(self.buffer.take())
    }
}

/// Everything both mutate.
struct SinkState {
    /// Open object accumulators keyed by Hive partition dir (`""` when
    /// unpartitioned).
    open: BTreeMap<String, Pending>,
    /// Number of objects uploaded, into the next key's `seq` field.
    seq: u64,
    /// `(partition_dir, row_count)` pushed by the in-flight `write_batch`
    /// call. Set before encoding/uploading and cleared on return so `take_back`
    /// can unwind a failed or dropped call atomically.
    in_flight: Vec<(String, usize)>,
    /// An upload that failed after another partition of the same call had
    /// landed: its rows stay pending and the call succeeded.
    deferred: Option<SaciError>,
    /// Staged files/batches awaiting a lakehouse table commit on `finish`.
    staged_table_files: Vec<StagedTableFile>,
    /// The table as the last commit left it, so the next one replays only what
    /// came after.
    table_cache: Option<TableSnapshot>,
    /// An Iceberg sink's field ids, resolved on its first write.
    plan: Option<WritePlan>,
    finished: bool,
}

impl SinkState {
    /// Add `batch` (split by `partition_by` when set) to the open object(s)
    /// and encode. On error every partition touched by this call is rolled back.
    fn accept(
        &mut self,
        shared: &SinkShared,
        batch: &RecordBatch,
    ) -> Result<Vec<String>, SaciError> {
        let slices = split_batch_by_partitions(
            batch,
            &shared.partition_by,
            shared.include_partition_columns,
        )?;
        let mut touched = Vec::with_capacity(slices.len());
        self.in_flight.clear();

        for (dir, pairs, sub) in slices {
            let rows = sub.num_rows();
            let open = self
                .open
                .entry(dir.clone())
                .or_insert_with(|| Pending::new(pairs));
            open.push(sub.clone());
            self.in_flight.push((dir.clone(), rows));
            touched.push(dir.clone());

            let encoded = match &mut open.encoder {
                Some(encoder) => encoder.writer.write_batch(&sub),
                None => shared
                    .encode(&open.batches, self.plan.as_ref())
                    .map(|encoder| {
                        open.encoder = Some(encoder);
                    }),
            };
            if let Err(e) = encoded {
                self.take_back();
                return Err(e);
            }
        }
        Ok(touched)
    }

    /// Take back the batches added by the `write_batch` call in flight.
    fn take_back(&mut self) {
        if self.in_flight.is_empty() {
            return;
        }
        let entries = std::mem::take(&mut self.in_flight);
        for (dir, rows) in entries {
            let remove_slot = if let Some(open) = self.open.get_mut(&dir) {
                open.batches.pop();
                open.rows = open.rows.saturating_sub(rows);
                open.encoder = None;
                open.sealed_bytes = 0;
                open.batches.is_empty() && !open.attempted
            } else {
                false
            };
            if remove_slot {
                self.open.remove(&dir);
            }
        }
    }

    /// Whether a pending object has grown to twice a flush threshold: past that
    /// a failing partition stops being deferred and fails the call.
    fn part_over_cap(&self, flush: &Flush) -> bool {
        self.open.values().any(|o| {
            (flush.max_rows > 0 && o.rows >= flush.max_rows.saturating_mul(2))
                || (flush.max_bytes > 0 && o.encoded_bytes() >= flush.max_bytes.saturating_mul(2))
        })
    }
}

/// The object being accumulated for one partition: every accepted batch since
/// the last upload that answered `Ok`.
struct Pending {
    partition_pairs: Vec<(String, Option<String>)>,
    batches: Vec<RecordBatch>,
    rows: usize,
    encoder: Option<Encoder>,
    opened_at: DateTime<Utc>,
    started_at: DateTime<Utc>,
    attempted: bool,
    /// The encoded size when a flush last took the encoder: a failed upload
    /// leaves no encoder, but the object is still that big, and `max_bytes`
    /// backpressure must keep seeing it.
    sealed_bytes: usize,
    /// The sequence number the first upload attempt named the key with. An
    /// upload that landed but reported failure is overwritten by the retry only
    /// if the retry names the same key, however many other objects went up in
    /// between.
    attempt_seq: Option<u64>,
}

impl Pending {
    fn new(partition_pairs: Vec<(String, Option<String>)>) -> Self {
        let now = Utc::now();
        Self {
            partition_pairs,
            batches: Vec::new(),
            rows: 0,
            encoder: None,
            opened_at: now,
            started_at: now,
            attempted: false,
            sealed_bytes: 0,
            attempt_seq: None,
        }
    }

    /// Encoded bytes held: the live encoder's, else what the last flush sealed.
    fn encoded_bytes(&self) -> usize {
        self.encoder
            .as_ref()
            .map_or(self.sealed_bytes, |e| e.buffer.len())
    }

    fn push(&mut self, batch: RecordBatch) {
        if self.batches.is_empty() {
            let now = Utc::now();
            self.started_at = now;
            if !self.attempted {
                self.opened_at = now;
            }
        }
        self.rows += batch.num_rows();
        self.batches.push(batch);
    }
}

/// S3 [`Sink`]. The codec encodes; this type owns the object client, the
/// open object and the `flush.max_age_ms` ticker task.
///
/// Batches accumulate in the open object, in memory, until a flush threshold
/// fires or `finish` runs. They are held twice while pending: as the batches
/// themselves (the record of what was accepted, which a failed upload re-encodes
/// from) and as the encoder's bytes (which `flush.max_bytes` measures). A sink
/// dropped without `finish` loses the rows in the open object: an unflushed
/// object is not durable, and the source it drained has already advanced.
///
/// A failed upload loses nothing the caller was told succeeded; see the
/// module's failure semantics.
///
/// # Example
///
/// ```rust,no_run
/// use std::sync::Arc;
///
/// use arrow_schema::Schema;
/// use saci::connector::s3::{ConnectionConfig, Flush, S3Sink, S3SinkConfig};
/// use saci::codec::csv::CsvCodec;
///
/// let config = S3SinkConfig {
///     connection: ConnectionConfig {
///         bucket: "orders".to_string(),
///         endpoint: Some("http://127.0.0.1:9000".to_string()),
///         access_key_id: Some("key".to_string()),
///         secret_access_key: Some("secret".to_string()),
///         allow_http: true,
///         ..Default::default()
///     },
///     prefix: "out".to_string(),
///     suffix: ".csv".to_string(),
///     flush: Flush::default(),
///     compression: Default::default(),
///     partition_by: Vec::new(),
///     include_partition_columns: true,
///     table_format: None,
/// };
/// let sink = S3Sink::new(config, Arc::new(Schema::empty()), Arc::new(CsvCodec::new()))
///     .unwrap();
/// ```
pub struct S3Sink {
    shared: Arc<SinkShared>,
    state: Arc<tokio::sync::Mutex<SinkState>>,
    /// Spawned by the first `write_batch` when `flush.max_age_ms > 0`, aborted
    /// by `finish` and by `Drop`.
    ticker: Option<tokio::task::JoinHandle<()>>,
}

impl S3Sink {
    /// Synchronous and opens no connection, matching `KafkaSource::new`: the
    /// first request happens inside `write_batch`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when connection, `partition_by`,
    /// or `table_format` settings are invalid. No request is made.
    pub fn new(
        config: S3SinkConfig,
        schema: Arc<Schema>,
        codec: Arc<dyn Codec>,
    ) -> Result<Self, SaciError> {
        for col in &config.partition_by {
            if schema.index_of(col).is_err() {
                return Err(SaciError::configuration(format!(
                    "S3Sink: partition_by column '{col}' does not exist in declared schema"
                )));
            }
        }
        if let Some(tf) = &config.table_format {
            let compression_active = config
                .compression
                .resolve(Some(&config.suffix), None)
                .is_some();
            tf.validate_for_sink(
                "S3Sink",
                codec.format(),
                compression_active,
                config.include_partition_columns,
                &schema,
                &config.partition_by,
            )?;
        }
        let store = config.connection.build_store("S3Sink")?;
        Ok(Self::from_store(store, config, schema, codec))
    }

    /// Build over an existing object client; `config.connection` is not
    /// consulted.
    pub(crate) fn from_store(
        store: Arc<dyn ObjectStore>,
        config: S3SinkConfig,
        schema: Arc<Schema>,
        codec: Arc<dyn Codec>,
    ) -> Self {
        let table_uri = config.connection.table_uri(&config.prefix);
        Self {
            shared: Arc::new(SinkShared {
                store,
                prefix: config.prefix,
                table_uri,
                suffix: config.suffix,
                flush: config.flush,
                codec,
                schema,
                compression: config.compression,
                partition_by: config.partition_by,
                include_partition_columns: config.include_partition_columns,
                table_format: config.table_format,
            }),
            state: Arc::new(tokio::sync::Mutex::new(SinkState {
                open: BTreeMap::new(),
                seq: 0,
                in_flight: Vec::new(),
                deferred: None,
                staged_table_files: Vec::new(),
                table_cache: None,
                plan: None,
                finished: false,
            })),
            ticker: None,
        }
    }

    fn ensure_ticker(&mut self) {
        if self.ticker.is_none() && self.shared.flush.max_age_ms > 0 {
            let period =
                std::time::Duration::from_millis((self.shared.flush.max_age_ms / 4).max(50));
            let max_age = chrono::Duration::milliseconds(self.shared.flush.max_age_ms as i64);
            let weak = Arc::downgrade(&self.state);
            let shared = Arc::clone(&self.shared);
            self.ticker = Some(tokio::spawn(async move {
                let mut tick = tokio::time::interval(period);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tick.tick().await;
                    let Some(state) = weak.upgrade() else { return };
                    let mut state = state.lock().await;
                    if state.finished {
                        return;
                    }
                    state.take_back();
                    let now = Utc::now();
                    let due_dirs: Vec<String> = state
                        .open
                        .iter()
                        .filter(|(_, o)| o.rows > 0 && now - o.started_at >= max_age)
                        .map(|(dir, _)| dir.clone())
                        .collect();
                    for dir in due_dirs {
                        if let Err(e) = flush_partition_locked(&shared, &mut state, &dir).await {
                            #[cfg(feature = "tracing")]
                            tracing::warn!(error = %e, "S3Sink: timed flush failed");
                            #[cfg(not(feature = "tracing"))]
                            let _ = e;
                        }
                    }
                }
            }));
        }
    }
}

impl Drop for S3Sink {
    fn drop(&mut self) {
        if let Some(ticker) = self.ticker.take() {
            ticker.abort();
        }
    }
}

#[async_trait]
impl Sink for S3Sink {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.shared.schema)
    }

    async fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
        self.ensure_ticker();
        let mut state = self.state.lock().await;
        if state.finished {
            return Err(SaciError::generic(
                "S3Sink: write_batch called after finish",
            ));
        }
        state.take_back();
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let flush = &self.shared.flush;
        // A failure deferred by an earlier call is dropped now unless a pending
        // object has grown to twice a flush threshold; the objects that failed
        // are retried below either way.
        if let Some(error) = state.deferred.take()
            && state.part_over_cap(flush)
        {
            return Err(error);
        }
        if state.plan.is_none()
            && let Some(tf) = &self.shared.table_format
            && tf.kind == TableFormatKind::Iceberg
        {
            let storage = self.shared.storage();
            state.plan =
                resolve_write_plan(&storage, tf, &self.shared.schema, &self.shared.partition_by)
                    .await?;
        }
        let touched = state.accept(&self.shared, batch)?;
        // Every pending object that is due, not only the ones this batch
        // touched: one that failed earlier is retried by the next write.
        let mut due_dirs: Vec<String> = state
            .open
            .iter()
            .filter(|(_, o)| {
                o.rows > 0
                    && ((flush.max_rows > 0 && o.rows >= flush.max_rows)
                        || (flush.max_bytes > 0 && o.encoded_bytes() >= flush.max_bytes))
            })
            .map(|(dir, _)| dir.clone())
            .collect();
        // Healthy objects first, in the order this batch reached them; objects
        // that already failed go last, so a persistently failing partition
        // never stops the others from landing.
        due_dirs.sort_by_key(|dir| {
            (
                state.open.get(dir).is_some_and(|o| o.attempted),
                touched.iter().position(|t| t == dir).unwrap_or(usize::MAX),
            )
        });
        let mut persisted = false;
        for dir in due_dirs {
            match flush_partition_locked(&self.shared, &mut state, &dir).await {
                Ok(landed) => persisted |= landed,
                // Nothing of this call is uploaded yet: take its slices back out
                // and let the caller re-drive the whole batch.
                Err(e) if !persisted => {
                    state.take_back();
                    return Err(e);
                }
                // Another partition of this batch landed. Failing the call would
                // have the caller upload those rows again, so the failed
                // partition stays pending and the next write, the ticker or
                // `finish` retries it.
                Err(e) => {
                    #[cfg(feature = "tracing")]
                    tracing::warn!(error = %e, partition = %dir, "S3Sink: upload failed; its rows stay pending");
                    state.deferred = Some(e);
                }
            }
        }
        state.in_flight.clear();
        Ok(())
    }

    async fn finish(&mut self) -> Result<(), SaciError> {
        if let Some(ticker) = self.ticker.take() {
            ticker.abort();
        }
        let mut state = self.state.lock().await;
        state.take_back();
        state.deferred = None;
        let dirs: Vec<String> = state.open.keys().cloned().collect();
        let mut first_error = None;
        for dir in dirs {
            if let Err(e) = flush_partition_locked(&self.shared, &mut state, &dir).await {
                first_error.get_or_insert(e);
            }
        }
        if let Some(e) = first_error {
            return Err(e);
        }
        if let Some(tf) = &self.shared.table_format
            && !state.staged_table_files.is_empty()
        {
            let storage = self.shared.storage();
            let state = &mut *state;
            commit_table_write(
                &storage,
                tf,
                &self.shared.codec,
                self.shared.compression,
                &self.shared.schema,
                &self.shared.partition_by,
                &mut state.staged_table_files,
                &self.shared.suffix,
                &mut state.table_cache,
                state.plan.as_ref(),
            )
            .await?;
        }
        state.finished = true;
        Ok(())
    }

    fn pending_rows(&self) -> Option<usize> {
        match self.state.try_lock() {
            Ok(state) => {
                let open_rows: usize = state.open.values().map(|o| o.rows).sum();
                let staged_rows: usize = state
                    .staged_table_files
                    .iter()
                    .map(StagedTableFile::buffered_rows)
                    .sum();
                if state.open.is_empty() && staged_rows == 0 {
                    None
                } else {
                    Some(open_rows + staged_rows)
                }
            }
            Err(_) => None,
        }
    }
}

/// Upload one pending object. `Ok(true)` when it is now an object (or staged
/// merge rows); the object stays pending when this fails.
async fn flush_partition_locked(
    shared: &SinkShared,
    state: &mut SinkState,
    dir: &str,
) -> Result<bool, SaciError> {
    let is_merge = shared
        .table_format
        .as_ref()
        .is_some_and(|tf| tf.write_mode == TableWriteMode::Merge);
    let Some(open) = state.open.get_mut(dir) else {
        return Ok(false);
    };
    if open.rows == 0 {
        return Ok(false);
    }
    if is_merge {
        // A merge applies its rows when the table commits.
        let Some(taken) = state.open.remove(dir) else {
            return Ok(false);
        };
        let Some(first) = taken.batches.first() else {
            return Ok(false);
        };
        state.staged_table_files.push(StagedTableFile::Rows {
            partition_values: taken.partition_pairs.into_iter().collect(),
            schema: first.schema(),
            batches: taken.batches,
        });
        return Ok(true);
    }

    // The key is pinned at the first attempt: an upload that landed but
    // reported failure must be overwritten by the retry, not joined by a
    // second object under the next sequence number.
    let seq = *open.attempt_seq.get_or_insert(state.seq);
    open.attempted = true;
    let key = crate::connector::s3::key::partitioned_object_key(
        &shared.prefix,
        dir,
        &shared.suffix,
        open.opened_at,
        seq,
    )?;
    let stem = key.filename().unwrap_or_default();
    let rel = if dir.is_empty() {
        stem.to_string()
    } else {
        format!("{dir}/{stem}")
    };
    open.sealed_bytes = open.encoded_bytes();
    let encoder = open.encoder.take();
    let batches = open.batches.clone();
    let batch_schema = batches[0].schema();
    let rows = open.rows;
    let partition_values: BTreeMap<String, Option<String>> =
        open.partition_pairs.iter().cloned().collect();
    let table = shared.table_format.is_some();
    let (codec, default_schema, compression) = (
        Arc::clone(&shared.codec),
        Arc::clone(&shared.schema),
        shared.compression,
    );
    let plan = state.plan.clone();
    let key_text = key.to_string();
    let (bytes, entry) = blocking(move || {
        let raw = match encoder {
            Some(encoder) => encoder.finish()?,
            None => encode_batches(&codec, &default_schema, &batches, plan.as_ref())?.finish()?,
        };
        let bytes = compress_bytes(raw, compression, Some(&key_text))?;
        let entry =
            table.then(|| compute_file_stats(&batches, rel, bytes.len() as u64, partition_values));
        Ok((bytes, entry))
    })
    .await?;
    let byte_count = bytes.len();
    shared
        .store
        .put(&key, PutPayload::from(bytes))
        .await
        .map_err(|e| SaciError::generic(format!("S3Sink: put {key}: {e}")))?;

    state.open.remove(dir);
    state.seq = state.seq.max(seq + 1);
    if let Some(entry) = entry {
        state.staged_table_files.push(StagedTableFile::Written {
            entry,
            schema: batch_schema,
        });
    }
    #[cfg(feature = "tracing")]
    tracing::info!(key = %key, rows, bytes = byte_count, "S3Sink: object uploaded");
    #[cfg(not(feature = "tracing"))]
    let _ = (key, rows, byte_count);
    Ok(true)
}

#[cfg(all(test, feature = "codec-csv"))]
mod tests {
    use std::io::Write;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    use crate::codec::csv::CsvCodec;

    use super::*;

    use crate::connector::s3::ConnectionConfig;
    use std::collections::VecDeque;
    use std::fmt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Mutex, PoisonError};
    use std::time::Duration;

    use crate::codec::{BatchWriter, Codec};
    use futures_util::TryStreamExt as _;
    use futures_util::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
        PutMultipartOptions, PutOptions, PutResult,
    };

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]))
    }

    fn batch(rows: u32) -> RecordBatch {
        let id: ArrayRef = Arc::new(Int64Array::from_iter_values(0..i64::from(rows)));
        let name: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..rows).map(|i| format!("row-{i}")),
        ));
        RecordBatch::try_new(schema(), vec![id, name]).expect("batch builds")
    }

    fn config() -> S3SinkConfig {
        S3SinkConfig {
            connection: ConnectionConfig {
                bucket: "test".to_string(),
                endpoint: Some("http://127.0.0.1:1".to_string()),
                allow_http: true,
                ..Default::default()
            },
            prefix: String::new(),
            suffix: String::new(),
            flush: Flush::default(),
            compression: FileCompression::None,
            partition_by: Vec::new(),
            include_partition_columns: true,
            table_format: None,
        }
    }

    #[test]
    fn the_shared_buffer_accumulates_and_take_empties_it() {
        let mut buffer = SharedBuffer::default();
        buffer.write_all(b"abc").expect("write");
        buffer.write_all(b"def").expect("write");
        assert_eq!(buffer.len(), 6);
        assert_eq!(buffer.take(), b"abcdef");
        assert_eq!(buffer.len(), 0);
    }

    #[tokio::test]
    async fn write_batch_after_finish_is_the_exact_error() {
        let mut sink = S3Sink::new(config(), schema(), Arc::new(CsvCodec::new())).expect("builds");
        sink.finish()
            .await
            .expect("finish on a fresh sink is a no-op");
        let err = sink
            .write_batch(&batch(1))
            .await
            .expect_err("write after finish");
        assert_eq!(err.message(), "S3Sink: write_batch called after finish");
    }

    #[tokio::test]
    async fn finish_on_a_never_written_sink_issues_no_request() {
        // The endpoint is unreachable; any request would fail the test.
        let mut sink = S3Sink::new(config(), schema(), Arc::new(CsvCodec::new())).expect("builds");
        sink.finish().await.expect("finish issues no request");
        sink.finish().await.expect("finish is idempotent");
    }

    /// What the next `put` does instead of storing the object and answering.
    #[derive(Clone, Copy, Debug)]
    enum Put {
        /// Store nothing, answer with an error.
        Fail,
        /// Store the object, then answer with an error: the upload landed and
        /// the caller was told it did not.
        LostAck,
        /// Never answer.
        Hang,
        /// Store the object and answer.
        Ok,
    }

    /// An in-memory store whose uploads follow a script, one step per `put`;
    /// once the script is empty every upload succeeds.
    #[derive(Debug)]
    struct FlakyStore {
        inner: InMemory,
        script: Mutex<VecDeque<Put>>,
        /// Every upload whose key contains this text fails.
        fail_containing: Mutex<Option<String>>,
        puts: AtomicUsize,
    }

    impl FlakyStore {
        fn new(script: &[Put]) -> Arc<Self> {
            Arc::new(Self {
                inner: InMemory::new(),
                script: Mutex::new(script.iter().copied().collect()),
                fail_containing: Mutex::new(None),
                puts: AtomicUsize::new(0),
            })
        }

        fn puts(&self) -> usize {
            self.puts.load(Ordering::SeqCst)
        }

        fn fail_puts_containing(&self, needle: &str) {
            *self
                .fail_containing
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(needle.to_string());
        }

        /// Every stored object, in key order, as `(key, body)`.
        async fn objects(&self) -> Vec<(String, String)> {
            let mut metas: Vec<ObjectMeta> = self.inner.list(None).try_collect().await.unwrap();
            metas.sort_by(|a, b| a.location.cmp(&b.location));
            let mut out = Vec::new();
            for meta in metas {
                let bytes = self.inner.get(&meta.location).await.unwrap().bytes().await;
                out.push((
                    meta.location.to_string(),
                    String::from_utf8(bytes.unwrap().to_vec()).unwrap(),
                ));
            }
            out
        }

        /// Every stored object, in key order, as `(key, body bytes)`.
        async fn objects_raw(&self) -> Vec<(String, Vec<u8>)> {
            let mut metas: Vec<ObjectMeta> = self.inner.list(None).try_collect().await.unwrap();
            metas.sort_by(|a, b| a.location.cmp(&b.location));
            let mut out = Vec::new();
            for meta in metas {
                let bytes = self.inner.get(&meta.location).await.unwrap().bytes().await;
                out.push((meta.location.to_string(), bytes.unwrap().to_vec()));
            }
            out
        }
    }

    impl fmt::Display for FlakyStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("FlakyStore")
        }
    }

    fn injected() -> object_store::Error {
        object_store::Error::Generic {
            store: "FlakyStore",
            source: "injected failure".into(),
        }
    }

    #[async_trait]
    impl ObjectStore for FlakyStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.puts.fetch_add(1, Ordering::SeqCst);
            if let Some(needle) = self
                .fail_containing
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_deref()
                && location.as_ref().contains(needle)
            {
                return Err(injected());
            }
            let step = self
                .script
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop_front();
            match step {
                None | Some(Put::Ok) => self.inner.put_opts(location, payload, opts).await,
                Some(Put::Fail) => Err(injected()),
                Some(Put::LostAck) => {
                    self.inner.put_opts(location, payload, opts).await?;
                    Err(injected())
                }
                Some(Put::Hang) => std::future::pending().await,
            }
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// Writes each row's `id` on its own line. A batch holding id 99 writes
    /// half a line and then fails, which is what a mid-batch encode error
    /// leaves behind.
    struct LineCodec;

    struct LineWriter(Box<dyn Write + Send>);

    impl BatchWriter for LineWriter {
        fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id column");
            for id in ids.iter().flatten() {
                if id == 99 {
                    self.0.write_all(b"99-par").expect("in-memory write");
                    return Err(SaciError::generic("encode failed mid-batch"));
                }
                writeln!(self.0, "{id}").expect("in-memory write");
            }
            Ok(())
        }

        fn finish(self: Box<Self>) -> Result<(), SaciError> {
            Ok(())
        }
    }

    impl Codec for LineCodec {
        fn format(&self) -> &'static str {
            "lines"
        }

        fn open_writer(
            &self,
            output: Box<dyn Write + Send>,
            _schema: Arc<Schema>,
        ) -> Result<Box<dyn BatchWriter>, SaciError> {
            Ok(Box::new(LineWriter(output)))
        }
    }

    fn ids(ids: &[i64]) -> RecordBatch {
        let id: ArrayRef = Arc::new(Int64Array::from(ids.to_vec()));
        let name: ArrayRef = Arc::new(StringArray::from_iter_values(ids.iter().map(|_| "r")));
        RecordBatch::try_new(schema(), vec![id, name]).expect("batch builds")
    }

    fn flush(max_rows: usize) -> Flush {
        Flush {
            max_rows,
            max_bytes: 0,
            max_age_ms: 0,
        }
    }

    fn sink_over(store: &Arc<FlakyStore>, flush: Flush, codec: Arc<dyn Codec>) -> S3Sink {
        let mut config = config();
        config.flush = flush;
        S3Sink::from_store(store.clone(), config, schema(), codec)
    }

    fn lines() -> Arc<dyn Codec> {
        Arc::new(LineCodec)
    }

    #[tokio::test]
    async fn a_failed_upload_does_not_keep_the_batch_that_triggered_it() {
        let store = FlakyStore::new(&[Put::Fail]);
        let mut sink = sink_over(&store, flush(2), lines());
        sink.write_batch(&ids(&[1])).await.expect("buffered");

        sink.write_batch(&ids(&[2]))
            .await
            .expect_err("the upload fails");
        assert_eq!(sink.pending_rows(), Some(1), "only the accepted row stays");

        sink.finish().await.expect("the retry uploads");
        let objects = store.objects().await;
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].1, "1\n", "the failed call's row is not written");
    }

    #[tokio::test]
    async fn rows_accepted_before_a_failed_upload_are_uploaded_by_the_retry() {
        let store = FlakyStore::new(&[Put::Fail]);
        let mut sink = sink_over(&store, flush(2), lines());
        sink.write_batch(&ids(&[1])).await.expect("buffered");
        sink.write_batch(&ids(&[2]))
            .await
            .expect_err("the upload fails");

        // The service's retry wrapper re-drives the same batch.
        sink.write_batch(&ids(&[2])).await.expect("the retry lands");
        sink.finish().await.expect("nothing left");
        let objects = store.objects().await;
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].1, "1\n2\n");
    }

    #[tokio::test]
    async fn a_failed_finish_keeps_every_row() {
        let store = FlakyStore::new(&[Put::Fail]);
        let mut sink = sink_over(&store, flush(0), lines());
        sink.write_batch(&ids(&[1])).await.expect("buffered");
        sink.write_batch(&ids(&[2])).await.expect("buffered");

        sink.finish().await.expect_err("the upload fails");
        assert_eq!(sink.pending_rows(), Some(2));
        sink.finish().await.expect("the retry uploads");
        let objects = store.objects().await;
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].1, "1\n2\n");
    }

    #[tokio::test]
    async fn a_failed_upload_leaves_no_gap_in_the_keys() {
        let store = FlakyStore::new(&[Put::Fail]);
        let mut sink = sink_over(&store, flush(1), lines());
        sink.write_batch(&ids(&[1])).await.expect_err("fails");
        sink.write_batch(&ids(&[1])).await.expect("retry lands");
        sink.write_batch(&ids(&[2])).await.expect("next object");
        sink.finish().await.expect("finish");

        let objects = store.objects().await;
        let keys: Vec<&str> = objects.iter().map(|(key, _)| key.as_str()).collect();
        assert_eq!(keys.len(), 2, "{keys:?}");
        assert!(keys[0].ends_with("-000000"), "{keys:?}");
        assert!(keys[1].ends_with("-000001"), "{keys:?}");
        assert_eq!(objects[0].1, "1\n");
        assert_eq!(objects[1].1, "2\n");
    }

    #[tokio::test]
    async fn an_upload_that_landed_but_reported_failure_is_overwritten_by_the_retry() {
        let store = FlakyStore::new(&[Put::LostAck]);
        let mut sink = sink_over(&store, flush(1), lines());
        sink.write_batch(&ids(&[1]))
            .await
            .expect_err("the answer is lost");
        sink.write_batch(&ids(&[1])).await.expect("retry lands");
        sink.finish().await.expect("finish");

        let objects = store.objects().await;
        assert_eq!(objects.len(), 1, "same key, so one object: {objects:?}");
        assert_eq!(objects[0].1, "1\n");
    }

    #[tokio::test]
    async fn a_write_dropped_inside_its_upload_is_taken_back_by_the_next_call() {
        let store = FlakyStore::new(&[Put::Hang]);
        let mut sink = sink_over(&store, flush(2), lines());
        sink.write_batch(&ids(&[1])).await.expect("buffered");
        let dropped =
            tokio::time::timeout(Duration::from_millis(50), sink.write_batch(&ids(&[2]))).await;
        assert!(dropped.is_err(), "the upload never answers");

        // The caller re-drives its batch: it is written once, with the row an
        // earlier call had accepted.
        sink.write_batch(&ids(&[2])).await.expect("re-driven");
        sink.finish().await.expect("finish");
        let objects = store.objects().await;
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].1, "1\n2\n");
    }

    #[tokio::test]
    async fn a_finish_dropped_inside_its_upload_keeps_every_row() {
        let store = FlakyStore::new(&[Put::Hang]);
        let mut sink = sink_over(&store, flush(0), lines());
        sink.write_batch(&ids(&[1])).await.expect("buffered");
        sink.write_batch(&ids(&[2])).await.expect("buffered");
        let dropped = tokio::time::timeout(Duration::from_millis(50), sink.finish()).await;
        assert!(dropped.is_err(), "the upload never answers");

        sink.finish().await.expect("finish again");
        let objects = store.objects().await;
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].1, "1\n2\n");
    }

    #[tokio::test]
    async fn a_failed_timed_upload_keeps_the_rows_for_the_next_tick() {
        let store = FlakyStore::new(&[Put::Fail]);
        let flush = Flush {
            max_rows: 0,
            max_bytes: 0,
            max_age_ms: 100,
        };
        let mut sink = sink_over(&store, flush, lines());
        sink.write_batch(&ids(&[1])).await.expect("buffered");

        let mut objects = Vec::new();
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            objects = store.objects().await;
            if !objects.is_empty() {
                break;
            }
        }
        assert!(store.puts() >= 2, "the ticker retried: {}", store.puts());
        assert_eq!(objects.len(), 1, "a later tick uploads the row");
        assert_eq!(objects[0].1, "1\n");
        sink.finish().await.expect("finish");
    }

    #[tokio::test]
    async fn an_encode_failure_leaves_no_half_written_batch_behind() {
        let store = FlakyStore::new(&[]);
        let mut sink = sink_over(&store, flush(0), lines());
        sink.write_batch(&ids(&[1])).await.expect("buffered");
        sink.write_batch(&ids(&[2, 99]))
            .await
            .expect_err("the encoder fails partway");
        assert_eq!(sink.pending_rows(), Some(1));

        sink.write_batch(&ids(&[2, 3])).await.expect("re-driven");
        sink.finish().await.expect("finish");
        let objects = store.objects().await;
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].1, "1\n2\n3\n");
    }

    #[cfg(feature = "codec-parquet")]
    #[tokio::test]
    async fn s3_hive_partitioning_and_delta_round_trip() {
        use crate::codec::parquet::ParquetCodec;
        use crate::connector::s3::{S3Source, S3SourceConfig};
        use crate::connector::table_format::{
            TableFormatKind, TableFormatSinkConfig, TableFormatSourceConfig,
        };
        use crate::io::Source;

        let store = FlakyStore::new(&[]);
        let part_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
        ]));
        let codec: Arc<dyn Codec> = Arc::new(ParquetCodec::new());
        let sink_cfg = S3SinkConfig {
            connection: ConnectionConfig {
                bucket: "test".to_string(),
                ..Default::default()
            },
            prefix: "lake".to_string(),
            suffix: ".parquet".to_string(),
            flush: Flush::default(),
            compression: FileCompression::None,
            partition_by: vec!["region".to_string()],
            include_partition_columns: false,
            table_format: Some(TableFormatSinkConfig {
                kind: TableFormatKind::Delta,
                write_mode: TableWriteMode::Append,
                merge_keys: Vec::new(),
                schema_evolution: false,
                compact_min_files: None,
                compact_target_bytes: 134_217_728,
                max_commit_retries: 5,
            }),
        };
        let mut sink = S3Sink::from_store(
            store.clone(),
            sink_cfg,
            Arc::clone(&part_schema),
            Arc::clone(&codec),
        );
        let b = RecordBatch::try_new(
            Arc::clone(&part_schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["us", "eu", "us"])),
            ],
        )
        .expect("batch");
        sink.write_batch(&b).await.expect("write");
        assert_eq!(sink.pending_rows(), Some(3));
        sink.finish().await.expect("finish");

        let src_cfg = S3SourceConfig {
            connection: ConnectionConfig {
                bucket: "test".to_string(),
                ..Default::default()
            },
            prefix: "lake".to_string(),
            schema_from: crate::connector::SchemaFrom::Config,
            hive_partitioning: true,
            partition_filter: Some("region = 'us'".to_string()),
            table_format: Some(TableFormatSourceConfig {
                kind: TableFormatKind::Delta,
                version: None,
                timestamp_as_of: None,
                schema_evolution: false,
            }),
            ..Default::default()
        };
        let mut source = S3Source::from_store(store, src_cfg, part_schema, codec).expect("src");
        let mut rows = 0;
        while let Some(rb) = source.next_batch().await.expect("next") {
            rows += rb.num_rows();
            let reg = rb
                .column_by_name("region")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..rb.num_rows() {
                assert_eq!(reg.value(i), "us");
            }
        }
        assert_eq!(rows, 2);
    }

    #[cfg(feature = "codec-parquet")]
    #[tokio::test]
    async fn failed_finish_preserves_staged_lakehouse_commit_for_retry() {
        use crate::codec::parquet::ParquetCodec;
        use crate::connector::table_format::{
            LoadScope, ObjectTableStorage, TableFormatKind, TableFormatSinkConfig, load_snapshot,
        };

        let store = FlakyStore::new(&[Put::Fail]);
        let sink_cfg = S3SinkConfig {
            connection: ConnectionConfig {
                bucket: "test".to_string(),
                ..Default::default()
            },
            prefix: "lake_retry".to_string(),
            suffix: ".parquet".to_string(),
            flush: Flush::default(),
            compression: FileCompression::None,
            partition_by: Vec::new(),
            include_partition_columns: true,
            table_format: Some(TableFormatSinkConfig {
                kind: TableFormatKind::Delta,
                write_mode: TableWriteMode::Merge,
                merge_keys: vec!["id".to_string()],
                schema_evolution: false,
                compact_min_files: None,
                compact_target_bytes: 134_217_728,
                max_commit_retries: 2,
            }),
        };
        let mut sink = S3Sink::from_store(
            store.clone(),
            sink_cfg,
            schema(),
            Arc::new(ParquetCodec::new()),
        );
        sink.write_batch(&batch(2)).await.expect("staged in memory");
        assert_eq!(sink.pending_rows(), Some(2));
        sink.finish()
            .await
            .expect_err("first finish fails on Put::Fail");
        assert_eq!(sink.pending_rows(), Some(2));

        // Retrying finish after the failure commits the preserved staged table files.
        sink.finish().await.expect("retry finish succeeds");
        let storage = ObjectTableStorage::new(
            store,
            Path::from("lake_retry"),
            "s3://test/lake_retry".to_string(),
        );
        let snap = load_snapshot(
            &storage,
            TableFormatKind::Delta,
            None,
            None,
            LoadScope::Files(None),
            None,
        )
        .await
        .expect("snapshot");
        assert_eq!(snap.version, Some(0));
        assert_eq!(snap.files.iter().map(|f| f.num_records).sum::<u64>(), 2);
    }

    #[tokio::test]
    async fn s3_hive_source_extracts_partitions_included_in_prefix() {
        use crate::connector::s3::{S3Source, S3SourceConfig};
        use crate::io::Source;

        let store = FlakyStore::new(&[]);
        let part_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
        ]));
        let codec: Arc<dyn Codec> = Arc::new(CsvCodec::new());
        let sink_cfg = S3SinkConfig {
            connection: ConnectionConfig {
                bucket: "test".to_string(),
                ..Default::default()
            },
            prefix: "lake".to_string(),
            suffix: ".csv".to_string(),
            flush: Flush::default(),
            compression: FileCompression::None,
            partition_by: vec!["region".to_string()],
            include_partition_columns: false,
            table_format: None,
        };
        let mut sink = S3Sink::from_store(
            store.clone(),
            sink_cfg,
            Arc::clone(&part_schema),
            Arc::clone(&codec),
        );
        let b = RecordBatch::try_new(
            Arc::clone(&part_schema),
            vec![
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(StringArray::from(vec!["us", "eu"])),
            ],
        )
        .unwrap();
        sink.write_batch(&b).await.unwrap();
        sink.finish().await.unwrap();

        // Scope prefix directly to `lake/region=us`: region must still be extracted
        let src_cfg = S3SourceConfig {
            connection: ConnectionConfig {
                bucket: "test".to_string(),
                ..Default::default()
            },
            prefix: "lake/region=us".to_string(),
            schema_from: crate::connector::SchemaFrom::Config,
            compression: FileCompression::None,
            hive_partitioning: true,
            partition_filter: None,
            table_format: None,
            ..Default::default()
        };
        let mut source = S3Source::from_store(store, src_cfg, part_schema, codec).unwrap();
        let out = source.next_batch().await.unwrap().expect("one batch");
        assert_eq!(out.num_rows(), 1);
        let regs = out
            .column_by_name("region")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(regs.value(0), "us");
    }

    #[tokio::test]
    async fn zstd_compressed_hive_objects_round_trip_through_auto_decompression() {
        use crate::connector::s3::{S3Source, S3SourceConfig};
        use crate::io::Source;

        let store = FlakyStore::new(&[]);
        let part_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
        ]));
        let codec: Arc<dyn Codec> = Arc::new(CsvCodec::new());
        let sink_cfg = S3SinkConfig {
            connection: ConnectionConfig {
                bucket: "test".to_string(),
                ..Default::default()
            },
            prefix: "lake".to_string(),
            suffix: ".csv.zst".to_string(),
            flush: Flush::default(),
            compression: FileCompression::Zstd,
            partition_by: vec!["region".to_string()],
            include_partition_columns: false,
            table_format: None,
        };
        let mut sink = S3Sink::from_store(
            store.clone(),
            sink_cfg,
            Arc::clone(&part_schema),
            Arc::clone(&codec),
        );
        let b = RecordBatch::try_new(
            Arc::clone(&part_schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["us", "eu", "us"])),
            ],
        )
        .unwrap();
        sink.write_batch(&b).await.unwrap();
        sink.finish().await.unwrap();
        for (key, body) in store.objects_raw().await {
            assert!(key.ends_with(".csv.zst"), "{key}");
            assert_eq!(
                &body[..4],
                [0x28, 0xb5, 0x2f, 0xfd],
                "{key} is a zstd frame"
            );
        }

        let src_cfg = S3SourceConfig {
            connection: ConnectionConfig {
                bucket: "test".to_string(),
                ..Default::default()
            },
            prefix: "lake".to_string(),
            schema_from: crate::connector::SchemaFrom::Config,
            compression: FileCompression::Auto,
            hive_partitioning: true,
            partition_filter: Some("region = 'us'".to_string()),
            ..Default::default()
        };
        let mut source = S3Source::from_store(store, src_cfg, part_schema, codec).unwrap();
        let mut ids = Vec::new();
        while let Some(rb) = source.next_batch().await.unwrap() {
            let col = rb
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            ids.extend(col.iter().flatten());
        }
        assert_eq!(ids, [1, 3]);
    }

    #[tokio::test]
    async fn s3_hive_csv_reads_when_include_partition_columns_is_true() {
        use crate::connector::s3::{S3Source, S3SourceConfig};
        use crate::io::Source;

        let store = FlakyStore::new(&[]);
        let part_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
        ]));
        let codec: Arc<dyn Codec> = Arc::new(CsvCodec::new());
        let sink_cfg = S3SinkConfig {
            connection: ConnectionConfig {
                bucket: "test".to_string(),
                ..Default::default()
            },
            prefix: "lake_inc".to_string(),
            suffix: ".csv".to_string(),
            flush: Flush::default(),
            compression: FileCompression::None,
            partition_by: vec!["region".to_string()],
            include_partition_columns: true,
            table_format: None,
        };
        let mut sink = S3Sink::from_store(
            store.clone(),
            sink_cfg,
            Arc::clone(&part_schema),
            Arc::clone(&codec),
        );
        let b = RecordBatch::try_new(
            Arc::clone(&part_schema),
            vec![
                Arc::new(Int64Array::from(vec![7, 8])),
                Arc::new(StringArray::from(vec!["us", "eu"])),
            ],
        )
        .unwrap();
        sink.write_batch(&b).await.unwrap();
        sink.finish().await.unwrap();

        let src_cfg = S3SourceConfig {
            connection: ConnectionConfig {
                bucket: "test".to_string(),
                ..Default::default()
            },
            prefix: "lake_inc".to_string(),
            schema_from: crate::connector::SchemaFrom::Config,
            compression: FileCompression::None,
            hive_partitioning: true,
            partition_filter: Some("region = 'eu'".to_string()),
            table_format: None,
            ..Default::default()
        };
        let mut source = S3Source::from_store(store, src_cfg, part_schema, codec).unwrap();
        let out = source.next_batch().await.unwrap().expect("one batch");
        assert_eq!(out.num_rows(), 1);
        assert_eq!(
            out.column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            8
        );
    }

    fn region_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
        ]))
    }

    fn regions(rows: &[(i64, &str)]) -> RecordBatch {
        let id: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0)));
        let region: ArrayRef = Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1)));
        RecordBatch::try_new(region_schema(), vec![id, region]).expect("batch builds")
    }

    fn partitioned_sink(store: &Arc<FlakyStore>, max_rows: usize) -> S3Sink {
        let mut config = config();
        config.flush = flush(max_rows);
        config.partition_by = vec!["region".to_string()];
        S3Sink::from_store(store.clone(), config, region_schema(), lines())
    }

    #[tokio::test]
    async fn lost_ack_retry_overwrites_after_other_partition_uploads() {
        let store = FlakyStore::new(&[Put::LostAck]);
        let mut sink = partitioned_sink(&store, 1);
        sink.write_batch(&regions(&[(1, "a")]))
            .await
            .expect_err("the answer for region a is lost");
        sink.write_batch(&regions(&[(2, "b")]))
            .await
            .expect("region b uploads and advances the sequence");
        sink.write_batch(&regions(&[(1, "a")]))
            .await
            .expect("region a is re-driven");
        sink.finish().await.expect("finish");

        let objects = store.objects().await;
        let in_a: Vec<_> = objects
            .iter()
            .filter(|(key, _)| key.contains("region=a"))
            .collect();
        assert_eq!(
            in_a.len(),
            1,
            "the retry overwrote the landed upload: {objects:?}"
        );
    }

    #[tokio::test]
    async fn batch_spanning_two_partitions_is_not_duplicated_after_partial_failure() {
        let store = FlakyStore::new(&[Put::Ok, Put::Fail]);
        let mut sink = partitioned_sink(&store, 1);
        sink.write_batch(&regions(&[(1, "a"), (2, "b")]))
            .await
            .expect("region a landed, so the batch is accepted");
        sink.finish().await.expect("finish uploads region b");

        let objects = store.objects().await;
        let rows: usize = objects.iter().map(|(_, body)| body.lines().count()).sum();
        assert_eq!(rows, 2, "each row is written once: {objects:?}");
    }

    #[tokio::test]
    async fn persistent_partition_failure_surfaces_past_the_cap() {
        let store = FlakyStore::new(&[]);
        store.fail_puts_containing("region=a");
        let mut sink = partitioned_sink(&store, 2);
        let rows = [(1, "b"), (2, "b"), (3, "a"), (4, "a")];
        sink.write_batch(&regions(&rows))
            .await
            .expect("one slice landed");
        sink.write_batch(&regions(&rows))
            .await
            .expect("still under the cap");
        let err = sink
            .write_batch(&regions(&rows))
            .await
            .expect_err("region a is at twice max_rows");
        assert!(err.message().contains("injected failure"), "{err}");
    }

    #[tokio::test]
    async fn max_bytes_backpressure_still_sees_an_object_whose_upload_failed() {
        let store = FlakyStore::new(&[]);
        store.fail_puts_containing("region=a");
        let mut config = config();
        config.flush = Flush {
            max_rows: 0,
            max_bytes: 4,
            max_age_ms: 0,
        };
        config.partition_by = vec!["region".to_string()];
        let mut sink = S3Sink::from_store(store.clone(), config, region_schema(), lines());
        // Two ids of two bytes each ("3\n", "4\n") per partition and call.
        let rows = [(1, "b"), (2, "b"), (3, "a"), (4, "a")];
        sink.write_batch(&regions(&rows))
            .await
            .expect("region b landed");
        sink.write_batch(&regions(&rows))
            .await
            .expect("under twice max_bytes");
        // A failed upload leaves no encoder; the 8 bytes region a holds still count.
        let err = sink
            .write_batch(&regions(&rows))
            .await
            .expect_err("region a holds twice max_bytes");
        assert!(err.message().contains("injected failure"), "{err}");
    }

    #[tokio::test]
    async fn a_failing_partition_is_retried_after_the_healthy_ones_and_stays_quiet() {
        // Call 1: a fails alone. Call 2: b lands, then a fails. Call 3: both land.
        let store = FlakyStore::new(&[Put::Fail, Put::Ok, Put::Fail]);
        let mut sink = partitioned_sink(&store, 1);
        sink.write_batch(&regions(&[(1, "a")]))
            .await
            .expect_err("nothing of this call landed");
        sink.write_batch(&regions(&[(1, "a"), (2, "b")]))
            .await
            .expect("b is retried before a, lands, and defers a's failure");
        assert_eq!(sink.pending_rows(), Some(1), "a's row is still pending");
        sink.write_batch(&regions(&[(3, "b")]))
            .await
            .expect("the deferred failure stays quiet below twice max_rows");
        assert_eq!(sink.pending_rows(), None, "a was retried and landed");
        sink.finish().await.expect("finish");

        let objects = store.objects().await;
        let body = |region: &str| -> Vec<String> {
            objects
                .iter()
                .filter(|(key, _)| key.contains(&format!("region={region}")))
                .map(|(_, body)| body.clone())
                .collect()
        };
        assert_eq!(body("a"), ["1\n"], "{objects:?}");
        assert_eq!(body("b"), ["2\n", "3\n"], "{objects:?}");
    }

    #[cfg(feature = "codec-parquet")]
    #[tokio::test]
    async fn table_round_trips_partition_value_with_slash_and_hash() {
        use crate::codec::parquet::ParquetCodec;
        use crate::connector::s3::{S3Source, S3SourceConfig};
        use crate::connector::table_format::{TableFormatKind, TableFormatSourceConfig};
        use crate::io::Source;

        let store = FlakyStore::new(&[]);
        let cat_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("cat", DataType::Utf8, false),
        ]));
        let codec: Arc<dyn Codec> = Arc::new(ParquetCodec::new());
        let mut sink_cfg = config();
        sink_cfg.prefix = "lake".to_string();
        sink_cfg.suffix = ".parquet".to_string();
        sink_cfg.partition_by = vec!["cat".to_string()];
        sink_cfg.include_partition_columns = false;
        sink_cfg.table_format = Some(TableFormatSinkConfig {
            kind: crate::connector::table_format::TableFormatKind::Delta,
            write_mode: TableWriteMode::Append,
            merge_keys: Vec::new(),
            schema_evolution: false,
            compact_min_files: None,
            compact_target_bytes: 134_217_728,
            max_commit_retries: 3,
        });
        let mut sink = S3Sink::from_store(
            store.clone(),
            sink_cfg,
            Arc::clone(&cat_schema),
            codec.clone(),
        );
        let batch = RecordBatch::try_new(
            Arc::clone(&cat_schema),
            vec![
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(StringArray::from(vec!["a/b#c"])),
            ],
        )
        .expect("batch");
        sink.write_batch(&batch).await.expect("write");
        sink.finish().await.expect("finish");

        for table_format in [
            Some(TableFormatSourceConfig {
                kind: TableFormatKind::Delta,
                version: None,
                timestamp_as_of: None,
                schema_evolution: false,
            }),
            None,
        ] {
            let mut src_cfg = S3SourceConfig {
                prefix: "lake".to_string(),
                hive_partitioning: true,
                table_format,
                ..Default::default()
            };
            src_cfg.schema_from = crate::connector::SchemaFrom::Config;
            let mut source = S3Source::from_store(
                store.clone(),
                src_cfg,
                Arc::clone(&cat_schema),
                codec.clone(),
            )
            .expect("source");
            let out = source.next_batch().await.expect("read").expect("one batch");
            assert_eq!(out.num_rows(), 1);
            let cats = out
                .column_by_name("cat")
                .expect("cat")
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8");
            assert_eq!(cats.value(0), "a/b#c");
        }
    }

    #[cfg(feature = "codec-parquet")]
    #[tokio::test]
    async fn iceberg_table_round_trips_through_the_s3_sink_and_source() {
        use crate::codec::parquet::ParquetCodec;
        use crate::connector::s3::{S3Source, S3SourceConfig};
        use crate::connector::table_format::{
            TableFormatKind, TableFormatSinkConfig, TableFormatSourceConfig,
        };
        use crate::io::Source;

        let store = FlakyStore::new(&[]);
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, true),
        ]));
        let codec: Arc<dyn Codec> = Arc::new(ParquetCodec::new());
        let mut sink_cfg = config();
        sink_cfg.prefix = "ice".to_string();
        sink_cfg.suffix = ".parquet".to_string();
        sink_cfg.partition_by = vec!["region".to_string()];
        sink_cfg.include_partition_columns = true;
        sink_cfg.table_format = Some(TableFormatSinkConfig {
            kind: TableFormatKind::Iceberg,
            write_mode: TableWriteMode::Append,
            merge_keys: Vec::new(),
            schema_evolution: false,
            compact_min_files: None,
            compact_target_bytes: 134_217_728,
            max_commit_retries: 3,
        });
        let mut sink = S3Sink::from_store(
            store.clone(),
            sink_cfg,
            Arc::clone(&table_schema),
            Arc::clone(&codec),
        );
        let batch = RecordBatch::try_new(
            Arc::clone(&table_schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["us", "eu", "us"])),
            ],
        )
        .expect("batch");
        sink.write_batch(&batch).await.expect("write");
        sink.finish().await.expect("finish");

        let keys: Vec<String> = store
            .objects_raw()
            .await
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert!(
            keys.contains(&"ice/metadata/v1.metadata.json".to_string()),
            "{keys:?}"
        );
        assert!(
            keys.contains(&"ice/metadata/version-hint.text".to_string()),
            "{keys:?}"
        );
        let meta: serde_json::Value = serde_json::from_slice(
            &store
                .objects_raw()
                .await
                .into_iter()
                .find(|(k, _)| k == "ice/metadata/v1.metadata.json")
                .expect("metadata")
                .1,
        )
        .expect("json");
        assert_eq!(meta["location"], "s3://test/ice");

        let mut src_cfg = S3SourceConfig {
            prefix: "ice".to_string(),
            hive_partitioning: true,
            partition_filter: Some("region = 'us'".to_string()),
            ..Default::default()
        };
        src_cfg.table_format = Some(TableFormatSourceConfig {
            kind: TableFormatKind::Iceberg,
            version: None,
            timestamp_as_of: None,
            schema_evolution: false,
        });
        let mut source = S3Source::from_store(store, src_cfg, table_schema, codec).expect("source");
        let mut ids = Vec::new();
        while let Some(out) = source.next_batch().await.expect("next") {
            let column = out
                .column_by_name("id")
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
                .expect("id");
            ids.extend(column.values().iter().copied());
        }
        ids.sort_unstable();
        assert_eq!(ids, [1, 3]);
    }
}
