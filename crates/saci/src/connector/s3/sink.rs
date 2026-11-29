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
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

use crate::codec::{BatchWriter, Codec};
use crate::connector::compression::{FileCompression, compress_bytes};
use crate::connector::partition::split_batch_by_partitions;
use crate::connector::s3::config::{Flush, S3SinkConfig};
use crate::connector::table_format::{
    ObjectTableStorage, TableFormatSinkConfig, TableWriteMode, commit_table_write,
};
use crate::error::SaciError;
use crate::io::Sink;

/// A `std::io::Write` handle onto a shared byte buffer.
///
/// `Codec::open_writer` takes ownership of the handle and
/// `BatchWriter::finish` consumes the writer, so the sink keeps a second handle
/// on the same bytes to read the finished object back out — the same trick
/// `FileSink` plays with `File::try_clone`.
#[derive(Clone, Default)]
struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

impl SharedBuffer {
    /// Encoded bytes accumulated so far.
    fn len(&self) -> usize {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).len()
    }

    /// Drain the buffer, leaving it empty for the next object.
    fn take(&self) -> Vec<u8> {
        let mut inner = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *inner)
    }
}

impl std::io::Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut inner = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        inner.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Everything both `write_batch` and the ticker read. Immutable after
/// construction, so it needs no lock.
struct SinkShared {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    suffix: String,
    flush: Flush,
    codec: Arc<dyn Codec>,
    schema: Arc<Schema>,
    compression: FileCompression,
    partition_by: Vec<String>,
    include_partition_columns: bool,
    table_format: Option<TableFormatSinkConfig>,
}

impl SinkShared {
    /// A writer over a fresh buffer, holding nothing yet.
    fn open_encoder(&self, schema: Arc<Schema>) -> Result<Encoder, SaciError> {
        let buffer = SharedBuffer::default();
        let writer = self.codec.open_writer(Box::new(buffer.clone()), schema)?;
        Ok(Encoder { writer, buffer })
    }

    /// A writer holding exactly `batches`, encoded in order.
    fn encode(&self, batches: &[RecordBatch]) -> Result<Encoder, SaciError> {
        let schema = batches
            .first()
            .map_or_else(|| Arc::clone(&self.schema), |b| b.schema());
        let mut encoder = self.open_encoder(schema)?;
        for batch in batches {
            encoder.writer.write_batch(batch)?;
        }
        Ok(encoder)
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
    /// Staged files/batches awaiting a lakehouse table commit on `finish`.
    staged_table_files: Vec<crate::connector::table_format::StagedTableFile>,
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
                None => shared.encode(&open.batches).map(|encoder| {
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
                open.batches.is_empty() && !open.attempted
            } else {
                false
            };
            if remove_slot {
                self.open.remove(&dir);
            }
        }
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
        }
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
            tf.validate("S3Sink")?;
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
        Self {
            shared: Arc::new(SinkShared {
                store,
                prefix: config.prefix,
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
                staged_table_files: Vec::new(),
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
        let touched = state.accept(&self.shared, batch)?;
        let flush = &self.shared.flush;
        let due_dirs: Vec<String> = touched
            .into_iter()
            .filter(|dir| {
                state.open.get(dir).is_some_and(|o| {
                    (flush.max_rows > 0 && o.rows >= flush.max_rows)
                        || (flush.max_bytes > 0
                            && o.encoder
                                .as_ref()
                                .is_some_and(|e| e.buffer.len() >= flush.max_bytes))
                })
            })
            .collect();
        for dir in due_dirs {
            if let Err(e) = flush_partition_locked(&self.shared, &mut state, &dir).await {
                state.take_back();
                return Err(e);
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
        let dirs: Vec<String> = state.open.keys().cloned().collect();
        for dir in dirs {
            flush_partition_locked(&self.shared, &mut state, &dir).await?;
        }
        if let Some(tf) = &self.shared.table_format
            && !state.staged_table_files.is_empty()
        {
            let storage = ObjectTableStorage::new(
                Arc::clone(&self.shared.store),
                object_store::path::Path::from(self.shared.prefix.as_str()),
            );
            let effective_schema = crate::connector::partition::full_table_schema(
                &state.staged_table_files[0].3[0].schema(),
                &self.shared.schema,
                &self.shared.partition_by,
            );
            commit_table_write(
                &storage,
                tf,
                &self.shared.codec,
                self.shared.compression,
                &effective_schema,
                &self.shared.partition_by,
                state.staged_table_files.clone(),
                &self.shared.suffix,
            )
            .await?;
            state.staged_table_files.clear();
        }
        state.finished = true;
        Ok(())
    }

    fn pending_rows(&self) -> Option<usize> {
        match self.state.try_lock() {
            Ok(state) => {
                let open_rows: usize = state.open.values().map(|o| o.rows).sum();
                let staged_merge_rows: usize = if self
                    .shared
                    .table_format
                    .as_ref()
                    .is_some_and(|tf| tf.write_mode == TableWriteMode::Merge)
                {
                    state
                        .staged_table_files
                        .iter()
                        .flat_map(|(_, _, _, batches)| batches.iter().map(RecordBatch::num_rows))
                        .sum()
                } else {
                    0
                };
                if state.open.is_empty() && staged_merge_rows == 0 {
                    None
                } else {
                    Some(open_rows + staged_merge_rows)
                }
            }
            Err(_) => None,
        }
    }
}

async fn flush_partition_locked(
    shared: &SinkShared,
    state: &mut SinkState,
    dir: &str,
) -> Result<(), SaciError> {
    let Some(open) = state.open.get_mut(dir) else {
        return Ok(());
    };
    if open.rows == 0 {
        return Ok(());
    }

    let is_merge = shared
        .table_format
        .as_ref()
        .is_some_and(|tf| tf.write_mode == TableWriteMode::Merge);
    if is_merge {
        let taken = state.open.remove(dir).expect("present");
        let part_map: BTreeMap<String, Option<String>> =
            taken.partition_pairs.into_iter().collect();
        state
            .staged_table_files
            .push((dir.to_string(), 0, part_map, taken.batches));
        return Ok(());
    }

    let raw_bytes = match open.encoder.take() {
        Some(encoder) => encoder.finish()?,
        None => shared.encode(&open.batches)?.finish()?,
    };
    let rows = open.rows;
    let key = crate::connector::s3::key::partitioned_object_key(
        &shared.prefix,
        dir,
        &shared.suffix,
        open.opened_at,
        state.seq,
    );
    let bytes = compress_bytes(&raw_bytes, shared.compression, Some(key.as_ref()))?;
    let byte_count = bytes.len();
    open.attempted = true;
    shared
        .store
        .put(&key, PutPayload::from(bytes))
        .await
        .map_err(|e| SaciError::generic(format!("S3Sink: put {key}: {e}")))?;

    let taken = state.open.remove(dir).expect("present");
    if shared.table_format.is_some() {
        let pfx = shared.prefix.trim_matches('/');
        let full = key.as_ref();
        let rel = if pfx.is_empty() {
            full.to_string()
        } else if full == pfx {
            String::new()
        } else if let Some(rest) = full.strip_prefix(pfx).and_then(|r| r.strip_prefix('/')) {
            rest.to_string()
        } else {
            full.to_string()
        };
        let part_map: BTreeMap<String, Option<String>> =
            taken.partition_pairs.into_iter().collect();
        state
            .staged_table_files
            .push((rel, byte_count as u64, part_map, taken.batches));
    }

    state.seq += 1;
    #[cfg(feature = "tracing")]
    tracing::info!(key = %key, rows, bytes = byte_count, "S3Sink: object uploaded");
    #[cfg(not(feature = "tracing"))]
    let _ = (key, rows, byte_count);
    Ok(())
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
    }

    /// An in-memory store whose uploads follow a script, one step per `put`;
    /// once the script is empty every upload succeeds.
    #[derive(Debug)]
    struct FlakyStore {
        inner: InMemory,
        script: Mutex<VecDeque<Put>>,
        puts: AtomicUsize,
    }

    impl FlakyStore {
        fn new(script: &[Put]) -> Arc<Self> {
            Arc::new(Self {
                inner: InMemory::new(),
                script: Mutex::new(script.iter().copied().collect()),
                puts: AtomicUsize::new(0),
            })
        }

        fn puts(&self) -> usize {
            self.puts.load(Ordering::SeqCst)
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
            let step = self
                .script
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop_front();
            match step {
                None => self.inner.put_opts(location, payload, opts).await,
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

    #[tokio::test]
    async fn s3_hive_partitioning_compression_and_delta_round_trip() {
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
            table_format: Some(TableFormatSinkConfig {
                kind: TableFormatKind::Delta,
                write_mode: TableWriteMode::Append,
                merge_keys: Vec::new(),
                schema_evolution: false,
                compact_min_files: None,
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
            compression: FileCompression::Auto,
            hive_partitioning: true,
            partition_filter: Some("region = 'us'".to_string()),
            table_format: Some(TableFormatSourceConfig {
                kind: TableFormatKind::Delta,
                version: None,
                timestamp_as_of: None,
                schema_evolution: false,
            }),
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

    #[tokio::test]
    async fn failed_finish_preserves_staged_lakehouse_commit_for_retry() {
        use crate::connector::table_format::{
            ObjectTableStorage, TableFormatKind, TableFormatSinkConfig, load_snapshot,
        };

        let store = FlakyStore::new(&[Put::Fail]);
        let sink_cfg = S3SinkConfig {
            connection: ConnectionConfig {
                bucket: "test".to_string(),
                ..Default::default()
            },
            prefix: "lake_retry".to_string(),
            suffix: ".csv".to_string(),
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
                max_commit_retries: 2,
            }),
        };
        let mut sink =
            S3Sink::from_store(store.clone(), sink_cfg, schema(), Arc::new(CsvCodec::new()));
        sink.write_batch(&batch(2)).await.expect("staged in memory");
        assert_eq!(sink.pending_rows(), Some(2));
        sink.finish()
            .await
            .expect_err("first finish fails on Put::Fail");
        assert_eq!(sink.pending_rows(), Some(2));

        // Retrying finish after the failure commits the preserved staged table files.
        sink.finish().await.expect("retry finish succeeds");
        let storage = ObjectTableStorage::new(store, Path::from("lake_retry"));
        let snap = load_snapshot(&storage, TableFormatKind::Delta, None, None)
            .await
            .expect("snapshot");
        assert_eq!(snap.version, Some(0));
        assert_eq!(snap.files.iter().map(|f| f.num_records).sum::<usize>(), 2);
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
}
