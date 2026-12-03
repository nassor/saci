//! [`FileSink`]: a local file written through a codec.
//!
//! # A batch lands once or not at all
//!
//! [`Sink::write_batch`] is retried by the service's `RetryingSink` and may be
//! dropped mid-call, so a call that returns an error, or never returns, must
//! leave the file as it found it. Before each batch the sink records the
//! file's length and how many bytes its writer has put in the file so far.
//! After the writer has encoded the batch and flushed it to the handle, the
//! sink syncs; if the write, the flush or the sync fails the file is cut back
//! to the recorded length, which removes both a whole batch that was written
//! but not synced and a half-written record.
//!
//! The cut is not enough on its own, because the writer's buffers and state
//! may hold part of that batch, or (a CSV header, an Avro or Arrow IPC
//! preamble, a Parquet row group) the writer may believe bytes are in the file
//! that the cut removed. So the writer is discarded and:
//!
//! - when no batch had landed yet, the file is cut back to where the batch
//!   started and a new writer is opened, which is the state the first call
//!   started from, whatever the format. That holds because no format here
//!   writes its header or magic number at open; a writer that did would
//!   repeat it, so the sink refuses instead;
//! - when earlier batches are in the file and the format is
//!   [`restartable`](crate::codec::BatchWriter::restartable) (ndjson, csv
//!   without a header), a new writer carries on after them;
//! - otherwise (csv with a header, avro, arrow-ipc, parquet) the sink cuts the
//!   file back to the last whole batch and refuses every later call with an
//!   error saying so, because a retry could only duplicate or corrupt.
//!
//! The recovery runs at the top of the next call when a dropped future or a
//! failed cut-back left it undone, so the same rule covers cancellation.
//!
//! # Other writers
//!
//! The writer's handle is opened in append mode, so another process may append
//! to the same file and its bytes land intact between batches. The cut goes
//! through a second handle opened for writing without `append`, because
//! Windows withholds the right to shorten a file from an append-only handle.
//! A cut would also remove bytes another process appended after ours, so the
//! sink counts what its writer put in the file and cuts only when the file is
//! exactly as long as that count says. When it is not, the sink leaves the
//! file alone and refuses every later call.

use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use async_trait::async_trait;
use chrono::{DateTime, Utc};

use crate::codec::{BatchWriter, Codec};
use crate::connector::compression::{FileCompression, compress_file};
use crate::connector::file::FileSinkConfig;
use crate::connector::file::config::FileRotateConfig;
use crate::connector::partition::split_batch_by_partitions;
use crate::connector::table_format::{
    DataFileEntry, LocalTableStorage, StagedTableFile, TableFormatKind, TableFormatSinkConfig,
    TableSnapshot, TableWriteMode, WritePlan, blocking, commit_table_write, compute_file_stats,
    resolve_write_plan,
};
use crate::error::SaciError;
use crate::io::Sink;

/// Local-file [`Sink`]. The codec encodes; this type owns the file
/// handle(s), rotation, Hive partitioning, compression, and lakehouse commits.
pub struct FileSink {
    mode: SinkMode,
    /// Test hook: how many of the next `sync_data` calls fail.
    #[cfg(test)]
    fail_syncs: u32,
    /// Test hook: how many of the next cut-backs fail.
    #[cfg(test)]
    fail_cuts: u32,
}

enum SinkMode {
    Single(Box<SingleFileSink>),
    Multi(Box<MultiFileSink>),
}

struct SingleFileSink {
    writer: Option<Box<dyn BatchWriter>>,
    /// The append-mode handle every writer writes through, as clones. `None`
    /// once the sink has finished.
    append: Option<std::fs::File>,
    /// A second handle on the same file, opened for writing without `append`.
    /// It measures and shortens the file and syncs each batch after the
    /// writer's flush; the writer never sees it.
    file: Option<std::fs::File>,
    /// Bytes the writers have put in the file, whether or not a cut later
    /// removed them. Counted by [`Counting`].
    written: Arc<AtomicU64>,
    /// `written` when the current writer opened: what it wrote before its
    /// first batch is its preamble.
    writer_base: u64,
    codec: Arc<dyn Codec>,
    schema: Arc<Schema>,
    path: PathBuf,
    /// Whether any batch has fully landed since the sink opened.
    committed: bool,
    /// A batch that started and was neither completed nor taken back out.
    pending: Option<Pending>,
    /// Why the sink accepts no more batches, once recovery found no way to
    /// carry on.
    refused: Option<String>,
}

struct OpenPart {
    partition_pairs: Vec<(String, Option<String>)>,
    batches: Vec<RecordBatch>,
    rows: usize,
    approx_bytes: usize,
    opened_at: DateTime<Utc>,
    /// The sequence number the first flush attempt named the file with. A flush
    /// that was cut short may have left that file behind, so the next attempt
    /// writes the same name and replaces it rather than adding a second copy.
    attempt_seq: Option<u64>,
}

struct MultiFileSink {
    base_path: PathBuf,
    single_target_file: bool,
    codec: Arc<dyn Codec>,
    schema: Arc<Schema>,
    compression: FileCompression,
    partition_by: Vec<String>,
    include_partition_columns: bool,
    rotate: FileRotateConfig,
    table_format: Option<TableFormatSinkConfig>,
    open_parts: HashMap<String, OpenPart>,
    seq: u64,
    /// `(partition dir, rows, bytes)` the call in flight added, so a failed or
    /// dropped call can take exactly its own slices back out.
    in_flight: Vec<(String, usize, usize)>,
    /// A flush that failed after another partition of the same call had
    /// landed: the rows stay pending and the call succeeded.
    deferred: Option<SaciError>,
    staged_table_files: Vec<StagedTableFile>,
    /// The table as the last commit left it, so the next one replays only what
    /// came after.
    table_cache: Option<TableSnapshot>,
    /// An Iceberg sink's field ids, resolved on its first write.
    plan: Option<WritePlan>,
    finished: bool,
}

/// What a batch started from, and what to do about it. The plan is fixed the
/// first time recovery looks at the writer, so a cut that fails and is retried
/// on the next call still follows it.
#[derive(Clone, Copy)]
struct Pending {
    /// The file's length when the batch started.
    len: u64,
    /// `written` when the batch started.
    written: u64,
    plan: Option<Plan>,
}

#[derive(Clone, Copy)]
struct Plan {
    /// Length to cut the file back to.
    target: u64,
    /// Whether a new writer opens afterwards; if not, the sink refuses.
    reopen: bool,
}

/// The handle given to a codec: counts the bytes that reach the file.
struct Counting {
    file: std::fs::File,
    written: Arc<AtomicU64>,
}

impl Write for Counting {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.file.write(buf)?;
        self.written.fetch_add(n as u64, Ordering::SeqCst);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

impl FileSink {
    /// Open `config.path` and hand the handle to `codec`.
    ///
    /// With `config.truncate` unset the file is opened for appending: it is
    /// created when it is missing, and no existing byte is removed, so every
    /// batch lands after what is already there. A container format with a
    /// footer, `parquet` and `avro`, cannot be appended to a non-empty file
    /// and stay readable, so those want `truncate` or a path of their own.
    ///
    /// When `partition_by`, `rotate`, `table_format`, or `compression` are
    /// configured, rows route into partitioned/rotating/compressed files and
    /// optionally commit an atomic Delta Lake or Apache Iceberg transaction at
    /// `finish`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Generic`] when the file cannot be opened or
    /// created, or [`SaciError::Configuration`] on invalid partitioning or
    /// table format configuration.
    pub fn new(
        config: FileSinkConfig,
        schema: Arc<Schema>,
        codec: Arc<dyn Codec>,
    ) -> Result<Self, SaciError> {
        let FileSinkConfig {
            path,
            truncate,
            compression,
            partition_by,
            include_partition_columns,
            rotate,
            table_format,
        } = config;

        let path_hint = path.to_string_lossy();
        let has_active_compression = compression.resolve(Some(&path_hint), None).is_some();
        let is_multi = !partition_by.is_empty()
            || rotate.is_some()
            || table_format.is_some()
            || has_active_compression;

        if !is_multi {
            let single = if truncate {
                SingleFileSink::open_with(
                    &path,
                    std::fs::OpenOptions::new()
                        .create(true)
                        .write(true)
                        .truncate(true),
                    |path, e| SaciError::generic(format!("FileSink: cannot create {path:?}: {e}")),
                    codec,
                    schema,
                )?
            } else {
                SingleFileSink::open_with(
                    &path,
                    std::fs::OpenOptions::new().create(true).write(true),
                    |path, e| {
                        SaciError::generic(format!(
                            "FileSink: cannot open {path:?} for append: {e}"
                        ))
                    },
                    codec,
                    schema,
                )?
            };
            return Ok(Self {
                mode: SinkMode::Single(Box::new(single)),
                #[cfg(test)]
                fail_syncs: 0,
                #[cfg(test)]
                fail_cuts: 0,
            });
        }

        for col in &partition_by {
            if schema.index_of(col).is_err() {
                return Err(SaciError::configuration(format!(
                    "FileSink: partition_by column '{col}' does not exist in declared schema"
                )));
            }
        }

        let single_target_file =
            partition_by.is_empty() && rotate.is_none() && table_format.is_none();
        if single_target_file && has_active_compression && !truncate {
            return Err(SaciError::configuration(
                "FileSink: compression on a single file replaces it when the sink finishes; set truncate=#true, or use partition_by or rotate to append",
            ));
        }
        if single_target_file && truncate && path.exists() {
            std::fs::OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(&path)
                .map_err(|e| {
                    SaciError::generic(format!("FileSink: cannot truncate {path:?}: {e}"))
                })?;
        }
        // Only a single target file flushes once, at finish.
        let rotate = rotate.unwrap_or_else(|| {
            if single_target_file {
                FileRotateConfig {
                    max_rows: 0,
                    max_bytes: 0,
                    max_age_ms: 0,
                    ..FileRotateConfig::default()
                }
            } else {
                FileRotateConfig::default()
            }
        });
        let rotate = if rotate.suffix.is_empty() {
            FileRotateConfig {
                suffix: default_suffix_for(&codec, compression),
                ..rotate
            }
        } else {
            rotate
        };
        if let Some(tf) = &table_format {
            let compression_active =
                has_active_compression || compression.resolve(Some(&rotate.suffix), None).is_some();
            tf.validate_for_sink(
                "FileSink",
                codec.format(),
                compression_active,
                include_partition_columns,
                &schema,
                &partition_by,
            )?;
        }

        Ok(Self {
            mode: SinkMode::Multi(Box::new(MultiFileSink {
                base_path: path,
                single_target_file,
                codec,
                schema,
                compression,
                partition_by,
                include_partition_columns,
                rotate,
                table_format,
                open_parts: HashMap::new(),
                seq: 0,
                in_flight: Vec::new(),
                deferred: None,
                staged_table_files: Vec::new(),
                table_cache: None,
                plan: None,
                finished: false,
            })),
            #[cfg(test)]
            fail_syncs: 0,
            #[cfg(test)]
            fail_cuts: 0,
        })
    }

    #[cfg(test)]
    #[allow(dead_code)] // used by the tests that run with a codec feature
    fn single_mut(&mut self) -> &mut SingleFileSink {
        match &mut self.mode {
            SinkMode::Single(s) => s,
            SinkMode::Multi(_) => panic!("expected SingleFileSink in test"),
        }
    }

    #[cfg(test)]
    #[allow(dead_code)] // used by the tests that run with a codec feature
    fn begin(&mut self) -> Result<(), SaciError> {
        match &mut self.mode {
            SinkMode::Single(s) => s.begin(&mut self.fail_cuts),
            SinkMode::Multi(_) => panic!("expected SingleFileSink in test"),
        }
    }

    #[cfg(test)]
    #[allow(dead_code)] // used by the tests that run with a codec feature
    fn encode(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
        match &mut self.mode {
            SinkMode::Single(s) => s.encode(batch, &mut self.fail_syncs),
            SinkMode::Multi(_) => panic!("expected SingleFileSink in test"),
        }
    }
}

fn default_suffix_for(codec: &Arc<dyn Codec>, compression: FileCompression) -> String {
    let base = match codec.format() {
        "parquet" => ".parquet",
        "csv" => ".csv",
        "ndjson" => ".ndjson",
        "avro" => ".avro",
        "arrow-ipc" => ".arrow",
        _ => "",
    };
    match compression.extension() {
        Some(ext) => format!("{base}.{ext}"),
        None => base.to_string(),
    }
}

impl SingleFileSink {
    fn open_with(
        path: &Path,
        options: &std::fs::OpenOptions,
        on_open_error: fn(&Path, &std::io::Error) -> SaciError,
        codec: Arc<dyn Codec>,
        schema: Arc<Schema>,
    ) -> Result<Self, SaciError> {
        let file = options.open(path).map_err(|e| on_open_error(path, &e))?;
        let append = std::fs::OpenOptions::new()
            .append(true)
            .open(path)
            .map_err(|e| on_open_error(path, &e))?;
        let mut sink = Self {
            writer: None,
            append: Some(append),
            file: Some(file),
            written: Arc::new(AtomicU64::new(0)),
            writer_base: 0,
            codec,
            schema,
            path: path.to_path_buf(),
            committed: false,
            pending: None,
            refused: None,
        };
        sink.writer = Some(sink.open_writer()?);
        Ok(sink)
    }

    /// A new writer over a clone of the append handle.
    fn open_writer(&mut self) -> Result<Box<dyn BatchWriter>, SaciError> {
        let file = self
            .append
            .as_ref()
            .ok_or_else(|| SaciError::generic("FileSink: write_batch called after finish"))?
            .try_clone()
            .map_err(|e| {
                SaciError::generic(format!(
                    "FileSink: cannot clone handle for {:?}: {e}",
                    self.path
                ))
            })?;
        self.writer_base = self.written.load(Ordering::SeqCst);
        self.codec.open_writer(
            Box::new(Counting {
                file,
                written: Arc::clone(&self.written),
            }),
            Arc::clone(&self.schema),
        )
    }

    fn handle(&self) -> Result<&std::fs::File, SaciError> {
        self.file
            .as_ref()
            .ok_or_else(|| SaciError::generic("FileSink: write_batch called after finish"))
    }

    fn len(&self) -> Result<u64, SaciError> {
        self.handle()?
            .metadata()
            .map(|meta| meta.len())
            .map_err(|e| {
                SaciError::generic(format!("FileSink: cannot measure {:?}: {e}", self.path))
            })
    }

    fn sync_data(&mut self, fail_syncs: &mut u32) -> Result<(), SaciError> {
        if *fail_syncs > 0 {
            *fail_syncs -= 1;
            return Err(SaciError::generic("FileSink: sync failed: injected"));
        }
        #[cfg(not(test))]
        let _ = fail_syncs;
        self.handle()?
            .sync_data()
            .map_err(|e| SaciError::generic(format!("FileSink: sync failed: {e}")))
    }

    /// Shorten the file to `len` through the non-append handle.
    fn cut_to(&mut self, len: u64, fail_cuts: &mut u32) -> std::io::Result<()> {
        if *fail_cuts > 0 {
            *fail_cuts -= 1;
            return Err(std::io::Error::other("injected cut failure"));
        }
        #[cfg(not(test))]
        let _ = fail_cuts;
        self.file
            .as_ref()
            .ok_or_else(|| std::io::Error::other("the sink has finished"))?
            .set_len(len)
    }

    fn recover(&mut self, fail_cuts: &mut u32) -> Result<(), SaciError> {
        let Some(mut pending) = self.pending else {
            return Ok(());
        };
        let plan = match pending.plan {
            Some(plan) => plan,
            None => {
                let plan = self.plan(&pending);
                pending.plan = Some(plan);
                self.pending = Some(pending);
                plan
            }
        };
        drop(self.writer.take());
        let expected = pending.len + (self.written.load(Ordering::SeqCst) - pending.written);
        if self.len()? != expected {
            self.refused = Some(format!(
                "another writer appended to {:?} while a batch was in flight, so the failed \
                 batch was left in place rather than cut away with their bytes; it cannot be \
                 retried and this sink takes no more batches",
                self.path
            ));
            self.pending = None;
            return Ok(());
        }
        self.cut_to(plan.target, fail_cuts).map_err(|e| {
            SaciError::generic(format!(
                "FileSink: cannot take the failed batch back out of {:?}: {e}",
                self.path
            ))
        })?;
        if plan.reopen {
            self.writer = Some(self.open_writer()?);
        } else {
            self.refused = Some(format!(
                "the failed batch was taken back out of {:?}, but the {} writer cannot resume \
                 in the middle of a file, so it cannot be retried and this sink takes no more \
                 batches",
                self.path,
                self.codec.format()
            ));
        }
        self.pending = None;
        Ok(())
    }

    fn plan(&self, pending: &Pending) -> Plan {
        if self.committed {
            Plan {
                target: pending.len,
                reopen: self.writer.as_ref().is_some_and(|w| w.restartable()),
            }
        } else {
            Plan {
                target: pending.len,
                reopen: pending.written == self.writer_base,
            }
        }
    }

    fn begin(&mut self, fail_cuts: &mut u32) -> Result<(), SaciError> {
        self.handle()?;
        self.recover(fail_cuts)?;
        match &self.refused {
            Some(why) => Err(SaciError::generic(format!("FileSink: {why}"))),
            None => Ok(()),
        }
    }

    fn encode(&mut self, batch: &RecordBatch, fail_syncs: &mut u32) -> Result<(), SaciError> {
        self.pending = Some(Pending {
            len: self.len()?,
            written: self.written.load(Ordering::SeqCst),
            plan: None,
        });
        let writer = self
            .writer
            .as_mut()
            .ok_or_else(|| SaciError::generic("FileSink: no writer"))?;
        writer.write_batch(batch)?;
        writer.flush()?;
        self.sync_data(fail_syncs)
    }

    fn write_batch(
        &mut self,
        batch: &RecordBatch,
        fail_syncs: &mut u32,
        fail_cuts: &mut u32,
    ) -> Result<(), SaciError> {
        self.begin(fail_cuts)?;
        match self.encode(batch, fail_syncs) {
            Ok(()) => {
                self.pending = None;
                self.committed = true;
                Ok(())
            }
            Err(error) => {
                self.recover(fail_cuts).map_err(|cut| {
                    SaciError::generic(format!("{error}; and the rollback failed: {cut}"))
                })?;
                Err(error)
            }
        }
    }

    fn finish(&mut self, fail_syncs: &mut u32, fail_cuts: &mut u32) -> Result<(), SaciError> {
        if self.file.is_none() {
            return Ok(());
        }
        self.begin(fail_cuts)?;
        let Some(writer) = self.writer.take() else {
            return Ok(());
        };
        let finished = writer.finish().and_then(|()| self.sync_data(fail_syncs));
        if let Err(error) = &finished {
            self.refused = Some(format!("finish failed ({error}); the output is incomplete"));
        }
        if finished.is_ok() {
            self.file = None;
            self.append = None;
        }
        finished
    }
}

fn estimate_batch_bytes(batch: &RecordBatch) -> usize {
    let rows = batch.num_rows();
    if rows == 0 {
        return 0;
    }
    let mut total = 0usize;
    for col in batch.columns() {
        if let Some(s) = col.as_any().downcast_ref::<arrow_array::StringArray>() {
            let offsets = s.value_offsets();
            total += offsets[rows].saturating_sub(offsets[0]) as usize + rows * 4;
        } else if let Some(b) = col.as_any().downcast_ref::<arrow_array::BinaryArray>() {
            let offsets = b.value_offsets();
            total += offsets[rows].saturating_sub(offsets[0]) as usize + rows * 4;
        } else if let Some(bw) = col.data_type().primitive_width() {
            total += rows * bw;
        } else {
            total += col.get_array_memory_size();
        }
    }
    total
}

/// One part flush, run off the executor: encode into a temp file in the target
/// directory, compress it when the compression is active, sync it, and move it
/// into place.
struct FlushJob {
    codec: Arc<dyn Codec>,
    schema: Arc<Schema>,
    batches: Vec<RecordBatch>,
    abs_path: PathBuf,
    rel_path: String,
    compression: FileCompression,
    /// Statistics are computed for a table commit only.
    stats_partitions: Option<BTreeMap<String, Option<String>>>,
}

impl FlushJob {
    fn run(self) -> Result<Option<DataFileEntry>, SaciError> {
        let parent = self.abs_path.parent().unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(parent).map_err(|e| {
            SaciError::generic(format!("FileSink: cannot create dir {parent:?}: {e}"))
        })?;
        let tmp = tempfile::NamedTempFile::new_in(parent)
            .map_err(|e| SaciError::generic(format!("FileSink: temp file in {parent:?}: {e}")))?;
        let io = |what: &str, e: std::io::Error| {
            SaciError::generic(format!("FileSink: {what} {:?}: {e}", self.abs_path))
        };
        let handle = tmp
            .as_file()
            .try_clone()
            .map_err(|e| io("clone handle for", e))?;
        let mut writer = self
            .codec
            .open_writer(Box::new(handle), Arc::clone(&self.schema))?;
        for batch in &self.batches {
            writer.write_batch(batch)?;
        }
        writer.finish()?;
        let tmp = match self.compression.resolve(Some(&self.rel_path), None) {
            Some(algorithm) => {
                let out = tempfile::NamedTempFile::new_in(parent).map_err(|e| {
                    SaciError::generic(format!("FileSink: temp file in {parent:?}: {e}"))
                })?;
                let mut src = tmp
                    .as_file()
                    .try_clone()
                    .map_err(|e| io("clone handle for", e))?;
                let dst = out
                    .as_file()
                    .try_clone()
                    .map_err(|e| io("clone handle for", e))?;
                compress_file(&mut src, dst, algorithm)?;
                out
            }
            None => tmp,
        };
        let size = tmp
            .as_file()
            .metadata()
            .map_err(|e| io("measure", e))?
            .len();
        tmp.as_file().sync_data().map_err(|e| io("sync", e))?;
        tmp.persist(&self.abs_path)
            .map_err(|e| io("persist", e.error))?;
        Ok(self
            .stats_partitions
            .map(|parts| compute_file_stats(&self.batches, self.rel_path, size, parts)))
    }
}

impl MultiFileSink {
    fn is_merge(&self) -> bool {
        self.table_format
            .as_ref()
            .is_some_and(|tf| tf.write_mode == TableWriteMode::Merge)
    }

    /// Whether a part has reached a rotation threshold.
    fn is_due(&self, part: &OpenPart, now: DateTime<Utc>) -> bool {
        let r = &self.rotate;
        let age =
            r.max_age_ms > 0 && (now - part.opened_at).num_milliseconds() >= r.max_age_ms as i64;
        age || (r.max_rows > 0 && part.rows >= r.max_rows)
            || (r.max_bytes > 0 && part.approx_bytes >= r.max_bytes)
    }

    /// Whether a part that cannot flush has grown to twice a threshold: past
    /// that a failing partition stops being deferred and fails the call.
    fn part_over_cap(&self) -> bool {
        let r = &self.rotate;
        self.open_parts.values().any(|p| {
            (r.max_rows > 0 && p.rows >= r.max_rows.saturating_mul(2))
                || (r.max_bytes > 0 && p.approx_bytes >= r.max_bytes.saturating_mul(2))
        })
    }

    /// Take back out the slices the call in flight added.
    fn roll_back_in_flight(&mut self) {
        for (dir, rows, bytes) in std::mem::take(&mut self.in_flight).into_iter().rev() {
            let emptied = self.open_parts.get_mut(&dir).is_some_and(|part| {
                part.batches.pop();
                part.rows = part.rows.saturating_sub(rows);
                part.approx_bytes = part.approx_bytes.saturating_sub(bytes);
                part.batches.is_empty()
            });
            if emptied {
                self.open_parts.remove(&dir);
            }
        }
    }

    /// Persist one open part as a data file. `Ok(true)` when it is now a file
    /// (or staged merge rows); the part stays open when this fails.
    async fn flush_part(&mut self, part_dir: &str) -> Result<bool, SaciError> {
        if self.is_merge() {
            // A merge applies its rows when the table commits.
            let Some(part) = self.open_parts.remove(part_dir) else {
                return Ok(false);
            };
            let Some(first) = part.batches.first() else {
                return Ok(false);
            };
            self.staged_table_files.push(StagedTableFile::Rows {
                partition_values: part.partition_pairs.into_iter().collect(),
                schema: first.schema(),
                batches: part.batches,
            });
            return Ok(true);
        }
        let Some(part) = self.open_parts.get_mut(part_dir) else {
            return Ok(false);
        };
        if part.rows == 0 {
            self.open_parts.remove(part_dir);
            return Ok(false);
        }
        let seq = *part.attempt_seq.get_or_insert(self.seq);
        let opened_at = part.opened_at;
        let batches = part.batches.clone();
        let stats_partitions = self
            .table_format
            .is_some()
            .then(|| part.partition_pairs.iter().cloned().collect());
        let batch_schema = batches[0].schema();
        let file_schema = match &self.plan {
            Some(plan) => plan.file_schema(&batch_schema)?,
            None => Arc::clone(&batch_schema),
        };

        let (abs_path, rel_path) = if self.single_target_file {
            (
                self.base_path.clone(),
                self.base_path.to_string_lossy().to_string(),
            )
        } else {
            let fname = format!(
                "{}-{}-{:06}{}",
                self.rotate.prefix,
                opened_at.format("%Y%m%dT%H%M%S%.3fZ"),
                seq,
                self.rotate.suffix
            );
            let rel = if part_dir.is_empty() {
                fname
            } else {
                format!("{part_dir}/{fname}")
            };
            let mut abs = self.base_path.clone();
            for seg in rel.split('/').filter(|s| !s.is_empty()) {
                abs.push(seg);
            }
            (abs, rel)
        };
        let job = FlushJob {
            codec: Arc::clone(&self.codec),
            schema: file_schema,
            batches,
            abs_path,
            rel_path,
            compression: self.compression,
            stats_partitions,
        };
        let entry = blocking(move || job.run()).await?;

        self.open_parts.remove(part_dir);
        self.seq = self.seq.max(seq + 1);
        if let Some(entry) = entry {
            self.staged_table_files.push(StagedTableFile::Written {
                entry,
                schema: batch_schema,
            });
        }
        Ok(true)
    }

    async fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
        if self.finished {
            return Err(SaciError::generic(
                "FileSink: write_batch called after finish",
            ));
        }
        // A call that was dropped mid-flight never told its caller the outcome,
        // so the caller re-drives that batch: take it back out first.
        self.roll_back_in_flight();
        if batch.num_rows() == 0 {
            return Ok(());
        }
        // A failure deferred by an earlier call is dropped now unless a pending
        // part has grown to twice a rotate threshold; the parts that failed are
        // retried below either way.
        if let Some(error) = self.deferred.take()
            && self.part_over_cap()
        {
            return Err(error);
        }
        if self.plan.is_none()
            && let Some(tf) = &self.table_format
            && tf.kind == TableFormatKind::Iceberg
        {
            let storage = LocalTableStorage::new(&self.base_path);
            self.plan = resolve_write_plan(&storage, tf, &self.schema, &self.partition_by).await?;
        }
        let slices =
            split_batch_by_partitions(batch, &self.partition_by, self.include_partition_columns)?;
        let now = Utc::now();
        for (dir, pairs, sub) in slices {
            let (rows, bytes) = (sub.num_rows(), estimate_batch_bytes(&sub));
            let part = self
                .open_parts
                .entry(dir.clone())
                .or_insert_with(|| OpenPart {
                    partition_pairs: pairs,
                    batches: Vec::new(),
                    rows: 0,
                    approx_bytes: 0,
                    opened_at: now,
                    attempt_seq: None,
                });
            part.rows += rows;
            part.approx_bytes += bytes;
            part.batches.push(sub);
            self.in_flight.push((dir, rows, bytes));
        }

        // Every open part is checked, not only the ones this batch touched: an
        // idle partition ages out on whichever write comes next.
        let mut due: Vec<String> = self
            .open_parts
            .iter()
            .filter(|(_, part)| self.is_due(part, now))
            .map(|(dir, _)| dir.clone())
            .collect();
        due.sort();
        let mut persisted = false;
        for dir in due {
            match self.flush_part(&dir).await {
                Ok(landed) => persisted |= landed,
                // Nothing of this call is on disk yet: take its slices back out
                // and let the caller re-drive the whole batch.
                Err(e) if !persisted => {
                    self.roll_back_in_flight();
                    return Err(e);
                }
                // Another partition of this batch landed. Failing the call would
                // have the caller write those rows again, so the failed part
                // stays pending and the next write or `finish` retries it.
                Err(e) => {
                    #[cfg(feature = "tracing")]
                    tracing::warn!(error = %e, partition = %dir, "FileSink: flush failed; its rows stay pending");
                    self.deferred = Some(e);
                }
            }
        }
        self.in_flight.clear();
        Ok(())
    }

    async fn finish(&mut self) -> Result<(), SaciError> {
        if self.finished {
            return Ok(());
        }
        self.roll_back_in_flight();
        self.deferred = None;
        let mut keys: Vec<String> = self.open_parts.keys().cloned().collect();
        keys.sort();
        let mut first_error = None;
        for key in keys {
            if let Err(e) = self.flush_part(&key).await {
                first_error.get_or_insert(e);
            }
        }
        if let Some(e) = first_error {
            return Err(e);
        }
        if let Some(tf) = &self.table_format
            && !self.staged_table_files.is_empty()
        {
            let storage = LocalTableStorage::new(&self.base_path);
            commit_table_write(
                &storage,
                tf,
                &self.codec,
                self.compression,
                &self.schema,
                &self.partition_by,
                &mut self.staged_table_files,
                &self.rotate.suffix,
                &mut self.table_cache,
                self.plan.as_ref(),
            )
            .await?;
        }
        self.finished = true;
        Ok(())
    }
}

#[async_trait]
impl Sink for FileSink {
    fn schema(&self) -> Arc<Schema> {
        match &self.mode {
            SinkMode::Single(s) => Arc::clone(&s.schema),
            SinkMode::Multi(m) => Arc::clone(&m.schema),
        }
    }

    async fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
        #[cfg(not(test))]
        let (mut fail_syncs_val, mut fail_cuts_val) = (0u32, 0u32);
        #[cfg(not(test))]
        let (fail_syncs, fail_cuts) = (&mut fail_syncs_val, &mut fail_cuts_val);
        #[cfg(test)]
        let (fail_syncs, fail_cuts) = (&mut self.fail_syncs, &mut self.fail_cuts);
        match &mut self.mode {
            SinkMode::Single(s) => s.write_batch(batch, fail_syncs, fail_cuts),
            SinkMode::Multi(m) => m.write_batch(batch).await,
        }
    }

    async fn finish(&mut self) -> Result<(), SaciError> {
        #[cfg(not(test))]
        let (mut fail_syncs_val, mut fail_cuts_val) = (0u32, 0u32);
        #[cfg(not(test))]
        let (fail_syncs, fail_cuts) = (&mut fail_syncs_val, &mut fail_cuts_val);
        #[cfg(test)]
        let (fail_syncs, fail_cuts) = (&mut self.fail_syncs, &mut self.fail_cuts);
        match &mut self.mode {
            SinkMode::Single(s) => s.finish(fail_syncs, fail_cuts),
            SinkMode::Multi(m) => m.finish().await,
        }
    }

    fn pending_rows(&self) -> Option<usize> {
        match &self.mode {
            SinkMode::Single(_) => None,
            SinkMode::Multi(m) => {
                let open_rows: usize = m.open_parts.values().map(|p| p.rows).sum();
                let staged_rows: usize = m
                    .staged_table_files
                    .iter()
                    .map(StagedTableFile::buffered_rows)
                    .sum();
                Some(open_rows + staged_rows)
            }
        }
    }
}

#[cfg(all(
    test,
    feature = "codec-csv",
    feature = "codec-ndjson",
    feature = "codec-parquet"
))]
mod tests {
    use std::io::Write;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use crate::codec::BatchWriter;
    use crate::codec::csv::CsvCodec;
    use crate::codec::ndjson::NdjsonCodec;
    use crate::codec::parquet::ParquetCodec;
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use tempfile::TempDir;

    use super::*;
    use crate::connector::file::{FileSource, FileSourceConfig, FileWatchConfig};
    use crate::io::Source;
    use arrow_array::StringArray;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    fn batch(ids: &[i64]) -> RecordBatch {
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids.to_vec()))])
            .expect("batch")
    }

    /// The handle shared between the real writer and the fault injector, so
    /// the injector can leave a half-written fragment in the file.
    #[derive(Clone)]
    struct SharedOutput(Arc<Mutex<Box<dyn Write + Send>>>);

    impl Write for SharedOutput {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("output lock").write(buf)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            self.0.lock().expect("output lock").flush()
        }
    }

    /// Wraps a real codec. The writer's `n`th `write_batch` call (counted
    /// across every writer this codec opened) writes its batch for real,
    /// then appends a half record and fails, the way a disk error part way
    /// through a batch looks from outside.
    struct Faulty {
        inner: Arc<dyn Codec>,
        fail_calls: Vec<usize>,
        calls: Arc<AtomicUsize>,
        /// A file another process appends `INTRUDER` to during each failing
        /// call, after the sink's own bytes have landed.
        intruder: Option<PathBuf>,
    }

    const INTRUDER: &[u8] = b"{\"id\":100}\n";

    impl Faulty {
        fn new(inner: Arc<dyn Codec>, fail_calls: &[usize]) -> Arc<Self> {
            Arc::new(Self {
                inner,
                fail_calls: fail_calls.to_vec(),
                calls: Arc::new(AtomicUsize::new(0)),
                intruder: None,
            })
        }

        fn with_intruder(inner: Arc<dyn Codec>, fail_calls: &[usize], path: &Path) -> Arc<Self> {
            Arc::new(Self {
                inner,
                fail_calls: fail_calls.to_vec(),
                calls: Arc::new(AtomicUsize::new(0)),
                intruder: Some(path.to_path_buf()),
            })
        }
    }

    impl Codec for Faulty {
        fn format(&self) -> &'static str {
            self.inner.format()
        }

        fn open_writer(
            &self,
            output: Box<dyn Write + Send>,
            schema: Arc<Schema>,
        ) -> Result<Box<dyn BatchWriter>, SaciError> {
            let shared = SharedOutput(Arc::new(Mutex::new(output)));
            let inner = self.inner.open_writer(Box::new(shared.clone()), schema)?;
            Ok(Box::new(FaultyWriter {
                inner,
                output: shared,
                fail_calls: self.fail_calls.clone(),
                calls: Arc::clone(&self.calls),
                intruder: self.intruder.clone(),
            }))
        }
    }

    struct FaultyWriter {
        inner: Box<dyn BatchWriter>,
        output: SharedOutput,
        fail_calls: Vec<usize>,
        calls: Arc<AtomicUsize>,
        intruder: Option<PathBuf>,
    }

    impl BatchWriter for FaultyWriter {
        fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            self.inner.write_batch(batch)?;
            if self.fail_calls.contains(&call) {
                self.inner.flush()?;
                self.output.write_all(b"{\"id\":9").expect("fragment");
                if let Some(path) = &self.intruder {
                    append_externally(path, INTRUDER);
                }
                return Err(SaciError::generic("injected write failure"));
            }
            Ok(())
        }

        fn flush(&mut self) -> Result<(), SaciError> {
            self.inner.flush()
        }

        fn restartable(&self) -> bool {
            self.inner.restartable()
        }

        fn finish(self: Box<Self>) -> Result<(), SaciError> {
            self.inner.finish()
        }
    }

    fn ndjson() -> Arc<dyn Codec> {
        Arc::new(NdjsonCodec::new().infer_max(100))
    }

    fn csv(has_headers: bool) -> Arc<dyn Codec> {
        Arc::new(CsvCodec::new().has_headers(has_headers))
    }

    /// Append to `path` the way another process would: its own handle.
    fn append_externally(path: &Path, bytes: &[u8]) {
        std::fs::OpenOptions::new()
            .append(true)
            .open(path)
            .expect("external open")
            .write_all(bytes)
            .expect("external append");
    }

    fn text(path: &Path) -> String {
        std::fs::read_to_string(path).expect("read output")
    }

    #[tokio::test]
    async fn a_failed_write_leaves_no_fragment_and_the_retry_lands_once() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("out.ndjson");
        let mut sink = FileSink::new(
            FileSinkConfig::new(&path),
            schema(),
            Faulty::new(ndjson(), &[1]),
        )
        .expect("sink");

        sink.write_batch(&batch(&[1])).await.expect("first");
        sink.write_batch(&batch(&[2]))
            .await
            .expect_err("second fails after its bytes landed");
        sink.write_batch(&batch(&[2])).await.expect("retry");
        sink.write_batch(&batch(&[3])).await.expect("third");
        sink.finish().await.expect("finish");

        assert_eq!(
            text(&path),
            "{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n",
            "the batch is in the file once and no half record remains"
        );
    }

    #[tokio::test]
    async fn a_failed_sync_takes_the_batch_back_out_before_the_retry() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("out.ndjson");
        let mut sink = FileSink::new(FileSinkConfig::new(&path), schema(), ndjson()).expect("sink");

        sink.write_batch(&batch(&[1])).await.expect("first");
        sink.fail_syncs = 1;
        sink.write_batch(&batch(&[2]))
            .await
            .expect_err("sync fails after the bytes were written");
        assert_eq!(
            text(&path),
            "{\"id\":1}\n",
            "the failed call hands back a file without its batch"
        );
        sink.write_batch(&batch(&[2])).await.expect("retry");
        sink.finish().await.expect("finish");

        assert_eq!(text(&path), "{\"id\":1}\n{\"id\":2}\n");
    }

    #[tokio::test]
    async fn a_failed_first_csv_batch_does_not_lose_or_repeat_the_header() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("out.csv");
        let mut sink = FileSink::new(
            FileSinkConfig::new(&path),
            schema(),
            Faulty::new(csv(true), &[0]),
        )
        .expect("sink");

        sink.write_batch(&batch(&[1, 2]))
            .await
            .expect_err("first batch fails after the header landed");
        sink.write_batch(&batch(&[1, 2])).await.expect("retry");
        sink.write_batch(&batch(&[3])).await.expect("second");
        sink.finish().await.expect("finish");

        assert_eq!(text(&path), "id\n1\n2\n3\n");
    }

    #[tokio::test]
    async fn a_later_batch_of_a_headed_csv_cannot_be_retried_and_says_so() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("out.csv");
        let mut sink = FileSink::new(
            FileSinkConfig::new(&path),
            schema(),
            Faulty::new(csv(true), &[1]),
        )
        .expect("sink");

        sink.write_batch(&batch(&[1])).await.expect("first");
        sink.write_batch(&batch(&[2])).await.expect_err("second");
        assert_eq!(text(&path), "id\n1\n", "only whole earlier batches remain");

        // A fresh csv writer would write the header line again; the sink
        // refuses rather than append a duplicate or a headerless run.
        let err = sink
            .write_batch(&batch(&[2]))
            .await
            .expect_err("the retry is refused");
        assert!(
            err.message().contains("cannot be retried"),
            "the refusal names the cause, got: {err}"
        );
        sink.finish().await.expect_err("finish refuses too");
        assert_eq!(text(&path), "id\n1\n");
    }

    #[tokio::test]
    async fn a_failed_first_parquet_batch_is_retried_into_a_readable_file() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("out.parquet");
        let codec = Faulty::new(Arc::new(ParquetCodec::new()), &[0]);
        let mut sink = FileSink::new(
            FileSinkConfig {
                truncate: true,
                ..FileSinkConfig::new(&path)
            },
            schema(),
            codec,
        )
        .expect("sink");

        sink.write_batch(&batch(&[1, 2]))
            .await
            .expect_err("first batch fails");
        sink.write_batch(&batch(&[1, 2])).await.expect("retry");
        sink.write_batch(&batch(&[3])).await.expect("second");
        sink.finish().await.expect("finish");

        let mut source = FileSource::new_async(
            FileSourceConfig::new(&path),
            None,
            Arc::new(ParquetCodec::new()),
        )
        .await
        .expect("parquet reads back");
        let mut ids = Vec::new();
        while let Some(rows) = source.next_batch().await.expect("read") {
            let column = rows
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
                .clone();
            ids.extend(column.iter().flatten());
        }
        assert_eq!(ids, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn a_failed_cut_back_is_retried_by_the_next_call() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("out.ndjson");
        let mut sink = FileSink::new(
            FileSinkConfig::new(&path),
            schema(),
            Faulty::new(ndjson(), &[1]),
        )
        .expect("sink");

        sink.write_batch(&batch(&[1])).await.expect("first");
        sink.fail_cuts = 1;
        let err = sink
            .write_batch(&batch(&[2]))
            .await
            .expect_err("the write fails and so does the cut");
        assert!(
            err.message().contains("rollback failed"),
            "the error says the batch is still in the file, got: {err}"
        );

        sink.write_batch(&batch(&[2]))
            .await
            .expect("the next call cuts first, then writes");
        sink.finish().await.expect("finish");

        assert_eq!(text(&path), "{\"id\":1}\n{\"id\":2}\n");
    }

    #[tokio::test]
    async fn a_dropped_call_is_undone_by_the_next_one() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("out.ndjson");
        let mut sink = FileSink::new(FileSinkConfig::new(&path), schema(), ndjson()).expect("sink");

        sink.write_batch(&batch(&[1])).await.expect("first");
        // A write_batch future dropped after its bytes landed: the call began
        // and encoded, and never settled.
        sink.begin().expect("begin");
        sink.encode(&batch(&[2])).expect("encode");
        assert_eq!(text(&path), "{\"id\":1}\n{\"id\":2}\n");

        sink.write_batch(&batch(&[2])).await.expect("redriven");
        sink.finish().await.expect("finish");

        assert_eq!(text(&path), "{\"id\":1}\n{\"id\":2}\n");
    }

    #[tokio::test]
    async fn a_dropped_call_on_an_appending_sink_keeps_the_existing_bytes() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("out.ndjson");
        std::fs::write(&path, "{\"id\":0}\n").expect("seed file");
        let mut sink = FileSink::new(FileSinkConfig::new(&path), schema(), ndjson()).expect("sink");

        sink.begin().expect("begin");
        sink.encode(&batch(&[1])).expect("encode");
        sink.write_batch(&batch(&[1])).await.expect("redriven");
        sink.finish().await.expect("finish");

        assert_eq!(text(&path), "{\"id\":0}\n{\"id\":1}\n");
    }

    #[tokio::test]
    async fn another_process_appending_between_batches_lands_intact() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("out.ndjson");
        let mut sink = FileSink::new(FileSinkConfig::new(&path), schema(), ndjson()).expect("sink");

        sink.write_batch(&batch(&[1])).await.expect("first");
        append_externally(&path, INTRUDER);
        sink.write_batch(&batch(&[2])).await.expect("second");
        sink.finish().await.expect("finish");

        assert_eq!(
            text(&path),
            "{\"id\":1}\n{\"id\":100}\n{\"id\":2}\n",
            "the writer appends after the other process's bytes instead of over them"
        );
    }

    #[tokio::test]
    async fn a_cut_back_keeps_bytes_another_process_appended_before_the_batch() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("out.ndjson");
        let mut sink = FileSink::new(
            FileSinkConfig::new(&path),
            schema(),
            Faulty::new(ndjson(), &[1]),
        )
        .expect("sink");

        sink.write_batch(&batch(&[1])).await.expect("first");
        append_externally(&path, INTRUDER);
        sink.write_batch(&batch(&[2])).await.expect_err("second");
        sink.write_batch(&batch(&[2])).await.expect("retry");
        sink.finish().await.expect("finish");

        assert_eq!(
            text(&path),
            "{\"id\":1}\n{\"id\":100}\n{\"id\":2}\n",
            "the batch start was measured after the other process wrote"
        );
    }

    #[tokio::test]
    async fn bytes_appended_during_a_failed_batch_are_never_cut_away() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("out.ndjson");
        std::fs::write(&path, "").expect("create");
        let codec = Faulty::with_intruder(ndjson(), &[1], &path);
        let mut sink = FileSink::new(FileSinkConfig::new(&path), schema(), codec).expect("sink");

        sink.write_batch(&batch(&[1])).await.expect("first");
        sink.write_batch(&batch(&[2]))
            .await
            .expect_err("second fails while another process appends");
        let after_failure = text(&path);
        assert!(
            after_failure.ends_with("{\"id\":100}\n"),
            "their bytes are still there, got: {after_failure:?}"
        );

        let err = sink
            .write_batch(&batch(&[2]))
            .await
            .expect_err("a retry would duplicate, so the sink refuses");
        assert!(
            err.message().contains("another writer appended"),
            "the refusal names the cause, got: {err}"
        );
        sink.finish().await.expect_err("finish refuses too");
        assert_eq!(text(&path), after_failure, "nothing was cut or added");
    }

    #[tokio::test]
    async fn no_format_writes_to_the_file_before_its_first_batch() {
        let dir = TempDir::new().expect("temp dir");
        let formats: [(&str, Arc<dyn Codec>); 3] = [
            ("ndjson", ndjson()),
            ("csv", csv(true)),
            ("parquet", Arc::new(ParquetCodec::new())),
        ];
        for (name, codec) in formats {
            let path = dir.path().join(format!("out.{name}"));
            let mut sink = FileSink::new(
                FileSinkConfig {
                    truncate: true,
                    ..FileSinkConfig::new(&path)
                },
                schema(),
                codec,
            )
            .expect("sink");
            let single = sink.single_mut();
            assert_eq!(
                single.written.load(Ordering::SeqCst),
                single.writer_base,
                "{name}: opening the writer wrote through the handle"
            );
            assert_eq!(
                std::fs::metadata(&path).expect("metadata").len(),
                0,
                "{name}: a header or magic number is held back until the first batch, which is \
                 why a failed first batch can be cut back to where it started"
            );
        }
    }

    #[tokio::test]
    async fn bytes_appended_between_open_and_the_first_batch_survive_its_retry() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("out.csv");
        let mut sink = FileSink::new(
            FileSinkConfig::new(&path),
            schema(),
            Faulty::new(csv(true), &[0]),
        )
        .expect("sink");

        append_externally(&path, b"x\n");
        sink.write_batch(&batch(&[1]))
            .await
            .expect_err("the first batch fails after its header landed");
        assert_eq!(
            text(&path),
            "x\n",
            "the cut stops at the other process's bytes"
        );

        sink.write_batch(&batch(&[1])).await.expect("retry");
        sink.finish().await.expect("finish");
        assert_eq!(text(&path), "x\nid\n1\n");
    }

    #[tokio::test]
    async fn a_writer_that_writes_at_open_cannot_be_rebuilt_and_the_sink_refuses() {
        /// Writes its preamble through the handle when it opens, as a format
        /// that does not hold it back would.
        struct EagerPreamble;

        impl Codec for EagerPreamble {
            fn format(&self) -> &'static str {
                "eager"
            }

            fn open_writer(
                &self,
                mut output: Box<dyn Write + Send>,
                _schema: Arc<Schema>,
            ) -> Result<Box<dyn BatchWriter>, SaciError> {
                output.write_all(b"MAGIC\n").expect("preamble");
                Ok(Box::new(EagerWriter { output }))
            }
        }

        struct EagerWriter {
            output: Box<dyn Write + Send>,
        }

        impl BatchWriter for EagerWriter {
            fn write_batch(&mut self, _batch: &RecordBatch) -> Result<(), SaciError> {
                self.output.write_all(b"row\n").expect("row");
                Err(SaciError::generic("injected write failure"))
            }

            fn finish(self: Box<Self>) -> Result<(), SaciError> {
                Ok(())
            }
        }

        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("out.txt");
        let mut sink = FileSink::new(
            FileSinkConfig::new(&path),
            schema(),
            Arc::new(EagerPreamble),
        )
        .expect("sink");

        sink.write_batch(&batch(&[1])).await.expect_err("fails");
        assert_eq!(text(&path), "MAGIC\n", "only the failed batch was cut");
        let err = sink
            .write_batch(&batch(&[1]))
            .await
            .expect_err("a new writer would write the preamble again");
        assert!(err.message().contains("cannot be retried"), "got: {err}");
    }

    #[tokio::test]
    async fn file_sink_and_source_hive_partitioning_rotation_compression_and_glob() {
        let dir = TempDir::new().expect("temp dir");
        let part_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("dt", DataType::Utf8, false),
        ]));
        let codec: Arc<dyn Codec> = Arc::new(CsvCodec::new());
        let sink_cfg = FileSinkConfig {
            path: dir.path().to_path_buf(),
            truncate: false,
            compression: FileCompression::Gzip,
            partition_by: vec!["dt".to_string()],
            include_partition_columns: false,
            rotate: Some(FileRotateConfig {
                max_rows: 1,
                max_bytes: 0,
                max_age_ms: 0,
                prefix: "part".to_string(),
                suffix: ".csv.gz".to_string(),
            }),
            table_format: None,
        };
        let mut sink =
            FileSink::new(sink_cfg, Arc::clone(&part_schema), Arc::clone(&codec)).expect("sink");
        let b = RecordBatch::try_new(
            Arc::clone(&part_schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![
                    "2026-11-27",
                    "2026-11-28",
                    "2026-11-28",
                ])),
            ],
        )
        .expect("batch");
        sink.write_batch(&b).await.expect("write");
        sink.finish().await.expect("finish");

        // Read back with glob + auto decompression + Hive pruning
        let src_cfg = FileSourceConfig {
            path: dir.path().to_path_buf(),
            glob: Some("**/*.csv.gz".to_string()),
            compression: FileCompression::Auto,
            hive_partitioning: true,
            partition_filter: Some("dt = '2026-11-28'".to_string()),
            watch: None,
            table_format: None,
            max_decompressed_bytes: crate::connector::compression::DEFAULT_MAX_DECOMPRESSED_BYTES,
        };
        let mut source = FileSource::new_async(src_cfg, Some(part_schema), codec)
            .await
            .expect("source");
        let mut total = 0usize;
        while let Some(rb) = source.next_batch().await.expect("next") {
            total += rb.num_rows();
            let dts = rb
                .column_by_name("dt")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            for i in 0..rb.num_rows() {
                assert_eq!(dts.value(i), "2026-11-28");
            }
        }
        assert_eq!(total, 2);
    }

    #[tokio::test]
    async fn file_source_watch_tracks_completed_files_across_restarts() {
        let dir = TempDir::new().expect("temp dir");
        let state_path = dir.path().join("state/watch.json");
        let p1 = dir.path().join("a.ndjson");
        std::fs::write(&p1, "{\"id\":10}\n").expect("seed a");

        let codec: Arc<dyn Codec> = ndjson();
        let watch_cfg = FileSourceConfig {
            path: dir.path().to_path_buf(),
            glob: Some("*.ndjson".to_string()),
            compression: FileCompression::None,
            hive_partitioning: false,
            partition_filter: None,
            watch: Some(FileWatchConfig {
                poll_interval_ms: 20,
                settle_ms: 0,
                state_path: Some(state_path.clone()),
                stop_at_end: true,
            }),
            table_format: None,
            max_decompressed_bytes: crate::connector::compression::DEFAULT_MAX_DECOMPRESSED_BYTES,
        };
        let mut s1 = FileSource::new_async(watch_cfg.clone(), Some(schema()), Arc::clone(&codec))
            .await
            .expect("s1");
        let mut rows1 = 0;
        while let Some(rb) = s1.next_batch().await.expect("read") {
            rows1 += rb.num_rows();
        }
        assert_eq!(rows1, 1);
        // Completed files are recorded when the run finishes, after the
        // pipeline has delivered their rows.
        s1.finish()
            .await
            .expect("finish records the completed files");

        // Second watch run only picks up new file b.ndjson, skipping already completed a.ndjson
        let p2 = dir.path().join("b.ndjson");
        std::fs::write(&p2, "{\"id\":20}\n{\"id\":30}\n").expect("seed b");
        let mut s2 = FileSource::new_async(watch_cfg, Some(schema()), codec)
            .await
            .expect("s2");
        let mut rows2 = 0;
        while let Some(rb) = s2.next_batch().await.expect("read") {
            rows2 += rb.num_rows();
        }
        assert_eq!(rows2, 2);
    }

    #[cfg(feature = "codec-parquet")]
    #[tokio::test]
    async fn partitioned_parquet_delta_table_with_include_partition_columns_false_merge_and_compacts()
     {
        use crate::connector::table_format::{
            LoadScope, LocalTableStorage, TableFormatKind, TableFormatSinkConfig,
            TableFormatSourceConfig, TableWriteMode, load_snapshot,
        };

        let dir = TempDir::new().expect("temp dir");
        let part_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("dt", DataType::Utf8, false),
        ]));
        let codec: Arc<dyn Codec> = Arc::new(crate::codec::parquet::ParquetCodec::new());

        let mk_batch = |ids: &[i64], names: &[&str], dts: &[&str]| {
            RecordBatch::try_new(
                Arc::clone(&part_schema),
                vec![
                    Arc::new(Int64Array::from(ids.to_vec())),
                    Arc::new(StringArray::from(names.to_vec())),
                    Arc::new(StringArray::from(dts.to_vec())),
                ],
            )
            .expect("batch")
        };

        // 1. Initial append (include_partition_columns = false)
        let mut s1 = FileSink::new(
            FileSinkConfig {
                path: dir.path().to_path_buf(),
                truncate: false,
                compression: FileCompression::None,
                partition_by: vec!["dt".to_string()],
                include_partition_columns: false,
                rotate: Some(FileRotateConfig {
                    suffix: ".parquet".to_string(),
                    ..Default::default()
                }),
                table_format: Some(TableFormatSinkConfig {
                    kind: TableFormatKind::Delta,
                    write_mode: TableWriteMode::Append,
                    merge_keys: Vec::new(),
                    schema_evolution: true,
                    compact_min_files: None,
                    compact_target_bytes: 134_217_728,
                    max_commit_retries: 5,
                }),
            },
            Arc::clone(&part_schema),
            Arc::clone(&codec),
        )
        .expect("s1");
        s1.write_batch(&mk_batch(&[1, 2], &["a", "b"], &["2026/11", "2026/11"]))
            .await
            .expect("write 1");
        s1.finish().await.expect("finish 1");

        // Verify committed Delta schema preserves partition column `dt`
        let snap0 = load_snapshot(
            &LocalTableStorage::new(dir.path()),
            TableFormatKind::Delta,
            None,
            None,
            LoadScope::Header,
            None,
        )
        .await
        .expect("snap0");
        assert!(
            snap0
                .schema
                .as_ref()
                .expect("schema")
                .index_of("dt")
                .is_ok(),
            "Delta metadata must retain partition column 'dt'"
        );

        // 2. Append a second small file to the same special-char partition (`2026/11`)
        //    with compaction threshold 2.
        let mut s2 = FileSink::new(
            FileSinkConfig {
                path: dir.path().to_path_buf(),
                truncate: false,
                compression: FileCompression::None,
                partition_by: vec!["dt".to_string()],
                include_partition_columns: false,
                rotate: Some(FileRotateConfig {
                    suffix: ".parquet".to_string(),
                    ..Default::default()
                }),
                table_format: Some(TableFormatSinkConfig {
                    kind: TableFormatKind::Delta,
                    write_mode: TableWriteMode::Append,
                    merge_keys: Vec::new(),
                    schema_evolution: true,
                    compact_min_files: Some(2),
                    compact_target_bytes: 134_217_728,
                    max_commit_retries: 5,
                }),
            },
            Arc::clone(&part_schema),
            Arc::clone(&codec),
        )
        .expect("s2");
        s2.write_batch(&mk_batch(&[3], &["c"], &["2026/11"]))
            .await
            .expect("write 2");
        s2.finish().await.expect("finish 2");

        // 3. MERGE INTO with partition column + id in merge_keys
        let mut s3 = FileSink::new(
            FileSinkConfig {
                path: dir.path().to_path_buf(),
                truncate: false,
                compression: FileCompression::None,
                partition_by: vec!["dt".to_string()],
                include_partition_columns: false,
                rotate: Some(FileRotateConfig {
                    suffix: ".parquet".to_string(),
                    ..Default::default()
                }),
                table_format: Some(TableFormatSinkConfig {
                    kind: TableFormatKind::Delta,
                    write_mode: TableWriteMode::Merge,
                    merge_keys: vec!["dt".to_string(), "id".to_string()],
                    schema_evolution: true,
                    compact_min_files: None,
                    compact_target_bytes: 134_217_728,
                    max_commit_retries: 5,
                }),
            },
            Arc::clone(&part_schema),
            Arc::clone(&codec),
        )
        .expect("s3");
        s3.write_batch(&mk_batch(
            &[2, 4],
            &["b-merged", "d"],
            &["2026/11", "2026/11"],
        ))
        .await
        .expect("merge write");
        s3.finish().await.expect("merge finish");

        // Read back through FileSource using table_format
        let mut source = FileSource::new_async(
            FileSourceConfig {
                path: dir.path().to_path_buf(),
                glob: None,
                compression: FileCompression::None,
                hive_partitioning: true,
                partition_filter: Some("dt = '2026/11'".to_string()),
                watch: None,
                table_format: Some(TableFormatSourceConfig {
                    kind: TableFormatKind::Delta,
                    version: None,
                    timestamp_as_of: None,
                    schema_evolution: true,
                }),
                max_decompressed_bytes:
                    crate::connector::compression::DEFAULT_MAX_DECOMPRESSED_BYTES,
            },
            Some(part_schema),
            codec,
        )
        .await
        .expect("source");
        let mut total_rows = 0;
        let mut saw_merged = false;
        while let Some(rb) = source.next_batch().await.expect("next") {
            total_rows += rb.num_rows();
            let names = rb
                .column_by_name("name")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for r in 0..rb.num_rows() {
                if names.value(r) == "b-merged" {
                    saw_merged = true;
                }
            }
        }
        assert_eq!(total_rows, 4);
        assert!(saw_merged);
    }

    #[cfg(feature = "codec-parquet")]
    #[tokio::test]
    async fn sliced_batches_do_not_overcount_rotate_max_bytes_and_merge_reports_pending_rows() {
        use crate::connector::table_format::{
            TableFormatKind, TableFormatSinkConfig, TableWriteMode,
        };

        let dir = TempDir::new().expect("temp dir");
        let s = schema();
        // Large 1,000-row parent batch whose backing buffer exceeds max_bytes = 4096,
        // while 50 single-row slices total < 1,000 bytes.
        let ids: Vec<i64> = (0..1000).collect();
        let big = batch(&ids);

        let mut sink = FileSink::new(
            FileSinkConfig {
                path: dir.path().to_path_buf(),
                truncate: false,
                compression: FileCompression::None,
                partition_by: Vec::new(),
                include_partition_columns: true,
                rotate: Some(FileRotateConfig {
                    max_rows: 0,
                    max_bytes: 4096,
                    max_age_ms: 0,
                    prefix: "part".to_string(),
                    suffix: ".parquet".to_string(),
                }),
                table_format: Some(TableFormatSinkConfig {
                    kind: TableFormatKind::Delta,
                    write_mode: TableWriteMode::Merge,
                    merge_keys: vec!["id".to_string()],
                    schema_evolution: false,
                    compact_min_files: None,
                    compact_target_bytes: 134_217_728,
                    max_commit_retries: 2,
                }),
            },
            s,
            Arc::new(crate::codec::parquet::ParquetCodec::new()),
        )
        .expect("sink");

        for i in 0..50 {
            sink.write_batch(&big.slice(i, 1)).await.expect("slice");
        }
        assert_eq!(sink.pending_rows(), Some(50));
        sink.finish().await.expect("finish");
        assert_eq!(sink.pending_rows(), Some(0));

        let data_files: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("parquet"))
            .collect();
        assert_eq!(
            data_files.len(),
            1,
            "sliced rows must not trigger premature byte rotation"
        );
    }

    #[tokio::test]
    async fn auto_compression_on_plain_csv_path_uses_single_file_sink() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("plain.csv");
        let mut sink = FileSink::new(
            FileSinkConfig {
                path: path.clone(),
                truncate: false,
                compression: FileCompression::Auto,
                partition_by: Vec::new(),
                include_partition_columns: true,
                rotate: None,
                table_format: None,
            },
            schema(),
            csv(true),
        )
        .expect("sink builds");
        // SingleFileSink returns None from pending_rows() and streams per batch.
        assert_eq!(sink.pending_rows(), None);
        sink.write_batch(&batch(&[1, 2])).await.expect("write");
        sink.finish().await.expect("finish");
        assert_eq!(text(&path), "id\n1\n2\n");
    }

    #[tokio::test]
    async fn file_hive_partitioned_csv_reads_when_include_partition_columns_is_true() {
        let dir = TempDir::new().expect("temp dir");
        let part_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("dt", DataType::Utf8, false),
        ]));
        let codec: Arc<dyn Codec> = Arc::new(CsvCodec::new());
        let mut sink = FileSink::new(
            FileSinkConfig {
                path: dir.path().to_path_buf(),
                truncate: false,
                compression: FileCompression::None,
                partition_by: vec!["dt".to_string()],
                include_partition_columns: true,
                rotate: None,
                table_format: None,
            },
            Arc::clone(&part_schema),
            Arc::clone(&codec),
        )
        .expect("sink");
        let b = RecordBatch::try_new(
            Arc::clone(&part_schema),
            vec![
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(StringArray::from(vec!["2026-11-28", "2026-11-27"])),
            ],
        )
        .unwrap();
        sink.write_batch(&b).await.unwrap();
        sink.finish().await.unwrap();

        let mut source = FileSource::new_async(
            FileSourceConfig {
                path: dir.path().to_path_buf(),
                glob: Some("**/*.csv".to_string()),
                compression: FileCompression::None,
                hive_partitioning: true,
                partition_filter: Some("dt = '2026-11-28'".to_string()),
                watch: None,
                table_format: None,
                max_decompressed_bytes:
                    crate::connector::compression::DEFAULT_MAX_DECOMPRESSED_BYTES,
            },
            Some(part_schema),
            codec,
        )
        .await
        .expect("source");
        let out = source
            .next_batch()
            .await
            .expect("read ok")
            .expect("one batch");
        assert_eq!(out.num_rows(), 1);
        assert_eq!(
            out.column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            10
        );
    }

    fn dt_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("dt", DataType::Utf8, false),
        ]))
    }

    fn dt_batch(ids: &[i64], dt: &str) -> RecordBatch {
        RecordBatch::try_new(
            dt_schema(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(vec![dt; ids.len()])),
            ],
        )
        .expect("batch")
    }

    /// Every `*.ndjson` file under `dir`, recursively.
    fn ndjson_files(dir: &Path) -> Vec<PathBuf> {
        let mut out = Vec::new();
        let Ok(entries) = std::fs::read_dir(dir) else {
            return out;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                out.extend(ndjson_files(&path));
            } else if path.extension().and_then(|e| e.to_str()) == Some("ndjson") {
                out.push(path);
            }
        }
        out
    }

    fn ndjson_rows(dir: &Path) -> usize {
        ndjson_files(dir)
            .iter()
            .map(|p| text(p).lines().count())
            .sum()
    }

    fn ndjson_rotate(max_rows: usize, max_age_ms: u64) -> FileRotateConfig {
        FileRotateConfig {
            max_rows,
            max_bytes: 0,
            max_age_ms,
            prefix: "part".to_string(),
            suffix: ".ndjson".to_string(),
        }
    }

    #[tokio::test]
    async fn a_failed_flush_keeps_acknowledged_rows() {
        let dir = TempDir::new().expect("temp dir");
        let mut config = FileSinkConfig::new(dir.path());
        config.rotate = Some(ndjson_rotate(1000, 0));
        // The writer's second `write_batch` call (the second batch of the
        // flush) fails after writing for real.
        let mut sink = FileSink::new(config, schema(), Faulty::new(ndjson(), &[1])).expect("sink");
        let first: Vec<i64> = (0..600).collect();
        let second: Vec<i64> = (600..1200).collect();
        sink.write_batch(&batch(&first)).await.expect("buffered");
        sink.write_batch(&batch(&second))
            .await
            .expect_err("the flush it triggers fails");
        sink.finish()
            .await
            .expect("finish writes what was acknowledged");
        assert_eq!(ndjson_rows(dir.path()), 600, "the first batch is not lost");
    }

    #[tokio::test]
    async fn partitioned_sink_without_rotate_flushes_at_defaults() {
        let dir = TempDir::new().expect("temp dir");
        let mut config = FileSinkConfig::new(dir.path());
        config.partition_by = vec!["dt".to_string()];
        let mut sink = FileSink::new(config, dt_schema(), ndjson()).expect("sink");
        let ids: Vec<i64> = (0..100_000).collect();
        sink.write_batch(&dt_batch(&ids, "a")).await.expect("write");
        assert!(
            !ndjson_files(dir.path()).is_empty(),
            "a part file exists before finish"
        );
        sink.finish().await.expect("finish");
        assert_eq!(ndjson_rows(dir.path()), 100_000);
    }

    #[tokio::test]
    async fn idle_partition_ages_out_on_next_write() {
        let dir = TempDir::new().expect("temp dir");
        let mut config = FileSinkConfig::new(dir.path());
        config.partition_by = vec!["dt".to_string()];
        config.rotate = Some(ndjson_rotate(0, 1000));
        let mut sink = FileSink::new(config, dt_schema(), ndjson()).expect("sink");
        sink.write_batch(&dt_batch(&[1], "a")).await.expect("a");
        let SinkMode::Multi(multi) = &mut sink.mode else {
            panic!("expected a multi-file sink");
        };
        multi
            .open_parts
            .get_mut("dt=a")
            .expect("open part")
            .opened_at -= chrono::Duration::seconds(10);
        sink.write_batch(&dt_batch(&[2], "b")).await.expect("b");
        let files = ndjson_files(dir.path());
        assert_eq!(files.len(), 1, "only the idle partition flushed: {files:?}");
        assert!(files[0].to_string_lossy().contains("dt=a"), "{files:?}");
        sink.finish().await.expect("finish");
        assert_eq!(ndjson_rows(dir.path()), 2);
    }

    #[tokio::test]
    async fn compressed_single_file_without_truncate_is_refused() {
        let dir = TempDir::new().expect("temp dir");
        let mut config = FileSinkConfig::new(dir.path().join("out.ndjson.gz"));
        config.compression = FileCompression::Gzip;
        let Err(err) = FileSink::new(config.clone(), schema(), ndjson()) else {
            panic!("a compressed single file replaces itself when it finishes");
        };
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("truncate"), "{err}");

        config.truncate = true;
        FileSink::new(config, schema(), ndjson()).unwrap_or_else(|e| panic!("{e}"));
    }

    #[tokio::test]
    async fn backslash_partition_value_stays_inside_the_root() {
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path().join("root");
        std::fs::create_dir_all(&root).expect("root");
        let mut config = FileSinkConfig::new(&root);
        config.partition_by = vec!["dt".to_string()];
        let mut sink = FileSink::new(config, dt_schema(), ndjson()).expect("sink");
        sink.write_batch(&dt_batch(&[1], r"..\..\..\evil"))
            .await
            .expect("write");
        sink.finish().await.expect("finish");
        assert!(!dir.path().join("evil").exists(), "escaped the root");
        let outside: Vec<_> = std::fs::read_dir(dir.path())
            .expect("read dir")
            .flatten()
            .map(|e| e.file_name())
            .collect();
        assert_eq!(outside.len(), 1, "only the root exists: {outside:?}");
        assert_eq!(ndjson_rows(&root), 1);
    }

    #[test]
    fn delta_sink_refuses_csv_outer_compression_uint32_and_timestamp_partition() {
        use crate::connector::table_format::{
            TableFormatKind, TableFormatSinkConfig, TableWriteMode,
        };

        let dir = TempDir::new().expect("temp dir");
        let delta = TableFormatSinkConfig {
            kind: TableFormatKind::Delta,
            write_mode: TableWriteMode::Append,
            merge_keys: Vec::new(),
            schema_evolution: false,
            compact_min_files: None,
            compact_target_bytes: 134_217_728,
            max_commit_retries: 3,
        };
        let refused = |config: FileSinkConfig, schema: Arc<Schema>, codec: Arc<dyn Codec>| {
            let Err(err) = FileSink::new(config, schema, codec) else {
                panic!("a Delta table sink must refuse this configuration");
            };
            assert_eq!(err.category(), "configuration", "{err}");
            err.message().to_string()
        };
        let table = |path: &Path| FileSinkConfig {
            table_format: Some(delta.clone()),
            ..FileSinkConfig::new(path)
        };
        let parquet: Arc<dyn Codec> = Arc::new(ParquetCodec::new());

        let message = refused(table(dir.path()), schema(), csv(true));
        assert!(
            message.contains("writes Parquet data files") && message.contains("\"csv\""),
            "{message}"
        );

        let mut compressed = table(dir.path());
        compressed.compression = FileCompression::Gzip;
        let message = refused(compressed, schema(), Arc::clone(&parquet));
        assert!(message.contains("remove 'compression'"), "{message}");

        let unsigned = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt32, false)]));
        let message = refused(table(dir.path()), unsigned, Arc::clone(&parquet));
        assert!(
            message.contains("UInt32 has no Delta Lake equivalent"),
            "{message}"
        );

        let by_time = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "ts",
                DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
        ]));
        let mut partitioned = table(dir.path());
        partitioned.partition_by = vec!["ts".to_string()];
        let message = refused(partitioned, by_time, parquet);
        assert!(
            message.contains("cannot partition by column 'ts'"),
            "{message}"
        );
    }

    #[cfg(feature = "codec-parquet")]
    #[tokio::test]
    async fn iceberg_table_appends_overwrites_and_reads_an_earlier_snapshot() {
        use crate::codec::parquet::ParquetCodec;
        use crate::connector::table_format::{
            TableFormatKind, TableFormatSinkConfig, TableFormatSourceConfig, TableWriteMode,
        };

        async fn run(
            dir: &std::path::Path,
            schema: &Arc<Schema>,
            mode: TableWriteMode,
            batch: RecordBatch,
        ) {
            let mut config = FileSinkConfig::new(dir);
            config.partition_by = vec!["region".to_string()];
            config.include_partition_columns = true;
            config.rotate = Some(FileRotateConfig {
                suffix: ".parquet".to_string(),
                ..Default::default()
            });
            config.table_format = Some(TableFormatSinkConfig {
                kind: TableFormatKind::Iceberg,
                write_mode: mode,
                merge_keys: Vec::new(),
                schema_evolution: false,
                compact_min_files: None,
                compact_target_bytes: 134_217_728,
                max_commit_retries: 3,
            });
            let mut sink = FileSink::new(config, Arc::clone(schema), Arc::new(ParquetCodec::new()))
                .expect("sink");
            sink.write_batch(&batch).await.expect("write");
            sink.finish().await.expect("finish");
        }

        async fn ids(dir: &std::path::Path, version: Option<u64>) -> Vec<i64> {
            let mut config = FileSourceConfig::new(dir);
            config.table_format = Some(TableFormatSourceConfig {
                kind: TableFormatKind::Iceberg,
                version,
                timestamp_as_of: None,
                schema_evolution: false,
            });
            let mut source = FileSource::new_async(config, None, Arc::new(ParquetCodec::new()))
                .await
                .expect("source");
            let mut out = Vec::new();
            while let Some(batch) = source.next_batch().await.expect("batch") {
                let column = batch
                    .column_by_name("id")
                    .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
                    .expect("id column");
                out.extend(column.values().iter().copied());
            }
            out.sort_unstable();
            out
        }

        let dir = TempDir::new().expect("temp dir");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, true),
        ]));
        let rows = |ids: &[i64], regions: &[&str]| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids.to_vec())),
                    Arc::new(StringArray::from(regions.to_vec())),
                ],
            )
            .expect("batch")
        };
        run(
            dir.path(),
            &schema,
            TableWriteMode::Append,
            rows(&[1, 2, 3], &["a", "b", "a"]),
        )
        .await;
        assert_eq!(ids(dir.path(), None).await, [1, 2, 3]);
        let first: serde_json::Value = serde_json::from_slice(
            &std::fs::read(dir.path().join("metadata/v1.metadata.json")).expect("v1"),
        )
        .expect("json");
        let first = first["current-snapshot-id"]
            .as_u64()
            .expect("a snapshot id");

        // Overwriting region a replaces its files and leaves b's.
        run(
            dir.path(),
            &schema,
            TableWriteMode::Overwrite,
            rows(&[4], &["a"]),
        )
        .await;
        assert_eq!(ids(dir.path(), None).await, [2, 4]);
        assert_eq!(ids(dir.path(), Some(first)).await, [1, 2, 3]);
        assert_eq!(
            std::fs::read_to_string(dir.path().join("metadata/version-hint.text")).expect("hint"),
            "2"
        );
    }
}
