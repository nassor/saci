//! [`FileSource`]: local-file, glob, directory-watch, Hive-partitioned, and
//! lakehouse-table [`Source`] read through a codec.
//!
//! One dedicated OS thread drives the codec's [`BatchReader`] and pushes
//! batches down a bounded channel; [`Source::next_batch`] awaits that channel.
//! The executor never blocks on the disk and large files are never materialised
//! in full.
//!
//! A watch source with a `state_path` records a file in memory once
//! [`Source::next_batch`] has handed over every batch it produced, to read
//! each file once, and writes the record in [`Source::finish`]: a file whose
//! batches were still queued, or a source dropped without `finish`, is read
//! again after a restart.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, UNIX_EPOCH};

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::codec::{BatchReader, Codec};
use crate::connector::compression::decompress_file;
use crate::connector::file::FileSourceConfig;
use crate::connector::file::config::FileWatchConfig;
use crate::connector::partition::{
    PartitionFilter, augment_batch_with_partitions, extract_hive_partitions,
    is_ignorable_storage_artifact,
};
use crate::connector::schema::at_least_one;
use crate::connector::table_format::{
    DataFileEntry, FileReadPlan, LoadScope, LocalTableStorage, TableFormatSourceConfig,
    TableSnapshot, file_read_plan, load_snapshot,
};
use crate::error::SaciError;
use crate::io::{CorruptRecord, SeekOutcome, SeekTarget, Source};
use crate::schema::{EvolutionPolicy, evolve_batch};

/// Batches the reader thread may queue before it blocks. Four lets it stay
/// slightly ahead of the pipeline without holding much memory.
const CHANNEL_CAPACITY: usize = 4;

type DiscoveredFile = (PathBuf, Vec<(String, Option<String>)>);

/// What the reader thread sends down the channel.
enum ReaderMsg {
    Batch(RecordBatch),
    /// Every batch of the watched file `key` is queued ahead of this marker.
    FileDone {
        key: String,
        sig: (u64, u128),
    },
}

type ReaderItem = Result<ReaderMsg, SaciError>;

struct FileStreamEnv<'a> {
    config: &'a FileSourceConfig,
    declared: Option<&'a Arc<Schema>>,
    codec: &'a Arc<dyn Codec>,
    schema_evolution: bool,
    /// A lakehouse data file: self-describing Parquet, read without a declared
    /// projection so the table's own plan decides the columns.
    table: bool,
    tx: &'a mpsc::Sender<ReaderItem>,
    skip_flag: &'a AtomicBool,
    corrupt: &'a Mutex<Vec<CorruptRecord>>,
}

enum SourceWorker {
    SingleReader(Box<dyn BatchReader>),
    MultiFile {
        config: Box<FileSourceConfig>,
        declared: Option<Arc<Schema>>,
        codec: Arc<dyn Codec>,
        filter: Option<PartitionFilter>,
    },
}

/// One file a watch source has read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct WatchEntry {
    /// File length when it was read.
    len: u64,
    /// File modification time when it was read, in nanoseconds since the
    /// Unix epoch.
    mtime_ns: u128,
    /// When its last batch was handed over, in milliseconds since the Unix
    /// epoch. A seek compares the target against this.
    read_at_ms: u64,
}

impl WatchEntry {
    /// `(length, mtime in nanoseconds)`, the pair a scan compares against.
    fn sig(&self) -> (u64, u128) {
        (self.len, self.mtime_ns)
    }
}

/// What a watch source has read, keyed by file path.
type WatchStateMap = BTreeMap<String, WatchEntry>;

/// The watch record shared by the reader thread and [`FileSource::finish`].
#[derive(Default)]
struct WatchShared {
    /// Files read, loaded from the state file when the thread starts.
    seen: WatchStateMap,
    /// The paths the last scan listed; `None` until a scan ran.
    listed: Option<HashSet<String>>,
}

type SharedWatch = Arc<Mutex<WatchShared>>;

struct WatchHandle {
    shared: SharedWatch,
    state_path: Option<PathBuf>,
}

/// Local-file [`Source`]. The codec decodes; this type owns the file
/// handle(s), the reader thread and the channel.
pub struct FileSource {
    tx: Option<mpsc::Sender<ReaderItem>>,
    worker: Mutex<Option<SourceWorker>>,
    rx: mpsc::Receiver<ReaderItem>,
    schema: Arc<Schema>,
    estimated_rows: Option<usize>,
    skip_corrupt: Arc<AtomicBool>,
    corrupt: Arc<Mutex<Vec<CorruptRecord>>>,
    watch: Option<WatchHandle>,
}

fn has_glob_meta(path: &Path) -> bool {
    let s = path.to_string_lossy();
    s.contains('*') || s.contains('?') || s.contains('[')
}

/// Whether `path` is a glob: it holds a wildcard and names nothing that
/// exists, so an existing `report[1].csv` is read as a literal name.
fn is_glob_path(path: &Path) -> bool {
    has_glob_meta(path) && !path.exists()
}

/// Split a path containing glob wildcards into `(root_dir, relative_glob)`.
fn split_glob_root(path: &Path) -> (PathBuf, String) {
    let raw = path.to_string_lossy().replace('\\', "/");
    let parts: Vec<&str> = raw.split('/').collect();
    let first_meta = parts
        .iter()
        .position(|seg| seg.contains('*') || seg.contains('?') || seg.contains('['))
        .unwrap_or(parts.len());

    let root_parts = &parts[..first_meta];
    let pat_parts = &parts[first_meta..];
    let root_str = if root_parts.is_empty() {
        ".".to_string()
    } else if root_parts.len() == 1 && root_parts[0].is_empty() {
        "/".to_string()
    } else {
        root_parts.join("/")
    };
    let root = PathBuf::from(root_str);
    let pat = pat_parts.join("/");
    (root, pat)
}

fn glob_match(pattern: &str, text: &str) -> bool {
    let pat_segs: Vec<&str> = pattern
        .split('/')
        .filter(|s| !s.is_empty() && *s != ".")
        .collect();
    let txt_segs: Vec<&str> = text
        .split('/')
        .filter(|s| !s.is_empty() && *s != ".")
        .collect();
    match_segments(&pat_segs, &txt_segs)
}

fn match_segments(pat: &[&str], txt: &[&str]) -> bool {
    if pat.is_empty() {
        return txt.is_empty();
    }
    if pat[0] == "**" {
        if match_segments(&pat[1..], txt) {
            return true;
        }
        return !txt.is_empty() && match_segments(pat, &txt[1..]);
    }
    if txt.is_empty() {
        return false;
    }
    match_segment(pat[0], txt[0]) && match_segments(&pat[1..], &txt[1..])
}

fn match_segment(pat: &str, txt: &str) -> bool {
    let p: Vec<char> = pat.chars().collect();
    let t: Vec<char> = txt.chars().collect();
    match_chars(&p, &t)
}

fn match_chars(p: &[char], t: &[char]) -> bool {
    if p.is_empty() {
        return t.is_empty();
    }
    match p[0] {
        '*' => {
            for skip in 0..=t.len() {
                if match_chars(&p[1..], &t[skip..]) {
                    return true;
                }
            }
            false
        }
        '?' => !t.is_empty() && match_chars(&p[1..], &t[1..]),
        '[' => {
            if t.is_empty() {
                return false;
            }
            if let Some(close) = p[1..].iter().position(|&c| c == ']') {
                let class = &p[1..1 + close];
                let ch = t[0];
                let (neg, body) = if class.first() == Some(&'!') || class.first() == Some(&'^') {
                    (true, &class[1..])
                } else {
                    (false, class)
                };
                let mut matched = false;
                let mut i = 0;
                while i < body.len() {
                    if i + 2 < body.len() && body[i + 1] == '-' {
                        if ch >= body[i] && ch <= body[i + 2] {
                            matched = true;
                        }
                        i += 3;
                    } else {
                        if body[i] == ch {
                            matched = true;
                        }
                        i += 1;
                    }
                }
                let ok = if neg { !matched } else { matched };
                ok && match_chars(&p[2 + close..], &t[1..])
            } else {
                !t.is_empty() && t[0] == '[' && match_chars(&p[1..], &t[1..])
            }
        }
        c => !t.is_empty() && t[0] == c && match_chars(&p[1..], &t[1..]),
    }
}

/// Every file under `dir`, as `(absolute path, /-joined path relative to
/// root)`. A file or directory hidden by the Hadoop convention (a leading `.`,
/// or a leading `_` without `=`: `_delta_log`, `_SUCCESS`, a `.tmp` leftover)
/// is skipped.
fn collect_dir_files(
    root: &Path,
    dir: &Path,
    out: &mut Vec<(PathBuf, String)>,
) -> Result<(), SaciError> {
    if !dir.exists() {
        return Ok(());
    }
    let entries = std::fs::read_dir(dir)
        .map_err(|e| SaciError::generic(format!("FileSource: read_dir {dir:?}: {e}")))?;
    for entry in entries {
        let entry = entry.map_err(|e| SaciError::generic(format!("FileSource: dir entry: {e}")))?;
        if is_ignorable_storage_artifact(&entry.file_name().to_string_lossy()) {
            continue;
        }
        let path = entry.path();
        if path.is_dir() {
            collect_dir_files(root, &path, out)?;
        } else if path.is_file() {
            let rel = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .components()
                .map(|c| c.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            out.push((path, rel));
        }
    }
    Ok(())
}

fn discover_matching_files(
    config: &FileSourceConfig,
    filter: Option<&PartitionFilter>,
    schema_hint: Option<&Schema>,
) -> Result<Vec<DiscoveredFile>, SaciError> {
    let (root, pattern) = if let Some(glob) = &config.glob {
        (config.path.clone(), Some(glob.as_str()))
    } else if is_glob_path(&config.path) {
        let (r, p) = split_glob_root(&config.path);
        return discover_with_root(&r, Some(&p), config.hive_partitioning, filter, schema_hint);
    } else if config.path.is_dir()
        || ((config.watch.is_some() || config.hive_partitioning) && !config.path.is_file())
    {
        (config.path.clone(), None)
    } else {
        let rel = config
            .path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_default();
        let parts = if config.hive_partitioning {
            extract_hive_partitions(&rel)
        } else {
            Vec::new()
        };
        if let Some(f) = filter
            && !f.matches(&parts, schema_hint)?
        {
            return Ok(Vec::new());
        }
        return Ok(vec![(config.path.clone(), parts)]);
    };

    discover_with_root(
        &root,
        pattern,
        config.hive_partitioning,
        filter,
        schema_hint,
    )
}

fn discover_with_root(
    root: &Path,
    pattern: Option<&str>,
    hive_partitioning: bool,
    filter: Option<&PartitionFilter>,
    schema_hint: Option<&Schema>,
) -> Result<Vec<DiscoveredFile>, SaciError> {
    let mut raw = Vec::new();
    collect_dir_files(root, root, &mut raw)?;
    raw.sort_by(|a, b| a.1.cmp(&b.1));

    let mut matched = Vec::new();
    for (abs_path, rel_path) in raw {
        if let Some(pat) = pattern
            && !glob_match(pat, &rel_path)
        {
            continue;
        }
        let parts = if hive_partitioning || filter.is_some() {
            extract_hive_partitions(&rel_path)
        } else {
            Vec::new()
        };
        if let Some(f) = filter
            && !f.matches(&parts, schema_hint)?
        {
            continue;
        }
        matched.push((abs_path, parts));
    }
    Ok(matched)
}

/// Load a table snapshot from a thread of its own, which owns the runtime the
/// storage calls run on: a caller already inside a runtime cannot start one.
fn load_table_snapshot_sync(
    root: &Path,
    tf: &TableFormatSourceConfig,
    scope: LoadScope<'static>,
) -> Result<TableSnapshot, SaciError> {
    let storage = LocalTableStorage::new(root);
    let (kind, version, timestamp_as_of) = (tf.kind, tf.version, tf.timestamp_as_of);
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| SaciError::generic(format!("FileSource: runtime init: {e}")))?;
        rt.block_on(load_snapshot(
            &storage,
            kind,
            version,
            timestamp_as_of,
            scope,
            None,
        ))
    })
    .join()
    .map_err(|_| SaciError::generic("FileSource: table snapshot thread panicked"))?
}

fn filter_table_files<'a>(
    files: &'a [DataFileEntry],
    filter: Option<&PartitionFilter>,
    schema_hint: Option<&Schema>,
) -> Result<Vec<&'a DataFileEntry>, SaciError> {
    let Some(f) = filter else {
        return Ok(files.iter().collect());
    };
    let mut out = Vec::with_capacity(files.len());
    for entry in files {
        if f.matches_columns(&entry.partition_pairs(), &entry.columns, schema_hint)? {
            out.push(entry);
        }
    }
    Ok(out)
}

impl FileSource {
    /// Open `config.path` (or resolve glob / watch / lakehouse table), hand
    /// handles to `codec`, and prepare the reader.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] on an invalid `partition_filter` or
    /// missing required schema, or [`SaciError::Generic`] when files cannot be
    /// opened or decoded.
    pub fn new(
        config: FileSourceConfig,
        schema: Option<Arc<Schema>>,
        codec: Arc<dyn Codec>,
    ) -> Result<Self, SaciError> {
        Self::new_with_corrupt(config, schema, codec, false)
    }

    /// Same as [`new`](Self::new), configuring `skip_corrupt` before the reader
    /// thread starts polling the codec's [`BatchReader`].
    pub fn new_with_corrupt(
        config: FileSourceConfig,
        schema: Option<Arc<Schema>>,
        codec: Arc<dyn Codec>,
        skip_corrupt: bool,
    ) -> Result<Self, SaciError> {
        at_least_one(
            "FileSource",
            "max_decompressed_bytes",
            config.max_decompressed_bytes,
        )?;
        if let Some(tf) = &config.table_format {
            tf.validate_for_source("FileSource", codec.format(), config.compression)?;
        }
        let filter = config
            .partition_filter
            .as_deref()
            .map(PartitionFilter::parse)
            .transpose()?;

        let is_single_file = config.glob.is_none()
            && config.watch.is_none()
            && config.table_format.is_none()
            && filter.is_none()
            && !config.hive_partitioning
            && !is_glob_path(&config.path)
            && !config.path.is_dir();

        let skip_flag = Arc::new(AtomicBool::new(skip_corrupt));
        let corrupt = Arc::new(Mutex::new(Vec::new()));
        let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);

        if is_single_file {
            let path = &config.path;
            let file = std::fs::File::open(path).map_err(|e| {
                SaciError::generic(format!("FileSource: cannot open {path:?}: {e}"))
            })?;
            let path_hint = path.to_string_lossy();
            let decompressed = decompress_file(
                file,
                config.compression,
                Some(&path_hint),
                config.max_decompressed_bytes,
            )?;
            let mut reader = codec.open_reader(decompressed.into(), schema)?;
            reader.set_skip_corrupt(skip_corrupt);
            let resolved_schema = reader.schema();
            let estimated_rows = reader.estimated_rows();
            return Ok(Self {
                tx: Some(tx),
                worker: Mutex::new(Some(SourceWorker::SingleReader(reader))),
                rx,
                schema: resolved_schema,
                estimated_rows,
                skip_corrupt: skip_flag,
                corrupt,
                watch: None,
            });
        }

        let resolved_schema = match &schema {
            Some(s) => Arc::clone(s),
            None => infer_multi_file_schema(&config, &codec, filter.as_ref())?,
        };
        let watch = config.watch.as_ref().map(|w| WatchHandle {
            shared: Arc::new(Mutex::new(WatchShared::default())),
            state_path: w.state_path.clone(),
        });

        Ok(Self {
            tx: Some(tx),
            worker: Mutex::new(Some(SourceWorker::MultiFile {
                config: Box::new(config),
                declared: schema,
                codec,
                filter,
            })),
            rx,
            schema: resolved_schema,
            estimated_rows: None,
            skip_corrupt: skip_flag,
            corrupt,
            watch,
        })
    }

    /// Spawn the background reader thread on first `next_batch` so a caller
    /// toggling [`Source::set_skip_corrupt`] after construction never races it.
    fn ensure_started(&mut self) {
        let Some(worker) = self
            .worker
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        else {
            return;
        };
        let Some(tx) = self.tx.take() else {
            return;
        };
        let skip_flag_bg = Arc::clone(&self.skip_corrupt);
        let corrupt_bg = Arc::clone(&self.corrupt);
        let watch_bg = self.watch.as_ref().map(|w| Arc::clone(&w.shared));

        std::thread::spawn(move || match worker {
            SourceWorker::SingleReader(mut reader) => {
                drive_single_reader(&mut *reader, &tx, &skip_flag_bg, &corrupt_bg);
            }
            SourceWorker::MultiFile {
                config,
                declared,
                codec,
                filter,
            } => {
                if let Err(e) = run_multi_file_worker(
                    &config,
                    declared.as_ref(),
                    &codec,
                    filter.as_ref(),
                    watch_bg.as_ref(),
                    &tx,
                    &skip_flag_bg,
                    &corrupt_bg,
                ) {
                    let _ = tx.blocking_send(Err(e));
                }
            }
        });
    }

    /// The same, with the open and the metadata read moved off the executor.
    ///
    /// Prefer this from async code: a Parquet footer read is disk IO on the
    /// calling thread otherwise.
    ///
    /// # Errors
    ///
    /// Returns what [`new`](Self::new) returns, or [`SaciError::Generic`] if
    /// the blocking task panics.
    pub async fn new_async(
        config: FileSourceConfig,
        schema: Option<Arc<Schema>>,
        codec: Arc<dyn Codec>,
    ) -> Result<Self, SaciError> {
        tokio::task::spawn_blocking(move || Self::new(config, schema, codec))
            .await
            .map_err(|e| SaciError::generic(format!("FileSource: spawn_blocking panic: {e}")))?
    }
}

fn infer_multi_file_schema(
    config: &FileSourceConfig,
    codec: &Arc<dyn Codec>,
    filter: Option<&PartitionFilter>,
) -> Result<Arc<Schema>, SaciError> {
    if let Some(tf) = &config.table_format {
        let snap = load_table_snapshot_sync(&config.path, tf, LoadScope::Header)?;
        if let Some(s) = snap.schema {
            return Ok(s);
        }
        return Err(SaciError::configuration(
            "FileSource: lakehouse table has no committed schema; declare 'field' entries",
        ));
    }
    let files = discover_matching_files(config, filter, None)?;
    let Some((first_path, parts)) = files.first() else {
        return Err(SaciError::configuration(
            "FileSource: no files matched and no 'field' schema was declared",
        ));
    };
    let file = std::fs::File::open(first_path)
        .map_err(|e| SaciError::generic(format!("FileSource: cannot open {first_path:?}: {e}")))?;
    let hint = first_path.to_string_lossy();
    let decompressed = decompress_file(
        file,
        config.compression,
        Some(&hint),
        config.max_decompressed_bytes,
    )?;
    let reader = codec.open_reader(decompressed.into(), None)?;
    let raw_schema = reader.schema();
    if parts.is_empty() || !config.hive_partitioning {
        return Ok(raw_schema);
    }
    let dummy = RecordBatch::new_empty(raw_schema);
    let augmented = augment_batch_with_partitions(dummy, None, parts)?;
    Ok(augmented.schema())
}

fn drive_single_reader(
    reader: &mut dyn BatchReader,
    tx: &mpsc::Sender<ReaderItem>,
    skip_flag: &AtomicBool,
    corrupt: &Mutex<Vec<CorruptRecord>>,
) -> bool {
    loop {
        reader.set_skip_corrupt(skip_flag.load(Ordering::Acquire));
        let res = reader.next_batch();
        let drained = reader.drain_corrupt();
        if !drained.is_empty()
            && let Ok(mut guard) = corrupt.lock()
        {
            guard.extend(drained);
        }
        match res {
            Ok(None) => return true,
            Ok(Some(batch)) => {
                if tx.blocking_send(Ok(ReaderMsg::Batch(batch))).is_err() {
                    return false;
                }
            }
            Err(e) => {
                let _ = tx.blocking_send(Err(e));
                return false;
            }
        }
    }
}

/// Read one file and push its batches. `Ok(false)` when the consumer is gone.
fn stream_one_file(
    path: &Path,
    partitions: &[(String, Option<String>)],
    mut plan: FileReadPlan,
    env: &FileStreamEnv<'_>,
) -> Result<bool, SaciError> {
    let FileStreamEnv {
        config,
        declared,
        codec,
        schema_evolution,
        table,
        tx,
        skip_flag,
        corrupt,
    } = *env;
    let file = std::fs::File::open(path)
        .map_err(|e| SaciError::generic(format!("FileSource: cannot open {path:?}: {e}")))?;
    let hint = path.to_string_lossy();
    let mut decompressed = decompress_file(
        file,
        config.compression,
        Some(&hint),
        config.max_decompressed_bytes,
    )?;

    // If partition columns are missing from the underlying file (e.g.
    // `include_partition_columns=#false`), self-describing formats can infer
    // the file's columns directly, while non-self-describing CSV probes whether
    // the file carries the stripped or full declared schema.
    let reader_declared = if table {
        None
    } else if codec.format() == "csv" {
        if !partitions.is_empty() {
            declared.map(|s| {
                crate::connector::partition::resolve_partitioned_csv_schema(
                    codec,
                    &mut decompressed,
                    s,
                    partitions,
                )
            })
        } else {
            declared.cloned()
        }
    } else if schema_evolution || !partitions.is_empty() {
        None
    } else {
        declared.cloned()
    };
    let mut reader = codec.open_reader(decompressed.into(), reader_declared)?;
    loop {
        reader.set_skip_corrupt(skip_flag.load(Ordering::Acquire));
        let res = reader.next_batch();
        let drained = reader.drain_corrupt();
        if !drained.is_empty()
            && let Ok(mut guard) = corrupt.lock()
        {
            guard.extend(drained);
        }
        match res {
            Ok(None) => return Ok(true),
            Ok(Some(batch)) => {
                let Some(batch) = plan.apply(batch)? else {
                    continue;
                };
                let augmented = if !partitions.is_empty() {
                    augment_batch_with_partitions(batch, declared, partitions)?
                } else {
                    batch
                };
                let final_batch = match (declared, schema_evolution) {
                    (Some(target), true) => {
                        evolve_batch(&augmented, target, EvolutionPolicy::compatible())?
                    }
                    (Some(target), false) if augmented.schema_ref().fields() != target.fields() => {
                        evolve_batch(&augmented, target, EvolutionPolicy::strict())?
                    }
                    _ => augmented,
                };
                if final_batch.num_rows() > 0
                    && tx.blocking_send(Ok(ReaderMsg::Batch(final_batch))).is_err()
                {
                    return Ok(false);
                }
            }
            Err(e) => return Err(e),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_multi_file_worker(
    config: &FileSourceConfig,
    declared: Option<&Arc<Schema>>,
    codec: &Arc<dyn Codec>,
    filter: Option<&PartitionFilter>,
    watch_state: Option<&SharedWatch>,
    tx: &mpsc::Sender<ReaderItem>,
    skip_flag: &AtomicBool,
    corrupt: &Mutex<Vec<CorruptRecord>>,
) -> Result<(), SaciError> {
    if let Some(tf) = &config.table_format {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| SaciError::generic(format!("FileSource: runtime init: {e}")))?;
        let storage = LocalTableStorage::new(&config.path);
        let snap = rt.block_on(load_snapshot(
            &storage,
            tf.kind,
            tf.version,
            tf.timestamp_as_of,
            LoadScope::Rows(filter),
            None,
        ))?;
        let target = declared.or(snap.schema.as_ref());
        let files = filter_table_files(&snap.files, filter, target.map(Arc::as_ref))?;
        for entry in files {
            let plan = rt.block_on(file_read_plan(&storage, &snap, entry))?;
            let mut full_path = config.path.clone();
            for seg in entry.path.split('/').filter(|s| !s.is_empty()) {
                full_path.push(seg);
            }
            let env = FileStreamEnv {
                config,
                declared: target,
                codec,
                // A column-mapped file lacks the columns it never held.
                schema_evolution: tf.schema_evolution || matches!(plan, FileReadPlan::Delta(_)),
                table: true,
                tx,
                skip_flag,
                corrupt,
            };
            if !stream_one_file(&full_path, &entry.partition_pairs(), plan, &env)? {
                return Ok(());
            }
        }
        return Ok(());
    }

    if let Some(watch) = &config.watch {
        let shared = watch_state.ok_or_else(|| {
            SaciError::generic("FileSource: a watch source was built without its record")
        })?;
        return run_watch_worker(
            config, watch, declared, codec, filter, shared, tx, skip_flag, corrupt,
        );
    }

    let files = discover_matching_files(config, filter, declared.map(Arc::as_ref))?;
    for (path, parts) in files {
        let part_arg = if config.hive_partitioning {
            parts.as_slice()
        } else {
            &[]
        };
        let env = FileStreamEnv {
            config,
            declared,
            codec,
            schema_evolution: false,
            table: false,
            tx,
            skip_flag,
            corrupt,
        };
        let ok = stream_one_file(&path, part_arg, FileReadPlan::Plain, &env)?;
        if !ok {
            break;
        }
    }
    Ok(())
}

fn file_signature(path: &Path) -> Result<(u64, u128), SaciError> {
    let meta = std::fs::metadata(path)
        .map_err(|e| SaciError::generic(format!("FileSource watch metadata {path:?}: {e}")))?;
    let len = meta.len();
    let mtime_ns = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_nanos());
    Ok((len, mtime_ns))
}

fn load_watch_state(state_path: Option<&PathBuf>) -> WatchStateMap {
    let Some(path) = state_path else {
        return BTreeMap::new();
    };
    let Ok(raw) = std::fs::read(path) else {
        return BTreeMap::new();
    };
    serde_json::from_slice(&raw).unwrap_or_default()
}

fn save_watch_state(state_path: Option<&PathBuf>, seen: &WatchStateMap) -> Result<(), SaciError> {
    let Some(path) = state_path else {
        return Ok(());
    };
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| SaciError::generic(format!("FileSource watch state mkdir: {e}")))?;
    }
    let bytes = serde_json::to_vec_pretty(seen)
        .map_err(|e| SaciError::generic(format!("FileSource watch state serialize: {e}")))?;
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(parent)
        .map_err(|e| SaciError::generic(format!("FileSource watch state temp: {e}")))?;
    std::io::Write::write_all(&mut tmp, &bytes)
        .map_err(|e| SaciError::generic(format!("FileSource watch state write: {e}")))?;
    tmp.persist(path)
        .map_err(|e| SaciError::generic(format!("FileSource watch state persist: {e}")))?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_watch_worker(
    config: &FileSourceConfig,
    watch: &FileWatchConfig,
    declared: Option<&Arc<Schema>>,
    codec: &Arc<dyn Codec>,
    filter: Option<&PartitionFilter>,
    shared: &SharedWatch,
    tx: &mpsc::Sender<ReaderItem>,
    skip_flag: &AtomicBool,
    corrupt: &Mutex<Vec<CorruptRecord>>,
) -> Result<(), SaciError> {
    let lock = || shared.lock().unwrap_or_else(PoisonError::into_inner);
    lock().seen = load_watch_state(watch.state_path.as_ref());
    let mut pending: HashMap<PathBuf, (u64, u128, Instant)> = HashMap::new();
    // Files streamed whose end marker the consumer has not dequeued yet, so
    // they are not in `seen`; kept to not stream them a second time.
    let mut queued: HashMap<String, (u64, u128)> = HashMap::new();
    let settle = Duration::from_millis(watch.settle_ms);
    let poll = Duration::from_millis(watch.poll_interval_ms.max(10));

    loop {
        if tx.is_closed() {
            return Ok(());
        }
        let candidates = discover_matching_files(config, filter, declared.map(Arc::as_ref))?;
        let live_paths: HashSet<PathBuf> = candidates.iter().map(|(p, _)| p.clone()).collect();
        pending.retain(|k, _| live_paths.contains(k));
        {
            let mut guard = lock();
            queued.retain(|k, sig| {
                live_paths.contains(Path::new(k))
                    && guard.seen.get(k).map(WatchEntry::sig) != Some(*sig)
            });
            guard.listed = Some(
                candidates
                    .iter()
                    .map(|(p, _)| p.to_string_lossy().to_string())
                    .collect(),
            );
        }
        let now = Instant::now();
        for (path, parts) in candidates {
            let key = path.to_string_lossy().to_string();
            let Ok(sig) = file_signature(&path) else {
                continue;
            };
            if queued.get(&key) == Some(&sig)
                || lock().seen.get(&key).map(WatchEntry::sig) == Some(sig)
            {
                continue;
            }
            let ready = if settle.is_zero() {
                true
            } else {
                match pending.get_mut(&path) {
                    Some((prev_len, prev_mt, first_seen))
                        if *prev_len == sig.0 && *prev_mt == sig.1 =>
                    {
                        now.duration_since(*first_seen) >= settle
                    }
                    _ => {
                        pending.insert(path.clone(), (sig.0, sig.1, now));
                        false
                    }
                }
            };
            if !ready {
                continue;
            }
            pending.remove(&path);
            let part_arg = if config.hive_partitioning {
                parts.as_slice()
            } else {
                &[]
            };
            let env = FileStreamEnv {
                config,
                declared,
                codec,
                schema_evolution: false,
                table: false,
                tx,
                skip_flag,
                corrupt,
            };
            let ok = stream_one_file(&path, part_arg, FileReadPlan::Plain, &env)?;
            // `next_batch` records the file when it dequeues this marker, so
            // a stop with batches still queued leaves it unrecorded.
            if !ok
                || tx
                    .blocking_send(Ok(ReaderMsg::FileDone {
                        key: key.clone(),
                        sig,
                    }))
                    .is_err()
            {
                return Ok(());
            }
            queued.insert(key, sig);
        }

        // A file still settling is not read yet, so the pass is not the end.
        if watch.stop_at_end && pending.is_empty() {
            return Ok(());
        }
        std::thread::sleep(poll);
    }
}

#[async_trait]
impl Source for FileSource {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }

    async fn next_batch(&mut self) -> Result<Option<RecordBatch>, SaciError> {
        self.ensure_started();
        loop {
            match self.rx.recv().await {
                Some(Ok(ReaderMsg::Batch(batch))) => return Ok(Some(batch)),
                Some(Ok(ReaderMsg::FileDone { key, sig })) => {
                    // In memory only: the record reaches the state file in
                    // `finish`, once these rows have been written downstream.
                    if let Some(watch) = &self.watch {
                        let read_at_ms = std::time::SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
                        watch
                            .shared
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .seen
                            .insert(
                                key,
                                WatchEntry {
                                    len: sig.0,
                                    mtime_ns: sig.1,
                                    read_at_ms,
                                },
                            );
                    }
                }
                Some(Err(e)) => return Err(e),
                None => return Ok(None),
            }
        }
    }

    fn estimated_rows(&self) -> Option<usize> {
        self.estimated_rows
    }

    fn set_skip_corrupt(&mut self, skip: bool) {
        self.skip_corrupt.store(skip, Ordering::Release);
    }

    fn drain_corrupt(&mut self) -> Vec<CorruptRecord> {
        self.corrupt
            .lock()
            .map(|mut g| std::mem::take(&mut *g))
            .unwrap_or_default()
    }

    /// Write the watch record: the files whose every batch was handed over,
    /// minus those no longer listed.
    async fn finish(&mut self) -> Result<(), SaciError> {
        let Some(WatchHandle {
            shared,
            state_path: Some(state_path),
        }) = &self.watch
        else {
            return Ok(());
        };
        let snapshot = {
            let mut guard = shared.lock().unwrap_or_else(PoisonError::into_inner);
            // No scan ran: nothing was read, so the record on disk stands.
            let Some(listed) = guard.listed.clone() else {
                return Ok(());
            };
            guard.seen.retain(|path, _| listed.contains(path));
            guard.seen.clone()
        };
        let path = state_path.clone();
        tokio::task::spawn_blocking(move || save_watch_state(Some(&path), &snapshot))
            .await
            .map_err(|e| SaciError::generic(format!("FileSource: state write panic: {e}")))?
    }

    /// Forget the files read at or after the target time, so they are read
    /// again.
    async fn seek(&mut self, target: &SeekTarget) -> Result<SeekOutcome, SaciError> {
        let state_path = match self
            .worker
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
        {
            Some(SourceWorker::MultiFile { config, .. }) => {
                config.watch.as_ref().and_then(|w| w.state_path.clone())
            }
            Some(SourceWorker::SingleReader(_)) => None,
            None => {
                return Err(SaciError::generic(
                    "FileSource: seek must run before the first read",
                ));
            }
        };
        let Some(state_path) = state_path else {
            return Ok(SeekOutcome::Unsupported(
                "a file source keeps no record of what it read unless it watches a directory with a state_path",
            ));
        };
        let origin = target.is_origin();
        let cutoff_ms = target.unix_ms;
        let dropped = tokio::task::spawn_blocking(move || {
            let mut seen = load_watch_state(Some(&state_path));
            let before = seen.len();
            if origin {
                seen.clear();
            } else {
                seen.retain(|_, entry| entry.read_at_ms < cutoff_ms);
            }
            save_watch_state(Some(&state_path), &seen)?;
            Ok::<_, SaciError>(before - seen.len())
        })
        .await
        .map_err(|e| SaciError::generic(format!("FileSource: seek panic: {e}")))??;
        Ok(SeekOutcome::Rewound {
            position: format!("{dropped} file(s) will be read again"),
        })
    }
}

#[cfg(all(test, feature = "codec-ndjson"))]
mod tests {
    use arrow_schema::{DataType, Field};
    use tempfile::TempDir;

    use super::*;
    use crate::codec::ndjson::NdjsonCodec;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    fn codec() -> Arc<dyn Codec> {
        Arc::new(NdjsonCodec::new().infer_max(100))
    }

    fn watch_config(dir: &Path, watch: FileWatchConfig) -> FileSourceConfig {
        FileSourceConfig {
            path: dir.to_path_buf(),
            glob: Some("*.ndjson".to_string()),
            watch: Some(watch),
            ..FileSourceConfig::new(dir)
        }
    }

    async fn drain_rows(source: &mut FileSource) -> usize {
        let mut rows = 0;
        while let Some(batch) = tokio::time::timeout(Duration::from_secs(20), source.next_batch())
            .await
            .expect("the source reaches EOF")
            .expect("read")
        {
            rows += batch.num_rows();
        }
        rows
    }

    #[tokio::test]
    async fn watch_stop_at_end_reads_settled_files_with_the_default_settle() {
        let dir = TempDir::new().expect("temp dir");
        std::fs::write(dir.path().join("a.ndjson"), "{\"id\":1}\n{\"id\":2}\n").expect("seed");
        let watch = FileWatchConfig {
            poll_interval_ms: 20,
            stop_at_end: true,
            ..FileWatchConfig::default()
        };
        assert!(watch.settle_ms > 0, "the default settle is what this pins");
        let mut source =
            FileSource::new_async(watch_config(dir.path(), watch), Some(schema()), codec())
                .await
                .expect("source");
        assert_eq!(drain_rows(&mut source).await, 2);
    }

    #[tokio::test]
    async fn watch_state_is_written_by_finish_not_when_batches_are_queued() {
        let dir = TempDir::new().expect("temp dir");
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).expect("mkdir");
        std::fs::write(data.join("a.ndjson"), "{\"id\":10}\n").expect("seed");
        let state_path = dir.path().join("state/watch.json");
        let watch = FileWatchConfig {
            poll_interval_ms: 20,
            settle_ms: 0,
            state_path: Some(state_path.clone()),
            stop_at_end: true,
        };
        let cfg = watch_config(&data, watch);

        // A source dropped without `finish` consumes nothing.
        let mut dropped = FileSource::new_async(cfg.clone(), Some(schema()), codec())
            .await
            .expect("source");
        assert_eq!(drain_rows(&mut dropped).await, 1);
        drop(dropped);
        assert!(!state_path.exists(), "no state before finish");

        let mut redo = FileSource::new_async(cfg.clone(), Some(schema()), codec())
            .await
            .expect("source");
        assert_eq!(drain_rows(&mut redo).await, 1, "the file is re-delivered");
        redo.finish().await.expect("finish");
        assert!(state_path.exists());

        let mut settled = FileSource::new_async(cfg, Some(schema()), codec())
            .await
            .expect("source");
        assert_eq!(
            drain_rows(&mut settled).await,
            0,
            "finish recorded the file"
        );
    }

    #[tokio::test]
    async fn finish_prunes_the_record_to_the_files_still_listed() {
        let dir = TempDir::new().expect("temp dir");
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).expect("mkdir");
        let (a, b) = (data.join("a.ndjson"), data.join("b.ndjson"));
        std::fs::write(&a, "{\"id\":1}\n").expect("seed a");
        std::fs::write(&b, "{\"id\":2}\n").expect("seed b");
        let state_path = dir.path().join("watch.json");
        let watch = FileWatchConfig {
            poll_interval_ms: 20,
            settle_ms: 0,
            state_path: Some(state_path.clone()),
            stop_at_end: true,
        };
        let cfg = watch_config(&data, watch);
        let mut first = FileSource::new_async(cfg.clone(), Some(schema()), codec())
            .await
            .expect("source");
        assert_eq!(drain_rows(&mut first).await, 2);
        first.finish().await.expect("finish");
        assert_eq!(load_watch_state(Some(&state_path)).len(), 2);

        std::fs::remove_file(&b).expect("remove b");
        let mut second = FileSource::new_async(cfg, Some(schema()), codec())
            .await
            .expect("source");
        assert_eq!(drain_rows(&mut second).await, 0);
        second.finish().await.expect("finish");
        let kept = load_watch_state(Some(&state_path));
        assert_eq!(kept.len(), 1, "the removed file left the record: {kept:?}");
        assert!(kept.keys().next().is_some_and(|k| k.ends_with("a.ndjson")));
    }

    #[tokio::test]
    async fn seek_drops_state_entries_at_or_after_the_target() {
        let dir = TempDir::new().expect("temp dir");
        let state_path = dir.path().join("watch.json");
        // Modification times run the other way, so only the read time can
        // keep `a` and drop `b`.
        let entry = |mtime_s: u128, read_at_ms| WatchEntry {
            len: 1,
            mtime_ns: mtime_s * 1_000_000_000,
            read_at_ms,
        };
        let state: WatchStateMap = BTreeMap::from([
            ("a".to_string(), entry(30, 10_000)),
            ("b".to_string(), entry(5, 20_000)),
        ]);
        save_watch_state(Some(&state_path), &state).expect("seed state");
        let watch = FileWatchConfig {
            state_path: Some(state_path.clone()),
            ..FileWatchConfig::default()
        };
        let mut source =
            FileSource::new_async(watch_config(dir.path(), watch), Some(schema()), codec())
                .await
                .expect("source");

        let outcome = source
            .seek(&SeekTarget {
                unix_ms: 15_000,
                position: None,
            })
            .await
            .expect("seek");
        assert!(
            matches!(outcome, SeekOutcome::Rewound { .. }),
            "{outcome:?}"
        );
        let kept = load_watch_state(Some(&state_path));
        assert_eq!(kept.keys().collect::<Vec<_>>(), ["a"]);

        source
            .seek(&SeekTarget {
                unix_ms: 0,
                position: None,
            })
            .await
            .expect("origin seek");
        assert!(load_watch_state(Some(&state_path)).is_empty());

        let mut plain = FileSource::new_async(
            watch_config(dir.path(), FileWatchConfig::default()),
            Some(schema()),
            codec(),
        )
        .await
        .expect("source");
        let outcome = plain
            .seek(&SeekTarget {
                unix_ms: 0,
                position: None,
            })
            .await
            .expect("seek");
        assert!(
            matches!(outcome, SeekOutcome::Unsupported(_)),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn tail_watch_finish_does_not_record_undelivered_files() {
        let dir = TempDir::new().expect("temp dir");
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).expect("mkdir");
        std::fs::write(data.join("a.ndjson"), "{\"id\":1}\n").expect("seed a");
        std::fs::write(data.join("b.ndjson"), "{\"id\":2}\n").expect("seed b");
        let state_path = dir.path().join("watch.json");
        let watch = FileWatchConfig {
            poll_interval_ms: 20,
            settle_ms: 0,
            state_path: Some(state_path.clone()),
            stop_at_end: false,
        };
        let cfg = watch_config(&data, watch);
        async fn next(source: &mut FileSource) -> RecordBatch {
            tokio::time::timeout(Duration::from_secs(20), source.next_batch())
                .await
                .expect("a batch arrives")
                .expect("read")
                .expect("a tail watch does not end")
        }

        let mut first = FileSource::new_async(cfg.clone(), Some(schema()), codec())
            .await
            .expect("source");
        assert_eq!(next(&mut first).await.num_rows(), 1);
        // Let the reader queue the rest: `b`'s batch and both end markers.
        tokio::time::sleep(Duration::from_millis(200)).await;
        first.finish().await.expect("finish");
        drop(first);

        let mut second = FileSource::new_async(cfg, Some(schema()), codec())
            .await
            .expect("source");
        let rows = next(&mut second).await.num_rows() + next(&mut second).await.num_rows();
        assert_eq!(rows, 2, "both files are read again");
    }

    #[tokio::test]
    async fn a_literal_path_with_glob_characters_is_read() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("report[1].ndjson");
        std::fs::write(&path, "{\"id\":7}\n{\"id\":8}\n").expect("seed");
        let mut source =
            FileSource::new_async(FileSourceConfig::new(&path), Some(schema()), codec())
                .await
                .expect("source");
        assert_eq!(drain_rows(&mut source).await, 2);
    }

    #[test]
    fn glob_match_cases() {
        assert!(glob_match("a?c.csv", "abc.csv"));
        assert!(glob_match("[!a]*.csv", "b1.csv"));
        assert!(!glob_match("[a-c].csv", "d.csv"));
        assert!(glob_match("**/x.csv", "p/q/x.csv"));
        assert_eq!(
            split_glob_root(Path::new("/d/*.csv")),
            (PathBuf::from("/d"), "*.csv".to_string())
        );
    }

    #[tokio::test]
    async fn the_scan_skips_hidden_files_and_directories() {
        let dir = TempDir::new().expect("temp dir");
        for name in ["a.ndjson", ".b.ndjson.tmp", "_c.ndjson"] {
            std::fs::write(dir.path().join(name), "{\"id\":1}\n").expect("seed");
        }
        std::fs::create_dir(dir.path().join("_delta_log")).expect("mkdir");
        std::fs::write(
            dir.path().join("_delta_log").join("x.ndjson"),
            "{\"id\":1}\n",
        )
        .expect("seed");
        std::fs::create_dir(dir.path().join("metadata")).expect("mkdir");
        std::fs::write(dir.path().join("metadata").join("m.ndjson"), "{\"id\":1}\n").expect("seed");
        let mut config = FileSourceConfig::new(dir.path());
        config.glob = Some("**/*.ndjson*".to_string());
        let found = discover_matching_files(&config, None, None).expect("scan");
        let mut names: Vec<String> = found
            .iter()
            .map(|(p, _)| {
                p.strip_prefix(dir.path())
                    .unwrap()
                    .to_string_lossy()
                    .replace('\\', "/")
            })
            .collect();
        names.sort();
        assert_eq!(names, ["a.ndjson", "metadata/m.ndjson"]);
    }
}
