//! [`FileSource`]: local-file, glob, directory-watch, Hive-partitioned, and
//! lakehouse-table [`Source`] read through a codec.
//!
//! One dedicated OS thread drives the codec's [`BatchReader`] and pushes
//! batches down a bounded channel; [`Source::next_batch`] awaits that channel.
//! The executor never blocks on the disk and large files are never materialised
//! in full.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use async_trait::async_trait;
use tokio::sync::mpsc;

use crate::codec::{BatchReader, Codec};
use crate::connector::compression::decompress_file;
use crate::connector::file::FileSourceConfig;
use crate::connector::file::config::FileWatchConfig;
use crate::connector::partition::{
    PartitionFilter, augment_batch_with_partitions, extract_hive_partitions,
};
use crate::connector::table_format::{
    DataFileEntry, LocalTableStorage, TableFormatSourceConfig, load_snapshot,
};
use crate::error::SaciError;
use crate::io::{CorruptRecord, Source};
use crate::schema::{EvolutionPolicy, evolve_batch};

/// Batches the reader thread may queue before it blocks. Four lets it stay
/// slightly ahead of the pipeline without holding much memory.
const CHANNEL_CAPACITY: usize = 4;

type DiscoveredFile = (PathBuf, Vec<(String, Option<String>)>);

struct FileStreamEnv<'a> {
    config: &'a FileSourceConfig,
    declared: Option<&'a Arc<Schema>>,
    codec: &'a Arc<dyn Codec>,
    schema_evolution: bool,
    tx: &'a mpsc::Sender<Result<RecordBatch, SaciError>>,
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

/// Local-file [`Source`]. The codec decodes; this type owns the file
/// handle(s), the reader thread and the channel.
pub struct FileSource {
    tx: Option<mpsc::Sender<Result<RecordBatch, SaciError>>>,
    worker: Mutex<Option<SourceWorker>>,
    rx: mpsc::Receiver<Result<RecordBatch, SaciError>>,
    schema: Arc<Schema>,
    estimated_rows: Option<usize>,
    skip_corrupt: Arc<AtomicBool>,
    corrupt: Arc<Mutex<Vec<CorruptRecord>>>,
}

fn has_glob_meta(path: &Path) -> bool {
    let s = path.to_string_lossy();
    s.contains('*') || s.contains('?') || s.contains('[')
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
        let path = entry.path();
        if path.is_dir() {
            // Skip lakehouse metadata directories during raw glob scans
            if path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n == "_delta_log" || n == "metadata")
            {
                continue;
            }
            collect_dir_files(root, &path, out)?;
        } else if path.is_file() {
            let rel = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            if crate::connector::partition::is_ignorable_storage_artifact(&rel) {
                continue;
            }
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
    } else if has_glob_meta(&config.path) {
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

fn load_table_snapshot_sync(
    root: &Path,
    tf: &TableFormatSourceConfig,
) -> Result<crate::connector::table_format::TableSnapshot, SaciError> {
    let storage = LocalTableStorage::new(root);
    let kind = tf.kind;
    let version = tf.version;
    let timestamp_as_of = tf.timestamp_as_of;
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| SaciError::generic(format!("FileSource: runtime init: {e}")))?;
        rt.block_on(load_snapshot(&storage, kind, version, timestamp_as_of))
    })
    .join()
    .map_err(|_| SaciError::generic("FileSource: table snapshot thread panicked"))?
}

fn filter_table_files(
    files: Vec<DataFileEntry>,
    filter: Option<&PartitionFilter>,
    schema_hint: Option<&Schema>,
) -> Result<Vec<DataFileEntry>, SaciError> {
    let Some(f) = filter else {
        return Ok(files);
    };
    let mut out = Vec::with_capacity(files.len());
    for entry in files {
        let parts: Vec<(String, Option<String>)> = entry
            .partition_values
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if f.matches_stats(&parts, &entry.min_values, &entry.max_values, schema_hint)? {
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
        if let Some(tf) = &config.table_format {
            tf.validate("FileSource")?;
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
            && !has_glob_meta(&config.path)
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
            let decompressed = decompress_file(file, config.compression, Some(&path_hint))?;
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
            });
        }

        let resolved_schema = match &schema {
            Some(s) => Arc::clone(s),
            None => infer_multi_file_schema(&config, &codec, filter.as_ref())?,
        };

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
        })
    }

    /// Spawn the background reader thread on first `next_batch` so a caller
    /// toggling [`Source::set_skip_corrupt`] after construction never races it.
    fn ensure_started(&mut self) {
        let Some(worker) = self
            .worker
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        else {
            return;
        };
        let Some(tx) = self.tx.take() else {
            return;
        };
        let skip_flag_bg = Arc::clone(&self.skip_corrupt);
        let corrupt_bg = Arc::clone(&self.corrupt);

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
        let snap = load_table_snapshot_sync(&config.path, tf)?;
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
    let decompressed = decompress_file(file, config.compression, Some(&hint))?;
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
    tx: &mpsc::Sender<Result<RecordBatch, SaciError>>,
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
                if tx.blocking_send(Ok(batch)).is_err() {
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

fn stream_one_file(
    path: &Path,
    partitions: &[(String, Option<String>)],
    env: &FileStreamEnv<'_>,
) -> Result<bool, SaciError> {
    let FileStreamEnv {
        config,
        declared,
        codec,
        schema_evolution,
        tx,
        skip_flag,
        corrupt,
    } = *env;
    let file = std::fs::File::open(path)
        .map_err(|e| SaciError::generic(format!("FileSource: cannot open {path:?}: {e}")))?;
    let hint = path.to_string_lossy();
    let mut decompressed = decompress_file(file, config.compression, Some(&hint))?;

    // If partition columns are missing from the underlying file (e.g.
    // `include_partition_columns=#false`), self-describing formats can infer
    // the file's columns directly, while non-self-describing CSV probes whether
    // the file carries the stripped or full declared schema.
    let reader_declared = if codec.format() == "csv" {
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
                if final_batch.num_rows() > 0 && tx.blocking_send(Ok(final_batch)).is_err() {
                    return Ok(false);
                }
            }
            Err(e) => return Err(e),
        }
    }
}

fn run_multi_file_worker(
    config: &FileSourceConfig,
    declared: Option<&Arc<Schema>>,
    codec: &Arc<dyn Codec>,
    filter: Option<&PartitionFilter>,
    tx: &mpsc::Sender<Result<RecordBatch, SaciError>>,
    skip_flag: &AtomicBool,
    corrupt: &Mutex<Vec<CorruptRecord>>,
) -> Result<(), SaciError> {
    if let Some(tf) = &config.table_format {
        let snap = load_table_snapshot_sync(&config.path, tf)?;
        let schema_hint = declared.map(Arc::as_ref).or(snap.schema.as_deref());
        let files = filter_table_files(snap.files, filter, schema_hint)?;
        for entry in files {
            let mut full_path = config.path.clone();
            for seg in entry.path.split('/').filter(|s| !s.is_empty()) {
                full_path.push(seg);
            }
            let parts: Vec<(String, Option<String>)> = entry.partition_values.into_iter().collect();
            let env = FileStreamEnv {
                config,
                declared,
                codec,
                schema_evolution: tf.schema_evolution,
                tx,
                skip_flag,
                corrupt,
            };
            let ok = stream_one_file(&full_path, &parts, &env)?;
            if !ok {
                return Ok(());
            }
        }
        return Ok(());
    }

    if let Some(watch) = &config.watch {
        return run_watch_worker(
            config, watch, declared, codec, filter, tx, skip_flag, corrupt,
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
            tx,
            skip_flag,
            corrupt,
        };
        let ok = stream_one_file(&path, part_arg, &env)?;
        if !ok {
            break;
        }
    }
    Ok(())
}

type WatchStateMap = BTreeMap<String, (u64, u128)>;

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
    tx: &mpsc::Sender<Result<RecordBatch, SaciError>>,
    skip_flag: &AtomicBool,
    corrupt: &Mutex<Vec<CorruptRecord>>,
) -> Result<(), SaciError> {
    let mut seen = load_watch_state(watch.state_path.as_ref());
    let mut pending: HashMap<PathBuf, (u64, u128, Instant)> = HashMap::new();
    let settle = Duration::from_millis(watch.settle_ms);
    let poll = Duration::from_millis(watch.poll_interval_ms.max(10));

    loop {
        if tx.is_closed() {
            return Ok(());
        }
        let candidates = discover_matching_files(config, filter, declared.map(Arc::as_ref))?;
        let live_paths: std::collections::HashSet<PathBuf> =
            candidates.iter().map(|(p, _)| p.clone()).collect();
        pending.retain(|k, _| live_paths.contains(k));
        let now = Instant::now();
        for (path, parts) in candidates {
            let key = path.to_string_lossy().to_string();
            let Ok(sig) = file_signature(&path) else {
                continue;
            };
            if seen.get(&key) == Some(&sig) {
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
                tx,
                skip_flag,
                corrupt,
            };
            let ok = stream_one_file(&path, part_arg, &env)?;
            if !ok {
                return Ok(());
            }
            seen.insert(key, sig);
            save_watch_state(watch.state_path.as_ref(), &seen)?;
        }

        if watch.stop_at_end {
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
        match self.rx.recv().await {
            Some(Ok(batch)) => Ok(Some(batch)),
            Some(Err(e)) => Err(e),
            None => Ok(None),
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
}
