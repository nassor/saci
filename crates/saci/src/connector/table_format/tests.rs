//! Cross-module pipeline tests for the table formats.

#[cfg(feature = "codec-parquet")]
mod pipeline {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use serde_json::Value;

    use super::super::*;
    use crate::codec::Codec;
    use crate::codec::parquet::ParquetCodec;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]))
    }

    fn rows(ids: &[i64], names: &[&str]) -> StagedTableFile {
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(names.to_vec())),
            ],
        )
        .expect("batch");
        StagedTableFile::Rows {
            partition_values: BTreeMap::new(),
            schema: schema(),
            batches: vec![batch],
        }
    }

    fn merge_config() -> TableFormatSinkConfig {
        TableFormatSinkConfig {
            kind: TableFormatKind::Delta,
            write_mode: TableWriteMode::Merge,
            merge_keys: vec!["id".to_string()],
            schema_evolution: false,
            compact_min_files: None,
            compact_target_bytes: 134_217_728,
            max_commit_retries: 3,
        }
    }

    fn log_actions(root: &std::path::Path, version: u64) -> Vec<Value> {
        std::fs::read_to_string(root.join(format!("_delta_log/{version:020}.json")))
            .expect("commit file")
            .lines()
            .map(|l| serde_json::from_str(l).expect("one JSON action per line"))
            .collect()
    }

    #[tokio::test]
    async fn a_delta_commit_is_spec_shaped_and_a_merge_removes_what_it_rewrites() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let storage = LocalTableStorage::new(dir.path());
        let codec: Arc<dyn Codec> = Arc::new(ParquetCodec::new());
        let cfg = merge_config();
        let mut cache = None;

        let mut staged = vec![rows(&[1, 2], &["a", "b"])];
        let v0 = commit_table_write(
            &storage,
            &cfg,
            &codec,
            FileCompression::None,
            &schema(),
            &[],
            &mut staged,
            ".parquet",
            &mut cache,
            None,
        )
        .await
        .expect("create");
        assert_eq!(v0, 0);

        let log0 = log_actions(dir.path(), 0);
        let kinds: Vec<&str> = log0
            .iter()
            .filter_map(|a| {
                a.as_object()
                    .and_then(|o| o.keys().next())
                    .map(String::as_str)
            })
            .collect();
        assert!(kinds.contains(&"protocol"), "{kinds:?}");
        assert!(kinds.contains(&"metaData"), "{kinds:?}");
        let add = log0
            .iter()
            .find_map(|a| a.get("add"))
            .expect("the creating commit adds the file");
        assert_eq!(add["dataChange"], true);
        let stats: Value =
            serde_json::from_str(add["stats"].as_str().expect("stats is a JSON string"))
                .expect("stats");
        assert_eq!(stats["numRecords"], 2);
        assert_eq!(stats["minValues"]["id"], 1);
        assert_eq!(stats["maxValues"]["id"], 2);

        // Key 2 is upserted: the file that held it is removed and its rows rewritten.
        let mut staged = vec![rows(&[2, 3], &["b2", "c"])];
        let v1 = commit_table_write(
            &storage,
            &cfg,
            &codec,
            FileCompression::None,
            &schema(),
            &[],
            &mut staged,
            ".parquet",
            &mut cache,
            None,
        )
        .await
        .expect("merge");
        assert_eq!(v1, 1);
        assert!(staged.is_empty(), "a landed commit drains what it staged");
        let log1 = log_actions(dir.path(), 1);
        assert!(log1.iter().any(|a| a.get("remove").is_some()), "{log1:?}");
        assert!(log1.iter().any(|a| a.get("add").is_some()), "{log1:?}");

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
        assert_eq!(snap.version, Some(1));
        assert_eq!(snap.files.iter().map(|f| f.num_records).sum::<u64>(), 3);
    }

    #[test]
    fn a_table_sink_refuses_what_no_reader_could_open() {
        let cfg = merge_config();
        let fields = schema();
        cfg.validate_for_sink("S", "csv", false, true, &fields, &[])
            .expect_err("a table writes Parquet");
        cfg.validate_for_sink("S", "parquet", true, true, &fields, &[])
            .expect_err("whole-file compression would hide the Parquet footer");
        cfg.validate_for_sink("S", "parquet", false, true, &fields, &[])
            .expect("plain Parquet is fine");
    }

    fn dated_schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("dt", DataType::Utf8, false),
        ])
    }

    #[test]
    fn a_merge_whose_keys_leave_out_a_partition_column_is_refused() {
        let cfg = merge_config();
        let e = cfg
            .validate_for_sink(
                "S",
                "parquet",
                false,
                true,
                &dated_schema(),
                &["dt".to_string()],
            )
            .expect_err("a merge finds a key only in the row's own partition");
        assert_eq!(e.category(), "configuration");
        assert!(
            e.message()
                .contains("needs every partition_by column in merge_keys; 'dt' is missing"),
            "{e}"
        );
        let cfg = TableFormatSinkConfig {
            merge_keys: vec!["id".to_string(), "dt".to_string()],
            ..merge_config()
        };
        cfg.validate_for_sink(
            "S",
            "parquet",
            false,
            true,
            &dated_schema(),
            &["dt".to_string()],
        )
        .expect("every partition column is a key");
    }

    #[test]
    fn a_merge_key_missing_from_the_schema_is_refused() {
        let cfg = TableFormatSinkConfig {
            merge_keys: vec!["nope".to_string()],
            ..merge_config()
        };
        let e = cfg
            .validate_for_sink("S", "parquet", false, true, &schema(), &[])
            .expect_err("the key is not a column");
        assert_eq!(e.category(), "configuration");
        assert!(
            e.message()
                .contains("merge_keys column 'nope' is not in the sink schema"),
            "{e}"
        );
    }

    #[test]
    fn a_delta_source_refuses_outer_compression() {
        let cfg = TableFormatSourceConfig {
            kind: TableFormatKind::Delta,
            version: None,
            timestamp_as_of: None,
            schema_evolution: false,
        };
        let e = cfg
            .validate_for_source("S", "parquet", FileCompression::Gzip)
            .expect_err("Delta data files are plain Parquet");
        assert_eq!(e.category(), "configuration");
        assert!(e.message().contains("remove 'compression'"), "{e}");
        cfg.validate_for_source("S", "parquet", FileCompression::None)
            .expect("no outer compression is fine");
    }
}

/// Compaction and merge: what they touch, what they stream, what they survive.
#[cfg(feature = "codec-parquet")]
mod maintenance {
    use std::sync::Mutex;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::DataType;
    use serde_json::Value;
    use tempfile::TempDir;

    use super::super::*;
    use crate::codec::BatchReader;
    use crate::codec::parquet::ParquetCodec;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]))
    }

    fn codec() -> Arc<dyn Codec> {
        Arc::new(ParquetCodec::new())
    }

    fn config(mode: TableWriteMode, compact_min_files: Option<usize>) -> TableFormatSinkConfig {
        TableFormatSinkConfig {
            kind: TableFormatKind::Delta,
            write_mode: mode,
            merge_keys: vec!["id".to_string()],
            schema_evolution: false,
            compact_min_files,
            compact_target_bytes: 128 << 20,
            max_commit_retries: 3,
        }
    }

    fn batch(ids: &[i64], names: &[&str]) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(names.to_vec())),
            ],
        )
        .expect("batch")
    }

    /// Write a data file and stage it, claiming `size` bytes when given.
    async fn written(
        storage: &dyn TableStorage,
        ids: &[i64],
        names: &[&str],
        size: Option<u64>,
    ) -> StagedTableFile {
        let batch = batch(ids, names);
        let rel = format!("part-{}.parquet", unique_token());
        let bytes = encode_table_file(
            &codec(),
            &schema(),
            std::slice::from_ref(&batch),
            FileCompression::None,
            &rel,
        )
        .expect("encode");
        let mut entry =
            compute_file_stats(&[batch], rel.clone(), bytes.len() as u64, BTreeMap::new());
        if let Some(size) = size {
            entry.size = size;
        }
        storage.put_bytes(&rel, bytes).await.expect("data file");
        StagedTableFile::Written {
            entry,
            schema: schema(),
        }
    }

    async fn commit(
        storage: &dyn TableStorage,
        cfg: &TableFormatSinkConfig,
        codec: &Arc<dyn Codec>,
        staged: &mut Vec<StagedTableFile>,
        cache: &mut Option<TableSnapshot>,
    ) -> Result<u64, SaciError> {
        commit_table_write(
            storage,
            cfg,
            codec,
            FileCompression::None,
            &schema(),
            &[],
            staged,
            ".parquet",
            cache,
            None,
        )
        .await
    }

    async fn head(storage: &dyn TableStorage) -> TableSnapshot {
        load_snapshot(
            storage,
            TableFormatKind::Delta,
            None,
            None,
            LoadScope::Rows(None),
            None,
        )
        .await
        .expect("snapshot")
    }

    /// Every `(id, name)` the table holds, sorted.
    async fn table_rows(storage: &dyn TableStorage) -> Vec<(i64, String)> {
        let snap = head(storage).await;
        let mut out = Vec::new();
        for file in &snap.files {
            let plan = file_read_plan(storage, &snap, file).await.expect("plan");
            let batches = decode_table_file(
                storage,
                file,
                &codec(),
                FileCompression::None,
                Some(&schema()),
                false,
                plan,
            )
            .await
            .expect("decode");
            for b in &batches {
                let ids = b
                    .column_by_name("id")
                    .expect("id")
                    .as_primitive::<Int64Type>();
                let names = b.column_by_name("name").expect("name").as_string::<i32>();
                for i in 0..b.num_rows() {
                    out.push((ids.value(i), names.value(i).to_string()));
                }
            }
        }
        out.sort();
        out
    }

    fn log_actions(root: &std::path::Path, version: u64) -> Vec<Value> {
        std::fs::read_to_string(root.join(format!("_delta_log/{version:020}.json")))
            .expect("commit file")
            .lines()
            .map(|l| serde_json::from_str(l).expect("one JSON action per line"))
            .collect()
    }

    fn actions<'a>(log: &'a [Value], kind: &str) -> Vec<&'a Value> {
        log.iter().filter_map(|a| a.get(kind)).collect()
    }

    /// A codec that records the row count of every batch written through it.
    struct Spy {
        inner: Arc<dyn Codec>,
        writes: Arc<Mutex<Vec<usize>>>,
    }

    impl Codec for Spy {
        fn format(&self) -> &'static str {
            self.inner.format()
        }

        fn open_reader(
            &self,
            input: ReadInput,
            declared: Option<Arc<Schema>>,
        ) -> Result<Box<dyn BatchReader>, SaciError> {
            self.inner.open_reader(input, declared)
        }

        fn open_writer(
            &self,
            output: Box<dyn std::io::Write + Send>,
            schema: Arc<Schema>,
        ) -> Result<Box<dyn BatchWriter>, SaciError> {
            Ok(Box::new(SpyWriter {
                inner: self.inner.open_writer(output, schema)?,
                writes: Arc::clone(&self.writes),
            }))
        }
    }

    struct SpyWriter {
        inner: Box<dyn BatchWriter>,
        writes: Arc<Mutex<Vec<usize>>>,
    }

    impl BatchWriter for SpyWriter {
        fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
            self.writes.lock().unwrap().push(batch.num_rows());
            self.inner.write_batch(batch)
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

    /// A local table whose `put_bytes` fails for paths containing `needle`.
    struct FailPuts {
        inner: LocalTableStorage,
        needle: &'static str,
    }

    #[async_trait]
    impl TableStorage for FailPuts {
        async fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedFile>, SaciError> {
            self.inner.list_prefix(prefix).await
        }

        async fn list_from(&self, prefix: &str, after: &str) -> Result<Vec<ListedFile>, SaciError> {
            self.inner.list_from(prefix, after).await
        }

        async fn get_bytes(&self, rel_path: &str) -> Result<Option<Bytes>, SaciError> {
            self.inner.get_bytes(rel_path).await
        }

        async fn get_range(
            &self,
            rel_path: &str,
            start: u64,
            len: u64,
        ) -> Result<Option<Bytes>, SaciError> {
            self.inner.get_range(rel_path, start, len).await
        }

        async fn put_bytes(&self, rel_path: &str, bytes: Vec<u8>) -> Result<(), SaciError> {
            if rel_path.contains(self.needle) {
                return Err(SaciError::generic("injected put failure"));
            }
            self.inner.put_bytes(rel_path, bytes).await
        }

        async fn put_if_not_exists(
            &self,
            rel_path: &str,
            bytes: Vec<u8>,
        ) -> Result<bool, SaciError> {
            self.inner.put_if_not_exists(rel_path, bytes).await
        }

        fn relative_to_root(&self, uri: &str) -> Option<String> {
            self.inner.relative_to_root(uri)
        }

        fn location(&self) -> String {
            self.inner.location()
        }
    }

    /// A local table whose Delta log puts lose the race: every one when
    /// `always_lose`, otherwise the first one after `rival` is set, which first
    /// lands the rival's files as a competing append.
    struct Racing {
        inner: LocalTableStorage,
        always_lose: bool,
        rival: Mutex<Option<Vec<StagedTableFile>>>,
        log_puts: std::sync::atomic::AtomicUsize,
    }

    impl Racing {
        fn new(dir: &TempDir, always_lose: bool) -> Self {
            Self {
                inner: LocalTableStorage::new(dir.path()),
                always_lose,
                rival: Mutex::new(None),
                log_puts: std::sync::atomic::AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl TableStorage for Racing {
        async fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedFile>, SaciError> {
            self.inner.list_prefix(prefix).await
        }

        async fn list_from(&self, prefix: &str, after: &str) -> Result<Vec<ListedFile>, SaciError> {
            self.inner.list_from(prefix, after).await
        }

        async fn get_bytes(&self, rel_path: &str) -> Result<Option<Bytes>, SaciError> {
            self.inner.get_bytes(rel_path).await
        }

        async fn get_range(
            &self,
            rel_path: &str,
            start: u64,
            len: u64,
        ) -> Result<Option<Bytes>, SaciError> {
            self.inner.get_range(rel_path, start, len).await
        }

        async fn put_bytes(&self, rel_path: &str, bytes: Vec<u8>) -> Result<(), SaciError> {
            self.inner.put_bytes(rel_path, bytes).await
        }

        async fn put_if_not_exists(
            &self,
            rel_path: &str,
            bytes: Vec<u8>,
        ) -> Result<bool, SaciError> {
            if rel_path.starts_with("_delta_log/") && rel_path.ends_with(".json") {
                self.log_puts
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if self.always_lose {
                    return Ok(false);
                }
                let rival = self.rival.lock().unwrap().take();
                if let Some(mut staged) = rival {
                    let cfg = config(TableWriteMode::Append, None);
                    commit(&self.inner, &cfg, &codec(), &mut staged, &mut None)
                        .await
                        .expect("the rival's append lands");
                    return Ok(false);
                }
            }
            self.inner.put_if_not_exists(rel_path, bytes).await
        }

        fn relative_to_root(&self, uri: &str) -> Option<String> {
            self.inner.relative_to_root(uri)
        }

        fn location(&self) -> String {
            self.inner.location()
        }
    }

    #[tokio::test]
    async fn a_lost_race_reloads_and_lands() {
        let dir = TempDir::new().expect("temp dir");
        let storage = Racing::new(&dir, false);
        let cfg = config(TableWriteMode::Append, None);
        let mut cache = None;
        let mut staged = vec![written(&storage, &[1], &["a"], None).await];
        let version = commit(&storage, &cfg, &codec(), &mut staged, &mut cache)
            .await
            .expect("create");
        assert_eq!(version, 0);

        let rival = vec![written(&storage.inner, &[2], &["b"], None).await];
        *storage.rival.lock().unwrap() = Some(rival);
        let mut staged = vec![written(&storage, &[3], &["c"], None).await];
        let version = commit(&storage, &cfg, &codec(), &mut staged, &mut cache)
            .await
            .expect("the append lands after the rival's");
        assert_eq!(version, 2, "the rival took version 1");
        assert_eq!(
            table_rows(&storage).await,
            [
                (1, "a".to_string()),
                (2, "b".to_string()),
                (3, "c".to_string())
            ]
        );
    }

    #[tokio::test]
    async fn commit_retries_are_exhausted() {
        let dir = TempDir::new().expect("temp dir");
        let storage = Racing::new(&dir, true);
        let cfg = config(TableWriteMode::Append, None);
        let mut staged = vec![written(&storage, &[1], &["a"], None).await];
        let e = commit(&storage, &cfg, &codec(), &mut staged, &mut None)
            .await
            .expect_err("every attempt loses");
        assert!(
            e.message().contains("optimistic commit failed after"),
            "{e}"
        );
        assert_eq!(
            storage.log_puts.load(std::sync::atomic::Ordering::SeqCst),
            4,
            "max_commit_retries 3 is one attempt and three retries"
        );
        assert_eq!(staged.len(), 1, "a failed commit keeps what it staged");
    }

    #[tokio::test]
    async fn compaction_skips_large_files_and_streams() {
        let dir = TempDir::new().expect("temp dir");
        let storage = LocalTableStorage::new(dir.path());
        let writes = Arc::new(Mutex::new(Vec::new()));
        let spy: Arc<dyn Codec> = Arc::new(Spy {
            inner: codec(),
            writes: Arc::clone(&writes),
        });
        // Declared sizes: two small files and one past the 128 MiB target.
        let mut staged = vec![
            written(&storage, &[1, 2, 3], &["a", "b", "c"], Some(1024)).await,
            written(&storage, &[4, 5], &["d", "e"], Some(1024)).await,
            written(&storage, &[6], &["f"], Some(200 << 20)).await,
        ];
        let big = match &staged[2] {
            StagedTableFile::Written { entry, .. } => entry.path.clone(),
            StagedTableFile::Rows { .. } => unreachable!("staged as written"),
        };
        let version = commit(
            &storage,
            &config(TableWriteMode::Append, Some(2)),
            &spy,
            &mut staged,
            &mut None,
        )
        .await
        .expect("append and compact");
        assert_eq!(version, 1, "the compaction is the second commit");

        let log = log_actions(dir.path(), 1);
        let removes = actions(&log, "remove");
        let adds = actions(&log, "add");
        assert_eq!(removes.len(), 2, "{log:?}");
        assert_eq!(adds.len(), 1, "{log:?}");
        assert!(
            removes.iter().all(|r| r["path"] != big.as_str()),
            "the large file is left alone"
        );
        assert!(
            removes
                .iter()
                .chain(&adds)
                .all(|a| a["dataChange"] == false)
        );
        assert!(
            adds[0]["path"]
                .as_str()
                .expect("path")
                .starts_with("compact-")
        );

        // Each input file went through the writer on its own: no batch of all five rows.
        let mut writes = writes.lock().unwrap().clone();
        writes.sort_unstable();
        assert_eq!(
            writes,
            [2, 3],
            "one write per input batch, never a concatenation"
        );

        let snap = head(&storage).await;
        assert_eq!(snap.files.len(), 2);
        assert!(snap.files.iter().any(|f| f.path == big));
        assert_eq!(
            snap.files
                .iter()
                .find(|f| f.path != big)
                .map(|f| f.num_records),
            Some(5)
        );
    }

    #[tokio::test]
    async fn failed_compaction_does_not_fail_a_landed_commit() {
        let dir = TempDir::new().expect("temp dir");
        let storage = FailPuts {
            inner: LocalTableStorage::new(dir.path()),
            needle: "compact-",
        };
        let cfg = config(TableWriteMode::Append, Some(2));
        let mut cache = None;
        let mut staged = vec![
            written(&storage, &[1], &["a"], None).await,
            written(&storage, &[2], &["b"], None).await,
        ];
        let version = commit(&storage, &cfg, &codec(), &mut staged, &mut cache)
            .await
            .expect("the append landed, so the call succeeds");
        assert_eq!(version, 0);
        assert!(staged.is_empty(), "a landed commit drains what it staged");
        assert!(
            !dir.path()
                .join("_delta_log/00000000000000000001.json")
                .exists(),
            "no compaction commit"
        );

        // The next call is not poisoned: it appends, fails to compact again, and lands.
        let mut staged = vec![written(&storage, &[3], &["c"], None).await];
        let version = commit(&storage, &cfg, &codec(), &mut staged, &mut cache)
            .await
            .expect("a second append");
        assert_eq!(version, 1);
        let snap = head(&storage).await;
        assert_eq!(snap.files.len(), 3);
        assert!(snap.files.iter().all(|f| !f.path.starts_with("compact-")));
        assert!(
            !dir.path()
                .join("_delta_log/00000000000000000002.json")
                .exists()
        );
        assert_eq!(
            table_rows(&storage).await,
            [
                (1, "a".to_string()),
                (2, "b".to_string()),
                (3, "c".to_string())
            ]
        );
    }

    #[tokio::test]
    async fn merge_rewrites_only_files_with_touched_keys() {
        let dir = TempDir::new().expect("temp dir");
        let storage = LocalTableStorage::new(dir.path());
        let mut cache = None;
        let mut staged = vec![
            written(&storage, &[1, 2], &["a", "b"], None).await,
            written(&storage, &[3, 4], &["c", "d"], None).await,
            written(&storage, &[5, 6], &["e", "f"], None).await,
        ];
        commit(
            &storage,
            &config(TableWriteMode::Append, None),
            &codec(),
            &mut staged,
            &mut cache,
        )
        .await
        .expect("append");
        let before = head(&storage).await;
        let touched = before
            .files
            .iter()
            .find(|f| f.columns["id"].lower == Some(StatValue::Int(3)))
            .expect("the file holding key 4")
            .path
            .clone();

        // Key 4 changes and key 7 is new; the files of keys 1,2 and 5,6 are not touched.
        let mut staged = vec![StagedTableFile::Rows {
            partition_values: BTreeMap::new(),
            schema: schema(),
            batches: vec![batch(&[4, 7], &["d2", "g"])],
        }];
        let version = commit(
            &storage,
            &config(TableWriteMode::Merge, None),
            &codec(),
            &mut staged,
            &mut cache,
        )
        .await
        .expect("merge");
        assert_eq!(version, 1);

        let log = log_actions(dir.path(), 1);
        let removes: Vec<&str> = actions(&log, "remove")
            .iter()
            .map(|r| r["path"].as_str().expect("path"))
            .collect();
        assert_eq!(
            removes,
            [touched.as_str()],
            "only the file holding key 4 is rewritten"
        );
        let adds = actions(&log, "add");
        assert_eq!(
            adds.len(),
            2,
            "its surviving rows, and the upserted rows: {log:?}"
        );
        assert!(
            adds.iter()
                .all(|a| a["path"].as_str().expect("path").starts_with("merge-"))
        );

        assert_eq!(head(&storage).await.files.len(), 4);
        assert_eq!(
            table_rows(&storage).await,
            ["a", "b", "c", "d2", "e", "f", "g"]
                .iter()
                .zip([1, 2, 3, 4, 5, 6, 7])
                .map(|(n, i)| (i, (*n).to_string()))
                .collect::<Vec<_>>()
        );
    }
}
