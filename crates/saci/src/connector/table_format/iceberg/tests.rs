//! Iceberg v2 tests: metadata, manifests, commits, reads and deletes, over a
//! local directory and an in-memory object store. External engines are checked
//! by `tests/iceberg_interop.rs`.

use std::sync::Mutex;

use arrow_array::{Int32Array, Int64Array, RecordBatch, StringArray};
use async_trait::async_trait;
use tempfile::TempDir;

use super::super::{ListedFile, LocalTableStorage, StatValue};
use super::*;

// ── Fixtures ──────────────────────────────────────────────────────────────

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
    ]))
}

fn file(rel: &str, region: Option<&str>, rows: u64) -> DataFileEntry {
    let mut columns = BTreeMap::new();
    columns.insert(
        "id".to_string(),
        ColumnStats {
            null_count: 0,
            nan_count: None,
            lower: Some(StatValue::Int(1)),
            upper: Some(StatValue::Int(rows as i64)),
        },
    );
    if let Some(r) = region {
        columns.insert(
            "region".to_string(),
            ColumnStats {
                null_count: 0,
                nan_count: None,
                lower: Some(StatValue::Utf8(r.to_string())),
                upper: Some(StatValue::Utf8(r.to_string())),
            },
        );
    }
    DataFileEntry {
        path: rel.to_string(),
        size: 100 * rows,
        num_records: rows,
        partition_values: region
            .map(|r| BTreeMap::from([("region".to_string(), Some(r.to_string()))]))
            .unwrap_or_default(),
        columns,
        deletion_vector: None,
        raw_stats: None,
    }
}

/// Commit `added` and `removed` on top of what `storage` holds now.
async fn commit_with(
    storage: &dyn TableStorage,
    op: TableOp,
    added: &[DataFileEntry],
    removed: &[DataFileEntry],
    partition_by: &[&str],
) -> Result<Option<u64>, SaciError> {
    let partition_by: Vec<String> = partition_by.iter().map(ToString::to_string).collect();
    let scope = if removed.is_empty() {
        LoadScope::Header
    } else {
        LoadScope::Files(None)
    };
    let snapshot = load_snapshot(storage, None, None, scope).await?;
    let plan = resolve_write_plan(storage, &schema(), &partition_by, false).await?;
    let arrow = plan.arrow_schema();
    commit(
        storage,
        &TableCommit {
            snapshot: &snapshot,
            schema: &arrow,
            partition_columns: &partition_by,
            materialize_partition_columns: true,
            added,
            removed,
            op,
            plan: Some(&plan),
        },
    )
    .await
}

async fn read_json(storage: &dyn TableStorage, rel: &str) -> Json {
    let bytes = storage.get_bytes(rel).await.unwrap().expect(rel);
    serde_json::from_slice(&bytes).unwrap()
}

async fn latest_meta(storage: &dyn TableStorage) -> Json {
    let hint = storage.get_bytes(HINT).await.unwrap().expect("a hint");
    let n = String::from_utf8(hint.to_vec()).unwrap();
    read_json(storage, &format!("metadata/v{n}.metadata.json")).await
}

async fn files_at(storage: &dyn TableStorage, version: Option<u64>) -> Vec<String> {
    let snap = load_snapshot(storage, version, None, LoadScope::Files(None))
        .await
        .unwrap();
    let mut paths: Vec<String> = snap.files.iter().map(|f| f.path.clone()).collect();
    paths.sort();
    paths
}

/// A storage that records the paths it is asked to read.
struct Counting {
    inner: LocalTableStorage,
    gets: Mutex<Vec<String>>,
}

impl Counting {
    fn new(dir: &TempDir) -> Self {
        Self {
            inner: LocalTableStorage::new(dir.path()),
            gets: Mutex::new(Vec::new()),
        }
    }

    fn clear(&self) {
        self.gets.lock().unwrap().clear();
    }

    fn gets(&self, matching: impl Fn(&str) -> bool) -> usize {
        self.gets
            .lock()
            .unwrap()
            .iter()
            .filter(|p| matching(p))
            .count()
    }
}

fn is_manifest(p: &str) -> bool {
    p.contains("-m") && p.ends_with(".avro") && !p.contains("snap-")
}

fn is_list(p: &str) -> bool {
    p.contains("snap-") && p.ends_with(".avro")
}

#[async_trait]
impl TableStorage for Counting {
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedFile>, SaciError> {
        self.inner.list_prefix(prefix).await
    }
    async fn list_from(&self, prefix: &str, after: &str) -> Result<Vec<ListedFile>, SaciError> {
        self.inner.list_from(prefix, after).await
    }
    async fn get_bytes(&self, rel_path: &str) -> Result<Option<Bytes>, SaciError> {
        self.gets.lock().unwrap().push(rel_path.to_string());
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
    async fn put_if_not_exists(&self, rel_path: &str, bytes: Vec<u8>) -> Result<bool, SaciError> {
        self.inner.put_if_not_exists(rel_path, bytes).await
    }
    fn relative_to_root(&self, uri: &str) -> Option<String> {
        self.inner.relative_to_root(uri)
    }
    fn location(&self) -> String {
        self.inner.location()
    }
}

fn two_column_schema() -> IcebergSchema {
    IcebergSchema {
        schema_id: 0,
        fields: vec![
            IField {
                id: 1,
                name: "id".into(),
                required: true,
                ty: IType::Long,
                doc: None,
            },
            IField {
                id: 2,
                name: "region".into(),
                required: false,
                ty: IType::String,
                doc: None,
            },
        ],
    }
}

fn plain_entry(path: &str, status: i32, content: i32, seq: Option<i64>) -> ManifestEntry {
    ManifestEntry {
        status,
        snapshot_id: Some(7),
        sequence_number: seq,
        file_sequence_number: seq,
        file: DataFile {
            content,
            path: path.to_string(),
            format: "PARQUET".to_string(),
            partition: Vec::new(),
            record_count: 3,
            size: 300,
            value_counts: BTreeMap::new(),
            null_value_counts: BTreeMap::new(),
            nan_value_counts: BTreeMap::new(),
            lower_bounds: BTreeMap::new(),
            upper_bounds: BTreeMap::new(),
            referenced_data_file: None,
        },
    }
}

/// An unpartitioned table, hand-built: one manifest per `(content, sequence
/// number, entries)`, listed in one snapshot (id 7, sequence 5), as the
/// metadata file `metadata_name`.
async fn fake_table(
    storage: &LocalTableStorage,
    metadata_name: &str,
    manifests: Vec<(i32, i64, Vec<ManifestEntry>)>,
) {
    let location = storage.location();
    let schema = two_column_schema();
    let spec = PartitionSpec {
        spec_id: 0,
        fields: Vec::new(),
    };
    let header = ManifestHeader {
        schema: schema_json(&schema, None).to_string().into_bytes(),
        schema_id: b"0".to_vec(),
        spec: b"[]".to_vec(),
        spec_id: b"0".to_vec(),
        content: b"data".to_vec(),
    };
    let mut list = Vec::new();
    for (i, (content, seq, mut entries)) in manifests.into_iter().enumerate() {
        for e in &mut entries {
            if !e.file.path.contains("://") {
                e.file.path = format!("{location}/{}", e.file.path);
            }
        }
        let bytes = write_manifest(&header, &spec, &schema, &entries).unwrap();
        let rel = format!("metadata/fake-m{i}.avro");
        storage.put_bytes(&rel, bytes.clone()).await.unwrap();
        let count = |s: i32| entries.iter().filter(|e| e.status == s).count() as i32;
        list.push(ManifestFile {
            path: format!("{location}/{rel}"),
            length: bytes.len() as i64,
            spec_id: 0,
            content,
            sequence_number: seq,
            min_sequence_number: seq,
            added_snapshot_id: 7,
            added_files: count(STATUS_ADDED),
            existing_files: count(STATUS_EXISTING),
            deleted_files: count(STATUS_DELETED),
            added_rows: 0,
            existing_rows: 0,
            deleted_rows: 0,
            partitions: Some(Vec::new()),
        });
    }
    let list_bytes = write_manifest_list(&list, 7, None, 5).unwrap();
    storage
        .put_bytes("metadata/snap-7-1-fake.avro", list_bytes)
        .await
        .unwrap();
    let meta = json!({
        "format-version": 2,
        "table-uuid": "0f0f0f0f-0f0f-4f0f-8f0f-0f0f0f0f0f0f",
        "location": location,
        "last-sequence-number": 5,
        "last-updated-ms": 1000,
        "last-column-id": 2,
        "current-schema-id": 0,
        "schemas": [schema_json(&schema, None)],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": 7,
        "snapshots": [{
            "snapshot-id": 7,
            "sequence-number": 5,
            "timestamp-ms": 1000,
            "manifest-list": format!("{location}/metadata/snap-7-1-fake.avro"),
            "summary": {"operation": "append"},
            "schema-id": 0
        }],
        "snapshot-log": [{"timestamp-ms": 1000, "snapshot-id": 7}],
        "metadata-log": []
    });
    storage
        .put_bytes(
            &format!("metadata/{metadata_name}"),
            serde_json::to_vec(&meta).unwrap(),
        )
        .await
        .unwrap();
}

// ── Commit and metadata ───────────────────────────────────────────────────

#[tokio::test]
async fn commit_writes_spec_metadata() {
    let dir = TempDir::new().unwrap();
    let storage = LocalTableStorage::new(dir.path());
    let id = commit_with(
        &storage,
        TableOp::Append,
        &[
            file("data/f1.parquet", None, 2),
            file("data/f2.parquet", None, 3),
        ],
        &[],
        &[],
    )
    .await
    .unwrap()
    .expect("the first commit wins");

    let meta = read_json(&storage, "metadata/v1.metadata.json").await;
    assert_eq!(meta["format-version"], 2);
    assert!(uuid::Uuid::parse_str(meta["table-uuid"].as_str().unwrap()).is_ok());
    assert!(meta["location"].as_str().unwrap().starts_with("file://"));
    assert_eq!(meta["last-sequence-number"], 1);
    let fields = meta["schemas"][0]["fields"].as_array().unwrap();
    let ids: Vec<i64> = fields.iter().map(|f| f["id"].as_i64().unwrap()).collect();
    let required: Vec<bool> = fields
        .iter()
        .map(|f| f["required"].as_bool().unwrap())
        .collect();
    assert_eq!(ids, [1, 2]);
    assert_eq!(required, [true, false]);
    assert_eq!(meta["last-partition-id"], 999);
    assert_eq!(
        meta["current-snapshot-id"],
        meta["snapshots"][0]["snapshot-id"]
    );
    assert_eq!(meta["current-snapshot-id"].as_i64().unwrap() as u64, id);
    assert_eq!(meta["snapshots"][0]["summary"]["operation"], "append");
    assert_eq!(meta["snapshots"][0]["summary"]["total-records"], "5");
    assert_eq!(meta["snapshot-log"].as_array().unwrap().len(), 1);
    assert!(meta["metadata-log"].as_array().unwrap().is_empty());
    let hint = storage.get_bytes(HINT).await.unwrap().unwrap();
    assert_eq!(&hint[..], b"1");
}

#[tokio::test]
async fn append_reads_no_manifests() {
    let dir = TempDir::new().unwrap();
    let storage = Counting::new(&dir);
    for i in 0..3 {
        storage.clear();
        let f = file(&format!("data/f{i}.parquet"), None, 1);
        commit_with(&storage, TableOp::Append, &[f], &[], &[])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(storage.gets(is_manifest), 0, "append {i} read a manifest");
        // The load reads the list once; resolving the write plan reads metadata only.
        assert_eq!(storage.gets(is_list), usize::from(i > 0), "append {i}");
    }
    let meta = latest_meta(&storage).await;
    let list_uri = meta["snapshots"][2]["manifest-list"].as_str().unwrap();
    let rel = storage.relative_to_root(list_uri).unwrap();
    let list = read_manifest_list(&storage.get_bytes(&rel).await.unwrap().unwrap()).unwrap();
    assert_eq!(list.len(), 3);
    let earlier: Vec<String> = {
        let rel = storage
            .relative_to_root(meta["snapshots"][1]["manifest-list"].as_str().unwrap())
            .unwrap();
        read_manifest_list(&storage.get_bytes(&rel).await.unwrap().unwrap())
            .unwrap()
            .into_iter()
            .map(|m| m.path)
            .collect()
    };
    assert!(earlier.iter().all(|p| list.iter().any(|m| &m.path == p)));
    let listed = storage.list_prefix("metadata").await.unwrap();
    let count = |f: fn(&str) -> bool| listed.iter().filter(|l| f(&l.path)).count();
    assert_eq!(count(is_manifest), 3);
    assert_eq!(count(is_list), 3);
}

#[tokio::test]
async fn a_filtered_load_reads_only_the_manifests_the_filter_keeps() {
    let dir = TempDir::new().unwrap();
    let storage = Counting::new(&dir);
    commit_with(
        &storage,
        TableOp::Append,
        &[file("region=a/f1.parquet", Some("a"), 2)],
        &[],
        &["region"],
    )
    .await
    .unwrap()
    .unwrap();
    commit_with(
        &storage,
        TableOp::Append,
        &[file("region=b/f2.parquet", Some("b"), 2)],
        &[],
        &["region"],
    )
    .await
    .unwrap()
    .unwrap();
    storage.clear();
    let filter = PartitionFilter::parse("region = 'a'").unwrap();
    let snap = load_snapshot(&storage, None, None, LoadScope::Files(Some(&filter)))
        .await
        .unwrap();
    assert_eq!(storage.gets(is_manifest), 1);
    assert_eq!(snap.files.len(), 1);
    assert_eq!(snap.files[0].path, "region=a/f1.parquet");
    assert_eq!(
        snap.files[0].partition_values.get("region"),
        Some(&Some("a".to_string()))
    );
}

#[tokio::test]
async fn overwrite_and_compact_statuses() {
    let dir = TempDir::new().unwrap();
    let storage = LocalTableStorage::new(dir.path());
    let f1 = file("region=a/f1.parquet", Some("a"), 2);
    let f2 = file("region=b/f2.parquet", Some("b"), 2);
    commit_with(
        &storage,
        TableOp::Append,
        std::slice::from_ref(&f1),
        &[],
        &["region"],
    )
    .await
    .unwrap()
    .unwrap();
    commit_with(
        &storage,
        TableOp::Append,
        std::slice::from_ref(&f2),
        &[],
        &["region"],
    )
    .await
    .unwrap()
    .unwrap();
    let meta2 = latest_meta(&storage).await;
    let list2_rel = storage
        .relative_to_root(meta2["snapshots"][1]["manifest-list"].as_str().unwrap())
        .unwrap();
    let list2 = read_manifest_list(&storage.get_bytes(&list2_rel).await.unwrap().unwrap()).unwrap();
    let f2_manifest = list2
        .iter()
        .find(|m| m.sequence_number == 2)
        .unwrap()
        .path
        .clone();

    let f3 = file("region=a/f3.parquet", Some("a"), 5);
    let overwrite = commit_with(
        &storage,
        TableOp::Overwrite,
        std::slice::from_ref(&f3),
        std::slice::from_ref(&f1),
        &["region"],
    )
    .await
    .unwrap()
    .unwrap();
    let ops: Vec<String> = latest_meta(&storage).await["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["summary"]["operation"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(ops, ["append", "append", "overwrite"]);
    assert_eq!(
        files_at(&storage, None).await,
        ["region=a/f3.parquet", "region=b/f2.parquet"]
    );

    // The manifest that held f1 was rewritten with f1 DELETED; f2's is untouched.
    let meta3 = latest_meta(&storage).await;
    let list3_rel = storage
        .relative_to_root(meta3["snapshots"][2]["manifest-list"].as_str().unwrap())
        .unwrap();
    let list3 = read_manifest_list(&storage.get_bytes(&list3_rel).await.unwrap().unwrap()).unwrap();
    assert!(list3.iter().any(|m| m.path == f2_manifest));
    let mut deleted = None;
    for m in &list3 {
        let rel = storage.relative_to_root(&m.path).unwrap();
        let parsed = read_manifest(&storage.get_bytes(&rel).await.unwrap().unwrap(), m).unwrap();
        for e in parsed.entries {
            if e.status == STATUS_DELETED {
                deleted = Some(e);
            }
        }
    }
    let deleted = deleted.expect("f1 is listed as DELETED");
    assert!(deleted.file.path.ends_with("region=a/f1.parquet"));
    assert_eq!(deleted.snapshot_id, Some(overwrite as i64));
    assert_eq!(deleted.sequence_number, Some(1));
    assert_eq!(deleted.file_sequence_number, Some(1));

    // A compaction is a `replace`, and the next commit drops the DELETED-only manifest.
    let f4 = file("region=a/f4.parquet", Some("a"), 5);
    commit_with(
        &storage,
        TableOp::Compact,
        std::slice::from_ref(&f4),
        std::slice::from_ref(&f3),
        &["region"],
    )
    .await
    .unwrap()
    .unwrap();
    let meta4 = latest_meta(&storage).await;
    assert_eq!(meta4["snapshots"][3]["summary"]["operation"], "replace");
    commit_with(
        &storage,
        TableOp::Append,
        &[file("region=b/f5.parquet", Some("b"), 1)],
        &[],
        &["region"],
    )
    .await
    .unwrap()
    .unwrap();
    let meta5 = latest_meta(&storage).await;
    let list5_rel = storage
        .relative_to_root(meta5["snapshots"][4]["manifest-list"].as_str().unwrap())
        .unwrap();
    let list5 = read_manifest_list(&storage.get_bytes(&list5_rel).await.unwrap().unwrap()).unwrap();
    assert!(
        list5.iter().all(|m| m.added_files + m.existing_files > 0),
        "a manifest of only DELETED entries was carried on: {list5:?}"
    );
    assert_eq!(
        files_at(&storage, None).await,
        [
            "region=a/f4.parquet",
            "region=b/f2.parquet",
            "region=b/f5.parquet"
        ]
    );
}

#[tokio::test]
async fn time_travel() {
    let dir = TempDir::new().unwrap();
    let storage = LocalTableStorage::new(dir.path());
    let mut ids = Vec::new();
    for i in 0..3 {
        let f = file(&format!("data/f{i}.parquet"), None, 1);
        ids.push(
            commit_with(&storage, TableOp::Append, &[f], &[], &[])
                .await
                .unwrap()
                .unwrap(),
        );
    }
    assert_eq!(files_at(&storage, Some(ids[0])).await, ["data/f0.parquet"]);
    assert_eq!(files_at(&storage, None).await.len(), 3);
    let meta = latest_meta(&storage).await;
    let ts = |i: usize| meta["snapshot-log"][i]["timestamp-ms"].as_i64().unwrap();
    let at = load_snapshot(&storage, None, Some(ts(1)), LoadScope::Files(None))
        .await
        .unwrap();
    assert_eq!(at.version, Some(ids[1]));
    assert_eq!(at.files.len(), 2);
    let err = load_snapshot(&storage, None, Some(ts(0) - 1), LoadScope::Files(None))
        .await
        .unwrap_err();
    assert_eq!(err.category(), "configuration");
    let err = load_snapshot(&storage, Some(12345), None, LoadScope::Files(None))
        .await
        .unwrap_err();
    assert_eq!(err.category(), "configuration");
}

#[tokio::test]
async fn conflict_returns_none() {
    let dir = TempDir::new().unwrap();
    let storage = LocalTableStorage::new(dir.path());
    let base = load_snapshot(&storage, None, None, LoadScope::Header)
        .await
        .unwrap();
    let plan = resolve_write_plan(&storage, &schema(), &[], false)
        .await
        .unwrap();
    let arrow = plan.arrow_schema();
    let go = |path: &str| {
        let added = vec![file(path, None, 1)];
        let base = base.clone();
        let plan = plan.clone();
        let arrow = Arc::clone(&arrow);
        let storage = &storage;
        async move {
            commit(
                storage,
                &TableCommit {
                    snapshot: &base,
                    schema: &arrow,
                    partition_columns: &[],
                    materialize_partition_columns: true,
                    added: &added,
                    removed: &[],
                    op: TableOp::Append,
                    plan: Some(&plan),
                },
            )
            .await
        }
    };
    assert!(go("data/first.parquet").await.unwrap().is_some());
    assert!(go("data/second.parquet").await.unwrap().is_none());
    assert_eq!(files_at(&storage, None).await, ["data/first.parquet"]);
    let metadata_files: Vec<String> = storage
        .list_prefix("metadata")
        .await
        .unwrap()
        .into_iter()
        .map(|l| l.path)
        .filter(|p| p.ends_with(".metadata.json"))
        .collect();
    assert_eq!(metadata_files, ["metadata/v1.metadata.json"]);
}

// ── Schemas and ids ───────────────────────────────────────────────────────

#[test]
fn schema_rules() {
    let table = two_column_schema();
    let optional_table = IcebergSchema {
        fields: table
            .fields
            .iter()
            .map(|f| IField {
                required: false,
                ..f.clone()
            })
            .collect(),
        ..table.clone()
    };
    let sink = Schema::new(vec![
        Field::new("region", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
    ]);
    // A required sink column over an optional table column stays optional, and
    // columns match by name, not order.
    let a = assign_ids(&sink, Some((&optional_table, 2)), false).unwrap();
    assert!(!a.changed);
    assert_eq!(a.schema.fields[0].name, "id");
    assert!(!a.schema.fields[0].required);
    assert_eq!(a.schema.fields[0].id, 1);

    // An optional sink column over a required table column is refused.
    let nullable = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("region", DataType::Utf8, true),
    ]);
    let err = assign_ids(&nullable, Some((&table, 2)), true).unwrap_err();
    assert_eq!(err.category(), "configuration");
    assert!(err.message().contains("'id'"), "{err}");

    // An extra sink column needs schema_evolution, and takes the next id.
    let wider = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("note", DataType::Utf8, true),
    ]);
    let err = assign_ids(&wider, Some((&table, 2)), false).unwrap_err();
    assert!(err.message().contains("'note'"), "{err}");
    let a = assign_ids(&wider, Some((&table, 2)), true).unwrap();
    assert!(a.changed);
    assert_eq!(a.schema.schema_id, 1);
    assert_eq!(a.schema.field_by_name("note").unwrap().id, 3);
    assert_eq!(a.last_column_id, 3);
    // A new column cannot be required.
    let required_new = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("note", DataType::Utf8, false),
    ]);
    assert!(assign_ids(&required_new, Some((&table, 2)), true).is_err());
    // Widening: int -> long needs evolution.
    let narrow = IcebergSchema {
        fields: vec![IField {
            ty: IType::Int,
            ..table.fields[0].clone()
        }],
        ..table.clone()
    };
    let long = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    assert!(assign_ids(&long, Some((&narrow, 2)), false).is_err());
    let a = assign_ids(&long, Some((&narrow, 2)), true).unwrap();
    assert_eq!(a.schema.fields[0].ty, IType::Long);
    // A new table numbers nested ids in pre-order.
    let nested = Schema::new(vec![
        Field::new(
            "tags",
            DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
            true,
        ),
        Field::new("n", DataType::Int32, true),
    ]);
    let a = assign_ids(&nested, None, false).unwrap();
    assert_eq!(a.schema.fields[0].id, 1);
    assert_eq!(a.schema.fields[1].id, 3);
    assert!(matches!(
        a.schema.fields[0].ty,
        IType::List { element_id: 2, .. }
    ));
    assert_eq!(a.last_column_id, 3);
}

#[test]
fn schema_type_round_trip() {
    let fields = vec![
        Field::new("flag", DataType::Boolean, false),
        Field::new("price", DataType::Decimal128(9, 2), true),
        Field::new("code", DataType::FixedSizeBinary(4), true),
        Field::new(
            "at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new(
            "local",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new("day", DataType::Date32, true),
        Field::new(
            "tags",
            DataType::List(Arc::new(Field::new("element", DataType::Utf8, false))),
            true,
        ),
        Field::new(
            "point",
            DataType::Struct(Fields::from(vec![
                Field::new("x", DataType::Float64, false),
                Field::new("y", DataType::Float64, true),
            ])),
            true,
        ),
    ];
    let arrow = Schema::new(fields);
    let assigned = assign_ids(&arrow, None, false).unwrap();
    let json = schema_json(&assigned.schema, None);
    let parsed = parse_schema(&json).unwrap();
    assert_eq!(parsed, assigned.schema);
    let back = parsed.to_arrow().unwrap();
    assert_eq!(back.fields(), arrow.fields());
    assert_eq!(
        json["fields"][1]["type"], "decimal(9,2)",
        "written without the space the spec's examples omit"
    );
    assert_eq!(
        parse_type(&json!("decimal(9, 2)")).unwrap(),
        IType::Decimal { p: 9, s: 2 }
    );

    let map = DataType::Map(
        Arc::new(Field::new(
            "key_value",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Utf8, true),
            ])),
            false,
        )),
        false,
    );
    assert!(from_arrow("m", &map).is_err());
    assert!(from_arrow("s", &DataType::LargeUtf8).is_err());
    assert!(
        parse_type(&json!("timestamp_ns"))
            .unwrap_err()
            .message()
            .contains("timestamp_ns")
    );
}

#[test]
fn validate_sink_refusals() {
    use crate::connector::table_format::{TableFormatKind, TableFormatSinkConfig, TableWriteMode};

    let cfg = TableFormatSinkConfig {
        kind: TableFormatKind::Iceberg,
        write_mode: TableWriteMode::Append,
        merge_keys: Vec::new(),
        schema_evolution: false,
        compact_min_files: None,
        compact_target_bytes: 134_217_728,
        max_commit_retries: 3,
    };
    let ok = schema();
    cfg.validate_for_sink("S", "parquet", false, true, &ok, &["region".to_string()])
        .expect("a plain table sink is valid");
    let refuse = |format: &str,
                  compression: bool,
                  partition_columns: bool,
                  schema: &Schema,
                  by: &[String]| {
        cfg.validate_for_sink("S", format, compression, partition_columns, schema, by)
            .unwrap_err()
    };
    let with = |ty: DataType| Schema::new(vec![Field::new("c", ty, true)]);
    for (schema, needle) in [
        (with(DataType::Int16), "Int16"),
        (with(DataType::LargeUtf8), "LargeUtf8"),
        (
            with(DataType::Timestamp(TimeUnit::Millisecond, None)),
            "Millisecond",
        ),
    ] {
        let e = refuse("parquet", false, true, &schema, &[]);
        assert_eq!(e.category(), "configuration");
        assert!(e.message().contains(needle), "{e}");
    }
    let e = refuse("parquet", false, false, &ok, &[]);
    assert!(e.message().contains("include_partition_columns"), "{e}");
    let e = refuse("parquet", true, true, &ok, &[]);
    assert!(e.message().contains("compression"), "{e}");
    let e = refuse("csv", false, true, &ok, &[]);
    assert!(e.message().contains("csv"), "{e}");
    let floats = with(DataType::Float64);
    let e = refuse("parquet", false, true, &floats, &["c".to_string()]);
    assert!(e.message().contains("identity partition"), "{e}");
}

#[tokio::test]
async fn a_schema_change_takes_one_past_the_largest_schema_id() {
    let dir = TempDir::new().unwrap();
    let storage = LocalTableStorage::new(dir.path());
    commit_with(
        &storage,
        TableOp::Append,
        &[file("data/f0.parquet", None, 1)],
        &[],
        &[],
    )
    .await
    .unwrap()
    .unwrap();
    // A rollback: schemas 0, 1, 2 are listed and the current one is 1.
    let mut meta = read_json(&storage, "metadata/v1.metadata.json").await;
    let s0 = meta["schemas"][0].clone();
    let copy = |id: i64| {
        let mut s = s0.clone();
        s["schema-id"] = json!(id);
        s
    };
    meta["schemas"] = json!([s0.clone(), copy(1), copy(2)]);
    meta["current-schema-id"] = json!(1);
    storage
        .put_bytes(
            "metadata/v1.metadata.json",
            serde_json::to_vec(&meta).unwrap(),
        )
        .await
        .unwrap();

    let wider = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("note", DataType::Utf8, true),
    ]));
    let plan = resolve_write_plan(&storage, &wider, &[], true)
        .await
        .unwrap();
    let snapshot = load_snapshot(&storage, None, None, LoadScope::Header)
        .await
        .unwrap();
    let arrow = plan.arrow_schema();
    commit(
        &storage,
        &TableCommit {
            snapshot: &snapshot,
            schema: &arrow,
            partition_columns: &[],
            materialize_partition_columns: true,
            added: &[file("data/f1.parquet", None, 1)],
            removed: &[],
            op: TableOp::Append,
            plan: Some(&plan),
        },
    )
    .await
    .unwrap()
    .unwrap();
    let next = latest_meta(&storage).await;
    let ids: Vec<i64> = next["schemas"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["schema-id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, [0, 1, 2, 3]);
    assert_eq!(next["current-schema-id"], 3);
    assert_eq!(next["snapshots"][1]["schema-id"], 3);
}

#[test]
fn parses_spec_metadata_example() {
    let text = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/iceberg/example_table_metadata_v2.json"
    ));
    let found = Found {
        path: "metadata/v1.metadata.json".to_string(),
        n: 1,
        managed: true,
        bytes: Bytes::from(text.as_bytes().to_vec()),
    };
    let meta = parse_meta(found).unwrap();
    assert_eq!(meta.current.schema_id, 1);
    assert_eq!(meta.last_column_id, 3);
    assert_eq!(meta.default_spec_id, 0);
    let id = |s: Option<&Json>| s.and_then(|s| s["snapshot-id"].as_i64());
    assert_eq!(
        id(select_snapshot(&meta.json, None, None).unwrap()),
        Some(3055729675574597004)
    );
    let first = select_snapshot(&meta.json, Some(3051729675574597004), None).unwrap();
    assert_eq!(id(first), Some(3051729675574597004));
    // That snapshot names no schema: the table's current one (id 1) reads it.
    assert!(first.unwrap().get("schema-id").is_none());
    let err = select_snapshot(&meta.json, None, Some(1515100955769)).unwrap_err();
    assert_eq!(err.category(), "configuration");
    assert_eq!(
        id(select_snapshot(&meta.json, None, Some(1555100955770)).unwrap()),
        Some(3055729675574597004)
    );

    // A commit changes only the keys it owns.
    let update = MetaUpdate {
        sequence_number: 35,
        now_ms: 1_700_000_000_000,
        last_column_id: 3,
        schema: &meta.current,
        schema_is_new: false,
        snapshot: json!({"snapshot-id": 42, "sequence-number": 35, "timestamp-ms": 1_700_000_000_000_i64}),
    };
    let next = metadata_for_commit(
        &meta.json,
        Some(("file:///t/metadata/v1.metadata.json", 7)),
        &update,
    );
    assert_eq!(next["refs"]["test"]["type"], "tag");
    assert_eq!(next["refs"]["main"]["snapshot-id"], 42);
    assert_eq!(next["properties"]["read.split.target.size"], "134217728");
    assert_eq!(next["schemas"][1]["identifier-field-ids"], json!([1, 2]));
    assert_eq!(next["current-snapshot-id"], 42);
    assert_eq!(next["snapshots"].as_array().unwrap().len(), 3);
    assert_eq!(next["metadata-log"].as_array().unwrap().len(), 2);
    assert_eq!(next["sort-orders"], meta.json["sort-orders"]);
}

// ── Refusals ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn refuses_unsupported_tables() {
    // Format 3.
    let dir = TempDir::new().unwrap();
    let storage = LocalTableStorage::new(dir.path());
    fake_table(
        &storage,
        "v1.metadata.json",
        vec![(0, 5, vec![plain_entry("d.parquet", STATUS_ADDED, 0, None)])],
    )
    .await;
    let mut meta = read_json(&storage, "metadata/v1.metadata.json").await;
    meta["format-version"] = json!(3);
    storage
        .put_bytes(
            "metadata/v1.metadata.json",
            serde_json::to_vec(&meta).unwrap(),
        )
        .await
        .unwrap();
    let e = load_snapshot(&storage, None, None, LoadScope::Header)
        .await
        .unwrap_err();
    assert_eq!(e.category(), "configuration");
    assert!(e.message().contains('3'), "{e}");

    // Equality deletes, at Rows scope only.
    let dir = TempDir::new().unwrap();
    let storage = LocalTableStorage::new(dir.path());
    fake_table(
        &storage,
        "v1.metadata.json",
        vec![
            (0, 5, vec![plain_entry("d.parquet", STATUS_ADDED, 0, None)]),
            (1, 5, vec![plain_entry("eq.parquet", STATUS_ADDED, 2, None)]),
        ],
    )
    .await;
    load_snapshot(&storage, None, None, LoadScope::Files(None))
        .await
        .unwrap();
    let e = load_snapshot(&storage, None, None, LoadScope::Rows(None))
        .await
        .unwrap_err();
    assert!(e.message().contains("equality delete"), "{e}");

    // A data file that is not Parquet.
    let dir = TempDir::new().unwrap();
    let storage = LocalTableStorage::new(dir.path());
    let mut orc = plain_entry("d.orc", STATUS_ADDED, 0, None);
    orc.file.format = "ORC".to_string();
    fake_table(&storage, "v1.metadata.json", vec![(0, 5, vec![orc])]).await;
    let e = load_snapshot(&storage, None, None, LoadScope::Files(None))
        .await
        .unwrap_err();
    assert!(e.message().contains("ORC"), "{e}");

    // A catalog-named table reads, but saci will not write over it.
    let dir = TempDir::new().unwrap();
    let storage = LocalTableStorage::new(dir.path());
    fake_table(
        &storage,
        "00003-0f0f0f0f-0f0f-4f0f-8f0f-0f0f0f0f0f0f.metadata.json",
        vec![(0, 5, vec![plain_entry("d.parquet", STATUS_ADDED, 0, None)])],
    )
    .await;
    let snap = load_snapshot(&storage, None, None, LoadScope::Files(None))
        .await
        .unwrap();
    assert_eq!(snap.files.len(), 1);
    let plan = resolve_write_plan(&storage, &schema(), &[], false)
        .await
        .unwrap();
    let arrow = plan.arrow_schema();
    let e = commit(
        &storage,
        &TableCommit {
            snapshot: &snap,
            schema: &arrow,
            partition_columns: &[],
            materialize_partition_columns: true,
            added: &[file("data/x.parquet", None, 1)],
            removed: &[],
            op: TableOp::Append,
            plan: Some(&plan),
        },
    )
    .await
    .unwrap_err();
    assert!(e.message().contains("catalog-managed"), "{e}");

    // A name that is neither form is not guessed at.
    storage
        .put_bytes("metadata/strange.metadata.json", b"{}".to_vec())
        .await
        .unwrap();
    let e = load_snapshot(&storage, None, None, LoadScope::Header)
        .await
        .unwrap_err();
    assert!(e.message().contains("strange.metadata.json"), "{e}");
}

// ── Deletes and conformance ───────────────────────────────────────────────

fn position_delete_file(data_uri: &str, positions: &[i64]) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![data_uri; positions.len()])),
            Arc::new(Int64Array::from(positions.to_vec())),
        ],
    )
    .unwrap();
    let mut out = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut out, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    out
}

fn three_rows() -> (RecordBatch, RecordBatch) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
    ]));
    let batch = |ids: Vec<i64>| {
        let regions: Vec<Option<&str>> = ids.iter().map(|_| Some("x")).collect();
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(regions)),
            ],
        )
        .unwrap()
    };
    (batch(vec![0, 1]), batch(vec![2]))
}

#[tokio::test]
async fn applies_position_deletes() {
    for (delete_seq, applies) in [(5, true), (4, false)] {
        let dir = TempDir::new().unwrap();
        let storage = LocalTableStorage::new(dir.path());
        let location = storage.location();
        let data_uri = format!("{location}/data/d1.parquet");
        storage
            .put_bytes(
                "metadata/del.parquet",
                position_delete_file(&data_uri, &[2]),
            )
            .await
            .unwrap();
        let mut data = plain_entry(&data_uri, STATUS_ADDED, 0, None);
        data.file.record_count = 3;
        let mut delete = plain_entry(
            &format!("{location}/metadata/del.parquet"),
            STATUS_ADDED,
            1,
            None,
        );
        delete.file.record_count = 1;
        fake_table(
            &storage,
            "v1.metadata.json",
            vec![(0, 5, vec![data]), (1, delete_seq, vec![delete])],
        )
        .await;
        let snap = load_snapshot(&storage, None, None, LoadScope::Rows(None))
            .await
            .unwrap();
        assert_eq!(snap.files.len(), 1);
        let entry = &snap.files[0];
        assert_eq!(entry.path, "data/d1.parquet");
        let mut conformer = FileConformer::new(&snap, entry).unwrap().unwrap();
        let (first, second) = three_rows();
        assert_eq!(conformer.apply(first).unwrap().unwrap().num_rows(), 2);
        let tail = conformer.apply(second).unwrap();
        if applies {
            assert!(tail.is_none(), "position 2 is deleted");
        } else {
            assert_eq!(
                tail.unwrap().num_rows(),
                1,
                "an older delete does not apply"
            );
        }
        // Without Rows scope the deletes are not read.
        let files = load_snapshot(&storage, None, None, LoadScope::Files(None))
            .await
            .unwrap();
        assert!(
            files
                .iceberg
                .as_deref()
                .is_some_and(|t| t.deletes.is_empty())
        );
    }
}

fn conformer(
    columns: Vec<(i32, &str, DataType, bool)>,
    constants: &[(&str, Option<&str>)],
) -> FileConformer {
    let columns: Vec<(i32, String, DataType, bool)> = columns
        .into_iter()
        .map(|(i, n, t, nullable)| (i, n.to_string(), t, nullable))
        .collect();
    FileConformer {
        target: Arc::new(Schema::new(
            columns
                .iter()
                .map(|(_, n, t, nullable)| Field::new(n, t.clone(), *nullable))
                .collect::<Vec<_>>(),
        )),
        columns,
        constants: constants
            .iter()
            .map(|(k, v)| (k.to_string(), v.map(str::to_string)))
            .collect(),
        deletes: None,
        offset: 0,
        mapping: None,
    }
}

fn with_id(name: &str, ty: DataType, id: i32) -> Field {
    Field::new(name, ty, true)
        .with_metadata(HashMap::from([(FIELD_ID.to_string(), id.to_string())]))
}

#[test]
fn conformer_renames_adds_promotes() {
    let table = vec![
        (1, "id", DataType::Int64, false),
        (2, "full_name", DataType::Utf8, true),
        (3, "note", DataType::Utf8, true),
    ];
    // The file knows the columns by id: field 2 was `name`, and `id` was an int.
    let file_schema = Arc::new(Schema::new(vec![
        with_id("id", DataType::Int32, 1),
        with_id("name", DataType::Utf8, 2),
    ]));
    let batch = RecordBatch::try_new(
        file_schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ],
    )
    .unwrap();
    let out = conformer(table.clone(), &[]).apply(batch).unwrap().unwrap();
    assert_eq!(
        out.schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        ["id", "full_name", "note"]
    );
    assert_eq!(out.column(0).data_type(), &DataType::Int64);
    assert_eq!(
        out.column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values(),
        &[1, 2]
    );
    assert_eq!(
        out.column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(1),
        "b"
    );
    assert_eq!(out.column(2).null_count(), 2);

    // A file with no ids is matched by name.
    let plain = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![9]))],
    )
    .unwrap();
    let out = conformer(table.clone(), &[]).apply(plain).unwrap().unwrap();
    assert_eq!(out.num_rows(), 1);
    assert_eq!(out.column(1).null_count(), 1);

    // A missing required column is an error, not nulls; an identity partition
    // value fills a column the file lacks.
    let missing = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "other",
            DataType::Int64,
            false,
        )])),
        vec![Arc::new(Int64Array::from(vec![9]))],
    )
    .unwrap();
    let e = conformer(table.clone(), &[])
        .apply(missing.clone())
        .unwrap_err();
    assert!(e.message().contains("'id'"), "{e}");
    let filled = conformer(
        vec![
            (1, "id", DataType::Int64, true),
            (2, "region", DataType::Utf8, true),
        ],
        &[("region", Some("eu"))],
    )
    .apply(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![with_id("id", DataType::Int64, 1)])),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .unwrap(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        filled
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(1),
        "eu"
    );
    // A nested column must match the table's by names and nullability.
    let nested_table = vec![(
        1,
        "point",
        DataType::Struct(Fields::from(vec![Field::new("x", DataType::Int64, true)])),
        true,
    )];
    let wrong = RecordBatch::try_new(
        Arc::new(Schema::new(vec![with_id(
            "point",
            DataType::Struct(Fields::from(vec![Field::new("y", DataType::Int64, true)])),
            1,
        )])),
        vec![Arc::new(
            arrow_array::StructArray::try_new(
                Fields::from(vec![Field::new("y", DataType::Int64, true)]),
                vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef],
                None,
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let e = conformer(nested_table, &[]).apply(wrong).unwrap_err();
    assert_eq!(e.category(), "configuration");
    assert!(e.message().contains("'point'"), "{e}");
}

// ── Manifest merging ──────────────────────────────────────────────────────

#[tokio::test]
async fn merge_if_needed_merges_small_manifests() {
    let dir = TempDir::new().unwrap();
    let storage = LocalTableStorage::new(dir.path());
    let location = storage.location();
    let schema = two_column_schema();
    let specs = vec![PartitionSpec {
        spec_id: 0,
        fields: Vec::new(),
    }];
    let mut emit = Emit {
        storage: &storage,
        location: &location,
        specs: &specs,
        schema: &schema,
        snapshot_id: 99,
        sequence_number: 9,
        next: 0,
        files: Vec::new(),
    };
    let header = ManifestHeader {
        schema: schema_json(&schema, None).to_string().into_bytes(),
        schema_id: b"0".to_vec(),
        spec: b"[]".to_vec(),
        spec_id: b"0".to_vec(),
        content: b"data".to_vec(),
    };
    let mut list = Vec::new();
    for seq in 1..=4 {
        // Each source manifest was added by an earlier snapshot.
        let mut m = emit
            .manifest(
                &header,
                0,
                0,
                vec![ManifestEntry {
                    status: STATUS_ADDED,
                    snapshot_id: Some(seq),
                    sequence_number: None,
                    file_sequence_number: None,
                    file: plain_entry(&format!("{location}/data/f{seq}.parquet"), 1, 0, None).file,
                }],
            )
            .unwrap();
        m.sequence_number = seq;
        m.min_sequence_number = seq;
        m.added_snapshot_id = seq;
        list.push(m);
    }
    for (rel, bytes) in std::mem::take(&mut emit.files) {
        storage.put_bytes(&rel, bytes).await.unwrap();
    }
    // Below the threshold nothing moves.
    assert_eq!(
        merge_if_needed(&mut emit, &location, list.clone(), 5)
            .await
            .unwrap(),
        list
    );
    let merged = merge_if_needed(&mut emit, &location, list, 3)
        .await
        .unwrap();
    assert_eq!(merged.len(), 1);
    assert_eq!((merged[0].existing_files, merged[0].added_files), (4, 0));
    assert_eq!(merged[0].min_sequence_number, 1);
    let (rel, bytes) = emit.files.pop().unwrap();
    assert!(merged[0].path.ends_with(&rel));
    let parsed = read_manifest(&bytes, &merged[0]).unwrap();
    let mut seqs: Vec<i64> = parsed
        .entries
        .iter()
        .map(|e| e.sequence_number.unwrap())
        .collect();
    seqs.sort_unstable();
    assert_eq!(seqs, [1, 2, 3, 4]);
    assert!(parsed.entries.iter().all(|e| e.status == STATUS_EXISTING));
}

#[tokio::test]
async fn a_pyiceberg_manifest_maps_to_file_entries() {
    let bytes = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/iceberg/pyiceberg-v2-data.avro"
    ));
    let from = ManifestFile {
        path: "s3://bucket/table/metadata/m.avro".into(),
        length: bytes.len() as i64,
        spec_id: 0,
        content: 0,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: 7,
        added_files: 2,
        existing_files: 0,
        deleted_files: 0,
        added_rows: 201,
        existing_rows: 0,
        deleted_rows: 0,
        partitions: None,
    };
    let parsed = read_manifest(bytes, &from).unwrap();
    let schema = parse_schema(&serde_json::from_slice(&parsed.header.schema).unwrap()).unwrap();
    let spec_fields: Json = serde_json::from_slice(&parsed.header.spec).unwrap();
    let spec = PartitionSpec::parse(&json!({"spec-id": 0, "fields": spec_fields})).unwrap();
    let first = &parsed.entries[0].file;
    assert_eq!(
        partition_values(&spec, &schema, &first.partition),
        BTreeMap::from([("category".to_string(), Some("c0".to_string()))])
    );
    let storage = LocalTableStorage::new(std::env::temp_dir());
    assert_eq!(
        rel_of(&storage, "s3://bucket/table", &first.path).unwrap(),
        "data/category=c0/00000.parquet"
    );
    let outside = rel_of(&storage, "s3://bucket/table", "s3://other/x.parquet").unwrap_err();
    assert!(
        outside.message().contains("s3://other/x.parquet"),
        "{outside}"
    );
    let columns = file_columns(first, &schema);
    assert_eq!(columns["id"].lower, Some(StatValue::Int(0)));
    assert_eq!(columns["score"].null_count, 1);
    assert_eq!(columns["score"].nan_count, Some(0));
    assert_eq!(
        columns["category"].upper,
        Some(StatValue::Utf8("c0".into()))
    );
    assert_eq!(spec.identity_columns(&schema), ["category"]);
}

// ── An object store ───────────────────────────────────────────────────────

#[cfg(all(feature = "connector-s3", feature = "codec-parquet"))]
#[tokio::test]
async fn object_store_round_trip() {
    use object_store::memory::InMemory;
    use object_store::path::Path;

    use super::super::{
        FileCompression, FileReadPlan, ObjectTableStorage, TableFileWriter, compute_file_stats,
        decode_table_file, file_read_plan,
    };
    use crate::codec::Codec;
    use crate::codec::parquet::ParquetCodec;

    let storage = ObjectTableStorage::new(
        Arc::new(InMemory::new()),
        Path::from("lake"),
        "s3://bucket/lake".to_string(),
    );
    let plan = resolve_write_plan(&storage, &schema(), &[], false)
        .await
        .unwrap();
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
        ],
    )
    .unwrap();
    let codec: Arc<dyn Codec> = Arc::new(ParquetCodec::new());
    let mut writer =
        TableFileWriter::new(&codec, plan.file_schema(&batch.schema()).unwrap()).unwrap();
    writer.write(&batch).unwrap();
    let bytes = writer
        .finish(FileCompression::None, "data/f.parquet")
        .unwrap();
    let entry = compute_file_stats(
        std::slice::from_ref(&batch),
        "data/f.parquet".to_string(),
        bytes.len() as u64,
        BTreeMap::new(),
    );
    // The footer carries the field ids.
    let footer = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes.clone())).unwrap();
    assert_eq!(
        footer
            .schema()
            .field(0)
            .metadata()
            .get(FIELD_ID)
            .map(String::as_str),
        Some("1")
    );
    storage.put_bytes("data/f.parquet", bytes).await.unwrap();

    let arrow = plan.arrow_schema();
    let id = commit(
        &storage,
        &TableCommit {
            snapshot: &load_snapshot(&storage, None, None, LoadScope::Header)
                .await
                .unwrap(),
            schema: &arrow,
            partition_columns: &[],
            materialize_partition_columns: true,
            added: std::slice::from_ref(&entry),
            removed: &[],
            op: TableOp::Append,
            plan: Some(&plan),
        },
    )
    .await
    .unwrap()
    .unwrap();

    let meta = latest_meta(&storage).await;
    assert_eq!(meta["location"], "s3://bucket/lake");
    assert!(storage.get_bytes(HINT).await.unwrap().is_some());
    let snap = load_snapshot(&storage, None, None, LoadScope::Rows(None))
        .await
        .unwrap();
    assert_eq!(snap.version, Some(id));
    assert_eq!(snap.files.len(), 1);
    let file = &snap.files[0];
    assert_eq!(file.path, "data/f.parquet");
    assert_eq!(file.columns["id"].lower, Some(StatValue::Int(1)));
    assert_eq!(file.columns["id"].upper, Some(StatValue::Int(3)));
    assert_eq!(file.columns["region"].null_count, 1);
    let plan = file_read_plan(&storage, &snap, file).await.unwrap();
    assert!(matches!(plan, FileReadPlan::Iceberg(_)));
    let out = decode_table_file(
        &storage,
        file,
        &codec,
        FileCompression::None,
        snap.schema.as_ref(),
        false,
        plan,
    )
    .await
    .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].num_rows(), 3);
    assert_eq!(
        out[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values(),
        &[1, 2, 3]
    );
}

// ── Through the sink's commit pipeline ────────────────────────────────────

#[cfg(feature = "codec-parquet")]
mod pipeline {
    use arrow_array::TimestampMicrosecondArray;
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;

    use super::super::super::{
        FileCompression, StagedTableFile, TableFormatKind, TableFormatSinkConfig, TableWriteMode,
        commit_table_write, compute_file_stats, decode_table_file, encode_table_file,
        file_read_plan, load_snapshot as load_table, resolve_write_plan as resolve_sink_plan,
        unique_token,
    };
    use super::*;
    use crate::codec::Codec;
    use crate::codec::parquet::ParquetCodec;
    use crate::connector::partition::split_batch_by_partitions;

    const T: i64 = 1_700_000_000_000_000;
    const HOUR: i64 = 3_600_000_000;

    fn codec() -> Arc<dyn Codec> {
        Arc::new(ParquetCodec::new())
    }

    fn ts_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new("v", DataType::Utf8, false),
        ]))
    }

    fn rows(rows: &[(i64, i64, &str)]) -> RecordBatch {
        RecordBatch::try_new(
            ts_schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(
                    TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.1))
                        .with_timezone("UTC"),
                ),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
        .unwrap()
    }

    fn sink(
        write_mode: TableWriteMode,
        merge_keys: &[&str],
        compact_min_files: Option<usize>,
    ) -> TableFormatSinkConfig {
        TableFormatSinkConfig {
            kind: TableFormatKind::Iceberg,
            write_mode,
            merge_keys: merge_keys.iter().map(ToString::to_string).collect(),
            schema_evolution: false,
            compact_min_files,
            compact_target_bytes: 134_217_728,
            max_commit_retries: 3,
        }
    }

    /// Stage `batch` as a sink does: split by `partition_by`, then the rows of
    /// each partition for a merge, or a data file written per partition.
    async fn stage(
        storage: &dyn TableStorage,
        plan: &WritePlan,
        merge: bool,
        batch: &RecordBatch,
        partition_by: &[String],
    ) -> Vec<StagedTableFile> {
        let mut out = Vec::new();
        for (dir, pairs, slice) in split_batch_by_partitions(batch, partition_by, true).unwrap() {
            let partition_values: BTreeMap<_, _> = pairs.into_iter().collect();
            if merge {
                out.push(StagedTableFile::Rows {
                    partition_values,
                    schema: slice.schema(),
                    batches: vec![slice],
                });
                continue;
            }
            let name = format!("part-{}.parquet", unique_token());
            let rel = if dir.is_empty() {
                name
            } else {
                format!("{dir}/{name}")
            };
            let file_schema = plan.file_schema(&slice.schema()).unwrap();
            let batches = std::slice::from_ref(&slice);
            let bytes =
                encode_table_file(&codec(), &file_schema, batches, FileCompression::None, &rel)
                    .unwrap();
            let entry =
                compute_file_stats(batches, rel.clone(), bytes.len() as u64, partition_values);
            storage.put_bytes(&rel, bytes).await.unwrap();
            out.push(StagedTableFile::Written {
                entry,
                schema: slice.schema(),
            });
        }
        out
    }

    /// One sink run: resolve the plan, stage `batches`, commit once.
    async fn run(
        storage: &LocalTableStorage,
        cfg: &TableFormatSinkConfig,
        batches: &[RecordBatch],
        partition_by: &[String],
    ) -> u64 {
        let plan = resolve_sink_plan(storage, cfg, &ts_schema(), partition_by)
            .await
            .unwrap()
            .expect("an Iceberg sink has a plan");
        let merge = cfg.write_mode == TableWriteMode::Merge;
        let mut staged = Vec::new();
        for batch in batches {
            staged.extend(stage(storage, &plan, merge, batch, partition_by).await);
        }
        commit_table_write(
            storage,
            cfg,
            &codec(),
            FileCompression::None,
            &ts_schema(),
            partition_by,
            &mut staged,
            ".parquet",
            &mut None,
            Some(&plan),
        )
        .await
        .unwrap()
    }

    /// The table's data file count and its `(id, v)` rows, sorted.
    async fn table(storage: &LocalTableStorage) -> (usize, Vec<(i64, String)>) {
        let snap = load_table(
            storage,
            TableFormatKind::Iceberg,
            None,
            None,
            LoadScope::Rows(None),
            None,
        )
        .await
        .unwrap();
        let mut out = Vec::new();
        for file in &snap.files {
            let plan = file_read_plan(storage, &snap, file).await.unwrap();
            let batches = decode_table_file(
                storage,
                file,
                &codec(),
                FileCompression::None,
                snap.schema.as_ref(),
                false,
                plan,
            )
            .await
            .unwrap();
            for b in &batches {
                let ids = b.column_by_name("id").unwrap().as_primitive::<Int64Type>();
                let v = b.column_by_name("v").unwrap().as_string::<i32>();
                for i in 0..b.num_rows() {
                    out.push((ids.value(i), v.value(i).to_string()));
                }
            }
        }
        out.sort();
        (snap.files.len(), out)
    }

    fn owned(rows: &[(i64, &str)]) -> Vec<(i64, String)> {
        rows.iter().map(|(i, v)| (*i, (*v).to_string())).collect()
    }

    #[tokio::test]
    async fn iceberg_overwrite_of_timestamp_partition_replaces_it() {
        let dir = TempDir::new().unwrap();
        let storage = LocalTableStorage::new(dir.path());
        let by = ["ts".to_string()];
        let first = rows(&[(1, T, "first"), (2, T, "first"), (9, T + HOUR, "other")]);
        run(
            &storage,
            &sink(TableWriteMode::Append, &[], None),
            &[first],
            &by,
        )
        .await;
        let second = rows(&[(3, T, "second")]);
        let overwrite = sink(TableWriteMode::Overwrite, &[], None);
        run(&storage, &overwrite, &[second], &by).await;
        assert_eq!(
            table(&storage).await,
            (2, owned(&[(3, "second"), (9, "other")])),
            "the overwritten partition holds only the second run's file"
        );
    }

    #[tokio::test]
    async fn iceberg_merge_of_timestamp_partition_replaces_the_key() {
        let dir = TempDir::new().unwrap();
        let storage = LocalTableStorage::new(dir.path());
        let by = ["ts".to_string()];
        let cfg = sink(TableWriteMode::Merge, &["id", "ts"], None);
        let first = rows(&[(1, T, "a"), (2, T + HOUR, "b")]);
        run(&storage, &cfg, &[first], &by).await;
        run(&storage, &cfg, &[rows(&[(1, T, "a2")])], &by).await;
        assert_eq!(
            table(&storage).await,
            (2, owned(&[(1, "a2"), (2, "b")])),
            "key 1 is replaced in its own partition"
        );
    }

    #[tokio::test]
    async fn compaction_after_the_creating_commit_lands() {
        let dir = TempDir::new().unwrap();
        let storage = LocalTableStorage::new(dir.path());
        let cfg = sink(TableWriteMode::Append, &[], Some(2));
        let batches = [rows(&[(1, T, "a")]), rows(&[(2, T, "b")])];
        run(&storage, &cfg, &batches, &[]).await;

        let meta = latest_meta(&storage).await;
        let snapshots = meta["snapshots"].as_array().expect("snapshots");
        assert_eq!(snapshots.len(), 2, "the append, then the compaction");
        assert_eq!(snapshots[1]["summary"]["operation"], "replace");
        assert_eq!(table(&storage).await, (1, owned(&[(1, "a"), (2, "b")])));
        let orphans = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with("compact-"))
            .count();
        assert_eq!(orphans, 1, "one compacted file, and it is the table's");
    }
}
