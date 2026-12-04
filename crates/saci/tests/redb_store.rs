//! Integration tests for the redb-backed shared store and state client.
//!
//! Both stores are embedded files, so nothing here needs Docker: the suite
//! runs in the fast nextest profile. Cluster behaviour (proposals through a
//! live raft) is covered by the chaos suites.

#![cfg(all(feature = "distributed-raft", feature = "service", feature = "windows"))]

use std::time::Duration;

use saci::SaciResult;
use saci::distributed::checkpoint::CheckpointStore;
use saci::distributed::consensus::store::RedbSharedStore;
use saci::distributed::partition::{MAX_LOG_ENTRY_BYTES, PartitionSource};
use saci::service::{RedbStateClient, SourceCursorMeta};
use tempfile::TempDir;
use uuid::Uuid;

/// Rows per registered master batch. A claim covers the whole uncovered gap of
/// one batch, so "the next range" means the next batch's rows.
const BATCH_ROWS: u32 = 512;

fn store(dir: &TempDir) -> RedbSharedStore {
    RedbSharedStore::single_node(&dir.path().join("app.redb")).expect("open store")
}

async fn register(store: &RedbSharedStore, batch_id: u64) -> SaciResult<()> {
    store
        .register_master_batch(batch_id, "orders".to_string(), 1, vec![0u8; 64], BATCH_ROWS)
        .await
}

fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock before epoch")
        .as_millis() as u64
}

#[tokio::test]
async fn store_claim_checkpoint_ack_flow() {
    let dir = TempDir::new().expect("tempdir");
    let store = store(&dir);
    register(&store, 1).await.expect("register 1");
    register(&store, 2).await.expect("register 2");

    let instance = Uuid::now_v7();

    // First claim: batch 1's whole row range, with the documented lease math.
    let claim = store
        .claim_next_batch(instance)
        .await
        .expect("claim")
        .expect("one pending range");
    assert_eq!(claim.batch_id, 1);
    assert_eq!(claim.component, "orders");
    assert_eq!(claim.row_range, 0..BATCH_ROWS);
    assert_eq!(claim.schema_id, 1);
    assert_eq!(claim.instance_id, instance);
    assert_eq!(claim.lease_ttl_millis, 90_000);
    assert!(
        claim.lease_expires_at > 0,
        "lease expiry must be stamped in the future"
    );

    // Checkpoint round-trip; the schema-id ledger updates on data stages.
    assert_eq!(store.persisted_schema_id().await.expect("schema id"), None);
    let payload = vec![0xAB; 128];
    store
        .save_checkpoint(claim.claim_id, 3, payload.clone(), 7)
        .await
        .expect("save checkpoint");
    let cp = store
        .load_checkpoint(claim.claim_id, 3)
        .await
        .expect("load checkpoint")
        .expect("checkpoint exists");
    assert_eq!(cp.payload, payload);
    assert_eq!(cp.schema_id, 7);
    assert_eq!(
        store.persisted_schema_id().await.expect("schema id"),
        Some(7)
    );

    // Renewal extends the expiry.
    let renewed = store
        .renew_claim(claim.claim_id, instance)
        .await
        .expect("renew");
    assert!(
        renewed >= claim.lease_expires_at,
        "renewal must not move the lease backward"
    );

    // Ack; the next claim moves on to the second batch.
    store
        .ack_claim(claim.claim_id, instance)
        .await
        .expect("ack");
    let claim2 = store
        .claim_next_batch(instance)
        .await
        .expect("claim 2")
        .expect("second pending range");
    assert_eq!(claim2.batch_id, 2);
    assert_eq!(claim2.row_range, 0..BATCH_ROWS);
    assert_ne!(claim2.claim_id, claim.claim_id);
    store
        .ack_claim(claim2.claim_id, instance)
        .await
        .expect("ack 2");

    // Everything acked: nothing left to claim.
    assert!(
        store
            .claim_next_batch(instance)
            .await
            .expect("claim")
            .is_none()
    );
}

#[tokio::test]
async fn restart_resumes_from_completed_ranges() {
    let dir = TempDir::new().expect("tempdir");
    let db_path = dir.path().join("app.redb");

    let instance = Uuid::now_v7();
    {
        let store = RedbSharedStore::single_node(&db_path).expect("open store");
        register(&store, 1).await.expect("register 1");
        register(&store, 2).await.expect("register 2");
        let claim = store
            .claim_next_batch(instance)
            .await
            .expect("claim")
            .expect("batch 1");
        assert_eq!(claim.batch_id, 1);
        store
            .ack_claim(claim.claim_id, instance)
            .await
            .expect("ack batch 1");
    }

    // A "restart": a fresh store over the same redb file.
    let store = RedbSharedStore::single_node(&db_path).expect("reopen store");
    let resumed = store
        .claim_next_batch(instance)
        .await
        .expect("claim after restart")
        .expect("batch 2 still pending");
    assert_eq!(
        resumed.batch_id, 2,
        "a restarted service must never re-claim a completed range"
    );
}

#[tokio::test]
async fn concurrent_claims_are_exclusive() {
    let dir = TempDir::new().expect("tempdir");
    let store = std::sync::Arc::new(store(&dir));
    register(&store, 1).await.expect("register");

    let a = {
        let store = std::sync::Arc::clone(&store);
        tokio::spawn(async move { store.claim_next_batch(Uuid::now_v7()).await })
    };
    let b = {
        let store = std::sync::Arc::clone(&store);
        tokio::spawn(async move { store.claim_next_batch(Uuid::now_v7()).await })
    };
    let a = a.await.expect("task a").expect("a claim");
    let b = b.await.expect("task b").expect("b claim");
    match (a, b) {
        (Some(_), None) | (None, Some(_)) => {}
        (Some(a), Some(b)) => panic!("both callers claimed the same range: {a:?} vs {b:?}"),
        (None, None) => panic!("neither caller claimed the pending range"),
    }
}

#[tokio::test]
async fn reclaim_expired_frees_claim() {
    let dir = TempDir::new().expect("tempdir");
    let store = store(&dir).with_lease_ttl_millis(1_000);
    register(&store, 1).await.expect("register");

    let claim = store
        .claim_next_batch(Uuid::now_v7())
        .await
        .expect("claim")
        .expect("pending range");

    // Lease is 1 s; two seconds on it has expired and must be reclaimed.
    assert_eq!(
        store
            .reclaim_expired(now_millis() + 2_000)
            .await
            .expect("reclaim"),
        1,
        "the expired claim must be freed"
    );
    let _ = claim;
    let re_claimed = store
        .claim_next_batch(Uuid::now_v7())
        .await
        .expect("claim after reclaim")
        .expect("range claimable again");
    assert_eq!(re_claimed.row_range, 0..BATCH_ROWS);
}

#[tokio::test]
async fn renew_after_expiry_fails() {
    let dir = TempDir::new().expect("tempdir");
    let store = store(&dir).with_lease_ttl_millis(1_000);
    register(&store, 1).await.expect("register");

    let instance = Uuid::now_v7();
    let claim = store
        .claim_next_batch(instance)
        .await
        .expect("claim")
        .expect("pending range");

    // Wait out the 1 s lease (plus a margin), then renew: the lease contract
    // says a lost claim must surface as an error, not a silent success.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    let err = store
        .renew_claim(claim.claim_id, instance)
        .await
        .expect_err("renewing an expired claim must fail");
    assert!(
        err.to_string().contains("claim") || err.to_string().contains("lease"),
        "error should name the claim/lease: {err}"
    );
}

/// A checkpoint travels inside a raft log entry, so the store's envelope is
/// [`MAX_LOG_ENTRY_BYTES`] and an oversize payload is refused at the propose
/// boundary rather than truncated or split silently.
#[tokio::test]
async fn checkpoint_over_cap_is_rejected() {
    let dir = TempDir::new().expect("tempdir");
    let store = store(&dir);
    register(&store, 1).await.expect("register");
    let claim = store
        .claim_next_batch(Uuid::now_v7())
        .await
        .expect("claim")
        .expect("pending range");

    assert_eq!(
        store.max_checkpoint_bytes(),
        MAX_LOG_ENTRY_BYTES,
        "the store must not advertise an envelope larger than a log entry"
    );

    for len in [MAX_LOG_ENTRY_BYTES, MAX_LOG_ENTRY_BYTES + 1] {
        let err = store
            .save_checkpoint(claim.claim_id, 0, vec![0u8; len], 1)
            .await
            .expect_err("checkpoint at or over cap must be rejected");
        assert!(
            err.to_string().contains("MAX_LOG_ENTRY_BYTES"),
            "error should name the cap: {err}"
        );

        let err = store
            .save_accumulator_checkpoint(claim.claim_id, vec![0u8; len], 1, None, None)
            .await
            .expect_err("accumulator checkpoint at or over cap must be rejected");
        assert!(
            err.to_string().contains("MAX_LOG_ENTRY_BYTES"),
            "error should name the cap: {err}"
        );

        let err = store
            .register_master_batch(99, "Order".to_string(), 1, vec![0u8; len], 1)
            .await
            .expect_err("master batch at or over cap must be rejected");
        assert!(
            err.to_string().contains("MAX_LOG_ENTRY_BYTES"),
            "error should name the cap: {err}"
        );
    }
}

/// The standalone/stream persistence path: config bytes, processor priors and
/// source cursors all survive a reopen of the same file.
#[tokio::test]
async fn config_and_cursor_roundtrip() {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("state.redb");
    let client = RedbStateClient::open(&path).expect("open");
    let workflow = "wf-roundtrip";
    let node = "proc-1";
    let source = "src-1";

    let config_bytes = b"mode \"standalone\"\nnode id=1 data_dir=\"/tmp/saci\"\n";
    client
        .put_config("saci.kdl", config_bytes)
        .await
        .expect("put config");

    // Prior save/load/delete.
    assert_eq!(
        client.load_prior(workflow, node).await.expect("load prior"),
        None,
        "no prior before the first save"
    );
    client
        .save_prior(workflow, node, b"state-blob")
        .await
        .expect("save prior");
    assert_eq!(
        client
            .load_prior(workflow, node)
            .await
            .expect("load prior")
            .as_deref(),
        Some(&b"state-blob"[..])
    );
    client
        .delete_prior(workflow, node)
        .await
        .expect("delete prior");
    assert_eq!(
        client
            .load_prior(workflow, node)
            .await
            .expect("load prior after delete"),
        None
    );

    // Cursor save/load.
    let meta = SourceCursorMeta {
        items_processed: 42,
        last_batch_at_ms: 1_700_000_000_000,
    };
    assert_eq!(
        client
            .load_source_cursor(workflow, source)
            .await
            .expect("load cursor"),
        None
    );
    client
        .save_source_cursor(workflow, source, meta)
        .await
        .expect("save cursor");
    client
        .save_prior(workflow, node, b"final-blob")
        .await
        .expect("save prior again");

    // Reopen the same file: everything committed must still be there.
    drop(client);
    let client = RedbStateClient::open(&path).expect("reopen");
    assert_eq!(
        client
            .load_source_cursor(workflow, source)
            .await
            .expect("load cursor after reopen"),
        Some(meta)
    );
    assert_eq!(
        client
            .load_prior(workflow, node)
            .await
            .expect("load prior after reopen")
            .as_deref(),
        Some(&b"final-blob"[..])
    );
}

/// The accumulator chain-carry over a redb-backed runner: claim 2 must start
/// from claim 1's accumulator rows, and the runner processes both claims.
#[cfg(feature = "windows")]
#[tokio::test]
async fn runner_window_accumulator_carries_across_claims() {
    use std::sync::Arc as StdArc;
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::{AtomicU32, Ordering};

    use saci::SystemMeta;
    use saci::component::Component as _;
    use saci::dataset::Dataset;
    use saci::distributed::runner::{DistributedRunner, RunnerConfig};
    use saci::distributed::strategy::CheckpointStrategy;
    use saci::pipeline::Pipeline;
    use saci::system::system_fn;
    use saci::windows::WindowAccumulator;

    let dir = TempDir::new().expect("tempdir");
    let store = RedbSharedStore::single_node(&dir.path().join("app.redb")).expect("open store");

    // Two batches → two claims; only the chained accumulator carries rows
    // from the first claim to the second.
    for batch_id in 0u64..2 {
        store
            .register_master_batch(batch_id, "test".to_string(), 1, Vec::new(), 10)
            .await
            .expect("register");
    }

    let run_count = StdArc::new(AtomicU32::new(0));
    let entry_rows = StdArc::new(StdMutex::new(Vec::<u64>::new()));
    let run_count_clone = StdArc::clone(&run_count);
    let entry_rows_clone = StdArc::clone(&entry_rows);

    let pipeline = Pipeline::new("test");
    let pipeline = pipeline.system(system_fn(
        SystemMeta::new("append_accumulator"),
        move |data: &mut Dataset| {
            entry_rows_clone
                .lock()
                .expect("entry rows mutex poisoned")
                .push(data.rows() as u64);
            let run = run_count_clone.fetch_add(1, Ordering::Relaxed);
            if data.batch_named(WindowAccumulator::name()).is_ok() {
                let row = WindowAccumulator {
                    version: Some(1),
                    source_component: "test".to_string(),
                    window_id: run as i64,
                    key_hash: 0,
                    count: 1,
                    sum_f64: Some(run as f64 + 1.0),
                    min_f64: None,
                    max_f64: None,
                    session_start_ts: None,
                    session_end_ts: None,
                    finalized_at_watermark: None,
                };
                data.append::<WindowAccumulator>(&[row])
                    .expect("append accumulator row");
            }
            Ok(())
        },
    ));

    let world_factory = || {
        let mut d = Dataset::new();
        d.register::<WindowAccumulator>()
            .expect("register accumulator component");
        d
    };

    let config = RunnerConfig {
        max_batches: Some(2),
        checkpoint_strategy: CheckpointStrategy::None,
        ..Default::default()
    };
    let runner = DistributedRunner::new(store, Box::new(pipeline), config);
    let processed = runner.run(world_factory).await.expect("run");
    assert_eq!(processed, 2);
    assert_eq!(run_count.load(Ordering::Relaxed), 2);
    assert_eq!(
        entry_rows
            .lock()
            .expect("entry rows mutex poisoned")
            .as_slice(),
        &[0, 1],
        "the second claim must start from the first claim's accumulator rows"
    );
}

/// A batch whose payload no runner can decode is released, then poisoned
/// after `max_claim_releases` releases, and the runner moves on to the next.
#[tokio::test]
async fn runner_poisons_undecodable_batch_and_moves_on() {
    use saci::dataset::Dataset;
    use saci::distributed::runner::{DistributedRunner, RunnerConfig};
    use saci::distributed::strategy::CheckpointStrategy;
    use saci::pipeline::Pipeline;

    let dir = TempDir::new().expect("tempdir");
    let store = store(&dir);
    register(&store, 0)
        .await
        .expect("register undecodable batch");
    let batch = ids_batch(&[1, 2, 3]);
    store
        .register_master_batch(1, "orders".to_string(), 1, ipc_stream(&batch), 3)
        .await
        .expect("register decodable batch");

    let config = RunnerConfig {
        max_claim_releases: 2,
        checkpoint_strategy: CheckpointStrategy::None,
        ..Default::default()
    };
    let runner = DistributedRunner::new(store, Box::new(Pipeline::new("test")), config);
    let processed = tokio::time::timeout(Duration::from_secs(10), runner.run(Dataset::new)).await;
    assert!(
        matches!(processed, Ok(Ok(1))),
        "the runner must process the decodable batch and stop: {processed:?}"
    );

    // redb locks the file, so the runner's handle goes before the reopen.
    drop(runner);
    let reopened = crate::store(&dir);
    assert!(
        reopened
            .claim_next_batch(Uuid::now_v7())
            .await
            .expect("claim")
            .is_none(),
        "the poisoned batch is never claimed again"
    );
}

/// A rebalance between two claims moves the first claim's accumulator into
/// shard 0. The second claim's save names that re-sharded checkpoint, so the
/// store refuses it; the retry starts from shard 0, saves both batches' rows
/// and consumes the shard.
#[tokio::test]
async fn runner_consumes_its_partition_shard() {
    use saci::component::Component as _;
    use saci::distributed::accumulator_store::partition_accumulator_claim_id;
    use saci::distributed::checkpoint::ACCUMULATOR_STAGE_SENTINEL;
    use saci::distributed::runner::{DistributedRunner, KeyPartition, RunnerConfig};
    use saci::distributed::strategy::CheckpointStrategy;
    use saci::windows::WindowAccumulator;

    let dir = TempDir::new().expect("tempdir");
    let wrapped = RebalancingStore::new(store(&dir), Rebalance::BeforeSecondClaim);
    for batch_id in 0u64..2 {
        wrapped
            .inner
            .register_master_batch(batch_id, "test".to_string(), 1, Vec::new(), 10)
            .await
            .expect("register");
    }
    let (pipeline, entry_rows) = accumulating_pipeline();
    let config = RunnerConfig {
        max_batches: Some(2),
        checkpoint_strategy: CheckpointStrategy::None,
        dynamic_partition: Some(std::sync::Arc::new(|| Some(KeyPartition::new(0, 1)))),
        ..Default::default()
    };
    let runner = DistributedRunner::new(wrapped.clone(), Box::new(pipeline), config);
    let processed = tokio::time::timeout(Duration::from_secs(10), runner.run(accumulator_world))
        .await
        .expect("runner finishes")
        .expect("run");

    assert_eq!(processed, 2);
    assert_eq!(
        entry_rows.lock().expect("entry rows").as_slice(),
        &[0, 1, 1],
        "the refused claim and its retry each start from one row"
    );
    assert_eq!(wrapped.released().len(), 1, "only the refused claim");
    let acked = wrapped.acked();
    assert_eq!(acked.len(), 2);
    let last = wrapped
        .inner
        .load_checkpoint(acked[1], ACCUMULATOR_STAGE_SENTINEL)
        .await
        .expect("load")
        .expect("the second claim's accumulator checkpoint");
    let saved = saci::dataset::Dataset::read_ipc(&mut last.payload.as_slice()).expect("decode");
    assert_eq!(
        saved
            .batch_named(WindowAccumulator::name())
            .expect("accumulator component")
            .num_rows(),
        2,
        "the second claim holds both batches' rows"
    );
    assert!(
        wrapped
            .inner
            .load_checkpoint(
                partition_accumulator_claim_id(0),
                ACCUMULATOR_STAGE_SENTINEL
            )
            .await
            .expect("load shard")
            .is_none(),
        "the consumed shard is gone"
    );
}

/// A rebalance while a claim is held fences its accumulator save: the claim is
/// released, never acked, and the next claim of the batch loads shard 0.
#[tokio::test]
async fn runner_releases_a_fenced_claim() {
    use saci::distributed::accumulator_store::{
        partition_accumulator_claim_id, save_accumulator_state,
    };
    use saci::distributed::checkpoint::ACCUMULATOR_STAGE_SENTINEL;
    use saci::distributed::runner::{DistributedRunner, KeyPartition, RunnerConfig};
    use saci::distributed::strategy::CheckpointStrategy;
    use saci::windows::WindowAccumulator;

    let dir = TempDir::new().expect("tempdir");
    let wrapped = RebalancingStore::new(store(&dir), Rebalance::InFirstSave);

    // Another instance leaves one accumulator checkpoint behind, so the
    // rebalance has state to re-shard.
    wrapped
        .inner
        .register_master_batch(0, "test".to_string(), 1, Vec::new(), 10)
        .await
        .expect("register seed batch");
    let seed = wrapped
        .inner
        .claim_next_batch(Uuid::now_v7())
        .await
        .expect("claim")
        .expect("seed claim");
    let mut seed_data = accumulator_world();
    seed_data
        .append::<WindowAccumulator>(&[accumulator_row(100)])
        .expect("append seed row");
    save_accumulator_state(&*wrapped.inner, seed.claim_id, &seed_data, None, None)
        .await
        .expect("seed save");
    wrapped
        .inner
        .ack_claim(seed.claim_id, seed.instance_id)
        .await
        .expect("seed ack");
    wrapped
        .inner
        .register_master_batch(1, "test".to_string(), 1, Vec::new(), 10)
        .await
        .expect("register");

    let (pipeline, entry_rows) = accumulating_pipeline();
    let config = RunnerConfig {
        checkpoint_strategy: CheckpointStrategy::None,
        dynamic_partition: Some(std::sync::Arc::new(|| Some(KeyPartition::new(0, 1)))),
        ..Default::default()
    };
    let runner = DistributedRunner::new(wrapped.clone(), Box::new(pipeline), config);
    let processed = tokio::time::timeout(Duration::from_secs(10), runner.run(accumulator_world))
        .await
        .expect("runner finishes")
        .expect("run");

    assert_eq!(processed, 1);
    let released = wrapped.released();
    let acked = wrapped.acked();
    assert_eq!(released.len(), 1, "one release for the fenced claim");
    assert_eq!(acked.len(), 1);
    assert!(
        !acked.contains(&released[0]),
        "the fenced claim is never acked"
    );
    assert_eq!(
        entry_rows.lock().expect("entry rows").as_slice(),
        &[0, 1],
        "the retried claim starts from shard 0's row"
    );
    assert!(
        wrapped
            .inner
            .load_checkpoint(
                partition_accumulator_claim_id(0),
                ACCUMULATOR_STAGE_SENTINEL
            )
            .await
            .expect("load shard")
            .is_none(),
        "the retried claim consumed shard 0"
    );
}

/// A single `Int64` column `id` holding `ids`.
fn ids_batch(ids: &[i64]) -> arrow_array::RecordBatch {
    use arrow_schema::{DataType, Field, Schema};
    arrow_array::RecordBatch::try_new(
        std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![std::sync::Arc::new(arrow_array::Int64Array::from(
            ids.to_vec(),
        ))],
    )
    .expect("ids batch")
}

/// `batch` as an Arrow IPC stream, the master batch payload form.
fn ipc_stream(batch: &arrow_array::RecordBatch) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut writer =
        arrow_ipc::writer::StreamWriter::try_new(&mut buf, &batch.schema()).expect("writer");
    writer.write(batch).expect("write");
    writer.finish().expect("finish");
    drop(writer);
    buf
}

/// Where [`RebalancingStore`] proposes its `rebalance_partitions(1, [])`.
#[derive(Clone, Copy)]
enum Rebalance {
    /// Before the second `claim_next_batch`.
    BeforeSecondClaim,
    /// Inside the first `save_accumulator_checkpoint`, before the save.
    InFirstSave,
    /// Not at all.
    Never,
}

/// One `save_accumulator_checkpoint` the store accepted.
#[derive(Clone, Debug)]
struct AccumulatorSave {
    claim_id: Uuid,
    supersedes: Option<Uuid>,
    rows: usize,
}

/// A redb store that rebalances at one point of the runner's loop, records the
/// batches it handed out, the claims it acked and released and the
/// accumulator saves it accepted, and can lower its checkpoint cap or answer
/// every checkpoint read with nothing, as a replica that has not applied the
/// writes yet does.
#[derive(Clone)]
struct RebalancingStore {
    inner: std::sync::Arc<RedbSharedStore>,
    when: Rebalance,
    checkpoint_cap: Option<usize>,
    blind_reads: bool,
    claims: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    saves: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    claimed_batches: std::sync::Arc<std::sync::Mutex<Vec<u64>>>,
    acked: std::sync::Arc<std::sync::Mutex<Vec<Uuid>>>,
    released: std::sync::Arc<std::sync::Mutex<Vec<Uuid>>>,
    accumulator_saves: std::sync::Arc<std::sync::Mutex<Vec<AccumulatorSave>>>,
}

impl RebalancingStore {
    fn new(inner: RedbSharedStore, when: Rebalance) -> Self {
        Self {
            inner: std::sync::Arc::new(inner),
            when,
            checkpoint_cap: None,
            blind_reads: false,
            claims: Default::default(),
            saves: Default::default(),
            claimed_batches: Default::default(),
            acked: Default::default(),
            released: Default::default(),
            accumulator_saves: Default::default(),
        }
    }

    fn acked(&self) -> Vec<Uuid> {
        self.acked.lock().expect("acked").clone()
    }

    fn released(&self) -> Vec<Uuid> {
        self.released.lock().expect("released").clone()
    }

    fn claimed_batches(&self) -> Vec<u64> {
        self.claimed_batches.lock().expect("claimed").clone()
    }

    fn accumulator_saves(&self) -> Vec<AccumulatorSave> {
        self.accumulator_saves.lock().expect("saves").clone()
    }

    async fn rebalance(&self) {
        self.inner
            .rebalance_partitions(1, Vec::new())
            .await
            .expect("rebalance");
    }
}

#[async_trait::async_trait]
impl PartitionSource for RebalancingStore {
    async fn claim_next_batch(
        &self,
        instance_id: Uuid,
    ) -> SaciResult<Option<saci::distributed::partition::BatchClaim>> {
        let call = self
            .claims
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if call == 1 && matches!(self.when, Rebalance::BeforeSecondClaim) {
            self.rebalance().await;
        }
        let claim = self.inner.claim_next_batch(instance_id).await?;
        if let Some(claim) = &claim {
            self.claimed_batches
                .lock()
                .expect("claimed")
                .push(claim.batch_id);
        }
        Ok(claim)
    }
    async fn renew_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<u64> {
        self.inner.renew_claim(claim_id, instance_id).await
    }
    async fn ack_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
        self.inner.ack_claim(claim_id, instance_id).await?;
        self.acked.lock().expect("acked").push(claim_id);
        Ok(())
    }
    async fn release_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
        self.released.lock().expect("released").push(claim_id);
        self.inner.release_claim(claim_id, instance_id).await
    }
    async fn load_claimed_batch(
        &self,
        claim: &saci::distributed::partition::BatchClaim,
    ) -> SaciResult<Option<arrow_array::RecordBatch>> {
        self.inner.load_claimed_batch(claim).await
    }
    async fn poison_batch(&self, batch_id: u64) -> SaciResult<()> {
        self.inner.poison_batch(batch_id).await
    }
}

#[async_trait::async_trait]
impl CheckpointStore for RebalancingStore {
    async fn save_checkpoint(
        &self,
        claim_id: Uuid,
        stage_idx: u32,
        ipc_bytes: Vec<u8>,
        schema_id: u32,
    ) -> SaciResult<()> {
        self.inner
            .save_checkpoint(claim_id, stage_idx, ipc_bytes, schema_id)
            .await
    }
    async fn load_checkpoint(
        &self,
        claim_id: Uuid,
        stage_idx: u32,
    ) -> SaciResult<Option<saci::distributed::checkpoint::Checkpoint>> {
        if self.blind_reads {
            return Ok(None);
        }
        self.inner.load_checkpoint(claim_id, stage_idx).await
    }
    fn max_checkpoint_bytes(&self) -> usize {
        self.checkpoint_cap
            .unwrap_or_else(|| self.inner.max_checkpoint_bytes())
    }
    async fn save_accumulator_checkpoint(
        &self,
        claim_id: Uuid,
        ipc_bytes: Vec<u8>,
        schema_id: u32,
        supersedes: Option<Uuid>,
        consumed_shard: Option<saci::distributed::checkpoint::ConsumedShard>,
    ) -> SaciResult<()> {
        let call = self.saves.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if call == 0 && matches!(self.when, Rebalance::InFirstSave) {
            self.rebalance().await;
        }
        let rows = accumulator_rows(&ipc_bytes);
        self.inner
            .save_accumulator_checkpoint(claim_id, ipc_bytes, schema_id, supersedes, consumed_shard)
            .await?;
        self.accumulator_saves
            .lock()
            .expect("saves")
            .push(AccumulatorSave {
                claim_id,
                supersedes,
                rows,
            });
        Ok(())
    }
    async fn accumulator_chain_head(&self, instance_id: Uuid) -> SaciResult<Option<Uuid>> {
        self.inner.accumulator_chain_head(instance_id).await
    }
}

/// Window accumulator rows in an accumulator checkpoint payload.
fn accumulator_rows(payload: &[u8]) -> usize {
    use saci::component::Component as _;
    saci::dataset::Dataset::read_ipc(&mut &*payload)
        .expect("decode accumulator payload")
        .batch_named(saci::windows::WindowAccumulator::name())
        .map_or(0, |batch| batch.num_rows())
}

/// One window accumulator row with key hash 0.
fn accumulator_row(window_id: i64) -> saci::windows::WindowAccumulator {
    saci::windows::WindowAccumulator {
        version: Some(1),
        source_component: "test".to_string(),
        window_id,
        key_hash: 0,
        count: 1,
        sum_f64: Some(1.0),
        min_f64: None,
        max_f64: None,
        session_start_ts: None,
        session_end_ts: None,
        finalized_at_watermark: None,
    }
}

/// A dataset holding an empty window accumulator component.
fn accumulator_world() -> saci::dataset::Dataset {
    let mut d = saci::dataset::Dataset::new();
    d.register::<saci::windows::WindowAccumulator>()
        .expect("register accumulator component");
    d
}

/// A pipeline that records the rows each run starts with and appends one
/// accumulator row per run.
fn accumulating_pipeline() -> (
    saci::pipeline::Pipeline,
    std::sync::Arc<std::sync::Mutex<Vec<u64>>>,
) {
    use saci::SystemMeta;
    use saci::dataset::Dataset;
    use saci::system::system_fn;

    let entry_rows = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = std::sync::Arc::clone(&entry_rows);
    let runs = std::sync::atomic::AtomicI64::new(0);
    let pipeline = saci::pipeline::Pipeline::new("test").system(system_fn(
        SystemMeta::new("append_accumulator"),
        move |data: &mut Dataset| {
            recorded
                .lock()
                .expect("entry rows")
                .push(data.rows() as u64);
            let run = runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            data.append::<saci::windows::WindowAccumulator>(&[accumulator_row(run)])?;
            Ok(())
        },
    ));
    (pipeline, entry_rows)
}

/// Register batch `batch_id` with no payload and ten rows, so the runner's
/// world factory supplies the data.
async fn register_empty(store: &RedbSharedStore, batch_id: u64) {
    store
        .register_master_batch(batch_id, "test".to_string(), 1, Vec::new(), 10)
        .await
        .expect("register");
}

/// A pipeline whose one system always fails.
fn failing_pipeline() -> saci::pipeline::Pipeline {
    saci::pipeline::Pipeline::new("test").system(saci::system::system_fn(
        saci::SystemMeta::new("fail"),
        |_| Err(saci::SaciError::generic("processor failed")),
    ))
}

/// The registry the instruments of this test binary record into. Installing
/// a meter provider is a process-global one-shot that has to precede the
/// first recorded value; nextest runs each test in its own process, so the
/// test that reads it forces it first.
static METRICS: std::sync::LazyLock<prometheus::Registry> = std::sync::LazyLock::new(|| {
    let registry = prometheus::Registry::new();
    let exporter = opentelemetry_prometheus::exporter()
        .without_counter_suffixes()
        .with_registry(registry.clone())
        .build()
        .expect("build prometheus exporter");
    let provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
        .with_reader(exporter)
        .build();
    opentelemetry::global::set_meter_provider(provider);
    saci::metrics::init();
    registry
});

/// The value of `series` for `workflow`, or 0 when the scrape has no sample.
fn workflow_sample(series: &str, workflow: &str) -> f64 {
    let text = prometheus::TextEncoder::new()
        .encode_to_string(&METRICS.gather())
        .expect("encode prometheus text");
    let label = format!("workflow=\"{workflow}\"");
    text.lines()
        .find(|line| line.starts_with(&format!("{series}{{")) && line.contains(&label))
        .and_then(|line| line.rsplit(' ').next()?.parse().ok())
        .unwrap_or(0.0)
}

/// A runner re-entered after an idle pause continues its accumulator chain:
/// the second run's save supersedes the first run's checkpoint, so one
/// checkpoint holds both batches' rows.
#[tokio::test]
async fn runner_chain_survives_run_reentry() {
    use saci::distributed::accumulator_store::partition_accumulator_claim_id;
    use saci::distributed::checkpoint::ACCUMULATOR_STAGE_SENTINEL;
    use saci::distributed::runner::{DistributedRunner, RunnerConfig};
    use saci::distributed::strategy::CheckpointStrategy;

    let dir = TempDir::new().expect("tempdir");
    let wrapped = RebalancingStore::new(store(&dir), Rebalance::Never);
    register_empty(&wrapped.inner, 1).await;
    let (pipeline, entry_rows) = accumulating_pipeline();
    let config = RunnerConfig {
        checkpoint_strategy: CheckpointStrategy::None,
        ..Default::default()
    };
    let runner = DistributedRunner::new(wrapped.clone(), Box::new(pipeline), config);
    let first = tokio::time::timeout(Duration::from_secs(10), runner.run(accumulator_world))
        .await
        .expect("first run finishes")
        .expect("first run");
    assert_eq!(first, 1);

    register_empty(&wrapped.inner, 2).await;
    let second = tokio::time::timeout(Duration::from_secs(10), runner.run(accumulator_world))
        .await
        .expect("second run finishes")
        .expect("second run");
    assert_eq!(second, 1);
    assert_eq!(
        entry_rows.lock().expect("entry rows").as_slice(),
        &[0, 1],
        "the second run starts from the first run's accumulator"
    );

    let mut live = 0;
    for claim_id in wrapped.acked() {
        if wrapped
            .inner
            .load_checkpoint(claim_id, ACCUMULATOR_STAGE_SENTINEL)
            .await
            .expect("load")
            .is_some()
        {
            live += 1;
        }
    }
    assert_eq!(live, 1, "the second save superseded the first checkpoint");

    wrapped
        .inner
        .rebalance_partitions(1, Vec::new())
        .await
        .expect("rebalance");
    let shard = wrapped
        .inner
        .load_checkpoint(
            partition_accumulator_claim_id(0),
            ACCUMULATOR_STAGE_SENTINEL,
        )
        .await
        .expect("load shard")
        .expect("shard 0 written");
    assert_eq!(
        accumulator_rows(&shard.payload),
        2,
        "shard 0 holds both batches' rows"
    );
}

/// A runner restarted with the same instance id resumes the accumulator chain
/// the previous runner saved, instead of starting its windows empty.
#[tokio::test]
async fn runner_restart_resumes_its_accumulator_chain() {
    use saci::distributed::KeyPartition;
    use saci::distributed::runner::{DistributedRunner, RunnerConfig};
    use saci::distributed::strategy::CheckpointStrategy;

    let dir = TempDir::new().expect("tempdir");
    let wrapped = RebalancingStore::new(store(&dir), Rebalance::Never);
    register_empty(&wrapped.inner, 1).await;
    register_empty(&wrapped.inner, 2).await;
    let instance_id = Uuid::from_u64_pair(7, 1);
    let config = || RunnerConfig {
        instance_id,
        max_batches: Some(1),
        checkpoint_strategy: CheckpointStrategy::None,
        dynamic_partition: Some(std::sync::Arc::new(|| Some(KeyPartition::new(0, 1)))),
        ..Default::default()
    };

    let (pipeline_a, _) = accumulating_pipeline();
    let runner_a = DistributedRunner::new(wrapped.clone(), Box::new(pipeline_a), config());
    let first = tokio::time::timeout(Duration::from_secs(10), runner_a.run(accumulator_world))
        .await
        .expect("first run finishes")
        .expect("first run");
    assert_eq!(first, 1);
    drop(runner_a);

    let (pipeline_b, entry_rows) = accumulating_pipeline();
    let runner_b = DistributedRunner::new(wrapped.clone(), Box::new(pipeline_b), config());
    let second = tokio::time::timeout(Duration::from_secs(10), runner_b.run(accumulator_world))
        .await
        .expect("second run finishes")
        .expect("second run");
    assert_eq!(second, 1);
    assert_eq!(
        entry_rows.lock().expect("entry rows").as_slice(),
        &[1],
        "the restarted runner starts from the accumulator its predecessor saved"
    );
}

/// The value of `series` for source `source`, or 0 when the scrape has no
/// sample.
fn source_sample(series: &str, source: &str) -> f64 {
    let text = prometheus::TextEncoder::new()
        .encode_to_string(&METRICS.gather())
        .expect("encode prometheus text");
    let label = format!("source=\"{source}\"");
    text.lines()
        .find(|line| line.starts_with(&format!("{series}{{")) && line.contains(&label))
        .and_then(|line| line.rsplit(' ').next()?.parse().ok())
        .unwrap_or(0.0)
}

/// Accumulator rows a claim restores are state, not input: the source row
/// count covers only the rows the claim admitted.
#[tokio::test]
async fn runner_source_rows_exclude_restored_accumulator_rows() {
    use saci::distributed::runner::{DistributedRunner, RunnerConfig};
    use saci::distributed::strategy::CheckpointStrategy;

    let before = source_sample("saci_source_rows_total", "acc-src");
    let dir = TempDir::new().expect("tempdir");
    let wrapped = RebalancingStore::new(store(&dir), Rebalance::Never);
    register_empty(&wrapped.inner, 1).await;
    register_empty(&wrapped.inner, 2).await;
    let (pipeline, entry_rows) = accumulating_pipeline();
    let config = RunnerConfig {
        processor_id: "acc-src".into(),
        checkpoint_strategy: CheckpointStrategy::None,
        ..Default::default()
    };
    let runner = DistributedRunner::new(wrapped.clone(), Box::new(pipeline), config);
    let processed = tokio::time::timeout(Duration::from_secs(10), runner.run(accumulator_world))
        .await
        .expect("run finishes")
        .expect("run");
    assert_eq!(processed, 2);
    assert_eq!(
        entry_rows.lock().expect("entry rows").as_slice(),
        &[0, 1],
        "the second claim restored the first claim's accumulator row"
    );
    assert_eq!(
        source_sample("saci_source_rows_total", "acc-src") - before,
        0.0
    );
}

/// A processor error counts toward `max_claim_releases` across re-entered
/// runs, so a batch whose processor always fails is poisoned and the next
/// claim takes the following batch.
#[tokio::test]
async fn runner_poisons_batch_whose_processor_always_fails() {
    use saci::distributed::runner::{DistributedRunner, RunnerConfig};
    use saci::distributed::strategy::CheckpointStrategy;

    const WORKFLOW: &str = "always-fails";
    const SERIES: &str = "saci_workflow_batches_poisoned_total";
    let before = workflow_sample(SERIES, WORKFLOW);

    let dir = TempDir::new().expect("tempdir");
    let wrapped = RebalancingStore::new(store(&dir), Rebalance::Never);
    register_empty(&wrapped.inner, 0).await;
    register_empty(&wrapped.inner, 1).await;
    let config = RunnerConfig {
        max_claim_releases: 2,
        checkpoint_strategy: CheckpointStrategy::None,
        workflow_id: WORKFLOW.to_string(),
        ..Default::default()
    };
    let runner = DistributedRunner::new(wrapped.clone(), Box::new(failing_pipeline()), config);
    // The cluster loop re-enters `run` after each error.
    for _ in 0..3 {
        let result = tokio::time::timeout(Duration::from_secs(10), runner.run(accumulator_world))
            .await
            .expect("run finishes");
        assert!(result.is_err(), "the processor error surfaces: {result:?}");
    }

    assert_eq!(wrapped.claimed_batches(), vec![0, 0, 1]);
    assert_eq!(wrapped.inner.poisoned_batches().expect("poisoned"), vec![0]);
    assert_eq!(workflow_sample(SERIES, WORKFLOW) - before, 1.0);
}

/// State over the store's checkpoint cap is released without counting, so no
/// batch is ever poisoned for it.
#[tokio::test]
async fn runner_does_not_poison_batches_when_state_exceeds_cap() {
    use saci::distributed::runner::{DistributedRunner, RunnerConfig};
    use saci::distributed::strategy::CheckpointStrategy;
    use tokio_util::sync::CancellationToken;

    let dir = TempDir::new().expect("tempdir");
    let mut wrapped = RebalancingStore::new(store(&dir), Rebalance::Never);
    wrapped.checkpoint_cap = Some(64);
    for batch_id in 0..3 {
        register_empty(&wrapped.inner, batch_id).await;
    }
    let (pipeline, _entry_rows) = accumulating_pipeline();
    let config = RunnerConfig {
        max_claim_releases: 2,
        checkpoint_strategy: CheckpointStrategy::None,
        ..Default::default()
    };
    let runner = DistributedRunner::new(wrapped.clone(), Box::new(pipeline), config);
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        stop.cancel();
    });
    let processed = tokio::time::timeout(
        Duration::from_secs(3),
        runner.run_with_shutdown(accumulator_world, shutdown),
    )
    .await
    .expect("the runner stops at shutdown");
    assert!(matches!(processed, Ok(0)), "{processed:?}");
    assert!(
        wrapped.released().len() >= 3,
        "the oversized save was retried: {:?}",
        wrapped.released()
    );
    assert!(
        wrapped
            .inner
            .poisoned_batches()
            .expect("poisoned")
            .is_empty(),
        "every batch stays active"
    );
}

/// A stage checkpoint over the store's cap depends on the batch's own rows,
/// so retrying cannot help: each such release counts toward
/// `max_claim_releases`, the batch is poisoned and the next one runs.
#[tokio::test]
async fn runner_poisons_batches_when_stage_checkpoint_exceeds_cap() {
    use saci::distributed::runner::{DistributedRunner, RunnerConfig};
    use saci::distributed::strategy::CheckpointStrategy;
    use tokio_util::sync::CancellationToken;

    let dir = TempDir::new().expect("tempdir");
    let mut wrapped = RebalancingStore::new(store(&dir), Rebalance::Never);
    wrapped.checkpoint_cap = Some(64);
    for batch_id in 0..3 {
        register_empty(&wrapped.inner, batch_id).await;
    }
    let (pipeline, _entry_rows) = accumulating_pipeline();
    let config = RunnerConfig {
        max_claim_releases: 2,
        checkpoint_strategy: CheckpointStrategy::EveryStage,
        ..Default::default()
    };
    let runner = DistributedRunner::new(wrapped.clone(), Box::new(pipeline), config);
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        stop.cancel();
    });
    let processed = tokio::time::timeout(
        Duration::from_secs(3),
        runner.run_with_shutdown(accumulator_world, shutdown),
    )
    .await
    .expect("the runner stops at shutdown");
    assert!(matches!(processed, Ok(0)), "{processed:?}");
    assert!(
        wrapped
            .inner
            .poisoned_batches()
            .expect("poisoned")
            .contains(&0),
        "batch 0 is poisoned after max_claim_releases releases"
    );
    assert!(
        wrapped.claimed_batches().contains(&1),
        "the next batch runs once batch 0 is poisoned: {:?}",
        wrapped.claimed_batches()
    );
}

/// A runtime that appends one accumulator row per call, returns the call
/// count as its state blob, and records every `prior` it was handed.
struct ChainRuntime {
    calls: std::sync::atomic::AtomicI64,
    priors: std::sync::Arc<std::sync::Mutex<Vec<Option<Vec<u8>>>>>,
}

#[async_trait::async_trait(?Send)]
impl saci::runtime::PipelineRuntime for ChainRuntime {
    fn name(&self) -> &str {
        "chain"
    }

    async fn run_batch(
        &self,
        data: &mut saci::dataset::Dataset,
        prior: Option<&[u8]>,
    ) -> SaciResult<saci::runtime::RuntimeOutput> {
        self.priors
            .lock()
            .expect("priors")
            .push(prior.map(<[u8]>::to_vec));
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        data.append::<saci::windows::WindowAccumulator>(&[accumulator_row(call)])?;
        Ok(saci::runtime::RuntimeOutput {
            state: Some(vec![call as u8 + 1]),
            ..Default::default()
        })
    }

    fn template_dataset(&self) -> saci::dataset::Dataset {
        accumulator_world()
    }
}

/// A replica that has not applied this runner's saves yet answers every
/// checkpoint read with nothing; the runner still chains both its
/// accumulator and its state blob from what it saved.
#[tokio::test]
async fn runner_reads_its_own_state_past_a_lagging_replica() {
    use saci::distributed::runner::{DistributedRunner, RunnerConfig};
    use saci::distributed::strategy::CheckpointStrategy;

    let dir = TempDir::new().expect("tempdir");
    let mut wrapped = RebalancingStore::new(store(&dir), Rebalance::Never);
    wrapped.blind_reads = true;
    register_empty(&wrapped.inner, 0).await;
    register_empty(&wrapped.inner, 1).await;
    let priors = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let runtime = ChainRuntime {
        calls: std::sync::atomic::AtomicI64::new(0),
        priors: std::sync::Arc::clone(&priors),
    };
    let config = RunnerConfig {
        checkpoint_strategy: CheckpointStrategy::None,
        ..Default::default()
    };
    let runner = DistributedRunner::new(wrapped.clone(), Box::new(runtime), config);
    let processed = tokio::time::timeout(Duration::from_secs(10), runner.run(accumulator_world))
        .await
        .expect("runner finishes")
        .expect("run");
    assert_eq!(processed, 2);

    let saves = wrapped.accumulator_saves();
    assert_eq!(saves.len(), 2, "{saves:?}");
    assert_eq!(saves[1].supersedes, Some(saves[0].claim_id));
    assert_eq!(saves[1].rows, 2, "the second save holds both batches' rows");
    assert_eq!(
        priors.lock().expect("priors").as_slice(),
        &[None, Some(vec![1])],
        "the second call receives the first call's state blob"
    );
}

/// A source that rewinds on request and records what it was asked to do.
struct Rewinding {
    seen: std::sync::Arc<std::sync::Mutex<Vec<saci::io::SeekTarget>>>,
}

#[async_trait::async_trait]
impl saci::io::Source for Rewinding {
    fn schema(&self) -> std::sync::Arc<arrow_schema::Schema> {
        seek_schema()
    }

    async fn next_batch(&mut self) -> SaciResult<Option<arrow_array::RecordBatch>> {
        Ok(None)
    }

    async fn seek(&mut self, target: &saci::io::SeekTarget) -> SaciResult<saci::io::SeekOutcome> {
        self.seen.lock().expect("seen").push(target.clone());
        Ok(saci::io::SeekOutcome::Rewound {
            position: "the start".to_string(),
        })
    }
}

/// A source that keeps the trait's default `seek`.
struct Plain;

#[async_trait::async_trait]
impl saci::io::Source for Plain {
    fn schema(&self) -> std::sync::Arc<arrow_schema::Schema> {
        seek_schema()
    }

    async fn next_batch(&mut self) -> SaciResult<Option<arrow_array::RecordBatch>> {
        Ok(None)
    }
}

struct Discard;

#[async_trait::async_trait]
impl saci::io::Sink for Discard {
    async fn write_batch(&mut self, _batch: &arrow_array::RecordBatch) -> SaciResult<()> {
        Ok(())
    }

    async fn finish(&mut self) -> SaciResult<()> {
        Ok(())
    }

    fn schema(&self) -> std::sync::Arc<arrow_schema::Schema> {
        seek_schema()
    }
}

fn seek_schema() -> std::sync::Arc<arrow_schema::Schema> {
    std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "v",
        arrow_schema::DataType::Int32,
        false,
    )]))
}

/// A cursor reset queues a seek for every source it touched, and the next start applies it
/// whether or not `batch_resume` persists processor state: a connector that rewinds is
/// rewound, one that cannot says so, and nothing stays pending.
#[tokio::test]
async fn pending_seeks_are_applied_without_batch_resume() {
    use saci::inspector_wire::SeekState;
    use saci::service::{BuiltWorkflow, RunMode, RunOptions};

    let dir = TempDir::new().expect("tempdir");
    let client = std::sync::Arc::new(
        RedbStateClient::open(&dir.path().join("state.redb")).expect("open state"),
    );
    let sources = vec!["a".to_string(), "b".to_string()];
    client
        .reset_workflow("w", &sources, &[], None, None, true)
        .await
        .expect("queue the seeks");
    for state in client.seek_states("w", &sources).await.expect("states") {
        assert_eq!(state.state, SeekState::Pending, "{state:?}");
    }

    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let workflow = BuiltWorkflow::builder("w")
        .source(
            "a",
            "A",
            Rewinding {
                seen: std::sync::Arc::clone(&seen),
            },
        )
        .source("b", "B", Plain)
        .sink("out_a", "A", Discard)
        .sink("out_b", "B", Discard)
        .link("a", "out_a")
        .link("b", "out_b")
        .run_mode(RunMode::Once)
        .batch_resume(false)
        .build()
        .expect("the workflow builds");
    workflow
        .run(
            RunOptions::new(tokio_util::sync::CancellationToken::new())
                .state(std::sync::Arc::clone(&client)),
        )
        .await
        .expect("the run applies the seeks and finishes");

    {
        let seen = seen.lock().expect("seen");
        assert_eq!(seen.len(), 1, "the rewinding source was asked exactly once");
        assert!(
            seen[0].is_origin(),
            "a reset with no target seeks the origin"
        );
    }

    let states = client.seek_states("w", &sources).await.expect("states");
    assert_eq!(states.len(), 2);
    assert_eq!(states[0].source, "a");
    assert_eq!(states[0].state, SeekState::Rewound, "{states:?}");
    assert_eq!(states[1].source, "b");
    assert_eq!(states[1].state, SeekState::Unsupported, "{states:?}");
    assert!(
        states[1]
            .reason
            .as_deref()
            .is_some_and(|r| r.contains("replayable")),
        "the default reason is recorded: {states:?}"
    );
    for source in &sources {
        assert!(
            client
                .pending_seek("w", source)
                .await
                .expect("pending")
                .is_none(),
            "nothing is left pending for {source}"
        );
    }
}
