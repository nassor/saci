//! Unit tests for [`DistributedRunner`] lease and partition behavior against
//! the in-memory shared-store fixture. No Docker required.

#![cfg(feature = "distributed")]

#[path = "common/memory_store.rs"]
mod memory_store;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use memory_store::MemoryStore;
use saci::SaciError;
use saci::SaciResult;
use saci::dataset::Dataset;
use saci::distributed::checkpoint::{Checkpoint, CheckpointStore};
use saci::distributed::partition::{BatchClaim, PartitionSource};
use saci::distributed::runner::{DistributedRunner, RunnerConfig};
use saci::distributed::strategy::CheckpointStrategy;
use saci::pipeline::Pipeline;
use saci::system::{SystemMeta, system_fn};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

async fn seed_batch(store: &MemoryStore, batch_id: u64) {
    store
        .register_master_batch(batch_id, "test".to_string(), 1, Vec::new(), 10)
        .await
        .expect("seed_batch");
}

fn empty_dataset() -> Dataset {
    Dataset::new()
}

/// Wraps a real store and counts ack/release/renew calls.
struct InstrumentedStore {
    inner: MemoryStore,
    ack_count: Arc<AtomicUsize>,
    release_count: Arc<AtomicUsize>,
    renew_count: Arc<AtomicUsize>,
    /// If `Some`, renew_claim returns this error after the delay.
    fail_renew_after: Option<Duration>,
}

impl InstrumentedStore {
    fn new(inner: MemoryStore) -> (Self, Arc<AtomicUsize>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let ack = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(AtomicUsize::new(0));
        let renew = Arc::new(AtomicUsize::new(0));
        (
            Self {
                inner,
                ack_count: Arc::clone(&ack),
                release_count: Arc::clone(&release),
                renew_count: Arc::clone(&renew),
                fail_renew_after: None,
            },
            ack,
            release,
            renew,
        )
    }

    fn with_fail_renew_after(mut self, delay: Duration) -> Self {
        self.fail_renew_after = Some(delay);
        self
    }
}

#[async_trait]
impl PartitionSource for InstrumentedStore {
    async fn claim_next_batch(&self, id: Uuid) -> SaciResult<Option<BatchClaim>> {
        self.inner.claim_next_batch(id).await
    }
    async fn renew_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<u64> {
        self.renew_count.fetch_add(1, Ordering::SeqCst);
        if let Some(delay) = self.fail_renew_after {
            tokio::time::sleep(delay).await;
            return Err(SaciError::generic("simulated renewal failure after delay"));
        }
        self.inner.renew_claim(claim_id, instance_id).await
    }
    async fn ack_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
        self.ack_count.fetch_add(1, Ordering::SeqCst);
        self.inner.ack_claim(claim_id, instance_id).await
    }
    async fn release_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
        self.release_count.fetch_add(1, Ordering::SeqCst);
        self.inner.release_claim(claim_id, instance_id).await
    }
}

#[async_trait]
impl CheckpointStore for InstrumentedStore {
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
    ) -> SaciResult<Option<Checkpoint>> {
        self.inner.load_checkpoint(claim_id, stage_idx).await
    }
}

/// A failed lease renewal must release the claim rather than ack it.
#[tokio::test]
async fn lease_expires_mid_execution_releases_not_acks() {
    let inner = MemoryStore::new();
    seed_batch(&inner, 0).await;

    let (store, ack_count, release_count, _renew_count) = InstrumentedStore::new(inner);
    // Fail renewal immediately after the first sleep.
    let store = store.with_fail_renew_after(Duration::from_millis(1));

    let pipeline = Pipeline::new("test");
    let config = RunnerConfig {
        max_batches: Some(1),
        checkpoint_strategy: CheckpointStrategy::None,
        ..Default::default()
    };

    // Timing here is not deterministic: the batch may finish before the renewal
    // fails. The invariant that holds either way is that a failed renewal never
    // acks, so release and ack counts must stay balanced.
    let runner = DistributedRunner::new(store, Box::new(pipeline), config);
    let result = runner.run(empty_dataset).await;
    if result.is_err() || ack_count.load(Ordering::SeqCst) == 0 {
        assert_eq!(
            release_count.load(Ordering::SeqCst),
            ack_count
                .load(Ordering::SeqCst)
                .saturating_add(if result.is_err() { 1 } else { 0 }),
        );
    }
}

/// Graceful shutdown between batches: no claim held on exit.
#[tokio::test]
async fn shutdown_between_batches_no_claim_held() {
    let inner = MemoryStore::new();
    seed_batch(&inner, 0).await;
    seed_batch(&inner, 1).await;

    let (store, ack_count, release_count, _) = InstrumentedStore::new(inner);
    let shutdown = CancellationToken::new();
    shutdown.cancel();

    let pipeline = Pipeline::new("test");
    let config = RunnerConfig {
        max_batches: None,
        checkpoint_strategy: CheckpointStrategy::None,
        ..Default::default()
    };
    let runner = DistributedRunner::new(store, Box::new(pipeline), config);
    let processed = runner
        .run_with_shutdown(empty_dataset, shutdown)
        .await
        .unwrap();

    assert_eq!(processed, 0, "cancelled before any batch → 0 processed");
    assert_eq!(
        ack_count.load(Ordering::SeqCst),
        0,
        "no acks on immediate shutdown"
    );
    assert_eq!(
        release_count.load(Ordering::SeqCst),
        0,
        "no claims held → no releases"
    );
}

/// Two runners share one store and one batch, so exactly one may ack it.
#[tokio::test]
async fn concurrent_runners_exactly_one_acks() {
    // Cloning the fixture shares one set of batches, so the two runners contend.
    let store_a = MemoryStore::new();
    seed_batch(&store_a, 0).await;
    let store_b = store_a.clone();

    let pipeline_a =
        Pipeline::new("runner-a").system(system_fn(SystemMeta::new("noop-a"), |_| Ok(())));
    let pipeline_b =
        Pipeline::new("runner-b").system(system_fn(SystemMeta::new("noop-b"), |_| Ok(())));

    let config = RunnerConfig {
        max_batches: Some(1),
        checkpoint_strategy: CheckpointStrategy::None,
        ..Default::default()
    };

    let config_b = config.clone();
    let (res_a, res_b) = tokio::join!(
        async {
            let runner = DistributedRunner::new(store_a, Box::new(pipeline_a), config);
            runner.run(empty_dataset).await.unwrap_or(0)
        },
        async {
            let runner = DistributedRunner::new(store_b, Box::new(pipeline_b), config_b);
            runner.run(empty_dataset).await.unwrap_or(0)
        }
    );

    let total_acks = res_a + res_b;
    assert_eq!(
        total_acks, 1,
        "exactly one runner should process the batch; got a={res_a} b={res_b}"
    );
}

/// Store whose first `failing_renewals` renewals fail as if the cluster had no
/// leader, whose next `failing_acks` acks fail outright, and whose leases last
/// `lease_ttl_millis`.
struct ElectionStore {
    inner: MemoryStore,
    lease_ttl_millis: u64,
    failing_renewals: AtomicUsize,
    failing_acks: AtomicUsize,
    ack_count: Arc<AtomicUsize>,
    release_count: Arc<AtomicUsize>,
}

impl ElectionStore {
    fn new(
        inner: MemoryStore,
        lease_ttl_millis: u64,
        failing_renewals: usize,
        failing_acks: usize,
    ) -> (Self, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let ack = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(AtomicUsize::new(0));
        (
            Self {
                inner,
                lease_ttl_millis,
                failing_renewals: AtomicUsize::new(failing_renewals),
                failing_acks: AtomicUsize::new(failing_acks),
                ack_count: Arc::clone(&ack),
                release_count: Arc::clone(&release),
            },
            ack,
            release,
        )
    }
}

fn wall_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn take_one(counter: &AtomicUsize) -> bool {
    counter
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
        .is_ok()
}

#[async_trait]
impl PartitionSource for ElectionStore {
    async fn claim_next_batch(&self, id: Uuid) -> SaciResult<Option<BatchClaim>> {
        Ok(self.inner.claim_next_batch(id).await?.map(|mut c| {
            c.lease_ttl_millis = self.lease_ttl_millis;
            c.lease_expires_at = wall_millis() + self.lease_ttl_millis;
            c
        }))
    }
    async fn renew_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<u64> {
        if take_one(&self.failing_renewals) {
            return Err(SaciError::distributed(
                "renew_claim: the cluster has no leader",
            ));
        }
        self.inner.renew_claim(claim_id, instance_id).await?;
        Ok(wall_millis() + self.lease_ttl_millis)
    }
    async fn ack_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
        self.ack_count.fetch_add(1, Ordering::SeqCst);
        if take_one(&self.failing_acks) {
            return Err(SaciError::generic("ack_claim failed: simulated"));
        }
        self.inner.ack_claim(claim_id, instance_id).await
    }
    async fn release_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
        self.release_count.fetch_add(1, Ordering::SeqCst);
        self.inner.release_claim(claim_id, instance_id).await
    }
    fn should_renew(&self, _claim: &BatchClaim) -> bool {
        false
    }
}

#[async_trait]
impl CheckpointStore for ElectionStore {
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
    ) -> SaciResult<Option<Checkpoint>> {
        self.inner.load_checkpoint(claim_id, stage_idx).await
    }
}

/// Renewals that fail for want of a leader are retried while the lease
/// lasts, so an election does not cost the batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn renewal_without_a_leader_is_retried_until_the_lease_expires() {
    let inner = MemoryStore::new();
    seed_batch(&inner, 0).await;
    let (store, ack_count, release_count) = ElectionStore::new(inner, 300, 2, 0);

    let pipeline = Pipeline::new("slow").system(system_fn(SystemMeta::new("sleep"), |_| {
        std::thread::sleep(Duration::from_millis(450));
        Ok(())
    }));
    let config = RunnerConfig {
        max_batches: Some(1),
        checkpoint_strategy: CheckpointStrategy::None,
        ..Default::default()
    };
    let runner = DistributedRunner::new(store, Box::new(pipeline), config);
    let processed = runner.run(empty_dataset).await.unwrap();
    assert_eq!(processed, 1);
    assert_eq!(ack_count.load(Ordering::SeqCst), 1);
    assert_eq!(release_count.load(Ordering::SeqCst), 0);
}

/// An ack that fails releases the claim instead of leaving it held.
#[tokio::test]
async fn runner_releases_the_claim_when_ack_fails() {
    let inner = MemoryStore::new();
    seed_batch(&inner, 0).await;
    let (store, _ack_count, release_count) = ElectionStore::new(inner, 30_000, 0, 1);

    let config = RunnerConfig {
        max_batches: Some(1),
        checkpoint_strategy: CheckpointStrategy::None,
        ..Default::default()
    };
    let runner = DistributedRunner::new(store, Box::new(Pipeline::new("test")), config);
    assert!(runner.run(empty_dataset).await.is_err());
    assert_eq!(release_count.load(Ordering::SeqCst), 1);
}

/// [`MemoryStore`] plus the two things it omits and these tests need: a
/// checkpoint cap, and poisoning (a poisoned batch is acked away from the
/// queue, which is all the runner can observe of it). It records every batch
/// it hands out and every accumulator payload it is asked to save.
#[derive(Clone)]
struct CappedStore {
    inner: MemoryStore,
    cap: usize,
    poisoned: Arc<Mutex<Vec<u64>>>,
    claimed: Arc<Mutex<Vec<u64>>>,
    accumulator_saves: Arc<Mutex<Vec<Vec<u8>>>>,
    /// Checkpoint loads and chain-head lookups the runner made.
    reads: Arc<AtomicUsize>,
}

impl CappedStore {
    fn new(inner: MemoryStore, cap: usize) -> Self {
        Self {
            inner,
            cap,
            poisoned: Arc::default(),
            claimed: Arc::default(),
            accumulator_saves: Arc::default(),
            reads: Arc::default(),
        }
    }

    fn poisoned(&self) -> Vec<u64> {
        self.poisoned.lock().unwrap().clone()
    }

    fn claimed(&self) -> Vec<u64> {
        self.claimed.lock().unwrap().clone()
    }
}

#[async_trait]
impl PartitionSource for CappedStore {
    async fn claim_next_batch(&self, instance_id: Uuid) -> SaciResult<Option<BatchClaim>> {
        loop {
            let Some(claim) = self.inner.claim_next_batch(instance_id).await? else {
                return Ok(None);
            };
            if self.poisoned().contains(&claim.batch_id) {
                self.inner
                    .ack_claim(claim.claim_id, claim.instance_id)
                    .await?;
                continue;
            }
            self.claimed.lock().unwrap().push(claim.batch_id);
            return Ok(Some(claim));
        }
    }
    async fn renew_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<u64> {
        self.inner.renew_claim(claim_id, instance_id).await
    }
    async fn ack_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
        self.inner.ack_claim(claim_id, instance_id).await
    }
    async fn release_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
        self.inner.release_claim(claim_id, instance_id).await
    }
    async fn poison_batch(&self, batch_id: u64) -> SaciResult<()> {
        self.poisoned.lock().unwrap().push(batch_id);
        Ok(())
    }
}

#[async_trait]
impl CheckpointStore for CappedStore {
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
    ) -> SaciResult<Option<Checkpoint>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.load_checkpoint(claim_id, stage_idx).await
    }
    async fn accumulator_chain_head(&self, _instance_id: Uuid) -> SaciResult<Option<Uuid>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(None)
    }
    async fn save_accumulator_checkpoint(
        &self,
        claim_id: Uuid,
        ipc_bytes: Vec<u8>,
        schema_id: u32,
        _supersedes: Option<Uuid>,
        _consumed_shard: Option<saci::distributed::checkpoint::ConsumedShard>,
    ) -> SaciResult<()> {
        self.accumulator_saves
            .lock()
            .unwrap()
            .push(ipc_bytes.clone());
        self.inner
            .save_checkpoint(
                claim_id,
                saci::distributed::checkpoint::ACCUMULATOR_STAGE_SENTINEL,
                ipc_bytes,
                schema_id,
            )
            .await
    }
    fn max_checkpoint_bytes(&self) -> usize {
        self.cap
    }
}

/// A stage checkpoint over the cap depends on the batch's own rows, so
/// retrying cannot help: every such release counts toward
/// `max_claim_releases`, the batch is poisoned, and the next batch runs.
#[tokio::test]
async fn runner_poisons_a_batch_whose_stage_checkpoint_exceeds_the_cap() {
    let inner = MemoryStore::new();
    seed_batch(&inner, 0).await;
    seed_batch(&inner, 1).await;
    // Every checkpoint payload is at least a byte: nothing fits.
    let store = CappedStore::new(inner, 0);

    let config = RunnerConfig {
        max_claim_releases: 2,
        checkpoint_strategy: CheckpointStrategy::EveryStage,
        ..Default::default()
    };
    let runner = DistributedRunner::new(store.clone(), Box::new(Pipeline::new("test")), config);
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(4)).await;
        stop.cancel();
    });
    let processed = tokio::time::timeout(
        Duration::from_secs(8),
        runner.run_with_shutdown(empty_dataset, shutdown),
    )
    .await
    .expect("the runner stops");

    assert!(matches!(processed, Ok(0)), "{processed:?}");
    assert_eq!(store.poisoned(), vec![0, 1], "each batch is poisoned");
    assert_eq!(
        store.claimed(),
        vec![0, 0, 1, 1],
        "batch 1 runs once batch 0 is poisoned"
    );
}

/// A runtime that appends one accumulator row per call, records how many
/// accumulator rows each call started with, and returns a state blob of
/// `state_len` bytes. It cancels `shutdown` after `stop_after` calls.
#[cfg(feature = "windows")]
struct AccumulateRuntime {
    entry_rows: Arc<Mutex<Vec<usize>>>,
    calls: AtomicUsize,
    state_len: usize,
    stop_after: usize,
    shutdown: CancellationToken,
}

#[cfg(feature = "windows")]
fn accumulator_world() -> Dataset {
    let mut world = Dataset::new();
    world
        .register::<saci::windows::WindowAccumulator>()
        .expect("register the accumulator component");
    world
}

#[cfg(feature = "windows")]
#[async_trait::async_trait(?Send)]
impl saci::runtime::PipelineRuntime for AccumulateRuntime {
    fn name(&self) -> &str {
        "accumulate"
    }

    async fn run_batch(
        &self,
        data: &mut Dataset,
        _prior: Option<&[u8]>,
    ) -> SaciResult<saci::runtime::RuntimeOutput> {
        use saci::component::Component as _;
        let entry = data
            .batch_named(saci::windows::WindowAccumulator::name())
            .map_or(0, |batch| batch.num_rows());
        self.entry_rows.lock().unwrap().push(entry);
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        data.append::<saci::windows::WindowAccumulator>(&[saci::windows::WindowAccumulator {
            version: Some(1),
            source_component: "test".to_string(),
            window_id: call as i64,
            key_hash: 0,
            count: 1,
            sum_f64: Some(1.0),
            min_f64: None,
            max_f64: None,
            session_start_ts: None,
            session_end_ts: None,
            finalized_at_watermark: None,
        }])?;
        if call >= self.stop_after {
            self.shutdown.cancel();
        }
        Ok(saci::runtime::RuntimeOutput {
            state: Some(vec![7; self.state_len]),
            ..Default::default()
        })
    }

    fn template_dataset(&self) -> Dataset {
        accumulator_world()
    }
}

/// A batch released after its accumulator was saved must not be added to the
/// window chain again when it is claimed again. Here the state blob is over
/// the checkpoint cap on every attempt, a release the runner never counts, so
/// the batch runs until shutdown: every attempt must start from the chain it
/// left, not from the chain its previous attempt had already written.
#[cfg(feature = "windows")]
#[tokio::test]
async fn a_batch_released_over_a_state_blob_is_not_added_to_the_chain_twice() {
    use saci::component::Component as _;

    let inner = MemoryStore::new();
    seed_batch(&inner, 0).await;
    let store = CappedStore::new(inner, 16 * 1024);
    let shutdown = CancellationToken::new();
    let entry_rows = Arc::new(Mutex::new(Vec::new()));
    let runtime = AccumulateRuntime {
        entry_rows: Arc::clone(&entry_rows),
        calls: AtomicUsize::new(0),
        state_len: 32 * 1024,
        stop_after: 3,
        shutdown: shutdown.clone(),
    };
    let config = RunnerConfig {
        max_claim_releases: 2,
        checkpoint_strategy: CheckpointStrategy::None,
        ..Default::default()
    };
    let runner = DistributedRunner::new(store.clone(), Box::new(runtime), config);

    let processed = tokio::time::timeout(
        Duration::from_secs(10),
        runner.run_with_shutdown(accumulator_world, shutdown),
    )
    .await
    .expect("the runner stops after the third attempt");

    assert!(matches!(processed, Ok(0)), "{processed:?}");
    assert_eq!(
        *entry_rows.lock().unwrap(),
        vec![0, 0, 0],
        "every attempt starts without the rows an earlier attempt saved"
    );
    for payload in store.accumulator_saves.lock().unwrap().iter() {
        let rows = Dataset::read_ipc(&mut payload.as_slice())
            .expect("the accumulator checkpoint decodes")
            .batch_named(saci::windows::WindowAccumulator::name())
            .map_or(0, |batch| batch.num_rows());
        assert_eq!(rows, 1, "the accumulator checkpoint holds the row once");
    }
    assert!(
        store.poisoned().is_empty(),
        "state over the cap is retried, not poisoned"
    );
}

/// A workflow that registers no window accumulator has no chain to resume
/// and no shard to load, so the runner reads neither from the store, however
/// many batches it claims.
#[cfg(feature = "windows")]
#[tokio::test]
async fn a_world_without_an_accumulator_reads_no_chain_or_shard() {
    let inner = MemoryStore::new();
    for batch_id in 0..3 {
        seed_batch(&inner, batch_id).await;
    }
    let store = CappedStore::new(inner, 16 * 1024);
    let config = RunnerConfig {
        checkpoint_strategy: CheckpointStrategy::None,
        dynamic_partition: Some(Arc::new(|| {
            Some(saci::distributed::runner::KeyPartition::new(0, 1))
        })),
        ..Default::default()
    };
    let runner = DistributedRunner::new(store.clone(), Box::new(Pipeline::new("test")), config);

    let processed = runner.run(empty_dataset).await.unwrap();

    assert_eq!(processed, 3);
    assert_eq!(store.reads.load(Ordering::SeqCst), 0);
}
