//! [`DistributedRunner`]: orchestration loop for distributed Arrow batch execution.
//!
//! For each claimed batch the runner builds a fresh [`Dataset`] from `world_factory()`,
//! restores the window accumulator and the runtime's opaque state blob it saved for its
//! previous batch, calls `runtime.run_batch`, saves a checkpoint, then acks the claim.
//! The runtime is a template reused across batches: it keeps no per-batch state, and its
//! own data, sources, and sinks go unused because partition data arrives via
//! [`PartitionSource`].
//!
//! The runner holds what it last saved (the accumulator and the state blob), its release
//! counts, its backoff and its next expired-lease sweep in memory across calls to
//! [`DistributedRunner::run`], so a caller that re-enters `run` after an idle pause
//! continues both chains. A new runner resumes its accumulator chain from the newest
//! accumulator checkpoint saved under its `instance_id`, so a node that restarts with
//! the same id picks up its open windows; with none, it starts from this partition's
//! rebalanced shard.
//!
//! Lease renewal is checked before execution. If [`PartitionSource::renew_claim`] fails the
//! runner stops and returns an error; continuing past a lease failure would violate
//! at-most-once semantics.
//!
//! A batch whose state cannot be persisted is never acked. On a checkpoint or state-save
//! failure the runner calls [`PartitionSource::release_claim`] so the next runner retries
//! it, and a dataset at or above the store's checkpoint cap fails with
//! [`SaciError::configuration`] rather than being acked with partial state. The stage
//! checkpoint, the processor state and the accumulator are encoded and size-checked before
//! the first write, then written in that order, the accumulator last, so a release never
//! follows a save that already added the batch to the window chain. Each release is
//! followed by a backoff (100 ms, doubling to 5 s). Every release counts toward
//! [`RunnerConfig::max_claim_releases`], a processor error's and a stage checkpoint over
//! the cap included (its size is the batch's own rows, so retrying cannot help), except
//! two: processor state or accumulator over the store's checkpoint cap, which is logged
//! once per batch and retried, and an accumulator save the store refused after a
//! rebalance, which restarts the chain from the shard. Once one batch's consecutive count
//! reaches the limit the runner calls [`PartitionSource::poison_batch`], so a batch no
//! runner can process does not hold the loop.
//!
//! Each claimed batch opens a `workflow.batch` root span holding one
//! `runtime.run`, so one claim is one trace in the dashboard. `runtime.run` is
//! the contextual parent of whatever the runtime opens: `pipeline.run` for a
//! native pipeline, `processor.batch` for a processor component or a native
//! plugin.

use std::collections::HashMap;
#[cfg(feature = "windows")]
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::PipelineRuntime;
use crate::RuntimeOutput;

use crate::SaciError;
use crate::SaciResult;
use crate::dataset::Dataset;
use crate::distributed::checkpoint::CheckpointStore;
use crate::distributed::partition::{BatchClaim, PartitionSource};
use crate::distributed::strategy::CheckpointStrategy;
use crate::metrics::{SourceMetrics, WorkflowMetrics};
#[cfg(test)]
use crate::pipeline::Pipeline;

pub use crate::partition::KeyPartition;

/// First pause after a released claim; it doubles on each consecutive release.
const RELEASE_BACKOFF_START: Duration = Duration::from_millis(100);
/// Longest pause between a released claim and the next claim attempt.
const RELEASE_BACKOFF_CAP: Duration = Duration::from_secs(5);

/// Longest pause between retries of a store call the cluster could not
/// commit because it has no leader; shorter for leases under 1.5 s.
const LEADERLESS_RETRY: Duration = Duration::from_millis(250);

/// Most batches whose consecutive releases a runner tracks at once.
const MAX_TRACKED_RELEASES: usize = 1024;

/// How long the claim a runner holds stays valid, for retrying store calls
/// through an election: starts at the claim's lease expiry and moves to the
/// expiry each successful renewal returns.
struct Lease {
    /// Unix milliseconds the lease expires at.
    deadline: std::sync::atomic::AtomicU64,
    /// Pause between leaderless retries.
    pause: Duration,
}

impl Lease {
    fn of(claim: &BatchClaim) -> Self {
        Self {
            deadline: std::sync::atomic::AtomicU64::new(claim.lease_expires_at),
            pause: LEADERLESS_RETRY.min(Duration::from_millis((claim.lease_ttl_millis / 6).max(1))),
        }
    }
}

/// How long past the moment it is sent an ack keeps retrying while the
/// cluster has no reachable leader, whatever is left of the lease; well over
/// one election.
const ACK_RETRY_WINDOW: Duration = Duration::from_secs(30);

/// Run `op` again after `lease.pause` while it fails with
/// [`SaciError::Distributed`] (the cluster has no leader) and the next try
/// still lands before the lease expires; any other answer, the last error at
/// the deadline, or `shutdown` firing ends the retries.
async fn retry_leaderless<T, Fut>(
    lease: &Lease,
    shutdown: &CancellationToken,
    mut op: impl FnMut() -> Fut,
) -> SaciResult<T>
where
    Fut: std::future::Future<Output = SaciResult<T>>,
{
    loop {
        let err = match op().await {
            Err(e @ SaciError::Distributed(_)) => e,
            other => return other,
        };
        let deadline = lease.deadline.load(std::sync::atomic::Ordering::SeqCst);
        if shutdown.is_cancelled() || now_millis() + lease.pause.as_millis() as u64 >= deadline {
            return Err(err);
        }
        tokio::select! {
            () = tokio::time::sleep(lease.pause) => {}
            () = shutdown.cancelled() => return Err(err),
        }
    }
}

/// Renew `claim` through [`retry_leaderless`], moving `lease` to the new expiry.
async fn renew_leased<S: PartitionSource + ?Sized>(
    store: &S,
    claim_id: Uuid,
    instance_id: Uuid,
    lease: &Lease,
    shutdown: &CancellationToken,
) -> SaciResult<u64> {
    let expires_at =
        retry_leaderless(lease, shutdown, || store.renew_claim(claim_id, instance_id)).await?;
    lease
        .deadline
        .store(expires_at, std::sync::atomic::Ordering::SeqCst);
    Ok(expires_at)
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Configuration for an [`DistributedRunner`].
#[derive(Clone)]
pub struct RunnerConfig {
    /// Unique identifier for this runner instance.
    pub instance_id: Uuid,
    /// Checkpoint frequency.
    pub checkpoint_strategy: CheckpointStrategy,
    /// Default schema version applied when writing checkpoints.
    pub schema_id: u32,
    /// Maximum number of batches to process (useful for testing).
    pub max_batches: Option<usize>,
    /// How frequently to check lease renewal (in milliseconds).
    pub lease_renewal_check_interval_millis: u64,
    /// The workflow this runner drives, for the `workflow.batch` root span.
    /// Defaults to an empty string so existing library tests keep compiling.
    pub workflow_id: String,
    /// The declared id of the one processor node cluster mode runs, for
    /// `runtime.run`'s `processor` field. Defaults to an empty string so
    /// existing library tests keep compiling.
    pub processor_id: String,
    /// Consecutive releases of one batch's claims after which the runner
    /// calls [`PartitionSource::poison_batch`] for it. An ack of the batch
    /// resets its count. Default 8; a value of 0 behaves as 1.
    pub max_claim_releases: u32,
    /// Optional key-based partition mask for multi-instance window accumulation.
    ///
    /// When `Some`, the runner injects a [`KeyPartition`] resource that `WindowedSystem`
    /// reads to filter out rows belonging to other instances. `None`, the default, lets
    /// every runner process every row.
    #[cfg(feature = "windows")]
    pub partition_mask: Option<KeyPartition>,
    /// Optional dynamic partition provider evaluated before each claim, so a
    /// membership change moves accumulator shard ownership at once.
    ///
    /// `Some(kp)` selects the rebalanced accumulator shard of
    /// `kp.instance_ordinal`; no [`KeyPartition`] resource is inserted, because
    /// a claim already hands its rows to one runner exclusively. `None` means
    /// this node is not a voter: the runner claims nothing and returns.
    #[cfg(feature = "windows")]
    pub dynamic_partition: Option<Arc<dyn Fn() -> Option<KeyPartition> + Send + Sync>>,
}

impl std::fmt::Debug for RunnerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut s = f.debug_struct("RunnerConfig");
        s.field("instance_id", &self.instance_id)
            .field("checkpoint_strategy", &self.checkpoint_strategy)
            .field("schema_id", &self.schema_id)
            .field("max_batches", &self.max_batches)
            .field(
                "lease_renewal_check_interval_millis",
                &self.lease_renewal_check_interval_millis,
            )
            .field("workflow_id", &self.workflow_id)
            .field("processor_id", &self.processor_id)
            .field("max_claim_releases", &self.max_claim_releases);
        #[cfg(feature = "windows")]
        s.field("partition_mask", &self.partition_mask)
            .field("dynamic_partition", &self.dynamic_partition.is_some());
        s.finish()
    }
}

impl Default for RunnerConfig {
    fn default() -> Self {
        Self {
            instance_id: Uuid::now_v7(),
            checkpoint_strategy: CheckpointStrategy::EveryStage,
            schema_id: 1,
            max_batches: None,
            lease_renewal_check_interval_millis: 5_000,
            workflow_id: String::new(),
            processor_id: String::new(),
            max_claim_releases: 8,
            #[cfg(feature = "windows")]
            partition_mask: None,
            #[cfg(feature = "windows")]
            dynamic_partition: None,
        }
    }
}

/// Distributed runner that claims Arrow row-range batches, runs them through a
/// [`PipelineRuntime`] template, checkpoints intermediate state, and acks on completion.
///
/// Per-partition [`Dataset`]s arrive via [`PartitionSource`]; the runtime's own sources
/// and sinks are unused in distributed mode.
///
/// ```no_run
/// # #[cfg(feature = "distributed")]
/// # {
/// use saci::distributed::runner::{DistributedRunner, RunnerConfig};
///
/// async fn example() {}
/// # }
/// ```
pub struct DistributedRunner<S> {
    store: S,
    runtime: Box<dyn PipelineRuntime>,
    config: RunnerConfig,
    workflow_metrics: WorkflowMetrics,
    source_metrics: SourceMetrics,
    /// Held by one `run_with_shutdown` call for its whole length.
    progress: tokio::sync::Mutex<RunProgress>,
}

/// What one runner carries from one batch, and one `run` call, to the next.
#[derive(Default)]
struct RunProgress {
    /// Runtime state blob of the last successful `save_processor_state`.
    state: Option<Vec<u8>>,
    /// Claim and accumulator batch of the last successful `save_accumulator_state`.
    #[cfg(all(feature = "windows", feature = "distributed"))]
    accumulator: Option<(Uuid, arrow_array::RecordBatch)>,
    /// Whether this runner already asked the store for the chain head a
    /// previous process with its instance id saved.
    #[cfg(all(feature = "windows", feature = "distributed"))]
    chain_resumed: bool,
    /// When the next `reclaim_expired` sweep is due; kept across `run` calls.
    next_sweep: Option<tokio::time::Instant>,
    /// Consecutive releases per batch id.
    releases: HashMap<u64, u32>,
    /// Pause after the next counted release; starts at `RELEASE_BACKOFF_START`.
    release_backoff: Option<Duration>,
    /// Batch id last reported as over the checkpoint cap.
    cap_reported: Option<u64>,
}

impl<S> DistributedRunner<S>
where
    S: PartitionSource + CheckpointStore,
{
    /// Create a runner that drives `runtime` once per claimed batch.
    ///
    /// Per-partition data comes from `world_factory` on each call to [`run`](Self::run).
    pub fn new(store: S, runtime: Box<dyn PipelineRuntime>, config: RunnerConfig) -> Self {
        let instruments = crate::metrics::instruments();
        Self {
            workflow_metrics: instruments.workflow(&config.workflow_id),
            source_metrics: instruments.source(&config.processor_id),
            store,
            runtime,
            config,
            progress: tokio::sync::Mutex::default(),
        }
    }

    /// The workflow this runner drives, from [`RunnerConfig::workflow_id`].
    #[must_use]
    pub fn workflow_id(&self) -> &str {
        &self.config.workflow_id
    }

    /// Run the processing loop until `max_batches` is reached, if configured, or no more
    /// batches are available.
    ///
    /// `world_factory` produces a fresh, empty [`Dataset`] per batch; register components
    /// and resources there. Lease renewal runs concurrently with execution at `TTL/3`
    /// cadence, and a mid-execution renewal failure cancels the run, releases the claim,
    /// and continues with the next batch.
    ///
    /// # Errors
    ///
    /// Returns the first hard [`SaciError`] encountered.
    pub async fn run(&self, world_factory: impl Fn() -> Dataset) -> SaciResult<usize> {
        self.run_with_shutdown(world_factory, CancellationToken::new())
            .await
    }

    /// Like [`run`](Self::run) but accepts a [`CancellationToken`] for graceful shutdown.
    ///
    /// The loop exits between batches, never mid-batch, so no lease is held on exit.
    /// Calls on one runner take turns: each holds the runner's progress (the
    /// accumulator and state chains, the release counts, the backoff) for its whole
    /// length, and a later call continues from it, also after a call whose future was
    /// dropped.
    pub async fn run_with_shutdown(
        &self,
        world_factory: impl Fn() -> Dataset,
        shutdown: CancellationToken,
    ) -> SaciResult<usize> {
        let mut processed = 0usize;
        let mut progress_guard = self.progress.lock().await;
        let progress: &mut RunProgress = &mut progress_guard;

        // Recycles orphaned leases from crashed runners without operator intervention.
        // The deadline check is non-blocking, so it fires as the loop iterates between
        // batches; the deadline lives in `progress`, so a caller that re-enters `run`
        // every idle poll still reaches it.
        let sweep_interval = Duration::from_secs(30); // ≈ default TTL (90 s) / 3

        loop {
            if let Some(max) = self.config.max_batches
                && processed >= max
            {
                break;
            }

            // No claim is held between batches, so this is a clean exit point.
            if shutdown.is_cancelled() {
                break;
            }

            let now = tokio::time::Instant::now();
            let due = *progress.next_sweep.get_or_insert(now + sweep_interval);
            if now >= due {
                progress.next_sweep = Some(now + sweep_interval);
                match self.store.reclaim_expired(Self::now_millis()).await {
                    Ok(n) => {
                        #[cfg(feature = "tracing")]
                        if n > 0 {
                            tracing::info!(reclaimed_count = n, "swept expired leases");
                        }
                        #[cfg(not(feature = "tracing"))]
                        let _ = n;
                    }
                    Err(e) => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(error = %e, "reclaim_expired sweep failed");
                        #[cfg(not(feature = "tracing"))]
                        let _ = e;
                    }
                }
            }

            // A dynamic provider reports this node's voter ordinal; `None`
            // means it is not a voter and owns no partition, so the runner
            // claims nothing and returns for its caller to wait for a role.
            #[cfg(all(feature = "windows", feature = "distributed"))]
            let shard_ordinal = match &self.config.dynamic_partition {
                Some(current) => match current() {
                    Some(kp) => Some(kp.instance_ordinal),
                    None => return Ok(processed),
                },
                None => self.config.partition_mask.map(|kp| kp.instance_ordinal),
            };

            let claim = match self.store.claim_next_batch(self.config.instance_id).await? {
                None => break,
                Some(c) => c,
            };

            // One root span per claimed batch, which is one trace in the
            // dashboard. Children are created inside
            // `batch_span.in_scope(...)`, so the batch span is their
            // contextual parent, which is the only form the subscriber's
            // sampler can follow; `in_scope` is synchronous, and an entered
            // guard held across this body's awaits would adopt every span the
            // runtime opens on this thread meanwhile.
            // `debug`, not `info`: the same per-item tree the standalone and
            // stream runners open, so it carries the same level and every
            // runner is treated alike. The default `log_level="error"`
            // materialises no span at all; `log_level="debug"` brings the
            // per-claim traces back.
            #[cfg(feature = "tracing")]
            let batch_span = tracing::debug_span!(
                "workflow.batch",
                workflow = %self.config.workflow_id,
                claim = %claim.claim_id,
                rows = tracing::field::Empty
            );

            let mut partition_data = world_factory();

            // Auto-hydrate claimed row-range payloads from the backing store
            // when the caller's world factory provides an empty shell Dataset.
            // A payload that exists but cannot be produced is never acked: the
            // claim goes back to the queue, and after `max_claim_releases`
            // consecutive releases the runner poisons the batch.
            if partition_data.rows() == 0 {
                let hydrated = match self.store.load_claimed_batch(&claim).await {
                    Ok(None) => Ok(()),
                    Ok(Some(batch)) => {
                        let registered = if partition_data.schemas().contains(&claim.component) {
                            Ok(())
                        } else {
                            partition_data.register_schema(&claim.component, batch.schema())
                        };
                        registered
                            .and_then(|()| partition_data.set_batch_named(&claim.component, batch))
                    }
                    Err(e) => Err(e),
                };
                if let Err(_e) = hydrated {
                    #[cfg(feature = "tracing")]
                    tracing::error!(
                        parent: &batch_span,
                        workflow = %self.config.workflow_id,
                        claim_id = %claim.claim_id,
                        error = %_e,
                        "claimed batch hydration failed; releasing claim for retry"
                    );
                    self.release_and_count(&claim, progress).await;
                    if !self.back_off(progress, &shutdown).await {
                        return Ok(processed);
                    }
                    continue;
                }
            }

            // Rows this claim admitted from the source, before any restored
            // accumulator rows join the dataset.
            let admitted_rows = partition_data.rows() as u64;
            let lease = Lease::of(&claim);

            // Only a world that registers a window accumulator has a chain to
            // resume, a shard to load and an accumulator to save.
            #[cfg(all(feature = "windows", feature = "distributed"))]
            let windowed = {
                use crate::component::Component as _;
                partition_data
                    .batch_named(crate::windows::WindowAccumulator::name())
                    .is_ok()
            };

            #[cfg(all(feature = "windows", feature = "distributed"))]
            let mut consumed_shard: Option<
                crate::distributed::checkpoint::ConsumedShard,
            > = None;

            #[cfg(all(feature = "windows", feature = "distributed"))]
            {
                // A static mask filters rows inside `WindowedSystem`, so it is
                // inserted as a resource. A dynamic partition only picks the
                // shard: the claim already gives this runner its rows
                // exclusively, and filtering would drop rows no other node sees.
                if self.config.dynamic_partition.is_none()
                    && let Some(kp) = self.config.partition_mask
                {
                    partition_data.insert_resource(kp);
                }

                use crate::component::Component as _;
                use crate::windows::WindowAccumulator;

                // A runner that has saved nothing yet resumes the chain a
                // previous process with this instance id left, once: its
                // head is the newest accumulator checkpoint of this instance.
                let resumed =
                    if windowed && progress.accumulator.is_none() && !progress.chain_resumed {
                        progress.chain_resumed = true;
                        match self.resume_chain().await {
                            Ok(head) => {
                                progress.accumulator = head;
                                Ok(())
                            }
                            Err(e) => {
                                progress.chain_resumed = false;
                                Err(e)
                            }
                        }
                    } else {
                        Ok(())
                    };

                // The chain continues from the accumulator this runner last
                // saved, kept in memory: a save forwarded by a follower returns
                // before the follower's own replica applies it, so a store read
                // here could miss it. With no chain, or an empty one, the claim
                // starts from this partition's rebalanced shard.
                let prior = progress
                    .accumulator
                    .as_ref()
                    .filter(|(_, batch)| batch.num_rows() > 0)
                    .map(|(_, batch)| batch.clone());
                let loaded_acc = match (resumed, prior) {
                    (Err(e), _) => Err(e),
                    (Ok(()), Some(batch)) => Ok(Some(batch)),
                    (Ok(()), None) if windowed => {
                        match self.load_partition_shard(shard_ordinal).await {
                            Ok((batch, shard)) => {
                                consumed_shard = shard;
                                Ok(batch)
                            }
                            Err(e) => Err(e),
                        }
                    }
                    (Ok(()), None) => Ok(None),
                };
                let restored = loaded_acc.and_then(|acc| match acc {
                    Some(batch) if windowed => {
                        let rows = WindowAccumulator::from_record_batch(&batch).map_err(|e| {
                            SaciError::generic(format!(
                                "DistributedRunner: failed to decode accumulator: {e}"
                            ))
                        })?;
                        partition_data
                            .append::<WindowAccumulator>(&rows)
                            .map_err(|e| {
                                SaciError::generic(format!(
                                    "DistributedRunner: failed to restore accumulator rows: {e}"
                                ))
                            })
                            .map(|_| ())
                    }
                    _ => Ok(()),
                });
                match restored {
                    Ok(()) => {}
                    Err(_e) => {
                        #[cfg(feature = "tracing")]
                        tracing::error!(
                            parent: &batch_span,
                            workflow = %self.config.workflow_id,
                            claim_id = %claim.claim_id,
                            error = %_e,
                            "accumulator load failed; releasing claim for retry"
                        );
                        self.release_and_count(&claim, progress).await;
                        if !self.back_off(progress, &shutdown).await {
                            return Ok(processed);
                        }
                        continue;
                    }
                }
            }

            if self.store.should_renew(&claim) {
                match renew_leased(
                    &self.store,
                    claim.claim_id,
                    claim.instance_id,
                    &lease,
                    &shutdown,
                )
                .await
                {
                    Ok(_) => {}
                    Err(e) => {
                        self.release_after_renewal(&claim, &e, progress).await;
                        return Err(SaciError::generic(format!(
                            "lease renewal failed for claim {}: {e}",
                            claim.claim_id
                        )));
                    }
                }
            }

            // Renewal is a sibling select branch, so tokio polls it concurrently with
            // `run_batch`. When renewal fails its branch resolves first, and dropping the
            // select cancels `run_batch` at its next `.await`.
            let renewal_interval = Duration::from_millis((claim.lease_ttl_millis / 3).max(1));
            let claim_id = claim.claim_id;
            let claim_instance_id = claim.instance_id;
            let store_ref = &self.store;
            let lease_ref = &lease;
            // A started run is never cut short by shutdown, so neither is its
            // renewal: only the lease bounds the leaderless retries.
            let never = CancellationToken::new();
            // Borrowed as a local for the same reason as `store_ref`: the async
            // block must not capture `self`.
            #[cfg(feature = "tracing")]
            let workflow_id_for_renewal = self.config.workflow_id.as_str();
            let renewal_branch = async {
                loop {
                    tokio::time::sleep(renewal_interval).await;
                    if let Err(e) =
                        renew_leased(store_ref, claim_id, claim_instance_id, lease_ref, &never)
                            .await
                    {
                        #[cfg(feature = "tracing")]
                        tracing::error!(
                            parent: &batch_span,
                            workflow = %workflow_id_for_renewal,
                            %claim_id,
                            error = %e,
                            "mid-execution lease renewal failed; cancelling run_batch"
                        );
                        return e;
                    }
                }
            };

            self.source_metrics.batch();
            self.source_metrics.rows(admitted_rows);

            #[cfg(feature = "tracing")]
            batch_span.record("rows", admitted_rows);

            enum RunOutcome {
                Ran(SaciResult<RuntimeOutput>),
                RenewalFailed(SaciError),
            }
            let runtime = &*self.runtime;
            // The contextual parent of whatever the runtime opens: `pipeline.run`
            // for a native pipeline, `processor.batch` for a processor component
            // or a native plugin.
            #[cfg(feature = "tracing")]
            let run_span = batch_span.in_scope(|| {
                tracing::debug_span!(
                    "runtime.run",
                    workflow = %self.config.workflow_id,
                    processor = %self.config.processor_id,
                    runtime = runtime.name(),
                    rows_in = admitted_rows,
                    rows_out = tracing::field::Empty
                )
            });
            // Opaque to the host: whatever `run_batch` returned as its state on
            // this runner's previous batch, handed straight back.
            let run = runtime.run_batch(&mut partition_data, progress.state.as_deref());
            #[cfg(feature = "tracing")]
            let run = tracing::Instrument::instrument(run, run_span.clone());
            let outcome = tokio::select! {
                biased;
                result = run => RunOutcome::Ran(result),
                e = renewal_branch => RunOutcome::RenewalFailed(e),
            };

            #[cfg(feature = "tracing")]
            run_span.record("rows_out", partition_data.rows() as u64);

            // A span closes when its last handle drops, so `runtime.run` has to
            // go before the checkpoint and state writes or it would time those
            // too.
            #[cfg(feature = "tracing")]
            drop(run_span);

            let run_result: SaciResult<RuntimeOutput> = match outcome {
                RunOutcome::Ran(r) => r,
                RunOutcome::RenewalFailed(e) => {
                    self.workflow_metrics.pass_error();
                    self.release_after_renewal(&claim, &e, progress).await;
                    if !self.back_off(progress, &shutdown).await {
                        return Ok(processed);
                    }
                    continue;
                }
            };

            let (next_state, mut run_error) = match run_result {
                Ok(out) => (out.state, None),
                Err(e) => (None, Some(e)),
            };
            // A failed persist releases the claim once, below, instead of
            // acking it.
            let mut persist_failed = false;
            // Whether that failure came from what the runner carries from
            // batch to batch (the processor state or the window accumulator),
            // not from this batch's own stage checkpoint.
            let mut chain_failed = false;

            // Everything the store can refuse for its size is encoded and
            // checked before the first write, so a refused attempt leaves no
            // checkpoint behind to pile up across retries. The stage
            // checkpoint goes first: its size depends on this batch's own rows,
            // which retrying cannot change.
            let mut stage_ipc = None;
            if run_error.is_none() && self.config.checkpoint_strategy.should_checkpoint(0) {
                match self.encode_checkpoint(&partition_data) {
                    Ok(ipc) => stage_ipc = Some(ipc),
                    Err(e) => {
                        #[cfg(feature = "tracing")]
                        tracing::error!(
                            parent: &batch_span,
                            workflow = %self.config.workflow_id,
                            claim_id = %claim.claim_id,
                            error = %e,
                            "checkpoint save failed; releasing claim for retry"
                        );
                        persist_failed = true;
                        run_error = Some(e);
                    }
                }
            }
            if run_error.is_none()
                && let Some(blob) = next_state.as_deref()
                && let Err(e) =
                    crate::distributed::processor_state_store::check_state_size(&self.store, blob)
            {
                #[cfg(feature = "tracing")]
                tracing::error!(
                    parent: &batch_span,
                    workflow = %self.config.workflow_id,
                    claim_id = %claim.claim_id,
                    error = %e,
                    "processor state save failed; releasing claim for retry"
                );
                persist_failed = true;
                chain_failed = true;
                run_error = Some(e);
            }
            #[cfg(all(feature = "windows", feature = "distributed"))]
            let mut accumulator_ipc = None;
            #[cfg(all(feature = "windows", feature = "distributed"))]
            if run_error.is_none() && windowed {
                match crate::distributed::accumulator_store::encode_accumulator_state(
                    &self.store,
                    &partition_data,
                ) {
                    Ok(ipc) => accumulator_ipc = ipc,
                    Err(e) => {
                        #[cfg(feature = "tracing")]
                        tracing::error!(
                            parent: &batch_span,
                            workflow = %self.config.workflow_id,
                            claim_id = %claim.claim_id,
                            error = %e,
                            "accumulator save failed; releasing claim for retry"
                        );
                        persist_failed = true;
                        chain_failed = true;
                        run_error = Some(e);
                    }
                }
            }

            if run_error.is_none()
                && let Some(ipc) = stage_ipc
            {
                let schema_id = partition_data.schemas().fingerprint();
                // The first attempt writes what was checked above; a retry
                // after an election encodes the dataset again.
                let mut prepared = Some(ipc);
                if let Err(e) = retry_leaderless(&lease, &shutdown, || {
                    let ipc = prepared
                        .take()
                        .map_or_else(|| self.encode_checkpoint(&partition_data), Ok);
                    async move {
                        self.store
                            .save_checkpoint(claim.claim_id, 0, ipc?, schema_id)
                            .await
                    }
                })
                .await
                {
                    #[cfg(feature = "tracing")]
                    tracing::error!(
                        parent: &batch_span,
                        workflow = %self.config.workflow_id,
                        claim_id = %claim.claim_id,
                        error = %e,
                        "checkpoint save failed; releasing claim for retry"
                    );
                    persist_failed = true;
                    run_error = Some(e);
                }
            }

            // The processor state is saved before the window accumulator, and
            // the accumulator is the last write before the ack: a release after
            // the accumulator save would hand the same batch to the chain
            // again. Neither in-memory chain moves until both writes landed.
            if run_error.is_none()
                && let Some(blob) = next_state.as_deref()
            {
                let fingerprint = partition_data.schemas().fingerprint();
                if let Err(e) = retry_leaderless(&lease, &shutdown, || {
                    crate::distributed::processor_state_store::save_processor_state(
                        &self.store,
                        claim.claim_id,
                        blob,
                        fingerprint,
                    )
                })
                .await
                {
                    #[cfg(feature = "tracing")]
                    tracing::error!(
                        parent: &batch_span,
                        workflow = %self.config.workflow_id,
                        claim_id = %claim.claim_id,
                        error = %e,
                        "processor state save failed; releasing claim for retry"
                    );
                    persist_failed = true;
                    chain_failed = true;
                    run_error = Some(e);
                }
            }

            #[cfg(all(feature = "windows", feature = "distributed"))]
            if run_error.is_none() && windowed {
                use crate::distributed::accumulator_store::encode_accumulator_state;
                // One store write replaces the chain's previous checkpoint and
                // the shard this claim loaded, so neither outlives the save.
                let supersedes = progress.accumulator.as_ref().map(|(id, _)| *id);
                let mut prepared = accumulator_ipc;
                if let Err(e) = retry_leaderless(&lease, &shutdown, || {
                    let ipc = prepared.take().map_or_else(
                        || encode_accumulator_state(&self.store, &partition_data),
                        |ipc| Ok(Some(ipc)),
                    );
                    async move {
                        match ipc? {
                            Some(ipc) => {
                                self.store
                                    .save_accumulator_checkpoint(
                                        claim.claim_id,
                                        ipc,
                                        crate::windows::CURRENT_ACCUMULATOR_VERSION,
                                        supersedes,
                                        consumed_shard,
                                    )
                                    .await
                            }
                            None => Ok(()),
                        }
                    }
                })
                .await
                {
                    #[cfg(feature = "tracing")]
                    tracing::error!(
                        parent: &batch_span,
                        workflow = %self.config.workflow_id,
                        claim_id = %claim.claim_id,
                        error = %e,
                        "accumulator save failed; releasing claim for retry"
                    );
                    persist_failed = true;
                    chain_failed = true;
                    run_error = Some(e);
                }
            }

            // Both chains advance only once everything is durable.
            if run_error.is_none() {
                #[cfg(all(feature = "windows", feature = "distributed"))]
                if windowed {
                    use crate::component::Component as _;
                    progress.accumulator = partition_data
                        .batch_named(crate::windows::WindowAccumulator::name())
                        .ok()
                        .cloned()
                        .map(|batch| (claim.claim_id, batch));
                }
                if let Some(blob) = next_state {
                    progress.state = (!blob.is_empty()).then_some(blob);
                }
            }

            match (run_error, persist_failed) {
                (Some(e), true) => {
                    #[cfg(feature = "tracing")]
                    tracing::warn!(
                        parent: &batch_span,
                        workflow = %self.config.workflow_id,
                        claim_id = %claim.claim_id,
                        error = %e,
                        "skipping ack: releasing the claim after a post-run persist failure"
                    );
                    self.workflow_metrics.pass_error();
                    if chain_failed && matches!(e, SaciError::Configuration(_)) {
                        // The processor state or the window accumulator is over
                        // the store's cap. Retrying cannot poison the batch, and
                        // the operator hears about it once per batch. A stage
                        // checkpoint over the cap is counted below instead: its
                        // size is this batch's own.
                        Self::release_with_log(&self.store, &claim).await;
                        if progress.cap_reported != Some(claim.batch_id) {
                            progress.cap_reported = Some(claim.batch_id);
                            #[cfg(feature = "tracing")]
                            tracing::error!(
                                target: crate::distributed::CLUSTER_LOG_TARGET,
                                workflow = %self.config.workflow_id,
                                batch_id = claim.batch_id,
                                error = %e,
                                "runner state exceeds the checkpoint cap; the batch is retried, not poisoned"
                            );
                            #[cfg(not(feature = "tracing"))]
                            eprintln!(
                                "batch {}: runner state exceeds the checkpoint cap; the batch is retried, not poisoned: {e}",
                                claim.batch_id
                            );
                        }
                    } else if is_stale_accumulator_refusal(&e) {
                        // A rebalance re-sharded what this claim loaded: the
                        // retry starts from the shard instead of the chain.
                        #[cfg(all(feature = "windows", feature = "distributed"))]
                        {
                            progress.accumulator = None;
                            // The head may have come from a lagging replica.
                            progress.chain_resumed = false;
                        }
                        Self::release_with_log(&self.store, &claim).await;
                    } else if matches!(e, SaciError::Distributed(_)) {
                        // Still no leader when the lease ran out: the batch
                        // did nothing wrong, so the release is not counted.
                        Self::release_with_log(&self.store, &claim).await;
                    } else {
                        self.release_and_count(&claim, progress).await;
                    }
                    if !self.back_off(progress, &shutdown).await {
                        return Ok(processed);
                    }
                    continue;
                }
                (Some(e), false) => {
                    self.release_and_count(&claim, progress).await;
                    self.workflow_metrics.pass_error();
                    return Err(e);
                }
                (None, _) => {
                    // The state machine accepts an ack until the expired-lease
                    // sweep reclaims the claim, and a late ack it refuses is
                    // harmless, so an ack outlasts an election past the lease.
                    lease.deadline.fetch_max(
                        now_millis() + ACK_RETRY_WINDOW.as_millis() as u64,
                        std::sync::atomic::Ordering::SeqCst,
                    );
                    if let Err(e) = retry_leaderless(&lease, &shutdown, || {
                        self.store.ack_claim(claim.claim_id, claim.instance_id)
                    })
                    .await
                    {
                        Self::release_with_log(&self.store, &claim).await;
                        return Err(e);
                    }
                    progress.releases.remove(&claim.batch_id);
                    progress.release_backoff = None;
                    processed += 1;
                    self.workflow_metrics.pass();
                }
            }
        }

        Ok(processed)
    }

    /// Release `claim` after its lease renewal failed with `error`. A renewal
    /// still leaderless when the lease ran out (`SaciError::Distributed`) is
    /// not the batch's fault, so, as for a save, the release is not counted
    /// toward poisoning; any other failure is.
    async fn release_after_renewal(
        &self,
        claim: &BatchClaim,
        error: &SaciError,
        progress: &mut RunProgress,
    ) {
        if matches!(error, SaciError::Distributed(_)) {
            Self::release_with_log(&self.store, claim).await;
        } else {
            self.release_and_count(claim, progress).await;
        }
    }

    /// Release `claim` and count the release against its batch; poison the
    /// batch once the count reaches `max_claim_releases`.
    async fn release_and_count(&self, claim: &BatchClaim, progress: &mut RunProgress) {
        Self::release_with_log(&self.store, claim).await;
        if progress.releases.len() >= MAX_TRACKED_RELEASES
            && !progress.releases.contains_key(&claim.batch_id)
            && let Some(evict) = progress
                .releases
                .iter()
                .min_by_key(|&(&batch_id, &count)| (count, batch_id))
                .map(|(&batch_id, _)| batch_id)
        {
            progress.releases.remove(&evict);
        }
        let count = progress.releases.entry(claim.batch_id).or_insert(0);
        *count += 1;
        let released = *count;
        if released >= self.config.max_claim_releases.max(1) {
            match self.store.poison_batch(claim.batch_id).await {
                Ok(()) => {
                    progress.releases.remove(&claim.batch_id);
                    self.workflow_metrics.batch_poisoned();
                    #[cfg(feature = "tracing")]
                    tracing::error!(
                        target: crate::distributed::CLUSTER_LOG_TARGET,
                        workflow = %self.config.workflow_id,
                        batch_id = claim.batch_id,
                        releases = released,
                        "batch poisoned after consecutive releases"
                    );
                    #[cfg(not(feature = "tracing"))]
                    eprintln!(
                        "batch {} poisoned after {released} consecutive releases",
                        claim.batch_id
                    );
                }
                Err(e) => {
                    #[cfg(feature = "tracing")]
                    tracing::error!(
                        target: crate::distributed::CLUSTER_LOG_TARGET,
                        workflow = %self.config.workflow_id,
                        batch_id = claim.batch_id,
                        releases = released,
                        error = %e,
                        "poison_batch failed; the batch stays claimable"
                    );
                    #[cfg(not(feature = "tracing"))]
                    eprintln!("poison_batch failed for batch {}: {e}", claim.batch_id);
                }
            }
        }
    }

    /// Pause before the next claim, doubling the pause on each call up to
    /// `RELEASE_BACKOFF_CAP`. Returns `false` when `shutdown` fired during the
    /// pause.
    async fn back_off(&self, progress: &mut RunProgress, shutdown: &CancellationToken) -> bool {
        let pause = progress.release_backoff.unwrap_or(RELEASE_BACKOFF_START);
        progress.release_backoff = Some((pause * 2).min(RELEASE_BACKOFF_CAP));
        tokio::select! {
            () = tokio::time::sleep(pause) => true,
            () = shutdown.cancelled() => false,
        }
    }

    async fn release_with_log(store: &S, claim: &BatchClaim) {
        if let Err(e) = store.release_claim(claim.claim_id, claim.instance_id).await {
            #[cfg(feature = "tracing")]
            tracing::error!(
                claim_id = %claim.claim_id,
                error = %e,
                "release_claim failed; claim may be orphaned until lease expiry"
            );
            // Log even without the tracing feature so the error isn't silently swallowed.
            #[cfg(not(feature = "tracing"))]
            eprintln!("release_claim failed for {}: {e}", claim.claim_id);
        }
    }

    /// The accumulator chain head a previous runner with this instance id
    /// saved, with its rows, or `Ok(None)` when there is none. A head without
    /// rows still comes back, so the next save supersedes it.
    #[cfg(all(feature = "windows", feature = "distributed"))]
    async fn resume_chain(&self) -> SaciResult<Option<(Uuid, arrow_array::RecordBatch)>> {
        let Some(head) = self
            .store
            .accumulator_chain_head(self.config.instance_id)
            .await?
        else {
            return Ok(None);
        };
        let batch =
            crate::distributed::accumulator_store::load_accumulator_state(&self.store, head)
                .await?
                .unwrap_or_else(|| {
                    arrow_array::RecordBatch::new_empty(std::sync::Arc::new(
                        arrow_schema::Schema::empty(),
                    ))
                });
        Ok(Some((head, batch)))
    }

    /// Load `ordinal`'s rebalanced accumulator shard, naming it as the shard
    /// the next save consumes. A consulted ordinal with no shard is named
    /// with `created_at: None`, so a save that missed a rebalance the local
    /// replica had not applied yet is refused.
    #[cfg(all(feature = "windows", feature = "distributed"))]
    async fn load_partition_shard(
        &self,
        ordinal: Option<u32>,
    ) -> SaciResult<(
        Option<arrow_array::RecordBatch>,
        Option<crate::distributed::checkpoint::ConsumedShard>,
    )> {
        let Some(ordinal) = ordinal else {
            return Ok((None, None));
        };
        let shard =
            crate::distributed::accumulator_store::load_accumulator_shard(&self.store, ordinal)
                .await?;
        let (batch, created_at) = match shard {
            Some((batch, created_at)) => (batch, Some(created_at)),
            None => (None, None),
        };
        Ok((
            batch,
            Some(crate::distributed::checkpoint::ConsumedShard {
                ordinal,
                created_at,
            }),
        ))
    }

    /// Serialize `data` as Arrow IPC for a stage checkpoint.
    ///
    /// The serialized dataset must fit strictly below
    /// [`CheckpointStore::max_checkpoint_bytes`]; anything larger is
    /// a [`SaciError::configuration`] error, never a truncated or empty checkpoint.
    fn encode_checkpoint(&self, data: &Dataset) -> SaciResult<Vec<u8>> {
        let mut buf = Vec::new();
        data.write_ipc(&mut buf)?;

        let cap = self.store.max_checkpoint_bytes();
        if buf.len() >= cap {
            return Err(SaciError::configuration(format!(
                "checkpoint dataset size {} bytes reaches the {cap} byte checkpoint cap — \
                 reduce pipeline state or shorten batches",
                buf.len(),
            )));
        }
        Ok(buf)
    }

    fn now_millis() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }
}

/// Whether `e` is the store refusing an accumulator save because a partition
/// rebalance re-sharded the state the claim loaded. Retrying from the shard
/// clears it, so the release does not count toward poisoning.
fn is_stale_accumulator_refusal(e: &SaciError) -> bool {
    e.to_string().contains("accumulator checkpoint refused")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dataset::Dataset;
    // Only the windowed chain-carry test below reads the accumulator
    // sentinel, so without `windows` the import has no user either.
    #[cfg(feature = "windows")]
    use crate::distributed::checkpoint::ACCUMULATOR_STAGE_SENTINEL;
    use crate::distributed::checkpoint::{
        Checkpoint, CheckpointStore, PROCESSOR_STATE_STAGE_SENTINEL,
    };
    use crate::distributed::partition::{BatchClaim, PartitionSource};
    use crate::system::{SystemMeta, system_fn};
    use async_trait::async_trait;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

    /// Lease TTL [`MemoryStore`] grants, long enough that no test lease expires
    /// on its own.
    const TEST_LEASE_TTL_MILLIS: u64 = 30_000;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum RangeStatus {
        Pending,
        Claimed,
        Completed,
    }

    /// One registered master batch and the state of its single row range.
    struct BatchState {
        batch_id: u64,
        component: String,
        schema_id: u32,
        total_rows: u32,
        status: RangeStatus,
        claim_id: Uuid,
        instance_id: Uuid,
        lease_expires_at: u64,
    }

    #[derive(Default)]
    struct Inner {
        /// Registration order is claim order.
        batches: Vec<BatchState>,
        checkpoints: HashMap<(Uuid, u32), Checkpoint>,
    }

    /// In-memory shared store: real claim bookkeeping, no I/O.
    ///
    /// The runner builds every dataset from its own `world_factory`, so the
    /// fixture keeps no master-batch payload, only the claim lifecycle and the
    /// checkpoints the runner writes.
    ///
    /// Cloning shares one set of batches, so two runners (or a runner plus the
    /// assertions) can hold the same store.
    #[derive(Clone, Default)]
    struct MemoryStore {
        inner: Arc<Mutex<Inner>>,
    }

    impl MemoryStore {
        fn new() -> Self {
            Self::default()
        }

        /// Register a batch whose whole row range becomes claimable.
        fn register(&self, batch_id: u64, total_rows: u32) {
            self.lock().batches.push(BatchState {
                batch_id,
                component: "test".to_string(),
                schema_id: 1,
                total_rows,
                status: RangeStatus::Pending,
                claim_id: Uuid::nil(),
                instance_id: Uuid::nil(),
                lease_expires_at: 0,
            });
        }

        /// Every checkpoint stored at `stage_idx`, in unspecified order.
        fn checkpoints_at(&self, stage_idx: u32) -> Vec<Checkpoint> {
            self.lock()
                .checkpoints
                .iter()
                .filter(|((_, s), _)| *s == stage_idx)
                .map(|(_, c)| c.clone())
                .collect()
        }

        fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
            self.inner.lock().unwrap_or_else(|e| e.into_inner())
        }

        fn resolve(
            inner: &mut Inner,
            claim_id: Uuid,
            instance_id: Uuid,
        ) -> SaciResult<&mut BatchState> {
            let batch = inner
                .batches
                .iter_mut()
                .find(|b| b.claim_id == claim_id)
                .ok_or_else(|| SaciError::generic(format!("unknown claim {claim_id}")))?;
            if batch.instance_id != instance_id {
                return Err(SaciError::generic(format!(
                    "claim {claim_id} is held by another instance"
                )));
            }
            if batch.status != RangeStatus::Claimed {
                return Err(SaciError::generic(format!(
                    "claim {claim_id} is not in Claimed state"
                )));
            }
            Ok(batch)
        }
    }

    #[async_trait]
    impl PartitionSource for MemoryStore {
        async fn claim_next_batch(&self, instance_id: Uuid) -> SaciResult<Option<BatchClaim>> {
            let now = now_millis();
            let mut inner = self.lock();
            let Some(batch) = inner.batches.iter_mut().find(|b| match b.status {
                RangeStatus::Pending => true,
                RangeStatus::Claimed => b.lease_expires_at < now,
                RangeStatus::Completed => false,
            }) else {
                return Ok(None);
            };
            let claim_id = Uuid::now_v7();
            batch.status = RangeStatus::Claimed;
            batch.claim_id = claim_id;
            batch.instance_id = instance_id;
            batch.lease_expires_at = now + TEST_LEASE_TTL_MILLIS;
            Ok(Some(BatchClaim {
                batch_id: batch.batch_id,
                component: batch.component.clone(),
                row_range: 0..batch.total_rows,
                schema_id: batch.schema_id,
                claim_id,
                instance_id,
                lease_expires_at: batch.lease_expires_at,
                lease_ttl_millis: TEST_LEASE_TTL_MILLIS,
                claimed_at: Instant::now(),
            }))
        }

        async fn renew_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<u64> {
            let expires_at = now_millis() + TEST_LEASE_TTL_MILLIS;
            let mut inner = self.lock();
            MemoryStore::resolve(&mut inner, claim_id, instance_id)?.lease_expires_at = expires_at;
            Ok(expires_at)
        }

        async fn ack_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
            let mut inner = self.lock();
            let batch = MemoryStore::resolve(&mut inner, claim_id, instance_id)?;
            batch.status = RangeStatus::Completed;
            batch.lease_expires_at = 0;
            Ok(())
        }

        async fn release_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
            let mut inner = self.lock();
            let batch = MemoryStore::resolve(&mut inner, claim_id, instance_id)?;
            batch.status = RangeStatus::Pending;
            batch.claim_id = Uuid::nil();
            batch.instance_id = Uuid::nil();
            batch.lease_expires_at = 0;
            Ok(())
        }
    }

    #[async_trait]
    impl CheckpointStore for MemoryStore {
        async fn save_checkpoint(
            &self,
            claim_id: Uuid,
            stage_idx: u32,
            ipc_bytes: Vec<u8>,
            schema_id: u32,
        ) -> SaciResult<()> {
            let mut inner = self.lock();
            let batch_id = inner
                .batches
                .iter()
                .find(|b| b.claim_id == claim_id)
                .map(|b| b.batch_id)
                .ok_or_else(|| SaciError::generic(format!("unknown claim {claim_id}")))?;
            inner.checkpoints.insert(
                (claim_id, stage_idx),
                Checkpoint {
                    batch_id,
                    stage_idx,
                    payload: ipc_bytes,
                    schema_id,
                    created_at: now_millis(),
                },
            );
            Ok(())
        }

        async fn load_checkpoint(
            &self,
            claim_id: Uuid,
            stage_idx: u32,
        ) -> SaciResult<Option<Checkpoint>> {
            Ok(self.lock().checkpoints.get(&(claim_id, stage_idx)).cloned())
        }
    }

    fn now_millis() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    fn empty_data() -> Dataset {
        Dataset::new()
    }

    /// Release counts for batches that never come back stay bounded: the
    /// least-released batch makes room for a new one.
    #[tokio::test]
    async fn release_counts_are_bounded() {
        let runner = DistributedRunner::new(
            MemoryStore::new(),
            Box::new(Pipeline::new("test")),
            RunnerConfig::default(),
        );
        let mut progress = RunProgress::default();
        for batch_id in 0..1100u64 {
            let claim = BatchClaim {
                batch_id,
                component: "test".to_string(),
                row_range: 0..1,
                schema_id: 1,
                claim_id: Uuid::now_v7(),
                instance_id: Uuid::now_v7(),
                lease_expires_at: 0,
                lease_ttl_millis: TEST_LEASE_TTL_MILLIS,
                claimed_at: Instant::now(),
            };
            runner.release_and_count(&claim, &mut progress).await;
        }
        assert!(progress.releases.len() <= MAX_TRACKED_RELEASES);
        assert!(
            progress.releases.contains_key(&1099),
            "the newest batch is tracked"
        );
    }

    #[tokio::test]
    async fn test_runner_happy_path_no_batches() {
        let store = MemoryStore::new();
        let pipeline = Pipeline::new("test");
        let config = RunnerConfig {
            max_batches: Some(5),
            checkpoint_strategy: CheckpointStrategy::None,
            ..Default::default()
        };
        let runner = DistributedRunner::new(store, Box::new(pipeline), config);
        let processed = runner.run(empty_data).await.unwrap();
        assert_eq!(processed, 0);
    }

    /// Forwards to a `MemoryStore` and counts `reclaim_expired` calls.
    struct SweepCountingStore {
        inner: MemoryStore,
        sweeps: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl PartitionSource for SweepCountingStore {
        async fn claim_next_batch(&self, instance_id: Uuid) -> SaciResult<Option<BatchClaim>> {
            self.inner.claim_next_batch(instance_id).await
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
        async fn reclaim_expired(&self, now_millis: u64) -> SaciResult<u32> {
            self.sweeps.fetch_add(1, AtomicOrdering::SeqCst);
            self.inner.reclaim_expired(now_millis).await
        }
    }

    #[async_trait]
    impl CheckpointStore for SweepCountingStore {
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

    /// A caller re-entering `run` on an idle store still reaches the sweep:
    /// the deadline is kept across calls, not reset by each one.
    #[tokio::test(start_paused = true)]
    async fn sweep_fires_across_idle_reentries() {
        let sweeps = Arc::new(AtomicUsize::new(0));
        let store = SweepCountingStore {
            inner: MemoryStore::new(),
            sweeps: Arc::clone(&sweeps),
        };
        let config = RunnerConfig {
            checkpoint_strategy: CheckpointStrategy::None,
            ..Default::default()
        };
        let runner = DistributedRunner::new(store, Box::new(Pipeline::new("test")), config);
        assert_eq!(runner.run(empty_data).await.unwrap(), 0);
        assert_eq!(sweeps.load(AtomicOrdering::SeqCst), 0);
        tokio::time::advance(Duration::from_secs(31)).await;
        runner.run(empty_data).await.unwrap();
        assert_eq!(sweeps.load(AtomicOrdering::SeqCst), 1);
        runner.run(empty_data).await.unwrap();
        assert_eq!(sweeps.load(AtomicOrdering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_runner_processes_one_batch() {
        use std::sync::atomic::AtomicU32;

        let store = MemoryStore::new();
        store.register(0, 10);

        let counter = Arc::new(AtomicU32::new(0));
        let counter_clone = Arc::clone(&counter);

        let mut pipeline = Pipeline::new("test");
        pipeline = pipeline.system(system_fn(SystemMeta::new("increment"), move |_data| {
            counter_clone.fetch_add(1, AtomicOrdering::Relaxed);
            Ok(())
        }));

        let config = RunnerConfig {
            max_batches: Some(1),
            checkpoint_strategy: CheckpointStrategy::None,
            ..Default::default()
        };
        let runner = DistributedRunner::new(store, Box::new(pipeline), config);
        let processed = runner.run(empty_data).await.unwrap();
        assert_eq!(processed, 1);
        assert_eq!(counter.load(AtomicOrdering::Relaxed), 1);
    }

    /// A partition source that fails lease renewal to simulate expiry.
    struct ExpirableSource {
        inner: MemoryStore,
        fail_renewal: bool,
    }

    #[async_trait]
    impl PartitionSource for ExpirableSource {
        async fn claim_next_batch(&self, id: Uuid) -> SaciResult<Option<BatchClaim>> {
            self.inner.claim_next_batch(id).await
        }
        async fn renew_claim(&self, _claim_id: Uuid, _instance_id: Uuid) -> SaciResult<u64> {
            if self.fail_renewal {
                Err(SaciError::generic("simulated lease expiry"))
            } else {
                Ok(u64::MAX)
            }
        }
        async fn ack_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
            self.inner.ack_claim(claim_id, instance_id).await
        }
        async fn release_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
            self.inner.release_claim(claim_id, instance_id).await
        }
        fn should_renew(&self, _claim: &BatchClaim) -> bool {
            self.fail_renewal
        }
    }

    // The runner requires a store implementing both traits.
    #[async_trait]
    impl CheckpointStore for ExpirableSource {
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

    #[tokio::test]
    async fn test_runner_lease_expiry_causes_clean_exit() {
        let inner = MemoryStore::new();
        inner.register(0, 10);

        let source = ExpirableSource {
            inner,
            fail_renewal: true,
        };

        let mut pipeline = Pipeline::new("test");
        pipeline = pipeline.system(system_fn(SystemMeta::new("noop"), |_data| Ok(())));

        let config = RunnerConfig {
            max_batches: Some(1),
            checkpoint_strategy: CheckpointStrategy::None,
            ..Default::default()
        };
        let runner = DistributedRunner::new(source, Box::new(pipeline), config);
        let result = runner.run(empty_data).await;

        assert!(
            result.is_err(),
            "expected lease expiry error, got {result:?}"
        );
    }

    /// A partition source whose renewals always find no leader, on a short
    /// lease, and which counts `poison_batch` calls.
    struct LeaderlessRenewalSource {
        inner: MemoryStore,
        poisoned: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl PartitionSource for LeaderlessRenewalSource {
        async fn claim_next_batch(&self, id: Uuid) -> SaciResult<Option<BatchClaim>> {
            Ok(self
                .inner
                .claim_next_batch(id)
                .await?
                .map(|claim| BatchClaim {
                    lease_expires_at: now_millis() + 300,
                    lease_ttl_millis: 300,
                    ..claim
                }))
        }
        async fn renew_claim(&self, _claim_id: Uuid, _instance_id: Uuid) -> SaciResult<u64> {
            Err(SaciError::distributed("no leader"))
        }
        async fn ack_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
            self.inner.ack_claim(claim_id, instance_id).await
        }
        async fn release_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
            self.inner.release_claim(claim_id, instance_id).await
        }
        async fn poison_batch(&self, _batch_id: u64) -> SaciResult<()> {
            self.poisoned.fetch_add(1, AtomicOrdering::SeqCst);
            Ok(())
        }
        fn should_renew(&self, _claim: &BatchClaim) -> bool {
            true
        }
    }

    #[async_trait]
    impl CheckpointStore for LeaderlessRenewalSource {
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

    /// A renewal still leaderless when the lease runs out releases the claim
    /// without counting it toward poisoning, as a leaderless save does.
    #[tokio::test]
    async fn a_leaderless_renewal_is_not_counted_toward_poisoning() {
        let inner = MemoryStore::new();
        inner.register(0, 10);
        let poisoned = Arc::new(AtomicUsize::new(0));
        let source = LeaderlessRenewalSource {
            inner,
            poisoned: Arc::clone(&poisoned),
        };
        let pipeline =
            Pipeline::new("test").system(system_fn(SystemMeta::new("noop"), |_data| Ok(())));
        let config = RunnerConfig {
            max_batches: Some(1),
            max_claim_releases: 1,
            checkpoint_strategy: CheckpointStrategy::None,
            ..Default::default()
        };
        let runner = DistributedRunner::new(source, Box::new(pipeline), config);
        let result = runner.run(empty_data).await;
        assert!(result.is_err(), "{result:?}");
        assert_eq!(poisoned.load(AtomicOrdering::SeqCst), 0);
    }

    /// Partition source that counts `release_claim` and `ack_claim` calls and delegates
    /// the rest to a real inner store.
    ///
    /// Only the first claim is issued: `release_claim` returns the batch to `Pending`, so
    /// the runner loop would otherwise re-find it on every iteration and cycle forever.
    struct CountingSource {
        inner: MemoryStore,
        release_count: Arc<AtomicUsize>,
        ack_count: Arc<AtomicUsize>,
        claims_issued: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl PartitionSource for CountingSource {
        async fn claim_next_batch(&self, id: Uuid) -> SaciResult<Option<BatchClaim>> {
            if self.claims_issued.load(AtomicOrdering::SeqCst) >= 1 {
                return Ok(None);
            }
            let result = self.inner.claim_next_batch(id).await?;
            if result.is_some() {
                self.claims_issued.fetch_add(1, AtomicOrdering::SeqCst);
            }
            Ok(result)
        }
        async fn renew_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<u64> {
            self.inner.renew_claim(claim_id, instance_id).await
        }
        async fn ack_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
            self.ack_count.fetch_add(1, AtomicOrdering::SeqCst);
            self.inner.ack_claim(claim_id, instance_id).await
        }
        async fn release_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
            self.release_count.fetch_add(1, AtomicOrdering::SeqCst);
            self.inner.release_claim(claim_id, instance_id).await
        }
        fn should_renew(&self, _claim: &BatchClaim) -> bool {
            false
        }
    }

    /// Checkpoint store that always fails `save_checkpoint`.
    #[async_trait]
    impl CheckpointStore for CountingSource {
        async fn save_checkpoint(
            &self,
            _claim_id: Uuid,
            _stage_idx: u32,
            _ipc_bytes: Vec<u8>,
            _schema_id: u32,
        ) -> SaciResult<()> {
            Err(SaciError::generic("simulated checkpoint failure"))
        }
        async fn load_checkpoint(
            &self,
            claim_id: Uuid,
            stage_idx: u32,
        ) -> SaciResult<Option<Checkpoint>> {
            self.inner.load_checkpoint(claim_id, stage_idx).await
        }
    }

    /// A failed `save_checkpoint` must release the claim for at-least-once retry, not ack.
    #[tokio::test]
    async fn test_checkpoint_failure_releases_not_acks() {
        let inner = MemoryStore::new();
        inner.register(0, 10);

        let release_count = Arc::new(AtomicUsize::new(0));
        let ack_count = Arc::new(AtomicUsize::new(0));
        let source = CountingSource {
            inner,
            release_count: Arc::clone(&release_count),
            ack_count: Arc::clone(&ack_count),
            claims_issued: Arc::new(AtomicUsize::new(0)),
        };

        let mut pipeline = Pipeline::new("test");
        pipeline = pipeline.system(system_fn(SystemMeta::new("noop"), |_data| Ok(())));

        let config = RunnerConfig {
            max_batches: Some(1),
            // EveryStage forces a checkpoint on the run, which fails immediately.
            checkpoint_strategy: CheckpointStrategy::EveryStage,
            ..Default::default()
        };
        let runner = DistributedRunner::new(source, Box::new(pipeline), config);

        let processed = runner
            .run(empty_data)
            .await
            .expect("runner should skip failed batch without surfacing error");
        assert_eq!(
            processed, 0,
            "batch whose checkpoint failed must not be counted as processed"
        );

        assert_eq!(
            release_count.load(AtomicOrdering::SeqCst),
            1,
            "expected exactly one release on checkpoint failure"
        );
        assert_eq!(
            ack_count.load(AtomicOrdering::SeqCst),
            0,
            "must NOT ack a claim whose checkpoint failed"
        );
    }

    /// Store whose `load_claimed_batch` fails or reports no payload, issuing
    /// one claim only so a released claim is not re-run forever.
    struct HydrationSource {
        inner: MemoryStore,
        fail: bool,
        release_count: Arc<AtomicUsize>,
        ack_count: Arc<AtomicUsize>,
        claims_issued: Arc<AtomicUsize>,
    }

    impl HydrationSource {
        fn new(fail: bool) -> Self {
            let inner = MemoryStore::new();
            inner.register(0, 10);
            Self {
                inner,
                fail,
                release_count: Arc::new(AtomicUsize::new(0)),
                ack_count: Arc::new(AtomicUsize::new(0)),
                claims_issued: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    #[async_trait]
    impl PartitionSource for HydrationSource {
        async fn claim_next_batch(&self, id: Uuid) -> SaciResult<Option<BatchClaim>> {
            if self.claims_issued.fetch_add(1, AtomicOrdering::SeqCst) >= 1 {
                return Ok(None);
            }
            self.inner.claim_next_batch(id).await
        }
        async fn renew_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<u64> {
            self.inner.renew_claim(claim_id, instance_id).await
        }
        async fn ack_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
            self.ack_count.fetch_add(1, AtomicOrdering::SeqCst);
            self.inner.ack_claim(claim_id, instance_id).await
        }
        async fn release_claim(&self, claim_id: Uuid, instance_id: Uuid) -> SaciResult<()> {
            self.release_count.fetch_add(1, AtomicOrdering::SeqCst);
            self.inner.release_claim(claim_id, instance_id).await
        }
        fn should_renew(&self, _claim: &BatchClaim) -> bool {
            false
        }
        async fn load_claimed_batch(
            &self,
            claim: &BatchClaim,
        ) -> SaciResult<Option<arrow_array::RecordBatch>> {
            if self.fail {
                Err(SaciError::store(format!(
                    "master batch {} not found on this replica",
                    claim.batch_id
                )))
            } else {
                Ok(None)
            }
        }
    }

    #[async_trait]
    impl CheckpointStore for HydrationSource {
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

    /// A payload the store holds but cannot produce must not be acked: the
    /// runner would otherwise run an empty dataset and mark the rows done.
    #[tokio::test]
    async fn hydration_error_releases_claim_and_does_not_ack() {
        let source = HydrationSource::new(true);
        let release_count = Arc::clone(&source.release_count);
        let ack_count = Arc::clone(&source.ack_count);
        let ran = Arc::new(AtomicUsize::new(0));
        let ran_in_system = Arc::clone(&ran);
        let pipeline =
            Pipeline::new("test").system(system_fn(SystemMeta::new("count"), move |_| {
                ran_in_system.fetch_add(1, AtomicOrdering::SeqCst);
                Ok(())
            }));
        let config = RunnerConfig {
            checkpoint_strategy: CheckpointStrategy::None,
            ..Default::default()
        };
        let runner = DistributedRunner::new(source, Box::new(pipeline), config);

        let processed = runner.run(empty_data).await.unwrap();

        assert_eq!(processed, 0);
        assert_eq!(release_count.load(AtomicOrdering::SeqCst), 1);
        assert_eq!(ack_count.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(
            ran.load(AtomicOrdering::SeqCst),
            0,
            "the runtime must not run"
        );
    }

    /// `Ok(None)` means the store keeps no payload: the world factory's
    /// dataset is what the runtime sees, and the claim is acked.
    #[tokio::test]
    async fn hydration_none_runs_world_factory_dataset() {
        use arrow_schema::{DataType, Field, Schema};

        let source = HydrationSource::new(false);
        let release_count = Arc::clone(&source.release_count);
        let ack_count = Arc::clone(&source.ack_count);
        let saw_marker = Arc::new(AtomicUsize::new(0));
        let saw_marker_in_system = Arc::clone(&saw_marker);
        let pipeline = Pipeline::new("test").system(system_fn(
            SystemMeta::new("observe"),
            move |data: &mut Dataset| {
                if data.schemas().contains("marker") {
                    saw_marker_in_system.fetch_add(1, AtomicOrdering::SeqCst);
                }
                Ok(())
            },
        ));
        let config = RunnerConfig {
            checkpoint_strategy: CheckpointStrategy::None,
            ..Default::default()
        };
        let runner = DistributedRunner::new(source, Box::new(pipeline), config);
        let world_factory = || {
            let mut data = Dataset::new();
            data.register_schema(
                "marker",
                Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])),
            )
            .unwrap();
            data
        };

        let processed = runner.run(world_factory).await.unwrap();

        assert_eq!(processed, 1);
        assert_eq!(ack_count.load(AtomicOrdering::SeqCst), 1);
        assert_eq!(release_count.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(saw_marker.load(AtomicOrdering::SeqCst), 1);
    }

    /// Run one batch with `config` and report whether the runtime saw a
    /// `KeyPartition` resource.
    #[cfg(feature = "windows")]
    async fn saw_key_partition(config: RunnerConfig) -> bool {
        let store = MemoryStore::new();
        store.register(0, 10);
        let seen = Arc::new(AtomicUsize::new(0));
        let seen_in_system = Arc::clone(&seen);
        let pipeline = Pipeline::new("test").system(system_fn(
            SystemMeta::new("observe"),
            move |data: &mut Dataset| {
                if data.get_resource::<KeyPartition>().is_some() {
                    seen_in_system.fetch_add(1, AtomicOrdering::SeqCst);
                }
                Ok(())
            },
        ));
        let config = RunnerConfig {
            max_batches: Some(1),
            checkpoint_strategy: CheckpointStrategy::None,
            ..config
        };
        let runner = DistributedRunner::new(store, Box::new(pipeline), config);
        assert_eq!(runner.run(empty_data).await.unwrap(), 1);
        seen.load(AtomicOrdering::SeqCst) == 1
    }

    /// A claim hands its rows to one runner, so a dynamic partition picks the
    /// shard without filtering rows inside `WindowedSystem`.
    #[cfg(feature = "windows")]
    #[tokio::test]
    async fn dynamic_partition_inserts_no_key_partition_resource() {
        let config = RunnerConfig {
            dynamic_partition: Some(Arc::new(|| Some(KeyPartition::new(1, 3)))),
            ..Default::default()
        };
        assert!(!saw_key_partition(config).await);
    }

    #[cfg(feature = "windows")]
    #[tokio::test]
    async fn partition_mask_inserts_key_partition_resource() {
        let config = RunnerConfig {
            partition_mask: Some(KeyPartition::new(0, 2)),
            ..Default::default()
        };
        assert!(saw_key_partition(config).await);
    }

    /// A node that is not a voter owns no partition: the runner returns
    /// without claiming, so no claim sits released or leased on its behalf.
    #[cfg(feature = "windows")]
    #[tokio::test]
    async fn dynamic_partition_none_claims_nothing() {
        let source = HydrationSource::new(false);
        let release_count = Arc::clone(&source.release_count);
        let ack_count = Arc::clone(&source.ack_count);
        let claims_issued = Arc::clone(&source.claims_issued);
        let config = RunnerConfig {
            checkpoint_strategy: CheckpointStrategy::None,
            dynamic_partition: Some(Arc::new(|| None)),
            ..Default::default()
        };
        let runner = DistributedRunner::new(source, Box::new(Pipeline::new("test")), config);

        assert_eq!(runner.run(empty_data).await.unwrap(), 0);
        assert_eq!(claims_issued.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(release_count.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(ack_count.load(AtomicOrdering::SeqCst), 0);
    }

    /// Two-run scenario: the first run creates accumulator rows, the second loads them.
    #[cfg(feature = "windows")]
    #[tokio::test]
    async fn test_accumulator_persists_across_two_runs() {
        use crate::component::Component as _;
        use crate::windows::WindowAccumulator;
        use std::sync::atomic::AtomicU32;

        let store = MemoryStore::new();
        // Seed two batches so two runs happen.
        for batch_id in 0u64..2 {
            store.register(batch_id, 10);
        }

        // A system that appends one accumulator row per run.
        let run_count = Arc::new(AtomicU32::new(0));
        let run_count_clone = Arc::clone(&run_count);

        let mut pipeline = Pipeline::new("test");
        pipeline = pipeline.system(system_fn(
            SystemMeta::new("append_accumulator"),
            move |data: &mut Dataset| {
                let run = run_count_clone.fetch_add(1, AtomicOrdering::Relaxed);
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
                    data.append::<WindowAccumulator>(&[row]).unwrap();
                }
                Ok(())
            },
        ));

        let world_factory = || {
            let mut d = Dataset::new();
            d.register::<WindowAccumulator>().unwrap();
            d
        };

        let config = RunnerConfig {
            max_batches: Some(2),
            checkpoint_strategy: CheckpointStrategy::None,
            ..Default::default()
        };
        let runner = DistributedRunner::new(store, Box::new(pipeline), config);
        let processed = runner.run(world_factory).await.unwrap();
        assert_eq!(processed, 2);
        assert_eq!(run_count.load(AtomicOrdering::Relaxed), 2);
    }

    /// Chain-carry proof: the second claim must load the accumulator rows the
    /// first claim wrote (load under the *prior* claim id, not the fresh one),
    /// and both claims must leave their own checkpoint in the store.
    #[cfg(feature = "windows")]
    #[tokio::test]
    async fn test_accumulator_values_carry_across_claims() {
        use crate::component::Component as _;
        use crate::windows::WindowAccumulator;
        use std::sync::atomic::AtomicU32;

        let store = MemoryStore::new();
        // Two batches → two claims, one per claim pass. Each claim pass is a
        // separate world, so only the chained accumulator can carry rows
        // from the first claim to the second.
        for batch_id in 0u64..2 {
            store.register(batch_id, 10);
        }

        // The system records how many accumulator rows the dataset held at
        // entry (the restored prior state) and appends one more, with a
        // distinct window_id per run.
        let run_count = Arc::new(AtomicU32::new(0));
        let entry_rows = Arc::new(Mutex::new(Vec::<u64>::new()));
        let run_count_clone = Arc::clone(&run_count);
        let entry_rows_clone = Arc::clone(&entry_rows);

        let mut pipeline = Pipeline::new("test");
        pipeline = pipeline.system(system_fn(
            SystemMeta::new("append_accumulator"),
            move |data: &mut Dataset| {
                entry_rows_clone.lock().unwrap().push(data.rows() as u64);
                let run = run_count_clone.fetch_add(1, AtomicOrdering::Relaxed);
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
                    data.append::<WindowAccumulator>(&[row]).unwrap();
                }
                Ok(())
            },
        ));

        let world_factory = || {
            let mut d = Dataset::new();
            d.register::<WindowAccumulator>().unwrap();
            d
        };

        let config = RunnerConfig {
            max_batches: Some(2),
            checkpoint_strategy: CheckpointStrategy::None,
            ..Default::default()
        };
        let runner = DistributedRunner::new(store.clone(), Box::new(pipeline), config);
        let processed = runner.run(world_factory).await.unwrap();
        assert_eq!(processed, 2);
        assert_eq!(run_count.load(AtomicOrdering::Relaxed), 2);
        assert_eq!(
            entry_rows.lock().unwrap().as_slice(),
            &[0, 1],
            "the second claim must start from the first claim's accumulator rows"
        );

        // Store-level: both claims left an accumulator checkpoint, the second
        // carrying the first's row plus its own (1 row and 2 rows).
        let mut checkpoint_row_counts: Vec<u64> = store
            .checkpoints_at(ACCUMULATOR_STAGE_SENTINEL)
            .into_iter()
            .filter_map(|c| {
                let dataset = Dataset::read_ipc(&mut c.payload.as_slice())
                    .expect("checkpoint payload is single-component IPC");
                dataset
                    .batch_named(WindowAccumulator::name())
                    .ok()
                    .map(|b| b.num_rows() as u64)
            })
            .collect();
        checkpoint_row_counts.sort_unstable();
        assert_eq!(
            checkpoint_row_counts,
            vec![1, 2],
            "claim 1 persists 1 row; claim 2 persists claim 1's row plus its own"
        );
    }

    /// A failed accumulator save must release the batch instead of acking it, so replay
    /// stays possible.
    #[cfg(feature = "windows")]
    #[tokio::test]
    async fn test_accumulator_save_failure_releases_not_acks() {
        use crate::windows::WindowAccumulator;

        let inner = MemoryStore::new();
        inner.register(0, 10);

        let release_count = Arc::new(AtomicUsize::new(0));
        let ack_count = Arc::new(AtomicUsize::new(0));
        let claims_issued = Arc::new(AtomicUsize::new(0));

        struct FailingAccumStore {
            inner: MemoryStore,
            release_count: Arc<AtomicUsize>,
            ack_count: Arc<AtomicUsize>,
            claims_issued: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl PartitionSource for FailingAccumStore {
            async fn claim_next_batch(&self, id: Uuid) -> SaciResult<Option<BatchClaim>> {
                if self.claims_issued.load(AtomicOrdering::SeqCst) >= 1 {
                    return Ok(None);
                }
                let result = self.inner.claim_next_batch(id).await?;
                if result.is_some() {
                    self.claims_issued.fetch_add(1, AtomicOrdering::SeqCst);
                }
                Ok(result)
            }
            async fn renew_claim(&self, id: Uuid, instance_id: Uuid) -> SaciResult<u64> {
                self.inner.renew_claim(id, instance_id).await
            }
            async fn ack_claim(&self, id: Uuid, instance_id: Uuid) -> SaciResult<()> {
                self.ack_count.fetch_add(1, AtomicOrdering::SeqCst);
                self.inner.ack_claim(id, instance_id).await
            }
            async fn release_claim(&self, id: Uuid, instance_id: Uuid) -> SaciResult<()> {
                self.release_count.fetch_add(1, AtomicOrdering::SeqCst);
                self.inner.release_claim(id, instance_id).await
            }
            fn should_renew(&self, _: &BatchClaim) -> bool {
                false
            }
        }

        #[async_trait]
        impl CheckpointStore for FailingAccumStore {
            async fn save_checkpoint(&self, _: Uuid, _: u32, _: Vec<u8>, _: u32) -> SaciResult<()> {
                Err(SaciError::generic("simulated accumulator save failure"))
            }
            async fn load_checkpoint(
                &self,
                claim_id: Uuid,
                stage_idx: u32,
            ) -> SaciResult<Option<Checkpoint>> {
                self.inner.load_checkpoint(claim_id, stage_idx).await
            }
        }

        let source = FailingAccumStore {
            inner,
            release_count: Arc::clone(&release_count),
            ack_count: Arc::clone(&ack_count),
            claims_issued: Arc::clone(&claims_issued),
        };

        let mut pipeline = Pipeline::new("test");
        pipeline = pipeline.system(system_fn(SystemMeta::new("noop"), |_data| Ok(())));

        let world_factory = || {
            let mut d = Dataset::new();
            d.register::<WindowAccumulator>().unwrap();
            d
        };

        let config = RunnerConfig {
            max_batches: Some(1),
            checkpoint_strategy: CheckpointStrategy::None,
            ..Default::default()
        };
        let runner = DistributedRunner::new(source, Box::new(pipeline), config);

        let processed = runner
            .run(world_factory)
            .await
            .expect("runner should skip failed accumulator save without surfacing error");

        assert_eq!(
            processed, 0,
            "batch with failed accumulator save must not be counted"
        );
        assert_eq!(
            release_count.load(AtomicOrdering::SeqCst),
            1,
            "expected exactly one release on accumulator save failure"
        );
        assert_eq!(
            ack_count.load(AtomicOrdering::SeqCst),
            0,
            "must NOT ack a claim whose accumulator save failed"
        );
    }

    /// The runtime's opaque state blob is parked under its own sentinel and
    /// reloaded on the next claim, independently of the accumulator.
    #[tokio::test]
    async fn test_processor_state_parked_under_its_own_sentinel() {
        let store = MemoryStore::new();
        store.register(0, 10);

        let mut pipeline = Pipeline::new("test");
        pipeline = pipeline.system(system_fn(SystemMeta::new("noop"), |_data| Ok(())));

        let config = RunnerConfig {
            max_batches: Some(1),
            checkpoint_strategy: CheckpointStrategy::EveryStage,
            ..Default::default()
        };
        let runner = DistributedRunner::new(store.clone(), Box::new(pipeline), config);
        assert_eq!(runner.run(empty_data).await.unwrap(), 1);

        // A native pipeline returns no state blob, so the sentinel stays empty
        // while the data stage checkpoint is written.
        assert!(
            store
                .checkpoints_at(PROCESSOR_STATE_STAGE_SENTINEL)
                .is_empty(),
            "a native pipeline carries no runtime state blob"
        );
        assert_eq!(
            store.checkpoints_at(0).len(),
            1,
            "EveryStage must leave exactly one data-stage checkpoint"
        );
    }

    #[tokio::test]
    async fn test_shutdown_between_batches_clean() {
        let store = MemoryStore::new();
        // Seed two batches.
        for batch_id in 0u64..2 {
            store.register(batch_id, 10);
        }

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
            .run_with_shutdown(empty_data, shutdown)
            .await
            .unwrap();
        assert_eq!(processed, 0, "cancelled runner must process 0 batches");
    }

    /// Every write of the captured subscriber, shared with the test.
    #[cfg(feature = "tracing")]
    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

    #[cfg(feature = "tracing")]
    impl std::io::Write for CapturedLogs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[cfg(feature = "tracing")]
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLogs {
        type Writer = CapturedLogs;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    /// A source that keeps no poison state reports the failed poisoning
    /// instead of claiming the batch was poisoned.
    #[cfg(feature = "tracing")]
    #[tokio::test]
    async fn default_poison_batch_reports_failure() {
        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let store = MemoryStore::new();
        store.register(0, 10);
        let pipeline = Pipeline::new("test").system(system_fn(SystemMeta::new("fail"), |_| {
            Err(SaciError::generic("processor failed"))
        }));
        let config = RunnerConfig {
            max_claim_releases: 1,
            checkpoint_strategy: CheckpointStrategy::None,
            ..Default::default()
        };
        let runner = DistributedRunner::new(store, Box::new(pipeline), config);
        assert!(runner.run(empty_data).await.is_err());

        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(text.contains("poison_batch failed"), "{text}");
        assert!(!text.contains("batch poisoned"), "{text}");
    }
}
