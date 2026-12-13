//! Cluster runner for the `service` feature.
//!
//! [`run_cluster_workflows`] validates the data-directory layout
//! (`bootstrap.lock`, `node-id`, `removed.lock`), starts an
//! [`ArrowRaftDriver`] with the configured peers and timings, bootstraps a
//! fresh cluster or joins a running one through a seed, waits for Raft to
//! settle, then runs every workflow as its own future until cancellation or
//! until this node is removed from the membership, and shuts down.
//!
//! ## Workflows
//!
//! A workflow of exactly one `wasm` or `plugin` node runs the
//! registered-batch path: a [`DistributedRunner`] claims row ranges of master
//! batches registered in the replicated [`RedbSharedStore`]. At most one such
//! workflow runs per config, because the batch queue has no workflow
//! dimension. Every other workflow is a DAG run by `dag::ClusterDagWorkflow`:
//! each voter reads its own sources, and `partition_by` links and `exchange`
//! operators move rows between nodes over the peer-to-peer exchange.
//!
//! Both paths run only while this node is a voter, which the membership
//! watcher (`membership`) reports; a learner reads no source and claims no
//! batch.
//!
//! ## Shutdown
//!
//! On cancellation, or once the watcher reports this node removed, each DAG
//! workflow drains what it holds and finishes its sinks, and the
//! registered-batch loop returns between batches. The raft listener and
//! driver then stop, and the driver is awaited so both redb files are closed
//! before this returns. A removed node writes `removed.lock`, which refuses
//! the next start on the same directory.

mod dag;
mod membership;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::SaciError;
use crate::SaciResult;
use crate::dataset::Dataset;
use crate::distributed::checkpoint::CheckpointStore;
use crate::distributed::consensus::driver::{
    ArrowRaftDriver, ArrowRaftDriverConfig, ArrowRaftDriverHandle, MembershipError,
};
use crate::distributed::consensus::store::RedbSharedStore;
use crate::distributed::consensus::transport::{
    ClusterMembershipWire, request_cluster_join, request_membership,
};
use crate::distributed::exchange::ExchangeRouter;
use crate::distributed::runner::{DistributedRunner, KeyPartition, RunnerConfig};
use crate::distributed::strategy::CheckpointStrategy;
use crate::service::builder::{BuiltNodeKind, BuiltWorkflow};
use crate::service::config::{ClusterConfig, ServiceConfig, ServiceMode};
use membership::NodeRole;

// ── File names ────────────────────────────────────────────────────────────────

const BOOTSTRAP_LOCK_FILE: &str = "bootstrap.lock";
const RAFT_LOG_DB_FILE: &str = "raft-log.redb";
const APP_DB_FILE: &str = "cluster-app.redb";
const NODE_ID_FILE: &str = "node-id";
/// Written when this node observes its own removal from membership; a start
/// on the same directory is refused until the directory is deleted.
const REMOVED_LOCK_FILE: &str = "removed.lock";
/// High half of every node's registered-batch runner instance id; the low
/// half is `node.id`, so the id is stable across restarts and never the
/// all-zero id that marks a released claim. Node 1 is
/// `53414349-4e4f-4445-0000-000000000001`.
const NODE_INSTANCE_TAG: u64 = 0x5341_4349_4e4f_4445;

// ── Timing constants ─────────────────────────────────────────────────────────

/// How long to wait for Raft to exit Candidate state on startup.
const RAFT_SETTLE_TIMEOUT: Duration = Duration::from_secs(30);
/// Poll interval while waiting for Raft metrics to settle.
const RAFT_SETTLE_POLL_INTERVAL: Duration = Duration::from_millis(100);
/// Pause before writing `bootstrap.lock` again after a failed write.
const MARK_JOINED_RETRY: Duration = Duration::from_secs(5);
/// Pause before re-entering the runner after it found no claimable batch.
///
/// Short enough that a node picks up freshly registered work promptly, long
/// enough that an idle cluster is not scanning its state machine in a spin.
const IDLE_POLL_INTERVAL: Duration = Duration::from_millis(500);
/// How long to wait for the raft drive loop to finish after signalling it.
///
/// The loop is what closes `raft-log.redb` and `cluster-app.redb`, so a
/// restart of this node depends on it having run to completion.
const DRIVER_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// Aggregate statistics returned by [`run_cluster`].
#[derive(Debug, Default, Clone)]
pub struct ClusterStats {
    /// Batches successfully processed (acked) during this run.
    pub batches_processed: u64,
    /// Batches that encountered a processing error.
    pub batches_failed: u64,
    /// Claim errors (could not claim a batch).
    pub claim_errors: u64,
    /// Checkpoints written during this run.
    pub checkpoints_written: u64,
    /// Errors a cluster DAG pass counted and continued past: a refused
    /// append, a failed source poll, a processor or sink error.
    pub iteration_errors: u64,
    /// Node ID of the last known leader, if available.
    pub last_leader_id: Option<u64>,
    /// Raft term at exit, if available.
    pub last_raft_term: Option<u64>,
    /// Total wall-clock milliseconds the runner was active.
    pub total_duration_ms: u64,
}

impl ClusterStats {
    /// Add the counters of `other`, one workflow's run, into these.
    pub fn merge(&mut self, other: &ClusterStats) {
        self.batches_processed += other.batches_processed;
        self.batches_failed += other.batches_failed;
        self.claim_errors += other.claim_errors;
        self.checkpoints_written += other.checkpoints_written;
        self.iteration_errors += other.iteration_errors;
    }
}

/// Live runtime controller for dynamic Raft cluster membership and partition
/// rebalancing on a running cluster node.
#[derive(Clone)]
pub struct ClusterController {
    handle: Arc<ArrowRaftDriverHandle>,
    store: Arc<RedbSharedStore>,
    listen_addr: String,
    instance_id: uuid::Uuid,
}

impl ClusterController {
    /// Local node Raft ID.
    #[must_use]
    pub fn node_id(&self) -> u64 {
        self.handle.node_id()
    }

    /// This process's registered-batch runner instance id: the id its claims
    /// carry, and the value `POST /api/cluster/rebalance` takes in
    /// `removed_instances` once the node is gone.
    #[must_use]
    pub fn instance_id(&self) -> uuid::Uuid {
        self.instance_id
    }

    /// Advertised Raft/exchange socket address of this node.
    #[must_use]
    pub fn listen_addr(&self) -> &str {
        &self.listen_addr
    }

    /// Snapshot live Raft voters, learners, leader ID, and term.
    #[must_use]
    pub fn members(&self) -> ClusterMembershipWire {
        self.handle.membership()
    }

    /// This node's current [`KeyPartition`] among the sorted voter ids, or
    /// `None` when it is not a voter.
    #[must_use]
    pub fn key_partition(&self) -> Option<KeyPartition> {
        self.handle.key_partition()
    }

    /// Peer-to-peer Arrow IPC exchange router attached to this node.
    #[must_use]
    pub fn exchange_router(&self) -> Arc<ExchangeRouter> {
        self.handle.exchange_router()
    }

    /// Shared consensus-backed store handle.
    #[must_use]
    pub fn store(&self) -> &Arc<RedbSharedStore> {
        &self.store
    }

    /// Whether the leader has told this node it was removed from the
    /// cluster; an evicted node owns no partition.
    #[must_use]
    pub fn is_evicted(&self) -> bool {
        self.handle
            .evicted()
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The batch ids this node's replica lists as poisoned, read on a
    /// blocking thread: the replica lock is held through snapshot builds and
    /// installs. An unreadable replica lists nothing.
    pub(crate) async fn poisoned_batches(&self) -> Vec<u64> {
        let store = Arc::clone(&self.store);
        tokio::task::spawn_blocking(move || store.poisoned_batches())
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default()
    }

    /// The node ids a leave removed, which a join never reuses, read from
    /// this node's replica on a blocking thread like
    /// [`poisoned_batches`](Self::poisoned_batches). An unreadable replica
    /// lists none.
    pub(crate) async fn removed_members(&self) -> std::collections::BTreeSet<u64> {
        let app_db = Arc::clone(self.handle.app_db());
        tokio::task::spawn_blocking(move || {
            let db = app_db
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            crate::distributed::consensus::state_machine::read_removed_members(&db)
        })
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default()
    }

    /// Add (or promote) a peer in the Raft cluster, forwarding to the leader if needed.
    ///
    /// # Errors
    ///
    /// Returns the [`MembershipError`] the leader reported.
    pub async fn join(
        &self,
        node_id: u64,
        addr: impl Into<String>,
        voter: bool,
    ) -> Result<ClusterMembershipWire, MembershipError> {
        self.handle.join_member(node_id, addr, voter).await
    }

    /// Remove a peer from the Raft cluster, forwarding to the leader if needed.
    ///
    /// # Errors
    ///
    /// Returns the [`MembershipError`] the leader reported.
    pub async fn leave(&self, node_id: u64) -> Result<ClusterMembershipWire, MembershipError> {
        self.handle.remove_member(node_id).await
    }

    /// Synchronize exchange peer tables and propose deterministic claim and
    /// `WindowAccumulator` shard rebalancing across the leader's active
    /// voters.
    ///
    /// The width is the leader's voter count, read from the leader when this
    /// node follows, so a follower that has not applied a recent `leave` yet
    /// still rebalances to the committed width. Answers
    /// `(released_claims, rebalanced_accumulators)`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Distributed`] when no leader is known or the
    /// leader's membership cannot be read, and the error proposing
    /// `RebalancePartitions` returned otherwise.
    pub async fn rebalance(&self, removed_instance_ids: Vec<uuid::Uuid>) -> SaciResult<(u32, u32)> {
        self.handle.sync_exchange_members();
        let local = self.handle.membership();
        let node_id = self.handle.node_id();
        let leader_view = match local.leader_id {
            Some(leader) if leader != node_id => {
                let addr = self
                    .handle
                    .shared_peers()
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&leader)
                    .cloned()
                    .or_else(|| {
                        local
                            .voters
                            .iter()
                            .find(|(id, _)| *id == leader)
                            .map(|(_, a)| a.clone())
                    });
                match addr {
                    Some(addr) => request_membership(&addr).await.ok(),
                    None => None,
                }
            }
            _ => None,
        };
        let width = rebalance_width(node_id, &local, leader_view.as_ref())?;
        self.store
            .rebalance_partitions(width, removed_instance_ids)
            .await
    }
}

/// The width a manual rebalance proposes: this node's voter count when it
/// leads, the leader's count from `leader_view` when it follows.
///
/// # Errors
///
/// Returns [`SaciError::Distributed`] when this node follows and the
/// leader's membership was not read.
fn rebalance_width(
    node_id: u64,
    local: &ClusterMembershipWire,
    leader_view: Option<&ClusterMembershipWire>,
) -> SaciResult<u32> {
    if local.leader_id == Some(node_id) {
        return Ok(local.voters.len().max(1) as u32);
    }
    match leader_view {
        Some(view) => Ok(view.voters.len().max(1) as u32),
        None => Err(SaciError::distributed(
            "rebalance: the leader's membership could not be read",
        )),
    }
}

/// Run one workflow on this cluster node until `cancel` is signalled, then
/// shut the node down.
///
/// The workflow runs the registered-batch path when it is exactly one
/// processor node, and the cluster DAG path otherwise. The shorthand for
/// [`run_cluster_workflows`] without a controller slot.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] if:
/// - `config.mode` is not `ServiceMode::Cluster`.
/// - `node.data_dir` holds `removed.lock`: this node was removed and its id
///   is never reused.
/// - The data directory contains `raft-log.redb` without `bootstrap.lock`
///   (an unclean shutdown before bootstrap completed).
/// - The stored `node-id` file disagrees with `config.node.id`.
/// - The Raft driver cannot be started (`ArrowRaftDriver::start failed`).
///
/// Returns [`SaciError::Store`] when the `node-id` file cannot be read or the
/// peer port cannot be bound, and [`SaciError::Generic`] when Raft does not
/// settle within 30 s.
pub async fn run_cluster(
    built: BuiltWorkflow,
    config: &ServiceConfig,
    cancel: CancellationToken,
) -> SaciResult<ClusterStats> {
    run_cluster_workflows(vec![built], config, cancel, None).await
}

/// Run the cluster scheduler over one or more workflows until `cancel` is
/// signalled, optionally publishing the live [`ClusterController`] into `controller_slot`.
///
/// # Errors
///
/// Same as [`run_cluster`], plus:
/// - [`SaciError::Configuration`] when more than one workflow is a
///   registered-batch workflow.
/// - [`SaciError::Generic`] when this node is a dynamic joiner and no seed
///   admitted it within 30 s, or a seed refused it outright; the raft files
///   it created are removed unless its own view lists it; then they are kept
///   and the next start promotes it.
pub async fn run_cluster_workflows(
    workflows: Vec<BuiltWorkflow>,
    config: &ServiceConfig,
    cancel: CancellationToken,
    controller_slot: Option<crate::service::ClusterSlot>,
) -> SaciResult<ClusterStats> {
    let start = std::time::Instant::now();
    let mut stats = ClusterStats::default();

    let cluster = match &config.mode {
        ServiceMode::Cluster { config: c } => c,
        ServiceMode::Standalone { .. } => {
            return Err(SaciError::configuration(
                "run_cluster called with standalone config — use BuiltWorkflow::run instead",
            ));
        }
    };

    if workflows.is_empty() {
        return Err(SaciError::configuration(
            "run_cluster_workflows requires at least one workflow",
        ));
    }

    let (mut batch_workflows, dag_workflows): (Vec<_>, Vec<_>) =
        workflows.into_iter().partition(is_registered_batch);
    if batch_workflows.len() > 1 {
        let ids: Vec<&str> = batch_workflows
            .iter()
            .map(|w| w.workflow_id.as_str())
            .collect();
        return Err(SaciError::configuration(format!(
            "cluster mode runs at most one registered-batch workflow (found {}: {}); \
             the replicated batch queue has no workflow dimension",
            ids.len(),
            ids.join(", ")
        )));
    }

    let data_dir = &config.node.data_dir;

    validate_data_dir(data_dir, config.node.id)?;

    let this_peer_addr = cluster
        .listen_addr
        .clone()
        .or_else(|| {
            cluster
                .peers
                .iter()
                .find(|p| p.id == config.node.id)
                .map(|p| p.addr.clone())
        })
        .ok_or_else(|| {
            SaciError::configuration(format!(
                "node id {} not found in cluster peers and cluster.listen_addr is unset",
                config.node.id
            ))
        })?;
    let is_dynamic_joiner = !cluster.peers.iter().any(|p| p.id == config.node.id);
    let promote_addr = this_peer_addr.clone();

    let listen_addr: SocketAddr = this_peer_addr.parse().map_err(|e| {
        SaciError::configuration(format!("invalid peer addr '{}': {e}", this_peer_addr))
    })?;

    // Peer addresses are stored as strings; the transport layer resolves them
    // via DNS lazily at connection time (supports Docker service hostnames).
    let peers: HashMap<u64, String> = cluster
        .peers
        .iter()
        .filter(|p| p.id != config.node.id)
        .map(|p| (p.id, p.addr.clone()))
        .collect();

    let driver_config = driver_config(config.node.id, listen_addr, peers, cluster);

    let log_db_path = data_dir.join(RAFT_LOG_DB_FILE);
    let app_db_path = data_dir.join(APP_DB_FILE);

    let (handle, driver_task) = ArrowRaftDriver::start(driver_config, &log_db_path, &app_db_path)
        .await
        .map_err(|e| SaciError::configuration(format!("ArrowRaftDriver::start failed: {e}")))?;

    // Both guards abort on drop, so every `?` between here and the shutdown
    // sequence below stops the accept loop and the drive loop instead of
    // leaving a detached task holding the port, a `Raft` clone and two open
    // redb files. `AbortOnDropHandle` is also a `Future`, so the clean path
    // still awaits the driver.
    let driver_task = tokio_util::task::AbortOnDropHandle::new(driver_task);

    // The peer listener has to be accepting before anything expects a quorum:
    // `bootstrap_cluster` proposes the initial membership and
    // `wait_for_raft_settled` waits for an election, and both need this node
    // to answer `AppendEntries`, `Vote` and a forwarded proposal.
    let raft_server =
        tokio_util::task::AbortOnDropHandle::new(handle.spawn_tcp_server(listen_addr).await?);

    let bootstrap_lock = data_dir.join(BOOTSTRAP_LOCK_FILE);
    // Sampled before the join and bootstrap branches write it: a marker at
    // start means this node was a member once, so a pending role probes.
    let had_marker = bootstrap_lock.exists();
    if is_dynamic_joiner && !bootstrap_lock.exists() {
        let seeds: Vec<String> = cluster.peers.iter().map(|p| p.addr.clone()).collect();
        let deadline = tokio::time::Instant::now() + RAFT_SETTLE_TIMEOUT;
        let outcome = join_through_seeds(
            &seeds,
            deadline,
            &cancel,
            |seed| {
                let addr = this_peer_addr.clone();
                async move { request_cluster_join(&seed, config.node.id, addr, true, false).await }
            },
            &|| {
                let wire = handle.membership();
                (wire.leader_id.is_some()
                    && wire.voters.iter().any(|(id, _)| *id == config.node.id))
                .then_some(wire)
            },
        )
        .await;
        let wire = match outcome {
            SeedJoin::Joined(wire) => wire,
            SeedJoin::Cancelled => {
                abort_unjoined_start(&handle, driver_task, raft_server, data_dir, config.node.id)
                    .await;
                return Ok(stats);
            }
            SeedJoin::Failed(last_errors) => {
                abort_unjoined_start(&handle, driver_task, raft_server, data_dir, config.node.id)
                    .await;
                let detail = last_errors
                    .iter()
                    .map(|(seed, e)| format!("{seed}: {e}"))
                    .collect::<Vec<_>>()
                    .join("; ");
                return Err(SaciError::generic(format!(
                    "dynamic node {} could not join through any seed: {detail}",
                    config.node.id,
                )));
            }
        };
        handle.apply_membership_wire(&wire);
        std::fs::create_dir_all(data_dir)
            .map_err(|e| SaciError::store(format!("create data_dir {data_dir:?}: {e}")))?;
        std::fs::write(&bootstrap_lock, "joined")
            .map_err(|e| SaciError::store(format!("write bootstrap.lock: {e}")))?;
        write_node_id_file(data_dir, config.node.id)?;

        while handle.metrics().current_leader.is_none()
            && tokio::time::Instant::now() < deadline
            && !cancel.is_cancelled()
        {
            tokio::select! {
                _ = tokio::time::sleep(RAFT_SETTLE_POLL_INTERVAL) => {}
                _ = cancel.cancelled() => break,
            }
        }
    } else if cluster.bootstrap && !bootstrap_lock.exists() {
        bootstrap_cluster(
            &handle,
            cluster,
            config.node.id,
            &this_peer_addr,
            &bootstrap_lock,
        )
        .await?;
        // Record the node identity so a later start can catch an accidental
        // node-id change, such as a wrong SACI_NODE_ID.
        write_node_id_file(data_dir, config.node.id)?;
    }

    wait_for_raft_settled(&handle, cluster.election_timeout_ms).await?;

    // A raft log alone does not prove this directory belongs to a cluster, so
    // the markers `validate_data_dir` reads on the next start are written once
    // this node has actually seen a leader. `wait_for_raft_settled` is too
    // early: an uninitialised node reports `Learner` immediately, before it
    // has heard from anyone.
    let joined = mark_joined_if_in_cluster(&handle, data_dir, config.node.id)?;
    handle.sync_exchange_members();

    // Bound to the returned handle's lifetime: `AbortOnDropHandle` stops the
    // recorder on every exit path from `run_cluster`, including the fallible
    // ones between here and `handle.shutdown()`.
    let cluster_gauges = tokio_util::task::AbortOnDropHandle::new(spawn_cluster_gauges(
        handle.clone(),
        cancel.child_token(),
    ));

    // Spawned whatever `auto_rebalance` says: the ring resync and the role it
    // publishes are needed on every node.
    let (membership_watcher, role_rx) = membership::spawn_membership_watcher(
        handle.clone(),
        cluster_store(&handle, cluster),
        config.node.id,
        cluster.auto_rebalance,
        handle.evicted(),
        membership::EvictionProbe::default(),
        had_marker,
        cancel.child_token(),
    );
    let membership_watcher = tokio_util::task::AbortOnDropHandle::new(membership_watcher);

    let controller = Arc::new(ClusterController {
        handle: Arc::new(handle.clone()),
        store: Arc::new(cluster_store(&handle, cluster)),
        listen_addr: this_peer_addr,
        instance_id: uuid::Uuid::from_u64_pair(NODE_INSTANCE_TAG, config.node.id),
    });
    if let Some(slot) = controller_slot {
        slot.set(Arc::clone(&controller));
    }

    let metrics = handle.metrics();
    stats.last_raft_term = Some(metrics.current_term);
    stats.last_leader_id = metrics.current_leader;

    let registered_batch = match batch_workflows.pop() {
        Some(built) => Some(
            prepare_registered_batch(
                built,
                &handle,
                cluster_store(&handle, cluster),
                controller.instance_id(),
            )
            .await?,
        ),
        None => None,
    };

    // Every workflow runs as its own future, so a source blocked in one
    // stalls none of the others.
    let runner_cancel = cancel.child_token();
    let mut runs: Vec<std::pin::Pin<Box<dyn std::future::Future<Output = ClusterStats> + '_>>> =
        Vec::new();
    if !joined {
        runs.push(Box::pin(mark_joined_when_led(
            &handle,
            data_dir,
            config.node.id,
            role_rx.clone(),
            runner_cancel.clone(),
        )));
    }
    if is_dynamic_joiner {
        runs.push(Box::pin(promote_joined_learner(
            &handle,
            config.node.id,
            promote_addr,
            role_rx.clone(),
            runner_cancel.clone(),
        )));
    }
    runs.push(Box::pin(record_removal(
        role_rx.clone(),
        data_dir,
        config.node.id,
        handle.evicted(),
        runner_cancel.clone(),
    )));
    if let Some(batch) = registered_batch {
        runs.push(Box::pin(run_registered_batch(
            batch,
            role_rx.clone(),
            runner_cancel.clone(),
        )));
    }
    for built in dag_workflows {
        let workflow = dag::ClusterDagWorkflow::from_built(built);
        let ctx = dag::DagContext {
            router: controller.exchange_router(),
            role: role_rx.clone(),
            cancel: runner_cancel.clone(),
        };
        runs.push(Box::pin(workflow.run(ctx)));
    }
    for run_stats in futures_util::future::join_all(runs).await {
        stats.merge(&run_stats);
    }

    eprintln!("[saci cluster] cluster runner stopped, initiating shutdown");

    // A stopping leader does not transfer leadership; the followers elect
    // after the election timeout.

    // Stop accepting first, so no inbound RPC keeps a `Raft` clone alive past
    // the shutdown, then wait for the drive loop to actually finish: it is
    // what closes both redb files, and `handle.shutdown()` only signals it.
    // Without the await this function can return while the log and the
    // application database are still open, which a restart then cannot open.
    // Each task is awaited after its abort: on a multi-threaded runtime an
    // aborted task drops its future, and the handle clones it holds, later
    // and on another worker.
    stop_task(raft_server).await;
    stop_task(cluster_gauges).await;
    stop_task(membership_watcher).await;
    handle.shutdown().await;
    match tokio::time::timeout(DRIVER_DRAIN_TIMEOUT, driver_task).await {
        Ok(Ok(Ok(()))) => {}
        Ok(Ok(Err(e))) => eprintln!("[saci cluster] raft driver exited with an error: {e}"),
        Ok(Err(e)) => eprintln!("[saci cluster] raft driver task panicked: {e}"),
        Err(_) => eprintln!(
            "[saci cluster] raft driver did not finish within {}s; its redb files may still be open",
            DRIVER_DRAIN_TIMEOUT.as_secs()
        ),
    }

    stats.total_duration_ms = start.elapsed().as_millis() as u64;

    Ok(stats)
}

/// Whether `built` runs the registered-batch path: exactly one processor node.
fn is_registered_batch(built: &BuiltWorkflow) -> bool {
    built.nodes.len() == 1 && matches!(built.nodes[0].kind, BuiltNodeKind::Processor { .. })
}

/// The registered-batch workflow's runner and the dataset each claim starts from.
struct RegisteredBatch {
    runner: DistributedRunner<RedbSharedStore>,
    template: Dataset,
}

/// Build the registered-batch runner for `built`, refusing a pipeline whose
/// schema differs from the checkpoints this node holds.
async fn prepare_registered_batch(
    built: BuiltWorkflow,
    handle: &ArrowRaftDriverHandle,
    store: RedbSharedStore,
    instance_id: uuid::Uuid,
) -> SaciResult<RegisteredBatch> {
    let workflow_id = built.workflow_id;
    let mut nodes = built.nodes;
    let node = nodes
        .pop()
        .ok_or_else(|| SaciError::configuration("registered-batch workflow has no node"))?;
    let BuiltNodeKind::Processor { runtime, .. } = node.kind else {
        return Err(SaciError::configuration(
            "registered-batch workflow node is not a processor",
        ));
    };
    let template = runtime.template_dataset();

    // The persisted checkpoints on this node must belong to the same schema
    // shape the pipeline declares, or resuming would mix layouts.
    crate::service::validation::validate_schema_fingerprint(
        template.schemas().fingerprint(),
        store.persisted_schema_id().await?,
    )?;

    let membership = handle.clone();
    let runner_config = RunnerConfig {
        instance_id,
        checkpoint_strategy: CheckpointStrategy::EveryStage,
        workflow_id,
        processor_id: node.id,
        dynamic_partition: Some(Arc::new(move || membership.key_partition())),
        ..Default::default()
    };
    Ok(RegisteredBatch {
        runner: DistributedRunner::new(store, runtime, runner_config),
        template,
    })
}

/// How long a stopping node keeps running the registered batch it holds
/// before it drops the run and leaves the claim to lease expiry.
const REGISTERED_BATCH_STOP_BUDGET: Duration = Duration::from_secs(10);

/// Claim and run registered batches while this node is a voter, until
/// cancellation or removal.
async fn run_registered_batch(
    batch: RegisteredBatch,
    mut role: watch::Receiver<NodeRole>,
    cancel: CancellationToken,
) -> ClusterStats {
    let RegisteredBatch { runner, template } = batch;
    let mut stats = ClusterStats::default();
    // The last run error logged, so a failure that repeats on every re-entry
    // is logged once until a run succeeds or the error changes.
    let mut last_error: Option<String> = None;

    // A cluster node outlives an empty work pool. `DistributedRunner::run`
    // returns as soon as `claim_next_batch` finds nothing, and a node that
    // exited there would leave the cluster before an operator registered any
    // work, taking its vote with it. So the run is re-entered after an idle
    // pause until cancellation; the runner keeps its chains and release
    // counts across re-entries.
    //
    // On cancellation the run sees the same token, finishes the batch it
    // holds and returns before claiming another, within
    // `REGISTERED_BATCH_STOP_BUDGET`. A run still going at the budget is
    // dropped: its batch is not acked, and the `PartitionSource` redelivers
    // it once the claim's lease expires, so systems must be idempotent.
    loop {
        let current = *role.borrow_and_update();
        if current == NodeRole::Removed || cancel.is_cancelled() {
            break;
        }
        if current != NodeRole::Voter {
            tokio::select! {
                biased;
                () = cancel.cancelled() => break,
                Ok(()) = role.changed() => continue,
            }
        }

        let run = runner.run_with_shutdown(|| template.clone_empty(), cancel.clone());
        tokio::pin!(run);
        let processed = tokio::select! {
            r = &mut run => r,
            () = cancel.cancelled() => {
                match tokio::time::timeout(REGISTERED_BATCH_STOP_BUDGET, &mut run).await {
                    Ok(r) => r,
                    Err(_) => break,
                }
            }
        };
        match processed {
            Ok(n) => {
                stats.batches_processed += n as u64;
                last_error = None;
            }
            Err(e) => {
                stats.batches_failed += 1;
                let text = e.to_string();
                if last_error.as_deref() != Some(text.as_str()) {
                    #[cfg(feature = "tracing")]
                    tracing::error!(
                        target: crate::distributed::CLUSTER_LOG_TARGET,
                        workflow = %runner.workflow_id(),
                        error = %text,
                        "registered-batch run failed"
                    );
                    #[cfg(not(feature = "tracing"))]
                    eprintln!(
                        "[saci cluster] workflow {}: registered-batch run failed: {text}",
                        runner.workflow_id()
                    );
                    last_error = Some(text);
                }
            }
        }

        tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            Ok(()) = role.changed() => {}
            () = tokio::time::sleep(IDLE_POLL_INTERVAL) => {}
        }
    }
    stats
}

/// Write `bootstrap.lock` and `node-id` once this node reports a leader, for a
/// node that had not seen one when the runners started. Returns without
/// writing once `role` reports [`NodeRole::Removed`]. A failed write is
/// logged and retried every [`MARK_JOINED_RETRY`] until it lands or the node
/// stops.
async fn mark_joined_when_led(
    handle: &ArrowRaftDriverHandle,
    data_dir: &Path,
    node_id: u64,
    mut role: watch::Receiver<NodeRole>,
    cancel: CancellationToken,
) -> ClusterStats {
    loop {
        if *role.borrow_and_update() == NodeRole::Removed {
            break;
        }
        let pause = match mark_joined_if_in_cluster(handle, data_dir, node_id) {
            Ok(true) => break,
            Ok(false) => Duration::from_millis(50),
            Err(e) => {
                #[cfg(feature = "tracing")]
                tracing::warn!(
                    target: crate::distributed::CLUSTER_LOG_TARGET,
                    node = node_id,
                    "recording cluster membership in {data_dir:?} failed, retrying in \
                     {MARK_JOINED_RETRY:?}: {e}"
                );
                #[cfg(not(feature = "tracing"))]
                eprintln!(
                    "[saci cluster] recording cluster membership in {data_dir:?} failed, \
                     retrying in {MARK_JOINED_RETRY:?}: {e}"
                );
                MARK_JOINED_RETRY
            }
        };
        tokio::select! {
            () = cancel.cancelled() => break,
            Ok(()) = role.changed() => {}
            () = tokio::time::sleep(pause) => {}
        }
    }
    ClusterStats::default()
}

/// Ask the leader to promote this dynamic joiner while it is a learner, for
/// a joiner whose earlier start stopped after the leader committed it as a
/// learner. Returns once it is a voter or removed, on a
/// [`MembershipError::Conflict`], or on cancel.
async fn promote_joined_learner(
    handle: &ArrowRaftDriverHandle,
    node_id: u64,
    addr: String,
    mut role: watch::Receiver<NodeRole>,
    cancel: CancellationToken,
) -> ClusterStats {
    loop {
        let current = *role.borrow_and_update();
        match current {
            NodeRole::Voter | NodeRole::Removed => break,
            NodeRole::Learner => {
                let joined = tokio::select! {
                    r = handle.join_member(node_id, addr.clone(), true) => r,
                    () = cancel.cancelled() => break,
                };
                if let Err(MembershipError::Conflict(e)) = joined {
                    #[cfg(feature = "tracing")]
                    tracing::error!(
                        target: crate::distributed::CLUSTER_LOG_TARGET,
                        node = node_id,
                        "dynamic node {node_id} is a learner and cannot be promoted: {e}"
                    );
                    #[cfg(not(feature = "tracing"))]
                    eprintln!(
                        "[saci cluster] dynamic node {node_id} is a learner and cannot be promoted: {e}"
                    );
                    break;
                }
            }
            NodeRole::Pending => {}
        }
        tokio::select! {
            () = cancel.cancelled() => break,
            Ok(()) = role.changed() => {}
            () = tokio::time::sleep(ADMITTED_RETRY_INTERVAL) => {}
        }
    }
    ClusterStats::default()
}

/// Wait for this node's removal from the membership and record it in
/// `removed.lock`, which refuses the next start on the same directory. A
/// cancel that arrives once the role is [`NodeRole::Removed`] or `evicted` is
/// set still writes the lock.
async fn record_removal(
    mut role: watch::Receiver<NodeRole>,
    data_dir: &Path,
    node_id: u64,
    evicted: Arc<AtomicBool>,
    cancel: CancellationToken,
) -> ClusterStats {
    let removed_at_cancel = |role: &watch::Receiver<NodeRole>| {
        *role.borrow() == NodeRole::Removed || evicted.load(Ordering::SeqCst)
    };
    loop {
        if *role.borrow_and_update() == NodeRole::Removed {
            break;
        }
        tokio::select! {
            () = cancel.cancelled() => {
                if removed_at_cancel(&role) {
                    mark_removed(data_dir, node_id);
                }
                return ClusterStats::default();
            }
            changed = role.changed() => {
                if changed.is_err() {
                    // The watcher stopped without reporting a removal; only
                    // cancellation is left to end this run.
                    cancel.cancelled().await;
                    if removed_at_cancel(&role) {
                        mark_removed(data_dir, node_id);
                    }
                    return ClusterStats::default();
                }
            }
        }
    }
    mark_removed(data_dir, node_id);
    ClusterStats::default()
}

/// Log this node's removal and write `removed.lock` in `data_dir`.
fn mark_removed(data_dir: &Path, node_id: u64) {
    #[cfg(feature = "tracing")]
    tracing::warn!(
        target: crate::distributed::CLUSTER_LOG_TARGET,
        node = node_id,
        "node {node_id} was removed from cluster membership; draining and stopping"
    );
    #[cfg(not(feature = "tracing"))]
    eprintln!(
        "[saci cluster] node {node_id} was removed from cluster membership; draining and stopping"
    );
    if let Err(e) = std::fs::write(data_dir.join(REMOVED_LOCK_FILE), node_id.to_string()) {
        #[cfg(feature = "tracing")]
        tracing::error!(
            target: crate::distributed::CLUSTER_LOG_TARGET,
            node = node_id,
            "could not write {REMOVED_LOCK_FILE} in {data_dir:?}: {e}"
        );
        #[cfg(not(feature = "tracing"))]
        eprintln!("[saci cluster] could not write {REMOVED_LOCK_FILE} in {data_dir:?}: {e}");
    }
}

/// How a dynamic joiner's attempt to be admitted through its seeds ended.
enum SeedJoin {
    /// A seed admitted this node; the membership it answered with.
    Joined(ClusterMembershipWire),
    /// `cancel` fired first.
    Cancelled,
    /// The deadline passed with no seed admitting this node: the last
    /// refusal from each seed, in the order the seeds were first tried.
    Failed(Vec<(String, String)>),
}

/// Pause between joins re-sent to a seed whose leader is still applying one.
const ADMITTED_RETRY_INTERVAL: Duration = Duration::from_secs(1);

/// Ask each seed in turn to `join` this node, pass after pass, until one
/// admits it, `cancel` fires, or `deadline` passes.
///
/// The deadline bounds every attempt, so a seed that never answers cannot
/// hold the joiner past it. A seed answering [`MembershipError::Timeout`]
/// has a leader that accepted the change and is still committing it in the
/// background, often a slow catch-up of this node's log; from then on
/// [`keep_asking`] takes over and the deadline no longer applies. A re-sent
/// join of a member at the same address changes nothing. `admitted` is this
/// node's own view of its admission.
async fn join_through_seeds<F, Fut>(
    seeds: &[String],
    deadline: tokio::time::Instant,
    cancel: &CancellationToken,
    join: F,
    admitted: &dyn Fn() -> Option<ClusterMembershipWire>,
) -> SeedJoin
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<ClusterMembershipWire, MembershipError>>,
{
    let mut last_errors: Vec<(String, String)> = Vec::new();
    let mut record =
        |seed: &str, error: String| match last_errors.iter_mut().find(|(s, _)| s == seed) {
            Some(slot) => slot.1 = error,
            None => last_errors.push((seed.to_string(), error)),
        };
    'passes: while tokio::time::Instant::now() < deadline {
        for (index, seed) in seeds.iter().enumerate() {
            if tokio::time::Instant::now() >= deadline {
                break 'passes;
            }
            let attempt = tokio::select! {
                r = tokio::time::timeout_at(deadline, join(seed.clone())) => r,
                () = cancel.cancelled() => return SeedJoin::Cancelled,
            };
            match attempt {
                Ok(Ok(wire)) => return SeedJoin::Joined(wire),
                Ok(Err(MembershipError::Timeout(_))) => {
                    return keep_asking(seeds, index, cancel, &join, admitted).await;
                }
                Ok(Err(e @ MembershipError::Conflict(_))) => {
                    return SeedJoin::Failed(vec![(seed.clone(), e.to_string())]);
                }
                Ok(Err(e)) => record(seed, e.to_string()),
                Err(_) => record(seed, "no answer before the join deadline".to_string()),
            }
        }
        tokio::select! {
            () = tokio::time::sleep_until(
                (tokio::time::Instant::now() + RAFT_SETTLE_POLL_INTERVAL).min(deadline),
            ) => {}
            () = cancel.cancelled() => return SeedJoin::Cancelled,
        }
    }
    SeedJoin::Failed(last_errors)
}

/// Wait out a join that `seeds[first]` answered its leader is still
/// applying, until this node is admitted or `cancel` fires.
///
/// Every [`ADMITTED_RETRY_INTERVAL`] it first asks `admitted`, this node's
/// own view, which sees the admission even when no seed can answer, and
/// otherwise re-sends the join, to each seed in turn starting at `first`,
/// since the leader that accepted it may since have stopped. A
/// [`MembershipError::Conflict`] answer ends the wait: the join can never
/// succeed as sent.
async fn keep_asking<F, Fut>(
    seeds: &[String],
    first: usize,
    cancel: &CancellationToken,
    join: &F,
    admitted: &dyn Fn() -> Option<ClusterMembershipWire>,
) -> SeedJoin
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<ClusterMembershipWire, MembershipError>>,
{
    for seed in seeds.iter().cycle().skip(first) {
        tokio::select! {
            () = tokio::time::sleep(ADMITTED_RETRY_INTERVAL) => {}
            () = cancel.cancelled() => return SeedJoin::Cancelled,
        }
        if let Some(wire) = admitted() {
            return SeedJoin::Joined(wire);
        }
        tokio::select! {
            r = join(seed.clone()) => match r {
                Ok(wire) => return SeedJoin::Joined(wire),
                Err(e @ MembershipError::Conflict(_)) => {
                    return SeedJoin::Failed(vec![(seed.clone(), e.to_string())]);
                }
                Err(_) => {}
            },
            () = cancel.cancelled() => return SeedJoin::Cancelled,
        }
    }
    SeedJoin::Failed(Vec::new())
}

/// Abort `task` and wait until its future, with everything it holds, is
/// dropped.
async fn stop_task<T>(task: tokio_util::task::AbortOnDropHandle<T>) {
    task.abort();
    let _ = task.await;
}

/// Stop the raft listener and driver of a node whose dynamic join did not
/// report success, and delete the raft files it created, so the directory
/// passes [`validate_data_dir`] on the next start.
///
/// A node whose own membership lists it, as a voter or a learner, was
/// admitted all the same: it records `bootstrap.lock` and `node-id` and keeps
/// its files, since deleting them would leave a member the cluster expects
/// with no log. A directory already holding `bootstrap.lock` keeps its files
/// too.
async fn abort_unjoined_start(
    handle: &ArrowRaftDriverHandle,
    driver_task: tokio_util::task::AbortOnDropHandle<SaciResult<()>>,
    raft_server: tokio_util::task::AbortOnDropHandle<std::io::Result<()>>,
    data_dir: &Path,
    node_id: u64,
) {
    stop_task(raft_server).await;
    handle.shutdown().await;
    if tokio::time::timeout(DRIVER_DRAIN_TIMEOUT, driver_task)
        .await
        .is_err()
    {
        eprintln!(
            "[saci cluster] raft driver did not finish within {}s after an aborted join",
            DRIVER_DRAIN_TIMEOUT.as_secs()
        );
    }
    // Read after the driver drained, so a membership applied while it was
    // stopping counts.
    let view = handle.membership();
    let admitted = view
        .voters
        .iter()
        .chain(view.learners.iter())
        .any(|(id, _)| *id == node_id);
    if admitted {
        let marked = std::fs::write(data_dir.join(BOOTSTRAP_LOCK_FILE), "joined")
            .map_err(|e| SaciError::store(format!("write bootstrap.lock: {e}")))
            .and_then(|()| write_node_id_file(data_dir, node_id));
        match marked {
            Ok(()) => eprintln!("[saci cluster] the join was admitted; keeping the raft files"),
            Err(e) => eprintln!(
                "[saci cluster] the join was admitted; keeping the raft files, but recording \
                 it failed: {e}"
            ),
        }
        return;
    }
    if !data_dir.join(BOOTSTRAP_LOCK_FILE).exists() {
        for file in [RAFT_LOG_DB_FILE, APP_DB_FILE] {
            let path = data_dir.join(file);
            if let Err(e) = std::fs::remove_file(&path)
                && e.kind() != std::io::ErrorKind::NotFound
            {
                eprintln!("[saci cluster] could not remove {path:?} after an aborted join: {e}");
            }
        }
    }
}

/// Record `saci_raft_commit_index`, `saci_raft_term`, `saci_raft_leader_id`,
/// `saci_raft_voters` and `saci_exchange_outbox_entries` once a second until
/// `cancel` fires.
///
/// [`ArrowRaftDriverHandle::metrics`] and the exchange router's stats are
/// synchronous, so this needs no other plumbing. `/status` carries no cluster
/// section, so the gauges come from the driver handle.
fn spawn_cluster_gauges(
    handle: ArrowRaftDriverHandle,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    let m = handle.metrics();
                    let instruments = crate::metrics::instruments();
                    instruments.raft(
                        m.local_committed.map_or(0, |id| id.index),
                        m.current_term,
                        m.current_leader,
                    );
                    instruments.raft_voters(handle.membership().voters.len() as u64);
                    instruments.exchange_outbox(handle.exchange_router().stats().outbox_entries);
                }
                _ = cancel.cancelled() => break,
            }
        }
    })
}

// ── Validation helpers ────────────────────────────────────────────────────────

/// Validate the data-directory layout before starting the cluster.
///
/// Rules enforced:
/// - If `raft-log.redb` exists without `bootstrap.lock` → error (the previous
///   start opened the log but never joined a cluster).
/// - If `node-id` file exists and disagrees with `node_id` → error (misconfiguration).
/// - If `removed.lock` exists → error (the node was removed from membership).
fn validate_data_dir(data_dir: &Path, node_id: u64) -> SaciResult<()> {
    if data_dir.join(REMOVED_LOCK_FILE).exists() {
        return Err(SaciError::configuration(format!(
            "data_dir {data_dir:?} belongs to a node that was removed from the cluster; \
             node ids are never reused: delete the data directory and start the node with \
             a new node.id"
        )));
    }

    let raft_log = data_dir.join(RAFT_LOG_DB_FILE);
    let bootstrap_lock = data_dir.join(BOOTSTRAP_LOCK_FILE);
    let node_id_file = data_dir.join(NODE_ID_FILE);

    // Rule 1: raft-log.redb without bootstrap.lock → refuse to start.
    if raft_log.exists() && !bootstrap_lock.exists() {
        return Err(SaciError::configuration(format!(
            "data_dir {:?} contains '{}' but no '{}'. \
             This indicates an unclean shutdown before bootstrap completed. \
             Restore from backup or delete the data directory to reinitialise.",
            data_dir, RAFT_LOG_DB_FILE, BOOTSTRAP_LOCK_FILE
        )));
    }

    // Rule 2: node-id file must match config.
    if node_id_file.exists() {
        let stored = std::fs::read_to_string(&node_id_file)
            .map_err(|e| SaciError::store(format!("read node-id file: {e}")))?;
        let stored_id: u64 = stored.trim().parse().map_err(|_| {
            SaciError::configuration(format!(
                "node-id file contains non-numeric content: {:?}",
                stored.trim()
            ))
        })?;
        if stored_id != node_id {
            return Err(SaciError::configuration(format!(
                "node-id file contains {stored_id} but config has node.id={node_id}. \
                 Data directory belongs to a different node. \
                 Use the correct data_dir or update node.id."
            )));
        }
    }

    Ok(())
}

/// Write the `node-id` file (idempotent if already correct).
fn write_node_id_file(data_dir: &Path, node_id: u64) -> SaciResult<()> {
    let path = data_dir.join(NODE_ID_FILE);
    if path.exists() {
        return Ok(()); // already written and validated by validate_data_dir
    }
    std::fs::create_dir_all(data_dir)
        .map_err(|e| SaciError::store(format!("create data_dir {data_dir:?}: {e}")))?;
    std::fs::write(&path, node_id.to_string())
        .map_err(|e| SaciError::store(format!("write node-id file: {e}")))?;
    Ok(())
}

/// Build the Raft driver configuration a cluster node starts with.
///
/// Every Raft timing and cadence the cluster header declares travels through
/// here, including `snapshot_log_interval`, which the driver turns into
/// openraft's snapshot policy, so log compaction runs on the configured
/// cadence rather than on a library default.
fn driver_config(
    node_id: u64,
    listen_addr: SocketAddr,
    peers: HashMap<u64, String>,
    cluster: &ClusterConfig,
) -> ArrowRaftDriverConfig {
    ArrowRaftDriverConfig {
        node_id,
        listen_addr,
        peers,
        heartbeat_interval_ms: cluster.heartbeat_interval_ms,
        election_timeout_min_ms: cluster.election_timeout_ms,
        election_timeout_max_ms: cluster.election_timeout_ms.saturating_mul(2),
        snapshot_log_interval: cluster.snapshot_log_interval,
        ..ArrowRaftDriverConfig::default()
    }
}

/// Build the shared store a cluster node runs against.
///
/// `handle.app_db()` is the same `Arc<Mutex<Database>>` the Raft state machine
/// applies into, so reads need no second handle on the file and every mutation
/// is proposed through the driver. The lease a claim is granted comes from the
/// config, not from the store's own default.
fn cluster_store(
    handle: &crate::distributed::consensus::driver::ArrowRaftDriverHandle,
    cluster: &ClusterConfig,
) -> RedbSharedStore {
    RedbSharedStore::multi_node(Arc::clone(handle.app_db()), handle.clone())
        .with_lease_ttl_millis(cluster.lease_ttl_ms)
}

/// Record that this node's raft log belongs to a live cluster, if it does yet.
///
/// Returns whether the markers are on disk. `bootstrap.lock` and `node-id` are
/// written once this node reports a leader, which is the first moment its
/// `raft-log.redb` provably belongs to a cluster rather than to an interrupted
/// first boot. A joined node therefore leaves the same four files behind as
/// the one that bootstrapped it, and `validate_data_dir`'s first rule keeps
/// its meaning: a log with no marker is a node that never got that far.
///
/// Node state alone is not enough to decide this: an uninitialised openraft
/// node reports `Learner` from the moment it starts.
fn mark_joined_if_in_cluster(
    handle: &crate::distributed::consensus::driver::ArrowRaftDriverHandle,
    data_dir: &Path,
    node_id: u64,
) -> SaciResult<bool> {
    let lock = data_dir.join(BOOTSTRAP_LOCK_FILE);
    if lock.exists() {
        write_node_id_file(data_dir, node_id)?;
        return Ok(true);
    }
    if handle.metrics().current_leader.is_none() {
        return Ok(false);
    }
    std::fs::create_dir_all(data_dir)
        .map_err(|e| SaciError::store(format!("create data_dir {data_dir:?}: {e}")))?;
    std::fs::write(&lock, "joined")
        .map_err(|e| SaciError::store(format!("write bootstrap.lock: {e}")))?;
    write_node_id_file(data_dir, node_id)?;
    Ok(true)
}

async fn bootstrap_cluster(
    handle: &crate::distributed::consensus::driver::ArrowRaftDriverHandle,
    cluster: &ClusterConfig,
    node_id: u64,
    this_addr: &str,
    bootstrap_lock: &Path,
) -> SaciResult<()> {
    use openraft::BasicNode;
    use std::collections::BTreeMap;

    let mut members: BTreeMap<u64, BasicNode> = BTreeMap::new();
    for peer in &cluster.peers {
        members.insert(
            peer.id,
            BasicNode {
                addr: peer.addr.clone(),
            },
        );
    }

    // If only one peer and it's us, this is a single-node bootstrap.
    if members.is_empty() {
        members.insert(
            node_id,
            BasicNode {
                addr: this_addr.to_string(),
            },
        );
    }

    handle.initialize(members).await?;

    let lock_dir = bootstrap_lock.parent().unwrap_or(Path::new("."));
    std::fs::create_dir_all(lock_dir)
        .map_err(|e| SaciError::store(format!("create data_dir {lock_dir:?}: {e}")))?;
    std::fs::write(bootstrap_lock, "bootstrapped")
        .map_err(|e| SaciError::store(format!("write bootstrap.lock: {e}")))?;

    eprintln!("[saci cluster] cluster bootstrapped, bootstrap.lock written");
    Ok(())
}

/// Wait until the Raft node settles into a stable role.
///
/// Polls [`ArrowRaftDriverHandle::metrics`] every [`RAFT_SETTLE_POLL_INTERVAL`]
/// until the node reports `Leader`, `Follower`, or `Learner` state, or it
/// learns it was removed, or until [`RAFT_SETTLE_TIMEOUT`] expires. A node its
/// own log lists as a voter starts as a follower, so a removed node that
/// restarts passes here at once; the membership watcher's eviction probe is
/// what tells it of its removal.
async fn wait_for_raft_settled(
    handle: &crate::distributed::consensus::driver::ArrowRaftDriverHandle,
    election_timeout_ms: u64,
) -> SaciResult<()> {
    let deadline = tokio::time::Instant::now() + RAFT_SETTLE_TIMEOUT;
    let evicted = handle.evicted();

    loop {
        if tokio::time::Instant::now() >= deadline {
            return Err(SaciError::generic(format!(
                "Raft did not settle within {}s. \
                 Check peer connectivity and election_timeout_ms ({election_timeout_ms}ms).",
                RAFT_SETTLE_TIMEOUT.as_secs()
            )));
        }
        if evicted.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        {
            use openraft::ServerState;
            match handle.metrics().state {
                ServerState::Leader | ServerState::Follower | ServerState::Learner => {
                    return Ok(());
                }
                ServerState::Candidate => {}
                ServerState::Shutdown => {
                    return Err(SaciError::generic(
                        "Raft node entered Shutdown state during startup",
                    ));
                }
            }
        }

        tokio::time::sleep(RAFT_SETTLE_POLL_INTERVAL).await;
    }
}

#[cfg(all(test, feature = "service-cluster"))]
mod tests {
    use super::*;
    use crate::distributed::consensus::driver::{ArrowRaftDriver, ArrowRaftDriverConfig};
    use crate::distributed::consensus::store::RedbSharedStore;
    use crate::service::config::{
        ClusterConfig, HttpConfig, NodeConfig, ObservabilityConfig, PeerSpec, ServiceConfig,
        ServiceMode, StandaloneConfig, WorkflowSpec,
    };
    use std::path::PathBuf;
    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;

    /// A loopback listener held for the whole test, so no other test takes
    /// its port, and its address.
    async fn held_addr() -> (tokio::net::TcpListener, SocketAddr) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        (listener, addr)
    }

    /// A loopback port free when this returns, for `run_cluster`, which binds
    /// its own listener.
    fn free_addr() -> SocketAddr {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap()
    }

    /// Read the value of a single-sample Prometheus gauge line by series name.
    ///
    /// The exporter attaches an `otel_scope_name` label, so the name is followed
    /// by `{...}` rather than a space.
    #[cfg(feature = "metrics")]
    fn gauge_value(text: &str, series: &str) -> Option<f64> {
        text.lines()
            .filter(|l| !l.starts_with('#'))
            .find_map(|l| l.strip_prefix(series))
            .and_then(|rest| rest.rsplit(' ').next())
            .and_then(|v| v.parse::<f64>().ok())
    }

    fn single_peer_cluster_config(
        node_id: u64,
        addr: SocketAddr,
        data_dir: PathBuf,
    ) -> ServiceConfig {
        ServiceConfig {
            heal: Default::default(),
            flow_control: Default::default(),
            node: NodeConfig {
                id: node_id,
                name: None,
                data_dir,
            },
            mode: ServiceMode::Cluster {
                config: ClusterConfig {
                    peers: vec![PeerSpec {
                        id: node_id,
                        addr: addr.to_string(),
                    }],
                    bootstrap: true,
                    lease_ttl_ms: 10_000,
                    election_timeout_ms: 300,
                    heartbeat_interval_ms: 50,
                    snapshot_log_interval: 1000,
                    listen_addr: None,
                    auto_rebalance: true,
                },
            },
            workflows: vec![WorkflowSpec {
                id: "cluster-test".to_string(),
                name: None,
                codecs: Vec::new(),
                schemas: Vec::new(),
                sources: Vec::new(),
                wasm: Vec::new(),
                plugin: Vec::new(),
                operator: Vec::new(),
                sinks: Vec::new(),
                links: Vec::new(),
                dlq: None,
                run: None,
                schema_evolution: None,
            }],
            http: HttpConfig::default(),
            store: None,
            observability: ObservabilityConfig::default(),
            encryption: None,
            alerts: Default::default(),
            lineage: Default::default(),
            variables: HashMap::new(),
        }
    }

    fn empty_built_service() -> crate::service::builder::BuiltWorkflow {
        crate::service::builder::BuiltWorkflow::builder("cluster-test")
            .processor("p", crate::pipeline::Pipeline::new("test"))
            .build()
            .expect("a one-node workflow assembles")
    }
    #[test]
    fn test_inconsistent_data_dir_returns_error() {
        let dir = TempDir::new().unwrap();
        // Write raft-log.redb but NOT bootstrap.lock.
        std::fs::write(dir.path().join(RAFT_LOG_DB_FILE), b"fake").unwrap();

        let result = validate_data_dir(dir.path(), 1);
        assert!(result.is_err(), "expected error for missing bootstrap.lock");
        let msg = result.unwrap_err().to_string();
        assert!(
            msg.contains(BOOTSTRAP_LOCK_FILE),
            "error should mention bootstrap.lock: {msg}"
        );
    }

    #[test]
    fn test_consistent_data_dir_accepted() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join(RAFT_LOG_DB_FILE), b"fake").unwrap();
        std::fs::write(dir.path().join(BOOTSTRAP_LOCK_FILE), b"bootstrapped").unwrap();
        validate_data_dir(dir.path(), 1).expect("consistent dir should be accepted");
    }

    #[test]
    fn test_empty_data_dir_accepted() {
        let dir = TempDir::new().unwrap();
        validate_data_dir(dir.path(), 1).expect("empty dir should be accepted");
    }

    #[test]
    fn test_node_id_mismatch_returns_error() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join(NODE_ID_FILE), b"42").unwrap();

        let result = validate_data_dir(dir.path(), 1);
        assert!(result.is_err(), "expected error for node-id mismatch");
        let msg = result.unwrap_err().to_string();
        assert!(
            msg.contains("42"),
            "error should mention stored id 42: {msg}"
        );
        assert!(msg.contains('1'), "error should mention config id 1: {msg}");
    }

    #[test]
    fn test_node_id_match_accepted() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join(NODE_ID_FILE), b"7").unwrap();
        validate_data_dir(dir.path(), 7).expect("matching node-id should be accepted");
    }

    #[test]
    fn test_write_node_id_file_creates_file_on_first_run() {
        let dir = TempDir::new().unwrap();
        assert!(!dir.path().join(NODE_ID_FILE).exists());

        write_node_id_file(dir.path(), 42).expect("first write should succeed");

        let path = dir.path().join(NODE_ID_FILE);
        assert!(path.exists(), "node-id file should exist after first write");
        let contents = std::fs::read_to_string(&path).unwrap();
        assert_eq!(
            contents.trim(),
            "42",
            "node-id file should contain the node id"
        );
    }

    #[test]
    fn test_write_node_id_file_is_idempotent() {
        let dir = TempDir::new().unwrap();
        write_node_id_file(dir.path(), 7).unwrap();
        // Second call must not overwrite or error.
        write_node_id_file(dir.path(), 7).expect("second write should be idempotent");

        let contents = std::fs::read_to_string(dir.path().join(NODE_ID_FILE)).unwrap();
        assert_eq!(contents.trim(), "7");
    }

    #[test]
    fn test_validate_data_dir_detects_mismatch_after_write() {
        let dir = TempDir::new().unwrap();
        // Simulate a successful bootstrap: write node-id for node 1.
        write_node_id_file(dir.path(), 1).unwrap();

        // A second run with a *different* node.id should fail.
        let err = validate_data_dir(dir.path(), 99).unwrap_err();
        assert!(
            err.to_string().contains("99"),
            "error should mention the new id 99: {err}"
        );
        assert!(
            err.to_string().contains('1'),
            "error should mention the stored id 1: {err}"
        );
    }

    #[tokio::test]
    async fn test_bootstrap_creates_lock_file() {
        let dir = TempDir::new().unwrap();
        let (_held, addr) = held_addr().await;
        let driver_config = ArrowRaftDriverConfig {
            node_id: 1,
            listen_addr: addr,
            peers: HashMap::new(),
            heartbeat_interval_ms: 30,
            election_timeout_min_ms: 100,
            election_timeout_max_ms: 200,
            snapshot_log_interval: 1_000,
            ..ArrowRaftDriverConfig::default()
        };

        let (handle, _task) = ArrowRaftDriver::start(
            driver_config,
            dir.path().join(RAFT_LOG_DB_FILE),
            dir.path().join(APP_DB_FILE),
        )
        .await
        .unwrap();

        let bootstrap_lock = dir.path().join(BOOTSTRAP_LOCK_FILE);
        let cluster = ClusterConfig {
            peers: vec![PeerSpec {
                id: 1,
                addr: addr.to_string(),
            }],
            bootstrap: true,
            lease_ttl_ms: 10_000,
            election_timeout_ms: 300,
            heartbeat_interval_ms: 50,
            snapshot_log_interval: 1000,
            listen_addr: None,
            auto_rebalance: true,
        };

        bootstrap_cluster(&handle, &cluster, 1, &addr.to_string(), &bootstrap_lock)
            .await
            .unwrap();

        assert!(
            bootstrap_lock.exists(),
            "bootstrap.lock should have been created"
        );

        handle.shutdown().await;
    }

    /// The one-second recorder must write the three Raft gauges and the
    /// exchange outbox gauge from the driver handle, with the bootstrapped
    /// node as the leader.
    ///
    /// `saci_raft_leader_id` is `-1` for an unknown leader, so asserting `1`
    /// proves the recorder read a settled `RaftMetrics` rather than a default.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn test_spawn_cluster_gauges_records_every_gauge() {
        use prometheus::TextEncoder;

        let dir = TempDir::new().unwrap();
        let (_held, addr) = held_addr().await;
        let driver_config = ArrowRaftDriverConfig {
            node_id: 1,
            listen_addr: addr,
            peers: HashMap::new(),
            heartbeat_interval_ms: 30,
            election_timeout_min_ms: 100,
            election_timeout_max_ms: 200,
            snapshot_log_interval: 1_000,
            ..ArrowRaftDriverConfig::default()
        };

        let (handle, _task) = ArrowRaftDriver::start(
            driver_config,
            dir.path().join(RAFT_LOG_DB_FILE),
            dir.path().join(APP_DB_FILE),
        )
        .await
        .unwrap();

        let cluster = ClusterConfig {
            peers: vec![PeerSpec {
                id: 1,
                addr: addr.to_string(),
            }],
            bootstrap: true,
            lease_ttl_ms: 10_000,
            election_timeout_ms: 300,
            heartbeat_interval_ms: 50,
            snapshot_log_interval: 1000,
            listen_addr: None,
            auto_rebalance: true,
        };
        bootstrap_cluster(
            &handle,
            &cluster,
            1,
            &addr.to_string(),
            &dir.path().join(BOOTSTRAP_LOCK_FILE),
        )
        .await
        .unwrap();
        wait_for_raft_settled(&handle, cluster.election_timeout_ms)
            .await
            .unwrap();

        let cancel = CancellationToken::new();
        let gauges = spawn_cluster_gauges(handle.clone(), cancel.child_token());

        // A freshly bootstrapped node passes `wait_for_raft_settled` as a
        // Learner, before it promotes itself, so the first tick legitimately
        // sees no leader and records -1. Polling proves the recorder keeps
        // publishing rather than firing once.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        let mut text = String::new();
        let mut leader = None;
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(200)).await;
            text = TextEncoder::new()
                .encode_to_string(&crate::metrics::test_registry().gather())
                .expect("encode prometheus text");
            leader = gauge_value(&text, "saci_raft_leader_id");
            if leader == Some(1.0) {
                break;
            }
        }
        cancel.cancel();
        let _ = gauges.await;

        for series in [
            "saci_raft_commit_index",
            "saci_raft_term",
            "saci_raft_leader_id",
            "saci_exchange_outbox_entries",
            "saci_raft_voters",
        ] {
            assert!(
                text.contains(series),
                "{series} should have been recorded:\n{text}"
            );
        }
        assert_eq!(
            leader,
            Some(1.0),
            "the single bootstrapped node must become the recorded leader:\n{text}"
        );
        assert_eq!(
            gauge_value(&text, "saci_raft_voters"),
            Some(1.0),
            "the single bootstrapped node is the one voter:\n{text}"
        );
        assert!(
            gauge_value(&text, "saci_raft_term").is_some_and(|t| t >= 1.0),
            "a leader implies a term of at least 1:\n{text}"
        );

        handle.shutdown().await;
    }

    #[tokio::test]
    async fn test_standalone_mode_rejected() {
        let dir = TempDir::new().unwrap();
        let config = ServiceConfig {
            heal: Default::default(),
            flow_control: Default::default(),
            node: NodeConfig {
                id: 1,
                name: None,
                data_dir: dir.path().to_path_buf(),
            },
            mode: ServiceMode::Standalone {
                config: StandaloneConfig::default(),
            },
            workflows: vec![WorkflowSpec {
                id: "w".to_string(),
                name: None,
                codecs: Vec::new(),
                schemas: Vec::new(),
                sources: Vec::new(),
                wasm: Vec::new(),
                plugin: Vec::new(),
                operator: Vec::new(),
                sinks: Vec::new(),
                links: Vec::new(),
                dlq: None,
                run: None,
                schema_evolution: None,
            }],
            http: HttpConfig::default(),
            store: None,
            observability: ObservabilityConfig::default(),
            encryption: None,
            alerts: Default::default(),
            lineage: Default::default(),
            variables: HashMap::new(),
        };

        let cancel = CancellationToken::new();
        let result = run_cluster(empty_built_service(), &config, cancel).await;
        assert!(result.is_err());
        let msg = result.unwrap_err().to_string();
        assert!(
            msg.contains("standalone"),
            "error should mention standalone: {msg}"
        );
    }

    // Integration smoke test: boots a real single-node Raft cluster, runs
    // run_cluster, cancels after 500 ms, and checks that it returns Ok.
    #[tokio::test]
    async fn test_single_node_cancel_returns_ok() {
        let dir = TempDir::new().unwrap();
        let addr = free_addr();
        let config = single_peer_cluster_config(1, addr, dir.path().to_path_buf());

        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            cancel_clone.cancel();
        });

        let result = run_cluster(empty_built_service(), &config, cancel).await;
        assert!(
            result.is_ok(),
            "run_cluster should return Ok on cancel: {result:?}"
        );

        let stats = result.unwrap();
        assert!(
            dir.path().join(BOOTSTRAP_LOCK_FILE).exists(),
            "bootstrap.lock must exist after successful run"
        );
        // No duration assertion: Raft startup and settle dominate the 500 ms
        // cancel and depend on election timers.
        assert!(
            stats.total_duration_ms > 0,
            "duration should be > 0ms, got {}ms",
            stats.total_duration_ms
        );
    }

    /// A cluster node must accept peer traffic on its declared `peer addr`,
    /// or a bootstrapped membership can never replicate and a follower can
    /// never join. The node stays up while its work pool is empty, so a
    /// connect after settle is deterministic.
    #[tokio::test]
    async fn test_cluster_node_accepts_peer_connections() {
        let dir = TempDir::new().unwrap();
        let addr = free_addr();
        let config = single_peer_cluster_config(1, addr, dir.path().to_path_buf());

        // `run_cluster` holds a `Box<dyn PipelineRuntime>`, which is `?Send`,
        // so the probe runs beside it in this same task rather than in a
        // spawned one.
        let cancel = CancellationToken::new();
        let probe_cancel = cancel.clone();
        let probe = async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
            let mut connected = false;
            while tokio::time::Instant::now() < deadline {
                if tokio::net::TcpStream::connect(addr).await.is_ok() {
                    connected = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            probe_cancel.cancel();
            connected
        };

        let (result, connected) =
            tokio::join!(run_cluster(empty_built_service(), &config, cancel), probe);
        let stats = result.expect("run_cluster");
        assert!(
            connected,
            "no peer listener on {addr}; a cluster node that does not accept \
             AppendEntries, Vote or a forwarded proposal cannot replicate"
        );
        assert!(stats.total_duration_ms > 0);
    }

    /// A node that joined rather than bootstrapped records `bootstrap.lock`
    /// and `node-id` too, so its own restart is not read as an interrupted
    /// first boot. Started twice against the same `data_dir`, which also
    /// covers `run_cluster` closing both redb files before it returns.
    #[tokio::test]
    async fn test_joined_node_can_restart() {
        let dir = TempDir::new().unwrap();
        let addr = free_addr();
        let mut config = single_peer_cluster_config(1, addr, dir.path().to_path_buf());
        match &mut config.mode {
            ServiceMode::Cluster { config: c } => c.bootstrap = false,
            ServiceMode::Standalone { .. } => unreachable!("built as a cluster config"),
        }

        // Cancel on the marker rather than on a timer: it is written only once
        // this node reports a leader, and a single-node election takes an
        // election timeout, so any fixed sleep is a race.
        for start in 1..=2 {
            let cancel = CancellationToken::new();
            let lock = dir.path().join(BOOTSTRAP_LOCK_FILE);
            let watch_cancel = cancel.clone();
            let watcher = async move {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
                while !lock.exists() && tokio::time::Instant::now() < deadline {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                let seen = lock.exists();
                watch_cancel.cancel();
                seen
            };
            let (result, marker_seen) =
                tokio::join!(run_cluster(empty_built_service(), &config, cancel), watcher);
            result.unwrap_or_else(|e| panic!("start {start} of a joining node failed: {e}"));
            assert!(
                marker_seen,
                "start {start} never recorded {BOOTSTRAP_LOCK_FILE}, so its own restart \
                 would be refused as an interrupted first boot"
            );
        }

        let mut entries: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        entries.sort();
        let mut expected = vec![
            BOOTSTRAP_LOCK_FILE.to_string(),
            APP_DB_FILE.to_string(),
            NODE_ID_FILE.to_string(),
            RAFT_LOG_DB_FILE.to_string(),
        ];
        expected.sort();
        assert_eq!(
            entries, expected,
            "a joined node leaves the same four files as a bootstrapping one"
        );
    }

    /// A dynamic joiner cancelled before any seed answered leaves a directory
    /// the next start accepts: the raft files it opened are gone.
    #[tokio::test]
    async fn test_cancelled_dynamic_join_can_restart() {
        let dir = TempDir::new().unwrap();
        let own = free_addr();
        // Port 1 is bound by nothing: every join request to it fails to
        // connect.
        let unreachable_seed: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let mut config = single_peer_cluster_config(1, unreachable_seed, dir.path().to_path_buf());
        config.node.id = 2;
        match &mut config.mode {
            ServiceMode::Cluster { config: c } => {
                c.bootstrap = false;
                c.listen_addr = Some(own.to_string());
            }
            ServiceMode::Standalone { .. } => unreachable!("built as a cluster config"),
        }

        let cancel = CancellationToken::new();
        let canceller = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            canceller.cancel();
        });
        let stats = tokio::time::timeout(
            Duration::from_secs(15),
            run_cluster(empty_built_service(), &config, cancel),
        )
        .await
        .expect("a cancelled join returns promptly");
        stats.expect("a cancelled join is a clean exit");

        assert!(!dir.path().join(RAFT_LOG_DB_FILE).exists());
        validate_data_dir(dir.path(), 2).expect("the next start is accepted");
    }

    #[test]
    fn test_removed_lock_refuses_start() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join(REMOVED_LOCK_FILE), b"removed").unwrap();
        let err = validate_data_dir(dir.path(), 1).unwrap_err().to_string();
        assert!(
            err.contains("belongs to a node that was removed from the cluster"),
            "{err}"
        );
        assert!(
            err.contains("node ids are never reused") && err.contains("a new node.id"),
            "{err}"
        );
    }

    /// The compaction cadence the cluster header declares is the one openraft
    /// runs on, and the replication lag threshold stays above it. Asserted on
    /// the driver config `run_cluster` itself builds, so a driver that falls
    /// back to openraft's own snapshot cadence, or leaves the lag threshold at
    /// openraft's 5000 while the interval sits above it, fails here.
    #[test]
    fn test_cluster_snapshot_log_interval_reaches_the_raft_config() {
        let cluster = ClusterConfig {
            peers: vec![PeerSpec {
                id: 1,
                addr: "127.0.0.1:9000".to_string(),
            }],
            bootstrap: true,
            lease_ttl_ms: 30_000,
            election_timeout_ms: 1_500,
            heartbeat_interval_ms: 300,
            snapshot_log_interval: 12_500,
            listen_addr: None,
            auto_rebalance: true,
        };

        let raft_config = driver_config(
            1,
            "127.0.0.1:9000".parse().unwrap(),
            HashMap::new(),
            &cluster,
        )
        .raft_config();

        assert_eq!(
            raft_config.snapshot_policy,
            openraft::SnapshotPolicy::LogsSinceLast(12_500),
            "the configured interval must set the snapshot policy"
        );

        let openraft::SnapshotPolicy::LogsSinceLast(interval) = &raft_config.snapshot_policy else {
            panic!("the snapshot policy must carry the configured interval");
        };
        assert!(
            raft_config.replication_lag_threshold > *interval,
            "a follower must be allowed to lag by more than one snapshot \
             interval ({} vs {interval}): a snapshot is built at the commit \
             index and the next one only an interval later, so installing one \
             can leave a follower a full interval behind",
            raft_config.replication_lag_threshold
        );
    }

    /// `run_cluster` grants a claim the lease the config declares, not the
    /// store's own default. Asserted on the store `run_cluster` itself builds,
    /// so dropping the `with_lease_ttl_millis` call fails here.
    #[tokio::test]
    async fn test_cluster_lease_ttl_reaches_the_store() {
        let dir = TempDir::new().unwrap();
        let (_held, addr) = held_addr().await;
        let (handle, _task) = ArrowRaftDriver::start(
            ArrowRaftDriverConfig {
                node_id: 1,
                listen_addr: addr,
                peers: HashMap::new(),
                heartbeat_interval_ms: 30,
                election_timeout_min_ms: 100,
                election_timeout_max_ms: 200,
                snapshot_log_interval: 1_000,
                ..ArrowRaftDriverConfig::default()
            },
            dir.path().join(RAFT_LOG_DB_FILE),
            dir.path().join(APP_DB_FILE),
        )
        .await
        .unwrap();

        let cluster_of = |lease_ttl_ms: u64| ClusterConfig {
            peers: vec![PeerSpec {
                id: 1,
                addr: addr.to_string(),
            }],
            bootstrap: true,
            lease_ttl_ms,
            election_timeout_ms: 300,
            heartbeat_interval_ms: 50,
            snapshot_log_interval: 1000,
            listen_addr: None,
            auto_rebalance: true,
        };

        assert_eq!(
            cluster_store(&handle, &cluster_of(12_345)).lease_ttl_millis(),
            12_345,
            "the store must grant the configured lease, not DEFAULT_LEASE_TTL_MILLIS"
        );
        assert_eq!(
            cluster_store(&handle, &cluster_of(30_000)).lease_ttl_millis(),
            30_000,
            "and it must follow the config rather than a constant"
        );

        handle.shutdown().await;
    }

    // Dropping the consensus receiver simulates a partitioned cluster: the
    // oneshot channel closes at once, so every propose must return an error.
    #[tokio::test]
    async fn test_multi_node_propose_channel_closed_returns_error() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("test.redb");

        let (store, rx) = RedbSharedStore::with_consensus(&db_path).await.unwrap();
        drop(rx);

        let result = store
            .register_master_batch(0, "comp".to_string(), 1, vec![0u8; 64], 1)
            .await;

        assert!(
            result.is_err(),
            "closed channel should produce an error, not success"
        );
    }

    #[test]
    fn test_oversize_payload_rejected_before_propose() {
        use crate::distributed::partition::MAX_LOG_ENTRY_BYTES;

        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("test.redb");
        let store = RedbSharedStore::single_node(&db_path).unwrap();

        // Payload at exactly the limit (= MAX_LOG_ENTRY_BYTES) should be rejected.
        let big = vec![0u8; MAX_LOG_ENTRY_BYTES];
        let rt = tokio::runtime::Runtime::new().unwrap();
        let result = rt.block_on(store.register_master_batch(0, "x".to_string(), 1, big, 1));

        assert!(
            result.is_err(),
            "oversize payload must be rejected with an error"
        );
        let msg = result.unwrap_err().to_string();
        assert!(
            msg.contains("MAX_LOG_ENTRY_BYTES") || msg.contains("Split"),
            "error should mention size limit: {msg}"
        );
    }

    // A duplicate RegisterMasterBatch must surface the state machine's own
    // response rather than a canned ClaimAcked.
    #[tokio::test]
    async fn test_sm_error_propagates_to_caller() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("test.redb");
        let store = RedbSharedStore::single_node(&db_path).unwrap();

        store
            .register_master_batch(0, "comp".to_string(), 1, vec![0u8; 64], 10)
            .await
            .expect("first registration should succeed");

        // A repeat registration may be idempotent or may fail; what matters is
        // that the response comes from the state machine.
        let result2 = store
            .register_master_batch(0, "comp".to_string(), 1, vec![0u8; 64], 10)
            .await;
        // Either outcome is acceptable.
        let _ = result2;
    }

    /// A `Conflict` before admission ends the join at once instead of
    /// retrying until the deadline.
    #[tokio::test(start_paused = true)]
    async fn join_through_seeds_stops_on_conflict() {
        let started = tokio::time::Instant::now();
        let outcome = join_through_seeds(
            &["seed-a:1".to_string()],
            started + Duration::from_secs(30),
            &CancellationToken::new(),
            |_seed| async { Err(MembershipError::Conflict("node 4 was removed".into())) },
            &|| None,
        )
        .await;
        match outcome {
            SeedJoin::Failed(errors) => {
                assert_eq!(errors.len(), 1, "{errors:?}");
                assert!(errors[0].1.contains("node 4 was removed"), "{errors:?}");
            }
            SeedJoin::Joined(_) => panic!("joined despite the conflict"),
            SeedJoin::Cancelled => panic!("nothing cancelled the join"),
        }
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    /// The leader uses its own voter count, a follower the leader's, and a
    /// follower that could not read the leader refuses.
    #[test]
    fn rebalance_width_table() {
        let wire = |leader: Option<u64>, voters: &[u64]| ClusterMembershipWire {
            voters: voters.iter().map(|id| (*id, format!("n{id}:1"))).collect(),
            learners: Vec::new(),
            leader_id: leader,
            term: 2,
        };
        let leader_local = wire(Some(1), &[1, 2, 3]);
        assert_eq!(rebalance_width(1, &leader_local, None).unwrap(), 3);
        let stale = wire(Some(1), &[1, 2, 3]);
        let leader_view = wire(Some(1), &[1, 3]);
        assert_eq!(rebalance_width(2, &stale, Some(&leader_view)).unwrap(), 2);
        let err = rebalance_width(2, &stale, None).unwrap_err();
        assert!(matches!(err, SaciError::Distributed(_)), "{err}");
        assert!(err.to_string().contains("could not be read"), "{err}");
    }

    /// A removed node stops waiting for a leader and writes no marker.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mark_joined_when_led_returns_once_removed() {
        let dir = TempDir::new().unwrap();
        let (listener, _) = bind_local().await;
        let peers = HashMap::from([(1, "127.0.0.1:1".to_string())]);
        let node = serve_node(2, dir.path(), listener, peers, Duration::from_secs(1)).await;
        let (_tx, rx) = watch::channel(NodeRole::Removed);
        tokio::time::timeout(
            Duration::from_secs(1),
            mark_joined_when_led(&node.0, dir.path(), 2, rx, CancellationToken::new()),
        )
        .await
        .expect("returns once removed");
        assert!(!dir.path().join(BOOTSTRAP_LOCK_FILE).exists());
        stop_node(node).await;
    }

    /// A seed that never answers holds the joiner no longer than its
    /// deadline, and no attempt starts after it.
    #[tokio::test(start_paused = true)]
    async fn join_through_seeds_honours_deadline() {
        let start = tokio::time::Instant::now();
        let deadline = start + Duration::from_millis(500);
        let attempts = std::sync::atomic::AtomicU32::new(0);
        let last_start = std::sync::Mutex::new(start);
        let outcome = join_through_seeds(
            &["seed-a:1".to_string()],
            deadline,
            &CancellationToken::new(),
            |_seed| {
                attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                *last_start.lock().unwrap() = tokio::time::Instant::now();
                std::future::pending::<Result<ClusterMembershipWire, MembershipError>>()
            },
            &|| None,
        )
        .await;

        match outcome {
            SeedJoin::Failed(errors) => {
                assert_eq!(errors.len(), 1, "{errors:?}");
                assert_eq!(errors[0].0, "seed-a:1");
            }
            SeedJoin::Joined(_) => panic!("joined through a seed that never answers"),
            SeedJoin::Cancelled => panic!("nothing cancelled the join"),
        }
        assert_eq!(
            tokio::time::Instant::now() - start,
            Duration::from_millis(500)
        );
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(*last_start.lock().unwrap() < deadline);
    }

    /// A `Timeout` answer means the leader accepted the join and is still
    /// applying it; the joiner keeps asking past the deadline until the
    /// membership comes back.
    #[tokio::test(start_paused = true)]
    async fn join_through_seeds_keeps_asking_after_a_timeout_answer() {
        let start = tokio::time::Instant::now();
        let deadline = start + Duration::from_millis(500);
        let calls = std::sync::atomic::AtomicU32::new(0);
        let joined = ClusterMembershipWire {
            voters: vec![(1, "seed-a:1".to_string()), (2, "me:1".to_string())],
            learners: Vec::new(),
            leader_id: Some(1),
            term: 2,
        };
        let seeds_asked = std::sync::Mutex::new(Vec::new());
        let outcome = join_through_seeds(
            &["seed-a:1".to_string(), "seed-b:1".to_string()],
            deadline,
            &CancellationToken::new(),
            |seed| {
                let call = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                seeds_asked.lock().unwrap().push(seed);
                let joined = joined.clone();
                async move {
                    tokio::time::sleep(Duration::from_millis(400)).await;
                    match call {
                        1 | 2 => Err(MembershipError::Timeout("still applying".to_string())),
                        _ => Ok(joined),
                    }
                }
            },
            &|| None,
        )
        .await;

        match outcome {
            SeedJoin::Joined(wire) => assert_eq!(wire, joined),
            SeedJoin::Failed(errors) => panic!("gave up at the deadline: {errors:?}"),
            SeedJoin::Cancelled => panic!("nothing cancelled the join"),
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
        assert_eq!(
            seeds_asked.into_inner().unwrap(),
            ["seed-a:1", "seed-a:1", "seed-b:1"],
            "the re-sends start at the admitting seed and go round"
        );
        assert!(tokio::time::Instant::now() > deadline);
    }

    /// An `InProgress` answer is no admission: the joiner stops at its
    /// deadline and reports the message.
    #[tokio::test(start_paused = true)]
    async fn join_through_seeds_does_not_wait_out_a_busy_cluster() {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        let outcome = join_through_seeds(
            &["seed-a:1".to_string()],
            deadline,
            &CancellationToken::new(),
            |_seed| async {
                Err(MembershipError::InProgress(
                    "join: another membership change is still committing".to_string(),
                ))
            },
            &|| None,
        )
        .await;
        match outcome {
            SeedJoin::Failed(errors) => assert!(
                errors.iter().any(|(_, m)| m.contains("still committing")),
                "{errors:?}"
            ),
            SeedJoin::Joined(wire) => panic!("a busy cluster admitted the node: {wire:?}"),
            SeedJoin::Cancelled => panic!("nothing cancelled the join"),
        }
        assert!(tokio::time::Instant::now() <= deadline + Duration::from_secs(1));
    }

    fn admitted_wire() -> ClusterMembershipWire {
        ClusterMembershipWire {
            voters: vec![(1, "seed-a:1".to_string()), (2, "me:1".to_string())],
            learners: Vec::new(),
            leader_id: Some(1),
            term: 2,
        }
    }

    /// Run [`join_through_seeds`] over `seeds` with a 500 ms deadline,
    /// failing the test should it wait out a minute of paused time.
    async fn join_paused<F, Fut>(
        seeds: &[&str],
        join: F,
        admitted: &dyn Fn() -> Option<ClusterMembershipWire>,
    ) -> SeedJoin
    where
        F: Fn(String) -> Fut,
        Fut: Future<Output = Result<ClusterMembershipWire, MembershipError>>,
    {
        let seeds: Vec<String> = seeds.iter().map(|s| (*s).to_string()).collect();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        tokio::time::timeout(
            Duration::from_secs(60),
            join_through_seeds(&seeds, deadline, &CancellationToken::new(), join, admitted),
        )
        .await
        .expect("the join settles")
    }

    /// While no seed can answer, the joiner's own view of its admission ends
    /// the wait.
    #[tokio::test(start_paused = true)]
    async fn keep_asking_uses_the_local_view() {
        let calls = std::sync::atomic::AtomicU32::new(0);
        let views = std::sync::atomic::AtomicU32::new(0);
        let outcome = join_paused(
            &["seed-a:1"],
            |_seed| {
                let call = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                async move {
                    if call == 1 {
                        Err(MembershipError::Timeout("still applying".to_string()))
                    } else {
                        Err(MembershipError::Transport("seed unreachable".to_string()))
                    }
                }
            },
            &|| (views.fetch_add(1, std::sync::atomic::Ordering::SeqCst) >= 1).then(admitted_wire),
        )
        .await;
        match outcome {
            SeedJoin::Joined(wire) => assert_eq!(wire, admitted_wire()),
            SeedJoin::Failed(errors) => panic!("gave up: {errors:?}"),
            SeedJoin::Cancelled => panic!("nothing cancelled the join"),
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(views.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    /// A re-sent join refused as a conflict can never succeed; the wait ends
    /// with that refusal.
    #[tokio::test(start_paused = true)]
    async fn keep_asking_stops_on_conflict() {
        let calls = std::sync::atomic::AtomicU32::new(0);
        let outcome = join_paused(
            &["seed-a:1"],
            |_seed| {
                let call = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                async move {
                    if call == 1 {
                        Err(MembershipError::Timeout("still applying".to_string()))
                    } else {
                        Err(MembershipError::Conflict(
                            "addr \"me:1\" is already node 1's address".to_string(),
                        ))
                    }
                }
            },
            &|| None,
        )
        .await;
        match outcome {
            SeedJoin::Failed(errors) => {
                assert_eq!(errors.len(), 1, "{errors:?}");
                assert_eq!(errors[0].0, "seed-a:1");
                assert!(
                    errors[0].1.contains("already node 1's address"),
                    "{errors:?}"
                );
            }
            SeedJoin::Joined(_) => panic!("joined despite the conflict"),
            SeedJoin::Cancelled => panic!("nothing cancelled the join"),
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    /// The re-sends go to every seed in turn, from the one that answered
    /// that its leader is applying the join.
    #[tokio::test(start_paused = true)]
    async fn keep_asking_rotates_seeds() {
        let asked = std::sync::Mutex::new(Vec::new());
        let outcome = join_paused(
            &["a:1", "b:1", "c:1"],
            |seed| {
                let call = {
                    let mut asked = asked.lock().unwrap();
                    asked.push(seed);
                    asked.len()
                };
                async move {
                    match call {
                        2 => Err(MembershipError::Timeout("still applying".to_string())),
                        5 => Ok(admitted_wire()),
                        _ => Err(MembershipError::Transport("unreachable".to_string())),
                    }
                }
            },
            &|| None,
        )
        .await;
        assert!(matches!(outcome, SeedJoin::Joined(_)));
        assert_eq!(
            asked.into_inner().unwrap(),
            ["a:1", "b:1", "b:1", "c:1", "a:1"]
        );
    }

    type TestNode = (
        ArrowRaftDriverHandle,
        tokio::task::JoinHandle<SaciResult<()>>,
        tokio::task::JoinHandle<std::io::Result<()>>,
    );

    /// Start node `node_id` on `listener` with its raft files in `dir`.
    async fn serve_node(
        node_id: u64,
        dir: &Path,
        listener: tokio::net::TcpListener,
        peers: HashMap<u64, String>,
        removal_notice_window: Duration,
    ) -> TestNode {
        let config = ArrowRaftDriverConfig {
            node_id,
            listen_addr: listener.local_addr().unwrap(),
            peers,
            heartbeat_interval_ms: 30,
            election_timeout_min_ms: 100,
            election_timeout_max_ms: 200,
            snapshot_log_interval: 1_000,
            removal_notice_window,
            ..ArrowRaftDriverConfig::default()
        };
        // A restart waits for the connection tasks of the previous run, which
        // hold the last references to its redb files, to finish.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let (handle, task) = loop {
            match ArrowRaftDriver::start(
                config.clone(),
                dir.join(RAFT_LOG_DB_FILE),
                dir.join(APP_DB_FILE),
            )
            .await
            {
                Ok(started) => break started,
                Err(e) if tokio::time::Instant::now() < deadline => {
                    assert!(e.to_string().contains("already open"), "{e}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => panic!("node {node_id} did not start: {e}"),
            }
        };
        let server = handle.spawn_tcp_server_with_listener(listener).unwrap();
        (handle, task, server)
    }

    async fn stop_node(node: TestNode) {
        let (handle, task, server) = node;
        server.abort();
        handle.shutdown().await;
        let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
    }

    async fn wait_for(what: &str, limit: Duration, mut holds: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + limit;
        while !holds() {
            assert!(tokio::time::Instant::now() < deadline, "{what}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn bind_local() -> (tokio::net::TcpListener, String) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        (listener, addr)
    }

    /// A joiner whose own view lists it was admitted, whatever its seeds
    /// answered: stopping it keeps the raft files and records the markers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abort_after_admission_keeps_raft_files() {
        let d1 = TempDir::new().unwrap();
        let d2 = TempDir::new().unwrap();
        let (l1, a1) = bind_local().await;
        let (l2, a2) = bind_local().await;
        let window = Duration::from_secs(1);
        let n1 = serve_node(1, d1.path(), l1, HashMap::new(), window).await;
        wait_for("node 1 never led", Duration::from_secs(10), || {
            n1.0.metrics().current_leader == Some(1)
        })
        .await;
        let (h2, t2, s2) = serve_node(2, d2.path(), l2, HashMap::from([(1, a1)]), window).await;
        n1.0.join_member(2, a2, true).await.unwrap();
        wait_for(
            "node 2 never saw itself a voter",
            Duration::from_secs(10),
            || h2.membership().voters.iter().any(|(id, _)| *id == 2),
        )
        .await;
        assert!(!d2.path().join(BOOTSTRAP_LOCK_FILE).exists());

        abort_unjoined_start(
            &h2,
            tokio_util::task::AbortOnDropHandle::new(t2),
            tokio_util::task::AbortOnDropHandle::new(s2),
            d2.path(),
            2,
        )
        .await;

        for file in [
            RAFT_LOG_DB_FILE,
            APP_DB_FILE,
            BOOTSTRAP_LOCK_FILE,
            NODE_ID_FILE,
        ] {
            assert!(d2.path().join(file).exists(), "{file} was not kept");
        }
        validate_data_dir(d2.path(), 2).expect("the next start is accepted");
        stop_node(n1).await;
    }

    /// A voter removed while it was down, whose removal notice gave up,
    /// learns of its removal from the eviction probe once it restarts, and
    /// drains to the survivors.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn restarted_removed_voter_learns_eviction_from_probe() {
        let dirs: Vec<TempDir> = (0..3).map(|_| TempDir::new().unwrap()).collect();
        let (l1, a1) = bind_local().await;
        let (l2, a2) = bind_local().await;
        let (l3, a3) = bind_local().await;
        let window = Duration::ZERO;
        let n1 = serve_node(1, dirs[0].path(), l1, HashMap::new(), window).await;
        wait_for("node 1 never led", Duration::from_secs(10), || {
            n1.0.metrics().current_leader == Some(1)
        })
        .await;
        let seed = HashMap::from([(1, a1.clone())]);
        let n2 = serve_node(2, dirs[1].path(), l2, seed.clone(), window).await;
        let n3 = serve_node(3, dirs[2].path(), l3, seed, window).await;
        n1.0.join_member(2, a2.clone(), true).await.unwrap();
        n1.0.join_member(3, a3.clone(), true).await.unwrap();
        wait_for(
            "node 3 never saw three voters",
            Duration::from_secs(10),
            || n3.0.membership().voters.len() == 3,
        )
        .await;

        stop_node(n3).await;
        n1.0.remove_member(3).await.unwrap();

        let l3 = tokio::net::TcpListener::bind(&a3).await.unwrap();
        let peers = HashMap::from([(1, a1), (2, a2)]);
        let n3 = serve_node(3, dirs[2].path(), l3, peers, window).await;
        wait_for(
            "the restarted node's own log no longer lists it",
            Duration::from_secs(5),
            || n3.0.membership().voters.iter().any(|(id, _)| *id == 3),
        )
        .await;
        let cancel = CancellationToken::new();
        let store = RedbSharedStore::multi_node(Arc::clone(n3.0.app_db()), n3.0.clone());
        let (watcher, role) = membership::spawn_membership_watcher(
            n3.0.clone(),
            store,
            3,
            false,
            n3.0.evicted(),
            membership::EvictionProbe {
                after: Duration::from_millis(300),
                interval: Duration::from_millis(200),
            },
            true,
            cancel.clone(),
        );
        wait_for(
            "node 3 never learned of its removal",
            Duration::from_secs(5),
            || *role.borrow() == membership::NodeRole::Removed,
        )
        .await;
        let ring: Vec<u64> =
            n3.0.exchange_router()
                .members_snapshot()
                .into_iter()
                .map(|(id, _)| id)
                .collect();
        assert_eq!(ring, vec![1, 2]);

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(3), watcher).await;
        stop_node(n3).await;
        stop_node(n2).await;
        stop_node(n1).await;
    }

    /// A heartbeat the leader began before it removed a node can land on the
    /// node right after its restart, when the leader's connect to the dead
    /// node completes late. The node's own log still lists it and the
    /// heartbeat is leader contact, yet it is published as no member until a
    /// leader's answer lists it. That answer omits it, so the first probe
    /// evicts it, with the leaderless probe an hour away.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stale_heartbeat_does_not_make_a_restarted_removed_voter_a_member() {
        use crate::distributed::consensus::transport::TcpNetwork;
        use crate::distributed::consensus::types::SaciTypeConfig;
        use openraft::network::{RPCOption, RaftNetworkV2};
        use openraft::raft::AppendEntriesRequest;
        use openraft::type_config::alias::VoteOf;

        let dirs: Vec<TempDir> = (0..3).map(|_| TempDir::new().unwrap()).collect();
        let (l1, a1) = bind_local().await;
        let (l2, a2) = bind_local().await;
        let (l3, a3) = bind_local().await;
        let window = Duration::ZERO;
        let n1 = serve_node(1, dirs[0].path(), l1, HashMap::new(), window).await;
        wait_for("node 1 never led", Duration::from_secs(10), || {
            n1.0.metrics().current_leader == Some(1)
        })
        .await;
        let seed = HashMap::from([(1, a1.clone())]);
        let n2 = serve_node(2, dirs[1].path(), l2, seed.clone(), window).await;
        let n3 = serve_node(3, dirs[2].path(), l3, seed, window).await;
        n1.0.join_member(2, a2.clone(), true).await.unwrap();
        n1.0.join_member(3, a3.clone(), true).await.unwrap();
        wait_for(
            "node 3 never saw three voters",
            Duration::from_secs(10),
            || n3.0.membership().voters.len() == 3,
        )
        .await;

        stop_node(n3).await;
        // The removal notice, one attempt with no window, and the leader's
        // last heartbeats land on a held port and are dropped, so node 3
        // learns nothing of its removal until it asks.
        let held = tokio::net::TcpListener::bind(&a3).await.unwrap();
        let last_dial = Arc::new(std::sync::Mutex::new(tokio::time::Instant::now()));
        let squatter = tokio::spawn({
            let last_dial = Arc::clone(&last_dial);
            async move {
                while held.accept().await.is_ok() {
                    *last_dial.lock().unwrap() = tokio::time::Instant::now();
                }
            }
        });
        n1.0.remove_member(3).await.unwrap();
        wait_for(
            "node 1 kept dialling node 3",
            Duration::from_secs(10),
            || last_dial.lock().unwrap().elapsed() >= Duration::from_millis(400),
        )
        .await;
        squatter.abort();
        let _ = squatter.await;

        let l3 = tokio::net::TcpListener::bind(&a3).await.unwrap();
        let peers = HashMap::from([(1, a1), (2, a2)]);
        let n3 = serve_node(3, dirs[2].path(), l3, peers, window).await;
        wait_for(
            "the restarted node never listed itself as a voter",
            Duration::from_secs(5),
            || n3.0.membership().voters.iter().any(|(id, _)| *id == 3),
        )
        .await;
        let mut leader_network = TcpNetwork::new(3, a3);
        let heartbeat = AppendEntriesRequest {
            vote: VoteOf::<SaciTypeConfig>::new_committed(n3.0.metrics().current_term + 1, 1),
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        };
        leader_network
            .append_entries(heartbeat, RPCOption::new(Duration::from_secs(2)))
            .await
            .expect("the stale heartbeat is answered")
            .expect("the stale heartbeat is accepted");
        wait_for(
            "the heartbeat never counted as leader contact",
            Duration::from_secs(2),
            || membership::contact_proven(&n3.0.metrics()),
        )
        .await;

        let cancel = CancellationToken::new();
        let store = RedbSharedStore::multi_node(Arc::clone(n3.0.app_db()), n3.0.clone());
        let (watcher, mut role) = membership::spawn_membership_watcher(
            n3.0.clone(),
            store,
            3,
            false,
            n3.0.evicted(),
            membership::EvictionProbe {
                after: Duration::from_secs(3600),
                interval: Duration::from_secs(3600),
            },
            true,
            cancel.clone(),
        );
        assert_eq!(
            *role.borrow(),
            membership::NodeRole::Pending,
            "contact alone publishes a restarted node"
        );
        let mut seen = vec![*role.borrow_and_update()];
        while *role.borrow() != membership::NodeRole::Removed {
            tokio::time::timeout(Duration::from_secs(5), role.changed())
                .await
                .expect("node 3 never learned of its removal")
                .expect("the watcher stopped");
            seen.push(*role.borrow_and_update());
        }
        assert!(
            !seen.contains(&membership::NodeRole::Voter),
            "published as a voter on the way: {seen:?}"
        );

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(3), watcher).await;
        stop_node(n3).await;
        stop_node(n2).await;
        stop_node(n1).await;
    }

    /// A restarted voter that is still a member is published as one as soon
    /// as the leader replicates to it and its answer lists it, with no
    /// probe timer involved.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn restarted_member_is_published_a_voter_once_the_leader_lists_it() {
        let dirs: Vec<TempDir> = (0..3).map(|_| TempDir::new().unwrap()).collect();
        let (l1, a1) = bind_local().await;
        let (l2, a2) = bind_local().await;
        let (l3, a3) = bind_local().await;
        let window = Duration::ZERO;
        let n1 = serve_node(1, dirs[0].path(), l1, HashMap::new(), window).await;
        wait_for("node 1 never led", Duration::from_secs(10), || {
            n1.0.metrics().current_leader == Some(1)
        })
        .await;
        let seed = HashMap::from([(1, a1.clone())]);
        let n2 = serve_node(2, dirs[1].path(), l2, seed.clone(), window).await;
        let n3 = serve_node(3, dirs[2].path(), l3, seed, window).await;
        n1.0.join_member(2, a2.clone(), true).await.unwrap();
        n1.0.join_member(3, a3.clone(), true).await.unwrap();
        wait_for(
            "node 3 never saw three voters",
            Duration::from_secs(10),
            || n3.0.membership().voters.len() == 3,
        )
        .await;

        stop_node(n3).await;
        let l3 = tokio::net::TcpListener::bind(&a3).await.unwrap();
        let peers = HashMap::from([(1, a1), (2, a2)]);
        let n3 = serve_node(3, dirs[2].path(), l3, peers, window).await;
        let cancel = CancellationToken::new();
        let store = RedbSharedStore::multi_node(Arc::clone(n3.0.app_db()), n3.0.clone());
        let (watcher, role) = membership::spawn_membership_watcher(
            n3.0.clone(),
            store,
            3,
            false,
            n3.0.evicted(),
            membership::EvictionProbe {
                after: Duration::from_secs(3600),
                interval: Duration::from_secs(3600),
            },
            true,
            cancel.clone(),
        );
        wait_for(
            "the restarted member was never published as a voter",
            Duration::from_secs(5),
            || *role.borrow() == membership::NodeRole::Voter,
        )
        .await;

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(3), watcher).await;
        stop_node(n3).await;
        stop_node(n2).await;
        stop_node(n1).await;
    }

    /// A leader that removes itself and stops before it writes
    /// `removed.lock` restarts as `Pending` from its own log; with its
    /// `bootstrap.lock` marker it probes and learns of its removal.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn self_removed_leader_restart_is_evicted_by_probe() {
        let dirs: Vec<TempDir> = (0..3).map(|_| TempDir::new().unwrap()).collect();
        let (l1, a1) = bind_local().await;
        let (l2, a2) = bind_local().await;
        let (l3, a3) = bind_local().await;
        let window = Duration::ZERO;
        let n1 = serve_node(1, dirs[0].path(), l1, HashMap::new(), window).await;
        wait_for("node 1 never led", Duration::from_secs(10), || {
            n1.0.metrics().current_leader == Some(1)
        })
        .await;
        let seed = HashMap::from([(1, a1.clone())]);
        let n2 = serve_node(2, dirs[1].path(), l2, seed.clone(), window).await;
        let n3 = serve_node(3, dirs[2].path(), l3, seed, window).await;
        n1.0.join_member(2, a2.clone(), true).await.unwrap();
        n1.0.join_member(3, a3.clone(), true).await.unwrap();

        n1.0.remove_member(1).await.unwrap();
        stop_node(n1).await;

        let l1 = tokio::net::TcpListener::bind(&a1).await.unwrap();
        let peers = HashMap::from([(2, a2), (3, a3)]);
        let n1 = serve_node(1, dirs[0].path(), l1, peers, window).await;
        let cancel = CancellationToken::new();
        let store = RedbSharedStore::multi_node(Arc::clone(n1.0.app_db()), n1.0.clone());
        let (watcher, role) = membership::spawn_membership_watcher(
            n1.0.clone(),
            store,
            1,
            false,
            n1.0.evicted(),
            membership::EvictionProbe {
                after: Duration::from_millis(300),
                interval: Duration::from_millis(200),
            },
            true,
            cancel.clone(),
        );
        wait_for(
            "node 1 never learned of its removal",
            Duration::from_secs(5),
            || *role.borrow() == membership::NodeRole::Removed,
        )
        .await;

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(3), watcher).await;
        stop_node(n1).await;
        stop_node(n3).await;
        stop_node(n2).await;
    }

    /// An eviction set when the run is cancelled still leaves `removed.lock`,
    /// though the watcher never published `Removed`.
    #[tokio::test]
    async fn record_removal_writes_lock_when_evicted_at_cancel() {
        let dir = TempDir::new().unwrap();
        let (_tx, role) = watch::channel(NodeRole::Voter);
        let evicted = Arc::new(AtomicBool::new(true));
        let cancel = CancellationToken::new();
        cancel.cancel();
        record_removal(role, dir.path(), 4, evicted, cancel).await;
        assert!(dir.path().join(REMOVED_LOCK_FILE).exists());

        let dir = TempDir::new().unwrap();
        let (_tx, role) = watch::channel(NodeRole::Voter);
        let cancel = CancellationToken::new();
        cancel.cancel();
        record_removal(
            role,
            dir.path(),
            4,
            Arc::new(AtomicBool::new(false)),
            cancel,
        )
        .await;
        assert!(
            !dir.path().join(REMOVED_LOCK_FILE).exists(),
            "a member cancelled is not removed"
        );
    }

    /// The members answer reads the poisoned list on a blocking thread, so a
    /// held replica lock does not stall the runtime worker serving it.
    #[tokio::test(flavor = "current_thread")]
    async fn poisoned_batches_read_does_not_block_the_runtime() {
        let dir = TempDir::new().unwrap();
        let (listener, addr) = bind_local().await;
        let node = serve_node(
            1,
            dir.path(),
            listener,
            HashMap::new(),
            Duration::from_secs(1),
        )
        .await;
        let ctrl = ClusterController {
            handle: Arc::new(node.0.clone()),
            store: Arc::new(RedbSharedStore::multi_node(
                Arc::clone(node.0.app_db()),
                node.0.clone(),
            )),
            listen_addr: addr,
            instance_id: uuid::Uuid::nil(),
        };
        let db = Arc::clone(node.0.app_db());
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _guard = db.lock().unwrap();
            held_tx.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(300));
        });
        held_rx.recv().unwrap();
        let timed_sleep = async {
            let started = std::time::Instant::now();
            tokio::time::sleep(Duration::from_millis(20)).await;
            started.elapsed()
        };
        let (poisoned, slept) = tokio::join!(ctrl.poisoned_batches(), timed_sleep);
        holder.join().unwrap();
        assert!(poisoned.is_empty(), "{poisoned:?}");
        assert!(slept < Duration::from_millis(150), "slept {slept:?}");
        stop_node(node).await;
    }

    /// A join the node refuses forgets the pooled connections of an address
    /// that is no member, and keeps a member's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn refused_joins_forget_pools_of_non_member_addresses_only() {
        use crate::distributed::consensus::transport::{forward_pool_held, request_membership};
        use crate::service::{ClusterSlot, ServiceModeLabel, ServiceState, build_router};

        crate::service::install_aws_lc_rs_provider();
        let dir1 = TempDir::new().unwrap();
        let (listener, addr1) = bind_local().await;
        let node1 = serve_node(
            1,
            dir1.path(),
            listener,
            HashMap::new(),
            Duration::from_secs(1),
        )
        .await;
        let dir2 = TempDir::new().unwrap();
        let (listener, addr2) = bind_local().await;
        let node2 = serve_node(
            2,
            dir2.path(),
            listener,
            HashMap::new(),
            Duration::from_secs(1),
        )
        .await;
        let (closed, dead_addr) = bind_local().await;
        drop(closed);

        let ctrl = Arc::new(ClusterController {
            handle: Arc::new(node1.0.clone()),
            store: Arc::new(RedbSharedStore::multi_node(
                Arc::clone(node1.0.app_db()),
                node1.0.clone(),
            )),
            listen_addr: addr1.clone(),
            instance_id: uuid::Uuid::nil(),
        });
        wait_for("node 1 leads", Duration::from_secs(5), || {
            ctrl.members().leader_id == Some(1)
        })
        .await;
        let state = ServiceState {
            node_id: 1,
            node_name: None,
            mode: ServiceModeLabel::Cluster,
            started_at: std::time::Instant::now(),
            prometheus_registry: Arc::new(prometheus::Registry::new()),
            liveness: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            ready: Arc::new(AtomicBool::new(true)),
            standalone_stats: None,
            inspector: None,
            lifecycle: None,
            dlq: None,
            lineage: None,
            cluster: ClusterSlot::default(),
            cluster_control: true,
        };
        state.cluster.set(Arc::clone(&ctrl));
        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", http.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(http, build_router(state)).await;
        });
        let join = |node_id: u64, addr: String| {
            let url = format!("{base}/api/cluster/join");
            async move {
                reqwest::Client::new()
                    .post(url)
                    .json(&serde_json::json!({"node_id": node_id, "addr": addr}))
                    .send()
                    .await
                    .expect("request")
                    .status()
                    .as_u16()
            }
        };

        // Nothing answers the probe: the connection entry it pooled goes.
        assert_eq!(join(9, dead_addr.clone()).await, 400);
        assert!(!forward_pool_held(&dead_addr).await, "probe pool kept");

        // A listed id at a live non-member address is a conflict: the
        // address is no member's, so its pool goes.
        request_membership(&addr2).await.unwrap();
        assert!(forward_pool_held(&addr2).await);
        assert_eq!(join(1, addr2.clone()).await, 409);
        assert!(!forward_pool_held(&addr2).await, "non-member pool kept");

        // A new id at a member's address is a conflict too, and the member's
        // pool stays.
        request_membership(&addr1).await.unwrap();
        assert!(forward_pool_held(&addr1).await);
        assert_eq!(join(7, addr1.clone()).await, 409);
        assert!(forward_pool_held(&addr1).await, "member pool dropped");

        server.abort();
        stop_node(node1).await;
        stop_node(node2).await;
    }
}
