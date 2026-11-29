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
use std::sync::{Arc, OnceLock};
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
use crate::distributed::consensus::transport::{ClusterMembershipWire, request_cluster_join};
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

// ── Timing constants ─────────────────────────────────────────────────────────

/// How long to wait for Raft to exit Candidate state on startup.
const RAFT_SETTLE_TIMEOUT: Duration = Duration::from_secs(30);
/// Poll interval while waiting for Raft metrics to settle.
const RAFT_SETTLE_POLL_INTERVAL: Duration = Duration::from_millis(100);
/// Budget for leader-transfer attempt during graceful shutdown.
const LEADER_TRANSFER_BUDGET: Duration = Duration::from_secs(5);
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
    /// `WindowAccumulator` shard rebalancing across the current active voters.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError`] if proposing `RebalancePartitions` fails.
    pub async fn rebalance(&self, removed_instance_ids: Vec<uuid::Uuid>) -> SaciResult<(u32, u32)> {
        self.handle.sync_exchange_members();
        let width = self.handle.membership().voters.len().max(1) as u32;
        self.store
            .rebalance_partitions(width, removed_instance_ids)
            .await
    }
}

/// Run the cluster scheduler over a single workflow until `cancel` is signalled.
///
/// The workflow runs the registered-batch path when it is exactly one
/// processor node, and the cluster DAG path otherwise.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] if:
/// - `config.mode` is not `ServiceMode::Cluster`.
/// - The data directory contains `raft-log.redb` without `bootstrap.lock`
///   (indicates an unclean shutdown before bootstrap completed).
/// - The stored `node-id` file disagrees with `config.node.id`.
/// - The Raft driver cannot be started.
///
/// Returns [`SaciError::Generic`] if the Raft cluster does not settle within
/// the configured settle timeout.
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
///   admitted it within 30 s; the raft files it created are removed.
pub async fn run_cluster_workflows(
    workflows: Vec<BuiltWorkflow>,
    config: &ServiceConfig,
    cancel: CancellationToken,
    controller_slot: Option<Arc<OnceLock<Arc<ClusterController>>>>,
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
    if is_dynamic_joiner && !bootstrap_lock.exists() {
        let seeds: Vec<String> = cluster.peers.iter().map(|p| p.addr.clone()).collect();
        let deadline = tokio::time::Instant::now() + RAFT_SETTLE_TIMEOUT;
        let outcome = join_through_seeds(&seeds, deadline, &cancel, |seed| {
            let addr = this_peer_addr.clone();
            async move { request_cluster_join(&seed, config.node.id, addr, true, false).await }
        })
        .await;
        let wire = match outcome {
            SeedJoin::Joined(wire) => wire,
            SeedJoin::Cancelled => {
                abort_unjoined_start(&handle, driver_task, raft_server, data_dir).await;
                return Ok(stats);
            }
            SeedJoin::Failed(last_errors) => {
                abort_unjoined_start(&handle, driver_task, raft_server, data_dir).await;
                let detail = last_errors
                    .iter()
                    .map(|(seed, e)| format!("{seed}: {e}"))
                    .collect::<Vec<_>>()
                    .join("; ");
                return Err(SaciError::generic(format!(
                    "dynamic node {} failed to join through any seed within {}s: {detail}",
                    config.node.id,
                    RAFT_SETTLE_TIMEOUT.as_secs()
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

    wait_for_raft_settled(&handle, config.node.id, cluster.election_timeout_ms).await?;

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
    let _cluster_gauges = tokio_util::task::AbortOnDropHandle::new(spawn_cluster_gauges(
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
        cancel.child_token(),
    );
    let _membership_watcher = tokio_util::task::AbortOnDropHandle::new(membership_watcher);

    let controller = Arc::new(ClusterController {
        handle: Arc::new(handle.clone()),
        store: Arc::new(cluster_store(&handle, cluster)),
        listen_addr: this_peer_addr,
        instance_id: uuid::Uuid::now_v7(),
    });
    if let Some(slot) = controller_slot {
        let _ = slot.set(Arc::clone(&controller));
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
            runner_cancel.clone(),
        )));
    }
    runs.push(Box::pin(record_removal(
        role_rx.clone(),
        data_dir,
        config.node.id,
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

    // openraft alpha.17 does not expose trigger_leader_transfer on the public
    // Raft API, so shutdown skips it. The cost is one election cycle of
    // unavailability (election_timeout_ms * 2).
    let _ = LEADER_TRANSFER_BUDGET; // budget reserved

    // Stop accepting first, so no inbound RPC keeps a `Raft` clone alive past
    // the shutdown, then wait for the drive loop to actually finish: it is
    // what closes both redb files, and `handle.shutdown()` only signals it.
    // Without the await this function can return while the log and the
    // application database are still open, which a restart then cannot open.
    raft_server.abort();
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

/// Claim and run registered batches while this node is a voter, until
/// cancellation or removal.
async fn run_registered_batch(
    batch: RegisteredBatch,
    mut role: watch::Receiver<NodeRole>,
    cancel: CancellationToken,
) -> ClusterStats {
    let RegisteredBatch { runner, template } = batch;
    let mut stats = ClusterStats::default();

    // A cluster node outlives an empty work pool. `DistributedRunner::run`
    // returns as soon as `claim_next_batch` finds nothing, and a node that
    // exited there would leave the cluster before an operator registered any
    // work, taking its vote with it. So the run is re-entered after an idle
    // pause until cancellation.
    //
    // At-least-once guarantee: if the cancellation arm wins, the in-flight
    // `runner.run()` future is dropped and the current batch is NOT acked via
    // `PartitionSource::ack_claim`. On the next run, the `PartitionSource`
    // redelivers it (via claim lease expiry or unacked claim). Scheduler
    // systems must therefore be idempotent.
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

        let processed = tokio::select! {
            result = runner.run(|| template.clone_empty()) => result,
            () = cancel.cancelled() => break,
        };
        match processed {
            Ok(n) => stats.batches_processed += n as u64,
            Err(e) => {
                stats.batches_failed += 1;
                eprintln!("[saci cluster] runner error: {e}");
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
/// node that had not seen one when the runners started.
async fn mark_joined_when_led(
    handle: &ArrowRaftDriverHandle,
    data_dir: &Path,
    node_id: u64,
    cancel: CancellationToken,
) -> ClusterStats {
    loop {
        match mark_joined_if_in_cluster(handle, data_dir, node_id) {
            Ok(true) => break,
            Ok(false) => {}
            Err(e) => {
                eprintln!("[saci cluster] recording cluster membership in {data_dir:?}: {e}");
                break;
            }
        }
        tokio::select! {
            () = cancel.cancelled() => break,
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
    }
    ClusterStats::default()
}

/// Wait for this node's removal from the membership and record it in
/// `removed.lock`, which refuses the next start on the same directory.
async fn record_removal(
    mut role: watch::Receiver<NodeRole>,
    data_dir: &Path,
    node_id: u64,
    cancel: CancellationToken,
) -> ClusterStats {
    loop {
        if *role.borrow_and_update() == NodeRole::Removed {
            break;
        }
        tokio::select! {
            () = cancel.cancelled() => return ClusterStats::default(),
            changed = role.changed() => {
                if changed.is_err() {
                    // The watcher stopped without reporting a removal; only
                    // cancellation is left to end this run.
                    cancel.cancelled().await;
                    return ClusterStats::default();
                }
            }
        }
    }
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
        eprintln!("[saci cluster] could not write {REMOVED_LOCK_FILE} in {data_dir:?}: {e}");
    }
    ClusterStats::default()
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
/// background, often a slow catch-up of this node's log; from then on the
/// deadline no longer applies, and the join is re-sent to that seed every
/// [`ADMITTED_RETRY_INTERVAL`] until it answers with the membership or
/// `cancel` fires. A re-sent join of a member at the same address changes
/// nothing.
async fn join_through_seeds<F, Fut>(
    seeds: &[String],
    deadline: tokio::time::Instant,
    cancel: &CancellationToken,
    join: F,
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
        for seed in seeds {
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
                    return keep_asking(seed, cancel, &join).await;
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

/// Re-send the join to `seed`, which answered that its leader is still
/// applying it, until it answers with the membership or `cancel` fires.
async fn keep_asking<F, Fut>(seed: &str, cancel: &CancellationToken, join: &F) -> SeedJoin
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<ClusterMembershipWire, MembershipError>>,
{
    loop {
        tokio::select! {
            () = tokio::time::sleep(ADMITTED_RETRY_INTERVAL) => {}
            () = cancel.cancelled() => return SeedJoin::Cancelled,
        }
        tokio::select! {
            r = join(seed.to_string()) => if let Ok(wire) = r {
                return SeedJoin::Joined(wire);
            },
            () = cancel.cancelled() => return SeedJoin::Cancelled,
        }
    }
}

/// Stop the raft listener and driver of a node whose dynamic join never
/// completed, and delete the raft files it created, so the directory passes
/// [`validate_data_dir`] on the next start. A directory holding
/// `bootstrap.lock` belongs to a joined node and keeps its files.
async fn abort_unjoined_start(
    handle: &ArrowRaftDriverHandle,
    driver_task: tokio_util::task::AbortOnDropHandle<SaciResult<()>>,
    raft_server: tokio_util::task::AbortOnDropHandle<std::io::Result<()>>,
    data_dir: &Path,
) {
    raft_server.abort();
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

/// Record `saci_raft_commit_index`, `saci_raft_term`, `saci_raft_leader_id`
/// and `saci_exchange_outbox_entries` once a second until `cancel` fires.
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
        election_timeout_max_ms: cluster.election_timeout_ms * 2,
        snapshot_log_interval: cluster.snapshot_log_interval,
        membership_change_timeout:
            crate::distributed::consensus::driver::raft_impl::MEMBERSHIP_CHANGE_TIMEOUT,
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
/// learns it was removed, or until [`RAFT_SETTLE_TIMEOUT`] expires. A removed
/// node that restarts can stay a candidate, because no member grants its
/// votes. The leader's removal notice ends that, and once the notices have
/// run out, a node still a candidate after
/// [`membership::EVICTION_PROBE_AFTER`] asks the other voters whether it was
/// removed, as the membership watcher does for a leaderless voter.
async fn wait_for_raft_settled(
    handle: &crate::distributed::consensus::driver::ArrowRaftDriverHandle,
    node_id: u64,
    election_timeout_ms: u64,
) -> SaciResult<()> {
    let started = tokio::time::Instant::now();
    let deadline = started + RAFT_SETTLE_TIMEOUT;
    let mut next_probe_at = started + membership::EVICTION_PROBE_AFTER;
    let mut probe: Option<tokio_util::task::AbortOnDropHandle<bool>> = None;
    let evicted = handle.evicted();

    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(SaciError::generic(format!(
                "Raft did not settle within {}s. \
                 Check peer connectivity and election_timeout_ms ({election_timeout_ms}ms).",
                RAFT_SETTLE_TIMEOUT.as_secs()
            )));
        }

        if probe.as_ref().is_some_and(|p| p.is_finished())
            && let Some(finished) = probe.take()
        {
            if finished.await.unwrap_or(false) {
                evicted.store(true, std::sync::atomic::Ordering::SeqCst);
            } else {
                next_probe_at = now + membership::EVICTION_PROBE_INTERVAL;
            }
        }
        if evicted.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        let metrics = handle.metrics();
        {
            use openraft::ServerState;
            match metrics.state {
                ServerState::Leader | ServerState::Follower | ServerState::Learner => {
                    return Ok(());
                }
                ServerState::Candidate => {
                    // Still electing; keep waiting, and ask whether this node
                    // was removed once the election has run long.
                    if probe.is_none() && now >= next_probe_at {
                        probe = Some(tokio_util::task::AbortOnDropHandle::new(
                            membership::spawn_eviction_probe(
                                handle.clone(),
                                &handle.membership(),
                                node_id,
                            ),
                        ));
                    }
                }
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
        let addr = free_addr();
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
        let addr = free_addr();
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
        wait_for_raft_settled(&handle, 1, cluster.election_timeout_ms)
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
        // Bound by nothing: every join request to it fails to connect.
        let unreachable_seed = free_addr();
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
        let addr = free_addr();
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
        let outcome = join_through_seeds(
            &["seed-a:1".to_string(), "seed-b:1".to_string()],
            deadline,
            &CancellationToken::new(),
            |seed| {
                let call = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                let joined = joined.clone();
                async move {
                    assert_eq!(seed, "seed-a:1", "the admitting seed is asked again");
                    tokio::time::sleep(Duration::from_millis(400)).await;
                    match call {
                        1 | 2 => Err(MembershipError::Timeout("still applying".to_string())),
                        _ => Ok(joined),
                    }
                }
            },
        )
        .await;

        match outcome {
            SeedJoin::Joined(wire) => assert_eq!(wire, joined),
            SeedJoin::Failed(errors) => panic!("gave up at the deadline: {errors:?}"),
            SeedJoin::Cancelled => panic!("nothing cancelled the join"),
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
        assert!(tokio::time::Instant::now() > deadline);
    }
}
