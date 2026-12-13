//! One `source -> processor -> sink` workflow run on a cluster node.
//!
//! Every voter reads its own sources: a source is never shared between
//! nodes, so a `partition_by` link or an `exchange` operator is what moves
//! rows to the node that owns their key. A slice for another node goes into
//! the [`ExchangeRouter`] outbox and leaves through `flush_outbox`, which a
//! pass starts in the background whenever a target with queued slices is idle,
//! so a peer that does not answer holds up no pass and no other peer.
//!
//! Sources are polled by futures that own them, so a source blocked in
//! `next_batch` stalls neither the workflow's passes nor shutdown: the pass
//! loop keeps draining link inboxes, running processors and writing sinks
//! while a poll is outstanding. A source is armed only while the workflow's
//! outbox is empty, which is how an unreachable peer pauses the sources that
//! feed it instead of growing the outbox without bound.
//!
//! A node runs passes only while it is a voter. On cancellation, or once the
//! membership watcher reports it removed, the workflow stops arming sources,
//! refuses new peer envelopes, and runs drain passes until every inbox,
//! dataset, staged buffer, carried tail and outbox entry is gone or
//! [`DRAIN_BUDGET`] passes. Sources are finished only when everything
//! drained, so input a peer never received is read again on the next start,
//! or, on a removed node, which never starts again, only by whatever reads
//! its source share next.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use futures_util::FutureExt as _;
use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::ClusterStats;
use super::membership::NodeRole;
use crate::SaciResult;
use crate::dataset::Dataset;
use crate::distributed::exchange::ExchangeRouter;
use crate::inspector::Inspector;
use crate::io::Source;
use crate::operators::DistributedExchangeResource;
use crate::partition::PartitionMode;
use crate::service::builder::{BuiltNode, BuiltNodeKind, BuiltWorkflow, edge_selected};
use crate::service::config::CorruptRecordPolicy;
use crate::service::dlq::{DeadLetterQueue, ReplayCtx};
use crate::service::flow::{
    Carry, FlowAdjustment, FlowController, FlowOutcome, FlowPlan, FlowSample,
};
use crate::service::runner::{
    FlowEpisode, NodeRunKind, NodeState, Nodes, PassLog, finish_all_sources, flush_and_finish_all,
    log_flow_finish, log_flow_start, record_flow_decision, report_sink_backlog, whole_arrivals,
    write_staged,
};
use crate::service::standalone::WorkflowStats;

/// Outbox size past which a pass stops admitting source rows and stops
/// running the processors whose output can reach the exchange (see
/// [`ClusterDagWorkflow::feeds_exchange`]): those wait until peers took what
/// is queued. Rows headed to a sink, and processors whose output stays on the
/// node, still move, and a drain pass ignores the limit.
const OUTBOX_HIGH_WATER: usize = 64 * 1024 * 1024;

/// Longest a stopping workflow spends draining before it finishes its sinks.
const DRAIN_BUDGET: Duration = Duration::from_secs(10);

/// Delay before re-polling a source that reported no batch, the cadence
/// `RunMode::Continuous` uses.
const IDLE_SOURCE_BACKOFF: Duration = Duration::from_millis(100);

/// Delay before re-polling a source whose last poll failed.
const FAILED_SOURCE_BACKOFF: Duration = Duration::from_secs(1);

/// Longest an idle workflow waits before its next pass.
const IDLE_WAIT: Duration = Duration::from_millis(100);

/// What [`ClusterDagWorkflow::run`] needs from the node it runs on.
pub(crate) struct DagContext {
    /// This node's exchange router.
    pub(crate) router: Arc<ExchangeRouter>,
    /// This node's place in the membership, from the membership watcher.
    pub(crate) role: watch::Receiver<NodeRole>,
    /// Service cancellation.
    pub(crate) cancel: CancellationToken,
}

/// A source poll in flight: the future owns the source and hands it back.
type SourcePoll = Pin<
    Box<
        dyn Future<
                Output = (
                    usize,
                    Box<dyn Source>,
                    Option<SaciResult<Option<RecordBatch>>>,
                ),
            > + Send,
    >,
>;

/// One fresh arrival waiting for admission, with the per-row weight its
/// controller accounts it at.
struct Arrival {
    batch: RecordBatch,
    bytes_per_row: f64,
}

/// Live execution state for one DAG workflow in cluster mode.
pub(crate) struct ClusterDagWorkflow {
    workflow_id: Arc<str>,
    nodes: Nodes,
    states: Vec<NodeState>,
    dlq: Option<DeadLetterQueue>,
    wf_stats: WorkflowStats,
    workflow_metrics: crate::metrics::WorkflowMetrics,
    inspector: Option<Inspector>,
    controllers: Vec<Option<FlowController>>,
    flow_episodes: Vec<FlowEpisode>,
    whole_arrivals: Vec<bool>,
    carry: Vec<Option<Carry>>,
    arrivals: Vec<Option<Arrival>>,
    source_failed: Vec<bool>,
    backoff_until: Vec<Option<Instant>>,
    /// The `link:` stage of each outbound `partition_by` edge, by
    /// `[from][edge_idx]`.
    edge_stages: Vec<Vec<Option<String>>>,
    /// Every `partition_by` edge as `(from, edge_idx, stage)`.
    link_stages: Vec<(usize, usize, String)>,
    cluster_stats: ClusterStats,
    /// How long a stopping run drains; [`DRAIN_BUDGET`] outside tests.
    drain_budget: Duration,
    /// Outbox bytes past which a pass is gated; [`OUTBOX_HIGH_WATER`]
    /// outside tests.
    outbox_high_water: usize,
    /// Per node: a processor whose output can reach the exchange, through an
    /// outbound `partition_by` link, an `exchange`/`repartition`/`shuffle`
    /// operator, a native runtime (which may embed
    /// [`ExchangeSystem`](crate::operators::ExchangeSystem)), or a processor
    /// downstream that does. The high-water gate holds only these.
    feeds_exchange: Vec<bool>,
    /// Per node: a processor no link targets. It runs on every non-drain
    /// pass, starting from an empty dataset.
    entry_point: Vec<bool>,
    /// Per node: a processor whose runtime may reach the exchange through a
    /// [`DistributedExchangeResource`], a native runtime or an
    /// `exchange`/`repartition`/`shuffle` operator. The others, wasm, plugin
    /// and sql nodes, never read it.
    wants_exchange_resource: Vec<bool>,
    /// The outbox flushes a pass started in the background, one per idle due
    /// target at most, so a frozen peer holds up no pass and no other peer.
    flush_tasks: tokio::task::JoinSet<usize>,
    /// Never cancelled: the replay token of a pass with no interrupt.
    never: CancellationToken,
    /// Already cancelled: the replay token of a drain pass.
    stopped: CancellationToken,
    /// Rows and bytes each source had admitted in the pass under way, reset
    /// at its start.
    admitted_rows: Vec<u64>,
    admitted_bytes: Vec<u64>,
    /// Per node: a link drained rows into it in the pass under way, reset at
    /// its start. It differs from pass to pass, so it cannot be computed
    /// once for the DAG.
    inbound: Vec<bool>,
}

impl ClusterDagWorkflow {
    /// Take apart `built`, binding one flow controller per source.
    pub(crate) fn from_built(built: BuiltWorkflow) -> Self {
        let workflow_id: Arc<str> = Arc::from(built.workflow_id);
        let (feeds_exchange, entry_point, wants_exchange_resource) =
            exchange_feeders_and_entry_points(&built.nodes);
        let mut nodes = Nodes::from_built(built.nodes);
        for (i, policy) in nodes.on_corrupt.iter().enumerate() {
            if *policy != CorruptRecordPolicy::Fail
                && let Some(src) = nodes.sources[i].as_mut()
            {
                src.set_skip_corrupt(true);
            }
        }
        let n = nodes.ids.len();

        let mut edge_stages = Vec::with_capacity(n);
        let mut link_stages = Vec::new();
        for (from, edges) in nodes.downstream.iter().enumerate() {
            let stages: Vec<Option<String>> = edges
                .iter()
                .enumerate()
                .map(|(edge_idx, edge)| {
                    edge.partition_by.as_ref().map(|_| {
                        // Node ids, not indices: two nodes whose configs order
                        // the nodes differently still name the stage alike.
                        let stage = format!("link:{}:{}", nodes.ids[from], nodes.ids[edge.node]);
                        link_stages.push((from, edge_idx, stage.clone()));
                        stage
                    })
                })
                .collect();
            edge_stages.push(stages);
        }

        let flow: FlowPlan = built.flow;
        let controllers = (0..n)
            .map(|i| {
                (nodes.kinds[i] == NodeRunKind::Source).then(|| {
                    let settings = flow.for_source(&nodes.ids[i]);
                    let controller = FlowController::new(settings);
                    log_flow_start(&workflow_id, &nodes.ids[i], &settings, &controller);
                    controller
                })
            })
            .collect();
        let whole_arrivals = whole_arrivals(&nodes);
        let workflow_metrics = crate::metrics::instruments().workflow(&workflow_id);
        Self {
            workflow_id,
            nodes,
            states: (0..n).map(|_| NodeState::default()).collect(),
            dlq: built.dlq,
            wf_stats: WorkflowStats::default(),
            workflow_metrics,
            inspector: built.inspector,
            controllers,
            flow_episodes: vec![FlowEpisode::default(); n],
            whole_arrivals,
            carry: (0..n).map(|_| None).collect(),
            arrivals: (0..n).map(|_| None).collect(),
            source_failed: vec![false; n],
            backoff_until: vec![None; n],
            edge_stages,
            link_stages,
            cluster_stats: ClusterStats::default(),
            drain_budget: DRAIN_BUDGET,
            outbox_high_water: OUTBOX_HIGH_WATER,
            feeds_exchange,
            entry_point,
            wants_exchange_resource,
            flush_tasks: tokio::task::JoinSet::new(),
            never: CancellationToken::new(),
            stopped: {
                let stopped = CancellationToken::new();
                stopped.cancel();
                stopped
            },
            admitted_rows: vec![0; n],
            admitted_bytes: vec![0; n],
            inbound: vec![false; n],
        }
    }

    /// Run passes until cancellation or removal, drain, and finish.
    pub(crate) async fn run(mut self, ctx: DagContext) -> ClusterStats {
        let DagContext {
            router,
            mut role,
            cancel,
        } = ctx;
        let stop = cancel.child_token();
        let mut activity = router.subscribe_activity();
        let mut polls: FuturesUnordered<SourcePoll> = FuturesUnordered::new();

        router.register_workflow(&self.workflow_id);
        for (_, _, stage) in &self.link_stages {
            router.register_link_stage(&self.workflow_id, stage);
        }

        loop {
            while let Some(Some(done)) = polls.next().now_or_never() {
                self.on_poll(done).await;
            }
            let current = *role.borrow_and_update();
            if current == NodeRole::Removed {
                stop.cancel();
            }
            if stop.is_cancelled() {
                break;
            }
            if current != NodeRole::Voter {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => {}
                    Some(done) = polls.next() => self.on_poll(done).await,
                    Ok(()) = role.changed() => {}
                }
                continue;
            }

            self.arm_sources(&router, &stop, &mut polls);
            let progressed = self.pass(&router, Some(&stop), None, false).await;
            if progressed {
                // A pass may finish without awaiting anything pending (an
                // entry-point processor that writes rows on every run, a
                // source that is always ready), so give the runtime's other
                // tasks their turn before the next one.
                tokio::task::yield_now().await;
            } else {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => {}
                    Some(done) = polls.next() => self.on_poll(done).await,
                    Ok(()) = activity.changed() => {}
                    Ok(()) = role.changed() => {}
                    () = tokio::time::sleep(IDLE_WAIT) => {}
                }
            }
        }

        // Each poll races `stop`, which is cancelled, so this resolves at once
        // and hands every source back.
        while let Some(done) = polls.next().await {
            self.on_poll(done).await;
        }
        router.close_workflow(&self.workflow_id);
        let deadline = Instant::now() + self.drain_budget;
        while !self.drained(&router) && Instant::now() < deadline {
            if !self.pass(&router, None, Some(deadline), true).await {
                // Only backed-off outbox entries remain; wait for their retry.
                tokio::time::sleep(
                    Duration::from_millis(50)
                        .min(deadline.saturating_duration_since(Instant::now())),
                )
                .await;
            }
        }
        self.finish(&router).await
    }

    /// Hand every idle, unblocked source a poll.
    fn arm_sources(
        &mut self,
        router: &ExchangeRouter,
        stop: &CancellationToken,
        polls: &mut FuturesUnordered<SourcePoll>,
    ) {
        if router.outbox_bytes(&self.workflow_id) > 0 {
            return;
        }
        let now = Instant::now();
        for i in 0..self.nodes.ids.len() {
            if self.nodes.kinds[i] != NodeRunKind::Source
                || self.carry[i].is_some()
                || self.arrivals[i].is_some()
                || self.backoff_until[i].is_some_and(|at| at > now)
            {
                continue;
            }
            let Some(mut source) = self.nodes.sources[i].take() else {
                continue;
            };
            if let Some(controller) = self.controllers[i].as_ref()
                && controller.enabled()
                && !self.whole_arrivals[i]
            {
                source.request_batch_rows(controller.target_rows());
            }
            self.backoff_until[i] = None;
            let stop = stop.clone();
            polls.push(Box::pin(async move {
                let result = tokio::select! {
                    r = source.next_batch() => Some(r),
                    () = stop.cancelled() => None,
                };
                (i, source, result)
            }));
        }
    }

    /// Take a source back from its finished poll and stash what it read.
    async fn on_poll(
        &mut self,
        (i, mut source, result): (
            usize,
            Box<dyn Source>,
            Option<SaciResult<Option<RecordBatch>>>,
        ),
    ) {
        let component =
            self.nodes.components[i].expect("a source node always declares a component");
        let corrupt = source.drain_corrupt();
        if !corrupt.is_empty()
            && self.nodes.on_corrupt[i] == CorruptRecordPolicy::Dlq
            && let Some(q) = self.dlq.as_mut()
        {
            q.record_corrupt(&self.nodes.ids[i], component, &corrupt, &mut self.wf_stats)
                .await;
        }
        self.nodes.sources[i] = Some(source);
        match result {
            None => {}
            Some(Ok(Some(batch))) if batch.num_rows() > 0 => {
                let bytes_per_row = if self.controllers[i].is_some() {
                    Carry::weigh(&batch)
                } else {
                    0.0
                };
                self.arrivals[i] = Some(Arrival {
                    batch,
                    bytes_per_row,
                });
            }
            // An all-corrupt poll window wakes with zero rows; poll again.
            Some(Ok(Some(_))) => {}
            Some(Ok(None)) => self.backoff_until[i] = Some(Instant::now() + IDLE_SOURCE_BACKOFF),
            Some(Err(_e)) => {
                #[cfg(feature = "tracing")]
                tracing::warn!(
                    target: crate::distributed::CLUSTER_LOG_TARGET,
                    workflow = %self.workflow_id,
                    iteration = self.wf_stats.iterations + 1,
                    source = %self.nodes.ids[i],
                    error = %_e,
                    "source drain error (continuing)"
                );
                #[cfg(not(feature = "tracing"))]
                let _ = _e;
                self.nodes.node_stats[i].errors += 1;
                self.workflow_metrics.pass_error();
                self.wf_stats.iteration_errors += 1;
                self.cluster_stats.batches_failed += 1;
                self.source_failed[i] = true;
                self.backoff_until[i] = Some(Instant::now() + FAILED_SOURCE_BACKOFF);
            }
        }
    }

    /// Whether nothing of this workflow is left in flight on this node.
    fn drained(&self, router: &ExchangeRouter) -> bool {
        self.undelivered_rows(router) == 0 && router.outbox_entries(&self.workflow_id) == 0
    }

    fn undelivered_rows(&self, router: &ExchangeRouter) -> usize {
        let (outbox, inbox, in_memory) = self.undelivered_breakdown(router);
        outbox + inbox + in_memory
    }

    /// Undelivered rows as `(outbox_rows, inbox_rows, in_memory_rows)`:
    /// queued for peers, waiting in this node's link inboxes, and held in
    /// datasets, staging buffers, carried tails and stashed arrivals.
    fn undelivered_breakdown(&self, router: &ExchangeRouter) -> (usize, usize, usize) {
        let datasets: usize = self
            .nodes
            .datasets
            .iter()
            .flatten()
            .map(Dataset::rows)
            .sum();
        let staged: usize = self
            .nodes
            .staged
            .iter()
            .flatten()
            .map(RecordBatch::num_rows)
            .sum();
        let carried: usize = self
            .carry
            .iter()
            .flatten()
            .map(|c| c.batch.num_rows())
            .sum::<usize>()
            + self
                .arrivals
                .iter()
                .flatten()
                .map(|a| a.batch.num_rows())
                .sum::<usize>();
        (
            router.outbox_rows(&self.workflow_id),
            router.pending_rows(&self.workflow_id),
            datasets + staged + carried,
        )
    }

    /// Start a background flush of this workflow's outbox whenever a target
    /// with queued entries is idle and due. Each target has one sender at a
    /// time, so its queue goes out in order, and a flush stuck on a frozen
    /// peer does not keep the others from being served. A flush that
    /// delivered something wakes the run loop, so sources held back by a
    /// non-empty outbox are armed again without waiting out the idle timer.
    fn kick_flush(&mut self, router: &Arc<ExchangeRouter>) {
        self.reap_flush_tasks();
        if !router.has_flushable(&self.workflow_id) {
            return;
        }
        let router = Arc::clone(router);
        let workflow_id = self.workflow_id.clone();
        self.flush_tasks.spawn(async move {
            let before = router.outbox_entries(&workflow_id);
            let left = router.flush_outbox(&workflow_id).await;
            if left < before {
                router.bump_activity();
            }
            left
        });
    }

    /// Take the background flushes that already finished and log each task
    /// that failed (panicked or was aborted) instead of returning a count.
    fn reap_flush_tasks(&mut self) {
        while let Some(done) = self.flush_tasks.try_join_next() {
            if let Err(_e) = done {
                #[cfg(feature = "tracing")]
                tracing::error!(
                    target: crate::distributed::CLUSTER_LOG_TARGET,
                    workflow = %self.workflow_id,
                    error = %_e,
                    "exchange flush task failed"
                );
                #[cfg(not(feature = "tracing"))]
                let _ = _e;
            }
        }
    }

    /// One pass: admit what the sources read, move link inboxes into their
    /// targets, run processors, write sinks, and flush the outbox. Returns
    /// whether any rows moved.
    ///
    /// `interrupt` stops a pass before its next processor run. Every pass flushes the
    /// outbox in the background; a drain pass has no interrupt and is bounded
    /// by `deadline` instead. A `drain` pass admits carried
    /// tails whole, ignores the outbox high water, runs no entry-point
    /// processor, replays no dead letters and records no flow sample.
    async fn pass(
        &mut self,
        router: &Arc<ExchangeRouter>,
        interrupt: Option<&CancellationToken>,
        deadline: Option<Instant>,
        drain: bool,
    ) -> bool {
        let errors_before = self.wf_stats.iteration_errors;
        let n = self.nodes.ids.len();
        let mut made_progress = false;
        // The per-pass vectors live on the struct, taken for the pass so the
        // `&mut self` steps below do not borrow them, and put back at its end.
        let mut admitted_rows = std::mem::take(&mut self.admitted_rows);
        let mut admitted_bytes = std::mem::take(&mut self.admitted_bytes);
        let mut inbound = std::mem::take(&mut self.inbound);
        admitted_rows.fill(0);
        admitted_bytes.fill(0);
        inbound.fill(false);
        // A token clone is a reference count, not an allocation.
        let replay_cancel = if drain {
            self.stopped.clone()
        } else {
            interrupt.unwrap_or(&self.never).clone()
        };
        let high_water = self.outbox_high_water;
        #[cfg(feature = "tracing")]
        let none_span = tracing::Span::none();

        if let Some(dlq) = self.dlq.as_mut() {
            dlq.at_head(ReplayCtx {
                sinks: &mut self.nodes.sinks,
                ids: &self.nodes.ids,
                recovered: &self.nodes.recovered,
                node_stats: &mut self.nodes.node_stats,
                stats: &mut self.wf_stats,
                cancel: &replay_cancel,
            })
            .await;
        }
        // Taken after the head replay: the flow controllers are charged for
        // the rows this pass admits, not for replaying dead letters.
        let pass_start = std::time::Instant::now();

        // Owned for the pass, so the log fields do not hold a borrow of `self`
        // across the deliveries below.
        let workflow_id = self.workflow_id.clone();
        let log = PassLog {
            workflow_id: &workflow_id,
            iteration: self.wf_stats.iterations + 1,
            #[cfg(feature = "tracing")]
            span: &none_span,
        };

        // Past the high water a pass moves nothing new into the exchange:
        // fresh admission and the processors that feed the exchange wait;
        // rows bound for a sink or for a processor whose output stays on this
        // node do not.
        let over_high_water = || !drain && router.outbox_bytes(&workflow_id) > high_water;

        // 1. Admission: one carried tail or fresh arrival per source. Gated,
        // a carried tail or stashed arrival stays where it is.
        // The high water is soft, and only this pass grows the outbox, so it
        // is read once per step.
        let gated = over_high_water();
        for i in 0..n {
            if self.nodes.kinds[i] != NodeRunKind::Source || gated {
                continue;
            }
            let (batch, bytes_per_row, fresh) = if let Some(carried) = self.carry[i].take() {
                (carried.batch, carried.bytes_per_row, false)
            } else if let Some(arrival) = self.arrivals[i].take() {
                (arrival.batch, arrival.bytes_per_row, true)
            } else {
                continue;
            };
            let target = self.controllers[i]
                .as_ref()
                .filter(|c| c.enabled())
                .map_or(usize::MAX, FlowController::target_rows);
            let batch = if !drain && !self.whole_arrivals[i] && batch.num_rows() > target {
                self.carry[i] = Some(Carry {
                    batch: batch.slice(target, batch.num_rows() - target),
                    bytes_per_row,
                });
                batch.slice(0, target)
            } else {
                batch
            };

            let rows = batch.num_rows() as u64;
            admitted_rows[i] += rows;
            admitted_bytes[i] += (rows as f64 * bytes_per_row) as u64;
            self.wf_stats.rows_processed += rows;
            self.nodes.node_stats[i].rows += rows;
            if let Some(m) = self.nodes.source_metrics[i].as_ref() {
                m.rows(rows);
                if fresh {
                    m.batch();
                }
            }
            if fresh {
                self.wf_stats.source_batches_drained += 1;
                self.nodes.node_stats[i].batches += 1;
            }
            made_progress = true;

            let component =
                self.nodes.components[i].expect("a source node always declares a component");
            for edge_idx in 0..self.nodes.downstream[i].len() {
                let to = self.nodes.downstream[i][edge_idx].node;
                self.deliver(router, i, edge_idx, to, component, batch.clone(), log);
            }
        }

        // 2. Slices peers (and this node) partitioned into each link. Every
        // link drains even when gated: the peer that filled a link's inbox may
        // itself be gated on its outbox waiting for this node. A processor
        // that received rows this way runs on them below, so the overshoot
        // is one inbox per stage.
        for (from, edge_idx, stage) in &self.link_stages {
            let (from, edge_idx) = (*from, *edge_idx);
            let to = self.nodes.downstream[from][edge_idx].node;
            for (component, slices) in router.drain_stage(&self.workflow_id, stage) {
                for slice in slices {
                    made_progress = true;
                    inbound[to] = true;
                    let policy = self.nodes.edge_evolutions[from][edge_idx];
                    append_to(
                        &mut self.nodes,
                        &mut self.wf_stats,
                        from,
                        to,
                        &component,
                        slice,
                        policy,
                        log,
                    );
                }
            }
        }

        self.kick_flush(router);

        // 3. Processors, in topological order. An entry point runs on every
        // non-drain pass, rows or not, and waits like a source while gated.
        let gated = over_high_water();
        for i in 0..n {
            // Over the high water a feeder still runs the rows its own inbound
            // stage queued: a link this pass drained, or an exchange stage
            // named after the node.
            if self.nodes.kinds[i] != NodeRunKind::Processor
                || (gated
                    && (self.feeds_exchange[i] || self.entry_point[i])
                    && !(inbound[i]
                        || router.has_pending_for_processor(
                            &self.workflow_id,
                            &self.nodes.ids[i],
                            &self.nodes.ids,
                        )))
            {
                continue;
            }
            let has_rows = self.nodes.datasets[i]
                .as_ref()
                .is_some_and(|ds| ds.rows() > 0);
            if !has_rows
                && !(self.entry_point[i] && !drain)
                && !router.has_pending_for_processor(
                    &self.workflow_id,
                    &self.nodes.ids[i],
                    &self.nodes.ids,
                )
            {
                continue;
            }
            match self
                .run_processor(router, i, interrupt, deadline, log)
                .await
            {
                ProcessorRun::Moved => made_progress = true,
                ProcessorRun::Idle => {}
                ProcessorRun::Interrupted => break,
            }
        }

        // 4. Sinks.
        for i in 0..n {
            if self.nodes.kinds[i] != NodeRunKind::Sink || self.nodes.staged[i].is_empty() {
                continue;
            }
            made_progress = true;
            let component =
                self.nodes.components[i].expect("a sink node always declares a component");
            let (Some(sink), Some(metrics)) = (
                self.nodes.sinks[i].as_mut(),
                self.nodes.sink_metrics[i].as_ref(),
            ) else {
                continue;
            };
            write_staged(
                sink.as_mut(),
                &mut self.nodes.staged[i],
                &self.nodes.ids[i],
                metrics,
                component,
                &self.workflow_id,
                &mut self.nodes.node_stats[i],
                &mut self.wf_stats,
                self.dlq.as_mut(),
                None,
            )
            .await;
        }
        let sink_pending = report_sink_backlog(&self.nodes.sinks, &self.nodes.sink_metrics);

        self.kick_flush(router);
        if !replay_cancel.is_cancelled()
            && let Some(dlq) = self.dlq.as_mut()
        {
            dlq.at_tail(ReplayCtx {
                sinks: &mut self.nodes.sinks,
                ids: &self.nodes.ids,
                recovered: &self.nodes.recovered,
                node_stats: &mut self.nodes.node_stats,
                stats: &mut self.wf_stats,
                cancel: &replay_cancel,
            })
            .await;
        }

        if !drain {
            self.sample_flow(
                pass_start.elapsed(),
                &admitted_rows,
                &admitted_bytes,
                sink_pending,
                self.wf_stats.iteration_errors > errors_before,
            );
        }
        self.admitted_rows = admitted_rows;
        self.admitted_bytes = admitted_bytes;
        self.inbound = inbound;

        if made_progress {
            self.wf_stats.iterations += 1;
            self.workflow_metrics.pass();
        }
        made_progress
    }

    /// Run processor `i` once over what its dataset holds and deliver the
    /// output along the links its routing decision selects.
    async fn run_processor(
        &mut self,
        router: &Arc<ExchangeRouter>,
        i: usize,
        interrupt: Option<&CancellationToken>,
        deadline: Option<Instant>,
        log: PassLog<'_>,
    ) -> ProcessorRun {
        // Checked before anything touches the dataset: a processor cut short
        // here must not have advanced the watermark over rows the drain pass
        // runs again, which would count a late arrival twice.
        if interrupt.is_some_and(CancellationToken::is_cancelled)
            || deadline.is_some_and(|at| Instant::now() >= at)
        {
            return ProcessorRun::Interrupted;
        }
        // A partition here is the node's voter ordinal; a claim-free DAG gets
        // no `KeyPartition`, since each node reads its own sources and a row
        // filtered out here reaches no other node. Only a runtime that may
        // embed the exchange reads the router.
        if self.wants_exchange_resource[i] {
            self.nodes.datasets[i]
                .as_mut()
                .expect("processor node keeps its dataset")
                .insert_resource(DistributedExchangeResource {
                    router: Arc::clone(router),
                    workflow_id: self.workflow_id.clone(),
                });
        }
        #[cfg(feature = "windows")]
        if let Some(metrics) = self.nodes.processor_metrics[i].as_ref() {
            crate::service::runner::advance_watermark(
                i,
                &mut self.nodes.trackers,
                &mut self.nodes.datasets,
                &self.nodes.ids,
                metrics,
                &mut self.wf_stats,
                log,
            );
        }

        let rows_in = self.nodes.datasets[i]
            .as_ref()
            .map_or(0, |ds| ds.rows() as u64);
        let runtime = self.nodes.runtimes[i]
            .as_deref()
            .expect("processor node keeps its runtime");
        let dataset = self.nodes.datasets[i]
            .as_mut()
            .expect("processor node keeps its dataset");
        // A started run is never dropped: a native pipeline stage may hold
        // the dataset in a blocking task until it returns.
        let result = self.states[i].run(runtime, dataset, true).await;

        let out = match result {
            Ok(out) => out,
            Err(_e) => {
                #[cfg(feature = "tracing")]
                tracing::error!(
                    workflow = %self.workflow_id,
                    iteration = log.iteration,
                    processor = %self.nodes.ids[i],
                    error = %_e,
                    "processor error (continuing, skipping fan-out)"
                );
                #[cfg(not(feature = "tracing"))]
                let _ = _e;
                self.wf_stats.iteration_errors += 1;
                self.nodes.node_stats[i].errors += 1;
                self.cluster_stats.batches_failed += 1;
                self.workflow_metrics.pass_error();
                if let Some(ds) = self.nodes.datasets[i].as_mut() {
                    ds.clear();
                }
                // A failing entry point waits for the loop's idle timer
                // rather than re-running at once on an empty dataset.
                return if self.entry_point[i] {
                    ProcessorRun::Idle
                } else {
                    ProcessorRun::Moved
                };
            }
        };
        // The state stays in `self.states`; a cluster node persists none.

        let src = self.nodes.datasets[i]
            .as_ref()
            .expect("processor node keeps its dataset");
        let branch_rows: u64 = out.branch_batches.as_ref().map_or(0, |b| {
            b.batches.values().map(|rb| rb.num_rows() as u64).sum()
        });
        let rows_out = (src.rows() as u64).max(branch_rows);
        if rows_in == 0 && rows_out == 0 {
            self.nodes.datasets[i]
                .as_mut()
                .expect("processor node keeps its dataset")
                .clear();
            return ProcessorRun::Idle;
        }
        self.nodes.node_stats[i].rows += rows_out;
        self.nodes.node_stats[i].batches += 1;
        self.cluster_stats.batches_processed += 1;

        // A routing decision that names a branch no link carries is logged,
        // as the standalone runner logs it, and otherwise ignored.
        for name in out.routes.iter().flatten() {
            if !self.nodes.downstream[i]
                .iter()
                .any(|e| e.branch.as_deref() == Some(name.as_str()))
            {
                #[cfg(feature = "tracing")]
                tracing::warn!(
                    target: crate::distributed::CLUSTER_LOG_TARGET,
                    workflow = %log.workflow_id,
                    iteration = log.iteration,
                    processor = %self.nodes.ids[i],
                    branch = %name,
                    "routing decision names a branch no link carries (continuing)"
                );
                #[cfg(not(feature = "tracing"))]
                let _ = name;
            }
        }

        // Every `(component, batch)` each selected edge carries, collected
        // before delivery so the source dataset's borrow ends first.
        let mut deliveries: Vec<(usize, usize, &'static str, RecordBatch)> = Vec::new();
        // Partitioned links that collected more than one component, which the
        // exchange would route each on its own: `(to, components)`.
        let mut refused: Vec<(usize, Vec<&'static str>)> = Vec::new();
        for (edge_idx, edge) in self.nodes.downstream[i].iter().enumerate() {
            if !edge_selected(&out.routes, &edge.branch) {
                continue;
            }
            if let Some(branch) = &edge.branch
                && let Some(m) = self.nodes.processor_metrics[i].as_ref()
            {
                let rows = out
                    .branch_batches
                    .as_ref()
                    .and_then(|bp| bp.batches.get(branch))
                    .map_or(rows_out, |rb| rb.num_rows() as u64);
                m.branch_rows(branch, rows);
            }
            let branch_batch = edge.branch.as_deref().and_then(|branch| {
                out.branch_batches
                    .as_ref()
                    .and_then(|bp| bp.batches.get(branch).map(|rb| (bp.component, rb)))
            });
            let to = edge.node;
            match self.nodes.kinds[to] {
                NodeRunKind::Processor => {
                    let dst = self.nodes.datasets[to]
                        .as_ref()
                        .expect("downstream processor keeps its dataset");
                    let first = deliveries.len();
                    for (&name, _) in dst.schemas().iter() {
                        let batch = match branch_batch {
                            Some((comp, rb)) if comp == name => Some(rb.clone()),
                            _ if src.schemas().contains(name) => {
                                src.batch_named(name).ok().cloned()
                            }
                            _ => None,
                        };
                        if let Some(batch) = batch.filter(|b| b.num_rows() > 0) {
                            deliveries.push((edge_idx, to, name, batch));
                        }
                    }
                    if edge.partition_by.is_some() && deliveries.len() - first > 1 {
                        let components = deliveries.drain(first..).map(|d| d.2).collect();
                        refused.push((to, components));
                    }
                }
                NodeRunKind::Sink => {
                    let component =
                        self.nodes.components[to].expect("a sink node always declares a component");
                    let batch = match branch_batch {
                        Some((comp, rb)) if comp == component => Some(rb.clone()),
                        _ => src.batch_named(component).ok().cloned(),
                    };
                    if let Some(batch) = batch.filter(|b| b.num_rows() > 0) {
                        deliveries.push((edge_idx, to, component, batch));
                    }
                }
                NodeRunKind::Source => unreachable!("a source is never a link target"),
            }
        }
        self.nodes.datasets[i]
            .as_mut()
            .expect("processor node keeps its dataset")
            .clear();
        for (to, _components) in refused {
            #[cfg(feature = "tracing")]
            tracing::warn!(
                target: crate::distributed::CLUSTER_LOG_TARGET,
                workflow = %log.workflow_id,
                iteration = log.iteration,
                from = %self.nodes.ids[i],
                to = %self.nodes.ids[to],
                components = %_components.join(", "),
                "partitioned link carries more than one component (dropping the batch)"
            );
            #[cfg(not(feature = "tracing"))]
            let _ = (to, _components);
            self.count_dropped_batch(i);
        }
        let delivered = !deliveries.is_empty();
        for (edge_idx, to, component, batch) in deliveries {
            self.deliver(router, i, edge_idx, to, component, batch, log);
        }
        // An idle generator must not keep the run loop spinning.
        if self.entry_point[i] && !delivered {
            return ProcessorRun::Idle;
        }
        ProcessorRun::Moved
    }

    /// Count a batch this node dropped after node `from` produced it.
    fn count_dropped_batch(&mut self, from: usize) {
        self.wf_stats.iteration_errors += 1;
        self.nodes.node_stats[from].errors += 1;
        self.cluster_stats.batches_failed += 1;
        self.workflow_metrics.pass_error();
    }

    /// Send `batch` of `component` along edge `edge_idx` of node `from`:
    /// through the exchange on a `partition_by` edge, keeping the slices this
    /// node owns, or straight into `to` otherwise.
    #[expect(
        clippy::too_many_arguments,
        reason = "one edge delivery; every argument names a distinct part of it"
    )]
    fn deliver(
        &mut self,
        router: &ExchangeRouter,
        from: usize,
        edge_idx: usize,
        to: usize,
        component: &str,
        batch: RecordBatch,
        log: PassLog<'_>,
    ) {
        let policy = self.nodes.edge_evolutions[from][edge_idx];
        let mode: Option<&PartitionMode> =
            self.nodes.downstream[from][edge_idx].partition_by.as_ref();
        let slices = match (mode, self.edge_stages[from][edge_idx].as_deref()) {
            (Some(mode), Some(stage)) => {
                match router.shuffle_batch(&self.workflow_id, stage, component, &batch, mode) {
                    Ok(slices) => slices,
                    Err(_e) => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(
                            target: crate::distributed::CLUSTER_LOG_TARGET,
                            workflow = %log.workflow_id,
                            iteration = log.iteration,
                            from = %self.nodes.ids[from],
                            to = %self.nodes.ids[to],
                            rows = batch.num_rows(),
                            error = %_e,
                            "exchange partition error (dropping the batch)"
                        );
                        #[cfg(not(feature = "tracing"))]
                        let _ = _e;
                        self.count_dropped_batch(from);
                        return;
                    }
                }
            }
            _ => vec![batch],
        };
        for slice in slices {
            append_to(
                &mut self.nodes,
                &mut self.wf_stats,
                from,
                to,
                component,
                slice,
                policy,
                log,
            );
        }
    }

    /// Feed this pass back to every source controller, as the standalone
    /// runner does. Waiting for input happens outside the pass, so the pass
    /// time is all consumer time, attributed by admitted rows.
    fn sample_flow(
        &mut self,
        elapsed: Duration,
        admitted_rows: &[u64],
        admitted_bytes: &[u64],
        sink_pending: Option<u64>,
        chain_errors: bool,
    ) {
        let total_admitted: u64 = admitted_rows.iter().sum();
        for i in 0..self.nodes.ids.len() {
            let failed = std::mem::take(&mut self.source_failed[i]);
            let Some(controller) = self.controllers[i].as_mut() else {
                continue;
            };
            let rows = admitted_rows[i];
            if rows == 0 && !failed {
                continue;
            }
            let metrics = self.nodes.source_metrics[i]
                .as_ref()
                .expect("a source node binds its metrics");
            let share = if total_admitted == 0 {
                Duration::ZERO
            } else {
                elapsed.mul_f64(rows as f64 / total_admitted as f64)
            };
            let adjustment = controller.observe(FlowSample {
                rows,
                elapsed: share,
                bytes: admitted_bytes[i],
                sink_pending,
                outcome: if chain_errors || failed {
                    FlowOutcome::Error
                } else {
                    FlowOutcome::Ok
                },
                at: std::time::Instant::now(),
            });
            if matches!(
                adjustment,
                FlowAdjustment::BackedOff(_) | FlowAdjustment::HeldAtFloor(_)
            ) {
                metrics.flow_backoff();
            }
            record_flow_decision(
                self.inspector.as_ref(),
                &self.workflow_id,
                &self.nodes.ids[i],
                adjustment,
                &mut self.flow_episodes[i],
            );
            let _ = controller.take_latency_notice();
            if controller.enabled() {
                metrics.flow_state(controller.target_rows(), controller.throughput());
            }
        }
    }

    /// Finish the sinks, then the sources only if nothing is left undelivered
    /// and every sink finished.
    async fn finish(mut self, router: &ExchangeRouter) -> ClusterStats {
        self.reap_flush_tasks();
        // Aborts the background flushes still sending and waits for them to
        // drop, which frees each target; their entries stay queued.
        self.flush_tasks.abort_all();
        while self.flush_tasks.join_next().await.is_some() {}
        let drained = self.drained(router);
        let (outbox_rows, inbox_rows, in_memory_rows) = self.undelivered_breakdown(router);
        let sinks_finished = flush_and_finish_all(
            &mut self.nodes.sinks,
            &mut self.nodes.staged,
            &self.nodes.ids,
            &self.nodes.sink_metrics,
            &self.nodes.components,
            &self.workflow_id,
            &mut self.nodes.node_stats,
            &mut self.wf_stats,
            self.dlq.as_mut(),
        )
        .await;
        if drained && !sinks_finished {
            // A sink that did not finish may not have committed what it was
            // handed, so the sources must read it again on the next start.
            #[cfg(feature = "tracing")]
            tracing::error!(
                target: crate::distributed::CLUSTER_LOG_TARGET,
                workflow = %self.workflow_id,
                "sink finish failed at shutdown; sources not finished"
            );
            #[cfg(not(feature = "tracing"))]
            eprintln!(
                "[saci cluster] workflow '{}': sink finish failed at shutdown; sources not \
                 finished",
                self.workflow_id
            );
            for source in &mut self.nodes.sources {
                *source = None;
            }
        } else if drained {
            finish_all_sources(
                &mut self.nodes.sources,
                &self.nodes.ids,
                &self.workflow_id,
                &mut self.nodes.node_stats,
                &mut self.wf_stats,
            )
            .await;
        } else {
            // Unfinished, a source does not commit what it handed over, so the
            // rows a peer never received are read again on the next start; a
            // removed node's are read again only by whatever reads its source
            // share next.
            #[cfg(feature = "tracing")]
            tracing::error!(
                target: crate::distributed::CLUSTER_LOG_TARGET,
                workflow = %self.workflow_id,
                outbox_rows,
                inbox_rows,
                in_memory_rows,
                "undelivered rows at shutdown; sources not finished"
            );
            #[cfg(not(feature = "tracing"))]
            eprintln!(
                "[saci cluster] workflow '{}': undelivered rows at shutdown; sources not \
                 finished ({outbox_rows} in the outbox, {inbox_rows} in inboxes, \
                 {in_memory_rows} in memory)",
                self.workflow_id
            );
            for source in &mut self.nodes.sources {
                *source = None;
            }
        }
        if let Some(dlq) = self.dlq.as_mut() {
            dlq.finish().await;
        }
        log_flow_finish(
            &self.workflow_id,
            &self.nodes.ids,
            &self.controllers,
            &self.flow_episodes,
        );
        self.cluster_stats.iteration_errors = self.wf_stats.iteration_errors;
        self.cluster_stats
    }
}

/// Per node, whether it is a processor that feeds the exchange (see
/// [`ClusterDagWorkflow::feeds_exchange`]), whether it is a processor no
/// link targets, and whether its runtime may embed the exchange (see
/// [`ClusterDagWorkflow::wants_exchange_resource`]). `nodes` is in
/// topological order, so walking it backwards settles every downstream
/// processor first.
fn exchange_feeders_and_entry_points(nodes: &[BuiltNode]) -> (Vec<bool>, Vec<bool>, Vec<bool>) {
    let is_processor = |node: &BuiltNode| matches!(node.kind, BuiltNodeKind::Processor { .. });
    let mut feeds = vec![false; nodes.len()];
    for i in (0..nodes.len()).rev() {
        let node = &nodes[i];
        if !is_processor(node) {
            continue;
        }
        feeds[i] = matches!(
            node.connector.as_str(),
            "native" | "operator:exchange" | "operator:repartition" | "operator:shuffle"
        ) || node.downstream.iter().any(|edge| {
            edge.partition_by.is_some() || (is_processor(&nodes[edge.node]) && feeds[edge.node])
        });
    }
    let mut targeted = vec![false; nodes.len()];
    for edge in nodes.iter().flat_map(|node| &node.downstream) {
        targeted[edge.node] = true;
    }
    let entry_point = nodes
        .iter()
        .zip(&targeted)
        .map(|(node, targeted)| is_processor(node) && !targeted)
        .collect();
    let wants_resource = nodes
        .iter()
        .map(|node| {
            is_processor(node)
                && matches!(
                    node.connector.as_str(),
                    "native" | "operator:exchange" | "operator:repartition" | "operator:shuffle"
                )
        })
        .collect();
    (feeds, entry_point, wants_resource)
}

/// What one processor run did.
enum ProcessorRun {
    /// Rows went in or came out.
    Moved,
    /// Nothing to do.
    Idle,
    /// Shutdown or the drain deadline stopped the pass before the run.
    Interrupted,
}

/// Append `slice` of `component` into node `to`: a processor's dataset, or a
/// sink's staging buffer after schema evolution. A sink accepts only the
/// link's component. A refusal costs one `iteration_errors` and is logged
/// naming both nodes.
#[expect(
    clippy::too_many_arguments,
    reason = "one append; every argument is a distinct borrow of the runner's state"
)]
fn append_to(
    nodes: &mut Nodes,
    stats: &mut WorkflowStats,
    from: usize,
    to: usize,
    component: &str,
    slice: RecordBatch,
    policy: crate::schema::EvolutionPolicy,
    log: PassLog<'_>,
) {
    if slice.num_rows() == 0 {
        return;
    }
    let result = match nodes.kinds[to] {
        NodeRunKind::Processor => nodes.datasets[to]
            .as_mut()
            .expect("processor node keeps its dataset")
            .append_record_batch_evolved(component, slice, policy)
            .map(|_| ()),
        NodeRunKind::Sink => {
            let expected = if nodes.kinds[from] == NodeRunKind::Source {
                nodes.components[from]
            } else {
                nodes.components[to]
            };
            if expected.is_some_and(|c| c != component) {
                Err(crate::SaciError::generic(format!(
                    "slice of component '{component}' does not match the link's '{}'",
                    expected.unwrap_or_default()
                )))
            } else {
                let adapted = match nodes.sink_schemas[to].as_ref() {
                    Some(target) if !policy.is_strict() => {
                        crate::schema::evolve_batch(&slice, target, policy)
                    }
                    _ => Ok(slice),
                };
                adapted.map(|batch| nodes.staged[to].push(batch))
            }
        }
        NodeRunKind::Source => unreachable!("a source is never a link target"),
    };
    if let Err(_e) = result {
        #[cfg(feature = "tracing")]
        tracing::warn!(
            target: crate::distributed::CLUSTER_LOG_TARGET,
            workflow = %log.workflow_id,
            iteration = log.iteration,
            from = %nodes.ids[from],
            to = %nodes.ids[to],
            error = %_e,
            "fan-out append error (continuing)"
        );
        #[cfg(not(feature = "tracing"))]
        let _ = (_e, from, log);
        stats.iteration_errors += 1;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, VecDeque};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use arrow_array::{ArrayRef, Int64Array};
    use arrow_schema::{DataType, Field, Schema, SchemaRef};
    use async_trait::async_trait;

    use super::*;
    use crate::SaciError;
    use crate::distributed::exchange::{
        ExchangeEnvelope, ExchangePeerSender, FlakySender, InMemoryExchangeMesh,
    };
    use crate::io::Sink;
    use crate::partition::KeyPartition;
    use crate::runtime::{PipelineRuntime, RuntimeOutput};
    use crate::service::flow::FlowSettings;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    fn ids_batch(ids: impl IntoIterator<Item = i64>) -> RecordBatch {
        let values: Vec<i64> = ids.into_iter().collect();
        RecordBatch::try_new(
            schema(),
            vec![Arc::new(Int64Array::from(values)) as ArrayRef],
        )
        .unwrap()
    }

    fn ids_of(batches: &[RecordBatch]) -> Vec<i64> {
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Hands out `batches` in order, then reports none.
    struct VecSource {
        batches: VecDeque<RecordBatch>,
        polls: Arc<AtomicUsize>,
        finished: Arc<AtomicBool>,
        hints: Arc<AtomicUsize>,
    }

    impl VecSource {
        fn new(batches: Vec<RecordBatch>) -> (Self, Arc<AtomicUsize>, Arc<AtomicBool>) {
            let polls = Arc::new(AtomicUsize::new(0));
            let finished = Arc::new(AtomicBool::new(false));
            (
                Self {
                    batches: batches.into(),
                    polls: Arc::clone(&polls),
                    finished: Arc::clone(&finished),
                    hints: Arc::new(AtomicUsize::new(0)),
                },
                polls,
                finished,
            )
        }

        /// Counts the `request_batch_rows` calls this source receives.
        fn hints(&self) -> Arc<AtomicUsize> {
            Arc::clone(&self.hints)
        }
    }

    #[async_trait]
    impl Source for VecSource {
        fn schema(&self) -> SchemaRef {
            schema()
        }
        async fn next_batch(&mut self) -> SaciResult<Option<RecordBatch>> {
            self.polls.fetch_add(1, Ordering::SeqCst);
            Ok(self.batches.pop_front())
        }
        async fn finish(&mut self) -> SaciResult<()> {
            self.finished.store(true, Ordering::SeqCst);
            Ok(())
        }
        fn request_batch_rows(&mut self, _rows: usize) {
            self.hints.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A source whose poll never completes, like a channel nobody sends on.
    struct PendingSource;

    #[async_trait]
    impl Source for PendingSource {
        fn schema(&self) -> SchemaRef {
            schema()
        }
        async fn next_batch(&mut self) -> SaciResult<Option<RecordBatch>> {
            std::future::pending().await
        }
    }

    struct FailingSource;

    #[async_trait]
    impl Source for FailingSource {
        fn schema(&self) -> SchemaRef {
            schema()
        }
        async fn next_batch(&mut self) -> SaciResult<Option<RecordBatch>> {
            Err(SaciError::generic("source refused"))
        }
    }

    #[derive(Clone, Default)]
    struct CollectSink {
        batches: Arc<Mutex<Vec<RecordBatch>>>,
        finished: Arc<AtomicBool>,
    }

    impl CollectSink {
        fn ids(&self) -> Vec<i64> {
            ids_of(&self.batches.lock().unwrap())
        }
        fn sizes(&self) -> Vec<usize> {
            self.batches
                .lock()
                .unwrap()
                .iter()
                .map(RecordBatch::num_rows)
                .collect()
        }
    }

    #[async_trait]
    impl Sink for CollectSink {
        async fn write_batch(&mut self, batch: &RecordBatch) -> SaciResult<()> {
            self.batches.lock().unwrap().push(batch.clone());
            Ok(())
        }
        async fn finish(&mut self) -> SaciResult<()> {
            self.finished.store(true, Ordering::SeqCst);
            Ok(())
        }
        fn schema(&self) -> SchemaRef {
            schema()
        }
    }

    /// Copies `from` into `to`, keeping the rows `keep` accepts, and records
    /// whether a `KeyPartition` resource was present.
    struct Project {
        components: Vec<&'static str>,
        from: &'static str,
        to: &'static str,
        keep: fn(i64) -> bool,
        saw_key_partition: Arc<AtomicBool>,
    }

    impl Project {
        fn new(components: Vec<&'static str>, from: &'static str, to: &'static str) -> Self {
            Self {
                components,
                from,
                to,
                keep: |_| true,
                saw_key_partition: Arc::new(AtomicBool::new(false)),
            }
        }
    }

    #[async_trait(?Send)]
    impl PipelineRuntime for Project {
        fn name(&self) -> &str {
            "project"
        }
        async fn run_batch(
            &self,
            data: &mut Dataset,
            _prior: Option<&[u8]>,
        ) -> SaciResult<RuntimeOutput> {
            if data.get_resource::<KeyPartition>().is_some() {
                self.saw_key_partition.store(true, Ordering::SeqCst);
            }
            let input = data.batch_named(self.from)?.clone();
            let keep: Vec<i64> = ids_of(&[input])
                .into_iter()
                .filter(|id| (self.keep)(*id))
                .collect();
            data.put_batch_named(self.to, ids_batch(keep))?;
            Ok(RuntimeOutput::default())
        }
        fn template_dataset(&self) -> Dataset {
            let mut data = Dataset::new();
            for component in &self.components {
                data.register_schema(component, schema()).unwrap();
            }
            data
        }
    }

    fn voter() -> watch::Receiver<NodeRole> {
        watch::channel(NodeRole::Voter).1
    }

    fn lone_router() -> Arc<ExchangeRouter> {
        Arc::new(ExchangeRouter::new(
            1,
            BTreeMap::from([(1, "127.0.0.1:1".to_string())]),
        ))
    }

    fn hash_by_id() -> PartitionMode {
        PartitionMode::Hash {
            keys: vec!["id".to_string()],
        }
    }

    fn context(router: &Arc<ExchangeRouter>, cancel: &CancellationToken) -> DagContext {
        DagContext {
            router: Arc::clone(router),
            role: voter(),
            cancel: cancel.clone(),
        }
    }

    /// Poll `cond` until it holds, panicking after 5 s with `what`.
    async fn wait_for(what: &str, cond: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !cond() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Run `workflow` until `cond` holds, then cancel it and return its stats.
    async fn run_until(
        workflow: ClusterDagWorkflow,
        router: &Arc<ExchangeRouter>,
        what: &str,
        cond: impl Fn() -> bool,
    ) -> ClusterStats {
        let cancel = CancellationToken::new();
        let watcher = async {
            wait_for(what, cond).await;
            cancel.cancel();
        };
        let (stats, ()) = tokio::join!(workflow.run(context(router, &cancel)), watcher);
        stats
    }

    /// A processor-to-processor link carries the components the downstream
    /// processor declares, not every component the upstream one holds.
    #[tokio::test]
    async fn processor_to_processor_edge_forwards_only_declared_components() {
        let (source, _, _) = VecSource::new(vec![ids_batch(1..=5)]);
        let sink = CollectSink::default();
        let built = BuiltWorkflow::builder("wf")
            .source("src", "InputOrder", source)
            .processor(
                "enrich",
                Project::new(
                    vec!["InputOrder", "EnrichedOrder"],
                    "InputOrder",
                    "EnrichedOrder",
                ),
            )
            .processor(
                "filter",
                Project::new(vec!["EnrichedOrder"], "EnrichedOrder", "EnrichedOrder"),
            )
            .sink("out", "EnrichedOrder", sink.clone())
            .link("src", "enrich")
            .link("enrich", "filter")
            .link("filter", "out")
            .build()
            .unwrap();
        let router = lone_router();

        let stats = run_until(
            ClusterDagWorkflow::from_built(built),
            &router,
            "five rows at the sink",
            || sink.ids().len() == 5,
        )
        .await;

        assert_eq!(sink.ids(), vec![1, 2, 3, 4, 5]);
        assert_eq!(stats.iteration_errors, 0);
    }

    /// A source parked in `next_batch` does not hold up rows arriving over a
    /// link, nor shutdown.
    #[tokio::test]
    async fn blocked_source_does_not_stall_inbox_or_cancel() {
        let sink = CollectSink::default();
        let mut built = BuiltWorkflow::builder("wf")
            .source("src", "T", PendingSource)
            .sink("out", "T", sink.clone())
            .link("src", "out")
            .build()
            .unwrap();
        built.nodes[0].downstream[0].partition_by = Some(hash_by_id());
        let router = lone_router();
        router
            .inbox("wf", "link:src:out", "T")
            .try_push(ids_batch([7, 8]))
            .unwrap();

        let cancel = CancellationToken::new();
        let returned_at = Arc::new(Mutex::new(None));
        let watcher = async {
            wait_for("the inbox rows at the sink", || sink.ids() == vec![7, 8]).await;
            cancel.cancel();
            Instant::now()
        };
        let run = async {
            ClusterDagWorkflow::from_built(built)
                .run(context(&router, &cancel))
                .await;
            *returned_at.lock().unwrap() = Some(Instant::now());
        };
        let ((), cancelled_at) = tokio::join!(run, watcher);
        let returned_at = returned_at.lock().unwrap().expect("run returned");
        assert!(returned_at.duration_since(cancelled_at) < Duration::from_secs(8));
    }

    #[tokio::test]
    async fn source_error_does_not_abort_the_pass() {
        let (good, _, _) = VecSource::new(vec![ids_batch([1, 2, 3])]);
        let sink = CollectSink::default();
        let built = BuiltWorkflow::builder("wf")
            .source("bad", "T", FailingSource)
            .source("good", "T", good)
            .sink("out", "T", sink.clone())
            .link("bad", "out")
            .link("good", "out")
            .build()
            .unwrap();
        let router = lone_router();

        let stats = run_until(
            ClusterDagWorkflow::from_built(built),
            &router,
            "the healthy source's rows",
            || sink.ids() == vec![1, 2, 3],
        )
        .await;

        assert!(stats.iteration_errors >= 1, "the failing source is counted");
    }

    /// A failed source poll is logged on `saci::cluster`, which the default
    /// `saci=error` filter lets through.
    #[cfg(feature = "tracing")]
    #[tokio::test]
    async fn dag_source_failure_logs_on_cluster_target() {
        let (capture, _guard) = crate::distributed::exchange::LogCapture::install();
        let sink = CollectSink::default();
        let built = BuiltWorkflow::builder("wf")
            .source("bad", "T", FailingSource)
            .sink("out", "T", sink.clone())
            .link("bad", "out")
            .build()
            .unwrap();
        let router = lone_router();
        run_until(
            ClusterDagWorkflow::from_built(built),
            &router,
            "a source drain warning",
            || {
                capture
                    .cluster_lines("WARN")
                    .iter()
                    .any(|l| l.contains("source drain error (continuing)"))
            },
        )
        .await;
    }

    /// Each node reads its own sources, so a row a `KeyPartition` filter drops
    /// would reach no other node: a DAG processor never gets one.
    #[tokio::test]
    async fn dag_processor_sees_no_key_partition() {
        let (source, _, _) = VecSource::new(vec![ids_batch([1, 2])]);
        let sink = CollectSink::default();
        let processor = Project::new(vec!["T", "U"], "T", "U");
        let saw = Arc::clone(&processor.saw_key_partition);
        let built = BuiltWorkflow::builder("wf")
            .source("src", "T", source)
            .processor("p", processor)
            .sink("out", "U", sink.clone())
            .link("src", "p")
            .link("p", "out")
            .build()
            .unwrap();
        let router = lone_router();

        run_until(
            ClusterDagWorkflow::from_built(built),
            &router,
            "the processed rows",
            || sink.ids() == vec![1, 2],
        )
        .await;

        assert!(!saw.load(Ordering::SeqCst));
    }

    /// Node 1 of a two-node ring, sending through `sender`, with node 2's
    /// router listening for the `link:src:out` stage.
    fn two_node_ring(
        sender_fails: bool,
    ) -> (Arc<ExchangeRouter>, Arc<ExchangeRouter>, Arc<FlakySender>) {
        let mesh = InMemoryExchangeMesh::new();
        let ring = BTreeMap::from([
            (1, "127.0.0.1:1".to_string()),
            (2, "127.0.0.1:2".to_string()),
        ]);
        let peer = mesh.add_router(2, ring.clone());
        peer.register_workflow("wf");
        peer.register_link_stage("wf", "link:src:out");
        let flaky = FlakySender::new(Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>, 0);
        flaky.set_down(sender_fails);
        let node =
            mesh.add_router_with_sender(1, ring, Arc::clone(&flaky) as Arc<dyn ExchangePeerSender>);
        (node, peer, flaky)
    }

    fn partitioned_source_to_sink(source: VecSource, sink: &CollectSink) -> BuiltWorkflow {
        let mut built = BuiltWorkflow::builder("wf")
            .source("src", "T", source)
            .sink("out", "T", sink.clone())
            .link("src", "out")
            .build()
            .unwrap();
        built.nodes[0].downstream[0].partition_by = Some(hash_by_id());
        built
    }

    /// An unreachable peer pauses the sources feeding it, and every row
    /// arrives exactly once after it comes back.
    #[tokio::test]
    async fn outbox_backpressure_pauses_sources() {
        let (node, peer, flaky) = two_node_ring(true);
        let (source, polls, _) = VecSource::new(vec![ids_batch(1..=20), ids_batch(21..=40)]);
        let sink = CollectSink::default();
        let built = partitioned_source_to_sink(source, &sink);

        let cancel = CancellationToken::new();
        let peer_inbox = peer.inbox("wf", "link:src:out", "T");
        let received: Arc<Mutex<Vec<RecordBatch>>> = Arc::default();
        let watcher = async {
            wait_for("the first batch's remote rows queued", || {
                node.outbox_entries("wf") > 0
            })
            .await;
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(
                polls.load(Ordering::SeqCst),
                1,
                "no source poll while the outbox holds rows"
            );
            flaky.set_down(false);
            wait_for("every row delivered", || {
                received.lock().unwrap().extend(peer_inbox.drain());
                let mut all = sink.ids();
                all.extend(ids_of(&received.lock().unwrap()));
                all.len() >= 40
            })
            .await;
            cancel.cancel();
        };
        tokio::join!(
            ClusterDagWorkflow::from_built(built).run(context(&node, &cancel)),
            watcher
        );

        let mut all = sink.ids();
        all.extend(ids_of(&received.lock().unwrap()));
        all.sort_unstable();
        assert_eq!(all, (1..=40).collect::<Vec<_>>(), "each row exactly once");
    }

    /// Rows already in a link inbox when the run is cancelled reach the sink
    /// before the sinks finish.
    #[tokio::test]
    async fn shutdown_drains_inbox_before_finishing_sinks() {
        let sink = CollectSink::default();
        let mut built = BuiltWorkflow::builder("wf")
            .source("src", "T", PendingSource)
            .sink("out", "T", sink.clone())
            .link("src", "out")
            .build()
            .unwrap();
        built.nodes[0].downstream[0].partition_by = Some(hash_by_id());
        let router = lone_router();
        router
            .inbox("wf", "link:src:out", "T")
            .try_push(ids_batch([4, 5, 6]))
            .unwrap();
        let cancel = CancellationToken::new();
        cancel.cancel();

        ClusterDagWorkflow::from_built(built)
            .run(context(&router, &cancel))
            .await;

        assert_eq!(sink.ids(), vec![4, 5, 6]);
    }

    /// A source is finished only once everything it produced was delivered:
    /// rows still queued for an unreachable peer must be read again.
    #[tokio::test]
    async fn shutdown_with_undelivered_outbox_does_not_finish_sources() {
        let (node, _peer, _flaky) = two_node_ring(true);
        let (source, _, finished) = VecSource::new(vec![ids_batch(1..=20)]);
        let sink = CollectSink::default();
        let mut workflow =
            ClusterDagWorkflow::from_built(partitioned_source_to_sink(source, &sink));
        workflow.drain_budget = Duration::from_millis(200);

        let stats = run_until(workflow, &node, "rows queued for the peer", || {
            node.outbox_entries("wf") > 0
        })
        .await;

        assert!(sink.finished.load(Ordering::SeqCst), "the sink finishes");
        assert!(!finished.load(Ordering::SeqCst), "the source does not");
        assert_eq!(stats.batches_failed, 0);
    }

    /// A cluster DAG source reaching end of input is polled again, not
    /// finished; it is finished once, when the node stops drained.
    #[tokio::test]
    async fn dag_sources_finish_only_at_stop() {
        let (source, polls, finished) = VecSource::new(vec![ids_batch(1..=3)]);
        let sink = CollectSink::default();
        let built = BuiltWorkflow::builder("wf")
            .source("src", "T", source)
            .sink("out", "T", sink.clone())
            .link("src", "out")
            .build()
            .unwrap();
        let workflow = ClusterDagWorkflow::from_built(built);
        let router = lone_router();
        let finished_at_eof = Arc::new(AtomicBool::new(true));
        let seen = Arc::clone(&finished_at_eof);
        let flag = Arc::clone(&finished);
        run_until(workflow, &router, "several EOF polls", move || {
            let done = polls.load(Ordering::SeqCst) >= 5;
            if done {
                seen.store(flag.load(Ordering::SeqCst), Ordering::SeqCst);
            }
            done
        })
        .await;

        assert!(!finished_at_eof.load(Ordering::SeqCst), "finished at EOF");
        assert!(finished.load(Ordering::SeqCst), "not finished at stop");
        assert_eq!(sink.ids(), vec![1, 2, 3]);
    }

    /// Flow control slices an arrival larger than the admission target and
    /// admits the carried tail on the following passes, in order.
    #[tokio::test]
    async fn flow_control_slices_and_carries_in_cluster_dag() {
        let (source, _, _) = VecSource::new(vec![ids_batch(1..=5)]);
        let sink = CollectSink::default();
        let settings = FlowSettings {
            fixed_rows: Some(2),
            min_rows: 2,
            max_rows: 2,
            start_rows: 2,
            ..FlowSettings::default()
        };
        let built = BuiltWorkflow::builder("wf")
            .source("src", "T", source)
            .sink("out", "T", sink.clone())
            .link("src", "out")
            .flow(FlowPlan::uniform(settings))
            .build()
            .unwrap();
        let router = lone_router();

        run_until(
            ClusterDagWorkflow::from_built(built),
            &router,
            "all five rows",
            || sink.ids().len() == 5,
        )
        .await;

        assert_eq!(sink.sizes(), vec![2, 2, 1]);
        assert_eq!(sink.ids(), vec![1, 2, 3, 4, 5]);
    }

    /// Over the high water, a drain still writes rows a peer sent into a
    /// link inbox.
    #[tokio::test]
    async fn drain_writes_peer_rows_even_over_high_water() {
        let (node, _peer, _flaky) = two_node_ring(true);
        let (source, _, _) = VecSource::new(vec![ids_batch(1..=20)]);
        let sink = CollectSink::default();
        let mut workflow =
            ClusterDagWorkflow::from_built(partitioned_source_to_sink(source, &sink));
        workflow.drain_budget = Duration::from_millis(200);
        workflow.outbox_high_water = 0;

        let cancel = CancellationToken::new();
        let watcher = async {
            wait_for("rows queued for the peer", || node.outbox_entries("wf") > 0).await;
            node.inbox("wf", "link:src:out", "T")
                .try_push(ids_batch([100, 101]))
                .unwrap();
            cancel.cancel();
        };
        tokio::join!(workflow.run(context(&node, &cancel)), watcher);

        let ids = sink.ids();
        assert!(
            ids.contains(&100) && ids.contains(&101),
            "peer rows reach the sink: {ids:?}"
        );
    }

    /// Two nodes each over the high water and each sending to the other keep
    /// writing what arrives at their sinks, so neither waits on the other.
    ///
    /// Each node starts with a slice of its own in its link inbox and one
    /// queued for the peer. A one-byte inbox takes an envelope only while
    /// empty, so each refuses the other's envelope until it writes its own
    /// inbox to the sink, and neither outbox empties unless a gated pass
    /// still drains links into sinks.
    #[tokio::test]
    async fn mutual_high_water_does_not_deadlock() {
        const BATCHES: i64 = 4;
        const ROWS: i64 = 100;
        const TOTAL: usize = 2 * ((BATCHES + 1) * ROWS) as usize;
        let mesh = InMemoryExchangeMesh::new();
        let ring = BTreeMap::from([
            (1, "127.0.0.1:1".to_string()),
            (2, "127.0.0.1:2".to_string()),
        ]);
        let routers: Vec<Arc<ExchangeRouter>> = [1, 2]
            .into_iter()
            .map(|id| {
                let router = Arc::new(
                    ExchangeRouter::with_sender(
                        id,
                        ring.clone(),
                        Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>,
                    )
                    .with_inbox_bytes(1),
                );
                mesh.insert(Arc::clone(&router));
                router.register_workflow("wf");
                router.register_link_stage("wf", "link:src:out");
                router
                    .enqueue_partitioned(
                        "wf",
                        "link:src:out",
                        "T",
                        &ids_batch(10_001..=10_000 + ROWS),
                        &hash_by_id(),
                    )
                    .unwrap();
                router
            })
            .collect();
        for router in &routers {
            assert!(router.outbox_entries("wf") > 0 && router.pending_rows("wf") > 0);
        }
        let sinks = [CollectSink::default(), CollectSink::default()];
        let workflows: Vec<ClusterDagWorkflow> = sinks
            .iter()
            .map(|sink| {
                let batches = (0..BATCHES)
                    .map(|b| ids_batch(b * ROWS + 1..=(b + 1) * ROWS))
                    .collect();
                let (source, _, _) = VecSource::new(batches);
                let mut workflow =
                    ClusterDagWorkflow::from_built(partitioned_source_to_sink(source, sink));
                workflow.outbox_high_water = 0;
                workflow
            })
            .collect();
        let mut workflows = workflows.into_iter();
        let (w1, w2) = (workflows.next().unwrap(), workflows.next().unwrap());

        let cancel = CancellationToken::new();
        let watcher = async {
            wait_for("every row across both sinks", || {
                sinks[0].ids().len() + sinks[1].ids().len() >= TOTAL
            })
            .await;
            cancel.cancel();
        };
        tokio::join!(
            w1.run(context(&routers[0], &cancel)),
            w2.run(context(&routers[1], &cancel)),
            watcher
        );

        assert_eq!(sinks[0].ids().len() + sinks[1].ids().len(), TOTAL);
    }

    /// A peer whose every send hangs for 30 s, as a frozen process does.
    struct FrozenSender;

    #[async_trait]
    impl ExchangePeerSender for FrozenSender {
        async fn send_exchange(
            &self,
            _target_node_id: u64,
            _target_addr: &str,
            _env: ExchangeEnvelope,
        ) -> SaciResult<u32> {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Err(SaciError::generic("frozen peer"))
        }
    }

    /// A send that never answers holds neither shutdown nor the drain past
    /// its budget, and its entry stays queued.
    #[tokio::test]
    async fn drain_budget_bounds_a_frozen_peer() {
        let ring = BTreeMap::from([
            (1, "127.0.0.1:1".to_string()),
            (2, "127.0.0.1:2".to_string()),
        ]);
        let router = Arc::new(ExchangeRouter::with_sender(1, ring, Arc::new(FrozenSender)));
        let (source, polls, finished) = VecSource::new(vec![ids_batch(1..=20)]);
        let sink = CollectSink::default();
        let mut workflow =
            ClusterDagWorkflow::from_built(partitioned_source_to_sink(source, &sink));
        workflow.drain_budget = Duration::from_millis(200);

        let cancel = CancellationToken::new();
        let cancelled_at = Arc::new(Mutex::new(None));
        let watcher = async {
            wait_for("the first poll", || polls.load(Ordering::SeqCst) >= 1).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            *cancelled_at.lock().unwrap() = Some(Instant::now());
            cancel.cancel();
        };
        tokio::join!(workflow.run(context(&router, &cancel)), watcher);

        let cancelled_at = cancelled_at.lock().unwrap().expect("cancelled");
        assert!(cancelled_at.elapsed() < Duration::from_secs(8));
        assert!(!finished.load(Ordering::SeqCst));
        assert!(router.outbox_entries("wf") > 0);
    }

    /// A frozen peer's send runs in the background, so the drain still runs
    /// the processor over rows already in a link inbox.
    #[tokio::test]
    async fn frozen_peer_does_not_starve_the_drain() {
        let ring = BTreeMap::from([
            (1, "127.0.0.1:1".to_string()),
            (2, "127.0.0.1:2".to_string()),
        ]);
        let router = Arc::new(ExchangeRouter::with_sender(1, ring, Arc::new(FrozenSender)));
        let (source, _, _) = VecSource::new(vec![ids_batch(1..=20)]);
        let sink = CollectSink::default();
        let mut workflow =
            ClusterDagWorkflow::from_built(partitioned_source_processor_sink(source, &sink, false));
        workflow.drain_budget = Duration::from_millis(500);
        let held = ids_owned_by_node_1(100, 2);

        let cancel = CancellationToken::new();
        let watcher = async {
            wait_for("a queued outbox entry", || router.outbox_entries("wf") > 0).await;
            cancel.cancel();
            router
                .inbox("wf", "link:src:p", "T")
                .try_push(ids_batch(held.clone()))
                .unwrap();
        };
        tokio::join!(workflow.run(context(&router, &cancel)), watcher);

        let ids = sink.ids();
        for id in &held {
            assert!(ids.contains(id), "held id {id} missing from {ids:?}");
        }
    }

    /// A dead letter queue over a redb store in `dir`, for workflow `wf`.
    #[cfg(feature = "connector-redb")]
    fn redb_queue(dir: &std::path::Path) -> (DeadLetterQueue, Arc<crate::service::dlq::DlqShared>) {
        use crate::service::config::{DlqBlock, DlqConfig, WorkflowSpec};
        use crate::service::dlq::DlqShared;

        let spec = WorkflowSpec {
            id: "wf".to_string(),
            name: None,
            codecs: Vec::new(),
            schemas: Vec::new(),
            sources: Vec::new(),
            wasm: Vec::new(),
            plugin: Vec::new(),
            operator: Vec::new(),
            sinks: Vec::new(),
            links: Vec::new(),
            dlq: Some(DlqConfig(DlqBlock::default())),
            run: None,
            schema_evolution: None,
        };
        let mut registry = crate::service::registry::Registry::new();
        registry.register(crate::connector::redb::RedbConnector);
        let shared = Arc::new(DlqShared::new(&spec.id, &DlqBlock::default()));
        let queue = DeadLetterQueue::build(&spec, dir, &Arc::new(registry), Arc::clone(&shared))
            .expect("the redb store opens");
        (queue, shared)
    }

    /// A stopping workflow drains what it holds but replays no dead letter.
    #[cfg(feature = "connector-redb")]
    #[tokio::test]
    async fn shutdown_drain_does_not_replay_dead_letters() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut queue, shared) = redb_queue(dir.path());
        let mut stats = WorkflowStats::default();
        queue
            .record(
                &ids_batch([1, 2, 3]),
                "out",
                "T",
                &SaciError::generic("the sink is down"),
                &mut stats,
            )
            .await;
        assert_eq!(stats.dead_letters_recorded, 1);

        let sink = CollectSink::default();
        let mut built = BuiltWorkflow::builder("wf")
            .source("src", "T", PendingSource)
            .sink("out", "T", sink.clone())
            .link("src", "out")
            .dlq(queue)
            .build()
            .unwrap();
        built.nodes[0].downstream[0].partition_by = Some(hash_by_id());
        let router = lone_router();
        router
            .inbox("wf", "link:src:out", "T")
            .try_push(ids_batch([4, 5, 6]))
            .unwrap();
        let cancel = CancellationToken::new();
        cancel.cancel();

        ClusterDagWorkflow::from_built(built)
            .run(context(&router, &cancel))
            .await;

        assert_eq!(sink.ids(), vec![4, 5, 6]);
        assert_eq!(shared.summary().letters, 1);
    }

    /// A [`CollectSink`] that stalls on the row `id`, as a sink does while a
    /// replayed letter is delivered to it.
    #[cfg(feature = "connector-redb")]
    struct StallOnId {
        inner: CollectSink,
        id: i64,
        delay: Duration,
    }

    #[cfg(feature = "connector-redb")]
    #[async_trait]
    impl Sink for StallOnId {
        async fn write_batch(&mut self, batch: &RecordBatch) -> SaciResult<()> {
            if ids_of(std::slice::from_ref(batch)).contains(&self.id) {
                tokio::time::sleep(self.delay).await;
            }
            self.inner.write_batch(batch).await
        }
        async fn finish(&mut self) -> SaciResult<()> {
            self.inner.finish().await
        }
        fn schema(&self) -> SchemaRef {
            schema()
        }
    }

    /// The head replay of dead letters runs before the pass clock starts: a
    /// slow replay is not charged to the source's flow sample, so it does not
    /// read as a throughput collapse.
    #[cfg(feature = "connector-redb")]
    #[tokio::test]
    async fn head_replay_is_not_charged_to_the_flow_sample() {
        let stall = Duration::from_millis(600);
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut queue, _shared) = redb_queue(dir.path());
        let mut stats = WorkflowStats::default();
        queue
            .record(
                &ids_batch([999_999]),
                "out",
                "T",
                &SaciError::generic("the sink was down"),
                &mut stats,
            )
            .await;
        assert_eq!(stats.dead_letters_recorded, 1);

        let sink = CollectSink::default();
        let built = BuiltWorkflow::builder("wf")
            .source("src", "T", PendingSource)
            .sink(
                "out",
                "T",
                StallOnId {
                    inner: sink.clone(),
                    id: 999_999,
                    delay: stall,
                },
            )
            .link("src", "out")
            .dlq(queue)
            .build()
            .unwrap();
        let router = lone_router();
        let mut workflow = ClusterDagWorkflow::from_built(built);
        workflow.arrivals[0] = Some(Arrival {
            batch: ids_batch(0..100),
            bytes_per_row: 8.0,
        });
        assert!(workflow.pass(&router, None, None, false).await);

        // The letter was replayed in this pass, so the stall was in it.
        let ids = sink.ids();
        assert!(ids.contains(&999_999), "letter not replayed: {ids:?}");
        let admitted = ids.iter().filter(|id| **id != 999_999).count();
        assert!(admitted > 0, "nothing admitted: {ids:?}");
        // Charged the stall, the sample would read at most `admitted / stall`
        // rows a second; uncharged, the pass takes well under half of it.
        let throughput = workflow.controllers[0]
            .as_ref()
            .expect("a source binds a flow controller")
            .throughput();
        assert!(
            throughput > admitted as f64 / (stall.as_secs_f64() / 2.0),
            "{admitted} rows read as {throughput} rows/s"
        );
    }

    /// [`Project`] after a fixed delay, so a run can be cut short.
    struct SlowProject {
        inner: Project,
        delay: Duration,
    }

    #[async_trait(?Send)]
    impl PipelineRuntime for SlowProject {
        fn name(&self) -> &str {
            "slow-project"
        }
        async fn run_batch(
            &self,
            data: &mut Dataset,
            prior: Option<&[u8]>,
        ) -> SaciResult<RuntimeOutput> {
            tokio::time::sleep(self.delay).await;
            self.inner.run_batch(data, prior).await
        }
        fn template_dataset(&self) -> Dataset {
            self.inner.template_dataset()
        }
    }

    /// `src -> p -> out`, with `p` a [`SlowProject`] sleeping `delay`.
    fn slow_workflow(
        delay: Duration,
        drain_budget: Duration,
    ) -> (ClusterDagWorkflow, CollectSink, Arc<AtomicBool>) {
        let (source, _, finished) = VecSource::new(vec![ids_batch(1..=5)]);
        let sink = CollectSink::default();
        let built = BuiltWorkflow::builder("wf")
            .source("src", "T", source)
            .processor(
                "p",
                SlowProject {
                    inner: Project::new(vec!["T", "U"], "T", "U"),
                    delay,
                },
            )
            .sink("out", "U", sink.clone())
            .link("src", "p")
            .link("p", "out")
            .build()
            .unwrap();
        let mut workflow = ClusterDagWorkflow::from_built(built);
        workflow.drain_budget = drain_budget;
        (workflow, sink, finished)
    }

    /// A processor run cut short by shutdown before it starts keeps its
    /// input, the drain runs it, and every row reaches the sink once. A run
    /// already started when shutdown lands completes, even past a short
    /// drain budget, and the source is finished.
    #[tokio::test]
    async fn interrupted_processor_reruns_in_drain_exactly_once() {
        let router = lone_router();
        let (workflow, sink, finished) =
            slow_workflow(Duration::from_millis(300), Duration::from_secs(10));
        let cancel = CancellationToken::new();
        let canceller = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            cancel.cancel();
        };
        tokio::join!(workflow.run(context(&router, &cancel)), canceller);
        assert_eq!(sink.ids(), vec![1, 2, 3, 4, 5]);
        assert!(finished.load(Ordering::SeqCst));

        let router = lone_router();
        let (workflow, sink, finished) =
            slow_workflow(Duration::from_millis(500), Duration::from_millis(50));
        let cancel = CancellationToken::new();
        let canceller = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            cancel.cancel();
        };
        tokio::join!(workflow.run(context(&router, &cancel)), canceller);
        assert_eq!(sink.ids(), vec![1, 2, 3, 4, 5]);
        assert!(finished.load(Ordering::SeqCst));
    }

    /// [`Project`] that records the ids it was handed before sleeping.
    struct RecordingProject {
        inner: Project,
        seen: Arc<Mutex<Vec<i64>>>,
    }

    #[async_trait(?Send)]
    impl PipelineRuntime for RecordingProject {
        fn name(&self) -> &str {
            "recording-project"
        }
        async fn run_batch(
            &self,
            data: &mut Dataset,
            prior: Option<&[u8]>,
        ) -> SaciResult<RuntimeOutput> {
            let input = data.batch_named("T")?.clone();
            self.seen.lock().unwrap().extend(ids_of(&[input]));
            tokio::time::sleep(Duration::from_millis(300)).await;
            self.inner.run_batch(data, prior).await
        }
        fn template_dataset(&self) -> Dataset {
            self.inner.template_dataset()
        }
    }

    /// A run that started before shutdown completes and is never re-run over
    /// the dataset it already consumed.
    #[tokio::test]
    async fn started_processor_run_is_not_rerun_on_its_own_dataset() {
        let router = lone_router();
        let seen: Arc<Mutex<Vec<i64>>> = Arc::default();
        let (source, _, _) = VecSource::new(vec![ids_batch(1..=5)]);
        let sink = CollectSink::default();
        let built = BuiltWorkflow::builder("wf")
            .source("src", "T", source)
            .processor(
                "p",
                RecordingProject {
                    inner: Project::new(vec!["T", "U"], "T", "U"),
                    seen: Arc::clone(&seen),
                },
            )
            .sink("out", "U", sink.clone())
            .link("src", "p")
            .link("p", "out")
            .build()
            .unwrap();
        let mut workflow = ClusterDagWorkflow::from_built(built);
        workflow.drain_budget = Duration::from_secs(10);
        let cancel = CancellationToken::new();
        let canceller = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            cancel.cancel();
        };
        tokio::join!(workflow.run(context(&router, &cancel)), canceller);
        assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3, 4, 5]);
        assert_eq!(sink.ids(), vec![1, 2, 3, 4, 5]);
    }

    /// [`CollectSink`] whose `finish` fails.
    #[derive(Clone, Default)]
    struct FailingFinishSink {
        inner: CollectSink,
    }

    #[async_trait]
    impl Sink for FailingFinishSink {
        async fn write_batch(&mut self, batch: &RecordBatch) -> SaciResult<()> {
            self.inner.write_batch(batch).await
        }
        async fn finish(&mut self) -> SaciResult<()> {
            Err(SaciError::generic("flush refused"))
        }
        fn schema(&self) -> SchemaRef {
            schema()
        }
    }

    /// A sink that fails to finish keeps the sources unfinished, so they
    /// read again what the sink may not have committed.
    #[tokio::test]
    async fn sink_finish_failure_leaves_sources_unfinished() {
        let (source, _, finished) = VecSource::new(vec![ids_batch(1..=5)]);
        let sink = FailingFinishSink::default();
        let built = BuiltWorkflow::builder("wf")
            .source("src", "T", source)
            .sink("out", "T", sink.clone())
            .link("src", "out")
            .build()
            .unwrap();
        let router = lone_router();
        let stats = run_until(
            ClusterDagWorkflow::from_built(built),
            &router,
            "every row written",
            || sink.inner.ids().len() == 5,
        )
        .await;
        assert!(!finished.load(Ordering::SeqCst));
        assert_eq!(stats.iteration_errors, 1);
    }

    /// A peer slice of a component the link into a sink does not carry is
    /// refused instead of being staged for that sink.
    #[tokio::test]
    async fn peer_slice_of_another_component_is_not_staged_for_a_sink() {
        let (source, _, _) = VecSource::new(Vec::new());
        let sink = CollectSink::default();
        let workflow = ClusterDagWorkflow::from_built(partitioned_source_to_sink(source, &sink));
        let router = lone_router();
        router
            .inbox("wf", "link:src:out", "Other")
            .try_push(ids_batch([7]))
            .unwrap();
        let stats = run_until(workflow, &router, "nothing", || true).await;
        assert!(sink.ids().is_empty());
        assert_eq!(stats.iteration_errors, 1);
    }

    /// A cluster DAG records no processor series of its own; the runtime
    /// records them, so each run is counted once.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn cluster_dag_leaves_processor_series_to_the_runtime() {
        let (source, _, _) = VecSource::new(vec![ids_batch(1..=5)]);
        let sink = CollectSink::default();
        let built = BuiltWorkflow::builder("wf-proc-series")
            .source("src", "T", source)
            .processor("dag-series-p", Project::new(vec!["T", "U"], "T", "U"))
            .sink("out", "U", sink.clone())
            .link("src", "dag-series-p")
            .link("dag-series-p", "out")
            .build()
            .unwrap();
        let router = lone_router();
        run_until(
            ClusterDagWorkflow::from_built(built),
            &router,
            "the processed rows",
            || sink.ids().len() == 5,
        )
        .await;
        let text = prometheus::TextEncoder::new()
            .encode_to_string(&crate::metrics::test_registry().gather())
            .expect("encode prometheus text");
        let rows_in: f64 = text
            .lines()
            .filter(|l| {
                l.starts_with("saci_processor_rows_in_total{")
                    && l.contains("processor=\"dag-series-p\"")
            })
            .filter_map(|l| l.split_whitespace().last()?.parse::<f64>().ok())
            .sum();
        assert_eq!(rows_in, 0.0);
    }

    /// A sender that panics, so the background flush task fails.
    #[cfg(feature = "tracing")]
    struct PanickingSender;

    #[cfg(feature = "tracing")]
    #[async_trait]
    impl ExchangePeerSender for PanickingSender {
        async fn send_exchange(
            &self,
            _target_node_id: u64,
            _target_addr: &str,
            _env: ExchangeEnvelope,
        ) -> SaciResult<u32> {
            panic!("sender panicked");
        }
    }

    /// A flush task that failed is logged on the cluster target.
    #[cfg(feature = "tracing")]
    #[tokio::test]
    async fn failed_flush_task_is_logged() {
        let (capture, _guard) = crate::distributed::exchange::LogCapture::install();
        let ring = BTreeMap::from([
            (1, "127.0.0.1:1".to_string()),
            (2, "127.0.0.1:2".to_string()),
        ]);
        let router = Arc::new(ExchangeRouter::with_sender(
            1,
            ring,
            Arc::new(PanickingSender),
        ));
        let (source, _, _) = VecSource::new(vec![ids_batch(1..=20)]);
        let sink = CollectSink::default();
        let mut workflow =
            ClusterDagWorkflow::from_built(partitioned_source_to_sink(source, &sink));
        workflow.drain_budget = Duration::from_millis(200);
        let cancel = CancellationToken::new();
        let canceller = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            cancel.cancel();
        };
        tokio::join!(workflow.run(context(&router, &cancel)), canceller);
        assert!(
            capture
                .cluster_lines("ERROR")
                .iter()
                .any(|l| l.contains("exchange flush task failed")),
            "{:?}",
            capture.cluster_lines("ERROR")
        );
    }

    /// Two nodes over the high water, each holding peer rows in the inbox of
    /// an `exchange` operator whose output stays on the node, keep running
    /// that operator, so neither waits on the other.
    #[tokio::test]
    async fn mutual_high_water_with_exchange_operator_does_not_deadlock() {
        use crate::operators::ExchangeSystem;
        use crate::pipeline::Pipeline;

        const BATCHES: i64 = 4;
        const ROWS: i64 = 100;
        const TOTAL: usize = 2 * ((BATCHES + 1) * ROWS) as usize;
        let mesh = InMemoryExchangeMesh::new();
        let ring = BTreeMap::from([
            (1, "127.0.0.1:1".to_string()),
            (2, "127.0.0.1:2".to_string()),
        ]);
        let routers: Vec<Arc<ExchangeRouter>> = [1, 2]
            .into_iter()
            .map(|id| {
                let router = Arc::new(
                    ExchangeRouter::with_sender(
                        id,
                        ring.clone(),
                        Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>,
                    )
                    .with_inbox_bytes(1),
                );
                mesh.insert(Arc::clone(&router));
                router.register_workflow("wf");
                router
                    .enqueue_partitioned(
                        "wf",
                        "x",
                        "T",
                        &ids_batch(10_001..=10_000 + ROWS),
                        &hash_by_id(),
                    )
                    .unwrap();
                router
            })
            .collect();
        let sinks = [CollectSink::default(), CollectSink::default()];
        let workflows: Vec<ClusterDagWorkflow> = sinks
            .iter()
            .map(|sink| {
                let batches = (0..BATCHES)
                    .map(|b| ids_batch(b * ROWS + 1..=(b + 1) * ROWS))
                    .collect();
                let (source, _, _) = VecSource::new(batches);
                let mut pipeline = Pipeline::new("x").system(
                    ExchangeSystem::in_place("T", hash_by_id())
                        .unwrap()
                        .with_stage_id("x"),
                );
                pipeline.data_mut().register_schema("T", schema()).unwrap();
                let mut built = BuiltWorkflow::builder("wf")
                    .source("src", "T", source)
                    .processor("x", pipeline)
                    .sink("out", "T", sink.clone())
                    .link("src", "x")
                    .link("x", "out")
                    .build()
                    .unwrap();
                for node in &mut built.nodes {
                    if node.id == "x" {
                        node.connector = "operator:exchange".to_string();
                    }
                }
                let mut workflow = ClusterDagWorkflow::from_built(built);
                workflow.outbox_high_water = 0;
                workflow
            })
            .collect();
        let mut workflows = workflows.into_iter();
        let (w1, w2) = (workflows.next().unwrap(), workflows.next().unwrap());

        let cancel = CancellationToken::new();
        let watcher = async {
            wait_for("every row across both sinks", || {
                sinks[0].ids().len() + sinks[1].ids().len() >= TOTAL
            })
            .await;
            cancel.cancel();
        };
        tokio::join!(
            w1.run(context(&routers[0], &cancel)),
            w2.run(context(&routers[1], &cancel)),
            watcher
        );

        assert_eq!(sinks[0].ids().len() + sinks[1].ids().len(), TOTAL);
    }

    /// A source on a path to a windowed processor is admitted whole and is
    /// never handed a fetch-size hint.
    #[cfg(feature = "windows")]
    #[tokio::test]
    async fn windowed_path_arrivals_are_whole_in_cluster_dag() {
        use crate::service::config::WindowConfig;
        use crate::window::WindowSpec;

        let (source, _, _) = VecSource::new(vec![ids_batch(1..=5)]);
        let hints = source.hints();
        let sink = CollectSink::default();
        let settings = FlowSettings {
            fixed_rows: Some(2),
            min_rows: 2,
            max_rows: 2,
            start_rows: 2,
            ..FlowSettings::default()
        };
        let built = BuiltWorkflow::builder("wf")
            .source("src", "T", source)
            .processor("p", Project::new(vec!["T", "U"], "T", "U"))
            .sink("out", "U", sink.clone())
            .link("src", "p")
            .link("p", "out")
            .window(
                "p",
                WindowConfig {
                    spec: WindowSpec::tumbling(60_000),
                    time_field: "id".to_string(),
                    key_fields: Vec::new(),
                    allowed_lateness_ms: 0,
                },
            )
            .flow(FlowPlan::uniform(settings))
            .build()
            .unwrap();
        let router = lone_router();

        run_until(
            ClusterDagWorkflow::from_built(built),
            &router,
            "all five rows",
            || sink.ids().len() == 5,
        )
        .await;

        assert_eq!(sink.sizes(), vec![5]);
        assert_eq!(hints.load(Ordering::SeqCst), 0);
    }

    /// Hands out one batch alongside one malformed record.
    #[cfg(feature = "connector-redb")]
    struct CorruptSource {
        batch: Option<RecordBatch>,
        corrupt: Vec<crate::io::CorruptRecord>,
    }

    #[cfg(feature = "connector-redb")]
    #[async_trait]
    impl Source for CorruptSource {
        fn schema(&self) -> SchemaRef {
            schema()
        }
        async fn next_batch(&mut self) -> SaciResult<Option<RecordBatch>> {
            Ok(self.batch.take())
        }
        fn drain_corrupt(&mut self) -> Vec<crate::io::CorruptRecord> {
            std::mem::take(&mut self.corrupt)
        }
    }

    /// A source's malformed records land in the dead letter queue under the
    /// source's `corrupt:` group.
    #[cfg(feature = "connector-redb")]
    #[tokio::test]
    async fn cluster_dag_records_corrupt_records() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (queue, shared) = redb_queue(dir.path());
        let source = CorruptSource {
            batch: Some(ids_batch([1])),
            corrupt: vec![crate::io::CorruptRecord {
                format: "ndjson",
                payload: b"{not json".to_vec(),
                error: "expected value".to_string(),
            }],
        };
        let sink = CollectSink::default();
        let mut built = BuiltWorkflow::builder("wf")
            .source("src", "T", source)
            .sink("out", "T", sink.clone())
            .link("src", "out")
            .dlq(queue)
            .build()
            .unwrap();
        built.nodes[0].on_corrupt = CorruptRecordPolicy::Dlq;
        let router = lone_router();

        let stats = run_until(
            ClusterDagWorkflow::from_built(built),
            &router,
            "the good row",
            || sink.ids() == vec![1],
        )
        .await;

        let summary = shared.summary();
        assert!(
            summary.groups.iter().any(|g| g.sink == "corrupt:src"),
            "groups: {:?}",
            summary.groups
        );
        assert_eq!(stats.iteration_errors, 0);
    }

    /// A peer that runs no such workflow refuses the rows, which keeps them
    /// queued and the sources paused.
    #[tokio::test]
    async fn peer_without_workflow_pauses_sources() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = BTreeMap::from([
            (1, "127.0.0.1:1".to_string()),
            (2, "127.0.0.1:2".to_string()),
        ]);
        let _peer = mesh.add_router(2, ring.clone());
        let node = mesh.add_router(1, ring);
        let (source, polls, _) = VecSource::new(vec![ids_batch(1..=20), ids_batch(21..=40)]);
        let sink = CollectSink::default();
        let mut workflow =
            ClusterDagWorkflow::from_built(partitioned_source_to_sink(source, &sink));
        workflow.drain_budget = Duration::from_millis(200);

        let cancel = CancellationToken::new();
        let watcher = async {
            wait_for("rows queued for the peer", || node.outbox_entries("wf") > 0).await;
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(polls.load(Ordering::SeqCst), 1, "no poll while refused");
            assert!(node.outbox_entries("wf") > 0);
            cancel.cancel();
        };
        tokio::join!(workflow.run(context(&node, &cancel)), watcher);
    }

    /// Ids from `from` upward that a two-node ring hashes to node 1, its first
    /// member, so node 1 keeps them.
    fn ids_owned_by_node_1(from: i64, count: usize) -> Vec<i64> {
        let parts =
            crate::partition::partition_batch(&ids_batch(from..from + 64), &hash_by_id(), 2, 0)
                .unwrap();
        let mut ids = parts
            .into_iter()
            .find(|(ord, _)| *ord == 0)
            .map(|(_, b)| ids_of(&[b]))
            .unwrap_or_default();
        ids.truncate(count);
        assert_eq!(ids.len(), count, "enough ids hash to node 1");
        ids
    }

    /// `src -(partition_by)-> p -> out`, with `p` projecting `T` into `U`;
    /// `partition_out` also partitions `p -> out`.
    fn partitioned_source_processor_sink(
        source: VecSource,
        sink: &CollectSink,
        partition_out: bool,
    ) -> BuiltWorkflow {
        let mut built = BuiltWorkflow::builder("wf")
            .source("src", "T", source)
            .processor("p", Project::new(vec!["T", "U"], "T", "U"))
            .sink("out", "U", sink.clone())
            .link("src", "p")
            .link("p", "out")
            .build()
            .unwrap();
        let at = |id: &str| built.nodes.iter().position(|n| n.id == id).unwrap();
        let (src, p) = (at("src"), at("p"));
        built.nodes[src].downstream[0].partition_by = Some(hash_by_id());
        if partition_out {
            built.nodes[p].downstream[0].partition_by = Some(hash_by_id());
        }
        built
    }

    /// Two nodes over the high water, each sending to the other through a
    /// link into a processor, drain that link and run the processor, so
    /// neither waits on the other. `partition_out` also partitions the
    /// processor's output, so the processor feeds the exchange itself. The
    /// setup is [`mutual_high_water_does_not_deadlock`]'s with `p` between
    /// the link and the sink.
    async fn mutual_high_water_through_a_processor(partition_out: bool) {
        const BATCHES: i64 = 4;
        const ROWS: i64 = 100;
        const TOTAL: usize = 2 * ((BATCHES + 1) * ROWS) as usize;
        let mesh = InMemoryExchangeMesh::new();
        let ring = BTreeMap::from([
            (1, "127.0.0.1:1".to_string()),
            (2, "127.0.0.1:2".to_string()),
        ]);
        let routers: Vec<Arc<ExchangeRouter>> = [1, 2]
            .into_iter()
            .map(|id| {
                let router = Arc::new(
                    ExchangeRouter::with_sender(
                        id,
                        ring.clone(),
                        Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>,
                    )
                    .with_inbox_bytes(1),
                );
                mesh.insert(Arc::clone(&router));
                router.register_workflow("wf");
                router.register_link_stage("wf", "link:src:p");
                router.register_link_stage("wf", "link:p:out");
                router
                    .enqueue_partitioned(
                        "wf",
                        "link:src:p",
                        "T",
                        &ids_batch(10_001..=10_000 + ROWS),
                        &hash_by_id(),
                    )
                    .unwrap();
                router
            })
            .collect();
        let sinks = [CollectSink::default(), CollectSink::default()];
        let workflows: Vec<ClusterDagWorkflow> = sinks
            .iter()
            .map(|sink| {
                let batches = (0..BATCHES)
                    .map(|b| ids_batch(b * ROWS + 1..=(b + 1) * ROWS))
                    .collect();
                let (source, _, _) = VecSource::new(batches);
                let mut built = partitioned_source_processor_sink(source, sink, partition_out);
                if !partition_out {
                    // A wasm guest cannot reach the exchange, so `p` feeds none.
                    for node in &mut built.nodes {
                        if node.id == "p" {
                            node.connector = "wasm".to_string();
                        }
                    }
                }
                let mut workflow = ClusterDagWorkflow::from_built(built);
                workflow.outbox_high_water = 0;
                workflow
            })
            .collect();
        let mut workflows = workflows.into_iter();
        let (w1, w2) = (workflows.next().unwrap(), workflows.next().unwrap());

        let cancel = CancellationToken::new();
        let watcher = async {
            wait_for("every row across both sinks", || {
                sinks[0].ids().len() + sinks[1].ids().len() >= TOTAL
            })
            .await;
            cancel.cancel();
        };
        tokio::join!(
            w1.run(context(&routers[0], &cancel)),
            w2.run(context(&routers[1], &cancel)),
            watcher
        );

        assert_eq!(sinks[0].ids().len() + sinks[1].ids().len(), TOTAL);
    }

    /// The processor's output stays on the node.
    #[tokio::test]
    async fn mutual_high_water_with_processor_link_does_not_deadlock() {
        mutual_high_water_through_a_processor(false).await;
    }

    /// The processor feeds a second exchange hop: its own inbound link must
    /// drain although the node is over the high water, or two busy nodes
    /// refuse each other's rows forever.
    #[tokio::test]
    async fn mutual_high_water_with_a_second_exchange_hop_does_not_deadlock() {
        mutual_high_water_through_a_processor(true).await;
    }

    /// Over the high water, a processor that feeds the exchange still runs
    /// the rows its own inbound link queued: the peer that filled that inbox
    /// may itself be waiting on this node.
    #[tokio::test]
    async fn gated_exchange_feeder_runs_the_rows_its_own_link_queued() {
        let (node, _peer, _flaky) = two_node_ring(true);
        let (source, _, _) = VecSource::new(vec![ids_batch(1..=20)]);
        let sink = CollectSink::default();
        let mut workflow =
            ClusterDagWorkflow::from_built(partitioned_source_processor_sink(source, &sink, true));
        workflow.outbox_high_water = 0;
        workflow.drain_budget = Duration::from_millis(300);
        let held = ids_owned_by_node_1(100, 2);

        let cancel = CancellationToken::new();
        let watcher = async {
            wait_for("rows queued for the peer", || node.outbox_entries("wf") > 0).await;
            node.inbox("wf", "link:src:p", "T")
                .try_push(ids_batch(held.clone()))
                .unwrap();
            wait_for("the held rows to reach the sink before the stop", || {
                let ids = sink.ids();
                held.iter().all(|id| ids.contains(id))
            })
            .await;
            assert!(
                node.outbox_bytes("wf") > 0,
                "the node is still over the high water"
            );
            cancel.cancel();
        };
        tokio::join!(workflow.run(context(&node, &cancel)), watcher);
    }

    /// A drain ignores the high water for processors too, so rows waiting in
    /// a link into a processor reach the sink on stop.
    #[tokio::test]
    async fn drain_runs_processors_over_high_water() {
        let (node, _peer, _flaky) = two_node_ring(true);
        let (source, _, _) = VecSource::new(vec![ids_batch(1..=20)]);
        let sink = CollectSink::default();
        let mut workflow =
            ClusterDagWorkflow::from_built(partitioned_source_processor_sink(source, &sink, false));
        workflow.outbox_high_water = 0;
        workflow.drain_budget = Duration::from_millis(200);
        let pushed = ids_owned_by_node_1(100, 2);

        let cancel = CancellationToken::new();
        let watcher = async {
            wait_for("rows queued for the peer", || node.outbox_entries("wf") > 0).await;
            node.inbox("wf", "link:src:p", "T")
                .try_push(ids_batch(pushed.clone()))
                .unwrap();
            cancel.cancel();
        };
        tokio::join!(workflow.run(context(&node, &cancel)), watcher);

        let ids = sink.ids();
        assert!(
            pushed.iter().all(|id| ids.contains(id)),
            "the drain runs the processor: {ids:?}"
        );
    }

    /// A peer that never answers holds up no pass: rows bound for a local
    /// sink keep moving while its entries wait in the outbox.
    #[tokio::test]
    async fn frozen_peer_does_not_stall_local_sink_rows() {
        let ring = BTreeMap::from([
            (1, "127.0.0.1:1".to_string()),
            (2, "127.0.0.1:2".to_string()),
        ]);
        let router = Arc::new(ExchangeRouter::with_sender(1, ring, Arc::new(FrozenSender)));
        let (source, _, _) = VecSource::new(vec![ids_batch(1..=20)]);
        let sink = CollectSink::default();
        let mut workflow =
            ClusterDagWorkflow::from_built(partitioned_source_to_sink(source, &sink));
        workflow.drain_budget = Duration::from_millis(200);

        let cancel = CancellationToken::new();
        let watcher = async {
            wait_for("rows queued for the frozen peer", || {
                router.outbox_entries("wf") > 0
            })
            .await;
            router
                .inbox("wf", "link:src:out", "T")
                .try_push(ids_batch([100, 101]))
                .unwrap();
            let pushed_at = Instant::now();
            while !(sink.ids().contains(&100) && sink.ids().contains(&101)) {
                assert!(
                    pushed_at.elapsed() < Duration::from_secs(1),
                    "a frozen peer stalled the pass"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(router.outbox_entries("wf") > 0, "the peer took nothing");
            cancel.cancel();
        };
        tokio::join!(workflow.run(context(&router, &cancel)), watcher);
    }

    /// Writes `rows` into `U` on every run and reads nothing.
    struct Generator {
        rows: Vec<i64>,
    }

    #[async_trait(?Send)]
    impl PipelineRuntime for Generator {
        fn name(&self) -> &str {
            "generator"
        }
        async fn run_batch(
            &self,
            data: &mut Dataset,
            _prior: Option<&[u8]>,
        ) -> SaciResult<RuntimeOutput> {
            if !self.rows.is_empty() {
                data.put_batch_named("U", ids_batch(self.rows.clone()))?;
            }
            Ok(RuntimeOutput::default())
        }
        fn template_dataset(&self) -> Dataset {
            let mut data = Dataset::new();
            data.register_schema("U", schema()).unwrap();
            data
        }
    }

    /// A processor no link targets runs with no input, beside a source; one
    /// that writes nothing leaves the pass idle.
    #[tokio::test]
    async fn entry_point_processor_runs_in_cluster_dag() {
        let (source, _, _) = VecSource::new(vec![ids_batch([1])]);
        let fed = CollectSink::default();
        let generated = CollectSink::default();
        let built = BuiltWorkflow::builder("wf")
            .source("src", "T", source)
            .sink("fed", "T", fed.clone())
            .processor("gen", Generator { rows: vec![9] })
            .sink("gen_out", "U", generated.clone())
            .link("src", "fed")
            .link("gen", "gen_out")
            .build()
            .unwrap();
        run_until(
            ClusterDagWorkflow::from_built(built),
            &lone_router(),
            "the generated row and the source row",
            || generated.ids().contains(&9) && fed.ids() == vec![1],
        )
        .await;

        let silent = BuiltWorkflow::builder("wf")
            .processor("gen", Generator { rows: Vec::new() })
            .sink("gen_out", "U", CollectSink::default())
            .link("gen", "gen_out")
            .build()
            .unwrap();
        let router = lone_router();
        let mut workflow = ClusterDagWorkflow::from_built(silent);
        assert!(!workflow.pass(&router, None, None, false).await);
    }

    /// Fails every run.
    struct AlwaysFails;

    #[async_trait(?Send)]
    impl PipelineRuntime for AlwaysFails {
        fn name(&self) -> &str {
            "always-fails"
        }
        async fn run_batch(
            &self,
            _data: &mut Dataset,
            _prior: Option<&[u8]>,
        ) -> SaciResult<RuntimeOutput> {
            Err(SaciError::system_execution("upstream down"))
        }
        fn template_dataset(&self) -> Dataset {
            let mut data = Dataset::new();
            data.register_schema("U", schema()).unwrap();
            data
        }
    }

    /// An entry point that fails leaves the pass idle, so the run loop
    /// retries it at its idle timer instead of spinning.
    #[tokio::test]
    async fn failing_entry_point_leaves_the_pass_idle() {
        let built = BuiltWorkflow::builder("wf")
            .processor("gen", AlwaysFails)
            .sink("gen_out", "U", CollectSink::default())
            .link("gen", "gen_out")
            .build()
            .unwrap();
        let router = lone_router();
        let mut workflow = ClusterDagWorkflow::from_built(built);
        assert!(!workflow.pass(&router, None, None, false).await);
        assert_eq!(workflow.cluster_stats.batches_failed, 1);
    }

    /// `saci_workflow_pass_errors_total` for `workflow` in the test registry.
    #[cfg(feature = "metrics")]
    fn pass_errors(workflow: &str) -> f64 {
        let text = prometheus::TextEncoder::new()
            .encode_to_string(&crate::metrics::test_registry().gather())
            .expect("encode prometheus text");
        let label = format!("workflow=\"{workflow}\"");
        text.lines()
            .filter(|l| l.starts_with("saci_workflow_pass_errors_total{") && l.contains(&label))
            .filter_map(|l| l.split_whitespace().last()?.parse::<f64>().ok())
            .sum()
    }

    /// A batch the exchange cannot partition is dropped and counted as a
    /// failed batch and a pass error.
    #[tokio::test]
    async fn partition_drop_counts_as_a_failed_batch() {
        const WF: &str = "wf-partition-drop";
        let router = Arc::new(ExchangeRouter::new(
            1,
            BTreeMap::from([
                (1, "127.0.0.1:1".to_string()),
                (2, "127.0.0.1:2".to_string()),
            ]),
        ));
        let (source, polls, _) = VecSource::new(vec![ids_batch(1..=4)]);
        let sink = CollectSink::default();
        let mut built = BuiltWorkflow::builder(WF)
            .source("src", "T", source)
            .sink("out", "T", sink.clone())
            .link("src", "out")
            .build()
            .unwrap();
        built.nodes[0].downstream[0].partition_by = Some(PartitionMode::Hash {
            keys: vec!["missing".to_string()],
        });
        #[cfg(feature = "metrics")]
        let before = pass_errors(WF);

        let stats = run_until(
            ClusterDagWorkflow::from_built(built),
            &router,
            "the batch admitted",
            || polls.load(Ordering::SeqCst) >= 2,
        )
        .await;

        assert_eq!(stats.batches_failed, 1);
        assert!(sink.ids().is_empty());
        #[cfg(feature = "metrics")]
        assert_eq!(pass_errors(WF) - before, 1.0);
    }

    /// Delivers through `inner` except to `frozen`, whose sends never answer;
    /// counts the sends that reached `frozen`.
    struct FrozenPeerSender {
        inner: Arc<dyn ExchangePeerSender>,
        frozen: u64,
        frozen_sends: AtomicUsize,
    }

    #[async_trait]
    impl ExchangePeerSender for FrozenPeerSender {
        async fn send_exchange(
            &self,
            target_node_id: u64,
            target_addr: &str,
            env: ExchangeEnvelope,
        ) -> SaciResult<u32> {
            if target_node_id == self.frozen {
                self.frozen_sends.fetch_add(1, Ordering::SeqCst);
                std::future::pending::<()>().await;
            }
            self.inner
                .send_exchange(target_node_id, target_addr, env)
                .await
        }
    }

    /// The ids from `from` upward that a `width`-node ring hashes to `ordinal`.
    fn ids_for_ordinal(from: i64, count: i64, width: u32, ordinal: u32) -> Vec<i64> {
        crate::partition::partition_batch(&ids_batch(from..from + count), &hash_by_id(), width, 0)
            .unwrap()
            .into_iter()
            .filter(|(ord, _)| *ord == ordinal)
            .flat_map(|(_, batch)| ids_of(&[batch]))
            .collect()
    }

    /// One frozen peer stalls no other: rows a processor queues for node 3
    /// while the flush to the frozen node 2 is still in flight leave at once,
    /// not after that flush times out.
    #[tokio::test]
    async fn frozen_peer_does_not_stall_new_sends_to_other_peers() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = BTreeMap::from([
            (1, "127.0.0.1:1".to_string()),
            (2, "127.0.0.1:2".to_string()),
            (3, "127.0.0.1:3".to_string()),
        ]);
        let node3 = mesh.add_router(3, ring.clone());
        node3.register_workflow("wf");
        node3.register_link_stage("wf", "link:p:out");
        let sender = Arc::new(FrozenPeerSender {
            inner: Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>,
            frozen: 2,
            frozen_sends: AtomicUsize::new(0),
        });
        let node1 = Arc::new(ExchangeRouter::with_sender(
            1,
            ring,
            Arc::clone(&sender) as Arc<dyn ExchangePeerSender>,
        ));
        let (source, _, _) = VecSource::new(vec![]);
        let sink = CollectSink::default();
        let mut workflow =
            ClusterDagWorkflow::from_built(partitioned_source_processor_sink(source, &sink, true));
        workflow.drain_budget = Duration::from_millis(200);
        let first = ids_for_ordinal(1, 90, 3, 2);
        let second = ids_for_ordinal(1_000, 90, 3, 2);
        assert!(!first.is_empty() && !second.is_empty());

        let received = Mutex::new(Vec::<i64>::new());
        let take_node3 = || {
            let mut got = received.lock().unwrap();
            for (_, batches) in node3.drain_stage("wf", "link:p:out") {
                got.extend(ids_of(&batches));
            }
            got.sort_unstable();
            got.clone()
        };
        let cancel = CancellationToken::new();
        let watcher = async {
            node1
                .inbox("wf", "link:src:p", "T")
                .try_push(ids_batch(1..=90))
                .unwrap();
            wait_for(
                "the flush to node 2 to start and node 3 to get its rows",
                || sender.frozen_sends.load(Ordering::SeqCst) > 0 && take_node3() == first,
            )
            .await;
            node1
                .inbox("wf", "link:src:p", "T")
                .try_push(ids_batch(1_000..1_090))
                .unwrap();
            let mut both = first.clone();
            both.extend(second.iter().copied());
            both.sort_unstable();
            wait_for(
                "node 3 to get the rows queued behind the frozen flush",
                || take_node3() == both,
            )
            .await;
            cancel.cancel();
        };
        tokio::join!(workflow.run(context(&node1, &cancel)), watcher);
    }

    /// `p` returns a routing decision naming a branch no link carries.
    struct RouteTo {
        inner: Project,
        branch: &'static str,
    }

    #[async_trait(?Send)]
    impl PipelineRuntime for RouteTo {
        fn name(&self) -> &str {
            "route-to"
        }
        async fn run_batch(
            &self,
            data: &mut Dataset,
            prior: Option<&[u8]>,
        ) -> SaciResult<RuntimeOutput> {
            let out = self.inner.run_batch(data, prior).await?;
            Ok(RuntimeOutput {
                routes: Some(vec![self.branch.to_string()]),
                ..out
            })
        }
        fn template_dataset(&self) -> Dataset {
            self.inner.template_dataset()
        }
    }

    /// A routing decision naming a branch no link carries is logged, as the
    /// standalone runner logs it, instead of silently dropping the rows.
    #[cfg(feature = "tracing")]
    #[tokio::test]
    async fn routing_decision_naming_an_unlinked_branch_is_logged() {
        let (capture, _guard) = crate::distributed::exchange::LogCapture::install();
        let (source, _, _) = VecSource::new(vec![ids_batch(1..=3)]);
        let sink = CollectSink::default();
        let built = BuiltWorkflow::builder("wf")
            .source("src", "T", source)
            .processor(
                "p",
                RouteTo {
                    inner: Project::new(vec!["T", "U"], "T", "U"),
                    branch: "archive",
                },
            )
            .sink("out", "U", sink.clone())
            .link("src", "p")
            .link("p", "out")
            .build()
            .unwrap();
        let router = lone_router();
        run_until(
            ClusterDagWorkflow::from_built(built),
            &router,
            "the unrouted-branch warning",
            || {
                capture.cluster_lines("WARN").iter().any(|l| {
                    l.contains("routing decision names a branch no link carries")
                        && l.contains("archive")
                })
            },
        )
        .await;
        assert!(sink.ids().is_empty());
    }

    /// `saci_window_late_arrivals_total` for `processor` in the test registry.
    #[cfg(all(feature = "windows", feature = "metrics"))]
    fn late_arrivals(processor: &str) -> f64 {
        let text = prometheus::TextEncoder::new()
            .encode_to_string(&crate::metrics::test_registry().gather())
            .expect("encode prometheus text");
        let label = format!("processor=\"{processor}\"");
        text.lines()
            .filter(|l| l.starts_with("saci_window_late_arrivals_total{") && l.contains(&label))
            .filter_map(|l| l.split_whitespace().last()?.parse::<f64>().ok())
            .sum()
    }

    /// A pass cut short before a windowed processor runs leaves its rows
    /// unseen by the watermark tracker, so the drain that runs them counts a
    /// late arrival once.
    #[cfg(all(feature = "windows", feature = "metrics"))]
    #[tokio::test]
    async fn an_interrupted_pass_does_not_count_a_late_arrival_twice() {
        use crate::service::config::WindowConfig;
        use crate::window::WindowSpec;

        let (source, _, _) = VecSource::new(vec![]);
        let sink = CollectSink::default();
        let built = BuiltWorkflow::builder("late-twice")
            .source("late-src", "T", source)
            .processor("late-p", Project::new(vec!["T", "U"], "T", "U"))
            .sink("late-out", "U", sink.clone())
            .link("late-src", "late-p")
            .link("late-p", "late-out")
            .window(
                "late-p",
                WindowConfig {
                    spec: WindowSpec::tumbling(60_000),
                    time_field: "id".to_string(),
                    key_fields: Vec::new(),
                    allowed_lateness_ms: 0,
                },
            )
            .build()
            .unwrap();
        let router = lone_router();
        let mut workflow = ClusterDagWorkflow::from_built(built);
        let src = workflow
            .nodes
            .ids
            .iter()
            .position(|id| id == "late-src")
            .unwrap();
        let arrive = |workflow: &mut ClusterDagWorkflow, id: i64| {
            workflow.arrivals[src] = Some(Arrival {
                batch: ids_batch([id]),
                bytes_per_row: 0.0,
            });
        };

        // The first arrival sets the watermark far above the second.
        arrive(&mut workflow, 100_000);
        assert!(workflow.pass(&router, None, None, false).await);
        assert_eq!(late_arrivals("late-p"), 0.0);

        // A pass interrupted before the processor leaves the late arrival in
        // its dataset, and the drain runs it.
        arrive(&mut workflow, 1);
        let stopped = CancellationToken::new();
        stopped.cancel();
        workflow.pass(&router, Some(&stopped), None, false).await;
        let deadline = Instant::now() + Duration::from_secs(5);
        workflow.pass(&router, None, Some(deadline), true).await;

        assert_eq!(late_arrivals("late-p"), 1.0);
        assert_eq!(sink.ids(), vec![1, 100_000]);
    }
}
