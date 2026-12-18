//! Integration tests for cluster mode on loopback: multi-node workflow DAGs,
//! the peer-to-peer Arrow exchange that bypasses Raft, dynamic membership
//! (join, leave, learners, removal), partition and accumulator rebalancing,
//! and the cluster HTTP API and CLI.
//!
//! Every node binds real Raft, exchange and HTTP listeners on 127.0.0.1, so
//! the binary runs one test at a time (the `cluster-loopback` nextest group).
//! Runners are wrapped in [`fail_fast`], so a runner error fails the test at
//! once instead of surfacing as a timeout in the scenario.

#![cfg(all(feature = "service-cluster", feature = "connector-channel"))]

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io::Cursor;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use prometheus::Registry;
use reqwest::StatusCode;
use saci::connector::channel::{ChannelSink, ChannelSource};
use saci::connector::{ConfigValue, Connector, ConnectorContext, Role};
use saci::distributed::accumulator_store::{
    load_accumulator_state, partition_accumulator_claim_id, save_accumulator_state,
};
use saci::distributed::consensus::driver::{
    ArrowRaftDriver, ArrowRaftDriverConfig, ArrowRaftDriverHandle, MembershipError,
};
use saci::distributed::consensus::store::RedbSharedStore;
use saci::distributed::partition::{MAX_LOG_ENTRY_BYTES, PartitionSource};
use saci::inspector_wire::{
    ClusterJoinRequest, ClusterLeaveRequest, ClusterMembersResponse, ClusterMutationResponse,
    ClusterRebalanceRequest,
};
use saci::io::{Sink, Source};
use saci::service::{
    BuiltWorkflow, ClusterController, ClusterStats, ServiceBuilder, ServiceConfig,
    ServiceModeLabel, ServiceState, build_router, run_cluster_workflows,
};
use saci::windows::{CURRENT_ACCUMULATOR_VERSION, WindowAccumulator};
use saci::{Dataset, PartitionMode, Pipeline, SaciResult, partition_batch};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

// ── Timings ───────────────────────────────────────────────────────────────────

/// Long enough that a loaded runner does not trigger spurious elections.
const ELECTION_MS: u64 = 1000;
const HEARTBEAT_MS: u64 = 100;
const LEASE_MS: u64 = 3000;
/// Deadline for a cluster to elect a leader or admit a node.
const SETTLE: Duration = Duration::from_secs(20);

// ── Rows ──────────────────────────────────────────────────────────────────────

fn order_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("customer_id", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ]))
}

fn make_orders(rows: &[(&str, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        order_schema(),
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )) as ArrayRef,
        ],
    )
    .expect("valid order batch")
}

/// One single-row batch per id, `customer_id = "c{id}"` and `amount = id`.
fn one_row_batches(ids: std::ops::Range<i64>) -> Vec<RecordBatch> {
    ids.map(|id| make_orders(&[(&format!("c{id}"), id)]))
        .collect()
}

fn hash_by_customer() -> PartitionMode {
    PartitionMode::Hash {
        keys: vec!["customer_id".to_string()],
    }
}

/// The ordinal `customer` hashes to among `width` ring members.
fn owner_of(customer: &str, width: u32) -> u32 {
    let parts = partition_batch(
        &make_orders(&[(customer, 0)]),
        &hash_by_customer(),
        width,
        0,
    )
    .expect("partition one row");
    parts[0].0
}

type Collected = Arc<Mutex<Vec<RecordBatch>>>;

fn string_column(batches: &Collected, name: &str) -> Vec<String> {
    let mut values: Vec<String> = batches
        .lock()
        .unwrap()
        .iter()
        .flat_map(|b| {
            let col = b
                .column_by_name(name)
                .expect("column present")
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8 column")
                .clone();
            (0..col.len())
                .map(|i| col.value(i).to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    values.sort();
    values
}

fn int_column(batches: &Collected, name: &str) -> Vec<i64> {
    let mut values: Vec<i64> = batches
        .lock()
        .unwrap()
        .iter()
        .flat_map(|b| {
            b.column_by_name(name)
                .expect("column present")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64 column")
                .values()
                .to_vec()
        })
        .collect();
    values.sort_unstable();
    values
}

fn row_count(batches: &Collected) -> usize {
    batches
        .lock()
        .unwrap()
        .iter()
        .map(RecordBatch::num_rows)
        .sum()
}

// ── Sources and sinks ─────────────────────────────────────────────────────────

/// Hands out its batches in order, `delay` apart, then reports none. Counts
/// every poll and every batch it hands out, so a test can tell whether a node
/// read its source at all and how far it got. A source [`VecSource::resume`]
/// makes shares the queue and both counters, so a restarted node reads on
/// from where its previous run stopped.
struct VecSource {
    schema: Arc<Schema>,
    batches: Arc<Mutex<VecDeque<RecordBatch>>>,
    delay: Duration,
    polls: Arc<AtomicUsize>,
    popped: Arc<AtomicUsize>,
}

impl VecSource {
    fn new(batches: Vec<RecordBatch>) -> Self {
        Self::paced(batches, Duration::ZERO)
    }

    fn paced(batches: Vec<RecordBatch>, delay: Duration) -> Self {
        Self {
            schema: order_schema(),
            batches: Arc::new(Mutex::new(batches.into())),
            delay,
            polls: Arc::new(AtomicUsize::new(0)),
            popped: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// A source over the same queue and counters.
    fn resume(&self) -> Self {
        Self {
            schema: Arc::clone(&self.schema),
            batches: Arc::clone(&self.batches),
            delay: self.delay,
            polls: Arc::clone(&self.polls),
            popped: Arc::clone(&self.popped),
        }
    }

    fn is_empty(&self) -> bool {
        self.batches.lock().unwrap().is_empty()
    }
}

#[async_trait]
impl Source for VecSource {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }

    async fn next_batch(&mut self) -> SaciResult<Option<RecordBatch>> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        if !self.delay.is_zero() && !self.is_empty() {
            tokio::time::sleep(self.delay).await;
        }
        let next = self.batches.lock().unwrap().pop_front();
        if next.is_some() {
            self.popped.fetch_add(1, Ordering::SeqCst);
        }
        Ok(next)
    }
}

/// A [`VecSource`] that hands out its first `open_after` batches, then waits
/// for `gate` to be notified before it hands out the rest.
struct GatedSource {
    inner: VecSource,
    open_after: usize,
    gate: Arc<tokio::sync::Notify>,
    open: bool,
}

#[async_trait]
impl Source for GatedSource {
    fn schema(&self) -> Arc<Schema> {
        self.inner.schema()
    }

    async fn next_batch(&mut self) -> SaciResult<Option<RecordBatch>> {
        if !self.open && self.inner.popped.load(Ordering::SeqCst) >= self.open_after {
            self.gate.notified().await;
            self.open = true;
        }
        self.inner.next_batch().await
    }
}

struct CollectingSink {
    schema: Arc<Schema>,
    collected: Collected,
}

impl CollectingSink {
    fn new(collected: Collected) -> Self {
        Self {
            schema: order_schema(),
            collected,
        }
    }
}

#[async_trait]
impl Sink for CollectingSink {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }

    async fn write_batch(&mut self, batch: &RecordBatch) -> SaciResult<()> {
        if batch.num_rows() > 0 {
            self.collected
                .lock()
                .expect("sink mutex")
                .push(batch.clone());
        }
        Ok(())
    }

    async fn finish(&mut self) -> SaciResult<()> {
        Ok(())
    }
}

/// A connector a KDL config names, for configs built through `ServiceBuilder`.
enum TestConnector {
    /// `test-src`: a source handing out `rows` once.
    Rows(Vec<(&'static str, i64)>),
    /// `test-sink`: a sink collecting into the vector, with `schema`.
    Collect(Collected, Arc<Schema>),
    /// `test-fail-sink`: a sink refusing every batch.
    Reject(Arc<Schema>),
}

struct RejectingSink(Arc<Schema>);

#[async_trait]
impl Sink for RejectingSink {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.0)
    }
    async fn write_batch(&mut self, _batch: &RecordBatch) -> SaciResult<()> {
        Err(saci::SaciError::generic("simulated downstream outage"))
    }
    async fn finish(&mut self) -> SaciResult<()> {
        Ok(())
    }
}

impl Connector for TestConnector {
    fn name(&self) -> &'static str {
        match self {
            Self::Rows(_) => "test-src",
            Self::Collect(..) => "test-sink",
            Self::Reject(_) => "test-fail-sink",
        }
    }
    fn roles(&self) -> &'static [Role] {
        match self {
            Self::Rows(_) => &[Role::Source],
            _ => &[Role::Sink],
        }
    }
    fn source(
        &self,
        _config: &ConfigValue,
        _ctx: &ConnectorContext,
    ) -> SaciResult<Box<dyn Source>> {
        let Self::Rows(rows) = self else {
            unreachable!("only the row connector is a source")
        };
        let batches = if rows.is_empty() {
            vec![]
        } else {
            vec![make_orders(rows)]
        };
        Ok(Box::new(VecSource::new(batches)))
    }
    fn sink(&self, _config: &ConfigValue, _ctx: &ConnectorContext) -> SaciResult<Box<dyn Sink>> {
        match self {
            Self::Collect(collected, schema) => Ok(Box::new(CollectingSink {
                schema: Arc::clone(schema),
                collected: Arc::clone(collected),
            })),
            Self::Reject(schema) => Ok(Box::new(RejectingSink(Arc::clone(schema)))),
            Self::Rows(_) => unreachable!("the row connector is not a sink"),
        }
    }
}

// ── Cluster scaffolding ───────────────────────────────────────────────────────

type Slot = saci::service::ClusterSlot;

/// One node's `cluster` block.
struct NodeSpec<'a> {
    id: u64,
    dir: &'a Path,
    bootstrap: bool,
    peers: Vec<(u64, SocketAddr)>,
    listen: Option<SocketAddr>,
    auto_rebalance: bool,
}

impl<'a> NodeSpec<'a> {
    /// A statically listed node of a cluster whose peers are `peers`; node 1
    /// bootstraps.
    fn listed(id: u64, dir: &'a Path, peers: &[(u64, SocketAddr)]) -> Self {
        Self {
            id,
            dir,
            bootstrap: id == 1,
            peers: peers.to_vec(),
            listen: None,
            auto_rebalance: true,
        }
    }

    /// A node that joins through `seeds` at start, advertising `listen`.
    fn joiner(id: u64, dir: &'a Path, listen: SocketAddr, seeds: &[(u64, SocketAddr)]) -> Self {
        Self {
            id,
            dir,
            bootstrap: false,
            peers: seeds.to_vec(),
            listen: Some(listen),
            auto_rebalance: true,
        }
    }

    fn no_auto_rebalance(mut self) -> Self {
        self.auto_rebalance = false;
        self
    }

    fn kdl(&self, workflows: &str) -> String {
        let peers: String = self
            .peers
            .iter()
            .map(|(id, addr)| format!("    peer id={id} addr=\"{addr}\"\n"))
            .collect();
        let listen = self
            .listen
            .map(|addr| format!("    listen_addr \"{addr}\"\n"))
            .unwrap_or_default();
        format!(
            r#"
mode "cluster"
node id={id} data_dir="{dir}"
cluster {{
    bootstrap #{bootstrap}
{listen}    election_timeout_ms {ELECTION_MS}
    heartbeat_interval_ms {HEARTBEAT_MS}
    lease_ttl_ms {LEASE_MS}
    auto_rebalance #{auto}
{peers}}}
{workflows}
"#,
            id = self.id,
            // A KDL string reads `\` as an escape, which a Windows path is full of.
            dir = self.dir.display().to_string().replace('\\', "\\\\"),
            bootstrap = self.bootstrap,
            auto = self.auto_rebalance,
        )
    }

    /// The validated config with a placeholder workflow; the tests pass the
    /// workflows they run to `run_cluster_workflows` themselves.
    fn config(&self) -> ServiceConfig {
        let cfg = ServiceConfig::from_kdl(&self.kdl(PLACEHOLDER_WORKFLOW)).expect("config parses");
        cfg.validate().expect("config validates");
        cfg
    }
}

const PLACEHOLDER_WORKFLOW: &str = r#"
workflow "w" {
    source "in" connector="noop" component="Order"
    sink "out" connector="noop" component="Order"
    link from="in" to="out"
}
"#;

/// First port and size of the range [`reserve_ports`] draws from. The range
/// sits below every common ephemeral range (Linux starts at 32768, macOS at
/// 49152), so no port the OS assigns to a `:0` bind or to an outgoing
/// connection can take a reserved port before its node binds it.
const RESERVED_PORT_BASE: u64 = 20_000;
const RESERVED_PORT_SPAN: u64 = 12_000;

/// `N` distinct loopback addresses below the ephemeral range. Candidates start
/// at an offset derived from the process id, so test processes running at
/// once draw from different places, and continue across calls, so a later
/// call never hands out a port an earlier one reserved for a node that has not
/// bound it yet. A candidate is kept only when it binds, and every listener is
/// held until all `N` are found.
fn reserve_ports<const N: usize>() -> [SocketAddr; N] {
    static NEXT_CANDIDATE: AtomicU64 = AtomicU64::new(0);
    let offset = u64::from(std::process::id()) * 7919;
    let mut listeners = Vec::with_capacity(N);
    for _ in 0..RESERVED_PORT_SPAN {
        if listeners.len() == N {
            break;
        }
        let k = NEXT_CANDIDATE.fetch_add(1, Ordering::Relaxed);
        let port = RESERVED_PORT_BASE + (offset + k) % RESERVED_PORT_SPAN;
        let port = u16::try_from(port).expect("reserved range fits a port");
        if let Ok(listener) = std::net::TcpListener::bind(("127.0.0.1", port)) {
            listeners.push(listener);
        }
    }
    assert_eq!(
        listeners.len(),
        N,
        "only {} of {N} ports in {RESERVED_PORT_BASE}..{} bind",
        listeners.len(),
        RESERVED_PORT_BASE + RESERVED_PORT_SPAN
    );
    let addrs = std::array::from_fn(|i| listeners[i].local_addr().expect("local_addr"));
    drop(listeners);
    addrs
}

#[test]
fn reserve_ports_returns_distinct_ports() {
    let addrs = reserve_ports::<16>();
    let later = reserve_ports::<4>();
    let distinct: BTreeSet<SocketAddr> = addrs.iter().chain(&later).copied().collect();
    assert_eq!(distinct.len(), 20, "{addrs:?} {later:?}");
    for addr in addrs.iter().chain(&later) {
        assert!(addr.port() < 32768, "{addr} is in the ephemeral range");
        std::net::TcpListener::bind(addr).unwrap_or_else(|e| panic!("{addr} does not bind: {e}"));
    }
}

fn peers(ids_and_addrs: &[SocketAddr]) -> Vec<(u64, SocketAddr)> {
    ids_and_addrs
        .iter()
        .enumerate()
        .map(|(i, addr)| (i as u64 + 1, *addr))
        .collect()
}

/// A workflow that reads nothing and writes into `out`.
fn idle_workflow(out: Collected) -> BuiltWorkflow {
    BuiltWorkflow::builder("w")
        .source("in", "Order", VecSource::new(vec![]))
        .sink("out", "Order", CollectingSink::new(out))
        .link("in", "out")
        .build()
        .unwrap()
}

fn idle() -> BuiltWorkflow {
    idle_workflow(Collected::default())
}

/// `source -> sink` over a `partition_by customer_id` link.
fn partitioned_workflow(source: impl Source + 'static, out: &Collected) -> BuiltWorkflow {
    let mut built = BuiltWorkflow::builder("stream")
        .source("src", "Order", source)
        .sink("out", "Order", CollectingSink::new(Arc::clone(out)))
        .link("src", "out")
        .build()
        .unwrap();
    built.nodes[0].downstream[0].partition_by = Some(hash_by_customer());
    built
}

/// Await a node's runner, panicking at once with `label` if it fails.
async fn fail_fast(
    label: &str,
    run: impl Future<Output = SaciResult<ClusterStats>>,
) -> ClusterStats {
    match run.await {
        Ok(stats) => stats,
        Err(e) => panic!("{label} runner failed: {e}"),
    }
}

/// Poll `cond` every 25 ms until it holds, panicking with `what` after `within`.
async fn wait_until(what: &str, within: Duration, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + within;
    while !cond() {
        assert!(
            Instant::now() < deadline,
            "timed out after {within:?} waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// The controller a node publishes once its runner is up.
async fn controller(slot: &Slot, node: u64) -> Arc<ClusterController> {
    wait_until(&format!("node {node}'s controller"), SETTLE, || {
        slot.get().is_some()
    })
    .await;
    Arc::clone(slot.get().expect("controller set"))
}

/// The leader every controller in `ctrls` reports, once they agree.
async fn agreed_leader(ctrls: &[&ClusterController]) -> u64 {
    let mut leader = None;
    wait_until("an agreed leader", SETTLE, || {
        let seen: BTreeSet<Option<u64>> = ctrls.iter().map(|c| c.members().leader_id).collect();
        leader = match seen.iter().next() {
            Some(Some(id)) if seen.len() == 1 => Some(*id),
            _ => None,
        };
        leader.is_some()
    })
    .await;
    leader.expect("leader agreed")
}

fn voter_ids(ctrl: &ClusterController) -> Vec<u64> {
    let mut ids: Vec<u64> = ctrl.members().voters.iter().map(|v| v.0).collect();
    ids.sort_unstable();
    ids
}

/// The highest Raft term any of `ctrls` reports.
fn max_term(ctrls: &[&ClusterController]) -> u64 {
    ctrls.iter().map(|c| c.members().term).max().unwrap_or(0)
}

/// Run the membership change `op` until it answers something other than "no
/// leader": `HTTP 503` from the HTTP API or the CLI, `NoLeader` from Rust.
/// Any other answer, success or refusal, is returned.
///
/// A no-leader answer is retried only when the term rose while `op` ran, so
/// an election explains it; one at an unchanged term fails the test. Gives up
/// after [`SETTLE`].
async fn retry_across_elections<T, E: std::fmt::Display + std::fmt::Debug>(
    ctrls: &[&ClusterController],
    what: &str,
    mut op: impl AsyncFnMut() -> Result<T, E>,
) -> Result<T, E> {
    let deadline = Instant::now() + SETTLE;
    loop {
        let term = max_term(ctrls);
        let e = match op().await {
            Ok(v) => return Ok(v),
            Err(e) => e,
        };
        let text = format!("{e} {e:?}");
        if !(text.contains("HTTP 503") || text.contains("NoLeader")) {
            return Err(e);
        }
        assert!(
            max_term(ctrls) > term,
            "{what}: 503 without an election (term {term}): {e}"
        );
        assert!(
            Instant::now() < deadline,
            "{what}: no leader after {SETTLE:?}: {e}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// POST `body` as JSON to `url`: the status and the body text, or an
/// `HTTP 503` error for [`retry_across_elections`].
async fn post_json(
    client: &reqwest::Client,
    url: &str,
    body: &impl serde::Serialize,
) -> Result<(StatusCode, String), String> {
    let response = client
        .post(url)
        .json(body)
        .send()
        .await
        .map_err(|e| format!("POST {url}: {e}"))?;
    let status = response.status();
    let text = response
        .text()
        .await
        .map_err(|e| format!("POST {url}: reading the body: {e}"))?;
    if status == StatusCode::SERVICE_UNAVAILABLE {
        return Err(format!("POST {url} answered HTTP 503: {text}"));
    }
    Ok((status, text))
}

fn test_service_state(node_id: u64, cluster_slot: Slot) -> ServiceState {
    ServiceState {
        node_id,
        node_name: Some(format!("node-{node_id}")),
        mode: ServiceModeLabel::Cluster,
        started_at: Instant::now(),
        prometheus_registry: Arc::new(Registry::new()),
        liveness: Arc::new(AtomicU64::new(0)),
        ready: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        standalone_stats: None,
        inspector: None,
        lifecycle: None,
        dlq: None,
        lineage: None,
        cluster: cluster_slot,
        cluster_control: true,
    }
}

/// Serve a node's HTTP control plane on an ephemeral port; answers its base URL.
async fn serve_http(node_id: u64, slot: &Slot) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind http");
    let addr = listener.local_addr().expect("http addr");
    let router = build_router(test_service_state(node_id, slot.clone()));
    let handle = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (format!("http://{addr}"), handle)
}

/// A Raft driver serving on its own listener, started by hand.
struct TestDriver {
    handle: ArrowRaftDriverHandle,
    addr: SocketAddr,
    server: tokio::task::JoinHandle<std::io::Result<()>>,
    join: tokio::task::JoinHandle<SaciResult<()>>,
}

impl TestDriver {
    /// Stop serving and stop the driver, so its port and its redb files can
    /// be opened again.
    async fn stop(self) {
        self.server.abort();
        let _ = self.server.await;
        self.handle.shutdown().await;
        let _ = tokio::time::timeout(Duration::from_secs(5), self.join).await;
    }
}

/// Timings of a driver started by hand.
#[derive(Clone, Copy)]
struct DriverOpts {
    /// How long its joins and leaves wait.
    membership_change_timeout: Duration,
    /// Log entries between two of its snapshots.
    snapshot_log_interval: u64,
    /// How long, as leader, it keeps notifying a node it removed.
    removal_notice_window: Duration,
}

impl Default for DriverOpts {
    fn default() -> Self {
        let defaults = ArrowRaftDriverConfig::default();
        Self {
            membership_change_timeout: defaults.membership_change_timeout,
            snapshot_log_interval: 1000,
            removal_notice_window: defaults.removal_notice_window,
        }
    }
}

/// Start a driver for `node_id` in `dir`, serving on `listener`, with
/// `peers` as its initial peer table.
async fn try_start_driver_on(
    node_id: u64,
    dir: &Path,
    listener: tokio::net::TcpListener,
    peers: HashMap<u64, String>,
    opts: DriverOpts,
) -> SaciResult<TestDriver> {
    let addr = listener.local_addr().expect("raft addr");
    let (handle, join) = ArrowRaftDriver::start(
        ArrowRaftDriverConfig {
            node_id,
            listen_addr: addr,
            peers,
            heartbeat_interval_ms: HEARTBEAT_MS,
            election_timeout_min_ms: ELECTION_MS,
            election_timeout_max_ms: ELECTION_MS * 2,
            snapshot_log_interval: opts.snapshot_log_interval,
            membership_change_timeout: opts.membership_change_timeout,
            removal_notice_window: opts.removal_notice_window,
            ..ArrowRaftDriverConfig::default()
        },
        dir.join("raft-log.redb"),
        dir.join("app.redb"),
    )
    .await?;
    let server = handle.spawn_tcp_server_with_listener(listener)?;
    Ok(TestDriver {
        handle,
        addr,
        server,
        join,
    })
}

/// Start a driver for `node_id` in `dir` again on `addr`, once the port and
/// the redb files of its previous run are free.
async fn restart_driver_on(
    node_id: u64,
    dir: &Path,
    addr: SocketAddr,
    peers: HashMap<u64, String>,
    opts: DriverOpts,
) -> TestDriver {
    let deadline = Instant::now() + SETTLE;
    loop {
        let attempt = match tokio::net::TcpListener::bind(addr).await {
            Ok(listener) => try_start_driver_on(node_id, dir, listener, peers.clone(), opts).await,
            Err(e) => Err(saci::SaciError::store(format!("bind {addr}: {e}"))),
        };
        match attempt {
            Ok(driver) => return driver,
            Err(e) => assert!(
                Instant::now() < deadline,
                "node {node_id} did not restart on {addr}: {e}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A Raft driver started by hand on a listener the test already holds, so no
/// other process can take its port between reservation and bind.
async fn start_driver(
    node_id: u64,
    dir: &Path,
    peers: HashMap<u64, String>,
) -> (
    ArrowRaftDriverHandle,
    SocketAddr,
    Vec<tokio::task::JoinHandle<()>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind raft");
    let addr = listener.local_addr().expect("raft addr");
    let mut peers = peers;
    peers.insert(node_id, addr.to_string());
    let driver = try_start_driver_on(node_id, dir, listener, peers, DriverOpts::default())
        .await
        .expect("start driver");
    let TestDriver {
        handle,
        server,
        join,
        ..
    } = driver;
    let server = tokio::spawn(async move {
        let _ = server.await;
    });
    let join = tokio::spawn(async move {
        let _ = join.await;
    });
    (handle, addr, vec![server, join])
}

/// A `partition_by` link can be built in Rust, not only parsed from KDL.
#[test]
fn partition_by_spec_is_constructible_from_outside_the_crate() {
    let mut link = saci::service::LinkSpec::new("in", "out");
    link.partition_by = Some(saci::service::PartitionBySpec::Shorthand(
        "customer_id".into(),
    ));
    assert_eq!(
        link.partition_mode().expect("valid partition_by"),
        Some(PartitionMode::Hash {
            keys: vec!["customer_id".into()]
        })
    );
}

// ── DAG data path ─────────────────────────────────────────────────────────────

/// A KDL workflow built by `ServiceBuilder` on two nodes: rows cross a
/// `partition_by` link and an `exchange` operator, and each node's sink ends
/// up holding exactly the keys its ordinal owns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_kdl_dag_with_partition_by_and_exchange_operator_runs_multi_node() {
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<2>());

    let workflows = r#"
flow_control {
    start_rows 1024
}

heal {
    after_failures 2
}

workflow "orders_dag" {
    schema "Order" {
        field "customer_id" type="utf8" nullable=#false
        field "amount" type="int64" nullable=#false
    }
    source "src" connector="test-src" component="Order"
    operator "filt" kind="filter" component="Order" {
        config where="amount >= 10"
    }
    operator "shuf" kind="exchange" component="Order" {
        config mode="hash" keys="customer_id"
    }
    sink "out" connector="test-sink" component="Order"
    link from="src" to="filt"
    link from="filt" to="shuf"
    link from="shuf" to="out"
}

workflow "aux_bridge" {
    schema "Order" {
        field "customer_id" type="utf8" nullable=#false
        field "amount" type="int64" nullable=#false
    }
    source "src2" connector="channel" component="Order" {
        config name="dag_aux"
    }
    sink "out2" connector="channel" component="Order" {
        config name="dag_aux"
    }
    link from="src2" to="out2"
}
"#;
    let spec1 = NodeSpec::listed(1, dir1.path(), &ring);
    let spec2 = NodeSpec::listed(2, dir2.path(), &ring);
    let cfg1 = ServiceConfig::from_kdl(&spec1.kdl(workflows)).unwrap();
    let cfg2 = ServiceConfig::from_kdl(&spec2.kdl(workflows)).unwrap();
    cfg1.validate().unwrap();
    cfg2.validate().unwrap();

    // `erin` is below the filter's threshold and reaches no sink.
    let input1: Vec<(&'static str, i64)> =
        vec![("alice", 10), ("bob", 20), ("carol", 30), ("erin", 5)];
    let input2: Vec<(&'static str, i64)> = vec![("dave", 40)];
    let build = |rows: Vec<(&'static str, i64)>, out: &Collected, cfg: &ServiceConfig| {
        ServiceBuilder::new()
            .connector(TestConnector::Rows(rows))
            .connector(TestConnector::Collect(Arc::clone(out), order_schema()))
            .build(cfg)
            .unwrap()
    };
    let out1 = Collected::default();
    let out2 = Collected::default();
    let built1 = build(input1.clone(), &out1, &cfg1);
    let built2 = build(input2.clone(), &out2, &cfg2);
    assert_eq!(built1.len(), 2);
    assert_eq!(built1[0].nodes.len(), 4);
    assert!(built1[0].nodes[0].downstream[0].partition_by.is_none());

    let cancel = CancellationToken::new();
    let slot1 = Slot::default();
    let slot2 = Slot::default();

    let scenario = async {
        wait_until("all 4 rows at the two sinks", SETTLE, || {
            row_count(&out1) + row_count(&out2) == 4
        })
        .await;
        let ctrl1 = controller(&slot1, 1).await;
        let ctrl2 = controller(&slot2, 2).await;
        assert_eq!(voter_ids(&ctrl1), vec![1, 2]);

        // A node whose input held a key its peer owns sent rows over the wire:
        // only the exchange operator moves rows between the nodes.
        let peer_owned =
            |rows: &[(&str, i64)], own: u32| rows.iter().any(|r| owner_of(r.0, 2) != own);
        assert!(
            peer_owned(&input1, 0) || peer_owned(&input2, 1),
            "no row needs the exchange operator"
        );
        if peer_owned(&input1, 0) {
            assert!(ctrl1.exchange_router().stats().rows_sent > 0);
        }
        if peer_owned(&input2, 1) {
            assert!(ctrl2.exchange_router().stats().rows_sent > 0);
        }
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(built1, &cfg1, cancel.clone(), Some(slot1.clone()))
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(built2, &cfg2, cancel.clone(), Some(slot2.clone()))
        ),
        scenario,
    );

    let all: Vec<&str> = input1
        .iter()
        .chain(&input2)
        .filter(|r| r.1 >= 10)
        .map(|r| r.0)
        .collect();
    let expected = |ordinal: u32| {
        let mut ids: Vec<String> = all
            .iter()
            .filter(|c| owner_of(c, 2) == ordinal)
            .map(ToString::to_string)
            .collect();
        ids.sort();
        ids
    };
    assert_eq!(string_column(&out1, "customer_id"), expected(0));
    assert_eq!(string_column(&out2, "customer_id"), expected(1));
    assert_eq!(row_count(&out1) + row_count(&out2), 4);
    for out in [&out1, &out2] {
        assert!(
            !string_column(out, "customer_id").contains(&"erin".to_string()),
            "a row the filter drops reached a sink"
        );
    }
}

/// A batch whose remote slice exceeds one exchange frame travels as several
/// frames over TCP, bypassing the Raft log entirely.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_exchange_shuffles_gt_1mib_batch_bypassing_raft() {
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let (d1, addr1, _tasks1) = start_driver(1, dir1.path(), HashMap::new()).await;
    let (d2, addr2, _tasks2) =
        start_driver(2, dir2.path(), HashMap::from([(1, addr1.to_string())])).await;
    d1.initialize(BTreeMap::from([
        (
            1,
            openraft::BasicNode {
                addr: addr1.to_string(),
            },
        ),
        (
            2,
            openraft::BasicNode {
                addr: addr2.to_string(),
            },
        ),
    ]))
    .await
    .unwrap();
    wait_until(
        "a leader both nodes know, every entry applied",
        SETTLE,
        || {
            let (m1, m2) = (d1.metrics(), d2.metrics());
            m1.current_leader.is_some()
                && m1.current_leader == m2.current_leader
                && m1.last_applied.map(|l| l.index) == m1.last_log_index
        },
    )
    .await;
    // Each router learns the two-node ring once its own replica applied the
    // membership.
    wait_until("both exchange rings to hold two members", SETTLE, || {
        d1.sync_exchange_members();
        d2.sync_exchange_members();
        d1.exchange_router().members_snapshot().len() == 2
            && d2.exchange_router().members_snapshot().len() == 2
    })
    .await;

    // 10 000 rows of 1 KiB: each node's slice is ~5 MiB, past one frame.
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let pad = "P".repeat(1024);
    let keys: Vec<String> = (0..10_000).map(|i| format!("key-{}", i % 16)).collect();
    let payloads = vec![pad.as_str(); 10_000];
    let big_batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(keys)) as ArrayRef,
            Arc::new(StringArray::from(payloads)) as ArrayRef,
        ],
    )
    .unwrap();
    let mut ipc_buf = Vec::new();
    {
        let mut w = StreamWriter::try_new(Cursor::new(&mut ipc_buf), &big_batch.schema()).unwrap();
        w.write(&big_batch).unwrap();
        w.finish().unwrap();
    }
    assert!(ipc_buf.len() > MAX_LOG_ENTRY_BYTES);

    let log_index_before = d1.metrics().last_log_index;
    let term_before = d1.metrics().current_term;
    let r1 = d1.exchange_router();
    let r2 = d2.exchange_router();
    r2.register_workflow("wf_big");
    let mode = PartitionMode::Hash {
        keys: vec!["key".to_string()],
    };
    let local1 = r1
        .shuffle_batch("wf_big", "ex_big", "Big", &big_batch, &mode)
        .unwrap();
    let deadline = Instant::now() + SETTLE;
    while r1.flush_outbox("wf_big").await > 0 {
        assert!(
            Instant::now() < deadline,
            "timed out after {SETTLE:?} waiting for the outbox to flush"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let remote2 = r2.inbox("wf_big", "ex_big", "Big").drain();

    let keys_of = |batches: &[RecordBatch]| -> BTreeSet<String> {
        batches
            .iter()
            .flat_map(|b| {
                let col = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                (0..col.len())
                    .map(|i| col.value(i).to_string())
                    .collect::<Vec<_>>()
            })
            .collect()
    };
    let local_rows: usize = local1.iter().map(RecordBatch::num_rows).sum();
    let remote_rows: usize = remote2.iter().map(RecordBatch::num_rows).sum();
    let (local_keys, remote_keys) = (keys_of(&local1), keys_of(&remote2));
    assert_eq!(local_rows + remote_rows, 10_000);
    assert!(
        local_keys.is_disjoint(&remote_keys),
        "a key landed on both sides"
    );
    assert_eq!(local_keys.len() + remote_keys.len(), 16);

    // The remote slice alone must span several 4 MiB exchange chunks, or the
    // frame assertions below prove nothing.
    assert!(
        remote_rows * 1024 > 4 * 1024 * 1024,
        "remote slice of {remote_rows} rows fits one chunk"
    );
    let stats = r2.stats();
    assert!(
        stats.batches_received > 1,
        "one frame cannot carry the slice"
    );
    assert!(stats.bytes_received > MAX_LOG_ENTRY_BYTES as u64);
    assert_eq!(stats.rows_received, remote_rows as u64);
    // An election appends a blank entry, so only a log that grew within one
    // term would mean the shuffle went through Raft.
    let after = d1.metrics();
    assert!(
        after.last_log_index == log_index_before || after.current_term > term_before,
        "the shuffle wrote to the Raft log: index {:?} -> {:?} in term {term_before}",
        log_index_before,
        after.last_log_index
    );

    d1.shutdown().await;
    d2.shutdown().await;
}

/// Two workflows bridged by an in-process channel: the downstream one is
/// parked in the channel's `recv` when the stop arrives, and the node still
/// returns promptly.
#[tokio::test]
async fn cluster_channel_bridged_workflows_cancel_promptly() {
    let dir = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<1>());
    let cfg = NodeSpec::listed(1, dir.path(), &ring).config();

    let (channel_sink, rx) = ChannelSink::new(order_schema(), 16);
    let upstream = BuiltWorkflow::builder("upstream")
        .source(
            "src",
            "Order",
            VecSource::new(vec![make_orders(&[("a", 1), ("b", 2), ("c", 3)])]),
        )
        .sink("bridge_out", "Order", channel_sink)
        .link("src", "bridge_out")
        .build()
        .unwrap();
    let out = Collected::default();
    let downstream = BuiltWorkflow::builder("downstream")
        .source(
            "bridge_in",
            "Order",
            ChannelSource::with_receiver(order_schema(), rx),
        )
        .sink("out", "Order", CollectingSink::new(Arc::clone(&out)))
        .link("bridge_in", "out")
        .build()
        .unwrap();

    let cancel = CancellationToken::new();
    let cancelled_at = Mutex::new(None);
    let scenario = async {
        wait_until("the bridged rows downstream", SETTLE, || {
            row_count(&out) == 3
        })
        .await;
        *cancelled_at.lock().unwrap() = Some(Instant::now());
        cancel.cancel();
    };
    let run = async {
        let stats = fail_fast(
            "node 1",
            run_cluster_workflows(vec![upstream, downstream], &cfg, cancel.clone(), None),
        )
        .await;
        (stats, Instant::now())
    };
    let ((stats, returned_at), ()) = tokio::join!(run, scenario);

    let cancelled_at = cancelled_at.lock().unwrap().expect("scenario cancelled");
    assert!(
        returned_at.duration_since(cancelled_at) < Duration::from_secs(8),
        "returned {:?} after cancel",
        returned_at.duration_since(cancelled_at)
    );
    assert_eq!(stats.iteration_errors, 0);
}

/// Node 2 is stopped and restarted while node 1 streams rows across a
/// `partition_by` link: node 1 holds what node 2 cannot take, so no row is
/// lost, and rows node 1 owns are delivered exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_dag_shuffle_peer_restart_preserves_rows() {
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<2>());
    let cfg1 = NodeSpec::listed(1, dir1.path(), &ring).config();
    let cfg2 = NodeSpec::listed(2, dir2.path(), &ring).config();

    const ROWS: i64 = 200;
    let out1 = Collected::default();
    let out2 = Collected::default();
    let source = VecSource::paced(one_row_batches(0..ROWS), Duration::from_millis(10));
    let popped = Arc::clone(&source.popped);
    let node1_workflow = partitioned_workflow(source, &out1);
    let restart = tokio::sync::Notify::new();

    let cancel1 = CancellationToken::new();
    let first_run = CancellationToken::new();
    let second_run = CancellationToken::new();
    let slot1 = Slot::default();

    let node2 = async {
        fail_fast(
            "node 2 (first run)",
            run_cluster_workflows(
                vec![partitioned_workflow(VecSource::new(vec![]), &out2)],
                &cfg2,
                first_run.clone(),
                None,
            ),
        )
        .await;
        restart.notified().await;
        fail_fast(
            "node 2 (restart)",
            run_cluster_workflows(
                vec![partitioned_workflow(VecSource::new(vec![]), &out2)],
                &cfg2,
                second_run.clone(),
                None,
            ),
        )
        .await;
    };

    let scenario = async {
        wait_until("60 rows delivered before the restart", SETTLE, || {
            row_count(&out1) + row_count(&out2) >= 60
        })
        .await;
        first_run.cancel();
        let ctrl1 = controller(&slot1, 1).await;
        wait_until(
            "node 1 to queue rows for the stopped node 2",
            SETTLE,
            || ctrl1.exchange_router().stats().outbox_entries > 0,
        )
        .await;
        // Node 1's source pauses while rows wait for the stopped peer.
        let held_at = popped.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(500)).await;
        let read = popped.load(Ordering::SeqCst);
        assert!(
            read <= held_at + 1,
            "node 1 read {} batches while its peer was down",
            read - held_at
        );
        restart.notify_one();
        let all: Vec<i64> = (0..ROWS).collect();
        wait_until(
            "every row after node 2 restarted",
            Duration::from_secs(40),
            || {
                let mut seen = int_column(&out1, "amount");
                seen.extend(int_column(&out2, "amount"));
                seen.sort_unstable();
                seen.dedup();
                seen == all
            },
        )
        .await;
        second_run.cancel();
        cancel1.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![node1_workflow],
                &cfg1,
                cancel1.clone(),
                Some(slot1.clone())
            )
        ),
        node2,
        scenario,
    );

    let on_node1 = int_column(&out1, "amount");
    let on_node2 = int_column(&out2, "amount");
    for (ordinal, seen) in [&on_node1, &on_node2].into_iter().enumerate() {
        for id in seen {
            assert_eq!(
                owner_of(&format!("c{id}"), 2),
                ordinal as u32,
                "row {id} reached a node that does not own it"
            );
        }
    }
    for id in 0..ROWS {
        let copies = on_node1
            .iter()
            .chain(&on_node2)
            .filter(|v| **v == id)
            .count();
        assert!(copies <= 2, "row {id} arrived {copies} times");
        if owner_of(&format!("c{id}"), 2) == 0 {
            assert_eq!(
                on_node1.iter().filter(|v| **v == id).count(),
                1,
                "row {id} never left node 1 and must arrive exactly once"
            );
        }
    }
}

/// Node 3 joins while node 1 streams 400 one-row batches: rows routed to the
/// grown ring reach node 3, and rows queued under the old one all reach some
/// sink. Node 1's source hands out 50 rows, then holds the rest until node
/// 1's ring holds node 3.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_during_streaming_dag_conserves_rows() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let [a1, a2, p3] = reserve_ports::<3>();
    let ring = peers(&[a1, a2]);
    let cfg1 = NodeSpec::listed(1, dirs[0].path(), &ring).config();
    let cfg2 = NodeSpec::listed(2, dirs[1].path(), &ring).config();
    let cfg3 = NodeSpec::joiner(3, dirs[2].path(), p3, &ring).config();

    const ROWS: i64 = 400;
    const BEFORE_JOIN: usize = 50;
    let outs: [Collected; 3] = Default::default();
    let gate = Arc::new(tokio::sync::Notify::new());
    let source = GatedSource {
        inner: VecSource::paced(one_row_batches(0..ROWS), Duration::from_millis(20)),
        open_after: BEFORE_JOIN,
        gate: Arc::clone(&gate),
        open: false,
    };
    let cancel = CancellationToken::new();
    let slot1 = Slot::default();

    let delivered = || -> Vec<i64> {
        let mut seen: Vec<i64> = outs.iter().flat_map(|o| int_column(o, "amount")).collect();
        seen.sort_unstable();
        seen.dedup();
        seen
    };

    let node3 = async {
        wait_until("the rows before the join in the sinks", SETTLE, || {
            delivered().len() >= BEFORE_JOIN
        })
        .await;
        fail_fast(
            "node 3",
            run_cluster_workflows(
                vec![partitioned_workflow(VecSource::new(vec![]), &outs[2])],
                &cfg3,
                cancel.clone(),
                None,
            ),
        )
        .await
    };
    let scenario = async {
        let ctrl1 = controller(&slot1, 1).await;
        wait_until("node 3 to become a voter", Duration::from_secs(30), || {
            voter_ids(&ctrl1) == vec![1, 2, 3]
        })
        .await;
        wait_until("node 1's ring to hold node 3", SETTLE, || {
            ctrl1.exchange_router().members_snapshot().len() == 3
        })
        .await;
        gate.notify_one();
        let all: Vec<i64> = (0..ROWS).collect();
        wait_until(
            "every streamed row in some sink",
            Duration::from_secs(40),
            || delivered() == all,
        )
        .await;
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![partitioned_workflow(source, &outs[0])],
                &cfg1,
                cancel.clone(),
                Some(slot1.clone())
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![partitioned_workflow(VecSource::new(vec![]), &outs[1])],
                &cfg2,
                cancel.clone(),
                None
            )
        ),
        node3,
        scenario,
    );

    let on_node3 = string_column(&outs[2], "customer_id");
    assert!(
        !int_column(&outs[2], "amount").is_empty(),
        "node 3 received no row"
    );
    for customer in &on_node3 {
        assert_eq!(
            owner_of(customer, 3),
            2,
            "node 3 holds {customer}, which ordinal 2 of three does not own"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_dag_transforms_component_across_partition_by_link_and_captures_dlq() {
    use saci::service::DlqRegistry;

    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let dlq_dir1 = TempDir::new().unwrap();
    let dlq_dir2 = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<2>());

    let workflow = |dlq_dir: &Path| {
        format!(
            r#"
workflow "xform_dlq" {{
    dlq "redb" {{
        directory "{}"
    }}
    schema "InputOrder" {{
        field "customer_id" type="utf8" nullable=#false
        field "amount" type="int64" nullable=#false
    }}
    schema "EnrichedOrder" {{
        field "customer_id" type="utf8" nullable=#true
        field "doubled" type="int64" nullable=#true
    }}
    source "src" connector="test-src" component="InputOrder"
    operator "proj" kind="project" component="InputOrder" into="EnrichedOrder" {{
        config {{
            select "customer_id"
            select "amount * 2 AS doubled"
        }}
    }}
    sink "ok_out" connector="test-sink" component="EnrichedOrder"
    sink "fail_out" connector="test-fail-sink" component="EnrichedOrder" {{
        retry max_attempts=1
    }}
    link from="src" to="proj"
    link from="proj" to="ok_out" partition_by="customer_id"
    link from="proj" to="fail_out" partition_by="customer_id"
}}
"#,
            dlq_dir.display().to_string().replace('\\', "\\\\")
        )
    };
    let cfg1 = ServiceConfig::from_kdl(
        &NodeSpec::listed(1, dir1.path(), &ring).kdl(&workflow(dlq_dir1.path())),
    )
    .unwrap();
    let cfg2 = ServiceConfig::from_kdl(
        &NodeSpec::listed(2, dir2.path(), &ring).kdl(&workflow(dlq_dir2.path())),
    )
    .unwrap();
    cfg1.validate().unwrap();
    cfg2.validate().unwrap();

    let enriched_schema = Arc::new(Schema::new(vec![
        Field::new("customer_id", DataType::Utf8, true),
        Field::new("doubled", DataType::Int64, true),
    ]));
    let ok1 = Collected::default();
    let ok2 = Collected::default();
    let dlq_reg1 = Arc::new(DlqRegistry::from_config(&cfg1));
    let dlq_reg2 = Arc::new(DlqRegistry::from_config(&cfg2));
    let build = |rows, ok: &Collected, dlq: &Arc<DlqRegistry>, cfg: &ServiceConfig| {
        ServiceBuilder::new()
            .connector(TestConnector::Rows(rows))
            .connector(TestConnector::Collect(
                Arc::clone(ok),
                Arc::clone(&enriched_schema),
            ))
            .connector(TestConnector::Reject(Arc::clone(&enriched_schema)))
            .dlq_registry(Arc::clone(dlq))
            .build(cfg)
            .unwrap()
    };
    let built1 = build(
        vec![("c1", 5), ("c2", 10), ("c3", 15)],
        &ok1,
        &dlq_reg1,
        &cfg1,
    );
    let built2 = build(vec![("c4", 20)], &ok2, &dlq_reg2, &cfg2);

    let dlq_rows = || {
        dlq_reg1.get("xform_dlq").map_or(0, |d| d.summary().rows)
            + dlq_reg2.get("xform_dlq").map_or(0, |d| d.summary().rows)
    };
    let cancel = CancellationToken::new();
    let scenario = async {
        wait_until(
            "4 transformed rows and 4 dead-lettered rows",
            SETTLE,
            || row_count(&ok1) + row_count(&ok2) == 4 && dlq_rows() == 4,
        )
        .await;
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(built1, &cfg1, cancel.clone(), None)
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(built2, &cfg2, cancel.clone(), None)
        ),
        scenario,
    );

    let mut doubled = int_column(&ok1, "doubled");
    doubled.extend(int_column(&ok2, "doubled"));
    doubled.sort_unstable();
    assert_eq!(doubled, vec![10, 20, 30, 40]);
    assert_eq!(
        dlq_rows(),
        4,
        "every row the failing sink refused is dead-lettered once"
    );
}

struct FailFirstBatchSystem {
    failed_once: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl saci::System for FailFirstBatchSystem {
    fn meta(&self) -> saci::SystemMeta {
        saci::SystemMeta::new("fail_first").reads_all_named("Order")
    }

    async fn run(&self, _data: &mut Dataset) -> SaciResult<()> {
        if !self.failed_once.swap(true, Ordering::SeqCst) {
            return Err(saci::SaciError::generic("transient processor failure"));
        }
        Ok(())
    }
}

#[tokio::test]
async fn cluster_dag_route_branch_and_processor_error_recovery() {
    use saci::operators::{BranchRule, RouteMode, RouteSystem};

    let dir = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<1>());
    let cfg = NodeSpec::listed(1, dir.path(), &ring).config();

    let high_rows = Collected::default();
    let std_rows = Collected::default();

    let mut proc_pipeline = Pipeline::new("route_and_recover")
        .system(FailFirstBatchSystem {
            failed_once: std::sync::atomic::AtomicBool::new(false),
        })
        .system(
            RouteSystem::new(
                "Order",
                vec![BranchRule::parse("high", "amount >= 100").unwrap()],
            )
            .unwrap()
            .mode(RouteMode::Row)
            .exclusive(true)
            .default_branch("standard"),
        );
    proc_pipeline
        .data_mut()
        .register_schema("Order", order_schema())
        .unwrap();

    let dag = BuiltWorkflow::builder("w")
        .source(
            "in",
            "Order",
            VecSource::new(vec![
                // Batch 1 hits FailFirstBatchSystem; the dataset is cleared.
                make_orders(&[("poison", 999)]),
                // Batch 2 succeeds and splits across the branches.
                make_orders(&[("vip", 250), ("regular", 25)]),
            ]),
        )
        .processor("proc", proc_pipeline)
        .sink(
            "high_out",
            "Order",
            CollectingSink::new(Arc::clone(&high_rows)),
        )
        .sink(
            "std_out",
            "Order",
            CollectingSink::new(Arc::clone(&std_rows)),
        )
        .link("in", "proc")
        .link_branch("proc", "high_out", "high")
        .link_branch("proc", "std_out", "standard")
        .build()
        .unwrap();

    let cancel = CancellationToken::new();
    let scenario = async {
        wait_until("one row on each branch", SETTLE, || {
            row_count(&high_rows) == 1 && row_count(&std_rows) == 1
        })
        .await;
        cancel.cancel();
    };

    let (stats, ()) = tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(vec![dag], &cfg, cancel.clone(), None)
        ),
        scenario
    );
    assert_eq!(stats.batches_failed, 1, "only batch 1 fails");
    assert_eq!(string_column(&high_rows, "customer_id"), vec!["vip"]);
    assert_eq!(string_column(&std_rows, "customer_id"), vec!["regular"]);
}

// ── Registered batches and accumulators ───────────────────────────────────────

fn accumulator_rows() -> Vec<WindowAccumulator> {
    let row = |key_hash, count, sum, min, max| WindowAccumulator {
        version: Some(CURRENT_ACCUMULATOR_VERSION),
        source_component: "Order".to_string(),
        window_id: 1,
        key_hash,
        count,
        sum_f64: Some(sum),
        min_f64: Some(min),
        max_f64: Some(max),
        session_start_ts: None,
        session_end_ts: None,
        finalized_at_watermark: None,
    };
    vec![row(0, 3, 15.0, 2.0, 8.0), row(1, 4, 20.0, 5.0, 5.0)]
}

/// `(key_hash, count, sum_f64)` of every row of an accumulator batch.
fn accumulator_summary(batch: &RecordBatch) -> Vec<(i64, i64, f64)> {
    let int = |name| {
        batch
            .column_by_name(name)
            .expect("accumulator column")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64")
            .clone()
    };
    let (key_hash, count) = (int("key_hash"), int("count"));
    let sum = batch
        .column_by_name("sum_f64")
        .expect("sum column")
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("float64")
        .clone();
    (0..batch.num_rows())
        .map(|i| (key_hash.value(i), count.value(i), sum.value(i)))
        .collect()
}

fn ipc_of(batch: &RecordBatch) -> Vec<u8> {
    let mut bytes = Vec::new();
    {
        let mut w = StreamWriter::try_new(Cursor::new(&mut bytes), &batch.schema()).unwrap();
        w.write(batch).unwrap();
        w.finish().unwrap();
    }
    bytes
}

/// Register a two-row master batch, claim it for a departed instance and
/// save that claim's accumulator. Answers the claim and the instance.
async fn seed_departed_claim(
    store: &RedbSharedStore,
) -> (saci::distributed::partition::BatchClaim, Uuid) {
    let batch = make_orders(&[("alpha", 1), ("beta", 2)]);
    store
        .register_master_batch(10, "Order".to_string(), 1, ipc_of(&batch), 2)
        .await
        .unwrap();
    let old_instance = Uuid::now_v7();
    let claim = store
        .claim_next_batch(old_instance)
        .await
        .unwrap()
        .expect("claim must exist");
    let loaded = store.load_claimed_batch(&claim).await.unwrap();
    assert_eq!(loaded.expect("hydrated batch").num_rows(), 2);

    let mut acc = Dataset::new();
    acc.register::<WindowAccumulator>().unwrap();
    acc.append::<WindowAccumulator>(&accumulator_rows())
        .unwrap();
    save_accumulator_state(store, claim.claim_id, &acc, None, None)
        .await
        .unwrap();
    (claim, old_instance)
}

/// A dynamic joiner the leader committed as a learner before its start
/// failed keeps its files, and its next start asks for the promotion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admitted_learner_joiner_is_promoted_on_restart() {
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let [a1] = reserve_ports::<1>();
    let ring = peers(&[a1]);
    let cfg1 = NodeSpec::listed(1, dir1.path(), &ring).config();
    let slot1 = Slot::default();
    let cancel = CancellationToken::new();

    let node1 = fail_fast(
        "node 1",
        run_cluster_workflows(vec![idle()], &cfg1, cancel.clone(), Some(slot1.clone())),
    );
    let scenario = async {
        let ctrl1 = controller(&slot1, 1).await;
        agreed_leader(&[&ctrl1]).await;

        // Node 2 is committed as a learner, then stops as a failed start would.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind raft");
        let addr2 = listener.local_addr().expect("raft addr");
        let d2 = try_start_driver_on(
            2,
            dir2.path(),
            listener,
            HashMap::from([(1, a1.to_string()), (2, addr2.to_string())]),
            DriverOpts::default(),
        )
        .await
        .expect("start node 2's driver");
        ctrl1
            .join(2, addr2.to_string(), false)
            .await
            .expect("learner join");
        wait_until("node 2 as a learner on both nodes", SETTLE, || {
            d2.handle
                .membership()
                .learners
                .iter()
                .any(|(id, _)| *id == 2)
                && ctrl1.members().learners.iter().any(|(id, _)| *id == 2)
        })
        .await;
        d2.stop().await;
        // The test driver names its state machine file differently.
        std::fs::rename(
            dir2.path().join("app.redb"),
            dir2.path().join("cluster-app.redb"),
        )
        .unwrap();
        std::fs::write(dir2.path().join("bootstrap.lock"), "joined").unwrap();
        std::fs::write(dir2.path().join("node-id"), "2").unwrap();

        let cfg2 = NodeSpec::joiner(2, dir2.path(), addr2, &ring).config();
        let node2 = async {
            let deadline = Instant::now() + SETTLE;
            loop {
                match run_cluster_workflows(vec![idle()], &cfg2, cancel.clone(), None).await {
                    Ok(stats) => break stats,
                    Err(e)
                        if e.to_string().contains("ArrowRaftDriver::start failed")
                            && Instant::now() < deadline =>
                    {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(e) => panic!("node 2 runner failed: {e}"),
                }
            }
        };
        let promoted = async {
            wait_until("node 2 promoted to a voter", SETTLE, || {
                voter_ids(&ctrl1).contains(&2)
            })
            .await;
            cancel.cancel();
        };
        tokio::join!(node2, promoted);
    };
    tokio::join!(node1, scenario);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dynamic_join_leave_and_rebalance_over_http_and_raft() {
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let [a1, p2] = reserve_ports::<2>();
    let ring = peers(&[a1]);
    let cfg1 = NodeSpec::listed(1, dir1.path(), &ring)
        .no_auto_rebalance()
        .config();
    let cfg2 = NodeSpec::joiner(2, dir2.path(), p2, &ring)
        .no_auto_rebalance()
        .config();

    let slot1 = Slot::default();
    let slot2 = Slot::default();
    let cancel = CancellationToken::new();
    let node2_start = tokio::sync::Notify::new();

    let node2 = async {
        tokio::select! {
            () = node2_start.notified() => {
                fail_fast(
                    "node 2",
                    run_cluster_workflows(vec![idle()], &cfg2, cancel.clone(), Some(slot2.clone())),
                )
                .await
            }
            () = cancel.cancelled() => ClusterStats::default(),
        }
    };

    let scenario = async {
        let ctrl1 = controller(&slot1, 1).await;
        agreed_leader(&[&ctrl1]).await;
        let store: &Arc<RedbSharedStore> = ctrl1.store();
        let (claim, old_instance) = seed_departed_claim(store).await;

        // Node 2 joins through node 1 at start.
        node2_start.notify_one();
        let ctrl2 = controller(&slot2, 2).await;
        wait_until("node 2 as a voter on both nodes", SETTLE, || {
            voter_ids(&ctrl1) == vec![1, 2] && voter_ids(&ctrl2) == vec![1, 2]
        })
        .await;

        let (base, http) = serve_http(1, &slot1).await;
        let client = reqwest::Client::new();

        let status_val: serde_json::Value = client
            .get(format!("{base}/status"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(status_val.get("cluster").is_none());

        let members: ClusterMembersResponse = client
            .get(format!("{base}/api/cluster/members"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(members.partition_count, 2);
        assert_eq!(members.partition_ordinal, Some(0));
        assert_eq!(members.voters.len(), 2);
        assert_eq!(
            members.instance_id.as_deref(),
            Some(ctrl1.instance_id().to_string().as_str())
        );

        let rebalanced: ClusterMutationResponse = client
            .post(format!("{base}/api/cluster/rebalance"))
            .json(&ClusterRebalanceRequest {
                removed_instances: vec![old_instance.to_string()],
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(rebalanced.status, "ok");
        assert_eq!(
            rebalanced.message,
            "rebalanced 1 released claim(s) and 2 accumulator shard(s)"
        );

        // Each key moved to the shard its hash names, intact.
        let shard = |ordinal| async move {
            load_accumulator_state(store.as_ref(), partition_accumulator_claim_id(ordinal))
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("shard {ordinal} must exist"))
        };
        assert_eq!(accumulator_summary(&shard(0).await), vec![(0, 3, 15.0)]);
        assert_eq!(accumulator_summary(&shard(1).await), vec![(1, 4, 20.0)]);
        assert!(
            load_accumulator_state(store.as_ref(), claim.claim_id)
                .await
                .unwrap()
                .is_none(),
            "the departed claim's accumulator was consumed by the rebalance"
        );

        // The departed instance no longer holds its claim.
        assert!(store.ack_claim(claim.claim_id, old_instance).await.is_err());
        assert!(
            store
                .renew_claim(claim.claim_id, old_instance)
                .await
                .is_err()
        );
        let reclaimed = store
            .claim_next_batch(Uuid::now_v7())
            .await
            .unwrap()
            .expect("released claim must be pending");
        assert_eq!(reclaimed.batch_id, 10);

        let leave = client
            .post(format!("{base}/api/cluster/leave"))
            .json(&ClusterLeaveRequest { node_id: 2 })
            .send()
            .await
            .unwrap();
        assert_eq!(leave.status(), StatusCode::OK);
        let left: ClusterMutationResponse = leave.json().await.unwrap();
        assert_eq!(left.members.voters.len(), 1);
        assert_eq!(left.members.partition_count, 1);

        let bad_join = client
            .post(format!("{base}/api/cluster/join"))
            .json(&ClusterJoinRequest {
                node_id: 3,
                addr: "   ".to_string(),
                voter: true,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(bad_join.status(), StatusCode::BAD_REQUEST);

        http.abort();
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(vec![idle()], &cfg1, cancel.clone(), Some(slot1.clone()))
        ),
        node2,
        scenario,
    );
}

/// With `auto_rebalance` on, the leader re-shards accumulators when a voter
/// joins, with no rebalance call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_rebalance_reshards_without_a_manual_call() {
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let [a1, p2] = reserve_ports::<2>();
    let ring = peers(&[a1]);
    let cfg1 = NodeSpec::listed(1, dir1.path(), &ring).config();
    let cfg2 = NodeSpec::joiner(2, dir2.path(), p2, &ring).config();

    let slot1 = Slot::default();
    let cancel = CancellationToken::new();
    let node2_start = tokio::sync::Notify::new();
    let node2 = async {
        tokio::select! {
            () = node2_start.notified() => {
                fail_fast("node 2", run_cluster_workflows(vec![idle()], &cfg2, cancel.clone(), None)).await
            }
            () = cancel.cancelled() => ClusterStats::default(),
        }
    };
    let scenario = async {
        let ctrl1 = controller(&slot1, 1).await;
        agreed_leader(&[&ctrl1]).await;
        let store = Arc::clone(ctrl1.store());
        seed_departed_claim(&store).await;
        node2_start.notify_one();
        wait_until("node 2 as a voter", SETTLE, || {
            voter_ids(&ctrl1) == vec![1, 2]
        })
        .await;

        let deadline = Instant::now() + SETTLE;
        loop {
            let s0 = load_accumulator_state(store.as_ref(), partition_accumulator_claim_id(0))
                .await
                .unwrap();
            let s1 = load_accumulator_state(store.as_ref(), partition_accumulator_claim_id(1))
                .await
                .unwrap();
            if let (Some(s0), Some(s1)) = (s0, s1) {
                assert_eq!(accumulator_summary(&s0), vec![(0, 3, 15.0)]);
                assert_eq!(accumulator_summary(&s1), vec![(1, 4, 20.0)]);
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for both shards"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // Node 2 leaves: the leader folds both shards back into shard 0.
        ctrl1.leave(2).await.expect("leave of node 2");
        let deadline = Instant::now() + SETTLE;
        while store.rebalanced_width().await.unwrap() != Some(1) {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for rebalanced width 1 after the leave"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let s0 = load_accumulator_state(store.as_ref(), partition_accumulator_claim_id(0))
            .await
            .unwrap()
            .expect("shard 0 after the leave");
        assert_eq!(accumulator_summary(&s0), vec![(0, 3, 15.0), (1, 4, 20.0)]);
        let s1 = load_accumulator_state(store.as_ref(), partition_accumulator_claim_id(1))
            .await
            .unwrap();
        assert!(s1.is_none(), "shard 1 outlived the leave");
        cancel.cancel();
    };
    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(vec![idle()], &cfg1, cancel.clone(), Some(slot1.clone()))
        ),
        node2,
        scenario,
    );
}

/// Folds each `Order` row into one `WindowAccumulator` row after `delay`:
/// `key_hash = amount % 8`, `count = 1`, `sum_f64 = amount`. Counts the rows
/// it folded into `rows`.
struct FoldOrders {
    rows: Arc<AtomicUsize>,
    delay: Duration,
}

#[async_trait]
impl saci::System for FoldOrders {
    fn meta(&self) -> saci::SystemMeta {
        saci::SystemMeta::new("fold_orders")
            .reads_all_named("Order")
            .writes_all::<WindowAccumulator>()
    }

    async fn run(&self, data: &mut Dataset) -> SaciResult<()> {
        tokio::time::sleep(self.delay).await;
        let amounts: Vec<i64> = match data.batch_named("Order") {
            Ok(batch) => batch
                .column_by_name("amount")
                .expect("amount column")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
                .values()
                .to_vec(),
            Err(_) => Vec::new(),
        };
        let folded: Vec<WindowAccumulator> = amounts
            .iter()
            .map(|&amount| WindowAccumulator {
                version: Some(CURRENT_ACCUMULATOR_VERSION),
                source_component: "Order".to_string(),
                window_id: 1,
                key_hash: amount.rem_euclid(8),
                count: 1,
                sum_f64: Some(amount as f64),
                min_f64: Some(amount as f64),
                max_f64: Some(amount as f64),
                session_start_ts: None,
                session_end_ts: None,
                finalized_at_watermark: None,
            })
            .collect();
        data.append::<WindowAccumulator>(&folded)?;
        self.rows.fetch_add(amounts.len(), Ordering::SeqCst);
        Ok(())
    }
}

/// A registered-batch workflow folding every row into its accumulator chain.
fn folding_batch_workflow(rows: &Arc<AtomicUsize>) -> BuiltWorkflow {
    let mut pipeline = Pipeline::new("fold").system(FoldOrders {
        rows: Arc::clone(rows),
        delay: Duration::from_millis(100),
    });
    pipeline
        .data_mut()
        .register_schema("Order", order_schema())
        .unwrap();
    pipeline.data_mut().register::<WindowAccumulator>().unwrap();
    BuiltWorkflow::builder("batch")
        .processor("proc", pipeline)
        .build()
        .unwrap()
}

/// A voter joining while registered batches run, and the re-shard its join
/// and a manual rebalance trigger, keep every folded row in exactly one
/// accumulator shard: per key, the shards' count and sum equal the ids that
/// hash to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_under_load_rebalance_preserves_accumulator_totals() {
    const IDS: i64 = 60;
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let [a1, a2, p3] = reserve_ports::<3>();
    let ring = peers(&[a1, a2]);
    let cfg1 = NodeSpec::listed(1, dirs[0].path(), &ring).config();
    let cfg2 = NodeSpec::listed(2, dirs[1].path(), &ring).config();
    let cfg3 = NodeSpec::joiner(3, dirs[2].path(), p3, &ring).config();
    let slots = [Slot::default(), Slot::default()];
    let folded = Arc::new(AtomicUsize::new(0));
    let cancel = CancellationToken::new();
    let node3_start = tokio::sync::Notify::new();

    let node3 = async {
        tokio::select! {
            () = node3_start.notified() => {
                fail_fast(
                    "node 3",
                    run_cluster_workflows(
                        vec![folding_batch_workflow(&folded)],
                        &cfg3,
                        cancel.clone(),
                        None,
                    ),
                )
                .await
            }
            () = cancel.cancelled() => ClusterStats::default(),
        }
    };

    let scenario = async {
        let ctrl1 = controller(&slots[0], 1).await;
        let ctrl2 = controller(&slots[1], 2).await;
        let leader = agreed_leader(&[&ctrl1, &ctrl2]).await;
        let leader_ctrl = if leader == 1 { &ctrl1 } else { &ctrl2 };
        for id in 0..IDS {
            let batch = make_orders(&[(&format!("c{id}"), id)]);
            leader_ctrl
                .store()
                .register_master_batch(id as u64, "Order".to_string(), 1, ipc_of(&batch), 1)
                .await
                .unwrap();
            if id == 20 {
                node3_start.notify_one();
            }
        }
        wait_until("node 3 as a voter and every row folded", SETTLE * 2, || {
            voter_ids(&ctrl1) == vec![1, 2, 3] && folded.load(Ordering::SeqCst) >= IDS as usize
        })
        .await;

        // A save a rebalance fenced is retried from the shard, so totals are
        // read once a rebalance has folded every chain head into the shards.
        let store = Arc::clone(ctrl1.store());
        let deadline = Instant::now() + SETTLE * 2;
        let per_key = loop {
            match ctrl1.rebalance(vec![]).await {
                Ok(_) => {
                    let mut per_key: BTreeMap<i64, (i64, f64)> = BTreeMap::new();
                    for ordinal in 0..3 {
                        let shard = load_accumulator_state(
                            store.as_ref(),
                            partition_accumulator_claim_id(ordinal),
                        )
                        .await
                        .unwrap();
                        for (key, count, sum) in
                            shard.as_ref().map_or_else(Vec::new, accumulator_summary)
                        {
                            let entry = per_key.entry(key).or_default();
                            entry.0 += count;
                            entry.1 += sum;
                        }
                    }
                    if per_key.values().map(|(count, _)| count).sum::<i64>() >= IDS {
                        break per_key;
                    }
                }
                Err(e) => eprintln!("rebalance not applied yet: {e}"),
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for the shards to hold all {IDS} rows"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        };

        let expected: BTreeMap<i64, (i64, f64)> = (0..8)
            .map(|k| {
                let ids: Vec<i64> = (0..IDS).filter(|id| id % 8 == k).collect();
                (k, (ids.len() as i64, ids.iter().sum::<i64>() as f64))
            })
            .collect();
        assert_eq!(per_key, expected, "per-key accumulator totals");
        assert_eq!(store.rebalanced_width().await.unwrap(), Some(3));
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![folding_batch_workflow(&folded)],
                &cfg1,
                cancel.clone(),
                Some(slots[0].clone())
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![folding_batch_workflow(&folded)],
                &cfg2,
                cancel.clone(),
                Some(slots[1].clone())
            )
        ),
        node3,
        scenario,
    );
}

/// A claim taken through a follower's store hydrates from that follower's
/// replica at once: the claim scan found the batch there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_claim_hydrates_rows() {
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<2>());
    let cfg1 = NodeSpec::listed(1, dir1.path(), &ring).config();
    let cfg2 = NodeSpec::listed(2, dir2.path(), &ring).config();
    let slots = [Slot::default(), Slot::default()];
    let cancel = CancellationToken::new();

    let scenario = async {
        let ctrls = [
            controller(&slots[0], 1).await,
            controller(&slots[1], 2).await,
        ];
        let leader = agreed_leader(&[&ctrls[0], &ctrls[1]]).await;
        let (leader_ctrl, follower_ctrl) = if leader == 1 {
            (&ctrls[0], &ctrls[1])
        } else {
            (&ctrls[1], &ctrls[0])
        };
        let batch = make_orders(&[("a", 1), ("b", 2), ("c", 3), ("d", 4)]);
        leader_ctrl
            .store()
            .register_master_batch(
                7,
                "Order".to_string(),
                1,
                ipc_of(&batch),
                batch.num_rows() as u32,
            )
            .await
            .unwrap();

        let follower = follower_ctrl.store();
        let deadline = Instant::now() + SETTLE;
        let claim = loop {
            if let Some(claim) = follower.claim_next_batch(Uuid::now_v7()).await.unwrap() {
                break claim;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for a claim on the follower"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        let rows = follower
            .load_claimed_batch(&claim)
            .await
            .expect("hydration succeeds on the follower")
            .expect("the claimed range has rows");
        let range = claim.row_range.clone();
        assert_eq!(rows.num_rows(), (range.end - range.start) as usize);
        assert_eq!(rows, batch.slice(range.start as usize, rows.num_rows()));
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(vec![idle()], &cfg1, cancel.clone(), Some(slots[0].clone()))
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(vec![idle()], &cfg2, cancel.clone(), Some(slots[1].clone()))
        ),
        scenario,
    );
}

// ── Membership ────────────────────────────────────────────────────────────────

/// A learner joins, is promoted and leaves through whichever node follows the
/// leader at that step, over the CLI and HTTP, so every change is forwarded;
/// then a voter leaves through the other node, and the last voter is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_forwarded_learner_promotion_cli_and_last_voter_guard() {
    use saci::service::cli::{ClusterCmd, GlobalOpts, commands::cluster::run as run_cluster_cli};

    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let dir3 = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<2>());
    let cfg1 = NodeSpec::listed(1, dir1.path(), &ring).config();
    let cfg2 = NodeSpec::listed(2, dir2.path(), &ring).config();

    let slot1 = Slot::default();
    let slot2 = Slot::default();
    let cancel = CancellationToken::new();

    // Node 3's Raft listener is up before the join, so the leader can
    // replicate to it.
    let ring_peers: HashMap<u64, String> = ring
        .iter()
        .map(|(id, addr)| (*id, addr.to_string()))
        .collect();
    let (d3, p3, _tasks3) = start_driver(3, dir3.path(), ring_peers).await;

    let scenario = async {
        let ctrl1 = controller(&slot1, 1).await;
        let ctrl2 = controller(&slot2, 2).await;
        let ctrls = [&*ctrl1, &*ctrl2];
        let (url1, http1) = serve_http(1, &slot1).await;
        let (url2, http2) = serve_http(2, &slot2).await;
        let urls = [url1, url2];
        let global = GlobalOpts {
            config: std::path::PathBuf::from("unused.kdl"),
        };
        let client = reqwest::Client::new();
        // The node following the leader both nodes name, and its base URL.
        let follower = async || {
            let leader = agreed_leader(&ctrls).await;
            let id = if leader == 1 { 2 } else { 1 };
            (id, urls[id as usize - 1].clone())
        };

        // 1. Node 3 joins as a learner through the follower.
        retry_across_elections(&ctrls, "the learner join of node 3", async || {
            let (_, url) = follower().await;
            let join = ClusterCmd::Join {
                node_id: 3,
                addr: p3.to_string(),
                learner: true,
                url: Some(url),
            };
            run_cluster_cli(&global, &join).await
        })
        .await
        .expect("node 3 joins as a learner");
        wait_until("node 3 as a learner on both nodes", SETTLE, || {
            ctrls
                .iter()
                .all(|c| c.members().learners.iter().any(|l| l.0 == 3))
        })
        .await;
        let members: ClusterMembersResponse = client
            .get(format!("{}/api/cluster/members", urls[0]))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(members.voters.len(), 2);
        assert_eq!(members.learners.len(), 1);
        assert_eq!(members.partition_count, 2, "a learner owns no partition");
        wait_until("both exchange rings to exclude the learner", SETTLE, || {
            ctrls
                .iter()
                .all(|c| c.exchange_router().members_snapshot().len() == 2)
        })
        .await;

        // 2. Promote node 3 through the follower.
        retry_across_elections(&ctrls, "the promotion of node 3", async || {
            let (_, url) = follower().await;
            let join = ClusterCmd::Join {
                node_id: 3,
                addr: p3.to_string(),
                learner: false,
                url: Some(url),
            };
            run_cluster_cli(&global, &join).await
        })
        .await
        .expect("node 3 is promoted");
        wait_until("node 3 promoted and in both rings", SETTLE, || {
            ctrls.iter().all(|c| {
                voter_ids(c) == vec![1, 2, 3] && c.exchange_router().members_snapshot().len() == 3
            })
        })
        .await;
        assert_eq!(ctrl1.key_partition().expect("voter").num_instances, 3);

        // A voter cannot be demoted back to a learner.
        let (status, body) = retry_across_elections(&ctrls, "the demotion of node 3", async || {
            let (_, url) = follower().await;
            let demote = ClusterJoinRequest {
                node_id: 3,
                addr: p3.to_string(),
                voter: false,
            };
            post_json(&client, &format!("{url}/api/cluster/join"), &demote).await
        })
        .await
        .expect("the demotion is answered");
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(body.contains("cannot be demoted"), "{body}");
        assert_eq!(voter_ids(&ctrl1), vec![1, 2, 3]);

        let (_, url) = follower().await;
        run_cluster_cli(&global, &ClusterCmd::Members { url: Some(url) })
            .await
            .unwrap();
        retry_across_elections(&ctrls, "the rebalance", async || {
            let (_, url) = follower().await;
            let rebalance = ClusterCmd::Rebalance {
                removed_instances: vec![],
                url: Some(url),
            };
            run_cluster_cli(&global, &rebalance).await
        })
        .await
        .expect("the rebalance");

        // 3. An unknown node is 404 through the follower too.
        let (status, body) = retry_across_elections(&ctrls, "the leave of node 999", async || {
            let (_, url) = follower().await;
            let leave = ClusterLeaveRequest { node_id: 999 };
            post_json(&client, &format!("{url}/api/cluster/leave"), &leave).await
        })
        .await
        .expect("the leave of an unknown node is answered");
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

        // 4. Remove node 3 through the follower.
        retry_across_elections(&ctrls, "the leave of node 3", async || {
            let (_, url) = follower().await;
            let leave = ClusterCmd::Leave {
                node_id: 3,
                url: Some(url),
            };
            run_cluster_cli(&global, &leave).await
        })
        .await
        .expect("node 3 leaves");
        wait_until("node 3 gone from both nodes' voters", SETTLE, || {
            ctrls.iter().all(|c| voter_ids(c) == vec![1, 2])
        })
        .await;

        // Rejoining the removed id through a follower still forwards to the
        // leader and refuses with 409 Conflict.
        let (status, body) = retry_across_elections(&ctrls, "rejoin removed node 3", async || {
            let (_, url) = follower().await;
            let rejoin = ClusterJoinRequest {
                node_id: 3,
                addr: p3.to_string(),
                voter: true,
            };
            post_json(&client, &format!("{url}/api/cluster/join"), &rejoin).await
        })
        .await
        .expect("rejoin of removed node is answered");
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(body.contains("was removed"), "{body}");

        // 5. Remove the follower through the other node, then the last voter
        // is refused.
        let (removed, _) = follower().await;
        let remaining = if removed == 1 { 2 } else { 1 };
        let remaining_url = &urls[remaining as usize - 1];
        let (status, body) = retry_across_elections(
            &ctrls,
            &format!("the leave of node {removed}"),
            async || {
                let leave = ClusterLeaveRequest { node_id: removed };
                post_json(
                    &client,
                    &format!("{remaining_url}/api/cluster/leave"),
                    &leave,
                )
                .await
            },
        )
        .await
        .expect("the leave of the follower is answered");
        assert_eq!(status, StatusCode::OK, "{body}");

        let (status, body) = retry_across_elections(
            &ctrls,
            &format!("the leave of the last voter {remaining}"),
            async || {
                let leave = ClusterLeaveRequest { node_id: remaining };
                post_json(
                    &client,
                    &format!("{remaining_url}/api/cluster/leave"),
                    &leave,
                )
                .await
            },
        )
        .await
        .expect("the leave of the last voter is answered");
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

        http1.abort();
        http2.abort();
        d3.shutdown().await;
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(vec![idle()], &cfg1, cancel.clone(), Some(slot1.clone()))
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(vec![idle()], &cfg2, cancel.clone(), Some(slot2.clone()))
        ),
        scenario,
    );
}

/// A joiner whose only seed is a follower is admitted: the seed forwards the
/// join to the leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dynamic_join_via_follower_seed() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let [a1, a2, p3] = reserve_ports::<3>();
    let ring = peers(&[a1, a2]);
    let cfg1 = NodeSpec::listed(1, dirs[0].path(), &ring).config();
    let cfg2 = NodeSpec::listed(2, dirs[1].path(), &ring).config();
    let slots = [Slot::default(), Slot::default(), Slot::default()];
    let cancel = CancellationToken::new();
    let follower_seed: OnceLock<(u64, SocketAddr)> = OnceLock::new();
    let seed_known = tokio::sync::Notify::new();

    let node3 = async {
        seed_known.notified().await;
        let seed = *follower_seed.get().expect("seed chosen");
        let cfg3 = NodeSpec::joiner(3, dirs[2].path(), p3, &[seed]).config();
        fail_fast(
            "node 3",
            run_cluster_workflows(vec![idle()], &cfg3, cancel.clone(), Some(slots[2].clone())),
        )
        .await
    };
    let scenario = async {
        let ctrl1 = controller(&slots[0], 1).await;
        let ctrl2 = controller(&slots[1], 2).await;
        let leader = agreed_leader(&[&ctrl1, &ctrl2]).await;
        let seed = ring
            .iter()
            .copied()
            .find(|(id, _)| *id != leader)
            .expect("a follower");
        follower_seed.set(seed).unwrap();
        seed_known.notify_one();

        let ctrl3 = controller(&slots[2], 3).await;
        wait_until(
            "node 3 as a voter everywhere",
            Duration::from_secs(30),
            || {
                [&ctrl1, &ctrl2, &ctrl3]
                    .iter()
                    .all(|c| voter_ids(c) == vec![1, 2, 3])
            },
        )
        .await;
        assert_eq!(ctrl3.key_partition().expect("voter").instance_ordinal, 2);
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(vec![idle()], &cfg1, cancel.clone(), Some(slots[0].clone()))
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(vec![idle()], &cfg2, cancel.clone(), Some(slots[1].clone()))
        ),
        node3,
        scenario,
    );
}

/// A join at an address that does not speak the SACI peer protocol, a
/// closed port or the node's own HTTP port, is refused with 400 before the
/// leader commits a learner that can never catch up.
#[tokio::test]
async fn join_at_an_address_nobody_answers_is_refused() {
    with_single_node(async |ctrl, slot, _| {
        let (base, http) = serve_http(1, slot).await;
        let closed = reserve_ports::<1>()[0].to_string();
        let http_addr = base.trim_start_matches("http://").to_string();
        for addr in [closed, http_addr] {
            let response = reqwest::Client::new()
                .post(format!("{base}/api/cluster/join"))
                .json(&ClusterJoinRequest {
                    node_id: 2,
                    addr: addr.clone(),
                    voter: true,
                })
                .send()
                .await
                .unwrap();
            let status = response.status();
            let body = response.text().await.unwrap();
            assert_eq!(status, StatusCode::BAD_REQUEST, "{addr}: {body}");
            assert!(
                body.contains("nothing answers the SACI peer protocol"),
                "{addr}: {body}"
            );
        }
        assert!(
            ctrl.members().learners.is_empty(),
            "no learner was committed"
        );
        http.abort();
    })
    .await;
}

#[tokio::test]
async fn join_with_conflicting_address_is_refused() {
    let dir = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<1>());
    let cfg = NodeSpec::listed(1, dir.path(), &ring).config();
    let slot = Slot::default();
    let cancel = CancellationToken::new();

    let scenario = async {
        let ctrl = controller(&slot, 1).await;
        agreed_leader(&[&ctrl]).await;
        let (base, http) = serve_http(1, &slot).await;
        let response = reqwest::Client::new()
            .post(format!("{base}/api/cluster/join"))
            .json(&ClusterJoinRequest {
                node_id: 1,
                addr: "127.0.0.1:1".to_string(),
                voter: true,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = response.text().await.unwrap();
        assert!(body.contains("already a member"), "{body}");
        assert_eq!(voter_ids(&ctrl), vec![1], "the membership is unchanged");
        http.abort();
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(vec![idle()], &cfg, cancel.clone(), Some(slot.clone()))
        ),
        scenario,
    );
}

/// A node removed with `POST /api/cluster/leave` drains, writes
/// `removed.lock` and returns `Ok` on its own, and the survivors shrink their
/// partition width.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removed_node_drains_and_run_returns_ok() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<3>());
    let cfgs: Vec<ServiceConfig> = (0..3)
        .map(|i| NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring).config())
        .collect();
    let slots = [Slot::default(), Slot::default(), Slot::default()];
    let survivors = CancellationToken::new();
    let node3_cancel = CancellationToken::new();
    let node3_returned = Mutex::new(None::<Instant>);

    let node3 = async {
        let stats = fail_fast(
            "node 3",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[2],
                node3_cancel.clone(),
                Some(slots[2].clone()),
            ),
        )
        .await;
        *node3_returned.lock().unwrap() = Some(Instant::now());
        stats
    };
    let scenario = async {
        let ctrls = [
            controller(&slots[0], 1).await,
            controller(&slots[1], 2).await,
            controller(&slots[2], 3).await,
        ];
        agreed_leader(&[&ctrls[0], &ctrls[1], &ctrls[2]]).await;
        let (base, http) = serve_http(1, &slots[0]).await;
        let leave = reqwest::Client::new()
            .post(format!("{base}/api/cluster/leave"))
            .json(&ClusterLeaveRequest { node_id: 3 })
            .send()
            .await
            .unwrap();
        assert_eq!(leave.status(), StatusCode::OK);

        wait_until(
            "node 3's runner to return by itself",
            Duration::from_secs(15),
            || node3_returned.lock().unwrap().is_some(),
        )
        .await;
        assert!(dirs[2].path().join("removed.lock").exists());
        wait_until("both survivors at partition width 2", SETTLE, || {
            ctrls[..2]
                .iter()
                .all(|c| c.key_partition().is_some_and(|kp| kp.num_instances == 2))
        })
        .await;
        http.abort();
        survivors.cancel();
        // Not needed for node 3, which returned already; cancelled so a
        // regression cannot hang the test.
        node3_cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[0],
                survivors.clone(),
                Some(slots[0].clone())
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[1],
                survivors.clone(),
                Some(slots[1].clone())
            )
        ),
        node3,
        scenario,
    );
}

/// Node 3 streams rows over a `partition_by` link and is removed mid-stream:
/// the rows it had queued for its peers reach them under the survivors' ring,
/// so the sinks hold exactly the rows node 3 read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removed_node_delivers_queued_rows() {
    const ROWS: usize = 200;
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<3>());
    let cfgs: Vec<ServiceConfig> = (0..3)
        .map(|i| NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring).config())
        .collect();
    let slots = [Slot::default(), Slot::default(), Slot::default()];
    let outs: [Collected; 3] = Default::default();
    let source = VecSource::paced(one_row_batches(0..ROWS as i64), Duration::from_millis(30));
    let popped = Arc::clone(&source.popped);
    let survivors = CancellationToken::new();
    let node3_cancel = CancellationToken::new();
    let node3_returned = Mutex::new(false);

    let delivered = || -> Vec<i64> {
        let mut seen: Vec<i64> = outs.iter().flat_map(|o| int_column(o, "amount")).collect();
        seen.sort_unstable();
        seen.dedup();
        seen
    };

    let node3 = async {
        let stats = fail_fast(
            "node 3",
            run_cluster_workflows(
                vec![partitioned_workflow(source, &outs[2])],
                &cfgs[2],
                node3_cancel.clone(),
                Some(slots[2].clone()),
            ),
        )
        .await;
        *node3_returned.lock().unwrap() = true;
        stats
    };
    let scenario = async {
        let ctrls = [
            controller(&slots[0], 1).await,
            controller(&slots[1], 2).await,
            controller(&slots[2], 3).await,
        ];
        let views = [&*ctrls[0], &*ctrls[1], &*ctrls[2]];
        let leader = agreed_leader(&views).await;
        wait_until("50 rows in the sinks", SETTLE, || delivered().len() >= 50).await;
        retry_across_elections(&views, "the leave of node 3", async || {
            ctrls[leader as usize - 1].leave(3).await
        })
        .await
        .expect("leave of node 3");

        wait_until(
            "node 3's runner to return by itself",
            Duration::from_secs(30),
            || *node3_returned.lock().unwrap(),
        )
        .await;
        assert!(dirs[2].path().join("removed.lock").exists());
        let read = popped.load(Ordering::SeqCst);
        assert!(
            read < ROWS,
            "node 3 read all {ROWS} rows before its removal took effect"
        );
        let expected: Vec<i64> = (0..read as i64).collect();
        wait_until(
            &format!("exactly the {read} rows node 3 read in the sinks"),
            SETTLE,
            || delivered() == expected,
        )
        .await;
        survivors.cancel();
        node3_cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![partitioned_workflow(VecSource::new(vec![]), &outs[0])],
                &cfgs[0],
                survivors.clone(),
                Some(slots[0].clone())
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![partitioned_workflow(VecSource::new(vec![]), &outs[1])],
                &cfgs[1],
                survivors.clone(),
                Some(slots[1].clone())
            )
        ),
        node3,
        scenario,
    );
}

/// A learner reads no source; it starts reading once promoted to voter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learner_reads_no_source() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let all = reserve_ports::<3>();
    let ring = peers(&all[..2]);
    let cfg1 = NodeSpec::listed(1, dirs[0].path(), &ring).config();
    let cfg2 = NodeSpec::listed(2, dirs[1].path(), &ring).config();
    // Node 3 lists itself, so it starts without joining and waits to be added.
    let cfg3 = NodeSpec::listed(3, dirs[2].path(), &peers(&all)).config();
    let slots = [Slot::default(), Slot::default(), Slot::default()];
    let cancel = CancellationToken::new();

    let source3 = VecSource::new(vec![]);
    let polls3 = Arc::clone(&source3.polls);
    let node3_workflow = BuiltWorkflow::builder("w")
        .source("in", "Order", source3)
        .sink("out", "Order", CollectingSink::new(Collected::default()))
        .link("in", "out")
        .build()
        .unwrap();

    let scenario = async {
        let ctrl1 = controller(&slots[0], 1).await;
        let ctrl2 = controller(&slots[1], 2).await;
        agreed_leader(&[&ctrl1, &ctrl2]).await;
        let (base, http) = serve_http(1, &slots[0]).await;
        let client = reqwest::Client::new();
        let views = [&*ctrl1, &*ctrl2];
        let join = async |voter: bool| {
            let (status, body) = retry_across_elections(&views, "the join of node 3", async || {
                let join = ClusterJoinRequest {
                    node_id: 3,
                    addr: all[2].to_string(),
                    voter,
                };
                post_json(&client, &format!("{base}/api/cluster/join"), &join).await
            })
            .await
            .expect("the join of node 3 is answered");
            assert_eq!(status, StatusCode::OK, "{body}");
        };

        join(false).await;
        let ctrl3 = controller(&slots[2], 3).await;
        wait_until("node 3 to see itself as a learner", SETTLE, || {
            ctrl3.members().learners.iter().any(|l| l.0 == 3)
        })
        .await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(
            polls3.load(Ordering::SeqCst),
            0,
            "a learner polled its source"
        );

        join(true).await;
        wait_until("the promoted node to read its source", SETTLE, || {
            polls3.load(Ordering::SeqCst) > 0
        })
        .await;
        http.abort();
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(vec![idle()], &cfg1, cancel.clone(), Some(slots[0].clone()))
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(vec![idle()], &cfg2, cancel.clone(), Some(slots[1].clone()))
        ),
        fail_fast(
            "node 3",
            run_cluster_workflows(
                vec![node3_workflow],
                &cfg3,
                cancel.clone(),
                Some(slots[2].clone())
            )
        ),
        scenario,
    );
}

/// Counts the `Order` rows of every claim the registered-batch runner runs.
struct CountRows(Arc<AtomicUsize>);

#[async_trait]
impl saci::System for CountRows {
    fn meta(&self) -> saci::SystemMeta {
        saci::SystemMeta::new("count_rows").reads_all_named("Order")
    }

    async fn run(&self, data: &mut Dataset) -> SaciResult<()> {
        let rows = data.batch_named("Order").map_or(0, RecordBatch::num_rows);
        self.0.fetch_add(rows, Ordering::SeqCst);
        Ok(())
    }
}

/// A registered-batch workflow: one processor counting into `rows`.
fn counting_batch_workflow(rows: &Arc<AtomicUsize>) -> BuiltWorkflow {
    batch_workflow(CountRows(Arc::clone(rows)))
}

/// A registered-batch workflow: one processor running `system` over `Order`.
fn batch_workflow(system: impl saci::System + 'static) -> BuiltWorkflow {
    let mut pipeline = Pipeline::new("count").system(system);
    pipeline
        .data_mut()
        .register_schema("Order", order_schema())
        .unwrap();
    BuiltWorkflow::builder("batch")
        .processor("proc", pipeline)
        .build()
        .unwrap()
}

/// Counts the claims the registered-batch runner starts and finishes, taking
/// `delay` over each.
struct SlowCount {
    started: Arc<AtomicUsize>,
    finished: Arc<AtomicUsize>,
    delay: Duration,
}

#[async_trait]
impl saci::System for SlowCount {
    fn meta(&self) -> saci::SystemMeta {
        saci::SystemMeta::new("slow_count").reads_all_named("Order")
    }

    async fn run(&self, _data: &mut Dataset) -> SaciResult<()> {
        self.started.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        self.finished.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// A learner runs no registered batch: while both voters are busy with one
/// batch each and two more wait, the learner starts none, and the voters
/// finish all four.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learner_runs_no_registered_batch() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let all = reserve_ports::<3>();
    let ring = peers(&all[..2]);
    let cfg1 = NodeSpec::listed(1, dirs[0].path(), &ring).config();
    let cfg2 = NodeSpec::listed(2, dirs[1].path(), &ring).config();
    // Node 3 lists itself, so it starts without joining and waits to be added.
    let cfg3 = NodeSpec::listed(3, dirs[2].path(), &peers(&all)).config();
    let slots = [Slot::default(), Slot::default(), Slot::default()];
    let started: [Arc<AtomicUsize>; 3] = Default::default();
    let finished: [Arc<AtomicUsize>; 3] = Default::default();
    let slow = |i: usize| {
        batch_workflow(SlowCount {
            started: Arc::clone(&started[i]),
            finished: Arc::clone(&finished[i]),
            delay: Duration::from_secs(3),
        })
    };
    let cancel = CancellationToken::new();

    let scenario = async {
        let ctrl1 = controller(&slots[0], 1).await;
        let ctrl2 = controller(&slots[1], 2).await;
        let leader = agreed_leader(&[&ctrl1, &ctrl2]).await;
        let (base, http) = serve_http(1, &slots[0]).await;
        let join = reqwest::Client::new()
            .post(format!("{base}/api/cluster/join"))
            .json(&ClusterJoinRequest {
                node_id: 3,
                addr: all[2].to_string(),
                voter: false,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(join.status(), StatusCode::OK);
        let ctrl3 = controller(&slots[2], 3).await;
        wait_until("node 3 to see itself as a learner", SETTLE, || {
            ctrl3.members().learners.iter().any(|l| l.0 == 3)
        })
        .await;

        let leader_ctrl = if leader == 1 { &ctrl1 } else { &ctrl2 };
        for id in 1..=4 {
            let batch = make_orders(&[(&format!("c{id}"), id)]);
            leader_ctrl
                .store()
                .register_master_batch(id as u64, "Order".to_string(), 1, ipc_of(&batch), 1)
                .await
                .unwrap();
        }
        wait_until("each voter to start a batch", SETTLE, || {
            started[0].load(Ordering::SeqCst) >= 1 && started[1].load(Ordering::SeqCst) >= 1
        })
        .await;
        // Two batches wait while both voters are busy: an idle learner's
        // runner would claim one now, had it been running.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(
            started[2].load(Ordering::SeqCst),
            0,
            "the learner started a registered batch"
        );
        wait_until("the voters to finish all 4 batches", SETTLE, || {
            finished[0].load(Ordering::SeqCst) + finished[1].load(Ordering::SeqCst) == 4
        })
        .await;
        assert_eq!(started[2].load(Ordering::SeqCst), 0);
        http.abort();
        cancel.cancel();
    };

    let (stats1, stats2, stats3, ()) = tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(vec![slow(0)], &cfg1, cancel.clone(), Some(slots[0].clone()))
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(vec![slow(1)], &cfg2, cancel.clone(), Some(slots[1].clone()))
        ),
        fail_fast(
            "node 3",
            run_cluster_workflows(vec![slow(2)], &cfg3, cancel.clone(), Some(slots[2].clone()))
        ),
        scenario,
    );
    assert_eq!(stats3.batches_processed, 0, "the learner processed a batch");
    assert!(
        stats1.batches_processed + stats2.batches_processed >= 1,
        "the voters processed no batch"
    );
}

/// Every node resyncs its exchange ring when the membership changes, not only
/// the leader and not only with `auto_rebalance` on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exchange_ring_converges_on_bystander_nodes() {
    let dirs: [TempDir; 4] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<3>());
    let cfgs: Vec<ServiceConfig> = (0..3)
        .map(|i| {
            NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring)
                .no_auto_rebalance()
                .config()
        })
        .collect();
    let slots = [Slot::default(), Slot::default(), Slot::default()];
    let cancel = CancellationToken::new();
    let ring_peers: HashMap<u64, String> = ring
        .iter()
        .map(|(id, addr)| (*id, addr.to_string()))
        .collect();
    let (d4, p4, _tasks4) = start_driver(4, dirs[3].path(), ring_peers).await;

    let scenario = async {
        let ctrls = [
            controller(&slots[0], 1).await,
            controller(&slots[1], 2).await,
            controller(&slots[2], 3).await,
        ];
        let views = [&*ctrls[0], &*ctrls[1], &*ctrls[2]];
        let leader = agreed_leader(&views).await;
        retry_across_elections(&views, "the join of node 4", async || {
            ctrls[leader as usize - 1]
                .join(4, p4.to_string(), true)
                .await
        })
        .await
        .expect("node 4 joins");
        let bystander = ctrls
            .iter()
            .find(|c| c.node_id() != leader)
            .expect("a node other than the leader");
        wait_until(
            &format!(
                "bystander node {}'s ring to hold node 4",
                bystander.node_id()
            ),
            SETTLE,
            || bystander.exchange_router().members_snapshot().len() == 4,
        )
        .await;
        d4.shutdown().await;
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[0],
                cancel.clone(),
                Some(slots[0].clone())
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[1],
                cancel.clone(),
                Some(slots[1].clone())
            )
        ),
        fail_fast(
            "node 3",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[2],
                cancel.clone(),
                Some(slots[2].clone())
            )
        ),
        scenario,
    );
}

/// The leader removing itself hands leadership to a survivor, both survivors
/// shrink to two partitions, and the old leader drains, writes `removed.lock`
/// and returns `Ok` on its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leave_of_leader_elects_new_leader_and_shrinks_partition_count() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<3>());
    let cfgs: Vec<ServiceConfig> = (0..3)
        .map(|i| NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring).config())
        .collect();
    let slots = [Slot::default(), Slot::default(), Slot::default()];
    let cancel = CancellationToken::new();
    let returned: [Mutex<bool>; 3] = Default::default();
    let node = |i: usize| {
        let (cfg, slot, returned, cancel) = (&cfgs[i], &slots[i], &returned[i], &cancel);
        async move {
            let label = format!("node {}", i + 1);
            fail_fast(
                &label,
                run_cluster_workflows(vec![idle()], cfg, cancel.clone(), Some(slot.clone())),
            )
            .await;
            *returned.lock().unwrap() = true;
        }
    };

    let scenario = async {
        let ctrls = [
            controller(&slots[0], 1).await,
            controller(&slots[1], 2).await,
            controller(&slots[2], 3).await,
        ];
        let old_leader = agreed_leader(&[&ctrls[0], &ctrls[1], &ctrls[2]]).await;
        let survivors: Vec<&ClusterController> = ctrls
            .iter()
            .filter(|c| c.node_id() != old_leader)
            .map(AsRef::as_ref)
            .collect();
        survivors[0]
            .leave(old_leader)
            .await
            .expect("the leader leaves");

        // Right after the commit the survivors may still name the old
        // leader; wait for them to agree on a different one.
        wait_until("the survivors to agree on a new leader", SETTLE, || {
            let seen: BTreeSet<Option<u64>> =
                survivors.iter().map(|c| c.members().leader_id).collect();
            seen.len() == 1
                && seen
                    .first()
                    .is_some_and(|l| l.is_some_and(|id| id != old_leader))
        })
        .await;
        wait_until("both survivors at partition width 2", SETTLE, || {
            survivors
                .iter()
                .all(|c| c.key_partition().is_some_and(|kp| kp.num_instances == 2))
        })
        .await;
        wait_until(
            &format!("old leader {old_leader}'s runner to return by itself"),
            Duration::from_secs(30),
            || *returned[old_leader as usize - 1].lock().unwrap(),
        )
        .await;
        assert!(
            dirs[old_leader as usize - 1]
                .path()
                .join("removed.lock")
                .exists(),
            "the old leader wrote no removed.lock"
        );
        cancel.cancel();
    };

    tokio::join!(node(0), node(1), node(2), scenario);
}

fn handle_voter_ids(handle: &ArrowRaftDriverHandle) -> Vec<u64> {
    let mut ids: Vec<u64> = handle.membership().voters.iter().map(|v| v.0).collect();
    ids.sort_unstable();
    ids
}

/// Wait until `addr` can be bound again, then release it.
async fn wait_for_port(addr: SocketAddr) {
    wait_until(&format!("{addr} to be free"), SETTLE, || {
        std::net::TcpListener::bind(addr).is_ok()
    })
    .await;
}

/// Start one hand-run driver per directory of `dirs`, as nodes `1..=N` on
/// fresh listeners, and initialise them as one cluster. Answers the drivers
/// and their peer table.
async fn start_cluster(
    dirs: &[TempDir],
    opts: DriverOpts,
) -> (BTreeMap<u64, TestDriver>, HashMap<u64, String>) {
    let mut listeners = Vec::new();
    for _ in dirs {
        listeners.push(
            tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind raft"),
        );
    }
    let peers: HashMap<u64, String> = listeners
        .iter()
        .enumerate()
        .map(|(i, l)| (i as u64 + 1, l.local_addr().unwrap().to_string()))
        .collect();
    let mut nodes: BTreeMap<u64, TestDriver> = BTreeMap::new();
    for (i, listener) in listeners.into_iter().enumerate() {
        let id = i as u64 + 1;
        let driver = try_start_driver_on(id, dirs[i].path(), listener, peers.clone(), opts)
            .await
            .expect("start driver");
        nodes.insert(id, driver);
    }
    let members: BTreeMap<u64, openraft::BasicNode> = peers
        .iter()
        .map(|(id, addr)| (*id, openraft::BasicNode { addr: addr.clone() }))
        .collect();
    nodes[&1]
        .handle
        .initialize(members)
        .await
        .expect("initialize");
    (nodes, peers)
}

/// The leader every driver of `nodes` names, once they agree.
async fn agreed_driver_leader(nodes: &BTreeMap<u64, TestDriver>) -> u64 {
    let mut leader = 0;
    wait_until("an agreed leader", SETTLE, || {
        let seen: BTreeSet<Option<u64>> = nodes
            .values()
            .map(|n| n.handle.metrics().current_leader)
            .collect();
        match seen.first() {
            Some(Some(id)) if seen.len() == 1 => {
                leader = *id;
                true
            }
            _ => false,
        }
    })
    .await;
    leader
}

/// A leave that cannot commit while a voter is down answers `Timeout`, and
/// the change completes in the background once that voter is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leave_timeout_completes_after_quorum_returns() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let opts = DriverOpts {
        membership_change_timeout: Duration::from_millis(500),
        ..DriverOpts::default()
    };
    let (mut nodes, peers) = start_cluster(&dirs, opts).await;
    let leader = agreed_driver_leader(&nodes).await;
    let followers: Vec<u64> = nodes.keys().copied().filter(|id| *id != leader).collect();
    let (a, b) = (followers[0], followers[1]);

    let stopped = nodes.remove(&a).expect("follower a");
    let a_addr = stopped.addr;
    stopped.stop().await;

    // Removing b needs a, which is down, in the new configuration's majority.
    let result = nodes[&leader].handle.remove_member(b).await;
    assert!(
        matches!(result, Err(MembershipError::Timeout(_))),
        "{result:?}"
    );

    let restarted =
        restart_driver_on(a, dirs[a as usize - 1].path(), a_addr, peers.clone(), opts).await;
    nodes.insert(a, restarted);
    let mut expected = vec![leader, a];
    expected.sort_unstable();
    wait_until(
        "the timed-out leave to complete with a back",
        Duration::from_secs(15),
        || handle_voter_ids(&nodes[&leader].handle) == expected,
    )
    .await;

    for node in nodes.into_values() {
        node.stop().await;
    }
}

/// Node ids are never reused: a removed id is refused on rejoin, over Rust
/// and over HTTP.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejoin_of_removed_node_id_is_refused() {
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<1>());
    let cfg1 = NodeSpec::listed(1, dir1.path(), &ring).config();
    let slot = Slot::default();
    let cancel = CancellationToken::new();
    let ring_peers: HashMap<u64, String> = ring
        .iter()
        .map(|(id, addr)| (*id, addr.to_string()))
        .collect();
    let (d2, p2, _tasks2) = start_driver(2, dir2.path(), ring_peers).await;

    let scenario = async {
        let ctrl = controller(&slot, 1).await;
        agreed_leader(&[&ctrl]).await;
        ctrl.join(2, p2.to_string(), true)
            .await
            .expect("join of node 2");
        ctrl.leave(2).await.expect("leave of node 2");

        match ctrl.join(2, p2.to_string(), true).await {
            Err(MembershipError::Conflict(m)) => assert!(m.contains("was removed"), "{m}"),
            other => panic!("expected the removed id to be refused, got {other:?}"),
        }
        let (base, http) = serve_http(1, &slot).await;
        let response = reqwest::Client::new()
            .post(format!("{base}/api/cluster/join"))
            .json(&ClusterJoinRequest {
                node_id: 2,
                addr: p2.to_string(),
                voter: true,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = response.text().await.unwrap();
        assert!(body.contains("was removed"), "{body}");
        assert_eq!(voter_ids(&ctrl), vec![1], "the membership is unchanged");

        http.abort();
        d2.shutdown().await;
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(vec![idle()], &cfg1, cancel.clone(), Some(slot.clone()))
        ),
        scenario,
    );
}

/// A removed id is refused with 409 although the removed node no longer
/// listens: the refusal does not depend on probing its address.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejoin_of_removed_node_id_is_refused_after_its_listener_stopped() {
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<1>());
    let cfg1 = NodeSpec::listed(1, dir1.path(), &ring).config();
    let slot = Slot::default();
    let cancel = CancellationToken::new();
    let ring_peers: HashMap<u64, String> = ring
        .iter()
        .map(|(id, addr)| (*id, addr.to_string()))
        .collect();
    let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut peers2 = ring_peers;
    peers2.insert(2, listener2.local_addr().unwrap().to_string());
    let d2 = try_start_driver_on(2, dir2.path(), listener2, peers2, DriverOpts::default())
        .await
        .expect("start node 2");
    let addr2 = d2.addr;

    let scenario = async {
        let ctrl = controller(&slot, 1).await;
        agreed_leader(&[&ctrl]).await;
        ctrl.join(2, addr2.to_string(), true)
            .await
            .expect("join of node 2");
        ctrl.leave(2).await.expect("leave of node 2");
        d2.stop().await;

        let (base, http) = serve_http(1, &slot).await;
        let (status, body) = post_json(
            &reqwest::Client::new(),
            &format!("{base}/api/cluster/join"),
            &ClusterJoinRequest {
                node_id: 2,
                addr: addr2.to_string(),
                voter: true,
            },
        )
        .await
        .expect("the join is answered");
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(body.contains("was removed"), "{body}");
        assert_eq!(voter_ids(&ctrl), vec![1], "the membership is unchanged");

        http.abort();
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(vec![idle()], &cfg1, cancel.clone(), Some(slot.clone()))
        ),
        scenario,
    );
}

/// Addresses are DNS names, which are case-insensitive: a join naming a
/// member's address in another letter case is the same address, so it is
/// refused as a conflict, over HTTP too, and no second node lands on one
/// process. The member here is a learner nobody listens for: a learner join
/// waits for no catch-up, and the refusal must not need to dial anyone.
#[tokio::test]
async fn join_at_a_members_address_in_another_letter_case_is_refused() {
    with_single_node(
        async |ctrl: &ClusterController, slot: &Slot, _: &HashMap<u64, String>| {
            ctrl.join(2, "node-two.test:9000", false)
                .await
                .expect("join of learner 2 under its host name");

            match ctrl.join(5, "NODE-TWO.TEST:9000", true).await {
                Err(MembershipError::Conflict(m)) => {
                    assert!(m.contains("already node 2's address"), "{m}");
                }
                other => panic!("expected the case variant to be refused, got {other:?}"),
            }
            let (base, http) = serve_http(1, slot).await;
            let (status, body) = post_json(
                &reqwest::Client::new(),
                &format!("{base}/api/cluster/join"),
                &ClusterJoinRequest {
                    node_id: 5,
                    addr: "Node-Two.Test:9000".to_string(),
                    voter: true,
                },
            )
            .await
            .expect("the join is answered");
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert!(body.contains("already node 2's address"), "{body}");
            assert_eq!(voter_ids(ctrl), vec![1], "no voter was added");
            let members = ctrl.members();
            assert_eq!(
                members
                    .learners
                    .iter()
                    .map(|(id, _)| *id)
                    .collect::<Vec<_>>(),
                vec![2],
                "no second learner was added"
            );
            http.abort();
        },
    )
    .await;
}

/// Two joins sent together both commit: the second waits for the first's
/// membership change instead of failing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_joins_both_succeed() {
    let dir1 = TempDir::new().unwrap();
    let dir4 = TempDir::new().unwrap();
    let dir5 = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<1>());
    let cfg1 = NodeSpec::listed(1, dir1.path(), &ring).config();
    let slot = Slot::default();
    let cancel = CancellationToken::new();
    let ring_peers: HashMap<u64, String> = ring
        .iter()
        .map(|(id, addr)| (*id, addr.to_string()))
        .collect();
    let (d4, p4, _tasks4) = start_driver(4, dir4.path(), ring_peers.clone()).await;
    let (d5, p5, _tasks5) = start_driver(5, dir5.path(), ring_peers).await;

    let scenario = async {
        let ctrl = controller(&slot, 1).await;
        agreed_leader(&[&ctrl]).await;
        let views = [&*ctrl];
        let (r4, r5) = tokio::join!(
            retry_across_elections(&views, "the join of node 4", async || {
                ctrl.join(4, p4.to_string(), true).await
            }),
            retry_across_elections(&views, "the join of node 5", async || {
                ctrl.join(5, p5.to_string(), true).await
            }),
        );
        r4.expect("join of node 4");
        r5.expect("join of node 5");
        assert_eq!(voter_ids(&ctrl), vec![1, 4, 5]);

        d4.shutdown().await;
        d5.shutdown().await;
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(vec![idle()], &cfg1, cancel.clone(), Some(slot.clone()))
        ),
        scenario,
    );
}

/// A node that was down when it was removed learns of the removal once it
/// restarts: it stops on its own and writes `removed.lock`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_down_at_leave_is_evicted_after_restart() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<3>());
    let cfgs: Vec<ServiceConfig> = (0..3)
        .map(|i| NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring).config())
        .collect();
    let slots = [Slot::default(), Slot::default()];
    let survivors = CancellationToken::new();
    let first_run = CancellationToken::new();
    let second_run = CancellationToken::new();
    let first_returned = Mutex::new(false);
    let second_returned = Mutex::new(false);
    let restart = tokio::sync::Notify::new();

    // Node 3 publishes no controller: a controller holds the driver, and with
    // it the redb files the restart opens again.
    let node3 = async {
        fail_fast(
            "node 3 (first run)",
            run_cluster_workflows(vec![idle()], &cfgs[2], first_run.clone(), None),
        )
        .await;
        *first_returned.lock().unwrap() = true;
        tokio::select! {
            () = restart.notified() => {}
            () = second_run.cancelled() => return,
        }
        wait_for_port(ring[2].1).await;
        fail_fast(
            "node 3 (restart)",
            run_cluster_workflows(vec![idle()], &cfgs[2], second_run.clone(), None),
        )
        .await;
        *second_returned.lock().unwrap() = true;
    };
    let scenario = async {
        let ctrls = [
            controller(&slots[0], 1).await,
            controller(&slots[1], 2).await,
        ];
        agreed_leader(&[&ctrls[0], &ctrls[1]]).await;
        wait_until("node 3 to record its membership", SETTLE, || {
            dirs[2].path().join("bootstrap.lock").exists()
        })
        .await;
        first_run.cancel();
        wait_until("node 3's first run to return", SETTLE, || {
            *first_returned.lock().unwrap()
        })
        .await;

        let mut leader = 0;
        wait_until("a leader among nodes 1 and 2", SETTLE, || {
            let seen: BTreeSet<Option<u64>> = ctrls.iter().map(|c| c.members().leader_id).collect();
            match seen.first() {
                Some(Some(id)) if seen.len() == 1 && *id != 3 => {
                    leader = *id;
                    true
                }
                _ => false,
            }
        })
        .await;
        let views = [&*ctrls[0], &*ctrls[1]];
        retry_across_elections(&views, "the leave of node 3", async || {
            ctrls[leader as usize - 1].leave(3).await
        })
        .await
        .expect("leave of node 3 while it is down");

        restart.notify_one();
        wait_until(
            "node 3's restarted run to return by itself",
            Duration::from_secs(20),
            || *second_returned.lock().unwrap(),
        )
        .await;
        assert!(dirs[2].path().join("removed.lock").exists());
        survivors.cancel();
        second_run.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[0],
                survivors.clone(),
                Some(slots[0].clone())
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[1],
                survivors.clone(),
                Some(slots[1].clone())
            )
        ),
        node3,
        scenario,
    );
}

/// A voter removed while it was down restarts seeing itself as a voter in
/// its own log, and a heartbeat the leader began before the removal can land
/// on it right after the restart. It reads no source before it is stopped: a
/// restarted node is no member until a leader's answer lists it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarted_removed_voter_reads_no_source_before_eviction() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<3>());
    let cfgs: Vec<ServiceConfig> = (0..3)
        .map(|i| NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring).config())
        .collect();
    let slots = [Slot::default(), Slot::default()];
    let survivors = CancellationToken::new();
    let first_run = CancellationToken::new();
    let second_run = CancellationToken::new();
    let first_returned = Mutex::new(false);
    let second_returned = Mutex::new(false);
    let restart = tokio::sync::Notify::new();
    let out3 = Collected::default();
    let src3 = VecSource::new(one_row_batches(0..20));

    // Node 3 publishes no controller: a controller holds the driver, and with
    // it the redb files the restart opens again.
    let node3 = async {
        fail_fast(
            "node 3 (first run)",
            run_cluster_workflows(vec![idle()], &cfgs[2], first_run.clone(), None),
        )
        .await;
        *first_returned.lock().unwrap() = true;
        tokio::select! {
            () = restart.notified() => {}
            () = second_run.cancelled() => return,
        }
        wait_for_port(ring[2].1).await;
        fail_fast(
            "node 3 (restart)",
            run_cluster_workflows(
                vec![partitioned_workflow(src3.resume(), &out3)],
                &cfgs[2],
                second_run.clone(),
                None,
            ),
        )
        .await;
        *second_returned.lock().unwrap() = true;
    };
    let scenario = async {
        let ctrls = [
            controller(&slots[0], 1).await,
            controller(&slots[1], 2).await,
        ];
        agreed_leader(&[&ctrls[0], &ctrls[1]]).await;
        wait_until("node 3 to record its membership", SETTLE, || {
            dirs[2].path().join("bootstrap.lock").exists()
        })
        .await;
        first_run.cancel();
        wait_until("node 3's first run to return", SETTLE, || {
            *first_returned.lock().unwrap()
        })
        .await;

        let mut leader = 0;
        wait_until("a leader among nodes 1 and 2", SETTLE, || {
            let seen: BTreeSet<Option<u64>> = ctrls.iter().map(|c| c.members().leader_id).collect();
            match seen.first() {
                Some(Some(id)) if seen.len() == 1 && *id != 3 => {
                    leader = *id;
                    true
                }
                _ => false,
            }
        })
        .await;
        let views = [&*ctrls[0], &*ctrls[1]];
        retry_across_elections(&views, "the leave of node 3", async || {
            ctrls[leader as usize - 1].leave(3).await
        })
        .await
        .expect("leave of node 3 while it is down");

        // Restarted at once, a heartbeat the leader began before the removal
        // can still land (Windows retransmits the SYN of a connect to the
        // closed port for seconds), and a leader replicating to the node
        // proves its membership to nobody but itself.
        restart.notify_one();
        wait_until(
            "node 3's restarted run to return by itself",
            Duration::from_secs(20),
            || *second_returned.lock().unwrap(),
        )
        .await;
        assert!(dirs[2].path().join("removed.lock").exists());
        assert_eq!(row_count(&out3), 0, "the removed voter wrote rows");
        assert_eq!(
            src3.popped.load(Ordering::SeqCst),
            0,
            "the removed voter read its source"
        );
        survivors.cancel();
        second_run.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[0],
                survivors.clone(),
                Some(slots[0].clone())
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[1],
                survivors.clone(),
                Some(slots[1].clone())
            )
        ),
        node3,
        scenario,
    );
}

/// Run node 1 alone, the leader of a one-voter cluster, for `scenario`, which
/// gets its controller, its slot and the cluster's peer table. The node stops
/// once the scenario returns.
async fn with_single_node(
    scenario: impl AsyncFnOnce(&ClusterController, &Slot, &HashMap<u64, String>),
) {
    let dir = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<1>());
    let cfg = NodeSpec::listed(1, dir.path(), &ring).config();
    let slot = Slot::default();
    let cancel = CancellationToken::new();
    let ring_peers: HashMap<u64, String> = ring
        .iter()
        .map(|(id, addr)| (*id, addr.to_string()))
        .collect();
    let run = async {
        let ctrl = controller(&slot, 1).await;
        agreed_leader(&[&ctrl]).await;
        scenario(&ctrl, &slot, &ring_peers).await;
        cancel.cancel();
    };
    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(vec![idle()], &cfg, cancel.clone(), Some(slot.clone()))
        ),
        run,
    );
}

/// A join naming the address another member holds is refused, over Rust and
/// over HTTP, and the membership is unchanged.
#[tokio::test]
async fn join_at_another_members_addr_is_refused() {
    with_single_node(
        async |ctrl: &ClusterController, slot: &Slot, _: &HashMap<u64, String>| {
            let taken = ctrl.members().voters[0].1.clone();
            match ctrl.join(2, taken.clone(), true).await {
                Err(MembershipError::Conflict(m)) => {
                    assert!(m.contains("already node 1's address"), "{m}");
                }
                other => panic!("expected the taken address to be refused, got {other:?}"),
            }
            let (base, http) = serve_http(1, slot).await;
            let join = ClusterJoinRequest {
                node_id: 2,
                addr: taken,
                voter: true,
            };
            let (status, body) = post_json(
                &reqwest::Client::new(),
                &format!("{base}/api/cluster/join"),
                &join,
            )
            .await
            .expect("the join is answered");
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert!(body.contains("already node 1's address"), "{body}");
            assert_eq!(voter_ids(ctrl), vec![1], "the membership is unchanged");
            http.abort();
        },
    )
    .await;
}

/// A leave of a node already removed answers `Ok` with the membership
/// unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repeated_leave_is_ok() {
    let dir2 = TempDir::new().unwrap();
    with_single_node(
        async |ctrl: &ClusterController, _: &Slot, ring_peers: &HashMap<u64, String>| {
            let (d2, p2, _tasks2) = start_driver(2, dir2.path(), ring_peers.clone()).await;
            ctrl.join(2, p2.to_string(), true)
                .await
                .expect("join of node 2");
            let first = ctrl.leave(2).await.expect("leave of node 2");
            let again = ctrl.leave(2).await.expect("repeated leave of node 2");
            assert_eq!(again.voters, first.voters);
            assert!(again.learners.is_empty(), "{again:?}");
            assert_eq!(voter_ids(ctrl), vec![1]);
            d2.shutdown().await;
        },
    )
    .await;
}

/// A join of a current voter at its own address answers `Ok` with the
/// membership unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejoin_of_current_voter_at_same_addr_is_ok() {
    let dir2 = TempDir::new().unwrap();
    with_single_node(
        async |ctrl: &ClusterController, _: &Slot, ring_peers: &HashMap<u64, String>| {
            let (d2, p2, _tasks2) = start_driver(2, dir2.path(), ring_peers.clone()).await;
            let first = ctrl
                .join(2, p2.to_string(), true)
                .await
                .expect("join of node 2");
            let again = ctrl
                .join(2, p2.to_string(), true)
                .await
                .expect("repeated join of node 2");
            assert_eq!(again.voters, first.voters);
            assert_eq!(voter_ids(ctrl), vec![1, 2]);
            d2.shutdown().await;
        },
    )
    .await;
}

/// A learner's leave removes it from the learners and notifies it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leave_of_learner_removes_and_notifies() {
    let dir3 = TempDir::new().unwrap();
    with_single_node(
        async |ctrl: &ClusterController, _: &Slot, ring_peers: &HashMap<u64, String>| {
            let (d3, p3, _tasks3) = start_driver(3, dir3.path(), ring_peers.clone()).await;
            let joined = ctrl
                .join(3, p3.to_string(), false)
                .await
                .expect("join of learner 3");
            assert!(joined.learners.iter().any(|l| l.0 == 3), "{joined:?}");
            let left = ctrl.leave(3).await.expect("leave of learner 3");
            assert!(left.learners.is_empty(), "{left:?}");
            assert_eq!(voter_ids(ctrl), vec![1]);
            let evicted = d3.evicted();
            wait_until("node 3 to be told of its removal", SETTLE, || {
                evicted.load(Ordering::SeqCst)
            })
            .await;
            d3.shutdown().await;
        },
    )
    .await;
}

/// A learner that was down when it was removed, and that the leader no
/// longer notifies, learns of the removal from its own probe once it
/// restarts: it stops on its own and writes `removed.lock`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removed_learner_down_at_leave_is_evicted_after_restart() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    // The voters send no removal notice, so only the learner's probe can
    // tell it.
    let opts = DriverOpts {
        removal_notice_window: Duration::ZERO,
        ..DriverOpts::default()
    };
    let (nodes, _) = start_cluster(&dirs[..2], opts).await;
    // Reserved once the voters hold their ports, so it is none of theirs.
    let [p3] = reserve_ports::<1>();
    let mut ring: Vec<(u64, SocketAddr)> = nodes.iter().map(|(id, n)| (*id, n.addr)).collect();
    ring.push((3, p3));
    // Node 3 lists itself, so it starts without joining and waits to be
    // added.
    let cfg3 = NodeSpec::listed(3, dirs[2].path(), &ring).config();
    let first_run = CancellationToken::new();
    let second_run = CancellationToken::new();
    let first_returned = Mutex::new(false);
    let second_returned = Mutex::new(false);
    let restart = tokio::sync::Notify::new();

    // Node 3 publishes no controller: a controller holds the driver, and with
    // it the redb files the restart opens again.
    let node3 = async {
        fail_fast(
            "node 3 (first run)",
            run_cluster_workflows(vec![idle()], &cfg3, first_run.clone(), None),
        )
        .await;
        *first_returned.lock().unwrap() = true;
        tokio::select! {
            () = restart.notified() => {}
            () = second_run.cancelled() => return,
        }
        wait_for_port(p3).await;
        fail_fast(
            "node 3 (restart)",
            run_cluster_workflows(vec![idle()], &cfg3, second_run.clone(), None),
        )
        .await;
        *second_returned.lock().unwrap() = true;
    };
    let scenario = async {
        let leader = agreed_driver_leader(&nodes).await;
        nodes[&leader]
            .handle
            .join_member(3, p3.to_string(), false)
            .await
            .expect("join of learner 3");
        wait_until("node 3 to record its membership", SETTLE, || {
            dirs[2].path().join("bootstrap.lock").exists()
        })
        .await;
        first_run.cancel();
        wait_until("node 3's first run to return", SETTLE, || {
            *first_returned.lock().unwrap()
        })
        .await;

        let leader = agreed_driver_leader(&nodes).await;
        let left = nodes[&leader]
            .handle
            .remove_member(3)
            .await
            .expect("leave of learner 3 while it is down");
        assert!(left.learners.is_empty(), "{left:?}");

        restart.notify_one();
        wait_until(
            "node 3's restarted run to return by itself",
            Duration::from_secs(20),
            || *second_returned.lock().unwrap(),
        )
        .await;
        assert!(dirs[2].path().join("removed.lock").exists());
        second_run.cancel();
    };

    tokio::join!(node3, scenario);
    for node in nodes.into_values() {
        node.stop().await;
    }
}

/// The leader stops and, once its runner returned, a join is sent through a
/// follower: the join waits out the election and commits under a new leader
/// in a later term.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_through_follower_during_election_succeeds() {
    let dirs: [TempDir; 4] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<3>());
    let cfgs: Vec<ServiceConfig> = (0..3)
        .map(|i| NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring).config())
        .collect();
    let slots: [Slot; 3] = Default::default();
    let cancels: [CancellationToken; 3] = Default::default();
    let returned: [std::sync::atomic::AtomicBool; 3] = Default::default();
    let ring_peers: HashMap<u64, String> = ring
        .iter()
        .map(|(id, addr)| (*id, addr.to_string()))
        .collect();
    let (d4, p4, _tasks4) = start_driver(4, dirs[3].path(), ring_peers).await;
    let node = |i: usize| {
        let (cfg, slot, cancel, returned) = (&cfgs[i], &slots[i], &cancels[i], &returned[i]);
        async move {
            fail_fast(
                &format!("node {}", i + 1),
                run_cluster_workflows(vec![idle()], cfg, cancel.clone(), Some(slot.clone())),
            )
            .await;
            returned.store(true, Ordering::SeqCst);
        }
    };

    let scenario = async {
        let ctrls = [
            controller(&slots[0], 1).await,
            controller(&slots[1], 2).await,
            controller(&slots[2], 3).await,
        ];
        let leader = agreed_leader(&[&ctrls[0], &ctrls[1], &ctrls[2]]).await;
        let follower = ctrls
            .iter()
            .find(|c| c.node_id() != leader)
            .expect("a follower");
        let term_before = max_term(&[&ctrls[0], &ctrls[1], &ctrls[2]]);
        cancels[leader as usize - 1].cancel();
        wait_until("the old leader's runner to return", SETTLE, || {
            returned[leader as usize - 1].load(Ordering::SeqCst)
        })
        .await;
        follower
            .join(4, p4.to_string(), true)
            .await
            .expect("the join through a follower while the leader is gone");
        wait_until("node 4 among the follower's voters", SETTLE, || {
            voter_ids(follower) == vec![1, 2, 3, 4]
        })
        .await;
        let survivors: Vec<&ClusterController> = ctrls
            .iter()
            .filter(|c| c.node_id() != leader)
            .map(|c| c.as_ref())
            .collect();
        assert!(
            max_term(&survivors) > term_before,
            "no election after the leader stopped (term {term_before})"
        );
        let new_leader = follower.members().leader_id;
        assert!(
            new_leader.is_some_and(|id| id != leader),
            "leader still {new_leader:?}, was {leader}"
        );
        d4.shutdown().await;
        for cancel in &cancels {
            cancel.cancel();
        }
    };

    tokio::join!(node(0), node(1), node(2), scenario);
}

/// Node 3 is removed mid-stream and node 4 joins right after: node 3's pinned
/// ring follows the survivors to the grown membership, and the sinks hold
/// exactly the rows node 3 read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removed_node_delivers_queued_rows_across_a_join() {
    const ROWS: usize = 200;
    let dirs: [TempDir; 4] = std::array::from_fn(|_| TempDir::new().unwrap());
    let all = reserve_ports::<4>();
    let ring = peers(&all[..3]);
    let mut cfgs: Vec<ServiceConfig> = (0..3)
        .map(|i| NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring).config())
        .collect();
    // Node 4 lists itself, so it starts without joining and waits to be added.
    cfgs.push(NodeSpec::listed(4, dirs[3].path(), &peers(&all)).config());
    let slots: [Slot; 3] = Default::default();
    let outs: [Collected; 4] = Default::default();
    let source = VecSource::paced(one_row_batches(0..ROWS as i64), Duration::from_millis(30));
    let popped = Arc::clone(&source.popped);
    let source = Mutex::new(Some(source));
    let survivors = CancellationToken::new();
    let node3_cancel = CancellationToken::new();
    let node3_returned = Mutex::new(false);

    let delivered = || -> Vec<i64> {
        let mut seen: Vec<i64> = outs.iter().flat_map(|o| int_column(o, "amount")).collect();
        seen.sort_unstable();
        seen.dedup();
        seen
    };
    // Node 3 reads the source and is removed; nodes 1, 2 and 4 survive. Node
    // 4 publishes no controller.
    let node = |i: usize| {
        let (cfg, out, source, node3_returned) = (&cfgs[i], &outs[i], &source, &node3_returned);
        let cancel = if i == 2 { &node3_cancel } else { &survivors };
        let slot = slots.get(i);
        async move {
            let input = if i == 2 {
                source.lock().unwrap().take().expect("node 3's source")
            } else {
                VecSource::new(vec![])
            };
            fail_fast(
                &format!("node {}", i + 1),
                run_cluster_workflows(
                    vec![partitioned_workflow(input, out)],
                    cfg,
                    cancel.clone(),
                    slot.cloned(),
                ),
            )
            .await;
            if i == 2 {
                *node3_returned.lock().unwrap() = true;
            }
        }
    };

    let scenario = async {
        let ctrls = [
            controller(&slots[0], 1).await,
            controller(&slots[1], 2).await,
            controller(&slots[2], 3).await,
        ];
        let views = [&*ctrls[0], &*ctrls[1], &*ctrls[2]];
        let leader = agreed_leader(&views).await;
        wait_until("50 rows in the sinks", SETTLE, || delivered().len() >= 50).await;
        let survivor_views = [&*ctrls[0], &*ctrls[1]];
        retry_across_elections(&views, "the leave of node 3", async || {
            ctrls[leader as usize - 1].leave(3).await
        })
        .await
        .expect("leave of node 3");
        retry_across_elections(&survivor_views, "the join of node 4", async || {
            ctrls[0].join(4, all[3].to_string(), true).await
        })
        .await
        .expect("join of node 4");

        wait_until(
            "node 3's runner to return by itself",
            Duration::from_secs(30),
            || *node3_returned.lock().unwrap(),
        )
        .await;
        assert!(dirs[2].path().join("removed.lock").exists());
        let read = popped.load(Ordering::SeqCst);
        assert!(
            read < ROWS,
            "node 3 read all {ROWS} rows before its removal took effect"
        );
        let expected: Vec<i64> = (0..read as i64).collect();
        wait_until(
            &format!("exactly the {read} rows node 3 read in the sinks"),
            SETTLE,
            || delivered() == expected,
        )
        .await;
        survivors.cancel();
        node3_cancel.cancel();
    };

    tokio::join!(node(0), node(1), node(2), node(3), scenario);
}

/// A leave whose leader stops after the removal record committed, while the
/// new configuration still waits for a voter that is down, is finished by the
/// same leave sent again to whichever leader the restarted cluster elects: the
/// voters end as exactly the other two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_crash_mid_leave_is_finished_by_a_resent_leave() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let opts = DriverOpts {
        membership_change_timeout: Duration::from_millis(500),
        ..DriverOpts::default()
    };
    let (mut nodes, peers) = start_cluster(&dirs, opts).await;
    let leader = agreed_driver_leader(&nodes).await;
    let followers: Vec<u64> = nodes.keys().copied().filter(|id| *id != leader).collect();
    let (a, b) = (followers[0], followers[1]);

    let stopped = nodes.remove(&a).expect("follower a");
    let a_addr = stopped.addr;
    stopped.stop().await;
    // The removal record commits with b's vote; the new configuration also
    // needs a, which is down.
    let result = nodes[&leader].handle.remove_member(b).await;
    assert!(
        matches!(result, Err(MembershipError::Timeout(_))),
        "{result:?}"
    );
    let stopped = nodes.remove(&leader).expect("the leader");
    let leader_addr = stopped.addr;
    stopped.stop().await;

    for (id, addr) in [(a, a_addr), (leader, leader_addr)] {
        let restarted =
            restart_driver_on(id, dirs[id as usize - 1].path(), addr, peers.clone(), opts).await;
        nodes.insert(id, restarted);
    }
    // A leader elected from the old leader's log keeps the configuration that
    // drops b; one elected from a's log still lists b. Either way the leave
    // is sent again, as the runbook says.
    agreed_driver_leader(&nodes).await;

    // A new leader still committing the configuration it inherited answers
    // `Timeout`; the leave is sent again, as an operator would.
    let deadline = Instant::now() + SETTLE;
    loop {
        let n = agreed_driver_leader(&nodes).await;
        match nodes[&n].handle.remove_member(b).await {
            Ok(_) => break,
            Err(MembershipError::Timeout(m)) if Instant::now() < deadline => {
                eprintln!("re-sent leave of node {b} timed out on node {n}: {m}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(e) => panic!("re-sent leave of node {b} on node {n}: {e:?}"),
        }
    }
    let mut expected = vec![leader, a];
    expected.sort_unstable();
    wait_until(
        &format!("the voters to be exactly {expected:?}"),
        SETTLE,
        || {
            expected
                .iter()
                .all(|id| handle_voter_ids(&nodes[id].handle) == expected)
        },
    )
    .await;

    for node in nodes.into_values() {
        node.stop().await;
    }
}

/// A two-voter cluster that lost one node has no working leader: once the
/// leader's lease has lapsed, a leave answers `NoLeader` (HTTP 503) after the
/// change timeout, and the voters stay as they were.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_node_cluster_losing_one_node_refuses_changes() {
    let dirs: [TempDir; 2] = std::array::from_fn(|_| TempDir::new().unwrap());
    let opts = DriverOpts {
        membership_change_timeout: Duration::from_millis(500),
        ..DriverOpts::default()
    };
    let (mut nodes, _) = start_cluster(&dirs, opts).await;
    let leader = agreed_driver_leader(&nodes).await;
    let follower = if leader == 1 { 2 } else { 1 };
    nodes.remove(&follower).expect("the follower").stop().await;
    // The lease lasts `election_timeout_max_ms`, twice `ELECTION_MS`; three
    // election timeouts outlast it.
    tokio::time::sleep(Duration::from_millis(3 * ELECTION_MS)).await;

    let handle = &nodes[&leader].handle;
    match handle.remove_member(follower).await {
        Err(e @ MembershipError::NoLeader) => {
            assert!(e.to_string().contains("no leader"), "{e}");
        }
        other => panic!("expected the leave to find no leader, got {other:?}"),
    }
    assert_eq!(handle_voter_ids(handle), vec![1, 2]);

    for node in nodes.into_values() {
        node.stop().await;
    }
}

/// With one of three voters down, removing the other follower would leave a
/// configuration whose majority needs the stopped node, so the leave is
/// refused; removing the stopped node instead succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leave_short_of_a_reachable_majority_is_refused() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let (mut nodes, _) = start_cluster(&dirs, DriverOpts::default()).await;
    let leader = agreed_driver_leader(&nodes).await;
    let mut followers = nodes.keys().copied().filter(|id| *id != leader);
    let stopped = followers.next().expect("a follower");
    let other = followers.next().expect("a second follower");
    nodes.remove(&stopped).expect("the follower").stop().await;
    // Past twice the election ceiling the stopped node's last heartbeat
    // acknowledgement is stale.
    tokio::time::sleep(Duration::from_millis(6 * ELECTION_MS)).await;

    let handle = &nodes[&leader].handle;
    match handle.remove_member(other).await {
        Err(MembershipError::Conflict(m)) => {
            assert!(m.contains("short of a majority"), "{m}");
        }
        other => panic!("expected the leave to be refused, got {other:?}"),
    }
    assert_eq!(handle_voter_ids(handle), vec![1, 2, 3]);

    let after = handle
        .remove_member(stopped)
        .await
        .expect("removing the stopped node");
    assert!(
        after.voters.iter().all(|(id, _)| *id != stopped),
        "{after:?}"
    );

    for node in nodes.into_values() {
        node.stop().await;
    }
}

/// A follower that was down while a node joined and left, a batch was
/// poisoned, a rebalance ran and the leader purged the log behind a snapshot
/// catches up from that snapshot, which carries the removed node id, the
/// poisoned batch and the rebalance width; so does a node joining afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lagging_follower_snapshot_carries_removed_ids_and_width() {
    // openraft keeps 1000 log entries behind a snapshot, so more entries than
    // that purge the ones the stopped follower lacks.
    const BATCHES: u64 = 1100;
    let dirs: [TempDir; 5] = std::array::from_fn(|_| TempDir::new().unwrap());
    let opts = DriverOpts {
        snapshot_log_interval: 10,
        ..DriverOpts::default()
    };
    let (mut nodes, mut peers) = start_cluster(&dirs[..3], opts).await;
    let leader = agreed_driver_leader(&nodes).await;
    let lagging = nodes
        .keys()
        .copied()
        .find(|id| *id != leader)
        .expect("a follower");
    let stopped = nodes.remove(&lagging).expect("the lagging follower");
    let lagging_addr = stopped.addr;
    let lagging_last = stopped.handle.metrics().last_log_index;
    stopped.stop().await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind raft");
    let d_addr = listener.local_addr().expect("raft addr");
    peers.insert(4, d_addr.to_string());
    let d = try_start_driver_on(4, dirs[3].path(), listener, peers.clone(), opts)
        .await
        .expect("start node 4");
    let lead = &nodes[&leader].handle;
    lead.join_member(4, d_addr.to_string(), true)
        .await
        .expect("join of node 4");
    lead.remove_member(4).await.expect("leave of node 4");
    d.stop().await;

    let store = RedbSharedStore::multi_node(Arc::clone(lead.app_db()), lead.clone());
    store
        .rebalance_partitions(3, vec![])
        .await
        .expect("rebalance");
    let ipc = ipc_of(&make_orders(&[("a", 1)]));
    for id in 0..BATCHES {
        store
            .register_master_batch(id, "Order".to_string(), 1, ipc.clone(), 1)
            .await
            .expect("register a batch");
    }
    store.poison_batch(0).await.expect("poison batch 0");
    wait_until(
        "the live nodes to purge the entries the stopped follower lacks",
        SETTLE,
        || {
            nodes.values().all(|n| {
                n.handle
                    .metrics()
                    .purged
                    .is_some_and(|p| Some(p.index) > lagging_last)
            })
        },
    )
    .await;
    let restarted = restart_driver_on(
        lagging,
        dirs[lagging as usize - 1].path(),
        lagging_addr,
        peers.clone(),
        opts,
    )
    .await;
    let target = nodes[&leader]
        .handle
        .metrics()
        .last_applied
        .map(|l| l.index);
    wait_until(
        "the restarted follower to install a snapshot and catch up",
        SETTLE,
        || {
            let m = restarted.handle.metrics();
            m.snapshot.is_some() && m.last_applied.map(|l| l.index) >= target
        },
    )
    .await;
    // The join check reads the follower's own replica first.
    match restarted
        .handle
        .join_member(4, d_addr.to_string(), true)
        .await
    {
        Err(MembershipError::Conflict(m)) => assert!(m.contains("was removed"), "{m}"),
        other => panic!("expected the removed id to be refused, got {other:?}"),
    }
    // A node joining after the purge receives the same state as a snapshot.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind raft");
    let n5_addr = listener.local_addr().expect("raft addr");
    peers.insert(5, n5_addr.to_string());
    let n5 = try_start_driver_on(5, dirs[4].path(), listener, peers.clone(), opts)
        .await
        .expect("start node 5");
    lead.join_member(5, n5_addr.to_string(), true)
        .await
        .expect("join of node 5");
    let target = nodes[&leader]
        .handle
        .metrics()
        .last_applied
        .map(|l| l.index);
    wait_until("node 5 to catch up", SETTLE, || {
        n5.handle.metrics().last_applied.map(|l| l.index) >= target
    })
    .await;
    for (label, handle) in [
        ("restarted follower", &restarted.handle),
        ("node 5", &n5.handle),
    ] {
        let replica = RedbSharedStore::multi_node(Arc::clone(handle.app_db()), handle.clone());
        assert_eq!(replica.poisoned_batches().unwrap(), vec![0], "{label}");
        assert_eq!(
            replica.rebalanced_width().await.unwrap(),
            Some(3),
            "{label}"
        );
    }

    n5.stop().await;

    restarted.stop().await;
    for node in nodes.into_values() {
        node.stop().await;
    }
}

/// Each of three nodes is stopped and started again in turn while node 1's
/// source streams rows over a `partition_by` link: no node is removed, the
/// voters stay `[1, 2, 3]` after every restart, and every row reaches a sink.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rolling_restart_keeps_membership_and_rows() {
    const ROWS: i64 = 300;
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<3>());
    let cfgs: Vec<ServiceConfig> = (0..3)
        .map(|i| NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring).config())
        .collect();
    let source = VecSource::paced(one_row_batches(0..ROWS), Duration::from_millis(20));
    let outs: [Collected; 3] = Default::default();
    // The slot of each node's current run, empty while the node is down, so no
    // controller keeps a stopped node's redb files open.
    let slots: [Mutex<Option<Slot>>; 3] = Default::default();
    let restarts: [CancellationToken; 3] = Default::default();
    let restarted: [std::sync::atomic::AtomicBool; 3] = Default::default();
    let stop = CancellationToken::new();

    let delivered = || -> Vec<i64> {
        let mut seen: Vec<i64> = outs.iter().flat_map(|o| int_column(o, "amount")).collect();
        seen.sort_unstable();
        seen.dedup();
        seen
    };
    let node = |i: usize| {
        let (cfg, out, slot_of, restart, restarted, stop, source, addr) = (
            &cfgs[i],
            &outs[i],
            &slots[i],
            &restarts[i],
            &restarted[i],
            &stop,
            &source,
            ring[i].1,
        );
        async move {
            for run in 0..2 {
                let cancel = if run == 0 { restart } else { stop };
                let input = if i == 0 {
                    source.resume()
                } else {
                    VecSource::new(vec![])
                };
                let slot = Slot::default();
                *slot_of.lock().unwrap() = Some(slot.clone());
                fail_fast(
                    &format!("node {} (run {})", i + 1, run + 1),
                    run_cluster_workflows(
                        vec![partitioned_workflow(input, out)],
                        cfg,
                        cancel.clone(),
                        Some(slot),
                    ),
                )
                .await;
                slot_of.lock().unwrap().take();
                if run == 0 {
                    wait_for_port(addr).await;
                    restarted.store(true, Ordering::SeqCst);
                }
            }
        }
    };

    let scenario = async {
        let ctrl = |i: usize| {
            slots[i]
                .lock()
                .unwrap()
                .as_ref()
                .and_then(|s| s.get().cloned())
        };
        let settled = || {
            let ctrls: Vec<Arc<ClusterController>> = (0..3).filter_map(ctrl).collect();
            let leaders: BTreeSet<Option<u64>> =
                ctrls.iter().map(|c| c.members().leader_id).collect();
            ctrls.len() == 3
                && ctrls.iter().all(|c| voter_ids(c) == vec![1, 2, 3])
                && leaders.len() == 1
                && leaders.first().is_some_and(Option::is_some)
        };
        wait_until("three voters agreeing on a leader", SETTLE, settled).await;
        for i in 0..3 {
            let before = delivered().len();
            if before < ROWS as usize {
                wait_until("rows flowing before the restart", SETTLE, || {
                    delivered().len() > before
                })
                .await;
            }
            restarts[i].cancel();
            wait_until(
                &format!(
                    "node {} back among three voters agreeing on a leader",
                    i + 1
                ),
                Duration::from_secs(40),
                || restarted[i].load(Ordering::SeqCst) && settled(),
            )
            .await;
            for (n, dir) in dirs.iter().enumerate() {
                assert!(
                    !dir.path().join("removed.lock").exists(),
                    "node {} wrote removed.lock",
                    n + 1
                );
            }
        }
        let all: Vec<i64> = (0..ROWS).collect();
        wait_until(
            "every streamed row in some sink",
            Duration::from_secs(40),
            || delivered() == all,
        )
        .await;
        stop.cancel();
    };

    tokio::join!(node(0), node(1), node(2), scenario);

    let mut copies: BTreeMap<i64, usize> = BTreeMap::new();
    for (ordinal, out) in outs.iter().enumerate() {
        for id in int_column(out, "amount") {
            assert_eq!(
                owner_of(&format!("c{id}"), 3),
                ordinal as u32,
                "row {id} reached a node that does not own it"
            );
            *copies.entry(id).or_default() += 1;
        }
    }
    for (id, n) in copies {
        assert!(n <= 2, "row {id} arrived {n} times");
    }
}

/// A registered batch no runner can decode is poisoned after its releases,
/// the batch behind it is still processed, no node claims the poisoned one
/// again, and both nodes list it in `GET /api/cluster/members`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn poisoned_batch_is_listed_and_skipped_by_every_node() {
    let dirs: [TempDir; 2] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<2>());
    let cfgs: Vec<ServiceConfig> = (0..2)
        .map(|i| NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring).config())
        .collect();
    let slots: [Slot; 2] = Default::default();
    let rows: [Arc<AtomicUsize>; 2] = Default::default();
    let cancel = CancellationToken::new();

    let scenario = async {
        let ctrls = [
            controller(&slots[0], 1).await,
            controller(&slots[1], 2).await,
        ];
        let leader = agreed_leader(&[&ctrls[0], &ctrls[1]]).await;
        let store = ctrls[leader as usize - 1].store();
        store
            .register_master_batch(1, "Order".to_string(), 1, b"not arrow ipc".to_vec(), 4)
            .await
            .expect("register the undecodable batch");
        let good = make_orders(&[("a", 1), ("b", 2), ("c", 3), ("d", 4)]);
        store
            .register_master_batch(2, "Order".to_string(), 1, ipc_of(&good), 4)
            .await
            .expect("register the good batch");

        // Each release backs off, 100 ms doubling to 5 s, before the eighth
        // poisons the batch.
        wait_until(
            "the good batch processed and batch 1 poisoned on both replicas",
            Duration::from_secs(40),
            || {
                rows.iter().map(|r| r.load(Ordering::SeqCst)).sum::<usize>() >= 4
                    && ctrls
                        .iter()
                        .all(|c| c.store().poisoned_batches().unwrap() == vec![1])
            },
        )
        .await;
        for ctrl in &ctrls {
            assert!(
                ctrl.store()
                    .claim_next_batch(Uuid::now_v7())
                    .await
                    .unwrap()
                    .is_none(),
                "node {} handed out a claim with only a poisoned batch pending",
                ctrl.node_id()
            );
        }
        let client = reqwest::Client::new();
        for (i, slot) in slots.iter().enumerate() {
            let (base, http) = serve_http(i as u64 + 1, slot).await;
            let members: ClusterMembersResponse = client
                .get(format!("{base}/api/cluster/members"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(members.poisoned_batches, vec![1], "node {}", i + 1);
            http.abort();
        }
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![counting_batch_workflow(&rows[0])],
                &cfgs[0],
                cancel.clone(),
                Some(slots[0].clone())
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![counting_batch_workflow(&rows[1])],
                &cfgs[1],
                cancel.clone(),
                Some(slots[1].clone())
            )
        ),
        scenario,
    );
}

/// A node told to stop mid-batch finishes and acknowledges the batch before
/// its run returns, so no claim is left held.
#[tokio::test]
async fn stopping_node_finishes_its_registered_batch() {
    use saci::distributed::consensus::state_machine::dump_state;
    use saci::distributed::consensus::types::ClaimStatus;

    let dir = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<1>());
    let cfg = NodeSpec::listed(1, dir.path(), &ring).config();
    let slot = Slot::default();
    let cancel = CancellationToken::new();
    let started = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(AtomicUsize::new(0));
    let workflow = batch_workflow(SlowCount {
        started: Arc::clone(&started),
        finished: Arc::clone(&finished),
        delay: Duration::from_millis(500),
    });

    let scenario = async {
        let ctrl = controller(&slot, 1).await;
        agreed_leader(&[&ctrl]).await;
        let batch = make_orders(&[("a", 1), ("b", 2), ("c", 3), ("d", 4)]);
        ctrl.store()
            .register_master_batch(7, "Order".to_string(), 1, ipc_of(&batch), 4)
            .await
            .expect("register a batch");
        wait_until("the batch's run to start", SETTLE, || {
            started.load(Ordering::SeqCst) == 1
        })
        .await;
        cancel.cancel();
    };
    let (stats, ()) = tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(vec![workflow], &cfg, cancel.clone(), Some(slot.clone()))
        ),
        scenario,
    );
    assert_eq!(stats.batches_processed, 1);
    assert_eq!(finished.load(Ordering::SeqCst), 1);

    // The controller in the slot holds the replica's file open.
    drop(slot);
    let path = dir.path().join("cluster-app.redb");
    let deadline = Instant::now() + SETTLE;
    let db = loop {
        match redb::Database::open(&path) {
            Ok(db) => break db,
            Err(e) => assert!(Instant::now() < deadline, "open {path:?}: {e}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let (_, claims, _, _, _) = dump_state(&db).expect("read the replica");
    assert!(
        claims.iter().all(|(_, c)| c.status != ClaimStatus::Claimed),
        "a claim is still held: {claims:?}"
    );
    assert!(
        claims
            .iter()
            .any(|(_, c)| c.batch_id == 7 && c.status == ClaimStatus::Completed),
        "batch 7 was not acknowledged: {claims:?}"
    );
}

/// A node dropped while it holds a registered batch leaves the claim to its
/// lease; the survivors' expired-lease sweep returns it even though their
/// runners re-enter `run` on every idle poll, so every batch finishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crashed_nodes_registered_batch_is_reclaimed_after_its_lease() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<3>());
    let cfgs: [ServiceConfig; 3] =
        std::array::from_fn(|i| NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring).config());
    let slots = [Slot::default(), Slot::default()];
    let started: [Arc<AtomicUsize>; 3] = Default::default();
    let finished: [Arc<AtomicUsize>; 3] = Default::default();
    let workflow = |i: usize, delay: Duration| {
        batch_workflow(SlowCount {
            started: Arc::clone(&started[i]),
            finished: Arc::clone(&finished[i]),
            delay,
        })
    };
    let cancel = CancellationToken::new();
    let crash = CancellationToken::new();

    let node3 = async {
        tokio::select! {
            r = run_cluster_workflows(
                vec![workflow(2, Duration::from_secs(60))],
                &cfgs[2],
                cancel.clone(),
                None,
            ) => panic!("node 3 returned before its crash: {r:?}"),
            () = crash.cancelled() => {}
        }
    };
    let scenario = async {
        let ctrl1 = controller(&slots[0], 1).await;
        let ctrl2 = controller(&slots[1], 2).await;
        let leader = agreed_leader(&[&ctrl1, &ctrl2]).await;
        let leader_ctrl = if leader == 2 { &ctrl2 } else { &ctrl1 };
        for batch_id in 1..=3u64 {
            let batch = make_orders(&[("a", batch_id as i64)]);
            leader_ctrl
                .store()
                .register_master_batch(batch_id, "Order".to_string(), 1, ipc_of(&batch), 1)
                .await
                .expect("register a batch");
        }
        wait_until("node 3 to start a batch", SETTLE, || {
            started[2].load(Ordering::SeqCst) == 1
        })
        .await;
        crash.cancel();
        wait_until(
            "the survivors to finish every batch",
            Duration::from_secs(45),
            || finished[0].load(Ordering::SeqCst) + finished[1].load(Ordering::SeqCst) == 3,
        )
        .await;
        assert_eq!(finished[2].load(Ordering::SeqCst), 0);
        for ctrl in [&ctrl1, &ctrl2] {
            assert_eq!(
                ctrl.store().poisoned_batches().expect("poisoned batches"),
                Vec::<u64>::new()
            );
        }
        cancel.cancel();
    };
    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![workflow(0, Duration::from_secs(2))],
                &cfgs[0],
                cancel.clone(),
                Some(slots[0].clone()),
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![workflow(1, Duration::from_secs(2))],
                &cfgs[1],
                cancel.clone(),
                Some(slots[1].clone()),
            )
        ),
        node3,
        scenario,
    );
}

/// Asserts every row in `outs[i]` hashes to ordinal `i` of a ring of
/// `outs.len()` voters.
fn assert_rows_on_their_owner(outs: &[Collected]) {
    let width = outs.len() as u32;
    for (i, out) in outs.iter().enumerate() {
        for customer in string_column(out, "customer_id") {
            assert_eq!(
                owner_of(&customer, width),
                i as u32,
                "node {} holds {customer}, owned by another node",
                i + 1
            );
        }
    }
}

/// Node 1 is dropped mid-shuffle and restarted on its data dir with a fresh
/// source over the same input: every row reaches its owner, none more than
/// twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sender_crash_mid_shuffle_rereads_without_loss() {
    const ROWS: i64 = 200;
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<3>());
    let cfgs: [ServiceConfig; 3] =
        std::array::from_fn(|i| NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring).config());
    let outs: [Collected; 3] = Default::default();
    let stop = CancellationToken::new();
    let crash = CancellationToken::new();
    let union = || {
        let mut seen: Vec<i64> = outs.iter().flat_map(|o| int_column(o, "amount")).collect();
        seen.sort_unstable();
        seen.dedup();
        seen
    };

    let node1 = async {
        tokio::select! {
            r = run_cluster_workflows(
                vec![partitioned_workflow(
                    VecSource::paced(one_row_batches(0..ROWS), Duration::from_millis(10)),
                    &outs[0],
                )],
                &cfgs[0],
                stop.clone(),
                None,
            ) => panic!("node 1 returned before its crash: {r:?}"),
            () = crash.cancelled() => {}
        }
        wait_for_port(ring[0].1).await;
        let deadline = Instant::now() + SETTLE;
        loop {
            let source = VecSource::paced(one_row_batches(0..ROWS), Duration::from_millis(10));
            match run_cluster_workflows(
                vec![partitioned_workflow(source, &outs[0])],
                &cfgs[0],
                stop.clone(),
                None,
            )
            .await
            {
                Ok(_) => break,
                Err(e)
                    if e.to_string().contains("ArrowRaftDriver::start failed")
                        && Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => panic!("node 1 (restart) runner failed: {e}"),
            }
        }
    };
    let scenario = async {
        wait_until("60 rows delivered before the crash", SETTLE, || {
            union().len() >= 60
        })
        .await;
        crash.cancel();
        let all: Vec<i64> = (0..ROWS).collect();
        wait_until(
            "every row after node 1 restarted",
            Duration::from_secs(40),
            || union() == all,
        )
        .await;
        stop.cancel();
    };
    tokio::join!(
        node1,
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![partitioned_workflow(VecSource::new(vec![]), &outs[1])],
                &cfgs[1],
                stop.clone(),
                None,
            )
        ),
        fail_fast(
            "node 3",
            run_cluster_workflows(
                vec![partitioned_workflow(VecSource::new(vec![]), &outs[2])],
                &cfgs[2],
                stop.clone(),
                None,
            )
        ),
        scenario,
    );

    let mut counts: BTreeMap<i64, usize> = BTreeMap::new();
    for out in &outs {
        for id in int_column(out, "amount") {
            *counts.entry(id).or_default() += 1;
        }
    }
    assert_eq!(counts.len(), ROWS as usize);
    assert!(
        counts.values().all(|n| (1..=2).contains(n)),
        "a row arrived more than twice: {counts:?}"
    );
    assert_rows_on_their_owner(&outs);
}

/// The leader stops while the cluster works through 30 registered batches:
/// the survivors elect a new leader and finish every batch, and the replica
/// holds a completed claim for every batch, no live lease and nothing
/// poisoned. The lease outlasts the election, so a claim in flight on a
/// survivor when the leader stops retries its writes until the new leader
/// answers rather than waiting out the lease. A batch the stopped leader
/// itself ran but never acknowledged waits out its lease and runs again on a
/// survivor under a new claim; the expired claim stays in the replica as
/// `Pending`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_stop_mid_registered_batches_completes_every_batch() {
    use saci::distributed::consensus::state_machine::dump_state;
    use saci::distributed::consensus::types::ClaimStatus;

    const BATCHES: u64 = 30;
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<3>());
    let cfgs: [ServiceConfig; 3] = std::array::from_fn(|i| {
        let mut cfg = NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring).config();
        if let saci::service::ServiceMode::Cluster { config } = &mut cfg.mode {
            config.lease_ttl_ms = 15_000;
        }
        cfg
    });
    let slots: [Slot; 3] = Default::default();
    let cancels: [CancellationToken; 3] = Default::default();
    let started: [Arc<AtomicUsize>; 3] = Default::default();
    let finished: [Arc<AtomicUsize>; 3] = Default::default();
    let total_finished = || {
        finished
            .iter()
            .map(|f| f.load(Ordering::SeqCst))
            .sum::<usize>()
    };
    let node = |i: usize| {
        fail_fast(
            ["node 1", "node 2", "node 3"][i],
            run_cluster_workflows(
                vec![batch_workflow(SlowCount {
                    started: Arc::clone(&started[i]),
                    finished: Arc::clone(&finished[i]),
                    delay: Duration::from_millis(300),
                })],
                &cfgs[i],
                cancels[i].clone(),
                Some(slots[i].clone()),
            ),
        )
    };

    let stopped_leader = Mutex::new(None);
    let scenario = async {
        let mut ctrls = Vec::new();
        for (i, slot) in slots.iter().enumerate() {
            ctrls.push(controller(slot, i as u64 + 1).await);
        }
        let refs: Vec<&ClusterController> = ctrls.iter().map(Arc::as_ref).collect();
        let leader = agreed_leader(&refs).await;
        let leader_ctrl = &ctrls[leader as usize - 1];
        for batch_id in 0..BATCHES {
            let batch = make_orders(&[("a", batch_id as i64)]);
            leader_ctrl
                .store()
                .register_master_batch(batch_id, "Order".to_string(), 1, ipc_of(&batch), 1)
                .await
                .expect("register a batch");
        }
        wait_until("6 batches finished", SETTLE, || total_finished() >= 6).await;
        cancels[leader as usize - 1].cancel();
        let rest: Vec<&ClusterController> = (1..=3u64)
            .filter(|id| *id != leader)
            .map(|id| ctrls[id as usize - 1].as_ref())
            .collect();
        wait_until("a new leader among the survivors", SETTLE, || {
            let seen: BTreeSet<Option<u64>> = rest.iter().map(|c| c.members().leader_id).collect();
            seen.len() == 1 && seen.first().is_some_and(|l| l.is_some_and(|l| l != leader))
        })
        .await;
        // A batch the stopped leader ran but never acknowledged has run, yet
        // its claim stays open until the lease runs out and a survivor runs
        // it again: wait for the survivors' replicas to commit a completed
        // claim for every batch and hold no live lease, not for the
        // processors' counters. A claim that expired or was released stays
        // behind as `Pending` beside the claim that completed its batch.
        let all_completed = |c: &ClusterController| {
            let Ok((batches, claims, _, _, _)) = c.store().dump_state() else {
                return false;
            };
            let ids: BTreeSet<u64> = batches.iter().map(|b| b.batch_id).collect();
            let completed: BTreeSet<u64> = claims
                .iter()
                .filter(|(_, claim)| claim.status == ClaimStatus::Completed)
                .map(|(_, claim)| claim.batch_id)
                .collect();
            ids.len() == BATCHES as usize
                && completed == ids
                && claims
                    .iter()
                    .all(|(_, claim)| claim.status != ClaimStatus::Claimed)
        };
        wait_until(
            "every batch's claim completed",
            Duration::from_secs(90),
            || rest.iter().all(|c| all_completed(c)),
        )
        .await;
        // `finished` counts the processor, which runs before the ack: let the
        // last acks commit before the survivors, the quorum, stop together.
        wait_until("no batch mid-run", SETTLE, || {
            started
                .iter()
                .zip(&finished)
                .all(|(s, f)| s.load(Ordering::SeqCst) == f.load(Ordering::SeqCst))
        })
        .await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        for c in &rest {
            assert_eq!(
                c.store().poisoned_batches().expect("poisoned batches"),
                Vec::<u64>::new()
            );
        }
        *stopped_leader.lock().unwrap() = Some(leader);
        drop(ctrls);
        for c in &cancels {
            c.cancel();
        }
    };
    tokio::join!(node(0), node(1), node(2), scenario);
    drop(slots);

    let leader = stopped_leader.lock().unwrap().expect("leader recorded");
    for id in (1..=3u64).filter(|id| *id != leader) {
        let path = dirs[id as usize - 1].path().join("cluster-app.redb");
        let deadline = Instant::now() + SETTLE;
        let db = loop {
            match redb::Database::open(&path) {
                Ok(db) => break db,
                Err(e) => assert!(Instant::now() < deadline, "open {path:?}: {e}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let (batches, claims, _, _, _) = dump_state(&db).expect("read the replica");
        let ids: BTreeSet<u64> = batches.iter().map(|b| b.batch_id).collect();
        assert_eq!(ids, (0..BATCHES).collect::<BTreeSet<u64>>(), "node {id}");
        let held: Vec<_> = claims
            .iter()
            .filter(|(_, c)| c.status == ClaimStatus::Claimed)
            .collect();
        assert!(held.is_empty(), "node {id}: claims still leased: {held:?}");
        let completed: BTreeSet<u64> = claims
            .iter()
            .filter(|(_, c)| c.status == ClaimStatus::Completed)
            .map(|(_, c)| c.batch_id)
            .collect();
        assert_eq!(completed, ids, "node {id}: a batch has no completed claim");
    }
}

/// Every node reads its own 100 rows and routes them across a three-node
/// ring: each row lands on its owner exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_all_to_all_shuffle_delivers_each_row_exactly_once() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<3>());
    let cfgs: [ServiceConfig; 3] =
        std::array::from_fn(|i| NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring).config());
    let outs: [Collected; 3] = Default::default();
    let stop = CancellationToken::new();
    let node = |i: usize| {
        let start = i as i64 * 100;
        fail_fast(
            ["node 1", "node 2", "node 3"][i],
            run_cluster_workflows(
                vec![partitioned_workflow(
                    VecSource::paced(
                        one_row_batches(start..start + 100),
                        Duration::from_millis(5),
                    ),
                    &outs[i],
                )],
                &cfgs[i],
                stop.clone(),
                None,
            ),
        )
    };
    let scenario = async {
        wait_until("300 rows delivered", Duration::from_secs(40), || {
            outs.iter().map(row_count).sum::<usize>() >= 300
        })
        .await;
        stop.cancel();
    };
    tokio::join!(node(0), node(1), node(2), scenario);

    let mut all: Vec<i64> = outs.iter().flat_map(|o| int_column(o, "amount")).collect();
    all.sort_unstable();
    assert_eq!(all, (0..300).collect::<Vec<i64>>());
    assert_rows_on_their_owner(&outs);
}

/// Node 2 first runs the graph under another workflow id: node 1 queues the
/// rows node 2 owns and its source pauses. Once node 2 runs the right id,
/// every row arrives exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_running_another_workflow_id_pauses_the_sender_until_it_matches() {
    const ROWS: i64 = 100;
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<2>());
    let cfg1 = NodeSpec::listed(1, dir1.path(), &ring).config();
    let cfg2 = NodeSpec::listed(2, dir2.path(), &ring).config();
    let out1 = Collected::default();
    let out2 = Collected::default();
    let source = VecSource::paced(one_row_batches(0..ROWS), Duration::from_millis(10));
    let popped = Arc::clone(&source.popped);
    let slot1 = Slot::default();
    let stop = CancellationToken::new();
    let first_run = CancellationToken::new();

    let node2 = async {
        let mut renamed = BuiltWorkflow::builder("stream_renamed")
            .source("src", "Order", VecSource::new(vec![]))
            .sink("out", "Order", CollectingSink::new(Arc::clone(&out2)))
            .link("src", "out")
            .build()
            .unwrap();
        renamed.nodes[0].downstream[0].partition_by = Some(hash_by_customer());
        fail_fast(
            "node 2 (renamed)",
            run_cluster_workflows(vec![renamed], &cfg2, first_run.clone(), None),
        )
        .await;
        wait_for_port(ring[1].1).await;
        fail_fast(
            "node 2 (matching)",
            run_cluster_workflows(
                vec![partitioned_workflow(VecSource::new(vec![]), &out2)],
                &cfg2,
                stop.clone(),
                None,
            ),
        )
        .await;
    };
    let scenario = async {
        let ctrl1 = controller(&slot1, 1).await;
        wait_until("node 1 to queue rows for node 2", SETTLE, || {
            ctrl1.exchange_router().stats().outbox_entries > 0
        })
        .await;
        let before = popped.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(500)).await;
        let after = popped.load(Ordering::SeqCst);
        assert!(
            after <= before + 1,
            "node 1's source kept reading: {before} -> {after}"
        );
        assert_eq!(row_count(&out2), 0, "node 2 took rows under another id");
        drop(ctrl1);
        first_run.cancel();
        wait_until("every row", Duration::from_secs(40), || {
            row_count(&out1) + row_count(&out2) >= ROWS as usize
        })
        .await;
        stop.cancel();
    };
    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![partitioned_workflow(source, &out1)],
                &cfg1,
                stop.clone(),
                Some(slot1.clone()),
            )
        ),
        node2,
        scenario,
    );

    let mut all = int_column(&out1, "amount");
    all.extend(int_column(&out2, "amount"));
    all.sort_unstable();
    assert_eq!(all, (0..ROWS).collect::<Vec<i64>>());
    assert_rows_on_their_owner(&[out1, out2]);
}

/// Junk on node 2's peer port (an oversized length prefix, a frame that is
/// not a request, a frame cut short and held open) is dropped without
/// disturbing Raft or the exchange.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn garbage_on_the_peer_port_does_not_disturb_raft_or_exchange() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const ROWS: i64 = 100;
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<2>());
    let cfg1 = NodeSpec::listed(1, dir1.path(), &ring).config();
    let cfg2 = NodeSpec::listed(2, dir2.path(), &ring).config();
    let out1 = Collected::default();
    let out2 = Collected::default();
    let slot1 = Slot::default();
    let slot2 = Slot::default();
    let stop = CancellationToken::new();
    let source = VecSource::paced(one_row_batches(0..ROWS), Duration::from_millis(10));

    let scenario = async {
        let ctrl1 = controller(&slot1, 1).await;
        let ctrl2 = controller(&slot2, 2).await;
        agreed_leader(&[&ctrl1, &ctrl2]).await;
        let term = max_term(&[&ctrl1, &ctrl2]);
        let peer = ring[1].1;
        let connect = || async move {
            tokio::net::TcpStream::connect(peer)
                .await
                .expect("connect to node 2's peer port")
        };
        let mut oversized = connect().await;
        oversized
            .write_all(&(16 * 1024 * 1024u32 + 1).to_be_bytes())
            .await
            .unwrap();
        let mut junk = connect().await;
        junk.write_all(&5u32.to_be_bytes()).await.unwrap();
        junk.write_all(b"hello").await.unwrap();
        let mut held = connect().await;
        held.write_all(&1000u32.to_be_bytes()).await.unwrap();
        held.write_all(&[0u8; 10]).await.unwrap();
        for (name, conn) in [("oversized", &mut oversized), ("junk", &mut junk)] {
            let mut buf = [0u8; 64];
            let closed = async {
                loop {
                    match conn.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                }
            };
            tokio::time::timeout(Duration::from_secs(5), closed)
                .await
                .unwrap_or_else(|_| panic!("node 2 kept the {name} connection open"));
        }
        wait_until("every row", Duration::from_secs(40), || {
            row_count(&out1) + row_count(&out2) >= ROWS as usize
        })
        .await;
        assert_eq!(voter_ids(&ctrl1), vec![1, 2]);
        assert_eq!(voter_ids(&ctrl2), vec![1, 2]);
        assert_eq!(max_term(&[&ctrl1, &ctrl2]), term, "an election ran");
        drop(held);
        stop.cancel();
    };
    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![partitioned_workflow(source, &out1)],
                &cfg1,
                stop.clone(),
                Some(slot1.clone()),
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![partitioned_workflow(VecSource::new(vec![]), &out2)],
                &cfg2,
                stop.clone(),
                Some(slot2.clone()),
            )
        ),
        scenario,
    );

    let mut all = int_column(&out1, "amount");
    all.extend(int_column(&out2, "amount"));
    all.sort_unstable();
    assert_eq!(all, (0..ROWS).collect::<Vec<i64>>());
}
