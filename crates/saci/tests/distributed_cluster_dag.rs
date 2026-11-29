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
use saci::distributed::consensus::driver::{ArrowRaftDriver, ArrowRaftDriverConfig};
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
/// every poll, so a test can tell whether a node read its source at all.
struct VecSource {
    schema: Arc<Schema>,
    batches: VecDeque<RecordBatch>,
    delay: Duration,
    polls: Arc<AtomicUsize>,
}

impl VecSource {
    fn new(batches: Vec<RecordBatch>) -> Self {
        Self::paced(batches, Duration::ZERO)
    }

    fn paced(batches: Vec<RecordBatch>, delay: Duration) -> Self {
        Self {
            schema: order_schema(),
            batches: batches.into(),
            delay,
            polls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

#[async_trait]
impl Source for VecSource {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }

    async fn next_batch(&mut self) -> SaciResult<Option<RecordBatch>> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        if !self.delay.is_zero() && !self.batches.is_empty() {
            tokio::time::sleep(self.delay).await;
        }
        Ok(self.batches.pop_front())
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

type Slot = Arc<OnceLock<Arc<ClusterController>>>;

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
            dir = self.dir.display(),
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

fn reserve_port() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local_addr")
}

fn reserve_ports<const N: usize>() -> [SocketAddr; N] {
    std::array::from_fn(|_| reserve_port())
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
fn partitioned_workflow(source: VecSource, out: &Collected) -> BuiltWorkflow {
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
    let router = build_router(test_service_state(node_id, Arc::clone(slot)));
    let handle = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (format!("http://{addr}"), handle)
}

/// A Raft driver started by hand on a listener the test already holds, so no
/// other process can take its port between reservation and bind.
async fn start_driver(
    node_id: u64,
    dir: &Path,
    peers: HashMap<u64, String>,
) -> (
    saci::distributed::consensus::driver::ArrowRaftDriverHandle,
    SocketAddr,
    Vec<tokio::task::JoinHandle<()>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind raft");
    let addr = listener.local_addr().expect("raft addr");
    let mut peers = peers;
    peers.insert(node_id, addr.to_string());
    let (driver, join) = ArrowRaftDriver::start(
        ArrowRaftDriverConfig {
            node_id,
            listen_addr: addr,
            peers,
            heartbeat_interval_ms: HEARTBEAT_MS,
            election_timeout_min_ms: ELECTION_MS,
            election_timeout_max_ms: ELECTION_MS * 2,
            snapshot_log_interval: 1000,
        },
        dir.join("raft-log.redb"),
        dir.join("app.redb"),
    )
    .await
    .expect("start driver");
    let server = driver
        .spawn_tcp_server_with_listener(listener)
        .expect("raft server");
    let server = tokio::spawn(async move {
        let _ = server.await;
    });
    let join = tokio::spawn(async move {
        let _ = join.await;
    });
    (driver, addr, vec![server, join])
}

// ── DAG data path ─────────────────────────────────────────────────────────────

/// A KDL workflow built by `ServiceBuilder` on two nodes: rows cross a
/// `partition_by` link and an `exchange` operator, and each node's sink ends
/// up holding exactly the keys its ordinal owns.
#[tokio::test]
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
    link from="src" to="filt" partition_by="customer_id"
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

    let input1: Vec<(&'static str, i64)> = vec![("alice", 10), ("bob", 20), ("carol", 30)];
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
    assert!(built1[0].nodes[0].downstream[0].partition_by.is_some());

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

        // A node whose input held a key its peer owns sent rows over the wire.
        let peer_owned =
            |rows: &[(&str, i64)], own: u32| rows.iter().any(|r| owner_of(r.0, 2) != own);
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
            run_cluster_workflows(built1, &cfg1, cancel.clone(), Some(Arc::clone(&slot1)))
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(built2, &cfg2, cancel.clone(), Some(Arc::clone(&slot2)))
        ),
        scenario,
    );

    let all: Vec<&str> = input1.iter().chain(&input2).map(|r| r.0).collect();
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
}

/// A batch whose remote slice exceeds one exchange frame travels as several
/// frames over TCP, bypassing the Raft log entirely.
#[tokio::test]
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
    tokio::time::sleep(Duration::from_millis(300)).await;
    d1.sync_exchange_members();
    d2.sync_exchange_members();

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
    let r1 = d1.exchange_router();
    let r2 = d2.exchange_router();
    r2.register_workflow("wf_big");
    let mode = PartitionMode::Hash {
        keys: vec!["key".to_string()],
    };
    let local1 = r1
        .shuffle_batch("wf_big", "ex_big", "Big", &big_batch, &mode)
        .unwrap();
    assert_eq!(r1.flush_outbox("wf_big").await, 0);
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

    let stats = r2.stats();
    assert!(
        stats.batches_received > 1,
        "one frame cannot carry the slice"
    );
    assert!(stats.bytes_received > MAX_LOG_ENTRY_BYTES as u64);
    assert_eq!(stats.rows_received, remote_rows as u64);
    assert_eq!(
        d1.metrics().last_log_index,
        log_index_before,
        "the shuffle wrote nothing to the Raft log"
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
        returned_at.duration_since(cancelled_at) < Duration::from_secs(2),
        "returned {:?} after cancel",
        returned_at.duration_since(cancelled_at)
    );
    assert_eq!(stats.iteration_errors, 0);
}

/// Node 2 is stopped and restarted while node 1 streams rows across a
/// `partition_by` link: node 1 holds what node 2 cannot take, so no row is
/// lost, and rows node 1 owns are delivered exactly once.
#[tokio::test]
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
    let node1_workflow = partitioned_workflow(source, &out1);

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
                Some(Arc::clone(&slot1))
            )
        ),
        node2,
        scenario,
    );

    let on_node1 = int_column(&out1, "amount");
    for id in 0..ROWS {
        if owner_of(&format!("c{id}"), 2) == 0 {
            assert_eq!(
                on_node1.iter().filter(|v| **v == id).count(),
                1,
                "row {id} never left node 1 and must arrive exactly once"
            );
        }
    }
}

/// Node 3 joins while node 1 streams 200 one-row batches: rows routed to the
/// grown ring and rows queued under the old one all reach some sink.
#[tokio::test]
async fn join_during_streaming_dag_conserves_rows() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<2>());
    let p3 = reserve_port();
    let cfg1 = NodeSpec::listed(1, dirs[0].path(), &ring).config();
    let cfg2 = NodeSpec::listed(2, dirs[1].path(), &ring).config();
    let cfg3 = NodeSpec::joiner(3, dirs[2].path(), p3, &ring).config();

    const ROWS: i64 = 200;
    let outs: [Collected; 3] = Default::default();
    let source = VecSource::paced(one_row_batches(0..ROWS), Duration::from_millis(20));
    let cancel = CancellationToken::new();
    let slot1 = Slot::default();

    let delivered = || -> Vec<i64> {
        let mut seen: Vec<i64> = outs.iter().flat_map(|o| int_column(o, "amount")).collect();
        seen.sort_unstable();
        seen.dedup();
        seen
    };

    let node3 = async {
        wait_until("50 rows before node 3 starts", SETTLE, || {
            delivered().len() >= 50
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
                Some(Arc::clone(&slot1))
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
}

#[tokio::test]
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
            dlq_dir.display()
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

#[tokio::test]
async fn dynamic_join_leave_and_rebalance_over_http_and_raft() {
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<1>());
    let p2 = reserve_port();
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
                    run_cluster_workflows(vec![idle()], &cfg2, cancel.clone(), Some(Arc::clone(&slot2))),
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
            run_cluster_workflows(
                vec![idle()],
                &cfg1,
                cancel.clone(),
                Some(Arc::clone(&slot1))
            )
        ),
        node2,
        scenario,
    );
}

/// With `auto_rebalance` on, the leader re-shards accumulators when a voter
/// joins, with no rebalance call.
#[tokio::test]
async fn auto_rebalance_reshards_without_a_manual_call() {
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let ring = peers(&reserve_ports::<1>());
    let p2 = reserve_port();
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
        cancel.cancel();
    };
    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![idle()],
                &cfg1,
                cancel.clone(),
                Some(Arc::clone(&slot1))
            )
        ),
        node2,
        scenario,
    );
}

/// A claim taken through a follower's store hydrates from that follower's
/// replica at once: the claim scan found the batch there.
#[tokio::test]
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
            .register_master_batch(7, "Order".to_string(), 1, ipc_of(&batch), 2)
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
            run_cluster_workflows(
                vec![idle()],
                &cfg1,
                cancel.clone(),
                Some(Arc::clone(&slots[0]))
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![idle()],
                &cfg2,
                cancel.clone(),
                Some(Arc::clone(&slots[1]))
            )
        ),
        scenario,
    );
}

// ── Membership ────────────────────────────────────────────────────────────────

#[tokio::test]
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
        let leader_id = agreed_leader(&[&ctrl1, &ctrl2]).await;
        let follower_id = if leader_id == 1 { 2 } else { 1 };
        let (follower_slot, leader_slot) = if leader_id == 1 {
            (&slot2, &slot1)
        } else {
            (&slot1, &slot2)
        };
        let (base_url, http) = serve_http(follower_id, follower_slot).await;
        let global = GlobalOpts {
            config: std::path::PathBuf::from("unused.kdl"),
        };
        let assert_forwarded = async || {
            assert_ne!(
                agreed_leader(&[&ctrl1, &ctrl2]).await,
                follower_id,
                "the call must go to a follower to exercise forwarding"
            );
        };

        // 1. Node 3 joins as a learner through the follower.
        assert_forwarded().await;
        run_cluster_cli(
            &global,
            &ClusterCmd::Join {
                node_id: 3,
                addr: p3.to_string(),
                learner: true,
                url: Some(base_url.clone()),
            },
        )
        .await
        .unwrap();

        let client = reqwest::Client::new();
        let members: ClusterMembersResponse = client
            .get(format!("{base_url}/api/cluster/members"))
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
            ctrl1.exchange_router().members_snapshot().len() == 2
                && ctrl2.exchange_router().members_snapshot().len() == 2
        })
        .await;

        // 2. Promote node 3 through the follower.
        assert_forwarded().await;
        run_cluster_cli(
            &global,
            &ClusterCmd::Join {
                node_id: 3,
                addr: p3.to_string(),
                learner: false,
                url: Some(base_url.clone()),
            },
        )
        .await
        .unwrap();
        wait_until("node 3 promoted and in node 1's ring", SETTLE, || {
            voter_ids(&ctrl1) == vec![1, 2, 3]
                && ctrl1.exchange_router().members_snapshot().len() == 3
        })
        .await;
        assert_eq!(ctrl1.key_partition().expect("voter").num_instances, 3);

        run_cluster_cli(
            &global,
            &ClusterCmd::Members {
                url: Some(base_url.clone()),
            },
        )
        .await
        .unwrap();
        run_cluster_cli(
            &global,
            &ClusterCmd::Rebalance {
                removed_instances: vec![],
                url: Some(base_url.clone()),
            },
        )
        .await
        .unwrap();

        // 3. An unknown node is 404 through the follower too.
        assert_forwarded().await;
        let rm_unknown = client
            .post(format!("{base_url}/api/cluster/leave"))
            .json(&ClusterLeaveRequest { node_id: 999 })
            .send()
            .await
            .unwrap();
        assert_eq!(rm_unknown.status(), StatusCode::NOT_FOUND);

        // 4. Remove node 3 through the follower.
        assert_forwarded().await;
        run_cluster_cli(
            &global,
            &ClusterCmd::Leave {
                node_id: 3,
                url: Some(base_url.clone()),
            },
        )
        .await
        .unwrap();
        assert_eq!(voter_ids(&ctrl1), vec![1, 2]);

        // 5. Remove the follower through the leader, then the last voter is refused.
        assert_eq!(agreed_leader(&[&ctrl1, &ctrl2]).await, leader_id);
        let (leader_url, leader_http) = serve_http(leader_id, leader_slot).await;
        let rm_other = client
            .post(format!("{leader_url}/api/cluster/leave"))
            .json(&ClusterLeaveRequest {
                node_id: follower_id,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(rm_other.status(), StatusCode::OK);

        let rm_last = client
            .post(format!("{leader_url}/api/cluster/leave"))
            .json(&ClusterLeaveRequest { node_id: leader_id })
            .send()
            .await
            .unwrap();
        assert_eq!(rm_last.status(), StatusCode::BAD_REQUEST);

        leader_http.abort();
        http.abort();
        d3.shutdown().await;
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![idle()],
                &cfg1,
                cancel.clone(),
                Some(Arc::clone(&slot1))
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![idle()],
                &cfg2,
                cancel.clone(),
                Some(Arc::clone(&slot2))
            )
        ),
        scenario,
    );
}

/// A joiner whose only seed is a follower is admitted: the seed forwards the
/// join to the leader.
#[tokio::test]
async fn dynamic_join_via_follower_seed() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<2>());
    let p3 = reserve_port();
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
            run_cluster_workflows(
                vec![idle()],
                &cfg3,
                cancel.clone(),
                Some(Arc::clone(&slots[2])),
            ),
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
            run_cluster_workflows(
                vec![idle()],
                &cfg1,
                cancel.clone(),
                Some(Arc::clone(&slots[0]))
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![idle()],
                &cfg2,
                cancel.clone(),
                Some(Arc::clone(&slots[1]))
            )
        ),
        node3,
        scenario,
    );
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
            run_cluster_workflows(vec![idle()], &cfg, cancel.clone(), Some(Arc::clone(&slot)))
        ),
        scenario,
    );
}

/// A node removed with `POST /api/cluster/leave` drains, writes
/// `removed.lock` and returns `Ok` on its own, and the survivors shrink their
/// partition width.
#[tokio::test]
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
                Some(Arc::clone(&slots[2])),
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
                Some(Arc::clone(&slots[0]))
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[1],
                survivors.clone(),
                Some(Arc::clone(&slots[1]))
            )
        ),
        node3,
        scenario,
    );
}

/// A learner reads no source; it starts reading once promoted to voter.
#[tokio::test]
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
        let join = |voter: bool| {
            client
                .post(format!("{base}/api/cluster/join"))
                .json(&ClusterJoinRequest {
                    node_id: 3,
                    addr: all[2].to_string(),
                    voter,
                })
                .send()
        };

        assert_eq!(join(false).await.unwrap().status(), StatusCode::OK);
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

        assert_eq!(join(true).await.unwrap().status(), StatusCode::OK);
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
            run_cluster_workflows(
                vec![idle()],
                &cfg1,
                cancel.clone(),
                Some(Arc::clone(&slots[0]))
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![idle()],
                &cfg2,
                cancel.clone(),
                Some(Arc::clone(&slots[1]))
            )
        ),
        fail_fast(
            "node 3",
            run_cluster_workflows(
                vec![node3_workflow],
                &cfg3,
                cancel.clone(),
                Some(Arc::clone(&slots[2]))
            )
        ),
        scenario,
    );
}

/// Every node resyncs its exchange ring when the membership changes, not only
/// the leader and not only with `auto_rebalance` on.
#[tokio::test]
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
        agreed_leader(&[&ctrls[0], &ctrls[1], &ctrls[2]]).await;
        ctrls[0]
            .join(4, p4.to_string(), true)
            .await
            .expect("node 4 joins");
        wait_until(
            "node 3's ring to hold node 4",
            Duration::from_secs(5),
            || ctrls[2].exchange_router().members_snapshot().len() == 4,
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
                Some(Arc::clone(&slots[0]))
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[1],
                cancel.clone(),
                Some(Arc::clone(&slots[1]))
            )
        ),
        fail_fast(
            "node 3",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[2],
                cancel.clone(),
                Some(Arc::clone(&slots[2]))
            )
        ),
        scenario,
    );
}

/// The leader removing itself hands leadership to a survivor, and both
/// survivors shrink to two partitions.
#[tokio::test]
async fn leave_of_leader_elects_new_leader_and_shrinks_partition_count() {
    let dirs: [TempDir; 3] = std::array::from_fn(|_| TempDir::new().unwrap());
    let ring = peers(&reserve_ports::<3>());
    let cfgs: Vec<ServiceConfig> = (0..3)
        .map(|i| NodeSpec::listed(i as u64 + 1, dirs[i].path(), &ring).config())
        .collect();
    let slots = [Slot::default(), Slot::default(), Slot::default()];
    let cancel = CancellationToken::new();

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
        cancel.cancel();
    };

    tokio::join!(
        fail_fast(
            "node 1",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[0],
                cancel.clone(),
                Some(Arc::clone(&slots[0]))
            )
        ),
        fail_fast(
            "node 2",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[1],
                cancel.clone(),
                Some(Arc::clone(&slots[1]))
            )
        ),
        fail_fast(
            "node 3",
            run_cluster_workflows(
                vec![idle()],
                &cfgs[2],
                cancel.clone(),
                Some(Arc::clone(&slots[2]))
            )
        ),
        scenario,
    );
}
