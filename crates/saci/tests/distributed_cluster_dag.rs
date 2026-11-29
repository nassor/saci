//! Integration tests for distributed multi-node workflow DAGs, peer-to-peer
//! over-1-MiB Arrow shuffle/exchange bypassing Raft, dynamic cluster join/leave,
//! automatic & manual partition/accumulator rebalancing, and the cluster HTTP API.

#![cfg(feature = "service-cluster")]

use std::collections::{BTreeMap, HashMap};
use std::io::Cursor;
use std::net::SocketAddr;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use prometheus::Registry;
use reqwest::StatusCode;
use saci::PartitionMode;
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
use saci::operators::ExchangeSystem;
use saci::service::{
    BuiltWorkflow, ClusterController, ServiceBuilder, ServiceConfig, ServiceModeLabel,
    ServiceState, build_router, run_cluster_workflows,
};
use saci::windows::{CURRENT_ACCUMULATOR_VERSION, WindowAccumulator};
use saci::{Dataset, Pipeline, SaciResult};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

fn reserve_port() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local_addr")
}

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

struct VecSource {
    schema: Arc<Schema>,
    batches: std::collections::VecDeque<RecordBatch>,
}

impl VecSource {
    fn new(batches: Vec<RecordBatch>) -> Self {
        Self {
            schema: order_schema(),
            batches: batches.into_iter().collect(),
        }
    }
}

#[async_trait]
impl Source for VecSource {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }

    async fn next_batch(&mut self) -> SaciResult<Option<RecordBatch>> {
        Ok(self.batches.pop_front())
    }
}

struct CollectingSink {
    schema: Arc<Schema>,
    collected: Arc<Mutex<Vec<RecordBatch>>>,
}

impl CollectingSink {
    fn new(collected: Arc<Mutex<Vec<RecordBatch>>>) -> Self {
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

fn test_service_state(
    node_id: u64,
    cluster_slot: Arc<OnceLock<Arc<ClusterController>>>,
) -> ServiceState {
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
    }
}

#[tokio::test]
async fn cluster_kdl_dag_with_partition_by_and_exchange_operator_runs_multi_node() {
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let p1 = reserve_port();
    let p2 = reserve_port();

    let raw_cfg = |id: u64, bootstrap: bool, dir: &std::path::Path| {
        format!(
            r#"
mode "cluster"

node id={id} data_dir="{}"

cluster {{
    bootstrap #{bootstrap}
    election_timeout_ms 150
    heartbeat_interval_ms 50
    lease_ttl_ms 2000
    peer id=1 addr="{p1}"
    peer id=2 addr="{p2}"
}}

flow_control {{
    start_rows 1024
}}

heal {{
    after_failures 2
}}

workflow "orders_dag" {{
    schema "Order" {{
        field "customer_id" type="utf8" nullable=#false
        field "amount" type="int64" nullable=#false
    }}
    source "src" connector="channel" component="Order" {{
        config name="dag_in"
    }}
    operator "filt" kind="filter" component="Order" {{
        config where="amount >= 10"
    }}
    operator "shuf" kind="exchange" component="Order" {{
        config mode="hash" keys="customer_id"
    }}
    sink "out" connector="channel" component="Order" {{
        config name="dag_in"
    }}
    link from="src" to="filt" partition_by="customer_id"
    link from="filt" to="shuf"
    link from="shuf" to="out" partition_by="round_robin"
}}

workflow "aux_noop" {{
    schema "Order" {{
        field "customer_id" type="utf8" nullable=#false
        field "amount" type="int64" nullable=#false
    }}
    source "src2" connector="channel" component="Order" {{
        config name="dag_aux"
    }}
    sink "out2" connector="channel" component="Order" {{
        config name="dag_aux"
    }}
    link from="src2" to="out2"
}}
"#,
            dir.display()
        )
    };

    let cfg1 = ServiceConfig::from_kdl(&raw_cfg(1, true, dir1.path())).unwrap();
    let cfg2 = ServiceConfig::from_kdl(&raw_cfg(2, false, dir2.path())).unwrap();
    cfg1.validate().unwrap();
    cfg2.validate().unwrap();

    // Also build a programmatic cluster DAG carrying real rows from source -> exchange -> sink
    // to verify end-to-end data delivery across the 2-node cluster runner.
    let build_dag = |rows: Vec<(&'static str, i64)>, sink_out: Arc<Mutex<Vec<RecordBatch>>>| {
        let ex_pipe = Pipeline::new("ex_pipe")
            .schema("Order", order_schema())
            .system(
                ExchangeSystem::in_place(
                    "Order",
                    PartitionMode::Hash {
                        keys: vec!["customer_id".to_string()],
                    },
                )
                .unwrap()
                .with_stage_id("ex_stage"),
            );
        let src_batch = if rows.is_empty() {
            vec![]
        } else {
            vec![make_orders(&rows)]
        };
        BuiltWorkflow::builder("orders_dag")
            .source("src", "Order", VecSource::new(src_batch))
            .processor("ex", ex_pipe)
            .sink("out", "Order", CollectingSink::new(sink_out))
            .link("src", "ex")
            .link("ex", "out")
            .build()
            .unwrap()
    };

    // Confirm declarative Builder compiles KDL multi-workflow DAG cleanly too.
    let sb = ServiceBuilder::new();
    let built_from_kdl = sb.build(&cfg1).unwrap();
    assert_eq!(built_from_kdl.len(), 2);
    assert_eq!(built_from_kdl[0].nodes.len(), 4);
    assert!(
        built_from_kdl[0].nodes[0].downstream[0]
            .partition_by
            .is_some()
    );

    let out1 = Arc::new(Mutex::new(Vec::new()));
    let out2 = Arc::new(Mutex::new(Vec::new()));
    let dag1 = build_dag(
        vec![("alice", 10), ("bob", 20), ("carol", 30)],
        Arc::clone(&out1),
    );
    let dag2 = build_dag(vec![("dave", 40)], Arc::clone(&out2));

    let cancel = CancellationToken::new();
    let slot1: Arc<OnceLock<Arc<ClusterController>>> = Arc::default();
    let slot2: Arc<OnceLock<Arc<ClusterController>>> = Arc::default();

    let driver = async {
        // Wait until all 4 source rows have traversed the hash-exchange across the two nodes.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let total: usize = out1
                .lock()
                .unwrap()
                .iter()
                .chain(out2.lock().unwrap().iter())
                .map(RecordBatch::num_rows)
                .sum();
            if total == 4 && slot1.get().is_some() && slot2.get().is_some() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for 4 distributed DAG rows (got {total})"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(slot1.get().unwrap().members().voters.len(), 2);
        cancel.cancel();
    };

    let (res1, res2, ()) = tokio::join!(
        run_cluster_workflows(vec![dag1], &cfg1, cancel.clone(), Some(Arc::clone(&slot1))),
        run_cluster_workflows(vec![dag2], &cfg2, cancel.clone(), Some(Arc::clone(&slot2))),
        driver,
    );

    let stats1 = res1.unwrap();
    let stats2 = res2.unwrap();
    assert!(stats1.batches_processed + stats2.batches_processed >= 2);
}

#[tokio::test]
async fn tcp_exchange_shuffles_gt_1mib_batch_bypassing_raft() {
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let addr1 = reserve_port();
    let addr2 = reserve_port();

    let peers1 = HashMap::from([(1, addr1.to_string()), (2, addr2.to_string())]);
    let peers2 = peers1.clone();

    let (d1, _j1) = ArrowRaftDriver::start(
        ArrowRaftDriverConfig {
            node_id: 1,
            listen_addr: addr1,
            peers: peers1,
            heartbeat_interval_ms: 50,
            election_timeout_min_ms: 150,
            election_timeout_max_ms: 300,
            snapshot_log_interval: 1000,
        },
        dir1.path().join("raft-log.redb"),
        dir1.path().join("app.redb"),
    )
    .await
    .unwrap();
    let (d2, _j2) = ArrowRaftDriver::start(
        ArrowRaftDriverConfig {
            node_id: 2,
            listen_addr: addr2,
            peers: peers2,
            heartbeat_interval_ms: 50,
            election_timeout_min_ms: 150,
            election_timeout_max_ms: 300,
            snapshot_log_interval: 1000,
        },
        dir2.path().join("raft-log.redb"),
        dir2.path().join("app.redb"),
    )
    .await
    .unwrap();

    let _srv1 = d1.spawn_tcp_server(addr1).await.unwrap();
    let _srv2 = d2.spawn_tcp_server(addr2).await.unwrap();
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

    // Build >1.8 MiB Arrow batch that would be rejected by Raft's MAX_LOG_ENTRY_BYTES.
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let pad = "P".repeat(1024);
    let keys: Vec<String> = (0..1800).map(|i| format!("key-{}", i % 16)).collect();
    let payloads = vec![pad.as_str(); 1800];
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

    let r1 = d1.exchange_router();
    let r2 = d2.exchange_router();
    let local1 = r1
        .shuffle_batch(
            "wf_big",
            "ex_big",
            "Big",
            &big_batch,
            &PartitionMode::Hash {
                keys: vec!["key".to_string()],
            },
        )
        .await
        .unwrap();
    let remote2 = r2.inbox("wf_big", "ex_big", "Big").drain();

    let total_rows: usize = local1
        .iter()
        .chain(remote2.iter())
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(total_rows, 1800);
    assert!(r2.stats().bytes_received > 0);

    d1.shutdown().await;
    d2.shutdown().await;
}

#[tokio::test]
async fn dynamic_join_leave_and_rebalance_over_http_and_raft() {
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let p1 = reserve_port();
    let p2 = reserve_port();

    let raw1 = format!(
        r#"
mode "cluster"
node id=1 data_dir="{}"
cluster {{
    bootstrap #true
    election_timeout_ms 150
    heartbeat_interval_ms 50
    lease_ttl_ms 2000
    peer id=1 addr="{p1}"
}}
workflow "w" {{
    source "in" connector="noop" component="Order"
    sink "out" connector="noop" component="Order"
    link from="in" to="out"
}}
"#,
        dir1.path().display()
    );
    let raw2 = format!(
        r#"
mode "cluster"
node id=2 data_dir="{}"
cluster {{
    bootstrap #false
    listen_addr "{p2}"
    election_timeout_ms 150
    heartbeat_interval_ms 50
    lease_ttl_ms 2000
    peer id=1 addr="{p1}"
}}
workflow "w" {{
    source "in" connector="noop" component="Order"
    sink "out" connector="noop" component="Order"
    link from="in" to="out"
}}
"#,
        dir2.path().display()
    );

    let cfg1 = ServiceConfig::from_kdl(&raw1).unwrap();
    let cfg2 = ServiceConfig::from_kdl(&raw2).unwrap();
    cfg1.validate().unwrap();
    cfg2.validate().unwrap();

    let slot1: Arc<OnceLock<Arc<ClusterController>>> = Arc::default();
    let slot2: Arc<OnceLock<Arc<ClusterController>>> = Arc::default();
    let cancel1 = CancellationToken::new();
    let cancel2 = CancellationToken::new();

    let build_idle = || {
        BuiltWorkflow::builder("w")
            .source("in", "Order", VecSource::new(vec![]))
            .sink(
                "out",
                "Order",
                CollectingSink::new(Arc::new(Mutex::new(vec![]))),
            )
            .link("in", "out")
            .build()
            .unwrap()
    };

    let dag1 = build_idle();
    let dag2 = build_idle();
    let cancel_node2 = CancellationToken::new();

    // Node 2 runs only once `node2_start.notified()` fires after node 1 seeds claims & accumulators.
    let node2_start = Arc::new(tokio::sync::Notify::new());
    let node2_fut = {
        let c = cancel2.clone();
        let c_wait = cancel_node2.clone();
        let s = Arc::clone(&slot2);
        let notify = Arc::clone(&node2_start);
        async move {
            tokio::select! {
                _ = notify.notified() => run_cluster_workflows(vec![dag2], &cfg2, c, Some(s)).await,
                _ = c_wait.cancelled() => Ok(saci::service::ClusterStats::default()),
            }
        }
    };

    let scenario = async {
        // Wait for node 1 controller & leader.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while slot1.get().is_none() {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let ctrl1 = slot1.get().unwrap().clone();

        // Seed an active claim (as if held by a departed instance) + WindowAccumulator checkpoint.
        let store: &Arc<RedbSharedStore> = ctrl1.store();
        let schema = order_schema();
        let batch = make_orders(&[("alpha", 1), ("beta", 2)]);
        let mut ipc_bytes = Vec::new();
        {
            let mut w = StreamWriter::try_new(Cursor::new(&mut ipc_bytes), &schema).unwrap();
            w.write(&batch).unwrap();
            w.finish().unwrap();
        }
        store
            .register_master_batch(10, "Order".to_string(), 1, ipc_bytes, 2)
            .await
            .unwrap();
        let old_instance = Uuid::now_v7();
        let claim = store
            .claim_next_batch(old_instance)
            .await
            .unwrap()
            .expect("claim must exist");
        let loaded = store.load_claimed_batch(claim.claim_id).await.unwrap();
        assert_eq!(loaded.expect("hydrated batch").1.num_rows(), 2);

        let acc_rows = vec![
            WindowAccumulator {
                version: Some(CURRENT_ACCUMULATOR_VERSION),
                source_component: "Order".to_string(),
                window_id: 1,
                key_hash: 0,
                count: 3,
                sum_f64: Some(15.0),
                min_f64: Some(2.0),
                max_f64: Some(8.0),
                session_start_ts: None,
                session_end_ts: None,
                finalized_at_watermark: None,
            },
            WindowAccumulator {
                version: Some(CURRENT_ACCUMULATOR_VERSION),
                source_component: "Order".to_string(),
                window_id: 1,
                key_hash: 1,
                count: 4,
                sum_f64: Some(20.0),
                min_f64: Some(5.0),
                max_f64: Some(5.0),
                session_start_ts: None,
                session_end_ts: None,
                finalized_at_watermark: None,
            },
        ];
        let mut acc_ds = Dataset::new();
        acc_ds.register::<WindowAccumulator>().unwrap();
        acc_ds.append::<WindowAccumulator>(&acc_rows).unwrap();
        save_accumulator_state(store.as_ref(), claim.claim_id, &acc_ds)
            .await
            .unwrap();

        // Start node 2 dynamically via `listen_addr`: it automatically joins node 1 as voter.
        node2_start.notify_one();
        let deadline2 = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(c2) = slot2.get()
                && ctrl1.members().voters.len() == 2
                && c2.members().voters.len() == 2
            {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline2);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Serve node 1 HTTP control plane and exercise /status, /api/cluster/{members,rebalance,leave,join}.
        let http_addr = reserve_port();
        let listener = tokio::net::TcpListener::bind(http_addr).await.unwrap();
        let router = build_router(test_service_state(1, Arc::clone(&slot1)));
        let http_srv = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let base = format!("http://{http_addr}");
        let client = reqwest::Client::new();

        // /status stays free of `cluster` object.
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
        assert_eq!(members.voters.len(), 2);

        // Trigger manual rebalance releasing `old_instance`'s claim & re-sharding accumulators.
        let rebal_resp: ClusterMutationResponse = client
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
        assert_eq!(rebal_resp.status, "ok");
        assert!(rebal_resp.message.contains("1 released claim"));

        // Verify both accumulator partition shards exist under synthetic partition keys (0 and 1).
        let shard0 = load_accumulator_state(store.as_ref(), partition_accumulator_claim_id(0))
            .await
            .unwrap()
            .expect("shard 0 must exist");
        let shard1 = load_accumulator_state(store.as_ref(), partition_accumulator_claim_id(1))
            .await
            .unwrap()
            .expect("shard 1 must exist");
        assert_eq!(shard0.num_rows() + shard1.num_rows(), 2);

        // Released claim is now re-claimable by a live worker.
        let reclaimed = store
            .claim_next_batch(Uuid::now_v7())
            .await
            .unwrap()
            .expect("released claim must be pending");
        assert_eq!(reclaimed.batch_id, 10);

        // Remove node 2 over HTTP `/api/cluster/leave`.
        let leave_resp = client
            .post(format!("{base}/api/cluster/leave"))
            .json(&ClusterLeaveRequest { node_id: 2 })
            .send()
            .await
            .unwrap();
        assert_eq!(leave_resp.status(), StatusCode::OK);
        let left: ClusterMutationResponse = leave_resp.json().await.unwrap();
        assert_eq!(left.members.voters.len(), 1);
        assert_eq!(left.members.partition_count, 1);

        // Verify invalid empty join address fails cleanly with 400.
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

        http_srv.abort();
        cancel_node2.cancel();
        cancel2.cancel();
        cancel1.cancel();
    };

    let cancel1_fut = cancel1.clone();
    let (r1, r2, ()) = tokio::join!(
        run_cluster_workflows(vec![dag1], &cfg1, cancel1_fut, Some(Arc::clone(&slot1))),
        node2_fut,
        scenario,
    );
    r1.unwrap();
    r2.unwrap();
}

#[tokio::test]
async fn follower_forwarded_learner_promotion_cli_and_last_voter_guard() {
    use saci::service::cli::{ClusterCmd, GlobalOpts, commands::cluster::run as run_cluster_cli};

    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let dir3 = TempDir::new().unwrap();
    let p1 = reserve_port();
    let p2 = reserve_port();
    let p3 = reserve_port();

    let base_cfg = |id: u64, bootstrap: bool, dir: &std::path::Path| {
        format!(
            r#"
mode "cluster"
node id={id} data_dir="{}"
cluster {{
    bootstrap #{bootstrap}
    election_timeout_ms 150
    heartbeat_interval_ms 50
    lease_ttl_ms 2000
    peer id=1 addr="{p1}"
    peer id=2 addr="{p2}"
}}
workflow "w" {{
    source "in" connector="noop" component="Order"
    sink "out" connector="noop" component="Order"
    link from="in" to="out"
}}
"#,
            dir.display()
        )
    };
    let cfg1 = ServiceConfig::from_kdl(&base_cfg(1, true, dir1.path())).unwrap();
    let cfg2 = ServiceConfig::from_kdl(&base_cfg(2, false, dir2.path())).unwrap();

    let build_idle = || {
        BuiltWorkflow::builder("w")
            .source("in", "Order", VecSource::new(vec![]))
            .sink(
                "out",
                "Order",
                CollectingSink::new(Arc::new(Mutex::new(vec![]))),
            )
            .link("in", "out")
            .build()
            .unwrap()
    };

    let slot1: Arc<OnceLock<Arc<ClusterController>>> = Arc::default();
    let slot2: Arc<OnceLock<Arc<ClusterController>>> = Arc::default();
    let cancel1 = CancellationToken::new();
    let cancel2 = CancellationToken::new();

    // Pre-start node 3's Raft listener so leader can replicate snapshot/logs to learner 3.
    let (d3, _j3) = ArrowRaftDriver::start(
        ArrowRaftDriverConfig {
            node_id: 3,
            listen_addr: p3,
            peers: HashMap::from([
                (1, p1.to_string()),
                (2, p2.to_string()),
                (3, p3.to_string()),
            ]),
            heartbeat_interval_ms: 50,
            election_timeout_min_ms: 150,
            election_timeout_max_ms: 300,
            snapshot_log_interval: 1000,
        },
        dir3.path().join("raft-log.redb"),
        dir3.path().join("app.redb"),
    )
    .await
    .unwrap();
    let _srv3 = d3.spawn_tcp_server(p3).await.unwrap();

    let scenario = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            if let (Some(c1), Some(c2)) = (slot1.get(), slot2.get())
                && c1.members().voters.len() == 2
                && c2.members().leader_id.is_some()
            {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let ctrl1 = slot1.get().unwrap().clone();
        let ctrl2 = slot2.get().unwrap().clone();

        // Mount HTTP control plane on whichever node is NOT the leader (to force forwarding),
        // falling back to node 2 if needed.
        let leader_id = ctrl1.members().leader_id.expect("leader elected");
        let follower_slot = if leader_id == 1 {
            Arc::clone(&slot2)
        } else {
            Arc::clone(&slot1)
        };
        let follower_id = if leader_id == 1 { 2 } else { 1 };
        let http_addr = reserve_port();
        let listener = tokio::net::TcpListener::bind(http_addr).await.unwrap();
        let router = build_router(test_service_state(follower_id, follower_slot));
        let http_srv = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let base_url = format!("http://{http_addr}");
        let global = GlobalOpts {
            config: std::path::PathBuf::from("unused.kdl"),
        };

        // 1. Add node 3 as a learner via CLI -> forwarded through follower HTTP node.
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
        assert_eq!(
            members.partition_count, 2,
            "learners must not increase partition_count"
        );
        assert_eq!(
            ctrl1.exchange_router().members_snapshot().len(),
            2,
            "ExchangeRouter must exclude learners from partition ring"
        );
        assert_eq!(ctrl2.exchange_router().members_snapshot().len(), 2);

        // 2. Promote node 3 to voter via CLI on follower -> partition_count becomes 3.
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
        let promo_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let promoted = loop {
            let m: ClusterMembersResponse = client
                .get(format!("{base_url}/api/cluster/members"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if m.voters.len() == 3 {
                break m;
            }
            assert!(tokio::time::Instant::now() < promo_deadline);
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        assert_eq!(promoted.voters.len(), 3);
        assert_eq!(promoted.partition_count, 3);
        assert_eq!(ctrl1.exchange_router().members_snapshot().len(), 3);

        // Exercise CLI Members and Rebalance against follower.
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

        // 3. Verify removing an unknown node ID returns 404 Not Found even when
        // sent through the follower (testing leadership check & forwarding).
        let rm_unknown = client
            .post(format!("{base_url}/api/cluster/leave"))
            .json(&ClusterLeaveRequest { node_id: 999 })
            .send()
            .await
            .unwrap();
        assert_eq!(rm_unknown.status(), StatusCode::NOT_FOUND);

        // 4. Remove node 3 via CLI on follower.
        run_cluster_cli(
            &global,
            &ClusterCmd::Leave {
                node_id: 3,
                url: Some(base_url.clone()),
            },
        )
        .await
        .unwrap();
        assert_eq!(ctrl1.members().voters.len(), 2);

        // 5. Remove the follower itself, then verify removing the last remaining voter returns 400.
        let leader_http_addr = reserve_port();
        let leader_listener = tokio::net::TcpListener::bind(leader_http_addr)
            .await
            .unwrap();
        let leader_slot = if leader_id == 1 {
            Arc::clone(&slot1)
        } else {
            Arc::clone(&slot2)
        };
        let leader_router = build_router(test_service_state(leader_id, leader_slot));
        let leader_srv =
            tokio::spawn(async move { axum::serve(leader_listener, leader_router).await.unwrap() });
        let leader_url = format!("http://{leader_http_addr}");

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

        leader_srv.abort();
        http_srv.abort();
        d3.shutdown().await;
        cancel2.cancel();
        cancel1.cancel();
    };

    let (r1, r2, ()) = tokio::join!(
        run_cluster_workflows(
            vec![build_idle()],
            &cfg1,
            cancel1.clone(),
            Some(Arc::clone(&slot1))
        ),
        run_cluster_workflows(
            vec![build_idle()],
            &cfg2,
            cancel2.clone(),
            Some(Arc::clone(&slot2))
        ),
        scenario,
    );
    r1.unwrap();
    r2.unwrap();
}

#[tokio::test]
async fn cluster_dag_transforms_component_across_partition_by_link_and_captures_dlq() {
    use saci::connector::{ConfigValue, Connector, ConnectorContext, Role};
    use saci::service::DlqRegistry;

    struct CustomTestConnector {
        mode: &'static str,
        rows: Vec<(&'static str, i64)>,
        delivered: Arc<Mutex<Vec<RecordBatch>>>,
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

    impl Connector for CustomTestConnector {
        fn name(&self) -> &'static str {
            match self.mode {
                "src" => "test-vec-src",
                "ok_sink" => "test-ok-sink",
                _ => "test-fail-sink",
            }
        }
        fn roles(&self) -> &'static [Role] {
            match self.mode {
                "src" => &[Role::Source],
                _ => &[Role::Sink],
            }
        }
        fn source(
            &self,
            _config: &ConfigValue,
            _ctx: &ConnectorContext,
        ) -> SaciResult<Box<dyn Source>> {
            let batch = if self.rows.is_empty() {
                vec![]
            } else {
                vec![make_orders(&self.rows)]
            };
            Ok(Box::new(VecSource::new(batch)))
        }
        fn sink(
            &self,
            _config: &ConfigValue,
            _ctx: &ConnectorContext,
        ) -> SaciResult<Box<dyn Sink>> {
            let enriched_schema = Arc::new(Schema::new(vec![
                Field::new("customer_id", DataType::Utf8, true),
                Field::new("doubled", DataType::Int64, true),
            ]));
            match self.mode {
                "ok_sink" => Ok(Box::new(CollectingSink {
                    schema: enriched_schema,
                    collected: Arc::clone(&self.delivered),
                })),
                _ => Ok(Box::new(RejectingSink(enriched_schema))),
            }
        }
    }

    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let dlq_dir1 = TempDir::new().unwrap();
    let dlq_dir2 = TempDir::new().unwrap();
    let p1 = reserve_port();
    let p2 = reserve_port();

    let make_kdl = |id: u64, bootstrap: bool, dir: &std::path::Path, dlq_dir: &std::path::Path| {
        format!(
            r#"
mode "cluster"
node id={id} data_dir="{}"
cluster {{
    bootstrap #{bootstrap}
    election_timeout_ms 150
    heartbeat_interval_ms 50
    lease_ttl_ms 2000
    peer id=1 addr="{p1}"
    peer id=2 addr="{p2}"
}}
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
    source "src" connector="test-vec-src" component="InputOrder"
    operator "proj" kind="project" component="InputOrder" into="EnrichedOrder" {{
        config {{
            select "customer_id"
            select "amount * 2 AS doubled"
        }}
    }}
    sink "ok_out" connector="test-ok-sink" component="EnrichedOrder"
    sink "fail_out" connector="test-fail-sink" component="EnrichedOrder" {{
        retry max_attempts=1
    }}
    link from="src" to="proj"
    link from="proj" to="ok_out" partition_by="customer_id"
    link from="proj" to="fail_out" partition_by="customer_id"
}}
"#,
            dir.display(),
            dlq_dir.display()
        )
    };

    let cfg1 = ServiceConfig::from_kdl(&make_kdl(1, true, dir1.path(), dlq_dir1.path())).unwrap();
    let cfg2 = ServiceConfig::from_kdl(&make_kdl(2, false, dir2.path(), dlq_dir2.path())).unwrap();
    cfg1.validate().unwrap();
    cfg2.validate().unwrap();

    let ok1 = Arc::new(Mutex::new(Vec::new()));
    let ok2 = Arc::new(Mutex::new(Vec::new()));
    let dlq_reg1 = Arc::new(DlqRegistry::from_config(&cfg1));
    let dlq_reg2 = Arc::new(DlqRegistry::from_config(&cfg2));

    let built1 = ServiceBuilder::new()
        .connector(CustomTestConnector {
            mode: "src",
            rows: vec![("c1", 5), ("c2", 10), ("c3", 15)],
            delivered: Arc::clone(&ok1),
        })
        .connector(CustomTestConnector {
            mode: "ok_sink",
            rows: vec![],
            delivered: Arc::clone(&ok1),
        })
        .connector(CustomTestConnector {
            mode: "fail_sink",
            rows: vec![],
            delivered: Arc::new(Mutex::new(vec![])),
        })
        .dlq_registry(Arc::clone(&dlq_reg1))
        .build(&cfg1)
        .unwrap();

    let built2 = ServiceBuilder::new()
        .connector(CustomTestConnector {
            mode: "src",
            rows: vec![("c4", 20)],
            delivered: Arc::clone(&ok2),
        })
        .connector(CustomTestConnector {
            mode: "ok_sink",
            rows: vec![],
            delivered: Arc::clone(&ok2),
        })
        .connector(CustomTestConnector {
            mode: "fail_sink",
            rows: vec![],
            delivered: Arc::new(Mutex::new(vec![])),
        })
        .dlq_registry(Arc::clone(&dlq_reg2))
        .build(&cfg2)
        .unwrap();

    let cancel = CancellationToken::new();
    let driver = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let delivered_rows: usize = ok1
                .lock()
                .unwrap()
                .iter()
                .chain(ok2.lock().unwrap().iter())
                .map(RecordBatch::num_rows)
                .sum();
            let dlq_letters = dlq_reg1.get("xform_dlq").map_or(0, |d| d.summary().letters)
                + dlq_reg2.get("xform_dlq").map_or(0, |d| d.summary().letters);
            if delivered_rows == 4 && dlq_letters >= 1 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for transformed component delivery (rows={delivered_rows}, dlq_letters={dlq_letters})"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        cancel.cancel();
    };

    let (r1, r2, ()) = tokio::join!(
        run_cluster_workflows(built1, &cfg1, cancel.clone(), None),
        run_cluster_workflows(built2, &cfg2, cancel.clone(), None),
        driver,
    );
    r1.unwrap();
    r2.unwrap();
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
        if !self
            .failed_once
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(saci::SaciError::generic("transient processor failure"));
        }
        Ok(())
    }
}

#[tokio::test]
async fn cluster_dag_route_branch_and_processor_error_recovery() {
    use saci::operators::{BranchRule, RouteMode, RouteSystem};

    let dir = TempDir::new().unwrap();
    let p1 = reserve_port();
    let kdl = format!(
        r#"
mode "cluster"
node id=1 data_dir="{}"
cluster {{
    bootstrap #true
    election_timeout_ms 150
    heartbeat_interval_ms 50
    lease_ttl_ms 2000
    peer id=1 addr="{p1}"
}}
workflow "w" {{
    source "in" connector="noop" component="Order"
    wasm "proc" path="noop.wasm"
    sink "high_out" connector="noop" component="Order"
    sink "std_out" connector="noop" component="Order"
    link from="in" to="proc"
    link from="proc" to="high_out" branch="high"
    link from="proc" to="std_out" branch="standard"
}}
"#,
        dir.path().display()
    );
    let cfg = ServiceConfig::from_kdl(&kdl).unwrap();

    let high_rows = Arc::new(Mutex::new(Vec::new()));
    let std_rows = Arc::new(Mutex::new(Vec::new()));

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
                // Batch 1 hits FailFirstBatchSystem; must clear dataset without poison loop.
                make_orders(&[("poison", 999)]),
                // Batch 2 succeeds and splits across RouteSystem branch_batches.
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
    let driver = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let h: usize = high_rows
                .lock()
                .unwrap()
                .iter()
                .map(RecordBatch::num_rows)
                .sum();
            let s: usize = std_rows
                .lock()
                .unwrap()
                .iter()
                .map(RecordBatch::num_rows)
                .sum();
            if h == 1 && s == 1 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for routed batches (high={h}, std={s})"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        cancel.cancel();
    };

    let (res, ()) = tokio::join!(
        run_cluster_workflows(vec![dag], &cfg, cancel.clone(), None),
        driver
    );
    let stats = res.unwrap();
    assert_eq!(stats.batches_failed, 1, "only batch 1 should fail");
    assert_eq!(
        high_rows.lock().unwrap()[0].num_rows(),
        1,
        "only non-poisoned VIP row should reach high_out"
    );
    assert_eq!(
        std_rows.lock().unwrap()[0].num_rows(),
        1,
        "only non-poisoned regular row should reach std_out"
    );
}
