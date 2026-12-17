//! Workflow lifecycle control, over a real socket.
//!
//! The fixture is a CSV `FileSource` linked straight to a CSV `FileSink` under
//! `run "continuous"`: no wasm artifact, no Docker, no external
//! service, and a runner that keeps iterating so a pause is observable as
//! iterations that stop climbing.
//!
//! What is exercised end to end:
//!
//! - The pause gate itself: a parked runner completes no further iteration,
//!   and resuming releases it.
//! - `pause`/`resume`, `stop`/`start` and `restart` over
//!   `POST /api/workflows/{id}/{verb}`, each observed through
//!   `GET /api/workflows`.
//! - A stop that drains: the sink file is complete once the workflow reports
//!   `stopped`.
//! - The refusals: `404` for an unknown workflow, `409` for a verb that is
//!   illegal from the current state or for a workflow that cannot be rebuilt.
//! - `http { control #false }`: no `/api/workflows` at all, while `/health`
//!   still answers.
//!
//! ```text
//! cargo nextest run -p saci --all-features --test workflow_lifecycle
//! ```

#![cfg(all(feature = "connector-file", feature = "service", feature = "codec-csv"))]

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::time::{Duration, Instant};

use tokio::sync::RwLock;
use tokio::task::LocalSet;
use tokio_util::sync::CancellationToken;

use saci::service::ServiceConfig;
use saci::service::WorkflowStats;
use saci::service::{LifecycleRegistryBuilder, PauseHandle, RunControl};
use saci::service::{RunOptions, run_supervised};
use saci::service::{ServiceBuilder, rebuild_blocker};
use saci::service::{ServiceModeLabel, ServiceState, build_router};

/// How long a state poll waits before it gives up and fails the test.
const SETTLE_BUDGET: Duration = Duration::from_secs(10);

/// A quoted KDL string reads backslashes as escapes, so a Windows path has to
/// go in with forward slashes.
fn path_text(path: &std::path::Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

/// One workflow, `orders`: a CSV file straight into a CSV file.
///
/// `run_mode` is `"continuous"` for a runner that keeps iterating, or
/// `"once"` for one that reaches the end of its own work.
fn config_kdl(input: &str, output: &str, data_dir: &str, run_mode: &str, control: bool) -> String {
    let control = if control { "#true" } else { "#false" };
    format!(
        r#"
mode "standalone"

node id=1 name="saci-workflow-lifecycle" data_dir="{data_dir}"

run "{run_mode}"

workflow "orders" name="Orders" {{
    codec "csv_fmt" format="csv" {{
        config has_headers=#true
    }}

    source "orders_in" connector="file" component="Order" codec="csv_fmt" {{
        config {{
            path "{input}"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}

    sink "orders_out" connector="file" component="Order" codec="csv_fmt" {{
        config {{
            path "{output}"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}

    link from="orders_in" to="orders_out"
}}

http bind="127.0.0.1:0" control={control}

observability log_level="warn"
"#
    )
}

/// Two independent workflows, `orders` and `refunds`, each a CSV file into a
/// CSV file, both iterating forever. What the service-wide verbs act on.
fn two_workflow_config_kdl(input: &str, output: &str, data_dir: &str) -> String {
    format!(
        r#"
mode "standalone"

node id=1 name="saci-workflow-lifecycle-pair" data_dir="{data_dir}"

run "continuous"

workflow "orders" {{
    codec "orders_csv" format="csv" {{
        config has_headers=#true
    }}

    source "orders_in" connector="file" component="Order" codec="orders_csv" {{
        config {{
            path "{input}"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}

    sink "orders_out" connector="file" component="Order" codec="orders_csv" {{
        config {{
            path "{output}.orders.csv"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}

    link from="orders_in" to="orders_out"
}}

workflow "refunds" {{
    codec "refunds_csv" format="csv" {{
        config has_headers=#true
    }}

    source "refunds_in" connector="file" component="Order" codec="refunds_csv" {{
        config {{
            path "{input}"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}

    sink "refunds_out" connector="file" component="Order" codec="refunds_csv" {{
        config {{
            path "{output}.refunds.csv"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}

    link from="refunds_in" to="refunds_out"
}}

http bind="127.0.0.1:0"

observability log_level="warn"
"#
    )
}

/// Two workflows joined by one in-process channel. `ServiceConfig::validate`
/// requires both halves, and each half is what makes its workflow
/// unrebuildable: the pair is created once per process.
///
/// `drain` blocks in `next_batch` for as long as the producer holds the
/// channel's only sender, which is exactly why the test drives `bridged`.
#[cfg(feature = "connector-channel")]
fn channel_config_kdl(input: &str, output: &str, data_dir: &str) -> String {
    format!(
        r#"
mode "standalone"

node id=1 name="saci-workflow-lifecycle-channel" data_dir="{data_dir}"

run "continuous"

workflow "bridged" {{
    codec "csv_fmt" format="csv" {{
        config has_headers=#true
    }}

    source "orders_in" connector="file" component="Order" codec="csv_fmt" {{
        config {{
            path "{input}"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}

    sink "bridge_out" connector="channel" component="Order" {{
        config name="lifecycle-bridge" {{
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}

    link from="orders_in" to="bridge_out"
}}

workflow "drain" {{
    codec "out_csv" format="csv" {{
        config has_headers=#true
    }}

    source "bridge_in" connector="channel" component="Order" {{
        config name="lifecycle-bridge" {{
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}

    sink "orders_out" connector="file" component="Order" codec="out_csv" {{
        config {{
            path "{output}"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}

    link from="bridge_in" to="orders_out"
}}

http bind="127.0.0.1:0"

observability log_level="warn"
"#
    )
}

/// Write the fixture CSV plus a config, and return the config's path.
fn fixture(dir: &std::path::Path, kdl: impl FnOnce(&str, &str) -> String) -> std::path::PathBuf {
    let input = dir.join("orders.csv");
    std::fs::write(&input, "id,total\n1,10.5\n2,20.25\n3,30.75\n").expect("write the csv fixture");
    let config_path = dir.join("service.kdl");
    std::fs::write(&config_path, kdl(&path_text(&input), &path_text(dir))).expect("write config");
    config_path
}

/// A running service: supervisors on this `LocalSet`, the control plane on an
/// ephemeral port.
struct Harness {
    addr: String,
    cancel: CancellationToken,
    client: reqwest::Client,
    /// Each workflow's live stats, in config order: what `GET /status` reads.
    stats: Vec<Arc<RwLock<WorkflowStats>>>,
}

impl Harness {
    /// Build every workflow, register it for control, serve the router, and
    /// start one supervisor per workflow.
    ///
    /// Must be called inside a [`LocalSet`]: a supervisor owns a
    /// `BuiltWorkflow`, so its future is not `Send`.
    async fn start(config_path: &std::path::Path) -> Self {
        Self::start_with_builder(config_path, ServiceBuilder::new()).await
    }

    async fn start_with_builder(config_path: &std::path::Path, builder: ServiceBuilder) -> Self {
        saci::service::install_aws_lc_rs_provider();
        let config = ServiceConfig::load(config_path).expect("config loads");

        let mut factory = builder.into_factory(&config);
        let mut built = Vec::with_capacity(config.workflows.len());
        for workflow in &config.workflows {
            built.push(factory.build(workflow).expect("workflow builds"));
        }

        let mut registry_builder = LifecycleRegistryBuilder::new();
        let channels: Vec<_> = config
            .workflows
            .iter()
            .map(|workflow| {
                registry_builder.register(
                    &workflow.id,
                    workflow.name.as_deref(),
                    rebuild_blocker(workflow),
                )
            })
            .collect();
        let registry = Arc::new(registry_builder.build());

        let stats: Vec<(String, Arc<RwLock<WorkflowStats>>)> = built
            .iter()
            .map(|b| {
                (
                    b.workflow_id.clone(),
                    Arc::new(RwLock::new(WorkflowStats::default())),
                )
            })
            .collect();

        let state = ServiceState {
            node_id: config.node.id,
            node_name: config.node.name.clone(),
            mode: ServiceModeLabel::Standalone,
            started_at: Instant::now(),
            prometheus_registry: Arc::new(prometheus::Registry::new()),
            liveness: Arc::new(AtomicU64::new(0)),
            ready: Arc::new(AtomicBool::new(true)),
            standalone_stats: Some(stats.clone()),
            inspector: None,
            lifecycle: config.http.control.then_some(registry),
            dlq: None,
            lineage: None,
            cluster: saci::service::ClusterSlot::default(),
            cluster_control: false,
        };

        let cancel = CancellationToken::new();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral port");
        let addr = listener.local_addr().expect("local addr").to_string();
        let router = build_router(state);
        let server_cancel = cancel.clone();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(async move { server_cancel.cancelled().await })
                .await;
        });

        let config = Rc::new(config);
        let factory = Rc::new(RefCell::new(factory));
        for (index, (service, control)) in built.into_iter().zip(channels).enumerate() {
            let config = config.clone();
            let factory = factory.clone();
            let live = stats[index].1.clone();
            let cancel = cancel.child_token();
            let control = config.http.control.then_some(control);
            tokio::task::spawn_local(async move {
                let _ = run_supervised(
                    service,
                    &config.workflows[index],
                    cancel,
                    Some(live),
                    None,
                    &factory,
                    control,
                )
                .await;
            });
        }

        tokio::time::sleep(Duration::from_millis(50)).await;
        Self {
            addr,
            cancel,
            client: reqwest::Client::new(),
            stats: stats.into_iter().map(|(_, live)| live).collect(),
        }
    }

    async fn get(&self, path: &str) -> reqwest::Response {
        self.client
            .get(format!("http://{}{path}", self.addr))
            .send()
            .await
            .expect("GET reaches the control plane")
    }

    async fn post(&self, path: &str) -> reqwest::Response {
        self.client
            .post(format!("http://{}{path}", self.addr))
            .send()
            .await
            .expect("POST reaches the control plane")
    }

    /// One workflow's published status.
    async fn status(&self, id: &str) -> serde_json::Value {
        let response = self.get(&format!("/api/workflows/{id}")).await;
        assert_eq!(response.status(), 200, "GET /api/workflows/{id}");
        response.json().await.expect("status is JSON")
    }

    /// Poll until the workflow reports one of `wanted`, or fail.
    async fn await_state(&self, id: &str, wanted: &[&str]) -> serde_json::Value {
        let deadline = Instant::now() + SETTLE_BUDGET;
        let mut last = serde_json::Value::Null;
        while Instant::now() < deadline {
            last = self.status(id).await;
            let state = last["state"].as_str().unwrap_or_default();
            if wanted.contains(&state) {
                return last;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("workflow '{id}' never reached {wanted:?}; last status: {last}");
    }

    /// Poll until the workflow has moved at least `rows` rows, or fail.
    ///
    /// A `stop` that lands before the first pass has drained anything is a
    /// legitimate outcome with an empty sink file, so a test asserting on the
    /// drain waits for real work first.
    async fn await_rows(&self, rows: u64) {
        let deadline = Instant::now() + SETTLE_BUDGET;
        let mut last = serde_json::Value::Null;
        while Instant::now() < deadline {
            last = self
                .get("/status")
                .await
                .json()
                .await
                .expect("status is JSON");
            if last["standalone"][0]["rows_processed"]
                .as_u64()
                .is_some_and(|moved| moved >= rows)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("the workflow never moved {rows} rows; last status: {last}");
    }

    /// The first workflow's `iterations`, as `/status` reports it.
    async fn iterations(&self) -> u64 {
        let body: serde_json::Value = self
            .get("/status")
            .await
            .json()
            .await
            .expect("status is JSON");
        body["standalone"][0]["iterations"]
            .as_u64()
            .expect("a standalone workflow reports iterations")
    }

    /// Forget what workflow `index` last published. A run publishes its own running totals
    /// after every pass, so once the run being waited for is the only one alive, whatever
    /// `GET /status` reports afterwards is that run's.
    async fn forget_stats(&self, index: usize) {
        *self.stats[index].write().await = WorkflowStats::default();
    }

    /// Poll until workflow `index` publishes a pass, or fail. After
    /// [`Self::forget_stats`], that pass is one that ended after the call.
    async fn await_pass(&self, index: usize) {
        let deadline = Instant::now() + SETTLE_BUDGET;
        let mut last = serde_json::Value::Null;
        while Instant::now() < deadline {
            last = self
                .get("/status")
                .await
                .json()
                .await
                .expect("status is JSON");
            if last["standalone"][index]["iterations"]
                .as_u64()
                .is_some_and(|passes| passes >= 1)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("workflow {index} never finished a pass; last status: {last}");
    }

    fn stop(self) {
        self.cancel.cancel();
    }
}

#[tokio::test]
async fn pause_parks_the_runner_and_resume_releases_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let output = dir.path().join("orders_out.csv");
    let out_text = path_text(&output);
    let config_path = fixture(dir.path(), |input, data_dir| {
        config_kdl(input, &out_text, data_dir, "continuous", true)
    });

    let config = ServiceConfig::load(&config_path).expect("config loads");
    let built = ServiceBuilder::new()
        .build(&config)
        .expect("the file workflow builds")
        .remove(0);

    let live = Arc::new(RwLock::new(WorkflowStats::default()));
    let cancel = CancellationToken::new();
    let (handle, gate) = PauseHandle::new();
    let mut parked = handle.parked();

    let local = LocalSet::new();
    local
        .run_until(async {
            let runner = {
                let live = live.clone();
                let cancel = cancel.clone();
                tokio::task::spawn_local(async move {
                    built
                        .run(RunOptions::new(RunControl::new(cancel, gate)).live_stats(live))
                        .await
                })
            };

            // Let the runner get going, then park it.
            tokio::time::sleep(Duration::from_millis(200)).await;
            handle.request_pause();
            tokio::time::timeout(SETTLE_BUDGET, parked.changed())
                .await
                .expect("the runner parks within the budget")
                .expect("the pause handle outlives the runner");
            assert!(*parked.borrow_and_update(), "the runner reported parked");

            let frozen = live.read().await.iterations;
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(
                live.read().await.iterations,
                frozen,
                "a parked runner completes no further iteration"
            );

            handle.request_resume();
            let deadline = Instant::now() + SETTLE_BUDGET;
            while Instant::now() < deadline && live.read().await.iterations == frozen {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert!(
                live.read().await.iterations > frozen,
                "resuming releases the runner"
            );

            cancel.cancel();
            let stats = tokio::time::timeout(SETTLE_BUDGET, runner)
                .await
                .expect("the runner exits within the budget")
                .expect("the runner task did not panic")
                .expect("cancellation is a clean exit");
            assert!(stats.iterations > frozen);
        })
        .await;
}

#[tokio::test]
async fn pause_and_resume_round_trip_over_http() {
    let dir = tempfile::tempdir().expect("tempdir");
    let output = dir.path().join("orders_out.csv");
    let out_text = path_text(&output);
    let config_path = fixture(dir.path(), |input, data_dir| {
        config_kdl(input, &out_text, data_dir, "continuous", true)
    });

    LocalSet::new()
        .run_until(async {
            let harness = Harness::start(&config_path).await;
            harness.await_state("orders", &["running"]).await;

            let response = harness.post("/api/workflows/orders/pause").await;
            assert!(
                matches!(response.status().as_u16(), 200 | 202),
                "pause is accepted: {}",
                response.status()
            );
            let body: serde_json::Value = response.json().await.expect("pause answers a status");
            assert!(
                matches!(body["state"].as_str(), Some("pausing" | "paused")),
                "pause reports a transition: {body}"
            );

            let paused = harness.await_state("orders", &["paused"]).await;
            assert_eq!(paused["id"], "orders");
            assert_eq!(paused["name"], "Orders");
            assert_eq!(paused["restartable"], true);

            // The list endpoint agrees with the single-workflow one.
            let list: Vec<serde_json::Value> = harness
                .get("/api/workflows")
                .await
                .json()
                .await
                .expect("the list is JSON");
            assert_eq!(list.len(), 1, "one declared workflow");
            assert_eq!(list[0]["state"], "paused");

            // `/status` carries the same state, and the supervised runner
            // really stopped: asserting only the badge would pass on a
            // supervisor that publishes `paused` without parking anything.
            let status: serde_json::Value = harness
                .get("/status")
                .await
                .json()
                .await
                .expect("status is JSON");
            assert_eq!(status["standalone"][0]["state"], "paused");
            let frozen = harness.iterations().await;
            tokio::time::sleep(Duration::from_millis(400)).await;
            assert_eq!(
                harness.iterations().await,
                frozen,
                "a paused workflow completes no further iteration"
            );

            let response = harness.post("/api/workflows/orders/resume").await;
            assert!(matches!(response.status().as_u16(), 200 | 202));
            harness.await_state("orders", &["running"]).await;

            let deadline = Instant::now() + SETTLE_BUDGET;
            while Instant::now() < deadline && harness.iterations().await == frozen {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert!(
                harness.iterations().await > frozen,
                "resuming releases the runner"
            );

            harness.stop();
        })
        .await;
}

#[tokio::test]
async fn restart_starts_a_second_run() {
    let dir = tempfile::tempdir().expect("tempdir");
    let output = dir.path().join("orders_out.csv");
    let out_text = path_text(&output);
    let config_path = fixture(dir.path(), |input, data_dir| {
        config_kdl(input, &out_text, data_dir, "continuous", true)
    });

    LocalSet::new()
        .run_until(async {
            let harness = Harness::start(&config_path).await;
            let first = harness.await_state("orders", &["running"]).await;
            assert_eq!(first["runs"], 1);

            let response = harness.post("/api/workflows/orders/restart").await;
            assert!(
                matches!(response.status().as_u16(), 200 | 202),
                "restart is accepted: {}",
                response.status()
            );

            let deadline = Instant::now() + SETTLE_BUDGET;
            loop {
                let status = harness.await_state("orders", &["running"]).await;
                if status["runs"] == 2 {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "restart never started a second runner: {status}"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }

            harness.stop();
        })
        .await;
}

#[tokio::test]
async fn stop_then_start_drains_and_rebuilds() {
    let dir = tempfile::tempdir().expect("tempdir");
    let output = dir.path().join("orders_out.csv");
    let out_text = path_text(&output);
    let config_path = fixture(dir.path(), |input, data_dir| {
        config_kdl(input, &out_text, data_dir, "continuous", true)
    });

    LocalSet::new()
        .run_until(async {
            let harness = Harness::start(&config_path).await;
            harness.await_state("orders", &["running"]).await;
            harness.await_rows(3).await;

            let response = harness.post("/api/workflows/orders/stop").await;
            assert!(
                matches!(response.status().as_u16(), 200 | 202),
                "stop is accepted: {}",
                response.status()
            );
            harness.await_state("orders", &["stopped"]).await;

            // The drain called `finish()`, so the sink file is complete.
            let written = std::fs::read_to_string(&output).expect("the sink wrote its file");
            assert!(
                written.contains("10.5") && written.contains("30.75"),
                "a stopped workflow leaves a complete sink file: {written:?}"
            );

            let response = harness.post("/api/workflows/orders/start").await;
            assert!(
                matches!(response.status().as_u16(), 200 | 202),
                "start is accepted: {}",
                response.status()
            );
            let running = harness.await_state("orders", &["running"]).await;
            assert_eq!(running["runs"], 2, "start built and ran a second time");

            harness.stop();
        })
        .await;
}

/// A `once` workflow finishes its own work, and its supervisor returns so
/// the process can exit. Three behaviours hang off that, and this pins all
/// three: the published state is `completed`, the entry survives for reading,
/// and a rebuild verb answers `503` because nothing is listening any more.
/// The dashboard's own `verb_allowed` disables `start` and `restart` from
/// `completed` for the same reason.
#[tokio::test]
async fn a_completed_workflow_cannot_be_started_again() {
    let dir = tempfile::tempdir().expect("tempdir");
    let output = dir.path().join("orders_out.csv");
    let out_text = path_text(&output);
    let config_path = fixture(dir.path(), |input, data_dir| {
        config_kdl(input, &out_text, data_dir, "once", true)
    });

    LocalSet::new()
        .run_until(async {
            let harness = Harness::start(&config_path).await;
            let done = harness.await_state("orders", &["completed"]).await;
            assert_eq!(done["runs"], 1);
            assert_eq!(
                done["restartable"], true,
                "nothing about this workflow's shape blocks a rebuild"
            );

            for verb in ["start", "restart"] {
                let response = harness.post(&format!("/api/workflows/orders/{verb}")).await;
                assert_eq!(
                    response.status(),
                    503,
                    "{verb} on a completed workflow has no supervisor to reach"
                );
                let body: serde_json::Value = response.json().await.expect("a refusal is JSON");
                assert!(
                    body["error"]
                        .as_str()
                        .unwrap_or_default()
                        .contains("supervisor"),
                    "the refusal says why: {body}"
                );
            }

            harness.stop();
        })
        .await;
}

#[tokio::test]
async fn unknown_workflow_and_illegal_transition_are_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let output = dir.path().join("orders_out.csv");
    let out_text = path_text(&output);
    let config_path = fixture(dir.path(), |input, data_dir| {
        config_kdl(input, &out_text, data_dir, "continuous", true)
    });

    LocalSet::new()
        .run_until(async {
            let harness = Harness::start(&config_path).await;
            harness.await_state("orders", &["running"]).await;

            let response = harness.post("/api/workflows/nope/stop").await;
            assert_eq!(response.status(), 404, "no such workflow");
            let body: serde_json::Value = response.json().await.expect("a refusal is JSON");
            assert!(
                body["error"].as_str().unwrap_or_default().contains("nope"),
                "the refusal names the workflow: {body}"
            );

            // Already running: resume is satisfied, not an error.
            let response = harness.post("/api/workflows/orders/resume").await;
            assert_eq!(response.status(), 200, "resume while running is a no-op");
            let body: serde_json::Value = response.json().await.expect("a status is JSON");
            assert_eq!(body["state"], "running");

            harness.post("/api/workflows/orders/stop").await;
            harness.await_state("orders", &["stopped"]).await;

            let response = harness.post("/api/workflows/orders/pause").await;
            assert_eq!(response.status(), 409, "pause from stopped is illegal");
            let body: serde_json::Value = response.json().await.expect("a refusal is JSON");
            assert!(
                body["error"].as_str().unwrap_or_default().contains("pause"),
                "the refusal names the verb: {body}"
            );

            harness.stop();
        })
        .await;
}

#[cfg(feature = "connector-channel")]
#[tokio::test]
async fn a_channel_workflow_is_restartable_and_supports_rebuild_verbs() {
    let dir = tempfile::tempdir().expect("tempdir");
    let output = dir.path().join("orders_out.csv");
    let out_text = path_text(&output);
    let config_path = fixture(dir.path(), |input, data_dir| {
        channel_config_kdl(input, &out_text, data_dir)
    });

    LocalSet::new()
        .run_until(async {
            let harness = Harness::start(&config_path).await;
            let status = harness.await_state("bridged", &["running"]).await;
            assert_eq!(status["restartable"], true);
            assert!(
                status["restart_blocked_reason"].is_null(),
                "channel workflow is restartable: {status}"
            );

            // Pause keeps the runner and every resource it holds alive.
            let response = harness.post("/api/workflows/bridged/pause").await;
            assert!(
                matches!(response.status().as_u16(), 200 | 202),
                "pause is accepted: {}",
                response.status()
            );
            harness.await_state("bridged", &["paused"]).await;

            // Stop + start rebuilds the channel sink slot cleanly without 409.
            let response = harness.post("/api/workflows/bridged/stop").await;
            assert!(
                matches!(response.status().as_u16(), 200 | 202),
                "stop is accepted: {}",
                response.status()
            );
            harness.await_state("bridged", &["stopped"]).await;

            let response = harness.post("/api/workflows/bridged/start").await;
            assert!(
                matches!(response.status().as_u16(), 200 | 202),
                "start is accepted: {}",
                response.status()
            );
            let status = harness.await_state("bridged", &["running"]).await;
            assert!(
                status["runs"].as_u64().unwrap_or(0) >= 2,
                "bridged rebuilt and incremented runs: {status}"
            );

            // Also restart the downstream source half of the channel.
            let response = harness.post("/api/workflows/drain/restart").await;
            assert!(
                matches!(response.status().as_u16(), 200 | 202),
                "restart is accepted: {}",
                response.status()
            );
            let drain = harness.await_state("drain", &["running"]).await;
            assert!(
                drain["runs"].as_u64().unwrap_or(0) >= 2,
                "drain rebuilt and incremented runs: {drain}"
            );

            // Service-wide restart rebuilds both halves together and data keeps flowing.
            let resp_all = harness.post("/api/service/restart").await;
            assert!(
                matches!(resp_all.status().as_u16(), 200 | 202),
                "service restart is accepted: {}",
                resp_all.status()
            );
            let bridged_after = harness.await_state("bridged", &["running"]).await;
            let drain_after = harness.await_state("drain", &["running"]).await;
            assert!(bridged_after["runs"].as_u64().unwrap_or(0) >= 3);
            assert!(drain_after["runs"].as_u64().unwrap_or(0) >= 3);

            // `drain` is a standalone run: it reads its source until it reports EOF or the
            // workflow is stopped, and writes what it read when that pass ends. So the rows a
            // `bridged` run sends reach the file when it finishes and `drain` sees EOF, not
            // when they arrive.
            //
            // The service restart stops the two halves in no fixed order, so the old `drain`
            // run can take the rebuilt `bridged` run's channel and write its rows before it
            // stops. A `bridged` run reads its file once, so nothing would then be left for
            // the rebuilt `drain` run. Settle that first: stop `bridged`, then wait for a
            // `drain` pass that ended after the stop, which has written whatever the rebuilt
            // `bridged` run sent.
            let response = harness.post("/api/workflows/bridged/stop").await;
            assert!(
                matches!(response.status().as_u16(), 200 | 202),
                "stop is accepted: {}",
                response.status()
            );
            harness.await_state("bridged", &["stopped"]).await;
            harness.forget_stats(1).await;
            harness.await_pass(1).await;

            // A `bridged` run started now exists only beside the rebuilt `drain` run, so its
            // rows reach the file through that run or not at all. Forget what the stopped
            // run published, wait for the new run to move its three rows into the channel,
            // then stop it: its sink closing is what ends `drain`'s pass.
            let before = std::fs::read_to_string(&output).unwrap_or_default();
            let delivered_before = before.lines().filter(|l| l.starts_with("1,")).count();
            harness.forget_stats(0).await;
            let response = harness.post("/api/workflows/bridged/start").await;
            assert!(
                matches!(response.status().as_u16(), 200 | 202),
                "start is accepted: {}",
                response.status()
            );
            harness.await_state("bridged", &["running"]).await;
            harness.await_rows(3).await;

            let response = harness.post("/api/workflows/bridged/stop").await;
            assert!(
                matches!(response.status().as_u16(), 200 | 202),
                "stop is accepted: {}",
                response.status()
            );
            harness.await_state("bridged", &["stopped"]).await;

            let deadline = Instant::now() + SETTLE_BUDGET;
            loop {
                let text = std::fs::read_to_string(&output).unwrap_or_default();
                if text.lines().filter(|l| l.starts_with("1,")).count() > delivered_before {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "the drain rebuilt by the dual restart delivered nothing; output:\n{text}"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }

            harness.stop();
        })
        .await;
}

#[tokio::test]
async fn control_disabled_has_no_workflow_routes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let output = dir.path().join("orders_out.csv");
    let out_text = path_text(&output);
    let config_path = fixture(dir.path(), |input, data_dir| {
        config_kdl(input, &out_text, data_dir, "continuous", false)
    });

    LocalSet::new()
        .run_until(async {
            let harness = Harness::start(&config_path).await;

            for path in [
                "/api/workflows",
                "/api/workflows/orders",
                "/api/workflows/orders/pause",
            ] {
                let response = harness.get(path).await;
                assert_eq!(response.status(), 404, "{path} is not mounted");
            }

            let response = harness.get("/health").await;
            assert_eq!(response.status(), 200, "the control plane still answers");

            harness.stop();
        })
        .await;
}

#[tokio::test]
async fn a_service_wide_verb_moves_every_workflow() {
    let dir = tempfile::tempdir().expect("tempdir");
    let prefix = dir.path().join("out");
    let prefix_text = path_text(&prefix);
    let config_path = fixture(dir.path(), |input, data_dir| {
        two_workflow_config_kdl(input, &prefix_text, data_dir)
    });

    LocalSet::new()
        .run_until(async {
            let harness = Harness::start(&config_path).await;
            harness.await_state("orders", &["running"]).await;
            harness.await_state("refunds", &["running"]).await;

            let response = harness.post("/api/service/pause").await;
            assert!(
                matches!(response.status().as_u16(), 200 | 202),
                "a service-wide pause is accepted: {}",
                response.status()
            );
            let report: serde_json::Value = response.json().await.expect("a report is JSON");
            assert_eq!(
                report["applied"].as_array().map(Vec::len),
                Some(2),
                "both workflows took the verb: {report}"
            );
            assert_eq!(
                report["refused"].as_array().map(Vec::len),
                Some(0),
                "nothing refused it: {report}"
            );
            harness.await_state("orders", &["paused"]).await;
            harness.await_state("refunds", &["paused"]).await;

            let response = harness.post("/api/service/resume").await;
            assert!(matches!(response.status().as_u16(), 200 | 202));
            harness.await_state("orders", &["running"]).await;
            harness.await_state("refunds", &["running"]).await;

            let response = harness.post("/api/service/stop").await;
            assert!(matches!(response.status().as_u16(), 200 | 202));
            harness.await_state("orders", &["stopped"]).await;
            harness.await_state("refunds", &["stopped"]).await;

            let response = harness.post("/api/service/start").await;
            assert!(matches!(response.status().as_u16(), 200 | 202));
            for id in ["orders", "refunds"] {
                let status = harness.await_state(id, &["running"]).await;
                assert_eq!(status["runs"], 2, "{id} was built and run a second time");
            }

            harness.stop();
        })
        .await;
}

/// A verb no workflow can take fails the request with 409 (here pausing when
/// every workflow is already stopped), while service-wide stop/start now
/// reaches `channel` bridge workflows cleanly.
#[cfg(feature = "connector-channel")]
#[tokio::test]
async fn a_service_wide_verb_reports_the_workflows_it_cannot_reach() {
    let dir = tempfile::tempdir().expect("tempdir");
    let output = dir.path().join("orders_out.csv");
    let out_text = path_text(&output);
    let config_path = fixture(dir.path(), |input, data_dir| {
        channel_config_kdl(input, &out_text, data_dir)
    });

    LocalSet::new()
        .run_until(async {
            let harness = Harness::start(&config_path).await;
            harness.await_state("bridged", &["running"]).await;
            harness.await_state("drain", &["running"]).await;

            let stop_all = harness.post("/api/service/stop").await;
            assert!(
                matches!(stop_all.status().as_u16(), 200 | 202),
                "service-wide stop reaches both channel workflows: {}",
                stop_all.status()
            );
            harness.await_state("bridged", &["stopped"]).await;
            harness.await_state("drain", &["stopped"]).await;

            // Pausing when every workflow is stopped refuses all workflows with 409.
            let response = harness.post("/api/service/pause").await;
            assert_eq!(
                response.status(),
                409,
                "not one workflow could take pause while stopped"
            );
            let report: serde_json::Value = response.json().await.expect("a report is JSON");
            assert_eq!(report["applied"].as_array().map(Vec::len), Some(0));
            assert_eq!(
                report["refused"].as_array().map(Vec::len),
                Some(2),
                "both workflows refused pause while stopped: {report}"
            );

            harness.stop();
        })
        .await;
}

/// A workflow whose processor uses an injected runtime via
/// [`ServiceBuilder::runtime`] is now restartable (`restartable: true`)
/// and rebuilds cleanly across `stop`/`start` and `restart`.
#[cfg(feature = "wasm-host")]
#[tokio::test]
async fn injected_runtime_workflow_is_restartable_and_rebuilds_cleanly() {
    use saci::component::Component;
    use saci::pipeline::Pipeline;

    struct Order;
    impl Component for Order {
        fn name() -> &'static str {
            "Order"
        }
        fn schema() -> Arc<arrow_schema::Schema> {
            Arc::new(arrow_schema::Schema::new(vec![
                arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
                arrow_schema::Field::new("total", arrow_schema::DataType::Float64, false),
            ]))
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let output = dir.path().join("orders_out.csv");
    let out_text = path_text(&output);
    let config_path = fixture(dir.path(), |input, data_dir| {
        format!(
            r#"
mode "standalone"
node id=1 name="saci-injected-runtime" data_dir="{data_dir}"
run "continuous"

workflow "orders" name="Injected Orders" {{
    codec "csv_fmt" format="csv" {{
        config has_headers=#true
    }}
    source "orders_in" connector="file" component="Order" codec="csv_fmt" {{
        config {{
            path "{input}"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    wasm "custom_proc" {{ }}
    sink "orders_out" connector="file" component="Order" codec="csv_fmt" {{
        config {{
            path "{out_text}"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    link from="orders_in" to="custom_proc"
    link from="custom_proc" to="orders_out"
}}

http bind="127.0.0.1:0"
observability log_level="warn"
"#
        )
    });

    let mut pipeline = Pipeline::new("custom_proc");
    pipeline.data_mut().register::<Order>().expect("register");
    let builder = ServiceBuilder::new().runtime("custom_proc", pipeline);

    LocalSet::new()
        .run_until(async {
            let harness = Harness::start_with_builder(&config_path, builder).await;
            let status = harness.await_state("orders", &["running"]).await;
            assert_eq!(status["restartable"], true);
            assert!(
                status["restart_blocked_reason"].is_null(),
                "injected runtime must be restartable: {status}"
            );

            let resp = harness.post("/api/workflows/orders/restart").await;
            assert!(
                matches!(resp.status().as_u16(), 200 | 202),
                "restart succeeds: {}",
                resp.status()
            );
            let deadline = Instant::now() + SETTLE_BUDGET;
            loop {
                let s = harness.status("orders").await;
                if s["state"] == "running" && s["runs"].as_u64().unwrap_or(0) >= 2 {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for injected runtime workflow runs >= 2: {s}"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }

            // The pass that writes the rows can still be under way when the restart settles.
            let deadline = Instant::now() + SETTLE_BUDGET;
            loop {
                let out = std::fs::read_to_string(&output).unwrap_or_default();
                if out.contains("1,10.5") {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "injected runtime processed CSV rows: {out}"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            harness.stop();
        })
        .await;
}
