//! HTTP control-plane for the SACI service.
//!
//! Five endpoints, always present:
//!
//! | Endpoint    | Purpose |
//! |-------------|---------|
//! | `GET /`        | Redirect to the dashboard, or the list of mounted endpoints |
//! | `GET /health`  | Liveness probe: checks watchdog counter freshness |
//! | `GET /ready`   | Readiness probe: checks the `ready` flag |
//! | `GET /metrics` | Prometheus metrics exposition |
//! | `GET /status`  | Rich JSON status: node identity, uptime, build and standalone stats |
//!
//! Plus, when the inspector is enabled, the JSON API and dashboard from
//! [`inspector`], and when standalone-mode lifecycle
//! control is enabled, the workflow endpoints from
//! [`lifecycle`].
//!
//! In `mode "cluster"`, `GET /api/cluster/members` is mounted too, and the
//! `POST /api/cluster/{join,leave,rebalance}` routes when `http { control }`
//! is on. A cluster router times a request out after 35 s instead of 10 s,
//! because a membership change waits for a Raft commit.
//!
//! ## Usage
//!
//! ```rust,no_run
//! # #[cfg(feature = "service")]
//! # {
//! use std::sync::{Arc, atomic::{AtomicBool, AtomicU64}};
//! use std::time::Instant;
//! use saci::service::{ServiceState, ServiceModeLabel, build_router, serve_http,
//!                     spawn_watchdog};
//! use saci::service::HttpConfig;
//! use tokio_util::sync::CancellationToken;
//!
//! #[tokio::main]
//! async fn main() {
//!     let registry = Arc::new(prometheus::Registry::new());
//!     let otel_exporter = opentelemetry_prometheus::exporter()
//!         .without_counter_suffixes()
//!         .with_registry((*registry).clone())
//!         .build()
//!         .expect("build otel exporter");
//!     let provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
//!         .with_reader(otel_exporter)
//!         .build();
//!     opentelemetry::global::set_meter_provider(provider);
//!
//!     saci::metrics::init();
//!
//!     let state = ServiceState {
//!         node_id: 1,
//!         node_name: Some("worker-a".to_string()),
//!         mode: ServiceModeLabel::Standalone,
//!         started_at: Instant::now(),
//!         prometheus_registry: registry,
//!         liveness: Arc::new(AtomicU64::new(0)),
//!         ready: Arc::new(AtomicBool::new(false)),
//!         standalone_stats: None,
//!         inspector: None,
//!         lifecycle: None,
//!         dlq: None,
//!         lineage: None,
//!         cluster: saci::service::ClusterSlot::default(),
//!         cluster_control: false,
//!     };
//!
//!     let cancel = CancellationToken::new();
//!     let _watchdog = spawn_watchdog(state.clone(), cancel.child_token());
//!
//!     let cfg = HttpConfig { bind: "127.0.0.1:8080".to_string(), enabled: true, control: true, reload_body: false };
//!     serve_http(&cfg, state, cancel).await.unwrap();
//! }
//! # }
//! ```
//!
//! [`serve_http`] binds `HttpConfig::bind` itself. To serve on a socket you
//! already hold, such as a port-0 listener whose address you need first,
//! pass it to [`serve_http_on`].

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

use axum::{
    Json, Router,
    extract::State,
    http::{StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Redirect, Response},
    routing::get,
};
use prometheus::{Registry, TextEncoder};
use serde::Serialize;
use tokio::sync::RwLock;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;

use crate::error::{SaciError, SaciResult};
use crate::service::config::HttpConfig;
use crate::service::standalone::WorkflowStats;

#[cfg(feature = "service-cluster")]
mod cluster;
mod dlq;
mod inspector;
mod lifecycle;
mod lineage;

/// The body of every refusal from the lifecycle and dead letter queue
/// routes.
#[derive(Serialize)]
pub(super) struct ControlError {
    error: String,
}

/// A JSON `{ "error": .. }` refusal with the given status.
pub(super) fn refuse(status: StatusCode, error: String) -> Response {
    (status, Json(ControlError { error })).into_response()
}

/// Which mode the service is running in, as reported by `/status`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ServiceModeLabel {
    /// Single-node operation, no consensus.
    Standalone,
    /// Multi-node Raft cluster.
    Cluster,
}

/// Shared service state passed into every axum handler via [`State`].
///
/// All fields are cheaply cloneable (atomic refs, `Arc`s, etc.) so axum can
/// clone this per-request without overhead.
#[derive(Clone)]
pub struct ServiceState {
    /// This node's Raft ID (or standalone node ID).
    pub node_id: u64,
    /// Optional human-readable node label.
    pub node_name: Option<String>,
    /// Whether the service runs in standalone or cluster mode.
    pub mode: ServiceModeLabel,
    /// Wall-clock time at which the service started.
    pub started_at: Instant,
    /// Prometheus registry used by `/metrics` to gather and encode metrics.
    pub prometheus_registry: Arc<Registry>,
    /// Monotonic counter incremented every second by the watchdog task.
    ///
    /// The `/health` handler compares this against the expected minimum value
    /// (based on elapsed seconds since start) to detect a wedged service.
    pub liveness: Arc<AtomicU64>,
    /// Set to `true` once the service is ready to serve traffic.
    ///
    /// Standalone: flipped after the first successful pipeline run.
    /// Cluster: flipped after Raft convergence and first successful
    ///   claim (or no-claims-available signal).
    pub ready: Arc<AtomicBool>,
    /// Per-workflow standalone statistics supplied by the standalone runner,
    /// keyed by workflow id. `None` in cluster mode.
    pub standalone_stats: Option<Vec<(String, Arc<RwLock<WorkflowStats>>)>>,
    /// The in-process inspector, when telemetry capture is enabled.
    ///
    /// `None` disables `/api/*` and `/ui` entirely: the router does not merge
    /// those routes, so they 404 rather than answering 403 for a feature the
    /// operator switched off.
    pub inspector: Option<crate::inspector::Inspector>,
    /// The workflow lifecycle registry, when the control endpoints are
    /// enabled.
    ///
    /// `None` in cluster mode and under `http { control #false }`: the router
    /// does not merge `/api/workflows*` at all, so those routes 404 rather
    /// than answering 403 for a surface the operator switched off.
    pub lifecycle: Option<Arc<crate::service::lifecycle::LifecycleRegistry>>,
    /// Every declared dead letter queue, when at least one workflow declares
    /// a `dlq` block.
    ///
    /// `None` means the router carries no `/api/dlq` at all, so those routes
    /// 404 rather than answering an empty list for a feature no workflow
    /// asked for.
    pub dlq: Option<Arc<crate::service::dlq::DlqRegistry>>,
    /// OpenLineage dispatcher and dataset/column lineage graphs for
    /// `/api/lineage` and `/api/workflows/{id}/lineage`.
    pub lineage: Option<Arc<crate::service::lineage::LineageDispatcher>>,
    /// Live cluster membership / rebalance controller populated when running
    /// in `mode "cluster"`.
    /// Present in every build, so a `ServiceState` literal compiles whether
    /// or not `service-cluster` is on; without it the slot stays empty.
    pub cluster: ClusterSlot,
    /// Mount `POST /api/cluster/{join,leave,rebalance}`, from
    /// `http { control }`. Read only in `mode "cluster"`.
    pub cluster_control: bool,
}

/// The cluster controller a `mode "cluster"` node publishes once it has
/// started; empty in standalone mode and in builds without `service-cluster`.
///
/// Clones share one slot.
#[derive(Clone, Default)]
pub struct ClusterSlot {
    #[cfg(feature = "service-cluster")]
    inner: Arc<std::sync::OnceLock<Arc<crate::service::cluster::ClusterController>>>,
}

impl ClusterSlot {
    /// The published controller, or `None` before the node has started.
    #[cfg(feature = "service-cluster")]
    #[must_use]
    pub fn get(&self) -> Option<&Arc<crate::service::cluster::ClusterController>> {
        self.inner.get()
    }

    /// Publish `controller`; a second call keeps the first.
    #[cfg(feature = "service-cluster")]
    pub(crate) fn set(&self, controller: Arc<crate::service::cluster::ClusterController>) {
        let _ = self.inner.set(controller);
    }
}

/// Build the axum [`Router`] with the origin and the five control-plane
/// routes, plus the inspector's JSON API and dashboard, and the workflow
/// lifecycle endpoints, when they are enabled.
///
/// Both optional groups are merged, not gated inside a handler, so a disabled
/// inspector has no `/api/topology` and no `/ui` at all, and a service with no
/// lifecycle registry has no `/api/workflows`. In `mode "cluster"` the router
/// carries `GET /api/cluster/members`, the three `POST /api/cluster/*` routes
/// when `ServiceState::cluster_control` is set, and a 35 s request timeout
/// in place of 10 s. The lifecycle backfill, reload and cursor-reset routes
/// have no request timeout.
///
/// The router is not bound to a port here; call [`serve_http`] for that.
pub fn build_router(state: ServiceState) -> Router {
    let mut router = Router::new()
        .route("/", get(handle_root))
        .route("/health", get(handle_health))
        .route("/ready", get(handle_ready))
        .route("/metrics", get(handle_metrics))
        .route("/status", get(handle_status));

    if let Some(inspector) = &state.inspector {
        router = router.merge(inspector::routes());
        if inspector.ui_enabled() {
            router = router.merge(inspector::ui_routes());
        }
    }

    if state.lifecycle.is_some() {
        router = router.merge(lifecycle::routes());
    }

    // The read routes need only a declared queue; a replay runs inside a
    // workflow's runner, so the two `POST`s need the lifecycle plane that
    // knows whether one is live.
    if state.dlq.is_some() {
        router = router.merge(dlq::read_routes());
        if state.lifecycle.is_some() {
            router = router.merge(dlq::control_routes());
        }
    }

    if state.lineage.is_some() {
        router = router.merge(lineage::routes());
    }

    #[cfg(feature = "service-cluster")]
    if matches!(state.mode, ServiceModeLabel::Cluster) {
        router = router.merge(cluster::read_routes());
        if state.cluster_control {
            router = router.merge(cluster::control_routes());
        }
    }

    let timeout = if matches!(state.mode, ServiceModeLabel::Cluster) {
        Duration::from_secs(35)
    } else {
        Duration::from_secs(10)
    };

    let mut router = router.layer(TimeoutLayer::with_status_code(
        StatusCode::REQUEST_TIMEOUT,
        timeout,
    ));
    // Merged after the timeout layer, so a backfill, reload or cursor reset
    // is not cut at the request timeout.
    if state.lifecycle.is_some() {
        router = router.merge(lifecycle::long_routes());
    }

    router.layer(TraceLayer::new_for_http()).with_state(state)
}

/// Spawn the liveness watchdog task.
///
/// Increments `state.liveness` by 1 every second. If the main service loop
/// deadlocks the watchdog stops ticking, the `/health` counter goes stale, and
/// the health-check orchestrator restarts the pod.
///
/// The same tick is the single writer for `saci_watchdog_ticks_total`, `saci_ready`
/// and `saci_uptime_seconds`.
///
/// The task exits cleanly when `cancel` is cancelled.
pub fn spawn_watchdog(state: ServiceState, cancel: CancellationToken) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    let val = state.liveness.fetch_add(1, Ordering::Relaxed) + 1;
                    crate::metrics::instruments().service_gauges(
                        val,
                        state.ready.load(Ordering::Relaxed),
                        state.started_at.elapsed().as_secs_f64(),
                    );
                }
                _ = cancel.cancelled() => break,
            }
        }
        tracing::debug!("watchdog task stopped");
    })
}

// ── Handlers ──────────────────────────────────────────────────────────────────

/// The always-present endpoints, as the plain-text index at `/` lists them.
const PROBE_INDEX: &str = "\
  GET /health   liveness
  GET /ready    readiness
  GET /metrics  Prometheus exposition
  GET /status   node identity, uptime and runner counters
";

/// The inspector's JSON endpoints, listed when the dashboard is off.
const API_INDEX: &str = "\
  GET /api/topology  pipeline graph
  GET /api/snapshot  current counters
  GET /api/traces    recent spans
  GET /api/logs      recent log records
";

/// `GET /`: the bare origin.
///
/// A browser pointed at the address the startup banner prints arrives here.
/// Axum's fallback would answer it with a bodyless 404, which reads as a
/// service that never bound the port, so the origin redirects to the dashboard
/// when one is mounted and names the endpoints that are when it is not.
async fn handle_root(State(state): State<ServiceState>) -> Response {
    let api_mounted = match &state.inspector {
        Some(inspector) if inspector.ui_enabled() => {
            return Redirect::temporary("/ui").into_response();
        }
        Some(_) => true,
        None => false,
    };

    let mut body = String::from("saci-service\n\n");
    body.push_str(PROBE_INDEX);
    #[cfg(feature = "service-cluster")]
    if matches!(state.mode, ServiceModeLabel::Cluster) {
        body.push_str(
            "  GET  /api/cluster/members   active Raft voters, learners, leader, and partition assignment\n",
        );
        if state.cluster_control {
            body.push_str(
                "  POST /api/cluster/join      add a node to the Raft cluster\n\
                 \x20 POST /api/cluster/leave     remove a node from the Raft cluster\n\
                 \x20 POST /api/cluster/rebalance trigger partition and window state rebalancing\n",
            );
        }
    }
    if api_mounted {
        body.push_str(API_INDEX);
        body.push_str(
            "\nThe dashboard is off: [observability.inspector] ui = true serves it at /ui.\n",
        );
    } else {
        body.push_str(
            "\nThe inspector is off: [observability.inspector] enabled = true serves the JSON API and the /ui dashboard.\n",
        );
    }

    ([(CONTENT_TYPE, "text/plain; charset=utf-8")], body).into_response()
}

/// How many seconds of liveness-counter lag before `/health` returns 503.
const LIVENESS_STALE_SECONDS: u64 = 5;

/// Response body for `GET /health`.
#[derive(Serialize)]
struct HealthBody {
    status: &'static str,
    uptime_seconds: u64,
    liveness_counter: u64,
}

/// `GET /health`: liveness probe.
///
/// Returns `200 OK` when the watchdog counter has been updated within the last
/// [`LIVENESS_STALE_SECONDS`] seconds, and `503` when the counter is stale,
/// which indicates a potential deadlock in the main loop.
async fn handle_health(State(state): State<ServiceState>) -> impl IntoResponse {
    let uptime_seconds = state.started_at.elapsed().as_secs();
    let liveness_counter = state.liveness.load(Ordering::Relaxed);

    // The watchdog bumps once per second. After N seconds of uptime we expect
    // the counter to be at least (uptime_seconds - LIVENESS_STALE_SECONDS).
    let minimum_expected = uptime_seconds.saturating_sub(LIVENESS_STALE_SECONDS);
    let is_alive = liveness_counter >= minimum_expected;

    let body = HealthBody {
        status: if is_alive { "alive" } else { "stale" },
        uptime_seconds,
        liveness_counter,
    };

    if is_alive {
        (StatusCode::OK, Json(body)).into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
    }
}

/// Response body for `GET /ready`.
#[derive(Serialize)]
struct ReadyBody {
    status: &'static str,
}

/// `GET /ready`: readiness probe.
///
/// Returns `200 OK` when the service is ready to handle work, `503` otherwise.
async fn handle_ready(State(state): State<ServiceState>) -> impl IntoResponse {
    if state.ready.load(Ordering::Relaxed) {
        (StatusCode::OK, Json(ReadyBody { status: "ready" })).into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ReadyBody {
                status: "not_ready",
            }),
        )
            .into_response()
    }
}

/// `GET /metrics`: Prometheus metrics exposition.
///
/// Returns the full text in Prometheus exposition format 0.0.4.
async fn handle_metrics(State(state): State<ServiceState>) -> impl IntoResponse {
    let encoder = TextEncoder::new();
    let families = state.prometheus_registry.gather();
    let body = encoder.encode_to_string(&families).unwrap_or_default();
    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4")],
        body,
    )
        .into_response()
}

// ── /status response types ────────────────────────────────────────────────────

#[derive(Serialize)]
struct BuildInfo {
    version: &'static str,
}

#[derive(Serialize)]
struct StandaloneStatusBody {
    workflow_id: String,
    /// Where the workflow's runner is, when lifecycle control is enabled.
    /// Absent otherwise, so a status document from a service without the
    /// control plane is byte-for-byte what it always was.
    #[serde(skip_serializing_if = "Option::is_none")]
    state: Option<crate::inspector_wire::WorkflowRunState>,
    iterations: u64,
    rows_processed: u64,
    source_batches_drained: u64,
    sink_batches_written: u64,
    iteration_errors: u64,
    /// Sum of per-item processing time; stream mode only (0 in batch mode).
    total_busy_micros: u64,
    /// Slowest single item; stream mode only (0 in batch mode).
    max_item_micros: u64,
}

#[derive(Serialize)]
struct StatusBody {
    node_id: u64,
    node_name: Option<String>,
    mode: ServiceModeLabel,
    uptime_seconds: u64,
    build: BuildInfo,
    standalone: Option<Vec<StandaloneStatusBody>>,
}

/// `GET /status`: rich operational status.
///
/// Returns a JSON document with node identity, uptime and build info, plus
/// per-workflow statistics in standalone mode.
async fn handle_status(State(state): State<ServiceState>) -> impl IntoResponse {
    let uptime_seconds = state.started_at.elapsed().as_secs();

    let standalone = if state.mode == ServiceModeLabel::Standalone {
        match &state.lifecycle {
            Some(registry) => {
                let entries = registry.standalone_entries();
                let mut body = Vec::with_capacity(entries.len());
                for (workflow_id, wf_state, stats_lock) in entries {
                    let fallback_lock = state.standalone_stats.as_ref().and_then(|s| {
                        s.iter()
                            .find(|(id, _)| *id == workflow_id)
                            .map(|(_, lock)| Arc::clone(lock))
                    });
                    let stats = match stats_lock.or(fallback_lock) {
                        Some(lock) => lock.read().await.clone(),
                        None => WorkflowStats::default(),
                    };
                    body.push(StandaloneStatusBody {
                        workflow_id,
                        state: Some(wf_state),
                        iterations: stats.iterations,
                        rows_processed: stats.rows_processed,
                        source_batches_drained: stats.source_batches_drained,
                        sink_batches_written: stats.sink_batches_written,
                        iteration_errors: stats.iteration_errors,
                        total_busy_micros: stats.total_busy_micros,
                        max_item_micros: stats.max_item_micros,
                    });
                }
                Some(body)
            }
            None => match &state.standalone_stats {
                Some(entries) => {
                    let mut body = Vec::with_capacity(entries.len());
                    for (workflow_id, stats_lock) in entries {
                        let stats = stats_lock.read().await;
                        body.push(StandaloneStatusBody {
                            workflow_id: workflow_id.clone(),
                            state: None,
                            iterations: stats.iterations,
                            rows_processed: stats.rows_processed,
                            source_batches_drained: stats.source_batches_drained,
                            sink_batches_written: stats.sink_batches_written,
                            iteration_errors: stats.iteration_errors,
                            total_busy_micros: stats.total_busy_micros,
                            max_item_micros: stats.max_item_micros,
                        });
                    }
                    Some(body)
                }
                // Standalone mode but the runner has not supplied per-workflow
                // stats yet (e.g. a `ServiceState` built without going through
                // `serve.rs`): report no entries rather than guessing a
                // workflow id.
                None => Some(Vec::new()),
            },
        }
    } else {
        None
    };

    Json(StatusBody {
        node_id: state.node_id,
        node_name: state.node_name.clone(),
        mode: state.mode,
        uptime_seconds,
        build: BuildInfo {
            version: env!("CARGO_PKG_VERSION"),
        },
        standalone,
    })
}

/// Bind and serve the HTTP control plane.
///
/// If `config.enabled` is `false` this function logs a notice and returns
/// immediately without binding any port. Otherwise it binds `config.bind` and
/// serves on that listener through [`serve_http_on`], which a caller that
/// needs the port before the server starts calls with a listener of its own.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if:
/// - `config.bind` is not a valid [`std::net::SocketAddr`].
/// - The OS rejects the `bind` call (e.g. port already in use).
/// - The server fails, as [`serve_http_on`] describes.
pub async fn serve_http(
    config: &HttpConfig,
    state: ServiceState,
    cancel: CancellationToken,
) -> SaciResult<()> {
    if !config.enabled {
        tracing::info!("HTTP control plane disabled");
        return Ok(());
    }

    let addr: std::net::SocketAddr = config.bind.parse().map_err(|e| {
        SaciError::generic(format!("invalid HTTP bind address '{}': {e}", config.bind))
    })?;

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| SaciError::generic(format!("failed to bind HTTP server on {addr}: {e}")))?;

    serve_http_on(listener, state, cancel).await
}

/// Serve the HTTP control plane on a listener the caller already bound.
///
/// [`serve_http`] binds `config.bind` and calls this. A caller that binds
/// `127.0.0.1:0` itself, reads the port from the listener and passes it here
/// leaves no gap in which another process can take the port.
///
/// The listener is served as it is. There is no [`HttpConfig`] here, so
/// `enabled` is not consulted.
///
/// The server runs until `cancel` is cancelled, at which point axum drains
/// any in-flight requests and exits cleanly.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if the listener's local address cannot be
/// read or the server fails.
pub async fn serve_http_on(
    listener: tokio::net::TcpListener,
    state: ServiceState,
    cancel: CancellationToken,
) -> SaciResult<()> {
    let addr = listener.local_addr().map_err(|e| {
        SaciError::generic(format!("failed to read the HTTP listener's address: {e}"))
    })?;

    tracing::info!("HTTP control plane listening on {addr}");

    let router = build_router(state);

    axum::serve(listener, router)
        .with_graceful_shutdown(async move { cancel.cancelled().await })
        .await
        .map_err(|e| SaciError::generic(format!("HTTP server error: {e}")))?;

    tracing::info!("HTTP control plane shut down cleanly");
    Ok(())
}

#[cfg(all(test, feature = "service"))]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU64};
    use std::time::{Duration, Instant};

    // ── Helpers ───────────────────────────────────────────────────────────────

    fn make_prometheus_registry() -> Arc<Registry> {
        Arc::new(Registry::new())
    }

    fn make_state(mode: ServiceModeLabel) -> ServiceState {
        ServiceState {
            node_id: 1,
            node_name: Some("test-node".to_string()),
            mode,
            started_at: Instant::now(),
            prometheus_registry: make_prometheus_registry(),
            liveness: Arc::new(AtomicU64::new(0)),
            ready: Arc::new(AtomicBool::new(false)),
            standalone_stats: None,
            inspector: None,
            lifecycle: None,
            dlq: None,
            lineage: None,
            cluster: ClusterSlot::default(),
            cluster_control: true,
        }
    }

    /// Bind to an ephemeral port and return the address + cancel token + task handle.
    async fn bind_server(
        state: ServiceState,
    ) -> (
        String,
        CancellationToken,
        tokio::task::JoinHandle<SaciResult<()>>,
    ) {
        let cancel = CancellationToken::new();
        // Every test in this module drives the server with a reqwest client,
        // which 0.13 refuses to build without an installed crypto provider.
        crate::service::install_aws_lc_rs_provider();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        let handle = tokio::spawn(serve_http_on(listener, state, cancel.clone()));

        // Give the server a moment to start.
        tokio::time::sleep(Duration::from_millis(50)).await;

        (addr, cancel, handle)
    }

    #[tokio::test]
    async fn test_root_redirects_to_ui_when_inspector_enabled() {
        let mut state = make_state(ServiceModeLabel::Standalone);
        state.inspector = Some(crate::inspector::Inspector::new(
            &crate::inspector::InspectorConfig::default(),
        ));

        let (addr, cancel, _handle) = bind_server(state).await;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let resp = client.get(format!("http://{addr}/")).send().await.unwrap();
        assert_eq!(resp.status(), 307);
        assert_eq!(resp.headers().get("location").unwrap(), "/ui");

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_root_lists_probe_endpoints_when_inspector_disabled() {
        let state = make_state(ServiceModeLabel::Standalone);
        // inspector is None by default.

        let (addr, cancel, _handle) = bind_server(state).await;
        let resp = reqwest::get(format!("http://{addr}/")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body = resp.text().await.unwrap();
        assert!(body.contains("/health"));
        assert!(body.contains("/status"));
        assert!(!body.contains("/api/topology"));

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_root_lists_api_endpoints_when_ui_disabled() {
        let mut state = make_state(ServiceModeLabel::Standalone);
        state.inspector = Some(crate::inspector::Inspector::new(
            &crate::inspector::InspectorConfig {
                ui: false,
                ..crate::inspector::InspectorConfig::default()
            },
        ));

        let (addr, cancel, _handle) = bind_server(state).await;
        let resp = reqwest::get(format!("http://{addr}/")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body = resp.text().await.unwrap();
        assert!(body.contains("/api/topology"));
        assert!(body.contains("/ui"));

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_health_returns_200_when_liveness_fresh() {
        let state = make_state(ServiceModeLabel::Standalone);
        // Immediately after start uptime is ~0 s and the liveness counter is 0,
        // so the minimum expected value saturates to 0 and the check passes.
        let (addr, cancel, _handle) = bind_server(state).await;
        let resp = reqwest::get(format!("http://{addr}/health")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(body["status"], "alive");

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_health_returns_503_when_liveness_stale() {
        let mut state = make_state(ServiceModeLabel::Standalone);
        // Wind back started_at by 60 seconds so uptime ≈ 60 s.
        state.started_at = Instant::now() - Duration::from_secs(60);
        // Leave the liveness counter at 0, far below the minimum expected (~55).

        let (addr, cancel, _handle) = bind_server(state).await;
        let resp = reqwest::get(format!("http://{addr}/health")).await.unwrap();
        assert_eq!(resp.status(), 503);
        let body: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(body["status"], "stale");

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_ready_returns_200_when_ready_true() {
        let state = make_state(ServiceModeLabel::Standalone);
        state.ready.store(true, Ordering::Relaxed);

        let (addr, cancel, _handle) = bind_server(state).await;
        let resp = reqwest::get(format!("http://{addr}/ready")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(body["status"], "ready");

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_ready_returns_503_when_not_ready() {
        let state = make_state(ServiceModeLabel::Standalone);
        // ready is false by default.

        let (addr, cancel, _handle) = bind_server(state).await;
        let resp = reqwest::get(format!("http://{addr}/ready")).await.unwrap();
        assert_eq!(resp.status(), 503);
        let body: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(body["status"], "not_ready");

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_metrics_returns_200_with_prometheus_body() {
        let state = make_state(ServiceModeLabel::Standalone);
        let (addr, cancel, _handle) = bind_server(state).await;
        let resp = reqwest::get(format!("http://{addr}/metrics"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);

        let content_type = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            content_type.contains("text/plain"),
            "expected text/plain content-type, got: {content_type}"
        );

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_status_standalone_mode_returns_correct_json() {
        let stats = Arc::new(RwLock::new(WorkflowStats {
            iterations: 42,
            rows_processed: 420_000,
            source_batches_drained: 120,
            sink_batches_written: 119,
            iteration_errors: 2,
            ..Default::default()
        }));

        let mut state = make_state(ServiceModeLabel::Standalone);
        state.standalone_stats = Some(vec![("w".to_string(), stats)]);

        let (addr, cancel, _handle) = bind_server(state).await;
        let resp = reqwest::get(format!("http://{addr}/status")).await.unwrap();
        assert_eq!(resp.status(), 200);

        let body: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(body["node_id"], 1);
        assert_eq!(body["mode"], "standalone");
        assert!(body.get("cluster").is_none());
        assert!(!body["standalone"].is_null());
        assert_eq!(body["standalone"][0]["workflow_id"], "w");
        assert_eq!(body["standalone"][0]["iterations"], 42);
        assert_eq!(body["standalone"][0]["rows_processed"], 420_000);

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_graceful_shutdown_exits_within_2_seconds() {
        let state = make_state(ServiceModeLabel::Standalone);
        let (addr, cancel, handle) = bind_server(state).await;

        let resp = reqwest::get(format!("http://{addr}/health")).await.unwrap();
        assert_eq!(resp.status(), 200);

        cancel.cancel();

        let res = tokio::time::timeout(Duration::from_secs(2), handle).await;
        assert!(res.is_ok(), "server shutdown took longer than 2 seconds");
        assert!(res.unwrap().unwrap().is_ok());
    }

    #[tokio::test]
    async fn test_bind_failure_on_taken_port_returns_error() {
        // Bind a listener on port 0, then try to bind the same address.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let state = make_state(ServiceModeLabel::Standalone);
        let cfg = HttpConfig {
            bind: addr.to_string(),
            enabled: true,
            control: false,
            reload_body: false,
        };
        let cancel = CancellationToken::new();

        let result = serve_http(&cfg, state, cancel).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.category(), "generic");
        assert!(
            err.message().contains("bind"),
            "error should mention bind: {err}"
        );

        drop(listener);
    }

    #[tokio::test]
    async fn serve_http_on_serves_on_the_listener_it_is_handed() {
        crate::service::install_aws_lc_rs_provider();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(serve_http_on(
            listener,
            make_state(ServiceModeLabel::Standalone),
            cancel.clone(),
        ));

        let resp = reqwest::get(format!("http://{addr}/health")).await.unwrap();
        assert_eq!(resp.status(), 200);
        // The listener the server holds is the one that was bound, so its
        // port is never free for anyone else.
        assert!(
            std::net::TcpListener::bind(addr).is_err(),
            "{addr} must stay taken while the server runs"
        );

        cancel.cancel();
        let done = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("server shutdown took longer than 2 seconds");
        assert!(done.unwrap().is_ok());
    }

    #[tokio::test]
    async fn serve_http_binds_its_address_and_stops_when_cancelled() {
        let cfg = HttpConfig {
            bind: "127.0.0.1:0".to_string(),
            enabled: true,
            control: false,
            reload_body: false,
        };
        let cancel = CancellationToken::new();
        cancel.cancel();

        let result = tokio::time::timeout(
            Duration::from_secs(2),
            serve_http(&cfg, make_state(ServiceModeLabel::Standalone), cancel),
        )
        .await
        .expect("a cancelled server must return within 2 seconds");
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_http_disabled_returns_ok_immediately() {
        let state = make_state(ServiceModeLabel::Standalone);
        let cfg = HttpConfig {
            bind: "127.0.0.1:0".to_string(),
            enabled: false,
            control: false,
            reload_body: false,
        };
        let cancel = CancellationToken::new();

        let result = serve_http(&cfg, state, cancel).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_watchdog_stops_on_cancellation() {
        let state = make_state(ServiceModeLabel::Standalone);
        let cancel = CancellationToken::new();
        let liveness = state.liveness.clone();

        let handle = spawn_watchdog(state, cancel.clone());

        // Wait a few ticks.
        tokio::time::sleep(Duration::from_millis(150)).await;
        let before = liveness.load(Ordering::Relaxed);
        assert!(before > 0, "watchdog should have ticked at least once");

        cancel.cancel();
        // Give the task time to exit.
        tokio::time::sleep(Duration::from_millis(100)).await;

        let after = liveness.load(Ordering::Relaxed);
        // After a short wait the counter should have stabilised.
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let final_val = liveness.load(Ordering::Relaxed);

        // The task should have stopped; the counter must not grow significantly
        // more than ~1 (one in-flight tick may have started before cancel).
        assert!(
            final_val <= after + 1,
            "watchdog should stop after cancel: before={before}, after={after}, final={final_val}"
        );

        handle.abort();
    }

    /// A cluster node has no lifecycle plane, so with a declared queue it
    /// mounts only the DLQ read routes.
    #[tokio::test]
    async fn cluster_router_mounts_no_dlq_posts() {
        use crate::service::config::test_support::{minimal_standalone_kdl, parse};
        let config = parse(&minimal_standalone_kdl()).expect("parse");
        let mut state = make_state(ServiceModeLabel::Cluster);
        state.dlq = Some(Arc::new(crate::service::dlq::DlqRegistry::from_config(
            &config,
        )));

        let (addr, cancel, _handle) = bind_server(state).await;
        let client = reqwest::Client::new();
        let read = client
            .get(format!("http://{addr}/api/dlq"))
            .send()
            .await
            .unwrap();
        assert_eq!(read.status(), 200);
        let replay = client
            .post(format!("http://{addr}/api/workflows/w/dlq/replay"))
            .send()
            .await
            .unwrap();
        assert_eq!(replay.status(), 404);

        cancel.cancel();
    }

    /// A standalone state whose reload channel is answered by `answer`, and the bodies the
    /// reload loop received.
    fn reload_state(
        reload_body: bool,
        answer: impl Fn() -> Result<
            crate::inspector_wire::ReloadReport,
            super::super::lifecycle::ReloadError,
        > + Send
        + 'static,
        delay: Duration,
    ) -> (ServiceState, Arc<std::sync::Mutex<Vec<Option<String>>>>) {
        use super::super::lifecycle::{LifecycleRegistryBuilder, ReloadEnvelope};
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ReloadEnvelope>();
        let received = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&received);
        tokio::spawn(async move {
            while let Some(envelope) = rx.recv().await {
                seen.lock().unwrap().push(envelope.kdl);
                tokio::time::sleep(delay).await;
                let _ = envelope.reply.send(answer());
            }
        });
        let registry = LifecycleRegistryBuilder::new()
            .reload_channel(tx)
            .reload_body(reload_body)
            .build();
        let mut state = make_state(ServiceModeLabel::Standalone);
        state.lifecycle = Some(Arc::new(registry));
        (state, received)
    }

    #[tokio::test]
    async fn a_reload_body_needs_reload_body_enabled() {
        let ok = || Ok(crate::inspector_wire::ReloadReport::default());
        let (state, received) = reload_state(false, ok, Duration::ZERO);
        let (addr, cancel, _handle) = bind_server(state).await;
        let client = reqwest::Client::new();
        let url = format!("http://{addr}/api/reload");

        let refused = client
            .post(&url)
            .body("mode \"standalone\"")
            .send()
            .await
            .unwrap();
        assert_eq!(refused.status(), 403);
        let text = refused.text().await.unwrap();
        assert!(text.contains("reload_body #true"), "{text}");
        assert!(
            received.lock().unwrap().is_empty(),
            "a refused body reaches no reload"
        );
        let empty = client.post(&url).send().await.unwrap();
        assert_eq!(empty.status(), 200);
        assert_eq!(*received.lock().unwrap(), vec![None]);
        cancel.cancel();

        let (state, received) = reload_state(true, ok, Duration::ZERO);
        let (addr, cancel, _handle) = bind_server(state).await;
        let url = format!("http://{addr}/api/service/reload");
        let accepted = client.post(&url).body("cfg").send().await.unwrap();
        assert_eq!(accepted.status(), 200);
        let empty = client.post(&url).send().await.unwrap();
        assert_eq!(empty.status(), 200);
        assert_eq!(
            *received.lock().unwrap(),
            vec![Some("cfg".to_string()), None]
        );
        cancel.cancel();
    }

    #[tokio::test]
    async fn a_reload_applied_with_errors_is_500_and_a_refused_one_400() {
        use super::super::lifecycle::ReloadError;
        crate::service::install_aws_lc_rs_provider();
        let client = reqwest::Client::new();
        for (answer, status, text) in [
            (
                ReloadError::Applied("sink 'x' did not drain".to_string()),
                500,
                "reload applied with errors: sink 'x' did not drain",
            ),
            (
                ReloadError::Rejected("bad config".to_string()),
                400,
                "reload failed: bad config",
            ),
        ] {
            let (state, _) = reload_state(false, move || Err(answer.clone()), Duration::ZERO);
            let (addr, cancel, _handle) = bind_server(state).await;
            let resp = client
                .post(format!("http://{addr}/api/reload"))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), status);
            let body = resp.text().await.unwrap();
            assert!(body.contains(text), "{body}");
            cancel.cancel();
        }
    }

    /// A reload outlasts the 10 s request timeout the other routes keep.
    #[tokio::test]
    async fn a_reload_is_not_cut_at_the_request_timeout() {
        let ok = || Ok(crate::inspector_wire::ReloadReport::default());
        let (state, _) = reload_state(false, ok, Duration::from_secs(11));
        let (addr, cancel, _handle) = bind_server(state).await;
        let resp = reqwest::Client::new()
            .post(format!("http://{addr}/api/reload"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        cancel.cancel();
    }
}
