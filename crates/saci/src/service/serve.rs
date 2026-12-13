//! [`serve`]: run a [`ServiceConfig`] as a service until it is told to stop.
//!
//! `serve` initialises logging and OpenTelemetry, builds every workflow from
//! the registered factories, wires the HTTP control plane and watchdog, then
//! dispatches to the standalone or cluster runner. It waits for SIGINT,
//! SIGTERM or [`ServeOptions::shutdown`], then drains all tasks within the
//! 30-second shutdown budget.
//!
//! The `ready` flag flips as soon as the runner is spawned, not after the first
//! successful pipeline iteration.
//!
//! The `saci-service serve` subcommand is a thin wrapper: it loads the config,
//! applies command-line overrides and calls [`serve`]. An application that
//! embeds the service calls it directly with its own [`ServiceBuilder`].

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::{Duration, Instant, SystemTime};

use futures::future::LocalBoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use opentelemetry_prometheus::exporter;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

use crate::inspector_wire::{ReloadReport, WorkflowRunState, WorkflowTopology};
use crate::service::RedbStateClient;
use crate::service::alert::AlertDispatcher;
use crate::service::builder::{
    BuiltWorkflow, FactorySettings, WorkflowFactory, rebuild_blocker, reload_blockers,
};
use crate::service::config::{ServiceConfig, ServiceMode, WorkflowSpec};
use crate::service::dlq::DlqRegistry;
use crate::service::http::{ServiceModeLabel, ServiceState};
use crate::service::lifecycle::{
    LifecycleRegistry, LifecycleRegistryBuilder, ReloadEnvelope, ReloadError, ReloadPlan,
    SupervisorChannels, Swap, TopologySlot, run_supervised,
};
use crate::service::standalone::WorkflowStats;
use crate::service::topology::{update_topology_from_config, workflow_topology};
use crate::service::{
    ServiceBuilder, ShutdownCoordinator, serve_http, serve_http_on, spawn_watchdog,
};
use crate::{SaciError, SaciResult};

/// Total time a stop gets, shared by its two stages: each runner's own
/// cancellation drain (flush staged batches, `finish()` every sink, report
/// where flow control ended), then the HTTP and watchdog tasks. Overrunning it
/// returns [`ServeExit::ShutdownBudgetExceeded`] without printing the
/// clean-stop line.
const SHUTDOWN_BUDGET: Duration = Duration::from_secs(30);

/// The most `serve` waits, within the shutdown budget, for queued alerts to be delivered.
const ALERT_FLUSH_BUDGET: Duration = Duration::from_secs(5);

/// How [`serve`] reports itself and what it persists.
#[derive(Debug, Clone, Default)]
pub struct ServeOptions {
    /// The config file, when there is one: with a `store` block configured its
    /// raw bytes (before variable substitution, so `${VAR}` secrets stay as
    /// references) are stored beside the redb state. `None` stores nothing.
    pub config_path: Option<PathBuf>,
    /// Print the three stdout lines `serve` owns: `saci-service listening on
    /// ..`, the dashboard or endpoints line, and `saci-service stopped
    /// cleanly`.
    pub announce: bool,
    /// Stops the service when cancelled, as SIGINT and SIGTERM do. `None`
    /// leaves the OS signals as the only way to stop it.
    pub shutdown: Option<CancellationToken>,
    /// A bound listener to serve the HTTP control plane on instead of
    /// binding `http.bind`, so the caller knows the address before `serve`
    /// starts and no other process can take the port in between. `serve`
    /// takes the socket over, sets it non-blocking, announces its address and
    /// writes that address into `http.bind`. Nothing is served on it when
    /// `http.enabled` is `false`. The `Arc` keeps `ServeOptions` `Clone`.
    pub http_listener: Option<Arc<std::net::TcpListener>>,
}

/// How a [`serve`] call that stopped without an error ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServeExit {
    /// Every runner, the HTTP server and the watchdog drained inside the
    /// shutdown budget.
    Clean,
    /// The 30-second shutdown budget ran out before the runners or the
    /// background tasks finished draining. A binary exits non-zero on this.
    ShutdownBudgetExceeded,
}

/// Runs `config` as a service until a shutdown signal, [`ServeOptions::shutdown`]
/// or a runner exit stops it.
///
/// `builder` carries the factories the workflows are built from; `serve`
/// applies the dead letter queue registry and the inspector to it. Every
/// workflow is built before the HTTP port is bound, so a bad config is a
/// startup failure.
///
/// The HTTP control plane serves on [`ServeOptions::http_listener`] when one
/// is given. Otherwise a `http.bind` with port 0 is bound once, before the
/// runners start, and that socket is served. A bind of any other address
/// that fails is logged and the service keeps running without it.
///
/// Installs the process-wide tracing subscriber and OpenTelemetry meter
/// provider, so it runs at most once per process.
///
/// # Errors
///
/// Logging or store initialisation failures, a workflow that does not build,
/// an invalid HTTP bind address, a port 0 address that cannot be bound, a
/// [`ServeOptions::http_listener`] that cannot be taken over, or whatever
/// error the runners returned.
pub async fn serve(
    mut config: ServiceConfig,
    builder: ServiceBuilder,
    options: ServeOptions,
) -> SaciResult<ServeExit> {
    let ServeOptions {
        config_path,
        announce,
        shutdown,
        http_listener,
    } = options;

    // Logging must be initialised before any tracing call. The inspector is
    // built here too, because its capture layer joins the same subscriber.
    let (telemetry, inspector) =
        crate::service::init_logging(&config.observability, config.node.id)?;
    tracing::info!(node_id = config.node.id, "saci-service starting");
    // With a `store` block configured, persist the raw config file (pre
    // env-substitution, so `${VAR}` secrets stay as references) before the
    // pipeline builds; an unreachable store fails startup here rather than
    // mid-run. `validate` and `cluster init` do not write.
    let state_client: Option<Arc<RedbStateClient>> = match &config.store {
        Some(crate::service::config::StoreConfig::Redb { path, .. }) => {
            let client = Arc::new(RedbStateClient::open(path)?);
            if let Some(config_path) = &config_path {
                let raw = std::fs::read(config_path).map_err(|e| {
                    SaciError::configuration(format!(
                        "reading config file {}: {e}",
                        config_path.display()
                    ))
                })?;
                let name = config_path
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_else(|| "saci.kdl".to_string());
                client.put_config(&name, &raw).await?;
                tracing::info!(config = %name, store = %path.display(), "pipeline config persisted");
            }
            Some(client)
        }
        None => None,
    };

    let prometheus_registry = Arc::new(prometheus::Registry::new());
    let otel_exporter = exporter()
        // Instrument names already carry the `_total` convention, so the
        // exporter must not append a second one.
        .without_counter_suffixes()
        .with_registry((*prometheus_registry).clone())
        .build()
        .map_err(|e| SaciError::generic(format!("failed to build OTel exporter: {e}")))?;
    // Both readers live on one provider: `with_reader` is additive and each
    // reader gets its own aggregation pipeline, so the inspector's cumulative
    // temporality cannot disturb the Prometheus reader's.
    let mut provider_builder = SdkMeterProvider::builder().with_reader(otel_exporter);
    if let Some(inspector) = &inspector {
        provider_builder = provider_builder.with_reader(
            PeriodicReader::builder(inspector.metric_exporter())
                .with_interval(config.observability.inspector.sample_interval())
                .build(),
        );
    }
    // `metrics::init()` forces the instrument LazyLock, so it must follow the
    // provider install: instruments bind to whichever provider is current when
    // they are first built.
    opentelemetry::global::set_meter_provider(provider_builder.build());
    crate::metrics::init();

    // Alert dispatcher shared across self-healing connectors, DLQs, and workflow
    // supervisors. Updated dynamically when config reloads.
    let alerts =
        AlertDispatcher::new_live(config.alerts.clone(), config.node.label(), config.node.id);
    let lineage = Arc::new(crate::service::lineage::LineageDispatcher::new(
        &config, None,
    ));
    let builder = builder.alerts(alerts.clone()).lineage(lineage.clone());

    // One shared half per declared queue, built before the workflows so the
    // runner and the control plane are two views of the same state.
    let dlq_registry = Arc::new(DlqRegistry::from_config(&config));
    let builder = builder.dlq_registry(dlq_registry.clone());
    // The builder publishes the topology into the inspector once it knows the
    // runtime and the source/sink sets.
    let builder = match inspector.clone() {
        Some(inspector) => builder.inspector(inspector),
        None => builder,
    };
    // Building every workflow up front keeps a bad config a startup failure,
    // before the port is bound. The factory outlives the build so the
    // lifecycle plane's `start` and `restart` can build one workflow again;
    // `build_one` validates each workflow's graph (rule: matching components
    // and field-for-field identical Arrow schemas end to end), so a
    // config/runtime mismatch fails here rather than on the first iteration.
    let mut factory = builder.into_factory(&config);
    let mut built = Vec::with_capacity(config.workflows.len());
    for workflow in &config.workflows {
        built.push(factory.build(workflow)?);
    }
    factory.publish_topology(&config, &built);
    factory.publish_lineage(&config, &built);

    let coord = ShutdownCoordinator::new(SHUTDOWN_BUDGET);
    let coord_root = coord.root();

    let liveness = Arc::new(AtomicU64::new(0));
    let ready = Arc::new(AtomicBool::new(false));
    let mode_label = match &config.mode {
        ServiceMode::Standalone { .. } => ServiceModeLabel::Standalone,
        ServiceMode::Cluster { .. } => ServiceModeLabel::Cluster,
    };
    let standalone_stats: Option<Vec<(String, Arc<RwLock<WorkflowStats>>)>> = match &config.mode {
        ServiceMode::Standalone { .. } => Some(
            built
                .iter()
                .map(|b| {
                    (
                        b.workflow_id.clone(),
                        Arc::new(RwLock::new(WorkflowStats::default())),
                    )
                })
                .collect(),
        ),
        ServiceMode::Cluster { .. } => None,
    };

    let (reload_tx, mut reload_rx) = tokio::sync::mpsc::unbounded_channel::<ReloadEnvelope>();
    let reload_tx_keepalive = reload_tx.clone();

    let initial_raw_kdl = config_path
        .as_ref()
        .and_then(|p| std::fs::read_to_string(p).ok());

    // Workflow lifecycle start/stop routes are standalone-only: in cluster mode
    // every node runs the cluster DAG/runner under Raft coordination. With no
    // registry the workflow lifecycle routes are never mounted.
    let control_enabled =
        matches!(config.mode, ServiceMode::Standalone { .. }) && config.http.control;
    let mut lifecycle_builder = LifecycleRegistryBuilder::new()
        .state_client(state_client.clone())
        .reload_channel(reload_tx)
        .reload_body(config.http.reload_body)
        .raw_kdl(initial_raw_kdl);
    let supervisor_channels: Vec<Option<SupervisorChannels>> = config
        .workflows
        .iter()
        .enumerate()
        .map(|(i, workflow)| {
            control_enabled.then(|| {
                lifecycle_builder.register_with_spec(
                    &workflow.id,
                    workflow.name.as_deref(),
                    rebuild_blocker(workflow),
                    Some(workflow.clone()),
                    standalone_stats
                        .as_ref()
                        .and_then(|s| s.get(i).map(|(_, lock)| Arc::clone(lock))),
                )
            })
        })
        .collect();
    let lifecycle = control_enabled.then(|| Arc::new(lifecycle_builder.build()));

    let cluster_controller_slot = crate::service::ClusterSlot::default();

    let state = ServiceState {
        node_id: config.node.id,
        node_name: config.node.name.clone(),
        mode: mode_label,
        started_at: Instant::now(),
        prometheus_registry,
        liveness: liveness.clone(),
        ready: ready.clone(),
        standalone_stats: standalone_stats.clone(),
        inspector,
        lifecycle: lifecycle.clone(),
        dlq: if matches!(config.mode, ServiceMode::Standalone { .. }) {
            Some(dlq_registry.clone())
        } else {
            (!dlq_registry.is_empty()).then_some(dlq_registry.clone())
        },
        lineage: config.lineage.enabled.then(|| lineage.clone()),
        cluster: cluster_controller_slot.clone(),
        cluster_control: config.http.control,
    };

    let watchdog_handle = spawn_watchdog(state.clone(), coord.child());

    // The control plane's own socket, when it is bound before the runners
    // start, and the address to announce. Binding once and serving that
    // socket leaves no gap in which another process can take a port 0 bind's
    // port.
    let (http_listener, resolved_addr) =
        resolve_http_listener(http_listener, &config.http.bind).await?;
    if http_listener.is_some() {
        // Whatever reads `http.bind` later sees the address actually served.
        config.http.bind = resolved_addr.to_string();
    }
    if announce {
        println!("saci-service listening on {resolved_addr}");
        if state.inspector.as_ref().is_some_and(|i| i.ui_enabled()) {
            println!("dashboard at http://{resolved_addr}/ui");
        } else {
            println!("endpoints at http://{resolved_addr}/");
        }
    }

    let http_config = config.http.clone();
    let http_state = state.clone();
    let http_cancel = coord.child();
    let http_handle = tokio::spawn(async move {
        let served = match http_listener {
            Some(listener) if http_config.enabled => {
                serve_http_on(listener, http_state, http_cancel).await
            }
            _ => serve_http(&http_config, http_state, http_cancel).await,
        };
        if let Err(e) = served {
            tracing::error!(error = %e, "http server failed");
        }
    });

    // Ready flips once the runner is spawned, not after the first pipeline
    // iteration completes.
    ready.store(true, Ordering::Relaxed);

    // The runner runs inline rather than under tokio::spawn: BuiltWorkflow holds
    // a Box<dyn Sink> that is Send but not Sync, and running inline avoids the
    // Future: Send bound.
    //
    // One cancel-child token per built workflow, taken before `coord` itself
    // is consumed by `wait_for_signal()` below. Standalone runs each workflow
    // independently; cluster shares the first cancel child token across the
    // cluster runner.
    let items: Vec<_> = built
        .into_iter()
        .zip(supervisor_channels)
        .map(|(b, channels)| {
            let cancel_child = coord.child();
            (b, cancel_child, channels)
        })
        .collect();
    // Every supervisor shares one factory: they are polled on this single task,
    // so a `RefCell` is enough and the `borrow_mut` never spans an await.
    let factory = RefCell::new(factory);
    let initial_config = config.clone();
    let runner_stats = standalone_stats.clone();
    let runner_config_path = config_path.clone();
    let alerts_for_exit = alerts.clone();

    let runner_fut = async move {
        let _reload_tx_keepalive = reload_tx_keepalive;
        match initial_config.mode {
            ServiceMode::Standalone { .. } => {
                run_standalone_with_reload(
                    initial_config,
                    items,
                    runner_stats,
                    state_client,
                    &factory,
                    lifecycle,
                    alerts,
                    lineage,
                    coord_root,
                    runner_config_path,
                    &mut reload_rx,
                )
                .await
            }
            #[cfg(feature = "service-cluster")]
            ServiceMode::Cluster { .. } => {
                drop(lineage);
                let cluster_cancel = items
                    .first()
                    .map(|(_, cancel_child, _)| cancel_child.clone())
                    .unwrap_or_else(|| coord_root.child_token());
                let workflows: Vec<_> = items.into_iter().map(|(b, _, _)| b).collect();
                crate::service::run_cluster_workflows(
                    workflows,
                    &initial_config,
                    cluster_cancel,
                    Some(cluster_controller_slot),
                )
                .await
                .map(|_| ())
            }
            // `service`-only build: the config parses, so the refusal names
            // the feature instead of reporting `mode` as an unknown value.
            // `validate_build_capabilities` already refuses this config
            // before `serve` is called from the CLI, so reaching here would
            // mean the config's mode changed underneath us; the arm exists to
            // keep the match exhaustive and answers identically either way.
            #[cfg(not(feature = "service-cluster"))]
            ServiceMode::Cluster { .. } => {
                // Drop the runner-only inputs explicitly so the async move
                // closure still captures them.
                drop(items);
                drop(runner_stats);
                drop(factory);
                drop(lifecycle);
                drop(alerts);
                drop(lineage);
                drop(coord_root);
                drop(runner_config_path);
                let _ = &mut reload_rx;
                Err(crate::service::factories::missing_cluster_host_error())
            }
        }
    };

    // `wait_for_signal` consumes `coord` and cancels the root token itself;
    // clone the token first so the other paths can do the same.
    let shutdown_token = coord.root();
    let requested = shutdown.unwrap_or_default();

    // Which of the two happened first. The runner future is pinned rather than
    // moved into the `select!` so the signal path can go on awaiting it: it is
    // what runs each runner's own cancellation drain, flushing staged batches,
    // calling `finish()` on every sink, and reporting where flow control
    // ended. Dropping it here, as a bare `select!` arm would, abandons all
    // three.
    enum FirstEvent {
        Signal,
        RunnerExit(Result<(), SaciError>),
    }

    let mut runner_fut = std::pin::pin!(runner_fut);

    let first = tokio::select! {
        _ = coord.wait_for_signal() => FirstEvent::Signal,
        _ = requested.cancelled() => FirstEvent::Signal,
        result = &mut runner_fut => FirstEvent::RunnerExit(result),
    };

    // Shutdown starts here, whichever event fired. One deadline covers both
    // drain stages, the runners and then the tasks, so a stop costs at most
    // `SHUTDOWN_BUDGET` however the two split it.
    let deadline = tokio::time::Instant::now() + SHUTDOWN_BUDGET;

    let runner_result = match first {
        FirstEvent::RunnerExit(result) => {
            tracing::info!("runner exited before shutdown signal; initiating shutdown");
            result
        }
        FirstEvent::Signal => {
            tracing::info!("shutdown signal received");
            // An OS signal already cancelled the root token inside
            // `wait_for_signal`; a request through `ServeOptions::shutdown`
            // has not. Every runner polls a child of the root, so this await
            // is the drain and not a wait for new work.
            shutdown_token.cancel();
            match tokio::time::timeout_at(deadline, &mut runner_fut).await {
                Ok(result) => result,
                Err(_) => {
                    // Same contract as the task drain below: a stop that ran
                    // out of budget was not a drain, so it must not print the
                    // line that says it was.
                    tracing::error!(
                        budget_secs = SHUTDOWN_BUDGET.as_secs(),
                        "shutdown budget exceeded draining runners; forcing exit"
                    );
                    return Ok(ServeExit::ShutdownBudgetExceeded);
                }
            }
        }
    };

    // Idempotent: cancels the HTTP and watchdog child tokens on both paths.
    shutdown_token.cancel();

    if let Err(e) = &runner_result {
        tracing::error!(error = %e, "runner exited with error");
    }

    // Alerts queued as the runners exited (a `workflow_failed` above all) get a bounded chance to
    // leave before the process does.
    let now = tokio::time::Instant::now();
    if !alerts_for_exit
        .flush(
            deadline
                .saturating_duration_since(now)
                .min(ALERT_FLUSH_BUDGET),
        )
        .await
    {
        tracing::warn!("alerts still undelivered at exit; dropping them");
    }

    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    let drain_coord = ShutdownCoordinator::new(remaining);
    let clean = drain_coord.drain(vec![http_handle, watchdog_handle]).await;
    if !clean {
        tracing::error!("shutdown budget exceeded; forcing exit");
        return Ok(ServeExit::ShutdownBudgetExceeded);
    }
    // Flush spans while no task is still emitting, then print the last line.
    telemetry.shutdown().await;
    if announce {
        // `println!`, not `tracing::info!`: this line is the documented proof
        // that a stop was a drain, and the default `log_level="error"` would
        // swallow an event. It pairs with the startup banner, which is a
        // `println!` for the same reason.
        println!("saci-service stopped cleanly");
    }

    // Cancellation from a clean shutdown signal is not an error.
    runner_result.map(|()| ServeExit::Clean)
}

/// The listener `serve` binds before the runners start, with the address it
/// announces.
///
/// `preset` is [`ServeOptions::http_listener`], taken over as it is. With none,
/// a `bind` of port 0 is bound here and the socket is returned for the server
/// to use. Any other address is left to [`serve_http`], so a bind failure there
/// is logged by the HTTP task and does not stop the service.
async fn resolve_http_listener(
    preset: Option<Arc<std::net::TcpListener>>,
    bind: &str,
) -> SaciResult<(Option<tokio::net::TcpListener>, std::net::SocketAddr)> {
    let listener = match preset {
        Some(listener) => adopt_listener(listener).map_err(|e| {
            SaciError::generic(format!("failed to take over the HTTP listener: {e}"))
        })?,
        None => {
            let addr: std::net::SocketAddr = bind.parse().map_err(|e| {
                SaciError::configuration(format!("invalid HTTP bind address '{bind}': {e}"))
            })?;
            if addr.port() != 0 {
                return Ok((None, addr));
            }
            tokio::net::TcpListener::bind(addr).await.map_err(|e| {
                SaciError::generic(format!("failed to bind HTTP address {addr}: {e}"))
            })?
        }
    };
    let addr = listener.local_addr().map_err(|e| {
        SaciError::generic(format!("failed to read the HTTP listener's address: {e}"))
    })?;
    Ok((Some(listener), addr))
}

/// Turns a caller's listener into a tokio one. The socket is duplicated when
/// the caller still holds a reference to it, and either way its blocking mode
/// changes for every holder.
fn adopt_listener(
    listener: Arc<std::net::TcpListener>,
) -> std::io::Result<tokio::net::TcpListener> {
    let listener = Arc::try_unwrap(listener).or_else(|shared| shared.try_clone())?;
    listener.set_nonblocking(true)?;
    tokio::net::TcpListener::from_std(listener)
}

struct ActiveWorkflow {
    spec: WorkflowSpec,
    artifact_mtimes: Vec<(String, Option<u64>, Option<SystemTime>)>,
    cancel: CancellationToken,
    /// The stats the runner publishes into, reused when the workflow is respawned so `/status`
    /// keeps its counters.
    live_stats: Option<Arc<RwLock<WorkflowStats>>>,
}

fn artifact_stat(
    path: &str,
    base_dir: Option<&std::path::Path>,
) -> (Option<u64>, Option<SystemTime>) {
    let p = std::path::Path::new(path);
    let meta = std::fs::metadata(p).or_else(|e| {
        if p.is_relative()
            && let Some(dir) = base_dir
        {
            std::fs::metadata(dir.join(p))
        } else {
            Err(e)
        }
    });
    match meta {
        Ok(m) => (Some(m.len()), m.modified().ok()),
        Err(_) => (None, None),
    }
}

fn workflow_artifact_mtimes(
    spec: &WorkflowSpec,
    base_dir: Option<&std::path::Path>,
) -> Vec<(String, Option<u64>, Option<SystemTime>)> {
    let mut out = Vec::new();
    for w in &spec.wasm {
        if let Some(path) = &w.path {
            let (len, mtime) = artifact_stat(path, base_dir);
            out.push((format!("wasm:{}:{path}", w.id), len, mtime));
        }
    }
    for p in &spec.plugin {
        if let Some(path) = &p.path {
            let (len, mtime) = artifact_stat(path, base_dir);
            out.push((format!("plugin:{}:{path}", p.id), len, mtime));
        }
    }
    out
}

fn global_build_settings_differ(old: &ServiceConfig, new: &ServiceConfig) -> bool {
    let old_run = match &old.mode {
        ServiceMode::Standalone { config } => &config.run,
        ServiceMode::Cluster { .. } => return true,
    };
    let new_run = match &new.mode {
        ServiceMode::Standalone { config } => &config.run,
        ServiceMode::Cluster { .. } => return true,
    };
    old_run != new_run
        || old.flow_control != new.flow_control
        || old.heal != new.heal
        || old.encryption != new.encryption
        || serde_json::to_value(&old.store).ok() != serde_json::to_value(&new.store).ok()
}

fn specs_equal(a: &WorkflowSpec, b: &WorkflowSpec) -> bool {
    serde_json::to_value(a).ok() == serde_json::to_value(b).ok()
}

fn spawn_workflow<'a>(
    built: BuiltWorkflow,
    spec: WorkflowSpec,
    cancel: CancellationToken,
    stats: Option<Arc<RwLock<WorkflowStats>>>,
    state: Option<Arc<RedbStateClient>>,
    factory: &'a RefCell<WorkflowFactory>,
    channels: Option<SupervisorChannels>,
) -> LocalBoxFuture<'a, (String, Result<(), SaciError>)> {
    let id = spec.id.clone();
    Box::pin(async move {
        let res = run_supervised(built, &spec, cancel, stats, state, factory, channels)
            .await
            .map(|_| ());
        (id, res)
    })
}

async fn next_sighup(
    #[cfg(unix)] sig: &mut tokio::signal::unix::Signal,
    #[cfg(not(unix))] _: &mut (),
) {
    #[cfg(unix)]
    {
        sig.recv().await;
    }
    #[cfg(not(unix))]
    {
        std::future::pending::<()>().await;
    }
}

/// Workflows that exited while a drain or a reply wait was running, for the caller to judge.
type Finished = Vec<(String, Result<(), SaciError>)>;

/// Wait for every workflow in `pending_ids` to exit. An exit of any other workflow is pushed to
/// `finished`; a target's own error is logged, since the target was stopped on purpose.
async fn drain_workflow_ids<'a>(
    active_futs: &mut FuturesUnordered<LocalBoxFuture<'a, (String, Result<(), SaciError>)>>,
    active: &mut HashMap<String, ActiveWorkflow>,
    mut pending_ids: HashSet<String>,
    finished: &mut Finished,
) -> Result<(), SaciError> {
    let deadline = tokio::time::Instant::now() + SHUTDOWN_BUDGET;
    while !pending_ids.is_empty() {
        let next_item = tokio::time::timeout_at(deadline, active_futs.next())
            .await
            .map_err(|_| {
                SaciError::generic(format!(
                    "timed out waiting for workflows {pending_ids:?} to stop during reload"
                ))
            })?;
        match next_item {
            Some((id, res)) => {
                active.remove(&id);
                if pending_ids.remove(&id) {
                    if let Err(_e) = res {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(workflow = %id, error = %_e, "workflow failed while stopping for a reload");
                    }
                } else {
                    finished.push((id, res));
                }
            }
            None => break,
        }
    }
    Ok(())
}

/// Wait for one supervisor's answer to a reload. Other workflows that exit meanwhile go to
/// `finished`.
async fn wait_reload_replies<'a>(
    active_futs: &mut FuturesUnordered<LocalBoxFuture<'a, (String, Result<(), SaciError>)>>,
    active: &mut HashMap<String, ActiveWorkflow>,
    pending: Vec<(
        String,
        tokio::sync::oneshot::Receiver<Result<crate::inspector_wire::WorkflowStatus, String>>,
    )>,
    finished: &mut Finished,
) -> Result<(), String> {
    let deadline = tokio::time::Instant::now() + SHUTDOWN_BUDGET;
    for (id, mut rx) in pending {
        loop {
            tokio::select! {
                reply = &mut rx => {
                    match reply {
                        Ok(Ok(_status)) => break,
                        Ok(Err(err)) => return Err(format!("workflow '{id}' reload failed: {err}")),
                        Err(_) => return Err(format!("workflow '{id}' supervisor channel closed during reload")),
                    }
                }
                done = active_futs.next(), if !active_futs.is_empty() => {
                    if let Some((fin_id, res)) = done {
                        active.remove(&fin_id);
                        if fin_id == id {
                            if let Err(e) = res {
                                return Err(format!("workflow '{id}' exited during reload: {e}"));
                            }
                            return Err(format!("workflow '{id}' exited before confirming reload"));
                        }
                        finished.push((fin_id, res));
                    }
                }
                _ = tokio::time::sleep_until(deadline) => {
                    return Err(format!("timed out waiting for workflow '{id}' to reload"));
                }
            }
        }
    }
    Ok(())
}

/// Cancel workflow `id`'s runner and wait for it to exit. A workflow that is not running is
/// already stopped.
async fn stop_active<'a>(
    id: &str,
    active: &mut HashMap<String, ActiveWorkflow>,
    active_futs: &mut FuturesUnordered<LocalBoxFuture<'a, (String, Result<(), SaciError>)>>,
    finished: &mut Finished,
) -> Result<(), SaciError> {
    let Some(entry) = active.get(id) else {
        return Ok(());
    };
    entry.cancel.cancel();
    drain_workflow_ids(
        active_futs,
        active,
        HashSet::from([id.to_string()]),
        finished,
    )
    .await
}

/// Start `built` as workflow `spec`'s runner and record it as active.
#[allow(clippy::too_many_arguments)]
fn spawn_active<'a>(
    spec: WorkflowSpec,
    built: BuiltWorkflow,
    live_stats: Option<Arc<RwLock<WorkflowStats>>>,
    channels: Option<SupervisorChannels>,
    config_dir: Option<&std::path::Path>,
    coord_root: &CancellationToken,
    active: &mut HashMap<String, ActiveWorkflow>,
    active_futs: &mut FuturesUnordered<LocalBoxFuture<'a, (String, Result<(), SaciError>)>>,
    state_client: &Option<Arc<RedbStateClient>>,
    factory: &'a RefCell<WorkflowFactory>,
) {
    let cancel_child = coord_root.child_token();
    active.insert(
        spec.id.clone(),
        ActiveWorkflow {
            spec: spec.clone(),
            artifact_mtimes: workflow_artifact_mtimes(&spec, config_dir),
            cancel: cancel_child.clone(),
            live_stats: live_stats.clone(),
        },
    );
    active_futs.push(spawn_workflow(
        built,
        spec,
        cancel_child,
        live_stats,
        state_client.clone(),
        factory,
        channels,
    ));
}

/// Send `plan` to workflow `id`'s supervisor and wait for its answer.
async fn swap_supervised<'a>(
    lc: &LifecycleRegistry,
    id: &str,
    plan: ReloadPlan,
    active_futs: &mut FuturesUnordered<LocalBoxFuture<'a, (String, Result<(), SaciError>)>>,
    active: &mut HashMap<String, ActiveWorkflow>,
    finished: &mut Finished,
) -> Result<(), String> {
    let rx = lc
        .send_reload_workflow(id, plan)
        .map_err(|e| format!("sending reload to '{id}': {e}"))?;
    wait_reload_replies(active_futs, active, vec![(id.to_string(), rx)], finished).await
}

/// With the control plane off there is no supervisor to ask: stop workflow `id`'s runner,
/// build `spec`, and start it; if it does not build, restore the factory settings and start
/// `previous` instead.
#[allow(clippy::too_many_arguments)]
async fn swap_unsupervised<'a>(
    spec: &WorkflowSpec,
    previous: &WorkflowSpec,
    snap: &FactorySettings,
    factory: &'a RefCell<WorkflowFactory>,
    active: &mut HashMap<String, ActiveWorkflow>,
    active_futs: &mut FuturesUnordered<LocalBoxFuture<'a, (String, Result<(), SaciError>)>>,
    finished: &mut Finished,
    state_client: &Option<Arc<RedbStateClient>>,
    coord_root: &CancellationToken,
    config_dir: Option<&std::path::Path>,
    topology: &mut Option<WorkflowTopology>,
) -> Result<(), String> {
    let id = spec.id.as_str();
    let live_stats = active.get(id).and_then(|e| e.live_stats.clone());
    stop_active(id, active, active_futs, finished)
        .await
        .map_err(|e| e.to_string())?;
    let built = factory.borrow_mut().build(spec);
    match built {
        Ok(built) => {
            factory.borrow().refresh_workflow_lineage(spec, &built);
            *topology = Some(factory.borrow().topology_of(spec, &built));
            spawn_active(
                spec.clone(),
                built,
                live_stats,
                None,
                config_dir,
                coord_root,
                active,
                active_futs,
                state_client,
                factory,
            );
            Ok(())
        }
        Err(e) => {
            factory.borrow_mut().restore_settings(snap.clone());
            let message = format!("building updated workflow '{id}': {e}");
            let rebuilt = factory.borrow_mut().build(previous);
            match rebuilt {
                Ok(built) => {
                    factory.borrow().refresh_workflow_lineage(previous, &built);
                    spawn_active(
                        previous.clone(),
                        built,
                        live_stats,
                        None,
                        config_dir,
                        coord_root,
                        active,
                        active_futs,
                        state_client,
                        factory,
                    );
                    Err(format!(
                        "{message}; '{id}' was restarted from its previous definition"
                    ))
                }
                Err(previous_error) => Err(format!(
                    "{message}; restarting its previous definition also failed: {previous_error}"
                )),
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn apply_reload<'a>(
    kdl: Option<String>,
    config_path: Option<&std::path::Path>,
    current_config: &mut ServiceConfig,
    active: &mut HashMap<String, ActiveWorkflow>,
    active_futs: &mut FuturesUnordered<LocalBoxFuture<'a, (String, Result<(), SaciError>)>>,
    state_client: &Option<Arc<RedbStateClient>>,
    factory: &'a RefCell<WorkflowFactory>,
    lifecycle: &Option<Arc<LifecycleRegistry>>,
    alerts: &AlertDispatcher,
    lineage: &Arc<crate::service::lineage::LineageDispatcher>,
    coord_root: &CancellationToken,
    finished: &mut Finished,
) -> Result<ReloadReport, ReloadError> {
    let raw_kdl = match kdl {
        Some(text) => text,
        None => {
            let path = config_path.ok_or_else(|| {
                "cannot reload from disk: service started without a config file path".to_string()
            })?;
            std::fs::read_to_string(path)
                .map_err(|e| format!("reading config file {}: {e}", path.display()))?
        }
    };

    let mut new_config = ServiceConfig::from_kdl(&raw_kdl).map_err(|e| e.to_string())?;
    if !matches!(new_config.mode, ServiceMode::Standalone { .. }) {
        return Err("cannot live-reload a standalone service into cluster mode"
            .to_string()
            .into());
    }
    crate::service::validate_build_capabilities(&new_config).map_err(|e| e.to_string())?;
    // The state client was opened on the old file and is shared by every workflow.
    if new_config.store != current_config.store {
        return Err(ReloadError::Rejected(
            "the store block changed; restart the service to apply it".to_string(),
        ));
    }
    new_config.node.id = current_config.node.id;
    new_config.http.bind = current_config.http.bind.clone();

    let config_dir = config_path.and_then(|p| p.parent());
    let prev_by_id: HashMap<&str, &WorkflowSpec> = current_config
        .workflows
        .iter()
        .map(|w| (w.id.as_str(), w))
        .collect();
    let new_ids: HashSet<&str> = new_config.workflows.iter().map(|w| w.id.as_str()).collect();
    let global_changed = global_build_settings_differ(current_config, &new_config);

    let mut added_specs = Vec::new();
    let mut updated_specs = Vec::new();
    let mut unchanged_ids = Vec::new();

    for new_spec in &new_config.workflows {
        if !prev_by_id.contains_key(new_spec.id.as_str()) {
            added_specs.push(new_spec.clone());
            continue;
        }
        let mtimes = workflow_artifact_mtimes(new_spec, config_dir);
        let is_unchanged = if let Some(entry) = active.get(&new_spec.id) {
            !global_changed && specs_equal(&entry.spec, new_spec) && entry.artifact_mtimes == mtimes
        } else if let Some(prev_spec) = prev_by_id.get(new_spec.id.as_str()) {
            !global_changed && specs_equal(prev_spec, new_spec)
        } else {
            false
        };
        if is_unchanged {
            unchanged_ids.push(new_spec.id.clone());
        } else {
            updated_specs.push(new_spec.clone());
        }
    }

    let removed_ids: Vec<String> = current_config
        .workflows
        .iter()
        .filter(|w| !new_ids.contains(w.id.as_str()))
        .map(|w| w.id.clone())
        .collect();

    // Stage 1: factory settings and the dead letter queue registry follow the new config, so
    // newly declared queues attach to the shared HTTP registry. A failed reload puts both back.
    let snap = factory.borrow().snapshot_settings(current_config);
    factory.borrow_mut().update_config(&new_config);
    let rollback = || factory.borrow_mut().restore_settings(snap.clone());

    // Stage 2: build everything before anything stops. A changed workflow whose new definition
    // needs a resource its running instance still holds cannot be built beside it; it is
    // stopped first (stage 3).
    let mut built_added: Vec<(WorkflowSpec, BuiltWorkflow, WorkflowTopology)> =
        Vec::with_capacity(added_specs.len());
    for spec in &added_specs {
        let build_res = factory.borrow_mut().build(spec);
        match build_res {
            Ok(built) => {
                let topo =
                    workflow_topology(&new_config, factory.borrow().registry(), spec, &built.nodes);
                built_added.push((spec.clone(), built, topo));
            }
            Err(e) => {
                rollback();
                return Err(ReloadError::Rejected(format!(
                    "building added workflow '{}': {e}",
                    spec.id
                )));
            }
        }
    }
    let mut prebuilt: Vec<(WorkflowSpec, BuiltWorkflow, WorkflowTopology)> = Vec::new();
    let mut stop_first: Vec<WorkflowSpec> = Vec::new();
    for spec in &updated_specs {
        let holds_instance = match lifecycle {
            Some(lc) => {
                lc.is_supervised(&spec.id)
                    && matches!(
                        lc.state_of(&spec.id),
                        Some(
                            WorkflowRunState::Starting
                                | WorkflowRunState::Running
                                | WorkflowRunState::Pausing
                                | WorkflowRunState::Paused
                                | WorkflowRunState::Stopping
                        )
                    )
            }
            None => active.contains_key(&spec.id),
        };
        if holds_instance
            && let Some(previous) = prev_by_id.get(spec.id.as_str())
            && !reload_blockers(previous, spec).is_empty()
        {
            stop_first.push(spec.clone());
            continue;
        }
        let build_res = factory.borrow_mut().build(spec);
        match build_res {
            Ok(built) => {
                let topo =
                    workflow_topology(&new_config, factory.borrow().registry(), spec, &built.nodes);
                prebuilt.push((spec.clone(), built, topo));
            }
            Err(e) => {
                rollback();
                return Err(ReloadError::Rejected(format!(
                    "building updated workflow '{}': {e}",
                    spec.id
                )));
            }
        }
    }

    // Stage 3: the workflows that had to stop first, one at a time. A failure restores the
    // factory and swaps the earlier ones back, newest first; the reload is then refused.
    let mut swapped: Vec<(WorkflowSpec, WorkflowSpec)> = Vec::new();
    let mut built_topos: HashMap<String, WorkflowTopology> = HashMap::new();
    for spec in &stop_first {
        let topology_slot = TopologySlot::default();
        let mut unsupervised_topology = None;
        let Some(&previous) = prev_by_id.get(spec.id.as_str()) else {
            continue;
        };
        let outcome = match lifecycle {
            Some(lc) => {
                let plan = ReloadPlan {
                    spec: spec.clone(),
                    swap: Swap::StopFirst {
                        previous: Box::new(previous.clone()),
                        settings: Box::new(snap.clone()),
                        topology: Arc::clone(&topology_slot),
                    },
                };
                swap_supervised(lc, &spec.id, plan, active_futs, active, finished).await
            }
            None => {
                swap_unsupervised(
                    spec,
                    previous,
                    &snap,
                    factory,
                    active,
                    active_futs,
                    finished,
                    state_client,
                    coord_root,
                    config_dir,
                    &mut unsupervised_topology,
                )
                .await
            }
        };
        match outcome {
            Ok(()) => {
                let topology = unsupervised_topology.or_else(|| {
                    topology_slot
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .take()
                });
                if let Some(topology) = topology {
                    built_topos.insert(spec.id.clone(), topology);
                }
                if let Some(lc) = lifecycle {
                    lc.set_spec(&spec.id, spec.clone());
                }
                swapped.push((previous.clone(), spec.clone()));
            }
            Err(e) => {
                rollback();
                for (old, new) in swapped.iter().rev() {
                    let back = match lifecycle {
                        Some(lc) => {
                            let plan = ReloadPlan {
                                spec: old.clone(),
                                swap: Swap::StopFirst {
                                    previous: Box::new(new.clone()),
                                    settings: Box::new(snap.clone()),
                                    topology: TopologySlot::default(),
                                },
                            };
                            swap_supervised(lc, &old.id, plan, active_futs, active, finished).await
                        }
                        None => {
                            swap_unsupervised(
                                old,
                                new,
                                &snap,
                                factory,
                                active,
                                active_futs,
                                finished,
                                state_client,
                                coord_root,
                                config_dir,
                                &mut None,
                            )
                            .await
                        }
                    };
                    match back {
                        Ok(()) => {
                            if let Some(lc) = lifecycle {
                                lc.set_spec(&old.id, old.clone());
                            }
                        }
                        Err(_back_error) => {
                            #[cfg(feature = "tracing")]
                            tracing::error!(workflow = %old.id, error = %_back_error, "reload rollback: restoring the previous definition failed");
                        }
                    }
                }
                return Err(ReloadError::Rejected(e));
            }
        }
    }

    // From here the reload is committed: every remaining step records its error and goes on.
    let mut reload_errors: Vec<String> = Vec::new();

    // Stage 4: drain removed workflows, so their channel slots and ports are free for the rest.
    let mut to_drain = HashSet::new();
    for id in &removed_ids {
        if let Some(lc) = lifecycle {
            lc.remove_workflow(id);
        }
        if let Some(entry) = active.get(id) {
            entry.cancel.cancel();
            to_drain.insert(id.clone());
        }
    }
    if !to_drain.is_empty()
        && let Err(e) = drain_workflow_ids(active_futs, active, to_drain, finished).await
    {
        reload_errors.push(e.to_string());
    }

    // Stage 5: swap the pre-built instances in. A supervised workflow swaps without a build
    // after its old runner stops; one with no live supervisor starts fresh.
    let mut waiters = Vec::new();
    let mut confirm: Vec<WorkflowSpec> = Vec::new();
    for (spec, built, topo) in prebuilt {
        built_topos.insert(spec.id.clone(), topo);
        lineage.update_workflow_nodes(&new_config, &spec, &built.nodes);
        let supervised = lifecycle
            .as_ref()
            .is_some_and(|lc| lc.is_supervised(&spec.id))
            && active.contains_key(&spec.id);
        if supervised && let Some(lc) = lifecycle {
            let plan = ReloadPlan {
                spec: spec.clone(),
                swap: Swap::Prebuilt(Box::new(built)),
            };
            match lc.send_reload_workflow(&spec.id, plan) {
                Ok(rx) => {
                    waiters.push((spec.id.clone(), rx));
                    confirm.push(spec);
                }
                Err(e) => reload_errors.push(format!("sending reload to '{}': {e}", spec.id)),
            }
            continue;
        }
        let live_stats = match lifecycle {
            Some(lc) => {
                lc.remove_workflow(&spec.id);
                Some(
                    active
                        .get(&spec.id)
                        .and_then(|e| e.live_stats.clone())
                        .unwrap_or_default(),
                )
            }
            None => active.get(&spec.id).and_then(|e| e.live_stats.clone()),
        };
        if lifecycle.is_none()
            && let Err(e) = stop_active(&spec.id, active, active_futs, finished).await
        {
            reload_errors.push(e.to_string());
            continue;
        }
        let channels = lifecycle
            .as_ref()
            .map(|lc| lc.register_dynamic(&spec, live_stats.clone()));
        spawn_active(
            spec,
            built,
            live_stats,
            channels,
            config_dir,
            coord_root,
            active,
            active_futs,
            state_client,
            factory,
        );
    }
    let mut confirmed: HashSet<String> = HashSet::new();
    for (id, rx) in waiters {
        match wait_reload_replies(active_futs, active, vec![(id.clone(), rx)], finished).await {
            Ok(()) => {
                confirmed.insert(id);
            }
            Err(e) => reload_errors.push(e),
        }
    }
    for spec in confirm {
        if confirmed.contains(&spec.id) {
            if let Some(lc) = lifecycle {
                lc.set_spec(&spec.id, spec.clone());
            }
            if let Some(entry) = active.get_mut(&spec.id) {
                entry.artifact_mtimes = workflow_artifact_mtimes(&spec, config_dir);
                entry.spec = spec;
            }
        }
    }
    for (_, spec) in &swapped {
        if let Some(entry) = active.get_mut(&spec.id) {
            entry.artifact_mtimes = workflow_artifact_mtimes(spec, config_dir);
            entry.spec = spec.clone();
        }
    }

    // Stage 6: added workflows, then the parts that describe the new configuration.
    for (spec, built, topo) in built_added {
        built_topos.insert(spec.id.clone(), topo);
        lineage.update_workflow_nodes(&new_config, &spec, &built.nodes);
        let live_stats = lifecycle
            .as_ref()
            .map(|_| Arc::new(RwLock::new(WorkflowStats::default())));
        let channels = lifecycle
            .as_ref()
            .map(|lc| lc.register_dynamic(&spec, live_stats.clone()));
        spawn_active(
            spec,
            built,
            live_stats,
            channels,
            config_dir,
            coord_root,
            active,
            active_futs,
            state_client,
            factory,
        );
    }

    lineage.update_config(&new_config, None);
    alerts.update_config(&new_config.alerts);

    let topology_version = if let Some(inspector) = factory.borrow().inspector() {
        let existing = inspector.topology();
        let next = update_topology_from_config(
            &new_config,
            factory.borrow().registry(),
            &existing,
            &built_topos,
        );
        let version = next.version;
        inspector.set_topology(next);
        version
    } else {
        0
    };

    if let Some(lc) = lifecycle {
        lc.set_raw_kdl(raw_kdl.clone());
    }

    if let Some(client) = state_client {
        let name = config_path
            .and_then(|p| p.file_name())
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "saci.kdl".to_string());
        if let Err(e) = client.put_config(&name, raw_kdl.as_bytes()).await {
            tracing::warn!(error = %e, "failed to persist reloaded KDL config");
        }
    }

    *current_config = new_config;

    if !reload_errors.is_empty() {
        return Err(ReloadError::Applied(reload_errors.join("; ")));
    }

    Ok(ReloadReport {
        added: added_specs.into_iter().map(|s| s.id).collect(),
        updated: updated_specs.into_iter().map(|s| s.id).collect(),
        removed: removed_ids,
        unchanged: unchanged_ids,
        topology_version,
    })
}

/// A workflow failed: cancel the rest and let each finish its own shutdown drain, then return
/// the failure that started it. Secondary failures during the drain are logged.
async fn fail_fast<'a>(
    failure: SaciError,
    active: &mut HashMap<String, ActiveWorkflow>,
    active_futs: &mut FuturesUnordered<LocalBoxFuture<'a, (String, Result<(), SaciError>)>>,
) -> SaciError {
    for entry in active.values() {
        entry.cancel.cancel();
    }
    let ids: HashSet<String> = active.keys().cloned().collect();
    let mut finished = Vec::new();
    if let Err(_e) = drain_workflow_ids(active_futs, active, ids, &mut finished).await {
        #[cfg(feature = "tracing")]
        tracing::error!(error = %_e, "workflows did not drain after another workflow's failure");
    }
    for (_id, res) in finished {
        if let Err(_e) = res {
            #[cfg(feature = "tracing")]
            tracing::error!(workflow = %_id, error = %_e, "workflow failed while draining after another workflow's failure");
        }
    }
    failure
}

/// Judge the workflows that exited during a reload: the first failure takes the service down.
async fn settle_finished<'a>(
    finished: Finished,
    active: &mut HashMap<String, ActiveWorkflow>,
    active_futs: &mut FuturesUnordered<LocalBoxFuture<'a, (String, Result<(), SaciError>)>>,
) -> Result<(), SaciError> {
    for (id, res) in finished {
        active.remove(&id);
        if let Err(e) = res {
            return Err(fail_fast(e, active, active_futs).await);
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_standalone_with_reload<'a>(
    mut current_config: ServiceConfig,
    items: Vec<(BuiltWorkflow, CancellationToken, Option<SupervisorChannels>)>,
    runner_stats: Option<Vec<(String, Arc<RwLock<WorkflowStats>>)>>,
    state_client: Option<Arc<RedbStateClient>>,
    factory: &'a RefCell<WorkflowFactory>,
    lifecycle: Option<Arc<LifecycleRegistry>>,
    alerts: AlertDispatcher,
    lineage: Arc<crate::service::lineage::LineageDispatcher>,
    coord_root: CancellationToken,
    config_path: Option<PathBuf>,
    reload_rx: &mut tokio::sync::mpsc::UnboundedReceiver<ReloadEnvelope>,
) -> Result<(), SaciError> {
    let mut active: HashMap<String, ActiveWorkflow> = HashMap::with_capacity(items.len());
    let mut active_futs: FuturesUnordered<LocalBoxFuture<'a, (String, Result<(), SaciError>)>> =
        FuturesUnordered::new();

    let config_dir = config_path.as_deref().and_then(|p| p.parent());
    for (i, (built, cancel_child, channels)) in items.into_iter().enumerate() {
        let spec = current_config.workflows[i].clone();
        let live_stats = runner_stats.as_ref().and_then(|entries| {
            entries
                .iter()
                .find(|(id, _)| *id == spec.id)
                .map(|(_, lock)| Arc::clone(lock))
        });
        active.insert(
            spec.id.clone(),
            ActiveWorkflow {
                spec: spec.clone(),
                artifact_mtimes: workflow_artifact_mtimes(&spec, config_dir),
                cancel: cancel_child.clone(),
                live_stats: live_stats.clone(),
            },
        );
        active_futs.push(spawn_workflow(
            built,
            spec,
            cancel_child,
            live_stats,
            state_client.clone(),
            factory,
            channels,
        ));
    }

    #[cfg(unix)]
    let mut sighup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
        .map_err(|e| SaciError::generic(format!("failed to install SIGHUP handler: {e}")))?;
    #[cfg(not(unix))]
    let mut sighup = ();

    loop {
        if active_futs.is_empty() {
            return Ok(());
        }
        tokio::select! {
            item = active_futs.next() => {
                match item {
                    Some((id, Ok(()))) => {
                        active.remove(&id);
                    }
                    Some((id, Err(e))) => {
                        active.remove(&id);
                        return Err(fail_fast(e, &mut active, &mut active_futs).await);
                    }
                    None => return Ok(()),
                }
            }
            Some(envelope) = reload_rx.recv() => {
                let mut finished = Finished::new();
                let res = apply_reload(
                    envelope.kdl,
                    config_path.as_deref(),
                    &mut current_config,
                    &mut active,
                    &mut active_futs,
                    &state_client,
                    factory,
                    &lifecycle,
                    &alerts,
                    &lineage,
                    &coord_root,
                    &mut finished,
                )
                .await;
                let _ = envelope.reply.send(res);
                settle_finished(finished, &mut active, &mut active_futs).await?;
            }
            _ = next_sighup(&mut sighup) => {
                let mut finished = Finished::new();
                let outcome = apply_reload(
                    None,
                    config_path.as_deref(),
                    &mut current_config,
                    &mut active,
                    &mut active_futs,
                    &state_client,
                    factory,
                    &lifecycle,
                    &alerts,
                    &lineage,
                    &coord_root,
                    &mut finished,
                )
                .await;
                match outcome {
                    Ok(report) => {
                        tracing::info!(
                            added = ?report.added,
                            updated = ?report.updated,
                            removed = ?report.removed,
                            unchanged = ?report.unchanged,
                            topology_version = report.topology_version,
                            "SIGHUP configuration reload applied"
                        );
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "SIGHUP configuration reload failed; keeping running workflows");
                    }
                }
                settle_finished(finished, &mut active, &mut active_futs).await?;
            }
        }
    }
}

#[cfg(all(test, feature = "connector-channel"))]
mod tests {
    use super::*;
    use crate::connector::{ConfigValue, Connector, ConnectorContext};
    use crate::service::ServiceBuilder;
    use crate::service::lineage::LineageDispatcher;

    struct Idle;

    #[async_trait::async_trait]
    impl crate::io::Source for Idle {
        fn schema(&self) -> Arc<arrow_schema::Schema> {
            Arc::new(arrow_schema::Schema::empty())
        }

        async fn next_batch(&mut self) -> crate::SaciResult<Option<arrow_array::RecordBatch>> {
            Ok(None)
        }
    }

    #[async_trait::async_trait]
    impl crate::io::Sink for Idle {
        async fn write_batch(
            &mut self,
            _batch: &arrow_array::RecordBatch,
        ) -> crate::SaciResult<()> {
            Ok(())
        }

        async fn finish(&mut self) -> crate::SaciResult<()> {
            Ok(())
        }

        fn schema(&self) -> Arc<arrow_schema::Schema> {
            Arc::new(arrow_schema::Schema::empty())
        }
    }

    struct IdleConnector;

    impl Connector for IdleConnector {
        fn name(&self) -> &'static str {
            "idle"
        }

        fn source(
            &self,
            _config: &ConfigValue,
            _ctx: &ConnectorContext,
        ) -> crate::SaciResult<Box<dyn crate::io::Source>> {
            Ok(Box::new(Idle))
        }

        fn sink(
            &self,
            _config: &ConfigValue,
            _ctx: &ConnectorContext,
        ) -> crate::SaciResult<Box<dyn crate::io::Sink>> {
            Ok(Box::new(Idle))
        }
    }

    fn config(sink: &str) -> ServiceConfig {
        ServiceConfig::from_kdl(&format!(
            r#"
mode "standalone"
node id=1 data_dir="x"
workflow "w" {{
    source "src" connector="idle" component="V"
    sink "{sink}" connector="idle" component="V"
    link from="src" to="{sink}"
}}
"#
        ))
        .expect("config parses")
    }

    /// Without a control plane the swap builds and spawns the new instance itself, so it is
    /// also what refreshes lineage and reports the topology the reload then publishes.
    #[tokio::test]
    async fn an_unsupervised_stop_first_swap_refreshes_lineage_and_reports_topology() {
        let old = config("out");
        let new = config("out_renamed");
        let lineage = Arc::new(LineageDispatcher::new(&old, None));
        let factory = RefCell::new(
            ServiceBuilder::empty()
                .connector(IdleConnector)
                .lineage(Arc::clone(&lineage))
                .into_factory(&old),
        );
        let snap = factory.borrow().snapshot_settings(&old);
        factory.borrow_mut().update_config(&new);
        let render = |l: &LineageDispatcher| {
            l.workflow_lineage("w")
                .map(|g| serde_json::to_string(&g).expect("graph serializes"))
                .unwrap_or_default()
        };
        assert!(!render(&lineage).contains("out_renamed"));

        let mut active = HashMap::new();
        let mut active_futs = FuturesUnordered::new();
        let mut finished = Finished::new();
        let mut topology = None;
        swap_unsupervised(
            &new.workflows[0],
            &old.workflows[0],
            &snap,
            &factory,
            &mut active,
            &mut active_futs,
            &mut finished,
            &None,
            &CancellationToken::new(),
            None,
            &mut topology,
        )
        .await
        .expect("the new definition builds");

        let topology = topology.expect("the swap reports a topology");
        let ids: Vec<&str> = topology.nodes.iter().map(|n| n.id.as_str()).collect();
        assert!(
            ids.contains(&"out_renamed") && !ids.contains(&"out"),
            "{ids:?}"
        );
        assert!(render(&lineage).contains("out_renamed"));
        assert!(active.contains_key("w"), "the new instance is active");
    }
}

#[cfg(test)]
mod http_listener_tests {
    use super::*;

    /// A listener handed to `serve` stays the socket that is served: same
    /// address, accepting connections, and taken throughout so nobody else
    /// can bind it. Run with the caller keeping its own reference too, which
    /// takes the duplicating path.
    #[tokio::test]
    async fn a_listener_handed_in_is_taken_over_as_bound() {
        for keep_a_reference in [false, true] {
            let handed = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
            let addr = handed.local_addr().expect("addr");
            let handed = Arc::new(handed);
            let kept = keep_a_reference.then(|| Arc::clone(&handed));

            let (listener, announced) = resolve_http_listener(Some(handed), "127.0.0.1:1")
                .await
                .expect("the listener is taken over");
            let listener = listener.expect("the handed listener is served");
            assert_eq!(announced, addr);
            assert_eq!(listener.local_addr().expect("addr"), addr);
            assert!(
                std::net::TcpListener::bind(addr).is_err(),
                "{addr} must stay taken"
            );

            let (client, accepted) =
                tokio::join!(tokio::net::TcpStream::connect(addr), listener.accept());
            client.expect("connect to the handed listener");
            accepted.expect("accept on the handed listener");
            drop(kept);
        }
    }

    #[tokio::test]
    async fn port_zero_is_bound_once_and_the_socket_is_kept() {
        let (listener, announced) = resolve_http_listener(None, "127.0.0.1:0")
            .await
            .expect("port 0 binds");
        let listener = listener.expect("the bound socket is returned for serving");
        assert_ne!(announced.port(), 0);
        assert_eq!(listener.local_addr().expect("addr"), announced);
        assert!(
            std::net::TcpListener::bind(announced).is_err(),
            "{announced} must stay taken"
        );
    }

    /// A fixed port is bound by `serve_http` inside the HTTP task, where a
    /// failure is logged and the service runs on, so it must not be bound
    /// here, where a failure would stop `serve`.
    #[tokio::test]
    async fn a_fixed_port_is_left_to_the_http_task() {
        let (listener, announced) = resolve_http_listener(None, "127.0.0.1:8080")
            .await
            .expect("a fixed port resolves");
        assert!(listener.is_none());
        assert_eq!(
            announced,
            "127.0.0.1:8080".parse::<std::net::SocketAddr>().unwrap()
        );
    }

    #[tokio::test]
    async fn an_unparsable_address_is_a_configuration_error() {
        let err = resolve_http_listener(None, "not-an-address")
            .await
            .expect_err("the address does not parse");
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("not-an-address"), "{err}");
    }
}
