//! Per-workflow lifecycle control: `start`, `stop`, `pause`, `resume` and
//! `restart`, for standalone mode.
//!
//! Three pieces:
//!
//! - [`RunControl`] and [`PauseGate`], the runner half. [`BuiltWorkflow::run`]
//!   takes a `RunControl` (through its `RunOptions`) instead of a bare
//!   [`CancellationToken`]; `From<CancellationToken>` yields an always-open
//!   gate, so an uncontrolled call site is unchanged and allocates nothing.
//! - [`run_supervised`], which owns one workflow's runner: it builds, runs,
//!   parks, drains and rebuilds it in response to commands. With `control`
//!   `None` it is exactly one `BuiltWorkflow::run` call.
//! - [`LifecycleRegistry`], what the HTTP handlers hold: one entry per
//!   controllable workflow, each a `watch` of the published
//!   [`WorkflowStatus`] plus the channel its supervisor listens on.
//!
//! Cluster mode has none of this. Stopping a workflow on a cluster node is
//! stopping the node, so `serve` leaves `ServiceState::lifecycle` at `None`
//! and the routes are never mounted.
//!
//! ## Desired state is process-local
//!
//! Restarting `saci-service` starts every workflow as configured: a stop or a
//! pause is not remembered across a process. `WorkflowStatus::runs` counts the
//! runners started in *this* process.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::inspector_wire::{
    BackfillReport, BackfillRequest, BackfillStatus, CursorResetReport, CursorResetRequest,
    ReloadReport, ServiceLifecycleReport, WorkflowCursorsReport, WorkflowRefusal, WorkflowRunState,
    WorkflowStatus,
};
use tokio::sync::{RwLock, mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

use crate::error::SaciError;
use crate::service::alert::AlertEvent;
use crate::service::backfill::{apply_time_window, parameterize_workflow};
use crate::service::builder::{
    BuiltNodeKind, BuiltWorkflow, FactorySettings, RunOptions, WorkflowFactory, backfill_conflicts,
    rebuild_blocker,
};
use crate::service::config::WorkflowSpec;
use crate::service::config::cron::parse_timestamp_utc_ms;
use crate::service::redb_state::RedbStateClient;
use crate::service::standalone::WorkflowStats;

/// How long a control request waits for the transition to settle before it is
/// reported as still in progress.
///
/// A `start` builds the workflow on the calling supervisor's task, and
/// compiling a wasm component costs about 1.7 s, so the budget is well clear
/// of the one transition that is not immediate.
pub const LIFECYCLE_ACK_BUDGET: Duration = Duration::from_secs(5);

/// Unix milliseconds now, for [`WorkflowStatus::since_unix_ms`].
fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

// ── Runner half ──────────────────────────────────────────────────────────────

/// A runner's cancellation token plus the gate it parks on while paused.
///
/// `From<CancellationToken>` yields an always-open gate, which is why every
/// call site that does not control its runner passes a token and is unchanged.
#[derive(Clone)]
pub struct RunControl {
    /// Cancellation, exactly as before: the runner drains and returns.
    pub cancel: CancellationToken,
    /// The pause gate the runner parks on between passes.
    pub pause: PauseGate,
}

impl RunControl {
    /// Pair a cancellation token with a pause gate.
    pub fn new(cancel: CancellationToken, pause: PauseGate) -> Self {
        Self { cancel, pause }
    }
}

impl From<CancellationToken> for RunControl {
    fn from(cancel: CancellationToken) -> Self {
        Self {
            cancel,
            pause: PauseGate::open(),
        }
    }
}

impl Default for RunControl {
    /// A token nothing cancels and an always-open gate.
    fn default() -> Self {
        CancellationToken::new().into()
    }
}

/// The runner's end of one pause pair.
///
/// The two halves own opposite ends of the two channels, so dropping either
/// closes exactly one: a dropped [`PauseHandle`] ends the runner's park, and a
/// finished runner ends the supervisor's wait for an acknowledgement. Holding
/// both senders in one shared struct would keep both alive for as long as
/// either half lived, and a parked runner whose supervisor had gone would
/// never wake.
struct GateShared {
    /// Supervisor to runner: a pause is requested.
    requested: watch::Receiver<bool>,
    /// Runner to supervisor: the runner is parked.
    parked: watch::Sender<bool>,
}

/// Runner half of the pause pair.
///
/// [`PauseGate::open`] never parks and holds no channel, so an uncontrolled
/// runner allocates nothing and its pause point is one `Option` test per pass.
#[derive(Clone, Default)]
pub struct PauseGate(Option<Arc<GateShared>>);

impl PauseGate {
    /// A gate that never parks.
    pub fn open() -> Self {
        Self(None)
    }

    /// Whether a pause has been requested, whether or not the runner has
    /// parked yet.
    ///
    /// Synchronous, so a pacing sleep can cut itself short instead of waiting
    /// out a whole `every_ms` before the runner reaches its pause point.
    pub fn is_paused(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|shared| *shared.requested.borrow())
    }

    /// Park until the pause is lifted or `cancel` fires.
    ///
    /// Returns immediately on an open gate or when no pause is requested. A
    /// dropped supervisor also releases the runner: a closed channel must
    /// never strand one.
    pub async fn park_while_paused(&self, cancel: &CancellationToken) {
        let Some(shared) = &self.0 else {
            return;
        };
        // A clone starts from the version this gate has already seen, so the
        // first `changed()` waits for the next request rather than replaying
        // the current one.
        let mut rx = shared.requested.clone();
        if !*rx.borrow_and_update() {
            return;
        }
        shared.parked.send_replace(true);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                changed = rx.changed() => {
                    // `Err` is the supervisor dropped, which releases the
                    // runner rather than stranding it.
                    if changed.is_err() || !*rx.borrow_and_update() {
                        break;
                    }
                }
            }
        }
        shared.parked.send_replace(false);
    }
}

/// Supervisor half of the pause pair.
pub struct PauseHandle {
    requested: watch::Sender<bool>,
    parked: watch::Receiver<bool>,
}

impl PauseHandle {
    /// A fresh, unpaused pair.
    pub fn new() -> (Self, PauseGate) {
        let (requested_tx, requested_rx) = watch::channel(false);
        let (parked_tx, parked_rx) = watch::channel(false);
        (
            Self {
                requested: requested_tx,
                parked: parked_rx,
            },
            PauseGate(Some(Arc::new(GateShared {
                requested: requested_rx,
                parked: parked_tx,
            }))),
        )
    }

    /// Ask the runner to park at its next pause point.
    pub fn request_pause(&self) {
        self.requested.send_replace(true);
    }

    /// Release a parked runner.
    pub fn request_resume(&self) {
        self.requested.send_replace(false);
    }

    /// Watch the runner's acknowledgement, so the supervisor can move
    /// `Pausing` to `Paused` when the runner actually parks.
    ///
    /// The receiver reports `Err` from `changed()` once the runner has
    /// finished and dropped its gate.
    pub fn parked(&self) -> watch::Receiver<bool> {
        self.parked.clone()
    }
}

// ── Commands ─────────────────────────────────────────────────────────────────

/// One lifecycle verb.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkflowCommand {
    /// Build and run a stopped workflow.
    Start,
    /// Drain the runner and drop the built workflow.
    Stop,
    /// Park the runner between passes, keeping every resource alive.
    Pause,
    /// Release a parked runner.
    Resume,
    /// Stop, then start, in one request.
    Restart,
}

impl WorkflowCommand {
    /// The verb as it appears in the route path.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Stop => "stop",
            Self::Pause => "pause",
            Self::Resume => "resume",
            Self::Restart => "restart",
        }
    }
}

impl std::fmt::Display for WorkflowCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why a control request could not be served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LifecycleError {
    /// No workflow with this id is under control.
    UnknownWorkflow(String),
    /// `start`/`stop`/`restart` on a workflow [`rebuild_blocker`] refused.
    ///
    /// [`rebuild_blocker`]: crate::service::builder::rebuild_blocker
    NotRestartable {
        /// The declared workflow id.
        id: String,
        /// Why the workflow cannot be rebuilt.
        reason: String,
    },
    /// The verb is not legal from the workflow's current state.
    IllegalTransition {
        /// The declared workflow id.
        id: String,
        /// The verb that was refused.
        command: WorkflowCommand,
        /// The state it was refused from.
        state: WorkflowRunState,
    },
    /// The supervisor is gone: its runner finished, or the process is
    /// shutting down.
    Gone(String),
    /// A parameterized backfill run failed.
    BackfillFailed(String),
    /// Inspecting or resetting source cursors failed.
    CursorError(String),
    /// Hot-reloading the service configuration failed before anything changed.
    ReloadFailed(String),
    /// A hot reload was applied, but some of its later steps failed.
    ReloadPartial(String),
    /// The requested capability is not available on this service (e.g. no store).
    Unavailable(String),
    /// The request clashes with work already under way: a backfill that is running, a backfill
    /// node that would share an exclusive resource with the live workflow, or a cursor reset
    /// already in progress.
    Conflict(String),
}

impl std::fmt::Display for LifecycleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownWorkflow(id) => write!(f, "no workflow '{id}' is under lifecycle control"),
            Self::NotRestartable { id, reason } => {
                write!(f, "workflow '{id}' cannot be rebuilt: {reason}")
            }
            Self::IllegalTransition { id, command, state } => write!(
                f,
                "workflow '{id}' cannot {command} from state '{}'",
                state.as_str()
            ),
            Self::Gone(id) => write!(f, "workflow '{id}' no longer has a supervisor"),
            Self::BackfillFailed(msg) => write!(f, "backfill failed: {msg}"),
            Self::CursorError(msg) => write!(f, "cursor operation failed: {msg}"),
            Self::ReloadFailed(msg) => write!(f, "reload failed: {msg}"),
            Self::ReloadPartial(msg) => write!(f, "reload applied with errors: {msg}"),
            Self::Unavailable(msg) | Self::Conflict(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for LifecycleError {}

/// Entry returned by [`LifecycleRegistry::standalone_entries`].
pub(crate) type StandaloneEntry = (String, WorkflowRunState, Option<Arc<RwLock<WorkflowStats>>>);

/// Live reload request delivered from the HTTP control plane to the service loop.
pub(crate) struct ReloadEnvelope {
    pub(crate) kdl: Option<String>,
    pub(crate) reply: oneshot::Sender<Result<ReloadReport, ReloadError>>,
}

/// Why a hot reload did not fully succeed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReloadError {
    /// Refused before anything changed: the running workflows are as they were.
    Rejected(String),
    /// Committed: the new configuration is live, but a later step failed.
    Applied(String),
}

impl From<String> for ReloadError {
    fn from(msg: String) -> Self {
        Self::Rejected(msg)
    }
}

impl std::fmt::Display for ReloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rejected(msg) => write!(f, "{msg}"),
            Self::Applied(msg) => write!(f, "reload applied with errors: {msg}"),
        }
    }
}

/// Internal supervisor message: lifecycle verb, hot reload, or ad-hoc backfill.
enum SupervisorAction {
    Command(WorkflowCommand, oneshot::Sender<WorkflowStatus>),
    Reload(
        Box<ReloadPlan>,
        oneshot::Sender<Result<WorkflowStatus, String>>,
    ),
    Backfill(
        Box<(BackfillRequest, Option<WorkflowSpec>)>,
        oneshot::Sender<Result<BackfillReport, LifecycleError>>,
    ),
    ResetCursors(
        Box<CursorResetPlan>,
        oneshot::Sender<Result<CursorResetReport, LifecycleError>>,
    ),
}

/// Where a supervisor leaves the topology of the instance it built for a stop-first swap.
pub(crate) type TopologySlot =
    Arc<std::sync::Mutex<Option<crate::inspector_wire::WorkflowTopology>>>;

/// A hot reload of one workflow, prepared by the caller before anything stops.
pub(crate) struct ReloadPlan {
    pub(crate) spec: WorkflowSpec,
    pub(crate) swap: Swap,
}

/// How a reloaded workflow's new instance reaches its supervisor.
pub(crate) enum Swap {
    /// The new instance, built while the old one ran: the supervisor swaps it in without a
    /// build, so nothing can fail after the old runner stops.
    Prebuilt(Box<BuiltWorkflow>),
    /// The new definition needs a resource the old instance still holds. The supervisor stops
    /// the old runner, builds, and on a build error restores `settings` and restarts
    /// `previous`.
    StopFirst {
        previous: Box<WorkflowSpec>,
        settings: Box<FactorySettings>,
        /// Filled with the new definition's topology once the supervisor has built it.
        topology: TopologySlot,
    },
}

// A pre-built instance travels through the registry's channel.
const _: fn() = || {
    fn is_send<T: Send>() {}
    is_send::<BuiltWorkflow>();
};

/// What a cursor reset needs, so the supervisor can apply it while no runner exists.
#[derive(Clone)]
pub(crate) struct CursorResetPlan {
    client: Arc<RedbStateClient>,
    sources: Vec<String>,
    processors: Vec<String>,
    to_unix_ms: Option<u64>,
    items_processed: Option<u64>,
    reset_priors: bool,
}

/// Apply a cursor reset to workflow `workflow_id`'s stored state.
async fn execute_reset(
    workflow_id: &str,
    plan: &CursorResetPlan,
) -> Result<CursorResetReport, LifecycleError> {
    plan.client
        .reset_workflow(
            workflow_id,
            &plan.sources,
            &plan.processors,
            plan.to_unix_ms,
            plan.items_processed,
            plan.reset_priors,
        )
        .await
        .map_err(|e| LifecycleError::CursorError(e.to_string()))
}

/// One command plus the channel its reply goes back on.
struct Envelope {
    action: SupervisorAction,
}

/// The supervisor's end of one workflow's control channels.
///
/// Produced by [`LifecycleRegistryBuilder::register`] and handed to
/// [`run_supervised`].
pub struct SupervisorChannels {
    commands: mpsc::UnboundedReceiver<Envelope>,
    status: watch::Sender<WorkflowStatus>,
}

// ── Registry ─────────────────────────────────────────────────────────────────

struct Entry {
    id: String,
    status: watch::Receiver<WorkflowStatus>,
    commands: mpsc::UnboundedSender<Envelope>,
    spec: Option<WorkflowSpec>,
    live_stats: Option<Arc<RwLock<WorkflowStats>>>,
}

/// Builds a [`LifecycleRegistry`], one workflow at a time.
///
/// `serve` registers every declared workflow before it starts any runner, so
/// the HTTP control plane can answer for a workflow whose supervisor has not
/// been polled yet.
#[derive(Default)]
pub struct LifecycleRegistryBuilder {
    entries: Vec<Entry>,
    state_client: Option<Arc<RedbStateClient>>,
    reload_tx: Option<mpsc::UnboundedSender<ReloadEnvelope>>,
    raw_kdl: Option<String>,
    reload_body: bool,
}

impl LifecycleRegistryBuilder {
    /// An empty builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Attach the persistent state client used by cursor inspect/reset routes.
    pub(crate) fn state_client(mut self, client: Option<Arc<RedbStateClient>>) -> Self {
        self.state_client = client;
        self
    }

    /// Attach the raw (pre-substitution) KDL configuration text for parameterized backfills.
    pub(crate) fn raw_kdl(mut self, raw: Option<String>) -> Self {
        self.raw_kdl = raw;
        self
    }

    /// Allow `POST /api/reload` to carry a configuration body
    /// (`http { reload_body #true }`). Read once at startup; a reload does not change it.
    pub(crate) fn reload_body(mut self, allowed: bool) -> Self {
        self.reload_body = allowed;
        self
    }

    /// Attach the live config reload channel handled by `serve`.
    pub(crate) fn reload_channel(mut self, tx: mpsc::UnboundedSender<ReloadEnvelope>) -> Self {
        self.reload_tx = Some(tx);
        self
    }

    /// Register one workflow and return its supervisor's channels.
    ///
    /// `blocker` is [`rebuild_blocker`](crate::service::builder::rebuild_blocker)'s
    /// answer for this workflow.
    pub fn register(
        &mut self,
        id: &str,
        name: Option<&str>,
        blocker: Option<&'static str>,
    ) -> SupervisorChannels {
        self.register_with_spec(id, name, blocker, None, None)
    }

    /// Register one workflow together with its declared [`WorkflowSpec`] and
    /// live stats handle.
    pub(crate) fn register_with_spec(
        &mut self,
        id: &str,
        name: Option<&str>,
        blocker: Option<&'static str>,
        spec: Option<WorkflowSpec>,
        live_stats: Option<Arc<RwLock<WorkflowStats>>>,
    ) -> SupervisorChannels {
        let initial = WorkflowStatus {
            id: id.to_string(),
            name: name.map(str::to_string),
            state: WorkflowRunState::Starting,
            since_unix_ms: now_unix_ms(),
            runs: 0,
            restartable: blocker.is_none(),
            error: None,
            restart_blocked_reason: blocker.map(str::to_string),
            backfill: None,
        };
        let (status_tx, status_rx) = watch::channel(initial);
        let (command_tx, command_rx) = mpsc::unbounded_channel();
        self.entries.push(Entry {
            id: id.to_string(),
            status: status_rx,
            commands: command_tx,
            spec,
            live_stats,
        });
        SupervisorChannels {
            commands: command_rx,
            status: status_tx,
        }
    }

    /// Freeze the registry.
    pub fn build(self) -> LifecycleRegistry {
        LifecycleRegistry {
            entries: std::sync::RwLock::new(self.entries),
            state_client: self.state_client,
            reload_tx: self.reload_tx,
            raw_kdl: std::sync::RwLock::new(self.raw_kdl),
            reload_body: self.reload_body,
        }
    }
}

/// Every controllable workflow in this process, in declaration order.
pub struct LifecycleRegistry {
    entries: std::sync::RwLock<Vec<Entry>>,
    state_client: Option<Arc<RedbStateClient>>,
    reload_tx: Option<mpsc::UnboundedSender<ReloadEnvelope>>,
    raw_kdl: std::sync::RwLock<Option<String>>,
    reload_body: bool,
}

impl LifecycleRegistry {
    /// Whether a reload may carry a configuration body (`http { reload_body #true }`).
    pub fn reload_body_allowed(&self) -> bool {
        self.reload_body
    }

    /// Replace the cached raw KDL text after a successful hot-reload.
    pub(crate) fn set_raw_kdl(&self, raw: String) {
        *self
            .raw_kdl
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(raw);
    }
    /// Every workflow's status, in declaration order.
    pub fn list(&self) -> Vec<WorkflowStatus> {
        self.entries
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|entry| entry.status.borrow().clone())
            .collect()
    }

    /// One workflow's status.
    pub fn get(&self, id: &str) -> Option<WorkflowStatus> {
        self.entries
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .find(|entry| entry.id == id)
            .map(|entry| entry.status.borrow().clone())
    }

    /// One workflow's state, for `GET /status`.
    pub fn state_of(&self, id: &str) -> Option<WorkflowRunState> {
        self.entries
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .find(|entry| entry.id == id)
            .map(|entry| entry.status.borrow().state)
    }

    /// Live stats handles and states for every registered workflow, in current order.
    pub(crate) fn standalone_entries(&self) -> Vec<StandaloneEntry> {
        self.entries
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|entry| {
                (
                    entry.id.clone(),
                    entry.status.borrow().state,
                    entry.live_stats.clone(),
                )
            })
            .collect()
    }

    /// Dynamically register a workflow added during live hot reload.
    pub(crate) fn register_dynamic(
        &self,
        spec: &WorkflowSpec,
        live_stats: Option<Arc<RwLock<WorkflowStats>>>,
    ) -> SupervisorChannels {
        let blocker = rebuild_blocker(spec);
        let initial = WorkflowStatus {
            id: spec.id.clone(),
            name: spec.name.clone(),
            state: WorkflowRunState::Starting,
            since_unix_ms: now_unix_ms(),
            runs: 0,
            restartable: blocker.is_none(),
            error: None,
            restart_blocked_reason: blocker.map(str::to_string),
            backfill: None,
        };
        let (status_tx, status_rx) = watch::channel(initial);
        let (command_tx, command_rx) = mpsc::unbounded_channel();
        self.entries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(Entry {
                id: spec.id.clone(),
                status: status_rx,
                commands: command_tx,
                spec: Some(spec.clone()),
                live_stats,
            });
        SupervisorChannels {
            commands: command_rx,
            status: status_tx,
        }
    }

    /// Remove a workflow deleted during live hot reload.
    pub(crate) fn remove_workflow(&self, id: &str) {
        self.entries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|entry| entry.id != id);
    }

    /// Whether `id` has a live supervisor: its entry exists and its command channel is open.
    pub(crate) fn is_supervised(&self, id: &str) -> bool {
        self.entries
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .any(|entry| entry.id == id && !entry.commands.is_closed())
    }

    /// Record the definition now in force for `id`, once a reload of it is confirmed.
    pub(crate) fn set_spec(&self, id: &str, spec: WorkflowSpec) {
        if let Some(entry) = self
            .entries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter_mut()
            .find(|e| e.id == id)
        {
            entry.spec = Some(spec);
        }
    }

    /// Send a live reload to `id`'s supervisor. The stored definition changes only when the
    /// caller confirms the swap through [`set_spec`](Self::set_spec).
    pub(crate) fn send_reload_workflow(
        &self,
        id: &str,
        plan: ReloadPlan,
    ) -> Result<oneshot::Receiver<Result<WorkflowStatus, String>>, LifecycleError> {
        let entries = self
            .entries
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = entries
            .iter()
            .find(|e| e.id == id)
            .ok_or_else(|| LifecycleError::UnknownWorkflow(id.to_string()))?;
        let (reply_tx, reply_rx) = oneshot::channel();
        entry
            .commands
            .send(Envelope {
                action: SupervisorAction::Reload(Box::new(plan), reply_tx),
            })
            .map_err(|_| LifecycleError::Gone(id.to_string()))?;
        Ok(reply_rx)
    }

    /// Validate a verb against the workflow's current state, dispatch it, and
    /// wait up to [`LIFECYCLE_ACK_BUDGET`] for the transition to settle.
    ///
    /// The returned flag is `false` when the budget expired first, in which
    /// case the status is the latest published one and the transition is still
    /// in progress.
    ///
    /// # Errors
    ///
    /// See [`LifecycleError`]. A verb that is already satisfied is not an
    /// error: `pause` on a paused workflow and `stop` on a stopped one both
    /// return the unchanged status, settled.
    pub async fn command(
        &self,
        id: &str,
        command: WorkflowCommand,
    ) -> Result<(WorkflowStatus, bool), LifecycleError> {
        let (current, commands_tx, status_rx) = {
            let entries = self
                .entries
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry = entries
                .iter()
                .find(|entry| entry.id == id)
                .ok_or_else(|| LifecycleError::UnknownWorkflow(id.to_string()))?;
            (
                entry.status.borrow().clone(),
                entry.commands.clone(),
                entry.status.clone(),
            )
        };

        if !current.restartable
            && matches!(
                command,
                WorkflowCommand::Start | WorkflowCommand::Stop | WorkflowCommand::Restart
            )
        {
            return Err(LifecycleError::NotRestartable {
                id: id.to_string(),
                reason: current
                    .restart_blocked_reason
                    .unwrap_or_else(|| "the workflow cannot be rebuilt".to_string()),
            });
        }

        match disposition(command, current.state) {
            Disposition::NoOp => return Ok((current, true)),
            Disposition::Illegal => {
                return Err(LifecycleError::IllegalTransition {
                    id: id.to_string(),
                    command,
                    state: current.state,
                });
            }
            Disposition::Dispatch => {}
        }

        let (reply_tx, reply_rx) = oneshot::channel();
        commands_tx
            .send(Envelope {
                action: SupervisorAction::Command(command, reply_tx),
            })
            .map_err(|_| LifecycleError::Gone(id.to_string()))?;

        match tokio::time::timeout(LIFECYCLE_ACK_BUDGET, reply_rx).await {
            Ok(Ok(status)) => Ok((status, true)),
            // The supervisor dropped the reply without answering: it returned.
            Ok(Err(_)) => Err(LifecycleError::Gone(id.to_string())),
            Err(_) => Ok((status_rx.borrow().clone(), false)),
        }
    }

    /// Apply one verb to every controllable workflow, concurrently.
    ///
    /// Every workflow is judged on its own state, so a mixed answer is
    /// normal: pausing a service where one workflow is already paused leaves
    /// that one alone and pauses the rest. A refusal is per workflow and
    /// never stops the others, which is what makes this usable as one
    /// operator action rather than a script that has to know the current
    /// state of every workflow first.
    ///
    /// Dispatch is concurrent because each one waits up to
    /// [`LIFECYCLE_ACK_BUDGET`]; done in sequence, a service of ten workflows
    /// could take fifty seconds to answer.
    pub async fn command_all(&self, command: WorkflowCommand) -> ServiceLifecycleReport {
        let ids: Vec<String> = self
            .entries
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|entry| entry.id.clone())
            .collect();
        let outcomes = futures::future::join_all(ids.into_iter().map(|id| async move {
            let outcome = self.command(&id, command).await;
            (id, outcome)
        }))
        .await;

        let mut applied = Vec::with_capacity(outcomes.len());
        let mut refused = Vec::new();
        let mut settled = true;
        for (id, outcome) in outcomes {
            match outcome {
                Ok((status, transition_settled)) => {
                    settled &= transition_settled;
                    applied.push(status);
                }
                Err(e) => refused.push(WorkflowRefusal {
                    id,
                    error: e.to_string(),
                }),
            }
        }
        ServiceLifecycleReport {
            applied,
            refused,
            settled,
        }
    }

    /// Trigger a parameterized ad-hoc one-shot backfill for workflow `id`.
    ///
    /// # Errors
    ///
    /// Returns [`LifecycleError::UnknownWorkflow`], [`LifecycleError::Gone`],
    /// or [`LifecycleError::BackfillFailed`].
    pub async fn backfill(
        &self,
        id: &str,
        request: BackfillRequest,
    ) -> Result<BackfillReport, LifecycleError> {
        let commands_tx = {
            let entries = self
                .entries
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry = entries
                .iter()
                .find(|entry| entry.id == id)
                .ok_or_else(|| LifecycleError::UnknownWorkflow(id.to_string()))?;
            entry.commands.clone()
        };
        let override_spec = {
            let mut overrides: std::collections::HashMap<String, String> = request
                .params
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            if let Some(start) = &request.start_date {
                overrides.insert("start_date".to_string(), start.clone());
            }
            if let Some(end) = &request.end_date {
                overrides.insert("end_date".to_string(), end.clone());
            }
            let raw = self
                .raw_kdl
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            if !overrides.is_empty()
                && let Some(raw_text) = raw
            {
                let cfg =
                    super::config::ServiceConfig::from_kdl_with_overrides(&raw_text, &overrides)
                        .map_err(|e| LifecycleError::BackfillFailed(e.to_string()))?;
                cfg.workflows.into_iter().find(|w| w.id == id)
            } else {
                None
            }
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        commands_tx
            .send(Envelope {
                action: SupervisorAction::Backfill(Box::new((request, override_spec)), reply_tx),
            })
            .map_err(|_| LifecycleError::Gone(id.to_string()))?;

        match reply_rx.await {
            Ok(Ok(report)) => Ok(report),
            Ok(Err(e)) => Err(e),
            Err(_) => Err(LifecycleError::Gone(id.to_string())),
        }
    }

    /// Inspect persisted source cursors, processor priors, and checkpoint history
    /// for workflow `id`.
    ///
    /// # Errors
    ///
    /// Returns [`LifecycleError::UnknownWorkflow`], [`LifecycleError::Unavailable`],
    /// or [`LifecycleError::CursorError`].
    pub async fn cursors(&self, id: &str) -> Result<WorkflowCursorsReport, LifecycleError> {
        let spec = {
            let entries = self
                .entries
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry = entries
                .iter()
                .find(|entry| entry.id == id)
                .ok_or_else(|| LifecycleError::UnknownWorkflow(id.to_string()))?;
            entry.spec.clone().ok_or_else(|| {
                LifecycleError::Unavailable(format!(
                    "workflow '{id}' metadata is not available for cursor inspection"
                ))
            })?
        };
        let Some(client) = &self.state_client else {
            return Ok(WorkflowCursorsReport {
                workflow: id.to_string(),
                cursors: Vec::new(),
                seeks: Vec::new(),
                processors_with_state: Vec::new(),
                checkpoints_unix_ms: Vec::new(),
            });
        };
        let source_ids: Vec<String> = spec.sources.iter().map(|s| s.id.clone()).collect();
        let processor_ids: Vec<String> = processor_ids_of(&spec);
        client
            .inspect_workflow(id, &source_ids, &processor_ids)
            .await
            .map_err(|e| LifecycleError::CursorError(e.to_string()))
    }

    /// Reset or roll back source cursors and processor priors for workflow `id`, and queue a
    /// seek for each source so it re-delivers what came after the restored point.
    ///
    /// A `Running`, `Pausing` or `Paused` workflow is stopped, reset and restarted by its
    /// supervisor, so the live runner cannot overwrite the reset; a `Stopped` or `Failed` one
    /// is reset where it stands. The reply lists every seek as `pending`: `GET .../cursors`
    /// shows the final state once the restarted workflow applies them.
    ///
    /// # Errors
    ///
    /// Returns [`LifecycleError::UnknownWorkflow`], [`LifecycleError::Unavailable`],
    /// or [`LifecycleError::CursorError`].
    pub async fn reset_cursors(
        &self,
        id: &str,
        request: CursorResetRequest,
    ) -> Result<CursorResetReport, LifecycleError> {
        let (spec, commands_tx) = {
            let entries = self
                .entries
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry = entries
                .iter()
                .find(|entry| entry.id == id)
                .ok_or_else(|| LifecycleError::UnknownWorkflow(id.to_string()))?;
            let spec = entry.spec.clone().ok_or_else(|| {
                LifecycleError::Unavailable(format!(
                    "workflow '{id}' metadata is not available for cursor reset"
                ))
            })?;
            (spec, entry.commands.clone())
        };
        let Some(client) = &self.state_client else {
            return Err(LifecycleError::Unavailable(
                "cursor reset requires a configured `store \"redb\"` block".to_string(),
            ));
        };

        let all_sources: Vec<String> = spec.sources.iter().map(|s| s.id.clone()).collect();
        let target_sources = match &request.source {
            Some(s) => {
                if !all_sources.iter().any(|known| known == s) {
                    return Err(LifecycleError::CursorError(format!(
                        "workflow '{id}' declares no source '{s}'"
                    )));
                }
                vec![s.clone()]
            }
            None => all_sources,
        };

        let to_unix_ms = match (request.to_unix_ms, request.timestamp.as_deref()) {
            (Some(ms), _) => Some(ms),
            (None, Some(ts)) => {
                let signed =
                    parse_timestamp_utc_ms(ts, false).map_err(LifecycleError::CursorError)?;
                let unsigned = u64::try_from(signed).map_err(|_| {
                    LifecycleError::CursorError(format!("timestamp '{ts}' is before Unix epoch"))
                })?;
                Some(unsigned)
            }
            (None, None) => None,
        };

        let plan = CursorResetPlan {
            client: Arc::clone(client),
            sources: target_sources,
            processors: processor_ids_of(&spec),
            to_unix_ms,
            items_processed: request.items_processed,
            reset_priors: request.reset_priors.unwrap_or(true),
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        let sent = commands_tx.send(Envelope {
            action: SupervisorAction::ResetCursors(Box::new(plan.clone()), reply_tx),
        });
        match sent {
            Ok(()) => reply_rx
                .await
                .unwrap_or_else(|_| Err(LifecycleError::Gone(id.to_string()))),
            // The supervisor has returned (a completed workflow): no runner exists, so the
            // reset applies directly.
            Err(_) => execute_reset(id, &plan).await,
        }
    }

    /// Trigger a live configuration and processor reload in `serve`.
    ///
    /// # Errors
    ///
    /// Returns [`LifecycleError::Unavailable`] if the service is not running
    /// with reload support, [`LifecycleError::ReloadFailed`] if parsing,
    /// validation, or build fails before anything changed, or
    /// [`LifecycleError::ReloadPartial`] if the reload was applied but a later step failed.
    pub async fn reload(&self, kdl: Option<String>) -> Result<ReloadReport, LifecycleError> {
        let Some(tx) = &self.reload_tx else {
            return Err(LifecycleError::Unavailable(
                "live configuration reload is not mounted on this registry".to_string(),
            ));
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(ReloadEnvelope {
            kdl,
            reply: reply_tx,
        })
        .map_err(|_| LifecycleError::ReloadFailed("service reload loop has stopped".to_string()))?;

        match reply_rx.await {
            Ok(Ok(report)) => Ok(report),
            Ok(Err(ReloadError::Rejected(msg))) => Err(LifecycleError::ReloadFailed(msg)),
            Ok(Err(ReloadError::Applied(msg))) => Err(LifecycleError::ReloadPartial(msg)),
            Err(_) => Err(LifecycleError::ReloadFailed(
                "reload handler dropped without answering".to_string(),
            )),
        }
    }
}

fn processor_ids_of(spec: &WorkflowSpec) -> Vec<String> {
    spec.wasm
        .iter()
        .map(|w| w.id.clone())
        .chain(spec.plugin.iter().map(|p| p.id.clone()))
        .chain(spec.operator.iter().map(|o| o.id.clone()))
        .collect()
}

/// What [`LifecycleRegistry::command`] does with one verb.
enum Disposition {
    /// Send it to the supervisor.
    Dispatch,
    /// Already satisfied: answer the current status, unchanged.
    NoOp,
    /// Not legal from this state.
    Illegal,
}

/// The lifecycle transition table.
fn disposition(command: WorkflowCommand, state: WorkflowRunState) -> Disposition {
    use Disposition::{Dispatch, Illegal, NoOp};
    use WorkflowRunState as S;
    match command {
        WorkflowCommand::Start => match state {
            S::Stopped | S::Completed | S::Failed => Dispatch,
            S::Running => NoOp,
            _ => Illegal,
        },
        WorkflowCommand::Stop => match state {
            S::Running | S::Pausing | S::Paused => Dispatch,
            S::Stopped | S::Completed | S::Failed => NoOp,
            _ => Illegal,
        },
        WorkflowCommand::Pause => match state {
            S::Running => Dispatch,
            S::Pausing | S::Paused => NoOp,
            _ => Illegal,
        },
        WorkflowCommand::Resume => match state {
            S::Pausing | S::Paused => Dispatch,
            S::Running => NoOp,
            _ => Illegal,
        },
        WorkflowCommand::Restart => match state {
            S::Running | S::Paused | S::Stopped | S::Completed | S::Failed => Dispatch,
            _ => Illegal,
        },
    }
}

/// Whether a published state satisfies the verb that is waiting on a reply.
///
/// Terminal states satisfy every verb, so a workflow that fails or finishes
/// during a transition answers its caller instead of burning the whole
/// [`LIFECYCLE_ACK_BUDGET`].
fn target_reached(command: WorkflowCommand, state: WorkflowRunState) -> bool {
    use WorkflowRunState as S;
    match command {
        WorkflowCommand::Pause => {
            matches!(state, S::Paused | S::Stopped | S::Completed | S::Failed)
        }
        WorkflowCommand::Stop => matches!(state, S::Stopped | S::Completed | S::Failed),
        WorkflowCommand::Start | WorkflowCommand::Resume | WorkflowCommand::Restart => {
            matches!(state, S::Running | S::Completed | S::Failed)
        }
    }
}

// ── Supervisor ───────────────────────────────────────────────────────────────

/// What the supervisor does once the current runner returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AfterRun {
    /// Publish `Stopped` and park.
    Stop,
    /// Build and run again.
    Restart,
}

/// Publishes one workflow's status and answers whichever request is waiting
/// for it.
struct Publisher {
    status: Option<watch::Sender<WorkflowStatus>>,
    current: WorkflowStatus,
    pending: Option<(WorkflowCommand, oneshot::Sender<WorkflowStatus>)>,
}

impl Publisher {
    /// Move to `state`, restamping `since_unix_ms`, and settle any waiter.
    fn publish(&mut self, state: WorkflowRunState, error: Option<String>) {
        let previous = self.current.state;
        self.current.state = state;
        self.current.error = error;
        self.current.since_unix_ms = now_unix_ms();
        if let Some(tx) = &self.status {
            let _ = tx.send(self.current.clone());
        }
        tracing::info!(
            workflow = %self.current.id,
            from = previous.as_str(),
            to = state.as_str(),
            runs = self.current.runs,
            "workflow lifecycle transition"
        );
        self.settle();
    }

    /// Take over the reply channel for `command`, answering whatever was
    /// waiting before with the current status so no request is left hanging.
    ///
    /// Callers publish the transient state *first*: settling reads the current
    /// state, so accepting a `restart` while still `Running` would answer it
    /// before anything happened.
    fn accept(&mut self, command: WorkflowCommand, reply: oneshot::Sender<WorkflowStatus>) {
        if let Some((_, waiting)) = self.pending.take() {
            let _ = waiting.send(self.current.clone());
        }
        self.pending = Some((command, reply));
        self.settle();
    }

    /// Take the name and the rebuild answer from `workflow`, the definition now in force, and
    /// publish them: a reload can add a resource that makes the workflow unrestartable, or
    /// remove one that did.
    fn sync_definition(&mut self, workflow: &WorkflowSpec) {
        let blocker = rebuild_blocker(workflow);
        self.current.name = workflow.name.clone();
        self.current.restartable = blocker.is_none();
        self.current.restart_blocked_reason = blocker.map(str::to_string);
        if let Some(tx) = &self.status {
            let _ = tx.send(self.current.clone());
        }
    }

    /// Publish whether a backfill runs beside the workflow, leaving its state alone.
    fn set_backfill(&mut self, backfill: Option<BackfillStatus>) {
        self.current.backfill = backfill;
        if let Some(tx) = &self.status {
            let _ = tx.send(self.current.clone());
        }
    }

    fn settle(&mut self) {
        let reached = self
            .pending
            .as_ref()
            .is_some_and(|(command, _)| target_reached(*command, self.current.state));
        if reached && let Some((_, reply)) = self.pending.take() {
            let _ = reply.send(self.current.clone());
        }
    }
}

/// Fold one run's counters into the workflow's running total.
///
/// `BuiltWorkflow::run` counts from zero on every start, so the supervised total
/// is what survives a restart; `nodes` is the latest run's breakdown, because
/// summing per-node counters across two different builds says nothing.
fn accumulate(total: &mut WorkflowStats, run: WorkflowStats) {
    total.iterations += run.iterations;
    total.source_batches_drained += run.source_batches_drained;
    total.rows_processed += run.rows_processed;
    total.sink_batches_written += run.sink_batches_written;
    total.iteration_errors += run.iteration_errors;
    total.total_duration_ms += run.total_duration_ms;
    total.total_busy_micros += run.total_busy_micros;
    total.max_item_micros = total.max_item_micros.max(run.max_item_micros);
    total.nodes = run.nodes;
}

/// Await the next command, or never, when the workflow is not controlled.
async fn next_command(
    commands: &mut Option<mpsc::UnboundedReceiver<Envelope>>,
) -> Option<Envelope> {
    match commands {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

/// A backfill built beside the live workflow, ready to run.
///
/// [`prepare_backfill`] builds it under its own state namespace; [`run`](Self::run) drives it.
pub(crate) struct PreparedBackfill {
    built: BuiltWorkflow,
    /// The declared workflow id: what a report and a status name, never the derived one.
    workflow: String,
    request: BackfillRequest,
    started_at_unix_ms: u64,
    started: std::time::Instant,
    state: Option<Arc<RedbStateClient>>,
    /// The derived workflow id and the processor node ids whose state `reset_state` clears.
    reset: Option<(String, Vec<String>)>,
}

impl PreparedBackfill {
    /// What `GET /api/workflows` shows while this backfill runs.
    fn status(&self) -> BackfillStatus {
        BackfillStatus {
            started_at_unix_ms: self.started_at_unix_ms,
            start_date: self.request.start_date.clone(),
            end_date: self.request.end_date.clone(),
        }
    }

    /// Run the backfill to its end, or until `cancel` interrupts it.
    ///
    /// # Errors
    ///
    /// [`LifecycleError::BackfillFailed`] for a store or run error, and
    /// [`LifecycleError::Unavailable`] when `cancel` fired: the backfill was interrupted by
    /// shutdown and its report would be partial.
    pub(crate) async fn run(
        self,
        cancel: CancellationToken,
    ) -> Result<BackfillReport, LifecycleError> {
        let Self {
            built,
            workflow,
            request,
            started_at_unix_ms,
            started,
            state,
            reset,
        } = self;
        if let (Some((workflow_id, nodes)), Some(client)) = (&reset, &state) {
            for node in nodes {
                client
                    .delete_prior(workflow_id, node)
                    .await
                    .map_err(|e| LifecycleError::BackfillFailed(e.to_string()))?;
            }
        }
        let mut options = RunOptions::new(cancel.clone());
        if let Some(client) = &state {
            options = options.state(Arc::clone(client));
        }
        let stats = built
            .run(options)
            .await
            .map_err(|e| LifecycleError::BackfillFailed(e.to_string()))?;
        if cancel.is_cancelled() {
            return Err(LifecycleError::Unavailable(format!(
                "backfill of workflow '{workflow}' was interrupted by shutdown after {} rows",
                stats.rows_processed
            )));
        }
        Ok(BackfillReport {
            workflow,
            started_at_unix_ms,
            duration_ms: started.elapsed().as_millis() as u64,
            iterations: stats.iterations,
            rows_processed: stats.rows_processed,
            source_batches_drained: stats.source_batches_drained,
            sink_batches_written: stats.sink_batches_written,
            iteration_errors: stats.iteration_errors,
            start_date: request.start_date,
            end_date: request.end_date,
        })
    }
}

/// Build a backfill of `declared`, a second instance that runs beside `live`.
///
/// The instance runs under the workflow id `backfill/{id}` and its nodes carry the id
/// `{node}#backfill`, so its processor state, its metrics and its checkpoints never meet the
/// live workflow's. It has no dead letter queue (the live queue holds its store), no
/// inspector and no lineage. `live` is `None` for a local run that coordinates with nothing.
///
/// # Errors
///
/// [`LifecycleError::Conflict`] when a node would take an exclusive resource `live` holds,
/// and [`LifecycleError::BackfillFailed`] for a parameter or build error.
pub(crate) fn prepare_backfill(
    live: Option<&WorkflowSpec>,
    declared: &WorkflowSpec,
    request: &BackfillRequest,
    factory: &RefCell<WorkflowFactory>,
    state: &Option<Arc<RedbStateClient>>,
) -> Result<PreparedBackfill, LifecycleError> {
    let started_at_unix_ms = now_unix_ms();
    let started = std::time::Instant::now();
    let mut spec = parameterize_workflow(declared, request)
        .map_err(|e| LifecycleError::BackfillFailed(e.to_string()))?;
    spec.dlq = None;
    if let Some(live) = live {
        let conflicts = backfill_conflicts(live, &spec);
        if !conflicts.is_empty() {
            return Err(LifecycleError::Conflict(format!(
                "backfill of workflow '{}' would share an exclusive resource with the live \
                 workflow: {}; give each its own value with --param, for example path \
                 \"out_${{RUN}}.csv\"",
                declared.id,
                conflicts.join("; ")
            )));
        }
    }
    let mut built = factory
        .borrow_mut()
        .build(&spec)
        .map_err(|e| LifecycleError::BackfillFailed(e.to_string()))?;
    apply_time_window(&mut built, request)
        .map_err(|e| LifecycleError::BackfillFailed(e.to_string()))?;
    built.inspector = None;
    built.lineage = None;
    built.workflow_id = format!("backfill/{}", declared.id);
    for node in &mut built.nodes {
        node.id = format!("{}#backfill", node.id);
    }
    let reset = (request.reset_state && built.batch_resume && state.is_some()).then(|| {
        let processors = built
            .nodes
            .iter()
            .filter(|n| matches!(n.kind, BuiltNodeKind::Processor { .. }))
            .map(|n| n.id.clone())
            .collect();
        (built.workflow_id.clone(), processors)
    });
    Ok(PreparedBackfill {
        built,
        workflow: declared.id.clone(),
        request: request.clone(),
        started_at_unix_ms,
        started,
        state: state.clone(),
        reset,
    })
}

/// A backfill running beside the workflow's live runner.
struct ActiveBackfill {
    fut: Pin<Box<dyn Future<Output = Result<BackfillReport, LifecycleError>>>>,
    reply: oneshot::Sender<Result<BackfillReport, LifecycleError>>,
    /// A child of the supervisor's token: shutdown interrupts the backfill.
    token: CancellationToken,
}

/// Await the active backfill, or never when none runs.
async fn next_backfill(
    backfill: &mut Option<ActiveBackfill>,
) -> Result<BackfillReport, LifecycleError> {
    match backfill {
        Some(active) => active.fut.as_mut().await,
        None => std::future::pending().await,
    }
}

/// Answer the request a finished backfill belongs to and clear its status.
fn finish_backfill(
    backfill: &mut Option<ActiveBackfill>,
    publisher: &mut Publisher,
    done: Result<BackfillReport, LifecycleError>,
) {
    if let Some(active) = backfill.take() {
        publisher.set_backfill(None);
        let _ = active.reply.send(done);
    }
}

/// Wait for the backfill a returning supervisor still owns, interrupting it first when the
/// service is shutting down or the workflow failed for good.
async fn settle_backfill(
    backfill: &mut Option<ActiveBackfill>,
    publisher: &mut Publisher,
    interrupt: bool,
) {
    let Some(mut active) = backfill.take() else {
        return;
    };
    if interrupt {
        active.token.cancel();
    }
    let done = active.fut.as_mut().await;
    publisher.set_backfill(None);
    let _ = active.reply.send(done);
}

/// Start a backfill beside the live runner, or answer why not.
#[expect(
    clippy::too_many_arguments,
    reason = "one request over the supervisor's own locals; every argument is a distinct borrow it owns"
)]
fn start_backfill(
    payload: Box<(BackfillRequest, Option<WorkflowSpec>)>,
    reply: oneshot::Sender<Result<BackfillReport, LifecycleError>>,
    workflow: &WorkflowSpec,
    factory: &RefCell<WorkflowFactory>,
    state: &Option<Arc<RedbStateClient>>,
    cancel: &CancellationToken,
    backfill: &mut Option<ActiveBackfill>,
    publisher: &mut Publisher,
) {
    if backfill.is_some() {
        let started = publisher
            .current
            .backfill
            .as_ref()
            .map_or(0, |b| b.started_at_unix_ms);
        let _ = reply.send(Err(LifecycleError::Conflict(format!(
            "a backfill of workflow '{}' is already running (started {started})",
            workflow.id
        ))));
        return;
    }
    let (request, override_spec) = *payload;
    let declared = override_spec.as_ref().unwrap_or(workflow);
    match prepare_backfill(Some(workflow), declared, &request, factory, state) {
        Ok(prepared) => {
            publisher.set_backfill(Some(prepared.status()));
            #[cfg(feature = "tracing")]
            tracing::info!(workflow = %workflow.id, "backfill started beside the live workflow");
            let token = cancel.child_token();
            *backfill = Some(ActiveBackfill {
                fut: Box::pin(prepared.run(token.clone())),
                reply,
                token,
            });
        }
        Err(e) => {
            let _ = reply.send(Err(e));
        }
    }
}

/// A cursor reset waiting for the runner to stop.
type PendingReset = (
    Box<CursorResetPlan>,
    oneshot::Sender<Result<CursorResetReport, LifecycleError>>,
);

/// Drive one workflow's runner, honouring lifecycle commands.
///
/// With `control` `None` this is exactly today's behaviour: run `initial`
/// once and return whatever the runner returned. With `Some`, the runner is
/// paused, resumed, drained and rebuilt on demand, and the function returns
/// only when `cancel` fires, when the workflow completes on its own, or when
/// it fails with no way to restart it.
///
/// A hot reload arrives as a `ReloadPlan`: a pre-built instance replaces the runner as soon
/// as it stops, and a definition that cannot be built beside the old one is built after the
/// old one stops, with the previous definition restarted if the build fails. A cursor reset is
/// applied while no runner exists, so the live runner cannot overwrite it. A backfill runs
/// beside the live runner and survives its stops, restarts and reloads.
///
/// `factory` is shared by every supervisor in the process: they are polled by
/// one task, so a `RefCell` is enough and the borrow is held only across the
/// synchronous [`WorkflowFactory::build`] call.
///
/// # Errors
///
/// Whatever the runner returned, when the workflow is not controlled or
/// cannot be restarted. A controlled, restartable workflow reports its failure
/// as [`WorkflowRunState::Failed`] and parks instead, so an operator can
/// restart it.
pub async fn run_supervised(
    initial: BuiltWorkflow,
    workflow: &WorkflowSpec,
    cancel: CancellationToken,
    live_stats: Option<Arc<RwLock<WorkflowStats>>>,
    state: Option<Arc<RedbStateClient>>,
    factory: &RefCell<WorkflowFactory>,
    control: Option<SupervisorChannels>,
) -> Result<WorkflowStats, SaciError> {
    let alerts = factory.borrow().alerts();
    let (mut commands, status) = match control {
        Some(channels) => (Some(channels.commands), Some(channels.status)),
        None => (None, None),
    };
    let mut workflow = workflow.clone();
    let controlled = commands.is_some();
    let current = match &status {
        Some(tx) => tx.borrow().clone(),
        None => WorkflowStatus {
            id: workflow.id.clone(),
            name: workflow.name.clone(),
            state: WorkflowRunState::Starting,
            since_unix_ms: now_unix_ms(),
            runs: 0,
            restartable: false,
            error: None,
            restart_blocked_reason: None,
            backfill: None,
        },
    };
    let mut publisher = Publisher {
        status,
        current,
        pending: None,
    };

    let mut total = WorkflowStats::default();
    let mut initial = Some(initial);
    let mut run_now = true;
    let mut cancelled = false;
    let mut pending_reload: Option<oneshot::Sender<Result<WorkflowStatus, String>>> = None;
    // The previous definition and factory settings, while a reload that had to stop the old
    // runner before it could build is still to build.
    let mut rollback: Option<(WorkflowSpec, FactorySettings, TopologySlot)> = None;
    let mut pending_reset: Option<PendingReset> = None;
    let mut backfill: Option<ActiveBackfill> = None;

    let result = 'supervise: loop {
        if !run_now {
            // Parked with no runner: only a command or shutdown moves us.
            tokio::select! {
                _ = cancel.cancelled() => {
                    if let Some(reply) = pending_reload.take() {
                        let _ = reply.send(Err("service shutting down".to_string()));
                    }
                    break 'supervise Ok(total);
                }
                done = next_backfill(&mut backfill), if backfill.is_some() => {
                    finish_backfill(&mut backfill, &mut publisher, done);
                }
                envelope = next_command(&mut commands) => match envelope {
                    Some(envelope) => match envelope.action {
                        SupervisorAction::Command(
                            cmd @ (WorkflowCommand::Start | WorkflowCommand::Restart),
                            reply,
                        ) => {
                            publisher.publish(WorkflowRunState::Starting, None);
                            publisher.accept(cmd, reply);
                            run_now = true;
                        }
                        SupervisorAction::Command(_, reply) => {
                            // The registry's transition table refuses these from a
                            // parked state; answer rather than drop the reply.
                            let _ = reply.send(publisher.current.clone());
                        }
                        SupervisorAction::Reload(plan, reply) => {
                            let ReloadPlan { spec, swap } = *plan;
                            workflow = spec;
                            publisher.sync_definition(&workflow);
                            if publisher.current.state == WorkflowRunState::Stopped {
                                // A stopped workflow stays stopped: it keeps the new
                                // definition for its next start and drops the instance.
                                drop(swap);
                                let _ = reply.send(Ok(publisher.current.clone()));
                            } else {
                                match swap {
                                    Swap::Prebuilt(built) => {
                                        factory.borrow().refresh_workflow_lineage(&workflow, &built);
                                        initial = Some(*built);
                                    }
                                    Swap::StopFirst {
                                        previous,
                                        settings,
                                        topology,
                                    } => {
                                        rollback = Some((*previous, *settings, topology));
                                    }
                                }
                                publisher.publish(WorkflowRunState::Starting, None);
                                pending_reload = Some(reply);
                                run_now = true;
                            }
                        }
                        SupervisorAction::Backfill(payload, reply) => {
                            start_backfill(
                                payload,
                                reply,
                                &workflow,
                                factory,
                                &state,
                                &cancel,
                                &mut backfill,
                                &mut publisher,
                            );
                        }
                        SupervisorAction::ResetCursors(plan, reply) => {
                            // No runner exists, so nothing can overwrite the reset: apply it
                            // here and stay parked.
                            let _ = reply.send(execute_reset(&workflow.id, &plan).await);
                        }
                    },
                    // Every sender is gone: nothing can start us again.
                    None => {
                        cancel.cancelled().await;
                        break 'supervise Ok(total);
                    }
                },
            }
            continue;
        }

        let built = match initial.take() {
            Some(built) => {
                if publisher.current.state != WorkflowRunState::Starting {
                    publisher.publish(WorkflowRunState::Starting, None);
                }
                built
            }
            None => {
                publisher.publish(WorkflowRunState::Starting, None);
                let result = factory.borrow_mut().build(&workflow);
                match result {
                    Ok(built) => {
                        factory.borrow().refresh_workflow_lineage(&workflow, &built);
                        if let Some((_, _, slot)) = rollback.take() {
                            let topology = factory.borrow().topology_of(&workflow, &built);
                            *slot
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                                Some(topology);
                        }
                        built
                    }
                    Err(e) => {
                        if let Some((previous, settings, _)) = rollback.take() {
                            // The reload's new definition does not build: put the previous
                            // one back. This is the reload failing, not the workflow, so no
                            // `Failed` state and no alert.
                            factory.borrow_mut().restore_settings(settings);
                            #[cfg(feature = "tracing")]
                            tracing::warn!(
                                workflow = %workflow.id,
                                error = %e,
                                "reload: new definition failed to build; restarting the previous definition"
                            );
                            if let Some(reply) = pending_reload.take() {
                                let _ = reply.send(Err(format!(
                                    "building updated workflow '{id}': {e}; '{id}' was \
                                     restarted from its previous definition",
                                    id = workflow.id
                                )));
                            }
                            workflow = previous;
                            publisher.sync_definition(&workflow);
                            continue;
                        }
                        let err_msg = e.to_string();
                        publisher.publish(WorkflowRunState::Failed, Some(err_msg.clone()));
                        alerts.emit(AlertEvent::workflow_failed(
                            &workflow.id,
                            &err_msg,
                            publisher.current.runs,
                        ));
                        if let Some(reply) = pending_reload.take() {
                            let _ = reply.send(Err(err_msg));
                        }
                        if controlled && publisher.current.restartable && !cancelled {
                            run_now = false;
                            continue;
                        }
                        break 'supervise Err(e);
                    }
                }
            }
        };

        publisher.current.runs += 1;
        publisher.publish(WorkflowRunState::Running, None);
        if let Some(reply) = pending_reload.take() {
            let _ = reply.send(Ok(publisher.current.clone()));
        }

        let run_token = cancel.child_token();
        let (pause_handle, gate) = PauseHandle::new();
        let mut parked_rx = pause_handle.parked();
        let mut is_parked = false;
        // The runner drops its gate as it returns, closing this channel. The
        // runner arm settles the iteration either way, but a closed `watch`
        // reports ready forever, so the arm is disabled rather than spun.
        let mut parked_open = true;
        let mut after: Option<AfterRun> = None;
        let mut commands_open = controlled;

        // The runner owns the `BuiltWorkflow` and every exclusive resource its
        // connectors hold, so it is dropped at the end of this block, before
        // the next iteration can build the same workflow again.
        let outcome = {
            let mut options = RunOptions::new(RunControl::new(run_token.clone(), gate));
            if let Some(stats) = &live_stats {
                options = options.live_stats(Arc::clone(stats));
            }
            if let Some(state) = &state {
                options = options.state(Arc::clone(state));
            }
            let runner = built.run(options);
            let mut runner = std::pin::pin!(runner);
            loop {
                tokio::select! {
                    result = &mut runner => break result,

                    _ = cancel.cancelled(), if !cancelled => {
                        cancelled = true;
                        after = Some(AfterRun::Stop);
                        publisher.publish(WorkflowRunState::Stopping, None);
                        pause_handle.request_resume();
                        run_token.cancel();
                    }

                    changed = parked_rx.changed(), if parked_open => {
                        if changed.is_err() {
                            parked_open = false;
                        } else {
                            is_parked = *parked_rx.borrow_and_update();
                            if is_parked {
                                if publisher.current.state == WorkflowRunState::Pausing {
                                    publisher.publish(WorkflowRunState::Paused, None);
                                }
                            } else if publisher.current.state == WorkflowRunState::Paused {
                                publisher.publish(WorkflowRunState::Running, None);
                            }
                        }
                    }

                    done = next_backfill(&mut backfill), if backfill.is_some() => {
                        finish_backfill(&mut backfill, &mut publisher, done);
                    }

                    envelope = next_command(&mut commands), if commands_open => {
                        match envelope {
                            None => commands_open = false,
                            Some(envelope) => match envelope.action {
                                SupervisorAction::Command(WorkflowCommand::Pause, reply) => {
                                    if !matches!(
                                        publisher.current.state,
                                        WorkflowRunState::Pausing | WorkflowRunState::Paused
                                    ) {
                                        pause_handle.request_pause();
                                        publisher.publish(WorkflowRunState::Pausing, None);
                                    }
                                    publisher.accept(WorkflowCommand::Pause, reply);
                                }
                                SupervisorAction::Command(WorkflowCommand::Resume, reply) => {
                                    pause_handle.request_resume();
                                    // A runner that never reached its pause
                                    // point will never report unparking, so
                                    // the supervisor closes the transition
                                    // itself.
                                    if !is_parked
                                        && matches!(
                                            publisher.current.state,
                                            WorkflowRunState::Pausing | WorkflowRunState::Paused
                                        )
                                    {
                                        publisher.publish(WorkflowRunState::Running, None);
                                    }
                                    publisher.accept(WorkflowCommand::Resume, reply);
                                }
                                SupervisorAction::Command(
                                    cmd @ (WorkflowCommand::Stop | WorkflowCommand::Restart),
                                    reply,
                                ) => {
                                    after = Some(if cmd == WorkflowCommand::Stop {
                                        AfterRun::Stop
                                    } else {
                                        AfterRun::Restart
                                    });
                                    publisher.publish(WorkflowRunState::Stopping, None);
                                    publisher.accept(cmd, reply);
                                    pause_handle.request_resume();
                                    run_token.cancel();
                                }
                                SupervisorAction::Command(WorkflowCommand::Start, reply) => {
                                    let _ = reply.send(publisher.current.clone());
                                }
                                SupervisorAction::Reload(plan, reply) => {
                                    let ReloadPlan { spec, swap } = *plan;
                                    if let Some(earlier) = pending_reload.take() {
                                        let _ = earlier
                                            .send(Err("superseded by a newer reload".to_string()));
                                    }
                                    workflow = spec;
                                    publisher.sync_definition(&workflow);
                                    pending_reload = Some(reply);
                                    // A stop in progress stays a stop: the new definition is
                                    // kept and nothing runs it until the next start.
                                    if after != Some(AfterRun::Stop) {
                                        after = Some(AfterRun::Restart);
                                    }
                                    match swap {
                                        Swap::Prebuilt(next) => {
                                            factory
                                                .borrow()
                                                .refresh_workflow_lineage(&workflow, &next);
                                            initial = Some(*next);
                                            rollback = None;
                                        }
                                        Swap::StopFirst {
                                            previous,
                                            settings,
                                            topology,
                                        } => {
                                            rollback = Some((*previous, *settings, topology));
                                            initial = None;
                                        }
                                    }
                                    publisher.publish(WorkflowRunState::Stopping, None);
                                    pause_handle.request_resume();
                                    run_token.cancel();
                                }
                                SupervisorAction::Backfill(payload, reply) => {
                                    start_backfill(
                                        payload,
                                        reply,
                                        &workflow,
                                        factory,
                                        &state,
                                        &cancel,
                                        &mut backfill,
                                        &mut publisher,
                                    );
                                }
                                SupervisorAction::ResetCursors(plan, reply) => {
                                    if pending_reset.is_some() {
                                        let _ = reply.send(Err(LifecycleError::Conflict(format!(
                                            "a cursor reset of workflow '{}' is already in progress",
                                            workflow.id
                                        ))));
                                    } else {
                                        pending_reset = Some((plan, reply));
                                        // Stop the runner, apply the reset once it is gone, and
                                        // start it again; a stop already under way is left alone.
                                        if after.is_none() {
                                            after = Some(AfterRun::Restart);
                                            publisher.publish(WorkflowRunState::Stopping, None);
                                            pause_handle.request_resume();
                                            run_token.cancel();
                                        }
                                    }
                                }
                            },
                        }
                    }
                }
            }
        };

        // A shutdown that arrived while the runner was already returning may
        // never have been selected, so the token, not the flag, is what says
        // whether this exit was a stop.
        cancelled |= cancel.is_cancelled();

        // The runner is gone, so nothing can overwrite the reset: apply it now, whatever
        // way the runner ended.
        if let Some((plan, reply)) = pending_reset.take() {
            let _ = reply.send(execute_reset(&workflow.id, &plan).await);
        }

        match outcome {
            Ok(stats) => {
                accumulate(&mut total, stats);
                if cancelled {
                    if let Some(reply) = pending_reload.take() {
                        let _ = reply.send(Err("service shutting down".to_string()));
                    }
                    publisher.publish(WorkflowRunState::Stopped, None);
                    break 'supervise Ok(total);
                }
                match after {
                    Some(AfterRun::Restart) => {}
                    Some(AfterRun::Stop) => {
                        // A reload that arrived during the stop is kept as the definition
                        // and answered; its instance is dropped.
                        initial = None;
                        rollback = None;
                        publisher.publish(WorkflowRunState::Stopped, None);
                        if let Some(reply) = pending_reload.take() {
                            let _ = reply.send(Ok(publisher.current.clone()));
                        }
                        run_now = false;
                    }
                    // The runner finished its own work. Returning here is what
                    // lets a one-shot service exit when every workflow is done.
                    None => {
                        publisher.publish(WorkflowRunState::Completed, None);
                        break 'supervise Ok(total);
                    }
                }
            }
            Err(e) => {
                let err_msg = e.to_string();
                alerts.emit(AlertEvent::workflow_failed(
                    &workflow.id,
                    &err_msg,
                    publisher.current.runs,
                ));
                // A swap waits for this runner: its failure is the old instance's, and the
                // new one still runs.
                let swap_pending = initial.is_some() || rollback.is_some();
                if swap_pending && after != Some(AfterRun::Stop) && controlled && !cancelled {
                    continue;
                }
                initial = None;
                rollback = None;
                publisher.publish(WorkflowRunState::Failed, Some(err_msg.clone()));
                if let Some(reply) = pending_reload.take() {
                    let _ = reply.send(if after == Some(AfterRun::Stop) {
                        Ok(publisher.current.clone())
                    } else {
                        Err(err_msg)
                    });
                }
                if cancelled || !controlled || !publisher.current.restartable {
                    break 'supervise Err(e);
                }
                run_now = false;
            }
        }
    };

    // The workflow is done. A backfill outlives a completed one, and is interrupted by a
    // shutdown or a failure the supervisor cannot recover from.
    let interrupt = cancel.is_cancelled() || result.is_err();
    settle_backfill(&mut backfill, &mut publisher, interrupt).await;
    result
}

#[cfg(all(test, feature = "service"))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_open_gate_never_parks() {
        let gate = PauseGate::open();
        let cancel = CancellationToken::new();
        assert!(!gate.is_paused());
        // Would hang if the gate parked.
        gate.park_while_paused(&cancel).await;
    }

    #[tokio::test]
    async fn a_gate_parks_until_resumed_and_reports_it() {
        let (handle, gate) = PauseHandle::new();
        let cancel = CancellationToken::new();
        let mut parked = handle.parked();

        handle.request_pause();
        assert!(gate.is_paused());

        let gate_clone = gate.clone();
        let cancel_clone = cancel.clone();
        let parked_task = tokio::spawn(async move {
            gate_clone.park_while_paused(&cancel_clone).await;
        });

        parked.changed().await.expect("parked signal");
        assert!(*parked.borrow_and_update());
        assert!(!parked_task.is_finished());

        handle.request_resume();
        parked_task.await.expect("gate released");
        assert!(!gate.is_paused());
    }

    #[tokio::test]
    async fn a_cancelled_gate_releases_a_parked_runner() {
        let (handle, gate) = PauseHandle::new();
        let cancel = CancellationToken::new();
        handle.request_pause();

        let gate_clone = gate.clone();
        let cancel_clone = cancel.clone();
        let task = tokio::spawn(async move {
            gate_clone.park_while_paused(&cancel_clone).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!task.is_finished());

        cancel.cancel();
        task.await.expect("cancel released the gate");
    }

    #[tokio::test]
    async fn a_dropped_supervisor_releases_a_parked_runner() {
        let (handle, gate) = PauseHandle::new();
        let cancel = CancellationToken::new();
        handle.request_pause();

        let task = tokio::spawn(async move {
            gate.park_while_paused(&cancel).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(handle);
        task.await.expect("dropping the handle released the gate");
    }

    #[test]
    fn the_transition_table_matches_the_documented_verbs() {
        use WorkflowRunState as S;
        assert!(matches!(
            disposition(WorkflowCommand::Start, S::Stopped),
            Disposition::Dispatch
        ));
        assert!(matches!(
            disposition(WorkflowCommand::Start, S::Running),
            Disposition::NoOp
        ));
        assert!(matches!(
            disposition(WorkflowCommand::Pause, S::Stopped),
            Disposition::Illegal
        ));
        assert!(matches!(
            disposition(WorkflowCommand::Resume, S::Paused),
            Disposition::Dispatch
        ));
        assert!(matches!(
            disposition(WorkflowCommand::Restart, S::Stopping),
            Disposition::Illegal
        ));
        assert!(matches!(
            disposition(WorkflowCommand::Stop, S::Completed),
            Disposition::NoOp
        ));
    }

    #[tokio::test]
    async fn an_unknown_workflow_is_reported_as_such() {
        let registry = LifecycleRegistryBuilder::new().build();
        let err = registry
            .command("nope", WorkflowCommand::Stop)
            .await
            .expect_err("no such workflow");
        assert_eq!(err, LifecycleError::UnknownWorkflow("nope".to_string()));
    }

    #[tokio::test]
    async fn a_blocked_workflow_refuses_the_rebuild_verbs_but_allows_pause() {
        let mut builder = LifecycleRegistryBuilder::new();
        let channels = builder.register("w", None, Some("channel bridge"));
        let registry = builder.build();

        let err = registry
            .command("w", WorkflowCommand::Restart)
            .await
            .expect_err("not restartable");
        assert!(matches!(err, LifecycleError::NotRestartable { .. }));

        // Registered workflows start in `Starting`, which refuses `pause`; the
        // point here is that the verb is judged on state, not restartability.
        let err = registry
            .command("w", WorkflowCommand::Pause)
            .await
            .expect_err("not running yet");
        assert!(matches!(err, LifecycleError::IllegalTransition { .. }));
        drop(channels);
    }

    #[tokio::test]
    async fn a_dispatched_command_with_no_supervisor_is_gone() {
        let mut builder = LifecycleRegistryBuilder::new();
        let SupervisorChannels {
            commands, status, ..
        } = builder.register("w", None, None);
        // Publish `Running` so `pause` dispatches, then drop the receiver: a
        // supervisor that returned is exactly this shape.
        status.send_replace(WorkflowStatus {
            id: "w".to_string(),
            name: None,
            state: WorkflowRunState::Running,
            since_unix_ms: 0,
            runs: 1,
            restartable: true,
            error: None,
            restart_blocked_reason: None,
            backfill: None,
        });
        drop(commands);
        let registry = builder.build();

        let err = registry
            .command("w", WorkflowCommand::Pause)
            .await
            .expect_err("supervisor gone");
        assert_eq!(err, LifecycleError::Gone("w".to_string()));
        drop(status);
    }

    use crate::connector::{ConfigValue, Connector, ConnectorContext};
    use crate::inspector_wire::{CursorResetRequest, SeekState};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    /// A source that returns nothing, after `delay` on every poll, and not before `gate` is
    /// notified when it has one.
    struct Idle {
        delay: Duration,
        gate: Option<Arc<tokio::sync::Notify>>,
        /// Set once the runner polls this source: the pass is under way, past its pause point.
        entered: Option<Arc<AtomicBool>>,
        /// When set, `seek` waits for the notify and then fails, so the run itself errors.
        failing_seek: Option<(Arc<tokio::sync::Notify>, Arc<AtomicBool>)>,
    }

    #[async_trait::async_trait]
    impl crate::io::Source for Idle {
        fn schema(&self) -> Arc<arrow_schema::Schema> {
            idle_schema()
        }

        async fn next_batch(&mut self) -> crate::SaciResult<Option<arrow_array::RecordBatch>> {
            if let Some(entered) = &self.entered {
                entered.store(true, Ordering::SeqCst);
            }
            if let Some(gate) = &self.gate {
                gate.notified().await;
            }
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            Ok(None)
        }

        async fn finish(&mut self) -> crate::SaciResult<()> {
            Ok(())
        }

        async fn seek(
            &mut self,
            _target: &crate::io::SeekTarget,
        ) -> crate::SaciResult<crate::io::SeekOutcome> {
            match &self.failing_seek {
                Some((release, failed)) => {
                    release.notified().await;
                    failed.store(true, Ordering::SeqCst);
                    Err(SaciError::generic("the source could not rewind"))
                }
                None => Ok(crate::io::SeekOutcome::Unsupported("test source")),
            }
        }
    }

    /// A sink that discards its rows; `finish` can take time or fail.
    #[derive(Default)]
    struct Discard {
        finish_delay: Duration,
        fail_finish: bool,
        failed: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl crate::io::Sink for Discard {
        async fn write_batch(
            &mut self,
            _batch: &arrow_array::RecordBatch,
        ) -> crate::SaciResult<()> {
            Ok(())
        }

        async fn finish(&mut self) -> crate::SaciResult<()> {
            if !self.finish_delay.is_zero() {
                tokio::time::sleep(self.finish_delay).await;
            }
            if self.fail_finish {
                self.failed.store(true, Ordering::SeqCst);
                return Err(SaciError::generic("the sink could not be sealed"));
            }
            Ok(())
        }

        fn schema(&self) -> Arc<arrow_schema::Schema> {
            idle_schema()
        }
    }

    fn idle_schema() -> Arc<arrow_schema::Schema> {
        Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "v",
            arrow_schema::DataType::Int32,
            false,
        )]))
    }

    /// A workflow built by hand, so a test chooses what its sink does at shutdown.
    fn handbuilt(sink: Discard) -> BuiltWorkflow {
        handbuilt_with(
            Idle {
                delay: Duration::ZERO,
                gate: None,
                entered: None,
                failing_seek: None,
            },
            sink,
        )
    }

    fn handbuilt_with(source: Idle, sink: Discard) -> BuiltWorkflow {
        BuiltWorkflow::builder("w")
            .source("src", "V", source)
            .sink("out", "V", sink)
            .link("src", "out")
            .build()
            .expect("an idle workflow builds")
    }

    /// Registered as `idle`, counting the sources it hands out. The host treats an embedder's
    /// connector as exclusive, so a backfill needs its own `OUT` for source and sink alike.
    struct IdleConnector {
        name: &'static str,
        builds: Arc<AtomicUsize>,
        delay: Duration,
    }

    impl Connector for IdleConnector {
        fn name(&self) -> &'static str {
            self.name
        }

        fn source(
            &self,
            _config: &ConfigValue,
            _ctx: &ConnectorContext,
        ) -> crate::SaciResult<Box<dyn crate::io::Source>> {
            self.builds.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(Idle {
                delay: self.delay,
                gate: None,
                entered: None,
                failing_seek: None,
            }))
        }

        fn sink(
            &self,
            _config: &ConfigValue,
            _ctx: &ConnectorContext,
        ) -> crate::SaciResult<Box<dyn crate::io::Sink>> {
            Ok(Box::new(Discard::default()))
        }
    }

    const IDLE_KDL: &str = r#"
mode "standalone"
node id=1 data_dir="x"
variables {
    OUT "live"
}
workflow "w" {
    source "src" connector="idle" component="V" {
        config key="${OUT}"
    }
    sink "out" connector="idle" component="V" {
        config key="${OUT}"
    }
    link from="src" to="out"
}
"#;

    /// One workflow `w` over [`IdleConnector`]: its registry, factory and definition.
    struct Rig {
        registry: LifecycleRegistry,
        factory: RefCell<WorkflowFactory>,
        config: crate::service::ServiceConfig,
        spec: WorkflowSpec,
        builds: Arc<AtomicUsize>,
        cancel: CancellationToken,
    }

    fn rig(delay: Duration, state: Option<Arc<RedbStateClient>>) -> (Rig, SupervisorChannels) {
        let config = crate::service::ServiceConfig::from_kdl(IDLE_KDL).expect("config parses");
        let builds = Arc::new(AtomicUsize::new(0));
        let factory = RefCell::new(
            crate::service::ServiceBuilder::empty()
                .connector(IdleConnector {
                    name: "idle",
                    builds: Arc::clone(&builds),
                    delay,
                })
                .into_factory(&config),
        );
        let spec = config.workflows[0].clone();
        let mut builder = LifecycleRegistryBuilder::new()
            .state_client(state)
            .raw_kdl(Some(IDLE_KDL.to_string()));
        let channels = builder.register_with_spec("w", None, None, Some(spec.clone()), None);
        let rig = Rig {
            registry: builder.build(),
            factory,
            config,
            spec,
            builds,
            cancel: CancellationToken::new(),
        };
        (rig, channels)
    }

    async fn until(registry: &LifecycleRegistry, want: WorkflowRunState) {
        for _ in 0..1000 {
            if registry.state_of("w") == Some(want) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!(
            "workflow never reached {want:?}; it is {:?}",
            registry.state_of("w")
        );
    }

    fn runs(registry: &LifecycleRegistry) -> u64 {
        registry.get("w").expect("registered").runs
    }

    fn reload_to(spec: &WorkflowSpec, swap: Swap) -> ReloadPlan {
        ReloadPlan {
            spec: spec.clone(),
            swap,
        }
    }

    /// A pre-built reload swaps the runner with no build in the supervisor, and a reload sent
    /// to a stopped workflow keeps it stopped.
    #[tokio::test(start_paused = true)]
    async fn a_prebuilt_reload_swaps_the_runner_and_leaves_a_stopped_workflow_stopped() {
        let (rig, channels) = rig(Duration::ZERO, None);
        let initial = rig.factory.borrow_mut().build(&rig.spec).expect("builds");
        let supervisor = run_supervised(
            initial,
            &rig.spec,
            rig.cancel.clone(),
            None,
            None,
            &rig.factory,
            Some(channels),
        );
        let driver = async {
            until(&rig.registry, WorkflowRunState::Running).await;
            let plan = reload_to(
                &rig.spec,
                Swap::Prebuilt(Box::new(handbuilt(Discard::default()))),
            );
            let status = rig
                .registry
                .send_reload_workflow("w", plan)
                .expect("sent")
                .await
                .expect("answered")
                .expect("the swap is accepted");
            assert_eq!(status.state, WorkflowRunState::Running);
            assert_eq!(status.runs, 2, "the pre-built instance is the second run");
            assert_eq!(
                rig.builds.load(Ordering::SeqCst),
                1,
                "the supervisor built nothing for a pre-built swap"
            );

            rig.registry
                .command("w", WorkflowCommand::Stop)
                .await
                .expect("stop");
            until(&rig.registry, WorkflowRunState::Stopped).await;
            let plan = reload_to(
                &rig.spec,
                Swap::Prebuilt(Box::new(handbuilt(Discard::default()))),
            );
            let status = rig
                .registry
                .send_reload_workflow("w", plan)
                .expect("sent")
                .await
                .expect("answered")
                .expect("a stopped workflow takes the new definition");
            assert_eq!(status.state, WorkflowRunState::Stopped);
            assert_eq!(status.runs, 2, "nothing ran the dropped instance");
            rig.cancel.cancel();
        };
        let (result, ()) = tokio::join!(supervisor, driver);
        result.expect("the supervisor exits cleanly");
    }

    /// A reload that lands while the runner is still stopping does not start the new instance:
    /// the stop wins, and the workflow keeps the new definition for its next start.
    #[tokio::test(start_paused = true)]
    async fn a_reload_that_arrives_while_the_runner_stops_leaves_the_workflow_stopped() {
        let (rig, channels) = rig(Duration::ZERO, None);
        let slow_to_stop = Discard {
            finish_delay: Duration::from_millis(50),
            ..Discard::default()
        };
        let supervisor = run_supervised(
            handbuilt(slow_to_stop),
            &rig.spec,
            rig.cancel.clone(),
            None,
            None,
            &rig.factory,
            Some(channels),
        );
        let driver = async {
            until(&rig.registry, WorkflowRunState::Running).await;
            // `command` answers only once the workflow stopped, so the reload is sent while
            // the sink's slow finish keeps the runner stopping.
            let stop = rig.registry.command("w", WorkflowCommand::Stop);
            let reload = async {
                until(&rig.registry, WorkflowRunState::Stopping).await;
                let plan = reload_to(
                    &rig.spec,
                    Swap::Prebuilt(Box::new(handbuilt(Discard::default()))),
                );
                rig.registry
                    .send_reload_workflow("w", plan)
                    .expect("sent")
                    .await
                    .expect("answered")
                    .expect("the reload is answered once the workflow stopped")
            };
            let (stopped, status) = tokio::join!(stop, reload);
            stopped.expect("stop");
            assert_eq!(status.state, WorkflowRunState::Stopped);
            assert_eq!(status.runs, 1, "the new instance never ran");
            rig.cancel.cancel();
        };
        let (result, ()) = tokio::join!(supervisor, driver);
        result.expect("the supervisor exits cleanly");
    }

    /// A definition that must wait for the old runner to stop is built after it stops.
    #[tokio::test(start_paused = true)]
    async fn a_stop_first_reload_builds_the_new_definition_after_the_old_runner_stops() {
        let (rig, channels) = rig(Duration::ZERO, None);
        let initial = rig.factory.borrow_mut().build(&rig.spec).expect("builds");
        let supervisor = run_supervised(
            initial,
            &rig.spec,
            rig.cancel.clone(),
            None,
            None,
            &rig.factory,
            Some(channels),
        );
        let driver = async {
            until(&rig.registry, WorkflowRunState::Running).await;
            let settings = rig.factory.borrow().snapshot_settings(&rig.config);
            let plan = reload_to(
                &rig.spec,
                Swap::StopFirst {
                    previous: Box::new(rig.spec.clone()),
                    settings: Box::new(settings),
                    topology: TopologySlot::default(),
                },
            );
            let status = rig
                .registry
                .send_reload_workflow("w", plan)
                .expect("sent")
                .await
                .expect("answered")
                .expect("the new definition builds");
            assert_eq!(status.state, WorkflowRunState::Running);
            assert_eq!(status.runs, 2);
            assert_eq!(
                rig.builds.load(Ordering::SeqCst),
                2,
                "the supervisor built the new definition"
            );
            rig.cancel.cancel();
        };
        let (result, ()) = tokio::join!(supervisor, driver);
        result.expect("the supervisor exits cleanly");
    }

    /// A definition that does not build restarts the previous one: the reload fails, the
    /// workflow does not, and no `Failed` state is published.
    #[tokio::test(start_paused = true)]
    async fn a_stop_first_build_failure_restarts_the_previous_definition() {
        let (rig, channels) = rig(Duration::ZERO, None);
        let initial = rig.factory.borrow_mut().build(&rig.spec).expect("builds");
        let supervisor = run_supervised(
            initial,
            &rig.spec,
            rig.cancel.clone(),
            None,
            None,
            &rig.factory,
            Some(channels),
        );
        let driver = async {
            until(&rig.registry, WorkflowRunState::Running).await;
            let mut broken = rig.spec.clone();
            broken.sources[0].connector = "missing".to_string();
            let settings = rig.factory.borrow().snapshot_settings(&rig.config);
            let plan = reload_to(
                &broken,
                Swap::StopFirst {
                    previous: Box::new(rig.spec.clone()),
                    settings: Box::new(settings),
                    topology: TopologySlot::default(),
                },
            );
            let err = rig
                .registry
                .send_reload_workflow("w", plan)
                .expect("sent")
                .await
                .expect("answered")
                .expect_err("the broken definition is refused");
            assert!(
                err.contains("restarted from its previous definition"),
                "the reply says what happened to the workflow: {err}"
            );
            until(&rig.registry, WorkflowRunState::Running).await;
            let status = rig.registry.get("w").expect("registered");
            assert_eq!(status.runs, 2, "the previous definition runs again");
            assert!(status.error.is_none(), "the workflow itself did not fail");
            assert_eq!(
                rig.builds.load(Ordering::SeqCst),
                2,
                "the previous definition was rebuilt through the factory"
            );
            rig.cancel.cancel();
        };
        let (result, ()) = tokio::join!(supervisor, driver);
        result.expect("the supervisor exits cleanly");
    }

    /// The old runner failing while it is being swapped out is the old instance's failure: the
    /// new instance still runs and the reload is answered `Ok`. The runner errors for real: a
    /// queued seek makes its start fail once the source gives up rewinding.
    #[tokio::test(start_paused = true)]
    async fn an_old_runner_error_during_a_swap_does_not_fail_the_workflow() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = seeded_state(dir.path()).await;
        state
            .reset_workflow("w", &["src".to_string()], &[], None, None, true)
            .await
            .expect("queue a seek");
        let (rig, channels) = rig(Duration::ZERO, Some(Arc::clone(&state)));
        let release = Arc::new(tokio::sync::Notify::new());
        let failed = Arc::new(AtomicBool::new(false));
        let doomed = handbuilt_with(
            Idle {
                delay: Duration::ZERO,
                gate: None,
                entered: None,
                failing_seek: Some((Arc::clone(&release), Arc::clone(&failed))),
            },
            Discard::default(),
        );
        let supervisor = run_supervised(
            doomed,
            &rig.spec,
            rig.cancel.clone(),
            None,
            Some(state),
            &rig.factory,
            Some(channels),
        );
        let driver = async {
            until(&rig.registry, WorkflowRunState::Running).await;
            let plan = reload_to(
                &rig.spec,
                Swap::Prebuilt(Box::new(handbuilt(Discard::default()))),
            );
            let reply = rig.registry.send_reload_workflow("w", plan).expect("sent");
            // The old run is stuck rewinding its source; let it fail now that it was told to
            // stop.
            release.notify_one();
            let status = reply
                .await
                .expect("answered")
                .expect("the reload succeeds whatever the old runner did");
            assert!(failed.load(Ordering::SeqCst), "the old run did error");
            assert_eq!(status.state, WorkflowRunState::Running);
            assert_eq!(status.runs, 2);
            assert!(status.error.is_none(), "{status:?}");
            rig.cancel.cancel();
        };
        let (result, ()) = tokio::join!(supervisor, driver);
        result.expect("the supervisor exits cleanly");
    }

    /// A reload sent to a stopped workflow still reaches the published status: the control
    /// plane reads its name, and whether it can be rebuilt, from there.
    #[tokio::test(start_paused = true)]
    async fn a_reload_of_a_stopped_workflow_is_published_in_its_status() {
        let (rig, channels) = rig(Duration::ZERO, None);
        let initial = rig.factory.borrow_mut().build(&rig.spec).expect("builds");
        let supervisor = run_supervised(
            initial,
            &rig.spec,
            rig.cancel.clone(),
            None,
            None,
            &rig.factory,
            Some(channels),
        );
        let driver = async {
            until(&rig.registry, WorkflowRunState::Running).await;
            rig.registry
                .command("w", WorkflowCommand::Stop)
                .await
                .expect("stop");
            until(&rig.registry, WorkflowRunState::Stopped).await;
            assert_eq!(rig.registry.get("w").expect("registered").name, None);
            let mut renamed = rig.spec.clone();
            renamed.name = Some("renamed".to_string());
            let plan = reload_to(
                &renamed,
                Swap::Prebuilt(Box::new(handbuilt(Discard::default()))),
            );
            rig.registry
                .send_reload_workflow("w", plan)
                .expect("sent")
                .await
                .expect("answered")
                .expect("a stopped workflow takes the new definition");
            let status = rig.registry.get("w").expect("registered");
            assert_eq!(status.name.as_deref(), Some("renamed"));
            assert_eq!(status.state, WorkflowRunState::Stopped);
            assert_eq!(
                status.restartable,
                rebuild_blocker(&renamed).is_none(),
                "{status:?}"
            );
            rig.cancel.cancel();
        };
        let (result, ()) = tokio::join!(supervisor, driver);
        result.expect("the supervisor exits cleanly");
    }

    /// Two checkpoints (10 and 25 items) and a current cursor at 25.
    async fn seeded_state(dir: &std::path::Path) -> Arc<RedbStateClient> {
        use crate::service::SourceCursorMeta;
        let client = Arc::new(RedbStateClient::open(&dir.join("state.redb")).expect("open redb"));
        let first = SourceCursorMeta {
            items_processed: 10,
            last_batch_at_ms: 1_000,
        };
        let second = SourceCursorMeta {
            items_processed: 25,
            last_batch_at_ms: 2_000,
        };
        client
            .save_checkpoint("w", 1_000, &[("src", first, None)], &[])
            .await
            .expect("checkpoint 1");
        client
            .save_checkpoint("w", 2_000, &[("src", second, None)], &[])
            .await
            .expect("checkpoint 2");
        client
            .save_source_cursor("w", "src", second)
            .await
            .expect("current cursor");
        client
    }

    fn rewind_to_first_checkpoint() -> CursorResetRequest {
        CursorResetRequest {
            source: None,
            to_unix_ms: Some(1_000),
            timestamp: None,
            items_processed: None,
            reset_priors: None,
        }
    }

    fn assert_rewound(report: &CursorResetReport) {
        assert_eq!(report.cursors[0].items_processed, 10, "{report:?}");
        assert_eq!(report.seeks.len(), 1, "{report:?}");
        assert_eq!(report.seeks[0].source, "src");
        assert_eq!(report.seeks[0].state, SeekState::Pending);
    }

    /// The restarted runner takes the queued seek: `Idle` cannot rewind, so it is settled as
    /// unsupported, with the checkpoint's cursor in place.
    async fn assert_seek_settled(registry: &LifecycleRegistry) {
        let mut cursors = registry.cursors("w").await.expect("cursors");
        for _ in 0..1000 {
            if cursors
                .seeks
                .first()
                .is_some_and(|s| s.state != SeekState::Pending)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            cursors = registry.cursors("w").await.expect("cursors");
        }
        assert_eq!(cursors.cursors[0].items_processed, 10, "{cursors:?}");
        assert_eq!(cursors.seeks.len(), 1, "{cursors:?}");
        assert_eq!(
            cursors.seeks[0].state,
            SeekState::Unsupported,
            "{cursors:?}"
        );
    }

    /// After a reset: the reply shows the rewound cursor and a pending seek, the workflow
    /// comes back for a second run, and that run takes the seek.
    async fn assert_restarted_and_rewound(rig: &Rig, report: &CursorResetReport) {
        assert_rewound(report);
        until(&rig.registry, WorkflowRunState::Running).await;
        assert_eq!(runs(&rig.registry), 2, "the workflow was restarted once");
        assert_seek_settled(&rig.registry).await;
    }

    /// Reset the cursors of a workflow in the state `before` leaves it in, and expect the
    /// supervisor to restart it, apply the reset while no runner exists, and start the
    /// runner that takes the seek.
    async fn reset_and_restart(
        delay: Duration,
        before: impl AsyncFnOnce(&Rig) -> WorkflowRunState,
    ) {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = seeded_state(dir.path()).await;
        let (rig, channels) = rig(delay, Some(Arc::clone(&state)));
        let initial = rig.factory.borrow_mut().build(&rig.spec).expect("builds");
        let supervisor = run_supervised(
            initial,
            &rig.spec,
            rig.cancel.clone(),
            None,
            Some(state),
            &rig.factory,
            Some(channels),
        );
        let driver = async {
            until(&rig.registry, WorkflowRunState::Running).await;
            let was = before(&rig).await;
            assert_eq!(rig.registry.state_of("w"), Some(was));
            let report = rig
                .registry
                .reset_cursors("w", rewind_to_first_checkpoint())
                .await
                .expect("reset");
            assert_restarted_and_rewound(&rig, &report).await;
            rig.cancel.cancel();
        };
        let (result, ()) = tokio::join!(supervisor, driver);
        result.expect("the supervisor exits cleanly");
    }

    #[tokio::test(start_paused = true)]
    async fn a_cursor_reset_restarts_a_running_workflow() {
        reset_and_restart(Duration::ZERO, async |_rig: &Rig| WorkflowRunState::Running).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_cursor_reset_restarts_a_paused_workflow() {
        reset_and_restart(Duration::ZERO, async |rig: &Rig| {
            rig.registry
                .command("w", WorkflowCommand::Pause)
                .await
                .expect("pause");
            until(&rig.registry, WorkflowRunState::Paused).await;
            WorkflowRunState::Paused
        })
        .await;
    }

    /// A runner busy in a slow pass has not reached its pause point: the reset still takes it.
    #[tokio::test(start_paused = true)]
    async fn a_cursor_reset_restarts_a_workflow_that_is_still_pausing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = seeded_state(dir.path()).await;
        let (rig, channels) = rig(Duration::ZERO, Some(Arc::clone(&state)));
        // The first runner's source never answers, so it cannot reach its pause point.
        let blocked = Arc::new(tokio::sync::Notify::new());
        let entered = Arc::new(AtomicBool::new(false));
        let initial = handbuilt_with(
            Idle {
                delay: Duration::ZERO,
                gate: Some(Arc::clone(&blocked)),
                entered: Some(Arc::clone(&entered)),
                failing_seek: None,
            },
            Discard::default(),
        );
        let supervisor = run_supervised(
            initial,
            &rig.spec,
            rig.cancel.clone(),
            None,
            Some(state),
            &rig.factory,
            Some(channels),
        );
        let driver = async {
            until(&rig.registry, WorkflowRunState::Running).await;
            // Past the first pause point, the pass is stuck in the source.
            while !entered.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            // `command` answers only once the workflow is paused, which it never is here.
            let pause = rig.registry.command("w", WorkflowCommand::Pause);
            let reset = async {
                until(&rig.registry, WorkflowRunState::Pausing).await;
                rig.registry
                    .reset_cursors("w", rewind_to_first_checkpoint())
                    .await
                    .expect("reset")
            };
            let (_pause_outcome, report) = tokio::join!(pause, reset);
            assert_restarted_and_rewound(&rig, &report).await;
            rig.cancel.cancel();
        };
        let both = async { tokio::join!(supervisor, driver) };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(120), both)
            .await
            .expect("a runner stuck in its source is still stopped by the reset");
        result.expect("the supervisor exits cleanly");
    }

    /// A stopped workflow has no runner: the reset is applied where it stands, and it stays
    /// stopped. Its seeks wait for the next start.
    #[tokio::test(start_paused = true)]
    async fn a_cursor_reset_of_a_stopped_workflow_leaves_it_stopped() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = seeded_state(dir.path()).await;
        let (rig, channels) = rig(Duration::ZERO, Some(Arc::clone(&state)));
        let initial = rig.factory.borrow_mut().build(&rig.spec).expect("builds");
        let supervisor = run_supervised(
            initial,
            &rig.spec,
            rig.cancel.clone(),
            None,
            Some(state),
            &rig.factory,
            Some(channels),
        );
        let driver = async {
            until(&rig.registry, WorkflowRunState::Running).await;
            rig.registry
                .command("w", WorkflowCommand::Stop)
                .await
                .expect("stop");
            until(&rig.registry, WorkflowRunState::Stopped).await;
            let report = rig
                .registry
                .reset_cursors("w", rewind_to_first_checkpoint())
                .await
                .expect("reset");
            assert_rewound(&report);
            assert_eq!(rig.registry.state_of("w"), Some(WorkflowRunState::Stopped));
            assert_eq!(runs(&rig.registry), 1);
            let cursors = rig.registry.cursors("w").await.expect("cursors");
            assert_eq!(cursors.seeks[0].state, SeekState::Pending, "{cursors:?}");
            rig.cancel.cancel();
        };
        let (result, ()) = tokio::join!(supervisor, driver);
        result.expect("the supervisor exits cleanly");
    }

    /// A workflow whose supervisor has returned has no runner either: the registry applies
    /// the reset itself.
    #[tokio::test(start_paused = true)]
    async fn a_cursor_reset_after_the_supervisor_returned_applies_directly() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = seeded_state(dir.path()).await;
        let (rig, channels) = rig(Duration::ZERO, Some(Arc::clone(&state)));
        let initial = rig.factory.borrow_mut().build(&rig.spec).expect("builds");
        let supervisor = run_supervised(
            initial,
            &rig.spec,
            rig.cancel.clone(),
            None,
            Some(state),
            &rig.factory,
            Some(channels),
        );
        let driver = async {
            until(&rig.registry, WorkflowRunState::Running).await;
            rig.cancel.cancel();
            for _ in 0..1000 {
                if !rig.registry.is_supervised("w") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(!rig.registry.is_supervised("w"), "the supervisor returned");
            let report = rig
                .registry
                .reset_cursors("w", rewind_to_first_checkpoint())
                .await
                .expect("reset without a supervisor");
            assert_rewound(&report);
        };
        let (result, ()) = tokio::join!(supervisor, driver);
        result.expect("the supervisor exits cleanly");
    }

    /// A second reset while one waits for the runner is refused, not queued.
    #[tokio::test(start_paused = true)]
    async fn a_second_cursor_reset_while_one_is_pending_is_a_conflict() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = seeded_state(dir.path()).await;
        let (rig, channels) = rig(Duration::from_secs(1), Some(Arc::clone(&state)));
        // The sink's slow finish keeps the first reset waiting for the runner to stop.
        let initial = handbuilt(Discard {
            finish_delay: Duration::from_millis(50),
            ..Discard::default()
        });
        let supervisor = run_supervised(
            initial,
            &rig.spec,
            rig.cancel.clone(),
            None,
            Some(state),
            &rig.factory,
            Some(channels),
        );
        let driver = async {
            until(&rig.registry, WorkflowRunState::Running).await;
            let first = rig
                .registry
                .reset_cursors("w", rewind_to_first_checkpoint());
            let second = rig
                .registry
                .reset_cursors("w", rewind_to_first_checkpoint());
            let (first, second) = tokio::join!(first, second);
            let outcomes = [first, second];
            assert!(outcomes.iter().any(Result::is_ok), "one reset is applied");
            assert!(
                outcomes
                    .iter()
                    .any(|r| matches!(r, Err(LifecycleError::Conflict(_)))),
                "the other is refused: {outcomes:?}"
            );
            rig.cancel.cancel();
        };
        let (result, ()) = tokio::join!(supervisor, driver);
        result.expect("the supervisor exits cleanly");
    }

    fn backfill_with(out: Option<&str>) -> BackfillRequest {
        BackfillRequest {
            start_date: None,
            end_date: None,
            time_field: None,
            params: out
                .map(|v| ("OUT".to_string(), v.to_string()))
                .into_iter()
                .collect(),
            reset_state: false,
        }
    }

    /// A backfill with its own sink target runs beside the live runner: the live workflow is
    /// not restarted, its status shows the backfill while it runs, and a second backfill is
    /// refused until the first ends.
    #[tokio::test(start_paused = true)]
    async fn a_backfill_runs_beside_the_live_runner() {
        let (rig, channels) = rig(Duration::from_secs(1), None);
        let initial = rig.factory.borrow_mut().build(&rig.spec).expect("builds");
        let supervisor = run_supervised(
            initial,
            &rig.spec,
            rig.cancel.clone(),
            None,
            None,
            &rig.factory,
            Some(channels),
        );
        let driver = async {
            until(&rig.registry, WorkflowRunState::Running).await;
            let backfill = rig.registry.backfill("w", backfill_with(Some("bf")));
            let checks = async {
                for _ in 0..1000 {
                    if rig.registry.get("w").is_some_and(|s| s.backfill.is_some()) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                let status = rig.registry.get("w").expect("registered");
                assert!(status.backfill.is_some(), "the status shows the backfill");
                assert_eq!(status.state, WorkflowRunState::Running);
                let err = rig
                    .registry
                    .backfill("w", backfill_with(Some("bf2")))
                    .await
                    .expect_err("one backfill at a time");
                assert!(
                    matches!(&err, LifecycleError::Conflict(m) if m.contains("already running")),
                    "{err:?}"
                );
            };
            let (report, ()) = tokio::join!(backfill, checks);
            let report = report.expect("the backfill completes");
            assert_eq!(report.workflow, "w");
            let status = rig.registry.get("w").expect("registered");
            assert!(status.backfill.is_none(), "the status clears at the end");
            assert_eq!(status.runs, 1, "the live runner was never restarted");
            assert_eq!(status.state, WorkflowRunState::Running);
            rig.cancel.cancel();
        };
        let (result, ()) = tokio::join!(supervisor, driver);
        result.expect("the supervisor exits cleanly");
    }

    /// Without a `--param` the backfill would open the live sink's own target.
    #[tokio::test(start_paused = true)]
    async fn an_unparameterized_backfill_is_refused_for_sharing_the_live_sink() {
        let (rig, channels) = rig(Duration::ZERO, None);
        let initial = rig.factory.borrow_mut().build(&rig.spec).expect("builds");
        let supervisor = run_supervised(
            initial,
            &rig.spec,
            rig.cancel.clone(),
            None,
            None,
            &rig.factory,
            Some(channels),
        );
        let driver = async {
            until(&rig.registry, WorkflowRunState::Running).await;
            let err = rig
                .registry
                .backfill("w", backfill_with(None))
                .await
                .expect_err("the sink target is shared");
            let LifecycleError::Conflict(message) = &err else {
                panic!("expected a conflict, got {err:?}");
            };
            assert!(message.contains("sink 'out'"), "{message}");
            assert!(
                message.contains("--param"),
                "the message tells the fix: {message}"
            );
            assert_eq!(runs(&rig.registry), 1);
            rig.cancel.cancel();
        };
        let (result, ()) = tokio::join!(supervisor, driver);
        result.expect("the supervisor exits cleanly");
    }

    /// The backfill instance has its own workflow and node ids, no queue, no inspector and no
    /// lineage: nothing of the live workflow's state, metrics or checkpoints applies to it.
    #[test]
    fn a_backfill_is_built_under_its_own_state_namespace() {
        let (rig, _channels) = rig(Duration::ZERO, None);
        let overrides = std::collections::HashMap::from([("OUT".to_string(), "bf".to_string())]);
        let declared = crate::service::ServiceConfig::from_kdl_with_overrides(IDLE_KDL, &overrides)
            .expect("overridden config parses")
            .workflows
            .remove(0);
        let request = BackfillRequest {
            reset_state: true,
            ..backfill_with(Some("bf"))
        };
        let prepared = prepare_backfill(Some(&rig.spec), &declared, &request, &rig.factory, &None)
            .expect("a backfill with its own sink target prepares");
        assert_eq!(prepared.workflow, "w", "reports name the declared workflow");
        assert_eq!(prepared.built.workflow_id, "backfill/w");
        assert!(prepared.built.inspector.is_none());
        assert!(prepared.built.lineage.is_none());
        assert!(
            prepared
                .built
                .nodes
                .iter()
                .all(|n| n.id.ends_with("#backfill")),
            "every node carries the backfill suffix"
        );
        // The live definition is untouched and still builds under its own ids.
        let live = rig
            .factory
            .borrow_mut()
            .build(&rig.spec)
            .expect("live builds");
        assert_eq!(live.workflow_id, "w");
        assert!(live.nodes.iter().all(|n| !n.id.contains('#')));
    }

    /// A stop-first swap leaves the new definition's topology for the caller: the supervisor
    /// built the instance, so only it can say what nodes it has.
    #[tokio::test(start_paused = true)]
    async fn a_stop_first_reload_reports_the_new_definitions_topology() {
        let (rig, channels) = rig(Duration::ZERO, None);
        let initial = rig.factory.borrow_mut().build(&rig.spec).expect("builds");
        let supervisor = run_supervised(
            initial,
            &rig.spec,
            rig.cancel.clone(),
            None,
            None,
            &rig.factory,
            Some(channels),
        );
        let driver = async {
            until(&rig.registry, WorkflowRunState::Running).await;
            let mut renamed = rig.spec.clone();
            renamed.sinks[0].id = "out_renamed".to_string();
            renamed.links[0].to = "out_renamed".to_string();
            let topology = TopologySlot::default();
            let plan = reload_to(
                &renamed,
                Swap::StopFirst {
                    previous: Box::new(rig.spec.clone()),
                    settings: Box::new(rig.factory.borrow().snapshot_settings(&rig.config)),
                    topology: Arc::clone(&topology),
                },
            );
            rig.registry
                .send_reload_workflow("w", plan)
                .expect("sent")
                .await
                .expect("answered")
                .expect("the renamed definition builds");
            let reported = topology
                .lock()
                .expect("slot")
                .take()
                .expect("the supervisor left a topology");
            let ids: Vec<&str> = reported.nodes.iter().map(|n| n.id.as_str()).collect();
            assert!(ids.contains(&"out_renamed"), "{ids:?}");
            assert!(!ids.contains(&"out"), "{ids:?}");
            rig.cancel.cancel();
        };
        let (result, ()) = tokio::join!(supervisor, driver);
        result.expect("the supervisor exits cleanly");
    }
}
