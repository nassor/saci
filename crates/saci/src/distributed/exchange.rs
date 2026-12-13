//! Direct peer-to-peer distributed shuffle / exchange layer.
//!
//! [`ExchangeRouter`] partitions Arrow [`RecordBatch`]es across the cluster's
//! voter ring using [`partition_batch`] (`Hash`, `RoundRobin`, `Broadcast`,
//! `Gather`). A slice this node owns goes straight into a local
//! [`ExchangeInbox`]; a slice another node owns is encoded, chunked by
//! [`split_batch_for_frame`] and queued in a per-target outbox that
//! [`ExchangeRouter::flush_outbox`] sends over pooled TCP, bypassing Raft and
//! its 1 MiB [`MAX_LOG_ENTRY_BYTES`](super::MAX_LOG_ENTRY_BYTES) cap.
//!
//! ## Delivery
//!
//! Delivery is at-least-once while sender and receiver stay up. An outbox
//! entry leaves the queue only once the peer acknowledged it; a failed send
//! keeps the entry at the head of its target's queue and backs that target off
//! from 50 ms, doubling to a 5 s cap. Each target's queue is sent strictly in
//! order, and every envelope carries a sequence number that increases per
//! sender. A receiver keeps the highest sequence it accepted per
//! `(sender, sender_epoch, workflow)`, so a retried envelope whose first copy
//! landed is dropped; a membership change between a lost acknowledgement and
//! its retry re-partitions the batch under a new sequence, so those rows can
//! arrive twice. Rows a receiver acknowledged sit in its memory and are lost
//! if that node crashes.
//!
//! ## Ring agreement
//!
//! Every envelope carries the sender's ring hash, FNV-1a over the sorted
//! member ids. A receiver refuses an envelope whose hash differs from its own,
//! so a slice partitioned under an old ring is never accepted by a node that
//! partitions under a new one. When the ring changes, `flush_outbox` first
//! re-partitions every queued entry under the new ring. The sender's own
//! membership is not checked, so a node removed from the ring re-partitions
//! its outbox under the survivors' ring and still delivers it.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use async_trait::async_trait;
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::error::{SaciError, SaciResult};
use crate::partition::{PartitionMode, partition_batch};

/// Default soft chunk limit (4 MiB) per TCP exchange frame when splitting
/// oversized batches for direct peer-to-peer streaming.
///
/// Well above Raft's 1 MiB `MAX_LOG_ENTRY_BYTES` cap and well below the 16 MiB
/// TCP transport `MAX_FRAME_BYTES` ceiling.
pub const DEFAULT_EXCHANGE_CHUNK_BYTES: usize = 4 * 1024 * 1024;

/// Default byte capacity of one [`ExchangeInbox`], measured as the IPC size of
/// envelopes from peers and the in-memory size of batches pushed locally.
///
/// A peer whose envelope would take an inbox past this gets an error and
/// retries from its outbox, which is how backpressure reaches the sender.
pub const DEFAULT_INBOX_BYTES: usize = 256 * 1024 * 1024;

/// Most inboxes one router creates for envelopes arriving from peers.
///
/// Bounds the number of inboxes a peer can create; each holds up to
/// [`DEFAULT_INBOX_BYTES`].
pub const MAX_INBOXES: usize = 4096;

/// Largest Arrow IPC payload one peer frame carries: the transport's 16 MiB
/// frame limit times 3/4 for the base64 encoding, less room for the envelope.
///
/// A single row that encodes larger than this cannot be sent, and routing a
/// batch that holds one fails before any of it is delivered or queued.
pub const MAX_EXCHANGE_IPC_BYTES: usize = 12 * 1024 * 1024 - 64 * 1024;

/// First retry delay for a target whose send failed.
const BACKOFF_START: Duration = Duration::from_millis(50);

/// Longest retry delay for a target whose sends keep failing.
const BACKOFF_CAP: Duration = Duration::from_secs(5);

/// Identifies one logical shuffle stream on a node.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ExchangeKey {
    /// Workflow identifier.
    pub workflow_id: String,
    /// Operator or link stage identifier.
    pub stage_id: String,
    /// Component name carried by the stream.
    pub component: String,
}

impl ExchangeKey {
    /// Construct an [`ExchangeKey`].
    pub fn new(
        workflow_id: impl Into<String>,
        stage_id: impl Into<String>,
        component: impl Into<String>,
    ) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            stage_id: stage_id.into(),
            component: component.into(),
        }
    }
}

mod ipc_bytes_serde {
    use std::sync::Arc;

    use base64::Engine as _;
    use base64::display::Base64Display;
    use base64::engine::general_purpose::STANDARD;
    use serde::{Deserializer, Serializer};

    /// Writes the base64 text straight into the serializer's output, with no
    /// intermediate `String`.
    pub(super) fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(&Base64Display::new(bytes, &STANDARD))
    }

    struct Base64Visitor;

    impl serde::de::Visitor<'_> for Base64Visitor {
        type Value = Arc<Vec<u8>>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a base64 string")
        }

        fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<Self::Value, E> {
            STANDARD.decode(text).map(Arc::new).map_err(E::custom)
        }
    }

    /// Decodes the base64 text the deserializer hands over, borrowed where the
    /// input allows, without first copying it into a `String`.
    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Arc<Vec<u8>>, D::Error> {
        d.deserialize_str(Base64Visitor)
    }
}

/// Wire payload for one exchanged Arrow IPC slice sent between peers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeEnvelope {
    /// Target workflow identifier.
    pub workflow_id: String,
    /// Target exchange stage or link identifier.
    pub stage_id: String,
    /// Component name inside the workflow.
    pub component: String,
    /// Originating Raft node ID.
    pub source_node_id: u64,
    /// Random id of the sending router, fixed for its lifetime, so a restarted
    /// sender's sequence numbers do not collide with the ones it sent before.
    pub sender_epoch: u64,
    /// Hash of the member ring the slice was partitioned under.
    pub ring_hash: u64,
    /// Per-sender, strictly increasing per workflow; the receiver drops any
    /// value it has already accepted.
    pub sequence: u64,
    /// Arrow IPC stream bytes, base64-encoded in the JSON frame. Shared with
    /// the outbox entry they were sent from, so a send copies no payload.
    #[serde(with = "ipc_bytes_serde")]
    pub ipc_bytes: Arc<Vec<u8>>,
}

/// Cumulative counters for an [`ExchangeRouter`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExchangeStatsSnapshot {
    /// Remote batches sent over the network.
    pub batches_sent: u64,
    /// Remote rows sent over the network.
    pub rows_sent: u64,
    /// Remote Arrow IPC bytes sent over the network.
    pub bytes_sent: u64,
    /// Remote batches ingested from peers.
    pub batches_received: u64,
    /// Remote rows ingested from peers.
    pub rows_received: u64,
    /// Remote Arrow IPC bytes ingested from peers.
    pub bytes_received: u64,
    /// Local short-circuit batches delivered without serialization.
    pub local_batches: u64,
    /// Local short-circuit rows delivered without serialization.
    pub local_rows: u64,
    /// Envelopes acknowledged but dropped because their sequence had already
    /// been accepted.
    pub duplicates_dropped: u64,
    /// Envelopes currently queued for peers, across every workflow.
    pub outbox_entries: u64,
}

#[derive(Default)]
struct ExchangeStats {
    batches_sent: AtomicU64,
    rows_sent: AtomicU64,
    bytes_sent: AtomicU64,
    batches_received: AtomicU64,
    rows_received: AtomicU64,
    bytes_received: AtomicU64,
    local_batches: AtomicU64,
    local_rows: AtomicU64,
    duplicates_dropped: AtomicU64,
}

#[derive(Default)]
struct InboxQueue {
    batches: VecDeque<RecordBatch>,
    bytes: usize,
}

/// Byte-bounded in-memory queue for incoming partitioned [`RecordBatch`]es on a
/// single `(workflow_id, stage_id, component)` stream.
pub struct ExchangeInbox {
    queue: Mutex<InboxQueue>,
    capacity_bytes: usize,
}

impl Default for ExchangeInbox {
    fn default() -> Self {
        Self::new(DEFAULT_INBOX_BYTES)
    }
}

impl ExchangeInbox {
    /// Create an inbox holding at most `capacity_bytes` of queued batches.
    #[must_use]
    pub fn new(capacity_bytes: usize) -> Self {
        Self {
            queue: Mutex::new(InboxQueue::default()),
            capacity_bytes: capacity_bytes.max(1),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, InboxQueue> {
        self.queue.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Push `batch` unless it would take a non-empty inbox past its byte
    /// capacity. An empty inbox always admits one batch, so a batch larger
    /// than the capacity cannot wedge the stream.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Generic`] when the inbox is full.
    pub fn try_push(&self, batch: RecordBatch) -> SaciResult<()> {
        let charge = batch.get_array_memory_size();
        self.try_push_all(vec![batch], charge)
    }

    /// Push every batch in `batches`, charging `charge` bytes against the
    /// capacity once, or push none of them when the charge would take a
    /// non-empty inbox past its capacity.
    fn try_push_all(&self, batches: Vec<RecordBatch>, charge: usize) -> SaciResult<()> {
        let mut queue = self.lock();
        if !queue.batches.is_empty() && queue.bytes + charge > self.capacity_bytes {
            return Err(SaciError::generic(format!(
                "exchange inbox full ({} of {} bytes queued): backpressure applied",
                queue.bytes, self.capacity_bytes
            )));
        }
        let before = queue.batches.len();
        queue
            .batches
            .extend(batches.into_iter().filter(|b| b.num_rows() > 0));
        if queue.batches.len() > before {
            queue.bytes += charge;
        }
        Ok(())
    }

    /// Push a slice this node partitioned for itself. Unbounded: the producer
    /// and the consumer are the same loop, which drains it every pass.
    fn push_local(&self, batch: RecordBatch) {
        if batch.num_rows() == 0 {
            return;
        }
        let mut queue = self.lock();
        queue.bytes += batch.get_array_memory_size();
        queue.batches.push_back(batch);
    }

    /// Drain all currently queued [`RecordBatch`]es without blocking.
    #[must_use]
    pub fn drain(&self) -> Vec<RecordBatch> {
        let mut queue = self.lock();
        queue.bytes = 0;
        queue.batches.drain(..).collect()
    }

    /// Total rows currently queued in this inbox.
    #[must_use]
    pub fn pending_rows(&self) -> usize {
        self.lock().batches.iter().map(RecordBatch::num_rows).sum()
    }

    /// Bytes charged for the batches currently queued in this inbox.
    #[must_use]
    pub fn queued_bytes(&self) -> usize {
        self.lock().bytes
    }
}

/// Outbound transport abstraction for shipping [`ExchangeEnvelope`] frames to
/// remote peers.
#[async_trait]
pub trait ExchangePeerSender: Send + Sync {
    /// Deliver `env` to `target_node_id` at `target_addr`, returning the number
    /// of rows acknowledged by the receiver.
    async fn send_exchange(
        &self,
        target_node_id: u64,
        target_addr: &str,
        env: ExchangeEnvelope,
    ) -> SaciResult<u32>;
}

/// Default TCP sender routing exchange frames through the pooled consensus/peer
/// TCP transport (`RpcEnvelope::ExchangeBatch`).
#[cfg(feature = "distributed-raft")]
#[derive(Debug, Default)]
pub struct TcpExchangeSender;

#[cfg(feature = "distributed-raft")]
#[async_trait]
impl ExchangePeerSender for TcpExchangeSender {
    async fn send_exchange(
        &self,
        _target_node_id: u64,
        target_addr: &str,
        env: ExchangeEnvelope,
    ) -> SaciResult<u32> {
        crate::distributed::consensus::transport::send_exchange_batch(target_addr, env).await
    }
}

/// In-process mesh connecting multiple [`ExchangeRouter`] instances directly in
/// memory for deterministic multi-node tests without sockets.
#[derive(Default)]
pub struct InMemoryExchangeMesh {
    routers: RwLock<HashMap<u64, Arc<ExchangeRouter>>>,
}

impl InMemoryExchangeMesh {
    /// Create a new empty in-memory exchange mesh.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Create and register a router for `node_id` in this mesh.
    pub fn add_router(
        self: &Arc<Self>,
        node_id: u64,
        members: BTreeMap<u64, String>,
    ) -> Arc<ExchangeRouter> {
        let sender: Arc<dyn ExchangePeerSender> = Arc::clone(self) as Arc<dyn ExchangePeerSender>;
        self.add_router_with_sender(node_id, members, sender)
    }

    /// Create and register a router for `node_id` that sends through `sender`
    /// while still receiving through this mesh.
    pub fn add_router_with_sender(
        &self,
        node_id: u64,
        members: BTreeMap<u64, String>,
        sender: Arc<dyn ExchangePeerSender>,
    ) -> Arc<ExchangeRouter> {
        let router = Arc::new(ExchangeRouter::with_sender(node_id, members, sender));
        self.routers
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(node_id, Arc::clone(&router));
        router
    }

    /// Register an already built `router`, such as one with a smaller inbox,
    /// to receive through this mesh.
    #[cfg(all(test, feature = "service-cluster"))]
    pub(crate) fn insert(&self, router: Arc<ExchangeRouter>) {
        self.routers
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(router.node_id, router);
    }
}

#[async_trait]
impl ExchangePeerSender for InMemoryExchangeMesh {
    async fn send_exchange(
        &self,
        target_node_id: u64,
        _target_addr: &str,
        env: ExchangeEnvelope,
    ) -> SaciResult<u32> {
        let target = self
            .routers
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&target_node_id)
            .cloned()
            .ok_or_else(|| {
                SaciError::generic(format!(
                    "InMemoryExchangeMesh: unknown target node {target_node_id}"
                ))
            })?;
        target.ingest_envelope(env)
    }
}

/// Test sender that fails the first `fail_first` sends per target, and every
/// send while marked down, before delegating to `inner`.
#[cfg(test)]
pub(crate) struct FlakySender {
    inner: Arc<dyn ExchangePeerSender>,
    fail_first: usize,
    attempts: Mutex<HashMap<u64, usize>>,
    down: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
impl FlakySender {
    pub(crate) fn new(inner: Arc<dyn ExchangePeerSender>, fail_first: usize) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fail_first,
            attempts: Mutex::new(HashMap::new()),
            down: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Make every send fail while `down`, holding a peer unreachable.
    pub(crate) fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }

    pub(crate) fn attempts(&self, target: u64) -> usize {
        self.attempts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&target)
            .copied()
            .unwrap_or(0)
    }
}

#[cfg(test)]
#[async_trait]
impl ExchangePeerSender for FlakySender {
    async fn send_exchange(
        &self,
        target_node_id: u64,
        target_addr: &str,
        env: ExchangeEnvelope,
    ) -> SaciResult<u32> {
        let attempt = {
            let mut attempts = self.attempts.lock().unwrap_or_else(|e| e.into_inner());
            let n = attempts.entry(target_node_id).or_default();
            *n += 1;
            *n
        };
        if self.down.load(Ordering::SeqCst) || attempt <= self.fail_first {
            return Err(SaciError::generic(format!(
                "flaky sender refused attempt {attempt} to node {target_node_id}"
            )));
        }
        self.inner
            .send_exchange(target_node_id, target_addr, env)
            .await
    }
}

/// Test capture of every log line formatted while its guard lives, on this
/// thread only.
#[cfg(all(test, feature = "tracing"))]
pub(crate) struct LogCapture(Arc<Mutex<Vec<u8>>>);

#[cfg(all(test, feature = "tracing"))]
impl LogCapture {
    /// Install the capturing subscriber as this thread's default.
    pub(crate) fn install() -> (Self, tracing::subscriber::DefaultGuard) {
        struct Writer(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Writer {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let buf = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&buf);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || Writer(Arc::clone(&sink)))
            .finish();
        (Self(buf), tracing::subscriber::set_default(subscriber))
    }

    /// Every captured line holding `level` (`"WARN"`, `"ERROR"`) and the
    /// `saci::cluster` target.
    pub(crate) fn cluster_lines(&self, level: &str) -> Vec<String> {
        String::from_utf8_lossy(&self.0.lock().unwrap_or_else(|e| e.into_inner()))
            .lines()
            .filter(|l| l.contains(level) && l.contains(crate::distributed::CLUSTER_LOG_TARGET))
            .map(str::to_string)
            .collect()
    }
}

/// Test sender that delivers through `inner` and then reports a failure for
/// the first send per target, as when the acknowledgement is lost.
#[cfg(test)]
pub(crate) struct LostAckSender {
    inner: Arc<dyn ExchangePeerSender>,
    lost: Mutex<HashSet<u64>>,
}

#[cfg(test)]
impl LostAckSender {
    pub(crate) fn new(inner: Arc<dyn ExchangePeerSender>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            lost: Mutex::new(HashSet::new()),
        })
    }
}

#[cfg(test)]
#[async_trait]
impl ExchangePeerSender for LostAckSender {
    async fn send_exchange(
        &self,
        target_node_id: u64,
        target_addr: &str,
        env: ExchangeEnvelope,
    ) -> SaciResult<u32> {
        let rows = self
            .inner
            .send_exchange(target_node_id, target_addr, env)
            .await?;
        if self
            .lost
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(target_node_id)
        {
            return Err(SaciError::generic(format!(
                "acknowledgement from node {target_node_id} lost"
            )));
        }
        Ok(rows)
    }
}

/// The member ring a router partitions over.
#[derive(Clone, Default)]
struct Ring {
    members: Vec<(u64, String)>,
    hash: u64,
    /// Set by [`ExchangeRouter::pin_members`]; a pinned ring ignores
    /// [`ExchangeRouter::set_members`].
    pinned: bool,
}

impl Ring {
    fn new(members: BTreeMap<u64, String>) -> Self {
        let hash = ring_hash(members.keys().copied());
        Self {
            members: members.into_iter().collect(),
            hash,
            pinned: false,
        }
    }

    fn contains(&self, node_id: u64) -> bool {
        self.members.iter().any(|(id, _)| *id == node_id)
    }

    fn addr(&self, node_id: u64) -> Option<&str> {
        self.members
            .iter()
            .find(|(id, _)| *id == node_id)
            .map(|(_, addr)| addr.as_str())
    }
}

/// FNV-1a over the little-endian bytes of `ids`, which arrive sorted.
fn ring_hash(ids: impl Iterator<Item = u64>) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = OFFSET;
    for id in ids {
        for byte in id.to_le_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(PRIME);
        }
    }
    hash
}

/// What a router knows about one workflow it runs.
#[derive(Default)]
struct WorkflowEntry {
    open: bool,
    link_stages: HashSet<String>,
}

/// One envelope waiting in the outbox for its target.
#[derive(Clone)]
struct OutboxEntry {
    key: ExchangeKey,
    mode: PartitionMode,
    batch: RecordBatch,
    ring_hash: u64,
    sequence: u64,
    ipc_bytes: Arc<Vec<u8>>,
}

/// One target's queue, sent strictly in order, and its retry state.
#[derive(Default)]
struct TargetQueue {
    entries: VecDeque<OutboxEntry>,
    next_attempt: Option<Instant>,
    backoff: Duration,
    failures: u32,
    /// A send to this target is under way, so no other flush starts one: the
    /// queue is sent strictly in order by one sender at a time.
    in_flight: bool,
    /// When the last send-failure warning for this target was logged; kept
    /// across successes, so a flapping peer warns at most once per
    /// [`BACKOFF_CAP`].
    last_warned: Option<Instant>,
}

/// Queued envelopes per workflow, then per target node.
type Outbox = HashMap<String, BTreeMap<u64, TargetQueue>>;

/// Dedup key: `(source_node_id, sender_epoch, workflow_id)`.
type SenderKey = (u64, u64, String);

/// Peer-to-peer Arrow batch shuffle router for a cluster node.
///
/// Tracks the live sorted member ring, routes partitioned slices to local
/// [`ExchangeInbox`]es or to a per-target outbox sent over
/// [`ExchangePeerSender`], and exposes incoming batches per
/// `(workflow_id, stage_id, component)`.
pub struct ExchangeRouter {
    node_id: u64,
    epoch: u64,
    ring: RwLock<Ring>,
    inboxes: RwLock<HashMap<ExchangeKey, Arc<ExchangeInbox>>>,
    workflows: RwLock<HashMap<String, WorkflowEntry>>,
    last_seq: Mutex<HashMap<SenderKey, u64>>,
    outbox: Mutex<Outbox>,
    sequence: AtomicU64,
    round_robin: AtomicU64,
    activity: watch::Sender<u64>,
    stats: ExchangeStats,
    sender: Arc<dyn ExchangePeerSender>,
    max_chunk_bytes: usize,
    inbox_bytes: usize,
}

impl std::fmt::Debug for ExchangeRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExchangeRouter")
            .field("node_id", &self.node_id)
            .field("max_chunk_bytes", &self.max_chunk_bytes)
            .finish_non_exhaustive()
    }
}

impl ExchangeRouter {
    /// Create a router backed by [`TcpExchangeSender`].
    #[cfg(feature = "distributed-raft")]
    #[must_use]
    pub fn new(node_id: u64, members: BTreeMap<u64, String>) -> Self {
        Self::with_sender(node_id, members, Arc::new(TcpExchangeSender))
    }

    /// Create a router with a custom [`ExchangePeerSender`].
    #[must_use]
    pub fn with_sender(
        node_id: u64,
        members: BTreeMap<u64, String>,
        sender: Arc<dyn ExchangePeerSender>,
    ) -> Self {
        Self {
            node_id,
            epoch: uuid::Uuid::now_v7().as_u128() as u64,
            ring: RwLock::new(Ring::new(members)),
            inboxes: RwLock::new(HashMap::new()),
            workflows: RwLock::new(HashMap::new()),
            last_seq: Mutex::new(HashMap::new()),
            outbox: Mutex::new(HashMap::new()),
            sequence: AtomicU64::new(1),
            round_robin: AtomicU64::new(0),
            activity: watch::Sender::new(0),
            stats: ExchangeStats::default(),
            sender,
            max_chunk_bytes: DEFAULT_EXCHANGE_CHUNK_BYTES,
            inbox_bytes: DEFAULT_INBOX_BYTES,
        }
    }

    /// Shrink the byte capacity of every inbox this router creates.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_inbox_bytes(mut self, bytes: usize) -> Self {
        self.inbox_bytes = bytes;
        self
    }

    /// Override the maximum Arrow IPC byte payload per outbound frame,
    /// clamped to `1024..=`[`MAX_EXCHANGE_IPC_BYTES`].
    #[must_use]
    pub fn with_max_chunk_bytes(mut self, bytes: usize) -> Self {
        self.max_chunk_bytes = bytes.clamp(1024, MAX_EXCHANGE_IPC_BYTES);
        self
    }

    /// This node's Raft ID.
    #[must_use]
    pub const fn node_id(&self) -> u64 {
        self.node_id
    }

    fn ring(&self) -> Ring {
        self.ring.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn lock_outbox(&self) -> std::sync::MutexGuard<'_, Outbox> {
        self.outbox.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Replace the member ring (`node_id -> addr`), unless
    /// [`pin_members`](Self::pin_members) pinned it.
    ///
    /// Every sender's dedup state is kept, so a node that left the ring still
    /// delivers the outbox it re-partitions under the survivors' ring.
    pub fn set_members(&self, members: BTreeMap<u64, String>) {
        {
            let mut ring = self.ring.write().unwrap_or_else(|e| e.into_inner());
            if ring.pinned {
                return;
            }
            *ring = Ring::new(members);
        }
        self.bump_activity();
    }

    /// Replace the member ring and pin it, so a later
    /// [`set_members`](Self::set_members) changes nothing.
    ///
    /// An evicted node pins the survivors' ring: its own replica stops
    /// learning membership, and the ring it drains its outbox under must be
    /// the one the survivors accept. Calling this again replaces the pinned
    /// ring.
    pub fn pin_members(&self, members: BTreeMap<u64, String>) {
        {
            let mut ring = self.ring.write().unwrap_or_else(|e| e.into_inner());
            *ring = Ring::new(members);
            ring.pinned = true;
        }
        self.bump_activity();
    }

    /// Snapshot the current sorted member list.
    #[must_use]
    pub fn members_snapshot(&self) -> Vec<(u64, String)> {
        self.ring().members
    }

    /// Hash of the current member ring; envelopes carrying another hash are
    /// refused.
    #[must_use]
    pub fn ring_hash(&self) -> u64 {
        self.ring.read().unwrap_or_else(|e| e.into_inner()).hash
    }

    /// Whether `node_id` is in the current member ring.
    #[must_use]
    pub fn is_member(&self, node_id: u64) -> bool {
        self.ring
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains(node_id)
    }

    /// Accept envelopes for `workflow_id`, reopening it if it was closed.
    pub fn register_workflow(&self, workflow_id: &str) {
        self.workflows
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .entry(workflow_id.to_string())
            .or_default()
            .open = true;
    }

    /// Declare a `link:` stage of `workflow_id`; envelopes naming an
    /// undeclared link stage are refused.
    pub fn register_link_stage(&self, workflow_id: &str, stage_id: &str) {
        self.workflows
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .entry(workflow_id.to_string())
            .or_default()
            .link_stages
            .insert(stage_id.to_string());
    }

    /// Stop accepting envelopes for `workflow_id`, so a draining node takes
    /// no new rows from peers; their outboxes keep them.
    pub fn close_workflow(&self, workflow_id: &str) {
        if let Some(entry) = self
            .workflows
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(workflow_id)
        {
            entry.open = false;
        }
    }

    /// Return `true` when `node_id` has pending exchange work: either an inbox
    /// tagged specifically with `stage_id == node_id`, or an unowned operator
    /// inbox (`!stage_id.starts_with("link:")` and not targeting another known
    /// processor node in the workflow).
    #[must_use]
    pub fn has_pending_for_processor(
        &self,
        workflow_id: &str,
        node_id: &str,
        all_node_ids: &[String],
    ) -> bool {
        self.inboxes
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(k, inbox)| k.workflow_id == workflow_id && inbox.pending_rows() > 0)
            .any(|(k, _)| {
                k.stage_id == node_id
                    || (!k.stage_id.starts_with("link:")
                        && !all_node_ids.iter().any(|id| id == &k.stage_id))
            })
    }

    /// Receiver that changes whenever a batch lands in any inbox of this router
    /// or the ring changes. A `watch` keeps the latest value, so a change
    /// between a check and a wait is never missed.
    #[must_use]
    pub fn subscribe_activity(&self) -> watch::Receiver<u64> {
        self.activity.subscribe()
    }

    pub(crate) fn bump_activity(&self) {
        self.activity.send_modify(|v| *v = v.wrapping_add(1));
    }

    /// Return (creating if absent) the [`ExchangeInbox`] for `(workflow_id, stage_id, component)`.
    pub fn inbox(&self, workflow_id: &str, stage_id: &str, component: &str) -> Arc<ExchangeInbox> {
        let key = ExchangeKey::new(workflow_id, stage_id, component);
        self.inbox_for(&key)
    }

    fn existing_inbox(&self, key: &ExchangeKey) -> Option<Arc<ExchangeInbox>> {
        self.inboxes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .cloned()
    }

    fn inbox_for(&self, key: &ExchangeKey) -> Arc<ExchangeInbox> {
        if let Some(existing) = self.existing_inbox(key) {
            return existing;
        }
        self.inboxes
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .entry(key.clone())
            .or_insert_with(|| Arc::new(ExchangeInbox::new(self.inbox_bytes)))
            .clone()
    }

    /// Drain all currently queued batches for `(workflow_id, stage_id)` across
    /// every component key, returning `(component, batches)` pairs.
    #[must_use]
    pub fn drain_stage(
        &self,
        workflow_id: &str,
        stage_id: &str,
    ) -> Vec<(String, Vec<RecordBatch>)> {
        let entries: Vec<(String, Arc<ExchangeInbox>)> = self
            .inboxes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(k, _)| k.workflow_id == workflow_id && k.stage_id == stage_id)
            .map(|(k, v)| (k.component.clone(), Arc::clone(v)))
            .collect();
        let mut out = Vec::new();
        for (component, inbox) in entries {
            let drained = inbox.drain();
            if !drained.is_empty() {
                out.push((component, drained));
            }
        }
        out
    }

    /// Rows queued in every inbox of `workflow_id`.
    #[must_use]
    pub fn pending_rows(&self, workflow_id: &str) -> usize {
        self.inboxes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(k, _)| k.workflow_id == workflow_id)
            .map(|(_, inbox)| inbox.pending_rows())
            .sum()
    }

    /// Decode an incoming [`ExchangeEnvelope`] from a remote peer and enqueue its
    /// [`RecordBatch`]es into the matching [`ExchangeInbox`].
    ///
    /// Returns the rows queued, or `0` for an envelope whose sequence this
    /// router already accepted from the same sender.
    ///
    /// # Errors
    ///
    /// Refuses, before decoding, an envelope for a workflow this node does not
    /// run or has closed, partitioned under another ring, naming an undeclared
    /// `link:` stage, or needing a new inbox past [`MAX_INBOXES`]. Refuses,
    /// queueing nothing, an envelope whose IPC does not decode or whose
    /// batches do not fit the inbox. The sender need not be in this node's
    /// ring: a removed node hands its outbox to the survivors this way.
    pub fn ingest_envelope(&self, env: ExchangeEnvelope) -> SaciResult<u32> {
        let link_declared = {
            let workflows = self.workflows.read().unwrap_or_else(|e| e.into_inner());
            match workflows.get(&env.workflow_id) {
                Some(entry) if entry.open => {
                    !env.stage_id.starts_with("link:") || entry.link_stages.contains(&env.stage_id)
                }
                _ => {
                    return Err(SaciError::generic(format!(
                        "exchange workflow '{}' is not running on this node",
                        env.workflow_id
                    )));
                }
            }
        };
        if env.ring_hash != self.ring_hash() {
            return Err(SaciError::generic("exchange ring mismatch"));
        }
        if !link_declared {
            return Err(SaciError::generic(format!(
                "exchange link stage '{}' is not declared in workflow '{}'",
                env.stage_id, env.workflow_id
            )));
        }
        let key = ExchangeKey::new(&env.workflow_id, &env.stage_id, &env.component);
        let inbox = match self.existing_inbox(&key) {
            Some(inbox) => inbox,
            None => {
                let mut inboxes = self.inboxes.write().unwrap_or_else(|e| e.into_inner());
                if inboxes.len() >= MAX_INBOXES && !inboxes.contains_key(&key) {
                    return Err(SaciError::generic(format!(
                        "exchange inbox limit {MAX_INBOXES} reached"
                    )));
                }
                Arc::clone(
                    inboxes
                        .entry(key)
                        .or_insert_with(|| Arc::new(ExchangeInbox::new(self.inbox_bytes))),
                )
            }
        };

        let sender_key: SenderKey = (env.source_node_id, env.sender_epoch, env.workflow_id);
        if self.already_accepted(&sender_key, env.sequence) {
            return Ok(0);
        }

        let byte_len = env.ipc_bytes.len();
        // The sender keeps its `Arc` only on the in-memory mesh; over TCP the
        // bytes were just deserialized and are unique, so they move into the
        // decoder's buffer, and the arrays reference them instead of a copy.
        let ipc = Arc::try_unwrap(env.ipc_bytes).unwrap_or_else(|shared| (*shared).clone());
        // `arrow_ipc` can panic on corrupt buffer spans, so isolate decoding
        // inside `catch_unwind` before mutating inbox or dedup state.
        let (batches, total_rows) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || -> SaciResult<(Vec<RecordBatch>, u32)> {
                if ipc.is_empty() {
                    return Err(SaciError::generic(
                        "exchange ingest IPC stream decode failed: empty payload",
                    ));
                }
                let mut buf = Buffer::from_vec(ipc);
                let mut decoder = StreamDecoder::new();
                let mut batches = Vec::new();
                let mut total_rows: u32 = 0;
                while !buf.is_empty() {
                    match decoder.decode(&mut buf) {
                        Ok(Some(batch)) => {
                            if batch.num_rows() > 0 {
                                total_rows = total_rows.saturating_add(batch.num_rows() as u32);
                                batches.push(batch);
                            }
                        }
                        // The end-of-stream marker, which the encoder always
                        // writes last, or an exhausted buffer.
                        Ok(None) => break,
                        Err(e) => {
                            return Err(SaciError::generic(format!(
                                "exchange ingest IPC batch decode failed: {e}"
                            )));
                        }
                    }
                }
                decoder.finish().map_err(|e| {
                    SaciError::generic(format!("exchange ingest IPC stream decode failed: {e}"))
                })?;
                Ok((batches, total_rows))
            },
        ))
        .unwrap_or_else(|_| {
            Err(SaciError::generic(
                "exchange ingest IPC decode panicked: malformed Arrow IPC stream",
            ))
        })?;
        let batch_count = batches.len() as u64;

        {
            // Re-checked under the lock that records the sequence, so two
            // copies of one envelope arriving at once queue rows once. The
            // `workflows` guard is held through the push, so a
            // `close_workflow` that returned fences this ingest. Lock order:
            // `workflows`, then `last_seq`.
            let workflows = self.workflows.read().unwrap_or_else(|e| e.into_inner());
            if !workflows.get(&sender_key.2).is_some_and(|e| e.open) {
                return Err(SaciError::generic(format!(
                    "exchange workflow '{}' is not running on this node",
                    sender_key.2
                )));
            }
            let mut last_seq = self.last_seq.lock().unwrap_or_else(|e| e.into_inner());
            if last_seq
                .get(&sender_key)
                .is_some_and(|&last| env.sequence <= last)
            {
                self.stats
                    .duplicates_dropped
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(0);
            }
            inbox.try_push_all(batches, byte_len)?;
            // One entry per `(sender, workflow)`: a restarted sender's old
            // epoch never sends again.
            let (sender, epoch, workflow) = &sender_key;
            last_seq.retain(|(src, e, wf), _| !(src == sender && wf == workflow && e != epoch));
            last_seq.insert(sender_key, env.sequence);
            drop(last_seq);
            drop(workflows);
        }

        if batch_count > 0 {
            self.bump_activity();
        }
        self.stats
            .batches_received
            .fetch_add(batch_count, Ordering::Relaxed);
        self.stats
            .rows_received
            .fetch_add(u64::from(total_rows), Ordering::Relaxed);
        self.stats
            .bytes_received
            .fetch_add(byte_len as u64, Ordering::Relaxed);
        Ok(total_rows)
    }

    fn already_accepted(&self, sender_key: &SenderKey, sequence: u64) -> bool {
        let duplicate = self
            .last_seq
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(sender_key)
            .is_some_and(|&last| sequence <= last);
        if duplicate {
            self.stats
                .duplicates_dropped
                .fetch_add(1, Ordering::Relaxed);
        }
        duplicate
    }

    /// Partition `batch` across the ring, push the slice this node owns into
    /// its local inbox, and queue every other slice for its owner.
    ///
    /// Remote slices leave only through [`flush_outbox`](Self::flush_outbox).
    ///
    /// # Errors
    ///
    /// Returns an error when `batch` cannot be partitioned under `mode` (a
    /// missing hash key column) or a slice cannot be encoded.
    pub fn enqueue_partitioned(
        &self,
        workflow_id: &str,
        stage_id: &str,
        component: &str,
        batch: &RecordBatch,
        mode: &PartitionMode,
    ) -> SaciResult<()> {
        let key = ExchangeKey::new(workflow_id, stage_id, component);
        let ring = self.ring();
        let queued = self.route(&key, mode, batch, &ring)?;
        self.queue_entries(&key.workflow_id, queued);
        Ok(())
    }

    /// Partition `batch` under `ring`, deliver local slices, and return the
    /// remote ones, encoded and chunked, keyed by target node.
    ///
    /// Every remote slice is encoded before any local slice is delivered, so
    /// a slice that cannot be encoded leaves no part of `batch` delivered.
    fn route(
        &self,
        key: &ExchangeKey,
        mode: &PartitionMode,
        batch: &RecordBatch,
        ring: &Ring,
    ) -> SaciResult<Vec<(u64, OutboxEntry)>> {
        type Chunks = Vec<(RecordBatch, Arc<Vec<u8>>)>;
        enum Routed {
            Local(RecordBatch),
            Remote(u64, Chunks),
        }

        let width = ring.members.len().max(1) as u32;
        let seed = self.round_robin.fetch_add(1, Ordering::Relaxed);
        let parts = partition_batch(batch, mode, width, seed)?;
        let mut routed = Vec::with_capacity(parts.len());
        let mut broadcast_chunks: Option<Chunks> = None;
        for (ordinal, part) in parts {
            let target = match ring.members.get(ordinal as usize) {
                Some((id, _)) if *id != self.node_id => *id,
                _ => {
                    routed.push(Routed::Local(part));
                    continue;
                }
            };
            let chunks = if matches!(mode, PartitionMode::Broadcast) {
                if broadcast_chunks.is_none() {
                    broadcast_chunks = Some(self.encode_chunks(&part)?);
                }
                broadcast_chunks.clone().unwrap_or_default()
            } else {
                self.encode_chunks(&part)?
            };
            routed.push(Routed::Remote(target, chunks));
        }

        let mut queued = Vec::new();
        for slice in routed {
            match slice {
                Routed::Local(part) => self.push_local(key, part),
                Routed::Remote(target, chunks) => {
                    queued.extend(chunks.into_iter().map(|(chunk, ipc_bytes)| {
                        (
                            target,
                            OutboxEntry {
                                key: key.clone(),
                                mode: mode.clone(),
                                batch: chunk,
                                ring_hash: ring.hash,
                                sequence: 0,
                                ipc_bytes,
                            },
                        )
                    }));
                }
            }
        }
        Ok(queued)
    }

    /// Encode `batch` into frame-sized chunks, refusing a chunk over
    /// [`MAX_EXCHANGE_IPC_BYTES`], which only a single row can produce.
    fn encode_chunks(&self, batch: &RecordBatch) -> SaciResult<Vec<(RecordBatch, Arc<Vec<u8>>)>> {
        split_batch_for_frame(batch, self.max_chunk_bytes)?
            .into_iter()
            .map(|(chunk, bytes)| {
                if bytes.len() > MAX_EXCHANGE_IPC_BYTES {
                    return Err(SaciError::generic(format!(
                        "exchange row of {} IPC bytes exceeds the {MAX_EXCHANGE_IPC_BYTES} byte peer frame limit",
                        bytes.len()
                    )));
                }
                Ok((chunk, Arc::new(bytes)))
            })
            .collect()
    }

    fn push_local(&self, key: &ExchangeKey, batch: RecordBatch) {
        let rows = batch.num_rows() as u64;
        if rows == 0 {
            return;
        }
        self.inbox_for(key).push_local(batch);
        self.stats.local_batches.fetch_add(1, Ordering::Relaxed);
        self.stats.local_rows.fetch_add(rows, Ordering::Relaxed);
        self.bump_activity();
    }

    /// Append `entries` to their targets' queues, assigning sequences under the
    /// outbox lock so each queue's order is its sequence order.
    fn queue_entries(&self, workflow_id: &str, entries: Vec<(u64, OutboxEntry)>) {
        if entries.is_empty() {
            return;
        }
        let mut outbox = self.lock_outbox();
        let targets = outbox.entry(workflow_id.to_string()).or_default();
        for (target, mut entry) in entries {
            entry.sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
            targets.entry(target).or_default().entries.push_back(entry);
        }
    }

    /// Partition `batch` like [`enqueue_partitioned`](Self::enqueue_partitioned)
    /// and return what this node's inbox for the stream holds, which includes
    /// this node's slice.
    ///
    /// # Errors
    ///
    /// Returns an error when `batch` cannot be partitioned or encoded.
    pub fn shuffle_batch(
        &self,
        workflow_id: &str,
        stage_id: &str,
        component: &str,
        batch: &RecordBatch,
        mode: &PartitionMode,
    ) -> SaciResult<Vec<RecordBatch>> {
        self.enqueue_partitioned(workflow_id, stage_id, component, batch, mode)?;
        Ok(self.inbox(workflow_id, stage_id, component).drain())
    }

    /// Re-partition every queued entry of `workflow_id` built under another
    /// ring, in queue order, so nothing is sent to a node that no longer owns
    /// its rows. A Broadcast entry stays with its target while that target is a
    /// member and is dropped otherwise; every other mode is partitioned again.
    fn reroute_stale(&self, workflow_id: &str) {
        let ring = self.ring();
        let mut drained: Vec<(u64, OutboxEntry)> = {
            let mut outbox = self.lock_outbox();
            let Some(targets) = outbox.get_mut(workflow_id) else {
                return;
            };
            if targets
                .values()
                .all(|q| q.entries.iter().all(|e| e.ring_hash == ring.hash))
            {
                return;
            }
            let mut all = Vec::new();
            for (target, queue) in targets.iter_mut() {
                // An in-flight send owns the head until it is acknowledged;
                // re-partitioning it would deliver its rows twice.
                let keep = usize::from(queue.in_flight).min(queue.entries.len());
                all.extend(queue.entries.drain(keep..).map(|entry| (*target, entry)));
            }
            targets.retain(|_, queue| queue.in_flight || !queue.entries.is_empty());
            all
        };
        if drained.is_empty() {
            return;
        }
        drained.sort_by_key(|(_, entry)| entry.sequence);

        let mut requeued = Vec::new();
        for (target, entry) in drained {
            if entry.ring_hash == ring.hash {
                requeued.push((target, entry));
                continue;
            }
            if matches!(entry.mode, PartitionMode::Broadcast) {
                if ring.contains(target) {
                    requeued.push((
                        target,
                        OutboxEntry {
                            ring_hash: ring.hash,
                            ..entry
                        },
                    ));
                }
                continue;
            }
            match self.route(&entry.key, &entry.mode, &entry.batch, &ring) {
                Ok(routed) => requeued.extend(routed),
                Err(_e) => {
                    // Unreachable for a mode that partitioned this batch once;
                    // keep the rows with their old target rather than drop them.
                    #[cfg(feature = "tracing")]
                    tracing::error!(
                        target: crate::distributed::CLUSTER_LOG_TARGET,
                        workflow = %workflow_id,
                        peer = target,
                        error = %_e,
                        "exchange re-route failed; keeping the entry for its old target"
                    );
                    #[cfg(not(feature = "tracing"))]
                    let _ = &_e;
                    requeued.push((
                        target,
                        OutboxEntry {
                            ring_hash: ring.hash,
                            ..entry
                        },
                    ));
                }
            }
        }
        self.queue_entries(workflow_id, requeued);
    }

    /// Send what the outbox of `workflow_id` holds and return the entries
    /// still queued.
    ///
    /// Entries built under an old ring are re-partitioned first. Targets are
    /// sent to concurrently and each target's queue strictly in order; a
    /// failed send stops that target for this call and backs it off. A target
    /// another call is already sending to is left to that call, so one frozen
    /// peer holds back no other target and each queue has one sender. Never
    /// holds the outbox lock across a send.
    pub async fn flush_outbox(&self, workflow_id: &str) -> usize {
        self.reroute_stale(workflow_id);
        let ring = self.ring();
        let now = Instant::now();
        let due: Vec<(u64, String, InFlight<'_>)> = {
            let mut outbox = self.lock_outbox();
            outbox
                .get_mut(workflow_id)
                .map(|targets| {
                    targets
                        .iter_mut()
                        .filter(|(_, q)| {
                            !q.in_flight
                                && !q.entries.is_empty()
                                && q.next_attempt.is_none_or(|at| at <= now)
                        })
                        .filter_map(|(target, q)| {
                            ring.addr(*target).map(|addr| {
                                q.in_flight = true;
                                let guard = InFlight {
                                    router: self,
                                    workflow_id,
                                    target: *target,
                                };
                                (*target, addr.to_string(), guard)
                            })
                        })
                        .collect()
                })
                .unwrap_or_default()
        };
        join_all(due.into_iter().map(|(target, addr, in_flight)| {
            self.flush_target(workflow_id, target, addr, ring.hash, in_flight)
        }))
        .await;
        self.outbox_entries(workflow_id)
    }

    /// Whether [`flush_outbox`](Self::flush_outbox) would send something now:
    /// a target in the ring with queued entries that is neither being sent
    /// to nor backing off, or entries queued under an older ring, which a
    /// flush re-partitions first.
    #[must_use]
    pub fn has_flushable(&self, workflow_id: &str) -> bool {
        // Lock order: `ring`, then `outbox`.
        let ring = self.ring.read().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let outbox = self.lock_outbox();
        outbox.get(workflow_id).is_some_and(|targets| {
            targets.iter().any(|(target, q)| {
                // A queue is in ring order, so a stale entry is at its head;
                // an in-flight send owns the head, which a flush leaves alone.
                q.entries
                    .get(usize::from(q.in_flight))
                    .is_some_and(|head| head.ring_hash != ring.hash)
                    || (!q.in_flight
                        && !q.entries.is_empty()
                        && q.next_attempt.is_none_or(|at| at <= now)
                        && ring.contains(*target))
            })
        })
    }

    async fn flush_target(
        &self,
        workflow_id: &str,
        target: u64,
        addr: String,
        ring_hash: u64,
        _in_flight: InFlight<'_>,
    ) {
        let addr = addr.as_str();
        loop {
            // The head stays queued until its send is acknowledged, so a
            // dropped future loses nothing; the receiver drops a resent copy
            // by its sequence.
            let entry = {
                let outbox = self.lock_outbox();
                let Some(queue) = outbox.get(workflow_id).and_then(|t| t.get(&target)) else {
                    return;
                };
                queue
                    .entries
                    .front()
                    .filter(|head| head.ring_hash == ring_hash)
                    .cloned()
            };
            let Some(entry) = entry else {
                return;
            };
            let env = ExchangeEnvelope {
                workflow_id: entry.key.workflow_id.clone(),
                stage_id: entry.key.stage_id.clone(),
                component: entry.key.component.clone(),
                source_node_id: self.node_id,
                sender_epoch: self.epoch,
                ring_hash: entry.ring_hash,
                sequence: entry.sequence,
                ipc_bytes: Arc::clone(&entry.ipc_bytes),
            };
            match self.sender.send_exchange(target, addr, env).await {
                Ok(_) => {
                    self.stats.batches_sent.fetch_add(1, Ordering::Relaxed);
                    self.stats
                        .rows_sent
                        .fetch_add(entry.batch.num_rows() as u64, Ordering::Relaxed);
                    self.stats
                        .bytes_sent
                        .fetch_add(entry.ipc_bytes.len() as u64, Ordering::Relaxed);
                    let mut outbox = self.lock_outbox();
                    if let Some(queue) =
                        outbox.get_mut(workflow_id).and_then(|t| t.get_mut(&target))
                    {
                        if queue
                            .entries
                            .front()
                            .is_some_and(|head| head.sequence == entry.sequence)
                        {
                            queue.entries.pop_front();
                        }
                        queue.failures = 0;
                        queue.backoff = Duration::ZERO;
                        queue.next_attempt = None;
                    }
                }
                Err(_e) => {
                    let mut outbox = self.lock_outbox();
                    let Some(queue) = outbox.get_mut(workflow_id).and_then(|t| t.get_mut(&target))
                    else {
                        return;
                    };
                    queue.failures = queue.failures.saturating_add(1);
                    queue.backoff = if queue.failures == 1 {
                        BACKOFF_START
                    } else {
                        (queue.backoff * 2).min(BACKOFF_CAP)
                    };
                    queue.next_attempt = Some(Instant::now() + queue.backoff);
                    crate::metrics::instruments().exchange_send_failure();
                    let now = Instant::now();
                    if queue
                        .last_warned
                        .is_none_or(|t| now.duration_since(t) >= BACKOFF_CAP)
                    {
                        queue.last_warned = Some(now);
                        #[cfg(feature = "tracing")]
                        tracing::warn!(
                            target: crate::distributed::CLUSTER_LOG_TARGET,
                            workflow = %workflow_id,
                            peer = target,
                            error = %_e,
                            queued = queue.entries.len(),
                            "exchange send failed; keeping the batch in the outbox"
                        );
                    }
                    #[cfg(not(feature = "tracing"))]
                    let _ = &_e;
                    return;
                }
            }
        }
    }

    /// Envelopes queued for peers in `workflow_id`.
    #[must_use]
    pub fn outbox_entries(&self, workflow_id: &str) -> usize {
        self.lock_outbox()
            .get(workflow_id)
            .map_or(0, |targets| targets.values().map(|q| q.entries.len()).sum())
    }

    /// Encoded bytes queued for peers in `workflow_id`.
    #[must_use]
    pub fn outbox_bytes(&self, workflow_id: &str) -> usize {
        self.lock_outbox().get(workflow_id).map_or(0, |targets| {
            targets
                .values()
                .flat_map(|q| q.entries.iter())
                .map(|e| e.ipc_bytes.len())
                .sum()
        })
    }

    /// Rows queued for peers in `workflow_id`.
    #[must_use]
    pub fn outbox_rows(&self, workflow_id: &str) -> usize {
        self.lock_outbox().get(workflow_id).map_or(0, |targets| {
            targets
                .values()
                .flat_map(|q| q.entries.iter())
                .map(|e| e.batch.num_rows())
                .sum()
        })
    }

    /// Snapshot cumulative exchange counters.
    #[must_use]
    pub fn stats(&self) -> ExchangeStatsSnapshot {
        let outbox_entries = self
            .lock_outbox()
            .values()
            .flat_map(|targets| targets.values())
            .map(|q| q.entries.len() as u64)
            .sum();
        let s = &self.stats;
        ExchangeStatsSnapshot {
            batches_sent: s.batches_sent.load(Ordering::Relaxed),
            rows_sent: s.rows_sent.load(Ordering::Relaxed),
            bytes_sent: s.bytes_sent.load(Ordering::Relaxed),
            batches_received: s.batches_received.load(Ordering::Relaxed),
            rows_received: s.rows_received.load(Ordering::Relaxed),
            bytes_received: s.bytes_received.load(Ordering::Relaxed),
            local_batches: s.local_batches.load(Ordering::Relaxed),
            local_rows: s.local_rows.load(Ordering::Relaxed),
            duplicates_dropped: s.duplicates_dropped.load(Ordering::Relaxed),
            outbox_entries,
        }
    }
}

/// Holds one target's `in_flight` flag for the length of its `flush_target`,
/// and clears it however that ends: a flush dropped mid-send frees the target
/// for the next flush.
struct InFlight<'a> {
    router: &'a ExchangeRouter,
    workflow_id: &'a str,
    target: u64,
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        if let Some(queue) = self
            .router
            .lock_outbox()
            .get_mut(self.workflow_id)
            .and_then(|targets| targets.get_mut(&self.target))
        {
            queue.in_flight = false;
        }
    }
}

/// Encode `batch` into one or more Arrow IPC stream payloads each bounded by
/// `max_bytes`, completely independent of Raft's 1 MiB
/// [`MAX_LOG_ENTRY_BYTES`](super::MAX_LOG_ENTRY_BYTES) cap.
///
/// Oversized batches are pre-sliced using the memory size of the rows the
/// batch spans, not of the buffers it slices, so each slice is normally
/// encoded once, falling back to binary halving only if an individual slice's
/// IPC stream exceeds `max_bytes`. A slice still over `max_bytes` that holds
/// dictionary columns is re-encoded with each dictionary compacted to the
/// values its rows reference. A single row larger than `max_bytes` is returned
/// as one payload; `route` refuses one over [`MAX_EXCHANGE_IPC_BYTES`].
///
/// # Errors
///
/// Returns an error when a slice cannot be IPC-encoded.
pub fn split_batch_for_frame(
    batch: &RecordBatch,
    max_bytes: usize,
) -> SaciResult<Vec<(RecordBatch, Vec<u8>)>> {
    let n_rows = batch.num_rows();
    if n_rows == 0 {
        return Ok(Vec::new());
    }
    // The writer sends a slice's whole dictionary, so a dictionary holding
    // more values than the batch has rows is compacted before the batch is
    // measured or encoded.
    let compacted = compact_dictionaries(batch, true)?;
    let batch = compacted.as_ref().unwrap_or(batch);
    let est_bytes: usize = batch
        .columns()
        .iter()
        .map(|c| {
            c.to_data()
                .get_slice_memory_size()
                .unwrap_or_else(|_| c.get_array_memory_size())
        })
        .sum();
    if est_bytes > max_bytes && n_rows > 1 {
        let est_chunks = est_bytes.div_ceil(max_bytes.max(1)).clamp(2, n_rows);
        let rows_per_chunk = n_rows.div_ceil(est_chunks);
        let mut out = Vec::with_capacity(est_chunks);
        let mut offset = 0;
        while offset < n_rows {
            let len = (n_rows - offset).min(rows_per_chunk);
            let sub = batch.slice(offset, len);
            out.extend(split_slice_halving(&sub, max_bytes)?);
            offset += len;
        }
        return Ok(out);
    }
    split_slice_halving(batch, max_bytes)
}

fn split_slice_halving(
    batch: &RecordBatch,
    max_bytes: usize,
) -> SaciResult<Vec<(RecordBatch, Vec<u8>)>> {
    if batch.num_rows() == 0 {
        return Ok(Vec::new());
    }
    let pre = compact_dictionaries(batch, true)?;
    let batch = pre.as_ref().unwrap_or(batch);
    let mut ipc = encode_batch_ipc(batch)?;
    let mut compacted = None;
    if ipc.len() > max_bytes
        && let Some(smaller) = compact_dictionaries(batch, false)?
    {
        ipc = encode_batch_ipc(&smaller)?;
        compacted = Some(smaller);
    }
    let batch = compacted.as_ref().unwrap_or(batch);
    if ipc.len() <= max_bytes || batch.num_rows() == 1 {
        return Ok(vec![(batch.clone(), ipc)]);
    }
    let mid = batch.num_rows() / 2;
    let left = batch.slice(0, mid);
    let right = batch.slice(mid, batch.num_rows() - mid);
    let mut out = split_slice_halving(&left, max_bytes)?;
    out.extend(split_slice_halving(&right, max_bytes)?);
    Ok(out)
}

/// Rebuild the top-level dictionary columns of `batch` that hold values its
/// rows do not reference, keeping only the referenced ones; with
/// `oversized_only`, only the columns whose dictionary has more values than
/// the batch has rows, which cannot all be referenced. The IPC writer sends a
/// slice's whole dictionary, so a slice of a large dictionary column encodes
/// far larger than its rows.
///
/// Returns `None` when no dictionary column shrinks. A column the garbage
/// collector refuses is kept as it is.
fn compact_dictionaries(
    batch: &RecordBatch,
    oversized_only: bool,
) -> SaciResult<Option<RecordBatch>> {
    use arrow_array::Array as _;
    use arrow_array::cast::AsArray;

    let mut changed = false;
    let mut columns = Vec::with_capacity(batch.num_columns());
    for column in batch.columns() {
        let compacted = column
            .as_any_dictionary_opt()
            .filter(|dict| !oversized_only || dict.values().len() > dict.len())
            .and_then(|dict| {
                arrow_select::dictionary::garbage_collect_any_dictionary(dict)
                    .ok()
                    .filter(|gc| {
                        gc.as_any_dictionary_opt()
                            .is_some_and(|d| d.values().len() < dict.values().len())
                    })
            });
        match compacted {
            Some(gc) => {
                changed = true;
                columns.push(gc);
            }
            None => columns.push(Arc::clone(column)),
        }
    }
    if !changed {
        return Ok(None);
    }
    RecordBatch::try_new(batch.schema(), columns)
        .map(Some)
        .map_err(|e| SaciError::generic(format!("exchange dictionary compaction: {e}")))
}

/// Encode a single [`RecordBatch`] into Arrow IPC stream bytes.
///
/// # Errors
///
/// Returns an error when the IPC writer rejects the batch.
pub fn encode_batch_ipc(batch: &RecordBatch) -> SaciResult<Vec<u8>> {
    let schema = batch.schema();
    let mut buf = Vec::new();
    {
        let mut writer = StreamWriter::try_new_with_options(
            &mut buf,
            schema.as_ref(),
            IpcWriteOptions::default(),
        )
        .map_err(|e| SaciError::generic(format!("exchange IPC writer init: {e}")))?;
        writer
            .write(batch)
            .map_err(|e| SaciError::generic(format!("exchange IPC write: {e}")))?;
        writer
            .finish()
            .map_err(|e| SaciError::generic(format!("exchange IPC finish: {e}")))?;
    }
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use arrow_ipc::reader::StreamReader;

    use super::*;
    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    fn make_large_batch(rows: usize, payload_len: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("payload", DataType::Utf8, false),
            Field::new("val", DataType::Int64, false),
        ]));
        let keys: Vec<String> = (0..rows).map(|i| format!("k{}", i % 8)).collect();
        let pad = "x".repeat(payload_len);
        let payloads: Vec<&str> = vec![pad.as_str(); rows];
        let vals: Vec<i64> = (0..rows as i64).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys)) as ArrayRef,
                Arc::new(StringArray::from(payloads)) as ArrayRef,
                Arc::new(Int64Array::from(vals)) as ArrayRef,
            ],
        )
        .unwrap()
    }

    fn members(ids: &[u64]) -> BTreeMap<u64, String> {
        ids.iter()
            .map(|id| (*id, format!("127.0.0.1:{}", 9100 + id)))
            .collect()
    }

    fn hash_by_key() -> PartitionMode {
        PartitionMode::Hash {
            keys: vec!["key".to_string()],
        }
    }

    /// Every `val` across `batches`, sorted.
    fn vals(batches: &[RecordBatch]) -> Vec<i64> {
        let mut out: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column_by_name("val")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        out.sort_unstable();
        out
    }

    fn envelope(
        from: &ExchangeRouter,
        workflow: &str,
        stage: &str,
        sequence: u64,
        ipc_bytes: Vec<u8>,
    ) -> ExchangeEnvelope {
        ExchangeEnvelope {
            workflow_id: workflow.to_string(),
            stage_id: stage.to_string(),
            component: "Order".to_string(),
            source_node_id: from.node_id(),
            sender_epoch: from.epoch,
            ring_hash: from.ring_hash(),
            sequence,
            ipc_bytes: Arc::new(ipc_bytes),
        }
    }

    #[tokio::test]
    async fn exchange_shuffles_over_one_mib_without_raft() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2, 3]);
        let routers: Vec<_> = [1, 2, 3]
            .iter()
            .map(|id| mesh.add_router(*id, ring.clone()))
            .collect();
        for r in &routers {
            r.register_workflow("wf");
        }

        // ~2.4 MiB raw payload: exceeds Raft's 1 MiB MAX_LOG_ENTRY_BYTES cap.
        let batch = make_large_batch(2_400, 1_024);
        let raw_ipc = encode_batch_ipc(&batch).unwrap();
        assert!(raw_ipc.len() > crate::distributed::partition::MAX_LOG_ENTRY_BYTES);

        let local = routers[0]
            .shuffle_batch("wf", "ex1", "Order", &batch, &hash_by_key())
            .unwrap();
        assert_eq!(routers[0].flush_outbox("wf").await, 0);
        let mut all = local;
        all.extend(routers[1].inbox("wf", "ex1", "Order").drain());
        all.extend(routers[2].inbox("wf", "ex1", "Order").drain());

        assert_eq!(vals(&all), (0..2_400).collect::<Vec<_>>());
        assert!(routers[0].stats().bytes_sent > 0);
        assert!(routers[1].stats().rows_received + routers[2].stats().rows_received > 0);
    }

    #[tokio::test]
    async fn exchange_splits_oversized_partition_across_multiple_frames() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r2 = mesh.add_router(2, ring.clone());
        r2.register_workflow("wf");
        let small_router =
            ExchangeRouter::with_sender(1, ring, Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>)
                .with_max_chunk_bytes(8 * 1024);

        let batch = make_large_batch(200, 512);
        let _ = small_router
            .shuffle_batch("wf", "ex", "Order", &batch, &PartitionMode::Broadcast)
            .unwrap();
        assert_eq!(small_router.flush_outbox("wf").await, 0);
        let r2_batches = r2.inbox("wf", "ex", "Order").drain();
        assert!(r2_batches.len() > 1, "expected multi-frame split");
        assert_eq!(vals(&r2_batches), (0..200).collect::<Vec<_>>());
    }

    /// A peer that refuses two sends still receives each row once, after the
    /// backoff lets the third flush through.
    #[tokio::test(start_paused = true)]
    async fn outbox_retries_until_peer_accepts_and_delivers_once() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r2 = mesh.add_router(2, ring.clone());
        let flaky = FlakySender::new(Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>, 2);
        let r1 =
            mesh.add_router_with_sender(1, ring, Arc::clone(&flaky) as Arc<dyn ExchangePeerSender>);
        r1.register_workflow("wf");
        r2.register_workflow("wf");

        let batch = make_large_batch(64, 8);
        r1.enqueue_partitioned("wf", "ex", "Order", &batch, &hash_by_key())
            .unwrap();
        assert!(r1.outbox_bytes("wf") > 0, "node 2 owns some keys");

        assert!(r1.flush_outbox("wf").await > 0);
        // Inside the 50 ms backoff the target is skipped, not retried.
        r1.flush_outbox("wf").await;
        assert_eq!(flaky.attempts(2), 1);
        tokio::time::advance(Duration::from_millis(60)).await;
        assert!(r1.flush_outbox("wf").await > 0);
        assert_eq!(flaky.attempts(2), 2);
        tokio::time::advance(Duration::from_millis(120)).await;
        assert_eq!(r1.flush_outbox("wf").await, 0);

        assert_eq!(r1.outbox_bytes("wf"), 0);
        let remote = r2.inbox("wf", "ex", "Order").drain();
        assert!(!remote.is_empty());
        let mut all = r1.inbox("wf", "ex", "Order").drain();
        all.extend(remote);
        assert_eq!(vals(&all), (0..64).collect::<Vec<_>>());
    }

    #[test]
    fn duplicate_envelope_is_acked_and_dropped() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r1 = mesh.add_router(1, ring.clone());
        let r2 = mesh.add_router(2, ring);
        r2.register_workflow("wf");
        let batch = make_large_batch(5, 4);
        let env = envelope(&r1, "wf", "ex", 5, encode_batch_ipc(&batch).unwrap());

        assert_eq!(r2.ingest_envelope(env.clone()).unwrap(), 5);
        assert_eq!(r2.ingest_envelope(env).unwrap(), 0);

        assert_eq!(r2.stats().duplicates_dropped, 1);
        assert_eq!(r2.inbox("wf", "ex", "Order").pending_rows(), 5);
    }

    #[test]
    fn two_workflows_do_not_share_a_dedup_sequence() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r1 = mesh.add_router(1, ring.clone());
        let r2 = mesh.add_router(2, ring);
        r2.register_workflow("a");
        r2.register_workflow("b");
        let ipc = encode_batch_ipc(&make_large_batch(3, 4)).unwrap();

        assert_eq!(
            r2.ingest_envelope(envelope(&r1, "b", "ex", 10, ipc.clone()))
                .unwrap(),
            3
        );
        assert_eq!(
            r2.ingest_envelope(envelope(&r1, "a", "ex", 3, ipc))
                .unwrap(),
            3
        );
        assert_eq!(r2.stats().duplicates_dropped, 0);
    }

    #[test]
    fn ingest_refuses_unknown_workflow_closed_workflow_and_ring_mismatch() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r1 = mesh.add_router(1, ring.clone());
        let r2 = mesh.add_router(2, ring);
        let outsider = InMemoryExchangeMesh::new().add_router(9, members(&[9]));
        let ipc = encode_batch_ipc(&make_large_batch(2, 4)).unwrap();
        let refusal = |env: ExchangeEnvelope| r2.ingest_envelope(env).unwrap_err().to_string();

        assert!(
            refusal(envelope(&r1, "wf", "ex", 1, ipc.clone()))
                .contains("is not running on this node")
        );
        r2.register_workflow("wf");
        r2.close_workflow("wf");
        assert!(
            refusal(envelope(&r1, "wf", "ex", 1, ipc.clone()))
                .contains("is not running on this node")
        );
        r2.register_workflow("wf");

        // A sender outside the ring, as a removed node is, is accepted when
        // it partitioned under this node's ring.
        let mut stranger = envelope(&outsider, "wf", "ex", 1, ipc.clone());
        stranger.ring_hash = r2.ring_hash();
        assert_eq!(r2.ingest_envelope(stranger).unwrap(), 2);
        let mut skewed = envelope(&r1, "wf", "ex", 1, ipc.clone());
        skewed.ring_hash ^= 1;
        assert!(refusal(skewed).contains("exchange ring mismatch"));
        assert!(
            refusal(envelope(&r1, "wf", "link:a:b", 1, ipc.clone()))
                .contains("exchange link stage 'link:a:b' is not declared in workflow 'wf'")
        );

        r2.register_link_stage("wf", "link:a:b");
        assert_eq!(
            r2.ingest_envelope(envelope(&r1, "wf", "link:a:b", 1, ipc))
                .unwrap(),
            2
        );
    }

    /// Entries queued for a node that leaves the ring go to the nodes that own
    /// their keys under the new ring, and none is lost.
    #[tokio::test]
    async fn ring_change_reroutes_queued_entries() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2, 3]);
        let r1 = mesh.add_router(1, ring.clone());
        let r2 = mesh.add_router(2, ring.clone());
        let r3 = mesh.add_router(3, ring);
        for r in [&r1, &r2, &r3] {
            r.register_workflow("wf");
        }
        let batch = make_large_batch(64, 8);
        r1.enqueue_partitioned("wf", "ex", "Order", &batch, &hash_by_key())
            .unwrap();
        let queued_for_3 = r1
            .lock_outbox()
            .get("wf")
            .and_then(|t| t.get(&3))
            .map_or(0, |q| q.entries.len());
        assert!(queued_for_3 > 0, "node 3 owns some keys");

        let survivors = members(&[1, 2]);
        r1.set_members(survivors.clone());
        r2.set_members(survivors);
        assert_eq!(r1.flush_outbox("wf").await, 0);

        assert_eq!(r3.inbox("wf", "ex", "Order").pending_rows(), 0);
        let mut all = r1.inbox("wf", "ex", "Order").drain();
        all.extend(r2.inbox("wf", "ex", "Order").drain());
        assert_eq!(vals(&all), (0..64).collect::<Vec<_>>());
    }

    #[test]
    fn ingest_is_all_or_nothing_on_full_inbox() {
        let one = make_large_batch(8, 64);
        let size = encode_batch_ipc(&one).unwrap().len();
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r1 = mesh.add_router(1, ring.clone());
        let r2 = Arc::new(
            ExchangeRouter::with_sender(2, ring, Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>)
                .with_inbox_bytes(size * 3 / 2),
        );
        r2.register_workflow("wf");

        r2.ingest_envelope(envelope(
            &r1,
            "wf",
            "ex",
            1,
            encode_batch_ipc(&one).unwrap(),
        ))
        .unwrap();
        let mut two = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut two, one.schema().as_ref()).unwrap();
            writer.write(&one).unwrap();
            writer.write(&one).unwrap();
            writer.finish().unwrap();
        }
        let env = envelope(&r1, "wf", "ex", 2, two);

        let err = r2.ingest_envelope(env.clone()).unwrap_err();
        assert!(err.to_string().contains("backpressure"), "{err}");
        let inbox = r2.inbox("wf", "ex", "Order");
        assert_eq!(
            inbox.pending_rows(),
            8,
            "neither batch of the refused envelope"
        );

        let _ = inbox.drain();
        assert_eq!(
            r2.ingest_envelope(env).unwrap(),
            16,
            "a refusal records no sequence"
        );
    }

    #[test]
    fn inbox_admits_one_oversized_batch() {
        let inbox = ExchangeInbox::new(16);
        let batch = make_large_batch(4, 64);
        inbox.try_push(batch.clone()).unwrap();
        assert!(inbox.try_push(batch).is_err());
        assert_eq!(inbox.pending_rows(), 4);
    }

    #[test]
    fn ingest_envelope_rejects_corrupt_ipc() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r1 = mesh.add_router(1, ring.clone());
        let r2 = mesh.add_router(2, ring);
        r2.register_workflow("wf");

        assert!(
            r2.ingest_envelope(envelope(&r1, "wf", "ex", 1, vec![0xAB; 256]))
                .is_err()
        );
        assert_eq!(r2.stats().batches_received, 0);
        assert_eq!(r2.inbox("wf", "ex", "Order").pending_rows(), 0);
    }

    #[test]
    fn inbox_try_push_applies_backpressure_and_base64_wire_stays_compact() {
        let b = make_large_batch(4, 16);
        let inbox = ExchangeInbox::new(2 * b.get_array_memory_size());
        inbox.try_push(b.clone()).unwrap();
        inbox.try_push(b.clone()).unwrap();
        let err = inbox.try_push(b).unwrap_err();
        assert!(err.to_string().contains("backpressure"), "{err}");
        assert_eq!(inbox.drain().len(), 2);
        assert_eq!(inbox.queued_bytes(), 0);

        let raw = vec![0xAB; 4096];
        let env = ExchangeEnvelope {
            workflow_id: "wf".to_string(),
            stage_id: "s".to_string(),
            component: "Order".to_string(),
            source_node_id: 1,
            sender_epoch: 3,
            ring_hash: 4,
            sequence: 7,
            ipc_bytes: Arc::new(raw.clone()),
        };
        let encoded = serde_json::to_vec(&env).unwrap();
        // Base64 expands 4096 bytes to ~5464 bytes, far less than ~16 KB integer arrays.
        assert!(
            encoded.len() < 6_000,
            "unexpected JSON size {}",
            encoded.len()
        );
        let decoded: ExchangeEnvelope = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(*decoded.ipc_bytes, raw);
    }

    /// A node removed from the ring re-partitions its outbox under the
    /// survivors' ring and hands every row to them, each exactly once.
    #[tokio::test]
    async fn departed_sender_drains_outbox_to_survivors() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2, 3]);
        let r1 = mesh.add_router(1, ring.clone());
        let r2 = mesh.add_router(2, ring.clone());
        let r3 = mesh.add_router(3, ring);
        for r in [&r1, &r2, &r3] {
            r.register_workflow("wf");
        }
        r3.enqueue_partitioned(
            "wf",
            "ex",
            "Order",
            &make_large_batch(64, 8),
            &hash_by_key(),
        )
        .unwrap();
        assert!(r3.outbox_entries("wf") > 0);

        let survivors = members(&[1, 2]);
        for r in [&r1, &r2, &r3] {
            r.set_members(survivors.clone());
        }
        r3.close_workflow("wf");
        assert_eq!(r3.flush_outbox("wf").await, 0);

        let mut all = r1.inbox("wf", "ex", "Order").drain();
        all.extend(r2.inbox("wf", "ex", "Order").drain());
        all.extend(r3.inbox("wf", "ex", "Order").drain());
        assert_eq!(vals(&all), (0..64).collect::<Vec<_>>());
    }

    #[test]
    fn oversized_row_is_refused_before_queueing() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r1 = mesh.add_router(1, ring.clone());
        let _r2 = mesh.add_router(2, ring);
        let batch = make_large_batch(1, 13 << 20);

        for mode in [
            PartitionMode::Gather { target_ordinal: 1 },
            PartitionMode::Broadcast,
        ] {
            let err = r1
                .enqueue_partitioned("wf", "ex", "Order", &batch, &mode)
                .unwrap_err();
            assert!(err.to_string().contains("peer frame limit"), "{err}");
            assert_eq!(r1.outbox_entries("wf"), 0);
            assert_eq!(
                r1.inbox("wf", "ex", "Order").pending_rows(),
                0,
                "no local slice of a refused batch"
            );
        }
    }

    #[test]
    fn inbox_charges_remote_envelopes_by_wire_size() {
        let fields: Vec<Field> = (0..16)
            .map(|i| Field::new(format!("c{i}"), DataType::Int64, false))
            .collect();
        let columns: Vec<ArrayRef> = (0..16)
            .map(|_| Arc::new(Int64Array::from((0..1024).collect::<Vec<i64>>())) as ArrayRef)
            .collect();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let ipc = encode_batch_ipc(&batch).unwrap();
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r1 = mesh.add_router(1, ring.clone());
        let r2 =
            ExchangeRouter::with_sender(2, ring, Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>)
                .with_inbox_bytes(4 * ipc.len());
        r2.register_workflow("wf");

        r2.ingest_envelope(envelope(&r1, "wf", "ex", 1, ipc.clone()))
            .unwrap();
        r2.ingest_envelope(envelope(&r1, "wf", "ex", 2, ipc))
            .unwrap();
        assert_eq!(r2.inbox("wf", "ex", "Order").pending_rows(), 2048);
    }

    #[test]
    fn split_compacts_dictionary_per_chunk() {
        use arrow_array::types::Int32Type;
        use arrow_array::{DictionaryArray, Int32Array};

        let values: Vec<String> = (0..16)
            .map(|i| format!("{i:02}").repeat(8 * 1024))
            .collect();
        let keys = Int32Array::from((0..64).map(|i| i % 16).collect::<Vec<i32>>());
        let dict = DictionaryArray::<Int32Type>::try_new(keys, Arc::new(StringArray::from(values)))
            .unwrap();
        let schema = Schema::new(vec![Field::new(
            "d",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            false,
        )]);
        let batch =
            RecordBatch::try_new(Arc::new(schema), vec![Arc::new(dict) as ArrayRef]).unwrap();

        let payloads = split_batch_for_frame(&batch, 64 * 1024).unwrap();
        assert!(payloads.iter().all(|(_, ipc)| ipc.len() <= 64 * 1024));
        let total: usize = payloads.iter().map(|(_, ipc)| ipc.len()).sum();
        assert!(
            total < 4 << 20,
            "{total} bytes across {} payloads",
            payloads.len()
        );
        let mut rows = 0;
        for (_, ipc) in &payloads {
            for decoded in StreamReader::try_new(Cursor::new(ipc), None).unwrap() {
                rows += decoded.unwrap().num_rows();
            }
        }
        assert_eq!(rows, 64);
    }

    #[test]
    fn split_estimates_from_slice_not_parent_buffers() {
        let slice = make_large_batch(100_000, 100).slice(0, 1000);
        assert_eq!(
            split_batch_for_frame(&slice, DEFAULT_EXCHANGE_CHUNK_BYTES)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn unowned_operator_inbox_wakes_every_processor() {
        let ids = ["p1".to_string(), "p2".to_string()];
        let batch = make_large_batch(2, 4);
        let pending_for_p1 = |stage: &str| {
            let router = InMemoryExchangeMesh::new().add_router(1, members(&[1]));
            router
                .inbox("wf", stage, "T")
                .try_push(batch.clone())
                .unwrap();
            router.has_pending_for_processor("wf", "p1", &ids)
        };
        assert!(pending_for_p1("custom"));
        assert!(pending_for_p1("p1"));
        assert!(!pending_for_p1("link:src:out"));
        assert!(!pending_for_p1("p2"));
    }

    /// The first send lands but its acknowledgement is lost; the retry is
    /// acknowledged and dropped by sequence.
    #[tokio::test(start_paused = true)]
    async fn retry_after_lost_ack_is_deduplicated() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r2 = mesh.add_router(2, ring.clone());
        let lossy = LostAckSender::new(Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>);
        let r1 = mesh.add_router_with_sender(1, ring, lossy as Arc<dyn ExchangePeerSender>);
        r1.register_workflow("wf");
        r2.register_workflow("wf");

        r1.enqueue_partitioned(
            "wf",
            "ex",
            "Order",
            &make_large_batch(64, 8),
            &hash_by_key(),
        )
        .unwrap();
        assert!(r1.flush_outbox("wf").await > 0);
        tokio::time::advance(BACKOFF_START).await;
        assert_eq!(r1.flush_outbox("wf").await, 0);

        assert!(r2.stats().duplicates_dropped >= 1);
        assert_eq!(r1.outbox_entries("wf"), 0);
        let mut all = r1.inbox("wf", "ex", "Order").drain();
        all.extend(r2.inbox("wf", "ex", "Order").drain());
        assert_eq!(vals(&all), (0..64).collect::<Vec<_>>());
    }

    #[tokio::test(start_paused = true)]
    async fn broadcast_reroute_keeps_member_targets_drops_departed() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2, 3]);
        let r2 = mesh.add_router(2, ring.clone());
        let r3 = mesh.add_router(3, ring.clone());
        let flaky = FlakySender::new(Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>, 0);
        flaky.set_down(true);
        let r1 =
            mesh.add_router_with_sender(1, ring, Arc::clone(&flaky) as Arc<dyn ExchangePeerSender>);
        for r in [&r1, &r2, &r3] {
            r.register_workflow("wf");
        }

        let batch = make_large_batch(64, 8);
        r1.enqueue_partitioned("wf", "ex", "Order", &batch, &PartitionMode::Broadcast)
            .unwrap();
        assert!(r1.flush_outbox("wf").await > 0);

        let survivors = members(&[1, 2]);
        r1.set_members(survivors.clone());
        r2.set_members(survivors);
        flaky.set_down(false);
        tokio::time::advance(BACKOFF_START).await;
        assert_eq!(r1.flush_outbox("wf").await, 0);

        assert_eq!(
            vals(&r2.inbox("wf", "ex", "Order").drain()),
            (0..64).collect::<Vec<_>>()
        );
        assert_eq!(r3.inbox("wf", "ex", "Order").pending_rows(), 0);
        assert_eq!(r1.outbox_entries("wf"), 0);
    }

    #[test]
    fn ingest_refuses_new_inbox_past_max_inboxes() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r1 = mesh.add_router(1, ring.clone());
        let r2 = mesh.add_router(2, ring);
        r2.register_workflow("wf");
        {
            let mut inboxes = r2.inboxes.write().unwrap();
            for i in 0..MAX_INBOXES {
                inboxes.insert(
                    ExchangeKey::new("wf", format!("s{i}"), "Order"),
                    Arc::new(ExchangeInbox::new(1)),
                );
            }
        }
        let ipc = encode_batch_ipc(&make_large_batch(2, 4)).unwrap();

        let err = r2
            .ingest_envelope(envelope(&r1, "wf", "ex", 1, ipc.clone()))
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("exchange inbox limit 4096 reached"),
            "{err}"
        );
        assert_eq!(
            r2.ingest_envelope(envelope(&r1, "wf", "s0", 1, ipc))
                .unwrap(),
            2,
            "an existing inbox still accepts"
        );
    }

    #[test]
    fn split_batch_for_frame_boundaries() {
        assert!(
            split_batch_for_frame(&make_large_batch(0, 4), 1024)
                .unwrap()
                .is_empty()
        );

        let wide = split_batch_for_frame(&make_large_batch(1, 4096), 1024).unwrap();
        assert_eq!(wide.len(), 1);
        assert!(wide[0].1.len() > 1024);

        let batch = make_large_batch(10, 100);
        let exact = encode_batch_ipc(&batch).unwrap().len();
        assert_eq!(split_batch_for_frame(&batch, exact).unwrap().len(), 1);
        assert!(split_batch_for_frame(&batch, exact - 1).unwrap().len() > 1);
    }

    #[test]
    fn concurrent_duplicate_ingest_queues_once() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r1 = mesh.add_router(1, ring.clone());
        let r2 = mesh.add_router(2, ring);
        r2.register_workflow("wf");
        let env = envelope(
            &r1,
            "wf",
            "ex",
            1,
            encode_batch_ipc(&make_large_batch(5, 4)).unwrap(),
        );
        let barrier = std::sync::Barrier::new(2);

        let queued: u32 = std::thread::scope(|s| {
            let handles: Vec<_> = (0..2)
                .map(|_| {
                    let env = env.clone();
                    let (r2, barrier) = (&r2, &barrier);
                    s.spawn(move || {
                        barrier.wait();
                        r2.ingest_envelope(env).unwrap()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).sum()
        });

        assert_eq!(queued, 5);
        assert_eq!(r2.inbox("wf", "ex", "Order").pending_rows(), 5);
        assert_eq!(r2.stats().duplicates_dropped, 1);
    }

    /// The retry delay doubles from 50 ms and stops growing at 5 s, reached
    /// after the eighth consecutive failure.
    #[tokio::test(start_paused = true)]
    async fn backoff_caps_at_five_seconds() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r2 = mesh.add_router(2, ring.clone());
        let flaky = FlakySender::new(Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>, 10);
        let r1 =
            mesh.add_router_with_sender(1, ring, Arc::clone(&flaky) as Arc<dyn ExchangePeerSender>);
        r1.register_workflow("wf");
        r2.register_workflow("wf");
        r1.enqueue_partitioned(
            "wf",
            "ex",
            "Order",
            &make_large_batch(64, 8),
            &hash_by_key(),
        )
        .unwrap();

        let mut backoff = BACKOFF_START;
        for failure in 1..=8 {
            r1.flush_outbox("wf").await;
            assert_eq!(flaky.attempts(2), failure);
            if failure < 8 {
                tokio::time::advance(backoff).await;
                backoff = (backoff * 2).min(BACKOFF_CAP);
            }
        }
        assert_eq!(backoff, BACKOFF_CAP);

        tokio::time::advance(BACKOFF_CAP - Duration::from_millis(1)).await;
        r1.flush_outbox("wf").await;
        assert_eq!(flaky.attempts(2), 8, "no send inside the capped backoff");
        tokio::time::advance(Duration::from_millis(1)).await;
        r1.flush_outbox("wf").await;
        assert_eq!(flaky.attempts(2), 9);
    }

    /// Eight distinct keys, so a two-node ring sends part of it to the peer.
    #[cfg(feature = "tracing")]
    fn keyed_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("val", DataType::Int64, false),
        ]));
        let keys: Vec<String> = (0..8).map(|i| format!("k{i}")).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys)) as ArrayRef,
                Arc::new(Int64Array::from((0..8).collect::<Vec<i64>>())) as ArrayRef,
            ],
        )
        .unwrap()
    }

    /// Fails every odd-numbered send, delivering the even ones through
    /// `inner`: a peer that flaps between reachable and not.
    #[cfg(feature = "tracing")]
    struct AlternatingSender {
        inner: Arc<dyn ExchangePeerSender>,
        attempts: std::sync::atomic::AtomicUsize,
    }

    #[cfg(feature = "tracing")]
    #[async_trait]
    impl ExchangePeerSender for AlternatingSender {
        async fn send_exchange(
            &self,
            target_node_id: u64,
            target_addr: &str,
            env: ExchangeEnvelope,
        ) -> SaciResult<u32> {
            if self
                .attempts
                .fetch_add(1, Ordering::SeqCst)
                .is_multiple_of(2)
            {
                return Err(SaciError::generic("flapping peer"));
            }
            self.inner
                .send_exchange(target_node_id, target_addr, env)
                .await
        }
    }

    /// The value of the unlabelled counter `name` in the test registry.
    #[cfg(feature = "metrics")]
    fn counter(name: &str) -> f64 {
        let text = prometheus::TextEncoder::new()
            .encode_to_string(&crate::metrics::test_registry().gather())
            .expect("encode prometheus text");
        text.lines()
            .filter(|l| {
                l.strip_prefix(name)
                    .is_some_and(|rest| rest.starts_with(['{', ' ']))
            })
            .filter_map(|l| l.split_whitespace().last()?.parse::<f64>().ok())
            .sum()
    }

    /// A success between two failures does not re-arm the warning: a peer
    /// that keeps flapping warns at most once per backoff cap, and every
    /// failure is counted.
    #[cfg(feature = "tracing")]
    #[tokio::test(start_paused = true)]
    async fn send_failure_warning_is_rate_limited_across_successes() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r2 = mesh.add_router(2, ring.clone());
        r2.register_workflow("wf");
        let sender = Arc::new(AlternatingSender {
            inner: Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>,
            attempts: std::sync::atomic::AtomicUsize::new(0),
        });
        let r1 = mesh.add_router_with_sender(1, ring, Arc::clone(&sender) as _);
        r1.register_workflow("wf");
        let mode = PartitionMode::Hash {
            keys: vec!["key".to_string()],
        };
        #[cfg(feature = "metrics")]
        let failures_before = counter("saci_exchange_send_failures_total");
        let (logs, _guard) = LogCapture::install();
        let warnings = || {
            logs.cluster_lines("WARN")
                .into_iter()
                .filter(|l| l.contains("exchange send failed"))
                .count()
        };

        let flap = |rounds: usize| {
            let r1 = Arc::clone(&r1);
            let mode = mode.clone();
            async move {
                for _ in 0..rounds {
                    r1.enqueue_partitioned("wf", "ex", "Order", &keyed_batch(), &mode)
                        .unwrap();
                    r1.flush_outbox("wf").await;
                    tokio::time::advance(BACKOFF_START).await;
                    assert_eq!(r1.flush_outbox("wf").await, 0, "the retry lands");
                }
            }
        };
        flap(20).await;
        assert_eq!(
            sender.attempts.load(Ordering::SeqCst),
            40,
            "each round fails once and then lands"
        );
        assert_eq!(warnings(), 1, "one warning inside the first 5 s");

        tokio::time::advance(BACKOFF_CAP).await;
        flap(1).await;
        assert_eq!(warnings(), 2, "the next failure past the cap warns again");
        #[cfg(feature = "metrics")]
        assert!(
            counter("saci_exchange_send_failures_total") - failures_before >= 21.0,
            "every failure is counted"
        );
    }

    /// A pinned ring keeps its members against `set_members`, and a second
    /// `pin_members` replaces it.
    #[test]
    fn pinned_ring_ignores_set_members() {
        let router = InMemoryExchangeMesh::new().add_router(1, members(&[1, 2, 3]));
        router.pin_members(members(&[2, 3]));
        router.set_members(members(&[1, 2, 3, 4]));
        let ids = |r: &ExchangeRouter| -> Vec<u64> {
            r.members_snapshot().into_iter().map(|(id, _)| id).collect()
        };
        assert_eq!(ids(&router), [2, 3]);
        router.pin_members(members(&[2, 3, 4]));
        assert_eq!(ids(&router), [2, 3, 4]);
        router.set_members(members(&[1]));
        assert_eq!(ids(&router), [2, 3, 4]);
    }

    #[test]
    fn single_member_ring_refuses_missing_hash_key() {
        let router = InMemoryExchangeMesh::new().add_router(1, members(&[1]));
        let mode = PartitionMode::Hash {
            keys: vec!["nope".into()],
        };
        assert!(
            router
                .enqueue_partitioned("wf", "ex", "Order", &make_large_batch(4, 4), &mode)
                .is_err()
        );
    }

    /// A corrupt Arrow IPC stream whose buffer spans trigger an assertion panic
    /// inside `arrow_ipc` must return an error without unwinding the task.
    #[test]
    fn ingest_envelope_catches_panicking_corrupt_ipc() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../packages/arrow-ipc-conformance/vectors/buffer_overruns_body.saci");
        let vector = std::fs::read(&path)
            .unwrap_or_else(|e| panic!("read conformance vector {}: {e}", path.display()));
        let len = u32::from_le_bytes(vector[..4].try_into().unwrap()) as usize;
        let frame = vector[4..4 + len].to_vec();

        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r1 = mesh.add_router(1, ring.clone());
        let r2 = mesh.add_router(2, ring);
        r2.register_workflow("wf");

        let err = r2
            .ingest_envelope(envelope(&r1, "wf", "ex", 1, frame))
            .expect_err("overrunning buffer must be refused");
        assert!(
            err.to_string().contains("exchange ingest IPC"),
            "unexpected error: {err}"
        );
        assert_eq!(r2.stats().batches_received, 0);
        assert_eq!(r2.inbox("wf", "ex", "Order").pending_rows(), 0);
    }

    /// When batches under a new ring are queued behind un-flushed entries from
    /// an earlier ring targeting the same node, re-routing preserves FIFO order.
    #[tokio::test]
    async fn reroute_stale_preserves_fifo_order_when_new_ring_entries_queued_before_flush() {
        let mesh = InMemoryExchangeMesh::new();
        let ring_a = members(&[1, 2, 3]);
        let r1 = mesh.add_router(1, ring_a.clone());
        let r2 = mesh.add_router(2, ring_a);
        r1.register_workflow("wf");
        r2.register_workflow("wf");

        let batch1 = make_large_batch(8, 8);
        let batch2 = RecordBatch::try_new(
            batch1.schema(),
            vec![
                Arc::new(StringArray::from(vec!["k0".to_string(); 8])) as ArrayRef,
                Arc::new(StringArray::from(vec!["xxxxxxxx".to_string(); 8])) as ArrayRef,
                Arc::new(Int64Array::from((8..16).collect::<Vec<i64>>())) as ArrayRef,
            ],
        )
        .unwrap();

        let mode = PartitionMode::Gather { target_ordinal: 1 };
        r1.enqueue_partitioned("wf", "ex", "Order", &batch1, &mode)
            .unwrap();

        let ring_b = members(&[1, 2]);
        r1.set_members(ring_b.clone());
        r2.set_members(ring_b);

        r1.enqueue_partitioned("wf", "ex", "Order", &batch2, &mode)
            .unwrap();

        assert_eq!(r1.flush_outbox("wf").await, 0);
        let received_in_order: Vec<i64> = r2
            .inbox("wf", "ex", "Order")
            .drain()
            .into_iter()
            .flat_map(|b| {
                b.column_by_name("val")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(received_in_order, (0..16).collect::<Vec<_>>());
    }

    /// An ingest racing `close_workflow` either lands before the close
    /// returns or is refused: no row arrives after it.
    #[test]
    fn close_workflow_fences_an_ingest_in_flight() {
        let ipc = encode_batch_ipc(&make_large_batch(4, 4)).unwrap();
        for _ in 0..500 {
            let mesh = InMemoryExchangeMesh::new();
            let ring = members(&[1, 2]);
            let r1 = mesh.add_router(1, ring.clone());
            let r2 = mesh.add_router(2, ring);
            r2.register_workflow("wf");
            let env = envelope(&r1, "wf", "ex", 1, ipc.clone());
            std::thread::scope(|s| {
                let ingest = s.spawn(|| r2.ingest_envelope(env));
                r2.close_workflow("wf");
                let after = r2.pending_rows("wf");
                let _ = ingest.join().unwrap();
                assert_eq!(r2.pending_rows("wf"), after);
            });
        }
    }

    /// A restarted sender starts its sequence again at 1 under a new epoch:
    /// the receiver accepts it, forgets the old epoch's entry and still
    /// drops a retry of the new envelope.
    #[test]
    fn restarted_sender_epoch_resets_dedup() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r1 = mesh.add_router(1, ring.clone());
        let r2 = mesh.add_router(2, ring);
        r2.register_workflow("wf");
        let ipc = encode_batch_ipc(&make_large_batch(5, 4)).unwrap();

        assert_eq!(
            r2.ingest_envelope(envelope(&r1, "wf", "ex", 100, ipc.clone()))
                .unwrap(),
            5
        );
        let mut restarted = envelope(&r1, "wf", "ex", 1, ipc);
        restarted.sender_epoch = r1.epoch.wrapping_add(1);
        assert_eq!(r2.ingest_envelope(restarted.clone()).unwrap(), 5);
        assert_eq!(r2.ingest_envelope(restarted).unwrap(), 0);

        assert_eq!(r2.last_seq.lock().unwrap().len(), 1);
        assert_eq!(r2.stats().duplicates_dropped, 1);
        assert_eq!(r2.inbox("wf", "ex", "Order").pending_rows(), 10);
    }

    /// A gather ordinal past the ring lands on the last voter.
    #[tokio::test]
    async fn gather_past_ring_reaches_last_voter() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2, 3]);
        let routers: Vec<_> = [1, 2, 3]
            .iter()
            .map(|id| mesh.add_router(*id, ring.clone()))
            .collect();
        for r in &routers {
            r.register_workflow("wf");
        }
        routers[0]
            .enqueue_partitioned(
                "wf",
                "ex",
                "Order",
                &make_large_batch(6, 4),
                &PartitionMode::Gather { target_ordinal: 9 },
            )
            .unwrap();
        assert_eq!(routers[0].flush_outbox("wf").await, 0);
        assert_eq!(routers[0].inbox("wf", "ex", "Order").pending_rows(), 0);
        assert_eq!(routers[1].inbox("wf", "ex", "Order").pending_rows(), 0);
        assert_eq!(
            vals(&routers[2].inbox("wf", "ex", "Order").drain()),
            (0..6).collect::<Vec<_>>()
        );
    }

    /// Delivers through `inner` except to `frozen`, whose sends never answer;
    /// counts the sends that reached `frozen`.
    struct FreezeSender {
        inner: Arc<dyn ExchangePeerSender>,
        frozen: u64,
        frozen_sends: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl ExchangePeerSender for FreezeSender {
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

    /// Holds every send until `gate` gets a permit; counts the sends started.
    struct GateSender {
        inner: Arc<dyn ExchangePeerSender>,
        gate: tokio::sync::Semaphore,
        started: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl ExchangePeerSender for GateSender {
        async fn send_exchange(
            &self,
            target_node_id: u64,
            target_addr: &str,
            env: ExchangeEnvelope,
        ) -> SaciResult<u32> {
            self.started.fetch_add(1, Ordering::SeqCst);
            self.gate
                .acquire()
                .await
                .expect("the gate is never closed")
                .forget();
            self.inner
                .send_exchange(target_node_id, target_addr, env)
                .await
        }
    }

    /// A ring change while a send is in flight keeps that head queued for its
    /// sender instead of re-partitioning it, so its rows arrive once.
    #[tokio::test]
    async fn reroute_keeps_in_flight_head() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r2 = mesh.add_router(2, ring.clone());
        let sender = Arc::new(GateSender {
            inner: Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>,
            gate: tokio::sync::Semaphore::new(0),
            started: std::sync::atomic::AtomicUsize::new(0),
        });
        let r1 = mesh.add_router_with_sender(
            1,
            ring,
            Arc::clone(&sender) as Arc<dyn ExchangePeerSender>,
        );
        r1.register_workflow("wf");
        r2.register_workflow("wf");

        let mode = PartitionMode::Gather { target_ordinal: 1 };
        r1.enqueue_partitioned("wf", "ex", "Order", &make_large_batch(4, 8), &mode)
            .unwrap();
        let first = {
            let r1 = Arc::clone(&r1);
            tokio::spawn(async move { r1.flush_outbox("wf").await })
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while sender.started.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "the first send never started");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        r1.set_members(members(&[1, 2, 3]));
        r1.flush_outbox("wf").await;
        sender.gate.add_permits(16);
        first.await.unwrap();
        r2.set_members(members(&[1, 2, 3]));

        assert_eq!(r1.flush_outbox("wf").await, 0);
        assert_eq!(r2.pending_rows("wf"), 4);
    }

    /// The `val`s of `batch` that `mode` over `width` partitions gives `ordinal`.
    fn vals_for_ordinal(batch: &RecordBatch, width: u32, ordinal: u32) -> Vec<i64> {
        let parts = partition_batch(batch, &hash_by_key(), width, 0).unwrap();
        vals(
            &parts
                .into_iter()
                .filter(|(ord, _)| *ord == ordinal)
                .map(|(_, part)| part)
                .collect::<Vec<_>>(),
        )
    }

    /// A flush that is stuck sending to a frozen peer does not stop a second
    /// flush from serving the idle peers, and the second one leaves the
    /// frozen peer's queue to the first: one sender per target.
    #[tokio::test]
    async fn a_second_flush_serves_idle_targets_while_a_frozen_peer_is_in_flight() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2, 3]);
        let r3 = mesh.add_router(3, ring.clone());
        let sender = Arc::new(FreezeSender {
            inner: Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>,
            frozen: 2,
            frozen_sends: std::sync::atomic::AtomicUsize::new(0),
        });
        let r1 = mesh.add_router_with_sender(
            1,
            ring,
            Arc::clone(&sender) as Arc<dyn ExchangePeerSender>,
        );
        r1.register_workflow("wf");
        r3.register_workflow("wf");

        let first = make_large_batch(64, 8);
        let second = RecordBatch::try_new(
            first.schema(),
            vec![
                Arc::clone(first.column(0)),
                Arc::clone(first.column(1)),
                Arc::new(Int64Array::from((64..128).collect::<Vec<i64>>())) as ArrayRef,
            ],
        )
        .unwrap();
        let first_for_3 = vals_for_ordinal(&first, 3, 2);
        let second_for_3 = vals_for_ordinal(&second, 3, 2);
        assert!(!first_for_3.is_empty() && !second_for_3.is_empty());

        r1.enqueue_partitioned("wf", "ex", "Order", &first, &hash_by_key())
            .unwrap();
        let stuck = {
            let r1 = Arc::clone(&r1);
            tokio::spawn(async move { r1.flush_outbox("wf").await })
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while sender.frozen_sends.load(Ordering::SeqCst) == 0
            || r3.pending_rows("wf") < first_for_3.len()
        {
            assert!(Instant::now() < deadline, "the first flush never got stuck");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        r1.enqueue_partitioned("wf", "ex", "Order", &second, &hash_by_key())
            .unwrap();
        let left = tokio::time::timeout(Duration::from_secs(2), r1.flush_outbox("wf"))
            .await
            .expect("a flush returns while one peer is frozen");
        assert!(left > 0, "the frozen peer's entries stay queued");
        assert_eq!(
            sender.frozen_sends.load(Ordering::SeqCst),
            1,
            "the frozen peer has one sender"
        );
        let mut expected = first_for_3;
        expected.extend(second_for_3);
        expected.sort_unstable();
        assert_eq!(vals(&r3.inbox("wf", "ex", "Order").drain()), expected);
        stuck.abort();
    }

    /// `has_flushable` is true for an idle target with queued entries, false
    /// while its send is in flight and while the target backs off.
    #[tokio::test]
    async fn has_flushable_follows_the_idle_due_targets() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let sender = Arc::new(FreezeSender {
            inner: Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>,
            frozen: 2,
            frozen_sends: std::sync::atomic::AtomicUsize::new(0),
        });
        let r1 = mesh.add_router_with_sender(
            1,
            ring,
            Arc::clone(&sender) as Arc<dyn ExchangePeerSender>,
        );
        r1.register_workflow("wf");
        assert!(!r1.has_flushable("wf"), "nothing queued");
        r1.enqueue_partitioned(
            "wf",
            "ex",
            "Order",
            &make_large_batch(64, 8),
            &hash_by_key(),
        )
        .unwrap();
        assert!(r1.has_flushable("wf"));
        let stuck = {
            let r1 = Arc::clone(&r1);
            tokio::spawn(async move { r1.flush_outbox("wf").await })
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while sender.frozen_sends.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "the flush never started");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(!r1.has_flushable("wf"), "the only target is being sent to");
        stuck.abort();
        let _ = stuck.await;
        assert!(
            r1.has_flushable("wf"),
            "an aborted flush releases its target"
        );
    }

    /// A slice of a large dictionary column encodes only the values its rows
    /// use, also when it is far below the chunk size.
    #[test]
    fn a_slice_of_a_large_dictionary_encodes_only_the_values_its_rows_use() {
        use arrow_array::types::Int32Type;
        use arrow_array::{DictionaryArray, Int32Array};

        let values = StringArray::from_iter_values((0..10_000).map(|i| format!("value-{i:0>56}")));
        let keys = Int32Array::from_iter_values(0..10_000);
        let column: ArrayRef =
            Arc::new(DictionaryArray::<Int32Type>::try_new(keys, Arc::new(values)).unwrap());
        let schema = Arc::new(Schema::new(vec![Field::new(
            "tag",
            column.data_type().clone(),
            false,
        )]));
        let part = RecordBatch::try_new(schema, vec![column])
            .unwrap()
            .slice(0, 100);

        let whole_dictionary = encode_batch_ipc(&part).unwrap().len();
        assert!(
            whole_dictionary > 500_000,
            "the writer sends the whole dictionary: {whole_dictionary}"
        );
        let chunks = split_batch_for_frame(&part, DEFAULT_EXCHANGE_CHUNK_BYTES).unwrap();
        assert_eq!(chunks.len(), 1);
        let (chunk, ipc) = &chunks[0];
        assert!(
            ipc.len() * 20 < whole_dictionary,
            "{} bytes for 100 rows of a {whole_dictionary} byte dictionary",
            ipc.len()
        );
        let decoded: Vec<RecordBatch> = StreamReader::try_new(Cursor::new(ipc.as_slice()), None)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(&decoded[0], chunk);
        assert_eq!(decoded[0].num_rows(), 100);
    }

    /// A hash key the batch lacks is refused whether or not the batch has
    /// rows, so a misconfigured exchange fails on its first empty batch too.
    #[test]
    fn empty_batch_with_missing_hash_key_is_refused() {
        let mesh = InMemoryExchangeMesh::new();
        let r1 = mesh.add_router(1, members(&[1, 2]));
        r1.register_workflow("wf");
        let empty = make_large_batch(0, 4);
        let missing = PartitionMode::Hash {
            keys: vec!["nope".to_string()],
        };

        let err = r1
            .enqueue_partitioned("wf", "ex", "Order", &empty, &missing)
            .expect_err("the missing key is refused on an empty batch");
        assert!(err.to_string().contains("nope"), "{err}");
        r1.enqueue_partitioned("wf", "ex", "Order", &empty, &hash_by_key())
            .expect("an empty batch with its key is a no-op");
        assert_eq!(r1.outbox_entries("wf"), 0);
    }
}
