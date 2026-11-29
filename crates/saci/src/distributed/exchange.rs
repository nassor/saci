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
//! sender, so a receiver that keeps the highest sequence it accepted per
//! `(sender, sender_epoch, workflow)` drops a retried envelope whose first copy
//! landed. Rows a receiver acknowledged sit in its memory and are lost if that
//! node crashes.
//!
//! ## Ring agreement
//!
//! Every envelope carries the sender's ring hash, FNV-1a over the sorted
//! member ids. A receiver refuses an envelope whose hash differs from its own,
//! so a slice partitioned under an old ring is never accepted by a node that
//! partitions under a new one. When the ring changes, `flush_outbox` first
//! re-partitions every queued entry under the new ring.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io::Cursor;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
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

/// Default byte capacity of one [`ExchangeInbox`], measured as the in-memory
/// size of the queued batches.
///
/// A peer whose envelope would take an inbox past this gets an error and
/// retries from its outbox, which is how backpressure reaches the sender.
pub const DEFAULT_INBOX_BYTES: usize = 256 * 1024 * 1024;

/// Most inboxes one router creates for envelopes arriving from peers.
///
/// Bounds the memory a peer can pin by inventing stage or component names.
pub const MAX_INBOXES: usize = 4096;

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
    use base64::Engine as _;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(d)?;
        base64::engine::general_purpose::STANDARD
            .decode(text)
            .map_err(serde::de::Error::custom)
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
    /// Target partition ordinal (`0..num_instances`).
    pub target_ordinal: u32,
    /// Per-sender, strictly increasing per workflow; the receiver drops any
    /// value it has already accepted.
    pub sequence: u64,
    /// Arrow IPC stream bytes, base64-encoded in the JSON frame.
    #[serde(with = "ipc_bytes_serde")]
    pub ipc_bytes: Vec<u8>,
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
        self.try_push_all(vec![batch])
    }

    /// Push every batch in `batches`, or none of them when together they
    /// would take a non-empty inbox past its byte capacity.
    fn try_push_all(&self, batches: Vec<RecordBatch>) -> SaciResult<()> {
        let incoming: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
        let mut queue = self.lock();
        if !queue.batches.is_empty() && queue.bytes + incoming > self.capacity_bytes {
            return Err(SaciError::generic(format!(
                "exchange inbox full ({} of {} bytes queued): backpressure applied",
                queue.bytes, self.capacity_bytes
            )));
        }
        for batch in batches {
            if batch.num_rows() > 0 {
                queue.bytes += batch.get_array_memory_size();
                queue.batches.push_back(batch);
            }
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

    /// In-memory bytes currently queued in this inbox.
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
#[derive(Debug, Default)]
pub struct TcpExchangeSender;

#[async_trait]
impl ExchangePeerSender for TcpExchangeSender {
    async fn send_exchange(
        &self,
        _target_node_id: u64,
        target_addr: &str,
        env: ExchangeEnvelope,
    ) -> SaciResult<u32> {
        #[cfg(feature = "distributed-raft")]
        {
            crate::distributed::consensus::transport::send_exchange_batch(target_addr, env).await
        }
        #[cfg(not(feature = "distributed-raft"))]
        {
            let _ = (target_addr, env);
            Err(SaciError::configuration(
                "TCP exchange transport requires the `distributed-raft` feature",
            ))
        }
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

    /// Make every send fail while `down`; the cluster DAG runner's tests use
    /// it to hold a peer unreachable.
    #[cfg(feature = "service-cluster")]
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

/// The member ring a router partitions over.
#[derive(Clone, Default)]
struct Ring {
    members: Vec<(u64, String)>,
    hash: u64,
}

impl Ring {
    fn new(members: BTreeMap<u64, String>) -> Self {
        let hash = ring_hash(members.keys().copied());
        Self {
            members: members.into_iter().collect(),
            hash,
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
    target_ordinal: u32,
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

    /// Override the maximum Arrow IPC byte payload per outbound frame (for testing).
    #[must_use]
    pub fn with_max_chunk_bytes(mut self, bytes: usize) -> Self {
        self.max_chunk_bytes = bytes.max(1024);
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

    /// Replace the member ring (`node_id -> addr`) and forget the dedup state
    /// of senders that left it.
    pub fn set_members(&self, members: BTreeMap<u64, String>) {
        let ring = Ring::new(members);
        self.last_seq
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(sender, _, _), _| ring.contains(*sender));
        *self.ring.write().unwrap_or_else(|e| e.into_inner()) = ring;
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

    fn bump_activity(&self) {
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
    /// run or has closed, from a sender outside the ring, partitioned under
    /// another ring, naming an undeclared `link:` stage, or needing a new inbox
    /// past [`MAX_INBOXES`]. Refuses, queueing nothing, an envelope whose IPC
    /// does not decode or whose batches do not fit the inbox.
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
        if !self.is_member(env.source_node_id) {
            return Err(SaciError::generic(format!(
                "exchange sender {} is not a member of this node's ring",
                env.source_node_id
            )));
        }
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

        let byte_len = env.ipc_bytes.len() as u64;
        let reader = StreamReader::try_new(Cursor::new(&env.ipc_bytes), None).map_err(|e| {
            SaciError::generic(format!("exchange ingest IPC stream decode failed: {e}"))
        })?;
        let mut batches = Vec::new();
        let mut total_rows: u32 = 0;
        for item in reader {
            let batch = item.map_err(|e| {
                SaciError::generic(format!("exchange ingest IPC batch decode failed: {e}"))
            })?;
            if batch.num_rows() > 0 {
                total_rows = total_rows.saturating_add(batch.num_rows() as u32);
                batches.push(batch);
            }
        }
        let batch_count = batches.len() as u64;

        {
            // Re-checked under the lock that records the sequence, so two
            // copies of one envelope arriving at once queue rows once.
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
            inbox.try_push_all(batches)?;
            last_seq.insert(sender_key, env.sequence);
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
            .fetch_add(byte_len, Ordering::Relaxed);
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
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let key = ExchangeKey::new(workflow_id, stage_id, component);
        let ring = self.ring();
        let queued = self.route(&key, mode, batch, &ring)?;
        self.queue_entries(&key.workflow_id, queued);
        Ok(())
    }

    /// Partition `batch` under `ring`, deliver local slices, and return the
    /// remote ones, encoded and chunked, keyed by target node.
    fn route(
        &self,
        key: &ExchangeKey,
        mode: &PartitionMode,
        batch: &RecordBatch,
        ring: &Ring,
    ) -> SaciResult<Vec<(u64, OutboxEntry)>> {
        let width = ring.members.len().max(1) as u32;
        let seed = self.round_robin.fetch_add(1, Ordering::Relaxed);
        let parts = partition_batch(batch, mode, width, seed)?;
        let mut queued = Vec::new();
        let mut broadcast_chunks: Option<Vec<(RecordBatch, Arc<Vec<u8>>)>> = None;
        for (ordinal, part) in parts {
            let target = match ring.members.get(ordinal as usize) {
                Some((id, _)) if *id != self.node_id => *id,
                _ => {
                    self.push_local(key, part);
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
            for (chunk, ipc_bytes) in chunks {
                queued.push((
                    target,
                    OutboxEntry {
                        key: key.clone(),
                        mode: mode.clone(),
                        batch: chunk,
                        target_ordinal: ordinal,
                        ring_hash: ring.hash,
                        sequence: 0,
                        ipc_bytes,
                    },
                ));
            }
        }
        Ok(queued)
    }

    fn encode_chunks(&self, batch: &RecordBatch) -> SaciResult<Vec<(RecordBatch, Arc<Vec<u8>>)>> {
        Ok(split_batch_for_frame(batch, self.max_chunk_bytes)?
            .into_iter()
            .map(|(chunk, bytes)| (chunk, Arc::new(bytes)))
            .collect())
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
        let stale: Vec<(u64, OutboxEntry)> = {
            let mut outbox = self.lock_outbox();
            let Some(targets) = outbox.get_mut(workflow_id) else {
                return;
            };
            let mut stale = Vec::new();
            for (target, queue) in targets.iter_mut() {
                if queue.entries.iter().all(|e| e.ring_hash == ring.hash) {
                    continue;
                }
                let (keep, old): (VecDeque<_>, VecDeque<_>) = queue
                    .entries
                    .drain(..)
                    .partition(|e| e.ring_hash == ring.hash);
                queue.entries = keep;
                stale.extend(old.into_iter().map(|entry| (*target, entry)));
            }
            targets.retain(|_, queue| !queue.entries.is_empty());
            stale
        };
        if stale.is_empty() {
            return;
        }

        let mut requeued = Vec::new();
        for (target, entry) in stale {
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
                        workflow = %workflow_id,
                        target,
                        error = %_e,
                        "exchange re-route failed; keeping the entry for its old target"
                    );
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
    /// failed send stops that target for this call and backs it off. Never
    /// holds the outbox lock across a send.
    pub async fn flush_outbox(&self, workflow_id: &str) -> usize {
        self.reroute_stale(workflow_id);
        let ring = self.ring();
        let now = Instant::now();
        let due: Vec<(u64, String)> = {
            let outbox = self.lock_outbox();
            outbox
                .get(workflow_id)
                .map(|targets| {
                    targets
                        .iter()
                        .filter(|(_, q)| {
                            !q.entries.is_empty() && q.next_attempt.is_none_or(|at| at <= now)
                        })
                        .filter_map(|(target, _)| {
                            ring.addr(*target).map(|addr| (*target, addr.to_string()))
                        })
                        .collect()
                })
                .unwrap_or_default()
        };
        join_all(
            due.iter()
                .map(|(target, addr)| self.flush_target(workflow_id, *target, addr, ring.hash)),
        )
        .await;
        self.outbox_entries(workflow_id)
    }

    async fn flush_target(&self, workflow_id: &str, target: u64, addr: &str, ring_hash: u64) {
        loop {
            let entry = {
                let mut outbox = self.lock_outbox();
                let Some(queue) = outbox.get_mut(workflow_id).and_then(|t| t.get_mut(&target))
                else {
                    return;
                };
                match queue.entries.front() {
                    Some(head) if head.ring_hash == ring_hash => queue.entries.pop_front(),
                    _ => None,
                }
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
                target_ordinal: entry.target_ordinal,
                sequence: entry.sequence,
                ipc_bytes: entry.ipc_bytes.as_ref().clone(),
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
                        queue.failures = 0;
                        queue.backoff = Duration::ZERO;
                        queue.next_attempt = None;
                    }
                }
                Err(_e) => {
                    let mut outbox = self.lock_outbox();
                    let queue = outbox
                        .entry(workflow_id.to_string())
                        .or_default()
                        .entry(target)
                        .or_default();
                    queue.entries.push_front(entry);
                    queue.failures = queue.failures.saturating_add(1);
                    queue.backoff = if queue.failures == 1 {
                        BACKOFF_START
                    } else {
                        (queue.backoff * 2).min(BACKOFF_CAP)
                    };
                    queue.next_attempt = Some(Instant::now() + queue.backoff);
                    #[cfg(feature = "tracing")]
                    if queue.failures == 1 || queue.backoff == BACKOFF_CAP {
                        tracing::warn!(
                            workflow = %workflow_id,
                            target,
                            error = %_e,
                            queued = queue.entries.len(),
                            "exchange send failed; keeping the batch in the outbox"
                        );
                    }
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

/// Encode `batch` into one or more Arrow IPC stream payloads each bounded by
/// `max_bytes`, completely independent of Raft's 1 MiB
/// [`MAX_LOG_ENTRY_BYTES`](super::MAX_LOG_ENTRY_BYTES) cap.
///
/// Oversized batches are pre-sliced using estimated array memory size so each
/// slice is normally encoded once, falling back to binary halving only if an
/// individual slice's IPC stream exceeds `max_bytes`. A single row larger than
/// `max_bytes` is returned as one payload.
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
    let est_bytes = batch.get_array_memory_size();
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
    let ipc = encode_batch_ipc(batch)?;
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
            target_ordinal: 0,
            sequence,
            ipc_bytes,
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
    #[tokio::test]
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
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(r1.flush_outbox("wf").await > 0);
        tokio::time::sleep(Duration::from_millis(120)).await;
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
    fn ingest_refuses_unknown_workflow_closed_workflow_non_member_and_ring_mismatch() {
        let mesh = InMemoryExchangeMesh::new();
        let ring = members(&[1, 2]);
        let r1 = mesh.add_router(1, ring.clone());
        let r2 = mesh.add_router(2, ring);
        let outsider = ExchangeRouter::new(9, members(&[1, 2, 9]));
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

        assert!(
            refusal(envelope(&outsider, "wf", "ex", 1, ipc.clone()))
                .contains("exchange sender 9 is not a member of this node's ring")
        );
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
        let size = one.get_array_memory_size();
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
            target_ordinal: 0,
            sequence: 7,
            ipc_bytes: raw.clone(),
        };
        let encoded = serde_json::to_vec(&env).unwrap();
        // Base64 expands 4096 bytes to ~5464 bytes, far less than ~16 KB integer arrays.
        assert!(
            encoded.len() < 6_000,
            "unexpected JSON size {}",
            encoded.len()
        );
        let decoded: ExchangeEnvelope = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded.ipc_bytes, raw);
    }
}
