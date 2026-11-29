//! Direct peer-to-peer distributed shuffle / exchange layer.
//!
//! [`ExchangeRouter`] partitions Arrow [`RecordBatch`]es across active cluster
//! peers using [`partition_batch`] (`Hash`, `RoundRobin`, `Broadcast`, `Gather`)
//! and delivers each slice directly to the owning peer's [`ExchangeInbox`] over
//! pooled TCP connections (or local memory for self-targeted slices), bypassing
//! Raft consensus and its 1 MiB [`MAX_LOG_ENTRY_BYTES`](super::MAX_LOG_ENTRY_BYTES)
//! log-entry limit.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io::Cursor;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use async_trait::async_trait;
use futures_util::future::try_join_all;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::error::{SaciError, SaciResult};
use crate::partition::{KeyPartition, PartitionMode, partition_batch};

/// Default soft chunk limit (4 MiB) per TCP exchange frame when splitting
/// oversized batches for direct peer-to-peer streaming.
///
/// Well above Raft's 1 MiB `MAX_LOG_ENTRY_BYTES` cap and well below the 16 MiB
/// TCP transport `MAX_FRAME_BYTES` ceiling.
pub const DEFAULT_EXCHANGE_CHUNK_BYTES: usize = 4 * 1024 * 1024;

/// Default queue capacity (batches) per [`ExchangeInbox`] before producers
/// receive a backpressure error.
pub const DEFAULT_INBOX_CAPACITY: usize = 1024;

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
        if s.is_human_readable() {
            let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
            s.serialize_str(&encoded)
        } else {
            serde_bytes::serialize(bytes, s)
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Base64(String),
            #[serde(with = "serde_bytes")]
            Raw(Vec<u8>),
        }
        match Wire::deserialize(d)? {
            Wire::Base64(text) => base64::engine::general_purpose::STANDARD
                .decode(text)
                .map_err(serde::de::Error::custom),
            Wire::Raw(raw) => Ok(raw),
        }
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
    /// Target partition ordinal (`0..num_instances`).
    pub target_ordinal: u32,
    /// Monotonic sequence number from the sender.
    pub sequence: u64,
    /// Arrow IPC stream bytes (base64-encoded in JSON frames to keep overhead ~1.33x).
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
}

impl ExchangeStats {
    fn snapshot(&self) -> ExchangeStatsSnapshot {
        ExchangeStatsSnapshot {
            batches_sent: self.batches_sent.load(Ordering::Relaxed),
            rows_sent: self.rows_sent.load(Ordering::Relaxed),
            bytes_sent: self.bytes_sent.load(Ordering::Relaxed),
            batches_received: self.batches_received.load(Ordering::Relaxed),
            rows_received: self.rows_received.load(Ordering::Relaxed),
            bytes_received: self.bytes_received.load(Ordering::Relaxed),
            local_batches: self.local_batches.load(Ordering::Relaxed),
            local_rows: self.local_rows.load(Ordering::Relaxed),
        }
    }
}

/// Bounded in-memory queue for incoming partitioned [`RecordBatch`]es on a single
/// `(workflow_id, stage_id, component)` stream.
pub struct ExchangeInbox {
    queue: Mutex<VecDeque<RecordBatch>>,
    notify: Notify,
    capacity: usize,
}

impl Default for ExchangeInbox {
    fn default() -> Self {
        Self::new(DEFAULT_INBOX_CAPACITY)
    }
}

impl ExchangeInbox {
    /// Create an inbox with the given batch capacity.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            queue: Mutex::new(VecDeque::with_capacity(capacity.min(64))),
            notify: Notify::new(),
            capacity: capacity.max(1),
        }
    }

    /// Attempt to push a [`RecordBatch`] into the inbox without evicting queued
    /// work, returning an error if `capacity` is reached so senders observe
    /// backpressure instead of silently losing rows.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Generic`] when the inbox already holds `capacity`
    /// batches.
    pub fn try_push(&self, batch: RecordBatch) -> SaciResult<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        {
            let mut guard = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            if guard.len() >= self.capacity {
                return Err(SaciError::generic(format!(
                    "exchange inbox full (capacity={}): backpressure applied",
                    self.capacity
                )));
            }
            guard.push_back(batch);
        }
        self.notify.notify_waiters();
        Ok(())
    }

    /// Push a [`RecordBatch`] into the inbox and wake any waiting reader.
    ///
    /// Evicts the oldest queued batch if `capacity` is already reached; prefer
    /// [`Self::try_push`] when backpressure should be propagated to producers.
    pub fn push(&self, batch: RecordBatch) {
        if batch.num_rows() == 0 {
            return;
        }
        {
            let mut guard = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            if guard.len() >= self.capacity {
                guard.pop_front();
            }
            guard.push_back(batch);
        }
        self.notify.notify_waiters();
    }

    /// Drain all currently queued [`RecordBatch`]es without blocking.
    #[must_use]
    pub fn drain(&self) -> Vec<RecordBatch> {
        let mut guard = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        guard.drain(..).collect()
    }

    /// Total rows currently queued in this inbox.
    #[must_use]
    pub fn pending_rows(&self) -> usize {
        let guard = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        guard.iter().map(RecordBatch::num_rows).sum()
    }

    /// Wait up to `timeout` for at least one batch, returning `None` on timeout.
    pub async fn next_batch(&self, timeout: Duration) -> Option<RecordBatch> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            {
                let mut guard = self.queue.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(batch) = guard.pop_front() {
                    return Some(batch);
                }
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            let _ = tokio::time::timeout(remaining, self.notify.notified()).await;
        }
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

/// Peer-to-peer Arrow batch shuffle router for a cluster node.
///
/// Tracks the live sorted member map (`node_id -> addr`), routes partitioned
/// slices to either local [`ExchangeInbox`]es (zero copy) or remote peers over
/// [`ExchangePeerSender`] (bypassing Raft's 1 MiB log-entry cap), and exposes
/// incoming batches per `(workflow_id, stage_id, component)`.
pub struct ExchangeRouter {
    node_id: u64,
    members: RwLock<BTreeMap<u64, String>>,
    inboxes: RwLock<HashMap<ExchangeKey, Arc<ExchangeInbox>>>,
    notify: Notify,
    sequence: AtomicU64,
    stats: ExchangeStats,
    sender: Arc<dyn ExchangePeerSender>,
    max_chunk_bytes: usize,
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
            members: RwLock::new(members),
            inboxes: RwLock::new(HashMap::new()),
            notify: Notify::new(),
            sequence: AtomicU64::new(1),
            stats: ExchangeStats::default(),
            sender,
            max_chunk_bytes: DEFAULT_EXCHANGE_CHUNK_BYTES,
        }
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

    /// Update the active sorted member map (`node_id -> addr`).
    pub fn set_members(&self, members: BTreeMap<u64, String>) {
        *self.members.write().unwrap_or_else(|e| e.into_inner()) = members;
    }

    /// Snapshot the current sorted member list.
    #[must_use]
    pub fn members_snapshot(&self) -> Vec<(u64, String)> {
        self.members
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(id, addr)| (*id, addr.clone()))
            .collect()
    }

    /// Compute this node's current [`KeyPartition`] ordinal and cluster width
    /// from the live member map.
    #[must_use]
    pub fn current_partition(&self) -> KeyPartition {
        let guard = self.members.read().unwrap_or_else(|e| e.into_inner());
        let num_instances = guard.len().max(1) as u32;
        let ordinal = guard.keys().position(|&id| id == self.node_id).unwrap_or(0) as u32;
        KeyPartition::new(ordinal, num_instances)
    }

    /// Return `true` when any inbox belonging to `workflow_id` currently holds queued rows.
    #[must_use]
    pub fn has_pending_workflow(&self, workflow_id: &str) -> bool {
        self.inboxes
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(k, _)| k.workflow_id == workflow_id)
            .any(|(_, inbox)| inbox.pending_rows() > 0)
    }

    /// Return `true` when any inbox belonging to `(workflow_id, stage_id)`
    /// currently holds queued rows.
    #[must_use]
    pub fn has_pending_stage(&self, workflow_id: &str, stage_id: &str) -> bool {
        self.inboxes
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(k, _)| k.workflow_id == workflow_id && k.stage_id == stage_id)
            .any(|(_, inbox)| inbox.pending_rows() > 0)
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

    /// Wait up to `timeout` for any incoming or local exchange inbox write on this router.
    pub async fn wait_for_activity(&self, timeout: Duration) {
        let _ = tokio::time::timeout(timeout, self.notify.notified()).await;
    }

    /// Return (creating if absent) the [`ExchangeInbox`] for `(workflow_id, stage_id, component)`.
    pub fn inbox(&self, workflow_id: &str, stage_id: &str, component: &str) -> Arc<ExchangeInbox> {
        let key = ExchangeKey::new(workflow_id, stage_id, component);
        if let Some(existing) = self
            .inboxes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            .cloned()
        {
            return existing;
        }
        let mut guard = self.inboxes.write().unwrap_or_else(|e| e.into_inner());
        guard
            .entry(key)
            .or_insert_with(|| Arc::new(ExchangeInbox::default()))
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

    /// Drain all currently queued batches across every inbox belonging to `workflow_id`.
    ///
    /// Returns `(stage_id, component, batches)`.
    #[must_use]
    pub fn drain_workflow(&self, workflow_id: &str) -> Vec<(String, String, Vec<RecordBatch>)> {
        let entries: Vec<(ExchangeKey, Arc<ExchangeInbox>)> = self
            .inboxes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(k, _)| k.workflow_id == workflow_id)
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        let mut out = Vec::new();
        for (key, inbox) in entries {
            let drained = inbox.drain();
            if !drained.is_empty() {
                out.push((key.stage_id, key.component, drained));
            }
        }
        out
    }

    /// Decode an incoming [`ExchangeEnvelope`] from a remote peer and enqueue its
    /// [`RecordBatch`]es into the matching [`ExchangeInbox`].
    pub fn ingest_envelope(&self, env: ExchangeEnvelope) -> SaciResult<u32> {
        let byte_len = env.ipc_bytes.len() as u64;
        let mut cursor = Cursor::new(&env.ipc_bytes);
        let reader = StreamReader::try_new(&mut cursor, None).map_err(|e| {
            SaciError::generic(format!("exchange ingest IPC stream decode failed: {e}"))
        })?;
        let inbox = self.inbox(&env.workflow_id, &env.stage_id, &env.component);
        let mut total_rows: u32 = 0;
        let mut batch_count: u64 = 0;
        for item in reader {
            let batch = item.map_err(|e| {
                SaciError::generic(format!("exchange ingest IPC batch decode failed: {e}"))
            })?;
            let rows = batch.num_rows();
            if rows > 0 {
                inbox.try_push(batch)?;
                total_rows = total_rows.saturating_add(rows as u32);
                batch_count += 1;
            }
        }
        if batch_count > 0 {
            self.notify.notify_waiters();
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

    /// Partition `batch` according to `mode` across the active cluster members,
    /// deliver remote slices directly to peers (chunking any oversized slice
    /// without going through Raft), enqueue local slices directly into this
    /// node's inbox, and drain this node's inbox for `(workflow_id, stage_id, component)`.
    pub async fn shuffle_batch(
        &self,
        workflow_id: &str,
        stage_id: &str,
        component: &str,
        batch: &RecordBatch,
        mode: &PartitionMode,
    ) -> SaciResult<Vec<RecordBatch>> {
        self.send_partitioned(workflow_id, stage_id, component, batch, mode)
            .await?;
        Ok(self.inbox(workflow_id, stage_id, component).drain())
    }

    /// Partition `batch` and route slices to local/remote peer inboxes without
    /// draining the local inbox.
    pub async fn send_partitioned(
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
        let members = self.members_snapshot();
        let num_partitions = members.len().max(1) as u32;
        let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
        let partitions = partition_batch(batch, mode, num_partitions, seq)?;

        let mut remote_sends = Vec::new();
        for (target_ordinal, part_batch) in partitions {
            let target_member = members.get(target_ordinal as usize);
            let is_local = match target_member {
                None => true,
                Some((id, _)) => *id == self.node_id,
            };

            if is_local {
                let rows = part_batch.num_rows() as u64;
                self.inbox(workflow_id, stage_id, component)
                    .try_push(part_batch)?;
                self.notify.notify_waiters();
                self.stats.local_batches.fetch_add(1, Ordering::Relaxed);
                self.stats.local_rows.fetch_add(rows, Ordering::Relaxed);
                continue;
            }

            let (target_node_id, target_addr) = target_member.expect("checked Some above").clone();
            let chunks = split_batch_for_frame(&part_batch, self.max_chunk_bytes)?;
            let sender = Arc::clone(&self.sender);
            let source_node_id = self.node_id;
            let seq_base = self
                .sequence
                .fetch_add(chunks.len() as u64, Ordering::Relaxed);
            remote_sends.push(async move {
                let mut sent_batches = 0u64;
                let mut sent_rows = 0u64;
                let mut sent_bytes = 0u64;
                for (offset, (chunk_batch, ipc_bytes)) in chunks.into_iter().enumerate() {
                    let byte_len = ipc_bytes.len() as u64;
                    let row_len = chunk_batch.num_rows() as u64;
                    let env = ExchangeEnvelope {
                        workflow_id: workflow_id.to_string(),
                        stage_id: stage_id.to_string(),
                        component: component.to_string(),
                        source_node_id,
                        target_ordinal,
                        sequence: seq_base + offset as u64,
                        ipc_bytes,
                    };
                    sender
                        .send_exchange(target_node_id, &target_addr, env)
                        .await?;
                    sent_batches += 1;
                    sent_rows += row_len;
                    sent_bytes += byte_len;
                }
                Ok::<(u64, u64, u64), SaciError>((sent_batches, sent_rows, sent_bytes))
            });
        }

        if !remote_sends.is_empty() {
            for (b, r, bytes) in try_join_all(remote_sends).await? {
                self.stats.batches_sent.fetch_add(b, Ordering::Relaxed);
                self.stats.rows_sent.fetch_add(r, Ordering::Relaxed);
                self.stats.bytes_sent.fetch_add(bytes, Ordering::Relaxed);
            }
        }
        Ok(())
    }

    /// Snapshot cumulative exchange counters.
    #[must_use]
    pub fn stats(&self) -> ExchangeStatsSnapshot {
        self.stats.snapshot()
    }
}

/// Encode `batch` into one or more Arrow IPC stream payloads each bounded by
/// `max_bytes`, completely independent of Raft's 1 MiB
/// [`MAX_LOG_ENTRY_BYTES`](super::MAX_LOG_ENTRY_BYTES) cap.
///
/// Oversized batches are pre-sliced using estimated array memory size so each
/// slice is normally encoded once, falling back to binary halving only if an
/// individual slice's IPC stream exceeds `max_bytes`.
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

    #[tokio::test]
    async fn exchange_shuffles_over_one_mib_without_raft() {
        let mesh = InMemoryExchangeMesh::new();
        let members = BTreeMap::from([
            (1, "127.0.0.1:9101".to_string()),
            (2, "127.0.0.1:9102".to_string()),
            (3, "127.0.0.1:9103".to_string()),
        ]);
        let r1 = mesh.add_router(1, members.clone());
        let r2 = mesh.add_router(2, members.clone());
        let r3 = mesh.add_router(3, members);

        // ~2.4 MiB raw payload: exceeds Raft's 1 MiB MAX_LOG_ENTRY_BYTES cap.
        let batch = make_large_batch(2_400, 1_024);
        let raw_ipc = encode_batch_ipc(&batch).unwrap();
        assert!(
            raw_ipc.len() > crate::distributed::partition::MAX_LOG_ENTRY_BYTES,
            "test fixture must exceed MAX_LOG_ENTRY_BYTES, got {} bytes",
            raw_ipc.len()
        );

        let local_r1 = r1
            .shuffle_batch(
                "wf",
                "ex1",
                "Order",
                &batch,
                &PartitionMode::Hash {
                    keys: vec!["key".to_string()],
                },
            )
            .await
            .unwrap();
        let r2_batches = r2.inbox("wf", "ex1", "Order").drain();
        let r3_batches = r3.inbox("wf", "ex1", "Order").drain();

        let total_rows: usize = local_r1
            .iter()
            .chain(r2_batches.iter())
            .chain(r3_batches.iter())
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(total_rows, batch.num_rows());
        assert!(r1.stats().bytes_sent > 0);
        assert!(r2.stats().rows_received + r3.stats().rows_received > 0);
    }

    #[tokio::test]
    async fn exchange_splits_oversized_partition_across_multiple_frames() {
        let mesh = InMemoryExchangeMesh::new();
        let members = BTreeMap::from([
            (1, "127.0.0.1:9201".to_string()),
            (2, "127.0.0.1:9202".to_string()),
        ]);
        let r1 = mesh.add_router(1, members.clone());
        let r2 = mesh.add_router(2, members);

        let batch = make_large_batch(200, 512);
        // Set a small chunk threshold on a Broadcast shuffle so r2 gets multiple frames.
        let small_router = ExchangeRouter::with_sender(
            1,
            BTreeMap::from([
                (1, "127.0.0.1:9201".to_string()),
                (2, "127.0.0.1:9202".to_string()),
            ]),
            Arc::clone(&mesh) as Arc<dyn ExchangePeerSender>,
        )
        .with_max_chunk_bytes(8 * 1024);

        let _ = small_router
            .shuffle_batch("wf", "ex", "Order", &batch, &PartitionMode::Broadcast)
            .await
            .unwrap();
        let r2_batches = r2.inbox("wf", "ex", "Order").drain();
        assert!(r2_batches.len() > 1, "expected multi-frame split");
        assert_eq!(
            r2_batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            200
        );
        drop(r1);
    }

    #[test]
    fn inbox_try_push_applies_backpressure_and_base64_wire_stays_compact() {
        let inbox = ExchangeInbox::new(2);
        let b = make_large_batch(4, 16);
        inbox.try_push(b.clone()).unwrap();
        inbox.try_push(b.clone()).unwrap();
        let err = inbox.try_push(b).unwrap_err();
        assert!(err.to_string().contains("backpressure"), "{err}");
        assert_eq!(inbox.drain().len(), 2);

        let raw = vec![0xAB; 4096];
        let env = ExchangeEnvelope {
            workflow_id: "wf".to_string(),
            stage_id: "s".to_string(),
            component: "Order".to_string(),
            source_node_id: 1,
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
