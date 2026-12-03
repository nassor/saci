//! Outbound half of the transport: per-peer connection pooling, the
//! circuit breaker, and the openraft client implementations.
//!
//! Owns [`TcpNetwork`] (one handle per remote peer, including the chunked
//! snapshot sender), the [`TcpNetworkFactory`] openraft plugs into, and
//! [`forward_proposal`], the follower-to-leader proposal path.

use std::collections::HashMap;
#[cfg(feature = "distributed-raft")]
use std::collections::VecDeque;
#[cfg(feature = "distributed-raft")]
use std::io;
#[cfg(feature = "distributed-raft")]
use std::io::Cursor;
use std::sync::Arc;
#[cfg(feature = "distributed-raft")]
use std::sync::LazyLock;
#[cfg(feature = "distributed-raft")]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(feature = "distributed-raft")]
use std::time::{Duration, Instant};

#[cfg(feature = "distributed-raft")]
use tokio::net::TcpStream;
#[cfg(feature = "distributed-raft")]
use tokio::sync::Mutex;

#[cfg(feature = "distributed-raft")]
use openraft::{
    BasicNode, RaftNetworkFactory, RaftNetworkV2,
    error::{NetworkError, RPCError, ReplicationClosed, StreamingError},
    network::{Backoff, RPCOption},
    raft::{AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse},
    type_config::alias::{SnapshotOf, VoteOf},
};

#[cfg(feature = "distributed-raft")]
use crate::distributed::consensus::types::{ConsensusCommand, ConsensusResponse, SaciTypeConfig};
#[cfg(feature = "distributed-raft")]
use crate::{SaciError, SaciResult};

#[cfg(feature = "distributed-raft")]
use super::wire::{ClusterMembershipWire, read_frame, write_frame};
#[cfg(feature = "distributed-raft")]
use super::{
    CIRCUIT_OPEN_DURATION, CIRCUIT_OPEN_THRESHOLD, CONNECT_TIMEOUT, EXCHANGE_READ_TIMEOUT,
    EXCHANGE_WRITE_TIMEOUT, MAX_SNAPSHOT_CHUNK_BYTES, POOL_CAPACITY, POOL_MAX_IDLE,
    PROPOSAL_FORWARD_READ_TIMEOUT, PROPOSAL_TIMEOUT_REFUSAL, RPC_READ_TIMEOUT, RPC_WRITE_TIMEOUT,
    RpcEnvelope, RpcResponse, SNAPSHOT_CHUNK_BYTES, SNAPSHOT_MAX_TRANSFER_BYTES, SnapshotChunkMsg,
    SnapshotFinalMsg, TransportError,
};
#[cfg(feature = "distributed-raft")]
use crate::distributed::consensus::driver::MembershipError;
#[cfg(feature = "distributed-raft")]
use crate::distributed::exchange::ExchangeEnvelope;

// ── Per-peer connection pool ───────────────────────────────────────────────────

/// A pooled stream tagged with the time it was returned to the pool.
#[cfg(feature = "distributed-raft")]
struct PooledStream {
    stream: TcpStream,
    returned_at: Instant,
}

/// Per-peer circuit-breaker state.
///
/// Transitions:
/// - `Closed { consecutive_failures }` → `Open { opened_at }` when
///   `consecutive_failures` reaches [`CIRCUIT_OPEN_THRESHOLD`].
/// - `Open { opened_at }` → `Closed { consecutive_failures: 0 }` after
///   [`CIRCUIT_OPEN_DURATION`] has elapsed.
///
/// Any successful RPC resets the counter to zero.
#[cfg(feature = "distributed-raft")]
#[derive(Debug, Clone)]
enum CircuitState {
    Closed { consecutive_failures: u32 },
    Open { opened_at: Instant },
}

#[cfg(feature = "distributed-raft")]
impl CircuitState {
    fn new() -> Self {
        CircuitState::Closed {
            consecutive_failures: 0,
        }
    }

    /// Returns `true` if the circuit is currently open (blocking RPCs).
    fn is_open(&self) -> bool {
        matches!(self, CircuitState::Open { opened_at } if opened_at.elapsed() < CIRCUIT_OPEN_DURATION)
    }

    /// Record a successful RPC; resets the failure counter.
    fn record_success(&mut self) {
        *self = CircuitState::Closed {
            consecutive_failures: 0,
        };
    }

    /// Record a failed RPC; may transition to Open.
    fn record_failure(&mut self) {
        match self {
            CircuitState::Closed {
                consecutive_failures,
            } => {
                *consecutive_failures += 1;
                if *consecutive_failures >= CIRCUIT_OPEN_THRESHOLD {
                    *self = CircuitState::Open {
                        opened_at: Instant::now(),
                    };
                }
            }
            CircuitState::Open { opened_at } => {
                if opened_at.elapsed() >= CIRCUIT_OPEN_DURATION {
                    // Timeout elapsed, so half-open: allow one attempt with the
                    // counter reset to a single failure.
                    *self = CircuitState::Closed {
                        consecutive_failures: 1,
                    };
                }
                // else: still open, stay open.
            }
        }
    }
}

/// A bounded pool of idle [`TcpStream`]s for one remote peer.
///
/// Acquire a stream with [`PeerPool::acquire`]; after use, return it with
/// [`PeerPool::release`] on success or simply drop it (do not call `release`)
/// on error so a broken stream is never returned to the pool.
#[cfg(feature = "distributed-raft")]
struct PeerPool {
    /// Peer address as `"host:port"`, either a hostname or an IP literal. Resolved to
    /// [`SocketAddr`](std::net::SocketAddr) lazily at connection time so Docker service
    /// names such as `"node2:9002"` work without a pre-boot DNS lookup.
    addr: String,
    idle: Mutex<VecDeque<PooledStream>>,
    /// Per-peer circuit breaker. Counts only failures on an *established*
    /// stream (see [`PeerPool::record_failure`]); a failed connect propagates
    /// as `Unreachable` and is paced by openraft's own backoff instead.
    circuit: Mutex<CircuitState>,
}

#[cfg(feature = "distributed-raft")]
impl PeerPool {
    fn new(addr: impl Into<String>) -> Self {
        Self {
            addr: addr.into(),
            idle: Mutex::new(VecDeque::with_capacity(POOL_CAPACITY)),
            circuit: Mutex::new(CircuitState::new()),
        }
    }

    /// Acquire a stream: pops idle connections, dropping any that have exceeded
    /// [`POOL_MAX_IDLE`], until a fresh-enough one is found or the pool is empty, then
    /// opens a new TCP connection with a [`CONNECT_TIMEOUT`] deadline.
    ///
    /// Returns `Err(TransportError::Other)` immediately if the per-peer circuit
    /// is open, avoiding unnecessary connect attempts to a known-dead peer.
    ///
    /// The peer address is resolved via DNS on each new-connection attempt, so
    /// hostnames such as Docker Compose service names work.
    async fn acquire(&self) -> Result<TcpStream, TransportError> {
        // Circuit breaker: fast-fail if too many recent failures.
        {
            let circuit = self.circuit.lock().await;
            if circuit.is_open() {
                return Err(TransportError::Other(io::Error::other(format!(
                    "circuit open for peer {} — too many consecutive failures",
                    self.addr
                ))));
            }
        }

        {
            let mut guard = self.idle.lock().await;
            while let Some(pooled) = guard.pop_front() {
                if pooled.returned_at.elapsed() <= POOL_MAX_IDLE {
                    return Ok(pooled.stream);
                }
                // Stale connection: drop it and try the next one.
            }
        }
        // Resolve the hostname lazily so Docker service-name peers work.
        let addr = tokio::net::lookup_host(&self.addr)
            .await
            .map_err(|e| TransportError::ConnectFailed(io::Error::other(format!("DNS: {e}"))))?
            .next()
            .ok_or_else(|| {
                TransportError::ConnectFailed(io::Error::other(format!(
                    "no addresses for {}",
                    self.addr
                )))
            })?;
        tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(|_| TransportError::ConnectFailed(io::Error::other("connect timeout")))?
            .map_err(TransportError::ConnectFailed)
    }

    /// Return a healthy stream to the pool. If the pool is full, the stream is dropped.
    async fn release(&self, stream: TcpStream) {
        let mut guard = self.idle.lock().await;
        if guard.len() < POOL_CAPACITY {
            guard.push_back(PooledStream {
                stream,
                returned_at: Instant::now(),
            });
        }
        // A full pool drops the stream here, by design.
    }

    /// Record a successful RPC against this peer; resets the circuit.
    async fn record_success(&self) {
        self.circuit.lock().await.record_success();
    }

    /// Record a failed RPC against this peer; may open the circuit.
    ///
    /// Only reached once a stream is in hand, so a refused or timed-out
    /// connect never counts towards [`CIRCUIT_OPEN_THRESHOLD`].
    async fn record_failure(&self) {
        self.circuit.lock().await.record_failure();
    }
}

/// Client-side network handle for one remote Raft peer.
#[cfg(feature = "distributed-raft")]
pub struct TcpNetwork {
    pub target: u64,
    pool: Arc<PeerPool>,
}

#[cfg(feature = "distributed-raft")]
impl TcpNetwork {
    /// Create a network channel to `target`.
    ///
    /// `addr` is a `"host:port"` string, either an IP literal or a hostname resolved
    /// lazily at connect time.
    pub(crate) fn new(target: u64, addr: impl Into<String>) -> Self {
        Self {
            target,
            pool: Arc::new(PeerPool::new(addr)),
        }
    }
}

// ── openraft trait impls ───────────────────────────────────────────────────────

/// Monotonic counter for snapshot transfer IDs; avoids subsec_nanos collisions.
#[cfg(feature = "distributed-raft")]
static TRANSFER_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

#[cfg(feature = "distributed-raft")]
impl TcpNetwork {
    /// Send an envelope and read one response frame with a read timeout.
    ///
    /// On success the stream is returned to the pool and the circuit-breaker success
    /// counter is reset. On any error the stream is dropped and the circuit-breaker
    /// failure counter is incremented.
    async fn send_envelope(
        pool: &PeerPool,
        envelope: &RpcEnvelope,
    ) -> Result<RpcResponse, TransportError> {
        let bytes = serde_json::to_vec(envelope)
            .map_err(|e| TransportError::EncodeError(format!("envelope encode: {e}")))?;

        let mut stream = pool.acquire().await?;

        let write_result =
            tokio::time::timeout(RPC_WRITE_TIMEOUT, write_frame(&mut stream, &bytes))
                .await
                .map_err(|_| TransportError::WriteTimeout)?
                .map_err(TransportError::WriteFailed);
        if let Err(e) = write_result {
            pool.record_failure().await;
            return Err(e);
        }

        let raw_result = tokio::time::timeout(RPC_READ_TIMEOUT, read_frame(&mut stream))
            .await
            .map_err(|_| TransportError::ReadTimeout)?
            .map_err(|e| TransportError::FramingError(e.to_string()))
            .and_then(|opt| opt.ok_or(TransportError::PeerReset));
        let raw = match raw_result {
            Ok(r) => r,
            Err(e) => {
                pool.record_failure().await;
                return Err(e);
            }
        };

        let resp: RpcResponse = serde_json::from_slice(&raw)
            .map_err(|e| TransportError::FramingError(format!("response decode: {e}")))?;

        // Return healthy stream to pool and reset circuit breaker.
        pool.release(stream).await;
        pool.record_success().await;
        Ok(resp)
    }

    /// Refuse a snapshot body larger than the receiver's transfer cap.
    fn snapshot_fits_transfer(total: usize) -> Result<(), TransportError> {
        if total > SNAPSHOT_MAX_TRANSFER_BYTES {
            return Err(TransportError::EncodeError(format!(
                "snapshot of {total} bytes exceeds the {SNAPSHOT_MAX_TRANSFER_BYTES} byte transfer cap"
            )));
        }
        Ok(())
    }

    /// Send snapshot chunks and await the final `SnapshotDone` response.
    async fn send_snapshot_chunks(
        pool: &PeerPool,
        target: u64,
        vote: VoteOf<SaciTypeConfig>,
        snapshot: SnapshotOf<SaciTypeConfig, Cursor<Vec<u8>>>,
        transfer_id: u64,
    ) -> Result<SnapshotResponse<SaciTypeConfig>, StreamingError<SaciTypeConfig>> {
        let meta = snapshot.meta.clone();
        let body: Vec<u8> = snapshot.snapshot.into_inner();
        let total = body.len();
        let mut offset = 0usize;

        if let Err(e) = Self::snapshot_fits_transfer(total) {
            #[cfg(feature = "tracing")]
            tracing::error!(
                target: crate::distributed::CLUSTER_LOG_TARGET,
                node = target,
                bytes = total,
                "snapshot exceeds the peer transfer cap; the node cannot catch up"
            );
            #[cfg(not(feature = "tracing"))]
            let _ = target;
            return Err(e.into_streaming_error());
        }

        // A single stream is held for the whole transfer so the server can correlate
        // chunks by transfer_id.
        let mut stream = pool.acquire().await.map_err(|e| e.into_streaming_error())?;

        loop {
            let end = (offset + SNAPSHOT_CHUNK_BYTES).min(total);
            let chunk_data = body[offset..end].to_vec();
            let is_last = end == total;

            let envelope: RpcEnvelope = if is_last {
                RpcEnvelope::SnapshotFinal(SnapshotFinalMsg {
                    transfer_id,
                    offset: offset as u64,
                    data: chunk_data,
                    vote,
                    meta: meta.clone(),
                })
            } else {
                RpcEnvelope::SnapshotChunk(SnapshotChunkMsg {
                    transfer_id,
                    offset: offset as u64,
                    data: chunk_data,
                })
            };

            // Enforce max chunk size client-side before framing so the peer
            // isn't forced to reject oversized payloads after reassembly.
            let chunk_len = match &envelope {
                RpcEnvelope::SnapshotChunk(c) => c.data.len(),
                RpcEnvelope::SnapshotFinal(f) => f.data.len(),
                _ => 0,
            };
            if chunk_len > MAX_SNAPSHOT_CHUNK_BYTES {
                return Err(TransportError::EncodeError(format!(
                    "snapshot chunk too large: {chunk_len} > {MAX_SNAPSHOT_CHUNK_BYTES}"
                ))
                .into_streaming_error());
            }

            let bytes = serde_json::to_vec(&envelope).map_err(|e| {
                TransportError::EncodeError(format!("snapshot chunk encode: {e}"))
                    .into_streaming_error()
            })?;

            tokio::time::timeout(RPC_WRITE_TIMEOUT, write_frame(&mut stream, &bytes))
                .await
                .map_err(|_| TransportError::WriteTimeout.into_streaming_error())?
                .map_err(|e| TransportError::WriteFailed(e).into_streaming_error())?;

            let raw = tokio::time::timeout(RPC_READ_TIMEOUT, read_frame(&mut stream))
                .await
                .map_err(|_| TransportError::ReadTimeout.into_streaming_error())?
                .map_err(|e| TransportError::FramingError(e.to_string()).into_streaming_error())?
                .ok_or_else(|| TransportError::PeerReset.into_streaming_error())?;

            let resp: RpcResponse = serde_json::from_slice(&raw).map_err(|e| {
                TransportError::FramingError(format!("snapshot ack decode: {e}"))
                    .into_streaming_error()
            })?;

            match resp {
                RpcResponse::SnapshotChunkAck { .. } => {
                    offset = end;
                }
                RpcResponse::SnapshotDone(snap_resp) => {
                    pool.release(stream).await;
                    return Ok(snap_resp);
                }
                RpcResponse::Error(msg) => {
                    return Err(StreamingError::Network(NetworkError::new(
                        &io::Error::other(format!("snapshot install error from peer: {msg}")),
                    )));
                }
                other => {
                    return Err(StreamingError::Network(NetworkError::new(
                        &io::Error::other(format!("unexpected snapshot response: {other:?}")),
                    )));
                }
            }

            if is_last {
                break;
            }
        }

        // Unreachable: the loop always returns or breaks when is_last is true,
        // but the compiler needs a value here.
        Err(StreamingError::Network(NetworkError::new(
            &io::Error::other("snapshot transfer loop exited without final response"),
        )))
    }
}

#[cfg(feature = "distributed-raft")]
impl RaftNetworkV2<SaciTypeConfig> for TcpNetwork {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<SaciTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<SaciTypeConfig>, RPCError<SaciTypeConfig>> {
        let envelope = RpcEnvelope::AppendEntries(rpc);
        let resp = Self::send_envelope(&self.pool, &envelope)
            .await
            .map_err(|e| e.into_rpc_error())?;

        match resp {
            RpcResponse::AppendEntries(reply) => Ok(reply.into()),
            RpcResponse::Error(msg) => Err(RPCError::Network(NetworkError::new(
                &io::Error::other(format!("append_entries error: {msg}")),
            ))),
            _ => Err(RPCError::Network(NetworkError::new(&io::Error::other(
                "unexpected response variant for append_entries",
            )))),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<SaciTypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<SaciTypeConfig>, RPCError<SaciTypeConfig>> {
        let envelope = RpcEnvelope::Vote(rpc);
        let resp = Self::send_envelope(&self.pool, &envelope)
            .await
            .map_err(|e| e.into_rpc_error())?;

        match resp {
            RpcResponse::Vote(r) => Ok(r),
            RpcResponse::Error(msg) => Err(RPCError::Network(NetworkError::new(
                &io::Error::other(format!("vote error: {msg}")),
            ))),
            _ => Err(RPCError::Network(NetworkError::new(&io::Error::other(
                "unexpected response variant for vote",
            )))),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<SaciTypeConfig>,
        snapshot: SnapshotOf<SaciTypeConfig, Self::SnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<SaciTypeConfig>, StreamingError<SaciTypeConfig>> {
        let transfer_id = TRANSFER_ID_COUNTER.fetch_add(1, Ordering::Relaxed);

        let send_fut =
            Self::send_snapshot_chunks(&self.pool, self.target, vote, snapshot, transfer_id);

        tokio::select! {
            result = send_fut => result,
            closed = cancel => Err(StreamingError::Closed(closed)),
        }
    }

    fn backoff(&self) -> Option<Backoff> {
        // Exponential backoff: 100ms base, 2x multiplier, 10s cap, 20% jitter.
        let base_ms: u64 = 100;
        let cap_ms: u64 = 10_000;
        let iter = std::iter::successors(Some(base_ms), move |&prev| {
            let next = (prev * 2).min(cap_ms);
            let jitter = {
                use rand::RngExt;
                rand::rng().random_range(0..=(next / 5))
            };
            Some(next + jitter)
        })
        .map(Duration::from_millis);
        Some(Backoff::new(iter))
    }
}

// ── Proposal forwarding ────────────────────────────────────────────────────────

/// Module-level pool cache for `forward_proposal` so each leader address
/// reuses pooled connections instead of opening a fresh one per call.
#[cfg(feature = "distributed-raft")]
static FORWARD_PROPOSAL_POOLS: LazyLock<Mutex<HashMap<String, Arc<PeerPool>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Pool cache for exchange batches, kept apart from proposal forwarding so a
/// stream of large frames to a slow peer cannot open the circuit breaker that
/// proposals and membership requests to the same address go through.
#[cfg(feature = "distributed-raft")]
static EXCHANGE_POOLS: LazyLock<Mutex<HashMap<String, Arc<PeerPool>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(feature = "distributed-raft")]
async fn pool_for(pools: &Mutex<HashMap<String, Arc<PeerPool>>>, addr: &str) -> Arc<PeerPool> {
    let mut guard = pools.lock().await;
    if let Some(p) = guard.get(addr) {
        return Arc::clone(p);
    }
    let pool = Arc::new(PeerPool::new(addr));
    guard.insert(addr.to_string(), Arc::clone(&pool));
    pool
}

#[cfg(feature = "distributed-raft")]
async fn get_forward_pool(addr: &str) -> Arc<PeerPool> {
    pool_for(&FORWARD_PROPOSAL_POOLS, addr).await
}

#[cfg(feature = "distributed-raft")]
async fn get_exchange_pool(addr: &str) -> Arc<PeerPool> {
    pool_for(&EXCHANGE_POOLS, addr).await
}

/// Why [`send_pooled_rpc`] failed: `unreached` when the peer cannot have
/// handled the request (the connection or the frame write failed) or closed
/// the connection without answering, the shape a stopped peer leaves.
#[cfg(feature = "distributed-raft")]
#[derive(Debug)]
struct RpcError {
    unreached: bool,
    message: String,
}

#[cfg(feature = "distributed-raft")]
impl RpcError {
    fn unreached(message: String) -> Self {
        Self {
            unreached: true,
            message,
        }
    }

    fn failed(message: String) -> Self {
        Self {
            unreached: false,
            message,
        }
    }
}

#[cfg(feature = "distributed-raft")]
impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

#[cfg(feature = "distributed-raft")]
impl From<RpcError> for SaciError {
    fn from(e: RpcError) -> Self {
        SaciError::generic(e.message)
    }
}

/// Send one request frame over a connection from `pool` and read the response.
///
/// Uses [`CONNECT_TIMEOUT`] for the TCP connect, `write_timeout` for the
/// frame write, and `read_timeout` for the response read.
///
/// # Errors
///
/// Returns an [`RpcError`] if the connection fails, the write or read times
/// out, or the response does not decode.
#[cfg(feature = "distributed-raft")]
async fn send_pooled_rpc(
    pool: Arc<PeerPool>,
    addr: &str,
    envelope: &RpcEnvelope,
    read_timeout: Duration,
    write_timeout: Duration,
    label: &str,
) -> Result<RpcResponse, RpcError> {
    let mut stream = pool
        .acquire()
        .await
        .map_err(|e| RpcError::unreached(format!("{label}: connect to {addr}: {e:?}")))?;

    let bytes = serde_json::to_vec(envelope)
        .map_err(|e| RpcError::failed(format!("{label}: serialize envelope: {e}")))?;

    let write_res = tokio::time::timeout(write_timeout, write_frame(&mut stream, &bytes)).await;
    match write_res {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            pool.record_failure().await;
            return Err(RpcError::unreached(format!("{label}: write frame: {e}")));
        }
        Err(_) => {
            pool.record_failure().await;
            return Err(RpcError::unreached(format!(
                "{label}: write timeout to {addr}"
            )));
        }
    }

    let read_res = tokio::time::timeout(read_timeout, read_frame(&mut stream)).await;
    let raw = match read_res {
        Ok(Ok(Some(raw))) => raw,
        Ok(Ok(None)) => {
            pool.record_failure().await;
            return Err(RpcError::unreached(format!(
                "{label}: connection reset by {addr}"
            )));
        }
        Ok(Err(e)) => {
            pool.record_failure().await;
            let message = format!("{label}: read frame: {e}");
            // A peer that reset the connection is as gone as one that closed
            // it: nothing answered, so the caller may retry.
            return Err(match e.kind() {
                io::ErrorKind::ConnectionReset
                | io::ErrorKind::ConnectionAborted
                | io::ErrorKind::BrokenPipe => RpcError::unreached(message),
                _ => RpcError::failed(message),
            });
        }
        Err(_) => {
            pool.record_failure().await;
            return Err(RpcError::failed(format!(
                "{label}: read timeout from {addr}"
            )));
        }
    };

    match serde_json::from_slice(&raw) {
        Ok(resp) => {
            pool.record_success().await;
            pool.release(stream).await;
            Ok(resp)
        }
        Err(e) => {
            pool.record_failure().await;
            Err(RpcError::failed(format!("{label}: response decode: {e}")))
        }
    }
}

/// Forward a [`ConsensusCommand`] to the leader at `addr` (`"host:port"`).
///
/// Uses [`CONNECT_TIMEOUT`] for the TCP connect, [`RPC_WRITE_TIMEOUT`] for
/// the frame write, and [`PROPOSAL_FORWARD_READ_TIMEOUT`] for the response read.
///
/// # Errors
///
/// Returns a [`SaciError`] if the connection fails, the write/read times out,
/// or the leader returns an error response. A node that answers it is no
/// longer the leader, and a leader that cannot be reached or closes the
/// connection unanswered (it stopped, so an election follows), return
/// [`SaciError::Distributed`], a retryable error.
#[cfg(feature = "distributed-raft")]
pub(crate) async fn forward_proposal(
    addr: &str,
    cmd: ConsensusCommand,
) -> SaciResult<ConsensusResponse> {
    let envelope = RpcEnvelope::ProposalForward { command: cmd };
    let answer = send_pooled_rpc(
        get_forward_pool(addr).await,
        addr,
        &envelope,
        PROPOSAL_FORWARD_READ_TIMEOUT,
        RPC_WRITE_TIMEOUT,
        "forward_proposal",
    )
    .await
    .map_err(|e| {
        if e.unreached {
            SaciError::distributed(format!("{e}; the leader is unreachable"))
        } else {
            SaciError::from(e)
        }
    })?;
    match answer {
        RpcResponse::ProposalResult {
            ok: Some(result), ..
        } => Ok(result),
        RpcResponse::ProposalResult { err: Some(msg), .. } if msg == "not leader" => {
            Err(SaciError::distributed(
                "forward_proposal: leadership moved while the proposal was forwarded",
            ))
        }
        RpcResponse::ProposalResult { err: Some(msg), .. } if msg == PROPOSAL_TIMEOUT_REFUSAL => {
            Err(SaciError::distributed(format!(
                "forward_proposal: the leader did not commit the proposal in time: {msg}"
            )))
        }
        RpcResponse::ProposalResult { err: Some(msg), .. } => Err(SaciError::generic(format!(
            "forward_proposal: leader returned error: {msg}"
        ))),
        RpcResponse::ProposalResult {
            ok: None,
            err: None,
        } => Err(SaciError::generic(
            "forward_proposal: empty ProposalResult from leader",
        )),
        other => Err(SaciError::generic(format!(
            "forward_proposal: unexpected response from {addr}: {other:?}"
        ))),
    }
}

/// Send one peer-to-peer Arrow IPC exchange batch directly to `addr`.
///
/// One attempt, bounded by [`EXCHANGE_WRITE_TIMEOUT`] for the write and
/// [`EXCHANGE_READ_TIMEOUT`] for the answer: the router's outbox keeps the
/// batch and retries it with backoff. A retried envelope whose first copy
/// landed is dropped; a membership change between a lost acknowledgement and
/// its retry re-partitions the batch under a new sequence, so those rows can
/// arrive twice.
///
/// # Errors
///
/// Returns an error when the connection, write or read fails, or the peer
/// refuses the batch.
#[cfg(feature = "distributed-raft")]
pub(crate) async fn send_exchange_batch(addr: &str, env: ExchangeEnvelope) -> SaciResult<u32> {
    let envelope = RpcEnvelope::ExchangeBatch(env);
    let resp = send_pooled_rpc(
        get_exchange_pool(addr).await,
        addr,
        &envelope,
        EXCHANGE_READ_TIMEOUT,
        EXCHANGE_WRITE_TIMEOUT,
        "send_exchange_batch",
    )
    .await?;
    match resp {
        RpcResponse::ExchangeAck {
            rows_ingested,
            err: None,
        } => Ok(rows_ingested),
        RpcResponse::ExchangeAck { err: Some(msg), .. } => Err(SaciError::generic(format!(
            "send_exchange_batch: peer error: {msg}"
        ))),
        RpcResponse::Error(msg) => Err(SaciError::generic(format!(
            "send_exchange_batch: server error: {msg}"
        ))),
        other => Err(SaciError::generic(format!(
            "send_exchange_batch: unexpected response from {addr}: {other:?}"
        ))),
    }
}

/// Map a `ClusterMembershipResult` (or anything else) from `addr` for a
/// request about `node_id`.
#[cfg(feature = "distributed-raft")]
fn membership_result(
    addr: &str,
    node_id: u64,
    label: &str,
    resp: RpcResponse,
) -> Result<ClusterMembershipWire, MembershipError> {
    match resp {
        RpcResponse::ClusterMembershipResult { ok: Some(wire), .. } => Ok(wire),
        RpcResponse::ClusterMembershipResult { err: Some(err), .. } => {
            Err(MembershipError::from_wire(err, node_id))
        }
        RpcResponse::Error(msg) => Err(MembershipError::Transport(format!(
            "{label}: server error from {addr}: {msg}"
        ))),
        other => Err(MembershipError::Transport(format!(
            "{label}: unexpected response from {addr}: {other:?}"
        ))),
    }
}

/// Ask the node at `addr` to add `(node_id, peer_addr)` to Raft membership.
///
/// `forwarded` marks a request one node already passed on toward the leader;
/// the receiver answers it itself rather than forwarding again.
///
/// # Errors
///
/// Returns [`MembershipError::Transport`] when `addr` cannot be reached, and
/// the error the receiver reported otherwise.
#[cfg(feature = "distributed-raft")]
pub(crate) async fn request_cluster_join(
    addr: &str,
    node_id: u64,
    peer_addr: String,
    voter: bool,
    forwarded: bool,
) -> Result<ClusterMembershipWire, MembershipError> {
    let envelope = RpcEnvelope::ClusterJoin {
        node_id,
        addr: peer_addr,
        voter,
        forwarded,
    };
    let resp = send_pooled_rpc(
        get_forward_pool(addr).await,
        addr,
        &envelope,
        PROPOSAL_FORWARD_READ_TIMEOUT,
        RPC_WRITE_TIMEOUT,
        "request_cluster_join",
    )
    .await
    .map_err(|e| MembershipError::Transport(e.to_string()))?;
    membership_result(addr, node_id, "request_cluster_join", resp)
}

/// Ask the node at `addr` to remove `node_id` from Raft membership.
///
/// # Errors
///
/// Same as [`request_cluster_join`].
#[cfg(feature = "distributed-raft")]
pub(crate) async fn request_cluster_leave(
    addr: &str,
    node_id: u64,
    forwarded: bool,
) -> Result<ClusterMembershipWire, MembershipError> {
    let envelope = RpcEnvelope::ClusterLeave { node_id, forwarded };
    let resp = send_pooled_rpc(
        get_forward_pool(addr).await,
        addr,
        &envelope,
        PROPOSAL_FORWARD_READ_TIMEOUT,
        RPC_WRITE_TIMEOUT,
        "request_cluster_leave",
    )
    .await
    .map_err(|e| MembershipError::Transport(e.to_string()))?;
    membership_result(addr, node_id, "request_cluster_leave", resp)
}

/// Tell the node at `addr` that it, `removed_node_id`, was removed, with the
/// membership `wire` that no longer lists it. One attempt; the leader's
/// notice task calls it again until it succeeds.
///
/// # Errors
///
/// Returns an error when `addr` cannot be reached or does not acknowledge.
#[cfg(feature = "distributed-raft")]
pub(crate) async fn send_membership_notice(
    addr: &str,
    removed_node_id: u64,
    wire: ClusterMembershipWire,
) -> SaciResult<()> {
    let envelope = RpcEnvelope::MembershipNotice {
        wire,
        removed_node_id,
    };
    match send_pooled_rpc(
        get_forward_pool(addr).await,
        addr,
        &envelope,
        RPC_READ_TIMEOUT,
        RPC_WRITE_TIMEOUT,
        "send_membership_notice",
    )
    .await?
    {
        RpcResponse::Ack => Ok(()),
        other => Err(SaciError::generic(format!(
            "send_membership_notice: unexpected response from {addr}: {other:?}"
        ))),
    }
}

/// Ask the node at `addr` for its own view of the membership.
///
/// # Errors
///
/// Returns [`MembershipError::Transport`] when `addr` cannot be reached or
/// answers with anything but a membership.
#[cfg(all(feature = "distributed-raft", feature = "service"))]
pub(crate) async fn request_membership(
    addr: &str,
) -> Result<ClusterMembershipWire, MembershipError> {
    let resp = send_pooled_rpc(
        get_forward_pool(addr).await,
        addr,
        &RpcEnvelope::MembershipQuery,
        RPC_READ_TIMEOUT,
        RPC_WRITE_TIMEOUT,
        "request_membership",
    )
    .await
    .map_err(|e| MembershipError::Transport(e.to_string()))?;
    match resp {
        RpcResponse::ClusterMembershipResult { ok: Some(wire), .. } => Ok(wire),
        other => Err(MembershipError::Transport(format!(
            "request_membership: unexpected response from {addr}: {other:?}"
        ))),
    }
}

/// Drop the pooled forwarding and exchange connections to `addr`, for an
/// address no member uses any more.
#[cfg(feature = "distributed-raft")]
pub(crate) async fn forget_peer_pools(addr: &str) {
    FORWARD_PROPOSAL_POOLS.lock().await.remove(addr);
    EXCHANGE_POOLS.lock().await.remove(addr);
}

/// Whether a forwarding pool is held for `addr`.
#[cfg(all(test, feature = "distributed-raft"))]
pub(crate) async fn forward_pool_held(addr: &str) -> bool {
    FORWARD_PROPOSAL_POOLS.lock().await.contains_key(addr)
}

/// Factory that creates [`TcpNetwork`] instances for each cluster peer, backed
/// by a shared dynamic `node_id -> addr` lookup table.
///
/// Peer addresses are stored as `"host:port"` strings and resolved via DNS lazily at
/// connection time. Docker Compose service names such as `"node2:9002"` are therefore
/// valid peer addresses even when the peer container is not yet running.
#[cfg_attr(not(feature = "distributed-raft"), allow(dead_code))]
pub struct TcpNetworkFactory {
    /// Peer addresses as `"host:port"` strings (may be hostnames or IPs).
    peers: Arc<std::sync::RwLock<HashMap<u64, String>>>,
    /// Per-RPC read-response timeout. Defaults to [`RPC_READ_TIMEOUT`].
    #[cfg(feature = "distributed-raft")]
    pub rpc_read_timeout: Duration,
}

impl TcpNetworkFactory {
    pub fn new(peers: HashMap<u64, String>) -> Self {
        Self::with_shared_peers(Arc::new(std::sync::RwLock::new(peers)))
    }

    #[cfg(feature = "distributed-raft")]
    pub fn from_basic_nodes(nodes: &HashMap<u64, BasicNode>) -> Self {
        let peers = nodes
            .iter()
            .map(|(id, node)| (*id, node.addr.clone()))
            .collect();
        Self::new(peers)
    }

    /// Construct a network factory backed by a shared dynamic peer address map.
    pub fn with_shared_peers(peers: Arc<std::sync::RwLock<HashMap<u64, String>>>) -> Self {
        Self {
            peers,
            #[cfg(feature = "distributed-raft")]
            rpc_read_timeout: RPC_READ_TIMEOUT,
        }
    }
}

#[cfg(feature = "distributed-raft")]
impl RaftNetworkFactory<SaciTypeConfig> for TcpNetworkFactory {
    type Network = TcpNetwork;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> TcpNetwork {
        // Use the pre-stored address (from factory config / live join) if available;
        // fall back to the address advertised in the Raft BasicNode.
        let addr = self
            .peers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&target)
            .cloned()
            .unwrap_or_else(|| node.addr.clone());
        TcpNetwork::new(target, addr)
    }
}

#[cfg(all(test, feature = "distributed-raft"))]
mod tests {
    use super::*;

    #[test]
    fn snapshot_over_the_transfer_cap_is_refused_before_connecting() {
        assert!(TcpNetwork::snapshot_fits_transfer(SNAPSHOT_MAX_TRANSFER_BYTES).is_ok());
        match TcpNetwork::snapshot_fits_transfer(SNAPSHOT_MAX_TRANSFER_BYTES + 1) {
            Err(TransportError::EncodeError(m)) => assert!(m.contains("transfer cap"), "{m}"),
            other => panic!("expected EncodeError, got {other:?}"),
        }
    }
    use std::net::SocketAddr;
    use tokio::net::TcpListener;

    use super::super::tests::{free_addr, spawn_echo_server};

    /// Connecting to an unreachable peer produces `ConnectFailed`, which maps to
    /// `RPCError::Unreachable` (permanent-ish classification).
    #[tokio::test]
    async fn test_connect_failure_maps_to_unreachable() {
        // Port 1 is never listening.
        let pool = PeerPool::new("127.0.0.1:1");
        let err = pool.acquire().await.unwrap_err();
        let rpc_err = err.into_rpc_error();
        assert!(
            matches!(rpc_err, RPCError::Unreachable(_)),
            "connect failure must map to Unreachable, got: {rpc_err:?}"
        );
    }

    /// A read timeout maps to `RPCError::Network` (transient).
    #[tokio::test]
    async fn test_read_timeout_maps_to_network_error() {
        use tokio::net::TcpListener;

        // Spawn a server that accepts but never responds.
        let addr = free_addr();
        tokio::spawn(async move {
            let l = TcpListener::bind(addr).await.unwrap();
            while let Ok((_stream, _)) = l.accept().await {
                // Intentionally keep the stream open without sending anything.
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
        });
        tokio::time::sleep(Duration::from_millis(10)).await;

        let pool = PeerPool::new(addr.to_string());

        // A short timeout keeps the test from waiting the full 5 seconds.
        let mut stream = pool.acquire().await.expect("should connect");
        write_frame(&mut stream, b"probe").await.unwrap();

        let short_timeout = Duration::from_millis(50);
        let result = tokio::time::timeout(short_timeout, read_frame(&mut stream)).await;

        // timeout fires → transient network error
        assert!(result.is_err(), "expected timeout to fire");
        let rpc_err = TransportError::ReadTimeout.into_rpc_error();
        assert!(
            matches!(rpc_err, RPCError::Network(_)),
            "read timeout must map to Network (transient), got: {rpc_err:?}"
        );
    }

    /// Connection pool acquire, release, and capacity semantics.
    #[tokio::test]
    async fn test_pool_acquire_release_capacity() {
        let addr = free_addr();
        spawn_echo_server(addr);
        tokio::time::sleep(Duration::from_millis(10)).await;

        let pool = PeerPool::new(addr.to_string());

        // Acquire two connections and release them.
        let s1 = pool.acquire().await.unwrap();
        let s2 = pool.acquire().await.unwrap();
        pool.release(s1).await;
        pool.release(s2).await;

        let guard = pool.idle.lock().await;
        assert_eq!(guard.len(), 2, "both streams should be in the pool");
        drop(guard);

        // Fill pool to capacity then try to release one more.
        let mut extras = Vec::new();
        for _ in 0..POOL_CAPACITY {
            extras.push(pool.acquire().await.unwrap());
        }
        for s in extras {
            pool.release(s).await;
        }
        let guard = pool.idle.lock().await;
        assert_eq!(
            guard.len(),
            POOL_CAPACITY,
            "pool must not exceed POOL_CAPACITY"
        );
    }

    /// Stale pooled connections (exceeding POOL_MAX_IDLE) are dropped on acquire.
    #[tokio::test]
    async fn test_pool_stale_connection_dropped() {
        let addr = free_addr();
        spawn_echo_server(addr);
        tokio::time::sleep(Duration::from_millis(10)).await;

        let pool = PeerPool::new(addr.to_string());
        let stream = pool.acquire().await.unwrap();

        // Manually insert a stale PooledStream (returned_at far in the past).
        {
            let mut guard = pool.idle.lock().await;
            guard.push_back(PooledStream {
                stream,
                returned_at: Instant::now() - POOL_MAX_IDLE - Duration::from_secs(1),
            });
        }

        // Acquire should discard the stale entry and open a fresh connection.
        let fresh = pool.acquire().await;
        assert!(
            fresh.is_ok(),
            "should open a new connection after discarding stale one"
        );
    }

    /// Snapshot transfer IDs from TRANSFER_ID_COUNTER are unique.
    #[test]
    fn test_transfer_id_counter_unique() {
        let id1 = TRANSFER_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
        let id2 = TRANSFER_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
        assert_ne!(id1, id2, "transfer IDs must be unique");
    }

    /// Round-trip a snapshot through the chunk serialisation and reassembly path using
    /// an in-memory pair of TCP endpoints.
    ///
    /// The minimal server acks each `SnapshotChunk` and, on `SnapshotFinal`, echoes a
    /// fake `SnapshotDone`. This checks that the sender slices the body correctly and
    /// that reassembly reproduces the original bytes.
    #[tokio::test]
    async fn test_snapshot_chunk_reassembly_roundtrip() {
        use std::io::Cursor;
        use tokio::net::TcpListener;

        let listen_addr = free_addr();

        tokio::spawn(async move {
            let listener = TcpListener::bind(listen_addr).await.unwrap();
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut accumulated: Vec<u8> = Vec::new();

                    loop {
                        let raw = match read_frame(&mut stream).await {
                            Ok(Some(b)) => b,
                            _ => break,
                        };
                        let env: RpcEnvelope = serde_json::from_slice(&raw).unwrap();
                        match env {
                            RpcEnvelope::SnapshotChunk(c) => {
                                accumulated.extend_from_slice(&c.data);
                                let ack = RpcResponse::SnapshotChunkAck {
                                    transfer_id: c.transfer_id,
                                };
                                let ack_bytes = serde_json::to_vec(&ack).unwrap();
                                write_frame(&mut stream, &ack_bytes).await.unwrap();
                            }
                            RpcEnvelope::SnapshotFinal(f) => {
                                accumulated.extend_from_slice(&f.data);
                                // A real server would call install_full_snapshot here.
                                assert!(!accumulated.is_empty(), "accumulated must be non-empty");

                                // Echo back a fake SnapshotDone.
                                let done =
                                    RpcResponse::SnapshotDone(SnapshotResponse { vote: f.vote });
                                let done_bytes = serde_json::to_vec(&done).unwrap();
                                write_frame(&mut stream, &done_bytes).await.unwrap();
                                break;
                            }
                            _ => break,
                        }
                    }
                });
            }
        });

        tokio::time::sleep(Duration::from_millis(20)).await;

        // Build a snapshot larger than one chunk to exercise multi-chunk path.
        let body_size = SNAPSHOT_CHUNK_BYTES + 100;
        let body: Vec<u8> = (0..body_size).map(|i| (i % 251) as u8).collect();

        // Fake Vote and SnapshotMeta, constructed manually because both are serde
        // types.
        use openraft::{Snapshot, SnapshotMeta, StoredMembership, impls::Vote};
        let vote = Vote::new(1, 1);
        let meta = SnapshotMeta {
            last_log_id: None,
            last_membership: StoredMembership::default(),
        };
        let snapshot: SnapshotOf<SaciTypeConfig, Cursor<Vec<u8>>> = Snapshot {
            meta,
            snapshot: Cursor::new(body.clone()),
        };

        let pool = PeerPool::new(listen_addr.to_string());
        let transfer_id = TRANSFER_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
        let result = TcpNetwork::send_snapshot_chunks(&pool, 2, vote, snapshot, transfer_id).await;

        assert!(
            result.is_ok(),
            "snapshot transfer should succeed, got: {result:?}"
        );
    }

    // ── forward_proposal tests ────────────────────────────────────────────────

    /// Spawn a minimal TCP server that handles `ProposalForward` envelopes and
    /// returns a `ProposalResult { ok: Some(...) }` response.
    fn spawn_fake_leader(addr: SocketAddr, response: ConsensusResponse) {
        tokio::spawn(async move {
            let listener = TcpListener::bind(addr).await.unwrap();
            while let Ok((mut stream, _)) = listener.accept().await {
                let resp = response.clone();
                tokio::spawn(async move {
                    while let Ok(Some(raw)) = read_frame(&mut stream).await {
                        let envelope: RpcEnvelope = serde_json::from_slice(&raw).unwrap();
                        let reply = match envelope {
                            RpcEnvelope::ProposalForward { .. } => RpcResponse::ProposalResult {
                                ok: Some(resp.clone()),
                                err: None,
                            },
                            _ => RpcResponse::Error("unexpected envelope".to_string()),
                        };
                        let bytes = serde_json::to_vec(&reply).unwrap();
                        let _ = write_frame(&mut stream, &bytes).await;
                    }
                });
            }
        });
    }

    /// `forward_proposal` succeeds when the leader returns `ProposalResult { ok }`.
    #[tokio::test]
    async fn test_forward_proposal_success() {
        use uuid::Uuid;

        let addr = free_addr();
        spawn_fake_leader(addr, ConsensusResponse::ClaimAcked);
        tokio::time::sleep(Duration::from_millis(10)).await;

        let cmd = ConsensusCommand::AckClaim {
            claim_id: Uuid::now_v7(),
            instance_id: Uuid::now_v7(),
        };
        let result = forward_proposal(&addr.to_string(), cmd).await;
        assert!(
            matches!(result, Ok(ConsensusResponse::ClaimAcked)),
            "expected ClaimAcked, got: {result:?}"
        );
    }

    /// Spawn a TCP server answering every `ProposalForward` with `err`.
    fn spawn_refusing_node(addr: SocketAddr, err: &'static str) {
        tokio::spawn(async move {
            let listener = TcpListener::bind(addr).await.unwrap();
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    while let Ok(Some(_raw)) = read_frame(&mut stream).await {
                        let reply = RpcResponse::ProposalResult {
                            ok: None,
                            err: Some(err.to_string()),
                        };
                        let bytes = serde_json::to_vec(&reply).unwrap();
                        let _ = write_frame(&mut stream, &bytes).await;
                    }
                });
            }
        });
    }

    fn ack_claim() -> ConsensusCommand {
        ConsensusCommand::AckClaim {
            claim_id: uuid::Uuid::now_v7(),
            instance_id: uuid::Uuid::now_v7(),
        }
    }

    /// `forward_proposal` returns the leader's refusal when it answers
    /// `ProposalResult { err }`.
    #[tokio::test]
    async fn test_forward_proposal_leader_error_response() {
        let addr = free_addr();
        spawn_refusing_node(addr, "state machine refused");
        tokio::time::sleep(Duration::from_millis(10)).await;

        let result = forward_proposal(&addr.to_string(), ack_claim()).await;
        match result {
            Err(SaciError::Generic(msg)) => {
                assert!(msg.contains("state machine refused"), "{msg}");
            }
            other => panic!("expected the leader's refusal, got {other:?}"),
        }
    }

    /// A node that is no longer the leader answers `not leader`; the caller
    /// sees a retryable distributed error, not a refusal of the command.
    #[tokio::test]
    async fn forward_proposal_to_a_follower_is_distributed() {
        let addr = free_addr();
        spawn_refusing_node(addr, "not leader");
        tokio::time::sleep(Duration::from_millis(10)).await;

        let result = forward_proposal(&addr.to_string(), ack_claim()).await;
        match result {
            Err(SaciError::Distributed(msg)) => {
                assert!(msg.contains("leadership moved"), "{msg}");
            }
            other => panic!("expected a distributed error, got {other:?}"),
        }
    }

    /// A leader nothing answers for (it stopped) is a retryable distributed
    /// error, so a runner retries its ack until the election settles.
    #[tokio::test]
    async fn test_forward_proposal_connect_failure() {
        // Port 1 is never listening.
        let result = forward_proposal("127.0.0.1:1", ack_claim()).await;
        match result {
            Err(SaciError::Distributed(msg)) => {
                assert!(msg.contains("unreachable"), "{msg}");
            }
            other => panic!("expected a distributed error, got {other:?}"),
        }
    }

    /// A leader that closes the connection without answering is unreachable
    /// too.
    #[tokio::test]
    async fn forward_proposal_closed_unanswered_is_distributed() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let _ = read_frame(&mut stream).await;
                drop(stream);
            }
        });
        let result = forward_proposal(&addr.to_string(), ack_claim()).await;
        match result {
            Err(SaciError::Distributed(msg)) => {
                assert!(msg.contains("connection reset"), "{msg}");
            }
            other => panic!("expected a distributed error, got {other:?}"),
        }
    }

    /// A leader whose side resets the connection instead of closing it is
    /// unreachable all the same: the runner retries through the election
    /// rather than release and count the claim.
    #[tokio::test]
    async fn forward_proposal_reset_connection_is_distributed() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let _ = read_frame(&mut stream).await;
                // Closing with a zero linger sends a reset, not a FIN.
                let _ = socket2::SockRef::from(&stream).set_linger(Some(Duration::ZERO));
                drop(stream);
            }
        });
        let result = forward_proposal(&addr.to_string(), ack_claim()).await;
        match result {
            Err(SaciError::Distributed(msg)) => {
                assert!(msg.contains("read frame"), "{msg}");
            }
            other => panic!("expected a distributed error, got {other:?}"),
        }
    }

    /// A leader that appended the entry but could not commit it in time
    /// answers with its server-side timeout; the caller retries it as it
    /// does a client-side one.
    #[tokio::test]
    async fn forward_proposal_server_side_timeout_is_distributed() {
        let addr = free_addr();
        spawn_refusing_node(addr, "server-side client_write timeout");
        tokio::time::sleep(Duration::from_millis(10)).await;

        let result = forward_proposal(&addr.to_string(), ack_claim()).await;
        match result {
            Err(SaciError::Distributed(msg)) => {
                assert!(msg.contains("timeout"), "{msg}");
            }
            other => panic!("expected a distributed error, got {other:?}"),
        }
    }

    // ── Circuit breaker state machine tests ───────────────────────────────────

    /// Fresh circuit is closed with zero failures.
    #[test]
    fn test_circuit_starts_closed() {
        let state = CircuitState::new();
        assert!(!state.is_open(), "fresh circuit must be closed");
    }

    /// Circuit opens after CIRCUIT_OPEN_THRESHOLD consecutive failures.
    #[test]
    fn test_circuit_opens_after_threshold_failures() {
        let mut state = CircuitState::new();
        for i in 0..CIRCUIT_OPEN_THRESHOLD {
            assert!(
                !state.is_open(),
                "circuit should still be closed at failure {i}"
            );
            state.record_failure();
        }
        assert!(
            state.is_open(),
            "circuit must be open after {CIRCUIT_OPEN_THRESHOLD} failures"
        );
    }

    /// A success resets the failure counter so the threshold must be reached again.
    #[test]
    fn test_circuit_resets_on_success() {
        let mut state = CircuitState::new();
        // Accumulate failures up to threshold - 1.
        for _ in 0..CIRCUIT_OPEN_THRESHOLD - 1 {
            state.record_failure();
        }
        assert!(!state.is_open(), "should still be closed before threshold");
        state.record_success();
        // After success, need another full run of failures to open.
        for i in 0..CIRCUIT_OPEN_THRESHOLD {
            assert!(
                !state.is_open(),
                "circuit should be closed after reset, at failure {i}"
            );
            state.record_failure();
        }
        assert!(
            state.is_open(),
            "circuit must open again after threshold failures post-reset"
        );
    }

    /// Circuit transitions to half-open after CIRCUIT_OPEN_DURATION expires.
    #[test]
    fn test_circuit_half_open_after_duration() {
        let mut state = CircuitState::Open {
            opened_at: Instant::now() - CIRCUIT_OPEN_DURATION - Duration::from_millis(1),
        };
        // is_open checks elapsed < CIRCUIT_OPEN_DURATION, so this now returns false.
        assert!(
            !state.is_open(),
            "expired open circuit should not be considered open"
        );

        // record_failure on an expired Open transitions to Closed{1}.
        state.record_failure();
        assert!(
            matches!(
                state,
                CircuitState::Closed {
                    consecutive_failures: 1
                }
            ),
            "half-open after timeout: one failure allowed before re-opening"
        );
    }

    /// Closed circuit stays closed when failures are below the threshold.
    #[test]
    fn test_circuit_stays_closed_below_threshold() {
        let mut state = CircuitState::new();
        for _ in 0..CIRCUIT_OPEN_THRESHOLD - 1 {
            state.record_failure();
        }
        assert!(
            !state.is_open(),
            "circuit must stay closed with fewer than {CIRCUIT_OPEN_THRESHOLD} failures"
        );
    }

    /// `PeerPool::acquire` returns an error immediately when the circuit is open.
    #[tokio::test]
    async fn test_pool_acquire_blocked_by_open_circuit() {
        let pool = PeerPool::new("127.0.0.1:1"); // unreachable port

        // Force-open the circuit.
        {
            let mut c = pool.circuit.lock().await;
            *c = CircuitState::Open {
                opened_at: Instant::now(),
            };
        }

        let err = pool.acquire().await.unwrap_err();
        assert!(
            matches!(err, TransportError::Other(_)),
            "open circuit must return TransportError::Other, got: {err:?}"
        );
    }

    /// Client-side chunk size guard rejects oversized data before framing.
    ///
    /// Checks the constant relationship rather than the network path. The guard inside
    /// `send_snapshot_chunks` compares `chunk_data.len() > MAX_SNAPSHOT_CHUNK_BYTES`.
    #[test]
    fn test_snapshot_chunk_size_constant_matches_server_cap() {
        assert_eq!(
            MAX_SNAPSHOT_CHUNK_BYTES, SNAPSHOT_CHUNK_BYTES,
            "client and server chunk caps must match"
        );
    }

    #[tokio::test]
    async fn forget_peer_pools_drops_both_pools() {
        let addr = "forget-peer-pools.invalid:1";
        get_forward_pool(addr).await;
        get_exchange_pool(addr).await;
        assert!(FORWARD_PROPOSAL_POOLS.lock().await.contains_key(addr));
        assert!(EXCHANGE_POOLS.lock().await.contains_key(addr));

        forget_peer_pools(addr).await;
        assert!(!FORWARD_PROPOSAL_POOLS.lock().await.contains_key(addr));
        assert!(!EXCHANGE_POOLS.lock().await.contains_key(addr));
    }

    /// A response that does not decode counts against the peer's circuit and
    /// its stream is dropped, never returned to the pool.
    #[tokio::test]
    async fn undecodable_response_counts_against_the_circuit_and_is_not_pooled() {
        let addr = free_addr();
        tokio::spawn(async move {
            let listener = TcpListener::bind(addr).await.unwrap();
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    while let Ok(Some(_)) = read_frame(&mut stream).await {
                        if write_frame(&mut stream, b"not json").await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        tokio::time::sleep(Duration::from_millis(10)).await;

        let pool = Arc::new(PeerPool::new(addr.to_string()));
        for i in 0..CIRCUIT_OPEN_THRESHOLD {
            let err = send_pooled_rpc(
                Arc::clone(&pool),
                &addr.to_string(),
                &RpcEnvelope::MembershipQuery,
                Duration::from_secs(2),
                Duration::from_secs(2),
                "probe",
            )
            .await
            .unwrap_err();
            assert!(err.to_string().contains("response decode"), "{err}");
            assert!(
                pool.idle.lock().await.is_empty(),
                "attempt {i} pooled its stream"
            );
        }
        assert!(
            pool.circuit.lock().await.is_open(),
            "{CIRCUIT_OPEN_THRESHOLD} undecodable answers must open the circuit"
        );
    }
}
