//! Arrow-IPC distributed execution layer for SACI.
//!
//! Distributed batch processing runs natively on Apache Arrow IPC. Partitions are
//! claimed as row ranges of a replicated master `RecordBatch`, and every persisted
//! artefact (checkpoints, window accumulators, runtime-state blobs) crosses the wire
//! as IPC bytes.
//!
//! # Feature gates
//!
//! - `distributed`: this module and the core traits.
//! - `distributed-raft`: adds openraft consensus.
//!
//! # Architecture
//!
//! ```text
//! PartitionSource  ─────────────────────────────►  claim row-ranges
//! CheckpointStore  ─────────────────────────────►  persist IPC snapshots
//! DistributedRunner ─ claim → run_batch → checkpoint → ack
//! RedbSharedStore  ─ single-node or multi-node (via Raft channel)
//! consensus/            ─ state machine, log store, snapshot, driver, transport
//! ```
//!
//! # Log entry size constraint
//!
//! Arrow IPC payloads embedded in Raft log entries are bounded at 1 MiB
//! ([`MAX_LOG_ENTRY_BYTES`]); larger payloads are rejected at the propose boundary.
//! The snapshot path carries at most `SNAPSHOT_MAX_TRANSFER_BYTES` (256 MiB) per
//! transfer; a node whose replicated state is larger cannot install a snapshot.

pub mod accumulator_store;
pub mod checkpoint;
pub mod consensus;
pub mod exchange;
pub mod partition;
#[cfg(any(feature = "distributed-raft", feature = "service"))]
pub(crate) mod peer_addr;
pub mod processor_state_store;
pub mod runner;
pub mod strategy;

pub use checkpoint::{
    ACCUMULATOR_STAGE_SENTINEL, Checkpoint, CheckpointStore, PROCESSOR_STATE_STAGE_SENTINEL,
};
pub use consensus::RedbSharedStore;
#[cfg(feature = "distributed-raft")]
pub use exchange::TcpExchangeSender;
pub use exchange::{
    DEFAULT_EXCHANGE_CHUNK_BYTES, ExchangeEnvelope, ExchangeInbox, ExchangeKey, ExchangePeerSender,
    ExchangeRouter, ExchangeStatsSnapshot, InMemoryExchangeMesh,
};
pub use partition::{BatchClaim, MAX_LOG_ENTRY_BYTES, PartitionSource};
pub use runner::{DistributedRunner, KeyPartition, RunnerConfig};
pub use strategy::CheckpointStrategy;

/// Target of the cluster lines an operator must see at the default
/// `log_level "error"`: exchange send failures, poisoned batches, refused
/// rebalances, undelivered rows at shutdown, failed source polls and peer
/// slices a node could not append, a snapshot over the transfer cap, and a
/// node's own removal. The Raft driver logs two more here: a membership
/// change that failed after its caller stopped waiting
/// (`membership change failed after its caller timed out`) and a removal
/// notice no reachable address answered
/// (`removal notice unanswered; the removed node finds out when it next asks
/// a voter`).
pub const CLUSTER_LOG_TARGET: &str = "saci::cluster";

// Parquet archival checkpoint store; requires both `distributed` and
// `parquet-checkpoint`.
#[cfg(feature = "parquet-checkpoint")]
pub mod parquet_checkpoint;
#[cfg(feature = "parquet-checkpoint")]
pub use parquet_checkpoint::ParquetCheckpointStore;
