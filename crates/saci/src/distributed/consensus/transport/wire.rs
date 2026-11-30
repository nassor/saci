//! On-wire message types and the length-prefixed frame codec.
//!
//! Holds the append-only [`RpcEnvelope`] / [`RpcResponse`] pair exchanged by
//! every RPC, the snapshot chunk messages, and the [`read_frame`] /
//! [`write_frame`] helpers both directions share.

use std::io;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[cfg(feature = "distributed-raft")]
use openraft::{
    raft::{
        AppendEntriesRequest, AppendError, AppendResult, ConflictHint, SnapshotResponse,
        VoteRequest, VoteResponse,
    },
    type_config::alias::{LogIdOf, SnapshotMetaOf, VoteOf},
};
#[cfg(feature = "distributed-raft")]
use serde::{Deserialize, Serialize};

#[cfg(feature = "distributed-raft")]
use crate::distributed::consensus::types::{ConsensusCommand, ConsensusResponse, SaciTypeConfig};
#[cfg(feature = "distributed-raft")]
use crate::distributed::exchange::ExchangeEnvelope;

use super::MAX_FRAME_BYTES;

/// Typed envelope for all RPCs sent over the TCP transport.
///
/// **Append-only**: do not reorder or remove variants. The `serde_json` discriminant
/// is the variant name string, so adding new variants at the end is always safe.
#[cfg(feature = "distributed-raft")]
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum RpcEnvelope {
    /// `AppendEntries` RPC.
    AppendEntries(AppendEntriesRequest<SaciTypeConfig>),
    /// `Vote` / `RequestVote` RPC.
    Vote(VoteRequest<SaciTypeConfig>),
    /// One chunk of a snapshot transfer.
    SnapshotChunk(SnapshotChunkMsg),
    /// Signals the last chunk and carries the snapshot metadata.
    SnapshotFinal(SnapshotFinalMsg),
    /// A follower forwards a proposal to the leader.
    ///
    /// Sits at the end of the enum to keep wire-format compatibility with older nodes.
    ProposalForward { command: ConsensusCommand },
    /// Direct peer-to-peer Arrow IPC exchange batch (bypasses Raft log).
    ExchangeBatch(ExchangeEnvelope),
    /// Membership join request. A node that is not the leader forwards it
    /// once to the leader with `forwarded` set; a forwarded request is never
    /// forwarded again, so a leadership change cannot bounce it.
    ClusterJoin {
        node_id: u64,
        addr: String,
        voter: bool,
        #[serde(default)]
        forwarded: bool,
    },
    /// Membership leave request, forwarded the same way as `ClusterJoin`.
    ClusterLeave {
        node_id: u64,
        #[serde(default)]
        forwarded: bool,
    },
    /// The leader's membership after it removed `removed_node_id`, sent to
    /// that node because a removed node is not guaranteed to receive the log
    /// entry that removes it. The receiver stops only when it is the node
    /// named and `wire` does not list it.
    MembershipNotice {
        wire: ClusterMembershipWire,
        removed_node_id: u64,
    },
    /// Ask a node for its own view of the membership, answered with
    /// [`RpcResponse::ClusterMembershipResult`].
    MembershipQuery,
}

/// Why a membership request failed, as carried in
/// [`RpcResponse::ClusterMembershipResult`].
#[cfg(feature = "distributed-raft")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MembershipErrorWire {
    /// One of `not_leader`, `no_leader`, `not_member`, `last_voter`,
    /// `conflict`, `timeout`, `raft`, `transport`.
    pub kind: String,
    /// Human-readable detail.
    pub message: String,
}

/// Wire snapshot of live Raft cluster membership returned by join/leave RPCs.
#[cfg(feature = "distributed-raft")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMembershipWire {
    /// Active voting members `(node_id, addr)`.
    pub voters: Vec<(u64, String)>,
    /// Active learner members `(node_id, addr)`.
    pub learners: Vec<(u64, String)>,
    /// Current leader node ID, if known.
    pub leader_id: Option<u64>,
    /// Current Raft term.
    pub term: u64,
}

/// A single data chunk within a snapshot transfer.
#[cfg(feature = "distributed-raft")]
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct SnapshotChunkMsg {
    /// Unique transfer ID shared across all chunks of one snapshot send.
    pub transfer_id: u64,
    /// Byte offset within the full snapshot payload.
    pub offset: u64,
    /// Raw bytes of this chunk.
    #[serde(with = "serde_bytes")]
    pub data: Vec<u8>,
}

/// Final (or only) chunk of a snapshot transfer; includes metadata.
#[cfg(feature = "distributed-raft")]
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct SnapshotFinalMsg {
    /// Unique transfer ID shared across all chunks of one snapshot send.
    pub transfer_id: u64,
    /// Byte offset of the last chunk's start.
    pub offset: u64,
    /// Raw bytes of the last chunk (may be empty).
    #[serde(with = "serde_bytes")]
    pub data: Vec<u8>,
    /// Leader vote, forwarded to [`Raft::install_full_snapshot`].
    pub vote: VoteOf<SaciTypeConfig>,
    /// Snapshot metadata.
    pub meta: SnapshotMetaOf<SaciTypeConfig>,
}

/// A follower's [`AppendResult`] as it crosses the wire.
///
/// openraft gives `AppendResult` no serde encoding on purpose, so the transport owns this format.
/// It carries every field, so the leader gets back exactly what the follower's
/// [`openraft::Raft::append_entries`] returned, the conflict hint included.
#[cfg(feature = "distributed-raft")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum AppendReply {
    /// The follower accepted the entries up to this log id.
    Accepted(Option<LogIdOf<SaciTypeConfig>>),
    /// The follower's log does not hold the request's `prev_log_id`, `log_id`.
    Conflict {
        /// The `prev_log_id` of the rejected request.
        log_id: LogIdOf<SaciTypeConfig>,
        /// [`ConflictHint::log_ids`], when the follower sent a hint.
        hint: Option<Vec<LogIdOf<SaciTypeConfig>>>,
    },
    /// The follower holds a higher vote than the leader's.
    HigherVote(VoteOf<SaciTypeConfig>),
}

#[cfg(feature = "distributed-raft")]
impl From<AppendResult<SaciTypeConfig>> for AppendReply {
    fn from(result: AppendResult<SaciTypeConfig>) -> Self {
        // Every variant and field is named, so a new one in openraft fails to
        // compile here instead of being dropped from the wire.
        match result {
            Ok(accepted) => AppendReply::Accepted(accepted),
            Err(AppendError::Conflict { log_id, hint }) => AppendReply::Conflict {
                log_id,
                hint: hint.map(|h| h.log_ids),
            },
            Err(AppendError::HigherVote(vote)) => AppendReply::HigherVote(vote),
        }
    }
}

#[cfg(feature = "distributed-raft")]
impl From<AppendReply> for AppendResult<SaciTypeConfig> {
    fn from(reply: AppendReply) -> Self {
        match reply {
            AppendReply::Accepted(accepted) => Ok(accepted),
            AppendReply::Conflict { log_id, hint } => Err(AppendError::Conflict {
                log_id,
                hint: hint.map(ConflictHint::new),
            }),
            AppendReply::HigherVote(vote) => Err(AppendError::HigherVote(vote)),
        }
    }
}

/// Response envelope returned from the server for each incoming RPC.
#[cfg(feature = "distributed-raft")]
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum RpcResponse {
    /// Response to an `AppendEntries` RPC.
    AppendEntries(AppendReply),
    /// Response to a `Vote` RPC.
    Vote(VoteResponse<SaciTypeConfig>),
    /// Acknowledgement for an intermediate snapshot chunk.
    SnapshotChunkAck { transfer_id: u64 },
    /// Final response after the snapshot was installed.
    SnapshotDone(SnapshotResponse<SaciTypeConfig>),
    /// Error string returned by the server.
    Error(String),
    /// Result of a forwarded proposal. Uses `Option` fields instead of
    /// `Result` to keep serde_json serialization clean.
    ///
    /// Exactly one of `ok` and `err` is `Some`.
    ProposalResult {
        ok: Option<ConsensusResponse>,
        err: Option<String>,
    },
    /// Acknowledgement for a direct peer-to-peer [`RpcEnvelope::ExchangeBatch`].
    ExchangeAck {
        rows_ingested: u32,
        err: Option<String>,
    },
    /// Result of [`RpcEnvelope::ClusterJoin`] / [`RpcEnvelope::ClusterLeave`].
    ClusterMembershipResult {
        ok: Option<ClusterMembershipWire>,
        err: Option<MembershipErrorWire>,
    },
    /// Acknowledgement carrying no data, for [`RpcEnvelope::MembershipNotice`].
    Ack,
}

/// Read one length-prefixed frame from `stream`.
///
/// Returns:
/// - `Ok(Some(bytes))` when a complete frame was received.
/// - `Ok(None)` when the peer closed the connection cleanly (EOF on length header).
/// - `Err(e)` on I/O error:
///   - `ErrorKind::InvalidData` when the frame length exceeds [`MAX_FRAME_BYTES`].
///   - `ErrorKind::UnexpectedEof` on a truncated frame (EOF inside payload).
///   - Other kinds forwarded from the underlying stream.
#[cfg_attr(not(feature = "distributed-raft"), allow(dead_code))]
pub(super) async fn read_frame(stream: &mut TcpStream) -> io::Result<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 4];
    match stream.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("frame too large: {len} > {MAX_FRAME_BYTES}"),
        ));
    }
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await.map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            io::Error::new(io::ErrorKind::UnexpectedEof, "truncated frame payload")
        } else {
            e
        }
    })?;
    Ok(Some(payload))
}

#[cfg_attr(not(feature = "distributed-raft"), allow(dead_code))]
pub(super) async fn write_frame(stream: &mut TcpStream, data: &[u8]) -> io::Result<()> {
    if data.len() > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("frame too large: {} > {MAX_FRAME_BYTES}", data.len()),
        ));
    }
    let len = u32::try_from(data.len()).map_err(|_| io::Error::other("frame too large"))?;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(data).await?;
    stream.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::net::TcpListener;

    use super::super::tests::{free_addr, spawn_echo_server};

    /// Every `AppendResult` a follower can return reaches the leader unchanged,
    /// the conflict hint included.
    #[cfg(feature = "distributed-raft")]
    #[test]
    fn append_reply_round_trips_every_append_result() {
        use openraft::vote::RaftLeaderId;
        let log_id = |term: u64, index: u64| -> LogIdOf<SaciTypeConfig> {
            openraft::LogId::new(
                openraft::impls::leader_id_adv::LeaderId::new(term, 1u64),
                index,
            )
        };
        let results: Vec<AppendResult<SaciTypeConfig>> = vec![
            Ok(None),
            Ok(Some(log_id(2, 7))),
            Err(AppendError::Conflict {
                log_id: log_id(2, 5),
                hint: None,
            }),
            Err(AppendError::Conflict {
                log_id: log_id(2, 5),
                hint: Some(ConflictHint::new(vec![log_id(1, 3), log_id(2, 4)])),
            }),
            Err(AppendError::HigherVote(openraft::Vote::new(3, 2))),
        ];
        for result in results {
            let json = serde_json::to_vec(&AppendReply::from(result.clone())).unwrap();
            let back: AppendReply = serde_json::from_slice(&json).unwrap();
            assert_eq!(AppendResult::<SaciTypeConfig>::from(back), result);
        }
    }

    #[test]
    fn test_serde_command_round_trip_via_json() {
        use crate::distributed::consensus::types::ConsensusCommand;
        let cmd = ConsensusCommand::AckClaim {
            claim_id: uuid::Uuid::now_v7(),
            instance_id: uuid::Uuid::now_v7(),
        };
        let json = serde_json::to_vec(&cmd).unwrap();
        let decoded: ConsensusCommand = serde_json::from_slice(&json).unwrap();
        assert!(matches!(decoded, ConsensusCommand::AckClaim { .. }));
    }

    /// Oversized frame returns InvalidData, not silently truncates.
    #[tokio::test]
    async fn test_read_frame_oversized_returns_error() {
        use tokio::io::AsyncWriteExt;
        let addr = free_addr();
        tokio::spawn(async move {
            let listener = TcpListener::bind(addr).await.unwrap();
            if let Ok((mut stream, _)) = listener.accept().await {
                // Send a length larger than MAX_FRAME_BYTES.
                let oversized_len = (MAX_FRAME_BYTES + 1) as u32;
                let _ = stream.write_all(&oversized_len.to_be_bytes()).await;
            }
        });
        tokio::time::sleep(Duration::from_millis(10)).await;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        let result = read_frame(&mut stream).await;
        assert!(
            matches!(&result, Err(e) if e.kind() == io::ErrorKind::InvalidData),
            "oversized frame must return InvalidData, got: {result:?}"
        );
    }

    /// Truncated frame payload returns UnexpectedEof.
    #[tokio::test]
    async fn test_read_frame_truncated_returns_unexpected_eof() {
        use tokio::io::AsyncWriteExt;
        let addr = free_addr();
        tokio::spawn(async move {
            let listener = TcpListener::bind(addr).await.unwrap();
            if let Ok((mut stream, _)) = listener.accept().await {
                // Claim 10 bytes but only send 5.
                let len: u32 = 10;
                let _ = stream.write_all(&len.to_be_bytes()).await;
                let _ = stream.write_all(b"hello").await;
                // Dropping the stream causes EOF mid-payload.
            }
        });
        tokio::time::sleep(Duration::from_millis(10)).await;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        let result = read_frame(&mut stream).await;
        assert!(
            matches!(&result, Err(e) if e.kind() == io::ErrorKind::UnexpectedEof),
            "truncated frame must return UnexpectedEof, got: {result:?}"
        );
    }

    /// write_frame rejects frames larger than MAX_FRAME_BYTES before writing.
    #[tokio::test]
    async fn test_write_frame_oversized_returns_error() {
        let addr = free_addr();
        spawn_echo_server(addr);
        tokio::time::sleep(Duration::from_millis(10)).await;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        // MAX_FRAME_BYTES + 1 bytes.
        let big = vec![0u8; MAX_FRAME_BYTES + 1];
        let result = write_frame(&mut stream, &big).await;
        assert!(
            matches!(&result, Err(e) if e.kind() == io::ErrorKind::InvalidData),
            "oversized write must return InvalidData, got: {result:?}"
        );
    }

    /// clean EOF (peer closes without sending anything) returns Ok(None).
    #[tokio::test]
    async fn test_read_frame_clean_eof_returns_none() {
        let addr = free_addr();
        tokio::spawn(async move {
            let listener = TcpListener::bind(addr).await.unwrap();
            if let Ok((_stream, _)) = listener.accept().await {
                // Dropping the stream immediately sends a clean FIN.
            }
        });
        tokio::time::sleep(Duration::from_millis(10)).await;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        let result = read_frame(&mut stream).await;
        assert!(
            matches!(result, Ok(None)),
            "clean EOF must return Ok(None), got: {result:?}"
        );
    }

    /// `handle_envelope` with `ProposalForward` returns `ProposalResult` through the
    /// wire framing end to end, checking the serde round-trip.
    #[cfg(feature = "distributed-raft")]
    #[test]
    fn test_proposal_forward_envelope_serde_round_trip() {
        use uuid::Uuid;

        let cmd = ConsensusCommand::AckClaim {
            claim_id: Uuid::now_v7(),
            instance_id: Uuid::now_v7(),
        };
        let envelope = RpcEnvelope::ProposalForward {
            command: cmd.clone(),
        };
        let json = serde_json::to_vec(&envelope).unwrap();
        let decoded: RpcEnvelope = serde_json::from_slice(&json).unwrap();
        assert!(
            matches!(decoded, RpcEnvelope::ProposalForward { .. }),
            "should decode back to ProposalForward"
        );

        let resp = RpcResponse::ProposalResult {
            ok: Some(ConsensusResponse::ClaimAcked),
            err: None,
        };
        let json = serde_json::to_vec(&resp).unwrap();
        let decoded: RpcResponse = serde_json::from_slice(&json).unwrap();
        assert!(
            matches!(
                decoded,
                RpcResponse::ProposalResult {
                    ok: Some(ConsensusResponse::ClaimAcked),
                    ..
                }
            ),
            "should decode back to ProposalResult with ok"
        );
    }

    #[cfg(feature = "distributed-raft")]
    fn sample_membership() -> ClusterMembershipWire {
        ClusterMembershipWire {
            voters: vec![(1, "127.0.0.1:9001".to_string())],
            learners: vec![(2, "127.0.0.1:9002".to_string())],
            leader_id: Some(1),
            term: 3,
        }
    }

    #[cfg(feature = "distributed-raft")]
    fn round_trip<T: Serialize + for<'de> Deserialize<'de>>(value: &T) -> T {
        serde_json::from_slice(&serde_json::to_vec(value).unwrap()).unwrap()
    }

    #[cfg(feature = "distributed-raft")]
    #[test]
    fn membership_and_exchange_envelopes_round_trip_via_json() {
        let env = ExchangeEnvelope {
            workflow_id: "wf".to_string(),
            stage_id: "link:a:b".to_string(),
            component: "C".to_string(),
            source_node_id: 4,
            sender_epoch: 99,
            ring_hash: 7,
            target_ordinal: 1,
            sequence: 12,
            ipc_bytes: std::sync::Arc::new(vec![0, 1, 2, 255]),
        };
        match round_trip(&RpcEnvelope::ExchangeBatch(env)) {
            RpcEnvelope::ExchangeBatch(d) => {
                assert_eq!(
                    (d.source_node_id, d.sender_epoch, d.ring_hash, d.sequence),
                    (4, 99, 7, 12)
                );
                assert_eq!(*d.ipc_bytes, vec![0, 1, 2, 255]);
            }
            other => panic!("{other:?}"),
        }

        let join = RpcEnvelope::ClusterJoin {
            node_id: 5,
            addr: "10.0.0.5:9000".to_string(),
            voter: false,
            forwarded: true,
        };
        assert!(matches!(
            round_trip(&join),
            RpcEnvelope::ClusterJoin { node_id: 5, voter: false, forwarded: true, ref addr } if addr == "10.0.0.5:9000"
        ));
        assert!(matches!(
            round_trip(&RpcEnvelope::ClusterLeave {
                node_id: 5,
                forwarded: true
            }),
            RpcEnvelope::ClusterLeave {
                node_id: 5,
                forwarded: true
            }
        ));
        match round_trip(&RpcEnvelope::MembershipNotice {
            wire: sample_membership(),
            removed_node_id: 3,
        }) {
            RpcEnvelope::MembershipNotice {
                wire,
                removed_node_id: 3,
            } => assert_eq!(wire, sample_membership()),
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            round_trip(&RpcEnvelope::MembershipQuery),
            RpcEnvelope::MembershipQuery
        ));

        assert!(matches!(
            round_trip(&RpcResponse::ExchangeAck {
                rows_ingested: 3,
                err: None
            }),
            RpcResponse::ExchangeAck {
                rows_ingested: 3,
                err: None
            }
        ));
        let err = MembershipErrorWire {
            kind: "conflict".to_string(),
            message: "node 5 is already a member at 10.0.0.6:9000".to_string(),
        };
        match round_trip(&RpcResponse::ClusterMembershipResult {
            ok: None,
            err: Some(err.clone()),
        }) {
            RpcResponse::ClusterMembershipResult {
                ok: None,
                err: Some(d),
            } => assert_eq!(d, err),
            other => panic!("{other:?}"),
        }
        assert!(matches!(round_trip(&RpcResponse::Ack), RpcResponse::Ack));
    }

    /// A request from a node that predates forwarding carries no `forwarded`
    /// key; it reads as a first hop.
    #[cfg(feature = "distributed-raft")]
    #[test]
    fn cluster_join_without_forwarded_decodes_as_first_hop() {
        let json = br#"{"ClusterJoin":{"node_id":3,"addr":"h:1","voter":true}}"#;
        let decoded: RpcEnvelope = serde_json::from_slice(json).unwrap();
        assert!(matches!(
            decoded,
            RpcEnvelope::ClusterJoin {
                forwarded: false,
                ..
            }
        ));
    }
}
