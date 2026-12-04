//! Checkpoint write handlers.
//!
//! [`apply_checkpoint`] writes a stage checkpoint and bumps the owning master
//! batch's `checkpoint_seq` in one transaction, with content-hash idempotency
//! so a replayed log entry does not double-count. [`apply_save_accumulator`]
//! does the same for a window accumulator and, in the same transaction, drops
//! the checkpoint it supersedes and the rebalanced shard it consumed.

use redb::{ReadableTable, WriteTransaction};
use serde::Deserialize;
use uuid::Uuid;

use crate::SaciError;
use crate::SaciResult;
use crate::distributed::accumulator_store::partition_accumulator_claim_id;
use crate::distributed::checkpoint::{ACCUMULATOR_STAGE_SENTINEL, ConsumedShard};
use crate::distributed::consensus::types::{ClaimStatus, ConsensusResponse};
use crate::distributed::partition::MAX_LOG_ENTRY_BYTES;

use super::super::keys::{checkpoint_content_hash, checkpoint_key, dec, enc};
use super::super::records::{
    CHECKPOINTS, CLAIMS, CheckpointRecord, ClaimRecord, MASTER_BATCHES, MasterBatchRecord,
};

/// The `Error` response for a payload at or over the log entry cap.
fn oversize_error(len: usize) -> Option<ConsensusResponse> {
    (len >= MAX_LOG_ENTRY_BYTES).then(|| ConsensusResponse::Error {
        message: format!(
            "Checkpoint ipc_bytes ({len} bytes) exceeds MAX_LOG_ENTRY_BYTES ({MAX_LOG_ENTRY_BYTES})"
        ),
    })
}

/// The `Error` response for an accumulator save under a claim taken before a
/// rebalance re-sharded the state it loaded.
fn fenced_error(claim_id: Uuid) -> ConsensusResponse {
    ConsensusResponse::Error {
        message: format!(
            "accumulator checkpoint refused: claim {claim_id} predates a partition rebalance"
        ),
    }
}

fn read_claim_in_txn(txn: &WriteTransaction, claim_id: Uuid) -> SaciResult<Option<ClaimRecord>> {
    let table = txn
        .open_table(CLAIMS)
        .map_err(|e| SaciError::generic(format!("open claims: {e}")))?;
    table
        .get(claim_id.as_bytes().as_slice())
        .map_err(|e| SaciError::generic(format!("get claim: {e}")))?
        .map(|guard| dec(guard.value()))
        .transpose()
}

/// Write the `(claim_id, stage_idx)` checkpoint inside `txn` and return the
/// owning master batch's `checkpoint_seq`.
///
/// A record with the same content hash already in place returns the current
/// sequence without incrementing it, so a replayed entry, or a retry carrying a
/// fresh `now_at_propose`, counts once.
fn write_checkpoint_in_txn(
    txn: &WriteTransaction,
    claim_id: Uuid,
    stage_idx: u32,
    batch_id: u64,
    ipc_bytes: Vec<u8>,
    schema_id: u32,
    now_at_propose: u64,
) -> SaciResult<u64> {
    let content_hash = checkpoint_content_hash(claim_id.as_bytes(), stage_idx, &ipc_bytes);
    let key = checkpoint_key(claim_id.as_bytes(), stage_idx);

    let already_exists = {
        let cp_table = txn
            .open_table(CHECKPOINTS)
            .map_err(|e| SaciError::generic(format!("open checkpoints (idempotency): {e}")))?;
        let raw = cp_table
            .get(key.as_slice())
            .map_err(|e| SaciError::generic(format!("get checkpoint (idempotency): {e}")))?
            .map(|g| g.value().to_vec());
        match raw {
            Some(existing_bytes) => {
                dec::<CheckpointHeader>(&existing_bytes)?.content_hash == content_hash
            }
            None => false,
        }
    };

    let mut batch_table = txn
        .open_table(MASTER_BATCHES)
        .map_err(|e| SaciError::generic(format!("open master_batches: {e}")))?;
    let existing: Option<MasterBatchRecord> = {
        let raw = batch_table
            .get(batch_id)
            .map_err(|e| SaciError::generic(format!("get master_batch: {e}")))?
            .map(|guard| guard.value().to_vec());
        raw.map(|bytes| dec(&bytes)).transpose()?
    };
    if already_exists {
        return Ok(existing.map_or(0, |br| br.checkpoint_seq));
    }
    let seq = match existing {
        None => 0u64,
        Some(mut br) => {
            br.checkpoint_seq += 1;
            let seq = br.checkpoint_seq;
            let updated = enc(&br)?;
            batch_table
                .insert(batch_id, updated.as_slice())
                .map_err(|e| SaciError::generic(format!("update master_batch: {e}")))?;
            seq
        }
    };

    let record = CheckpointRecord {
        batch_id,
        stage_idx,
        ipc_bytes,
        schema_id,
        created_at: now_at_propose,
        content_hash,
    };
    let bytes = enc(&record)?;
    let mut cp_table = txn
        .open_table(CHECKPOINTS)
        .map_err(|e| SaciError::generic(format!("open checkpoints: {e}")))?;
    cp_table
        .insert(key.as_slice(), bytes.as_slice())
        .map_err(|e| SaciError::generic(format!("insert checkpoint: {e}")))?;
    Ok(seq)
}

pub(crate) fn apply_checkpoint(
    db: &redb::Database,
    claim_id: Uuid,
    stage_idx: u32,
    ipc_bytes: Vec<u8>,
    schema_id: u32,
    now_at_propose: u64,
) -> SaciResult<ConsensusResponse> {
    if let Some(resp) = oversize_error(ipc_bytes.len()) {
        return Ok(resp);
    }

    let txn = db
        .begin_write()
        .map_err(|e| SaciError::generic(format!("redb write txn: {e}")))?;
    let Some(claim) = read_claim_in_txn(&txn, claim_id)? else {
        return Ok(ConsensusResponse::Error {
            message: format!("claim_id {claim_id} not found"),
        });
    };
    if stage_idx == ACCUMULATOR_STAGE_SENTINEL && claim.accumulator_fenced {
        return Ok(fenced_error(claim_id));
    }
    let checkpoint_id = write_checkpoint_in_txn(
        &txn,
        claim_id,
        stage_idx,
        claim.batch_id,
        ipc_bytes,
        schema_id,
        now_at_propose,
    )?;
    txn.commit()
        .map_err(|e| SaciError::generic(format!("commit: {e}")))?;
    Ok(ConsensusResponse::CheckpointWritten { checkpoint_id })
}

/// Write a window accumulator checkpoint for a live claim and, atomically,
/// retire the state it replaces.
///
/// `supersedes` names the claim whose accumulator checkpoint this one replaces;
/// it is removed when that claim belongs to the same instance or was released
/// back to the pool. `consumed_shard` names the rebalanced shard the runner
/// loaded; it is removed in the same apply.
///
/// A save built on state that changed since the runner loaded it is refused:
/// a `supersedes` checkpoint a rebalance re-sharded away, or a shard whose
/// `created_at` no longer matches. A replay of a save already written keeps
/// answering `CheckpointWritten`.
pub(crate) fn apply_save_accumulator(
    db: &redb::Database,
    claim_id: Uuid,
    ipc_bytes: Vec<u8>,
    schema_id: u32,
    supersedes: Option<Uuid>,
    consumed_shard: Option<ConsumedShard>,
    now_at_propose: u64,
) -> SaciResult<ConsensusResponse> {
    if let Some(resp) = oversize_error(ipc_bytes.len()) {
        return Ok(resp);
    }

    let txn = db
        .begin_write()
        .map_err(|e| SaciError::generic(format!("redb write txn: {e}")))?;
    let Some(claim) = read_claim_in_txn(&txn, claim_id)? else {
        return Ok(ConsensusResponse::Error {
            message: format!("claim {claim_id} not found"),
        });
    };
    if claim.status != ClaimStatus::Claimed {
        return Ok(ConsensusResponse::Error {
            message: format!("claim {claim_id} not in Claimed state"),
        });
    }
    if claim.accumulator_fenced {
        return Ok(fenced_error(claim_id));
    }
    if claim.accumulator_superseded {
        return Ok(ConsensusResponse::Error {
            message: format!(
                "accumulator checkpoint refused: claim {claim_id} was already superseded"
            ),
        });
    }
    // The consumed shard's stored `created_at`, read once by the stale-load
    // check and kept for the removal below. A replay of a written save skips
    // the check, and the removal reads it then.
    let mut checked_shard = None;
    if !accumulator_already_written(&txn, claim_id, &ipc_bytes)? {
        match stale_load_check(&txn, claim_id, supersedes, consumed_shard)? {
            LoadCheck::Refused(refusal) => return Ok(refusal),
            LoadCheck::Current { shard_created_at } => checked_shard = Some(shard_created_at),
        }
    }

    let checkpoint_id = write_checkpoint_in_txn(
        &txn,
        claim_id,
        ACCUMULATOR_STAGE_SENTINEL,
        claim.batch_id,
        ipc_bytes,
        schema_id,
        now_at_propose,
    )?;

    if let Some(prev) = supersedes
        && prev != claim_id
        && let Some(mut prev_claim) = read_claim_in_txn(&txn, prev)?
        && (prev_claim.instance_id == claim.instance_id || prev_claim.instance_id == [0u8; 16])
    {
        let mut cp_table = txn
            .open_table(CHECKPOINTS)
            .map_err(|e| SaciError::generic(format!("open checkpoints: {e}")))?;
        cp_table
            .remove(checkpoint_key(prev.as_bytes(), ACCUMULATOR_STAGE_SENTINEL).as_slice())
            .map_err(|e| SaciError::generic(format!("remove superseded checkpoint: {e}")))?;
        drop(cp_table);
        prev_claim.accumulator_superseded = true;
        let mut claims = txn
            .open_table(CLAIMS)
            .map_err(|e| SaciError::generic(format!("open claims: {e}")))?;
        claims
            .insert(prev.as_bytes().as_slice(), enc(&prev_claim)?.as_slice())
            .map_err(|e| SaciError::generic(format!("mark superseded claim: {e}")))?;
    }

    if let Some(shard) = consumed_shard
        && let Some(loaded_at) = shard.created_at
    {
        let shard_id = partition_accumulator_claim_id(shard.ordinal);
        // Neither write above touches the shard key: a claim id is never a
        // partition shard id.
        let stored = match checked_shard {
            Some(stored) => stored,
            None => checkpoint_header_in_txn(&txn, shard_id, ACCUMULATOR_STAGE_SENTINEL)?
                .map(|cp| cp.created_at),
        };
        if stored == Some(loaded_at) {
            let mut cp_table = txn
                .open_table(CHECKPOINTS)
                .map_err(|e| SaciError::generic(format!("open checkpoints: {e}")))?;
            cp_table
                .remove(checkpoint_key(shard_id.as_bytes(), ACCUMULATOR_STAGE_SENTINEL).as_slice())
                .map_err(|e| SaciError::generic(format!("remove consumed shard: {e}")))?;
        }
    }

    txn.commit()
        .map_err(|e| SaciError::generic(format!("commit: {e}")))?;
    Ok(ConsensusResponse::CheckpointWritten { checkpoint_id })
}

/// Whether `(claim_id, ACCUMULATOR_STAGE_SENTINEL)` already holds exactly
/// `ipc_bytes`, as it does when a written save is applied again.
fn accumulator_already_written(
    txn: &WriteTransaction,
    claim_id: Uuid,
    ipc_bytes: &[u8],
) -> SaciResult<bool> {
    let hash = checkpoint_content_hash(claim_id.as_bytes(), ACCUMULATOR_STAGE_SENTINEL, ipc_bytes);
    Ok(
        checkpoint_header_in_txn(txn, claim_id, ACCUMULATOR_STAGE_SENTINEL)?
            .is_some_and(|cp| cp.content_hash == hash),
    )
}

/// What [`stale_load_check`] found.
enum LoadCheck {
    /// The save names state a rebalance replaced.
    Refused(ConsensusResponse),
    /// The state the save names is still in place; `shard_created_at` is the
    /// stored `created_at` of the consumed shard, when the save names one.
    Current { shard_created_at: Option<u64> },
}

/// Whether the state a save loaded is still in place.
fn stale_load_check(
    txn: &WriteTransaction,
    claim_id: Uuid,
    supersedes: Option<Uuid>,
    consumed_shard: Option<ConsumedShard>,
) -> SaciResult<LoadCheck> {
    if let Some(prev) = supersedes
        && prev != claim_id
        && !checkpoint_exists_in_txn(txn, prev, ACCUMULATOR_STAGE_SENTINEL)?
    {
        return Ok(LoadCheck::Refused(ConsensusResponse::Error {
            message: format!(
                "accumulator checkpoint refused: superseded checkpoint of claim {prev} was re-sharded by a partition rebalance"
            ),
        }));
    }
    let mut shard_created_at = None;
    if let Some(shard) = consumed_shard {
        shard_created_at = checkpoint_header_in_txn(
            txn,
            partition_accumulator_claim_id(shard.ordinal),
            ACCUMULATOR_STAGE_SENTINEL,
        )?
        .map(|cp| cp.created_at);
        if shard_created_at != shard.created_at {
            return Ok(LoadCheck::Refused(ConsensusResponse::Error {
                message: format!(
                    "accumulator checkpoint refused: shard {} changed since it was loaded",
                    shard.ordinal
                ),
            }));
        }
    }
    Ok(LoadCheck::Current { shard_created_at })
}

/// The two fields of a stored checkpoint the apply path reads. Decoding only
/// these skips the record's `ipc_bytes` rather than collecting them, which
/// would allocate the whole checkpoint under the write lock.
#[derive(Deserialize)]
struct CheckpointHeader {
    created_at: u64,
    content_hash: u64,
}

/// Whether `(claim_id, stage_idx)` holds a checkpoint, without decoding it.
fn checkpoint_exists_in_txn(
    txn: &WriteTransaction,
    claim_id: Uuid,
    stage_idx: u32,
) -> SaciResult<bool> {
    let table = txn
        .open_table(CHECKPOINTS)
        .map_err(|e| SaciError::generic(format!("open checkpoints: {e}")))?;
    Ok(table
        .get(checkpoint_key(claim_id.as_bytes(), stage_idx).as_slice())
        .map_err(|e| SaciError::generic(format!("get checkpoint: {e}")))?
        .is_some())
}

fn checkpoint_header_in_txn(
    txn: &WriteTransaction,
    claim_id: Uuid,
    stage_idx: u32,
) -> SaciResult<Option<CheckpointHeader>> {
    let table = txn
        .open_table(CHECKPOINTS)
        .map_err(|e| SaciError::generic(format!("open checkpoints: {e}")))?;
    table
        .get(checkpoint_key(claim_id.as_bytes(), stage_idx).as_slice())
        .map_err(|e| SaciError::generic(format!("get checkpoint: {e}")))?
        .map(|guard| dec(guard.value()))
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::distributed::consensus::state_machine::tests::{small_ipc, temp_db};
    use crate::distributed::consensus::state_machine::{apply, read_checkpoint, read_master_batch};
    use crate::distributed::consensus::types::ConsensusCommand;

    #[test]
    fn test_checkpoint_written_and_read() {
        let (db, _path) = temp_db();
        apply(
            &db,
            ConsensusCommand::RegisterMasterBatch {
                batch_id: 1,
                component: "x".to_string(),
                schema_id: 1,
                ipc_bytes: small_ipc(),
                total_rows: 100,
                now_at_propose: 0,
            },
        )
        .unwrap();
        let claim_id = uuid::Uuid::now_v7();
        let inst = uuid::Uuid::now_v7();
        apply(
            &db,
            ConsensusCommand::ClaimRowRange {
                batch_id: 1,
                row_range_start: 0,
                row_range_end: 100,
                claim_id,
                instance_id: inst,
                lease_ttl_millis: 30_000,
                now_at_propose: 0,
            },
        )
        .unwrap();

        let resp = apply(
            &db,
            ConsensusCommand::Checkpoint {
                claim_id,
                stage_idx: 2,
                ipc_bytes: vec![0xCA, 0xFE],
                schema_id: 1,
                now_at_propose: 0,
            },
        )
        .unwrap();
        assert!(
            matches!(resp, ConsensusResponse::CheckpointWritten { .. }),
            "{resp:?}"
        );

        let cp = read_checkpoint(&db, claim_id, 2).unwrap().unwrap();
        assert_eq!(cp.stage_idx, 2);
        assert_eq!(cp.ipc_bytes, vec![0xCA, 0xFE]);
    }

    #[test]
    fn test_checkpoint_oversize_rejected() {
        let (db, _path) = temp_db();
        apply(
            &db,
            ConsensusCommand::RegisterMasterBatch {
                batch_id: 1,
                component: "x".to_string(),
                schema_id: 1,
                ipc_bytes: small_ipc(),
                total_rows: 100,
                now_at_propose: 0,
            },
        )
        .unwrap();
        let claim_id = uuid::Uuid::now_v7();
        let inst = uuid::Uuid::now_v7();
        apply(
            &db,
            ConsensusCommand::ClaimRowRange {
                batch_id: 1,
                row_range_start: 0,
                row_range_end: 100,
                claim_id,
                instance_id: inst,
                lease_ttl_millis: 30_000,
                now_at_propose: 0,
            },
        )
        .unwrap();

        let big = vec![0u8; MAX_LOG_ENTRY_BYTES]; // at limit → rejected
        let resp = apply(
            &db,
            ConsensusCommand::Checkpoint {
                claim_id,
                stage_idx: 0,
                ipc_bytes: big,
                schema_id: 1,
                now_at_propose: 0,
            },
        )
        .unwrap();
        assert!(matches!(resp, ConsensusResponse::Error { .. }), "{resp:?}");
    }

    #[test]
    fn checkpoint_replay_idempotent() {
        let (db, _path) = temp_db();
        apply(
            &db,
            ConsensusCommand::RegisterMasterBatch {
                batch_id: 1,
                component: "x".to_string(),
                schema_id: 1,
                ipc_bytes: small_ipc(),
                total_rows: 100,
                now_at_propose: 0,
            },
        )
        .unwrap();
        let claim_id = uuid::Uuid::now_v7();
        let inst = uuid::Uuid::now_v7();
        apply(
            &db,
            ConsensusCommand::ClaimRowRange {
                batch_id: 1,
                row_range_start: 0,
                row_range_end: 100,
                claim_id,
                instance_id: inst,
                lease_ttl_millis: 30_000,
                now_at_propose: 0,
            },
        )
        .unwrap();

        let cp_cmd = ConsensusCommand::Checkpoint {
            claim_id,
            stage_idx: 0,
            ipc_bytes: vec![0xCA, 0xFE],
            schema_id: 1,
            now_at_propose: 999, // deterministic identity key
        };

        let resp1 = apply(&db, cp_cmd.clone()).unwrap();
        let ConsensusResponse::CheckpointWritten {
            checkpoint_id: seq1,
        } = resp1
        else {
            panic!("expected CheckpointWritten, got {resp1:?}");
        };

        // Replay must not double-increment checkpoint_seq.
        let resp2 = apply(&db, cp_cmd).unwrap();
        let ConsensusResponse::CheckpointWritten {
            checkpoint_id: seq2,
        } = resp2
        else {
            panic!("expected CheckpointWritten on replay, got {resp2:?}");
        };
        assert_eq!(
            seq2, seq1,
            "checkpoint_seq must not increment on idempotent replay"
        );

        let batch = read_master_batch(&db, 1).unwrap().unwrap();
        assert_eq!(batch.checkpoint_seq, seq1, "master batch seq must be seq1");
    }

    /// Applying the same checkpoint body twice (even with different
    /// `now_at_propose`) must increment `checkpoint_seq` exactly once.
    #[test]
    fn test_checkpoint_replay_idempotent_across_retries() {
        let (db, _path) = temp_db();
        let instance = uuid::Uuid::now_v7();
        apply(
            &db,
            ConsensusCommand::RegisterMasterBatch {
                batch_id: 1,
                component: "comp".to_string(),
                schema_id: 1,
                ipc_bytes: small_ipc(),
                total_rows: 100,
                now_at_propose: 0,
            },
        )
        .unwrap();
        let claim_id = uuid::Uuid::now_v7();
        apply(
            &db,
            ConsensusCommand::ClaimRowRange {
                batch_id: 1,
                row_range_start: 0,
                row_range_end: 100,
                claim_id,
                instance_id: instance,
                lease_ttl_millis: 90_000,
                now_at_propose: 1_000,
            },
        )
        .unwrap();

        let checkpoint_body = vec![0xCC; 128];

        // First apply: new checkpoint, seq should be 1.
        let resp1 = apply(
            &db,
            ConsensusCommand::Checkpoint {
                claim_id,
                stage_idx: 0,
                ipc_bytes: checkpoint_body.clone(),
                schema_id: 1,
                now_at_propose: 1_000,
            },
        )
        .unwrap();
        let seq1 = match resp1 {
            ConsensusResponse::CheckpointWritten { checkpoint_id } => checkpoint_id,
            other => panic!("expected CheckpointWritten, got {other:?}"),
        };
        assert_eq!(seq1, 1, "first checkpoint must set seq to 1");

        // Second apply: same body, different now_at_propose (retry scenario).
        // checkpoint_seq must NOT increment again.
        let resp2 = apply(
            &db,
            ConsensusCommand::Checkpoint {
                claim_id,
                stage_idx: 0,
                ipc_bytes: checkpoint_body.clone(),
                schema_id: 1,
                now_at_propose: 99_999, // fresh timestamp: must be ignored
            },
        )
        .unwrap();
        let seq2 = match resp2 {
            ConsensusResponse::CheckpointWritten { checkpoint_id } => checkpoint_id,
            other => panic!("expected CheckpointWritten on retry, got {other:?}"),
        };
        assert_eq!(
            seq2, seq1,
            "retry with fresh now_at_propose must not increment checkpoint_seq"
        );
        let batch = read_master_batch(&db, 1).unwrap().unwrap();
        assert_eq!(
            batch.checkpoint_seq, 1,
            "checkpoint_seq must be exactly 1 after idempotent retry"
        );
    }

    /// A save removes the shard it loaded, and is refused when a later
    /// rebalance rewrote that shard: the new shard carries state the save
    /// never saw.
    #[cfg(feature = "windows")]
    #[test]
    fn save_accumulator_consumes_only_the_shard_it_loaded() {
        use crate::distributed::consensus::state_machine::tests::{
            acc_ipc, rebalance, register_and_claim, save_acc,
        };

        let (db, _path) = temp_db();
        let inst = Uuid::now_v7();
        let shard_id = partition_accumulator_claim_id(0);
        let seed = register_and_claim(&db, 1, inst, 10);
        save_acc(&db, seed, acc_ipc("Orders", &[(0, 1, 1.0)]), None, None, 20);

        rebalance(&db, 1, Vec::new(), 100);
        let first = read_checkpoint(&db, shard_id, ACCUMULATOR_STAGE_SENTINEL)
            .unwrap()
            .expect("first shard");
        assert_eq!(first.created_at, 100);
        // The second rebalance re-merges the shard itself and rewrites it.
        rebalance(&db, 1, Vec::new(), 200);

        let stale = register_and_claim(&db, 2, inst, 210);
        let saved = save_acc(
            &db,
            stale,
            acc_ipc("Orders", &[(0, 2, 2.0)]),
            None,
            Some(ConsumedShard {
                ordinal: 0,
                created_at: Some(100),
            }),
            220,
        );
        let ConsensusResponse::Error { message } = saved else {
            panic!("expected a refusal, got {saved:?}");
        };
        assert!(
            message.contains("shard 0 changed since it was loaded"),
            "{message}"
        );
        assert!(
            read_checkpoint(&db, stale, ACCUMULATOR_STAGE_SENTINEL)
                .unwrap()
                .is_none(),
            "a refused save writes nothing"
        );
        let survivor = read_checkpoint(&db, shard_id, ACCUMULATOR_STAGE_SENTINEL)
            .unwrap()
            .expect("the newer shard survives a save naming the older one");
        assert_eq!(survivor.created_at, 200);

        let current = register_and_claim(&db, 3, inst, 230);
        save_acc(
            &db,
            current,
            acc_ipc("Orders", &[(0, 3, 3.0)]),
            None,
            Some(ConsumedShard {
                ordinal: 0,
                created_at: Some(200),
            }),
            240,
        );
        assert!(
            read_checkpoint(&db, shard_id, ACCUMULATOR_STAGE_SENTINEL)
                .unwrap()
                .is_none()
        );
    }

    /// A follower that had not applied a rebalance found no shard and says
    /// so; once the shard exists that save is refused, and a save naming the
    /// shard it read consumes it.
    #[cfg(feature = "windows")]
    #[test]
    fn save_accumulator_refuses_a_save_that_missed_a_shard() {
        use crate::distributed::consensus::state_machine::tests::{
            acc_ipc, rebalance, register_and_claim, save_acc,
        };

        let (db, _path) = temp_db();
        let inst = Uuid::now_v7();
        let shard_id = partition_accumulator_claim_id(0);
        let seed = register_and_claim(&db, 1, inst, 10);
        save_acc(&db, seed, acc_ipc("Orders", &[(0, 1, 1.0)]), None, None, 20);
        rebalance(&db, 1, vec![], 300);

        let late = register_and_claim(&db, 2, inst, 310);
        let saved = save_acc(
            &db,
            late,
            acc_ipc("Orders", &[(0, 2, 2.0)]),
            None,
            Some(ConsumedShard {
                ordinal: 0,
                created_at: None,
            }),
            320,
        );
        let ConsensusResponse::Error { message } = saved else {
            panic!("expected a refusal, got {saved:?}");
        };
        assert!(
            message.contains("shard 0 changed since it was loaded"),
            "{message}"
        );

        let current = register_and_claim(&db, 3, inst, 330);
        let saved = save_acc(
            &db,
            current,
            acc_ipc("Orders", &[(0, 3, 3.0)]),
            None,
            Some(ConsumedShard {
                ordinal: 0,
                created_at: Some(300),
            }),
            340,
        );
        assert!(
            matches!(saved, ConsensusResponse::CheckpointWritten { .. }),
            "{saved:?}"
        );
        assert!(
            read_checkpoint(&db, shard_id, ACCUMULATOR_STAGE_SENTINEL)
                .unwrap()
                .is_none(),
            "the consumed shard is gone"
        );
    }

    /// Replaying a save whose checkpoint a later save of the chain already
    /// superseded is refused, so it cannot resurrect a retired head.
    #[cfg(feature = "windows")]
    #[test]
    fn save_accumulator_replay_does_not_resurrect_a_superseded_checkpoint() {
        use crate::distributed::consensus::state_machine::tests::{
            acc_ipc, register_and_claim, save_acc,
        };

        let (db, _path) = temp_db();
        let inst = Uuid::now_v7();
        let a = register_and_claim(&db, 1, inst, 10);
        let first = acc_ipc("Orders", &[(1, 1, 1.0)]);
        save_acc(&db, a, first.clone(), None, None, 10);
        let b = register_and_claim(&db, 2, inst, 15);
        let saved = save_acc(&db, b, acc_ipc("Orders", &[(1, 2, 2.0)]), Some(a), None, 20);
        assert!(
            matches!(saved, ConsensusResponse::CheckpointWritten { .. }),
            "{saved:?}"
        );
        apply(
            &db,
            ConsensusCommand::AckClaim {
                claim_id: b,
                instance_id: inst,
            },
        )
        .unwrap();

        let replay = save_acc(&db, a, first, None, None, 10);
        let ConsensusResponse::Error { message } = replay else {
            panic!("expected a refusal, got {replay:?}");
        };
        assert!(message.contains("was already superseded"), "{message}");
        assert!(
            read_checkpoint(&db, a, ACCUMULATOR_STAGE_SENTINEL)
                .unwrap()
                .is_none()
        );
    }

    /// `supersedes` removes the previous checkpoint of the same instance only:
    /// another instance's chain is not this save's to retire.
    #[test]
    fn save_accumulator_supersedes_same_instance_only() {
        use crate::distributed::consensus::state_machine::tests::{register_and_claim, save_acc};

        let (db, _path) = temp_db();
        let inst_x = Uuid::now_v7();
        let inst_y = Uuid::now_v7();
        let x1 = register_and_claim(&db, 1, inst_x, 10);
        save_acc(&db, x1, vec![1], None, None, 11);
        let y1 = register_and_claim(&db, 2, inst_y, 10);
        save_acc(&db, y1, vec![2], None, None, 12);

        let x2 = register_and_claim(&db, 3, inst_x, 20);
        save_acc(&db, x2, vec![3], Some(y1), None, 21);
        assert!(
            read_checkpoint(&db, y1, ACCUMULATOR_STAGE_SENTINEL)
                .unwrap()
                .is_some(),
            "another instance's checkpoint stays"
        );

        let x3 = register_and_claim(&db, 4, inst_x, 30);
        save_acc(&db, x3, vec![4], Some(x1), None, 31);
        assert!(
            read_checkpoint(&db, x1, ACCUMULATOR_STAGE_SENTINEL)
                .unwrap()
                .is_none(),
            "the same instance's superseded checkpoint goes"
        );
        assert!(
            read_checkpoint(&db, x3, ACCUMULATOR_STAGE_SENTINEL)
                .unwrap()
                .is_some()
        );
    }

    /// A rebalance moved the superseded checkpoint into a shard, so a save
    /// naming it was built on state that is gone and is refused.
    #[cfg(feature = "windows")]
    #[test]
    fn save_accumulator_refuses_a_checkpoint_a_rebalance_resharded() {
        use crate::distributed::consensus::state_machine::tests::{
            acc_ipc, rebalance, register_and_claim, save_acc,
        };

        let (db, _path) = temp_db();
        let inst = Uuid::now_v7();
        let shard_id = partition_accumulator_claim_id(0);
        let c1 = register_and_claim(&db, 1, inst, 10);
        save_acc(&db, c1, acc_ipc("Orders", &[(0, 1, 1.0)]), None, None, 20);
        rebalance(&db, 1, Vec::new(), 100);
        let shard = read_checkpoint(&db, shard_id, ACCUMULATOR_STAGE_SENTINEL)
            .unwrap()
            .expect("shard 0 written");

        let c2 = register_and_claim(&db, 2, inst, 110);
        let refused = save_acc(
            &db,
            c2,
            acc_ipc("Orders", &[(0, 2, 2.0)]),
            Some(c1),
            None,
            120,
        );
        let ConsensusResponse::Error { message } = refused else {
            panic!("expected a refusal, got {refused:?}");
        };
        assert!(message.contains("re-sharded"), "{message}");
        let after = read_checkpoint(&db, shard_id, ACCUMULATOR_STAGE_SENTINEL)
            .unwrap()
            .expect("shard 0 stays");
        assert_eq!(after.ipc_bytes, shard.ipc_bytes);
        assert!(
            read_checkpoint(&db, c2, ACCUMULATOR_STAGE_SENTINEL)
                .unwrap()
                .is_none()
        );
    }

    /// A released claim's checkpoint is still the head of its runner's
    /// chain: the next save supersedes it, so a rebalance merges one state,
    /// not both.
    #[cfg(feature = "windows")]
    #[test]
    fn save_accumulator_supersedes_its_own_released_claim() {
        use crate::component::Component as _;
        use crate::distributed::accumulator_store::decode_accumulator_ipc;
        use crate::distributed::consensus::state_machine::tests::{
            acc_ipc, rebalance, register_and_claim, save_acc,
        };
        use crate::windows::WindowAccumulator;

        let (db, _path) = temp_db();
        let inst = Uuid::now_v7();
        let x1 = register_and_claim(&db, 1, inst, 10);
        save_acc(&db, x1, acc_ipc("Orders", &[(0, 1, 1.0)]), None, None, 11);
        let released = apply(
            &db,
            ConsensusCommand::ReleaseClaim {
                claim_id: x1,
                instance_id: inst,
            },
        )
        .unwrap();
        assert!(
            matches!(released, ConsensusResponse::ClaimReleased),
            "{released:?}"
        );

        let x2 = register_and_claim(&db, 2, inst, 20);
        let saved = save_acc(
            &db,
            x2,
            acc_ipc("Orders", &[(0, 2, 2.0)]),
            Some(x1),
            None,
            21,
        );
        assert!(
            matches!(saved, ConsensusResponse::CheckpointWritten { .. }),
            "{saved:?}"
        );
        assert!(
            read_checkpoint(&db, x1, ACCUMULATOR_STAGE_SENTINEL)
                .unwrap()
                .is_none(),
            "the released claim's checkpoint is superseded"
        );

        rebalance(&db, 1, Vec::new(), 30);
        let shard = read_checkpoint(
            &db,
            partition_accumulator_claim_id(0),
            ACCUMULATOR_STAGE_SENTINEL,
        )
        .unwrap()
        .expect("shard 0 written");
        let rows = WindowAccumulator::from_record_batch(
            &decode_accumulator_ipc(&shard.ipc_bytes).unwrap().unwrap(),
        )
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].count, 2);
    }

    /// An accumulator save needs a live claim: an unknown claim and an
    /// acknowledged one are both refused.
    #[test]
    fn save_accumulator_refuses_missing_and_non_claimed_claims() {
        use crate::distributed::consensus::state_machine::tests::{register_and_claim, save_acc};

        let (db, _path) = temp_db();
        let unknown = Uuid::now_v7();
        let missing = save_acc(&db, unknown, vec![1], None, None, 10);
        assert!(
            matches!(&missing, ConsensusResponse::Error { message } if message.contains("not found")),
            "{missing:?}"
        );

        let inst = Uuid::now_v7();
        let claim = register_and_claim(&db, 1, inst, 10);
        apply(
            &db,
            ConsensusCommand::AckClaim {
                claim_id: claim,
                instance_id: inst,
            },
        )
        .unwrap();
        let acked = save_acc(&db, claim, vec![1], None, None, 20);
        assert!(
            matches!(&acked, ConsensusResponse::Error { message } if message.contains("not in Claimed state")),
            "{acked:?}"
        );
        assert!(
            read_checkpoint(&db, claim, ACCUMULATOR_STAGE_SENTINEL)
                .unwrap()
                .is_none()
        );
    }
}
