//! Checkpoint write handlers.
//!
//! [`apply_checkpoint`] writes a stage checkpoint and bumps the owning master
//! batch's `checkpoint_seq` in one transaction, with content-hash idempotency
//! so a replayed log entry does not double-count. [`apply_save_accumulator`]
//! does the same for a window accumulator and, in the same transaction, drops
//! the checkpoint it supersedes and the rebalanced shard it consumed.

use redb::{ReadableTable, WriteTransaction};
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
                dec::<CheckpointRecord>(&existing_bytes)?.content_hash == content_hash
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
/// it is removed when that claim belongs to the same instance. `consumed_shard`
/// names the rebalanced shard the runner loaded; it is removed only when its
/// `created_at` still matches, so a shard a later rebalance rewrote survives.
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
        && read_claim_in_txn(&txn, prev)?.is_some_and(|p| p.instance_id == claim.instance_id)
    {
        let mut cp_table = txn
            .open_table(CHECKPOINTS)
            .map_err(|e| SaciError::generic(format!("open checkpoints: {e}")))?;
        cp_table
            .remove(checkpoint_key(prev.as_bytes(), ACCUMULATOR_STAGE_SENTINEL).as_slice())
            .map_err(|e| SaciError::generic(format!("remove superseded checkpoint: {e}")))?;
    }

    if let Some(shard) = consumed_shard {
        let shard_id = partition_accumulator_claim_id(shard.ordinal);
        let key = checkpoint_key(shard_id.as_bytes(), ACCUMULATOR_STAGE_SENTINEL);
        let mut cp_table = txn
            .open_table(CHECKPOINTS)
            .map_err(|e| SaciError::generic(format!("open checkpoints: {e}")))?;
        let created_at = cp_table
            .get(key.as_slice())
            .map_err(|e| SaciError::generic(format!("get shard checkpoint: {e}")))?
            .map(|g| dec::<CheckpointRecord>(g.value()).map(|r| r.created_at))
            .transpose()?;
        if created_at == Some(shard.created_at) {
            cp_table
                .remove(key.as_slice())
                .map_err(|e| SaciError::generic(format!("remove consumed shard: {e}")))?;
        }
    }

    txn.commit()
        .map_err(|e| SaciError::generic(format!("commit: {e}")))?;
    Ok(ConsensusResponse::CheckpointWritten { checkpoint_id })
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

    /// A save removes the shard it loaded only while that shard is unchanged:
    /// a shard a later rebalance rewrote carries state the save never saw.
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
                created_at: 100,
            }),
            220,
        );
        assert!(
            matches!(saved, ConsensusResponse::CheckpointWritten { .. }),
            "{saved:?}"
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
                created_at: 200,
            }),
            240,
        );
        assert!(
            read_checkpoint(&db, shard_id, ACCUMULATOR_STAGE_SENTINEL)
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
}
