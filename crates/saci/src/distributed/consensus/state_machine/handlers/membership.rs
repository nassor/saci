//! Cluster bookkeeping kept in `arrow_sm_meta`: the node ids removed from the
//! cluster, and the partition width of the last applied rebalance.
//!
//! Both values replicate through the log and travel in snapshots, so every
//! node, a new leader included, reads the same answer.

use redb::{Database, ReadableTable, WriteTransaction};

use crate::SaciError;
use crate::SaciResult;
use crate::distributed::consensus::types::ConsensusResponse;

use super::super::keys::{dec, enc};
use super::super::records::{KEY_SM_REBALANCED_WIDTH, KEY_SM_REMOVED_MEMBERS, SM_META_TABLE};

/// Add `node_id` to the removed-member set. Applying it again changes nothing.
pub(crate) fn apply_member_removed(db: &Database, node_id: u64) -> SaciResult<ConsensusResponse> {
    let txn = db
        .begin_write()
        .map_err(|e| SaciError::generic(format!("redb write txn (member removed): {e}")))?;
    {
        let mut table = txn
            .open_table(SM_META_TABLE)
            .map_err(|e| SaciError::generic(format!("open sm_meta (member removed): {e}")))?;
        let mut removed: Vec<u64> = table
            .get(KEY_SM_REMOVED_MEMBERS)
            .map_err(|e| SaciError::generic(format!("get removed members: {e}")))?
            .map(|g| dec(g.value()))
            .transpose()?
            .unwrap_or_default();
        if let Err(at) = removed.binary_search(&node_id) {
            removed.insert(at, node_id);
            let bytes = enc(&removed)?;
            table
                .insert(KEY_SM_REMOVED_MEMBERS, bytes.as_slice())
                .map_err(|e| SaciError::generic(format!("write removed members: {e}")))?;
        }
    }
    txn.commit()
        .map_err(|e| SaciError::generic(format!("commit (member removed): {e}")))?;
    Ok(ConsensusResponse::MemberRemoved { node_id })
}

/// Record `width` as the partition width of the last applied rebalance,
/// inside `txn`.
pub(super) fn write_rebalanced_width(txn: &WriteTransaction, width: u32) -> SaciResult<()> {
    let mut table = txn
        .open_table(SM_META_TABLE)
        .map_err(|e| SaciError::generic(format!("open sm_meta (rebalance width): {e}")))?;
    let bytes = enc(&width)?;
    table
        .insert(KEY_SM_REBALANCED_WIDTH, bytes.as_slice())
        .map_err(|e| SaciError::generic(format!("write rebalanced width: {e}")))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use crate::distributed::consensus::state_machine::tests::temp_db;
    use crate::distributed::consensus::state_machine::{
        apply, dump_state, read_rebalanced_width, read_removed_members, restore_state,
    };
    use crate::distributed::consensus::types::{ConsensusCommand, ConsensusResponse};

    #[test]
    fn member_removed_is_idempotent_and_survives_a_snapshot() {
        let (db, _path) = temp_db();
        for _ in 0..2 {
            let resp = apply(&db, ConsensusCommand::MemberRemoved { node_id: 7 }).unwrap();
            assert!(
                matches!(resp, ConsensusResponse::MemberRemoved { node_id: 7 }),
                "{resp:?}"
            );
        }
        assert_eq!(read_removed_members(&db).unwrap(), BTreeSet::from([7]));

        let (batches, claims, checkpoints, instances, meta) = dump_state(&db).unwrap();
        let (fresh, _fresh_path) = temp_db();
        restore_state(&fresh, batches, claims, checkpoints, instances, None, meta).unwrap();
        assert_eq!(read_removed_members(&fresh).unwrap(), BTreeSet::from([7]));
    }

    #[test]
    fn rebalance_records_its_width() {
        let (db, _path) = temp_db();
        assert_eq!(read_rebalanced_width(&db).unwrap(), None);

        // Nothing to release or re-shard: the width is still recorded.
        let resp = apply(
            &db,
            ConsensusCommand::RebalancePartitions {
                new_num_instances: 3,
                removed_instance_ids: Vec::new(),
                now_at_propose: 10,
            },
        )
        .unwrap();
        assert!(
            matches!(
                resp,
                ConsensusResponse::PartitionsRebalanced {
                    released_claims: 0,
                    rebalanced_accumulators: 0
                }
            ),
            "{resp:?}"
        );
        assert_eq!(read_rebalanced_width(&db).unwrap(), Some(3));

        // Releasing a removed instance's claim also records the width.
        let owner = uuid::Uuid::now_v7();
        crate::distributed::consensus::state_machine::tests::register_and_claim(&db, 1, owner, 20);
        apply(
            &db,
            ConsensusCommand::RebalancePartitions {
                new_num_instances: 2,
                removed_instance_ids: vec![owner],
                now_at_propose: 30,
            },
        )
        .unwrap();
        assert_eq!(read_rebalanced_width(&db).unwrap(), Some(2));
    }
}
