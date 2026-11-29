//! What this node is in the cluster, and the watcher that keeps it current.
//!
//! [`spawn_membership_watcher`] polls the live Raft membership every 500 ms.
//! It resyncs the exchange ring whenever the voters or their addresses change,
//! publishes this node's [`NodeRole`] for the runners, and, on the leader with
//! `auto_rebalance` on, re-shards window accumulators when the voter set
//! differs from the last one a rebalance succeeded for.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::distributed::consensus::driver::ArrowRaftDriverHandle;
use crate::distributed::consensus::store::RedbSharedStore;
use crate::distributed::consensus::transport::ClusterMembershipWire;

/// How often the watcher reads the membership.
const WATCH_INTERVAL: Duration = Duration::from_millis(500);

/// This node's place in the cluster membership.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NodeRole {
    /// Not in the membership yet: a dynamic joiner before its join commits.
    Pending,
    /// A non-voting member: it replicates the log and owns no partition.
    Learner,
    /// A voting member: it owns a partition and runs the workflows.
    Voter,
    /// Was a member and no longer is; terminal.
    Removed,
}

/// Classify `node_id` in `wire`.
///
/// `evicted` is the leader's notice that this node was removed. It wins over
/// the local membership, because a removed node may never apply the log entry
/// that removes it and would otherwise keep seeing itself as a voter.
/// `was_member` turns an absence after membership into [`NodeRole::Removed`].
pub(crate) fn node_role(
    wire: &ClusterMembershipWire,
    node_id: u64,
    was_member: bool,
    evicted: bool,
) -> NodeRole {
    if evicted {
        NodeRole::Removed
    } else if wire.voters.iter().any(|(id, _)| *id == node_id) {
        NodeRole::Voter
    } else if wire.learners.iter().any(|(id, _)| *id == node_id) {
        NodeRole::Learner
    } else if was_member {
        NodeRole::Removed
    } else {
        NodeRole::Pending
    }
}

/// Whether this node should re-shard now: it leads, `auto_rebalance` is on,
/// and the sorted `voters` differ from the set the last successful rebalance
/// was for.
pub(crate) fn rebalance_due(
    auto_rebalance: bool,
    is_leader: bool,
    voters: &[u64],
    last_rebalanced: &[u64],
) -> bool {
    auto_rebalance && is_leader && !voters.is_empty() && voters != last_rebalanced
}

fn sorted_voter_ids(wire: &ClusterMembershipWire) -> Vec<u64> {
    let mut ids: Vec<u64> = wire.voters.iter().map(|(id, _)| *id).collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// The part of a membership snapshot the exchange ring depends on.
fn ring_key(wire: &ClusterMembershipWire) -> Vec<(u64, String)> {
    let mut key = wire.voters.clone();
    key.sort_unstable();
    key
}

/// Spawn the membership watcher and return it with the receiver of this
/// node's [`NodeRole`].
///
/// The watcher stops on `cancel` or once it has published
/// [`NodeRole::Removed`].
pub(crate) fn spawn_membership_watcher(
    handle: ArrowRaftDriverHandle,
    store: RedbSharedStore,
    node_id: u64,
    auto_rebalance: bool,
    evicted: Arc<AtomicBool>,
    cancel: CancellationToken,
) -> (tokio::task::JoinHandle<()>, watch::Receiver<NodeRole>) {
    let initial = handle.membership();
    let mut was_member = matches!(
        node_role(&initial, node_id, false, false),
        NodeRole::Voter | NodeRole::Learner
    );
    let (role_tx, role_rx) = watch::channel(node_role(
        &initial,
        node_id,
        was_member,
        evicted.load(Ordering::SeqCst),
    ));
    let mut last_rebalanced = sorted_voter_ids(&initial);
    let mut last_ring: Option<Vec<(u64, String)>> = None;

    let task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(WATCH_INTERVAL);
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                () = cancel.cancelled() => break,
            }
            let wire = handle.membership();

            let ring = ring_key(&wire);
            if last_ring.as_ref() != Some(&ring) {
                handle.sync_exchange_members();
                last_ring = Some(ring);
            }

            let role = node_role(&wire, node_id, was_member, evicted.load(Ordering::SeqCst));
            was_member |= matches!(role, NodeRole::Voter | NodeRole::Learner);
            role_tx.send_if_modified(|current| {
                let changed = *current != role;
                *current = role;
                changed
            });
            if role == NodeRole::Removed {
                break;
            }

            let voters = sorted_voter_ids(&wire);
            if rebalance_due(
                auto_rebalance,
                wire.leader_id == Some(node_id),
                &voters,
                &last_rebalanced,
            ) {
                match store
                    .rebalance_partitions(voters.len() as u32, Vec::new())
                    .await
                {
                    Ok(_) => last_rebalanced = voters,
                    Err(_e) => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(
                            node = node_id,
                            error = %_e,
                            "auto-rebalance failed; retrying on the next membership check"
                        );
                        #[cfg(not(feature = "tracing"))]
                        eprintln!("[saci cluster] auto-rebalance failed: {_e}");
                    }
                }
            }
        }
    });
    (task, role_rx)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(voters: &[u64], learners: &[u64], leader: Option<u64>) -> ClusterMembershipWire {
        let member = |id: &u64| (*id, format!("127.0.0.1:{}", 9000 + id));
        ClusterMembershipWire {
            voters: voters.iter().map(member).collect(),
            learners: learners.iter().map(member).collect(),
            leader_id: leader,
            term: 1,
        }
    }

    #[test]
    fn node_role_table() {
        let w = wire(&[1, 2], &[3], Some(1));
        assert_eq!(node_role(&w, 1, false, false), NodeRole::Voter);
        assert_eq!(node_role(&w, 3, false, false), NodeRole::Learner);
        assert_eq!(node_role(&w, 4, false, false), NodeRole::Pending);
        assert_eq!(node_role(&w, 4, true, false), NodeRole::Removed);
        // The leader's notice wins over a local membership that still lists
        // the node, because the entry removing it may never reach it.
        assert_eq!(node_role(&w, 1, true, true), NodeRole::Removed);
    }

    /// A leader removed with its own leave never rebalanced for the shrunk
    /// set, so the node that takes over must.
    #[test]
    fn new_leader_rebalances_after_leader_removal() {
        let seen_at_start = [1, 2, 3];
        let after_leave = [2, 3];
        assert!(!rebalance_due(true, false, &after_leave, &seen_at_start));
        assert!(rebalance_due(true, true, &after_leave, &seen_at_start));
        assert!(!rebalance_due(false, true, &after_leave, &seen_at_start));
    }

    #[test]
    fn failed_rebalance_is_due_again() {
        let last_ok = [1, 2];
        let now = [1, 2, 3];
        // The watcher advances `last_rebalanced` only on success, so after a
        // failure the same voter set is still due on the next check.
        assert!(rebalance_due(true, true, &now, &last_ok));
        assert!(rebalance_due(true, true, &now, &last_ok));
        assert!(!rebalance_due(true, true, &now, &now));
    }
}
