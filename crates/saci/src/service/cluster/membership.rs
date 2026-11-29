//! What this node is in the cluster, and the watcher that keeps it current.
//!
//! [`spawn_membership_watcher`] polls the live Raft membership every 500 ms.
//! It resyncs the exchange ring whenever the voters or their addresses change,
//! publishes this node's [`NodeRole`] for the runners, asks the other voters
//! whether this node was removed once it has gone without a leader for
//! [`EVICTION_PROBE_AFTER`], and, on the leader with `auto_rebalance` on,
//! re-shards window accumulators when the voter count differs from the width
//! of the last rebalance the state machine applied.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::SaciError;
use crate::SaciResult;
use crate::distributed::consensus::driver::ArrowRaftDriverHandle;
use crate::distributed::consensus::store::RedbSharedStore;
use crate::distributed::consensus::transport::{ClusterMembershipWire, request_membership};

/// How often the watcher reads the membership.
const WATCH_INTERVAL: Duration = Duration::from_millis(500);
/// How long a voter goes without a leader before it asks the other voters
/// whether it was removed. A node that was down while the leader's removal
/// notices ran out sees no leader once it restarts, because no member
/// replicates to it.
pub(crate) const EVICTION_PROBE_AFTER: Duration = Duration::from_secs(10);
/// Pause between eviction probes that found no removal.
pub(crate) const EVICTION_PROBE_INTERVAL: Duration = Duration::from_secs(5);
/// First pause after a failed auto-rebalance.
const REBALANCE_RETRY_START: Duration = Duration::from_secs(1);
/// Longest pause between auto-rebalance attempts.
const REBALANCE_RETRY_CAP: Duration = Duration::from_secs(60);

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
/// and the replicated width of the last applied rebalance differs from the
/// `voter_count`. The width lives in the state machine, so a leader elected
/// after a membership change sees whether its predecessor rebalanced.
pub(crate) fn rebalance_due(
    auto_rebalance: bool,
    is_leader: bool,
    voter_count: u32,
    rebalanced_width: Option<u32>,
) -> bool {
    auto_rebalance && is_leader && voter_count > 0 && rebalanced_width != Some(voter_count)
}

/// Whether the membership `reply` that voter `peer_id` answered proves that
/// `node_id` was removed. Only a leader's own view counts: `peer_id` names
/// itself as the leader and lists `node_id` neither as a voter nor as a
/// learner.
pub(crate) fn eviction_confirmed(
    reply: &ClusterMembershipWire,
    peer_id: u64,
    node_id: u64,
) -> bool {
    reply.leader_id == Some(peer_id)
        && !reply
            .voters
            .iter()
            .chain(reply.learners.iter())
            .any(|(id, _)| *id == node_id)
}

/// When the leader may propose the next auto-rebalance for one voter count.
///
/// A refused rebalance (the state machine answered that a shard would reach
/// the checkpoint cap) is not proposed again for the same count; a failed one
/// backs off from [`REBALANCE_RETRY_START`] doubling to
/// [`REBALANCE_RETRY_CAP`]. A different voter count starts afresh.
#[derive(Debug, Default)]
pub(crate) struct RebalanceGate {
    width: Option<u32>,
    refused_width: Option<u32>,
    failures: u32,
    next_at: Option<Instant>,
}

impl RebalanceGate {
    /// Whether a rebalance for `width` may be proposed at `now`.
    pub(crate) fn due(&mut self, width: u32, now: Instant) -> bool {
        if self.width != Some(width) {
            *self = Self {
                width: Some(width),
                ..Self::default()
            };
        }
        self.refused_width != Some(width) && self.next_at.is_none_or(|at| now >= at)
    }

    /// The state machine refused the rebalance for `width`.
    pub(crate) fn record_refused(&mut self, width: u32) {
        self.refused_width = Some(width);
    }

    /// The rebalance failed at `now`; returns how many times in a row.
    pub(crate) fn record_failure(&mut self, now: Instant) -> u32 {
        self.failures = self.failures.saturating_add(1);
        let doublings = self.failures.saturating_sub(1).min(16);
        let pause = REBALANCE_RETRY_START
            .saturating_mul(1 << doublings)
            .min(REBALANCE_RETRY_CAP);
        self.next_at = Some(now + pause);
        self.failures
    }

    /// The rebalance was applied.
    pub(crate) fn record_ok(&mut self) {
        self.refused_width = None;
        self.failures = 0;
        self.next_at = None;
    }
}

fn voter_count(wire: &ClusterMembershipWire) -> u32 {
    let mut ids: Vec<u64> = wire.voters.iter().map(|(id, _)| *id).collect();
    ids.sort_unstable();
    ids.dedup();
    ids.len() as u32
}

/// The part of a membership snapshot the exchange ring depends on.
fn ring_key(wire: &ClusterMembershipWire) -> Vec<(u64, String)> {
    let mut key = wire.voters.clone();
    key.sort_unstable();
    key
}

/// Ask every other voter of `wire` for its membership, and on the first
/// leader that no longer lists `node_id`, install its membership as the ring
/// and answer `true`.
pub(crate) fn spawn_eviction_probe(
    handle: ArrowRaftDriverHandle,
    wire: &ClusterMembershipWire,
    node_id: u64,
) -> JoinHandle<bool> {
    let peers: Vec<(u64, String)> = wire
        .voters
        .iter()
        .filter(|(id, addr)| *id != node_id && !addr.is_empty())
        .cloned()
        .collect();
    tokio::spawn(async move {
        for (peer_id, addr) in peers {
            if let Ok(reply) = request_membership(&addr).await
                && eviction_confirmed(&reply, peer_id, node_id)
            {
                // As for a removal notice: re-partition under the survivors'
                // ring before the flag starts the drain.
                handle.apply_membership_wire(&reply);
                return true;
            }
        }
        false
    })
}

/// An auto-rebalance proposal in flight: `rebalance_partitions` returning
/// `(released_claims, rebalanced_accumulators)`.
type RebalanceTask = JoinHandle<SaciResult<(u32, u32)>>;

/// Record the outcome of the auto-rebalance proposed for `width` in `gate`.
fn record_rebalance(
    gate: &mut RebalanceGate,
    node_id: u64,
    width: u32,
    result: SaciResult<(u32, u32)>,
) {
    match result {
        Ok(_) => gate.record_ok(),
        Err(SaciError::Configuration(_e)) => {
            gate.record_refused(width);
            #[cfg(feature = "tracing")]
            tracing::error!(
                target: crate::distributed::CLUSTER_LOG_TARGET,
                node = node_id,
                width,
                error = %_e,
                "auto-rebalance refused; not retrying until the voter count changes"
            );
            #[cfg(not(feature = "tracing"))]
            eprintln!(
                "[saci cluster] node {node_id}: auto-rebalance to width {width} refused; \
                 not retrying until the voter count changes: {_e}"
            );
        }
        Err(_e) => {
            if gate.record_failure(Instant::now()) == 1 {
                #[cfg(feature = "tracing")]
                tracing::warn!(
                    target: crate::distributed::CLUSTER_LOG_TARGET,
                    node = node_id,
                    width,
                    error = %_e,
                    "auto-rebalance failed; retrying with backoff"
                );
                #[cfg(not(feature = "tracing"))]
                eprintln!(
                    "[saci cluster] node {node_id}: auto-rebalance to width {width} failed; \
                     retrying with backoff: {_e}"
                );
            }
        }
    }
}

/// Spawn the membership watcher and return it with the receiver of this
/// node's [`NodeRole`].
///
/// The watcher stops on `cancel` or once it has published
/// [`NodeRole::Removed`]. The eviction probe and the auto-rebalance proposal
/// run as tasks of their own, so neither holds up the membership read; both
/// are aborted when the watcher stops.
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
    let store = Arc::new(store);
    let mut last_ring: Option<Vec<(u64, String)>> = None;

    let task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(WATCH_INTERVAL);
        let mut leaderless_since: Option<Instant> = None;
        let mut next_probe_at: Option<Instant> = None;
        let mut probe: Option<JoinHandle<bool>> = None;
        let mut gate = RebalanceGate::default();
        // The width the running proposal is for, and its task.
        let mut rebalance: Option<(u32, RebalanceTask)> = None;
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                () = cancel.cancelled() => break,
            }

            if probe.as_ref().is_some_and(JoinHandle::is_finished)
                && let Some(finished) = probe.take()
            {
                if finished.await.unwrap_or(false) {
                    evicted.store(true, Ordering::SeqCst);
                } else {
                    next_probe_at = Some(Instant::now() + EVICTION_PROBE_INTERVAL);
                }
            }

            let wire = handle.membership();
            let is_evicted = evicted.load(Ordering::SeqCst);

            // An evicted node's own Raft view may never learn of its removal;
            // the ring the removal notice installed stays in place.
            let ring = ring_key(&wire);
            if !is_evicted && last_ring.as_ref() != Some(&ring) {
                handle.sync_exchange_members();
                last_ring = Some(ring);
            }

            let role = node_role(&wire, node_id, was_member, is_evicted);
            was_member |= matches!(role, NodeRole::Voter | NodeRole::Learner);
            role_tx.send_if_modified(|current| {
                let changed = *current != role;
                *current = role;
                changed
            });
            if role == NodeRole::Removed {
                break;
            }

            let now = Instant::now();
            if role == NodeRole::Voter && wire.leader_id.is_none() {
                let since = *leaderless_since.get_or_insert(now);
                if probe.is_none()
                    && now.duration_since(since) >= EVICTION_PROBE_AFTER
                    && next_probe_at.is_none_or(|at| now >= at)
                {
                    probe = Some(spawn_eviction_probe(handle.clone(), &wire, node_id));
                }
            } else {
                leaderless_since = None;
                next_probe_at = None;
            }

            if rebalance.as_ref().is_some_and(|(_, h)| h.is_finished())
                && let Some((width, finished)) = rebalance.take()
            {
                let result = finished
                    .await
                    .unwrap_or_else(|e| Err(SaciError::generic(format!("rebalance task: {e}"))));
                record_rebalance(&mut gate, node_id, width, result);
            }
            let is_leader = wire.leader_id == Some(node_id);
            if rebalance.is_none() && auto_rebalance && is_leader {
                let width = voter_count(&wire);
                let due = match store.rebalanced_width().await {
                    Ok(rebalanced) => rebalance_due(auto_rebalance, is_leader, width, rebalanced),
                    Err(_) => false,
                };
                if due && gate.due(width, now) {
                    let store = Arc::clone(&store);
                    rebalance = Some((
                        width,
                        tokio::spawn(
                            async move { store.rebalance_partitions(width, Vec::new()).await },
                        ),
                    ));
                }
            }
        }
        if let Some(probe) = probe {
            probe.abort();
        }
        if let Some((_, rebalance)) = rebalance {
            rebalance.abort();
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

    #[test]
    fn rebalance_due_table() {
        assert!(rebalance_due(true, true, 3, None), "never rebalanced");
        assert!(rebalance_due(true, true, 3, Some(2)));
        assert!(!rebalance_due(true, true, 3, Some(3)));
        assert!(!rebalance_due(true, true, 0, None), "no voters");
    }

    /// A leader removed with its own leave never rebalanced for the shrunk
    /// set; the replicated width tells the node that takes over.
    #[test]
    fn new_leader_rebalances_after_leader_removal() {
        let before_leave = Some(3);
        let after_leave = 2;
        assert!(!rebalance_due(true, false, after_leave, before_leave));
        assert!(rebalance_due(true, true, after_leave, before_leave));
        assert!(!rebalance_due(false, true, after_leave, before_leave));
        // The old leader rebalanced before it left: nothing is due.
        assert!(!rebalance_due(true, true, after_leave, Some(after_leave)));
    }

    #[test]
    fn refused_rebalance_is_not_retried_for_the_same_width() {
        let now = Instant::now();
        let mut gate = RebalanceGate::default();
        assert!(gate.due(3, now));
        gate.record_refused(3);
        assert!(!gate.due(3, now));
        assert!(!gate.due(3, now + Duration::from_secs(3600)));
        // Another voter count clears the refusal, for the old count too.
        assert!(gate.due(4, now));
        assert!(gate.due(3, now));
    }

    #[test]
    fn failed_rebalance_backs_off() {
        let now = Instant::now();
        let mut gate = RebalanceGate::default();
        assert!(gate.due(3, now));

        assert_eq!(gate.record_failure(now), 1);
        assert!(!gate.due(3, now + Duration::from_millis(999)));
        assert!(gate.due(3, now + Duration::from_secs(1)));

        assert_eq!(gate.record_failure(now), 2);
        assert!(!gate.due(3, now + Duration::from_millis(1999)));
        assert!(gate.due(3, now + Duration::from_secs(2)));

        for _ in 0..20 {
            gate.record_failure(now);
        }
        assert!(!gate.due(3, now + Duration::from_secs(59)));
        assert!(gate.due(3, now + REBALANCE_RETRY_CAP));

        gate.record_ok();
        assert!(gate.due(3, now));
    }

    #[test]
    fn eviction_confirmed_needs_the_leaders_own_view() {
        // Leader 1 lists only 1 and 2: node 3 was removed.
        let leader_view = wire(&[1, 2], &[], Some(1));
        assert!(eviction_confirmed(&leader_view, 1, 3));
        // The same view relayed by follower 2 proves nothing.
        assert!(!eviction_confirmed(&leader_view, 2, 3));
        // A leader still listing node 3, as a voter or a learner.
        assert!(!eviction_confirmed(&wire(&[1, 2, 3], &[], Some(1)), 1, 3));
        assert!(!eviction_confirmed(&wire(&[1, 2], &[3], Some(1)), 1, 3));
        // A peer that knows no leader.
        assert!(!eviction_confirmed(&wire(&[1, 2], &[], None), 1, 3));
    }
}
