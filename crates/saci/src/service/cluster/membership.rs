//! What this node is in the cluster, and the watcher that keeps it current.
//!
//! [`spawn_membership_watcher`] polls the live Raft membership every 500 ms.
//! It resyncs the exchange ring whenever the voters or their addresses change,
//! publishes this node's [`NodeRole`] for the runners, asks the other voters
//! whether this node was removed (a voter once it has gone without a leader
//! for [`EvictionProbe::after`], a learner every [`EvictionProbe::after`]),
//! and, on the leader with `auto_rebalance` on, re-shards window accumulators
//! when the voter count differs from the width of the last rebalance the
//! state machine applied. Once this node is removed it keeps the pinned
//! exchange ring current with the survivors' membership until the run ends.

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
/// Default of [`EvictionProbe::after`]. A node that was down while the
/// leader's removal notices ran out sees no leader once it restarts, because
/// no member replicates to it.
const EVICTION_PROBE_AFTER: Duration = Duration::from_secs(10);
/// Default of [`EvictionProbe::interval`].
const EVICTION_PROBE_INTERVAL: Duration = Duration::from_secs(5);
/// How often a removed node asks the survivors for their membership, so its
/// pinned exchange ring follows a join or leave during its drain.
const REMOVED_RING_REFRESH: Duration = Duration::from_secs(1);
/// First pause after a failed auto-rebalance.
const REBALANCE_RETRY_START: Duration = Duration::from_secs(1);
/// Longest pause between auto-rebalance attempts.
const REBALANCE_RETRY_CAP: Duration = Duration::from_secs(60);

/// When the watcher asks the other voters whether this node was removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EvictionProbe {
    /// How long a voter goes without a leader before its first probe, and
    /// the pause between a learner's probes.
    pub after: Duration,
    /// Pause between the probes of a leaderless voter.
    pub interval: Duration,
}

impl Default for EvictionProbe {
    fn default() -> Self {
        Self {
            after: EVICTION_PROBE_AFTER,
            interval: EVICTION_PROBE_INTERVAL,
        }
    }
}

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

/// Whether this node has proven its membership since it started: a leader
/// has replicated to it ([`openraft::RaftMetrics::last_leader_contact`], not
/// persisted, so `None` after a restart), or it leads and a quorum has acked
/// it, or it leads as the only voter. The leader a restarted node reports
/// comes from its persisted vote and proves nothing.
pub(crate) fn contact_proven(
    m: &openraft::RaftMetrics<crate::distributed::consensus::types::SaciTypeConfig>,
) -> bool {
    if m.last_leader_contact.is_some() {
        return true;
    }
    if m.state != openraft::ServerState::Leader {
        return false;
    }
    if m.last_quorum_acked.is_some() {
        return true;
    }
    let mut voters = m.membership_config.membership().voter_ids();
    voters.next() == Some(m.id) && voters.next().is_none()
}

/// The role the watcher publishes for the role `view` its own log shows: a
/// [`NodeRole::Voter`] or [`NodeRole::Learner`] whose membership is not yet
/// [`contact_proven`] is published as [`NodeRole::Pending`], so it reads no
/// source and claims nothing.
pub(crate) fn published_role(view: NodeRole, proven: bool) -> NodeRole {
    match view {
        NodeRole::Voter | NodeRole::Learner if !proven => NodeRole::Pending,
        other => other,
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

/// Whether the watcher asks the other voters now whether this node was
/// removed, given how long it has gone without a leader and since its last
/// probe. A voter probes once it has been leaderless for `cfg.after`, then
/// every `cfg.interval`; a learner, which a removal leaves running with no
/// sign of it, probes every `cfg.after` whatever it sees of a leader. A
/// pending node that `had_marker` (its `bootstrap.lock` existed at start, so
/// it was a member once) probes every `cfg.after` too: its own log may
/// already exclude it.
pub(crate) fn probe_due(
    role: NodeRole,
    leaderless_for: Option<Duration>,
    since_last_probe: Option<Duration>,
    cfg: &EvictionProbe,
    had_marker: bool,
) -> bool {
    match role {
        NodeRole::Voter => {
            leaderless_for.is_some_and(|d| d >= cfg.after)
                && since_last_probe.is_none_or(|d| d >= cfg.interval)
        }
        NodeRole::Learner => since_last_probe.is_none_or(|d| d >= cfg.after),
        NodeRole::Pending if had_marker => since_last_probe.is_none_or(|d| d >= cfg.after),
        NodeRole::Pending | NodeRole::Removed => false,
    }
}

/// Decide from the `replies` of the `asked` voters, as `(peer_id, view)`,
/// whether `node_id` was removed, and answer the membership that proves it.
///
/// More than half of the voters asked must answer, and among the replies of
/// the greatest term there must be one that is [`eviction_confirmed`]. A
/// deposed leader still names itself leader in its own lower-term view, so
/// that view alone never evicts a node the current cluster holds.
pub(crate) fn eviction_verdict(
    replies: &[(u64, ClusterMembershipWire)],
    asked: usize,
    node_id: u64,
) -> Option<ClusterMembershipWire> {
    if replies.len() * 2 <= asked {
        return None;
    }
    let term = replies.iter().map(|(_, r)| r.term).max()?;
    replies
        .iter()
        .find(|(peer_id, r)| r.term == term && eviction_confirmed(r, *peer_id, node_id))
        .map(|(_, r)| r.clone())
}

/// Every member of `members` other than `node_id` that has an address.
fn others(members: &[(u64, String)], node_id: u64) -> Vec<(u64, String)> {
    members
        .iter()
        .filter(|(id, addr)| *id != node_id && !addr.is_empty())
        .cloned()
        .collect()
}

/// Ask every one of `peers` for its membership at once and take the
/// [`eviction_verdict`] on `node_id` from the answers.
async fn ask_for_eviction(
    peers: Vec<(u64, String)>,
    node_id: u64,
) -> Option<ClusterMembershipWire> {
    let asked = peers.len();
    let replies: Vec<(u64, ClusterMembershipWire)> =
        futures_util::future::join_all(peers.into_iter().map(|(peer_id, addr)| async move {
            request_membership(&addr)
                .await
                .ok()
                .map(|reply| (peer_id, reply))
        }))
        .await
        .into_iter()
        .flatten()
        .collect();
    eviction_verdict(&replies, asked, node_id)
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

/// Spawn [`ask_for_eviction`] over the voters of `wire` other than `node_id`.
fn spawn_eviction_probe(
    wire: &ClusterMembershipWire,
    node_id: u64,
) -> JoinHandle<Option<ClusterMembershipWire>> {
    let peers = others(&wire.voters, node_id);
    tokio::spawn(ask_for_eviction(peers, node_id))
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
/// The published role stays [`NodeRole::Pending`] until the membership is
/// [`contact_proven`] (see [`published_role`]); `had_marker` says this node's
/// `bootstrap.lock` existed at start, which lets a pending node probe.
/// The eviction probe and the auto-rebalance proposal run as tasks of their
/// own, so neither holds up the membership read. A probe whose
/// [`eviction_verdict`] says this node was removed pins the exchange ring to
/// the survivors' voters and sets `evicted`. Once the watcher has published
/// [`NodeRole::Removed`] it aborts both tasks and, every
/// [`REMOVED_RING_REFRESH`] until `cancel`, asks the members of the pinned
/// ring for their membership and pins the voters of a verdict that differ
/// from it, so the outbox drains to the nodes that own the rows now.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_membership_watcher(
    handle: ArrowRaftDriverHandle,
    store: RedbSharedStore,
    node_id: u64,
    auto_rebalance: bool,
    evicted: Arc<AtomicBool>,
    probe_cfg: EvictionProbe,
    had_marker: bool,
    cancel: CancellationToken,
) -> (tokio::task::JoinHandle<()>, watch::Receiver<NodeRole>) {
    let initial = handle.membership();
    let mut proven = contact_proven(&handle.metrics());
    let mut was_member = matches!(
        node_role(&initial, node_id, false, false),
        NodeRole::Voter | NodeRole::Learner
    );
    let (role_tx, role_rx) = watch::channel(published_role(
        node_role(
            &initial,
            node_id,
            was_member,
            evicted.load(Ordering::SeqCst),
        ),
        proven,
    ));
    let store = Arc::new(store);
    let mut last_ring: Option<Vec<(u64, String)>> = None;

    let task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(WATCH_INTERVAL);
        let mut leaderless_since: Option<Instant> = None;
        let mut last_probe_at: Option<Instant> = None;
        let mut probe: Option<JoinHandle<Option<ClusterMembershipWire>>> = None;
        let mut gate = RebalanceGate::default();
        // The width the running proposal is for, and its task.
        let mut rebalance: Option<(u32, RebalanceTask)> = None;
        let removed = loop {
            tokio::select! {
                _ = interval.tick() => {}
                () = cancel.cancelled() => break false,
            }

            if probe.as_ref().is_some_and(JoinHandle::is_finished)
                && let Some(finished) = probe.take()
                && let Ok(Some(survivors)) = finished.await
            {
                // As for a removal notice: re-partition under the survivors'
                // ring before the flag starts the drain.
                handle.pin_exchange_members(&survivors);
                evicted.store(true, Ordering::SeqCst);
            }

            let wire = handle.membership();
            let is_evicted = evicted.load(Ordering::SeqCst);

            // An evicted node's own Raft view may never learn of its removal;
            // the ring pinned at its eviction stays in place.
            let ring = ring_key(&wire);
            if !is_evicted && last_ring.as_ref() != Some(&ring) {
                handle.sync_exchange_members();
                last_ring = Some(ring);
            }

            proven |= contact_proven(&handle.metrics());
            let role = node_role(&wire, node_id, was_member, is_evicted);
            was_member |= matches!(role, NodeRole::Voter | NodeRole::Learner);
            let published = published_role(role, proven);
            role_tx.send_if_modified(|current| {
                let changed = *current != published;
                *current = published;
                changed
            });
            if role == NodeRole::Removed {
                break true;
            }

            let now = Instant::now();
            if wire.leader_id.is_none() {
                leaderless_since.get_or_insert(now);
            } else {
                leaderless_since = None;
            }
            if probe.is_none()
                && probe_due(
                    role,
                    leaderless_since.map(|since| now.duration_since(since)),
                    last_probe_at.map(|at| now.duration_since(at)),
                    &probe_cfg,
                    had_marker,
                )
            {
                last_probe_at = Some(now);
                probe = Some(spawn_eviction_probe(&wire, node_id));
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
        };
        if let Some(probe) = probe {
            probe.abort();
        }
        if let Some((_, rebalance)) = rebalance {
            rebalance.abort();
        }
        if !removed {
            return;
        }

        let router = handle.exchange_router();
        let mut refresh = tokio::time::interval(REMOVED_RING_REFRESH);
        loop {
            tokio::select! {
                _ = refresh.tick() => {}
                () = cancel.cancelled() => break,
            }
            let ring = router.members_snapshot();
            let verdict = tokio::select! {
                v = ask_for_eviction(others(&ring, node_id), node_id) => v,
                () = cancel.cancelled() => break,
            };
            if let Some(survivors) = verdict
                && ring_key(&survivors) != ring
            {
                handle.pin_exchange_members(&survivors);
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

    #[test]
    fn probe_due_table() {
        let cfg = EvictionProbe {
            after: Duration::from_secs(10),
            interval: Duration::from_secs(5),
        };
        let s = Duration::from_secs;
        // A voter probes once it has been leaderless for `after`, then every
        // `interval`.
        assert!(!probe_due(NodeRole::Voter, None, None, &cfg, false));
        assert!(!probe_due(NodeRole::Voter, Some(s(9)), None, &cfg, false));
        assert!(probe_due(NodeRole::Voter, Some(s(10)), None, &cfg, false));
        assert!(!probe_due(
            NodeRole::Voter,
            Some(s(30)),
            Some(s(4)),
            &cfg,
            false
        ));
        assert!(probe_due(
            NodeRole::Voter,
            Some(s(30)),
            Some(s(5)),
            &cfg,
            false
        ));
        assert!(!probe_due(NodeRole::Voter, None, Some(s(60)), &cfg, false));
        // A learner probes every `after`, leader or not.
        assert!(probe_due(NodeRole::Learner, None, None, &cfg, false));
        assert!(!probe_due(NodeRole::Learner, None, Some(s(9)), &cfg, false));
        assert!(probe_due(NodeRole::Learner, None, Some(s(10)), &cfg, false));
        assert!(probe_due(
            NodeRole::Learner,
            Some(s(1)),
            Some(s(10)),
            &cfg,
            false
        ));
        for role in [NodeRole::Pending, NodeRole::Removed] {
            assert!(!probe_due(role, Some(s(60)), None, &cfg, false), "{role:?}");
        }
        // A pending node that held a marker at start probes every `after`;
        // without one it never probes.
        assert!(probe_due(NodeRole::Pending, None, None, &cfg, true));
        assert!(!probe_due(NodeRole::Pending, None, Some(s(9)), &cfg, true));
        assert!(probe_due(
            NodeRole::Pending,
            Some(s(1)),
            Some(s(10)),
            &cfg,
            true
        ));
        assert!(!probe_due(NodeRole::Removed, None, None, &cfg, true));
    }

    #[test]
    fn published_role_table() {
        use NodeRole::*;
        for (view, proven, published) in [
            (Voter, false, Pending),
            (Learner, false, Pending),
            (Pending, false, Pending),
            (Removed, false, Removed),
            (Voter, true, Voter),
            (Learner, true, Learner),
            (Pending, true, Pending),
            (Removed, true, Removed),
        ] {
            assert_eq!(published_role(view, proven), published, "{view:?} {proven}");
        }
    }

    #[test]
    fn contact_proven_table() {
        use openraft::{RaftMetrics, ServerState};
        let now = || {
            openraft::metrics::SerdeInstant::new(
                <openraft::TokioInstant as openraft::Instant>::now(),
            )
        };
        let m = RaftMetrics::new_initial(1);
        assert!(!contact_proven(&m), "a fresh node has proven nothing");

        let mut contact = RaftMetrics::new_initial(1);
        contact.last_leader_contact = Some(now());
        assert!(contact_proven(&contact));

        let mut acked_follower = RaftMetrics::new_initial(1);
        acked_follower.last_quorum_acked = Some(now());
        assert!(
            !contact_proven(&acked_follower),
            "a quorum ack counts on a leader only"
        );

        let mut leader = RaftMetrics::new_initial(1);
        leader.state = ServerState::Leader;
        assert!(!contact_proven(&leader), "a leader without a quorum ack");
        leader.last_quorum_acked = Some(now());
        assert!(contact_proven(&leader));
    }

    #[test]
    fn eviction_verdict_table() {
        let at = |mut w: ClusterMembershipWire, term: u64| {
            w.term = term;
            w
        };
        // Node 3 asked voters 1 and 2.
        let leader_without_3 = at(wire(&[1, 2], &[], Some(1)), 5);
        assert_eq!(
            eviction_verdict(&[(1, leader_without_3.clone())], 2, 3),
            None,
            "one reply of two is no majority"
        );
        // A deposed leader at term 4 beside a follower of a term-5 leader
        // that still holds node 3.
        let deposed = at(wire(&[1, 2], &[], Some(1)), 4);
        let current = at(wire(&[1, 2, 3], &[], Some(2)), 5);
        assert_eq!(
            eviction_verdict(&[(1, deposed.clone()), (2, current)], 2, 3),
            None
        );
        // The highest-term reply is a leader's own view omitting node 3.
        let current_leader = at(wire(&[1, 2], &[], Some(2)), 5);
        assert_eq!(
            eviction_verdict(&[(1, deposed), (2, current_leader.clone())], 2, 3),
            Some(current_leader)
        );
        assert_eq!(eviction_verdict(&[], 0, 3), None, "nobody to ask");
    }

    /// Answer every `MembershipQuery` on `listener` with `answer`.
    fn serve_membership(listener: tokio::net::TcpListener, answer: ClusterMembershipWire) {
        use crate::distributed::consensus::transport::RpcResponse;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let answer = answer.clone();
                tokio::spawn(async move {
                    loop {
                        let mut len = [0u8; 4];
                        if stream.read_exact(&mut len).await.is_err() {
                            return;
                        }
                        let mut frame = vec![0u8; u32::from_be_bytes(len) as usize];
                        if stream.read_exact(&mut frame).await.is_err() {
                            return;
                        }
                        let reply = serde_json::to_vec(&RpcResponse::ClusterMembershipResult {
                            ok: Some(answer.clone()),
                            err: None,
                        })
                        .unwrap();
                        let len = u32::try_from(reply.len()).unwrap().to_be_bytes();
                        if stream.write_all(&len).await.is_err()
                            || stream.write_all(&reply).await.is_err()
                        {
                            return;
                        }
                    }
                });
            }
        });
    }

    /// An evicted node's watcher keeps running: its own lagging view never
    /// replaces the pinned ring, and the survivors' newer membership does.
    #[tokio::test]
    async fn evicted_watcher_keeps_and_refreshes_the_pinned_ring() {
        use crate::distributed::consensus::driver::{ArrowRaftDriver, ArrowRaftDriverConfig};

        let dir = tempfile::TempDir::new().unwrap();
        let listen_addr = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .unwrap();
        let (handle, task) = ArrowRaftDriver::start(
            ArrowRaftDriverConfig {
                node_id: 1,
                listen_addr,
                heartbeat_interval_ms: 30,
                election_timeout_min_ms: 100,
                election_timeout_max_ms: 200,
                snapshot_log_interval: 1_000,
                ..ArrowRaftDriverConfig::default()
            },
            dir.path().join("log.redb"),
            dir.path().join("app.redb"),
        )
        .await
        .unwrap();

        let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let l3 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a2 = l2.local_addr().unwrap().to_string();
        let a3 = l3.local_addr().unwrap().to_string();
        let pinned = ClusterMembershipWire {
            voters: vec![(2, a2.clone()), (3, a3.clone())],
            learners: Vec::new(),
            leader_id: Some(2),
            term: 8,
        };
        let mut survivors = pinned.clone();
        survivors.voters.push((4, "127.0.0.1:4".to_string()));
        survivors.term = 9;
        serve_membership(l2, survivors.clone());
        serve_membership(l3, survivors);

        // The state a removal notice leaves behind.
        handle.pin_exchange_members(&pinned);
        handle.evicted().store(true, Ordering::SeqCst);

        let cancel = CancellationToken::new();
        let store = RedbSharedStore::multi_node(Arc::clone(handle.app_db()), handle.clone());
        let (watcher, role) = spawn_membership_watcher(
            handle.clone(),
            store,
            1,
            false,
            handle.evicted(),
            EvictionProbe::default(),
            false,
            cancel.clone(),
        );
        assert_eq!(*role.borrow(), NodeRole::Removed);

        let router = handle.exchange_router();
        let ring = || {
            router
                .members_snapshot()
                .into_iter()
                .map(|(id, _)| id)
                .collect::<Vec<_>>()
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while ring() != vec![2, 3, 4] {
            assert!(Instant::now() < deadline, "ring stayed {:?}", ring());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        handle.sync_exchange_members();
        assert_eq!(ring(), vec![2, 3, 4], "the own view never replaces the pin");
        assert!(
            !watcher.is_finished(),
            "a removed node's watcher runs to cancel"
        );

        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(3), watcher)
            .await
            .expect("the watcher stops on cancel")
            .unwrap();
        handle.shutdown().await;
        let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
    }
}
