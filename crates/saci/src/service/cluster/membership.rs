//! What this node is in the cluster, and the watcher that keeps it current.
//!
//! [`spawn_membership_watcher`] polls the live Raft membership every 500 ms.
//! It resyncs the exchange ring whenever the voters or their addresses change,
//! publishes this node's [`NodeRole`] for the runners, asks the other voters
//! whether this node was removed (a voter once it has gone without a leader
//! for [`EvictionProbe::after`], a learner every [`EvictionProbe::after`]),
//! and, on the leader with `auto_rebalance` on, re-shards window accumulators
//! when the voter count differs from the width of the last rebalance the
//! state machine applied. A node that has run before, which may have been
//! removed while it was down, is no member until a leader's answer lists it:
//! it asks at once and again every pass until one does, or it leads. Once
//! this node is removed it keeps the pinned exchange ring current with the
//! survivors' membership until the run ends.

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

/// Whether this node leads and a quorum has acked it, or leads as the only
/// voter. A leader needs no other voter to confirm its membership: the
/// followers that ack it follow it.
pub(crate) fn leading_proven(
    m: &openraft::RaftMetrics<crate::distributed::consensus::types::SaciTypeConfig>,
) -> bool {
    if m.state != openraft::ServerState::Leader {
        return false;
    }
    if m.last_quorum_acked.is_some() {
        return true;
    }
    let mut voters = m.membership_config.membership().voter_ids();
    voters.next() == Some(m.id) && voters.next().is_none()
}

/// Whether a leader has replicated to this node since it started
/// ([`openraft::RaftMetrics::last_leader_contact`], not persisted, so `None`
/// after a restart), or it leads ([`leading_proven`]). The leader a
/// restarted node reports comes from its persisted vote and proves nothing,
/// and neither does the contact alone: an RPC the leader began before it
/// removed this node can still land after a restart, when the leader's
/// connect to the dead node completes late, so a restarted node also needs
/// the confirmation of [`membership_confirmed`] before it is published as a
/// member.
pub(crate) fn contact_proven(
    m: &openraft::RaftMetrics<crate::distributed::consensus::types::SaciTypeConfig>,
) -> bool {
    m.last_leader_contact.is_some() || leading_proven(m)
}

/// The role the watcher publishes for the role `view` its own log shows: a
/// [`NodeRole::Voter`] or [`NodeRole::Learner`] whose membership is not yet
/// `proven` ([`contact_proven`], and for a node that restarted,
/// [`membership_confirmed`]) is published as [`NodeRole::Pending`], so it
/// reads no source and claims nothing.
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

/// Whether `reply` lists `node_id` as a voter or a learner.
fn lists(reply: &ClusterMembershipWire, node_id: u64) -> bool {
    reply
        .voters
        .iter()
        .chain(reply.learners.iter())
        .any(|(id, _)| *id == node_id)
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
    reply.leader_id == Some(peer_id) && !lists(reply, node_id)
}

/// Whether the membership `reply` that voter `peer_id` answered proves that
/// `node_id` is a member: the mirror of [`eviction_confirmed`], a leader's
/// own view listing it as a voter or a learner.
pub(crate) fn member_confirmed(reply: &ClusterMembershipWire, peer_id: u64, node_id: u64) -> bool {
    reply.leader_id == Some(peer_id) && lists(reply, node_id)
}

/// How many other voters must answer before their answers can confirm that
/// `node_id` is a member, given the `wire` of voters this node's own log
/// lists: with this node counted when it is one of them, more than half of
/// them. Whatever quorum removed it then shares a voter with the answers, one
/// that follows the removing leader's term (this node, which was down, is not
/// that voter), so [`membership_confirmed`] cannot settle on the answers of a
/// deposed leader alone.
pub(crate) fn confirmation_quorum(wire: &ClusterMembershipWire, node_id: u64) -> usize {
    let this_node = usize::from(wire.voters.iter().any(|(id, _)| *id == node_id));
    (wire.voters.len() / 2 + 1).saturating_sub(this_node)
}

/// Whether the `replies`, as `(peer_id, view)`, prove that `node_id` is a
/// member: at least `needed` of them ([`confirmation_quorum`]) and, among
/// those of the greatest term, one is [`member_confirmed`].
///
/// The answers are to a question asked after this node started, so they
/// show the leader's membership as of now, which a heartbeat the leader
/// began before it removed this node does not. A removal that commits after
/// the answer reaches the node as a removal notice or an eviction probe, as
/// for any member.
pub(crate) fn membership_confirmed(
    replies: &[(u64, ClusterMembershipWire)],
    node_id: u64,
    needed: usize,
) -> bool {
    if replies.len() < needed {
        return false;
    }
    let Some(term) = replies.iter().map(|(_, r)| r.term).max() else {
        return false;
    };
    replies
        .iter()
        .any(|(peer_id, r)| r.term == term && member_confirmed(r, *peer_id, node_id))
}

/// Whether the watcher asks the other voters now about this node's
/// membership, given how long it has gone without a leader and since its
/// last probe. A voter or learner that has not `confirmed` its membership
/// since it started asks at once and at every pass until a leader lists it.
/// After that a voter probes once it has been leaderless for `cfg.after`,
/// then every `cfg.interval`; a learner, which a removal leaves running with
/// no sign of it, probes every `cfg.after` whatever it sees of a leader. A
/// pending node that `had_marker` (its `bootstrap.lock` existed at start, so
/// it was a member once) probes every `cfg.after` too: its own log may
/// already exclude it.
pub(crate) fn probe_due(
    role: NodeRole,
    leaderless_for: Option<Duration>,
    since_last_probe: Option<Duration>,
    cfg: &EvictionProbe,
    had_marker: bool,
    confirmed: bool,
) -> bool {
    match role {
        NodeRole::Voter | NodeRole::Learner if !confirmed => true,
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

/// What the other voters say about this node's membership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MembershipVerdict {
    /// A leader lists this node ([`membership_confirmed`]).
    Member,
    /// This node was removed; the survivors' membership ([`eviction_verdict`]).
    Removed(ClusterMembershipWire),
}

/// Ask every one of `peers` for its membership at once and take the verdict
/// on `node_id` from the answers.
///
/// With `confirm` set to the `needed` replies of [`confirmation_quorum`], the
/// answer is [`MembershipVerdict::Member`] as soon as the replies so far
/// satisfy [`membership_confirmed`], so a peer that never answers holds
/// nothing up. Otherwise, or while no answer confirms, it is the
/// [`eviction_verdict`] over every reply, once each peer has answered or
/// failed.
async fn ask_membership(
    peers: Vec<(u64, String)>,
    node_id: u64,
    confirm: Option<usize>,
) -> Option<MembershipVerdict> {
    use futures_util::StreamExt as _;
    let asked = peers.len();
    let mut pending: futures_util::stream::FuturesUnordered<_> = peers
        .into_iter()
        .map(|(peer_id, addr)| async move {
            request_membership(&addr)
                .await
                .ok()
                .map(|reply| (peer_id, reply))
        })
        .collect();
    let mut replies: Vec<(u64, ClusterMembershipWire)> = Vec::with_capacity(asked);
    while let Some(answer) = pending.next().await {
        let Some(answer) = answer else { continue };
        replies.push(answer);
        if confirm.is_some_and(|needed| membership_confirmed(&replies, node_id, needed)) {
            return Some(MembershipVerdict::Member);
        }
    }
    eviction_verdict(&replies, asked, node_id).map(MembershipVerdict::Removed)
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

/// The voters of `wire` other than `node_id`, each with the address this node
/// reaches it at: the one it was configured with, which the ring sync keeps
/// in the driver's shared peer table (a proxy, a NAT or a split-horizon
/// name), else the one the voter advertises. A restarted node that could not
/// reach a peer at its advertised address would never confirm its membership.
fn probe_peers(
    handle: &ArrowRaftDriverHandle,
    wire: &ClusterMembershipWire,
    node_id: u64,
) -> Vec<(u64, String)> {
    let shared = handle.shared_peers();
    let shared = shared
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    wire.voters
        .iter()
        .filter(|(id, _)| *id != node_id)
        .filter_map(|(id, advertised)| {
            shared
                .get(id)
                .filter(|addr| !addr.is_empty())
                .or_else(|| (!advertised.is_empty()).then_some(advertised))
                .map(|addr| (*id, addr.clone()))
        })
        .collect()
}

/// Spawn [`ask_membership`] over the voters of `wire` other than `node_id`;
/// with `confirm` it settles on a leader's answer once the
/// [`confirmation_quorum`] of `wire` has answered.
fn spawn_membership_probe(
    handle: &ArrowRaftDriverHandle,
    wire: &ClusterMembershipWire,
    node_id: u64,
    confirm: bool,
) -> JoinHandle<Option<MembershipVerdict>> {
    let peers = probe_peers(handle, wire, node_id);
    let needed = confirm.then(|| confirmation_quorum(wire, node_id));
    tokio::spawn(ask_membership(peers, node_id, needed))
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
/// [`contact_proven`] and, when `had_marker` says this node's
/// `bootstrap.lock` existed at start, until a leader's answer lists it
/// ([`membership_confirmed`]) or it leads (see [`published_role`]); a pending
/// node that `had_marker` also probes. The membership probe and the
/// auto-rebalance proposal run as tasks of their own, so neither holds up the
/// membership read. A probe whose [`eviction_verdict`] says this node was
/// removed pins the exchange ring to the survivors' voters and sets
/// `evicted`. Once the watcher has published [`NodeRole::Removed`] it aborts
/// both tasks and, every [`REMOVED_RING_REFRESH`] until `cancel`, asks the
/// members of the pinned ring for their membership and pins the voters of a
/// verdict that differ from it, so the outbox drains to the nodes that own
/// the rows now.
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
    let metrics = handle.metrics();
    let mut proven = contact_proven(&metrics);
    // A node that has run before may have been removed while it was down: it
    // is no member until a leader's answer lists it, unless it leads. A first
    // start has nothing to confirm.
    let mut confirmed = !had_marker || leading_proven(&metrics);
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
        proven && confirmed,
    ));
    let store = Arc::new(store);
    let mut last_ring: Option<Vec<(u64, String)>> = None;

    let task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(WATCH_INTERVAL);
        let mut leaderless_since: Option<Instant> = None;
        let mut last_probe_at: Option<Instant> = None;
        let mut probe: Option<JoinHandle<Option<MembershipVerdict>>> = None;
        let mut gate = RebalanceGate::default();
        // The width the running proposal is for, and its task.
        let mut rebalance: Option<(u32, RebalanceTask)> = None;
        let removed = loop {
            // A probe's verdict is taken the moment it lands, not at the next
            // tick, so a restarted member waits one round trip to be
            // published, and a removed node stops at once. No verdict (too
            // few peers answered, or none reachable) waits for the next tick,
            // which asks again, so a refused connect cannot spin.
            let mut landed: Option<MembershipVerdict> = None;
            tokio::select! {
                _ = interval.tick() => {}
                () = cancel.cancelled() => break false,
                joined = async { probe.as_mut().expect("guarded by the branch").await },
                    if probe.is_some() =>
                {
                    probe = None;
                    match joined {
                        Ok(Some(verdict)) => landed = Some(verdict),
                        _ => continue,
                    }
                }
            }

            match landed {
                Some(MembershipVerdict::Member) => confirmed = true,
                Some(MembershipVerdict::Removed(survivors)) => {
                    // As for a removal notice: re-partition under the
                    // survivors' ring before the flag starts the drain.
                    handle.pin_exchange_members(&survivors);
                    evicted.store(true, Ordering::SeqCst);
                }
                None => {}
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

            let metrics = handle.metrics();
            proven |= contact_proven(&metrics);
            confirmed |= leading_proven(&metrics);
            let role = node_role(&wire, node_id, was_member, is_evicted);
            was_member |= matches!(role, NodeRole::Voter | NodeRole::Learner);
            let published = published_role(role, proven && confirmed);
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
                    confirmed,
                )
            {
                last_probe_at = Some(now);
                probe = Some(spawn_membership_probe(&handle, &wire, node_id, !confirmed));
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
                v = ask_membership(others(&ring, node_id), node_id, None) => v,
                () = cancel.cancelled() => break,
            };
            let Some(MembershipVerdict::Removed(survivors)) = verdict else {
                continue;
            };
            // Voter ids, not addresses: the ring keeps the addresses this node
            // was configured with, which the survivors never advertise.
            let mut survivor_ids: Vec<u64> = survivors.voters.iter().map(|(id, _)| *id).collect();
            survivor_ids.sort_unstable();
            if survivor_ids != ring.iter().map(|(id, _)| *id).collect::<Vec<_>>() {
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
        // The rules of a node that has confirmed its membership, or never
        // needed to.
        let due = |role, leaderless, since, had_marker| {
            probe_due(role, leaderless, since, &cfg, had_marker, true)
        };
        // A voter probes once it has been leaderless for `after`, then every
        // `interval`.
        assert!(!due(NodeRole::Voter, None, None, false));
        assert!(!due(NodeRole::Voter, Some(s(9)), None, false));
        assert!(due(NodeRole::Voter, Some(s(10)), None, false));
        assert!(!due(NodeRole::Voter, Some(s(30)), Some(s(4)), false));
        assert!(due(NodeRole::Voter, Some(s(30)), Some(s(5)), false));
        assert!(!due(NodeRole::Voter, None, Some(s(60)), false));
        // A learner probes every `after`, leader or not.
        assert!(due(NodeRole::Learner, None, None, false));
        assert!(!due(NodeRole::Learner, None, Some(s(9)), false));
        assert!(due(NodeRole::Learner, None, Some(s(10)), false));
        assert!(due(NodeRole::Learner, Some(s(1)), Some(s(10)), false));
        for role in [NodeRole::Pending, NodeRole::Removed] {
            assert!(!due(role, Some(s(60)), None, false), "{role:?}");
        }
        // A pending node that held a marker at start probes every `after`;
        // without one it never probes.
        assert!(due(NodeRole::Pending, None, None, true));
        assert!(!due(NodeRole::Pending, None, Some(s(9)), true));
        assert!(due(NodeRole::Pending, Some(s(1)), Some(s(10)), true));
        assert!(!due(NodeRole::Removed, None, None, true));

        // A voter or learner whose membership no leader has confirmed since
        // it started asks at once and on every pass, leader or not.
        for role in [NodeRole::Voter, NodeRole::Learner] {
            assert!(probe_due(role, None, None, &cfg, true, false), "{role:?}");
            assert!(
                probe_due(role, None, Some(s(0)), &cfg, true, false),
                "{role:?}"
            );
        }
        for role in [NodeRole::Pending, NodeRole::Removed] {
            assert!(
                !probe_due(role, Some(s(60)), None, &cfg, false, false),
                "{role:?}: only a member of its own view has anything to confirm"
            );
        }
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
        assert!(
            !leading_proven(&contact),
            "a follower's contact is not leading"
        );

        let mut acked_follower = RaftMetrics::new_initial(1);
        acked_follower.last_quorum_acked = Some(now());
        assert!(
            !contact_proven(&acked_follower),
            "a quorum ack counts on a leader only"
        );

        let mut leader = RaftMetrics::new_initial(1);
        leader.state = ServerState::Leader;
        assert!(!contact_proven(&leader), "a leader without a quorum ack");
        assert!(!leading_proven(&leader));
        leader.last_quorum_acked = Some(now());
        assert!(contact_proven(&leader));
        assert!(leading_proven(&leader));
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

    #[test]
    fn membership_confirmed_needs_a_leader_that_lists_the_node() {
        let at = |mut w: ClusterMembershipWire, term: u64| {
            w.term = term;
            w
        };
        // Node 3 asked voters 1 and 2.
        let leader_with_3 = at(wire(&[1, 2, 3], &[], Some(1)), 5);
        assert!(member_confirmed(&leader_with_3, 1, 3));
        assert!(
            member_confirmed(&at(wire(&[1, 2], &[3], Some(1)), 5), 1, 3),
            "a learner is a member"
        );
        assert!(
            !member_confirmed(&leader_with_3, 2, 3),
            "the same view relayed by follower 2 proves nothing"
        );
        assert!(!member_confirmed(&wire(&[1, 2], &[], Some(1)), 1, 3));
        assert!(!member_confirmed(&wire(&[1, 2, 3], &[], None), 1, 3));

        assert!(!membership_confirmed(&[], 3, 1), "nobody answered");
        assert!(membership_confirmed(&[(1, leader_with_3.clone())], 3, 1));
        assert!(
            !membership_confirmed(&[(1, leader_with_3)], 3, 2),
            "fewer answers than the quorum"
        );
        // A follower that still lists node 3 behind a leader that no longer
        // does: the leader's own view decides.
        let leader_without_3 = at(wire(&[1, 2], &[], Some(1)), 5);
        let follower_with_3 = at(wire(&[1, 2, 3], &[], Some(1)), 5);
        assert!(!membership_confirmed(
            &[(1, leader_without_3), (2, follower_with_3)],
            3,
            1
        ));
        // A deposed leader at term 4 still lists node 3; the term-5 leader
        // does not.
        let deposed = at(wire(&[1, 2, 3], &[], Some(1)), 4);
        let current = at(wire(&[1, 2], &[], Some(2)), 5);
        assert!(!membership_confirmed(
            &[(1, deposed.clone()), (2, current)],
            3,
            1
        ));
        // The deposed leader answering alone settles nothing in a five-voter
        // cluster, where the quorum that removed node 3 holds a voter it
        // does not.
        assert!(!membership_confirmed(&[(1, deposed)], 3, 2));
    }

    #[test]
    fn confirmation_quorum_counts_this_node_when_it_is_a_voter() {
        // A voter among three needs one other; among five, two; alone, none
        // (it leads, which needs no confirmation).
        assert_eq!(confirmation_quorum(&wire(&[1, 2, 3], &[], None), 3), 1);
        assert_eq!(
            confirmation_quorum(&wire(&[1, 2, 3, 4, 5], &[], None), 3),
            2
        );
        assert_eq!(confirmation_quorum(&wire(&[3], &[], None), 3), 0);
        // A node its own view does not list counts as no voter.
        assert_eq!(confirmation_quorum(&wire(&[1, 2], &[], None), 3), 2);
        // A learner needs more than half of the voters to answer.
        assert_eq!(confirmation_quorum(&wire(&[1, 2, 3], &[4], None), 4), 2);
        assert_eq!(confirmation_quorum(&wire(&[1], &[4], None), 4), 1);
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

    /// A leader's answer that lists this node confirms it at once: a peer that
    /// never answers holds nothing up. An answer that omits the node, from the
    /// leader and from a majority, evicts it, with or without `confirm`.
    #[tokio::test]
    async fn ask_membership_answers_without_waiting_for_a_silent_peer() {
        let (l1, a1) = bind_peer().await;
        let (l2, a2) = bind_peer().await;
        serve_membership(l1, wire(&[1, 2, 3], &[], Some(1)));
        // Accepts and reads, never answers.
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = l2.accept().await {
                held.push(stream);
            }
        });
        let peers = vec![(1, a1), (2, a2)];

        let verdict = tokio::time::timeout(
            Duration::from_secs(2),
            ask_membership(peers.clone(), 3, Some(1)),
        )
        .await
        .expect("the leader's answer ends the query");
        assert_eq!(verdict, Some(MembershipVerdict::Member));

        let (l1, a1) = bind_peer().await;
        let (l2, a2) = bind_peer().await;
        let survivors = wire(&[1, 2], &[], Some(1));
        serve_membership(l1, survivors.clone());
        serve_membership(l2, survivors.clone());
        let peers = vec![(1, a1), (2, a2)];
        assert_eq!(
            ask_membership(peers.clone(), 3, Some(1)).await,
            Some(MembershipVerdict::Removed(survivors.clone())),
            "a leader that omits the node never confirms it"
        );
        assert_eq!(
            ask_membership(peers, 3, None).await,
            Some(MembershipVerdict::Removed(survivors))
        );
    }

    async fn bind_peer() -> (tokio::net::TcpListener, String) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        (listener, addr)
    }

    /// A probe reaches a peer at the address this node was configured with,
    /// not the one the peer advertises, and skips a voter with neither.
    #[tokio::test]
    async fn probe_peers_prefer_the_configured_address() {
        use crate::distributed::consensus::driver::{ArrowRaftDriver, ArrowRaftDriverConfig};

        let dir = tempfile::TempDir::new().unwrap();
        let listen_addr = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .unwrap();
        let (handle, task) = ArrowRaftDriver::start(
            ArrowRaftDriverConfig {
                node_id: 1,
                listen_addr,
                peers: std::collections::HashMap::from([(2, "proxy-to-2:9000".to_string())]),
                snapshot_log_interval: 1_000,
                ..ArrowRaftDriverConfig::default()
            },
            dir.path().join("log.redb"),
            dir.path().join("app.redb"),
        )
        .await
        .unwrap();

        let wire = ClusterMembershipWire {
            voters: vec![
                (1, "advertised-1:9000".to_string()),
                (2, "advertised-2:9000".to_string()),
                (3, "advertised-3:9000".to_string()),
                (4, String::new()),
            ],
            learners: Vec::new(),
            leader_id: Some(1),
            term: 1,
        };
        assert_eq!(
            probe_peers(&handle, &wire, 1),
            vec![
                (2, "proxy-to-2:9000".to_string()),
                (3, "advertised-3:9000".to_string()),
            ]
        );

        handle.shutdown().await;
        let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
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

    /// The ring a removed node drains under keeps the addresses it was
    /// configured with, and the refresh that asks the survivors for their
    /// membership compares voter ids: survivors advertising other addresses
    /// for the same voters do not make it re-pin the ring every second.
    #[tokio::test]
    async fn removed_watcher_keeps_configured_addresses_and_does_not_repin() {
        use crate::distributed::consensus::driver::{ArrowRaftDriver, ArrowRaftDriverConfig};

        let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let l3 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a2 = l2.local_addr().unwrap().to_string();
        let a3 = l3.local_addr().unwrap().to_string();
        let dir = tempfile::TempDir::new().unwrap();
        let listen_addr = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .unwrap();
        let (handle, task) = ArrowRaftDriver::start(
            ArrowRaftDriverConfig {
                node_id: 1,
                listen_addr,
                peers: std::collections::HashMap::from([(2, a2.clone()), (3, a3.clone())]),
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

        // The survivors advertise addresses this node was not told to use.
        let advertised = |id: u64| format!("127.0.0.1:{id}");
        let pinned = ClusterMembershipWire {
            voters: vec![(2, advertised(2)), (3, advertised(3))],
            learners: Vec::new(),
            leader_id: Some(2),
            term: 8,
        };
        let mut survivors = pinned.clone();
        survivors.voters.push((4, advertised(4)));
        survivors.term = 9;
        serve_membership(l2, survivors.clone());
        serve_membership(l3, survivors);

        handle.pin_exchange_members(&pinned);
        handle.evicted().store(true, Ordering::SeqCst);
        let router = handle.exchange_router();
        assert_eq!(
            router.members_snapshot(),
            vec![(2, a2.clone()), (3, a3.clone())],
            "the pinned ring takes the configured addresses"
        );

        let cancel = CancellationToken::new();
        let store = RedbSharedStore::multi_node(Arc::clone(handle.app_db()), handle.clone());
        let (watcher, _role) = spawn_membership_watcher(
            handle.clone(),
            store,
            1,
            false,
            handle.evicted(),
            EvictionProbe::default(),
            false,
            cancel.clone(),
        );
        let ids = || {
            router
                .members_snapshot()
                .into_iter()
                .map(|(id, _)| id)
                .collect::<Vec<_>>()
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while ids() != vec![2, 3, 4] {
            assert!(Instant::now() < deadline, "ring stayed {:?}", ids());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            router.members_snapshot(),
            vec![(2, a2), (3, a3), (4, advertised(4))]
        );

        // Two more refreshes find the same voters and leave the ring alone.
        let settled = *router.subscribe_activity().borrow();
        tokio::time::sleep(REMOVED_RING_REFRESH * 2 + Duration::from_millis(500)).await;
        assert_eq!(
            *router.subscribe_activity().borrow(),
            settled,
            "the ring was re-pinned although the voters are the same"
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
