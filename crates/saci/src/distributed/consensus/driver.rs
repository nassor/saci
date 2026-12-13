//! Arrow-IPC Raft node driver.
//!
//! [`ArrowRaftDriver`] manages an openraft node parameterised with
//! [`SaciTypeConfig`](crate::distributed::consensus::types::SaciTypeConfig). It:
//!
//! 1. Initialises the Raft node (single-node cluster or provided peers).
//! 2. Receives [`ConsensusCommand`](crate::distributed::consensus::ConsensusCommand) proposals.
//! 3. Calls `Raft::client_write` directly with the command, with no intermediate
//!    string encoding, because `D = ConsensusCommand` for `SaciTypeConfig`.
//! 4. Returns the [`ConsensusResponse`](crate::distributed::consensus::ConsensusResponse) via a oneshot reply channel.

#[cfg(feature = "distributed-raft")]
pub(crate) mod raft_impl {
    use std::collections::{BTreeMap, BTreeSet, HashMap};
    use std::net::SocketAddr;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, RwLock};
    use std::time::Duration;

    use openraft::BasicNode;
    use openraft::ChangeMembers;
    use openraft::Config as RaftConfig;
    use openraft::Raft;
    use openraft::SnapshotPolicy;
    use openraft::error::InitializeError;
    use openraft::storage::{RaftLogStorage, RaftStateMachine};
    use tokio::sync::{mpsc, oneshot};

    use crate::SaciError;
    use crate::SaciResult;
    use crate::distributed::consensus::storage::raft_impl::{
        ArrowRedbLogStore, ArrowRedbStateMachine, validate_store_consistency,
    };
    use crate::distributed::consensus::transport::{
        ClusterMembershipWire, MembershipErrorWire, TcpNetworkFactory, forget_peer_pools,
        request_cluster_join, request_cluster_leave, send_membership_notice,
    };
    use crate::distributed::consensus::types::{
        ConsensusCommand as SmConsensusCommand, ConsensusResponse, SaciTypeConfig,
    };
    use crate::distributed::exchange::ExchangeRouter;
    use crate::distributed::peer_addr::same_addr;
    use crate::partition::KeyPartition;

    pub type ArrowSaciRaft = Raft<SaciTypeConfig, ArrowRedbStateMachine>;

    /// Configuration for [`ArrowRaftDriver`].
    #[derive(Debug, Clone)]
    pub struct ArrowRaftDriverConfig {
        pub node_id: u64,
        pub listen_addr: SocketAddr,
        /// Peer addresses as `"host:port"` strings. These may be IP literals or
        /// hostnames resolved lazily at connection time, such as Docker service names.
        /// An empty map triggers single-node auto-initialisation.
        pub peers: HashMap<u64, String>,
        pub heartbeat_interval_ms: u64,
        pub election_timeout_min_ms: u64,
        pub election_timeout_max_ms: u64,
        /// Take a snapshot once this many log entries have been committed
        /// since the last one, which is what purges the log behind it.
        /// Carried into [`SnapshotPolicy::LogsSinceLast`]; must be at least 1.
        pub snapshot_log_interval: u64,
        /// Longest a join or leave caller waits for its membership change to
        /// commit. A change still running at the deadline answers
        /// [`MembershipError::Timeout`] and completes in the background.
        /// Defaults to 25 s, below the 35 s HTTP and forwarded-request read
        /// timeouts, so a slow change answers instead of dropping the
        /// connection.
        pub membership_change_timeout: Duration,
        /// How long the leader keeps telling a removed node of its removal
        /// before it gives up. A node it never reached learns of its removal
        /// from the eviction probe of the membership watcher. Defaults to
        /// 120 s.
        pub removal_notice_window: Duration,
        /// Longest a voter join waits for the new learner to catch up before
        /// it gives up; the node stays a learner. Defaults to 10 minutes.
        pub learner_catch_up_timeout: Duration,
    }

    impl Default for ArrowRaftDriverConfig {
        fn default() -> Self {
            Self {
                node_id: 1,
                listen_addr: "127.0.0.1:7101".parse().unwrap(),
                peers: HashMap::new(),
                heartbeat_interval_ms: 50,
                election_timeout_min_ms: 150,
                election_timeout_max_ms: 300,
                snapshot_log_interval: 10_000,
                membership_change_timeout: MEMBERSHIP_CHANGE_TIMEOUT,
                removal_notice_window: NOTICE_RETRY_WINDOW,
                learner_catch_up_timeout: LEARNER_CATCH_UP_TIMEOUT,
            }
        }
    }

    impl ArrowRaftDriverConfig {
        /// Build the openraft configuration this node runs with.
        ///
        /// `snapshot_log_interval` becomes the snapshot policy, so compaction
        /// follows the configured cadence. It also derives
        /// `replication_lag_threshold` as twice itself, rather than leaving
        /// openraft's default of 5000 beside an interval that may exceed it.
        /// `SnapshotPolicy::LogsSinceLast` builds a snapshot once the commit
        /// index has advanced one interval past the last one, so the newest
        /// snapshot a leader can transmit is up to a full interval behind its
        /// own log tail, and installing it leaves the receiver that far
        /// behind. A threshold below the interval would therefore call a
        /// follower lagging in a state that transmitting a snapshot cannot
        /// improve. Openraft derives the same doubling in its own fuzz
        /// harness, whose field comment reads "must exceed
        /// snapshot_logs_threshold"; the second interval is headroom for the
        /// entries committed while a snapshot is in flight. The multiply is
        /// `saturating_mul`, because the interval is an operator-supplied
        /// `u64`: it pins at `u64::MAX` instead of wrapping to a threshold
        /// below the interval. Openraft's `Config::validate` checks no
        /// relation between the two fields, so an incoherent pair would start
        /// silently. A voter join waits, for at most
        /// [`Self::learner_catch_up_timeout`], for the new learner to come
        /// within this threshold before the driver promotes it, so the
        /// derivation also bounds how far behind a node may be when it becomes
        /// a voter.
        ///
        /// `max_in_snapshot_log_to_keep` and `purge_batch_size` stay at
        /// openraft's defaults: they bound how much of an already-snapshotted
        /// log is retained and how eagerly it is trimmed, which is a separate
        /// decision from how often a snapshot is taken.
        pub(crate) fn raft_config(&self) -> RaftConfig {
            RaftConfig {
                cluster_name: "arrow-saci-cluster".into(),
                heartbeat_interval: self.heartbeat_interval_ms,
                election_timeout_min: self.election_timeout_min_ms,
                election_timeout_max: self.election_timeout_max_ms,
                snapshot_policy: SnapshotPolicy::LogsSinceLast(self.snapshot_log_interval),
                replication_lag_threshold: self.snapshot_log_interval.saturating_mul(2),
                ..Default::default()
            }
        }
    }

    /// Handle for submitting proposals and requesting shutdown.
    #[derive(Clone)]
    pub struct ArrowRaftDriverHandle {
        node_id: u64,
        proposal_tx: mpsc::Sender<(
            SmConsensusCommand,
            oneshot::Sender<SaciResult<ConsensusResponse>>,
        )>,
        shutdown_tx: Arc<tokio::sync::Mutex<Option<oneshot::Sender<()>>>>,
        /// The underlying Raft instance; exposes `metrics()` and `initialize()`.
        raft: ArrowSaciRaft,
        /// The redb database shared with the Raft state machine.
        ///
        /// Used by `RedbSharedStore::multi_node` to open read-only queries
        /// against the same file that the state machine writes to.
        app_db: Arc<std::sync::Mutex<redb::Database>>,
        /// Dynamic `node_id -> addr` peer lookup table shared with `TcpNetworkFactory`,
        /// `RaftTcpServer`, and leader proposal/membership forwarders.
        shared_peers: Arc<RwLock<HashMap<u64, String>>>,
        /// [`ArrowRaftDriverConfig::peers`]: how this node reaches each listed
        /// peer. A membership change never replaces these addresses.
        configured_peers: Arc<HashMap<u64, String>>,
        /// Direct peer-to-peer Arrow batch shuffle router for this node.
        exchange_router: Arc<ExchangeRouter>,
        /// Set when the leader tells this node it was removed from membership.
        evicted: Arc<AtomicBool>,
        /// [`ArrowRaftDriverConfig::membership_change_timeout`].
        membership_change_timeout: Duration,
        /// [`ArrowRaftDriverConfig::removal_notice_window`].
        removal_notice_window: Duration,
        /// [`ArrowRaftDriverConfig::learner_catch_up_timeout`].
        learner_catch_up_timeout: Duration,
        /// Serialises membership changes on this node; see [`MembershipCtx`].
        membership_lock: Arc<tokio::sync::Mutex<()>>,
        /// Ids whose voter promotion is running; see [`MembershipCtx`].
        promoting: Arc<std::sync::Mutex<BTreeSet<u64>>>,
    }

    impl ArrowRaftDriverHandle {
        /// This node's Raft ID.
        #[must_use]
        pub const fn node_id(&self) -> u64 {
            self.node_id
        }

        /// Return the node's peer-to-peer [`ExchangeRouter`].
        #[must_use]
        pub fn exchange_router(&self) -> Arc<ExchangeRouter> {
            Arc::clone(&self.exchange_router)
        }

        /// Return the shared dynamic `node_id -> addr` lookup table.
        pub fn shared_peers(&self) -> Arc<RwLock<HashMap<u64, String>>> {
            Arc::clone(&self.shared_peers)
        }

        /// Flag set when the leader's `MembershipNotice` reports this node
        /// removed. A removed node may never apply the log entry that removes
        /// it, so this is the signal its runner stops on.
        #[must_use]
        pub fn evicted(&self) -> Arc<AtomicBool> {
            Arc::clone(&self.evicted)
        }

        pub async fn propose(&self, cmd: SmConsensusCommand) -> SaciResult<ConsensusResponse> {
            let (reply_tx, reply_rx) = oneshot::channel();
            self.proposal_tx
                .send((cmd, reply_tx))
                .await
                .map_err(|_| SaciError::generic("ArrowRaftDriver: proposal channel closed"))?;
            reply_rx
                .await
                .map_err(|_| SaciError::generic("ArrowRaftDriver: reply channel closed"))?
        }

        pub async fn shutdown(&self) {
            let mut guard = self.shutdown_tx.lock().await;
            if let Some(tx) = guard.take() {
                let _ = tx.send(());
            }
        }

        /// The underlying Raft instance, for transport tests that dispatch
        /// envelopes without a socket.
        #[cfg(test)]
        pub(crate) fn raft(&self) -> &ArrowSaciRaft {
            &self.raft
        }

        /// Return the redb database shared with the Raft state machine.
        pub fn app_db(&self) -> &Arc<std::sync::Mutex<redb::Database>> {
            &self.app_db
        }

        /// Return the latest Raft metrics snapshot.
        pub fn metrics(&self) -> openraft::RaftMetrics<SaciTypeConfig> {
            use openraft::async_runtime::WatchReceiver;
            self.raft.metrics().borrow_watched().clone()
        }

        /// Bind `listen_addr` and serve inbound Raft RPCs from cluster peers.
        ///
        /// Call this once per node after `ArrowRaftDriver::start` in multi-node
        /// mode. Without it, other nodes cannot deliver heartbeats, votes, or
        /// log entries here, and the cluster fails to elect a leader.
        ///
        /// The bind happens before the accept task is spawned, so a taken
        /// address is reported here instead of leaving the node running as a
        /// member no peer can reach. The returned `JoinHandle` runs the accept
        /// loop until it is aborted or the process exits.
        ///
        /// # Errors
        ///
        /// Returns [`SaciError::Store`] when `listen_addr` cannot be bound.
        pub async fn spawn_tcp_server(
            &self,
            listen_addr: std::net::SocketAddr,
        ) -> SaciResult<tokio::task::JoinHandle<std::io::Result<()>>> {
            use crate::distributed::consensus::transport::RaftTcpServer;
            RaftTcpServer::new(self.raft.clone(), listen_addr)
                .with_exchange_router(Arc::clone(&self.exchange_router))
                .with_shared_peers(Arc::clone(&self.shared_peers))
                .with_evicted(Arc::clone(&self.evicted))
                .with_membership(self.membership_ctx())
                .bind_and_spawn()
                .await
                .map_err(|e| SaciError::store(format!("bind raft listener on {listen_addr}: {e}")))
        }

        /// Spawn the Raft TCP peer listener using an already-bound [`tokio::net::TcpListener`].
        ///
        /// Keeps pre-reserved ephemeral listeners open across port setup so
        /// another process cannot claim a released port before bind.
        ///
        /// # Errors
        ///
        /// Returns [`SaciError::Store`] when `listener.local_addr()` fails.
        pub fn spawn_tcp_server_with_listener(
            &self,
            listener: tokio::net::TcpListener,
        ) -> SaciResult<tokio::task::JoinHandle<std::io::Result<()>>> {
            let listen_addr = listener
                .local_addr()
                .map_err(|e| SaciError::store(format!("read raft listener addr: {e}")))?;
            use crate::distributed::consensus::transport::RaftTcpServer;
            Ok(RaftTcpServer::new(self.raft.clone(), listen_addr)
                .with_exchange_router(Arc::clone(&self.exchange_router))
                .with_shared_peers(Arc::clone(&self.shared_peers))
                .with_evicted(Arc::clone(&self.evicted))
                .with_membership(self.membership_ctx())
                .spawn_with_listener(listener))
        }

        /// Snapshot the live Raft membership configuration.
        #[must_use]
        pub fn membership(&self) -> ClusterMembershipWire {
            snapshot_membership(&self.raft)
        }

        /// Synchronize [`ExchangeRouter`] members and `shared_peers` from the
        /// live Raft membership configuration. Does nothing once `evicted` is
        /// set: the ring of an evicted node is the survivors' pinned ring.
        pub fn sync_exchange_members(&self) {
            if self.evicted.load(Ordering::SeqCst) {
                return;
            }
            let wire = self.membership();
            sync_membership_caches(
                &wire,
                Some(&self.shared_peers),
                &self.configured_peers,
                Some(&self.exchange_router),
                false,
            );
        }

        /// Synchronize [`ExchangeRouter`] members and `shared_peers` from an
        /// explicit [`ClusterMembershipWire`] snapshot returned by a remote join/leave RPC.
        pub fn apply_membership_wire(&self, wire: &ClusterMembershipWire) {
            sync_membership_caches(
                wire,
                Some(&self.shared_peers),
                &self.configured_peers,
                Some(&self.exchange_router),
                false,
            );
        }

        /// Install `wire` as the membership of an evicted node: the exchange
        /// ring is pinned to its voters, so this node's own lagging Raft view
        /// can no longer change it. Called again with a newer survivors' view
        /// to replace the pinned ring.
        #[cfg(feature = "service")]
        pub(crate) fn pin_exchange_members(&self, wire: &ClusterMembershipWire) {
            sync_membership_caches(
                wire,
                Some(&self.shared_peers),
                &self.configured_peers,
                Some(&self.exchange_router),
                true,
            );
        }

        /// This node's [`KeyPartition`] among the sorted voter ids of the live
        /// Raft membership, or `None` when it is not a voter: a learner, a
        /// node removed from membership, or a node told it was evicted, whose
        /// own membership view may still list it, owns no partition.
        #[must_use]
        pub fn key_partition(&self) -> Option<KeyPartition> {
            if self.evicted.load(Ordering::SeqCst) {
                return None;
            }
            voter_partition(&self.membership().voters, self.node_id)
        }

        /// Everything a membership change needs, owned, so the change can
        /// run to completion in a task of its own.
        pub(crate) fn membership_ctx(&self) -> MembershipCtx {
            MembershipCtx {
                raft: self.raft.clone(),
                shared_peers: Some(Arc::clone(&self.shared_peers)),
                configured_peers: Arc::clone(&self.configured_peers),
                exchange_router: Some(Arc::clone(&self.exchange_router)),
                app_db: Arc::clone(&self.app_db),
                change_timeout: self.membership_change_timeout,
                removal_notice_window: self.removal_notice_window,
                learner_catch_up_timeout: self.learner_catch_up_timeout,
                membership_lock: Arc::clone(&self.membership_lock),
                promoting: Arc::clone(&self.promoting),
            }
        }

        /// Add (or upgrade) a peer in Raft cluster membership, forwarding the
        /// request to the leader if this node is a follower.
        ///
        /// While the cluster has no leader, or the leader cannot be reached,
        /// the request is tried again until
        /// [`ArrowRaftDriverConfig::membership_change_timeout`] has passed.
        ///
        /// # Errors
        ///
        /// Returns the [`MembershipError`] the leader reported, or the one for
        /// a leader that could not be reached.
        pub async fn join_member(
            &self,
            node_id: u64,
            addr: impl Into<String>,
            voter: bool,
        ) -> Result<ClusterMembershipWire, MembershipError> {
            join_through_leader(&self.membership_ctx(), node_id, addr.into(), voter, false).await
        }

        /// Remove a peer from Raft cluster membership, forwarding the request
        /// to the leader if this node is a follower, with the same retries as
        /// [`Self::join_member`].
        ///
        /// # Errors
        ///
        /// Returns the [`MembershipError`] the leader reported, or the one for
        /// a leader that could not be reached.
        pub async fn remove_member(
            &self,
            node_id: u64,
        ) -> Result<ClusterMembershipWire, MembershipError> {
            leave_through_leader(&self.membership_ctx(), node_id, false).await
        }

        /// Bootstrap the Raft cluster with the given initial membership.
        ///
        /// This is a no-op if the cluster is already initialised
        /// (`NotAllowed` error is swallowed). A member listed in
        /// [`ArrowRaftDriverConfig::peers`] keeps its configured address.
        pub async fn initialize(
            &self,
            members: std::collections::BTreeMap<u64, BasicNode>,
        ) -> SaciResult<()> {
            let mut btree_members = BTreeMap::new();
            {
                let mut guard = self
                    .shared_peers
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for (id, node) in &members {
                    let addr = self.configured_peers.get(id).unwrap_or(&node.addr).clone();
                    guard.insert(*id, addr.clone());
                    btree_members.insert(*id, addr);
                }
            }
            if !btree_members.is_empty() {
                self.exchange_router.set_members(btree_members);
            }
            let res = match self.raft.initialize(members).await {
                Ok(()) => Ok(()),
                Err(e) => {
                    if matches!(
                        e,
                        openraft::error::RaftError::APIError(InitializeError::NotAllowed(_))
                    ) {
                        Ok(()) // already initialised
                    } else {
                        Err(SaciError::configuration(format!("raft initialize: {e}")))
                    }
                }
            };
            self.sync_exchange_members();
            res
        }
    }

    pub struct ArrowRaftDriver;

    impl ArrowRaftDriver {
        pub async fn start(
            config: ArrowRaftDriverConfig,
            log_db_path: impl Into<PathBuf>,
            app_db_path: impl Into<PathBuf>,
        ) -> SaciResult<(
            ArrowRaftDriverHandle,
            tokio::task::JoinHandle<SaciResult<()>>,
        )> {
            let log_db_path = log_db_path.into();
            let app_db_path = app_db_path.into();

            let forward_read =
                crate::distributed::consensus::transport::PROPOSAL_FORWARD_READ_TIMEOUT;
            if config.membership_change_timeout >= forward_read {
                return Err(SaciError::configuration(format!(
                    "membership_change_timeout {:?} must be below the {forward_read:?} \
                     forwarded-request read timeout",
                    config.membership_change_timeout
                )));
            }

            let raft_config = Arc::new(
                config
                    .raft_config()
                    .validate()
                    .map_err(|e| SaciError::configuration(format!("openraft config: {e}")))?,
            );

            let (mut log_store, log_closed) =
                ArrowRedbLogStore::open_signalling_close(&log_db_path)?;
            let app_db = Arc::new(std::sync::Mutex::new(
                redb::Database::create(&app_db_path)
                    .map_err(|e| SaciError::store(format!("open app_db: {e}")))?,
            ));
            let mut state_machine = ArrowRedbStateMachine::open(app_db.clone())
                .map_err(|e| SaciError::store(format!("open state machine: {e}")))?;

            // Both halves of the node directory are open; refuse to start if the
            // state machine is behind what the log store already purged. Without
            // this a node restored from mismatched backups would silently
            // diverge instead of failing loudly.
            {
                let log_state = log_store
                    .get_log_state()
                    .await
                    .map_err(|e| SaciError::store(format!("read log state: {e}")))?;
                let (last_applied, _membership) = state_machine
                    .applied_state()
                    .await
                    .map_err(|e| SaciError::store(format!("read applied state: {e}")))?;
                validate_store_consistency(log_state.last_purged_log_id, last_applied)?;
            }

            let mut initial_peers = config.peers.clone();
            initial_peers
                .entry(config.node_id)
                .or_insert_with(|| config.listen_addr.to_string());
            let btree_members: BTreeMap<u64, String> = initial_peers
                .iter()
                .map(|(id, a)| (*id, a.clone()))
                .collect();
            let shared_peers = Arc::new(RwLock::new(initial_peers.clone()));
            let exchange_router = Arc::new(ExchangeRouter::new(config.node_id, btree_members));

            let network = TcpNetworkFactory::with_shared_peers(Arc::clone(&shared_peers));

            let raft: ArrowSaciRaft = Raft::new(
                config.node_id,
                raft_config,
                network,
                log_store,
                state_machine,
            )
            .await
            .map_err(|e| SaciError::configuration(format!("Raft::new: {e}")))?;

            if config.peers.is_empty() {
                let mut members = std::collections::BTreeMap::new();
                members.insert(
                    config.node_id,
                    BasicNode {
                        addr: config.listen_addr.to_string(),
                    },
                );
                match raft.initialize(members).await {
                    Ok(()) => {}
                    Err(e) => {
                        if !matches!(
                            e,
                            openraft::error::RaftError::APIError(InitializeError::NotAllowed(_))
                        ) {
                            return Err(SaciError::configuration(format!("raft initialize: {e}")));
                        }
                    }
                }
            }

            // `run_loop` takes ownership for leader forwarding.
            let (proposal_tx, proposal_rx) = mpsc::channel::<(
                SmConsensusCommand,
                oneshot::Sender<SaciResult<ConsensusResponse>>,
            )>(128);
            let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

            let handle = ArrowRaftDriverHandle {
                node_id: config.node_id,
                proposal_tx,
                shutdown_tx: Arc::new(tokio::sync::Mutex::new(Some(shutdown_tx))),
                raft: raft.clone(),
                app_db,
                shared_peers: Arc::clone(&shared_peers),
                exchange_router,
                evicted: Arc::new(AtomicBool::new(false)),
                membership_change_timeout: config.membership_change_timeout,
                removal_notice_window: config.removal_notice_window,
                learner_catch_up_timeout: config.learner_catch_up_timeout,
                configured_peers: Arc::new(config.peers.clone()),
                membership_lock: Arc::new(tokio::sync::Mutex::new(())),
                promoting: Arc::new(std::sync::Mutex::new(BTreeSet::new())),
            };

            let raft_clone = raft.clone();
            let peers_for_loop = Arc::clone(&shared_peers);
            let join = tokio::spawn(async move {
                run_loop(
                    raft_clone,
                    peers_for_loop,
                    proposal_rx,
                    shutdown_rx,
                    log_closed,
                )
                .await
            });

            Ok((handle, join))
        }
    }

    pub(crate) fn snapshot_membership(raft: &ArrowSaciRaft) -> ClusterMembershipWire {
        use openraft::async_runtime::WatchReceiver;
        let m = raft.metrics().borrow_watched().clone();
        let mc = m.membership_config.membership();
        let mut voters = Vec::new();
        for id in mc.voter_ids() {
            let addr = mc.get_node(&id).map(|n| n.addr.clone()).unwrap_or_default();
            voters.push((id, addr));
        }
        let mut learners = Vec::new();
        for id in mc.non_write_voter_ids() {
            let addr = mc.get_node(&id).map(|n| n.addr.clone()).unwrap_or_default();
            learners.push((id, addr));
        }
        ClusterMembershipWire {
            voters,
            learners,
            leader_id: m.current_leader,
            term: m.current_term,
        }
    }

    /// `node_id`'s ordinal among the sorted, deduplicated `voters`, with the
    /// voter count as the width; `None` when `node_id` is not a voter.
    pub(crate) fn voter_partition(voters: &[(u64, String)], node_id: u64) -> Option<KeyPartition> {
        let mut voter_ids: Vec<u64> = voters.iter().map(|(id, _)| *id).collect();
        voter_ids.sort_unstable();
        voter_ids.dedup();
        let ordinal = voter_ids.iter().position(|&id| id == node_id)?;
        Some(KeyPartition::new(ordinal as u32, voter_ids.len() as u32))
    }

    /// Point `shared_peers` and the exchange ring at the members of `wire`.
    ///
    /// An address no member uses any more also loses its pooled forwarding
    /// and exchange connections, so a stale stream to a departed node is
    /// not reused when another node later takes its address. With `pin` the
    /// ring is pinned to `wire`'s voters ([`ExchangeRouter::pin_members`]),
    /// which an evicted node needs; without it a pinned ring stays as it is.
    pub(crate) fn sync_membership_caches(
        wire: &ClusterMembershipWire,
        shared_peers: Option<&Arc<RwLock<HashMap<u64, String>>>>,
        configured_peers: &HashMap<u64, String>,
        exchange_router: Option<&Arc<ExchangeRouter>>,
        pin: bool,
    ) {
        let active_ids: std::collections::HashSet<u64> = wire
            .voters
            .iter()
            .chain(wire.learners.iter())
            .map(|(id, _)| *id)
            .collect();
        if active_ids.is_empty() {
            return;
        }
        if let Some(peers) = shared_peers {
            let dropped: Vec<String> = {
                let mut guard = peers
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let before: Vec<String> = guard.values().cloned().collect();
                guard.retain(|id, _| active_ids.contains(id));
                for (id, addr) in wire.voters.iter().chain(wire.learners.iter()) {
                    // A configured address is how this node reaches that peer
                    // (a proxy, a NAT or a split-horizon name); the address the
                    // peer advertised in the membership is only the fallback.
                    if let Some(configured) = configured_peers.get(id) {
                        guard.insert(*id, configured.clone());
                    } else if !addr.is_empty() {
                        guard.insert(*id, addr.clone());
                    }
                }
                before
                    .into_iter()
                    .filter(|addr| !guard.values().any(|a| a == addr))
                    .collect()
            };
            if !dropped.is_empty()
                && let Ok(runtime) = tokio::runtime::Handle::try_current()
            {
                runtime.spawn(async move {
                    for addr in dropped {
                        forget_peer_pools(&addr).await;
                    }
                });
            }
        }
        if let Some(router) = exchange_router {
            // Partition width and ordinals on voters only so `ExchangeRouter` matches
            // `ArrowRaftDriverHandle::key_partition()` and `rebalance_partitions`.
            let partition_source = if wire.voters.is_empty() {
                &wire.learners
            } else {
                &wire.voters
            };
            let mut btree = BTreeMap::new();
            let peers_guard =
                shared_peers.map(|p| p.read().unwrap_or_else(std::sync::PoisonError::into_inner));
            for (id, addr) in partition_source {
                // The address this node was configured with comes first, as for
                // `shared_peers` above; then the one the membership advertises,
                // then what `shared_peers` still holds for a member that
                // advertises none.
                let ring_addr = configured_peers
                    .get(id)
                    .or_else(|| (!addr.is_empty()).then_some(addr))
                    .or_else(|| peers_guard.as_ref().and_then(|g| g.get(id)));
                if let Some(ring_addr) = ring_addr {
                    btree.insert(*id, ring_addr.clone());
                }
            }
            if !btree.is_empty() {
                if pin {
                    router.pin_members(btree);
                } else {
                    router.set_members(btree);
                }
            }
        }
    }

    /// Default of [`ArrowRaftDriverConfig::membership_change_timeout`].
    pub(crate) const MEMBERSHIP_CHANGE_TIMEOUT: Duration = Duration::from_secs(25);

    /// Default of [`ArrowRaftDriverConfig::learner_catch_up_timeout`].
    const LEARNER_CATCH_UP_TIMEOUT: Duration = Duration::from_secs(600);

    /// First pause between attempts to tell a removed node of its removal.
    const NOTICE_RETRY_START: Duration = Duration::from_millis(250);
    /// Longest pause between those attempts.
    const NOTICE_RETRY_CAP: Duration = Duration::from_secs(5);
    /// Default of [`ArrowRaftDriverConfig::removal_notice_window`]. A node
    /// down for longer learns of its removal from the eviction probe of the
    /// membership watcher once it restarts.
    const NOTICE_RETRY_WINDOW: Duration = Duration::from_secs(120);

    /// Everything a join or leave needs, owned, so the change itself runs in
    /// a task of its own and completes even when its caller stops waiting.
    #[derive(Clone)]
    pub(crate) struct MembershipCtx {
        pub raft: ArrowSaciRaft,
        pub shared_peers: Option<Arc<RwLock<HashMap<u64, String>>>>,
        /// [`ArrowRaftDriverConfig::peers`]; see `sync_membership_caches`.
        pub configured_peers: Arc<HashMap<u64, String>>,
        pub exchange_router: Option<Arc<ExchangeRouter>>,
        /// The replica the removed-node ids are read from.
        pub app_db: Arc<std::sync::Mutex<redb::Database>>,
        /// How long the caller waits for the change to commit.
        pub change_timeout: Duration,
        /// [`ArrowRaftDriverConfig::removal_notice_window`].
        pub removal_notice_window: Duration,
        /// [`ArrowRaftDriverConfig::learner_catch_up_timeout`].
        pub learner_catch_up_timeout: Duration,
        /// Held from a change's preconditions until its `add_learner` or
        /// `change_membership` returns, so two changes never check against
        /// the same membership.
        pub membership_lock: Arc<tokio::sync::Mutex<()>>,
        /// Ids whose voter promotion is running, so a re-sent voter join
        /// waits for it instead of starting another.
        pub promoting: Arc<std::sync::Mutex<BTreeSet<u64>>>,
    }

    /// Why a membership change was refused or did not complete.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum MembershipError {
        /// This node is not the leader; `leader_addr` is where the leader is,
        /// when known.
        NotLeader {
            /// Address of the current leader, if known.
            leader_addr: Option<String>,
        },
        /// The cluster has no leader to apply the change.
        NoLeader,
        /// The node to remove is neither a voter nor a learner.
        NotMember(u64),
        /// The node to remove is the only voter left.
        LastVoter,
        /// The node is already a member at another address.
        Conflict(String),
        /// The change did not commit in time.
        Timeout(String),
        /// Another membership change is still committing; retry once it is
        /// done.
        InProgress(String),
        /// The address given for the node is not one a peer can dial.
        InvalidAddr(String),
        /// Raft refused the change.
        Raft(String),
        /// The leader could not be reached or answered with something else.
        Transport(String),
    }

    impl MembershipError {
        /// Stable tag carried on the wire.
        pub(crate) const fn kind(&self) -> &'static str {
            match self {
                Self::NotLeader { .. } => "not_leader",
                Self::NoLeader => "no_leader",
                Self::NotMember(_) => "not_member",
                Self::LastVoter => "last_voter",
                Self::Conflict(_) => "conflict",
                Self::Timeout(_) => "timeout",
                Self::InProgress(_) => "in_progress",
                Self::InvalidAddr(_) => "invalid_addr",
                Self::Raft(_) => "raft",
                Self::Transport(_) => "transport",
            }
        }

        pub(crate) fn to_wire(&self) -> MembershipErrorWire {
            MembershipErrorWire {
                kind: self.kind().to_string(),
                message: self.to_string(),
            }
        }

        /// Rebuild the error a peer reported about a request for `node_id`.
        pub(crate) fn from_wire(wire: MembershipErrorWire, node_id: u64) -> Self {
            match wire.kind.as_str() {
                "not_leader" => Self::NotLeader { leader_addr: None },
                "no_leader" => Self::NoLeader,
                "not_member" => Self::NotMember(node_id),
                "last_voter" => Self::LastVoter,
                "conflict" => Self::Conflict(wire.message),
                "timeout" => Self::Timeout(wire.message),
                "in_progress" => Self::InProgress(wire.message),
                "invalid_addr" => Self::InvalidAddr(wire.message),
                "raft" => Self::Raft(wire.message),
                _ => Self::Transport(wire.message),
            }
        }
    }

    impl std::fmt::Display for MembershipError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::NotLeader {
                    leader_addr: Some(addr),
                } => write!(f, "this node is not the leader; the leader is at {addr}"),
                Self::NotLeader { leader_addr: None } => f.write_str("this node is not the leader"),
                Self::NoLeader => f.write_str("the cluster has no leader"),
                Self::NotMember(id) => write!(f, "node {id} is not a member of the cluster"),
                Self::LastVoter => {
                    f.write_str("cannot remove the last remaining voter from the cluster")
                }
                Self::Conflict(msg)
                | Self::Timeout(msg)
                | Self::InProgress(msg)
                | Self::InvalidAddr(msg)
                | Self::Raft(msg)
                | Self::Transport(msg) => f.write_str(msg),
            }
        }
    }

    impl std::error::Error for MembershipError {}

    impl From<MembershipError> for SaciError {
        fn from(e: MembershipError) -> Self {
            SaciError::generic(e.to_string())
        }
    }

    /// Address of `leader_id`: the shared peer table first, then the address
    /// the refusing node reported, then the local membership config.
    fn leader_address(
        raft: &ArrowSaciRaft,
        shared_peers: Option<&Arc<RwLock<HashMap<u64, String>>>>,
        leader_id: u64,
        reported: Option<&BasicNode>,
    ) -> Option<String> {
        use openraft::async_runtime::WatchReceiver;
        shared_peers
            .and_then(|p| {
                p.read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(&leader_id)
                    .cloned()
            })
            .or_else(|| reported.map(|n| n.addr.clone()))
            .or_else(|| {
                raft.metrics()
                    .borrow_watched()
                    .membership_config
                    .membership()
                    .get_node(&leader_id)
                    .map(|n| n.addr.clone())
            })
            .filter(|addr| !addr.is_empty())
    }

    type MembershipWriteError = openraft::error::RaftError<
        SaciTypeConfig,
        openraft::error::ClientWriteError<SaciTypeConfig>,
    >;

    /// Map a `client_write`-family error from `op` to a [`MembershipError`].
    ///
    /// Another membership change still committing when the caller's deadline
    /// came is a [`MembershipError::InProgress`]: the change was not applied,
    /// and a retry succeeds once the other one is done.
    fn membership_write_error(
        raft: &ArrowSaciRaft,
        shared_peers: Option<&Arc<RwLock<HashMap<u64, String>>>>,
        op: &str,
        e: MembershipWriteError,
    ) -> MembershipError {
        use openraft::error::{ChangeMembershipError, ClientWriteError, RaftError};
        match e {
            RaftError::APIError(ClientWriteError::ForwardToLeader(fwd)) => match fwd.leader_id {
                Some(id) => MembershipError::NotLeader {
                    leader_addr: leader_address(raft, shared_peers, id, fwd.leader_node.as_ref()),
                },
                None => MembershipError::NoLeader,
            },
            RaftError::APIError(ClientWriteError::ChangeMembershipError(
                ChangeMembershipError::InProgress(_)
                | ChangeMembershipError::UncommittedLeaderLog(_),
            )) => MembershipError::InProgress(format!(
                "{op}: another membership change is still committing; retry once \
                 'cluster members' shows it done"
            )),
            e => MembershipError::Raft(format!("{op}: {e}")),
        }
    }

    /// Whether `fwd` is a leader refusing a write because its quorum lease
    /// lapsed. It names no other leader and accepts writes again once a
    /// quorum acknowledges it, or a new leader is elected.
    fn lease_lapsed(fwd: &openraft::error::ForwardToLeader<SaciTypeConfig>) -> bool {
        fwd.leader_id.is_none() && fwd.reason == openraft::error::ForwardReason::LeaseExpired
    }

    /// Whether openraft refused a membership write for a reason that clears
    /// by itself: the leader has not yet committed the blank entry of its
    /// term, which it does within a heartbeat or two of its election, another
    /// membership change is still committing, as when two joins arrive
    /// together, or the leader's quorum lease lapsed.
    fn clears_by_itself(e: &MembershipWriteError) -> bool {
        use openraft::error::{ChangeMembershipError, ClientWriteError, RaftError};
        match e {
            RaftError::APIError(ClientWriteError::ChangeMembershipError(
                ChangeMembershipError::UncommittedLeaderLog(_)
                | ChangeMembershipError::InProgress(_),
            )) => true,
            RaftError::APIError(ClientWriteError::ForwardToLeader(fwd)) => lease_lapsed(fwd),
            _ => false,
        }
    }

    /// Pause between writes refused for a reason that clears by itself.
    const WRITE_RETRY_INTERVAL: Duration = Duration::from_millis(50);

    /// Run `op` until openraft accepts it or refuses it for a reason that
    /// does not [clear by itself](clears_by_itself). A refusal that would
    /// still stand at `give_up_at` is returned, so no attempt starts after
    /// the caller's deadline.
    async fn retry_until_leader_commits<T, Fut>(
        give_up_at: tokio::time::Instant,
        mut op: impl FnMut() -> Fut,
    ) -> Result<T, MembershipWriteError>
    where
        Fut: Future<Output = Result<T, MembershipWriteError>>,
    {
        loop {
            match op().await {
                Err(e) if clears_by_itself(&e) => {
                    if tokio::time::Instant::now() + WRITE_RETRY_INTERVAL >= give_up_at {
                        return Err(e);
                    }
                    tokio::time::sleep(WRITE_RETRY_INTERVAL).await;
                }
                result => return result,
            }
        }
    }

    /// Map the answer of a request forwarded to the leader. A forwarded
    /// request answered `not_leader` means leadership moved while it was in
    /// flight, which the caller sees as a cluster with no leader to apply it.
    pub(crate) fn after_forward<T>(
        result: Result<T, MembershipError>,
    ) -> Result<T, MembershipError> {
        match result {
            Err(MembershipError::NotLeader { .. }) => Err(MembershipError::NoLeader),
            other => other,
        }
    }

    /// The answer to a caller whose membership change is still running at
    /// its deadline, `change_timeout` after it asked.
    fn still_in_progress(change_timeout: Duration) -> MembershipError {
        MembershipError::Timeout(format!(
            "membership change still in progress after {change_timeout:?}; it completes in the \
             background, check 'cluster members'"
        ))
    }

    /// Wait until `give_up_at` for the detached `op` (`"join"` or `"leave"`)
    /// of `node_id`. A change still running then answers
    /// [`MembershipError::Timeout`] naming `change_timeout`, and goes on in
    /// the background; if it then fails, the failure is logged on
    /// [`CLUSTER_LOG_TARGET`](crate::distributed::CLUSTER_LOG_TARGET), since
    /// no caller is left to see it. A caller that is dropped instead of
    /// timing out leaves the same log line.
    async fn await_membership_change(
        change_timeout: Duration,
        give_up_at: tokio::time::Instant,
        node_id: u64,
        op: &'static str,
        change: tokio::task::JoinHandle<Result<ClusterMembershipWire, MembershipError>>,
    ) -> Result<ClusterMembershipWire, MembershipError> {
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let result = match change.await {
                Ok(result) => result,
                Err(e) => Err(MembershipError::Raft(format!(
                    "membership task failed: {e}"
                ))),
            };
            if let Err(Err(failure)) = tx.send(result) {
                #[cfg(feature = "tracing")]
                tracing::error!(
                    target: crate::distributed::CLUSTER_LOG_TARGET,
                    node = node_id,
                    op,
                    error = %failure,
                    "membership change failed after its caller timed out"
                );
                #[cfg(not(feature = "tracing"))]
                eprintln!(
                    "[saci cluster] {op} of node {node_id}: membership change failed after \
                     its caller timed out: {failure}"
                );
            }
        });
        match tokio::time::timeout_at(give_up_at, rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(MembershipError::Raft(
                "membership task failed: its supervisor stopped".into(),
            )),
            Err(_) => Err(still_in_progress(change_timeout)),
        }
    }

    /// The ids a leave removed, which a join never reuses. Read on a
    /// blocking thread: the state machine holds the `app_db` lock through
    /// snapshot builds and installs.
    async fn removed_members(
        ctx: &MembershipCtx,
    ) -> Result<std::collections::BTreeSet<u64>, MembershipError> {
        let app_db = Arc::clone(&ctx.app_db);
        tokio::task::spawn_blocking(move || {
            let db = app_db
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            crate::distributed::consensus::state_machine::read_removed_members(&db)
                .map_err(|e| MembershipError::Raft(format!("read removed node ids: {e}")))
        })
        .await
        .map_err(|e| MembershipError::Raft(format!("read removed node ids: {e}")))?
    }

    /// Take `ctx`'s membership lock by `give_up_at`, or answer
    /// [`MembershipError::InProgress`] for `op`.
    async fn lock_membership(
        ctx: &MembershipCtx,
        op: &str,
        give_up_at: tokio::time::Instant,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>, MembershipError> {
        tokio::time::timeout_at(give_up_at, Arc::clone(&ctx.membership_lock).lock_owned())
            .await
            .map_err(|_| {
                MembershipError::InProgress(format!(
                    "{op}: another membership change is still committing; retry once \
                     'cluster members' shows it done"
                ))
            })
    }

    /// Removes its id from [`MembershipCtx::promoting`] when dropped.
    struct PromotingGuard(Arc<std::sync::Mutex<BTreeSet<u64>>>, u64);

    impl Drop for PromotingGuard {
        fn drop(&mut self) {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&self.1);
        }
    }

    /// Pause between attempts of a membership change that found no leader or
    /// could not reach it.
    const LEADER_RETRY_INTERVAL: Duration = Duration::from_millis(100);

    /// Run `attempt` against one deadline, `budget` from now, which every
    /// attempt receives. An attempt answering [`MembershipError::NoLeader`]
    /// or [`MembershipError::Transport`] runs again after
    /// [`LEADER_RETRY_INTERVAL`], as long as that pause ends before the
    /// deadline; any other answer is returned.
    pub(crate) async fn change_with_leader_retry<F, Fut>(
        budget: Duration,
        mut attempt: F,
    ) -> Result<ClusterMembershipWire, MembershipError>
    where
        F: FnMut(tokio::time::Instant) -> Fut,
        Fut: Future<Output = Result<ClusterMembershipWire, MembershipError>>,
    {
        let give_up_at = tokio::time::Instant::now() + budget;
        loop {
            match attempt(give_up_at).await {
                Err(MembershipError::NoLeader | MembershipError::Transport(_))
                    if tokio::time::Instant::now() + LEADER_RETRY_INTERVAL < give_up_at =>
                {
                    tokio::time::sleep(LEADER_RETRY_INTERVAL).await;
                }
                result => return result,
            }
        }
    }

    /// Await `request`, a change forwarded to the leader, until `give_up_at`,
    /// and point the local caches at the membership it answers.
    async fn forward_change(
        ctx: &MembershipCtx,
        give_up_at: tokio::time::Instant,
        request: impl Future<Output = Result<ClusterMembershipWire, MembershipError>>,
    ) -> Result<ClusterMembershipWire, MembershipError> {
        let wire = match tokio::time::timeout_at(give_up_at, request).await {
            Ok(result) => after_forward(result)?,
            Err(_) => return Err(still_in_progress(ctx.change_timeout)),
        };
        sync_membership_caches(
            &wire,
            ctx.shared_peers.as_ref(),
            &ctx.configured_peers,
            ctx.exchange_router.as_ref(),
            false,
        );
        Ok(wire)
    }

    /// Add `node_id` as a learner and, when `voter`, promote it: on this node
    /// if it leads, else forwarded to the leader.
    ///
    /// A request another node `forwarded` here gets one attempt and is not
    /// passed on. Any other request runs through
    /// [`change_with_leader_retry`] with [`MembershipCtx::change_timeout`],
    /// so a cluster electing a leader, or a leader that cannot be reached for
    /// a moment, is waited out inside that one deadline.
    pub(crate) async fn join_through_leader(
        ctx: &MembershipCtx,
        node_id: u64,
        addr: String,
        voter: bool,
        forwarded: bool,
    ) -> Result<ClusterMembershipWire, MembershipError> {
        if forwarded {
            let give_up_at = tokio::time::Instant::now() + ctx.change_timeout;
            return apply_local_join(ctx, node_id, addr, voter, give_up_at).await;
        }
        change_with_leader_retry(ctx.change_timeout, |give_up_at| {
            let addr = addr.clone();
            async move {
                match apply_local_join(ctx, node_id, addr.clone(), voter, give_up_at).await {
                    Err(MembershipError::NotLeader {
                        leader_addr: Some(leader),
                    }) => {
                        let request = request_cluster_join(&leader, node_id, addr, voter, true);
                        forward_change(ctx, give_up_at, request).await
                    }
                    Err(MembershipError::NotLeader { leader_addr: None }) => {
                        Err(MembershipError::NoLeader)
                    }
                    other => other,
                }
            }
        })
        .await
    }

    /// Remove `node_id` from membership: on this node if it leads, else
    /// forwarded to the leader, with the retries of [`join_through_leader`].
    pub(crate) async fn leave_through_leader(
        ctx: &MembershipCtx,
        node_id: u64,
        forwarded: bool,
    ) -> Result<ClusterMembershipWire, MembershipError> {
        if forwarded {
            let give_up_at = tokio::time::Instant::now() + ctx.change_timeout;
            return apply_local_leave(ctx, node_id, give_up_at).await;
        }
        change_with_leader_retry(ctx.change_timeout, |give_up_at| async move {
            match apply_local_leave(ctx, node_id, give_up_at).await {
                Err(MembershipError::NotLeader {
                    leader_addr: Some(leader),
                }) => {
                    let request = request_cluster_leave(&leader, node_id, true);
                    forward_change(ctx, give_up_at, request).await
                }
                Err(MembershipError::NotLeader { leader_addr: None }) => {
                    Err(MembershipError::NoLeader)
                }
                other => other,
            }
        })
        .await
    }

    /// Add `node_id` as a learner and, when `voter`, promote it, on this node
    /// if it leads.
    ///
    /// `addr` must be one a peer can dial. The refusals are checked here,
    /// under [`MembershipCtx::membership_lock`]: a known id at another
    /// address, an address another id holds, a learner request for a voter,
    /// and an id a leave removed, since node ids are never reused. A node
    /// that already is what the request asks for gets the current membership
    /// back with no change, and a voter join for a learner whose promotion is
    /// already running waits for that promotion. The change itself runs in a
    /// task of its own, so it completes even when the caller gives up at
    /// `give_up_at`; dropping an `add_learner` or `change_membership` future
    /// part way can leave a joint configuration nobody finishes. A voter join
    /// waits at most [`MembershipCtx::learner_catch_up_timeout`] for the new
    /// learner to catch up, then gives up and leaves it a learner. A step
    /// that fails while the membership already lists the node as requested,
    /// as when an identical join committed first, answers that membership.
    pub(crate) async fn apply_local_join(
        ctx: &MembershipCtx,
        node_id: u64,
        addr: String,
        voter: bool,
        give_up_at: tokio::time::Instant,
    ) -> Result<ClusterMembershipWire, MembershipError> {
        use openraft::async_runtime::WatchReceiver;

        crate::distributed::peer_addr::validate_peer_addr(&addr)
            .map_err(MembershipError::InvalidAddr)?;

        // Check leadership before inspecting local voter/learner/removed tables:
        // a follower whose local state lags the leader would otherwise answer
        // from stale membership or removed-member data instead of forwarding.
        let m = ctx.raft.metrics().borrow_watched().clone();
        if m.state != openraft::ServerState::Leader {
            return Err(match m.current_leader {
                Some(id) => MembershipError::NotLeader {
                    leader_addr: leader_address(&ctx.raft, ctx.shared_peers.as_ref(), id, None),
                },
                None => MembershipError::NoLeader,
            });
        }
        let this_node = m.id;

        let guard = lock_membership(ctx, "join", give_up_at).await?;
        let current = snapshot_membership(&ctx.raft);
        let as_voter = current.voters.iter().find(|(id, _)| *id == node_id);
        let as_learner = current.learners.iter().find(|(id, _)| *id == node_id);
        match as_voter.or(as_learner) {
            Some((_, existing)) if !same_addr(existing, &addr) => {
                return Err(MembershipError::Conflict(format!(
                    "node {node_id} is already a member at {existing}"
                )));
            }
            Some(_) if as_voter.is_some() && !voter => {
                return Err(MembershipError::Conflict(format!(
                    "node {node_id} is already a voter; a voter cannot be demoted to a learner"
                )));
            }
            Some(_) => {}
            None => {
                if removed_members(ctx).await?.contains(&node_id) {
                    return Err(MembershipError::Conflict(format!(
                        "node {node_id} was removed from this cluster; node ids are never \
                         reused, start it with a new node.id"
                    )));
                }
            }
        }
        if let Some((other, _)) = current
            .voters
            .iter()
            .chain(current.learners.iter())
            .find(|(id, existing)| *id != node_id && same_addr(existing, &addr))
        {
            return Err(MembershipError::Conflict(format!(
                "addr {addr:?} is already node {other}'s address; each member needs its own \
                 address"
            )));
        }
        if as_voter.is_some() || (as_learner.is_some() && !voter) {
            return Ok(current);
        }
        let already_promoting = as_learner.is_some()
            && ctx
                .promoting
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains(&node_id);
        if already_promoting {
            drop(guard);
            let wait = give_up_at.saturating_duration_since(tokio::time::Instant::now());
            return match ctx
                .raft
                .wait(Some(wait))
                .metrics(
                    |m| {
                        m.membership_config
                            .membership()
                            .voter_ids()
                            .any(|id| id == node_id)
                    },
                    "promotion",
                )
                .await
            {
                Ok(_) => Ok(snapshot_membership(&ctx.raft)),
                Err(_) => Err(still_in_progress(ctx.change_timeout)),
            };
        }

        let task = ctx.clone();
        let change = tokio::spawn(async move {
            let MembershipCtx {
                raft,
                shared_peers,
                configured_peers,
                exchange_router,
                change_timeout,
                learner_catch_up_timeout,
                promoting,
                ..
            } = task;
            let _promoting = voter.then(|| {
                promoting
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(node_id);
                PromotingGuard(Arc::clone(&promoting), node_id)
            });
            let finish = |wire: ClusterMembershipWire| {
                sync_membership_caches(
                    &wire,
                    shared_peers.as_ref(),
                    &configured_peers,
                    exchange_router.as_ref(),
                    false,
                );
                Ok::<_, MembershipError>(wire)
            };
            // The membership already holding the node as asked, if it does.
            let admitted = |raft: &ArrowSaciRaft| {
                let wire = snapshot_membership(raft);
                let listed = |members: &[(u64, String)]| {
                    members
                        .iter()
                        .any(|(id, a)| *id == node_id && same_addr(a, &addr))
                };
                (listed(&wire.voters) || (!voter && listed(&wire.learners))).then_some(wire)
            };
            let added = match retry_until_leader_commits(give_up_at, || {
                raft.add_learner(node_id, BasicNode { addr: addr.clone() }, false)
            })
            .await
            {
                Ok(added) => added,
                Err(e) => {
                    return match admitted(&raft) {
                        Some(wire) => finish(wire),
                        None => Err(membership_write_error(
                            &raft,
                            shared_peers.as_ref(),
                            "add_learner",
                            e,
                        )),
                    };
                }
            };
            drop(guard);
            if voter && node_id != this_node {
                let lag = raft.config().replication_lag_threshold;
                if let Err(e) = raft
                    .wait(Some(learner_catch_up_timeout))
                    .replication(node_id, Some(added.log_id.index()), lag)
                    .await
                {
                    return Err(MembershipError::Timeout(format!(
                        "learner {node_id} did not catch up within \
                         {learner_catch_up_timeout:?}: {e}; it stays a learner"
                    )));
                }
            }
            let promote_by = give_up_at.max(tokio::time::Instant::now() + change_timeout);
            if voter
                && let Err(e) = retry_until_leader_commits(promote_by, || {
                    raft.change_membership(
                        ChangeMembers::AddVoterIds(BTreeSet::from([node_id])),
                        false,
                    )
                })
                .await
            {
                return match admitted(&raft) {
                    Some(wire) => finish(wire),
                    None => Err(membership_write_error(
                        &raft,
                        shared_peers.as_ref(),
                        "change_membership",
                        e,
                    )),
                };
            }
            finish(snapshot_membership(&raft))
        });
        await_membership_change(ctx.change_timeout, give_up_at, node_id, "join", change).await
    }

    /// Remove `node_id` from membership on this node if it leads, then tell
    /// the removed node.
    ///
    /// Checked under [`MembershipCtx::membership_lock`]: removing a voter
    /// is refused with [`MembershipError::Conflict`] unless a majority of the
    /// remaining voters is reachable (this node, or one whose last heartbeat
    /// acknowledgement is within twice the election timeout), since the new
    /// configuration could commit nothing otherwise.
    /// The removal is first recorded with `MemberRemoved`, so the id is
    /// refused by every later join; a failure to record it leaves the
    /// membership unchanged. A node already removed gets the current
    /// membership back with no change. The change runs in a task of its own,
    /// as in [`apply_local_join`]. Once it commits, the leader sends the
    /// removed node a `MembershipNotice` until it acknowledges, for up to
    /// [`MembershipCtx::removal_notice_window`], because a removed node is not
    /// guaranteed to receive the log entry that removes it.
    pub(crate) async fn apply_local_leave(
        ctx: &MembershipCtx,
        node_id: u64,
        give_up_at: tokio::time::Instant,
    ) -> Result<ClusterMembershipWire, MembershipError> {
        use openraft::async_runtime::WatchReceiver;

        // Check leadership before inspecting local voter/learner tables: a
        // follower whose local metrics lag a recent join would otherwise see
        // `is_voter || is_learner == false` and skip forwarding to the leader.
        let m = ctx.raft.metrics().borrow_watched().clone();
        if m.state != openraft::ServerState::Leader {
            return Err(match m.current_leader {
                Some(id) => MembershipError::NotLeader {
                    leader_addr: leader_address(&ctx.raft, ctx.shared_peers.as_ref(), id, None),
                },
                None => MembershipError::NoLeader,
            });
        }

        let guard = lock_membership(ctx, "leave", give_up_at).await?;
        let current = snapshot_membership(&ctx.raft);
        let voter_addr = current.voters.iter().find(|(id, _)| *id == node_id);
        let learner_addr = current.learners.iter().find(|(id, _)| *id == node_id);
        let Some((_, removed_addr)) = voter_addr.or(learner_addr).cloned() else {
            if removed_members(ctx).await?.contains(&node_id) {
                return Ok(current);
            }
            return Err(MembershipError::NotMember(node_id));
        };
        let is_voter = voter_addr.is_some();
        if is_voter && current.voters.len() <= 1 {
            return Err(MembershipError::LastVoter);
        }
        if is_voter {
            use openraft::Instant as _;
            let m = ctx.raft.metrics().borrow_watched().clone();
            let fresh =
                Duration::from_millis(ctx.raft.config().election_timeout_max.saturating_mul(2));
            let rest: Vec<u64> = current
                .voters
                .iter()
                .map(|(id, _)| *id)
                .filter(|id| *id != node_id)
                .collect();
            let reachable = rest
                .iter()
                .filter(|id| {
                    **id == m.id
                        || m.heartbeat
                            .as_ref()
                            .and_then(|h| h.get(*id))
                            .and_then(Option::as_ref)
                            .is_some_and(|t| t.elapsed() <= fresh)
                })
                .count();
            if reachable * 2 <= rest.len() {
                return Err(MembershipError::Conflict(format!(
                    "removing node {node_id} would leave {reachable} of {} remaining voters \
                     reachable, short of a majority; bring the others back or remove the \
                     unreachable node first",
                    rest.len()
                )));
            }
        }

        let task = ctx.clone();
        let change = tokio::spawn(async move {
            let MembershipCtx {
                raft,
                shared_peers,
                configured_peers,
                exchange_router,
                removal_notice_window,
                ..
            } = task;
            let op = format!("record removal of node {node_id}");
            match retry_until_leader_commits(give_up_at, || {
                raft.client_write(SmConsensusCommand::MemberRemoved { node_id })
            })
            .await
            .map_err(|e| membership_write_error(&raft, shared_peers.as_ref(), &op, e))?
            .data
            {
                ConsensusResponse::MemberRemoved { .. } => {}
                other => return Err(MembershipError::Raft(format!("{op}: {other:?}"))),
            }

            let ids = BTreeSet::from([node_id]);
            retry_until_leader_commits(give_up_at, || {
                let members = if is_voter {
                    ChangeMembers::RemoveVoters(ids.clone())
                } else {
                    ChangeMembers::RemoveNodes(ids.clone())
                };
                raft.change_membership(members, false)
            })
            .await
            .map_err(|e| {
                membership_write_error(&raft, shared_peers.as_ref(), "change_membership", e)
            })?;
            drop(guard);

            let wire = snapshot_membership(&raft);
            sync_membership_caches(
                &wire,
                shared_peers.as_ref(),
                &configured_peers,
                exchange_router.as_ref(),
                false,
            );
            let notice_addr = configured_peers
                .get(&node_id)
                .cloned()
                .unwrap_or(removed_addr);
            if !notice_addr.is_empty() {
                spawn_removal_notice(notice_addr, node_id, wire.clone(), removal_notice_window);
            }
            Ok(wire)
        });
        await_membership_change(ctx.change_timeout, give_up_at, node_id, "leave", change).await
    }

    /// Send `wire` to the removed node at `addr` until it acknowledges,
    /// pausing [`NOTICE_RETRY_START`] doubling to [`NOTICE_RETRY_CAP`], for at
    /// most `window`. A node never reached is logged at `warn`.
    fn spawn_removal_notice(
        addr: String,
        removed_node_id: u64,
        wire: ClusterMembershipWire,
        window: Duration,
    ) {
        tokio::spawn(async move {
            let give_up = tokio::time::Instant::now() + window;
            let mut pause = NOTICE_RETRY_START;
            while send_membership_notice(&addr, removed_node_id, wire.clone())
                .await
                .is_err()
            {
                if tokio::time::Instant::now() + pause >= give_up {
                    #[cfg(feature = "tracing")]
                    tracing::warn!(
                        target: crate::distributed::CLUSTER_LOG_TARGET,
                        node = removed_node_id,
                        addr = %addr,
                        "removal notice unanswered; the removed node finds out when it next \
                         asks a voter"
                    );
                    #[cfg(not(feature = "tracing"))]
                    eprintln!(
                        "[saci cluster] removal notice to node {removed_node_id} at {addr} \
                         unanswered; the removed node finds out when it next asks a voter"
                    );
                    break;
                }
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(NOTICE_RETRY_CAP);
            }
        });
    }

    /// Longest the drive loop waits, after the Raft core stopped, for
    /// openraft's background tasks to drop their clones of the log store.
    const LOG_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

    /// Serve proposals until `shutdown_rx` fires, then stop Raft and return
    /// once `raft-log.redb` is closed.
    ///
    /// `Raft::shutdown` joins only the core task; a replication or log I/O
    /// task can still hold a log reader for a moment on another worker. The
    /// loop waits for `log_closed`, which completes once the last clone of
    /// the log store dropped and the file is closed, so a restart in the same
    /// process can open it again.
    async fn run_loop(
        raft: ArrowSaciRaft,
        peers: Arc<RwLock<HashMap<u64, String>>>,
        mut proposal_rx: mpsc::Receiver<(
            SmConsensusCommand,
            oneshot::Sender<SaciResult<ConsensusResponse>>,
        )>,
        mut shutdown_rx: oneshot::Receiver<()>,
        log_closed: oneshot::Receiver<()>,
    ) -> SaciResult<()> {
        loop {
            tokio::select! {
                proposal_opt = proposal_rx.recv() => {
                    match proposal_opt {
                        Some((cmd, mut reply_tx)) => {
                            // A caller that gave up dropped its receiver; its
                            // command must not commit long after it stopped
                            // waiting.
                            if reply_tx.is_closed() {
                                continue;
                            }
                            // A proposal that cannot commit, such as one on
                            // a leader removed from the membership, must not
                            // hold up the shutdown; its caller sees the reply
                            // channel close.
                            let result = tokio::select! {
                                result = write_command(&raft, &peers, cmd) => Some(result),
                                () = reply_tx.closed() => None,
                                _ = &mut shutdown_rx => break,
                            };
                            if let Some(result) = result {
                                let _ = reply_tx.send(result);
                            }
                        }
                        None => break,
                    }
                }
                _ = &mut shutdown_rx => break,
            }
        }
        raft.shutdown()
            .await
            .map_err(|e| SaciError::generic(format!("raft shutdown: {e}")))?;
        drop(raft);
        if tokio::time::timeout(LOG_CLOSE_TIMEOUT, log_closed)
            .await
            .is_err()
        {
            return Err(SaciError::store(format!(
                "raft-log.redb is still held by a raft task {}s after shutdown",
                LOG_CLOSE_TIMEOUT.as_secs()
            )));
        }
        Ok(())
    }

    /// Longest a proposal waits for a leader whose quorum lease lapsed to
    /// regain it, or for another leader to be elected.
    const LEASE_RETRY: Duration = Duration::from_secs(5);

    /// Whether a write refused with `fwd` is asked again. A lapsed lease is,
    /// and sets `lapsed`. After a lapse so is a refusal naming no leader: this
    /// node, a leader a moment ago, stepped down to a peer's election at a
    /// higher term and has not yet learned who won, which it does within a
    /// heartbeat or two. Without a lapse a refusal naming no leader is the
    /// caller's to back off from.
    fn retry_refused_write(
        fwd: &openraft::error::ForwardToLeader<SaciTypeConfig>,
        lapsed: &mut bool,
    ) -> bool {
        if lease_lapsed(fwd) {
            *lapsed = true;
            return true;
        }
        *lapsed && fwd.leader_id.is_none()
    }

    /// Propose `cmd` to `raft`, retrying while the leader's quorum lease
    /// lapsed or, after a lapse, while the election that replaced it settles.
    pub(crate) async fn client_write_with_lease_retry(
        raft: &ArrowSaciRaft,
        cmd: &SmConsensusCommand,
    ) -> Result<
        openraft::raft::ClientWriteResponse<SaciTypeConfig>,
        openraft::error::RaftError<
            SaciTypeConfig,
            openraft::error::ClientWriteError<SaciTypeConfig>,
        >,
    > {
        use openraft::error::{ClientWriteError, RaftError};
        let give_up_at = tokio::time::Instant::now() + LEASE_RETRY;
        let mut lapsed = false;
        let mut result = raft.client_write(cmd.clone()).await;
        while let Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) = &result
            && retry_refused_write(fwd, &mut lapsed)
            && tokio::time::Instant::now() + WRITE_RETRY_INTERVAL < give_up_at
        {
            tokio::time::sleep(WRITE_RETRY_INTERVAL).await;
            result = raft.client_write(cmd.clone()).await;
        }
        result
    }

    /// Propose `cmd`: on this node if it leads, else forwarded to the leader.
    ///
    /// A leader whose quorum lease lapsed refuses the write naming no
    /// leader; it is asked again every [`WRITE_RETRY_INTERVAL`] for up to
    /// [`LEASE_RETRY`], since the refusal clears once a quorum acknowledges
    /// it or a new leader is elected.
    async fn write_command(
        raft: &ArrowSaciRaft,
        peers: &Arc<RwLock<HashMap<u64, String>>>,
        cmd: SmConsensusCommand,
    ) -> SaciResult<ConsensusResponse> {
        // `D = ConsensusCommand`, `R = ConsensusResponse` on `SaciTypeConfig`.
        // The state machine returns a `ConsensusResponse` via the responder.
        use openraft::error::{ClientWriteError, RaftError};
        let result = client_write_with_lease_retry(raft, &cmd).await;
        match result {
            Ok(r) => Ok(r.data),
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) => {
                // This node is a follower; locate the leader and forward.
                // Prefer the address from our dynamic peers map
                // since the ForwardToLeader node info may be incomplete.
                let leader_addr: Option<String> = fwd
                    .leader_id
                    .and_then(|id| {
                        peers
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .get(&id)
                            .cloned()
                    })
                    .or_else(|| fwd.leader_node.map(|n| n.addr.clone()));

                match leader_addr {
                    Some(addr) => {
                        use crate::distributed::consensus::transport::forward_proposal;
                        forward_proposal(&addr, cmd).await
                    }
                    None => {
                        // No leader elected yet, so let the caller back off and retry.
                        Ok(ConsensusResponse::NoBatchAvailable)
                    }
                }
            }
            Err(e) => Err(SaciError::generic(format!("client_write: {e}"))),
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::time::Duration;
        use tempfile::TempDir;

        fn free_addr() -> SocketAddr {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap()
        }

        #[test]
        fn voter_partition_is_none_for_learner_and_absent_node() {
            let voters = vec![
                (7, "a:1".to_string()),
                (3, "b:1".to_string()),
                (5, "c:1".to_string()),
            ];
            assert_eq!(voter_partition(&voters, 3), Some(KeyPartition::new(0, 3)));
            assert_eq!(voter_partition(&voters, 7), Some(KeyPartition::new(2, 3)));
            // A learner is in the membership but not among the voters.
            assert_eq!(voter_partition(&voters, 9), None);
            assert_eq!(voter_partition(&[], 1), None);
        }

        /// A membership change keeps the configured address of a listed peer,
        /// takes the advertised address of a peer the config does not list,
        /// and drops a peer the membership no longer holds. The exchange ring
        /// follows the same rule, and falls back to the cached address of a
        /// peer the membership gives none.
        #[test]
        fn configured_peer_addresses_outlive_membership_changes() {
            let peers = Arc::new(RwLock::new(HashMap::from([
                (2, "proxy-to-2:9000".to_string()),
                (3, "proxy-to-3:9000".to_string()),
                (5, "cached-5:9000".to_string()),
            ])));
            let configured = HashMap::from([(2, "proxy-to-2:9000".to_string())]);
            let wire = ClusterMembershipWire {
                voters: vec![
                    (1, "10.0.0.1:9000".to_string()),
                    (2, "10.0.0.2:9000".to_string()),
                    (5, String::new()),
                ],
                learners: vec![(4, "10.0.0.4:9000".to_string())],
                leader_id: Some(1),
                term: 1,
            };
            let router = Arc::new(ExchangeRouter::new(1, BTreeMap::new()));
            sync_membership_caches(&wire, Some(&peers), &configured, Some(&router), false);
            let peers = peers.read().unwrap().clone();
            assert_eq!(
                peers,
                HashMap::from([
                    (1, "10.0.0.1:9000".to_string()),
                    (2, "proxy-to-2:9000".to_string()),
                    (4, "10.0.0.4:9000".to_string()),
                    (5, "cached-5:9000".to_string()),
                ])
            );
            assert_eq!(
                router.members_snapshot(),
                vec![
                    (1, "10.0.0.1:9000".to_string()),
                    (2, "proxy-to-2:9000".to_string()),
                    (5, "cached-5:9000".to_string()),
                ]
            );
        }

        #[tokio::test]
        async fn test_arrow_driver_starts_and_shuts_down() {
            let dir = TempDir::new().unwrap();
            let addr = free_addr();
            let config = ArrowRaftDriverConfig {
                node_id: 1,
                listen_addr: addr,
                peers: HashMap::new(),
                heartbeat_interval_ms: 30,
                election_timeout_min_ms: 100,
                election_timeout_max_ms: 200,
                snapshot_log_interval: 1_000,
                membership_change_timeout: MEMBERSHIP_CHANGE_TIMEOUT,
                removal_notice_window: NOTICE_RETRY_WINDOW,
                learner_catch_up_timeout: LEARNER_CATCH_UP_TIMEOUT,
            };

            let (handle, task) = ArrowRaftDriver::start(
                config,
                dir.path().join("arrow_log.redb"),
                dir.path().join("arrow_app.redb"),
            )
            .await
            .unwrap();

            tokio::time::sleep(Duration::from_millis(300)).await;
            handle.shutdown().await;
            let result = tokio::time::timeout(Duration::from_secs(3), task)
                .await
                .expect("driver should stop within 3s");
            assert!(result.is_ok());
        }

        /// An evicted node may still find itself among the voters of its own
        /// stale membership view; it owns no partition all the same.
        #[tokio::test]
        async fn key_partition_is_none_once_evicted() {
            let dir = TempDir::new().unwrap();
            let config = ArrowRaftDriverConfig {
                node_id: 1,
                listen_addr: free_addr(),
                peers: HashMap::new(),
                heartbeat_interval_ms: 30,
                election_timeout_min_ms: 100,
                election_timeout_max_ms: 200,
                snapshot_log_interval: 1_000,
                membership_change_timeout: MEMBERSHIP_CHANGE_TIMEOUT,
                removal_notice_window: NOTICE_RETRY_WINDOW,
                learner_catch_up_timeout: LEARNER_CATCH_UP_TIMEOUT,
            };
            let (handle, task) = ArrowRaftDriver::start(
                config,
                dir.path().join("arrow_log.redb"),
                dir.path().join("arrow_app.redb"),
            )
            .await
            .unwrap();

            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while handle.key_partition().is_none() {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "single-node driver never became a voter"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(handle.key_partition(), Some(KeyPartition::new(0, 1)));

            handle.evicted().store(true, Ordering::SeqCst);
            assert_eq!(handle.key_partition(), None);

            handle.shutdown().await;
            let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
        }

        /// A log store that has purged past an empty state machine is the exact
        /// mismatched-backup shape `validate_store_consistency` describes.
        /// `start` must refuse rather than come up and diverge.
        #[tokio::test]
        async fn test_start_refuses_inconsistent_node_directory() {
            use openraft::vote::RaftLeaderId;

            let dir = TempDir::new().unwrap();
            let log_path = dir.path().join("arrow_log.redb");
            let app_path = dir.path().join("arrow_app.redb");

            // Purge the log up to index 10 while leaving the state machine file
            // untouched, so `last_applied` stays `None`.
            {
                let mut log_store = ArrowRedbLogStore::open(&log_path).unwrap();
                let purged = openraft::LogId::new(
                    openraft::impls::leader_id_adv::LeaderId::new(1u64, 1u64),
                    10,
                );
                log_store.purge(purged).await.unwrap();
            }

            let config = ArrowRaftDriverConfig {
                node_id: 1,
                listen_addr: free_addr(),
                peers: HashMap::new(),
                heartbeat_interval_ms: 30,
                election_timeout_min_ms: 100,
                election_timeout_max_ms: 200,
                snapshot_log_interval: 1_000,
                membership_change_timeout: MEMBERSHIP_CHANGE_TIMEOUT,
                removal_notice_window: NOTICE_RETRY_WINDOW,
                learner_catch_up_timeout: LEARNER_CATCH_UP_TIMEOUT,
            };

            let err = ArrowRaftDriver::start(config, &log_path, &app_path)
                .await
                .err()
                .expect("start must refuse an inconsistent node directory");
            let msg = err.to_string();
            assert!(
                msg.contains("store consistency violation"),
                "error must name the consistency check; got: {msg}"
            );
        }

        #[test]
        fn membership_error_round_trips_every_kind() {
            let cases = [
                (
                    MembershipError::NotLeader {
                        leader_addr: Some("10.0.0.1:9000".to_string()),
                    },
                    MembershipError::NotLeader { leader_addr: None },
                ),
                (MembershipError::NoLeader, MembershipError::NoLeader),
                (MembershipError::NotMember(7), MembershipError::NotMember(7)),
                (MembershipError::LastVoter, MembershipError::LastVoter),
                (
                    MembershipError::Conflict("conflict detail".to_string()),
                    MembershipError::Conflict("conflict detail".to_string()),
                ),
                (
                    MembershipError::Timeout("timeout detail".to_string()),
                    MembershipError::Timeout("timeout detail".to_string()),
                ),
                (
                    MembershipError::InProgress("in progress detail".to_string()),
                    MembershipError::InProgress("in progress detail".to_string()),
                ),
                (
                    MembershipError::InvalidAddr("addr detail".to_string()),
                    MembershipError::InvalidAddr("addr detail".to_string()),
                ),
                (
                    MembershipError::Raft("raft detail".to_string()),
                    MembershipError::Raft("raft detail".to_string()),
                ),
                (
                    MembershipError::Transport("transport detail".to_string()),
                    MembershipError::Transport("transport detail".to_string()),
                ),
            ];
            for (sent, expected) in cases {
                let wire = sent.to_wire();
                assert_eq!(wire.kind, sent.kind());
                assert_eq!(wire.message, sent.to_string());
                assert_eq!(MembershipError::from_wire(wire, 7), expected);
            }
        }

        /// Start a driver serving on `listener`, with `peers` as its initial
        /// peer table; an empty table bootstraps a single-node cluster.
        async fn start_serving(
            node_id: u64,
            dir: &std::path::Path,
            listener: tokio::net::TcpListener,
            peers: HashMap<u64, String>,
        ) -> Node {
            start_serving_with(node_id, dir, listener, peers, |_| {}).await
        }

        /// [`start_serving`] with `tweak` applied to the driver config.
        async fn start_serving_with(
            node_id: u64,
            dir: &std::path::Path,
            listener: tokio::net::TcpListener,
            peers: HashMap<u64, String>,
            tweak: impl FnOnce(&mut ArrowRaftDriverConfig),
        ) -> Node {
            let mut config = ArrowRaftDriverConfig {
                node_id,
                listen_addr: listener.local_addr().unwrap(),
                peers,
                heartbeat_interval_ms: 30,
                election_timeout_min_ms: 100,
                election_timeout_max_ms: 200,
                snapshot_log_interval: 1_000,
                membership_change_timeout: MEMBERSHIP_CHANGE_TIMEOUT,
                removal_notice_window: NOTICE_RETRY_WINDOW,
                learner_catch_up_timeout: LEARNER_CATCH_UP_TIMEOUT,
            };
            tweak(&mut config);
            // A restart waits for the connection tasks of the previous run,
            // which hold the last references to its redb files, to finish.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            let (handle, task) = loop {
                match ArrowRaftDriver::start(
                    config.clone(),
                    dir.join("log.redb"),
                    dir.join("app.redb"),
                )
                .await
                {
                    Ok(started) => break started,
                    Err(e) if tokio::time::Instant::now() < deadline => {
                        assert!(e.to_string().contains("already open"), "{e}");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(e) => panic!("node {node_id} did not start: {e}"),
                }
            };
            let server = handle.spawn_tcp_server_with_listener(listener).unwrap();
            (handle, task, server)
        }

        /// A join that a follower received as already forwarded is answered
        /// there, not passed on to the leader a second time.
        #[tokio::test]
        async fn forwarded_join_on_follower_is_not_forwarded_again() {
            use crate::distributed::consensus::transport::request_cluster_join;

            let dir1 = TempDir::new().unwrap();
            let dir2 = TempDir::new().unwrap();
            let l1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let a1 = l1.local_addr().unwrap().to_string();
            let a2 = l2.local_addr().unwrap().to_string();
            let (h1, t1, s1) = start_serving(1, dir1.path(), l1, HashMap::new()).await;
            let (h2, t2, s2) =
                start_serving(2, dir2.path(), l2, HashMap::from([(1, a1.clone())])).await;

            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while h1.metrics().current_leader != Some(1) {
                assert!(tokio::time::Instant::now() < deadline, "node 1 never led");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            h1.join_member(2, a2.clone(), false).await.unwrap();
            while h2.metrics().current_leader != Some(1) {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "node 2 never saw leader 1"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            let result = request_cluster_join(&a2, 9, "127.0.0.1:1".to_string(), true, true).await;
            assert!(
                matches!(result, Err(MembershipError::NotLeader { .. })),
                "{result:?}"
            );
            let members = h1.membership();
            assert!(
                members
                    .voters
                    .iter()
                    .chain(members.learners.iter())
                    .all(|(id, _)| *id != 9),
                "{members:?}"
            );

            s1.abort();
            s2.abort();
            h1.shutdown().await;
            h2.shutdown().await;
            let _ = tokio::time::timeout(Duration::from_secs(3), t1).await;
            let _ = tokio::time::timeout(Duration::from_secs(3), t2).await;
        }

        fn wire_of(voters: &[u64]) -> ClusterMembershipWire {
            ClusterMembershipWire {
                voters: voters
                    .iter()
                    .map(|id| (*id, format!("127.0.0.1:{id}")))
                    .collect(),
                learners: Vec::new(),
                leader_id: Some(1),
                term: 1,
            }
        }

        fn in_progress() -> MembershipWriteError {
            use openraft::error::{ChangeMembershipError, ClientWriteError, InProgress, RaftError};
            RaftError::APIError(ClientWriteError::ChangeMembershipError(
                ChangeMembershipError::InProgress(InProgress {
                    committed: None,
                    membership_log_id: None,
                }),
            ))
        }

        /// A cluster without a leader is waited out inside one deadline,
        /// which every attempt receives.
        #[tokio::test(start_paused = true)]
        async fn leader_retry_rides_out_no_leader() {
            let attempts = std::cell::Cell::new(0u32);
            let result = change_with_leader_retry(Duration::from_secs(5), |_| {
                attempts.set(attempts.get() + 1);
                let attempt = attempts.get();
                async move {
                    if attempt < 3 {
                        Err(MembershipError::NoLeader)
                    } else {
                        Ok(wire_of(&[1]))
                    }
                }
            })
            .await;
            assert_eq!(result, Ok(wire_of(&[1])));
            assert_eq!(attempts.get(), 3);

            let start = tokio::time::Instant::now();
            let budget = Duration::from_millis(500);
            let deadlines = std::cell::RefCell::new(Vec::new());
            let result = change_with_leader_retry(budget, |give_up_at| {
                deadlines.borrow_mut().push(give_up_at);
                async { Err(MembershipError::NoLeader) }
            })
            .await;
            assert_eq!(result, Err(MembershipError::NoLeader));
            assert!(start.elapsed() <= budget, "{:?}", start.elapsed());
            let deadlines = deadlines.into_inner();
            assert!(deadlines.len() >= 2, "{deadlines:?}");
            assert!(
                deadlines.iter().all(|d| *d == start + budget),
                "{deadlines:?}"
            );
        }

        #[test]
        fn lease_expired_refusal_clears_by_itself() {
            use openraft::error::{
                ChangeMembershipError, ClientWriteError, ForwardReason, ForwardToLeader, RaftError,
                UncommittedLeaderLog,
            };
            use openraft::vote::RaftLeaderId;
            let forward = |f: ForwardToLeader<SaciTypeConfig>| -> MembershipWriteError {
                RaftError::APIError(ClientWriteError::ForwardToLeader(f))
            };
            assert!(clears_by_itself(&forward(
                ForwardToLeader::empty().with_reason(ForwardReason::LeaseExpired)
            )));
            assert!(clears_by_itself(&in_progress()));
            let uncommitted: MembershipWriteError =
                RaftError::APIError(ClientWriteError::ChangeMembershipError(
                    ChangeMembershipError::UncommittedLeaderLog(UncommittedLeaderLog {
                        committed: None,
                        leader_log_id: openraft::LogId::new(
                            openraft::impls::leader_id_adv::LeaderId::new(1u64, 1u64),
                            1,
                        ),
                    }),
                ));
            assert!(clears_by_itself(&uncommitted));
            let leader = BasicNode {
                addr: "127.0.0.1:2".to_string(),
            };
            assert!(!clears_by_itself(&forward(
                ForwardToLeader::new(2, leader).with_reason(ForwardReason::LeaseExpired)
            )));
            assert!(!clears_by_itself(&forward(ForwardToLeader::empty())));
        }

        /// A change refused because another one is still committing is not
        /// retried past the caller's deadline, and answers a timeout.
        #[tokio::test(start_paused = true)]
        async fn retry_stops_at_the_deadline_while_refused() {
            let start = tokio::time::Instant::now();
            let give_up_at = start + Duration::from_millis(500);
            let attempts = std::cell::Cell::new(0u32);
            let result: Result<(), _> = retry_until_leader_commits(give_up_at, || {
                attempts.set(attempts.get() + 1);
                async { Err(in_progress()) }
            })
            .await;
            let now = tokio::time::Instant::now();
            assert!(now <= give_up_at, "{:?}", now - start);
            assert!(
                now + WRITE_RETRY_INTERVAL >= give_up_at,
                "{:?}",
                now - start
            );
            assert!(attempts.get() > 1);

            let dir = TempDir::new().unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (handle, task, server) =
                start_serving(1, dir.path(), listener, HashMap::new()).await;
            let error = membership_write_error(
                handle.raft(),
                None,
                "change_membership",
                result.unwrap_err(),
            );
            match error {
                MembershipError::InProgress(msg) => {
                    assert!(msg.contains("still committing"), "{msg}")
                }
                other => panic!("expected in-progress, got {other:?}"),
            }
            server.abort();
            handle.shutdown().await;
            let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
        }

        /// A change that fails after its caller stopped waiting is logged,
        /// since nobody else learns of it.
        #[cfg(feature = "tracing")]
        #[tokio::test]
        async fn background_failure_is_logged() {
            let (logs, _guard) = crate::distributed::exchange::LogCapture::install();
            let change = tokio::spawn(async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                Err(MembershipError::Raft(
                    "change_membership: refused".to_string(),
                ))
            });
            let timeout = Duration::from_millis(20);
            let result = await_membership_change(
                timeout,
                tokio::time::Instant::now() + timeout,
                7,
                "leave",
                change,
            )
            .await;
            match result {
                Err(MembershipError::Timeout(msg)) => assert!(msg.contains("20ms"), "{msg}"),
                other => panic!("expected a timeout, got {other:?}"),
            }

            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            let line = loop {
                if let Some(line) = logs
                    .cluster_lines("ERROR")
                    .into_iter()
                    .find(|l| l.contains("after its caller timed out"))
                {
                    break line;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the late failure was never logged"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            assert!(line.contains("refused"), "{line}");
            assert!(line.contains("leave"), "{line}");
        }

        /// A change whose caller was dropped, not timed out, still has its
        /// failure logged.
        #[cfg(feature = "tracing")]
        #[tokio::test]
        async fn background_failure_is_logged_when_the_caller_is_dropped() {
            let (logs, _guard) = crate::distributed::exchange::LogCapture::install();
            let change = tokio::spawn(async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                Err(MembershipError::Raft("add_learner: refused".to_string()))
            });
            let wait = Duration::from_secs(10);
            let caller = await_membership_change(
                wait,
                tokio::time::Instant::now() + wait,
                7,
                "join",
                change,
            );
            assert!(
                tokio::time::timeout(Duration::from_millis(20), caller)
                    .await
                    .is_err()
            );
            wait_until("the dropped caller's failure was never logged", || {
                logs.cluster_lines("ERROR")
                    .iter()
                    .any(|l| l.contains("after its caller timed out") && l.contains("join"))
            })
            .await;
        }

        /// Node 1 leading a cluster of one, with `tweak` on its config.
        async fn lone_leader(
            dir: &std::path::Path,
            tweak: impl FnOnce(&mut ArrowRaftDriverConfig),
        ) -> Node {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let node = start_serving_with(1, dir, listener, HashMap::new(), tweak).await;
            wait_until("node 1 never led", || {
                node.0.metrics().current_leader == Some(1)
            })
            .await;
            node
        }

        /// A voter join of a learner nothing can reach gives up once the
        /// catch-up window passes, logs that once, and leaves a learner;
        /// re-sent joins wait for the running promotion instead of starting
        /// another.
        #[cfg(feature = "tracing")]
        #[tokio::test]
        async fn voter_join_of_an_unreachable_learner_gives_up() {
            let (logs, _guard) = crate::distributed::exchange::LogCapture::install();
            let dir = TempDir::new().unwrap();
            let n1 = lone_leader(dir.path(), |c| {
                c.membership_change_timeout = Duration::from_millis(300);
                c.learner_catch_up_timeout = Duration::from_secs(1);
            })
            .await;
            for attempt in 0..3 {
                let result = n1.0.join_member(9, "127.0.0.1:1", true).await;
                assert!(
                    matches!(result, Err(MembershipError::Timeout(_))),
                    "attempt {attempt}: {result:?}"
                );
            }
            let gave_up = || {
                logs.cluster_lines("ERROR")
                    .iter()
                    .filter(|l| l.contains("did not catch up"))
                    .count()
            };
            wait_until("the catch-up failure was never logged", || gave_up() >= 1).await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(gave_up(), 1, "{:?}", logs.cluster_lines("ERROR"));
            let members = n1.0.membership();
            assert!(
                members.learners.iter().any(|(id, _)| *id == 9),
                "{members:?}"
            );
            assert!(members.voters.iter().all(|(id, _)| *id != 9), "{members:?}");
            stop(n1).await;
        }

        /// Two joins naming one address are checked one after the other,
        /// so only one is admitted.
        #[tokio::test]
        async fn concurrent_joins_for_one_address_admit_one() {
            let dir = TempDir::new().unwrap();
            let n1 = lone_leader(dir.path(), |_| {}).await;
            let (a, b) = tokio::join!(
                n1.0.join_member(4, "127.0.0.1:4", false),
                n1.0.join_member(5, "127.0.0.1:4", false)
            );
            let results = [a, b];
            assert_eq!(
                results.iter().filter(|r| r.is_ok()).count(),
                1,
                "{results:?}"
            );
            assert!(
                results.iter().any(|r| matches!(
                    r,
                    Err(MembershipError::Conflict(m)) if m.contains("is already node")
                )),
                "{results:?}"
            );
            stop(n1).await;
        }

        /// The removed-id read waits on a blocking thread, not a runtime
        /// worker, while the state machine holds the database.
        #[tokio::test(flavor = "current_thread")]
        async fn join_precondition_does_not_block_on_app_db() {
            let dir = TempDir::new().unwrap();
            let n1 = lone_leader(dir.path(), |_| {}).await;
            let db = Arc::clone(n1.0.app_db());
            let (locked_tx, locked_rx) = std::sync::mpsc::channel();
            let holder = std::thread::spawn(move || {
                let _held = db.lock().unwrap();
                locked_tx.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(300));
            });
            locked_rx.recv().unwrap();
            let timed = async {
                let start = std::time::Instant::now();
                tokio::time::sleep(Duration::from_millis(20)).await;
                start.elapsed()
            };
            let (_, slept) = tokio::join!(n1.0.join_member(9, "127.0.0.1:9", false), timed);
            assert!(slept < Duration::from_millis(150), "{slept:?}");
            holder.join().unwrap();
            stop(n1).await;
        }

        /// A repeated join whose address differs only in case is a repeat of
        /// the first, not a conflict.
        #[tokio::test]
        async fn repeated_join_matches_the_addr_without_case() {
            let dir = TempDir::new().unwrap();
            let n1 = lone_leader(dir.path(), |_| {}).await;
            n1.0.join_member(2, "node-2:9000", false).await.unwrap();
            let again = n1.0.join_member(2, "Node-2:9000", false).await;
            assert!(again.is_ok(), "{again:?}");
            stop(n1).await;
        }

        #[tokio::test]
        async fn join_with_an_unspecified_addr_is_refused() {
            let dir = TempDir::new().unwrap();
            let n1 = lone_leader(dir.path(), |_| {}).await;
            let result = n1.0.join_member(9, "0.0.0.0:9000", false).await;
            assert!(
                matches!(result, Err(MembershipError::InvalidAddr(_))),
                "{result:?}"
            );
            stop(n1).await;
        }

        #[tokio::test]
        async fn start_refuses_a_membership_timeout_over_the_forward_read_timeout() {
            let dir = TempDir::new().unwrap();
            let config = ArrowRaftDriverConfig {
                membership_change_timeout: Duration::from_secs(35),
                ..ArrowRaftDriverConfig::default()
            };
            let Err(e) = ArrowRaftDriver::start(
                config,
                dir.path().join("log.redb"),
                dir.path().join("app.redb"),
            )
            .await
            else {
                panic!("a 35 s membership timeout was accepted");
            };
            assert!(e.to_string().contains("must be below"), "{e}");
        }

        type Node = (
            ArrowRaftDriverHandle,
            tokio::task::JoinHandle<SaciResult<()>>,
            tokio::task::JoinHandle<std::io::Result<()>>,
        );

        async fn stop(node: Node) {
            let (handle, task, server) = node;
            server.abort();
            handle.shutdown().await;
            let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
        }

        async fn wait_until(what: &str, mut holds: impl FnMut() -> bool) {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while !holds() {
                assert!(tokio::time::Instant::now() < deadline, "{what}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }

        /// Node 1 leading two voters while node 2 is stopped, for longer
        /// than node 1's quorum lease (`election_timeout_max_ms`, 200 ms).
        /// Answers node 1, the directories, node 2's address and its peers.
        async fn leader_with_lapsed_lease() -> (Node, TempDir, TempDir, String, HashMap<u64, String>)
        {
            let dir1 = TempDir::new().unwrap();
            let dir2 = TempDir::new().unwrap();
            let l1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let a1 = l1.local_addr().unwrap().to_string();
            let a2 = l2.local_addr().unwrap().to_string();
            let n1 = start_serving(1, dir1.path(), l1, HashMap::new()).await;
            wait_until("node 1 never led", || {
                n1.0.metrics().current_leader == Some(1)
            })
            .await;
            let peers2 = HashMap::from([(1, a1)]);
            let n2 = start_serving(2, dir2.path(), l2, peers2.clone()).await;
            n1.0.join_member(2, a2.clone(), true).await.unwrap();
            stop(n2).await;
            tokio::time::sleep(Duration::from_millis(600)).await;
            assert_eq!(
                n1.0.metrics().current_leader,
                Some(1),
                "a leader keeps its office without a quorum"
            );
            (n1, dir1, dir2, a2, peers2)
        }

        /// Restart node 2 from `dir` on `addr` after `delay`.
        fn restart_node_2(
            delay: Duration,
            dir: std::path::PathBuf,
            addr: String,
            peers: HashMap<u64, String>,
        ) -> tokio::task::JoinHandle<Node> {
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
                start_serving(2, &dir, listener, peers).await
            })
        }

        /// A proposal to a leader whose quorum lease lapsed commits once the
        /// quorum is back, instead of answering that no leader is known.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn write_command_retries_a_lapsed_lease() {
            let (n1, _dir1, dir2, a2, peers2) = leader_with_lapsed_lease().await;
            let restart = restart_node_2(
                Duration::from_millis(500),
                dir2.path().to_path_buf(),
                a2,
                peers2,
            );
            let response =
                n1.0.propose(SmConsensusCommand::MemberRemoved { node_id: 99 })
                    .await;
            assert!(
                matches!(response, Ok(ConsensusResponse::MemberRemoved { .. })),
                "{response:?}"
            );
            stop(restart.await.unwrap()).await;
            stop(n1).await;
        }

        /// A write refused by a leader that stepped down mid-wait, before it
        /// knows the new leader, is asked again; a refusal naming no leader
        /// with no lapse before it is not, and a named leader is a forward.
        #[test]
        fn refused_writes_retry_through_a_stepped_down_leader() {
            use openraft::error::{ForwardReason, ForwardToLeader};
            let refusal = |leader_id, reason| ForwardToLeader::<SaciTypeConfig> {
                leader_id,
                leader_node: None,
                reason,
            };
            let mut lapsed = false;
            assert!(
                !retry_refused_write(&refusal(None, ForwardReason::NotLeader), &mut lapsed),
                "no leader known, no lapse seen: the caller backs off"
            );
            assert!(!lapsed);
            assert!(retry_refused_write(
                &refusal(None, ForwardReason::LeaseExpired),
                &mut lapsed
            ));
            assert!(lapsed);
            assert!(
                retry_refused_write(&refusal(None, ForwardReason::NotLeader), &mut lapsed),
                "stepped down after a lapse, new leader not yet known"
            );
            assert!(
                !retry_refused_write(&refusal(Some(2), ForwardReason::NotLeader), &mut lapsed),
                "a named leader is forwarded to"
            );
        }

        /// A proposal whose caller gave up before it committed is dropped,
        /// not committed once the quorum comes back.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn abandoned_proposal_is_not_committed() {
            let (n1, _dir1, dir2, a2, peers2) = leader_with_lapsed_lease().await;
            let abandoned = tokio::time::timeout(
                Duration::from_millis(200),
                n1.0.propose(SmConsensusCommand::MemberRemoved { node_id: 98 }),
            )
            .await;
            assert!(abandoned.is_err(), "{abandoned:?}");
            let restart = restart_node_2(
                Duration::from_millis(500),
                dir2.path().to_path_buf(),
                a2,
                peers2,
            );
            let response =
                n1.0.propose(SmConsensusCommand::MemberRemoved { node_id: 99 })
                    .await;
            assert!(response.is_ok(), "{response:?}");
            let removed = {
                let db = n1.0.app_db().lock().unwrap();
                crate::distributed::consensus::state_machine::read_removed_members(&db).unwrap()
            };
            assert_eq!(removed, std::collections::BTreeSet::from([99]));
            stop(restart.await.unwrap()).await;
            stop(n1).await;
        }

        /// A membership change on a leader whose quorum lease lapsed waits
        /// for the quorum to come back inside the caller's deadline.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn membership_change_waits_out_a_lapsed_lease() {
            let (n1, _dir1, dir2, a2, peers2) = leader_with_lapsed_lease().await;
            let dir3 = TempDir::new().unwrap();
            let l3 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let a3 = l3.local_addr().unwrap().to_string();
            let n3 = start_serving(3, dir3.path(), l3, peers2.clone()).await;
            let restart = restart_node_2(
                Duration::from_millis(500),
                dir2.path().to_path_buf(),
                a2,
                peers2,
            );
            let result = n1.0.join_member(3, a3, false).await;
            assert!(
                result
                    .as_ref()
                    .is_ok_and(|w| w.learners.iter().any(|(id, _)| *id == 3)),
                "{result:?}"
            );
            stop(restart.await.unwrap()).await;
            stop(n3).await;
            stop(n1).await;
        }

        /// Serve `MembershipNotice` envelopes on a fresh port, counting each
        /// one; the first `refuse` attempts answer an error, later ones `Ack`.
        /// Returns the address and the attempt counter.
        async fn notice_server(refuse: usize) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
            use crate::distributed::consensus::transport::{RpcEnvelope, RpcResponse};
            use std::sync::atomic::AtomicUsize;
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let seen = Arc::new(AtomicUsize::new(0));
            let counter = Arc::clone(&seen);
            tokio::spawn(async move {
                while let Ok((mut stream, _)) = listener.accept().await {
                    let counter = Arc::clone(&counter);
                    tokio::spawn(async move {
                        loop {
                            let mut len = [0u8; 4];
                            if stream.read_exact(&mut len).await.is_err() {
                                return;
                            }
                            let mut raw = vec![0u8; u32::from_be_bytes(len) as usize];
                            if stream.read_exact(&mut raw).await.is_err() {
                                return;
                            }
                            let reply = match serde_json::from_slice(&raw).unwrap() {
                                RpcEnvelope::MembershipNotice {
                                    removed_node_id: 7, ..
                                } => {
                                    let n = counter.fetch_add(1, Ordering::SeqCst);
                                    if n < refuse {
                                        RpcResponse::Error("not yet".into())
                                    } else {
                                        RpcResponse::Ack
                                    }
                                }
                                _ => RpcResponse::Error("unexpected envelope".into()),
                            };
                            let bytes = serde_json::to_vec(&reply).unwrap();
                            let frame_len = u32::try_from(bytes.len()).unwrap().to_be_bytes();
                            if stream.write_all(&frame_len).await.is_err()
                                || stream.write_all(&bytes).await.is_err()
                            {
                                return;
                            }
                        }
                    });
                }
            });
            (addr, seen)
        }

        fn notice_wire() -> ClusterMembershipWire {
            ClusterMembershipWire {
                voters: vec![(1, "127.0.0.1:1".into())],
                learners: vec![],
                leader_id: Some(1),
                term: 2,
            }
        }

        /// A notice nobody acknowledges is retried with backoff and dropped
        /// once the next pause would pass its window.
        #[tokio::test]
        async fn removal_notice_gives_up_after_its_window() {
            let (addr, seen) = notice_server(usize::MAX).await;
            // Attempts at 0 ms and 250 ms; the next pause (500 ms) would end
            // past the 600 ms window, so the task stops after two.
            spawn_removal_notice(addr, 7, notice_wire(), Duration::from_millis(600));
            tokio::time::sleep(Duration::from_millis(1_500)).await;
            assert_eq!(seen.load(Ordering::SeqCst), 2);
            tokio::time::sleep(Duration::from_millis(1_000)).await;
            assert_eq!(seen.load(Ordering::SeqCst), 2, "the notice kept retrying");
        }

        /// A notice the removed node acknowledges stops at that answer.
        #[tokio::test]
        async fn removal_notice_reaches_a_live_node() {
            let (addr, seen) = notice_server(1).await;
            spawn_removal_notice(addr, 7, notice_wire(), Duration::from_secs(10));
            tokio::time::sleep(Duration::from_millis(1_000)).await;
            assert_eq!(seen.load(Ordering::SeqCst), 2, "refused once, then acked");
            tokio::time::sleep(Duration::from_millis(1_000)).await;
            assert_eq!(
                seen.load(Ordering::SeqCst),
                2,
                "an acked notice was re-sent"
            );
        }
    }
}

#[cfg(all(feature = "distributed-raft", feature = "service"))]
pub(crate) use raft_impl::voter_partition;
#[cfg(feature = "distributed-raft")]
pub use raft_impl::{
    ArrowRaftDriver, ArrowRaftDriverConfig, ArrowRaftDriverHandle, ArrowSaciRaft, MembershipError,
};
