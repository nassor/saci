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
    use std::sync::{Arc, RwLock};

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
        ClusterMembershipWire, TcpNetworkFactory, request_cluster_join, request_cluster_leave,
    };
    use crate::distributed::consensus::types::{
        ConsensusCommand as SmConsensusCommand, ConsensusResponse, SaciTypeConfig,
    };
    use crate::distributed::exchange::ExchangeRouter;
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
        /// silently. This openraft version reads the threshold only in the
        /// blocking wait of `add_learner`, which this driver does not call, so
        /// the derivation keeps the pair coherent for whenever a join path
        /// does.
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
        /// Direct peer-to-peer Arrow batch shuffle router for this node.
        exchange_router: Arc<ExchangeRouter>,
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
        #[must_use]
        pub fn shared_peers(&self) -> Arc<RwLock<HashMap<u64, String>>> {
            Arc::clone(&self.shared_peers)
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
                .spawn_with_listener(listener))
        }

        /// Snapshot the live Raft membership configuration.
        #[must_use]
        pub fn membership(&self) -> ClusterMembershipWire {
            snapshot_membership(&self.raft)
        }

        /// Synchronize [`ExchangeRouter`] members and `shared_peers` from the
        /// live Raft membership configuration.
        pub fn sync_exchange_members(&self) {
            let wire = self.membership();
            sync_membership_caches(&wire, Some(&self.shared_peers), Some(&self.exchange_router));
        }

        /// Synchronize [`ExchangeRouter`] members and `shared_peers` from an
        /// explicit [`ClusterMembershipWire`] snapshot returned by a remote join/leave RPC.
        pub fn apply_membership_wire(&self, wire: &ClusterMembershipWire) {
            sync_membership_caches(wire, Some(&self.shared_peers), Some(&self.exchange_router));
        }

        /// Compute this node's [`KeyPartition`] ordinal and width from active
        /// sorted voter IDs in the live Raft membership configuration.
        #[must_use]
        pub fn key_partition(&self) -> KeyPartition {
            let wire = self.membership();
            let mut voter_ids: Vec<u64> = wire.voters.iter().map(|(id, _)| *id).collect();
            voter_ids.sort_unstable();
            voter_ids.dedup();
            if voter_ids.is_empty() {
                return KeyPartition::new(0, 1);
            }
            let num_instances = voter_ids.len() as u32;
            let ordinal = voter_ids
                .iter()
                .position(|&id| id == self.node_id)
                .unwrap_or(0) as u32;
            KeyPartition::new(ordinal, num_instances)
        }

        /// Add (or upgrade) a peer in Raft cluster membership, forwarding the
        /// request to the leader if this node is a follower.
        pub async fn join_member(
            &self,
            node_id: u64,
            addr: impl Into<String>,
            voter: bool,
        ) -> SaciResult<ClusterMembershipWire> {
            let addr = addr.into();
            self.shared_peers
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(node_id, addr.clone());

            match apply_local_join_inner(
                &self.raft,
                Some(&self.shared_peers),
                Some(&self.exchange_router),
                node_id,
                addr.clone(),
                voter,
            )
            .await
            {
                Ok(wire) => Ok(wire),
                Err(JoinLeaveError::ForwardToLeader(leader_addr)) => {
                    let target = leader_addr.or_else(|| self.resolve_leader_addr());
                    let Some(leader_addr) = target else {
                        return Err(SaciError::generic(
                            "join_member: follower has no known leader address",
                        ));
                    };
                    let wire = request_cluster_join(&leader_addr, node_id, addr, voter).await?;
                    sync_membership_caches(
                        &wire,
                        Some(&self.shared_peers),
                        Some(&self.exchange_router),
                    );
                    Ok(wire)
                }
                Err(JoinLeaveError::Fatal(msg)) => {
                    Err(SaciError::generic(format!("join_member: {msg}")))
                }
            }
        }

        /// Remove a peer from Raft cluster membership, forwarding the request
        /// to the leader if this node is a follower.
        pub async fn remove_member(&self, node_id: u64) -> SaciResult<ClusterMembershipWire> {
            match apply_local_leave_inner(
                &self.raft,
                Some(&self.shared_peers),
                Some(&self.exchange_router),
                node_id,
            )
            .await
            {
                Ok(wire) => Ok(wire),
                Err(JoinLeaveError::ForwardToLeader(leader_addr)) => {
                    let target = leader_addr.or_else(|| self.resolve_leader_addr());
                    let Some(leader_addr) = target else {
                        return Err(SaciError::generic(
                            "remove_member: follower has no known leader address",
                        ));
                    };
                    let wire = request_cluster_leave(&leader_addr, node_id).await?;
                    sync_membership_caches(
                        &wire,
                        Some(&self.shared_peers),
                        Some(&self.exchange_router),
                    );
                    Ok(wire)
                }
                Err(JoinLeaveError::Fatal(msg)) => {
                    Err(SaciError::generic(format!("remove_member: {msg}")))
                }
            }
        }

        fn resolve_leader_addr(&self) -> Option<String> {
            let wire = self.membership();
            let leader_id = wire.leader_id?;
            if let Some(addr) = self
                .shared_peers
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&leader_id)
                .cloned()
            {
                return Some(addr);
            }
            wire.voters
                .iter()
                .chain(wire.learners.iter())
                .find(|(id, _)| *id == leader_id)
                .map(|(_, addr)| addr.clone())
                .filter(|a| !a.is_empty())
        }

        /// Bootstrap the Raft cluster with the given initial membership.
        ///
        /// This is a no-op if the cluster is already initialised
        /// (`NotAllowed` error is swallowed).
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
                    guard.insert(*id, node.addr.clone());
                    btree_members.insert(*id, node.addr.clone());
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

            let raft_config = Arc::new(
                config
                    .raft_config()
                    .validate()
                    .map_err(|e| SaciError::configuration(format!("openraft config: {e}")))?,
            );

            let mut log_store = ArrowRedbLogStore::open(&log_db_path)?;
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
            };

            let raft_clone = raft.clone();
            let peers_for_loop = Arc::clone(&shared_peers);
            let join = tokio::spawn(async move {
                run_loop(raft_clone, peers_for_loop, proposal_rx, shutdown_rx).await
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

    pub(crate) fn sync_membership_caches(
        wire: &ClusterMembershipWire,
        shared_peers: Option<&Arc<RwLock<HashMap<u64, String>>>>,
        exchange_router: Option<&Arc<ExchangeRouter>>,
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
            let mut guard = peers
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.retain(|id, _| active_ids.contains(id));
            for (id, addr) in wire.voters.iter().chain(wire.learners.iter()) {
                if !addr.is_empty() {
                    guard.insert(*id, addr.clone());
                }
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
                if !addr.is_empty() {
                    btree.insert(*id, addr.clone());
                } else if let Some(cached) = peers_guard.as_ref().and_then(|g| g.get(id)) {
                    btree.insert(*id, cached.clone());
                }
            }
            if !btree.is_empty() {
                router.set_members(btree);
            }
        }
    }

    enum JoinLeaveError {
        ForwardToLeader(Option<String>),
        Fatal(String),
    }

    async fn apply_local_join_inner(
        raft: &ArrowSaciRaft,
        shared_peers: Option<&Arc<RwLock<HashMap<u64, String>>>>,
        exchange_router: Option<&Arc<ExchangeRouter>>,
        node_id: u64,
        addr: String,
        voter: bool,
    ) -> Result<ClusterMembershipWire, JoinLeaveError> {
        use openraft::error::{ClientWriteError, RaftError};

        if let Some(peers) = shared_peers {
            peers
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(node_id, addr.clone());
        }

        match raft
            .add_learner(node_id, BasicNode { addr: addr.clone() }, true)
            .await
        {
            Ok(_) => {}
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) => {
                let leader_addr = fwd.leader_id.and_then(|id| {
                    shared_peers
                        .and_then(|p| {
                            p.read()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .get(&id)
                                .cloned()
                        })
                        .or_else(|| fwd.leader_node.as_ref().map(|n| n.addr.clone()))
                });
                return Err(JoinLeaveError::ForwardToLeader(leader_addr));
            }
            Err(e) => return Err(JoinLeaveError::Fatal(format!("add_learner: {e}"))),
        }

        if voter {
            let mut ids = BTreeSet::new();
            ids.insert(node_id);
            match raft
                .change_membership(ChangeMembers::AddVoterIds(ids), false)
                .await
            {
                Ok(_) => {}
                Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) => {
                    let leader_addr = fwd.leader_id.and_then(|id| {
                        shared_peers
                            .and_then(|p| {
                                p.read()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .get(&id)
                                    .cloned()
                            })
                            .or_else(|| fwd.leader_node.as_ref().map(|n| n.addr.clone()))
                    });
                    return Err(JoinLeaveError::ForwardToLeader(leader_addr));
                }
                Err(e) => return Err(JoinLeaveError::Fatal(format!("change_membership: {e}"))),
            }
        }

        let wire = snapshot_membership(raft);
        sync_membership_caches(&wire, shared_peers, exchange_router);
        Ok(wire)
    }

    async fn apply_local_leave_inner(
        raft: &ArrowSaciRaft,
        shared_peers: Option<&Arc<RwLock<HashMap<u64, String>>>>,
        exchange_router: Option<&Arc<ExchangeRouter>>,
        node_id: u64,
    ) -> Result<ClusterMembershipWire, JoinLeaveError> {
        use openraft::async_runtime::WatchReceiver;
        use openraft::error::{ClientWriteError, RaftError};

        // Check leadership before inspecting local voter/learner tables: a
        // follower whose local metrics lag a recent join would otherwise see
        // `is_voter || is_learner == false` and skip forwarding to the leader.
        let m = raft.metrics().borrow_watched().clone();
        if m.state != openraft::ServerState::Leader {
            let leader_addr = m.current_leader.and_then(|id| {
                shared_peers
                    .and_then(|p| {
                        p.read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .get(&id)
                            .cloned()
                    })
                    .or_else(|| {
                        m.membership_config
                            .membership()
                            .get_node(&id)
                            .map(|n| n.addr.clone())
                    })
            });
            return Err(JoinLeaveError::ForwardToLeader(leader_addr));
        }

        let current = snapshot_membership(raft);
        let is_voter = current.voters.iter().any(|(id, _)| *id == node_id);
        let is_learner = current.learners.iter().any(|(id, _)| *id == node_id);

        if !is_voter && !is_learner {
            return Err(JoinLeaveError::Fatal(format!(
                "node {node_id} is not a member of the cluster"
            )));
        }

        if is_voter && current.voters.len() <= 1 {
            return Err(JoinLeaveError::Fatal(
                "cannot remove the last remaining voter from the cluster".to_string(),
            ));
        }

        let mut ids = BTreeSet::new();
        ids.insert(node_id);
        let change = if is_voter {
            ChangeMembers::RemoveVoters(ids)
        } else {
            ChangeMembers::RemoveNodes(ids)
        };
        match raft.change_membership(change, false).await {
            Ok(_) => {}
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) => {
                let leader_addr = fwd.leader_id.and_then(|id| {
                    shared_peers
                        .and_then(|p| {
                            p.read()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .get(&id)
                                .cloned()
                        })
                        .or_else(|| fwd.leader_node.as_ref().map(|n| n.addr.clone()))
                });
                return Err(JoinLeaveError::ForwardToLeader(leader_addr));
            }
            Err(e) => return Err(JoinLeaveError::Fatal(format!("remove_member: {e}"))),
        }

        let wire = snapshot_membership(raft);
        sync_membership_caches(&wire, shared_peers, exchange_router);
        Ok(wire)
    }

    pub(crate) async fn apply_local_join(
        raft: &ArrowSaciRaft,
        shared_peers: Option<&Arc<RwLock<HashMap<u64, String>>>>,
        exchange_router: Option<&Arc<ExchangeRouter>>,
        node_id: u64,
        addr: String,
        voter: bool,
    ) -> Result<ClusterMembershipWire, String> {
        apply_local_join_inner(raft, shared_peers, exchange_router, node_id, addr, voter)
            .await
            .map_err(|e| match e {
                JoinLeaveError::ForwardToLeader(_) => "not leader".to_string(),
                JoinLeaveError::Fatal(msg) => msg,
            })
    }

    pub(crate) async fn apply_local_leave(
        raft: &ArrowSaciRaft,
        shared_peers: Option<&Arc<RwLock<HashMap<u64, String>>>>,
        exchange_router: Option<&Arc<ExchangeRouter>>,
        node_id: u64,
    ) -> Result<ClusterMembershipWire, String> {
        apply_local_leave_inner(raft, shared_peers, exchange_router, node_id)
            .await
            .map_err(|e| match e {
                JoinLeaveError::ForwardToLeader(_) => "not leader".to_string(),
                JoinLeaveError::Fatal(msg) => msg,
            })
    }

    async fn run_loop(
        raft: ArrowSaciRaft,
        peers: Arc<RwLock<HashMap<u64, String>>>,
        mut proposal_rx: mpsc::Receiver<(
            SmConsensusCommand,
            oneshot::Sender<SaciResult<ConsensusResponse>>,
        )>,
        mut shutdown_rx: oneshot::Receiver<()>,
    ) -> SaciResult<()> {
        loop {
            tokio::select! {
                proposal_opt = proposal_rx.recv() => {
                    match proposal_opt {
                        Some((cmd, reply_tx)) => {
                            let result = write_command(&raft, &peers, cmd).await;
                            let _ = reply_tx.send(result);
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
        Ok(())
    }

    async fn write_command(
        raft: &ArrowSaciRaft,
        peers: &Arc<RwLock<HashMap<u64, String>>>,
        cmd: SmConsensusCommand,
    ) -> SaciResult<ConsensusResponse> {
        // `D = ConsensusCommand`, `R = ConsensusResponse` on `SaciTypeConfig`.
        // The state machine returns a `ConsensusResponse` via the responder.
        use openraft::error::{ClientWriteError, RaftError};
        match raft.client_write(cmd.clone()).await {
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
    }
}

#[cfg(feature = "distributed-raft")]
pub use raft_impl::{ArrowRaftDriver, ArrowRaftDriverConfig, ArrowRaftDriverHandle, ArrowSaciRaft};
