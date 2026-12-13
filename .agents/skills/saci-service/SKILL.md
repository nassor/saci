---
name: saci-service
description: Use when changing, operating, testing or documenting the saci-service host or its dashboard: crates/saci/src/service/ (config, builder, runners, lifecycle, flow control, self-healing, HTTP control plane, logging and sampling, the CLI in service/cli.rs), src/distributed/ (runner, checkpoints, Raft consensus, redb stores), src/metrics.rs, src/inspector/, the saci-service binary, src/inspector_wire.rs, the saci `service`/`server` features, or the crates/saci-service-ui Leptos dashboard and its committed bundle.
---

# SACI service and dashboard

## Layout

- The host is part of the one `saci` crate (`crates/saci`), behind features: `src/service/`,
  `src/distributed/`, `src/inspector/`, `src/metrics.rs`, `src/descriptor.rs`, `src/wasm_host/`
  and `src/plugin_host/`. It carries wasmtime, distributed/Raft, the HTTP control plane, config
  loading and the factory `Registry`. Connectors and codecs are sibling modules
  (`connector::<name>`, `codec::<format>`), each behind its own feature.
- The `saci-service` binary: `src/bin/saci-service/main.rs` holds the optional mimalloc
  `#[global_allocator]` and `fn main() -> ExitCode { saci::service::cli::main() }`. The CLI lives in
  the library: `src/service/cli.rs` (the `Cli` parser, `main`, `main_with`) and
  `src/service/cli/commands/{serve,validate,status,cluster,backfill}.rs`. `cli/commands/serve.rs` loads the
  config, checks capabilities, applies the flag overrides and hands off to `saci::service::serve`.
  `main_with(|builder| ...)` hands
  the `ServiceBuilder` that `serve` and `validate` use to the caller after the built-in factories
  are registered, so a custom server registers its own `Connector` there.
  `required-features = ["service"]` on the `[[bin]]` keeps a build without `service` from
  compiling it.
- `saci-service-ui`: the `/ui` live dashboard. CSR Leptos, wasm32-unknown-unknown only, so **not**
  a workspace member. Its committed bundle lives at `crates/saci/assets/ui/`, rebuilt by
  `cargo xtask ui`.
- `src/inspector_wire.rs` (`saci::inspector_wire`, feature `metrics`): the inspector's JSON
  contract, `Topology`, `Snapshot`, `SpanRecord` and friends, the lifecycle plane's
  `WorkflowRunState`, `WorkflowStatus` (with `BackfillStatus` while a backfill runs),
  `ServiceLifecycleReport`, `BackfillRequest`,
  `BackfillReport`, `CursorSnapshot`, `WorkflowCursorsReport`, `CursorResetRequest`,
  `CursorResetReport` (both reports carry `seeks: Vec<SourceSeek>` with a `SeekState` of `pending`,
  `rewound` or `unsupported`), and `ReloadReport`, plus the dead letter queue's
  `DlqSummary`, `DlqGroup`, `DlqTrigger`, `DlqReplayReport` and `DlqReplayRequest`, and the cluster
  control plane's `ClusterMemberWire`, `ClusterMembersResponse`, `ClusterJoinRequest`,
  `ClusterLeaveRequest`, `ClusterRebalanceRequest` and `ClusterMutationResponse`. serde only, so
  both the host and the browser can compile it: `saci-service-ui` includes the file by
  `#[path = "../../saci/src/inspector_wire.rs"]` instead of depending on `saci`, which cannot
  target wasm32-unknown-unknown with the host features on.

The wasm host (`src/wasm_host/`) is documented in skill `saci-processors` and the native plugin
host (`src/plugin_host/`) in skill `saci-plugins`; connectors and codecs in their own skills.

## Features

Defined in `crates/saci/Cargo.toml` `[features]`. The library default is `engine` only. The
**`server`** bundle is `mimalloc`, `service`, `crypto`, `wasm-host`, `windows`, `parquet-checkpoint`,
`connector-channel`, `connector-file`, `connector-http`, `connector-tcp`, `connector-udp`,
`connector-peer`, `connector-redb`, and
every codec,
so `cargo install saci --features server` yields a runnable `saci-service` binary. A connector may
be in `server` only
when nothing has to be installed or already running for it to work, and it needs no extra
build toolchain: `connector-channel` is in-process, `connector-file` reads the local filesystem,
`connector-redb` reads and writes one embedded key/value file on local disk,
`connector-http` is an HTTP client with no server of its own (one GET in, one request per batch
out), `connector-tcp` and `connector-udp` are raw sockets, and `connector-peer`'s peer is
another `saci-service`.
HTTP, TCP, UDP and the peer link speak the network, and they qualify
because they are generic primitives tied to no server product. Every connector that needs a
specific broker, database, object store or OTLP endpoint running first is opt-in instead:
`connector-postgresql`, `connector-mariadb`,
`connector-nats`, `connector-s3`, `connector-kafka`, `connector-turso`, `connector-clickhouse` and
`connector-otlp`. `connector-kafka` stays
opt-in because `librdkafka-sys` builds vendored C and needs `cmake` plus a C toolchain;
`connector-turso` stays opt-in because its synced mode pulls hyper and rustls; `distributed-raft`
and `service-cluster` stay opt-in because a cluster node is a deliberate deployment choice.

- `server`, `connectors`, `codecs`: bundles. `connectors` is the seven connectors `server`
  carries; `codecs` is the five formats.
- `connector-channel`, `connector-clickhouse`, `connector-file`, `connector-http`, `connector-kafka`,
  `connector-mariadb`, `connector-nats`, `connector-otlp`, `connector-peer`, `connector-postgresql`, `connector-redb`,
  `connector-s3`, `connector-tcp`, `connector-turso`, `connector-udp`:
  one per connector module `connector::<name>`. Each implies `connector-api`. Its connector
  registers in `ServiceBuilder::new()` only when `service` is also on; without `service` the
  feature is a library module.
  `tls` is enabled by the connectors that speak rustls (`connector-http`, `connector-peer`,
  `connector-tcp`, `connector-otlp`, `connector-postgresql`) and by `codec-avro`, which takes only
  its `rustls` dependency (the registry client is a `reqwest` client that installs the `aws-lc-rs`
  provider itself and uses none of `saci::tls`'s helpers), while `connector-mariadb` and
  `connector-clickhouse` compile rustls
  directly. `crypto` enables `saci::crypto` (whole-payload and field-level AEAD) and is included
  in `server`.
  `connector-kafka`, `connector-nats` and `connector-udp` imply `codec-ndjson` and
  `connector-tcp` implies
  `codec-arrow-ipc`, so the connector feature alone is runnable. No connector resolves a
  format implicitly: a byte-carrying node names a declared `codec` node's id, and that
  node's own `format` key is what the registry resolves. `connector-file`, `connector-http`,
  `connector-redb` and `connector-s3` imply no codec, so the config picks which formats the
  binary carries. `connector-peer` implies none and resolves none, since Arrow IPC is its fixed
  wire format; its trace propagation and series compile under `trace-context` and `metrics`,
  which `service` turns on.
- `codec-arrow-ipc`, `codec-avro`, `codec-csv`, `codec-ndjson`,
  `codec-parquet`: one per `codec::<format>` module, registering its factory under its
  `format` name when `service` is also on. `codec-api` compiles the contract they share.
- `processor`, `plugin`: the authoring SDKs (skills `saci-processors`, `saci-plugins`), not hosts.
  `processor` carries the derive and attribute macros, so a processor crate needs only
  `saci` with `default-features = false, features = ["processor"]`.
- `parquet-checkpoint`: `ParquetCheckpointStore`, the archival checkpoint store (implies
  `distributed`).
- `windows`: Beam-style windowed aggregation, `saci::windows`.
- `metrics`: the OpenTelemetry instruments in `src/metrics.rs`. Pulls `dep:opentelemetry` and
  compiles `src/inspector_wire.rs`, for the `SOURCE_ATTR`/`PROCESSOR_ATTR`/`SINK_ATTR`/`BRANCH_ATTR`/
  `WORKFLOW_ATTR` attribute keys, and stands alone: a library embedder can compile the writers
  without the HTTP control plane.
- `inspector`: the in-process telemetry in `src/inspector/`. Time-bounded ring buffers for spans,
  log events, metric samples and flow-control decisions: the first three fed by one `tracing`
  layer and one in-memory `PushMetricExporter`, the fourth written directly by the standalone and
  stream runners; read back through the JSON API in `src/service/http/inspector.rs` and the `/ui`
  dashboard. Implies `tracing` and `metrics`, and pulls `dep:tracing-subscriber` and
  `dep:opentelemetry_sdk`. `service` implies it. Not under `service/`,
  so a library embedder can capture without the axum control plane.
- `wasm-host`: wasmtime host, `saci::wasm_host`. `WasmEngine` (`WasmEngine::new() -> SaciResult`),
  `WasmPipelineRuntime` (`from_bytes(engine, name, bytes, config, timeout: Duration)`), the
  `bindgen!` host bindings. `PipelineRuntimeLoader::with_timeout(Duration)` sets the call limit
  for config-loaded nodes (default 10 s); a timeout becomes epoch ticks of 100 ms, rounded up.
- `plugin-host`: native plugin host, `saci::plugin_host`. `NativePluginRuntime` dlopens a shared
  library exporting the `saci::plugin_abi` C ABI (`crates/saci/include/saci_plugin.h`), validates
  its manifest, and runs each batch through its `run_batch` slot.
- `distributed`: `PartitionSource`, `CheckpointStore`, `DistributedRunner`, `CheckpointStrategy`,
  plus `RedbSharedStore`, which serves both traits over a local redb file. This is the feature
  that pulls `dep:redb`, so `RedbSharedStore::single_node` is a working store with no consensus
  at all, which is what makes the two `distributed_*` examples runnable without a cluster.
- `distributed-raft`: the openraft node that replicates the application state:
  `ArrowRedbLogStore` (the raft log in its own redb file), `ArrowRedbStateMachine` (the
  application tables in `cluster-app.redb`), the driver, and the request/response TCP peer
  transport. `RedbSharedStore::multi_node` proposes every mutation through it (implies
  `distributed` and `windows`: `windows` adds no dependency, and every replica of the state
  machine must decode `WindowAccumulator` shards whatever else the build carries).
  `cargo clippy -q -p saci --no-default-features --features service-cluster --all-targets -- -D warnings`
  (CI step `Clippy, service-cluster alone`) holds the narrowest cluster build.
- `service`: KDL configuration through `config`, the factory `Registry`, the axum HTTP control
  plane, the standalone runner, the CLI and the `saci-service` binary (implies `connector-api`,
  `distributed`, `parquet-checkpoint`, `tracing`, `metrics`, `inspector`, `trace-context`). Also
  pulls `opentelemetry-otlp` and `tracing-opentelemetry` for OTLP span export, `dep:postcard` for
  the source cursors `RedbStateClient` persists, and compiles `codec::arrow_ipc`, which the
  dead letter queue names directly to encode a refused batch. `codec-arrow-ipc` still owns
  the registration that lets a config name the format.
  It does **not** imply `distributed-raft`.
- `service-cluster`: cluster/Raft mode on top of `service` (implies `service`, `distributed-raft`).
  A cluster node keeps its state under `node.data_dir`, so a cluster binary needs no other
  feature: `--features service-cluster`.
- `all`: every capability this crate carries, including all eight opt-in connectors, the native
  plugin host and a Raft cluster node (`connector-postgresql`, `connector-mariadb`, `connector-nats`, `connector-s3`,
  `connector-kafka`, `connector-turso`, `connector-clickhouse`, `connector-otlp`, `plugin-host`,
  `service-cluster`, on top of `server`, `connectors`, `codecs`, `engine`, `windows`,
  `processor` and `plugin`). Excludes `conformance`: that feature turns on `arrow-ipc/lz4` so the corpus generator
  can write a compressed record batch, which the wire format otherwise rejects, so it is the
  corpus generator's own switch rather than a capability of the service.

A custom server is a binary crate depending on `saci` with `default-features = false` and
the features it needs (`service`, the `connector-*` and `codec-*` it carries), whose
`main.rs` is `fn main() -> std::process::ExitCode { saci::service::cli::main() }`. To add a connector of its own it calls
`saci::service::cli::main_with(|builder| builder.connector(MyConnector))`.

`cargo xtask server` (`xtask/src/server.rs`) builds a narrowed `saci-service` from the repo:
`--connectors=`, `--codecs=` and `--processors=` (`wasm`, `plugin`) take short names,
`--features=` any other feature; `service` is always on, every name is checked against the
`[features]` table of `crates/saci/Cargo.toml` (a line scan for keys), and the release binary is
copied to `target/server/saci-service` or `--out=PATH`. `--list` prints the accepted names. A
new connector or codec feature is picked up with no change there.

## Distributed processing (`src/distributed/`)

Multi-instance batch execution with at-least-once semantics. The `distributed` feature
carries the partition and checkpoint traits and the runner code. The application state, meaning master
batches, row-range claims, checkpoints and instance heartbeats, is replicated by the SACI raft
itself and applied into each node's own redb file.

**`distributed` feature:**
- `PartitionSource`: claims, acks, and releases row-range batches across instances.
  `poison_batch(batch_id)` disqualifies a batch no runner can process; the trait default returns
  `Err(configuration("this partition source cannot poison batches"))`, so the runner logs
  `poison_batch failed; the batch stays claimable`, and `RedbSharedStore` proposes
  `ConsensusCommand::PoisonBatch` (`FulfillmentStore` in `examples/distributed_fulfillment`
  forwards to its inner store)
- `CheckpointStore`: persists Arrow IPC snapshots for crash recovery
- `DistributedRunner` and `RunnerConfig`: holds a `Box<dyn PipelineRuntime>` template. Per claimed
  batch it calls `world_factory()` for a fresh `Dataset`, takes the window accumulator and the
  runtime's opaque state blob, calls `runtime.run_batch(&mut partition_data, prior)` and takes `.state` of the `RuntimeOutput`, then
  checkpoints and acks. The template's own data, sources, and sinks are never used. Chain state
  lives in `progress: tokio::sync::Mutex<RunProgress>` (last saved state blob, last saved
  `(claim_id, accumulator batch)`, per-batch release counts, the release backoff, the batch last
  reported over the cap), locked for the whole `run_with_shutdown` call, so it survives re-entry
  after every idle pause and a dropped `run` future keeps every mutation made so far. Between
  batches the runner reads that memory, never `load_processor_state`/`load_checkpoint`: a
  follower's forwarded save returns before its own replica applies it. With no accumulator in
  memory, or an empty one, it loads its partition shard (`load_partition_shard`).
  `workflow_id()` returns the configured id
- `CheckpointStrategy`: `EveryStage`, `EveryNStages`, `None`
- `PartitionSource::load_claimed_batch(&claim) -> SaciResult<Option<RecordBatch>>`: the claimed
  row range of the master batch. `Ok(None)` means the store keeps no payload, and the runner
  runs the world-factory dataset; `Err` (missing record, undecodable bytes, a row range past the
  batch, a panicking IPC decode, which `decode_master_batch_slice` catches) makes the runner log
  `claimed batch hydration failed; releasing claim for retry` and release the claim. It never
  acks unprocessed rows.
- `RunnerConfig::max_claim_releases` (default 8; 0 behaves as 1): every release-instead-of-ack
  counts against the batch (`release_and_count`): hydration, accumulator shard load, lease
  renewal failure before or during the run, a processor error, and a stage checkpoint, processor
  state or accumulator save after the run. After the run the stage checkpoint, the processor state
  and the accumulator are encoded and size-checked before the first write, then written in that
  order, the accumulator last, so a release never follows a save that already added the batch to
  the window chain; neither in-memory chain (`progress.state`, `progress.accumulator`) moves until
  every write landed. A world that registers no `WindowAccumulator` skips the chain resume, the
  shard load and the accumulator save. Arms that continue then back off (`back_off`) 100 ms
  doubling to a 5 s cap, raced against shutdown; the processor error and the pre-run renewal
  failure release, count and return `Err`. Two save refusals release without counting: a
  `SaciError::Configuration` from the processor state or the accumulator (over the store's cap),
  logged once per batch as `runner state exceeds the checkpoint cap; the batch is retried, not
  poisoned`, and a stale accumulator refusal
  (`is_stale_accumulator_refusal`, text `accumulator checkpoint refused`), which also clears the
  in-memory accumulator. A stage checkpoint over the cap counts toward poisoning, because its size
  is the batch's own rows and a retry cannot shrink it. Renewals, saves and the ack go through
  `retry_leaderless`: a `SaciError::Distributed` (the store maps a leaderless `NoBatchAvailable`
  and its own 30 s propose timeout to it, and `forward_proposal` a leader it cannot connect to,
  that closes or resets the connection unanswered (through `send_pooled_rpc`'s
  `RpcError::unreached`) or that answers `server-side client_write timeout`) is retried every `Lease::pause` (250 ms, less for
  short leases) until the lease deadline, which each renewal moves; the ack first moves it to at
  least `ACK_RETRY_WINDOW` (30 s) ahead, since the state machine accepts an ack until the sweep
  reclaims the claim. A save still `Distributed` at the deadline releases without counting, and
  a failed ack releases (`release_with_log`) and returns `Err`. `progress.releases` holds at most
  `MAX_TRACKED_RELEASES` (1024) batches. At the limit the runner calls `poison_batch`, increments
  `saci_workflow_batches_poisoned_total` on success and logs `batch poisoned after consecutive
  releases` (or `poison_batch failed; the batch stays claimable`) at `error` on `saci::cluster`.
  An ack clears the count and the backoff.
- `RunnerConfig::dynamic_partition: Option<Arc<dyn Fn() -> Option<KeyPartition>>>`: read before
  each claim. `None` from the closure (a learner, a removed or evicted node) claims nothing and
  ends the run with `Ok(processed)`; `Some` selects the accumulator shard ordinal and inserts no
  `KeyPartition` resource, because a claimed range is exclusive. `partition_mask` still inserts
  the resource. With no accumulator in memory the save passes `supersedes: None`; otherwise
  `supersedes` is the claim id of the accumulator in memory.
- `MAX_LOG_ENTRY_BYTES` (1 MiB, `partition.rs`): caps the Arrow IPC payload of a registered master
  batch, and is the `CheckpointStore::max_checkpoint_bytes` trait default, which
  `RedbSharedStore` does not raise because a checkpoint travels inside a raft log entry
- `accumulator_store` and `processor_state_store`: free functions that park the window accumulator and
  the runtime state blob under reserved `stage_idx` sentinels (`ACCUMULATOR_STAGE_SENTINEL`,
  `PROCESSOR_STATE_STAGE_SENTINEL`). `save_accumulator_state(store, claim_id, data, supersedes,
  consumed_shard)` encodes through `encode_accumulator_state` (which refuses a payload at the store
  cap and answers `None` for a dataset with no accumulator; `check_state_size` is the same cap
  check for a state blob, run before the runner's first write), then goes through
  `CheckpointStore::save_accumulator_checkpoint`, whose trait
  default is a plain `save_checkpoint`; `RedbSharedStore` proposes one
  `ConsensusCommand::SaveAccumulator` instead. `load_accumulator_shard(store, ordinal)` returns a
  re-sharded batch and its `created_at`, which the runner hands back as
  `ConsumedShard { ordinal, created_at }`
- `ParquetCheckpointStore`: archival checkpoint store (needs `parquet-checkpoint`)

**`distributed-raft` feature** (`src/distributed/consensus/`), the openraft node and everything it
replicates:
- `types.rs`: `SaciTypeConfig` (`openraft::declare_raft_types!`), `ConsensusCommand` and
  `ConsensusResponse`. Every command carrying wall-clock time carries it as a `now_at_propose`
  field, so the state machine stays deterministic on replay
- `state_machine/`: the redb application tables (`arrow_master_batches`, `arrow_claims`,
  `arrow_claims_by_batch`, `arrow_checkpoints`, `arrow_instances`, `arrow_pending_batches`,
  `arrow_sm_meta`) plus the apply handlers, queries and snapshot IO. Records are JSON-encoded;
  only openraft-native persistence uses postcard, and `ConsensusCommand` is postcard-encoded by
  variant index, so a new variant is appended last (`postcard_variant_indices_are_pinned`:
  `RebalancePartitions` 9, `SaveAccumulator` 10, `MemberRemoved` 11). Every Raft build writes the
  same bytes: `distributed-raft` implies `windows`, so the `cfg(not(feature = "windows"))`
  branch of `apply_rebalance_partitions` is reachable only from a non-Raft `distributed` build.
  `SaveAccumulator { claim_id, ipc_bytes, schema_id, supersedes, consumed_shard, now_at_propose }`
  writes the accumulator checkpoint in one transaction, removes the `supersedes` checkpoint when
  it belongs to the same instance or to a released claim (instance id all zeros), and removes
  the consumed shard. It refuses a missing or non-`Claimed` claim, a claim with
  `ClaimRecord::accumulator_fenced` (`accumulator checkpoint refused: claim {id} predates a
  partition rebalance`), and a save built on stale state: a `supersedes` of another claim whose
  checkpoint is gone (`accumulator checkpoint refused: superseded checkpoint of claim {prev} was
  re-sharded by a partition rebalance`) or a consumed shard whose `created_at` differs or which
  is gone (`accumulator checkpoint refused: shard {n} changed since it was loaded`). A replay of
  a save already written, same content hash, still answers `CheckpointWritten`.
  `RebalancePartitions { new_num_instances, removed_instance_ids: Vec<Uuid> }` releases the
  removed instances' claims, merges every owned accumulator checkpoint, keyed
  `(instance, created_at, batch_id, claim)` in a `BTreeMap` (every checkpoint present is the head
  of a distinct chain, because `SaveAccumulator` deletes the one it supersedes; the order keeps
  the non-associative f64 merge byte-identical on every replica), then the orphans (a released
  claim's checkpoint; an undecodable one is skipped and left in place),
  re-shards it across the new width, fences every other in-flight claim when accumulators were
  re-sharded, records `KEY_SM_REBALANCED_WIDTH` (`new_num_instances.max(1)`, on the
  nothing-to-do path too), and refuses the whole command when a shard would reach
  `MAX_LOG_ENTRY_BYTES` (`rebalance refused: accumulator shard {ord} would be {n} bytes, at or
  over the {MAX} byte checkpoint cap`). `ArrowRedbStateMachine::apply` persists the applied
  watermark right after a rebalance, so a crash never replays one over later entries.
  `MemberRemoved { node_id }` adds the id to `KEY_SM_REMOVED_MEMBERS` (JSON sorted `Vec<u64>`,
  idempotent); `read_removed_members` and `read_rebalanced_width` read both keys.
  `PoisonBatch` sets `BatchStatus::Poisoned` and, in the same transaction, adds the id to
  `KEY_SM_POISONED_BATCHES` (same shape), read by `read_poisoned_batches` and
  `RedbSharedStore::poisoned_batches` (`RedbSharedStore::dump_state` reads the whole replica the
  same way). A poisoned batch is never claimable:
  `find_first_pending_claim` skips it, `apply_claim_row_range` answers `batch_id {id} is
  poisoned` (which `claim_next_batch` turns into `Ok(None)`), and `restore_state` re-queues only
  `Active` batches. `RegisterMasterBatch` of a poisoned id answers `ConsensusResponse::Error`
  (`batch {id} is poisoned; register its data under a new batch id`), while a live id registered
  again is overwritten, so a retried proposal stays harmless. `AckClaim` of a claim its own
  instance already completed answers `ClaimAcked` again, since a forwarded ack can apply twice
  across an election; another instance's ack stays refused.
  `SNAPSHOT_VERSION` is 3: a `SnapshotChunk::Meta` carries every `arrow_sm_meta` entry except
  the applied and membership watermarks (`dump_state` returns it as a fifth element,
  `restore_state` takes it last), and a version 2 snapshot is refused
- `storage/`: `ArrowRedbLogStore` (`RaftLogReader` + `RaftLogStorage`, calling
  `IOFlushed::io_completed` only after the redb commit) and `ArrowRedbStateMachine`
  (`RaftStateMachine`, `SnapshotData = Cursor<Vec<u8>>`), plus `validate_store_consistency`
- `ArrowRaftDriver`, `ArrowRaftDriverConfig`, `ArrowRaftDriverHandle`:
  `start(config, log_db_path, app_db_path)` opens both redb files, validates them against each
  other, and spawns the proposal loop, whose `write_command` maps openraft's `ForwardToLeader`
  onto `transport::forward_proposal`; a refusal naming no leader with
  `ForwardReason::LeaseExpired` (`lease_lapsed`) is retried every 50 ms for up to `LEASE_RETRY`
  (5 s) first. A forwarded proposal answered `not leader` is
  `SaciError::Distributed("forward_proposal: leadership moved while the proposal was forwarded")`.
  `ArrowRaftDriverConfig::raft_config` builds the openraft
  `Config`: cluster timings, `SnapshotPolicy::LogsSinceLast(snapshot_log_interval)` and
  `replication_lag_threshold` derived as `snapshot_log_interval.saturating_mul(2)`, which holds
  openraft's documented `replication_lag_threshold > LogsSinceLast` relation for any configured
  interval instead of leaving the library default of 5000 below it, with a cluster node filling it
  in through `driver_config` (`src/service/cluster.rs`) from the `cluster` block.
  `ArrowRaftDriverConfig::membership_change_timeout` (default `MEMBERSHIP_CHANGE_TIMEOUT`, 25 s)
  bounds how long a membership caller waits, and `removal_notice_window` (default
  `NOTICE_RETRY_WINDOW`, 120 s) how long the leader notifies a removed node, and
  `learner_catch_up_timeout` (default `LEARNER_CATCH_UP_TIMEOUT`, 600 s) how long a voter join
  waits (`Wait::replication` to `replication_lag_threshold`) for the non-blocking `add_learner`'s
  learner before promoting it. `start` refuses a `membership_change_timeout` not below
  `PROPOSAL_FORWARD_READ_TIMEOUT` (35 s). `apply_local_join`/`apply_local_leave` validate `addr`
  (`distributed::peer_addr::validate_peer_addr`, re-exported by `service::config`: a
  `host:port` whose host is an IP that is not unspecified (`::ffff:0.0.0.0` included) or a DNS
  name of ASCII letters, digits, `.` and `-` whose last label does not start with a digit, which
  keeps out `0:9000`, `127.1:9000` and `010.0.0.1:9000` that the system resolver reads as IPv4)
  and compare addresses with `same_addr` (equal parsed socket addresses, so IPv6 spellings agree,
  otherwise equal up to ASCII case), and run their
  preconditions under `MembershipCtx::membership_lock` (held until `add_learner`/
  `change_membership` returns); `promoting` makes a re-sent voter join wait instead of spawning;
  a voter `leave` is a `Conflict` unless a majority of the remaining voters has a heartbeat ack
  within `2 * election_timeout_max`. `await_membership_change` hands the task result through a
  supervisor, so a dropped caller still logs the failure; `removed_members` reads on
  `spawn_blocking`. The handle exposes
  `propose`, `app_db`, `metrics`, `initialize`, `spawn_tcp_server`,
  `spawn_tcp_server_with_listener`, `shutdown`, `exchange_router`, `shared_peers`, `evicted`,
  `membership`, `sync_exchange_members` (a no-op once `evicted` is set),
  `pin_exchange_members`, `apply_membership_wire`, `key_partition` (through
  `voter_partition`: sorted voter ids, `None` for a learner, an absent node or once `evicted` is
  set), `join_member`, `remove_member` and `membership_ctx`. `shared_peers` starts from
  `ArrowRaftDriverConfig::peers`, and `initialize` and `sync_membership_caches` keep a configured
  peer's address over the one the membership advertises (the Toxiproxy chaos harness routes every
  edge through a proxy that way); only an unlisted id takes the advertised address, and the exchange
  ring follows the same rule, falling back to the cached address of a member whose advertised one is
  empty. The removal notice goes to a configured peer's address too. Membership calls return
  `MembershipError` (`NotLeader`, `NoLeader`, `NotMember`, `LastVoter`, `Conflict`, `Timeout`,
  `InProgress`, `InvalidAddr`, `Raft`, `Transport`); openraft's `InProgress`/
  `UncommittedLeaderLog` map to `InProgress`, which `join_through_seeds` does not treat as an
  admission. `join_member`/`remove_member` and the unforwarded `ClusterJoin`/
  `ClusterLeave` server arms go through `join_through_leader`/`leave_through_leader`, which run
  `change_with_leader_retry(change_timeout, attempt)`: one `give_up_at` fixed up front and
  handed to every attempt, re-run after `LEADER_RETRY_INTERVAL` (100 ms) on `NoLeader` or
  `Transport` while time is left. An attempt is `apply_local_*`, and on `NotLeader` with an
  address a forward (`forward_change`, under `timeout_at(give_up_at)`, mapped by
  `after_forward`); `NotLeader` with no address counts as `NoLeader`. A request that arrived
  `forwarded` gets one attempt. `apply_local_join`/`apply_local_leave` take a `MembershipCtx`
  (raft, shared peers, exchange router, app db, change timeout, removal notice window) and the
  deadline: they run the preconditions inline, then run the change in a detached
  `tokio::spawn` and await it with `await_membership_change` until the deadline, so a `Timeout`
  (`membership change still in progress after {timeout:?}; it completes in the background,
  check 'cluster members'`, printed as `25s` or `500ms`) never abandons a change half-way; a
  background failure after that is logged as `membership change failed after its caller timed
  out` (`error`, `saci::cluster`, `node`, `op`). `retry_until_leader_commits(give_up_at, op)`
  retries what `clears_by_itself` (`UncommittedLeaderLog`, `InProgress`, a lapsed lease) every
  50 ms and returns the refusal rather than start past the deadline; `membership_write_error`
  maps `InProgress`/`UncommittedLeaderLog` to `Timeout("{op}: another membership change is
  still committing; retry once 'cluster members' shows it done")`. A join of a known id at
  another address, a removed id (`node {id} was removed from this cluster; node ids are never
  reused, start it with a new node.id`), a voter asked to become a learner (`node {id} is
  already a voter; a voter cannot be demoted to a learner`) or an address another id holds
  (`addr {addr:?} is already node {other}'s address; each member needs its own address`) is
  `Conflict`. A join of a current voter, or of a current learner as a learner, returns the
  membership unchanged; a failed `add_learner`/`change_membership` re-reads the membership and
  answers `Ok` when the node is already listed as asked. A leave of an id in neither list that
  `read_removed_members` holds returns the membership unchanged. A leave's detached task first
  commits `MemberRemoved` (through `retry_until_leader_commits`), inside the caller's deadline
  (a failure leaves the membership unchanged), then changes the membership, then sends the
  removed node `MembershipNotice { wire, removed_node_id }` until it answers, 250 ms doubling to
  5 s for at most `removal_notice_window` (`NOTICE_RETRY_START`, `NOTICE_RETRY_CAP`), logging
  `removal notice unanswered; the removed node finds out when it next asks a voter` (`warn`,
  `saci::cluster`) when it gives up. A forwarded call that lands on a non-leader maps
  `NotLeader` to `NoLeader` (`after_forward`). `sync_membership_caches(wire, peers, router, pin)`
  forgets the forward and exchange connection pools of every address it drops
  (`forget_peer_pools`); `pin = true` installs the ring with `ExchangeRouter::pin_members`
- `transport.rs` and `transport/`: length-prefixed request/response TCP with a `serde_json` body,
  `MAX_FRAME_BYTES` 16 MiB. `TcpNetworkFactory`/`TcpNetwork` implement `RaftNetworkV2` over a
  peer pool with a circuit breaker; `RaftTcpServer` answers `AppendEntries`, `Vote`, snapshot
  chunks, `ProposalForward`, `ExchangeBatch` (`ExchangeAck`), `ClusterJoin`, `ClusterLeave`,
  `MembershipNotice` (`Ack`) and `MembershipQuery` (`ClusterMembershipResult` with the local
  view). A notice evicts the server only when `removed_node_id` is its own id and the wire no
  longer lists it; it then pins the exchange ring to the wire before setting `evicted`, so the
  node drains its outbox to the survivors. `ClusterJoin`/`ClusterLeave` carry `forwarded`: a
  follower that is not the leader forwards once to the leader with `forwarded = true`, and a
  forwarded request that lands on a non-leader answers `not_leader`, so a request hops at most
  once. `RaftTcpServer::with_membership(ctx)` enables both; without it they answer
  `membership changes are not configured on this server`. Errors cross the wire as
  `MembershipErrorWire { kind, message }`. Exchange frames use a separate connection pool and one
  attempt under `EXCHANGE_READ_TIMEOUT` (10 s) and `EXCHANGE_WRITE_TIMEOUT` (30 s; every other
  RPC writes under `RPC_WRITE_TIMEOUT`). An append answer crosses the wire as `AppendReply`
  (`transport/wire.rs`), a serde mirror of openraft's `AppendResult` with every variant and field
  named (accepted log id, conflict `log_id` and `ConflictHint::log_ids`, higher vote), because
  openraft gives `AppendResult` no serde on purpose; no openraft v1 or deprecated type is used. The
  peer wire format (`RpcEnvelope`, `RpcResponse`, the snapshot chunks) has no compatibility
  across releases: every node of a cluster runs one release, and an upgrade stops them all first.
- `exchange` (`src/distributed/exchange.rs`): `ExchangeRouter`, the peer-to-peer Arrow IPC
  shuffle that bypasses Raft. `enqueue_partitioned` partitions a batch over the ring, pushes the
  local slice to the local inbox and queues remote slices, chunked by `split_batch_for_frame` to
  `DEFAULT_EXCHANGE_CHUNK_BYTES` (4 MiB), in a per-workflow, per-target outbox; Broadcast
  encodes once and shares the bytes (`ExchangeEnvelope::ipc_bytes` is an `Arc<Vec<u8>>`, so a
  send copies no payload). `split_batch_for_frame` first compacts a dictionary column whose
  dictionary holds more values than the batch has rows (the IPC writer sends a slice's whole
  dictionary, so a small slice of a large dictionary would encode far larger than its rows), then
  estimates from the slice's own buffers and compacts again before halving; a single row larger than the chunk size is one
  payload, and `route` refuses any payload over `MAX_EXCHANGE_IPC_BYTES` (12 MiB less 64 KiB,
  what a 16 MiB frame carries after base64) before queueing anything, so a batch routes all or
  nothing. `with_max_chunk_bytes` clamps to `1024..=MAX_EXCHANGE_IPC_BYTES`. `shuffle_batch` is
  the synchronous enqueue-then-drain-local form `ExchangeSystem` calls; `ExchangeSystem` aligns
  each peer batch on its own to the local schema by column name (`evolve_batch`, strict): a peer
  batch must carry exactly this node's column names and types, in any order, and no nullable
  column where this node's is required; an extra or missing column drops the batch. It drops one
  that does not align, logging `exchange stage dropped a peer
  batch whose schema differs from this node's` (`error`, `saci::cluster`, with `stage`,
  `component`, `rows`) and counting `pass_error`, then returns `Ok` with the aligned rows: the
  rows a stage drained were already acknowledged to their senders. Every node of a workflow
  must use the same stage id; an undeclared operator
  stage is accepted and wakes every processor. `flush_outbox(wf)` re-routes entries queued under
  an older ring hash, except the head of a queue whose send is in flight, which stays for that
  send to pop, then sends to every due target concurrently and each target's queue strictly
  in order, with exponential backoff from 50 ms to a 5 s cap per failing target; it never holds
  the outbox lock across an await. A target's queue has one sender at a time: a flush marks the
  target `in_flight` (an `InFlight` guard clears it however the flush ends, a drop included) and a
  second flush skips a target already being sent to, so one frozen peer holds back no other
  target. `has_flushable(wf)` is true while some target is idle, due and non-empty, or an entry
  other than an in-flight head waits under an older ring. An empty batch queues nothing, but a
  `hash` mode whose key columns the batch lacks is refused whether or not it has rows.
  `flush_target` sends a clone of the queue head and pops it only after the ack, when the head
  still carries that sequence, so a dropped flush future loses nothing. Every failed send calls
  `exchange_send_failure` (`saci_exchange_send_failures_total`); the `exchange send failed`
  warning is paced by the per-target `last_warned`, never cleared on success, to once per
  `BACKOFF_CAP`. `set_members` replaces the ring unless `pin_members` pinned it; `pin_members`
  sets the ring and pins it, and can replace a pinned ring. Exchange payloads serialize as
  base64 through `Base64Display` and decode straight into the `Arc<Vec<u8>>`, copying through no
  `String`.
  `outbox_bytes`/`outbox_entries`/`outbox_rows` report what is queued. Each envelope carries
  `sender_epoch` (random per router) and `ring_hash` (FNV-1a over sorted member ids);
  `sequence` is per-sender and strictly increasing per workflow, and the receiver drops any
  value it has already accepted for `(source_node_id, sender_epoch, workflow_id)`, counted as
  `duplicates_dropped`; one `last_seq` entry per `(sender, workflow)` survives, so a restarted
  sender's old epoch is dropped. `ingest_envelope` refuses, in order, an unregistered or closed
  workflow, a ring mismatch (the only ring gate: a sender outside the ring is accepted when its
  `ring_hash` matches, which is how a removed node hands its outbox to the survivors), an
  undeclared `link:` stage and a new inbox past `MAX_INBOXES` (4096), then decodes every batch
  and pushes all or none. Inboxes are bounded at `DEFAULT_INBOX_BYTES` (256 MiB), charged the
  IPC size of a peer envelope and the Arrow memory size of a local batch, and always admit one
  batch into an empty queue.
  `register_workflow`, `register_link_stage` and `close_workflow` gate ingest;
  `subscribe_activity` is a `watch` that cannot lose a wakeup. Link stage ids are
  `link:{from_id}:{to_id}`, so they agree across nodes
- `RedbSharedStore` (`consensus/store.rs`): `SingleNode` applies commands to the local redb file,
  `MultiNode` proposes through the driver and reads from the state machine's own database. Claim
  leases default to `DEFAULT_LEASE_TTL_MILLIS` (90 s), which only a library caller sees: a cluster
  node builds the store through `cluster_store` (`src/service/cluster.rs`), which chains
  `.with_lease_ttl_millis(cluster.lease_ttl_ms)`, whose config default is 30000 ms. A propose is
  bounded by `CLUSTER_PROPOSE_TIMEOUT` (30 s)
- `RedbStateClient` (`src/service/redb_state.rs`, `service` feature): the standalone/stream
  persistence path, one local unreplicated redb file declared by `store "redb"`, in five tables:
  `saci_config` (raw KDL bytes), `saci_priors` (`{workflow}/{node}` to a processor's state blob),
  `saci_cursors` (`{workflow}/{source}` to `SourceCursorMeta`), `saci_checkpoints`
  (`{workflow}/{unix_ms:020}` to one workflow-wide snapshot: every source's cursor and replay
  position, then every processor's state) and `saci_cursor_seeks` (`{workflow}/{source}` to the seek
  a cursor reset queued and what became of it: `Pending`, `Rewound` or `Unsupported`). A cursor or
  prior save writes its current row only, so a saved cursor costs no history row; a checkpoint is
  the one history. `save_checkpoint` keeps the newest 24 per workflow (`MAX_CHECKPOINTS`).
  `Checkpointer` (`src/service/checkpoint.rs`) takes one at most every 5 minutes
  (`CHECKPOINT_INTERVAL`; the first one an interval after the run starts), between arrivals with
  no carried tail, and logs a failed write and goes on. The stream runner checkpoints whenever a
  store is configured; the standalone runner only with `batch_resume`, since that is what persists
  processor state. Both count a source's arrivals across runs: the stream runner seeds the count
  from the source cursor and saves it per batch; the standalone runner seeds it from the cursor
  and saves the cursor beside each checkpoint. `apply_seeks` runs before the first poll in both runners, whatever
  `batch_resume` says: it hands each source its queued seek (`pending_seek`), records the answer
  (`finish_seek`), logs a source that reports `Unsupported` and runs it from its own position, and
  fails the start on a seek error, which stays queued for the next start. `reset_workflow`
  restores the newest checkpoint at or before `to_unix_ms` (and, with `items_processed`, one
  where every target source's count is at or below it): it rewrites each target's cursor, with
  `reset_priors` every processor's state, and queues a seek to the checkpoint's time and position;
  with no checkpoint it sets the cursor to the given targets, clears the priors and queues a seek
  to the time or the origin. It only writes rows, so the supervisor stops the runner first.
  `inspect_workflow` reports cursors, processors with state, retained checkpoint times and each
  source's seek state; `delete_source_cursor` and `delete_prior` remove single rows.
  Stream mode persists cursors and priors whenever a store is configured; `interval`/`cron`/`once`
  *persistence* is opt-in via `store "redb" { batch_resume #true }`. In-memory state carry between
  passes follows the same flag, except for a processor node declaring a `window` block and an
  `operator` node whose descriptor says `stateful` (`interval_join`, `lookup_join`, a stateful
  `deduplicate` or `unique`, and so on), which carry
  unconditionally: a backlog reaches such a node over several passes, and it accumulates across
  passes by definition (`service/standalone.rs`, `service/windowing.rs`)
- `NodeState` (`src/service/runner.rs`): the state one processor node carries from batch to
  batch, shared by the standalone, stream and cluster DAG runners. A runtime whose
  `keeps_live_state()` is true holds the state itself: `seed` calls `restore_live_state` with a
  persisted blob, `run` calls `run_live` with no encode (and `restore_live_state(None)` first when
  the node carries nothing), and `persistable` calls `encode_live_state`, which runs only when a
  save is about to write (`save_prior`, a checkpoint through `carried_blobs`). Any other runtime
  gets `run_batch` with the blob its previous run returned as `prior`. A cluster DAG node keeps its
  `NodeState` in memory and persists none.

## Service layer (`src/service/`, `src/service/cli/`, `src/bin/saci-service/`)

Requires the `service` feature. KDL-driven config, factory registry, HTTP control plane, and
standalone/cluster runners.

Key types:
- `ServiceConfig` and `ServiceMode`: the config schema (`mode "standalone"` or `mode "cluster"`).
  `ServiceConfig`, `RawServiceConfig`, `load`, `from_kdl` and `validate` are in
  `src/service/config.rs`; the section types are in `src/service/config/`: `node.rs`
  (`NodeConfig`), `encryption.rs` (`ServiceEncryptionConfig`, `KeySpec`, `CodecEncryptionConfig`,
  `NodeCryptoConfig`), `mode.rs` (`ServiceMode`, `StandaloneConfig`, `RunMode`, `ClusterConfig`,
  `PeerSpec`), `cron.rs` (`CronSchedule`, `CronTimezone`, `parse_timestamp_utc_ms`),
  `store.rs` (`StoreConfig`), `workflow.rs` (`WorkflowSpec`, `SourceSpec`, `SinkSpec`,
  `LinkSpec`, `CodecSpec`, `SchemaSpec`, `NodeKind`, `validate`, `topological_order`),
  `processor.rs` (`WasmSpec`, `PluginSpec`, `OperatorSpec`), `window.rs` (`WindowConfig`), `retry.rs`
  (`RetryConfig`), `http.rs` (`HttpConfig`), `observability.rs` (`ObservabilityConfig`,
  `LogFormat`), `flexible.rs`, and `src/service/alert.rs` (`AlertsConfig`, `AlertDispatcher`,
  `AlertEvent`, `AlertEventKind`, `WebhookTargetSpec`, `SlackTargetSpec`, `PagerDutyTargetSpec`)
- `RunMode::Cron { expr, timezone }` and per-workflow `WorkflowSpec.run`: standalone workflows
  accept 5-field/6-field cron expressions and standard macros (`@hourly`, `@daily`, etc.) with
  UTC (`UTC`, `GMT`, `Z`, `Etc/UTC`, any case), fixed offsets (`+HH:MM` and shorter spellings), or
  any IANA zone of the tz database compiled into the binary (`chrono-tz` through
  `arrow_array::timezone::Tz`, so a host without tzdata behaves like any other; IANA names are
  case-sensitive). A local time a spring-forward skips never fires; at a fall-back a schedule with
  a fixed hour fires once, at its first pass, and one with `*` in the hour field fires every real
  hour. The runner fixes the target once per wait and compares it with the system clock every
  100 ms slice, so a step forward past it fires at once and a step back waits it out; a pass that
  overruns its tick waits for the next match, and a schedule with no fire time within 9 years
  stops the workflow with a configuration error. `WorkflowSpec.run: Option<RunMode>` overrides the service-wide `run` node per
  workflow in standalone mode (refused in cluster mode), letting a single config mix `"stream"`,
  `"cron"`, `"interval"`, `"continuous"`, and `"once"` workflows; `FlowPlan::from_config` resolves
  per-workflow `FlowSettings` defaults from `workflow.run.as_ref().or(standalone_run)`
- `AlertsConfig` & `AlertDispatcher` (`src/service/alert.rs`): optional top-level `alerts` block
  supporting `webhook`, `slack`, and `pagerduty` targets with `events` filter, per-target/global
  `cooldown_ms` deduplication, and `timeout_ms`. Non-blocking dispatcher wired into `Healer`
  (`HealExhausted`), `DeadLetterQueue` (`DlqRecorded`, `DlqLost`), and `run_supervised`
  (`WorkflowFailed`), and updated live on hot-reload via `AlertDispatcher::update_config`. `flush(timeout)`
  waits until every event emitted so far (a cooled-down one included) is delivered or dropped and
  returns whether the queue emptied; `serve` calls it at exit for at most 5 seconds
  (`ALERT_FLUSH_BUDGET`, and within the shutdown deadline), so a `workflow_failed` from a runner
  that just exited still leaves. A delivery error names the target id, never the URL (Slack and
  PagerDuty URLs are secrets). `AlertsConfig::validate` refuses a `url`/`webhook_url` that is not `http`/`https`
  (`check_http_url`, shared with `LineageConfig::validate`) and a header name or value reqwest
  cannot send; the PagerDuty `summary` is cut to 1024 characters.
- `LineageConfig`, `LineageDispatcher`, and `src/service/lineage.rs`: optional top-level `lineage`
  block (`enabled`, `endpoint`, `api_key`, `namespace`, `job_prefix`, `emit_on` = `"lifecycle"` |
  `"pass"`, `timeout_ms`) computing dataset and transitive `ColumnLineageDatasetFacet` provenance
  across sources, operators, wasm/plugin processors, and sinks, serving `GET /api/lineage` and
  `GET /api/workflows/{id}/lineage` (`src/service/http/lineage.rs`) and asynchronously posting
  OpenLineage v2 `START`/`RUNNING`/`COMPLETE`/`FAIL`/`ABORT` events with per-source/per-sink
  `rowCount` statistics (`emit_pass_with_node_rows`/`emit_complete_with_node_rows`), carried in
  `LineageDataset::input_facets` and `output_facets` (`inputStatistics`/`outputStatistics`), not in
  the dataset `facets`. A dataset's namespace is its connector's URI (`kafka://orders`, from
  `connector_uri`), so two connectors that name their resource alike stay distinct.
  `wants_pass_events()` is true while lineage is enabled with `emit_on "pass"`, kept current by
  `update_config`; a runner checks it before it builds per-pass row counts. Updated on
  reload via `LineageDispatcher::update_config` and `update_workflow_nodes`. `serve` attaches the
  dispatcher to `ServiceState::lineage` only when `enabled`, so the routes answer 404 otherwise;
  `ServiceConfig::validate` refuses `endpoint` under `mode "cluster"`. `enabled`/`timeout_ms` take
  `"${VAR}"` strings (`de_bool_flexible`/`de_u64_flexible`). An unaliased aggregate takes
  `AggregateSpec::output_name()` (through `operator_builder::parse_aggregate_string`), and a
  `semi`/`anti` join carries only the left side's columns.
- `ServiceEncryptionConfig` (`encryption { active_key "..." key "..." env|file|hex|base64 ... }`):
  optional top-level keyring and default AEAD algorithm (`aes-256-gcm` or `chacha20-poly1305`).
  Consumed by `codec.encryption` (`CodecEncryptionConfig`), `source.decrypt`, and `sink.encrypt`
  (`NodeCryptoConfig`, supporting `fields` or `mode="payload"`, `encoding="binary"|"base64"`, and
  per-node algorithm/key overrides on `sink.encrypt` only: a `source.decrypt` block reads the
  algorithm and key id from each envelope, so it refuses `algorithm` and `active_key`). When `source.decrypt` or `sink.encrypt` is set,
  `ServiceBuilder` rewrites the declared `field` entries to the wire type (`binary`/`utf8`) before
  constructing the inner `Rebuilder` and wraps outside `HealingSource`/`HealingSink`. A `file` sink
  whose codec encrypts (`sink_rebuild`) answers `Rebuild::No`: it is sealed once at finish, so a rebuild
  would append a second, unfinished stream, and `resolve_heal` refuses a local `heal` block on it
  and skips an inherited one. `KeySpec`'s `Debug` prints inline `hex`/`base64` key material as
  `[REDACTED]`. Embedders can
  also supply a provider programmatically via `ServiceBuilder::key_provider`. All four blocks parse
  unconditionally; when `crypto` is disabled, `validate_build_capabilities` and `ServiceBuilder`
  refuse them naming `--features crypto`.
- `StoreConfig`: the top-level `store "redb"` block (`path`, `batch_resume`), the local
  unreplicated store the standalone and stream runners persist through. `mode "cluster"` rejects
  a `store` block, because a cluster node's state is the raft-replicated `cluster-app.redb` under
  `node.data_dir`
- `ClusterConfig` (`mode.rs`): `peer` entries, `bootstrap`, `lease_ttl_ms`, `election_timeout_ms`,
  `heartbeat_interval_ms`, `snapshot_log_interval`, optional `listen_addr` (the routable
  `ip:port` the node binds and advertises, checked by `validate_peer_addr` in `mode.rs`, as is
  every `peer.addr`; it lets a dynamic joiner sit outside the initial `peer` table), and
  `auto_rebalance` (defaults to `true`: the leader proposes `RebalancePartitions` when the voter
  count differs from the last rebalanced width; the exchange ring resyncs on every node
  regardless). `validate_peer_addr` refuses leading or trailing whitespace before anything else,
  then a host starting with `[` without a closing `]` around an `Ipv6Addr` (`{addr:?} has an
  unclosed or invalid IPv6 bracket`) and an unbracketed host containing `:` (`{addr:?}: an IPv6
  host must be bracketed, e.g. [::1]:9000`), a port that is not plain digits without a leading
  zero, a non-IP host with characters other than ASCII alphanumerics, `.` and `-`, a non-IP host
  whose last label starts with a digit (`0:9000`, `127.1:9000`, `0x0a.0.0.1:9000`: the system
  resolver reads them as IPv4), and an unspecified IP including `::ffff:0.0.0.0`.
  `ServiceConfig::validate` then refuses two peers sharing an addr (compared ignoring ASCII
  case), a `listen_addr` equal to another peer's addr, a listed node whose `listen_addr` differs
  from its own `ip:port` peer addr (a hostname peer addr is not compared), a listed node with a
  hostname peer addr and no `listen_addr`, an enabled `http.bind` sharing the Raft address's
  port (same IP or either unspecified), `heartbeat_interval_ms 0`, and `election_timeout_ms` at
  or below `heartbeat_interval_ms` or above `u64::MAX / 2`.
- `WorkflowSpec`: one or more declared workflows (both standalone and cluster mode allow multiple
  workflows). Declares `codec`, `source` (with optional `on_corrupt` and `schema_evolution`), `wasm`,
  `plugin`, `operator` (`OperatorSpec`), and `sink` nodes (each with a mandatory id and an optional
  name), plus `link` nodes carrying `from`, `to`, optional `branch`, optional `schema_evolution`,
  and optional `partition_by` (`PartitionBySpec`, exported from `saci::service` and
  `saci::service::config`: shorthand string or structured `{ mode, keys, target_ordinal }`
  resolved to `BuiltEdge::partition_by: Option<PartitionMode>`)
  (`workflow.schema_evolution` sets the workflow-wide default `EvolutionPolicy`: `strict`,
  `additive`, `compatible`). `operator` nodes run native Arrow operators (`sql`, `filter`,
  `project`, `group_by`, `window`, `route` / `branch`, `quality` / `assert` with optional
  `on_violation`, `quarantine_into`, `diagnostics`, and bounded `max_keys` on stateful `unique`,
  `sort`, `top_n`, `unnest`, `join`, `interval_join`, `lookup_join`, `deduplicate`, and
  `exchange` / `repartition` / `shuffle` backed by `ExchangeSystem`) built by
  `src/service/operator_builder.rs` (`connector = "operator:<kind>"`), each a `Pipeline` runtime.
  The build checks column references against the input schema, refuses a `route` or `quality`
  output link whose branch label is missing or not declared, refuses an out-of-range numeric
  option instead of clamping it, refuses an empty `right_prefix` on the three join kinds and a
  `deduplicate` `ttl_ms` without `time_field`, and names the workflow and the operator in every
  error. The
  stateful kinds (`interval_join`, `lookup_join`, a stateful `deduplicate`, `window`, and `quality`
  with a stateful `unique` rule) are built on `Pipeline::live_state`, so the runners hold their
  state in memory (`NodeState`) and encode it only to persist it, with per-branch `BranchPayloads` row-split
  delivery via `RuntimeOutput`. Source-side corrupt records drained under `on_corrupt="dlq"` are
  stored in `DeadLetterQueue` under `corrupt:<source_id>` (retained for inspection/purge, skipped
  by replay without auto-replay churn). `#[serde(deny_unknown_fields)]` means a key the service
  cannot honour is a parse error, not a silently dropped section. The `wasm` and `plugin` fields, and the `window`
  block either carries, are declared unconditionally, like `ServiceMode::Cluster`: the schema
  is the same in every build, so a node whose host is compiled out, or a `window` block in a
  build without the windowing engine, is a named feature refusal
  (`validate_build_capabilities`) rather than an unknown key. `WindowConfig` names
  `saci::window::WindowSpec`, which lives outside the `windows` feature for
  exactly that reason; the engine under `saci::windows` stays gated and does not re-export the
  enum. `nodes()`, `rebuild_blocker`, both
  window checks and `WindowConfig`'s whole parse path read unconditionally for the same
  reason; only `build_processor_node`'s dispatch with its two host-gated builders,
  `BuiltNode::window` and the two host modules stay `#[cfg]`-gated.
  Systems and components cannot be declared in the config
  file. `WorkflowSpec::validate` enforces the load-time graph rules: unique/charset-valid ids,
  every `link` naming a declared node, the graph is acyclic, every source has an outbound link
  and every sink an inbound one, a processor may be fed by any mix of sources and processors
  (the fan-in merge that windowing processors rely on), `run "stream"` declares at least one source
  (pulled round-robin), no source outside stream mode is one that never reaches EOF, and every
  `window` block is geometrically sane. Rule 17 runs whether or not this build carries the node's
  host or the windowing engine, since a bad geometry is a defect in the file either way. Cluster
  mode validates both legacy single-processor configs and full multi-node source ->
  operator/processor -> sink DAGs across one or more workflows (still refusing per-workflow `run`
  nodes and the top-level `store` block).
  The check that a window's time field is carried by every component delivered to the node is
  a builder-time gate in `src/service/validation.rs`.
- `ServiceBuilder`, `BuiltWorkflow` and `BuiltNode`: `ServiceBuilder::new()` registers every
  compiled-in connector and codec plus the channel registry (`register_builtin_factories`,
  `pub(crate)`); `ServiceBuilder::empty()` registers nothing. The chain is `connector`,
  `codec`, `runtime(id, impl PipelineRuntime + 'static)`, `wasm_engine`,
  `inspector`, `dlq_registry` and `channels`. `build(&config)` assembles one `BuiltWorkflow` per
  declared workflow, one `BuiltNode` per declared node, in topological order, from config plus
  registered factories. A `BuiltNode` holds its declared id/name/connector, its component (`None`
  for a processor), a `BuiltNodeKind::{Source,Processor,Sink}` and its `downstream` indices into
  `BuiltWorkflow::nodes`. `BuiltNode` and `BuiltWorkflow` are `#[non_exhaustive]`: their fields
  stay readable, and construction goes through `build` or `BuiltWorkflow::builder`. A
  `wasm`/`plugin` node with no `path` gets its runtime from `runtime(id, ..)`, keyed by
  that node's declared id. With `inspector(...)` the build also publishes the `Topology` into that
  inspector, because the builder is the only place that knows every node's concrete kind and
  detail.
- `WorkflowFactory` and `rebuild_blocker` (`src/service/builder.rs`): `build` consumes the
  builder; `into_factory(&config)` retains the factory and exposes `update_config(&ServiceConfig)`,
  `snapshot_settings()`, and `restore_settings()` for rollback during failed hot-reloads. The
  factory computes `run` (per-workflow `workflow.run` falling back to standalone `run`, `Continuous`
  in cluster mode), `flow` (`FlowPlan::from_config`), and `batch_resume` (from `config.store`).
  Injected runtimes (`ServiceBuilder::runtime`) wrap in cloneable `SharedRuntime`, and `channel`
  bridges (`ChannelSlot` in `connector/channel/registry.rs`) swap fresh sender/receiver halves on
  rebuild while freeing slots on `Drop` (still refusing two concurrent live sinks or two
  concurrent live sources on one name), so `rebuild_blocker(&WorkflowSpec)` returns `None` and
  all workflows report `restartable: true`.
- `BuiltWorkflow::builder(id)` and `BuiltWorkflowBuilder`: hand assembly with no config file.
  `name`, `source(id, component, impl Source)`, `processor(id, impl PipelineRuntime)`,
  `sink(id, component, impl Sink)`, `window(processor_id, WindowConfig)`, `link`,
  `link_branch(from, to, branch)`, `run_mode` (default `RunMode::Continuous`), `flow` (default:
  batch defaults, or `FlowPlan::stream_default()` once the run mode is `Stream`), `batch_resume`
  (default off), `inspector`, `dlq`, `build`. Nodes keep declaration order; `build` resolves link
  ids to indices and returns `SaciError::configuration` for an unknown id, a duplicate id, or a
  link whose target was declared before its origin. It does not run `validate_workflow_graph`,
  and a node added this way has `connector` `"native"` (processor) or `"custom"` (source, sink),
  no retry or heal wrapper and an empty `Registry`.
- `Registry` plus `saci::connector::Connector`, re-exported from
  `saci::service`: the whole extension surface. `Registry::connector(name)` and
  `Registry::names()` enumerate what actually registered, the counterpart of `CodecRegistry::names`.
- `BUILTIN_CONNECTOR_FEATURES` and `builtin_feature` (`src/service/factories.rs`): the eighteen
  connector names this crate carries, each paired with the feature that compiles it in
  (`http` and `http-listen` are separate entries that share `connector-http`, and
  `otlp-logs`, `otlp-metrics` and `otlp-traces` share `connector-otlp`). Listed
  unconditionally, because a connector compiled out takes its `name` with it and the binary would
  otherwise have no way to tell a connector it ships from a name nothing here provides. Read on the
  failure path only, by `missing_factory_error`, which `build_source_node`, `build_sink_node`
  and both `Rebuilder` halves share: a miss on a tabled name names the `--features` flag that
  supplies it, a miss on any other name keeps the plain wording, so a user-defined connector is never
  told a flag would provide it. The lookup runs after the registry already missed, so a binary
  registering its own `postgresql` connector never reaches it.
  `builtin_connector_table_matches_the_registry` (unit test, gated on `all`) asserts the table
  equals the registry's key set in both directions, failing on a new connector with no entry and
  on an entry a removed connector left behind.
- `BUILTIN_CODEC_FEATURES` and `builtin_codec_feature`
  (`src/service/factories.rs`): the same table for the five format names, `arrow-ipc`, `avro`,
  `csv`, `ndjson`, `parquet`, each paired with its `codec-*` feature. Kept separate from
  the connector table because a format name and a connector type name are different namespaces;
  both go through one private `tabled_feature`. Read only by `missing_codec_error`, the
  sole producer of the unregistered-format wording, which `build_codecs` calls: a tabled
  format names the `--features` flag, any other format keeps the plain
  `codec '<id>' names format '<fmt>', which no codec is registered for
  (registered: ...)` wording. `builtin_codec_table_matches_the_registry` (unit test,
  gated on `all`) pins the table against `CodecRegistry::names` in both directions.
  This matters most in `--no-default-features --features service`, the reduced build CI
  gates, which carries no codec at all. The binary's `validate` does not partition
  unresolved formats the way it partitions unknown connector types: a missing format is a
  fatal build error in every mode, so the builder message is the only surface.
  `validate --connectors-only` prints `OK: every source, sink and codec built`.
- `missing_wasm_host_error`, `missing_plugin_host_error`, `missing_windows_engine_error` and
  `missing_cluster_host_error`
  (`src/service/factories.rs`): the third shape of the same question, for a declaration that
  names a *build capability* rather than a registry key, so there is no lookup to miss and no
  user-supplied alternative. All four go through one private `capability_error`, whose tail
  matches the connector and format hints word for word, and
  `every_host_refusal_names_the_feature_that_supplies_it` pins all four in every build,
  because no build that carries every capability can reach them through the real call path.
  `missing_windows_engine_error` takes the node kind (`wasm` or `plugin`) as well as the ids,
  because a `window` block sits on either. `missing_cluster_host_error` is `pub`: the binary's
  `serve` needs it for the arm that keeps its `ServiceMode` match exhaustive in a
  `service`-only build.
- `validate_build_capabilities(&ServiceConfig)` (`src/service/validation.rs`): the gate that
  answers "will this binary run this config", called by the binary's `validate` (ahead of
  everything, `--connectors-only` included) and by `serve` immediately after the load, before
  logging, the store, the meter provider or the port. It refuses a `wasm` node without
  `wasm-host`, a `plugin` node without `plugin-host`, a `window` block on either without `windows`, and
  `mode "cluster"` without `service-cluster`, naming the flag. A node's own host is answered
  before its window block, so a `window` on a `wasm` node in a binary carrying neither names
  `--features wasm-host` first. The four checks read `cfg!` rather than carrying `#[cfg]` arms, so
  every producer stays compiled and reachable in every build. `ServiceConfig::load`
  deliberately does not call it: a library embedder parsing a config to inspect it is not
  asking whether this binary can run it. `build_connectors_only` does not either: it builds
  connectors, and the binary's gate is what stops `validate --connectors-only` reporting OK on
  a config whose processor this binary cannot host. The embedder-facing half of the window
  check sits in `build_wasm_node` and `build_plugin_node`, not in `build_processor_node`
  beside the two `#[cfg(not(feature = ...))]` host arms: inside the host-gated builder the
  guard is not compiled at all when the host is absent, so the host arm returns first and
  host-before-window holds on the builder path without depending on statement order.
  `test_a_missing_host_is_named_before_a_missing_windowing_engine` (`builder.rs`, gated on the
  absence of both features) fails if the check is hoisted ahead of the dispatch. A spec handed
  straight to `ServiceBuilder` is refused rather than silently stripped of its geometry.
- `build_topology(&ServiceConfig, &[&[BuiltNode]], version)` (`src/service/topology.rs`): what the
  dashboard draws. One `TopoNode` per `BuiltNode`, in the same topological order, and connector
  config copied through the connector's own `Connector::detail_keys(role)` list,
  never a blanket copy of `SourceSpec.config`, which holds DSNs and credentials. Keys
  outside the allowlist are dropped, not masked. A `TopoEdge` is one declared `link`, by node id
  directly: node ids are exactly the declared config ids, with no synthetic prefixing or chain
  indexing. A `link` never crosses a workflow, so a `channel` sink/source pair sharing one
  channel `name` is reported separately as a `Topology::bridges` entry (`BridgeEdge`), outside
  either workflow's `edges`.
- `update_topology_from_config(&ServiceConfig, &Registry, &Topology, &HashMap<String, WorkflowTopology>)`
  (`src/service/topology.rs`): updates `Topology` on live reload, incrementing `version`, using
  newly built `WorkflowTopology` entries where available, and preserving `RuntimeInfo` for unchanged
  processor nodes.
  schema-agreement gate `ServiceBuilder::build` runs on every link (matching components and
  field-for-field identical Arrow schemas at both ends), and `validate_schema_fingerprint`: a
  cluster node refuses to start when the runtime's Arrow schema fingerprint differs from the one
  its persisted checkpoints were written with.
- `BuiltWorkflow::run`, `RunOptions`, `ClusterController`, `run_cluster` and `run_cluster_workflows`: runner entry points. `run(self, options:
  impl Into<RunOptions>) -> SaciResult<WorkflowStats>` dispatches on the workflow's own run mode:
  `RunMode::Stream` to the stream runner, everything else to the standalone runner
  (`standalone::run` and `stream::run` are `pub(crate)` and read `flow`, `batch_resume` and the
  run mode off the workflow, so neither takes a `ServiceConfig`). `RunOptions::new(control)` takes
  `impl Into<RunControl>`; `.live_stats(Arc<RwLock<WorkflowStats>>)` is the handle `/status`
  reads, `.state(Arc<RedbStateClient>)` the store processor state and source cursors persist to.
  `From<CancellationToken>` and `From<RunControl>` convert, so an uncontrolled run is
  `workflow.run(cancel)`. Both runners walk `BuiltWorkflow::nodes` directly: each pass fans one
  admitted chunk of a source's batch out to its `downstream` nodes, runs every processor in
  topological order, and stages/writes every sink. A stream workflow requires at least one source
  node and pulls them round-robin, one chunk per item; see the `FlowController` bullet below for
  what sizes a chunk. `WorkflowStats` and `NodeStats { id: Arc<str>, kind: &'static str, .. }` are
  the result and the per-node counters; the vector of node stats is cloned into a live handle
  only when the throttled publish fires, and into the result at each exit.
  `run_cluster` / `run_cluster_workflows` validate `node.data_dir` (`validate_data_dir`: a
  `raft-log.redb` without `bootstrap.lock`, a `node-id` naming another node, or a `removed.lock`
  refuses the start), start `ArrowRaftDriver`, and bind the peer listener eagerly, so a taken
  address fails at startup. A node whose `listen_addr` is not in `peers` joins through
  `join_through_seeds(seeds, deadline, cancel, join, admitted)` (`SeedJoin { Joined, Cancelled,
  Failed }`): each seed in turn, every attempt under the 30 s deadline and raced against cancel; a
  `Conflict` answer ends the join at once with `Failed` (start error `dynamic node {id} could not
  join through any seed: ...`); a
  seed that answers `Timeout` has admitted the node, after which the deadline no longer applies
  and `keep_asking` takes over: every `ADMITTED_RETRY_INTERVAL` (1 s) it first checks `admitted`
  (this node's own view: a leader is known and the node is a voter) and returns `Joined` on it,
  else re-sends the join to the seeds in rotation starting at the one that answered, until `Ok`
  or cancel; a `Conflict` answer ends it with `Failed`. On `Failed` or `Cancelled`
  `abort_unjoined_start(handle, driver_task, raft_server, data_dir, node_id)` stops the listener
  and driver, then reads the membership: when it lists the node it writes `bootstrap.lock` and
  `node-id`, prints
  `[saci cluster] the join was admitted; keeping the raft files` and deletes nothing; otherwise it
  deletes `raft-log.redb` and `cluster-app.redb` when no `bootstrap.lock`
  exists, so the next start passes `validate_data_dir`. Every dynamic joiner also runs
  `promote_joined_learner`, which re-sends a voter `join_member` while its role is `Learner`
  (a learner admitted before a failed start) and returns on `Voter`, `Removed` or a `Conflict`
  (logged `dynamic node {id} is a learner and cannot be promoted`). `mark_joined_when_led` takes
  the role receiver and returns without writing once the node is `Removed`. `bootstrap.lock` and `node-id` are
  written on **every** node once it first reports a leader, which is what makes a follower's own
  restart pass `validate_data_dir`. `ClusterController` exposes `members`, `join`, `leave`,
  `rebalance(Vec<Uuid>)` (width from `rebalance_width`: the local voter count on the leader, the
  leader's `request_membership` view on a follower, else `SaciError::Distributed`, HTTP 503),
  `exchange_router` and `instance_id` (`Uuid::from_u64_pair(NODE_INSTANCE_TAG, node.id)`, stable across restarts,
  the registered-batch runner's `RunnerConfig::instance_id`, reported by
  `GET /api/cluster/members`). `service/cluster/membership.rs` holds `NodeRole { Pending,
  Learner, Voter, Removed }`, `node_role` (voter, else learner, else `Removed` once the node was
  a member or its `evicted` flag is set, else `Pending`), `rebalance_due(auto_rebalance,
  is_leader, voter_count, rebalanced_width)` (due when the replicated
  `RedbSharedStore::rebalanced_width` differs from the voter count, so a new leader never
  re-proposes a done rebalance, and a cluster that has never rebalanced gets one rebalance from
  its leader at startup), `RebalanceGate`, `eviction_confirmed`, `EvictionProbe { after,
  interval }` (default `EVICTION_PROBE_AFTER` 10 s, `EVICTION_PROBE_INTERVAL` 5 s, both private),
  `probe_due`, `eviction_verdict`, and
  `contact_proven(&RaftMetrics)` (`last_leader_contact` set, or `leading_proven`: leader with
  `last_quorum_acked`, or leader as the only voter), `member_confirmed` and
  `membership_confirmed(replies, node_id, needed)` (at least `needed` replies, the
  `confirmation_quorum` of the own-log voters with this node counted when it is one, and among
  those at the highest term a peer that leads in its own view and lists this node as voter or
  learner, so a deposed leader answering alone settles nothing),
  `published_role(view, proven)` (an unproven
  `Voter`/`Learner` publishes `Pending`, so a restarted node runs nothing until the leader
  replicates to it; the watcher passes `proven && confirmed`: both latch, and `confirmed` starts
  true on a first start and false when `had_marker`, becoming true on a `Member` verdict or once
  `leading_proven`, because a heartbeat the leader began before it removed this node can land
  after the node restarted, and contact alone would publish a removed node as a voter),
  `spawn_membership_watcher(.., probe: EvictionProbe, had_marker)` (`had_marker` =
  `bootstrap.lock` existed at start), spawned unconditionally and held in an
  `AbortOnDropHandle`: it takes a probe's verdict the moment it lands (a `select!` arm, so a
  restarted member waits one round trip, not a tick; no verdict waits for the next tick, so a
  refused connect cannot spin), and every 500 ms it resyncs the exchange ring
  when voters or addresses change (skipped once `evicted` is set, so the ring a notice installed
  stays), publishes the role on a `watch`, and, under `auto_rebalance` on the leader, runs the
  rebalance proposal in a spawned task. `RebalanceGate::due(&mut self, width, now)` tracks the
  width itself and starts afresh when it changes; it holds a refused width
  (`SaciError::Configuration`, logged `auto-rebalance refused; not retrying until the voter
  count changes` at `error`) and backs other failures off 1 s doubling to
  60 s (`auto-rebalance failed; retrying with backoff` at `warn`, first failure only), both on
  `saci::cluster`. `probe_due(role, leaderless_for, since_last_probe, cfg, had_marker, confirmed)` (given the role of the
  node's own view, not the published one): a `Voter` or `Learner` that has not `confirmed` its
  membership probes at once and every pass (see `membership_confirmed` above); after that a
  `Pending` node with `had_marker` probes every `cfg.after`; a `Voter` probes
  once leaderless for `cfg.after`, then every `cfg.interval`; a `Learner` every `cfg.after`
  whatever it sees of a leader. The probe (`ask_membership(peers, node_id, confirm:
  Option<usize>)`, peers at their configured address first, `probe_peers`) sends
  `MembershipQuery` to every other voter at once and ends with `MembershipVerdict::Member` as
  soon as the replies so far satisfy `membership_confirmed` (only when `confirm` holds the
  `confirmation_quorum`, so a silent peer holds nothing up), else with
  `eviction_verdict(replies, asked, node_id)` once every
  peer answered or failed: `Some` only when more than
  half of the asked voters replied and a reply at the highest term is `eviction_confirmed` (the
  replying node is the leader in its own view and lists this node neither as voter nor as
  learner), so a deposed leader's lower-term view never evicts. On a `Removed` verdict the watcher pins
  the ring to that membership (`pin_exchange_members`) and sets `evicted`. After publishing
  `Removed` it keeps running until cancel: every `REMOVED_RING_REFRESH` (1 s) it asks the pinned
  ring's other members and re-pins when the verdict's voter ids differ from the ring's (ids, not
  addresses: the ring keeps the addresses this node was configured with, which the survivors never
  advertise), so a node that joined during
  the drain receives the removed node's outbox. `wait_for_raft_settled(handle,
  election_timeout_ms)` runs no probe (a node its own log lists as a voter starts as a
  `Follower`, so the first poll returns) and returns early once `evicted` is set. A driver
  shutdown interrupts a proposal still waiting to commit, and its
  caller gets `ArrowRaftDriver: reply channel closed`. The config's workflows split into at most one registered-batch
  workflow (exactly one `wasm` or `plugin` node and nothing else), run by `run_registered_batch`
  as a `DistributedRunner` loop only while the role is `Voter` (at-least-once, so the processor
  must be idempotent). On cancel it lets the running `run_with_shutdown` finish for up to
  `REGISTERED_BATCH_STOP_BUDGET` (10 s) before dropping it, and it logs an `Err` as
  `registered-batch run failed` (`error`, `saci::cluster`, `workflow`, `error`) only when the text
  differs from the last one logged, an `Ok` clearing it. DAG workflows run each as a
  `ClusterDagWorkflow::run` in
  `service/cluster/dag.rs`; all run under one `join_all` and sum through `ClusterStats::merge`
  (`iteration_errors` counts errors the DAG runner continued past). A DAG workflow reads its own
  sources on every voter, polling each in an owned future raced only against the stop token, so
  a blocked source stalls nothing; it arms a source only when its outbox is empty and the role is
  `Voter`, and paces sources with `FlowController` exactly like `continuous`. While the outbox
  holds more than `outbox_high_water` (`OUTBOX_HIGH_WATER`, 64 MiB) a pass admits no source rows
  and runs no processor that `feeds_exchange` (computed in `from_built` in reverse topological
  order: an outbound `partition_by` edge, an `operator:exchange`/`repartition`/`shuffle`
  connector, a `native` runtime, or a processor downstream that feeds it) or is an `entry_point`
  (one no edge targets), unless it owns rows: a link drained rows into it in this pass (`inbound`)
  or `has_pending_for_processor` holds rows for its exchange stage. Every link drains, gated or
  not, because the peer that filled a link's inbox may itself be gated on its outbox waiting for
  this node, so the overshoot is one inbox per stage; every sink link still moves, and a drain
  pass ignores the limit. The high water is read once per step. An entry-point processor runs on
  every non-drain pass, rows or not, and returns `ProcessorRun::Idle` when it delivered nothing,
  so an idle generator does not spin the loop. Every pass, drain passes included, flushes through
  `kick_flush`, which spawns `flush_outbox` into the `flush_tasks` `JoinSet` whenever
  `ExchangeRouter::has_flushable` says a target is idle and due, so a frozen peer blocks neither a
  pass, the drain budget nor the other peers' sends (each target has one sender at a time); the
  drain loop's no-progress sleep waits for the background sends, and `finish` aborts what is left
  and waits for the tasks to drop, which frees their targets. `kick_flush` and `finish` first
  reap finished tasks with `try_join_next` and log a `JoinError` as
  `exchange flush task failed` (`error`, `saci::cluster`). `interrupt` and the drain deadline
  are checked before a processor run touches its dataset, so a run cut short there has advanced no
  watermark; a started `run_batch` is never dropped (a
  native stage holds the dataset in `spawn_blocking`). A node runs through its `NodeState`, which
  the DAG keeps in memory and never persists. A routing decision that names a branch no link
  carries is logged as `routing decision names a branch no link carries (continuing)` (`warn`,
  `saci::cluster`) and otherwise ignored. The cluster DAG records no processor
  series itself (the runtime does, as in standalone). A peer slice for a sink whose component
  differs from the edge's is refused through `fan-out append error (continuing)`. The runner
  counts and continues past source, processor and append errors (`fan-out append error
  (continuing)` at `warn` on `saci::cluster`); a batch it cannot partition (`exchange
  partition error (dropping the batch)`, `warn`, `saci::cluster`, with `rows`) and an edge with
  `partition_by` that collected more than one component (`partitioned link carries more than
  one component (dropping the batch)`, `warn`, `saci::cluster`, with `components`; validation
  refuses such a link between processors with `partition_by carries {n} components ({list}); a
  partitioned link between processors must carry exactly one component`) both go through
  `count_dropped_batch` (node `errors`, `batches_failed`, `iteration_errors`, `pass_error`). It
  delivers processor-to-processor edges with the same
  component selection as `forward_into_evolved`/`forward_with_branch_override`, and inserts only
  `DistributedExchangeResource` (never `KeyPartition`), and only for a processor whose runtime may
  embed the exchange (`wants_exchange_resource`: a `native` runtime or an
  `exchange`/`repartition`/`shuffle` operator; wasm, plugin and sql nodes never read it). On stop it closes the workflow on the
  router, drains for up to `DRAIN_BUDGET` (10 s) without replaying dead letters, finishes sinks,
  and finishes sources only when everything drained (else it logs `undelivered rows at shutdown;
  sources not finished` at `error` on `saci::cluster` with `outbox_rows`, `inbox_rows` and
  `in_memory_rows`, so the input is read again on the next start; when everything drained but
  `flush_and_finish_all` reports a sink that failed `finish`, it logs `sink finish failed at
  shutdown; sources not finished`, `error`, `saci::cluster`, and drops the sources unfinished).
  On `NodeRole::Removed`
  the node logs `node {id} was removed from cluster membership; draining and stopping` (`warn`,
  `saci::cluster`), writes `removed.lock`, drains, and `serve` exits clean. `validate_data_dir`
  refuses that directory with `data_dir {dir:?} belongs to a node that was removed from the
  cluster; node ids are never reused: delete the data directory and start the node with a new
  node.id`. Cluster HTTP routes
  (`src/service/http/cluster.rs`): `GET /api/cluster/members` is always mounted in cluster
  mode (503 before the controller is set) and carries `poisoned_batches` (from
  `ClusterController::poisoned_batches`, a `spawn_blocking` read of the local replica, empty
  on a read error; every handler awaits it before building the answer) and no
  `partition_ordinal` once `ClusterController::is_evicted`, which
  `print_members` prints as `  poisoned batches: 3, 7`; `POST /api/cluster/{join,leave,rebalance}` only when
  `ServiceState::cluster_control` (from `http.control`; both it and `ServiceState::cluster`, a
  `ClusterSlot` that `run_cluster_workflows` fills, exist in every build); `MembershipError` maps to 404
  `NotMember`, 400 `LastVoter`, 409 `Conflict`, 503 `NoLeader`, 504 `Timeout` and `InProgress`, 400 `InvalidAddr`, 502 otherwise;
  a bad join `addr` or a non-UUID instance id is 400; a join for a node id and address the
  membership does not list and whose id is not a removed one (`ClusterController::removed_members`,
  a `spawn_blocking` read of the replica, so a removed node need not be listening to be refused
  with 409) first probes `request_membership(addr)` for 5 s and answers 400
  `nothing answers the SACI peer protocol` on failure; a failed probe and a refusal at an address
  that is no member's `forget_peer_pools` of that address, a member's pools stay; the three request structs are
  `deny_unknown_fields`; for join/leave axum answers 400 for invalid JSON, 415 without
  `content-type: application/json` and 422 for JSON missing or adding fields; `rebalance`
  reads raw bytes: empty is `{}`, a body without a JSON `content-type` is 415, a bad or
  unknown-field body 400, and it answers 504 when the rebalance takes over 25 s
  (`answer_rebalance`), 409 for
  `SaciError::Configuration` (refused), 503 for `SaciError::Distributed` (no leader, or
  leadership moved during a forward), 500
  otherwise; the router's 35 s timeout answers 408, which the CLI reports like its own client
  timeout (`no_answer_error`). `/status` JSON carries no `cluster`
  object. Shutdown aborts and awaits the listener, gauge and membership-watcher tasks
  (`stop_task`), signals the driver and awaits its task, because that task is what closes both
  redb files. The driver's `run_loop` returns only after `raft-log.redb` is closed:
  `Raft::shutdown` joins only openraft's core task, so the log store carries a oneshot sender
  declared after its `Database` (`ArrowRedbLogStore::open_signalling_close`) and the loop waits
  up to `LOG_CLOSE_TIMEOUT` (5 s) for it, which is what lets a node restart in the same process.
- `serve`, `ServeOptions` and `ServeExit` (`src/service/serve.rs`, re-exported from
  `saci::service`): `serve(config, builder, options) -> SaciResult<ServeExit>` is the whole startup
  the `serve` subcommand runs after it has loaded and checked the config: logging and the meter
  provider, the store, the dead letter queue registry, every workflow build, the HTTP control plane,
  the runners and the two-stage shutdown. It installs the process-wide tracing subscriber and meter
  provider, so it runs at most once per process. `ServeOptions { config_path: Option<PathBuf>,
  announce: bool, shutdown: Option<CancellationToken>, http_listener:
  Option<Arc<std::net::TcpListener>> }`: `config_path` is where the raw config
  bytes are stored beside the redb state (`None` stores nothing), `announce` prints the three
  stdout lines, `shutdown` stops the service as SIGINT and SIGTERM do, and `http_listener` is a
  bound socket served in place of `http.bind`. `serve` adopts it (`adopt_listener`: the `Arc` is
  unwrapped or its socket duplicated, then set non-blocking) and writes its address into
  `config.http.bind`; the `Arc` is what keeps the struct `Clone`. Without one,
  `resolve_http_listener` binds a port 0 `http.bind` once and `serve` serves that same socket, so
  the announced port cannot be taken between the bind and the serve; any other address is left to
  `serve_http`, inside the HTTP task, so its bind failure is logged (`http server failed`) and
  the service runs on. `serve_http(config, state, cancel)` binds `HttpConfig::bind` and calls
  `serve_http_on(listener, state, cancel)` (`src/service/http.rs`), the one place the router is
  served; a test or embedder that holds a listener calls `serve_http_on` directly, as the
  `http.rs` test helper does. `ServeExit::Clean` or
  `ShutdownBudgetExceeded`. `cli/commands/serve.rs` loads, checks capabilities, applies the flag
  overrides, calls `serve` and maps `ShutdownBudgetExceeded` to `std::process::exit(1)`.
  `ServiceConfig::load(path)` reads a file and calls `ServiceConfig::from_kdl(text)`, which holds
  variable substitution, parsing and `validate`; `ServiceConfig` implements `FromStr` through it.
- `RunControl`, `PauseGate`, `PauseHandle`, `LifecycleRegistry`, `WorkflowCommand` and
  `run_supervised` (`src/service/lifecycle.rs`, `service` feature): per-workflow start / stop /
  pause / resume / restart, standalone only. `BuiltWorkflow::run` takes
  `options: impl Into<RunOptions>`, whose `control` is a `RunControl`: the cancellation token plus the pause gate.
  `From<CancellationToken>` yields a gate that never parks and allocates nothing, which is what an
  uncontrolled run passes. There are two pause points, both between passes so staged
  batches, carry-over slices, flow controllers and window trackers all survive a park: the head of
  `standalone.rs`'s loop, just before its cancellation drain, and the head of `stream.rs`'s. Both
  pacing arms also skip their wait while a pause is pending, so an `every_ms` of a
  minute does not hold a `pause` request at `Pausing` for a minute. The two halves of the pair own
  opposite ends of both `watch` channels, so dropping either closes exactly one: a dropped
  supervisor releases a parked runner rather than stranding it, and a finished runner ends the
  supervisor's wait for an acknowledgement.
  `run_supervised(initial, &WorkflowSpec, cancel, live_stats, state, &RefCell<WorkflowFactory>,
  control)` is what `serve` (`src/service/serve.rs`) runs for each workflow: with `control` `None`
  it is exactly one `BuiltWorkflow::run`, and with `Some` it builds, runs, parks, drains and rebuilds
  the workflow in response to commands, sharing one `&RefCell<WorkflowFactory>` across every
  supervisor (all polled by the one `join_all` on one task, and the borrow never spans an await).
  A completed runner returns, so a `run "once"` service exits when its workflow does; a failed one
  parks only when it is controlled **and** restartable. `LifecycleRegistry::command` applies the
  transition table and waits up to `LIFECYCLE_ACK_BUDGET` (5 s) for the published state to reach
  the verb's target; `command_all` is that per workflow, concurrently, because ten workflows in
  sequence could take fifty seconds to answer. Desired state is process-local: a restarted
  `saci-service` starts every workflow as configured. See
  `docs/content/service/operate/workflows.md`.
- `FlowController`, `FlowSettings`, `FlowPlan`, `FlowControlConfig` and `FlowAdjustment`
  (`src/service/flow.rs`; `FlowControlConfig` is there too; all nine flow types re-exported from
  `saci::service`, along with `FlowOutcome`, `FlowSample`, `FlowMove` and `FlowCause`):
  per-source adaptive admission control `BuiltWorkflow::run` applies before every
  pass. The workflow carries its `FlowPlan`: the factory computes it with `FlowPlan::from_config`,
  and `BuiltWorkflow::builder(..).flow(..)` sets it for a hand-built one. A hand-built stream
  workflow with no plan gets `FlowPlan::stream_default()`, not `FlowPlan::default()`, which is the
  batch policy and carries no latency objective.
  Adjustment decisions land at the close of an adjustment epoch (`adjust_interval_ms`, 60000 ms
  default), never per pass: each epoch runs an A/B experiment between the incumbent size and
  one candidate a step away (`growth_factor`, 2.0), alternating arms pass by pass; the winner
  (`improve_threshold`, 0.05, judged on rows/second, needing `min_samples_per_arm`, 4, usable
  samples per arm) becomes the next incumbent. A loss flips the step direction; a step that
  would repeat the incumbent (a bound, or the congestion ceiling) turns around instead of
  proposing a dead experiment, so a controller at `max_rows` still tests smaller and one at
  `min_rows` still tests larger, except `min_rows == max_rows`, which has one admissible size
  and runs none. A search that stops moving rests: `settle_after_epochs` (3) consecutive
  deciding epochs that leave the incumbent alone put the controller into a run of
  incumbent-only epochs, doubling with each further settled epoch and capped at
  `MAX_REST_EPOCHS` (16), so a converged source probes in one epoch per seventeen instead of
  on half of its passes. A rest epoch is a normal-length epoch that never schedules the
  candidate and decides nothing, reported as `FlowAdjustment::Held` like any other
  non-deciding epoch. Resetting the streak: an epoch that moves the incumbent (only an
  experiment epoch can), any guard trip, and an incumbent found breaching
  `target_latency_ms` at a rest epoch's close; the last two also end a rest in progress, the
  guard on the pass that saw it and the objective at the boundary that measured it (checked
  every boundary, so a stream objective stays reactive). An epoch too thin to decide measured
  nothing and leaves the streak alone, and `settle_after_epochs 0` never
  rests. Safety is not paced: a chain error (a processor, a sink, a fan-out append)
  divides every source feeding it; a source's own drain error divides only that source; a
  chunk over `max_chunk_bytes` or a sink backlog growing on two consecutive passes divides too.
  What divides is always the larger of the arm under test and the incumbent, so a candidate
  that steps down and fails cannot discard a size that won a clean epoch. Each division
  abandons the epoch, remembers the failed size as a congestion ceiling (climbs back are
  additive, an eighth of the ceiling), and holds for `backoff_cooldown` (4) passes; `min_rows`
  has nothing left to divide to, so a guard tripping there holds the target and the search
  state instead, as the distinct `FlowAdjustment::HeldAtFloor`, still counted into
  `saci_flow_backoff_total`. `target_latency_ms` defaults per run mode (250 in stream, 0 in
  `continuous`/`interval`, an explicit value wins in either): a breaching candidate cannot win,
  and while the incumbent itself breaches, a smaller candidate wins regardless of throughput,
  so the search descends through ordinary epoch wins, not only a guard trip, until a size meets
  the objective or `min_rows` proves it cannot, at which point the whole rule is abandoned
  until a clean pass at the floor meets it again. `FlowControlConfig::validate` rejects (never
  clamps) an out-of-range key, naming it and, for a source's own block, that workflow and
  source id too.
  Every `FlowAdjustment` but `Held` carries a `FlowMove { from_rows, to_rows, cause }`, and
  `FlowCause` names the evidence: `Experiment` with both arms' rows per second,
  `LatencyObjective` with the breaching mean pass, `PassError`, `ChunkBytes` with the projected
  weight, or `SinkBacklog` with the newest backlog. That is what the runners turn into a
  `saci::inspector_wire::FlowDecision`; `flow.rs` itself stays pure arithmetic and formats no
  string.
  `FlowPlan::from_config` builds a plan in both modes, and the cluster DAG runner paces each
  source with one `FlowController` and the batch defaults, as `continuous` does; a cluster config
  whose only workflow is the registered-batch one refuses a non-default `flow_control`. `RunMode::Once`
  engages no controller, because a single pass must drain every source by definition.
  `flow_control { enabled #false }` restores drain-to-EOF iterations; `flow_control { rows N }`
  pins a fixed size and disables the search entirely. `Source::request_batch_rows` is the
  advisory counterpart `KafkaSource`, `NatsSource`, `PostgresSource` and `MariadbSource` act on; every other
  source is still governed, reshaped with a zero-copy `RecordBatch::slice`. The one exception
  is a source on a path to a windowed node (`windowing::reaches_windowed_node`, a reverse pass
  over `BuiltNode::window` and `downstream`): the credit stops the runner pulling the next
  arrival but never splits the one in hand, and the runner withholds `request_batch_rows`
  from it as well, because a windowed node observes event time at every pass boundary, so
  both a credit-sized slice and a credit-sized fetch would put a throughput measurement in
  its output. Such a connector keeps its configured `batch_rows`, no boundary is
  ever drawn inside an arrival, and `max_chunk_bytes` does not bound it. A source feeding both
  a windowed and a non-windowed node counts as windowed: both see the same `RecordBatch`. In
  `stream` those two suppressions leave the credit deciding nothing, so the stream runner builds
  **no controller** at all for such a source (`controllers[i] = None`, `RunMode::Once`'s
  shape in the standalone runner): no samples, no epoch experiment, no `saci_flow_*` series, and one
  `tracing::info!` startup line naming it. The batch runners keep theirs, because `remaining
  == 0` still ends the drain there, so the credit decides how many whole arrivals one pass
  merges in `continuous`/`interval` and its gauges stay meaningful; `flow_control { rows N }`
  or `enabled #false` on every feeding source pins that too.
  `crates/saci/tests/windowed_fetch_hint.rs` covers the withheld hint in both runners,
  and `standalone.rs`'s `a_windowed_path_source_publishes_{no_flow_target_in_stream_mode,
  a_flow_target_in_continuous_mode}` pin the two halves of the controller rule. See
  `docs/content/service/operate/flow-control.md`.
- `HealingSource`, `HealingSink`, `HealSettings`, `Rebuilder` and `HealConfig`
  (`src/service/heal.rs`, which holds `HealConfig` too): per-node self-healing, on by default.
  `RetryingSource`/`RetryingSink` re-drive the *same* instance; this layer replaces it. After
  `after_failures` (3) consecutive failures the node schedules a rebuild for `base_delay_ms`
  (1000) out, growing by `multiplier` (2.0) to `max_delay_ms` (60000) with `jitter` (0.1), and
  `max_attempts` (0) never gives up. `heal_if_due` runs at the **head** of the next
  `next_batch`/`write_batch` and never sleeps, so a down connector adds nothing to the item
  path and the runner's own pacing is what lets the deadline elapse. It drops the old instance
  **before** calling the factory, so an exclusive resource (a bound listen port, an open file
  handle) is released first, which also means a failed rebuild leaves the node holding nothing
  and every call returns `"<node>: connector is down: ..."` until the next attempt lands. A
  rebuilt instance whose `schema()` differs from the one pinned at construction is discarded and
  counted as a failed heal, because `validate_workflow_graph` checked the graph against the
  pinned one. The state machine is `Healthy` / `Failing{n}` / `Scheduled{attempt,at}` /
  `Probing{attempt}` / `Exhausted`; `Probing` is the half-open probe that stops a flapping peer
  being rebuilt at the base delay forever, because a failure there resumes the backoff instead
  of re-counting `after_failures`. `at` is a `tokio::time::Instant`, so a paused test clock
  controls it.
  `Rebuilder` is the single connector-construction path: `build_source_node`/`build_sink_node`
  build the initial instance through it too, so a heal cannot drift from the first build. It
  captures `Arc<Registry>` plus the node's `connector` name, `config`, bound codec, channel
  bridge and `Option<RetryMode>` (`None` when the workflow's effective run mode is `stream`, so
  a stream-mode source gets no `RetryingSource` wrapper; see `retry_sources` in `builder.rs`).
  Which nodes are reached is the connector's answer, not a list here: `builder::resolve_heal`
  consults `Connector::rebuild(role, &config)` for that node's own config.
  A `Rebuild::No` on a node that declares its **own** `heal` block is a load-time configuration error
  (`workflow 'w' sink 's': heal is not available for connector 'T': <reason>`); the same answer under
  an inherited policy silently skips the node, because a channel half appears in most
  multi-workflow configs and an inherited policy is not a request by name.
  `ServiceConfig::validate` allows `heal` in both standalone and cluster DAG modes. Log lines ride `sampling::HEAL_TARGET` (`saci::heal`), one of five always-on
  `EnvFilter` directives beside `saci::flow_control`, `saci::windowing`, `saci::dlq` and
  `saci::cluster`, and are
  never sampled. `Healer` also carries a `recovered: Arc<AtomicBool>`, latched in `success()`'s
  `Probing` arm and read through `HealingSink::recovered_flag`, which `build_sink_node` puts on
  `BuiltNode::heal_recovered`: the dead letter queue swaps it to replay the moment a sink comes
  back rather than waiting out its own backoff. See
  `docs/content/service/operate/self-healing.md`.
- `DeadLetterQueue`, `DlqShared`, `DlqRegistry`, `ReplayFilter`, `DlqError` and `DlqBlock`
  (`src/service/dlq.rs`, which holds `DlqConfig`, `DlqBlock` and `DlqReplayPoint` too): the per-workflow store for a batch a sink
  refused. Opt-in through a `dlq` block, which parses in three KDL shapes (`dlq`, `dlq "redb"`,
  `dlq "redb" { ... }`) because `DlqConfig`'s hand-written `Deserialize` accepts the scalar form
  the derived one would refuse. `DLQ_STORES` is the table of three stores, each a connector pair
  plus an `exclusive` and a `confirms_end` flag: `redb` (the default, exclusive, end confirmed,
  `RedbSink`/`RedbSource`), `nats` (end confirmed, JetStream only, refused on core NATS because
  it is at-most-once) and `kafka`, whose `stop_at_end` drain also ends on an elapsed
  `poll_timeout_ms` window, so its end of stream confirms nothing and a replay of it never sets
  `known`.
  One letter is one row of `envelope_schema()`, eight columns derived from `ENVELOPE_FIELDS` so
  the Arrow schema and the `field` lines both halves are built with cannot drift; the refused
  batch rides in `payload` as one Arrow IPC stream, the one format that round-trips a `Binary`
  column and schema metadata. `half_config` is the merge: the block's shared keys, that half's
  own block over them, the injected defaults where a key is still absent, then `field` lines
  unconditionally. `reason_of` unwraps `RetryExhausted` recursively, so the grouping key does
  not carry the varying attempt count.
  `record` runs inside `write_staged` (both runners) and never fails outward: a store that
  cannot take a letter counts `saci_dlq_letters_lost_total` and says so, because nothing is
  buffered in memory. `at_head`/`at_tail` are the two replay points a `replay` key selects, both
  inline between passes, so `record` and `replay` never overlap. `maybe_replay` runs on
  `Startup` (the first pass), `Heal` (any sink's recovered flag), `Schedule`
  (`HealSettings::default().delay_for(auto_attempt)`, so one second doubling to a minute),
  `Manual` and `Purge`; a cancelled token, and a store this process has read through and left
  empty, skip every trigger but a request, so a shutdown never opens a store and a drained
  queue costs no exclusive open per pass. A replay that errored schedules the next one whether
  or not it retained anything, because a queue that learnt nothing about its store has no other
  trigger left. An exclusive store finishes its sink half before the drain, so the source half's
  `Source::finish` delete has to run **before** `retained` is written back and the sink half
  rebuilt; that rebuild ignores the record half's backoff, which describes a store the source
  half has just read through. Every source half consumes a window at the head of the next fetch,
  so `drain` cuts `retained` back to the start of the window it was reading on an early exit
  (cancellation, a row `Letter::from_row` refuses) but not on a `next_batch` error, where that
  next fetch has already run: the brokers commit or ack there and `RedbSource` pops the finished
  key in the same call, before the open that can fail. `rewrite` applies the same retirement to
  the record half, which carries `RetryConfig::default()`: the first write-back the store refuses
  ends the loop, drops the instance, schedules its backoff and counts every letter from there on
  lost, rather than paying four attempts over 700 ms per letter. A crash
  inside a replay loses letters a working store would have kept: redb loses the ones that failed
  again in the window between the delete and the write-back, and a broker loses the same window.
  Within one drain, a sink that refused once is retired for the rest of it: every later letter
  for it is retained unattempted, so a thousand letters against a dead sink do not pay that
  sink's retry policy a thousand times inline in the pass. A payload that will not decode
  against its sink's current schema is written back with the decode failure as its `reason`
  rather than ending the drain, which would leave its entry at the head of the store blocking
  every letter behind it. A `Purge` discards each fetched window without decoding it, so a row
  `Letter::from_row` refuses never blocks emptying the store; a row the source half's own
  codec refuses still fails in `next_batch`, before any trigger is consulted.
  Both halves are built in `DeadLetterQueue::build`, the source one built and dropped again, so
  a key either half refuses is a load-time error rather than something the first replay finds.
  Log lines ride `sampling::DLQ_TARGET` (`saci::dlq`) at `warn`. `DlqRegistry::from_config` is
  the shared half `serve` (`src/service/serve.rs`) builds before the workflows and `ServiceBuilder::dlq_registry`
  hands to every build, so the control plane and the runner read one summary. A library embedder
  with no registry gets a private `DlqShared`. See
  `docs/content/service/operate/dead-letter-queue.md`.
- Backfill, cursor reset & live hot-reload (`src/service/backfill.rs`, `src/service/serve.rs`,
  `src/service/lifecycle.rs`): `parameterize_workflow` substitutes `${start_date}`, `${end_date}`,
  and custom `${KEY}` params into workflow configs while forcing `RunMode::Once`; the params
  reach the raw KDL through `ServiceConfig::from_kdl_with_overrides`, which inserts each value
  literally (`\` and `"` escaped, no `${..}` re-expansion; `config::from_kdl_str_with_literals`);
  `apply_time_window` wraps sources with `TimeWindowSource` to filter batches against `time_field`
  within `[start_date, end_date]` (a batch wholly outside the window comes back empty, so the
  runner can drain the inner source's corrupt records; it forwards `set_skip_corrupt`,
  `drain_corrupt`, `seek` and `position`). `prepare_backfill` builds the second instance beside
  the live one under its own namespace: workflow id `backfill/{id}`, node ids `{node}#backfill`,
  so its processor state, metrics and checkpoints never meet the live workflow's, and with no
  dead letter queue, inspector or lineage. `--reset-state` clears that namespace's priors first;
  otherwise it continues from the previous backfill's. `backfill_conflicts` answers
  `LifecycleError::Conflict` (HTTP 409) when a node has the same id, connector and config as a
  live one and `exclusive_reason` says instances of its connector exclude each other, or when a
  source would share the live source's external read position (`shared_position`: `kafka`
  `group_id`, default `saci`, plus `topic`; `nats` `durable_name`/`consumer_name`; `name` plus
  `offset_table` for `postgresql`, `mariadb`, `turso`, `clickhouse`; `file` `state_path`). That
  classifier (`builder.rs`) answers per built-in connector and role: `channel` always, `file`
  sinks, `redb`, listening sources (`tcp`/`udp`/`peer`, `http-listen`, a push `otlp-*` source)
  yes; `file` sources, `kafka`, `nats`, the databases, `s3`, `http`, `clickhouse`, `tcp`/`udp`/
  `peer` sinks and pull or sink OTLP no; any connector this crate does not ship is assumed
  exclusive. A backfill runs beside the live runner and survives its stops, restarts and
  reloads; a second request while one runs is also a 409. `saci-service backfill --local` runs
  one backfill from `--config` through `prepare_backfill(None, ..)` and coordinates with nothing.
  A cursor reset (`LifecycleRegistry::reset_cursors`, `SupervisorAction::ResetCursors`) is applied
  by the workflow's supervisor while no runner exists: a `Running`, `Pausing` or `Paused` workflow
  is stopped, reset and restarted, a `Stopped` or `Failed` one is reset where it stands, and a
  second reset while one is pending answers `Conflict`. In
  standalone mode, `serve` runs `run_standalone_with_reload` with a `FuturesUnordered` supervisor
  loop, servicing both `POST /api/reload` (`POST /api/service/reload`) and Unix `SIGHUP`. A reload
  compares workflow JSON specs + `.wasm`/`.so` artifact mtimes + global settings, then runs in
  stages: factory settings and the dead letter queue registry follow the new config; every added
  and changed workflow is built before anything stops (an error answers 400 and
  `restore_settings` puts the factory back; a changed `store` block is refused up front, since
  the `RedbStateClient` stays on the old file); a changed workflow whose new definition needs what
  the running instance holds (`reload_blockers`: an exclusive connector resource, a plugin
  library path, a `dlq` store) cannot be built beside it, so it is sent as
  `ReloadPlan { spec, swap: Swap::StopFirst { previous, settings } }`: the supervisor stops the
  old runner, builds, and on a build error restores the settings, restarts `previous` and answers
  the reload with that error, while earlier stop-first swaps are swapped back, newest first; every
  other changed workflow is sent as `Swap::Prebuilt`, which the supervisor swaps in with no build
  after its old runner stops, and a `Stopped` workflow keeps the new definition for its next start
  and stays stopped. With the control plane off (`http { control #false }`) there is no supervisor,
  and `swap_unsupervised` does the same stop, build and restart-previous on a build error. Past
  that point the reload is committed: removed workflows drain, added ones
  start, `DlqRegistry` (`sync_with_config`), `AlertDispatcher` (`update_config`) and lineage
  follow, `Topology` updates, and the reloaded KDL bytes persist to `RedbStateClient`. A step that
  fails after the commit is collected, the remaining steps still run, and the reload then returns
  the collected errors as its error. `apply_reload` answers `ReloadError::Rejected` (nothing
  changed, `LifecycleError::ReloadFailed`, HTTP 400) or `ReloadError::Applied` (committed,
  `LifecycleError::ReloadPartial`, HTTP 500). A reload body runs a client's configuration, so it
  needs `http { reload_body #true }` (`HttpConfig::reload_body`, read once at startup into
  `LifecycleRegistry::reload_body_allowed`); without it a non-empty body answers 403 and an empty
  one re-reads the config file.
- HTTP control plane: `/health`, `/ready`, `/metrics`, `/status` (axum-backed, prefers dynamic
  `LifecycleRegistry::standalone_entries()` with fallback to `state.standalone_stats`), plus the inspector's
  `/api/*` and `/ui` when `observability.inspector.enabled` is set, plus `GET /api/workflows`,
  `GET /api/workflows/{id}`, `POST /api/workflows/{id}/{start,stop,pause,resume,restart}`,
  `POST /api/workflows/{id}/backfill`, `GET /api/workflows/{id}/cursors`,
  `POST /api/workflows/{id}/cursors/reset`, `POST /api/reload`, `POST /api/service/reload`, and
  `POST /api/service/{start,stop,pause,resume,restart}` (`src/service/http/lifecycle.rs`) when
  `ServiceState::lifecycle` is `Some`, which `serve` sets in standalone mode under
  `http { control #true }` (the default). The backfill, cursor-reset and two reload routes come
  from `lifecycle::long_routes()`, merged after the 10 s `TimeoutLayer` is applied, so they have
  no server timeout. Every one of those groups is
  **merged** rather than gated inside a handler, so a disabled inspector or a service with no
  lifecycle registry 404s instead of answering 403. A per-workflow `POST` answers `200` once the
  transition settled, `202` while it is still in progress, `404`/`409`/`503` for the three
  refusals, each a `{"error": ...}` body. A `/api/service/` verb answers a
  `saci::inspector_wire::ServiceLifecycleReport` (`applied`, `refused`, `settled`) and reserves
  `409` for the case where not one workflow accepted it: a verb some workflows cannot take still
  moves the rest, which is the whole point of one operator action over a per-workflow script.
  `/api/service/` is a separate path rather than a reserved id, because `pause` is a legal
  declared workflow id. `/status`'s standalone entries carry `state` when the registry is present.
  `POST .../backfill` answers `200` with the report once the backfill ends (no server timeout),
  `400` for a parameter, build or run error, `404`, `409` for a backfill already running or one
  that would share an exclusive resource with the live workflow, and `503` when the supervisor is
  gone or shutdown interrupted it; `GET /api/workflows` lists a running backfill under `backfill`
  (`WorkflowStatus::backfill`). `POST .../cursors/reset` answers `200` with a `CursorResetReport`
  (every `seeks` entry `pending`; `GET .../cursors` shows `rewound` or `unsupported` once the
  restarted workflow applied them), `404`, `409` for a reset already in progress, and `503`
  with no `store "redb"`.
- Dead letter routes (`src/service/http/dlq.rs`): `GET /api/dlq` and
  `GET /api/workflows/{id}/dlq` merged when `ServiceState::dlq` is `Some`, which `serve` sets
  from a non-empty `DlqRegistry`; `POST /api/workflows/{id}/dlq/{replay,purge}` merged only
  alongside the lifecycle registry, because a replay runs inside a live runner. `replay` takes an
  optional `DlqReplayRequest` body (`sink`, `reason`), and an absent body is `{}`. A `POST`
  answers `200` with a `DlqReplayReport` once the replay ran, `202` with the current `DlqSummary`
  after `DLQ_ACK_BUDGET` (5 s) while it is still queued, which is the normal answer for an idle
  workflow, `404` for a workflow with no queue, `409` for one that is not `Running` or already
  has a request waiting, and `503` when the runner dropped its end.
- `init_logging(&ObservabilityConfig, node_id) -> (TelemetryGuard, Option<Inspector>)`: installs the
  subscriber and, when `observability.otlp_endpoint` is set, the OTLP span exporter (with no SDK
  sampler: the layer only receives what `Sampler` kept). The `Inspector`
  is `None` when capture is disabled, in which case no capture layer is installed at all. The caller
  **must** `telemetry.shutdown().await` before exit; dropping the guard does not flush, because
  `set_tracer_provider` keeps a clone in a process-lifetime static.
  `env_filter_for(log_level, rust_log)` is what builds the filter:
  `saci=<log_level>,tower_http=<log_level>,error` when `RUST_LOG` is unset or unparsable, plus the
  five always-on directives `add_directive` appends last, `saci::flow_control=info`,
  `saci::windowing=warn`, `saci::heal=warn`, `saci::dlq=warn` and `saci::cluster=warn`, which a `RUST_LOG` cannot replace (a longer
  target beats the `saci`
  prefix, so the lines pass under `log_level "off"` and `RUST_LOG=off` alike).
- `Sampler`, `FLOW_CONTROL_TARGET`, `WINDOWING_TARGET`, `HEAL_TARGET`, `DLQ_TARGET` and
  `CLUSTER_TARGET` (`= crate::distributed::CLUSTER_LOG_TARGET`, the target every cluster line an
  operator must see rides: exchange send, re-route and partition failures, multi-component
  partitioned links, peer batches an exchange stage dropped for their schema, auto-rebalance
  refusals, poisoned batches, state over the checkpoint cap, registered-batch run failures,
  membership changes that failed after their caller timed out, unanswered removal notices,
  undelivered rows at shutdown, this node's removal)
  (`src/service/sampling.rs`): the per-layer
  `tracing_subscriber::layer::Filter` the format, inspector and OTLP layers share, so stdout, the
  dashboard and the collector see one sampled stream; `SpanMetricsLayer` sits outside it because
  metrics are not sampled. `observability.error_sample_ratio` governs `Level::ERROR`,
  `observability.sample_ratio` everything below it, and both default to `1.0`, which is a
  passthrough (`Interest::always` on every callsite, no accumulator touched). `Ratio` is a
  deterministic 32.32 fixed-point accumulator, not an RNG, so a ratio is exact in the long run and
  reproducible in a test. The decision is made once per root: `Context::current_span` reads the
  registry's unfiltered current span and `Context::span` answers `None` for one this filter
  dropped, which is what distinguishes a kept parent from a dropped one; `lookup_current` must not
  be used, because it walks past a disabled ancestor. A span with an explicit `parent:` is
  invisible to `Filter::enabled`, which is why the runners build their per-item children inside
  `batch_span.in_scope(...)`. `never_sampled` bypasses both ratios for `FLOW_CONTROL_TARGET`
  (`"saci::flow_control"`), `WINDOWING_TARGET` (`"saci::windowing"`), `HEAL_TARGET`
  (`"saci::heal"`), `DLQ_TARGET` (`"saci::dlq"`) and `CLUSTER_TARGET` (`"saci::cluster"`).
- Flow-control log lines (`src/service/runner.rs`'s `log_flow_start`, `record_flow_decision`,
  `log_flow_finish`, both runners): `flow control starting` per governed source at controller
  construction, `flow control decision` per episode, `flow control finished` per governed source at
  runner exit, all INFO on `FLOW_CONTROL_TARGET`, so neither `log_level` nor a ratio can silence
  them. `FlowEpisode` carries the `adjustments` and `backoffs` totals the finish line reports; the
  decision line and the inspector record share one formatted `reason`.
- `SpanMetricsLayer`: turns each `pipeline.stage` span into a `saci_stage_duration_seconds` sample.

- Schema Evolution (`crates/saci/src/schema.rs`, `io/cast.rs`, `service/config/workflow.rs`,
  `service/validation.rs`, `service/heal.rs`, `service/runner.rs`, `dataset/{append,forward}.rs`):
  `EvolutionPolicy` (`strict`, `compatible`, `additive`, `widen`, or explicit flags
  `add_nullable_columns`, `drop_extra_columns`, `widen_types`), `can_widen_type`,
  `check_schema_compatibility`, and `evolve_batch` adapt batches across links, datasets, and
  healed sources/sinks (`HealingSource`/`HealingSink::with_evolution`). Configured in KDL via
  `schema_evolution` on `workflow`, `source`, `sink`, or `link` (`SchemaEvolutionConfig`); defaults
  to `"strict"`. An edge resolves link, then the `from` source's own setting, then the `to` sink's
  (`builder.rs` `node_evolution`, so an explicit node `"strict"` wins), then workflow, then strict.
- Source Corrupt-Record Isolation & Data Quality (`service/config/workflow.rs`, `service/dlq.rs`,
  `service/operator_builder.rs`, `operators/quality.rs`, `operators/expr.rs`):
  `SourceSpec::on_corrupt` (`CorruptRecordPolicy::{Fail, Drop, Dlq}`) configures
  `ConnectorContext::skip_corrupt` and `Source::{set_skip_corrupt, drain_corrupt}` so malformed
  records in `ndjson`/`csv`/`avro` streams or messages either fail the batch, drop silently, or
  route via `DeadLetterQueue::record_corrupt`. Row-level processor validation uses
  `operator kind="quality"` (alias `"assert"`) backed by `DataQualitySystem` and checkpointable
  `DataQualityState` (`not_null`, `not_empty`, `regex`, `range`, `in_set`, `unique`, `check` SQL
  expressions including `~`, `~*`, `!~`, `!~*`, and `REGEXP_LIKE`/`REGEXP_MATCH`), routing valid
  rows (`valid` branch / `into`) and offending rows (`quarantine` branch / `quarantine_into`, with
  optional `__dq_rule`, `__dq_column`, `__dq_reason` when `diagnostics=#true`).
- OpenLineage / Data Catalog (`src/service/lineage.rs`, `src/service/http/lineage.rs`):
  top-level `lineage` config block (`LineageConfig`: `enabled`, `endpoint`, `namespace`,
  `job_prefix`, `api_key`, `emit_on = "lifecycle" | "pass"`, `timeout_ms`). `build_service_lineage`
  and `build_workflow_lineage` compute dataset schemas, redacted connector URIs, and transitive
  `columnLineage` facets across operators and runtimes; `LineageDispatcher` buffers recent
  `OpenLineageEvent`s (`START`, `RUNNING`, `COMPLETE`, `FAIL`, `ABORT`), POSTs asynchronously to
  `endpoint`, and serves `GET /api/lineage` and `GET /api/workflows/{id}/lineage` on
  `ServiceState::lineage`.

CLI subcommands (`src/service/cli.rs`, command modules in `src/service/cli/commands/`): `serve`, `validate`, `status`, `cluster init`,
`cluster status`, `cluster members`, `cluster join`, `cluster leave`, `cluster rebalance`,
`backfill` (`--start`, `--end`, `--time-field`, `--param KEY=VALUE`, `--reset-state`, `--url`, `--local`),
`cursor list`, `cursor reset` (`--source`, `--to`, `--to-unix-ms`, `--items-processed`, `--keep-priors`), and `reload` (`--file`, `--url`). `--config`/`-c` (env `SACI_CONFIG`) is the only global option and defaults to `saci.kdl`, so `saci-service serve`
needs no flags; a missing file surfaces as
`error: Configuration error: reading config file saci.kdl: <os error>` with exit code 1. `serve` takes
`--node-id` (env `SACI_NODE_ID`), `--bind <ADDR>` (env `SACI_HTTP_BIND`, replaces `http.bind` whole),
`--log-format`, `--log-level` and `--otlp-endpoint` (envs `SACI_LOG_FORMAT`, `SACI_LOG_LEVEL`,
`SACI_OTLP_ENDPOINT`). `status` and `cluster status` take `--url <URL>` (env `SACI_URL`); with no
`--url` they load `--config` and use `http://{http.bind}`, and a failed load is
`pass --url, or --config pointing at the node's config`. A cluster node prints `node {id}  mode=cluster`
and the `/status` JSON carries no `cluster` object.

`validate` sorts a declared connector name the registry does not hold into two kinds. A name in
`BUILTIN_CONNECTOR_FEATURES` is a connector this crate ships whose feature is off, which no
serve-time registration can supply: `ERROR:` on stderr naming the feature, and exit 1 in every
mode, `--strict` included and irrelevant to it. Any other name may be a user-defined factory
registered at serve time, so it stays `WARNING:` plus the `NOTE:` line and exit 0, and `--strict`
is what promotes it to exit 1. `--connectors-only` follows the same split.

`serve`'s shutdown is two stages sharing one deadline, `SHUTDOWN_BUDGET` (30 s), taken the moment
either the signal or a runner exit fires (`src/service/serve.rs`). The runner future
is `pin!`ed rather than moved into the signal `select!`, so the signal arm goes on awaiting it
under `timeout_at(deadline, ..)`: `wait_for_signal` has already cancelled the root token every
runner polls, so that await is what runs each runner's own drain, `flush_and_finish_all` plus
`log_flow_finish`. Dropping it, which a bare `select!` arm does, abandons both. The task drain
(`ShutdownCoordinator`) then gets whatever is left of the deadline for the HTTP and watchdog
handles. Overrunning at either stage is `tracing::error!` plus `Ok(ServeExit::ShutdownBudgetExceeded)` from `serve`, which the CLI turns into `std::process::exit(1)`, so the
clean-stop line is never printed for a stop that was not a drain. That line,
`saci-service stopped cleanly`, is a `println!` gated on `ServeOptions::announce`, not a `tracing::info!`, because three docs pages
call it the proof a stop was a drain and the default `log_level="error"` would swallow an event;
it pairs with the `saci-service listening on <addr>` banner, a `println!` for the same reason.

## Observability (`src/metrics.rs`, `src/service/span_metrics.rs`)

Thirty-six series, thirty service and six `saci_processor_*`, each with a real writer. The
full table of series to writers lives in `src/metrics.rs`'s module doc.

Every series that belongs to a node or a workflow is recorded once per event, under that id. There
is no unattributed copy: a process-wide total is `sum()` over the attribute. The keys are
`saci::inspector_wire::SOURCE_ATTR` (`source="<id>"`) for `saci_source_rows_total`,
`saci_source_batches_total` and `saci_flow_backoff_total`; `SINK_ATTR` (`sink="<id>"`) for
`saci_sink_batches_total`, `saci_sink_rows_total` and the sink-side heal and dead-letter counters;
`PROCESSOR_ATTR` (`processor="<id>"`) for the six `saci_processor_*` series; and `WORKFLOW_ATTR`
(`workflow="<id>"`), the one key that names a workflow rather than a node, for
`saci_workflow_passes_total`, `saci_workflow_pass_errors_total` and
`saci_workflow_batches_poisoned_total`. `saci_processor_custom`
carries both `metric` and `processor`, sorted by key: `[("metric", <name>), ("processor", <id>)]`.
`saci_processor_rows_out_total` takes a second attributed form, `processor="<id>", branch="<name>"`
(`BRANCH_ATTR`), written by `ProcessorMetrics::branch_rows` per labelled outbound edge: the
same instrument, no new series, and one more form that must not be summed with the node's own: a
total over processors selects `branch=""`.
`saci_flow_target_rows` and `saci_flow_throughput_rows_per_second` are gauges under
`SOURCE_ATTR`, `saci_sink_pending_rows` is one under `SINK_ATTR`, and
`saci_window_watermark_seconds` plus `saci_window_late_arrivals_total` are two under
`PROCESSOR_ATTR`, and `saci_dlq_letters_pending` is one under `WORKFLOW_ATTR`: summing any of them
across nodes is meaningless, because a target, a rate, a backlog, a watermark, the
arrivals one watermark rejects, or a queue depth each belong to exactly one node or workflow.
`saci_connector_heals_total` and `saci_connector_heal_failures_total` are written by
`HealingSource`/`HealingSink` in `src/service/heal.rs` per rebuild of a failing connector, under
`SOURCE_ATTR` or `SINK_ATTR` depending on which half the healed node is. A rebuild attempt lands
in exactly one of the two, so their sum is every attempt and their ratio is whether the connector
is coming back. `saci_dlq_letters_recorded_total`, `saci_dlq_rows_recorded_total`,
`saci_dlq_letters_replayed_total` and `saci_dlq_letters_lost_total` are counters under
`SINK_ATTR`, written by `DeadLetterQueue` in `src/service/dlq.rs` per batch a sink refused and per
letter a replay delivered or the store dropped.

`saci_window_late_arrivals_total` is the one series that names a condition rather than a
quantity of work: `WindowTracker::advance_from` classifies each arrival against
`watermark - allowed_lateness_ms` and counts every one whose newest timestamp falls below it,
which is an arrival the node's windowing logic drops whole. The counter takes every one; the
log takes one line per run, on the `saci::windowing` target
(`crate::service::sampling::WINDOWING_TARGET`), enabled at `warn` by an always-on `EnvFilter`
directive and bypassing both sample ratios, like `saci::flow_control`. A run must be
`BEYOND_LATENESS_RUN_TO_REPORT` (4) consecutive unusable arrivals before it reports, and any
usable arrival clears it: one lagging fan-in peer alternates with the leading peer's usable
arrivals, so ordinary skew is counted but never reported. The condition is what a dead sink
downstream of a windowed node looks like: a producer restarted with rewound event time, a
replay, or one far-future timestamp, with every other number reading healthy. It clears itself
once event time climbs back past the watermark, so the blackout lasts about as long as the
previous run of the stream did. See
`docs/content/service/processors/windowing/_index.md`'s "When the sinks go quiet".

A sink's rows counter is what makes a sink's throughput readable: a batch is whatever row count
the upstream handed over, so `saci_sink_batches_total` alone moves with the admission
target rather than with the data. `saci_sink_pending_rows` is the same number the adaptive flow
controller reads as congestion, taken from `Sink::pending_rows`; a sink that answers `None`
records nothing rather than zero.

`Instruments` is the process-global set of instruments. `Instruments::{workflow,source,processor,sink}(id)`
bind a handle (`WorkflowMetrics`, `SourceMetrics`, `ProcessorMetrics`, `SinkMetrics`) holding
`&'static Instruments` and one `[KeyValue; 1]`, so a write builds no attribute. With `metrics` off
each handle is a zero-sized type with the same `#[inline]` empty methods, the dual-impl shape of
`crates/saci/src/connector/postgresql/metrics.rs`. A handle is bound once per node: the standalone
and stream runners bind one per node beside `ids`, `ClusterDagWorkflow::from_built` binds its
workflow handle and, through the same `Nodes::from_built`, one per node, `DistributedRunner::new` binds its workflow and
source handles, `Healer` in `src/service/heal.rs` binds the healed node's, `DeadLetterQueue` binds
its workflow's and one per sink a letter names, and `WasmPipelineRuntime::with_identity(workflow_id,
processor_id)` and `NativePluginRuntime::with_identity` bind the processor handle (set by
`ServiceBuilder` from the node's own id) that `HostState.metrics` carries into a `host-io::metric`
call. A bare node id is a sound attribute because `ServiceConfig::validate` enforces node ids
unique across every declared workflow.

Four constraints that are not visible from a call site:

- Instruments bind to whichever meter provider is installed when they are first built, so
  `saci::metrics::init()` must run **after** `opentelemetry::global::set_meter_provider`.
- The Prometheus exporter is built with `without_counter_suffixes()`. Instrument names already end
  in `_total`; without it the endpoint exports `saci_workflow_passes_total_total`.
- Installing a meter provider is a process-global one-shot, and many `saci` lib tests write
  metrics. A lib test that asserts on a series reads `crate::metrics::test_registry()` rather than
  installing its own; an integration test that needs its own provider gets its own test binary,
  which is why `tests/metrics_series.rs` and `tests/processor_metrics.rs` hold one test each.
- `saci_stage_duration_seconds` is derived host-side from the `pipeline.stage` span a native
  `saci::Pipeline` opens per system, because the engine modules carry no metrics dependency and
  `RunStats` has no per-system breakdown. The `EnvFilter` is subscriber-wide, so a filter
  suppressing `saci::pipeline` spans also stops that histogram.

`host-io::metric` names come from processor code, so distinct names are capped at
`MAX_PROCESSOR_METRIC_NAMES` (256) and further names are dropped after one warning. The native
plugin ABI's `metric` callback is the counterpart of `host-io::metric` but writes no series;
`NativePluginRuntime` records the five per-batch `saci_processor_*` series exactly as the wasm
host does, and `saci_processor_custom` stays empty for a plugin.

## In-process inspector (`src/inspector/`, `inspector` feature)

Everything the `/api/*` endpoints and the `/ui` dashboard read, captured and served without a
collector, a scraper or external storage. Nothing leaves the process.

- `TimeBoundedBuffer<T>` (`buffer.rs`): a `RwLock<VecDeque>` bounded by **both** a TTL and a hard
  entry cap, drained on every `push` inside the write lock the pusher already holds. Capacity
  evictions are counted and surfaced as `buffers.dropped`; TTL expiry is not, because that is the
  buffer working as configured. A poisoned lock is recovered with `PoisonError::into_inner`, never
  unwrapped: a panicking consumer must not disable telemetry.
- `InspectorLayer` (`layer.rs`): one `tracing_subscriber::Layer` capturing spans **and** events in a
  single pass, installed by `init_logging` on the existing registry. A second span pipeline would
  double-instrument every span the engine opens. Processor code reaches `tracing` through the WIT
  `host-io::log` import, so field content is untrusted: values are truncated at `MAX_FIELD_BYTES`
  (512), records capped at `MAX_FIELDS` (32), and `("truncated","true")` appended when either bites.
- `InMemoryMetricExporter` (`metric_exporter.rs`): a `PushMetricExporter` on a second
  `PeriodicReader` attached to the **same** `SdkMeterProvider` as the Prometheus exporter, at
  `Temporality::Cumulative`. `ResourceMetrics` derives only `Debug` and is a single buffer the reader
  overwrites every interval, so `export` must copy out owned `SeriesPoint`s synchronously before
  returning: it can neither store nor clone its argument.
- `Inspector` (`inspector.rs`; `InspectorConfig` in `inspector/config.rs`, the series summaries
  and edge rates in `inspector/series.rs`): the handle. Unlike `metrics::Instruments` it is **not** process-global,
  because the router needs one and tests need isolated instances, so it is cloned (every field is an `Arc`)
  and threaded explicitly. Its module doc carries the full series-to-dashboard-element table. Four
  buffers: spans, log events, metric samples, and flow-control decisions.
- `Snapshot::flow_decisions` is the one part of a snapshot the execution path writes rather than
  the capture layer. `FlowController::observe` returns a `FlowAdjustment` carrying a `FlowMove`
  (`from_rows`, `to_rows`, `FlowCause`) on every outcome but `Held`, and the runners map it to a
  `saci::inspector_wire::FlowDecision` through `runner::record_flow_decision`: the runner stamps
  the time, names the workflow and source, and phrases the cause, because `flow.rs` reads no clock
  and knows no node ids.
  **The buffer carries episodes, not trips.** Safety is unpaced, so a guard under sustained
  pressure divides the target to the same size for the same cause on pass after pass, and at
  `min_rows` it divides nothing and sets no cooldown either, so it reports on every pass. Each
  runner therefore holds one `runner::FlowEpisode` per source, the last recorded
  `(FlowDecisionKind, to_rows, mem::discriminant(FlowCause))`, and drops a decision matching
  it; a new record opens when the target lands elsewhere, the cause changes, or another kind
  intervenes. `Held` is not an adjustment and ends nothing: the backlog trend rule zeroes its
  streak on any non-rise pass, so a plateauing backlog alternates `Held` with a trip.
  `saci_flow_backoff_total` counts every trip, so the trip count is never lost. The `reason` is
  formatted once per episode and shared by the `flow control decision` log line and the record, so
  a pass that held or a decision repeating the episode allocates nothing. The cap is
  `max_flow_decisions` (1000), two orders of magnitude below the span and log caps because one
  episode is one record. `snapshot` filters the buffer by the same window cutoff the series
  histories use, so a marker and the point it annotates share one axis; the order is
  `TimeBoundedBuffer` push order, not a sort on `at_unix_ms`.
- `record.rs` re-exports the `saci::inspector_wire` shapes rather than redefining them, so the buffers
  hold exactly what `/api/*` serves. `trace_id`/`span_id` are `tracing`'s own `span::Id` values, not
  W3C trace ids.
- Edge rates come from whichever end of the edge measures what crossed it. An edge between two
  processors is rated from the upstream processor's `PROCESSOR_ATTR`-attributed
  `saci_processor_rows_out_total`; a processor-to-sink edge is rated from the sink's own
  `SINK_ATTR`-attributed `saci_sink_rows_total` and nothing else, because rows-out is the
  row count of the processor's whole output dataset while a sink node takes one component (a
  windowing processor returning its input alongside its reduced component would rate the edge at
  its input rate beside a sink card at zero). `saci_sink_batches_total` rates nothing: a
  batch is whatever row count the upstream handed over, and `SinkMetrics::write` records both
  counters on the same write, so a sink can never hold batches without rows. A labelled edge reads
  only its own branch series, with no sink fallback. A source-to-processor edge reads the source's
  own `SOURCE_ATTR`-attributed `saci_source_rows_total`. An edge whose end has not sampled is
  omitted rather than reported as zero, so `Snapshot::edges` is a lookup by `(from, to)`, not a
  fixed one-entry-per-edge list.
- No new metric series. The inspector reads the existing thirty-six (the cluster gauge task's
  `saci_exchange_outbox_entries` and `saci_raft_voters`, the exchange router's
  `saci_exchange_send_failures_total` and the registered-batch runner's
  `saci_workflow_batches_poisoned_total` among them) and adds `Snapshot::span_stats`,
  per-system p50/p95/max derived from retained spans, because `saci_stage_duration_seconds` is
  recorded with no attributes and per-system latency exists nowhere else for a native pipeline.
  Empty for a wasm-hosted processor, whose spans open inside the guest. A wasm processor's own
  per-batch latency is the `PROCESSOR_ATTR`-attributed `saci_processor_batch_duration_seconds`
  instead.
- Host-side spans are what fills the traces tab, and their level is what decides whether it has
  anything in it. The five runner spans are **`debug`**: `workflow.batch` (the root each runner
  iteration or claim opens), `source.drain` per source, `runtime.run` per processor, `sink.write`
  per sink, and `processor.batch` from the WASM and plugin hosts. The four engine names are
  **`info`**: `pipeline.run`, `pipeline.stage`, `system.execute`, plus `task_attempt`, which opens
  **only on a retry** so a clean run produces none. One whole `debug` tree opens per item, so the
  default `log_level="error"` materialises no span at all, `log_level="info"` leaves the traces tab
  showing `pipeline.run`-rooted traces only, and `log_level="debug"` restores the per-item
  waterfall, at roughly 4.6 µs/item against 7.4 µs/item on the reference machine. Because the
  runner spans may not exist, every runner error and warning names its own `workflow`, `iteration`
  and node field rather than relying on a parent span. `layer.rs`'s module doc carries the
  authoritative name/level/fields table.
- `runtime.run` is the contextual parent of whatever the runtime opens:
  `pipeline.run` for a native `Pipeline`, `processor.batch` for a WASM processor or a native plugin.
  Each runner creates its per-item children inside `batch_span.in_scope(...)` rather than passing
  `parent:`, because `Filter::enabled` sees only a contextual parent and `service/sampling.rs` is
  what follows it; `in_scope` is synchronous, so no guard is held across an await, which would
  otherwise adopt every span tokio polls on that thread meanwhile. Events keep their
  `parent: &batch_span` form: `Filter::event_enabled` resolves an explicit parent.
  `WasmPipelineRuntime` is the exception in reverse: it re-enters its span inside the
  `spawn_blocking` closure, which is what puts a processor's `host-io::log` lines in the trace.
  `span_stats` is unaffected: it still groups only `pipeline.stage` and `system.execute`, the spans
  a native `saci::Pipeline` opens.
- The `EnvFilter` is subscriber-wide, so a `RUST_LOG` suppressing `saci::service` empties the span
  buffer and the traces tab, and suppressing `saci::pipeline` also empties `span_stats`, the
  same caveat `saci_stage_duration_seconds` carries. `observability.sample_ratio` below 1.0 drops
  whole traces from this buffer too: the capture layer sits in the same sampled group as the
  format and OTLP layers.

## Dashboard (`saci-service-ui`)

`crates/saci-service-ui` is **excluded** from the workspace (`[workspace] exclude`), so neither
`cargo fmt --all` nor `cargo clippy --all-targets` reaches it. `cargo xtask ui` runs both of
its gates itself; run them directly when changing that crate without rebuilding the bundle:

```bash
cargo fmt --manifest-path crates/saci-service-ui/Cargo.toml -- --check
cargo clippy --manifest-path crates/saci-service-ui/Cargo.toml --target wasm32-unknown-unknown -- -D warnings
```

`crates/saci/assets/ui/{index.html,app.js,app_bg.wasm,app.css}` is the one committed home
for the dashboard bundle: `cargo xtask ui` writes the three generated files straight there, next
to the hand-written `index.html`, and `include_str!`/`include_bytes!` in
`crates/saci/src/service/http/inspector.rs` embeds them from there. It lives under
the `saci` package rather than `saci-service-ui` (which carries no committed bundle of
its own) because `cargo package`/`publish` never includes files outside the package being packaged;
an `include_str!` reaching into `saci-service-ui` (itself excluded from the workspace) would drop out
of the published `saci` tarball. Committed, so `cargo build -p saci --features server` needs no wasm
toolchain. Regenerating it does:

```bash
rustup target add wasm32-unknown-unknown
cargo install wasm-bindgen-cli --version 0.2.130 --locked   # must equal the resolved crate version
cargo xtask ui
```

The CLI version must match what `crates/saci-service-ui/Cargo.lock` resolves for the `wasm-bindgen`
crate exactly; a mismatch is a hard runtime panic in the browser, not a warning, so the task reads
the version from the lock file and refuses to run on a mismatch. It also downloads the Tailwind
v4.3.3 standalone binary into the gitignored `crates/saci-service-ui/.tools/`, so there is no node and
no `package.json` anywhere in this repository. `assets/ui/index.html` is hand-written and never
generated. The dashboard reads the JSON shapes from the same source file the server serializes
from: `crates/saci-service-ui/src/lib.rs` compiles `crates/saci/src/inspector_wire.rs` through
`#[path = "../../saci/src/inspector_wire.rs"] pub mod wire;`, so a shape change in that file reaches
both sides on the next `cargo xtask ui`.

## Examples

- `crates/saci/examples/`: the single-file `saci` tutorials and feature demos that need nothing
  outside the crate, so the published package carries them: `first_pipeline`,
  `scheduler_etl(_parallel|_dag)`, `distributed_scheduler`, `window_aggregation`,
  `distributed_windowed`, `windowed_fan_in`, plus the connector example `scheduler_parquet_etl`.
  `first_pipeline` needs only the default `engine` feature: it backs the embedding tutorial, so
  it builds with the same dependency line the tutorial tells the reader to add. The two
  `distributed_*` demos run on a local redb store, so they need no external service.
- `examples/native/stream_latency.rs`: stream-mode latency demo; it loads the
  `saci-processor-smoketest` component, so it stays outside the package.
- Every example is an `[[example]]` target of `saci`, each with the `required-features` it needs.
- `examples/distributed_fulfillment/`: a 3-node SACI Raft cluster demo, field-granular DAG
  scheduling, checkpointing into the raft-replicated `cluster-app.redb`, Docker Compose deployment
  of the three nodes. One `[[example]]` target of `saci`.
- `examples/branching/`: one long-running stream workflow (`branching.kdl`) demonstrating every
  fan-out split: a core-subject `nats` source multicasting to a mirror sink and two routing
  processors, the branching-wasm component processor and the branching-plugin native plugin, each
  delivering per message to branch-labelled `file` sinks. The `branching_publish` `saci`
  example feeds the stream. Demo processors in `wasm/` and `plugin/`; see its `README.md`.
- `examples/windowing/`: Beam-style windowing, one runnable workflow per window kind,
  `tumbling/tumbling.kdl`, `sliding/sliding.kdl` and `session/session.kdl`. Each fans the same two
  NATS sources into one windowed processor writing closed-window totals to its own PostgreSQL
  table, on its own http bind (8080, 8081, 8082); tumbling declares two, a wasm processor and a
  native plugin running the same logic (duplicated like the branching pair), so its two tables
  agree row for row. Four processor crates: windowing-tumbling-wasm, windowing-tumbling-plugin,
  windowing-sliding-wasm, windowing-session-wasm, in each mode's own `wasm/` and `plugin/`.
  `docker-compose.yml`, `schema.sql` (four tables) and the `windowed_publish` `saci`
  example are shared by all three; the sources are too, so one mode runs at a time.
  `windowed_publish`'s `--gap-every`/`--gap-ms` put a silence in every symbol's stream at the same
  instant, so a session closes at each burst boundary rather than wherever the random symbol draw
  happens to leave a `gap_ms`-wide hole; the other two modes leave both at 0. See its `README.md`.
- `examples/multi_workflow/`: two workflows in one config, bridged in process. A routing wasm
  processor splits a core-subject `nats` source into a PostgreSQL sink and a `channel` sink, and the
  second workflow's `channel` source feeds the tumbling windowing example's processor unchanged. No
  link crosses a workflow; the shared channel name does. The `multi_workflow_publish`
  `saci` example (an `[[example]]` target, `required-features connector-nats`) feeds both
  NATS subjects. Router component in `wasm/`; see its `README.md`.
- `examples/integrity/`: end-to-end proof that every published row is processed correctly, across
  two `saci-service` processes because `run` is a whole-config property. `integrity.kdl` runs
  the ingest and settle workflows in stream mode (a `kafka` NDJSON source and a CSV `file` source fan
  into the integrity-classify-wasm processor, which routes each batch to an ndjson `http` sink, a
  csv `http` sink and a `channel` sink; the channel plus a JetStream NDJSON source fan into the
  windowed integrity-aggregate-wasm processor and an arrow-ipc `http` sink), while
  `integrity_audit.kdl` runs the audit workflow in interval mode, because every PostgreSQL read
  mode reports EOF once caught up and the stream runner retires such a source for good. That one
  reads `public.order_audit` through a `cdc_logical` replication slot into integrity-audit-wasm and
  a parquet `http` sink. All four sinks POST to one endpoint served by `integrity_check`, the
  `saci` example that is publisher, verifier and lifecycle driver at once: it recomputes
  every derived field and FNV-1a checksum from what it published and exits non-zero on any
  mismatch. Both stream-half workflows hold a Channel node and are rebuildable, so the verifier
  asserts `restartable` for them and pauses and resumes `settle`, but stops and starts only
  `audit`, because a stop redelivers a batch and the row counts are exact.
  `integrity_check` runs BEFORE both services and refuses with exit 2 while either control plane
  answers `/health`: its startup reset deletes the Kafka topic, the consumer group, the JetStream
  messages, the audit table and the replication slot, and a logical slot cannot capture WAL written
  before it existed. It creates `saci_integrity_slot` itself, with the statement `slot_autocreate`
  uses, before publishing, so no audit change is ever committed with nothing capturing.
  `integrity.kdl` declares no `store "redb"` block: stream mode threads every processor's
  checkpoint blob in memory anyway, and persisting it would restore aggregate's watermark into a
  run whose clock restarts at a fixed epoch, making every arrival late and leaving `/sink/window`
  empty. Processors in `wasm/{classify,aggregate,audit}/`; see its `README.md`.

## Tests

Profiles, the Docker soft-skip convention and the `heavy-docker` group are in `AGENTS.md`'s Testing
section. Every integration suite lives under `crates/saci/tests/` (nextest binary ids are
`saci::<file stem>`; connector suites are `<connector>_<name>.rs` with their helpers in
`tests/common/<connector>.rs`). `distributed_cluster_dag` (needs `service-cluster` and
`connector-channel`) runs real multi-node clusters over loopback TCP: Raft listeners, exchange
shuffles, membership HTTP routes and the CLI. `.config/nextest.toml` puts that binary in the
`cluster-loopback` test group with `max-threads = 1` in both the `default` and `ci` profiles,
so its clusters never compete with each other for ports or election timing. Service suites: the in-memory store fixture
`tests/common/memory_store.rs` backs `distributed_scheduler`, `runner_chaos`, `checkpoint_chaos`,
`wasm_chaos` and `distributed_processor_state`; `redb_store` drives a local redb file;
`transport_chaos`, `raft_consensus_chaos`, `distributed_harness_smoke` and
`distributed_integration_chaos` are the Raft chaos binaries; `kafka_service` and `nats_service`
each hold two Docker-backed tests, a source to sink round trip and the dead letter store's
record, replay and consume cycle, while
`postgres_service` and `s3_service` each hold one and `mariadb_service` holds two (the polling round
trip and the binlog snapshot into MySQL, both servers started inline); `metrics_series.rs` holds one
test because a meter provider is a process-global one-shot; `windowed_fetch_hint.rs` covers the
withheld `request_batch_rows` hint in both runners; `feature_bundles.rs` parses this crate's own
`Cargo.toml` and holds the three bundle invariants, that `all` reaches every feature the crate
declares except `default`, `all` and `conformance` (transitively, so it may name `server`,
`connectors` and `codecs`), that `conformance` (the corpus generator's
`arrow-ipc/lz4` switch, which relaxes a refusal instead of adding a capability) stays out of
`all`, and that `server` carries no connector that needs an installed broker, database or object
store, so it needs no Docker and no running service. Lib unit tests that assert on a series read
`crate::metrics::test_registry()`.

## Keep this skill current

Update this file in the same change that: adds, removes or re-implies a `saci` host feature (`service`, `server`, `wasm-host`, `plugin-host`, `distributed*`, `inspector`, `metrics`);
adds or renames a config block or key (`ServiceConfig`, or a type under `src/service/config/`:
`WorkflowSpec`, `StoreConfig`, `ObservabilityConfig`, `RunMode`, `ClusterConfig`; `FlowControlConfig` in
`flow.rs`, `HealConfig` in `heal.rs`, `DlqConfig`/`DlqBlock` in `dlq.rs`, `LineageConfig` in
`lineage.rs`); changes the
service's Rust API (`ServiceBuilder`'s chain, `BuiltWorkflow`, `BuiltWorkflowBuilder`, `RunOptions`,
`WorkflowStats`, `serve`, `ServeOptions`, `ServeExit`, `ServiceConfig::from_kdl`, `PipelineRuntime::run_batch`);
changes `serve.rs`, `runner.rs` (the code `standalone.rs` and `stream.rs` share, `NodeState` included) or a runner, `checkpoint.rs`, a table of `redb_state.rs`, the
lifecycle transition table, `ReloadPlan`/`Swap`, `prepare_backfill`, `exclusive_reason`, flow control's search or guards, the healing state machine, the dead
letter queue's store table, envelope or replay triggers, or a
control-plane route or status code; adds, removes or re-attributes a metric series; changes a span
name or level; changes an inspector buffer, cap or snapshot shape; changes `saci::inspector_wire`;
changes the dashboard bundle's build or its committed location; adds or removes a service example.

This file is the canonical copy of `rebuild_blocker`/`restartable` semantics,
`Source::request_batch_rows`, `Sink::pending_rows`, `WasmPipelineRuntime::with_identity`,
`NativePluginRuntime::with_identity` and the plugin metric-callback relationship; a change to any
of these also updates the quoting fragment in skill `saci-connectors`, `saci-processors` or
`saci-plugins` (each names the exact clause in its own Keep this skill current section).
