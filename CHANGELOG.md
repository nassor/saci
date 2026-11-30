# Changelog

`saci` and `saci-macros` share one version. The release process is in `AGENTS.md`, under
"Releases".

## Unreleased

### Added

- `connector-udp`: the source's `multicast_interface` key names the local IPv4 address of the
  interface to join `multicast_group` on, e.g. `"127.0.0.1"`; without it the OS picks the
  interface of its multicast route, as before.
- `crypto` feature (`saci::crypto`, included in `server`): AES-256-GCM and ChaCha20-Poly1305 AEAD data
  encryption (`Cipher`, `KeyProvider`, `StaticKeyProvider`), `EncryptedCodec` whole-payload stream and
  message framing, selective field-level and full-batch column encryption (`encrypt_fields`,
  `decrypt_fields`, `encrypt_batch_payload`, `decrypt_batch_payload`), and `EncryptingSink` /
  `DecryptingSource` wrappers.
- `tls` feature (`saci::tls`): shared rustls TLS and mTLS transport helpers (`ClientTlsConfig`,
  `ServerTlsConfig`) adopted across `connector::peer`, `connector::tcp`, `connector::http`
  (`HttpListenSource`), and `connector::otlp`, plus `connector::postgresql` client certificate
  authentication (`sslcert`, `sslkey`) and `connector::s3` server-side encryption (`sse="s3"|"kms"|"c"`).
- `service`: declarative `encryption` keyring block (`ServiceEncryptionConfig`), `codec` `encryption`
  block (`CodecEncryptionConfig`), and `source` `decrypt` / `sink` `encrypt` blocks
  (`NodeCryptoConfig`), with secret redaction in published topology details.
- `operators` module (`saci::operators` and `saci::prelude`, Tokio-free and compatible with `wasm32-wasip3`):
  vectorized Arrow operators `FilterSystem`, `ProjectSystem`, `GroupBySystem`, `SortSystem`, `TopNSystem`,
  `UnnestSystem`, `JoinSystem` (`Inner`, `Left`, `Right`, `Full`, `Semi`, `Anti`), stateful event-time
  `IntervalJoinSystem`, stateful `LookupJoinSystem`, stateless and cross-batch `DeduplicateSystem` (with TTL
  and key bounds), `Expr` parser and evaluator, and embedded `SqlQuery` / `SqlSystem`.
- `windows`: `WindowFunction::count_distinct`, `variance`, `stddev`, `first`, `last`,
  `approx_percentile`, `string_agg`, `list_agg`, and `WindowFunction::multi(Vec<AggregateSpec>)`.
- `dataset`: `Dataset::set_batch` and `Dataset::set_batch_named` for operators whose output row count
  differs from the input dataset row count.
- `service`: declarative `operator "<id>" kind="<kind>"` workflow nodes (`OperatorSpec`) executing
  `sql`, `filter`, `project`, `group_by`, `sort`, `top_n`, `unnest`, `join`, `interval_join`,
  `lookup_join`, and `deduplicate` natively inside a `saci-service` workflow DAG.
- `distributed::exchange`: `ExchangeRouter`, a peer-to-peer Arrow IPC shuffle between cluster
  nodes that bypasses Raft, with a per-target outbox, receiver deduplication and byte-bounded
  inboxes. It refuses a row over `MAX_EXCHANGE_IPC_BYTES` (about 12 MiB of Arrow IPC) at the
  sender and drops that row's batch with an `exchange partition error` line.
  `partition::PartitionMode` and `partition_batch` split a batch by hash, round-robin, broadcast
  or gather.
- `operators::ExchangeSystem` and the `operator kind="exchange"` node (aliases `repartition`,
  `shuffle`). A peer batch is aligned to the local schema by column name; one with different
  columns or types is dropped on its own and logged, and the stage keeps every other row. An
  `exchange` operator whose `keys` names no column is refused.
- `service`: cluster DAG workflows (sources, operators, processors and sinks run on every voter)
  and `link ... partition_by` (`PartitionBySpec`, exported from `saci::service` and
  `saci::service::config`), which shuffles an edge's rows to the owning peer. A `partition_by`
  link between two processors must carry exactly one component. A processor no link targets runs
  on every pass. A cluster DAG polls no source while anything is queued for a peer; past 64 MiB
  queued it also pauses the processors that feed the exchange. It sends in the background, so one
  frozen peer does not stall its other rows. A workflow's `window`, `dlq` and `heal` blocks apply
  to cluster DAG workflows as they do in standalone mode.
- `service`: `cluster { listen_addr auto_rebalance }`, dynamic membership through
  `GET /api/cluster/members` and `POST /api/cluster/{join,leave,rebalance}` (the `POST` routes
  mounted with `http { control #true }`, the default), and the
  `saci-service cluster members|join|leave|rebalance` subcommands; `--removed-instance` takes a
  UUID. A `join` or `leave` waits up to 25 seconds for a leader across an election; a change that
  answers 504 completes in the background, and a failure after that is logged. `join` answers 409
  for a known id at another address, an address another member holds, a removed id, or a voter
  with `"voter": false`; a repeated `join` or `leave` that already took effect answers 200.
  `rebalance` answers 409 when refused, 503 with no leader and 500 otherwise. The CLI reports an
  HTTP 408 like its own timeout: `no answer before the request timed out; the change may have been
  applied, check 'cluster members'`.
- `service` cluster: node ids are never reused. A `join` under a removed id answers 409, and a
  removed node's `data_dir` refuses to start with a message saying so. A removed node hands its
  queued exchange rows to the survivors before it exits. The leader notifies it for two minutes;
  a voter or learner that restarts later asks the other voters and stops once more than half of
  them answer and the answer at the highest term comes from a leader that no longer lists it.
- `service` cluster: a dynamic joiner that a seed admitted keeps asking every seed in turn until
  it sees itself a voter, and a joiner stopped after its admission keeps its Raft files; one
  admitted only as a learner asks for its promotion at its next start. A `409` from a seed ends
  the join at once, and the start fails with `dynamic node {id} could not join through any seed`.
  A manual rebalance takes its width from the leader's voter count, answering 503 when a
  follower cannot read the leader's membership.
- `service` cluster: auto-rebalance proposes when the voter count differs from the width of the
  last rebalance, so once at startup on a cluster that has never rebalanced; a refused rebalance
  is not retried until the voter count changes.
- `PartitionSource::load_claimed_batch`, which hydrates a claimed row range, and
  `CheckpointStore::save_accumulator_checkpoint`, which saves a window accumulator in one
  fenced, atomic command on `RedbSharedStore`. A rebalance merges every accumulator chain head.
- `service`: `ClusterController::instance_id`, reported as `instance=` by `cluster members`, and
  `ClusterStats::iteration_errors`.
- `metrics`: `saci_exchange_outbox_entries` (exchange chunks queued for a peer and not yet
  acknowledged), `saci_exchange_send_failures_total`, `saci_raft_voters` and
  `saci_workflow_batches_poisoned_total`, for thirty-six series in all.
- `service`: the `saci::cluster` log target, enabled at `warn` whatever `log_level` says and never
  sampled. It carries refused exchange sends (at most once every 5 seconds per workflow and peer), dropped
  batches, auto-rebalance refusals, poisoned batches, registered-batch run failures, state over
  the checkpoint cap, membership changes that failed after their caller timed out, rows left
  undelivered at shutdown, and a node's own removal.
- `distributed`: `RunnerConfig::max_claim_releases` (default 8) and `PartitionSource::poison_batch`,
  whose default reports that the source cannot poison. Every release counts toward the limit, a
  processor error's included, except state over the checkpoint cap and a save refused after a
  rebalance; releases back off from 100 ms to 5 s. A poisoned batch is never claimed again,
  survives snapshots, and is listed by `cluster members` and `GET /api/cluster/members`
  (`poisoned_batches`).
- `distributed-raft`: `ArrowRaftDriverConfig::membership_change_timeout` (default 25 s) and
  `removal_notice_window` (default 120 s).
- `distributed-raft`: `ConsensusCommand::MemberRemoved`, which records a removed node id,
  `ConsensusCommand::RebalancePartitions` and `ConsensusCommand::SaveAccumulator`, with the
  `ConsensusResponse::PartitionsRebalanced` and `ConsensusResponse::MemberRemoved` answers.
  Neither enum is `#[non_exhaustive]`, so an exhaustive `match` over either needs the new arms.

### Changed

- `mode "cluster"` accepts DAG workflows, several workflows beside at most one registered-batch
  workflow, and `flow_control`, which paces cluster DAG sources.
- `distributed-raft` implies `windows`.
- `distributed-raft`: requires `openraft` 0.10.2 and uses no deprecated openraft API. The peer
  wire format carries the follower's full `AppendResult` (the accepted log id and the conflict
  hint) in a SACI-owned `AppendReply` instead of openraft's v1 `AppendEntriesResponse`, so a
  node of this release cannot replicate to or from a node of an earlier one.
- In cluster mode every HTTP request has a 35-second timeout.
- `service` cluster: the refusals of a `flow_control` or `heal` block, a processor `window`
  block and a live source name the registered-batch workflow they apply to.

### Fixed

- `exchange` with `mode "hash"`: a key column missing from the batch, or an empty key list, is
  now refused at every width, including a one-partition `exchange` and a one-voter cluster ring,
  and on empty batches; before, such a run passed rows through until a second partition appeared.
  A `partitions` value far above the batch's row count no longer allocates one bucket per
  partition.
- `TcpExchangeSender` and `ExchangeRouter::new` exist only with the `distributed-raft` feature;
  without it they compiled to a sender that always failed.
- `service` cluster: a voter `join` no longer waits forever for a learner the leader cannot reach;
  it gives up after 10 minutes (`ArrowRaftDriverConfig::learner_catch_up_timeout`), logs
  `membership change failed after its caller timed out` and leaves the node a learner, and a
  re-sent join waits for the running promotion instead of starting another. The leader applies
  one membership change at a time, so two joins can no longer admit two ids at one address. A
  change refused because another one is still committing is `MembershipError::InProgress`
  (HTTP 504) instead of `Timeout`, so a dynamic joiner no longer mistakes it for an admission;
  a join whose `addr` peers cannot dial is `MembershipError::InvalidAddr` (HTTP 400) also when
  forwarded over the peer port. A background failure is logged when its caller was dropped, not
  only when it timed out. `ArrowRaftDriver::start` refuses a `membership_change_timeout` at or
  above the 35 s forwarded-request read timeout.
- `service` cluster: `leave` of a voter is refused with 409 (`short of a majority`) when half or
  fewer of the remaining voters are reachable, instead of appending a configuration nothing can
  commit.
- `service` cluster: a restarted node reads no source and claims no registered batch until the
  leader has replicated to it once (or it leads with a quorum), so a voter removed while it was
  down no longer writes sinks before its eviction probe stops it. A node whose own log already
  excludes it and that holds a `bootstrap.lock` now probes the voters and stops, and a node
  evicted as it stops still writes `removed.lock`.
- `service` cluster: a node's registered-batch runner instance id is derived from `node.id`
  (`53414349-4e4f-4445-` followed by the id as 16 hex digits) instead of a new UUID per start,
  and a restarted runner resumes the accumulator chain it saved, so open windows survive a
  restart instead of starting empty.
- `distributed`: a registered-batch runner sweeps expired leases every 30 seconds even when its
  caller re-enters `run` on every idle poll, so a crashed node's claimed batch returns to pending
  once its lease expires.
- `distributed`: a registered-batch runner retries a lease renewal, checkpoint, state or
  accumulator save and ack that failed because the cluster has no leader, while its lease lasts,
  so an election no longer costs a healthy batch; a save still leaderless when the lease runs out
  releases the batch without counting toward poisoning, and a failed ack releases the claim
  instead of leaving it held until its lease expires.
- `distributed`: an accumulator save from a node whose replica had not applied a partition
  rebalance yet is refused and retried from the new shard, a replayed save cannot bring back a
  checkpoint a later save superseded, and a single-node rebalance no longer overwrites an ack
  that committed while it ran. `ConsumedShard::created_at` is now `Option<u64>` and
  `load_accumulator_shard` reports an existing empty shard.
- `distributed`: `saci_source_rows_total` no longer counts the window accumulator rows a claim
  restores, and a runner tracks consecutive releases for at most 1024 batches.
- `service` cluster: a failing cluster DAG source and a peer slice that cannot be appended are
  logged on `saci::cluster`, visible at the default `log_level`, and a failed source poll counts
  in `saci_workflow_pass_errors_total`.
- `service` cluster: a stopping node runs its drain even while a frozen peer holds a send, so
  rows already acknowledged to a peer still reach their sinks; a closed workflow accepts no
  envelope that was mid-ingest when it closed.
- `service` cluster: a cluster DAG leaves its sources unfinished when a sink fails to finish at
  shutdown (`sink finish failed at shutdown; sources not finished`), so the input is read again;
  a processor run that already started is never cut short by shutdown and re-run over a dataset
  it partly changed; processor metrics are recorded once per run instead of twice; an `exchange`
  operator over the outbox high water still drains its own inbox, so two busy nodes no longer
  refuse each other's rows forever; a peer slice of another component is not written to a sink;
  a failed background exchange flush is logged as `exchange flush task failed`.
- `distributed-raft`: a leader refuses to send a snapshot larger than the 256 MiB transfer cap
  and logs `snapshot exceeds the peer transfer cap; the node cannot catch up` on
  `saci::cluster`, instead of re-sending it on every retry for the receiver to refuse.
- `distributed-raft`: stopping a `RaftTcpServer` also closes the connections it accepted, so a
  node restarted on the same port inside one process is reached instead of its stopped
  predecessor.
- `distributed`: a registered-batch runner hands each batch the processor state its previous
  batch returned, kept in memory. The chain survives the runner's idle pauses, and a follower
  whose replica has not yet applied its own save no longer runs a batch on stale state.
- `distributed-raft`: a proposal that reaches a leader whose quorum lease lapsed is retried for
  up to 5 seconds instead of failing with an unexpected response.
- `service` cluster: a stopping node finishes and acks the registered batch it is running, for up
  to 10 seconds, instead of leaving it to its lease.
- `distributed-raft`: an `ArrowRaftDriver` task finishes only once `raft-log.redb` is closed, so
  a cluster node stopped and started again inside one process no longer fails with `Database
  already open`.
- `distributed-raft`: a proposal whose caller gave up waiting is dropped instead of committing
  once the cluster has a quorum again.
- `distributed-raft`: a peer listed in `ArrowRaftDriverConfig::peers` (a cluster node's `peer`
  table) keeps its configured address when the membership advertises another one, at
  `initialize` and on every membership change, so Raft and exchange traffic keeps going through
  the address this node was told to use (a proxy, a NAT or a split-horizon name).
- `distributed-raft`: a proposal forwarded to a leader that stopped (the connection fails or
  closes unanswered) fails with a retryable `SaciError::Distributed`, so a runner retries its
  renewal or save until the new leader answers, within the claim's lease, and its ack for up to
  30 s, instead of leaving the claim held until its lease runs out and the next sweep.
- Hash keys (`partition_by`, `exchange` with `mode "hash"`, `group_by`, `join`, `deduplicate`,
  window `key_by`) of a `Timestamp` type with a named time zone such as `"UTC"` hash instead
  of failing every batch with `Invalid timezone`: `saci` now enables arrow's `chrono-tz`.

### Breaking

- `service`: `ServiceState::cluster` and `ServiceState::cluster_control` exist in every build, so a
  `ServiceState` literal compiles whether or not another crate turns on `service-cluster`.
  `cluster` is the new `ClusterSlot` (`ClusterSlot::default()` where the literal had
  `Arc::default()`), and `run_cluster_workflows` takes `Option<ClusterSlot>`.
- `service` cluster HTTP: `join`, `leave` and `rebalance` bodies with a field not documented
  (such as `"learner"` or `"removed_instance"`) are refused instead of ignored: 422 for `join`
  and `leave`, 400 for `rebalance`. A `rebalance` body without `content-type:
  application/json` answers 415 instead of being dropped, and a rebalance that has not answered
  after 25 s answers 504. A `join` of a new node at an address where nothing answers the SACI
  peer protocol within 5 s answers 400 instead of committing a learner that never catches up.
- New public fields: `ServiceState::cluster_control`, `ClusterConfig::{listen_addr, auto_rebalance}`,
  `LinkSpec::partition_by`, `BuiltEdge::partition_by`, `RunnerConfig::{dynamic_partition, max_claim_releases}`,
  `ArrowRaftDriverConfig::{membership_change_timeout, removal_notice_window,
  learner_catch_up_timeout}`, `UdpSourceConfig::multicast_interface`. Struct literals
  naming these types need the new fields.
- `distributed-raft`: a rolling upgrade from an earlier release is not supported; stop every node,
  upgrade, then start. An older node cannot decode the `SaveAccumulator`, `RebalancePartitions` and
  `MemberRemoved` log entries or a version 3 snapshot.
- `distributed-raft`: `ConsensusCommand` and `ConsensusResponse` are not `#[non_exhaustive]` and
  gained variants (commands `MemberRemoved`, `RebalancePartitions` and `SaveAccumulator`; responses
  `PartitionsRebalanced` and `MemberRemoved`),
  so an exhaustive `match` on either needs the new arms.
- `distributed-raft`: snapshots are version 3 and refuse version 2. `dump_state` returns a fifth
  element and `restore_state` takes it as a trailing parameter: the replicated metadata entries.
- `service` cluster config: `validate` refuses a peer `addr` with leading or trailing whitespace,
  two peers sharing one `addr`, a `listen_addr` equal to another peer's `addr`, a `listen_addr`
  that differs from this node's own `ip:port` peer `addr`, a hostname as this node's own peer
  `addr` without `listen_addr`, and an IPv6 host without brackets or with an unclosed or invalid
  one.
- `service` cluster config: `validate` also refuses a peer `addr` whose port has a sign or a
  leading zero (`h:+9000`, `h:09000`), a non-IP host with characters other than ASCII letters,
  digits, `.` and `-`, two peer `addr`s differing only in letter case, `heartbeat_interval_ms 0`,
  an `election_timeout_ms` at or below `heartbeat_interval_ms` (previously refused only by
  `serve`), an `election_timeout_ms` above `u64::MAX / 2`, and an enabled `http.bind` on this
  node's Raft peer port.

## 0.3.1 - 2026-11-21

### Changed

- Dependencies: `wasmtime` and `wasmtime-wasi` 51, `redb` 5, `rdkafka` 0.40 (bundled librdkafka
  2.16.0), `async-nats` 0.53, `turso` 0.8.4, `openraft` 0.10.1, the arrow crates and `parquet`
  60.2.0 (`arrow-ipc` still exact-pinned), `postcard` 1.2, plus the compatible patch
  releases. redb files written by earlier releases open unchanged: no saci table stores a type
  whose encoding redb 5 changed. `mysql_common` stays on 0.37, the line `mysql_async` 0.37.1
  depends on.

### Fixed

- `connector::nats`: a JetStream `NatsSource` whose `next_batch` was cancelled mid-window keeps
  its open pull request and drains it on the next call. Before, the dropped request stayed open on
  the server, and a message published before it expired went to an inbox nobody read and came
  back only after `ack_wait`.

## 0.3.0 - 2026-11-21

### Migrating from 0.2

What changed and why is in [Breaking](#breaking); this section is the lookup from the 0.2
spelling to the new one. No 0.2 name compiles any more: every row is a break.

#### Rust

| 0.2 | Now |
| --- | --- |
| `Dataset::register_component::<C>()` | `register::<C>()` |
| `register_raw_component`, `register_raw_component_versioned`, `register_named_component` | `register_schema`, `register_schema_versioned`; return `Result` |
| `Dataset::columns::<C>()` → `Option` | `batch::<C>()` → `SaciResult` |
| `Dataset::batch_for(name)` → `Option` | `batch_named(name)` → `SaciResult` |
| `Dataset::column::<C>("f")` → `Option` | `column(C::F)` or `column_named("C", "f")` → `SaciResult` |
| `DatasetBuilder`, `PipelineBuilder`, `Pipeline::add_*`, `run_with_io`, `run_on_with_stats` | `Pipeline::new().component().schema().system().source().sink()` |
| `Scheduler::add_pipeline*`, `PipelineConfig::after(name, kind)`, `BackpressureSpec` | `Scheduler::pipeline`, `pipeline_with`; `after`, `after_data`, `pause_when` |
| `SystemMeta::read(c, f)`, `write(c, f)` | `reads_named`, `writes_named` |
| `SystemMeta::read_component(c)`, `write_component(c)` | `reads_all_named(c)`, `writes_all_named(c)` (or `reads_all::<C>()`) |
| `SystemMeta::read_resource::<R>()`, `write_resource::<R>()` | `reads_resource::<R>()`, `writes_resource::<R>()` |
| `FieldRef::field` (public field) | `FieldRef::name()` |
| `SystemConfig`, `System::retry() -> SystemConfig` | `RetryMode` |
| `saci::window_spec::WindowSpec` | `saci::window::WindowSpec` |
| `WindowSpec::assign_tumbling(ts, size, offset)` | `window::tumbling_id(ts, size, offset)` |
| `WindowSpec::assign_sliding(..)` → `Vec<i64>` | `window::sliding_ids(..)` → iterator |
| `WindowSpec::validate` → `Result<(), String>` | `validate` → `SaciResult<()>` |
| `WindowedSystemBuilder`, `SideOutput`, `DroppedLate` | `WindowedSystem::new(T::TIME, spec, function)`; `WindowResults::{on_time, late, dropped}` |
| `io::drain_into_dataset(src, data, comp)`, `io::drain_dataset(data, comp, sink)` | `io::read_all(src, data, comp)`, `io::write_all(sink, data, comp)` |
| `saci::transformer::*`, `Transformer`, `TransformerFactory`, `TransformerRegistry`, `*Transformer` | `saci::codec::*`, `Codec`, `CodecFactory`, `CodecRegistry`, `*Codec` |
| `saci::processor`, `saci::plugin`, `export_pipeline!`, `export_plugin!` | `saci::sdk`, `#[processor]`, `#[plugin]` |
| `saci::ProcessorState<C>`, `sdk::ProcessorState<C>` | `sdk::State<C>` |
| `RouteDecision(vec![..])` | `RouteDecision::to([..])`, `RouteDecision::none()` |
| `connector::tcp::TcpIngestSource` | `TcpSource`, built with `TcpSource::new(config, schema, codec)` |
| `connector::http::{HttpPushSource, HttpPushOptions, Window}` | `HttpListenSource`, `HttpListenConfig`, `BatchWindow` |
| `connector::http::HttpClientOptions` | `HttpClientConfig` |
| `connector::http::{HttpSourceOptions, HttpSinkOptions}` | `HttpSourceConfig`, `HttpSinkConfig` |
| `connector::saci::{SaciSource, SaciSink}` | `connector::peer::{PeerSource, PeerSink}` |
| `connector::opentelemetry::*` | `connector::otlp::*` (`OtlpMetrics*`, `SourceMode`) |
| `connector::udp::ProbeSettings` | `ProbeConfig` |
| `clickhouse::ClickhouseConnectionConfig` | `clickhouse::ConnectionConfig` |
| `s3::S3ConnectionConfig` | `s3::ConnectionConfig` |
| `ChannelSource::from_receiver`, `ChannelSink::from_sender` | `with_receiver`, `with_sender` |
| `ChannelSource::new` → `(Sender, Self)` | `new` → `(Self, Sender)` |
| `ConnectorContext::channel_bridge()` | `channels()` |
| `ConnectorContext::transformer(what)` | `codec(what)` |
| `connector::schema::parse_schema_fields` → `Arc<Schema>`, `parse_optional_schema_fields` | `parse_fields` → `Vec<FieldSpec>`, `parse_optional_fields`; `schema_of(&fields)` builds the schema |
| `service::BuiltService`, `ServiceBuilder::build_all` | `BuiltWorkflow`, `build` |
| `service::ServiceFactory` | `WorkflowFactory` |
| `service::StandaloneStats` | `WorkflowStats` (its `nodes` are `NodeStats`) |
| `service::NodeRunStats` (`id: String`, `kind: String`) | `NodeStats` (`id: Arc<str>`, `kind: &'static str`) |
| `ServiceBuilder::with_dlq_registry`, `with_inspector`, `with_channel_bridge`, `with_wasm_engine` | `dlq_registry`, `inspector`, `channels`, `wasm_engine` |
| `ServiceBuilder::with_runtime(id, Box<dyn PipelineRuntime>)` | `runtime(id, impl PipelineRuntime)` |
| `ServiceBuilder::register_source`, `register_sink`, `register_transformer`, `*_mut` | `connector(c)`, `codec(f)` |
| `service::config::TransformerSpec` (`options`) | `CodecSpec` (`config`) |
| `RetryConfig::to_system_config` | `to_retry_mode` |
| `PipelineRuntime::run_on*` | `run_batch(data, prior)` |
| `WasmEngine::new()`, `PipelineRuntimeLoader::with_epoch_deadline(ticks)` | `new() -> SaciResult`, `with_timeout(Duration)` |
| `service::run_standalone`, `run_stream` | `BuiltWorkflow::run(options)` |

#### Cargo features

The 0.2 feature names are gone; a build that names one fails to resolve it.

| 0.2 | Now |
| --- | --- |
| `runtime`, `io` | `engine` |
| `transformers` | `codecs` |
| `transformer-arrow-ipc`, `-avro`, `-csv`, `-ndjson`, `-parquet` | `codec-arrow-ipc`, `-avro`, `-csv`, `-ndjson`, `-parquet` |
| `transformer-contract` | `codec-api` |
| `connector-contract` | `connector-api` |
| `connector-saci` | `connector-peer` |
| `connector-opentelemetry` | `connector-otlp` |

#### KDL

| 0.2 | Now |
| --- | --- |
| `source "id" type="FileSource"`, `sink "id" type="FileSink"` | `source "id" connector="file"`, `sink "id" connector="file"` |
| `transformer "id" format=".." { options .. }`, `transformer="id"` on a node | `codec "id" format=".." { config .. }`, `codec="id"` |
| `wasm "id" module=".."`, `plugin "id" library=".."` | `wasm "id" path=".."`, `plugin "id" path=".."` |
| `run_mode kind="one_shot"` | `run "once"` |
| `run_mode kind="continuous"`, `kind="stream"` | `run "continuous"`, `run "stream"` |
| `run_mode kind="interval" interval_ms=N` | `run "interval" every_ms=N` |
| `lease_ttl_ms`, `election_timeout_ms`, `bootstrap`, `peer ..` at top level | the same nodes inside one `cluster { }` block |
| `http disabled=#true` | `http enabled=#false` |
| `window .. { key_field "a" }` | `window .. { key_fields "a" }` |
| `schema_fields "id" type="Int64"` | `field "id" type="int64"`; `pg_type` and `mariadb_type` are `native_type` |
| a schema repeated on every node of a component | one `schema "Component" { field .. }` in the workflow |
| `batch_size` on a kafka or nats source, http `mode` | `batch_rows` |
| `schema_from "body"`, `"object"` | `schema_from "payload"` |

An unknown top-level key, or `mode "standalone"` beside a `cluster` block, is an error.

Before:

```kdl
run_mode kind="interval" interval_ms=5000

workflow "orders" {
    transformer "csv_fmt" format="csv" {
        options has_headers=#true
    }
    source "in" type="FileSource" component="Order" transformer="csv_fmt" {
        config {
            path "orders.csv"
            schema_fields "id" type="Int64" nullable=#false
            schema_fields "total" type="Float64"
        }
    }
    wasm "settle" module="settle.wasm" {
        window kind="tumbling" size_ms=30000 time_field="ts" {
            key_field "region"
        }
    }
    sink "out" type="FileSink" component="Order" transformer="csv_fmt" {
        config { path "out.csv" }
    }
    link from="in" to="settle"
    link from="settle" to="out"
}
```

After:

```kdl
run "interval" every_ms=5000

workflow "orders" {
    codec "csv_fmt" format="csv" {
        config has_headers=#true
    }
    schema "Order" {
        field "id" type="int64" nullable=#false
        field "total" type="float64"
    }
    source "in" connector="file" component="Order" codec="csv_fmt" {
        config { path "orders.csv" }
    }
    wasm "settle" path="settle.wasm" {
        window kind="tumbling" size_ms=30000 time_field="ts" {
            key_fields "region"
        }
    }
    sink "out" connector="file" component="Order" codec="csv_fmt" {
        config { path "out.csv" }
    }
    link from="in" to="settle"
    link from="settle" to="out"
}
```

### Breaking

- Features: `runtime` and `io` are folded into `engine`; a feature that implied either implies
  `engine`. A new `derive` feature carries `#[derive(Component)]` and is part of `engine`,
  `processor` and `plugin`.
- `#[derive(Component)]` works in every build (`saci::Component`, same name as the trait) and
  declares one `FieldRef` constant per field, named after the field in upper case
  (`Order::USD_AMOUNT`) and pointing at its serde column name. `#[saci(fields = false)]` opts out.
  The derived `schema()` is traced once per process.
- `Dataset`: `register_component` is `register`; `register_raw_component`,
  `register_raw_component_versioned` and `register_named_component` are `register_schema` and
  `register_schema_versioned`, which take any `&str` and return an error instead of panicking.
  Reads return `SaciResult`: `columns::<C>()` is `batch::<C>()`, `batch_for(name)` is
  `batch_named(name)`, `column::<C>("f")` is `column(C::F)` or `column_named("C", "f")`. New
  `resource`, `resource_mut`, `take_resource` and `set_column`. `DatasetBuilder` is removed.
- `SaciError`: `ComponentNotFound` and `EntityNotFound` are replaced by `ComponentNotRegistered` and
  `FieldNotFound`; `is_retryable()` is new and `RetryExhausted` exposes its cause through
  `std::error::Error::source`.
- Retry: `SystemConfig` is removed. `System::retry()` and `ParallelSystem::retry()` return a
  `RetryMode`, which defaults to `RetryMode::None`, and only an error whose `is_retryable()` is true
  is retried. `RetryExhausted` is returned only after at least one retry ran; otherwise the error
  comes back unwrapped. `RetryingSource`/`RetryingSink` and `run_with_retries*` take a `RetryMode`;
  `service::RetryConfig::to_system_config` is `to_retry_mode`.
- `SystemMeta`: `read`/`write` are `reads_named`/`writes_named`, `read_component`/`write_component`
  are `reads_all::<C>()`/`writes_all::<C>()` or `reads_all_named`/`writes_all_named`,
  `read_resource`/`write_resource` are `reads_resource`/`writes_resource`; the fields are private
  (`name()` reads the name). `FieldRef::field` is `FieldRef::name()`.
- `WriteSet`/`SliceWriteSet`: `put` takes a `FieldRef`, `put_named` takes strings,
  `with_resource` takes the value; the fields are private behind `len`, `is_empty`, `get_named`,
  `iter` and `SliceWriteSet::rows`. `ResourceUpdate` is no longer public.
- `ParallelSystem`: `run_slice` returns `SaciResult<SliceWriteSet>` and is used when `sliced()`
  returns `true`; `run` has a default that runs one slice over every row. New `run_sync` and
  `parallel_fn`.
- `Pipeline` is built with a consuming chain from `Pipeline::new`: `component`, `schema`,
  `resource`, `system`, `parallel_system`, `source`, `sink`. `PipelineBuilder`, the public `data`
  field, the `add_*` methods, `run_with_io`, `run_on_with_stats`, `last_stats`, `stages` and
  `stage_count` are removed. `run`, `run_on` and `run_stream` return the call's `RunStats`
  (`elapsed: Duration`, `retries`); `run` drains attached sources and fills attached sinks;
  `plan()` returns the stage plan.
- `Scheduler` is chained: `pipeline`, `pipeline_with`. `PipelineConfig::after(name)`,
  `after_data(name)` and `pause_when(f)` replace `after(name, DependencyKind)` and
  `BackpressureSpec`; a pipeline added after a tick runs on the next one.
- Root exports: connector and transformer types are named by module path
  (`saci::connector::file::FileSource`); `saci::async_trait` is re-exported, so a crate needs no
  `async-trait` dependency; `saci::partition` and `saci::resource` are private.
- Authoring SDK: `saci::processor` and `saci::plugin` are replaced by one `saci::sdk` module
  (`sdk::Config`, `sdk::Error`, `sdk::Result`, `sdk::State`, `sdk::RouteDecision`, `sdk::host`),
  and every macro is reached through `saci::prelude::*`. `export_pipeline!` and `export_plugin!`
  are removed: `#[processor]` exports a WebAssembly component and the new `#[plugin]` a native
  plugin, neither taking arguments; the pipeline's name is the descriptor name. A crate no longer
  writes its own `mod bindings`.
- State is declared on the pipeline with `Pipeline::state::<C>()` (`is_stateful`,
  `restore_state`, `capture_state`), not as a macro argument; `ProcessorState` is `sdk::State`.
- `#[transform]` and `#[fold]` take no arguments: the component and state types come from the
  function's parameters (`fn(row: &mut T)`, `fn(rows: &[T], state: &mut S)`).
- `sdk::host` (`trace`/`debug`/`info`/`warn`/`error`, `metric`, `config`, `config_parse`,
  `with_config` for tests) replaces the generated `saci_config_get`, `saci_config_parse`, `log`
  and `metric` functions and `saci::plugin::host`. `sdk::Config::new()` reads through it and
  fetches each key once.
- `RouteDecision(vec![..])` is `RouteDecision::to([..])` and `RouteDecision::none()`.
- `saci::window_spec` is `saci::window`, the one path of `WindowSpec` (also in the prelude), with
  `WindowSpec::tumbling`, `sliding`, `session`, `with_offset` and `kind`; `validate` returns
  `SaciResult`. `assign_tumbling` and `assign_sliding` are the free functions
  `window::tumbling_id` and `window::sliding_ids` (an iterator).
- `windows`: `WindowedSystemBuilder` is removed. `WindowedSystem::new(T::TIME, spec, function)`
  or `new_named(component, time_field, spec, function)` validates the geometry at construction;
  `key_by` and `allowed_lateness_ms` chain onto it. `WindowFunction::sum`, `min`, `max`, `count`,
  `mean` and `process` build the function. `WindowResults` fields are `on_time`, `late` and
  `dropped`; `SideOutput` and `DroppedLate` are removed. `saci::windows` exports a flat list, with
  `key_hash` for the key hash; an empty run publishes the same result schema as a non-empty one.
- `saci::transformer` is `saci::codec`: `Codec`, `CodecFactory`, `CodecRegistry` (`len`, `names`,
  `is_empty`), and `CsvCodec`, `NdjsonCodec`, `AvroCodec`, `ParquetCodec`, `ArrowIpcCodec` with
  their `*CodecFactory`. Features `transformer-*`, `transformers`, `transformer-contract` and
  `connector-contract` are `codec-*`, `codecs`, `codec-api` and `connector-api`.
  `ConnectorContext::codec` and `channels`, `ServiceBuilder::codec`, `Registry::register_codec`,
  `codecs` and `codec_count`, and `service::config::CodecSpec` follow;
  `ServiceBuilder::register_transformer_mut` is removed. KDL keys are unchanged.
- `codec`: every codec is built with `new()` and chained setters (`CsvCodec::new().has_headers`,
  `NdjsonCodec::new().infer_max`, `AvroCodec::new().compression(AvroCompression).schema_id`).
  A codec factory refuses an option it does not read. `Codec::open_reader` takes a `ReadInput`
  (`File` or `Memory`), and `Codec::media_type` names the HTTP content type.
- `io`: `saci::io::{Source, Sink, RetryingSource, RetryingSink, cast_batch, read_all, write_all}`
  is the one path. `drain_into_dataset` and `drain_dataset` are `read_all(source, data, comp)` and
  `write_all(sink, data, comp)`; `CastingSource` and `build_target_schema` are removed;
  `cast_batch` takes the target as `&Arc<Schema>`.
- Connectors: `TcpIngestSource` is `TcpSource`; `HttpPushSource` and `HttpPushOptions` are
  `HttpListenSource` and `HttpListenConfig`; `HttpSourceOptions`, `HttpSinkOptions` and
  `HttpClientOptions` are `*Config`; `http::Window` is `http::BatchWindow`. `connector::saci`
  (feature `connector-saci`, `SaciSource`, `SaciSink`) is `connector::peer` (`connector-peer`,
  `PeerSource`, `PeerSink`); `connector::opentelemetry` (`connector-opentelemetry`,
  `OpenTelemetryMetrics*`, `SourceModeConfig`) is `connector::otlp` (`connector-otlp`,
  `OtlpMetrics*`, `SourceMode`); `udp::ProbeSettings` is `udp::ProbeConfig`;
  `ClickhouseConnectionConfig` and `S3ConnectionConfig` are `ConnectionConfig` in their module.
  KDL type names are unchanged.
- Connectors: every constructor is `X::new(config, ..)`, a byte connector's taking
  `(config, schema, codec)`: `FileSource::new`/`new_async`, `FileSink::new` (a `truncate` config
  field), `TcpSink::new`, `UdpSink::new`, `PeerSource::new`, `PeerSink::new`, `RedbSink::new`,
  `HttpSource::new`, `HttpSink::new`, `HttpListenSource::new`. `ChannelSource::new` returns
  `(Self, Sender)`; `from_receiver` and `from_sender` are `with_receiver` and `with_sender`.
- Connectors: the file, tcp, udp, peer and channel factories deserialize a config struct and
  refuse an unknown key; a `0` buffer or size is a configuration error instead of being clamped
  (a channel `buffer 0` no longer panics). The HTTP factory refuses a key its role does not read.
- `service`: `BuiltService`, `ServiceFactory`, `StandaloneStats` and `NodeRunStats` are
  `BuiltWorkflow`, `WorkflowFactory`, `WorkflowStats` and `NodeStats`;
  `ServiceBuilder::build_all` is `build`. `ServiceBuilder::new()` registers every compiled-in
  connector and codec (`register_builtin_factories` is no longer public) and
  `ServiceBuilder::empty()` registers none. `with_runtime`, `with_inspector`, `with_dlq_registry`,
  `with_channel_bridge` and `with_wasm_engine` are `runtime` (taking `impl PipelineRuntime`),
  `inspector`, `dlq_registry`, `channels` and `wasm_engine`; `register_source_mut` and
  `register_sink_mut` are removed.
- `PipelineRuntime::run_batch(data, prior)` replaces `run_on`, `run_on_with_state` and
  `run_on_with_state_and_routes`. A native `Pipeline` handed to `ServiceBuilder::runtime`
  carries its declared state and honours a `RouteDecision`, as a wasm or plugin processor does.
- `service`: `ServiceConfig::from_kdl(text)` and `FromStr` parse a config held in memory.
- `wasm-host`: `WasmEngine::new()` returns `SaciResult`; `WasmPipelineRuntime::from_bytes` takes
  its deadline as a `Duration` and `PipelineRuntimeLoader::with_epoch_deadline(ticks)` is
  `with_timeout(Duration)`.
- `service`: the `/status` body loses its `cluster` field; `ClusterProbe`,
  `ClusterProbeSnapshot`, `ClusterStatusBody` and `MemberEntry` are removed.
- `service`: `BuiltWorkflow::run(options)` is the one way to run a workflow; it carries its run
  mode, flow plan and resume flag from the config it was built from. `RunOptions::new(control)`
  takes `live_stats` and `state`, and a `CancellationToken` or `RunControl` converts into it.
  `run_standalone` and `run_stream` are no longer public; `run_supervised` takes the factory
  only. `BuiltWorkflow::builder(id)` assembles a workflow by hand (`source`, `processor`,
  `sink`, `link`, `link_branch`, `run_mode`, `flow`, ...); `BuiltWorkflow` and `BuiltNode` are
  `#[non_exhaustive]`. `NodeStats::id` is `Arc<str>` and `kind` is `&'static str`.
- `service`: every module except `cli` is private; `saci::service::Item` is the one path.
- Connectors: one `Connector` trait (`name`, `roles`, `source`, `sink`, `rebuild`, `live`,
  `detail_keys`) replaces `SourceFactory` and `SinkFactory`; each connector registers once under
  a lowercase name (`channel`, `file`, `redb`, `http`, `http-listen`, `tcp`, `udp`, `peer`,
  `kafka`, `nats`, `s3`, `postgresql`, `mariadb`, `turso`, `clickhouse`, `otlp-metrics`).
  `Registry::register`, `connector`, `names` and `len` replace the per-role lookups;
  `ServiceBuilder::connector` replaces `register_source` and `register_sink`.
- Config: a source or sink names its connector with `connector="file"` (was `type="FileSource"`)
  and its codec with `codec="id"`; the `transformer "id" format=.. { options .. }` node is
  `codec "id" format=.. { config .. }`.
- Config: `run_mode kind=".."` is `run "once"`, `run "continuous"`, `run "stream"` or
  `run "interval" every_ms=N` (`RunMode::Once`, `RunMode::Interval { every_ms }`); cluster keys
  live in one `cluster { }` block; `http disabled=#true` is `http enabled=#false`; `wasm`/`plugin`
  take `path=`; a window's `key_field` is `key_fields`; the inspector takes `retention_ms` and
  `sample_interval_ms`. An unknown top-level key, or `mode "standalone"` with a `cluster` block,
  is an error.
- Config: `schema_fields` is `field` with one `FieldSpec`/`FieldType` for every connector
  (lowercase type names only; `pg_type` and `mariadb_type` are `native_type`), and a workflow
  can declare `schema "Component" { field .. }` once for every node of that component.
  `batch_size` on a kafka or nats source and an http `mode` is `batch_rows`; `schema_from
  "body"` and `"object"` are `"payload"`.
- CLI: `serve` takes `--bind` (replaces `--port`/`SACI_HTTP_PORT`), `--log-format`,
  `--log-level` and `--otlp-endpoint`; `status` and `cluster status` take `--url` (replaces
  `--addr`/`SACI_ADDR`) or read the bind address from `--config`; `cluster join` and
  `cluster leave` are removed. `GET /api/snapshot` takes `window_ms` (was `window_secs`).
- `metrics`: series renamed: `saci_workflow_runs_total` → `saci_workflow_passes_total`,
  `saci_workflow_errors_total` → `saci_workflow_pass_errors_total`, `saci_rows_processed_total`
  → `saci_source_rows_total`, `saci_source_batches_drained_total` → `saci_source_batches_total`,
  `saci_sink_batches_written_total` → `saci_sink_batches_total`, `saci_sink_rows_written_total`
  → `saci_sink_rows_total`, `saci_liveness_counter` → `saci_watchdog_ticks_total`,
  `saci_dlq_letters` → `saci_dlq_letters_pending`, `saci_processor_metric` →
  `saci_processor_custom`.
- `metrics`: each event is recorded once, with its node or workflow attribute; the unattributed
  duplicate sample is gone. A process-wide total is `sum()` over the attribute.

### Added

- `SystemMeta::read_fields`, `write_fields`, `read_components`, `write_components`, `read_resources` and
  `write_resources` read back what a system declared.
- `service::serve(config, builder, ServeOptions)` runs the full service (stores, HTTP plane,
  runners, shutdown budget) from library code and returns a `ServeExit`; the `saci-service
  serve` command calls it.
- `config::to_kdl_string` and `config::to_kdl` write a value tree or any `Serialize` type as KDL, the
  inverse of `from_kdl_str`; `ServiceConfig::to_kdl` writes a whole service config. A program that
  generates its config builds the typed specs and lets saci spell the keywords. Default-valued
  fields are left out, a `dlq` with only a store writes as `dlq "redb"`, and the `config` feature
  turns on `serde_json/preserve_order` so output keeps declaration order.
- Constructors for the config specs: `ServiceConfig::standalone`, `NodeConfig::new`,
  `WorkflowSpec::new`, `SourceSpec::new`, `SinkSpec::new`, `WasmSpec::new`, `PluginSpec::new`,
  `CodecSpec::new`, `LinkSpec::new`, `SchemaSpec::new`, `WindowConfig::new`.
- `ServiceConfig::from_kdl` names the replacement when a config uses a 0.2 spelling (`type=`,
  `transformer`, `run_mode`, `schema_fields`, `module`, `key_field`, the old connector type names).
- `FieldSpec` is `Serialize`; `FieldSpec::new`, `from_arrow` and `from_schema` declare existing
  Arrow fields.
- `runtime::StatelessRuntime`: implement `run(&mut Dataset)` and get `PipelineRuntime` through a
  blanket impl, for runtimes that carry no state and pick no route.
- `service::Registry::names_for(Role)`; every built-in connector module exports its `NAME`
  (`connector::nats::NAME == "nats"`); `saci::codec` re-exports each codec type
  (`saci::codec::NdjsonCodec`).
- `Dataset::with::<C>()` and `with_schema(name, schema)`: consuming, chainable registration.

### Changed

- `Dataset::append` drops the zero-row registration chunk, so a component read after one append
  needs no concatenation; `clone_empty` keeps the prebuilt empty templates `clear` uses.
- `plugin-host`: the output IPC of a native plugin is decoded in place instead of copied first,
  and the input buffer is presized from the previous batch.
- `windows`: sliding windows expand rows in one pre-sized pass, session windows reuse the key hash
  instead of hashing twice, and a `Reduce` aggregate gathers only its input column instead of
  sorting the whole batch.
- `connector-redb` and the HTTP listen source decode a value or request body from memory instead
  of spooling it to a temporary file; `cast_batch` returns its input when the schemas match.
- `connector-tcp`: the source reads frames through a buffered reader into one reused buffer, and
  the sink buffers writes and flushes once per batch; the channel source compares schemas by
  pointer first.
- `service`: the standalone and stream runners copy per-node stats only when they publish them,
  and weigh a carried batch only for a source under flow control.
- `metrics`: the runners, the distributed runner, the healing wrapper, the dead letter queue and
  the processor hosts bind one metric handle per node, so recording a sample allocates no
  attribute.

## 0.2.0 - 2026-11-19

### Breaking

- MSRV bumped from `1.99.0` to `1.100.0` (required for `wasm32-wasip3`).
- `wasm-host`: WebAssembly components now require pure WASI 0.3 (`wasmtime_wasi::p3`,
  `wasm_component_model_async(true)`, `saci:pipeline@0.4.0` with `run-batch: async func(...)`).
  WASI 0.2 components (`wasm32-wasip2`, `wasi:*@0.2.x`, `saci:pipeline@0.3.0`) are no longer linked
  or loaded.
- `processor`: `cargo build --target wasm32-wasip3` and `wit-bindgen` with `features = ["async"]`
  are now required; `saci::processor` no longer pulls or re-exports `pollster` and drives
  `pipeline.run_on_with_stats(&mut dataset).await` directly inside `async fn run_batch`.
- Non-Rust WASI 0.2 guest SDK packages (`packages/saci-sdk-{go,py,ts,kt,kt-ksp,cs}`) and the
  `polyglot` examples have been removed because their toolchains do not yet target pure WASI 0.3;
  the native C ABI plugin SDK and Go plugin (`examples/plugins/settle-go/`) remain supported.

### Changed

- The `saci` package carries an empty `[lints]` table. A workspace that depends on saci by path and
  defines `[workspace.lints]` otherwise gets a `missing_lints_inheritance` warning on every build.
- `PipelineSlot::pipeline` returns `&Pipeline` instead of a `MutexGuard`, and `Pipeline` keeps its last-run
  stats behind a mutex instead of a `Cell`, so a pipeline built without `io` (what a processor builds with)
  is `Sync` and sits in a static. The exported async `run-batch` of a processor therefore no longer holds
  a lock across `.await`: a call entering the instance while another was suspended would have trapped on
  it, and clippy warned `await_holding_lock` in every processor crate.

## 0.1.2 - 2026-11-16

### Added

- `wasm-host`: `WasmPipelineRuntime::with_warm_instances(max_idle)` keeps instantiated processors
  between calls, so a processor can cache what it derives from its config.

## 0.1.1 - 2026-11-14

### Added

- Each crate has its own README as its crates.io page, with a dependency line and an example, plus
  keywords and categories. The `saci` README's example runs as a doc test.
- The `saci` package carries nine runnable examples in `examples/`: `first_pipeline`,
  `scheduler_etl`, `scheduler_etl_parallel`, `scheduler_dag`, `scheduler_parquet_etl`,
  `distributed_scheduler`, `window_aggregation`, `distributed_windowed` and `windowed_fan_in`.

### Changed

- `arrow-arith`, `fnv` and `futures` are optional dependencies. `windows` enables `arrow-arith`
  and `fnv`, `distributed` enables `fnv`, and `service` and `connector-udp` enable `futures`, so a
  build with only the default `engine` feature compiles none of them.

## 0.1.0 - 2026-11-14 (yanked)

### Added

- First release of `saci` and `saci-macros`. `saci` holds the columnar engine, the connectors,
  the byte formats, the processor and plugin SDKs and the `saci-service` host, each behind a
  feature; `saci-macros` holds the processor SDK's derive and attribute macros.

Yanked because the package carried no examples and compiled three dependencies that the default
build never used. Use 0.1.1.
