---
name: saci-connectors
description: Use when adding, changing, configuring, testing or documenting a SACI source or sink connector (`saci::connector` and every `connector-*` feature of the `saci` crate), a `Connector` registration, ConnectorContext, a connector's rebuildable/self-healing contract, a connector's KDL config or example, or the connector matrix test.
---

# SACI connectors

## Contract

`saci::connector` (feature `connector-api`) holds the connector contract: the `Connector` trait,
one trait that registers both roles (`name()`, `roles()`, `source()`, `sink()`, `rebuild()`,
`live()`, `detail_keys()`), `ConnectorContext` (which carries the codec the host resolved for this
node, the optional channel bridge, and the `NodeIdentity` the host binds to every connector it
builds), the `ChannelBridge` trait itself (`connector::bridge`), `parse_fields` and
`parse_optional_fields`. `roles()` defaults to both roles, and `source()` or `sink()` for a role the
connector lacks answers `connector '{name}' has no source` (or `sink`). `rebuild(role, &config)
-> Rebuild` defaults to `Rebuild::No(REBUILD_UNDECLARED)`: whether the host may build this
connector a second time to heal it. The contract needs no host feature, so a connector needs no
dependency on the host. `ConfigValue` is the value type in the `Connector`/`CodecFactory`
signatures, so every connector and codec reaches it through `saci::connector` or `saci::codec`,
which re-export it.

`NodeIdentity { service, workflow, node }` is where a connector instance sits: the `node.label()`
of the service running it (`node.name`, or the decimal `node.id` when unnamed), the workflow it is
declared in, and its own node id. `ConnectorContext::with_identity` binds it and
`identity(what) -> Result<&NodeIdentity, SaciError>` reads it, mirroring `codec(what)`: a
connector built with none gets a configuration error naming itself. `Rebuilder` carries it, so a
heal rebuilds with the same identity; `builder.rs`'s `build_source_node`/`build_sink_node` pass
`Some(...)` and `dlq.rs` passes `None`, because a dead-letter store is not a peer-facing node.

The `engine` feature provides the `Source`/`Sink` traits, the `RetryingSource`/`RetryingSink`
wrappers, `cast_batch(&batch, &Arc<Schema>, &CastOptions)`, and `read_all(&mut source, &mut data,
"Comp")` / `write_all(&mut sink, &data, "Comp")`; all of them are exported from `saci::io`. A
connector moves bytes and a codec turns bytes into `RecordBatch`es and back, so transport and
format are separate modules. Connectors, each `saci::connector::<name>`: `channel`, `clickhouse`,
`file`, `http`, `kafka`, `mariadb`, `nats`, `otlp`, `peer`, `postgresql`, `redb`, `s3`,
`tcp`, `turso`, `udp`. Codecs, each `saci::codec::<name>`: `arrow_ipc`, `avro`, `csv`,
`ndjson`, `parquet`, each registered under its own
`format` name. A byte-carrying source or sink node names a declared `codec` node's id with
`codec="id"` (the KDL spelling of a codec declaration);
`ServiceBuilder` resolves that node's `format` against the `CodecRegistry` in
`saci::codec` once per workflow build and hands the result to the connector inside a
`ConnectorContext`, which a connector reads with `codec(what)`, so no connector resolves a format
itself. The same context carries the channel registry through `channels()`. The `service` feature
owns the `Registry`; `ServiceBuilder::new()` registers every compiled-in connector and codec
through `register_builtin_factories` (`pub(crate)`), `ServiceBuilder::empty()` registers nothing,
and the chain extends it through `ServiceBuilder::connector(c)` and `ServiceBuilder::codec(f)`
(`Registry::register_codec`). `Registry::connector(name)` and `Registry::names()` look connectors
up; an unknown name is `no connector named '{name}' is registered`. A connector
that holds a whole document passes it to `Codec::open_reader` as `ReadInput::Memory`; one that
spools a large document to disk passes `ReadInput::File`.

- `Source::request_batch_rows` is the advisory counterpart `KafkaSource`, `NatsSource`,
  `PostgresSource` and `MariadbSource` act on; every other source is still governed, reshaped with a zero-copy
  `RecordBatch::slice`. The admission policy itself, including the windowed-path exception that
  withholds the hint, is in skill `saci-service`.
- `saci_sink_pending_rows` is the same number the adaptive flow controller reads as congestion,
  taken from `Sink::pending_rows`; a sink that answers `None` records nothing rather than zero.
- `Source::finish` is the source-side counterpart of `Sink::finish`: called once, after the last
  `next_batch`, for a source whose delivery is a commitment. The default does nothing, `Box`,
  `RetryingSource` and `HealingSource` all forward it, and both runners call it
  per exit path after the sinks are finished, so a source that consumes what it handed over does
  it only once the downstream write landed. A source dropped without it consumes nothing, which
  is a re-delivery rather than a loss. `RedbSource`'s `consume` mode and a `FileSource` watch with
  a `state_path` implement it; the watch writes the record of the files it read there, so a source
  dropped without `finish` records nothing and a restart reads those files again.
- `Source::position` returns an opaque replay token (`None` by default; at most one call per
  checkpoint, so it may allocate) that a checkpoint stores. `Source::seek(&SeekTarget { unix_ms,
  position })` runs once before the first `next_batch`, when a cursor reset queued a seek for the
  source: it moves the source back so it delivers again what followed the target, and answers
  `SeekOutcome::Rewound { position }` (a human-readable resume point) or
  `SeekOutcome::Unsupported(reason)`, the default for a source that keeps no replayable position.
  `position: None` means no checkpoint was retained: seek by `unix_ms`, or to the origin when
  `SeekTarget::is_origin` (time 0, no token). An `Err` leaves the seek queued for the next start.
  `Box`, `RetryingSource`, `HealingSource`, `DecryptingSource` and the backfill's
  `TimeWindowSource` forward both, so a wrapper added to the chain forwards them too. Implemented
  by: `kafka` (rewrites the consumer group's committed offsets and never moves one forward; its
  token is the next offset of each assigned partition, and a `compacted` snapshot is `Unsupported`), `nats`
  (JetStream only: `seek` itself connects and creates the consumer again at the stream sequence the token holds, at the
  first message at or after `unix_ms`, or at the oldest retained message for the origin; core NATS
  is `Unsupported`), `postgresql` (`polling` and `cdc_trigger`; a `cdc_logical` slot cannot move
  backwards), `mariadb` (`polling`, `cdc_trigger`, `cdc_binlog`), `turso` (`polling` and `cdc`;
  `dump` is `Unsupported`), `clickhouse` (`polling`, whose cursor lives in memory, so its origin is
  `initial_cursor`; `dump` and `query` are `Unsupported`) and `file` (a watch with `state_path`
  drops the files read at or after the target time from its record so they are read again, each
  entry carrying `read_at_ms`, when its last batch was handed over; any other file
  source is `Unsupported`). A database source rewrites its offset row from a token or deletes it
  for the origin; a time with no token is `Unsupported`.
- `build_topology` copies connector config through each connector's own
  `Connector::detail_keys(role)` list, never a blanket copy of `SourceSpec.config`, which holds DSNs
  and credentials. Keys outside the list are dropped, not masked.
- `ConnectorContext::skip_corrupt()` reflects source `on_corrupt` (`drop` or `dlq`); byte/frame
  sources (`file`, `s3`, `redb`, `http`, `http-listen`, `udp`, `tcp`, `nats`, `kafka`) wire
  `Source::set_skip_corrupt` and `Source::drain_corrupt` to isolate malformed records instead of
  failing valid rows or batches. The runners drain a source's corrupt records only after
  `next_batch` returns, so a live source (`tcp`, `udp`) whose frame isolated records and yielded no
  rows returns an empty batch to wake them; a runner skips a batch of no rows, and `TimeWindowSource`
  does the same for a batch wholly outside its window.

## Self-healing contract

The full healing state machine and its config keys are in skill `saci-service`; this is the part a
connector author implements.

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

`ChannelSource` and `ChannelSink` are rebuildable on workflow restart and reload: `ChannelRegistry`
tracks active flags per named slot (`ChannelSlot`) and frees them on `Drop` (still refusing two
concurrent live sinks or two concurrent live sources for the same channel name), so
`rebuild_blocker` reports `channel` workflows as `restartable: true`. Either half may start first.
A slot that no half holds, with no parked sender and no queued run left to deliver, is replaced
when a half asks for it with another schema or `buffer`, so a reload may change both; a slot with
a live half or queued batches keeps its first schema and buffer and refuses a different one.
A source that starts first makes the channel and parks its sender for the sink that follows. Each
sink run installs its own channel, whose receiver queues in the slot (`unclaimed`) while no source
owns it, and the slot keeps no sender for it: a source that starts after a sink finished reads
that run's batches and then sees EOF, and runs queued before any source existed are delivered
oldest first, each to its end. A run that wrote nothing and ended is dropped from the queue, and
each queued run holds at most `buffer` batches, so a running sink waits at `buffer` while no source
reads. `ChannelSource::drop` hands its receiver back to the front of `unclaimed` (`release_source`)
unless it is closed and empty, so a batch queued for a consumer that restarts reaches the next
source. A source that reaches EOF on one run's receiver takes the next queued one
(`take_next_rx`) before it reports EOF. Under the standalone runner a channel consumer's pass
ends when the producing sink closes, its flow-control credit is spent or the workflow stops, and
the consumer writes what it read then. On a stop mid-drain, rows fanned straight into a sink's
staging buffer are written (`flush_and_finish_all`); rows appended to a processor's dataset are
dropped, because that processor does not run.

## Connectors

One constructor rule: `X::new(config, ..)`. A byte connector takes `(config, schema, codec)`;
`FileSource` and `HttpSource` take the schema as `Option<Arc<Schema>>`. A connector that owns its
encoding takes `(config, schema, identity)` (`PeerSource`, `PeerSink`) or `(config,
Option<Arc<Schema>>)` (`OtlpMetricsSource`, `OtlpMetricsSink`).
`FileSource::new_async` moves the open off the executor, `FileSink::new` appends unless
`FileSinkConfig.truncate` is set, `RedbSink::new` opens the file. `ChannelSource::new(schema,
buffer)` returns `(Self, Sender)` and `ChannelSink::new` returns `(Self, Receiver)`;
`with_receiver` and `with_sender` wrap an endpoint the registry resolved. The config types are
`FileSourceConfig`, `FileSinkConfig`, `TcpSourceConfig`, `TcpSinkConfig`, `UdpSourceConfig`,
`UdpSinkConfig` (with `udp::ProbeConfig`), `PeerSourceConfig`, `PeerSinkConfig`,
`HttpSourceConfig` (with `HttpClientConfig` and `http::BatchWindow`), `HttpSinkConfig` and
`HttpListenConfig`, each with `new(<required>)`, plus `ConnectionConfig` in `connector::clickhouse`
and `connector::s3`. The file, tcp, udp, peer and channel factories drop `field` entries from a
clone of the table (`without_fields`) and deserialize the rest with `deserialize_config`:
the structs are `deny_unknown_fields`, a wrong type names its key, and a `0` for a `buffer` or size
key is the error `{connector}: '{key}' must be at least 1` (`at_least_one`). The HTTP factory keeps
its hand parser and refuses a key outside the role's list as `http: unknown key '{key}'`. The key
sets: file source `path`, `glob`, `compression`, `hive_partitioning`, `partition_filter`, `watch`,
`table_format` and `max_decompressed_bytes` (default 17179869184), file sink `path`, `truncate`,
`compression`, `partition_by`, `include_partition_columns`, `rotate`, and `table_format`; tcp
source `bind`, `buffer` (64), `max_frame_bytes` (8 MiB) and `tls` (`ServerTlsConfig`), tcp sink
`connect` and `tls` (`ClientTlsConfig`); udp source `bind`, `multicast_group`,
`multicast_interface` (an IPv4 interface address, IPv4 group only) and `buffer`
(64), udp sink `connect` (one or many), `broadcast`, `max_datagram_bytes` (65507, 1 to 65507) and
`probe`; peer source `bind`, `buffer` (64), `max_frame_bytes` and `tls` (`ServerTlsConfig`), peer
sink `connect` (one or many), `handshake_timeout_ms` (5000) and `tls` (`ClientTlsConfig`); channel
`name` and `buffer` (8). A `buffer` of 0 is
`channel: 'buffer' must be at least 1`, and the same on tcp, udp and peer. A codec factory rejects
an unknown key as `{format}: unknown option '{key}'`.

Schemas: a source or sink declares its columns with `field "name" type=t` lines. The per-field keys
are `type`, `nullable` (default true), `precision`, `scale`, `item` and `native_type`; an unknown
key is an error. Type names are lowercase only: `boolean`, `int8`, `int16`, `int32`, `int64`,
`uint8`, `uint16`, `uint32`, `uint64`, `float32`, `float64`, `utf8`, `largeutf8`, `json`,
`binary`, `date32`, `date64`, `time64_micros`, `timestamp_micros`, `timestamp_micros_utc`,
`timestamp_millis`, `uuid`, `decimal128` (needs `precision` and `scale`),
`interval_month_day_nano` and `list` (needs `item`). `postgresql`, `mariadb`, `turso` and
`clickhouse` refuse a variant they do not map with `{connector}: field '{name}' has type
'{ty}', which this connector does not map`. A `schema "id" { field ... }` block inside a
`workflow` supplies its fields to every source or sink whose `component` equals the id and that
declares no `field` line of its own; schema ids are unique per workflow and each holds at least one
valid `field`.

- Every connector that uses `rustls` shares `saci::tls` (behind the `tls` feature):
  `ClientTlsConfig { ca_file, cert_file, key_file, server_name, use_platform_roots }` (the OTLP
  sinks and pull sources refuse `server_name`, since reqwest cannot override the verified name),
  `ServerTlsConfig { cert_file, key_file, client_ca_file }` (the one server-side type: `tcp`,
  `peer`, `otlp` push, and `HttpListenConfig::tls` all hold it, and there is no `http::ServerTls`),
  `load_client_config`, `load_server_config`, and `resolve_server_name`, all pinned to
  `rustls::crypto::aws_lc_rs::default_provider()`. The pub(crate) helpers (`read_pem`, `parse_certs`,
  `parse_private_key`, `load_client_identity`, `build_client_config`) take the option name as the
  user wrote it, so an error says `tls.ca_file`, or `connection.sslkey` for `postgresql`, never a
  `tls` block the connector lacks; the HTTP/3 client builds its configuration through the same
  `build_client_config`.
- `connector::channel`: `ChannelSource`, `ChannelSink`, an in-memory mpsc transport.
  `Sink::pending_rows` reports the row backlog still queued, not the message count.
  `ChannelRegistry` is the name-keyed `ChannelBridge` pairing a sink in one workflow with a source
  in another.
- `connector::file`: `FileSource`, `FileSink`, local-file IO, format from a codec, transparent
  compression (`compression` = `none` | `auto` | `gzip` | `zstd` | `br` via
  `connector::compression::FileCompression`; the source's `max_decompressed_bytes`, at least 1,
  fails a decompressed file past that size instead of filling the disk), globbing (`glob`), live
  directory `watch` (`poll_interval_ms` 1000, `settle_ms` 200, `state_path`, `stop_at_end`; a
  file or directory named with a leading `.`, or a leading `_` without `=`, such as
  `_delta_log`, is skipped; `stop_at_end` reaches EOF only once every pending file has settled and
  been read; a file enters the in-memory record when `next_batch` dequeues the end marker the
  reader thread sends after its last batch, and the record in `state_path` is written by
  `Source::finish`; a `path` holding `*`, `?` or `[` is a glob only when nothing exists at that
  path), Hive-style directory
  partitioning (`partition_by`, `include_partition_columns`, `hive_partitioning`,
  `partition_filter` via `connector::partition`; a partition value is percent-encoded once,
  `encode_hive_value`), file rotation (`rotate` = `max_rows` 100000, `max_bytes` 134217728,
  `max_age_ms` 60000, `prefix` `"part"`, `suffix`; `0` turns a threshold off), and lakehouse
  tables (`table_format`, below). A sink with `partition_by` or `table_format` and no `rotate`
  rotates at those defaults, and a partition that sits idle is flushed by age on
  the next write to any partition. A compressed single file (no `partition_by`, `rotate` or
  `table_format`) is written once, at `finish`, and replaces the file, so `FileSink::new` refuses it
  without `truncate=#true`.
  Single-file `FileSink` (including uncompressed `compression="auto"` paths) makes `write_batch`
  exactly-once under `RetryingSink` and cancellation: it records
  the file length before each batch (`pending`), flushes (`BatchWriter::flush`) and syncs, and on
  any failure, or at the top of the next call after a dropped future, drops the writer and cuts
  the file back (`recover`). It reopens a writer when no batch has landed (cut to the batch's
  start; `plan` refuses instead if the writer wrote through the handle at open, `writer_base`) or
  the writer is `restartable()` (ndjson, csv without a header); otherwise
  (csv with a header, avro, arrow-ipc, parquet) it refuses every later call. The writer's handle
  stays `append`; the cut uses a second `write(true)` handle (Windows denies `set_len` on an
  append-only one). Writers write through `Counting`, and `recover` cuts only when the file length
  equals the pre-batch length plus the bytes counted, else another process appended: it leaves the
  file and refuses later calls. A failed `finish` also refuses later calls. `FileConnector::rebuild`
  marks `MultiFileSink` (`partition_by`, `rotate`, `table_format`, or active compression),
  `truncate=#true`, and sources as `Rebuild::No` so buffered rows or target streams are not lost.
- `connector::table_format` (`table_format/`, used by `file` and `s3`): Delta Lake and Apache
  Iceberg v2 over `TableStorage` (`LocalTableStorage`, and `ObjectTableStorage` under
  `connector-s3`: `list_prefix`, `list_from`, `get_bytes`, `get_range`, `put_bytes`,
  `put_if_not_exists`, `relative_to_root`, `location`). `mod.rs` holds what both formats share and
  `delta*.rs`, `iceberg*.rs`, `merge.rs`, `stats.rs` and `storage.rs` the rest. Both hold Parquet
  data files: another `format` or an outer `compression` is refused at construction
  (`validate_for_source` and `validate_for_sink`), and an Iceberg sink also needs
  `include_partition_columns` and identity-partitionable `partition_by` columns. Keys: source
  `kind`, `version` (a Delta version or an Iceberg snapshot id), `timestamp_as_of` (Unix ms, exclusive
  with `version`) and `schema_evolution`; sink `kind`, `write_mode` (`append`, `overwrite`,
  `merge`), `merge_keys` (each a schema column; required for `merge`, and then covering every
  `partition_by` column, since a merge searches only the incoming row's partition),
  `schema_evolution`, `compact_min_files` (at least
  2), `compact_target_bytes` (default 134217728, at least 1: a file at or above it is left alone by
  compaction and a compacted file is packed up to it) and `max_commit_retries` (default 10, retries
  after the first attempt). A sink commits once, at `finish`; Iceberg partition text is compared
  through `WritePlan::canonical_partition_values`, and compaction resolves its `WritePlan` again
  against the table as committed.
  - The contract both formats implement: `DataFileEntry { path, size, num_records,
    partition_values, columns, deletion_vector, raw_stats }` with `ColumnStats { null_count,
    nan_count, lower, upper }` and typed `StatValue::{Bool, Int, Float, Decimal, Utf8, Binary}`
    (`compute_file_stats` produces them; `PartitionFilter::matches_stats` compares a stat only
    with a literal of its own kind and cannot prune on any other pair);
    `load_snapshot(storage, kind, version, timestamp_as_of, LoadScope, cached)` with
    `LoadScope::{Header, Files(filter), Rows(filter)}` (Delta ignores the scope, Iceberg ignores
    `cached`; a source loads `Rows`, the commit loop `Header` to append, `Files` to overwrite and
    `Rows` to merge or compact); `TableCommit { snapshot, schema, partition_columns,
    materialize_partition_columns, added, removed, op, plan }` with `TableOp::{Append, Overwrite,
    Merge, Compact}`, whose format `commit` returns `Some(version or snapshot id)` or `None` when
    another writer took the slot, which the `max_commit_retries` loop retries;
    `FileReadPlan::{Plain, Delta, Iceberg}` from `file_read_plan(storage, snapshot, entry)`, whose
    `apply(batch)` brings a batch to the table's logical shape (Delta column renames and deletion
    vectors, Iceberg schema conformance and position deletes) and answers `None` when every row is
    deleted.
  - Delta (`_delta_log/%020d.json`): reads reader versions 1 to 3 (column mapping by name or id,
    deletion vectors, `timestampNtz`, `vacuumProtocolCheck`) and writes writer versions 1 and 2, or
    7 with `appendOnly`, `invariants`, `timestampNtz`, `deletionVectors` and `vacuumProtocolCheck`;
    a classic single-file checkpoint (`<version>.checkpoint.parquet` with `_last_checkpoint`) every
    `delta.checkpointInterval` commits (default 10), and reads multi-part ones. A read refuses by
    name a reader feature outside that list and `v2Checkpoint`. A write additionally refuses a
    column-mapped table, `minWriterVersion` 3 to 6 or a writer feature outside the list above, a
    column carrying `delta.invariants`, a generation expression or an identity,
    `delta.enableChangeDataFeed`, and overwrite or merge on a `delta.appendOnly` table.
    A partition column is a string, integer, boolean or date.
  - Iceberg (format version 2 only): `metadata/v<N>.metadata.json`, Avro manifests and manifest
    lists (`apache-avro`), Parquet data files and position deletes (read with the `parquet` crate
    directly, so not gated on `codec-parquet`); a commit is `put_if_not_exists` of the next
    metadata file and changes only the keys it owns, so what other engines wrote survives; it is
    copy-on-write. It writes identity partitions and reads identity, `void`, `year`, `month`, `day`,
    `hour`, `bucket[N]` and `truncate[W]`. It refuses equality deletes, a snapshot with no manifest
    list, and a catalog-managed table (current metadata file not named `v<N>.metadata.json`).
    `tests/iceberg_interop.rs` has PyIceberg and DuckDB read what saci writes and saci read a
    PyIceberg table; it needs `crates/saci/tests/fixtures/iceberg/requirements.txt` installed and
    runs under the `ci` nextest profile only.
- `connector::http` (`http/listen.rs` holds the listener): `HttpSource`, `HttpSink`,
  `HttpListenSource` (connector `http-listen`): two halves that dial and one
  that listens, each decoded and encoded by a codec. `http_version` picks `"auto"`, `"1.1"`,
  `"2"` or `"3"` per node. reqwest carries HTTP/1.1 and HTTP/2, a direct `h3`/`h3-quinn`/`quinn`
  client carries HTTP/3, and `"auto"` never reaches it, because nothing here reads `Alt-Svc` and
  there is no h2c upgrade; `"2"` is prior knowledge, so it is h2c on an http url, and `"3"` needs
  an https one. `tls { ca_file cert_file key_file }` adds a private CA as an extra root and
  presents a client certificate on the two dialling halves. Every rustls configuration is built on
  the `aws-lc-rs` provider. No request at build.
  - `mode kind` is the source's read shape. `document` is one GET spooled to a temp file and read
    through the codec's stream surface; it reports EOF at the end of that stream and re-arms,
    so `interval` re-reads the resource on every tick. `lines` reads a body that never ends as
    newline-delimited records, `events` reads one as `text/event-stream` and takes `event` to
    filter to one event name; both go through the message surface, close a batch at `batch_rows`
    frames or `poll_timeout_ms`, re-request a body that ended after `reconnect_ms`, require
    `field` lines, and are live sources only the stream runner drives, alongside the connectors
    `tcp`, `udp`, `peer` and `http-listen`. `max_body_bytes` caps a document body, or one frame in a
    streaming kind.
  - `pagination "link"` follows `Link: <...>; rel="next"` as one read. A relative target resolves
    against the url the response came from, the last hop when the GET was redirected, as RFC
    8288's link context requires, and a next link naming either end of that redirect is refused as
    a page pointing back at itself. `conditional #true` sends the `etag` and `last-modified` the
    last response carried, so an unchanged resource answers `304` and decodes nothing. Both are
    `kind="document"` only, as is `schema_from "payload"`.
  - The sink sends one self-contained document per batch and derives its `content-type` from the
    codec's `media_type()` (`text/csv`, `application/x-ndjson`,
    `application/vnd.apache.parquet`, `avro/binary`, `application/vnd.apache.arrow.stream`) unless
    `headers` names one. `content_encoding` `"gzip"`, `"br"` or `"zstd"` compresses the whole body
    and declares it, refused next to a `content-encoding` header. Response bodies are decompressed
    transparently, and a `headers` entry for `accept-encoding` is the opt-out.
  - Redirects split by half. The source takes reqwest's own policy, ten hops with a `301`, `302`
    or `303` followed as a `GET`, which is what it sent anyway. The sink follows `307` and `308`
    only, the two that keep the method and the body, and reports every other 3xx as
    `HttpSink: status 302 Found from {url}`: following one would send a bodyless `GET` and report
    the new target's `200` for a batch that never arrived. The HTTP/3 client follows nothing.
  - `HttpListenSource` binds at build the way `tcp` and `udp` do and never reaches EOF. One
    `hyper-util` auto listener serves HTTP/1.1 and h2c on `bind`, both sub-builders carrying a
    `TokioTimer`, which is what arms hyper's 30 second HTTP/1 header read timeout: with no timer
    an idle keep-alive connection holds its handler, and the ingest channel with it, for as long
    as the peer keeps the socket open. A `tls { cert_file key_file }` block terminates TLS with
    ALPN `h2` then `http/1.1`, and `quic_bind` adds HTTP/3 on its own UDP port, advertised as
    `alt-svc` on every TCP response. `client_ca_file` enables mutual TLS via `WebPkiClientVerifier`,
    while `ca_file` stays refused on listeners (`http: 'ca_file' is not a listener key`); callers
    can also be authenticated by `auth { bearer }`, the scheme matched without regard to case and
    the token compared in constant time. One request is one whole document on `path` with a method
    `methods` lists,
    accepted whole or not at all because every batch it decoded to is queued in one send: `202`
    once the document is queued, `404` another path, `405` with `allow`, `401` a missing or wrong
    token, `413` over `max_body_bytes`, announced or discovered, `400` both a document the format
    could not read (also sent down the channel, so the runner counts it) and a body the transport
    could not deliver, `500` only a spool failure. A retry of a request the source refused, any
    4xx or 5xx, duplicates no rows; a retry after the client stopped waiting for the `202`, say
    on a timeout while the channel is full, can, because hyper polls that request to completion
    and queues its document anyway, so ingest is at-least-once. `buffer` counts queued documents
    rather than batches, and is the one lenient key, clamped to at least 1 and defaulting to 64.
    A connection has 30 seconds, the same figure hyper gives a request head, to
    finish its TLS handshake or to send bytes that decide the protocol; one that stalls before
    that is dropped, so it holds no handler and no ingest sender. Under `tls` the negotiated ALPN
    picks `http1_only` or `http2_only`, so nothing is sniffed at all.
  - Every optional key of all three halves is refused when it is present with the wrong type,
    `timeout_ms` and the sink's `method` included, and an `auth` table with no `bearer` key names
    that key. `buffer` is the sole lenient exception.
  - Series, on the process-global meter with no registration: `saci_http_requests_total`
    (`role` = `source`, `sink` or `push`, plus `method` and `status`),
    `saci_http_request_errors_total` (`kind` = `transport`, `status`, `decode`, `size` or `auth`),
    `saci_http_request_duration_seconds` and `saci_http_bytes_total` (`direction` = `in` or `out`),
    each also labelled `workflow` and `node` once the host bound a `NodeIdentity`. They are emitted
    under the `metrics` feature and the push source's spans under `tracing`; `service` enables both.
- `connector::kafka`: `KafkaSource`, `KafkaSink`, librdkafka-backed, one topic or several; the
  source's batch size key is `batch_rows`.
- `connector::nats`: `NatsSource`, `NatsSink`, core subject pub/sub or JetStream, chosen by a
  mode node's `kind` key; the source's batch size key is `batch_rows`.
- `connector::otlp` (connectors `otlp-metrics`, `otlp-logs`, `otlp-traces`):
  - `OtlpMetricsSource`/`OtlpMetricsSink` (`otlp-metrics`, `/v1/metrics`),
  - `OtlpLogsSource`/`OtlpLogsSink` (`otlp-logs`, `/v1/logs`, `logs.rs`),
  - `OtlpTracesSource`/`OtlpTracesSink` (`otlp-traces`, `/v1/traces`, `traces.rs`),
  all speaking OTLP/HTTP Protobuf or JSON with no codec: an OTLP request is the wire format, so
  the connector decodes and encodes it itself (`OtlpHttpSource` / `HttpExporter`) the way `peer`
  owns Arrow IPC. The mode enum is `otlp::SourceMode`.
  - Rows are the connector's Arrow view of OTLP, documented in its `schema` module.
    `schema::metrics_schema` is the ten-column canonical schema a source with no `field` lines
    emits, one row per data point (name, value, timestamp, kind, unit, description, attributes,
    resource_attributes, count, start_timestamp). `field` lines replace it: each declared column
    is filled from the canonical column of the same name, and otherwise from the attribute of that
    name, and the metric value goes to `value` or to the first declared numeric column no canonical
    name claims. A request that leaves a `nullable=#false` column without a value is a 400.
  - Four reserved keys inside the `attributes` object carry what has no column, and a sink consumes
    each: `otel.scope`, `otel.aggregation_temporality`, `otel.monotonic`, `otel.distribution` (a
    histogram's bounds and counts, an exponential histogram's scale, zero count and both bucket
    sets, or a summary's quantiles). A `bytesValue` attribute is `{"otel.bytes": "<base64>"}`, and
    a non-finite double is the string `"NaN"`, `"Infinity"` or `"-Infinity"`, which a sink
    exports as a string attribute (a non-finite `Float64` cell is refused). Exemplars,
    `Metric.metadata`, both `schema_url` fields and every `dropped_attributes_count` are not
    carried at all.
  - Logs and traces have their own canonical schemas (`logs_schema`, `traces_schema`, with
    `column::*` names). A log row has `timestamp`, `observed_timestamp`, `severity_number`,
    `severity_text`, `body`, `body_type`, `trace_id`, `span_id`, `flags`, `event_name`,
    `attributes`, `resource_attributes`, `scope_name` and `scope_version`. `body_type` is `"json"`
    when `body` holds the JSON text of a structured body, and null or `"string"` when it is the
    string itself, so a body survives a source to sink round trip as it came. `flags` carries the
    trace flags of a log or span, and an instrumentation scope's attributes travel under
    `otel.scope` in `attributes`. A span row has `trace_id`, `span_id`, `parent_span_id`,
    `trace_state`, `flags`, `name`, `kind`, `start_timestamp`, `end_timestamp`, `status_code`,
    `status_message`, `attributes`, `events` and `links` (JSON), the resource and scope columns. A
    log whose `trace_id` or `span_id` has the wrong length reads as null; a span with such an id,
    or an empty or all-zero one, is left out and counted in `partial_success`.
  - Source modes: `push` (the default, and what the top-level `bind`/`path`/`auth`/`buffer`/
    `max_body_bytes` shorthand builds) binds `127.0.0.1:4318` and the signal's path (`/v1/metrics`,
    `/v1/logs` or `/v1/traces`, also the default of a `mode` block's `path`) and never reaches
    EOF, so it is live and only the stream runner drives it; `pull` reads `mode.url` once with
    `stop_at_end`, or every `mode.interval_ms`. A shorthand key beside a `mode` block is refused.
    `path` must be absolute, `auth.bearer` must not be empty and `interval_ms` must be at least 1
    unless `stop_at_end` is set; `buffer` is the one lenient key, clamped to at least 1.
  - The listener answers `200` with the signal's export response for a body it took, and a
    body it took in part carries `partial_success` naming the data points no column holds.
    `401` a missing or wrong bearer token, `404` another path, `405` another method with
    `allow: POST`, `413` over `max_body_bytes` (also what a gzip body inflates to), `415` a
    `content-type` that is neither
    `application/x-protobuf` nor `application/json` (an empty one means protobuf) or a
    `content-encoding` other than `gzip` and `identity`, and `400` a body
    that is not an OTLP request in its own encoding. A `400` is also sent down the ingest channel,
    so the runner counts it. One body queues every row it converted in one send, so a retry of a
    refused request duplicates no row.
  - Sink keys: `url` (a base url gains the signal's path, `/v1/metrics`, `/v1/logs` or `/v1/traces`), `encoding` `protobuf` or `json`,
    `headers`, `timeout_ms`, `tls` (`ClientTlsConfig` on `pull` and `OtlpMetricsSinkConfig`,
    `ServerTlsConfig` with HTTP/1.1 + HTTP/2 ALPN on `push`), `service_name` (the `service.name`
    resource attribute, unless a row's
    own resource attributes name one), `metric_name` (the fallback name, `saci_metric`),
    `batch_rows`, which splits a larger batch into several exports, and `field` lines, which both
    a source and a sink parse into the schema they report to the workflow graph check; the
    conversion itself reads a batch's own columns by name, so a declaration changes no row. Rows are
    grouped into one resource, scope and metric per distinct resource attributes, scope, and metric name, kind,
    unit, description, temporality and monotonic flag; a `sum` row defaults to a cumulative sum
    that may decrease. A non-finite double is refused, and a `u64` beyond `i64::MAX` goes as a
    double. Any status outside 2xx is a `SaciError::Store` naming the collector's own reason.
  - `Source::finish`, `request_batch_rows` and the metrics feature are not used: an export is
    awaited inside `write_batch`, so `Sink::pending_rows` answers `Some(0)`.
- `connector::postgresql`: `PostgresSource`, `PostgresSink`, native (non-JDBC) client, TLS (and
  optional client certificate mTLS via `connection.sslcert` and `connection.sslkey` when `sslmode`
  is enabled), and `polling` / `cdc_trigger` / `cdc_logical` read modes. Every PostgreSQL type is
  read/write through
  `ROWS` in `connector/postgresql/types.rs`; an unmatched type is canonical text. `field`'s `native_type` forces
  and asserts the type; `list` plus `item` cover one-dimensional arrays. `tests/postgresql_all_types.rs` is
  the Docker round-trip per type family. A sink flush is one transaction; a failed `write_batch`
  does not keep its own batch (`RetryingSink` re-drives the same one, so keeping it would write it
  twice), while rows an earlier call accepted under `flush_rows` and a failed `finish` stay
  buffered. The buffer is cloned, not taken, for the write, and `first_write_done` is set only after
  a commit and never reset by a reconnect. A dropped (cancelled) call leaves `own_rows` set and the
  next call takes that batch back out (`recover`); the session is reused, because tokio-postgres
  queues a `ROLLBACK` for a dropped transaction and fails a dropped `COPY` ahead of the next request.
- `connector::mariadb`: `MariadbSource`, `MariadbSink`, one native client (`mysql_async`, rustls on
  aws-lc-rs) for both MariaDB and MySQL servers; `Flavor::{Mariadb, Mysql}` is detected per connection from
  `SELECT VERSION()` and only the SQL spelling differs (statement timeout, upsert tail). No codec:
  rows arrive typed. Source modes: `polling` (cursor column, optional tiebreak); `cdc_trigger`, either an
  operator outbox or `install_triggers #true`, where the connector creates the three row triggers and
  the changelog table `saci_cdc_<name>` and reads it by `__seq`, defaulting to `delete_acked`
  retention; `cdc_binlog`, the row binlog by file and position on both servers or by GTID on MySQL
  only, with an optional `snapshot "initial"` that reads existing rows as `R` and pins its own
  position. Reserved `__` columns (`__op`, `__seq`, `__table`, `__binlog_file`, `__binlog_pos`,
  `__gtid`, `__commit_ts`) are filled by `cdc_binlog` and installed `cdc_trigger` only, and
  `validate` refuses them elsewhere; an outbox may carry its own `__op`. Sink `write_mode`:
  `append`, `upsert`, `ignore_conflicts` and `apply_changes` (applies the declared `__op`, deletes
  included, in row order); sink sessions run a strict `sql_mode`. A sink flush is one transaction; a
  failed `write_batch` does not keep its own batch (`RetryingSink` re-drives the same one, so keeping
  it would write it twice), while rows an earlier call accepted under `flush_rows` and a failed
  `finish` stay buffered. A statement holds at most `min(chunk_rows, 65535 / columns)` rows and, by
  `Chunker`, the session's `max_allowed_packet` in estimated bytes. `ssl_mode "verify_ca"` checks the
  host name too while `mysql_async`'s skip matches a rustls error text rustls 0.23 no longer emits
  (`tests/mariadb_tls.rs` pins it). A dropped (cancelled) call leaves `in_flight` set and the next call discards the session (`recover`), so a connection mid-statement is never reused; the saci service itself only drops the processor future, but a library caller may drop a sink one. Cursor and binlog positions persist
  in the offset table `saci_source_offsets` (`INSERT ... ON DUPLICATE KEY UPDATE`, shaped per flavour).
  A cursor over an `AUTO_INCREMENT` integer column (polling, an outbox id, `__seq`; found per session
  in `information_schema.COLUMNS.EXTRA`) is numbered at write, not at commit, so `Holes` in
  `connector/mariadb/source/sequence.rs` holds back the rows behind a gap wider than
  `@@GLOBAL.auto_increment_increment` until a row fills it or the gap is passed. With `PROCESS`
  (probed once per session, `SELECT COUNT(*) FROM information_schema.INNODB_TRX`, error 1227 on
  both servers without it) the reader records, after the read that first shows a hole, the ids
  of running transactions with `trx_rows_modified > 0` or `trx_state = 'LOCK WAIT'` (an insert holds
  its number while it waits on a lock; own session excluded). That list must be newer than the read,
  and the server rebuilds `INNODB_TRX` only after 0.1 s without a read of it (so a fast monitor keeps
  it stale; the gate is the last read, not the last rebuild): `fresh_writers` reads the table inside
  its own transaction with a nonce in the statement (`/* saci-canary-N */`) and accepts the list only
  when a row of its own thread shows that statement in `trx_query` (a thread-id match alone is wrong:
  an older read of the same thread sits in a stale list), up to `TRX_TRIES` times `TRX_RETRY` apart,
  else the hole stays unattached and waits `gap_timeout_ms`. Later probes only trim the set (a
  stale list is safe there) before each read, and a hole whose set is empty is passed at once
  (`settled`); a set that never empties ends at `mode.gap_max_wait_ms` (default 300000, `0`
  unbounded, not below `gap_timeout_ms`; `cap`), because the list cannot say which tables a
  transaction touches. Without
  `PROCESS` (one `warn` when it falls back) a hole is passed after `mode.gap_timeout_ms` (default
  10000, `0` off, at most an hour; `timeout`). Both keys are refused on a non-integer cursor. Each
  hole has its own clock on the reader's `Instant` and its own transaction set, in memory: a restart
  starts them again, and the stored offset never passes a hole.
  `saci_mariadb_source_sequence_gaps_total{outcome}` counts passed holes and
  `_sequence_held_rows` gauges the rows held. A `where_clause` is read around: `read_filtered`
  reads the unfiltered cursor window first (`ids_sql`, `batch_rows * 4`, at least 256; `>=` the
  offset when a tiebreak is set, so the rest of a tie run is still read with no higher number),
  judges holes on it, bounds the filtered `SELECT` by the last number before the first open hole, and
  moves the offset to the bound when the filter drained it. `delete_acked` is a `COUNT(*)` then
  `DELETE ... ORDER BY ... LIMIT <count>`, never a bare range: a range delete locks the record past
  its end, which can be an open writer's uncommitted insert. A writer still open below the offset
  (a hole passed at a limit) holds a record inside the range: the session runs with
  `innodb_lock_wait_timeout = 2`, and a prune that loses the wait (1205, 1213) is left pending and
  retried 5 seconds later (`prune_after`), not failed.
  `MariadbSource::request_batch_rows` resizes the cursor `LIMIT` or the binlog chunk. A cycle of
  `cdc_binlog` never ends inside a transaction (`max_batches_per_cycle` finishes the open one),
  MariaDB's `log_bin_compress` is refused (preflight, and an error on a compressed row event of the
  table, never a skip), and a `next_batch` the host drops mid-flight makes the reader replace the
  connections it used, because a connection left mid-statement answers the next statement with the
  previous reply. `cdc_binlog` decodes a row with the table definition in force when it was written:
  `connector/mariadb/source/history.rs` records each `Definition` (the `information_schema` columns and primary key,
  as JSON) in `<offset_table>_schema`, keyed by source `name` and table and tagged with the position it
  holds from (a file by log number and offset, a GTID set by containment). `binlog.rs` resolves one
  `Plan` per definition and every queued `Change` keeps its own, so a batch ends where the plan
  changes. A stream starts on the definition in force at its start position and switches at each
  recorded tag it reaches (`Timeline`); while one is ahead the catalog is never read, because it may
  be newer than the replayed DDL. Past the last one a DDL marks the definition stale and the catalog
  is read at the next row event of the table or at the end of the stream: a definition that differs
  must fit that row event's table map, is recorded at the last DDL's position and put in use. A
  position with no entry (`schema_history #false`, rows deleted, or two ALTERs made while the source
  was stopped) falls back to the table map check, which refuses with `changed shape` or `changed
  under the binlog`. A declared column a definition lacks reads NULL when nullable (`Slot::Absent`)
  and is refused otherwise; only a start with nothing recorded checks strictly. A start with no stored
  position always records the catalog as it is. Entries before the one in force at the stored position
  are pruned (`DELETE` privilege; a failed delete is counted as `kind="schema"`, not raised), and the
  history table's own writes are skipped like the offset table's. `mode.schema_history` (default
  `#true`) and `mode.schema_history_table` configure it. `connector/mariadb/types.rs`
  holds the sorted `TYPES` table keyed by `DATA_TYPE`; `field`'s `native_type` asserts the
  server column's type. Tests: `tests/common/mariadb.rs` is a two-flavour harness, `try_start(Flavor)`
  with images from `SACI_MARIADB_TEST_MARIADB_IMAGE` (default `mariadb:11.8`) and
  `SACI_MARIADB_TEST_MYSQL_IMAGE` (default `mysql:8.4`), and `SACI_MARIADB_TEST_ONLY=mariadb|mysql`
  skipping the other flavour (CI's `mariadb_servers` job sweeps older and newer servers). Each shared
  case is an `async fn case(server: &Server)` listed once in the file's `on_every_server!`, so it runs
  as `mariadb::case` and `mysql::case`. Binaries: `mariadb_sink`, `mariadb_source_polling`,
  `mariadb_source_trigger`, `mariadb_source_binlog`, `mariadb_all_types`, `mariadb_tls`.
- `connector::turso`: `TursoSource`, `TursoSink`, the in-process, SQLite-compatible `turso`
  engine, embedded (`connection.path`) or as a synced replica of Turso Cloud / sqld
  (`connection.remote`, pulled and pushed through `turso::sync`). Source modes `polling` (durable
  cursor), `dump`, and `cdc` (the change table a capture-enabled connection writes); sink write
  modes `append` / `upsert` / `ignore_conflicts` over a `transaction` of `deferred` / `immediate` /
  `concurrent` (MVCC), plus `capture` and page-level `encryption`. Pins `turso = "=0.8.4"` with
  `default-features = false, features = ["sync"]`: the crate's default `mimalloc` feature would
  install a second global allocator.
  A sink flush is one transaction; a failed `write_batch` does not keep its own batch
  (`RetryingSink` re-drives the same one, so keeping it would write it twice), while rows an earlier
  call accepted under `chunk_rows` and a failed `finish` stay buffered. `truncate_before_first_write`
  is the first statement of the first flush's transaction and `first_write_done` is set only by a
  commit, so a failed first flush leaves the old rows. A dropped (cancelled) call leaves `own_rows`
  set and the next call takes that batch back out and rolls back a transaction the flush left open
  on the connection (`recover`, async, found through `is_autocommit`). The embedded engine's futures
  return `Pending` only while it waits on IO, so a local-file test cannot drop one mid-flush: the
  unit tests in `connector/turso/sink.rs` build the open-transaction state by hand, and `tests/turso_sink.rs` makes
  flushes fail by holding the write lock on a second connection.
- `connector::clickhouse`: `ClickhouseSource`, `ClickhouseSink`, ClickHouse HTTP client with
  native `ArrowStream` format. Source modes `polling` (cursor column, optional initial cursor and
  tiebreak column, which resumes inside a repeated cursor value), `dump` (paginated full table
  scan), and `query` (arbitrary SQL statement); sink write mode `append` with optional
  `truncate_before_first_write`, one INSERT per `chunk_rows` rows. No codec needed:
  ClickHouse sends and accepts Arrow IPC streams directly. A date/time cursor goes out as a
  ClickHouse datetime literal, and a `Date` column is widened from the `UInt16` ArrowStream sends
  to the declared `date32`. The client sets `output_format_arrow_compression_method = none`,
  because ClickHouse compresses an `ArrowStream` result with LZ4 by default and `arrow-ipc/lz4` is
  enabled only under the `conformance` feature, so a normal build refuses a compressed batch by
  design.
  A flush is one INSERT per chunk and each commits alone, so it is not atomic. A failed
  `write_batch` does not keep its own batch (`RetryingSink` re-drives the same one, so keeping it
  would write it twice), while rows an earlier call accepted under `flush_rows` and a failed `finish`
  stay buffered; the buffer is cleared only after the last chunk. A retry rebuilds the same chunks:
  `landed` holds the fingerprints of the chunks the server confirmed and the retry skips them, and
  every INSERT carries `insert_deduplication_token` (`saci-<run>-<scope>-<chunk>-<content hash>`,
  server 22.2 or later, set per INSERT so it replaces one in `connection.settings`), which a
  deduplicating table (a replicated `MergeTree`, or one with `non_replicated_deduplication_window`
  above zero) uses to drop a chunk whose outcome was unknown. `scope` advances when a flush
  completes and at each truncate, so two identical flushes are both kept and a retry after a
  truncate never meets the token of a chunk the truncate removed. `TRUNCATE` is not transactional: it
  runs at the start of every attempt of the first flush until one completes (`first_write_done` is set
  only after the last chunk), so a retry clears what a failed first flush left. Every request runs
  in a task the sink owns (`InFlight`), because the `clickhouse` client's `InsertFormatted::end`
  hands the request to its own task and a request already sent commits whether or not its future is
  awaited. A dropped (cancelled) call leaves `own_rows` set and the request in `in_flight`; the next
  call takes the batch back out and waits for that request (`recover`, bounded by
  `query_timeout_ms`), so a landed chunk is recorded and a `TRUNCATE` never runs after the retry's
  rows. Only a request given up on at the bound, or one that failed on the wire, has an unknown
  outcome, which the token covers on a deduplicating table. Tests: the Docker cases at the end of
  `tests/clickhouse_roundtrip.rs` fail an INSERT with a `CHECK` constraint (`DROP CONSTRAINT` lets the retry
  through) and slow one with a `sleepEachRow` column default; the unit tests in `connector/clickhouse/sink.rs` use a
  TCP listener that hangs up or stays silent.
- `connector::redb`: `RedbSource`, `RedbSink`, an embedded redb key/value file as a
  transport, `directory`/`file`/`table` naming it. One entry per non-empty batch, keyed
  `{key_prefix}{seq:020}{key_suffix}` so lexicographic key order is insertion order; the sink
  reads the highest matching key back at open and continues the sequence, and refuses a key that
  already exists. Write-safety knobs default on (`durability "immediate"`, `two_phase_commit`,
  `quick_repair`, `compact` at `finish`); `check_integrity` defaults off. The source is
  read-once and requires `field` lines, which it always hands the format as a projection
  target.
  - Locking: the sink opens `Builder::open` (read-write, exclusive OS lock) from build to
    `finish`; the source opens `Builder::open_read_only` (`ReadOnlyDatabase`, shared lock) on its
    first batch and drops it at EOF. N sources may read one file at once and need no write
    permission; a sink excludes every other handle.
  - `ReadOnlyDatabase::new` never repairs: a file whose last write left no allocator state table
    is refused with a message naming `check_integrity`. Only a sink with both `quick_repair` and
    `two_phase_commit` off, killed before `finish`, reaches that state, because `quick_repair`
    forces `two_phase_commit` on and `Database::drop` writes the table on a clean close.
    `check_integrity #true` (which opens read-write, so it also needs a writable file) or one
    sink run repairs it.
  - `consume #true` (source only) records every key whose entry was handed over whole and deletes
    them in `Source::finish`, in one read-write transaction taken after both handles are
    released, so the file is a queue instead of a table. A key that left the list any other way
    is never recorded, an instance dropped without `finish` deletes nothing, and a failed delete
    keeps the keys so a later `finish` retries. `finish` on a partial drain is legal and leaves
    the entry still being decoded: dropping the receiver ends that thread, and the database
    `Arc` never leaves the `spawn_blocking` that read the entry, so `finish` holds its last
    handle. This is the mode the
    dead letter queue's redb store runs its source half in.
  - `resume_seq` scans `range(prefix..).rev()` and skips a non-matching key rather than stopping:
    every key above the prefix region sorts ahead of the matching ones in reverse, so stopping
    there would reset the sequence and collide on the next write. `collect_keys` scans forward,
    where `break` on the first non-matching key is both correct and the early exit.
- `connector::s3`: `S3Source`, `S3Sink`, multi-cloud `object_store` backends (`connection.provider` =
  `s3` | `gcs` | `azure`, with provider credentials, and `connection { encryption kind=... }` for
  S3 `sse_s3`, `sse_kms` (`kms_key_id`) and `sse_c` (`customer_key_base64` or
  `customer_key_file`); `ConnectionConfig::table_uri(prefix)` is the `s3://`, `gs://` or
  `abfss://`/`az://` URI a table format writes into its metadata, and `Debug` prints secrets as
  `<redacted>`), timestamped or Hive-partitioned (`partition_by`, `include_partition_columns`,
  `hive_partitioning`, `partition_filter`) object keys (a Hive directory is percent-encoded once),
  transparent compression (`compression` = `none` | `auto` | `gzip` |
  `zstd` | `br`; the source's `max_decompressed_bytes`, default 16 GiB), optional Delta Lake /
  Apache Iceberg `table_format`, and the sink's `flush` thresholds (`max_rows` 100000, `max_bytes`
  134217728, `max_age_ms` 60000).
  The sink's open object (`Pending`) keeps its accepted batches and
  treats the encoder as a cache of them: a failed `write_batch` does not keep its own batch
  (`RetryingSink` re-drives the same one), rows an earlier call accepted and a failed `finish` stay
  until a `put` answers `Ok`, and `seq` moves only then. `opened_at` is fixed once a `put` was
  sent (`attempted`), so a retried object computes the same key and overwrites an upload that
  landed but reported failure. A dropped call leaves `own_rows` set and the next call, or the
  `max_age_ms` ticker, takes that batch back out (`take_back`). Tests drive an in-memory store
  with scripted `put` failures (`FlakyStore` in `connector/s3/sink.rs`).
- `connector::tcp`: `TcpSource`, `TcpSink`, live length-prefixed frames, decoded and
  encoded by a codec, with optional `tls` (`ServerTlsConfig` / `ClientTlsConfig`) over `rustls`.
  The source listens (30s TLS handshake timeout), the sink dials (30s handshake timeout too: a
  write fails with `TLS handshake with {peer} timed out after 30 s`), both are the `tcp` connector.
  Framing is transport, decoding is format.
- `connector::udp`: `UdpSource`, `UdpSink`, fire-and-forget datagrams, one message each with
  no length prefix, decoded and encoded by a codec. The source binds, the sink sends, both
  are the `udp` connector.
  - A zero-length datagram is the liveness probe: the source answers one with a zero-length
    datagram to its sender and never decodes it, and the sink never sends an empty payload as
    data. A datagram the format cannot decode, and one that decodes to no rows, is dropped with
    a warning and the decoder is replaced, because there is no connection to close and the
    datagram boundary is the frame for any decoder.
  - The sink's `probe` block (`kind` `echo` or `icmp`, `interval_ms`, `timeout_ms`, `on_failure`
    `refuse` or `warn`) is the only thing that notices a peer. `echo` waits for a datagram back,
    which only another `udp` source sends; `icmp` reads only the OS's relayed unreachable, so
    silence is its one "alive". Under `refuse` a peer that failed its last round is skipped, and
    a batch no peer accepted is a `write_batch` error, which is what `retry`, `heal` and `dlq`
    act on. A batch the format encodes to no messages succeeds whatever the peers are doing. A
    probe needs one answering peer, so it is refused next to `broadcast` or a multicast
    `connect` address.
  - A round drains the socket, then sends, then sends once more if that first send collected an
    unreachable report: each OS holds one report per socket and hands it to the next call, which
    may be a probe rounds after the datagram that earned it. `Peer::send_all` retries a data
    send once for the same reason. Every peer of a round is probed at the same time
    (`futures::future::join_all`, one buffer each), so a round costs one `timeout` however many
    peers there are, and the background loop is a `tokio::time::interval` with
    `MissedTickBehavior::Delay`.
  - `connect` takes one address or a list; every message goes to every peer and the write fails
    only when the batch reached nobody, so a live peer never sees the runner's retry of a batch
    it already took. `max_datagram_bytes` (1 to 65507, the IPv4 payload maximum) is checked
    before the first send, so a batch holding a larger message delivers none of it. The source
    takes `multicast_group`, one group of the `bind` address's family, and one receiver per port
    per host: tokio's socket exposes no address reuse option.
  - Every optional key of both halves is refused when it is present with the wrong type, the way
    `max_datagram_bytes` is: `multicast_group`, `broadcast`, and the probe's `kind`,
    `interval_ms`, `timeout_ms` and `on_failure`. A `0` for `buffer` is refused too, as on `tcp`;
    `buffer` defaults to 64.
  - Reconnecting is the host's `heal` block and nothing else: a rebuilt sink re-resolves every
    `connect` address and opens fresh sockets.
- `connector::peer` (`peer/`): `PeerSource`, `PeerSink`, one standalone service pushing
  `RecordBatch`es to another. Both are the connector `peer` and neither takes a
  `codec` key: Arrow
  IPC is the fixed wire format, so `ConnectorContext::codec` is never called and only
  `identity` is.
  - `wire.rs` is public, because the protocol is: a `u32` big-endian body length, then a kind
    byte. `1` hello (`u8` version, `str` service, `str` workflow, `str` sink, `u32` schema length,
    an Arrow IPC Schema message), `2` accept, `3` reject (`str` reason), `4` data (`str`
    traceparent, length `0` for none, then Arrow IPC stream bytes for one batch). `PROTOCOL_VERSION`
    is 1. `encode_frame`/`decode_frame` do whole frames, `data_header` writes only the prefix so a
    batch's buffers reach the socket unstaged, and `hello_version` peeks the version before the
    rest is decoded.
  - The handshake: the source reads the hello, then refuses an unsupported version, a first frame
    that is not a hello, or a schema whose fields are not its own. Each refusal is a `reject`
    frame the sink turns into a `SaciError::Configuration`, because those are disagreements
    between two config files. A dial that fails, errors, times out past `handshake_timeout_ms`, or
    answers something else is a failed dial instead: the sink tries the next `connect` address,
    and reports `PeerSink: no peer accepted a session:` with every address when none is left.
  - One `StreamEncoder` per session on the sink and one `StreamDecoder` per session on the source,
    so the Arrow IPC schema message is emitted once and the decoder never sees a second one. A
    failed write drops the session rather than keeping it, so the runner's retry redials and
    resends that batch, possibly to the next peer; the peer that saw a partial frame closes that
    session itself. There is no acknowledgement frame, so a batch the socket already accepted is
    not confirmed by the peer and one lost with the session is not resent.
  - Source-side series only, since the host's `saci_sink_*` already cover the sink:
    `saci_peer_source_sessions_total` (`outcome`), `_batches_total`, `_rows_total`, `_bytes_total`
    and `_errors_total` (`kind` = `frame`, `decode`, `schema`), each labelled `workflow` and
    `source` plus `peer_service`/`peer_workflow`/`peer_sink` once a hello parsed.
  - Spans `peer.send` and `peer.receive` carry the same peer fields. Both are `debug_span!`s, the
    level `workflow.batch` opens at, so both also need `observability.log_level="debug"` (or an
    enabling `RUST_LOG`) on their service; the default `log_level="error"` records neither. The
    `trace-context` feature (on under `service`) puts the sender's span
    into the frame as a W3C `traceparent` and adopts it on receipt, which is effective only when
    both services also set `observability.otlp_endpoint`, since that is what installs the
    OpenTelemetry layer.

## Features

`crates/saci/Cargo.toml`:

- `connector-channel`, `connector-clickhouse`, `connector-file`, `connector-http`, `connector-kafka`,
  `connector-mariadb`, `connector-nats`, `connector-otlp`, `connector-peer`, `connector-postgresql`,
  `connector-redb`, `connector-s3`, `connector-tcp`, `connector-turso`, `connector-udp`:
  one per connector module. Each compiles `saci::connector::<name>` with that module's optional
  dependencies and registers its connector in `ServiceBuilder::new()` only when `service` is
  also on. `connector-channel`, `connector-file`, `connector-http`,
  `connector-tcp`, `connector-udp`, `connector-peer` and `connector-redb` are in `connectors` and `server`: an
  in-process channel, local disk, an
  HTTP client and a listening HTTP source, two raw sockets, a peer SACI service, and an embedded
  key/value file on local
  disk. Nothing has to be installed or already running for any of
  them, and none needs an extra build toolchain. HTTP, TCP, UDP and the peer link speak the
  network,
  and they qualify because they are generic primitives tied to no server product. `connector-kafka`,
  `connector-mariadb`, `connector-nats`, `connector-postgresql`, `connector-s3`, `connector-turso`, `connector-clickhouse` and
  `connector-otlp` each need a
  specific broker, database, object store or OTLP endpoint running first, so each is opt-in
  instead. `all` turns
  on every one of the fifteen. `connector-kafka`, `connector-nats` and `connector-udp` imply
  `codec-ndjson` and
  `connector-tcp` implies `codec-arrow-ipc`, so the connector feature alone is runnable. No
  connector resolves a format implicitly: a byte-carrying node names a declared `codec`
  node's id, and that node's own `format` key is what the registry resolves. `connector-file`,
  `connector-http`, `connector-redb` and `connector-s3` imply no codec, so the config picks
  which formats the binary carries. `connector-peer` implies none and resolves none. The metrics,
  spans and W3C trace propagation of `connector-http` and `connector-peer` follow the `metrics`,
  `tracing` and `trace-context` features, which `service` turns on. `connector-http`,
  `connector-peer`, `connector-tcp`, `connector-otlp` and `connector-postgresql` turn on `tls`
  (`saci::tls`), while `connector-mariadb` and `connector-clickhouse` compile rustls themselves.
- `connectors` enables the seven that need nothing installed or already running: `connector-channel`,
  `connector-file`, `connector-redb`, `connector-http`, `connector-tcp`, `connector-udp` and
  `connector-peer`. `server` carries the same seven. Both deliberately exclude `connector-kafka`,
  `connector-mariadb`, `connector-nats`, `connector-postgresql`, `connector-s3`, `connector-turso`,
  `connector-clickhouse` and `connector-otlp`, each of which requires a specific broker,
  database, object store or OTLP endpoint installed and running first.

## Build prerequisites

`connector-kafka` vendors librdkafka through `librdkafka-sys`'s `cmake-build` feature, so
`cmake` and a C toolchain (MSVC Build Tools on Windows) must be on `PATH` before `cargo build`
reaches it. On POSIX targets that build also needs libcurl's development headers
(`libcurl4-openssl-dev` on Debian/Ubuntu, the equivalent elsewhere; CI installs them in the `lint`,
`feature_matrix`, `validate_examples`, `test`, `distributed_chaos`, `mariadb_servers`,
`connector_matrix_build`, `wasm_processor` and `plugins_and_quickstart` jobs, every job that
compiles a `saci` test or example target): the `config.h` cmake generates defines `WITH_OAUTHBEARER_OIDC` as `0`
rather than leaving it undefined, and `rdkafka_conf.c` gates its `#include <curl/curl.h>` on
`#ifdef`, so that header is
compiled even though the build is configured with `-DWITH_CURL=0`. Windows builds escape it
because `WITHOUT_WIN32_CONFIG` leaves the macro undefined. No other repository build step needs
cmake or libcurl's headers.

Every build that links rustls (`tls` and the connectors that imply it, `service`,
`connector-mariadb`, `connector-clickhouse`, `connector-nats`, `connector-s3`, `connector-turso`)
compiles `aws-lc-sys`, the C library under `aws-lc-rs`. It needs a C compiler and nothing else:
cmake, Go and bindgen belong to the FIPS build, which saci does not enable. On Windows x86-64 the
assembly is built with NASM when `nasm` is on `PATH` and from the crate's prebuilt NASM objects
otherwise (rustls's `aws_lc_rs` feature enables `prebuilt-nasm`), so MSVC Build Tools are enough.
On Windows ARM64 (`aarch64-pc-windows-msvc`) the compiler must be `clang-cl`. `ubuntu-latest`
carries gcc, so CI installs nothing for it.

## Examples and configs

- `examples/connectors/`: one-off connector examples, `postgres_roundtrip.rs` and
  `mariadb_roundtrip.rs`. `crates/saci/examples/scheduler_parquet_etl.rs` is the file connector
  example; it needs no external service, so it ships in the published package.
- `examples/configs/`: runnable KDL configs for the `saci-service` binary itself (not
  `[[example]]` targets), one per connector plus standalone and cluster templates. See its own
  `README.md` for the feature-to-config table.

`cargo xtask validate` and `cargo xtask demo` (`xtask/src/examples.rs`) inject a `variables` block
into example configs, so they run with no OS env export. `validate` also parses every
`examples/configs/*.kdl` file through `saci-service validate --connectors-only`, discovered from
the directory rather than a hand-maintained list.

## Tests

Docker-backed tests soft-skip when no daemon is reachable; the `try_start` convention is in
`AGENTS.md`'s Testing section.

The peer link's integration binary is `crates/saci/tests/peer_round_trip.rs`, the OTLP one
`otlp_roundtrip.rs`, and the Iceberg interop one `iceberg_interop.rs` (PyIceberg and DuckDB; it is
excluded from the `default` profile in `.config/nextest.toml` and runs under `ci`).

`crates/saci/tests/connector_matrix.rs` (`cargo xtask matrix`, the `matrix` nextest
profile, `ci.yml`'s `connector_matrix_build` and `connector_matrix` jobs) covers 5508 cases, one
per `{source connector, sink connector, byte format, processor runtime}` tuple over 18 source
connectors (`otlp-metrics`, `otlp-logs`, `otlp-traces` included) and 17 sink connectors (`http-listen`
serves the source role only, so the two dimensions are not one list), 6 formats (the five codecs plus
the absence of one, for the nine connectors that carry `RecordBatch`es natively) and 3 processor runtimes
(native pipeline, WASM component, native plugin), plus one maximal workflow declaring every node
kind at once. One format applies to both the source and the sink of a case; the independent
source-format x sink-format cross product is deliberately not taken, because a mixed pair adds no
connector or codec coverage over the two paired cases that already cover each half.

The cases are split into 324 `#[ignore]`d tests, one per `{source, processor, format}` slice,
named `live::<source>::<processor>::<format>` and each running its source against all 17 sinks,
plus `live::maximal::workflow`. The `live_slices!` macro generates them from three hand-written
lists. nextest runs every test in its own process, so the slices run in parallel and a slice
starts no container: `cargo xtask matrix` (`xtask/src/matrix.rs`) pulls every image the host
lacks, retrying a failed pull up to five times (`IMAGES` lists them; a new service's image goes
there too), generates an ephemeral CA + server + client TLS bundle (via `mariadb:11.8`'s
`openssl`), starts Kafka, NATS (mTLS),
PostgreSQL (mTLS), RustFS, ClickHouse, MariaDB (TLS) and MySQL (TLS), creates the run's S3 bucket,
and runs `cargo nextest run --profile matrix --run-ignored all` with the endpoints in
`SACI_MATRIX_*` variables and the client TLS paths in `SACI_MATRIX_TLS_CA_FILE`,
`SACI_MATRIX_TLS_CLIENT_CERT_FILE`, and `SACI_MATRIX_TLS_CLIENT_KEY_FILE`, passing any further
argument through (`-E 'test(/^live::kafka::/)'` runs one source). Every matrix case runs
encrypted connections wherever supported: mTLS on `http`, `http-listen`, `otlp-metrics`, `tcp`,
`peer`, `postgresql`, and `nats`; TLS (`verify_identity`) on `mariadb`/`mysql`; `aes256gcm`
page encryption on `turso`; and `EncryptedCodec` (AES-256-GCM) on every byte-format codec
(encrypting `file`, `redb`, `http`, `http-listen`, `tcp`, `udp`, `kafka`, `nats`, and `s3`
payloads). The MariaDB source reads from the MariaDB container and the MariaDB sink writes into
the MySQL one, so every MariaDB case crosses both servers.
Without `--archive-file` it builds both processor fixtures first. `Resources::connect` reads the
variables: an unset one skips every case needing that resource, and a set one that does not
answer within 180 s fails the slice. Cases isolate themselves inside the shared containers by a
topic, subject, table, object prefix or file path named from the process start time, the process
id and a counter, and by ports. A socket the harness holds binds port 0. A listening source whose
`bind` the config must name (`tcp`, `peer`, `http-listen`, `udp` and the OTLP receivers) claims its
port with `claim_port` from the blocks of 200 ports its nextest slot owns: one block per round, each
round `PORT_SLOTS` blocks on, so two slots never meet. A block the host refuses moves the slot on to
the next round: Windows excludes ranges of TCP ports for Hyper-V, WinNAT and Docker Desktop
(`netsh int ipv4 show excludedportrange protocol=tcp`), and a host can start its ephemeral range at
1024, so the outgoing connections to the containers take ports in these blocks too. `PortHolds`
keeps each claimed socket bound while the case waits on containers, so no connection takes the port
and no second case claims it, and `release` frees them just before `ServiceBuilder::build`. Each
slice also makes `<temp>/saci-matrix-<pid>` the `tempfile` default (`PrivateTemp`): `tempfile`
seeds its name generator from the clock and the thread id alone, so slices released together draw
the same `.tmpXXXXXX` names, and on Windows the loser of that race gets os error 5, which `tempfile`
does not retry. `Fixtures::resolve` finds both fixtures from the test binary's own target
directory, which is what lets an archived binary find the copies the `matrix` profile's
`archive.include` packed. CI's build job compiles the binary once into a nextest archive and lists
the groups (the second segment of each test name); one `connector_matrix` job per group runs `cargo
xtask matrix --archive-file ... -E 'test(/^live::<group>::/)'`, so a new connector gets a job with
no workflow edit. The `default` and `ci` profiles both exclude `live::`, and `matrix` selects only
it, with `fail-fast = false`, a 10 minute termination and every slice's report printed on a pass as
well.

A rejected case asserts both the refusal and where it lands: `build` (`ServiceConfig::load`, `ServiceConfig::from_kdl` or
`ServiceBuilder::build` returns an error containing a predicted fragment) or `run` (the
service builds but the runner reports a non-fatal error and no row reaches the sink). There is
deliberately no third site for a clean run that delivers nothing: that is what a silent bug looks
like, so such a combination gets fixed rather than recorded. A build refusal touches no live
resource, so that coverage holds with no Docker daemon at all.

The same file holds two Docker-free tests that run under every profile.
`dimensions_cover_the_registry` compares the connector names the real registry lists
(`Registry::names()`, split by each connector's `roles()`) against `CONNECTORS`, and its registered
codec `names` against `FORMATS`, as sorted name sets rather than counts.
`every_slice_has_a_test` compares the `live_slices!` lists against `CONNECTORS`, `PROCESSORS` and
`FORMATS`, so a dimension entry with no slice test fails.

`tests/turso_synced_roundtrip.rs` follows the same shape for a remote endpoint rather than a
container: it soft-skips when `SACI_TURSO_URL` or `SACI_TURSO_TOKEN` is unset, when the probe
fails, or when the endpoint does not answer within its 30 s probe budget, and every step past the
seed panics, since
`turso::sync`'s hyper client sets no timeout of its own and a stall past the reachability gate is a
failure, not an absence.

Every Docker-backed test starts its own fresh container (or, for a Raft chaos test, its own
Toxiproxy container plus an N-node cluster with one proxy per directed edge) with OS-assigned host
ports and nanosecond-unique resource names (topics, subjects, streams). For the connector suites
that per-test isolation is the whole story, and it is what makes running them concurrently safe.
`cargo test`'s default behavior runs one test binary at a time to completion before starting the
next, so the `kafka_roundtrip`, `nats_roundtrip`, `postgresql_*` and `mariadb_*` binaries each get
their own turn; nextest schedules every test from every binary into
one global thread pool (`test-threads`, default `num-cpus`), so Docker-backed tests from different
binaries run alongside each other instead of one binary finishing before the next starts.

## Adding a connector

1. Module `crates/saci/src/connector/<name>.rs`, with sub-files under `connector/<name>/`, declared in
   `crates/saci/src/connector.rs` as `#[cfg(feature = "connector-<name>")] pub mod <name>;`. Write
   no `use` of an extern crate named like a connector module (`http`, `redb`, `turso`,
   `clickhouse`) in `connector.rs` itself: the child module shadows it there.
2. Implement `Connector` from `saci::connector`: `name`, `roles`, `source` and/or `sink`, and
   `rebuild`; read the codec from `ConnectorContext::codec`, never resolve a format.
3. Add a `connector-<name>` feature to the `[features]` table of `crates/saci/Cargo.toml`. It
   starts with `connector-api`, then lists every `dep:` entry and `tokio/...` feature the
   module needs; each such dependency is `optional = true` in `[dependencies]`. Imply the
   codec feature the connector needs to be runnable alone, the way `connector-kafka` implies
   `codec-ndjson`. A feature a module needs from a shared dependency is widened in that
   connector's list, never in the base declaration.
4. Register the connector in `register_builtin_factories`
   (`crates/saci/src/service/factories.rs`) under `#[cfg(feature = "connector-<name>")]` and add its
   name to `BUILTIN_CONNECTOR_FEATURES`;
   `builtin_connector_table_matches_the_registry` fails until both agree.
5. Add the feature to `all` in `crates/saci/Cargo.toml`, and to `connectors` and `server` only
   when nothing has to be installed or already running for the connector to work and it needs no
   extra build toolchain. In `crates/saci/tests/feature_bundles.rs`, `all_bundle_lists_every_feature`
   asserts `all` reaches every feature the crate declares except `default`, `all` and `conformance`,
   following `server`, `connectors` and `codecs` transitively;
   `all_bundle_excludes_the_conformance_switch` fails when `conformance` sits in `all`, and
   `server_bundle_requires_no_installed_service` fails when a connector outside
   `SELF_CONTAINED_CONNECTORS` that needs an installed broker, database or object store sits in
   `server`.
6. Return the connector's safe config keys from `Connector::detail_keys(role)`. A key it does not
   list is dropped from the topology detail, so a credential never reaches the dashboard.
7. Add an entry to `CONNECTORS`, the capability table and the maximal workflow in
   `crates/saci/tests/common/matrix.rs`, and to the `live_slices!` sources list in
   `crates/saci/tests/connector_matrix.rs`; `dimensions_cover_the_registry` and
   `every_slice_has_a_test` fail until this is done. A connector that needs a server adds a
   `Resource`, its `SACI_MATRIX_*` variable and readiness wait in `matrix.rs`, and its
   container to `services()` in `xtask/src/matrix.rs`. A connector or codec not in the
   matrix is not considered wired.
8. Tests live in `crates/saci/tests/<name>_<case>.rs`, each opening with
   `#![cfg(feature = "connector-<name>")]` plus the feature of every codec it names. Docker-backed
   tests share `crates/saci/tests/common/<name>.rs` with `try_start() -> Option<Container>`, included as
   `#[path = "common/<name>.rs"] mod common;`, and each such binary is added to the `default`
   profile exclusion in `.config/nextest.toml` as `binary_id(=saci::<name>_<case>)`. A `#[cfg(test)]`
   item that names another `crate::connector::<n>` or `crate::codec::<f>` module carries that
   module's feature.
9. A runnable config under `examples/configs/` and a page under
   `docs/content/service/connectors/` (skill `saci-docs`).
10. Update this skill: its `## Connectors` bullet, `## Features`, and any new build prerequisite.

## Keep this skill current

Update this file in the same change that: adds or removes a connector module or feature; changes
`Connector`, `ConnectorContext`, `ChannelBridge` or `Connector::rebuild`; adds or
renames a connector config key, read mode or write mode; changes a connector's build prerequisite;
changes the connector matrix's dimensions or rejection sites; changes `Source::request_batch_rows`,
`Source::finish`, `Source::seek`, `Source::position` or `Sink::pending_rows` semantics, or a source's `seek` support; changes a `table_format` contract type
(`DataFileEntry`, `StatValue`, `LoadScope`, `TableCommit`, `FileReadPlan`) or what a table format refuses;
changes `rebuild_blocker`'s `restartable` rule for a
`ChannelSource`/`ChannelSink` pair (also check skill `saci-service`'s Service layer section, the
canonical copy); changes the IO layer contract a connector relies on to reach its codec
(`ConnectorContext::codec`, `ReadInput`), or
the `Registry`'s `register`/`register_codec` surface (also check skill
`saci-codecs`); changes which bundle (`all`, `connectors`, `server`) a connector feature belongs to
(also check skill `saci-service`);
changes which codec feature a connector feature implies (also update skill
`saci-codecs`); changes the `saci::io` surface (`Source`, `Sink`, `read_all`, `write_all`,
`cast_batch`, `RetryingSource`, `RetryingSink`).
