//! Harness for the connector/codec/processor test matrix.
//!
//! One [`Case`] is one `{source connector, sink connector, byte format,
//! processor runtime}` tuple. [`run_case`] turns it into a KDL config, loads it
//! through [`ServiceConfig::load`], assembles it with
//! [`ServiceBuilder::build`], runs it through the real standalone or stream
//! runner, and asserts the exact rows arrive at the sink. [`Report`] collects
//! every case's outcome and renders the matrix.
//!
//! # Dimensions
//!
//! - **Connectors**: `channel`, `file`, `http`, `http-listen`, `tcp`, `udp`,
//!   `peer`, `kafka`, `nats`, `postgresql`, `mariadb`, `clickhouse`, `redb`,
//!   `s3`, `turso`, `otlp-metrics`. All of them drive both ends except `http-listen`,
//!   which registers a source and no sink, so the source dimension is one
//!   longer than the sink dimension.
//! - **Byte formats**: `arrow-ipc`, `avro`, `csv`, `ndjson`, `parquet`, plus
//!   [`Format::None`] for the seven connectors that carry `RecordBatch`es
//!   natively (`channel`, `postgresql`, `mariadb`, `turso`, `peer`,
//!   `clickhouse`, `otlp-metrics`).
//! - **Processor runtimes**: a native [`Pipeline`] registered through
//!   [`ServiceBuilder::runtime`], the `saci-processor-smoketest`
//!   WebAssembly component and the `saci-plugin-smoketest` cdylib, each
//!   loaded from its node's `path`.
//!
//! One format per case, applied to every byte-carrying end. The independent
//! source-format x sink-format cross product is not taken: it is 25920 cases
//! against 4320, and a mixed pair adds no connector or codec coverage
//! over the two paired cases that already cover both halves.
//!
//! The codec dimension is not reduced either: every one of the 4320
//! cases runs, so nothing is traded away to fit a time budget.
//!
//! # Row schema per processor
//!
//! [`validate_workflow_graph`] compares `fields()` field for field at both ends
//! of every link, so the row type is a function of the processor:
//!
//! | Processor | Component | Fields | Transform asserted |
//! |---|---|---|---|
//! | native `Pipeline` | `Order` | `id: Int64`, `label: Utf8`, `total: Float64` | `double_total` doubles `total` |
//! | WASM smoketest | `Ping` | `seq: UInt64` | identity |
//! | native plugin | `Counter` | `id: Int64`, `seen: Int64` | `seen = (total + row + 1) * 1` |
//!
//! `Ping`/`Counter` mirror what `crates/saci-processor-smoketest/src/lib.rs` and
//! `crates/saci-plugin-smoketest/src/lib.rs` declare.
//!
//! The plugin's own state accumulates across batches, and the expected
//! `1, 2, 3` holds under both batch shapes a case can produce. A `run "once"`
//! case delivers one batch of three rows, so `seen = (total + row + 1)` is
//! `1, 2, 3` off `total = 0`. A `tcp`- or `udp`-sourced case with a `PerRow`
//! format delivers three single-row batches instead, because both sources
//! flush their decoder once per item (`crates/saci/src/connector/tcp/source.rs` and
//! `crates/saci/src/connector/udp/source.rs`, `push` then `flush`), and `total`
//! advancing `0, 1, 2` across them yields the same `1, 2, 3`. Changing the
//! seeded row count or the item count breaks that coincidence, and so does
//! giving one plugin node a second source: [`run_maximal`] keeps the plugin
//! at one source for exactly that reason.
//!
//! # Capability table
//!
//! Which surface a connector drives, read off its own call sites:
//!
//! | Connector | Surface | Evidence |
//! |---|---|---|
//! | `channel`, `postgresql`, `mariadb`, `turso`, `peer`, `clickhouse`, `otlp-metrics` | rows | none of them resolves a codec |
//! | `file` | stream | `connector/file/{source,sink}.rs` call `open_reader`/`open_writer` |
//! | `redb` | stream | `connector/redb/{source,sink}.rs` spool one entry |
//! | `http` | stream | `connector/http/{source,sink}.rs` spool a whole document |
//! | `http-listen` | stream | `connector/http/listen.rs` decodes one request body as one document |
//! | `s3` | stream | `connector/s3/{source,sink}.rs` spool one object |
//! | `tcp` | message | `connector/tcp/{source,sink}.rs` call `open_message_decoder`/`encode_messages`, the sink behind a `message_shape` gate |
//! | `udp` | message | `connector/udp/{source,sink}.rs` call `open_message_decoder`/`encode_messages`, the sink behind a `message_shape` gate |
//! | `kafka` | message | `connector/kafka/{source,sink}.rs`, plus a `message_shape` gate |
//! | `nats` | message | `connector/nats/{source,sink}.rs`, plus a `message_shape` gate |
//!
//! Which surface a format offers, taken from the methods each codec
//! actually overrides (the [`Codec`] contract defaults every unsupported
//! method to `saci::codec::unsupported`):
//!
//! | Format | Stream | Message | `message_shape` |
//! |---|---|---|---|
//! | `arrow-ipc` | yes | yes | `PerBatch` |
//! | `avro` | yes | yes | `PerRow` |
//! | `csv` | yes | yes | `PerRow` |
//! | `ndjson` | yes | yes | `PerRow` |
//! | `parquet` | yes | yes | `PerBatch` |
//!
//! Every format offers both surfaces, so no case in this matrix is refused for
//! wanting a surface its format lacks. What remains is the type systems: the
//! text and container formats do not all carry every Arrow type the three row
//! schemas declare.
//!
//! Four further rules are properties of a *source* or of a format's own type
//! system rather than of the surfaces above, and each one was read out of the
//! code it constrains:
//!
//! - A stream source of a self-describing format lets the stream carry the
//!   schema, so most of those cases declare none: `arrow-ipc`, `avro` and
//!   `parquet` project onto a declared schema in `open_reader`, but a
//!   document's own schema is what these cases are here to exercise.
//!   `FileSource` passes its `field` entries straight through, so it simply
//!   declares none. `S3Source`, `HttpSource` and `HttpListenSource` have
//!   `schema_from "payload"`: all three keep the
//!   declared schema for the link check, hand the format nothing, and compare
//!   the schema the document turned out to carry against the declared one
//!   field for field. `RedbSource` is
//!   the exception: it requires `field` entries and always hands them to the
//!   format as a projection target, so every `redb` case declares one and
//!   every self-describing format is cast back to it.
//! - The Avro object container file has no unsigned integer type:
//!   `arrow-avro` writes `UInt64` as `long` and reads it back as `Int64`. So
//!   the WASM processor's `Ping.seq: UInt64` cannot survive an `avro` *stream*
//!   source that declares no schema, while its `avro` message cases
//!   round-trip unchanged, because the message decoder casts back to the
//!   declared schema. A schemaless stream read has no declaration to cast
//!   back to, so the file's own `Int64` is what travels: `FileSource`
//!   surfaces it as a build-time link mismatch, and the `http`, `http-listen`
//!   and `s3` sources' `schema_from` cross-check surfaces it at drain time. A `redb`
//!   source declares one, so its own `avro` reads cast back and pass.
//! - The PostgreSQL connector (`connector/postgresql/config.rs`) maps no
//!   unsigned type at all, so a `uint64` `field` entry is not a
//!   PostgreSQL config. Every `postgresql` x WASM case is rejected while
//!   parsing that node's `config`.
//! - CSV is text and carries no types, so the declared schema governs both
//!   ends and every column of all three row schemas round-trips exactly,
//!   `Ping.seq: UInt64` included. The one value it cannot carry is an empty
//!   string, which it writes as nothing and reads back as a null. No row
//!   fixture here holds one, so no `csv` case is refused for a type reason.
//!
//! # Where a refusal lands
//!
//! [`Expect::Rejected`] carries the site, because the three transports do not
//! agree on when they check:
//!
//! | Refusal | Site | Evidence |
//! |---|---|---|
//! | byte connector with no `codec` key | build | `ConnectorContext::codec` |
//! | `avro` + WASM on a `file` source | build | the container file's `Int64` disagrees with `Ping.seq` |
//! | `avro` + WASM on an `http`/`http-listen`/`s3` source | run | the `schema_from` cross-check compares the document's `Int64` against `Ping.seq` at drain time |
//! | `uint64` on a `postgresql` or `turso` node | build | the connector's `supported` type list has no `uint64` |
//!
//! Every codec implements all four codec methods, so every byte
//! connector, on either end, has exactly one format it refuses,
//! [`Format::None`], and it refuses it while building. The `message_shape`
//! gates in `KafkaSink`, `NatsSink`, `TcpSink::new` and
//! `UdpSink::new`, and the decoders `TcpSource::new` and
//! `UdpSource::new` open, are all still live; no registered format trips
//! them.
//!
//! The order is the order the service checks in, and it decides which refusal
//! a case observes: every node is built in topological order (source before
//! sink), then `validate_workflow_graph` runs over the finished nodes, and only
//! then does the runner drain and write. So `file -> postgresql` with a WASM
//! processor reports the source's missing codec, not the PostgreSQL
//! node's unsigned column.
//!
//! An `s3` source keeps its refusal under the default four attempts:
//! `S3Source::next_batch` peeks the front of its listing and pops a location
//! only once that object has been fully and successfully drained, so a retry
//! re-attempts the same object and raises the same error rather than finding
//! an empty listing and reporting EOF.
//!
//! [`WorkflowStats`] counts non-fatal errors without keeping their text, so
//! a [`Site::Run`] refusal that names a message fragment is asserted against a
//! second, direct build of the same source. See [`SourceProbe`].
//!
//! # Run modes
//!
//! [`Connector::live`](saci::connector::Connector::live) is what decides.
//! `tcp`, `udp`, `peer` and `http-listen` are EOF-free whatever their
//! config says; `http` is EOF-free only under `mode kind="lines"` or
//! `kind="events"`; `kafka` is without `stop_at_end`/`compacted`, and
//! `nats` without `stop_at_end`. Every case here sets
//! `stop_at_end #true` and leaves every `http` source on the default
//! `mode kind="document"`, so `tcp`, `udp`, `peer` and `http-listen` are the
//! only sources that force `run "stream"`; everything else runs
//! `run "once"`. An `http` source reaches EOF after its single GET.
//!
//! A stream-mode case ends by cancellation, because a `tcp` source has no EOF
//! at all: its `rx` is closed only by dropping the source. The runner publishes
//! its live stats as part of an iteration rather than after it, so the last
//! item's sink write is never visible through them: the counters stop one item
//! short whatever the wait. The driver therefore waits for one item less than
//! the frame, datagram or document count and gives the last item a settle
//! window. That window is wall clock, and every case future of a slice is
//! polled by one task (`PipelineRuntime` is `?Send`, so no case can be
//! spawned). A slice has one source, so the at most 15 cases sharing that task
//! all run in the same mode, and a stream-mode case never waits on a poll loop
//! busy with one-shot cases. See [`Case::slice`].
//!
//! # Isolation
//!
//! Each slice runs in its own nextest process against one shared container
//! per external resource, which `cargo xtask matrix` starts for the whole run
//! and names through `SACI_MATRIX_*` variables (see [`Resources`]). Cases run
//! concurrently and isolate themselves inside the shared resource: a
//! nanosecond timestamp, the process id and an atomic counter name a unique
//! Kafka topic, NATS stream and subject, PostgreSQL, MariaDB, MySQL and ClickHouse table, S3
//! object prefix (one bucket for the run), channel name and temp directory.
//! A socket the harness holds binds `127.0.0.1:0`; a source the config names
//! a port for claims one from its slot's blocks with [`claim_port`] and holds
//! it until the service is built.
//!
//! A resource is gated per case, never globally: a case is [`Outcome::Skipped`]
//! only when it needs a live resource whose variable is unset. A build-time
//! refusal needs no resource at all, because nothing in this workspace
//! connects while a factory builds, so those cases run against a placeholder
//! endpoint and keep their coverage on a machine with no Docker daemon.
//!
//! # Two places the assertion is deliberately loose
//!
//! - **`Ping.seq` through an Avro stream sink.** The Avro object container file
//!   has no unsigned integer type, so the column comes back `Int64`. The values
//!   are still asserted; only that one type mapping, forced by the format, is
//!   allowed. Every other format returns `UInt64` and a widened column is a
//!   failure. See [`RowKind::render`].
//! - **A repeated HTTP document.** The engine's delivery contract is
//!   at-least-once and the HTTP client resends a request whose connection went
//!   away underneath it, so a document identical to the one before it counts
//!   once. The comparison is on decoded rows, not bytes, because an Avro
//!   container file carries a random sync marker.
//!
//! # What a green matrix does not claim
//!
//! Two properties are outside what any case here can observe, so a pass is
//! silent about both.
//!
//! - **The bytes a format writes.** [`read_back`] decodes a `file`, `http`,
//!   `tcp` or `udp` sink through the same [`Codec`] the sink wrote with,
//!   and reads a `kafka`, `nats` or `s3` sink back through the sibling source
//!   connector. Only the `postgresql` and `mariadb` readbacks go around the connector, in
//!   SQL. A change that corrupts a format symmetrically therefore cancels out:
//!   every case round-trips its rows while the file on disk, the object, the
//!   message and the frame are all in the wrong format. What a codec
//!   emits is pinned by that codec's own unit tests. This matrix pins
//!   that a connector pair can carry rows through it.
//! - **Where a build refusal went.** [`execute`] derives `build_only` from
//!   [`Case::expect`], so a [`Site::Build`] case resolves placeholder
//!   endpoints, seeds nothing and returns as soon as `build` succeeds. It
//!   reports that the refusal is gone and cannot distinguish a combination
//!   that is now supported from one that is now refused at run. The other
//!   direction is exact: a [`Site::Run`] case whose build fails reports the
//!   build message it did not expect.
//!
//! # What the config has to carry for a `channel` end
//!
//! `ServiceConfig::validate` pairs every channel name's `ChannelSink` with its
//! `ChannelSource` across the whole config, so a half held by the harness is
//! rejected outright. A `channel` source therefore comes with a second
//! workflow that feeds it from an ndjson file, and a `channel` sink with a
//! second workflow that drains it into one; those are the bytes the case is
//! seeded from and read back through. Both are declared in the same config and
//! run as their own `BuiltWorkflow` alongside the case's, exactly as
//! `channel_bridge.rs` does.
//!
//! # What the maximal workflow cannot do
//!
//! [`run_maximal`] declares every available source, every processor runtime
//! and every available sink in **one** stream-mode `WorkflowSpec`. It cannot
//! fan one source into all three runtimes: they declare three different
//! components with three different schemas, and `validate_workflow_graph`
//! compares `fields()` on every link, so a source carrying `Order` cannot
//! feed the processor that declares `Ping`. Each processor node therefore
//! owns its own sources and its own sinks inside the one workflow. Four
//! nodes carry the three runtimes: the native pipeline appears twice, once
//! over `ndjson` for the sources that hand over a whole batch per poll and
//! once over `arrow-ipc` for `udp` and `http-push`, whose one datagram or one
//! document per batch is what the serial rotation needs. The plugin owns
//! exactly one source, since its
//! state counts across every batch the node is handed and a second source
//! would continue that count rather than restart it. Every node is linked;
//! nothing is declared for show.
//!
//! What it asserts: every source's rows were ingested
//! (`rows_processed == 3 x sources`), every sink holds exactly the rows of
//! every source feeding its processor and no others, and the run reports no
//! error. Each source's ids are offset by [`SOURCE_ID_STRIDE`], so a source
//! that silently delivered nothing fails the sink comparison even when every
//! other source's rows are present. The per-sink counts are printed.
//!
//! Every available connector is a source here, and a sink too unless it
//! registers none, and the two
//! sources whose first poll the prime can cancel tolerate that. `KafkaSource`
//! holds the messages it has taken from the broker on the source itself, so
//! the dropped prime future hands them to the rotation; with `stop_at_end
//! #true` it returns them as soon as every partition reports EOF instead of
//! waiting out `poll_timeout_ms`. `NatsSource` with `stop_at_end #true` uses
//! `fetch`, which sets `no_wait` and returns what is already on the stream.
//!
//! The rotation itself is serial: after the prime, `run_stream` awaits one
//! source's `next_batch` to completion with only cancellation racing it, so a
//! source that idles out its poll window holds up every source behind it. For a
//! cancel-safe source that costs wall clock and nothing else, because a source
//! polled during the prime hands its prefetched batch to the rotation. A
//! source mid-way through a batch is never held up either: a carry-over chunk
//! is served ahead of any poll, so no source is polled while a tail is
//! outstanding.

use std::collections::BTreeMap;
use std::io::{Read as _, Seek as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use redb::{ReadableDatabase as _, ReadableTable as _};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

use saci::codec::Codec;
use saci::dataset::Dataset;
use saci::io::Sink;
use saci::io::Source;
use saci::pipeline::Pipeline;
use saci::service::RunOptions;
use saci::service::ServiceBuilder;
use saci::service::ServiceConfig;
use saci::service::WorkflowStats;
use saci::system::{SystemMeta, WriteSet, system_fn};
use saci::wasm_host::{WasmEngine, WasmPipelineRuntime};

// ── Dimensions ───────────────────────────────────────────────────────────────

/// One connector. Every one drives both ends but [`Connector::HttpPush`],
/// which registers a source alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Connector {
    Channel,
    File,
    Http,
    HttpPush,
    Tcp,
    Udp,
    Saci,
    Kafka,
    Nats,
    Postgresql,
    Mariadb,
    Clickhouse,
    S3,
    Turso,
    Redb,
    OpenTelemetry,
    OtlpLogs,
    OtlpTraces,
}

/// Every connector this matrix covers, in report order.
pub const CONNECTORS: [Connector; 18] = [
    Connector::Channel,
    Connector::File,
    Connector::Http,
    Connector::HttpPush,
    Connector::Tcp,
    Connector::Udp,
    Connector::Saci,
    Connector::Kafka,
    Connector::Nats,
    Connector::Postgresql,
    Connector::Mariadb,
    Connector::Clickhouse,
    Connector::S3,
    Connector::Turso,
    Connector::Redb,
    Connector::OpenTelemetry,
    Connector::OtlpLogs,
    Connector::OtlpTraces,
];
/// Which codec surface a connector drives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Surface {
    /// Carries `RecordBatch`es; no codec is resolved at all.
    Rows,
    /// One seekable document per drain or write.
    Stream,
    /// Discrete payloads.
    Message,
}

impl Connector {
    /// The name used in the report and in the ids of the nodes a workflow
    /// declares: the name the registry knows the connector by.
    pub fn label(self) -> &'static str {
        self.name()
    }

    fn surface(self) -> Surface {
        match self {
            Self::Channel
            | Self::Postgresql
            | Self::Mariadb
            | Self::Turso
            | Self::Saci
            | Self::Clickhouse
            | Self::OpenTelemetry
            | Self::OtlpLogs
            | Self::OtlpTraces => Surface::Rows,
            Self::File | Self::Http | Self::HttpPush | Self::S3 | Self::Redb => Surface::Stream,
            Self::Tcp | Self::Udp | Self::Kafka | Self::Nats => Surface::Message,
        }
    }

    /// The external resource this connector needs to move a row, if any.
    fn resource(self) -> Option<Resource> {
        match self {
            Self::Channel
            | Self::File
            | Self::Http
            | Self::HttpPush
            | Self::Tcp
            | Self::Udp
            | Self::Saci
            | Self::Turso
            | Self::Redb
            | Self::OpenTelemetry
            | Self::OtlpLogs
            | Self::OtlpTraces => None,
            Self::Kafka => Some(Resource::Kafka),
            Self::Nats => Some(Resource::Nats),
            Self::Postgresql => Some(Resource::Postgres),
            Self::Mariadb => Some(Resource::Mariadb),
            Self::S3 => Some(Resource::S3),
            Self::Clickhouse => Some(Resource::Clickhouse),
        }
    }

    /// The name the registry registers this connector under, which is what
    /// every `source` and `sink` node this file writes declares as its
    /// `connector` and what `dimensions_cover_the_registry` compares
    /// `Registry::names()` against.
    ///
    /// One name covers both halves of a connector; `http-listen` is the
    /// source-only entry, which [`Connector::has_sink`] answers from.
    pub fn name(self) -> &'static str {
        match self {
            Self::Channel => "channel",
            Self::File => "file",
            Self::Http => "http",
            Self::HttpPush => "http-listen",
            Self::Tcp => "tcp",
            Self::Udp => "udp",
            Self::Saci => "peer",
            Self::Kafka => "kafka",
            Self::Nats => "nats",
            Self::Postgresql => "postgresql",
            Self::Mariadb => "mariadb",
            Self::Clickhouse => "clickhouse",
            Self::S3 => "s3",
            Self::Turso => "turso",
            Self::Redb => "redb",
            Self::OpenTelemetry => "otlp-metrics",
            Self::OtlpLogs => "otlp-logs",
            Self::OtlpTraces => "otlp-traces",
        }
    }

    /// Does this connector serve a sink at all?
    ///
    /// `http-listen` listens for documents and has no writing half, so the
    /// sink dimension is [`CONNECTORS`] minus that one entry. Every list that
    /// enumerates sinks filters on this.
    pub fn has_sink(self) -> bool {
        !matches!(self, Self::HttpPush)
    }
}

/// One byte format, or the absence of one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    None,
    ArrowIpc,
    Avro,
    Csv,
    Ndjson,
    Parquet,
}

/// Every format this matrix covers, in report order.
pub const FORMATS: [Format; 6] = [
    Format::None,
    Format::ArrowIpc,
    Format::Avro,
    Format::Csv,
    Format::Ndjson,
    Format::Parquet,
];

/// Shared 256-bit AES-GCM key for all encrypted byte codecs in the matrix.
const MATRIX_KEY_HEX: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

/// Shared 256-bit key for Turso encrypted local databases in the matrix.
const TURSO_HEXKEY: &str = "1f1e1d1c1b1a191817161514131211100f0e0d0c0b0a09080706050403020100";

fn matrix_cipher() -> Arc<saci::crypto::Cipher> {
    let material =
        saci::crypto::KeyMaterial::from_hex(MATRIX_KEY_HEX).expect("matrix hex key is valid");
    let provider = Arc::new(
        saci::crypto::StaticKeyProvider::single("matrix", material).expect("matrix key provider"),
    );
    Arc::new(saci::crypto::Cipher::aes_256_gcm(provider))
}

impl Format {
    /// The `format` key, `None` for [`Format::None`].
    fn key(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::ArrowIpc => Some("arrow-ipc"),
            Self::Avro => Some("avro"),
            Self::Csv => Some("csv"),
            Self::Ndjson => Some("ndjson"),
            Self::Parquet => Some("parquet"),
        }
    }

    /// The name used in the report.
    pub fn label(self) -> &'static str {
        self.key().unwrap_or("none")
    }

    /// An AEAD-encrypted codec wrapping what the registry builds for this
    /// format, for seeding and reading back outside the service.
    fn codec(self) -> Option<Arc<dyn Codec>> {
        let inner: Arc<dyn Codec> = match self {
            Self::None => return None,
            Self::ArrowIpc => Arc::new(saci::codec::arrow_ipc::ArrowIpcCodec::new()),
            Self::Avro => Arc::new(saci::codec::avro::AvroCodec::new()),
            Self::Csv => Arc::new(saci::codec::csv::CsvCodec::new()),
            Self::Ndjson => Arc::new(saci::codec::ndjson::NdjsonCodec::default()),
            Self::Parquet => Arc::new(saci::codec::parquet::ParquetCodec::new()),
        };
        Some(Arc::new(saci::crypto::EncryptedCodec::new(
            inner,
            matrix_cipher(),
        )))
    }

    /// A self-describing format reads the schema the document carries. Every
    /// case here declares none for one of these, so a document's own schema is
    /// both what the link check sees and what a decoded document is compared
    /// against.
    fn carries_its_own_schema(self) -> bool {
        matches!(self, Self::Avro | Self::Parquet | Self::ArrowIpc)
    }

    /// Does this format offer the surface `connector` drives?
    fn fits(self, connector: Connector) -> bool {
        match connector.surface() {
            // A rows connector resolves no codec, so any declaration is
            // simply unreferenced.
            Surface::Rows => true,
            // Every codec implements both byte surfaces, so the only
            // thing a byte connector cannot carry is the absence of a format.
            Surface::Stream | Surface::Message => self != Self::None,
        }
    }
}

/// One processor runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessorKind {
    /// A native [`Pipeline`] injected with [`ServiceBuilder::runtime`].
    Native,
    /// The `saci-processor-smoketest` component, loaded from `path`.
    Wasm,
    /// The `saci-plugin-smoketest` cdylib, loaded from `path`.
    Plugin,
}

/// Every processor runtime this matrix covers, in report order.
pub const PROCESSORS: [ProcessorKind; 3] = [
    ProcessorKind::Native,
    ProcessorKind::Wasm,
    ProcessorKind::Plugin,
];

impl ProcessorKind {
    pub fn label(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Wasm => "wasm",
            Self::Plugin => "plugin",
        }
    }

    /// The row type this runtime's schema forces on both ends.
    fn row(self) -> RowKind {
        match self {
            Self::Native => RowKind::Order,
            Self::Wasm => RowKind::Ping,
            Self::Plugin => RowKind::Counter,
        }
    }
}

// ── Row types ────────────────────────────────────────────────────────────────

/// The component a case carries, fixed by its processor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowKind {
    /// `Order { id: Int64, label: Utf8, total: Float64 }`, the native
    /// pipeline's own.
    Order,
    /// `Ping { seq: UInt64 }`, mirroring `saci-processor-smoketest`.
    Ping,
    /// `Counter { id: Int64, seen: Int64 }`, mirroring `saci-plugin-smoketest`.
    Counter,
}

/// How far apart two sources' ids sit.
///
/// A workflow declaring several sources seeds each one from the same three
/// rows offset by this stride, so every delivered row names the source it came
/// from: an upserting PostgreSQL sink cannot collapse two sources onto one
/// primary key, and the HTTP readback's repeated-document rule cannot collapse
/// two sources' documents into one.
const SOURCE_ID_STRIDE: usize = 100;

impl RowKind {
    fn component(self) -> &'static str {
        match self {
            Self::Order => "Order",
            Self::Ping => "Ping",
            Self::Counter => "Counter",
        }
    }

    fn schema(self) -> Arc<Schema> {
        match self {
            Self::Order => Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("label", DataType::Utf8, false),
                Field::new("total", DataType::Float64, false),
            ])),
            Self::Ping => Arc::new(Schema::new(vec![Field::new(
                "seq",
                DataType::UInt64,
                false,
            )])),
            Self::Counter => Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("seen", DataType::Int64, false),
            ])),
        }
    }

    /// The schema a readback declares.
    ///
    /// `widened` is the Avro object container file's doing: it has no unsigned
    /// integer type, so an object written from `Ping` comes back carrying
    /// `Int64` and a reader declaring `UInt64` refuses it.
    fn readback_schema(self, widened: bool) -> Arc<Schema> {
        if self == Self::Ping && widened {
            return Arc::new(Schema::new(vec![Field::new("seq", DataType::Int64, false)]));
        }
        self.schema()
    }

    /// The batch source `index` feeds in: the same three rows every source
    /// carries, with their ids offset by [`SOURCE_ID_STRIDE`].
    fn input(self, index: usize) -> RecordBatch {
        let base = (index * SOURCE_ID_STRIDE) as i64;
        let seq = (index * SOURCE_ID_STRIDE) as u64;
        let schema = self.schema();
        let columns: Vec<arrow_array::ArrayRef> = match self {
            Self::Order => vec![
                Arc::new(Int64Array::from(vec![base + 1, base + 2, base + 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(Float64Array::from(vec![1.5_f64, 2.5, 3.5])),
            ],
            Self::Ping => vec![Arc::new(UInt64Array::from(vec![seq + 1, seq + 2, seq + 3]))],
            Self::Counter => vec![
                Arc::new(Int64Array::from(vec![base + 10, base + 20, base + 30])),
                Arc::new(Int64Array::from(vec![0_i64, 0, 0])),
            ],
        };
        RecordBatch::try_new(schema, columns).expect("row fixture matches its own schema")
    }

    /// What a sink must hold for the rows source `index` fed in, once the
    /// processor has run.
    fn expected(self, index: usize) -> Vec<String> {
        let base = (index * SOURCE_ID_STRIDE) as i64;
        match self {
            // `double_total` doubles every total.
            Self::Order => vec![
                format!("{}|a|3.0000", base + 1),
                format!("{}|b|5.0000", base + 2),
                format!("{}|c|7.0000", base + 3),
            ],
            // The WASM smoketest touches no data column.
            Self::Ping => vec![
                (base + 1).to_string(),
                (base + 2).to_string(),
                (base + 3).to_string(),
            ],
            // `AdvanceSystem` numbers a cold-start batch from one, whichever
            // ids the rows carry.
            Self::Counter => vec![
                format!("{}|1", base + 10),
                format!("{}|2", base + 20),
                format!("{}|3", base + 30),
            ],
        }
    }

    /// The rows of `batch`, rendered so a comparison reads in a failure
    /// message.
    ///
    /// Column types are the case's own, so a format that silently widened one
    /// is a mismatch rather than a panic. `widened_unsigned` is the one
    /// exception: an Avro object container file has no unsigned integer type,
    /// so a stream Avro sink writes `Ping.seq` as `long` and it reads back
    /// `Int64`. The values are still asserted; only the type is allowed to
    /// differ, and only where Avro's own type system forces it.
    fn render(self, batch: &RecordBatch, widened_unsigned: bool) -> Result<Vec<String>, String> {
        let ints = |name: &str| -> Result<Vec<i64>, String> {
            let column = batch
                .column_by_name(name)
                .ok_or_else(|| format!("column '{name}' missing from the sink's rows"))?;
            let values = column
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| format!("column '{name}' came back as {:?}", column.data_type()))?;
            Ok(values.iter().map(Option::unwrap_or_default).collect())
        };
        match self {
            Self::Order => {
                let id = ints("id")?;
                let label = batch
                    .column_by_name("label")
                    .ok_or("column 'label' missing from the sink's rows")?
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("column 'label' did not come back as Utf8")?
                    .iter()
                    .map(|v| v.unwrap_or_default().to_string())
                    .collect::<Vec<_>>();
                let total = batch
                    .column_by_name("total")
                    .ok_or("column 'total' missing from the sink's rows")?
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or("column 'total' did not come back as Float64")?
                    .iter()
                    .map(Option::unwrap_or_default)
                    .collect::<Vec<_>>();
                Ok((0..batch.num_rows())
                    .map(|r| format!("{}|{}|{:.4}", id[r], label[r], total[r]))
                    .collect())
            }
            Self::Ping => {
                let column = batch
                    .column_by_name("seq")
                    .ok_or("column 'seq' missing from the sink's rows")?;
                if let Some(seq) = column.as_any().downcast_ref::<UInt64Array>() {
                    return Ok(seq
                        .iter()
                        .map(|v| v.unwrap_or_default().to_string())
                        .collect());
                }
                match column.as_any().downcast_ref::<Int64Array>() {
                    Some(seq) if widened_unsigned => Ok(seq
                        .iter()
                        .map(|v| v.unwrap_or_default().to_string())
                        .collect()),
                    _ => Err(format!(
                        "column 'seq' came back as {:?}",
                        column.data_type()
                    )),
                }
            }
            Self::Counter => {
                let id = ints("id")?;
                let seen = ints("seen")?;
                Ok((0..batch.num_rows())
                    .map(|r| format!("{}|{}", id[r], seen[r]))
                    .collect())
            }
        }
    }

    /// `field` entries, one per line, at `indent`.
    fn fields_kdl(self, indent: &str) -> String {
        self.schema()
            .fields()
            .iter()
            .map(|field| {
                let ty = match field.data_type() {
                    DataType::Int64 => "int64",
                    DataType::UInt64 => "uint64",
                    DataType::Float64 => "float64",
                    DataType::Utf8 => "utf8",
                    other => unreachable!("no matrix row carries {other:?}"),
                };
                format!(
                    "{indent}field \"{}\" type=\"{ty}\" nullable=#false",
                    field.name()
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// `CREATE TABLE` column list for a PostgreSQL end.
    fn postgres_columns(self) -> &'static str {
        match self {
            Self::Order => {
                "id bigint PRIMARY KEY, label text NOT NULL, total double precision NOT NULL"
            }
            // Rejected before any table is needed: the PostgreSQL connector
            // maps no unsigned type, so the source/sink config does not parse.
            Self::Ping => "seq bigint PRIMARY KEY",
            Self::Counter => "id bigint PRIMARY KEY, seen bigint NOT NULL",
        }
    }

    /// `CREATE TABLE` column list for a ClickHouse end.
    fn clickhouse_columns(self) -> &'static str {
        match self {
            Self::Order => "id Int64, label String, total Float64",
            Self::Ping => "seq UInt64",
            Self::Counter => "id Int64, seen Int64",
        }
    }

    /// The column a `polling` PostgreSQL source advances its cursor on.
    fn postgres_cursor(self) -> &'static str {
        match self {
            Self::Order | Self::Counter => "id",
            Self::Ping => "seq",
        }
    }

    /// `CREATE TABLE` column list for a MariaDB or MySQL end.
    fn mariadb_columns(self) -> &'static str {
        match self {
            Self::Order => "id BIGINT PRIMARY KEY, label TEXT NOT NULL, total DOUBLE NOT NULL",
            Self::Ping => "seq BIGINT UNSIGNED PRIMARY KEY",
            Self::Counter => "id BIGINT PRIMARY KEY, seen BIGINT NOT NULL",
        }
    }

    /// `INSERT` statement seeding source `index`'s PostgreSQL table.
    fn postgres_seed(self, table: &str, index: usize) -> String {
        let base = (index * SOURCE_ID_STRIDE) as i64;
        match self {
            Self::Order => format!(
                "INSERT INTO {table} (id, label, total) VALUES \
                 ({},'a',1.5),({},'b',2.5),({},'c',3.5)",
                base + 1,
                base + 2,
                base + 3
            ),
            Self::Ping => format!(
                "INSERT INTO {table} (seq) VALUES ({}),({}),({})",
                base + 1,
                base + 2,
                base + 3
            ),
            Self::Counter => format!(
                "INSERT INTO {table} (id, seen) VALUES ({},0),({},0),({},0)",
                base + 10,
                base + 20,
                base + 30
            ),
        }
    }

    /// A native pipeline declaring this component, with the transform the
    /// expected rows assert.
    fn native_pipeline(self) -> Pipeline {
        let component = self.component();
        let schema = self.schema();
        let mut pipeline = Pipeline::new("matrix");
        pipeline
            .data_mut()
            .register_schema(component, Arc::clone(&schema))
            .unwrap();
        if self == Self::Order {
            pipeline = pipeline.system(system_fn(
                SystemMeta::new("double_total")
                    .reads_named(component, "total")
                    .writes_named(component, "total"),
                move |data: &mut Dataset| {
                    let Ok(batch) = data.batch_named(component) else {
                        return Ok(());
                    };
                    if batch.num_rows() == 0 {
                        return Ok(());
                    }
                    let totals = batch
                        .column_by_name("total")
                        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
                        .ok_or_else(|| {
                            saci::error::SaciError::generic("matrix: Order.total is not Float64")
                        })?;
                    let doubled: Float64Array = totals.iter().map(|v| v.map(|v| v * 2.0)).collect();
                    data.apply_write_set(WriteSet::new().put_named(
                        component,
                        "total",
                        Arc::new(doubled),
                    ))
                },
            ));
        }
        pipeline
    }
}

// ── Expectations ─────────────────────────────────────────────────────────────

/// Where a refusal is observed.
///
/// There is no "the run was clean and delivered nothing" site: every refusal
/// in this matrix either fails a build or is reported by the runner. A
/// combination that ran clean and delivered nothing would be a silent bug, not
/// a capability, so it gets fixed rather than a site of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Site {
    /// `ServiceConfig::load` or `ServiceBuilder::build` returns an error.
    Build,
    /// The service builds and the runner reports a non-fatal error; no row
    /// reaches the sink.
    Run,
}

impl Site {
    fn label(self) -> &'static str {
        match self {
            Self::Build => "build",
            Self::Run => "run",
        }
    }
}

/// What a case must do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expect {
    /// Build, run, and deliver exactly the expected rows.
    Supported,
    /// Be refused at `site`. A non-empty `fragment` must appear in the
    /// message: at [`Site::Build`] in the error `build` returns, at
    /// [`Site::Run`] in what the source's own connector reports through
    /// [`SourceProbe`], because the runner keeps only a count. Empty means the
    /// site alone is the assertion.
    Rejected {
        site: Site,
        reason: &'static str,
        fragment: &'static str,
    },
}

/// One point of the matrix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Case {
    pub source: Connector,
    pub sink: Connector,
    pub format: Format,
    pub processor: ProcessorKind,
}

impl Case {
    /// One slice: `source` against every sink, for one processor and one
    /// format, in report order.
    ///
    /// A slice is what one live test runs. Every case in it shares its run
    /// mode, because [`Case::stream_mode`] depends on the source alone, so a
    /// stream-mode case's settle window is never measured on a poll loop that
    /// is also driving one-shot cases. The sink dimension drops every
    /// connector [`Connector::has_sink`] answers `false` for: an `http-push`
    /// node has no writing half to declare.
    pub fn slice(source: Connector, processor: ProcessorKind, format: Format) -> Vec<Self> {
        CONNECTORS
            .iter()
            .copied()
            .filter(|c| c.has_sink())
            .map(|sink| Self {
                source,
                sink,
                format,
                processor,
            })
            .collect()
    }

    /// The canonical report position: processor, then format, then source,
    /// then sink.
    fn rank(self) -> (usize, usize, usize, usize) {
        (
            PROCESSORS
                .iter()
                .position(|p| *p == self.processor)
                .unwrap_or(PROCESSORS.len()),
            FORMATS
                .iter()
                .position(|f| *f == self.format)
                .unwrap_or(FORMATS.len()),
            CONNECTORS
                .iter()
                .position(|c| *c == self.source)
                .unwrap_or(CONNECTORS.len()),
            CONNECTORS
                .iter()
                .position(|c| *c == self.sink)
                .unwrap_or(CONNECTORS.len()),
        )
    }

    fn row(self) -> RowKind {
        self.processor.row()
    }

    /// What this combination must do, derived from the capability table.
    ///
    /// The order matters, because it is the order the service checks in:
    /// `build` parses and builds every node in topological order (the
    /// source before the sink), then runs `validate_workflow_graph` over the
    /// finished nodes, and only then does the runner drain the source and
    /// write the sink.
    pub fn expect(self) -> Expect {
        let ends = [(self.source, true), (self.sink, false)];

        // 1. Node build, source first.
        for (connector, _is_source) in ends {
            if let Some(refusal) = self.node_build_refusal(connector) {
                return refusal;
            }
        }

        // 2. `validate_workflow_graph`, once every node exists.
        if self.source == Connector::File
            && self.format == Format::Avro
            && self.row() == RowKind::Ping
        {
            return Expect::Rejected {
                site: Site::Build,
                reason: "the avro container file has no unsigned integer type",
                fragment: "schema differs between source",
            };
        }

        // 3. The run: the source drains before the sink writes.
        for (connector, is_source) in ends {
            if let Some(refusal) = self.run_refusal(connector, is_source) {
                return refusal;
            }
        }

        Expect::Supported
    }

    /// What refuses `connector`'s own node while the factory builds it.
    fn node_build_refusal(self, connector: Connector) -> Option<Expect> {
        let rejected = |reason: &'static str, fragment: &'static str| {
            Some(Expect::Rejected {
                site: Site::Build,
                reason,
                fragment,
            })
        };

        // The node's own `field` entries are validated before anything else,
        // and the connector maps no unsigned type to hold `Ping.seq`. The
        // fragment is the `supported` refusal's own wording rather than the
        // type name alone: `is_cursor_capable` refuses the same column with a
        // message that also carries `uint64`, so the bare name would be
        // satisfied by a refusal from a different check.
        if connector == Connector::Postgresql && self.row() == RowKind::Ping {
            return rejected(
                "postgresql maps no unsigned type",
                "which this connector does not map",
            );
        }
        if connector == Connector::Turso && self.row() == RowKind::Ping {
            return rejected(
                "turso maps no unsigned type",
                "which this connector does not map",
            );
        }
        if connector.surface() == Surface::Rows {
            return None;
        }
        if self.format == Format::None {
            return rejected("a byte connector needs a codec", "needs a 'codec' key");
        }
        // Every codec implements both byte surfaces, so [`Format::None`]
        // above is the only format any byte connector refuses. Nothing else
        // reaches a node without the surface it drives, on either end: a
        // `file`, `http` or `s3` node opens a reader or a writer, a `kafka`,
        // `nats`, `tcp` or `udp` sink gates on `message_shape` and a `tcp` or
        // `udp` source opens a decoder, and all five formats answer all four.
        assert!(
            self.format.fits(connector),
            "every format offers the surface a {} node drives",
            connector.label()
        );
        None
    }

    /// What refuses `connector` once rows are moving.
    fn run_refusal(self, connector: Connector, is_source: bool) -> Option<Expect> {
        let refused_at_run = |reason: &'static str, fragment: &'static str| {
            Some(Expect::Rejected {
                site: Site::Run,
                reason,
                fragment,
            })
        };

        if connector.surface() == Surface::Rows {
            return None;
        }
        // A format its connector's surface cannot carry is settled while the
        // node builds, for every byte connector: the three message connectors
        // gate on the codec they need, and every format offers the stream
        // surface the other three drive.
        assert!(
            self.format.fits(connector),
            "a format {} cannot carry is refused while building",
            connector.label()
        );
        if !is_source || !self.format.carries_its_own_schema() {
            return None;
        }
        match connector {
            // Every stream source here hands the format nothing and
            // cross-checks the schema the document turned out to carry:
            // `schema_from "payload"` on an `http` or `http-listen` source
            // and on an `s3` one. Every
            // self-describing format therefore reads, except that `arrow-avro`
            // reads the `long` it wrote for `Ping.seq` back as `Int64`, which
            // the cross-check refuses.
            Connector::Http | Connector::HttpPush | Connector::S3
                if self.format == Format::Avro && self.row() == RowKind::Ping =>
            {
                refused_at_run(
                    "the avro container file has no unsigned integer type",
                    "carries schema [seq: Int64] but the config declared [seq: UInt64]",
                )
            }
            _ => None,
        }
    }

    /// The resources this case must have live. A build-time refusal needs
    /// none: no factory in this workspace connects while it builds.
    pub fn resources(self) -> Vec<Resource> {
        if matches!(
            self.expect(),
            Expect::Rejected {
                site: Site::Build,
                ..
            }
        ) {
            return Vec::new();
        }
        let mut out = Vec::new();
        for connector in [self.source, self.sink] {
            if let Some(resource) = connector.resource()
                && !out.contains(&resource)
            {
                out.push(resource);
            }
        }
        out
    }

    /// How many rows the runner must report processed: three on a supported
    /// case, none on a refused one.
    fn expected_rows(self) -> u64 {
        match self.expect() {
            Expect::Supported => 3,
            Expect::Rejected { .. } => 0,
        }
    }

    /// A `tcp`, `udp`, `saci` or `http-push` source never reaches EOF, so any
    /// of them forces the stream runner.
    fn stream_mode(self) -> bool {
        matches!(
            self.source,
            Connector::Tcp
                | Connector::Udp
                | Connector::Saci
                | Connector::HttpPush
                | Connector::OpenTelemetry
                | Connector::OtlpLogs
                | Connector::OtlpTraces
        )
    }
}

// ── Report ───────────────────────────────────────────────────────────────────

/// What a case did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Supported,
    Rejected,
    Skipped,
    Failed,
}

impl Outcome {
    /// The name used in the report and in the failure list.
    pub fn label(self) -> &'static str {
        match self {
            Self::Supported => "supported",
            Self::Rejected => "rejected",
            Self::Skipped => "skipped",
            Self::Failed => "FAILED",
        }
    }

    fn glyph(self) -> char {
        match self {
            Self::Supported => '+',
            Self::Rejected => '-',
            Self::Skipped => '.',
            Self::Failed => 'X',
        }
    }
}

/// One row of the printed matrix.
#[derive(Debug, Clone)]
pub struct CaseReport {
    pub case: Case,
    pub outcome: Outcome,
    pub site: Option<Site>,
    pub detail: String,
    pub elapsed: Duration,
}

impl CaseReport {
    /// The one-line name a failure list uses.
    pub fn name(&self) -> String {
        format!(
            "{} -> {} [{}] via {}",
            self.case.source.label(),
            self.case.sink.label(),
            self.case.format.label(),
            self.case.processor.label()
        )
    }
}

/// Every case's outcome, rendered together.
pub struct Report {
    pub cases: Vec<CaseReport>,
    pub elapsed: Duration,
}

impl Report {
    /// Collect every phase's reports into one, in canonical matrix order.
    pub fn new(mut cases: Vec<CaseReport>, elapsed: Duration) -> Self {
        cases.sort_by_key(|report| report.case.rank());
        Self { cases, elapsed }
    }

    fn count(&self, outcome: Outcome) -> usize {
        self.cases.iter().filter(|c| c.outcome == outcome).count()
    }

    /// The cases that must be empty for the test to pass.
    pub fn failures(&self) -> Vec<&CaseReport> {
        self.cases
            .iter()
            .filter(|c| c.outcome == Outcome::Failed)
            .collect()
    }

    /// Print the per-case table, the per-processor grids and the totals.
    pub fn print(&self) {
        println!(
            "\n=== connector matrix: {} cases in {:.1?} ===\n",
            self.cases.len(),
            self.elapsed
        );
        println!(
            "{:<12} {:<12} {:<10} {:<8} {:<10} {:<8} {:>9}  detail",
            "source", "sink", "codec", "runtime", "outcome", "site", "elapsed"
        );
        for report in &self.cases {
            // One line per case: a failed case's detail also carries the whole
            // config it ran, which the failure list in `run_slice` prints in
            // full.
            println!(
                "{:<12} {:<12} {:<10} {:<8} {:<10} {:<8} {:>8.1?}  {}",
                report.case.source.label(),
                report.case.sink.label(),
                report.case.format.label(),
                report.case.processor.label(),
                report.outcome.label(),
                report.site.map_or("-", Site::label),
                report.elapsed,
                report.detail.lines().next().unwrap_or_default()
            );
        }

        println!("\n--- grids: rows are sources, columns are sinks ---");
        println!("    + supported   - rejected   . skipped   X FAILED");
        for processor in PROCESSORS {
            for format in FORMATS {
                let mut grid = BTreeMap::new();
                for report in &self.cases {
                    if report.case.processor == processor && report.case.format == format {
                        grid.insert(
                            (report.case.source, report.case.sink),
                            report.outcome.glyph(),
                        );
                    }
                }
                if grid.is_empty() {
                    continue;
                }
                println!(
                    "\n{} / {}\n{:<12}{}",
                    processor.label(),
                    format.label(),
                    "",
                    CONNECTORS
                        .iter()
                        .filter(|c| c.has_sink())
                        .map(|c| format!("{:<4}", &c.label()[..3.min(c.label().len())]))
                        .collect::<String>()
                );
                // A slice covers one source, so a grid row for a source the
                // report holds no case of would be all `?`.
                for source in CONNECTORS
                    .into_iter()
                    .filter(|source| grid.keys().any(|(s, _)| s == source))
                {
                    let row: String = CONNECTORS
                        .iter()
                        .filter(|c| c.has_sink())
                        .map(|sink| {
                            format!("{:<4}", grid.get(&(source, *sink)).copied().unwrap_or('?'))
                        })
                        .collect();
                    println!("{:<12}{row}", source.label());
                }
            }
        }

        println!("\n--- totals ---");
        println!("supported : {}", self.count(Outcome::Supported));
        println!("rejected  : {}", self.count(Outcome::Rejected));
        println!("skipped   : {}", self.count(Outcome::Skipped));
        println!("FAILED    : {}", self.count(Outcome::Failed));
        println!("wall clock: {:.1?}", self.elapsed);

        let ran = self.cases.len() - self.count(Outcome::Skipped);
        if ran == 0 {
            println!(
                "\n!!! NOTHING RAN: every one of {} cases was skipped, so this run proves nothing",
                self.cases.len()
            );
        } else {
            println!("\ncases that actually ran: {ran} of {}", self.cases.len());
        }

        let mut skipped_by_resource: BTreeMap<&str, usize> = BTreeMap::new();
        for report in &self.cases {
            if report.outcome == Outcome::Skipped {
                *skipped_by_resource
                    .entry(report.detail.as_str())
                    .or_default() += 1;
            }
        }
        for (reason, count) in skipped_by_resource {
            println!("skipped: {count:>4}  {reason}");
        }
    }
}

// ── Shared resources ─────────────────────────────────────────────────────────

/// One external resource, shared by every slice of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resource {
    Kafka,
    Nats,
    Postgres,
    Mariadb,
    S3,
    Clickhouse,
}

/// Every resource, in report order.
const RESOURCES: [Resource; 6] = [
    Resource::Kafka,
    Resource::Nats,
    Resource::Postgres,
    Resource::Mariadb,
    Resource::S3,
    Resource::Clickhouse,
];

impl Resource {
    fn label(self) -> &'static str {
        match self {
            Self::Kafka => "kafka",
            Self::Nats => "nats",
            Self::Postgres => "postgres",
            Self::Mariadb => "mariadb",
            Self::S3 => "s3",
            Self::Clickhouse => "clickhouse",
        }
    }

    /// The variable whose presence makes this resource live.
    fn variable(self) -> &'static str {
        match self {
            Self::Kafka => KAFKA_BROKERS,
            Self::Nats => NATS_URL,
            Self::Postgres => POSTGRES_DSN,
            Self::Mariadb => MARIADB_DSN,
            Self::S3 => S3_ENDPOINT,
            Self::Clickhouse => CLICKHOUSE_URL,
        }
    }
}

// The endpoint variables `cargo xtask matrix` (`xtask/src/matrix.rs`) sets.
// Each value is what a client in this file dials as it is.

/// `host:port` of a Kafka broker advertising that same address.
const KAFKA_BROKERS: &str = "SACI_MATRIX_KAFKA_BROKERS";
/// `tls://host:port` of a NATS server running JetStream over mTLS.
const NATS_URL: &str = "SACI_MATRIX_NATS_URL";
/// A `postgres://` DSN.
const POSTGRES_DSN: &str = "SACI_MATRIX_POSTGRES_DSN";
/// A `mysql://` DSN of a MariaDB server.
const MARIADB_DSN: &str = "SACI_MATRIX_MARIADB_DSN";
/// A `mysql://` DSN of a MySQL server.
const MYSQL_DSN: &str = "SACI_MATRIX_MYSQL_DSN";
/// `http://host:port` of an S3-compatible endpoint. The three variables after
/// it name the run's one bucket, which already exists, and its credentials.
const S3_ENDPOINT: &str = "SACI_MATRIX_S3_ENDPOINT";
const S3_BUCKET: &str = "SACI_MATRIX_S3_BUCKET";
const S3_ACCESS_KEY_ID: &str = "SACI_MATRIX_S3_ACCESS_KEY_ID";
const S3_SECRET_ACCESS_KEY: &str = "SACI_MATRIX_S3_SECRET_ACCESS_KEY";
/// `http://host:port` of ClickHouse's HTTP interface.
const CLICKHOUSE_URL: &str = "SACI_MATRIX_CLICKHOUSE_URL";
/// Ephemeral PEM paths set by `cargo xtask matrix` for TLS/mTLS containers.
const TLS_CA_FILE: &str = "SACI_MATRIX_TLS_CA_FILE";
const TLS_CLIENT_CERT_FILE: &str = "SACI_MATRIX_TLS_CLIENT_CERT_FILE";
const TLS_CLIENT_KEY_FILE: &str = "SACI_MATRIX_TLS_CLIENT_KEY_FILE";

/// Client-side TLS file paths used by connectors talking to a remote or local server.
#[derive(Clone)]
struct TlsClientPaths {
    ca_file: PathBuf,
    client_cert_file: PathBuf,
    client_key_file: PathBuf,
}

impl TlsClientPaths {
    fn from_env() -> Option<Self> {
        let ca_file = variable(TLS_CA_FILE)?;
        let client_cert_file = variable(TLS_CLIENT_CERT_FILE)?;
        let client_key_file = variable(TLS_CLIENT_KEY_FILE)?;
        Some(Self {
            ca_file: PathBuf::from(ca_file),
            client_cert_file: PathBuf::from(client_cert_file),
            client_key_file: PathBuf::from(client_key_file),
        })
    }

    fn client_tls_config(&self) -> saci::tls::ClientTlsConfig {
        saci::tls::ClientTlsConfig {
            ca_file: Some(self.ca_file.clone()),
            cert_file: Some(self.client_cert_file.clone()),
            key_file: Some(self.client_key_file.clone()),
            server_name: Some("localhost".to_string()),
            use_platform_roots: false,
        }
    }

    fn pg_tls(&self) -> Result<tokio_postgres_rustls::MakeRustlsConnect, String> {
        let cfg = saci::tls::load_client_config("matrix postgres", &self.client_tls_config(), &[])
            .map_err(|e| format!("postgres tls config: {e}"))?;
        Ok(tokio_postgres_rustls::MakeRustlsConnect::new(
            (*cfg).clone(),
        ))
    }

    fn mysql_ssl_opts(&self) -> Result<mysql_async::SslOpts, String> {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let pem = std::fs::read(&self.ca_file)
            .map_err(|e| format!("read mariadb ssl_ca {}: {e}", self.ca_file.display()))?;
        Ok(mysql_async::SslOpts::default().with_root_certs(vec![pem.into()]))
    }
}

/// Ephemeral mTLS CA, server, and client bundle generated per slice for
/// in-process network connectors (`http`, `http-listen`, `otlp-metrics`, `tcp`, `peer`).
struct MatrixTls {
    _dir: tempfile::TempDir,
    ca_file: PathBuf,
    srv_cert_file: PathBuf,
    srv_key_file: PathBuf,
    cli_cert_file: PathBuf,
    cli_key_file: PathBuf,
    server_config: Arc<rustls::ServerConfig>,
    client_config: Arc<rustls::ClientConfig>,
    http_client: reqwest::Client,
}

impl MatrixTls {
    fn generate() -> Result<Self, String> {
        use rcgen::{
            BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
            KeyUsagePurpose,
        };

        let dir = tempfile::tempdir().map_err(|e| format!("matrix tls tempdir: {e}"))?;

        let mut ca_params =
            CertificateParams::new(Vec::<String>::new()).map_err(|e| e.to_string())?;
        ca_params.distinguished_name.push(
            rcgen::DnType::CommonName,
            rcgen::DnValue::Utf8String("SACI Matrix Local CA".to_string()),
        );
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let ca_key = KeyPair::generate().map_err(|e| e.to_string())?;
        let ca_cert = ca_params.self_signed(&ca_key).map_err(|e| e.to_string())?;
        let issuer = Issuer::new(ca_params, ca_key);

        let mut srv_params =
            CertificateParams::new(vec!["localhost".to_string(), "127.0.0.1".to_string()])
                .map_err(|e| e.to_string())?;
        srv_params.distinguished_name.push(
            rcgen::DnType::CommonName,
            rcgen::DnValue::Utf8String("SACI Matrix Local Server".to_string()),
        );
        srv_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let srv_key = KeyPair::generate().map_err(|e| e.to_string())?;
        let srv_cert = srv_params
            .signed_by(&srv_key, &issuer)
            .map_err(|e| e.to_string())?;

        let mut cli_params =
            CertificateParams::new(vec!["localhost".to_string(), "127.0.0.1".to_string()])
                .map_err(|e| e.to_string())?;
        cli_params.distinguished_name.push(
            rcgen::DnType::CommonName,
            rcgen::DnValue::Utf8String("SACI Matrix Local Client".to_string()),
        );
        cli_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        let cli_key = KeyPair::generate().map_err(|e| e.to_string())?;
        let cli_cert = cli_params
            .signed_by(&cli_key, &issuer)
            .map_err(|e| e.to_string())?;

        let ca_pem = ca_cert.pem();
        let srv_cert_pem = srv_cert.pem();
        let srv_key_pem = srv_key.serialize_pem();
        let cli_cert_pem = cli_cert.pem();
        let cli_key_pem = cli_key.serialize_pem();

        let ca_file = dir.path().join("ca.pem");
        let srv_cert_file = dir.path().join("srv.pem");
        let srv_key_file = dir.path().join("srv.key");
        let cli_cert_file = dir.path().join("cli.pem");
        let cli_key_file = dir.path().join("cli.key");

        std::fs::write(&ca_file, &ca_pem).map_err(|e| e.to_string())?;
        std::fs::write(&srv_cert_file, &srv_cert_pem).map_err(|e| e.to_string())?;
        std::fs::write(&srv_key_file, &srv_key_pem).map_err(|e| e.to_string())?;
        std::fs::write(&cli_cert_file, &cli_cert_pem).map_err(|e| e.to_string())?;
        std::fs::write(&cli_key_file, &cli_key_pem).map_err(|e| e.to_string())?;

        let server_config = saci::tls::load_server_config(
            "matrix local server",
            &saci::tls::ServerTlsConfig {
                cert_file: srv_cert_file.clone(),
                key_file: srv_key_file.clone(),
                client_ca_file: Some(ca_file.clone()),
            },
            &[],
        )
        .map_err(|e| format!("matrix local server tls: {e}"))?;

        let client_config = saci::tls::load_client_config(
            "matrix local client",
            &saci::tls::ClientTlsConfig {
                ca_file: Some(ca_file.clone()),
                cert_file: Some(cli_cert_file.clone()),
                key_file: Some(cli_key_file.clone()),
                server_name: Some("localhost".to_string()),
                use_platform_roots: false,
            },
            &[],
        )
        .map_err(|e| format!("matrix local client tls: {e}"))?;

        saci::service::install_aws_lc_rs_provider();
        let mut identity_pem = Vec::new();
        identity_pem.extend_from_slice(cli_cert_pem.as_bytes());
        identity_pem.extend_from_slice(cli_key_pem.as_bytes());
        let http_client = reqwest::Client::builder()
            .add_root_certificate(
                reqwest::Certificate::from_pem(ca_pem.as_bytes()).map_err(|e| e.to_string())?,
            )
            .identity(reqwest::Identity::from_pem(&identity_pem).map_err(|e| e.to_string())?)
            .build()
            .map_err(|e| format!("matrix http client: {e}"))?;

        Ok(Self {
            _dir: dir,
            ca_file,
            srv_cert_file,
            srv_key_file,
            cli_cert_file,
            cli_key_file,
            server_config,
            client_config,
            http_client,
        })
    }

    fn client_paths(&self) -> TlsClientPaths {
        TlsClientPaths {
            ca_file: self.ca_file.clone(),
            client_cert_file: self.cli_cert_file.clone(),
            client_key_file: self.cli_key_file.clone(),
        }
    }

    fn server_tls_kdl(&self, indent: &str) -> String {
        format!(
            "{indent}tls {{\n\
             {indent}    cert_file \"{}\"\n\
             {indent}    key_file \"{}\"\n\
             {indent}    client_ca_file \"{}\"\n\
             {indent}}}",
            kdl_path(&self.srv_cert_file),
            kdl_path(&self.srv_key_file),
            kdl_path(&self.ca_file),
        )
    }

    /// The client `tls` block. `with_platform_roots` adds `use_platform_roots
    /// #false` and, with `server_name`, `server_name "localhost"`; OTLP refuses
    /// `server_name`, and its url host is in the certificate already.
    fn client_tls_kdl(&self, indent: &str, with_platform_roots: bool) -> String {
        self.client_tls_kdl_with(indent, with_platform_roots, true)
    }

    fn client_tls_kdl_with(
        &self,
        indent: &str,
        with_platform_roots: bool,
        server_name: bool,
    ) -> String {
        let extra = match (with_platform_roots, server_name) {
            (true, true) => format!(
                "\n{indent}    use_platform_roots #false\n{indent}    server_name \"localhost\""
            ),
            (true, false) => format!("\n{indent}    use_platform_roots #false"),
            (false, _) => String::new(),
        };
        format!(
            "{indent}tls {{\n\
             {indent}    ca_file \"{}\"\n\
             {indent}    cert_file \"{}\"\n\
             {indent}    key_file \"{}\"{extra}\n\
             {indent}}}",
            kdl_path(&self.ca_file),
            kdl_path(&self.cli_cert_file),
            kdl_path(&self.cli_key_file),
        )
    }
}

/// How long a named endpoint may take to answer before its slice fails.
///
/// Counted from the slice's own start, which can be moments after the
/// containers': the first slices of a run wait out the servers' startup, and
/// ClickHouse is the slowest of the six to answer on a cold runner.
const READY_BUDGET: Duration = Duration::from_secs(180);

/// A live Kafka broker.
pub struct KafkaResource {
    pub brokers: String,
}

/// A live NATS server with JetStream enabled over mTLS.
pub struct NatsResource {
    pub url: String,
    tls: TlsClientPaths,
}

/// A live PostgreSQL server over mTLS.
pub struct PostgresResource {
    pub dsn: String,
    tls: TlsClientPaths,
}

/// A live MariaDB server and a live MySQL server, both over TLS. Sources read
/// from the MariaDB one and sinks write into the MySQL one, so every case
/// crosses the two.
pub struct MariadbResource {
    pub mariadb_dsn: String,
    pub mysql_dsn: String,
    tls: TlsClientPaths,
}

/// A live S3-compatible endpoint with the run's one bucket created.
pub struct S3Resource {
    pub connection: saci::connector::s3::ConnectionConfig,
}

/// A live ClickHouse server.
pub struct ClickhouseResource {
    pub url: String,
}

/// The six resources, each live or absent for the whole slice, plus the
/// slice's local mTLS bundle.
///
/// Every endpoint comes from its variable rather than from a container
/// started here: nextest runs each slice in a process of its own, so a
/// container per process would be one per slice. An unset variable leaves its
/// resource absent and every case needing it [`Outcome::Skipped`]. A set one
/// names a resource the run was promised, so an endpoint that never answers
/// fails the slice instead of skipping its cases.
pub struct Resources {
    kafka: Option<KafkaResource>,
    nats: Option<NatsResource>,
    postgres: Option<PostgresResource>,
    mariadb: Option<MariadbResource>,
    s3: Option<S3Resource>,
    clickhouse: Option<ClickhouseResource>,
    local_tls: Arc<MatrixTls>,
}

impl Resources {
    /// Read every variable and wait until each named endpoint answers.
    ///
    /// Every wait ends before any case starts, so a readiness poll never
    /// shares the poll loop with the slice's case futures.
    pub async fn connect() -> Self {
        let local_tls = Arc::new(MatrixTls::generate().expect("matrix local mTLS bundle"));
        let docker_tls = TlsClientPaths::from_env();
        let (kafka, nats, postgres, mariadb, clickhouse) = tokio::join!(
            await_kafka(),
            await_nats(docker_tls.as_ref()),
            await_postgres(docker_tls.as_ref()),
            await_mariadb(docker_tls.as_ref()),
            await_clickhouse()
        );
        Self {
            kafka,
            nats,
            postgres,
            mariadb,
            s3: s3_from_env(),
            clickhouse,
            local_tls,
        }
    }

    pub fn kafka(&self) -> Option<&KafkaResource> {
        self.kafka.as_ref()
    }

    pub fn nats(&self) -> Option<&NatsResource> {
        self.nats.as_ref()
    }

    pub fn postgres(&self) -> Option<&PostgresResource> {
        self.postgres.as_ref()
    }

    pub fn mariadb(&self) -> Option<&MariadbResource> {
        self.mariadb.as_ref()
    }

    pub fn s3(&self) -> Option<&S3Resource> {
        self.s3.as_ref()
    }

    pub fn clickhouse(&self) -> Option<&ClickhouseResource> {
        self.clickhouse.as_ref()
    }

    /// The report line naming which resources a slice had.
    pub fn describe(&self) -> String {
        RESOURCES
            .iter()
            .map(|resource| {
                let state = if self.available(*resource) {
                    "up"
                } else {
                    "unset"
                };
                format!("{}={state}", resource.label())
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    fn available(&self, resource: Resource) -> bool {
        match resource {
            Resource::Kafka => self.kafka.is_some(),
            Resource::Nats => self.nats.is_some(),
            Resource::Postgres => self.postgres.is_some(),
            Resource::Mariadb => self.mariadb.is_some(),
            Resource::S3 => self.s3.is_some(),
            Resource::Clickhouse => self.clickhouse.is_some(),
        }
    }
}

/// A variable's value, with an empty one read as unset.
fn variable(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// Poll `ready` until it answers `true`, panicking with the variable's name
/// and value once [`READY_BUDGET`] runs out.
async fn await_ready<F, Fut>(name: &str, value: &str, mut ready: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = Instant::now() + READY_BUDGET;
    while Instant::now() < deadline {
        if ready().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("{name}={value} did not answer within {READY_BUDGET:?}");
}

async fn await_kafka() -> Option<KafkaResource> {
    use rdkafka::ClientConfig;
    use rdkafka::consumer::{BaseConsumer, Consumer};

    let brokers = variable(KAFKA_BROKERS)?;
    let probe = brokers.as_str();
    await_ready(KAFKA_BROKERS, &brokers, move || {
        let brokers = probe.to_owned();
        // `fetch_metadata` blocks, and the other three waits share this task.
        async move {
            tokio::task::spawn_blocking(move || {
                let mut cfg = ClientConfig::new();
                cfg.set("bootstrap.servers", &brokers);
                cfg.create::<BaseConsumer>().is_ok_and(|consumer| {
                    consumer
                        .fetch_metadata(None, Duration::from_secs(5))
                        .is_ok()
                })
            })
            .await
            .unwrap_or(false)
        }
    })
    .await;
    Some(KafkaResource { brokers })
}

async fn await_nats(docker_tls: Option<&TlsClientPaths>) -> Option<NatsResource> {
    let url = variable(NATS_URL)?;
    let tls = docker_tls
        .cloned()
        .unwrap_or_else(|| panic!("{NATS_URL} is set but {TLS_CA_FILE} / client TLS vars are not"));
    let probe = url.as_str();
    let probe_tls = &tls;
    // `-js` starts the subsystem after the client port opens, so a JetStream
    // API round trip is the only sound readiness gate.
    await_ready(NATS_URL, &url, move || async move {
        let options = async_nats::ConnectOptions::new()
            .require_tls(true)
            .add_root_certificates(probe_tls.ca_file.clone())
            .add_client_certificate(
                probe_tls.client_cert_file.clone(),
                probe_tls.client_key_file.clone(),
            );
        let Ok(client) = options.connect(probe).await else {
            return false;
        };
        let js = async_nats::jetstream::new(client);
        !matches!(
            js.get_stream("SACI_MATRIX_PROBE").await,
            Err(e) if e.to_string().contains("timed out")
        )
    })
    .await;
    Some(NatsResource { url, tls })
}

async fn await_postgres(docker_tls: Option<&TlsClientPaths>) -> Option<PostgresResource> {
    let dsn = variable(POSTGRES_DSN)?;
    let tls = docker_tls.cloned().unwrap_or_else(|| {
        panic!("{POSTGRES_DSN} is set but {TLS_CA_FILE} / client TLS vars are not")
    });
    let connector = tls.pg_tls().expect("postgres tls connector");
    let probe = dsn.as_str();
    let probe_tls = &connector;
    await_ready(POSTGRES_DSN, &dsn, move || async move {
        let Ok((client, connection)) = tokio_postgres::connect(probe, probe_tls.clone()).await
        else {
            return false;
        };
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let ready = client.simple_query("SELECT 1").await.is_ok();
        driver.abort();
        ready
    })
    .await;
    Some(PostgresResource { dsn, tls })
}

/// Both servers are required: a MariaDB source feeds a MySQL sink in every
/// case, so one alone leaves the resource absent.
async fn await_mariadb(docker_tls: Option<&TlsClientPaths>) -> Option<MariadbResource> {
    let (Some(mariadb_dsn), Some(mysql_dsn)) = (variable(MARIADB_DSN), variable(MYSQL_DSN)) else {
        return None;
    };
    let tls = docker_tls.cloned().unwrap_or_else(|| {
        panic!("{MARIADB_DSN} is set but {TLS_CA_FILE} / client TLS vars are not")
    });
    let ssl_opts = tls.mysql_ssl_opts().expect("mysql ssl opts");
    for (name, dsn) in [(MARIADB_DSN, &mariadb_dsn), (MYSQL_DSN, &mysql_dsn)] {
        let probe = dsn.as_str();
        let probe_ssl = &ssl_opts;
        await_ready(name, dsn, move || async move {
            use mysql_async::prelude::Queryable;
            let opts = mysql_async::OptsBuilder::from_opts(
                mysql_async::Opts::from_url(probe).expect("valid mysql dsn"),
            )
            .ssl_opts(probe_ssl.clone());
            let Ok(mut conn) = mysql_async::Conn::new(opts).await else {
                return false;
            };
            conn.query_drop("SELECT 1").await.is_ok()
        })
        .await;
    }
    Some(MariadbResource {
        mariadb_dsn,
        mysql_dsn,
        tls,
    })
}

async fn await_clickhouse() -> Option<ClickhouseResource> {
    let url = variable(CLICKHOUSE_URL)?;
    let client = clickhouse::Client::default().with_url(&url);
    let client = &client;
    await_ready(CLICKHOUSE_URL, &url, move || async move {
        client.query("SELECT 1").execute().await.is_ok()
    })
    .await;
    Some(ClickhouseResource { url })
}

/// The S3 endpoint needs no wait: `cargo xtask matrix` created the bucket
/// through the server before any slice started.
fn s3_from_env() -> Option<S3Resource> {
    let endpoint = variable(S3_ENDPOINT)?;
    let required = |name: &str| {
        variable(name).unwrap_or_else(|| panic!("{S3_ENDPOINT} is set but {name} is not"))
    };
    Some(S3Resource {
        connection: saci::connector::s3::ConnectionConfig {
            bucket: required(S3_BUCKET),
            endpoint: Some(endpoint),
            access_key_id: Some(required(S3_ACCESS_KEY_ID)),
            secret_access_key: Some(required(S3_SECRET_ACCESS_KEY)),
            allow_http: true,
            ..Default::default()
        },
    })
}

// ── Fixtures and uniqueness ──────────────────────────────────────────────────

/// The two processor artifacts, resolved once, and the one engine every wasm
/// case compiles the component against.
pub struct Fixtures {
    /// `<target>/wasm32-wasip3/release/saci_processor_smoketest.wasm`.
    pub wasm: PathBuf,
    /// The `saci-plugin-smoketest` cdylib under the running profile.
    pub plugin: PathBuf,
    /// Shared by every case of a slice through
    /// [`ServiceBuilder::wasm_engine`], so the 4 MB component is
    /// Cranelift-compiled once per slice instead of once per case.
    ///
    /// That compile is synchronous: about 1.7 s on one fast core, and well
    /// over a minute in a debug test build on a CI runner whose cores every
    /// other slice is also using. `PipelineRuntime` is `?Send`, so every case
    /// future of a slice is polled by one task, and a compile inside a case
    /// stalls every other case for its whole duration. A ClickHouse request
    /// stalled that long finds its connection closed by the server and fails,
    /// so [`Fixtures::compile_wasm`] runs it before any case starts. One engine
    /// also means one epoch ticker task rather than one per case.
    pub engine: WasmEngine,
}

impl Fixtures {
    /// Resolve both artifacts, reporting the build command for a missing one.
    ///
    /// Both are found from `current_exe` rather than from a path compiled into
    /// the binary: the profile directory is the first ancestor holding the
    /// plugin cdylib (the test binary sits in `<profile>/deps/` on older cargo,
    /// `<profile>/build/<pkg>/<hash>/out/` on newer), and the target directory
    /// is its parent. A binary run from a nextest archive sits in the
    /// archive's extracted target directory, next to the two copies the
    /// `matrix` profile's `archive.include` packed (`.config/nextest.toml`).
    pub fn resolve() -> Result<Self, String> {
        let exe = std::env::current_exe().map_err(|e| format!("current_exe: {e}"))?;
        let plugin_name = format!(
            "{}saci_plugin_smoketest{}",
            std::env::consts::DLL_PREFIX,
            std::env::consts::DLL_SUFFIX
        );
        let profile = exe
            .ancestors()
            .find(|dir| dir.join(&plugin_name).exists())
            .or_else(|| exe.parent().and_then(Path::parent))
            .ok_or_else(|| format!("no profile directory above {}", exe.display()))?;
        let target = profile
            .parent()
            .ok_or_else(|| format!("no target directory above {}", profile.display()))?;

        let wasm = target
            .join("wasm32-wasip3")
            .join("release")
            .join("saci_processor_smoketest.wasm");
        if !wasm.exists() {
            return Err(format!(
                "smoketest component not found at {}; run `cargo build --release \
                 -p saci-processor-smoketest --target wasm32-wasip3` first",
                wasm.display()
            ));
        }
        let plugin = profile.join(&plugin_name);
        if !plugin.exists() {
            return Err(format!(
                "smoketest plugin not found at {}; run `cargo build -p saci-plugin-smoketest` first",
                plugin.display()
            ));
        }
        let engine = WasmEngine::new().map_err(|e| format!("wasmtime engine: {e}"))?;
        Ok(Self {
            wasm,
            plugin,
            engine,
        })
    }

    /// Compile the component into [`Fixtures::engine`]'s cache, so no case
    /// pays for it while other cases' requests are in flight.
    pub fn compile_wasm(&self) -> Result<(), String> {
        let bytes = std::fs::read(&self.wasm)
            .map_err(|e| format!("reading {}: {e}", self.wasm.display()))?;
        WasmPipelineRuntime::from_bytes(
            self.engine.clone(),
            "precompile",
            &bytes,
            std::collections::HashMap::new(),
            std::time::Duration::from_millis(100),
        )
        .map(drop)
        .map_err(|e| format!("compiling {}: {e}", self.wasm.display()))
    }
}

fn nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before epoch")
        .as_nanos()
}

/// A name no other case of the run can collide with: the process start
/// timestamp, the process id and a monotonic counter. Every slice of a run
/// shares the same containers, so a name unique within one process is not
/// enough.
fn unique(stem: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    static BASE: LazyLock<u128> = LazyLock::new(nanos);
    format!(
        "{stem}_{}_{}_{}",
        *BASE,
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

/// A temporary directory no other process shares, installed as the default
/// of the `tempfile` crate while a guard is alive.
///
/// `tempfile` names a file from `fastrand`, whose per-thread seed is a hash
/// of the clock and the thread id with no per-process entropy. nextest runs
/// one slice per process, and slices released together draw the same
/// `.tmpXXXXXX` names. When two of them race to create one, Windows can
/// answer one with `ERROR_ACCESS_DENIED` (os error 5) instead of
/// `ERROR_FILE_EXISTS`, and `tempfile` retries only the second, so the error
/// reaches the caller of `NamedTempFile::new` or `tempfile::tempfile`, the
/// S3 source's spool among them. A directory named for the process id keeps
/// those names apart. It goes when the last guard drops, if it is empty.
pub struct PrivateTemp;

/// Live [`PrivateTemp`] guards. The lock is held while the directory is
/// created or removed, so a guard made as the last one drops finds the
/// directory in place.
static PRIVATE_TEMP_HOLDERS: Mutex<usize> = Mutex::new(0);

impl PrivateTemp {
    fn dir() -> PathBuf {
        std::env::temp_dir().join(format!("saci-matrix-{}", std::process::id()))
    }

    /// Create the directory and make it `tempfile`'s default.
    ///
    /// # Panics
    ///
    /// Panics when the directory cannot be created, or when `tempfile`'s
    /// default was already overridden to another path.
    pub fn install() -> Self {
        let mut holders = PRIVATE_TEMP_HOLDERS
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let dir = Self::dir();
        std::fs::create_dir_all(&dir)
            .unwrap_or_else(|e| panic!("private temp directory {}: {e}", dir.display()));
        if let Err(set) = tempfile::env::override_temp_dir(&dir) {
            assert_eq!(
                set, dir,
                "tempfile's default directory was overridden elsewhere"
            );
        }
        *holders += 1;
        Self
    }
}

impl Drop for PrivateTemp {
    fn drop(&mut self) {
        let mut holders = PRIVATE_TEMP_HOLDERS
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *holders -= 1;
        if *holders == 0 {
            // `remove_dir` refuses a directory that still holds a file, and
            // that file stays.
            let _ = std::fs::remove_dir(Self::dir());
        }
    }
}

/// A quoted KDL string reads backslashes as escapes, so a Windows path goes in
/// with forward slashes.
fn kdl_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

// ── Byte encoding helpers ────────────────────────────────────────────────────

/// Encode `batch` as one self-contained document in `format`.
fn encode_document(format: Format, batch: &RecordBatch) -> Result<Vec<u8>, String> {
    let codec = format.codec().ok_or("Format::None encodes no document")?;
    let mut spool = tempfile::NamedTempFile::new().map_err(|e| e.to_string())?;
    let handle = spool.reopen().map_err(|e| e.to_string())?;
    let mut writer = codec
        .open_writer(Box::new(handle), batch.schema())
        .map_err(|e| format!("open_writer: {e}"))?;
    writer
        .write_batch(batch)
        .map_err(|e| format!("write_batch: {e}"))?;
    writer.finish().map_err(|e| format!("finish: {e}"))?;
    let mut bytes = Vec::new();
    spool.rewind().map_err(|e| e.to_string())?;
    spool.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
    Ok(bytes)
}

/// Decode one self-contained `format` document into its batches.
fn decode_document(format: Format, row: RowKind, bytes: &[u8]) -> Result<Vec<RecordBatch>, String> {
    let codec = format.codec().ok_or("Format::None decodes no document")?;
    let declared = (!format.carries_its_own_schema()).then(|| row.schema());
    let mut reader = codec
        .open_reader(bytes.to_vec().into(), declared)
        .map_err(|e| format!("open_reader: {e}"))?;
    let mut batches = Vec::new();
    while let Some(batch) = reader
        .next_batch()
        .map_err(|e| format!("next_batch: {e}"))?
    {
        batches.push(batch);
    }
    Ok(batches)
}

/// One length-prefixed TCP frame per encoded payload, framed individually.
///
/// The frame count is the stream runner's item count for this batch: the tcp
/// source flushes its decoder per frame, so a `PerRow` format turns three rows
/// into three items.
fn encode_frames(format: Format, batch: &RecordBatch) -> Result<Vec<Vec<u8>>, String> {
    let codec = format.codec().ok_or("Format::None encodes no frame")?;
    let payloads = codec
        .encode_messages(batch)
        .map_err(|e| format!("encode_messages: {e}"))?;
    payloads
        .into_iter()
        .map(|payload| {
            let len = u32::try_from(payload.len())
                .map_err(|_| "payload exceeds a u32 length".to_string())?;
            let mut frame = Vec::with_capacity(payload.len() + 4);
            frame.extend_from_slice(&len.to_be_bytes());
            frame.extend_from_slice(&payload);
            Ok(frame)
        })
        .collect()
}

/// One datagram per encoded payload, with no prefix at all.
///
/// The datagram boundary is the frame, so the payloads go on the wire exactly
/// as the codec produced them. The datagram count is the stream
/// runner's item count for this batch, the same way [`encode_frames`]'s frame
/// count is.
fn encode_datagrams(format: Format, batch: &RecordBatch) -> Result<Vec<Vec<u8>>, String> {
    let codec = format.codec().ok_or("Format::None encodes no datagram")?;
    codec
        .encode_messages(batch)
        .map_err(|e| format!("encode_messages: {e}"))
}

/// The bytes one `saci` session needs to deliver `batch`: a hello naming a
/// stand-in peer, then one data frame.
///
/// Both go out as one transport entry, because the `saci` source reads the
/// hello before it accepts and the accept is what the first data frame waits
/// on: splitting them would make the harness wait for a reply it does not read.
fn saci_hello_and_batch(batch: &RecordBatch) -> Result<Vec<u8>, String> {
    use saci::connector::peer::wire::{Frame, PROTOCOL_VERSION, data_header, encode_frame};

    let schema = batch.schema();
    let mut out = Vec::new();
    encode_frame(
        &mut out,
        &Frame::Hello {
            version: PROTOCOL_VERSION,
            identity: saci::connector::NodeIdentity {
                service: "matrix".to_string(),
                workflow: "feed".to_string(),
                node: "out".to_string(),
            },
            schema: Arc::clone(&schema),
        },
    )
    .map_err(|e| format!("encode hello: {e}"))?;

    let buffers = arrow_ipc::writer::StreamEncoder::try_new(&schema)
        .map_err(|e| format!("stream encoder: {e}"))?
        .encode(batch)
        .map_err(|e| format!("encode batch: {e}"))?;
    let ipc_len: usize = buffers.iter().map(|b| b.len()).sum();
    out.extend_from_slice(&data_header(None, ipc_len).map_err(|e| format!("data header: {e}"))?);
    for buffer in &buffers {
        out.extend_from_slice(buffer);
    }
    Ok(out)
}

/// Walk one captured `saci` session: a hello naming a peer, then data frames.
///
/// The hello's identity is asserted here rather than only decoded, because
/// naming the sending service, workflow and node is the connector's whole
/// reason to exist.
fn decode_saci_session(bytes: &[u8]) -> Result<Vec<RecordBatch>, String> {
    use arrow_buffer::Buffer;
    use saci::connector::peer::wire::{Frame, decode_frame};

    let mut decoder = arrow_ipc::reader::StreamDecoder::new();
    let mut batches = Vec::new();
    let mut at = 0usize;
    let mut first = true;
    while at + 4 <= bytes.len() {
        let len =
            u32::from_be_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]]) as usize;
        at += 4;
        if at + len > bytes.len() {
            return Err(format!(
                "truncated saci frame: wanted {len} bytes, {} left",
                bytes.len() - at
            ));
        }
        let frame = decode_frame(Buffer::from(bytes[at..at + len].to_vec()))
            .map_err(|e| format!("decode saci frame: {e}"))?;
        at += len;
        match (first, frame) {
            (true, Frame::Hello { identity, .. }) => {
                if identity.service.is_empty()
                    || identity.workflow.is_empty()
                    || identity.node.is_empty()
                {
                    return Err(format!("the hello names an incomplete peer: {identity:?}"));
                }
            }
            (true, other) => {
                return Err(format!(
                    "a session opens with a hello, got frame kind {}",
                    other.kind()
                ));
            }
            (false, Frame::Data { ipc, .. }) => {
                let mut buf = ipc;
                while !buf.is_empty() {
                    match decoder.decode(&mut buf) {
                        Ok(Some(batch)) => batches.push(batch),
                        Ok(None) => break,
                        Err(e) => return Err(format!("decode saci ipc: {e}")),
                    }
                }
            }
            (false, other) => {
                return Err(format!(
                    "a session carries data frames, got frame kind {}",
                    other.kind()
                ));
            }
        }
        first = false;
    }
    Ok(batches)
}

/// Decode a stream of length-prefixed frames into one batch per flush window.
fn decode_frames(format: Format, row: RowKind, bytes: &[u8]) -> Result<Vec<RecordBatch>, String> {
    let codec = format.codec().ok_or("Format::None decodes no frame")?;
    let mut decoder = codec
        .open_message_decoder(row.schema())
        .map_err(|e| format!("open_message_decoder: {e}"))?;
    let mut at = 0usize;
    let mut pushed = 0usize;
    while at + 4 <= bytes.len() {
        let len =
            u32::from_be_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]]) as usize;
        at += 4;
        if at + len > bytes.len() {
            return Err(format!(
                "truncated frame: wanted {len} bytes, {} left",
                bytes.len() - at
            ));
        }
        decoder
            .push(&bytes[at..at + len])
            .map_err(|e| format!("push: {e}"))?;
        at += len;
        pushed += 1;
    }
    if pushed == 0 {
        return Ok(Vec::new());
    }
    Ok(decoder
        .flush()
        .map_err(|e| format!("flush: {e}"))?
        .into_iter()
        .collect())
}

/// Decode one collected datagram per item into one batch per datagram.
///
/// A `udp` sink writes one message per datagram, so each one is pushed and
/// flushed on its own: there is no prefix to walk and no window spanning two
/// datagrams.
fn decode_datagrams(
    format: Format,
    row: RowKind,
    datagrams: &[Vec<u8>],
) -> Result<Vec<RecordBatch>, String> {
    let codec = format.codec().ok_or("Format::None decodes no datagram")?;
    let mut decoder = codec
        .open_message_decoder(row.schema())
        .map_err(|e| format!("open_message_decoder: {e}"))?;
    let mut batches = Vec::new();
    for datagram in datagrams {
        decoder.push(datagram).map_err(|e| format!("push: {e}"))?;
        if let Some(batch) = decoder.flush().map_err(|e| format!("flush: {e}"))? {
            batches.push(batch);
        }
    }
    Ok(batches)
}

// ── Local probe servers ──────────────────────────────────────────────────────

/// A hand-rolled HTTP endpoint on an OS-assigned port.
///
/// It answers every request with `body` and records every request body. The
/// listener is non-blocking and polled, so a case whose sink never posted still
/// shuts the probe down, and each accepted connection is served on its own
/// thread: an abandoned connection then times out on its own instead of
/// blocking the requests queued behind it. Each handler reserves its slot at
/// accept time, so `finish` reports bodies in arrival order however the
/// handlers interleave.
struct HttpProbe {
    url: String,
    captured: Arc<Mutex<Vec<Option<Vec<u8>>>>>,
    handlers: Arc<Mutex<Vec<std::thread::JoinHandle<()>>>>,
    stop: Arc<AtomicBool>,
    acceptor: Option<std::thread::JoinHandle<()>>,
}

impl HttpProbe {
    fn spawn(body: Vec<u8>, tls: &Arc<MatrixTls>) -> Result<Self, String> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
        let url = format!(
            "https://{}/matrix",
            listener.local_addr().map_err(|e| e.to_string())?
        );
        listener.set_nonblocking(true).map_err(|e| e.to_string())?;

        let captured: Arc<Mutex<Vec<Option<Vec<u8>>>>> = Arc::new(Mutex::new(Vec::new()));
        let handlers: Arc<Mutex<Vec<std::thread::JoinHandle<()>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let acceptor = {
            let captured = Arc::clone(&captured);
            let handlers = Arc::clone(&handlers);
            let stop = Arc::clone(&stop);
            let body = Arc::new(body);
            let server_config = Arc::clone(&tls.server_config);
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            if stream.set_nonblocking(false).is_err() {
                                continue;
                            }
                            let slot = {
                                let mut guard = lock(&captured);
                                guard.push(None);
                                guard.len() - 1
                            };
                            let captured = Arc::clone(&captured);
                            let body = Arc::clone(&body);
                            let server_config = Arc::clone(&server_config);
                            let handler = std::thread::spawn(move || {
                                if let Some(request) = exchange(stream, &body, server_config) {
                                    lock(&captured)[slot] = Some(request);
                                }
                            });
                            lock(&handlers).push(handler);
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => break,
                    }
                }
            })
        };
        Ok(Self {
            url,
            captured,
            handlers,
            stop,
            acceptor: Some(acceptor),
        })
    }

    /// Stop serving and take every captured request body, in arrival order.
    fn finish(mut self) -> Vec<Vec<u8>> {
        self.shutdown();
        std::mem::take(&mut *lock(&self.captured))
            .into_iter()
            .flatten()
            .collect()
    }

    fn shutdown(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(acceptor) = self.acceptor.take() {
            let _ = acceptor.join();
        }
        for handler in std::mem::take(&mut *lock(&self.handlers)) {
            let _ = handler.join();
        }
    }
}

/// Lock through a poisoned mutex: a panicking request handler must not make the
/// rest of the probe unreadable.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Drop for HttpProbe {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// A stand-in `saci` source over mTLS: it accepts every session and keeps the bytes.
struct SaciProbe {
    addr: std::net::SocketAddr,
    captured: Arc<Mutex<Vec<Option<Vec<u8>>>>>,
    handlers: Arc<Mutex<Vec<std::thread::JoinHandle<()>>>>,
    stop: Arc<AtomicBool>,
    acceptor: Option<std::thread::JoinHandle<()>>,
}

impl SaciProbe {
    fn spawn(tls: &Arc<MatrixTls>) -> Result<Self, String> {
        Self::spawn_tls(tls, true)
    }

    fn spawn_tls(tls: &Arc<MatrixTls>, send_peer_accept: bool) -> Result<Self, String> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
        let addr = listener.local_addr().map_err(|e| e.to_string())?;
        listener.set_nonblocking(true).map_err(|e| e.to_string())?;

        let captured: Arc<Mutex<Vec<Option<Vec<u8>>>>> = Arc::new(Mutex::new(Vec::new()));
        let handlers: Arc<Mutex<Vec<std::thread::JoinHandle<()>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let acceptor = {
            let captured = Arc::clone(&captured);
            let handlers = Arc::clone(&handlers);
            let stop = Arc::clone(&stop);
            let server_config = Arc::clone(&tls.server_config);
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            if stream.set_nonblocking(false).is_err() {
                                continue;
                            }
                            let slot = {
                                let mut guard = lock(&captured);
                                guard.push(None);
                                guard.len() - 1
                            };
                            let captured = Arc::clone(&captured);
                            let stop = Arc::clone(&stop);
                            let server_config = Arc::clone(&server_config);
                            let handler = std::thread::spawn(move || {
                                if let Some(session) =
                                    accept_session(stream, &stop, server_config, send_peer_accept)
                                {
                                    lock(&captured)[slot] = Some(session);
                                }
                            });
                            lock(&handlers).push(handler);
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => break,
                    }
                }
            })
        };
        Ok(Self {
            addr,
            captured,
            handlers,
            stop,
            acceptor: Some(acceptor),
        })
    }

    /// Stop serving and take every session's bytes, in arrival order.
    fn finish(mut self) -> Vec<Vec<u8>> {
        self.shutdown();
        std::mem::take(&mut *lock(&self.captured))
            .into_iter()
            .flatten()
            .collect()
    }

    fn shutdown(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(acceptor) = self.acceptor.take() {
            let _ = acceptor.join();
        }
        for handler in std::mem::take(&mut *lock(&self.handlers)) {
            let _ = handler.join();
        }
    }
}

impl Drop for SaciProbe {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Accept one mTLS `peer` or raw `tcp` session, then read it until the sink closes or the
/// probe is asked to stop.
fn accept_session(
    mut stream: std::net::TcpStream,
    stop: &AtomicBool,
    server_config: Arc<rustls::ServerConfig>,
    send_peer_accept: bool,
) -> Option<Vec<u8>> {
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    let mut conn = rustls::ServerConnection::new(server_config).ok()?;
    while conn.is_handshaking() {
        while conn.wants_write() {
            if conn.write_tls(&mut stream).is_err() {
                return None;
            }
        }
        if conn.wants_read() {
            let read = conn.read_tls(&mut stream).ok()?;
            if read == 0 {
                return None;
            }
            conn.process_new_packets().ok()?;
        }
    }
    if send_peer_accept {
        let mut accept = Vec::new();
        saci::connector::peer::wire::encode_frame(
            &mut accept,
            &saci::connector::peer::wire::Frame::Accept,
        )
        .ok()?;
        let mut tls_stream = rustls::Stream::new(&mut conn, &mut stream);
        tls_stream.write_all(&accept).ok()?;
        tls_stream.flush().ok()?;
    }

    let _ = stream.set_read_timeout(Some(Duration::from_millis(250)));
    let mut session = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        loop {
            match conn.reader().read(&mut chunk) {
                // Clean TLS close_notify with all plaintext drained.
                Ok(0) => return Some(session),
                Ok(read) => session.extend_from_slice(&chunk[..read]),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(_) => return Some(session),
            }
        }
        match conn.read_tls(&mut stream) {
            Ok(0) => return Some(session),
            Ok(_) => {
                if conn.process_new_packets().is_err() {
                    return Some(session);
                }
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                if stop.load(Ordering::Relaxed) {
                    return Some(session);
                }
            }
            // A reset costs the bytes already read nothing: they were
            // delivered, which is what this probe is here to observe.
            Err(_) => return Some(session),
        }
    }
}

/// Read one HTTPS mTLS request, answer with `body`, and return the request body.
///
/// `connection: close` keeps one accept per request: the client cannot pool a
/// socket the server said it would close.
fn exchange(
    mut stream: std::net::TcpStream,
    body: &[u8],
    server_config: Arc<rustls::ServerConfig>,
) -> Option<Vec<u8>> {
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    let mut conn = rustls::ServerConnection::new(server_config).ok()?;
    conn.complete_io(&mut stream).ok()?;
    let mut tls_stream = rustls::StreamOwned::new(conn, stream);

    let mut buffered = Vec::new();
    let mut chunk = [0u8; 4096];
    let head_end = loop {
        if let Some(at) = buffered.windows(4).position(|w| w == b"\r\n\r\n") {
            break at + 4;
        }
        let read = tls_stream.read(&mut chunk).ok()?;
        if read == 0 {
            break buffered.len();
        }
        buffered.extend_from_slice(&chunk[..read]);
    };

    let head = String::from_utf8_lossy(&buffered[..head_end]);
    let length: usize = head
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.trim().parse().ok())
        .unwrap_or(0);

    let mut request = buffered[head_end..].to_vec();
    while request.len() < length {
        let read = tls_stream.read(&mut chunk).ok()?;
        if read == 0 {
            break;
        }
        request.extend_from_slice(&chunk[..read]);
    }

    let response = format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    tls_stream.write_all(response.as_bytes()).ok()?;
    tls_stream.write_all(body).ok()?;
    tls_stream.conn.send_close_notify();
    let _ = tls_stream.flush();
    Some(request)
}

/// The first port of the range [`claim_port`] hands out from.
pub const PORT_RANGE_START: u16 = 20_000;
/// The first port past that range: where Windows and macOS start their
/// default ephemeral range.
pub const PORT_RANGE_END: u16 = 49_152;
/// Ports in one block, the unit a nextest slot owns.
pub const PORT_BLOCK: u16 = 200;
/// Slots with a block in the first round: the blocks that end below 32768,
/// where Linux starts its ephemeral range. It is also the stride between one
/// round of a slot's blocks and the next.
pub const PORT_SLOTS: u16 = (32_768 - PORT_RANGE_START) / PORT_BLOCK;

/// The first port of every block `slot` owns: one per round, [`PORT_SLOTS`]
/// blocks apart, so two slots never share a block.
pub fn slot_blocks(slot: u16) -> impl Iterator<Item = u16> {
    let blocks = (PORT_RANGE_END - PORT_RANGE_START) / PORT_BLOCK;
    (slot..blocks)
        .step_by(usize::from(PORT_SLOTS))
        .map(|block| PORT_RANGE_START + block * PORT_BLOCK)
}

/// Claim a port that no other nextest slot of the run can be handed, along
/// with the socket `claim` returns to keep it.
///
/// Whether a process may bind a port is the host's say, not a property of the
/// number. Windows reserves ranges for Hyper-V, WinNAT and Docker Desktop
/// (`netsh int ipv4 show excludedportrange protocol=tcp` lists them) and
/// refuses a bind inside one, so a slot cannot assume its block is usable. It
/// owns a block per round (`slot`, `slot + PORT_SLOTS`, and so on below
/// [`PORT_RANGE_END`]) and tries them in order, so a block the host has
/// reserved only moves the slot to the next one. Blocks of different slots
/// never coincide in any round, and nextest keeps `NEXTEST_TEST_GLOBAL_SLOT`
/// unique among the tests running at once, so concurrent slots stay disjoint.
/// A host with no reservations is served by the first round, which lies below
/// Linux's ephemeral start.
///
/// `claim` binds a port and returns the socket holding it, or `None` for a
/// port the host refuses or something else holds. The caller keeps the socket.
/// A probe dropped at once leaves the port free until the factory binds it,
/// and a case spends seconds on containers before that, long enough for an
/// outgoing connection to take it: a host may start its ephemeral range at
/// 1024, so those connections draw ports from these blocks. A held port is
/// not claimed again either, so the cases of one slice, all pending together,
/// each get their own. `start` is where in a block the search begins, so
/// consecutive claims walk the block.
pub fn claim_port<H>(
    slot: u16,
    start: u16,
    mut claim: impl FnMut(u16) -> Option<H>,
) -> Result<(u16, H), String> {
    if slot >= PORT_SLOTS {
        return Err(format!(
            "nextest slot {slot} has no port block: run with at most {PORT_SLOTS} test threads"
        ));
    }
    let first = start % PORT_BLOCK;
    for base in slot_blocks(slot) {
        for step in 0..PORT_BLOCK {
            let port = base + (first + step) % PORT_BLOCK;
            if let Some(held) = claim(port) {
                return Ok((port, held));
            }
        }
    }
    Err(format!(
        "no port to claim in the {} blocks of {PORT_BLOCK} ports nextest slot {slot} owns from \
         {PORT_RANGE_START}: the host refuses or holds every one",
        slot_blocks(slot).count()
    ))
}

/// The nextest slot this process runs in, `0` outside nextest.
fn port_slot() -> u16 {
    std::env::var("NEXTEST_TEST_GLOBAL_SLOT")
        .ok()
        .and_then(|slot| slot.parse().ok())
        .unwrap_or(0)
}

/// Where the next claim of this process starts in its block. It is seeded
/// from the process id, so the next test of a slot starts away from the ports
/// its predecessor just closed, and moves on by one per claim.
fn next_start() -> u16 {
    static NEXT: LazyLock<AtomicU16> = LazyLock::new(|| {
        let seed = std::process::id() % u32::from(PORT_BLOCK);
        AtomicU16::new(u16::try_from(seed).expect("a remainder below PORT_BLOCK fits a u16"))
    });
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// The listening ports a case has claimed and not yet handed to a factory.
///
/// A listening source's `bind` names its port in the config, so the port has
/// to be known before the factory binds it, and a case spends seconds on
/// containers in between. Each claim stays bound here, so nothing else takes
/// the port in that time. [`PortHolds::release`] frees them all just before the
/// service is built, which leaves the factory's own bind only the time the
/// build itself takes.
#[derive(Default)]
pub struct PortHolds {
    tcp: Vec<std::net::TcpListener>,
    udp: Vec<std::net::UdpSocket>,
}

impl PortHolds {
    /// A `127.0.0.1:port` for a listening source's `bind` (`tcp`, `saci`,
    /// `http-push`, `opentelemetry`), probed and held on a stream socket.
    pub fn tcp(&mut self) -> Result<String, String> {
        let (port, listener) = claim_port(port_slot(), next_start(), |port| {
            std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)).ok()
        })?;
        self.tcp.push(listener);
        Ok(format!("127.0.0.1:{port}"))
    }

    /// A `127.0.0.1:port` for a `udp` source's `bind`, probed and held on a
    /// datagram socket: the host's reservations and the ports in use differ
    /// between the two protocols.
    pub fn udp(&mut self) -> Result<String, String> {
        let (port, socket) = claim_port(port_slot(), next_start(), |port| {
            std::net::UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, port)).ok()
        })?;
        self.udp.push(socket);
        Ok(format!("127.0.0.1:{port}"))
    }

    /// Free every held port, for the factories to bind.
    pub fn release(&mut self) {
        self.tcp.clear();
        self.udp.clear();
    }
}

// ── Source and sink assembly ─────────────────────────────────────────────────

/// A prepared source: the KDL it declares plus everything that has to outlive
/// the run.
struct SourceSide {
    kdl: String,
    /// A whole extra `workflow` block the config must carry, used to declare
    /// the paired half of a channel. `ServiceConfig::validate` requires every
    /// channel name to pair one `ChannelSink` with one `ChannelSource` across
    /// the whole config, so a harness-held half is not an option.
    paired: Option<String>,
    /// `(bind address, frame bytes)` a `tcp` source is fed once the runner is
    /// listening.
    tcp: Option<(String, Vec<Vec<u8>>)>,
    /// `(bind address, datagram bytes)` a `udp` source is fed once the runner
    /// is receiving. Kept apart from `tcp` because a datagram needs no
    /// connection and no length prefix.
    udp: Option<(String, Vec<Vec<u8>>)>,
    /// `(url, document bytes)` an `http-push` source is fed once the runner
    /// is serving. Kept apart from `tcp` because the driver is an HTTP client
    /// rather than a socket, and one document is one request.
    http_push: Option<(String, Vec<Vec<u8>>)>,
    /// `(url, body bytes)` an `OtlpMetricsSource` is fed once the
    /// runner is serving. Kept apart from `http_push` because the body is an
    /// OTLP request rather than a document in one of the byte formats, and
    /// the listener answers it `200` rather than `202`.
    otlp: Option<(String, Vec<Vec<u8>>)>,
    /// How to build this source again outside the service, so a run-time
    /// refusal can be asserted on its own message. `WorkflowStats` counts
    /// non-fatal errors without keeping their text, so the runner alone can
    /// only say that something failed.
    probe: Option<SourceProbe>,
    _probe: Option<HttpProbe>,
    _dir: Option<tempfile::TempDir>,
    /// The ports the `bind` addresses above name, held until the factories
    /// bind them (see [`PortHolds`]).
    holds: PortHolds,
}

/// A second, direct build of a source, used to name the refusal the runner
/// only counts.
enum SourceProbe {
    Http {
        url: String,
        format: Format,
        schema: Arc<Schema>,
        tls: Arc<MatrixTls>,
    },
    S3 {
        connection: Box<saci::connector::s3::ConnectionConfig>,
        prefix: String,
        format: Format,
        schema: Arc<Schema>,
        schema_from: saci::connector::SchemaFrom,
    },
    /// The one probe that is fed rather than read: an `HttpListenSource` reaches
    /// no EOF, so the refusal is taken from the one `next_batch` that the
    /// posted document answers.
    HttpPush {
        document: Vec<u8>,
        format: Format,
        schema: Arc<Schema>,
        tls: Arc<MatrixTls>,
    },
}

impl SourceProbe {
    /// The error the connector itself reports for this source, or `Err` when
    /// it reports none.
    async fn refusal(self) -> Result<String, String> {
        let source: Box<dyn Source> = match self {
            Self::Http {
                url,
                format,
                schema,
                tls,
            } => Box::new(
                saci::connector::http::HttpSource::new(
                    saci::connector::http::HttpSourceConfig {
                        client: saci::connector::http::HttpClientConfig {
                            timeout: Duration::from_secs(15),
                            tls: saci::connector::http::TlsFiles {
                                ca_file: Some(tls.ca_file.clone()),
                                cert_file: Some(tls.cli_cert_file.clone()),
                                key_file: Some(tls.cli_key_file.clone()),
                            },
                            ..Default::default()
                        },
                        schema_from: saci::connector::SchemaFrom::Payload,
                        ..saci::connector::http::HttpSourceConfig::new(url)
                    },
                    Some(schema),
                    format
                        .codec()
                        .ok_or("a probed source always names a format")?,
                )
                .map_err(|e| format!("probe source: {e}"))?,
            ),
            Self::S3 {
                connection,
                prefix,
                format,
                schema,
                schema_from,
            } => Box::new(
                saci::connector::s3::S3Source::new(
                    saci::connector::s3::S3SourceConfig {
                        connection: *connection,
                        prefix,
                        schema_from,
                        ..Default::default()
                    },
                    schema,
                    format
                        .codec()
                        .ok_or("a probed source always names a format")?,
                )
                .map_err(|e| format!("probe source: {e}"))?,
            ),
            Self::HttpPush {
                document,
                format,
                schema,
                tls,
            } => {
                return push_refusal(
                    document,
                    format
                        .codec()
                        .ok_or("a probed source always names a format")?,
                    schema,
                    tls,
                )
                .await;
            }
        };
        match drain(source).await {
            Err(message) => Ok(message),
            Ok(batches) => Err(format!(
                "the connector refused nothing: it drained {} batch(es)",
                batches.len()
            )),
        }
    }
}

/// Post `document` at a fresh mTLS `HttpListenSource` and return the refusal
/// its one `next_batch` reports.
async fn push_refusal(
    document: Vec<u8>,
    codec: Arc<dyn Codec>,
    schema: Arc<Schema>,
    tls: Arc<MatrixTls>,
) -> Result<String, String> {
    let mut source = saci::connector::http::HttpListenSource::new(
        saci::connector::http::HttpListenConfig {
            schema_from: saci::connector::SchemaFrom::Payload,
            path: "/matrix".to_string(),
            tls: Some(saci::tls::ServerTlsConfig {
                cert_file: tls.srv_cert_file.clone(),
                key_file: tls.srv_key_file.clone(),
                client_ca_file: Some(tls.ca_file.clone()),
            }),
            ..saci::connector::http::HttpListenConfig::new("127.0.0.1:0")
        },
        schema,
        codec,
    )
    .map_err(|e| format!("probe source: {e}"))?;
    let url = format!("https://{}/matrix", source.local_addr());
    let http_client = tls.http_client.clone();
    let post = tokio::spawn(async move {
        http_client
            .post(url)
            .body(document)
            .timeout(Duration::from_secs(15))
            .send()
            .await
    });

    let answered = tokio::time::timeout(Duration::from_secs(30), source.next_batch()).await;
    post.abort();
    match answered {
        Ok(Err(e)) => Ok(e.to_string()),
        Ok(Ok(Some(batch))) => Err(format!(
            "the connector refused nothing: it queued a batch of {} row(s)",
            batch.num_rows()
        )),
        Ok(Ok(None)) => Err("the listen source reported EOF, which it never does".to_string()),
        Err(_) => Err("the listen source answered neither a batch nor an error".to_string()),
    }
}

/// A prepared sink: the KDL it declares plus how to read its rows back.
struct SinkSide {
    kdl: String,
    /// The paired `ChannelSource` workflow, for the same reason as
    /// [`SourceSide::paired`].
    paired: Option<String>,
    readback: Readback,
}

/// Where a sink's rows are read back from.
enum Readback {
    File {
        path: PathBuf,
        format: Format,
        _dir: tempfile::TempDir,
    },
    Redb {
        dir: PathBuf,
        format: Format,
        _dir: tempfile::TempDir,
    },
    Http {
        probe: HttpProbe,
        format: Format,
    },
    Tcp {
        probe: SaciProbe,
        format: Format,
    },
    /// A `udp` sink sends to a collector socket the harness holds; the
    /// datagrams are already in its receive buffer when the run ends.
    Udp {
        socket: tokio::net::UdpSocket,
        format: Format,
    },
    /// A `saci` sink dials a stand-in peer that accepts every session and
    /// keeps the bytes; the frames are walked back on `finish`.
    Saci {
        probe: SaciProbe,
    },
    Kafka {
        brokers: String,
        topic: String,
        format: Format,
    },
    Nats {
        url: String,
        stream: String,
        format: Format,
        tls: TlsClientPaths,
    },
    Postgres {
        dsn: String,
        table: String,
        tls: TlsClientPaths,
    },
    Mariadb {
        dsn: String,
        table: String,
        tls: TlsClientPaths,
    },
    Turso {
        path: PathBuf,
        table: String,
        _dir: tempfile::TempDir,
    },
    S3 {
        connection: Box<saci::connector::s3::ConnectionConfig>,
        prefix: String,
        format: Format,
    },
    Clickhouse {
        url: String,
        table: String,
    },
    /// An `OtlpMetricsSink` posts its batches at a stand-in
    /// collector, which answers `200` and keeps every body.
    Otlp {
        probe: HttpProbe,
        connector: Connector,
    },
}

/// The endpoint a build-refused case dials for a MariaDB or MySQL node.
const PLACEHOLDER_MYSQL_DSN: &str = "mysql://root:saci@127.0.0.1:1/saci";

/// The endpoint a config names: the live container's, or an unreachable
/// placeholder for a case that is refused before anything connects.
struct Endpoints {
    brokers: String,
    nats_url: String,
    nats_tls: TlsClientPaths,
    dsn: String,
    pg_tls: TlsClientPaths,
    mariadb_dsn: String,
    mysql_dsn: String,
    mariadb_tls: TlsClientPaths,
    clickhouse_url: String,
    s3: saci::connector::s3::ConnectionConfig,
    local_tls: Arc<MatrixTls>,
}

impl Endpoints {
    fn resolve(resources: &Resources, live: bool) -> Self {
        let kafka = if live { resources.kafka() } else { None };
        let nats = if live { resources.nats() } else { None };
        let postgres = if live { resources.postgres() } else { None };
        let mariadb = if live { resources.mariadb() } else { None };
        let s3 = if live { resources.s3() } else { None };
        let clickhouse = if live { resources.clickhouse() } else { None };
        let fallback_tls = resources.local_tls.client_paths();
        Self {
            brokers: kafka.map_or_else(|| "127.0.0.1:1".to_string(), |k| k.brokers.clone()),
            nats_url: nats.map_or_else(|| "tls://127.0.0.1:1".to_string(), |n| n.url.clone()),
            nats_tls: nats.map_or_else(|| fallback_tls.clone(), |n| n.tls.clone()),
            dsn: postgres.map_or_else(
                || "postgres://postgres:saci@127.0.0.1:1/postgres".to_string(),
                |p| p.dsn.clone(),
            ),
            pg_tls: postgres.map_or_else(|| fallback_tls.clone(), |p| p.tls.clone()),
            mariadb_dsn: mariadb.map_or_else(
                || PLACEHOLDER_MYSQL_DSN.to_string(),
                |m| m.mariadb_dsn.clone(),
            ),
            mysql_dsn: mariadb.map_or_else(
                || PLACEHOLDER_MYSQL_DSN.to_string(),
                |m| m.mysql_dsn.clone(),
            ),
            mariadb_tls: mariadb.map_or_else(|| fallback_tls, |m| m.tls.clone()),
            clickhouse_url: clickhouse
                .map_or_else(|| "http://127.0.0.1:1".to_string(), |c| c.url.clone()),
            s3: s3.map_or_else(
                || saci::connector::s3::ConnectionConfig {
                    bucket: "saci-matrix-placeholder".to_string(),
                    endpoint: Some("http://127.0.0.1:1".to_string()),
                    access_key_id: Some("key".to_string()),
                    secret_access_key: Some("secret".to_string()),
                    allow_http: true,
                    ..Default::default()
                },
                |s| s.connection.clone(),
            ),
            local_tls: Arc::clone(&resources.local_tls),
        }
    }
}

/// Open a PostgreSQL mTLS client whose connection task lives as long as the client.
async fn pg_client(dsn: &str, tls: &TlsClientPaths) -> Result<tokio_postgres::Client, String> {
    let connector = tls.pg_tls()?;
    let (client, connection) = tokio_postgres::connect(dsn, connector)
        .await
        .map_err(|e| format!("postgres connect: {e}"))?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

/// Open a MariaDB or MySQL TLS connection for seeding and reading back fixtures.
async fn mysql_conn(dsn: &str, tls: &TlsClientPaths) -> Result<mysql_async::Conn, String> {
    let ssl_opts = tls.mysql_ssl_opts()?;
    let opts = mysql_async::OptsBuilder::from_opts(
        mysql_async::Opts::from_url(dsn).map_err(|e| format!("mariadb dsn: {e}"))?,
    )
    .ssl_opts(ssl_opts);
    mysql_async::Conn::new(opts)
        .await
        .map_err(|e| format!("mariadb connect: {e}"))
}

fn s3_connection_kdl(connection: &saci::connector::s3::ConnectionConfig, indent: &str) -> String {
    format!(
        "{indent}connection {{\n\
         {indent}    bucket \"{}\"\n\
         {indent}    endpoint \"{}\"\n\
         {indent}    access_key_id \"{}\"\n\
         {indent}    secret_access_key \"{}\"\n\
         {indent}    allow_http #true\n\
         {indent}}}",
        connection.bucket,
        connection.endpoint.as_deref().unwrap_or(""),
        connection.access_key_id.as_deref().unwrap_or(""),
        connection.secret_access_key.as_deref().unwrap_or(""),
    )
}

fn nats_connection_kdl(servers: &str, tls: &TlsClientPaths, indent: &str) -> String {
    format!(
        "{indent}connection {{\n\
         {indent}    servers \"{servers}\"\n\
         {indent}    tls {{\n\
         {indent}        require #true\n\
         {indent}        root_certificates \"{}\"\n\
         {indent}        client_certificate \"{}\"\n\
         {indent}        client_key \"{}\"\n\
         {indent}    }}\n\
         {indent}}}",
        kdl_path(&tls.ca_file),
        kdl_path(&tls.client_cert_file),
        kdl_path(&tls.client_key_file),
    )
}

fn pg_connection_kdl(dsn: &str, tls: &TlsClientPaths, indent: &str) -> String {
    format!(
        "{indent}connection {{\n\
         {indent}    dsn \"{dsn}\"\n\
         {indent}    sslmode \"require\"\n\
         {indent}    sslrootcert \"{}\"\n\
         {indent}    sslcert \"{}\"\n\
         {indent}    sslkey \"{}\"\n\
         {indent}}}",
        kdl_path(&tls.ca_file),
        kdl_path(&tls.client_cert_file),
        kdl_path(&tls.client_key_file),
    )
}

fn mariadb_connection_kdl(dsn: &str, tls: &TlsClientPaths, indent: &str) -> String {
    format!(
        "{indent}connection {{\n\
         {indent}    dsn \"{dsn}\"\n\
         {indent}    ssl_mode \"verify_identity\"\n\
         {indent}    ssl_ca \"{}\"\n\
         {indent}}}",
        kdl_path(&tls.ca_file),
    )
}

fn turso_connection_kdl(path: &Path, indent: &str) -> String {
    format!(
        "{indent}connection path=\"{}\" {{\n\
         {indent}    encryption cipher=\"aes256gcm\" hexkey=\"{TURSO_HEXKEY}\"\n\
         {indent}}}",
        kdl_path(path),
    )
}

/// Open a raw encrypted Turso connection to `path`.
async fn turso_client(path: &std::path::Path) -> Result<turso::Connection, String> {
    let db = turso::Builder::new_local(path.to_str().ok_or("non-utf8 turso path")?)
        .experimental_encryption(true)
        .with_encryption(turso::EncryptionOpts {
            cipher: "aes256gcm".to_string(),
            hexkey: TURSO_HEXKEY.to_string(),
        })
        .build()
        .await
        .map_err(|e| format!("turso open: {e}"))?;
    db.connect().map_err(|e| format!("turso connect: {e}"))
}

/// Read one integer column of a Turso row.
fn turso_i64(row: &turso::Row, idx: usize) -> Result<i64, String> {
    match row.get_value(idx).map_err(|e| e.to_string())? {
        turso::Value::Integer(i) => Ok(i),
        other => Err(format!(
            "turso readback column {idx}: expected an integer, got {other:?}"
        )),
    }
}

/// Read one real column of a Turso row.
fn turso_f64(row: &turso::Row, idx: usize) -> Result<f64, String> {
    match row.get_value(idx).map_err(|e| e.to_string())? {
        turso::Value::Real(f) => Ok(f),
        turso::Value::Integer(i) => Ok(i as f64),
        other => Err(format!(
            "turso readback column {idx}: expected a real, got {other:?}"
        )),
    }
}

/// Read one text column of a Turso row.
fn turso_text(row: &turso::Row, idx: usize) -> Result<String, String> {
    match row.get_value(idx).map_err(|e| e.to_string())? {
        turso::Value::Text(text) => Ok(text),
        other => Err(format!(
            "turso readback column {idx}: expected text, got {other:?}"
        )),
    }
}

/// Build the source node and seed whatever it will read.
///
/// Local seeding is unconditional: `FileSource::new` reads the format's
/// header while the factory builds, so even a case refused at build time needs
/// a well-formed file. `live` is false for a case refused at build, and gates
/// only the seeding that would touch a container.
///
/// `index` is this source's position among the sources of one workflow; it
/// offsets the seeded ids by [`SOURCE_ID_STRIDE`] so a sink's rows name which
/// source delivered them.
async fn prepare_source(
    case: Case,
    endpoints: &Endpoints,
    live: bool,
    index: usize,
) -> Result<SourceSide, String> {
    let row = case.row();
    let component = row.component();
    let batch = row.input(index);
    let format = case.format;
    let codec_key = format
        .key()
        .map(|_| " codec=\"fmt\"".to_string())
        .unwrap_or_default();
    let fields = row.fields_kdl("            ");
    // A source cannot be seeded in a format it could not read: those cases are
    // refused, so the transport is left empty and the refusal is what the case
    // observes.
    let seedable = format.fits(case.source);
    let seed_bytes = if seedable && case.source.surface() == Surface::Stream {
        encode_document(format, &batch)?
    } else {
        Vec::new()
    };
    let mut side = SourceSide {
        kdl: String::new(),
        paired: None,
        tcp: None,
        udp: None,
        http_push: None,
        otlp: None,
        probe: None,
        _probe: None,
        _dir: None,
        holds: PortHolds::default(),
    };

    match case.source {
        Connector::Channel => {
            // The paired `ChannelSink` has to be declared in the same config,
            // so a second workflow feeds the channel from an ndjson file. Its
            // sink dropping when that workflow finishes is what makes this
            // source see EOF.
            let name = unique("chan");
            let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
            let path = dir.path().join("feed.ndjson");
            std::fs::write(&path, encode_document(Format::Ndjson, &batch)?)
                .map_err(|e| format!("channel feed seed: {e}"))?;
            let feed = unique("feed");
            side.paired = Some(format!(
                "workflow \"{feed}\" {{\n\
                 \x20   codec \"{feed}_fmt\" format=\"ndjson\" {{\n        encryption enabled=#true\n    }}\n\n\
                 \x20   source \"{feed}_in\" connector=\"file\" component=\"{component}\" codec=\"{feed}_fmt\" {{\n\
                 \x20       config {{\n            path \"{}\"\n{fields}\n        }}\n    }}\n\n\
                 \x20   sink \"{feed}_out\" connector=\"channel\" component=\"{component}\" {{\n\
                 \x20       config name=\"{name}\" buffer=8 {{\n{fields}\n        }}\n    }}\n\n\
                 \x20   link from=\"{feed}_in\" to=\"{feed}_out\"\n}}",
                kdl_path(&path)
            ));
            side.kdl = format!(
                "    source \"in\" connector=\"channel\" component=\"{component}\" {{\n\
                 \x20       config name=\"{name}\" buffer=8 {{\n{fields}\n        }}\n    }}"
            );
            side._dir = Some(dir);
        }
        Connector::File => {
            let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
            let path = dir.path().join("source.dat");
            std::fs::write(&path, seed_bytes).map_err(|e| format!("file seed: {e}"))?;
            // `arrow-ipc`, `avro` and `parquet` read the schema the file
            // carries, which is then the one the link check sees.
            let declared = if format.carries_its_own_schema() {
                String::new()
            } else {
                format!("\n{fields}")
            };
            side.kdl = format!(
                "    source \"in\" connector=\"file\" component=\"{component}\"{codec_key} {{\n\
                 \x20       config {{\n            path \"{}\"{declared}\n        }}\n    }}",
                kdl_path(&path)
            );
            side._dir = Some(dir);
        }
        Connector::Redb => {
            let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
            seed_redb(dir.path(), &seed_bytes)?;
            // `RedbSource` requires `field` entries and hands them to the format
            // as a projection target, whatever the format, so every `redb`
            // case declares one.
            side.kdl = format!(
                "    source \"in\" connector=\"redb\" component=\"{component}\"{codec_key} {{\n\
                 \x20       config {{\n            directory \"{}\"\n{fields}\n        }}\n    }}",
                kdl_path(dir.path())
            );
            side._dir = Some(dir);
        }
        Connector::Http => {
            let body = seed_bytes;
            let probe = HttpProbe::spawn(body, &endpoints.local_tls)?;
            // `schema_from "payload"` reads a self-describing format under the
            // schema the body carries rather than projecting it onto the
            // declared one: the declared schema stays behind for the link check
            // and is cross-checked against the body's own.
            let schema_from_kdl = if format.carries_its_own_schema() {
                "\n            schema_from \"payload\""
            } else {
                ""
            };
            side.probe = format.key().map(|_| SourceProbe::Http {
                url: probe.url.clone(),
                format,
                schema: row.schema(),
                tls: Arc::clone(&endpoints.local_tls),
            });
            side.kdl = format!(
                "    source \"in\" connector=\"http\" component=\"{component}\"{codec_key} {{\n\
                 \x20       config {{\n            url \"{}\"{schema_from_kdl}\n            timeout_ms 15000\n{}\n{fields}\n        }}\n    }}",
                probe.url,
                endpoints.local_tls.client_tls_kdl("            ", false)
            );
            side._probe = Some(probe);
        }
        Connector::HttpPush => {
            let bind = side.holds.tcp()?;
            let schema_from_kdl = if format.carries_its_own_schema() {
                "\n            schema_from \"payload\""
            } else {
                ""
            };
            let documents = if seedable {
                vec![seed_bytes]
            } else {
                Vec::new()
            };
            side.probe = documents
                .first()
                .cloned()
                .map(|document| SourceProbe::HttpPush {
                    document,
                    format,
                    schema: row.schema(),
                    tls: Arc::clone(&endpoints.local_tls),
                });
            side.kdl = format!(
                "    source \"in\" connector=\"http-listen\" component=\"{component}\"{codec_key} {{\n\
                 \x20       config {{\n            bind \"{bind}\"\n            path \"/matrix\"\n            buffer 8{schema_from_kdl}\n{}\n{fields}\n        }}\n    }}",
                endpoints.local_tls.server_tls_kdl("            ")
            );
            side.http_push = Some((format!("https://{bind}/matrix"), documents));
        }
        Connector::OpenTelemetry => {
            let bind = side.holds.tcp()?;
            let bodies = if seedable {
                let request = saci::connector::otlp::schema::record_batch_to_export_request(
                    &batch, None, None,
                )
                .map_err(|e| format!("opentelemetry feed: {e}"))?;
                vec![
                    saci::connector::otlp::schema::encode(
                        saci::connector::otlp::Encoding::Protobuf,
                        &request,
                    )
                    .map_err(|e| format!("opentelemetry feed: {e}"))?,
                ]
            } else {
                Vec::new()
            };
            side.kdl = format!(
                "    source \"in\" connector=\"otlp-metrics\" component=\"{component}\" \
                 {{\n            config {{\n            bind \"{bind}\"\n            \
                 path \"/v1/metrics\"\n            buffer 8\n{}\n{fields}\n        }}\n    }}",
                endpoints.local_tls.server_tls_kdl("            ")
            );
            side.otlp = Some((format!("https://{bind}/v1/metrics"), bodies));
        }
        Connector::OtlpLogs => {
            let bind = side.holds.tcp()?;
            let bodies = if seedable {
                let request =
                    saci::connector::otlp::logs::record_batch_to_logs_request(&batch, None)
                        .map_err(|e| format!("otlp-logs feed: {e}"))?;
                vec![
                    saci::connector::otlp::logs::encode_logs(
                        saci::connector::otlp::Encoding::Protobuf,
                        &request,
                    )
                    .map_err(|e| format!("otlp-logs feed: {e}"))?,
                ]
            } else {
                Vec::new()
            };
            side.kdl = format!(
                "    source \"in\" connector=\"otlp-logs\" component=\"{component}\" \
                 {{\n            config {{\n            bind \"{bind}\"\n            \
                 path \"/v1/logs\"\n            buffer 8\n{}\n{fields}\n        }}\n    }}",
                endpoints.local_tls.server_tls_kdl("            ")
            );
            side.otlp = Some((format!("https://{bind}/v1/logs"), bodies));
        }
        Connector::OtlpTraces => {
            let bind = side.holds.tcp()?;
            let bodies = if seedable {
                let request =
                    saci::connector::otlp::traces::record_batch_to_trace_request(&batch, None)
                        .map_err(|e| format!("otlp-traces feed: {e}"))?;
                vec![
                    saci::connector::otlp::traces::encode_traces(
                        saci::connector::otlp::Encoding::Protobuf,
                        &request,
                    )
                    .map_err(|e| format!("otlp-traces feed: {e}"))?,
                ]
            } else {
                Vec::new()
            };
            side.kdl = format!(
                "    source \"in\" connector=\"otlp-traces\" component=\"{component}\" \
                 {{\n            config {{\n            bind \"{bind}\"\n            \
                 path \"/v1/traces\"\n            buffer 8\n{}\n{fields}\n        }}\n    }}",
                endpoints.local_tls.server_tls_kdl("            ")
            );
            side.otlp = Some((format!("https://{bind}/v1/traces"), bodies));
        }
        Connector::Tcp => {
            let bind = side.holds.tcp()?;
            let frames = if seedable {
                encode_frames(format, &batch)?
            } else {
                Vec::new()
            };
            side.kdl = format!(
                "    source \"in\" connector=\"tcp\" component=\"{component}\"{codec_key} {{\n\
                 \x20       config {{\n            bind \"{bind}\"\n            buffer 8\n            max_frame_bytes 1048576\n{}\n{fields}\n        }}\n    }}",
                endpoints.local_tls.server_tls_kdl("            ")
            );
            side.tcp = Some((bind, frames));
        }
        Connector::Udp => {
            let bind = side.holds.udp()?;
            let datagrams = if seedable {
                encode_datagrams(format, &batch)?
            } else {
                Vec::new()
            };
            side.kdl = format!(
                "    source \"in\" connector=\"udp\" component=\"{component}\"{codec_key} {{\n\
                 \x20       config {{\n            bind \"{bind}\"\n            buffer 8\n{fields}\n        }}\n    }}"
            );
            side.udp = Some((bind, datagrams));
        }
        Connector::Saci => {
            let bind = side.holds.tcp()?;
            let bytes = saci_hello_and_batch(&batch)?;
            side.kdl = format!(
                "    source \"in\" connector=\"peer\" component=\"{component}\" {{\n\
                 \x20       config {{\n            bind \"{bind}\"\n            buffer 8\n            max_frame_bytes 1048576\n{}\n{fields}\n        }}\n    }}",
                endpoints.local_tls.server_tls_kdl("            ")
            );
            side.tcp = Some((bind, vec![bytes]));
        }
        Connector::Kafka => {
            let topic = unique("matrix-in");
            if live && seedable {
                seed_kafka(&endpoints.brokers, &topic, format, &batch).await?;
            }
            side.kdl = format!(
                "    source \"in\" connector=\"kafka\" component=\"{component}\"{codec_key} {{\n\
                 \x20       config {{\n            brokers \"{}\"\n            topic \"{topic}\"\n\
                 \x20           group_id \"{}\"\n            stop_at_end #true\n            poll_timeout_ms 25000\n{fields}\n        }}\n    }}",
                endpoints.brokers,
                unique("matrix-group")
            );
        }
        Connector::Nats => {
            let stream = unique("MATRIX_IN").to_uppercase();
            let subject = format!("matrix.in.{}", unique("s"));
            if live && seedable {
                seed_nats(
                    &endpoints.nats_url,
                    &endpoints.nats_tls,
                    &stream,
                    &subject,
                    format,
                    &batch,
                )
                .await?;
            }
            side.kdl = format!(
                "    source \"in\" connector=\"nats\" component=\"{component}\"{codec_key} {{\n\
                 \x20       config {{\n            stop_at_end #true\n            poll_timeout_ms 20000\n{}\n\
                 \x20           mode kind=\"jetstream\" {{\n                stream \"{stream}\"\n\
                 \x20               durable_name \"{}\"\n                fetch_expires_ms 15000\n            }}\n{fields}\n        }}\n    }}",
                nats_connection_kdl(&endpoints.nats_url, &endpoints.nats_tls, "            "),
                unique("d")
            );
        }
        Connector::Postgresql => {
            let table = unique("matrix_in").to_lowercase();
            if live {
                let client = pg_client(&endpoints.dsn, &endpoints.pg_tls).await?;
                client
                    .batch_execute(&format!(
                        "CREATE TABLE {table} ({}); {}",
                        row.postgres_columns(),
                        row.postgres_seed(&table, index)
                    ))
                    .await
                    .map_err(|e| format!("postgres seed: {e}"))?;
            }
            side.kdl = format!(
                "    source \"in\" connector=\"postgresql\" component=\"{component}\" {{\n\
                 \x20       config {{\n            name \"{table}\"\n            batch_rows 100\n{}\n\
                 \x20           mode kind=\"polling\" table=\"{table}\" cursor_column=\"{}\"\n{fields}\n        }}\n    }}",
                pg_connection_kdl(&endpoints.dsn, &endpoints.pg_tls, "            "),
                row.postgres_cursor()
            );
        }
        Connector::Mariadb => {
            let table = unique("matrix_in").to_lowercase();
            if live {
                use mysql_async::prelude::Queryable;
                let mut conn = mysql_conn(&endpoints.mariadb_dsn, &endpoints.mariadb_tls).await?;
                conn.query_drop(format!("CREATE TABLE {table} ({})", row.mariadb_columns()))
                    .await
                    .map_err(|e| format!("mariadb seed table: {e}"))?;
                conn.query_drop(row.postgres_seed(&table, index))
                    .await
                    .map_err(|e| format!("mariadb seed rows: {e}"))?;
            }
            side.kdl = format!(
                "    source \"in\" connector=\"mariadb\" component=\"{component}\" {{\n\
                 \x20       config {{\n            name \"{table}\"\n            batch_rows 100\n{}\n\
                 \x20           mode kind=\"polling\" table=\"{table}\" cursor_column=\"{}\"\n{fields}\n        }}\n    }}",
                mariadb_connection_kdl(
                    &endpoints.mariadb_dsn,
                    &endpoints.mariadb_tls,
                    "            "
                ),
                row.postgres_cursor()
            );
        }
        Connector::Clickhouse => {
            let table = unique("matrix_in").to_lowercase();
            if live {
                let client = clickhouse::Client::default().with_url(&endpoints.clickhouse_url);
                client
                    .query(&format!(
                        "CREATE TABLE {table} ({}) ENGINE = MergeTree ORDER BY {}",
                        row.clickhouse_columns(),
                        row.postgres_cursor()
                    ))
                    .execute()
                    .await
                    .map_err(|e| format!("clickhouse seed table: {e}"))?;
                client
                    .query(&row.postgres_seed(&table, index))
                    .execute()
                    .await
                    .map_err(|e| format!("clickhouse seed rows: {e}"))?;
            }
            side.kdl = format!(
                "    source \"in\" connector=\"clickhouse\" component=\"{component}\" {{\n\
                 \x20       config {{\n            name \"{table}\"\n            batch_rows 100\n\
                 \x20           connection url=\"{}\"\n\
                 \x20           mode kind=\"polling\" table=\"{table}\" cursor_column=\"{}\"\n{fields}\n        }}\n    }}",
                endpoints.clickhouse_url,
                row.postgres_cursor()
            );
        }
        Connector::Turso => {
            // Embedded, so there is no container: an OS-assigned temp file
            // isolates the case exactly as a unique topic or table would.
            let dir = tempfile::tempdir().map_err(|e| format!("turso temp dir: {e}"))?;
            let path = dir.path().join("in.db");
            let table = unique("matrix_in").to_lowercase();
            if live {
                let conn = turso_client(&path).await?;
                conn.execute(
                    &format!("CREATE TABLE {table} ({})", row.postgres_columns()),
                    (),
                )
                .await
                .map_err(|e| format!("turso seed table: {e}"))?;
                conn.execute(&row.postgres_seed(&table, index), ())
                    .await
                    .map_err(|e| format!("turso seed rows: {e}"))?;
            }
            // The PostgreSQL column list and seed are portable SQL, which the
            // engine accepts type-name for type-name.
            side.kdl = format!(
                "    source \"in\" connector=\"turso\" component=\"{component}\" {{\n\
                 \x20       config {{\n            name \"{table}\"\n            batch_rows 100\n{}\n\
                 \x20           mode kind=\"polling\" table=\"{table}\" cursor_column=\"{}\"\n{fields}\n        }}\n    }}",
                turso_connection_kdl(&path, "            "),
                row.postgres_cursor()
            );
            side._dir = Some(dir);
        }
        Connector::S3 => {
            let prefix = unique("in");
            // The object is always real, and every format a case can name has
            // a stream writer to encode one with. A node carrying no
            // codec at all is refused while building, so `live` is
            // false there; an empty prefix would make a refusal
            // indistinguishable from an empty bucket.
            if live {
                seed_s3(&endpoints.s3, &prefix, format, &batch).await?;
            }
            // `schema_from "payload"` reads a self-describing format under the
            // schema the object carries rather than projecting it onto the
            // declared one: the declared schema is cross-checked against the
            // object's rather than handed to the reader.
            let (schema_from, schema_from_kdl) = if format.carries_its_own_schema() {
                (
                    saci::connector::SchemaFrom::Payload,
                    "\n            schema_from \"payload\"",
                )
            } else {
                (saci::connector::SchemaFrom::Config, "")
            };
            side.probe = format.key().map(|_| SourceProbe::S3 {
                connection: Box::new(endpoints.s3.clone()),
                prefix: prefix.clone(),
                format,
                schema: row.schema(),
                schema_from,
            });
            side.kdl = format!(
                "    source \"in\" connector=\"s3\" component=\"{component}\"{codec_key} {{\n\
                 \x20       config {{\n            prefix \"{prefix}\"{schema_from_kdl}\n{}\n{fields}\n        }}\n    }}",
                s3_connection_kdl(&endpoints.s3, "            ")
            );
        }
    }
    Ok(side)
}

/// Build the sink node and whatever reads its rows back.
///
/// `read_back` is false for a case refused at build time, which needs no
/// readback and must not create a table on a container that may be absent.
async fn prepare_sink(
    case: Case,
    endpoints: &Endpoints,
    read_back: bool,
) -> Result<SinkSide, String> {
    let row = case.row();
    let component = row.component();
    let format = case.format;
    let codec_key = format
        .key()
        .map(|_| " codec=\"fmt\"".to_string())
        .unwrap_or_default();
    let fields = row.fields_kdl("            ");
    let mut paired = None;

    let (kdl, readback) = match case.sink {
        Connector::Channel => {
            // The paired `ChannelSource` has to be declared in the same
            // config, so a second workflow drains the channel into an ndjson
            // file, which is what the rows are read back out of.
            let name = unique("chan");
            let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
            let path = dir.path().join("drain.ndjson");
            let drain = unique("drain");
            paired = Some(format!(
                "workflow \"{drain}\" {{\n\
                 \x20   codec \"{drain}_fmt\" format=\"ndjson\" {{\n        encryption enabled=#true\n    }}\n\n\
                 \x20   source \"{drain}_in\" connector=\"channel\" component=\"{component}\" {{\n\
                 \x20       config name=\"{name}\" buffer=8 {{\n{fields}\n        }}\n    }}\n\n\
                 \x20   sink \"{drain}_out\" connector=\"file\" component=\"{component}\" codec=\"{drain}_fmt\" {{\n\
                 \x20       config {{\n            path \"{}\"\n            truncate #true\n{fields}\n        }}\n    }}\n\n\
                 \x20   link from=\"{drain}_in\" to=\"{drain}_out\"\n}}",
                kdl_path(&path)
            ));
            (
                format!(
                    "    sink \"out\" connector=\"channel\" component=\"{component}\" {{\n\
                     \x20       config name=\"{name}\" buffer=8 {{\n{fields}\n        }}\n    }}"
                ),
                Readback::File {
                    path,
                    format: Format::Ndjson,
                    _dir: dir,
                },
            )
        }
        Connector::File => {
            let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
            let path = dir.path().join("sink.dat");
            (
                format!(
                    "    sink \"out\" connector=\"file\" component=\"{component}\"{codec_key} {{\n\
                     \x20       config {{\n            path \"{}\"\n            truncate #true\n{fields}\n        }}\n    }}",
                    kdl_path(&path)
                ),
                Readback::File {
                    path,
                    format,
                    _dir: dir,
                },
            )
        }
        Connector::Redb => {
            let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
            let directory = dir.path().to_path_buf();
            (
                format!(
                    "    sink \"out\" connector=\"redb\" component=\"{component}\"{codec_key} {{\n\
                     \x20       config {{\n            directory \"{}\"\n{fields}\n        }}\n    }}",
                    kdl_path(&directory)
                ),
                Readback::Redb {
                    dir: directory,
                    format,
                    _dir: dir,
                },
            )
        }
        Connector::Http => {
            let probe = HttpProbe::spawn(Vec::new(), &endpoints.local_tls)?;
            let kdl = format!(
                "    sink \"out\" connector=\"http\" component=\"{component}\"{codec_key} {{\n\
                 \x20       config {{\n            url \"{}\"\n            method \"POST\"\n            timeout_ms 15000\n{}\n{fields}\n        }}\n    }}",
                probe.url,
                endpoints.local_tls.client_tls_kdl("            ", false)
            );
            (kdl, Readback::Http { probe, format })
        }
        Connector::HttpPush => {
            // The `http` connector registers no push sink, and
            // `Connector::has_sink` keeps this connector out of every sink
            // dimension, so reaching here means a list stopped filtering.
            return Err(
                "http-push registers a source and no sink; Case::all and run_maximal \
                 filter it out of the sink dimension"
                    .to_string(),
            );
        }
        Connector::OpenTelemetry | Connector::OtlpLogs | Connector::OtlpTraces => {
            // The stand-in collector answers an empty `200`, which is OTLP's
            // success response, and keeps every body it was posted.
            let probe = HttpProbe::spawn(Vec::new(), &endpoints.local_tls)?;
            let kdl = format!(
                "    sink \"out\" connector=\"{}\" component=\"{component}\" {{\n\
                 \x20       config {{\n            url \"{}\"\n            encoding \"protobuf\"\n{}\n{fields}\n        }}\n    }}",
                case.sink.name(),
                probe.url,
                endpoints
                    .local_tls
                    .client_tls_kdl_with("            ", true, false)
            );
            (
                kdl,
                Readback::Otlp {
                    probe,
                    connector: case.sink,
                },
            )
        }
        Connector::Tcp => {
            let probe = SaciProbe::spawn_tls(&endpoints.local_tls, false)?;
            let addr = probe.addr;
            (
                format!(
                    "    sink \"out\" connector=\"tcp\" component=\"{component}\"{codec_key} {{\n\
                     \x20       config {{\n            connect \"{addr}\"\n{}\n{fields}\n        }}\n    }}",
                    endpoints.local_tls.client_tls_kdl("            ", true)
                ),
                Readback::Tcp { probe, format },
            )
        }
        Connector::Udp => {
            let socket = tokio::net::UdpSocket::bind("127.0.0.1:0")
                .await
                .map_err(|e| format!("udp collector bind: {e}"))?;
            let addr = socket
                .local_addr()
                .map_err(|e| format!("udp collector addr: {e}"))?;
            // No `probe` block: a collector socket answers nothing, so an
            // echo probe would mark it down and refuse every write.
            (
                format!(
                    "    sink \"out\" connector=\"udp\" component=\"{component}\"{codec_key} {{\n\
                     \x20       config {{\n            connect \"{addr}\"\n{fields}\n        }}\n    }}"
                ),
                Readback::Udp { socket, format },
            )
        }
        Connector::Saci => {
            let probe = SaciProbe::spawn(&endpoints.local_tls)?;
            let addr = probe.addr;
            (
                format!(
                    "    sink \"out\" connector=\"peer\" component=\"{component}\" {{\n\
                     \x20       config {{\n            connect \"{addr}\"\n{}\n{fields}\n        }}\n    }}",
                    endpoints.local_tls.client_tls_kdl("            ", true)
                ),
                Readback::Saci { probe },
            )
        }
        Connector::Kafka => {
            let topic = unique("matrix-out");
            (
                format!(
                    "    sink \"out\" connector=\"kafka\" component=\"{component}\"{codec_key} {{\n\
                     \x20       config {{\n            brokers \"{}\"\n            topic \"{topic}\"\n{fields}\n        }}\n    }}",
                    endpoints.brokers
                ),
                Readback::Kafka {
                    brokers: endpoints.brokers.clone(),
                    topic,
                    format,
                },
            )
        }
        Connector::Nats => {
            let stream = unique("MATRIX_OUT").to_uppercase();
            let subject = format!("matrix.out.{}", unique("s"));
            (
                format!(
                    "    sink \"out\" connector=\"nats\" component=\"{component}\"{codec_key} {{\n\
                     \x20       config {{\n{}\n\
                     \x20           mode kind=\"jetstream\" {{\n                stream \"{stream}\"\n                subject \"{subject}\"\n            }}\n{fields}\n        }}\n    }}",
                    nats_connection_kdl(&endpoints.nats_url, &endpoints.nats_tls, "            "),
                ),
                Readback::Nats {
                    url: endpoints.nats_url.clone(),
                    stream,
                    format,
                    tls: endpoints.nats_tls.clone(),
                },
            )
        }
        Connector::Postgresql => {
            let table = unique("matrix_out").to_lowercase();
            if read_back {
                let client = pg_client(&endpoints.dsn, &endpoints.pg_tls).await?;
                client
                    .batch_execute(&format!(
                        "CREATE TABLE {table} ({})",
                        row.postgres_columns()
                    ))
                    .await
                    .map_err(|e| format!("postgres sink table: {e}"))?;
            }
            (
                format!(
                    "    sink \"out\" connector=\"postgresql\" component=\"{component}\" {{\n\
                     \x20       config {{\n            name \"{table}\"\n            table \"{table}\"\n\
                     \x20           write_mode \"upsert\"\n            conflict_columns \"{}\"\n{}\n{fields}\n        }}\n    }}",
                    row.postgres_cursor(),
                    pg_connection_kdl(&endpoints.dsn, &endpoints.pg_tls, "            "),
                ),
                Readback::Postgres {
                    dsn: endpoints.dsn.clone(),
                    table,
                    tls: endpoints.pg_tls.clone(),
                },
            )
        }
        Connector::Mariadb => {
            let table = unique("matrix_out").to_lowercase();
            if read_back {
                use mysql_async::prelude::Queryable;
                let mut conn = mysql_conn(&endpoints.mysql_dsn, &endpoints.mariadb_tls).await?;
                conn.query_drop(format!("CREATE TABLE {table} ({})", row.mariadb_columns()))
                    .await
                    .map_err(|e| format!("mariadb sink table: {e}"))?;
            }
            (
                format!(
                    "    sink \"out\" connector=\"mariadb\" component=\"{component}\" {{\n\
                     \x20       config {{\n            name \"{table}\"\n            table \"{table}\"\n\
                     \x20           write_mode \"upsert\"\n            conflict_columns \"{}\"\n{}\n{fields}\n        }}\n    }}",
                    row.postgres_cursor(),
                    mariadb_connection_kdl(
                        &endpoints.mysql_dsn,
                        &endpoints.mariadb_tls,
                        "            "
                    ),
                ),
                Readback::Mariadb {
                    dsn: endpoints.mysql_dsn.clone(),
                    table,
                    tls: endpoints.mariadb_tls.clone(),
                },
            )
        }
        Connector::Clickhouse => {
            let table = unique("matrix_out").to_lowercase();
            if read_back {
                let client = clickhouse::Client::default().with_url(&endpoints.clickhouse_url);
                client
                    .query(&format!(
                        "CREATE TABLE {table} ({}) ENGINE = MergeTree ORDER BY {}",
                        row.clickhouse_columns(),
                        row.postgres_cursor()
                    ))
                    .execute()
                    .await
                    .map_err(|e| format!("clickhouse sink table: {e}"))?;
            }
            (
                format!(
                    "    sink \"out\" connector=\"clickhouse\" component=\"{component}\" {{\n\
                     \x20       config {{\n            name \"{table}\"\n            table \"{table}\"\n\
                     \x20           connection url=\"{}\"\n{fields}\n        }}\n    }}",
                    endpoints.clickhouse_url
                ),
                Readback::Clickhouse {
                    url: endpoints.clickhouse_url.clone(),
                    table,
                },
            )
        }
        Connector::Turso => {
            let dir = tempfile::tempdir().map_err(|e| format!("turso temp dir: {e}"))?;
            let path = dir.path().join("out.db");
            let table = unique("matrix_out").to_lowercase();
            if read_back {
                let conn = turso_client(&path).await?;
                conn.execute(
                    &format!("CREATE TABLE {table} ({})", row.postgres_columns()),
                    (),
                )
                .await
                .map_err(|e| format!("turso sink table: {e}"))?;
            }
            (
                format!(
                    "    sink \"out\" connector=\"turso\" component=\"{component}\" {{\n\
                     \x20       config {{\n            name \"{table}\"\n            table \"{table}\"\n\
                     \x20           write_mode \"upsert\"\n            conflict_columns \"{}\"\n{}\n{fields}\n        }}\n    }}",
                    row.postgres_cursor(),
                    turso_connection_kdl(&path, "            "),
                ),
                Readback::Turso {
                    path,
                    table,
                    _dir: dir,
                },
            )
        }
        Connector::S3 => {
            let prefix = unique("out");
            (
                format!(
                    "    sink \"out\" connector=\"s3\" component=\"{component}\"{codec_key} {{\n\
                     \x20       config {{\n            prefix \"{prefix}\"\n            suffix \".dat\"\n\
                     \x20           flush max_rows=0 max_bytes=0 max_age_ms=0\n{}\n{fields}\n        }}\n    }}",
                    s3_connection_kdl(&endpoints.s3, "            ")
                ),
                Readback::S3 {
                    connection: Box::new(endpoints.s3.clone()),
                    prefix,
                    format,
                },
            )
        }
    };
    Ok(SinkSide {
        kdl,
        paired,
        readback,
    })
}

// ── Seeding through the connectors themselves ────────────────────────────────

async fn seed_kafka(
    brokers: &str,
    topic: &str,
    format: Format,
    batch: &RecordBatch,
) -> Result<(), String> {
    let codec = format.codec().ok_or("kafka needs a format")?;
    let mut sink = saci::connector::kafka::KafkaSink::new(
        saci::connector::kafka::KafkaSinkConfig {
            brokers: brokers.to_string(),
            topic: topic.to_string(),
            key_field: None,
            tombstones: false,
            flush_timeout_ms: 30_000,
            provision: saci::connector::kafka::TopicProvision::default(),
            properties: Default::default(),
        },
        batch.schema(),
        codec,
    )
    .map_err(|e| format!("kafka seed sink: {e}"))?;
    sink.write_batch(batch)
        .await
        .map_err(|e| format!("kafka seed write: {e}"))?;
    sink.finish()
        .await
        .map_err(|e| format!("kafka seed finish: {e}"))
}

fn nats_tls_config(tls: &TlsClientPaths) -> saci::connector::nats::TlsConfig {
    saci::connector::nats::TlsConfig {
        require: true,
        tls_first: false,
        root_certificates: Some(tls.ca_file.to_string_lossy().into_owned()),
        client_certificate: Some(tls.client_cert_file.to_string_lossy().into_owned()),
        client_key: Some(tls.client_key_file.to_string_lossy().into_owned()),
    }
}

async fn seed_nats(
    url: &str,
    tls: &TlsClientPaths,
    stream: &str,
    subject: &str,
    format: Format,
    batch: &RecordBatch,
) -> Result<(), String> {
    let codec = format.codec().ok_or("nats needs a format")?;
    let mut sink = saci::connector::nats::NatsSink::new(
        saci::connector::nats::NatsSinkConfig {
            connection: saci::connector::nats::ConnectionConfig {
                servers: vec![url.to_string()],
                tls: nats_tls_config(tls),
                ..Default::default()
            },
            mode: saci::connector::nats::SinkMode::Jetstream(Box::new(
                saci::connector::nats::JetstreamSinkMode {
                    stream: stream.to_string(),
                    subject: subject.to_string(),
                    ..Default::default()
                },
            )),
        },
        batch.schema(),
        codec,
    )
    .map_err(|e| format!("nats seed sink: {e}"))?;
    sink.write_batch(batch)
        .await
        .map_err(|e| format!("nats seed write: {e}"))?;
    sink.finish()
        .await
        .map_err(|e| format!("nats seed finish: {e}"))
}

async fn seed_s3(
    connection: &saci::connector::s3::ConnectionConfig,
    prefix: &str,
    format: Format,
    batch: &RecordBatch,
) -> Result<(), String> {
    let codec = format.codec().ok_or("s3 needs a format")?;
    let mut sink = saci::connector::s3::S3Sink::new(
        saci::connector::s3::S3SinkConfig {
            connection: connection.clone(),
            prefix: prefix.to_string(),
            suffix: ".dat".to_string(),
            flush: saci::connector::s3::Flush {
                max_rows: 0,
                max_bytes: 0,
                max_age_ms: 0,
            },
            ..Default::default()
        },
        batch.schema(),
        codec,
    )
    .map_err(|e| format!("s3 seed sink: {e}"))?;
    sink.write_batch(batch)
        .await
        .map_err(|e| format!("s3 seed write: {e}"))?;
    sink.finish()
        .await
        .map_err(|e| format!("s3 seed finish: {e}"))
}

/// The table the `redb` connector defaults to.
const REDB_TABLE: redb::TableDefinition<&str, &[u8]> = redb::TableDefinition::new("records");

/// Seed one redb entry under the key a fresh `RedbSink` would have used.
///
/// The `Database` is dropped before this returns: redb holds an exclusive OS
/// lock on the file for a handle's lifetime, so the source could not open a
/// file this function still held.
fn seed_redb(dir: &Path, bytes: &[u8]) -> Result<(), String> {
    let db = redb::Database::create(dir.join("saci.redb"))
        .map_err(|e| format!("redb seed create: {e}"))?;
    let txn = db
        .begin_write()
        .map_err(|e| format!("redb seed begin_write: {e}"))?;
    {
        let mut table = txn
            .open_table(REDB_TABLE)
            .map_err(|e| format!("redb seed open table: {e}"))?;
        table
            .insert("00000000000000000000", bytes)
            .map_err(|e| format!("redb seed insert: {e}"))?;
    }
    txn.commit().map_err(|e| format!("redb seed commit: {e}"))
}

/// Every entry value in a redb file, in key order.
///
/// A sink that never wrote leaves a file with no table at all, which is the
/// observable "no rows" answer rather than a harness failure. An open failure
/// is not: it would mean the sink never released its exclusive lock.
fn read_redb_entries(dir: &Path) -> Result<Vec<Vec<u8>>, String> {
    let path = dir.join("saci.redb");
    if !path.exists() {
        return Ok(Vec::new());
    }
    let db = redb::Database::open(&path).map_err(|e| format!("redb readback open: {e}"))?;
    let txn = db
        .begin_read()
        .map_err(|e| format!("redb readback begin_read: {e}"))?;
    let table = match txn.open_table(REDB_TABLE) {
        Ok(t) => t,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(format!("redb readback open table: {e}")),
    };
    let mut values = Vec::new();
    for entry in table
        .range(..)
        .map_err(|e| format!("redb readback range: {e}"))?
    {
        let (_, value) = entry.map_err(|e| format!("redb readback entry: {e}"))?;
        values.push(value.value().to_vec());
    }
    Ok(values)
}

// ── Reading a sink back ──────────────────────────────────────────────────────

/// Drain a source into batches, bounded so a live transport cannot hang a case.
async fn drain(mut source: Box<dyn Source>) -> Result<Vec<RecordBatch>, String> {
    let mut batches = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_secs(60), source.next_batch()).await {
            Ok(Ok(Some(batch))) => batches.push(batch),
            Ok(Ok(None)) => return Ok(batches),
            Ok(Err(e)) => return Err(format!("readback drain: {e}")),
            Err(_) => return Err("readback drain timed out".to_string()),
        }
    }
}

/// Every row the sink holds, rendered for comparison.
///
/// `widened_unsigned` is passed straight to [`RowKind::render`]: only an Avro
/// stream sink is allowed to hand `Ping.seq` back as `Int64`.
async fn read_back(
    readback: Readback,
    row: RowKind,
    widened_unsigned: bool,
) -> Result<Vec<String>, String> {
    let batches = match readback {
        Readback::File { path, format, _dir } => {
            // A sink that never wrote leaves no file at all, which is the
            // observable "no rows" answer rather than a harness failure.
            let bytes = std::fs::read(&path).unwrap_or_default();
            if bytes.is_empty() {
                Vec::new()
            } else {
                decode_document(format, row, &bytes)?
            }
        }
        Readback::Redb { dir, format, _dir } => {
            // One entry per accepted batch, each a self-contained document.
            let mut batches = Vec::new();
            for bytes in read_redb_entries(&dir)? {
                batches.extend(decode_document(format, row, &bytes)?);
            }
            batches
        }
        Readback::Http { probe, format } => {
            // A document identical to the one before it is one delivery, not
            // two: the engine's contract is at-least-once and the HTTP client
            // resends a request whose connection went away underneath it. The
            // comparison is on the decoded rows rather than the bytes, because
            // an Avro object container file carries a random sync marker and
            // two encodings of one batch are never byte-identical.
            let mut rendered: Vec<String> = Vec::new();
            let mut previous: Option<Vec<String>> = None;
            for body in probe.finish() {
                if body.is_empty() {
                    continue;
                }
                let mut group = Vec::new();
                for batch in decode_document(format, row, &body)? {
                    group.extend(row.render(&batch, widened_unsigned)?);
                }
                if previous.as_ref() == Some(&group) {
                    continue;
                }
                rendered.extend(group.iter().cloned());
                previous = Some(group);
            }
            return Ok(rendered);
        }
        Readback::Otlp { probe, connector } => {
            // The sink posts one body per batch, and a body identical to the
            // one before it is one delivery rather than two: the engine's
            // contract is at-least-once.
            let mut rendered: Vec<String> = Vec::new();
            let mut previous: Option<Vec<String>> = None;
            for body in probe.finish() {
                if body.is_empty() {
                    continue;
                }
                let batch = match connector {
                    Connector::OtlpLogs => {
                        let request = saci::connector::otlp::logs::decode_logs(
                            saci::connector::otlp::Encoding::Protobuf,
                            "otlp-logs readback",
                            &body,
                        )
                        .map_err(|e| format!("otlp-logs readback: {e}"))?;
                        saci::connector::otlp::logs::logs_request_to_record_batch(
                            &request,
                            Some(&row.schema()),
                        )
                        .map_err(|e| format!("otlp-logs readback: {e}"))?
                    }
                    Connector::OtlpTraces => {
                        let request = saci::connector::otlp::traces::decode_traces(
                            saci::connector::otlp::Encoding::Protobuf,
                            "otlp-traces readback",
                            &body,
                        )
                        .map_err(|e| format!("otlp-traces readback: {e}"))?;
                        saci::connector::otlp::traces::trace_request_to_record_batch(
                            &request,
                            Some(&row.schema()),
                        )
                        .map_err(|e| format!("otlp-traces readback: {e}"))?
                    }
                    _ => {
                        let request = saci::connector::otlp::schema::decode(
                            saci::connector::otlp::Encoding::Protobuf,
                            "opentelemetry readback",
                            &body,
                        )
                        .map_err(|e| format!("opentelemetry readback: {e}"))?;
                        let (batch, _) =
                            saci::connector::otlp::schema::export_request_to_record_batches(
                                &request,
                                Some(&row.schema()),
                            )
                            .map_err(|e| format!("opentelemetry readback: {e}"))?;
                        batch
                    }
                };
                let group = row.render(&batch, widened_unsigned)?;
                if previous.as_ref() == Some(&group) {
                    continue;
                }
                rendered.extend(group.iter().cloned());
                previous = Some(group);
            }
            return Ok(rendered);
        }
        Readback::Tcp { probe, format } => {
            let bytes: Vec<u8> = probe.finish().into_iter().flatten().collect();
            decode_frames(format, row, &bytes)?
        }
        Readback::Udp { socket, format } => {
            // Every datagram the sink sent is already in this socket's receive
            // buffer: the kernel took it when the sink wrote, and nothing
            // closes a datagram socket. One silent window is therefore the end
            // of the stream, and no datagram at all is the observable "no
            // rows" answer.
            let mut datagrams = Vec::new();
            let mut buf = vec![0u8; u16::MAX as usize];
            loop {
                match tokio::time::timeout(Duration::from_secs(2), socket.recv_from(&mut buf)).await
                {
                    Ok(Ok((n, _from))) => datagrams.push(buf[..n].to_vec()),
                    Ok(Err(e)) => return Err(format!("udp readback: {e}")),
                    Err(_) => break,
                }
            }
            decode_datagrams(format, row, &datagrams)?
        }
        Readback::Saci { probe } => {
            // Each accepted session was read to close by its own handler
            // thread, so `finish` returns whole sessions with nothing left in
            // flight. No session at all is the observable "no rows" answer,
            // as for tcp.
            let mut batches = Vec::new();
            for session in probe.finish() {
                batches.extend(decode_saci_session(&session)?);
            }
            batches
        }
        Readback::Kafka {
            brokers,
            topic,
            format,
        } => {
            let codec = format.codec().ok_or("kafka needs a format")?;
            let source = saci::connector::kafka::KafkaSource::new(
                saci::connector::kafka::KafkaSourceConfig {
                    brokers,
                    topic,
                    group_id: unique("matrix-readback"),
                    batch_rows: 1000,
                    poll_timeout_ms: 20_000,
                    auto_offset_reset: "earliest".to_string(),
                    commit_on_drain: true,
                    stop_at_end: true,
                    key_field: None,
                    compacted: false,
                    provision: saci::connector::kafka::TopicProvision::default(),
                    properties: Default::default(),
                },
                row.schema(),
                codec,
            )
            .map_err(|e| format!("kafka readback source: {e}"))?;
            drain(Box::new(source)).await?
        }
        Readback::Nats {
            url,
            stream,
            format,
            tls,
        } => {
            let codec = format.codec().ok_or("nats needs a format")?;
            let source = saci::connector::nats::NatsSource::new(
                saci::connector::nats::NatsSourceConfig {
                    connection: saci::connector::nats::ConnectionConfig {
                        servers: vec![url],
                        tls: nats_tls_config(&tls),
                        ..Default::default()
                    },
                    mode: saci::connector::nats::SourceMode::Jetstream(Box::new(
                        saci::connector::nats::JetstreamSourceMode {
                            stream,
                            durable_name: Some(unique("r")),
                            fetch_expires_ms: 3_000,
                            ..Default::default()
                        },
                    )),
                    batch_rows: 1000,
                    poll_timeout_ms: 5_000,
                    stop_at_end: true,
                },
                row.schema(),
                codec,
            )
            .map_err(|e| format!("nats readback source: {e}"))?;
            drain(Box::new(source)).await?
        }
        Readback::Postgres { dsn, table, tls } => {
            let client = pg_client(&dsn, &tls).await?;
            let columns = row
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect::<Vec<_>>();
            let query = format!(
                "SELECT {} FROM {table} ORDER BY {}",
                columns.join(", "),
                row.postgres_cursor()
            );
            let rows = client
                .query(&query, &[])
                .await
                .map_err(|e| format!("postgres readback: {e}"))?;
            // Read straight out of SQL rather than through the connector: the
            // sink is what is under test, so the readback must not reuse it.
            return Ok(rows
                .iter()
                .map(|pg| match row {
                    RowKind::Order => format!(
                        "{}|{}|{:.4}",
                        pg.get::<_, i64>(0),
                        pg.get::<_, &str>(1),
                        pg.get::<_, f64>(2)
                    ),
                    RowKind::Ping => pg.get::<_, i64>(0).to_string(),
                    RowKind::Counter => {
                        format!("{}|{}", pg.get::<_, i64>(0), pg.get::<_, i64>(1))
                    }
                })
                .collect());
        }
        Readback::Mariadb { dsn, table, tls } => {
            use mysql_async::prelude::Queryable;
            let mut conn = mysql_conn(&dsn, &tls).await?;
            let columns = row
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect::<Vec<_>>();
            let query = format!(
                "SELECT {} FROM {table} ORDER BY {}",
                columns.join(", "),
                row.postgres_cursor()
            );
            // Read straight out of SQL rather than through the connector: the
            // sink is what is under test, so the readback must not reuse it.
            return Ok(match row {
                RowKind::Order => conn
                    .query::<(i64, String, f64), _>(&query)
                    .await
                    .map_err(|e| format!("mariadb readback: {e}"))?
                    .into_iter()
                    .map(|(id, label, total)| format!("{id}|{label}|{total:.4}"))
                    .collect(),
                RowKind::Ping => conn
                    .query::<u64, _>(&query)
                    .await
                    .map_err(|e| format!("mariadb readback: {e}"))?
                    .into_iter()
                    .map(|seq| seq.to_string())
                    .collect(),
                RowKind::Counter => conn
                    .query::<(i64, i64), _>(&query)
                    .await
                    .map_err(|e| format!("mariadb readback: {e}"))?
                    .into_iter()
                    .map(|(id, seen)| format!("{id}|{seen}"))
                    .collect(),
            });
        }
        Readback::Clickhouse { url, table } => {
            let client = clickhouse::Client::default().with_url(&url);
            let columns = row
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect::<Vec<_>>();
            let query = format!(
                "SELECT {} FROM {table} ORDER BY {}",
                columns.join(", "),
                row.postgres_cursor()
            );
            let bytes = client
                .query(&query)
                .fetch_bytes("ArrowStream")
                .map_err(|e| format!("clickhouse readback fetch: {e}"))?
                .collect()
                .await
                .map_err(|e| format!("clickhouse readback collect: {e}"))?;

            let cursor = std::io::Cursor::new(bytes);
            let reader = arrow_ipc::reader::StreamReader::try_new(cursor, None)
                .map_err(|e| format!("clickhouse readback stream: {e}"))?;

            let mut out = Vec::new();
            for batch in reader {
                let b = batch.map_err(|e| format!("clickhouse readback batch: {e}"))?;
                for i in 0..b.num_rows() {
                    let formatted = match row {
                        RowKind::Order => {
                            let id = b
                                .column(0)
                                .as_any()
                                .downcast_ref::<arrow_array::Int64Array>()
                                .unwrap()
                                .value(i);
                            let label = b
                                .column(1)
                                .as_any()
                                .downcast_ref::<arrow_array::StringArray>()
                                .unwrap()
                                .value(i);
                            let total = b
                                .column(2)
                                .as_any()
                                .downcast_ref::<arrow_array::Float64Array>()
                                .unwrap()
                                .value(i);
                            format!("{id}|{label}|{total:.4}")
                        }
                        RowKind::Ping => {
                            let seq = b
                                .column(0)
                                .as_any()
                                .downcast_ref::<arrow_array::UInt64Array>()
                                .unwrap()
                                .value(i);
                            seq.to_string()
                        }
                        RowKind::Counter => {
                            let id = b
                                .column(0)
                                .as_any()
                                .downcast_ref::<arrow_array::Int64Array>()
                                .unwrap()
                                .value(i);
                            let seen = b
                                .column(1)
                                .as_any()
                                .downcast_ref::<arrow_array::Int64Array>()
                                .unwrap()
                                .value(i);
                            format!("{id}|{seen}")
                        }
                    };
                    out.push(formatted);
                }
            }
            return Ok(out);
        }
        Readback::Turso { path, table, .. } => {
            let conn = turso_client(&path).await?;
            let columns = row
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect::<Vec<_>>();
            let query = format!(
                "SELECT {} FROM {table} ORDER BY {}",
                columns.join(", "),
                row.postgres_cursor()
            );
            let mut rows = conn
                .query(&query, ())
                .await
                .map_err(|e| format!("turso readback: {e}"))?;
            // Read straight out of SQL rather than through the connector: the
            // sink is what is under test, so the readback must not reuse it.
            let mut out = Vec::new();
            while let Some(sql_row) = rows
                .next()
                .await
                .map_err(|e| format!("turso readback: {e}"))?
            {
                out.push(match row {
                    RowKind::Order => format!(
                        "{}|{}|{:.4}",
                        turso_i64(&sql_row, 0)?,
                        turso_text(&sql_row, 1)?,
                        turso_f64(&sql_row, 2)?
                    ),
                    RowKind::Ping => turso_i64(&sql_row, 0)?.to_string(),
                    RowKind::Counter => {
                        format!("{}|{}", turso_i64(&sql_row, 0)?, turso_i64(&sql_row, 1)?)
                    }
                });
            }
            return Ok(out);
        }
        Readback::S3 {
            connection,
            prefix,
            format,
        } => {
            let codec = format.codec().ok_or("s3 needs a format")?;
            let source = saci::connector::s3::S3Source::new(
                saci::connector::s3::S3SourceConfig {
                    connection: *connection,
                    prefix,
                    schema_from: if format.carries_its_own_schema() {
                        saci::connector::SchemaFrom::Payload
                    } else {
                        saci::connector::SchemaFrom::Config
                    },
                    ..Default::default()
                },
                row.readback_schema(widened_unsigned),
                codec,
            )
            .map_err(|e| format!("s3 readback source: {e}"))?;
            drain(Box::new(source)).await?
        }
    };

    let mut rendered = Vec::new();
    for batch in &batches {
        rendered.extend(row.render(batch, widened_unsigned)?);
    }
    Ok(rendered)
}

// ── Config assembly ──────────────────────────────────────────────────────────

/// The processor node, and whether it needs a runtime injected.
fn processor_kdl(case: Case, fixtures: &Fixtures) -> String {
    match case.processor {
        ProcessorKind::Native => "    wasm \"proc\" name=\"native-pipeline\"".to_string(),
        ProcessorKind::Wasm => format!("    wasm \"proc\" path=\"{}\"", kdl_path(&fixtures.wasm)),
        ProcessorKind::Plugin => format!(
            "    plugin \"proc\" path=\"{}\" {{\n        config \"smoketest.multiplier\"=\"1\"\n    }}",
            kdl_path(&fixtures.plugin)
        ),
    }
}

/// The whole config for one case.
///
/// `feeder` and `drainer` are the paired-channel workflows, declared around
/// the case's own so `build` builds them in that order: a build failure
/// inside the case's workflow is then the first one reported.
fn encryption_block_kdl() -> String {
    format!(
        "encryption algorithm=\"aes-256-gcm\" active_key=\"matrix\" {{\n\
         \x20   key \"matrix\" hex=\"{MATRIX_KEY_HEX}\"\n\
         }}"
    )
}

fn codec_kdl(id: &str, format: Format) -> String {
    match format.key() {
        Some("csv") => format!(
            "    codec \"{id}\" format=\"csv\" {{\n\
             \x20       encryption enabled=#true\n\
             \x20       config has_headers=#true\n\
             \x20   }}"
        ),
        Some(key) => format!(
            "    codec \"{id}\" format=\"{key}\" {{\n\
             \x20       encryption enabled=#true\n\
             \x20   }}"
        ),
        None => String::new(),
    }
}

fn case_kdl(
    case: Case,
    source: &SourceSide,
    sink: &SinkSide,
    processor: &str,
    data_dir: &Path,
) -> String {
    let codec_line = codec_kdl("fmt", case.format);
    let codec = if codec_line.is_empty() {
        String::new()
    } else {
        format!("{codec_line}\n")
    };
    let encryption = encryption_block_kdl();
    let run_kind = if case.stream_mode() { "stream" } else { "once" };
    let feeder = source
        .paired
        .as_deref()
        .map(|w| format!("{w}\n\n"))
        .unwrap_or_default();
    let drainer = sink
        .paired
        .as_deref()
        .map(|w| format!("\n{w}\n"))
        .unwrap_or_default();
    format!(
        r#"mode "standalone"

node id=1 name="saci-matrix" data_dir="{data_dir}"

run "{run_kind}"

{encryption}

{feeder}workflow "matrix" {{
{codec}{source_kdl}

{processor}

{sink_kdl}

    link from="in" to="proc"
    link from="proc" to="out"
}}
{drainer}
http enabled=#false

observability log_level="error"
"#,
        data_dir = kdl_path(data_dir),
        source_kdl = source.kdl,
        sink_kdl = sink.kdl,
    )
}

/// How long one case may take before it is recorded as failed.
///
/// Generous: a Kafka case waits out a cold consumer-group join, and every case
/// future shares one poll loop.
const CASE_BUDGET: Duration = Duration::from_secs(180);

// ── Running one case ─────────────────────────────────────────────────────────

/// Build and run one case, then assert its expectation.
///
/// The returned report is the only channel: a failure is recorded rather than
/// panicked, so one broken combination does not hide the others of its slice.
pub async fn run_case(case: Case, resources: &Resources, fixtures: &Fixtures) -> CaseReport {
    let expect = case.expect();

    for resource in case.resources() {
        if !resources.available(resource) {
            return CaseReport {
                case,
                outcome: Outcome::Skipped,
                site: None,
                detail: format!(
                    "{} unavailable: {} unset",
                    resource.label(),
                    resource.variable()
                ),
                elapsed: Duration::ZERO,
            };
        }
    }

    let started = Instant::now();
    // Bounded, because one case that never returns keeps `join_all` from
    // resolving: every other case's result would be lost with no report
    // printed at all.
    let result = tokio::time::timeout(CASE_BUDGET, execute(case, &expect, resources, fixtures))
        .await
        .unwrap_or_else(|_| Err(format!("timed out after {CASE_BUDGET:?}")));
    let (outcome, detail) = match result {
        Ok(refusal) => match &expect {
            Expect::Supported => (Outcome::Supported, String::new()),
            // The message is carried, not just the predicted reason: a
            // fragment is a substring test, so a refusal that drifted to a
            // different check can still satisfy it. The report is where that
            // shows, because the case itself still passes.
            Expect::Rejected { reason, .. } if refusal.is_empty() => {
                (Outcome::Rejected, (*reason).to_string())
            }
            Expect::Rejected { reason, .. } => (Outcome::Rejected, format!("{reason}: {refusal}")),
        },
        Err(detail) => (Outcome::Failed, detail),
    };

    CaseReport {
        case,
        outcome,
        site: match &expect {
            Expect::Supported => None,
            Expect::Rejected { site, .. } => Some(*site),
        },
        detail,
        elapsed: started.elapsed(),
    }
}

/// The refusal message a rejected case matched, empty for a supported one;
/// `Err` describes what the case did instead of meeting its expectation.
async fn execute(
    case: Case,
    expect: &Expect,
    resources: &Resources,
    fixtures: &Fixtures,
) -> Result<String, String> {
    let row = case.row();
    let build_only = matches!(
        expect,
        Expect::Rejected {
            site: Site::Build,
            ..
        }
    );
    let endpoints = Endpoints::resolve(resources, !build_only);

    let dir = tempfile::tempdir().map_err(|e| format!("tempdir: {e}"))?;
    // One source per case, so it is source 0 and its ids are unoffset.
    let mut source = prepare_source(case, &endpoints, !build_only, 0).await?;
    let sink = prepare_sink(case, &endpoints, !build_only).await?;
    let processor = processor_kdl(case, fixtures);
    let raw = case_kdl(case, &source, &sink, &processor, dir.path());

    // 1. Config parse, `WorkflowSpec::validate` and `ServiceConfig::validate`.
    let config = match ServiceConfig::from_kdl(&raw) {
        Ok(config) => config,
        Err(e) => return check_build_refusal(expect, &e.to_string(), &raw),
    };

    // 2. Factory assembly plus `validate_workflow_graph`. The channel factories
    //    reach the default `ChannelRegistry` that `ServiceBuilder::new`
    //    attaches, so the paired halves meet inside this builder alone. The
    //    engine is the run's one engine, so a wasm case instantiates an
    //    already compiled component instead of compiling its own.
    let mut builder = ServiceBuilder::new().wasm_engine(fixtures.engine.clone());
    if case.processor == ProcessorKind::Native {
        builder = builder.runtime("proc", row.native_pipeline());
    }
    // The listening sources' ports are bound by the factories next, and were
    // held until now so that nothing else could take one.
    source.holds.release();
    let mut services = match builder.build(&config) {
        Ok(services) => services,
        Err(e) => return check_build_refusal(expect, &e.to_string(), &raw),
    };
    if build_only {
        return Err(format!(
            "expected a build-time refusal, but the service built\n--- config ---\n{raw}"
        ));
    }
    // `build` preserves declaration order: the feeder, then the case, then
    // the drainer.
    let case_index = usize::from(source.paired.is_some());
    if case_index >= services.len() {
        return Err(format!("build returned {} service(s)", services.len()));
    }
    let built = services.remove(case_index);

    // 3. Run. A paired workflow gets its own token: the drainer's
    //    `ChannelSource` only reaches EOF once the case's service has dropped
    //    its `ChannelSink`, so cancelling both at once would race the drain.
    let cancel = CancellationToken::new();
    let helper_cancel = CancellationToken::new();
    let live = Arc::new(RwLock::new(WorkflowStats::default()));
    let helpers = futures::future::join_all(
        services
            .into_iter()
            .map(|service| service.run(helper_cancel.clone())),
    );
    let runner = built.run(RunOptions::new(cancel.clone()).live_stats(Arc::clone(&live)));
    let (result, helper_results) = if case.stream_mode() {
        let feed = match (
            source.tcp.clone(),
            source.udp.clone(),
            source.http_push.clone(),
            source.otlp.clone(),
        ) {
            (Some((bind, frames)), _, _, _) => Feed::Tcp {
                bind,
                frames,
                tls: Arc::clone(&resources.local_tls),
            },
            (None, Some((bind, datagrams)), _, _) => Feed::Udp { bind, datagrams },
            (None, None, Some((url, documents)), _) => Feed::HttpPush {
                url,
                documents,
                accepted: matches!(expect, Expect::Supported),
                tls: Arc::clone(&resources.local_tls),
            },
            (None, None, None, Some((url, bodies))) => Feed::Otlp {
                url,
                bodies,
                accepted: matches!(expect, Expect::Supported),
                tls: Arc::clone(&resources.local_tls),
            },
            (None, None, None, None) => {
                return Err(
                    "a stream-mode case must be tcp-, udp-, saci-, http-push- or                      opentelemetry-sourced"
                        .to_string(),
                );
            }
        };
        // What the runner must report before the stream may be cancelled. The
        // sink target is one item short of the item count, because the live
        // snapshot never shows the last item's write.
        //
        // A refused `tcp`-, `udp`- or `saci`-sourced case is refused by its
        // sink, now that those three sources' own refusals all land at build,
        // and a sink refusal still drains every row and reports an error
        // instead of writing. An `http-push` case is the other way round: the
        // refusal is the source's own `schema_from` cross-check, which rejects
        // the document before a row exists and queues nothing.
        let targets = match expect {
            Expect::Supported => StreamTargets {
                rows: case.expected_rows(),
                batches: (feed.items() as u64).saturating_sub(1),
                errors: 0,
            },
            Expect::Rejected { .. } if case.source == Connector::HttpPush => StreamTargets {
                rows: 0,
                batches: 0,
                errors: 1,
            },
            Expect::Rejected { .. } => StreamTargets {
                rows: 3,
                batches: 0,
                errors: 1,
            },
        };
        let driver = feed.drive(Arc::clone(&live), targets, cancel.clone());
        let (result, helper_results, driven) = tokio::join!(runner, helpers, driver);
        driven?;
        (result, helper_results)
    } else {
        tokio::join!(runner, helpers)
    };
    for helper in helper_results {
        helper.map_err(|e| format!("a paired channel workflow failed: {e}"))?;
    }
    let stats = result.map_err(|e| format!("run failed: {e}"))?;
    let seen = format!(
        "iterations={} rows={} source_batches={} sink_batches={} errors={}",
        stats.iterations,
        stats.rows_processed,
        stats.source_batches_drained,
        stats.sink_batches_written,
        stats.iteration_errors
    );

    // 4. Compare what arrived.
    // Only Avro's own type system forces `Ping.seq` to come back widened.
    let widened = case.sink.surface() == Surface::Stream
        && case.format == Format::Avro
        && row == RowKind::Ping;
    let rows = read_back(sink.readback, row, widened).await?;
    let expected = row.expected(0);
    match expect {
        Expect::Supported => {
            if stats.iteration_errors != 0 {
                return Err(format!(
                    "{} non-fatal error(s) during the run; sink holds {rows:?} [{seen}]\
                     \n--- config ---\n{raw}",
                    stats.iteration_errors
                ));
            }
            if rows != expected {
                return Err(format!(
                    "sink holds {rows:?}, expected {expected:?} [{seen}]\
                     \n--- config ---\n{raw}"
                ));
            }
            Ok(String::new())
        }
        Expect::Rejected {
            site,
            reason,
            fragment,
        } => {
            if !rows.is_empty() {
                return Err(format!(
                    "expected no rows ({reason}), sink holds {rows:?} [{seen}]\
                     \n--- config ---\n{raw}"
                ));
            }
            match site {
                Site::Build => unreachable!("a build refusal returns before the run"),
                Site::Run if stats.iteration_errors == 0 => Err(format!(
                    "expected the runner to report an error ({reason}), it reported none [{seen}]\
                     \n--- config ---\n{raw}"
                )),
                // The runner counted the error but kept no message, so the
                // refusal named in the capability table is asserted against
                // the connector that raises it.
                Site::Run if !fragment.is_empty() => {
                    let probe = source
                        .probe
                        .take()
                        .ok_or("a run refusal naming a fragment needs a source probe")?;
                    let message = probe.refusal().await?;
                    if message.contains(fragment) {
                        Ok(message)
                    } else {
                        Err(format!(
                            "refused at run for the wrong reason: expected {reason:?} \
                             (message containing {fragment:?}), got: {message} [{seen}]\
                             \n--- config ---\n{raw}"
                        ))
                    }
                }
                // The site alone is the assertion, and the runner kept no
                // message to report.
                Site::Run => Ok(String::new()),
            }
        }
    }
}

/// A build-time error is the answer only when the case expected one, with the
/// message the capability table predicted. The matched message is returned so
/// the report can print what actually refused the case.
fn check_build_refusal(expect: &Expect, message: &str, raw: &str) -> Result<String, String> {
    match expect {
        Expect::Rejected {
            site: Site::Build,
            fragment,
            reason,
        } => {
            if message.contains(fragment) {
                Ok(message.to_string())
            } else {
                Err(format!(
                    "refused at build for the wrong reason: expected {reason:?} \
                     (message containing {fragment:?}), got: {message}\n--- config ---\n{raw}"
                ))
            }
        }
        _ => Err(format!(
            "unexpected build failure: {message}\n--- config ---\n{raw}"
        )),
    }
}

/// What the runner must have reported before a stream-mode case is cancelled.
#[derive(Debug, Clone, Copy)]
struct StreamTargets {
    rows: u64,
    batches: u64,
    errors: u64,
}

impl StreamTargets {
    fn met(&self, stats: &WorkflowStats) -> bool {
        stats.rows_processed >= self.rows
            && stats.sink_batches_written >= self.batches
            && stats.iteration_errors >= self.errors
    }
}

/// Wait until `predicate` holds against the runner's live stats, or `budget`
/// elapses. Timing out is not an error here: what the runner did or did not
/// report is the case's own answer.
async fn await_stats(
    live: &Arc<RwLock<WorkflowStats>>,
    budget: Duration,
    predicate: impl Fn(&WorkflowStats) -> bool,
) {
    let deadline = Instant::now() + budget;
    while Instant::now() < deadline {
        if predicate(&*live.read().await) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Feed a `tcp` source, wait until the runner has reported `targets`, then
/// cancel.
///
/// The listener is bound by the factory, so the connection waits in the backlog
/// until the accept loop starts. The source flushes its decoder once per frame,
/// so the item count equals the frame count however the frames are batched on
/// the wire.
///
/// `run_stream` publishes its live snapshot after an item, but only once
/// `PUBLISH_INTERVAL` (100 ms) has elapsed since the last publish, plus once at
/// exit. A stream fed three frames back to back finishes each item well inside
/// that window, so the throttle skips the publishes and the counters sit one or
/// two items behind whatever the runner has actually done — no amount of
/// waiting advances them, because no further item is coming. `targets` is set
/// one item short for that reason, and the last item is given a settle window
/// rather than being waited for.
async fn connect_tls_tcp(
    bind: &str,
    tls: &MatrixTls,
) -> Result<tokio_rustls::client::TlsStream<tokio::net::TcpStream>, String> {
    let connected = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::net::TcpStream::connect(bind),
    )
    .await;
    let tcp = match connected {
        Ok(Ok(stream)) => stream,
        Ok(Err(e)) => return Err(format!("connect to {bind}: {e}")),
        Err(_) => return Err(format!("connecting to {bind} timed out")),
    };
    let connector = tokio_rustls::TlsConnector::from(Arc::clone(&tls.client_config));
    let server_name = rustls_pki_types::ServerName::try_from("localhost".to_string())
        .map_err(|e| format!("server name: {e}"))?;
    tokio::time::timeout(Duration::from_secs(10), connector.connect(server_name, tcp))
        .await
        .map_err(|_| format!("TLS handshake with {bind} timed out"))?
        .map_err(|e| format!("TLS handshake with {bind}: {e}"))
}

async fn drive_tcp_stream(
    bind: String,
    frames: Vec<Vec<u8>>,
    tls: Arc<MatrixTls>,
    live: Arc<RwLock<WorkflowStats>>,
    targets: StreamTargets,
    cancel: CancellationToken,
) -> Result<(), String> {
    use tokio::io::AsyncWriteExt as _;

    let mut producer = match connect_tls_tcp(&bind, &tls).await {
        Ok(stream) => stream,
        Err(e) => {
            cancel.cancel();
            return Err(format!("tcp source {e}"));
        }
    };
    for frame in &frames {
        if let Err(e) = producer.write_all(frame).await {
            cancel.cancel();
            return Err(format!("write frame: {e}"));
        }
    }
    let _ = producer.flush().await;

    await_stats(&live, Duration::from_secs(30), |stats| targets.met(stats)).await;
    // The last item is invisible in the snapshot, so it gets a window rather
    // than a wait. Wide enough to survive a loaded host: every case future
    // shares one poll loop with a WASM or plugin call in it.
    tokio::time::sleep(Duration::from_secs(4)).await;
    drop(producer);
    cancel.cancel();
    Ok(())
}

/// How a stream-mode case's source is fed.
///
/// `tcp` and `saci` share one transport: bytes down one connection, framed by
/// the length prefix each protocol declares. A `udp` source takes one
/// datagram per item with no connection at all, and an `http-push` source
/// takes one request per item, so each has a driver of its own.
enum Feed {
    Tcp {
        bind: String,
        frames: Vec<Vec<u8>>,
        tls: Arc<MatrixTls>,
    },
    Udp {
        bind: String,
        datagrams: Vec<Vec<u8>>,
    },
    HttpPush {
        url: String,
        documents: Vec<Vec<u8>>,
        /// Does every POST have to be answered `202`? A case whose source
        /// refuses the document answers `400` instead, which is the refusal
        /// the case is here to observe.
        accepted: bool,
        tls: Arc<MatrixTls>,
    },
    Otlp {
        url: String,
        bodies: Vec<Vec<u8>>,
        /// Does every POST have to be answered `200`, OTLP's success response?
        /// A case whose source refuses the body answers `400` instead.
        accepted: bool,
        tls: Arc<MatrixTls>,
    },
}

impl Feed {
    /// How many stream-runner items this feed produces: one per frame,
    /// datagram or document, since each source flushes a decoder per item.
    fn items(&self) -> usize {
        match self {
            Self::Tcp { frames, .. } => frames.len(),
            Self::Udp { datagrams, .. } => datagrams.len(),
            Self::HttpPush { documents, .. } => documents.len(),
            Self::Otlp { bodies, .. } => bodies.len(),
        }
    }

    async fn drive(
        self,
        live: Arc<RwLock<WorkflowStats>>,
        targets: StreamTargets,
        cancel: CancellationToken,
    ) -> Result<(), String> {
        match self {
            Self::Tcp { bind, frames, tls } => {
                drive_tcp_stream(bind, frames, tls, live, targets, cancel).await
            }
            Self::Udp { bind, datagrams } => {
                drive_udp_stream(bind, datagrams, live, targets, cancel).await
            }
            Self::HttpPush {
                url,
                documents,
                accepted,
                tls,
            } => {
                drive_push_stream(
                    url,
                    documents,
                    accepted.then_some(202),
                    &tls.http_client,
                    live,
                    targets,
                    cancel,
                )
                .await
            }
            Self::Otlp {
                url,
                bodies,
                accepted,
                tls,
            } => {
                drive_push_stream(
                    url,
                    bodies,
                    accepted.then_some(200),
                    &tls.http_client,
                    live,
                    targets,
                    cancel,
                )
                .await
            }
        }
    }
}

/// Feed a `udp` source, wait until the runner has reported `targets`, then
/// cancel.
///
/// The socket is bound by the factory while the service is built, so every
/// datagram sent here sits in the kernel's receive buffer until the receive
/// loop starts: that is what stands in for tcp's accept backlog. The source
/// flushes its decoder once per datagram, so the item count is the datagram
/// count.
///
/// The snapshot throttle is the same as [`drive_tcp_stream`]'s, and so is the
/// answer to it: `targets` is one item short and the last item gets a settle
/// window rather than a wait.
async fn drive_udp_stream(
    bind: String,
    datagrams: Vec<Vec<u8>>,
    live: Arc<RwLock<WorkflowStats>>,
    targets: StreamTargets,
    cancel: CancellationToken,
) -> Result<(), String> {
    let producer = match tokio::net::UdpSocket::bind("127.0.0.1:0").await {
        Ok(socket) => socket,
        Err(e) => {
            cancel.cancel();
            return Err(format!("bind a producer for the udp source: {e}"));
        }
    };
    for datagram in &datagrams {
        if let Err(e) = producer.send_to(datagram, &bind).await {
            cancel.cancel();
            return Err(format!("send datagram to {bind}: {e}"));
        }
    }

    await_stats(&live, Duration::from_secs(30), |stats| targets.met(stats)).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    drop(producer);
    cancel.cancel();
    Ok(())
}

/// Post every body at an HTTPS mTLS listening source, wait until the runner has
/// reported `targets`, then cancel.
async fn drive_push_stream(
    url: String,
    bodies: Vec<Vec<u8>>,
    expected_status: Option<u16>,
    client: &reqwest::Client,
    live: Arc<RwLock<WorkflowStats>>,
    targets: StreamTargets,
    cancel: CancellationToken,
) -> Result<(), String> {
    for body in bodies {
        let sent =
            tokio::time::timeout(Duration::from_secs(10), client.post(&url).body(body).send())
                .await;
        let status = match sent {
            Ok(Ok(response)) => response.status(),
            Ok(Err(e)) => {
                cancel.cancel();
                return Err(format!("post a document to {url}: {e}"));
            }
            Err(_) => {
                cancel.cancel();
                return Err(format!("posting a document to {url} timed out"));
            }
        };
        // A supported case must be queued whole; a refused one is answered
        // by the source's own refusal, which the case asserts through its
        // [`SourceProbe`] instead.
        if let Some(expected) = expected_status
            && status.as_u16() != expected
        {
            cancel.cancel();
            return Err(format!("{url} answered {status}, expected {expected}"));
        }
    }

    await_stats(&live, Duration::from_secs(30), |stats| targets.met(stats)).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    cancel.cancel();
    Ok(())
}

// ── Maximal workflow ─────────────────────────────────────────────────────────

/// What the one maximal workflow declared and delivered.
pub struct MaximalReport {
    pub nodes: usize,
    pub links: usize,
    pub sources: Vec<String>,
    pub sinks: Vec<String>,
    pub processors: Vec<String>,
    pub excluded: Vec<String>,
    pub delivered: Vec<(String, usize)>,
    pub elapsed: Duration,
}

impl MaximalReport {
    pub fn print(&self) {
        println!("\n=== maximal workflow ===");
        println!("nodes      : {}", self.nodes);
        println!("links      : {}", self.links);
        println!("sources    : {}", self.sources.join(", "));
        println!("processors : {}", self.processors.join(", "));
        println!("sinks      : {}", self.sinks.join(", "));
        for (node, rows) in &self.delivered {
            println!("delivered  : {node} -> {rows} row(s)");
        }
        for note in &self.excluded {
            println!("excluded   : {note}");
        }
        println!("elapsed    : {:.1?}", self.elapsed);
    }
}

/// One node of the maximal workflow.
struct MaxNode {
    id: String,
    kdl: String,
}

/// Build, validate and run one stream-mode workflow declaring every available
/// source, every processor runtime whose schema can participate, and every
/// available sink.
///
/// The three runtimes carry three different components, and
/// [`validate_workflow_graph`] compares schemas field for field on every link,
/// so one graph cannot fan a single source into all three processors. Each
/// processor therefore gets its own sources and its own sinks inside the one
/// workflow, which is participation rather than a node left unlinked.
///
/// Every available connector appears on both ends, except `http-push`, which
/// registers no sink and so appears as a source alone; a connector whose
/// external resource had no reachable container is named in the returned
/// [`MaximalReport::excluded`].
pub async fn run_maximal(
    resources: &Resources,
    fixtures: &Fixtures,
) -> Result<MaximalReport, String> {
    let started = Instant::now();
    let endpoints = Endpoints::resolve(resources, true);
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir: {e}"))?;

    let mut available = Vec::new();
    let mut excluded = Vec::new();
    for connector in CONNECTORS {
        match connector.resource() {
            None => available.push(connector),
            Some(resource) => {
                if resources.available(resource) {
                    available.push(connector);
                } else {
                    excluded.push(format!(
                        "{}: {} unavailable",
                        connector.label(),
                        resource.label()
                    ));
                }
            }
        }
    }

    // Each processor's own transport assignment: a format every listed
    // connector admits, and a row type its runtime declares. Every connector
    // not excluded above appears on both ends.
    //
    // Two rules shape the last two entries. A message-surface source needs a
    // `PerBatch` format here, because `run_stream`'s rotation is serial and
    // stalls on the first live source with nothing pending (`channel`, on its
    // second visit): a source handing over one row per poll would deliver
    // only its first row before the run is cancelled, while one datagram or
    // frame carrying the whole batch needs a single poll. And the plugin
    // keeps exactly one source, because it is the one stateful runtime here:
    // `seen = (total + row + 1)` counts across every batch the node is
    // handed, so a second source feeding it would continue the count instead
    // of restarting at 1, and `RowKind::expected` has no way to say which
    // source's rows came second. `udp` therefore rides with a second,
    // stateless native node rather than beside `tcp` on the plugin, and
    // `http-push` rides with it: one arrow-ipc document per request is one
    // whole batch per poll, and that node has no state for a second source to
    // continue.
    let plan: [(ProcessorKind, Format, &[Connector], &[Connector]); 4] = [
        (
            ProcessorKind::Native,
            Format::Ndjson,
            &[
                Connector::Channel,
                Connector::File,
                Connector::Redb,
                Connector::Postgresql,
                Connector::Mariadb,
                Connector::Clickhouse,
                Connector::Turso,
                Connector::Saci,
                Connector::OpenTelemetry,
                Connector::OtlpLogs,
            ],
            &[
                Connector::Channel,
                Connector::File,
                Connector::Redb,
                Connector::Postgresql,
                Connector::Mariadb,
                Connector::Clickhouse,
                Connector::Turso,
                Connector::Saci,
                Connector::OpenTelemetry,
                Connector::OtlpLogs,
            ],
        ),
        (
            ProcessorKind::Wasm,
            Format::Ndjson,
            &[
                Connector::Http,
                Connector::Kafka,
                Connector::Nats,
                Connector::S3,
                Connector::OpenTelemetry,
                Connector::OtlpTraces,
            ],
            &[
                Connector::Http,
                Connector::Kafka,
                Connector::Nats,
                Connector::S3,
                Connector::OpenTelemetry,
                Connector::OtlpTraces,
            ],
        ),
        (
            ProcessorKind::Plugin,
            Format::ArrowIpc,
            &[Connector::Tcp],
            &[Connector::Tcp],
        ),
        (
            ProcessorKind::Native,
            Format::ArrowIpc,
            &[Connector::Udp, Connector::HttpPush],
            &[Connector::Udp],
        ),
    ];

    let mut codecs: Vec<String> = Vec::new();
    let mut nodes: Vec<MaxNode> = Vec::new();
    let mut links: Vec<String> = Vec::new();
    let mut source_labels = Vec::new();
    let mut sink_labels = Vec::new();
    let mut processor_labels = Vec::new();
    let mut readbacks: Vec<(String, Readback, RowKind, Vec<String>)> = Vec::new();
    let mut tcp_feeds: Vec<(String, Vec<Vec<u8>>)> = Vec::new();
    let mut udp_feeds: Vec<(String, Vec<Vec<u8>>)> = Vec::new();
    let mut http_push_feeds: Vec<(String, Vec<Vec<u8>>)> = Vec::new();
    let mut otlp_feeds: Vec<(String, Vec<Vec<u8>>)> = Vec::new();
    let mut paired: Vec<String> = Vec::new();
    let mut keepalive: Vec<SourceSide> = Vec::new();
    let mut expected_rows = 0usize;
    // Every source in the workflow gets its own id offset, so a sink's rows
    // name which source delivered them.
    let mut source_index = 0usize;

    for (index, (processor, format, sources, sinks)) in plan.into_iter().enumerate() {
        let row = processor.row();
        let live_sources: Vec<Connector> = sources
            .iter()
            .copied()
            .filter(|c| available.contains(c))
            .collect();
        let live_sinks: Vec<Connector> = sinks
            .iter()
            .copied()
            .filter(|c| available.contains(c))
            .collect();
        if live_sources.is_empty() || live_sinks.is_empty() {
            excluded.push(format!(
                "{}: no available source/sink pair for its {} rows",
                processor.label(),
                row.component()
            ));
            continue;
        }

        // Which sources feed this processor, and therefore which rows every
        // one of its sinks must hold.
        let mut fed_by: Vec<usize> = Vec::new();
        let fmt_id = format!("fmt{index}");
        codecs.push(codec_kdl(&fmt_id, format));

        let proc_id = format!("proc{index}");
        processor_labels.push(format!("{} ({})", proc_id, processor.label()));
        nodes.push(MaxNode {
            id: proc_id.clone(),
            kdl: processor_kdl(
                Case {
                    source: Connector::Channel,
                    sink: Connector::Channel,
                    format,
                    processor,
                },
                fixtures,
            )
            .replace("\"proc\"", &format!("\"{proc_id}\"")),
        });

        for connector in live_sources {
            let case = Case {
                source: connector,
                sink: connector,
                format,
                processor,
            };
            let side = prepare_source(case, &endpoints, true, source_index).await?;
            let id = format!("in_{}_{index}", connector.label());
            if let Some((bind, frames)) = side.tcp.clone() {
                tcp_feeds.push((bind, frames));
            }
            if let Some((bind, datagrams)) = side.udp.clone() {
                udp_feeds.push((bind, datagrams));
            }
            if let Some((url, documents)) = side.http_push.clone() {
                http_push_feeds.push((url, documents));
            }
            if let Some((url, bodies)) = side.otlp.clone() {
                otlp_feeds.push((url, bodies));
            }
            if let Some(workflow) = side.paired.clone() {
                paired.push(workflow);
            }
            nodes.push(MaxNode {
                id: id.clone(),
                kdl: side
                    .kdl
                    .replace("\"in\"", &format!("\"{id}\""))
                    .replace("codec=\"fmt\"", &format!("codec=\"{fmt_id}\"")),
            });
            links.push(format!("    link from=\"{id}\" to=\"{proc_id}\""));
            source_labels.push(format!("{id} ({})", connector.label()));
            expected_rows += 3;
            fed_by.push(source_index);
            source_index += 1;
            keepalive.push(side);
        }

        for connector in live_sinks {
            let case = Case {
                source: connector,
                sink: connector,
                format,
                processor,
            };
            let side = prepare_sink(case, &endpoints, true).await?;
            let id = format!("out_{}_{index}", connector.label());
            if let Some(workflow) = side.paired.clone() {
                paired.push(workflow);
            }
            nodes.push(MaxNode {
                id: id.clone(),
                kdl: side
                    .kdl
                    .replace("\"out\"", &format!("\"{id}\""))
                    .replace("codec=\"fmt\"", &format!("codec=\"{fmt_id}\"")),
            });
            links.push(format!("    link from=\"{proc_id}\" to=\"{id}\""));
            sink_labels.push(format!("{id} ({})", connector.label()));
            let mut expected: Vec<String> = fed_by
                .iter()
                .flat_map(|source| row.expected(*source))
                .collect();
            expected.sort();
            readbacks.push((id, side.readback, row, expected));
        }
    }

    if nodes.is_empty() {
        return Err("no processor could be given both a source and a sink".to_string());
    }

    let body: Vec<String> = codecs
        .into_iter()
        .chain(nodes.iter().map(|n| n.kdl.clone()))
        .chain(links.iter().cloned())
        .collect();
    let raw = format!(
        r#"mode "standalone"

node id=1 name="saci-matrix-maximal" data_dir="{}"

run "stream"

{}

workflow "maximal" {{
{}
}}

{}
http enabled=#false

observability log_level="error"
"#,
        kdl_path(dir.path()),
        encryption_block_kdl(),
        body.join("\n\n"),
        paired
            .iter()
            .map(|w| format!("{w}\n\n"))
            .collect::<String>(),
    );

    let config = ServiceConfig::from_kdl(&raw)
        .map_err(|e| format!("the maximal config must validate: {e}\n--- config ---\n{raw}"))?;

    let mut builder = ServiceBuilder::new().wasm_engine(fixtures.engine.clone());
    for node in &nodes {
        if node.kdl.contains("name=\"native-pipeline\"") {
            builder = builder.runtime(
                node.id.clone(),
                ProcessorKind::Native.row().native_pipeline(),
            );
        }
    }
    for side in &mut keepalive {
        side.holds.release();
    }
    let mut services = builder
        .build(&config)
        .map_err(|e| format!("the maximal workflow must build: {e}\n--- config ---\n{raw}"))?;
    // The maximal workflow is declared first, so it is the first service.
    let built = services.remove(0);
    let node_count = built.nodes.len();

    let cancel = CancellationToken::new();
    let helper_cancel = CancellationToken::new();
    let live = Arc::new(RwLock::new(WorkflowStats::default()));
    let helpers = futures::future::join_all(
        services
            .into_iter()
            .map(|service| service.run(helper_cancel.clone())),
    );
    let runner = built.run(RunOptions::new(cancel.clone()).live_stats(Arc::clone(&live)));
    let driver = async {
        // Every producer stays open until the run is cancelled, the way
        // `drive_tcp_stream` holds its one socket. A `saci` source answers a
        // hello with an accept frame, so a producer that closed as soon as it
        // had written would take a reset back and lose the session before the
        // data frame was read.
        let mut producers = Vec::with_capacity(tcp_feeds.len());
        for (bind, frames) in &tcp_feeds {
            let mut producer = connect_tls_tcp(bind, &endpoints.local_tls).await?;
            for frame in frames {
                tokio::io::AsyncWriteExt::write_all(&mut producer, frame)
                    .await
                    .map_err(|e| format!("write frame: {e}"))?;
            }
            let _ = tokio::io::AsyncWriteExt::flush(&mut producer).await;
            producers.push(producer);
        }
        // A datagram producer needs no connection and the factory's socket is
        // already bound, so each feed's datagrams go out in one pass. The
        // socket stays open with the tcp producers so nothing resets a peer
        // the source might echo to.
        let udp_producer = tokio::net::UdpSocket::bind("127.0.0.1:0")
            .await
            .map_err(|e| format!("bind a producer for the udp sources: {e}"))?;
        for (bind, datagrams) in &udp_feeds {
            for datagram in datagrams {
                udp_producer
                    .send_to(datagram, bind)
                    .await
                    .map_err(|e| format!("send datagram to {bind}: {e}"))?;
            }
        }
        // One request per document, answered `202` once every batch it held is
        // queued. The listener is bound by the factory, so a request sent
        // before the accept loop starts waits in the backlog the way a tcp
        // connection does.
        let push_client = &endpoints.local_tls.http_client;
        for (url, documents) in &http_push_feeds {
            for document in documents {
                let response = tokio::time::timeout(
                    Duration::from_secs(10),
                    push_client.post(url).body(document.clone()).send(),
                )
                .await
                .map_err(|_| format!("posting a document to {url} timed out"))?
                .map_err(|e| format!("post a document to {url}: {e}"))?;
                if response.status().as_u16() != 202 {
                    return Err(format!(
                        "{url} answered {}, expected 202 Accepted",
                        response.status()
                    ));
                }
            }
        }
        // An OTLP request is answered `200`, the success response of the
        // specification, rather than the `202` a document listener uses.
        for (url, bodies) in &otlp_feeds {
            for body in bodies {
                let response = tokio::time::timeout(
                    Duration::from_secs(10),
                    push_client.post(url).body(body.clone()).send(),
                )
                .await
                .map_err(|_| format!("posting a body to {url} timed out"))?
                .map_err(|e| format!("post a body to {url}: {e}"))?;
                if response.status().as_u16() != 200 {
                    return Err(format!(
                        "{url} answered {}, expected 200",
                        response.status()
                    ));
                }
            }
        }
        // Wait for every source's rows before cancelling. The ceiling is a
        // bound on that wait, not an expectation of it: reaching it is not an
        // error, and it normally is reached.
        //
        // This reads the runner's live snapshot, which `run_stream` publishes
        // after an item only once 100 ms have passed since the last publish,
        // plus once at exit. Every source here is seeded before the run, so
        // the rotation delivers all of them back to back and the last items
        // land inside one throttle window: the snapshot can stop well short
        // of `expected_rows` (measured: 12 of 24) and no amount of waiting
        // advances it, because nothing further is coming. The settle loop
        // below is what ends the run, and the assertions are made against the
        // final stats the runner returns, which are exact either way.
        //
        // Measured: the snapshot stops advancing about a second into the run,
        // after the case sweep has already had the containers warm for
        // minutes. The ceiling is what this workflow costs, so it is set for
        // a loaded host rather than for a poll window: the serial rotation
        // never pays one here, because it stalls on the first source with
        // nothing pending (`channel`, on its second visit) until cancellation.
        await_stats(&live, Duration::from_secs(60), |stats| {
            stats.rows_processed >= expected_rows as u64
        })
        .await;
        // The publish throttle hides the last items, so the run is given a
        // window in which nothing more arrives rather than being cut at the
        // first sight of the last row.
        let mut settled = 0u32;
        let mut last = 0u64;
        while settled < 20 {
            let seen = live.read().await.sink_batches_written;
            if seen == last {
                settled += 1;
            } else {
                settled = 0;
                last = seen;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        drop(producers);
        cancel.cancel();
        Ok::<(), String>(())
    };
    let (result, helper_results, driven) = tokio::join!(runner, helpers, driver);
    driven?;
    for helper in helper_results {
        helper.map_err(|e| format!("a paired channel workflow failed: {e}"))?;
    }
    let stats = result.map_err(|e| format!("the maximal run failed: {e}"))?;

    // Every sink must hold exactly the rows of every source feeding its
    // processor, and no others. Each source seeds its three rows offset by
    // `SOURCE_ID_STRIDE`, so a source that silently delivered nothing fails
    // here even when every other source's rows are present, and neither an
    // upserting PostgreSQL sink nor the HTTP readback's repeated-document rule
    // can collapse two sources onto one row. The comparison is on sorted
    // multisets because the rotation's arrival order is not part of the
    // contract.
    let mut delivered = Vec::new();
    let mut shortfalls = Vec::new();
    for (id, readback, row, expected) in readbacks {
        let mut rows = read_back(readback, row, false).await?;
        rows.sort();
        if rows != expected {
            shortfalls.push(format!("{id}: holds {rows:?}, expected {expected:?}"));
        }
        delivered.push((id, rows.len()));
    }
    // Exact, and immune to a sink-side collapse: every declared source must
    // have had its three rows ingested. A source that silently delivered
    // nothing fails here even when every sink holds rows from the others.
    if stats.rows_processed != expected_rows as u64 {
        shortfalls.push(format!(
            "ingestion: {} row(s) processed, expected {expected_rows}",
            stats.rows_processed
        ));
    }
    if !shortfalls.is_empty() || stats.iteration_errors != 0 {
        return Err(format!(
            "the maximal workflow did not deliver every source's rows to every sink: [{}]; \
             {} row(s) processed, {} error(s)\n--- config ---\n{raw}",
            shortfalls.join("; "),
            stats.rows_processed,
            stats.iteration_errors
        ));
    }
    drop(keepalive);

    Ok(MaximalReport {
        nodes: node_count,
        links: links.len(),
        sources: source_labels,
        sinks: sink_labels,
        processors: processor_labels,
        excluded,
        delivered,
        elapsed: started.elapsed(),
    })
}
