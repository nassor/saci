//! The connector/codec/processor matrix, one test per slice.
//!
//! Every `{source connector, sink connector, byte format, processor runtime}`
//! combination is built from KDL, assembled through the real factory registry,
//! run through the real standalone or stream runner, and asserted against the
//! capability table in [`matrix`].
//!
//! The `live` module holds one test per `{source, processor, format}` slice,
//! named `live::<source>::<processor>::<format>`, each running its source
//! against every sink, plus `live::maximal::workflow`. nextest runs every test
//! in its own process, so the slices run in parallel; none of them starts a
//! container. They read the Kafka, NATS, PostgreSQL, MariaDB and MySQL, S3 and
//! ClickHouse endpoints from the `SACI_MATRIX_*` variables `cargo xtask matrix` sets
//! after starting one container per resource for the whole run, and skip the
//! cases that need a resource whose variable is unset.
//!
//! ```bash
//! cargo xtask matrix                                 # every slice
//! cargo xtask matrix -E 'test(/^live::kafka::/)'     # one source's slices
//! ```
//!
//! Every live test is `#[ignore]`d and reached only through the `matrix`
//! nextest profile the task selects; the other tests here are Docker-free and
//! run under every profile.

#![cfg(all(
    feature = "connector-channel",
    feature = "connector-clickhouse",
    feature = "connector-file",
    feature = "connector-http",
    feature = "connector-kafka",
    feature = "connector-mariadb",
    feature = "connector-nats",
    feature = "connector-otlp",
    feature = "connector-peer",
    feature = "connector-postgresql",
    feature = "connector-redb",
    feature = "connector-s3",
    feature = "connector-tcp",
    feature = "connector-turso",
    feature = "connector-udp",
    feature = "plugin-host",
    feature = "service",
    feature = "codec-avro",
    feature = "codec-csv",
    feature = "codec-parquet",
    feature = "wasm-host",
    feature = "crypto"
))]

use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use saci::codec::{ConfigMap, ConfigValue, unsupported};
use saci::error::SaciError;
use saci::service::ServiceBuilder;

#[path = "common/matrix.rs"]
mod matrix;

use matrix::{
    CONNECTORS, Case, Connector, FORMATS, Fixtures, Format, PORT_BLOCK, PORT_RANGE_END,
    PORT_RANGE_START, PORT_SLOTS, PROCESSORS, PortHolds, PrivateTemp, ProcessorKind, Report,
    Resources, claim_port, run_case, run_maximal, slot_blocks,
};

/// Run one slice and fail on any case that missed its expectation.
///
/// Every case of the slice runs at once: `PipelineRuntime` is `?Send`, so
/// `join_all` polls them all on this one task, and a slice has at most one
/// case per sink.
async fn run_slice(source: Connector, processor: ProcessorKind, format: Format) {
    let _temp = PrivateTemp::install();
    let started = Instant::now();
    let fixtures = Fixtures::resolve().expect("processor fixtures");
    if processor == ProcessorKind::Wasm {
        fixtures
            .compile_wasm()
            .expect("smoketest component compiles");
    }
    let resources = Resources::connect().await;
    println!("resources: {}", resources.describe());

    let reports = futures::future::join_all(
        Case::slice(source, processor, format)
            .into_iter()
            .map(|case| run_case(case, &resources, &fixtures)),
    )
    .await;
    let report = Report::new(reports, started.elapsed());
    report.print();

    let failures = report.failures();
    let named = failures
        .iter()
        .map(|c| format!("  {} [{}]: {}", c.name(), c.outcome.label(), c.detail))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        failures.is_empty(),
        "{} of {} matrix cases did not meet their expectation:\n{named}",
        failures.len(),
        report.cases.len()
    );
}

/// One module per source, one per processor inside it, one test per format
/// inside that. Each list also becomes a constant, which
/// [`every_slice_has_a_test`] compares against the matrix's own dimensions.
macro_rules! live_slices {
    (
        sources: [$($source:ident => $connector:ident),* $(,)?],
        processors: $processors:tt,
        formats: $formats:tt $(,)?
    ) => {
        pub const SOURCES: &[Connector] = &[$(Connector::$connector),*];
        pub const PROCESSORS: &[ProcessorKind] = live_slices!(@list ProcessorKind $processors);
        pub const FORMATS: &[Format] = live_slices!(@list Format $formats);
        $(
            pub mod $source {
                use super::*;
                live_slices!(@processors $connector $processors $formats);
            }
        )*
    };
    (@list $kind:ident [$($name:ident => $variant:ident),* $(,)?]) => {
        &[$($kind::$variant),*]
    };
    (@processors $connector:ident [$($processor:ident => $kind:ident),* $(,)?] $formats:tt) => {
        $(
            pub mod $processor {
                use super::*;
                live_slices!(@formats $connector $kind $formats);
            }
        )*
    };
    (@formats $connector:ident $kind:ident [$($format:ident => $variant:ident),* $(,)?]) => {
        $(
            #[tokio::test(flavor = "multi_thread")]
            #[ignore = "needs the containers `cargo xtask matrix` starts"]
            async fn $format() {
                run_slice(Connector::$connector, ProcessorKind::$kind, Format::$variant).await;
            }
        )*
    };
}

/// The Docker-backed tests, reached through `cargo xtask matrix`.
mod live {
    use super::*;

    live_slices! {
        sources: [
            channel => Channel,
            file => File,
            http => Http,
            http_listen => HttpPush,
            tcp => Tcp,
            udp => Udp,
            peer => Saci,
            kafka => Kafka,
            nats => Nats,
            postgresql => Postgresql,
            mariadb => Mariadb,
            clickhouse => Clickhouse,
            s3 => S3,
            turso => Turso,
            redb => Redb,
            otlp_logs => OtlpLogs,
            otlp_metrics => OpenTelemetry,
            otlp_traces => OtlpTraces,
        ],
        processors: [native => Native, wasm => Wasm, plugin => Plugin],
        formats: [
            none => None,
            arrow_ipc => ArrowIpc,
            avro => Avro,
            csv => Csv,
            ndjson => Ndjson,
            parquet => Parquet,
        ],
    }

    /// The maximal workflow: every available source, every processor runtime
    /// and every available sink in one stream-mode workflow.
    pub mod maximal {
        use super::*;

        #[tokio::test(flavor = "multi_thread")]
        #[ignore = "needs the containers `cargo xtask matrix` starts"]
        async fn workflow() {
            let _temp = PrivateTemp::install();
            let fixtures = Fixtures::resolve().expect("processor fixtures");
            fixtures
                .compile_wasm()
                .expect("smoketest component compiles");
            let resources = Resources::connect().await;
            println!("resources: {}", resources.describe());
            let report = run_maximal(&resources, &fixtures)
                .await
                .expect("the maximal workflow must build and deliver rows");
            report.print();
        }
    }
}

/// Temporary files land in a directory named for the process, and it is gone
/// once the last guard drops.
///
/// The slices run in parallel processes, and `tempfile` seeds its name
/// generator from the clock and the thread id alone, so processes released
/// together draw the same names; see [`PrivateTemp`].
#[test]
fn temp_files_stay_out_of_the_shared_temp_directory() {
    let private = std::env::temp_dir().join(format!("saci-matrix-{}", std::process::id()));
    {
        let _temp = PrivateTemp::install();
        let file = tempfile::NamedTempFile::new().expect("temp file");
        let dir = tempfile::tempdir().expect("temp dir");
        assert_eq!(file.path().parent(), Some(private.as_path()));
        assert_eq!(dir.path().parent(), Some(private.as_path()));
        tempfile::tempfile().expect("unnamed temp file");
    }
    assert!(
        !private.exists(),
        "{} outlived its last guard",
        private.display()
    );
}

/// Every `{source, processor, format}` slice of the matrix has a live test.
///
/// The live tests are generated from hand-written lists, because a test name
/// has to be an identifier. A connector, runtime or format added to the
/// matrix's dimensions and not to those lists would compile, and no test
/// would ever run its slices.
#[test]
fn every_slice_has_a_test() {
    let mut sources = live::SOURCES.to_vec();
    sources.sort_unstable();
    let mut expected = CONNECTORS.to_vec();
    expected.sort_unstable();
    assert_eq!(
        sources, expected,
        "connector_matrix.rs's live_slices! sources must list every entry of CONNECTORS"
    );

    let labels = |kinds: &[ProcessorKind]| {
        let mut labels: Vec<&str> = kinds.iter().map(|kind| kind.label()).collect();
        labels.sort_unstable();
        labels
    };
    assert_eq!(
        labels(live::PROCESSORS),
        labels(&PROCESSORS),
        "connector_matrix.rs's live_slices! processors must list every entry of PROCESSORS"
    );

    let labels = |formats: &[Format]| {
        let mut labels: Vec<&str> = formats.iter().map(|format| format.label()).collect();
        labels.sort_unstable();
        labels
    };
    assert_eq!(
        labels(live::FORMATS),
        labels(&FORMATS),
        "connector_matrix.rs's live_slices! formats must list every entry of FORMATS"
    );
}

/// The registered connectors `ServiceBuilder::new` wires up must match
/// this file's own [`CONNECTORS`]/[`FORMATS`] dimension lists exactly.
///
/// Every [`CONNECTORS`] entry names one registered connector through
/// `Connector::name`; `http-listen` serves a source and no sink, which
/// `Connector::has_sink` records and the sink-enumerating lists filter on.
///
/// Without this test, registering one more connector or codec
/// format compiles and runs clean: the matrix simply never builds a case for
/// it. This test builds the real registry the way [`run_case`] does and
/// compares its shape against the matrix's own lists, so a connector
/// registered outside them fails here instead of silently losing coverage.
///
/// [`Registry`] and [`CodecRegistry`] both enumerate what they hold:
/// `Registry::names` and [`CodecRegistry::names`] each answer with a sorted
/// list of registered keys, so both dimensions are compared as name sets. A
/// count would pass a connector renamed or swapped for another, which is
/// exactly the coverage this test exists to pin.
///
/// Docker-free and not `#[ignore]`d: it inspects the registry alone, with no
/// config, container, or running service involved.
///
/// [`Registry`]: saci::service::Registry
/// [`CodecRegistry`]: saci::codec::CodecRegistry
/// [`CodecRegistry::names`]: saci::codec::CodecRegistry::names
#[test]
fn dimensions_cover_the_registry() {
    let builder = ServiceBuilder::new();
    let registry = builder.registry();

    let connector_names = registry.names();
    let mut expected_connectors: Vec<&str> =
        CONNECTORS.iter().copied().map(Connector::name).collect();
    expected_connectors.sort_unstable();
    assert_eq!(
        connector_names, expected_connectors,
        "ServiceBuilder::new registered connectors {connector_names:?} but \
         common/matrix.rs's CONNECTORS names {expected_connectors:?}; a connector was \
         registered outside that array (or one listed there no longer registers under that \
         name); update CONNECTORS and Connector::name to match",
    );

    let mut expected_formats: Vec<&str> = FORMATS
        .iter()
        .copied()
        .map(Format::label)
        .filter(|label| *label != "none")
        .collect();
    expected_formats.sort_unstable();
    let actual_formats = registry.codecs().names();
    assert_eq!(
        actual_formats, expected_formats,
        "ServiceBuilder::new registered codec formats {actual_formats:?} but \
         common/matrix.rs's FORMATS names {expected_formats:?}; add the missing format's key to \
         FORMATS (or drop a stale entry) so the matrix covers every registered format",
    );
}

/// A one-column, one-row batch. `Codec::encode_messages` needs a batch to
/// answer at all, and a single non-null `Int64` column is what every format
/// with an encoder can write.
fn probe_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1i64]))])
        .expect("probe batch matches its own schema")
}

/// Is `err` the `Codec` contract's refusal of `capability`, rather than a
/// real failure from a format that does implement it?
///
/// A codec that has the method answers: `Ok`, or its own error. Only the
/// trait's default body produces `unsupported`, so that exact message is what
/// separates "no such surface" from "surface present, this input rejected".
fn refuses(err: &SaciError, format: &str, capability: &str) -> bool {
    err.message() == unsupported(format, capability).message()
}

/// Every registered codec's [`Codec::message_shape`] must agree
/// with whether it really answers both message calls.
///
/// `message_shape()` is a declaration, and six connector call sites
/// (`KafkaSource`, `KafkaSink`, `NatsSource`, `NatsSink`, `TcpSource`,
/// `TcpSink`) refuse a config at *build* time on its `is_none()`. Nothing in
/// the type system ties that declaration to the methods: a codec
/// declaring `Some` without an encoder passes a message sink's gate and fails
/// on the first batch, and one declaring `None` with both methods is refused
/// for no reason. This test is what ties them together, for every codec
/// the registry can build.
///
/// The surfaces are probed rather than read off each `impl` block: calling
/// both methods and asking whether the answer is the contract's [`unsupported`]
/// refusal is the only check that cannot be fooled by an override that forwards
/// to a default.
///
/// One `message_shape()` answers for both directions, so a codec that
/// implements exactly one of the two message methods cannot be declared
/// honestly at all; that is the first assertion, and it fails loudly instead of
/// letting a half surface hide behind `None`.
///
/// Docker-free and not `#[ignore]`d, like [`dimensions_cover_the_registry`]: it
/// builds codecs straight from the registry, with no config, container or
/// running service involved.
///
/// [`Codec`]: saci::codec::Codec
/// [`Codec::message_shape`]: saci::codec::Codec::message_shape
/// [`unsupported`]: saci::codec::unsupported
#[test]
fn message_shape_agrees_with_the_message_surface() {
    let builder = ServiceBuilder::new();
    let codecs = builder.registry().codecs();
    let batch = probe_batch();

    for format in codecs.names() {
        let codec = codecs
            .get(format)
            .expect("a format the registry lists resolves to its factory")
            .build(&ConfigValue::Object(ConfigMap::new()))
            .unwrap_or_else(|e| panic!("codec '{format}' builds from empty config: {e}"));

        let decodes = match codec.open_message_decoder(batch.schema()) {
            Ok(_) => true,
            Err(e) => !refuses(&e, format, "decoding discrete messages"),
        };
        let encodes = match codec.encode_messages(&batch) {
            Ok(_) => true,
            Err(e) => !refuses(&e, format, "encoding discrete messages"),
        };
        let declared = codec.message_shape();

        assert_eq!(
            decodes, encodes,
            "codec '{format}' implements open_message_decoder={decodes} and \
             encode_messages={encodes}: half a message surface. One message_shape() answers \
             for both directions, so no declaration describes this codec; implement the \
             missing method, or make message_shape() direction-aware and split the connector \
             gates that read it",
        );
        assert_eq!(
            declared.is_some(),
            decodes,
            "codec '{format}' declares message_shape()={declared:?} but implements \
             open_message_decoder={decodes} and encode_messages={encodes}; a message connector \
             refuses a config at build on message_shape().is_none(), so a Some declaration \
             without the methods fails on the first batch and a None declaration with them \
             refuses a config that would work. Fix whichever of the two is wrong in \
             the `{format}` codec (feature `codec-{format}`)",
        );
    }
}

/// Every port `slot` would try, in the order it tries them, when the host
/// refuses all of them.
fn ports_tried(slot: u16, start: u16) -> Vec<u16> {
    let mut tried = Vec::new();
    let refused = claim_port(slot, start, |port| {
        tried.push(port);
        None::<()>
    });
    assert!(
        refused.is_err(),
        "no port was claimable, yet one was handed out"
    );
    tried
}

/// Two nextest slots running at once must never be handed the same port,
/// whichever round of blocks either one has reached.
#[test]
fn port_slots_never_share_a_port() {
    let mut owner = std::collections::HashMap::new();
    for slot in 0..PORT_SLOTS {
        let ports = ports_tried(slot, 0);
        assert!(!ports.is_empty(), "slot {slot} has no port to try");
        for port in ports {
            assert!(
                (PORT_RANGE_START..PORT_RANGE_END).contains(&port),
                "slot {slot} claims port {port}, outside {PORT_RANGE_START}..{PORT_RANGE_END}"
            );
            if let Some(other) = owner.insert(port, slot) {
                panic!("slots {other} and {slot} both claim port {port}");
            }
        }
    }
}

/// A host that reserves a slot's whole block (Windows does, for Hyper-V and
/// Docker Desktop) moves the slot on to a block of a later round, and a
/// partly reserved one leaves the search to wrap round the block it is in.
#[test]
fn a_reserved_block_moves_the_slot_on() {
    let slot = 3;
    let blocks: Vec<u16> = slot_blocks(slot).collect();
    assert!(blocks.len() >= 2, "a slot needs a block to move on to");

    let (port, ()) = claim_port(slot, 17, |port| (port >= blocks[1]).then_some(()))
        .expect("the second block is free");
    assert_eq!(
        port,
        blocks[1] + 17,
        "the search starts at `start` in the block"
    );

    let (port, ()) = claim_port(slot, 100, |port| (port - blocks[0] < 13).then_some(()))
        .expect("the first 13 ports of the block are free");
    assert_eq!(port, blocks[0], "the search wraps round the block");
}

/// A port a case holds is not claimed again while it is held, so the cases of
/// one slice, all pending at once, get a port each, and once a block is full
/// the slot moves on to the next one rather than sharing.
#[test]
fn a_held_port_is_claimed_once() {
    let slot = 0;
    let blocks: Vec<u16> = slot_blocks(slot).collect();
    let capacity = blocks.len() * usize::from(PORT_BLOCK);
    let mut held = std::collections::HashSet::new();
    let mut claimed = Vec::new();
    for _ in 0..capacity {
        // The worst case: every claim starts at the same place.
        let (port, ()) = claim_port(slot, 0, |port| held.insert(port).then_some(()))
            .expect("a free port is left");
        claimed.push(port);
    }
    assert_eq!(held.len(), capacity, "a port was claimed twice");
    assert_eq!(
        claimed[usize::from(PORT_BLOCK)],
        blocks[1],
        "a full block did not move the slot to its next block"
    );

    let exhausted = claim_port(slot, 0, |port| held.insert(port).then_some(()));
    assert!(
        exhausted.is_err_and(|e| e.contains("slot 0")),
        "a slot with every port held still got one, or the error does not name the slot"
    );
}

/// More test threads than slots is an error that names the limit, never a
/// port from another slot's block.
#[test]
fn a_slot_past_the_last_block_is_refused() {
    let refused = claim_port(PORT_SLOTS, 0, |_| Some(()));
    assert!(
        refused.is_err_and(|e| e.contains(&PORT_SLOTS.to_string())),
        "slot {PORT_SLOTS} was handed a port"
    );
}

/// What [`PortHolds`] exists for: a claimed port stays unbindable, on both
/// protocols, until `release`, so nothing can take it between the claim and
/// the factory's bind.
#[test]
fn a_claimed_port_stays_bound_until_released() {
    let mut holds = PortHolds::default();
    let tcp = holds.tcp().expect("a tcp port");
    let other = holds.tcp().expect("a second tcp port");
    let udp = holds.udp().expect("a udp port");
    assert_ne!(tcp, other, "two held ports are the same port");

    let bind = |addr: &str| addr.parse::<std::net::SocketAddr>().expect("an address");
    assert!(
        std::net::TcpListener::bind(bind(&tcp)).is_err(),
        "{tcp} could be bound while held"
    );
    assert!(
        std::net::UdpSocket::bind(bind(&udp)).is_err(),
        "{udp} could be bound while held"
    );
    holds.release();
}
