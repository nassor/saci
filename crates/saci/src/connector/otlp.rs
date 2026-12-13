//! The OTLP connector (`otlp-metrics`, `otlp-logs`, `otlp-traces`):
//! OpenTelemetry signals over OTLP/HTTP.
//!
//! [`Source`]: crate::io::Source
//! [`Sink`]: crate::io::Sink
//!
//! `OtlpMetricsSource`, `OtlpLogsSource`, and `OtlpTracesSource` read
//! OTLP/HTTP metrics, logs, and trace spans into Arrow rows, either by
//! listening for requests or by reading a url; `OtlpMetricsSink`,
//! `OtlpLogsSink`, and `OtlpTracesSink` post batches back out as OTLP/HTTP
//! requests. All six speak Protobuf and JSON with no external codec: an OTLP
//! request is the wire format, so this module owns its decoding and encoding.
//!
//! # Source modes
//!
//! - `kind="push"` (the default): a listener. `bind` defaults to `127.0.0.1:4318`,
//!   the standard OTLP/HTTP port, and `path` to the signal's standard path:
//!   `/v1/metrics`, `/v1/logs` or `/v1/traces`. The top-level
//!   `bind`, `path`, `auth`, `buffer` and `max_body_bytes` keys are the
//!   shorthand for this mode, so a config that needs nothing else declares no
//!   `mode` block at all.
//! - `kind="pull"`: `url` is read once, or every `interval_ms`. With
//!   `stop_at_end` the source reaches EOF after one read, which is what makes
//!   it drivable by the batch runner; without it the source is live and only
//!   the stream runner drives it.
//!
//! # Rows
//!
//! Each signal has its own Arrow view, under its canonical columns or under
//! the `field` entries a config declares:
//!
//! - metrics: one row per data point, the ten columns of
//!   `schema::metrics_schema`. `schema` documents how a declared schema is
//!   filled, which attribute keys are reserved, and what the view does not
//!   carry.
//! - logs: one row per log record, the fourteen columns of
//!   `logs::logs_schema`.
//! - traces: one row per span, the seventeen columns of
//!   `traces::traces_schema`.
//!
//! # Sink exports
//!
//! A `url` that already ends in the signal's standard path (`/v1/metrics`,
//! `/v1/logs` or `/v1/traces`) is kept; any other url gets it appended, so
//! both `http://collector:4318` and `http://collector:4318/v1/metrics` work.
//! `encoding` picks the body, `metric_name` names a batch with no name column,
//! `service_name` becomes the `service.name` resource attribute, and
//! `batch_rows` caps how many rows one export carries.
//!
//! # Cargo features
//!
//! - `tracing`: emit `tracing` events for what a run cannot see otherwise, such
//!   as the data points an Arrow view has no home for.

#![deny(missing_docs)]

/// The name this connector registers under and a config's `connector` property selects.
///
/// Unrelated to [`schema`]'s `NAME` column constant: this is the connector
/// name, not a metric column.
pub const NAME: &str = "otlp-metrics";

pub mod config;
pub mod factory;
pub mod logs;
pub mod schema;
pub mod sink;
pub mod source;
pub mod traces;

pub use config::{
    AuthConfig, Encoding, OtlpLogsSinkConfig, OtlpLogsSourceConfig, OtlpMetricsSinkConfig,
    OtlpMetricsSourceConfig, OtlpTracesSinkConfig, OtlpTracesSourceConfig, PullMode, PushMode,
    SourceMode,
};
pub use factory::OtlpMetricsConnector;
pub use logs::{LOGS_NAME, OtlpLogsConnector, OtlpLogsSink, OtlpLogsSource, logs_schema};
pub use sink::OtlpMetricsSink;
pub use source::OtlpMetricsSource;
pub use traces::{
    OtlpTracesConnector, OtlpTracesSink, OtlpTracesSource, TRACES_NAME, traces_schema,
};

use std::sync::LazyLock;

/// The workspace's `aws-lc-rs` crypto provider, installed on first force.
///
/// Process global and idempotent: a provider another crate installed first, or
/// a racing install from another thread, is left in place.
static AWS_LC_RS_PROVIDER: LazyLock<()> = LazyLock::new(|| {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
});

/// Install the `aws-lc-rs` provider, once per process.
///
/// Every rustls-backed client this crate builds goes through here first, so
/// reqwest's "no process-level CryptoProvider" panic, which its
/// `rustls-no-provider` feature leaves reachable, cannot be.
pub(crate) fn install_aws_lc_rs() {
    LazyLock::force(&AWS_LC_RS_PROVIDER);
}
