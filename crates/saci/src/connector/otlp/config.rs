//! The configuration both halves read from their node's `config` table.
//!
//! Every struct carries `#[serde(deny_unknown_fields)]`, so an unexpected key
//! is a configuration error rather than a silently ignored one.

use std::collections::HashMap;

use crate::error::SaciError;
use serde::Deserialize;

/// The standard OTLP/HTTP listen address.
pub const DEFAULT_BIND: &str = "127.0.0.1:4318";

/// The OTLP/HTTP path one body of metrics is posted to.
pub const DEFAULT_PATH: &str = "/v1/metrics";

/// The OTLP/HTTP path one body of logs is posted to.
pub const DEFAULT_LOGS_PATH: &str = "/v1/logs";

/// The OTLP/HTTP path one body of traces is posted to.
pub const DEFAULT_TRACES_PATH: &str = "/v1/traces";

/// How many requests may wait for the runner before a sender waits with them.
pub const DEFAULT_BUFFER: usize = 64;

/// The largest body either mode reads, in bytes.
pub const DEFAULT_MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

/// How often a pull mode reads its url.
pub const DEFAULT_INTERVAL_MS: u64 = 10_000;

/// How long a sink waits for a response.
pub const DEFAULT_TIMEOUT_MS: u64 = 10_000;

/// How many rows one export carries.
pub const DEFAULT_BATCH_ROWS: usize = 8_192;

/// The body encoding an OTLP/HTTP node speaks.
#[derive(Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Encoding {
    /// `application/x-protobuf`, the encoding every OTLP/HTTP client speaks
    /// and the one an empty `content-type` means.
    #[default]
    Protobuf,
    /// `application/json`.
    Json,
}

/// A bearer token a push mode requires of every request.
#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    /// The token, compared in constant time.
    pub bearer: String,
}

/// The push mode: a listener an OTLP/HTTP client posts to.
#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PushMode {
    /// The address to listen on.
    #[serde(default = "default_bind")]
    pub bind: String,
    /// The path a body is posted to. Empty means the signal's own path:
    /// `/v1/metrics`, `/v1/logs` or `/v1/traces`.
    #[serde(default)]
    pub path: String,
    /// How many requests may wait for the runner.
    #[serde(default = "default_buffer")]
    pub buffer: usize,
    /// The bearer token every request must present.
    #[serde(default)]
    pub auth: Option<AuthConfig>,
    /// The largest body accepted.
    #[serde(default = "default_max_body_bytes")]
    pub max_body_bytes: usize,
    /// Optional TLS / mutual-TLS server configuration (`rustls`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<crate::tls::ServerTlsConfig>,
}

/// The pull mode: a url read once or on an interval.
#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PullMode {
    /// The url a body is read from.
    pub url: String,
    /// How long to wait between reads. Ignored when `stop_at_end` is set.
    #[serde(default = "default_interval_ms")]
    pub interval_ms: u64,
    /// Headers to send with every read.
    #[serde(default)]
    pub headers: HashMap<String, String>,
    /// Whether to read once and finish, rather than reading on an interval.
    #[serde(default)]
    pub stop_at_end: bool,
    /// The largest body accepted.
    #[serde(default = "default_max_body_bytes")]
    pub max_body_bytes: usize,
    /// Optional TLS / mutual-TLS client configuration (`rustls`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<crate::tls::ClientTlsConfig>,
}

/// The read strategy of one source.
#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SourceMode {
    /// Listen for OTLP/HTTP bodies.
    Push(PushMode),
    /// Read a url that answers one body.
    Pull(PullMode),
}

impl SourceMode {
    /// The mode's own name, for messages.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Push(_) => "push",
            Self::Pull(_) => "pull",
        }
    }

    /// Whether the source reaches EOF on its own, which decides whether only
    /// the stream runner may drive it.
    pub fn is_live(&self) -> bool {
        match self {
            // A listener has no last request.
            Self::Push(_) => true,
            Self::Pull(pull) => !pull.stop_at_end,
        }
    }
}

/// Configuration for the metrics source.
///
/// Every field has a default, so a config that needs only the standard
/// listener declares nothing at all.
#[derive(Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OtlpMetricsSourceConfig {
    /// The listen address of the push mode, when no `mode` block is given.
    #[serde(default)]
    pub bind: Option<String>,
    /// The path of the push mode, when no `mode` block is given.
    #[serde(default)]
    pub path: Option<String>,
    /// The read strategy. Absent means `push`.
    #[serde(default)]
    pub mode: Option<SourceMode>,
    /// The bearer token of the push mode, when no `mode` block is given.
    #[serde(default)]
    pub auth: Option<AuthConfig>,
    /// How many requests may wait for the runner, when no `mode` block is
    /// given.
    #[serde(default)]
    pub buffer: Option<usize>,
    /// The largest body accepted, when no `mode` block is given.
    #[serde(default)]
    pub max_body_bytes: Option<usize>,
    /// Optional TLS / mutual-TLS server configuration for push shorthand.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<crate::tls::ServerTlsConfig>,
}

impl OtlpMetricsSourceConfig {
    /// The read strategy, with the top-level shorthand filled in.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when a shorthand key and a `mode`
    /// block are both present, or when a value is not usable.
    pub fn resolve_mode(&self, what: &str) -> Result<SourceMode, SaciError> {
        self.resolve_mode_with_default(what, DEFAULT_PATH)
    }

    pub(crate) fn resolve_mode_with_default(
        &self,
        what: &str,
        default_path: &str,
    ) -> Result<SourceMode, SaciError> {
        let shorthand = self.bind.is_some()
            || self.path.is_some()
            || self.auth.is_some()
            || self.buffer.is_some()
            || self.max_body_bytes.is_some()
            || self.tls.is_some();
        if self.mode.is_some() && shorthand {
            return Err(SaciError::configuration(format!(
                "{what}: bind, path, auth, buffer, max_body_bytes and tls belong to the push mode, and a \
                 'mode' block sets them for whichever kind it names"
            )));
        }
        // `buffer` is the connector's one lenient key: a value below one would
        // deadlock the listener, so it is clamped rather than refused, the way
        // `tcp`, `udp` and `http-push` clamp it.
        let mode = match &self.mode {
            Some(mode) => {
                let mut mode = mode.clone();
                // `PushMode::path` has no default of its own, because the path
                // that fits depends on the signal this source carries.
                if let SourceMode::Push(push) = &mut mode
                    && push.path.is_empty()
                {
                    push.path = default_path.to_string();
                }
                mode
            }
            None => SourceMode::Push(PushMode {
                bind: self.bind.clone().unwrap_or_else(default_bind),
                path: self
                    .path
                    .clone()
                    .unwrap_or_else(|| default_path.to_string()),
                buffer: self.buffer.unwrap_or(DEFAULT_BUFFER).max(1),
                auth: self.auth.clone(),
                max_body_bytes: self.max_body_bytes.unwrap_or(DEFAULT_MAX_BODY_BYTES),
                tls: self.tls.clone(),
            }),
        };
        validate_source_mode(what, &mode)?;
        Ok(mode)
    }
}

pub(crate) fn validate_source_mode(what: &str, mode: &SourceMode) -> Result<(), SaciError> {
    match mode {
        SourceMode::Push(push) => {
            if push.buffer == 0 {
                return Err(SaciError::configuration(format!(
                    "{what}: mode.buffer must be at least 1"
                )));
            }
            if push.max_body_bytes == 0 {
                return Err(SaciError::configuration(format!(
                    "{what}: mode.max_body_bytes must be at least 1"
                )));
            }
            if let Some(auth) = &push.auth
                && auth.bearer.is_empty()
            {
                return Err(SaciError::configuration(format!(
                    "{what}: mode.auth.bearer must not be empty"
                )));
            }
            if !push.path.starts_with('/') {
                return Err(SaciError::configuration(format!(
                    "{what}: mode.path must start with '/', and it is '{}'",
                    push.path
                )));
            }
        }
        SourceMode::Pull(pull) => {
            if !pull.url.starts_with("http://") && !pull.url.starts_with("https://") {
                return Err(SaciError::configuration(format!(
                    "{what}: mode.url must start with 'http://' or 'https://', and it is '{}'",
                    pull.url
                )));
            }
            if pull.interval_ms == 0 && !pull.stop_at_end {
                return Err(SaciError::configuration(format!(
                    "{what}: mode.interval_ms must be at least 1 when the pull mode repeats"
                )));
            }
            if pull.max_body_bytes == 0 {
                return Err(SaciError::configuration(format!(
                    "{what}: mode.max_body_bytes must be at least 1"
                )));
            }
        }
    }
    Ok(())
}

/// Configuration for the OTLP logs source (`otlp-logs`).
///
/// Mirrors [`OtlpMetricsSourceConfig`] with default push path `"/v1/logs"`.
#[derive(Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OtlpLogsSourceConfig {
    /// The listen address of the push mode, when no `mode` block is given.
    #[serde(default)]
    pub bind: Option<String>,
    /// The path of the push mode, when no `mode` block is given (default `"/v1/logs"`).
    #[serde(default)]
    pub path: Option<String>,
    /// The read strategy. Absent means `push`.
    #[serde(default)]
    pub mode: Option<SourceMode>,
    /// The bearer token of the push mode, when no `mode` block is given.
    #[serde(default)]
    pub auth: Option<AuthConfig>,
    /// How many requests may wait for the runner, when no `mode` block is given.
    #[serde(default)]
    pub buffer: Option<usize>,
    /// The largest body accepted, when no `mode` block is given.
    #[serde(default)]
    pub max_body_bytes: Option<usize>,
    /// Optional TLS / mutual-TLS server configuration for push shorthand.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<crate::tls::ServerTlsConfig>,
}

impl OtlpLogsSourceConfig {
    /// Resolve the effective push or pull mode, defaulting push `path` to `"/v1/logs"`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when shorthand keys combine with `mode`
    /// or a field fails validation.
    pub fn resolve_mode(&self, what: &str) -> Result<SourceMode, SaciError> {
        OtlpMetricsSourceConfig {
            bind: self.bind.clone(),
            path: self.path.clone(),
            mode: self.mode.clone(),
            auth: self.auth.clone(),
            buffer: self.buffer,
            max_body_bytes: self.max_body_bytes,
            tls: self.tls.clone(),
        }
        .resolve_mode_with_default(what, DEFAULT_LOGS_PATH)
    }
}

/// Configuration for the OTLP traces source (`otlp-traces`).
///
/// Mirrors [`OtlpMetricsSourceConfig`] with default push path `"/v1/traces"`.
#[derive(Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OtlpTracesSourceConfig {
    /// The listen address of the push mode, when no `mode` block is given.
    #[serde(default)]
    pub bind: Option<String>,
    /// The path of the push mode, when no `mode` block is given (default `"/v1/traces"`).
    #[serde(default)]
    pub path: Option<String>,
    /// The read strategy. Absent means `push`.
    #[serde(default)]
    pub mode: Option<SourceMode>,
    /// The bearer token of the push mode, when no `mode` block is given.
    #[serde(default)]
    pub auth: Option<AuthConfig>,
    /// How many requests may wait for the runner, when no `mode` block is given.
    #[serde(default)]
    pub buffer: Option<usize>,
    /// The largest body accepted, when no `mode` block is given.
    #[serde(default)]
    pub max_body_bytes: Option<usize>,
    /// Optional TLS / mutual-TLS server configuration for push shorthand.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<crate::tls::ServerTlsConfig>,
}

impl OtlpTracesSourceConfig {
    /// Resolve the effective push or pull mode, defaulting push `path` to `"/v1/traces"`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when shorthand keys combine with `mode`
    /// or a field fails validation.
    pub fn resolve_mode(&self, what: &str) -> Result<SourceMode, SaciError> {
        OtlpMetricsSourceConfig {
            bind: self.bind.clone(),
            path: self.path.clone(),
            mode: self.mode.clone(),
            auth: self.auth.clone(),
            buffer: self.buffer,
            max_body_bytes: self.max_body_bytes,
            tls: self.tls.clone(),
        }
        .resolve_mode_with_default(what, DEFAULT_TRACES_PATH)
    }
}

/// Configuration for the metrics sink.
#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OtlpMetricsSinkConfig {
    /// The collector's endpoint, either an OTLP/HTTP url or a base url the
    /// `/v1/metrics` path is appended to.
    pub url: String,
    /// The body encoding to export with.
    #[serde(default)]
    pub encoding: Encoding,
    /// Headers to send with every export.
    #[serde(default)]
    pub headers: HashMap<String, String>,
    /// How long one export waits for a response.
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// The metric name a batch with no name column exports under.
    #[serde(default)]
    pub metric_name: Option<String>,
    /// The `service.name` resource attribute every export carries.
    #[serde(default)]
    pub service_name: Option<String>,
    /// How many rows one export carries at most.
    #[serde(default = "default_batch_rows")]
    pub batch_rows: usize,
    /// Optional TLS / mutual-TLS client configuration (`rustls`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<crate::tls::ClientTlsConfig>,
}

impl OtlpMetricsSinkConfig {
    /// The endpoint every export is posted to, with the standard path added
    /// when the config names only a base url.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `url` is not an HTTP url or a
    /// value is not usable.
    pub fn endpoint(&self, what: &str) -> Result<String, SaciError> {
        resolve_sink_endpoint(
            &self.url,
            self.batch_rows,
            self.timeout_ms,
            DEFAULT_PATH,
            what,
        )
    }
}

/// Configuration for the OTLP logs sink (`otlp-logs`).
#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OtlpLogsSinkConfig {
    /// Collector endpoint, or a base url to which `/v1/logs` is appended.
    pub url: String,
    /// Body encoding (`protobuf` or `json`).
    #[serde(default)]
    pub encoding: Encoding,
    /// Headers to send with every export.
    #[serde(default)]
    pub headers: HashMap<String, String>,
    /// Request timeout in milliseconds (default `10_000`).
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// Default `service.name` resource attribute when absent from a row.
    #[serde(default)]
    pub service_name: Option<String>,
    /// Maximum rows per export request (default `8_192`).
    #[serde(default = "default_batch_rows")]
    pub batch_rows: usize,
    /// Optional TLS / mutual-TLS client configuration (`rustls`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<crate::tls::ClientTlsConfig>,
}

impl OtlpLogsSinkConfig {
    /// Resolve the export URL, appending `/v1/logs` if only a base URL was given.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `url`, `batch_rows`, or `timeout_ms` is invalid.
    pub fn endpoint(&self, what: &str) -> Result<String, SaciError> {
        resolve_sink_endpoint(
            &self.url,
            self.batch_rows,
            self.timeout_ms,
            DEFAULT_LOGS_PATH,
            what,
        )
    }
}

/// Configuration for the OTLP traces sink (`otlp-traces`).
#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OtlpTracesSinkConfig {
    /// Collector endpoint, or a base url to which `/v1/traces` is appended.
    pub url: String,
    /// Body encoding (`protobuf` or `json`).
    #[serde(default)]
    pub encoding: Encoding,
    /// Headers to send with every export.
    #[serde(default)]
    pub headers: HashMap<String, String>,
    /// Request timeout in milliseconds (default `10_000`).
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// Default `service.name` resource attribute when absent from a row.
    #[serde(default)]
    pub service_name: Option<String>,
    /// Maximum rows per export request (default `8_192`).
    #[serde(default = "default_batch_rows")]
    pub batch_rows: usize,
    /// Optional TLS / mutual-TLS client configuration (`rustls`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<crate::tls::ClientTlsConfig>,
}

impl OtlpTracesSinkConfig {
    /// Resolve the export URL, appending `/v1/traces` if only a base URL was given.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `url`, `batch_rows`, or `timeout_ms` is invalid.
    pub fn endpoint(&self, what: &str) -> Result<String, SaciError> {
        resolve_sink_endpoint(
            &self.url,
            self.batch_rows,
            self.timeout_ms,
            DEFAULT_TRACES_PATH,
            what,
        )
    }
}

pub(crate) fn resolve_sink_endpoint(
    url: &str,
    batch_rows: usize,
    timeout_ms: u64,
    default_path: &str,
    what: &str,
) -> Result<String, SaciError> {
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return Err(SaciError::configuration(format!(
            "{what}: url must start with 'http://' or 'https://', and it is '{url}'"
        )));
    }
    if batch_rows == 0 {
        return Err(SaciError::configuration(format!(
            "{what}: batch_rows must be at least 1"
        )));
    }
    if timeout_ms == 0 {
        return Err(SaciError::configuration(format!(
            "{what}: timeout_ms must be at least 1"
        )));
    }
    let trimmed = url.trim_end_matches('/');
    let endpoint = if trimmed.ends_with(default_path) {
        trimmed.to_string()
    } else {
        format!("{trimmed}{default_path}")
    };
    Ok(endpoint)
}

fn default_bind() -> String {
    DEFAULT_BIND.to_string()
}

fn default_buffer() -> usize {
    DEFAULT_BUFFER
}

fn default_max_body_bytes() -> usize {
    DEFAULT_MAX_BODY_BYTES
}

fn default_interval_ms() -> u64 {
    DEFAULT_INTERVAL_MS
}

fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

fn default_batch_rows() -> usize {
    DEFAULT_BATCH_ROWS
}

/// Apply optional [`crate::tls::ClientTlsConfig`] settings onto a `reqwest::ClientBuilder`.
pub(crate) fn apply_reqwest_tls(
    what: &str,
    mut builder: reqwest::ClientBuilder,
    tls: Option<&crate::tls::ClientTlsConfig>,
) -> Result<reqwest::ClientBuilder, SaciError> {
    let Some(tls) = tls else {
        return Ok(builder);
    };
    if tls.server_name.is_some() {
        return Err(SaciError::configuration(format!(
            "{what}: tls.server_name is not supported; use a url whose host matches the server certificate"
        )));
    }
    if !tls.use_platform_roots && tls.ca_file.is_none() {
        return Err(SaciError::configuration(format!(
            "{what}: tls.use_platform_roots is false, so tls.ca_file must be set"
        )));
    }
    if let Some(ca_path) = &tls.ca_file {
        let pem = crate::tls::read_pem(what, "tls.ca_file", ca_path)?;
        let certs = reqwest::Certificate::from_pem_bundle(&pem).map_err(|e| {
            SaciError::configuration(format!(
                "{what}: invalid tls.ca_file '{}': {e}",
                ca_path.display()
            ))
        })?;
        builder = if tls.use_platform_roots {
            builder.tls_certs_merge(certs)
        } else {
            builder.tls_certs_only(certs)
        };
    }
    match (&tls.cert_file, &tls.key_file) {
        (Some(cert_path), Some(key_path)) => {
            let mut pem = crate::tls::read_pem(what, "tls.cert_file", cert_path)?;
            pem.push(b'\n');
            pem.extend_from_slice(&crate::tls::read_pem(what, "tls.key_file", key_path)?);
            let identity = reqwest::Identity::from_pem(&pem).map_err(|e| {
                SaciError::configuration(format!(
                    "{what}: config.tls cert_file and key_file are not a usable pair: {e}"
                ))
            })?;
            builder = builder.identity(identity);
        }
        (None, None) => {}
        _ => {
            return Err(SaciError::configuration(format!(
                "{what} config.tls needs both 'cert_file' and 'key_file', or neither"
            )));
        }
    }
    Ok(builder)
}

#[cfg(test)]
mod tests {
    use crate::connector::from_kdl_str;

    use super::*;

    fn source(text: &str) -> OtlpMetricsSourceConfig {
        OtlpMetricsSourceConfig::deserialize(from_kdl_str(text).expect("valid KDL"))
            .expect("the config parses")
    }

    fn sink(text: &str) -> OtlpMetricsSinkConfig {
        OtlpMetricsSinkConfig::deserialize(from_kdl_str(text).expect("valid KDL"))
            .expect("the config parses")
    }

    #[test]
    fn a_tls_server_name_is_refused() {
        let tls = crate::tls::ClientTlsConfig {
            server_name: Some("localhost".to_string()),
            ..Default::default()
        };
        let error = apply_reqwest_tls("OtlpMetricsSink", reqwest::Client::builder(), Some(&tls))
            .expect_err("server_name is refused");
        assert!(
            error
                .to_string()
                .contains("tls.server_name is not supported"),
            "{error}"
        );
    }

    #[test]
    fn a_source_without_a_mode_block_listens_on_the_standard_address() {
        let mode = source("")
            .resolve_mode("src")
            .expect("the defaults resolve");
        let SourceMode::Push(push) = mode else {
            panic!("no mode block means push");
        };
        assert_eq!(push.bind, DEFAULT_BIND);
        assert_eq!(push.path, DEFAULT_PATH);
        assert_eq!(push.buffer, DEFAULT_BUFFER);
        assert_eq!(push.max_body_bytes, DEFAULT_MAX_BODY_BYTES);
        assert!(push.auth.is_none());
    }

    #[test]
    fn the_shorthand_keys_fill_the_push_mode_in() {
        let config = source(
            "bind \"0.0.0.0:9999\"\npath \"/custom\"\nbuffer 8\nmax_body_bytes 1024\nauth bearer=\"t\"",
        );
        let mode = config.resolve_mode("src").expect("the shorthand resolves");
        let SourceMode::Push(push) = mode else {
            panic!("the shorthand builds the push mode");
        };
        assert_eq!(push.bind, "0.0.0.0:9999");
        assert_eq!(push.path, "/custom");
        assert_eq!(push.buffer, 8);
        assert_eq!(push.max_body_bytes, 1024);
        assert_eq!(push.auth.expect("a token").bearer, "t");
    }

    #[test]
    fn a_pull_mode_decides_whether_the_source_is_live() {
        let repeating = source("mode kind=\"pull\" url=\"http://127.0.0.1:1/\"");
        let mode = repeating
            .resolve_mode("src")
            .expect("the pull mode resolves");
        assert!(mode.is_live());
        assert_eq!(mode.kind(), "pull");
        let SourceMode::Pull(pull) = mode else {
            panic!("a pull mode block builds the pull mode");
        };
        assert_eq!(pull.interval_ms, DEFAULT_INTERVAL_MS);

        let once = source(
            "mode kind=\"pull\" url=\"http://127.0.0.1:1/\" stop_at_end=#true interval_ms=0",
        );
        let mode = once.resolve_mode("src").expect("the pull mode resolves");
        assert!(!mode.is_live());
    }

    #[test]
    fn a_shorthand_key_beside_a_mode_block_is_refused() {
        let config = source("bind \"0.0.0.0:1\"\nmode kind=\"pull\" url=\"http://127.0.0.1:1/\"");
        let error = config.resolve_mode("src").expect_err("both is a mistake");
        assert!(
            error.to_string().contains("belong to the push mode"),
            "{error}"
        );
    }

    #[test]
    fn an_empty_token_is_refused() {
        let config = source("auth bearer=\"\"");
        let error = config
            .resolve_mode("src")
            .expect_err("an empty token is no token");
        assert!(error.to_string().contains("bearer"), "{error}");
    }

    #[test]
    fn a_relative_path_is_refused() {
        let config = source("path \"metrics\"");
        let error = config.resolve_mode("src").expect_err("a path is absolute");
        assert!(error.to_string().contains("must start with"), "{error}");
    }

    #[test]
    fn a_zero_interval_without_stop_at_end_is_refused() {
        let config = source("mode kind=\"pull\" url=\"http://127.0.0.1:1/\" interval_ms=0");
        let error = config
            .resolve_mode("src")
            .expect_err("a repeated read needs an interval");
        assert!(error.to_string().contains("interval_ms"), "{error}");
    }

    #[test]
    fn an_unknown_key_is_refused() {
        assert!(
            OtlpMetricsSourceConfig::deserialize(
                from_kdl_str("bin \"0.0.0.0:1\"").expect("valid KDL")
            )
            .is_err()
        );
        assert!(
            OtlpMetricsSinkConfig::deserialize(
                from_kdl_str("url \"http://127.0.0.1:1\"\nencodng \"json\"").expect("valid KDL")
            )
            .is_err()
        );
    }

    #[test]
    fn an_unknown_key_inside_a_mode_block_is_refused() {
        assert!(
            OtlpMetricsSourceConfig::deserialize(
                from_kdl_str("mode kind=\"pull\" url=\"http://127.0.0.1:1/\" intervl_ms=1")
                    .expect("valid KDL")
            )
            .is_err()
        );
        assert!(
            OtlpMetricsSourceConfig::deserialize(
                from_kdl_str("mode kind=\"push\" bnd=\"0.0.0.0:1\"").expect("valid KDL")
            )
            .is_err()
        );
    }

    #[test]
    fn a_mode_kind_nothing_names_is_refused() {
        assert!(
            OtlpMetricsSourceConfig::deserialize(
                from_kdl_str("mode kind=\"stream\" url=\"http://127.0.0.1:1/\"")
                    .expect("valid KDL")
            )
            .is_err()
        );
    }

    /// The shorthand takes the signal's own path as its default, and a `mode`
    /// block that leaves `path` out must too, or a logs or traces listener
    /// answers 404 to every exporter on its own path.
    #[test]
    fn a_push_mode_block_without_a_path_takes_the_signals_own_path() {
        let kdl = || from_kdl_str("mode kind=\"push\" bind=\"127.0.0.1:0\"").expect("valid KDL");
        let path = |mode: SourceMode| match mode {
            SourceMode::Push(push) => push.path,
            SourceMode::Pull(_) => panic!("the block names a push mode"),
        };
        let logs = OtlpLogsSourceConfig::deserialize(kdl())
            .expect("the logs config parses")
            .resolve_mode("src")
            .expect("the logs mode resolves");
        assert_eq!(path(logs), DEFAULT_LOGS_PATH);
        let traces = OtlpTracesSourceConfig::deserialize(kdl())
            .expect("the traces config parses")
            .resolve_mode("src")
            .expect("the traces mode resolves");
        assert_eq!(path(traces), DEFAULT_TRACES_PATH);
        let metrics = OtlpMetricsSourceConfig::deserialize(kdl())
            .expect("the metrics config parses")
            .resolve_mode("src")
            .expect("the metrics mode resolves");
        assert_eq!(path(metrics), DEFAULT_PATH);
    }

    #[test]
    fn a_push_mode_block_keeps_the_path_it_names() {
        let mode = OtlpLogsSourceConfig::deserialize(
            from_kdl_str("mode kind=\"push\" path=\"/ingest\"").expect("valid KDL"),
        )
        .expect("the logs config parses")
        .resolve_mode("src")
        .expect("the logs mode resolves");
        let SourceMode::Push(push) = mode else {
            panic!("the block names a push mode");
        };
        assert_eq!(push.path, "/ingest");
    }

    #[test]
    fn a_sink_url_gains_the_standard_path_when_it_names_only_a_base() {
        let config = sink("url \"http://localhost:4318\"");
        assert_eq!(
            config.endpoint("sink").expect("the endpoint resolves"),
            "http://localhost:4318/v1/metrics"
        );
        assert_eq!(config.encoding, Encoding::Protobuf);
        assert_eq!(config.batch_rows, DEFAULT_BATCH_ROWS);
        assert_eq!(config.timeout_ms, DEFAULT_TIMEOUT_MS);
    }

    #[test]
    fn a_sink_url_that_already_names_the_path_keeps_it() {
        let config = sink("url \"http://localhost:4318/v1/metrics\"\nencoding \"json\"");
        assert_eq!(
            config.endpoint("sink").expect("the endpoint resolves"),
            "http://localhost:4318/v1/metrics"
        );
        assert_eq!(config.encoding, Encoding::Json);
    }

    #[test]
    fn a_sink_url_of_the_wrong_shape_is_refused() {
        let config = sink("url \"localhost:4318\"");
        let error = config.endpoint("sink").expect_err("a url needs its scheme");
        assert!(error.to_string().contains("http://"), "{error}");
    }
}
