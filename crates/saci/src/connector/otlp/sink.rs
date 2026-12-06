//! [`OtlpMetricsSink`]: pipeline rows out as OTLP/HTTP metrics.
//!
//! One `write_batch` is one export, or several when the batch holds more rows
//! than `batch_rows`: the request is built from the batch's columns by
//! [`schema::record_batch_to_export_request`], encoded as Protobuf or JSON, and
//! posted to the configured endpoint. A batch whose columns hold no row exports
//! nothing and still succeeds.
//!
//! Delivery is at-least-once. A status outside 2xx is an error the runner
//! retries under its own policy, and a batch the sender posted but whose
//! response was lost is posted again, which OTLP's data-point identity makes
//! idempotent for a cumulative metric and not for a delta one.

use std::sync::Arc;
use std::time::Duration;

use crate::error::SaciError;
use crate::io::Sink;
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use async_trait::async_trait;

use crate::connector::otlp::config::OtlpMetricsSinkConfig;
use crate::connector::otlp::schema;

/// The connector name every error of this half opens with.
const WHAT: &str = "OtlpMetricsSink";

/// An OTLP/HTTP metrics exporter.
///
/// # Example
///
/// ```rust,no_run
/// use saci::connector::otlp::{OtlpMetricsSink, OtlpMetricsSinkConfig};
///
/// let sink = OtlpMetricsSink::new(OtlpMetricsSinkConfig {
///     url: "http://localhost:4318".to_string(),
///     encoding: Default::default(),
///     headers: Default::default(),
///     timeout_ms: 10_000,
///     metric_name: None,
///     service_name: None,
///     batch_rows: 8_192,
///     tls: None,
/// }, None)
/// .expect("the config is usable");
/// assert_eq!(sink.endpoint(), "http://localhost:4318/v1/metrics");
/// ```
pub struct OtlpMetricsSink {
    exporter: HttpExporter,
    metric_name: Option<String>,
    service_name: Option<String>,
}

/// Shared OTLP/HTTP POST client and batch chunking transport.
pub(crate) struct HttpExporter {
    what: &'static str,
    schema: Arc<Schema>,
    client: reqwest::Client,
    endpoint: String,
    headers: http::HeaderMap,
    encoding: crate::connector::otlp::config::Encoding,
    batch_rows: usize,
}

impl HttpExporter {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        what: &'static str,
        schema: Arc<Schema>,
        endpoint: String,
        encoding: crate::connector::otlp::config::Encoding,
        raw_headers: &std::collections::HashMap<String, String>,
        timeout_ms: u64,
        batch_rows: usize,
        tls: Option<&crate::tls::ClientTlsConfig>,
    ) -> Result<Self, SaciError> {
        let mut headers = http::HeaderMap::with_capacity(raw_headers.len() + 1);
        for (name, value) in raw_headers {
            // The `encoding` key owns the body's `content-type`, and two of
            // them on one request leaves the receiver to pick: the same
            // separation `content_encoding` and a `content-encoding` header
            // have in the HTTP sink.
            if name.eq_ignore_ascii_case("content-type") {
                return Err(SaciError::configuration(format!(
                    "{what}: headers must not name a content-type, which `encoding` decides"
                )));
            }
            let name = http::header::HeaderName::try_from(name.as_str()).map_err(|e| {
                SaciError::configuration(format!(
                    "{what}: '{name}' is not a valid header name: {e}"
                ))
            })?;
            let value = http::header::HeaderValue::try_from(value.as_str()).map_err(|e| {
                SaciError::configuration(format!(
                    "{what}: header '{name}' has an invalid value: {e}"
                ))
            })?;
            headers.append(name, value);
        }
        crate::connector::otlp::install_aws_lc_rs();
        let builder = reqwest::Client::builder().timeout(Duration::from_millis(timeout_ms));
        let client = crate::connector::otlp::config::apply_reqwest_tls(what, builder, tls)?
            .build()
            .map_err(|e| SaciError::configuration(format!("{what}: cannot build a client: {e}")))?;
        Ok(Self {
            what,
            schema,
            client,
            endpoint,
            headers,
            encoding,
            batch_rows,
        })
    }

    pub(crate) fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }

    pub(crate) fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub(crate) async fn post_body(&self, body: Vec<u8>) -> Result<(), SaciError> {
        let mut call = self
            .client
            .post(&self.endpoint)
            .header(
                http::header::CONTENT_TYPE,
                schema::media_type(self.encoding),
            )
            .body(body);
        for (name, value) in &self.headers {
            call = call.header(name, value);
        }
        let response = call.send().await.map_err(|e| {
            SaciError::store(format!(
                "{}: {} did not answer: {e}",
                self.what, self.endpoint
            ))
        })?;
        let status = response.status();
        if status.is_success() {
            return Ok(());
        }
        let reason = response.text().await.unwrap_or_default();
        let reason: String = reason.trim().chars().take(200).collect();
        Err(SaciError::store(format!(
            "{}: {} answered {status}: {reason}",
            self.what, self.endpoint
        )))
    }

    pub(crate) async fn write_chunked<F>(
        &self,
        batch: &RecordBatch,
        encode: F,
    ) -> Result<(), SaciError>
    where
        F: Fn(&RecordBatch, crate::connector::otlp::config::Encoding) -> Result<Vec<u8>, SaciError>,
    {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let mut offset = 0;
        while offset < batch.num_rows() {
            let rows = self.batch_rows.min(batch.num_rows() - offset);
            let slice = batch.slice(offset, rows);
            let body = encode(&slice, self.encoding)?;
            self.post_body(body).await?;
            offset += rows;
        }
        Ok(())
    }
}

impl OtlpMetricsSink {
    /// Build the sink, resolving its endpoint and opening its client.
    ///
    /// `declared` is the Arrow schema the node declares, which
    /// [`Sink::schema`] reports so the workflow graph check compares it against
    /// the source's; `None` reports [`schema::metrics_schema`].
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when `url` is not an HTTP url,
    /// when a count or timeout is zero, when a header is not a valid HTTP
    /// header pair, when a header names a `content-type`, or when the client
    /// cannot be built.
    pub fn new(
        config: OtlpMetricsSinkConfig,
        declared: Option<Arc<Schema>>,
    ) -> Result<Self, SaciError> {
        let endpoint = config.endpoint(WHAT)?;
        let exporter = HttpExporter::new(
            WHAT,
            declared.unwrap_or_else(schema::metrics_schema),
            endpoint,
            config.encoding,
            &config.headers,
            config.timeout_ms,
            config.batch_rows,
            config.tls.as_ref(),
        )?;
        Ok(Self {
            exporter,
            metric_name: config.metric_name.clone(),
            service_name: config.service_name.clone(),
        })
    }

    /// The url every export is posted to.
    pub fn endpoint(&self) -> &str {
        self.exporter.endpoint()
    }
}

#[async_trait]
impl Sink for OtlpMetricsSink {
    async fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
        let metric_name = self.metric_name.as_deref();
        let service_name = self.service_name.as_deref();
        self.exporter
            .write_chunked(batch, |slice, encoding| {
                let request =
                    schema::record_batch_to_export_request(slice, metric_name, service_name)?;
                schema::encode(encoding, &request)
            })
            .await
    }

    async fn finish(&mut self) -> Result<(), SaciError> {
        Ok(())
    }

    fn schema(&self) -> Arc<Schema> {
        self.exporter.schema()
    }

    fn pending_rows(&self) -> Option<usize> {
        Some(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connector::otlp::config::Encoding;

    fn config(url: &str) -> OtlpMetricsSinkConfig {
        OtlpMetricsSinkConfig {
            url: url.to_string(),
            encoding: Encoding::Protobuf,
            headers: Default::default(),
            timeout_ms: crate::connector::otlp::config::DEFAULT_TIMEOUT_MS,
            metric_name: None,
            service_name: None,
            batch_rows: crate::connector::otlp::config::DEFAULT_BATCH_ROWS,
            tls: None,
        }
    }

    #[test]
    fn an_invalid_header_is_a_configuration_error() {
        let mut bad = config("http://127.0.0.1:1");
        bad.headers
            .insert("not a name".to_string(), "value".to_string());
        let error = match OtlpMetricsSink::new(bad, None) {
            Ok(_) => panic!("the header is refused"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("header name"), "{error}");
    }

    #[test]
    fn a_configured_content_type_is_refused() {
        let mut bad = config("http://127.0.0.1:1");
        bad.headers
            .insert("Content-Type".to_string(), "application/json".to_string());
        let error = match OtlpMetricsSink::new(bad, None) {
            Ok(_) => panic!("the header is refused"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("encoding"), "{error}");
    }

    #[test]
    fn an_empty_batch_exports_nothing_and_succeeds() {
        let sink = OtlpMetricsSink::new(config("http://127.0.0.1:1"), None).expect("builds");
        let empty = RecordBatch::new_empty(sink.schema());
        // The endpoint is a closed port: a request would fail, so a success
        // here is the empty batch short-circuiting before it.
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime")
            .block_on(async {
                let mut sink = sink;
                sink.write_batch(&empty).await.expect("nothing to send");
                sink.finish().await.expect("nothing to flush");
                assert_eq!(sink.pending_rows(), Some(0));
            });
    }
}
