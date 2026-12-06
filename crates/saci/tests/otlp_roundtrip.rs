//! The source and the sink, against each other and against a stand-in
//! endpoint.
//!
//! Every case here drives the real listener, the real client and the real
//! OTLP encoding: a batch is posted by the sink and read back out of the
//! source, or a hand-built request is posted at the listener to exercise one
//! answer of the protocol.

#![cfg(feature = "connector-otlp")]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Float64Array, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::InstrumentationScope;
use opentelemetry_proto::tonic::metrics::v1::{Metric, ResourceMetrics, ScopeMetrics};
use prost::Message as _;
use saci::connector::otlp::{
    AuthConfig, Encoding, OtlpMetricsSink, OtlpMetricsSinkConfig, OtlpMetricsSource,
    OtlpMetricsSourceConfig, PullMode, SourceMode, schema,
};
use saci::io::Sink as _;
use saci::io::Source as _;
use serde_json::json;

/// A canonical batch: one gauge row and one histogram row.
///
/// The two kinds between them carry every column: the gauge has no count and
/// no start timestamp, and the histogram carries a distribution, a
/// temporality, a scope and a count.
fn canonical_batch() -> RecordBatch {
    let schema = schema::metrics_schema();
    let attributes = vec![
        json!({"http.request.method": "GET"}).to_string(),
        // Keys in the order the source writes them: `serde_json/preserve_order`
        // is on whenever `config` is, and sorted order otherwise, which agrees.
        json!({
            "otel.scope": {"name": "saci", "version": "0.1.0"},
            "otel.aggregation_temporality": "delta",
            "otel.distribution": {
                "explicit_bounds": [1.0, 2.0],
                "bucket_counts": [3, 4],
                "min": 0.5,
                "max": 9.0,
            },
        })
        .to_string(),
    ];
    let resource = json!({"service.name": "checkout"}).to_string();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["http.requests", "saci.queue.depth"])),
            Arc::new(Float64Array::from(vec![1.5, 7.0])),
            Arc::new(UInt64Array::from(vec![
                1_700_000_000_000_000_000,
                1_700_000_000_000_000_001,
            ])),
            Arc::new(StringArray::from(vec!["gauge", "histogram"])),
            Arc::new(StringArray::from(vec![Some("1"), None])),
            Arc::new(StringArray::from(vec![Some("requests"), None])),
            Arc::new(StringArray::from(
                attributes.into_iter().map(Some).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(vec![
                Some(resource.clone()),
                Some(resource),
            ])),
            Arc::new(UInt64Array::from(vec![None, Some(7)])),
            Arc::new(UInt64Array::from(vec![None, Some(10)])),
        ],
    )
    .expect("the fixture matches the canonical schema")
}

/// A source config listening on an ephemeral port.
fn push_config(path: &str) -> OtlpMetricsSourceConfig {
    OtlpMetricsSourceConfig {
        bind: Some("127.0.0.1:0".to_string()),
        path: Some(path.to_string()),
        ..OtlpMetricsSourceConfig::default()
    }
}

/// A sink config pointing at one endpoint, sending no header of its own.
fn sink_config(url: &str, encoding: Encoding) -> OtlpMetricsSinkConfig {
    OtlpMetricsSinkConfig {
        url: url.to_string(),
        encoding,
        headers: HashMap::new(),
        timeout_ms: 10_000,
        metric_name: None,
        service_name: None,
        batch_rows: 8_192,
        tls: None,
    }
}

/// A push source adopts its socket, and spawns its accept loop, on its first
/// read, so a case that posts without reading anything would wait for a
/// response nothing is serving. This starts that read and leaves it blocked;
/// the task dies with the test's runtime.
fn start_listening(source: OtlpMetricsSource) {
    tokio::spawn(async move {
        let mut source = source;
        let _ = source.next_batch().await;
    });
}

/// Post `batch` at `source` and read the rows back out of it.
async fn round_trip(
    source: OtlpMetricsSource,
    encoding: Encoding,
    batch: &RecordBatch,
) -> RecordBatch {
    let endpoint = format!(
        "http://{}{}",
        source.local_addr().expect("the push mode binds"),
        saci::connector::otlp::config::DEFAULT_PATH
    );
    let mut sink =
        OtlpMetricsSink::new(sink_config(&endpoint, encoding), None).expect("the sink builds");
    let mut source = source;
    let reader = tokio::spawn(async move {
        source
            .next_batch()
            .await
            .expect("the read succeeds")
            .expect("a request arrives")
    });
    // The socket is listening from construction, so the export queues in its
    // backlog and is answered once the read above has adopted it.
    sink.write_batch(batch).await.expect("the export is taken");
    sink.finish().await.expect("nothing to flush");
    reader.await.expect("the read task finishes")
}

#[tokio::test]
async fn a_canonical_batch_survives_the_protobuf_round_trip() {
    let source =
        OtlpMetricsSource::new(push_config("/v1/metrics"), None).expect("the listener binds");
    let sent = canonical_batch();
    let received = round_trip(source, Encoding::Protobuf, &sent).await;
    assert_eq!(received, sent, "every column comes back as it was sent");
}

#[tokio::test]
async fn a_canonical_batch_survives_the_json_round_trip() {
    let source =
        OtlpMetricsSource::new(push_config("/v1/metrics"), None).expect("the listener binds");
    let sent = canonical_batch();
    let received = round_trip(source, Encoding::Json, &sent).await;
    assert_eq!(received, sent, "every column comes back as it was sent");
}

#[tokio::test]
async fn a_declared_schema_decides_the_columns_the_source_emits() {
    // `id` is the first numeric column no canonical name claims, so the metric
    // value lands there, `label` comes back from the attribute the sink
    // encodes it as, and `total` likewise.
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
        Field::new("total", DataType::Float64, false),
    ]));
    let source = OtlpMetricsSource::new(push_config("/v1/metrics"), Some(schema.clone()))
        .expect("the listener binds");
    let sent = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(arrow_array::Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["a", "b"])),
            Arc::new(Float64Array::from(vec![1.5, 2.5])),
        ],
    )
    .expect("the fixture matches its own schema");

    let endpoint = format!(
        "http://{}{}",
        source.local_addr().expect("the push mode binds"),
        saci::connector::otlp::config::DEFAULT_PATH
    );
    let mut sink = OtlpMetricsSink::new(sink_config(&endpoint, Encoding::Protobuf), None)
        .expect("the sink builds");
    let mut source = source;
    let reader = tokio::spawn(async move {
        source
            .next_batch()
            .await
            .expect("the read succeeds")
            .expect("a request arrives")
    });
    sink.write_batch(&sent).await.expect("the export is taken");
    let received = reader.await.expect("the read task finishes");

    assert_eq!(received.schema(), schema, "the declared schema is emitted");
    assert_eq!(received, sent, "every declared column comes back");
}

#[tokio::test]
async fn a_wrong_bearer_token_is_refused_and_the_right_one_is_taken() {
    let mut config = push_config("/v1/metrics");
    config.auth = Some(AuthConfig {
        bearer: "s3cret".to_string(),
    });
    let source = OtlpMetricsSource::new(config, None).expect("the listener binds");
    let endpoint = format!(
        "http://{}{}",
        source.local_addr().expect("the push mode binds"),
        saci::connector::otlp::config::DEFAULT_PATH
    );

    let mut source = source;
    // The read is the runner's own loop: it adopts the listener, so every
    // request below is judged, and it returns the one batch the right token
    // lets through.
    let reader = tokio::spawn(async move {
        source
            .next_batch()
            .await
            .expect("the read succeeds")
            .expect("a request arrives")
    });

    let sent = canonical_batch();
    let mut sink = OtlpMetricsSink::new(sink_config(&endpoint, Encoding::Protobuf), None)
        .expect("the sink builds");
    let error = sink
        .write_batch(&sent)
        .await
        .expect_err("a request with no token is refused");
    assert!(error.to_string().contains("401"), "{error}");

    let mut wrong = sink_config(&endpoint, Encoding::Protobuf);
    wrong
        .headers
        .insert("authorization".to_string(), "Bearer nope".to_string());
    let mut sink = OtlpMetricsSink::new(wrong, None).expect("the sink builds");
    let error = sink
        .write_batch(&sent)
        .await
        .expect_err("a request with the wrong token is refused");
    assert!(error.to_string().contains("401"), "{error}");

    let mut right = sink_config(&endpoint, Encoding::Protobuf);
    right
        .headers
        .insert("authorization".to_string(), "Bearer s3cret".to_string());
    let mut sink = OtlpMetricsSink::new(right, None).expect("the sink builds");
    sink.write_batch(&sent).await.expect("the export is taken");
    let received = reader.await.expect("the read task finishes");
    assert_eq!(received, sent, "the right token is taken");
}

#[tokio::test]
async fn a_pull_read_takes_one_body_and_then_reaches_eof() {
    let sent = canonical_batch();
    let request =
        schema::record_batch_to_export_request(&sent, None, None).expect("the rows build");
    let body = schema::encode(Encoding::Json, &request).expect("the body encodes");
    let (url, server) = serve_once(body, schema::CONTENT_TYPE_JSON.to_string()).await;

    let config = OtlpMetricsSourceConfig {
        mode: Some(SourceMode::Pull(PullMode {
            url,
            interval_ms: 0,
            headers: HashMap::new(),
            stop_at_end: true,
            max_body_bytes: 1 << 20,
            tls: None,
        })),
        ..OtlpMetricsSourceConfig::default()
    };
    let mut source = OtlpMetricsSource::new(config, None).expect("the config resolves");
    let received = source
        .next_batch()
        .await
        .expect("the read succeeds")
        .expect("the body holds a request");
    assert_eq!(received, sent, "every column comes back as it was sent");
    assert!(
        source
            .next_batch()
            .await
            .expect("the second read succeeds")
            .is_none(),
        "a stop_at_end read reports EOF once its body is handed over"
    );
    server.await.expect("the stand-in endpoint finishes");
}

#[tokio::test]
async fn a_metric_with_no_data_is_reported_as_a_partial_success() {
    let source =
        OtlpMetricsSource::new(push_config("/v1/metrics"), None).expect("the listener binds");
    let endpoint = format!(
        "http://{}{}",
        source.local_addr().expect("the push mode binds"),
        saci::connector::otlp::config::DEFAULT_PATH
    );
    start_listening(source);
    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                scope: Some(InstrumentationScope {
                    name: "saci".to_string(),
                    ..Default::default()
                }),
                metrics: vec![Metric {
                    name: "broken".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let response = post(
        &endpoint,
        schema::CONTENT_TYPE_PROTOBUF,
        request.encode_to_vec(),
    )
    .await
    .expect("the request is answered");
    assert_eq!(response.status(), 200);
    let body = response.bytes().await.expect("the response body");
    let response =
        opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceResponse::decode(
            body,
        )
        .expect("the response decodes");
    let partial = response
        .partial_success
        .expect("a dropped metric is reported");
    assert_eq!(partial.rejected_data_points, 0, "no data point was dropped");
    assert!(
        partial.error_message.contains("carries no data"),
        "{}",
        partial.error_message
    );
}

#[tokio::test]
async fn a_json_body_written_to_the_specification_decodes() {
    // The OTLP JSON mapping writes every 64-bit integer as a decimal string
    // and every enum as a number, which is not what the derived deserializer
    // reads on its own. This body is that shape, from a sender that is not
    // this connector.
    let source =
        OtlpMetricsSource::new(push_config("/v1/metrics"), None).expect("the listener binds");
    let endpoint = format!(
        "http://{}{}",
        source.local_addr().expect("the push mode binds"),
        saci::connector::otlp::config::DEFAULT_PATH
    );
    let mut source = source;
    let reader = tokio::spawn(async move {
        source
            .next_batch()
            .await
            .expect("the read succeeds")
            .expect("a request arrives")
    });
    let body = json!({
        "resourceMetrics": [{
            "resource": {
                "attributes": [
                    {"key": "service.name", "value": {"stringValue": "checkout"}}
                ]
            },
            "scopeMetrics": [{
                "scope": {"name": "saci", "version": "0.1.0"},
                "metrics": [{
                    "name": "requests",
                    "description": "requests served",
                    "unit": "1",
                    "sum": {
                        "dataPoints": [{
                            "attributes": [
                                {"key": "http.request.method", "value": {"stringValue": "GET"}},
                                {"key": "retry.count", "value": {"stringValue": "3"}}
                            ],
                            "startTimeUnixNano": "1700000000000000000",
                            "timeUnixNano": "1700000000000000001",
                            "asInt": "5"
                        }],
                        "aggregationTemporality": 2,
                        "isMonotonic": true
                    }
                }]
            }]
        }]
    })
    .to_string();
    let response = post(&endpoint, schema::CONTENT_TYPE_JSON, body.into_bytes())
        .await
        .expect("the request is answered");
    assert_eq!(response.status(), 200);
    let received = reader.await.expect("the read task finishes");

    let schema = schema::metrics_schema();
    let text = |name: &str| -> String {
        received
            .column_by_name(name)
            .expect("the column is in the batch")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("a Utf8 column")
            .value(0)
            .to_string()
    };
    let number = |name: &str| -> u64 {
        received
            .column_by_name(name)
            .expect("the column is in the batch")
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("a UInt64 column")
            .value(0)
    };
    assert_eq!(received.schema(), schema);
    assert_eq!(received.num_rows(), 1);
    assert_eq!(text("name"), "requests");
    assert_eq!(text("kind"), "sum");
    assert_eq!(text("unit"), "1");
    assert_eq!(
        received
            .column_by_name("value")
            .expect("the value column")
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("a Float64 column")
            .value(0),
        5.0,
        "asInt decodes as the point's value"
    );
    assert_eq!(number("timestamp"), 1_700_000_000_000_000_001);
    assert_eq!(number("start_timestamp"), 1_700_000_000_000_000_000);
    let attributes: serde_json::Value =
        serde_json::from_str(&text("attributes")).expect("the attributes column is JSON");
    assert_eq!(attributes["http.request.method"], json!("GET"));
    assert_eq!(
        attributes["retry.count"],
        json!("3"),
        "a string attribute that spells a number stays a string"
    );
    assert_eq!(
        attributes["otel.scope"],
        json!({"name": "saci", "version": "0.1.0"})
    );
    let resource: serde_json::Value =
        serde_json::from_str(&text("resource_attributes")).expect("the column is JSON");
    assert_eq!(resource["service.name"], json!("checkout"));
}

#[tokio::test]
async fn a_media_type_the_connector_does_not_read_is_refused() {
    let source =
        OtlpMetricsSource::new(push_config("/v1/metrics"), None).expect("the listener binds");
    let endpoint = format!(
        "http://{}{}",
        source.local_addr().expect("the push mode binds"),
        saci::connector::otlp::config::DEFAULT_PATH
    );
    start_listening(source);
    let response = post(&endpoint, "text/plain", b"not a metrics body".to_vec())
        .await
        .expect("the request is answered");
    assert_eq!(
        response.status(),
        415,
        "a body of another media type is refused"
    );
}

#[tokio::test]
async fn a_body_over_the_cap_is_refused_before_it_is_read() {
    let mut config = push_config("/v1/metrics");
    config.max_body_bytes = Some(16);
    let source = OtlpMetricsSource::new(config, None).expect("the listener binds");
    let endpoint = format!(
        "http://{}{}",
        source.local_addr().expect("the push mode binds"),
        saci::connector::otlp::config::DEFAULT_PATH
    );
    start_listening(source);
    let response = post(&endpoint, schema::CONTENT_TYPE_PROTOBUF, vec![0_u8; 64])
        .await
        .expect("the request is answered");
    assert_eq!(response.status(), 413, "an oversized body is refused");
}

#[tokio::test]
async fn a_request_for_another_path_is_refused() {
    let source =
        OtlpMetricsSource::new(push_config("/v1/metrics"), None).expect("the listener binds");
    let endpoint = format!(
        "http://{}/v1/traces",
        source.local_addr().expect("the push mode binds")
    );
    start_listening(source);
    let response = post(&endpoint, schema::CONTENT_TYPE_PROTOBUF, Vec::new())
        .await
        .expect("the request is answered");
    assert_eq!(response.status(), 404, "another path is refused");
}

/// Gzip `bytes` the way an OpenTelemetry Collector's `otlphttp` exporter
/// does before it sends them with `content-encoding: gzip`.
fn gzip(bytes: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(bytes).expect("the bytes compress");
    encoder.finish().expect("the stream finishes")
}

/// POST one body at `endpoint` with a `content-encoding` header.
async fn post_encoded(
    endpoint: &str,
    content_type: &str,
    content_encoding: &str,
    body: Vec<u8>,
) -> Result<reqwest::Response, reqwest::Error> {
    install_ring();
    reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?
        .post(endpoint)
        .header(reqwest::header::CONTENT_TYPE, content_type)
        .header(reqwest::header::CONTENT_ENCODING, content_encoding)
        .body(body)
        .send()
        .await
}

/// The body the Collector would send for `canonical_batch`, protobuf.
fn canonical_body() -> Vec<u8> {
    let request = schema::record_batch_to_export_request(&canonical_batch(), None, None)
        .expect("the rows build");
    schema::encode(Encoding::Protobuf, &request).expect("the body encodes")
}

#[tokio::test]
async fn a_gzip_body_is_decompressed_and_read_like_a_plain_one() {
    for header in ["gzip", "identity"] {
        let mut source =
            OtlpMetricsSource::new(push_config("/v1/metrics"), None).expect("the listener binds");
        let endpoint = format!(
            "http://{}{}",
            source.local_addr().expect("the push mode binds"),
            saci::connector::otlp::config::DEFAULT_PATH
        );
        let reader = tokio::spawn(async move {
            source
                .next_batch()
                .await
                .expect("the read succeeds")
                .expect("a request arrives")
        });
        let body = if header == "gzip" {
            gzip(&canonical_body())
        } else {
            canonical_body()
        };
        let response = post_encoded(&endpoint, schema::CONTENT_TYPE_PROTOBUF, header, body)
            .await
            .expect("the request is answered");
        assert_eq!(response.status(), 200, "content-encoding: {header}");
        let received = reader.await.expect("the read task finishes");
        assert_eq!(received, canonical_batch(), "content-encoding: {header}");
    }
}

#[tokio::test]
async fn a_content_encoding_the_connector_does_not_read_is_refused() {
    let source =
        OtlpMetricsSource::new(push_config("/v1/metrics"), None).expect("the listener binds");
    let endpoint = format!(
        "http://{}{}",
        source.local_addr().expect("the push mode binds"),
        saci::connector::otlp::config::DEFAULT_PATH
    );
    start_listening(source);
    for header in ["br", "deflate", "gzip, br"] {
        let response = post_encoded(
            &endpoint,
            schema::CONTENT_TYPE_PROTOBUF,
            header,
            canonical_body(),
        )
        .await
        .expect("the request is answered");
        assert_eq!(response.status(), 415, "content-encoding: {header}");
    }
}

/// A body that is small on the wire and large once inflated must hit the same
/// cap a plain body does, or a few kilobytes could cost the receiver gigabytes.
#[tokio::test]
async fn a_gzip_body_that_inflates_past_the_cap_is_refused() {
    let mut config = push_config("/v1/metrics");
    config.max_body_bytes = Some(64 * 1024);
    let source = OtlpMetricsSource::new(config, None).expect("the listener binds");
    let endpoint = format!(
        "http://{}{}",
        source.local_addr().expect("the push mode binds"),
        saci::connector::otlp::config::DEFAULT_PATH
    );
    start_listening(source);
    let bomb = gzip(&vec![0_u8; 16 * 1024 * 1024]);
    assert!(
        bomb.len() < 64 * 1024,
        "the bomb fits the wire cap, so only the inflated size can refuse it"
    );
    let response = post_encoded(&endpoint, schema::CONTENT_TYPE_PROTOBUF, "gzip", bomb)
        .await
        .expect("the request is answered");
    assert_eq!(
        response.status(),
        413,
        "an oversized inflated body is refused"
    );
}

#[tokio::test]
async fn a_body_that_is_not_gzip_under_a_gzip_header_is_a_bad_request() {
    let source =
        OtlpMetricsSource::new(push_config("/v1/metrics"), None).expect("the listener binds");
    let endpoint = format!(
        "http://{}{}",
        source.local_addr().expect("the push mode binds"),
        saci::connector::otlp::config::DEFAULT_PATH
    );
    start_listening(source);
    let response = post_encoded(
        &endpoint,
        schema::CONTENT_TYPE_PROTOBUF,
        "gzip",
        canonical_body(),
    )
    .await
    .expect("the request is answered");
    assert_eq!(response.status(), 400);
}

/// A span whose ids are the wrong length cannot be represented, so the
/// receiver drops it and says so in `partial_success`, and the valid span
/// beside it is still delivered.
#[tokio::test]
async fn a_span_with_a_wrong_length_id_is_reported_as_rejected() {
    use opentelemetry_proto::tonic::collector::trace::v1::{
        ExportTraceServiceRequest, ExportTraceServiceResponse,
    };
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
    use saci::connector::otlp::{OtlpTracesSource, OtlpTracesSourceConfig};

    let mut source = OtlpTracesSource::new(
        OtlpTracesSourceConfig {
            bind: Some("127.0.0.1:0".to_string()),
            ..Default::default()
        },
        None,
    )
    .expect("listener binds");
    let endpoint = format!(
        "http://{}/v1/traces",
        source.local_addr().expect("push addr")
    );
    let reader = tokio::spawn(async move {
        source
            .next_batch()
            .await
            .expect("read ok")
            .expect("some batch")
    });
    let span = |trace_id: Vec<u8>, span_id: Vec<u8>| Span {
        trace_id,
        span_id,
        name: "op".to_string(),
        start_time_unix_nano: 1,
        end_time_unix_nano: 2,
        ..Default::default()
    };
    let request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: None,
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans: vec![span(vec![1; 8], vec![2; 8]), span(vec![1; 16], vec![2; 8])],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    let response = post(
        &endpoint,
        schema::CONTENT_TYPE_PROTOBUF,
        request.encode_to_vec(),
    )
    .await
    .expect("the request is answered");
    assert_eq!(response.status(), 200);
    let answer = ExportTraceServiceResponse::decode(response.bytes().await.expect("a body"))
        .expect("a trace response");
    let partial = answer
        .partial_success
        .expect("the dropped span is reported");
    assert_eq!(partial.rejected_spans, 1);
    assert!(!partial.error_message.is_empty());
    let received = reader.await.expect("join");
    assert_eq!(received.num_rows(), 1, "only the valid span is delivered");
}

/// Install the workspace's `ring` crypto provider, once per process.
///
/// `reqwest` is built with `rustls-no-provider`, so its client refuses to build
/// until a provider is installed. The connector installs one in `lib.rs` before
/// every client it builds; this helper stands in for the raw client the cases
/// below build themselves, which never reaches the connector's own install.
fn install_ring() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        #[allow(
            deprecated,
            reason = "rustls 0.23.48 deprecates `ring::default_provider` (no post-quantum key exchange); the test installs the ring provider"
        )]
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// POST one body at `endpoint` with `content_type`.
async fn post(
    endpoint: &str,
    content_type: &str,
    body: Vec<u8>,
) -> Result<reqwest::Response, reqwest::Error> {
    install_ring();
    reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?
        .post(endpoint)
        .header(reqwest::header::CONTENT_TYPE, content_type)
        .body(body)
        .send()
        .await
}

/// A stand-in endpoint that answers one request with `body` and stops.
///
/// Hand written rather than a server framework: the source reads a status, a
/// `content-type` and a body, and nothing else about the response matters.
async fn serve_once(body: Vec<u8>, content_type: String) -> (String, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("the stand-in endpoint binds");
    let addr = listener.local_addr().expect("it has an address");
    let handle = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("one request arrives");
        let mut head = Vec::new();
        let mut chunk = [0_u8; 1024];
        while !head.windows(4).any(|window| window == b"\r\n\r\n") {
            let read = stream.read(&mut chunk).await.expect("the head is readable");
            if read == 0 {
                break;
            }
            head.extend_from_slice(&chunk[..read]);
        }
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        );
        stream
            .write_all(response.as_bytes())
            .await
            .expect("the head is writable");
        stream.write_all(&body).await.expect("the body is writable");
        stream.flush().await.expect("the response is flushed");
    });
    (format!("http://{addr}/v1/metrics"), handle)
}

#[tokio::test]
async fn otlp_logs_round_trips_protobuf_and_json_over_http() {
    use saci::connector::otlp::{
        OtlpLogsSink, OtlpLogsSinkConfig, OtlpLogsSource, OtlpLogsSourceConfig, logs_schema,
    };

    for encoding in [Encoding::Protobuf, Encoding::Json] {
        let mut source = OtlpLogsSource::new(
            OtlpLogsSourceConfig {
                bind: Some("127.0.0.1:0".to_string()),
                ..Default::default()
            },
            None,
        )
        .expect("listener binds");
        let addr = source.local_addr().expect("push addr");
        let mut sink = OtlpLogsSink::new(
            OtlpLogsSinkConfig {
                url: format!("http://{addr}"),
                encoding,
                headers: HashMap::new(),
                timeout_ms: 10_000,
                service_name: None,
                batch_rows: 100,
                tls: None,
            },
            None,
        )
        .expect("sink builds");

        let batch = RecordBatch::try_new(
            logs_schema(),
            vec![
                Arc::new(UInt64Array::from(vec![1_700_000_000_000_000_000])),
                Arc::new(UInt64Array::from(vec![None::<u64>])),
                Arc::new(arrow_array::Int32Array::from(vec![9])),
                Arc::new(StringArray::from(vec![Some("INFO")])),
                Arc::new(StringArray::from(vec![Some("order created")])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(arrow_array::UInt32Array::from(vec![None::<u32>])),
                Arc::new(StringArray::from(vec![Some("orders.created")])),
                Arc::new(StringArray::from(vec![Some("{\"order_id\":1}")])),
                Arc::new(StringArray::from(vec![Some(
                    "{\"service.name\":\"orders\"}",
                )])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
        )
        .expect("batch");

        let reader = tokio::spawn(async move {
            source
                .next_batch()
                .await
                .expect("read ok")
                .expect("some batch")
        });
        sink.write_batch(&batch).await.expect("write ok");
        sink.finish().await.expect("finish ok");
        let received = reader.await.expect("join");
        assert_eq!(received, batch);
    }
}

#[tokio::test]
async fn otlp_traces_round_trips_protobuf_and_json_over_http() {
    use saci::connector::otlp::{
        OtlpTracesSink, OtlpTracesSinkConfig, OtlpTracesSource, OtlpTracesSourceConfig,
        traces_schema,
    };

    for encoding in [Encoding::Protobuf, Encoding::Json] {
        let mut source = OtlpTracesSource::new(
            OtlpTracesSourceConfig {
                bind: Some("127.0.0.1:0".to_string()),
                ..Default::default()
            },
            None,
        )
        .expect("listener binds");
        let addr = source.local_addr().expect("push addr");
        let mut sink = OtlpTracesSink::new(
            OtlpTracesSinkConfig {
                url: format!("http://{addr}"),
                encoding,
                headers: HashMap::new(),
                timeout_ms: 10_000,
                service_name: None,
                batch_rows: 100,
                tls: None,
            },
            None,
        )
        .expect("sink builds");

        let batch = RecordBatch::try_new(
            traces_schema(),
            vec![
                Arc::new(StringArray::from(vec!["0123456789abcdef0123456789abcdef"])),
                Arc::new(StringArray::from(vec!["0123456789abcdef"])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(arrow_array::UInt32Array::from(vec![None::<u32>])),
                Arc::new(StringArray::from(vec!["GET /health"])),
                Arc::new(StringArray::from(vec!["server"])),
                Arc::new(UInt64Array::from(vec![1_700_000_000_000_000_000])),
                Arc::new(UInt64Array::from(vec![1_700_000_000_010_000_000])),
                Arc::new(StringArray::from(vec!["ok"])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![Some("{\"http.status_code\":200}")])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![Some("{\"service.name\":\"api\"}")])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
        )
        .expect("batch");

        let reader = tokio::spawn(async move {
            source
                .next_batch()
                .await
                .expect("read ok")
                .expect("some batch")
        });
        sink.write_batch(&batch).await.expect("write ok");
        sink.finish().await.expect("finish ok");
        let received = reader.await.expect("join");
        assert_eq!(received, batch);
    }
}

#[tokio::test]
async fn otlp_logs_and_traces_return_400_when_declared_non_nullable_field_is_missing() {
    use saci::connector::otlp::{
        OtlpLogsSource, OtlpLogsSourceConfig, OtlpTracesSource, OtlpTracesSourceConfig,
    };

    let logs_declared = Arc::new(Schema::new(vec![Field::new(
        "required_tag",
        DataType::Utf8,
        false,
    )]));
    let logs_src = OtlpLogsSource::new(
        OtlpLogsSourceConfig {
            bind: Some("127.0.0.1:0".to_string()),
            ..Default::default()
        },
        Some(Arc::clone(&logs_declared)),
    )
    .expect("logs listener binds");
    let logs_url = format!("http://{}/v1/logs", logs_src.local_addr().unwrap());
    tokio::spawn(async move {
        let mut s = logs_src;
        let _ = s.next_batch().await;
    });
    let logs_body = json!({
        "resourceLogs": [{
            "scopeLogs": [{
                "logRecords": [{
                    "timeUnixNano": "1700000000000000000",
                    "body": {"stringValue": "missing field"}
                }]
            }]
        }]
    })
    .to_string()
    .into_bytes();
    let logs_resp = post(&logs_url, schema::CONTENT_TYPE_JSON, logs_body)
        .await
        .expect("logs response");
    assert_eq!(logs_resp.status(), 400);

    let traces_src = OtlpTracesSource::new(
        OtlpTracesSourceConfig {
            bind: Some("127.0.0.1:0".to_string()),
            ..Default::default()
        },
        Some(logs_declared),
    )
    .expect("traces listener binds");
    let traces_url = format!("http://{}/v1/traces", traces_src.local_addr().unwrap());
    tokio::spawn(async move {
        let mut s = traces_src;
        let _ = s.next_batch().await;
    });
    let traces_body = json!({
        "resourceSpans": [{
            "scopeSpans": [{
                "spans": [{
                    "traceId": "0123456789abcdef0123456789abcdef",
                    "spanId": "0123456789abcdef",
                    "name": "GET /"
                }]
            }]
        }]
    })
    .to_string()
    .into_bytes();
    let traces_resp = post(&traces_url, schema::CONTENT_TYPE_JSON, traces_body)
        .await
        .expect("traces response");
    assert_eq!(traces_resp.status(), 400);
}

#[tokio::test]
async fn otlp_logs_and_traces_accept_and_emit_otlp_json_hex_trace_and_span_ids() {
    use saci::connector::otlp::logs::{encode_logs, record_batch_to_logs_request};
    use saci::connector::otlp::traces::{encode_traces, record_batch_to_trace_request};
    use saci::connector::otlp::{
        OtlpLogsSource, OtlpLogsSourceConfig, OtlpTracesSource, OtlpTracesSourceConfig,
        logs_schema, traces_schema,
    };

    let trace_hex = "0123456789abcdef0123456789abcdef";
    let span_hex = "0123456789abcdef";
    let parent_hex = "fedcba9876543210";

    // Outgoing OTLP/JSON encodes hex strings per the OTLP JSON specification.
    let trace_batch = RecordBatch::try_new(
        traces_schema(),
        vec![
            Arc::new(StringArray::from(vec![trace_hex])),
            Arc::new(StringArray::from(vec![span_hex])),
            Arc::new(StringArray::from(vec![Some(parent_hex)])),
            Arc::new(StringArray::from(vec![None::<&str>])),
            Arc::new(arrow_array::UInt32Array::from(vec![None::<u32>])),
            Arc::new(StringArray::from(vec!["GET /spec"])),
            Arc::new(StringArray::from(vec!["server"])),
            Arc::new(UInt64Array::from(vec![1_700_000_000_000_000_000])),
            Arc::new(UInt64Array::from(vec![1_700_000_000_000_001_000])),
            Arc::new(StringArray::from(vec!["ok"])),
            Arc::new(StringArray::from(vec![None::<&str>])),
            Arc::new(StringArray::from(vec![None::<&str>])),
            Arc::new(StringArray::from(vec![None::<&str>])),
            Arc::new(StringArray::from(vec![Some(
                r#"[{"trace_id":"0123456789abcdef0123456789abcdef","span_id":"fedcba9876543210"}]"#,
            )])),
            Arc::new(StringArray::from(vec![None::<&str>])),
            Arc::new(StringArray::from(vec![None::<&str>])),
            Arc::new(StringArray::from(vec![None::<&str>])),
        ],
    )
    .expect("trace batch");
    let trace_req = record_batch_to_trace_request(&trace_batch, None).expect("req");
    let trace_json =
        String::from_utf8(encode_traces(Encoding::Json, &trace_req).expect("encode json")).unwrap();
    assert!(trace_json.contains(trace_hex), "got: {trace_json}");
    assert!(trace_json.contains(span_hex), "got: {trace_json}");
    assert!(trace_json.contains(parent_hex), "got: {trace_json}");

    let log_batch = RecordBatch::try_new(
        logs_schema(),
        vec![
            Arc::new(UInt64Array::from(vec![1_700_000_000_000_000_000])),
            Arc::new(UInt64Array::from(vec![None::<u64>])),
            Arc::new(arrow_array::Int32Array::from(vec![9])),
            Arc::new(StringArray::from(vec![Some("INFO")])),
            Arc::new(StringArray::from(vec![Some("hex check")])),
            Arc::new(StringArray::from(vec![None::<&str>])),
            Arc::new(StringArray::from(vec![Some(trace_hex)])),
            Arc::new(StringArray::from(vec![Some(span_hex)])),
            Arc::new(arrow_array::UInt32Array::from(vec![Some(1)])),
            Arc::new(StringArray::from(vec![None::<&str>])),
            Arc::new(StringArray::from(vec![None::<&str>])),
            Arc::new(StringArray::from(vec![None::<&str>])),
            Arc::new(StringArray::from(vec![None::<&str>])),
            Arc::new(StringArray::from(vec![None::<&str>])),
        ],
    )
    .expect("log batch");
    let log_req = record_batch_to_logs_request(&log_batch, None).expect("req");
    let log_json =
        String::from_utf8(encode_logs(Encoding::Json, &log_req).expect("encode json")).unwrap();
    assert!(log_json.contains(trace_hex), "got: {log_json}");
    assert!(log_json.contains(span_hex), "got: {log_json}");

    // Incoming OTLP/JSON with hex traceId/spanId/parentSpanId decodes verbatim.
    let mut logs_src = OtlpLogsSource::new(
        OtlpLogsSourceConfig {
            bind: Some("127.0.0.1:0".to_string()),
            ..Default::default()
        },
        None,
    )
    .expect("logs listener binds");
    let logs_url = format!("http://{}/v1/logs", logs_src.local_addr().unwrap());
    let logs_reader = tokio::spawn(async move { logs_src.next_batch().await.unwrap().unwrap() });
    let ext_logs = json!({
        "resourceLogs": [{
            "scopeLogs": [{
                "logRecords": [{
                    "timeUnixNano": "1700000000000000000",
                    "severityNumber": 9,
                    "body": {"stringValue": "from collector"},
                    "traceId": trace_hex,
                    "spanId": span_hex
                }]
            }]
        }]
    })
    .to_string()
    .into_bytes();
    let resp = post(&logs_url, schema::CONTENT_TYPE_JSON, ext_logs)
        .await
        .expect("post logs");
    assert_eq!(resp.status(), 200);
    let logs_out = logs_reader.await.unwrap();
    assert_eq!(
        logs_out
            .column_by_name("trace_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        trace_hex
    );
    assert_eq!(
        logs_out
            .column_by_name("span_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        span_hex
    );

    let mut traces_src = OtlpTracesSource::new(
        OtlpTracesSourceConfig {
            bind: Some("127.0.0.1:0".to_string()),
            ..Default::default()
        },
        None,
    )
    .expect("traces listener binds");
    let traces_url = format!("http://{}/v1/traces", traces_src.local_addr().unwrap());
    let traces_reader =
        tokio::spawn(async move { traces_src.next_batch().await.unwrap().unwrap() });
    let ext_traces = json!({
        "resourceSpans": [{
            "scopeSpans": [{
                "spans": [{
                    "traceId": trace_hex,
                    "spanId": span_hex,
                    "parentSpanId": parent_hex,
                    "name": "GET /spec",
                    "kind": 2,
                    "startTimeUnixNano": "1700000000000000000",
                    "endTimeUnixNano": "1700000000000001000"
                }]
            }]
        }]
    })
    .to_string()
    .into_bytes();
    let resp = post(&traces_url, schema::CONTENT_TYPE_JSON, ext_traces)
        .await
        .expect("post traces");
    assert_eq!(resp.status(), 200);
    let traces_out = traces_reader.await.unwrap();
    assert_eq!(
        traces_out
            .column_by_name("trace_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        trace_hex
    );
    assert_eq!(
        traces_out
            .column_by_name("parent_span_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        parent_hex
    );
}
