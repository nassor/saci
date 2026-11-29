//! The OTLP logs connector (`otlp-logs`): OpenTelemetry logs over OTLP/HTTP
//! (`POST /v1/logs` in Protobuf or JSON).

use std::net::SocketAddr;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message as _;
use serde::Deserialize;
use serde_json::{Map, Value as Json};

use crate::connector::otlp::config::Encoding;
pub use crate::connector::otlp::config::{OtlpLogsSinkConfig, OtlpLogsSourceConfig};
use crate::connector::otlp::schema::{
    Cell, any_value_to_json, attributes_key, attributes_to_json, attributes_to_json_from,
    build_column, cell_at, cell_to_json, empty_to_none, json_into_attributes, json_to_any_value,
    json_to_cell, nonzero, normalize_int64_strings, now_unix_nanos, object_cell, optional_text,
    parse_object, scope_key, u64_of,
};
use crate::connector::otlp::sink::HttpExporter;
use crate::connector::otlp::source::{DecodeSignalFn, OtlpHttpSource};
use crate::connector::schema::without_fields;
use crate::connector::{
    ConfigValue, Connector, ConnectorContext, Rebuild, Role, parse_optional_fields, schema_of,
};
use crate::error::SaciError;
use crate::io::{Sink, Source};

/// The name the `otlp-logs` connector registers under.
pub const LOGS_NAME: &str = "otlp-logs";

const SOURCE_WHAT: &str = "OtlpLogsSource";
const SINK_WHAT: &str = "OtlpLogsSink";

/// Canonical column names for [`logs_schema`].
pub mod column {
    /// Event timestamp in Unix nanoseconds (`UInt64`, non-null).
    pub const TIMESTAMP: &str = "timestamp";
    /// Observed timestamp in Unix nanoseconds (`UInt64`, nullable).
    pub const OBSERVED_TIMESTAMP: &str = "observed_timestamp";
    /// Numeric OTLP severity (`Int32`, non-null).
    pub const SEVERITY_NUMBER: &str = "severity_number";
    /// Severity text such as `"INFO"` or `"ERROR"` (`Utf8`, nullable).
    pub const SEVERITY_TEXT: &str = "severity_text";
    /// Log body string or JSON-serialized structured value (`Utf8`, nullable).
    pub const BODY: &str = "body";
    /// 32-char lowercase hex W3C trace ID (`Utf8`, nullable).
    pub const TRACE_ID: &str = "trace_id";
    /// 16-char lowercase hex W3C span ID (`Utf8`, nullable).
    pub const SPAN_ID: &str = "span_id";
    /// Trace flags (`UInt32`, nullable).
    pub const FLAGS: &str = "flags";
    /// Event category name (`Utf8`, nullable).
    pub const EVENT_NAME: &str = "event_name";
    /// JSON object holding log record attributes (`Utf8`, nullable).
    pub const ATTRIBUTES: &str = "attributes";
    /// JSON object holding resource attributes (`Utf8`, nullable).
    pub const RESOURCE_ATTRIBUTES: &str = "resource_attributes";
    /// Instrumentation scope name (`Utf8`, nullable).
    pub const SCOPE_NAME: &str = "scope_name";
    /// Instrumentation scope version (`Utf8`, nullable).
    pub const SCOPE_VERSION: &str = "scope_version";
}

/// The canonical Arrow schema for OTLP log records.
pub fn logs_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new(column::TIMESTAMP, DataType::UInt64, false),
        Field::new(column::OBSERVED_TIMESTAMP, DataType::UInt64, true),
        Field::new(column::SEVERITY_NUMBER, DataType::Int32, false),
        Field::new(column::SEVERITY_TEXT, DataType::Utf8, true),
        Field::new(column::BODY, DataType::Utf8, true),
        Field::new(column::TRACE_ID, DataType::Utf8, true),
        Field::new(column::SPAN_ID, DataType::Utf8, true),
        Field::new(column::FLAGS, DataType::UInt32, true),
        Field::new(column::EVENT_NAME, DataType::Utf8, true),
        Field::new(column::ATTRIBUTES, DataType::Utf8, true),
        Field::new(column::RESOURCE_ATTRIBUTES, DataType::Utf8, true),
        Field::new(column::SCOPE_NAME, DataType::Utf8, true),
        Field::new(column::SCOPE_VERSION, DataType::Utf8, true),
    ]))
}

struct LogRow {
    timestamp: u64,
    observed_timestamp: Option<u64>,
    severity_number: i32,
    severity_text: Option<String>,
    body: Option<String>,
    trace_id: Option<String>,
    span_id: Option<String>,
    flags: Option<u32>,
    event_name: Option<String>,
    attributes: Map<String, Json>,
    resource_attributes: Arc<Map<String, Json>>,
    scope_name: Option<String>,
    scope_version: Option<String>,
}

fn canonical_log_cell(row: &LogRow, name: &str) -> Option<Cell> {
    Some(match name {
        column::TIMESTAMP => Cell::U64(row.timestamp),
        column::OBSERVED_TIMESTAMP => row.observed_timestamp.map_or(Cell::Null, Cell::U64),
        column::SEVERITY_NUMBER => Cell::I64(i64::from(row.severity_number)),
        column::SEVERITY_TEXT => optional_text(&row.severity_text),
        column::BODY => optional_text(&row.body),
        column::TRACE_ID => optional_text(&row.trace_id),
        column::SPAN_ID => optional_text(&row.span_id),
        column::FLAGS => row.flags.map_or(Cell::Null, |v| Cell::U64(u64::from(v))),
        column::EVENT_NAME => optional_text(&row.event_name),
        column::ATTRIBUTES => object_cell(&row.attributes),
        column::RESOURCE_ATTRIBUTES => object_cell(&row.resource_attributes),
        column::SCOPE_NAME => optional_text(&row.scope_name),
        column::SCOPE_VERSION => optional_text(&row.scope_version),
        _ => return None,
    })
}

fn body_to_string(body: Option<&AnyValue>) -> Option<String> {
    let v = body?;
    let json = any_value_to_json(&Some(v.clone()));
    match json {
        Json::Null => None,
        Json::String(s) => Some(s),
        other => Some(other.to_string()),
    }
}

fn hex_opt(bytes: &[u8]) -> Option<String> {
    (!bytes.is_empty()).then(|| hex::encode(bytes))
}

fn parse_hex_id(
    what: &str,
    col: &str,
    row: usize,
    s: &str,
    expected_len: usize,
) -> Result<Vec<u8>, SaciError> {
    if s.is_empty() {
        return Ok(Vec::new());
    }
    let decoded = hex::decode(s.trim()).map_err(|e| {
        SaciError::generic(format!("{what}: row {row} '{col}' is not valid hex: {e}"))
    })?;
    if decoded.len() != expected_len {
        return Err(SaciError::generic(format!(
            "{what}: row {row} '{col}' decoded to {} bytes, expected {expected_len}",
            decoded.len()
        )));
    }
    Ok(decoded)
}

/// Convert an [`ExportLogsServiceRequest`] into a [`RecordBatch`] projected to
/// `target` (or [`logs_schema`]).
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if a declared non-nullable column has no
/// value or cannot be cast to its declared Arrow type.
pub fn logs_request_to_record_batch(
    request: &ExportLogsServiceRequest,
    target: Option<&Schema>,
) -> Result<RecordBatch, SaciError> {
    let mut rows = Vec::new();
    for resource_logs in &request.resource_logs {
        let resource = Arc::new(attributes_to_json(resource_logs.resource.as_ref()));
        for scope_logs in &resource_logs.scope_logs {
            let scope = scope_logs.scope.as_ref();
            let scope_name = scope.and_then(|s| empty_to_none(&s.name));
            let scope_version = scope.and_then(|s| empty_to_none(&s.version));
            for rec in &scope_logs.log_records {
                let ts = if rec.time_unix_nano != 0 {
                    rec.time_unix_nano
                } else {
                    rec.observed_time_unix_nano
                };
                rows.push(LogRow {
                    timestamp: ts,
                    observed_timestamp: nonzero(rec.observed_time_unix_nano),
                    severity_number: rec.severity_number,
                    severity_text: empty_to_none(&rec.severity_text),
                    body: body_to_string(rec.body.as_ref()),
                    trace_id: hex_opt(&rec.trace_id),
                    span_id: hex_opt(&rec.span_id),
                    flags: (rec.flags != 0).then_some(rec.flags),
                    event_name: empty_to_none(&rec.event_name),
                    attributes: attributes_to_json_from(&rec.attributes),
                    resource_attributes: Arc::clone(&resource),
                    scope_name: scope_name.clone(),
                    scope_version: scope_version.clone(),
                });
            }
        }
    }

    let schema = target.map_or_else(logs_schema, |s| Arc::new(s.clone()));
    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let name = field.name();
        let cells: Vec<Cell> = rows
            .iter()
            .map(|r| {
                if let Some(c) = canonical_log_cell(r, name) {
                    c
                } else if let Some(val) = r.attributes.get(name) {
                    json_to_cell(val)
                } else if let Some(val) = r.resource_attributes.get(name) {
                    json_to_cell(val)
                } else {
                    Cell::Null
                }
            })
            .collect();
        columns.push(build_column(field, cells)?);
    }
    RecordBatch::try_new(schema, columns)
        .map_err(|e| SaciError::generic(format!("{SOURCE_WHAT}: cannot build batch: {e}")))
}

fn is_canonical_log_col(name: &str) -> bool {
    matches!(
        name,
        column::TIMESTAMP
            | column::OBSERVED_TIMESTAMP
            | column::SEVERITY_NUMBER
            | column::SEVERITY_TEXT
            | column::BODY
            | column::TRACE_ID
            | column::SPAN_ID
            | column::FLAGS
            | column::EVENT_NAME
            | column::ATTRIBUTES
            | column::RESOURCE_ATTRIBUTES
            | column::SCOPE_NAME
            | column::SCOPE_VERSION
    )
}

/// Convert a [`RecordBatch`] into an [`ExportLogsServiceRequest`].
///
/// Any column not matching the canonical log column names is attached as a
/// typed OTLP `KeyValue` attribute on the resulting [`LogRecord`].
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if `attributes`, `resource_attributes`,
/// `trace_id`, or `span_id` holds an invalid value.
pub fn record_batch_to_logs_request(
    batch: &RecordBatch,
    service_name: Option<&str>,
) -> Result<ExportLogsServiceRequest, SaciError> {
    let fallback_ts = now_unix_nanos();
    let schema = batch.schema();
    type LogGroup = (
        String,
        Vec<KeyValue>,
        String,
        Option<InstrumentationScope>,
        Vec<LogRecord>,
    );
    let mut grouped: Vec<LogGroup> = Vec::new();

    for row in 0..batch.num_rows() {
        let mut timestamp = fallback_ts;
        let mut observed_timestamp = 0u64;
        let mut severity_number = 0i32;
        let mut severity_text = String::new();
        let mut body: Option<AnyValue> = None;
        let mut trace_id = Vec::new();
        let mut span_id = Vec::new();
        let mut flags = 0u32;
        let mut event_name = String::new();
        let mut attr_map = Map::new();
        let mut extra_attrs: Vec<KeyValue> = Vec::new();
        let mut res_attrs: Vec<KeyValue> = Vec::new();
        let mut scope_name = String::new();
        let mut scope_version = String::new();

        for (col_idx, field) in schema.fields().iter().enumerate() {
            let name = field.name().as_str();
            let Some(cell) = cell_at(batch, col_idx, row) else {
                continue;
            };
            if matches!(cell, Cell::Null) {
                continue;
            }
            if is_canonical_log_col(name) {
                match name {
                    column::TIMESTAMP => {
                        if let Some(ts) = u64_of(&cell) {
                            timestamp = ts;
                        }
                    }
                    column::OBSERVED_TIMESTAMP => {
                        if let Some(ts) = u64_of(&cell) {
                            observed_timestamp = ts;
                        }
                    }
                    column::SEVERITY_NUMBER => {
                        severity_number = match cell {
                            Cell::I64(v) => v as i32,
                            Cell::U64(v) => v as i32,
                            _ => 0,
                        };
                    }
                    column::SEVERITY_TEXT => {
                        if let Cell::Text(s) = cell {
                            severity_text = s;
                        }
                    }
                    column::BODY => {
                        let s = match cell {
                            Cell::Text(s) => s,
                            other => cell_to_json(&other).to_string(),
                        };
                        body = Some(AnyValue {
                            value: Some(any_value::Value::StringValue(s)),
                        });
                    }
                    column::TRACE_ID => {
                        if let Cell::Text(s) = cell {
                            trace_id = parse_hex_id(SINK_WHAT, name, row, &s, 16)?;
                        }
                    }
                    column::SPAN_ID => {
                        if let Cell::Text(s) = cell {
                            span_id = parse_hex_id(SINK_WHAT, name, row, &s, 8)?;
                        }
                    }
                    column::FLAGS => {
                        flags = u64_of(&cell).unwrap_or(0) as u32;
                    }
                    column::EVENT_NAME => {
                        if let Cell::Text(s) = cell {
                            event_name = s;
                        }
                    }
                    column::ATTRIBUTES => {
                        if let Cell::Text(s) = cell {
                            let parsed = parse_object(SINK_WHAT, name, &s)?;
                            for (k, v) in parsed {
                                attr_map.insert(k, v);
                            }
                        }
                    }
                    column::RESOURCE_ATTRIBUTES => {
                        if let Cell::Text(s) = cell {
                            let parsed = parse_object(SINK_WHAT, name, &s)?;
                            res_attrs = json_into_attributes(&parsed);
                        }
                    }
                    column::SCOPE_NAME => {
                        if let Cell::Text(s) = cell {
                            scope_name = s;
                        }
                    }
                    column::SCOPE_VERSION => {
                        if let Cell::Text(s) = cell {
                            scope_version = s;
                        }
                    }
                    _ => {}
                }
            } else {
                extra_attrs.push(KeyValue {
                    key: name.to_string(),
                    value: Some(json_to_any_value(&cell_to_json(&cell))),
                    key_strindex: 0,
                });
            }
        }

        let mut attributes = json_into_attributes(&attr_map);
        for kv in extra_attrs {
            if !attributes.iter().any(|existing| existing.key == kv.key) {
                attributes.push(kv);
            }
        }
        if let Some(svc) = service_name
            && !res_attrs.iter().any(|kv| kv.key == "service.name")
        {
            res_attrs.push(KeyValue {
                key: "service.name".to_string(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::StringValue(svc.to_string())),
                }),
                key_strindex: 0,
            });
        }
        crate::connector::otlp::schema::finite_attributes(
            &format!("row {row}'s attributes"),
            &attributes,
        )?;
        crate::connector::otlp::schema::finite_attributes(
            &format!("row {row}'s resource_attributes"),
            &res_attrs,
        )?;
        let scope = if scope_name.is_empty() && scope_version.is_empty() {
            None
        } else {
            Some(InstrumentationScope {
                name: scope_name,
                version: scope_version,
                attributes: Vec::new(),
                dropped_attributes_count: 0,
            })
        };
        let r_key = attributes_key(&res_attrs);
        let s_key = scope_key(&scope);
        let rec = LogRecord {
            time_unix_nano: timestamp,
            observed_time_unix_nano: observed_timestamp,
            severity_number,
            severity_text,
            body,
            attributes,
            dropped_attributes_count: 0,
            flags,
            trace_id,
            span_id,
            event_name,
        };
        if let Some(entry) = grouped
            .iter_mut()
            .find(|(rk, _, sk, _, _)| rk == &r_key && sk == &s_key)
        {
            entry.4.push(rec);
        } else {
            grouped.push((r_key, res_attrs, s_key, scope, vec![rec]));
        }
    }

    let mut resource_logs: Vec<ResourceLogs> = Vec::new();
    for (r_key, res_attrs, _, scope, recs) in grouped {
        let scope_entry = ScopeLogs {
            scope,
            log_records: recs,
            schema_url: String::new(),
        };
        if let Some(rl) = resource_logs.iter_mut().find(|rl| {
            let attrs = rl
                .resource
                .as_ref()
                .map(|r| r.attributes.as_slice())
                .unwrap_or(&[]);
            attributes_key(attrs) == r_key
        }) {
            rl.scope_logs.push(scope_entry);
        } else {
            resource_logs.push(ResourceLogs {
                resource: Some(Resource {
                    attributes: res_attrs,
                    dropped_attributes_count: 0,
                    entity_refs: Vec::new(),
                }),
                scope_logs: vec![scope_entry],
                schema_url: String::new(),
            });
        }
    }

    Ok(ExportLogsServiceRequest { resource_logs })
}

/// Encode an [`ExportLogsServiceRequest`] as Protobuf or JSON.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if JSON serialization fails.
pub fn encode_logs(
    encoding: Encoding,
    request: &ExportLogsServiceRequest,
) -> Result<Vec<u8>, SaciError> {
    match encoding {
        Encoding::Protobuf => Ok(request.encode_to_vec()),
        Encoding::Json => serde_json::to_vec(request).map_err(|e| {
            SaciError::generic(format!(
                "{SINK_WHAT}: cannot encode logs request as JSON: {e}"
            ))
        }),
    }
}

/// Decode an [`ExportLogsServiceRequest`] from Protobuf or JSON.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if the payload cannot be decoded.
pub fn decode_logs(
    encoding: Encoding,
    what: &str,
    body: &[u8],
) -> Result<ExportLogsServiceRequest, SaciError> {
    match encoding {
        Encoding::Protobuf => ExportLogsServiceRequest::decode(body).map_err(|e| {
            SaciError::generic(format!("{what}: the body is not an OTLP logs request: {e}"))
        }),
        Encoding::Json => {
            let mut value: Json = serde_json::from_slice(body).map_err(|e| {
                SaciError::generic(format!("{what}: the body is not an OTLP logs request: {e}"))
            })?;
            normalize_int64_strings(&mut value);
            serde_json::from_value(value).map_err(|e| {
                SaciError::generic(format!("{what}: the body is not an OTLP logs request: {e}"))
            })
        }
    }
}

/// Encode an [`ExportLogsServiceResponse`] as Protobuf or JSON.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if JSON serialization fails.
pub fn encode_logs_response(
    encoding: Encoding,
    response: &ExportLogsServiceResponse,
) -> Result<Vec<u8>, SaciError> {
    match encoding {
        Encoding::Protobuf => Ok(response.encode_to_vec()),
        Encoding::Json => serde_json::to_vec(response).map_err(|e| {
            SaciError::generic(format!(
                "{SOURCE_WHAT}: cannot encode response as JSON: {e}"
            ))
        }),
    }
}

fn logs_decoder() -> Arc<DecodeSignalFn> {
    Arc::new(|what, encoding, body, target| {
        let request = decode_logs(encoding, what, body)?;
        let batch = logs_request_to_record_batch(&request, target)?;
        let encoded = encode_logs_response(
            encoding,
            &ExportLogsServiceResponse {
                partial_success: None,
            },
        )?;
        Ok((batch, encoded, None))
    })
}

/// Listening or pulling OTLP/HTTP logs [`Source`].
pub struct OtlpLogsSource(OtlpHttpSource);

impl OtlpLogsSource {
    /// Build the OTLP logs source, binding a push listener or configuring pull polling.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] on invalid mode, bind, or TLS settings.
    pub fn new(
        config: OtlpLogsSourceConfig,
        target: Option<Arc<Schema>>,
    ) -> Result<Self, SaciError> {
        let mode = config.resolve_mode(SOURCE_WHAT)?;
        Ok(Self(OtlpHttpSource::new(
            SOURCE_WHAT,
            mode,
            logs_schema(),
            target,
            logs_decoder(),
        )?))
    }

    /// The bound address of a push source, or `None` in pull mode.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.0.local_addr()
    }
}

#[async_trait]
impl Source for OtlpLogsSource {
    fn schema(&self) -> Arc<Schema> {
        self.0.schema()
    }

    async fn next_batch(&mut self) -> Result<Option<RecordBatch>, SaciError> {
        self.0.next_batch().await
    }
}

/// OTLP/HTTP logs exporter [`Sink`].
pub struct OtlpLogsSink {
    exporter: HttpExporter,
    service_name: Option<String>,
}

impl OtlpLogsSink {
    /// Build the OTLP logs sink, resolving its endpoint and opening its HTTP client.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] on invalid URL, headers, or TLS settings.
    pub fn new(
        config: OtlpLogsSinkConfig,
        declared: Option<Arc<Schema>>,
    ) -> Result<Self, SaciError> {
        let endpoint = config.endpoint(SINK_WHAT)?;
        let exporter = HttpExporter::new(
            SINK_WHAT,
            declared.unwrap_or_else(logs_schema),
            endpoint,
            config.encoding,
            &config.headers,
            config.timeout_ms,
            config.batch_rows,
            config.tls.as_ref(),
        )?;
        Ok(Self {
            exporter,
            service_name: config.service_name.clone(),
        })
    }

    /// Resolved OTLP logs endpoint URL.
    pub fn endpoint(&self) -> &str {
        self.exporter.endpoint()
    }
}

#[async_trait]
impl Sink for OtlpLogsSink {
    async fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
        let service_name = self.service_name.as_deref();
        self.exporter
            .write_chunked(batch, |slice, encoding| {
                let request = record_batch_to_logs_request(slice, service_name)?;
                encode_logs(encoding, &request)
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

/// Factory for the `otlp-logs` connector.
pub struct OtlpLogsConnector;

impl Connector for OtlpLogsConnector {
    fn name(&self) -> &'static str {
        LOGS_NAME
    }

    fn source(
        &self,
        config: &ConfigValue,
        _ctx: &ConnectorContext,
    ) -> Result<Box<dyn Source>, SaciError> {
        let cfg = OtlpLogsSourceConfig::deserialize(without_fields(config))
            .map_err(|e| SaciError::configuration(format!("{SOURCE_WHAT} config: {e}")))?;
        let schema = parse_optional_fields(config, SOURCE_WHAT)?
            .map(|fields| schema_of(&fields))
            .transpose()?;
        Ok(Box::new(OtlpLogsSource::new(cfg, schema)?))
    }

    fn sink(
        &self,
        config: &ConfigValue,
        _ctx: &ConnectorContext,
    ) -> Result<Box<dyn Sink>, SaciError> {
        let cfg = OtlpLogsSinkConfig::deserialize(without_fields(config))
            .map_err(|e| SaciError::configuration(format!("{SINK_WHAT} config: {e}")))?;
        let schema = parse_optional_fields(config, SINK_WHAT)?
            .map(|fields| schema_of(&fields))
            .transpose()?;
        Ok(Box::new(OtlpLogsSink::new(cfg, schema)?))
    }

    fn rebuild(&self, _role: Role, _config: &ConfigValue) -> Rebuild {
        Rebuild::Yes
    }

    fn live(&self, config: &ConfigValue) -> bool {
        super::OtlpMetricsConnector.live(config)
    }

    fn detail_keys(&self, role: Role) -> &'static [&'static str] {
        super::OtlpMetricsConnector.detail_keys(role)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringArray};

    #[test]
    fn canonical_logs_round_trip_protobuf_and_json() {
        let schema = logs_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow_array::UInt64Array::from(vec![
                    1_700_000_000_000_000_000,
                ])),
                Arc::new(arrow_array::UInt64Array::from(vec![Some(
                    1_700_000_000_000_000_123,
                )])),
                Arc::new(arrow_array::Int32Array::from(vec![9])),
                Arc::new(StringArray::from(vec![Some("INFO")])),
                Arc::new(StringArray::from(vec![Some("user signed in")])),
                Arc::new(StringArray::from(vec![Some(
                    "0123456789abcdef0123456789abcdef",
                )])),
                Arc::new(StringArray::from(vec![Some("0123456789abcdef")])),
                Arc::new(arrow_array::UInt32Array::from(vec![Some(1)])),
                Arc::new(StringArray::from(vec![Some("auth.login")])),
                Arc::new(StringArray::from(vec![Some("{\"user_id\":42}")])),
                Arc::new(StringArray::from(vec![Some("{\"service.name\":\"auth\"}")])),
                Arc::new(StringArray::from(vec![Some("auth-lib")])),
                Arc::new(StringArray::from(vec![Some("1.2.3")])),
            ],
        )
        .expect("batch");

        let req = record_batch_to_logs_request(&batch, None).expect("encode req");
        for enc in [Encoding::Protobuf, Encoding::Json] {
            let bytes = encode_logs(enc, &req).expect("encode bytes");
            let decoded_req = decode_logs(enc, SOURCE_WHAT, &bytes).expect("decode bytes");
            let out = logs_request_to_record_batch(&decoded_req, None).expect("to batch");
            assert_eq!(out, batch);
        }
    }

    #[test]
    fn custom_declared_fields_round_trip_through_log_attributes() {
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("item", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&declared),
            vec![
                Arc::new(Int64Array::from(vec![7, 8])),
                Arc::new(StringArray::from(vec!["widget", "gadget"])),
            ],
        )
        .expect("batch");
        let req = record_batch_to_logs_request(&batch, Some("orders")).expect("encode");
        let bytes = encode_logs(Encoding::Protobuf, &req).expect("bytes");
        let decoded = decode_logs(Encoding::Protobuf, SOURCE_WHAT, &bytes).expect("decode");
        let out = logs_request_to_record_batch(&decoded, Some(&declared)).expect("project");
        assert_eq!(out, batch);
    }

    #[tokio::test]
    async fn logs_source_sink_and_factory_build_without_external_requests() {
        let ctx = ConnectorContext::new(None);
        let src_cfg =
            crate::connector::from_kdl_str("bind \"127.0.0.1:0\"\nfield \"id\" type=\"int64\"")
                .expect("src kdl");
        let src = OtlpLogsConnector
            .source(&src_cfg, &ctx)
            .expect("source builds");
        assert_eq!(src.schema().fields().len(), 1);
        assert!(OtlpLogsConnector.live(&src_cfg));
        assert_eq!(OtlpLogsConnector.name(), LOGS_NAME);

        let sink_cfg =
            crate::connector::from_kdl_str("url \"http://127.0.0.1:1\"\nservice_name \"orders\"")
                .expect("sink kdl");
        let mut sink = OtlpLogsConnector
            .sink(&sink_cfg, &ctx)
            .expect("sink builds");
        let empty = RecordBatch::new_empty(sink.schema());
        sink.write_batch(&empty)
            .await
            .expect("empty batch succeeds");
        sink.finish().await.expect("finish succeeds");
        assert_eq!(sink.pending_rows(), Some(0));

        let direct = OtlpLogsSink::new(
            OtlpLogsSinkConfig {
                url: "http://127.0.0.1:4318".to_string(),
                encoding: Encoding::Json,
                headers: Default::default(),
                timeout_ms: 5_000,
                service_name: None,
                batch_rows: 100,
                tls: None,
            },
            None,
        )
        .expect("direct sink");
        assert_eq!(direct.endpoint(), "http://127.0.0.1:4318/v1/logs");
    }

    #[test]
    fn logs_sink_rejects_malformed_trace_and_span_ids() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(column::TRACE_ID, DataType::Utf8, false),
            Field::new(column::SPAN_ID, DataType::Utf8, false),
        ]));
        let bad_trace = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["not-hex"])),
                Arc::new(StringArray::from(vec!["0123456789abcdef"])),
            ],
        )
        .expect("batch");
        assert!(record_batch_to_logs_request(&bad_trace, None).is_err());

        let short_span = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["0123456789abcdef0123456789abcdef"])),
                Arc::new(StringArray::from(vec!["0123"])),
            ],
        )
        .expect("batch");
        assert!(record_batch_to_logs_request(&short_span, None).is_err());

        let nan_attr = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "latency",
                DataType::Float64,
                false,
            )])),
            vec![Arc::new(arrow_array::Float64Array::from(vec![f64::NAN]))],
        )
        .expect("nan batch");
        assert!(record_batch_to_logs_request(&nan_attr, None).is_err());
    }
}
