//! The OTLP traces connector (`otlp-traces`): OpenTelemetry spans over OTLP/HTTP
//! (`POST /v1/traces` in Protobuf or JSON).

use std::net::SocketAddr;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::span::{Event, Link, SpanKind};
use opentelemetry_proto::tonic::trace::v1::status::StatusCode;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status};
use prost::Message as _;
use serde::Deserialize;
use serde_json::{Map, Value as Json};

use crate::connector::otlp::config::Encoding;
pub use crate::connector::otlp::config::{OtlpTracesSinkConfig, OtlpTracesSourceConfig};
use crate::connector::otlp::schema::{
    Cell, attributes_key, attributes_to_json, attributes_to_json_from, build_column, cell_at,
    cell_to_json, empty_to_none, json_into_attributes, json_to_any_value, json_to_cell,
    normalize_int64_strings, now_unix_nanos, object_cell, optional_text, parse_object, scope_key,
    u64_of,
};
use crate::connector::otlp::sink::HttpExporter;
use crate::connector::otlp::source::{DecodeSignalFn, OtlpHttpSource};
use crate::connector::schema::without_fields;
use crate::connector::{
    ConfigValue, Connector, ConnectorContext, Rebuild, Role, parse_optional_fields, schema_of,
};
use crate::error::SaciError;
use crate::io::{Sink, Source};

/// The name the `otlp-traces` connector registers under.
pub const TRACES_NAME: &str = "otlp-traces";

const SOURCE_WHAT: &str = "OtlpTracesSource";
const SINK_WHAT: &str = "OtlpTracesSink";

/// Canonical column names for [`traces_schema`].
pub mod column {
    /// 32-char lowercase hex W3C trace ID (`Utf8`, non-null).
    pub const TRACE_ID: &str = "trace_id";
    /// 16-char lowercase hex W3C span ID (`Utf8`, non-null).
    pub const SPAN_ID: &str = "span_id";
    /// 16-char lowercase hex parent span ID (`Utf8`, nullable).
    pub const PARENT_SPAN_ID: &str = "parent_span_id";
    /// W3C trace state string (`Utf8`, nullable).
    pub const TRACE_STATE: &str = "trace_state";
    /// Span operation name (`Utf8`, non-null).
    pub const NAME: &str = "name";
    /// Span kind (`"internal"`, `"server"`, `"client"`, `"producer"`, `"consumer"`, `"unspecified"`) (`Utf8`, non-null).
    pub const KIND: &str = "kind";
    /// Start timestamp in Unix nanoseconds (`UInt64`, non-null).
    pub const START_TIMESTAMP: &str = "start_timestamp";
    /// End timestamp in Unix nanoseconds (`UInt64`, non-null).
    pub const END_TIMESTAMP: &str = "end_timestamp";
    /// Status code (`"unset"`, `"ok"`, `"error"`) (`Utf8`, non-null).
    pub const STATUS_CODE: &str = "status_code";
    /// Status description (`Utf8`, nullable).
    pub const STATUS_MESSAGE: &str = "status_message";
    /// JSON object holding span attributes (`Utf8`, nullable).
    pub const ATTRIBUTES: &str = "attributes";
    /// JSON array holding span events (`Utf8`, nullable).
    pub const EVENTS: &str = "events";
    /// JSON array holding span links (`Utf8`, nullable).
    pub const LINKS: &str = "links";
    /// JSON object holding resource attributes (`Utf8`, nullable).
    pub const RESOURCE_ATTRIBUTES: &str = "resource_attributes";
    /// Instrumentation scope name (`Utf8`, nullable).
    pub const SCOPE_NAME: &str = "scope_name";
    /// Instrumentation scope version (`Utf8`, nullable).
    pub const SCOPE_VERSION: &str = "scope_version";
}

/// The canonical Arrow schema for OTLP trace spans.
pub fn traces_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new(column::TRACE_ID, DataType::Utf8, false),
        Field::new(column::SPAN_ID, DataType::Utf8, false),
        Field::new(column::PARENT_SPAN_ID, DataType::Utf8, true),
        Field::new(column::TRACE_STATE, DataType::Utf8, true),
        Field::new(column::NAME, DataType::Utf8, false),
        Field::new(column::KIND, DataType::Utf8, false),
        Field::new(column::START_TIMESTAMP, DataType::UInt64, false),
        Field::new(column::END_TIMESTAMP, DataType::UInt64, false),
        Field::new(column::STATUS_CODE, DataType::Utf8, false),
        Field::new(column::STATUS_MESSAGE, DataType::Utf8, true),
        Field::new(column::ATTRIBUTES, DataType::Utf8, true),
        Field::new(column::EVENTS, DataType::Utf8, true),
        Field::new(column::LINKS, DataType::Utf8, true),
        Field::new(column::RESOURCE_ATTRIBUTES, DataType::Utf8, true),
        Field::new(column::SCOPE_NAME, DataType::Utf8, true),
        Field::new(column::SCOPE_VERSION, DataType::Utf8, true),
    ]))
}

struct TraceRow {
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    trace_state: Option<String>,
    name: String,
    kind: String,
    start_timestamp: u64,
    end_timestamp: u64,
    status_code: String,
    status_message: Option<String>,
    attributes: Map<String, Json>,
    events: Option<String>,
    links: Option<String>,
    resource_attributes: Arc<Map<String, Json>>,
    scope_name: Option<String>,
    scope_version: Option<String>,
}

fn kind_to_str(kind: i32) -> &'static str {
    match SpanKind::try_from(kind) {
        Ok(SpanKind::Internal) => "internal",
        Ok(SpanKind::Server) => "server",
        Ok(SpanKind::Client) => "client",
        Ok(SpanKind::Producer) => "producer",
        Ok(SpanKind::Consumer) => "consumer",
        _ => "unspecified",
    }
}

fn str_to_kind(s: &str) -> Result<i32, SaciError> {
    match s.trim().to_ascii_lowercase().as_str() {
        "" | "unspecified" => Ok(SpanKind::Unspecified as i32),
        "internal" => Ok(SpanKind::Internal as i32),
        "server" => Ok(SpanKind::Server as i32),
        "client" => Ok(SpanKind::Client as i32),
        "producer" => Ok(SpanKind::Producer as i32),
        "consumer" => Ok(SpanKind::Consumer as i32),
        other => Err(SaciError::generic(format!(
            "{SINK_WHAT}: unknown span kind '{other}'"
        ))),
    }
}

fn status_code_to_str(status: Option<&Status>) -> &'static str {
    match status.and_then(|s| StatusCode::try_from(s.code).ok()) {
        Some(StatusCode::Ok) => "ok",
        Some(StatusCode::Error) => "error",
        _ => "unset",
    }
}

fn str_to_status_code(s: &str) -> Result<i32, SaciError> {
    match s.trim().to_ascii_lowercase().as_str() {
        "" | "unset" => Ok(StatusCode::Unset as i32),
        "ok" => Ok(StatusCode::Ok as i32),
        "error" => Ok(StatusCode::Error as i32),
        other => Err(SaciError::generic(format!(
            "{SINK_WHAT}: unknown span status_code '{other}'"
        ))),
    }
}

fn events_to_json(events: &[Event]) -> Option<String> {
    if events.is_empty() {
        return None;
    }
    let arr: Vec<Json> = events
        .iter()
        .map(|ev| {
            let mut obj = Map::new();
            obj.insert("name".to_string(), Json::String(ev.name.clone()));
            obj.insert(
                "timestamp".to_string(),
                Json::Number(ev.time_unix_nano.into()),
            );
            let attrs = attributes_to_json_from(&ev.attributes);
            if !attrs.is_empty() {
                obj.insert("attributes".to_string(), Json::Object(attrs));
            }
            Json::Object(obj)
        })
        .collect();
    Some(Json::Array(arr).to_string())
}

fn json_to_events(row: usize, raw: &str) -> Result<Vec<Event>, SaciError> {
    let Json::Array(arr) = serde_json::from_str::<Json>(raw).map_err(|e| {
        SaciError::generic(format!("{SINK_WHAT}: row {row} 'events' is not JSON: {e}"))
    })?
    else {
        return Err(SaciError::generic(format!(
            "{SINK_WHAT}: row {row} 'events' must be a JSON array"
        )));
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(obj) = item.as_object() else {
            return Err(SaciError::generic(format!(
                "{SINK_WHAT}: row {row} 'events' element must be an object"
            )));
        };
        let name = obj
            .get("name")
            .and_then(Json::as_str)
            .unwrap_or_default()
            .to_string();
        let ts = obj
            .get("timestamp")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
            })
            .unwrap_or(0);
        let attrs = obj
            .get("attributes")
            .and_then(Json::as_object)
            .map(json_into_attributes)
            .unwrap_or_default();
        crate::connector::otlp::schema::finite_attributes(
            &format!("row {row}'s event '{name}' attributes"),
            &attrs,
        )?;
        out.push(Event {
            time_unix_nano: ts,
            name,
            attributes: attrs,
            dropped_attributes_count: 0,
        });
    }
    Ok(out)
}

fn links_to_json(links: &[Link]) -> Option<String> {
    if links.is_empty() {
        return None;
    }
    let arr: Vec<Json> = links
        .iter()
        .map(|lk| {
            let mut obj = Map::new();
            obj.insert(
                "trace_id".to_string(),
                Json::String(hex::encode(&lk.trace_id)),
            );
            obj.insert(
                "span_id".to_string(),
                Json::String(hex::encode(&lk.span_id)),
            );
            if !lk.trace_state.is_empty() {
                obj.insert(
                    "trace_state".to_string(),
                    Json::String(lk.trace_state.clone()),
                );
            }
            if lk.flags != 0 {
                obj.insert("flags".to_string(), Json::Number(lk.flags.into()));
            }
            let attrs = attributes_to_json_from(&lk.attributes);
            if !attrs.is_empty() {
                obj.insert("attributes".to_string(), Json::Object(attrs));
            }
            Json::Object(obj)
        })
        .collect();
    Some(Json::Array(arr).to_string())
}

fn json_to_links(row: usize, raw: &str) -> Result<Vec<Link>, SaciError> {
    let Json::Array(arr) = serde_json::from_str::<Json>(raw).map_err(|e| {
        SaciError::generic(format!("{SINK_WHAT}: row {row} 'links' is not JSON: {e}"))
    })?
    else {
        return Err(SaciError::generic(format!(
            "{SINK_WHAT}: row {row} 'links' must be a JSON array"
        )));
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(obj) = item.as_object() else {
            return Err(SaciError::generic(format!(
                "{SINK_WHAT}: row {row} 'links' element must be an object"
            )));
        };
        let trace_id = obj
            .get("trace_id")
            .and_then(Json::as_str)
            .map(|s| parse_hex_id(SINK_WHAT, "links.trace_id", row, s, 16))
            .transpose()?
            .unwrap_or_default();
        let span_id = obj
            .get("span_id")
            .and_then(Json::as_str)
            .map(|s| parse_hex_id(SINK_WHAT, "links.span_id", row, s, 8))
            .transpose()?
            .unwrap_or_default();
        let trace_state = obj
            .get("trace_state")
            .and_then(Json::as_str)
            .unwrap_or_default()
            .to_string();
        let attrs = obj
            .get("attributes")
            .and_then(Json::as_object)
            .map(json_into_attributes)
            .unwrap_or_default();
        crate::connector::otlp::schema::finite_attributes(
            &format!("row {row}'s link attributes"),
            &attrs,
        )?;
        let flags = obj.get("flags").and_then(Json::as_u64).unwrap_or(0) as u32;
        out.push(Link {
            trace_id,
            span_id,
            trace_state,
            attributes: attrs,
            dropped_attributes_count: 0,
            flags,
        });
    }
    Ok(out)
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

fn canonical_trace_cell(row: &TraceRow, name: &str) -> Option<Cell> {
    Some(match name {
        column::TRACE_ID => Cell::Text(row.trace_id.clone()),
        column::SPAN_ID => Cell::Text(row.span_id.clone()),
        column::PARENT_SPAN_ID => optional_text(&row.parent_span_id),
        column::TRACE_STATE => optional_text(&row.trace_state),
        column::NAME => Cell::Text(row.name.clone()),
        column::KIND => Cell::Text(row.kind.clone()),
        column::START_TIMESTAMP => Cell::U64(row.start_timestamp),
        column::END_TIMESTAMP => Cell::U64(row.end_timestamp),
        column::STATUS_CODE => Cell::Text(row.status_code.clone()),
        column::STATUS_MESSAGE => optional_text(&row.status_message),
        column::ATTRIBUTES => object_cell(&row.attributes),
        column::EVENTS => optional_text(&row.events),
        column::LINKS => optional_text(&row.links),
        column::RESOURCE_ATTRIBUTES => object_cell(&row.resource_attributes),
        column::SCOPE_NAME => optional_text(&row.scope_name),
        column::SCOPE_VERSION => optional_text(&row.scope_version),
        _ => return None,
    })
}

fn is_canonical_trace_col(name: &str) -> bool {
    matches!(
        name,
        column::TRACE_ID
            | column::SPAN_ID
            | column::PARENT_SPAN_ID
            | column::TRACE_STATE
            | column::NAME
            | column::KIND
            | column::START_TIMESTAMP
            | column::END_TIMESTAMP
            | column::STATUS_CODE
            | column::STATUS_MESSAGE
            | column::ATTRIBUTES
            | column::EVENTS
            | column::LINKS
            | column::RESOURCE_ATTRIBUTES
            | column::SCOPE_NAME
            | column::SCOPE_VERSION
    )
}

/// Convert an [`ExportTraceServiceRequest`] into a [`RecordBatch`] projected to
/// `target` (or [`traces_schema`]).
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if a declared non-nullable column has no
/// value or cannot be cast to its declared Arrow type.
pub fn trace_request_to_record_batch(
    request: &ExportTraceServiceRequest,
    target: Option<&Schema>,
) -> Result<RecordBatch, SaciError> {
    let mut rows = Vec::new();
    for resource_spans in &request.resource_spans {
        let resource = Arc::new(attributes_to_json(resource_spans.resource.as_ref()));
        for scope_spans in &resource_spans.scope_spans {
            let scope = scope_spans.scope.as_ref();
            let scope_name = scope.and_then(|s| empty_to_none(&s.name));
            let scope_version = scope.and_then(|s| empty_to_none(&s.version));
            for span in &scope_spans.spans {
                rows.push(TraceRow {
                    trace_id: hex::encode(&span.trace_id),
                    span_id: hex::encode(&span.span_id),
                    parent_span_id: (!span.parent_span_id.is_empty())
                        .then(|| hex::encode(&span.parent_span_id)),
                    trace_state: empty_to_none(&span.trace_state),
                    name: if span.name.is_empty() {
                        "saci_span".to_string()
                    } else {
                        span.name.clone()
                    },
                    kind: kind_to_str(span.kind).to_string(),
                    start_timestamp: span.start_time_unix_nano,
                    end_timestamp: span.end_time_unix_nano,
                    status_code: status_code_to_str(span.status.as_ref()).to_string(),
                    status_message: span.status.as_ref().and_then(|s| empty_to_none(&s.message)),
                    attributes: attributes_to_json_from(&span.attributes),
                    events: events_to_json(&span.events),
                    links: links_to_json(&span.links),
                    resource_attributes: Arc::clone(&resource),
                    scope_name: scope_name.clone(),
                    scope_version: scope_version.clone(),
                });
            }
        }
    }

    let schema = target.map_or_else(traces_schema, |s| Arc::new(s.clone()));
    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let name = field.name();
        let cells: Vec<Cell> = rows
            .iter()
            .map(|r| {
                if let Some(c) = canonical_trace_cell(r, name) {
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

fn synthetic_trace_id(seed: u64, row: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(16);
    out.extend_from_slice(&seed.to_be_bytes());
    out.extend_from_slice(&((row as u64) + 1).to_be_bytes());
    out
}

fn synthetic_span_id(row: usize) -> Vec<u8> {
    ((row as u64) + 1).to_be_bytes().to_vec()
}

/// Convert a [`RecordBatch`] into an [`ExportTraceServiceRequest`].
///
/// Any column not matching the canonical span column names is attached as a
/// typed OTLP `KeyValue` attribute on the resulting [`Span`].
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if IDs, `kind`, `status_code`, `attributes`,
/// `events`, `links`, or `resource_attributes` hold invalid values.
pub fn record_batch_to_trace_request(
    batch: &RecordBatch,
    service_name: Option<&str>,
) -> Result<ExportTraceServiceRequest, SaciError> {
    let fallback_ts = now_unix_nanos();
    let schema = batch.schema();
    type SpanGroup = (
        String,
        Vec<KeyValue>,
        String,
        Option<InstrumentationScope>,
        Vec<Span>,
    );
    let mut grouped: Vec<SpanGroup> = Vec::new();

    for row in 0..batch.num_rows() {
        let mut trace_id: Option<Vec<u8>> = None;
        let mut span_id: Option<Vec<u8>> = None;
        let mut parent_span_id = Vec::new();
        let mut trace_state = String::new();
        let mut span_name = "saci_span".to_string();
        let mut kind = SpanKind::Internal as i32;
        let mut start_timestamp = fallback_ts;
        let mut end_timestamp = fallback_ts;
        let mut status_code = StatusCode::Unset as i32;
        let mut status_message = String::new();
        let mut attr_map = Map::new();
        let mut extra_attrs: Vec<KeyValue> = Vec::new();
        let mut events: Vec<Event> = Vec::new();
        let mut links: Vec<Link> = Vec::new();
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
            if is_canonical_trace_col(name) {
                match name {
                    column::TRACE_ID => {
                        if let Cell::Text(s) = cell {
                            let bytes = parse_hex_id(SINK_WHAT, name, row, &s, 16)?;
                            if !bytes.is_empty() {
                                trace_id = Some(bytes);
                            }
                        }
                    }
                    column::SPAN_ID => {
                        if let Cell::Text(s) = cell {
                            let bytes = parse_hex_id(SINK_WHAT, name, row, &s, 8)?;
                            if !bytes.is_empty() {
                                span_id = Some(bytes);
                            }
                        }
                    }
                    column::PARENT_SPAN_ID => {
                        if let Cell::Text(s) = cell {
                            parent_span_id = parse_hex_id(SINK_WHAT, name, row, &s, 8)?;
                        }
                    }
                    column::TRACE_STATE => {
                        if let Cell::Text(s) = cell {
                            trace_state = s;
                        }
                    }
                    column::NAME => {
                        if let Cell::Text(s) = cell {
                            span_name = s;
                        }
                    }
                    column::KIND => {
                        if let Cell::Text(s) = cell {
                            kind = str_to_kind(&s)?;
                        }
                    }
                    column::START_TIMESTAMP => {
                        if let Some(ts) = u64_of(&cell) {
                            start_timestamp = ts;
                        }
                    }
                    column::END_TIMESTAMP => {
                        if let Some(ts) = u64_of(&cell) {
                            end_timestamp = ts;
                        }
                    }
                    column::STATUS_CODE => {
                        if let Cell::Text(s) = cell {
                            status_code = str_to_status_code(&s)?;
                        }
                    }
                    column::STATUS_MESSAGE => {
                        if let Cell::Text(s) = cell {
                            status_message = s;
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
                    column::EVENTS => {
                        if let Cell::Text(s) = cell {
                            events = json_to_events(row, &s)?;
                        }
                    }
                    column::LINKS => {
                        if let Cell::Text(s) = cell {
                            links = json_to_links(row, &s)?;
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
        let status = if status_code == StatusCode::Unset as i32 && status_message.is_empty() {
            None
        } else {
            Some(Status {
                message: status_message,
                code: status_code,
            })
        };
        let r_key = attributes_key(&res_attrs);
        let s_key = scope_key(&scope);
        let span = Span {
            trace_id: trace_id.unwrap_or_else(|| synthetic_trace_id(fallback_ts, row)),
            span_id: span_id.unwrap_or_else(|| synthetic_span_id(row)),
            trace_state,
            parent_span_id,
            flags: 0,
            name: span_name,
            kind,
            start_time_unix_nano: start_timestamp,
            end_time_unix_nano: end_timestamp.max(start_timestamp),
            attributes,
            dropped_attributes_count: 0,
            events,
            dropped_events_count: 0,
            links,
            dropped_links_count: 0,
            status,
        };
        if let Some(entry) = grouped
            .iter_mut()
            .find(|(rk, _, sk, _, _)| rk == &r_key && sk == &s_key)
        {
            entry.4.push(span);
        } else {
            grouped.push((r_key, res_attrs, s_key, scope, vec![span]));
        }
    }

    let mut resource_spans: Vec<ResourceSpans> = Vec::new();
    for (r_key, res_attrs, _, scope, spans) in grouped {
        let scope_entry = ScopeSpans {
            scope,
            spans,
            schema_url: String::new(),
        };
        if let Some(rs) = resource_spans.iter_mut().find(|rs| {
            let attrs = rs
                .resource
                .as_ref()
                .map(|r| r.attributes.as_slice())
                .unwrap_or(&[]);
            attributes_key(attrs) == r_key
        }) {
            rs.scope_spans.push(scope_entry);
        } else {
            resource_spans.push(ResourceSpans {
                resource: Some(Resource {
                    attributes: res_attrs,
                    dropped_attributes_count: 0,
                    entity_refs: Vec::new(),
                }),
                scope_spans: vec![scope_entry],
                schema_url: String::new(),
            });
        }
    }

    Ok(ExportTraceServiceRequest { resource_spans })
}

/// Encode an [`ExportTraceServiceRequest`] as Protobuf or JSON.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if JSON serialization fails.
pub fn encode_traces(
    encoding: Encoding,
    request: &ExportTraceServiceRequest,
) -> Result<Vec<u8>, SaciError> {
    match encoding {
        Encoding::Protobuf => Ok(request.encode_to_vec()),
        Encoding::Json => serde_json::to_vec(request).map_err(|e| {
            SaciError::generic(format!(
                "{SINK_WHAT}: cannot encode traces request as JSON: {e}"
            ))
        }),
    }
}

/// Decode an [`ExportTraceServiceRequest`] from Protobuf or JSON.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if the payload cannot be decoded.
pub fn decode_traces(
    encoding: Encoding,
    what: &str,
    body: &[u8],
) -> Result<ExportTraceServiceRequest, SaciError> {
    match encoding {
        Encoding::Protobuf => ExportTraceServiceRequest::decode(body).map_err(|e| {
            SaciError::generic(format!(
                "{what}: the body is not an OTLP traces request: {e}"
            ))
        }),
        Encoding::Json => {
            let mut value: Json = serde_json::from_slice(body).map_err(|e| {
                SaciError::generic(format!(
                    "{what}: the body is not an OTLP traces request: {e}"
                ))
            })?;
            normalize_int64_strings(&mut value);
            serde_json::from_value(value).map_err(|e| {
                SaciError::generic(format!(
                    "{what}: the body is not an OTLP traces request: {e}"
                ))
            })
        }
    }
}

/// Encode an [`ExportTraceServiceResponse`] as Protobuf or JSON.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if JSON serialization fails.
pub fn encode_traces_response(
    encoding: Encoding,
    response: &ExportTraceServiceResponse,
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

fn traces_decoder() -> Arc<DecodeSignalFn> {
    Arc::new(|what, encoding, body, target| {
        let request = decode_traces(encoding, what, body)?;
        let batch = trace_request_to_record_batch(&request, target)?;
        let encoded = encode_traces_response(
            encoding,
            &ExportTraceServiceResponse {
                partial_success: None,
            },
        )?;
        Ok((batch, encoded, None))
    })
}

/// Listening or pulling OTLP/HTTP traces [`Source`].
pub struct OtlpTracesSource(OtlpHttpSource);

impl OtlpTracesSource {
    /// Build the OTLP traces source, binding a push listener or configuring pull polling.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] on invalid mode, bind, or TLS settings.
    pub fn new(
        config: OtlpTracesSourceConfig,
        target: Option<Arc<Schema>>,
    ) -> Result<Self, SaciError> {
        let mode = config.resolve_mode(SOURCE_WHAT)?;
        Ok(Self(OtlpHttpSource::new(
            SOURCE_WHAT,
            mode,
            traces_schema(),
            target,
            traces_decoder(),
        )?))
    }

    /// The bound address of a push source, or `None` in pull mode.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.0.local_addr()
    }
}

#[async_trait]
impl Source for OtlpTracesSource {
    fn schema(&self) -> Arc<Schema> {
        self.0.schema()
    }

    async fn next_batch(&mut self) -> Result<Option<RecordBatch>, SaciError> {
        self.0.next_batch().await
    }
}

/// OTLP/HTTP traces exporter [`Sink`].
pub struct OtlpTracesSink {
    exporter: HttpExporter,
    service_name: Option<String>,
}

impl OtlpTracesSink {
    /// Build the OTLP traces sink, resolving its endpoint and opening its HTTP client.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] on invalid URL, headers, or TLS settings.
    pub fn new(
        config: OtlpTracesSinkConfig,
        declared: Option<Arc<Schema>>,
    ) -> Result<Self, SaciError> {
        let endpoint = config.endpoint(SINK_WHAT)?;
        let exporter = HttpExporter::new(
            SINK_WHAT,
            declared.unwrap_or_else(traces_schema),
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

    /// Resolved OTLP traces endpoint URL.
    pub fn endpoint(&self) -> &str {
        self.exporter.endpoint()
    }
}

#[async_trait]
impl Sink for OtlpTracesSink {
    async fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), SaciError> {
        let service_name = self.service_name.as_deref();
        self.exporter
            .write_chunked(batch, |slice, encoding| {
                let request = record_batch_to_trace_request(slice, service_name)?;
                encode_traces(encoding, &request)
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

/// Factory for the `otlp-traces` connector.
pub struct OtlpTracesConnector;

impl Connector for OtlpTracesConnector {
    fn name(&self) -> &'static str {
        TRACES_NAME
    }

    fn source(
        &self,
        config: &ConfigValue,
        _ctx: &ConnectorContext,
    ) -> Result<Box<dyn Source>, SaciError> {
        let cfg = OtlpTracesSourceConfig::deserialize(without_fields(config))
            .map_err(|e| SaciError::configuration(format!("{SOURCE_WHAT} config: {e}")))?;
        let schema = parse_optional_fields(config, SOURCE_WHAT)?
            .map(|fields| schema_of(&fields))
            .transpose()?;
        Ok(Box::new(OtlpTracesSource::new(cfg, schema)?))
    }

    fn sink(
        &self,
        config: &ConfigValue,
        _ctx: &ConnectorContext,
    ) -> Result<Box<dyn Sink>, SaciError> {
        let cfg = OtlpTracesSinkConfig::deserialize(without_fields(config))
            .map_err(|e| SaciError::configuration(format!("{SINK_WHAT} config: {e}")))?;
        let schema = parse_optional_fields(config, SINK_WHAT)?
            .map(|fields| schema_of(&fields))
            .transpose()?;
        Ok(Box::new(OtlpTracesSink::new(cfg, schema)?))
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
    use arrow_array::{Int64Array, StringArray, UInt64Array};

    #[test]
    fn canonical_traces_round_trip_protobuf_and_json() {
        let schema = traces_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["0123456789abcdef0123456789abcdef"])),
                Arc::new(StringArray::from(vec!["0123456789abcdef"])),
                Arc::new(StringArray::from(vec![Some("fedcba9876543210")])),
                Arc::new(StringArray::from(vec![Some("congo=t61rcWkgMzE")])),
                Arc::new(StringArray::from(vec!["GET /orders"])),
                Arc::new(StringArray::from(vec!["server"])),
                Arc::new(UInt64Array::from(vec![1_700_000_000_000_000_000])),
                Arc::new(UInt64Array::from(vec![1_700_000_000_050_000_000])),
                Arc::new(StringArray::from(vec!["ok"])),
                Arc::new(StringArray::from(vec![Some("completed")])),
                Arc::new(StringArray::from(vec![Some("{\"http.status_code\":200}")])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![Some("{\"service.name\":\"api\"}")])),
                Arc::new(StringArray::from(vec![Some("saci-http")])),
                Arc::new(StringArray::from(vec![Some("0.3.1")])),
            ],
        )
        .expect("batch");

        let req = record_batch_to_trace_request(&batch, None).expect("encode req");
        for enc in [Encoding::Protobuf, Encoding::Json] {
            let bytes = encode_traces(enc, &req).expect("encode bytes");
            let decoded_req = decode_traces(enc, SOURCE_WHAT, &bytes).expect("decode bytes");
            let out = trace_request_to_record_batch(&decoded_req, None).expect("to batch");
            assert_eq!(out, batch);
        }
    }

    #[test]
    fn custom_declared_fields_round_trip_through_span_attributes() {
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&declared),
            vec![
                Arc::new(Int64Array::from(vec![11, 22])),
                Arc::new(StringArray::from(vec!["alpha", "beta"])),
            ],
        )
        .expect("batch");
        let req = record_batch_to_trace_request(&batch, Some("checkout")).expect("encode");
        let bytes = encode_traces(Encoding::Protobuf, &req).expect("bytes");
        let decoded = decode_traces(Encoding::Protobuf, SOURCE_WHAT, &bytes).expect("decode");
        let out = trace_request_to_record_batch(&decoded, Some(&declared)).expect("project");
        assert_eq!(out, batch);
    }

    #[tokio::test]
    async fn traces_source_sink_and_factory_build_without_external_requests() {
        let ctx = ConnectorContext::new(None);
        let src_cfg =
            crate::connector::from_kdl_str("bind \"127.0.0.1:0\"\nfield \"id\" type=\"int64\"")
                .expect("src kdl");
        let src = OtlpTracesConnector
            .source(&src_cfg, &ctx)
            .expect("source builds");
        assert_eq!(src.schema().fields().len(), 1);
        assert!(OtlpTracesConnector.live(&src_cfg));
        assert_eq!(OtlpTracesConnector.name(), TRACES_NAME);

        let sink_cfg =
            crate::connector::from_kdl_str("url \"http://127.0.0.1:1\"\nservice_name \"checkout\"")
                .expect("sink kdl");
        let mut sink = OtlpTracesConnector
            .sink(&sink_cfg, &ctx)
            .expect("sink builds");
        let empty = RecordBatch::new_empty(sink.schema());
        sink.write_batch(&empty)
            .await
            .expect("empty batch succeeds");
        sink.finish().await.expect("finish succeeds");
        assert_eq!(sink.pending_rows(), Some(0));

        let direct = OtlpTracesSink::new(
            OtlpTracesSinkConfig {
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
        assert_eq!(direct.endpoint(), "http://127.0.0.1:4318/v1/traces");
    }

    #[test]
    fn traces_preserve_stringified_event_timestamps_and_link_flags_and_reject_invalid_enums() {
        let schema = traces_schema();
        let events_json =
            r#"[{"name":"cache.hit","timestamp":"1700000000000000123","attributes":{"ttl":60}}]"#;
        let links_json = r#"[{"trace_id":"0123456789abcdef0123456789abcdef","span_id":"0123456789abcdef","flags":1}]"#;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["0123456789abcdef0123456789abcdef"])),
                Arc::new(StringArray::from(vec!["0123456789abcdef"])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec!["db.query"])),
                Arc::new(StringArray::from(vec!["client"])),
                Arc::new(UInt64Array::from(vec![1_700_000_000_000_000_000])),
                Arc::new(UInt64Array::from(vec![1_700_000_000_000_000_500])),
                Arc::new(StringArray::from(vec!["ok"])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![Some(events_json)])),
                Arc::new(StringArray::from(vec![Some(links_json)])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
        )
        .expect("batch");

        let req = record_batch_to_trace_request(&batch, None).expect("req");
        let span = &req.resource_spans[0].scope_spans[0].spans[0];
        assert_eq!(span.events[0].time_unix_nano, 1_700_000_000_000_000_123);
        assert_eq!(span.links[0].flags, 1);

        let decoded_batch = trace_request_to_record_batch(&req, None).expect("roundtrip");
        let round_links = decoded_batch
            .column_by_name(column::LINKS)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0);
        assert!(round_links.contains("\"flags\":1"), "got: {round_links}");

        // Invalid span kind and status_code are rejected cleanly
        let bad_kind = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                column::KIND,
                DataType::Utf8,
                false,
            )])),
            vec![Arc::new(StringArray::from(vec!["unknown_kind"]))],
        )
        .unwrap();
        assert!(record_batch_to_trace_request(&bad_kind, None).is_err());

        let bad_status = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                column::STATUS_CODE,
                DataType::Utf8,
                false,
            )])),
            vec![Arc::new(StringArray::from(vec!["bogus"]))],
        )
        .unwrap();
        assert!(record_batch_to_trace_request(&bad_status, None).is_err());

        let inf_attr = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "duration_ms",
                DataType::Float64,
                false,
            )])),
            vec![Arc::new(arrow_array::Float64Array::from(vec![
                f64::INFINITY,
            ]))],
        )
        .unwrap();
        assert!(record_batch_to_trace_request(&inf_attr, None).is_err());
    }
}
