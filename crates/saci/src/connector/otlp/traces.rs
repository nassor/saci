//! The OTLP traces connector (`otlp-traces`): OpenTelemetry spans over OTLP/HTTP
//! (`POST /v1/traces` in Protobuf or JSON).

use std::net::SocketAddr;
use std::sync::Arc;

use arrow_array::types::{UInt32Type, UInt64Type};
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::KeyValue;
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
    Cell, ColumnReader, Grouped, RejectedPoints, ResourceView, ScopeView, attributes_to_json_from,
    build_column, cell_into_any_value, finite_attributes_at, id_hex, id_is_valid,
    json_into_attribute_list, json_into_attributes, json_to_cell, non_empty,
    normalize_int64_strings, now_unix_nanos, number_column, object_cell, object_text, parse_hex_id,
    parse_object_at, primitive_column, service_name_attribute, take_scope, text_at, text_column,
    utf8_column,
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
    /// Trace flags, including the W3C sampled bit and the bits that say
    /// whether the parent is remote (`UInt32`, nullable).
    pub const FLAGS: &str = "flags";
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
        Field::new(column::FLAGS, DataType::UInt32, true),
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

/// One span, read into the fields of the canonical columns. It borrows the
/// request it came from, so a string the request already holds is copied
/// once, into the column that carries it.
struct TraceRow<'a> {
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    trace_state: Option<&'a str>,
    flags: Option<u32>,
    name: &'a str,
    kind: &'static str,
    start_timestamp: u64,
    end_timestamp: u64,
    status_code: &'static str,
    status_message: Option<&'a str>,
    attributes: Map<String, Json>,
    /// The text of `attributes`, built only when the schema has that column.
    attributes_json: Option<String>,
    events: Option<String>,
    links: Option<String>,
    resource: &'a ResourceView,
    scope_name: Option<&'a str>,
    scope_version: Option<&'a str>,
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
            SINK_WHAT,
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
    // A link whose id is neither absent nor the right length is not one the
    // sink would accept back, so the view leaves it out.
    let arr: Vec<Json> = links
        .iter()
        .filter(|lk| id_is_valid(&lk.trace_id, 16) && id_is_valid(&lk.span_id, 8))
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
    (!arr.is_empty()).then(|| Json::Array(arr).to_string())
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
            SINK_WHAT,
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

fn text_cell(text: Option<&str>) -> Cell {
    text.map_or(Cell::Null, |text| Cell::Text(text.to_string()))
}

fn canonical_trace_cell(row: &TraceRow<'_>, name: &str) -> Option<Cell> {
    Some(match name {
        column::TRACE_ID => Cell::Text(row.trace_id.clone()),
        column::SPAN_ID => Cell::Text(row.span_id.clone()),
        column::PARENT_SPAN_ID => text_cell(row.parent_span_id.as_deref()),
        column::TRACE_STATE => text_cell(row.trace_state),
        column::FLAGS => row.flags.map_or(Cell::Null, |v| Cell::U64(u64::from(v))),
        column::NAME => Cell::Text(row.name.to_string()),
        column::KIND => Cell::Text(row.kind.to_string()),
        column::START_TIMESTAMP => Cell::U64(row.start_timestamp),
        column::END_TIMESTAMP => Cell::U64(row.end_timestamp),
        column::STATUS_CODE => Cell::Text(row.status_code.to_string()),
        column::STATUS_MESSAGE => text_cell(row.status_message),
        column::ATTRIBUTES => object_cell(&row.attributes),
        column::EVENTS => text_cell(row.events.as_deref()),
        column::LINKS => text_cell(row.links.as_deref()),
        column::RESOURCE_ATTRIBUTES => object_cell(&row.resource.attributes),
        column::SCOPE_NAME => text_cell(row.scope_name),
        column::SCOPE_VERSION => text_cell(row.scope_version),
        _ => return None,
    })
}

fn trace_row<'a>(
    span: &'a Span,
    resource: &'a ResourceView,
    scope: &ScopeView<'a>,
    wants_attributes_json: bool,
) -> TraceRow<'a> {
    let mut attributes = attributes_to_json_from(&span.attributes);
    scope.embed_into(&mut attributes);
    let attributes_json =
        (wants_attributes_json && !attributes.is_empty()).then(|| object_text(&attributes));
    TraceRow {
        trace_id: hex::encode(&span.trace_id),
        span_id: hex::encode(&span.span_id),
        // A parent id of another length is absent, as the sink would refuse it.
        parent_span_id: id_hex(&span.parent_span_id, 8),
        trace_state: non_empty(&span.trace_state),
        flags: (span.flags != 0).then_some(span.flags),
        name: non_empty(&span.name).unwrap_or("saci_span"),
        kind: kind_to_str(span.kind),
        start_timestamp: span.start_time_unix_nano,
        end_timestamp: span.end_time_unix_nano,
        status_code: status_code_to_str(span.status.as_ref()),
        status_message: span
            .status
            .as_ref()
            .and_then(|status| non_empty(&status.message)),
        attributes,
        attributes_json,
        events: events_to_json(&span.events),
        links: links_to_json(&span.links),
        resource,
        scope_name: scope.name,
        scope_version: scope.version,
    }
}

/// One column of the batch: built straight from the rows when the field has
/// the type its canonical name carries, and through cells, which convert,
/// when a declared field names another.
fn trace_column(field: &Field, rows: &[TraceRow<'_>]) -> Result<ArrayRef, SaciError> {
    let name = field.name().as_str();
    let text = |get: for<'r, 'a> fn(&'r TraceRow<'a>) -> Option<&'r str>| {
        utf8_column(SOURCE_WHAT, field, rows, get)
    };
    match (name, field.data_type()) {
        (column::TRACE_ID, DataType::Utf8) => text(|r| Some(r.trace_id.as_str())),
        (column::SPAN_ID, DataType::Utf8) => text(|r| Some(r.span_id.as_str())),
        (column::PARENT_SPAN_ID, DataType::Utf8) => text(|r| r.parent_span_id.as_deref()),
        (column::TRACE_STATE, DataType::Utf8) => text(|r| r.trace_state),
        (column::FLAGS, DataType::UInt32) => {
            primitive_column::<_, UInt32Type>(SOURCE_WHAT, field, rows, |r| r.flags)
        }
        (column::NAME, DataType::Utf8) => text(|r| Some(r.name)),
        (column::KIND, DataType::Utf8) => text(|r| Some(r.kind)),
        (column::START_TIMESTAMP, DataType::UInt64) => {
            primitive_column::<_, UInt64Type>(SOURCE_WHAT, field, rows, |r| Some(r.start_timestamp))
        }
        (column::END_TIMESTAMP, DataType::UInt64) => {
            primitive_column::<_, UInt64Type>(SOURCE_WHAT, field, rows, |r| Some(r.end_timestamp))
        }
        (column::STATUS_CODE, DataType::Utf8) => text(|r| Some(r.status_code)),
        (column::STATUS_MESSAGE, DataType::Utf8) => text(|r| r.status_message),
        (column::ATTRIBUTES, DataType::Utf8) => text(|r| r.attributes_json.as_deref()),
        (column::EVENTS, DataType::Utf8) => text(|r| r.events.as_deref()),
        (column::LINKS, DataType::Utf8) => text(|r| r.links.as_deref()),
        (column::RESOURCE_ATTRIBUTES, DataType::Utf8) => text(|r| r.resource.json.as_deref()),
        (column::SCOPE_NAME, DataType::Utf8) => text(|r| r.scope_name),
        (column::SCOPE_VERSION, DataType::Utf8) => text(|r| r.scope_version),
        _ => {
            let cells: Vec<Cell> = rows
                .iter()
                .map(|r| {
                    if let Some(c) = canonical_trace_cell(r, name) {
                        c
                    } else if let Some(val) = r.attributes.get(name) {
                        json_to_cell(val)
                    } else if let Some(val) = r.resource.attributes.get(name) {
                        json_to_cell(val)
                    } else {
                        Cell::Null
                    }
                })
                .collect();
            build_column(SOURCE_WHAT, field, cells)
        }
    }
}

/// Convert an [`ExportTraceServiceRequest`] into a [`RecordBatch`] projected to
/// `target` (or [`traces_schema`]).
///
/// A span whose `trace_id` is not 16 bytes or whose `span_id` is not 8, or
/// whose id is all zero bytes, is left out; [`OtlpTracesSource`] reports how
/// many in `partial_success`.
///
/// # Errors
///
/// Returns [`SaciError::Generic`] if a declared non-nullable column has no
/// value or cannot be cast to its declared Arrow type.
pub fn trace_request_to_record_batch(
    request: &ExportTraceServiceRequest,
    target: Option<&Schema>,
) -> Result<RecordBatch, SaciError> {
    let schema = target.map_or_else(traces_schema, |s| Arc::new(s.clone()));
    traces_onto(request, &schema).map(|(batch, _rejected)| batch)
}

/// [`trace_request_to_record_batch`] onto a schema the caller resolved once and
/// shares across requests, with what it left out.
pub(crate) fn traces_onto(
    request: &ExportTraceServiceRequest,
    schema: &Arc<Schema>,
) -> Result<(RecordBatch, Option<RejectedPoints>), SaciError> {
    let resources: Vec<ResourceView> = request
        .resource_spans
        .iter()
        .map(|resource_spans| ResourceView::new(resource_spans.resource.as_ref()))
        .collect();
    let wants_attributes_json = schema
        .field_with_name(column::ATTRIBUTES)
        .is_ok_and(|field| field.data_type() == &DataType::Utf8);
    let count = request
        .resource_spans
        .iter()
        .flat_map(|resource_spans| &resource_spans.scope_spans)
        .map(|scope_spans| scope_spans.spans.len())
        .sum();
    let mut rows = Vec::with_capacity(count);
    let mut rejected = 0_u64;
    for (resource_spans, resource) in request.resource_spans.iter().zip(&resources) {
        for scope_spans in &resource_spans.scope_spans {
            let scope = ScopeView::new(scope_spans.scope.as_ref());
            for span in &scope_spans.spans {
                if span_id_is_valid(&span.trace_id, 16) && span_id_is_valid(&span.span_id, 8) {
                    rows.push(trace_row(span, resource, &scope, wants_attributes_json));
                } else {
                    rejected += 1;
                }
            }
        }
    }

    let columns = schema
        .fields()
        .iter()
        .map(|field| trace_column(field, &rows))
        .collect::<Result<Vec<_>, _>>()?;
    let batch = RecordBatch::try_new(Arc::clone(schema), columns)
        .map_err(|e| SaciError::generic(format!("{SOURCE_WHAT}: cannot build batch: {e}")))?;
    let rejected = (rejected > 0).then(|| RejectedPoints {
        count: rejected,
        reason: format!(
            "{rejected} span(s) left out: a trace_id must be 16 bytes and a span_id 8 bytes, \
             and neither may be all zero"
        ),
    });
    Ok((batch, rejected))
}

/// Whether a span's own `trace_id` or `span_id` is valid: exactly `len` bytes,
/// at least one of them non-zero. OTLP gives an empty or all-zero id no
/// meaning, unlike a parent or log id, where empty means absent.
fn span_id_is_valid(bytes: &[u8], len: usize) -> bool {
    bytes.len() == len && bytes.iter().any(|&byte| byte != 0)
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

/// Where each canonical column of a batch sits, resolved once for the whole
/// batch rather than looked up and downcast for every cell.
#[derive(Default)]
struct TraceColumns<'a> {
    flags: Option<ColumnReader<'a>>,
    start_timestamp: Option<ColumnReader<'a>>,
    end_timestamp: Option<ColumnReader<'a>>,
    trace_id: Option<&'a StringArray>,
    span_id: Option<&'a StringArray>,
    parent_span_id: Option<&'a StringArray>,
    trace_state: Option<&'a StringArray>,
    name: Option<&'a StringArray>,
    kind: Option<&'a StringArray>,
    status_code: Option<&'a StringArray>,
    status_message: Option<&'a StringArray>,
    attributes: Option<&'a StringArray>,
    events: Option<&'a StringArray>,
    links: Option<&'a StringArray>,
    resource_attributes: Option<&'a StringArray>,
    scope_name: Option<&'a StringArray>,
    scope_version: Option<&'a StringArray>,
    /// Every other column the mapping can read, which becomes an attribute
    /// named for it.
    rest: Vec<(&'a str, ColumnReader<'a>)>,
}

impl<'a> TraceColumns<'a> {
    /// Find every canonical column of `batch`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when a canonical column holds a
    /// type its meaning cannot be read from: a text column that is not Utf8,
    /// or a time or flags column that is not a number or a timestamp.
    fn read(batch: &'a RecordBatch) -> Result<Self, SaciError> {
        let mut columns = Self::default();
        for (index, field) in batch.schema_ref().fields().iter().enumerate() {
            let name = field.name().as_str();
            let text = || text_column(SINK_WHAT, batch, index);
            let number = || number_column(SINK_WHAT, batch, index);
            match name {
                column::FLAGS => columns.flags = Some(number()?),
                column::START_TIMESTAMP => columns.start_timestamp = Some(number()?),
                column::END_TIMESTAMP => columns.end_timestamp = Some(number()?),
                column::TRACE_ID => columns.trace_id = Some(text()?),
                column::SPAN_ID => columns.span_id = Some(text()?),
                column::PARENT_SPAN_ID => columns.parent_span_id = Some(text()?),
                column::TRACE_STATE => columns.trace_state = Some(text()?),
                column::NAME => columns.name = Some(text()?),
                column::KIND => columns.kind = Some(text()?),
                column::STATUS_CODE => columns.status_code = Some(text()?),
                column::STATUS_MESSAGE => columns.status_message = Some(text()?),
                column::ATTRIBUTES => columns.attributes = Some(text()?),
                column::EVENTS => columns.events = Some(text()?),
                column::LINKS => columns.links = Some(text()?),
                column::RESOURCE_ATTRIBUTES => columns.resource_attributes = Some(text()?),
                column::SCOPE_NAME => columns.scope_name = Some(text()?),
                column::SCOPE_VERSION => columns.scope_version = Some(text()?),
                _ => {
                    if let Some(reader) = ColumnReader::new(batch.column(index).as_ref()) {
                        columns.rest.push((name, reader));
                    }
                }
            }
        }
        Ok(columns)
    }
}

/// Convert a [`RecordBatch`] into an [`ExportTraceServiceRequest`].
///
/// Any column not matching the canonical span column names is attached as a
/// typed OTLP `KeyValue` attribute on the resulting [`Span`].
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] if a canonical column has a type its
/// meaning cannot be read from, and [`SaciError::Generic`] if IDs, `kind`,
/// `status_code`, `attributes`, `events`, `links`, or `resource_attributes`
/// hold invalid values.
pub fn record_batch_to_trace_request(
    batch: &RecordBatch,
    service_name: Option<&str>,
) -> Result<ExportTraceServiceRequest, SaciError> {
    let fallback_ts = now_unix_nanos();
    let columns = TraceColumns::read(batch)?;
    let mut grouped: Grouped<Span> = Grouped::new();

    for row in 0..batch.num_rows() {
        let trace_id = match text_at(columns.trace_id, row) {
            Some(text) => parse_hex_id(SINK_WHAT, column::TRACE_ID, row, text, 16)?,
            None => Vec::new(),
        };
        let span_id = match text_at(columns.span_id, row) {
            Some(text) => parse_hex_id(SINK_WHAT, column::SPAN_ID, row, text, 8)?,
            None => Vec::new(),
        };
        let parent_span_id = match text_at(columns.parent_span_id, row) {
            Some(text) => parse_hex_id(SINK_WHAT, column::PARENT_SPAN_ID, row, text, 8)?,
            None => Vec::new(),
        };
        let kind = match text_at(columns.kind, row) {
            Some(text) => str_to_kind(text)?,
            None => SpanKind::Internal as i32,
        };
        let status_code = match text_at(columns.status_code, row) {
            Some(text) => str_to_status_code(text)?,
            None => StatusCode::Unset as i32,
        };
        let status_message = text_at(columns.status_message, row)
            .unwrap_or_default()
            .to_string();
        let start_timestamp = columns
            .start_timestamp
            .as_ref()
            .and_then(|reader| reader.unsigned(row))
            .unwrap_or(fallback_ts);
        let end_timestamp = columns
            .end_timestamp
            .as_ref()
            .and_then(|reader| reader.unsigned(row))
            .unwrap_or(fallback_ts);
        let flags = columns
            .flags
            .as_ref()
            .and_then(|reader| reader.unsigned(row))
            .unwrap_or(0) as u32;
        let events = match text_at(columns.events, row) {
            Some(text) => json_to_events(row, text)?,
            None => Vec::new(),
        };
        let links = match text_at(columns.links, row) {
            Some(text) => json_to_links(row, text)?,
            None => Vec::new(),
        };

        let mut attr_map = match text_at(columns.attributes, row) {
            Some(text) => parse_object_at(SINK_WHAT, row, column::ATTRIBUTES, text)?,
            None => Map::new(),
        };
        let embedded_scope = take_scope(SINK_WHAT, row, &mut attr_map)?;
        let mut attributes = json_into_attribute_list(attr_map);
        for (name, reader) in &columns.rest {
            let cell = reader.cell(row);
            if cell != Cell::Null && !attributes.iter().any(|existing| existing.key == *name) {
                attributes.push(KeyValue {
                    key: (*name).to_string(),
                    value: Some(cell_into_any_value(cell)),
                    key_strindex: 0,
                });
            }
        }
        finite_attributes_at(SINK_WHAT, row, column::ATTRIBUTES, &attributes)?;

        let raw_resource = text_at(columns.resource_attributes, row);
        let resource = grouped.resource(raw_resource, || {
            let mut attributes = match raw_resource {
                Some(text) => json_into_attribute_list(parse_object_at(
                    SINK_WHAT,
                    row,
                    column::RESOURCE_ATTRIBUTES,
                    text,
                )?),
                None => Vec::new(),
            };
            if let Some(service) = service_name
                && !attributes.iter().any(|kv| kv.key == "service.name")
            {
                attributes.push(service_name_attribute(service));
            }
            finite_attributes_at(SINK_WHAT, row, column::RESOURCE_ATTRIBUTES, &attributes)?;
            Ok(attributes)
        })?;

        // The columns say what a scope is called; the attributes the source
        // carried under `otel.scope` fill in what they leave out.
        let (embedded_name, embedded_version, scope_attributes) = match embedded_scope {
            Some(scope) => (scope.name, scope.version, scope.attributes),
            None => (String::new(), String::new(), Vec::new()),
        };
        let scope_name = text_at(columns.scope_name, row)
            .and_then(non_empty)
            .unwrap_or(&embedded_name);
        let scope_version = text_at(columns.scope_version, row)
            .and_then(non_empty)
            .unwrap_or(&embedded_version);
        let scope = grouped.scope(resource, scope_name, scope_version, scope_attributes);

        let status = if status_code == StatusCode::Unset as i32 && status_message.is_empty() {
            None
        } else {
            Some(Status {
                message: status_message,
                code: status_code,
            })
        };
        grouped.push(
            resource,
            scope,
            Span {
                trace_id: if trace_id.is_empty() {
                    synthetic_trace_id(fallback_ts, row)
                } else {
                    trace_id
                },
                span_id: if span_id.is_empty() {
                    synthetic_span_id(row)
                } else {
                    span_id
                },
                trace_state: text_at(columns.trace_state, row)
                    .unwrap_or_default()
                    .to_string(),
                parent_span_id,
                flags,
                name: text_at(columns.name, row)
                    .unwrap_or("saci_span")
                    .to_string(),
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
            },
        );
    }

    let resource_spans = grouped
        .into_resources()
        .into_iter()
        .map(|resource| ResourceSpans {
            resource: Some(Resource {
                attributes: resource.attributes,
                dropped_attributes_count: 0,
                entity_refs: Vec::new(),
            }),
            scope_spans: resource
                .scopes
                .into_iter()
                .map(|scope| ScopeSpans {
                    scope: scope.scope,
                    spans: scope.records,
                    schema_url: String::new(),
                })
                .collect(),
            schema_url: String::new(),
        })
        .collect();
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
    Arc::new(|what, encoding, body, schema| {
        let request = decode_traces(encoding, what, body)?;
        let (batch, rejected) = traces_onto(&request, schema)?;
        let encoded = encode_traces_response(
            encoding,
            &ExportTraceServiceResponse {
                partial_success: rejected.as_ref().map(|rejected| ExportTracePartialSuccess {
                    rejected_spans: rejected.count as i64,
                    error_message: rejected.reason.clone(),
                }),
            },
        )?;
        Ok((batch, encoded, rejected))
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
    use arrow_array::{Array as _, Int64Array, StringArray, UInt64Array};
    use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, any_value};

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
                Arc::new(arrow_array::UInt32Array::from(vec![None::<u32>])),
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
                Arc::new(arrow_array::UInt32Array::from(vec![None::<u32>])),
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

    fn string_value(text: &str) -> AnyValue {
        AnyValue {
            value: Some(any_value::Value::StringValue(text.to_string())),
        }
    }

    fn span(trace_id: Vec<u8>, span_id: Vec<u8>, name: &str) -> Span {
        Span {
            trace_id,
            span_id,
            name: name.to_string(),
            start_time_unix_nano: 1,
            end_time_unix_nano: 2,
            ..Default::default()
        }
    }

    fn trace_request(
        spans: Vec<Span>,
        scope: Option<InstrumentationScope>,
    ) -> ExportTraceServiceRequest {
        ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: None,
                scope_spans: vec![ScopeSpans {
                    scope,
                    spans,
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        }
    }

    fn text<'a>(batch: &'a RecordBatch, name: &str) -> &'a StringArray {
        batch
            .column_by_name(name)
            .unwrap_or_else(|| panic!("the batch has a '{name}' column"))
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("a Utf8 column")
    }

    /// A span with an id the sink would refuse is dropped at the source, so
    /// one such span cannot make an otlp-traces forward fail for its batch.
    #[test]
    fn a_span_with_an_id_of_the_wrong_length_is_skipped_and_the_rest_forward() {
        let request = trace_request(
            vec![
                span(vec![1; 8], vec![2; 8], "bad trace id"),
                span(vec![1; 16], vec![2; 4], "bad span id"),
                span(vec![1; 16], vec![2; 8], "good"),
            ],
            None,
        );
        let batch = trace_request_to_record_batch(&request, None).expect("to batch");
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(text(&batch, column::NAME).value(0), "good");
        record_batch_to_trace_request(&batch, None).expect("the batch forwards");
    }

    #[test]
    fn an_empty_or_all_zero_span_id_is_rejected_and_counted() {
        use prost::Message as _;

        let request = trace_request(
            vec![
                span(vec![], vec![2; 8], "empty trace id"),
                span(vec![0; 16], vec![2; 8], "zero trace id"),
            ],
            None,
        );
        let (batch, rejected) = traces_onto(&request, &traces_schema()).expect("to batch");
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(rejected.expect("both are rejected").count, 2);

        let response = ExportTraceServiceResponse::decode(
            traces_decoder()(
                SOURCE_WHAT,
                Encoding::Protobuf,
                &request.encode_to_vec(),
                &traces_schema(),
            )
            .expect("decodes")
            .1
            .as_slice(),
        )
        .expect("a response");
        assert_eq!(
            response
                .partial_success
                .expect("partial success")
                .rejected_spans,
            2
        );
    }

    #[test]
    fn a_link_with_an_id_of_the_wrong_length_is_skipped() {
        let link = |trace_id: Vec<u8>| Link {
            trace_id,
            span_id: vec![3; 8],
            ..Default::default()
        };
        let mut with_links = span(vec![1; 16], vec![2; 8], "linked");
        with_links.links = vec![link(vec![9; 12]), link(vec![9; 16])];
        let batch = trace_request_to_record_batch(&trace_request(vec![with_links], None), None)
            .expect("to batch");
        let links = text(&batch, column::LINKS).value(0);
        assert_eq!(links.matches("trace_id").count(), 1, "{links}");
        record_batch_to_trace_request(&batch, None).expect("the batch forwards");
    }

    #[test]
    fn span_flags_and_scope_attributes_survive_the_round_trip() {
        let scope = InstrumentationScope {
            name: "saci-http".to_string(),
            version: "0.3.1".to_string(),
            attributes: vec![KeyValue {
                key: "lib.flavor".to_string(),
                value: Some(string_value("strict")),
                key_strindex: 0,
            }],
            dropped_attributes_count: 0,
        };
        let mut flagged = span(vec![1; 16], vec![2; 8], "flagged");
        flagged.flags = 0x301;
        let batch =
            trace_request_to_record_batch(&trace_request(vec![flagged], Some(scope.clone())), None)
                .expect("to batch");
        let flags = batch
            .column_by_name("flags")
            .expect("the traces schema carries span flags")
            .as_any()
            .downcast_ref::<arrow_array::UInt32Array>()
            .expect("flags are UInt32");
        assert_eq!(flags.value(0), 0x301);

        let forwarded = record_batch_to_trace_request(&batch, None).expect("forwards");
        let scope_spans = &forwarded.resource_spans[0].scope_spans[0];
        assert_eq!(scope_spans.spans[0].flags, 0x301);
        assert_eq!(scope_spans.scope.as_ref(), Some(&scope));
        assert_eq!(
            scope_spans.spans[0].attributes.len(),
            0,
            "the scope key is not left behind as a span attribute"
        );
    }

    /// `kind` and `status_code` as integers used to become `internal` and
    /// `unset` without a word, and binary ids exported synthetic ones.
    #[test]
    fn a_canonical_column_of_the_wrong_type_is_refused() {
        let kind_as_int = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                column::KIND,
                DataType::Int32,
                true,
            )])),
            vec![Arc::new(arrow_array::Int32Array::from(vec![2]))],
        )
        .expect("batch");
        let error = record_batch_to_trace_request(&kind_as_int, None)
            .expect_err("a kind that is not text is refused");
        assert_eq!(error.category(), "configuration", "{error}");
        assert!(error.to_string().contains("kind"), "{error}");

        let id_as_binary = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                column::TRACE_ID,
                DataType::Binary,
                true,
            )])),
            vec![Arc::new(arrow_array::BinaryArray::from_vec(vec![
                &[1u8; 16],
            ]))],
        )
        .expect("batch");
        let error = record_batch_to_trace_request(&id_as_binary, None)
            .expect_err("a binary id is refused rather than replaced by a synthetic one");
        assert_eq!(error.category(), "configuration", "{error}");
    }

    #[test]
    fn a_declared_column_a_request_leaves_empty_names_the_traces_connector() {
        let declared = Schema::new(vec![Field::new("required_tag", DataType::Utf8, false)]);
        let request = trace_request(vec![span(vec![1; 16], vec![2; 8], "op")], None);
        let error = trace_request_to_record_batch(&request, Some(&declared))
            .expect_err("the declared column has no value");
        let message = error.to_string();
        assert!(message.contains("OtlpTracesSource"), "{message}");
        assert!(!message.contains("OtlpMetricsSource"), "{message}");
    }
}
