//! The OTLP logs connector (`otlp-logs`): OpenTelemetry logs over OTLP/HTTP
//! (`POST /v1/logs` in Protobuf or JSON).

use std::borrow::Cow;
use std::net::SocketAddr;
use std::sync::Arc;

use arrow_array::types::{Int32Type, UInt32Type, UInt64Type};
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message as _;
use serde::Deserialize;
use serde_json::{Map, Value as Json};

use crate::connector::otlp::config::Encoding;
pub use crate::connector::otlp::config::{OtlpLogsSinkConfig, OtlpLogsSourceConfig};
use crate::connector::otlp::schema::{
    Cell, ColumnReader, Grouped, ResourceView, ScopeView, any_value_to_json,
    attributes_to_json_from, build_column, cell_into_any_value, finite_any_value_at,
    finite_attributes_at, id_hex, json_into_any_value, json_into_attribute_list, json_to_cell,
    non_empty, nonzero, normalize_int64_strings, now_unix_nanos, number_column, object_cell,
    object_text, parse_hex_id, parse_object_at, primitive_column, service_name_attribute,
    take_scope, text_at, text_column, utf8_column,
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
    /// Log body: the string itself, or the JSON text of a structured body
    /// when [`BODY_TYPE`] says so (`Utf8`, nullable).
    pub const BODY: &str = "body";
    /// Kind of the body: `"json"` when [`BODY`] holds the JSON text of a
    /// non-string body, null or `"string"` when it is the string body itself
    /// (`Utf8`, nullable).
    pub const BODY_TYPE: &str = "body_type";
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
        Field::new(column::BODY_TYPE, DataType::Utf8, true),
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

/// One log record, read into the fields of the canonical columns. It borrows
/// the request it came from, so a string the request already holds is copied
/// once, into the column that carries it.
struct LogRow<'a> {
    timestamp: u64,
    observed_timestamp: Option<u64>,
    severity_number: i32,
    severity_text: Option<&'a str>,
    body: Option<Cow<'a, str>>,
    body_type: Option<&'static str>,
    trace_id: Option<String>,
    span_id: Option<String>,
    flags: Option<u32>,
    event_name: Option<&'a str>,
    attributes: Map<String, Json>,
    /// The text of `attributes`, built only when the schema has that column.
    attributes_json: Option<String>,
    resource: &'a ResourceView,
    scope_name: Option<&'a str>,
    scope_version: Option<&'a str>,
}

fn text_cell(text: Option<&str>) -> Cell {
    text.map_or(Cell::Null, |text| Cell::Text(text.to_string()))
}

fn canonical_log_cell(row: &LogRow<'_>, name: &str) -> Option<Cell> {
    Some(match name {
        column::TIMESTAMP => Cell::U64(row.timestamp),
        column::OBSERVED_TIMESTAMP => row.observed_timestamp.map_or(Cell::Null, Cell::U64),
        column::SEVERITY_NUMBER => Cell::I64(i64::from(row.severity_number)),
        column::SEVERITY_TEXT => text_cell(row.severity_text),
        column::BODY => text_cell(row.body.as_deref()),
        column::BODY_TYPE => text_cell(row.body_type),
        column::TRACE_ID => text_cell(row.trace_id.as_deref()),
        column::SPAN_ID => text_cell(row.span_id.as_deref()),
        column::FLAGS => row.flags.map_or(Cell::Null, |v| Cell::U64(u64::from(v))),
        column::EVENT_NAME => text_cell(row.event_name),
        column::ATTRIBUTES => object_cell(&row.attributes),
        column::RESOURCE_ATTRIBUTES => object_cell(&row.resource.attributes),
        column::SCOPE_NAME => text_cell(row.scope_name),
        column::SCOPE_VERSION => text_cell(row.scope_version),
        _ => return None,
    })
}

/// A body as the text its column holds and the kind that says how to read it
/// back: a string is the text itself, and any other value is its JSON.
fn body_of(body: Option<&AnyValue>) -> (Option<Cow<'_, str>>, Option<&'static str>) {
    let Some(value) = body else {
        return (None, None);
    };
    match value.value.as_ref() {
        None => (None, None),
        Some(any_value::Value::StringValue(text)) => (Some(Cow::Borrowed(text.as_str())), None),
        Some(_) => match any_value_to_json(Some(value)) {
            Json::Null => (None, None),
            json => (Some(Cow::Owned(json.to_string())), Some("json")),
        },
    }
}

fn log_row<'a>(
    record: &'a LogRecord,
    resource: &'a ResourceView,
    scope: &ScopeView<'a>,
    wants_attributes_json: bool,
) -> LogRow<'a> {
    let (body, body_type) = body_of(record.body.as_ref());
    let mut attributes = attributes_to_json_from(&record.attributes);
    scope.embed_into(&mut attributes);
    let attributes_json =
        (wants_attributes_json && !attributes.is_empty()).then(|| object_text(&attributes));
    LogRow {
        timestamp: if record.time_unix_nano != 0 {
            record.time_unix_nano
        } else {
            record.observed_time_unix_nano
        },
        observed_timestamp: nonzero(record.observed_time_unix_nano),
        severity_number: record.severity_number,
        severity_text: non_empty(&record.severity_text),
        body,
        body_type,
        trace_id: id_hex(&record.trace_id, 16),
        span_id: id_hex(&record.span_id, 8),
        flags: (record.flags != 0).then_some(record.flags),
        event_name: non_empty(&record.event_name),
        attributes,
        attributes_json,
        resource,
        scope_name: scope.name,
        scope_version: scope.version,
    }
}

/// One column of the batch: built straight from the rows when the field has
/// the type its canonical name carries, and through cells, which convert,
/// when a declared field names another.
fn log_column(field: &Field, rows: &[LogRow<'_>]) -> Result<ArrayRef, SaciError> {
    let name = field.name().as_str();
    let text = |get: for<'r, 'a> fn(&'r LogRow<'a>) -> Option<&'r str>| {
        utf8_column(SOURCE_WHAT, field, rows, get)
    };
    match (name, field.data_type()) {
        (column::TIMESTAMP, DataType::UInt64) => {
            primitive_column::<_, UInt64Type>(SOURCE_WHAT, field, rows, |r| Some(r.timestamp))
        }
        (column::OBSERVED_TIMESTAMP, DataType::UInt64) => {
            primitive_column::<_, UInt64Type>(SOURCE_WHAT, field, rows, |r| r.observed_timestamp)
        }
        (column::SEVERITY_NUMBER, DataType::Int32) => {
            primitive_column::<_, Int32Type>(SOURCE_WHAT, field, rows, |r| Some(r.severity_number))
        }
        (column::FLAGS, DataType::UInt32) => {
            primitive_column::<_, UInt32Type>(SOURCE_WHAT, field, rows, |r| r.flags)
        }
        (column::SEVERITY_TEXT, DataType::Utf8) => text(|r| r.severity_text),
        (column::BODY, DataType::Utf8) => text(|r| r.body.as_deref()),
        (column::BODY_TYPE, DataType::Utf8) => text(|r| r.body_type),
        (column::TRACE_ID, DataType::Utf8) => text(|r| r.trace_id.as_deref()),
        (column::SPAN_ID, DataType::Utf8) => text(|r| r.span_id.as_deref()),
        (column::EVENT_NAME, DataType::Utf8) => text(|r| r.event_name),
        (column::ATTRIBUTES, DataType::Utf8) => text(|r| r.attributes_json.as_deref()),
        (column::RESOURCE_ATTRIBUTES, DataType::Utf8) => text(|r| r.resource.json.as_deref()),
        (column::SCOPE_NAME, DataType::Utf8) => text(|r| r.scope_name),
        (column::SCOPE_VERSION, DataType::Utf8) => text(|r| r.scope_version),
        _ => {
            let cells: Vec<Cell> = rows
                .iter()
                .map(|r| {
                    if let Some(c) = canonical_log_cell(r, name) {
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
    let schema = target.map_or_else(logs_schema, |s| Arc::new(s.clone()));
    logs_onto(request, &schema)
}

/// [`logs_request_to_record_batch`] onto a schema the caller resolved once and
/// shares across requests.
pub(crate) fn logs_onto(
    request: &ExportLogsServiceRequest,
    schema: &Arc<Schema>,
) -> Result<RecordBatch, SaciError> {
    let resources: Vec<ResourceView> = request
        .resource_logs
        .iter()
        .map(|resource_logs| ResourceView::new(resource_logs.resource.as_ref()))
        .collect();
    let wants_attributes_json = schema
        .field_with_name(column::ATTRIBUTES)
        .is_ok_and(|field| field.data_type() == &DataType::Utf8);
    let count = request
        .resource_logs
        .iter()
        .flat_map(|resource_logs| &resource_logs.scope_logs)
        .map(|scope_logs| scope_logs.log_records.len())
        .sum();
    let mut rows = Vec::with_capacity(count);
    for (resource_logs, resource) in request.resource_logs.iter().zip(&resources) {
        for scope_logs in &resource_logs.scope_logs {
            let scope = ScopeView::new(scope_logs.scope.as_ref());
            for record in &scope_logs.log_records {
                rows.push(log_row(record, resource, &scope, wants_attributes_json));
            }
        }
    }

    let columns = schema
        .fields()
        .iter()
        .map(|field| log_column(field, &rows))
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(Arc::clone(schema), columns)
        .map_err(|e| SaciError::generic(format!("{SOURCE_WHAT}: cannot build batch: {e}")))
}

/// Where each canonical column of a batch sits, resolved once for the whole
/// batch rather than looked up and downcast for every cell.
#[derive(Default)]
struct LogColumns<'a> {
    timestamp: Option<ColumnReader<'a>>,
    observed_timestamp: Option<ColumnReader<'a>>,
    severity_number: Option<ColumnReader<'a>>,
    flags: Option<ColumnReader<'a>>,
    severity_text: Option<&'a StringArray>,
    body: Option<&'a StringArray>,
    body_type: Option<&'a StringArray>,
    trace_id: Option<&'a StringArray>,
    span_id: Option<&'a StringArray>,
    event_name: Option<&'a StringArray>,
    attributes: Option<&'a StringArray>,
    resource_attributes: Option<&'a StringArray>,
    scope_name: Option<&'a StringArray>,
    scope_version: Option<&'a StringArray>,
    /// Every other column the mapping can read, which becomes an attribute
    /// named for it.
    rest: Vec<(&'a str, ColumnReader<'a>)>,
}

impl<'a> LogColumns<'a> {
    /// Find every canonical column of `batch`.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when a canonical column holds a
    /// type its meaning cannot be read from: a text column that is not Utf8,
    /// or a time, severity or flags column that is not a number or a timestamp.
    fn read(batch: &'a RecordBatch) -> Result<Self, SaciError> {
        let mut columns = Self::default();
        for (index, field) in batch.schema_ref().fields().iter().enumerate() {
            let name = field.name().as_str();
            let text = || text_column(SINK_WHAT, batch, index);
            let number = || number_column(SINK_WHAT, batch, index);
            match name {
                column::TIMESTAMP => columns.timestamp = Some(number()?),
                column::OBSERVED_TIMESTAMP => columns.observed_timestamp = Some(number()?),
                column::SEVERITY_NUMBER => columns.severity_number = Some(number()?),
                column::FLAGS => columns.flags = Some(number()?),
                column::SEVERITY_TEXT => columns.severity_text = Some(text()?),
                column::BODY => columns.body = Some(text()?),
                column::BODY_TYPE => columns.body_type = Some(text()?),
                column::TRACE_ID => columns.trace_id = Some(text()?),
                column::SPAN_ID => columns.span_id = Some(text()?),
                column::EVENT_NAME => columns.event_name = Some(text()?),
                column::ATTRIBUTES => columns.attributes = Some(text()?),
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

/// The OTLP body a `body` cell stands for.
fn body_value(row: usize, text: &str, body_type: Option<&str>) -> Result<AnyValue, SaciError> {
    match body_type {
        None | Some("string") => Ok(AnyValue {
            value: Some(any_value::Value::StringValue(text.to_string())),
        }),
        Some("json") => {
            let json: Json = serde_json::from_str(text).map_err(|e| {
                SaciError::generic(format!(
                    "{SINK_WHAT}: row {row}'s body is marked json and is not JSON: {e}"
                ))
            })?;
            let value = json_into_any_value(json);
            finite_any_value_at(SINK_WHAT, row, column::BODY, &value)?;
            Ok(value)
        }
        Some(other) => Err(SaciError::generic(format!(
            "{SINK_WHAT}: row {row}'s {} is '{other}', and the values are string and json",
            column::BODY_TYPE
        ))),
    }
}

/// Convert a [`RecordBatch`] into an [`ExportLogsServiceRequest`].
///
/// Any column not matching the canonical log column names is attached as a
/// typed OTLP `KeyValue` attribute on the resulting [`LogRecord`].
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] if a canonical column has a type its
/// meaning cannot be read from, and [`SaciError::Generic`] if `attributes`,
/// `resource_attributes`, `body`, `trace_id`, or `span_id` holds an invalid
/// value.
pub fn record_batch_to_logs_request(
    batch: &RecordBatch,
    service_name: Option<&str>,
) -> Result<ExportLogsServiceRequest, SaciError> {
    let fallback_ts = now_unix_nanos();
    let columns = LogColumns::read(batch)?;
    let mut grouped: Grouped<LogRecord> = Grouped::new();

    for row in 0..batch.num_rows() {
        let timestamp = columns
            .timestamp
            .as_ref()
            .and_then(|reader| reader.unsigned(row))
            .unwrap_or(fallback_ts);
        let observed_timestamp = columns
            .observed_timestamp
            .as_ref()
            .and_then(|reader| reader.unsigned(row))
            .unwrap_or(0);
        let severity_number = match columns.severity_number.as_ref().map(|r| r.cell(row)) {
            Some(Cell::I64(v)) => v as i32,
            Some(Cell::U64(v)) => v as i32,
            _ => 0,
        };
        let flags = columns
            .flags
            .as_ref()
            .and_then(|reader| reader.unsigned(row))
            .unwrap_or(0) as u32;
        let body = match text_at(columns.body, row) {
            Some(text) => Some(body_value(row, text, text_at(columns.body_type, row))?),
            None => None,
        };
        let trace_id = match text_at(columns.trace_id, row) {
            Some(text) => parse_hex_id(SINK_WHAT, column::TRACE_ID, row, text, 16)?,
            None => Vec::new(),
        };
        let span_id = match text_at(columns.span_id, row) {
            Some(text) => parse_hex_id(SINK_WHAT, column::SPAN_ID, row, text, 8)?,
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

        grouped.push(
            resource,
            scope,
            LogRecord {
                time_unix_nano: timestamp,
                observed_time_unix_nano: observed_timestamp,
                severity_number,
                severity_text: text_at(columns.severity_text, row)
                    .unwrap_or_default()
                    .to_string(),
                body,
                attributes,
                dropped_attributes_count: 0,
                flags,
                trace_id,
                span_id,
                event_name: text_at(columns.event_name, row)
                    .unwrap_or_default()
                    .to_string(),
            },
        );
    }

    let resource_logs = grouped
        .into_resources()
        .into_iter()
        .map(|resource| ResourceLogs {
            resource: Some(Resource {
                attributes: resource.attributes,
                dropped_attributes_count: 0,
                entity_refs: Vec::new(),
            }),
            scope_logs: resource
                .scopes
                .into_iter()
                .map(|scope| ScopeLogs {
                    scope: scope.scope,
                    log_records: scope.records,
                    schema_url: String::new(),
                })
                .collect(),
            schema_url: String::new(),
        })
        .collect();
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
    Arc::new(|what, encoding, body, schema| {
        let request = decode_logs(encoding, what, body)?;
        let batch = logs_onto(&request, schema)?;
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
    use arrow_array::{Array as _, Int64Array, StringArray};
    use opentelemetry_proto::tonic::common::v1::InstrumentationScope;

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
                Arc::new(StringArray::from(vec![None::<&str>])),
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

    fn string_value(text: &str) -> AnyValue {
        AnyValue {
            value: Some(any_value::Value::StringValue(text.to_string())),
        }
    }

    fn log_request(
        record: LogRecord,
        scope: Option<InstrumentationScope>,
    ) -> ExportLogsServiceRequest {
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: None,
                scope_logs: vec![ScopeLogs {
                    scope,
                    log_records: vec![record],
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

    /// The OTLP contract tells a receiver to treat an id that is not 16 or 8
    /// bytes as absent. The source used to hex-encode any length, and the sink
    /// then refused the whole forwarded batch for it.
    #[test]
    fn an_id_of_the_wrong_length_reads_as_null_and_the_batch_forwards() {
        let record = LogRecord {
            time_unix_nano: 1,
            severity_number: 9,
            body: Some(string_value("kept")),
            trace_id: vec![1; 8],
            span_id: vec![2; 4],
            ..Default::default()
        };
        let batch =
            logs_request_to_record_batch(&log_request(record, None), None).expect("to batch");
        assert!(text(&batch, column::TRACE_ID).is_null(0));
        assert!(text(&batch, column::SPAN_ID).is_null(0));
        let forwarded = record_batch_to_logs_request(&batch, None).expect("the batch forwards");
        let record = &forwarded.resource_logs[0].scope_logs[0].log_records[0];
        assert!(record.trace_id.is_empty() && record.span_id.is_empty());
    }

    #[test]
    fn a_structured_body_keeps_its_kind_across_the_round_trip() {
        let kvlist = AnyValue {
            value: Some(any_value::Value::KvlistValue(
                opentelemetry_proto::tonic::common::v1::KeyValueList {
                    values: vec![
                        KeyValue {
                            key: "ms".to_string(),
                            value: Some(AnyValue {
                                value: Some(any_value::Value::IntValue(12)),
                            }),
                            key_strindex: 0,
                        },
                        KeyValue {
                            key: "user".to_string(),
                            value: Some(string_value("a")),
                            key_strindex: 0,
                        },
                    ],
                },
            )),
        };
        let record = LogRecord {
            time_unix_nano: 1,
            body: Some(kvlist.clone()),
            ..Default::default()
        };
        let batch =
            logs_request_to_record_batch(&log_request(record, None), None).expect("to batch");
        assert_eq!(text(&batch, "body_type").value(0), "json");

        let forwarded = record_batch_to_logs_request(&batch, None).expect("forwards");
        let record = &forwarded.resource_logs[0].scope_logs[0].log_records[0];
        assert_eq!(record.body, Some(kvlist), "the body is still a kvlist");
    }

    #[test]
    fn a_string_body_stays_a_string_and_carries_no_body_type() {
        let record = LogRecord {
            time_unix_nano: 1,
            body: Some(string_value("{\"looks\":\"like json\"}")),
            ..Default::default()
        };
        let batch =
            logs_request_to_record_batch(&log_request(record, None), None).expect("to batch");
        assert!(text(&batch, "body_type").is_null(0));
        let forwarded = record_batch_to_logs_request(&batch, None).expect("forwards");
        let record = &forwarded.resource_logs[0].scope_logs[0].log_records[0];
        assert_eq!(record.body, Some(string_value("{\"looks\":\"like json\"}")));
    }

    #[test]
    fn a_scope_keeps_its_attributes_across_the_round_trip() {
        let scope = InstrumentationScope {
            name: "auth-lib".to_string(),
            version: "1.2.3".to_string(),
            attributes: vec![KeyValue {
                key: "lib.flavor".to_string(),
                value: Some(string_value("strict")),
                key_strindex: 0,
            }],
            dropped_attributes_count: 0,
        };
        let record = LogRecord {
            time_unix_nano: 1,
            body: Some(string_value("x")),
            attributes: vec![KeyValue {
                key: "user".to_string(),
                value: Some(string_value("a")),
                key_strindex: 0,
            }],
            ..Default::default()
        };
        let batch = logs_request_to_record_batch(&log_request(record, Some(scope.clone())), None)
            .expect("to batch");
        let forwarded = record_batch_to_logs_request(&batch, None).expect("forwards");
        let scope_logs = &forwarded.resource_logs[0].scope_logs[0];
        assert_eq!(scope_logs.scope.as_ref(), Some(&scope));
        assert_eq!(
            scope_logs.log_records[0].attributes.len(),
            1,
            "the scope key is not left behind as a record attribute"
        );
    }

    /// A canonical column of a type the mapping cannot read used to export as
    /// if the column were absent, with no error.
    #[test]
    fn a_canonical_column_of_the_wrong_type_is_refused() {
        let body_as_large = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                column::BODY,
                DataType::LargeUtf8,
                true,
            )])),
            vec![Arc::new(arrow_array::LargeStringArray::from(vec!["lost"]))],
        )
        .expect("batch");
        let error = record_batch_to_logs_request(&body_as_large, None)
            .expect_err("a body the sink cannot read must not vanish");
        assert_eq!(error.category(), "configuration", "{error}");
        assert!(error.to_string().contains("body"), "{error}");

        let severity_as_text = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                column::SEVERITY_NUMBER,
                DataType::Utf8,
                true,
            )])),
            vec![Arc::new(StringArray::from(vec!["9"]))],
        )
        .expect("batch");
        let error = record_batch_to_logs_request(&severity_as_text, None)
            .expect_err("a severity that is not a number is refused");
        assert_eq!(error.category(), "configuration", "{error}");
    }

    #[test]
    fn a_declared_column_a_request_leaves_empty_names_the_logs_connector() {
        let declared = Schema::new(vec![Field::new("required_tag", DataType::Utf8, false)]);
        let record = LogRecord {
            time_unix_nano: 1,
            body: Some(string_value("x")),
            ..Default::default()
        };
        let error = logs_request_to_record_batch(&log_request(record, None), Some(&declared))
            .expect_err("the declared column has no value");
        let message = error.to_string();
        assert!(message.contains("OtlpLogsSource"), "{message}");
        assert!(!message.contains("OtlpMetricsSource"), "{message}");
    }

    #[test]
    fn a_non_finite_attribute_names_the_logs_sink() {
        let nan_attr = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "latency",
                DataType::Float64,
                false,
            )])),
            vec![Arc::new(arrow_array::Float64Array::from(vec![f64::NAN]))],
        )
        .expect("nan batch");
        let message = record_batch_to_logs_request(&nan_attr, None)
            .expect_err("a NaN cell is refused")
            .to_string();
        assert!(message.contains("OtlpLogsSink"), "{message}");
        assert!(!message.contains("OtlpMetricsSink"), "{message}");
    }

    /// The text `"NaN"` in an attribute object is a string, not a double, so
    /// it does not fail the batch.
    #[test]
    fn a_nan_string_attribute_stays_a_string() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                column::ATTRIBUTES,
                DataType::Utf8,
                true,
            )])),
            vec![Arc::new(StringArray::from(vec![r#"{"ratio":"NaN"}"#]))],
        )
        .expect("batch");
        let request = record_batch_to_logs_request(&batch, None).expect("the batch converts");
        let record = &request.resource_logs[0].scope_logs[0].log_records[0];
        let ratio = record
            .attributes
            .iter()
            .find(|kv| kv.key == "ratio")
            .and_then(|kv| kv.value.clone())
            .expect("the attribute is kept");
        assert_eq!(ratio, string_value("NaN"));
    }

    /// Rows from several resources, interleaved, come out grouped under one
    /// resource each, in the order the resources first appeared.
    #[test]
    fn interleaved_resources_and_scopes_are_grouped_once_each() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(column::BODY, DataType::Utf8, true),
            Field::new(column::RESOURCE_ATTRIBUTES, DataType::Utf8, true),
            Field::new(column::SCOPE_NAME, DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a1", "b1", "a2", "b2", "a3"])),
                Arc::new(StringArray::from(vec![
                    "{\"pod\":\"a\"}",
                    "{\"pod\":\"b\"}",
                    "{\"pod\":\"a\"}",
                    "{\"pod\":\"b\"}",
                    "{\"pod\":\"a\"}",
                ])),
                Arc::new(StringArray::from(vec![
                    Some("x"),
                    Some("x"),
                    Some("y"),
                    Some("x"),
                    Some("x"),
                ])),
            ],
        )
        .expect("batch");
        let request = record_batch_to_logs_request(&batch, None).expect("forwards");
        let bodies = |scope: &ScopeLogs| -> Vec<String> {
            scope
                .log_records
                .iter()
                .map(|r| match r.body.as_ref().and_then(|b| b.value.as_ref()) {
                    Some(any_value::Value::StringValue(s)) => s.clone(),
                    other => panic!("a string body, got {other:?}"),
                })
                .collect()
        };
        assert_eq!(request.resource_logs.len(), 2, "one resource per pod");
        let pod_a = &request.resource_logs[0];
        assert_eq!(pod_a.scope_logs.len(), 2, "scopes x and y under pod a");
        assert_eq!(bodies(&pod_a.scope_logs[0]), vec!["a1", "a3"]);
        assert_eq!(bodies(&pod_a.scope_logs[1]), vec!["a2"]);
        let pod_b = &request.resource_logs[1];
        assert_eq!(pod_b.scope_logs.len(), 1);
        assert_eq!(bodies(&pod_b.scope_logs[0]), vec!["b1", "b2"]);
    }
}
