+++
title = "otlp-traces"
description = "The otlp-traces connector speaks OTLP/HTTP trace spans in and out: a source that listens for exporters or reads a url, a sink that posts to a collector, and the seventeen-column Arrow view both share."
template = "subpage.html"
weight = 15
[[extra.facts]]
label = "Direction"
value = "Source and sink"
[[extra.facts]]
label = "Format"
value = "None: OTLP/HTTP, Protobuf or JSON"
[[extra.facts]]
label = "Run modes"
value = "Stream for a listening source, any for a stop_at_end pull"
[[extra.facts]]
label = "In the server build"
value = "no"
+++
An OpenTelemetry SDK or collector exports trace spans to this source, and the sink exports a batch
to another collector. Either half runs alone: the source can feed a file, ClickHouse, or Delta Lake
table, and the sink can forward spans filtered or enriched by SACI operators.

<div class="dgm animate-in">
    <div class="dgm-scroll"><svg viewBox="0 0 660 156" role="img" aria-labelledby="otr-t otr-d">
        <title id="otr-t">An OTLP exporter posting spans through a SACI service to a collector</title>
        <desc id="otr-d">On the left, a box labelled exporter holds an OTLP/HTTP client. An arrow labelled POST /v1/traces crosses to the right into a boundary box labelled saci-service, which holds a source node named traces_in and a sink node named traces_out joined by an internal link. A second arrow leaves the service box to the right and reaches a box labelled collector.</desc>
        <g class="anim anim-1">
            <rect class="blk blk-data" x="0" y="52" width="120" height="52" rx="8"/>
            <rect class="hd hd-data" x="0" y="52" width="120" height="16" rx="8"/>
            <rect class="hd hd-data" x="0" y="62" width="120" height="6"/>
            <text class="t-lbl" x="10" y="64">exporter</text>
            <text class="t-sm" x="10" y="86">SDK or collector</text>
        </g>
        <g class="anim anim-2">
            <path class="arw arw-data" d="M120 78 H212" marker-end="url(#otr-a)"/>
            <text class="t-sm t-data" x="122" y="70">POST /v1/traces</text>
            <path class="arw arw-ctl" d="M212 60 H120" marker-end="url(#otr-b)"/>
            <text class="t-sm" x="128" y="48">200 or a refusal</text>
        </g>
        <g class="anim anim-3">
            <rect class="blk blk-bnd" x="220" y="20" width="220" height="116" rx="8"/>
            <rect class="hd hd-bnd" x="220" y="20" width="220" height="18" rx="8"/>
            <rect class="hd hd-bnd" x="220" y="32" width="220" height="6"/>
            <text class="t-lbl" x="230" y="34">saci-service</text>
            <rect class="blk blk-data" x="238" y="52" width="88" height="40" rx="8"/>
            <text class="t-lbl" x="246" y="70">source</text>
            <text class="t-sm" x="246" y="86">traces_in</text>
            <rect class="blk blk-data" x="336" y="52" width="88" height="40" rx="8"/>
            <text class="t-lbl" x="344" y="70">sink</text>
            <text class="t-sm" x="344" y="86">traces_out</text>
            <path class="arw arw-data" d="M326 72 H336" marker-end="url(#otr-a)"/>
            <text class="t-sm" x="280" y="122">rows in one workflow</text>
        </g>
        <g class="anim anim-4">
            <path class="arw arw-data" d="M440 78 H540" marker-end="url(#otr-a)"/>
            <text class="t-sm t-data" x="446" y="70">one export per batch</text>
            <rect class="blk blk-data" x="548" y="52" width="112" height="52" rx="8"/>
            <rect class="hd hd-data" x="548" y="52" width="112" height="16" rx="8"/>
            <rect class="hd hd-data" x="548" y="62" width="112" height="6"/>
            <text class="t-lbl" x="558" y="64">collector</text>
            <text class="t-sm" x="558" y="86">or a backend</text>
        </g>
        <defs>
            <marker id="otr-a" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M0 0 L8 4 L0 8 z" fill="var(--data-ink)"/>
            </marker>
            <marker id="otr-b" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M0 0 L8 4 L0 8 z" fill="var(--control-ink)"/>
            </marker>
        </defs>
    </svg>
    </div>
    <div class="dgm-key">
        <span class="k-data"><i></i> spans and requests</span>
        <span class="k-control"><i></i> the response</span>
        <span class="k-boundary"><i></i> a service</span>
    </div>
</div>

## What you need

- A free port for the source's `bind`. The listener opens during `validate` as well as `serve`, so
  a busy port fails before the service starts.
- The `connector-otlp` feature (`--features server,connector-otlp`).
- `run "stream"` whenever a listening source is declared (a `stop_at_end` pull source reaches EOF
  and runs in batch modes too).
- `field` lines only when the pipeline projects away from the canonical seventeen columns.

No `codec` node is declared: an OTLP request is already the wire format.

## 1. Receive: the source node

```kdl,name=Listening OTLP traces source in stream mode
source "traces_in" connector="otlp-traces" component="TraceSpan" {
    config {
        bind "0.0.0.0:4318"
        path "/v1/traces"
        auth {
            bearer "${SACI_OTLP_TOKEN:-dev-token}"
        }
        buffer 64
        max_body_bytes 16777216
    }
}
```

`bind` defaults to `127.0.0.1:4318` and `path` defaults to `/v1/traces`. A `mode kind="push"` block
that names no `path` takes the same default. The listener serves HTTP/1.1 and HTTP/2, and accepts a
`tls` block for server TLS or mutual TLS.

A request may carry `content-encoding: gzip`, which is what the OpenTelemetry Collector sends by
default. Any other encoding answers `415`, a body that inflates past `max_body_bytes` answers
`413`, and a body that is not valid gzip answers `400`.

A span whose `trace_id` is not 16 bytes or whose `span_id` is not 8, or whose id is empty or all
zero bytes, is left out of the batch, and the response reports how many in
`partial_success.rejected_spans`. A link with an id of the wrong
length is skipped.

## 2. A url instead of a listener

Set `mode kind="pull"` to fetch an OTLP/HTTP endpoint once (`stop_at_end #true`) or on an interval:

```kdl,name=One-shot OTLP traces pull source
source "traces_in" connector="otlp-traces" component="TraceSpan" {
    config {
        mode kind="pull" url="http://127.0.0.1:8888/v1/traces" stop_at_end=#true
    }
}
```

## 3. Export: the sink node

```kdl,name=OTLP traces sink posting JSON batches
sink "traces_out" connector="otlp-traces" component="TraceSpan" {
    config {
        url "http://collector.internal:4318"
        encoding "json"
        service_name "checkout"
        batch_rows 8192
        timeout_ms 10000
    }
}
```

A `url` that already ends in `/v1/traces` is kept; any other url gets it appended.
`encoding` selects `"protobuf"` (default) or `"json"`. Rows are grouped into `ResourceSpans` and
`ScopeSpans` by `resource_attributes`, `scope_name`, and `scope_version`.

The sink reads each canonical text column only as `utf8`. A `binary` `trace_id` or an integer
`kind` is refused, naming the column, rather than exported as a synthetic id or `internal`.
`flags` carries the span's W3C flags, including the sampled bit. The attributes of a span's
instrumentation scope have no column of their own. They travel in `attributes` under the key
`otel.scope` as an object with `name`, `version` and `attributes`, and the sink restores them.
`scope_name` and `scope_version` win over the embedded name and version when both are set.

## 4. Validate and run

`examples/configs/otlp_observability.kdl` runs an `otlp-traces` workflow alongside an `otlp-logs`
workflow:

Runs the same on Linux, macOS and Windows (PowerShell):

```text
saci-service validate --config examples/configs/otlp_observability.kdl --connectors-only
saci-service serve --config examples/configs/otlp_observability.kdl
```

## Canonical schema (17 columns)

| Column | Type | Null | What it holds |
|---|---|---|---|
| `trace_id` | utf8 | no | 32-char lowercase hex W3C trace ID |
| `span_id` | utf8 | no | 16-char lowercase hex W3C span ID |
| `parent_span_id` | utf8 | yes | 16-char lowercase hex parent span ID |
| `trace_state` | utf8 | yes | W3C `tracestate` header string |
| `flags` | uint32 | yes | W3C trace flags, including the sampled bit and whether the parent is remote |
| `name` | utf8 | no | span operation name |
| `kind` | utf8 | no | `internal`, `server`, `client`, `producer`, `consumer`, or `unspecified` |
| `start_timestamp` | uint64 | no | start time in Unix nanoseconds |
| `end_timestamp` | uint64 | no | end time in Unix nanoseconds |
| `status_code` | utf8 | no | `unset`, `ok`, or `error` |
| `status_message` | utf8 | yes | status description |
| `attributes` | utf8 | yes | span attributes as a JSON object |
| `events` | utf8 | yes | span events as a JSON array (`name`, `timestamp`, `attributes`) |
| `links` | utf8 | yes | span links as a JSON array (`trace_id`, `span_id`, `trace_state`, `flags`, `attributes`) |
| `resource_attributes` | utf8 | yes | resource attributes as a JSON object |
| `scope_name` | utf8 | yes | instrumentation scope name |
| `scope_version` | utf8 | yes | instrumentation scope version |

## Every key

Source keys: `bind` (`"127.0.0.1:4318"`), `path` (`"/v1/traces"`), `auth.bearer`, `buffer` (`64`),
`max_body_bytes` (`16777216`), `tls`, `mode` (`kind="push" | "pull"`, `url`, `interval_ms`,
`headers`, `stop_at_end`, `max_body_bytes`, `tls`), and `field`.

Sink keys: `url` (required), `encoding` (`"protobuf"` or `"json"`), `headers`, `tls`,
`timeout_ms` (`10000`), `service_name`, `batch_rows` (`8192`), and `field`.

## When it refuses to start

| Message | What to change |
|---|---|
| `OtlpTracesSource: cannot bind '{bind}': {e}` | free the port, or bind another address |
| `OtlpTracesSource: mode.url must start with 'http://' or 'https://'` | give the pull url its scheme |
| `OtlpTracesSink: url must start with 'http://' or 'https://'` | give the endpoint its scheme |
| `source connector 'otlp-traces' never reaches EOF; it requires standalone mode with run "stream"` | set `run "stream"`, or set `stop_at_end=#true` on a pull source |

## Next

- [otlp-metrics](@/service/connectors/otlp-metrics.md), for OpenTelemetry metrics (`/v1/metrics`).
- [otlp-logs](@/service/connectors/otlp-logs.md), for OpenTelemetry logs (`/v1/logs`).
- [Encryption and TLS](@/service/config/encryption.md), for mTLS on OTLP listeners and sinks.
