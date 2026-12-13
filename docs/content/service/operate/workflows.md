+++
title = "Workflow lifecycle"
description = "Pause, resume, stop, start, restart, hot-reload, backfill, and roll back cursors from the API, the CLI, or the dashboard."
template = "page.html"
weight = 6
aliases = ["/service/workflow-lifecycle/"]
+++
# Workflow lifecycle

A standalone service runs every declared workflow at once. The lifecycle
endpoints act on one of them, or on all of them together, to park it, drain
it, or build it again while the process stays up.

<div class="dgm animate-in">
    <div class="dgm-scroll"><svg viewBox="0 0 660 216" role="img" aria-labelledby="svc-wl-t svc-wl-d">
        <title id="svc-wl-t">The three states a workflow moves between, and the verb that makes each move</title>
        <desc id="svc-wl-d">
            Three boxes in a row. Running sits in the middle: it is admitting rows.
            Paused sits on the left: the runner is parked, keeping every resource and
            all its in-memory state. Pause moves running to paused and resume moves it
            back. Stopped sits on the right: there is no runner at all, because stop
            drained it and dropped everything it held. Start builds it again and
            returns to running. Restart is stop followed by start, in one request.
        </desc>
        <g class="anim anim-1">
            <rect class="blk blk-data" x="245" y="60" width="170" height="60" rx="8"/>
            <rect class="hd hd-data" x="245" y="60" width="170" height="20" rx="8"/>
            <rect class="hd hd-data" x="245" y="72" width="170" height="8"/>
            <text class="t-lbl t-data" x="257" y="75">running</text>
            <text class="t-sm" x="257" y="105">admitting rows</text>
        </g>
        <g class="anim anim-2">
            <rect class="blk" x="0" y="60" width="170" height="60" rx="8"/>
            <text class="t-lbl" x="12" y="86">paused</text>
            <text class="t-sm" x="12" y="105">parked, state kept</text>
            <path class="arw arw-ctl" d="M241 78 H178" marker-end="url(#svc-wl-c)"/>
            <text class="t-sm t-ctl" x="192" y="70">pause</text>
            <path class="arw arw-ctl" d="M174 102 H237" marker-end="url(#svc-wl-c)"/>
            <text class="t-sm t-ctl" x="186" y="120">resume</text>
        </g>
        <g class="anim anim-3">
            <rect class="blk" x="490" y="60" width="170" height="60" rx="8"/>
            <text class="t-lbl" x="502" y="86">stopped</text>
            <text class="t-sm" x="502" y="105">no runner</text>
            <path class="arw arw-ctl" d="M419 78 H486" marker-end="url(#svc-wl-c)"/>
            <text class="t-sm t-ctl" x="440" y="70">stop</text>
            <path class="arw arw-ctl" d="M486 102 H423" marker-end="url(#svc-wl-c)"/>
            <text class="t-sm t-ctl" x="436" y="120">start</text>
        </g>
        <g class="anim anim-4">
            <path class="ln" d="M0 156 H654"/>
            <text class="t-sm" x="0" y="176">restart is stop then start, in one request. Stop drains the runner and finishes every sink first.</text>
            <text class="t-sm" x="0" y="200">Desired state is process local: a restarted service starts every workflow as configured.</text>
        </g>
        <defs>
            <marker id="svc-wl-c" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M0 0 L8 4 L0 8 z" fill="var(--control-ink)"/>
            </marker>
        </defs>
    </svg>
    </div>
    <div class="dgm-key">
        <span class="k-data"><i></i> the runner, doing work</span>
        <span class="k-control"><i></i> the lifecycle verb that moves it</span>
    </div>
</div>

## 1. Read what is running

`GET /api/workflows` lists every controllable workflow in declaration order.

Linux/macOS:

```bash,name=List the workflows
curl -s http://localhost:8080/api/workflows | jq

[
  {
    "id": "orders",
    "name": "Orders",
    "state": "running",
    "since_unix_ms": 1761000000000,
    "runs": 1,
    "restartable": true
  }
]
```

Windows (PowerShell):

```powershell
Invoke-RestMethod http://localhost:8080/api/workflows | ConvertTo-Json -Depth 5
```

`GET /api/workflows/orders` returns that one entry, and `404` for an id no
config declares. `runs` counts the runners started for this workflow, so a
restart takes it to `2`. `saci_workflow_passes_total` counts passes instead and a
restart leaves it where it was. `backfill` appears only while a backfill of that
workflow runs.

## 2. Pause and resume one workflow

A paused workflow keeps its runner. Staged batches, carry-over slices, flow
controllers and window watermarks all survive, and nothing is admitted while it
is parked.

Linux/macOS:

```bash,name=Park a workflow, then release it
curl -s -X POST http://localhost:8080/api/workflows/orders/pause
curl -s -X POST http://localhost:8080/api/workflows/orders/resume
```

Windows (PowerShell):

```powershell
Invoke-RestMethod -Method Post http://localhost:8080/api/workflows/orders/pause
Invoke-RestMethod -Method Post http://localhost:8080/api/workflows/orders/resume
```

The runner parks between passes, so `pause` waits out the pass in flight and
answers `paused`. It answers `pausing` only when that pass outlasts the 5
second budget in the status codes below. `GET /status` reports the same state
beside that workflow's counters, and its `iterations` stops climbing.
`saci-service status --url http://localhost:8080 --full` (env `SACI_URL`) prints
that `/status` document from the command line.

In `run "stream"` the park happens between items, so a pause settles
when the next message arrives. A source that is idle keeps the workflow at
`pausing` until it produces something.

**A pause loses nothing.** Kafka's offset commit, a JetStream acknowledgement
and a PostgreSQL replication slot's confirmed position all advance at the head
of a *later* call on the source, never when a batch is handed to the workflow.
A paused runner still holds that source object, so the call that acknowledges
the last batch happens as soon as it resumes.

## 3. Stop, start and restart one workflow

`stop` cancels the runner, which flushes every staged batch, calls `finish()`
on every sink and reports where flow control ended, then drops the built
workflow and everything its connectors hold. `start` builds it again from the
config already in memory. `restart` is the two in one request.

Linux/macOS:

```bash,name=Rebuild one workflow
curl -s -X POST http://localhost:8080/api/workflows/orders/restart | jq '.state, .runs'

"running"
2
```

Windows (PowerShell):

```powershell
Invoke-RestMethod -Method Post http://localhost:8080/api/workflows/orders/restart |
  Select-Object state, runs
```

A new runner counts from zero, so `/status` reports that workflow's
`iterations` and `rows_processed` from the start of the current run. `runs` is
what survives. `restart` uses the workflow definition already loaded in memory;
to pick up edits on disk or updated processor artifacts without restarting the
process, use [`POST /api/reload`](#5-live-configuration-reload).

**A stop redelivers the last in-flight batch.** Dropping the built workflow
drops its connectors, so the call that would have acknowledged the batch
already processed never comes. The broker or the cursor replays it after
`start`, which makes delivery across a rebuild at least once. A sink that
cannot absorb a repeat needs an idempotent write, such as
`write_mode "upsert"` on a `postgresql` sink, or a consumer that deduplicates on
a key the rows carry.

`examples/integrity/` proves both halves of that. It publishes a known
workload, pauses one workflow while publishing continues, and stops and starts
another. The run fails if a single row is missing or arrives with different
values than it was sent with.

## 4. The whole service at once

`POST /api/service/{verb}` applies the same five verbs to every controllable
workflow. Each workflow is judged on its own state, so a verb some of them
cannot take still moves the rest.

Linux/macOS:

```bash,name=Park the whole service
curl -s -X POST http://localhost:8080/api/service/pause | jq '{settled, paused: [.applied[].state], refused}'

{
  "settled": true,
  "paused": [ "paused", "paused" ],
  "refused": []
}
```

Windows (PowerShell):

```powershell
Invoke-RestMethod -Method Post http://localhost:8080/api/service/pause |
  Select-Object settled, applied, refused
```

`applied` carries the resulting status of every workflow the verb reached, and
`refused` names the ones it could not, each with the reason the per-workflow
endpoint would have given. A partial sweep is a success: only a verb that
reached nothing answers `409`.

Stopping every workflow does not stop the service. The process stays up, the
control plane keeps answering, and `POST /api/service/start` brings them all
back. `Ctrl-C` is still what ends the process, draining whatever is running.

## 5. Live configuration reload

A running standalone `saci-service` reloads its configuration and changed `.wasm`
or native plugin files without dropping unchanged workflows or closing `/ui`
connections. Trigger a reload from disk, upload a replacement KDL document, or
send `SIGHUP` on Unix:

Linux/macOS:

```bash,name=Reload from disk, upload a file, or signal SIGHUP
saci-service reload
saci-service reload --file /etc/saci/service.kdl
curl -s -X POST http://localhost:8080/api/reload | jq
kill -HUP "$(pgrep saci-service)"
```

Windows (PowerShell):

```powershell
saci-service reload
saci-service reload --file C:\saci\service.kdl
Invoke-RestMethod -Method Post http://localhost:8080/api/reload
```

If the request body is empty (or omitted), the service re-reads the `--config`
file it started with. Unchanged workflows keep running uninterrupted.

A non-empty `POST /api/reload` (or `POST /api/service/reload`) body is parsed as
replacement KDL text, which lets any client that reaches the port run its own
configuration. It is off by default and answers `403`; `saci-service reload
--file` prints that answer. Turn it on in the config the service starts with:

```kdl,name=Accept a configuration in the reload body
http bind="0.0.0.0:8080" {
    reload_body #true
}
```

The key is read once at startup; a reload that changes it does not change it.

Every new or changed workflow is built before any running workflow is stopped,
for an API reload and for `SIGHUP` alike. A bad config or a failing build
returns `400 Bad Request` and leaves running workflows untouched. A changed
`store` block is refused the same way: the state file is opened once, so
restart the service to apply it. Once the new definitions are swapped in, a
later step that fails (a removed workflow that does not drain, a workflow that
does not confirm its swap) answers `500` with `reload applied with errors:`; the
new configuration is the current one.

A changed workflow that holds an exclusive resource cannot be built beside its
running instance. The exclusive resources are a `channel`, a listening `tcp`,
`udp`, `http-listen`, `otlp` or `peer` source, a `redb` source or sink, a `file`
sink, a `dlq` whose store is one of these, a native plugin library, and any
connector you registered yourself. Such a workflow is stopped, built, and
restarted from its previous definition if the build fails; the answer is still
`400`.

A reload leaves a `stopped` workflow stopped, and the new definition runs at its
next `start`. A reload that removes a workflow and gives its port to a changed
workflow is refused, because the removed workflow still holds the port while the
build runs. Reload twice.

## 6. Historical backfills and cursor time-travel

Run a parameterized ad-hoc backfill (`RunMode::Once`) for any declared workflow
while the live workflow keeps running, substituting `${start_date}`, `${end_date}`,
and arbitrary `${KEY}` variables into source, codec, sink, operator, and
processor configs. The request has no server timeout: it answers when the
backfill completes. The backfill is a second instance: it has no dead letter
queue, emits no lineage events, reports its metrics under `backfill/<id>` and
`<node>#backfill`, and keeps its processor state apart from the live workflow's.

Linux/macOS:

```bash,name=Run a historical backfill over HTTP or locally from --config
saci-service backfill orders \
  --start 2026-01-01 \
  --end 2026-01-31 \
  --time-field event_ts \
  --param ENV=backfill

# Or trigger the same request directly over HTTP:
curl -s -X POST http://localhost:8080/api/workflows/orders/backfill \
  -H 'content-type: application/json' \
  -d '{"start_date":"2026-01-01","end_date":"2026-01-31","time_field":"event_ts","params":{"ENV":"backfill"}}'
```

Windows (PowerShell):

```powershell
saci-service backfill orders --start 2026-01-01 --end 2026-01-31 --time-field event_ts --param ENV=backfill
```

The parameters are substituted into the config file the service started from
(`--config`; for an embedded service, `ServeOptions::config_path`). A service
started without one runs the backfill from the live definition and ignores
them. The live config is parsed without the parameters, so a placeholder a
backfill fills needs a default (`${start_date:-2026-01-01}`) or a `variables`
entry. A parameter value is inserted as written: a `"` or `\` in it is escaped
for the quoted string it lands in, and a `${..}` in it is not expanded.

When `--start` or `--end` is given alongside `--time-field` (or inherited from a
downstream processor's `window.time_field`), SACI wraps matching sources in a
`TimeWindowSource` that retains records inside `[start_date, end_date]` inclusive.
Pass `--local` to execute a single backfill pass directly from `--config` without
a running daemon. A local pass does not check for conflicts with a running
service.

Pass `--reset-state` to clear the backfill's own processor state first. Without
it a backfill continues from the previous backfill's state, which is persisted
only with `store "redb" { batch_resume #true }`. The live cursors and priors are
never read or written. A backfill uses the top-level `flow_control`, not a
per-source block.

A source or sink whose connector holds an exclusive resource must differ from
the live node in at least one parameter, for example `path "out_${RUN}.csv"`
with `--param RUN=january`. Otherwise the request answers `409` naming the node.
A source must not share the live source's external read position either: the
same `kafka` `group_id` (absent is `saci`) on the same `topic`, the same `nats`
`durable_name` or `consumer_name`, the same `name` and `offset_table` on a
`postgresql`, `mariadb`, `turso` or `clickhouse` source, or the same `file`
`state_path`. Give the backfill its own through a param, for example
`group_id "orders-${RUN}"`; otherwise the answer is `409`.
One backfill runs per workflow at a time. Stopping, pausing or reloading the
workflow does not stop its backfill; a service shutdown or removing the workflow
does.

When `store "redb"` is configured, a `stream` workflow, and a standalone one with
`batch_resume #true`, takes a checkpoint at most every five minutes, between
items or passes. A checkpoint holds every processor's state and every source's
position. SACI keeps the newest 24, two hours of activity. A reset restores the
newest checkpoint at or before the target and makes each source re-deliver what
it delivered after it:

```bash,name=Runs the same on Linux, macOS and Windows (PowerShell)
saci-service cursor list orders
saci-service cursor reset orders --to 2026-01-15T00:00:00Z
```

The same operations are exposed on `GET /api/workflows/{id}/cursors` and
`POST /api/workflows/{id}/cursors/reset` (accepting `source`, `timestamp`,
`to_unix_ms`, `items_processed`, and `reset_priors`); a reset has no server
timeout. `--items-processed N` restores the newest checkpoint whose per-source
count is at most N, and sets the cursor to N when no checkpoint matches. `--source`
limits the reset to one source, and `--keep-priors` leaves processor state alone.

A cursor reset stops the runner, applies the reset, then restarts it, from
`running`, `pausing` and `paused`. A `stopped` or `failed` workflow stays as it
is, and the reset takes effect at its next start.

A reset with no target returns each source to its origin. PostgreSQL, MariaDB,
Turso and ClickHouse polling re-apply `initial`, and Kafka and NATS replay from
the oldest retained message. A target older than the oldest checkpoint clears
processor state and seeks by time where the connector supports it: Kafka, NATS
JetStream, and a `file` source with `watch` and `state_path`. Other connectors
report `unsupported`.

The reply and `GET /cursors` list one `seeks` entry per source: `pending`,
`rewound` or `unsupported`, with `position` and `reason`. `pending` becomes final
when the restarted workflow starts.

Which connectors rewind:

| Source | Rewinds | How |
|---|---|---|
| `kafka` | yes | commits the consumer group's offsets back. The group must have no other active member. A `compacted` source is `unsupported` |
| `nats` JetStream | yes | recreates the consumer at the checkpoint's stream sequence, at the target time, or at the oldest retained message. Core NATS is `unsupported` |
| `postgresql` `polling`, `cdc_trigger` | yes | rewrites the stored offset. `cdc_logical` is `unsupported`, because a logical slot cannot move backwards |
| `mariadb` `polling`, `cdc_trigger`, `cdc_binlog` | yes | rewrites the stored offset or binlog position |
| `turso` `polling`, `cdc` | yes | rewrites the offset row |
| `clickhouse` `polling` | until restart | moves the in-memory cursor, so a process restart returns to `initial` |
| `file` with `watch` and `state_path` | yes | forgets the files read at or after the target, so they are read again |
| every other source | no | reports `unsupported` |

A rewind cannot re-read what the source has already deleted. A `cdc_trigger`
changelog or outbox with `retention "delete_acked"` has pruned the rows a rewind
would read again.

## 7. Channels and injected runtimes

Every workflow reports `"restartable": true`, including one wired with `channel`
sources and sinks and one whose `wasm` or `plugin` node takes its runtime from
`ServiceBuilder::runtime`. The channel bridge installs fresh halves on each
rebuild, and an injected runtime is shared across rebuilds.

## 8. Status codes

| Code | Means |
|---|---|
| `200` | The transition settled, and the body is the resulting status |
| `202` | Accepted, still in progress after 5 seconds; poll `GET /api/workflows` |
| `400` | Invalid backfill, cursor reset, or reload request; running workflows stay intact |
| `403` | A reload carried a config body and `http { reload_body #true }` is not set |
| `404` | No workflow with that id, or the control plane is not mounted |
| `409` | The verb is illegal from the current state. For a backfill, one is already running or a node would share an exclusive resource with the live workflow; for a cursor reset, one is already in progress. For `/api/service/`, that no workflow at all accepted it |
| `500` | A reload was applied, but a later step of it failed; the body names it |
| `503` | The workflow's supervisor is gone, which a completed workflow leaves behind, or a backfill was interrupted by shutdown |

A verb that is already satisfied is `200` with the status unchanged: `pause` on
a paused workflow, `stop` on a stopped one.

A workflow that finished its own work reports `completed`. Its supervisor has
returned, which is what lets a `run "once"` service exit, so `start` and
`restart` answer `503` rather than building it again.

## 9. The dashboard

The Pipelines tab carries the same verbs. One bar above the cards acts on every
workflow, and each card's header carries its own state badge, its start count
and its own buttons.

<img src="../../../dashboard/lifecycle.png" alt="The service-wide bar reads All workflows, 2 of 2 running, with pause all, stop all and restart all buttons; the orders card header below it carries its pass count, a running badge, a start count and its own pause, stop and restart buttons.">

A verb the service would refuse is disabled, and its tooltip says why. The
buttons are absent when the control plane is not mounted.

## 10. Turn it off

The endpoints are on by default, on the same unauthenticated port that already
serves the topology, the connector options and the log tail.

```kdl,name=No lifecycle endpoints
http bind="0.0.0.0:8080" control=#false
```

`control=#false` drops the routes from the router, so they answer `404` rather
than a refusal. A cluster node never mounts them: stopping a workflow there is
stopping the node.
