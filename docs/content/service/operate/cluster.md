+++
title = "Running a cluster"
description = "Bootstrap three nodes, check them, and add or remove one."
template = "page.html"
weight = 7
+++
# Running a cluster

A cluster coordinates execution across several nodes over Raft consensus and
direct peer-to-peer Arrow IPC exchange links. The walkthrough below brings up
three nodes, bootstraps the group from one of them, checks membership and
partition ownership, and adds or removes nodes live without restarting
surviving members.

<div class="dgm animate-in">
    <div class="dgm-scroll"><svg viewBox="0 0 660 250" role="img" aria-labelledby="svc-cl-t svc-cl-d">
        <title id="svc-cl-t">Three nodes share one replicated log, and each runs the same registered-batch processor</title>
        <desc id="svc-cl-d">
            Three saci-service nodes are drawn as control-plane boxes, one on the left, one
            on the right and one below. Each carries the same wasm processor inside it,
            drawn on the WebAssembly boundary. All three point at one shared replicated
            log in the middle, which holds the registered batches, the row-range claims and
            the checkpoints. On the registered-batch path a node claims a row range from
            that log, runs the processor over it, and writes back a checkpoint, so no node
            reads its input from a source node. A cluster DAG workflow is not drawn: there
            each voter reads its own sources and shuffles rows to its peers directly.
        </desc>
        <g class="anim anim-1">
            <rect class="blk blk-ctl" x="0" y="30" width="170" height="76" rx="8"/>
            <rect class="hd hd-ctl" x="0" y="30" width="170" height="20" rx="8"/>
            <rect class="hd hd-ctl" x="0" y="42" width="170" height="8"/>
            <text class="t-lbl t-ctl" x="12" y="45">node id=1</text>
            <rect class="blk blk-bnd" x="10" y="60" width="150" height="36" rx="6"/>
            <text class="t-sm t-bnd" x="20" y="83">wasm settle</text>
            <path class="arw arw-ctl" d="M170 68 H246" marker-end="url(#svc-cl-c)"/>
        </g>
        <g class="anim anim-2">
            <rect class="blk blk-ctl" x="490" y="30" width="170" height="76" rx="8"/>
            <rect class="hd hd-ctl" x="490" y="30" width="170" height="20" rx="8"/>
            <rect class="hd hd-ctl" x="490" y="42" width="170" height="8"/>
            <text class="t-lbl t-ctl" x="502" y="45">node id=2</text>
            <rect class="blk blk-bnd" x="500" y="60" width="150" height="36" rx="6"/>
            <text class="t-sm t-bnd" x="510" y="83">wasm settle</text>
            <path class="arw arw-ctl" d="M490 68 H414" marker-end="url(#svc-cl-c)"/>
        </g>
        <g class="anim anim-3">
            <rect class="blk blk-data" x="250" y="30" width="160" height="76" rx="8"/>
            <rect class="hd hd-data" x="250" y="30" width="160" height="20" rx="8"/>
            <rect class="hd hd-data" x="250" y="42" width="160" height="8"/>
            <text class="t-lbl t-data" x="262" y="45">replicated log</text>
            <text class="t-sm" x="262" y="68">registered batches</text>
            <text class="t-sm" x="262" y="84">claims, checkpoints</text>
        </g>
        <g class="anim anim-4">
            <rect class="blk blk-ctl" x="250" y="146" width="170" height="76" rx="8"/>
            <rect class="hd hd-ctl" x="250" y="146" width="170" height="20" rx="8"/>
            <rect class="hd hd-ctl" x="250" y="158" width="170" height="8"/>
            <text class="t-lbl t-ctl" x="262" y="161">node id=3</text>
            <rect class="blk blk-bnd" x="260" y="176" width="150" height="36" rx="6"/>
            <text class="t-sm t-bnd" x="270" y="199">wasm settle</text>
            <path class="arw arw-ctl" d="M335 146 V110" marker-end="url(#svc-cl-c)"/>
            <text class="t-sm" x="0" y="170">A producer registers</text>
            <text class="t-sm" x="0" y="186">one batch. Each node</text>
            <text class="t-sm" x="0" y="202">claims a row range</text>
            <text class="t-sm" x="0" y="218">and acks it when done.</text>
        </g>
        <defs>
            <marker id="svc-cl-c" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M0 0 L8 4 L0 8 z" fill="var(--control-ink)"/>
            </marker>
        </defs>
    </svg>
    </div>
    <div class="dgm-key">
        <span class="k-control"><i></i> the nodes and their coordination</span>
        <span class="k-boundary"><i></i> the WebAssembly boundary</span>
    </div>
</div>

## 1. What a cluster runs

Cluster mode runs two workflow shapes, side by side in one config:

- **Cluster DAG workflows:** any `workflow` with at least one `source`, plus
  any combination of `operator` (including `kind="exchange"`), `wasm`,
  `plugin`, `sink` and `link` nodes, with optional `window`, `dlq` and
  `flow_control`. Every voter reads the workflow's sources independently, and
  those sources must reach EOF. Give each voter's source a disjoint share of
  the input, such as a per-node path through `${SACI_NODE_ID}` or a consumer
  group: a source that every voter reads in full delivers each row once per
  voter. `partition_by` on a `link`, or an `exchange` operator, sends Arrow
  batches straight to the peer that owns each row over TCP; the payload never
  passes through Raft. Every voter must run every such workflow under the same
  workflow id, node ids and stage ids. A peer that does not run the workflow,
  or does not declare the `partition_by` link, refuses the rows, and the
  sender pauses that workflow's sources until the peer accepts them. An
  `exchange` operator whose id differs between voters is not refused: the peer
  accepts the rows into an inbox that nothing on it drains, and they are lost.
  An `inbox_rows` above zero in `undelivered rows at shutdown` at every stop is
  the sign. A processor that no link targets runs on every pass of a voter, so
  a processor that generates its own rows needs no inbound link.
- **The registered-batch workflow:** a `workflow` of exactly one `wasm` or
  `plugin` node and nothing else. It claims row ranges of master batches
  registered in the Raft state machine. At most one such workflow runs per
  config, because the replicated batch queue has no workflow dimension.

Only voters do work. A learner reads no source and claims nothing until it is
promoted.

Cluster mode is outside the `server` feature. Build it with
`--features server,service-cluster`: [Install saci-service](@/service/install.md).
[Distributed processing](@/library/distributed.md) in the Library area covers
the claim loop, the leases and the checkpoints.

## What a processor and sink can assume

Delivery in a cluster is at-least-once. A sink and a stateful processor must
accept a row arriving twice: write idempotently, or deduplicate on a key.

A sender keeps undelivered rows in an outbox, retries with a backoff from
50 ms to 5 s, and pauses its sources while anything is queued. A receiver
drops an envelope it has already accepted from the same sender. Rows still
arrive twice in five cases:

- a sender that crashed, or was killed with `SIGKILL`, reads its unfinished
  sources again on the next start, including the rows it had already
  delivered. A cluster DAG source is finished only when the node stops with
  everything delivered, so this is all input read since the process started;
- a stopping node whose drain ran past its 10-second budget leaves its
  sources unfinished, with the same result;
- a membership change between a lost acknowledgement and its retry: the retry
  partitions the batch again under the new membership, and the copy may go to
  a different node;
- a receiver that restarts forgets the sequences it accepted, so an envelope
  it took in before the restart, whose acknowledgement the sender never saw,
  is delivered again;
- a registered-batch row range whose lease expired before its ack is claimed
  and processed again by another node.

These rows are not delivered:

- rows a peer has accepted into memory, when that peer crashes;
- the batch a processor was running when it failed, as in standalone mode;
- rows a stopping node could not write within its 10-second drain budget. It
  then leaves its sources unfinished, so a source that commits its position on
  finish reads that input again on the next start;
- a single row over about 12 MiB of Arrow IPC, or a batch missing a
  `partition_by` key column. On a `partition_by` link the sender drops the
  whole batch with an `exchange partition error (dropping the batch)` line. On
  an `exchange` operator the run fails with
  `processor error (continuing, skipping fan-out)` instead, and the batch the
  operator was given is lost;
- a batch on a `partition_by` link between processors that collected more
  than one component, logged as
  `partitioned link carries more than one component (dropping the batch)`;
- a peer batch an `exchange` stage drops because its schema differs from this
  node's, and a peer slice the receiving node cannot append (both below);
- a batch a sink refuses, in a workflow without a `dlq` block, logged as
  `sink write error (continuing)`;
- rows sent to an `exchange` operator whose id differs between voters.

Rows from one sender to one receiver arrive in the order the sender queued
them. There is no order across senders, and none across a membership change,
which partitions the queued rows again under new sequences.

Every voter must give a component the same column names and types. An
`exchange` stage aligns a peer batch to its own schema by column name. A peer
batch whose columns or types differ is dropped on its own, logged as
`exchange stage dropped a peer batch whose schema differs from this node's`
with its `rows`, and counted in `saci_workflow_pass_errors_total`; the stage
keeps every other row. On a `partition_by` link, a slice the receiving node
cannot append is dropped with `fan-out append error (continuing)` at `warn` on
`saci::cluster`.

A `partition_by` link between two processors carries exactly one component.
Each component is routed on its own, so a second one would reach the receiver
paired with rows of other entities. `validate` and `serve` refuse such a link.

### Windows and state across a membership change

Window and processor state in a cluster DAG lives in memory on each node. It
does not survive a restart and does not move with its keys. A hash-partitioned
row goes to the voter at its hash modulo the voter count, over the sorted
voter ids, so a join or a leave moves most keys to another owner: going from
three voters to four moves about three keys in four. Then:

- a window open across the change can emit one partial result from each
  owner for the same key and window;
- keyed `deduplicate` and join state starts empty on the new owner, so a
  duplicate the old owner would have caught passes.

Change membership between window boundaries, or make the sink merge results
by key and window. Re-sharding of `WindowAccumulator` checkpoints across
voters applies to the registered-batch workflow only.

Each voter aggregates only the rows it holds. A keyed `window`, `group_by`,
`deduplicate` or `join` gives one result per key only when a `partition_by`
hash link, or an `exchange` operator with `mode "hash"`, on those keys sits
in front of it; otherwise every voter that read rows of a key emits its own
result for it.

Rows from a peer arrive in chunks of up to 4 MiB. A windowed node behind a
`partition_by` link or an `exchange` operator takes in one chunk at a time, so
`allowed_lateness_ms` must cover the event-time disorder inside one chunk.

## 2. Write the cluster config

`mode "cluster"` requires a `cluster { }` block and refuses `run` (both at top
level and per workflow). There is no `store` block because cluster consensus and
checkpoint state live in `node.data_dir`. `flow_control` paces the sources of
cluster DAG workflows the way it paces sources in standalone mode. `window` and
`dlq` blocks apply to cluster DAG workflows; the registered-batch workflow takes
neither, and a top-level `flow_control` or `heal` block needs at least one DAG
workflow.

```kdl,name=The cluster header
mode "cluster"

cluster {
    bootstrap #true              // true on exactly one node, on first bring-up only
    lease_ttl_ms 30000
    election_timeout_ms 1500
    heartbeat_interval_ms 300
    snapshot_log_interval 10000  // snapshot, and purge behind it, every 10 000 entries

    // Every member, including this node. node.id must appear here.
    // addr is the coordination transport address, not the HTTP control-plane port.
    peer id=1 addr="10.0.0.1:9000"
    peer id=2 addr="10.0.0.2:9000"
    peer id=3 addr="10.0.0.3:9000"
}

// id is stable across restarts. data_dir is where this node's own state lives,
// and it must be non-empty.
node id=1 name="saci-1" data_dir="/var/lib/saci/data"

workflow "settle" {
    wasm "settle" path="pipelines/settle.wasm" {
        config fx_eur="1.08"
    }
}

http bind="0.0.0.0:8080"
```

Every key in the table below sits inside the `cluster` block.

| Key | Default | Meaning |
|---|---|---|
| `bootstrap` | `#false` | create a fresh cluster here when `data_dir` is empty; `#false` on a node joining an existing one |
| `lease_ttl_ms` | 30000 | how long a claimed row range is held before another node may reclaim it |
| `election_timeout_ms` | 1500 | the floor of the randomised election timeout; the ceiling is twice it |
| `heartbeat_interval_ms` | 300 | heartbeat interval in milliseconds |
| `snapshot_log_interval` | 10000 | snapshot the state machine, and purge the log behind it, every N committed entries; must be at least 1 |
| `listen_addr` | none | the routable `ip:port` this node binds and advertises; needed when `node.id` is not in the `peer` list |
| `auto_rebalance` | `#true` | the leader re-shards `WindowAccumulator` checkpoints when the voter count changes, and once at startup on a cluster that has never rebalanced. Every node resyncs its exchange ring regardless of this key. Claims of a departed node return by lease expiry or `cluster rebalance --removed-instance` |

`lease_ttl_ms` must be at least three election timeouts, or a leader change
alone would let a second node claim a range that is still being processed.
Peers must be at least one, with distinct ids and distinct addresses, and
either include `node.id` or specify `listen_addr` alongside `bootstrap #false`.
A node listed in `peers` that also sets `listen_addr` must give both the same
address. A node whose own peer `addr` is a hostname needs `listen_addr` for the
`ip:port` it binds. `heartbeat_interval_ms` must be at least 1 and below
`election_timeout_ms`, and `http.bind` must not use this node's peer port;
[Troubleshooting](#troubleshooting) lists the messages.

`validate` confirms the header. The lines below are an excerpt of what it
prints:

```bash,name=Runs the same on Linux, macOS and Windows (PowerShell)
saci-service validate --config node1.kdl
```

```text
OK: config is structurally valid
  node.id:  1
  mode:     cluster
  workflow: settle
```

## 3. Bootstrap three nodes

Three machines at `10.0.0.1` to `10.0.0.3`, coordination on port 9000 and HTTP
on port 8080, a binary built with `--features server,service-cluster`, and an empty
`node.data_dir` on each machine. No external service is involved.
`examples/configs/cluster.kdl` is the template.

**Prepare the data directories**, on all three nodes:

Linux/macOS:

```bash
mkdir -p /var/lib/saci/data
```

Windows (PowerShell):

```powershell
New-Item -ItemType Directory -Force -Path C:\saci\data
```

Every `SACI_*` variable below is an alternative to editing the file, so one
config can serve all three machines:

Linux/macOS:

```bash
export SACI_NODE_ID=1
export SACI_DATA_DIR=/var/lib/saci/data
export SACI_BOOTSTRAP=true
```

Windows (PowerShell):

```powershell
$env:SACI_NODE_ID = "1"
$env:SACI_DATA_DIR = "C:\saci\data"
$env:SACI_BOOTSTRAP = "true"
```

`examples/configs/cluster.kdl` reads all three through `${SACI_NODE_ID}`,
`${SACI_DATA_DIR}` and `${SACI_BOOTSTRAP}` placeholders. `SACI_NODE_ID` is also
the environment form of `--node-id`.

**Pre-flight on node 1**, the one with `bootstrap #true`:

```bash,name=Runs the same on Linux, macOS and Windows (PowerShell)
saci-service cluster init --config node1.kdl
```

`cluster init` validates the config, confirms the mode and the bootstrap flag,
and prints instructions. It starts nothing and writes nothing:

```text
OK: config is valid and cluster { bootstrap #true }
  node.id:  1
  peers:    3

To bootstrap the cluster, start this node with:
  saci-service serve --config node1.kdl

IMPORTANT: run `saci-service serve` on ONE node first. After the leader is elected, start the remaining nodes with `bootstrap #false`.
```

**Start node 1:**

```bash,name=Runs the same on Linux, macOS and Windows (PowerShell)
saci-service serve --config node1.kdl
```

It creates its data directory contents while it bootstraps. Confirm them before
starting the other two.

Linux/macOS:

```bash
ls /var/lib/saci/data
```

Windows (PowerShell):

```powershell
Get-ChildItem C:\saci\data | Select-Object -ExpandProperty Name
```

```text
bootstrap.lock
cluster-app.redb
node-id
raft-log.redb
```

**Start nodes 2 and 3**, each with `bootstrap #false` and its own `node.id`:

```bash,name=Runs the same on Linux, macOS and Windows (PowerShell)
saci-service serve --config node2.kdl
saci-service serve --config node3.kdl
```

## 4. Check it

```bash,name=Runs the same on Linux, macOS and Windows (PowerShell)
saci-service cluster status --url http://10.0.0.1:8080
```

```text
node 1  mode=cluster
```

The three gauges on `/metrics` carry the detail: `saci_raft_term`,
`saci_raft_commit_index` and `saci_raft_leader_id`, which reports `-1` while
there is no leader.

Linux/macOS:

```bash
curl -s http://10.0.0.1:8080/metrics | grep '^saci_raft_'
# saci_raft_term{otel_scope_name="saci"} 2
# saci_raft_commit_index{otel_scope_name="saci"} 148
# saci_raft_leader_id{otel_scope_name="saci"} 1
```

Windows (PowerShell):

```powershell
curl.exe -s http://10.0.0.1:8080/metrics | Select-String '^saci_raft_'
```

Every node reporting leader id `1` means the group agrees on its leader.

Check live Raft voters, learners, and this node's exchange partition assignment:

```bash,name=Runs the same on Linux, macOS and Windows (PowerShell)
saci-service cluster members --url http://10.0.0.1:8080
```

## 5. Add or remove a node

Membership changes live over Raft, without restarting the surviving nodes.

**Join a new node:**

1. Give the new node an empty `node.data_dir`, `bootstrap #false`,
   `cluster.listen_addr` set to its routable `ip:port`, and at least one
   existing node as a seed `peer`. A seed need not be the leader: a follower
   forwards the join to the leader.
2. Start it: `saci-service serve --config new-node.kdl`. It asks each seed in
   turn to add it. If no seed accepts within 30 seconds, `serve` fails with
   `dynamic node {id} could not join through any seed`, followed by the last
   error from each seed, and deletes the half-written Raft files so the next
   start can retry. A refusal such as a removed id or an address another node
   holds (`409`) ends the start at once, with the same message. A seed that
   answers `membership change still in progress after 25s` has admitted the
   node; one that answers `another membership change is still committing` has
   not, and the node keeps asking until the 30 seconds run out. The node then keeps going past the 30
   seconds, asking every seed in turn once a second and stopping once this
   node sees itself a voter. A seed that answers `409` ends the attempt, since
   the join can never succeed as sent. A node stopped after its admission keeps
   its Raft files and prints
   `[saci cluster] the join was admitted; keeping the raft files`. If it was
   admitted only as a learner, its next start asks the leader to promote it
   to a voter.

To run a node as a learner, list it in its own `peer` table with
`bootstrap #false`, start it, then send `cluster join --learner` for it. A
node that is not in its own `peer` table joins as a voter by itself.

To add or promote a node that is already running:

```bash,name=Runs the same on Linux, macOS and Windows (PowerShell)
saci-service cluster join --node-id 4 --addr 10.0.0.4:9000 --url http://10.0.0.1:8080
```

`--learner` adds the node as a non-voting learner. A learner reads no source,
claims nothing, and does not change `partition_count`. A voter cannot be
demoted: `--learner` for a node that is already a voter is refused with `409`.
Sending the same `join` again for a node that is already a member at that
address, of the kind asked for, answers `200` and changes nothing.

**Remove a node:**

```bash,name=Runs the same on Linux, macOS and Windows (PowerShell)
saci-service cluster leave --node-id 4 --url http://10.0.0.1:8080
```

The removed node writes `removed.lock` into its `data_dir` as soon as it
learns of the removal, then drains what it holds, hands the rows still queued
for its peers to the survivors, finishes its sinks and exits 0. If a node joins while the removed node drains, the
removed node asks the survivors for their membership once a second and hands
its rows to the ring they agree on. The leader keeps notifying the removed
node for two minutes, then logs
`removal notice unanswered; the removed node finds out when it next asks a voter`.

A node that was down for all of that finds out when it restarts. A restarted
voter or learner asks the other voters as it starts, and again until a leader's
answer lists it; a voter that has done so asks again once it has gone 10
seconds without a leader, then every 5 seconds, and a learner every 10 seconds
whether or not it sees a leader. The node stops when more than half of the
voters it asked answer and the answer at the highest term comes from a leader
that no longer lists it. A removed node that reaches half or fewer of them
keeps running idle until it is stopped. A restarted node reads no source and
claims nothing until the leader has replicated to it once and a leader's
answer lists it, or it leads with a quorum, so a heartbeat the leader sent
before it removed the node, arriving after the restart, does not make it a
member. A node whose own log no longer lists it, and that holds a
`bootstrap.lock`, asks the voters every 10 seconds too.

Sending the same `leave` again for a node that was already removed answers
`200`.

Node ids are never reused. A directory holding `removed.lock` refuses every
later start, and the cluster refuses a join under a removed id. To bring the
machine back, give it a new `node.id`, an empty `data_dir`, `bootstrap #false`,
`cluster.listen_addr` and a seed `peer`, as for any new node.

A removed node's source share is no longer read. If its sources read a
per-node path through `${SACI_NODE_ID}`, the replacement's new id reads a
different path: give the replacement that share explicitly, or point a
surviving voter at it. Its dead letters go with its directory when the `dlq`
store is `redb`, which keeps them in `dlq/<workflow>.redb` inside `data_dir`.
A cluster node mounts only `GET /api/dlq` and `GET /api/workflows/{id}/dlq`,
not the replay and purge routes, so a removed node never replays its `redb`
letters: check that the queue is empty before `leave`, or use a `kafka` or
`nats` store, which keeps them outside the node.

Claims the removed node still held return to pending when their lease expires.
To return them at once, pass the node's `instance` value from `cluster members`.
`instance` is derived from `node.id` and stays the same across restarts, so a
restarted node resumes its own claims and window state. For a node that is
already gone it is `53414349-4e4f-4445-` followed by the node id as 16 hex
digits split 4-12: node 3 is `53414349-4e4f-4445-0000-000000000003`.

```bash,name=Runs the same on Linux, macOS and Windows (PowerShell)
saci-service cluster rebalance --removed-instance 53414349-4e4f-4445-0000-000000000003 --url http://10.0.0.1:8080
```

`cluster members` prints one line per node, with `partition=-/N` on a node that
owns no partition. A line `  poisoned batches: 3, 7` follows the members when a
registered batch was poisoned (see [A batch was poisoned](#a-batch-was-poisoned)):

```text
node 1  listen=10.0.0.1:9000  leader=Some(1)  term=2  partition=0/3  instance=53414349-4e4f-4445-0000-000000000001
  voter   id=1 addr=10.0.0.1:9000
  voter   id=2 addr=10.0.0.2:9000
  voter   id=3 addr=10.0.0.3:9000
```

The CLI waits 40 seconds. When a `join`, `leave` or `rebalance` gets no answer
in that time, or the node answers `408`, it prints `no answer before the
request timed out; the change may have been applied, check 'cluster members'`.

### The HTTP control plane

`GET /api/cluster/members` answers on every cluster node and returns `503`
until the node's coordinator is up. The three `POST` routes are mounted unless
`http { control #false }`; `control` defaults to `#true`.

| Route | Body |
|---|---|
| `POST /api/cluster/join` | `{"node_id": 4, "addr": "10.0.0.4:9000", "voter": true}`; `voter` defaults to `true` |
| `POST /api/cluster/leave` | `{"node_id": 4}` |
| `POST /api/cluster/rebalance` | `{"removed_instances": ["<uuid>"]}`; the body is optional |

A success is `200` with `status`, `message` and the updated `members`. The
members answer also carries `poisoned_batches`, the registered batch ids that
were poisoned. A refusal carries one of these codes:

| Code | When |
|---|---|
| `400` | the body is not valid JSON; `addr` is blank, has leading or trailing whitespace, has no port, is an unspecified IP such as `0.0.0.0`, or is an IPv6 host without brackets or with an unclosed one, has a port that is not 1 to 65535 written in plain digits (no sign, no leading zero), or has a host that is neither an IP address nor a DNS name of ASCII letters, digits, `.` and `-`, or is a name whose last label starts with a digit (`0:9000`, `127.1:9000`), which a resolver reads as a numeric IPv4 address (also when the join reaches the leader through a forwarded peer request); `join` names a new node at an address where nothing answers the SACI peer protocol within 5 seconds, such as a closed port or the node's HTTP port (`nothing answers the SACI peer protocol`); an instance id is not a UUID; a `rebalance` body is not valid JSON or has a field not documented above; the change would remove the last voter |
| `404` | `leave` names a node that was never a member |
| `408` | the node did not answer within 35 seconds; the change may have been applied |
| `409` | `join` names a node id that is already a member at another address, an address another member holds (IP addresses compare as parsed socket addresses, and names ignoring ASCII case), a node id that was removed from the cluster, or a voter with `"voter": false`; `leave` of a voter would leave half or fewer of the remaining voters reachable (`short of a majority`); a rebalance was refused because an accumulator shard would reach the 1 MiB checkpoint cap |
| `415` | the request has no `content-type: application/json`; a `rebalance` without a body needs none |
| `422` | a `join` or `leave` body is valid JSON without the fields documented above, or with a field not documented above |
| `500` | the rebalance failed |
| `502` | Raft or the peer transport failed, including a leader that could not be reached for 25 seconds |
| `503` | no leader answered within 25 seconds, or the coordinator is not up yet; a rebalance found no leader, leadership moved while a follower forwarded it, or a follower could not read the leader's membership (`rebalance: the leader's membership could not be read`) |
| `504` | the change did not commit within 25 seconds; it stays queued on the leader and completes in the background, or another membership change is still committing and this one was not applied; a `rebalance` did not answer within 25 seconds and may still apply (`cluster rebalance still in progress after 25s`) |

A `join` or `leave` keeps trying for 25 seconds while the cluster elects a
leader or the leader cannot be reached, and answers `503` or `502` only when
that time runs out. The 504 bodies tell the two cases apart: `membership
change still in progress after 25s; it completes in the background, check
'cluster members'` for a queued change, `another membership change is still
committing; retry once 'cluster members' shows it done` for one that was not
applied. The leader runs one membership change at a time. A voter `join` adds
the node as a learner, waits for it to catch up and then promotes it, or gives
up after 10 minutes if the new node cannot catch up, logging `membership
change failed after its caller timed out`; the node stays a learner. A re-sent
voter join for a node whose promotion is running waits for that promotion.

In cluster mode every HTTP request has a 35-second timeout.

### Upgrading a cluster

A rolling upgrade from an earlier release is not supported. The peer wire format
has no cross-release compatibility, so two releases cannot talk to each other.
Stop every node, [back up](#backing-up-a-node) every node's `data_dir`, upgrade
the binary on all of them, then start them. An older node cannot decode the
`SaveAccumulator` entry, written on every accumulator save of a windowed
registered-batch workflow, the `RebalancePartitions` and `MemberRemoved`
entries, or a version 3 snapshot. Once any node commits one of those, the
stopped backup is the only way back to the older binary. With
`auto_rebalance #true`, the default, the leader commits `RebalancePartitions`
at the first start after the upgrade, so the backup taken before it is the
only way back.

## Clocks

Run NTP or chrony on every node. A claim's lease expiry is stamped from the
clock of the node that claims the range, and a sweep compares it with the
clock of the node that sweeps. Clock skew between the two shortens or
lengthens the lease one for one: with `lease_ttl_ms 30000`, a sweeping node
25 seconds ahead reclaims a range after 5 seconds of real time, while the
first node is still processing it. Keep the skew well under `lease_ttl_ms`
minus the longest batch time. Window watermarks use event time, so skew does
not move them.

## Security

The peer port carries Raft, membership changes and exchange batches with no
authentication and no encryption. It answers Raft votes, log appends and
snapshot installs from any sender, so a host that can reach it can replace
the replicated state, as well as join the cluster, evict a node or inject
rows. It has no TLS: the `tls` feature covers connectors only. It accepts at
most 1024 connections, so a sender that floods it shuts out the real peers.

Allow the peer port only from the other members' addresses, in both
directions, with a host firewall or a security group, or carry it over
WireGuard or IPsec.

The HTTP port, `0.0.0.0:8080` by default, serves the three membership `POST`
routes without authentication. Bind `http` to a private address or put it
behind an authenticating proxy. `http { control #false }` removes only the
three `POST` routes: `GET /api/cluster/members` stays, and it returns every
member's address and this node's `instance` id, stable across restarts,
which is what `cluster rebalance --removed-instance` takes.

## 6. Stop it

Ctrl-C, or `SIGTERM` on Linux and macOS, stops a node cleanly, and the last
line it prints is `saci-service stopped cleanly`. A node running a registered
batch finishes and acks it, for up to 10 seconds; a batch still running after
that is left to its lease, and another node reclaims it once the lease
expires. A cluster DAG workflow drains for up to 10 seconds. If the node was
the leader, a remaining node calls an election once its own randomised timeout
expires, which falls between one and two times `election_timeout_ms`.

`SIGKILL` bypasses that. On the registered-batch path the claim's lease expires
and another node reclaims the range, so processing pauses by up to one lease
plus one sweep interval for any range in flight, and nothing is lost. In a
cluster DAG, exchange rows held in the killed node's memory are lost, and its
sources start over from their last committed position.

## What the node keeps on disk

Everything lives under `node.data_dir`, in four files, plus `removed.lock` on a
removed node and a `dlq/` directory when a workflow's `dlq` store is `redb`.

- `raft-log.redb` holds this node's own log: its vote, its entries and its view
  of the membership.
- `cluster-app.redb` holds the replicated state: the registered batches, the
  row-range claims, the checkpoints and the per-instance heartbeats.
- `bootstrap.lock` records that a cluster was deliberately created here.
- `node-id` records which node the directory belongs to.
- `removed.lock` records that this node was removed from membership; its
  presence refuses a start.
- `dlq/` holds one `<workflow>.redb` per workflow whose `dlq` store is `redb`.

Every node carries a full copy of the replicated state, so a three-node cluster
keeps three copies. A node that lost its `data_dir` is replaced, not
restarted: follow [One node crashed permanently](#one-node-crashed-permanently).
Restarting the same id from an empty directory discards the vote it already
cast, which Raft needs it to keep, so two candidates could win one term.
Never copy a data directory between nodes, because the `node-id` file in it
belongs to the node that wrote it.

`raft-log.redb` grows until the node snapshots and purges the log behind the
snapshot. `snapshot_log_interval` sets that cadence: a snapshot is taken once
that many entries have been committed since the last one. There is no manual
compaction command.

## Backing up a node

1. Stop the node. A copy of a running node's redb files can be torn.
2. Copy every file in `data_dir` together: `raft-log.redb`,
   `cluster-app.redb`, `bootstrap.lock` and `node-id`, and `dlq/` when it
   exists.
3. Start the node again.

Never restore one file without the others. A log and a state machine from
different moments refuse to start with `store consistency violation: … Do not
mix log and state-machine redb files from different backups.`

Never restore one member's backup into a live cluster: it rewinds the vote
and the log that member already acknowledged. To recover a single member,
replace it as in [One node crashed permanently](#one-node-crashed-permanently).
A backup is for recovering the whole cluster: stop every node and restore
every node from the same moment.

## Sizing

- **Registered batches and checkpoints:** 1 MiB of Arrow IPC each, because they
  travel in the Raft log.
- **Peer frames:** every message on the peer port is at most 16 MiB. Exchange
  payloads are base64-encoded inside it, so one carries about 12 MiB of Arrow
  IPC. Snapshots travel in 4 MiB chunks.
- **Snapshots:** a joining node, or a follower behind the purged log, receives
  the whole replicated state as one snapshot of at most 256 MiB, sent in 4 MiB
  chunks, at most 4 transfers at a time, and abandoned after 30 seconds without
  a chunk. Registered batches stay in that state, so past about 250 registered
  1 MiB batches no node can join or catch up. The leader then refuses the
  transfer before sending and logs `snapshot exceeds the peer transfer cap; the
  node cannot catch up` on `saci::cluster`.
- **Exchange chunks:** a batch for a peer leaves in chunks of up to 4 MiB. A
  single row over about 12 MiB cannot fit one peer frame and is refused.
- **Exchange inboxes:** one per workflow, receiving stage and component, up to
  4096 per node, each holding up to 256 MiB. A full inbox refuses the envelope,
  and the sender retries it. Sum the inboxes your workflows declare and
  multiply by 256 MiB for the memory a node can hold in them.
- **Connections:** the peer port accepts at most 1024 connections.
- **Outbox:** a node stops reading its sources while anything is queued for a
  peer. While more than 64 MiB is queued it also stops running the processors
  whose output can reach a `partition_by` link or an `exchange` operator, and
  the processors no link targets. The limit counts encoded bytes; the outbox
  holds each chunk both decoded and encoded, so it holds about twice that in
  memory. Processors whose output stays on the node, and rows headed to a
  sink, keep moving, and a drain ignores the limit. Sending runs beside the
  passes, so a peer that stops answering holds back only the rows queued for it.
- **Shutdown:** a stopping node drains for up to 10 seconds, inside the
  30-second shutdown budget of the whole process.

## What to watch

`saci_exchange_outbox_entries` counts the chunks this node has queued for its
peers and not yet had acknowledged. It returns to zero after each burst; a
value that stays above zero means a peer is unreachable or refusing the rows,
and this node's sources stay paused until it accepts them.
`saci_exchange_send_failures_total` counts every failed send of a queued
chunk. `saci_raft_voters` is how many voters this node counts.
`saci_workflow_batches_poisoned_total` counts the registered batches poisoned,
under `workflow`.

The `saci::cluster` log target prints at the default `log_level "error"` and
is never sampled. Its lines, and what to do about each:

`exchange send failed; keeping the batch in the outbox` <small>warn</small>
:   a peer did not accept a chunk; `peer` names it and `error` says why. The
    chunk is retried with backoff, and the line repeats at most once every 5
    seconds per workflow and peer. `exchange ring mismatch` for a second or
    two after a
    membership change is expected while the nodes agree on the new ring.
    `exchange workflow '…' is not running on this node` and
    `exchange link stage '…' is not declared in workflow '…'` mean the peer
    runs a different config: give every voter the same workflows, node ids and
    stage ids. `exchange inbox full`, and `exchange inbox limit 4096 reached`,
    mean the peer is overloaded or declares too many stages. An
    `exchange ingest IPC … decode failed` error means the two nodes run
    incompatible binaries

`exchange re-route failed; keeping the entry for its old target` <small>error</small>
:   after a membership change, a queued chunk could not be partitioned again
    for the new ring. This should not happen: report it with the `error` text

`exchange partition error (dropping the batch)` <small>warn</small>
:   a batch could not be partitioned; `rows` is how many rows were dropped.
    `error` names the row over the peer frame limit or the missing key column:
    shrink that row, or correct the `partition_by` keys. On an `exchange`
    operator the same causes fail the run with
    `processor error (continuing, skipping fan-out)` instead

`partitioned link carries more than one component (dropping the batch)` <small>warn</small>
:   a workflow built from code sent two components over one `partition_by`
    link between processors; `components` names them. Split the link into one
    per component

`exchange stage dropped a peer batch whose schema differs from this node's` <small>error</small>
:   a peer sent an `exchange` stage a batch with other columns or types;
    `rows` is how many rows were dropped. Give every voter the same config and
    the same processor build

`auto-rebalance refused; not retrying until the voter count changes` <small>error</small>
:   a re-shard would push an accumulator shard to the 1 MiB checkpoint cap.
    Reduce the keys a window holds, or change the voter count by a different
    amount

`auto-rebalance failed; retrying with backoff` <small>warn</small>
:   the leader could not commit the rebalance, logged on the first failure
    only. Check that the cluster has a stable leader

`batch poisoned after consecutive releases` <small>error</small>
:   a registered batch was released 8 times in a row on this node; see
    [A batch was poisoned](#a-batch-was-poisoned)

`poison_batch failed; the batch stays claimable` <small>error</small>
:   the poisoning itself did not commit, so the batch is claimed again. Check
    that the cluster has a leader

`runner state exceeds the checkpoint cap; the batch is retried, not poisoned` <small>error</small>
:   the registered-batch processor's state or window accumulator is over the
    1 MiB checkpoint cap, logged once per batch. The batch is retried until
    the state fits: reduce what the processor keeps between batches

`registered-batch run failed` <small>error</small>
:   the registered-batch runner returned an error, logged once per distinct
    `error` text. A batch it held was released, and that release counts
    toward poisoning, except after a failed ack, which releases without
    counting. An `error` of `checkpoint dataset size … reaches the … byte
    checkpoint cap` is a stage checkpoint over the cap: the batch's own rows
    are too large, so register smaller batches

`membership change failed after its caller timed out` <small>error</small>
:   a `join` or `leave` (`op`) answered 504 and then failed in the background.
    Run `cluster members` and send the change again

`removal notice unanswered; the removed node finds out when it next asks a voter` <small>warn</small>
:   the leader gave up notifying a removed node after two minutes. If the node
    still runs, stop it

`dynamic node {id} is a learner and cannot be promoted: {error}` <small>error</small>
:   a dynamic joiner that was admitted as a learner asked to be promoted at
    restart and the leader refused with `409`; `node` names it. It keeps
    running as a learner. Read the error, then `leave` it and join it again
    with a new `node.id` if it should vote

`source drain error (continuing)` <small>warn</small>
:   a cluster DAG source failed a poll; `source` names it and `error` says
    why. The node keeps running and polls it again; the failure is counted in
    `saci_workflow_pass_errors_total`. Fix the source's connection or config

`fan-out append error (continuing)` <small>warn</small>
:   a slice for a link target, local or from a peer, could not be appended;
    `from` and `to` name the edge. The slice's rows are dropped. Give every
    voter the same component schemas

`undelivered rows at shutdown; sources not finished` <small>error</small>
:   the drain budget ran out; `outbox_rows`, `inbox_rows` and `in_memory_rows`
    say where the rows were. Expect the input to be read again on the next
    start, and check the peer the outbox was waiting on. A removed node has no
    next start: its rows are read again only by whatever reads its source
    share next

`sink finish failed at shutdown; sources not finished` <small>error</small>
:   every row was delivered, but a sink failed to finish (its own `sink finish
    error` line says why). The sources stay unfinished, so the input is read
    again on the next start; fix the sink before restarting

`exchange flush task failed` <small>error</small>
:   the background send of the outbox to peers failed unexpectedly; `error`
    says why. The queued rows stay in the outbox and the next pass sends them
    again

`node N was removed from cluster membership; draining and stopping` <small>warn</small>
:   this node left the cluster and is stopping. Disable its service unit, so
    it is not restarted into the `removed.lock` refusal, and give the machine
    a new `node.id` to bring it back

### Alerts

Each entry is a Prometheus expression and what it catches, for a cluster of
`N` voters scraped under `job="saci"`.

`count(up{job="saci"} == 1) < floor(N / 2) + 1`
:   quorum is at risk: fewer than a majority of the nodes answer the scrape

`count(count_values("leader", saci_raft_leader_id)) > 1` for 1 minute
:   the nodes disagree on the leader. A leader that lost its majority keeps
    naming itself, so this, not a `-1`, is what shows it

`saci_raft_leader_id == -1` for 30 seconds
:   a node sees no leader past several election timeouts

`changes(saci_raft_term[10m]) > 3`
:   elections keep happening

`count(count_values("voters", saci_raft_voters)) > 1` for 1 minute
:   the nodes disagree on the voter count; a membership change is stuck

`max(saci_raft_commit_index) - saci_raft_commit_index > 10000`
:   a node lags the others by more than one `snapshot_log_interval`

`min_over_time(saci_exchange_outbox_entries[5m]) > 0`
:   a peer has not accepted rows for five minutes, and this node's sources
    are paused

`rate(saci_exchange_send_failures_total[5m]) > 0` for 10 minutes
:   sends to a peer keep failing

`increase(saci_workflow_batches_poisoned_total[1h]) > 0`
:   a registered batch was poisoned

Alert on every `error` line of the `saci::cluster` target in your log
pipeline as well.

## Runbooks

### One node crashed permanently

1. On a surviving node, remove it from membership:
   `saci-service cluster leave --node-id 3 --url http://10.0.0.1:8080`.
2. On the replacement machine, write a config with a new `node.id`, because a
   removed id is never reused, `bootstrap #false`, an empty `data_dir`,
   `cluster.listen_addr` set to its routable `ip:port`, and a surviving node as
   a seed `peer`. Give it the removed node's source share explicitly, since
   `${SACI_NODE_ID}` now names a different share.
3. Start the replacement. It joins as a learner, the leader replicates the
   state into it, and it is promoted to voter. The state travels as one
   snapshot of at most 256 MiB; above that the join cannot finish (see
   [Sizing](#sizing)).

### A leave answered 502 or 504 and its leader then stopped

A leader that stops in the middle of a membership change can leave the change
half done, with the node still listed. Run `cluster members` against a
surviving node. If the node is still listed, send the same `leave` again; it
finishes the change. If it is gone, the change committed. Either way the
removed node may have missed its removal notice; it finds out from the voters
once it next asks them, as a restarted removed node does.

### A removed learner

A learner removed while it was down asks the voters as soon as it restarts, and
stops as a removed voter does. A restarted node reads no source and claims
nothing until the leader has replicated to it once and a leader's answer lists
it, or it leads with a quorum. One that cannot reach more than half of the
voters keeps running idle: stop it, and delete its `data_dir`.

### A batch was poisoned

A registered batch is poisoned when one node releases it 8 times in a row
instead of acking it. Every release counts: a payload that would not decode,
an accumulator that would not load, a lease renewal that failed, a processor
error, a stage checkpoint over the 1 MiB cap, and a checkpoint or state save
that failed after the run. The count is per node and lives in memory, so a
restart resets it, and an ack clears it.

A stage checkpoint is the batch's own rows, so retrying cannot shrink it, and
it counts. Processor state or an accumulator over the cap, and a save refused
because a rebalance re-sharded the state it built on, are retried without
counting. A renewal, save or ack the cluster could not commit because it had no
leader is tried again every 250 ms (or a sixth of `lease_ttl_ms`, if shorter)
while the claim's lease lasts, and an ack for 30 seconds after it is first
sent; a save still failing that way when the lease runs out releases the batch
without counting.

The runner writes the stage checkpoint, then the processor state, then the
accumulator, and acks after that. A release therefore never follows a save that
already added the batch to the window chain.

A poisoned batch is never claimed again, and nothing un-poisons it. Its
record stays in the replicated state, and registering its id again is refused
with `batch N is poisoned; register its data under a new batch id`. `cluster
members` lists it under `poisoned batches`, `GET /api/cluster/members` under
`poisoned_batches`, and `saci_workflow_batches_poisoned_total` counts it. To
recover, find the cause in the `registered-batch run failed` and release lines
logged before the poisoning, fix the producer or the processor, and register
the input again as a new batch.

### Quorum is lost

With a majority of the voters gone, nothing commits: no claim, checkpoint, ack
or membership change goes through. A leader that loses its majority keeps its
office, because openraft does not step a leader down for it, and its
`saci_raft_leader_id` keeps naming itself. Detect quorum loss from the scrape
side instead, with the first two [alerts](#alerts).

A `join` or `leave` sent while quorum is lost answers after 25 seconds. A
`504` means the change is queued on the leader and may commit when the
majority returns; a `503` (`the cluster has no leader`) or a `502` means it
was not applied. With a majority of the remaining voters unreachable, `leave`
of a voter answers `409` (`short of a majority`) instead of appending a
configuration nothing can commit: remove the unreachable node first, or bring
it back. Do not send membership changes while quorum is lost. After
recovery, run `cluster members` to see which changes committed.

There is no forced-membership command. Bring a failed node back with its data
directory intact, so it rejoins as the member it was. If no majority can come
back, bootstrap a new cluster from empty data directories and register the
input again.

### The leader is degraded

There is no leadership transfer command. If the leader is unreachable, the
remaining nodes elect a new one automatically once a follower's randomised
election timeout expires, between 1.5 and 3 seconds at the defaults. Restart
the degraded node to trigger a clean election.

### The cluster partitioned

The majority side keeps its leader, or elects one, and keeps claiming ranges.
On the minority side every claim, checkpoint and ack fails after 30 seconds,
in-flight leases expire, and a membership change answers as in
[Quorum is lost](#quorum-is-lost). A minority node can keep reporting the old
leader in `saci_raft_leader_id`, so compare the gauge across nodes rather than
waiting for `-1`. A node that restarts into a minority partition does start
and settles as a follower.

When the partition heals, the minority-side nodes rejoin and resume claiming.
Ranges whose leases expired return to pending on the next sweep. No manual
action is required.

### `raft-log.redb` is growing

1. Check `saci_raft_commit_index`. If it has stopped advancing, the node is not
   committing and compaction cannot run.
2. Compaction is automatic, paced by `snapshot_log_interval`. Lowering it and
   restarting makes this node snapshot and purge more often, at the cost of
   writing the state machine out more often.
3. Registered batches and checkpoints travel in this log, so split a large
   input across several batches rather than registering one huge one.

## Troubleshooting

| Symptom | Cause | What to do |
|---|---|---|
| `saci_exchange_outbox_entries` stays above zero | a peer is down, refuses the rows, or runs a different config | Read the `error` of `exchange send failed` and act on it as listed under [What to watch](#what-to-watch). |
| a node's sources stay paused | its outbox holds rows for a peer | The same as the row above. |
| `exchange send failed` repeats for a second or two after a join or leave | the nodes are agreeing on the new ring (`exchange ring mismatch`) | Nothing; it stops once every node has the new membership. |
| `dynamic node N could not join through any seed` | no seed added the node within 30 seconds, or a seed refused it with `409`; the last error of each seed follows | Read each seed's error. A `was removed` error needs a new `node.id`; a transport error needs the seed address and the peer port reachable. |
| `409` with `was removed` | the join names an id that left the cluster | Give the node a new `node.id` and an empty `data_dir`. |
| `503` or `504` on `leave` or `join` | no leader within 25 seconds, or quorum is lost | Follow [Quorum is lost](#quorum-is-lost); check `cluster members` before sending the change again. |
| `Raft did not settle within 30s` at startup | the node reached no majority | Check the peer addresses and the peer port between the nodes, and start the nodes within 30 seconds of each other. |
| `store consistency violation` at startup | `raft-log.redb` and `cluster-app.redb` come from different moments | Restore both from one [backup](#backing-up-a-node), or replace the node. |
| `cluster.election_timeout_ms (…) must be greater than heartbeat_interval_ms (…)` at `validate` | openraft refuses an election timeout at or below the heartbeat | Lower `heartbeat_interval_ms` below `election_timeout_ms`. |
| `cluster.heartbeat_interval_ms must be at least 1` at `validate` | the heartbeat is 0 | Set `heartbeat_interval_ms` to at least 1 and below `election_timeout_ms`. |
| `cluster.election_timeout_ms (…) is too large; the election ceiling is twice it` at `validate` | twice the value overflows | Use an election timeout in the low seconds, such as the default 1500. |
| `http.bind … and this node's cluster address … share port …` at `validate` | the HTTP control plane and the Raft peer port are one port | Give `http.bind` a port other than this node's peer port. |
| rows arrive twice at a sink | at-least-once delivery | See [What a processor and sink can assume](#what-a-processor-and-sink-can-assume); make the sink idempotent or deduplicate on a key. |

## Every key

### node

| Key | Type | Default | What it does |
|---|---|---|---|
| `id` | integer | required | this node's id, stable across restarts; it must be in the peer list, or `listen_addr` must be set |
| `name` | string | none | display name on the dashboard and in `/status` |
| `data_dir` | string | required | where this node keeps its four files, plus `removed.lock` once removed and `dlq/` with a `redb` dlq store; must not be empty |

### mode and the cluster block

| Key | Type | Default | What it does |
|---|---|---|---|
| `mode` | string | required | `"cluster"` selects the distributed runner and requires the `cluster` block; `"standalone"` takes `run` and refuses a `cluster` block |
| `bootstrap` | boolean | `#false` | create a fresh cluster here when `data_dir` is empty |
| `lease_ttl_ms` | integer | 30000 | how long a claimed row range is held; at least three election timeouts |
| `election_timeout_ms` | integer | 1500 | the floor of each node's randomised election timeout; the ceiling is twice it |
| `heartbeat_interval_ms` | integer | 300 | heartbeat interval in milliseconds |
| `snapshot_log_interval` | integer | 10000 | snapshot the state machine, and purge the log behind it, every N committed entries; must be at least 1 |
| `listen_addr` | string | none | the routable `ip:port` this node binds and advertises |
| `auto_rebalance` | boolean | `#true` | the leader re-shards `WindowAccumulator` checkpoints when the voter count changes, and once at startup on a cluster that has never rebalanced; every node resyncs its exchange ring regardless |

### peer

| Key | Type | Default | What it does |
|---|---|---|---|
| `id` | integer | required | that member's node id, unique across the list |
| `addr` | string | required | its coordination address, not its HTTP port; unique across the list |

`peer` nodes sit inside the `cluster` block.

## When it refuses to start

| Message | What to change |
|---|---|
| ``mode "cluster" takes no run node`` | Delete the `run` node; `run` is valid only with `mode "standalone"`. |
| ``mode "cluster" requires a cluster block`` | Add the `cluster { }` block with its peers. |
| ``mode "standalone" takes no cluster block`` | Delete the `cluster` block, or set `mode "cluster"`. |
| ``mode must be "standalone" or "cluster"`` | Correct the `mode` value. |
| ``mode "cluster" does not take a `store` block: cluster state lives in node.data_dir`` | Delete the `store` block. |
| ``workflow 'orders': mode "cluster" does not take a per-workflow `run` node`` | Delete the per-workflow `run` node. |
| `cluster mode requires at least one peer` | Declare at least one seed or static `peer` node. A `cluster` block with no `peer` at all fails earlier, at parse, with ``missing field `peer` ``. |
| `cluster peers contain duplicate id: 2` | Give each `peer` a distinct `id`. |
| `cluster peer id=2 has invalid addr: " 10.0.0.2:9000" has leading or trailing whitespace` | Remove the spaces inside the quotes. |
| `cluster peers id=2 and id=3 share addr "10.0.0.2:9000"` | Give each `peer` its own address. |
| `cluster.listen_addr "10.0.0.2:9000" is peer id=2's addr` | Set this node's own address, or correct `node.id`. |
| `cluster.listen_addr "10.0.0.9:9000" differs from peer id=1 addr "10.0.0.1:9000"; set one address, which this node both binds and advertises` | Make the two equal, or drop `listen_addr`. |
| `cluster peer id=1 addr "node-1:9000" is this node's own address and is not an ip:port; set cluster.listen_addr to the ip:port to bind` | Set `cluster.listen_addr` to the `ip:port` the hostname resolves to. |
| `node id 4 is not listed in cluster.peers and cluster.listen_addr is not set` | Add a `peer` for this node, set `cluster.listen_addr`, or correct `node.id`. |
| `node id 4 is not listed in cluster.peers and cannot set cluster.bootstrap=#true` | Set `bootstrap #false` on dynamically joining nodes. |
| `invalid cluster.listen_addr "0.0.0.0:9000": it is the address peers dial, so it must be a routable ip:port` | Set the address peers reach this node on, such as `10.0.0.4:9000`. |
| ``workflow 'orders': a cluster DAG workflow needs at least one source; only a workflow of exactly one 'wasm' or 'plugin' node and nothing else runs the registered-batch path`` | Add a `source`, or reduce the workflow to one `wasm` or `plugin` node. |
| `cluster mode runs at most one registered-batch workflow (found 2: a, b); the replicated batch queue has no workflow dimension` | Merge the processors into one workflow, or give the others a source. |
| ``workflow 'settle': a registered-batch workflow declares no sink node, so there is nothing to dead-letter`` | Delete the `dlq` block. |
| ``mode "cluster" does not take a `flow_control` block when every workflow is a registered-batch workflow: a registered-batch workflow declares no source node, so there is no admission to govern`` | Delete the block, or add a cluster DAG workflow, one with a `source`. |
| ``mode "cluster" does not take a `heal` block when every workflow is a registered-batch workflow: a registered-batch workflow declares no source or sink node, so there is no connector to rebuild`` | Delete the block, or add a cluster DAG workflow, one with a `source`. |
| ``workflow 'settle': a registered-batch workflow cannot honour wasm node 'settle' window block; add a source and links to run it as a cluster DAG, or window inside the processor's pipeline (WindowedSystem + WindowAccumulator)`` | Delete the `window` block from the registered-batch node, or make the workflow a DAG with a source. |
| ``source connector 'kafka' never reaches EOF; mode "cluster" does not host a live source`` | Use a source that reaches EOF, or run that workflow in standalone mode. |
| `workflow 'orders': link 'enrich' -> 'score': partition_by carries 2 components (Order, Customer); a partitioned link between processors must carry exactly one component` | Declare one shared component on the two processors, or route each component over its own processors. |
| `cluster peer id=2 has invalid addr: "::1:9000": an IPv6 host must be bracketed, e.g. [::1]:9000` | Write the IPv6 address in brackets. |
| `cluster peer id=2 has invalid addr: "[::1:9000" has an unclosed or invalid IPv6 bracket` | Close the bracket around a valid IPv6 address. |
| `lease_ttl_ms (1000) must be >= 3 × election_timeout_ms (1000) = 3000` | Raise `lease_ttl_ms`, or lower `election_timeout_ms`. |
| `snapshot_log_interval must be at least 1; a zero interval snapshots on every committed entry` | Set an interval of 1 or more; the default is 10000. |
| `data_dir "/var/lib/saci/data" contains 'raft-log.redb' but no 'bootstrap.lock'. This indicates an unclean shutdown before bootstrap completed. Restore from backup or delete the data directory to reinitialise.` | Restore the directory from a backup, or empty it and bootstrap again. |
| `data_dir "/var/lib/saci/data" belongs to a node that was removed from the cluster; node ids are never reused: delete the data directory and start the node with a new node.id` | Empty the directory and give the node a new `node.id`, then start it to join again. |
| `node-id file contains 2 but config has node.id=1. Data directory belongs to a different node. Use the correct data_dir or update node.id.` | Point `data_dir` at this node's own directory, or correct `node.id`. |
| `store consistency violation: log store purged up to index 120 but state machine last_applied is index 80 — state machine is behind. Do not mix log and state-machine redb files from different backups.` | Restore both redb files from one backup, or replace the node. |
| `node.data_dir must not be empty` | Set `data_dir`; a cluster node writes there. |

A `mode "cluster"` config in a binary built without the cluster feature fails at
startup, naming the flag to rebuild with. If coordination does not settle within
30 seconds, `serve` exits 1.

## Next

- [Logs, metrics and traces](@/service/operate/observability.md) is the gauge
  set every runbook above reads.
- [When it refuses to start, and when it fails](@/service/operate/troubleshooting.md)
  covers the refusals a standalone config can hit as well.
