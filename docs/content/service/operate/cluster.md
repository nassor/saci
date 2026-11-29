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
  workflow id, node ids and stage ids. A peer that does not run it refuses the
  rows, and the sender pauses that workflow's sources until the peer accepts
  them.
- **The registered-batch workflow:** a `workflow` of exactly one `wasm` or
  `plugin` node and nothing else. It claims row ranges of master batches
  registered in the Raft state machine. At most one such workflow runs per
  config, because the replicated batch queue has no workflow dimension.

The exchange between peers is at-least-once across a peer outage and a graceful
stop. A sender keeps undelivered rows in an outbox, retries with a backoff from
50 ms to 5 s, and pauses its sources while anything is queued; the receiver
drops batches it has already accepted. These rows are not delivered:

- rows a peer has accepted into memory, when that peer crashes;
- the batch a processor was running when it failed, as in standalone mode;
- rows a stopping node could not write within its 10-second drain budget. It
  then leaves its sources unfinished, so a source that commits its position on
  finish reads that input again on the next start;
- a single row over about 12 MiB of Arrow IPC. The sender refuses it and
  drops its whole batch with an `exchange partition error (dropping the batch)`
  line.

A membership change between a lost acknowledgement and its retry can deliver
rows twice: the retry partitions the batch again under the new membership, and
the copy may go to a different node.

Window and processor state in a cluster DAG lives in memory on each node. It
does not survive a restart and does not move on a rebalance. Re-sharding of
`WindowAccumulator` checkpoints across voters applies to the registered-batch
workflow only.

Only voters do work. A learner reads no source and claims nothing until it is
promoted.

Cluster mode is outside the `server` feature. Build it with
`--features service-cluster`: [Install saci-service](@/service/install.md).
[Distributed processing](@/library/distributed.md) in the Library area covers
the claim loop, the leases and the checkpoints.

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
`ip:port` it binds.

`validate` confirms the header:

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
on port 8080, a binary built with `--features service-cluster`, and an empty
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
   `dynamic node {id} failed to join through any seed within 30s`, followed by
   the last error from each seed, and deletes the half-written Raft files so the
   next start can retry. A seed that answers that the change is still in
   progress has admitted the node: the node then keeps asking that seed once a
   second, past the 30 seconds, until the change commits.

To add or promote a node that is already running:

```bash,name=Runs the same on Linux, macOS and Windows (PowerShell)
saci-service cluster join --node-id 4 --addr 10.0.0.4:9000 --url http://10.0.0.1:8080
```

`--learner` adds the node as a non-voting learner. A learner reads no source,
claims nothing, and does not change `partition_count`. A voter cannot be
demoted: `--learner` for a node that is already a voter is refused with `409`.

**Remove a node:**

```bash,name=Runs the same on Linux, macOS and Windows (PowerShell)
saci-service cluster leave --node-id 4 --url http://10.0.0.1:8080
```

The removed node drains what it holds, hands the rows still queued for its
peers to the survivors, finishes its sinks, writes `removed.lock` into its
`data_dir` and exits 0. The leader keeps notifying the removed node for two
minutes. A node that was down for all of that finds out when it restarts:
after 10 seconds without a leader it asks the other voters, and the leader's
answer that it is no longer a member stops it.

Node ids are never reused. A directory holding `removed.lock` refuses every
later start, and the cluster refuses a join under a removed id. To bring the
machine back, give it a new `node.id`, an empty `data_dir`, `bootstrap #false`,
`cluster.listen_addr` and a seed `peer`, as for any new node.

Claims the removed node still held return to pending when their lease expires.
To return them at once, pass the node's `instance` value from `cluster members`.
`instance` changes every time a node starts, so read it from the node itself
before the `leave`; if the node is already gone, wait for the leases to expire.

```bash,name=Runs the same on Linux, macOS and Windows (PowerShell)
saci-service cluster rebalance --removed-instance 0193a7c2-5f1e-7b3a-9c4d-2e8f6a1b0c3d --url http://10.0.0.1:8080
```

`cluster members` prints one line per node, with `partition=-/N` on a node that
owns no partition:

```text
node 1  listen=10.0.0.1:9000  leader=Some(1)  term=2  partition=0/3  instance=0193a7c2-5f1e-7b3a-9c4d-2e8f6a1b0c3d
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

A success is `200` with `status`, `message` and the updated `members`. A
refusal carries one of these codes:

| Code | When |
|---|---|
| `400` | `addr` is blank, has leading or trailing whitespace, has no port, or is an unspecified IP such as `0.0.0.0`; an instance id is not a UUID; the change would remove the last voter |
| `404` | `leave` names a node that is not a member |
| `408` | the node did not answer within 35 seconds; the change may have been applied |
| `409` | `join` names a node id that is already a member at another address, a node id that was removed from the cluster, or a voter with `"voter": false`; a rebalance was refused because an accumulator shard would reach the 1 MiB checkpoint cap |
| `415`, `422` | the body is not the JSON documented above |
| `500` | the rebalance failed |
| `502` | Raft or the peer transport failed |
| `503` | there is no leader, the coordinator is not up yet, or leadership moved while a follower forwarded the request; a rebalance found no leader |
| `504` | the change did not commit within 25 seconds; it completes in the background |

In cluster mode every HTTP request has a 35-second timeout.

### Upgrading a cluster

A rolling upgrade from an earlier release is not supported. Stop every node,
upgrade the binary on all of them, then start them. An older node cannot
decode the `SaveAccumulator` entry, written on every accumulator save of a
windowed registered-batch workflow, the `RebalancePartitions` and
`MemberRemoved` entries, or a version 3 snapshot.

## Security

The peer port carries Raft, membership changes and exchange batches with no
authentication and no encryption. Anything that can reach it can join the
cluster, evict a node or inject rows. Keep it on an isolated network.

The HTTP port, `0.0.0.0:8080` by default, serves the three membership `POST`
routes without authentication. Set `http { control #false }`, or bind `http`
to a private address.

## 6. Stop it

Ctrl-C, or `SIGTERM` on Linux and macOS, stops a node cleanly: the node
finishes or releases the row range it holds before exiting, and the last line
it prints is `saci-service stopped cleanly`. If it was the leader, a remaining
node calls an election once its own randomised timeout expires, which falls
between one and two times `election_timeout_ms`.

`SIGKILL` bypasses that. On the registered-batch path the claim's lease expires
and another node reclaims the range, so processing pauses by up to one lease
plus one sweep interval for any range in flight, and nothing is lost. In a
cluster DAG, exchange rows held in the killed node's memory are lost, and its
sources start over from their last committed position.

## What the node keeps on disk

Everything lives under `node.data_dir`, in four files, plus a fifth on a
removed node.

- `raft-log.redb` holds this node's own log: its vote, its entries and its view
  of the membership.
- `cluster-app.redb` holds the replicated state: the registered batches, the
  row-range claims, the checkpoints and the per-instance heartbeats.
- `bootstrap.lock` records that a cluster was deliberately created here.
- `node-id` records which node the directory belongs to.
- `removed.lock` records that this node was removed from membership; its
  presence refuses a start.

Every node carries a full copy of the replicated state, so a three-node cluster
keeps three copies. Recover a lost node by starting it with an empty data
directory and `bootstrap #false`: the leader refills it. Never copy a data
directory between nodes, because the `node-id` file in it belongs to the node
that wrote it.

`raft-log.redb` grows until the node snapshots and purges the log behind the
snapshot. `snapshot_log_interval` sets that cadence: a snapshot is taken once
that many entries have been committed since the last one. There is no manual
compaction command.

## Sizing

- **Registered batches and checkpoints:** 1 MiB of Arrow IPC each, because they
  travel in the Raft log.
- **Exchange chunks:** a batch for a peer leaves in chunks of up to 4 MiB. A
  single row over about 12 MiB cannot fit one peer frame and is refused.
- **Exchange inboxes:** 256 MiB per receiving stage and component. A full inbox
  refuses the envelope, and the sender retries it.
- **Outbox:** a node stops reading its sources while anything is queued for a
  peer, and stops running processors while more than 64 MiB is queued. Rows
  headed to a sink keep moving.
- **Shutdown:** a stopping node drains for up to 10 seconds, inside the
  30-second shutdown budget of the whole process.

## What to watch

`saci_exchange_outbox_entries` counts the chunks this node has queued for its
peers and not yet had acknowledged. It returns to zero after each burst; a
value that stays above zero means a peer is unreachable or refusing the rows,
and this node's sources stay paused until it accepts them.

The `saci::cluster` log target prints at the default `log_level "error"` and
is never sampled. Its lines:

`exchange send failed; keeping the batch in the outbox` <small>warn</small>
:   a peer did not accept a chunk; `peer` names it. The chunk is retried with
    backoff, and the line repeats once the backoff reaches its 5-second cap

`exchange re-route failed; keeping the entry for its old target` <small>error</small>
:   after a membership change, a queued chunk could not be partitioned again
    for the new ring

`exchange partition error (dropping the batch)` <small>warn</small>
:   a batch could not be partitioned, such as one holding a row over the peer
    frame limit; `rows` is how many rows were dropped

`auto-rebalance refused; not retrying until the voter count changes` <small>error</small>
:   a re-shard would push an accumulator shard to the 1 MiB checkpoint cap

`auto-rebalance failed; retrying with backoff` <small>warn</small>
:   the leader could not commit the rebalance, logged on the first failure only

`batch poisoned after consecutive releases` <small>error</small>
:   a registered batch was claimed and released 8 times in a row, because it
    would not decode or its state could not be loaded or saved; it is no longer
    claimed

`poison_batch failed; the batch stays claimable` <small>error</small>
:   the poisoning itself did not commit, so the batch is claimed again

`undelivered rows at shutdown; sources not finished` <small>error</small>
:   the drain budget ran out; `outbox_rows`, `inbox_rows` and `in_memory_rows`
    say where the rows were

`node N was removed from cluster membership; draining and stopping` <small>warn</small>
:   this node left the cluster and is stopping

## Runbooks

### One node crashed permanently

1. On a surviving node, remove it from membership:
   `saci-service cluster leave --node-id 3 --url http://10.0.0.1:8080`.
2. On the replacement machine, write a config with a new `node.id`, because a
   removed id is never reused, `bootstrap #false`, an empty `data_dir`,
   `cluster.listen_addr` set to its routable `ip:port`, and a surviving node as
   a seed `peer`.
3. Start the replacement. It joins as a learner, the leader replicates the
   state into it, and it is promoted to voter.

### Quorum is lost

With a majority of the voters gone, nothing commits: `leave` answers `503`, and
no claim, checkpoint or membership change goes through. There is no
forced-membership command. Bring a failed node back with its data directory
intact, so it rejoins as the member it was. If no majority can come back,
bootstrap a new cluster from empty data directories and register the input
again.

### The leader is degraded

There is no leadership transfer command. If the leader is unreachable, the
remaining nodes elect a new one automatically once a follower's randomised
election timeout expires, between 1.5 and 3 seconds at the defaults. Restart
the degraded node to trigger a clean election.

### The cluster partitioned

The majority side keeps its leader, or elects one, and keeps claiming ranges.
On the minority side every claim, checkpoint and ack fails after 30 seconds,
in-flight leases expire, and `saci_raft_leader_id` reports `-1`. A node that
restarts into a minority partition does start, settles as a follower, and then
reports the same `-1`.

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

## Every key

### node

| Key | Type | Default | What it does |
|---|---|---|---|
| `id` | integer | required | this node's id, stable across restarts; it must be in the peer list, or `listen_addr` must be set |
| `name` | string | none | display name on the dashboard and in `/status` |
| `data_dir` | string | required | where this node keeps its four files; must not be empty |

### mode and the cluster block

| Key | Type | Default | What it does |
|---|---|---|---|
| `mode` | string | `"standalone"` | `"cluster"` selects the distributed runner and requires the `cluster` block; `"standalone"` takes `run` and refuses a `cluster` block |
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
| `cluster mode requires at least one peer` | Declare at least one seed or static `peer` node. |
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
| ``workflow 'settle': cluster mode cannot honour wasm node 'settle' window block; cluster-mode windowing lives in the processor's own pipeline (WindowedSystem + WindowAccumulator)`` | Delete the `window` block from the registered-batch node, or make the workflow a DAG with a source. |
| ``source connector 'kafka' never reaches EOF; mode "cluster" runs every workflow continuously and cannot host it`` | Use a source that reaches EOF, or run that workflow in standalone mode. |
| `lease_ttl_ms (1000) must be >= 3 × election_timeout_ms (1000) = 3000` | Raise `lease_ttl_ms`, or lower `election_timeout_ms`. |
| `snapshot_log_interval must be at least 1; a zero interval snapshots on every committed entry` | Set an interval of 1 or more; the default is 10000. |
| `data_dir "/var/lib/saci/data" contains 'raft-log.redb' but no 'bootstrap.lock'. This indicates an unclean shutdown before bootstrap completed. Restore from backup or delete the data directory to reinitialise.` | Restore the directory from a backup, or empty it and bootstrap again. |
| `data_dir "/var/lib/saci/data" belongs to a node that was removed from the cluster; node ids are never reused: delete the data directory and start the node with a new node.id` | Empty the directory and give the node a new `node.id`, then start it to join again. |
| `node-id file contains 2 but config has node.id=1. Data directory belongs to a different node. Use the correct data_dir or update node.id.` | Point `data_dir` at this node's own directory, or correct `node.id`. |
| `node.data_dir must not be empty` | Set `data_dir`; a cluster node writes there. |

A `mode "cluster"` config in a binary built without the cluster feature fails at
startup, naming the flag to rebuild with. If coordination does not settle within
30 seconds, `serve` exits 1.

## Next

- [Logs, metrics and traces](@/service/operate/observability.md) is the gauge
  set every runbook above reads.
- [When it refuses to start, and when it fails](@/service/operate/troubleshooting.md)
  covers the refusals a standalone config can hit as well.
