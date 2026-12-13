+++
title = "File"
description = "Local files, multi-file globs, live directory watches, transparent compression, Hive partitioning, file rotation, and Delta Lake or Apache Iceberg tables."
template = "subpage.html"
weight = 1
aliases = ["/connectors/file/"]
[[extra.facts]]
label = "Direction"
value = "Source and sink"
[[extra.facts]]
label = "Format"
value = "Required on both halves (table_format and ndjson can infer source schemas)"
[[extra.facts]]
label = "Run modes"
value = "Any, or stream when watch is active without stop_at_end=#true"
[[extra.facts]]
label = "In the server build"
value = "yes"
+++
A workflow reads `orders.csv` off the disk, hands the rows to a processor, and writes the result
to a second file.

<div class="dgm animate-in">
    <div class="dgm-scroll"><svg viewBox="0 0 660 124" role="img" aria-labelledby="fl-t fl-d">
        <title id="fl-t">A file read into a workflow and written back out to a second file</title>
        <desc id="fl-d">orders.csv on the left feeds a source node named orders_in. That source hands rows to a WebAssembly processor, drawn as a boundary box. The processor hands its rows to a sink node named orders_out, which writes out.csv on the right. The two file boxes and the two nodes are data plane; the processor is the sandbox boundary.</desc>
        <g class="anim anim-1">
            <rect class="blk blk-data" x="0" y="36" width="104" height="52" rx="8"/>
            <rect class="hd hd-data" x="0" y="36" width="104" height="18" rx="8"/>
            <rect class="hd hd-data" x="0" y="48" width="104" height="6"/>
            <text class="t-lbl" x="10" y="50">orders.csv</text>
            <text class="t-sm" x="10" y="74">on disk</text>
            <path class="arw arw-data" d="M104 62 H135" marker-end="url(#fl-a)"/>
        </g>
        <g class="anim anim-2">
            <rect class="blk blk-data" x="139" y="36" width="104" height="52" rx="8"/>
            <rect class="hd hd-data" x="139" y="36" width="104" height="18" rx="8"/>
            <rect class="hd hd-data" x="139" y="48" width="104" height="6"/>
            <text class="t-lbl" x="149" y="50">source</text>
            <text class="t-sm" x="149" y="74">orders_in</text>
            <path class="arw arw-data" d="M243 62 H274" marker-end="url(#fl-a)"/>
            <rect class="blk blk-bnd" x="278" y="36" width="104" height="52" rx="8"/>
            <rect class="hd hd-bnd" x="278" y="36" width="104" height="18" rx="8"/>
            <rect class="hd hd-bnd" x="278" y="48" width="104" height="6"/>
            <text class="t-lbl" x="288" y="50">wasm</text>
            <text class="t-sm t-bnd" x="288" y="74">a processor</text>
            <path class="arw arw-data" d="M382 62 H413" marker-end="url(#fl-a)"/>
        </g>
        <g class="anim anim-3">
            <rect class="blk blk-data" x="417" y="36" width="104" height="52" rx="8"/>
            <rect class="hd hd-data" x="417" y="36" width="104" height="18" rx="8"/>
            <rect class="hd hd-data" x="417" y="48" width="104" height="6"/>
            <text class="t-lbl" x="427" y="50">sink</text>
            <text class="t-sm" x="427" y="74">orders_out</text>
            <path class="arw arw-data" d="M521 62 H552" marker-end="url(#fl-a)"/>
            <rect class="blk blk-data" x="556" y="36" width="104" height="52" rx="8"/>
            <rect class="hd hd-data" x="556" y="36" width="104" height="18" rx="8"/>
            <rect class="hd hd-data" x="556" y="48" width="104" height="6"/>
            <text class="t-lbl" x="566" y="50">out.csv</text>
            <text class="t-sm" x="566" y="74">appended</text>
        </g>
        <defs>
            <marker id="fl-a" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M0 0 L8 4 L0 8 z" fill="var(--data-ink)"/>
            </marker>
        </defs>
    </svg>
    </div>
    <div class="dgm-key">
        <span class="k-data"><i></i> files and nodes</span>
        <span class="k-boundary"><i></i> the processor</span>
    </div>
</div>

## What you need

- No external service. Both halves work on local paths.
- A parent directory that already exists for the sink's `path`. The output file is opened while the
  config is built, `validate` included, so a missing directory fails before the pipeline runs.
- The file this workflow reads. `examples/configs/fixtures/orders.csv` is the one the example config
  below uses.
- The processor component the config names, at `pipelines/orders.wasm`, for the `serve` step.
  [Build your own processor](@/service/processors/build/_index.md) is where that comes from.
  `validate --connectors-only` below runs without it.

## 1. Declare the format

A file carries bytes, so the node names a declared `codec` node, and that node's `format`
names the byte format. Nothing is inferred from the extension.

<div class="code">
<div class="code-cap"><span>KDL</span><em>one declared codec serves both halves</em></div>

```kdl
codec "orders_csv" format="csv" {
    config has_headers=#true
}
```

</div>

Pick from [csv](@/service/formats/csv.md), [ndjson](@/service/formats/ndjson.md),
[parquet](@/service/formats/parquet.md), [avro](@/service/formats/avro.md) and
[arrow-ipc](@/service/formats/arrow-ipc.md). The format also decides what the source's
`field` lines mean: csv requires them, ndjson infers without them, and the other three read the
file's own schema when it is absent and project onto it when it is declared.

## 2. Read from a file: the source node

<div class="code">
<div class="code-cap"><span>KDL</span><em>path is the only key the transport itself needs</em></div>

```kdl
source "orders_in" connector="file" component="Order" codec="orders_csv" {
    config path="/data/orders.csv" {
        field "id" type="int64" nullable=#false
        field "amount" type="float64"
        field "status" type="utf8"
    }
}
```

</div>

`path` is the file to read. `component` names the row type the rows land in, and `codec`
names the node declared in step 1. The source reads the file in batches, so a file larger than
memory still runs.

## 3. Write to a file: the sink node

<div class="code">
<div class="code-cap"><span>KDL</span><em>truncate replaces the file instead of appending to it</em></div>

```kdl
sink "orders_out" connector="file" component="Order" codec="orders_csv" {
    config path="/data/orders-out.csv" {
        truncate #true

        field "id" type="int64" nullable=#false
        field "amount" type="float64"
        field "status" type="utf8"
    }
}
```

</div>

A sink always declares `field` lines, whatever the format, because that is the schema the rows are
written with. `truncate #true` empties the file when the config is built; the default keeps whatever
is already in it and adds rows after.

## 4. Globs, compression, and live directory watching

Set `glob` on a source to walk every matching file under `path`, `compression` (`"auto"`, `"gzip"`,
`"zstd"`, or `"br"`) to transparently compress or decompress files on the fly, and `watch` to tail
a directory continuously under `run "stream"` (with processed file cursors persisted in `state_path`):

```kdl,name=Watch a compressed directory of arriving NDJSON files
source "events_in" connector="file" component="Event" codec="events_json" {
    config path="/data/incoming" glob="**/*.ndjson.zst" compression="auto" {
        watch poll_interval_ms=500 settle_ms=200 state_path="/var/lib/saci/watch.json"
        field "id" type="int64" nullable=#false
        field "ts" type="int64" nullable=#false
    }
}
```

Without `glob`, `path` may hold the pattern itself: `path="/data/incoming/*.csv"` reads every
`.csv` file in `/data/incoming`. The directory part before the first segment with a `*`, `?` or `[`
is the root, and the rest is matched like a `glob`. A `path` that names an existing file or
directory is read as it is, so a file called `report[1].csv` is not taken for a pattern.

A compressed file may expand to `max_decompressed_bytes` (16 GiB by default). A file that expands
further fails the read, so a compression bomb cannot fill the disk.

## 5. Hive partitioning and file rotation

Set `hive_partitioning #true` and `partition_filter` on a source to decode `col=val` directory
segments and skip non-matching partitions before reading a byte. On a sink, combine `partition_by`
with `rotate` to emit partitioned, size- and time-bounded output files:

```kdl,name=Write Hive-partitioned Parquet files with row and byte rotation
sink "orders_part" connector="file" component="Order" codec="orders_parquet" {
    config path="/data/orders_partitioned" compression="zstd" partition_by="dt" include_partition_columns=#false {
        rotate max_rows=100000 max_bytes=134217728 max_age_ms=60000 prefix="part" suffix=".parquet.zst"
        field "id" type="int64" nullable=#false
        field "dt" type="utf8" nullable=#false
        field "amount" type="float64" nullable=#false
    }
}
```

A partitioned or table sink flushes a part when it reaches a `rotate` threshold. With no `rotate`
block it uses `max_rows 100000`, `max_bytes 134217728`, `max_age_ms 60000` and `prefix "part"`. A
Hive directory name escapes the characters a path cannot hold, so a value such as `a/b` stays one
directory. A directory scan skips `_delta_log`, any name that starts with `.`, and any name that
starts with `_` and holds no `=`.

`compression` on a single file replaces the file when the sink finishes, so it needs
`truncate #true`. With `partition_by` or `rotate` the sink appends parts instead. A partition value
compared with a number or a timestamp in `partition_filter` is parsed as that type, and a value that
does not parse fails the read.

## 6. Delta Lake and Apache Iceberg tables

Add a `table_format` block to read or write a transactional table directly on disk: Delta Lake
(`kind="delta"`) or Apache Iceberg v2 (`kind="iceberg"`). Both hold Parquet data files, so the
node's codec must be `parquet`, and an outer `compression` is refused. Parquet's own `compression`
option compresses inside the file. Sources support `partition_filter` data skipping and
point-in-time reads (`version` or `timestamp_as_of`). Sinks support `write_mode` (`"append"`,
`"overwrite"`, or key-based `"merge"`), `schema_evolution`, and small-file compaction:

```kdl,name=Merge upserts into a partitioned Delta Lake table and compact small files
sink "orders_delta" connector="file" component="Order" codec="orders_parquet" {
    config path="/data/orders_delta" partition_by="dt" include_partition_columns=#false {
        table_format {
            kind "delta"
            write_mode "merge"
            merge_keys "dt" "id"
            schema_evolution #true
            compact_min_files 8
            max_commit_retries 5
        }
        field "id" type="int64" nullable=#false
        field "dt" type="utf8" nullable=#false
        field "amount" type="float64" nullable=#false
    }
}
```

See `examples/configs/lakehouse_delta.kdl` for a complete end-to-end Delta Lake configuration.

`overwrite` replaces the files of the partitions it writes, or every file of an unpartitioned table.
`compact_min_files` compacts a partition that holds that many files smaller than
`compact_target_bytes`, packing them into files of up to that size. A compaction or checkpoint that
fails never fails the commit that triggered it. `max_commit_retries` is the number of retries after
the first attempt when another writer takes the version: `0` tries once.

A table sink commits once, when it finishes; `merge` holds every incoming row in memory until then.
A merge matches an incoming row only against the rows of its own partition, so `merge_keys` must
name every `partition_by` column, and every key must be a declared `field`. To delete, declare a
string `__op` field: a row whose `__op` is `D` or `DELETE`, in any case, deletes the rows with its
key. `__op` is a column like any other, so the table stores it.

### Delta Lake

A Delta sink writes commits that follow the protocol: percent-encoded `add` paths, `stats`, a
`commitInfo`, and a classic checkpoint every tenth commit (`delta.checkpointInterval` changes the
interval). A source replays the newest complete checkpoint, classic or multi-part, and the commits
after it. It reads deletion vectors and column mapping by name or id, so it returns logical column
names without the deleted rows. `version` is the commit number. `timestamp_as_of` uses the commit
files' modification times, or the in-commit timestamps of a table that enables them.

A source reads reader versions 1 to 3 with the features `columnMapping`, `deletionVectors`,
`timestampNtz` and `vacuumProtocolCheck`. A sink writes writer versions 1 and 2, or 7 with
`appendOnly`, `invariants`, `timestampNtz`, `deletionVectors` and `vacuumProtocolCheck`. saci
refuses everything else by name:

- a reader version above 3, any other reader feature, and a `v2Checkpoint`
- a log that starts after version 0 with no checkpoint, and a log that skips a version
- an absolute `add.path`, and a deletion vector outside the table root
- a write to a table with column mapping, to writer versions 3 to 6, or with any other writer feature
- a write to a column that carries `delta.invariants`, `delta.generationExpression` or
  `delta.identity.*`, and a write to a table with `delta.enableChangeDataFeed=true`
- an overwrite or merge on a table with `delta.appendOnly=true`; compaction stays allowed
- an Arrow type with no Delta equivalent, and a partition column that is not a string, an integer, a
  boolean or a date

### Apache Iceberg

An Iceberg table is a file-system table in the layout of Iceberg's `HadoopTables`:
`<root>/metadata/v<N>.metadata.json` with a `version-hint.text`, Avro manifests and manifest lists,
and Parquet data files. PyIceberg and DuckDB read what saci writes. A commit is a create-if-absent
write of the next `v<N>.metadata.json`, and saci changes only the metadata keys it owns, so what
another engine wrote (`refs`, `statistics`) survives.

`version` is an Iceberg snapshot id such as `3055729675574597004`. `timestamp_as_of` picks the last
snapshot committed at or before that time. A source applies position deletes. The metadata file
lists every snapshot, because saci never expires one, and keeps the last 100 `metadata-log` entries.

saci refuses by name:

- a `format-version` other than 2, on read and on write
- equality delete files (merge-on-read), and data files that are not Parquet
- a write to a table whose current metadata file is not `v<N>.metadata.json`, which means a
  catalog manages it; such a table still reads
- a `partition_by` that differs from the table's partition spec, because saci never evolves a spec,
  and a partition column that is not a boolean, int, long, string, date, timestamp, timestamptz or
  decimal
- `include_partition_columns #false` on a sink, because the spec puts every column in the data file
- an Arrow type outside boolean, `int32`, `int64`, `float32`, `float64`, `decimal128`, `date32`,
  `time64` in microseconds, a timestamp in microseconds with no zone or `UTC`, `utf8`, `binary`,
  fixed-size binary, list and struct
- a sink column that is nullable over a table column that is required

## 7. Validate and run

`examples/configs/standalone.kdl` is this pair over
`examples/configs/fixtures/orders.csv`. `--connectors-only` checks both nodes and skips the
processor module the config names.

Runs the same on Linux, macOS and Windows (PowerShell):

<div class="code">
<div class="code-cap"><span>Shell</span><em>the source, the sink and the codec, all built for real</em></div>

```text
saci-service validate --config examples/configs/standalone.kdl --connectors-only
```

</div>

```text
OK: config is structurally valid
OK: every source, sink and codec built
  workflow: orders (sources: 1, sinks: 1)
OK: all declared types resolved in built-in registry
```

Then run it. The config sets `run "once"`, so the process reads the file once and
exits:

Runs the same on Linux, macOS and Windows (PowerShell):

<div class="code">
<div class="code-cap"><span>Shell</span><em>writes /tmp/saci-standalone-orders-out.csv</em></div>

```text
saci-service serve --config examples/configs/standalone.kdl
```

</div>

The output file holds one row per input row, as the processor left them.

## How it delivers

The source reads to the end of the file (or matching glob/table files) and reports EOF, so every
run mode can drive it unless `watch` is active without `stop_at_end=#true` (which tails a
directory continuously under `run "stream"`). Without `glob` or `watch`, the file is opened once
and never reopened, so later passes of an `interval` or `continuous` run mode admit no rows.

The sink appends by default. A format that terminates its output does not survive that: `parquet`,
`avro` and `arrow-ipc` each close with a footer or an end-of-stream marker, so a second run's bytes
appended to the same file do not read back. Those configs want `truncate #true` or a fresh path.
`ndjson`, and `csv` without headers, append cleanly.

Every batch is synced to disk as it lands, so a `csv` or `ndjson` file holds every batch the sink
returned on. A footer format writes its footer when the run finishes, so a process killed before
that leaves a `parquet`, `avro` or `arrow-ipc` file that does not read back.

The output file is opened when the config is built, `validate` included. That is where a missing
parent directory or a read-only path surfaces, rather than on the first batch. It also means
`truncate #true` empties the file during `validate`, not only during `serve`.

A batch that fails is taken back out of the file, so a retry writes it once. The sink records the
file's length before each batch, flushes and syncs after it, and when the write, the flush or the
sync fails it cuts the file back to that length, removing a whole batch that was written but not
synced and any half-written record. A call dropped part way (a cancelled run) is undone the same
way by the next call. What happens next depends on the format:

| State when the batch fails | What the sink does |
|---|---|
| No batch has landed yet, any format | cuts the file back to where the batch started and opens a fresh writer, so the header, schema message or footer state is written once. No built-in format writes its header or magic number before the first batch, which is what makes this safe; a writer that did would be refused like the last row |
| Earlier batches landed, `ndjson` or `csv` without headers | cuts back to the last whole batch and carries on |
| Earlier batches landed, `csv` with headers, `avro`, `arrow-ipc` or `parquet` | cuts back to the last whole batch, then refuses every later `write_batch` and `finish` with an error saying the batch cannot be retried |

The last row is a refusal rather than a retry because a new writer would repeat the header or the
stream preamble, and the old one still holds the failed batch in its state. The file stays a valid
prefix. If the cut itself fails, the call returns both errors and the next call tries the cut
again before writing. A `finish` that fails also leaves the sink refusing, as the footer is
incomplete.

The writer's handle stays in append mode, so another process may append to the same file and its
bytes land intact between your batches. The cut-back goes through a second handle opened for
writing without append, because Windows will not shorten a file through an append-only handle. A
cut would also remove bytes another process appended after the sink's own, so the sink counts the
bytes it wrote and cuts only when the file is exactly as long as that count says. Otherwise it
leaves the file alone, returns the batch's error, and refuses every later call with an error
naming the other writer.

## Every key

Source:

| Key | Type | Default | What it does |
|---|---|---|---|
| `path` | string | required | file path or base directory, or a glob pattern when no `glob` is set and nothing exists at that path |
| `glob` | string | none | glob pattern relative to `path` (e.g. `"**/*.parquet"`) |
| `compression` | string | `"none"` | `"none"`, `"auto"`, `"gzip"`, `"zstd"`, or `"br"` |
| `hive_partitioning` | bool | `#false` | parse `col=val` directory segments into columns |
| `partition_filter` | string | none | SQL predicate over partition columns or table stats |
| `watch` | block | none | `poll_interval_ms`, `settle_ms`, `state_path`, `stop_at_end` for directory tailing |
| `table_format` | block | none | `kind="delta"\|"iceberg"`, optional `version` (a Delta commit number or an Iceberg snapshot id) or `timestamp_as_of` in Unix milliseconds (mutually exclusive), `schema_evolution` |
| `max_decompressed_bytes` | integer | `17179869184` | the most one decompressed file may expand to; at least 1 |
| `field` | lines | the format decides | the declared column list handed to the format |

Sink:

| Key | Type | Default | What it does |
|---|---|---|---|
| `path` | string | required | file path or table/partition root directory |
| `truncate` | bool | `#false` | replace a single file on build instead of appending to it; a compressed single file needs it |
| `compression` | string | `"none"` | `"none"`, `"auto"`, `"gzip"`, `"zstd"`, or `"br"` |
| `partition_by` | strings | empty | Hive partition columns (`col=val/...`) |
| `include_partition_columns` | bool | `#true` | keep partition columns inside written files |
| `rotate` | block | none | `max_rows` (`100000`), `max_bytes` (`134217728`), `max_age_ms` (`60000`), `prefix` (`"part"`), `suffix`; `0` disables a threshold. A partitioned or table sink without the block uses the defaults |
| `table_format` | block | none | `kind="delta"\|"iceberg"`<br>`write_mode="append"\|"overwrite"\|"merge"`, `merge_keys`, `schema_evolution`<br>`compact_min_files` (`>= 2`), `compact_target_bytes` (`134217728`)<br>`max_commit_retries` (`10`, optimistic-commit retries on a version conflict) |
| `field` | lines | required | the schema the rows are written with |

An unrecognised key inside `config` is a configuration error naming the key, so a misspelled
`truncate` is refused rather than defaulted. `field` lines sit beside these keys.

## When it refuses to start

| Message | What to change |
|---|---|
| ``FileSource config: missing field `path` `` | add `path="..."` to the source's `config` |
| ``FileSink config: missing field `path` `` | add `path="..."` to the sink's `config` |
| ``FileSource config: unknown field `{key}`, expected ...`` | fix the key's spelling, or drop it |
| ``FileSink config: unknown field `{key}`, expected ...`` | the same, for the sink |
| `FileSource moves bytes and needs a 'codec' key naming a declared codec` | add `codec="<id>"` to the node, naming a declared `codec` |
| `FileSource: cannot open {path:?}: {e}` | point `path` at a file that exists and is readable |
| `FileSink: cannot create {path:?}: {e}` | create the parent directory, or fix the permissions, for a `truncate #true` sink |
| `FileSink: cannot open {path:?} for append: {e}` | the same, for the default appending sink |
| `FileSink config requires at least one 'field' entry` | declare `field` lines in the sink's `config` |
| `FileSink: compression on a single file replaces it when the sink finishes; set truncate=#true, or use partition_by or rotate to append` | set `truncate #true`, or add `partition_by` or `rotate` |
| `FileSink: table_format kind="delta" writes Parquet data files; format "csv" is not supported (use format="parquet")` | declare the sink's codec with `format="parquet"` |
| `FileSink: table_format kind="delta" data files are plain Parquet; remove 'compression'` | drop the sink's `compression`, and set Parquet's own `compression` on the codec |
| `FileSink: table_format write_mode="merge" requires non-empty 'merge_keys'` | name the key columns in `merge_keys` |
| `FileSink: table_format: merge_keys column '{key}' is not in the sink schema` | declare a `field` for the key, or fix its spelling |
| `FileSink: table_format: write_mode "merge" needs every partition_by column in merge_keys; '{column}' is missing` | add the column to `merge_keys` |
| `FileSource: table_format kind="delta" data files are plain Parquet; remove 'compression'` | drop the source's `compression` |

## Next

- [csv](@/service/formats/csv.md), the format this page declares.
- [Sources and sinks](@/service/connectors/_index.md), the other connectors.
