+++
title = "Declarative operators"
description = "Run SQL, filters, projections, joins, unnest, group_by, windowing, branching, sort, top_n, and deduplicate natively inside a saci-service KDL workflow without external artifacts."
template = "page.html"
weight = 1
+++

# Declarative operators

An `operator` node runs relational, analytical, and stream-processing transforms directly on
SACI's columnar Arrow engine inside `saci-service`: no `.wasm` module, shared library, or compiler
toolchain required.

<div class="dgm animate-in">
    <div class="dgm-scroll"><svg viewBox="0 0 660 226" role="img" aria-labelledby="op-title op-desc">
        <title id="op-title">Declarative operator nodes execute native Arrow pipelines between sources and sinks</title>
        <desc id="op-desc">
            Left: two sources, orders_in and customers_in, deliver typed RecordBatches over component edges.
            Top: inline config supplies parameters such as where, select, query, or on.
            Center: an operator node runs inside a native PipelineRuntime, optionally keeping cross-batch state
            in memory for stateful operators. Right: the transformed component reaches the sink.
        </desc>
        <g class="anim anim-1">
            <rect class="blk blk-data" x="0" y="44" width="150" height="52" rx="8"/>
            <rect class="hd hd-data" x="0" y="44" width="150" height="20" rx="8"/>
            <rect class="hd hd-data" x="0" y="56" width="150" height="8"/>
            <text class="t-lbl" x="12" y="59">orders_in</text>
            <text class="t-sm" x="12" y="81">component Orders</text>
            <rect class="blk blk-data" x="0" y="112" width="150" height="52" rx="8"/>
            <rect class="hd hd-data" x="0" y="112" width="150" height="20" rx="8"/>
            <rect class="hd hd-data" x="0" y="124" width="150" height="8"/>
            <text class="t-lbl" x="12" y="127">customers_in</text>
            <text class="t-sm" x="12" y="149">component Customers</text>
        </g>
        <g class="anim anim-2">
            <path class="arw arw-data" d="M150 70 C177 70 177 94 205 94" marker-end="url(#op-d)"/>
            <path class="arw arw-data" d="M150 138 C177 138 177 114 205 114" marker-end="url(#op-d)"/>
            <rect class="blk blk-bnd" x="205" y="64" width="220" height="80" rx="8"/>
            <rect class="hd hd-bnd" x="205" y="64" width="220" height="20" rx="8"/>
            <rect class="hd hd-bnd" x="205" y="76" width="220" height="8"/>
            <text class="t-lbl t-bnd" x="217" y="79">operator &quot;enrich&quot;</text>
            <text class="t-sm" x="217" y="104">kind=&quot;sql&quot; | &quot;join&quot; | ...</text>
            <text class="t-sm" x="217" y="124">native Arrow PipelineRuntime</text>
        </g>
        <g class="anim anim-3">
            <rect class="blk blk-ctl" x="205" y="0" width="220" height="36" rx="8"/>
            <text class="t-lbl" x="217" y="23">config</text>
            <text class="t-sm t-ctl t-end" x="413" y="23">where / query / on</text>
            <path class="arw arw-ctl" d="M315 36 V64" marker-end="url(#op-c)"/>
            <path class="arw arw-data" d="M425 104 H500" marker-end="url(#op-d)"/>
            <rect class="blk blk-data" x="500" y="76" width="160" height="56" rx="8"/>
            <rect class="hd hd-data" x="500" y="76" width="160" height="20" rx="8"/>
            <rect class="hd hd-data" x="500" y="88" width="160" height="8"/>
            <text class="t-lbl" x="512" y="91">summary_out</text>
            <text class="t-sm" x="512" y="114">sink (into component)</text>
        </g>
        <g class="anim anim-4">
            <path class="arw arw-bnd" d="M380 144 V182 H250 V144" marker-end="url(#op-b)"/>
            <text class="t-sm t-bnd t-mid" x="315" y="200">stateful operators retain buffer / seen keys across batches</text>
        </g>
        <defs>
            <marker id="op-d" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M0 0 L8 4 L0 8 z" fill="var(--data-ink)"/>
            </marker>
            <marker id="op-c" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M0 0 L8 4 L0 8 z" fill="var(--control-ink)"/>
            </marker>
            <marker id="op-b" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M0 0 L8 4 L0 8 z" fill="var(--boundary-ink)"/>
            </marker>
        </defs>
    </svg></div>
    <div class="dgm-key">
        <span class="k-data"><i></i> component RecordBatches along links</span>
        <span class="k-boundary"><i></i> declarative operator runtime &amp; cross-batch state</span>
        <span class="k-control"><i></i> inline KDL operator configuration</span>
    </div>
</div>

## Chaining operators in KDL

Every `operator` node behaves as a workflow processor in `link` graphs. Unary operators default to
modifying `component` in place, or write to a new component when `into` is set.

```kdl,name=Chaining filter project group_by and top_n in KDL
workflow "order_analytics" {
    codec "ndjson" format="ndjson"

    source "in" connector="file" component="Orders" codec="ndjson" {
        config path="orders.ndjson" {
            field "id" type="int64" nullable=#false
            field "region" type="utf8" nullable=#false
            field "qty" type="int64" nullable=#false
            field "price" type="float64" nullable=#false
        }
    }

    operator "high_value" kind="filter" component="Orders" {
        config where="qty * price >= 100.0"
    }

    operator "revenue" kind="project" component="Orders" into="Lines" {
        config {
            select "region"
            select "qty * price AS revenue"
        }
    }

    operator "by_region" kind="group_by" component="Lines" into="Summary" {
        config keys="region" {
            aggregates "sum(revenue) AS total_revenue"
            aggregates "count(*) AS order_count"
        }
    }

    operator "ranked" kind="top_n" component="Summary" {
        config order_by="total_revenue DESC" limit=10
    }

    sink "out" connector="file" component="Summary" codec="ndjson" {
        config path="summary.ndjson" {
            field "region" type="utf8" nullable=#true
            field "total_revenue" type="float64" nullable=#true
            field "order_count" type="int64" nullable=#false
        }
    }

    link from="in" to="high_value"
    link from="high_value" to="revenue"
    link from="revenue" to="by_region"
    link from="by_region" to="ranked"
    link from="ranked" to="out"
}
```

## SQL, joins, and stateful deduplication

An `sql` operator reads one or more upstream components by name, executes filters, multi-way joins,
aggregations, expressions, ordering, and limits, and writes its result to `into` (or updates
`component` in place when `into` is omitted).

In cluster mode each voter runs `group_by`, `join`, `interval_join`, `lookup_join`, `deduplicate`,
`sort` and `top_n` over only the rows it holds, so a result is per voter. To get one result per
key, put a `partition_by` hash link or an `exchange` operator with `mode "hash"` on those keys in
front of the node; see
[Windows and state across a membership change](@/service/operate/cluster.md#windows-and-state-across-a-membership-change).

### SQL across one or more components

```kdl,name=SQL join with CASE COALESCE HAVING and ORDER BY
workflow "tier_summary" {
    codec "ndjson" format="ndjson"

    source "orders_in" connector="file" component="Orders" codec="ndjson" {
        config path="orders.ndjson"
    }
    source "customers_in" connector="file" component="Customers" codec="ndjson" {
        config path="customers.ndjson"
    }

    operator "enrich_and_sum" kind="sql" into="TierSummary" {
        config query="""
            SELECT c.tier,
                   COALESCE(SUM(o.amount), 0.0) AS total,
                   COUNT(DISTINCT o.order_id) AS orders,
                   CASE WHEN COUNT(*) > 10 THEN 'high' ELSE 'normal' END AS volume
            FROM Orders o
            JOIN Customers c ON o.cust_id = c.id
            WHERE o.amount >= 25.0
            GROUP BY c.tier
            HAVING SUM(o.amount) BETWEEN 100.0 AND 100000.0
            ORDER BY total DESC
            LIMIT 20
        """
    }

    sink "out" connector="file" component="TierSummary" codec="ndjson" {
        config path="tier_summary.ndjson" {
            field "tier" type="utf8" nullable=#true
            field "total" type="float64" nullable=#true
            field "orders" type="int64" nullable=#true
            field "volume" type="utf8" nullable=#true
        }
    }

    link from="orders_in" to="enrich_and_sum"
    link from="customers_in" to="enrich_and_sum"
    link from="enrich_and_sum" to="out"
}
```

### Expression and SQL semantics

One expression grammar serves `filter`, `project`, `route`, a quality `check`, a `partition_filter` and `sql`. The rules below hold for all of them.

- A literal adapts to the other operand. `x + 5` on an `int32` column is `int32`, and `price > 100` on a decimal column compares exactly.
- A text literal is parsed as the other operand's type. `amount > '100'` compares numbers, and `ts <= '2024-01-01 12:00:00'` compares timestamps. A literal that does not parse, or that would lose digits (a time part on a date, more fractional-second digits than the timestamp unit holds), is a configuration error that names the literal. It fails at build time, before any row arrives.
- Two columns of different types meet at one common type. Integers of one signedness meet at the wider one. A signed and an unsigned integer meet at `int64`, or at `decimal(20,0)` when the unsigned one is `uint64`. An integer meets a float at `float32` only when the float is `float32` and the integer has 16 bits or fewer, and at `float64` otherwise. A float meets a decimal at `float64`. A decimal meets a decimal or an integer at the smallest decimal that holds both, and more than 38 digits is an error. Timestamps and dates meet at the finer unit, in the time zone of the zoned side. A date or timestamp meets an integer at the date or timestamp type.
- A text column against a boolean, number, date or timestamp column is parsed as that type, so `'10.5'` against an integer is an error. Against a decimal, cast the text to `DOUBLE`. Any other pair fails with `cannot compare X with Y`.
- Integer arithmetic is checked: overflow and division by zero are errors.
- `CONCAT(...)` skips `NULL` arguments, and `a || b` is `NULL` when either side is.
- `REGEXP_LIKE(s, pattern, flags)` takes the flags `i`, `c`, `m` and `s`. Any other flag is a configuration error.
- An expression is at most 256 levels tall, and a taller one fails with `expression is nested deeper than 256 levels`. Parentheses, calls and `CASE` nest at most 64 deep, and a deeper one fails with `expression nests parentheses, calls or CASE more than 64 levels deep`.
- Grouping, `DISTINCT`, joins and `COUNT(DISTINCT)` treat `-0.0` as `0.0`; `=` follows Arrow's total order and keeps them apart.
- Aggregates are allowed in `SELECT`, `HAVING` and `ORDER BY` of `sql`, and anywhere else they fail with `aggregate function 'SUM' is not allowed in this expression`.

#### Expression reference

Operators
:   `+ - * / %`, comparisons `= != <> < <= > >=`, `AND`, `OR`, `NOT`, text concatenation `||`, `x [NOT] BETWEEN a AND b`, `x [NOT] IN (...)`, `x IS [NOT] NULL`, `a IS [NOT] DISTINCT FROM b` (a `NULL` equals a `NULL`), `CASE WHEN ... THEN ... [ELSE ...] END`.

Pattern matching
:   `s [NOT] LIKE p` and `s [NOT] ILIKE p` (case-insensitive), where `%` matches any run of characters and `_` one character. There is no escape character, so a pattern cannot match a literal `%` or `_`. Regular expressions: `s ~ re`, `s ~* re` (case-insensitive), `s !~ re`, `s !~* re`, and `REGEXP_LIKE`.

Casts
:   `CAST(x AS type)` or `x::type`. The targets are `BOOL`/`BOOLEAN`, `TINYINT`/`INT8`, `SMALLINT`/`INT16`, `INT`/`INTEGER`/`INT32`, `BIGINT`/`INT64`, `UTINYINT`/`UINT8`, `USMALLINT`/`UINT16`, `UINT`/`UINT32`, `UBIGINT`/`UINT64`, `FLOAT`/`FLOAT32`/`REAL`, `DOUBLE`/`FLOAT64`, `TEXT`/`STRING`/`VARCHAR`/`UTF8`, `DATE`/`DATE32` and `TIMESTAMP`/`TIMESTAMP_MS` (milliseconds, no time zone). `DECIMAL` is not a target.

Identifiers
:   A column name that is not a plain word goes in double quotes or backticks, and a doubled quote inside stands for one: `"a""b"` names the column `a"b`. Text literals use single quotes, with `''` for one quote.

| Scalar function | Result |
|---|---|
| `LOWER(s)`, `UPPER(s)`, `TRIM(s)` | the text with its case changed, or without leading and trailing whitespace |
| `LENGTH(s)`, `CHAR_LENGTH(s)` | the number of characters |
| `SUBSTRING(s, start[, len])`, `SUBSTR(...)` | the characters at 1-based positions `start` to `start + len - 1`; positions before 1 are dropped, so `SUBSTRING('abcdef', 0, 3)` is `'ab'` |
| `CONCAT(a, b, ...)` | the arguments joined, skipping `NULL` ones |
| `REPLACE(s, from, to)` | `s` with every `from` replaced; an empty `from` leaves `s` unchanged |
| `CONTAINS(s, x)`, `STARTS_WITH(s, x)`, `ENDS_WITH(s, x)` | a boolean |
| `REGEXP_LIKE(s, re[, flags])`, `REGEXP_MATCH(...)` | a boolean; `flags` is any of `i`, `c`, `m`, `s` |
| `ABS(x)` | the absolute value, exact for integers and decimals |
| `CEIL(x)`, `CEILING(x)`, `FLOOR(x)`, `ROUND(x[, decimals])`, `SQRT(x)`, `POWER(x, y)`, `POW(x, y)` | a `float64` |
| `COALESCE(a, b, ...)`, `IFNULL(a, b)`, `NVL(a, b)` | the first argument that is not `NULL` |
| `NULLIF(a, b)` | `NULL` when `a = b`, otherwise `a` |
| `EPOCH_MS(ts)` | milliseconds since the Unix epoch, as `int64` |
| `DATE_TRUNC(unit, ts)` | `ts` truncated to a `millisecond`, `second`, `minute`, `hour` or `day` boundary (singular, plural or `ms`, `s`, `min`, `h`, `d`); a timestamp with a time zone truncates in that zone's wall time and keeps the zone |

The SQL aggregates are `COUNT(*)`, `COUNT(x)`, `COUNT(DISTINCT x)`, `SUM`, `MIN`, `MAX`, `AVG`/`MEAN`, `VAR`/`VARIANCE`, `STDDEV`/`STD`, `FIRST`, `LAST`, `LIST_AGG`/`ARRAY_AGG`, `APPROX_PERCENTILE(x, q)` and `STRING_AGG(x[, separator])`. `SUM`, `AVG`, `VAR` and `STDDEV` take integer, float and decimal columns and return `float64`.

In `sql`, every table needs its own alias, and a duplicate output column name is refused. A bare integer in `ORDER BY` or `GROUP BY` is a position in the select list, so `ORDER BY 2 DESC` sorts by the second item. With `DISTINCT`, an `ORDER BY` expression must appear in the select list. An `ON` condition needs at least one equality between the two sides. Every other conjunct is a residual that decides which equal-key pairs match, for every join kind, so an outer join null-extends a row whose pairs all fail it. A query is planned once per set of input schemas.

Each stateful operator node (`deduplicate`, `interval_join`, `lookup_join`, `window`, `quality` with `stateful`) keeps its own state, keyed by the node id, so two operators on one component never share it. A runtime injected with `ServiceBuilder::runtime` keeps the bytes path for its state.

### Batch relational joins (`join`)

Use `kind="join"` for in-batch equi-joins (`inner`, `left`, `right`, `full`, `semi`, `anti`). Key pairs accept `"left_col=right_col"`, matching column names like `"id"`, or an array of keys for composite joins:

```kdl,name=In-batch left join with collision prefix
operator "attach_customer" kind="join" left="Orders" right="Customers" into="EnrichedOrders" {
    config on="cust_id=id" join_type="left" right_prefix="cust_"
}
```

### Event-time interval joins (`interval_join`)

`interval_join` correlates two event streams where `right_ts` lies within `[left_ts + lower_bound_ms, left_ts + upper_bound_ms]`. Buffered rows remain in memory (or in `store "redb"` when `batch_resume #true` is set) until the watermark advances past their horizon, bounded optionally by `max_buffered_rows`:

```kdl,name=Bounded stream-stream interval join in continuous mode
workflow "match_payments" {
    run "stream"
    codec "ndjson" format="ndjson"

    source "orders_in" connector="kafka" component="Orders" codec="ndjson" {
        config brokers="localhost:9092" topic="orders" {
            field "order_id" type="utf8" nullable=#false
            field "created_at" type="int64" nullable=#false
        }
    }
    source "payments_in" connector="kafka" component="Payments" codec="ndjson" {
        config brokers="localhost:9092" topic="payments" {
            field "order_id" type="utf8" nullable=#false
            field "paid_at" type="int64" nullable=#false
        }
    }

    operator "order_payments" kind="interval_join" left="Orders" right="Payments" into="MatchedOrders" {
        config on="order_id" \
               left_time_field="created_at" \
               right_time_field="paid_at" \
               lower_bound_ms=0 \
               upper_bound_ms=300000 \
               allowed_lateness_ms=5000 \
               max_buffered_rows=10000
    }

    sink "matched_out" connector="file" component="MatchedOrders" codec="ndjson" {
        config path="matched.ndjson" {
            field "order_id" type="utf8" nullable=#false
            field "created_at" type="int64" nullable=#false
            field "right_order_id" type="utf8" nullable=#false
            field "paid_at" type="int64" nullable=#false
        }
    }

    link from="orders_in" to="order_payments"
    link from="payments_in" to="order_payments"
    link from="order_payments" to="matched_out"
}
```

### Dimension table enrichment (`lookup_join`)

`lookup_join` upserts batches arriving on `right` into a keyed dimension table and joins every `left` batch against the latest snapshot (`inner` or `left`):

```kdl,name=Stateful dimension lookup join
workflow "enrich_orders" {
    run "stream"
    codec "ndjson" format="ndjson"

    source "orders_in" connector="nats" component="Orders" codec="ndjson" {
        config {
            connection { servers "nats://localhost:4222"; }
            mode kind="core" subject="orders.created"
            field "order_id" type="int64" nullable=#false
            field "customer_id" type="int64" nullable=#false
        }
    }
    source "dim_in" connector="nats" component="CustomerDim" codec="ndjson" {
        config {
            connection { servers "nats://localhost:4222"; }
            mode kind="core" subject="customers.updates"
            field "id" type="int64" nullable=#false
            field "tier" type="utf8" nullable=#true
        }
    }

    operator "enrich" kind="lookup_join" left="Orders" right="CustomerDim" into="EnrichedOrders" {
        config on="customer_id=id" join_type="left" right_prefix="cust_"
    }

    sink "out" connector="file" component="EnrichedOrders" codec="ndjson" {
        config path="enriched.ndjson" {
            field "order_id" type="int64" nullable=#false
            field "customer_id" type="int64" nullable=#false
            field "id" type="int64" nullable=#true
            field "tier" type="utf8" nullable=#true
        }
    }

    link from="orders_in" to="enrich"
    link from="dim_in" to="enrich"
    link from="enrich" to="out"
}
```

### Stateful deduplication and list unnesting (`deduplicate` and `unnest`)

`deduplicate` drops duplicate keys within a batch and across passes (`keep="first"` or `"last"`), optionally expiring old keys via `time_field` and `ttl_ms` (`ttl_ms` needs `time_field`) or bounding state size via `max_keys` (default `100000`; past it the oldest key is evicted first). Chain `unnest` to explode `List` / `LargeList` columns into one row per element:

```kdl,name=Stateful TTL deduplication followed by outer unnest
workflow "dedup_and_explode" {
    run "stream"
    codec "ndjson" format="ndjson"

    source "events_in" connector="kafka" component="Events" codec="ndjson" {
        config brokers="localhost:9092" topic="events" {
            field "event_id" type="utf8" nullable=#false
            field "event_ts" type="int64" nullable=#false
            field "tags" type="list" item="utf8" nullable=#true
        }
    }

    operator "dedup_events" kind="deduplicate" component="Events" {
        config keys="event_id" \
               keep="last" \
               time_field="event_ts" \
               ttl_ms=600000 \
               max_keys=100000 \
               stateful=#true
    }

    operator "explode_tags" kind="unnest" component="Events" into="EventTags" {
        config field="tags" alias="tag" preserve_empty=#true
    }

    sink "out" connector="file" component="EventTags" codec="ndjson" {
        config path="event_tags.ndjson" {
            field "event_id" type="utf8" nullable=#false
            field "event_ts" type="int64" nullable=#false
            field "tag" type="utf8" nullable=#true
        }
    }

    link from="events_in" to="dedup_events"
    link from="dedup_events" to="explode_tags"
    link from="explode_tags" to="out"
}
```

## Windowing and branching operators

Event-time aggregation and conditional routing also work without compiled artifacts via `kind="window"`
(or a `group_by` carrying a `window` block) and `kind="route"` (or `"branch"`):

- **Windowing (`kind="window"`):** Declare a `window` child (`tumbling`, `sliding`, or `session`)
  alongside `aggregates`. The host tracks watermarks, buffers open windows across batches, and emits
  closed aggregates into `into`. See [Windowing](@/service/processors/windowing/_index.md) and the
  tumbling, sliding, and session guides for full examples.
- **Branching (`kind="route"` / `"branch"`):** Evaluate SQL predicates row-by-row (`mode="row"`) or
  per batch (`mode="first_row" | "any" | "all"`) and forward matching data down labelled
  `link ... branch="<name>"` edges. See [Branching](@/service/processors/branching.md#declarative-branching-operator-kind-route)
  for row-splitting rules, fallback branches, and key tables.

```kdl,name=Compact window and route operator examples
operator "hourly_sales" kind="window" component="Sale" into="HourlyTotal" {
    window kind="tumbling" size_ms=3600000 time_field="timestamp_ms" allowed_lateness_ms=5000 {
        key_fields "symbol"
    }
    config { aggregates "count(*) AS count" "sum(amount) AS sum" }
}

operator "priority_split" kind="route" component="Order" {
    config mode="row" exclusive=#true default="standard" {
        branches { high "amount >= 1000.0" }
    }
}
```

## Data quality and quarantine splitting (`quality` / `assert`)

`kind="quality"` (alias `"assert"`) evaluates declarative per-row rules (`not_null`, `not_empty`, `regex`, `range`, `in_set`, `unique`, and arbitrary SQL `check` expressions supporting `~`, `~*`, `!~`, `!~*`, and `REGEXP_LIKE`) and splits passing rows onto branch `"valid"` and offending rows onto branch `"quarantine"` (and optionally `quarantine_into` component). Stateful `unique` rules (`stateful=#true`) also accept `max_keys` to bound tracked cross-batch uniqueness keys using FIFO eviction. Setting `diagnostics=#true` appends `__dq_rule`, `__dq_column`, and `__dq_reason` columns to quarantined batches whether routed via `branch="quarantine"` or `quarantine_into`: a downstream node on `branch="quarantine"` may either declare those three diagnostic columns or declare only the base component schema (which drops them cleanly).

```kdl,name=Row-level data quality gate with quarantine output
operator "validate_orders" kind="quality" component="Orders" {
    config on_violation="quarantine" diagnostics=#true quarantine_into="BadOrders" {
        rules {
            rule "email_ok" type="regex" column="email" pattern="^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$"
            rule "pos_total" type="range" column="total" min=0.0
            rule "unique_id" type="unique" column="id" stateful=#true max_keys=100000
        }
    }
}
```

Every rule takes `type` (alias `kind`) and `id` (alias `name`). The other keys depend on the type:

| Type | Keys |
|---|---|
| `not_null`, `not_empty` | `column` |
| `regex` | `column`, `pattern`, `case_insensitive` (`#false`) |
| `range` | `column`, `min`, `max`, `min_exclusive` (`#false`), `max_exclusive` (`#false`) |
| `in_set` | `column`, `values` |
| `unique` | `column` or `columns`, `stateful` (`#false`), `max_keys` |
| `check` | `expr` (or `where`, `predicate`) |

## Distributed shuffle (`exchange` / `repartition` / `shuffle`)

`kind="exchange"` (aliases `"repartition"` and `"shuffle"`) partitions Arrow batches across cluster nodes by hash key, round-robin, broadcast, or gather without passing batch payloads through Raft consensus. `mode` defaults to `hash` when `keys` is set and to `round_robin` otherwise; a `keys` that names no column is an error. In cluster mode the operator partitions across the voters, and `partitions` is ignored. The operator's node id is its exchange stage id, so every voter must give it the same id: a peer's rows are queued under the id the sender names, and rows sent under an id no local node drains are lost without an error. A batch from a peer may order its columns differently, but it must carry exactly this node's columns, types and nullability. A peer batch that differs, including one with an extra column or with nulls in a field this node declares required, is dropped on its own and logged as `exchange stage dropped a peer batch whose schema differs from this node's`, while the stage keeps every other row. In standalone mode `hash` and `round_robin` partition locally into `partitions` buckets and coalesce the rows, while `broadcast` and `gather` pass rows through unchanged. `partition_by` on a `link` runs the same partitioning on that edge.

```kdl,name=Hash repartitioning across cluster nodes before stateful aggregation
operator "shuffle_orders" kind="exchange" component="Orders" {
    config mode="hash" keys="customer_id"
}
```

## Every key

| Key | Location | Default | What it does |
|---|---|---|---|
| `<id>` | leading argument | required | Unique workflow node id referenced by `link from`/`to`. |
| `kind` | attribute | required | `"sql"`, `"filter"`, `"project"`, `"group_by"`, `"window"`, `"route"`, `"branch"`, `"quality"`, `"assert"`, `"sort"`, `"top_n"`, `"unnest"`, `"join"`, `"interval_join"`, `"lookup_join"`, `"deduplicate"`, or `"exchange"` (`"repartition"`, `"shuffle"`). |
| `name` | attribute | none | Optional human-readable display name shown in the live dashboard. |
| `component` | attribute | none | Input component for unary operators (or SQL fallback output component). |
| `left` | attribute | none | Left input component for binary join kinds (`join`, `interval_join`, `lookup_join`). |
| `right` | attribute | none | Right input component for binary join kinds. |
| `into` | attribute | `component` (unary) | Output component name written back into the workflow `Dataset`. Required for joins and `sql`. |
| `config` | child block / props | empty | Operator-specific parameters summarized by `kind` below; unknown keys fail `validate`. |
| `window` | child block | none | Host-tracked event-time watermark declaration (`windows` feature); required when `kind="window"`. |

### Config keys per operator kind

| `kind` | Required `config` keys | Optional `config` keys |
|---|---|---|
| `filter` | `where` or `predicate` | |
| `project` | `select` | |
| `group_by` | `aggregates` (or `aggregate`) | `keys` |
| `window` | `aggregates` (or `aggregate`), plus `window` block | `keys`, `window_id_field`, `window_start_field`, `window_end_field`, `emit_bounds` |
| `route` / `branch` | `branches` | `mode` (`row`, `first_row`, `any`, `all`), `exclusive`, `default` |
| `sort` | `order_by` | `limit`, `offset` |
| `top_n` | `order_by`, `limit` | `offset` |
| `unnest` | `field` | `alias` (or `as`), `preserve_empty` |
| `join` | `on` | `join_type`, `right_prefix` (non-empty, default `right_`) |
| `interval_join` | `on`, `lower_bound_ms`, `upper_bound_ms`, `left_time_field` & `right_time_field` (or `time_field`) | `allowed_lateness_ms` (`watermark_delay_ms`), `max_buffered_rows`, `right_prefix` (non-empty, default `right_`) |
| `lookup_join` | `on` | `join_type`, `right_prefix` (non-empty, default `right_`) |
| `deduplicate` | `keys` | `keep`, `time_field`, `ttl_ms` (needs `time_field`), `max_keys` (default `100000`, FIFO eviction), `stateful` |
| `quality` / `assert` | `rules` | `on_violation` (`quarantine`, `drop`, `fail`), `quarantine_into` (nothing is written under `drop`), `diagnostics`; the keys of each rule are in the rule table in the data quality section above |
| `exchange` / `repartition` / `shuffle` | `keys` (when `mode="hash"`) | `mode` (`hash`, `round_robin`, `broadcast`, `gather`), `keys`, `partitions`, `target_ordinal` |
| `sql` | `query` | |
