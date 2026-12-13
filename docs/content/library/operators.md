+++
title = "Relational & stream operators"
description = "Tokio-free Arrow operators in saci::operators: FilterSystem, ProjectSystem, GroupBySystem, WindowAggregateSystem, RouteSystem, DataQualitySystem, ExchangeSystem, SortSystem, TopNSystem, UnnestSystem, JoinSystem, IntervalJoinSystem, LookupJoinSystem, DeduplicateSystem, Expr, and SqlSystem."
template = "page.html"
weight = 8
+++
# Relational & stream operators

The `saci::operators` module (re-exported in `saci::prelude`) provides a Tokio-free suite of relational, analytical, and streaming Arrow operators. Every operator implements [`System`](@/library/systems.md) so pipelines compose identically in native binaries, `wasm32-wasip3` WebAssembly processors, and native plugins.

<div class="dgm animate-in">
    <div class="dgm-scroll"><svg viewBox="0 0 660 226" role="img" aria-labelledby="lib-op-title lib-op-desc">
        <title id="lib-op-title">Stateless and stateful Arrow operators reading and writing Dataset components</title>
        <desc id="lib-op-desc">
            On the left, a Dataset holds Orders and Customers components and a TierSummary output component.
            In the center top, stateless operators (FilterSystem, GroupBySystem, SqlSystem) transform batches
            via set_batch_named into output components on the right. In the center bottom, stateful operators
            (IntervalJoinSystem, LookupJoinSystem, DeduplicateSystem) read and update sdk::State across runs.
        </desc>
        <g class="anim anim-1">
            <rect class="blk blk-data" x="0" y="34" width="150" height="114" rx="8"/>
            <rect class="hd hd-data" x="0" y="34" width="150" height="22" rx="8"/>
            <rect class="hd hd-data" x="0" y="48" width="150" height="8"/>
            <text class="t-lbl t-data" x="12" y="49">Dataset</text>
            <rect class="row-r" x="8" y="64" width="134" height="22" rx="3"/>
            <text class="t-sm" x="16" y="79">Orders</text>
            <text class="t-sm t-ctl t-end" x="134" y="79">read</text>
            <rect class="row-r" x="8" y="92" width="134" height="22" rx="3"/>
            <text class="t-sm" x="16" y="107">Customers</text>
            <text class="t-sm t-ctl t-end" x="134" y="107">read</text>
            <rect class="row-w" x="8" y="120" width="134" height="22" rx="3"/>
            <text class="t-sm" x="16" y="135">TierSummary</text>
            <text class="t-sm t-data t-end" x="134" y="135">write</text>
        </g>
        <g class="anim anim-2">
            <path class="arw arw-ctl" d="M150 75 C180 75 180 52 210 52" marker-end="url(#lib-op-c)"/>
            <rect class="blk blk-data" x="210" y="18" width="220" height="68" rx="8"/>
            <rect class="hd hd-data" x="210" y="18" width="220" height="20" rx="8"/>
            <rect class="hd hd-data" x="210" y="30" width="220" height="8"/>
            <text class="t-lbl" x="222" y="33">stateless operators</text>
            <text class="t-sm" x="222" y="56">Filter / GroupBy / SqlSystem</text>
            <text class="t-sm" x="222" y="74">in-batch Arrow transforms</text>
        </g>
        <g class="anim anim-3">
            <path class="arw arw-ctl" d="M150 103 C180 103 180 140 210 140" marker-end="url(#lib-op-c)"/>
            <rect class="blk blk-bnd" x="210" y="104" width="220" height="72" rx="8"/>
            <rect class="hd hd-bnd" x="210" y="104" width="220" height="20" rx="8"/>
            <rect class="hd hd-bnd" x="210" y="116" width="220" height="8"/>
            <text class="t-lbl t-bnd" x="222" y="119">stateful operators</text>
            <text class="t-sm" x="222" y="142">IntervalJoin / LookupJoin</text>
            <text class="t-sm" x="222" y="160">reads &amp; updates sdk::State&lt;T&gt;</text>
            <path class="arw arw-bnd" d="M375 176 V202 H265 V176" marker-end="url(#lib-op-b)"/>
            <text class="t-sm t-bnd t-mid" x="320" y="218">State&lt;T&gt; checkpointed via IPC across calls</text>
        </g>
        <g class="anim anim-4">
            <path class="arw arw-data" d="M430 52 H490" marker-end="url(#lib-op-d)"/>
            <path class="arw arw-data" d="M430 140 C460 140 460 112 490 112" marker-end="url(#lib-op-d)"/>
            <rect class="blk blk-data" x="490" y="42" width="170" height="88" rx="8"/>
            <rect class="hd hd-data" x="490" y="42" width="170" height="20" rx="8"/>
            <rect class="hd hd-data" x="490" y="54" width="170" height="8"/>
            <text class="t-lbl" x="502" y="57">target component</text>
            <text class="t-sm" x="502" y="82">set_batch_named(&hellip;)</text>
            <text class="t-sm" x="502" y="102">resizes rows &amp; bitmap</text>
        </g>
        <defs>
            <marker id="lib-op-d" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M0 0 L8 4 L0 8 z" fill="var(--data-ink)"/>
            </marker>
            <marker id="lib-op-c" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M0 0 L8 4 L0 8 z" fill="var(--control-ink)"/>
            </marker>
            <marker id="lib-op-b" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M0 0 L8 4 L0 8 z" fill="var(--boundary-ink)"/>
            </marker>
        </defs>
    </svg></div>
    <div class="dgm-key">
        <span class="k-control"><i></i> component columns read into operators</span>
        <span class="k-data"><i></i> resized RecordBatches written back to Dataset</span>
        <span class="k-boundary"><i></i> stateful checkpoint boundary (sdk::State&lt;T&gt;)</span>
    </div>
</div>

## Operator overview

| Operator | Semantics | State across batches |
|---|---|---|
| `FilterSystem` | Evaluates a boolean `Expr` predicate and keeps matching rows | Stateless |
| `ProjectSystem` | Evaluates expressions with aliases and optional wildcards (`*`) | Stateless |
| `GroupBySystem` | Keys batches and evaluates `AggregateSpec`s (`sum`, `min`, `max`, `count`, `count_all`, `mean`, `count_distinct`, `variance`, `stddev`, `first`, `last`, `approx_percentile`, `string_agg`, `list_agg`) | Stateless |
| `SortSystem`, `TopNSystem` | Lexicographic Arrow sort (`SortKey`) with optional `limit` and `offset` | Stateless |
| `UnnestSystem` | Explodes `List` / `LargeList` columns into one row per element (`preserve_empty`) | Stateless |
| `JoinSystem` | Equi-join (`Inner`, `Left`, `Right`, `Full`, `Semi`, `Anti`) between two components | Stateless |
| `IntervalJoinSystem` | Event-time bounded join (`[ts + lower_bound_ms, ts + upper_bound_ms]`) with watermark eviction | `sdk::State<IntervalJoinState>` |
| `LookupJoinSystem` | Enriches a fact stream against an upserted dimension table | `sdk::State<LookupJoinState>` |
| `DeduplicateSystem` | Drops duplicate keys within a batch (`KeepPolicy::{First, Last}`) or across batches with TTL and `max_keys` | Optional `sdk::State<DeduplicateState>` |
| `WindowAggregateSystem` | Stateful cross-batch tumbling, sliding, and session window aggregations (`windows` feature) | `sdk::State<WindowAggregateState>` |
| `RouteSystem` | Evaluates boolean predicates to partition rows (`RouteMode::Row`) or route batches (`FirstRow`, `BatchAny`, `BatchAll`) | Stateless |
| `DataQualitySystem` | Checks declarative `QualityRule` assertions (`NotNull`, `NotEmpty`, `Regex`, `Range`, `InSet`, `Unique`, `Check`) and routes passing/quarantined rows with optional `__dq_*` diagnostics | Optional `sdk::State<DataQualityState>` (when a `Unique` rule has `stateful: true`) |
| `ExchangeSystem` | Repartitions or shuffles batches (`Hash`, `RoundRobin`, `Broadcast`, `Gather`) locally via `KeyPartition` or across cluster peers via `DistributedExchangeResource` | Stateless |
| `SqlSystem` | Embedded SQL `SELECT [DISTINCT] ... FROM ... [JOIN ...] [WHERE ...] [GROUP BY ...] [HAVING ...] [ORDER BY ...] [LIMIT ... OFFSET ...]` | Stateless |

## Composing operators in Rust

All unary operators accept `.into_component("Out")` to write to a separate component instead of replacing their input component in place:

```rust,name=Pipeline with operators
use saci::prelude::*;

let pipeline = Pipeline::new("orders_analytics")
    .system(FilterSystem::parse("Orders", "amount > 50.0 AND status != 'void'")?)
    .system(
        ProjectSystem::parse("Orders", &["region", "qty * price AS revenue"])?
            .into_component("OrderLines"),
    )
    .system(GroupBySystem::new(
        "OrderLines",
        "RegionSummary",
        ["region"],
        vec![
            AggregateSpec::sum("revenue").alias("total_revenue"),
            AggregateSpec::count_all().alias("order_count"),
        ],
    )?)
    .system(TopNSystem::in_place(
        "RegionSummary",
        vec![SortKey::desc("total_revenue")],
        10,
    )?);
```

## Embedded SQL queries

`SqlSystem` parses standard SQL queries directly into native Arrow operations without external runtime engines or tokio:

```rust,name=Embedded SQL over Dataset components
use saci::prelude::*;

let sql = SqlSystem::parse(
    "TierSummary",
    "SELECT c.tier, SUM(o.amount) AS total, COUNT(DISTINCT o.order_id) AS orders \
     FROM Orders o \
     JOIN Customers c ON o.customer_id = c.id \
     WHERE o.amount >= 25.0 \
     GROUP BY c.tier \
     HAVING SUM(o.amount) > 100.0 \
     ORDER BY total DESC \
     LIMIT 5",
)?;
```

`Expr::parse`, `FilterSystem::parse`, `ProjectSystem::parse` and `SqlSystem::parse` share one expression grammar. Its operators, casts, scalar functions and SQL aggregates are listed in the [expression reference](@/service/processors/operators.md#expression-reference), with the coercion rules above it. `GroupBySystem::new` refuses two output columns with one name, such as a key `count` beside `AggregateSpec::count_all()`; give the aggregate an `alias`.

## Joins, deduplication, and unnesting in Rust

Use `JoinSystem` for in-batch joins, `IntervalJoinSystem` / `LookupJoinSystem` / `DeduplicateSystem` for state that outlives one batch, and `UnnestSystem` to explode nested list columns.

Each stateful operator keeps its state as a row keyed by `state_id`, which defaults to the operator's component names and keys. A pipeline holds one state type, so each stateful operator gets a pipeline of its own. `Pipeline::live_state::<S>()` keeps that state in memory between runs, with no decode or encode per call, and a host that persists it asks the runtime for the bytes at a persist point (`PipelineRuntime::encode_live_state`). A system that returns an error leaves the state as it found it; systems that ran before a failing one keep their changes, so use `state` for all-or-nothing. A run that is cancelled leaves the state lost, and `restore_live_state` recovers it. `Pipeline::state::<S>()` keeps the decode, run and encode cycle with exact rollback, for state you write yourself. Two operators whose default ids match need an explicit `state_id`.

A `PipelineRuntime` has four provided methods for live state. `keeps_live_state` answers whether the runtime holds state in memory (`false` by default, `true` for a `Pipeline` with `live_state`). When it answers `false`, a host keeps passing `prior` and reading `RuntimeOutput::state` through `run_batch`. When it answers `true`, the host calls `restore_live_state(blob)` once at start with the stored checkpoint, or `None` for a cold start, and runs each batch with `run_live`, which returns no state bytes. At a persist point it calls `encode_live_state` for the checkpoint blob. `run_live` and `encode_live_state` fail with a non-retryable error while the state is lost, and `restore_live_state` is the way back. Wasm and native plugin hosts, the distributed runner, and a runtime injected with `ServiceBuilder::runtime` keep the `run_batch` path.

```rust,name=Relational joins and one pipeline per stateful stream operator in Rust
use saci::prelude::*;

let batch_join = JoinSystem::new(
    "Orders",
    "Customers",
    "JoinedOrders",
    JoinKind::Left,
    vec![JoinKey::new("customer_id", "id")],
)?;

let dedup = Pipeline::new("dedup_orders")
    .live_state::<DeduplicateState>()
    .system(
        DeduplicateSystem::in_place("Orders", ["order_id"])?
            .keep(KeepPolicy::Last)
            .time_field("created_at")
            .ttl_ms(600_000)
            .max_keys(100_000)
            .state_id("dedup_orders"),
    );

let paid = Pipeline::new("paid_orders")
    .live_state::<IntervalJoinState>()
    .system(
        IntervalJoinSystem::new(
            "Orders",
            "Payments",
            "PaidOrders",
            "created_at",
            "paid_at",
            vec![JoinKey::same("order_id")],
            0,
            300_000,
        )?
        .allowed_lateness_ms(5_000)
        .max_buffered_rows(10_000),
    );

let enrich = Pipeline::new("enrich_orders")
    .live_state::<LookupJoinState>()
    .system(
        LookupJoinSystem::new(
            "PaidOrders",
            "CustomerDim",
            "EnrichedOrders",
            JoinKind::Left,
            vec![JoinKey::new("customer_id", "id")],
        )?
        .right_prefix("cust_"),
    );

let unnest = Pipeline::new("unnest_tags")
    .system(UnnestSystem::new("EnrichedOrders", "EnrichedTags", "tags", "tag")?.preserve_empty(true));
```

## Declarative window aggregation & routing in Rust

Use `WindowAggregateSystem` (gated behind `--features windows`) for stateful cross-batch tumbling, sliding, or session window aggregations, and `RouteSystem` for predicate-driven row splitting or batch routing:

```rust,name=WindowAggregateSystem and RouteSystem in Rust
use saci::prelude::*;

let windowed = WindowAggregateSystem::new(
    "Sale",
    "WindowTotal",
    "timestamp_ms",
    WindowSpec::tumbling(30_000),
    ["symbol"],
    vec![
        AggregateSpec::count_all().alias("count"),
        AggregateSpec::sum("amount").alias("sum"),
    ],
)?
.allowed_lateness_ms(5_000);

let router = RouteSystem::new(
    "Order",
    vec![
        BranchRule::parse("vip", "amount >= 10000.0 AND priority = 'high'")?,
        BranchRule::parse("high", "priority = 'high'")?,
    ],
)?
.mode(RouteMode::Row)
.exclusive(true)
.default_branch("standard");
```

## Declarative data quality & quarantine routing in Rust

Use `DataQualitySystem` with `QualityRule`s and `QualityFailureAction::{Quarantine, Drop, Fail}` to validate batches inline and split offending rows onto branch `"quarantine"` (and optionally a named component) with `__dq_rule`, `__dq_column`, and `__dq_reason` diagnostic columns:

```rust,name=DataQualitySystem in Rust
use saci::prelude::*;

let quality = DataQualitySystem::new(
    "Order",
    vec![
        QualityRule::NotNull {
            name: "id_present".to_string(),
            column: "id".to_string(),
        },
        QualityRule::Range {
            name: "positive_amount".to_string(),
            column: "amount".to_string(),
            min: Some(0.0),
            max: None,
            min_exclusive: false,
            max_exclusive: false,
        },
        QualityRule::Unique {
            name: "unique_order_id".to_string(),
            columns: vec!["id".to_string()],
            stateful: true,
            max_keys: Some(100_000),
        },
    ],
)?
.on_violation(QualityFailureAction::Quarantine)
.quarantine_into("QuarantinedOrder")
.include_diagnostics(true);
```

## Distributed shuffle & repartitioning in Rust

Use `ExchangeSystem` with `PartitionMode` (`Hash`, `RoundRobin`, `Broadcast`, `Gather`) to repartition components in place or into a downstream component, or call `saci::partition_batch` directly on an Arrow `RecordBatch`. In `cluster` mode with `DistributedExchangeResource` attached, `ExchangeSystem` shuffles slices to the owning peer over Arrow IPC; locally with `KeyPartition` or `.with_partitions(n)`, it filters or re-buckets rows in-process:

```rust,name=ExchangeSystem and partition_batch in Rust
use saci::prelude::*;

let hash_shuffle = ExchangeSystem::new(
    "Orders",
    "ShuffledOrders",
    PartitionMode::Hash {
        keys: vec!["customer_id".to_string()],
    },
)?
.with_stage_id("shuffle_orders");

let rr_local = ExchangeSystem::in_place("Orders", PartitionMode::RoundRobin)?
    .with_partitions(4);

let batch = saci::arrow_array::RecordBatch::new_empty(std::sync::Arc::new(
    saci::arrow_schema::Schema::new(vec![saci::arrow_schema::Field::new(
        "customer_id",
        saci::arrow_schema::DataType::Utf8,
        false,
    )]),
));
let slices = saci::partition_batch(
    &batch,
    &PartitionMode::Hash {
        keys: vec!["customer_id".to_string()],
    },
    4,
    0,
)?;
```

Give each `ExchangeSystem` in a pipeline its own `with_stage_id`, the same on every node. A peer's rows are queued under the stage id the sender names, so rows sent under an id no local stage uses are lost without an error. Two systems left at the default `"exchange"` share one inbox and drain each other's rows. A batch from a peer is aligned to the local schema by column name; one whose columns, types or nullability differ, including one with an extra column, is dropped on its own, logged on `saci::cluster` as `exchange stage dropped a peer batch whose schema differs from this node's` and counted in `saci_workflow_pass_errors_total`, and the stage returns every row that aligned.

## Resizing batches with `set_batch`

Operators that change a component's row count (`FilterSystem`, `GroupBySystem`, `UnnestSystem`, `JoinSystem`, `DeduplicateSystem`, `TopNSystem`) write their output using `Dataset::set_batch` / `Dataset::set_batch_named`, which updates `Dataset::rows()` and keeps the alive bitmap consistent across IPC round trips.
