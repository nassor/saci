//! Builds declarative `operator` nodes into native [`Pipeline`] runtimes.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;

use crate::config::ConfigValue;
use crate::connector::{parse_fields, schema_of};
use crate::dataset::intern_component_name;
use crate::error::{SaciError, SaciResult};
use crate::operators::{
    AggregateOp, AggregateSpec, BranchRule, DataQualityState, DataQualitySystem, DeduplicateState,
    DeduplicateSystem, ExchangeSystem, Expr, FilterSystem, GroupBySystem, IntervalJoinState,
    IntervalJoinSystem, JoinKey, JoinKind, JoinSystem, KeepPolicy, LookupJoinState,
    LookupJoinSystem, ProjectSystem, QualityFailureAction, QualityRule, RouteMode, RouteSystem,
    SortKey, SortSystem, SqlSystem, TopNSystem, UnnestSystem,
};
#[cfg(feature = "windows")]
use crate::operators::{WindowAggregateState, WindowAggregateSystem, WindowColumns};
use crate::pipeline::Pipeline;

use super::builder::{BuiltNode, BuiltNodeKind};
use super::config::{OperatorSpec, WorkflowSpec};

pub(super) fn validate_operator_config(spec: &OperatorSpec, workflow_id: &str) -> SaciResult<()> {
    build_operator_pipeline(spec, workflow_id, None).map(|_| ())
}

pub(super) fn build_operator_node(
    spec: &OperatorSpec,
    workflow: &WorkflowSpec,
    built_nodes: &[BuiltNode],
) -> SaciResult<BuiltNode> {
    if !cfg!(feature = "windows") && spec.window.is_some() {
        return Err(super::factories::missing_windows_engine_error(
            "operator",
            &spec.id,
            &workflow.id,
        ));
    }
    let graph = collect_operator_graph(spec, workflow, built_nodes)?;
    let pipeline = build_operator_pipeline(spec, &workflow.id, Some(&graph))?;

    Ok(BuiltNode {
        id: spec.id.clone(),
        name: spec.name.clone(),
        connector: format!("operator:{}", spec.kind),
        component: None,
        kind: BuiltNodeKind::Processor {
            runtime: Box::new(pipeline),
            kind: "native",
        },
        downstream: Vec::new(),
        artifact: None,
        heal_recovered: None,
        window: spec.window.clone(),
        evolution: workflow
            .schema_evolution
            .map_or_else(crate::schema::EvolutionPolicy::strict, |c| c.policy()),
        edge_evolutions: Vec::new(),
        on_corrupt: super::config::CorruptRecordPolicy::default(),
    })
}

/// Build `spec`'s pipeline, every failure naming the workflow and the operator.
fn build_operator_pipeline(
    spec: &OperatorSpec,
    workflow_id: &str,
    graph: Option<&OperatorGraph>,
) -> SaciResult<Pipeline> {
    build_pipeline(spec, workflow_id, graph).map_err(|e| {
        let ctx = operator_context(spec, workflow_id);
        let message = e.message();
        // A message that already names the operator keeps its own error kind and wording.
        if message.starts_with(&ctx) {
            e
        } else {
            SaciError::configuration(format!("{ctx}: {message}"))
        }
    })
}

fn operator_context(spec: &OperatorSpec, workflow_id: &str) -> String {
    format!("workflow '{workflow_id}' operator '{}'", spec.id)
}

fn build_pipeline(
    spec: &OperatorSpec,
    workflow_id: &str,
    graph: Option<&OperatorGraph>,
) -> SaciResult<Pipeline> {
    let ctx = operator_context(spec, workflow_id);
    let cfg = config_map(&spec.config, &ctx)?;
    let mut pipeline = Pipeline::new(spec.id.clone());

    match spec.kind.as_str() {
        "filter" => {
            check_allowed_keys(cfg, &["where", "predicate"], &ctx)?;
            let src = req_endpoint(spec.component.as_deref(), "component", &ctx)?;
            let dst = spec.into.as_deref().unwrap_or(src);
            let pred = req_str(cfg, "where", &ctx).or_else(|_| req_str(cfg, "predicate", &ctx))?;
            let mut sys = FilterSystem::parse(src, &pred)?;
            if dst != src {
                sys = sys.into_component(dst);
            }
            if let Some(in_schema) = input_schema(graph, src, &ctx)? {
                check_predicate(&pred, in_schema, &ctx)?;
                register_if_absent(&mut pipeline, src, in_schema.clone())?;
                if dst != src {
                    register_if_absent(&mut pipeline, dst, in_schema.clone())?;
                }
            }
            pipeline = pipeline.system(sys);
        }
        "project" => {
            check_allowed_keys(cfg, &["select"], &ctx)?;
            let src = req_endpoint(spec.component.as_deref(), "component", &ctx)?;
            let dst = spec.into.as_deref().unwrap_or(src);
            let clauses = req_expr_list(cfg, "select", &ctx)?;
            let mut sys = ProjectSystem::parse(src, &clauses)?;
            if dst != src {
                sys = sys.into_component(dst);
            }
            if let Some(in_schema) = input_schema(graph, src, &ctx)? {
                let out_schema = sys.output_schema(in_schema)?;
                register_if_absent(&mut pipeline, src, in_schema.clone())?;
                if dst != src {
                    register_if_absent(&mut pipeline, dst, out_schema)?;
                } else {
                    pipeline.data_mut().set_output_schema(dst, out_schema);
                }
            }
            pipeline = pipeline.system(sys);
        }
        "window" => {
            pipeline = build_window_operator_pipeline(pipeline, spec, cfg, &ctx, graph)?;
        }
        "group_by" if spec.window.is_some() => {
            pipeline = build_window_operator_pipeline(pipeline, spec, cfg, &ctx, graph)?;
        }
        "group_by" => {
            check_allowed_keys(cfg, &["keys", "aggregates", "aggregate"], &ctx)?;
            let src = req_endpoint(spec.component.as_deref(), "component", &ctx)?;
            let dst = spec.into.as_deref().unwrap_or(src);
            let keys = opt_ident_list(cfg, "keys");
            let aggs = parse_aggregates(cfg, &ctx)?;
            let sys = GroupBySystem::new(src, dst, keys, aggs)?;
            if let Some(in_schema) = input_schema(graph, src, &ctx)? {
                let out_schema = sys.output_schema(in_schema)?;
                register_if_absent(&mut pipeline, src, in_schema.clone())?;
                if dst != src {
                    register_if_absent(&mut pipeline, dst, out_schema)?;
                } else {
                    pipeline.data_mut().set_output_schema(dst, out_schema);
                }
            }
            pipeline = pipeline.system(sys);
        }
        "route" | "branch" => {
            check_allowed_keys(cfg, &["branches", "mode", "exclusive", "default"], &ctx)?;
            let src = req_endpoint(spec.component.as_deref(), "component", &ctx)?;
            let dst = spec.into.as_deref().unwrap_or(src);
            let rules = parse_branch_rules(cfg, &ctx)?;
            let mode = match opt_str(cfg, "mode")
                .map(|m| m.to_ascii_lowercase())
                .as_deref()
            {
                None | Some("row") => RouteMode::Row,
                Some("first_row") => RouteMode::FirstRow,
                Some("any") | Some("batch_any") => RouteMode::BatchAny,
                Some("all") | Some("batch_all") => RouteMode::BatchAll,
                Some(other) => {
                    return Err(SaciError::configuration(format!(
                        "{ctx}: invalid route mode '{other}' (expected row, first_row, any, or all)"
                    )));
                }
            };
            let exclusive = opt_bool(cfg, "exclusive", &ctx)?.unwrap_or(true);
            let mut sys = RouteSystem::new(src, rules)?
                .mode(mode)
                .exclusive(exclusive);
            if dst != src {
                sys = sys.into_component(dst);
            }
            if let Some(def) = opt_str(cfg, "default") {
                if def.is_empty() {
                    return Err(SaciError::configuration(format!(
                        "{ctx}: default branch must not be empty"
                    )));
                }
                sys = sys.default_branch(def);
            }
            if let Some(graph) = graph {
                check_route_labels(&sys, &graph.outbound, &ctx)?;
            }
            if let Some(in_schema) = input_schema(graph, src, &ctx)? {
                sys.validate_schema(in_schema)?;
                register_if_absent(&mut pipeline, src, in_schema.clone())?;
                if dst != src {
                    register_if_absent(&mut pipeline, dst, in_schema.clone())?;
                }
            }
            pipeline = pipeline.system(sys);
        }
        "sort" => {
            check_allowed_keys(cfg, &["order_by", "limit", "offset"], &ctx)?;
            let src = req_endpoint(spec.component.as_deref(), "component", &ctx)?;
            let dst = spec.into.as_deref().unwrap_or(src);
            let keys = parse_sort_keys(cfg, &ctx)?;
            let in_schema = input_schema(graph, src, &ctx)?;
            if let Some(in_schema) = in_schema {
                check_columns(keys.iter().map(|k| k.field.as_str()), in_schema, src, &ctx)?;
            }
            let mut sys = SortSystem::new(src, dst, keys)?;
            if let Some(limit) = opt_usize(cfg, "limit", &ctx)? {
                sys = sys.limit(limit);
            }
            if let Some(offset) = opt_usize(cfg, "offset", &ctx)? {
                sys = sys.offset(offset);
            }
            if let Some(in_schema) = in_schema {
                register_if_absent(&mut pipeline, src, in_schema.clone())?;
                if dst != src {
                    register_if_absent(&mut pipeline, dst, in_schema.clone())?;
                }
            }
            pipeline = pipeline.system(sys);
        }
        "top_n" => {
            check_allowed_keys(cfg, &["order_by", "limit", "offset"], &ctx)?;
            let src = req_endpoint(spec.component.as_deref(), "component", &ctx)?;
            let dst = spec.into.as_deref().unwrap_or(src);
            let keys = parse_sort_keys(cfg, &ctx)?;
            let limit = req_usize(cfg, "limit", &ctx)?;
            let in_schema = input_schema(graph, src, &ctx)?;
            if let Some(in_schema) = in_schema {
                check_columns(keys.iter().map(|k| k.field.as_str()), in_schema, src, &ctx)?;
            }
            let mut sys = TopNSystem::new(src, dst, keys, limit)?;
            if let Some(offset) = opt_usize(cfg, "offset", &ctx)? {
                sys = sys.offset(offset);
            }
            if let Some(in_schema) = in_schema {
                register_if_absent(&mut pipeline, src, in_schema.clone())?;
                if dst != src {
                    register_if_absent(&mut pipeline, dst, in_schema.clone())?;
                }
            }
            pipeline = pipeline.system(sys);
        }
        "unnest" => {
            check_allowed_keys(cfg, &["field", "alias", "as", "preserve_empty"], &ctx)?;
            let src = req_endpoint(spec.component.as_deref(), "component", &ctx)?;
            let dst = spec.into.as_deref().unwrap_or(src);
            let field = req_str(cfg, "field", &ctx)?;
            let alias = opt_str(cfg, "alias")
                .or_else(|| opt_str(cfg, "as"))
                .unwrap_or_else(|| field.clone());
            let mut sys = UnnestSystem::new(src, dst, &field, &alias)?;
            if let Some(preserve) = opt_bool(cfg, "preserve_empty", &ctx)? {
                sys = sys.preserve_empty(preserve);
            }
            if let Some(in_schema) = input_schema(graph, src, &ctx)? {
                let out_schema = sys.output_schema(in_schema)?;
                register_if_absent(&mut pipeline, src, in_schema.clone())?;
                if dst != src {
                    register_if_absent(&mut pipeline, dst, out_schema)?;
                } else {
                    pipeline.data_mut().set_output_schema(dst, out_schema);
                }
            }
            pipeline = pipeline.system(sys);
        }
        "join" => {
            check_allowed_keys(cfg, &["on", "join_type", "right_prefix"], &ctx)?;
            let left = req_endpoint(spec.left.as_deref(), "left", &ctx)?;
            let right = req_endpoint(spec.right.as_deref(), "right", &ctx)?;
            let into = req_endpoint(spec.into.as_deref(), "into", &ctx)?;
            let keys = parse_join_keys(cfg, &ctx)?;
            let kind = parse_join_kind(opt_str(cfg, "join_type").as_deref(), &ctx)?;
            let mut sys = JoinSystem::new(left, right, into, kind, keys)?;
            if let Some(prefix) = opt_right_prefix(cfg, &ctx)? {
                sys = sys.right_prefix(prefix);
            }
            let (ls, rs) = (
                input_schema(graph, left, &ctx)?,
                input_schema(graph, right, &ctx)?,
            );
            if let (Some(ls), Some(rs)) = (ls, rs) {
                let out_schema = sys.output_schema(ls, rs)?;
                register_if_absent(&mut pipeline, left, ls.clone())?;
                register_if_absent(&mut pipeline, right, rs.clone())?;
                register_if_absent(&mut pipeline, into, out_schema)?;
            }
            pipeline = pipeline.system(sys);
        }
        "interval_join" => {
            check_allowed_keys(
                cfg,
                &[
                    "on",
                    "time_field",
                    "left_time_field",
                    "right_time_field",
                    "lower_bound_ms",
                    "upper_bound_ms",
                    "allowed_lateness_ms",
                    "watermark_delay_ms",
                    "max_buffered_rows",
                    "right_prefix",
                ],
                &ctx,
            )?;
            let left = req_endpoint(spec.left.as_deref(), "left", &ctx)?;
            let right = req_endpoint(spec.right.as_deref(), "right", &ctx)?;
            let into = req_endpoint(spec.into.as_deref(), "into", &ctx)?;
            let keys = parse_join_keys(cfg, &ctx)?;
            let shared_ts = opt_str(cfg, "time_field");
            let left_ts = opt_str(cfg, "left_time_field")
                .or_else(|| shared_ts.clone())
                .ok_or_else(|| {
                    SaciError::configuration(format!(
                        "{ctx}: missing 'left_time_field' (or 'time_field')"
                    ))
                })?;
            let right_ts = opt_str(cfg, "right_time_field")
                .or(shared_ts)
                .ok_or_else(|| {
                    SaciError::configuration(format!(
                        "{ctx}: missing 'right_time_field' (or 'time_field')"
                    ))
                })?;
            let lower = req_i64(cfg, "lower_bound_ms", &ctx)?;
            let upper = req_i64(cfg, "upper_bound_ms", &ctx)?;
            let mut sys = IntervalJoinSystem::new(
                left, right, into, &left_ts, &right_ts, keys, lower, upper,
            )?;
            let lateness = opt_i64(cfg, "allowed_lateness_ms", &ctx)?;
            let delay = opt_i64(cfg, "watermark_delay_ms", &ctx)?;
            for (key, value) in [
                ("allowed_lateness_ms", lateness),
                ("watermark_delay_ms", delay),
            ] {
                if let Some(v) = value.filter(|v| *v < 0) {
                    return Err(SaciError::configuration(format!(
                        "{ctx}: '{key}' must not be negative, got {v}"
                    )));
                }
            }
            if let Some(lateness) = lateness.or(delay) {
                sys = sys.allowed_lateness_ms(lateness);
            }
            if let Some(max_rows) = opt_usize(cfg, "max_buffered_rows", &ctx)? {
                if max_rows == 0 {
                    return Err(SaciError::configuration(format!(
                        "{ctx}: 'max_buffered_rows' must be at least 1"
                    )));
                }
                sys = sys.max_buffered_rows(max_rows);
            }
            if let Some(prefix) = opt_right_prefix(cfg, &ctx)? {
                sys = sys.right_prefix(prefix);
            }
            let (ls, rs) = (
                input_schema(graph, left, &ctx)?,
                input_schema(graph, right, &ctx)?,
            );
            if let (Some(ls), Some(rs)) = (ls, rs) {
                let out_schema = sys.output_schema(ls, rs)?;
                register_if_absent(&mut pipeline, left, ls.clone())?;
                register_if_absent(&mut pipeline, right, rs.clone())?;
                register_if_absent(&mut pipeline, into, out_schema)?;
            }
            pipeline = pipeline
                .live_state::<IntervalJoinState>()
                .system(sys.state_id(spec.id.clone()));
        }
        "lookup_join" => {
            check_allowed_keys(cfg, &["on", "join_type", "right_prefix"], &ctx)?;
            let left = req_endpoint(spec.left.as_deref(), "left", &ctx)?;
            let right = req_endpoint(spec.right.as_deref(), "right", &ctx)?;
            let into = req_endpoint(spec.into.as_deref(), "into", &ctx)?;
            let keys = parse_join_keys(cfg, &ctx)?;
            let kind = parse_join_kind(opt_str(cfg, "join_type").as_deref(), &ctx)?;
            let mut sys = LookupJoinSystem::new(left, right, into, kind, keys)?;
            if let Some(prefix) = opt_right_prefix(cfg, &ctx)? {
                sys = sys.right_prefix(prefix);
            }
            let (ls, rs) = (
                input_schema(graph, left, &ctx)?,
                input_schema(graph, right, &ctx)?,
            );
            if let (Some(ls), Some(rs)) = (ls, rs) {
                let out_schema = sys.output_schema(ls, rs)?;
                register_if_absent(&mut pipeline, left, ls.clone())?;
                register_if_absent(&mut pipeline, right, rs.clone())?;
                register_if_absent(&mut pipeline, into, out_schema)?;
            }
            pipeline = pipeline
                .live_state::<LookupJoinState>()
                .system(sys.state_id(spec.id.clone()));
        }
        "deduplicate" => {
            check_allowed_keys(
                cfg,
                &[
                    "keys",
                    "keep",
                    "time_field",
                    "ttl_ms",
                    "max_keys",
                    "stateful",
                ],
                &ctx,
            )?;
            let src = req_endpoint(spec.component.as_deref(), "component", &ctx)?;
            let dst = spec.into.as_deref().unwrap_or(src);
            let keys = opt_ident_list(cfg, "keys");
            let time_field = opt_str(cfg, "time_field");
            let in_schema = input_schema(graph, src, &ctx)?;
            if let Some(in_schema) = in_schema {
                check_columns(
                    keys.iter().map(String::as_str).chain(time_field.as_deref()),
                    in_schema,
                    src,
                    &ctx,
                )?;
            }
            let mut sys = DeduplicateSystem::new(src, dst, keys)?;
            if let Some(keep_raw) = opt_str(cfg, "keep") {
                let keep = match keep_raw.to_ascii_lowercase().as_str() {
                    "first" => KeepPolicy::First,
                    "last" => KeepPolicy::Last,
                    _ => {
                        return Err(SaciError::configuration(format!(
                            "{ctx}: invalid keep '{keep_raw}' (expected first or last)"
                        )));
                    }
                };
                sys = sys.keep(keep);
            }
            if let Some(tf) = time_field.as_deref() {
                sys = sys.time_field(tf);
            }
            if let Some(ttl) = opt_i64(cfg, "ttl_ms", &ctx)? {
                if time_field.is_none() {
                    return Err(SaciError::configuration(format!(
                        "{ctx}: 'ttl_ms' needs 'time_field'"
                    )));
                }
                if ttl < 0 {
                    return Err(SaciError::configuration(format!(
                        "{ctx}: 'ttl_ms' must not be negative, got {ttl}"
                    )));
                }
                sys = sys.ttl_ms(ttl);
            }
            if let Some(max_k) = opt_usize(cfg, "max_keys", &ctx)? {
                if max_k == 0 {
                    return Err(SaciError::configuration(format!(
                        "{ctx}: 'max_keys' must be at least 1"
                    )));
                }
                sys = sys.max_keys(max_k);
            }
            let stateful = opt_bool(cfg, "stateful", &ctx)?.unwrap_or(true);
            sys = sys.stateful(stateful);
            if let Some(in_schema) = in_schema {
                register_if_absent(&mut pipeline, src, in_schema.clone())?;
                if dst != src {
                    register_if_absent(&mut pipeline, dst, in_schema.clone())?;
                }
            }
            if stateful {
                pipeline = pipeline.live_state::<DeduplicateState>();
            }
            pipeline = pipeline.system(sys.state_id(spec.id.clone()));
        }
        "sql" => {
            check_allowed_keys(cfg, &["query"], &ctx)?;
            let dst = spec
                .into
                .as_deref()
                .or(spec.component.as_deref())
                .ok_or_else(|| {
                    SaciError::configuration(format!("{ctx}: sql operator requires 'into'"))
                })?;
            let query = req_str(cfg, "query", &ctx)?;
            let sys = SqlSystem::parse(dst, &query)?;
            if graph.is_some() {
                let mut source_pairs: Vec<(&str, &Schema)> = Vec::new();
                for &src in sys.source_components() {
                    if let Some(s) = input_schema(graph, src, &ctx)? {
                        source_pairs.push((src, s.as_ref()));
                        register_if_absent(&mut pipeline, src, s.clone())?;
                    }
                }
                if source_pairs.len() == sys.source_components().len() {
                    let out_schema = sys.infer_output_schema(&source_pairs)?;
                    if !sys.source_components().contains(&dst) {
                        register_if_absent(&mut pipeline, dst, out_schema)?;
                    } else {
                        pipeline.data_mut().set_output_schema(dst, out_schema);
                    }
                }
            }
            pipeline = pipeline.system(sys);
        }
        "exchange" | "repartition" | "shuffle" => {
            check_allowed_keys(cfg, &["mode", "keys", "partitions", "target_ordinal"], &ctx)?;
            let src = req_endpoint(spec.component.as_deref(), "component", &ctx)?;
            let dst = spec.into.as_deref().unwrap_or(src);
            let partition_mode = exchange_partition_mode(cfg, &ctx)?;
            if let crate::partition::PartitionMode::Hash { keys } = &partition_mode
                && let Some(in_schema) = input_schema(graph, src, &ctx)?
            {
                for key in keys {
                    if in_schema.field_with_name(key).is_err() {
                        return Err(SaciError::configuration(format!(
                            "{ctx}: partition key '{key}' not found in input component '{src}' schema"
                        )));
                    }
                }
            }
            let mut sys =
                ExchangeSystem::new(src, dst, partition_mode)?.with_stage_id(spec.id.clone());
            if let Some(parts) = opt_usize(cfg, "partitions", &ctx)? {
                let width = u32::try_from(parts).map_err(|_| {
                    SaciError::configuration(format!("{ctx}: 'partitions' exceeds u32::MAX"))
                })?;
                if width == 0 {
                    return Err(SaciError::configuration(format!(
                        "{ctx}: 'partitions' must be >= 1"
                    )));
                }
                sys = sys.with_partitions(width);
            }
            if let Some(in_schema) = input_schema(graph, src, &ctx)? {
                register_if_absent(&mut pipeline, src, in_schema.clone())?;
                if dst != src {
                    register_if_absent(&mut pipeline, dst, in_schema.clone())?;
                }
            }
            pipeline = pipeline.system(sys);
        }
        "quality" | "assert" => {
            pipeline = build_quality_operator_pipeline(pipeline, spec, cfg, &ctx, graph)?;
        }
        other => {
            return Err(SaciError::configuration(format!(
                "{ctx}: unknown operator kind '{other}' (expected sql, filter, project, group_by, \
                 window, route, branch, quality, assert, sort, top_n, unnest, join, interval_join, \
                 lookup_join, deduplicate, exchange, repartition, or shuffle)"
            )));
        }
    }

    Ok(pipeline)
}

fn build_window_operator_pipeline(
    #[cfg_attr(not(feature = "windows"), allow(unused_mut))] mut pipeline: Pipeline,
    spec: &OperatorSpec,
    cfg: &crate::config::ConfigMap,
    ctx: &str,
    #[cfg_attr(not(feature = "windows"), allow(unused_variables))] graph: Option<&OperatorGraph>,
) -> SaciResult<Pipeline> {
    check_allowed_keys(
        cfg,
        &[
            "keys",
            "aggregates",
            "aggregate",
            "window_id_field",
            "window_start_field",
            "window_end_field",
            "emit_bounds",
        ],
        ctx,
    )?;
    let win = spec
        .window
        .as_ref()
        .ok_or_else(|| SaciError::configuration(format!("{ctx}: missing 'window' block")))?;
    let src = req_endpoint(spec.component.as_deref(), "component", ctx)?;
    let dst = spec.into.as_deref().unwrap_or(src);
    let mut keys = win.key_fields.clone();
    for extra in opt_ident_list(cfg, "keys") {
        if !keys.contains(&extra) {
            keys.push(extra);
        }
    }
    let aggs = parse_aggregates(cfg, ctx)?;
    let emit_bounds = opt_bool(cfg, "emit_bounds", ctx)?.unwrap_or(true);
    let window_id_field = opt_str(cfg, "window_id_field");
    let window_start_field = if emit_bounds {
        Some(opt_str(cfg, "window_start_field").unwrap_or_else(|| "window_start_ms".to_string()))
    } else {
        opt_str(cfg, "window_start_field")
    };
    let window_end_field = if emit_bounds {
        Some(opt_str(cfg, "window_end_field").unwrap_or_else(|| "window_end_ms".to_string()))
    } else {
        opt_str(cfg, "window_end_field")
    };

    #[cfg(feature = "windows")]
    {
        let sys =
            WindowAggregateSystem::new(src, dst, &win.time_field, win.spec.clone(), keys, aggs)?
                .allowed_lateness_ms(win.allowed_lateness_ms)
                .window_columns(WindowColumns {
                    window_id_field,
                    window_start_field,
                    window_end_field,
                })
                .state_id(spec.id.clone());
        if let Some(in_schema) = input_schema(graph, src, ctx)? {
            let out_schema = sys.output_schema(in_schema)?;
            register_if_absent(&mut pipeline, src, in_schema.clone())?;
            if dst != src {
                register_if_absent(&mut pipeline, dst, out_schema)?;
            } else {
                pipeline.data_mut().set_output_schema(dst, out_schema);
            }
        }
        pipeline = pipeline.live_state::<WindowAggregateState>().system(sys);
    }
    #[cfg(not(feature = "windows"))]
    let _ = (
        win,
        src,
        dst,
        keys,
        aggs,
        window_id_field,
        window_start_field,
        window_end_field,
    );

    Ok(pipeline)
}

fn parse_branch_rules(cfg: &crate::config::ConfigMap, ctx: &str) -> SaciResult<Vec<BranchRule>> {
    let val = cfg
        .get("branches")
        .ok_or_else(|| SaciError::configuration(format!("{ctx}: missing 'branches' in config")))?;
    let mut rules = Vec::new();
    match val {
        ConfigValue::Object(map) => {
            if map.len() == 1
                && let Some(nested) = map.get("branch")
            {
                let items: &[ConfigValue] = match nested {
                    ConfigValue::Array(arr) => arr.as_slice(),
                    single => std::slice::from_ref(single),
                };
                for item in items {
                    rules.push(parse_branch_rule_object(item, ctx)?);
                }
            } else {
                for (name, expr_val) in map {
                    let expr = match expr_val {
                        ConfigValue::String(s) if !s.is_empty() => s.as_str(),
                        other => {
                            return Err(SaciError::configuration(format!(
                                "{ctx}: branch '{name}' predicate must be a non-empty string, got {other}"
                            )));
                        }
                    };
                    rules.push(BranchRule::parse(name, expr)?);
                }
            }
        }
        ConfigValue::Array(arr) => {
            for item in arr {
                rules.push(parse_branch_rule_object(item, ctx)?);
            }
        }
        other => {
            return Err(SaciError::configuration(format!(
                "{ctx}: invalid 'branches' value {other}"
            )));
        }
    }
    if rules.is_empty() {
        return Err(SaciError::configuration(format!(
            "{ctx}: 'branches' must declare at least one rule"
        )));
    }
    Ok(rules)
}

fn parse_branch_rule_object(val: &ConfigValue, ctx: &str) -> SaciResult<BranchRule> {
    let obj = val.as_object().ok_or_else(|| {
        SaciError::configuration(format!("{ctx}: branch rule entry must be an object"))
    })?;
    let name = opt_str(obj, "id")
        .or_else(|| opt_str(obj, "name"))
        .or_else(|| opt_str(obj, "branch"))
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            SaciError::configuration(format!("{ctx}: branch rule missing 'name' or 'branch'"))
        })?;
    let expr = opt_str(obj, "where")
        .or_else(|| opt_str(obj, "predicate"))
        .or_else(|| opt_str(obj, "when"))
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            SaciError::configuration(format!("{ctx}: branch '{name}' missing 'where' predicate"))
        })?;
    BranchRule::parse(name, &expr)
}

fn build_quality_operator_pipeline(
    mut pipeline: Pipeline,
    spec: &OperatorSpec,
    cfg: &crate::config::ConfigMap,
    ctx: &str,
    graph: Option<&OperatorGraph>,
) -> SaciResult<Pipeline> {
    check_allowed_keys(
        cfg,
        &["rules", "on_violation", "quarantine_into", "diagnostics"],
        ctx,
    )?;
    let src = req_endpoint(spec.component.as_deref(), "component", ctx)?;
    let dst = spec.into.as_deref().unwrap_or(src);
    let rules = parse_quality_rules(cfg, ctx)?;
    let action = match opt_str(cfg, "on_violation") {
        Some(raw) => QualityFailureAction::from_name(&raw)?,
        None => QualityFailureAction::default(),
    };
    if let Some(graph) = graph {
        check_quality_labels(action, &graph.outbound, ctx)?;
    }
    let in_schema = input_schema(graph, src, ctx)?;
    if let Some(in_schema) = in_schema {
        check_quality_rules(&rules, in_schema, src, ctx)?;
    }
    let stateful = rules
        .iter()
        .any(|r| matches!(r, QualityRule::Unique { stateful: true, .. }));
    let mut sys = DataQualitySystem::new(src, rules)?;
    if dst != src {
        sys = sys.into_component(dst);
    }
    if let Some(q_into) = opt_str(cfg, "quarantine_into") {
        sys = sys.quarantine_into(&q_into);
    }
    sys = sys.on_violation(action);
    if let Some(diag) = opt_bool(cfg, "diagnostics", ctx)? {
        sys = sys.include_diagnostics(diag);
    }
    if let Some(in_schema) = in_schema {
        register_if_absent(&mut pipeline, src, in_schema.clone())?;
        if dst != src {
            register_if_absent(&mut pipeline, dst, in_schema.clone())?;
        }
        if let Some(q_comp) = sys.quarantine_component() {
            let q_schema = sys.quarantine_schema(in_schema);
            register_if_absent(&mut pipeline, q_comp, q_schema)?;
        }
    }
    if stateful {
        pipeline = pipeline.live_state::<DataQualityState>();
    }
    Ok(pipeline.system(sys.state_id(spec.id.clone())))
}

fn parse_quality_rules(cfg: &crate::config::ConfigMap, ctx: &str) -> SaciResult<Vec<QualityRule>> {
    let val = cfg
        .get("rules")
        .ok_or_else(|| SaciError::configuration(format!("{ctx}: missing 'rules' in config")))?;
    let mut raw_rules = Vec::new();
    match val {
        ConfigValue::Object(map) => {
            if let Some(nested) = map.get("rule") {
                // `rule` is the list form; a sibling entry would be silently dropped.
                check_allowed_keys(map, &["rule"], ctx)?;
                match nested {
                    ConfigValue::Array(arr) => raw_rules.extend(arr.iter().cloned()),
                    single => raw_rules.push(single.clone()),
                }
            } else {
                raw_rules.push(ConfigValue::Object(map.clone()));
            }
        }
        ConfigValue::Array(arr) => raw_rules.extend(arr.iter().cloned()),
        other => {
            return Err(SaciError::configuration(format!(
                "{ctx}: invalid 'rules' value {other}"
            )));
        }
    }
    if raw_rules.is_empty() {
        return Err(SaciError::configuration(format!(
            "{ctx}: 'rules' must declare at least one rule"
        )));
    }
    raw_rules
        .iter()
        .enumerate()
        .map(|(idx, item)| parse_single_quality_rule(item, idx, ctx))
        .collect()
}

fn parse_single_quality_rule(val: &ConfigValue, idx: usize, ctx: &str) -> SaciResult<QualityRule> {
    let obj = val.as_object().ok_or_else(|| {
        SaciError::configuration(format!("{ctx}: quality rule entry must be an object"))
    })?;
    let kind = opt_str(obj, "type")
        .or_else(|| opt_str(obj, "kind"))
        .ok_or_else(|| {
            SaciError::configuration(format!("{ctx}: quality rule #{idx} missing 'type'"))
        })?;
    let default_name = || format!("{kind}_{idx}");
    let name = opt_str(obj, "id")
        .or_else(|| opt_str(obj, "name"))
        .unwrap_or_else(default_name);

    match kind.trim().to_ascii_lowercase().as_str() {
        "not_null" => {
            check_allowed_keys(
                obj,
                &["type", "kind", "id", "name", "column"],
                &format!("{ctx}: not_null rule '{name}'"),
            )?;
            Ok(QualityRule::NotNull {
                name,
                column: req_str(obj, "column", ctx)?,
            })
        }
        "not_empty" => {
            check_allowed_keys(
                obj,
                &["type", "kind", "id", "name", "column"],
                &format!("{ctx}: not_empty rule '{name}'"),
            )?;
            Ok(QualityRule::NotEmpty {
                name,
                column: req_str(obj, "column", ctx)?,
            })
        }
        "regex" => {
            check_allowed_keys(
                obj,
                &[
                    "type",
                    "kind",
                    "id",
                    "name",
                    "column",
                    "pattern",
                    "case_insensitive",
                ],
                &format!("{ctx}: regex rule '{name}'"),
            )?;
            Ok(QualityRule::Regex {
                name,
                column: req_str(obj, "column", ctx)?,
                pattern: req_str(obj, "pattern", ctx)?,
                case_insensitive: opt_bool(obj, "case_insensitive", ctx)?.unwrap_or(false),
            })
        }
        "range" => {
            check_allowed_keys(
                obj,
                &[
                    "type",
                    "kind",
                    "id",
                    "name",
                    "column",
                    "min",
                    "max",
                    "min_exclusive",
                    "max_exclusive",
                ],
                &format!("{ctx}: range rule '{name}'"),
            )?;
            let column = req_str(obj, "column", ctx)?;
            let min = opt_f64(obj, "min", ctx)?;
            let max = opt_f64(obj, "max", ctx)?;
            let min_exclusive = opt_bool(obj, "min_exclusive", ctx)?.unwrap_or(false);
            let max_exclusive = opt_bool(obj, "max_exclusive", ctx)?.unwrap_or(false);
            Ok(QualityRule::Range {
                name,
                column,
                min,
                max,
                min_exclusive,
                max_exclusive,
            })
        }
        "in_set" => {
            check_allowed_keys(
                obj,
                &["type", "kind", "id", "name", "column", "values"],
                &format!("{ctx}: in_set rule '{name}'"),
            )?;
            let column = req_str(obj, "column", ctx)?;
            let values = match obj.get("values") {
                Some(ConfigValue::Array(arr)) => arr
                    .iter()
                    .map(config_scalar_to_string)
                    .collect::<SaciResult<Vec<_>>>()?,
                Some(single) => vec![config_scalar_to_string(single)?],
                None => {
                    return Err(SaciError::configuration(format!(
                        "{ctx}: in_set rule '{name}' missing 'values'"
                    )));
                }
            };
            Ok(QualityRule::InSet {
                name,
                column,
                values,
            })
        }
        "unique" => {
            check_allowed_keys(
                obj,
                &[
                    "type", "kind", "id", "name", "column", "columns", "stateful", "max_keys",
                ],
                &format!("{ctx}: unique rule '{name}'"),
            )?;
            let mut columns = opt_ident_list(obj, "columns");
            if columns.is_empty()
                && let Some(col) = opt_str(obj, "column")
            {
                columns.push(col);
            }
            if columns.is_empty() {
                return Err(SaciError::configuration(format!(
                    "{ctx}: unique rule '{name}' requires 'column' or 'columns'"
                )));
            }
            let stateful = opt_bool(obj, "stateful", ctx)?.unwrap_or(false);
            let max_keys = match obj.get("max_keys") {
                None => None,
                Some(ConfigValue::Number(n)) => {
                    let v = n.as_i64().ok_or_else(|| {
                        SaciError::configuration(format!(
                            "{ctx}: unique rule '{name}' 'max_keys' must be an integer"
                        ))
                    })?;
                    if v <= 0 {
                        return Err(SaciError::configuration(format!(
                            "{ctx}: unique rule '{name}' 'max_keys' must be greater than 0"
                        )));
                    }
                    Some(v as usize)
                }
                Some(other) => {
                    return Err(SaciError::configuration(format!(
                        "{ctx}: unique rule '{name}' 'max_keys' must be a positive integer, got {other}"
                    )));
                }
            };
            Ok(QualityRule::Unique {
                name,
                columns,
                stateful,
                max_keys,
            })
        }
        "check" => {
            check_allowed_keys(
                obj,
                &["type", "kind", "id", "name", "expr", "where", "predicate"],
                &format!("{ctx}: check rule '{name}'"),
            )?;
            let expr = opt_str(obj, "expr")
                .or_else(|| opt_str(obj, "where"))
                .or_else(|| opt_str(obj, "predicate"))
                .ok_or_else(|| {
                    SaciError::configuration(format!(
                        "{ctx}: check rule '{name}' missing 'expr' / 'where'"
                    ))
                })?;
            Ok(QualityRule::Check { name, expr })
        }
        other => Err(SaciError::configuration(format!(
            "{ctx}: unknown quality rule type '{other}'"
        ))),
    }
}

fn opt_f64(cfg: &crate::config::ConfigMap, key: &str, ctx: &str) -> SaciResult<Option<f64>> {
    match cfg.get(key) {
        None => Ok(None),
        Some(ConfigValue::Number(n)) => n
            .as_f64()
            .map(Some)
            .ok_or_else(|| SaciError::configuration(format!("{ctx}: '{key}' must be finite"))),
        Some(other) => Err(SaciError::configuration(format!(
            "{ctx}: '{key}' must be numeric, got {other}"
        ))),
    }
}

fn config_scalar_to_string(val: &ConfigValue) -> SaciResult<String> {
    match val {
        ConfigValue::String(s) => Ok(s.clone()),
        ConfigValue::Number(n) => Ok(n.to_string()),
        ConfigValue::Bool(b) => Ok(b.to_string()),
        other => Err(SaciError::configuration(format!(
            "expected scalar value in quality rule, got {other}"
        ))),
    }
}

fn check_allowed_keys(
    cfg: &crate::config::ConfigMap,
    allowed: &[&str],
    ctx: &str,
) -> SaciResult<()> {
    for key in cfg.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(SaciError::configuration(format!(
                "{ctx}: unknown config key '{key}' (expected one of: {})",
                allowed.join(", ")
            )));
        }
    }
    Ok(())
}

fn register_if_absent(
    pipeline: &mut Pipeline,
    component: &str,
    schema: Arc<Schema>,
) -> SaciResult<()> {
    if !pipeline.data().schemas().contains(component) {
        pipeline
            .data_mut()
            .register_schema(intern_component_name(component), schema)?;
    }
    Ok(())
}

/// What the workflow around one operator tells its build.
struct OperatorGraph {
    /// Schema of every component the operator's inbound links deliver, then of every declared
    /// `schema` no inbound link describes.
    schemas: HashMap<String, Arc<Schema>>,
    /// Whether an input component missing from `schemas` is an error: the operator has inbound
    /// links, and none of them comes from a processor that declares no components.
    strict: bool,
    /// The branch label of each outbound link.
    outbound: Vec<Option<String>>,
}

/// Collect what `spec`'s inbound links deliver and what its outbound links ask for.
///
/// Only the inbound links count: a sibling operator that rewrites a shared component in place
/// must not change what this one reads.
fn collect_operator_graph(
    spec: &OperatorSpec,
    workflow: &WorkflowSpec,
    built_nodes: &[BuiltNode],
) -> SaciResult<OperatorGraph> {
    let mut schemas = HashMap::new();
    let mut inbound = 0usize;
    let mut opaque = false;
    for link in workflow.links.iter().filter(|l| l.to == spec.id) {
        inbound += 1;
        let Some(node) = built_nodes.iter().find(|n| n.id == link.from) else {
            continue;
        };
        match &node.kind {
            BuiltNodeKind::Source(src) => {
                if let Some(comp) = node.component {
                    schemas.insert(comp.to_string(), src.schema());
                }
            }
            BuiltNodeKind::Processor { runtime, .. } => {
                opaque |= runtime.declared_components().is_empty();
                let tmpl = runtime.template_dataset();
                for (comp, entry) in tmpl.schemas().iter() {
                    let schema = tmpl
                        .output_schema(comp)
                        .unwrap_or_else(|| entry.schema.clone());
                    schemas.insert((*comp).to_string(), schema);
                }
            }
            BuiltNodeKind::Sink(_) => {}
        }
    }
    // A declared `schema` describes a component no inbound link delivers.
    for s in &workflow.schemas {
        let mut table = crate::config::ConfigMap::new();
        table.insert("field".to_string(), s.field.clone());
        let val = ConfigValue::Object(table);
        let fields = parse_fields(
            &val,
            &format!("workflow '{}' schema '{}'", workflow.id, s.id),
        )?;
        let schema = schema_of(&fields)?;
        schemas.entry(s.id.clone()).or_insert(schema);
    }
    Ok(OperatorGraph {
        schemas,
        strict: inbound > 0 && !opaque,
        outbound: workflow
            .links
            .iter()
            .filter(|l| l.from == spec.id)
            .map(|l| l.branch.clone())
            .collect(),
    })
}

/// The schema of input component `component`, `None` when the build has no graph to ask.
///
/// # Errors
///
/// A configuration error naming the operator, the component and what the inbound links do
/// deliver, when the graph is known and delivers no such component: the operator would fail
/// on every pass otherwise.
fn input_schema<'a>(
    graph: Option<&'a OperatorGraph>,
    component: &str,
    ctx: &str,
) -> SaciResult<Option<&'a Arc<Schema>>> {
    let Some(graph) = graph else {
        return Ok(None);
    };
    match graph.schemas.get(component) {
        Some(schema) => Ok(Some(schema)),
        None if graph.strict => {
            let mut delivered: Vec<&str> = graph.schemas.keys().map(String::as_str).collect();
            delivered.sort_unstable();
            Err(SaciError::configuration(format!(
                "{ctx}: input component '{component}' is not delivered by any inbound link \
                 (delivered: {})",
                if delivered.is_empty() {
                    "none".to_string()
                } else {
                    delivered.join(", ")
                }
            )))
        }
        None => Ok(None),
    }
}

/// Refuse a predicate that does not evaluate over `schema`.
fn check_predicate(predicate: &str, schema: &Arc<Schema>, ctx: &str) -> SaciResult<()> {
    Expr::parse(predicate)
        .and_then(|expr| expr.evaluate_predicate(&RecordBatch::new_empty(Arc::clone(schema))))
        .map(|_| ())
        .map_err(|e| {
            SaciError::configuration(format!(
                "{ctx}: predicate '{predicate}' does not evaluate over the input: {}",
                e.message()
            ))
        })
}

/// Refuse a column name `schema` of `component` does not have.
fn check_columns<'a>(
    columns: impl IntoIterator<Item = &'a str>,
    schema: &Schema,
    component: &str,
    ctx: &str,
) -> SaciResult<()> {
    for column in columns {
        if schema.field_with_name(column).is_err() {
            let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            return Err(SaciError::configuration(format!(
                "{ctx}: column '{column}' is not in input component '{component}' (columns: {})",
                names.join(", ")
            )));
        }
    }
    Ok(())
}

/// Every column and expression a quality rule reads must exist in the input schema.
fn check_quality_rules(
    rules: &[QualityRule],
    schema: &Arc<Schema>,
    component: &str,
    ctx: &str,
) -> SaciResult<()> {
    for rule in rules {
        let ctx = format!("{ctx}: rule '{}'", rule.rule_name());
        match rule {
            QualityRule::Unique { columns, .. } => {
                check_columns(columns.iter().map(String::as_str), schema, component, &ctx)?;
            }
            QualityRule::Check { expr, .. } => check_predicate(expr, schema, &ctx)?,
            QualityRule::NotNull { column, .. }
            | QualityRule::NotEmpty { column, .. }
            | QualityRule::Regex { column, .. }
            | QualityRule::Range { column, .. }
            | QualityRule::InSet { column, .. } => {
                check_columns([column.as_str()], schema, component, &ctx)?;
            }
        }
    }
    Ok(())
}

/// A route delivers rows only on its declared branch labels, so every outbound link must name
/// one: an unlabelled link receives nothing, and a misspelt label never matches.
fn check_route_labels(
    route: &RouteSystem,
    outbound: &[Option<String>],
    ctx: &str,
) -> SaciResult<()> {
    let known = route.branches();
    for label in outbound {
        match label.as_deref() {
            None => {
                return Err(SaciError::configuration(format!(
                    "{ctx}: an outbound link has no branch label, and a route delivers nothing \
                     on an unlabelled link; label it with one of: {}",
                    known.join(", ")
                )));
            }
            Some(label) if !known.contains(&label) => {
                return Err(SaciError::configuration(format!(
                    "{ctx}: outbound link branch '{label}' is not one of the route's branches \
                     ({})",
                    known.join(", ")
                )));
            }
            Some(_) => {}
        }
    }
    Ok(())
}

/// A quality operator that quarantines emits `valid` and `quarantine`; one that drops or fails
/// emits no branches, so a labelled link would receive every row.
fn check_quality_labels(
    action: QualityFailureAction,
    outbound: &[Option<String>],
    ctx: &str,
) -> SaciResult<()> {
    for label in outbound.iter().flatten() {
        match action {
            QualityFailureAction::Quarantine if label != "valid" && label != "quarantine" => {
                return Err(SaciError::configuration(format!(
                    "{ctx}: outbound link branch '{label}' is not one of this operator's \
                     branches (valid, quarantine)"
                )));
            }
            QualityFailureAction::Quarantine => {}
            QualityFailureAction::Drop | QualityFailureAction::Fail => {
                return Err(SaciError::configuration(format!(
                    "{ctx}: with on_violation drop or fail the operator emits no branches, so \
                     the outbound link branch '{label}' would receive every row; remove the \
                     label or use on_violation \"quarantine\""
                )));
            }
        }
    }
    Ok(())
}

fn config_map<'a>(val: &'a ConfigValue, ctx: &str) -> SaciResult<&'a crate::config::ConfigMap> {
    match val {
        ConfigValue::Object(map) => Ok(map),
        _ => Err(SaciError::configuration(format!(
            "{ctx}: expected config object"
        ))),
    }
}

fn req_endpoint<'a>(val: Option<&'a str>, field: &str, ctx: &str) -> SaciResult<&'a str> {
    val.filter(|s| !s.is_empty())
        .ok_or_else(|| SaciError::configuration(format!("{ctx}: missing '{field}'")))
}

/// Resolve an `exchange` operator's `mode`, `keys` and `target_ordinal`
/// options. `mode` defaults to `hash` when `keys` is set and `round_robin`
/// otherwise; a wrong-typed option, a `keys` naming no column, or an option
/// the mode does not use is an error naming the key.
fn exchange_partition_mode(
    cfg: &crate::config::ConfigMap,
    ctx: &str,
) -> SaciResult<crate::partition::PartitionMode> {
    use crate::partition::PartitionMode;

    let keys = match cfg.get("keys") {
        None => Vec::new(),
        Some(ConfigValue::String(_)) => opt_ident_list(cfg, "keys"),
        Some(ConfigValue::Array(arr))
            if arr.iter().all(|v| matches!(v, ConfigValue::String(_))) =>
        {
            opt_ident_list(cfg, "keys")
        }
        Some(other) => {
            return Err(SaciError::configuration(format!(
                "{ctx}: 'keys' must be a string or a list of strings, got {other}"
            )));
        }
    };
    if keys.is_empty() && cfg.get("keys").is_some() {
        return Err(SaciError::configuration(format!(
            "{ctx}: 'keys' is empty; name at least one column or drop 'keys' for round_robin"
        )));
    }
    let mode = match cfg.get("mode") {
        None if keys.is_empty() => "round_robin".to_string(),
        None => "hash".to_string(),
        Some(ConfigValue::String(s)) => s.to_ascii_lowercase(),
        Some(other) => {
            return Err(SaciError::configuration(format!(
                "{ctx}: 'mode' must be a string, got {other}"
            )));
        }
    };
    let target_ordinal = opt_usize(cfg, "target_ordinal", ctx)?
        .map(u32::try_from)
        .transpose()
        .map_err(|_| {
            SaciError::configuration(format!("{ctx}: 'target_ordinal' exceeds u32::MAX"))
        })?;
    if !keys.is_empty() && mode != "hash" {
        return Err(SaciError::configuration(format!(
            "{ctx}: 'keys' applies only to mode 'hash', not '{mode}'"
        )));
    }
    if target_ordinal.is_some() && mode != "gather" {
        return Err(SaciError::configuration(format!(
            "{ctx}: 'target_ordinal' applies only to mode 'gather', not '{mode}'"
        )));
    }
    match mode.as_str() {
        "hash" if keys.is_empty() => Err(SaciError::configuration(format!(
            "{ctx}: mode 'hash' needs a non-empty 'keys'"
        ))),
        "hash" => Ok(PartitionMode::Hash { keys }),
        "round_robin" | "round-robin" => Ok(PartitionMode::RoundRobin),
        "broadcast" => Ok(PartitionMode::Broadcast),
        "gather" => Ok(PartitionMode::Gather {
            target_ordinal: target_ordinal.unwrap_or(0),
        }),
        other => Err(SaciError::configuration(format!(
            "{ctx}: invalid exchange mode '{other}' (expected hash, round_robin, broadcast, or gather)"
        ))),
    }
}

/// Read `right_prefix`, refusing an empty one: it could not rename a colliding
/// right column.
fn opt_right_prefix(cfg: &crate::config::ConfigMap, ctx: &str) -> SaciResult<Option<String>> {
    match opt_str(cfg, "right_prefix") {
        Some(p) if p.is_empty() => Err(SaciError::configuration(format!(
            "{ctx}: 'right_prefix' must not be empty"
        ))),
        other => Ok(other),
    }
}

fn opt_str(cfg: &crate::config::ConfigMap, key: &str) -> Option<String> {
    cfg.get(key).and_then(|v| match v {
        ConfigValue::String(s) => Some(s.clone()),
        _ => None,
    })
}

fn req_str(cfg: &crate::config::ConfigMap, key: &str, ctx: &str) -> SaciResult<String> {
    match cfg.get(key) {
        Some(ConfigValue::String(s)) if !s.is_empty() => Ok(s.clone()),
        _ => Err(SaciError::configuration(format!(
            "{ctx}: missing non-empty string '{key}' in config"
        ))),
    }
}

fn opt_bool(cfg: &crate::config::ConfigMap, key: &str, ctx: &str) -> SaciResult<Option<bool>> {
    match cfg.get(key) {
        None => Ok(None),
        Some(ConfigValue::Bool(b)) => Ok(Some(*b)),
        Some(other) => Err(SaciError::configuration(format!(
            "{ctx}: '{key}' must be boolean, got {other}"
        ))),
    }
}

fn opt_i64(cfg: &crate::config::ConfigMap, key: &str, ctx: &str) -> SaciResult<Option<i64>> {
    match cfg.get(key) {
        None => Ok(None),
        Some(ConfigValue::Number(n)) => n
            .as_i64()
            .ok_or_else(|| SaciError::configuration(format!("{ctx}: '{key}' must be integer")))
            .map(Some),
        Some(other) => Err(SaciError::configuration(format!(
            "{ctx}: '{key}' must be integer, got {other}"
        ))),
    }
}

fn req_i64(cfg: &crate::config::ConfigMap, key: &str, ctx: &str) -> SaciResult<i64> {
    opt_i64(cfg, key, ctx)?.ok_or_else(|| {
        SaciError::configuration(format!("{ctx}: missing integer '{key}' in config"))
    })
}

fn opt_usize(cfg: &crate::config::ConfigMap, key: &str, ctx: &str) -> SaciResult<Option<usize>> {
    match opt_i64(cfg, key, ctx)? {
        None => Ok(None),
        Some(v) if v >= 0 => Ok(Some(v as usize)),
        Some(v) => Err(SaciError::configuration(format!(
            "{ctx}: '{key}' must be non-negative, got {v}"
        ))),
    }
}

fn req_usize(cfg: &crate::config::ConfigMap, key: &str, ctx: &str) -> SaciResult<usize> {
    opt_usize(cfg, key, ctx)?.ok_or_else(|| {
        SaciError::configuration(format!("{ctx}: missing integer '{key}' in config"))
    })
}

fn opt_ident_list(cfg: &crate::config::ConfigMap, key: &str) -> Vec<String> {
    match cfg.get(key) {
        Some(ConfigValue::String(s)) => s
            .split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty())
            .map(ToString::to_string)
            .collect(),
        Some(ConfigValue::Array(arr)) => arr
            .iter()
            .filter_map(|v| match v {
                ConfigValue::String(s) => Some(s.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn req_expr_list(cfg: &crate::config::ConfigMap, key: &str, ctx: &str) -> SaciResult<Vec<String>> {
    match cfg.get(key) {
        Some(ConfigValue::String(s)) => Ok(vec![s.clone()]),
        Some(ConfigValue::Array(arr)) if !arr.is_empty() => arr
            .iter()
            .map(|v| match v {
                ConfigValue::String(s) => Ok(s.clone()),
                other => Err(SaciError::configuration(format!(
                    "{ctx}: '{key}' element must be string, got {other}"
                ))),
            })
            .collect(),
        _ => Err(SaciError::configuration(format!(
            "{ctx}: missing '{key}' expression(s) in config"
        ))),
    }
}

fn parse_aggregates(cfg: &crate::config::ConfigMap, ctx: &str) -> SaciResult<Vec<AggregateSpec>> {
    let val = cfg
        .get("aggregates")
        .or_else(|| cfg.get("aggregate"))
        .ok_or_else(|| {
            SaciError::configuration(format!("{ctx}: missing 'aggregates' in config"))
        })?;
    let items: &[ConfigValue] = match val {
        ConfigValue::Array(arr) => arr.as_slice(),
        single => std::slice::from_ref(single),
    };
    let mut specs = Vec::with_capacity(items.len());
    for item in items {
        match item {
            ConfigValue::String(s) => specs.push(parse_aggregate_string(s, ctx)?),
            ConfigValue::Object(obj) => {
                check_allowed_keys(obj, &["op", "field", "alias", "quantile", "separator"], ctx)?;
                let op_raw = req_str(obj, "op", ctx)?;
                let op = match op_raw.to_ascii_lowercase().as_str() {
                    "sum" => AggregateOp::Sum,
                    "min" => AggregateOp::Min,
                    "max" => AggregateOp::Max,
                    "count" => AggregateOp::Count,
                    "count_all" => AggregateOp::CountAll,
                    "mean" | "avg" => AggregateOp::Mean,
                    "count_distinct" => AggregateOp::CountDistinct,
                    "variance" | "var" => AggregateOp::Variance,
                    "stddev" | "std" => AggregateOp::StdDev,
                    "first" => AggregateOp::First,
                    "last" => AggregateOp::Last,
                    "list_agg" | "array_agg" => AggregateOp::ListAgg,
                    "approx_percentile" => {
                        let q = obj
                            .get("quantile")
                            .and_then(ConfigValue::as_f64)
                            .ok_or_else(|| {
                                SaciError::configuration(format!(
                                    "{ctx}: approx_percentile requires numeric 'quantile'"
                                ))
                            })?;
                        AggregateOp::ApproxPercentile(q)
                    }
                    "string_agg" => AggregateOp::StringAgg {
                        separator: opt_str(obj, "separator").unwrap_or_else(|| ",".to_string()),
                    },
                    _ => {
                        return Err(SaciError::configuration(format!(
                            "{ctx}: unknown aggregate op '{op_raw}'"
                        )));
                    }
                };
                let mut spec = if op == AggregateOp::CountAll {
                    AggregateSpec::count_all()
                } else {
                    AggregateSpec::new(req_str(obj, "field", ctx)?, op)
                };
                if let Some(alias) = opt_str(obj, "alias") {
                    spec = spec.alias(alias);
                }
                specs.push(spec);
            }
            other => {
                return Err(SaciError::configuration(format!(
                    "{ctx}: invalid aggregate entry {other}"
                )));
            }
        }
    }
    Ok(specs)
}

pub(super) fn parse_aggregate_string(raw: &str, ctx: &str) -> SaciResult<AggregateSpec> {
    let trimmed = raw.trim();
    let (expr_part, alias) = if let Some(idx) = trimmed.to_ascii_uppercase().rfind(" AS ") {
        (
            trimmed[..idx].trim(),
            Some(trimmed[idx + 4..].trim().to_string()),
        )
    } else {
        (trimmed, None)
    };
    let open = expr_part
        .find('(')
        .filter(|_| expr_part.ends_with(')'))
        .ok_or_else(|| {
            SaciError::configuration(format!(
                "{ctx}: invalid aggregate string '{raw}' (expected 'op(field) [AS alias]')"
            ))
        })?;
    let fn_name = expr_part[..open].trim().to_ascii_lowercase();
    let args_str = expr_part[open + 1..expr_part.len() - 1].trim();
    let mut spec = match fn_name.as_str() {
        "count" if args_str == "*" => AggregateSpec::count_all(),
        "count_distinct" => AggregateSpec::count_distinct(args_str),
        "count" => AggregateSpec::count(args_str),
        "sum" => AggregateSpec::sum(args_str),
        "min" => AggregateSpec::min(args_str),
        "max" => AggregateSpec::max(args_str),
        "mean" | "avg" => AggregateSpec::mean(args_str),
        "variance" | "var" => AggregateSpec::variance(args_str),
        "stddev" | "std" => AggregateSpec::stddev(args_str),
        "first" => AggregateSpec::first(args_str),
        "last" => AggregateSpec::last(args_str),
        "list_agg" | "array_agg" => AggregateSpec::list_agg(args_str),
        "approx_percentile" => {
            let (field, q_str) = args_str.split_once(',').ok_or_else(|| {
                SaciError::configuration(format!(
                    "{ctx}: approx_percentile expects 'approx_percentile(field, quantile)'"
                ))
            })?;
            let q: f64 = q_str.trim().parse().map_err(|_| {
                SaciError::configuration(format!("{ctx}: invalid quantile '{q_str}'"))
            })?;
            AggregateSpec::approx_percentile(field.trim(), q)
        }
        "string_agg" => {
            if let Some((field, sep)) = args_str.split_once(',') {
                let sep_clean = sep.trim().trim_matches('\'').trim_matches('"');
                AggregateSpec::string_agg(field.trim(), sep_clean)
            } else {
                AggregateSpec::string_agg(args_str, ",")
            }
        }
        _ => {
            return Err(SaciError::configuration(format!(
                "{ctx}: unknown aggregate function '{fn_name}'"
            )));
        }
    };
    if let Some(a) = alias {
        spec = spec.alias(a);
    }
    Ok(spec)
}

fn parse_sort_keys(cfg: &crate::config::ConfigMap, ctx: &str) -> SaciResult<Vec<SortKey>> {
    let val = cfg
        .get("order_by")
        .ok_or_else(|| SaciError::configuration(format!("{ctx}: missing 'order_by' in config")))?;
    let mut keys = Vec::new();
    match val {
        ConfigValue::String(s) => {
            for part in s.split(',').map(str::trim).filter(|p| !p.is_empty()) {
                keys.push(parse_single_sort_key(part, ctx)?);
            }
        }
        ConfigValue::Array(arr) => {
            for item in arr {
                keys.push(parse_sort_key_item(item, ctx)?);
            }
        }
        object @ ConfigValue::Object(_) => keys.push(parse_sort_key_item(object, ctx)?),
        other => {
            return Err(SaciError::configuration(format!(
                "{ctx}: invalid order_by {other}"
            )));
        }
    }
    Ok(keys)
}

/// One `order_by` entry: a `"field [ASC|DESC] [NULLS FIRST|LAST]"` string or a
/// `field`/`descending`/`nulls_first` object.
fn parse_sort_key_item(item: &ConfigValue, ctx: &str) -> SaciResult<SortKey> {
    match item {
        ConfigValue::String(s) => parse_single_sort_key(s, ctx),
        ConfigValue::Object(obj) => {
            check_allowed_keys(obj, &["field", "descending", "nulls_first"], ctx)?;
            let field = req_str(obj, "field", ctx)?;
            let desc = opt_bool(obj, "descending", ctx)?.unwrap_or(false);
            let mut k = if desc {
                SortKey::desc(field)
            } else {
                SortKey::asc(field)
            };
            if let Some(nf) = opt_bool(obj, "nulls_first", ctx)? {
                k = k.nulls_first(nf);
            }
            Ok(k)
        }
        other => Err(SaciError::configuration(format!(
            "{ctx}: invalid order_by item {other}"
        ))),
    }
}

fn parse_single_sort_key(raw: &str, ctx: &str) -> SaciResult<SortKey> {
    let parts: Vec<&str> = raw.split_whitespace().collect();
    let Some(&field) = parts.first() else {
        return Err(SaciError::configuration(format!("{ctx}: empty sort key")));
    };
    let mut key = SortKey::asc(field);
    let mut i = 1;
    while i < parts.len() {
        match parts[i].to_ascii_uppercase().as_str() {
            "ASC" => {
                key.descending = false;
                i += 1;
            }
            "DESC" => {
                key.descending = true;
                i += 1;
            }
            "NULLS" => {
                let dir = parts.get(i + 1).ok_or_else(|| {
                    SaciError::configuration(format!("{ctx}: expected FIRST/LAST after NULLS"))
                })?;
                if dir.eq_ignore_ascii_case("FIRST") {
                    key.nulls_first = true;
                } else if dir.eq_ignore_ascii_case("LAST") {
                    key.nulls_first = false;
                } else {
                    return Err(SaciError::configuration(format!(
                        "{ctx}: unexpected token '{dir}' after NULLS"
                    )));
                }
                i += 2;
            }
            other => {
                return Err(SaciError::configuration(format!(
                    "{ctx}: unexpected sort modifier '{other}'"
                )));
            }
        }
    }
    Ok(key)
}

fn parse_join_keys(cfg: &crate::config::ConfigMap, ctx: &str) -> SaciResult<Vec<JoinKey>> {
    let val = cfg.get("on").ok_or_else(|| {
        SaciError::configuration(format!("{ctx}: missing join key 'on' in config"))
    })?;
    let mut keys = Vec::new();
    match val {
        ConfigValue::String(s) => {
            for part in s.split(',').map(str::trim).filter(|p| !p.is_empty()) {
                keys.push(parse_single_join_key(part));
            }
        }
        ConfigValue::Object(obj) => keys.push(parse_join_key_object(obj, ctx)?),
        ConfigValue::Array(arr) => {
            for item in arr {
                match item {
                    ConfigValue::String(s) => keys.push(parse_single_join_key(s)),
                    ConfigValue::Object(obj) => keys.push(parse_join_key_object(obj, ctx)?),
                    other => {
                        return Err(SaciError::configuration(format!(
                            "{ctx}: invalid join key entry {other}"
                        )));
                    }
                }
            }
        }
        other => {
            return Err(SaciError::configuration(format!(
                "{ctx}: invalid join 'on' value {other}"
            )));
        }
    }
    Ok(keys)
}

/// One `on` entry written as a `left`/`right` object.
fn parse_join_key_object(obj: &crate::config::ConfigMap, ctx: &str) -> SaciResult<JoinKey> {
    check_allowed_keys(obj, &["left", "right"], ctx)?;
    Ok(JoinKey::new(
        req_str(obj, "left", ctx)?,
        req_str(obj, "right", ctx)?,
    ))
}

fn parse_single_join_key(raw: &str) -> JoinKey {
    if let Some((l, r)) = raw.split_once('=') {
        JoinKey::new(l.trim(), r.trim())
    } else {
        JoinKey::same(raw.trim())
    }
}

fn parse_join_kind(raw: Option<&str>, ctx: &str) -> SaciResult<JoinKind> {
    match raw.unwrap_or("inner").to_ascii_lowercase().as_str() {
        "inner" => Ok(JoinKind::Inner),
        "left" => Ok(JoinKind::Left),
        "right" => Ok(JoinKind::Right),
        "full" => Ok(JoinKind::Full),
        "semi" => Ok(JoinKind::Semi),
        "anti" => Ok(JoinKind::Anti),
        other => Err(SaciError::configuration(format!(
            "{ctx}: unsupported join_type '{other}'"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quality_rule_rejects_unknown_keys() {
        let mut rule = serde_json::Map::new();
        rule.insert("type".to_string(), ConfigValue::String("range".to_string()));
        rule.insert("column".to_string(), ConfigValue::String("amt".to_string()));
        rule.insert("minumum".to_string(), ConfigValue::from(0));
        let err = parse_single_quality_rule(&ConfigValue::Object(rule), 0, "test").unwrap_err();
        assert_eq!(err.category(), "configuration", "got: {err}");
        assert!(err.to_string().contains("minumum"), "got: {err}");
    }

    #[cfg(all(feature = "connector-file", feature = "codec-ndjson"))]
    #[test]
    fn assert_operator_quarantine_diagnostic_edge_validates_and_builds() {
        use crate::service::ServiceConfig;

        let dir = tempfile::tempdir().expect("tempdir");
        let in_path = dir.path().join("in.ndjson");
        let valid_path = dir.path().join("valid.ndjson");
        let bad_path = dir.path().join("bad.ndjson");
        std::fs::write(&in_path, "{\"id\":1}\n").expect("write input");

        let kdl = format!(
            r#"
mode "standalone"
node id=1 data_dir="/tmp/saci-assert-diag"
workflow "w" {{
    codec "ndjson" format="ndjson"
    schema "Order" {{
        field "id" type="int64" nullable=#false
    }}
    source "in" connector="file" codec="ndjson" component="Order" {{
        config path="{}"
    }}
    operator "check_orders" kind="assert" component="Order" {{
        config on_violation="quarantine" diagnostics=#true {{
            rules {{
                rule type="not_null" column="id"
            }}
        }}
    }}
    sink "valid" connector="file" codec="ndjson" component="Order" {{
        config path="{}"
    }}
    sink "bad" connector="file" codec="ndjson" component="Order" {{
        config path="{}"
    }}
    link from="in" to="check_orders"
    link from="check_orders" to="valid" branch="valid"
    link from="check_orders" to="bad" branch="quarantine"
}}
"#,
            in_path.to_string_lossy().replace('\\', "/"),
            valid_path.to_string_lossy().replace('\\', "/"),
            bad_path.to_string_lossy().replace('\\', "/")
        );
        let cfg = ServiceConfig::from_kdl(&kdl).expect("parse");
        let built = crate::service::ServiceBuilder::new()
            .build(&cfg)
            .expect("assert operator with quarantine diagnostic branch builds");
        let assert_node = &built[0].nodes[1];
        let q_edge_idx = assert_node
            .downstream
            .iter()
            .position(|e| e.branch.as_deref() == Some("quarantine"))
            .expect("quarantine edge");
        assert!(assert_node.edge_evolution(q_edge_idx).drop_extra_columns);
    }

    #[test]
    fn exchange_operator_rejects_missing_hash_key_in_schema() {
        use arrow_schema::{DataType, Field};

        let mut schemas = HashMap::new();
        schemas.insert(
            "Order".to_string(),
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("amount", DataType::Int64, false),
            ])),
        );
        let spec = OperatorSpec {
            id: "shuffle_orders".to_string(),
            name: None,
            kind: "exchange".to_string(),
            component: Some("Order".to_string()),
            left: None,
            into: None,
            right: None,
            config: crate::config::from_kdl_str("mode \"hash\"\nkeys \"nonexistent_col\"")
                .expect("parse exchange config"),
            window: None,
        };
        let graph = OperatorGraph {
            schemas,
            strict: true,
            outbound: Vec::new(),
        };
        let err = build_operator_pipeline(&spec, "w", Some(&graph))
            .err()
            .expect("missing partition key must fail build validation");
        assert_eq!(err.category(), "configuration");
        assert!(
            err.to_string().contains("nonexistent_col"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn exchange_operator_options() {
        use crate::partition::PartitionMode;

        let spec = |kind: &str, cfg: &str| OperatorSpec {
            id: "xchg".to_string(),
            name: None,
            kind: kind.to_string(),
            component: Some("Order".to_string()),
            left: None,
            into: None,
            right: None,
            config: crate::config::from_kdl_str(cfg).expect("parse exchange config"),
            window: None,
        };
        let mode = |cfg: &str| {
            let spec = spec("exchange", cfg);
            exchange_partition_mode(spec.config.as_object().expect("table"), "operator 'xchg'")
        };

        assert_eq!(
            mode("keys \"id\"").unwrap(),
            PartitionMode::Hash {
                keys: vec!["id".to_string()]
            }
        );
        assert_eq!(mode("").unwrap(), PartitionMode::RoundRobin);
        assert_eq!(
            mode("mode \"gather\"\ntarget_ordinal 3").unwrap(),
            PartitionMode::Gather { target_ordinal: 3 }
        );

        for (cfg, key) in [
            ("mode 7", "'mode'"),
            ("keys 7", "'keys'"),
            ("mode \"hash\"", "'keys'"),
            ("mode \"broadcast\"\nkeys \"id\"", "'keys'"),
            ("mode \"round_robin\"\ntarget_ordinal 1", "'target_ordinal'"),
            ("keys \"\"", "'keys'"),
            ("keys \",\"", "'keys'"),
            ("key \"id\"", "key"),
            ("partitions -1", "'partitions'"),
            ("target_ordinal -1", "'target_ordinal'"),
        ] {
            let err = build_operator_pipeline(&spec("exchange", cfg), "w", None)
                .err()
                .unwrap_or_else(|| panic!("{cfg:?} must fail"))
                .to_string();
            assert!(err.contains("xchg") && err.contains(key), "{cfg:?}: {err}");
        }
        for cfg in ["mode \"bogus\"", "partitions 0"] {
            let err = build_operator_pipeline(&spec("exchange", cfg), "w", None)
                .err()
                .unwrap_or_else(|| panic!("{cfg:?} must fail"))
                .to_string();
            assert!(err.contains("xchg"), "{cfg:?}: {err}");
        }
        for kind in ["repartition", "shuffle"] {
            assert!(
                build_operator_pipeline(&spec(kind, "keys \"id\""), "w", None).is_ok(),
                "{kind} builds"
            );
        }
    }

    // ── Graph-aware builds ────────────────────────────────────────────────────

    use crate::service::config::LinkSpec;
    use arrow_schema::{DataType, Field};
    use serde_json::json;

    struct FixedSource(Arc<Schema>);

    #[async_trait::async_trait]
    impl crate::io::Source for FixedSource {
        fn schema(&self) -> Arc<Schema> {
            Arc::clone(&self.0)
        }

        async fn next_batch(&mut self) -> SaciResult<Option<RecordBatch>> {
            Ok(None)
        }
    }

    fn order_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("amount", DataType::Int64, false),
        ]))
    }

    fn source_node(id: &str, component: &'static str, schema: Arc<Schema>) -> BuiltNode {
        BuiltNode {
            id: id.to_string(),
            name: None,
            connector: "test".to_string(),
            component: Some(component),
            kind: BuiltNodeKind::Source(Box::new(FixedSource(schema))),
            downstream: Vec::new(),
            artifact: None,
            heal_recovered: None,
            window: None,
            evolution: crate::schema::EvolutionPolicy::strict(),
            edge_evolutions: Vec::new(),
            on_corrupt: crate::service::config::CorruptRecordPolicy::default(),
        }
    }

    fn operator(
        id: &str,
        kind: &str,
        component: Option<&str>,
        config: ConfigValue,
    ) -> OperatorSpec {
        let mut spec = OperatorSpec::new(id, kind);
        spec.component = component.map(str::to_string);
        spec.config = config;
        spec
    }

    fn workflow_with_links(links: &[(&str, &str, Option<&str>)]) -> WorkflowSpec {
        let mut workflow = WorkflowSpec::new("w");
        for &(from, to, branch) in links {
            workflow.links.push(LinkSpec {
                from: from.to_string(),
                to: to.to_string(),
                branch: branch.map(str::to_string),
                schema_evolution: None,
                partition_by: None,
            });
        }
        workflow
    }

    fn error_of(result: SaciResult<BuiltNode>) -> String {
        result.err().expect("the build must fail").to_string()
    }

    #[test]
    fn a_sibling_in_place_project_does_not_change_the_input_of_another_operator() {
        let workflow = workflow_with_links(&[("in", "slim", None), ("in", "hi", None)]);
        let slim = build_operator_node(
            &operator("slim", "project", Some("Order"), json!({"select": "id"})),
            &workflow,
            &[source_node("in", "Order", order_schema())],
        )
        .expect("slim builds");
        let built = [source_node("in", "Order", order_schema()), slim];
        let hi = build_operator_node(
            &operator(
                "hi",
                "filter",
                Some("Order"),
                json!({"where": "amount > 100"}),
            ),
            &workflow,
            &built,
        )
        .expect("hi builds");
        let BuiltNodeKind::Processor { runtime, .. } = &hi.kind else {
            panic!("an operator is a processor");
        };
        let schema = runtime
            .template_dataset()
            .schemas()
            .get("Order")
            .expect("hi registers its input")
            .clone();
        assert!(
            schema.field_with_name("amount").is_ok(),
            "hi reads the source's Order, not slim's: {schema:?}"
        );
    }

    #[test]
    fn an_input_component_no_inbound_link_delivers_is_refused() {
        let workflow = workflow_with_links(&[("in", "f", None)]);
        let built = [source_node("in", "Orders", order_schema())];
        let err = error_of(build_operator_node(
            &operator(
                "f",
                "filter",
                Some("Order"),
                json!({"where": "amount > 100"}),
            ),
            &workflow,
            &built,
        ));
        assert!(
            err.contains("operator 'f'") && err.contains("'Order'") && err.contains("Orders"),
            "{err}"
        );
        let join_err = error_of(build_operator_node(
            &{
                let mut j = operator("j", "join", None, json!({"on": "id"}));
                j.left = Some("Orders".to_string());
                j.right = Some("Customer".to_string());
                j.into = Some("Joined".to_string());
                j
            },
            &workflow_with_links(&[("in", "j", None)]),
            &built,
        ));
        assert!(join_err.contains("'Customer'"), "{join_err}");
    }

    #[test]
    fn an_operator_with_no_inbound_link_builds_without_graph_checks() {
        let workflow = WorkflowSpec::new("w");
        build_operator_node(
            &operator(
                "f",
                "filter",
                Some("Order"),
                json!({"where": "amount > 100"}),
            ),
            &workflow,
            &[],
        )
        .expect("nothing delivered is known, so nothing is refused");
    }

    #[test]
    fn a_misspelt_column_is_refused_for_filter_sort_dedupe_and_quality() {
        let workflow = workflow_with_links(&[("in", "op", None)]);
        let built = [source_node("in", "Order", order_schema())];
        for (kind, config) in [
            ("filter", json!({"where": "amout > 100"})),
            ("sort", json!({"order_by": "amout"})),
            ("top_n", json!({"order_by": "amout DESC", "limit": 3})),
            ("deduplicate", json!({"keys": "idd"})),
            ("deduplicate", json!({"keys": "id", "time_field": "ts"})),
            (
                "quality",
                json!({"rules": {"rule": {"type": "not_null", "column": "amout"}}}),
            ),
            (
                "quality",
                json!({"rules": {"rule": {"type": "check", "expr": "amout > 0"}}}),
            ),
        ] {
            let err = error_of(build_operator_node(
                &operator("op", kind, Some("Order"), config.clone()),
                &workflow,
                &built,
            ));
            assert!(err.contains("operator 'op'"), "{kind} {config}: {err}");
            assert!(
                err.contains("amout") || err.contains("idd") || err.contains("ts"),
                "{kind} {config}: {err}"
            );
        }
        build_operator_node(
            &operator(
                "op",
                "sort",
                Some("Order"),
                json!({"order_by": "amount DESC"}),
            ),
            &workflow,
            &built,
        )
        .expect("a real column builds");
    }

    #[test]
    fn route_links_must_carry_one_of_the_routes_branches() {
        let route = |links: &[(&str, &str, Option<&str>)]| {
            build_operator_node(
                &operator(
                    "router",
                    "route",
                    Some("Order"),
                    json!({"branches": {"high": "amount > 100"}, "default": "rest"}),
                ),
                &workflow_with_links(links),
                &[source_node("in", "Order", order_schema())],
            )
        };
        let ok = [
            ("in", "router", None),
            ("router", "a", Some("high")),
            ("router", "b", Some("rest")),
        ];
        route(&ok).expect("both labels are branches");
        let unlabelled = [("in", "router", None), ("router", "a", None)];
        let err = error_of(route(&unlabelled));
        assert!(err.contains("no branch label"), "{err}");
        let misspelt = [("in", "router", None), ("router", "a", Some("hihg"))];
        let err = error_of(route(&misspelt));
        assert!(err.contains("hihg") && err.contains("high"), "{err}");
    }

    #[test]
    fn quality_links_follow_the_violation_action() {
        let quality = |action: &str, label: Option<&str>| {
            build_operator_node(
                &operator(
                    "dq",
                    "quality",
                    Some("Order"),
                    json!({
                        "on_violation": action,
                        "rules": {"rule": {"type": "not_null", "column": "id"}}
                    }),
                ),
                &workflow_with_links(&[("in", "dq", None), ("dq", "out", label)]),
                &[source_node("in", "Order", order_schema())],
            )
        };
        quality("quarantine", Some("valid")).expect("valid is a branch");
        quality("quarantine", Some("quarantine")).expect("quarantine is a branch");
        assert!(error_of(quality("quarantine", Some("bad"))).contains("'bad'"));
        for action in ["drop", "fail"] {
            let err = error_of(quality(action, Some("quarantine")));
            assert!(err.contains("emits no branches"), "{action}: {err}");
            quality(action, None).expect("an unlabelled link receives the valid rows");
        }
    }

    #[test]
    fn a_rules_block_with_a_rule_child_refuses_its_siblings() {
        let cfg = json!({"rules": {
            "rule": {"type": "not_null", "column": "id"},
            "unique": {"column": "id", "stateful": true}
        }});
        let err = parse_quality_rules(cfg.as_object().unwrap(), "ctx")
            .expect_err("a sibling entry is not silently dropped")
            .to_string();
        assert!(err.contains("unique"), "{err}");
    }

    #[test]
    fn order_by_accepts_one_object_and_refuses_unknown_keys() {
        let single = json!({"order_by": {"field": "ts", "descending": true}});
        let keys = parse_sort_keys(single.as_object().unwrap(), "ctx").expect("one object");
        assert_eq!(keys, vec![SortKey::desc("ts")]);
        let typo = json!({"order_by": [{"field": "ts", "desc": true}]});
        let err = parse_sort_keys(typo.as_object().unwrap(), "ctx")
            .expect_err("unknown key")
            .to_string();
        assert!(err.contains("desc"), "{err}");
        let aggregate = json!({"aggregates": [{"op": "sum", "field": "x", "alais": "t"}]});
        let err = parse_aggregates(aggregate.as_object().unwrap(), "ctx")
            .expect_err("unknown aggregate key")
            .to_string();
        assert!(err.contains("alais"), "{err}");
        let on = json!({"on": {"left": "a", "rigth": "b"}});
        let err = parse_join_keys(on.as_object().unwrap(), "ctx")
            .expect_err("unknown join key")
            .to_string();
        assert!(err.contains("rigth"), "{err}");
    }

    #[test]
    fn an_empty_right_prefix_is_refused_for_every_join_kind() {
        let workflow = WorkflowSpec::new("w");
        for (kind, config) in [
            ("join", json!({"on": "id", "right_prefix": ""})),
            (
                "interval_join",
                json!({"on": "id", "time_field": "ts", "lower_bound_ms": 0, "upper_bound_ms": 10, "right_prefix": ""}),
            ),
            ("lookup_join", json!({"on": "id", "right_prefix": ""})),
        ] {
            let mut op = operator("j", kind, None, config);
            op.left = Some("L".to_string());
            op.right = Some("R".to_string());
            op.into = Some("J".to_string());
            let err = error_of(build_operator_node(&op, &workflow, &[]));
            assert!(
                err.contains("'right_prefix' must not be empty"),
                "{kind}: {err}"
            );
        }
    }

    #[test]
    fn out_of_range_numeric_options_are_refused_not_clamped() {
        let workflow = WorkflowSpec::new("w");
        let dedupe = |config: ConfigValue| {
            build_operator_node(
                &operator("d", "deduplicate", Some("Order"), config),
                &workflow,
                &[],
            )
        };
        assert!(
            error_of(dedupe(
                json!({"keys": "id", "time_field": "ts", "ttl_ms": -1})
            ))
            .contains("ttl_ms")
        );
        assert!(error_of(dedupe(json!({"keys": "id", "max_keys": 0}))).contains("max_keys"));
        dedupe(json!({"keys": "id", "time_field": "ts", "ttl_ms": 0}))
            .expect("a zero ttl is allowed");
        assert!(
            error_of(dedupe(json!({"keys": "id", "ttl_ms": 10}))).contains("needs 'time_field'")
        );

        let interval = |extra: serde_json::Value| {
            let mut config = json!({
                "on": "id", "time_field": "ts", "lower_bound_ms": 0, "upper_bound_ms": 10
            });
            config
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            let mut spec = operator("j", "interval_join", None, config);
            spec.left = Some("L".to_string());
            spec.right = Some("R".to_string());
            spec.into = Some("J".to_string());
            build_operator_node(&spec, &workflow, &[])
        };
        assert!(
            error_of(interval(json!({"allowed_lateness_ms": -500})))
                .contains("allowed_lateness_ms")
        );
        assert!(
            error_of(interval(json!({"watermark_delay_ms": -1}))).contains("watermark_delay_ms")
        );
        assert!(error_of(interval(json!({"max_buffered_rows": 0}))).contains("max_buffered_rows"));
        interval(json!({"allowed_lateness_ms": 0, "max_buffered_rows": 1}))
            .expect("boundaries build");
    }

    #[test]
    fn constructor_errors_name_the_workflow_and_operator() {
        let err = error_of(build_operator_node(
            &operator("d", "deduplicate", Some("Order"), json!({})),
            &WorkflowSpec::new("w"),
            &[],
        ));
        assert!(
            err.contains("workflow 'w'") && err.contains("operator 'd'"),
            "{err}"
        );

        // Validation and build share one message for a missing endpoint and an unknown kind.
        let missing = OperatorSpec::new("f", "filter")
            .validate("w")
            .expect_err("a filter needs a component")
            .to_string();
        assert!(missing.contains("missing 'component'"), "{missing}");
        let unknown = OperatorSpec::new("x", "bogus")
            .validate("w")
            .expect_err("an unknown kind")
            .to_string();
        assert!(
            unknown.contains("unknown operator kind 'bogus'"),
            "{unknown}"
        );
    }
}
