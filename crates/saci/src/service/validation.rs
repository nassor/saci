//! Load-time semantic validation for assembled services.
//!
//! [`validate_workflow_graph`] runs once every node is built, catching a
//! config/runtime mismatch before the first pipeline iteration:
//! [`validate_schema_fingerprint`] runs separately, in cluster mode only,
//! catching a runtime/persisted-state mismatch.
//!
//! [`validate_build_capabilities`] runs before either, on the config alone.
//! The config schema is the same in every build, so a file may name a host
//! this binary does not carry: a `wasm` or `plugin` node, or `mode "cluster"`.
//! This is the gate that answers "will this binary run this config" with the
//! `--features` flag that would, instead of leaving the refusal to whichever
//! later site happens to reach for the missing host first.

use std::collections::HashSet;

use crate::SaciResult;
use crate::error::SaciError;
use crate::schema::{EvolutionPolicy, check_schema_compatibility};
use arrow_schema::{Fields, Schema};

use crate::dataset::Dataset;

#[cfg(test)]
use super::builder::BuiltEdge;
use super::builder::{BuiltNode, BuiltNodeKind};
use super::config::{ServiceConfig, ServiceMode};
use super::factories::{
    missing_cluster_host_error, missing_crypto_error, missing_plugin_host_error,
    missing_wasm_host_error, missing_windows_engine_error,
};

/// Verify every link can actually carry rows: matching components and
/// field-for-field identical Arrow schemas at both ends.
///
/// Per edge, by the two node kinds it connects:
///
/// - **source → processor**: the source's component must be one the
///   processor declares, and the two schemas for it must have equal
///   `fields()`.
/// - **source → sink**: the source's and the sink's schemas must have equal
///   `fields()`: no processor sits between them, so the bytes pass straight
///   through.
/// - **processor → processor**: the upstream's declared components must be a
///   superset of the downstream's, and every shared component's schema must
///   have equal `fields()` on both sides.
/// - **processor → sink**: the sink's component must be one the upstream
///   declares, and the two schemas for it must have equal `fields()`.
///
/// An empty `declared_components()` on either side of an edge opts that edge
/// out of every check above: a runtime that describes its components lazily,
/// or a test pipeline with none, does not participate in the comparison.
///
/// Finally, every processor with at least one inbound edge must have every
/// declared component delivered **or produced**. A processor inbound edge
/// delivers the whole set (the superset rule above guarantees it); when every
/// inbound edge is a source edge instead, each declared component must be
/// delivered by some source or consumed by some outbound edge: a sink's
/// component or a downstream processor's declared set. A component that is
/// neither delivered nor consumed by any outbound edge is a dead declaration
/// and an error. The produced case is what lets a windowing processor declare
/// the result component its outbound sinks read, which no inbound stream
/// carries. A processor with no inbound edge is an entry point and is exempt:
/// it starts from an empty dataset with every component at zero rows, which is
/// self-consistent.
///
/// Two sources feeding the same component of one processor is allowed: only
/// one component grows, so the dataset stays consistent. Two sources feeding
/// *different* components of one processor is allowed by the coverage rule
/// but only stays consistent while the two produce equal row counts per
/// iteration; an unequal iteration surfaces as the guest's existing
/// `Dataset::read_ipc` row-count error naming the component. That case is not
/// statically decidable and is not checked here.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] naming the workflow, the link and the
/// offending component on the first violation.
pub fn validate_workflow_graph(workflow_id: &str, nodes: &[BuiltNode]) -> SaciResult<()> {
    // Precomputed once per processor node, so an edge touching a fan-out or
    // fan-in node several times does not repeat the runtime call.
    let declared: Vec<Option<Vec<String>>> = nodes
        .iter()
        .map(|node| match &node.kind {
            BuiltNodeKind::Processor { runtime, .. } => Some(
                runtime
                    .declared_components()
                    .into_iter()
                    .map(str::to_string)
                    .collect(),
            ),
            _ => None,
        })
        .collect();
    let templates: Vec<Option<Dataset>> = nodes
        .iter()
        .map(|node| match &node.kind {
            BuiltNodeKind::Processor { runtime, .. } => Some(runtime.template_dataset()),
            _ => None,
        })
        .collect();

    let mut inbound: Vec<Vec<usize>> = vec![Vec::new(); nodes.len()];
    for (i, node) in nodes.iter().enumerate() {
        for edge in &node.downstream {
            inbound[edge.node].push(i);
        }
    }

    for (i, node) in nodes.iter().enumerate() {
        for (edge_idx, edge) in node.downstream.iter().enumerate() {
            let d = edge.node;
            let evolution = node.edge_evolution(edge_idx);
            validate_edge(
                workflow_id,
                nodes,
                &declared,
                &templates,
                i,
                d,
                edge.branch.as_deref(),
                evolution,
            )?;
            validate_edge_partition_keys(workflow_id, nodes, &declared, &templates, i, edge)?;
            validate_partitioned_edge_components(workflow_id, nodes, &declared, i, edge)?;
        }
    }

    for (i, node) in nodes.iter().enumerate() {
        if matches!(node.kind, BuiltNodeKind::Processor { .. }) {
            validate_processor_coverage(workflow_id, nodes, &declared, &inbound, i)?;
        }
    }

    #[cfg(feature = "windows")]
    for (i, node) in nodes.iter().enumerate() {
        if let Some(window) = &node.window {
            validate_window(
                workflow_id,
                nodes,
                &declared,
                &templates,
                &inbound,
                i,
                window,
            )?;
        }
    }

    Ok(())
}

/// Verify a windowed processor's declaration against its inbound streams: every
/// component delivered to the node must carry the window's `time_field`, and
/// that field must be a type the host watermark tracker can read (Int64
/// milliseconds or an Arrow timestamp type).
///
/// The window block is a promise about the merged stream: the host advances
/// the node's watermark from the time column of all inbound data, so a stream
/// that lacks the field would silently never advance it. A processor with no
/// inbound edge (an entry point) skips the check: its data comes from its own
/// systems, and the host only tracks watermarks for nodes with inbound data.
///
/// A runtime that declares no components opts the node out of the check, the
/// same way an empty `declared_components()` opts its edges out of the schema
/// checks.
#[cfg(feature = "windows")]
fn validate_window(
    workflow_id: &str,
    nodes: &[BuiltNode],
    declared: &[Option<Vec<String>>],
    templates: &[Option<Dataset>],
    inbound: &[Vec<usize>],
    idx: usize,
    window: &super::config::WindowConfig,
) -> SaciResult<()> {
    use arrow_schema::DataType;

    let ins = &inbound[idx];
    if ins.is_empty() {
        return Ok(());
    }
    if declared[idx].as_ref().is_none_or(Vec::is_empty) {
        return Ok(());
    }

    // Every component the inbound links deliver, paired with the schema the
    // delivering side declared. A processor inbound delivers the whole
    // downstream declared set (the superset rule); a source inbound delivers
    // its one component.
    let mut delivered: Vec<(String, arrow_schema::Fields)> = Vec::new();
    for &i in ins {
        match &nodes[i].kind {
            BuiltNodeKind::Source(source) => {
                let component = nodes[i]
                    .component
                    .expect("a source node always declares its component")
                    .to_string();
                delivered.push((component, source.schema().fields().clone()));
            }
            BuiltNodeKind::Processor { .. } => {
                let up_declared = declared[i].as_ref().expect("processor node");
                let up_template = templates[i].as_ref().expect("processor node");
                let idx_is_operator = nodes[idx].connector.starts_with("operator:");
                let idx_declared = declared[idx].as_ref().expect("processor node");
                for component in up_declared {
                    if idx_is_operator && !idx_declared.iter().any(|c| c == component) {
                        continue;
                    }
                    let Some(fields) = output_fields_of(up_template, component) else {
                        continue;
                    };
                    delivered.push((component.clone(), fields));
                }
            }
            BuiltNodeKind::Sink(_) => unreachable!("a sink is never a link source"),
        }
    }

    for (component, fields) in &delivered {
        let Some(field) = fields
            .iter()
            .find(|f| f.name() == window.time_field.as_str())
        else {
            return Err(SaciError::configuration(format!(
                "workflow '{workflow_id}': processor '{}' declares window time_field '{}' \
                 but component '{component}' delivered by an inbound link has no such field",
                nodes[idx].id, window.time_field
            )));
        };
        match field.data_type() {
            DataType::Int64 | DataType::Timestamp(_, _) => {}
            other => {
                return Err(SaciError::configuration(format!(
                    "workflow '{workflow_id}': processor '{}' declares window time_field \
                     '{}' on component '{component}' as {other:?}, but the host watermark \
                     tracker reads Int64 milliseconds or an Arrow timestamp type",
                    nodes[idx].id, window.time_field
                )));
            }
        }
        if nodes[idx].connector.starts_with("operator:") {
            for key in &window.key_fields {
                if !fields.iter().any(|f| f.name() == key.as_str()) {
                    return Err(SaciError::configuration(format!(
                        "workflow '{workflow_id}': processor '{}' declares window key_field '{key}' \
                         but component '{component}' delivered by an inbound link has no such field",
                        nodes[idx].id
                    )));
                }
            }
        }
    }

    Ok(())
}

/// The Arrow fields registered for `component` in `dataset`, if any.
///
/// Compares `fields()`, not whole `Schema`s: that is exactly what
/// `Dataset::append_record_batch` compares at run time, and schema metadata
/// legitimately differs between a source's and a processor's idea of the same
/// component.
fn fields_of(dataset: &Dataset, component: &str) -> Option<Fields> {
    dataset.schemas().get(component).map(|s| s.fields().clone())
}

/// Output fields an upstream processor emits for `component` (honouring
/// in-place schema mutations recorded via `set_output_schema`).
fn output_fields_of(dataset: &Dataset, component: &str) -> Option<Fields> {
    dataset.output_schema(component).map(|s| s.fields().clone())
}

fn schemas_agree(
    upstream: &Fields,
    downstream: &Fields,
    evolution: EvolutionPolicy,
) -> Result<(), String> {
    if upstream == downstream {
        return Ok(());
    }
    if evolution.is_strict() {
        return Err(String::new());
    }
    let up = Schema::new(upstream.to_vec());
    let down = Schema::new(downstream.to_vec());
    check_schema_compatibility(&up, &down, evolution).map_err(|e| e.message())
}

fn with_quality_diagnostic_fields(fields: &Fields) -> Fields {
    use arrow_schema::{DataType, Field};
    let mut out: Vec<std::sync::Arc<Field>> = fields.iter().cloned().collect();
    for name in ["__dq_rule", "__dq_column", "__dq_reason"] {
        if !out.iter().any(|f| f.name() == name) {
            out.push(std::sync::Arc::new(Field::new(name, DataType::Utf8, false)));
        }
    }
    Fields::from(out)
}

#[allow(clippy::too_many_arguments)]
fn validate_edge(
    workflow_id: &str,
    nodes: &[BuiltNode],
    declared: &[Option<Vec<String>>],
    templates: &[Option<Dataset>],
    from: usize,
    to: usize,
    branch: Option<&str>,
    evolution: EvolutionPolicy,
) -> SaciResult<()> {
    let from_node = &nodes[from];
    let to_node = &nodes[to];

    match (&from_node.kind, &to_node.kind) {
        (BuiltNodeKind::Source(source), BuiltNodeKind::Processor { .. }) => {
            let component = from_node
                .component
                .expect("a source node always declares its component");
            let proc_declared = declared[to].as_ref().expect("processor node");
            if proc_declared.is_empty() {
                return Ok(());
            }
            if !proc_declared.iter().any(|c| c == component) {
                return Err(SaciError::configuration(format!(
                    "workflow '{workflow_id}': link '{}' -> '{}': processor '{}' does not \
                     declare component '{component}', which source '{}' produces",
                    from_node.id, to_node.id, to_node.id, from_node.id
                )));
            }
            let proc_template = templates[to].as_ref().expect("processor node");
            if let Some(proc_fields) = fields_of(proc_template, component)
                && let Err(reason) =
                    schemas_agree(source.schema().fields(), &proc_fields, evolution)
            {
                let suffix = if reason.is_empty() {
                    String::new()
                } else {
                    format!(" ({reason})")
                };
                return Err(SaciError::configuration(format!(
                    "workflow '{workflow_id}': link '{}' -> '{}': component '{component}' \
                     schema differs between source '{}' and processor '{}'{suffix}",
                    from_node.id, to_node.id, from_node.id, to_node.id
                )));
            }
        }
        (BuiltNodeKind::Source(source), BuiltNodeKind::Sink(sink)) => {
            if let Err(reason) =
                schemas_agree(source.schema().fields(), sink.schema().fields(), evolution)
            {
                let suffix = if reason.is_empty() {
                    String::new()
                } else {
                    format!(" ({reason})")
                };
                return Err(SaciError::configuration(format!(
                    "workflow '{workflow_id}': link '{}' -> '{}': source and sink schemas \
                     differ; a source-to-sink link has no processor to reconcile them{suffix}",
                    from_node.id, to_node.id
                )));
            }
        }
        (BuiltNodeKind::Processor { .. }, BuiltNodeKind::Processor { .. }) => {
            let up = declared[from].as_ref().expect("processor node");
            let down = declared[to].as_ref().expect("processor node");
            if up.is_empty() || down.is_empty() {
                return Ok(());
            }
            let up_template = templates[from].as_ref().expect("processor node");
            let down_template = templates[to].as_ref().expect("processor node");
            let to_is_operator = to_node.connector.starts_with("operator:");
            for component in down {
                if !up.iter().any(|c| c == component) {
                    if to_is_operator {
                        continue;
                    }
                    return Err(SaciError::configuration(format!(
                        "workflow '{workflow_id}': link '{}' -> '{}': processor '{}' declares \
                         component '{component}', which upstream processor '{}' does not; a \
                         processor-to-processor link must deliver every component the \
                         downstream processor declares",
                        from_node.id, to_node.id, to_node.id, from_node.id
                    )));
                }
                let up_fields = output_fields_of(up_template, component);
                let down_fields = fields_of(down_template, component);
                match (up_fields, down_fields) {
                    (Some(u), Some(d)) => {
                        let diag_ok = matches!(
                            from_node.connector.as_str(),
                            "operator:quality" | "operator:assert"
                        ) && branch == Some("quarantine")
                            && schemas_agree(&with_quality_diagnostic_fields(&u), &d, evolution)
                                .is_ok();
                        if !diag_ok && let Err(reason) = schemas_agree(&u, &d, evolution) {
                            let suffix = if reason.is_empty() {
                                String::new()
                            } else {
                                format!(" ({reason})")
                            };
                            return Err(SaciError::configuration(format!(
                                "workflow '{workflow_id}': link '{}' -> '{}': component \
                                 '{component}' schema differs between processor '{}' and \
                                 processor '{}'{suffix}",
                                from_node.id, to_node.id, from_node.id, to_node.id
                            )));
                        }
                    }
                    (None, None) => {}
                    _ => {
                        return Err(SaciError::configuration(format!(
                            "workflow '{workflow_id}': link '{}' -> '{}': component '{component}' \
                             schema differs between processor '{}' and processor '{}'",
                            from_node.id, to_node.id, from_node.id, to_node.id
                        )));
                    }
                }
            }
        }
        (BuiltNodeKind::Processor { .. }, BuiltNodeKind::Sink(sink)) => {
            let component = to_node
                .component
                .expect("a sink node always declares its component");
            let up = declared[from].as_ref().expect("processor node");
            if up.is_empty() {
                return Ok(());
            }
            if !up.iter().any(|c| c == component) {
                return Err(SaciError::configuration(format!(
                    "workflow '{workflow_id}': link '{}' -> '{}': processor '{}' does not \
                     declare component '{component}', which sink '{}' reads",
                    from_node.id, to_node.id, from_node.id, to_node.id
                )));
            }
            let up_template = templates[from].as_ref().expect("processor node");
            if let Some(up_fields) = output_fields_of(up_template, component) {
                let diag_ok = matches!(
                    from_node.connector.as_str(),
                    "operator:quality" | "operator:assert"
                ) && branch == Some("quarantine")
                    && schemas_agree(
                        &with_quality_diagnostic_fields(&up_fields),
                        sink.schema().fields(),
                        evolution,
                    )
                    .is_ok();
                if !diag_ok
                    && let Err(reason) =
                        schemas_agree(&up_fields, sink.schema().fields(), evolution)
                {
                    let suffix = if reason.is_empty() {
                        String::new()
                    } else {
                        format!(" ({reason})")
                    };
                    return Err(SaciError::configuration(format!(
                        "workflow '{workflow_id}': link '{}' -> '{}': component '{component}' \
                         schema differs between processor '{}' and sink '{}'{suffix}",
                        from_node.id, to_node.id, from_node.id, to_node.id
                    )));
                }
            }
        }
        // Every other combination (a source or sink as a link target/source
        // respectively) is rejected by `WorkflowSpec::validate`'s edge-kind
        // matrix before a `BuiltNode` graph is ever constructed; reaching one
        // here means the config was built without validating it first.
        _ => {
            return Err(SaciError::configuration(format!(
                "workflow '{workflow_id}': link '{}' -> '{}' connects node kinds a validated \
                 workflow cannot produce; validate the config before building it",
                from_node.id, to_node.id
            )));
        }
    }

    Ok(())
}

fn validate_edge_partition_keys(
    workflow_id: &str,
    nodes: &[BuiltNode],
    declared: &[Option<Vec<String>>],
    templates: &[Option<Dataset>],
    from: usize,
    edge: &super::builder::BuiltEdge,
) -> SaciResult<()> {
    let Some(crate::partition::PartitionMode::Hash { keys }) = &edge.partition_by else {
        return Ok(());
    };
    let from_node = &nodes[from];
    let to = edge.node;
    let to_node = &nodes[to];

    let mut candidate_schemas: Vec<(String, arrow_schema::Fields)> = Vec::new();
    match (&from_node.kind, &to_node.kind) {
        (BuiltNodeKind::Source(source), _) => {
            let component = from_node
                .component
                .expect("a source node always declares its component")
                .to_string();
            candidate_schemas.push((component, source.schema().fields().clone()));
        }
        (BuiltNodeKind::Processor { .. }, BuiltNodeKind::Sink(sink)) => {
            let component = to_node
                .component
                .expect("a sink node always declares its component");
            let up_fields = templates[from]
                .as_ref()
                .and_then(|t| output_fields_of(t, component));
            let fields = up_fields.unwrap_or_else(|| sink.schema().fields().clone());
            candidate_schemas.push((component.to_string(), fields));
        }
        (BuiltNodeKind::Processor { .. }, BuiltNodeKind::Processor { .. }) => {
            let up_template = templates[from].as_ref();
            let down_template = templates[to].as_ref();
            let components = processor_link_components(declared, from, to);
            for component in components {
                let fields = up_template
                    .and_then(|t| output_fields_of(t, component))
                    .or_else(|| down_template.and_then(|t| fields_of(t, component)));
                if let Some(fields) = fields {
                    candidate_schemas.push((component.clone(), fields));
                }
            }
        }
        _ => {}
    }

    for (component, fields) in &candidate_schemas {
        let diag_ok_fields = if matches!(
            from_node.connector.as_str(),
            "operator:quality" | "operator:assert"
        ) && edge.branch.as_deref() == Some("quarantine")
        {
            Some(with_quality_diagnostic_fields(fields))
        } else {
            None
        };
        let active_fields = diag_ok_fields.as_ref().unwrap_or(fields);
        for key in keys {
            if !active_fields.iter().any(|f| f.name() == key.as_str()) {
                return Err(SaciError::configuration(format!(
                    "workflow '{workflow_id}': link '{}' -> '{}': partition_by column '{key}' not found in component '{component}' schema",
                    from_node.id, to_node.id
                )));
            }
        }
    }

    Ok(())
}

/// The components a link between two processors carries: what both declare,
/// or what the one that declares any declares.
fn processor_link_components(
    declared: &[Option<Vec<String>>],
    from: usize,
    to: usize,
) -> Vec<&String> {
    let up = declared[from].as_deref().unwrap_or(&[]);
    let down = declared[to].as_deref().unwrap_or(&[]);
    if !up.is_empty() && !down.is_empty() {
        down.iter().filter(|c| up.contains(c)).collect()
    } else if !up.is_empty() {
        up.iter().collect()
    } else {
        down.iter().collect()
    }
}

/// A `partition_by` link between two processors carries exactly one
/// component: each component is routed and delivered on its own, so a second
/// one would reach the receiver paired with rows of other entities.
fn validate_partitioned_edge_components(
    workflow_id: &str,
    nodes: &[BuiltNode],
    declared: &[Option<Vec<String>>],
    from: usize,
    edge: &super::builder::BuiltEdge,
) -> SaciResult<()> {
    let (from_node, to_node) = (&nodes[from], &nodes[edge.node]);
    if edge.partition_by.is_none()
        || !matches!(from_node.kind, BuiltNodeKind::Processor { .. })
        || !matches!(to_node.kind, BuiltNodeKind::Processor { .. })
    {
        return Ok(());
    }
    let components = processor_link_components(declared, from, edge.node);
    if components.len() > 1 {
        let list = components
            .iter()
            .map(|c| c.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        return Err(SaciError::configuration(format!(
            "workflow '{workflow_id}': link '{}' -> '{}': partition_by carries {} components \
             ({list}); a partitioned link between processors must carry exactly one component",
            from_node.id,
            to_node.id,
            components.len()
        )));
    }
    Ok(())
}

fn validate_processor_coverage(
    workflow_id: &str,
    nodes: &[BuiltNode],
    declared: &[Option<Vec<String>>],
    inbound: &[Vec<usize>],
    idx: usize,
) -> SaciResult<()> {
    let ins = &inbound[idx];
    if ins.is_empty() {
        // No inbound edge: an entry point, starting from an empty dataset.
        return Ok(());
    }
    let declared_components = declared[idx].as_ref().expect("processor node");
    if declared_components.is_empty() {
        return Ok(());
    }

    // A processor inbound edge already delivers the whole declared set (the
    // superset rule in `validate_edge` guarantees it), so only an
    // all-sources fan-in (or an `operator:` node) needs its union checked against
    // the declared set.
    let has_processor_inbound = ins
        .iter()
        .any(|&i| matches!(nodes[i].kind, BuiltNodeKind::Processor { .. }));
    if has_processor_inbound && !nodes[idx].connector.starts_with("operator:") {
        return Ok(());
    }

    let mut delivered: HashSet<&str> = HashSet::new();
    for &i in ins {
        match &nodes[i].kind {
            BuiltNodeKind::Source(_) => {
                if let Some(component) = nodes[i].component {
                    delivered.insert(component);
                }
            }
            BuiltNodeKind::Processor { .. } => {
                if let Some(names) = declared[i].as_ref() {
                    delivered.extend(names.iter().map(String::as_str));
                }
            }
            BuiltNodeKind::Sink(_) => {}
        }
    }
    // A declared component is covered when a source delivers it *or* when the
    // processor itself produces it: a windowing processor declares the result
    // component its outbound sinks read (`WindowTotal`), which no inbound
    // stream carries. "Produced" means an outbound edge names it: a sink
    // node's component, or a downstream processor's declared set. A component
    // that is neither delivered nor consumed by any outbound edge is still a
    // dead declaration and still an error.
    let mut produced: HashSet<&str> = HashSet::new();
    for edge in &nodes[idx].downstream {
        match &nodes[edge.node].kind {
            BuiltNodeKind::Sink(_) => {
                if let Some(component) = nodes[edge.node].component {
                    produced.insert(component);
                }
            }
            BuiltNodeKind::Processor { .. } => {
                if let Some(names) = declared[edge.node].as_ref() {
                    produced.extend(names.iter().map(String::as_str));
                }
            }
            BuiltNodeKind::Source(_) => {}
        }
    }
    for component in declared_components {
        if !delivered.contains(component.as_str()) && !produced.contains(component.as_str()) {
            return Err(SaciError::configuration(format!(
                "workflow '{workflow_id}': processor '{}' declares component '{component}' but \
                 no inbound link delivers it and no outbound edge consumes it",
                nodes[idx].id
            )));
        }
    }
    Ok(())
}

/// Verify that the runtime's Arrow schema fingerprint matches the one recorded
/// by this node's persisted checkpoints.
///
/// `runtime` is `runtime.template_dataset().schemas().fingerprint()`, the same
/// `u32` a WASM processor reports as `pipeline-descriptor.schema-fingerprint` (the
/// processor formats it as 8-char hex; the value is identical). `persisted` is
/// [`CheckpointStore::persisted_schema_id`](crate::distributed::checkpoint::CheckpointStore::persisted_schema_id),
/// which is `None` on a node with no state yet.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] when both are present and differ: the
/// persisted checkpoints describe a different schema shape than the pipeline
/// about to resume from them, so resuming would silently mix layouts.
pub fn validate_schema_fingerprint(runtime: u32, persisted: Option<u32>) -> SaciResult<()> {
    match persisted {
        None => Ok(()),
        Some(stored) if stored == runtime => Ok(()),
        Some(stored) => Err(SaciError::configuration(format!(
            "schema fingerprint mismatch: the pipeline declares {runtime:08x} but this \
             node's persisted checkpoints were written with {stored:08x}. The deployed \
             pipeline's component schemas changed. Either restore the previous pipeline \
             or clear node.data_dir before starting with the new schema."
        ))),
    }
}

/// Refuse a config declaring a capability this binary was not built with,
/// naming the feature that supplies it.
///
/// Four declarations name a build capability rather than a registry entry: a
/// `wasm` node needs `--features wasm-host`, a `plugin` node `--features plugin-host`,
/// a `window` block on either `--features windows`, and `mode "cluster"`
/// `--features service-cluster`. All four parse in every build,
/// deliberately, so the refusal can say which flag is missing instead of
/// reporting an unknown key or a mode that quietly does nothing.
///
/// The checks read `cfg!` rather than carrying `#[cfg]` arms, so every
/// producer stays compiled and reachable in every build and the whole
/// function is one constant-folded branch per capability in a build that has
/// them all.
///
/// Called by the binary's `validate` and `serve` on the loaded config, before
/// anything is built. `ServiceConfig::load` deliberately does not call it: a
/// library embedder parsing a config to inspect it is not asking whether
/// this binary can run it.
///
/// # Errors
///
/// Returns [`SaciError::Configuration`] naming the first declaration whose
/// host is absent, the host it needs, and the `--features` flag that carries
/// it.
pub fn validate_build_capabilities(config: &ServiceConfig) -> SaciResult<()> {
    if !cfg!(feature = "service-cluster") && matches!(config.mode, ServiceMode::Cluster { .. }) {
        return Err(missing_cluster_host_error());
    }

    for workflow in &config.workflows {
        if !cfg!(feature = "wasm-host")
            && let Some(spec) = workflow.wasm.first()
        {
            return Err(missing_wasm_host_error(&spec.id, &workflow.id));
        }
        if !cfg!(feature = "plugin-host")
            && let Some(spec) = workflow.plugin.first()
        {
            return Err(missing_plugin_host_error(&spec.id, &workflow.id));
        }
        if !cfg!(feature = "windows") {
            if let Some(spec) = workflow.wasm.iter().find(|s| s.window.is_some()) {
                return Err(missing_windows_engine_error("wasm", &spec.id, &workflow.id));
            }
            if let Some(spec) = workflow.plugin.iter().find(|s| s.window.is_some()) {
                return Err(missing_windows_engine_error(
                    "plugin",
                    &spec.id,
                    &workflow.id,
                ));
            }
            if let Some(spec) = workflow.operator.iter().find(|s| s.window.is_some()) {
                return Err(missing_windows_engine_error(
                    "operator",
                    &spec.id,
                    &workflow.id,
                ));
            }
        }
    }

    if !cfg!(feature = "crypto") {
        if config.encryption.is_some() {
            return Err(missing_crypto_error("the config's `encryption` block"));
        }
        for workflow in &config.workflows {
            if let Some(codec) = workflow
                .codecs
                .iter()
                .find(|c| c.encryption.as_ref().is_some_and(|e| e.enabled))
            {
                return Err(missing_crypto_error(&format!(
                    "workflow '{}': codec '{}' encryption",
                    workflow.id, codec.id
                )));
            }
            if let Some(source) = workflow.sources.iter().find(|s| s.decrypt.is_some()) {
                return Err(missing_crypto_error(&format!(
                    "workflow '{}': source '{}' decrypt block",
                    workflow.id, source.id
                )));
            }
            if let Some(sink) = workflow.sinks.iter().find(|s| s.encrypt.is_some()) {
                return Err(missing_crypto_error(&format!(
                    "workflow '{}': sink '{}' encrypt block",
                    workflow.id, sink.id
                )));
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::component::Component;
    use crate::pipeline::Pipeline;
    use crate::service::builder::{BuiltWorkflow, BuiltWorkflowBuilder};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    struct Order;
    impl Component for Order {
        fn name() -> &'static str {
            "Order"
        }
        fn schema() -> Arc<Schema> {
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
        }
    }

    #[cfg(feature = "connector-channel")]
    struct OrderAlt;
    #[cfg(feature = "connector-channel")]
    impl Component for OrderAlt {
        fn name() -> &'static str {
            "Order"
        }
        fn schema() -> Arc<Schema> {
            Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]))
        }
    }

    #[cfg(feature = "connector-channel")]
    fn order_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    #[cfg(feature = "connector-channel")]
    fn source_node(id: &str, component: &'static str, schema: Arc<Schema>) -> BuiltNode {
        use crate::connector::channel::ChannelSource;
        let (src, _tx) = ChannelSource::new(schema, 1);
        lone_node(BuiltWorkflow::builder("w").source(id, component, src))
    }

    #[cfg(feature = "connector-channel")]
    fn sink_node(id: &str, component: &'static str, schema: Arc<Schema>) -> BuiltNode {
        use crate::connector::channel::ChannelSink;
        let (sink, _rx) = ChannelSink::new(schema, 1);
        lone_node(BuiltWorkflow::builder("w").sink(id, component, sink))
    }

    fn processor_node(id: &str, pipeline: Pipeline) -> BuiltNode {
        lone_node(BuiltWorkflow::builder("w").processor(id, pipeline))
    }

    /// The one node of a single-node workflow, so a test can wire its
    /// `downstream` by hand.
    fn lone_node(builder: BuiltWorkflowBuilder) -> BuiltNode {
        builder
            .build()
            .expect("a one-node workflow assembles")
            .nodes
            .remove(0)
    }

    #[cfg(feature = "connector-channel")]
    #[test]
    fn source_straight_to_sink_with_matching_schemas_is_valid() {
        let mut src = source_node("in", "Order", order_schema());
        src.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let sink = sink_node("out", "Order", order_schema());
        validate_workflow_graph("w", &[src, sink]).expect("matching schemas");
    }

    #[cfg(feature = "connector-channel")]
    #[test]
    fn source_straight_to_sink_with_differing_schemas_is_rejected() {
        let other_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let mut src = source_node("in", "Order", order_schema());
        src.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let sink = sink_node("out", "Order", other_schema);
        let err = validate_workflow_graph("w", &[src, sink]).unwrap_err();
        assert_eq!(err.category(), "configuration");
        assert!(err.message().contains("schemas"), "{err}");
    }

    #[cfg(feature = "connector-channel")]
    #[test]
    fn source_to_processor_missing_declared_component_is_rejected() {
        let mut pipeline = Pipeline::new("p");
        pipeline.data_mut().register::<Order>().unwrap();
        // The source claims to feed "Nonexistent", which the processor never declares.
        let mut src = source_node("in", "Nonexistent", order_schema());
        src.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let proc = processor_node("p", pipeline);
        let err = validate_workflow_graph("w", &[src, proc]).unwrap_err();
        assert!(err.message().contains("Nonexistent"), "{err}");
    }

    #[cfg(feature = "connector-channel")]
    #[test]
    fn source_to_processor_with_matching_component_and_schema_is_valid() {
        let mut pipeline = Pipeline::new("p");
        pipeline.data_mut().register::<Order>().unwrap();
        let mut src = source_node("in", "Order", order_schema());
        src.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let proc = processor_node("p", pipeline);
        validate_workflow_graph("w", &[src, proc]).expect("matching component and schema");
    }

    #[cfg(feature = "connector-channel")]
    #[test]
    fn source_to_processor_with_schema_mismatch_is_rejected() {
        let mut pipeline = Pipeline::new("p");
        pipeline.data_mut().register::<OrderAlt>().unwrap();
        let mut src = source_node("in", "Order", order_schema());
        src.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let proc = processor_node("p", pipeline);
        let err = validate_workflow_graph("w", &[src, proc]).unwrap_err();
        assert!(err.message().contains("schema"), "{err}");
    }

    #[test]
    fn processor_to_processor_superset_is_valid() {
        let mut upstream = Pipeline::new("up");
        upstream.data_mut().register::<Order>().unwrap();
        let mut downstream = Pipeline::new("down");
        downstream.data_mut().register::<Order>().unwrap();

        let mut up_node = processor_node("up", upstream);
        up_node.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let down_node = processor_node("down", downstream);
        validate_workflow_graph("w", &[up_node, down_node]).expect("identical single component");
    }

    #[test]
    fn processor_to_processor_missing_component_is_rejected() {
        let mut upstream = Pipeline::new("up");
        // Non-empty but not "Order": an empty `declared_components()` opts
        // the edge out of every check, so upstream must declare something
        // else to exercise the superset rule rather than the empty-set one.
        upstream
            .data_mut()
            .register_schema(
                "Invoice",
                Arc::new(Schema::new(vec![Field::new(
                    "total",
                    DataType::Float64,
                    false,
                )])),
            )
            .unwrap();
        let mut downstream = Pipeline::new("down");
        downstream.data_mut().register::<Order>().unwrap();

        let mut up_node = processor_node("up", upstream);
        up_node.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let down_node = processor_node("down", downstream);
        let err = validate_workflow_graph("w", &[up_node, down_node]).unwrap_err();
        assert!(err.message().contains("Order"), "{err}");
    }

    #[cfg(feature = "connector-channel")]
    #[test]
    fn processor_to_sink_with_matching_component_is_valid() {
        let mut pipeline = Pipeline::new("p");
        pipeline.data_mut().register::<Order>().unwrap();
        let mut proc = processor_node("p", pipeline);
        proc.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let sink = sink_node("out", "Order", order_schema());
        validate_workflow_graph("w", &[proc, sink]).expect("matching component and schema");
    }

    #[cfg(feature = "connector-channel")]
    #[test]
    fn processor_to_sink_missing_component_is_rejected() {
        let mut pipeline = Pipeline::new("p");
        pipeline.data_mut().register::<Order>().unwrap();
        let mut proc = processor_node("p", pipeline);
        proc.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let sink = sink_node("out", "Invoice", order_schema());
        let err = validate_workflow_graph("w", &[proc, sink]).unwrap_err();
        assert!(err.message().contains("Invoice"), "{err}");
    }

    #[test]
    fn entry_point_processor_with_no_inbound_edge_needs_no_coverage() {
        let mut pipeline = Pipeline::new("p");
        pipeline.data_mut().register::<Order>().unwrap();
        let proc = processor_node("p", pipeline);
        validate_workflow_graph("w", &[proc]).expect("entry point is exempt from coverage");
    }

    #[cfg(feature = "connector-channel")]
    #[test]
    fn processor_fed_by_a_source_missing_a_declared_component_is_rejected() {
        let mut pipeline = Pipeline::new("p");
        pipeline.data_mut().register::<Order>().unwrap();
        pipeline
            .data_mut()
            .register_schema(
                "Invoice",
                Arc::new(Schema::new(vec![Field::new(
                    "total",
                    DataType::Float64,
                    false,
                )])),
            )
            .unwrap();

        let mut src = source_node("in", "Order", order_schema());
        src.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let proc = processor_node("p", pipeline);
        let err = validate_workflow_graph("w", &[src, proc]).unwrap_err();
        assert!(
            err.message().contains("Invoice") && err.message().contains("no inbound link"),
            "{err}"
        );
    }

    #[cfg(feature = "connector-channel")]
    #[test]
    fn empty_declared_components_opts_the_edge_out_of_every_check() {
        let pipeline = Pipeline::new("p");
        let other_schema = Arc::new(Schema::new(vec![Field::new(
            "whatever",
            DataType::Boolean,
            false,
        )]));
        let mut src = source_node("in", "Anything", other_schema);
        src.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let proc = processor_node("p", pipeline);
        validate_workflow_graph("w", &[src, proc])
            .expect("a runtime with no declared components opts out");
    }

    #[test]
    fn test_fingerprint_passes_on_a_fresh_node() {
        validate_schema_fingerprint(0xdead_beef, None)
            .expect("a node with no persisted state has nothing to conflict with");
    }

    #[test]
    fn test_fingerprint_passes_when_it_matches() {
        validate_schema_fingerprint(0xdead_beef, Some(0xdead_beef)).expect("same shape resumes");
    }

    #[test]
    fn test_fingerprint_mismatch_is_rejected() {
        let err = validate_schema_fingerprint(0x0000_0001, Some(0x0000_0002))
            .expect_err("a redeployed pipeline must not resume against foreign state");
        assert_eq!(err.category(), "configuration");
        let msg = err.to_string();
        assert!(
            msg.contains("00000001"),
            "must name the pipeline's own: {msg}"
        );
        assert!(
            msg.contains("00000002"),
            "must name the persisted one: {msg}"
        );
        assert!(
            msg.contains("data_dir"),
            "must tell the operator what to do: {msg}"
        );
    }

    /// The result-component schema the coverage tests reuse.
    #[cfg(feature = "connector-channel")]
    fn window_total_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new(
            "window_id",
            DataType::Int64,
            false,
        )]))
    }

    /// A source-fed processor may declare a component that no source delivers
    /// when an outbound sink consumes it: the windowing case, where N input
    /// rows reduce to M result rows in a separate component.
    #[cfg(feature = "connector-channel")]
    #[test]
    fn output_component_consumed_by_a_sink_is_covered() {
        let mut pipeline = Pipeline::new("p");
        pipeline.data_mut().register::<Order>().unwrap();
        pipeline
            .data_mut()
            .register_schema("WindowTotal", window_total_schema())
            .unwrap();

        let mut src = source_node("in", "Order", order_schema());
        src.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let mut proc = processor_node("p", pipeline);
        proc.downstream.push(BuiltEdge {
            node: 2,
            branch: None,
            partition_by: None,
        });
        let sink = sink_node("out", "WindowTotal", window_total_schema());
        validate_workflow_graph("w", &[src, proc, sink])
            .expect("an outbound sink covers the produced component");
    }

    /// A declared component that is neither delivered nor consumed by any
    /// outbound edge is still a dead declaration and still an error.
    #[cfg(feature = "connector-channel")]
    #[test]
    fn component_neither_delivered_nor_consumed_is_rejected() {
        let mut pipeline = Pipeline::new("p");
        pipeline.data_mut().register::<Order>().unwrap();
        pipeline
            .data_mut()
            .register_schema(
                "Ghost",
                Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)])),
            )
            .unwrap();

        let mut src = source_node("in", "Order", order_schema());
        src.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let proc = processor_node("p", pipeline);
        let err = validate_workflow_graph("w", &[src, proc]).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("Ghost"), "got: {msg}");
        assert!(msg.contains("no inbound link delivers it"), "got: {msg}");
    }

    // ── Windowing validation ────────────────────────────────────────────────

    #[cfg(feature = "windows")]
    fn timestamp_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("timestamp_ms", DataType::Int64, false),
            Field::new("id", DataType::Int64, false),
        ]))
    }

    #[cfg(feature = "windows")]
    fn window() -> super::super::config::WindowConfig {
        use crate::window::WindowSpec;
        super::super::config::WindowConfig {
            spec: WindowSpec::tumbling(30_000),
            time_field: "timestamp_ms".to_string(),
            key_fields: Vec::new(),
            allowed_lateness_ms: 0,
        }
    }

    /// A processor whose window time field is missing from a delivered
    /// component must be rejected at load time: the host would never be able
    /// to advance the node's watermark from that stream.
    #[cfg(all(feature = "windows", feature = "connector-channel"))]
    #[test]
    fn window_time_field_missing_from_a_source_component_is_rejected() {
        let mut pipeline = Pipeline::new("p");
        pipeline.data_mut().register::<Order>().unwrap();
        let mut src = source_node("in", "Order", order_schema());
        src.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let mut proc = processor_node("p", pipeline);
        proc.window = Some(window());
        let err = validate_workflow_graph("w", &[src, proc]).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("timestamp_ms"), "got: {msg}");
        assert!(msg.contains("no such field"), "got: {msg}");
    }

    /// Every delivered component must carry the window's time field; when all
    /// of them do, the node validates.
    #[cfg(all(feature = "windows", feature = "connector-channel"))]
    #[test]
    fn window_time_field_present_on_all_delivered_components_is_valid() {
        let mut pipeline = Pipeline::new("p");
        pipeline
            .data_mut()
            .register_schema("Order", timestamp_schema())
            .unwrap();
        let mut src = source_node("in", "Order", timestamp_schema());
        src.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let mut proc = processor_node("p", pipeline);
        proc.window = Some(window());
        validate_workflow_graph("w", &[src, proc]).expect("time field present everywhere");
    }

    /// A processor-to-processor fan-in: the window's time field is checked
    /// against the upstream's declared components, not just against sources.
    #[cfg(feature = "windows")]
    #[test]
    fn window_time_field_is_checked_on_processor_inbound_components() {
        let mut upstream = Pipeline::new("up");
        upstream
            .data_mut()
            .register_schema("Order", timestamp_schema())
            .unwrap();
        let mut down = Pipeline::new("down");
        down.data_mut()
            .register_schema("Order", timestamp_schema())
            .unwrap();

        let mut up_node = processor_node("up", upstream);
        up_node.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let mut down_node = processor_node("down", down);
        down_node.window = Some(window());
        validate_workflow_graph("w", &[up_node, down_node])
            .expect("processor-delivered component carries the time field");

        // The same shape without the time field is rejected: both sides
        // agree on Order's schema (so the schema check passes), but neither
        // carries the window's time field.
        let mut upstream = Pipeline::new("up");
        upstream.data_mut().register::<Order>().unwrap();
        let mut down = Pipeline::new("down");
        down.data_mut().register::<Order>().unwrap();

        let mut up_node = processor_node("up", upstream);
        up_node.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let mut down_node = processor_node("down", down);
        down_node.window = Some(window());
        let err = validate_workflow_graph("w", &[up_node, down_node]).unwrap_err();
        assert!(err.to_string().contains("timestamp_ms"), "got: {err}");
    }

    /// An entry-point processor (no inbound links) skips the time-field
    /// check: its data comes from its own systems.
    #[cfg(feature = "windows")]
    #[test]
    fn window_on_an_entry_point_processor_needs_no_time_field() {
        let mut pipeline = Pipeline::new("p");
        pipeline.data_mut().register::<Order>().unwrap();
        let mut proc = processor_node("p", pipeline);
        proc.window = Some(window());
        validate_workflow_graph("w", &[proc]).expect("no inbound stream, no check");
    }

    #[cfg(not(feature = "crypto"))]
    #[test]
    fn crypto_blocks_are_refused_without_the_crypto_feature() {
        let kdl = r#"
            mode "standalone"
            node id=1 data_dir="/tmp/saci-no-crypto"
            encryption active_key="k1" {
                key "k1" hex="000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
            }
            workflow "w" {
                source "in" connector="file" component="C" {
                    config path="/tmp/in.csv"
                    decrypt fields="secret"
                }
                sink "out" connector="file" component="C" {
                    config path="/tmp/out.csv"
                }
                link from="in" to="out"
            }
        "#;
        let cfg = crate::service::ServiceConfig::from_kdl(kdl).expect("parses unconditionally");
        let err = validate_build_capabilities(&cfg).expect_err("crypto feature is off");
        assert_eq!(err.category(), "configuration");
        assert!(
            err.message().contains("--features crypto"),
            "expected --features crypto hint, got: {err}"
        );
    }

    #[cfg(feature = "connector-channel")]
    #[test]
    fn schema_evolution_compatible_allows_added_nullable_and_widened_columns() {
        let wide_src_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let evolved_sink_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("note", DataType::Utf8, true),
        ]));

        let mut strict_src = source_node("in", "Order", wide_src_schema.clone());
        strict_src.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        let strict_sink = sink_node("out", "Order", evolved_sink_schema.clone());
        assert!(
            validate_workflow_graph("w", &[strict_src, strict_sink]).is_err(),
            "strict evolution must reject mismatched schemas"
        );

        let mut compat_src = source_node("in", "Order", wide_src_schema);
        compat_src.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: None,
        });
        compat_src.edge_evolutions = vec![crate::schema::EvolutionPolicy::compatible()];
        let compat_sink = sink_node("out", "Order", evolved_sink_schema);
        validate_workflow_graph("w", &[compat_src, compat_sink])
            .expect("compatible evolution allows widening Int32->Int64 and adding nullable column");
    }

    #[cfg(feature = "connector-channel")]
    #[test]
    fn quality_operator_quarantine_branch_accepts_diagnostic_columns_without_quarantine_into() {
        let in_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let q_diag_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("__dq_rule", DataType::Utf8, false),
            Field::new("__dq_column", DataType::Utf8, false),
            Field::new("__dq_reason", DataType::Utf8, false),
        ]));
        let mut proc_pipeline = Pipeline::new("dq");
        proc_pipeline
            .data_mut()
            .register_schema("Order", in_schema.clone())
            .unwrap();
        let mut dq = BuiltWorkflow::builder("w")
            .processor("dq", proc_pipeline)
            .build()
            .unwrap()
            .nodes
            .remove(0);
        dq.connector = "operator:quality".to_string();
        dq.downstream.push(BuiltEdge {
            node: 1,
            branch: Some("valid".to_string()),
            partition_by: None,
        });
        dq.downstream.push(BuiltEdge {
            node: 2,
            branch: Some("quarantine".to_string()),
            partition_by: None,
        });
        let valid_sink = sink_node("valid_out", "Order", in_schema);
        let q_sink = sink_node("bad_out", "Order", q_diag_schema);
        validate_workflow_graph("w", &[dq, valid_sink, q_sink]).expect(
            "quarantine branch with diagnostic columns must validate without quarantine_into",
        );
    }

    #[cfg(feature = "connector-channel")]
    #[test]
    fn validate_edge_rejects_missing_partition_by_column() {
        let in_schema = Arc::new(Schema::new(vec![
            Field::new("customer_id", DataType::Utf8, false),
            Field::new("amount", DataType::Int64, false),
        ]));
        let mut src = source_node("in", "Order", in_schema.clone());
        src.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: Some(crate::partition::PartitionMode::Hash {
                keys: vec!["missing_col".to_string()],
            }),
        });
        let sink = sink_node("out", "Order", in_schema);
        let err = validate_workflow_graph("w", &[src, sink])
            .expect_err("partition_by referencing unknown column must fail validation");
        assert_eq!(err.category(), "configuration");
        assert!(
            err.to_string().contains("missing_col"),
            "unexpected error: {err}"
        );
    }

    fn hash_on(key: &str) -> Option<crate::partition::PartitionMode> {
        Some(crate::partition::PartitionMode::Hash {
            keys: vec![key.to_string()],
        })
    }

    #[cfg(feature = "connector-channel")]
    #[test]
    fn partition_by_missing_key_on_processor_to_sink_is_rejected() {
        let mut pipeline = Pipeline::new("p");
        pipeline.data_mut().register::<Order>().unwrap();
        let mut proc = processor_node("p", pipeline);
        proc.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: hash_on("missing_col"),
        });
        let sink = sink_node("out", "Order", order_schema());
        let err = validate_workflow_graph("w", &[proc, sink]).unwrap_err();
        assert!(
            err.to_string().contains(
                "link 'p' -> 'out': partition_by column 'missing_col' not found in component 'Order' schema"
            ),
            "{err}"
        );
    }

    #[test]
    fn partition_by_missing_key_on_processor_to_processor_is_rejected() {
        let mut upstream = Pipeline::new("up");
        upstream.data_mut().register::<Order>().unwrap();
        let mut downstream = Pipeline::new("down");
        downstream.data_mut().register::<Order>().unwrap();
        let mut up_node = processor_node("up", upstream);
        up_node.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: hash_on("missing_col"),
        });
        let down_node = processor_node("down", downstream);
        let err = validate_workflow_graph("w", &[up_node, down_node]).unwrap_err();
        assert!(
            err.to_string().contains(
                "link 'up' -> 'down': partition_by column 'missing_col' not found in component 'Order' schema"
            ),
            "{err}"
        );

        let mut upstream = Pipeline::new("up");
        upstream.data_mut().register::<Order>().unwrap();
        let mut downstream = Pipeline::new("down");
        downstream.data_mut().register::<Order>().unwrap();
        let mut up_node = processor_node("up", upstream);
        up_node.downstream.push(BuiltEdge {
            node: 1,
            branch: None,
            partition_by: hash_on("id"),
        });
        let down_node = processor_node("down", downstream);
        validate_workflow_graph("w", &[up_node, down_node]).expect("a present key validates");
    }

    #[cfg(feature = "connector-channel")]
    #[test]
    fn partition_by_dq_rule_on_quarantine_edge_validates() {
        let in_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut proc_pipeline = Pipeline::new("dq");
        proc_pipeline
            .data_mut()
            .register_schema("Order", in_schema.clone())
            .unwrap();
        let mut dq = processor_node("dq", proc_pipeline);
        dq.connector = "operator:quality".to_string();
        dq.downstream.push(BuiltEdge {
            node: 1,
            branch: Some("quarantine".to_string()),
            partition_by: hash_on("__dq_rule"),
        });
        let q_sink = sink_node("bad_out", "Order", in_schema);
        validate_workflow_graph("w", &[dq, q_sink])
            .expect("a quarantine edge may be keyed on a diagnostic column");
    }

    /// Each component of a partitioned link is routed on its own, so a link
    /// between processors that carries two would pair rows of different
    /// entities at the receiver; any partition mode is refused.
    #[test]
    fn partition_by_between_processors_refuses_two_components() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let pipeline = |name: &str| {
            let mut p = Pipeline::new(name);
            p.data_mut().register_schema("A", schema.clone()).unwrap();
            p.data_mut().register_schema("B", schema.clone()).unwrap();
            p
        };
        for mode in [
            hash_on("id"),
            Some(crate::partition::PartitionMode::RoundRobin),
        ] {
            let mut up_node = processor_node("up", pipeline("up"));
            up_node.downstream.push(BuiltEdge {
                node: 1,
                branch: None,
                partition_by: mode,
            });
            let down_node = processor_node("down", pipeline("down"));
            let err = validate_workflow_graph("w", &[up_node, down_node]).unwrap_err();
            let msg = err.to_string();
            assert!(
                msg.contains("link 'up' -> 'down': partition_by carries 2 components (")
                    && (msg.contains("(A, B)") || msg.contains("(B, A)"))
                    && msg.contains(
                        "a partitioned link between processors must carry exactly one component"
                    ),
                "{msg}"
            );
        }
    }
}
