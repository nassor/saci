//! `OperatorSpec` is part of the public `saci::service` API: a caller can build
//! a workflow's operator nodes in code and write them out as KDL.

#![cfg(feature = "service")]

use saci::service::{NodeConfig, OperatorSpec, RunMode, ServiceConfig, WorkflowSpec};

#[test]
fn operator_spec_is_public_and_round_trips() {
    let mut op = OperatorSpec::new("f", "filter");
    op.component = Some("Orders".to_string());
    op.config = serde_json::json!({ "where": "amount > 10.0" });

    let mut workflow = WorkflowSpec::new("wf");
    workflow.operator.push(op);
    let mut cfg = ServiceConfig::standalone(NodeConfig::new(1, "/tmp/saci"), RunMode::Once);
    cfg.workflows.push(workflow);

    let text = cfg.to_kdl().expect("to_kdl");
    let back = ServiceConfig::from_kdl(&text).expect("from_kdl");
    let ops = &back.workflows[0].operator;
    assert_eq!(ops.len(), 1, "{text}");
    let got = &ops[0];
    assert_eq!(got.id, "f");
    assert_eq!(got.kind, "filter");
    assert_eq!(got.name, None);
    assert_eq!(got.component.as_deref(), Some("Orders"));
    assert_eq!((&got.left, &got.right, &got.into), (&None, &None, &None));
    assert_eq!(got.config, serde_json::json!({ "where": "amount > 10.0" }));
    assert!(got.window.is_none());
}
