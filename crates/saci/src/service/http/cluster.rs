//! HTTP control-plane handlers for live Raft cluster membership and rebalancing.
//!
//! | Endpoint | Handler | Response |
//! |---|---|---|
//! | `GET /api/cluster/members` | [`handle_members`] | [`ClusterMembersResponse`] |
//! | `POST /api/cluster/join` | [`handle_join`] | [`ClusterMutationResponse`] |
//! | `POST /api/cluster/leave` | [`handle_leave`] | [`ClusterMutationResponse`] |
//! | `POST /api/cluster/rebalance` | [`handle_rebalance`] | [`ClusterMutationResponse`] |

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};

use crate::distributed::consensus::transport::ClusterMembershipWire;
use crate::inspector_wire::{
    ClusterJoinRequest, ClusterLeaveRequest, ClusterMemberWire, ClusterMembersResponse,
    ClusterMutationResponse, ClusterRebalanceRequest,
};
use crate::partition::KeyPartition;
use crate::service::cluster::ClusterController;

use super::{ServiceState, refuse};

/// Cluster membership and rebalance router merged only in `mode "cluster"`
/// builds with `service-cluster` enabled.
pub(super) fn routes() -> Router<ServiceState> {
    Router::new()
        .route("/api/cluster/members", get(handle_members))
        .route("/api/cluster/join", post(handle_join))
        .route("/api/cluster/leave", post(handle_leave))
        .route("/api/cluster/rebalance", post(handle_rebalance))
}

fn build_members_response(ctrl: &ClusterController) -> ClusterMembersResponse {
    build_members_response_from_wire(ctrl, ctrl.members())
}

fn build_members_response_from_wire(
    ctrl: &ClusterController,
    wire: ClusterMembershipWire,
) -> ClusterMembersResponse {
    let local_id = ctrl.node_id();
    let kp = if wire.voters.is_empty() {
        ctrl.key_partition()
    } else {
        let mut voter_ids: Vec<u64> = wire.voters.iter().map(|(id, _)| *id).collect();
        voter_ids.sort_unstable();
        voter_ids.dedup();
        let width = voter_ids.len().max(1) as u32;
        let ord = voter_ids.iter().position(|&id| id == local_id).unwrap_or(0) as u32;
        KeyPartition::new(ord, width)
    };
    let voters = wire
        .voters
        .into_iter()
        .map(|(node_id, addr)| ClusterMemberWire {
            node_id,
            addr,
            role: "voter".to_string(),
        })
        .collect();
    let learners = wire
        .learners
        .into_iter()
        .map(|(node_id, addr)| ClusterMemberWire {
            node_id,
            addr,
            role: "learner".to_string(),
        })
        .collect();
    ClusterMembersResponse {
        node_id: ctrl.node_id(),
        listen_addr: ctrl.listen_addr().to_string(),
        leader_id: wire.leader_id,
        term: wire.term,
        partition_ordinal: kp.instance_ordinal,
        partition_count: kp.num_instances,
        voters,
        learners,
    }
}

fn require_controller(
    state: &ServiceState,
) -> Result<&ClusterController, Box<axum::response::Response>> {
    state
        .cluster
        .get()
        .map(std::ops::Deref::deref)
        .ok_or_else(|| {
            Box::new(refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "cluster controller is not initialised yet".to_string(),
            ))
        })
}

async fn handle_members(State(state): State<ServiceState>) -> impl IntoResponse {
    match require_controller(&state) {
        Ok(ctrl) => (StatusCode::OK, Json(build_members_response(ctrl))).into_response(),
        Err(resp) => *resp,
    }
}

async fn handle_join(
    State(state): State<ServiceState>,
    Json(req): Json<ClusterJoinRequest>,
) -> impl IntoResponse {
    let ctrl = match require_controller(&state) {
        Ok(c) => c,
        Err(resp) => return *resp,
    };
    if req.addr.trim().is_empty() {
        return refuse(
            StatusCode::BAD_REQUEST,
            "cluster join requires a non-empty 'addr'".to_string(),
        );
    }
    match ctrl.join(req.node_id, req.addr.clone(), req.voter).await {
        Ok(wire) => (
            StatusCode::OK,
            Json(ClusterMutationResponse {
                status: "ok".to_string(),
                message: format!(
                    "joined node {} at '{}' (voter={})",
                    req.node_id, req.addr, req.voter
                ),
                members: build_members_response_from_wire(ctrl, wire),
            }),
        )
            .into_response(),
        Err(e) => refuse(StatusCode::BAD_GATEWAY, format!("cluster join failed: {e}")),
    }
}

async fn handle_leave(
    State(state): State<ServiceState>,
    Json(req): Json<ClusterLeaveRequest>,
) -> impl IntoResponse {
    let ctrl = match require_controller(&state) {
        Ok(c) => c,
        Err(resp) => return *resp,
    };
    match ctrl.leave(req.node_id).await {
        Ok(wire) => (
            StatusCode::OK,
            Json(ClusterMutationResponse {
                status: "ok".to_string(),
                message: format!("removed node {} from cluster membership", req.node_id),
                members: build_members_response_from_wire(ctrl, wire),
            }),
        )
            .into_response(),
        Err(e) => {
            let msg = e.to_string();
            let status = if msg.contains("not a member of the cluster") {
                StatusCode::NOT_FOUND
            } else if msg.contains("last remaining voter") {
                StatusCode::BAD_REQUEST
            } else {
                StatusCode::BAD_GATEWAY
            };
            refuse(status, format!("cluster leave failed: {msg}"))
        }
    }
}

async fn handle_rebalance(
    State(state): State<ServiceState>,
    req: Option<Json<ClusterRebalanceRequest>>,
) -> impl IntoResponse {
    let ctrl = match require_controller(&state) {
        Ok(c) => c,
        Err(resp) => return *resp,
    };
    let removed = req.map(|Json(r)| r.removed_instances).unwrap_or_default();
    match ctrl.rebalance(removed).await {
        Ok((released_claims, rebalanced_accumulators)) => (
            StatusCode::OK,
            Json(ClusterMutationResponse {
                status: "ok".to_string(),
                message: format!(
                    "rebalanced {released_claims} released claim(s) and {rebalanced_accumulators} accumulator shard(s)"
                ),
                members: build_members_response(ctrl),
            }),
        )
            .into_response(),
        Err(e) => refuse(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("cluster rebalance failed: {e}"),
        ),
    }
}
