//! HTTP control-plane handlers for live Raft cluster membership and rebalancing.
//!
//! | Endpoint | Handler | Response |
//! |---|---|---|
//! | `GET /api/cluster/members` | [`handle_members`] | [`ClusterMembersResponse`] |
//! | `POST /api/cluster/join` | [`handle_join`] | [`ClusterMutationResponse`] |
//! | `POST /api/cluster/leave` | [`handle_leave`] | [`ClusterMutationResponse`] |
//! | `POST /api/cluster/rebalance` | [`handle_rebalance`] | [`ClusterMutationResponse`] |
//!
//! The three `POST` routes are mounted only under `http { control #true }`.

use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};

use crate::distributed::consensus::driver::{MembershipError, voter_partition};
use crate::distributed::consensus::transport::{
    ClusterMembershipWire, forget_peer_pools, request_membership,
};
use crate::distributed::peer_addr::same_addr;
use crate::inspector_wire::{
    ClusterJoinRequest, ClusterLeaveRequest, ClusterMemberWire, ClusterMembersResponse,
    ClusterMutationResponse, ClusterRebalanceRequest,
};
use crate::partition::KeyPartition;
use crate::service::cluster::ClusterController;
use crate::service::config::validate_peer_addr;

use super::{ServiceState, refuse};

/// `GET /api/cluster/members`, merged in every `mode "cluster"` router.
pub(super) fn read_routes() -> Router<ServiceState> {
    Router::new().route("/api/cluster/members", get(handle_members))
}

/// The membership and rebalance `POST`s, merged in `mode "cluster"` only
/// when `http { control }` is on.
pub(super) fn control_routes() -> Router<ServiceState> {
    Router::new()
        .route("/api/cluster/join", post(handle_join))
        .route("/api/cluster/leave", post(handle_leave))
        .route("/api/cluster/rebalance", post(handle_rebalance))
}

/// Longest `POST /api/cluster/join` waits for the new node's peer port to
/// answer before it refuses the address.
const JOIN_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Longest `POST /api/cluster/rebalance` waits for the leader to commit the
/// rebalance before it answers 504.
const REBALANCE_ANSWER_TIMEOUT: Duration = Duration::from_secs(25);

async fn build_members_response(ctrl: &ClusterController) -> ClusterMembersResponse {
    let poisoned = ctrl.poisoned_batches().await;
    build_members_response_from_wire(ctrl, ctrl.members(), poisoned)
}

/// This node's partition among `voters`: none once the leader has evicted
/// it, whatever its own lagging membership view still lists.
fn partition_of(voters: &[(u64, String)], node_id: u64, evicted: bool) -> Option<KeyPartition> {
    if evicted {
        None
    } else {
        voter_partition(voters, node_id)
    }
}

fn build_members_response_from_wire(
    ctrl: &ClusterController,
    wire: ClusterMembershipWire,
    poisoned: Vec<u64>,
) -> ClusterMembersResponse {
    let kp = partition_of(&wire.voters, ctrl.node_id(), ctrl.is_evicted());
    let partition_count = wire.voters.len() as u32;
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
        partition_ordinal: kp.map(|kp| kp.instance_ordinal),
        partition_count: kp.map_or(partition_count, |kp| kp.num_instances),
        instance_id: Some(ctrl.instance_id().to_string()),
        voters,
        learners,
        poisoned_batches: poisoned,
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
        Ok(ctrl) => (StatusCode::OK, Json(build_members_response(ctrl).await)).into_response(),
        Err(resp) => *resp,
    }
}

async fn handle_join(
    State(state): State<ServiceState>,
    Json(req): Json<ClusterJoinRequest>,
) -> impl IntoResponse {
    if let Err(reason) = validate_peer_addr(&req.addr) {
        return refuse(
            StatusCode::BAD_REQUEST,
            format!("cluster join needs a routable 'addr': {reason}"),
        );
    }
    let ctrl = match require_controller(&state) {
        Ok(c) => c,
        Err(resp) => return *resp,
    };
    // A node or address the cluster already lists, and a node id it removed,
    // go to the driver, which answers the idempotent repeat or the 409: a
    // removed node need not be listening for its id to be refused.
    let known = ctrl.members();
    let removed = ctrl.removed_members().await;
    let listed = removed.contains(&req.node_id)
        || known
            .voters
            .iter()
            .chain(&known.learners)
            .any(|(id, addr)| *id == req.node_id || same_addr(addr, &req.addr));
    if !listed {
        let probe = tokio::time::timeout(JOIN_PROBE_TIMEOUT, request_membership(&req.addr)).await;
        let failure = match probe {
            Ok(Ok(_)) => None,
            Ok(Err(e)) => Some(e.to_string()),
            Err(_) => Some(format!("no answer within {JOIN_PROBE_TIMEOUT:?}")),
        };
        if let Some(e) = failure {
            // The probe pooled a connection entry for an address that is not
            // a member; drop it, or every address a caller tries stays.
            forget_peer_pools(&req.addr).await;
            return refuse(
                StatusCode::BAD_REQUEST,
                format!(
                    "cluster join: nothing answers the SACI peer protocol at '{}': {e}; 'addr' is the node's peer (Raft/exchange) address, not its HTTP port",
                    req.addr
                ),
            );
        }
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
                members: build_members_response_from_wire(
                    ctrl,
                    wire,
                    ctrl.poisoned_batches().await,
                ),
            }),
        )
            .into_response(),
        Err(e) => {
            // A refusal can name a live member's address (a conflict, or a
            // change that timed out but commits); that member's pooled
            // connections stay, so a caller cannot churn them from here.
            let now = ctrl.members();
            let is_member = now
                .voters
                .iter()
                .chain(&now.learners)
                .any(|(_, addr)| same_addr(addr, &req.addr));
            if !is_member {
                forget_peer_pools(&req.addr).await;
            }
            refuse(membership_status(&e), format!("cluster join failed: {e}"))
        }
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
                members: build_members_response_from_wire(
                    ctrl,
                    wire,
                    ctrl.poisoned_batches().await,
                ),
            }),
        )
            .into_response(),
        Err(e) => refuse(membership_status(&e), format!("cluster leave failed: {e}")),
    }
}

/// The status a refused membership change answers with.
fn membership_status(e: &MembershipError) -> StatusCode {
    match e {
        MembershipError::NotMember(_) => StatusCode::NOT_FOUND,
        MembershipError::LastVoter => StatusCode::BAD_REQUEST,
        MembershipError::Conflict(_) => StatusCode::CONFLICT,
        MembershipError::NoLeader => StatusCode::SERVICE_UNAVAILABLE,
        MembershipError::Timeout(_) | MembershipError::InProgress(_) => StatusCode::GATEWAY_TIMEOUT,
        MembershipError::InvalidAddr(_) => StatusCode::BAD_REQUEST,
        MembershipError::NotLeader { .. }
        | MembershipError::Raft(_)
        | MembershipError::Transport(_) => StatusCode::BAD_GATEWAY,
    }
}

/// Whether a `Content-Type` value names JSON as axum's `Json` extractor reads
/// it: type `application` and subtype `json` or ending in `+json`, any case,
/// parameters after `;` ignored.
fn is_json_media_type(content_type: &str) -> bool {
    let essence = content_type
        .split_once(';')
        .map_or(content_type, |(essence, _)| essence)
        .trim();
    let Some((kind, subtype)) = essence.split_once('/') else {
        return false;
    };
    kind.eq_ignore_ascii_case("application")
        && (subtype.eq_ignore_ascii_case("json")
            || subtype.len() > "+json".len()
                && subtype.as_bytes()[subtype.len() - "+json".len()..]
                    .eq_ignore_ascii_case(b"+json"))
}

async fn handle_rebalance(
    State(state): State<ServiceState>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req = if body.is_empty() {
        ClusterRebalanceRequest::default()
    } else {
        let is_json = headers
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(is_json_media_type);
        if !is_json {
            return refuse(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "cluster rebalance: a request body needs content-type: application/json"
                    .to_string(),
            );
        }
        match serde_json::from_slice::<ClusterRebalanceRequest>(&body) {
            Ok(req) => req,
            Err(e) => {
                return refuse(
                    StatusCode::BAD_REQUEST,
                    format!("cluster rebalance: invalid JSON body: {e}"),
                );
            }
        }
    };
    let removed = req.removed_instances;
    let mut removed_ids = Vec::with_capacity(removed.len());
    for raw in &removed {
        match uuid::Uuid::parse_str(raw) {
            Ok(id) => removed_ids.push(id),
            Err(_) => {
                return refuse(
                    StatusCode::BAD_REQUEST,
                    format!("invalid instance id '{raw}'"),
                );
            }
        }
    }
    let ctrl = match require_controller(&state) {
        Ok(c) => c,
        Err(resp) => return *resp,
    };
    let outcome = answer_rebalance(ctrl.rebalance(removed_ids)).await;
    match outcome {
        Ok(Ok((released_claims, rebalanced_accumulators))) => (
            StatusCode::OK,
            Json(ClusterMutationResponse {
                status: "ok".to_string(),
                message: format!(
                    "rebalanced {released_claims} released claim(s) and {rebalanced_accumulators} accumulator shard(s)"
                ),
                members: build_members_response(ctrl).await,
            }),
        )
            .into_response(),
        Ok(Err(e)) => refuse(
            rebalance_status(&e),
            format!("cluster rebalance failed: {e}"),
        ),
        Err(resp) => *resp,
    }
}

/// Await `rebalance` for at most [`REBALANCE_ANSWER_TIMEOUT`]; on elapse the
/// 504 to answer, since the committed command may still apply.
async fn answer_rebalance<T>(
    rebalance: impl std::future::Future<Output = crate::SaciResult<T>>,
) -> Result<crate::SaciResult<T>, Box<Response>> {
    tokio::time::timeout(REBALANCE_ANSWER_TIMEOUT, rebalance)
        .await
        .map_err(|_| {
            Box::new(refuse(
                StatusCode::GATEWAY_TIMEOUT,
                format!(
                    "cluster rebalance still in progress after {}s; it may still apply, check 'cluster members'",
                    REBALANCE_ANSWER_TIMEOUT.as_secs()
                ),
            ))
        })
}

/// The status a failed rebalance answers with: 409 for a rebalance the state
/// machine refused, 503 when the cluster has no leader to propose it to.
fn rebalance_status(e: &crate::SaciError) -> StatusCode {
    match e {
        crate::SaciError::Configuration(_) => StatusCode::CONFLICT,
        crate::SaciError::Distributed(_) => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64};
    use std::time::{Duration, Instant};

    use super::super::{ServiceModeLabel, build_router};
    use super::*;

    fn state(mode: ServiceModeLabel, control: bool) -> ServiceState {
        ServiceState {
            node_id: 1,
            node_name: None,
            mode,
            started_at: Instant::now(),
            prometheus_registry: Arc::new(prometheus::Registry::new()),
            liveness: Arc::new(AtomicU64::new(0)),
            ready: Arc::new(AtomicBool::new(true)),
            standalone_stats: None,
            inspector: None,
            lifecycle: None,
            dlq: None,
            lineage: None,
            cluster: crate::service::ClusterSlot::default(),
            cluster_control: control,
        }
    }

    /// Bind the router on an ephemeral port and answer its base URL.
    async fn serve(state: ServiceState) -> String {
        crate::service::install_aws_lc_rs_provider();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral port");
        let addr = listener.local_addr().expect("local addr").to_string();
        tokio::spawn(async move {
            let _ = axum::serve(listener, build_router(state)).await;
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        format!("http://{addr}")
    }

    async fn get(base: &str, path: &str) -> (u16, String) {
        let response = reqwest::get(format!("{base}{path}"))
            .await
            .expect("request");
        let status = response.status().as_u16();
        (status, response.text().await.expect("body"))
    }

    async fn post(base: &str, path: &str, body: serde_json::Value) -> (u16, String) {
        let response = reqwest::Client::new()
            .post(format!("{base}{path}"))
            .json(&body)
            .send()
            .await
            .expect("request");
        let status = response.status().as_u16();
        (status, response.text().await.expect("body"))
    }

    #[tokio::test]
    async fn members_is_503_before_the_controller_is_set() {
        let base = serve(state(ServiceModeLabel::Cluster, true)).await;
        let (status, body) = get(&base, "/api/cluster/members").await;
        assert_eq!(status, 503, "{body}");
        assert!(body.contains("not initialised"), "{body}");
    }

    #[tokio::test]
    async fn post_routes_are_absent_when_control_is_off() {
        let base = serve(state(ServiceModeLabel::Cluster, false)).await;
        for path in [
            "/api/cluster/join",
            "/api/cluster/leave",
            "/api/cluster/rebalance",
        ] {
            let (status, _) = post(&base, path, serde_json::json!({})).await;
            assert!(status == 404 || status == 405, "{path} answered {status}");
        }
        let (status, _) = get(&base, "/api/cluster/members").await;
        assert_eq!(status, 503, "the read route stays mounted");
    }

    #[tokio::test]
    async fn cluster_routes_are_absent_in_standalone() {
        let base = serve(state(ServiceModeLabel::Standalone, true)).await;
        let (status, _) = get(&base, "/api/cluster/members").await;
        assert_eq!(status, 404);
        let (status, _) = post(
            &base,
            "/api/cluster/join",
            serde_json::json!({"node_id": 2, "addr": "127.0.0.1:9001"}),
        )
        .await;
        assert!(status == 404 || status == 405, "join answered {status}");
    }

    #[tokio::test]
    async fn join_rejects_blank_and_unspecified_addr() {
        let base = serve(state(ServiceModeLabel::Cluster, true)).await;
        for addr in [
            "",
            "   ",
            "0.0.0.0:9001",
            "[::]:9001",
            "10.0.0.2",
            "10.0.0.2:0",
        ] {
            let (status, body) = post(
                &base,
                "/api/cluster/join",
                serde_json::json!({"node_id": 2, "addr": addr}),
            )
            .await;
            assert_eq!(status, 400, "{addr:?}: {body}");
        }
    }

    #[tokio::test]
    async fn join_rejects_addr_with_whitespace() {
        let base = serve(state(ServiceModeLabel::Cluster, true)).await;
        for addr in [" 10.0.0.2:9001", "10.0.0.2:9001 ", "\t10.0.0.2:9001"] {
            let (status, body) = post(
                &base,
                "/api/cluster/join",
                serde_json::json!({"node_id": 2, "addr": addr}),
            )
            .await;
            assert_eq!(status, 400, "{addr:?}: {body}");
            assert!(
                body.contains("has leading or trailing whitespace"),
                "{addr:?}: {body}"
            );
        }
    }

    #[tokio::test]
    async fn join_rejects_malformed_body_with_422() {
        let base = serve(state(ServiceModeLabel::Cluster, true)).await;
        let (status, body) =
            post(&base, "/api/cluster/join", serde_json::json!({"nodeid": 4})).await;
        assert_eq!(status, 422, "{body}");
    }

    #[tokio::test]
    async fn rebalance_rejects_non_uuid_instance() {
        let base = serve(state(ServiceModeLabel::Cluster, true)).await;
        let (status, body) = post(
            &base,
            "/api/cluster/rebalance",
            serde_json::json!({"removed_instances": ["node-3"]}),
        )
        .await;
        assert_eq!(status, 400, "{body}");
        assert!(body.contains("invalid instance id 'node-3'"), "{body}");
    }

    #[test]
    fn membership_status_maps_every_error() {
        let cases = [
            (MembershipError::NotMember(3), 404),
            (MembershipError::LastVoter, 400),
            (MembershipError::Conflict("c".to_string()), 409),
            (MembershipError::NoLeader, 503),
            (MembershipError::Timeout("t".to_string()), 504),
            (MembershipError::InProgress("i".to_string()), 504),
            (MembershipError::InvalidAddr("a".to_string()), 400),
            (MembershipError::NotLeader { leader_addr: None }, 502),
            (MembershipError::Raft("r".to_string()), 502),
            (MembershipError::Transport("t".to_string()), 502),
        ];
        for (error, status) in cases {
            assert_eq!(membership_status(&error).as_u16(), status, "{error:?}");
        }
    }

    #[test]
    fn rebalance_status_maps_refusal_and_no_leader() {
        use crate::SaciError;
        assert_eq!(
            rebalance_status(&SaciError::configuration("refused")).as_u16(),
            409
        );
        assert_eq!(
            rebalance_status(&SaciError::distributed("no leader")).as_u16(),
            503
        );
        assert_eq!(rebalance_status(&SaciError::generic("other")).as_u16(), 500);
    }

    #[test]
    fn join_request_voter_defaults_to_true() {
        let req: ClusterJoinRequest =
            serde_json::from_str(r#"{"node_id": 4, "addr": "10.0.0.4:9000"}"#).unwrap();
        assert!(req.voter);
    }

    #[tokio::test]
    async fn root_lists_cluster_routes_only_in_cluster_mode() {
        let (_, standalone) =
            get(&serve(state(ServiceModeLabel::Standalone, true)).await, "/").await;
        assert!(!standalone.contains("/api/cluster"), "{standalone}");

        let (_, read_only) = get(&serve(state(ServiceModeLabel::Cluster, false)).await, "/").await;
        assert!(
            read_only.contains("GET  /api/cluster/members"),
            "{read_only}"
        );
        assert!(!read_only.contains("POST /api/cluster"), "{read_only}");

        let (_, control) = get(&serve(state(ServiceModeLabel::Cluster, true)).await, "/").await;
        assert!(control.contains("POST /api/cluster/join"), "{control}");
        assert!(control.contains("POST /api/cluster/rebalance"), "{control}");
    }

    /// POST `body` to `path` as is, with `content_type` when given.
    async fn post_raw(
        base: &str,
        path: &str,
        content_type: Option<&str>,
        body: &'static str,
    ) -> (u16, String) {
        let mut request = reqwest::Client::new()
            .post(format!("{base}{path}"))
            .body(body);
        if let Some(content_type) = content_type {
            request = request.header(reqwest::header::CONTENT_TYPE, content_type);
        }
        let response = request.send().await.expect("request");
        let status = response.status().as_u16();
        (status, response.text().await.expect("body"))
    }

    #[tokio::test]
    async fn join_without_content_type_is_415() {
        let base = serve(state(ServiceModeLabel::Cluster, true)).await;
        let (status, body) = post_raw(
            &base,
            "/api/cluster/join",
            None,
            r#"{"node_id": 4, "addr": "10.0.0.4:9000"}"#,
        )
        .await;
        assert_eq!(status, 415, "{body}");
    }

    #[tokio::test]
    async fn leave_rejects_malformed_body_with_422() {
        let base = serve(state(ServiceModeLabel::Cluster, true)).await;
        let (status, body) = post(
            &base,
            "/api/cluster/leave",
            serde_json::json!({"nodeid": 4}),
        )
        .await;
        assert_eq!(status, 422, "{body}");
    }

    #[tokio::test]
    async fn leave_rejects_malformed_json_with_400() {
        let base = serve(state(ServiceModeLabel::Cluster, true)).await;
        let (status, body) = post_raw(
            &base,
            "/api/cluster/leave",
            Some("application/json"),
            r#"{"node_id":"#,
        )
        .await;
        assert_eq!(status, 400, "{body}");
    }

    /// A rebalance needs no body: an empty POST reaches the controller check.
    #[tokio::test]
    async fn rebalance_body_is_optional() {
        let base = serve(state(ServiceModeLabel::Cluster, true)).await;
        let (status, body) = post_raw(&base, "/api/cluster/rebalance", None, "").await;
        assert_eq!(status, 503, "{body}");
        assert!(body.contains("not initialised"), "{body}");
    }

    #[tokio::test]
    async fn join_rejects_unknown_field_with_422() {
        let base = serve(state(ServiceModeLabel::Cluster, true)).await;
        let (status, body) = post(
            &base,
            "/api/cluster/join",
            serde_json::json!({"node_id": 4, "addr": "10.0.0.4:9000", "learner": true}),
        )
        .await;
        assert_eq!(status, 422, "{body}");
    }

    /// The rebalance body is parsed by the handler, so an unknown field is a
    /// 400 there rather than the extractor's 422.
    #[tokio::test]
    async fn rebalance_rejects_unknown_field_with_400() {
        let base = serve(state(ServiceModeLabel::Cluster, true)).await;
        let (status, body) = post(
            &base,
            "/api/cluster/rebalance",
            serde_json::json!({"removed_instance": ["x"]}),
        )
        .await;
        assert_eq!(status, 400, "{body}");
        assert!(body.contains("unknown field"), "{body}");
    }

    #[tokio::test]
    async fn rebalance_body_without_content_type_is_415() {
        let base = serve(state(ServiceModeLabel::Cluster, true)).await;
        let (status, body) = post_raw(
            &base,
            "/api/cluster/rebalance",
            None,
            r#"{"removed_instances":["x"]}"#,
        )
        .await;
        assert_eq!(status, 415, "{body}");
    }

    /// The rebalance body's media type is matched as join and leave match
    /// it: any case, parameters allowed, `application/json` or a `+json`
    /// subtype and nothing that merely starts with it.
    #[tokio::test]
    async fn rebalance_matches_the_json_media_type_like_join_and_leave() {
        let base = serve(state(ServiceModeLabel::Cluster, true)).await;
        for content_type in [
            "application/json",
            "Application/JSON; charset=utf-8",
            "application/merge-patch+json",
            "application/vnd.api+JSON",
        ] {
            let (status, body) = post_raw(
                &base,
                "/api/cluster/rebalance",
                Some(content_type),
                r#"{"removed_instances":[]}"#,
            )
            .await;
            assert_eq!(status, 503, "{content_type}: {body}");
            assert!(body.contains("not initialised"), "{content_type}: {body}");
        }
        for content_type in [
            "application/jsonp",
            "application/json-seq",
            "text/json",
            "application/xml+jsonish",
        ] {
            let (status, body) = post_raw(
                &base,
                "/api/cluster/rebalance",
                Some(content_type),
                r#"{"removed_instances":[]}"#,
            )
            .await;
            assert_eq!(status, 415, "{content_type}: {body}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rebalance_that_does_not_answer_is_504() {
        let answer = answer_rebalance(std::future::pending::<crate::SaciResult<()>>())
            .await
            .expect_err("a pending rebalance times out");
        assert_eq!(answer.status(), StatusCode::GATEWAY_TIMEOUT);
    }

    #[test]
    fn partition_of_is_none_once_evicted() {
        let voters = vec![(1, "a:1".to_string()), (2, "b:1".to_string())];
        assert_eq!(partition_of(&voters, 2, true), None);
        let kp = partition_of(&voters, 2, false).expect("a voter owns a partition");
        assert_eq!((kp.instance_ordinal, kp.num_instances), (1, 2));
    }
}
