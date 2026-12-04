//! `saci-service cluster`: cluster management subcommands.
//!
//! The whole body of this module is gated on `feature = "service-cluster"`.
//! In a `service`-only build the CLI still recognises the `cluster` subcommand,
//! because the `clap` types in `cli.rs` are unconditional, but invoking it
//! returns a clear "not built with service-cluster" error instead of a nonsense
//! "unrecognised subcommand" failure.
//!
//! `cluster init` validates the config and confirms `cluster { bootstrap #true }`.
//! `cluster status` reads `/status` from `--url`, or from the `http.bind` of
//! the config at `--config`, and prints the node's identity line.

use crate::SaciError;
#[cfg(feature = "service-cluster")]
use crate::service::config::{ServiceConfig, ServiceMode};

#[cfg(feature = "service-cluster")]
use crate::inspector_wire::{
    ClusterJoinRequest, ClusterLeaveRequest, ClusterMembersResponse, ClusterMutationResponse,
    ClusterRebalanceRequest,
};
use crate::service::cli::{ClusterCmd, GlobalOpts};

/// Entry point for the `cluster` subcommand.
#[cfg(feature = "service-cluster")]
pub async fn run(global: &GlobalOpts, cmd: &ClusterCmd) -> Result<(), SaciError> {
    match cmd {
        ClusterCmd::Init => cmd_init(global).await,
        ClusterCmd::Status { url } => cmd_status(global, url.as_deref()).await,
        ClusterCmd::Members { url } => cmd_members(global, url.as_deref()).await,
        ClusterCmd::Join {
            node_id,
            addr,
            learner,
            url,
        } => cmd_join(global, *node_id, addr, !*learner, url.as_deref()).await,
        ClusterCmd::Leave { node_id, url } => cmd_leave(global, *node_id, url.as_deref()).await,
        ClusterCmd::Rebalance {
            removed_instances,
            url,
        } => cmd_rebalance(global, removed_instances.clone(), url.as_deref()).await,
    }
}

/// Fallback entry point used in `service`-only builds.
///
/// Returns a clear error explaining that cluster support was not compiled in,
/// keeping the subcommand visible in `--help` so operators do not mistake its
/// absence for a CLI typo.
#[cfg(not(feature = "service-cluster"))]
pub async fn run(_global: &GlobalOpts, _cmd: &ClusterCmd) -> Result<(), SaciError> {
    Err(SaciError::configuration(
        "this binary was built without the `service-cluster` feature — \
         rebuild with `--features server,service-cluster` to use cluster subcommands",
    ))
}

/// Validate the config and confirm it is bootstrap-ready.
///
/// A pre-flight check only: it loads the config, confirms `mode "cluster"` and
/// `cluster { bootstrap #true }`, then prints next-step instructions. Bootstrapping itself
/// happens when `saci-service serve --config <path>` runs with the same file.
#[cfg(feature = "service-cluster")]
async fn cmd_init(global: &GlobalOpts) -> Result<(), SaciError> {
    let config_path = &global.config;
    let config = ServiceConfig::load(config_path)?;

    match &config.mode {
        ServiceMode::Cluster {
            config: cluster_cfg,
        } => {
            if !cluster_cfg.bootstrap {
                return Err(SaciError::configuration(
                    "`bootstrap` is #false in the config's cluster block. \
                     Set `cluster { bootstrap #true }` to initialise a new cluster.",
                ));
            }
            println!("OK: config is valid and cluster {{ bootstrap #true }}");
            println!("  node.id:  {}", config.node.id);
            println!("  peers:    {}", cluster_cfg.peers.len());
            println!();
            println!(
                "To bootstrap the cluster, start this node with:\n  \
                 saci-service serve --config {}",
                config_path.display()
            );
            println!();
            println!(
                "IMPORTANT: run `saci-service serve` on ONE node first. \
                 After the leader is elected, start the remaining nodes \
                 with `bootstrap #false`."
            );
        }
        ServiceMode::Standalone { .. } => {
            return Err(SaciError::configuration(
                "config is in standalone mode. cluster init requires mode \"cluster\"",
            ));
        }
    }

    Ok(())
}

/// The CLI's request timeout, above the cluster router's 35 s, so a slow
/// membership change answers before the client gives up.
#[cfg(feature = "service-cluster")]
const CLIENT_TIMEOUT_SECS: u64 = 40;

#[cfg(feature = "service-cluster")]
fn http_client() -> Result<reqwest::Client, SaciError> {
    reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(CLIENT_TIMEOUT_SECS))
        .build()
        .map_err(|e| SaciError::generic(format!("failed to build HTTP client: {e}")))
}

/// The error for a mutating request that got no answer: the client timed
/// out, or the node answered HTTP 408 because the change did not finish
/// inside its own request timeout. Either way the change may still have
/// committed, so the operator checks before retrying.
#[cfg(feature = "service-cluster")]
fn no_answer_error() -> SaciError {
    SaciError::generic(
        "no answer before the request timed out; the change may have been applied, \
         check 'cluster members'",
    )
}

/// The error for a mutating request that could not be sent or answered.
#[cfg(feature = "service-cluster")]
fn mutation_send_error(base: &str, e: &reqwest::Error) -> SaciError {
    if e.is_timeout() {
        no_answer_error()
    } else {
        SaciError::generic(format!("failed to reach {base}: {e}"))
    }
}

/// The error for a mutating request the node refused with `status`.
#[cfg(feature = "service-cluster")]
async fn mutation_status_error(path: &str, resp: reqwest::Response) -> SaciError {
    let status = resp.status();
    if status == reqwest::StatusCode::REQUEST_TIMEOUT {
        return no_answer_error();
    }
    let text = resp.text().await.unwrap_or_default();
    SaciError::generic(format!("{path} returned HTTP {status}: {text}"))
}

/// Show cluster status from the running node's HTTP API.
///
/// Queries `/status` and prints the node's identity line.
#[cfg(feature = "service-cluster")]
async fn cmd_status(global: &GlobalOpts, url: Option<&str>) -> Result<(), SaciError> {
    let addr = super::status::resolve_url(global, url)?;

    let client = http_client()?;
    let resp = client
        .get(format!("{addr}/status"))
        .send()
        .await
        .map_err(|e| SaciError::generic(format!("failed to reach {addr}: {e}")))?;

    if !resp.status().is_success() {
        return Err(SaciError::generic(format!(
            "status endpoint returned HTTP {}",
            resp.status()
        )));
    }

    let body: serde_json::Value = resp
        .json()
        .await
        .map_err(|e| SaciError::generic(format!("failed to parse /status JSON: {e}")))?;

    let node_id = body.get("node_id").and_then(|v| v.as_u64()).unwrap_or(0);
    let mode = body
        .get("mode")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");

    if mode != "cluster" {
        println!("node {node_id} is running in {mode} mode (not cluster)");
        return Ok(());
    }

    println!("node {node_id}  mode=cluster");

    Ok(())
}

#[cfg(feature = "service-cluster")]
fn print_members(members: &ClusterMembersResponse) {
    let ordinal = members
        .partition_ordinal
        .map_or_else(|| "-".to_string(), |o| o.to_string());
    let instance = members
        .instance_id
        .as_deref()
        .map(|id| format!("  instance={id}"))
        .unwrap_or_default();
    println!(
        "node {}  listen={}  leader={:?}  term={}  partition={}/{}{}",
        members.node_id,
        members.listen_addr,
        members.leader_id,
        members.term,
        ordinal,
        members.partition_count,
        instance
    );
    for v in &members.voters {
        println!("  voter   id={} addr={}", v.node_id, v.addr);
    }
    for l in &members.learners {
        println!("  learner id={} addr={}", l.node_id, l.addr);
    }
    if !members.poisoned_batches.is_empty() {
        let ids: Vec<String> = members
            .poisoned_batches
            .iter()
            .map(u64::to_string)
            .collect();
        println!("  poisoned batches: {}", ids.join(", "));
    }
}

#[cfg(feature = "service-cluster")]
async fn cmd_members(global: &GlobalOpts, url: Option<&str>) -> Result<(), SaciError> {
    let addr = super::status::resolve_url(global, url)?;
    let client = http_client()?;
    let resp = client
        .get(format!("{addr}/api/cluster/members"))
        .send()
        .await
        .map_err(|e| SaciError::generic(format!("failed to reach {addr}: {e}")))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        return Err(SaciError::generic(format!(
            "/api/cluster/members returned HTTP {status}: {text}"
        )));
    }
    let body: ClusterMembersResponse = resp
        .json()
        .await
        .map_err(|e| SaciError::generic(format!("failed to parse cluster members JSON: {e}")))?;
    print_members(&body);
    Ok(())
}

#[cfg(feature = "service-cluster")]
async fn cmd_join(
    global: &GlobalOpts,
    node_id: u64,
    peer_addr: &str,
    voter: bool,
    url: Option<&str>,
) -> Result<(), SaciError> {
    let base = super::status::resolve_url(global, url)?;
    let client = http_client()?;
    let resp = client
        .post(format!("{base}/api/cluster/join"))
        .json(&ClusterJoinRequest {
            node_id,
            addr: peer_addr.to_string(),
            voter,
        })
        .send()
        .await
        .map_err(|e| mutation_send_error(&base, &e))?;
    if !resp.status().is_success() {
        return Err(mutation_status_error("/api/cluster/join", resp).await);
    }
    let body: ClusterMutationResponse = resp
        .json()
        .await
        .map_err(|e| SaciError::generic(format!("failed to parse cluster join response: {e}")))?;
    println!("{}", body.message);
    print_members(&body.members);
    Ok(())
}

#[cfg(feature = "service-cluster")]
async fn cmd_leave(global: &GlobalOpts, node_id: u64, url: Option<&str>) -> Result<(), SaciError> {
    let base = super::status::resolve_url(global, url)?;
    let client = http_client()?;
    let resp = client
        .post(format!("{base}/api/cluster/leave"))
        .json(&ClusterLeaveRequest { node_id })
        .send()
        .await
        .map_err(|e| mutation_send_error(&base, &e))?;
    if !resp.status().is_success() {
        return Err(mutation_status_error("/api/cluster/leave", resp).await);
    }
    let body: ClusterMutationResponse = resp
        .json()
        .await
        .map_err(|e| SaciError::generic(format!("failed to parse cluster leave response: {e}")))?;
    println!("{}", body.message);
    print_members(&body.members);
    Ok(())
}

#[cfg(feature = "service-cluster")]
async fn cmd_rebalance(
    global: &GlobalOpts,
    removed_instances: Vec<uuid::Uuid>,
    url: Option<&str>,
) -> Result<(), SaciError> {
    let base = super::status::resolve_url(global, url)?;
    let client = http_client()?;
    let resp = client
        .post(format!("{base}/api/cluster/rebalance"))
        .json(&ClusterRebalanceRequest {
            removed_instances: removed_instances.iter().map(ToString::to_string).collect(),
        })
        .send()
        .await
        .map_err(|e| mutation_send_error(&base, &e))?;
    if !resp.status().is_success() {
        return Err(mutation_status_error("/api/cluster/rebalance", resp).await);
    }
    let body: ClusterMutationResponse = resp.json().await.map_err(|e| {
        SaciError::generic(format!("failed to parse cluster rebalance response: {e}"))
    })?;
    println!("{}", body.message);
    print_members(&body.members);
    Ok(())
}

#[cfg(all(test, feature = "service-cluster"))]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use axum::http::StatusCode;

    use super::*;

    /// Serve `/api/cluster/join` answering 408 to the first request and 409
    /// with body `x` to every later one; answers its base URL.
    async fn refusing_node() -> String {
        let calls = Arc::new(AtomicU32::new(0));
        let app = axum::Router::new().route(
            "/api/cluster/join",
            axum::routing::post(move || {
                let calls = Arc::clone(&calls);
                async move {
                    match calls.fetch_add(1, Ordering::SeqCst) {
                        0 => (StatusCode::REQUEST_TIMEOUT, String::new()),
                        _ => (StatusCode::CONFLICT, "x".to_string()),
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral port");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn cmd_join_reports_every_kind_of_failure() {
        let global = GlobalOpts {
            config: "absent.kdl".into(),
        };
        let base = refusing_node().await;
        let join = async |url: &str| {
            cmd_join(&global, 4, "10.0.0.4:9000", true, Some(url))
                .await
                .expect_err("the join is refused")
                .to_string()
        };

        let timed_out = join(&base).await;
        assert!(
            timed_out.contains(&no_answer_error().to_string()),
            "{timed_out}"
        );
        let refused = join(&base).await;
        assert!(
            refused.contains("/api/cluster/join returned HTTP 409 Conflict: x"),
            "{refused}"
        );

        let closed = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .expect("reserve a port");
        let unreachable = join(&format!("http://{closed}")).await;
        assert!(
            unreachable.starts_with("Error: failed to reach"),
            "{unreachable}"
        );
    }
}
