//! The `http` control-plane block.

use serde::{Deserialize, Serialize};

fn default_http_bind() -> String {
    "0.0.0.0:8080".to_string()
}

fn default_http_control() -> bool {
    true
}

fn default_http_enabled() -> bool {
    true
}

// `skip_serializing_if` predicates: a field at its default is not written.
fn is_default_bind(value: &str) -> bool {
    value == default_http_bind()
}
fn is_true(value: &bool) -> bool {
    *value
}
fn is_false(value: &bool) -> bool {
    !*value
}

/// HTTP control-plane configuration.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct HttpConfig {
    /// Socket address to bind the HTTP server on.
    #[serde(default = "default_http_bind", skip_serializing_if = "is_default_bind")]
    pub bind: String,
    /// Serve the HTTP control plane. `enabled=#false` turns it off entirely.
    #[serde(default = "default_http_enabled", skip_serializing_if = "is_true")]
    pub enabled: bool,
    /// Mount the control endpoints: in standalone mode the workflow lifecycle
    /// routes (`/api/workflows*`), in cluster mode
    /// `POST /api/cluster/{join,leave,rebalance}`.
    ///
    /// On by default: the routes act only on the workflows and the config file
    /// the service already runs, and this port already serves the topology,
    /// the connector option allowlist and the whole log tail unauthenticated.
    /// Running a configuration sent by a client is a separate opt-in,
    /// [`reload_body`](Self::reload_body). `control #false` drops the routes
    /// from the router entirely. A cluster node
    /// never mounts the lifecycle routes: stopping a workflow there is
    /// stopping the node. The dead letter replay and purge routes ride on the
    /// lifecycle routes, so they are standalone only too.
    #[serde(default = "default_http_control", skip_serializing_if = "is_true")]
    pub control: bool,
    /// Let `POST /api/reload` (and `/api/service/reload`) carry a KDL
    /// configuration in its body. Off by default: any client that reaches the
    /// port could otherwise run its own configuration. With it off, a request
    /// with a body is answered `403` and an empty body re-reads the config
    /// file. Read once at startup; a reload does not change it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub reload_body: bool,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            bind: default_http_bind(),
            enabled: default_http_enabled(),
            control: default_http_control(),
            reload_body: false,
        }
    }
}

#[cfg(all(test, feature = "service"))]
mod tests {
    use crate::service::config::test_support::{TRIVIAL_WORKFLOW, minimal_standalone_kdl, parse};

    #[test]
    fn test_http_disabled_skips_bind_validation() {
        let raw = format!(
            r#"
mode "standalone"

node id=1 data_dir="/tmp/saci"

http bind="not-a-socket-addr" enabled=#false
{TRIVIAL_WORKFLOW}
"#
        );
        let cfg = parse(&raw).expect("parse");
        assert!(!cfg.http.enabled);
        cfg.validate()
            .expect("a disabled http plane should not validate bind");
    }

    #[test]
    fn test_http_disabled_key_is_refused() {
        let raw = format!(
            "{}\nhttp bind=\"127.0.0.1:8080\" disabled=#true\n",
            minimal_standalone_kdl()
        );
        let err = parse(&raw).expect_err("`disabled` was replaced by `enabled`");
        assert!(err.contains("disabled"), "{err}");
    }
}
