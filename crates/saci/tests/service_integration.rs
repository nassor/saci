//! Integration tests for `saci-service`. Each test spawns the `saci-service` binary
//! as a subprocess and drives it over HTTP or by its exit code.
//!
//! `cargo build --features service` must run first so the binary exists at
//! `env!("CARGO_BIN_EXE_saci-service")`.
//!
//! ```text
//! cargo test --test service_integration --all-features -- --test-threads=4
//! ```
//!
//! Tests pass `--bind 127.0.0.1:0` and parse the `saci-service listening on <addr>` line from
//! stdout, so no port is hardcoded. Each test gets its own
//! [`tempfile::TempDir`] for `node.data_dir`, and [`Service`] kills and reaps
//! the child even if the test panics.

#![cfg(feature = "service")]

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tempfile::NamedTempFile;

// Path to the compiled binary, set by cargo for integration tests.
const BIN: &str = env!("CARGO_BIN_EXE_saci-service");

/// How long a freshly spawned service gets to bind and answer.
///
/// The `Test` job runs the whole workspace suite, over 1700 tests, on a shared
/// two core runner, so a `serve` child competes for those two cores with a
/// Kafka container, the Raft chaos clusters and every other test in flight.
/// Startup itself costs about 0.3 s on an idle machine. 60 s of headroom over
/// that costs a healthy run nothing: every wait below returns as soon as the
/// endpoint answers, and returns early, with the child's exit status and its
/// stderr, as soon as the child dies. A broken binary therefore fails in
/// milliseconds instead of waiting the budget out.
const STARTUP_BUDGET: Duration = Duration::from_secs(60);

/// How long the service gets to exit after being asked to.
///
/// Shutdown drains a continuous runner and joins the HTTP server under the same
/// oversubscription that startup faces.
const SHUTDOWN_BUDGET: Duration = Duration::from_secs(30);

/// A spawned `saci-service serve` child, its bound address, and everything a
/// failing wait needs to explain itself.
///
/// A reader thread drains the child's stdout to EOF for the child's whole
/// lifetime. That is load bearing rather than tidy: `serve` prints the bind
/// address, then a second banner line, and only then spawns the HTTP server. A
/// parent that stops reading at the address line drops the read end of the
/// pipe, the child's next `println!` fails with `BrokenPipe`, and `println!`
/// panics on a write error, so the process dies between binding the port and
/// serving it. The endpoint then never answers and the port is nobody's, which
/// looks exactly like a slow start.
///
/// Stderr goes to a file rather than to a pipe: nothing has to read it while
/// the service runs, and every panic below can quote it.
struct Service {
    child: std::process::Child,
    /// The address `serve` reported, `host:port`.
    addr: String,
    /// Every line the child has written to stdout, in order.
    stdout: Arc<Mutex<Vec<String>>>,
    stderr: NamedTempFile,
}

impl Drop for Service {
    fn drop(&mut self) {
        // Best-effort kill; ignore errors (process may have already exited).
        self.child.kill().ok();
        self.child.wait().ok();
    }
}

impl Service {
    /// Spawn `serve --config <path> --bind 127.0.0.1:0` and wait for its bind address.
    ///
    /// # Panics
    ///
    /// Panics if the child exits first, or if the line does not arrive within
    /// [`STARTUP_BUDGET`]. Both messages carry the child's stdout and stderr.
    fn spawn(config_path: &Path) -> Self {
        Self::spawn_on(config_path, "127.0.0.1:0")
    }

    /// Spawn `serve --config <path> --bind <bind>` and wait for the address it
    /// announces.
    ///
    /// # Panics
    ///
    /// Panics as [`Service::spawn`] does.
    fn spawn_on(config_path: &Path, bind: &str) -> Self {
        let stderr = NamedTempFile::new().expect("tempfile for the child's stderr");
        let stderr_sink = stderr.reopen().expect("reopen the child's stderr file");
        let mut child = std::process::Command::new(BIN)
            .arg("serve")
            .arg("--config")
            .arg(config_path)
            .arg("--bind")
            .arg(bind)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::from(stderr_sink))
            .spawn()
            .expect("failed to spawn saci-service");

        let pipe = child.stdout.take().expect("stdout piped");
        let stdout = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&stdout);
        std::thread::spawn(move || {
            // To EOF, whatever the parent is doing with the lines: the child
            // keeps printing after the address, and a closed pipe kills it.
            for line in BufReader::new(pipe).lines() {
                match line {
                    Ok(line) => lock(&sink).push(line),
                    Err(_) => return,
                }
            }
        });

        let deadline = Instant::now() + STARTUP_BUDGET;
        let addr = loop {
            let found = lock(&stdout).iter().find_map(|line| {
                line.strip_prefix("saci-service listening on ")
                    .map(|rest| rest.trim().to_string())
            });
            if let Some(addr) = found {
                break addr;
            }
            if let Some(status) = child.try_wait().expect("try_wait on the service child") {
                panic!(
                    "the service exited with {status} before printing its bind address{}",
                    diagnostics(&stdout, &stderr)
                );
            }
            if Instant::now() >= deadline {
                panic!(
                    "timed out after {STARTUP_BUDGET:?} waiting for the \
                     'saci-service listening on' line{}",
                    diagnostics(&stdout, &stderr)
                );
            }
            std::thread::sleep(Duration::from_millis(25));
        };

        Self {
            child,
            addr,
            stdout,
            stderr,
        }
    }

    /// `http://<addr><path>`, for example `/health`.
    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    /// The child's stdout and stderr, for a failure message.
    fn diagnostics(&self) -> String {
        diagnostics(&self.stdout, &self.stderr)
    }

    /// Why a wait on a live service cannot succeed, once the child has exited.
    ///
    /// [`std::process::Child::try_wait`] caches the status, so asking again
    /// after the child is reaped still answers.
    fn died(&mut self) -> Option<String> {
        let status = self
            .child
            .try_wait()
            .expect("try_wait on the service child")?;
        Some(format!("it exited with {status}{}", self.diagnostics()))
    }

    /// Poll `url` with GET until a 200 response, the child exits, or `timeout`
    /// elapses.
    async fn poll_until_200(&mut self, url: &str, timeout: Duration) -> Result<(), String> {
        let client = probe_client();
        let deadline = Instant::now() + timeout;
        loop {
            if let Ok(resp) = client.get(url).send().await
                && resp.status().is_success()
            {
                return Ok(());
            }
            if let Some(reason) = self.died() {
                return Err(format!("the service never answered {url}: {reason}"));
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "timed out polling {url} after {timeout:?}{}",
                    self.diagnostics()
                ));
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }

    /// Poll `url` with GET until the body contains every string in `needles`,
    /// the child exits, or `timeout` elapses. Returns the matching body.
    async fn poll_until_body_contains(
        &mut self,
        url: &str,
        needles: &[&str],
        timeout: Duration,
    ) -> Result<String, String> {
        let client = probe_client();
        let deadline = Instant::now() + timeout;
        let mut last = String::new();
        loop {
            if let Ok(resp) = client.get(url).send().await
                && resp.status().is_success()
                && let Ok(body) = resp.text().await
            {
                if needles.iter().all(|n| body.contains(n)) {
                    return Ok(body);
                }
                last = body;
            }
            if let Some(reason) = self.died() {
                return Err(format!(
                    "the service stopped answering {url} before its body carried \
                     {needles:?}: {reason}\nlast body:\n{last}"
                ));
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "timed out polling {url} after {timeout:?}{}\nlast body:\n{last}",
                    self.diagnostics()
                ));
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }

    /// Ask the service to shut down: SIGTERM on unix, a hard kill elsewhere.
    fn terminate(&self) {
        #[cfg(unix)]
        unsafe {
            libc::kill(self.child.id() as libc::pid_t, libc::SIGTERM);
        }
        #[cfg(not(unix))]
        {
            // Windows: no SIGTERM, kill directly via a separate Command. Its
            // own output is discarded, so a child that already exited does not
            // leave a taskkill error in the test's stderr.
            std::process::Command::new("taskkill")
                .args(["/PID", &self.child.id().to_string(), "/F"])
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .ok();
        }
    }

    /// Wait for the child to exit, polling every 100 ms. `None` on timeout.
    fn wait_exit(&mut self, timeout: Duration) -> Option<std::process::ExitStatus> {
        let deadline = Instant::now() + timeout;
        loop {
            match self.child.try_wait() {
                Ok(Some(status)) => return Some(status),
                Ok(None) => {}
                Err(_) => return None,
            }
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

/// A client whose per-request timeout is short enough that a stuck socket does
/// not eat the whole budget in one attempt.
fn probe_client() -> reqwest::Client {
    saci::service::install_aws_lc_rs_provider();
    reqwest::Client::builder()
        .timeout(Duration::from_millis(500))
        .build()
        .expect("build the probe client")
}

/// A client for the requests that answer only once the service has done the work, a
/// backfill's whole run or a reload's rebuild, and that no loop retries.
///
/// Such a request takes as long as the machine lets the service work, so it gets
/// [`STARTUP_BUDGET`] like every other wait here. [`probe_client`]'s 500 ms suits a poll,
/// where a miss costs one more attempt, and fails a request nothing repeats: a synchronous
/// `POST` answered after half a second on an oversubscribed runner is slow, not wrong.
#[cfg(all(feature = "connector-file", feature = "codec-csv"))]
fn control_client() -> reqwest::Client {
    saci::service::install_aws_lc_rs_provider();
    reqwest::Client::builder()
        .timeout(STARTUP_BUDGET)
        .build()
        .expect("build the control client")
}

/// Lock through a poisoned mutex: a panicking reader thread must not make the
/// child's output unreadable, which is exactly when it is wanted.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Both of the child's output streams, appended to a failure message.
fn diagnostics(stdout: &Mutex<Vec<String>>, stderr: &NamedTempFile) -> String {
    let out = lock(stdout).join("\n");
    let err = std::fs::read_to_string(stderr.path()).unwrap_or_default();
    format!("\n--- child stdout ---\n{out}\n--- child stderr ---\n{err}")
}

/// Writes a minimal standalone config to a temp file. `data_dir` keeps each
/// test isolated, and `http.bind` uses port 0 so the binary picks an ephemeral
/// port and prints the address.
fn write_standalone_config(data_dir: &std::path::Path) -> NamedTempFile {
    let mut f = NamedTempFile::new().expect("tempfile");
    let data_dir_str = data_dir.to_string_lossy().replace('\\', "/");

    // FileSource/FileSink give a real, always-buildable pipeline: the file
    // exists (or, for the sink, its parent directory does) before the
    // service ever boots, matching examples/configs/standalone.kdl. A
    // ChannelSource/ChannelSink pair would need a `name` and a registered
    // channel bridge, which is beside the point for a boot/HTTP smoke test.
    let input_path = data_dir.join("smoke-in.csv");
    std::fs::write(&input_path, "id\n1\n").expect("write input csv");
    let input_path_str = input_path.to_string_lossy().replace('\\', "/");
    let output_path_str = data_dir
        .join("smoke-out.csv")
        .to_string_lossy()
        .replace('\\', "/");

    write!(
        f,
        r#"
mode "standalone"

node id=1 data_dir="{data_dir_str}"

run "continuous"

workflow "smoke" {{
    codec "csv_fmt" format="csv" {{
        config has_headers=#true
    }}
    source "in" connector="file" component="Ping" codec="csv_fmt" {{
        config {{
            path "{input_path_str}"
            field "id" type="int64" nullable=#false
        }}
    }}
    sink "out" connector="file" component="Ping" codec="csv_fmt" {{
        config {{
            path "{output_path_str}"
            field "id" type="int64" nullable=#false
        }}
    }}
    link from="in" to="out"
}}

http bind="127.0.0.1:0"
"#
    )
    .expect("write config");
    f
}

/// Write a deliberately malformed config to a temp file.
fn write_bad_config() -> NamedTempFile {
    let mut f = NamedTempFile::new().expect("tempfile");
    // Unterminated string, so the KDL parse fails.
    writeln!(f, "this \"unclosed").expect("write bad config");
    f
}

#[test]
fn test_help_output_contains_all_subcommands() {
    let output = std::process::Command::new(BIN)
        .arg("--help")
        .output()
        .expect("failed to run saci-service --help");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let combined = format!("{stdout}{stderr}");

    for cmd in &["serve", "validate", "status", "cluster"] {
        assert!(
            combined.contains(cmd),
            "help output missing '{cmd}': {combined}"
        );
    }
}

#[test]
fn test_validate_valid_config_exits_zero() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let config = write_standalone_config(dir.path());
    let status = std::process::Command::new(BIN)
        .arg("validate")
        .arg("--config")
        .arg(config.path())
        .status()
        .expect("failed to run validate");

    assert!(status.success(), "validate should exit 0 on valid config");
}

#[test]
fn test_validate_invalid_config_exits_nonzero() {
    let config = write_bad_config();
    let status = std::process::Command::new(BIN)
        .arg("validate")
        .arg("--config")
        .arg(config.path())
        .status()
        .expect("failed to run validate");

    assert!(
        !status.success(),
        "validate should exit nonzero on invalid config"
    );
}

#[test]
fn test_validate_output_contains_node_info() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let config = write_standalone_config(dir.path());
    let output = std::process::Command::new(BIN)
        .arg("validate")
        .arg("--config")
        .arg(config.path())
        .output()
        .expect("failed to run validate");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("node.id"),
        "validate output should contain node.id: {stdout}"
    );
    assert!(
        stdout.contains("standalone"),
        "validate output should contain mode: {stdout}"
    );
}

#[tokio::test]
async fn test_serve_health_endpoint_returns_200() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let config = write_standalone_config(dir.path());

    let mut service = Service::spawn(config.path());
    let health_url = service.url("/health");
    let polled = service.poll_until_200(&health_url, STARTUP_BUDGET).await;

    service.terminate();
    let exit = service.wait_exit(SHUTDOWN_BUDGET);

    polled.unwrap_or_else(|e| panic!("/health must answer 200 after startup: {e}"));
    assert!(
        exit.is_some(),
        "the service must exit within {SHUTDOWN_BUDGET:?} of SIGTERM{}",
        service.diagnostics()
    );
}

/// `/metrics` must carry series that real code writes, not just descriptors.
///
/// `saci_workflow_passes_total` comes from the standalone runner's pass
/// counter and the three service gauges come from the HTTP watchdog tick, so a
/// body containing all four proves both writers ran. The pass counter is
/// recorded once per workflow, so every sample of it names its `workflow`.
#[tokio::test]
async fn test_metrics_endpoint_exposes_written_series() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let config = write_standalone_config(dir.path());

    let mut service = Service::spawn(config.path());
    let metrics_url = service.url("/metrics");
    let expected = [
        "saci_workflow_passes_total{",
        "saci_watchdog_ticks_total",
        "saci_ready",
        "saci_uptime_seconds",
    ];
    let body = service
        .poll_until_body_contains(&metrics_url, &expected, STARTUP_BUDGET)
        .await;

    service.terminate();
    let exit = service.wait_exit(SHUTDOWN_BUDGET);

    let body = body.unwrap_or_else(|e| panic!("{e}"));
    for name in expected {
        assert!(
            body.contains(name),
            "/metrics should carry {name}, body was:\n{body}"
        );
    }
    let passes: Vec<&str> = body
        .lines()
        .filter(|line| line.starts_with("saci_workflow_passes_total{"))
        .collect();
    assert!(
        !passes.is_empty(),
        "/metrics should carry a saci_workflow_passes_total sample, body was:\n{body}"
    );
    for line in &passes {
        assert!(
            line.contains("workflow=\""),
            "every saci_workflow_passes_total sample names its workflow: {line}"
        );
    }
    assert!(
        exit.is_some(),
        "the service must exit within {SHUTDOWN_BUDGET:?} of SIGTERM{}",
        service.diagnostics()
    );
}

#[tokio::test]
async fn test_status_subcommand_hits_running_service() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let config = write_standalone_config(dir.path());

    let mut service = Service::spawn(config.path());
    let health_url = service.url("/health");
    service
        .poll_until_200(&health_url, STARTUP_BUDGET)
        .await
        .unwrap_or_else(|e| panic!("the service did not start: {e}"));

    let addr = service.url("");
    let output = std::process::Command::new(BIN)
        .arg("status")
        .arg("--url")
        .arg(&addr)
        .output()
        .expect("failed to run status");

    let status_stdout = String::from_utf8_lossy(&output.stdout);
    let status_stderr = String::from_utf8_lossy(&output.stderr);

    service.terminate();
    service.wait_exit(SHUTDOWN_BUDGET);

    assert!(
        output.status.success(),
        "status command should exit 0, stderr: {status_stderr}"
    );
    assert!(
        status_stdout.contains("node"),
        "status output should contain 'node': {status_stdout}"
    );
}

/// `serve` is callable as a library: it serves the control plane on the listener
/// it is handed, and cancelling `ServeOptions::shutdown` drains the runner, the
/// HTTP server and the watchdog inside the budget and reports `Clean`, with
/// `announce: false` keeping stdout quiet.
///
/// This is the only test in the binary that calls `serve` in-process, so the
/// process-wide tracing subscriber and meter provider it installs are its own.
#[tokio::test]
async fn test_serve_returns_clean_after_shutdown_token_fires() {
    use saci::service::{ServeExit, ServeOptions, ServiceBuilder, ServiceConfig, serve};

    let dir = tempfile::TempDir::new().expect("tempdir");
    let config_file = write_standalone_config(dir.path());
    let text = std::fs::read_to_string(config_file.path()).expect("read config");
    let config = ServiceConfig::from_kdl(&text).expect("config parses");

    // Bound here and handed over, so the port is known before `serve` starts
    // and nothing else can take it.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind the control plane");
    let addr = listener.local_addr().expect("the listener's address");

    let shutdown = tokio_util::sync::CancellationToken::new();
    let options = ServeOptions {
        config_path: None,
        announce: false,
        shutdown: Some(shutdown.clone()),
        http_listener: Some(Arc::new(listener)),
    };
    // `serve` runs its runners inline and is not `Send`, so it shares this
    // task with the trigger instead of being spawned. `fired` records that
    // the token was cancelled before `serve` returned: a runner that ended on
    // its own would also yield `Clean`, and this tells the two apart.
    // `answered` records that `/health` replied on the handed listener first.
    let fired = std::sync::atomic::AtomicBool::new(false);
    let answered = std::sync::atomic::AtomicBool::new(false);
    let stop = async {
        let client = probe_client();
        let deadline = Instant::now() + STARTUP_BUDGET;
        while Instant::now() < deadline {
            if let Ok(resp) = client.get(format!("http://{addr}/health")).send().await
                && resp.status().is_success()
            {
                answered.store(true, std::sync::atomic::Ordering::SeqCst);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        fired.store(true, std::sync::atomic::Ordering::SeqCst);
        shutdown.cancel();
    };
    let run = async {
        let exit = serve(config, ServiceBuilder::new(), options).await;
        (exit, fired.load(std::sync::atomic::Ordering::SeqCst))
    };
    let ((exit, stopped_by_token), ()) =
        tokio::time::timeout(STARTUP_BUDGET + SHUTDOWN_BUDGET, async {
            tokio::join!(run, stop)
        })
        .await
        .expect("serve must stop within its budget");

    assert!(
        stopped_by_token,
        "serve returned before the shutdown token was cancelled"
    );
    assert!(
        answered.load(std::sync::atomic::Ordering::SeqCst),
        "/health must answer on the listener handed to serve within {STARTUP_BUDGET:?}"
    );
    assert_eq!(
        exit.expect("serve returns Ok after a requested shutdown"),
        ServeExit::Clean
    );
}

/// An HTTP bind that fails does not stop `serve`: the failure is logged and the
/// runners go on, so a service whose control plane address is taken still
/// drains and exits on a stop signal.
#[test]
fn test_serve_keeps_running_when_the_http_bind_fails() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let config = write_standalone_config(dir.path());
    // Held until the end of the test, so the child's bind cannot succeed.
    let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("bind the taken port");
    let addr = taken.local_addr().expect("the taken port's address");

    let mut service = Service::spawn_on(config.path(), &addr.to_string());
    let deadline = Instant::now() + STARTUP_BUDGET;
    while !service.diagnostics().contains("http server failed") {
        if let Some(reason) = service.died() {
            panic!("the service stopped on a failed HTTP bind: {reason}");
        }
        assert!(
            Instant::now() < deadline,
            "the failed HTTP bind was never logged{}",
            service.diagnostics()
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    // The runner owns the process now; give a service that was going to give
    // up on the failed bind time to do it.
    std::thread::sleep(Duration::from_secs(1));
    let died = service.died();

    service.terminate();
    let exit = service.wait_exit(SHUTDOWN_BUDGET);

    assert!(
        died.is_none(),
        "the service must keep running after a failed HTTP bind: {died:?}"
    );
    assert!(
        exit.is_some(),
        "the service must exit within {SHUTDOWN_BUDGET:?} of the stop signal{}",
        service.diagnostics()
    );
    drop(taken);
}

#[cfg(all(
    feature = "connector-file",
    feature = "codec-csv",
    feature = "connector-redb"
))]
#[tokio::test]
async fn test_backfill_and_cursor_endpoints_and_cli() {
    use saci::service::{RedbStateClient, SourceCursorMeta};

    let dir = tempfile::TempDir::new().expect("tempdir");
    let d = dir.path().to_string_lossy().replace('\\', "/");
    let input_csv = dir.path().join("events.csv");
    std::fs::write(
        &input_csv,
        "id,ts\n1,2025-01-15T00:00:00Z\n2,2025-02-05T12:00:00Z\n3,2025-03-01T00:00:00Z\n",
    )
    .expect("write input csv");

    let redb_path = dir.path().join("state.redb");
    {
        let state = RedbStateClient::open(&redb_path).expect("open redb");
        // Cursor writes keep the current row only; history is the periodic checkpoint.
        let first = SourceCursorMeta {
            items_processed: 10,
            last_batch_at_ms: 1_000,
        };
        let second = SourceCursorMeta {
            items_processed: 25,
            last_batch_at_ms: 2_000,
        };
        state
            .save_checkpoint("orders", 1_000, &[("src_in", first, None)], &[])
            .await
            .expect("save checkpoint 1");
        state
            .save_checkpoint("orders", 2_000, &[("src_in", second, None)], &[])
            .await
            .expect("save checkpoint 2");
        state
            .save_source_cursor("orders", "src_in", second)
            .await
            .expect("save current cursor");
    }

    let kdl = format!(
        r#"
mode "standalone"
node id=1 name="backfill-node" data_dir="{d}"
run "continuous"

variables {{
    OUT_TAG "live"
}}

store "redb" path="{d}/state.redb" batch_resume=#true

workflow "orders" {{
    codec "csv_fmt" format="csv" {{
        config has_headers=#true
    }}
    source "src_in" connector="file" component="Event" codec="csv_fmt" {{
        config {{
            path "{d}/events.csv"
            field "id" type="int64" nullable=#false
            field "ts" type="utf8" nullable=#false
        }}
    }}
    sink "dst_out" connector="file" component="Event" codec="csv_fmt" {{
        config {{
            path "{d}/events_${{OUT_TAG}}.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "ts" type="utf8" nullable=#false
        }}
    }}
    link from="src_in" to="dst_out"
}}

http bind="127.0.0.1:0" control=#true
observability log_level="warn"
"#
    );
    let cfg_path = dir.path().join("service.kdl");
    std::fs::write(&cfg_path, &kdl).expect("write config");

    let mut service = Service::spawn(&cfg_path);
    let health_url = service.url("/health");
    service
        .poll_until_200(&health_url, STARTUP_BUDGET)
        .await
        .expect("service starts");

    let client = control_client();
    // 1. Trigger parameterized time-windowed backfill over HTTP.
    let bf_resp = client
        .post(service.url("/api/workflows/orders/backfill"))
        .json(&serde_json::json!({
            "start_date": "2025-02-01T00:00:00Z",
            "end_date": "2025-02-10T23:59:59Z",
            "time_field": "ts",
            "params": { "OUT_TAG": "bf1" },
            "reset_state": true
        }))
        .send()
        .await
        .expect("POST backfill");
    assert_eq!(bf_resp.status(), 200);
    let bf_json: serde_json::Value = bf_resp.json().await.expect("backfill JSON");
    assert_eq!(bf_json["workflow"], "orders");
    assert_eq!(bf_json["rows_processed"], 1);
    let bf_out = std::fs::read_to_string(dir.path().join("events_bf1.csv")).expect("bf1 output");
    assert!(bf_out.contains("2,2025-02-05T12:00:00Z"), "got: {bf_out}");
    assert!(!bf_out.contains("1,2025-01-15"), "outside window: {bf_out}");

    // 2. Inspect cursors and roll back to earliest checkpoint via HTTP + CLI.
    let cursors_resp = client
        .get(service.url("/api/workflows/orders/cursors"))
        .send()
        .await
        .expect("GET cursors");
    assert_eq!(cursors_resp.status(), 200);
    let cursors_json: serde_json::Value = cursors_resp.json().await.expect("cursors JSON");
    let checkpoints = cursors_json["checkpoints_unix_ms"]
        .as_array()
        .expect("checkpoints array");
    assert!(
        checkpoints.len() >= 2,
        "expected >=2 checkpoints: {cursors_json}"
    );
    let first_ts = checkpoints[0].as_u64().expect("u64 timestamp");

    let reset_resp = client
        .post(service.url("/api/workflows/orders/cursors/reset"))
        .json(&serde_json::json!({ "to_unix_ms": first_ts }))
        .send()
        .await
        .expect("POST cursors/reset");
    assert_eq!(reset_resp.status(), 200);
    let reset_json: serde_json::Value = reset_resp.json().await.expect("reset JSON");
    assert_eq!(reset_json["cursors"][0]["items_processed"], 10);
    // The reset queues a seek per source; the live runner applies it after the restart.
    assert_eq!(reset_json["seeks"][0]["source"], "src_in");
    assert_eq!(reset_json["seeks"][0]["state"], "pending");

    // Also verify `saci-service cursor list`, `cursor reset`, and `backfill --local` CLI subcommands.
    let cli_out = std::process::Command::new(BIN)
        .args(["cursor", "list", "orders", "--url", &service.url("")])
        .output()
        .expect("run cursor list CLI");
    assert!(
        cli_out.status.success(),
        "cursor list failed: {}",
        String::from_utf8_lossy(&cli_out.stderr)
    );

    service.terminate();
    service.wait_exit(SHUTDOWN_BUDGET);

    let bf_local_out = std::process::Command::new(BIN)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "backfill",
            "orders",
            "--start",
            "2025-02-01",
            "--end",
            "2025-02-10",
            "--time-field",
            "ts",
            "--param",
            "OUT_TAG=localbf",
            "--reset-state",
            "--local",
        ])
        .output()
        .expect("run backfill --local CLI");
    assert!(
        bf_local_out.status.success(),
        "backfill --local failed: {}",
        String::from_utf8_lossy(&bf_local_out.stderr)
    );
    let local_out =
        std::fs::read_to_string(dir.path().join("events_localbf.csv")).expect("localbf output");
    assert!(local_out.contains("2,2025-02-05T12:00:00Z"));
    assert!(!local_out.contains("1,2025-01-15"));
}

#[cfg(all(
    feature = "connector-file",
    feature = "codec-csv",
    feature = "connector-redb",
    feature = "inspector"
))]
#[tokio::test]
async fn test_hot_reload_syncs_newly_added_dlq_workflow_and_rejects_broken_reload() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let d = dir.path().to_string_lossy().replace('\\', "/");
    std::fs::write(dir.path().join("orders.csv"), "id,total\n1,10.0\n").expect("write csv");

    let kdl_initial = format!(
        r#"
mode "standalone"
node id=1 name="dlq-reload-node" data_dir="{d}"
run "continuous"

workflow "base" {{
    codec "base_csv" format="csv" {{ config has_headers=#true }}
    source "base_in" connector="file" component="Order" codec="base_csv" {{
        config {{
            path "{d}/orders.csv"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    sink "base_out" connector="file" component="Order" codec="base_csv" {{
        config {{
            path "{d}/base_out.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    link from="base_in" to="base_out"
}}

http bind="127.0.0.1:0" control=#true reload_body=#true
observability log_level="warn" {{
    inspector enabled=#true
}}
"#
    );

    let cfg_path = dir.path().join("service.kdl");
    std::fs::write(&cfg_path, &kdl_initial).expect("write initial");

    let mut service = Service::spawn(&cfg_path);
    let health_url = service.url("/health");
    service
        .poll_until_200(&health_url, STARTUP_BUDGET)
        .await
        .expect("service starts");

    let client = control_client();
    // 1. Failing pre-build on an added workflow returns 400 and keeps base intact.
    let broken_kdl = format!(
        r#"
mode "standalone"
node id=1 name="dlq-reload-node" data_dir="{d}"
run "continuous"

workflow "base" {{
    codec "base_csv" format="csv" {{ config has_headers=#true }}
    source "base_in" connector="file" component="Order" codec="base_csv" {{
        config {{
            path "{d}/orders.csv"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    sink "base_out" connector="file" component="Order" codec="base_csv" {{
        config {{
            path "{d}/base_out.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    link from="base_in" to="base_out"
}}

workflow "broken" {{
    codec "b_csv" format="csv" {{ config has_headers=#true }}
    source "b_in" connector="file" component="Order" codec="b_csv" {{
        config {{
            path "{d}/does_not_exist.csv"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    sink "b_out" connector="file" component="Order" codec="b_csv" {{
        config {{
            path "{d}/b_out.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    link from="b_in" to="b_out"
}}

http bind="127.0.0.1:0" control=#true reload_body=#true
observability log_level="warn" {{
    inspector enabled=#true
}}
"#
    );
    let broken_resp = client
        .post(service.url("/api/reload"))
        .body(broken_kdl)
        .send()
        .await
        .expect("POST broken reload");
    assert_eq!(broken_resp.status(), 400);

    // 2. Reload adding a workflow with a `dlq "redb"` block succeeds via CLI `saci-service reload --file`
    //    and exposes it under `GET /api/dlq`.
    let with_dlq_path = dir.path().join("with_dlq.kdl");
    let with_dlq_kdl = format!(
        r#"
mode "standalone"
node id=1 name="dlq-reload-node" data_dir="{d}"
run "continuous"

workflow "base" {{
    codec "base_csv" format="csv" {{ config has_headers=#true }}
    source "base_in" connector="file" component="Order" codec="base_csv" {{
        config {{
            path "{d}/orders.csv"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    sink "base_out" connector="file" component="Order" codec="base_csv" {{
        config {{
            path "{d}/base_out.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    link from="base_in" to="base_out"
}}

workflow "with_dlq" {{
    codec "d_csv" format="csv" {{ config has_headers=#true }}
    source "d_in" connector="file" component="Order" codec="d_csv" {{
        config {{
            path "{d}/orders.csv"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    sink "d_out" connector="file" component="Order" codec="d_csv" {{
        config {{
            path "{d}/d_out.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    dlq "redb" {{
        directory "{d}/dlq"
    }}
    link from="d_in" to="d_out"
}}

http bind="127.0.0.1:0" control=#true reload_body=#true
observability log_level="warn" {{
    inspector enabled=#true
}}
"#
    );
    std::fs::write(&with_dlq_path, &with_dlq_kdl).expect("write with_dlq");

    let reload_cli = std::process::Command::new(BIN)
        .args([
            "reload",
            "--file",
            with_dlq_path.to_str().unwrap(),
            "--url",
            &service.url(""),
        ])
        .output()
        .expect("run reload CLI");
    assert!(
        reload_cli.status.success(),
        "reload CLI failed: {}{}",
        String::from_utf8_lossy(&reload_cli.stderr),
        service.diagnostics()
    );

    let dlq_resp = client
        .get(service.url("/api/dlq"))
        .send()
        .await
        .expect("GET /api/dlq");
    assert_eq!(dlq_resp.status(), 200);
    let dlq_json: serde_json::Value = dlq_resp.json().await.expect("dlq json");
    let entries = dlq_json.as_array().expect("dlq array");
    assert!(
        entries.iter().any(|e| e["workflow"] == "with_dlq"),
        "expected hot-reloaded DLQ workflow in /api/dlq: {dlq_json}"
    );

    service.terminate();
    service.wait_exit(SHUTDOWN_BUDGET);
}

#[cfg(all(
    feature = "connector-file",
    feature = "codec-csv",
    feature = "inspector"
))]
#[tokio::test]
async fn test_live_reload_over_http_and_sighup() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let d = dir.path().to_string_lossy().replace('\\', "/");
    let in_csv = dir.path().join("orders.csv");
    std::fs::write(&in_csv, "id,total\n1,10.0\n").expect("write csv");

    let kdl_v1 = format!(
        r#"
mode "standalone"
node id=1 name="reload-node" data_dir="{d}"
run "continuous"

workflow "steady" {{
    codec "steady_csv" format="csv" {{ config has_headers=#true }}
    source "steady_in" connector="file" component="Order" codec="steady_csv" {{
        config {{
            path "{d}/orders.csv"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    sink "steady_out" connector="file" component="Order" codec="steady_csv" {{
        config {{
            path "{d}/steady_out.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    link from="steady_in" to="steady_out"
}}

workflow "legacy" {{
    codec "legacy_csv" format="csv" {{ config has_headers=#true }}
    source "legacy_in" connector="file" component="Order" codec="legacy_csv" {{
        config {{
            path "{d}/orders.csv"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    sink "legacy_out" connector="file" component="Order" codec="legacy_csv" {{
        config {{
            path "{d}/legacy_out.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    link from="legacy_in" to="legacy_out"
}}

http bind="127.0.0.1:0" control=#true reload_body=#true
observability log_level="warn" {{
    inspector enabled=#true
}}
"#
    );

    let cfg_path = dir.path().join("service.kdl");
    std::fs::write(&cfg_path, &kdl_v1).expect("write v1");

    let mut service = Service::spawn(&cfg_path);
    let health_url = service.url("/health");
    service
        .poll_until_200(&health_url, STARTUP_BUDGET)
        .await
        .expect("service starts");

    let client = control_client();
    let topo1: serde_json::Value = client
        .get(service.url("/api/topology"))
        .send()
        .await
        .expect("GET topology")
        .json()
        .await
        .expect("topology JSON");
    let v1 = topo1["version"].as_u64().expect("version u64");

    // 1. Invalid reload returns 400 and leaves running workflows untouched.
    let bad_resp = client
        .post(service.url("/api/reload"))
        .body("not valid kdl {{{")
        .send()
        .await
        .expect("POST bad reload");
    assert_eq!(bad_resp.status(), 400);

    // 2. Valid HTTP reload removes `legacy`, adds `added_wf`, leaves `steady` uninterrupted.
    let kdl_v2 = format!(
        r#"
mode "standalone"
node id=1 name="reload-node" data_dir="{d}"
run "continuous"

workflow "steady" {{
    codec "steady_csv" format="csv" {{ config has_headers=#true }}
    source "steady_in" connector="file" component="Order" codec="steady_csv" {{
        config {{
            path "{d}/orders.csv"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    sink "steady_out" connector="file" component="Order" codec="steady_csv" {{
        config {{
            path "{d}/steady_out.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    link from="steady_in" to="steady_out"
}}

workflow "added_wf" {{
    codec "added_csv" format="csv" {{ config has_headers=#true }}
    source "added_in" connector="file" component="Order" codec="added_csv" {{
        config {{
            path "{d}/orders.csv"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    sink "added_out" connector="file" component="Order" codec="added_csv" {{
        config {{
            path "{d}/added_out.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    link from="added_in" to="added_out"
}}

http bind="127.0.0.1:0" control=#true reload_body=#true
observability log_level="warn" {{
    inspector enabled=#true
}}
"#
    );

    let reload_resp = client
        .post(service.url("/api/reload"))
        .body(kdl_v2)
        .send()
        .await
        .expect("POST reload");
    assert_eq!(reload_resp.status(), 200);
    let report: serde_json::Value = reload_resp.json().await.expect("reload JSON");
    assert_eq!(report["added"], serde_json::json!(["added_wf"]));
    assert_eq!(report["removed"], serde_json::json!(["legacy"]));
    assert_eq!(report["unchanged"], serde_json::json!(["steady"]));
    let v2 = report["topology_version"].as_u64().expect("version u64");
    assert!(v2 > v1, "expected topology version bump: v1={v1}, v2={v2}");

    let steady_wf: serde_json::Value = client
        .get(service.url("/api/workflows/steady"))
        .send()
        .await
        .expect("GET steady")
        .json()
        .await
        .expect("steady JSON");
    assert_eq!(steady_wf["runs"], 1, "unchanged workflow was not rebuilt");

    // 3. Unix SIGHUP reloads the updated file on disk.
    #[cfg(unix)]
    {
        let kdl_v3 = format!(
            r#"
mode "standalone"
node id=1 name="reload-node" data_dir="{d}"
run "continuous"

workflow "steady" {{
    codec "steady_csv" format="csv" {{ config has_headers=#true }}
    source "steady_in" connector="file" component="Order" codec="steady_csv" {{
        config {{
            path "{d}/orders.csv"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    sink "steady_out" connector="file" component="Order" codec="steady_csv" {{
        config {{
            path "{d}/steady_out.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    link from="steady_in" to="steady_out"
}}

workflow "sighup_wf" {{
    codec "sighup_csv" format="csv" {{ config has_headers=#true }}
    source "sighup_in" connector="file" component="Order" codec="sighup_csv" {{
        config {{
            path "{d}/orders.csv"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    sink "sighup_out" connector="file" component="Order" codec="sighup_csv" {{
        config {{
            path "{d}/sighup_out.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    link from="sighup_in" to="sighup_out"
}}

http bind="127.0.0.1:0" control=#true
observability log_level="warn" {{
    inspector enabled=#true
}}
"#
        );
        std::fs::write(&cfg_path, &kdl_v3).expect("write v3");
        let pid = service.child.id().to_string();
        let status = std::process::Command::new("kill")
            .args(["-HUP", &pid])
            .status()
            .expect("send SIGHUP");
        assert!(status.success(), "kill -HUP succeeded");

        let deadline = Instant::now() + STARTUP_BUDGET;
        loop {
            let resp = client
                .get(service.url("/api/workflows/sighup_wf"))
                .send()
                .await
                .expect("GET sighup_wf");
            if resp.status() == 200 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for sighup_wf after SIGHUP"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    service.terminate();
    service.wait_exit(SHUTDOWN_BUDGET);
}

/// The CSV file workflow the lifecycle tests below share: `source_file` is read, and
/// `base_out.csv` is truncated on open, so a second sink on that path is an exclusive clash.
#[cfg(all(feature = "connector-file", feature = "codec-csv"))]
fn base_workflow_kdl(d: &str, source_file: &str, control: bool) -> String {
    format!(
        r#"
mode "standalone"
node id=1 name="lifecycle-node" data_dir="{d}"
run "continuous"

workflow "base" {{
    codec "base_csv" format="csv" {{ config has_headers=#true }}
    source "base_in" connector="file" component="Order" codec="base_csv" {{
        config {{
            path "{d}/{source_file}"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    sink "base_out" connector="file" component="Order" codec="base_csv" {{
        config {{
            path "{d}/base_out.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    link from="base_in" to="base_out"
}}

http bind="127.0.0.1:0" control=#{control} reload_body=#true
observability log_level="warn"
"#
    )
}

/// `(state, runs)` of workflow `id` from `GET /api/workflows/{id}`.
#[cfg(all(feature = "connector-file", feature = "codec-csv"))]
async fn workflow_state(
    client: &reqwest::Client,
    service: &Service,
    id: &str,
) -> Option<(String, u64)> {
    let resp = client
        .get(service.url(&format!("/api/workflows/{id}")))
        .send()
        .await
        .ok()?;
    if resp.status() != 200 {
        return None;
    }
    let json: serde_json::Value = resp.json().await.ok()?;
    Some((json["state"].as_str()?.to_string(), json["runs"].as_u64()?))
}

/// Poll until workflow `id` is `running` with at least `runs` runs.
#[cfg(all(feature = "connector-file", feature = "codec-csv"))]
async fn wait_running(client: &reqwest::Client, service: &Service, id: &str, runs: u64) -> u64 {
    let deadline = Instant::now() + STARTUP_BUDGET;
    loop {
        if let Some((state, seen)) = workflow_state(client, service, id).await
            && state == "running"
            && seen >= runs
        {
            return seen;
        }
        assert!(
            Instant::now() < deadline,
            "workflow '{id}' never reached running with {runs} runs{}",
            service.diagnostics()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A reload whose changed workflow does not build must not take it down: the old definition
/// stops only because its sink target is exclusive, and it is restarted when the new one
/// fails to build. The reload is refused, and `current_config` is unchanged, so the same
/// reload is refused again instead of being reported as a no-op.
#[cfg(all(feature = "connector-file", feature = "codec-csv"))]
#[tokio::test]
async fn reload_with_a_broken_changed_workflow_keeps_it_running() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let d = dir.path().to_string_lossy().replace('\\', "/");
    std::fs::write(dir.path().join("orders.csv"), "id,total\n1,10.0\n").expect("write csv");
    let cfg_path = dir.path().join("service.kdl");
    std::fs::write(&cfg_path, base_workflow_kdl(&d, "orders.csv", true)).expect("write v1");

    let mut service = Service::spawn(&cfg_path);
    let health_url = service.url("/health");
    service
        .poll_until_200(&health_url, STARTUP_BUDGET)
        .await
        .expect("service starts");
    let client = probe_client();
    let control = control_client();
    wait_running(&client, &service, "base", 1).await;

    let broken = base_workflow_kdl(&d, "missing.csv", true);
    let refused = control
        .post(service.url("/api/reload"))
        .body(broken.clone())
        .send()
        .await
        .expect("POST broken reload");
    assert_eq!(refused.status(), 400);
    let body = refused.text().await.expect("reload error body");
    assert!(
        body.contains("base"),
        "the refusal names the workflow: {body}"
    );

    // The stop was for the exclusive sink target: the previous definition runs again.
    let runs = wait_running(&client, &service, "base", 2).await;
    assert_eq!(runs, 2, "stopped once for the swap, restarted once");

    let again = control
        .post(service.url("/api/reload"))
        .body(broken)
        .send()
        .await
        .expect("POST the same broken reload");
    assert_eq!(
        again.status(),
        400,
        "the broken definition was not adopted as the current one"
    );
    wait_running(&client, &service, "base", 3).await;

    service.terminate();
    service.wait_exit(SHUTDOWN_BUDGET);
}

/// The state client is opened once on the store file, so a reload that changes the `store`
/// block is refused before anything stops.
#[cfg(all(feature = "connector-file", feature = "codec-csv"))]
#[tokio::test]
async fn reload_with_a_changed_store_block_is_refused() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let d = dir.path().to_string_lossy().replace('\\', "/");
    std::fs::write(dir.path().join("orders.csv"), "id,total\n1,10.0\n").expect("write csv");
    let cfg_path = dir.path().join("service.kdl");
    std::fs::write(&cfg_path, base_workflow_kdl(&d, "orders.csv", true)).expect("write v1");

    let mut service = Service::spawn(&cfg_path);
    let health_url = service.url("/health");
    service
        .poll_until_200(&health_url, STARTUP_BUDGET)
        .await
        .expect("service starts");
    let client = probe_client();
    let before = wait_running(&client, &service, "base", 1).await;

    let with_store = format!(
        "{}\nstore \"redb\" path=\"{d}/state.redb\"\n",
        base_workflow_kdl(&d, "orders.csv", true)
    );
    let refused = control_client()
        .post(service.url("/api/reload"))
        .body(with_store)
        .send()
        .await
        .expect("POST reload");
    assert_eq!(refused.status(), 400);
    let body = refused.text().await.expect("reload error body");
    assert!(body.contains("the store block changed"), "{body}");
    let (state, runs) = workflow_state(&client, &service, "base")
        .await
        .expect("workflow state");
    assert_eq!(
        (state.as_str(), runs),
        ("running", before),
        "nothing stopped"
    );

    service.terminate();
    service.wait_exit(SHUTDOWN_BUDGET);
}

/// With the control plane off there is no supervisor to restart a workflow, so the reload
/// itself has to leave it running: a broken file on SIGHUP is refused, logged, and the old
/// definition keeps counting iterations.
#[cfg(all(unix, feature = "connector-file", feature = "codec-csv"))]
#[tokio::test]
async fn sighup_with_a_broken_changed_workflow_and_control_off_keeps_it_running() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let d = dir.path().to_string_lossy().replace('\\', "/");
    std::fs::write(dir.path().join("orders.csv"), "id,total\n1,10.0\n").expect("write csv");
    let cfg_path = dir.path().join("service.kdl");
    std::fs::write(&cfg_path, base_workflow_kdl(&d, "orders.csv", false)).expect("write v1");

    let mut service = Service::spawn(&cfg_path);
    let health_url = service.url("/health");
    service
        .poll_until_200(&health_url, STARTUP_BUDGET)
        .await
        .expect("service starts");
    let client = probe_client();

    async fn iterations(client: &reqwest::Client, service: &Service) -> Option<u64> {
        let json: serde_json::Value = client
            .get(service.url("/status"))
            .send()
            .await
            .ok()?
            .json()
            .await
            .ok()?;
        json["standalone"][0]["iterations"].as_u64()
    }

    // The SIGHUP handler is installed before the workflows are polled, so a workflow that
    // has iterated proves a signal will be handled instead of killing the process.
    let deadline = Instant::now() + STARTUP_BUDGET;
    while iterations(&client, &service).await < Some(1) {
        assert!(
            Instant::now() < deadline,
            "the workflow never iterated{}",
            service.diagnostics()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    std::fs::write(&cfg_path, base_workflow_kdl(&d, "missing.csv", false)).expect("write broken");
    let pid = service.child.id().to_string();
    let status = std::process::Command::new("kill")
        .args(["-HUP", &pid])
        .status()
        .expect("send SIGHUP");
    assert!(status.success(), "kill -HUP succeeded");

    let deadline = Instant::now() + STARTUP_BUDGET;
    while !service
        .diagnostics()
        .contains("SIGHUP configuration reload failed")
    {
        assert!(
            Instant::now() < deadline,
            "the failed reload was never logged{}",
            service.diagnostics()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    service
        .poll_until_200(&health_url, STARTUP_BUDGET)
        .await
        .expect("the service still answers");

    // Before the fix the old runner was gone and this counter froze. A restarted runner starts
    // its count again, so liveness is the counter changing between samples, not rising past
    // the one taken first.
    let mut last = iterations(&client, &service)
        .await
        .expect("a standalone workflow is reported");
    let deadline = Instant::now() + STARTUP_BUDGET;
    loop {
        let now = iterations(&client, &service).await;
        if now.is_some() && now != Some(last) {
            break;
        }
        last = now.unwrap_or(last);
        assert!(
            Instant::now() < deadline,
            "the workflow stopped iterating after the refused reload{}",
            service.diagnostics()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    service.terminate();
    service.wait_exit(SHUTDOWN_BUDGET);
}

/// A backfill whose sink opens the very path the live workflow's sink holds is refused with
/// 409 before anything is truncated; with its own target it runs, and the live output is
/// untouched.
#[cfg(all(
    feature = "connector-file",
    feature = "codec-csv",
    feature = "connector-redb"
))]
#[tokio::test]
async fn backfill_with_an_unparameterized_sink_is_refused() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let d = dir.path().to_string_lossy().replace('\\', "/");
    std::fs::write(
        dir.path().join("events.csv"),
        "id,ts\n1,2025-01-15T00:00:00Z\n2,2025-02-05T12:00:00Z\n3,2025-03-01T00:00:00Z\n",
    )
    .expect("write input csv");
    let kdl = format!(
        r#"
mode "standalone"
node id=1 name="backfill-conflict-node" data_dir="{d}"
run "continuous"

variables {{
    OUT_TAG "live"
}}

store "redb" path="{d}/state.redb" batch_resume=#true

workflow "orders" {{
    codec "csv_fmt" format="csv" {{
        config has_headers=#true
    }}
    source "src_in" connector="file" component="Event" codec="csv_fmt" {{
        config {{
            path "{d}/events.csv"
            field "id" type="int64" nullable=#false
            field "ts" type="utf8" nullable=#false
        }}
    }}
    sink "dst_out" connector="file" component="Event" codec="csv_fmt" {{
        config {{
            path "{d}/events_${{OUT_TAG}}.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "ts" type="utf8" nullable=#false
        }}
    }}
    link from="src_in" to="dst_out"
}}

http bind="127.0.0.1:0" control=#true
observability log_level="warn"
"#
    );
    let cfg_path = dir.path().join("service.kdl");
    std::fs::write(&cfg_path, &kdl).expect("write config");

    let mut service = Service::spawn(&cfg_path);
    let health_url = service.url("/health");
    service
        .poll_until_200(&health_url, STARTUP_BUDGET)
        .await
        .expect("service starts");
    let probe = probe_client();
    // Both requests below answer only once the service has done the work, so they get the
    // client bounded by the startup budget, not the polling client's 500 ms.
    let client = control_client();

    // The live workflow has finished a pass and written every row before the backfill is
    // attempted: `iterations` counts passes that are over, so no write of the first one, its
    // sink sync and checkpoint included, is still to come.
    async fn iterations(client: &reqwest::Client, service: &Service) -> Option<u64> {
        let json: serde_json::Value = client
            .get(service.url("/status"))
            .send()
            .await
            .ok()?
            .json()
            .await
            .ok()?;
        json["standalone"][0]["iterations"].as_u64()
    }
    let deadline = Instant::now() + STARTUP_BUDGET;
    while iterations(&probe, &service).await < Some(1) {
        assert!(
            Instant::now() < deadline,
            "the live workflow never finished a pass{}",
            service.diagnostics()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let live_out = dir.path().join("events_live.csv");
    let before = loop {
        let text = std::fs::read_to_string(&live_out).unwrap_or_default();
        // The record terminator belongs to the last row: a snapshot short of it would
        // differ from the settled file.
        if text.contains("3,2025-03-01T00:00:00Z\n") {
            break text;
        }
        assert!(
            Instant::now() < deadline,
            "the live workflow never wrote its rows{}",
            service.diagnostics()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };

    let window = serde_json::json!({
        "start_date": "2025-02-01T00:00:00Z",
        "end_date": "2025-02-10T23:59:59Z",
        "time_field": "ts"
    });
    let refused = client
        .post(service.url("/api/workflows/orders/backfill"))
        .json(&window)
        .send()
        .await
        .expect("POST backfill without a param");
    assert_eq!(refused.status(), 409);
    let body = refused.text().await.expect("refusal body");
    assert!(
        body.contains("dst_out"),
        "the refusal names the sink: {body}"
    );
    assert_eq!(
        std::fs::read_to_string(&live_out).expect("live output"),
        before,
        "the refused backfill did not touch the live sink's file"
    );

    let mut request = window;
    request["params"] = serde_json::json!({ "OUT_TAG": "bf1" });
    let accepted = client
        .post(service.url("/api/workflows/orders/backfill"))
        .json(&request)
        .send()
        .await
        .expect("POST backfill with its own target");
    assert_eq!(accepted.status(), 200);
    let bf_out = std::fs::read_to_string(dir.path().join("events_bf1.csv")).expect("bf1 output");
    assert!(bf_out.contains("2,2025-02-05T12:00:00Z"), "got: {bf_out}");
    assert_eq!(
        std::fs::read_to_string(&live_out).expect("live output"),
        before,
        "the backfill left the live output alone"
    );

    service.terminate();
    service.wait_exit(SHUTDOWN_BUDGET);
}

/// A tiny webhook receiver: every request body it sees, in order.
#[cfg(all(
    feature = "connector-file",
    feature = "codec-csv",
    feature = "connector-redb"
))]
fn spawn_webhook_receiver() -> (String, Arc<Mutex<Vec<String>>>) {
    use std::io::Read;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind the webhook receiver");
    let addr = listener.local_addr().expect("receiver address").to_string();
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&bodies);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut buf = Vec::new();
            let mut chunk = [0_u8; 4096];
            let body_start = loop {
                let Ok(read) = stream.read(&mut chunk) else {
                    break None;
                };
                if read == 0 {
                    break None;
                }
                buf.extend_from_slice(&chunk[..read]);
                if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&buf[..end]).to_lowercase();
                    let length = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .and_then(|v| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if buf.len() >= end + 4 + length {
                        break Some(end + 4);
                    }
                }
            };
            if let Some(start) = body_start {
                lock(&sink).push(String::from_utf8_lossy(&buf[start..]).into_owned());
            }
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        }
    });
    (addr, bodies)
}

/// With the control plane off the workflow's failure ends the process, and the alert it
/// raised is delivered before the process exits rather than dropped with its queue.
#[cfg(all(
    feature = "connector-file",
    feature = "codec-csv",
    feature = "connector-redb"
))]
#[tokio::test]
async fn a_failed_workflow_alerts_with_control_off() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let d = dir.path().to_string_lossy().replace('\\', "/");
    std::fs::write(dir.path().join("orders.csv"), "id,total\n1,10.0\n").expect("write csv");

    // A stream-mode runner refuses to start on a cursor it cannot decode: the workflow builds,
    // then fails as it starts.
    {
        let db = redb::Database::create(dir.path().join("state.redb")).expect("create state");
        let txn = db.begin_write().expect("begin write");
        {
            let cursors: redb::TableDefinition<&str, &[u8]> =
                redb::TableDefinition::new("saci_cursors");
            let mut table = txn.open_table(cursors).expect("open cursors");
            table
                .insert("doomed/src_in", &b""[..])
                .expect("write an undecodable cursor");
        }
        txn.commit().expect("commit");
    }

    let (hook, bodies) = spawn_webhook_receiver();
    let kdl = format!(
        r#"
mode "standalone"
node id=1 name="alert-node" data_dir="{d}"
run "stream"

store "redb" path="{d}/state.redb"

alerts {{
    webhook "hook" url="http://{hook}/alert" {{
        events "workflow_failed"
    }}
}}

workflow "doomed" {{
    codec "csv_fmt" format="csv" {{ config has_headers=#true }}
    source "src_in" connector="file" component="Order" codec="csv_fmt" {{
        config {{
            path "{d}/orders.csv"
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    sink "dst_out" connector="file" component="Order" codec="csv_fmt" {{
        config {{
            path "{d}/out.csv"
            truncate #true
            field "id" type="int64" nullable=#false
            field "total" type="float64" nullable=#false
        }}
    }}
    link from="src_in" to="dst_out"
}}

http bind="127.0.0.1:0" control=#false
observability log_level="warn"
"#
    );
    let cfg_path = dir.path().join("service.kdl");
    std::fs::write(&cfg_path, &kdl).expect("write config");

    let stderr = NamedTempFile::new().expect("tempfile for stderr");
    let mut child = std::process::Command::new(BIN)
        .arg("serve")
        .arg("--config")
        .arg(&cfg_path)
        .arg("--bind")
        .arg("127.0.0.1:0")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::from(stderr.reopen().expect("reopen")))
        .spawn()
        .expect("spawn saci-service");
    let deadline = Instant::now() + STARTUP_BUDGET;
    let status = loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            break status;
        }
        if Instant::now() >= deadline {
            child.kill().ok();
            child.wait().ok();
            panic!(
                "the service did not exit after its workflow failed: {}",
                std::fs::read_to_string(stderr.path()).unwrap_or_default()
            );
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let log = std::fs::read_to_string(stderr.path()).unwrap_or_default();
    assert!(!status.success(), "a failed workflow exits non-zero: {log}");
    let bodies = lock(&bodies);
    assert!(
        bodies
            .iter()
            .any(|b| b.contains("workflow_failed") && b.contains("doomed")),
        "the webhook received the workflow_failed event before the process exited: {bodies:?}\n{log}"
    );
}

/// `on_corrupt="drop"` drops a line the ndjson codec cannot read and delivers
/// the rest, and the run counts no error.
#[cfg(all(feature = "connector-file", feature = "codec-ndjson"))]
#[tokio::test]
async fn on_corrupt_drop_delivers_the_good_rows_of_a_file() {
    use saci::service::{ServiceBuilder, ServiceConfig};

    let dir = tempfile::TempDir::new().expect("tempdir");
    let text = |p: &Path| p.to_string_lossy().replace('\\', "/");
    let input = dir.path().join("in.ndjson");
    let output = dir.path().join("out.ndjson");
    std::fs::write(&input, "{\"id\":1}\n{\"id\":2}\nnot json\n{\"id\":3}\n").expect("write input");
    let kdl = format!(
        r#"
mode "standalone"
node id=1 data_dir="{data_dir}"
run "once"
workflow "drop" {{
    codec "ndjson" format="ndjson"
    source "in" connector="file" component="Row" codec="ndjson" on_corrupt="drop" {{
        config {{
            path "{input}"
            field "id" type="int64" nullable=#false
        }}
    }}
    sink "out" connector="file" component="Row" codec="ndjson" {{
        config {{
            path "{output}"
            field "id" type="int64" nullable=#false
        }}
    }}
    link from="in" to="out"
}}
http enabled=#false
"#,
        data_dir = text(dir.path()),
        input = text(&input),
        output = text(&output),
    );
    let config = ServiceConfig::from_kdl(&kdl).expect("config parses");
    let built = ServiceBuilder::new()
        .build(&config)
        .expect("ndjson isolates a corrupt line")
        .remove(0);

    let stats = built
        .run(tokio_util::sync::CancellationToken::new())
        .await
        .expect("the run succeeds");

    assert_eq!(stats.iteration_errors, 0);
    let written = std::fs::read_to_string(&output).expect("read output");
    assert_eq!(
        written.lines().collect::<Vec<_>>(),
        [r#"{"id":1}"#, r#"{"id":2}"#, r#"{"id":3}"#]
    );
}

/// `lineage enabled=#false` (the default) leaves `GET /api/lineage` unmounted.
#[cfg(all(feature = "connector-file", feature = "codec-csv"))]
#[tokio::test]
async fn lineage_api_is_not_served_when_lineage_is_disabled() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let config = write_standalone_config(dir.path());

    let mut service = Service::spawn(config.path());
    let metrics_url = service.url("/metrics");
    let ready = service
        .poll_until_body_contains(&metrics_url, &["saci_ready"], STARTUP_BUDGET)
        .await;
    let status = probe_client()
        .get(service.url("/api/lineage"))
        .send()
        .await
        .map(|resp| resp.status());

    service.terminate();
    service.wait_exit(SHUTDOWN_BUDGET);

    ready.unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(status.expect("GET /api/lineage answers").as_u16(), 404);
}
