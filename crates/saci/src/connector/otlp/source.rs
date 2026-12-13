//! [`OtlpMetricsSource`]: OTLP/HTTP metrics into a pipeline, and the push and
//! pull machinery the logs and traces sources share.
//!
//! Two read strategies sit behind one connector. The push mode binds a
//! listener and answers OTLP/HTTP requests; the pull mode reads a url that
//! answers one body. Both flatten what they read into the Arrow rows
//! [`crate::connector::otlp::schema`] defines, so a pipeline sees the same shape
//! whichever one feeds it.
//!
//! The push mode follows the OTLP/HTTP specification for its answers: `200`
//! with an `ExportMetricsServiceResponse` for a body it took, `400` for a body
//! it could not read, `401` for a missing or wrong bearer token, `404` for
//! another path, `405` for another method, `413` for a body over
//! `max_body_bytes` or a gzip body that inflates past it, and `415` for a
//! `content-type` that names neither encoding or a `content-encoding` other
//! than `gzip` and `identity`. A body it took in
//! part answers `200` with `partial_success` naming what it dropped, which is
//! how OTLP tells a sender about data the receiver cannot represent without
//! rejecting the rest of the request. A body it could not read is also handed
//! to the runner as an error, so a source delivering undecodable payloads
//! shows up in a run's counters rather than only in a log.
//!
//! A `stop_at_end` pull, and any read that fails, reach EOF or raise an error
//! the runner retries under its own policy, the same way every other source
//! behaves.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::error::SaciError;
use crate::io::Source;
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use async_trait::async_trait;
use bytes::Bytes;
use http::{HeaderMap, Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt as _, Full};
use hyper::body::Incoming;
use subtle::ConstantTimeEq as _;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::connector::otlp::config::{
    AuthConfig, Encoding, OtlpMetricsSourceConfig, PullMode, PushMode, SourceMode,
};
use crate::connector::otlp::schema::{self, RejectedPoints};

/// The connector name every error and response body of this half carries.
const WHAT: &str = "OtlpMetricsSource";

/// How long a connection has to finish its protocol before hyper sees it.
///
/// A peer that opens a socket and sends nothing would otherwise hold its
/// handler, and the ingest channel with it, for as long as it keeps the socket
/// open: `hyper_util`'s auto listener reads the first bytes with no deadline
/// of its own.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

/// The HTTP/2 connection preface, which a client sends before its first frame.
const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

/// Decode callback for one OTLP signal (metrics, logs, or traces).
///
/// Takes the schema every batch of the source carries, so a request converts
/// straight onto it. Returns `(batch, encoded_response_bytes,
/// optional_rejected_summary)`.
pub(crate) type DecodeSignalFn = dyn Fn(
        &'static str,
        Encoding,
        &[u8],
        &Arc<Schema>,
    ) -> Result<(RecordBatch, Vec<u8>, Option<RejectedPoints>), SaciError>
    + Send
    + Sync;

/// A listening OTLP/HTTP metrics source, or a url it reads on an interval.
///
/// # Example
///
/// ```rust,no_run
/// use saci::connector::otlp::{OtlpMetricsSource, OtlpMetricsSourceConfig};
///
/// let source = OtlpMetricsSource::new(
///     OtlpMetricsSourceConfig {
///         bind: Some("127.0.0.1:0".to_string()),
///         ..Default::default()
///     },
///     None,
/// )
/// .expect("the listener binds");
/// println!("listening on {}", source.local_addr().expect("push mode"));
/// ```
pub struct OtlpMetricsSource(OtlpHttpSource);

/// Shared HTTP/1.1 + HTTP/2 + TLS push/pull source transport for OTLP signals.
pub(crate) struct OtlpHttpSource {
    what: &'static str,
    /// The schema every batch carries: the declared one, or the canonical one.
    schema: Arc<Schema>,
    decode: Arc<DecodeSignalFn>,
    state: State,
}

enum State {
    Push {
        /// The bound socket, until the first read adopts it into the runtime.
        listener: Option<std::net::TcpListener>,
        local_addr: SocketAddr,
        tls: Option<tokio_rustls::TlsAcceptor>,
        handler: Arc<PushHandler>,
        rx: mpsc::Receiver<Result<RecordBatch, SaciError>>,
        tasks: Vec<JoinHandle<()>>,
        /// Why the accept loop never started, reported by every read.
        listen_failure: Option<SaciError>,
    },
    Pull(Box<PullState>),
}

/// The pull mode's live state.
struct PullState {
    what: &'static str,
    client: reqwest::Client,
    url: String,
    headers: HeaderMap,
    interval: Duration,
    stop_at_end: bool,
    max_body_bytes: usize,
    queued: VecDeque<RecordBatch>,
    /// Whether a body has been read already, which is what makes the interval
    /// a gap between reads rather than a delay before the first one.
    read_before: bool,
    /// Whether a `stop_at_end` read has happened, after which the next read
    /// reports EOF.
    done: bool,
}

/// What every accepted request is judged and decoded against.
struct PushHandler {
    what: &'static str,
    path: String,
    max_body_bytes: usize,
    bearer: Option<Vec<u8>>,
    schema: Arc<Schema>,
    decode: Arc<DecodeSignalFn>,
    tx: mpsc::Sender<Result<RecordBatch, SaciError>>,
}

/// One decided response.
struct Answer {
    status: StatusCode,
    body: Vec<u8>,
    /// The `content-type` of the body, or `None` for the `text/plain` one
    /// every refusal carries.
    encoding: Option<Encoding>,
    /// `true` on a `405`, which carries `allow`.
    allow: bool,
}

impl Answer {
    /// A refusal whose body is the reason, as `text/plain`.
    fn refusal(status: StatusCode, body: String, allow: bool) -> Self {
        Self {
            status,
            body: body.into_bytes(),
            encoding: None,
            allow,
        }
    }
}

/// How reading one request body ended.
enum BodyRead {
    Whole(Bytes),
    Over,
    Failed(String),
}

/// The `content-encoding` of a request body this connector reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ContentEncoding {
    /// No `content-encoding` header, or `identity`.
    Identity,
    Gzip,
}

impl ContentEncoding {
    /// The encoding the request declares, or the header's value when it names
    /// one this connector does not read. OTLP/HTTP lets an exporter compress
    /// with gzip, and the OpenTelemetry Collector's does by default.
    fn from_headers(headers: &HeaderMap) -> Result<Self, String> {
        let mut values = headers.get_all(header::CONTENT_ENCODING).iter();
        let Some(first) = values.next() else {
            return Ok(Self::Identity);
        };
        let name = first.to_str().ok().map(str::trim);
        // A second header line would stack another encoding on the first.
        match (name, values.next().is_some()) {
            (Some(name), false) if name.is_empty() || name.eq_ignore_ascii_case("identity") => {
                Ok(Self::Identity)
            }
            (Some(name), false) if name.eq_ignore_ascii_case("gzip") => Ok(Self::Gzip),
            _ => Err(String::from_utf8_lossy(first.as_bytes()).into_owned()),
        }
    }
}

/// Why a request body gave no batch.
#[derive(Debug)]
enum Refused {
    /// The body inflates past `max_body_bytes`.
    TooLarge,
    Unreadable(SaciError),
}

/// Inflate one gzip body, every member of it, reading at most `max_bytes` of
/// output so a small body cannot expand without limit.
fn gunzip(what: &str, body: &[u8], max_bytes: usize) -> Result<Vec<u8>, Refused> {
    use std::io::Read as _;
    let mut inflated = Vec::new();
    flate2::read::MultiGzDecoder::new(body)
        .take(max_bytes as u64 + 1)
        .read_to_end(&mut inflated)
        .map_err(|e| {
            Refused::Unreadable(SaciError::generic(format!(
                "{what}: the gzip body could not be inflated: {e}"
            )))
        })?;
    if inflated.len() > max_bytes {
        return Err(Refused::TooLarge);
    }
    Ok(inflated)
}

fn metrics_decoder() -> Arc<DecodeSignalFn> {
    Arc::new(|what, encoding, body, schema| {
        let request = schema::decode(encoding, what, body)?;
        let (batch, conversion) = schema::export_request_onto(&request, schema)?;
        let response = schema::response_for(&conversion);
        let encoded = schema::encode_response(encoding, &response)?;
        Ok((batch, encoded, conversion.rejected))
    })
}

impl OtlpMetricsSource {
    /// Build the source, binding a push mode's socket and opening a pull
    /// mode's client.
    ///
    /// `target` is the Arrow schema the config declared, which every batch is
    /// built to; `None` emits [`schema::metrics_schema`]. The listener binds
    /// here rather than on the first read, so a port already in use is a
    /// configuration error at load time.
    ///
    /// # Errors
    ///
    /// Returns [`SaciError::Configuration`] when the config names no usable
    /// mode, when a push mode's address cannot be bound, or when a pull mode's
    /// headers are not valid HTTP header pairs.
    pub fn new(
        config: OtlpMetricsSourceConfig,
        target: Option<Arc<Schema>>,
    ) -> Result<Self, SaciError> {
        let mode = config.resolve_mode(WHAT)?;
        Ok(Self(OtlpHttpSource::new(
            WHAT,
            mode,
            schema::metrics_schema(),
            target,
            metrics_decoder(),
        )?))
    }

    /// The bound address of a push source, `None` for a pull source.
    ///
    /// An ephemeral port is resolved here, so a test can bind port zero and
    /// read back the port the kernel chose.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.0.local_addr()
    }
}

#[async_trait]
impl Source for OtlpMetricsSource {
    fn schema(&self) -> Arc<Schema> {
        self.0.schema()
    }

    async fn next_batch(&mut self) -> Result<Option<RecordBatch>, SaciError> {
        self.0.next_batch().await
    }
}

impl OtlpHttpSource {
    pub(crate) fn new(
        what: &'static str,
        mode: SourceMode,
        default_schema: Arc<Schema>,
        target: Option<Arc<Schema>>,
        decode: Arc<DecodeSignalFn>,
    ) -> Result<Self, SaciError> {
        let schema = target.unwrap_or(default_schema);
        let state = match mode {
            SourceMode::Push(push) => {
                let bound = bind_listener(what, &push, Arc::clone(&schema), Arc::clone(&decode))?;
                State::Push {
                    listener: Some(bound.listener),
                    local_addr: bound.local_addr,
                    tls: bound.tls,
                    handler: bound.handler,
                    rx: bound.rx,
                    tasks: Vec::new(),
                    listen_failure: None,
                }
            }
            SourceMode::Pull(pull) => State::Pull(Box::new(pull_state(what, &pull)?)),
        };
        Ok(Self {
            what,
            schema,
            decode,
            state,
        })
    }

    pub(crate) fn local_addr(&self) -> Option<SocketAddr> {
        match &self.state {
            State::Push { local_addr, .. } => Some(*local_addr),
            State::Pull(_) => None,
        }
    }

    fn ensure_listening(&mut self) -> Result<(), SaciError> {
        let what = self.what;
        let State::Push {
            listener,
            tls,
            handler,
            tasks,
            listen_failure,
            ..
        } = &mut self.state
        else {
            return Ok(());
        };
        if let Some(failure) = listen_failure {
            return Err(failure.clone());
        }
        let Some(std_listener) = listener.take() else {
            return Ok(());
        };
        let listener = tokio::net::TcpListener::from_std(std_listener).map_err(|e| {
            let failure = SaciError::generic(format!(
                "{what}: cannot adopt the listener into the runtime: {e}"
            ));
            *listen_failure = Some(failure.clone());
            failure
        })?;
        tasks.push(tokio::spawn(accept(
            listener,
            tls.clone(),
            Arc::clone(handler),
        )));
        Ok(())
    }
}

/// Read one body from the pull mode's url and queue the rows it held.
async fn fetch(
    pull: &mut PullState,
    decode: &DecodeSignalFn,
    schema: &Arc<Schema>,
) -> Result<(), SaciError> {
    let what = pull.what;
    let response = pull
        .client
        .get(&pull.url)
        .headers(pull.headers.clone())
        .send()
        .await
        .map_err(|e| SaciError::store(format!("{what}: {} did not answer: {e}", pull.url)))?;
    let status = response.status();
    if !status.is_success() {
        return Err(SaciError::store(format!(
            "{what}: {} answered {status}",
            pull.url
        )));
    }
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let Some(encoding) = schema::encoding_for_media_type(&content_type) else {
        return Err(SaciError::configuration(format!(
            "{what}: {} answered content-type '{content_type}', and this connector reads {} and {}",
            pull.url,
            schema::CONTENT_TYPE_PROTOBUF,
            schema::CONTENT_TYPE_JSON
        )));
    };
    let body = read_capped(what, response, pull.max_body_bytes).await?;
    let (batch, _resp, rejected) = decode(what, encoding, &body, schema)?;
    report_rejected(what, rejected.as_ref());
    if batch.num_rows() > 0 {
        pull.queued.push_back(batch);
    }
    Ok(())
}

/// Bind the push mode's socket, without adopting it into a runtime.
fn bind_listener(
    what: &'static str,
    push: &PushMode,
    schema: Arc<Schema>,
    decode: Arc<DecodeSignalFn>,
) -> Result<PushListener, SaciError> {
    crate::connector::otlp::install_aws_lc_rs();
    let tls = push
        .tls
        .as_ref()
        .map(|cfg| {
            crate::tls::load_server_config(what, cfg, &[b"h2", b"http/1.1"])
                .map(tokio_rustls::TlsAcceptor::from)
        })
        .transpose()?;
    let listener = std::net::TcpListener::bind(&push.bind).map_err(|e| {
        SaciError::configuration(format!("{what}: cannot bind '{}': {e}", push.bind))
    })?;
    listener.set_nonblocking(true).map_err(|e| {
        SaciError::configuration(format!("{what}: set_nonblocking on '{}': {e}", push.bind))
    })?;
    let local_addr = listener.local_addr().map_err(|e| {
        SaciError::configuration(format!("{what}: local_addr on '{}': {e}", push.bind))
    })?;
    let (tx, rx) = mpsc::channel(push.buffer);
    let handler = Arc::new(PushHandler {
        what,
        path: push.path.clone(),
        max_body_bytes: push.max_body_bytes,
        bearer: push
            .auth
            .as_ref()
            .map(|auth: &AuthConfig| auth.bearer.clone().into_bytes()),
        schema,
        decode,
        tx,
    });
    Ok(PushListener {
        listener,
        local_addr,
        tls,
        handler,
        rx,
    })
}

/// What binding a push listener produced.
struct PushListener {
    listener: std::net::TcpListener,
    local_addr: SocketAddr,
    tls: Option<tokio_rustls::TlsAcceptor>,
    handler: Arc<PushHandler>,
    rx: mpsc::Receiver<Result<RecordBatch, SaciError>>,
}

/// Build the pull mode's client and state.
fn pull_state(what: &'static str, pull: &PullMode) -> Result<PullState, SaciError> {
    crate::connector::otlp::install_aws_lc_rs();
    let mut headers = HeaderMap::with_capacity(pull.headers.len());
    for (name, value) in &pull.headers {
        let name = header::HeaderName::try_from(name.as_str()).map_err(|e| {
            SaciError::configuration(format!("{what}: '{name}' is not a valid header name: {e}"))
        })?;
        let value = header::HeaderValue::try_from(value.as_str()).map_err(|e| {
            SaciError::configuration(format!("{what}: header '{name}' has an invalid value: {e}"))
        })?;
        headers.append(name, value);
    }
    let builder = reqwest::Client::builder().timeout(Duration::from_millis(30_000));
    let client =
        crate::connector::otlp::config::apply_reqwest_tls(what, builder, pull.tls.as_ref())?
            .build()
            .map_err(|e| {
                SaciError::configuration(format!("{what}: cannot build an HTTP client: {e}"))
            })?;
    Ok(PullState {
        what,
        client,
        url: pull.url.clone(),
        headers,
        interval: Duration::from_millis(pull.interval_ms),
        stop_at_end: pull.stop_at_end,
        max_body_bytes: pull.max_body_bytes,
        queued: VecDeque::new(),
        read_before: false,
        done: false,
    })
}

async fn read_capped(
    what: &'static str,
    mut response: reqwest::Response,
    max_bytes: usize,
) -> Result<Bytes, SaciError> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| SaciError::store(format!("{what}: the body stopped early: {e}")))?
    {
        if body.len() + chunk.len() > max_bytes {
            return Err(SaciError::generic(format!(
                "{what}: the body is over max_body_bytes ({max_bytes})"
            )));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(body))
}

/// Report the items one conversion could not carry.
fn report_rejected(what: &'static str, rejected: Option<&RejectedPoints>) {
    let Some(rejected) = rejected else {
        return;
    };
    #[cfg(feature = "tracing")]
    tracing::warn!(
        rejected = rejected.count,
        reason = %rejected.reason,
        "{what}: data points the Arrow view cannot represent were dropped"
    );
    #[cfg(not(feature = "tracing"))]
    let _ = (what, rejected);
}

#[async_trait]
impl Source for OtlpHttpSource {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }

    async fn next_batch(&mut self) -> Result<Option<RecordBatch>, SaciError> {
        if matches!(self.state, State::Push { .. }) {
            self.ensure_listening()?;
        }
        let decode = Arc::clone(&self.decode);
        match &mut self.state {
            State::Push { rx, .. } => match rx.recv().await {
                Some(Ok(batch)) => Ok(Some(batch)),
                Some(Err(e)) => Err(e),
                None => Ok(None),
            },
            State::Pull(pull) => {
                let schema = &self.schema;
                loop {
                    if let Some(batch) = pull.queued.pop_front() {
                        return Ok(Some(batch));
                    }
                    if pull.done {
                        return Ok(None);
                    }
                    if pull.read_before {
                        let interval = pull.interval;
                        tokio::time::sleep(interval).await;
                    }
                    fetch(pull, decode.as_ref(), schema).await?;
                    pull.read_before = true;
                    if pull.stop_at_end {
                        pull.done = true;
                    }
                }
            }
        }
    }
}

impl Drop for OtlpHttpSource {
    fn drop(&mut self) {
        if let State::Push { tasks, .. } = &mut self.state {
            for task in tasks.drain(..) {
                task.abort();
            }
        }
    }
}

/// Accept requests forever, serving each connection on its own task.
async fn accept(
    listener: tokio::net::TcpListener,
    tls: Option<tokio_rustls::TlsAcceptor>,
    handler: Arc<PushHandler>,
) {
    let what = handler.what;
    #[cfg(not(feature = "tracing"))]
    let _ = what;
    loop {
        let (stream, _peer) = match listener.accept().await {
            Ok(pair) => pair,
            Err(_e) => {
                #[cfg(feature = "tracing")]
                tracing::warn!(error = %_e, "{what}: accept failed");
                #[cfg(not(feature = "tracing"))]
                let _ = _e;
                continue;
            }
        };
        let tls = tls.clone();
        let handler = Arc::clone(&handler);
        tokio::spawn(async move {
            let mut builder =
                hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
            // hyper's HTTP/1 header read timeout defaults to 30 seconds but
            // needs a timer to arm: with none, an idle keep-alive connection
            // holds this handler, and the ingest channel with it, until the
            // peer closes the socket.
            builder.http1().timer(hyper_util::rt::TokioTimer::new());
            builder.http2().timer(hyper_util::rt::TokioTimer::new());
            let service = hyper::service::service_fn(move |request: Request<Incoming>| {
                let handler = Arc::clone(&handler);
                async move { Ok::<_, std::convert::Infallible>(serve_hyper(&handler, request).await) }
            });
            let served =
                match tls {
                    None => {
                        if !preface_settled(&stream).await {
                            #[cfg(feature = "tracing")]
                            tracing::debug!("{what}: dropped a connection that sent no request");
                            return;
                        }
                        builder
                            .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                            .await
                    }
                    Some(acceptor) => {
                        let accepted =
                            match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream))
                                .await
                            {
                                Ok(Ok(stream)) => stream,
                                Ok(Err(_e)) => {
                                    #[cfg(feature = "tracing")]
                                    tracing::warn!(error = %_e, "{what}: TLS handshake failed");
                                    #[cfg(not(feature = "tracing"))]
                                    let _ = _e;
                                    return;
                                }
                                Err(_) => {
                                    #[cfg(feature = "tracing")]
                                    tracing::debug!("{what}: TLS handshake timed out");
                                    return;
                                }
                            };
                        let builder = if accepted.get_ref().1.alpn_protocol() == Some(b"h2") {
                            builder.http2_only()
                        } else {
                            builder.http1_only()
                        };
                        builder
                            .serve_connection(hyper_util::rt::TokioIo::new(accepted), service)
                            .await
                    }
                };
            if let Err(_e) = served {
                #[cfg(feature = "tracing")]
                tracing::debug!(error = %_e, "{what}: connection ended");
                #[cfg(not(feature = "tracing"))]
                let _ = _e;
            }
        });
    }
}

/// Whether more bytes could still turn `peeked` into the HTTP/2 preface, which
/// is exactly when the protocol is undecided.
fn undecided_preface(peeked: &[u8]) -> bool {
    peeked.len() < H2_PREFACE.len() && H2_PREFACE.starts_with(peeked)
}

/// Wait until the protocol sniff can decide, or drop the connection.
async fn preface_settled(stream: &tokio::net::TcpStream) -> bool {
    let mut peeked = [0u8; H2_PREFACE.len()];
    let deadline = tokio::time::Instant::now() + HANDSHAKE_TIMEOUT;
    loop {
        match tokio::time::timeout_at(deadline, stream.peek(&mut peeked)).await {
            // Zero bytes is the peer closing, and an error or the deadline is
            // a connection there is no point serving.
            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return false,
            Ok(Ok(read)) if !undecided_preface(&peeked[..read]) => return true,
            Ok(Ok(_)) => {}
        }
        if tokio::time::timeout_at(deadline, tokio::time::sleep(Duration::from_millis(50)))
            .await
            .is_err()
        {
            return false;
        }
    }
}

/// Read one request, judge it, and build its response.
async fn serve_hyper(
    handler: &Arc<PushHandler>,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let content_type = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();

    if let Some(answer) = handler.reject(&method, &path, request.headers()) {
        return handler.respond(answer);
    }
    if handler.announced_too_large(request.headers()) {
        let answer = handler.too_large();
        return handler.respond(answer);
    }
    let Some(encoding) = schema::encoding_for_media_type(&content_type) else {
        let answer = handler.unsupported_media_type(&content_type);
        return handler.respond(answer);
    };
    let content_encoding = match ContentEncoding::from_headers(request.headers()) {
        Ok(content_encoding) => content_encoding,
        Err(value) => {
            let answer = handler.unsupported_content_encoding(&value);
            return handler.respond(answer);
        }
    };
    match read_body(request.into_body(), handler.max_body_bytes).await {
        BodyRead::Whole(body) => {
            let answer = handler.accept(encoding, content_encoding, body).await;
            handler.respond(answer)
        }
        BodyRead::Over => {
            let answer = handler.too_large();
            handler.respond(answer)
        }
        BodyRead::Failed(reason) => {
            let answer = Answer::refusal(
                StatusCode::BAD_REQUEST,
                format!(
                    "{}: the request body could not be read: {reason}",
                    handler.what
                ),
                false,
            );
            handler.respond(answer)
        }
    }
}

/// Read one request body, refusing one over `max_bytes` without buffering it.
async fn read_body(body: Incoming, max_bytes: usize) -> BodyRead {
    let mut body = body;
    let mut bytes = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = match frame {
            Ok(frame) => frame,
            Err(e) => return BodyRead::Failed(e.to_string()),
        };
        let Some(chunk) = frame.data_ref() else {
            continue;
        };
        if bytes.len() + chunk.len() > max_bytes {
            return BodyRead::Over;
        }
        bytes.extend_from_slice(chunk);
    }
    BodyRead::Whole(Bytes::from(bytes))
}

impl PushHandler {
    /// The response to refuse this request with, or `None` to read its body.
    ///
    /// Checked in order: path, method, token. A `404` before a `405` means an
    /// unknown path never advertises which methods the real one takes.
    fn reject(&self, method: &Method, path: &str, headers: &HeaderMap) -> Option<Answer> {
        let what = self.what;
        if path != self.path {
            return Some(Answer::refusal(
                StatusCode::NOT_FOUND,
                format!("{what}: no such path"),
                false,
            ));
        }
        if method != Method::POST {
            return Some(Answer::refusal(
                StatusCode::METHOD_NOT_ALLOWED,
                format!("{what}: {method} is not accepted here"),
                true,
            ));
        }
        if let Some(expected) = &self.bearer {
            // `ct_eq` on slices of different lengths is already `false`, and a
            // token's length is not the secret.
            let presented = bearer_token(headers);
            let ok = presented.is_some_and(|token| bool::from(token.ct_eq(expected.as_slice())));
            if !ok {
                return Some(Answer::refusal(
                    StatusCode::UNAUTHORIZED,
                    format!("{what}: bearer token missing or wrong"),
                    false,
                ));
            }
        }
        None
    }

    /// Whether the announced `content-length` alone is over the cap, which
    /// refuses the body before any of it is read.
    fn announced_too_large(&self, headers: &HeaderMap) -> bool {
        headers
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .is_some_and(|announced| announced > self.max_body_bytes as u64)
    }

    /// The `413` an oversized body is answered with.
    fn too_large(&self) -> Answer {
        let what = self.what;
        Answer::refusal(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!(
                "{what}: the body is over max_body_bytes ({})",
                self.max_body_bytes
            ),
            false,
        )
    }

    /// The `415` a body of a media type this connector does not read is
    /// answered with.
    fn unsupported_media_type(&self, content_type: &str) -> Answer {
        let what = self.what;
        Answer::refusal(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            format!(
                "{what}: content-type '{content_type}' is neither {} nor {}",
                schema::CONTENT_TYPE_PROTOBUF,
                schema::CONTENT_TYPE_JSON
            ),
            false,
        )
    }

    /// The `415` a body under a `content-encoding` this connector does not
    /// read is answered with.
    fn unsupported_content_encoding(&self, value: &str) -> Answer {
        let what = self.what;
        Answer::refusal(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            format!(
                "{what}: content-encoding '{value}' is not supported, and this connector reads gzip and identity"
            ),
            false,
        )
    }

    /// Decode one whole body, queue every row it held, and answer it.
    ///
    /// The rows go down the channel in one send, so a body is taken whole or
    /// not at all: a retry of a request this source refused duplicates no row.
    async fn accept(
        &self,
        encoding: Encoding,
        content_encoding: ContentEncoding,
        body: Bytes,
    ) -> Answer {
        let decode = Arc::clone(&self.decode);
        let schema = Arc::clone(&self.schema);
        let what = self.what;
        let max_bytes = self.max_body_bytes;
        // Inflating and decoding cost CPU in proportion to the body, up to
        // `max_body_bytes` each. They run off the async workers, so one large
        // export does not stall the other connections, the runner and the
        // timers that share them.
        let decoded = tokio::task::spawn_blocking(move || {
            let inflated;
            let wire: &[u8] = match content_encoding {
                ContentEncoding::Identity => &body,
                ContentEncoding::Gzip => {
                    inflated = gunzip(what, &body, max_bytes)?;
                    &inflated
                }
            };
            decode(what, encoding, wire, &schema).map_err(Refused::Unreadable)
        })
        .await;
        let (batch, encoded_response, rejected) = match decoded {
            Ok(Ok(decoded)) => decoded,
            Ok(Err(Refused::TooLarge)) => return self.too_large(),
            Ok(Err(Refused::Unreadable(e))) => {
                let _ = self.tx.send(Err(e.clone())).await;
                return Answer::refusal(StatusCode::BAD_REQUEST, e.message(), false);
            }
            Err(e) => {
                return Answer::refusal(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("{what}: the decode task did not finish: {e}"),
                    false,
                );
            }
        };
        report_rejected(self.what, rejected.as_ref());
        if batch.num_rows() > 0 && self.tx.send(Ok(batch)).await.is_err() {
            return Answer::refusal(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("{}: the source was dropped", self.what),
                false,
            );
        }
        Answer {
            status: StatusCode::OK,
            body: encoded_response,
            encoding: Some(encoding),
            allow: false,
        }
    }

    /// Render one [`Answer`] as the response every connection sends.
    fn respond(&self, answer: Answer) -> Response<Full<Bytes>> {
        let mut response = Response::builder().status(answer.status);
        if !answer.body.is_empty() {
            let content_type = match answer.encoding {
                Some(encoding) => schema::media_type(encoding),
                None => "text/plain; charset=utf-8",
            };
            response = response.header(header::CONTENT_TYPE, content_type);
        }
        if answer.allow {
            response = response.header(header::ALLOW, "POST");
        }
        response
            .body(Full::new(Bytes::from(answer.body)))
            .unwrap_or_else(|_| {
                // Every header above is already a validated value, so this is
                // unreachable; answering 500 beats panicking in a connection task.
                let mut fallback = Response::new(Full::new(Bytes::new()));
                *fallback.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
                fallback
            })
    }
}

/// The token an `authorization: Bearer <token>` header presents.
///
/// RFC 7235 makes the scheme case-insensitive and allows more than one space
/// before the token, so both are read leniently; the token itself is compared
/// byte for byte by the caller.
fn bearer_token(headers: &HeaderMap) -> Option<&[u8]> {
    let value = headers.get(header::AUTHORIZATION)?.as_bytes();
    let at = value.iter().position(|byte| *byte == b' ')?;
    let (scheme, token) = value.split_at(at);
    scheme
        .eq_ignore_ascii_case(b"Bearer")
        .then(|| token.trim_ascii_start())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn handler(push: PushMode) -> Arc<PushHandler> {
        let listener = bind_listener(WHAT, &push, schema::metrics_schema(), metrics_decoder())
            .expect("the listener binds");
        listener.handler
    }

    fn push() -> PushMode {
        PushMode {
            bind: "127.0.0.1:0".to_string(),
            path: crate::connector::otlp::config::DEFAULT_PATH.to_string(),
            buffer: crate::connector::otlp::config::DEFAULT_BUFFER,
            auth: None,
            max_body_bytes: crate::connector::otlp::config::DEFAULT_MAX_BODY_BYTES,
            tls: None,
        }
    }

    fn authorization(value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, value.parse().expect("a value"));
        headers
    }

    fn post() -> Method {
        Method::POST
    }

    #[test]
    fn a_partial_http2_preface_leaves_the_protocol_undecided() {
        assert!(undecided_preface(b""), "nothing has arrived yet");
        assert!(undecided_preface(b"P"));
        assert!(undecided_preface(b"PRI * HTTP/2.0\r\n\r\nSM"));
        assert!(!undecided_preface(b"GET "), "HTTP/1.1 diverges at the G");
        assert!(!undecided_preface(H2_PREFACE), "the preface is complete");
    }

    #[test]
    fn another_path_or_method_is_refused_before_the_body_is_read() {
        let handler = handler(push());
        let refused = handler
            .reject(&post(), "/v1/traces", &HeaderMap::new())
            .expect("another path is refused");
        assert_eq!(refused.status, StatusCode::NOT_FOUND);
        let refused = handler
            .reject(
                &Method::GET,
                crate::connector::otlp::config::DEFAULT_PATH,
                &HeaderMap::new(),
            )
            .expect("another method is refused");
        assert_eq!(refused.status, StatusCode::METHOD_NOT_ALLOWED);
        assert!(refused.allow, "a 405 names the method it takes");
        assert!(
            handler
                .reject(
                    &post(),
                    crate::connector::otlp::config::DEFAULT_PATH,
                    &HeaderMap::new()
                )
                .is_none(),
            "the standard request is read"
        );
    }

    #[test]
    fn a_bearer_token_is_matched_without_regard_to_case_or_spacing() {
        let mut push = push();
        push.auth = Some(AuthConfig {
            bearer: "s3cret".to_string(),
        });
        let handler = handler(push);
        assert!(
            handler
                .reject(
                    &post(),
                    crate::connector::otlp::config::DEFAULT_PATH,
                    &HeaderMap::new()
                )
                .is_some_and(|answer| answer.status == StatusCode::UNAUTHORIZED),
            "no token is refused"
        );
        assert!(
            handler
                .reject(
                    &post(),
                    crate::connector::otlp::config::DEFAULT_PATH,
                    &authorization("Bearer s3cret")
                )
                .is_none()
        );
        assert!(
            handler
                .reject(
                    &post(),
                    crate::connector::otlp::config::DEFAULT_PATH,
                    &authorization("bearer    s3cret")
                )
                .is_none()
        );
        assert!(
            handler
                .reject(
                    &post(),
                    crate::connector::otlp::config::DEFAULT_PATH,
                    &authorization("Bearer other")
                )
                .is_some()
        );
        assert!(
            handler
                .reject(
                    &post(),
                    crate::connector::otlp::config::DEFAULT_PATH,
                    &authorization("Basic s3cret")
                )
                .is_some(),
            "another scheme is no token"
        );
    }

    #[test]
    fn an_announced_length_over_the_cap_is_refused_before_the_body() {
        let mut push = push();
        push.max_body_bytes = 10;
        let handler = handler(push);
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_LENGTH, "11".parse().expect("a value"));
        assert!(handler.announced_too_large(&headers));
        headers.insert(header::CONTENT_LENGTH, "10".parse().expect("a value"));
        assert!(!handler.announced_too_large(&headers));
    }

    fn encoded(values: &[&str]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(header::CONTENT_ENCODING, value.parse().expect("a value"));
        }
        headers
    }

    #[test]
    fn a_body_is_read_as_gzip_or_identity_and_any_other_encoding_is_named() {
        assert_eq!(
            ContentEncoding::from_headers(&HeaderMap::new()),
            Ok(ContentEncoding::Identity)
        );
        for value in ["identity", "Identity", ""] {
            assert_eq!(
                ContentEncoding::from_headers(&encoded(&[value])),
                Ok(ContentEncoding::Identity),
                "{value:?}"
            );
        }
        for value in ["gzip", "GZIP", " gzip "] {
            assert_eq!(
                ContentEncoding::from_headers(&encoded(&[value])),
                Ok(ContentEncoding::Gzip),
                "{value:?}"
            );
        }
        for values in [&["br"][..], &["zstd"], &["gzip, br"], &["gzip", "gzip"]] {
            assert!(
                ContentEncoding::from_headers(&encoded(values)).is_err(),
                "{values:?}"
            );
        }
    }

    #[test]
    fn a_gzip_body_of_two_members_inflates_to_the_whole_request() {
        use arrow_array::{Float64Array, StringArray, UInt64Array};
        use std::io::Write as _;

        let schema = schema::metrics_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(Float64Array::from(vec![1.0, 2.0])),
                Arc::new(UInt64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["gauge", "gauge"])),
                Arc::new(StringArray::from(vec![None::<&str>, None])),
                Arc::new(StringArray::from(vec![None::<&str>, None])),
                Arc::new(StringArray::from(vec![None::<&str>, None])),
                Arc::new(StringArray::from(vec![None::<&str>, None])),
                Arc::new(UInt64Array::from(vec![None, None])),
                Arc::new(UInt64Array::from(vec![None, None])),
            ],
        )
        .expect("a metrics batch");
        let request =
            schema::record_batch_to_export_request(&batch, None, None).expect("the batch converts");
        let body = schema::encode(Encoding::Protobuf, &request).expect("the request encodes");
        let (first, second) = body.split_at(body.len() / 2);
        let mut gzipped = Vec::new();
        for half in [first, second] {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(half).expect("the bytes compress");
            gzipped.extend(encoder.finish().expect("the member finishes"));
        }

        let inflated = gunzip(WHAT, &gzipped, 1 << 20).expect("both members inflate");
        assert_eq!(inflated, body);
        let (rows, _, rejected) = metrics_decoder()(WHAT, Encoding::Protobuf, &inflated, &schema)
            .expect("the request decodes");
        assert_eq!(rows.num_rows(), 2);
        assert!(rejected.is_none());
    }

    #[test]
    fn gunzip_stops_at_the_cap_rather_than_inflating_the_whole_body() {
        use std::io::Write as _;
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder
            .write_all(&[7_u8; 1000])
            .expect("the bytes compress");
        let gzipped = encoder.finish().expect("the stream finishes");

        assert_eq!(
            gunzip(WHAT, &gzipped, 1000).expect("the exact size passes"),
            vec![7_u8; 1000]
        );
        assert!(matches!(
            gunzip(WHAT, &gzipped, 999),
            Err(Refused::TooLarge)
        ));
        assert!(matches!(
            gunzip(WHAT, b"not gzip at all", 1000),
            Err(Refused::Unreadable(_))
        ));
    }
}
