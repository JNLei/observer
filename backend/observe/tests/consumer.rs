//! I3b sink consumer integration tests: drain/dispatch/retire, revocation hold,
//! ambiguous, partial, permanent and retryable outcome classes, and graceful
//! shutdown — all against a controllable in-process loopback OTLP sink.

mod common;

use common::*;
use observer_ingest_log::{BatchState, IngestLog, StoredBatch};
use observer_observe::{
    authority::{Action, Capture, CredentialConfig, Key, TenantConfig},
    consumer::{self, ConsumerConfig, ConsumerStats, Signal},
    ingest::App,
    Config,
};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use prost::Message;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Mutex};

// ---------------------------------------------------------------------------
// Controllable loopback OTLP sink
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum SinkMode {
    Ok,
    Partial(usize),
    Serve503,
    Serve400,
    DropReply,
}

struct FakeSink {
    port: u16,
    mode: Arc<Mutex<SinkMode>>,
    received: Arc<Mutex<Vec<Vec<u8>>>>,
    requests: Arc<AtomicUsize>,
}

fn encode_logs_response(rejected: usize) -> Vec<u8> {
    ExportLogsServiceResponse {
        partial_success: (rejected > 0).then(|| ExportLogsPartialSuccess {
            rejected_log_records: rejected as i64,
            error_message: String::new(),
        }),
    }
    .encode_to_vec()
}

async fn read_request(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() > 1 << 20 {
            return None;
        }
    };
    let headers = std::str::from_utf8(&buf[..header_end]).ok()?;
    let content_len = headers
        .lines()
        .find_map(|l| {
            let mut parts = l.splitn(2, ':');
            let name = parts.next()?.trim();
            if name.eq_ignore_ascii_case("content-length") {
                parts.next()?.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    let body_start = header_end + 4;
    while buf.len() < body_start + content_len {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    Some(buf[body_start..body_start + content_len].to_vec())
}

async fn write_response(
    stream: &mut TcpStream,
    status: u16,
    retry_after: Option<&str>,
    body: &[u8],
) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        503 => "Service Unavailable",
        _ => "OK",
    };
    let retry = retry_after
        .map(|v| format!("Retry-After: {v}\r\n"))
        .unwrap_or_default();
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\n{retry}Connection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.flush().await
}

async fn spawn_sink() -> FakeSink {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let received = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
    let requests = Arc::new(AtomicUsize::new(0));
    let mode = Arc::new(Mutex::new(SinkMode::Ok));
    let (recv2, req2, mode2) = (received.clone(), requests.clone(), mode.clone());
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let (recv, req, mode) = (recv2.clone(), req2.clone(), mode2.clone());
            tokio::spawn(async move {
                let Some(body) = read_request(&mut stream).await else {
                    return;
                };
                req.fetch_add(1, Ordering::SeqCst);
                recv.lock().await.push(body);
                let m = *mode.lock().await;
                let (status, retry_after, resp) = match m {
                    SinkMode::Ok => (200, None, encode_logs_response(0)),
                    SinkMode::Partial(n) => (200, None, encode_logs_response(n)),
                    SinkMode::Serve503 => (503, Some("1"), Vec::new()),
                    SinkMode::Serve400 => (400, None, Vec::new()),
                    SinkMode::DropReply => return, // commit-then-drop: no response
                };
                let _ = write_response(&mut stream, status, retry_after, &resp).await;
            });
        }
    });
    FakeSink {
        port,
        mode,
        received,
        requests,
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn fast_cfg() -> ConsumerConfig {
    ConsumerConfig {
        poll_interval: Duration::from_millis(2),
        backoff_min: Duration::from_millis(2),
        backoff_max: Duration::from_millis(40),
        request_timeout: Duration::from_millis(300),
        ..Default::default()
    }
}

/// True when no `Pending` batches remain (retired/held only).
fn drained(log: &dyn IngestLog) -> bool {
    log.read(0, usize::MAX)
        .map(|b| b.iter().all(|x| x.state == BatchState::Held))
        .unwrap_or(false)
}

fn pending(log: &dyn IngestLog) -> Vec<StoredBatch> {
    log.read(0, usize::MAX)
        .unwrap()
        .into_iter()
        .filter(|b| b.state == BatchState::Pending)
        .collect()
}

/// Run the logs consumer until the log drains or a deadline passes, then shut
/// it down and return its stats.
async fn run_to_drain(app: &Arc<App>, url: String) -> ConsumerStats {
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        fast_cfg(),
        rx,
    ));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    handle.await.unwrap()
}

/// Run the logs consumer until it stops (fail-closed terminal outcome) or a
/// deadline passes, then shut it down and return its stats.
async fn run_until_stopped(app: &Arc<App>, url: String) -> ConsumerStats {
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        fast_cfg(),
        rx,
    ));
    let stats = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("consumer did not stop within deadline")
        .unwrap();
    let _ = tx.send(true);
    stats
}

/// Run the logs consumer for a bounded wall-clock, then shut it down and
/// return its stats (for non-draining, backoff scenarios).
async fn run_briefly(app: &Arc<App>, url: String, wait: Duration) -> ConsumerStats {
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        fast_cfg(),
        rx,
    ));
    tokio::time::sleep(wait).await;
    let _ = tx.send(true);
    handle.await.unwrap()
}

fn ingest_logs(port: u16, token: &str, n: u64) {
    for i in 1..=n {
        let body = logs_request(vec![make_log(i)], vec![]);
        assert_eq!(post_logs(port, token, body).status, 200, "ingest log {i}");
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drains_and_retires_on_success() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    ingest_logs(port, &p.token, 3);

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let stats = run_to_drain(&app, url).await;

    assert_eq!(stats.dispatched, 3);
    assert_eq!(stats.retired, 3);
    assert_eq!(
        stats.partial + stats.permanent + stats.retryable + stats.ambiguous,
        0
    );
    assert_eq!(sink.requests.load(Ordering::SeqCst), 3);
    assert_eq!(sink.received.lock().await.len(), 3);
    assert!(drained(app.logs().as_ref()));
    // The sink received the sanitized request protobuf (non-empty, decodable).
    for body in sink.received.lock().await.iter() {
        assert!(ExportLogsServiceRequest::decode(body.as_slice()).is_ok());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoked_credential_is_held_and_never_dispatched() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    ingest_logs(port, &p.token, 3);

    // Revoke the credential durably WITHOUT holding its batches: the consumer
    // must itself recheck authority, hold them and never dispatch.
    let owner = Key::from_token(&p.owner_token).unwrap();
    app.authority()
        .revoke(&owner, &p.tenant, &p.credential_id)
        .unwrap();

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let stats = run_to_drain(&app, url).await;

    // Never dispatched, never retired: held and preserved.
    assert_eq!(sink.requests.load(Ordering::SeqCst), 0);
    assert_eq!(stats.dispatched, 0);
    assert_eq!(stats.retired, 0);
    assert_eq!(stats.revoked_held, 3);
    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 3);
    assert!(batches.iter().all(|b| b.state == BatchState::Held));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ambiguous_drop_reply_is_not_retired() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    ingest_logs(port, &p.token, 1);
    *sink.mode.lock().await = SinkMode::DropReply;

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    // Run long enough for several ambiguous attempts, then stop.
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        fast_cfg(),
        rx,
    ));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while sink.requests.load(Ordering::SeqCst) < 2 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    assert!(
        stats.ambiguous >= 1,
        "expected ambiguous outcomes, got {stats:?}"
    );
    assert_eq!(stats.retired, 0);
    // The batch survives: pending, not retired (may duplicate on replay).
    assert_eq!(pending(app.logs().as_ref()).len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partial_success_is_preserved_and_fails_closed() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    ingest_logs(port, &p.token, 2);
    *sink.mode.lock().await = SinkMode::Partial(1);

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let stats = run_until_stopped(&app, url).await;

    // The first batch is dispatched once, preserved (held) and the consumer
    // fails closed: the second batch is never dispatched.
    assert_eq!(stats.dispatched, 1);
    assert_eq!(stats.partial, 1);
    assert_eq!(stats.terminal_held, 1);
    assert_eq!(stats.retired, 0);
    // Never retried: exactly one request.
    assert_eq!(sink.requests.load(Ordering::SeqCst), 1);
    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches[0].state, BatchState::Held);
    assert_eq!(batches[1].state, BatchState::Pending);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permanent_rejection_is_preserved_and_fails_closed() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    ingest_logs(port, &p.token, 1);
    *sink.mode.lock().await = SinkMode::Serve400;

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let stats = run_until_stopped(&app, url).await;

    assert_eq!(stats.permanent, 1);
    assert_eq!(stats.terminal_held, 1);
    assert_eq!(stats.dispatched, 0);
    assert_eq!(stats.retired, 0);
    assert_eq!(sink.requests.load(Ordering::SeqCst), 1);
    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches[0].state, BatchState::Held);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retryable_503_backs_off_and_is_not_retired() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    ingest_logs(port, &p.token, 1);
    *sink.mode.lock().await = SinkMode::Serve503;

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let stats = run_briefly(&app, url, Duration::from_millis(400)).await;

    assert!(
        stats.retryable >= 1,
        "expected retryable outcomes, got {stats:?}"
    );
    assert_eq!(stats.retired, 0);
    assert_eq!(pending(app.logs().as_ref()).len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_logs_and_spans_consumers_drain_concurrently() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let logs_sink = spawn_sink().await;
    let spans_sink = spawn_sink().await;

    // Ingest logs and spans (two batches each).
    ingest_logs(port, &p.token, 2);
    assert_eq!(
        post_spans(port, &p.token, traces_request(vec![make_span(1)], vec![])).status,
        200
    );
    assert_eq!(
        post_spans(port, &p.token, traces_request(vec![make_span(2)], vec![])).status,
        200
    );

    let (tx, rx) = watch::channel(false);
    let logs_handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        format!("http://127.0.0.1:{}/v1/logs", logs_sink.port),
        fast_cfg(),
        rx.clone(),
    ));
    let spans_handle = tokio::spawn(consumer::run(
        Signal::Spans,
        app.spans().clone(),
        app.authority().clone(),
        format!("http://127.0.0.1:{}/v1/traces", spans_sink.port),
        fast_cfg(),
        rx.clone(),
    ));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while (!drained(app.logs().as_ref()) || !drained(app.spans().as_ref()))
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let logs_stats = logs_handle.await.unwrap();
    let spans_stats = spans_handle.await.unwrap();

    assert_eq!(logs_stats.retired, 2);
    assert_eq!(spans_stats.retired, 2);
    assert_eq!(logs_sink.requests.load(Ordering::SeqCst), 2);
    assert_eq!(spans_sink.requests.load(Ordering::SeqCst), 2);
    assert!(drained(app.logs().as_ref()));
    assert!(drained(app.spans().as_ref()));
}

/// Create a second tenant and a logs+spans credential, returning (token, id).
async fn provision_second_tenant(
    app: &Arc<App>,
    owner_token: &str,
    name: &str,
) -> (String, String) {
    let owner = Key::from_token(owner_token).unwrap();
    app.authority()
        .create_tenant(
            &owner,
            TenantConfig {
                tenant: name.to_string(),
                capture: Capture::Full,
            },
        )
        .unwrap();
    let cred = app
        .authority()
        .issue(
            &owner,
            name,
            CredentialConfig {
                service: "svc".into(),
                permissions: vec![Action::IngestLogs, Action::IngestSpans],
            },
        )
        .unwrap();
    (cred.token, cred.id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_tail_is_skipped_once_and_does_not_spin() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    ingest_logs(port, &p.token, 1);
    // Hold the batch durably (intake revoke-and-hold), leaving a held tail.
    let owner = Key::from_token(&p.owner_token).unwrap();
    app.revoke_and_hold(&owner, &p.tenant, &p.credential_id)
        .unwrap();

    // Tiny read page so the held batch alone fills a page (the B1 wedge shape).
    let mut cfg = fast_cfg();
    cfg.read_page_bytes = 64;
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        cfg,
        rx,
    ));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    // With the inclusive-cursor bug this would be hundreds in 300 ms; the fix
    // skips the held batch once and then polls an empty cursor.
    assert!(stats.held_skipped <= 2, "held tail spun: {stats:?}");
    assert_eq!(sink.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_head_batch_does_not_wedge_another_tenant() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    let (beta_token, _) = provision_second_tenant(&app, &p.owner_token, "beta").await;

    // Position 1: alpha (to be held). Position 2: beta (must still deliver).
    assert_eq!(
        post_logs(port, &p.token, logs_request(vec![make_log(1)], vec![])).status,
        200
    );
    assert_eq!(
        post_logs(port, &beta_token, logs_request(vec![make_log(2)], vec![])).status,
        200
    );
    let owner = Key::from_token(&p.owner_token).unwrap();
    app.revoke_and_hold(&owner, &p.tenant, &p.credential_id)
        .unwrap();

    let mut cfg = fast_cfg();
    cfg.read_page_bytes = 64;
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        cfg,
        rx,
    ));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while sink.requests.load(Ordering::SeqCst) == 0 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    // Beta delivered (progress made past the held head), alpha held retained.
    assert_eq!(
        sink.requests.load(Ordering::SeqCst),
        1,
        "beta batch not delivered: {stats:?}"
    );
    assert!(stats.retired >= 1, "beta batch not retired: {stats:?}");
    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].state, BatchState::Held);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sigterm_exits_promptly_with_blocked_consumers() {
    use std::process::{Command, Stdio};
    let dir = TempDir::new();
    run_init(&dir.0);
    let port = free_port();
    // No listener: both consumers block in ambiguous-connect backoff.
    let dead = free_port();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_observer-observe"));
    cmd.arg("serve").arg(&dir.0);
    cmd.env("OBSERVE_LISTEN", format!("127.0.0.1:{port}"));
    cmd.env(
        "OBSERVE_SINK_LOGS",
        format!("http://127.0.0.1:{dead}/v1/logs"),
    );
    cmd.env(
        "OBSERVE_SINK_SPANS",
        format!("http://127.0.0.1:{dead}/v1/traces"),
    );
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
    let mut child = cmd.spawn().unwrap();
    wait_connect(port);

    let status = Command::new("kill")
        .arg("-TERM")
        .arg(child.id().to_string())
        .status()
        .unwrap();
    assert!(status.success());

    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    let code = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s;
        }
        if std::time::Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("observe did not exit within request_timeout + margin after SIGTERM");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(
        code.success(),
        "observe exited with non-zero status after SIGTERM: {code:?}"
    );
}
