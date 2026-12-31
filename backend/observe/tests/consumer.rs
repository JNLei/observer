//! I3b sink consumer integration tests: drain/dispatch/retire, revocation hold,
//! ambiguous, partial, permanent and retryable outcome classes, and graceful
//! shutdown — all against a controllable in-process loopback OTLP sink.

mod common;

use common::*;
use observer_ingest_log::{
    Batch, BatchState, IngestLog, Outcome, Settlement, StoredBatch, FLAG_AMBIGUOUS_ATTEMPT,
    FLAG_INVALID_PARTIAL, FLAG_POSSIBLY_IN_SINK, FLAG_REVOKED_AFTER_DISPATCH,
};
use observer_observe::{
    authority::{Action, Capture, CredentialConfig, Key, TenantConfig},
    consumer::{self, ConsumerConfig, ConsumerStats, Signal},
    ingest::App,
    Config, VisibilityContract,
};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceResponse,
};
use prost::Message;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Mutex, Notify};

// ---------------------------------------------------------------------------
// Controllable loopback OTLP sink
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum SinkMode {
    Ok,
    Partial(usize),
    Serve503,
    /// 503 without a `Retry-After` header, so the consumer's bounded
    /// exponential backoff (not a fixed `Retry-After`) governs the retries.
    Serve503NoRetry,
    Serve429,
    Serve400,
    /// 200 with a negative rejected-log count (invalid reply, F6).
    NegativeRejectedLogs,
    /// 200 with a negative rejected-span count (invalid reply, F6).
    NegativeRejectedSpans,
    /// Deterministic lost-reply-then-terminal: drop exactly the first request
    /// (lost reply → ambiguous), then return a partial for every later one.
    DropFirstThenPartial(usize),
    /// Deterministic lost-reply-then-terminal: drop exactly the first request,
    /// then return 409 for every later one.
    DropFirstThen409,
    DropReply,
    /// Deterministic outage-then-ambiguous-probe: 503 (no Retry-After) on the
    /// first request — a store-wide outage for a single tenant — then drop
    /// every later request (the half-open probe becomes ambiguous).
    Serve503ThenDrop,
    /// Commit-then-withhold ([`RoutingSink`] only): record the 200, then never
    /// reply; the connection stays open until the consumer gives up on it.
    WithholdReply,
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

/// A logs-shaped 200 with a negative rejected count (F6: invalid reply).
fn encode_logs_response_negative() -> Vec<u8> {
    ExportLogsServiceResponse {
        partial_success: Some(ExportLogsPartialSuccess {
            rejected_log_records: -1,
            error_message: String::new(),
        }),
    }
    .encode_to_vec()
}

/// A traces-shaped 200 with a negative rejected count (F6: invalid reply).
fn encode_traces_response_negative() -> Vec<u8> {
    ExportTraceServiceResponse {
        partial_success: Some(ExportTracePartialSuccess {
            rejected_spans: -1,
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
        409 => "Conflict",
        429 => "Too Many Requests",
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
                // Use the fetch_add *return value* as the per-request sequence
                // number: with S4c concurrency the global counter's `load()` is
                // racy, but each request's own ordinal is exact. The lost-reply
                // fixtures still rely on single-flight per tenant (one request
                // in flight), so "request 1" is the lost reply.
                let req_n = req.fetch_add(1, Ordering::SeqCst) + 1;
                recv.lock().await.push(body);
                let m = *mode.lock().await;
                let (status, retry_after, resp) = match m {
                    SinkMode::Ok => (200, None, encode_logs_response(0)),
                    SinkMode::Partial(n) => (200, None, encode_logs_response(n)),
                    SinkMode::Serve503 => (503, Some("1"), Vec::new()),
                    SinkMode::Serve503NoRetry => (503, None, Vec::new()),
                    SinkMode::Serve429 => (429, Some("1"), Vec::new()),
                    SinkMode::Serve400 => (400, None, Vec::new()),
                    SinkMode::NegativeRejectedLogs => (200, None, encode_logs_response_negative()),
                    SinkMode::NegativeRejectedSpans => {
                        (200, None, encode_traces_response_negative())
                    }
                    SinkMode::DropFirstThenPartial(n) => {
                        // Exactly one lost reply, deterministic across any
                        // consumer-vs-test scheduling (no manual mode flip).
                        if req_n == 1 {
                            return;
                        }
                        (200, None, encode_logs_response(n))
                    }
                    SinkMode::DropFirstThen409 => {
                        if req_n == 1 {
                            return;
                        }
                        (409, None, Vec::new())
                    }
                    SinkMode::DropReply => return, // commit-then-drop: no response
                    // Only the routing sink exercises the stateful sequence;
                    // the single-mode fake sink serves the 503 it would give
                    // on the first request.
                    SinkMode::Serve503ThenDrop => (503, None, Vec::new()),
                    SinkMode::WithholdReply => unreachable!("RoutingSink only"),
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

/// True when no unsettled, un-held batch remains: every retained row is either
/// settled (a quarantine or a retained accepted-with-hold row) or
/// authority-held. This is the S3 "done" state — the consumer never stops on a
/// quarantine, it continues past it.
fn settled(log: &dyn IngestLog) -> bool {
    log.read(0, usize::MAX)
        .map(|b| {
            b.iter()
                .all(|x| x.outcome.is_some() || x.state == BatchState::Held)
        })
        .unwrap_or(false)
}

/// Run the logs consumer until every batch is settled or held, or a deadline
/// passes, then shut it down and return its stats.
async fn run_until_settled(app: &Arc<App>, url: String) -> ConsumerStats {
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
    while !settled(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    handle.await.unwrap()
}

/// Like [`run_until_settled`] but for the spans signal.
async fn run_until_settled_spans(app: &Arc<App>, url: String) -> ConsumerStats {
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Spans,
        app.spans().clone(),
        app.authority().clone(),
        url,
        fast_cfg(),
        rx,
    ));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !settled(app.spans().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    handle.await.unwrap()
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

/// Ingest one synthetic log whose body is `log body {seq}` (the identity the
/// routing sink decodes back via [`seq_of_request`]). The body seq is an
/// arbitrary test-local identifier; the tenant's gap-free `tenant_seq` advances
/// independently of it.
fn ingest_one(port: u16, token: &str, seq: u64) {
    let body = logs_request(vec![make_log(seq)], vec![]);
    assert_eq!(post_logs(port, token, body).status, 200, "ingest log {seq}");
}

/// Owned `observe serve` subprocess that is SIGKILLed and reaped on drop (D2).
struct KillChild(std::process::Child);

impl KillChild {
    fn kill(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Drop for KillChild {
    fn drop(&mut self) {
        self.kill();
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

    // A second, unaffected credential in the same tenant, to prove the
    // authority hold is scoped to exactly the revoked credential.
    let owner = Key::from_token(&p.owner_token).unwrap();
    let other = app
        .authority()
        .issue(
            &owner,
            &p.tenant,
            CredentialConfig {
                service: "svc2".into(),
                permissions: vec![Action::IngestLogs, Action::IngestSpans],
            },
        )
        .unwrap();
    let (_tenant_id, revoked_credential_id) = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap();

    ingest_logs(port, &p.token, 3);
    ingest_logs(port, &other.token, 3);

    // Revoke the credential durably WITHOUT holding its batches: the consumer
    // must itself recheck authority, hold them and never dispatch.
    app.authority()
        .revoke(&owner, &p.tenant, &p.credential_id)
        .unwrap();

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let stats = run_to_drain(&app, url).await;

    // The unaffected credential delivers and retires; the revoked one never
    // does.
    assert_eq!(
        stats.dispatched, 3,
        "only the unaffected credential delivers"
    );
    assert_eq!(stats.retired, 3);
    assert_eq!(sink.requests.load(Ordering::SeqCst), 3);

    // Exact durable identity: the three retained rows are authority-held with
    // no recorded outcome, and belong to the revoked credential only (the
    // unaffected credential's rows were delivered and deleted).
    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(
        batches.len(),
        3,
        "only the revoked credential's rows remain"
    );
    for b in &batches {
        assert_eq!(
            b.credential, revoked_credential_id,
            "authority hold must be scoped to the revoked credential"
        );
        assert!(b.auth_hold, "revoked row must be authority-held");
        assert_eq!(b.outcome, None, "a pre-dispatch hold stores no outcome");
        assert_eq!(b.state, BatchState::Held);
    }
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
async fn partial_success_is_quarantined_and_continues() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;

    // Batch 1 returns partial (1 rejected); a later same-tenant batch delivers.
    ingest_logs(port, &p.token, 1);
    *sink.mode.lock().await = SinkMode::Partial(1);

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        fast_cfg(),
        rx,
    ));
    // The partial batch is quarantined and the consumer keeps running (no Stop).
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let batches = app.logs().read(0, usize::MAX).unwrap();
        if batches.len() == 1 && batches[0].outcome == Some(Outcome::Partial) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "partial batch not quarantined"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Flip to healthy and add a later batch from the same credential.
    *sink.mode.lock().await = SinkMode::Ok;
    ingest_logs(port, &p.token, 1);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let batches = app.logs().read(0, usize::MAX).unwrap();
        if batches.len() == 1 && batches[0].outcome == Some(Outcome::Partial) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "later batch did not deliver"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    assert_eq!(stats.partial, 1);
    assert_eq!(stats.quarantined, 1);
    assert_eq!(stats.dispatched, 2, "partial + later success");
    assert_eq!(stats.retired, 1, "later batch delivered");
    // Never retried: exactly two requests (partial + later batch), no resend.
    assert_eq!(sink.requests.load(Ordering::SeqCst), 2);

    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 1, "only the quarantined batch remains");
    assert_eq!(batches[0].outcome, Some(Outcome::Partial));
    assert_eq!(batches[0].rejected_count, Some(1));
    assert!(!batches[0].auth_hold);
    assert_eq!(batches[0].state, BatchState::Pending);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permanent_rejection_is_quarantined_and_continues() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;

    // Batch 1 is permanently rejected (400); a later same-tenant batch delivers.
    ingest_logs(port, &p.token, 1);
    *sink.mode.lock().await = SinkMode::Serve400;

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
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
    loop {
        let batches = app.logs().read(0, usize::MAX).unwrap();
        if batches.len() == 1 && batches[0].outcome == Some(Outcome::Rejected) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "rejected batch not quarantined"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    *sink.mode.lock().await = SinkMode::Ok;
    ingest_logs(port, &p.token, 1);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let batches = app.logs().read(0, usize::MAX).unwrap();
        if batches.len() == 1 && batches[0].outcome == Some(Outcome::Rejected) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "later batch did not deliver"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    assert_eq!(stats.permanent, 1);
    assert_eq!(stats.quarantined, 1);
    assert_eq!(stats.retired, 1, "later batch delivered");
    assert_eq!(
        sink.requests.load(Ordering::SeqCst),
        2,
        "no resend of the 400"
    );

    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 1, "only the quarantined batch remains");
    assert_eq!(batches[0].outcome, Some(Outcome::Rejected));
    assert_eq!(batches[0].http_status, Some(400));
    assert!(!batches[0].auth_hold);
}

/// A lost reply (ambiguous) followed by a partial reply: the settlement must
/// carry the ambiguity flags (F2), and a later batch still delivers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_reply_then_partial_carries_ambiguity_flags() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    ingest_logs(port, &p.token, 1);
    // Deterministic fixture: exactly one lost reply, then a partial (no manual
    // mode flip that can race the consumer's ambiguous retry).
    *sink.mode.lock().await = SinkMode::DropFirstThenPartial(1);

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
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
    loop {
        let batches = app.logs().read(0, usize::MAX).unwrap();
        if batches.len() == 1 && batches[0].outcome == Some(Outcome::Partial) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "partial not quarantined"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // A later same-tenant batch still delivers after the quarantine.
    *sink.mode.lock().await = SinkMode::Ok;
    ingest_logs(port, &p.token, 1);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let batches = app.logs().read(0, usize::MAX).unwrap();
        if batches.len() == 1 && batches[0].outcome == Some(Outcome::Partial) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "later batch did not deliver"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    // Exactly two sends for batch 1 (lost reply + partial retry), one for the
    // later batch; the partial is never retried a third time.
    assert_eq!(sink.requests.load(Ordering::SeqCst), 3);
    assert_eq!(stats.ambiguous, 1);
    assert_eq!(stats.partial, 1);
    assert_eq!(stats.retired, 1, "later batch delivered");

    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 1, "only the quarantined batch remains");
    assert_eq!(batches[0].outcome, Some(Outcome::Partial));
    assert_eq!(batches[0].rejected_count, Some(1));
    // F2: the earlier lost reply is carried, with no fabricated invalid flag.
    assert_ne!(batches[0].flags & FLAG_AMBIGUOUS_ATTEMPT, 0);
    assert_ne!(batches[0].flags & FLAG_POSSIBLY_IN_SINK, 0);
    assert_eq!(batches[0].flags & FLAG_INVALID_PARTIAL, 0, "valid partial");
}

/// A lost reply followed by a permanent 409, then a real reopen: the ambiguity
/// flags survive the terminal quarantine and the reopen (F2).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_reply_then_409_carries_ambiguity_flags_and_survives_reopen() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app, serve_handle) = spawn_controlled(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    ingest_logs(port, &p.token, 1);
    // Deterministic fixture: exactly one lost reply, then a 409.
    *sink.mode.lock().await = SinkMode::DropFirstThen409;

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url.clone(),
        fast_cfg(),
        rx,
    ));

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let batches = app.logs().read(0, usize::MAX).unwrap();
        if batches.len() == 1 && batches[0].outcome == Some(Outcome::Rejected) {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "409 not quarantined");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    assert_eq!(sink.requests.load(Ordering::SeqCst), 2, "lost reply + 409");
    assert_eq!(stats.ambiguous, 1);
    assert_eq!(stats.permanent, 1);
    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches[0].outcome, Some(Outcome::Rejected));
    assert_eq!(batches[0].http_status, Some(409));
    assert_ne!(batches[0].flags & FLAG_AMBIGUOUS_ATTEMPT, 0);
    assert_ne!(batches[0].flags & FLAG_POSSIBLY_IN_SINK, 0);

    // Drop the App (serve task first) and reopen: the flags are durable.
    serve_handle.abort();
    let _ = serve_handle.await;
    drop(app);
    let app2 = App::open(&dir.0, Config::default()).unwrap();
    let batches = app2.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].outcome, Some(Outcome::Rejected));
    assert_eq!(batches[0].http_status, Some(409));
    assert_ne!(batches[0].flags & FLAG_AMBIGUOUS_ATTEMPT, 0);
    assert_ne!(batches[0].flags & FLAG_POSSIBLY_IN_SINK, 0);
}

/// A 200 with a negative rejected-log count is an invalid reply (F6): it is
/// never accepted or deleted, never retried, and quarantined with the
/// invalid-partial flag and no fabricated count. Later batches still deliver.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn negative_rejected_count_logs_is_quarantined() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    ingest_logs(port, &p.token, 1);
    *sink.mode.lock().await = SinkMode::NegativeRejectedLogs;

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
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
    loop {
        let batches = app.logs().read(0, usize::MAX).unwrap();
        if batches.len() == 1 && batches[0].outcome == Some(Outcome::Partial) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "negative count not quarantined"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // A later batch still delivers.
    *sink.mode.lock().await = SinkMode::Ok;
    ingest_logs(port, &p.token, 1);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let batches = app.logs().read(0, usize::MAX).unwrap();
        if batches.len() == 1 && batches[0].outcome == Some(Outcome::Partial) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "later batch did not deliver"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    // Exactly one send for the invalid reply (never retried), one for the
    // later batch.
    assert_eq!(sink.requests.load(Ordering::SeqCst), 2);
    assert_eq!(stats.retired, 1, "later batch delivered");
    assert_eq!(stats.quarantined, 1);

    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 1, "only the quarantined batch remains");
    assert_eq!(batches[0].outcome, Some(Outcome::Partial));
    // Unknown count: never fabricated.
    assert_eq!(batches[0].rejected_count, None);
    assert_ne!(batches[0].flags & FLAG_INVALID_PARTIAL, 0);
    assert!(!batches[0].auth_hold);
}

/// The same invalid negative count on the spans signal (traces shape).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn negative_rejected_count_spans_is_quarantined() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    assert_eq!(
        post_spans(port, &p.token, traces_request(vec![make_span(1)], vec![])).status,
        200
    );
    *sink.mode.lock().await = SinkMode::NegativeRejectedSpans;

    let url = format!("http://127.0.0.1:{}/v1/traces", sink.port);
    let stats = run_until_settled_spans(&app, url).await;

    assert_eq!(sink.requests.load(Ordering::SeqCst), 1, "never retried");
    assert_eq!(stats.retired, 0);
    assert_eq!(stats.quarantined, 1);

    let batches = app.spans().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].outcome, Some(Outcome::Partial));
    assert_eq!(batches[0].rejected_count, None);
    assert_ne!(batches[0].flags & FLAG_INVALID_PARTIAL, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quarantine_continues_to_later_same_and_other_tenant() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    let (beta_token, _) = provision_second_tenant(&app, &p.owner_token, "beta").await;

    // Alpha batch 1 is permanently rejected (quarantined).
    ingest_logs(port, &p.token, 1);
    *sink.mode.lock().await = SinkMode::Serve400;

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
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
    loop {
        let batches = app.logs().read(0, usize::MAX).unwrap();
        if batches.len() == 1 && batches[0].outcome == Some(Outcome::Rejected) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "alpha batch 1 not quarantined"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Healthy again: a later same-credential batch and an other-tenant batch
    // both deliver without restart.
    *sink.mode.lock().await = SinkMode::Ok;
    ingest_logs(port, &p.token, 1); // alpha batch 2 (same credential)
    ingest_logs(port, &beta_token, 1); // beta batch 1 (other tenant)

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let batches = app.logs().read(0, usize::MAX).unwrap();
        if batches.len() == 1 && batches[0].outcome == Some(Outcome::Rejected) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "later batches did not deliver"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    assert_eq!(stats.permanent, 1);
    assert_eq!(stats.quarantined, 1);
    assert_eq!(
        stats.retired, 2,
        "same-credential and other-tenant batches delivered"
    );
    assert_eq!(sink.requests.load(Ordering::SeqCst), 3);

    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 1, "only the quarantined batch remains");
    assert_eq!(batches[0].outcome, Some(Outcome::Rejected));
    assert_eq!(batches[0].http_status, Some(400));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_batch_is_quarantined_and_continues() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;

    // Append a non-decodable batch directly (the HTTP intake would refuse it);
    // a healthy later batch from the same tenant follows.
    let (tenant_id, credential_id) = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap();
    app.logs()
        .append(Batch {
            tenant: tenant_id,
            credential: credential_id,
            policy_version: 1,
            n: 1,
            payload: vec![0xDE, 0xAD, 0xBE, 0xEF],
        })
        .unwrap();
    ingest_logs(port, &p.token, 1);

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let stats = run_until_settled(&app, url).await;

    assert_eq!(stats.corrupt, 1);
    assert_eq!(stats.quarantined, 1);
    assert_eq!(stats.retired, 1, "later batch delivered");
    assert_eq!(
        sink.requests.load(Ordering::SeqCst),
        1,
        "corrupt never sent; only the healthy batch dispatches"
    );

    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 1, "only the corrupt batch remains");
    assert_eq!(batches[0].outcome, Some(Outcome::Corrupt));
    assert_eq!(batches[0].state, BatchState::Pending);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outage_past_threshold_recovers_without_quarantine() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    ingest_logs(port, &p.token, 1);
    *sink.mode.lock().await = SinkMode::Serve503NoRetry;

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    // Run long enough for far more retryable failures than the poison budget
    // (default 8), with no intervening terminal response: the store is down.
    let stats = run_briefly(&app, url.clone(), Duration::from_millis(800)).await;
    assert!(stats.retryable >= 8, "expected many retries: {stats:?}");
    assert_eq!(stats.quarantined, 0, "an outage must never quarantine");

    // The batch is still unsettled (not retry_exhausted).
    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0].outcome, None,
        "an outage never settles retry_exhausted"
    );

    // Recover: the batch delivers and retires.
    *sink.mode.lock().await = SinkMode::Ok;
    let stats2 = run_to_drain(&app, url).await;
    assert_eq!(stats2.retired, 1, "recovered batch delivers");
    assert_eq!(stats2.quarantined, 0);
    assert!(drained(app.logs().as_ref()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quarantine_on_logs_does_not_block_spans() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let logs_sink = spawn_sink().await;
    let spans_sink = spawn_sink().await;

    // Logs batch is permanently rejected; the spans batch is healthy. The
    // signals are independent sinks: a logs quarantine must never stall spans.
    ingest_logs(port, &p.token, 1);
    assert_eq!(
        post_spans(port, &p.token, traces_request(vec![make_span(1)], vec![])).status,
        200
    );
    *logs_sink.mode.lock().await = SinkMode::Serve400;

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

    // Both signals reach their done state: spans drains, logs settles the
    // quarantine and keeps polling (no Stop).
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while (!drained(app.spans().as_ref()) || !settled(app.logs().as_ref()))
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let logs_stats = logs_handle.await.unwrap();
    let spans_stats = spans_handle.await.unwrap();

    assert_eq!(logs_stats.permanent, 1);
    assert_eq!(logs_stats.quarantined, 1);
    assert_eq!(logs_sink.requests.load(Ordering::SeqCst), 1);
    assert_eq!(spans_stats.retired, 1);
    assert_eq!(spans_stats.quarantined, 0, "spans signal unaffected");
    assert_eq!(spans_sink.requests.load(Ordering::SeqCst), 1);
    assert!(drained(app.spans().as_ref()));
    assert!(settled(app.logs().as_ref()));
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

/// Build a format-1 `logs.sqlite` with legacy `state=1` rows and pending rows
/// attributed to `(tenant, credential)`. Pending rows carry valid stored
/// envelopes so the consumer can decode and dispatch them; legacy rows are
/// arbitrary bytes that are never decoded.
fn build_v1_logs(dir: &std::path::Path, tenant: u64, credential: u64) {
    use observer_observe::stored::{self, CaptureStatus};
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::OpenOptionsExt;

    const V1_SCHEMA: &str = r#"
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE batches (
    pos INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant INTEGER NOT NULL,
    tenant_seq INTEGER NOT NULL,
    batch_id BLOB NOT NULL UNIQUE,
    credential INTEGER NOT NULL,
    policy_version INTEGER NOT NULL,
    ingested_ns INTEGER NOT NULL,
    n INTEGER NOT NULL,
    sha256 BLOB NOT NULL,
    payload BLOB NOT NULL,
    state INTEGER NOT NULL DEFAULT 0,
    UNIQUE(tenant, tenant_seq)
);
CREATE TABLE dispositions (
    pos INTEGER NOT NULL, ordinal INTEGER NOT NULL, reason INTEGER NOT NULL,
    at_ns INTEGER NOT NULL, PRIMARY KEY(pos, ordinal)
);
CREATE TABLE checkpoints (
    consumer TEXT NOT NULL, pos INTEGER NOT NULL, updated_ns INTEGER NOT NULL,
    PRIMARY KEY(consumer)
);
CREATE TABLE tenant_usage (
    tenant INTEGER PRIMARY KEY, bytes INTEGER NOT NULL DEFAULT 0,
    seq INTEGER NOT NULL DEFAULT 0
);
"#;

    let path = dir.join("logs.sqlite");
    {
        let _f = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&path)
            .unwrap();
    }
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL;").unwrap();
    conn.execute_batch(V1_SCHEMA).unwrap();
    conn.execute(
        "INSERT INTO meta(key, value) VALUES('format_version', '1')",
        [],
    )
    .unwrap();

    let pending: Vec<Vec<u8>> = (1..=2u64)
        .map(|i| {
            stored::encode(&stored::StoredBatch {
                signal: stored::SIGNAL_LOGS,
                rejected: 0,
                capture: vec![CaptureStatus::Captured],
                request: logs_request(vec![make_log(i)], vec![]),
            })
        })
        .collect();
    let legacy = [vec![0xDEu8; 16], vec![0xADu8; 16]];

    let rows: Vec<(i64, Vec<u8>)> = vec![
        (1, legacy[0].clone()),
        (1, legacy[1].clone()),
        (0, pending[0].clone()),
        (0, pending[1].clone()),
    ];
    let mut seq = 0i64;
    for (idx, (state, payload)) in rows.iter().enumerate() {
        seq += 1;
        let sha = Sha256::digest(payload);
        let mut batch_id = [0u8; 16];
        batch_id[0..8].copy_from_slice(&((idx as u64) + 1).to_be_bytes());
        conn.execute(
            "INSERT INTO batches(tenant, tenant_seq, batch_id, credential, policy_version, \
             ingested_ns, n, sha256, payload, state) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            rusqlite::params![
                tenant as i64,
                seq,
                batch_id.to_vec(),
                credential as i64,
                1i64,
                1_600_000_000_000_000_000i64,
                1i64,
                sha.to_vec(),
                payload,
                state,
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO tenant_usage(tenant, bytes, seq) VALUES (?1, ?2, ?3) \
             ON CONFLICT(tenant) DO UPDATE SET bytes = bytes + excluded.bytes, seq = excluded.seq",
            rusqlite::params![tenant as i64, payload.len() as i64, seq],
        )
        .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_rows_never_dispatched() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);

    // Numeric tenant/credential ids from the authority (the ingest-log keys).
    let (tenant_id, credential_id) = {
        let conn = rusqlite::Connection::open(dir.0.join("authority.sqlite")).unwrap();
        let t: i64 = conn
            .query_row("SELECT id FROM tenants WHERE name = 'alpha'", [], |r| {
                r.get(0)
            })
            .unwrap();
        let c: i64 = conn
            .query_row(
                "SELECT id FROM credentials WHERE public_id = ?1",
                [p.credential_id.as_str()],
                |r| r.get(0),
            )
            .unwrap();
        (t as u64, c as u64)
    };
    build_v1_logs(&dir.0, tenant_id, credential_id);

    let app = Arc::new(App::open(&dir.0, Config::default()).unwrap());
    let sink = spawn_sink().await;
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);

    // First run: pending rows deliver exactly once; legacy rows never dispatch.
    let stats = run_to_drain(&app, url).await;
    assert_eq!(stats.dispatched, 2, "only the two pending rows dispatch");
    assert_eq!(sink.requests.load(Ordering::SeqCst), 2);

    // Legacy rows survive with legacy_unresolved; pending rows are gone.
    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 2, "legacy rows survive, pending deleted");
    assert!(batches
        .iter()
        .all(|b| b.outcome == Some(Outcome::LegacyUnresolved)));
    assert!(batches.iter().all(|b| b.state == BatchState::Held));

    // Restart: a real reopen (drop the App, open it again) — legacy rows are
    // still never dispatched.
    drop(app);
    let app = Arc::new(App::open(&dir.0, Config::default()).unwrap());
    let sink2 = spawn_sink().await;
    let url2 = format!("http://127.0.0.1:{}/v1/logs", sink2.port);
    let stats2 = run_to_drain(&app, url2).await;
    assert_eq!(stats2.dispatched, 0, "legacy rows must never dispatch");
    assert_eq!(sink2.requests.load(Ordering::SeqCst), 0);
}

// ---------------------------------------------------------------------------
// B1 regression: a terminal quarantine, a real App reopen, later same-tenant
// deliveries, then another reopen — all without resending the quarantined row.
// ---------------------------------------------------------------------------

/// Like `common::spawn` but returns the serve task handle so the App's last
/// `Arc` can be dropped for a clean, real reopen.
async fn spawn_controlled(
    dir: &std::path::Path,
    cfg: Config,
) -> (u16, Arc<App>, tokio::task::JoinHandle<()>) {
    let app = Arc::new(App::open(dir, cfg).unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let app2 = app.clone();
    let handle = tokio::spawn(async move {
        let _ = observer_observe::ingest::serve(listener, app2).await;
    });
    (port, app, handle)
}

/// A terminal 400 quarantines each batch and the consumer continues in order
/// (no Stop). A real reopen preserves the quarantines and never re-sends them;
/// a second reopen must not report a false `gap` in `verify_integrity` (the B1
/// review finding).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quarantine_restart_deliver_then_reopen() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app, serve_handle) = spawn_controlled(&dir.0, Config::default()).await;
    let sink = spawn_sink().await;
    ingest_logs(port, &p.token, 3);
    *sink.mode.lock().await = SinkMode::Serve400;

    // First run: the 400 quarantines all three batches and the consumer keeps
    // going in order (no Stop), so every batch is settled exactly once.
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let stats = run_until_settled(&app, url.clone()).await;
    assert_eq!(stats.permanent, 3);
    assert_eq!(stats.quarantined, 3);
    assert_eq!(stats.retired, 0);
    assert_eq!(sink.requests.load(Ordering::SeqCst), 3);

    // Quarantine is durable: all three rejected, in order.
    {
        let batches = app.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches.len(), 3);
        assert!(batches.iter().all(|b| b.outcome == Some(Outcome::Rejected)));
        assert!(batches.iter().all(|b| b.http_status == Some(400)));
        assert!(batches.iter().all(|b| !b.auth_hold));
    }

    // Drop the App (serve task first) for a clean reopen.
    serve_handle.abort();
    let _ = serve_handle.await; // ensure the serve task's Arc is dropped
    drop(app);

    // Reopen: the quarantines survive and are never re-sent.
    let app2 = Arc::new(App::open(&dir.0, Config::default()).unwrap());
    {
        let batches = app2.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches.len(), 3);
        assert!(batches.iter().all(|b| b.outcome == Some(Outcome::Rejected)));
    }

    // Run the consumer again: quarantined rows are skipped, nothing re-sent.
    *sink.mode.lock().await = SinkMode::Ok;
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app2.logs().clone(),
        app2.authority().clone(),
        url.clone(),
        fast_cfg(),
        rx,
    ));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = tx.send(true);
    let stats2 = handle.await.unwrap();
    assert_eq!(stats2.dispatched, 0, "no quarantine is ever re-sent");
    assert_eq!(stats2.retired, 0);

    // Total sink requests stay at 3: no resend across the restart.
    assert_eq!(sink.requests.load(Ordering::SeqCst), 3);

    // Drop and reopen again: the quarantines must not corrupt `verify_integrity`.
    drop(app2);
    let app3 = App::open(&dir.0, Config::default()).unwrap();
    let batches = app3.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 3, "all quarantined rows survive");
    assert!(batches.iter().all(|b| b.outcome == Some(Outcome::Rejected)));
    assert!(batches.iter().all(|b| b.http_status == Some(400)));
}

// ---------------------------------------------------------------------------
// S4c: fair scheduler. A per-tenant routing sink (the tenant is identified via
// the authority-stamped `observer.tenant` attribute) with per-tenant modes,
// per-tenant delays, per-tenant delivered/attempt counts, and a concurrency
// recorder. Tests C1-C5, C8, C9 run here; C6, C7 and C10 need failpoints and
// live in the failpoint module below.
// ---------------------------------------------------------------------------

/// An S4c consumer config: identity stamping on (the sink routes by tenant
/// name), short backoffs, and the given total in-flight bound.
fn s4c_cfg(max_in_flight: usize) -> ConsumerConfig {
    ConsumerConfig {
        poll_interval: Duration::from_millis(2),
        backoff_min: Duration::from_millis(2),
        backoff_max: Duration::from_millis(40),
        request_timeout: Duration::from_millis(300),
        stamp_identity: true,
        max_in_flight,
        ..Default::default()
    }
}

/// Decode the `observer.tenant` attribute stamped on the first log record.
fn tenant_of_request(body: &[u8]) -> Option<String> {
    use opentelemetry_proto::tonic::common::v1::any_value::Value as V;
    let req = ExportLogsServiceRequest::decode(body).ok()?;
    let rec = req
        .resource_logs
        .first()?
        .scope_logs
        .first()?
        .log_records
        .first()?;
    rec.attributes
        .iter()
        .find(|kv| kv.key == "observer.tenant")
        .and_then(|kv| match kv.value.as_ref()?.value.as_ref()? {
            V::StringValue(s) => Some(s.clone()),
            _ => None,
        })
}

/// Decode the stable `bench.record_id` stamped on the first log record
/// (`batch_id + ordinal`). Used to prove which batches were duplicated across
/// a crash replay (C7/C10, failpoint-gated).
#[allow(dead_code)]
fn record_id_of_request(body: &[u8]) -> Option<String> {
    use opentelemetry_proto::tonic::common::v1::any_value::Value as V;
    let req = ExportLogsServiceRequest::decode(body).ok()?;
    let rec = req
        .resource_logs
        .first()?
        .scope_logs
        .first()?
        .log_records
        .first()?;
    rec.attributes
        .iter()
        .find(|kv| kv.key == "bench.record_id")
        .and_then(|kv| match kv.value.as_ref()?.value.as_ref()? {
            V::StringValue(s) => Some(s.clone()),
            _ => None,
        })
}

/// Decode the synthetic `log body {seq}` sequence number from the first log
/// record's body, used to identify which synthetic row a sink request carries
/// (D1–D4 per-batch routing and latency/share measurement).
fn seq_of_request(body: &[u8]) -> Option<u64> {
    use opentelemetry_proto::tonic::common::v1::any_value::Value as V;
    let req = ExportLogsServiceRequest::decode(body).ok()?;
    let rec = req
        .resource_logs
        .first()?
        .scope_logs
        .first()?
        .log_records
        .first()?;
    let s = match rec.body.as_ref()?.value.as_ref()? {
        V::StringValue(s) => s,
        _ => return None,
    };
    s.strip_prefix("log body ")?.parse().ok()
}

struct RoutingSink {
    port: u16,
    modes: Arc<Mutex<HashMap<String, SinkMode>>>,
    delays: Arc<Mutex<HashMap<String, Duration>>>,
    attempts: Arc<Mutex<HashMap<String, usize>>>,
    ok: Arc<Mutex<HashMap<String, usize>>>,
    concurrency: Arc<AtomicUsize>,
    max_concurrency: Arc<AtomicUsize>,
    /// Peak per-tenant in-flight concurrency (recorded at every accept).
    tenant_max: Arc<Mutex<HashMap<String, usize>>>,
    /// Every request body received (for record-ID duplication checks).
    received: Arc<Mutex<Vec<Vec<u8>>>>,
    /// Per-synthetic-row mode override (seq → mode), checked before the
    /// per-tenant mode (D2/D3/D4 batch-specific failures).
    batch_modes: Arc<Mutex<HashMap<u64, SinkMode>>>,
    /// First time each synthetic row was attempted (request received).
    attempted: Arc<Mutex<HashMap<u64, Instant>>>,
    /// First time each synthetic row got a 200 (delivered).
    delivered: Arc<Mutex<HashMap<u64, Instant>>>,
    /// Number of 200s returned per synthetic row (duplicate-dispatch detection,
    /// B2 exact ID counts). Only read by the failpoint-gated B2 test.
    #[allow(dead_code)]
    delivered_count: Arc<Mutex<HashMap<u64, usize>>>,
    /// Sequences whose reply is held until `release` (S1 test determinism).
    held: Arc<Mutex<HashMap<u64, Arc<Notify>>>>,
}

impl RoutingSink {
    async fn set_mode(&self, tenant: &str, mode: SinkMode) {
        self.modes.lock().await.insert(tenant.to_string(), mode);
    }
    async fn set_delay(&self, tenant: &str, d: Duration) {
        self.delays.lock().await.insert(tenant.to_string(), d);
    }
    async fn attempts(&self, tenant: &str) -> usize {
        self.attempts.lock().await.get(tenant).copied().unwrap_or(0)
    }
    async fn ok(&self, tenant: &str) -> usize {
        self.ok.lock().await.get(tenant).copied().unwrap_or(0)
    }
    #[allow(dead_code)]
    async fn received(&self) -> Vec<Vec<u8>> {
        self.received.lock().await.clone()
    }
    fn max_concurrency(&self) -> usize {
        self.max_concurrency.load(Ordering::SeqCst)
    }
    fn current_concurrency(&self) -> usize {
        self.concurrency.load(Ordering::SeqCst)
    }
    fn reset_max_concurrency(&self) {
        self.max_concurrency.store(0, Ordering::SeqCst);
    }
    async fn tenant_max_concurrency(&self, tenant: &str) -> usize {
        self.tenant_max
            .lock()
            .await
            .get(tenant)
            .copied()
            .unwrap_or(0)
    }
    async fn set_batch_mode(&self, seq: u64, mode: SinkMode) {
        self.batch_modes.lock().await.insert(seq, mode);
    }
    async fn clear_batch_mode(&self, seq: u64) {
        self.batch_modes.lock().await.remove(&seq);
    }
    async fn attempted_seqs(&self) -> Vec<u64> {
        let mut v: Vec<u64> = self.attempted.lock().await.keys().copied().collect();
        v.sort_unstable();
        v
    }
    async fn delivered_seqs(&self) -> Vec<u64> {
        let mut v: Vec<u64> = self.delivered.lock().await.keys().copied().collect();
        v.sort_unstable();
        v
    }
    async fn delivered_time(&self, seq: u64) -> Option<Instant> {
        self.delivered.lock().await.get(&seq).copied()
    }
    /// Every delivered row's first-200 time with its sequence number, unsorted.
    async fn delivered_times(&self) -> Vec<(u64, Instant)> {
        self.delivered
            .lock()
            .await
            .iter()
            .map(|(k, v)| (*k, *v))
            .collect()
    }
    #[allow(dead_code)]
    async fn delivered_count(&self, seq: u64) -> usize {
        self.delivered_count
            .lock()
            .await
            .get(&seq)
            .copied()
            .unwrap_or(0)
    }
    /// Hold the reply for `seq` until `release` is called: the request is still
    /// recorded as attempted, but the sink does not respond yet (S1 test gate).
    async fn hold_reply(&self, seq: u64) {
        self.held
            .lock()
            .await
            .entry(seq)
            .or_insert_with(|| Arc::new(Notify::new()));
    }
    /// Release a held reply for `seq`; the sink then responds.
    async fn release(&self, seq: u64) {
        if let Some(n) = self.held.lock().await.remove(&seq) {
            n.notify_one();
        }
    }
}

/// Spawn a per-tenant routing sink: per-tenant modes and delays, per-tenant
/// delivered/attempt counts, and a concurrency recorder.
async fn spawn_routing_sink() -> RoutingSink {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let modes = Arc::new(Mutex::new(HashMap::<String, SinkMode>::new()));
    let delays = Arc::new(Mutex::new(HashMap::<String, Duration>::new()));
    let attempts = Arc::new(Mutex::new(HashMap::<String, usize>::new()));
    let ok = Arc::new(Mutex::new(HashMap::<String, usize>::new()));
    let concurrency = Arc::new(AtomicUsize::new(0));
    let max_concurrency = Arc::new(AtomicUsize::new(0));
    let tenant_max = Arc::new(Mutex::new(HashMap::<String, usize>::new()));
    let tenant_in_flight = Arc::new(Mutex::new(HashMap::<String, usize>::new()));
    let received = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
    let batch_modes = Arc::new(Mutex::new(HashMap::<u64, SinkMode>::new()));
    let attempted = Arc::new(Mutex::new(HashMap::<u64, Instant>::new()));
    let delivered = Arc::new(Mutex::new(HashMap::<u64, Instant>::new()));
    let delivered_count = Arc::new(Mutex::new(HashMap::<u64, usize>::new()));
    let held = Arc::new(Mutex::new(HashMap::<u64, Arc<Notify>>::new()));
    let (m2, d2, a2, o2, c2, mc2, tm2, tif2, rc2, bm2, at2, dl2, dc2, hl2) = (
        modes.clone(),
        delays.clone(),
        attempts.clone(),
        ok.clone(),
        concurrency.clone(),
        max_concurrency.clone(),
        tenant_max.clone(),
        tenant_in_flight.clone(),
        received.clone(),
        batch_modes.clone(),
        attempted.clone(),
        delivered.clone(),
        delivered_count.clone(),
        held.clone(),
    );
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let (m, d, a, o, c, mc, tm, tif, rc, bm, at, dl, dc, hl) = (
                m2.clone(),
                d2.clone(),
                a2.clone(),
                o2.clone(),
                c2.clone(),
                mc2.clone(),
                tm2.clone(),
                tif2.clone(),
                rc2.clone(),
                bm2.clone(),
                at2.clone(),
                dl2.clone(),
                dc2.clone(),
                hl2.clone(),
            );
            tokio::spawn(async move {
                let Some(body) = read_request(&mut stream).await else {
                    return;
                };
                rc.lock().await.push(body.clone());
                let inflight = c.fetch_add(1, Ordering::SeqCst) + 1;
                mc.fetch_max(inflight, Ordering::SeqCst);
                let tenant = tenant_of_request(&body).unwrap_or_else(|| "?".into());
                let seq = seq_of_request(&body);
                if let Some(s) = seq {
                    at.lock().await.entry(s).or_insert(Instant::now());
                }
                // Track per-tenant in-flight and its peak.
                {
                    let mut cur_map = tif.lock().await;
                    let cur = cur_map.entry(tenant.clone()).or_insert(0);
                    *cur += 1;
                    let mut peak_map = tm.lock().await;
                    let peak = peak_map.entry(tenant.clone()).or_insert(0);
                    *peak = (*peak).max(*cur);
                }
                a.lock()
                    .await
                    .entry(tenant.clone())
                    .and_modify(|n| *n += 1)
                    .or_insert(1);
                // Copy the delay out and release the lock before sleeping: a
                // delayed tenant must not block every other request's reply.
                let delay = d.lock().await.get(&tenant).copied();
                if let Some(delay) = delay {
                    tokio::time::sleep(delay).await;
                }
                // Hold the reply for a gated seq until the test releases it
                // (S1): the request is already recorded as attempted.
                if let Some(s) = seq {
                    let n = hl.lock().await.get(&s).cloned();
                    if let Some(n) = n {
                        n.notified().await;
                    }
                }
                let mode = match seq {
                    Some(s) => match bm.lock().await.get(&s).copied() {
                        Some(m) => m,
                        None => m.lock().await.get(&tenant).copied().unwrap_or(SinkMode::Ok),
                    },
                    None => m.lock().await.get(&tenant).copied().unwrap_or(SinkMode::Ok),
                };
                let (status, retry_after, resp) = match mode {
                    SinkMode::Ok => (200, None, encode_logs_response(0)),
                    SinkMode::Partial(n) => (200, None, encode_logs_response(n)),
                    SinkMode::Serve503 => (503, Some("1"), Vec::new()),
                    SinkMode::Serve503NoRetry => (503, None, Vec::new()),
                    SinkMode::Serve429 => (429, Some("1"), Vec::new()),
                    SinkMode::Serve400 => (400, None, Vec::new()),
                    SinkMode::DropReply => {
                        c.fetch_sub(1, Ordering::SeqCst);
                        let mut cur_map = tif.lock().await;
                        if let Some(cur) = cur_map.get_mut(&tenant) {
                            *cur = cur.saturating_sub(1);
                        }
                        return;
                    }
                    SinkMode::Serve503ThenDrop => {
                        // 503 on the first request, then drop (ambiguous).
                        let n = a.lock().await.get(&tenant).copied().unwrap_or(0);
                        if n > 1 {
                            c.fetch_sub(1, Ordering::SeqCst);
                            let mut cur_map = tif.lock().await;
                            if let Some(cur) = cur_map.get_mut(&tenant) {
                                *cur = cur.saturating_sub(1);
                            }
                            return;
                        }
                        (503, None, Vec::new())
                    }
                    _ => (200, None, encode_logs_response(0)),
                };
                if status == 200 {
                    o.lock()
                        .await
                        .entry(tenant.clone())
                        .and_modify(|n| *n += 1)
                        .or_insert(1);
                    if let Some(s) = seq {
                        dl.lock().await.entry(s).or_insert(Instant::now());
                        dc.lock()
                            .await
                            .entry(s)
                            .and_modify(|n| *n += 1)
                            .or_insert(1);
                    }
                }
                if mode == SinkMode::WithholdReply {
                    // Committed above; the only way out is the peer closing.
                    let _ = stream.read(&mut [0u8; 1]).await;
                } else {
                    let _ = write_response(&mut stream, status, retry_after, &resp).await;
                }
                c.fetch_sub(1, Ordering::SeqCst);
                let mut cur_map = tif.lock().await;
                if let Some(cur) = cur_map.get_mut(&tenant) {
                    *cur = cur.saturating_sub(1);
                }
            });
        }
    });
    RoutingSink {
        port,
        modes,
        delays,
        attempts,
        ok,
        concurrency,
        max_concurrency,
        tenant_max,
        received,
        batch_modes,
        attempted,
        delivered,
        delivered_count,
        held,
    }
}

/// Run the logs consumer with `cfg` until it drains (or a deadline).
async fn run_to_drain_s4c(app: &Arc<App>, url: String, cfg: ConsumerConfig) -> ConsumerStats {
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        cfg,
        rx,
    ));
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let _ = tx.send(true);
    handle.await.unwrap()
}

/// Run the logs consumer with `cfg` until every batch is settled or held (the
/// S3 done state: a quarantine or held row is a stable endpoint), then shut it
/// down and return its stats. Used for C8/C9 where the endpoint is a partial
/// outcome or an authority hold, not a full drain.
async fn run_until_settled_s4c(app: &Arc<App>, url: String, cfg: ConsumerConfig) -> ConsumerStats {
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        cfg,
        rx,
    ));
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !settled(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let _ = tx.send(true);
    handle.await.unwrap()
}

/// Bind a trivial 200-responder on a specific port and serve until dropped.
/// Used by C4b to bring the sink back up on the exact port it earlier refused
/// connections on, proving the consumer recovers without restart.
async fn spawn_fixed_port_200_sink(port: u16) -> tokio::task::JoinHandle<()> {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
        .await
        .unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let Some(_body) = read_request(&mut stream).await else {
                    return;
                };
                let _ = write_response(&mut stream, 200, None, &encode_logs_response(0)).await;
            });
        }
    })
}

/// C1: three comparable tenants, sink healthy. Each tenant's delivered count
/// stays within a small spread of the others *while all three are still
/// backlogged* (round-robin), sampled mid-drain — the fairness check is not
/// vacuous. A strict-priority scheduler (drain one tenant before the next)
/// would spread by ~39 here, so the mid-drain bound is the negative control.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c1_round_robin_share_across_tenants() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let (beta_token, _) = provision_second_tenant(&app, &p.owner_token, "beta").await;
    let (gamma_token, _) = provision_second_tenant(&app, &p.owner_token, "gamma").await;
    ingest_logs(port, &p.token, 40);
    ingest_logs(port, &beta_token, 40);
    ingest_logs(port, &gamma_token, 40);
    // A per-batch sink delay keeps all three tenants backlogged long enough to
    // sample delivered counts mid-drain; every tenant stays eligible and
    // comparable (same delay, same backlog).
    let sink = spawn_routing_sink().await;
    for name in ["alpha", "beta", "gamma"] {
        sink.set_delay(name, Duration::from_millis(10)).await;
    }
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));

    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut samples = 0usize;
    let mut max_spread = 0usize;
    while std::time::Instant::now() < deadline {
        let a = sink.ok("alpha").await;
        let b = sink.ok("beta").await;
        let g = sink.ok("gamma").await;
        if a + b + g >= 120 {
            break;
        }
        let hi = a.max(b).max(g);
        let lo = a.min(b).min(g);
        max_spread = max_spread.max(hi - lo);
        samples += 1;
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(
        samples >= 50,
        "must sample while backlogged (samples={samples})"
    );
    assert!(
        max_spread <= 2,
        "unfair share while backlogged: max spread {max_spread}"
    );

    // "Delivered" (sink 200s) lags "retired" (local settle): wait for the last
    // settles before shutting down.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();
    assert_eq!(stats.retired, 120);
    let a = sink.ok("alpha").await;
    let b = sink.ok("beta").await;
    let g = sink.ok("gamma").await;
    assert_eq!(a + b + g, 120);
    assert_eq!(
        (a, b, g),
        (40, 40, 40),
        "each tenant delivers exactly its share"
    );
    assert!(drained(app.logs().as_ref()));
}

/// C2: tenant a gets 429 forever while b is healthy. b delivers everything; a
/// is bounded by its backoff and never quarantined; a drains once cleared.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c2_tenant_429_isolated() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let (beta_token, _) = provision_second_tenant(&app, &p.owner_token, "beta").await;
    ingest_logs(port, &p.token, 5);
    ingest_logs(port, &beta_token, 5);
    let sink = spawn_routing_sink().await;
    sink.set_mode("alpha", SinkMode::Serve429).await;
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));

    // Beta drains fully while alpha keeps getting 429.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while sink.ok("beta").await < 5 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(sink.ok("beta").await, 5, "beta delivers everything");
    let a_attempts = sink.attempts("alpha").await;
    assert!(a_attempts >= 1, "alpha attempted at least once");
    assert!(
        a_attempts < 20,
        "alpha attempts bounded by the 429 backoff: {a_attempts}"
    );
    assert_eq!(
        app.logs()
            .read(0, usize::MAX)
            .unwrap()
            .iter()
            .filter(|b| b.outcome.is_some())
            .count(),
        0,
        "alpha never quarantined"
    );

    // Clear alpha: it drains without restart. Wait for durable retirement, not
    // merely the sink's 200: the sink acks before the consumer commits the
    // settle, so shutting down on `ok("alpha") == 5` races that settle and can
    // leave `retired` short (retired 9 vs 10).
    sink.set_mode("alpha", SinkMode::Ok).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();
    assert_eq!(sink.ok("alpha").await, 5, "alpha drains after recovery");
    assert_eq!(stats.quarantined, 0);
    assert_eq!(stats.retired, 10);
    assert!(drained(app.logs().as_ref()));
}

/// C3: tenant a gets 503 while b succeeds, with max_poison_attempts = 1. a is
/// never `retry_exhausted` (other tenants' success is not evidence), then
/// delivers once the 503 stops. This is the W2 regression.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c3_tenant_5xx_with_others_succeeding_never_exhausts() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let (beta_token, _) = provision_second_tenant(&app, &p.owner_token, "beta").await;
    ingest_logs(port, &p.token, 1);
    ingest_logs(port, &beta_token, 5);
    let sink = spawn_routing_sink().await;
    sink.set_mode("alpha", SinkMode::Serve503NoRetry).await;
    let mut cfg = s4c_cfg(4);
    cfg.max_poison_attempts = 1;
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

    // Beta drains while alpha keeps 503ing for a bounded window.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while sink.ok("beta").await < 5 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        sink.attempts("alpha").await >= 2,
        "alpha made several 503 attempts while beta succeeded"
    );
    assert_eq!(
        app.logs()
            .read(0, usize::MAX)
            .unwrap()
            .iter()
            .filter(|b| b.outcome == Some(Outcome::RetryExhausted))
            .count(),
        0,
        "alpha never retry_exhausted"
    );

    sink.set_mode("alpha", SinkMode::Ok).await;
    // Wait for durable retirement, not merely the sink's 200: the sink acks
    // before the consumer commits the settle, so shutting down on `ok(alpha)`
    // raced that settle and could leave `retired` short (retired 5 vs 6).
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();
    assert!(
        sink.ok("alpha").await >= 1,
        "alpha delivered after recovery"
    );
    assert_eq!(sink.ok("beta").await, 5, "beta drained independently");
    assert_eq!(stats.quarantined, 0, "alpha never quarantined: {stats:?}");
    assert_eq!(stats.retired, 6);
    assert!(drained(app.logs().as_ref()), "all rows durably retired");
}

/// C4: every tenant 503 for a bounded window. The signal enters an outage,
/// probes are one-at-a-time (max probe concurrency 1), nothing is quarantined,
/// and after recovery every tenant drains with no restart and no loss.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c4_store_outage_bounded_probe_recovers() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let (beta_token, _) = provision_second_tenant(&app, &p.owner_token, "beta").await;
    let (gamma_token, _) = provision_second_tenant(&app, &p.owner_token, "gamma").await;
    ingest_logs(port, &p.token, 3);
    ingest_logs(port, &beta_token, 3);
    ingest_logs(port, &gamma_token, 3);
    let sink = spawn_routing_sink().await;
    for name in ["alpha", "beta", "gamma"] {
        sink.set_mode(name, SinkMode::Serve503NoRetry).await;
        sink.set_delay(name, Duration::from_millis(20)).await;
    }
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));

    // Initial per-tenant burst: wait for all three to be dispatched, then for
    // them to drain, and observe that they overlapped.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while sink.received().await.len() < 3 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while sink.current_concurrency() > 0 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        sink.max_concurrency() >= 3,
        "initial per-tenant attempts overlap"
    );

    // Reset the peak and observe only the outage probe phase: probes are one
    // at a time.
    sink.reset_max_concurrency();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(sink.max_concurrency(), 1, "outage probes are one at a time");
    assert_eq!(
        app.logs()
            .read(0, usize::MAX)
            .unwrap()
            .iter()
            .filter(|b| b.outcome.is_some())
            .count(),
        0,
        "an outage never quarantines"
    );

    // Recover: the same consumer drains everything without a restart.
    for name in ["alpha", "beta", "gamma"] {
        sink.set_mode(name, SinkMode::Ok).await;
        sink.set_delay(name, Duration::ZERO).await;
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();
    assert_eq!(stats.retired, 9, "all tenants drain with no loss");
    assert_eq!(stats.quarantined, 0);
    assert!(drained(app.logs().as_ref()));
}

/// C4b: the post-detection probe bound holds when the failure is a refused
/// connection (no listener), not just a 503. During a bounded window the
/// consumer fires backoff-limited probes — never a hot loop, never a
/// quarantine — and recovers without restart once a real sink comes up on the
/// same port.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c4b_refused_connection_probe_bound_recovers() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    // Reserve a port, then free it so the consumer sees connect-refused.
    let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sink_port = probe.local_addr().unwrap().port();
    drop(probe);
    ingest_logs(port, &p.token, 2);
    let url = format!("http://127.0.0.1:{sink_port}/v1/logs");
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));

    // Bounded refused-connection window: the consumer detects the outage and
    // fires only backoff-limited probes.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        app.logs()
            .read(0, usize::MAX)
            .unwrap()
            .iter()
            .filter(|b| b.outcome.is_some())
            .count(),
        0,
        "an outage never quarantines"
    );

    // Bring a real sink up on the same port: the same consumer recovers.
    let _sink = spawn_fixed_port_200_sink(sink_port).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();
    assert_eq!(stats.retired, 2, "recovers without restart, no loss");
    assert_eq!(stats.quarantined, 0);
    // The refused-connection window produced backoff-limited probes (2..=50),
    // never a hot loop (which would fire hundreds).
    assert!(
        (2..=50).contains(&stats.ambiguous),
        "probe bound: ambiguous={} {stats:?}",
        stats.ambiguous
    );
    assert!(drained(app.logs().as_ref()));
}

/// C5: a delayed sink with 6 tenants. Total in-flight never exceeds
/// `max_in_flight`, and no tenant has more than one batch in flight.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c5_concurrency_bounds() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let names = ["b", "c", "d", "e", "f"];
    let mut tokens = vec![p.token.clone()];
    for name in names {
        let (t, _) = provision_second_tenant(&app, &p.owner_token, name).await;
        tokens.push(t);
    }
    for t in &tokens {
        ingest_logs(port, t, 1);
    }
    let sink = spawn_routing_sink().await;
    for name in ["alpha", "b", "c", "d", "e", "f"] {
        sink.set_delay(name, Duration::from_millis(30)).await;
    }
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let stats = run_to_drain_s4c(&app, url, s4c_cfg(4)).await;

    assert_eq!(stats.retired, 6);
    assert!(
        sink.max_concurrency() <= 4,
        "total in-flight never exceeds max_in_flight"
    );
    for name in ["alpha", "b", "c", "d", "e", "f"] {
        assert_eq!(sink.ok(name).await, 1, "{name} delivered once");
        assert!(
            sink.tenant_max_concurrency(name).await <= 1,
            "{name} never has more than one batch in flight"
        );
    }
    assert!(drained(app.logs().as_ref()));
}

/// C8: the lost-reply fixture (`fetch_add` return value, single-flight per
/// tenant) stays correct at both `max_in_flight = 1` and `4`. Each run does
/// exactly two sends — the lost reply, then the partial retry, never a third —
/// and the ambiguity flags survive into the terminal settle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c8_lost_reply_at_concurrency_one_and_four() {
    for max_in_flight in [1usize, 4] {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let (port, app) = spawn(&dir.0, Config::default()).await;
        let sink = spawn_sink().await;
        ingest_logs(port, &p.token, 1);
        *sink.mode.lock().await = SinkMode::DropFirstThenPartial(1);

        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let stats = run_until_settled_s4c(&app, url, s4c_cfg(max_in_flight)).await;

        assert_eq!(
            sink.requests.load(Ordering::SeqCst),
            2,
            "max_in_flight={max_in_flight}: lost reply + partial, never a third"
        );
        assert_eq!(stats.ambiguous, 1);
        assert_eq!(stats.partial, 1);
        assert_eq!(stats.retired, 0);
        let batches = app.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].outcome, Some(Outcome::Partial));
        assert_ne!(batches[0].flags & FLAG_AMBIGUOUS_ATTEMPT, 0);
        assert_ne!(batches[0].flags & FLAG_POSSIBLY_IN_SINK, 0);
    }
}

/// C9: the C17 revoke-while-in-flight race under real concurrency, for every
/// outcome class. Alpha is revoked while its batch is in flight; beta keeps
/// delivering. The held row must carry the right flags and never be re-sent.
struct C9Fixture {
    dir: TempDir,
    serve: tokio::task::JoinHandle<()>,
    app: Arc<App>,
    sink: RoutingSink,
    tx: watch::Sender<bool>,
    handle: Option<tokio::task::JoinHandle<ConsumerStats>>,
}

/// Alpha's synthetic row in C9, distinct from beta's (1) so that the sink can
/// hold alpha's reply alone.
const C9_ALPHA_SEQ: u64 = 2;

/// When the sink answers alpha's request in C9.
#[derive(Clone, Copy)]
enum C9Reply {
    /// Only after the revoke has committed its hold.
    AfterRevoke,
    /// After this delay, past the consumer's request timeout: the client times
    /// out first.
    TooLate(Duration),
}

/// Set up two tenants (alpha + healthy beta), dispatch alpha with the given
/// sink mode, revoke alpha while its batch is in flight, and return the live
/// fixture.
async fn c9_begin(alpha_mode: SinkMode, reply: C9Reply) -> C9Fixture {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app, serve) = spawn_controlled(&dir.0, Config::default()).await;
    let (beta_token, _) = provision_second_tenant(&app, &p.owner_token, "beta").await;
    ingest_one(port, &p.token, C9_ALPHA_SEQ);
    ingest_logs(port, &beta_token, 1);
    let sink = spawn_routing_sink().await;
    sink.set_mode("alpha", alpha_mode).await;
    let mut cfg = s4c_cfg(4);
    match reply {
        C9Reply::AfterRevoke => {
            sink.hold_reply(C9_ALPHA_SEQ).await;
            // A failure bound, not a wait: a slow revoke must not turn the held
            // reply into a client timeout.
            cfg.request_timeout = Duration::from_secs(10);
        }
        C9Reply::TooLate(delay) => sink.set_delay("alpha", delay).await,
    }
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
    // Wait until alpha's batch is in flight (the sink received it), then
    // revoke while it is still active.
    wait_attempted(&sink, C9_ALPHA_SEQ, 5).await;
    let owner = Key::from_token(&p.owner_token).unwrap();
    app.revoke_and_hold(&owner, &p.tenant, &p.credential_id)
        .unwrap();
    if let C9Reply::AfterRevoke = reply {
        let batches = app.logs().read(0, usize::MAX).unwrap();
        assert!(
            batches.iter().any(|b| b.auth_hold && b.outcome.is_none()),
            "alpha is held and unsettled before its reply is released"
        );
        sink.release(C9_ALPHA_SEQ).await;
    }
    C9Fixture {
        dir,
        serve,
        app,
        sink,
        tx,
        handle: Some(handle),
    }
}

impl C9Fixture {
    /// Wait for beta to deliver and durably retire and for alpha's held row to
    /// satisfy `pred`, then shut the consumer down and return its stats.
    async fn finish(&mut self, pred: impl Fn(&StoredBatch) -> bool) -> ConsumerStats {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while self.sink.ok("beta").await < 1 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let batches = self.app.logs().read(0, usize::MAX).unwrap();
            if batches.len() == 1 && batches.iter().any(&pred) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "alpha's held row never reached the expected state"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = self.tx.send(true);
        self.handle.take().unwrap().await.unwrap()
    }
}

/// C9a: a 2xx lands on the held row as accepted+hold with the
/// revoked-after-dispatch flag; beta delivers; nothing is re-sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c9_revoke_in_flight_success() {
    let mut fx = c9_begin(SinkMode::Ok, C9Reply::AfterRevoke).await;
    let stats = fx
        .finish(|b| b.auth_hold && b.outcome == Some(Outcome::Accepted))
        .await;
    assert_eq!(fx.sink.attempts("alpha").await, 1, "no resend");
    assert_eq!(fx.sink.ok("beta").await, 1, "beta progresses");
    assert_eq!(stats.retired, 1, "only beta retired");
    let batches = fx.app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].outcome, Some(Outcome::Accepted));
    assert!(batches[0].auth_hold);
    assert_eq!(
        batches[0].flags & FLAG_REVOKED_AFTER_DISPATCH,
        FLAG_REVOKED_AFTER_DISPATCH
    );
}

/// C9b: a terminal 4xx or partial reply lands on the held row as a quarantine
/// plus hold, with the revoked-after-dispatch flag; nothing is re-sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c9_revoke_in_flight_terminal() {
    for (mode, expect) in [
        (SinkMode::Serve400, Outcome::Rejected),
        (SinkMode::Partial(1), Outcome::Partial),
    ] {
        let mut fx = c9_begin(mode, C9Reply::AfterRevoke).await;
        let stats = fx
            .finish(|b| b.auth_hold && b.outcome == Some(expect))
            .await;
        assert_eq!(fx.sink.attempts("alpha").await, 1, "no resend");
        assert_eq!(fx.sink.ok("beta").await, 1, "beta progresses");
        assert_eq!(stats.retired, 1, "only beta retired");
        let batches = fx.app.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].outcome, Some(expect));
        assert!(batches[0].auth_hold);
        assert_eq!(
            batches[0].flags & FLAG_REVOKED_AFTER_DISPATCH,
            FLAG_REVOKED_AFTER_DISPATCH
        );
    }
}

/// C9c: a retryable 429 or 5xx lands on the held row. There is no terminal
/// outcome and no ambiguity flags, the row stays held and is never re-sent,
/// and beta keeps delivering (a single tenant's 5xx never becomes an outage).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c9_revoke_in_flight_retryable() {
    for mode in [SinkMode::Serve429, SinkMode::Serve503NoRetry] {
        let mut fx = c9_begin(mode, C9Reply::AfterRevoke).await;
        let stats = fx.finish(|b| b.auth_hold && b.outcome.is_none()).await;
        // A bounded window for any would-be redispatch: the held row must stay
        // unsent.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(fx.sink.attempts("alpha").await, 1, "held row never re-sent");
        assert_eq!(fx.sink.ok("beta").await, 1, "beta progresses");
        assert_eq!(stats.retired, 1, "only beta retired");
        let batches = fx.app.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches.len(), 1);
        assert!(batches[0].auth_hold);
        assert_eq!(batches[0].outcome, None);
    }
}

/// C9d: a lost reply (dropped connection) or a client timeout while revoked
/// lands as held + `AMBIGUOUS_ATTEMPT|POSSIBLY_IN_SINK` (exact flags 3), the
/// row is never re-sent, beta keeps delivering, and the exact flags survive a
/// real reopen (the G1 regression: the mark must not be lost when the tenant's
/// rows are all held mid-flight).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c9_revoke_in_flight_ambiguous_reopens_flags3() {
    for (mode, reply) in [
        (SinkMode::DropReply, C9Reply::AfterRevoke),
        // 600ms exceeds request_timeout (300ms): the consumer times out and
        // the 200 never arrives in time.
        (SinkMode::Ok, C9Reply::TooLate(Duration::from_millis(600))),
    ] {
        let mut fx = c9_begin(mode, reply).await;
        let stats = fx
            .finish(|b| {
                b.auth_hold
                    && b.outcome.is_none()
                    && b.flags & (FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK)
                        == FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK
            })
            .await;
        assert_eq!(fx.sink.attempts("alpha").await, 1, "no resend after revoke");
        assert_eq!(fx.sink.ok("beta").await, 1, "beta progresses");
        assert_eq!(stats.ambiguous, 1);
        assert_eq!(stats.retired, 1, "only beta retired");
        let batches = fx.app.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches.len(), 1);
        assert!(batches[0].auth_hold);
        assert_eq!(batches[0].outcome, None);
        assert_eq!(
            batches[0].flags,
            FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK,
            "exact held flags 3"
        );

        // Reopen: the durable mark and the hold survive, still exact flags 3.
        fx.serve.abort();
        let _ = fx.serve.await;
        drop(fx.app);
        let app2 = Arc::new(App::open(&fx.dir.0, Config::default()).unwrap());
        let reopened = app2.logs().read(0, usize::MAX).unwrap();
        assert_eq!(reopened.len(), 1);
        assert!(reopened[0].auth_hold);
        assert_eq!(reopened[0].outcome, None);
        assert_eq!(
            reopened[0].flags,
            FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK,
            "exact held flags 3 after reopen"
        );
    }
}

/// Finding 1 regression: a signal that enters `Probing` but dispatches nothing
/// (here: alpha's head is revoked-and-held between probes, so a half-open
/// probe has no eligible row) must not wedge in `Probing` forever. The same
/// consumer keeps probing on a backoff timer and recovers when a new tenant
/// appears — all without restart, without resending the held row, and without
/// a hot loop (alpha's request count stays at exactly its initial 503).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn probing_wedge_after_hold_recovers_without_restart() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    ingest_logs(port, &p.token, 1);
    let sink = spawn_routing_sink().await;
    sink.set_mode("alpha", SinkMode::Serve503NoRetry).await;
    // Delay alpha's 503 reply so the revoke deterministically lands after the
    // sink receives the request but before the 503 is processed and the
    // half-open probe fires — otherwise the probe can race the revoke and
    // re-send alpha. 100ms is well under request_timeout (300ms).
    sink.set_delay("alpha", Duration::from_millis(100)).await;
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));

    // Alpha's first (and only) delivery 503s → the signal enters Outage.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while sink.attempts("alpha").await < 1 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Revoke alpha between probes: its head becomes held, so every half-open
    // probe finds nothing to dispatch (the wedge shape). Let several backoff
    // windows elapse on empty probes before beta even exists.
    let owner = Key::from_token(&p.owner_token).unwrap();
    app.revoke_and_hold(&owner, &p.tenant, &p.credential_id)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Beta appears later; the same consumer must recover and deliver all three.
    let (beta_token, _) = provision_second_tenant(&app, &p.owner_token, "beta").await;
    ingest_logs(port, &beta_token, 3);

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    assert_eq!(stats.retired, 3, "beta's 3 rows delivered without restart");
    assert_eq!(sink.ok("beta").await, 3, "beta delivered exactly its rows");
    assert_eq!(sink.attempts("alpha").await, 1, "alpha never re-sent");
    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 1);
    assert!(batches[0].auth_hold, "alpha's row held, not lost");
    assert_eq!(batches[0].outcome, None);
}

/// Finding 1 + G1 on the probe path: alpha 503s into an outage, then its
/// half-open probe is ambiguous (dropped reply) while alpha is revoked. The
/// held row must carry exact flags 3 (never re-sent), and beta — ingested
/// after the revoke — must still be delivered, proving the ambiguous probe
/// path recovers rather than wedging.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn probe_ambiguous_revoke_flags3_beta_progress() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    ingest_logs(port, &p.token, 1);
    let sink = spawn_routing_sink().await;
    sink.set_mode("alpha", SinkMode::Serve503ThenDrop).await;
    // A delay keeps the ambiguous probe in flight long enough to revoke while
    // it is still active (and the 503 reply well under request_timeout).
    sink.set_delay("alpha", Duration::from_millis(150)).await;
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));

    // First delivery 503s → outage; then the half-open probe is dispatched.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while sink.attempts("alpha").await < 2 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Revoke while the probe is still in flight (its 150 ms reply window).
    let owner = Key::from_token(&p.owner_token).unwrap();
    app.revoke_and_hold(&owner, &p.tenant, &p.credential_id)
        .unwrap();

    // Beta appears later; must be delivered (no wedge on the ambiguous-probe
    // path).
    let (beta_token, _) = provision_second_tenant(&app, &p.owner_token, "beta").await;
    ingest_logs(port, &beta_token, 3);

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    assert_eq!(stats.retired, 3, "beta's 3 rows delivered without restart");
    assert_eq!(sink.ok("beta").await, 3, "beta delivered exactly its rows");
    // Delivery 503 + one probe, nothing after the revoke.
    assert_eq!(sink.attempts("alpha").await, 2, "alpha never re-sent");
    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 1);
    assert!(batches[0].auth_hold);
    assert_eq!(batches[0].outcome, None);
    assert_eq!(
        batches[0].flags,
        FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK,
        "exact held flags 3 on the ambiguous probe path"
    );
}

// ---------------------------------------------------------------------------
// S4d: two FIFO lanes per tenant (old rows <= live_floor, live rows above),
// weighted old,old,old,live selection, and re-flooring on outage recovery.
// ---------------------------------------------------------------------------

/// How D1 paces its live appends.
#[derive(Clone, Copy, Debug)]
enum D1Load {
    /// Append as soon as fewer than this many live rows are open in the log.
    /// The live queue, and so its wait, is then a fixed number of dispatches.
    Bounded(usize),
    /// Append and then sleep this long, whatever the consumer has settled. The
    /// live queue grows with the host's time per row, and so does the p95.
    OpenLoop(Duration),
}

const D1_BACKLOG: u64 = 1000;
const D1_LIVE: u64 = 100;
/// Failure deadline for the backlog ingest, and again for the measurement.
const D1_DEADLINE: Duration = Duration::from_secs(60);
/// Sleep between wake-ups of the D1 diagnostic heartbeat task.
const D1_HEARTBEAT: Duration = Duration::from_millis(10);
/// A delivery gap is "slow" when it is strictly longer than this.
const D1_SLOW_GAP: Duration = Duration::from_millis(50);
/// A WAL file is "high" when strictly larger than the writer's default
/// checkpoint trigger (`OpenOptions::default().wal_checkpoint_bytes`), which
/// `App` does not override.
const D1_WAL_HIGH: u64 = 8 * 1024 * 1024;

/// Await one D1 step, failing once `deadline` passes.
async fn d1_step<F: std::future::Future>(deadline: Instant, what: &str, step: F) -> F::Output {
    tokio::time::timeout_at(deadline.into(), step)
        .await
        .unwrap_or_else(|_| panic!("D1 deadline passed waiting for {what}"))
}

/// Whole-millisecond offset of `at` from `from`, saturating so a reordered
/// instant cannot panic the report.
fn d1_offset_ms(from: Instant, at: Instant) -> u128 {
    at.saturating_duration_since(from).as_millis()
}

/// Split a delivery gap `[from, next]` into `[settle at least, next at least,
/// unresolved]`. `last_open` is the start of the last read that still showed
/// the row open (a lower bound on its durable settle); `settled` is the end of
/// the first acknowledged read that no longer showed it (an upper bound). The
/// three parts always sum to `next - from`: a bound outside the gap clamps to
/// the gap, and everything the poller could not place becomes `unresolved`.
fn d1_split(
    from: Instant,
    next: Instant,
    last_open: Option<Instant>,
    settled: Option<Instant>,
) -> [Duration; 3] {
    let lo = last_open.map_or(from, |t| t.clamp(from, next));
    let hi = settled.map_or(next, |t| t.clamp(from, next)).max(lo);
    [lo - from, next - hi, hi - lo]
}

/// One WAL file-size sample per settle-poll, merged into agreeing intervals. A
/// sample is `Some(high)` only when the stat succeeded and the size is strictly
/// above `D1_WAL_HIGH`; a missing file and any other stat error are both
/// unknown (`None`), never "low" or zero bytes.
#[derive(Default)]
struct D1Wal {
    /// Time of the first sample attempt.
    first: Option<Instant>,
    /// Time and state of the most recent sample attempt.
    last: Option<(Instant, Option<bool>)>,
    /// Merged sample intervals: `Some(high)` when both ends agree, else `None`.
    runs: Vec<(Option<bool>, Instant, Instant)>,
    samples: usize,
    succeeded: usize,
    missing: usize,
    failed: usize,
    peak: u64,
    max_interval: Duration,
}

impl D1Wal {
    fn sample(&mut self, at: Instant, len: std::io::Result<u64>) {
        if self.first.is_none() {
            self.first = Some(at);
        }
        self.samples += 1;
        let state = match len {
            Ok(n) => {
                self.succeeded += 1;
                self.peak = self.peak.max(n);
                Some(n > D1_WAL_HIGH)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                self.missing += 1;
                None
            }
            Err(_) => {
                self.failed += 1;
                None
            }
        };
        if let Some((from, prev)) = self.last.replace((at, state)) {
            self.max_interval = self.max_interval.max(at.saturating_duration_since(from));
            let kind = if prev == state { state } else { None };
            match self.runs.last_mut() {
                Some((k, _, end)) if *k == kind => *end = at,
                _ => self.runs.push((kind, from, at)),
            }
        }
    }

    /// Time in `[from, to]` bracketed by two samples that both read `high`
    /// (or both read low, when `high` is false). A dip or rise between two
    /// agreeing samples is not excluded, only time between them.
    fn bracketed(&self, high: bool, from: Instant, to: Instant) -> Duration {
        self.runs
            .iter()
            .filter(|r| r.0 == Some(high))
            .map(|&(_, a, b)| b.min(to).saturating_duration_since(a.max(from)))
            .sum()
    }
}

#[test]
fn d1_split_accounts_for_every_gap() {
    let t = Instant::now() + Duration::from_millis(1000);
    let at = |n: i64| {
        if n < 0 {
            t - Duration::from_millis(-n as u64)
        } else {
            t + Duration::from_millis(n as u64)
        }
    };
    let parts = |lo: Option<i64>, hi: Option<i64>| {
        d1_split(t, at(100), lo.map(at), hi.map(at)).map(|d| d.as_millis())
    };
    // Slow settle, slow next, stalled poller, never seen open, never seen
    // settled, both missing, bounds outside the gap, and a reordered read.
    assert_eq!(parts(Some(90), Some(95)), [90, 5, 5]);
    assert_eq!(parts(Some(2), Some(7)), [2, 93, 5]);
    assert_eq!(parts(Some(2), Some(5000)), [2, 0, 98]);
    assert_eq!(parts(None, Some(7)), [0, 93, 7]);
    assert_eq!(parts(Some(2), None), [2, 0, 98]);
    assert_eq!(parts(None, None), [0, 0, 100]);
    assert_eq!(parts(Some(-5), Some(4)), [0, 96, 4]);
    assert_eq!(parts(Some(120), Some(125)), [100, 0, 0]);
    // The three parts always add up to the gap, in every case above.
    for (lo, hi) in [
        (Some(90), Some(95)),
        (Some(2), Some(7)),
        (Some(2), Some(5000)),
        (None, Some(7)),
        (Some(2), None),
        (None, None),
        (Some(-5), Some(4)),
        (Some(120), Some(125)),
    ] {
        let p = d1_split(t, at(100), lo.map(at), hi.map(at));
        assert_eq!(p[0] + p[1] + p[2], Duration::from_millis(100));
    }
}

#[test]
fn d1_wal_brackets_only_agreeing_samples() {
    let t = Instant::now();
    let at = |n: u64| t + Duration::from_millis(n);
    let mut w = D1Wal::default();
    // No samples yet: nothing is bracketed.
    assert_eq!(w.bracketed(true, t, at(99)), Duration::ZERO);
    for (n, len) in [
        (0, Ok(D1_WAL_HIGH)),
        (10, Ok(D1_WAL_HIGH)),
        (20, Ok(D1_WAL_HIGH + 1)),
        (30, Ok(D1_WAL_HIGH + 1)),
        (40, Ok(D1_WAL_HIGH + 9)),
        (50, Err(std::io::Error::from(std::io::ErrorKind::NotFound))),
        (
            60,
            Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
        ),
        (70, Ok(0)),
        (80, Ok(0)),
    ] {
        w.sample(at(n), len);
    }
    // Exactly 8 MiB is not high; only 20..40 is bracketed high, and only
    // 0..10 and 70..80 are bracketed low.
    assert_eq!(w.bracketed(true, t, at(80)), Duration::from_millis(20));
    assert_eq!(w.bracketed(false, t, at(80)), Duration::from_millis(20));
    // Overlap is clipped to the requested gap.
    assert_eq!(
        w.bracketed(true, at(25), at(500)),
        Duration::from_millis(15)
    );
    assert_eq!(
        (
            w.samples,
            w.succeeded,
            w.missing,
            w.failed,
            w.peak,
            w.max_interval
        ),
        (9, 7, 1, 1, D1_WAL_HIGH + 9, Duration::from_millis(10))
    );
    assert_eq!(w.runs.len(), 5);
}

/// An append interval `[start, end)` on the same monotonic clock as the
/// delivery gaps: `start` is just before the ingest, `end` just after the
/// acknowledged append.
type D1Append = (Instant, Instant);

/// True when append `[a, b)` strictly overlaps gap `[g, h)`: a positive-length
/// intersection. Touching boundaries (`a == h` or `b == g`) are not overlap.
fn d1_overlaps(a: Instant, b: Instant, g: Instant, h: Instant) -> bool {
    a < h && b > g
}

/// Total length of gap `[g, h)` covered by the union of the append intervals
/// (each clipped to the gap), so overlapping appends are counted once.
fn d1_covered(appends: &[D1Append], g: Instant, h: Instant) -> Duration {
    let mut ivs: Vec<(Instant, Instant)> = appends
        .iter()
        .filter(|&&(a, b)| d1_overlaps(a, b, g, h))
        .map(|&(a, b)| (a.max(g), b.min(h)))
        .collect();
    ivs.sort_unstable_by_key(|&(a, _)| a);
    let mut total = Duration::ZERO;
    let mut cur: Option<(Instant, Instant)> = None;
    for (a, b) in ivs {
        match cur {
            None => cur = Some((a, b)),
            Some((ca, cb)) => {
                if a <= cb {
                    cur = Some((ca, cb.max(b)));
                } else {
                    total += cb.saturating_duration_since(ca);
                    cur = Some((a, b));
                }
            }
        }
    }
    if let Some((ca, cb)) = cur {
        total += cb.saturating_duration_since(ca);
    }
    total
}

/// Aggregated append/gap overlap, computed once after the run. All durations
/// are append durations except `covered`, which is slow-gap time.
#[derive(Default)]
struct D1AppendOverlap {
    /// Appends that strictly overlap at least one slow gap.
    overlapping: usize,
    overlap_total: Duration,
    overlap_longest: Duration,
    /// The remaining appends (no overlap with any slow gap).
    remaining: usize,
    rest_total: Duration,
    rest_longest: Duration,
    /// Slow gaps with at least one overlapping append.
    gaps_overlapped: usize,
    /// Union of slow-gap time covered by appends.
    covered: Duration,
}

/// Aggregate append/gap overlap. Each append counts once even if it spans
/// several gaps; covered time is a union, so overlapping appends are never
/// counted twice. `gaps` are `(start, duration)`.
fn d1_append_overlap(appends: &[D1Append], gaps: &[(Instant, Duration)]) -> D1AppendOverlap {
    let overlaps_gap =
        |a: Instant, b: Instant, g: Instant, d: Duration| d1_overlaps(a, b, g, g + d);
    let mut out = D1AppendOverlap {
        remaining: appends.len(),
        ..Default::default()
    };
    for &(a, b) in appends {
        let dur = b.saturating_duration_since(a);
        if gaps.iter().any(|&(g, d)| overlaps_gap(a, b, g, d)) {
            out.overlapping += 1;
            out.overlap_total += dur;
            out.overlap_longest = out.overlap_longest.max(dur);
            out.remaining -= 1;
        } else {
            out.rest_total += dur;
            out.rest_longest = out.rest_longest.max(dur);
        }
    }
    for &(g, d) in gaps {
        if appends.iter().any(|&(a, b)| overlaps_gap(a, b, g, d)) {
            out.gaps_overlapped += 1;
        }
        out.covered += d1_covered(appends, g, g + d);
    }
    out
}

#[test]
fn d1_append_overlap_aggregates() {
    let t = Instant::now();
    let at = |n: u64| t + Duration::from_millis(n);
    let iv = |a: u64, b: u64| (at(a), at(b));
    let gap = |g: u64, h: u64| (at(g), Duration::from_millis(h - g));

    // Empty inputs: nothing overlaps, nothing covered.
    let o = d1_append_overlap(&[], &[]);
    assert_eq!(
        (o.overlapping, o.remaining, o.gaps_overlapped, o.covered),
        (0, 0, 0, Duration::ZERO)
    );

    // No overlap: append and gap far apart.
    let o = d1_append_overlap(&[iv(0, 10)], &[gap(100, 150)]);
    assert_eq!((o.overlapping, o.remaining, o.gaps_overlapped), (0, 1, 0));
    assert_eq!(o.covered, Duration::ZERO);

    // Touching boundary: append ends where the gap starts is not overlap.
    let o = d1_append_overlap(&[iv(0, 50)], &[gap(50, 100)]);
    assert_eq!((o.overlapping, o.remaining, o.gaps_overlapped), (0, 1, 0));
    assert_eq!(o.covered, Duration::ZERO);

    // One append across two gaps counts once, and covers both gaps.
    let o = d1_append_overlap(&[iv(0, 200)], &[gap(50, 100), gap(150, 180)]);
    assert_eq!(o.overlapping, 1);
    assert_eq!(o.remaining, 0);
    assert_eq!(o.gaps_overlapped, 2);
    assert_eq!(o.covered, Duration::from_millis(80));
    assert_eq!(o.overlap_total, Duration::from_millis(200));
    assert_eq!(o.overlap_longest, Duration::from_millis(200));
    assert_eq!(o.rest_total, Duration::ZERO);
    assert_eq!(o.rest_longest, Duration::ZERO);

    // Overlapping appends are not double counted in covered time: the single
    // gap [0,150) is fully covered by the union of [0,100) and [50,150).
    let o = d1_append_overlap(&[iv(0, 100), iv(50, 150)], &[gap(0, 150)]);
    assert_eq!(o.overlapping, 2);
    assert_eq!(o.gaps_overlapped, 1);
    assert_eq!(o.covered, Duration::from_millis(150));

    // An append that starts exactly where a gap ends does not overlap it.
    let o = d1_append_overlap(&[iv(100, 150)], &[gap(50, 100)]);
    assert_eq!((o.overlapping, o.remaining, o.gaps_overlapped), (0, 1, 0));
    assert_eq!(o.covered, Duration::ZERO);

    // Two separate appends inside one gap: covered time includes both.
    let o = d1_append_overlap(&[iv(10, 30), iv(60, 90)], &[gap(0, 100)]);
    assert_eq!(o.overlapping, 2);
    assert_eq!(o.gaps_overlapped, 1);
    assert_eq!(o.covered, Duration::from_millis(50));
    assert_eq!(o.overlap_total, Duration::from_millis(50));
    assert_eq!(o.overlap_longest, Duration::from_millis(30));
    assert_eq!(o.rest_total, Duration::ZERO);
    assert_eq!(o.rest_longest, Duration::ZERO);

    // Mixed appends pin the remaining-append and longest totals: only
    // [50,60) overlaps [50,100); [0,10) and [120,200) do not.
    let o = d1_append_overlap(&[iv(0, 10), iv(50, 60), iv(120, 200)], &[gap(50, 100)]);
    assert_eq!(o.overlapping, 1);
    assert_eq!(o.remaining, 2);
    assert_eq!(o.gaps_overlapped, 1);
    assert_eq!(o.covered, Duration::from_millis(10));
    assert_eq!(o.overlap_longest, Duration::from_millis(10));
    assert_eq!(o.rest_total, Duration::from_millis(90));
    assert_eq!(o.rest_longest, Duration::from_millis(80));

    // Partial coverage: an append covering only the tail of a gap.
    let o = d1_append_overlap(&[iv(80, 120)], &[gap(0, 100)]);
    assert_eq!(o.covered, Duration::from_millis(20));
}

/// D1: 1000-row backlog plus 100 live appends. The live lane keeps delivering
/// while the old lane drains its backlog, so live settle latency is bounded by
/// the live queue (not the 1000-old backlog) and, during contention, the old
/// lane takes a ~3/4 share of the dispatch bandwidth. Measured only, checked
/// against a stated experimental bound — no production claim.
///
/// At most 20 live rows are open at once, so the bound tests lane selection
/// rather than how far a slow host falls behind a fixed append rate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn d1_lanes_three_quarters_share_and_live_p95() {
    measure_d1(D1Load::Bounded(20)).await;
}

/// D1's original fixed-rate workload: the same rows and checks, with a 20 ms
/// sleep after each live append and no bound on the live queue. Its p95 depends
/// on host speed, so it is opt-in. A breached bound fails the run, after both
/// metrics are printed:
///
/// ```text
/// cargo test --locked -p observer-observe --test consumer -- \
///     --ignored --exact d1_open_loop_measurement --nocapture
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt-in measurement: live p95 depends on host speed"]
async fn d1_open_loop_measurement() {
    measure_d1(D1Load::OpenLoop(Duration::from_millis(20))).await;
}

async fn measure_d1(load: D1Load) {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    // Backlog -> old lane (floor = 1000).
    let token = p.token.clone();
    let backlog = tokio::task::spawn_blocking(move || ingest_logs(port, &token, D1_BACKLOG));
    d1_step(Instant::now() + D1_DEADLINE, "backlog ingest", backlog)
        .await
        .unwrap();

    let sink = spawn_routing_sink().await;
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let run_start = Instant::now();
    let deadline = run_start + D1_DEADLINE;
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));

    // Diagnostic only: the longest time between two real wake-ups, so lateness
    // from a paused process or a starved runtime is visible.
    let heartbeat_max_us = Arc::new(AtomicU64::new(0));
    let max_us = heartbeat_max_us.clone();
    let heartbeat = tokio::spawn(async move {
        let mut last = Instant::now();
        loop {
            tokio::time::sleep(D1_HEARTBEAT).await;
            let now = Instant::now();
            let gap = now.duration_since(last).as_micros() as u64;
            max_us.fetch_max(gap, Ordering::Relaxed);
            last = now;
        }
    });

    // Let the old lane establish a steady drain (and capture the floor) before
    // appending live rows.
    d1_step(deadline, "the old lane to start draining", async {
        while sink.ok("alpha").await < 20 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    // The open live rows, i.e. those not yet durably settled. Reads only the
    // live range so the old backlog does not hide them.
    let alpha_id = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap()
        .0;
    let log = app.logs().clone();
    let open_live = move || log.read_open(alpha_id, D1_BACKLOG as i64, 200, usize::MAX);

    // Durable-settle poller (N2): a row whose append was acknowledged before a
    // read, and which that read no longer finds open, has settled. The time
    // after the read is an upper bound on its durable settle time. The start of
    // the last read that still showed a row open is a lower bound on it. A
    // failed read shows nothing, so it moves neither bound and is only counted.
    let acked = Arc::new(AtomicU64::new(D1_BACKLOG));
    let wal_path = dir.0.join("logs.sqlite-wal");
    let (poller_open_live, poller_acked) = (open_live.clone(), acked.clone());
    let poller = tokio::spawn(async move {
        let mut settled: HashMap<u64, Instant> = HashMap::new();
        let mut peak_open = 0usize;
        let mut last_open: HashMap<u64, Instant> = HashMap::new();
        let mut failed_reads = 0usize;
        let mut wal = D1Wal::default();
        while settled.len() < D1_LIVE as usize {
            let acked = poller_acked.load(Ordering::SeqCst);
            let read_start = Instant::now();
            if let Ok(open) = poller_open_live() {
                let now = Instant::now();
                peak_open = peak_open.max(open.len());
                let open: HashSet<u64> = open.iter().map(|b| b.tenant_seq as u64).collect();
                for seq in (D1_BACKLOG + 1..=acked).filter(|s| !open.contains(s)) {
                    settled.entry(seq).or_insert(now);
                }
                last_open.extend(open.into_iter().map(|seq| (seq, read_start)));
            } else {
                failed_reads += 1;
            }
            // After the read result is handled and outside any reader's hold on
            // the WAL, sample its size once per poll.
            wal.sample(
                Instant::now(),
                std::fs::metadata(&wal_path).map(|m| m.len()),
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        (settled, peak_open, last_open, failed_reads, wal)
    });

    // Live appends while the old backlog is still draining. Both loads append
    // faster than the live lane drains, so both lanes stay ready for the whole
    // window. This is the only appender, so a bound checked here holds.
    let t_start = Instant::now();
    let mut ingest_times: Vec<(u64, Instant)> = Vec::new();
    // Preallocated to the workload's append count, so capturing each append's
    // (start, end) on the same clock as the gap times is bounded in memory.
    let mut append_ivs: Vec<D1Append> = Vec::with_capacity(D1_LIVE as usize);
    let mut append_time = Duration::ZERO;
    let mut append_max = Duration::ZERO;
    for seq in D1_BACKLOG + 1..=D1_BACKLOG + D1_LIVE {
        if let D1Load::Bounded(max_open) = load {
            d1_step(deadline, "room in the live queue", async {
                while !open_live().is_ok_and(|open| open.len() < max_open) {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await;
        }
        let token = p.token.clone();
        let t = Instant::now();
        let append = tokio::task::spawn_blocking(move || ingest_one(port, &token, seq));
        d1_step(deadline, "a live append", append).await.unwrap();
        let took = t.elapsed();
        append_time += took;
        append_max = append_max.max(took);
        acked.store(seq, Ordering::SeqCst);
        ingest_times.push((seq, t));
        append_ivs.push((t, t + took));
        if let D1Load::OpenLoop(pace) = load {
            tokio::time::sleep(pace).await;
        }
    }
    let t_end = Instant::now();

    // Drain everything, then shut down.
    d1_step(deadline, "every row to drain", async {
        while !drained(app.logs().as_ref()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let drain_time = run_start.elapsed();
    let heartbeat_gap = Duration::from_micros(heartbeat_max_us.load(Ordering::Relaxed));
    heartbeat.abort();
    let _ = tx.send(true);
    let stats = d1_step(deadline, "the consumer to stop", handle)
        .await
        .unwrap();

    // Diagnostics, printed before any assertion on the result. A delivery is
    // the sink's first 200 for a row; the gap's offset is where it began.
    let delivered: Vec<(u64, Instant)> = sink.delivered_times().await;
    let mut by_time = delivered;
    by_time.sort_unstable_by_key(|&(_, t)| t);
    let delivery_gap = by_time
        .windows(2)
        .map(|w| (w[1].1.duration_since(w[0].1), w[0].1))
        .max_by_key(|(gap, _)| *gap)
        .map_or_else(
            || "n/a".to_string(),
            |(gap, from)| {
                let at = from.duration_since(run_start);
                format!("{} ms at +{} ms", gap.as_millis(), at.as_millis())
            },
        );
    eprintln!(
        "D1 diagnostics: heartbeat max gap={} ms, live append mean={:.1} ms max={} ms, \
         longest delivery gap={delivery_gap}, log_errors={}",
        heartbeat_gap.as_millis(),
        append_time.as_secs_f64() * 1000.0 / D1_LIVE as f64,
        append_max.as_millis(),
        stats.log_errors,
    );
    let (settled, peak_open, last_open, failed_reads, wal) =
        d1_step(deadline, "the settle poller", poller)
            .await
            .unwrap();

    // Four diagnostic lines, before the first assertion. None of them states
    // a verdict or a cause; the consumer has stopped, so the failure counters
    // are whole-run counts.
    let gaps: Vec<(Instant, Duration)> = by_time
        .windows(2)
        .map(|w| (w[0].1, w[1].1.saturating_duration_since(w[0].1)))
        .collect();

    // Line 1: delivery gaps strictly over D1_SLOW_GAP, whole run and window.
    let slow: Vec<(Instant, Duration)> = gaps
        .iter()
        .copied()
        .filter(|(_, d)| *d > D1_SLOW_GAP)
        .collect();
    let slow_total: Duration = slow.iter().map(|(_, d)| *d).sum();
    let in_window: Vec<(Instant, Duration)> = gaps
        .iter()
        .copied()
        .filter(|(start, _)| *start >= t_start && *start <= t_end)
        .collect();
    let window_slow_count = in_window.iter().filter(|(_, d)| *d > D1_SLOW_GAP).count();
    let window_slow_total: Duration = in_window
        .iter()
        .filter(|(_, d)| *d > D1_SLOW_GAP)
        .map(|(_, d)| *d)
        .sum();
    let window_all_total: Duration = in_window.iter().map(|(_, d)| *d).sum();
    let first_at = slow.first().map_or_else(
        || "n/a".to_string(),
        |(start, _)| format!("+{} ms", d1_offset_ms(run_start, *start)),
    );
    let last_at = slow.last().map_or_else(
        || "n/a".to_string(),
        |(start, _)| format!("+{} ms", d1_offset_ms(run_start, *start)),
    );
    eprintln!(
        "D1 delivery gaps > {} ms: {} totalling {} ms, first at {first_at}, last at {last_at}; \
         append window +{}..+{} ms: {} totalling {} ms, all gaps there {} ms",
        D1_SLOW_GAP.as_millis(),
        slow.len(),
        slow_total.as_millis(),
        d1_offset_ms(run_start, t_start),
        d1_offset_ms(run_start, t_end),
        window_slow_count,
        window_slow_total.as_millis(),
        window_all_total.as_millis(),
    );

    // Line 2: split each live-row delivery gap that starts in the window.
    let mut rows = 0usize;
    let mut settle_total = Duration::ZERO;
    let mut next_total = Duration::ZERO;
    let mut unresolved_total = Duration::ZERO;
    let mut slow_rows = 0usize;
    let mut slow_settle = Duration::ZERO;
    let mut slow_next = Duration::ZERO;
    let mut slow_unresolved = Duration::ZERO;
    let mut not_seen_settled = 0usize;
    let mut reordered = 0usize;
    for w in by_time.windows(2) {
        let (seq, d) = w[0];
        let n = w[1].1;
        if seq <= D1_BACKLOG || d < t_start || d > t_end {
            continue;
        }
        let [s, nx, u] = d1_split(
            d,
            n,
            last_open.get(&seq).copied(),
            settled.get(&seq).copied(),
        );
        rows += 1;
        settle_total += s;
        next_total += nx;
        unresolved_total += u;
        if n.saturating_duration_since(d) > D1_SLOW_GAP {
            slow_rows += 1;
            slow_settle += s;
            slow_next += nx;
            slow_unresolved += u;
        }
        if !settled.contains_key(&seq) {
            not_seen_settled += 1;
        }
        if last_open.get(&seq).is_some_and(|t| *t > n) {
            reordered += 1;
        }
    }
    eprintln!(
        "D1 live-row gaps in the window, settle>=/next>=/unresolved ms: {rows} rows \
         {}/{}/{}, over {} ms {slow_rows} rows {}/{}/{}; not seen settled={not_seen_settled} \
         reordered={reordered} ambiguous={} retryable={} settle_retries={}",
        settle_total.as_millis(),
        next_total.as_millis(),
        unresolved_total.as_millis(),
        D1_SLOW_GAP.as_millis(),
        slow_settle.as_millis(),
        slow_next.as_millis(),
        slow_unresolved.as_millis(),
        stats.ambiguous,
        stats.retryable,
        stats.settle_retries,
    );

    // Line 3: WAL size samples, merged into agreeing intervals. "No sample
    // succeeded" means no sizes or times can be claimed.
    let wal_span = match (wal.first, wal.last.map(|(t, _)| t)) {
        (Some(f), Some(l)) => Some((f, l)),
        _ => None,
    };
    let wal_high = wal_span.map_or(Duration::ZERO, |(f, l)| wal.bracketed(true, f, l));
    let wal_low = wal_span.map_or(Duration::ZERO, |(f, l)| wal.bracketed(false, f, l));
    let wal_unknown = wal_span.map_or(Duration::ZERO, |(f, l)| {
        l.saturating_duration_since(f)
            .saturating_sub(wal_high)
            .saturating_sub(wal_low)
    });
    let (mut during_high, mut during_low, mut during_unknown) =
        (Duration::ZERO, Duration::ZERO, Duration::ZERO);
    for &(start, gap) in &slow {
        let end = start + gap;
        let h = wal.bracketed(true, start, end);
        let lw = wal.bracketed(false, start, end);
        during_high += h;
        during_low += lw;
        during_unknown += gap.saturating_sub(h).saturating_sub(lw);
    }
    match wal_span.filter(|_| wal.succeeded > 0) {
        Some((f, l)) => eprintln!(
            "D1 WAL file > {} MiB: high/low/unknown {}/{}/{} ms over +{}..+{} ms, \
             peak {:.1} MiB, {} samples, max interval {} ms, missing={} failed={}; \
             during gaps > {} ms {}/{}/{} ms",
            D1_WAL_HIGH / (1024 * 1024),
            wal_high.as_millis(),
            wal_low.as_millis(),
            wal_unknown.as_millis(),
            d1_offset_ms(run_start, f),
            d1_offset_ms(run_start, l),
            wal.peak as f64 / (1024.0 * 1024.0),
            wal.samples,
            wal.max_interval.as_millis(),
            wal.missing,
            wal.failed,
            D1_SLOW_GAP.as_millis(),
            during_high.as_millis(),
            during_low.as_millis(),
            during_unknown.as_millis(),
        ),
        None => eprintln!(
            "D1 WAL file > {} MiB: high/low/unknown n/a, over n/a, peak n/a, {} samples, \
             max interval n/a, missing={} failed={}; during gaps > {} ms n/a",
            D1_WAL_HIGH / (1024 * 1024),
            wal.samples,
            wal.missing,
            wal.failed,
            D1_SLOW_GAP.as_millis(),
        ),
    }

    // Line 4: append overlap with slow delivery gaps. Printed only — nothing
    // asserts on these values. A longer append is more likely to overlap a
    // gap, so any difference is correlation, not cause.
    let overlap = d1_append_overlap(&append_ivs, &slow);
    let overlap_mean = if overlap.overlapping == 0 {
        "n/a".to_string()
    } else {
        format!(
            "{:.1}",
            overlap.overlap_total.as_secs_f64() * 1000.0 / overlap.overlapping as f64
        )
    };
    let rest_mean = if overlap.remaining == 0 {
        "n/a".to_string()
    } else {
        format!(
            "{:.1}",
            overlap.rest_total.as_secs_f64() * 1000.0 / overlap.remaining as f64
        )
    };
    eprintln!(
        "D1 append overlap with delivery gaps > {} ms: {}/{} appends total {} ms mean \
         {} ms longest {} ms; the rest {}/{} total {} ms mean {} ms longest {} ms; \
         {}/{} gaps overlapped; gap time covered {} of {} ms",
        D1_SLOW_GAP.as_millis(),
        overlap.overlapping,
        append_ivs.len(),
        overlap.overlap_total.as_millis(),
        overlap_mean,
        overlap.overlap_longest.as_millis(),
        overlap.remaining,
        append_ivs.len(),
        overlap.rest_total.as_millis(),
        rest_mean,
        overlap.rest_longest.as_millis(),
        overlap.gaps_overlapped,
        slow.len(),
        overlap.covered.as_millis(),
        slow_total.as_millis(),
    );

    assert_eq!(stats.retired, D1_BACKLOG + D1_LIVE, "every row settled");

    // Durable settle latency (N2) of every live row, from just before its
    // ingest to the poller-observed upper bound on its settle.
    let mut latencies: Vec<u128> = ingest_times
        .iter()
        .map(|(seq, t)| settled[seq].duration_since(*t).as_millis())
        .collect();
    latencies.sort_unstable();
    let p95 = latencies[latencies.len() * 95 / 100];

    // Diagnostic only: the lower bound over the same rows, truncated to whole
    // milliseconds. A row no read showed open counts as zero.
    let never_seen_open = ingest_times
        .iter()
        .filter(|(seq, _)| !last_open.contains_key(seq))
        .count();
    let mut lower_bounds: Vec<u128> = ingest_times
        .iter()
        .map(|(seq, t)| {
            last_open
                .get(seq)
                .map_or(0, |read| read.saturating_duration_since(*t).as_millis())
        })
        .collect();
    lower_bounds.sort_unstable();
    let p95_lower = lower_bounds[lower_bounds.len() * 95 / 100];

    // 3/4 share during contention: old-lane rows (seq <= 1000) vs live-lane
    // rows (seq > 1000) delivered within the append window.
    let mut old = 0usize;
    let mut live = 0usize;
    for seq in 1..=D1_BACKLOG + D1_LIVE {
        if sink
            .delivered_time(seq)
            .await
            .is_some_and(|t| t >= t_start && t <= t_end)
        {
            if seq <= D1_BACKLOG {
                old += 1;
            } else {
                live += 1;
            }
        }
    }
    let old_share = old as f64 / (old + live) as f64;

    // Print both metrics before checking either, so one failure cannot hide
    // the other.
    eprintln!(
        "D1 workload: {load:?}, backlog={D1_BACKLOG} live={D1_LIVE}, peak open live rows={peak_open}"
    );
    eprintln!(
        "D1 live durable settle p95 = {p95} ms (n={}, p50={} ms, max={} ms, bound < 5000 ms)",
        latencies.len(),
        latencies[latencies.len() / 2],
        latencies[latencies.len() - 1],
    );
    eprintln!(
        "D1 live durable settle p95 lower bound = {p95_lower} ms (n={}, \
         never seen open={never_seen_open}), failed settle poll reads={failed_reads}",
        lower_bounds.len(),
    );
    eprintln!("D1 share: old={old} live={live} old_share={old_share:.3} (contention window)");
    eprintln!(
        "D1 timing: window={} ms, drain={} ms ({:.1} ms/row), mean append={:.1} ms",
        t_end.duration_since(t_start).as_millis(),
        drain_time.as_millis(),
        drain_time.as_secs_f64() * 1000.0 / stats.retired as f64,
        append_time.as_secs_f64() * 1000.0 / D1_LIVE as f64,
    );

    if let D1Load::Bounded(max_open) = load {
        assert!(
            peak_open <= max_open,
            "{peak_open} open live rows exceed the workload's bound of {max_open}"
        );
    }
    // Stated experimental bound: live durable-settle p95 is bounded by the
    // live-lane queue (its 1/4 share), not by the 1000-row old backlog, which a
    // strict-FIFO consumer would drain first. Measured only — no production
    // claim.
    assert!(
        p95 < 5000,
        "live p95 {p95} ms exceeds the stated experimental bound of 5000 ms"
    );
    assert!(old >= 40, "old lane made progress during contention: {old}");
    assert!(
        live >= 12,
        "live lane got a share during contention: {live}"
    );
    assert!(
        (0.70..=0.80).contains(&old_share),
        "old lane ~3/4 share during contention, got {old_share:.3} (old={old} live={live})"
    );
}

/// D2: a genuine intra-tenant sparse state (a stuck old head, a retired live
/// row below it, an open live row above it) survives a SIGKILL mid-drain and
/// reopens through the real `App` (r2 through the consumer), with the retained
/// rows reconciled by stable identity and no loss or duplicate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn d2_intra_tenant_sparse_sigkill_reopens_and_reconciles() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let sink = spawn_routing_sink().await;
    // seq 1 (the old head) 503s forever; seq 3 drops its reply (ambiguous);
    // seq 2 delivers. A short delay keeps seq 1's first reply in flight long
    // enough to ingest the live rows after the floor (=1) is captured.
    sink.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
    sink.set_batch_mode(3, SinkMode::DropReply).await;
    sink.set_delay("alpha", Duration::from_millis(100)).await;

    let port = free_port();
    let mut child = KillChild(
        std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"))
            .arg("serve")
            .arg(&dir.0)
            .env("OBSERVE_LISTEN", format!("127.0.0.1:{port}"))
            .env(
                "OBSERVE_SINK_LOGS",
                format!("http://127.0.0.1:{}/v1/logs", sink.port),
            )
            .env("OBSERVE_STAMP_IDENTITY", "1")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    );
    wait_connect(port);

    // Ingest the old head, wait for it to be dispatched (floor captured), then
    // ingest the two live rows while that first reply is still delayed.
    ingest_one(port, &p.token, 1);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while sink.attempted_seqs().await.iter().all(|&s| s != 1)
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        sink.attempted_seqs().await.contains(&1),
        "old head dispatched"
    );
    ingest_one(port, &p.token, 2);
    ingest_one(port, &p.token, 3);

    // seq 3 is only dispatched after seq 2 settled (same live lane, FIFO), so
    // once seq 3 is received the state is: seq 1 open (503), seq 2 retired,
    // seq 3 open — sparse. Kill in that state.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while sink.attempted_seqs().await.iter().all(|&s| s != 3)
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        sink.attempted_seqs().await.contains(&3),
        "live seq 3 dispatched"
    );
    assert!(
        sink.delivered_seqs().await.contains(&2),
        "live seq 2 delivered"
    );
    child.kill();

    // Reopen through the real App: the sparse state must be accepted (v3
    // conservation), not refused as a gap.
    let app = Arc::new(App::open(&dir.0, Config::default()).expect("reopen sparse state"));
    let (tenant_id, _) = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap();
    let stats = app.logs().tenant_stats(tenant_id).unwrap();
    assert_eq!(stats.tenant_seq, 3, "high water preserved");
    assert_eq!(stats.retired, 1, "exactly seq 2 retired before the kill");
    let open = app.logs().read_open(tenant_id, 0, 100, usize::MAX).unwrap();
    let seqs: Vec<i64> = open.iter().map(|b| b.tenant_seq).collect();
    assert_eq!(seqs, vec![1, 3], "genuine sparse pending rows 1 and 3");

    // Re-drain on a healthy sink: seq 1 and seq 3 deliver (seq 2 already
    // retired), so every row is delivered exactly once — no loss, no duplicate.
    let fresh = spawn_routing_sink().await;
    let url = format!("http://127.0.0.1:{}/v1/logs", fresh.port);
    let stats2 = run_to_drain_s4c(&app, url, s4c_cfg(4)).await;
    assert_eq!(stats2.retired, 2, "seq 1 and seq 3 retired after reopen");
    let fresh_delivered = fresh.delivered_seqs().await;
    assert_eq!(
        fresh_delivered,
        vec![1, 3],
        "only the open rows re-delivered"
    );
    assert_eq!(
        sink.delivered_seqs().await,
        vec![2],
        "seq 2 delivered once, pre-kill"
    );
    assert!(drained(app.logs().as_ref()));
}

/// D3: poison requires actual same-tenant, other-batch full success between
/// failures. Case 1: a per-batch 503 on the old head while the same tenant's
/// live lane succeeds -> `retry_exhausted` after the budget (live-lane success
/// is the same-tenant evidence). Case 2: a tenant-wide 503 -> never quarantined
/// (no same-tenant evidence exists).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn d3_poison_needs_same_tenant_evidence() {
    // Case 1: batch-specific 503 on the old head, live lane succeeds.
    {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let (port, app) = spawn(&dir.0, Config::default()).await;
        let sink = spawn_routing_sink().await;
        sink.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
        sink.set_delay("alpha", Duration::from_millis(100)).await;
        let mut cfg = s4c_cfg(4);
        cfg.max_poison_attempts = 2;
        ingest_one(port, &p.token, 1);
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
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while sink.attempted_seqs().await.iter().all(|&s| s != 1)
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Live lane rows, ingested after the floor (=1) was captured. Four rows
        // so the live lane stays open through the old head's final poison
        // accrual: the exhaust must happen while a same-tenant live row is
        // still pending (two active lanes), never after the live lane has
        // drained (which would be an outage, not batch poison — S4d B1).
        ingest_one(port, &p.token, 2);
        ingest_one(port, &p.token, 3);
        ingest_one(port, &p.token, 4);
        ingest_one(port, &p.token, 5);

        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !settled(app.logs().as_ref()) && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = tx.send(true);
        let stats = handle.await.unwrap();

        let batches = app.logs().read(0, usize::MAX).unwrap();
        let old_head = batches
            .iter()
            .find(|b| b.tenant_seq == 1)
            .expect("old head retained as a quarantine");
        assert_eq!(
            old_head.outcome,
            Some(Outcome::RetryExhausted),
            "old head exhausted via same-tenant (live-lane) evidence"
        );
        assert_eq!(stats.quarantined, 1, "only the old head quarantined");
        assert_eq!(stats.retired, 4, "the four live-lane rows delivered");
        assert_eq!(
            sink.delivered_seqs().await,
            vec![2, 3, 4, 5],
            "live lane delivered"
        );
    }

    // Case 2: tenant-wide 503 -> no same-tenant success, never quarantined.
    {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let (port, app) = spawn(&dir.0, Config::default()).await;
        ingest_logs(port, &p.token, 3);
        let sink = spawn_routing_sink().await;
        sink.set_mode("alpha", SinkMode::Serve503NoRetry).await;
        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(consumer::run(
            Signal::Logs,
            app.logs().clone(),
            app.authority().clone(),
            url,
            s4c_cfg(4),
            rx,
        ));
        tokio::time::sleep(Duration::from_millis(500)).await;
        let _ = tx.send(true);
        let stats = handle.await.unwrap();
        assert_eq!(stats.quarantined, 0, "a tenant-wide 503 never quarantines");
        let batches = app.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches.len(), 3, "all rows retained");
        assert!(batches.iter().all(|b| b.outcome.is_none()));
    }
}

/// D4: the lane boundary is re-floored on outage recovery — rows ingested
/// during the outage become old (backlog) and only post-recovery rows are live.
/// After recovery the old head (seq 1) stays stuck, so its old-lane successors
/// (seq 2,3) stay blocked while the post-recovery live row (seq 4) proceeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn d4_refloor_on_recovery() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let (beta_token, beta_cred) = provision_second_tenant(&app, &p.owner_token, "beta").await;
    let (beta_id, _) = app.authority().resolve("beta", &beta_cred).unwrap();
    let sink = spawn_routing_sink().await;
    // Both old heads 503 -> store-wide outage (two distinct tenants failed).
    sink.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
    sink.set_batch_mode(1001, SinkMode::Serve503NoRetry).await;
    ingest_one(port, &p.token, 1);
    ingest_one(port, &beta_token, 1001);

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));

    // Both tenants fail -> outage. Wait until both old heads have been
    // attempted (the outage is entered only after two distinct tenants failed).
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let attempted = sink.attempted_seqs().await;
        if attempted.contains(&1) && attempted.contains(&1001) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "both tenants did not fail within the deadline"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Rows piled up during the outage (alpha seq 2,3).
    ingest_one(port, &p.token, 2);
    ingest_one(port, &p.token, 3);

    // Recover: beta's head succeeds (the probe), which re-floors alpha to seq 3.
    sink.clear_batch_mode(1001).await;
    // Durable synchronization (N1): `refloor` runs inside the same `handle_result`
    // call, BEFORE the probe's settle retires beta's row. So waiting until beta's
    // row is retired guarantees alpha's floor has already been re-set to its
    // current high-water mark (seq 3) — no sleep and no ingest-before-refloor
    // race. Only then ingest the post-recovery live row.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while app
        .logs()
        .tenant_stats(beta_id)
        .map(|s| s.retired)
        .unwrap_or(0)
        < 1
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        app.logs().tenant_stats(beta_id).unwrap().retired >= 1,
        "beta recovered and retired"
    );
    ingest_one(port, &p.token, 4);

    // The post-recovery live row (seq 4) delivers; the outage rows (seq 2,3)
    // are old, stuck behind the still-503 old head (seq 1).
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !sink.delivered_seqs().await.contains(&4) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let _stats = handle.await.unwrap();

    assert!(
        sink.delivered_seqs().await.contains(&1001),
        "beta recovered"
    );
    assert!(
        sink.delivered_seqs().await.contains(&4),
        "post-recovery row is live"
    );
    assert!(
        !sink.attempted_seqs().await.contains(&2),
        "outage row seq 2 stayed old (blocked behind the stuck old head)"
    );
    assert!(
        !sink.attempted_seqs().await.contains(&3),
        "outage row seq 3 stayed old (blocked behind the stuck old head)"
    );
}

/// B1 (single-tenant outage after success): a lone tenant that has already
/// succeeded must still enter an outage and re-floor when the store then goes
/// down — never treat the failure as batch poison on stale success evidence.
/// Observable: with re-flooring, rows piled up during the outage become old
/// (backlog) and a post-recovery marker row is delivered by the live lane after
/// a handful of old rows; under the stale-evidence revert everything stays live
/// and the marker is delivered last.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s4d_single_tenant_outage_after_success_refloors() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let alpha_id = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap()
        .0;
    let sink = spawn_routing_sink().await;

    // Prior success: seq 1 (the old head; floor captured at consumer start).
    ingest_one(port, &p.token, 1);
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while app
        .logs()
        .tenant_stats(alpha_id)
        .map(|s| s.retired)
        .unwrap_or(0)
        < 1
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        app.logs().tenant_stats(alpha_id).unwrap().retired >= 1,
        "prior success retired"
    );

    // Full outage: 20 live rows, all 503.
    sink.set_mode("alpha", SinkMode::Serve503NoRetry).await;
    for seq in 2..=21u64 {
        ingest_one(port, &p.token, seq);
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while sink.attempted_seqs().await.iter().all(|&s| s != 2)
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Recover. The probe succeeds and re-floors; wait for seq 2 to settle
    // durably (retire), which happens strictly after the re-floor.
    sink.set_mode("alpha", SinkMode::Ok).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while app
        .logs()
        .tenant_stats(alpha_id)
        .map(|s| s.retired)
        .unwrap_or(0)
        < 2
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        app.logs().tenant_stats(alpha_id).unwrap().retired >= 2,
        "probe row settled durably"
    );

    // Post-recovery marker (live after the re-floor).
    ingest_one(port, &p.token, 22);

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let _stats = handle.await.unwrap();
    assert!(drained(app.logs().as_ref()), "drained");

    let marker = sink.delivered_time(22).await.expect("marker delivered");
    let mut before = 0usize;
    for s in 2..=21u64 {
        if sink.delivered_time(s).await.is_some_and(|t| t < marker) {
            before += 1;
        }
    }
    eprintln!("B1 (after success) marker rank: {before} outage rows before marker");
    assert!(
        before < 10,
        "marker should arrive early via the live lane (re-floor), not last (got {before}/20)"
    );
}

/// B1 (single tenant, both lanes open): with no prior success and open work in
/// both lanes, the lone tenant enters an outage only after BOTH lanes fail
/// freshly (no intervening success), then re-floors. Same marker-rank signal:
/// with the fix the outage re-floors and the marker is delivered early; under
/// the stale-evidence revert the tenant stays tenant-scoped and the marker is
/// delivered last.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s4d_single_tenant_both_lanes_open_refloors() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let alpha_id = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap()
        .0;
    let sink = spawn_routing_sink().await;
    // Both lanes 503, with a delay so the live row is ingested while the old
    // head's first reply is still in flight (both lanes open at the failure).
    sink.set_mode("alpha", SinkMode::Serve503NoRetry).await;
    sink.set_delay("alpha", Duration::from_millis(100)).await;

    ingest_one(port, &p.token, 1);
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));
    // Ingest the live row while the old head's reply is delayed, so both lanes
    // hold open work when the old head's 503 lands.
    ingest_one(port, &p.token, 2);

    // Outage once both lanes have failed freshly. Then pile up more rows.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while sink.attempted_seqs().await.iter().all(|&s| s != 2)
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    for seq in 3..=20u64 {
        ingest_one(port, &p.token, seq);
    }

    // Recover; the probe (the old head) succeeds and re-floors. Wait for it to
    // retire durably (strictly after the re-floor).
    sink.set_mode("alpha", SinkMode::Ok).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while app
        .logs()
        .tenant_stats(alpha_id)
        .map(|s| s.retired)
        .unwrap_or(0)
        < 1
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        app.logs().tenant_stats(alpha_id).unwrap().retired >= 1,
        "probe row settled durably"
    );

    // Post-recovery marker (live after the re-floor).
    ingest_one(port, &p.token, 21);

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let _stats = handle.await.unwrap();
    assert!(drained(app.logs().as_ref()), "drained");

    let marker = sink.delivered_time(21).await.expect("marker delivered");
    let mut before = 0usize;
    for s in 2..=20u64 {
        if sink.delivered_time(s).await.is_some_and(|t| t < marker) {
            before += 1;
        }
    }
    eprintln!("B1 (both lanes) marker rank: {before} outage rows before marker");
    assert!(
        before < 10,
        "marker should arrive early via the live lane (re-floor), not last (got {before}/19)"
    );
}

// ---------------------------------------------------------------------------
// S1: deferred re-floor gate (E1-E7) — event-driven integration tests.
// ---------------------------------------------------------------------------

/// Poison-focused config: short backoffs, 4 in flight, poison budget 2.
fn s1_cfg() -> ConsumerConfig {
    let mut c = s4c_cfg(4);
    c.max_poison_attempts = 2;
    c
}

/// Wait (event-driven, no sleep race) until `seq` has a 200 recorded.
async fn wait_delivered(sink: &RoutingSink, seq: u64, secs: u64) {
    let deadline = std::time::Instant::now() + Duration::from_secs(secs);
    while !sink.delivered_seqs().await.contains(&seq) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        sink.delivered_seqs().await.contains(&seq),
        "seq {seq} not delivered within {secs}s"
    );
}

/// Wait (event-driven) until `seq` has been attempted.
async fn wait_attempted(sink: &RoutingSink, seq: u64, secs: u64) {
    let deadline = std::time::Instant::now() + Duration::from_secs(secs);
    while sink.attempted_seqs().await.iter().all(|&s| s != seq)
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        sink.attempted_seqs().await.contains(&seq),
        "seq {seq} not attempted within {secs}s"
    );
}

/// T1: D3 case 1 with no sink delay (the exact stranding shape). seq 1 is a
/// batch-specific 503 forever; four live rows arrive during the single-lane
/// outage and must all deliver (4/4), while seq 1 is quarantined as
/// `retry_exhausted` via same-tenant live-lane evidence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1_d3_no_delay_burst() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_routing_sink().await;
    sink.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
    sink.hold_reply(2).await;
    ingest_one(port, &p.token, 1);

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s1_cfg(),
        rx,
    ));
    wait_attempted(&sink, 1, 10).await;
    // Live rows arrive during the single-lane outage.
    for seq in 2..=5u64 {
        ingest_one(port, &p.token, seq);
    }
    // The live probe (seq 2) recovers the outage through the other lane; hold
    // its reply so the capture sees seq 2..5 committed.
    wait_attempted(&sink, 2, 10).await;
    sink.release(2).await;

    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while !settled(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    let batches = app.logs().read(0, usize::MAX).unwrap();
    let old_head = batches.iter().find(|b| b.tenant_seq == 1).unwrap();
    assert_eq!(
        old_head.outcome,
        Some(Outcome::RetryExhausted),
        "old head exhausted via same-tenant (live-lane) evidence"
    );
    assert_eq!(stats.quarantined, 1, "only the old head quarantined");
    assert_eq!(stats.retired, 4, "the four live-lane rows delivered (4/4)");
    assert_eq!(sink.delivered_seqs().await, vec![2, 3, 4, 5]);
}

/// T2: sparse pairs (16/16). Eight pairs of live rows are ingested, each pair
/// only after the previous pair delivered. Every live row delivers exactly
/// once; the poison head is quarantined at most once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1_sparse_pairs_all_deliver() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_routing_sink().await;
    sink.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
    ingest_one(port, &p.token, 1);

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));
    wait_attempted(&sink, 1, 10).await;

    for pair in 0..8u64 {
        let a = 2 + 2 * pair;
        let b = 3 + 2 * pair;
        ingest_one(port, &p.token, a);
        ingest_one(port, &p.token, b);
        wait_delivered(&sink, a, 15).await;
        wait_delivered(&sink, b, 15).await;
    }

    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    assert_eq!(
        sink.delivered_seqs().await,
        (2..=17u64).collect::<Vec<_>>(),
        "all 16 live rows delivered (16/16)"
    );
    for s in 2..=17u64 {
        assert_eq!(sink.delivered_count(s).await, 1, "seq {s} delivered once");
    }
    assert!(
        stats.quarantined <= 1,
        "poison head quarantined at most once"
    );
    let head = app
        .logs()
        .read(0, usize::MAX)
        .unwrap()
        .into_iter()
        .find(|b| b.tenant_seq == 1)
        .unwrap();
    assert!(
        head.outcome.is_none() || head.outcome == Some(Outcome::RetryExhausted),
        "head outcome in {{None, RetryExhausted}}"
    );
}

/// T3: single-lane poison, one live row at a time (8/8). Each live row is
/// ingested only after the previous one delivered, so every head failure lands
/// in a fresh single-lane outage — the head is never quarantined (quarantined
/// = 0, outcome None) and all 8 live rows deliver exactly once. This pins the
/// conservative §5 behaviour.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1_single_lane_poison_one_at_a_time() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_routing_sink().await;
    sink.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
    ingest_one(port, &p.token, 1);

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));
    wait_attempted(&sink, 1, 10).await;

    for seq in 2..=9u64 {
        ingest_one(port, &p.token, seq);
        wait_delivered(&sink, seq, 15).await;
    }

    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    assert_eq!(
        sink.delivered_seqs().await,
        (2..=9u64).collect::<Vec<_>>(),
        "all 8 live rows delivered (8/8)"
    );
    assert_eq!(stats.quarantined, 0, "one-at-a-time never quarantines");
    let head = app
        .logs()
        .read(0, usize::MAX)
        .unwrap()
        .into_iter()
        .find(|b| b.tenant_seq == 1)
        .unwrap();
    assert_eq!(head.outcome, None, "head stays open (outcome None)");
}

/// T4: a real single-lane outage recovered through the opposite lane keeps the
/// post-recovery marker live. The witness (seq 1) is a poison head; the outage
/// recovers via a live-lane probe (deferral), then the witness itself succeeds
/// and applies the boundary captured at the first success — so the marker
/// ingested between the two stays live and is delivered before the last outage
/// row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1_outage_recovers_via_other_lane_refloors_on_witness() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_routing_sink().await;
    sink.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
    sink.hold_reply(2).await;
    sink.hold_reply(3).await;
    ingest_one(port, &p.token, 1);

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s1_restart_cfg(),
        rx,
    ));
    // The outage must be open before any live row is, or seq 1's failure is
    // tenant-scoped and there is nothing to re-floor.
    wait_single_lane_outage(&sink, 10).await;
    for seq in 2..=11u64 {
        ingest_one(port, &p.token, seq);
    }
    // The live probe (seq 2) recovers the outage through the other lane.
    wait_attempted(&sink, 2, 10).await;
    sink.release(2).await;
    wait_delivered(&sink, 2, 10).await;
    // The sink records seq 2 before the consumer handles its reply. A tenant has
    // one send in flight, so seq 3's attempt proves that reply was handled and
    // the boundary captured. Holding seq 3 keeps the other outage rows queued.
    wait_attempted(&sink, 3, 10).await;

    // Marker M1 ingested after the first success, before the witness succeeds.
    ingest_one(port, &p.token, 12);
    // The witness (seq 1) now recovers -> E4 applies the captured floor (=11).
    sink.clear_batch_mode(1).await;
    sink.release(3).await;
    wait_delivered(&sink, 1, 10).await;
    // Marker M2 ingested after the witness's success.
    ingest_one(port, &p.token, 13);

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let _stats = handle.await.unwrap();
    assert!(drained(app.logs().as_ref()), "drained");

    // M1 (live) delivered before the last outage row (seq 11): the boundary was
    // captured at the first success, so M1 stayed live instead of becoming old.
    let m1 = sink.delivered_time(12).await.expect("M1 delivered");
    let last_outage = sink.delivered_time(11).await.expect("seq 11 delivered");
    assert!(
        m1 < last_outage,
        "marker M1 (live) delivered before the last outage row (got M1 after)"
    );
    assert!(sink.delivered_seqs().await.contains(&13), "M2 delivered");
    for s in 1..=13u64 {
        assert_eq!(sink.delivered_count(s).await, 1, "seq {s} delivered once");
    }
}

/// T5: a witness resolved terminally (400 or partial) discards the deferral and
/// is quarantined exactly once, with no re-floor and no wedge.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1_witness_rejected_or_partial_discards() {
    // Case 1: the witness gets a permanent 400.
    {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let (port, app) = spawn(&dir.0, Config::default()).await;
        let sink = spawn_routing_sink().await;
        sink.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
        ingest_one(port, &p.token, 1);
        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(consumer::run(
            Signal::Logs,
            app.logs().clone(),
            app.authority().clone(),
            url,
            s4c_cfg(4),
            rx,
        ));
        wait_attempted(&sink, 1, 10).await;
        for seq in 2..=4u64 {
            ingest_one(port, &p.token, seq);
        }
        // The witness now resolves permanently: the probe (seq 1, old lane) 400s.
        sink.set_batch_mode(1, SinkMode::Serve400).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !settled(app.logs().as_ref()) && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = tx.send(true);
        let stats = handle.await.unwrap();
        let head = app
            .logs()
            .read(0, usize::MAX)
            .unwrap()
            .into_iter()
            .find(|b| b.tenant_seq == 1)
            .unwrap();
        assert_eq!(head.outcome, Some(Outcome::Rejected));
        assert_eq!(head.http_status, Some(400));
        assert_eq!(stats.quarantined, 1);
        assert_eq!(stats.retired, 3);
        assert_eq!(sink.delivered_seqs().await, vec![2, 3, 4]);
    }

    // Case 2: the witness gets a partial (rejected=1).
    {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let (port, app) = spawn(&dir.0, Config::default()).await;
        let sink = spawn_routing_sink().await;
        sink.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
        ingest_one(port, &p.token, 1);
        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(consumer::run(
            Signal::Logs,
            app.logs().clone(),
            app.authority().clone(),
            url,
            s4c_cfg(4),
            rx,
        ));
        wait_attempted(&sink, 1, 10).await;
        for seq in 2..=4u64 {
            ingest_one(port, &p.token, seq);
        }
        sink.set_batch_mode(1, SinkMode::Partial(1)).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !settled(app.logs().as_ref()) && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = tx.send(true);
        let stats = handle.await.unwrap();
        let head = app
            .logs()
            .read(0, usize::MAX)
            .unwrap()
            .into_iter()
            .find(|b| b.tenant_seq == 1)
            .unwrap();
        assert_eq!(head.outcome, Some(Outcome::Partial));
        assert_eq!(head.rejected_count, Some(1));
        assert_eq!(stats.quarantined, 1);
        assert_eq!(stats.retired, 3);
        // A partial is a 200 with rejected>0: the sink records seq 1 as
        // replied-to, but the consumer quarantines it (never retired).
        assert_eq!(sink.delivered_seqs().await, vec![1, 2, 3, 4]);
    }
}

/// T6: revoking the witness credential during the deferral holds the head
/// (0 further sends) and discards the deferral; the other credential's rows
/// deliver, and nothing quarantines.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1_witness_revoked_discards() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let owner = Key::from_token(&p.owner_token).unwrap();
    let other = app
        .authority()
        .issue(
            &owner,
            &p.tenant,
            CredentialConfig {
                service: "svc2".into(),
                permissions: vec![Action::IngestLogs, Action::IngestSpans],
            },
        )
        .unwrap();
    let sink = spawn_routing_sink().await;
    sink.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
    // The witness (seq 1) is the revoked credential; live rows use `other`.
    ingest_one(port, &p.token, 1);

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));
    wait_attempted(&sink, 1, 10).await;
    ingest_one(port, &other.token, 2);
    ingest_one(port, &other.token, 3);
    // Recovery through the other lane (seq 2) establishes a deferral.
    wait_delivered(&sink, 2, 15).await;

    // Revoke the witness credential (does not itself hold); the consumer's
    // prepare recheck holds the head on its next dispatch.
    app.authority()
        .revoke(&owner, &p.tenant, &p.credential_id)
        .unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    assert!(drained(app.logs().as_ref()), "drained");
    assert_eq!(stats.quarantined, 0, "revoke never quarantines");
    assert_eq!(sink.delivered_seqs().await, vec![2, 3], "live rows deliver");
    let head = app
        .logs()
        .read(0, usize::MAX)
        .unwrap()
        .into_iter()
        .find(|b| b.tenant_seq == 1)
        .unwrap();
    assert_eq!(head.state, BatchState::Held, "witness held");
    assert_eq!(head.outcome, None, "witness held, no outcome");
}

/// T8: a deferral survives a second single-lane outage (repeated probes). After
/// a first deferral, the witness fails single-lane again; a second live probe
/// defers again and the first capture is kept (unit-tested), all rows deliver
/// exactly once, and the witness's eventual success applies the floor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1_deferral_survives_repeated_probes() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_routing_sink().await;
    sink.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
    ingest_one(port, &p.token, 1);

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));
    wait_attempted(&sink, 1, 10).await;

    // First deferral: seq 2 recovers the outage via the other lane.
    ingest_one(port, &p.token, 2);
    wait_delivered(&sink, 2, 15).await;
    // The witness fails single-lane again (live empty), then a second live
    // probe (seq 3) defers again.
    ingest_one(port, &p.token, 3);
    wait_delivered(&sink, 3, 15).await;

    // The witness now succeeds; its own success applies the captured floor.
    sink.clear_batch_mode(1).await;
    wait_delivered(&sink, 1, 15).await;
    // Post-recovery marker is live.
    ingest_one(port, &p.token, 4);
    wait_delivered(&sink, 4, 15).await;

    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    assert!(drained(app.logs().as_ref()), "drained");
    assert_eq!(stats.quarantined, 0, "sparse single-lane never quarantines");
    assert_eq!(
        sink.delivered_seqs().await,
        vec![1, 2, 3, 4],
        "every row delivered exactly once"
    );
    for s in 1..=4u64 {
        assert_eq!(sink.delivered_count(s).await, 1, "seq {s} delivered once");
    }
}

/// Restart config (T9, also T4): a reply deadline long enough that a slow test host
/// cannot turn a delivered reply into a timeout, which may legally duplicate.
fn s1_restart_cfg() -> ConsumerConfig {
    ConsumerConfig {
        request_timeout: Duration::from_secs(5),
        ..s4c_cfg(4)
    }
}

type RunningConsumer = (watch::Sender<bool>, tokio::task::JoinHandle<ConsumerStats>);

fn spawn_s1_restart(app: &Arc<App>, sink: &RoutingSink) -> RunningConsumer {
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        format!("http://127.0.0.1:{}/v1/logs", sink.port),
        s1_restart_cfg(),
        rx,
    ));
    (tx, handle)
}

/// Request shutdown and join. The bound allows a stop that waits out one full
/// request timeout; how fast the consumer stops is not asserted.
async fn stop_s1_restart((tx, handle): RunningConsumer) -> ConsumerStats {
    let _ = tx.send(true);
    let bound = s1_restart_cfg().request_timeout + Duration::from_secs(10);
    tokio::time::timeout(bound, handle)
        .await
        .expect("consumer stops within its bound")
        .unwrap()
}

/// Wait until the retained rows are exactly `seqs`. A settled success deletes
/// its row, so absence is durable settlement, not merely the sink's 200.
async fn wait_retained(app: &Arc<App>, seqs: &[i64], secs: u64) {
    let retained = || -> Vec<i64> {
        let rows = app.logs().read(0, usize::MAX).unwrap();
        rows.iter().map(|b| b.tenant_seq).collect()
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(secs);
    while retained() != seqs && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(retained(), seqs, "retained rows within {secs}s");
}

/// Wait until seq 1, the only row, has put the signal in a single-lane outage.
/// A tenant has one send in flight, so a second attempt proves the first 503
/// was handled while no other row (hence no other lane) was open.
async fn wait_single_lane_outage(sink: &RoutingSink, secs: u64) {
    let deadline = std::time::Instant::now() + Duration::from_secs(secs);
    while sink.attempts("alpha").await < 2 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(sink.attempts("alpha").await >= 2, "seq 1 was not re-probed");
    assert_eq!(sink.attempted_seqs().await, vec![1]);
}

/// Per-seq 200 counts for seqs 1..=3 at one sink.
async fn delivered_counts(sink: &RoutingSink) -> [usize; 3] {
    [
        sink.delivered_count(1).await,
        sink.delivered_count(2).await,
        sink.delivered_count(3).await,
    ]
}

/// Record IDs of every request that carried `seq`, in arrival order.
async fn record_ids(sink: &RoutingSink, seq: u64) -> Vec<String> {
    let bodies = sink.received().await;
    bodies
        .iter()
        .filter(|b| seq_of_request(b) == Some(seq))
        .map(|b| record_id_of_request(b).expect("stamped record ID"))
        .collect()
}

/// T9: a restart during the deferral loses the in-memory gate (E7); the fresh
/// consumer re-discovers the floor at the high-water mark and, on a healthy
/// sink, drains every row exactly once (no loss, no duplicate).
///
/// Each run has its own sink. The first never stops refusing seq 1, so a
/// request abandoned by the stop cannot be answered 200 after the restart, and
/// every delivery is attributed to one run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1_restart_during_deferral_reopens_and_drains() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let first = spawn_routing_sink().await;
    first.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
    ingest_one(port, &p.token, 1);

    // First consumer: seq 1 opens a single-lane outage, then seq 2 recovers it
    // through the live lane. The recovery is decided before seq 2 is settled,
    // so its durable settlement with seq 1 still open proves the deferral.
    let run = spawn_s1_restart(&app, &first);
    wait_single_lane_outage(&first, 10).await;
    ingest_one(port, &p.token, 2);
    wait_retained(&app, &[1], 15).await;
    let stats = stop_s1_restart(run).await;
    assert_eq!(stats.retired, 1, "only seq 2 settled: {stats:?}");
    assert_eq!(delivered_counts(&first).await, [0, 1, 0], "first run");

    // The witness never resolved, so the deferral was still held at the stop.
    let rows = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].tenant_seq, 1);
    assert_eq!(rows[0].state, BatchState::Pending);
    assert_eq!(rows[0].outcome, None);

    // Admitted with no consumer running, so the first stop cannot race it.
    ingest_one(port, &p.token, 3);

    // Reopen on a healthy sink: the head now succeeds.
    let second = spawn_routing_sink().await;
    let run = spawn_s1_restart(&app, &second);
    wait_retained(&app, &[], 15).await;
    let stats = stop_s1_restart(run).await;
    assert_eq!(stats.retired, 2, "seqs 1 and 3 settled: {stats:?}");
    assert_eq!(stats.quarantined, 0);

    assert_eq!(delivered_counts(&first).await, [0, 1, 0], "first run");
    assert_eq!(delivered_counts(&second).await, [1, 0, 1], "second run");
}

/// T9 control: a sink commit whose reply never arrives before the stop leaves
/// the row unsettled, so Legacy mode must replay it (at-least-once). Only that
/// row repeats, under the same record ID, and nothing is lost. This also shows
/// that T9's exact counts do detect a duplicate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1_restart_replays_only_the_committed_unsettled_row() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let first = spawn_routing_sink().await;
    first.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
    first.set_batch_mode(2, SinkMode::WithholdReply).await;
    ingest_one(port, &p.token, 1);

    let run = spawn_s1_restart(&app, &first);
    wait_single_lane_outage(&first, 10).await;
    ingest_one(port, &p.token, 2);
    wait_delivered(&first, 2, 15).await;
    // The reply stays unavailable through the whole stop, however long it takes.
    let stats = stop_s1_restart(run).await;
    assert_eq!(stats.retired, 0, "nothing settled: {stats:?}");
    assert_eq!(delivered_counts(&first).await, [0, 1, 0], "first run");

    // Durable evidence before the restart: seq 2 is committed at the sink but
    // still pending here. Its ambiguity flags are deliberately not asserted.
    let rows = app.logs().read(0, usize::MAX).unwrap();
    let seqs: Vec<_> = rows.iter().map(|b| b.tenant_seq).collect();
    assert_eq!(seqs, [1, 2]);
    for b in &rows {
        assert_eq!(b.state, BatchState::Pending, "seq {}", b.tenant_seq);
        assert_eq!(b.outcome, None, "seq {}", b.tenant_seq);
    }

    ingest_one(port, &p.token, 3);

    let second = spawn_routing_sink().await;
    let run = spawn_s1_restart(&app, &second);
    wait_retained(&app, &[], 15).await;
    let stats = stop_s1_restart(run).await;
    assert_eq!(stats.retired, 3, "every row settled: {stats:?}");
    assert_eq!(stats.quarantined, 0);

    // Totals across the restart are exactly 1/2/1.
    assert_eq!(delivered_counts(&first).await, [0, 1, 0], "first run");
    assert_eq!(delivered_counts(&second).await, [1, 1, 1], "second run");
    let original = record_ids(&first, 2).await;
    assert_eq!(original.len(), 1, "one send of seq 2 before the stop");
    assert_eq!(record_ids(&second, 2).await, original, "same record ID");
}

/// T10: a lost reply on the witness never quarantines (ambiguity is never
/// poison); the witness keeps its ambiguity flags and live rows deliver.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1_ambiguous_never_quarantines_single_lane() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = spawn_routing_sink().await;
    sink.set_batch_mode(1, SinkMode::DropReply).await;
    ingest_one(port, &p.token, 1);

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s4c_cfg(4),
        rx,
    ));
    wait_attempted(&sink, 1, 10).await;
    ingest_one(port, &p.token, 2);
    ingest_one(port, &p.token, 3);
    wait_delivered(&sink, 2, 15).await;
    wait_delivered(&sink, 3, 15).await;

    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    assert_eq!(stats.quarantined, 0, "ambiguity never quarantines");
    let head = app
        .logs()
        .read(0, usize::MAX)
        .unwrap()
        .into_iter()
        .find(|b| b.tenant_seq == 1)
        .unwrap();
    assert_eq!(head.outcome, None, "witness stays open");
    assert_eq!(
        head.flags & (FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK),
        FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK,
        "witness carries the ambiguity flags"
    );
    assert_eq!(sink.delivered_seqs().await, vec![2, 3], "live rows deliver");
}

/// F1: a deferral pinned by a held witness must be replaced by a later
/// single-lane episode's witness, or that episode's recovery can never
/// re-floor. The deferred witness (seq 1) is held through the real
/// `revoke_and_hold` path — `read_open` then excludes it, so E5 never runs and
/// the stale deferral persists. Episode 2 has witness seq 4 and outage rows
/// 5..10; the marker M1 (seq 11) must be served live (before seq 10), the held
/// batch must stay held with no resends, and every eligible identity must be
/// delivered exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn f1_stale_held_witness_replaced_by_new_episode() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let owner = Key::from_token(&p.owner_token).unwrap();
    let other = app
        .authority()
        .issue(
            &owner,
            &p.tenant,
            CredentialConfig {
                service: "svc2".into(),
                permissions: vec![Action::IngestLogs, Action::IngestSpans],
            },
        )
        .unwrap();
    let sink = spawn_routing_sink().await;

    // Episode 1: seq 1 (witness, credential 1) fails single-lane.
    sink.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
    sink.hold_reply(3).await;
    ingest_one(port, &p.token, 1);
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        s1_restart_cfg(),
        rx,
    ));
    wait_single_lane_outage(&sink, 10).await;
    // Live rows recover episode 1 through the opposite lane -> deferral on seq 1.
    ingest_one(port, &other.token, 2);
    ingest_one(port, &other.token, 3);
    wait_delivered(&sink, 2, 10).await;
    // Seq 3's attempt proves seq 2's reply was handled, so the deferral exists.
    // While seq 3 is held, seq 1 cannot be picked mid-revoke, which would run E5
    // and discard the deferral this test needs.
    wait_attempted(&sink, 3, 10).await;
    // Hold the deferred witness through the real revoke-and-hold path: seq 1
    // leaves the open set, so E5 never runs against it and the deferral stays.
    app.revoke_and_hold(&owner, &p.tenant, &p.credential_id)
        .unwrap();
    sink.release(3).await;
    wait_delivered(&sink, 3, 10).await;

    // seq 3's sink delivery can precede its local settle (the 200 lands in the
    // sink ahead of the SQLite delete), and the tenant prune only happens on
    // the scheduler's next `sync_tenants` pass — the durable-log `settled()`
    // check cannot see that pass. Wait for seq 3's durable settle, then drive a
    // distinct second-tenant sentinel: its batch can only be dispatched through
    // a fresh `sync_tenants` discovery that, in the same pass, prunes the
    // now-empty first tenant. The sentinel's delivery is therefore proof the
    // prune ran, so the stale `live_floor` cannot survive into episode 2 (where
    // it would put seq 4 and seq 5 in one lane and let the witness block seq 5).
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !settled(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        settled(app.logs().as_ref()),
        "episode 1 durably settled before the sentinel"
    );
    let (sentinel_token, _) = provision_second_tenant(&app, &p.owner_token, "sentinel").await;
    ingest_one(port, &sentinel_token, 9000);
    wait_delivered(&sink, 9000, 10).await;
    // Drain the sentinel tenant too: its durable settle lets the seq-4
    // discovery prune it in the same pass that re-floors the first tenant, so
    // seq 4's failure is still classified single-lane (one tenant eligible).
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !settled(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        settled(app.logs().as_ref()),
        "sentinel durably settled before episode 2"
    );

    // Episode 2: a new single-lane witness (seq 4), outage rows 5..10.
    sink.set_batch_mode(4, SinkMode::Serve503NoRetry).await;
    sink.hold_reply(5).await;
    sink.hold_reply(6).await;
    ingest_one(port, &other.token, 4);
    // A second attempt while seq 4 is the only open row proves its first 503
    // opened the outage.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while record_ids(&sink, 4).await.len() < 2 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        record_ids(&sink, 4).await.len() >= 2,
        "seq 4 was not re-probed"
    );
    for s in 5..=10u64 {
        ingest_one(port, &other.token, s);
    }
    wait_attempted(&sink, 5, 10).await;
    sink.release(5).await;
    wait_delivered(&sink, 5, 10).await; // first success of episode 2 -> deferral

    // The sink records seq 5 before the consumer handles its reply. Seq 6's
    // attempt proves it was handled and the boundary captured. Holding seq 6
    // keeps seq 7..10 queued.
    wait_attempted(&sink, 6, 10).await;
    // Marker M1, after the first success (would be live once re-floored).
    ingest_one(port, &other.token, 11);
    // The witness (seq 4) succeeds -> E4 applies the captured boundary.
    sink.clear_batch_mode(4).await;
    sink.release(6).await;
    wait_delivered(&sink, 4, 10).await;

    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = tx.send(true);
    let stats = handle.await.unwrap();
    assert!(drained(app.logs().as_ref()), "drained");

    // The held witness stays held: never delivered, never re-sent, no outcome.
    let head = app
        .logs()
        .read(0, usize::MAX)
        .unwrap()
        .into_iter()
        .find(|b| b.tenant_seq == 1)
        .unwrap();
    assert_eq!(head.state, BatchState::Held, "witness stays held");
    assert_eq!(head.outcome, None, "held witness has no outcome");
    assert_eq!(
        sink.delivered_count(1).await,
        0,
        "held witness never delivered"
    );

    // Every eligible identity (2..=11) delivered exactly once.
    for s in 2..=11u64 {
        assert_eq!(sink.delivered_count(s).await, 1, "seq {s} delivered once");
    }
    assert_eq!(stats.quarantined, 0, "no quarantine");

    // F1 signal: the episode-2 boundary was applied, so the marker M1 (live)
    // was served before the last outage row (seq 10).
    let m1 = sink.delivered_time(11).await.expect("M1 delivered");
    let t10 = sink.delivered_time(10).await.expect("seq 10 delivered");
    assert!(
        m1 < t10,
        "marker M1 must be served live before the last outage row (got M1 after seq 10)"
    );
}

// ---------------------------------------------------------------------------
// S2: settle-only retry (C11). Feature-gated failure injection. These prove
// the consumer never re-dispatches after a known sink outcome while a local
// settle is refused, retries only the settle with bounded backoff, parks on a
// commit fault, and replays (crash ambiguity) only across a real restart.
// ---------------------------------------------------------------------------

#[cfg(feature = "failpoints")]
mod failpoint_tests {
    use super::*;
    use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};
    use observer_ingest_log::{Batch, FLAG_REVOKED_AFTER_DISPATCH};
    use observer_observe::authority::Authority;
    use std::os::unix::process::ExitStatusExt;
    use std::sync::atomic::AtomicU32;

    /// RAII guard that SIGKILLs and reaps an owned crash child on drop
    /// (including unwinding on a panic), so no test path leaks the child
    /// against a dead loopback port. `kill()` is idempotent.
    struct ChildGuard(std::process::Child);

    impl ChildGuard {
        /// SIGKILL and reap the child. Returns the exit status, or `None` if
        /// the child was already reaped.
        fn kill(&mut self) -> Option<std::process::ExitStatus> {
            let _ = self.0.kill();
            self.0.wait().ok()
        }
    }

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            self.kill();
        }
    }

    /// A consumer config with a short backoff floor so settle retries complete
    /// within the test deadline.
    fn settle_cfg() -> ConsumerConfig {
        ConsumerConfig {
            poll_interval: Duration::from_millis(2),
            backoff_min: Duration::from_millis(20),
            backoff_max: Duration::from_millis(40),
            request_timeout: Duration::from_millis(300),
            ..Default::default()
        }
    }

    async fn spawn_with_failpoint(
        dir: &std::path::Path,
        logs_fp: Option<FailpointConfig>,
        spans_fp: Option<FailpointConfig>,
    ) -> (u16, Arc<App>) {
        let (port, app, _) = spawn_controlled_fp(dir, logs_fp, spans_fp).await;
        (port, app)
    }

    /// Like [`spawn_with_failpoint`] but returns the serve task handle so the
    /// App's last `Arc` can be dropped for a clean, real reopen.
    async fn spawn_controlled_fp(
        dir: &std::path::Path,
        logs_fp: Option<FailpointConfig>,
        spans_fp: Option<FailpointConfig>,
    ) -> (u16, Arc<App>, tokio::task::JoinHandle<()>) {
        let app =
            Arc::new(App::open_with_failpoint(dir, Config::default(), logs_fp, spans_fp).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let app2 = app.clone();
        let handle = tokio::spawn(async move {
            let _ = observer_observe::ingest::serve(listener, app2).await;
        });
        (port, app, handle)
    }

    /// Run the logs consumer with `cfg` until it drains (or the deadline).
    async fn run_to_drain_cfg(app: &Arc<App>, url: String, cfg: ConsumerConfig) -> ConsumerStats {
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(consumer::run(
            Signal::Logs,
            app.logs().clone(),
            app.authority().clone(),
            url,
            cfg,
            rx,
        ));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = tx.send(true);
        handle.await.unwrap()
    }

    /// Run the logs consumer with `cfg` until every batch is settled or held
    /// (the S3 done state: the consumer never stops on a quarantine), then
    /// return its stats.
    async fn run_until_settled_cfg(
        app: &Arc<App>,
        url: String,
        cfg: ConsumerConfig,
    ) -> ConsumerStats {
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(consumer::run(
            Signal::Logs,
            app.logs().clone(),
            app.authority().clone(),
            url,
            cfg,
            rx,
        ));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !settled(app.logs().as_ref()) && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = tx.send(true);
        handle.await.unwrap()
    }

    /// N local settle refusals, then recovery, for an accepted outcome: the
    /// consumer sends exactly once and retries only the settle (C11).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn settle_retry_accepted_one_send() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::first_n(Failpoint::SettleRejectOnce, 4));
        let (port, app) = spawn_with_failpoint(&dir.0, fp, None).await;
        let sink = spawn_sink().await;
        ingest_logs(port, &p.token, 1);

        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let stats = run_to_drain_cfg(&app, url, settle_cfg()).await;

        // Exactly one sink send despite N local settle refusals: no redispatch
        // after a known outcome.
        assert_eq!(sink.requests.load(Ordering::SeqCst), 1);
        assert_eq!(stats.dispatched, 1);
        assert_eq!(
            stats.retired, 1,
            "the accepted batch is retired once settled"
        );
        assert!(
            stats.settle_retries >= 4,
            "expected >= N settle refusals, got {stats:?}"
        );
        assert_eq!(stats.faulted, 0);
        assert!(drained(app.logs().as_ref()));
    }

    /// B2: a re-floor must never re-dispatch a row whose known outcome is
    /// deferred in `pending_settle`. The probe (a live-lane row) succeeds,
    /// re-floors (moving it into the old lane's range), and its settle is
    /// refused — `loop_latency` forces the same-tick `try_join_next` → `fill`
    /// window — and the row must still be delivered exactly once (no duplicate).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn refloor_never_redispatches_deferred_settle() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::at(Failpoint::SettleRejectOnce, 2));
        let (port, app) = spawn_with_failpoint(&dir.0, fp, None).await;
        let sink = spawn_routing_sink().await;
        let alpha_id = app
            .authority()
            .resolve(&p.tenant, &p.credential_id)
            .unwrap()
            .0;

        // seq 1 settles first (#1, OK), then seq 2 fails -> single-tenant
        // outage with one active lane (live); the probe later re-dispatches it.
        ingest_one(port, &p.token, 1);
        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let mut cfg = s4c_cfg(4);
        cfg.loop_latency = Duration::from_millis(30);
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(consumer::run(
            Signal::Logs,
            app.logs().clone(),
            app.authority().clone(),
            url,
            cfg,
            rx,
        ));

        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while app
            .logs()
            .tenant_stats(alpha_id)
            .map(|s| s.retired)
            .unwrap_or(0)
            < 1
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            app.logs().tenant_stats(alpha_id).unwrap().retired >= 1,
            "seq 1 retired"
        );

        sink.set_batch_mode(2, SinkMode::Serve503NoRetry).await;
        ingest_one(port, &p.token, 2);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while sink.attempted_seqs().await.iter().all(|&s| s != 2)
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Recover: clear the 503 and add a reply delay so the probe's 200 lands
        // during the loop-latency pause (poll 2 ms < delay 10 ms < latency
        // 30 ms), forcing the same-tick `try_join_next` -> `fill` window. The
        // settle (occurrence #2) is refused and deferred; fill must not
        // re-dispatch the deferred row.
        sink.clear_batch_mode(2).await;
        sink.set_delay("alpha", Duration::from_millis(10)).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = tx.send(true);
        let stats = handle.await.unwrap();

        assert!(drained(app.logs().as_ref()), "drained");
        assert_eq!(stats.faulted, 0);
        assert_eq!(stats.retired, 2, "both rows retired exactly once");
        assert!(
            stats.settle_retries >= 1,
            "the probe settle was refused once"
        );
        // Exact ID counts: seq 2 delivered once (the probe), never re-dispatched.
        assert_eq!(
            sink.delivered_count(2).await,
            1,
            "no duplicate dispatch of seq 2"
        );
        assert_eq!(sink.delivered_count(1).await, 1, "seq 1 delivered once");
    }

    /// T7: in the deferred path, the witness's own full success applies the
    /// captured floor and its settle is refused (SettleRejectOnce@3) — the row
    /// is delivered exactly once, never re-dispatched, and the settle retries.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn s1_witness_success_settle_refused() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::at(Failpoint::SettleRejectOnce, 3));
        let (port, app) = spawn_with_failpoint(&dir.0, fp, None).await;
        let sink = spawn_routing_sink().await;
        sink.set_batch_mode(1, SinkMode::Serve503NoRetry).await;
        sink.hold_reply(2).await;
        sink.hold_reply(3).await;
        ingest_one(port, &p.token, 1);

        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(consumer::run(
            Signal::Logs,
            app.logs().clone(),
            app.authority().clone(),
            url,
            s4c_cfg(4),
            rx,
        ));
        wait_attempted(&sink, 1, 10).await;
        ingest_one(port, &p.token, 2);
        ingest_one(port, &p.token, 3);
        // The live probe (seq 2) recovers the outage via the other lane.
        wait_attempted(&sink, 2, 10).await;
        sink.release(2).await;
        wait_delivered(&sink, 2, 10).await;
        // seq 3 is dispatched (held) next; gate it so the witness's settle is
        // the third occurrence (seq 2 = #1, seq 3 = #2, seq 1 = #3).
        wait_attempted(&sink, 3, 10).await;
        sink.clear_batch_mode(1).await;
        sink.release(3).await;

        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !drained(app.logs().as_ref()) && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = tx.send(true);
        let stats = handle.await.unwrap();

        assert!(drained(app.logs().as_ref()), "drained");
        assert_eq!(stats.faulted, 0);
        assert_eq!(stats.retired, 3, "all three rows retired");
        assert!(
            stats.settle_retries >= 1,
            "the witness settle was refused once"
        );
        for s in 1..=3u64 {
            assert_eq!(sink.delivered_count(s).await, 1, "seq {s} delivered once");
        }
    }

    /// A partial outcome with N settle refusals: one send, quarantined once
    /// the deferred settle lands, and the consumer keeps going (no Stop).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn settle_retry_partial_one_send() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::first_n(Failpoint::SettleRejectOnce, 2));
        let (port, app) = spawn_with_failpoint(&dir.0, fp, None).await;
        let sink = spawn_sink().await;
        ingest_logs(port, &p.token, 1);
        *sink.mode.lock().await = SinkMode::Partial(1);

        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let stats = run_until_settled_cfg(&app, url, settle_cfg()).await;

        assert_eq!(sink.requests.load(Ordering::SeqCst), 1);
        assert_eq!(stats.partial, 1);
        assert_eq!(stats.quarantined, 1);
        assert!(stats.settle_retries >= 2);
        let batches = app.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches[0].outcome, Some(Outcome::Partial));
        assert_eq!(batches[0].rejected_count, Some(1));
        assert!(!batches[0].auth_hold);
    }

    /// A permanent rejection with N settle refusals: one send, quarantined with
    /// the sink's HTTP status once the deferred settle lands.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn settle_retry_permanent_one_send() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::first_n(Failpoint::SettleRejectOnce, 2));
        let (port, app) = spawn_with_failpoint(&dir.0, fp, None).await;
        let sink = spawn_sink().await;
        ingest_logs(port, &p.token, 1);
        *sink.mode.lock().await = SinkMode::Serve400;

        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let stats = run_until_settled_cfg(&app, url, settle_cfg()).await;

        assert_eq!(sink.requests.load(Ordering::SeqCst), 1);
        assert_eq!(stats.permanent, 1);
        assert_eq!(stats.quarantined, 1);
        assert!(stats.settle_retries >= 2);
        let batches = app.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches[0].outcome, Some(Outcome::Rejected));
        assert_eq!(batches[0].http_status, Some(400));
    }

    /// A lost reply then a partial, with N local settle refusals: the ambiguity
    /// flags survive the deferred settle retries (F2 through local retry).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn settle_retry_lost_reply_then_partial_preserves_flags() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::first_n(Failpoint::SettleRejectOnce, 2));
        let (port, app) = spawn_with_failpoint(&dir.0, fp, None).await;
        let sink = spawn_sink().await;
        ingest_logs(port, &p.token, 1);
        // Deterministic fixture: exactly one lost reply, then a partial.
        *sink.mode.lock().await = SinkMode::DropFirstThenPartial(1);

        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(consumer::run(
            Signal::Logs,
            app.logs().clone(),
            app.authority().clone(),
            url,
            settle_cfg(),
            rx,
        ));

        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let batches = app.logs().read(0, usize::MAX).unwrap();
            if batches.len() == 1 && batches[0].outcome == Some(Outcome::Partial) {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "partial not settled");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = tx.send(true);
        let stats = handle.await.unwrap();

        assert_eq!(
            sink.requests.load(Ordering::SeqCst),
            2,
            "lost reply + partial, never retried again"
        );
        assert_eq!(stats.ambiguous, 1);
        assert_eq!(stats.partial, 1);
        assert!(stats.settle_retries >= 2);
        let batches = app.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches[0].outcome, Some(Outcome::Partial));
        assert_eq!(batches[0].rejected_count, Some(1));
        // F2: the ambiguity flags survived the settle refusals.
        assert_ne!(batches[0].flags & FLAG_AMBIGUOUS_ATTEMPT, 0);
        assert_ne!(batches[0].flags & FLAG_POSSIBLY_IN_SINK, 0);
    }

    /// A corrupt batch is never dispatched (zero sends), settles with N
    /// refusals, and is preserved.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn corrupt_batch_never_dispatched() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::first_n(Failpoint::SettleRejectOnce, 2));
        let (_port, app) = spawn_with_failpoint(&dir.0, fp, None).await;
        let sink = spawn_sink().await;

        // Append a non-decodable batch directly (the HTTP intake would refuse
        // it); the consumer must settle it corrupt and never send it.
        let (tenant_id, credential_id) = app
            .authority()
            .resolve(&p.tenant, &p.credential_id)
            .unwrap();
        app.logs()
            .append(Batch {
                tenant: tenant_id,
                credential: credential_id,
                policy_version: 1,
                n: 1,
                payload: vec![0xDE, 0xAD, 0xBE, 0xEF],
            })
            .unwrap();

        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let stats = run_until_settled_cfg(&app, url, settle_cfg()).await;

        assert_eq!(
            sink.requests.load(Ordering::SeqCst),
            0,
            "corrupt data is never dispatched"
        );
        assert_eq!(stats.corrupt, 1);
        assert_eq!(stats.quarantined, 1);
        assert!(stats.settle_retries >= 2);
        let batches = app.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches[0].outcome, Some(Outcome::Corrupt));
        assert_eq!(batches[0].state, BatchState::Pending);
    }

    /// A revoke landing during the settle retry: the accepted outcome is
    /// recorded with an authority hold (row retained, never re-sent), and the
    /// sink still saw exactly one send.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn revocation_during_settle_retry() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::first_n(Failpoint::SettleRejectOnce, 4));
        let (port, app) = spawn_with_failpoint(&dir.0, fp, None).await;
        let sink = spawn_sink().await;
        ingest_logs(port, &p.token, 1);

        let mut cfg = settle_cfg();
        cfg.backoff_min = Duration::from_millis(50);
        cfg.backoff_max = Duration::from_millis(100);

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

        // Wait for the single dispatch; the settle is now being refused.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while sink.requests.load(Ordering::SeqCst) < 1 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(sink.requests.load(Ordering::SeqCst), 1);

        // Revoke + hold while the settle retry is still backing off.
        let owner = Key::from_token(&p.owner_token).unwrap();
        app.revoke_and_hold(&owner, &p.tenant, &p.credential_id)
            .unwrap();

        // The settle eventually records `accepted` with the authority hold and
        // the revoked-after-dispatch flag; the row is retained, never re-sent.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let batches = app.logs().read(0, usize::MAX).unwrap();
            if batches.len() == 1
                && batches[0].outcome == Some(Outcome::Accepted)
                && batches[0].auth_hold
            {
                assert_eq!(
                    batches[0].flags & FLAG_REVOKED_AFTER_DISPATCH,
                    FLAG_REVOKED_AFTER_DISPATCH
                );
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "settle did not record accepted+hold"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = tx.send(true);
        let stats = handle.await.unwrap();
        assert_eq!(
            sink.requests.load(Ordering::SeqCst),
            1,
            "no redispatch during settle retry"
        );
        assert_eq!(stats.dispatched, 1);
        assert_eq!(stats.retired, 0, "held accepted row is not retired");
        assert!(stats.settle_retries >= 4);
    }

    /// A commit fault during the logs settle parks the logs consumer while the
    /// spans consumer keeps draining independently.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn fault_parking_logs_spans_independent() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let logs_fp = Some(FailpointConfig::at(Failpoint::ProgressCommitError, 1));
        let (port, app) = spawn_with_failpoint(&dir.0, logs_fp, None).await;
        let logs_sink = spawn_sink().await;
        let spans_sink = spawn_sink().await;

        ingest_logs(port, &p.token, 1);
        assert_eq!(
            post_spans(port, &p.token, traces_request(vec![make_span(1)], vec![])).status,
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

        // Logs consumer parks on the fault; spans drains independently.
        let logs_stats = tokio::time::timeout(Duration::from_secs(5), logs_handle)
            .await
            .expect("logs consumer should park on the fault")
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !drained(app.spans().as_ref()) && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = tx.send(true);
        let spans_stats = spans_handle.await.unwrap();

        assert_eq!(
            logs_stats.faulted, 1,
            "logs consumer parks on the fault: {logs_stats:?}"
        );
        assert_eq!(logs_stats.retired, 0);
        assert!(app.logs().stats().faulted, "logs partition latched faulted");
        assert_eq!(
            logs_sink.requests.load(Ordering::SeqCst),
            1,
            "one logs dispatch before the fault"
        );

        assert_eq!(spans_stats.faulted, 0, "spans signal is unaffected");
        assert_eq!(spans_stats.retired, 1);
        assert_eq!(spans_sink.requests.load(Ordering::SeqCst), 1);
        assert!(drained(app.spans().as_ref()));
    }

    /// Bounded shutdown during a settle retry never re-sends; a real reopen
    /// then replays the still-unsettled row exactly once (crash/restart
    /// ambiguity, distinguished from in-process retry).
    ///
    /// F1: the refusal is sustained (never recovers in-process), so the row
    /// provably cannot be settled before shutdown — the earlier `first_n(1)`
    /// only passed by racing the immediate, backoff-free retry. The observation
    /// window below asserts, over several backoff cycles, that the settle
    /// retries are actually running (settle-only, sink still at 1) rather than
    /// re-dispatching.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_during_settle_retry_then_reopen_replays() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        // Sustain the refusal until shutdown: the settle can never succeed
        // in-process, so the row stays pending (never deleted) however long we
        // wait before shutting down.
        let fp = Some(FailpointConfig::first_n(
            Failpoint::SettleRejectOnce,
            u64::MAX,
        ));
        let (port, app, serve_handle) = spawn_controlled_fp(&dir.0, fp, None).await;
        let sink = spawn_sink().await;
        ingest_logs(port, &p.token, 1);

        // Short bounded backoff so several settle-only retries complete within
        // the observation window below.
        let mut cfg = settle_cfg();
        cfg.backoff_min = Duration::from_millis(10);
        cfg.backoff_max = Duration::from_millis(20);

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

        // One physical send before shutdown: the dispatch itself. Settle-only
        // retries never touch the sink.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while sink.requests.load(Ordering::SeqCst) < 1 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            sink.requests.load(Ordering::SeqCst),
            1,
            "one physical send before shutdown"
        );

        // Bounded observable wait: across several backoff cycles the consumer
        // must keep settling only (the sink stays at exactly 1) while the row
        // stays unsettled. This proves the retry is actually pending rather
        // than re-dispatching, and does not depend on a single sleep.
        let observe = std::time::Instant::now() + Duration::from_millis(250);
        let mut retried = false;
        while std::time::Instant::now() < observe {
            let batches = app.logs().read(0, usize::MAX).unwrap();
            assert_eq!(batches.len(), 1, "the row must not be retired in-process");
            assert_eq!(
                batches[0].outcome, None,
                "the settle must stay refused in-process"
            );
            assert_eq!(
                sink.requests.load(Ordering::SeqCst),
                1,
                "no in-process redispatch while the settle retries"
            );
            retried = true;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(retried, "the observation window must actually run");

        // Capture the durable identity and payload of the unsettled row.
        let before = app.logs().read(0, usize::MAX).unwrap();
        let (batch_id, payload) = (before[0].batch_id, before[0].payload.clone());

        // Bounded shutdown during the retry: exits promptly, never re-sends.
        let t0 = std::time::Instant::now();
        let _ = tx.send(true);
        let stats = tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("shutdown must be bounded")
            .unwrap();
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "shutdown must exit promptly"
        );
        assert_eq!(
            sink.requests.load(Ordering::SeqCst),
            1,
            "no redispatch on shutdown"
        );
        assert_eq!(stats.dispatched, 1);
        // The retry loop really ran: both the immediate settle and at least one
        // backed-off retry were refused before shutdown.
        assert!(
            stats.settle_retries >= 2,
            "expected >= 2 settle refusals before shutdown, got {stats:?}"
        );

        // The original row is retained, still unsettled, with the same durable
        // identity and payload.
        let batches = app.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].outcome, None);
        assert_eq!(batches[0].batch_id, batch_id);
        assert_eq!(batches[0].payload, payload);

        // Reopen without the failpoint: restart replay re-dispatches the
        // unsettled batch exactly once (crash/restart ambiguity — the only safe
        // path after an in-process settle was interrupted by shutdown).
        serve_handle.abort();
        let _ = serve_handle.await; // drop the serve task's Arc
        drop(app);
        let app2 = Arc::new(App::open(&dir.0, Config::default()).unwrap());

        // The same stable identity and payload survive the reopen.
        let reopened = app2.logs().read(0, usize::MAX).unwrap();
        assert_eq!(reopened.len(), 1);
        assert_eq!(reopened[0].batch_id, batch_id);
        assert_eq!(reopened[0].payload, payload);

        let sink2 = spawn_sink().await;
        let url2 = format!("http://127.0.0.1:{}/v1/logs", sink2.port);
        let stats2 = run_to_drain(&app2, url2).await;
        assert_eq!(
            sink2.requests.load(Ordering::SeqCst),
            1,
            "restart replays the unsettled batch once"
        );
        assert_eq!(stats2.dispatched, 1);
        assert_eq!(stats2.retired, 1, "the replayed batch is retired");
        assert!(drained(app2.logs().as_ref()));
    }

    // -----------------------------------------------------------------------
    // S4b: durable ambiguity (C17′, G1). A first ambiguous reply is durably
    // marked before the batch is retried or held; a refusal retries only the
    // mark; a fault parks; the mark is scoped and idempotent.
    // -----------------------------------------------------------------------

    /// B1: a lost reply marks the ambiguity durably (flags 3); a later revoke
    /// holds the row without touching the flags, and nothing is sent again.
    /// The mark-refusal failpoint widens the window between the first send and
    /// the durable mark so the revoke deterministically lands while the
    /// consumer is off the network retrying only the mark.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lost_reply_then_revoke_hold_keeps_flags() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::first_n(Failpoint::MarkRejectOnce, 3));
        let (port, app, serve_handle) = spawn_controlled_fp(&dir.0, fp, None).await;
        let sink = spawn_sink().await;
        *sink.mode.lock().await = SinkMode::DropReply;
        ingest_logs(port, &p.token, 1);

        let mut cfg = settle_cfg();
        cfg.backoff_min = Duration::from_millis(100);
        cfg.backoff_max = Duration::from_millis(200);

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

        // Wait for the single dispatch (lost reply -> ambiguous, then mark
        // refusals), then revoke+hold while the mark is still being retried.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while sink.requests.load(Ordering::SeqCst) < 1 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(sink.requests.load(Ordering::SeqCst), 1);
        let owner = Key::from_token(&p.owner_token).unwrap();
        app.revoke_and_hold(&owner, &p.tenant, &p.credential_id)
            .unwrap();

        // The mark eventually lands on the now-held row (auth_hold irrelevant);
        // the held row is then skipped, never re-sent.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let batches = app.logs().read(0, usize::MAX).unwrap();
            if batches.len() == 1
                && batches[0].auth_hold
                && batches[0].flags & (FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK)
                    == FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "held row never marked"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = tx.send(true);
        let stats = handle.await.unwrap();

        let batches = app.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches.len(), 1);
        assert!(batches[0].auth_hold, "revoke must hold the row");
        assert_eq!(batches[0].outcome, None);
        assert_eq!(
            batches[0].flags,
            FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK
        );
        // 0 sends after the revoke.
        assert_eq!(sink.requests.load(Ordering::SeqCst), 1);
        assert_eq!(stats.ambiguous, 1);
        assert!(stats.mark_retries >= 3, "mark must be retried: {stats:?}");

        // Reopen: the durable mark survives, the row stays held.
        serve_handle.abort();
        let _ = serve_handle.await;
        drop(app);
        let app2 = Arc::new(App::open(&dir.0, Config::default()).unwrap());
        let reopened = app2.logs().read(0, usize::MAX).unwrap();
        assert_eq!(reopened.len(), 1);
        assert!(reopened[0].auth_hold);
        assert_eq!(reopened[0].outcome, None);
        assert_eq!(
            reopened[0].flags,
            FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK
        );
    }

    /// B2: an owned child is SIGKILLed between the durable mark and the retry;
    /// the credential is then revoked through the Authority alone (App closed),
    /// and reopening the App runs `reconcile_holds` to hold the committed batch
    /// while the durable ambiguity flags survive the crash. The owned child is
    /// killed and reaped on every path, marker reached or not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lost_reply_crash_then_offline_revoke() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let (port, app, serve_handle) = spawn_controlled_fp(&dir.0, None, None).await;
        ingest_logs(port, &p.token, 1);
        // Release the exclusive SQLite locks so the crash child can open them.
        serve_handle.abort();
        let _ = serve_handle.await;
        drop(app);

        let barrier = dir.0.join("mark-barrier");
        std::fs::create_dir_all(&barrier).unwrap();
        let sink = spawn_sink().await;
        *sink.mode.lock().await = SinkMode::DropReply;
        let sink_url = format!("http://127.0.0.1:{}/v1/logs", sink.port);

        let mut guard = ChildGuard(
            std::process::Command::new(env!("CARGO_BIN_EXE_consumer-crash-child"))
                .arg(&dir.0)
                .arg(&sink_url)
                .arg(&barrier)
                .spawn()
                .expect("spawn consumer crash child"),
        );

        // Bounded wait for the mark-after-commit pause, then kill+reap BEFORE
        // asserting, so a missing marker cannot leak the child.
        let marker = barrier.join("mark_after_commit.reached");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !marker.exists() && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let reached = marker.exists();
        let _ = guard.kill(); // kill between the durable mark and the retry
        assert!(reached, "mark pause failpoint never reached");

        // Offline revoke: authority-only, with the App closed. Reopening then
        // runs reconcile_holds and holds the committed batch.
        let owner = Key::from_token(&p.owner_token).unwrap();
        {
            let auth = Authority::open(&dir.0, false).unwrap();
            auth.revoke(&owner, &p.tenant, &p.credential_id).unwrap();
        }
        let app2 = Arc::new(App::open(&dir.0, Config::default()).unwrap());

        let batches = app2.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches.len(), 1);
        assert!(batches[0].auth_hold, "reconcile_holds must hold the row");
        assert_eq!(batches[0].state, BatchState::Held);
        assert_eq!(batches[0].outcome, None);
        assert_eq!(
            batches[0].flags,
            FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK,
            "the durable mark must survive the crash"
        );
        // Exactly one send ever (the lost reply); nothing after the crash.
        assert_eq!(sink.requests.load(Ordering::SeqCst), 1);
    }

    /// B3: a lost reply marks the ambiguity; a later success landing on an
    /// authority-held row keeps the ambiguity flags plus the revoked flag (7).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lost_reply_then_success_on_held() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::first_n(Failpoint::SettleRejectOnce, 4));
        let (port, app) = spawn_with_failpoint(&dir.0, fp, None).await;
        let sink = spawn_sink().await;
        // Exactly one lost reply (ambiguous), then a full success.
        *sink.mode.lock().await = SinkMode::DropFirstThenPartial(0);
        ingest_logs(port, &p.token, 1);

        let mut cfg = settle_cfg();
        cfg.backoff_min = Duration::from_millis(50);
        cfg.backoff_max = Duration::from_millis(100);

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

        // Two sends: the lost reply and the success. The accepted settle is now
        // being refused (SettleRejectOnce), off the network.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while sink.requests.load(Ordering::SeqCst) < 2 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(sink.requests.load(Ordering::SeqCst), 2);
        // For the failure report only: the sink counts request two before it
        // replies, so the hold can reach the writer on either side of settle.
        let observed_two = std::time::Instant::now();

        // Revoke+hold while the accepted settle is still backing off.
        let owner = Key::from_token(&p.owner_token).unwrap();
        let held = app
            .revoke_and_hold(&owner, &p.tenant, &p.credential_id)
            .unwrap();
        let revoked_after = observed_two.elapsed();

        // The settle eventually records accepted+hold with the ambiguity flags
        // plus the revoked-after-dispatch flag: 1|2|4 == 7.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let batches = app.logs().read(0, usize::MAX).unwrap();
            if batches.len() == 1
                && batches[0].outcome == Some(Outcome::Accepted)
                && batches[0].auth_hold
            {
                assert_eq!(
                    batches[0].flags,
                    FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK | FLAG_REVOKED_AFTER_DISPATCH
                );
                break;
            }
            if std::time::Instant::now() >= deadline {
                // Format the rows before shutdown: the consumer may still move.
                let rows: Vec<_> = batches
                    .iter()
                    .map(|b| (b.outcome, b.auth_hold, b.flags))
                    .collect();
                let requests = sink.requests.load(Ordering::SeqCst);
                let _ = tx.send(true);
                let stats = tokio::time::timeout(Duration::from_secs(2), handle).await;
                panic!(
                    "settle did not record accepted+hold\n\
                     observed request two through revoke_and_hold: {revoked_after:?}; \
                     held count: {held}\n\
                     pre-shutdown: sink requests: {requests}; durable row count: {}; \
                     rows (outcome, auth_hold, flags): {rows:?}\n\
                     post-shutdown consumer stats (2s bound): {stats:?}",
                    rows.len()
                );
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = tx.send(true);
        let stats = handle.await.unwrap();
        assert_eq!(
            sink.requests.load(Ordering::SeqCst),
            2,
            "no redispatch: lost reply + success only"
        );
        assert_eq!(stats.ambiguous, 1);
        assert_eq!(stats.dispatched, 1);
        assert_eq!(stats.retired, 0, "held accepted row is not retired");
        assert!(stats.settle_retries >= 4);
    }

    /// Loopback sink for B4's ordering proof: it drops the first request (lost
    /// reply → ambiguous) and, the moment the second request arrives, snapshots
    /// the row's delivery flags before responding with a clean 200. The
    /// snapshot is deterministic — it is read inside the sink's request-2
    /// handler, so it cannot be lost to a consumer-vs-test polling race.
    async fn b4_sink_snapshot(app: &App) -> (u16, Arc<AtomicU32>, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let requests = Arc::new(AtomicUsize::new(0));
        let flags_at_second = Arc::new(AtomicU32::new(u32::MAX)); // sentinel
        let (req2, flags2) = (requests.clone(), flags_at_second.clone());
        let log = app.logs().clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let (req, flags, log) = (req2.clone(), flags2.clone(), log.clone());
                tokio::spawn(async move {
                    let Some(_body) = read_request(&mut stream).await else {
                        return;
                    };
                    let n = req.fetch_add(1, Ordering::SeqCst) + 1;
                    if n == 1 {
                        return; // lost reply: no response
                    }
                    if n == 2 {
                        // Deterministic observation: the mark must already be
                        // durable when this second request reaches the sink.
                        let b = log.read(0, usize::MAX).unwrap();
                        flags.store(b[0].flags, Ordering::SeqCst);
                    }
                    let _ = write_response(&mut stream, 200, None, &encode_logs_response(0)).await;
                });
            }
        });
        (port, flags_at_second, requests)
    }

    /// B4 (part 1): N ambiguity-mark refusals retry only the mark — never a
    /// redispatch — and the batch is re-dispatched only once the mark is
    /// durable. The sink snapshots the flags at the moment request two arrives,
    /// so the durable-mark-before-redispatch ordering is proven, not raced.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn mark_reject_once_blocks_redispatch() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::first_n(Failpoint::MarkRejectOnce, 3));
        let (port, app) = spawn_with_failpoint(&dir.0, fp, None).await;
        // One lost reply (ambiguous), then a full success on the re-dispatch.
        ingest_logs(port, &p.token, 1);

        let (sport, flags_at_second, requests) = b4_sink_snapshot(&app).await;
        let url = format!("http://127.0.0.1:{sport}/v1/logs");
        let stats = run_to_drain_cfg(&app, url, settle_cfg()).await;

        // Exactly two sends: the lost reply and, only after the mark is
        // durable, the re-dispatched success. The three mark refusals never
        // touched the network.
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        // Ordering proof: when request two reached the sink, the row already
        // carried AMBIGUOUS_ATTEMPT | POSSIBLY_IN_SINK (3).
        assert_eq!(
            flags_at_second.load(Ordering::SeqCst),
            FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK,
            "the second request must arrive only after the durable mark"
        );
        assert_eq!(stats.ambiguous, 1);
        assert_eq!(stats.dispatched, 1);
        assert_eq!(stats.retired, 1, "the success is retired");
        assert!(stats.mark_retries >= 3, "mark must be retried: {stats:?}");
        assert_eq!(stats.faulted, 0);
        assert!(drained(app.logs().as_ref()));
    }

    /// B4 (part 2): a commit fault during the ambiguity mark parks only the
    /// logs consumer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn mark_fault_parks_consumer() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::at(Failpoint::ProgressCommitError, 1));
        let (port, app) = spawn_with_failpoint(&dir.0, fp, None).await;
        let sink = spawn_sink().await;
        *sink.mode.lock().await = SinkMode::DropReply;
        ingest_logs(port, &p.token, 1);

        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let (_tx, rx) = watch::channel(false);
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
            .expect("consumer should park on the mark fault")
            .unwrap();
        assert_eq!(stats.faulted, 1, "{stats:?}");
        assert!(app.logs().stats().faulted, "partition latched faulted");
        assert_eq!(
            sink.requests.load(Ordering::SeqCst),
            1,
            "one dispatch before the fault"
        );
        let batches = app.logs().read(0, usize::MAX).unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].outcome, None);
    }

    /// G2: a faulted partition reports `faulted: true` and `complete: false` in
    /// a single status snapshot — completeness accounts for the fault, not just
    /// quarantines and holds (C15).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn faulted_partition_status_is_incomplete() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::at(Failpoint::ProgressCommitError, 1));
        let (port, app) = spawn_with_failpoint(&dir.0, fp, None).await;
        let sink = spawn_sink().await;
        *sink.mode.lock().await = SinkMode::DropReply;
        ingest_logs(port, &p.token, 1);

        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let (_tx, rx) = watch::channel(false);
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
            .expect("consumer parks on the mark fault")
            .unwrap();
        assert_eq!(stats.faulted, 1, "{stats:?}");
        assert!(app.logs().stats().faulted);

        // Single snapshot while faulted (headless: no visibility declared).
        let v = json_value(&request(
            port,
            "GET",
            "/v1/status",
            b"",
            &[("authorization", bearer(&p.token))],
        ));
        let logs = &v["signals"]["logs"];
        assert_eq!(logs["committed"].as_i64(), Some(1));
        assert!(logs["faulted"].as_bool().unwrap(), "faulted in status");
        assert_eq!(
            logs["completeness"].as_str(),
            Some("partial"),
            "a fault forces incomplete (C15)"
        );
        assert_eq!(logs["queryable"], serde_json::Value::Null);
        assert_eq!(logs["queryable_basis"].as_str(), Some("unknown"));
    }

    /// Disposable negative control for the B2 child-leak fix: with no committed
    /// batch the crash child never dispatches, so the `MarkAfterCommit` marker
    /// is never created. The bounded wait then kills and reaps the owned child
    /// on the missing-marker path, and the SIGKILL exit status proves the child
    /// was still alive and has now been reaped — no leak.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn crash_child_reaped_when_marker_missing() {
        let dir = TempDir::new();
        let _p = provision(&dir.0, Capture::Full);
        // Open (and drop) the App so the logs.sqlite exists, but ingest
        // nothing: the child's consumer polls an empty log forever and never
        // dispatches, so the mark-after-commit barrier is never reached.
        let (_port, app, serve_handle) = spawn_controlled_fp(&dir.0, None, None).await;
        serve_handle.abort();
        let _ = serve_handle.await;
        drop(app);

        let barrier = dir.0.join("mark-barrier");
        std::fs::create_dir_all(&barrier).unwrap();

        let mut guard = ChildGuard(
            std::process::Command::new(env!("CARGO_BIN_EXE_consumer-crash-child"))
                .arg(&dir.0)
                .arg("http://127.0.0.1:9/v1/logs") // never reached: nothing to send
                .arg(&barrier)
                .spawn()
                .expect("spawn consumer crash child"),
        );

        let marker = barrier.join("mark_after_commit.reached");
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while !marker.exists() && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            !marker.exists(),
            "negative control: marker must never appear with no committed batch"
        );

        // The missing-marker path must kill and reap the child. A SIGKILL exit
        // signal proves the child was still alive at kill time and that wait()
        // reaped it: no process is left alive.
        let status = guard.kill().expect("owned child must be reaped");
        assert_eq!(
            status.signal(),
            Some(9), // SIGKILL
            "child must be SIGKILLed and reaped, not left alive"
        );
    }

    /// C6: refuse the k-th settle (`SettleRejectOnce` at k, for k = 2..=4)
    /// among 4 tenants × 2 rows with no per-tenant delay. The deferred settle
    /// must advance past the refused row so the second row is dispatched and
    /// the refused row is never re-read: each row is delivered exactly once.
    ///
    /// The no-delay + at-k shape is the negative control for the mutant that
    /// drops the `after_seq` advance on a deferred settle: the refusal lands on
    /// a result collected by `try_join_next`, so the deferred (still-open) row
    /// is re-read by `fill` in the same tick and delivered a second time — a
    /// duplicate the test detects by stable record identity, not by counters.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn c6_settle_reject_once_under_concurrency() {
        for k in 2..=4u64 {
            let dir = TempDir::new();
            let p = provision(&dir.0, Capture::Full);
            let fp = Some(FailpointConfig::at(Failpoint::SettleRejectOnce, k));
            let (port, app) = spawn_with_failpoint(&dir.0, fp, None).await;
            let mut tokens = vec![p.token.clone()];
            for name in ["b", "c", "d"] {
                let (t, _) = provision_second_tenant(&app, &p.owner_token, name).await;
                tokens.push(t);
            }
            for t in &tokens {
                ingest_logs(port, t, 2);
            }
            let sink = spawn_routing_sink().await;
            let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
            let stats = run_to_drain_cfg(&app, url, s4c_cfg(4)).await;

            assert_eq!(stats.retired, 8, "k={k}: all eight accepted: {stats:?}");
            assert!(
                stats.settle_retries >= 1,
                "k={k}: refusal counted: {stats:?}"
            );
            assert_eq!(stats.faulted, 0);
            // Identity first, not counters: a duplicate delivery (the same
            // stamped batch re-sent) is the hazard; assert it before the
            // per-tenant attempt counts so the mutant fails on identity.
            let ids: Vec<String> = sink
                .received()
                .await
                .iter()
                .map(|b| record_id_of_request(b).expect("stamped record id"))
                .collect();
            assert_eq!(ids.len(), 8, "k={k}: exactly 8 deliveries total");
            let unique: std::collections::HashSet<&str> = ids.iter().map(|s| s.as_str()).collect();
            assert_eq!(
                unique.len(),
                ids.len(),
                "k={k}: no duplicate delivery by identity"
            );
            for name in ["alpha", "b", "c", "d"] {
                assert_eq!(
                    sink.attempts(name).await,
                    2,
                    "k={k}: {name} delivered each of its 2 rows exactly once"
                );
                assert_eq!(sink.ok(name).await, 2, "k={k}: {name} accepted both rows");
            }
            assert!(drained(app.logs().as_ref()));
        }
    }

    /// Finding 2: a transient tenant-discovery read failure must keep scheduler
    /// state — it is never treated as an empty tenant set. While a batch is in
    /// flight, `open_tenants` fails once; the consumer counts the error, skips
    /// dispatch for that tick, and the in-flight batch is delivered exactly
    /// once (never re-dispatched, never lost, never a fault).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn discovery_failure_keeps_in_flight_state() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::at(Failpoint::OpenTenantsError, 2));
        let (port, app) = spawn_with_failpoint(&dir.0, fp, None).await;
        let sink = spawn_routing_sink().await;
        // Hold the batch in flight long enough for the 2nd discovery read
        // (the next loop tick) to fail while it is still dispatched, but well
        // under request_timeout (300ms) so the reply is not lost to a timeout.
        sink.set_delay("alpha", Duration::from_millis(150)).await;
        ingest_logs(port, &p.token, 1);

        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let stats = run_to_drain_cfg(&app, url, s4c_cfg(4)).await;

        assert_eq!(
            sink.attempts("alpha").await,
            1,
            "no redispatch on a discovery error"
        );
        assert_eq!(stats.retired, 1, "no loss");
        assert_eq!(stats.faulted, 0, "a discovery error is not a fault");
        assert!(stats.log_errors >= 1, "discovery error counted: {stats:?}");
        assert!(drained(app.logs().as_ref()));
    }

    /// C7: `ProgressCommitError` while 4 batches are in flight. No new dispatch
    /// happens after the fault, the consumer parks, and after restart only the
    /// 4 in-flight batches are duplicated (visible by stable record ID).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn c7_fault_parks_with_in_flight() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let fp = Some(FailpointConfig::at(Failpoint::ProgressCommitError, 1));
        let (port, app, serve_handle) = spawn_controlled_fp(&dir.0, fp, None).await;
        let mut tokens = vec![p.token.clone()];
        for name in ["b", "c", "d"] {
            let (t, _) = provision_second_tenant(&app, &p.owner_token, name).await;
            tokens.push(t);
        }
        for t in &tokens {
            ingest_logs(port, t, 2);
        }
        let sink = spawn_routing_sink().await;
        for name in ["alpha", "b", "c", "d"] {
            sink.set_delay(name, Duration::from_millis(100)).await;
        }
        let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
        let (_tx, rx) = watch::channel(false);
        let handle = tokio::spawn(consumer::run(
            Signal::Logs,
            app.logs().clone(),
            app.authority().clone(),
            url,
            s4c_cfg(4),
            rx,
        ));

        // The first settle (after the in-flight batch completes) faults the
        // partition; the consumer parks with 4 dispatched and no 5th dispatch.
        let stats = tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("consumer parks on the fault")
            .unwrap();
        assert_eq!(stats.faulted, 1, "{stats:?}");
        assert_eq!(stats.retired, 0, "nothing settled before the fault");
        assert_eq!(
            sink.received().await.len(),
            4,
            "4 dispatched, no dispatch after the fault"
        );

        // Reopen without the failpoint: all 8 deliver; only the 4 in-flight are
        // duplicated (they were never settled before the fault).
        serve_handle.abort();
        let _ = serve_handle.await;
        drop(app);
        let app2 = Arc::new(App::open(&dir.0, Config::default()).unwrap());
        let fresh = spawn_routing_sink().await;
        let url2 = format!("http://127.0.0.1:{}/v1/logs", fresh.port);
        let stats2 = run_to_drain_cfg(&app2, url2, s4c_cfg(4)).await;
        assert_eq!(stats2.retired, 8, "no acknowledged loss: {stats2:?}");

        let in_flight_ids: std::collections::HashSet<String> = sink
            .received()
            .await
            .iter()
            .filter_map(|b| record_id_of_request(b))
            .collect();
        let fresh_ids: Vec<String> = fresh
            .received()
            .await
            .iter()
            .filter_map(|b| record_id_of_request(b))
            .collect();
        assert_eq!(in_flight_ids.len(), 4, "exactly 4 batches in flight");
        assert_eq!(fresh_ids.len(), 8, "8 deliveries on the fresh sink");
        let duplicated = fresh_ids
            .iter()
            .filter(|id| in_flight_ids.contains(id.as_str()))
            .count();
        assert_eq!(duplicated, 4, "duplicates limited to the in-flight batches");
    }

    /// C10: SIGKILL with 4 in flight across tenants. The log reopens clean
    /// (S4a conservation), nothing acknowledged is lost, and only the 4
    /// in-flight batches are duplicated on replay.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn c10_kill_mid_drain_reopens() {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let owner = Key::from_token(&p.owner_token).unwrap();
        let mut tokens = vec![p.token.clone()];
        {
            let auth = Authority::open(&dir.0, false).unwrap();
            for name in ["b", "c", "d"] {
                auth.create_tenant(
                    &owner,
                    TenantConfig {
                        tenant: name.to_string(),
                        capture: Capture::Full,
                    },
                )
                .unwrap();
                let cred = auth
                    .issue(
                        &owner,
                        name,
                        CredentialConfig {
                            service: "svc".into(),
                            permissions: vec![Action::IngestLogs, Action::IngestSpans],
                        },
                    )
                    .unwrap();
                tokens.push(cred.token);
            }
        }

        let sink = spawn_routing_sink().await;
        // Long delay: the 4 in-flight hold until well after the kill, so no
        // completion (or timeout-then-retry) can dispatch a 5th request before
        // the process is SIGKILLed.
        for name in ["alpha", "b", "c", "d"] {
            sink.set_delay(name, Duration::from_secs(10)).await;
        }
        let port = free_port();
        let mut guard = ChildGuard(
            std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"))
                .arg("serve")
                .arg(&dir.0)
                .env("OBSERVE_LISTEN", format!("127.0.0.1:{port}"))
                .env(
                    "OBSERVE_SINK_LOGS",
                    format!("http://127.0.0.1:{}/v1/logs", sink.port),
                )
                .env("OBSERVE_STAMP_IDENTITY", "1")
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap(),
        );
        wait_connect(port);

        for t in &tokens {
            ingest_logs(port, t, 2);
        }

        // Wait for 4 in flight (one per tenant), then SIGKILL.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while sink.received().await.len() < 4 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(sink.received().await.len(), 4, "4 in flight at the kill");
        guard.kill().expect("reap the observe child");

        // Reopen clean, then re-drain: nothing acknowledged is lost.
        let app = Arc::new(App::open(&dir.0, Config::default()).unwrap());
        let fresh = spawn_routing_sink().await;
        let url = format!("http://127.0.0.1:{}/v1/logs", fresh.port);
        let stats = run_to_drain_cfg(&app, url, s4c_cfg(4)).await;
        assert_eq!(stats.retired, 8, "no acknowledged loss: {stats:?}");

        let in_flight_ids: std::collections::HashSet<String> = sink
            .received()
            .await
            .iter()
            .filter_map(|b| record_id_of_request(b))
            .collect();
        let fresh_ids: Vec<String> = fresh
            .received()
            .await
            .iter()
            .filter_map(|b| record_id_of_request(b))
            .collect();
        assert_eq!(
            in_flight_ids.len(),
            4,
            "4 batches were in flight at the kill"
        );
        assert_eq!(fresh_ids.len(), 8, "8 deliveries after reopen");
        let duplicated = fresh_ids
            .iter()
            .filter(|id| in_flight_ids.contains(id.as_str()))
            .count();
        assert_eq!(duplicated, 4, "duplicates limited to the in-flight batches");
    }
}

// ---------------------------------------------------------------------------
// S5: outside sampler (TEST-060) — poll `GET /v1/status` every 50 ms as each
// tenant while the consumer drains, then reconcile against recoverable durable
// state, the synthetic sink's evidence, and recorded dispositions.
// ---------------------------------------------------------------------------

/// One status sample plus the independent sink evidence that existed when the
/// response was taken (R1): a snapshot of the sink's delivered body seqs and
/// the tenant's acknowledged log-ingest count bracketing the request. Nothing
/// here borrows later evidence, so an overclaim ahead of the sink is caught.
struct StatusSample {
    json: serde_json::Value,
    /// Sink body seqs that had been answered 200 as of this sample.
    delivered: HashSet<u64>,
    /// Logs acknowledged (ingest returned 200) before the request / after the
    /// response, for this tenant.
    acked_before: u64,
    acked_after: u64,
    /// The spans gap-close flag observed just after this response: false means
    /// the direct settle of spans 1 and 2 had not started, so `indexed` must
    /// still be the gap value (0); true means the settle started, so `indexed`
    /// is 0 or the final 4. Snapshotting it after the response (like `acked`)
    /// makes the before/after boundary race-free.
    spans_settled: bool,
}

/// Poll `GET /v1/status` every 50 ms as one tenant until `stop` flips true,
/// snapshotting the sink's delivered evidence, the tenant's acknowledged count
/// and the spans settle flag around each response. The blocking raw-HTTP
/// `request` runs on the blocking pool (`spawn_blocking`) so a sampling poll can
/// never pin a worker thread and starve the intake server, sink or consumer
/// sharing the runtime.
async fn sample_status(
    port: u16,
    token: String,
    stop: watch::Receiver<bool>,
    sink: Arc<RoutingSink>,
    acked: Arc<AtomicU64>,
    spans_settled: Arc<AtomicBool>,
) -> Vec<StatusSample> {
    let mut out = Vec::new();
    loop {
        if *stop.borrow() {
            break;
        }
        let acked_before = acked.load(Ordering::SeqCst);
        let token = token.clone();
        let r = tokio::task::spawn_blocking(move || {
            request(
                port,
                "GET",
                "/v1/status",
                b"",
                &[("authorization", bearer(&token))],
            )
        })
        .await
        .expect("sampler request panicked");
        assert_eq!(r.status, 200, "sampler status request");
        let delivered: HashSet<u64> = sink.delivered_seqs().await.into_iter().collect();
        let acked_after = acked.load(Ordering::SeqCst);
        let spans_settled = spans_settled.load(Ordering::SeqCst);
        out.push(StatusSample {
            json: json_value(&r),
            delivered,
            acked_before,
            acked_after,
            spans_settled,
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    out
}

/// Ingest one synthetic batch with bounded backpressure retry (B3). A 503 is a
/// legitimate backpressure reply (admission/status bound): it is retried a
/// bounded number of times and never silently masked. The blocking POST runs on
/// the blocking pool, never the async test task.
async fn ingest_retry(
    port: u16,
    token: String,
    seq: u64,
    post: fn(u16, &str, Vec<u8>) -> Response,
    body: Vec<u8>,
) {
    for attempt in 0..10u64 {
        let token = token.clone();
        let body = body.clone();
        let r = tokio::task::spawn_blocking(move || post(port, &token, body))
            .await
            .expect("ingest POST panicked");
        if r.status == 200 {
            return;
        }
        assert_eq!(
            r.status, 503,
            "ingest {seq}: unexpected status {}",
            r.status
        );
        tokio::time::sleep(Duration::from_millis(10 * (attempt + 1))).await;
    }
    panic!("ingest {seq}: 503 persisted after 10 attempts");
}

async fn ingest_log_retry(port: u16, token: String, seq: u64) {
    ingest_retry(
        port,
        token,
        seq,
        post_logs,
        logs_request(vec![make_log(seq)], vec![]),
    )
    .await;
}

async fn ingest_span_retry(port: u16, token: String, seq: u64) {
    ingest_retry(
        port,
        token,
        seq,
        post_spans,
        traces_request(vec![make_span(seq)], vec![]),
    )
    .await;
}

/// Verify one status sample against the independent evidence that existed when
/// it was taken (R1): the sample's own delivered snapshot plus static held
/// rows, and the tenant's acknowledged ingest count. `evidence` is `None` for
/// an undeclared signal with no sink (positions/visibility only).
fn verify_sample(
    sample: &StatusSample,
    tenant: u64,
    signal: &str,
    visibility: VisibilityContract,
    evidence: Option<&HashSet<u64>>,
    seq_of_tenant_seq: &dyn Fn(u64) -> u64,
    max_committed: i64,
) -> Result<(), String> {
    if sample.json["tenant"].as_u64() != Some(tenant) {
        return Err(format!("tenant mismatch: {:?}", sample.json["tenant"]));
    }
    let g = &sample.json["signals"][signal];
    let committed = g["committed"].as_i64().ok_or("missing committed")?;
    let indexed = g["indexed"].as_i64().ok_or("missing indexed")?;
    if indexed < 0 || committed < 0 {
        return Err("negative position".into());
    }
    if indexed > committed {
        return Err(format!("indexed {indexed} > committed {committed}"));
    }
    if committed > max_committed {
        return Err(format!("committed {committed} overclaims {max_committed}"));
    }
    // Sequential ingestion commits at most one batch that is acknowledged but
    // not yet counted, so committed is bounded by the bracketing acks (R1).
    if signal == "logs" {
        if (sample.acked_before as i64) > committed {
            return Err(format!(
                "committed {committed} below acked-before {}",
                sample.acked_before
            ));
        }
        if committed > (sample.acked_after as i64) + 1 {
            return Err(format!(
                "committed {committed} above acked-after {} + 1",
                sample.acked_after
            ));
        }
    }
    match visibility {
        VisibilityContract::AdapterDeclaredSyncVisible => {
            if g["queryable"].as_i64() != Some(indexed) {
                return Err("declared queryable != indexed".into());
            }
            if g["queryable_basis"].as_str() != Some("adapter_declared_sync_visible") {
                return Err("wrong declared basis".into());
            }
        }
        VisibilityContract::Unknown => {
            if !g["queryable"].is_null() {
                return Err("undeclared queryable is not null".into());
            }
            if g["queryable_basis"].as_str() != Some("unknown") {
                return Err("wrong unknown basis".into());
            }
        }
    }
    if let Some(ev) = evidence {
        // Every sequence at or below `indexed` must be explained by this
        // sample's own evidence. A wrong max-settled index (or the declared
        // `indexed = committed` overclaim) would cite a gap sequence the sink
        // has not answered yet.
        for t in 1..=indexed {
            let body = seq_of_tenant_seq(t as u64);
            if !ev.contains(&body) {
                return Err(format!("indexed {t} (body {body}) unjustified"));
            }
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_outside_sampler_reconciles() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    // Logs: a configured synthetic consumer with an explicit sync-visibility
    // declaration. Spans: no consumer -> undeclared (the mixed per-signal case).
    let cfg = Config {
        logs_sink_visibility: VisibilityContract::AdapterDeclaredSyncVisible,
        ..Config::default()
    };
    let (port, app) = spawn(&dir.0, cfg).await;
    let owner = Key::from_token(&p.owner_token).unwrap();
    app.authority()
        .create_tenant(
            &owner,
            TenantConfig {
                tenant: "beta".into(),
                capture: Capture::Full,
            },
        )
        .unwrap();
    let b1 = app
        .authority()
        .issue(
            &owner,
            "beta",
            CredentialConfig {
                service: "svc".into(),
                permissions: vec![Action::IngestLogs, Action::IngestSpans],
            },
        )
        .unwrap();
    let (alpha_id, _) = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap();
    let (beta_id, _) = app.authority().resolve("beta", &b1.id).unwrap();

    // --- Pre-sampler setup (deterministic, before the consumer and samplers).
    // Beta rows 101..103 (tenant_seq 1..3) are ingested now; 104,105 are
    // ingested *during* sampling. The sink holds the reply for 104, so after
    // 101..103 settle the consumer parks on 104 while committed is already 5:
    // a committed-but-unindexed prefix (indexed 3) produced by real consumer
    // behaviour, not a direct settle.
    for seq in [101u64, 102, 103] {
        ingest_log_retry(port, b1.token.clone(), seq).await;
    }

    // Alpha spans 1..4 with no consumer; settle 3,4 first (sparse out-of-order)
    // so indexed stays 0 while committed is 4.
    for seq in 1..=4u64 {
        ingest_span_retry(port, p.token.clone(), seq).await;
    }
    let span_batches = app.spans().read(0, usize::MAX).unwrap();
    assert_eq!(span_batches.len(), 4);
    for b in span_batches.iter().filter(|b| b.tenant_seq >= 3) {
        app.spans()
            .settle(b.position, &b.batch_id, Settlement::accepted())
            .unwrap();
    }
    // Sparse out-of-order settlement is verified directly (deterministic, no
    // concurrent writer yet): 3 and 4 are settled but 1 and 2 remain open, so
    // committed is 4 while indexed stays at the gap, 0.
    let spans_mid = app
        .spans()
        .tenant_status(alpha_id, 1_600_000_000_000_000_000i64)
        .unwrap();
    assert_eq!(spans_mid.committed, 4, "four spans committed");
    assert_eq!(spans_mid.indexed, 0, "spans 1,2 open hold indexed at 0");

    let sink = Arc::new(spawn_routing_sink().await);
    // Alpha log seq 1 -> partial (retained quarantine); the rest accepted. The
    // sink holds 104's reply until released, the deterministic hold window.
    sink.set_batch_mode(1, SinkMode::Partial(1)).await;
    sink.hold_reply(104).await;

    // A long request timeout so the held 104 never times out into an ambiguous
    // mark before the coordinated release (deterministic, race-free).
    let mut ccfg = s4c_cfg(4);
    ccfg.request_timeout = Duration::from_secs(5);
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.port);
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        ccfg,
        rx,
    ));

    // Per-tenant logs ack counters, advanced after each acknowledged ingest.
    let alpha_acked = Arc::new(AtomicU64::new(0));
    let beta_acked = Arc::new(AtomicU64::new(3)); // 101,102,103 pre-acked
                                                  // Set just before the direct settle of spans 1 and 2 (the gap close), so
                                                  // each sample can observe which settle phase it is in.
    let spans_settled = Arc::new(AtomicBool::new(false));

    let (stop_tx, stop_rx) = watch::channel(false);
    let alpha_sampler = tokio::spawn(sample_status(
        port,
        p.token.clone(),
        stop_rx.clone(),
        sink.clone(),
        alpha_acked.clone(),
        spans_settled.clone(),
    ));
    let beta_sampler = tokio::spawn(sample_status(
        port,
        b1.token.clone(),
        stop_rx.clone(),
        sink.clone(),
        beta_acked.clone(),
        spans_settled.clone(),
    ));

    // Phase 1: one alpha log, wait for its delivery, then a settling pause so
    // the 50 ms samplers observe the intermediate committed=1 (deterministic
    // observable progress, coordinated to avoid races).
    ingest_log_retry(port, p.token.clone(), 1).await;
    alpha_acked.fetch_add(1, Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !sink.delivered_seqs().await.contains(&1) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        sink.delivered_seqs().await.contains(&1),
        "alpha seq 1 not delivered"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Phase 2: the remaining alpha logs and beta rows 104,105.
    for seq in 2..=4u64 {
        ingest_log_retry(port, p.token.clone(), seq).await;
        alpha_acked.fetch_add(1, Ordering::SeqCst);
    }
    for seq in [104u64, 105] {
        ingest_log_retry(port, b1.token.clone(), seq).await;
        beta_acked.fetch_add(1, Ordering::SeqCst);
    }

    // Deterministic hold window: wait until 101..103 are delivered and 104 has
    // been attempted (its reply is held), so indexed is exactly 3 while
    // committed is 5. The 150 ms pause lets the sampler record this state.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let del = sink.delivered_seqs().await;
        let att = sink.attempted_seqs().await;
        if del.contains(&101) && del.contains(&102) && del.contains(&103) && att.contains(&104) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "hold window never opened"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Verify the held state directly through the log (deterministic): the held
    // 104 leaves a gap, so committed is 5 while indexed is 3 and the backlog is
    // non-zero.
    let held_st = app
        .logs()
        .tenant_status(beta_id, 1_600_000_000_000_000_000i64)
        .unwrap();
    assert_eq!(held_st.committed, 5, "all five beta rows are committed");
    assert_eq!(held_st.indexed, 3, "held 104 gaps indexed at 3");
    assert!(held_st.backlog_bytes > 0, "104/105 remain unsettled");

    // Long enough that the ~50 ms sampler records the held state several times.
    tokio::time::sleep(Duration::from_millis(400)).await;

    // Release 104 and drain to a settled state.
    sink.release(104).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !settled(app.logs().as_ref()) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(settled(app.logs().as_ref()), "drain did not settle in time");

    // Close the spans gap while samplers still run: flip the settle flag first,
    // then settle 1 and 2, so the sampler observes indexed jump 0 -> 4.
    spans_settled.store(true, Ordering::SeqCst);
    for b in span_batches.iter().filter(|b| b.tenant_seq <= 2) {
        app.spans()
            .settle(b.position, &b.batch_id, Settlement::accepted())
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(150)).await;

    let _ = tx.send(true);
    let _ = stop_tx.send(true);
    let _ = handle.await.unwrap();
    let alpha = alpha_sampler.await.unwrap();
    let beta = beta_sampler.await.unwrap();
    assert!(!alpha.is_empty() && !beta.is_empty(), "no samples");

    let identity = |t: u64| t;
    let beta_map = |t: u64| 100 + t; // 1..=5 -> 101..=105

    // Verify every sample against its OWN sink-evidence snapshot (R1), the ack
    // bound, tenant isolation and per-signal visibility. Spans have no sink, so
    // their positions are checked here (committed/visibility) and their settle
    // phase is checked against the `spans_settled` flag below.
    for s in &alpha {
        verify_sample(
            s,
            alpha_id,
            "logs",
            VisibilityContract::AdapterDeclaredSyncVisible,
            Some(&s.delivered),
            &identity,
            4,
        )
        .unwrap();
        verify_sample(
            s,
            alpha_id,
            "spans",
            VisibilityContract::Unknown,
            None,
            &identity,
            4,
        )
        .unwrap();
    }
    for s in &beta {
        verify_sample(
            s,
            beta_id,
            "logs",
            VisibilityContract::AdapterDeclaredSyncVisible,
            Some(&s.delivered),
            &beta_map,
            5,
        )
        .unwrap();
        verify_sample(
            s,
            beta_id,
            "spans",
            VisibilityContract::Unknown,
            None,
            &identity,
            0,
        )
        .unwrap();
    }

    // Spans settle-phase evidence (R1): before the gap-close flag is set, spans
    // 1 and 2 are still open, so indexed must be the gap value 0 (3 and 4 were
    // settled out of order before sampling). After the flag, spans 1 and 2 are
    // settled in two separate calls, so a sampler may observe the intermediate
    // indexed 1 (1, 3 and 4 settled, 2 open) before the final 4. Thus 0, 1 and
    // 4 are all valid, converging to 4 at the final snapshot below. This is the
    // test's own record of the direct settles, since spans have no sink to
    // justify them.
    for s in &alpha {
        let spans_idx = s.json["signals"]["spans"]["indexed"].as_i64().unwrap();
        if s.spans_settled {
            assert!(
                spans_idx == 0 || spans_idx == 1 || spans_idx == 4,
                "spans indexed {spans_idx} after gap close"
            );
        } else {
            assert_eq!(spans_idx, 0, "spans indexed {spans_idx} before gap close");
        }
    }

    // Observable committed progress per tenant: each is observed at a
    // non-final committed and at its final committed (samplers started before
    // ingestion finished).
    let logs_committed =
        |s: &StatusSample| s.json["signals"]["logs"]["committed"].as_i64().unwrap();
    assert!(
        alpha.iter().any(|s| logs_committed(s) < 4),
        "alpha committed never observed below its final 4"
    );
    assert!(
        alpha.iter().any(|s| logs_committed(s) == 4),
        "alpha committed never reached its final 4"
    );
    assert!(
        beta.iter().any(|s| logs_committed(s) < 5),
        "beta committed never observed below its final 5"
    );
    assert!(
        beta.iter().any(|s| logs_committed(s) == 5),
        "beta committed never reached its final 5"
    );

    // Monotonic per-tenant positions on both signals: `committed` and `indexed`
    // are each nondecreasing, and `indexed` never exceeds `committed`.
    for (samples, name) in [(&alpha, "alpha"), (&beta, "beta")] {
        let mut prev: HashMap<&str, (i64, i64)> = HashMap::new();
        for s in samples.iter() {
            for sig in ["logs", "spans"] {
                let g = &s.json["signals"][sig];
                let c = g["committed"].as_i64().unwrap();
                let i = g["indexed"].as_i64().unwrap();
                assert!(i <= c, "{name}.{sig} indexed never exceeds committed");
                if let Some(&(pc, pi)) = prev.get(sig) {
                    assert!(c >= pc, "{name}.{sig} committed monotonic");
                    assert!(i >= pi, "{name}.{sig} indexed monotonic");
                }
                prev.insert(sig, (c, i));
            }
        }
    }

    // Deterministic "never borrow later evidence" check (R1). While the sink
    // holds 104's reply (105 not yet dispatched), committed is already 5 but the
    // sampler's OWN delivered snapshot for that moment contains only 101..103 —
    // never 104 or 105, which the sink had not answered yet.
    let hold = beta
        .iter()
        .find(|s| {
            s.json["signals"]["logs"]["committed"].as_i64() == Some(5)
                && !s.delivered.iter().any(|&x| x == 104 || x == 105)
        })
        .expect("sampler never observed the held-back committed-but-undelivered prefix");
    let hold_delivered: HashSet<u64> = hold
        .delivered
        .iter()
        .copied()
        .filter(|&s| s > 100)
        .collect();
    assert!(
        hold_delivered.contains(&101)
            && hold_delivered.contains(&102)
            && hold_delivered.contains(&103),
        "hold-window sample lacks evidence for the settled prefix: {hold_delivered:?}"
    );
    assert!(
        !hold_delivered.contains(&104) && !hold_delivered.contains(&105),
        "hold-window sample borrowed later evidence (104/105 not yet delivered): {hold_delivered:?}"
    );
    // The sampler also observed the committed-but-unindexed prefix on the
    // declared signal: committed 5 with indexed 3 while 104 is held. (This is a
    // real overclaim detector; a declared `indexed = committed` mutant never
    // produces an indexed-3 sample.)
    assert!(
        beta.iter().any(|s| {
            s.json["signals"]["logs"]["committed"].as_i64() == Some(5)
                && s.json["signals"]["logs"]["indexed"].as_i64() == Some(3)
        }),
        "sampler never observed the committed-but-unindexed beta prefix (committed 5, indexed 3)"
    );

    // Final authoritative snapshots (after the consumer has fully stopped).
    let afinal = json_value(&request(
        port,
        "GET",
        "/v1/status",
        b"",
        &[("authorization", bearer(&p.token))],
    ));
    let bfinal = json_value(&request(
        port,
        "GET",
        "/v1/status",
        b"",
        &[("authorization", bearer(&b1.token))],
    ));

    // Final reconciliation: alpha (partial quarantine is a terminal settle).
    let al = &afinal["signals"]["logs"];
    assert_eq!(al["committed"].as_i64().unwrap(), 4);
    assert_eq!(al["indexed"].as_i64().unwrap(), 4);
    assert_eq!(al["completeness"].as_str().unwrap(), "partial");
    assert_eq!(al["quarantined"]["partial"].as_i64().unwrap(), 1);
    assert_eq!(al["rejected"].as_i64().unwrap(), 0);
    assert_eq!(al["held"]["count"].as_i64().unwrap(), 0);
    assert!(!al["faulted"].as_bool().unwrap());

    // Final reconciliation: beta fully settled, held window released.
    let bl = &bfinal["signals"]["logs"];
    assert_eq!(bl["committed"].as_i64().unwrap(), 5);
    assert_eq!(bl["indexed"].as_i64().unwrap(), 5);
    assert_eq!(bl["completeness"].as_str().unwrap(), "complete");
    assert_eq!(bl["held"]["count"].as_i64().unwrap(), 0);
    assert_eq!(bl["quarantined"]["partial"].as_i64().unwrap(), 0);

    // Spans final: gap closed, indexed jumps to 4; undeclared -> queryable null.
    let spans = &afinal["signals"]["spans"];
    assert_eq!(spans["committed"].as_i64().unwrap(), 4);
    assert_eq!(spans["indexed"].as_i64().unwrap(), 4);
    assert_eq!(spans["queryable"], serde_json::Value::Null);
    assert_eq!(spans["queryable_basis"].as_str().unwrap(), "unknown");
}

/// Negative control: the verification helper must catch a wrong max-settled
/// index, the `indexed = queryable = committed` overclaim with missing
/// evidence, and tenant mixing (R1). Pure JSON mutation, no server.
#[test]
fn status_verifier_rejects_max_settled_and_tenant_mixing() {
    let id = |t: u64| t;
    let declared = VisibilityContract::AdapterDeclaredSyncVisible;

    // A declared-logs sample with the given positions and an ack count equal to
    // committed, so only the per-seq/tenant/visibility checks are exercised.
    let mk = |tenant: u64, committed: i64, indexed: i64| StatusSample {
        json: serde_json::json!({
            "tenant": tenant,
            "signals": {"logs": {
                "committed": committed, "indexed": indexed,
                "queryable": indexed, "queryable_basis": "adapter_declared_sync_visible"
            }},
        }),
        delivered: HashSet::new(),
        acked_before: committed as u64,
        acked_after: committed as u64,
        spans_settled: false,
    };

    // Valid: indexed=3, all three explained, tenant correct.
    let ok = mk(7, 3, 3);
    assert!(verify_sample(
        &ok,
        7,
        "logs",
        declared,
        Some(&HashSet::from([1u64, 2, 3])),
        &id,
        3
    )
    .is_ok());

    // Wrong max-settled index: indexed=4 but seq 4 has no sink evidence.
    let max_settled = mk(7, 4, 4);
    assert!(verify_sample(
        &max_settled,
        7,
        "logs",
        declared,
        Some(&HashSet::from([1u64, 2, 3])),
        &id,
        4
    )
    .unwrap_err()
    .contains("unjustified"));

    // R1 overclaim: `indexed = queryable = committed` with *no* evidence at
    // all (the declared-signal mutant that slipped through the old
    // final-evidence comparison).
    let indexed_equals_committed = mk(7, 3, 3);
    assert!(verify_sample(
        &indexed_equals_committed,
        7,
        "logs",
        declared,
        Some(&HashSet::new()),
        &id,
        3
    )
    .unwrap_err()
    .contains("unjustified"));

    // Tenant mixing: the body claims a different tenant.
    let mixed = mk(8, 3, 3);
    assert!(verify_sample(
        &mixed,
        7,
        "logs",
        declared,
        Some(&HashSet::from([1u64, 2, 3])),
        &id,
        3
    )
    .unwrap_err()
    .contains("tenant"));

    // Undeclared visibility must report null, not a number.
    let undeclared_number = StatusSample {
        json: serde_json::json!({
            "tenant": 7u64,
            "signals": {"logs": {
                "committed": 3i64, "indexed": 3i64,
                "queryable": 3i64, "queryable_basis": "unknown"
            }},
        }),
        delivered: HashSet::new(),
        acked_before: 3,
        acked_after: 3,
        spans_settled: false,
    };
    assert!(verify_sample(
        &undeclared_number,
        7,
        "logs",
        VisibilityContract::Unknown,
        None,
        &id,
        3
    )
    .unwrap_err()
    .contains("null"));
}

/// Negative control (R1): one false reading in an otherwise valid series
/// reliably fails. The one-shot mutant reports `indexed = queryable = committed`
/// on the first declared-signal call where `committed > indexed`, leaving the
/// rest of the sequence monotonic and correct. Monotonicity alone cannot see it
/// (committed 3,3,4,5 and indexed 0,3,3,5 are both nondecreasing); only the
/// per-sample sink-evidence check catches the overclaim. Pure JSON, no server.
#[test]
fn status_verifier_rejects_single_false_reading_in_valid_series() {
    let declared = VisibilityContract::AdapterDeclaredSyncVisible;
    let beta_map = |t: u64| 100 + t; // tenant_seq -> body seq 101..=105
    let mk = |committed: i64, indexed: i64, delivered: HashSet<u64>| StatusSample {
        json: serde_json::json!({
            "tenant": 9u64,
            "signals": {"logs": {
                "committed": committed, "indexed": indexed,
                "queryable": indexed, "queryable_basis": "adapter_declared_sync_visible"
            }},
        }),
        delivered,
        acked_before: committed as u64,
        acked_after: committed as u64,
        spans_settled: false,
    };

    // Valid series around one injected false reading.
    let s0 = mk(3, 0, HashSet::new()); // nothing settled yet
    let bad = mk(3, 3, HashSet::new()); // mutant: indexed overclaimed to committed
    let s2 = mk(4, 3, HashSet::from([101u64, 102, 103])); // seq 4 in flight
    let s3 = mk(5, 5, HashSet::from([101u64, 102, 103, 104, 105])); // settled

    for (s, max) in [(&s0, 3), (&s2, 4), (&s3, 5)] {
        assert!(
            verify_sample(s, 9, "logs", declared, Some(&s.delivered), &beta_map, max).is_ok(),
            "surrounding sample must be valid"
        );
    }

    // The one false reading fails: the evidence check cites the first sequence
    // the sink never delivered.
    let err = verify_sample(
        &bad,
        9,
        "logs",
        declared,
        Some(&bad.delivered),
        &beta_map,
        3,
    )
    .unwrap_err();
    assert!(
        err.contains("unjustified"),
        "one false reading must fail, got: {err}"
    );
}
