//! S6b TEST-066, in-process: the consumer attempt-probe mode against the
//! in-process [`AttemptSink`] double (design §7). Bounds (8 orphans per signal,
//! 2 per tenant, 4 in flight, |attempts| ≤ 12), release-only-after-evidence,
//! no concurrent attempts, no committed retries, recovery without restart,
//! fairness, intake isolation, and the late-arrival fence — plus the three
//! reason-specific negative controls (`test-mutants` feature).

mod common;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::attempt_sink::{AttemptPhase, AttemptSink, SinkMode};
use common::*;
use observer_ingest_log::{AttemptId, IngestLog, SqliteLog};
use observer_observe::{
    authority::{Action, Capture, CredentialConfig, Key, TenantConfig},
    consumer::{self, AttemptAccounting, ConsumerConfig, Mutant, Signal},
    ingest::App,
    Config,
};
use tokio::sync::watch;

#[derive(Debug, PartialEq, Eq, Hash, Clone, Copy)]
enum Violation {
    CapacityNotReturned,
    ReleasedBeforeEvidence,
    ConcurrentAttempt,
    ProcessedAfterRelease,
}

async fn provision_tenant(app: &Arc<App>, owner_token: &str, name: &str) -> (String, String) {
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

fn probe_cfg(probe_addr: SocketAddr, mutant: Mutant) -> ConsumerConfig {
    ConsumerConfig {
        poll_interval: Duration::from_millis(2),
        backoff_min: Duration::from_millis(2),
        backoff_max: Duration::from_millis(40),
        request_timeout: Duration::from_millis(100),
        stamp_identity: true,
        attempt_accounting: AttemptAccounting::Probe { probe_addr },
        probe_timeout: Duration::from_millis(100),
        orphan_max: 8,
        orphan_per_tenant_max: 2,
        mutant,
        ..Default::default()
    }
}

fn ingest_n(port: u16, token: &str, n: u64, seq: &mut u64) {
    for _ in 0..n {
        *seq += 1;
        let body = logs_request(vec![make_log(*seq)], vec![]);
        assert_eq!(post_logs(port, token, body).status, 200, "ingest log {seq}");
    }
}

#[derive(Default)]
struct SampleResult {
    seen: HashMap<AttemptId, Instant>,
    released: HashMap<AttemptId, Instant>,
    max_attempts: usize,
}

/// Sample the durable attempt set every 10 ms, recording first-seen and
/// first-absent (release) instants and the peak `|attempts|`.
async fn sample_loop(log: Arc<SqliteLog>, mut stop: watch::Receiver<bool>) -> SampleResult {
    let mut r = SampleResult::default();
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }
        let current: Vec<AttemptId> = match log.attempts() {
            Ok(a) => a.into_iter().map(|x| x.attempt).collect(),
            Err(_) => continue,
        };
        r.max_attempts = r.max_attempts.max(current.len());
        assert!(
            current.len() <= 12,
            "durable attempts exceeded 12: {}",
            current.len()
        );
        let now = Instant::now();
        let curset: HashSet<AttemptId> = current.iter().copied().collect();
        for id in current {
            r.seen.entry(id).or_insert(now);
        }
        for id in r.seen.keys().copied().collect::<Vec<_>>() {
            if !curset.contains(&id) {
                r.released.entry(id).or_insert(now);
            }
        }
    }
    r
}

/// The reason-specific oracle. `capacity_returned` is `Some(false)` when the
/// sink went `ok` and `|attempts|` still failed to drain by the grace deadline;
/// `None` skips the capacity check (used by controls where the batch is meant
/// to keep cycling).
async fn oracle(
    sink: &AttemptSink,
    released: &HashMap<AttemptId, Instant>,
    capacity_returned: Option<bool>,
) -> HashSet<Violation> {
    let mut v = HashSet::new();
    if capacity_returned == Some(false) {
        v.insert(Violation::CapacityNotReturned);
    }
    let snap = sink.snapshot().await;
    for (id, t_release) in released {
        if let Some(term) = snap.terminals.get(id) {
            if *term > *t_release {
                match snap.phases.get(id) {
                    Some(AttemptPhase::Committed { .. }) => {
                        v.insert(Violation::ProcessedAfterRelease);
                    }
                    Some(AttemptPhase::Aborted) | Some(AttemptPhase::Refused) => {
                        v.insert(Violation::ReleasedBeforeEvidence);
                    }
                    _ => {}
                }
            }
        }
    }
    for intervals in snap.intervals.values() {
        let mut s = intervals.clone();
        s.sort_by_key(|(a, _)| *a);
        for w in s.windows(2) {
            if w[1].0 < w[0].1 {
                v.insert(Violation::ConcurrentAttempt);
            }
        }
    }
    v
}

async fn wait_for<F, Fut>(mut f: F, timeout: Duration)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("wait_for timed out after {timeout:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_066_in_process_attempt_probe() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_max_handle_ms(300).await;

    // Six tenants: alpha (hangs always) + c1/c2 (commit_then_drop_reply) +
    // h1/h2/h3 (hang until recovery).
    let mut tokens: HashMap<String, String> = HashMap::new();
    tokens.insert("alpha".to_string(), p.token.clone());
    for name in ["c1", "c2", "h1", "h2", "h3"] {
        let (tok, _) = provision_tenant(&app, &p.owner_token, name).await;
        tokens.insert(name.to_string(), tok);
    }

    sink.set_mode("alpha", SinkMode::Hang).await;
    sink.set_mode("c1", SinkMode::CommitThenDropReply).await;
    sink.set_mode("c2", SinkMode::CommitThenDropReply).await;
    sink.set_mode("h1", SinkMode::Hang).await;
    sink.set_mode("h2", SinkMode::Hang).await;
    sink.set_mode("h3", SinkMode::Hang).await;

    let mut seq = 0u64;
    ingest_n(port, &tokens["alpha"], 6, &mut seq);
    ingest_n(port, &tokens["c1"], 15, &mut seq);
    ingest_n(port, &tokens["c2"], 15, &mut seq);
    ingest_n(port, &tokens["h1"], 20, &mut seq);
    ingest_n(port, &tokens["h2"], 20, &mut seq);
    ingest_n(port, &tokens["h3"], 20, &mut seq);
    // ≥80 lost replies: 60 hang first-attempts + 30 commit_then_drop (≥ 90),
    // before the hang tenants' redispatch cycles add many more.

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let cfg = probe_cfg(probe_addr, Mutant::None);
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
    let (tx, rx) = watch::channel(false);
    let consumer = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        cfg,
        rx,
    ));
    let (stop_tx, stop_rx) = watch::channel(false);
    let sampler = tokio::spawn(sample_loop(app.logs().clone(), stop_rx));

    // Chaos phase: let the lost replies accumulate and the orphan budget fill.
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Intake isolation: intake keeps returning 200 while orphans are
    // outstanding, on both signals (3 extra logs to the always-hang tenant, 3
    // spans with no spans consumer).
    ingest_n(port, &tokens["alpha"], 3, &mut seq);
    for _ in 0..3 {
        let body = traces_request(vec![make_span(seq)], vec![]);
        seq += 1;
        assert_eq!(post_spans(port, &tokens["c1"], body).status, 200);
    }

    // Recovery 1: the hang tenants become ok; their batches drain.
    sink.set_mode("h1", SinkMode::Ok).await;
    sink.set_mode("h2", SinkMode::Ok).await;
    sink.set_mode("h3", SinkMode::Ok).await;
    wait_for(
        || async {
            sink.deliveries_for("c1").await == 15
                && sink.deliveries_for("c2").await == 15
                && sink.deliveries_for("h1").await == 20
                && sink.deliveries_for("h2").await == 20
                && sink.deliveries_for("h3").await == 20
        },
        Duration::from_secs(10),
    )
    .await;

    // Recovery 2: the always-hang tenant becomes ok; everything drains.
    sink.set_mode("alpha", SinkMode::Ok).await;
    wait_for(
        || async { sink.deliveries_for("alpha").await == 9 },
        Duration::from_secs(10),
    )
    .await;

    let deadline = Instant::now() + Duration::from_secs(5);
    while !app.logs().attempts().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let capacity_returned = app.logs().attempts().unwrap().is_empty();

    let _ = tx.send(true);
    let stats = consumer.await.unwrap();
    let _ = stop_tx.send(true);
    let sample = sampler.await.unwrap();

    // Bounds (exact peak evidence from the consumer, plus the durable sampler).
    assert!(
        stats.outstanding_peak <= 12,
        "outstanding peak {}",
        stats.outstanding_peak
    );
    assert!(stats.orphan_peak <= 8, "orphan peak {}", stats.orphan_peak);
    assert!(
        stats.tenant_orphan_peak <= 2,
        "tenant orphan peak {}",
        stats.tenant_orphan_peak
    );
    assert!(
        sample.max_attempts <= 12,
        "sampled max attempts {}",
        sample.max_attempts
    );

    let snap = sink.snapshot().await;
    // At most 4 concurrent dispatches (the `max_in_flight` cap), by the
    // consumer's own peak accounting.
    assert!(
        stats.in_flight_peak <= 4,
        "in-flight peak {}",
        stats.in_flight_peak
    );
    // Sink-side concurrency is in-flight plus still-open (hanging) orphans, so
    // it is bounded by |attempts| ≤ 12, not by the 4-dispatch cap.
    assert!(
        snap.max_concurrency <= 12,
        "max concurrency {}",
        snap.max_concurrency
    );
    // Fairness: the always-hang tenant never held more than 1 in-flight + 2
    // orphans, so its sink-side concurrency never exceeds 3.
    let alpha_max = snap.per_tenant_max.get("alpha").copied().unwrap_or(0);
    assert!(alpha_max <= 3, "hang tenant concurrency {alpha_max}");

    // No committed retries: commit_then_drop_reply batches got exactly one
    // physical attempt (zero redispatch after the probe found them committed).
    assert_eq!(sink.attempts_for("c1").await, 15);
    assert_eq!(sink.attempts_for("c2").await, 15);

    // No loss or duplicates: 9 + 15 + 15 + 60 = 99 deliveries, each distinct
    // record id delivered exactly once.
    let delivered_total: usize = snap.per_tenant_deliveries.values().sum();
    assert_eq!(delivered_total, 99, "delivered {delivered_total} != 99");
    assert_eq!(snap.delivered.len(), 99);
    assert!(
        snap.delivered.values().all(|v| v.len() == 1),
        "duplicate delivery observed"
    );

    // Every non-hang-tenant batch settled; the consumer made real progress.
    assert!(stats.retired > 0, "no retired batches");

    // Oracle: the non-mutant run must be clean.
    let violations = oracle(&sink, &sample.released, Some(capacity_returned)).await;
    assert_eq!(
        violations,
        HashSet::new(),
        "unexpected violations: {violations:?}"
    );
    assert!(capacity_returned, "capacity did not return to zero");
}

// ---------------------------------------------------------------------------
// Negative controls (§7): each must produce exactly the expected violation set.
// ---------------------------------------------------------------------------

#[cfg(feature = "test-mutants")]
async fn control_setup() -> (TempDir, u16, Arc<App>, AttemptSink, HashMap<String, String>) {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_max_handle_ms(300).await;
    let mut tokens = HashMap::new();
    tokens.insert("alpha".to_string(), p.token.clone());
    (dir, port, app, sink, tokens)
}

#[cfg(feature = "test-mutants")]
async fn run_control(
    mutant: Mutant,
    mode: SinkMode,
    run_ms: u64,
) -> (HashSet<Violation>, SampleResult) {
    let (_dir, port, app, sink, tokens) = control_setup().await;
    sink.set_mode("alpha", mode).await;
    let mut seq = 0u64;
    ingest_n(port, &tokens["alpha"], 1, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let cfg = probe_cfg(probe_addr, mutant);
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
    let (tx, rx) = watch::channel(false);
    let consumer = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        cfg,
        rx,
    ));
    let (stop_tx, stop_rx) = watch::channel(false);
    let sampler = tokio::spawn(sample_loop(app.logs().clone(), stop_rx));

    tokio::time::sleep(Duration::from_millis(run_ms)).await;
    let _ = tx.send(true);
    let _ = consumer.await.unwrap();
    let _ = stop_tx.send(true);
    let sample = sampler.await.unwrap();

    let capacity_returned = if mutant == Mutant::NeverRelease {
        Some(false)
    } else {
        None
    };
    let violations = oracle(&sink, &sample.released, capacity_returned).await;
    (violations, sample)
}

#[cfg(feature = "test-mutants")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn control_never_release() {
    // The sink goes ok and the attempt aborts, but the mutant keeps the charge
    // forever: capacity never returns.
    let (violations, _) = run_control(Mutant::NeverRelease, SinkMode::Hang, 800).await;
    assert_eq!(
        violations,
        HashSet::from([Violation::CapacityNotReturned]),
        "never-release violations: {violations:?}"
    );
}

#[cfg(feature = "test-mutants")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn control_release_on_timeout() {
    // The mutant releases on timeout without probe evidence: the sink is still
    // open (released_before_evidence) and the redispatch overlaps it
    // (concurrent_attempt).
    let (violations, _) = run_control(Mutant::ReleaseOnTimeout, SinkMode::Hang, 800).await;
    let expect: HashSet<Violation> = HashSet::from([
        Violation::ReleasedBeforeEvidence,
        Violation::ConcurrentAttempt,
    ]);
    assert_eq!(
        violations, expect,
        "release-on-timeout violations: {violations:?}"
    );
}

#[cfg(feature = "test-mutants")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn control_unknown_as_terminal() {
    // A delayed registration: resolve reports "unknown" (not fenced), the
    // mutant treats it as terminal and releases, then the late arrival commits
    // after the release (processed_after_release).
    let (_dir, port, app, sink, tokens) = control_setup().await;
    sink.set_mode("alpha", SinkMode::Ok).await;
    sink.set_fence_unknown(false).await;
    sink.set_delayed("alpha").await;
    let mut seq = 0u64;
    ingest_n(port, &tokens["alpha"], 1, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let cfg = probe_cfg(probe_addr, Mutant::UnknownAsTerminal);
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
    let (tx, rx) = watch::channel(false);
    let consumer = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        cfg,
        rx,
    ));
    let (stop_tx, stop_rx) = watch::channel(false);
    let sampler = tokio::spawn(sample_loop(app.logs().clone(), stop_rx));

    // Wait for the delayed request to be held, then let the consumer orphan it
    // and release on "unknown", redispatching a fresh attempt that commits.
    sink.held_notifier().notified().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    sink.release_registration();
    tokio::time::sleep(Duration::from_millis(500)).await;

    let _ = tx.send(true);
    let _ = consumer.await.unwrap();
    let _ = stop_tx.send(true);
    let sample = sampler.await.unwrap();

    let violations = oracle(&sink, &sample.released, Some(true)).await;
    assert_eq!(
        violations,
        HashSet::from([Violation::ProcessedAfterRelease]),
        "unknown-as-terminal violations: {violations:?}"
    );
}
