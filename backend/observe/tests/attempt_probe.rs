//! S6b TEST-066, in-process: the consumer attempt-probe mode against the
//! in-process [`AttemptSink`] double (design §7). Covers bounds engagement
//! (8 orphans per signal, 2 per tenant, 4 in flight, |attempts| ≤ 12, positive
//! overflow), release-only-after-evidence, no concurrent attempts, no committed
//! retries, recovery without restart within a bound, fairness, intake
//! isolation, the clean late-arrival fence, the registry-change fence (B1/R3),
//! and the three reason-specific negative controls (`test-mutants` feature).

mod common;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::attempt_sink::{AttemptPhase, AttemptSink, SinkMode};
use common::*;
use observer_ingest_log::{
    AttemptId, IngestLog, SqliteLog, StoredAttempt, FLAG_AMBIGUOUS_ATTEMPT, FLAG_POSSIBLY_IN_SINK,
};
use observer_observe::{
    authority::{Action, Capture, CredentialConfig, Key, TenantConfig},
    consumer::{self, AttemptAccounting, ConsumerConfig, Signal},
    ingest::App,
    Config,
};
use tokio::sync::watch;

#[cfg(feature = "test-mutants")]
use observer_observe::consumer::Mutant;

/// Recovery bound, derived from the design: `max_handle_ms` + `2 × backoff_max`
/// plus a drain margin. The sink aborts a hang at 300 ms, then the consumer's
/// probe and settle drain the charge without a restart.
const RECOVERY_BOUND: Duration = Duration::from_millis(2000);

#[derive(Debug, PartialEq, Eq, Hash, Clone, Copy)]
enum Violation {
    CapacityNotReturned,
    ReleasedBeforeEvidence,
    ConcurrentAttempt,
    ProcessedAfterRelease,
}

#[derive(Debug, Default)]
struct Measurements {
    /// Physical attempts registered at the sink.
    total_attempts: usize,
    /// Hang attempts that aborted via `--max-handle-ms`.
    hang_aborts: usize,
    /// Committed attempts whose reply was dropped.
    committed_lost: usize,
    /// Distinct record ids physically delivered.
    distinct_delivered: usize,
    /// Attempts whose intent left the durable set (settle or release).
    left: usize,
    /// Of `left`: terminal recorded at the sink before the leave instant.
    left_clean: usize,
    /// Of `left`: terminal recorded after the leave instant.
    left_late_terminal: usize,
    /// Of `left`: no terminal ever recorded at the sink.
    left_absent_terminal: usize,
    /// Pairs of attempts for one record that overlap in time.
    overlap_pairs: usize,
    /// Records delivered more than once.
    duplicates: usize,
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

fn probe_cfg(probe_addr: SocketAddr) -> ConsumerConfig {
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
        ..Default::default()
    }
}

/// Set the test-only mutant (compiled only under `test-mutants`).
#[cfg(feature = "test-mutants")]
fn with_mutant(mut cfg: ConsumerConfig, m: Mutant) -> ConsumerConfig {
    cfg.mutant = m;
    cfg
}

fn ingest_n(port: u16, token: &str, n: u64, seq: &mut u64) {
    for _ in 0..n {
        *seq += 1;
        let body = logs_request(vec![make_log(*seq)], vec![]);
        assert_eq!(post_logs(port, token, body).status, 200, "ingest log {seq}");
    }
}

fn ingest_span(port: u16, token: &str, seq: u64) {
    let body = traces_request(vec![make_span(seq)], vec![]);
    assert_eq!(post_spans(port, token, body).status, 200);
}

#[derive(Default)]
struct SampleResult {
    /// First instant each attempt id was seen in the durable set.
    seen: HashMap<AttemptId, Instant>,
    /// First instant each attempt id left the durable set (settle or release).
    left: HashMap<AttemptId, Instant>,
    /// Peak durable `|attempts|`.
    max_attempts: usize,
}

/// Sample the durable attempt set every 5 ms, recording first-seen and
/// first-left (settle/release) instants and the peak `|attempts|`.
async fn sample_loop(log: Arc<SqliteLog>, mut stop: watch::Receiver<bool>) -> SampleResult {
    let mut r = SampleResult::default();
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            _ = tokio::time::sleep(Duration::from_millis(5)) => {}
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
                r.left.entry(id).or_insert(now);
            }
        }
    }
    r
}

/// Poll `GET /v1/status` as every tenant until `stop`, returning the peak
/// per-tenant count. Each response is its own snapshot, so the standard bounds
/// are asserted per response, never on a live sum across tenants (S6d).
fn sample_status_attempts(port: u16, tokens: &[String], stop: watch::Receiver<bool>) -> u64 {
    let mut peak = 0;
    while !*stop.borrow() {
        for token in tokens {
            let (evidence, count) = status_attempts(port, token, "logs");
            // `none` only before the consumer has durably passed the fence.
            assert!(evidence == "probe" || count.is_none(), "{count:?}");
            let n = count.unwrap_or(0);
            assert!(n <= 12, "signal bound exceeded: {n}");
            assert!(n <= 3, "tenant bound (1 in flight + 2 orphans): {n}");
            peak = peak.max(n);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    peak
}

/// Evaluate the oracle over the final sink snapshot and the sampled leave
/// instants. Returns the violation set and the raw measurements. The leave
/// instant from the sampler is an upper bound on the true release/settle
/// instant, so a `terminal > leave` finding is a true release-before-terminal
/// (never a false positive); a terminal landing inside the sampler window is
/// bounded by the 5 ms interval.
async fn evaluate(
    sink: &AttemptSink,
    sample: &SampleResult,
    capacity_returned: Option<bool>,
) -> (HashSet<Violation>, Measurements) {
    let snap = sink.snapshot().await;
    let mut v = HashSet::new();
    let mut m = Measurements {
        total_attempts: snap.phases.len(),
        hang_aborts: snap.hang_aborts,
        committed_lost: snap.committed_lost,
        distinct_delivered: snap.delivered.len(),
        left: sample.left.len(),
        ..Default::default()
    };

    if capacity_returned == Some(false) {
        v.insert(Violation::CapacityNotReturned);
    }

    // Release-vs-terminal, including absent terminal (m2).
    for (id, t_left) in &sample.left {
        match snap.terminals.get(id) {
            None => {
                m.left_absent_terminal += 1;
                v.insert(Violation::ReleasedBeforeEvidence);
            }
            Some(term) if *term > *t_left => {
                m.left_late_terminal += 1;
                match snap.phases.get(id) {
                    Some(AttemptPhase::Committed { .. }) => {
                        v.insert(Violation::ProcessedAfterRelease);
                    }
                    _ => {
                        v.insert(Violation::ReleasedBeforeEvidence);
                    }
                }
            }
            Some(_) => m.left_clean += 1,
        }
    }

    // No two attempts for one record overlap in time (concurrent double write).
    for intervals in snap.intervals.values() {
        let mut s = intervals.clone();
        s.sort_by_key(|(a, _)| *a);
        for w in s.windows(2) {
            if w[1].0 < w[0].1 {
                m.overlap_pairs += 1;
                v.insert(Violation::ConcurrentAttempt);
            }
        }
    }

    // No physical duplicates.
    for times in snap.delivered.values() {
        if times.len() > 1 {
            m.duplicates += times.len() - 1;
        }
    }

    (v, m)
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
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("wait_for timed out after {timeout:?}");
}

/// Durable drain: no intent and no unsettled row remains in the logs signal.
fn durably_drained(app: &Arc<App>) -> bool {
    app.logs().attempts().unwrap().is_empty()
        && app
            .logs()
            .read(0, usize::MAX)
            .unwrap()
            .iter()
            .all(|r| r.outcome.is_some())
}

/// Wait until `attempts()` is empty, returning the elapsed time since `start`.
///
/// An empty attempt set is **capacity returned**, not drained: between two
/// commit-drop batches the signal outage/probing cycle leaves `|attempts| == 0`
/// while rows are still open (`test_066_transient_empty_is_not_drained`). Use
/// [`durably_drained`] plus exact delivery counts before shutdown.
async fn wait_empty(app: &Arc<App>, start: Instant, bound: Duration) -> Duration {
    loop {
        let n = app.logs().attempts().unwrap().len();
        if n == 0 {
            return start.elapsed();
        }
        assert!(
            start.elapsed() < bound,
            "capacity did not return within {bound:?} (still {n} attempts)"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// How long to keep observing after a missed recovery bound. Diagnostic only:
/// it never changes the verdict.
const MISS_DIAGNOSTIC_GRACE: Duration = Duration::from_secs(5);

/// [`wait_empty`] with failure-only diagnostics: the same check and bound, but
/// a miss reports the outstanding attempts before and after a fixed grace
/// period, then fails whether or not they drained.
async fn wait_empty_diagnosed(
    app: &Arc<App>,
    sink: &AttemptSink,
    t_ok: Instant,
    final_delivery: Duration,
    bound: Duration,
) -> Duration {
    loop {
        let open = app.logs().attempts().unwrap();
        if open.is_empty() {
            return t_ok.elapsed();
        }
        let missed_at = t_ok.elapsed();
        if missed_at >= bound {
            let n = open.len();
            eprintln!(
                "TEST-066 recovery miss (times are since alpha OK): \
                 final_delivery_observed={final_delivery:?} miss_observed={missed_at:?} \
                 outstanding={n}"
            );
            report_attempts("at miss", app, sink, t_ok, &open).await;

            let grace = Instant::now();
            let (drained, last) = loop {
                match app.logs().attempts() {
                    Ok(a) if a.is_empty() => break (true, Ok(a)),
                    last if grace.elapsed() >= MISS_DIAGNOSTIC_GRACE => break (false, last),
                    _ => tokio::time::sleep(Duration::from_millis(10)).await,
                }
            };
            eprintln!(
                "TEST-066 recovery miss: drained_in_grace={drained} observed={:?} \
                 grace={MISS_DIAGNOSTIC_GRACE:?}",
                t_ok.elapsed()
            );
            // Re-read the originally outstanding attempts: their sink phase and
            // durable row after the grace period, drained or not.
            report_attempts("missed attempts after grace", app, sink, t_ok, &open).await;
            match last {
                Ok(a) if !a.is_empty() => {
                    report_attempts("outstanding after grace", app, sink, t_ok, &a).await
                }
                Ok(_) => {}
                Err(e) => eprintln!("TEST-066 recovery miss: attempts unreadable: {e:?}"),
            }
            panic!(
                "capacity did not return within {bound:?} (still {n} attempts; \
                 final delivery observed at {final_delivery:?}; \
                 drained_in_grace={drained})"
            );
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Print each attempt's durable identity, sink phase and durable row state.
/// The reads are not one atomic snapshot, and the consumer's in-memory
/// lifecycle state is not visible here.
async fn report_attempts(
    label: &str,
    app: &Arc<App>,
    sink: &AttemptSink,
    t_ok: Instant,
    attempts: &[StoredAttempt],
) {
    let snap = sink.snapshot().await;
    let rows = app.logs().read(0, usize::MAX);
    let since_ok = |t: &Instant| match t.checked_duration_since(t_ok) {
        Some(d) => format!("+{d:?}"),
        None => format!("-{:?}", t_ok.duration_since(*t)),
    };
    for a in attempts {
        let id = a.attempt;
        let row = match &rows {
            Ok(rows) => match rows.iter().find(|r| r.position == a.position) {
                Some(r) => format!(
                    "tenant_seq={} state={:?} auth_hold={} outcome={:?} flags={:#x}",
                    r.tenant_seq, r.state, r.auth_hold, r.outcome, r.flags
                ),
                None => "not returned by log read".to_string(),
            },
            Err(e) => format!("unreadable: {e:?}"),
        };
        eprintln!(
            "TEST-066 {label}: {a:?} sink_phase={:?} sink_registered={:?} \
             sink_terminal={:?} row=[{row}]",
            snap.phases.get(&id),
            snap.starts.get(&id).map(since_ok),
            snap.terminals.get(&id).map(since_ok),
        );
    }
}

// The 6-tenant case.
//   alpha  — always hangs during chaos, then recovers (4 old + 4 live lanes).
//   c1, c2 — commit_then_drop_reply (25 each = 50 committed lost replies).
//   h1..h3 — hang until recovery (4 old + 4 live lanes each).
const ALPHA_TOTAL: usize = 8;
const H_TOTAL: usize = 8;
const C_TOTAL: usize = 25;

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_066_in_process_attempt_probe() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_max_handle_ms(300).await;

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

    // Old-lane backlog ingested before the consumer discovers the tenants (the
    // discovery sets `live_floor` to the high-water mark).
    let mut seq = 0u64;
    ingest_n(port, &tokens["alpha"], (ALPHA_TOTAL / 2) as u64, &mut seq);
    ingest_n(port, &tokens["c1"], C_TOTAL as u64, &mut seq);
    ingest_n(port, &tokens["c2"], C_TOTAL as u64, &mut seq);
    ingest_n(port, &tokens["h1"], (H_TOTAL / 2) as u64, &mut seq);
    ingest_n(port, &tokens["h2"], (H_TOTAL / 2) as u64, &mut seq);
    ingest_n(port, &tokens["h3"], (H_TOTAL / 2) as u64, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let cfg = probe_cfg(probe_addr);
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

    // Let the consumer discover the tenants (fixing `live_floor`), then ingest
    // the live-lane batches so each hang tenant has work in both lanes.
    tokio::time::sleep(Duration::from_millis(150)).await;
    ingest_n(port, &tokens["alpha"], (ALPHA_TOTAL / 2) as u64, &mut seq);
    ingest_n(port, &tokens["h1"], (H_TOTAL / 2) as u64, &mut seq);
    ingest_n(port, &tokens["h2"], (H_TOTAL / 2) as u64, &mut seq);
    ingest_n(port, &tokens["h3"], (H_TOTAL / 2) as u64, &mut seq);

    // Chaos phase: hang heads orphan (abort at 300 ms, redispatch, repeat) and
    // commit-drop batches commit with a lost reply, filling the orphan budget.
    tokio::time::sleep(Duration::from_secs(3)).await;
    // Isolation: the commit-drop tenants kept progressing while every hang
    // tenant was saturating its orphan share.
    let c1_chaos = sink.deliveries_for("c1").await;
    let c2_chaos = sink.deliveries_for("c2").await;
    assert!(
        c1_chaos >= 1 && c2_chaos >= 1,
        "commit-drop tenants starved during chaos: c1={c1_chaos} c2={c2_chaos}"
    );

    // Intake isolation: intake on both signals keeps returning 200 while
    // orphans are outstanding (3 extra logs to the hang tenant, 3 spans to a
    // signal with no spans consumer).
    ingest_n(port, &tokens["alpha"], 3, &mut seq);
    for _ in 0..3 {
        seq += 1;
        ingest_span(port, &tokens["c1"], seq);
    }

    // Recovery 1: the recoverable hang tenants go ok; their batches drain.
    sink.set_mode("h1", SinkMode::Ok).await;
    sink.set_mode("h2", SinkMode::Ok).await;
    sink.set_mode("h3", SinkMode::Ok).await;
    wait_for(
        || async {
            sink.deliveries_for("h1").await == H_TOTAL
                && sink.deliveries_for("h2").await == H_TOTAL
                && sink.deliveries_for("h3").await == H_TOTAL
        },
        Duration::from_secs(10),
    )
    .await;

    // Recovery 2: the always-hang tenant goes ok; capacity returns without a
    // restart, within the design bound.
    sink.set_mode("alpha", SinkMode::Ok).await;
    let t_ok = Instant::now();
    wait_for(
        || async { sink.deliveries_for("alpha").await == ALPHA_TOTAL + 3 },
        Duration::from_secs(10),
    )
    .await;
    let final_delivery = t_ok.elapsed();
    let recovery = wait_empty_diagnosed(&app, &sink, t_ok, final_delivery, RECOVERY_BOUND).await;
    // Diagnostic only: what the old oracle (shutdown at the first empty
    // attempt set) would have seen for the commit-drop tenants.
    let c1_at_empty = sink.deliveries_for("c1").await;
    let c2_at_empty = sink.deliveries_for("c2").await;

    // Bounded actual completion: every tenant's exact delivery count, then a
    // durable drain (no intent, no unsettled row), before shutdown. An empty
    // attempt set alone does not imply this (see `wait_empty`).
    wait_for(
        || async {
            sink.deliveries_for("c1").await == C_TOTAL
                && sink.deliveries_for("c2").await == C_TOTAL
                && sink.deliveries_for("alpha").await == ALPHA_TOTAL + 3
                && sink.deliveries_for("h1").await == H_TOTAL
                && sink.deliveries_for("h2").await == H_TOTAL
                && sink.deliveries_for("h3").await == H_TOTAL
        },
        Duration::from_secs(10),
    )
    .await;
    wait_for(|| async { durably_drained(&app) }, Duration::from_secs(5)).await;
    let capacity_returned = app.logs().attempts().unwrap().is_empty();
    assert!(capacity_returned);

    let _ = tx.send(true);
    let stats = consumer.await.unwrap();
    let _ = stop_tx.send(true);
    let sample = sampler.await.unwrap();

    // Cap engagement (exact): the design bounds were actually exercised.
    assert_eq!(stats.orphan_peak, 8, "orphan peak {}", stats.orphan_peak);
    assert_eq!(
        stats.tenant_orphan_peak, 2,
        "tenant orphan peak {}",
        stats.tenant_orphan_peak
    );
    assert_eq!(
        stats.in_flight_peak, 4,
        "in-flight peak {}",
        stats.in_flight_peak
    );
    assert!(
        stats.outstanding_peak >= 10 && stats.outstanding_peak <= 12,
        "outstanding peak {} not near-saturated (>=10) within bound (<=12)",
        stats.outstanding_peak
    );
    // Overflow and the full 12-outstanding bound are proven deterministically
    // in the pressure subcase (N1), not here: in this six-tenant scenario
    // overflow is incidental and timing-dependent, so it is not asserted.
    assert!(
        sample.max_attempts >= 10 && sample.max_attempts <= 12,
        "sampled max attempts {} not near-saturated",
        sample.max_attempts
    );

    let snap = sink.snapshot().await;
    // Fairness: the always-hang tenant never held more than 1 in-flight + 2
    // orphans, so its sink-side concurrency never exceeds 3, while the others
    // kept progressing (c1/c2 delivered their full share during chaos).
    let alpha_max = snap.per_tenant_max.get("alpha").copied().unwrap_or(0);
    assert!(alpha_max <= 3, "hang tenant concurrency {alpha_max}");

    // No committed retries: commit_then_drop_reply batches got exactly one
    // physical attempt (zero redispatch after the probe found them committed).
    assert_eq!(sink.attempts_for("c1").await, C_TOTAL);
    assert_eq!(sink.attempts_for("c2").await, C_TOTAL);

    // No loss or duplicates: every distinct record id delivered exactly once.
    let delivered_total: usize = snap.per_tenant_deliveries.values().sum();
    let expected = ALPHA_TOTAL + 3 + 2 * C_TOTAL + 3 * H_TOTAL;
    assert_eq!(
        delivered_total, expected,
        "delivered {delivered_total} != {expected}"
    );
    assert_eq!(snap.delivered.len(), expected);
    assert!(
        snap.delivered.values().all(|v| v.len() == 1),
        "duplicate delivery observed"
    );

    let (violations, m) = evaluate(&sink, &sample, Some(capacity_returned)).await;
    assert_eq!(
        violations,
        HashSet::new(),
        "unexpected violations: {violations:?}"
    );
    // Measured ≥40 hang aborts and ≥40 committed lost replies (both lost-reply
    // shapes), plus the attempt/batch counts.
    assert!(m.hang_aborts >= 40, "hang aborts {} < 40", m.hang_aborts);
    assert!(
        m.committed_lost >= 40,
        "committed lost {} < 40",
        m.committed_lost
    );
    assert_eq!(m.duplicates, 0);
    assert_eq!(m.overlap_pairs, 0);
    assert_eq!(m.left_absent_terminal, 0);
    assert_eq!(m.left_late_terminal, 0);
    assert!(
        recovery < RECOVERY_BOUND,
        "recovery {recovery:?} (final delivery observed at {final_delivery:?})"
    );
    eprintln!(
        "TEST-066 measurements: total_attempts={} hang_aborts={} committed_lost={} \
         distinct_delivered={} left={} left_clean={} left_late={} left_absent={} \
         overlap={} duplicates={} recovery={recovery:?} \
         c_chaos=({c1_chaos},{c2_chaos}) c_at_first_empty=({c1_at_empty},{c2_at_empty})",
        m.total_attempts,
        m.hang_aborts,
        m.committed_lost,
        m.distinct_delivered,
        m.left,
        m.left_clean,
        m.left_late_terminal,
        m.left_absent_terminal,
        m.overlap_pairs,
        m.duplicates,
    );
}

// ---------------------------------------------------------------------------
// TEST-066 oracle diagnosis (controlled schedule): an empty durable attempt set
// is NOT a drain. One commit-drop tenant on a single lane: each lost reply puts
// the signal in outage (growing backoff), the probe settles the committed
// attempt, and the next row is only dispatched when the outage expires — so
// `|attempts| == 0` while rows are still open. The old TEST-066 oracle (shut
// down at the first empty set after the hang tenant recovered) therefore
// observed incomplete commit-drop counts under load (the 24 vs 25 failure).
// The consumer still completes every row exactly once within a bound.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_066_transient_empty_is_not_drained() {
    const ROWS: usize = 5;
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", SinkMode::CommitThenDropReply).await;
    let mut seq = 0u64;
    ingest_n(port, &p.token, ROWS as u64, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let mut cfg = probe_cfg(probe_addr);
    // Controlled schedule: the outage backoff grows 50 → 100 → 200 → 400 ms,
    // so each inter-batch gap with no durable intent is ≥ tens of ms.
    cfg.backoff_min = Duration::from_millis(50);
    cfg.backoff_max = Duration::from_millis(1000);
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

    // Old oracle: after a first delivery, the first empty attempt set.
    wait_for(
        || async { sink.deliveries_for("alpha").await >= 1 },
        Duration::from_secs(5),
    )
    .await;
    wait_empty(&app, Instant::now(), Duration::from_secs(5)).await;
    // Read after the empty observation (deliveries are monotonic, so the count
    // at the empty instant is at most this).
    let delivered_at_empty = sink.deliveries_for("alpha").await;
    let open_rows_at_empty = app
        .logs()
        .read(0, usize::MAX)
        .unwrap()
        .iter()
        .filter(|r| r.outcome.is_none())
        .count();
    assert!(
        delivered_at_empty < ROWS,
        "schedule did not reproduce a transient empty set ({delivered_at_empty}/{ROWS})"
    );
    assert!(
        open_rows_at_empty >= 1,
        "an empty attempt set with incomplete deliveries must still hold open rows"
    );

    // New oracle: bounded actual completion with exact counts, then a durable
    // drain before shutdown.
    wait_for(
        || async { sink.deliveries_for("alpha").await == ROWS },
        Duration::from_secs(10),
    )
    .await;
    wait_for(|| async { durably_drained(&app) }, Duration::from_secs(5)).await;
    let _ = tx.send(true);
    let stats = consumer.await.unwrap();
    assert_eq!(stats.faulted, 0);
    // One physical attempt per row: no committed retry, no duplicate.
    assert_eq!(sink.attempts_for("alpha").await, ROWS);
    let snap = sink.snapshot().await;
    assert_eq!(snap.delivered.len(), ROWS);
    assert!(snap.delivered.values().all(|v| v.len() == 1));
    eprintln!(
        "TEST-066 oracle diagnosis: delivered_at_first_empty={delivered_at_empty}/{ROWS} \
         open_rows_at_first_empty={open_rows_at_empty}"
    );
}

// ---------------------------------------------------------------------------
// Pressure subcase: six all-hang tenants each fill both lanes, so the orphan
// budget (8) overflows into charged-as-in-flight overflow orphans and the
// outstanding attempt set reaches the 12 bound.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_066_pressure_outstanding_12() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    // Hang long enough that no orphan aborts (and releases) during the test,
    // so the orphan set stays saturated deterministically.
    sink.set_max_handle_ms(10_000).await;

    let names = ["alpha", "t2", "t3", "t4", "t5", "t6"];
    let mut tokens: HashMap<String, String> = HashMap::new();
    tokens.insert("alpha".to_string(), p.token.clone());
    for &name in &names[1..] {
        let (tok, _) = provision_tenant(&app, &p.owner_token, name).await;
        tokens.insert(name.to_string(), tok);
    }
    let mut seq = 0u64;
    for &name in &names {
        sink.set_mode(name, SinkMode::Hang).await;
        ingest_n(port, &tokens[name], 4, &mut seq);
    }

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let cfg = probe_cfg(probe_addr);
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
    let sampler = tokio::spawn(sample_loop(app.logs().clone(), stop_rx.clone()));
    let status_sampler = tokio::task::spawn_blocking({
        let tokens: Vec<String> = names.iter().map(|n| tokens[*n].clone()).collect();
        move || sample_status_attempts(port, &tokens, stop_rx)
    });

    // Discover the tenants (fixing `live_floor`), then fill the live lanes.
    tokio::time::sleep(Duration::from_millis(150)).await;
    for &name in &names {
        ingest_n(port, &tokens[name], 4, &mut seq);
    }

    // Chaos: every hang tenant orphan-blocks both lanes, so the orphan budget
    // fills to 8 and the rest overflow (charged as in-flight).
    tokio::time::sleep(Duration::from_secs(3)).await;

    let _ = tx.send(true);
    let stats = consumer.await.unwrap();
    let _ = stop_tx.send(true);
    let sample = sampler.await.unwrap();
    let status_peak = status_sampler.await.unwrap();

    assert_eq!(
        stats.outstanding_peak, 12,
        "outstanding peak {} != 12",
        stats.outstanding_peak
    );
    assert_eq!(stats.orphan_peak, 8, "orphan peak {}", stats.orphan_peak);
    assert!(
        stats.overflow_peak >= 4,
        "overflow {} < 4",
        stats.overflow_peak
    );
    assert!(
        sample.max_attempts >= 10,
        "sampled max attempts {}",
        sample.max_attempts
    );

    // S6d: status reported outstanding attempts while the consumer ran. Totals
    // across tenants are compared only now: the consumer has stopped and the
    // sink still holds every attempt, so the separate snapshots agree.
    assert!(status_peak >= 1, "status never reported an attempt");
    let total: u64 = names
        .iter()
        .map(|n| {
            let (evidence, count) = status_attempts(port, &tokens[*n], "logs");
            assert_eq!(evidence, "probe", "{n}");
            count.expect("tracked count")
        })
        .sum();
    assert_eq!(total, app.logs().attempts().unwrap().len() as u64);
    assert!(total >= 10, "quiescent total {total} not near-saturated");
}

// ---------------------------------------------------------------------------
// N2 (Q5a): after an outage re-floor, an orphaned live-lane row moves into the
// old-lane range. It must block only its own head (by position), never stall
// the whole signal, and unrelated tenants must keep making progress while the
// orphan stays unresolved — no conflicting begin loop, no bypass, and a safe
// drain once the orphan resolves.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_066_refloor_orphan_progress() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;

    let u = provision_tenant(&app, &p.owner_token, "u").await;
    let v = provision_tenant(&app, &p.owner_token, "v").await;
    let w = provision_tenant(&app, &p.owner_token, "w").await;

    let sink = AttemptSink::spawn().await;
    // Hang long enough that the orphan stays unresolved through the whole
    // re-floor + progress window (deterministic, not timing-marginal).
    sink.set_max_handle_ms(2500).await;

    // Seed every tenant so each is discovered with a delivered first row.
    let mut seq = 0u64;
    for (tok, _) in [(&p.token, "alpha"), (&u.0, "u"), (&v.0, "v"), (&w.0, "w")] {
        ingest_n(port, tok, 1, &mut seq);
    }

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let cfg = probe_cfg(probe_addr);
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

    // All four seeds deliver.
    wait_for(
        || async { sink.deliveries_for("alpha").await == 1 && sink.deliveries_for("w").await == 1 },
        Duration::from_secs(5),
    )
    .await;

    // alpha's next row is ingested after discovery: it lands in the live lane
    // and hangs, becoming a live-lane orphan.
    sink.set_mode("alpha", SinkMode::Hang).await;
    ingest_n(port, &p.token, 1, &mut seq);
    wait_for(
        || async { sink.attempts_for("alpha").await == 2 },
        Duration::from_secs(5),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(150)).await; // request timed out -> orphan

    // u and v return 503 (store-wide outage), recover, and re-floor on their
    // full success: alpha's live-lane orphan row now sits in the old-lane
    // range.
    sink.set_mode("u", SinkMode::Serve503).await;
    sink.set_mode("v", SinkMode::Serve503).await;
    ingest_n(port, &u.0, 1, &mut seq);
    ingest_n(port, &v.0, 1, &mut seq);
    tokio::time::sleep(Duration::from_millis(60)).await;
    sink.set_mode("u", SinkMode::Ok).await;
    sink.set_mode("v", SinkMode::Ok).await;
    wait_for(
        || async { sink.deliveries_for("u").await == 2 && sink.deliveries_for("v").await == 2 },
        Duration::from_secs(5),
    )
    .await;

    // While alpha's orphan is still unresolved (max_handle 2500 ms), w must
    // make independent progress: 5 fresh rows deliver well inside the orphan's
    // hang window. The old behaviour stalled the whole signal on a begin-loop
    // Conflict until the orphan aborted.
    let t_w = Instant::now();
    ingest_n(port, &w.0, 5, &mut seq);
    wait_for(
        || async { sink.deliveries_for("w").await == 6 },
        Duration::from_millis(1500),
    )
    .await;
    assert!(
        t_w.elapsed() < Duration::from_millis(1500),
        "w made no progress while the orphan was unresolved"
    );

    // No bypass: alpha's orphan row is still unresolved (2 attempts, 1
    // delivery), and w's rows were not duplicated or overlapped.
    assert_eq!(sink.attempts_for("alpha").await, 2, "alpha orphan bypassed");
    assert_eq!(sink.deliveries_for("alpha").await, 1);

    // Safe drain: once alpha goes ok, its orphan aborts, is redelivered exactly
    // once, and the durable attempt set then drains to empty (measured after
    // the abort so the bound is the settle drain, not the remaining hang).
    sink.set_mode("alpha", SinkMode::Ok).await;
    wait_for(
        || async { sink.deliveries_for("alpha").await == 2 },
        Duration::from_secs(6),
    )
    .await;
    let t_drain = Instant::now();
    let recovery = wait_empty(&app, t_drain, RECOVERY_BOUND).await;

    let _ = tx.send(true);
    let stats = consumer.await.unwrap();

    let snap = sink.snapshot().await;
    assert!(
        snap.delivered.values().all(|v| v.len() == 1),
        "duplicate delivery"
    );
    assert_eq!(stats.faulted, 0, "no park expected");
    assert!(recovery < RECOVERY_BOUND, "drain {recovery:?}");
}

// ---------------------------------------------------------------------------
// m3: a first ambiguity during the outage probe (Probing state) must get the
// same durable `AMBIGUOUS_ATTEMPT | POSSIBLY_IN_SINK` mark before any release
// or retry. A single Hang tenant orphans its first row (normal path), then the
// outage half-open probe dispatches the second row and loses its reply; the
// second row's first ambiguity happens inside Probing.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_066_probing_ambiguous_mark() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_max_handle_ms(10_000).await;
    sink.set_mode("alpha", SinkMode::Hang).await;

    // Row 1 ingested before the consumer starts: discovery fixes the floor, so
    // row 1 is the old-lane head.
    let mut seq = 0u64;
    ingest_n(port, &p.token, 1, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let cfg = probe_cfg(probe_addr);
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

    // Row 1 hangs -> first ambiguity in Normal state -> orphan + outage
    // (single-tenant, single-lane witness).
    wait_for(
        || async { sink.attempts_for("alpha").await == 1 },
        Duration::from_secs(5),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await; // timeout -> orphan, outage armed

    // Row 2 lands in the live lane while the signal is in outage; the next
    // half-open probe dispatches it and loses the reply -> first ambiguity in
    // Probing state.
    ingest_n(port, &p.token, 1, &mut seq);

    // The durable ambiguity mark must land on row 2 while it is still open
    // (never settled/retired): the first-ambiguous mark precedes any release
    // or redispatch.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut row2_flags = 0u32;
    let mut row2_open = false;
    while Instant::now() < deadline {
        let batches = app.logs().read(0, usize::MAX).unwrap();
        if let Some(b) = batches.iter().find(|b| b.tenant_seq == 2) {
            row2_flags = b.flags;
            row2_open = b.outcome.is_none();
            if row2_flags & FLAG_AMBIGUOUS_ATTEMPT != 0 && row2_flags & FLAG_POSSIBLY_IN_SINK != 0 {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        row2_flags & FLAG_AMBIGUOUS_ATTEMPT != 0,
        "row 2 ambiguous flag missing: {row2_flags:#x}"
    );
    assert!(
        row2_flags & FLAG_POSSIBLY_IN_SINK != 0,
        "row 2 possibly-in-sink flag missing: {row2_flags:#x}"
    );
    assert!(row2_open, "row 2 settled before the ambiguity mark");

    let _ = tx.send(true);
    let stats = consumer.await.unwrap();
    assert_eq!(stats.faulted, 0, "no park expected");
    // The hang never commits: both rows stay charged as orphans (no release).
    assert!(!app.logs().attempts().unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// Clean late arrival (m1/R4a): a delayed registration resolved as unknown is
// fenced, then refused on arrival. It is never processed after its release.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_066_late_arrival_fenced_clean() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_max_handle_ms(300).await;
    sink.set_mode("alpha", SinkMode::Ok).await;
    sink.set_delayed("alpha").await;

    let mut seq = 0u64;
    ingest_n(port, &p.token, 1, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let cfg = probe_cfg(probe_addr);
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

    // Wait for the request to be held (not registered), then release it after
    // the consumer has resolved it as unknown → fenced → refused.
    sink.held_notifier().notified().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    sink.release_registration();

    // The fenced original is refused; the redispatch commits exactly once.
    wait_for(
        || async { sink.deliveries_for("alpha").await == 1 },
        Duration::from_secs(10),
    )
    .await;
    let t_ok = Instant::now();
    let recovery = wait_empty(&app, t_ok, RECOVERY_BOUND).await;

    let _ = tx.send(true);
    let _ = consumer.await.unwrap();
    let _ = stop_tx.send(true);
    let sample = sampler.await.unwrap();
    let snap = sink.snapshot().await;

    // Fenced once, delivered once, no processed-after-release, zero intents.
    assert_eq!(snap.fenced, 1, "fenced {}", snap.fenced);
    assert_eq!(snap.delivered.len(), 1);
    assert_eq!(
        snap.delivered.values().next().unwrap().len(),
        1,
        "duplicate on late arrival"
    );
    let (violations, m) = evaluate(&sink, &sample, Some(true)).await;
    assert_eq!(
        violations,
        HashSet::new(),
        "unexpected violations: {violations:?}"
    );
    assert_eq!(m.left_absent_terminal, 0);
    assert!(recovery < RECOVERY_BOUND, "recovery {recovery:?}");
}

// ---------------------------------------------------------------------------
// Registry change mid-epoch (B1/R3): a committed batch whose registry is wiped
// must never be released or redispatched — no duplicate physical delivery.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_066_registry_change_no_duplicate() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_max_handle_ms(300).await;
    sink.set_mode("alpha", SinkMode::CommitThenDropReply).await;

    let mut seq = 0u64;
    ingest_n(port, &p.token, 1, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    // Slow the probe so the committed orphan survives until the wipe lands
    // (the probe then sees the new registry and must not release it).
    let mut cfg = probe_cfg(probe_addr);
    cfg.backoff_min = Duration::from_millis(800);
    cfg.backoff_max = Duration::from_millis(800);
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

    // The batch commits (reply dropped) and becomes an orphan.
    wait_for(
        || async { sink.deliveries_for("alpha").await == 1 },
        Duration::from_secs(5),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Wipe the sink registry mid-epoch: the consumer must detect the change on
    // its next resolve and never trust the new registry's `refused`.
    sink.wipe_registry().await;
    tokio::time::sleep(Duration::from_secs(1)).await;

    let _ = tx.send(true);
    let stats = consumer.await.unwrap();
    let _ = stop_tx.send(true);
    let sample = sampler.await.unwrap();

    // The committed attempt was never released/redispatched: one physical
    // attempt, one delivery, and the charge is retained (attempts() non-empty).
    assert_eq!(
        sink.attempts_for("alpha").await,
        1,
        "redispatch after registry change"
    );
    assert!(
        !app.logs().attempts().unwrap().is_empty(),
        "charge released after registry change"
    );
    let (violations, _) = evaluate(&sink, &sample, Some(false)).await;
    assert_eq!(
        violations,
        HashSet::from([Violation::CapacityNotReturned]),
        "registry-change violations: {violations:?} (charge must be kept, dispatch stopped)"
    );
    assert!(stats.faulted == 0, "unexpected park on registry change");
}

// ---------------------------------------------------------------------------
// Negative controls (§7): each produces exactly the expected violation set.
// Compiled only under `test-mutants`; a real sink set to `ok` after the chaos
// phase separates the mutant from a clean consumer (B3), with no hardcoded
// outcomes.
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

/// Run a control: hang chaos, then set the sink ok, then measure recovery
/// against the bound. Returns the violation set and the measurement summary.
#[cfg(feature = "test-mutants")]
async fn run_control(
    mutant: Mutant,
    mode: SinkMode,
    chaos_ms: u64,
) -> (HashSet<Violation>, Measurements) {
    let (_dir, port, app, sink, tokens) = control_setup().await;
    sink.set_mode("alpha", mode).await;
    let mut seq = 0u64;
    ingest_n(port, &tokens["alpha"], 1, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let cfg = with_mutant(probe_cfg(probe_addr), mutant);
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

    // Chaos phase: the hang/hold produces the lost reply.
    tokio::time::sleep(Duration::from_millis(chaos_ms)).await;

    // The sink goes ok; measure whether capacity returns within the bound.
    sink.set_mode("alpha", SinkMode::Ok).await;
    let t_ok = Instant::now();
    let mut returned = false;
    let mut recovery = Duration::ZERO;
    while t_ok.elapsed() < RECOVERY_BOUND {
        if app.logs().attempts().unwrap().is_empty() {
            returned = true;
            recovery = t_ok.elapsed();
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let _ = tx.send(true);
    let _ = consumer.await.unwrap();
    let _ = stop_tx.send(true);
    let sample = sampler.await.unwrap();

    // A clean consumer recovers; NeverRelease does not. `capacity_returned` is
    // measured, never hardcoded (B3).
    let (violations, m) = evaluate(&sink, &sample, Some(returned)).await;
    if returned {
        assert!(recovery < RECOVERY_BOUND, "recovery {recovery:?}");
    }
    (violations, m)
}

#[cfg(feature = "test-mutants")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn control_never_release() {
    // The sink goes ok and the attempt aborts, but the mutant keeps the charge
    // forever: capacity never returns (measured, not hardcoded).
    let (violations, _) = run_control(Mutant::NeverRelease, SinkMode::Hang, 700).await;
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
    let (violations, _) = run_control(Mutant::ReleaseOnTimeout, SinkMode::Hang, 700).await;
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
    let cfg = with_mutant(probe_cfg(probe_addr), Mutant::UnknownAsTerminal);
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

    sink.held_notifier().notified().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    sink.release_registration();
    tokio::time::sleep(Duration::from_millis(500)).await;

    let _ = tx.send(true);
    let _ = consumer.await.unwrap();
    let _ = stop_tx.send(true);
    let sample = sampler.await.unwrap();

    let (violations, _) = evaluate(&sink, &sample, Some(true)).await;
    assert_eq!(
        violations,
        HashSet::from([Violation::ProcessedAfterRelease]),
        "unknown-as-terminal violations: {violations:?}"
    );
}
