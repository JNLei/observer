//! S6c restart-reconciliation tests (in-process): prior-epoch intents are
//! loaded, mapped to their exact rows and charged before any dispatch; the
//! legacy fence gates dispatch until `resolve legacy` reports `open == 0`; a
//! cold probe-down restart is write-free and fail-closed; a sink restart
//! aborts open orphans and resends them exactly once; a wiped registry keeps
//! every charge; changed limits place overflow deterministically and never drop
//! an intent; and held prior intents settle without a redispatch.

mod common;

use std::collections::HashMap;
#[cfg(feature = "test-mutants")]
use std::collections::HashSet;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::attempt_sink::{AttemptPhase, AttemptSink, SinkMode};
use common::*;
use observer_ingest_log::{
    AttemptId, AttemptIntent, AttemptMode, IngestLog, StoredBatch, FLAG_AMBIGUOUS_ATTEMPT,
    FLAG_POSSIBLY_IN_SINK, FLAG_REVOKED_AFTER_DISPATCH,
};
use observer_observe::{
    authority::{Action, Capture, CredentialConfig, Key, TenantConfig},
    consumer::{self, AttemptAccounting, ConsumerConfig, ConsumerStats, Signal},
    ingest::App,
    Config,
};
use tokio::sync::watch;

#[cfg(feature = "test-mutants")]
use observer_observe::consumer::Mutant;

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

/// Header-less (legacy) consumer config for the S6c fence regression. The
/// attempt header is absent (`Legacy`), but `stamp_identity` is on so the sink
/// can route the request to its per-tenant mode and record the delivery.
fn legacy_cfg() -> ConsumerConfig {
    ConsumerConfig {
        poll_interval: Duration::from_millis(2),
        backoff_min: Duration::from_millis(2),
        backoff_max: Duration::from_millis(40),
        // Long enough that the header-less request stays in flight (held open
        // at the sink) without a timeout retry while the test observes it.
        request_timeout: Duration::from_secs(10),
        stamp_identity: true,
        attempt_accounting: AttemptAccounting::Legacy,
        ..Default::default()
    }
}

#[cfg(feature = "test-mutants")]
fn with_mutant(mut cfg: ConsumerConfig, m: Mutant) -> ConsumerConfig {
    cfg.mutant = m;
    cfg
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

fn ingest_n(port: u16, token: &str, n: u64, seq: &mut u64) {
    for _ in 0..n {
        *seq += 1;
        let body = logs_request(vec![make_log(*seq)], vec![]);
        assert_eq!(post_logs(port, token, body).status, 200, "ingest log {seq}");
    }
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

/// Spawn one consumer run and return its shutdown sender + join handle.
fn spawn_consumer(
    app: &Arc<App>,
    url: String,
    cfg: ConsumerConfig,
) -> (watch::Sender<bool>, tokio::task::JoinHandle<ConsumerStats>) {
    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn(consumer::run(
        Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url,
        cfg,
        rx,
    ));
    (tx, handle)
}

/// Phase 1 for a committed-with-dropped-reply prior intent, synchronised on
/// durable state rather than timing: pass the legacy fence for real (the mode
/// becomes Probe with no row yet), take resolve evidence away, then ingest the
/// row so its commit-drop attempt can never be settled before the graceful
/// stop. Evidence is restored on return.
async fn committed_unsettled_prior(
    app: &Arc<App>,
    port: u16,
    token: &str,
    sink: &AttemptSink,
    url: &str,
    probe_addr: SocketAddr,
    seq: &mut u64,
) {
    let (tx, handle) = spawn_consumer(app, url.to_string(), probe_cfg(probe_addr));
    wait_for(
        || async { app.logs().attempt_mode().unwrap() == Some(AttemptMode::Probe) },
        Duration::from_secs(5),
    )
    .await;
    sink.set_resolve_down(true).await;
    ingest_n(port, token, 1, seq);
    wait_for(
        || async { sink.deliveries_for("alpha").await == 1 },
        Duration::from_secs(5),
    )
    .await;
    let _ = tx.send(true);
    let _ = handle.await.unwrap();
    sink.set_resolve_down(false).await;
}

// ---------------------------------------------------------------------------
// Cold probe-down restart: a committed prior intent is loaded and charged in
// memory only (no writes, no sends), and three restarts leave the intent set
// byte-equal while intake keeps returning 200.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn cold_probe_down_restarts_are_write_free() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", SinkMode::CommitThenDropReply).await;

    let mut seq = 0u64;
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    // Phase 1: commit with a dropped reply; stop before the consumer resolves
    // it, leaving a durable committed intent.
    committed_unsettled_prior(&app, port, &p.token, &sink, &url, probe_addr, &mut seq).await;
    let prior = app.logs().attempts().unwrap();
    assert_eq!(prior.len(), 1, "one durable committed intent expected");
    assert_eq!(status_attempts(port, &p.token, "logs"), probe_count(1));

    // Bring the probe down and restart three times: each restart loads the
    // intent, charges it in memory and sends nothing.
    sink.set_probe_down(true).await;
    for _ in 0..3 {
        let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
        tokio::time::sleep(Duration::from_millis(200)).await;
        // S6d: the outage changes neither the evidence nor the count.
        assert_eq!(status_attempts(port, &p.token, "logs"), probe_count(1));
        let _ = tx.send(true);
        let stats = handle.await.unwrap();
        assert_eq!(stats.dispatched, 0, "no hello: zero dispatch");
        assert_eq!(sink.attempts_for("alpha").await, 1, "no redispatch");
        assert_eq!(status_attempts(port, &p.token, "logs"), probe_count(1));
    }

    // The intent set is byte-equal (never settled, never released), and intake
    // keeps returning 200.
    assert_eq!(app.logs().attempts().unwrap(), prior, "intents byte-equal");
    ingest_n(port, &p.token, 1, &mut seq);
    assert_eq!(sink.deliveries_for("alpha").await, 1);
}

// ---------------------------------------------------------------------------
// Committed prior intent: reconciles with zero redispatch and settles the row.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn prior_committed_settles_zero_sends() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", SinkMode::CommitThenDropReply).await;

    let mut seq = 0u64;
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    // Phase 1: commit, stop before the settle (durable committed intent).
    committed_unsettled_prior(&app, port, &p.token, &sink, &url, probe_addr, &mut seq).await;
    assert_eq!(app.logs().attempts().unwrap().len(), 1);

    // Phase 2: the probe resolves `committed` → settle accepted, zero sends.
    sink.set_mode("alpha", SinkMode::Ok).await;
    let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
    wait_for(
        || async { app.logs().attempts().unwrap().is_empty() },
        Duration::from_secs(5),
    )
    .await;
    let _ = tx.send(true);
    let stats = handle.await.unwrap();
    assert_eq!(
        stats.dispatched, 0,
        "no redispatch after a committed prior intent"
    );
    assert_eq!(sink.deliveries_for("alpha").await, 1);
    assert_eq!(sink.attempts_for("alpha").await, 1);
    assert!(
        app.logs().read(0, usize::MAX).unwrap().is_empty(),
        "row settled and deleted"
    );
}

// ---------------------------------------------------------------------------
// Sink restart: open orphans abort and are resent exactly once each.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn sink_restart_aborts_orphans_then_resends_once() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    // Long hang so the attempts stay open through the restart.
    sink.set_max_handle_ms(10_000).await;
    sink.set_mode("alpha", SinkMode::Hang).await;
    let (btoken, _) = provision_tenant(&app, &p.owner_token, "beta").await;
    sink.set_mode("beta", SinkMode::Hang).await;

    let mut seq = 0u64;
    ingest_n(port, &p.token, 1, &mut seq);
    ingest_n(port, &btoken, 1, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    // Phase 1: both attempts register and stay open; stop with two open intents.
    {
        let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
        wait_for(
            || async {
                sink.attempts_for("alpha").await == 1 && sink.attempts_for("beta").await == 1
            },
            Duration::from_secs(5),
        )
        .await;
        let _ = tx.send(true);
        let _ = handle.await.unwrap();
    }
    assert_eq!(app.logs().attempts().unwrap().len(), 2);

    // The sink restarts: every open attempt aborts; terminal states are kept.
    sink.restart().await;

    // Phase 2: both resolve aborted, are released and redispatched exactly once.
    sink.set_mode("alpha", SinkMode::Ok).await;
    sink.set_mode("beta", SinkMode::Ok).await;
    let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
    wait_for(
        || async {
            sink.deliveries_for("alpha").await == 1 && sink.deliveries_for("beta").await == 1
        },
        Duration::from_secs(10),
    )
    .await;
    wait_for(
        || async { app.logs().attempts().unwrap().is_empty() },
        Duration::from_secs(5),
    )
    .await;
    let _ = tx.send(true);
    let stats = handle.await.unwrap();
    assert_eq!(stats.dispatched, 2, "one redispatch per aborted orphan");
    assert_eq!(sink.deliveries_for("alpha").await, 1);
    assert_eq!(sink.deliveries_for("beta").await, 1);
    assert_eq!(sink.attempts_for("alpha").await, 2, "original + redispatch");
    assert_eq!(sink.attempts_for("beta").await, 2);
}

// ---------------------------------------------------------------------------
// Registry wipe across the restart: fail closed — zero sends, zero releases,
// the intent set byte-equal.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn registry_wipe_restart_fail_closed() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", SinkMode::CommitThenDropReply).await;

    let mut seq = 0u64;
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    committed_unsettled_prior(&app, port, &p.token, &sink, &url, probe_addr, &mut seq).await;
    let prior = app.logs().attempts().unwrap();
    assert_eq!(prior.len(), 1);

    sink.wipe_registry().await;

    // Phase 2: the registry changed → mismatch → charge kept, dispatch stopped.
    let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = tx.send(true);
    let stats = handle.await.unwrap();
    assert_eq!(stats.faulted, 0, "park-free fail-closed");
    assert_eq!(stats.dispatched, 0);
    assert_eq!(app.logs().attempts().unwrap(), prior, "intents byte-equal");
    // S6d: `probe` is an accounting mode, not a claim the registry matches.
    assert_eq!(status_attempts(port, &p.token, "logs"), probe_count(1));
    assert_eq!(sink.deliveries_for("alpha").await, 1, "no redispatch");
}

// ---------------------------------------------------------------------------
// Changed limits: 12 prior intents re-admitted under orphan_max=2, per_tenant=1,
// max_in_flight=1. Exact placement by position; nothing dropped; no fresh send
// until |attempts| < 3; all resolve.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn changed_limits_placement_and_drain() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_max_handle_ms(10_000).await;

    let mut tokens: HashMap<String, String> = HashMap::new();
    tokens.insert("alpha".to_string(), p.token.clone());
    let mut names = vec!["alpha".to_string()];
    for i in 1..12 {
        let name = format!("t{i}");
        let (tok, _) = provision_tenant(&app, &p.owner_token, &name).await;
        tokens.insert(name.clone(), tok);
        names.push(name);
    }
    let mut seq = 0u64;
    for name in &names {
        sink.set_mode(name, SinkMode::Hang).await;
        ingest_n(port, &tokens[name], 1, &mut seq);
    }

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    // Phase 1 (default caps): saturate to 12 outstanding intents and wait until
    // every send has registered at the sink (so each prior intent maps to an
    // open sink attempt, never a "never reached" id), then stop.
    {
        let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
        wait_for(
            || async {
                let mut total = 0;
                for name in &names {
                    total += sink.attempts_for(name).await;
                }
                total == 12 && app.logs().attempts().unwrap().len() == 12
            },
            Duration::from_secs(10),
        )
        .await;
        let _ = tx.send(true);
        let _ = handle.await.unwrap();
    }
    let prior = app.logs().attempts().unwrap();
    assert_eq!(prior.len(), 12);

    // Phase 2 with changed limits. All 12 are retained; placement is by
    // position; no fresh send while |attempts| >= 3.
    let mut cfg = probe_cfg(probe_addr);
    cfg.orphan_max = 2;
    cfg.orphan_per_tenant_max = 1;
    cfg.max_in_flight = 1;
    for name in &names {
        sink.set_mode(name, SinkMode::Ok).await;
    }
    let (tx, handle) = spawn_consumer(&app, url.clone(), cfg);
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Before the sink aborts the open attempts: nothing dropped, no fresh send.
    let kept = app.logs().attempts().unwrap();
    assert_eq!(kept, prior, "all 12 intents retained, none dropped");
    // S6d: status reports every prior charge, above the new limit of 3. The
    // sink holds all of them open, so the per-tenant snapshots add up.
    let mut reported = 0;
    for name in &names {
        let (evidence, count) = status_attempts(port, &tokens[name], "logs");
        assert_eq!((evidence.as_str(), count), ("probe", Some(1)), "{name}");
        reported += count.unwrap();
    }
    assert_eq!(reported, 12);
    assert_eq!(app.logs().attempts().unwrap(), prior, "still quiescent");
    assert_eq!(sink.deliveries_for("alpha").await, 0, "no fresh send yet");

    // The sink restarts, aborting all open attempts; they are released and
    // redispatched exactly once each, and the durable set drains to empty.
    sink.restart().await;
    wait_for(
        || async {
            for name in &names {
                if sink.deliveries_for(name).await != 1 {
                    return false;
                }
            }
            true
        },
        Duration::from_secs(20),
    )
    .await;
    wait_for(
        || async { app.logs().attempts().unwrap().is_empty() },
        Duration::from_secs(5),
    )
    .await;
    let _ = tx.send(true);
    let stats = handle.await.unwrap();

    for name in &names {
        assert_eq!(
            status_attempts(port, &tokens[name], "logs"),
            probe_count(0),
            "{name} drained"
        );
    }

    // Placement: orphan_peak is the 2-slot budget, the rest overflow.
    assert_eq!(stats.orphan_peak, 2, "orphan_peak {}", stats.orphan_peak);
    assert!(
        stats.overflow_peak >= 10,
        "overflow {}",
        stats.overflow_peak
    );
    for name in &names {
        assert_eq!(
            sink.deliveries_for(name).await,
            1,
            "{name} delivered exactly once"
        );
    }
}

// ---------------------------------------------------------------------------
// Held prior intent (C17): an offline revoke between phases leaves the intent
// on a held row; a committed answer settles accepted+held with the ambiguity
// and revoked-after-dispatch flags, and zero redispatch.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn held_prior_intent_committed_flags() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", SinkMode::CommitThenDropReply).await;

    let mut seq = 0u64;
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    committed_unsettled_prior(&app, port, &p.token, &sink, &url, probe_addr, &mut seq).await;
    assert_eq!(app.logs().attempts().unwrap().len(), 1);

    // Offline revoke: hold the still-unsettled row; the intent stays.
    let owner = Key::from_token(&p.owner_token).unwrap();
    app.revoke_and_hold(&owner, &p.tenant, &p.credential_id)
        .unwrap();

    sink.set_mode("alpha", SinkMode::Ok).await;
    let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
    wait_for(
        || async { app.logs().attempts().unwrap().is_empty() },
        Duration::from_secs(5),
    )
    .await;
    let _ = tx.send(true);
    let stats = handle.await.unwrap();
    assert_eq!(
        stats.dispatched, 0,
        "no redispatch on a held committed prior intent"
    );

    let rows = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(rows.len(), 1, "held row retained");
    assert!(rows[0].auth_hold, "row held");
    assert_eq!(
        rows[0].outcome,
        Some(observer_ingest_log::Outcome::Accepted)
    );
    assert_eq!(
        rows[0].flags,
        FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK | FLAG_REVOKED_AFTER_DISPATCH,
        "flags {:#x}",
        rows[0].flags
    );
    assert_eq!(sink.deliveries_for("alpha").await, 1);
}

// ---------------------------------------------------------------------------
// Warm resolve failure: a validated hello (this epoch) keeps unrelated rows
// delivering while the prior open charge is kept and never resent.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn warm_probe_down_prior_kept_unrelated_deliver() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    // alpha hangs long enough to stay open through phase 2.
    sink.set_max_handle_ms(5_000).await;
    sink.set_mode("alpha", SinkMode::Hang).await;
    let (btoken, _) = provision_tenant(&app, &p.owner_token, "beta").await;
    sink.set_mode("beta", SinkMode::Ok).await;

    let mut seq = 0u64;
    ingest_n(port, &p.token, 1, &mut seq);
    ingest_n(port, &btoken, 1, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    // Phase 1: alpha hangs (open), beta delivers; stop with alpha's open intent.
    {
        let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
        wait_for(
            || async {
                sink.attempts_for("alpha").await == 1
                    && sink.deliveries_for("beta").await == 1
                    // beta's settle is durable (its 200 was processed), so
                    // only alpha's open intent remains at the graceful stop.
                    && app.logs().attempts().unwrap().len() == 1
            },
            Duration::from_secs(5),
        )
        .await;
        let _ = tx.send(true);
        let _ = handle.await.unwrap();
    }
    let prior = app.logs().attempts().unwrap();
    assert_eq!(prior.len(), 1);

    // Phase 2: probe up first (hello validated, resolve reports alpha `open`),
    // then the probe goes down.
    let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
    tokio::time::sleep(Duration::from_millis(150)).await;
    sink.set_probe_down(true).await;

    // beta's fresh row still delivers (hello_done stays true); alpha is kept.
    ingest_n(port, &btoken, 1, &mut seq);
    wait_for(
        || async { sink.deliveries_for("beta").await == 2 },
        Duration::from_secs(5),
    )
    .await;
    wait_for(
        || async { app.logs().attempts().unwrap() == prior },
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(
        sink.deliveries_for("alpha").await,
        0,
        "alpha never resent while open"
    );
    assert_eq!(sink.attempts_for("alpha").await, 1, "alpha sent once");

    let _ = tx.send(true);
    let stats = handle.await.unwrap();
    assert_eq!(stats.dispatched, 1, "only beta's fresh row dispatched");
}

// ---------------------------------------------------------------------------
// Kill after the intent, before the send (crash child, failpoints-gated):
// the durable intent is reconciled as unknown → fenced → refused, then sent
// exactly once.
// ---------------------------------------------------------------------------

#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn kill_after_intent_before_send_redelivers_once() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app, serve_handle) = {
        let app = Arc::new(App::open(&dir.0, Config::default()).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let app2 = app.clone();
        let handle = tokio::spawn(async move {
            let _ = observer_observe::ingest::serve(listener, app2).await;
        });
        (port, app, handle)
    };
    ingest_n(port, &p.token, 1, &mut 0u64);
    serve_handle.abort();
    let _ = serve_handle.await;
    drop(app);

    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", SinkMode::Ok).await;

    let barrier = dir.0.join("s6c-barrier");
    std::fs::create_dir_all(&barrier).unwrap();
    let probe_addr = format!("127.0.0.1:{}", sink.probe_port());
    let sink_url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    let mut guard = ChildGuard(
        std::process::Command::new(env!("CARGO_BIN_EXE_consumer-crash-child"))
            .arg(&dir.0)
            .arg(&sink_url)
            .arg(&barrier)
            .arg("--probe")
            .arg(&probe_addr)
            .spawn()
            .expect("spawn consumer crash child"),
    );
    let marker = barrier.join("begin_attempts_after_commit.reached");
    let deadline = Instant::now() + Duration::from_secs(15);
    while !marker.exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        marker.exists(),
        "begin-attempts-after-commit pause never reached"
    );
    guard.kill();
    guard.wait();

    // Phase 2 in-process: reconcile the durable intent against the sink (which
    // never saw the attempt): unknown → fenced → refused → redelivered once.
    let app = Arc::new(App::open(&dir.0, Config::default()).unwrap());
    assert_eq!(app.logs().attempts().unwrap().len(), 1, "intent durable");
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let (tx, handle) = spawn_consumer(&app, sink_url.clone(), probe_cfg(probe_addr));
    wait_for(
        || async { sink.deliveries_for("alpha").await == 1 },
        Duration::from_secs(10),
    )
    .await;
    wait_for(
        || async { app.logs().attempts().unwrap().is_empty() },
        Duration::from_secs(5),
    )
    .await;
    let _ = tx.send(true);
    let stats = handle.await.unwrap();
    assert_eq!(
        stats.dispatched, 1,
        "exactly one redelivery after the fence"
    );
    assert_eq!(sink.deliveries_for("alpha").await, 1);
    assert_eq!(sink.attempts_for("alpha").await, 1);
}

// ---------------------------------------------------------------------------
// Kill during reconciliation (crash child, failpoints-gated): an end-attempts
// that commits before the kill is durable — the next reconciliation sees the
// intent gone, so the row is redispatched exactly once (no double send).
// ---------------------------------------------------------------------------

#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn kill_during_reconciliation_no_double_send() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let sink = AttemptSink::spawn().await;
    // Long hang: the attempt stays open through phase 1.
    sink.set_max_handle_ms(10_000).await;
    sink.set_mode("alpha", SinkMode::Hang).await;

    // Phase 1 (in-process): create one open prior intent, then stop and release
    // the SQLite lock so the crash child can open the log.
    {
        let app = Arc::new(App::open(&dir.0, Config::default()).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let app2 = app.clone();
        let serve_handle = tokio::spawn(async move {
            let _ = observer_observe::ingest::serve(listener, app2).await;
        });
        let mut seq = 0u64;
        ingest_n(port, &p.token, 1, &mut seq);
        let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
        let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
        let (tx, handle) = spawn_consumer(&app, url, probe_cfg(probe_addr));
        wait_for(
            || async { sink.attempts_for("alpha").await == 1 },
            Duration::from_secs(5),
        )
        .await;
        let _ = tx.send(true);
        let _ = handle.await.unwrap();
        assert_eq!(app.logs().attempts().unwrap().len(), 1);
        serve_handle.abort();
        let _ = serve_handle.await;
        drop(app);
    }
    // The sink restarts: the open attempt aborts.
    sink.restart().await;

    // Phase 2 (child): reconcile the aborted intent; the end-attempts commit
    // pauses the writer before the reply, then the parent kills the child.
    let barrier = dir.0.join("s6c-reconcile-barrier");
    std::fs::create_dir_all(&barrier).unwrap();
    let probe_addr = format!("127.0.0.1:{}", sink.probe_port());
    let sink_url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
    let mut guard = ChildGuard(
        std::process::Command::new(env!("CARGO_BIN_EXE_consumer-crash-child"))
            .arg(&dir.0)
            .arg(&sink_url)
            .arg(&barrier)
            .arg("--probe")
            .arg(&probe_addr)
            .arg("--kill-point")
            .arg("end_attempts_after_commit")
            .spawn()
            .expect("spawn consumer crash child"),
    );
    let marker = barrier.join("end_attempts_after_commit.reached");
    let deadline = Instant::now() + Duration::from_secs(15);
    while !marker.exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        marker.exists(),
        "end-attempts-after-commit pause never reached"
    );
    guard.kill();
    guard.wait();

    // Phase 3 (in-process): the intent is gone (the release was durable); the
    // open row is redispatched exactly once.
    let app = Arc::new(App::open(&dir.0, Config::default()).unwrap());
    assert!(
        app.logs().attempts().unwrap().is_empty(),
        "intent released durably"
    );
    sink.set_mode("alpha", SinkMode::Ok).await;
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let (tx, handle) = spawn_consumer(&app, sink_url.clone(), probe_cfg(probe_addr));
    wait_for(
        || async { sink.deliveries_for("alpha").await == 1 },
        Duration::from_secs(10),
    )
    .await;
    wait_for(
        || async { app.logs().attempts().unwrap().is_empty() },
        Duration::from_secs(5),
    )
    .await;
    let _ = tx.send(true);
    let stats = handle.await.unwrap();
    assert_eq!(
        stats.dispatched, 1,
        "exactly one redispatch, no double send"
    );
    assert_eq!(sink.deliveries_for("alpha").await, 1);
    assert_eq!(sink.attempts_for("alpha").await, 2, "original + redispatch");
}

// ---------------------------------------------------------------------------
// Independent evidence (S6c review): the oracle never infers a violation from
// interval shape alone.
//   * CommittedRetried — a record physically delivered more than once where a
//     later attempt for it started after an earlier attempt had committed.
//   * ReleasedBeforeEvidence — the consumer's charge release (first instant the
//     intent left the durable set, sampled on the test's clock, an upper bound
//     on the true release) is earlier than the sink's terminal instant for that
//     attempt (same in-process `Instant` clock), or no terminal exists.
//   * ConcurrentAttempt — two attempts for one record overlap in time.
// ---------------------------------------------------------------------------

#[cfg(any(feature = "failpoints", feature = "test-mutants"))]
#[derive(Debug, PartialEq, Eq, Hash, Clone, Copy)]
enum Violation {
    CommittedRetried,
    ReleasedBeforeEvidence,
    ConcurrentAttempt,
}

/// Sample the durable attempt set every 2 ms; record the first instant each
/// seen attempt id left it (settle or release).
#[cfg(any(feature = "failpoints", feature = "test-mutants"))]
fn spawn_release_sampler(
    app: &Arc<App>,
) -> (
    watch::Sender<bool>,
    tokio::task::JoinHandle<HashMap<AttemptId, Instant>>,
) {
    let log = app.logs().clone();
    let (tx, mut rx) = watch::channel(false);
    // Seed synchronously, before the caller starts the consumer, so an intent
    // released before the task's first sample is still observed leaving.
    let initial: Vec<AttemptId> = log
        .attempts()
        .unwrap()
        .into_iter()
        .map(|a| a.attempt)
        .collect();
    let handle = tokio::spawn(async move {
        let mut seen: std::collections::HashSet<AttemptId> = initial.into_iter().collect();
        let mut left: HashMap<AttemptId, Instant> = HashMap::new();
        // One real snapshot of the durable attempt set. Records the first
        // instant each seen id left it; a read failure records nothing (never
        // infer a release without evidence).
        let sample = |seen: &mut std::collections::HashSet<AttemptId>,
                      left: &mut HashMap<AttemptId, Instant>| {
            if let Ok(cur) = log.attempts() {
                let now = Instant::now();
                let cur: std::collections::HashSet<AttemptId> =
                    cur.into_iter().map(|a| a.attempt).collect();
                for id in seen.iter() {
                    if !cur.contains(id) {
                        left.entry(*id).or_insert(now);
                    }
                }
                seen.extend(cur);
            }
        };
        loop {
            sample(&mut seen, &mut left);
            tokio::select! {
                _ = rx.changed() => {
                    // Final snapshot before returning: a settle between the
                    // last poll and the stop must still be observed.
                    sample(&mut seen, &mut left);
                    break;
                }
                _ = tokio::time::sleep(Duration::from_millis(2)) => {}
            }
        }
        left
    });
    (tx, handle)
}

#[cfg(any(feature = "failpoints", feature = "test-mutants"))]
fn classify(
    snap: &common::attempt_sink::SinkSnapshot,
    left: &HashMap<AttemptId, Instant>,
) -> std::collections::HashSet<Violation> {
    let mut v = std::collections::HashSet::new();
    // Committed retries: physical deliveries plus commit-then-start ordering.
    for (rid, deliveries) in &snap.delivered {
        if deliveries.len() < 2 {
            continue;
        }
        let ids: Vec<AttemptId> = snap
            .attempt_rids
            .iter()
            .filter(|(_, r)| *r == rid)
            .map(|(id, _)| *id)
            .collect();
        let retried = ids.iter().any(|a| {
            matches!(snap.phases.get(a), Some(AttemptPhase::Committed { .. }))
                && ids.iter().any(|b| {
                    b != a
                        && match (snap.terminals.get(a), snap.starts.get(b)) {
                            (Some(ta), Some(sb)) => sb >= ta,
                            _ => false,
                        }
                })
        });
        if retried {
            v.insert(Violation::CommittedRetried);
        }
    }
    // Release vs terminal, one clock.
    for (id, t_left) in left {
        match snap.terminals.get(id) {
            Some(term) if term <= t_left => {}
            _ => {
                v.insert(Violation::ReleasedBeforeEvidence);
            }
        }
    }
    // Overlap by intervals.
    for intervals in snap.intervals.values() {
        let mut s = intervals.clone();
        s.sort_by_key(|(a, _)| *a);
        if s.windows(2).any(|w| w[1].0 < w[0].1) {
            v.insert(Violation::ConcurrentAttempt);
        }
    }
    v
}

/// Regression (S6c sampler fix): a settle between the sampler's last poll and
/// the stop must still be observed. The release and the stop are issued in one
/// synchronous turn (no await between them), so the regular 2 ms cadence cannot
/// observe the release; only the final snapshot taken on stop can.
#[cfg(any(feature = "failpoints", feature = "test-mutants"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn release_sampler_observes_settle_between_poll_and_stop() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    let mut seq = 0u64;
    ingest_n(port, &p.token, 1, &mut seq);
    let id = prior_id(1);
    let r = rows(&app);
    seed_prior(&app, &sink, &[(&r[0], id)]).await;
    assert_eq!(app.logs().attempts().unwrap().len(), 1);

    let (stop_sampler, sampler) = spawn_release_sampler(&app);
    // Let the sampler run at least one regular poll so `seen` holds the id.
    tokio::time::sleep(Duration::from_millis(10)).await;

    // Release the intent durably, then stop the sampler in the same
    // synchronous turn: the release is invisible to the regular cadence and
    // only the final snapshot on stop observes it.
    let removed = app.logs().end_attempts(&[id]).unwrap();
    assert_eq!(removed, 1, "intent durably released");
    let _ = stop_sampler.send(true);

    let left = sampler.await.unwrap();
    assert!(
        left.contains_key(&id),
        "settle between poll and stop not observed"
    );
}

// ---------------------------------------------------------------------------
// IgnorePriorIntents negative controls (test-mutants), graceful-stop fixtures:
// the mutant releases prior intents without evidence, so a committed prior row
// is re-dispatched (CommittedRetried) and an open prior row overlaps its
// redispatch (ReleasedBeforeEvidence + ConcurrentAttempt). The correct
// consumer produces no violations on either fixture, nor on a clean
// abort-then-resend fixture (simulated sink restart), which an interval-shape
// oracle would misclassify as a committed retry.
// ---------------------------------------------------------------------------

#[cfg(feature = "test-mutants")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fixture {
    /// Committed at the sink, reply dropped, stopped before the settle.
    Committed,
    /// Held open at the sink across the restart (released by the test).
    Open,
    /// Open at stop, then aborted by a simulated sink restart.
    Aborted,
}

#[cfg(feature = "test-mutants")]
async fn run_control(mutant: Option<Mutant>, fixture: Fixture) -> HashSet<Violation> {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_max_handle_ms(10_000).await;
    let mode = match fixture {
        Fixture::Committed => SinkMode::CommitThenDropReply,
        Fixture::Open => SinkMode::HoldOpen,
        Fixture::Aborted => SinkMode::Hang,
    };
    sink.set_mode("alpha", mode).await;

    let mut seq = 0u64;
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    // Phase 1: reach the prior-attempt state, then stop gracefully.
    if fixture == Fixture::Committed {
        committed_unsettled_prior(&app, port, &p.token, &sink, &url, probe_addr, &mut seq).await;
    } else {
        ingest_n(port, &p.token, 1, &mut seq);
        let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
        wait_for(
            || async { sink.attempts_for("alpha").await == 1 },
            Duration::from_secs(5),
        )
        .await;
        let _ = tx.send(true);
        let _ = handle.await.unwrap();
    }
    assert_eq!(app.logs().attempts().unwrap().len(), 1);
    if fixture == Fixture::Aborted {
        sink.restart().await;
    }

    // Phase 2: correct consumer or the IgnorePriorIntents mutant.
    let mut cfg = probe_cfg(probe_addr);
    if let Some(m) = mutant {
        cfg = with_mutant(cfg, m);
    }
    sink.set_mode("alpha", SinkMode::Ok).await;
    let (stop_sampler, sampler) = spawn_release_sampler(&app);
    let base = sink.resolves().await;
    let (tx, handle) = spawn_consumer(&app, url.clone(), cfg);
    if fixture == Fixture::Open {
        // Synchronised, not timed: release the held attempt only after the
        // consumer has either redispatched (mutant) or seen `open` twice
        // (correct consumer keeps the charge).
        wait_for(
            || async { sink.attempts_for("alpha").await >= 2 || sink.resolves().await >= base + 2 },
            Duration::from_secs(5),
        )
        .await;
        sink.release_hold_open();
    }
    wait_for(
        || async {
            app.logs().attempts().unwrap().is_empty()
                && rows(&app).iter().all(|b| b.outcome.is_some())
        },
        Duration::from_secs(10),
    )
    .await;
    let _ = tx.send(true);
    let _ = handle.await.unwrap();
    let _ = stop_sampler.send(true);
    let left = sampler.await.unwrap();

    let snap = sink.snapshot().await;
    // Every record ends physically delivered at least once (no loss).
    assert_eq!(snap.delivered.len(), 1, "record not delivered");
    if fixture == Fixture::Aborted && mutant.is_none() {
        // Non-vacuous fixture: two sequential, non-overlapping physical
        // attempts with a single delivery (an interval-shape-only oracle would
        // call this a committed retry).
        let iv = snap.intervals.values().next().expect("intervals");
        assert_eq!(iv.len(), 2, "abort + resend intervals");
        assert_eq!(snap.delivered.values().next().unwrap().len(), 1);
    }
    classify(&snap, &left)
}

#[cfg(feature = "test-mutants")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn control_ignore_prior_committed_retried() {
    let v = run_control(Some(Mutant::IgnorePriorIntents), Fixture::Committed).await;
    assert_eq!(
        v,
        HashSet::from([Violation::CommittedRetried]),
        "committed-retried violations: {v:?}"
    );
}

#[cfg(feature = "test-mutants")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn control_ignore_prior_open_overlap() {
    let v = run_control(Some(Mutant::IgnorePriorIntents), Fixture::Open).await;
    assert_eq!(
        v,
        HashSet::from([
            Violation::ReleasedBeforeEvidence,
            Violation::ConcurrentAttempt
        ]),
        "open-overlap violations: {v:?}"
    );
}

#[cfg(feature = "test-mutants")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn correct_consumer_committed_no_violation() {
    let v = run_control(None, Fixture::Committed).await;
    assert_eq!(v, HashSet::new(), "clean committed fixture: {v:?}");
}

#[cfg(feature = "test-mutants")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn correct_consumer_open_no_violation() {
    let v = run_control(None, Fixture::Open).await;
    assert_eq!(v, HashSet::new(), "clean open fixture: {v:?}");
}

#[cfg(feature = "test-mutants")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn correct_consumer_abort_resend_no_violation() {
    let v = run_control(None, Fixture::Aborted).await;
    assert_eq!(v, HashSet::new(), "clean abort/resend fixture: {v:?}");
}

// ---------------------------------------------------------------------------
// S6c legacy fence regression (blocker 2): a probe start must fence whenever
// the durable mode is not `Probe` — a missing key (pre-S6c) AND an explicit
// `Legacy` key both mean header-less work may still be open. A held header-less
// handler gates headered dispatch and mode promotion until it is released.
// ---------------------------------------------------------------------------

/// Drive one fence case: `stored_mode` is the durable attempt mode at probe
/// start (`Some(Legacy)` or `None`). Asserts the fence is actually reached,
/// no headered dispatch or mode promotion while a header-less handler is open,
/// and that release promotes the mode durably to `Probe` before the one
/// headered dispatch.
async fn assert_fence_holds_until_release(stored_mode: Option<AttemptMode>) {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", SinkMode::HoldOpen).await;

    // One open row for alpha. A legacy consumer sends it header-less and the
    // sink holds that handler open (pre-fence legacy work still in flight).
    let mut seq = 0u64;
    ingest_n(port, &p.token, 1, &mut seq);

    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
    {
        let (tx, handle) = spawn_consumer(&app, url.clone(), legacy_cfg());
        wait_for(
            || async { sink.legacy_open().await == 1 },
            Duration::from_secs(5),
        )
        .await;
        let _ = tx.send(true);
        let _ = handle.await.unwrap();
    }
    assert_eq!(
        sink.legacy_open().await,
        1,
        "header-less handler still open"
    );

    // Record the durable mode exactly as this case requires.
    app.logs().set_attempt_mode(stored_mode).unwrap();

    // A probe consumer must fence and must not dispatch (headered) or promote
    // the mode while the header-less handler is still open.
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
    wait_for(
        || async { sink.legacy_fenced().await },
        Duration::from_secs(5),
    )
    .await;

    // Bounded negative window: while the header-less handler is open, no
    // headered dispatch and no mode promotion.
    let deadline = Instant::now() + Duration::from_millis(300);
    while Instant::now() < deadline {
        assert_eq!(
            sink.attempts_for("alpha").await,
            0,
            "headered dispatch while header-less work is open"
        );
        assert_eq!(
            app.logs().attempt_mode().unwrap(),
            stored_mode,
            "mode promoted before the header-less handler was released"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        sink.legacy_open().await,
        1,
        "handler still open before release"
    );
    // S6d: a probe consumer whose fence is pending is not yet probe evidence.
    assert_eq!(status_attempts(port, &p.token, "logs"), untracked());

    // Let the subsequent headered dispatch complete: the held handler already
    // captured its own mode, so this only affects new requests.
    sink.set_mode("alpha", SinkMode::Ok).await;

    // Release the handler: the fence clears only after the mode is durably
    // recorded as Probe, then the open row is dispatched headered exactly once.
    sink.release_hold_open();

    // The first time a headered attempt appears, the mode must already be
    // durably Probe — dispatch is never allowed to precede the promotion.
    let dispatch_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mode = app.logs().attempt_mode().unwrap();
        let attempts = sink.attempts_for("alpha").await;
        if attempts > 0 {
            assert_eq!(
                mode,
                Some(AttemptMode::Probe),
                "headered dispatch before the durable Probe mode"
            );
            break;
        }
        assert!(
            Instant::now() < dispatch_deadline,
            "no headered dispatch after release"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    wait_for(
        || async { app.logs().attempts().unwrap().is_empty() },
        Duration::from_secs(5),
    )
    .await;
    let _ = tx.send(true);
    let stats = handle.await.unwrap();
    assert_eq!(
        stats.dispatched, 1,
        "exactly one headered dispatch after release"
    );
    assert_eq!(sink.attempts_for("alpha").await, 1);
    assert_eq!(status_attempts(port, &p.token, "logs"), probe_count(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn legacy_fence_gates_on_explicit_stored_legacy() {
    assert_fence_holds_until_release(Some(AttemptMode::Legacy)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn legacy_fence_gates_on_missing_mode() {
    assert_fence_holds_until_release(None).await;
}

// ---------------------------------------------------------------------------
// S6c guard regressions (synthetic prior-epoch fixtures). Each test seeds the
// exact durable prior state (rows, intents, registry binding, mode) and the
// sink-side attempt phases, so the guarded path runs deterministically. Each
// is paired with a disposable mutant check of the guard it covers.
// ---------------------------------------------------------------------------

/// Durable drain: no intent and no unsettled row in the logs signal.
fn drained(app: &Arc<App>) -> bool {
    app.logs().attempts().unwrap().is_empty() && rows(app).iter().all(|b| b.outcome.is_some())
}

/// Every retained row of the logs signal, ascending by position.
fn rows(app: &Arc<App>) -> Vec<StoredBatch> {
    app.logs().read(0, usize::MAX).unwrap()
}

/// A synthetic prior-epoch attempt id (never collides with a drawn epoch in
/// practice; the sequencer re-draws on collision anyway).
fn prior_id(counter: u64) -> AttemptId {
    AttemptId {
        epoch: 0x5eed_0000_0000_0001,
        counter,
    }
}

/// Seed a probe-used log: bind the sink's registry, record the Probe mode
/// (fence already passed), and begin one intent per `(row, id)`.
async fn seed_prior(app: &Arc<App>, sink: &AttemptSink, intents: &[(&StoredBatch, AttemptId)]) {
    app.logs()
        .bind_attempt_registry(sink.registry().await)
        .unwrap();
    app.logs()
        .set_attempt_mode(Some(AttemptMode::Probe))
        .unwrap();
    let group: Vec<AttemptIntent> = intents
        .iter()
        .map(|(r, id)| AttemptIntent {
            attempt: *id,
            position: r.position,
            batch_id: r.batch_id,
            tenant: r.tenant,
        })
        .collect();
    app.logs().begin_attempts(&group, 64).unwrap();
}

async fn stop(
    tx: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<ConsumerStats>,
) -> ConsumerStats {
    let _ = tx.send(true);
    handle.await.unwrap()
}

/// Mutant (a): a prior-epoch settle must not advance the OLD lane cursor. A
/// later row's prior intent resolves `committed` while an earlier row of the
/// same tenant is open with no intent; the earlier row must still be selected
/// and delivered exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn prior_settle_keeps_earlier_open_row_selectable() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", SinkMode::Ok).await;
    let mut seq = 0u64;
    ingest_n(port, &p.token, 2, &mut seq);
    let r = rows(&app);
    assert_eq!(r.len(), 2);
    let later = &r[1];
    let id = prior_id(1);
    seed_prior(&app, &sink, &[(later, id)]).await;
    sink.seed_attempt(id, AttemptPhase::Committed { rejected: 0 })
        .await;

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
    let (tx, handle) = spawn_consumer(&app, url, probe_cfg(probe_addr));
    wait_for(
        || async { sink.deliveries_for("alpha").await == 1 },
        Duration::from_secs(5),
    )
    .await;
    wait_for(
        || async {
            rows(&app).iter().all(|b| b.outcome.is_some())
                && app.logs().attempts().unwrap().is_empty()
        },
        Duration::from_secs(5),
    )
    .await;
    let stats = stop(tx, handle).await;
    assert_eq!(stats.faulted, 0);
    // The earlier row was sent exactly once; the committed later row never.
    assert_eq!(sink.attempts_for("alpha").await, 1);
    let snap = sink.snapshot().await;
    assert_eq!(snap.delivered.len(), 1);
    assert!(snap.delivered.values().all(|v| v.len() == 1));
    // The delivered record is the earlier row's (the later one settled).
    assert!(rows(&app).iter().all(|b| b.outcome.is_some()));
}

/// Mutant (d): prior intents with an unbound registry park before any probe,
/// write or send (a wiped log must never silently trust an unknown sink).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn unbound_registry_with_intents_parks() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", SinkMode::Ok).await;
    let mut seq = 0u64;
    ingest_n(port, &p.token, 1, &mut seq);
    let r = rows(&app);
    app.logs()
        .set_attempt_mode(Some(AttemptMode::Probe))
        .unwrap();
    app.logs()
        .begin_attempts(
            &[AttemptIntent {
                attempt: prior_id(1),
                position: r[0].position,
                batch_id: r[0].batch_id,
                tenant: r[0].tenant,
            }],
            64,
        )
        .unwrap();
    assert_eq!(app.logs().attempt_registry().unwrap(), None);
    let prior = app.logs().attempts().unwrap();

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
    let (tx, handle) = spawn_consumer(&app, url, probe_cfg(probe_addr));
    // The consumer parks on its own (the run returns) within a bound.
    let stats = match tokio::time::timeout(Duration::from_secs(5), handle).await {
        Ok(j) => j.unwrap(),
        Err(_) => {
            let _ = tx.send(true);
            panic!("consumer did not park on intents with an unbound registry");
        }
    };
    assert_eq!(stats.faulted, 1, "parked");
    assert_eq!(sink.probe_connects().await, 0, "no probe before the park");
    assert_eq!(sink.attempts_for("alpha").await, 0, "no send");
    assert_eq!(
        app.logs().attempt_registry().unwrap(),
        None,
        "nothing bound"
    );
    assert_eq!(app.logs().attempts().unwrap(), prior, "intents byte-equal");
}

/// Mutant (c) + legacy transitions: a legacy start over a probe-used log clears
/// the mode key durably before its first send; a later probe start fences the
/// sink again and records Probe before its first headered send.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn legacy_start_clears_probe_mode_then_probe_refences() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", SinkMode::Ok).await;
    let mut seq = 0u64;
    ingest_n(port, &p.token, 1, &mut seq);
    app.logs()
        .set_attempt_mode(Some(AttemptMode::Probe))
        .unwrap();
    assert_eq!(status_attempts(port, &p.token, "logs"), probe_count(0));
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    // Legacy run: the first header-less delivery is only ever observed with the
    // key already cleared.
    let (tx, handle) = spawn_consumer(&app, url.clone(), legacy_cfg());
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mode = app.logs().attempt_mode().unwrap();
        let delivered = sink.snapshot().await.delivered.len();
        if delivered > 0 {
            assert_eq!(mode, None, "legacy send before the mode key was cleared");
            assert_eq!(status_attempts(port, &p.token, "logs"), untracked());
            break;
        }
        assert!(Instant::now() < deadline, "no legacy delivery");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    wait_for(|| async { drained(&app) }, Duration::from_secs(5)).await;
    let stats = stop(tx, handle).await;
    assert_eq!(stats.faulted, 0);
    assert_eq!(app.logs().attempt_mode().unwrap(), None);
    assert_eq!(status_attempts(port, &p.token, "logs"), untracked());
    assert!(!sink.legacy_fenced().await);

    // Probe run: the cleared key forces the fence again before any send.
    ingest_n(port, &p.token, 1, &mut seq);
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let (tx, handle) = spawn_consumer(&app, url, probe_cfg(probe_addr));
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mode = app.logs().attempt_mode().unwrap();
        if sink.attempts_for("alpha").await > 0 {
            assert!(sink.legacy_fenced().await, "headered send before the fence");
            assert_eq!(mode, Some(AttemptMode::Probe), "headered send before Probe");
            assert_eq!(status_attempts(port, &p.token, "logs").0, "probe");
            break;
        }
        assert!(Instant::now() < deadline, "no headered send");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    wait_for(
        || async { sink.deliveries_for("alpha").await == 1 },
        Duration::from_secs(5),
    )
    .await;
    let _ = stop(tx, handle).await;
    assert_eq!(sink.attempts_for("alpha").await, 1);
}

/// The fenced sink refuses header-less work retryably: a legacy run after a
/// probe run stalls (no commit, no quarantine, row stays open), and the next
/// probe run delivers that row exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn legacy_after_probe_on_fenced_sink_stalls_without_quarantine() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", SinkMode::Ok).await;
    let mut seq = 0u64;
    ingest_n(port, &p.token, 1, &mut seq);
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    // Probe run: fences the sink and delivers row 1 (settle durable before the
    // stop, so the legacy start below has no intent to park on).
    let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
    wait_for(
        || async { sink.deliveries_for("alpha").await == 1 && drained(&app) },
        Duration::from_secs(5),
    )
    .await;
    let _ = stop(tx, handle).await;
    assert!(sink.legacy_fenced().await);

    // Legacy run: row 2 is refused retryably (header-less after the fence).
    ingest_n(port, &p.token, 1, &mut seq);
    let mut lcfg = legacy_cfg();
    lcfg.request_timeout = Duration::from_millis(500);
    let (tx, handle) = spawn_consumer(&app, url.clone(), lcfg);
    wait_for(
        || async { sink.legacy_refused().await >= 3 },
        Duration::from_secs(5),
    )
    .await;
    let stats = stop(tx, handle).await;
    // After the stop the sink's count is final; a single tenant has at most
    // one request in flight, so at most one refusal went unprocessed.
    let refused = sink.legacy_refused().await as u64;
    assert_eq!(stats.permanent, 0, "fenced refusal must not quarantine");
    assert!(
        stats.retryable + 1 >= refused && stats.retryable >= 2,
        "retryable {} of {refused} refusals",
        stats.retryable
    );
    let open: Vec<_> = rows(&app)
        .into_iter()
        .filter(|b| b.outcome.is_none())
        .collect();
    assert_eq!(open.len(), 1, "row 2 stays open (not Rejected)");
    assert_eq!(
        sink.snapshot().await.delivered.len(),
        1,
        "row 2 never committed"
    );

    // Probe again: the cleared key fences again (open == 0), then row 2 is
    // delivered exactly once, headered.
    let (tx, handle) = spawn_consumer(&app, url, probe_cfg(probe_addr));
    wait_for(
        || async { sink.deliveries_for("alpha").await == 2 },
        Duration::from_secs(5),
    )
    .await;
    wait_for(
        || async {
            app.logs().attempts().unwrap().is_empty()
                && rows(&app).iter().all(|b| b.outcome.is_some())
        },
        Duration::from_secs(5),
    )
    .await;
    let _ = stop(tx, handle).await;
    assert_eq!(sink.attempts_for("alpha").await, 2);
    assert_eq!(app.logs().attempt_mode().unwrap(), Some(AttemptMode::Probe));
    let snap = sink.snapshot().await;
    assert!(snap.delivered.values().all(|v| v.len() == 1));
}

/// Mutant (e) + decreased caps with fresh rows: under orphan_max=2,
/// per_tenant=1, max_in_flight=3, prior intents on t, u (lower positions) take
/// the orphan budget and alpha's three prior intents all overflow. While the
/// charged overflow is ≥ max_in_flight no fresh row is sent; when one alpha
/// overflow entry is released, a fresh tenant may send but alpha must not
/// (its other overflow charges still hold its slot).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn decreased_caps_same_tenant_overflow_holds_slot() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    let mut tokens: HashMap<String, String> = HashMap::new();
    tokens.insert("alpha".to_string(), p.token.clone());
    for name in ["t", "u", "v"] {
        let (tok, _) = provision_tenant(&app, &p.owner_token, name).await;
        tokens.insert(name.to_string(), tok);
    }
    for name in ["alpha", "t", "u", "v"] {
        sink.set_mode(name, SinkMode::Ok).await;
    }
    let mut seq = 0u64;
    ingest_n(port, &tokens["t"], 1, &mut seq);
    ingest_n(port, &tokens["u"], 1, &mut seq);
    ingest_n(port, &tokens["alpha"], 3, &mut seq);
    ingest_n(port, &tokens["v"], 1, &mut seq); // fresh row, no intent
    let r = rows(&app);
    assert_eq!(r.len(), 6);
    let ids: Vec<AttemptId> = (1..=5).map(prior_id).collect();
    let pairs: Vec<(&StoredBatch, AttemptId)> = (0..5).map(|i| (&r[i], ids[i])).collect();
    seed_prior(&app, &sink, &pairs).await;
    for id in &ids {
        sink.seed_attempt(*id, AttemptPhase::Open).await;
    }

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
    let mut cfg = probe_cfg(probe_addr);
    cfg.orphan_max = 2;
    cfg.orphan_per_tenant_max = 1;
    cfg.max_in_flight = 3;
    let (tx, handle) = spawn_consumer(&app, url, cfg);

    // Window 1: three overflow charges ≥ max_in_flight → no fresh send.
    let base = sink.resolves().await;
    wait_for(
        || async { sink.resolves().await >= base + 3 },
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(
        sink.attempts_for("v").await,
        0,
        "fresh send while charged ≥ max_in_flight"
    );
    assert_eq!(sink.attempts_for("alpha").await, 0);
    assert_eq!(app.logs().attempts().unwrap().len(), 5, "nothing dropped");

    // Release alpha's first overflow entry (aborted): a fresh row may go, but
    // alpha's head must wait for its remaining overflow charges.
    sink.set_phase(ids[2], AttemptPhase::Aborted).await;
    wait_for(
        || async { sink.deliveries_for("v").await == 1 },
        Duration::from_secs(5),
    )
    .await;
    let base = sink.resolves().await;
    wait_for(
        || async { sink.resolves().await >= base + 3 },
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(
        sink.attempts_for("alpha").await,
        0,
        "alpha dispatched while its other overflow charges are outstanding"
    );
    assert_eq!(app.logs().attempts().unwrap().len(), 4);

    // Resolve everything: alpha's rows each go exactly once; t/u settle with
    // zero sends.
    sink.set_phase(ids[0], AttemptPhase::Committed { rejected: 0 })
        .await;
    sink.set_phase(ids[1], AttemptPhase::Committed { rejected: 0 })
        .await;
    sink.set_phase(ids[3], AttemptPhase::Aborted).await;
    sink.set_phase(ids[4], AttemptPhase::Refused).await;
    wait_for(
        || async { sink.deliveries_for("alpha").await == 3 },
        Duration::from_secs(5),
    )
    .await;
    wait_for(
        || async {
            app.logs().attempts().unwrap().is_empty()
                && rows(&app).iter().all(|b| b.outcome.is_some())
        },
        Duration::from_secs(5),
    )
    .await;
    let stats = stop(tx, handle).await;
    assert_eq!(stats.faulted, 0);
    assert_eq!(sink.attempts_for("alpha").await, 3);
    assert_eq!(sink.attempts_for("t").await, 0);
    assert_eq!(sink.attempts_for("u").await, 0);
    assert_eq!(sink.attempts_for("v").await, 1);
    // Placement: the two lowest positions took the orphan budget (one per
    // tenant); all three alpha intents overflowed.
    assert_eq!(stats.orphan_peak, 2);
    assert_eq!(stats.tenant_orphan_peak, 1);
    assert_eq!(stats.overflow_peak, 3);
}

/// Malformed and unverified probe evidence never releases or settles a prior
/// charge, never sends, and writes nothing; evidence that later arrives
/// resolves each charge exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn malformed_or_unverified_evidence_keeps_prior_charges() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    let (btoken, _) = provision_tenant(&app, &p.owner_token, "beta").await;
    sink.set_mode("alpha", SinkMode::Ok).await;
    sink.set_mode("beta", SinkMode::Ok).await;
    let mut seq = 0u64;
    ingest_n(port, &p.token, 1, &mut seq);
    ingest_n(port, &btoken, 1, &mut seq);
    let r = rows(&app);
    let (committed, never_seen) = (prior_id(1), prior_id(2));
    seed_prior(&app, &sink, &[(&r[0], committed), (&r[1], never_seen)]).await;
    sink.seed_attempt(committed, AttemptPhase::Committed { rejected: 0 })
        .await;
    let prior = app.logs().attempts().unwrap();

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
    sink.set_malformed_resolve(true).await;
    sink.set_fence_unknown(false).await;
    let (tx, handle) = spawn_consumer(&app, url, probe_cfg(probe_addr));

    let quiet = |stage: &'static str| {
        let app = app.clone();
        let prior = prior.clone();
        let sink = &sink;
        async move {
            assert_eq!(
                app.logs().attempts().unwrap(),
                prior,
                "{stage}: intents changed"
            );
            assert!(
                rows(&app).iter().all(|b| b.outcome.is_none()),
                "{stage}: settled"
            );
            assert_eq!(sink.attempts_for("alpha").await, 0, "{stage}: alpha sent");
            assert_eq!(sink.attempts_for("beta").await, 0, "{stage}: beta sent");
        }
    };

    // Malformed resolve reply: unreachable, nothing applied.
    let base = sink.probe_connects().await;
    wait_for(
        || async { sink.probe_connects().await >= base + 3 },
        Duration::from_secs(5),
    )
    .await;
    quiet("malformed").await;

    // Missing answers (`{}`): unverified.
    sink.set_malformed_resolve(false).await;
    sink.set_omit_answers(true).await;
    let base = sink.resolves().await;
    wait_for(
        || async { sink.resolves().await >= base + 3 },
        Duration::from_secs(5),
    )
    .await;
    quiet("missing").await;

    // Hello verified, resolve unavailable.
    sink.set_omit_answers(false).await;
    sink.set_resolve_down(true).await;
    let base = sink.hellos().await;
    wait_for(
        || async { sink.hellos().await >= base + 3 },
        Duration::from_secs(5),
    )
    .await;
    quiet("resolve down").await;

    // `unknown` (fencing disabled): the committed charge settles, the unknown
    // one is kept and never sent.
    sink.set_resolve_down(false).await;
    wait_for(
        || async { app.logs().attempts().unwrap().len() == 1 },
        Duration::from_secs(5),
    )
    .await;
    let base = sink.resolves().await;
    wait_for(
        || async { sink.resolves().await >= base + 3 },
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(app.logs().attempts().unwrap()[0].attempt, never_seen);
    assert_eq!(
        sink.attempts_for("beta").await,
        0,
        "unknown answer released"
    );

    // Fencing on: `refused` → released → sent once.
    sink.set_fence_unknown(true).await;
    wait_for(
        || async { sink.deliveries_for("beta").await == 1 },
        Duration::from_secs(5),
    )
    .await;
    wait_for(
        || async {
            app.logs().attempts().unwrap().is_empty()
                && rows(&app).iter().all(|b| b.outcome.is_some())
        },
        Duration::from_secs(5),
    )
    .await;
    let stats = stop(tx, handle).await;
    assert_eq!(stats.faulted, 0);
    assert_eq!(
        sink.attempts_for("alpha").await,
        0,
        "committed prior never resent"
    );
    assert_eq!(sink.attempts_for("beta").await, 1);
}

/// A malformed `resolve legacy` reply keeps the fence: no send and no mode
/// promotion until a well-formed `open == 0`.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn legacy_fence_malformed_reply_keeps_gate() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", SinkMode::Ok).await;
    let mut seq = 0u64;
    ingest_n(port, &p.token, 1, &mut seq);
    sink.set_malformed_legacy(true).await;
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
    let (tx, handle) = spawn_consumer(&app, url, probe_cfg(probe_addr));
    let base = sink.hellos().await;
    wait_for(
        || async { sink.hellos().await >= base + 3 },
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(
        sink.attempts_for("alpha").await,
        0,
        "send through a malformed fence reply"
    );
    assert_eq!(
        app.logs().attempt_mode().unwrap(),
        None,
        "mode promoted on malformed reply"
    );
    sink.set_malformed_legacy(false).await;
    wait_for(
        || async { sink.deliveries_for("alpha").await == 1 },
        Duration::from_secs(5),
    )
    .await;
    let _ = stop(tx, handle).await;
    assert_eq!(app.logs().attempt_mode().unwrap(), Some(AttemptMode::Probe));
    assert_eq!(sink.attempts_for("alpha").await, 1);
}

/// C17: a prior intent on a held row resolving `aborted` (graceful stop, then a
/// simulated sink restart) or `refused` (an intent the sink never saw) is
/// released with `end_attempts`; the row stays held and open, is never
/// redispatched, and its flags are neither added nor cleared.
async fn held_prior_released(refused: bool) {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_max_handle_ms(10_000).await;
    sink.set_mode("alpha", SinkMode::Hang).await;
    let mut seq = 0u64;
    ingest_n(port, &p.token, 1, &mut seq);
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    let sent_before = if refused {
        let r = rows(&app);
        seed_prior(&app, &sink, &[(&r[0], prior_id(1))]).await;
        0
    } else {
        // Graceful stop with the attempt open, then a simulated sink restart.
        let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
        wait_for(
            || async { sink.attempts_for("alpha").await == 1 },
            Duration::from_secs(5),
        )
        .await;
        let _ = stop(tx, handle).await;
        sink.restart().await;
        1
    };
    assert_eq!(app.logs().attempts().unwrap().len(), 1);
    let owner = Key::from_token(&p.owner_token).unwrap();
    app.revoke_and_hold(&owner, &p.tenant, &p.credential_id)
        .unwrap();
    let flags_before = rows(&app)[0].flags;

    sink.set_mode("alpha", SinkMode::Ok).await;
    let (tx, handle) = spawn_consumer(&app, url, probe_cfg(probe_addr));
    wait_for(
        || async { app.logs().attempts().unwrap().is_empty() },
        Duration::from_secs(5),
    )
    .await;
    // Bounded negative window: the released held row is never redispatched.
    let deadline = Instant::now() + Duration::from_millis(300);
    while Instant::now() < deadline {
        assert_eq!(
            sink.attempts_for("alpha").await,
            sent_before,
            "held row redispatched"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let stats = stop(tx, handle).await;
    assert_eq!(stats.faulted, 0);
    let r = rows(&app);
    assert_eq!(r.len(), 1);
    assert!(r[0].auth_hold, "row stays held");
    assert_eq!(r[0].outcome, None, "row stays open");
    assert_eq!(
        r[0].flags, flags_before,
        "flags unchanged by reconciliation"
    );
    assert_eq!(sink.snapshot().await.delivered.len(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn held_prior_intent_aborted_stays_held() {
    held_prior_released(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn held_prior_intent_refused_stays_held() {
    held_prior_released(true).await;
}

// ---------------------------------------------------------------------------
// Real process crash matrix (failpoints): phase 1 runs in the crash child
// (`--stamp-identity true` so per-tenant sink modes and per-record deliveries
// apply), synchronised on a failpoint barrier or on sink-observed progress,
// then SIGKILLed and reaped (`ChildGuard` also reaps on any panic). The next
// phase runs in-process so the release sampler and the sink share one clock.
// Three restart kinds are kept distinct: graceful shutdown (in-process
// `tx.send(true)`), real process kill (SIGKILL of the child) and simulated sink
// restart (`AttemptSink::restart`).
// ---------------------------------------------------------------------------

/// Open the app with an ingest listener; returns `(port, app, server)`.
#[cfg(feature = "failpoints")]
async fn open_served(dir: &std::path::Path) -> (u16, Arc<App>, tokio::task::JoinHandle<()>) {
    let app = Arc::new(App::open(dir, Config::default()).unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let app2 = app.clone();
    let handle = tokio::spawn(async move {
        let _ = observer_observe::ingest::serve(listener, app2).await;
    });
    (port, app, handle)
}

/// Stop the listener and drop the app so a child process can open the log.
#[cfg(feature = "failpoints")]
async fn close_served(app: Arc<App>, server: tokio::task::JoinHandle<()>) {
    server.abort();
    let _ = server.await;
    drop(app);
}

/// Spawn the crash child in Probe mode with identity stamping.
#[cfg(feature = "failpoints")]
fn spawn_child(
    dir: &std::path::Path,
    sink: &AttemptSink,
    barrier: &std::path::Path,
    kill_point: &str,
    trigger_at: u64,
) -> ChildGuard {
    std::fs::create_dir_all(barrier).unwrap();
    ChildGuard(
        std::process::Command::new(env!("CARGO_BIN_EXE_consumer-crash-child"))
            .arg(dir)
            .arg(format!("http://127.0.0.1:{}/v1/logs", sink.http_port()))
            .arg(barrier)
            .arg("--probe")
            .arg(format!("127.0.0.1:{}", sink.probe_port()))
            .arg("--stamp-identity")
            .arg("true")
            .arg("--kill-point")
            .arg(kill_point)
            .arg("--trigger-at")
            .arg(trigger_at.to_string())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("spawn consumer crash child"),
    )
}

#[cfg(feature = "failpoints")]
async fn wait_marker(path: &std::path::Path) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !path.exists() {
        assert!(Instant::now() < deadline, "barrier {path:?} never reached");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// `wait_marker` for the open-attempt kill test only: on timeout it reports
/// what the child and the sink show, then fails. Every step is bounded, and a
/// marker that appears during the diagnosis does not clear the failure.
#[cfg(feature = "failpoints")]
async fn wait_marker_diagnosed(
    path: &std::path::Path,
    mut guard: ChildGuard,
    sink: &AttemptSink,
) -> ChildGuard {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !path.exists() {
        if Instant::now() >= deadline {
            let report = diagnose_missing_marker(path, &mut guard.0, sink).await;
            // `ChildGuard::drop` waits without a bound, so skip it for a child
            // that the bounded cleanup could not reap.
            if !matches!(guard.0.try_wait(), Ok(Some(_))) {
                std::mem::forget(guard);
            }
            panic!("barrier {path:?} never reached\n{report}");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    guard
}

/// Never panics: an error in one step is recorded and the next step runs.
#[cfg(feature = "failpoints")]
async fn diagnose_missing_marker(
    path: &std::path::Path,
    child: &mut std::process::Child,
    sink: &AttemptSink,
) -> String {
    let observed = child.try_wait();
    let limit = Duration::from_secs(1);
    let attempts = tokio::time::timeout(limit, sink.attempts_for("alpha")).await;
    let hellos = tokio::time::timeout(limit, sink.hellos()).await;
    let resolves = tokio::time::timeout(limit, sink.resolves()).await;

    let cleanup = match &observed {
        Ok(Some(_)) => "none, the child had already exited".to_string(),
        _ => {
            let killed = child.kill();
            let deadline = Instant::now() + Duration::from_secs(2);
            let reaped = loop {
                match child.try_wait() {
                    Ok(None) if Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    other => break other,
                }
            };
            format!("kill sent by this diagnosis: {killed:?}; try_wait after it: {reaped:?}")
        }
    };
    let stderr = match child.stderr.take() {
        Some(pipe) => bounded_stderr(pipe),
        None => "not piped".to_string(),
    };
    format!(
        "child try_wait before any cleanup: {observed:?}\n\
         cleanup: {cleanup}\n\
         sink at timeout: attempts(alpha)={attempts:?} hellos={hellos:?} resolves={resolves:?}\n\
         marker visible after cleanup: {marker:?}\n\
         child stderr {stderr}",
        marker = path.try_exists(),
    )
}

/// The last 8 KiB of the child's stderr, read without blocking for at most one
/// second (a process that inherited the pipe can hold it open).
#[cfg(feature = "failpoints")]
fn bounded_stderr(mut pipe: std::process::ChildStderr) -> String {
    use std::io::{ErrorKind, Read};
    use std::os::fd::AsRawFd;

    const KEEP: usize = 8 * 1024;
    let fd = pipe.as_raw_fd();
    // SAFETY: `fd` is owned by `pipe`, which outlives both calls.
    let nonblocking = unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL);
        flags >= 0 && libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) >= 0
    };
    if !nonblocking {
        let err = std::io::Error::last_os_error();
        return format!("not read, cannot set non-blocking: {err}");
    }
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut kept = Vec::new();
    let mut total = 0;
    let mut chunk = [0u8; 4096];
    let end = loop {
        if Instant::now() >= deadline {
            break "incomplete, no EOF within 1s".to_string();
        }
        match pipe.read(&mut chunk) {
            Ok(0) => break "complete".to_string(),
            Ok(n) => {
                total += n;
                kept.extend_from_slice(&chunk[..n]);
                kept.drain(..kept.len().saturating_sub(KEEP));
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => break format!("incomplete, read failed: {e}"),
        }
    };
    format!(
        "({end}; last {} of {total} bytes):\n{}",
        kept.len(),
        String::from_utf8_lossy(&kept)
    )
}

/// Phase 1 (in-process, graceful): one committed-with-dropped-reply intent
/// with the mode durably Probe; evidence is unavailable (`resolve` down), so
/// the intent cannot settle before the stop; the log is closed on return.
#[cfg(feature = "failpoints")]
async fn committed_prior_graceful(dir: &std::path::Path, p: &Provisioned, sink: &AttemptSink) {
    let (port, app, server) = open_served(dir).await;
    sink.set_mode("alpha", SinkMode::CommitThenDropReply).await;
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
    committed_unsettled_prior(&app, port, &p.token, sink, &url, probe_addr, &mut 0u64).await;
    assert_eq!(app.logs().attempts().unwrap().len(), 1);
    close_served(app, server).await;
}

/// In-process reconciliation of a committed prior intent: settles with zero
/// sends; evidence checked independently.
#[cfg(feature = "failpoints")]
async fn reconcile_committed_zero_sends(dir: &std::path::Path, sink: &AttemptSink) {
    let app = Arc::new(App::open(dir, Config::default()).unwrap());
    let prior = app.logs().attempts().unwrap();
    assert_eq!(prior.len(), 1, "committed intent durable across the crash");
    sink.set_resolve_down(false).await;
    sink.set_probe_down(false).await;
    sink.set_mode("alpha", SinkMode::Ok).await;
    let (stop_sampler, sampler) = spawn_release_sampler(&app);
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
    let (tx, handle) = spawn_consumer(&app, url, probe_cfg(probe_addr));
    wait_for(
        || async { app.logs().attempts().unwrap().is_empty() && rows(&app).is_empty() },
        Duration::from_secs(5),
    )
    .await;
    let stats = stop(tx, handle).await;
    let _ = stop_sampler.send(true);
    let left = sampler.await.unwrap();
    assert_eq!(stats.faulted, 0);
    // Physical evidence: one attempt, one per-record delivery.
    assert_eq!(
        sink.attempts_for("alpha").await,
        1,
        "committed prior resent"
    );
    let snap = sink.snapshot().await;
    assert_eq!(snap.delivered.len(), 1);
    assert!(snap.delivered.values().all(|d| d.len() == 1));
    assert!(left.contains_key(&prior[0].attempt), "settle not observed");
    let v = classify(&snap, &left);
    assert!(v.is_empty(), "violations {v:?}");
}

/// Real kill after the send while the attempt is open at the sink: the charge
/// is kept (zero sends) while the probe answers `open`; after a simulated sink
/// restart aborts it, it is released only after the terminal and resent once.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn real_kill_after_send_open_kept_until_aborted() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    {
        let (port, app, server) = open_served(&dir.0).await;
        ingest_n(port, &p.token, 1, &mut 0u64);
        close_served(app, server).await;
    }
    let sink = AttemptSink::spawn().await;
    sink.set_max_handle_ms(10_000).await;
    sink.set_mode("alpha", SinkMode::Hang).await;
    let barrier = dir.0.join("open-barrier");
    // The request times out (300 ms) while the sink holds it open; the S4b
    // ambiguity mark then commits and the child pauses there.
    let guard = spawn_child(&dir.0, &sink, &barrier, "mark_after_commit", 1);
    let marker = barrier.join("mark_after_commit.reached");
    let mut guard = wait_marker_diagnosed(&marker, guard, &sink).await;
    assert_eq!(sink.attempts_for("alpha").await, 1, "sent and open");
    guard.kill();
    guard.wait();

    let app = Arc::new(App::open(&dir.0, Config::default()).unwrap());
    let prior = app.logs().attempts().unwrap();
    assert_eq!(prior.len(), 1);
    let (stop_sampler, sampler) = spawn_release_sampler(&app);
    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
    let base = sink.resolves().await;
    let (tx, handle) = spawn_consumer(&app, url, probe_cfg(probe_addr));
    wait_for(
        || async { sink.resolves().await >= base + 3 },
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(sink.attempts_for("alpha").await, 1, "resent while open");
    assert_eq!(
        app.logs().attempts().unwrap(),
        prior,
        "charge kept while open"
    );

    sink.set_mode("alpha", SinkMode::Ok).await;
    sink.restart().await;
    wait_for(
        || async { sink.deliveries_for("alpha").await == 1 },
        Duration::from_secs(5),
    )
    .await;
    wait_for(
        || async { app.logs().attempts().unwrap().is_empty() && rows(&app).is_empty() },
        Duration::from_secs(5),
    )
    .await;
    let stats = stop(tx, handle).await;
    let _ = stop_sampler.send(true);
    let left = sampler.await.unwrap();
    assert_eq!(stats.faulted, 0);
    assert_eq!(sink.attempts_for("alpha").await, 2, "original + one resend");
    let snap = sink.snapshot().await;
    assert_eq!(snap.delivered.len(), 1);
    assert!(snap.delivered.values().all(|d| d.len() == 1));
    // Release of the prior charge strictly after the sink's terminal.
    let t_left = left[&prior[0].attempt];
    let t_term = snap.terminals[&prior[0].attempt];
    assert!(t_term <= t_left, "released before the abort terminal");
    let v = classify(&snap, &left);
    assert!(v.is_empty(), "violations {v:?}");
}

/// Real kill after the sink committed (reply dropped) and before the settle:
/// the next start settles with zero sends.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn real_kill_after_commit_before_settle_zero_sends() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    {
        let (port, app, server) = open_served(&dir.0).await;
        ingest_n(port, &p.token, 1, &mut 0u64);
        close_served(app, server).await;
    }
    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", SinkMode::CommitThenDropReply).await;
    let barrier = dir.0.join("commit-barrier");
    // The lost reply is ambiguous; its S4b mark is drained before any probe
    // reply is applied, so the child pauses (writer blocked) before a settle.
    let mut guard = spawn_child(&dir.0, &sink, &barrier, "mark_after_commit", 1);
    wait_marker(&barrier.join("mark_after_commit.reached")).await;
    assert_eq!(
        sink.deliveries_for("alpha").await,
        1,
        "committed at the sink"
    );
    guard.kill();
    guard.wait();
    reconcile_committed_zero_sends(&dir.0, &sink).await;
}

/// Settle fault (`ProgressCommitError` on the prior committed settle): the
/// child's partition faults and the consumer parks, so the process exits on
/// its own; the settle rolled back (intent and row intact), and the next start
/// settles idempotently with zero sends.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn settle_fault_parks_then_reconciles_zero_sends() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let sink = AttemptSink::spawn().await;
    committed_prior_graceful(&dir.0, &p, &sink).await;
    let prior = {
        let app = App::open(&dir.0, Config::default()).unwrap();
        app.logs().attempts().unwrap()
    };

    // Progress commits in the child: #1 the registry compare (Matches), #2 the
    // committed prior settle (mode already Probe → no mode write).
    sink.set_resolve_down(false).await;
    let barrier = dir.0.join("settle-barrier");
    let mut guard = spawn_child(&dir.0, &sink, &barrier, "progress_commit_error", 2);
    let deadline = Instant::now() + Duration::from_secs(15);
    let status = loop {
        if let Some(s) = guard.0.try_wait().unwrap() {
            break s;
        }
        assert!(
            Instant::now() < deadline,
            "child did not park on the settle fault"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let mut err = String::new();
    std::io::Read::read_to_string(&mut guard.0.stderr.take().unwrap(), &mut err).unwrap();
    assert!(status.success(), "child exit {status:?}: {err}");
    assert!(err.contains("faulted: 1"), "child did not park: {err}");
    // The injected commit failure hit the settle itself (not the registry
    // compare, which would only back off).
    assert!(
        err.contains("settle faulted for batch") && err.contains("(CommitFailed)"),
        "injected fault not on the settle: {err}"
    );

    {
        let app = App::open(&dir.0, Config::default()).unwrap();
        assert_eq!(app.logs().attempts().unwrap(), prior, "settle rolled back");
        let r = app.logs().read(0, usize::MAX).unwrap();
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].outcome, None);
    }
    assert_eq!(
        sink.attempts_for("alpha").await,
        1,
        "no send in the faulted run"
    );
    reconcile_committed_zero_sends(&dir.0, &sink).await;
}

/// Repeated cold probe-down restarts by real kill: each child starts with the
/// control socket down, attempts the probe (observed at the sink), sends
/// nothing and writes nothing; after three kills the intent set is unchanged
/// and the first start with the probe up settles with zero sends.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn real_kill_cold_probe_down_repeated_then_reconcile() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let sink = AttemptSink::spawn().await;
    committed_prior_graceful(&dir.0, &p, &sink).await;
    let prior = {
        let app = App::open(&dir.0, Config::default()).unwrap();
        app.logs().attempts().unwrap()
    };
    sink.set_resolve_down(false).await;
    sink.set_probe_down(true).await;
    for i in 0..3 {
        let base = sink.probe_connects().await;
        let barrier = dir.0.join(format!("cold-{i}"));
        // The kill point is never reached (no evidence → no release).
        let mut guard = spawn_child(&dir.0, &sink, &barrier, "end_attempts_after_commit", 1);
        wait_for(
            || async { sink.probe_connects().await >= base + 2 },
            Duration::from_secs(10),
        )
        .await;
        guard.kill();
        guard.wait();
        assert!(!barrier.join("end_attempts_after_commit.reached").exists());
        let app = App::open(&dir.0, Config::default()).unwrap();
        assert_eq!(
            app.logs().attempts().unwrap(),
            prior,
            "kill {i}: intents changed"
        );
        assert!(app
            .logs()
            .read(0, usize::MAX)
            .unwrap()
            .iter()
            .all(|b| b.outcome.is_none()));
        drop(app);
        assert_eq!(
            sink.attempts_for("alpha").await,
            1,
            "kill {i}: sent while probe down"
        );
    }
    reconcile_committed_zero_sends(&dir.0, &sink).await;
}

/// Test-double fidelity: a header-less handler that was open across a
/// simulated sink restart died with the old process — releasing it afterwards
/// never commits, and the open count stays zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn double_restart_kills_stale_header_less_handler() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", SinkMode::HoldOpen).await;
    ingest_n(port, &p.token, 1, &mut 0u64);
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());
    let (tx, handle) = spawn_consumer(&app, url, legacy_cfg());
    wait_for(
        || async { sink.legacy_open().await == 1 },
        Duration::from_secs(5),
    )
    .await;
    let _ = stop(tx, handle).await;
    sink.restart().await;
    assert_eq!(sink.legacy_open().await, 0);
    sink.release_hold_open();
    let deadline = Instant::now() + Duration::from_millis(200);
    while Instant::now() < deadline {
        assert!(
            sink.snapshot().await.delivered.is_empty(),
            "stale handler committed"
        );
        assert_eq!(sink.legacy_open().await, 0);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
