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

use common::attempt_sink::{AttemptSink, SinkMode};
use common::*;
use observer_ingest_log::{
    AttemptMode, IngestLog, FLAG_AMBIGUOUS_ATTEMPT, FLAG_POSSIBLY_IN_SINK,
    FLAG_REVOKED_AFTER_DISPATCH,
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
    ingest_n(port, &p.token, 1, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    // Phase 1: commit with a dropped reply; stop before the consumer resolves
    // it, leaving a durable committed intent.
    {
        let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
        wait_for(
            || async { sink.deliveries_for("alpha").await == 1 },
            Duration::from_secs(5),
        )
        .await;
        let _ = tx.send(true);
        let _ = handle.await.unwrap();
    }
    let prior = app.logs().attempts().unwrap();
    assert_eq!(prior.len(), 1, "one durable committed intent expected");

    // Bring the probe down and restart three times: each restart loads the
    // intent, charges it in memory and sends nothing.
    sink.set_probe_down(true).await;
    for _ in 0..3 {
        let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
        tokio::time::sleep(Duration::from_millis(200)).await;
        let _ = tx.send(true);
        let stats = handle.await.unwrap();
        assert_eq!(stats.dispatched, 0, "no hello: zero dispatch");
        assert_eq!(sink.attempts_for("alpha").await, 1, "no redispatch");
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
    ingest_n(port, &p.token, 1, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    // Phase 1: commit, stop before the settle (durable committed intent).
    {
        let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
        wait_for(
            || async { sink.deliveries_for("alpha").await == 1 },
            Duration::from_secs(5),
        )
        .await;
        let _ = tx.send(true);
        let _ = handle.await.unwrap();
    }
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
    ingest_n(port, &p.token, 1, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    {
        let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
        wait_for(
            || async { sink.deliveries_for("alpha").await == 1 },
            Duration::from_secs(5),
        )
        .await;
        let _ = tx.send(true);
        let _ = handle.await.unwrap();
    }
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
    ingest_n(port, &p.token, 1, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    {
        let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
        wait_for(
            || async { sink.deliveries_for("alpha").await == 1 },
            Duration::from_secs(5),
        )
        .await;
        let _ = tx.send(true);
        let _ = handle.await.unwrap();
    }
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
                sink.attempts_for("alpha").await == 1 && sink.deliveries_for("beta").await == 1
            },
            Duration::from_secs(5),
        )
        .await;
        let _ = tx.send(true);
        let _ = handle.await.unwrap();
    }
    assert_eq!(app.logs().attempts().unwrap().len(), 1);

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
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        sink.deliveries_for("alpha").await,
        0,
        "alpha never resent while open"
    );
    assert_eq!(app.logs().attempts().unwrap().len(), 1, "alpha charge kept");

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
// IgnorePriorIntents negative controls (test-mutants): the mutant releases
// prior intents without evidence, so a committed prior row is re-dispatched
// (CommittedRetried) and an open prior row overlaps its redispatch
// (ReleasedBeforeEvidence + ConcurrentAttempt). The correct consumer produces
// no violations on either fixture.
// ---------------------------------------------------------------------------

#[cfg(feature = "test-mutants")]
#[derive(Debug, PartialEq, Eq, Hash, Clone, Copy)]
enum Violation {
    CommittedRetried,
    ReleasedBeforeEvidence,
    ConcurrentAttempt,
}

#[cfg(feature = "test-mutants")]
async fn run_control(
    mutant: Option<Mutant>,
    mode: SinkMode,
    hold_open: bool,
) -> HashSet<Violation> {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let sink = AttemptSink::spawn().await;
    sink.set_mode("alpha", mode).await;

    let mut seq = 0u64;
    ingest_n(port, &p.token, 1, &mut seq);

    let probe_addr: SocketAddr = format!("127.0.0.1:{}", sink.probe_port()).parse().unwrap();
    let url = format!("http://127.0.0.1:{}/v1/logs", sink.http_port());

    // Phase 1: reach the prior-attempt state, then stop.
    {
        let (tx, handle) = spawn_consumer(&app, url.clone(), probe_cfg(probe_addr));
        if hold_open {
            wait_for(
                || async { sink.attempts_for("alpha").await == 1 },
                Duration::from_secs(5),
            )
            .await;
        } else {
            wait_for(
                || async { sink.deliveries_for("alpha").await == 1 },
                Duration::from_secs(5),
            )
            .await;
        }
        let _ = tx.send(true);
        let _ = handle.await.unwrap();
    }
    assert_eq!(app.logs().attempts().unwrap().len(), 1);

    // Phase 2: correct consumer or the IgnorePriorIntents mutant.
    let mut cfg = probe_cfg(probe_addr);
    if let Some(m) = mutant {
        cfg = with_mutant(cfg, m);
    }
    sink.set_mode("alpha", SinkMode::Ok).await;
    let (tx, handle) = spawn_consumer(&app, url.clone(), cfg);
    tokio::time::sleep(Duration::from_millis(500)).await;
    sink.release_hold_open();
    wait_for(
        || async { app.logs().attempts().unwrap().is_empty() },
        Duration::from_secs(10),
    )
    .await;
    let _ = tx.send(true);
    let _ = handle.await.unwrap();

    let snap = sink.snapshot().await;
    let mut v = HashSet::new();
    for intervals in snap.intervals.values() {
        let mut s = intervals.clone();
        s.sort_by_key(|(a, _)| *a);
        if s.len() < 2 {
            continue;
        }
        let overlap = s.windows(2).any(|w| w[1].0 < w[0].1);
        if overlap {
            // Two physical attempts overlapped: the earlier one was released
            // before its terminal and redispatched concurrently.
            v.insert(Violation::ConcurrentAttempt);
            v.insert(Violation::ReleasedBeforeEvidence);
        } else {
            // Two sequential physical deliveries: the earlier attempt committed
            // and was then re-dispatched (a committed retry).
            v.insert(Violation::CommittedRetried);
        }
    }
    v
}

#[cfg(feature = "test-mutants")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn control_ignore_prior_committed_retried() {
    let v = run_control(
        Some(Mutant::IgnorePriorIntents),
        SinkMode::CommitThenDropReply,
        false,
    )
    .await;
    assert_eq!(
        v,
        HashSet::from([Violation::CommittedRetried]),
        "committed-retried violations: {v:?}"
    );
}

#[cfg(feature = "test-mutants")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn control_ignore_prior_open_overlap() {
    let v = run_control(Some(Mutant::IgnorePriorIntents), SinkMode::HoldOpen, true).await;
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
    let v = run_control(None, SinkMode::CommitThenDropReply, false).await;
    assert_eq!(v, HashSet::new(), "clean committed fixture: {v:?}");
}

#[cfg(feature = "test-mutants")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn correct_consumer_open_no_violation() {
    let v = run_control(None, SinkMode::HoldOpen, true).await;
    assert_eq!(v, HashSet::new(), "clean open fixture: {v:?}");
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
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn legacy_fence_gates_on_explicit_stored_legacy() {
    assert_fence_holds_until_release(Some(AttemptMode::Legacy)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn legacy_fence_gates_on_missing_mode() {
    assert_fence_holds_until_release(None).await;
}
