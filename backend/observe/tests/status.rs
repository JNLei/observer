//! S5 `GET /v1/status`: authorization (default-deny), tenant isolation, and
//! the response shape — against the in-process intake server. Durable-state
//! semantics (indexed/completeness/held) are covered in
//! `ingest-log/tests/status.rs`; the live-drain sampler lives in
//! `consumer.rs`.

mod common;

use common::*;
use observer_ingest_log::{
    AttemptId, AttemptIntent, AttemptMode, IngestLog, Settlement, SqliteLog, TenantId,
};
use observer_observe::{
    authority::{Action, Capture, CredentialConfig, Key, TenantConfig},
    Config, VisibilityContract,
};

fn ingest_logs(port: u16, token: &str, n: u64) {
    for i in 1..=n {
        let body = logs_request(vec![make_log(i)], vec![]);
        assert_eq!(post_logs(port, token, body).status, 200, "ingest log {i}");
    }
}

fn get_status(port: u16, token: &str) -> Response {
    request(
        port,
        "GET",
        "/v1/status",
        b"",
        &[("authorization", bearer(token))],
    )
}

// ---------------------------------------------------------------------------
// Authorization: default-deny, no admin exception, cross-tenant impossible.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_requires_active_bearer() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;

    // Missing bearer → 401.
    let r = request(port, "GET", "/v1/status", b"", &[]);
    assert_eq!(r.status, 401, "missing bearer");

    // Well-formed but unknown digest → 401.
    let r = request(
        port,
        "GET",
        "/v1/status",
        b"",
        &[("authorization", bearer(&"0".repeat(64)))],
    );
    assert_eq!(r.status, 401, "unknown credential");

    // Malformed token → 401.
    let r = request(
        port,
        "GET",
        "/v1/status",
        b"",
        &[("authorization", bearer("nope"))],
    );
    assert_eq!(r.status, 401, "malformed bearer");

    // Ambiguous bearer (two Authorization headers) → 401.
    let r = request(
        port,
        "GET",
        "/v1/status",
        b"",
        &[
            ("authorization", bearer(&p.token)),
            ("authorization", bearer(&p.token)),
        ],
    );
    assert_eq!(r.status, 401, "ambiguous bearer");

    // Revoked credential → 401 (no admin exception; the owner token is not a
    // status credential either).
    let owner = Key::from_token(&p.owner_token).unwrap();
    app.authority()
        .revoke(&owner, &p.tenant, &p.credential_id)
        .unwrap();
    assert_eq!(get_status(port, &p.token).status, 401, "revoked credential");
}

// ---------------------------------------------------------------------------
// Tenant isolation: each active credential sees only its own tenant's numbers,
// no global position, and a cross-tenant selector is refused.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_tenant_isolation_and_no_global_position() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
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
    let bcred = app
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

    ingest_logs(port, &p.token, 3); // alpha: 3
    ingest_logs(port, &bcred.token, 5); // beta: 5

    let (alpha_id, _) = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap();
    let (beta_id, _) = app.authority().resolve("beta", &bcred.id).unwrap();
    assert_ne!(alpha_id, beta_id);

    let a = json_value(&get_status(port, &p.token));
    assert_eq!(a["tenant"].as_u64(), Some(alpha_id));
    assert_eq!(a["signals"]["logs"]["committed"].as_i64(), Some(3));

    let b = json_value(&get_status(port, &bcred.token));
    assert_eq!(b["tenant"].as_u64(), Some(beta_id));
    assert_eq!(b["signals"]["logs"]["committed"].as_i64(), Some(5));

    // No global position field anywhere in the body.
    let raw = String::from_utf8(get_status(port, &p.token).body).unwrap();
    assert!(!raw.contains("\"pos\""), "no global position field");
    assert!(!raw.contains("\"position\""), "no global position field");

    // A cross-tenant selector (query string) is refused before it can matter.
    let r = request(
        port,
        "GET",
        "/v1/status?tenant=999",
        b"",
        &[("authorization", bearer(&p.token))],
    );
    assert_eq!(r.status, 400, "cross-tenant selector is fail-closed");
}

// ---------------------------------------------------------------------------
// Response shape: committed/indexed/queryable/completeness and dispositions.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_endpoint_content_and_shape() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    ingest_logs(port, &p.token, 3);

    // Settle seq 1 accepted (retired), seq 2 rejected (quarantine); seq 3 open.
    let batches = app.logs().read(0, usize::MAX).unwrap();
    assert_eq!(batches.len(), 3);
    app.logs()
        .settle(
            batches[0].position,
            &batches[0].batch_id,
            Settlement::accepted(),
        )
        .unwrap();
    app.logs()
        .settle(
            batches[1].position,
            &batches[1].batch_id,
            Settlement::rejected(400),
        )
        .unwrap();

    let (tenant_id, _) = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap();
    let v = json_value(&get_status(port, &p.token));
    assert_eq!(v["tenant"].as_u64(), Some(tenant_id));

    let logs = &v["signals"]["logs"];
    assert_eq!(logs["committed"].as_i64(), Some(3));
    assert_eq!(
        logs["indexed"].as_i64(),
        Some(2),
        "seq 3 is the lowest open row"
    );
    // Headless (no consumer configured): nothing is claimed about sink
    // visibility, so `queryable` is null even though rows are settled.
    assert_eq!(logs["queryable"], serde_json::Value::Null);
    assert_eq!(logs["queryable_basis"].as_str(), Some("unknown"));
    assert_eq!(logs["completeness"].as_str(), Some("partial"));
    assert_eq!(logs["upstream_coverage"].as_str(), Some("unknown"));
    assert_eq!(logs["quarantined"]["rejected"].as_i64(), Some(1));
    assert_eq!(logs["quarantined"]["partial"].as_i64(), Some(0));
    assert_eq!(logs["rejected"].as_i64(), Some(1));
    assert_eq!(logs["held"]["count"].as_i64(), Some(0));
    assert_eq!(logs["held"]["since"], serde_json::Value::Null);
    assert_eq!(logs["ambiguous_retained"].as_i64(), Some(0));
    assert_eq!(logs["faulted"].as_bool(), Some(false));

    // The spans signal is untouched: empty, complete, and also undeclared.
    let spans = &v["signals"]["spans"];
    assert_eq!(spans["committed"].as_i64(), Some(0));
    assert_eq!(spans["indexed"].as_i64(), Some(0));
    assert_eq!(spans["queryable"], serde_json::Value::Null);
    assert_eq!(spans["queryable_basis"].as_str(), Some("unknown"));
    assert_eq!(spans["completeness"].as_str(), Some("complete"));
}

// ---------------------------------------------------------------------------
// Visibility contract (B1): `queryable` is only ever claimed with an explicit
// per-signal synchronous-visibility declaration for a configured consumer.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_declared_visibility_claims_queryable() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let cfg = Config {
        logs_sink_visibility: VisibilityContract::AdapterDeclaredSyncVisible,
        spans_sink_visibility: VisibilityContract::AdapterDeclaredSyncVisible,
        ..Config::default()
    };
    let (port, app) = spawn(&dir.0, cfg).await;
    ingest_logs(port, &p.token, 2);
    let batches = app.logs().read(0, usize::MAX).unwrap();
    for b in &batches {
        app.logs()
            .settle(b.position, &b.batch_id, Settlement::accepted())
            .unwrap();
    }
    let v = json_value(&get_status(port, &p.token));
    let logs = &v["signals"]["logs"];
    assert_eq!(logs["committed"].as_i64(), Some(2));
    assert_eq!(logs["indexed"].as_i64(), Some(2));
    assert_eq!(logs["queryable"].as_i64(), Some(2));
    assert_eq!(
        logs["queryable_basis"].as_str(),
        Some("adapter_declared_sync_visible")
    );
    assert_eq!(logs["completeness"].as_str(), Some("complete"));
    // Spans are declared too; with no data, queryable is 0 (not null).
    let spans = &v["signals"]["spans"];
    assert_eq!(spans["queryable"].as_i64(), Some(0));
    assert_eq!(
        spans["queryable_basis"].as_str(),
        Some("adapter_declared_sync_visible")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_mixed_visibility_per_signal() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    // Logs declared, spans left `Unknown` (no spans consumer): the two signals
    // must report different `queryable`/`queryable_basis`.
    let cfg = Config {
        logs_sink_visibility: VisibilityContract::AdapterDeclaredSyncVisible,
        ..Config::default()
    };
    let (port, app) = spawn(&dir.0, cfg).await;
    ingest_logs(port, &p.token, 1);
    let batches = app.logs().read(0, usize::MAX).unwrap();
    app.logs()
        .settle(
            batches[0].position,
            &batches[0].batch_id,
            Settlement::accepted(),
        )
        .unwrap();
    let v = json_value(&get_status(port, &p.token));
    let logs = &v["signals"]["logs"];
    assert_eq!(logs["queryable"].as_i64(), Some(1));
    assert_eq!(
        logs["queryable_basis"].as_str(),
        Some("adapter_declared_sync_visible")
    );
    let spans = &v["signals"]["spans"];
    assert_eq!(spans["queryable"], serde_json::Value::Null);
    assert_eq!(spans["queryable_basis"].as_str(), Some("unknown"));
}

// ---------------------------------------------------------------------------
// B2: the status bound is enforced (503 when saturated) and recovers, and it
// bounds authorization too — a saturated bound refuses before any blocking
// authorize or scan runs.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_bound_enforced_and_recovers() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let cfg = Config {
        status_concurrency: 1,
        ..Config::default()
    };
    let (port, app) = spawn(&dir.0, cfg).await;

    // Hold the single status permit: an authenticated request is refused 503
    // (fail closed), never queued unbounded.
    let permit = app.status_semaphore().try_acquire_owned().unwrap();
    assert_eq!(
        get_status(port, &p.token).status,
        503,
        "saturated bound is 503"
    );
    // Authorization is bounded too: a well-formed-but-unknown bearer under
    // saturation is refused 503 before the blocking `authorize_status` DB
    // lookup runs (the cheap header parse happens first, outside the bound).
    let r = request(
        port,
        "GET",
        "/v1/status",
        b"",
        &[("authorization", bearer(&"0".repeat(64)))],
    );
    assert_eq!(r.status, 503, "authorization is inside the status bound");

    // Release: the bound recovers and the request succeeds.
    drop(permit);
    assert_eq!(get_status(port, &p.token).status, 200, "bound recovers");
}

// ---------------------------------------------------------------------------
// S6d: attempt evidence and outstanding attempts (H1-H5).
// ---------------------------------------------------------------------------

/// Epoch of the seeded intents: distinctive, so a leak is recognisable.
const SEED_EPOCH: u64 = 0x5eed_0000_0000_0001;

/// Provision a second tenant; returns `(tenant id, credential id, token)`.
fn second_tenant(app: &observer_observe::ingest::App, p: &Provisioned) -> (u64, String, String) {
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
    let cred = app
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
    let (id, _) = app.authority().resolve("beta", &cred.id).unwrap();
    (id, cred.id, cred.token)
}

/// Begin an intent on each of `tenant`'s first `n` retained rows.
fn seed_intents(log: &SqliteLog, tenant: TenantId, n: usize) {
    let group: Vec<AttemptIntent> = log
        .read(0, usize::MAX)
        .unwrap()
        .iter()
        .filter(|b| b.tenant == tenant)
        .take(n)
        .map(|b| AttemptIntent {
            attempt: AttemptId {
                epoch: SEED_EPOCH,
                counter: b.position as u64,
            },
            position: b.position,
            batch_id: b.batch_id,
            tenant,
        })
        .collect();
    assert_eq!(group.len(), n);
    log.begin_attempts(&group, 12).unwrap();
}

/// H1: with no consumer and no probe history nothing is tracked, so the count
/// is `null`, not zero, and every earlier field is still present.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attempts_default_is_none_null() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, _app) = spawn(&dir.0, Config::default()).await;
    ingest_logs(port, &p.token, 1);
    let v = json_value(&get_status(port, &p.token));
    for signal in ["logs", "spans"] {
        assert_eq!(status_attempts(port, &p.token, signal), untracked());
        let mut keys: Vec<&str> = v["signals"][signal]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "ambiguous_retained",
                "attempt_evidence",
                "attempts_outstanding",
                "backlog_bytes",
                "committed",
                "completeness",
                "faulted",
                "held",
                "indexed",
                "oldest_unindexed_age_s",
                "quarantined",
                "queryable",
                "queryable_basis",
                "rejected",
                "upstream_coverage",
            ],
            "{signal}"
        );
    }
}

/// H2: counts are per tenant and per signal; a tracked zero is a real zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attempts_probe_counts_isolated() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let (beta_id, _, beta) = second_tenant(&app, &p);
    let (alpha_id, _) = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap();
    ingest_logs(port, &p.token, 3);
    ingest_logs(port, &beta, 2);
    let body = traces_request(vec![make_span(1)], vec![]);
    assert_eq!(post_spans(port, &p.token, body).status, 200);

    app.logs()
        .set_attempt_mode(Some(AttemptMode::Probe))
        .unwrap();
    assert_eq!(status_attempts(port, &p.token, "logs"), probe_count(0));
    seed_intents(app.logs(), alpha_id, 2);
    seed_intents(app.logs(), beta_id, 1);
    assert_eq!(status_attempts(port, &p.token, "logs"), probe_count(2));
    assert_eq!(status_attempts(port, &beta, "logs"), probe_count(1));
    for token in [&p.token, &beta] {
        assert_eq!(status_attempts(port, token, "spans"), untracked());
    }

    // The spans signal has its own mode and count; logs do not move.
    app.spans()
        .set_attempt_mode(Some(AttemptMode::Probe))
        .unwrap();
    seed_intents(app.spans(), alpha_id, 1);
    assert_eq!(status_attempts(port, &p.token, "spans"), probe_count(1));
    assert_eq!(status_attempts(port, &beta, "spans"), probe_count(0));
    assert_eq!(status_attempts(port, &p.token, "logs"), probe_count(2));
    assert_eq!(status_attempts(port, &beta, "logs"), probe_count(1));
}

/// H3: intents without a probe mode are a known minimum for their own tenant
/// and never visible, even as a zero, to another.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attempts_without_mode_are_a_known_minimum() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let (_, _, beta) = second_tenant(&app, &p);
    let (alpha_id, _) = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap();
    ingest_logs(port, &p.token, 2);
    ingest_logs(port, &beta, 1);
    seed_intents(app.logs(), alpha_id, 2);
    for mode in [None, Some(AttemptMode::Legacy)] {
        app.logs().set_attempt_mode(mode).unwrap();
        assert_eq!(
            status_attempts(port, &p.token, "logs"),
            ("none".to_owned(), Some(2)),
            "{mode:?}"
        );
        assert_eq!(
            status_attempts(port, &beta, "logs"),
            untracked(),
            "{mode:?}"
        );
    }
}

/// H4: the response names no attempt, batch, position or registry, and claims
/// nothing about delivery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attempts_leak_no_identity() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let (alpha_id, _) = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap();
    ingest_logs(port, &p.token, 1);
    let registry = [0xabu8; 16];
    app.logs().bind_attempt_registry(registry).unwrap();
    app.logs()
        .set_attempt_mode(Some(AttemptMode::Probe))
        .unwrap();
    seed_intents(app.logs(), alpha_id, 1);
    assert_eq!(status_attempts(port, &p.token, "logs"), probe_count(1));

    let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
    let batch_id = app.logs().read(0, usize::MAX).unwrap()[0].batch_id;
    let raw = String::from_utf8(get_status(port, &p.token).body)
        .unwrap()
        .to_lowercase();
    for banned in [
        "epoch",
        "counter",
        "registry",
        "batch_id",
        "\"pos\"",
        "position",
        "unsent",
        "delivered",
        "started",
        &SEED_EPOCH.to_string(),
        &format!("{SEED_EPOCH:016x}"),
        &hex(&registry),
        &hex(&batch_id),
    ] {
        assert!(!raw.contains(banned), "{banned} in {raw}");
    }
}

/// H5: an unreadable mode fails an authorized request instead of reporting a
/// default, and is not observable without an active credential.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attempts_corrupt_mode_is_500_after_auth() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let (_, beta_cred, beta) = second_tenant(&app, &p);
    let owner = Key::from_token(&p.owner_token).unwrap();
    app.authority().revoke(&owner, "beta", &beta_cred).unwrap();
    let raw = rusqlite::Connection::open(dir.0.join("logs.sqlite")).unwrap();
    raw.execute(
        "INSERT INTO meta(key, value) VALUES('attempt_mode', 'bogus')",
        [],
    )
    .unwrap();

    let r = get_status(port, &p.token);
    assert_eq!(r.status, 500, "authorized");
    assert!(!String::from_utf8(r.body).unwrap().contains("bogus"));
    assert_eq!(get_status(port, &beta).status, 401, "revoked");
    assert_eq!(get_status(port, &"0".repeat(64)).status, 401, "unknown");
    assert_eq!(get_status(port, "nope").status, 401, "malformed");
}
