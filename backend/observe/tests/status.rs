//! S5 `GET /v1/status`: authorization (default-deny), tenant isolation, and
//! the response shape — against the in-process intake server. Durable-state
//! semantics (indexed/completeness/held) are covered in
//! `ingest-log/tests/status.rs`; the live-drain sampler lives in
//! `consumer.rs`.

mod common;

use common::*;
use observer_ingest_log::{IngestLog, Settlement};
use observer_observe::{
    authority::{Action, Capture, CredentialConfig, Key, TenantConfig},
    Config,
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
    assert_eq!(logs["queryable"].as_i64(), Some(2));
    assert_eq!(
        logs["queryable_basis"].as_str(),
        Some("adapter_declared_sync_visible")
    );
    assert_eq!(logs["completeness"].as_str(), Some("partial"));
    assert_eq!(logs["upstream_coverage"].as_str(), Some("unknown"));
    assert_eq!(logs["quarantined"]["rejected"].as_i64(), Some(1));
    assert_eq!(logs["quarantined"]["partial"].as_i64(), Some(0));
    assert_eq!(logs["rejected"].as_i64(), Some(1));
    assert_eq!(logs["held"]["count"].as_i64(), Some(0));
    assert_eq!(logs["held"]["since"], serde_json::Value::Null);
    assert_eq!(logs["faulted"].as_bool(), Some(false));

    // The spans signal is untouched: empty and complete.
    let spans = &v["signals"]["spans"];
    assert_eq!(spans["committed"].as_i64(), Some(0));
    assert_eq!(spans["indexed"].as_i64(), Some(0));
    assert_eq!(spans["completeness"].as_str(), Some("complete"));
}
