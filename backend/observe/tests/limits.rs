//! TEST-051 (bounded decode under adversarial load) and quota/isolation:
//! gzip bomb, oversized body, record limit, tenant quota (429) vs global
//! pressure (503), and a noisy tenant not exhausting another's budget.

mod common;

use common::*;
use observer_observe::authority::{Action, Capture, CredentialConfig, Key, TenantConfig};
use observer_observe::Config;

fn cfg_with(limits: observer_observe::otlp::Limits) -> Config {
    Config {
        limits,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gzip_bomb_is_refused() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let cfg = cfg_with(observer_observe::otlp::Limits {
        decompressed_bytes: 1024,
        ..Default::default()
    });
    let (port, app) = spawn(&dir.0, cfg).await;

    // 4 KiB of zeros gzips to a few tens of bytes but decompresses past the
    // decoded limit: refused 413, nothing stored.
    let bomb = gzip(&vec![0u8; 4096]);
    let r = request(
        port,
        "POST",
        "/v1/logs",
        &bomb,
        &[
            ("content-type", "application/x-protobuf".into()),
            ("content-encoding", "gzip".into()),
            ("authorization", bearer(&p.token)),
        ],
    );
    assert_eq!(r.status, 413);
    assert_eq!(read_batches(app.logs().as_ref()).len(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_body_is_413() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let cfg = cfg_with(observer_observe::otlp::Limits {
        compressed_bytes: 1024,
        ..Default::default()
    });
    let (port, app) = spawn(&dir.0, cfg).await;

    let r = post_logs(port, &p.token, vec![0u8; 2048]);
    assert_eq!(r.status, 413);
    assert_eq!(read_batches(app.logs().as_ref()).len(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn record_limit_is_413() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let cfg = cfg_with(observer_observe::otlp::Limits {
        max_records: 2,
        ..Default::default()
    });
    let (port, app) = spawn(&dir.0, cfg).await;

    let r = post_logs(
        port,
        &p.token,
        logs_request(vec![make_log(1), make_log(2), make_log(3)], vec![]),
    );
    assert_eq!(r.status, 413);
    assert_eq!(read_batches(app.logs().as_ref()).len(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tenant_quota_429_other_tenant_200() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    // A second tenant sharing the same per-tenant quota budget.
    let auth = observer_observe::authority::Authority::open(&dir.0, false).unwrap();
    let owner_key = Key::from_token(&p.owner_token).unwrap();
    auth.create_tenant(
        &owner_key,
        TenantConfig {
            tenant: "bravo".into(),
            capture: Capture::Full,
        },
    )
    .unwrap();
    let bravo = auth
        .issue(
            &owner_key,
            "bravo",
            CredentialConfig {
                service: "b".into(),
                permissions: vec![Action::IngestLogs],
            },
        )
        .unwrap();

    let cfg = Config {
        tenant_byte_quota: Some(1024),
        global_byte_quota: None,
        ..Default::default()
    };
    let (port, _app) = spawn(&dir.0, cfg).await;

    // Alpha: a batch larger than its retained quota -> 429.
    let mut big = make_log(1);
    big.body = Some(any_string(&"x".repeat(4096)));
    let r = post_logs(port, &p.token, logs_request(vec![big], vec![]));
    assert_eq!(r.status, 429);

    // Bravo: its own budget is untouched -> 200.
    let r = post_logs(port, &bravo.token, logs_request(vec![make_log(1)], vec![]));
    assert_eq!(r.status, 200);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn global_pressure_is_503() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let cfg = Config {
        tenant_byte_quota: None,
        global_byte_quota: Some(1024),
        ..Default::default()
    };
    let (port, _app) = spawn(&dir.0, cfg).await;

    let mut big = make_log(1);
    big.body = Some(any_string(&"x".repeat(4096)));
    let r = post_logs(port, &p.token, logs_request(vec![big], vec![]));
    assert_eq!(r.status, 503);
}
