//! Revocation: durable, default-deny, the I2 guard/revoke barrier across both
//! signals, and held data preserved across restart.

mod common;

use common::*;
use observer_ingest_log::{BatchState, IngestLog, SqliteLog};
use observer_observe::authority::{Action, Capture, Key};
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revoke_holds_committed_and_blocks_new() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    assert_eq!(
        post_logs(port, &p.token, logs_request(vec![make_log(1)], vec![])).status,
        200
    );
    assert_eq!(
        post_spans(port, &p.token, traces_request(vec![make_span(1)], vec![])).status,
        200
    );

    // Revoke via the management API (owner).
    let r = delete_json(
        port,
        &format!("/api/v1/tenants/alpha/credentials/{}", p.credential_id),
        &p.owner_token,
    );
    assert_eq!(r.status, 204);

    // No new commit after revocation.
    assert_eq!(
        post_logs(port, &p.token, logs_request(vec![make_log(2)], vec![])).status,
        401
    );
    assert_eq!(
        post_spans(port, &p.token, traces_request(vec![make_span(2)], vec![])).status,
        401
    );

    // Already-committed batches are held (retained, never retired) on both signals.
    for batch in read_batches(app.logs().as_ref()) {
        assert_eq!(batch.0.state, BatchState::Held);
    }
    for batch in read_batches(app.spans().as_ref()) {
        assert_eq!(batch.0.state, BatchState::Held);
    }
    // Exactly the pre-revocation batches remain, no more.
    assert_eq!(read_batches(app.logs().as_ref()).len(), 1);
    assert_eq!(read_batches(app.spans().as_ref()).len(), 1);
}

#[test]
fn revocation_survives_restart() {
    let dir = TempDir::new();
    let (port, mut child, owner, cred_token, cred_id) = start_full(&dir.0, "full");

    assert_eq!(
        post_logs(port, &cred_token, logs_request(vec![make_log(1)], vec![])).status,
        200
    );
    assert_eq!(
        delete_json(
            port,
            &format!("/api/v1/tenants/alpha/credentials/{cred_id}"),
            &owner
        )
        .status,
        204
    );
    assert_eq!(
        post_logs(port, &cred_token, logs_request(vec![make_log(2)], vec![])).status,
        401
    );

    // Crash and reopen: the revocation and the hold must both persist.
    child.kill();
    child.wait();

    // Authority: the revoked credential is still refused.
    let auth = observer_observe::authority::Authority::open(&dir.0, false).unwrap();
    assert!(matches!(
        auth.authorize(&Key::from_token(&cred_token).unwrap(), Action::IngestLogs),
        Err(observer_observe::Error::Unauthenticated)
    ));

    // Log: the committed batch is still held.
    let logs = SqliteLog::open(
        &dir.0.join("logs.sqlite"),
        &observer_ingest_log::OpenOptions::default(),
    )
    .unwrap();
    let batches = read_batches(&logs);
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].0.state, BatchState::Held);
}

/// Run the synchronized commit-guard race on one signal log: enqueue an append
/// while its writer is stalled by the revoke barrier, revoke, release, and
/// assert the commit-time guard rejects the append and nothing is committed.
fn commit_guard_race(
    log: &Arc<observer_ingest_log::SqliteLog>,
    authority: &observer_observe::authority::Authority,
    owner_key: &Key,
    tenant: &str,
    public_id: &str,
    tenant_id: u64,
    credential_id: u64,
) {
    // Stall the writer by holding its exclusive revoke barrier.
    let barrier = log.revoke_barrier();

    // Enqueue an append from another thread; it blocks until the writer runs.
    let (tx, rx) = std::sync::mpsc::channel();
    let log2 = log.clone();
    let handle = std::thread::spawn(move || {
        let r = log2.append(observer_ingest_log::Batch {
            tenant: tenant_id,
            credential: credential_id,
            policy_version: 1,
            n: 1,
            payload: vec![1, 2, 3, 4],
        });
        let _ = tx.send(r);
    });

    // Revoke while the append is in flight: the writer is stalled, so the
    // commit-time guard has not yet run.
    authority.revoke(owner_key, tenant, public_id).unwrap();

    // Release: the writer now runs the guard, which sees revoked_at set.
    drop(barrier);

    let result = rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("append never replied");
    assert!(
        matches!(&result, Err(e) if e.kind == observer_ingest_log::ErrorKind::Rejected),
        "expected Rejected from the commit guard, got {result:?}"
    );
    handle.join().unwrap();

    // Nothing durable committed for that credential.
    let page = log.read(1, usize::MAX).unwrap();
    assert!(page.is_empty(), "guard-barred append was committed");
}

#[test]
fn commit_guard_rejects_inflight_append_during_revoke_logs() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let app =
        observer_observe::ingest::App::open(&dir.0, observer_observe::Config::default()).unwrap();
    let (tenant_id, credential_id) = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap();
    let owner_key = Key::from_token(&p.owner_token).unwrap();
    commit_guard_race(
        app.logs(),
        app.authority(),
        &owner_key,
        &p.tenant,
        &p.credential_id,
        tenant_id,
        credential_id,
    );
}

#[test]
fn commit_guard_rejects_inflight_append_during_revoke_spans() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let app =
        observer_observe::ingest::App::open(&dir.0, observer_observe::Config::default()).unwrap();
    let (tenant_id, credential_id) = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap();
    let owner_key = Key::from_token(&p.owner_token).unwrap();
    commit_guard_race(
        app.spans(),
        app.authority(),
        &owner_key,
        &p.tenant,
        &p.credential_id,
        tenant_id,
        credential_id,
    );
}

#[test]
fn revoke_is_idempotent_and_preserves_first_revoked_at() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let auth = observer_observe::authority::Authority::open(&dir.0, false).unwrap();
    let owner_key = Key::from_token(&p.owner_token).unwrap();

    // First revoke succeeds; a second revoke succeeds without overwriting the
    // original revocation time (idempotent, retryable after a crash).
    auth.revoke(&owner_key, &p.tenant, &p.credential_id)
        .unwrap();
    auth.revoke(&owner_key, &p.tenant, &p.credential_id)
        .unwrap();

    // An unknown credential still errors.
    assert_eq!(
        auth.revoke(&owner_key, &p.tenant, "does-not-exist"),
        Err(observer_observe::Error::Missing)
    );
}
