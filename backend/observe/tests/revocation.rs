//! Revocation: durable, default-deny, the I2 guard/revoke barrier across both
//! signals, and held data preserved across restart.

mod common;

use common::*;
use observer_ingest_log::{BatchState, IngestLog, SqliteLog};
use observer_observe::authority::{Action, Capture, Key};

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
