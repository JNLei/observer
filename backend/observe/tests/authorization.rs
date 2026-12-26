//! Local authorization decisions (M3, ADR-026), observed through the HTTP API:
//! explicit grants, default deny, current state at request and at commit. No
//! route removes a grant, disables a principal or changes capture yet, so those
//! states are written to the authority database, as a later slice would.

mod common;

use common::*;
use observer_ingest_log::{BatchState, IngestLog};
use observer_observe::{authority::Capture, ingest::App, Config};
use std::path::Path;
use std::time::Duration;

const CREDENTIAL: &str = r#"{"service":"svc","permissions":["ingest_logs","ingest_spans"]}"#;

fn sql(dir: &Path, statement: &str) {
    let conn = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    conn.execute_batch(statement).unwrap();
}

fn revision(dir: &Path, tenant: &str) -> i64 {
    rusqlite::Connection::open(dir.join("authority.sqlite"))
        .unwrap()
        .query_row(
            "SELECT policy_version FROM tenants WHERE name=?1",
            [tenant],
            |r| r.get(0),
        )
        .unwrap()
}

fn logs(port: u16, token: &str) -> u16 {
    post_logs(port, token, logs_request(vec![make_log(1)], vec![])).status
}

fn spans(port: u16, token: &str) -> u16 {
    post_spans(port, token, traces_request(vec![make_span(1)], vec![])).status
}

fn status(port: u16, token: &str) -> u16 {
    let auth = [("authorization", bearer(token))];
    request(port, "GET", "/v1/status", b"", &auth).status
}

/// Status and body: what a caller can tell apart.
fn seen(r: Response) -> (u16, Vec<u8>) {
    (r.status, r.body)
}

#[test]
fn management_needs_a_grant_and_hides_tenants() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, cred, id) = start_full(&dir, "full");
    let issue = |tenant: &str, token: &str| {
        let path = format!("/api/v1/tenants/{tenant}/credentials");
        seen(post_json(port, &path, CREDENTIAL, token))
    };
    let revoke = |tenant: &str, id: &str, token: &str| {
        let path = format!("/api/v1/tenants/{tenant}/credentials/{id}");
        seen(delete_json(port, &path, token))
    };

    // Callers without management rights learn nothing about what exists.
    for token in [cred.as_str(), &"0".repeat(64)] {
        assert_eq!(issue("alpha", token).0, 403);
        assert_eq!(issue("alpha", token), issue("nowhere", token));
        let real = revoke("alpha", &id, token);
        assert_eq!(real.0, 403);
        assert_eq!(real, revoke("alpha", "nothing", token));
        assert_eq!(real, revoke("nowhere", &id, token));
        let body = r#"{"tenant":"alpha"}"#;
        assert_eq!(post_json(port, "/api/v1/tenants", body, token).status, 403);
    }

    // The owner is not above the grants: it cannot ingest or read telemetry
    // status, and without a binding a tenant looks like a missing one.
    assert_eq!(
        (
            logs(port, &owner),
            spans(port, &owner),
            status(port, &owner)
        ),
        (401, 401, 401)
    );
    let bind = "FROM principals p, tenants t WHERE p.first_owner=1 AND t.name='alpha'";
    sql(&dir, "DELETE FROM grants WHERE action='issue'");
    assert_eq!(issue("alpha", &owner).0, 404);
    assert_eq!(issue("alpha", &owner), issue("nowhere", &owner));
    sql(
        &dir,
        "DELETE FROM grants WHERE action IN ('revoke','create')",
    );
    assert_eq!(revoke("alpha", &id, &owner), revoke("nowhere", &id, &owner));
    let bravo = || post_json(port, "/api/v1/tenants", r#"{"tenant":"bravo"}"#, &owner).status;
    assert_eq!(bravo(), 403);
    assert_eq!(logs(port, &cred), 200, "refused revoke changed nothing");

    // A grant works for its own tenant and action only.
    sql(
        &dir,
        &format!(
            "INSERT INTO grants(principal_id,tenant_id,action,resource)
                 SELECT id,NULL,'create','tenants' FROM principals WHERE first_owner=1;
             INSERT INTO grants(principal_id,tenant_id,action,resource)
                 SELECT p.id,t.id,'revoke','credentials' {bind};"
        ),
    );
    assert_eq!(bravo(), 201);
    assert_eq!(issue("bravo", &owner).0, 201, "creator manages its tenant");
    assert_eq!(issue("alpha", &owner).0, 404);
    assert_eq!(revoke("alpha", &id, &owner).0, 204);

    // A disabled owner can do nothing.
    sql(
        &dir,
        "UPDATE principals SET disabled_at=1 WHERE first_owner=1",
    );
    assert_eq!(issue("bravo", &owner).0, 403);
}

#[test]
fn grants_and_principal_state_decide_each_request() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, child, owner, cred, _) = start_full(&dir, "full");
    let all = |port, token: &str| (logs(port, token), spans(port, token), status(port, token));
    let r = post_json(port, "/api/v1/tenants", r#"{"tenant":"bravo"}"#, &owner);
    assert_eq!(r.status, 201);
    let r = post_json(
        port,
        "/api/v1/tenants/bravo/credentials",
        CREDENTIAL,
        &owner,
    );
    let other = json_value(&r)["token"].as_str().unwrap().to_string();
    assert_eq!(all(port, &cred), (200, 200, 200));

    let alpha = "tenant_id=(SELECT id FROM tenants WHERE name='alpha')";
    let mut last = (revision(&dir, "alpha"), revision(&dir, "bravo"));
    let mut advanced = |what: &str| {
        let now = (revision(&dir, "alpha"), revision(&dir, "bravo"));
        assert!(now.0 > last.0, "{what} must advance alpha");
        assert_eq!(now.1, last.1, "{what} must not touch bravo");
        last = now;
    };

    sql(
        &dir,
        &format!("DELETE FROM grants WHERE resource='logs' AND {alpha}"),
    );
    advanced("removing a grant");
    assert_eq!(all(port, &cred), (403, 200, 200));
    sql(
        &dir,
        &format!("DELETE FROM grants WHERE resource='status' AND {alpha}"),
    );
    advanced("removing a grant");
    assert_eq!(all(port, &cred), (403, 200, 403));

    // A binding to another tenant is worth nothing here.
    sql(
        &dir,
        "INSERT INTO grants(principal_id,tenant_id,action,resource)
             SELECT p.id,t.id,'ingest','logs' FROM principals p, tenants t
             WHERE p.name='svc' AND t.name='bravo'
                 AND p.tenant_id=(SELECT id FROM tenants WHERE name='alpha')",
    );
    assert_eq!(logs(port, &cred), 403);

    sql(
        &dir,
        &format!("UPDATE principals SET disabled_at=1 WHERE {alpha}"),
    );
    let now = revision(&dir, "alpha");
    assert!(now > last.0, "disabling a principal must advance alpha");
    assert_eq!(all(port, &cred), (401, 401, 401));
    let r = post_json(
        port,
        "/api/v1/tenants/alpha/credentials",
        CREDENTIAL,
        &owner,
    );
    assert_eq!(
        r.status, 409,
        "no credential for a disabled service account"
    );
    assert_eq!(all(port, &other), (200, 200, 200), "bravo unaffected");

    // The state is durable, and the principal's stored batches become held.
    crash(child);
    let (port, child) = serve_any_port(&dir);
    assert_eq!(all(port, &cred), (401, 401, 401));
    crash(child);
    let app = App::open(&dir, Config::default()).unwrap();
    let held = |tenant: &str| {
        let conn = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
        let id: i64 = conn
            .query_row("SELECT id FROM tenants WHERE name=?1", [tenant], |r| {
                r.get(0)
            })
            .unwrap();
        let page = app.logs().read(1, usize::MAX).unwrap();
        page.iter()
            .filter(|b| b.tenant == id as u64)
            .map(|b| b.state == BatchState::Held)
            .collect::<Vec<_>>()
    };
    assert_eq!(held("alpha"), [true]);
    assert_eq!(held("bravo"), [false]);

    // Revisions never move back, whoever writes.
    let conn = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    assert!(conn
        .execute("UPDATE tenants SET policy_version=policy_version-1", [])
        .is_err());
    assert!(conn.execute("UPDATE grants SET action='read'", []).is_err());
}

fn crash(mut child: ChildGuard) {
    child.kill();
    child.wait();
}

/// Change policy while an authorized request waits to commit, on both signals.
/// Returns the reply statuses and the number of batches stored.
async fn change_in_flight(change: &str) -> ([u16; 2], [usize; 2]) {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let mut statuses = [0; 2];
    let mut stored = [0; 2];
    // Both requests must be authorized before the change.
    let barriers = (app.logs().revoke_barrier(), app.spans().revoke_barrier());
    let idle = Config::default().commit_concurrency;
    let requests = [false, true].map(|is_spans| {
        let token = p.token.clone();
        std::thread::spawn(move || {
            if is_spans {
                spans(port, &token)
            } else {
                logs(port, &token)
            }
        })
    });
    let until = std::time::Instant::now() + Duration::from_secs(5);
    while app.commit_permits_available(false) == idle || app.commit_permits_available(true) == idle
    {
        assert!(
            std::time::Instant::now() < until,
            "requests never reached commit"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    sql(&dir.0, change);
    drop(barriers);
    for (i, request) in requests.into_iter().enumerate() {
        statuses[i] = request.join().unwrap();
        let log = if i == 0 { app.logs() } else { app.spans() };
        stored[i] = log.read(1, usize::MAX).unwrap().len();
    }
    (statuses, stored)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_uses_current_policy() {
    for (change, statuses, stored) in [
        // Withdrawn between authorization and commit: nothing is stored.
        ("UPDATE credentials SET revoked_ns=1", [401, 401], [0, 0]),
        (
            "UPDATE principals SET disabled_at=1 WHERE kind='service_account'",
            [401, 401],
            [0, 0],
        ),
        (
            "DELETE FROM grants WHERE resource='logs'",
            [401, 200],
            [0, 1],
        ),
        ("UPDATE credentials SET ingest_spans=0", [200, 401], [1, 0]),
        // The payload was prepared under a capture policy that has changed.
        ("UPDATE tenants SET capture=0", [401, 401], [0, 0]),
        // An unrelated change advances the revision but refuses nothing.
        (
            "DELETE FROM grants WHERE resource='status'",
            [200, 200],
            [1, 1],
        ),
    ] {
        let got = change_in_flight(change).await;
        assert_eq!(got, (statuses, stored), "{change}");
    }
}

/// While the authority cannot be read, everything is refused and nothing is
/// stored; service resumes once it can.
#[test]
fn unreadable_authority_refuses_requests() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, cred, _) = start_full(&dir, "full");
    let lock = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
    assert_eq!(
        (logs(port, &cred), spans(port, &cred), status(port, &cred)),
        (503, 503, 503)
    );
    let r = post_json(port, "/api/v1/tenants", r#"{"tenant":"bravo"}"#, &owner);
    assert_eq!(r.status, 500);
    lock.execute_batch("COMMIT").unwrap();
    assert_eq!(logs(port, &cred), 200);
    let auth = [("authorization", bearer(&cred))];
    let v = json_value(&request(port, "GET", "/v1/status", b"", &auth));
    assert_eq!(v["signals"]["logs"]["committed"], 1);
    assert_eq!(v["signals"]["spans"]["committed"], 0);
}
