//! Rotating a credential by public ids (M3, ADR-026), through the HTTP API. A
//! rotation only adds a replacement; the original ends with the existing revoke.
//! States no route can reach yet are written to the authority database.

mod common;

use common::*;
use observer_ingest_log::{BatchState, IngestLog};
use observer_observe::{ingest::App, Config};
use serde_json::Value;
use std::path::Path;

fn db(dir: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap()
}

fn sql(dir: &Path, statement: &str) {
    db(dir).execute_batch(statement).unwrap();
}

/// One text value per row.
fn column(dir: &Path, query: &str) -> Vec<String> {
    let conn = db(dir);
    let mut stmt = conn.prepare(query).unwrap();
    let rows = stmt.query_map([], |r| r.get(0)).unwrap();
    rows.map(Result::unwrap).collect()
}

const GRANTS: &str = "SELECT id||' '||principal_id||' '||COALESCE(tenant_id,'-')||' '||action
    ||' '||resource FROM grants ORDER BY id";

/// Every row a refused request could have changed.
fn state(dir: &Path) -> Vec<String> {
    let mut all = column(
        dir,
        "SELECT 'tenant '||id||' '||policy_version FROM tenants
         UNION ALL SELECT 'principal '||id||' '||COALESCE(disabled_at,'-') FROM principals
         UNION ALL SELECT 'credential '||id||' '||COALESCE(revoked_ns,'-') FROM credentials
         ORDER BY 1",
    );
    all.extend(column(dir, GRANTS));
    all
}

fn tenant_id(dir: &Path, name: &str) -> String {
    let query = format!("SELECT public_id FROM tenants WHERE name='{name}'");
    column(dir, &query).remove(0)
}

fn revision(dir: &Path, tenant: &str) -> i64 {
    let query = format!("SELECT ''||policy_version FROM tenants WHERE name='{tenant}'");
    column(dir, &query)[0].parse().unwrap()
}

fn rotate(port: u16, token: &str, tenant: &str, credential: &str) -> Response {
    let path = format!("/api/v1/tenant-ids/{tenant}/credentials/{credential}/rotate");
    post_json(port, &path, "", token)
}

fn revoke(port: u16, owner: &str, tenant: &str, credential: &str) -> u16 {
    let path = format!("/api/v1/tenants/{tenant}/credentials/{credential}");
    delete_json(port, &path, owner).status
}

fn issue(port: u16, owner: &str, tenant: &str, service: &str, permissions: &str) -> Value {
    let body = format!(r#"{{"service":"{service}","permissions":[{permissions}]}}"#);
    let path = format!("/api/v1/tenants/{tenant}/credentials");
    made(post_json(port, &path, &body, owner))
}

fn made(r: Response) -> Value {
    assert_eq!(r.status, 201, "{}", String::from_utf8_lossy(&r.body));
    json_value(&r)
}

fn text(v: &Value, key: &str) -> String {
    v[key].as_str().unwrap().to_string()
}

/// Status and body: what a caller can tell apart.
fn seen(r: Response) -> (u16, Vec<u8>) {
    (r.status, r.body)
}

/// Replies to logs, spans and status with this token.
fn uses(port: u16, token: &str) -> (u16, u16, u16) {
    let logs = logs_request(vec![make_log(1)], vec![]);
    let spans = traces_request(vec![make_span(1)], vec![]);
    let auth = [("authorization", bearer(token))];
    (
        post_logs(port, token, logs).status,
        post_spans(port, token, spans).status,
        request(port, "GET", "/v1/status", b"", &auth).status,
    )
}

#[test]
fn both_credentials_work_until_the_original_is_revoked() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, mut child, owner, old, old_id) = start_full(&dir, "full");
    let alpha = tenant_id(&dir, "alpha");
    post_json(port, "/api/v1/tenants", r#"{"tenant":"bravo"}"#, &owner);
    assert_eq!(uses(port, &old), (200, 200, 200));
    let (grants, bravo) = (column(&dir, GRANTS), revision(&dir, "bravo"));
    let before = revision(&dir, "alpha");

    let new = made(rotate(port, &owner, &alpha, &old_id));
    let keys: Vec<_> = new.as_object().unwrap().keys().collect();
    assert_eq!(keys, ["id", "principal", "token"], "as when issued");
    let (new_id, token) = (text(&new, "id"), text(&new, "token"));
    assert!(new_id != old_id && token != old);
    let accounts = "SELECT public_id FROM principals WHERE name='svc'";
    assert_eq!(column(&dir, accounts), [text(&new, "principal")]);
    assert_eq!(column(&dir, GRANTS), grants, "no grant changes");
    assert!(revision(&dir, "alpha") > before);
    assert_eq!(revision(&dir, "bravo"), bravo);

    // Overlap, across a restart too: nothing is refused or held.
    child.kill();
    child.wait();
    let (port, mut child) = serve_any_port(&dir);
    assert_eq!(uses(port, &old), (200, 200, 200));
    assert_eq!(uses(port, &token), (200, 200, 200));

    // The existing route ends the original only.
    assert_eq!(revoke(port, &owner, "alpha", &old_id), 204);
    assert_eq!(uses(port, &old), (401, 401, 401));
    assert_eq!(uses(port, &token), (200, 200, 200));
    child.kill();
    child.wait();
    let app = App::open(&dir, Config::default()).unwrap();
    for log in [app.logs(), app.spans()] {
        let batches = log.read(1, usize::MAX).unwrap();
        let held = batches.iter().map(|b| b.state == BatchState::Held);
        // Two by the original, two by the replacement.
        assert_eq!(held.collect::<Vec<_>>(), [true, true, false, false]);
    }
}

#[test]
fn a_replacement_has_the_same_scope_and_regains_nothing() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, both, both_id) = start_full(&dir, "full");
    let alpha = tenant_id(&dir, "alpha");
    // A narrower credential of the same account, which holds both grants.
    let narrow = issue(port, &owner, "alpha", "svc", r#""ingest_spans""#);
    let next = |id: &str| made(rotate(port, &owner, &alpha, id));
    let narrow = next(&text(&narrow, "id"));
    assert_eq!(uses(port, &text(&narrow, "token")), (403, 200, 200));
    // Nor does the scope grow when a replacement is itself replaced.
    let narrow = next(&text(&narrow, "id"));
    assert_eq!(uses(port, &text(&narrow, "token")), (403, 200, 200));

    // Grants withdrawn before a rotation stay withdrawn after it.
    sql(
        &dir,
        "DELETE FROM grants WHERE resource IN ('spans','status')",
    );
    let grants = column(&dir, GRANTS);
    let replaced = next(&both_id);
    assert_eq!(uses(port, &both), (200, 403, 403));
    assert_eq!(uses(port, &text(&replaced, "token")), (200, 403, 403));
    let narrow = next(&text(&narrow, "id"));
    assert_eq!(uses(port, &text(&narrow, "token")), (403, 403, 403));
    assert_eq!(column(&dir, GRANTS), grants);

    // Neither a revoked credential nor a disabled account can be brought back.
    assert_eq!(revoke(port, &owner, "alpha", &both_id), 204);
    let all = state(&dir);
    assert_eq!(rotate(port, &owner, &alpha, &both_id).status, 409);
    assert_eq!(state(&dir), all);
    sql(&dir, "UPDATE principals SET disabled_at=1 WHERE name='svc'");
    let all = state(&dir);
    let id = text(&replaced, "id");
    assert_eq!(rotate(port, &owner, &alpha, &id).status, 409);
    assert_eq!(state(&dir), all);
    assert_eq!(uses(port, &text(&replaced, "token")), (401, 401, 401));
}

#[test]
fn rotation_needs_both_grants_and_hides_what_exists() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, cred, alpha_cred) = start_full(&dir, "full");
    let mut ids = vec![tenant_id(&dir, "alpha")];
    let mut creds = vec![alpha_cred];
    for name in ["bravo", "charlie"] {
        let body = format!(r#"{{"tenant":"{name}"}}"#);
        ids.push(text(
            &made(post_json(port, "/api/v1/tenants", &body, &owner)),
            "id",
        ));
        creds.push(text(
            &issue(port, &owner, name, "svc", r#""ingest_logs""#),
            "id",
        ));
    }
    let nowhere = "0".repeat(32);
    let on = |name: &str| format!("tenant_id=(SELECT id FROM tenants WHERE name='{name}')");
    sql(
        &dir,
        &format!(
            "DELETE FROM grants WHERE action='issue' AND {};
             DELETE FROM grants WHERE action='revoke' AND {};",
            on("alpha"),
            on("bravo")
        ),
    );
    let before = state(&dir);
    let try_ = |token: &str, t: &str, c: &str| seen(rotate(port, token, t, c));

    // Not a manager, and a credential cannot rotate itself.
    for token in [cred.as_str(), &"0".repeat(64)] {
        let refused = try_(token, &ids[0], &creds[0]);
        assert_eq!(refused.0, 403);
        assert_eq!(try_(token, &nowhere, &nowhere), refused);
    }
    // One of the two grants is not enough, and looks like a missing tenant.
    let missing = try_(&owner, &nowhere, &nowhere);
    assert_eq!(missing.0, 404);
    for i in [0, 1] {
        assert_eq!(try_(&owner, &ids[i], &creds[i]), missing);
        assert_eq!(try_(&owner, &ids[i], &nowhere), missing);
    }
    // Credentials are found in their own tenant only, by public ids only.
    for i in [0, 1] {
        assert_eq!(try_(&owner, &ids[2], &creds[i]), missing);
    }
    assert_eq!(try_(&owner, "charlie", &creds[2]), missing);
    assert_eq!(try_(&owner, &ids[2], "3"), missing);
    // A rotation takes no options: the scope cannot be asked for.
    let path = format!(
        "/api/v1/tenant-ids/{}/credentials/{}/rotate",
        ids[2], creds[2]
    );
    let wider = r#"{"permissions":["ingest_logs","ingest_spans"]}"#;
    assert_eq!(post_json(port, &path, wider, &owner).status, 413);
    assert_eq!(state(&dir), before, "refusals change nothing");

    assert_eq!(try_(&owner, &ids[2], &creds[2]).0, 201);
    sql(
        &dir,
        "UPDATE principals SET disabled_at=1 WHERE first_owner=1",
    );
    assert_eq!(try_(&owner, &ids[2], &creds[2]).0, 403);
}

#[test]
fn failed_rotation_leaves_the_original_working() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, old, old_id) = start_full(&dir, "full");
    let alpha = tenant_id(&dir, "alpha");
    let before = state(&dir);
    let refused = || {
        let r = rotate(port, &owner, &alpha, &old_id);
        assert_eq!(r.status, 503);
        assert!(r.head.contains("retry-after: 1"), "{}", r.head);
        assert!(!json_value(&r).as_object().unwrap().contains_key("token"));
    };
    let lock = db(&dir);
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    refused();
    lock.execute_batch("COMMIT").unwrap();
    // The replacement is written but the revision cannot advance with it.
    sql(
        &dir,
        "CREATE TRIGGER fail BEFORE UPDATE ON tenants BEGIN SELECT RAISE(ABORT,'no'); END",
    );
    refused();
    sql(&dir, "DROP TRIGGER fail");
    assert_eq!(state(&dir), before);
    assert_eq!(uses(port, &old), (200, 200, 200));

    // A lost reply looks like this: rotating again gives a usable replacement.
    let lost = made(rotate(port, &owner, &alpha, &old_id));
    let kept = made(rotate(port, &owner, &alpha, &old_id));
    assert_ne!(lost["id"], kept["id"]);
    assert_eq!(uses(port, &text(&kept, "token")), (200, 200, 200));
    assert_eq!(uses(port, &old), (200, 200, 200));
}
