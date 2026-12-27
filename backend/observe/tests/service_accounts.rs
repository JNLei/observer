//! Creating service accounts by tenant public id (M3, ADR-026), through the HTTP
//! API. No route disables a principal or changes the owner's grants yet, so those states,
//! and the injected failure, are written to the authority database.

mod common;

use common::*;
use serde_json::Value;
use std::path::Path;

const OWNER: &str = "(SELECT id FROM principals WHERE first_owner=1)";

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

/// Every row a refused request could have changed.
fn state(dir: &Path) -> Vec<String> {
    column(
        dir,
        "SELECT 'tenant '||id||' '||policy_version FROM tenants
         UNION ALL SELECT 'principal '||id||' '||public_id||' '||COALESCE(disabled_at,'-')
             FROM principals
         UNION ALL SELECT 'grant '||id FROM grants
         UNION ALL SELECT 'credential '||id FROM credentials ORDER BY 1",
    )
}

fn revision(dir: &Path, tenant: &str) -> i64 {
    let query = format!("SELECT ''||policy_version FROM tenants WHERE name='{tenant}'");
    column(dir, &query)[0].parse().unwrap()
}

fn tenant(port: u16, owner: &str, name: &str) -> String {
    let body = format!(r#"{{"tenant":"{name}"}}"#);
    let r = post_json(port, "/api/v1/tenants", &body, owner);
    assert_eq!(r.status, 201);
    text(&json_value(&r), "id")
}

fn tenant_id(dir: &Path, name: &str) -> String {
    let query = format!("SELECT public_id FROM tenants WHERE name='{name}'");
    column(dir, &query).remove(0)
}

fn path(tenant: &str) -> String {
    format!("/api/v1/tenant-ids/{tenant}/service-accounts")
}

fn create(port: u16, token: &str, tenant: &str, name: &str) -> Response {
    let body = format!(r#"{{"name":"{name}"}}"#);
    post_json(port, &path(tenant), &body, token)
}

fn list(port: u16, owner: &str, tenant: &str) -> Vec<Value> {
    let auth = [("authorization", bearer(owner))];
    let r = request(port, "GET", &path(tenant), b"", &auth);
    assert_eq!(r.status, 200);
    json_value(&r)["service_accounts"]
        .as_array()
        .unwrap()
        .clone()
}

/// The P1 route, by tenant name.
fn issue(port: u16, owner: &str, tenant: &str, service: &str) -> Response {
    let body = format!(r#"{{"service":"{service}","permissions":["ingest_logs"]}}"#);
    let path = format!("/api/v1/tenants/{tenant}/credentials");
    post_json(port, &path, &body, owner)
}

fn text(v: &Value, key: &str) -> String {
    v[key].as_str().unwrap().to_string()
}

/// Status and body: what a caller can tell apart.
fn seen(r: Response) -> (u16, Vec<u8>) {
    (r.status, r.body)
}

#[test]
fn creation_grants_nothing_and_fits_the_existing_routes() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, mut child, owner, cred, _) = start_full(&dir, "full");
    let (alpha, bravo) = (tenant_id(&dir, "alpha"), tenant(port, &owner, "bravo"));
    let before = (revision(&dir, "alpha"), revision(&dir, "bravo"));
    let grants = "SELECT ''||id FROM grants ORDER BY id";
    let held = column(&dir, grants);

    let r = create(port, &owner, &alpha, "api");
    assert_eq!(r.status, 201);
    let made = json_value(&r);
    let keys: Vec<_> = made.as_object().unwrap().keys().collect();
    assert_eq!(keys, ["id", "name", "policy_revision", "state"]);
    let id = text(&made, "id");
    assert!(id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(
        (&made["name"], &made["state"]),
        (&"api".into(), &"active".into())
    );
    // Its own tenant's revision advances, durably and alone.
    assert_eq!(made["policy_revision"], revision(&dir, "alpha"));
    assert!(revision(&dir, "alpha") > before.0);
    assert_eq!(revision(&dir, "bravo"), before.1);
    assert_eq!(column(&dir, grants), held, "no grant is created");

    // The same label elsewhere is another account; each tenant lists its own.
    let other = text(&json_value(&create(port, &owner, &bravo, "api")), "id");
    assert_ne!(other, id);
    let ids = |t: &str| -> Vec<_> {
        list(port, &owner, t)
            .iter()
            .map(|a| text(a, "id"))
            .collect()
    };
    assert!(ids(&alpha).contains(&id) && !ids(&alpha).contains(&other));
    assert_eq!(ids(&bravo), std::slice::from_ref(&other));

    // Issuing by name does not give the account rights. Once it has them, it uses
    // the account instead of making a second one.
    let before = state(&dir);
    assert_eq!(issue(port, &owner, "alpha", "api").status, 409);
    assert_eq!(state(&dir), before);
    let change = format!(
        r#"{{"expected_revision":{},"add":["ingest_logs","ingest_spans"]}}"#,
        revision(&dir, "alpha")
    );
    let grants = format!("/api/v1/tenant-ids/{alpha}/service-accounts/{id}/grants");
    assert_eq!(post_json(port, &grants, &change, &owner).status, 200);
    let issued = json_value(&issue(port, &owner, "alpha", "api"));
    assert_eq!(text(&issued, "principal"), id);
    let logs =
        |port, token: &str| post_logs(port, token, logs_request(vec![make_log(1)], vec![])).status;
    assert_eq!(logs(port, &text(&issued, "token")), 200);

    // A name is taken however the account came about, and even when disabled.
    sql(
        &dir,
        &format!("UPDATE principals SET disabled_at=1 WHERE public_id='{other}'"),
    );
    let all = state(&dir);
    for (t, name) in [(&alpha, "api"), (&alpha, "svc"), (&bravo, "api")] {
        assert_eq!(create(port, &owner, t, name).status, 409);
    }
    assert_eq!(state(&dir), all);

    child.kill();
    child.wait();
    let (port, _child) = serve_any_port(&dir);
    assert_eq!(state(&dir), all);
    assert!(list(port, &owner, &alpha).iter().any(|a| a["id"] == *id));
    assert_eq!(logs(port, &cred), 200);
}

#[test]
fn creation_needs_the_grant_and_hides_tenants() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, cred, _) = start_full(&dir, "full");
    let (alpha, bravo) = (tenant_id(&dir, "alpha"), tenant(port, &owner, "bravo"));
    let nowhere = "0".repeat(32);
    let account = text(&list(port, &owner, &alpha)[0], "id");
    let on_alpha = "tenant_id=(SELECT id FROM tenants WHERE name='alpha')";
    sql(
        &dir,
        &format!("DELETE FROM grants WHERE action='issue' AND {on_alpha}"),
    );
    let before = state(&dir);
    let try_ = |token: &str, tenant: &str, name: &str| seen(create(port, token, tenant, name));

    // Not a manager: the same refusal whatever exists.
    for token in [cred.as_str(), &"0".repeat(64)] {
        let refused = try_(token, &bravo, "new");
        assert_eq!(refused.0, 403);
        assert_eq!(try_(token, &nowhere, "new"), refused);
    }
    let r = request(port, "POST", &path(&bravo), b"{}", &[]);
    assert_eq!(r.status, 401);

    // A manager without this grant cannot tell the tenant or its names from
    // missing ones, although it may still list and revoke there.
    let missing = try_(&owner, &nowhere, "new");
    assert_eq!(missing.0, 404);
    for name in ["new", "svc"] {
        assert_eq!(try_(&owner, &alpha, name), missing);
    }
    // Only the tenant's own public id names it.
    for id in ["bravo", "2", &account, &bravo.to_uppercase()] {
        assert_eq!(try_(&owner, id, "new"), missing);
    }

    // Bad input is refused the same for every tenant.
    for body in [
        r#"{}"#,
        r#"{"name":""}"#,
        r#"{"name":"Upper"}"#,
        r#"{"name":"9lives"}"#,
        r#"{"name":"new","permissions":["ingest_logs"]}"#,
        r#"{"name":"new","tenant":"alpha"}"#,
    ] {
        for tenant in [&alpha, &bravo, &nowhere] {
            assert_eq!(post_json(port, &path(tenant), body, &owner).status, 400);
        }
    }
    assert_eq!(state(&dir), before, "refusals change nothing");

    // The grant is enough, on its tenant only, and only while the owner may act.
    sql(&dir, "DELETE FROM grants WHERE action<>'issue'");
    assert_eq!(try_(&owner, &bravo, "new").0, 201);
    assert_eq!(try_(&owner, &alpha, "new"), missing);
    sql(
        &dir,
        "UPDATE principals SET disabled_at=1 WHERE first_owner=1",
    );
    assert_eq!(try_(&owner, &bravo, "more").0, 403);
}

#[test]
fn failed_creation_leaves_nothing_behind() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, cred, _) = start_full(&dir, "full");
    let alpha = tenant_id(&dir, "alpha");
    let before = state(&dir);
    let refused = |tenant: &str| {
        let r = create(port, &owner, tenant, "api");
        assert_eq!(r.status, 503);
        assert!(r.head.contains("retry-after: 1"), "{}", r.head);
    };

    // The authority is busy.
    let lock = db(&dir);
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    refused(&alpha);
    refused(&"0".repeat(32));
    lock.execute_batch("COMMIT").unwrap();
    assert_eq!(state(&dir), before);

    // The account is written but its revision cannot be.
    sql(
        &dir,
        "CREATE TRIGGER fail BEFORE UPDATE ON tenants BEGIN SELECT RAISE(ABORT,'no'); END",
    );
    refused(&alpha);
    assert_eq!(state(&dir), before);
    let logs = logs_request(vec![make_log(1)], vec![]);
    assert_eq!(
        post_logs(port, &cred, logs).status,
        200,
        "intake unaffected"
    );

    // The same request succeeds once the fault is gone.
    sql(&dir, "DROP TRIGGER fail");
    assert_eq!(create(port, &owner, &alpha, "api").status, 201);
    let owned = format!("SELECT ''||count(*) FROM grants WHERE principal_id<>{OWNER}");
    assert_eq!(column(&dir, &owned), ["3"], "only the first credential's");
}
