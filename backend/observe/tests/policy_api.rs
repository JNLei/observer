//! Policy changes by public id (M3, ADR-026) through the HTTP API and the operator
//! command: who may make them, what issuing by service name no longer does, and
//! the audit. States no route can reach are written to the authority database.

mod common;

use common::*;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

const TENANTS: &str = "/api/v1/tenants";
const BOTH: &str = r#"["ingest_logs","ingest_spans"]"#;

fn sql(dir: &Path, statement: &str) {
    let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    db.execute_batch(statement).unwrap();
}

/// One text value per row.
fn column(dir: &Path, query: &str) -> Vec<String> {
    let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    let mut stmt = db.prepare(query).unwrap();
    let rows = stmt.query_map([], |r| r.get(0)).unwrap();
    rows.map(Result::unwrap).collect()
}

/// Every row a refused request could have changed.
fn state(dir: &Path) -> Vec<String> {
    column(
        dir,
        "SELECT 'tenant '||id||' '||policy_version FROM tenants
         UNION ALL SELECT 'grant '||id||' '||principal_id||' '||COALESCE(tenant_id,'-')
             ||' '||action||' '||resource FROM grants
         UNION ALL SELECT 'principal '||id||' '||COALESCE(disabled_at,'-') FROM principals
         UNION ALL SELECT 'credential '||id||' '||COALESCE(revoked_ns,'-') FROM credentials
         UNION ALL SELECT 'audit '||id FROM grant_audit
         ORDER BY 1",
    )
}

/// Audit records in order, by name: source, actor, tenant, target, change.
fn audit(dir: &Path) -> Vec<String> {
    column(
        dir,
        "SELECT a.source||' '||COALESCE(b.name,'-')||' '||t.name||' '||p.name||' '
             ||a.change||' '||a.action||':'||a.resource
         FROM grant_audit a JOIN tenants t ON t.id=a.tenant_id
             JOIN principals p ON p.id=a.principal_id
             LEFT JOIN principals b ON b.id=a.actor_id ORDER BY a.id",
    )
}

fn id(dir: &Path, tenant: &str) -> String {
    let query = format!("SELECT public_id FROM tenants WHERE name='{tenant}'");
    column(dir, &query).remove(0)
}

fn account(dir: &Path, tenant: &str, name: &str) -> String {
    let query = format!(
        "SELECT p.public_id FROM principals p JOIN tenants t ON t.id=p.tenant_id
         WHERE t.name='{tenant}' AND p.name='{name}'"
    );
    column(dir, &query).remove(0)
}

fn path(tenant: &str, account: &str) -> String {
    format!("/api/v1/tenant-ids/{tenant}/service-accounts/{account}/grants")
}

fn get(port: u16, path: &str, token: &str) -> Response {
    request(port, "GET", path, b"", &[("authorization", bearer(token))])
}

fn seen(r: Response) -> (u16, Vec<u8>) {
    (r.status, r.body)
}

/// The account's grants and the revision to base a change on.
fn held(port: u16, owner: &str, path: &str) -> (Vec<String>, i64) {
    let r = get(port, path, owner);
    assert_eq!(r.status, 200);
    let v = json_value(&r);
    let keys: Vec<_> = v.as_object().unwrap().keys().collect();
    assert_eq!(keys, ["grants", "policy_revision", "state"]);
    let grants = v["grants"].as_array().unwrap().iter();
    let grants = grants.map(|g| g.as_str().unwrap().to_string()).collect();
    (grants, v["policy_revision"].as_i64().unwrap())
}

fn body(revision: i64, add: &[&str], remove: &[&str]) -> String {
    json!({"expected_revision": revision, "add": add, "remove": remove}).to_string()
}

fn issue(port: u16, owner: &str, tenant: &str, service: &str, permissions: &str) -> Response {
    let body = format!(r#"{{"service":"{service}","permissions":{permissions}}}"#);
    post_json(
        port,
        &format!("{TENANTS}/{tenant}/credentials"),
        &body,
        owner,
    )
}

fn token(r: &Response) -> String {
    assert_eq!(r.status, 201, "{}", String::from_utf8_lossy(&r.body));
    json_value(r)["token"].as_str().unwrap().to_string()
}

fn send(port: u16, token: &str, spans: bool) -> u16 {
    if spans {
        post_spans(port, token, traces_request(vec![make_span(1)], vec![])).status
    } else {
        post_logs(port, token, logs_request(vec![make_log(1)], vec![])).status
    }
}

/// Reply statuses of the three things a credential can do.
fn uses(port: u16, token: &str) -> [u16; 3] {
    [
        send(port, token, false),
        send(port, token, true),
        get(port, "/v1/status", token).status,
    ]
}

fn crash(mut child: ChildGuard) {
    child.kill();
    child.wait();
}

/// Run an operator command: whether it succeeded, and its output.
fn operator(args: &[&str]) -> (bool, String) {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"))
        .args(args)
        .output()
        .unwrap();
    let text = String::from_utf8(out.stdout).unwrap();
    (out.status.success(), text.trim().to_string())
}

fn allow(dir: &Path, tenant: &str) -> (bool, String) {
    operator(&["allow-grant-changes", dir.to_str().unwrap(), tenant])
}

/// The owner of a new tenant can read and change its accounts' grants. Every
/// change is recorded, and a restart keeps both.
#[test]
fn a_new_tenants_owner_changes_grants_under_audit() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, child, owner, cred, _) = start_full(&dir, "full");
    let grants = path(&id(&dir, "alpha"), &account(&dir, "alpha", "svc"));
    let (all, first) = held(port, &owner, &grants);
    assert_eq!(all, ["ingest_logs", "ingest_spans", "read_status"]);

    let change = |port, body: String| {
        let r = post_json(port, &grants, &body, &owner);
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        let v = json_value(&r);
        assert_eq!(v.as_object().unwrap().len(), 1);
        v["policy_revision"].as_i64().unwrap()
    };
    let second = change(port, body(first, &[], &["ingest_logs", "read_status"]));
    assert!(second > first);
    assert_eq!(uses(port, &cred), [403, 200, 403]);
    // `add` and `remove` may each be left out.
    let add = format!(r#"{{"expected_revision":{second},"add":["read_status"]}}"#);
    let third = change(port, add);
    assert!(third > second);
    assert_eq!(uses(port, &cred), [403, 200, 200]);

    let expected = [
        "create_tenant owner alpha owner add issue:credentials",
        "create_tenant owner alpha owner add revoke:credentials",
        "create_tenant owner alpha owner add discover:tenant",
        "create_tenant owner alpha owner add discover:service_accounts",
        "create_tenant owner alpha owner add change:grants",
        "issue_credential owner alpha svc add ingest:logs",
        "issue_credential owner alpha svc add ingest:spans",
        "issue_credential owner alpha svc add read:status",
        "change_grants owner alpha svc remove ingest:logs",
        "change_grants owner alpha svc remove read:status",
        "change_grants owner alpha svc add read:status",
    ];
    assert_eq!(audit(&dir), expected);
    let revisions = "SELECT ''||policy_revision FROM grant_audit ORDER BY id";
    let revisions: Vec<i64> = column(&dir, revisions)
        .iter()
        .map(|r| r.parse().unwrap())
        .collect();
    assert!(revisions.is_sorted_by(|a, b| a < b), "{revisions:?}");
    assert_eq!(revisions[9..], [second, third]);
    // Only internal keys and fixed words: nothing that could hold a secret.
    let columns = "SELECT group_concat(name,' ') FROM pragma_table_info('grant_audit')";
    assert_eq!(
        column(&dir, columns),
        [
            "id at_ns source actor_id tenant_id principal_id change action resource \
          policy_revision"
        ]
    );
    let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    assert!(db.execute("DELETE FROM grant_audit", []).is_err());
    assert!(db.execute("UPDATE grant_audit SET at_ns=0", []).is_err());
    drop(db);

    let before = state(&dir);
    crash(child);
    let (port, _child) = serve_any_port(&dir);
    assert_eq!(state(&dir), before);
    let kept = vec!["ingest_spans".to_string(), "read_status".into()];
    assert_eq!(held(port, &owner, &grants), (kept, third));
    assert_eq!(uses(port, &cred), [403, 200, 200]);
}

#[test]
fn requests_are_refused_alike_and_whole() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, cred, _) = start_full(&dir, "full");
    let r = post_json(port, TENANTS, r#"{"tenant":"bravo"}"#, &owner);
    assert_eq!(r.status, 201);
    token(&issue(port, &owner, "bravo", "svc", BOTH));
    let (alpha, bravo) = (id(&dir, "alpha"), id(&dir, "bravo"));
    let (svc, other) = (account(&dir, "alpha", "svc"), account(&dir, "bravo", "svc"));
    sql(
        &dir,
        "DELETE FROM grants WHERE action='change'
             AND tenant_id=(SELECT id FROM tenants WHERE name='bravo')",
    );
    let mine = path(&alpha, &svc);
    let (_, now) = held(port, &owner, &mine);
    let withdraw = body(now, &[], &["ingest_logs"]);
    let before = state(&dir);

    // Without the grant, another tenant's account and nothing at all look alike.
    let nothing = "0".repeat(32);
    let missing = seen(get(port, &path(&nothing, &nothing), &owner));
    assert_eq!(missing.0, 404);
    for (tenant, account) in [
        (&bravo, &other),
        (&bravo, &nothing),
        (&bravo, &svc),
        (&alpha, &other),
        (&alpha, &nothing),
        (&nothing, &svc),
        (&"alpha".to_string(), &svc),
    ] {
        let path = path(tenant, account);
        assert_eq!(seen(get(port, &path, &owner)), missing);
        assert_eq!(seen(post_json(port, &path, &withdraw, &owner)), missing);
    }
    // Others learn nothing, whether or not the account exists.
    for token in [cred.as_str(), &"0".repeat(64)] {
        for path in [&mine, &path(&nothing, &nothing)] {
            assert_eq!(get(port, path, token).status, 403);
            assert_eq!(post_json(port, path, &withdraw, token).status, 403);
        }
    }
    assert_eq!(request(port, "GET", &mine, b"", &[]).status, 401);

    let refused = |body: &str, status: u16| {
        let r = post_json(port, &mine, body, &owner);
        assert_eq!(r.status, status, "{body}");
        assert_eq!(state(&dir), before, "{body}");
    };
    for wrong in [
        "",
        "{}",
        r#"{"remove":["ingest_logs"]}"#,
        &body(now, &[], &[]),
        &body(now, &["ingest_logs"], &["ingest_logs"]),
        &body(now, &[], &["read_status", "read_status"]),
        // Management rights cannot be named, nor can anything unknown.
        &body(now, &["change_grants"], &[]),
        &body(now, &["issue_credentials"], &[]),
        &format!(r#"{{"expected_revision":{now}.5,"remove":["ingest_logs"]}}"#),
        &format!(r#"{{"expected_revision":{now},"remove":["ingest_logs"],"force":true}}"#),
    ] {
        refused(wrong, 400);
    }
    refused(&body(now - 1, &[], &["ingest_logs"]), 409);
    refused(&body(now + 1, &[], &["ingest_logs"]), 409);
    refused(&body(now, &["ingest_logs"], &["read_status"]), 409);

    // While the authority is unavailable, and after it is back.
    let lock = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
    for r in [
        get(port, &mine, &owner),
        post_json(port, &mine, &withdraw, &owner),
    ] {
        assert_eq!(r.status, 503);
        assert!(r.head.to_lowercase().contains("retry-after:"));
    }
    lock.execute_batch("ROLLBACK").unwrap();
    assert_eq!(state(&dir), before);

    // A disabled account can be read but not changed.
    sql(&dir, "UPDATE principals SET disabled_at=1 WHERE name='svc'");
    let v = json_value(&get(port, &mine, &owner));
    assert_eq!(v["state"], "disabled");
    let now = v["policy_revision"].as_i64().unwrap();
    let r = post_json(port, &mine, &body(now, &[], &["ingest_logs"]), &owner);
    assert_eq!(r.status, 409);
}

/// Issuing by service name grants only to an account it creates.
#[test]
fn issuing_by_name_does_not_give_rights_back() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, cred, _) = start_full(&dir, "full");
    let grants = path(&id(&dir, "alpha"), &account(&dir, "alpha", "svc"));
    let change = |grants: &str, add: &[&str], remove: &[&str]| {
        let (_, now) = held(port, &owner, grants);
        let r = post_json(port, grants, &body(now, add, remove), &owner);
        assert_eq!(r.status, 200);
    };
    let refused = |service: &str, permissions: &str| {
        let before = state(&dir);
        let r = issue(port, &owner, "alpha", service, permissions);
        assert_eq!(r.status, 409, "{service} {permissions}");
        assert_eq!(state(&dir), before);
    };

    // One missing right refuses the whole request, also for the right it holds.
    change(&grants, &[], &["ingest_logs"]);
    refused("svc", BOTH);
    refused("svc", r#"["ingest_logs"]"#);
    let before = audit(&dir);
    let spans = token(&issue(port, &owner, "alpha", "svc", r#"["ingest_spans"]"#));
    assert_eq!(uses(port, &spans), [403, 200, 200]);
    assert_eq!(uses(port, &cred), [403, 200, 200]);

    // Reading status cannot be requested: its absence refuses nothing, and the new
    // credential lacks it like the others until it is given back explicitly.
    change(&grants, &[], &["read_status"]);
    let more = token(&issue(port, &owner, "alpha", "svc", r#"["ingest_spans"]"#));
    for token in [&cred, &spans, &more] {
        assert_eq!(uses(port, token), [403, 200, 403]);
    }
    change(&grants, &["read_status", "ingest_logs"], &[]);
    assert_eq!(uses(port, &cred), [200, 200, 200]);
    // Rights given back stay within each credential's own scope.
    assert_eq!(uses(port, &more), [403, 200, 200]);
    assert_eq!(audit(&dir).len(), before.len() + 3, "issuing changed none");

    // An account created on its own holds nothing, so it needs a change first.
    let accounts = format!("/api/v1/tenant-ids/{}/service-accounts", id(&dir, "alpha"));
    let r = post_json(port, &accounts, r#"{"name":"api"}"#, &owner);
    assert_eq!(r.status, 201);
    refused("api", r#"["ingest_logs"]"#);
    let api = path(&id(&dir, "alpha"), &account(&dir, "alpha", "api"));
    assert_eq!(held(port, &owner, &api).0, Vec::<String>::new());
    change(&api, &["ingest_logs"], &[]);
    refused("api", BOTH);
    let api = token(&issue(port, &owner, "alpha", "api", r#"["ingest_logs"]"#));
    assert_eq!(uses(port, &api), [200, 403, 403]);

    // The first credential of a new name still brings what it asks for, and status.
    let new = token(&issue(port, &owner, "alpha", "new", r#"["ingest_logs"]"#));
    assert_eq!(uses(port, &new), [200, 403, 200]);
}

/// Existing tenants get nothing from the upgrade. The operator allows it for one
/// tenant at a time, beside a live server, and nothing else brings it back.
#[test]
fn existing_tenants_need_the_operator() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, child, owner, cred, _) = start_full(&dir, "full");
    let r = post_json(port, TENANTS, r#"{"tenant":"bravo"}"#, &owner);
    assert_eq!(r.status, 201);
    token(&issue(port, &owner, "bravo", "svc", BOTH));
    crash(child);
    sql(
        &dir,
        &format!("{TO_FORMAT_10}{TO_FORMAT_9}{TO_FORMAT_8}{TO_FORMAT_7}{TO_FORMAT_5}{TO_FORMAT_3}"),
    );
    let rows = "SELECT id||' '||principal_id||' '||COALESCE(tenant_id,'-')||action||resource
        FROM grants UNION ALL SELECT 'tenant '||id||' '||policy_version FROM tenants ORDER BY 1";
    let before = column(&dir, rows);
    let (alpha, bravo) = (id(&dir, "alpha"), id(&dir, "bravo"));
    let version = "SELECT ''||user_version FROM pragma_user_version";

    // An older server may be running: the command does not upgrade under it.
    let lock = std::fs::File::open(dir.join("server.lock")).unwrap();
    lock.try_lock().unwrap();
    assert!(!allow(&dir, &alpha).0);
    assert_eq!(column(&dir, version), ["3"]);
    drop(lock);

    let (port, child) = serve_any_port(&dir);
    assert_eq!(column(&dir, version), ["11"]);
    assert_eq!(column(&dir, rows), before);
    assert_eq!(audit(&dir), Vec::<String>::new());
    let mine = path(&alpha, &account(&dir, "alpha", "svc"));
    let other = path(&bravo, &account(&dir, "bravo", "svc"));
    let statuses = |port, owner: &str| [&mine, &other].map(|p| get(port, p, owner).status);
    assert_eq!(statuses(port, &owner), [404, 404]);
    assert_eq!(uses(port, &cred), [200, 200, 200]);

    // Nothing but an existing tenant's public id.
    let before = state(&dir);
    for wrong in ["alpha", "", &"0".repeat(32), "%"] {
        assert!(!allow(&dir, wrong).0, "{wrong}");
    }
    let state_dir = dir.to_str().unwrap();
    assert!(!operator(&["allow-grant-changes", state_dir]).0);
    assert!(!operator(&["allow-grant-changes", state_dir, &alpha, &bravo]).0);
    assert!(!operator(&["init", state_dir, &alpha]).0);
    assert_eq!(state(&dir), before);

    assert_eq!(allow(&dir, &alpha), (true, "ALLOWED".into()));
    assert_eq!(statuses(port, &owner), [200, 404]);
    let after = state(&dir);
    assert_eq!(allow(&dir, &alpha), (true, "ALREADY ALLOWED".into()));
    assert_eq!(
        state(&dir),
        after,
        "repeating it changes and records nothing"
    );
    let recorded = ["operator - alpha owner add change:grants"];
    assert_eq!(audit(&dir), recorded);
    let (_, now) = held(port, &owner, &mine);
    let r = post_json(port, &mine, &body(now, &[], &["ingest_logs"]), &owner);
    assert_eq!(r.status, 200);
    assert_eq!(uses(port, &cred), [403, 200, 200]);

    // Recovery replaces the token and keeps the rights as they are.
    let before = state(&dir);
    crash(child);
    assert!(operator(&["init", state_dir]).0 && operator(&["recover-owner", state_dir]).0);
    let (port, _child) = serve_any_port(&dir);
    let ticket = std::fs::read_to_string(dir.join("bootstrap.token")).unwrap();
    let new_owner = token(&post_json(port, "/api/v1/bootstrap", "", ticket.trim()));
    assert_eq!(state(&dir), before);
    assert_eq!(statuses(port, &owner), [403, 403]);
    assert_eq!(statuses(port, &new_owner), [200, 404]);

    // Not for a disabled owner.
    sql(
        &dir,
        "UPDATE principals SET disabled_at=1 WHERE first_owner=1",
    );
    let before = state(&dir);
    assert!(!allow(&dir, &bravo).0);
    assert_eq!(state(&dir), before);
}

/// Neither an authority without an owner nor one whose files are open to others.
#[test]
fn the_operator_command_needs_an_owner_and_a_private_directory() {
    use std::os::unix::fs::PermissionsExt;

    let root = TempDir::new();
    let dir = root.0.join("state");
    run_init(&dir);
    assert!(!allow(&dir, &"0".repeat(32)).0);
    let dir = root.0.join("other");
    let (_, _child, ..) = start_full(&dir, "full");
    let alpha = id(&dir, "alpha");
    sql(&dir, "DELETE FROM grants WHERE action='change'");
    let mode = |m| std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(m)).unwrap();
    mode(0o750);
    assert!(!allow(&dir, &alpha).0);
    mode(0o700);
    assert_eq!(allow(&dir, &alpha), (true, "ALLOWED".into()));
}

/// If a change cannot be recorded, it is not made, whatever makes it.
#[test]
fn no_grant_changes_without_its_audit_record() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, cred, _) = start_full(&dir, "full");
    let alpha = id(&dir, "alpha");
    let grants = path(&alpha, &account(&dir, "alpha", "svc"));
    let (_, now) = held(port, &owner, &grants);
    let withdraw = body(now, &[], &["ingest_spans", "read_status"]);
    // The first record of each request succeeds, the second does not.
    let broken = "CREATE TRIGGER broken BEFORE INSERT ON grant_audit
         WHEN NEW.resource IN ('status','tenant','grants')
         BEGIN SELECT RAISE(ABORT,'broken'); END;";
    sql(&dir, broken);
    let before = state(&dir);
    assert_eq!(post_json(port, &grants, &withdraw, &owner).status, 503);
    let r = post_json(port, TENANTS, r#"{"tenant":"bravo"}"#, &owner);
    assert_eq!(r.status, 500);
    assert_eq!(issue(port, &owner, "alpha", "new", BOTH).status, 500);
    assert_eq!(state(&dir), before);
    assert_eq!(uses(port, &cred), [200, 200, 200]);

    sql(&dir, "DELETE FROM grants WHERE action='change'");
    let before = state(&dir);
    assert!(!allow(&dir, &alpha).0);
    assert_eq!(state(&dir), before);

    sql(&dir, "DROP TRIGGER broken");
    assert!(allow(&dir, &alpha).0);
    let (_, now) = held(port, &owner, &grants);
    let withdraw = body(now, &[], &["ingest_spans", "read_status"]);
    assert_eq!(post_json(port, &grants, &withdraw, &owner).status, 200);
    assert_eq!(uses(port, &cred), [200, 403, 403]);
}

/// Clients keep sending while owners compete to withdraw the same right. One
/// succeeds, and nothing sent after its reply is accepted. What was accepted
/// before it stays, and is held once the credential is revoked.
#[test]
fn withdrawal_under_traffic_and_competition() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, cred, cred_id) = start_full(&dir, "full");
    let grants = path(&id(&dir, "alpha"), &account(&dir, "alpha", "svc"));
    // Reads may be refused while the authority is busy with this much traffic.
    let read = |path: &str, token: &str| -> Value {
        loop {
            let r = get(port, path, token);
            match r.status {
                503 => std::thread::sleep(std::time::Duration::from_millis(10)),
                status => {
                    assert_eq!(status, 200);
                    return json_value(&r);
                }
            }
        }
    };
    let committed = |signal: &str| {
        let status = read("/v1/status", &cred);
        status["signals"][signal]["committed"].as_u64().unwrap()
    };
    for (right, signal, spans) in [
        ("ingest_logs", "logs", false),
        ("ingest_spans", "spans", true),
    ] {
        let stop = Arc::new(AtomicBool::new(false));
        let clients: Vec<_> = (0..3)
            .map(|_| {
                let (stop, cred) = (stop.clone(), cred.clone());
                std::thread::spawn(move || {
                    let mut accepted = 0u64;
                    while !stop.load(Ordering::SeqCst) {
                        let status = send(port, &cred, spans);
                        // 401: withdrawn between authorization and commit.
                        // 503: the authority was busy.
                        assert!([200, 401, 403, 503].contains(&status), "{status}");
                        accepted += u64::from(status == 200);
                    }
                    accepted
                })
            })
            .collect();
        while committed(signal) < 3 {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let now = read(&grants, &owner)["policy_revision"].as_i64().unwrap();
        let owners = [(); 3].map(|()| {
            let (grants, owner) = (grants.clone(), owner.clone());
            std::thread::spawn(move || loop {
                let r = post_json(port, &grants, &body(now, &[], &[right]), &owner);
                match r.status {
                    503 => std::thread::sleep(std::time::Duration::from_millis(10)),
                    status => return status,
                }
            })
        });
        let mut replies = owners.map(|o| o.join().unwrap());
        replies.sort();
        assert_eq!(replies, [200, 409, 409]);
        let at_reply = committed(signal);
        std::thread::sleep(std::time::Duration::from_millis(100));
        stop.store(true, Ordering::SeqCst);
        let accepted: u64 = clients.into_iter().map(|c| c.join().unwrap()).sum();
        assert_eq!(committed(signal), at_reply, "accepted after the withdrawal");
        assert_eq!(accepted, at_reply);
    }
    let revoke = format!("{TENANTS}/alpha/credentials/{cred_id}");
    assert_eq!(delete_json(port, &revoke, &owner).status, 204);
    assert_eq!(uses(port, &cred), [401, 401, 401]);
}
