//! Listing tenants and service accounts (M3, ADR-026), through the subcommands
//! and the HTTP API. No route changes grants or disables a principal yet, and
//! creating hundreds of entries is slow, so both are written to the authority
//! database.

mod common;

use common::*;
use serde_json::Value;
use std::path::Path;
use std::process::Command;

const TENANTS: &str = "/api/v1/tenants";
const CONTINUATION: &str = "x-observe-continuation";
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

fn accounts(tenant: &str) -> String {
    format!("/api/v1/tenant-ids/{tenant}/service-accounts")
}

fn get(port: u16, path: &str, token: &str, after: Option<&str>) -> Response {
    let mut headers = vec![("authorization", bearer(token))];
    headers.extend(after.map(|id| (CONTINUATION, id.to_string())));
    request(port, "GET", path, b"", &headers)
}

fn next(r: &Response) -> Option<String> {
    let prefix = format!("{CONTINUATION}: ");
    let line = r.head.lines().find_map(|l| l.strip_prefix(&prefix));
    line.map(str::to_string)
}

/// Entries of a successful page, under `key`.
fn entries(r: &Response, key: &str) -> Vec<Value> {
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    json_value(r)[key].as_array().unwrap().clone()
}

fn names(r: &Response, key: &str) -> Vec<String> {
    let mut names: Vec<_> = entries(r, key).iter().map(|e| text(e, "name")).collect();
    names.sort();
    names
}

fn text(entry: &Value, key: &str) -> String {
    entry[key].as_str().unwrap().to_string()
}

/// Every page of a listing.
fn walk(port: u16, path: &str, token: &str, key: &str) -> Vec<Vec<Value>> {
    let mut pages = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let r = get(port, path, token, after.as_deref());
        pages.push(entries(&r, key));
        assert!(pages.len() < 10, "listing does not end");
        after = next(&r);
        if after.is_none() {
            return pages;
        }
        assert_eq!(after, pages.last().unwrap().last().map(|e| text(e, "id")));
    }
}

/// Status and body: what a caller can tell apart.
fn seen(r: Response) -> (u16, Vec<u8>) {
    (r.status, r.body)
}

fn create(port: u16, owner: &str, tenant: &str) -> String {
    let body = format!(r#"{{"tenant":"{tenant}"}}"#);
    let r = post_json(port, TENANTS, &body, owner);
    assert_eq!(r.status, 201);
    text(&json_value(&r), "id")
}

fn issue(port: u16, owner: &str, tenant: &str, service: &str) -> Value {
    let body = format!(r#"{{"service":"{service}","permissions":["ingest_logs"]}}"#);
    let r = post_json(
        port,
        &format!("{TENANTS}/{tenant}/credentials"),
        &body,
        owner,
    );
    assert_eq!(r.status, 201);
    json_value(&r)
}

fn tenant_id(dir: &Path, name: &str) -> String {
    column(
        dir,
        &format!("SELECT public_id FROM tenants WHERE name='{name}'"),
    )
    .remove(0)
}

/// SQL adding `count` service accounts to the tenant called `tenant`.
fn many_accounts(tenant: &str, count: u32) -> String {
    format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<{count})
         INSERT INTO principals(public_id,kind,tenant_id,name)
             SELECT lower(hex(randomblob(16))),'service_account',t.id,'bulk'||i
             FROM n, tenants t WHERE t.name='{tenant}';"
    )
}

fn observe(op: &str, dir: &Path) -> bool {
    let out = Command::new(env!("CARGO_BIN_EXE_observer-observe"))
        .arg(op)
        .arg(dir)
        .output()
        .unwrap();
    out.status.success()
}

fn crash(mut child: ChildGuard) {
    child.kill();
    child.wait();
}

#[test]
fn pages_are_bounded_complete_and_hold_no_secrets() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, cred, credential) = start_full(&dir, "full");
    create(port, &owner, "exact");
    sql(
        &dir,
        &format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<248)
             INSERT INTO tenants(name,capture,policy_version,public_id)
                 SELECT 'bulk'||i,0,1,lower(hex(randomblob(16))) FROM n;
             INSERT INTO grants(principal_id,tenant_id,action,resource)
                 SELECT {OWNER},id,'discover','tenant' FROM tenants WHERE name LIKE 'bulk%';
             {} {}",
            many_accounts("alpha", 200),
            many_accounts("exact", 100),
        ),
    );
    let alpha = tenant_id(&dir, "alpha");

    let check = |path: &str, key: &str, sizes: &[usize], stored: &str, fields: &[&str]| {
        let pages = walk(port, path, &owner, key);
        assert_eq!(pages.iter().map(Vec::len).collect::<Vec<_>>(), sizes);
        let all = pages.concat();
        let ids: Vec<_> = all.iter().map(|e| text(e, "id")).collect();
        assert_eq!(ids, column(&dir, stored), "each entry once, in id order");
        for entry in &all {
            let keys: Vec<_> = entry.as_object().unwrap().keys().collect();
            assert_eq!(keys, fields);
        }
    };
    check(
        TENANTS,
        "tenants",
        &[100, 100, 50],
        "SELECT public_id FROM tenants ORDER BY public_id",
        &["id", "name", "policy_revision"],
    );
    let stored = |tenant: &str| {
        format!(
            "SELECT public_id FROM principals WHERE tenant_id=(SELECT id FROM tenants
                 WHERE name='{tenant}') ORDER BY public_id"
        )
    };
    let fields = ["id", "name", "state"];
    let key = "service_accounts";
    check(
        &accounts(&alpha),
        key,
        &[100, 100, 1],
        &stored("alpha"),
        &fields,
    );
    // Exactly one full page does not promise another.
    let exact = accounts(&tenant_id(&dir, "exact"));
    check(&exact, key, &[100], &stored("exact"), &fields);

    // Nothing that authenticates, and no credential, appears anywhere.
    let digests = column(
        &dir,
        "SELECT lower(hex(digest)) FROM credentials
         UNION SELECT lower(hex(owner_digest)) FROM meta",
    );
    for path in [TENANTS, &accounts(&alpha)] {
        let r = get(port, path, &owner, None);
        let shown = (r.head.clone() + &String::from_utf8(r.body).unwrap()).to_lowercase();
        for secret in [&owner, &cred, &credential].into_iter().chain(&digests) {
            assert!(!shown.contains(secret.as_str()));
        }
    }

    // A position must be one id; any well-formed one is accepted unchecked.
    for path in [TENANTS, &accounts(&alpha)] {
        for bad in ["", "1", &"A".repeat(32), &"a".repeat(33)] {
            assert_eq!(get(port, path, &owner, Some(bad)).status, 400);
        }
        let twice = [
            ("authorization", bearer(&owner)),
            (CONTINUATION, "0".repeat(32)),
            (CONTINUATION, "1".repeat(32)),
        ];
        assert_eq!(request(port, "GET", path, b"", &twice).status, 400);
        let end = get(port, path, &owner, Some(&"f".repeat(32)));
        assert_eq!((end.status, next(&end)), (200, None));
        assert_eq!(
            get(port, &format!("{path}?limit=1"), &owner, None).status,
            400
        );
    }
}

#[test]
fn only_granted_tenants_are_visible() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, cred, _) = start_full(&dir, "full");
    let (alpha, bravo) = (tenant_id(&dir, "alpha"), create(port, &owner, "bravo"));
    let bravo_api = issue(port, &owner, "bravo", "api");
    let missing = accounts(&"0".repeat(32));
    let list = |tenant: &str| get(port, &accounts(tenant), &owner, None);
    let tenants = || names(&get(port, TENANTS, &owner, None), "tenants");

    // New tenants are visible to their creator, each with its own accounts.
    assert_eq!(tenants(), ["alpha", "bravo"]);
    assert_eq!(names(&list(&alpha), "service_accounts"), ["svc"]);
    let shown = entries(&list(&bravo), "service_accounts");
    assert_eq!(shown.len(), 1);
    assert_eq!(shown[0]["id"], bravo_api["principal"]);
    assert_eq!(shown[0]["state"], "active");

    // Callers that cannot manage learn nothing about what exists.
    let auth = |path: &str, token: &str| seen(get(port, path, token, None));
    for token in [cred.as_str(), &"0".repeat(64)] {
        assert_eq!(auth(TENANTS, token).0, 403);
        assert_eq!(auth(&accounts(&alpha), token), auth(&missing, token));
        assert_eq!(auth(&missing, token).0, 403);
    }
    for path in [TENANTS, &accounts(&alpha), &missing] {
        assert_eq!(request(port, "GET", path, b"", &[]).status, 401);
    }
    // Only a tenant's public id names it, not its label or another resource's id.
    let not_found = auth(&missing, &owner);
    assert_eq!(not_found.0, 404);
    let principal = text(&bravo_api, "principal");
    for other in ["alpha", "1", &principal, &alpha.to_uppercase()] {
        assert_eq!(seen(list(other)), not_found);
    }

    // The state and revision shown are the current ones.
    let revision = || {
        json_value(&list(&bravo))["policy_revision"]
            .as_i64()
            .unwrap()
    };
    let before = revision();
    sql(
        &dir,
        &format!("UPDATE principals SET disabled_at=1 WHERE public_id='{principal}'"),
    );
    let shown = entries(&list(&bravo), "service_accounts");
    assert_eq!(shown[0]["state"], "disabled");
    assert!(revision() > before);
    let page = entries(&get(port, TENANTS, &owner, None), "tenants");
    let listed = page.iter().find(|t| t["id"] == bravo.as_str()).unwrap();
    assert_eq!(listed["policy_revision"], revision());

    // Each kind of resource needs its own grant, on that tenant.
    let on = |name: &str| format!("tenant_id=(SELECT id FROM tenants WHERE name='{name}')");
    sql(
        &dir,
        &format!(
            "DELETE FROM grants WHERE resource='service_accounts' AND {};
             DELETE FROM grants WHERE resource='tenant' AND {};",
            on("alpha"),
            on("bravo")
        ),
    );
    assert_eq!(tenants(), ["alpha"]);
    assert_eq!(seen(list(&alpha)), not_found);
    assert_eq!(names(&list(&bravo), "service_accounts"), ["api"]);
    // Management rights do not imply discovery, or the reverse.
    issue(port, &owner, "alpha", "more");
    sql(&dir, "DELETE FROM grants WHERE action='discover'");
    assert_eq!(tenants(), Vec::<String>::new());
    assert_eq!(seen(list(&bravo)), not_found);

    // A credential gains nothing even if its principal is given the grants.
    sql(
        &dir,
        "INSERT INTO grants(principal_id,tenant_id,action,resource)
             SELECT id,tenant_id,'discover','tenant' FROM principals WHERE name='svc'
             UNION ALL SELECT id,tenant_id,'discover','service_accounts'
                 FROM principals WHERE name='svc'",
    );
    assert_eq!(auth(TENANTS, &cred).0, 403);
    assert_eq!(auth(&accounts(&alpha), &cred).0, 403);
}

#[test]
fn every_page_decides_afresh() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, ..) = start_full(&dir, "full");
    sql(
        &dir,
        &format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<149)
             INSERT INTO tenants(name,capture,policy_version,public_id)
                 SELECT 'bulk'||i,0,1,lower(hex(randomblob(16))) FROM n;
             INSERT INTO grants(principal_id,tenant_id,action,resource)
                 SELECT {OWNER},id,'discover','tenant' FROM tenants WHERE name LIKE 'bulk%';
             {}",
            many_accounts("alpha", 149)
        ),
    );
    let path = accounts(&tenant_id(&dir, "alpha"));
    let first = get(port, TENANTS, &owner, None);
    let at = next(&first).unwrap();
    let rest = entries(&get(port, TENANTS, &owner, Some(&at)), "tenants");
    assert_eq!(rest.len(), 50);

    // Withdraw one tenant already shown (the position itself) and one not yet.
    let gone = text(&rest[0], "id");
    let withdraw = |id: &str| {
        let which = format!("tenant_id=(SELECT id FROM tenants WHERE public_id='{id}')");
        sql(
            &dir,
            &format!("DELETE FROM grants WHERE resource='tenant' AND {which}"),
        );
    };
    withdraw(&gone);
    withdraw(&at);
    let after = entries(&get(port, TENANTS, &owner, Some(&at)), "tenants");
    assert_eq!(
        after,
        rest[1..],
        "position still valid, withdrawn one hidden"
    );

    // Losing the tenant mid-listing looks like a tenant that never existed.
    let first = get(port, &path, &owner, None);
    let at_account = next(&first).unwrap();
    let page = || get(port, &path, &owner, Some(&at_account));
    assert_eq!(entries(&page(), "service_accounts").len(), 50);
    let regrant = format!(
        "INSERT INTO grants(principal_id,tenant_id,action,resource)
             SELECT {OWNER},id,'discover','service_accounts' FROM tenants WHERE name='alpha'"
    );
    sql(&dir, "DELETE FROM grants WHERE resource='service_accounts'");
    let missing = get(port, &accounts(&"0".repeat(32)), &owner, Some(&at_account));
    assert_eq!(missing.status, 404);
    assert_eq!(seen(page()), seen(missing));
    sql(&dir, &regrant);
    assert_eq!(page().status, 200);

    // So does losing the right to act: disabled, then replaced by recovery.
    let both = || {
        let tenants = get(port, TENANTS, &owner, Some(&at)).status;
        (tenants, page().status)
    };
    sql(
        &dir,
        "UPDATE principals SET disabled_at=1 WHERE first_owner=1",
    );
    assert_eq!(both(), (403, 403));
    sql(
        &dir,
        "UPDATE principals SET disabled_at=NULL WHERE first_owner=1",
    );
    assert_eq!(both(), (200, 200));
    assert!(observe("recover-owner", &dir));
    assert_eq!(both(), (403, 403));
}

#[test]
fn unavailable_authority_refuses_listings() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, ..) = start_full(&dir, "full");
    let alpha = accounts(&tenant_id(&dir, "alpha"));
    let missing = accounts(&"0".repeat(32));
    let refused = || {
        for path in [TENANTS, &alpha, &missing] {
            let r = get(port, path, &owner, None);
            assert_eq!(r.status, 503);
            assert!(r.head.contains("retry-after: 1"), "{}", r.head);
            assert_eq!(json_value(&r)["outcome"], "unavailable");
        }
    };
    let lock = db(&dir);
    lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
    refused();
    lock.execute_batch("COMMIT").unwrap();
    assert_eq!(get(port, &alpha, &owner, None).status, 200);
    // Grants that cannot be read are not an empty or a missing result.
    lock.execute_batch("ALTER TABLE grants RENAME TO lost")
        .unwrap();
    refused();
    lock.execute_batch("ALTER TABLE lost RENAME TO grants")
        .unwrap();
    assert_eq!(get(port, TENANTS, &owner, None).status, 200);
}

/// Intake waits for the authority while a page is read, so tenants the caller may
/// not see must stay cheap to skip. Without the index this takes many seconds.
#[test]
fn many_hidden_tenants_do_not_hold_up_the_authority() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, ..) = start_full(&dir, "full");
    sql(
        &dir,
        &format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<10000)
             INSERT INTO tenants(name,capture,policy_version,public_id)
                 SELECT 'bulk'||i,0,1,lower(hex(randomblob(16))) FROM n;
             INSERT INTO grants(principal_id,tenant_id,action,resource)
                 SELECT {OWNER},t.id,a.action,'credentials' FROM tenants t,
                     (SELECT 'issue' AS action UNION ALL SELECT 'revoke') a
                 WHERE t.name LIKE 'bulk%';"
        ),
    );
    let start = std::time::Instant::now();
    let r = get(port, TENANTS, &owner, None);
    let took = start.elapsed();
    assert_eq!(names(&r, "tenants"), ["alpha"]);
    assert!(took < std::time::Duration::from_secs(1), "{took:?}");
}

/// Put `grants` back from format 5 as format 2 had it: no discovery or policy grants, nor room
/// for them.
const TO_FORMAT_2: &str = "
    DROP INDEX principals_page;
    DROP TABLE grant_audit;
    CREATE TABLE old (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        principal_id INTEGER NOT NULL REFERENCES principals(id),
        tenant_id INTEGER REFERENCES tenants(id),
        action TEXT NOT NULL,
        resource TEXT NOT NULL,
        CHECK(action||':'||resource IN ('ingest:logs','ingest:spans','read:status',
            'create:tenants','issue:credentials','revoke:credentials')),
        CHECK((tenant_id IS NULL) = (resource='tenants'))
    );
    INSERT INTO old SELECT * FROM grants WHERE action NOT IN ('discover','change');
    DROP TABLE grants;
    ALTER TABLE old RENAME TO grants;
    CREATE UNIQUE INDEX grants_binding
        ON grants(principal_id, COALESCE(tenant_id,0), action, resource);
    CREATE TRIGGER policy_grant_new AFTER INSERT ON grants WHEN NEW.tenant_id IS NOT NULL
        BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=NEW.tenant_id; END;
    CREATE TRIGGER policy_grant_gone AFTER DELETE ON grants WHEN OLD.tenant_id IS NOT NULL
        BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=OLD.tenant_id; END;
    CREATE TRIGGER grants_immutable BEFORE UPDATE ON grants
        BEGIN SELECT RAISE(ABORT,'grants are added or removed, not changed'); END;
    PRAGMA user_version=2;";

#[test]
fn upgrade_adds_discovery_only_where_management_remains() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, child, owner, cred, _) = start_full(&dir, "full");
    let mut ids = vec![tenant_id(&dir, "alpha")];
    for tenant in ["bravo", "charlie", "delta"] {
        ids.push(create(port, &owner, tenant));
        issue(port, &owner, tenant, "api");
    }
    crash(child);
    // Format 2, where parts of the owner's management were withdrawn.
    let on = |name: &str| format!("tenant_id=(SELECT id FROM tenants WHERE name='{name}')");
    sql(
        &dir,
        &format!(
            "{TO_FORMAT_10}{TO_FORMAT_9}{TO_FORMAT_8}{TO_FORMAT_7}{TO_FORMAT_5}{TO_FORMAT_2}
             DELETE FROM grants WHERE action='issue' AND {};
             DELETE FROM grants WHERE action='revoke' AND {};
             DELETE FROM grants WHERE resource='credentials' AND {};",
            on("bravo"),
            on("charlie"),
            on("delta")
        ),
    );
    let kept = "SELECT id||' '||principal_id||' '||COALESCE(tenant_id,'-')||' '||action||' '
        ||resource FROM grants WHERE action<>'discover' ORDER BY id";
    let revisions = "SELECT name||' '||policy_version FROM tenants ORDER BY name";
    let identities = "SELECT public_id FROM tenants UNION SELECT public_id FROM principals";
    let before = [kept, identities].map(|q| column(&dir, q));
    let old_revisions = column(&dir, revisions);

    // Not while a server that may be older is running.
    let lock = std::fs::File::open(dir.join("server.lock")).unwrap();
    lock.try_lock().unwrap();
    for op in ["init", "recover-owner"] {
        assert!(!observe(op, &dir));
    }
    drop(lock);
    let version = |dir: &Path| {
        let version = db(dir).query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0));
        version.unwrap()
    };
    assert_eq!(version(&dir), 2);

    let (port, child) = serve_any_port(&dir);
    assert_eq!(version(&dir), 11);
    assert_eq!([kept, identities].map(|q| column(&dir, q)), before);
    let number = |line: &String| line.split(' ').nth(1).unwrap().parse::<i64>().unwrap();
    for (old, new) in old_revisions.iter().zip(column(&dir, revisions)) {
        // Revisions advance with the new grants and never restart.
        let changed = !old.starts_with("delta");
        assert_eq!(number(&new) > number(old), changed, "{old} {new}");
    }
    let visible = |port: u16, owner: &str| {
        let tenants = names(&get(port, TENANTS, owner, None), "tenants");
        let status = |id: &String| get(port, &accounts(id), owner, None).status;
        (tenants, ids.iter().map(status).collect::<Vec<_>>())
    };
    let expected = |names: &[&str], statuses: [u16; 4]| {
        let names: Vec<_> = names.iter().map(|n| n.to_string()).collect();
        (names, statuses.to_vec())
    };
    let migrated = expected(&["alpha", "bravo", "charlie"], [200, 404, 200, 404]);
    assert_eq!(visible(port, &owner), migrated);
    let logs = logs_request(vec![make_log(1)], vec![]);
    assert_eq!(post_logs(port, &cred, logs).status, 200);

    // Access withdrawn later is not given back by a restart, `init` or recovery.
    let all = format!(
        "DELETE FROM grants WHERE action='discover' AND {}",
        on("alpha")
    );
    sql(&dir, &all);
    crash(child);
    assert!(observe("init", &dir) && observe("recover-owner", &dir));
    let (port, _child) = serve_any_port(&dir);
    let ticket = std::fs::read_to_string(dir.join("bootstrap.token")).unwrap();
    let r = post_json(port, "/api/v1/bootstrap", "", ticket.trim());
    let owner = text(&json_value(&r), "token");
    let withdrawn = expected(&["bravo", "charlie"], [404, 404, 200, 404]);
    assert_eq!(visible(port, &owner), withdrawn);
}
