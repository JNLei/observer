//! Agent identities (M3, ADR-026): durable and per tenant, but inert. No route
//! creates one, so the tests call the internal function, and states nothing can
//! reach are written to the authority database.

mod common;

use common::*;
use observer_observe::{Authority, Error};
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

/// Every row of every table, columns by name. SQLite's own `sqlite_sequence` is one
/// of them: it holds the highest key each table ever gave.
fn rows(dir: &Path) -> Vec<String> {
    let conn = db(dir);
    let mut all = Vec::new();
    for table in column(
        dir,
        "SELECT name FROM sqlite_master WHERE type='table' ORDER BY 1",
    ) {
        let columns = format!("SELECT name FROM pragma_table_info('{table}') ORDER BY name");
        let columns = column(dir, &columns);
        let quoted: Vec<_> = columns.iter().map(|c| format!("quote({c})")).collect();
        let query = format!("SELECT {} FROM {table}", quoted.join("||' '||"));
        let mut stmt = conn.prepare(&query).unwrap();
        let found = stmt.query_map([], |r| r.get::<_, String>(0)).unwrap();
        all.extend(found.map(|row| format!("{table} {columns:?} {}", row.unwrap())));
    }
    all.sort();
    all
}

/// Definitions of everything but `principals` and its own indexes, on one line each.
fn other_schema(dir: &Path) -> Vec<String> {
    let found = column(
        dir,
        "SELECT type||' '||name||' '||COALESCE(sql,'') FROM sqlite_master
         WHERE NOT (tbl_name='principals' AND type IN ('table','index')) ORDER BY 1",
    );
    let words = |s: &String| s.split_whitespace().collect::<Vec<_>>().join(" ");
    found.iter().map(words).collect()
}

fn version(dir: &Path) -> String {
    column(dir, "SELECT ''||user_version FROM pragma_user_version").remove(0)
}

fn tenant_id(dir: &Path, name: &str) -> String {
    let query = format!("SELECT public_id FROM tenants WHERE name='{name}'");
    column(dir, &query).remove(0)
}

fn get(port: u16, path: &str, token: &str) -> Response {
    request(port, "GET", path, b"", &[("authorization", bearer(token))])
}

fn seen(r: Response) -> (u16, Vec<u8>) {
    (r.status, r.body)
}

fn issue(port: u16, owner: &str, tenant: &str, service: &str) -> Response {
    let body = format!(r#"{{"service":"{service}","permissions":["ingest_logs"]}}"#);
    let path = format!("/api/v1/tenants/{tenant}/credentials");
    post_json(port, &path, &body, owner)
}

fn field(r: &Response, key: &str) -> String {
    assert!(r.status < 300, "{}", String::from_utf8_lossy(&r.body));
    json_value(r)[key].as_str().unwrap().to_string()
}

/// Reply statuses of the three things a credential can do.
fn uses(port: u16, token: &str) -> [u16; 3] {
    [
        post_logs(port, token, logs_request(vec![make_log(1)], vec![])).status,
        post_spans(port, token, traces_request(vec![make_span(1)], vec![])).status,
        get(port, "/v1/status", token).status,
    ]
}

fn crash(mut child: ChildGuard) {
    child.kill();
    child.wait();
}

fn observe(op: &str, dir: &Path) -> bool {
    std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"))
        .arg(op)
        .arg(dir)
        .output()
        .unwrap()
        .status
        .success()
}

#[test]
fn an_agent_is_durable_and_belongs_to_one_tenant() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, child, owner, ..) = start_full(&dir, "full");
    let bravo = post_json(port, "/api/v1/tenants", r#"{"tenant":"bravo"}"#, &owner);
    let (alpha, bravo) = (tenant_id(&dir, "alpha"), field(&bravo, "id"));
    let authority = Authority::open(&dir, false).unwrap();
    let revision = |tenant: &str| -> i64 {
        let query = format!("SELECT ''||policy_version FROM tenants WHERE public_id='{tenant}'");
        column(&dir, &query)[0].parse().unwrap()
    };

    let before = (revision(&alpha), revision(&bravo));
    let agent = authority.create_agent(&alpha, "triage").unwrap();
    assert!(agent.id.len() == 32 && agent.id.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!((agent.name.as_str(), agent.disabled), ("triage", false));
    // Its own tenant's revision advances, alone.
    assert_eq!(
        (revision(&alpha), revision(&bravo)),
        (before.0 + 1, before.1)
    );

    // The same label is another agent elsewhere, and neither is seen from outside.
    let other = authority.create_agent(&bravo, "triage").unwrap();
    assert_ne!(other.id, agent.id);
    assert_eq!(authority.agent(&alpha, &agent.id), Ok(agent.clone()));
    assert_eq!(authority.agent(&bravo, &other.id), Ok(other.clone()));

    // Refused requests change nothing, and repeating a creation is one.
    let before = rows(&dir);
    let nothing = "0".repeat(32);
    let service = "SELECT public_id FROM principals WHERE kind='service_account'";
    let service = column(&dir, service).remove(0);
    let human = "SELECT public_id FROM principals WHERE kind='human'";
    let human = column(&dir, human).remove(0);
    for (tenant, id) in [
        (&alpha, &other.id),
        (&bravo, &agent.id),
        (&nothing, &agent.id),
        (&alpha, &nothing),
        (&alpha, &service),
        (&alpha, &human),
        (&"alpha".to_string(), &agent.id),
        (&alpha, &"triage".to_string()),
    ] {
        assert_eq!(authority.agent(tenant, id), Err(Error::Missing));
    }
    let create = |tenant: &str, name: &str| authority.create_agent(tenant, name).unwrap_err();
    assert_eq!(create(&alpha, "triage"), Error::Conflict);
    assert_eq!(create(&nothing, "triage"), Error::Missing);
    assert_eq!(create("alpha", "new"), Error::Missing);
    for name in ["", "Triage", "1st", "a b"] {
        assert_eq!(create(&alpha, name), Error::Invalid);
    }
    assert_eq!(rows(&dir), before);

    // Neither a restart, `init` nor owner recovery changes an agent.
    drop(authority);
    crash(child);
    assert!(observe("init", &dir) && observe("recover-owner", &dir));
    let (port, _child) = serve_any_port(&dir);
    let ticket = std::fs::read_to_string(dir.join("bootstrap.token")).unwrap();
    let r = post_json(port, "/api/v1/bootstrap", "", ticket.trim());
    assert_eq!(r.status, 201);
    let authority = Authority::open(&dir, false).unwrap();
    assert_eq!(authority.agent(&alpha, &agent.id), Ok(agent.clone()));
    assert_eq!(create_again(&authority, &alpha), Error::Conflict);

    // Disabled is a state of the same agent, and its label stays taken.
    let disable = "UPDATE principals SET disabled_at=1 WHERE public_id=";
    sql(&dir, &format!("{disable}'{}'", agent.id));
    assert!(authority.agent(&alpha, &agent.id).unwrap().disabled);
    assert!(!authority.agent(&bravo, &other.id).unwrap().disabled);
    assert_eq!(create_again(&authority, &alpha), Error::Conflict);
}

fn create_again(authority: &Authority, tenant: &str) -> Error {
    authority.create_agent(tenant, "triage").unwrap_err()
}

/// Agents and service accounts may share a label. No existing route takes one for
/// the other, whichever came first.
#[test]
fn existing_routes_do_not_take_an_agent_for_a_service_account() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, cred, _) = start_full(&dir, "full");
    let alpha = tenant_id(&dir, "alpha");
    let authority = Authority::open(&dir, false).unwrap();
    // `svc` exists as a service account; the other two are agents first.
    let agents = ["svc", "issued", "created"].map(|n| authority.create_agent(&alpha, n).unwrap());
    let accounts = format!("/api/v1/tenant-ids/{alpha}/service-accounts");
    let listed = || -> Vec<_> {
        let r = json_value(&get(port, &accounts, &owner));
        let entries = r["service_accounts"].as_array().unwrap().clone();
        let mut entries: Vec<_> = entries
            .iter()
            .map(|a| (a["name"].to_string(), a["id"].as_str().unwrap().to_string()))
            .collect();
        entries.sort();
        entries
    };
    assert_eq!(listed().len(), 1, "agents are not listed");

    // A new label is new, although an agent has it: first issue still grants.
    let issued = issue(port, &owner, "alpha", "issued");
    let token = field(&issued, "token");
    assert_eq!(uses(port, &token), [200, 403, 200]);
    let created = post_json(port, &accounts, r#"{"name":"created"}"#, &owner);
    let ids = [field(&issued, "principal"), field(&created, "id")];
    assert_eq!(issue(port, &owner, "alpha", "svc").status, 201);
    let all = listed();
    let names: Vec<_> = all.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, [r#""created""#, r#""issued""#, r#""svc""#]);
    assert_eq!([&all[1].1, &all[0].1], [&ids[0], &ids[1]]);
    for agent in &agents {
        assert!(!all.iter().any(|(_, id)| *id == agent.id));
        assert_eq!(authority.agent(&alpha, &agent.id), Ok(agent.clone()));
    }

    // Its grants can be neither read nor changed: it looks like nothing at all.
    let revision = json_value(&get(port, &accounts, &owner))["policy_revision"].clone();
    let change = format!(r#"{{"expected_revision":{revision},"add":["ingest_logs"]}}"#);
    let before = rows(&dir);
    let nothing = format!("{accounts}/{}/grants", "0".repeat(32));
    for agent in &agents {
        let grants = format!("{accounts}/{}/grants", agent.id);
        let missing = seen(get(port, &nothing, &owner));
        assert_eq!(missing.0, 404);
        assert_eq!(seen(get(port, &grants, &owner)), missing);
        assert_eq!(seen(post_json(port, &grants, &change, &owner)), missing);
    }
    assert_eq!(rows(&dir), before);

    // Disabling an agent does not affect the service account of the same name, nor
    // the reverse.
    let disable = |kind: &str| {
        let which = format!("kind='{kind}' AND name='svc'");
        sql(
            &dir,
            &format!("UPDATE principals SET disabled_at=1 WHERE {which}"),
        );
    };
    disable("agent");
    assert_eq!(uses(port, &cred), [200, 200, 200]);
    assert_eq!(issue(port, &owner, "alpha", "svc").status, 201);
    disable("service_account");
    assert_eq!(uses(port, &cred), [401, 401, 401]);
    assert_eq!(issue(port, &owner, "alpha", "svc").status, 409);
    assert!(!authority.agent(&alpha, &agents[1].id).unwrap().disabled);
}

/// Even with rows that no code writes, an agent cannot act: not through grants of
/// its own, and not through a credential bound to it.
#[test]
fn an_agent_cannot_act_through_credentials_or_grants() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, child, owner, cred, cred_id) = start_full(&dir, "full");
    let alpha = tenant_id(&dir, "alpha");
    assert_eq!(uses(port, &cred), [200, 200, 200]);
    let agent = {
        let authority = Authority::open(&dir, false).unwrap();
        authority.create_agent(&alpha, "svc").unwrap().id
    };
    let bind = |kind: &str| {
        let which = format!("SELECT id FROM principals WHERE kind='{kind}' AND name='svc'");
        sql(
            &dir,
            &format!("UPDATE credentials SET principal_id=({which})"),
        );
    };
    sql(
        &dir,
        &format!(
            "INSERT INTO grants(principal_id,tenant_id,action,resource)
             SELECT p.id,g.tenant_id,g.action,g.resource
             FROM grants g JOIN principals p ON p.public_id='{agent}'
             WHERE g.tenant_id IS NOT NULL
             GROUP BY g.tenant_id,g.action,g.resource"
        ),
    );
    assert_eq!(uses(port, &cred), [200, 200, 200], "others are unaffected");
    bind("agent");
    assert_eq!(uses(port, &cred), [401, 401, 401]);
    let tenants = "/api/v1/tenants";
    assert_eq!(get(port, tenants, &cred).status, 403);
    let rotate = format!("/api/v1/tenant-ids/{alpha}/credentials/{cred_id}/rotate");
    assert_eq!(post_json(port, &rotate, "", &owner).status, 409);
    bind("service_account");
    assert_eq!(uses(port, &cred), [200, 200, 200]);

    // After a restart too.
    bind("agent");
    crash(child);
    let (port, _child) = serve_any_port(&dir);
    assert_eq!(uses(port, &cred), [401, 401, 401]);
}

/// The upgrade changes the `principals` definition and not one row, here with a
/// withdrawn grant, a disabled account, a revoked credential and audit records.
#[test]
fn upgrading_keeps_every_row_and_rule() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, child, owner, cred, _) = start_full(&dir, "full");
    let r = post_json(port, "/api/v1/tenants", r#"{"tenant":"bravo"}"#, &owner);
    assert_eq!(r.status, 201);
    let gone = issue(port, &owner, "bravo", "svc");
    let revoke = format!("/api/v1/tenants/bravo/credentials/{}", field(&gone, "id"));
    assert_eq!(delete_json(port, &revoke, &owner).status, 204);
    let off = field(&issue(port, &owner, "bravo", "off"), "token");
    let svc = "SELECT p.public_id FROM principals p JOIN tenants t ON t.id=p.tenant_id
        WHERE t.name='alpha' AND p.name='svc'";
    let alpha = tenant_id(&dir, "alpha");
    let account = column(&dir, svc).remove(0);
    let grants = format!("/api/v1/tenant-ids/{alpha}/service-accounts/{account}/grants");
    let revision = json_value(&get(port, &grants, &owner))["policy_revision"].clone();
    let change = format!(r#"{{"expected_revision":{revision},"remove":["ingest_spans"]}}"#);
    assert_eq!(post_json(port, &grants, &change, &owner).status, 200);
    sql(&dir, "UPDATE principals SET disabled_at=7 WHERE name='off'");
    assert_eq!(uses(port, &cred), [200, 403, 200]);
    crash(child);
    // The highest key belongs to a principal that is gone.
    sql(
        &dir,
        "INSERT INTO principals(id,public_id,kind,tenant_id,name)
             VALUES(1000,'gone','service_account',1,'gone');
         DELETE FROM principals WHERE id=1000;",
    );
    let schema = other_schema(&dir);
    sql(&dir, TO_FORMAT_5);
    assert_eq!(version(&dir), "5");
    let highest = "SELECT ''||seq FROM sqlite_sequence WHERE name='principals'";
    assert_eq!(column(&dir, highest), ["1000"]);
    assert_eq!(other_schema(&dir), schema);
    let before = rows(&dir);

    // Not beside a server that may be older, and not if a row could be lost.
    let lock = std::fs::File::open(dir.join("server.lock")).unwrap();
    lock.try_lock().unwrap();
    assert!(!observe("init", &dir) && !observe("recover-owner", &dir));
    drop(lock);
    sql(&dir, "CREATE TABLE principals_old(id)");
    assert!(!observe("init", &dir) && !observe("serve", &dir));
    sql(&dir, "DROP TABLE principals_old");
    assert_eq!(version(&dir), "5");
    assert_eq!(rows(&dir), before);
    // Nor in part: here the last step fails, after the table was replaced.
    let trigger = column(
        &dir,
        "SELECT sql FROM sqlite_master WHERE name='policy_principal'",
    );
    sql(
        &dir,
        "DROP TRIGGER policy_principal;
         CREATE TRIGGER policy_principal AFTER DELETE ON meta BEGIN SELECT 1; END;",
    );
    let everything = "SELECT name||COALESCE(sql,'') FROM sqlite_master ORDER BY 1";
    let definitions = column(&dir, everything);
    assert!(!observe("init", &dir) && !observe("serve", &dir));
    assert_eq!(version(&dir), "5");
    assert_eq!(rows(&dir), before);
    assert_eq!(column(&dir, everything), definitions);
    sql(
        &dir,
        &format!("DROP TRIGGER policy_principal; {}", trigger[0]),
    );

    for _ in 0..2 {
        assert!(observe("init", &dir));
        assert_eq!(version(&dir), "6");
        assert_eq!(rows(&dir), before);
        assert_eq!(other_schema(&dir), schema);
    }
    let broken = "SELECT \"table\" FROM pragma_foreign_key_check";
    assert_eq!(column(&dir, broken), Vec::<String>::new());
    let integrity = "SELECT integrity_check FROM pragma_integrity_check";
    assert_eq!(column(&dir, integrity), ["ok"]);

    // Every reference still holds and every rule still applies.
    let conn = db(&dir);
    conn.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    for refused in [
        "DELETE FROM principals WHERE name='svc'",
        "UPDATE credentials SET principal_id=999",
        "UPDATE grant_audit SET at_ns=0",
        "DELETE FROM grant_audit",
        "UPDATE grants SET action='read'",
        "UPDATE tenants SET policy_version=policy_version-1",
        "INSERT INTO principals(public_id,kind,name) VALUES('a','agent','none')",
        "INSERT INTO principals(public_id,kind,tenant_id,name) VALUES('b','robot',1,'x')",
        "INSERT INTO principals(public_id,kind,name,first_owner) VALUES('c','human','x',1)",
        "INSERT INTO principals(public_id,kind,tenant_id,name,first_owner)
             VALUES('d','agent',1,'x',1)",
        "INSERT INTO principals(public_id,kind,tenant_id,name)
             SELECT 'e',kind,tenant_id,name FROM principals WHERE name='off'",
    ] {
        assert!(conn.execute(refused, []).is_err(), "{refused}");
    }
    drop(conn);
    assert_eq!(rows(&dir), before);

    let (port, _child) = serve_any_port(&dir);
    assert_eq!(uses(port, &cred), [200, 403, 200], "still withdrawn");
    assert_eq!(uses(port, &off), [401, 401, 401], "still disabled");
    assert_eq!(uses(port, &field(&gone, "token")), [401, 401, 401]);
    let kept = json_value(&get(port, &grants, &owner));
    assert_eq!(kept["grants"].as_array().unwrap().len(), 2);
    let authority = Authority::open(&dir, false).unwrap();
    let agent = authority.create_agent(&alpha, "svc").unwrap();
    let key = format!(
        "SELECT ''||id FROM principals WHERE public_id='{}'",
        agent.id
    );
    assert_eq!(column(&dir, &key), ["1001"], "no key is given twice");
}

/// The upgrade looks up what refers to each principal, so without an index for that
/// it would take time in proportion to the square of their number.
#[test]
fn upgrading_many_principals_takes_no_quadratic_time() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (_, child, ..) = start_full(&dir, "full");
    crash(child);
    sql(&dir, TO_FORMAT_5);
    sql(
        &dir,
        "BEGIN;
         CREATE TABLE n AS WITH RECURSIVE n(i) AS
             (SELECT 1000 UNION ALL SELECT i+1 FROM n WHERE i<20999) SELECT i FROM n;
         INSERT INTO principals(id,public_id,kind,tenant_id,name)
             SELECT i,'p'||i,'service_account',1,'s'||i FROM n;
         INSERT INTO credentials(public_id,digest,tenant_id,service,ingest_logs,ingest_spans,
                 policy_version,principal_id)
             SELECT 'c'||i,'d'||i,1,'s'||i,1,0,1,i FROM n;
         INSERT INTO grants(principal_id,tenant_id,action,resource)
             SELECT i,1,'ingest','logs' FROM n;
         INSERT INTO grant_audit(at_ns,source,actor_id,tenant_id,principal_id,change,action,
                 resource,policy_revision)
             SELECT 1,'issue_credential',i,1,i,'add','ingest','logs',1 FROM n;
         DROP TABLE n;
         COMMIT;",
    );
    let (before, schema) = (rows(&dir), other_schema(&dir));
    let start = std::time::Instant::now();
    assert!(observe("init", &dir));
    let took = start.elapsed();
    eprintln!("upgraded 20000 principals in {took:?}");
    assert_eq!(version(&dir), "6");
    assert!(rows(&dir) == before, "a row changed");
    assert_eq!(other_schema(&dir), schema, "nothing temporary is left");
    assert!(took < std::time::Duration::from_secs(5), "{took:?}");
}
