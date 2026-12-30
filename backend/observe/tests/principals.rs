//! Durable tenant and principal identities (M3, ADR-026), driven through the
//! `init` / `serve` / `recover-owner` subcommands and the HTTP API. The
//! database is opened directly to read identities, to build an authority in the
//! P1 format, and to damage one on purpose.

mod common;

use common::*;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::time::Duration;

/// The authority schema exactly as P1 and M3 slice 1 created it (format 0).
const P1_SCHEMA: &str = r#"
CREATE TABLE meta (
    slot INTEGER PRIMARY KEY CHECK(slot=1),
    ticket BLOB,
    owner BLOB
);
CREATE TABLE tenants (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    capture INTEGER NOT NULL CHECK(capture IN (0,1)),
    policy_version INTEGER NOT NULL
);
CREATE TABLE credentials (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    public_id TEXT NOT NULL UNIQUE,
    digest BLOB NOT NULL UNIQUE,
    tenant_id INTEGER NOT NULL REFERENCES tenants(id),
    service TEXT NOT NULL,
    ingest_logs INTEGER NOT NULL CHECK(ingest_logs IN (0,1)),
    ingest_spans INTEGER NOT NULL CHECK(ingest_spans IN (0,1)),
    revoked_at INTEGER,
    policy_version INTEGER NOT NULL
);
"#;

/// What the first M3 format added to it.
const FORMAT_1: &str = r#"
CREATE TABLE principals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    public_id TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK(kind IN ('human','service_account')),
    tenant_id INTEGER REFERENCES tenants(id),
    name TEXT NOT NULL,
    first_owner INTEGER NOT NULL DEFAULT 0 CHECK(first_owner IN (0,1)),
    CHECK((kind='human') = (tenant_id IS NULL)),
    CHECK(first_owner=0 OR kind='human'),
    UNIQUE(tenant_id, name)
);
CREATE UNIQUE INDEX principals_first_owner ON principals(first_owner) WHERE first_owner=1;
ALTER TABLE tenants ADD COLUMN public_id TEXT;
CREATE UNIQUE INDEX tenants_public_id ON tenants(public_id);
ALTER TABLE credentials ADD COLUMN principal_id INTEGER REFERENCES principals(id);
PRAGMA user_version=1;
"#;

fn observe(op: &str, dir: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_observer-observe"))
        .arg(op)
        .arg(dir)
        .output()
        .unwrap()
}

fn ok(op: &str, dir: &Path) {
    let out = observe(op, dir);
    assert!(out.status.success(), "{op}: {out:?}");
}

fn refused(op: &str, dir: &Path) {
    let out = observe(op, dir);
    assert_eq!(out.status.code(), Some(1), "{op} must be refused: {out:?}");
}

fn crash(mut child: ChildGuard) {
    child.kill();
    child.wait();
}

fn db(dir: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap()
}

/// Rewrite the authority in the P1 format, keeping keys, digests and state.
fn downgrade_to_p1(dir: &Path) {
    let (path, new) = (dir.join("authority.sqlite"), dir.join("new.sqlite"));
    std::fs::rename(&path, &new).unwrap();
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(P1_SCHEMA).unwrap();
    conn.execute("ATTACH ?1 AS new", [new.to_str().unwrap()])
        .unwrap();
    conn.execute_batch(
        "INSERT INTO meta SELECT slot,ticket,owner_digest FROM new.meta;
         INSERT INTO tenants SELECT id,name,capture,policy_version FROM new.tenants;
         INSERT INTO credentials SELECT id,public_id,digest,tenant_id,service,ingest_logs,
             ingest_spans,revoked_ns,policy_version FROM new.credentials;
         DETACH new;",
    )
    .unwrap();
    drop(conn);
    std::fs::remove_file(new).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
}

fn format(dir: &Path) -> i64 {
    db(dir)
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap()
}

/// Every durable identity as sorted text lines: tenants, principals, bindings.
fn identities(dir: &Path) -> Vec<String> {
    let conn = db(dir);
    let mut stmt = conn
        .prepare(
            "SELECT 'tenant '||id||' '||name||' '||public_id FROM tenants
             UNION ALL SELECT 'principal '||id||' '||kind||' '||COALESCE(tenant_id,'-')||' '
                 ||name||' '||first_owner||' '||public_id FROM principals
             UNION ALL SELECT 'credential '||id||' '||principal_id FROM credentials
             ORDER BY 1",
        )
        .unwrap();
    let rows = stmt.query_map([], |r| r.get(0)).unwrap();
    rows.map(Result::unwrap).collect()
}

fn ticket(dir: &Path) -> String {
    let raw = std::fs::read_to_string(dir.join("bootstrap.token")).unwrap();
    raw.trim().to_string()
}

fn field(r: &Response, name: &str) -> String {
    assert_eq!(r.status, 201, "{}", String::from_utf8_lossy(&r.body));
    json_value(r)[name].as_str().unwrap().to_string()
}

/// An opaque public id: 32 hex digits, so it reveals neither name nor key.
fn opaque(r: &Response, name: &str) -> String {
    let id = field(r, name);
    assert!(id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()));
    id
}

fn bootstrap(port: u16, token: &str) -> Response {
    post_json(port, "/api/v1/bootstrap", "", token)
}

fn create(port: u16, owner: &str, tenant: &str) -> Response {
    let body = format!(r#"{{"tenant":"{tenant}","capture":"full"}}"#);
    post_json(port, "/api/v1/tenants", &body, owner)
}

fn issue(port: u16, owner: &str, tenant: &str, service: &str) -> Response {
    let body = format!(r#"{{"service":"{service}","permissions":["ingest_logs","ingest_spans"]}}"#);
    let path = format!("/api/v1/tenants/{tenant}/credentials");
    post_json(port, &path, &body, owner)
}

fn ingest(port: u16, token: &str) -> u16 {
    post_logs(port, token, logs_request(vec![make_log(1)], vec![])).status
}

/// `(tenant key, committed logs)` from the credential's own status.
fn status(port: u16, token: &str) -> (u64, u64) {
    let auth = [("authorization", bearer(token))];
    let r = request(port, "GET", "/v1/status", b"", &auth);
    assert_eq!(r.status, 200);
    let v = json_value(&r);
    let committed = &v["signals"]["logs"]["committed"];
    (v["tenant"].as_u64().unwrap(), committed.as_u64().unwrap())
}

#[test]
fn fresh_identities_are_opaque_tenant_scoped_and_stable() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    ok("init", &dir);
    let (port, child) = serve_any_port(&dir);
    let reply = bootstrap(port, &ticket(&dir));
    assert_eq!(field(&reply, "id"), "owner", "P1 reply field kept");
    let (owner, human) = (field(&reply, "token"), opaque(&reply, "principal"));

    let (a, b) = (create(port, &owner, "alpha"), create(port, &owner, "bravo"));
    assert_ne!(opaque(&a, "id"), opaque(&b, "id"));
    assert_eq!(field(&a, "outcome"), "created", "P1 reply field kept");
    assert_eq!(create(port, &owner, "alpha").status, 409);

    // One service account per tenant and service; the same label in another
    // tenant is another principal.
    let creds = [
        issue(port, &owner, "alpha", "api"),
        issue(port, &owner, "alpha", "api"),
        issue(port, &owner, "alpha", "worker"),
        issue(port, &owner, "bravo", "api"),
    ];
    let who: Vec<_> = creds.iter().map(|r| opaque(r, "principal")).collect();
    assert_eq!(who[0], who[1]);
    let mut distinct = vec![&human, &who[0], &who[2], &who[3]];
    distinct.sort();
    distinct.dedup();
    assert_eq!(distinct.len(), 4);
    assert_eq!(issue(port, &owner, "missing", "api").status, 404);

    // Same label, separate data and separate credential management.
    let (alpha, bravo) = (field(&creds[0], "token"), field(&creds[3], "token"));
    assert_eq!(ingest(port, &alpha), 200);
    let (ta, tb) = (status(port, &alpha), status(port, &bravo));
    assert_ne!(ta.0, tb.0);
    assert_eq!((ta.1, tb.1), (1, 0));
    let cross = format!(
        "/api/v1/tenants/alpha/credentials/{}",
        field(&creds[3], "id")
    );
    assert_eq!(delete_json(port, &cross, &owner).status, 404);
    assert_eq!(ingest(port, &bravo), 200, "bravo's credential untouched");
    // A service account has no owner rights.
    assert_eq!(create(port, &alpha, "charlie").status, 403);

    // Restart, repeated init and owner recovery change no identity.
    let before = identities(&dir);
    assert_eq!(before.len(), 2 + 4 + 4);
    crash(child);
    ok("init", &dir);
    ok("recover-owner", &dir);
    let (port, _child) = serve_any_port(&dir);
    let reply = bootstrap(port, &ticket(&dir));
    assert_ne!(field(&reply, "token"), owner);
    assert_eq!(field(&reply, "principal"), human, "same owner principal");
    assert_eq!(identities(&dir), before);
}

#[test]
fn p1_authority_upgrades_on_serve_and_keeps_its_log_scoping() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    ok("init", &dir);
    let (port, child) = serve_any_port(&dir);
    let owner = field(&bootstrap(port, &ticket(&dir)), "token");
    // Tenant and credential keys deliberately differ.
    create(port, &owner, "alpha");
    create(port, &owner, "bravo");
    let creds: Vec<_> = [
        ("bravo", "api"),
        ("alpha", "api"),
        ("alpha", "api"),
        ("alpha", "old"),
    ]
    .map(|(t, s)| issue(port, &owner, t, s))
    .into();
    let tokens: Vec<_> = creds.iter().map(|r| field(r, "token")).collect();
    for token in [&tokens[0], &tokens[1], &tokens[2], &tokens[3]] {
        assert_eq!(ingest(port, token), 200);
    }
    let revoke = format!(
        "/api/v1/tenants/alpha/credentials/{}",
        field(&creds[3], "id")
    );
    assert_eq!(delete_json(port, &revoke, &owner).status, 204);
    let before = (status(port, &tokens[0]), status(port, &tokens[1]));
    assert_eq!((before.0 .1, before.1 .1), (1, 3));
    crash(child);
    downgrade_to_p1(&dir);
    assert_eq!(format(&dir), 0);

    // No `init` in between: restarting the server is enough.
    let (port, child) = serve_any_port(&dir);
    assert_eq!(format(&dir), 11);
    assert_eq!(status(port, &tokens[0]), before.0, "bravo keeps its batch");
    assert_eq!(
        status(port, &tokens[1]),
        before.1,
        "alpha keeps its batches"
    );
    assert_eq!(ingest(port, &tokens[2]), 200);
    assert_eq!(status(port, &tokens[1]), (before.1 .0, 4));
    assert_eq!(ingest(port, &tokens[3]), 401, "still revoked");
    // 2 tenants; owner + bravo/api + alpha/api + alpha/old; 4 credentials.
    let migrated = identities(&dir);
    assert_eq!(migrated.len(), 2 + 4 + 4, "{migrated:?}");

    // The P1 owner token still works and new credentials join the migrated
    // service account rather than duplicating it.
    let again = opaque(&issue(port, &owner, "alpha", "api"), "principal");
    let line = |t: &str| format!("service_account {t} api 0 {again}");
    let alpha = before.1 .0.to_string();
    assert!(migrated.iter().any(|l| l.ends_with(&line(&alpha))));

    crash(child);
    let before = identities(&dir);
    ok("init", &dir);
    let (_port, _child) = serve_any_port(&dir);
    assert_eq!(identities(&dir), before, "upgrading again changes nothing");
}

#[test]
fn p1_authority_can_be_recovered_after_the_upgrade() {
    // A ticket issued by P1 but not used yet has no time of issue, so it ends.
    let root = TempDir::new();
    let dir = root.0.join("unused");
    ok("init", &dir);
    downgrade_to_p1(&dir);
    let published = ticket(&dir);
    ok("init", &dir);
    assert_eq!(ticket(&dir), published);
    assert_eq!(identities(&dir), Vec::<String>::new(), "no owner yet");
    let (port, _child) = serve_any_port(&dir);
    assert_eq!(bootstrap(port, &published).status, 401);
    ok("recover-owner", &dir);
    let published = ticket(&dir);
    let reply = bootstrap(port, &published);
    opaque(&reply, "principal");
    assert_eq!(create(port, &field(&reply, "token"), "alpha").status, 201);
    assert_eq!(bootstrap(port, &published).status, 401);

    // Recovery straight on a P1 authority: the owner it withdraws still gets
    // the principal that the new token then acts for.
    let dir = root.0.join("owned");
    let (_, child, old, cred, _) = start_full(&dir, "full");
    crash(child);
    downgrade_to_p1(&dir);
    ok("recover-owner", &dir);
    let owner = |ids: &[String]| ids.iter().find(|l| l.contains(" human ")).cloned();
    let human = owner(&identities(&dir)).expect("owner principal");
    let (port, _child) = serve_any_port(&dir);
    assert_eq!(create(port, &old, "bravo").status, 403);
    let reply = bootstrap(port, &ticket(&dir));
    assert!(human.ends_with(&opaque(&reply, "principal")));
    assert_eq!(ingest(port, &cred), 200);
}

#[test]
fn interrupted_and_concurrent_upgrades_converge() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (_, child, _, cred, _) = start_full(&dir, "full");
    crash(child);
    downgrade_to_p1(&dir);
    let p1 = std::fs::read(dir.join("authority.sqlite")).unwrap();

    let (mut old, mut new) = (0, 0);
    for i in 0..20u64 {
        std::fs::write(dir.join("authority.sqlite"), &p1).unwrap();
        let mut child = ChildGuard(
            Command::new(env!("CARGO_BIN_EXE_observer-observe"))
                .arg("init")
                .arg(&dir)
                .spawn()
                .unwrap(),
        );
        std::thread::sleep(Duration::from_micros(1500 + i * 500));
        child.kill();
        child.wait();
        // All or nothing (opening rolls back an interrupted transaction).
        let conn = db(&dir);
        let count = |sql: &str| conn.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap();
        let tables = count("SELECT count(*) FROM sqlite_master WHERE name='principals'");
        assert_eq!(count("PRAGMA user_version"), 11 * tables);
        if tables == 0 {
            old += 1;
        } else {
            new += 1;
            assert_eq!(count("SELECT count(*) FROM principals"), 2);
        }
    }
    eprintln!("killed before the upgrade committed: {old}, after: {new}");

    std::fs::write(dir.join("authority.sqlite"), &p1).unwrap();
    let children: Vec<_> = (0..8)
        .map(|_| {
            Command::new(env!("CARGO_BIN_EXE_observer-observe"))
                .arg("init")
                .arg(&dir)
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{out:?}");
    }
    assert_eq!(identities(&dir).len(), 1 + 2 + 1);
    let (port, _child) = serve_any_port(&dir);
    assert_eq!(ingest(port, &cred), 200);
}

/// The first M3 format allowed rows without identities, written by a P1 binary
/// after a rollback. They are completed, and existing identities kept.
#[test]
fn incomplete_first_format_rows_are_completed() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (_, child, _, cred, _) = start_full(&dir, "full");
    crash(child);
    let before = identities(&dir);
    downgrade_to_p1(&dir);
    let ids: Vec<Vec<&str>> = before.iter().map(|l| l.split(' ').collect()).collect();
    let id = |kind: &str| {
        ids.iter()
            .find(|l| l.contains(&kind))
            .unwrap()
            .last()
            .unwrap()
    };
    db(&dir)
        .execute_batch(&format!(
            "{FORMAT_1}
             UPDATE tenants SET public_id='{}';
             INSERT INTO principals(id,public_id,kind,tenant_id,name,first_owner)
                 VALUES(1,'{}','human',NULL,'owner',1),(2,'{}','service_account',1,'svc',0);
             UPDATE credentials SET principal_id=2;
             INSERT INTO tenants(name,capture,policy_version) VALUES('charlie',1,1);
             INSERT INTO credentials(public_id,digest,tenant_id,service,ingest_logs,ingest_spans,policy_version)
                 VALUES('c1',x'01',1,'svc',1,1,1),('c2',x'02',2,'svc',1,1,1);",
            id("tenant"), id("human"), id("service_account"),
        ))
        .unwrap();
    let (port, _child) = serve_any_port(&dir);
    let after = identities(&dir);
    assert!(
        before.iter().all(|l| after.contains(l)),
        "{before:?} {after:?}"
    );
    // One tenant, one service account (alpha's is reused), two bindings.
    assert_eq!(after.len(), before.len() + 1 + 1 + 2, "{after:?}");
    assert_eq!(ingest(port, &cred), 200);
}

/// P1 permissions become explicit grants without widening any credential, and
/// revoked credentials contribute none.
#[test]
fn p1_permissions_upgrade_to_grants_without_widening() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    ok("init", &dir);
    let (port, child) = serve_any_port(&dir);
    let owner = field(&bootstrap(port, &ticket(&dir)), "token");
    create(port, &owner, "alpha");
    let scoped = |service: &str, permission: &str| {
        let body = format!(r#"{{"service":"{service}","permissions":["{permission}"]}}"#);
        post_json(port, "/api/v1/tenants/alpha/credentials", &body, &owner)
    };
    // Two credentials that become one service account, with different rights. The
    // first one gives the account both.
    let both = field(&issue(port, &owner, "alpha", "api"), "id");
    let path = format!("/api/v1/tenants/alpha/credentials/{both}");
    assert_eq!(delete_json(port, &path, &owner).status, 204);
    let logs = field(&scoped("api", "ingest_logs"), "token");
    let spans = field(&scoped("api", "ingest_spans"), "token");
    let gone = scoped("old", "ingest_logs");
    let path = format!("/api/v1/tenants/alpha/credentials/{}", field(&gone, "id"));
    assert_eq!(delete_json(port, &path, &owner).status, 204);
    crash(child);
    downgrade_to_p1(&dir);

    let (port, _child) = serve_any_port(&dir);
    let span = |token: &str| {
        let body = traces_request(vec![make_span(1)], vec![]);
        post_spans(port, token, body).status
    };
    assert_eq!((ingest(port, &logs), span(&logs)), (200, 403));
    assert_eq!((ingest(port, &spans), span(&spans)), (403, 200));
    status(port, &logs);
    status(port, &spans);
    assert_eq!(ingest(port, &field(&gone, "token")), 401);
    let conn = db(&dir);
    let mut stmt = conn
        .prepare(
            "SELECT p.name||' '||COALESCE(t.name,'-')||' '||g.action||' '||g.resource
             FROM grants g JOIN principals p ON p.id=g.principal_id
             LEFT JOIN tenants t ON t.id=g.tenant_id ORDER BY 1",
        )
        .unwrap();
    let grants: Vec<String> = stmt
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(
        grants,
        [
            "api alpha ingest logs",
            "api alpha ingest spans",
            "api alpha read status",
            "owner - create tenants",
            "owner alpha discover service_accounts",
            "owner alpha discover tenant",
            "owner alpha issue credentials",
            "owner alpha revoke credentials",
        ]
    );
    // The upgraded owner manages the existing tenant.
    assert_eq!(issue(port, &owner, "alpha", "new").status, 201);
}

/// An older server cannot use the new format, so a running one blocks the
/// upgrade instead of being broken by it.
#[test]
fn upgrade_waits_for_a_running_server_to_stop() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (_, child, ..) = start_full(&dir, "full");
    crash(child);
    downgrade_to_p1(&dir);
    let published = ticket(&dir);
    let lock = std::fs::File::open(dir.join("server.lock")).unwrap();
    lock.try_lock().unwrap();
    for op in ["init", "recover-owner"] {
        refused(op, &dir);
        assert_eq!((format(&dir), ticket(&dir)), (0, published.clone()));
    }
    drop(lock);
    ok("init", &dir);
    assert_eq!(format(&dir), 11);
}

#[test]
fn inconsistent_or_newer_authority_fails_closed() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, child, owner, cred, _) = start_full(&dir, "full");
    create(port, &owner, "bravo");
    let other = field(&issue(port, &owner, "bravo", "svc"), "token");
    // Bind alpha's credential to bravo's service account behind the API.
    let bind = |tenant: &str| {
        let sql = "UPDATE credentials SET principal_id=(SELECT p.id FROM principals p
                       JOIN tenants t ON t.id=p.tenant_id WHERE t.name=?1)
                   WHERE tenant_id=(SELECT id FROM tenants WHERE name='alpha')";
        assert_eq!(db(&dir).execute(sql, [tenant]).unwrap(), 1);
    };
    bind("bravo");
    assert_eq!(ingest(port, &cred), 401);
    let auth = [("authorization", bearer(&cred))];
    assert_eq!(request(port, "GET", "/v1/status", b"", &auth).status, 401);
    assert_eq!(ingest(port, &other), 200, "bravo unaffected");
    bind("alpha");
    assert_eq!(ingest(port, &cred), 200);
    crash(child);

    // An authority from a newer release is not touched.
    db(&dir).execute_batch("PRAGMA user_version=12").unwrap();
    let files = || -> Vec<_> {
        let mut all: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap())
            .map(|e| (e.file_name(), std::fs::read(e.path()).unwrap()))
            .collect();
        all.sort();
        all
    };
    let before = files();
    for op in ["init", "serve", "recover-owner"] {
        refused(op, &dir);
        assert!(files() == before, "{op} changed the state directory");
    }
}
