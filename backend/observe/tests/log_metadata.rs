//! The authority over log metadata (M3, ADR-026): the operator's opt-in, the grant, the
//! credentials that read and do nothing else, what ends them, the decisions around a read
//! and its release, the offline step after a restore, and the upgrade from format 10. A
//! string stands in for a result; the draft query is in `log_query.rs`. Synthetic data only.
//!
//! The server under test is another process. Issuing and reading have no route, so the
//! tests do them on the same database from here.

mod common;

use common::*;
use observer_observe::authority::{Authority, IssuedLogReader, Key, LogMetadataAccess};
use observer_observe::{Error, Result};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use tokio::sync::oneshot;

const NOTHING: &str = "00000000000000000000000000000000";
const OPT_IN: &str = "log-metadata-reads";
const RESULT: &str = "a synthetic result";
const INVALIDATE: &str = "invalidate-log-readers";
/// Left while [`INVALIDATE`] has not finished.
const PENDING: &str = "log-readers.pending";

fn sql(dir: &Path, statement: &str) {
    let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    db.execute_batch(statement).unwrap();
}

/// One text value per row.
fn column(dir: &Path, query: &str) -> Vec<String> {
    let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    let mut stmt = db.prepare(query).unwrap();
    let rows = stmt.query_map([], |r| r.get(0)).unwrap();
    rows.map(|row| row.unwrap()).collect()
}

fn one(dir: &Path, query: &str) -> String {
    let found = column(dir, query);
    assert_eq!(found.len(), 1, "{query}");
    found[0].clone()
}

/// Everything that a refused request must leave alone.
fn state(dir: &Path) -> Vec<String> {
    column(
        dir,
        "SELECT 'tenant '||id||' '||policy_version FROM tenants
         UNION ALL SELECT 'grant '||id||' '||principal_id||' '||COALESCE(tenant_id,'-')
             ||' '||action||' '||resource FROM grants
         UNION ALL SELECT 'principal '||id||' '||COALESCE(disabled_at,'-') FROM principals
         UNION ALL SELECT 'credential '||id||' '||hex(digest)||' '||COALESCE(revoked_ns,'-')
             ||' '||COALESCE(log_metadata_grant,'-') FROM credentials
         UNION ALL SELECT 'grant audit '||id FROM grant_audit
         UNION ALL SELECT 'audit '||id FROM reader_audit
         ORDER BY 1",
    )
}

fn field(r: &Response, key: &str) -> String {
    assert!(r.status < 300, "{}", String::from_utf8_lossy(&r.body));
    json_value(r)[key].as_str().unwrap().to_string()
}

fn seen(r: Response) -> (u16, Vec<u8>) {
    (r.status, r.body)
}

fn crash(mut child: ChildGuard) {
    child.kill();
    child.wait();
}

fn observe(op: &str, dir: &Path) -> bool {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"));
    let out = command.arg(op).arg(dir).output().unwrap();
    out.status.success()
}

fn base(tenant: &str) -> String {
    format!("/api/v1/tenant-ids/{tenant}")
}

fn key(token: &str) -> Key {
    Key::from_token(token).unwrap()
}

/// A running server, its owner, and tenant alpha with the service account `svc`.
struct Fixture {
    dir: PathBuf,
    port: u16,
    owner: String,
    alpha: String,
    account: String,
    /// An ordinary credential of `svc`, with every right P1 gives.
    service: String,
    authority: Authority,
}

fn start(root: &TempDir) -> (Fixture, ChildGuard) {
    let dir = root.0.join("state");
    let (port, child, owner, service, _) = start_full(&dir, "full");
    let f = Fixture {
        port,
        owner,
        alpha: one(&dir, "SELECT public_id FROM tenants"),
        account: one(
            &dir,
            "SELECT public_id FROM principals WHERE kind='service_account'",
        ),
        service,
        authority: Authority::open(&dir, false).unwrap(),
        dir,
    };
    (f, child)
}

/// [`start`], where `svc` may read log metadata, and a credential for that.
fn reading(root: &TempDir) -> (Fixture, ChildGuard, IssuedLogReader) {
    let (f, child) = start(root);
    assert_eq!(allow(&f.dir, OPT_IN, &f.alpha), (true, "ALLOWED".into()));
    f.change("add");
    let reader = f.issue().unwrap();
    (f, child, reader)
}

impl Fixture {
    fn get(&self, path: &str) -> Response {
        let auth = [("authorization", bearer(&self.owner))];
        request(self.port, "GET", path, b"", &auth)
    }

    fn post(&self, path: &str, body: Value) -> Response {
        post_json(self.port, path, &body.to_string(), &self.owner)
    }

    fn revision(&self, tenant: &str) -> i64 {
        let v = json_value(&self.get(&format!("{}/service-accounts", base(tenant))));
        v["policy_revision"].as_i64().unwrap()
    }

    fn grants(&self, tenant: &str, account: &str) -> String {
        format!("{}/service-accounts/{account}/grants", base(tenant))
    }

    /// Give `svc` the right to read log metadata (`add`) or take it away (`remove`).
    fn change(&self, change: &str) {
        let body = json!({"expected_revision": self.revision(&self.alpha),
            change: ["read_log_metadata"]});
        let path = self.grants(&self.alpha, &self.account);
        assert_eq!(self.post(&path, body).status, 200);
    }

    fn issue_for(&self, by: &str, tenant: &str, account: &str) -> Result<IssuedLogReader> {
        let now = self.revision(&self.alpha);
        self.authority
            .issue_log_reader(&key(by), tenant, account, now)
    }

    fn issue(&self) -> Result<IssuedLogReader> {
        self.issue_for(&self.owner, &self.alpha, &self.account)
    }

    fn rotate(&self, credential: &str) -> Response {
        let path = format!("{}/credentials/{credential}/rotate", base(&self.alpha));
        post_json(self.port, &path, "", &self.owner)
    }

    fn revoke(&self, credential: &str) -> u16 {
        let path = format!("/api/v1/tenants/alpha/credentials/{credential}");
        delete_json(self.port, &path, &self.owner).status
    }

    fn access(&self, token: &str) -> Result<LogMetadataAccess> {
        self.authority.log_metadata_access(&key(token))
    }

    /// Whether `token` may read now, through every decision of one read.
    fn reads(&self, token: &str) -> Result<()> {
        let access = self.access(token)?;
        self.authority.recheck_log_metadata(&access)?;
        assert_eq!(self.release(&access), (Ok(()), Some(RESULT)));
        Ok(())
    }

    /// What releasing [`RESULT`] says, and what its receiver gets.
    fn release(&self, access: &LogMetadataAccess) -> (Result<()>, Option<&'static str>) {
        let (to, mut result) = oneshot::channel();
        let released = self.authority.release_log_metadata(access, RESULT, to);
        (released, result.try_recv().ok())
    }

    /// Statuses of the three things that a P1 credential can do.
    fn uses(&self, token: &str) -> [u16; 3] {
        let logs = logs_request(vec![make_log(1)], vec![]);
        let spans = traces_request(vec![make_span(1)], vec![]);
        let auth = [("authorization", bearer(token))];
        [
            post_logs(self.port, token, logs).status,
            post_spans(self.port, token, spans).status,
            request(self.port, "GET", "/v1/status", b"", &auth).status,
        ]
    }
}

/// Reading takes the operator, then a grant, then a credential of its own. Each step is
/// refused without the one before, and none of them gives anybody else anything.
#[test]
fn nobody_reads_before_operator_grant_and_issue() {
    let root = TempDir::new();
    let (f, _child) = start(&root);
    let bravo = field(&f.post("/api/v1/tenants", json!({"tenant": "bravo"})), "id");
    let held = "SELECT p.kind||' '||g.action||' '||t.name FROM grants g
        JOIN principals p ON p.id=g.principal_id JOIN tenants t ON t.id=g.tenant_id
        WHERE g.resource='log_metadata' ORDER BY g.id";
    assert_eq!(column(&f.dir, held), Vec::<String>::new());
    assert_eq!(f.access(&f.service).err(), Some(Error::Denied));

    let path = f.grants(&f.alpha, &f.account);
    let add = |now: i64| json!({"expected_revision": now, "add": ["read_log_metadata"]});
    let now = f.revision(&f.alpha);
    let before = state(&f.dir);
    let missing = seen(f.post(&f.grants(NOTHING, NOTHING), add(now)));
    assert_eq!(missing.0, 404);
    assert_eq!(seen(f.post(&path, add(now))), missing);
    assert_eq!(seen(f.post(&path, add(now - 1))), missing);
    assert_eq!(f.issue().err(), Some(Error::Missing));
    assert_eq!(state(&f.dir), before);

    // The operator lets the owner give the right, in one tenant, and nothing more. The
    // owner cannot read.
    let rights = "SELECT g.action||':'||g.resource||' '||COALESCE(g.tenant_id,'-')
        FROM grants g ORDER BY g.id";
    let mut expected = column(&f.dir, rights);
    assert_eq!(allow(&f.dir, OPT_IN, &f.alpha), (true, "ALLOWED".into()));
    expected.push("grant:log_metadata 1".into());
    assert_eq!(column(&f.dir, rights), expected);
    let again = (true, "ALREADY ALLOWED".to_string());
    assert_eq!(allow(&f.dir, OPT_IN, &f.alpha), again);
    assert!(!allow(&f.dir, OPT_IN, NOTHING).0);
    assert_eq!(column(&f.dir, held), ["human grant alpha"]);
    let body = json!({"service": "svc", "permissions": ["ingest_logs"]});
    let r = f.post("/api/v1/tenants/bravo/credentials", body);
    let other = field(&r, "principal");
    let theirs = f.revision(&bravo);
    assert_eq!(
        seen(f.post(&f.grants(&bravo, &other), add(theirs))),
        missing
    );

    // Then the right, on a current view.
    assert_eq!(f.issue().err(), Some(Error::Conflict));
    let now = f.revision(&f.alpha);
    assert_eq!(f.post(&path, add(now - 1)).status, 409);
    assert_eq!(f.post(&path, add(now)).status, 200);
    assert_eq!(f.post(&path, add(now + 1)).status, 409, "held already");
    let listed = json_value(&f.get(&path));
    let all = [
        "ingest_logs",
        "ingest_spans",
        "read_status",
        "read_log_metadata",
    ];
    assert_eq!(listed["grants"], json!(all));
    assert_eq!(
        column(&f.dir, held),
        ["human grant alpha", "service_account read alpha"]
    );
    assert_eq!(f.access(&f.service).err(), Some(Error::Denied), "no scope");

    // Then a credential, for that account alone.
    assert!(allow_agent_tasks(&f.dir, &f.alpha).0);
    assert!(allow(&f.dir, "member-management", &f.alpha).0);
    let agent = field(&create_agent(f.port, &f.owner, &f.alpha, "triage"), "id");
    let body = json!({"name": "ann", "expected_revision": f.revision(&f.alpha)});
    let ann = f.post(&format!("{}/members", base(&f.alpha)), body);
    let body = json!({"task": "check", "expected_revision": f.revision(&f.alpha)});
    let task = f.post(&format!("{}/agents/{agent}/tasks", base(&f.alpha)), body);
    let bare = json!({"name": "bare"});
    let bare = f.post(&format!("{}/service-accounts", base(&f.alpha)), bare);
    let now = f.revision(&f.alpha);
    let before = state(&f.dir);
    let human = field(&ann, "id");
    for (tenant, account) in [
        (&f.alpha, &other),
        (&f.alpha, &agent),
        (&f.alpha, &human),
        (&f.alpha, &NOTHING.to_string()),
        (&bravo, &f.account),
        (&bravo, &other),
        (&NOTHING.to_string(), &f.account),
    ] {
        let refused = f.issue_for(&f.owner, tenant, account).err();
        assert_eq!(refused, Some(Error::Missing), "{tenant} {account}");
    }
    let refused = f.issue_for(&f.owner, &f.alpha, &field(&bare, "id")).err();
    assert_eq!(refused, Some(Error::Conflict), "the account has no grant");
    for revision in [now - 1, now + 1] {
        let owner = key(&f.owner);
        let stale = f
            .authority
            .issue_log_reader(&owner, &f.alpha, &f.account, revision);
        assert_eq!(stale.err(), Some(Error::Conflict));
    }
    let others = [field(&ann, "token"), field(&task, "token")];
    for token in others.iter().chain([&f.service]) {
        let refused = f.issue_for(token, &f.alpha, &f.account).err();
        assert_eq!(refused, Some(Error::Denied));
    }
    assert_eq!(state(&f.dir), before);
    let reader = f.issue().unwrap();
    assert_eq!(reader.policy_revision, now + 1);
    assert_eq!(f.revision(&f.alpha), now + 1);
    assert_eq!(reader.credential.principal, f.account);

    let access = f.access(&reader.credential.token).unwrap();
    let numbers = "SELECT ''||id FROM tenants WHERE name='alpha'";
    assert_eq!(access.tenant_id().to_string(), one(&f.dir, numbers));
    assert_eq!(access.principal(), f.account);
    assert_eq!(f.reads(&reader.credential.token), Ok(()));
    assert_eq!(f.access(&f.service).err(), Some(Error::Denied));
    let nobody = "0".repeat(64);
    for token in others.iter().chain([&f.owner, &nobody]) {
        assert_eq!(f.access(token).err(), Some(Error::Unauthenticated));
    }
}

/// The credential reads log metadata and has no other use. What P1 credentials can do,
/// and how they are issued, stays as it was.
#[test]
fn a_reader_does_nothing_else() {
    let root = TempDir::new();
    let (f, _child, reader) = reading(&root);
    let token = &reader.credential.token;
    // The account may do all three, but not with this credential.
    assert_eq!(f.uses(token), [403, 403, 403]);
    assert_eq!(f.uses(&f.service), [200, 200, 200]);
    let auth = [("authorization", bearer(token))];
    for path in ["/api/v1/tenants", &f.grants(&f.alpha, &f.account)] {
        assert_eq!(request(f.port, "GET", path, b"", &auth).status, 403);
    }
    let refused = f.issue_for(token, &f.alpha, &f.account);
    assert_eq!(refused.err(), Some(Error::Denied));

    // The P1 route neither gives nor takes the right, and issues no reader.
    let route = "/api/v1/tenants/alpha/credentials";
    let body = json!({"service": "svc", "permissions": ["read_log_metadata"]});
    assert_eq!(f.post(route, body).status, 400);
    for service in ["svc", "new"] {
        let body = json!({"service": service, "permissions": ["ingest_logs"]});
        let issued = field(&f.post(route, body), "token");
        assert_eq!(f.access(&issued).err(), Some(Error::Denied));
        assert_eq!(f.uses(&issued), [200, 403, 200]);
    }
    assert_eq!(f.reads(token), Ok(()));
}

/// Members keep to reading status, and the database refuses the right to anything but a
/// service account of the tenant, and any other scope beside it.
#[test]
fn only_service_accounts_can_hold_the_right() {
    let root = TempDir::new();
    let (f, _child, _reader) = reading(&root);
    assert!(allow(&f.dir, "member-management", &f.alpha).0);
    assert!(allow_agent_tasks(&f.dir, &f.alpha).0);
    create_agent(f.port, &f.owner, &f.alpha, "triage");
    let body = json!({"name": "ann", "expected_revision": f.revision(&f.alpha)});
    let ann = f.post(&format!("{}/members", base(&f.alpha)), body);
    let path = format!("{}/members/{}/grants", base(&f.alpha), field(&ann, "id"));
    let body = json!({"service": "svc", "permissions": ["ingest_logs"]});
    f.post("/api/v1/tenants", json!({"tenant": "bravo"}));
    f.post("/api/v1/tenants/bravo/credentials", body);

    let before = state(&f.dir);
    let now = f.revision(&f.alpha);
    for (add, remove) in [
        (json!(["read_log_metadata"]), json!([])),
        (json!(["read_status", "read_log_metadata"]), json!([])),
        (json!(["read_status"]), json!(["read_log_metadata"])),
        (json!([]), json!(["read_log_metadata"])),
    ] {
        let body = json!({"expected_revision": now, "add": add, "remove": remove});
        assert_eq!(f.post(&path, body).status, 400);
    }
    let db = rusqlite::Connection::open(f.dir.join("authority.sqlite")).unwrap();
    let grant = "INSERT INTO grants(principal_id,tenant_id,action,resource)
        SELECT p.id,t.id,'read','log_metadata' FROM principals p, tenants t WHERE";
    let reader = "INSERT INTO credentials(public_id,digest,tenant_id,service,policy_version,
            principal_id,ingest_logs,ingest_spans,log_metadata_grant)
        SELECT 'x',x'00',p.tenant_id,'svc',1,p.id";
    let of_alpha = "FROM grants g, principals p
        WHERE g.action='read' AND g.resource='log_metadata' AND p.id=g.principal_id";
    for change in [
        format!("{grant} t.name='alpha' AND p.name='ann'"),
        format!("{grant} t.name='alpha' AND p.name='triage'"),
        format!("{grant} t.name='alpha' AND p.first_owner=1"),
        format!(
            "{grant} t.name='bravo' AND p.tenant_id=(SELECT id FROM tenants WHERE name='alpha')"
        ),
        format!("{reader},1,0,g.id {of_alpha}"),
        format!("{reader},0,1,g.id {of_alpha}"),
        format!("{reader},0,0,g.id-1 {of_alpha}"),
        format!(
            "{reader},0,0,g.id FROM grants g, principals p WHERE g.action='read'
                 AND g.resource='log_metadata' AND p.kind='service_account'
                 AND p.tenant_id<>g.tenant_id"
        ),
        "UPDATE credentials SET log_metadata_grant=NULL".into(),
        "UPDATE credentials SET log_metadata_grant=log_metadata_grant+1".into(),
        "UPDATE credentials SET ingest_logs=1".into(),
        "UPDATE reader_audit SET event='revoke'".into(),
        "DELETE FROM reader_audit".into(),
    ] {
        assert!(db.execute(&change, []).is_err(), "{change}");
    }
    assert_eq!(state(&f.dir), before);
    // The insert itself is sound: with the scope of the grant it is accepted.
    let sound = format!("{reader},0,0,g.id {of_alpha}");
    assert_eq!(db.execute(&sound, []).unwrap(), 1);
}

/// The owner needs all three rights to issue. Taking the right away needs only the one
/// to change grants.
#[test]
fn issuing_takes_every_right() {
    // Statuses of taking the right away and of giving it back afterwards.
    for (lost, remove, add) in [
        ("change", 404, 404),
        ("issue", 200, 200),
        ("grant", 200, 404),
    ] {
        let root = TempDir::new();
        let (f, _child, reader) = reading(&root);
        let lose = format!("DELETE FROM grants WHERE action='{lost}' AND tenant_id IS NOT NULL");
        sql(&f.dir, &lose);
        let before = state(&f.dir);
        assert_eq!(f.issue().err(), Some(Error::Missing), "{lost}");
        assert_eq!(state(&f.dir), before);
        // The credential does not rest on the rights of who issued it.
        assert_eq!(f.reads(&reader.credential.token), Ok(()));
        for (change, status) in [("remove", remove), ("add", add)] {
            let now = f.revision(&f.alpha);
            let body = json!({"expected_revision": now, change: ["read_log_metadata"]});
            let r = f.post(&f.grants(&f.alpha, &f.account), body);
            assert_eq!(r.status, status, "{lost} {change}");
        }
    }
}

/// Withdrawing the right ends every credential issued under it for good. Giving it back
/// is another grant, for which another credential must be issued.
#[test]
fn a_withdrawn_right_revives_nothing() {
    let root = TempDir::new();
    let (mut f, child, reader) = reading(&root);
    let old = reader.credential;
    let rotated = f.rotate(&old.id);
    assert_eq!(rotated.status, 201);
    let access = f.access(&old.token).unwrap();
    let dead = |f: &Fixture| {
        for token in [&old.token, &field(&rotated, "token")] {
            assert_eq!(f.access(token).err(), Some(Error::Denied));
            assert_eq!(f.uses(token), [403, 403, 403]);
        }
        for id in [&old.id, &field(&rotated, "id")] {
            assert_eq!(f.rotate(id).status, 409);
        }
        assert_eq!(f.uses(&f.service), [200, 200, 200]);
    };
    assert_eq!(f.reads(&field(&rotated, "token")), Ok(()));
    f.change("remove");
    dead(&f);
    assert_eq!(f.issue().err(), Some(Error::Conflict));
    f.change("add");
    dead(&f);
    assert_eq!(
        f.authority.recheck_log_metadata(&access),
        Err(Error::Denied)
    );
    assert_eq!(f.release(&access), (Err(Error::Denied), None));
    let new = f.issue().unwrap().credential;
    assert_eq!(f.reads(&new.token), Ok(()));

    // Also after a restart and an owner recovery, which leave the new one alone.
    crash(child);
    assert!(observe("init", &f.dir));
    let (port, _child) = serve_any_port(&f.dir);
    f.port = port;
    dead(&f);
    assert_eq!(f.reads(&new.token), Ok(()));
    assert!(observe("recover-owner", &f.dir));
    assert_eq!(f.access(&old.token).err(), Some(Error::Denied));
    assert_eq!(f.reads(&new.token), Ok(()));
}

/// A rotation keeps the scope: the replacement reads and does nothing else, beside the
/// original until that is revoked. An ordinary credential never becomes a reader.
#[test]
fn rotation_keeps_the_scope() {
    let root = TempDir::new();
    let (f, _child, reader) = reading(&root);
    let old = reader.credential;
    let new = f.rotate(&old.id);
    let token = field(&new, "token");
    assert_eq!(field(&new, "principal"), f.account);
    for token in [&old.token, &token] {
        assert_eq!(f.reads(token), Ok(()));
        assert_eq!(f.uses(token), [403, 403, 403]);
    }
    assert_eq!(f.revoke(&old.id), 204);
    assert_eq!(f.access(&old.token).err(), Some(Error::Unauthenticated));
    assert_eq!(f.rotate(&old.id).status, 409);
    assert_eq!(f.reads(&token), Ok(()));

    let ordinary = one(
        &f.dir,
        "SELECT public_id FROM credentials WHERE log_metadata_grant IS NULL",
    );
    let rotated = field(&f.rotate(&ordinary), "token");
    assert_eq!(f.uses(&rotated), [200, 200, 200]);
    assert_eq!(f.access(&rotated).err(), Some(Error::Denied));
}

/// Whatever ends the access stops the next page or fetch and the release of what was
/// already read, and nothing reaches the receiver. So does an authority that cannot tell.
#[test]
fn lost_access_stops_a_read_in_progress() {
    for (what, expected) in [
        ("nothing", None),
        ("unrelated change", None),
        ("withdraw", Some(Error::Denied)),
        ("withdraw and give back", Some(Error::Denied)),
        ("revoke", Some(Error::Unauthenticated)),
        ("disable", Some(Error::Unauthenticated)),
        ("unavailable", Some(Error::Unavailable)),
    ] {
        let root = TempDir::new();
        let (f, _child, reader) = reading(&root);
        let reader = reader.credential;
        let access = f.access(&reader.token).unwrap();
        assert_eq!(f.authority.recheck_log_metadata(&access), Ok(()));
        let other = rusqlite::Connection::open(f.dir.join("authority.sqlite")).unwrap();
        match what {
            "unrelated change" => {
                let body = json!({"expected_revision": f.revision(&f.alpha),
                    "remove": ["ingest_logs"]});
                let path = f.grants(&f.alpha, &f.account);
                assert_eq!(f.post(&path, body).status, 200);
            }
            "withdraw" => f.change("remove"),
            "withdraw and give back" => {
                f.change("remove");
                f.change("add");
            }
            "revoke" => assert_eq!(f.revoke(&reader.id), 204),
            "disable" => {
                assert!(allow(&f.dir, "service-account-disable", &f.alpha).0);
                let path = format!("{}/service-accounts/{}/disable", base(&f.alpha), f.account);
                let body = json!({"expected_revision": f.revision(&f.alpha)});
                assert_eq!(f.post(&path, body).status, 200);
                assert_eq!(f.issue().err(), Some(Error::Conflict));
            }
            "unavailable" => other.execute_batch("BEGIN EXCLUSIVE").unwrap(),
            _ => (),
        }
        let result = expected.map_or(Ok(()), Err);
        assert_eq!(f.access(&reader.token).err(), expected, "{what}");
        assert_eq!(f.authority.recheck_log_metadata(&access), result, "{what}");
        let received = expected.is_none().then_some(RESULT);
        assert_eq!(f.release(&access), (result, received), "{what}");
        if what == "unavailable" {
            other.execute_batch("ROLLBACK").unwrap();
            assert_eq!(f.release(&access), (Ok(()), Some(RESULT)));
        }
    }
}

/// A result whose reader has left is dropped, which is no failure of the authority.
#[test]
fn a_reader_that_left_gets_nothing() {
    let root = TempDir::new();
    let (f, _child, reader) = reading(&root);
    let access = f.access(&reader.credential.token).unwrap();
    let (to, result) = oneshot::channel();
    drop(result);
    assert_eq!(
        f.authority.release_log_metadata(&access, RESULT, to),
        Ok(())
    );
    assert_eq!(f.reads(&reader.credential.token), Ok(()));
}

/// Beside another process that ends the access, no release that starts after the change
/// was answered gets through.
#[test]
fn no_release_follows_an_answered_change() {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    for round in 0..6 {
        let root = TempDir::new();
        let (f, _child, reader) = reading(&root);
        let access = f.access(&reader.credential.token).unwrap();
        // Another connection, because the fixture's own is busy with the releases.
        let reads = Authority::open(&f.dir, false).unwrap();
        let (running, over) = (AtomicBool::new(false), AtomicBool::new(false));
        std::thread::scope(|threads| {
            threads.spawn(|| loop {
                let late = over.load(SeqCst);
                let (to, mut result) = oneshot::channel();
                let released = reads.release_log_metadata(&access, RESULT, to);
                assert_eq!(result.try_recv().is_ok(), released.is_ok());
                match released {
                    // Busy, which refuses too.
                    Ok(()) | Err(Error::Unavailable) if !late => running.store(true, SeqCst),
                    Err(Error::Denied | Error::Unauthenticated) => break,
                    other => assert_eq!(other, Err(Error::Unavailable), "after the change"),
                }
            });
            while !running.load(SeqCst) {
                std::thread::yield_now();
            }
            if round % 2 == 0 {
                assert_eq!(f.revoke(&reader.credential.id), 204);
            } else {
                f.change("remove");
            }
            over.store(true, SeqCst);
        });
    }
}

/// Every change is recorded with its actor and revision, or not made. No token is stored.
#[test]
fn changes_are_recorded_without_tokens_or_not_made() {
    let root = TempDir::new();
    let (f, child, reader) = reading(&root);
    let old = reader.credential;
    let now = f.revision(&f.alpha);
    sql(
        &f.dir,
        "CREATE TRIGGER broken BEFORE INSERT ON reader_audit
             BEGIN SELECT RAISE(ABORT,'no'); END;
         CREATE TRIGGER broken_grant BEFORE INSERT ON grant_audit
             BEGIN SELECT RAISE(ABORT,'no'); END;",
    );
    let before = state(&f.dir);
    assert_eq!(f.issue().err(), Some(Error::Unavailable));
    assert_eq!(f.rotate(&old.id).status, 503);
    assert_eq!(f.revoke(&old.id), 500);
    let body = json!({"expected_revision": now, "remove": ["read_log_metadata"]});
    assert_eq!(f.post(&f.grants(&f.alpha, &f.account), body).status, 503);
    assert_eq!(state(&f.dir), before);
    assert_eq!(f.reads(&old.token), Ok(()));
    sql(&f.dir, "DROP TRIGGER broken; DROP TRIGGER broken_grant;");

    let new = f.rotate(&old.id);
    for _ in 0..2 {
        assert_eq!(f.revoke(&old.id), 204);
    }
    let records = "SELECT a.event||' '||c.public_id||' '||COALESCE(o.public_id,'-')||' '
            ||b.first_owner||' '||a.policy_revision
        FROM reader_audit a JOIN credentials c ON c.id=a.credential_id
        JOIN principals b ON b.id=a.actor_id
        LEFT JOIN credentials o ON o.id=a.original_id ORDER BY a.id";
    let expected = [
        format!("issue {} - 1 {now}", old.id),
        format!("rotate {} {} 1 {}", field(&new, "id"), old.id, now + 1),
        format!("revoke {} - 1 {}", old.id, now + 2),
    ];
    assert_eq!(column(&f.dir, records), expected);
    let grants = "SELECT source||' '||change||' '||action FROM grant_audit
        WHERE resource='log_metadata' ORDER BY id";
    assert_eq!(
        column(&f.dir, grants),
        ["operator add grant", "change_grants add read"]
    );
    // Ordinary credentials have no such record, as before.
    let ordinary = "SELECT public_id FROM credentials WHERE log_metadata_grant IS NULL";
    assert_eq!(f.revoke(&one(&f.dir, ordinary)), 204);
    assert_eq!(column(&f.dir, records).len(), 3);
    crash(child);

    for token in [&old.token, &field(&new, "token")] {
        for file in std::fs::read_dir(&f.dir).unwrap() {
            let path = file.unwrap().path();
            let bytes = std::fs::read(&path).unwrap_or_default();
            let found = bytes.windows(token.len()).any(|w| w == token.as_bytes());
            assert!(!found, "a token is in {path:?}");
        }
    }
}

/// Run [`INVALIDATE`]: how many credentials it says it ended, or that it failed, which
/// comes with a warning not to serve.
fn invalidate(dir: &Path) -> Option<i64> {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"));
    let out = command.arg(INVALIDATE).arg(dir).output().unwrap();
    let text = String::from_utf8(out.stdout).unwrap();
    let errors = String::from_utf8(out.stderr).unwrap();
    let warned = errors.contains("serve may still start. Do not start the server");
    assert_eq!(out.status.success(), !text.is_empty());
    assert_eq!(out.status.success(), !warned, "{errors}");
    let ended = text.trim().strip_prefix("INVALIDATED ")?;
    Some(ended.parse().unwrap())
}

/// `serve` refuses to start because of [`PENDING`], and for no other reason.
fn pending_stops_serve(dir: &Path) {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"));
    command
        .arg("serve")
        .arg(dir)
        .env("OBSERVE_LISTEN", "127.0.0.1:0");
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = ChildGuard(command.spawn().unwrap());
    // Ends when the process does, or with the line that says it listens.
    let mut line = String::new();
    let stdout = child.0.stdout.take().unwrap();
    BufReader::new(stdout).read_line(&mut line).unwrap();
    assert_eq!(line, "", "the server started");
    let mut errors = String::new();
    let mut stderr = child.0.stderr.take().unwrap();
    stderr.read_to_string(&mut errors).unwrap();
    assert_eq!(child.0.wait().unwrap().code(), Some(1));
    let reason = "observe: invalidate-log-readers did not finish; run it again before serve";
    assert_eq!(errors.lines().next(), Some(reason), "{errors}");
}

/// [`state`] without what [`INVALIDATE`] renews: the revisions, the keys of the grants to
/// read log metadata, and their audit.
fn kept(dir: &Path) -> Vec<String> {
    let mut kept = column(
        dir,
        "SELECT 'right '||principal_id||' '||tenant_id FROM grants
         WHERE action='read' AND resource='log_metadata'
         UNION ALL SELECT 'member '||principal_id||' '||hex(digest) FROM members
         UNION ALL SELECT 'task '||id||' '||COALESCE(ended_ns,'-') FROM agent_tasks
         UNION ALL SELECT 'owner '||hex(owner_digest) FROM meta ORDER BY 1",
    );
    kept.extend(state(dir).into_iter().filter(|row| {
        let renewed = row.starts_with("grant ") && row.ends_with(" read log_metadata");
        !renewed && !row.starts_with("tenant ") && !row.starts_with("grant audit ")
    }));
    kept
}

/// The documented restore: before the authority is served again, one offline command ends
/// every reader in it, also one revoked since the backup. Reading again takes a new
/// credential. Everybody else keeps what the backup gives them.
#[test]
fn a_restored_reader_is_ended_before_serving() {
    let root = TempDir::new();
    let (mut f, child, first) = reading(&root);
    let first = first.credential;
    let second = f.rotate(&first.id);
    // A reader in another tenant, and a member, an agent with a live task and an account
    // that may read but has no credential for it.
    let bravo = field(&f.post("/api/v1/tenants", json!({"tenant": "bravo"})), "id");
    let body = json!({"service": "svc", "permissions": ["ingest_logs"]});
    let other = field(
        &f.post("/api/v1/tenants/bravo/credentials", body),
        "principal",
    );
    let body = json!({"name": "idle"});
    let idle = f.post(&format!("{}/service-accounts", base(&f.alpha)), body);
    assert!(allow(&f.dir, OPT_IN, &bravo).0);
    for (tenant, account) in [(&bravo, &other), (&f.alpha, &field(&idle, "id"))] {
        let body = json!({"expected_revision": f.revision(tenant), "add": ["read_log_metadata"]});
        assert_eq!(f.post(&f.grants(tenant, account), body).status, 200);
    }
    let now = f.revision(&bravo);
    let owner = key(&f.owner);
    let theirs = f.authority.issue_log_reader(&owner, &bravo, &other, now);
    let theirs = theirs.unwrap().credential;
    assert!(allow(&f.dir, "member-management", &f.alpha).0);
    let body = json!({"name": "ann", "expected_revision": f.revision(&f.alpha)});
    let ann = f.post(&format!("{}/members", base(&f.alpha)), body);
    let path = format!("{}/members/{}/grants", base(&f.alpha), field(&ann, "id"));
    let body = json!({"expected_revision": f.revision(&f.alpha), "add": ["read_status"]});
    assert_eq!(f.post(&path, body).status, 200);
    assert!(allow_agent_tasks(&f.dir, &f.alpha).0);
    let agent = field(&create_agent(f.port, &f.owner, &f.alpha, "triage"), "id");
    let body = json!({"task": "check", "expected_revision": f.revision(&f.alpha)});
    let path = format!("{}/agents/{agent}/tasks", base(&f.alpha));
    assert_eq!(f.post(&path, body).status, 201);
    let old = [first.token.clone(), field(&second, "token"), theirs.token];

    crash(child);
    let database = f.dir.join("authority.sqlite");
    let backup = root.0.join("backup");
    std::fs::copy(&database, &backup).unwrap();
    let (port, child) = serve_any_port(&f.dir);
    f.port = port;
    assert_eq!(f.revoke(&first.id), 204);
    let since = f.issue().unwrap().credential;
    crash(child);
    std::fs::rename(&backup, &database).unwrap();
    f.authority = Authority::open(&f.dir, false).unwrap();

    // Without the command the backup gives them all back, the revoked one included.
    for token in &old {
        assert_eq!(f.reads(token), Ok(()));
    }
    let access = f.access(&old[0]).unwrap();
    let audit = "SELECT a.source||' '||a.change||' '||a.action||' '||a.resource||' '
            ||t.name||' '||p.name||' '||a.policy_revision
        FROM grant_audit a JOIN tenants t ON t.id=a.tenant_id
        JOIN principals p ON p.id=a.principal_id ORDER BY a.id";
    let revision = |tenant: &str| -> i64 {
        let query = format!("SELECT ''||policy_version FROM tenants WHERE name='{tenant}'");
        one(&f.dir, &query).parse().unwrap()
    };
    let revisions = [revision("alpha"), revision("bravo")];
    let (before, mut records) = (kept(&f.dir), column(&f.dir, audit));
    assert_eq!(invalidate(&f.dir), Some(3));
    assert_eq!(kept(&f.dir), before);
    for (tenant, now) in ["alpha", "bravo"].iter().zip(revisions) {
        for (n, change) in ["remove", "add"].iter().enumerate() {
            let now = now + 1 + n as i64;
            records.push(format!(
                "operator {change} read log_metadata {tenant} svc {now}"
            ));
        }
    }
    assert_eq!(column(&f.dir, audit), records);

    let dead = |f: &Fixture| {
        for token in &old {
            assert_eq!(f.access(token).err(), Some(Error::Denied));
        }
        assert_eq!(f.access(&since.token).err(), Some(Error::Unauthenticated));
    };
    dead(&f);
    assert_eq!(f.release(&access), (Err(Error::Denied), None));
    // Repeating it finds nothing to do.
    let done = state(&f.dir);
    assert_eq!(invalidate(&f.dir), Some(0));
    assert_eq!(state(&f.dir), done);

    let (port, child) = serve_any_port(&f.dir);
    f.port = port;
    dead(&f);
    for token in &old {
        assert_eq!(f.uses(token), [403, 403, 403]);
    }
    for id in [&first.id, &field(&second, "id")] {
        assert_eq!(f.rotate(id).status, 409);
    }
    assert_eq!(f.uses(&f.service), [200, 200, 200]);
    assert_eq!(f.uses(&field(&ann, "token")), [401, 401, 200]);
    // The account kept its right, and the owner issues for it on a current view only.
    let stale = f
        .authority
        .issue_log_reader(&owner, &f.alpha, &f.account, revisions[0]);
    assert_eq!(stale.err(), Some(Error::Conflict));
    let new = f.issue().unwrap().credential;
    assert_eq!(f.reads(&new.token), Ok(()));
    let access = f.access(&new.token).unwrap();
    assert_eq!(access.principal(), f.account);
    dead(&f);

    // An ordinary restart and owner recovery neither revive nor end any.
    crash(child);
    let (_, child) = serve_any_port(&f.dir);
    assert!(observe("recover-owner", &f.dir));
    dead(&f);
    assert_eq!(f.reads(&new.token), Ok(()));
    // The command cannot tell a new one from a restored one.
    crash(child);
    assert_eq!(invalidate(&f.dir), Some(1));
    assert_eq!(f.access(&new.token).err(), Some(Error::Denied));
}

/// The command does nothing beside a server. Once it has begun, it ends every reader with
/// its record or none, and until it has succeeded no server starts.
#[test]
fn no_server_starts_until_restored_readers_are_ended() {
    let root = TempDir::new();
    let (mut f, child, reader) = reading(&root);
    let token = &reader.credential.token;
    let bare = f.post(
        &format!("{}/service-accounts", base(&f.alpha)),
        json!({"name": "second"}),
    );
    let second = field(&bare, "id");
    let body = json!({"expected_revision": f.revision(&f.alpha), "add": ["read_log_metadata"]});
    assert_eq!(f.post(&f.grants(&f.alpha, &second), body).status, 200);
    let other = f.issue_for(&f.owner, &f.alpha, &second).unwrap().credential;
    let before = state(&f.dir);
    let unchanged = |f: &Fixture, pending: bool| {
        assert_eq!(state(&f.dir), before);
        assert_eq!(f.dir.join(PENDING).exists(), pending);
        for token in [token, &other.token] {
            assert_eq!(f.reads(token), Ok(()));
        }
    };

    assert_eq!(invalidate(&f.dir), None, "beside a server");
    unchanged(&f, false);
    assert_eq!(f.uses(&f.service), [200, 200, 200]);
    crash(child);
    let lock = std::fs::File::open(f.dir.join("server.lock")).unwrap();
    lock.try_lock().unwrap();
    assert_eq!(invalidate(&f.dir), None, "the lock alone");
    unchanged(&f, false);
    drop(lock);

    // The file that stops a server cannot be written, so only the warning is left.
    let mode = |mode| std::fs::set_permissions(&f.dir, PermissionsExt::from_mode(mode)).unwrap();
    mode(0o500);
    assert_eq!(invalidate(&f.dir), None, "an unwritable directory");
    mode(0o700);
    unchanged(&f, false);

    // Another process keeps the authority busy.
    let busy = rusqlite::Connection::open(f.dir.join("authority.sqlite")).unwrap();
    busy.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(invalidate(&f.dir), None);
    busy.execute_batch("ROLLBACK").unwrap();
    unchanged(&f, true);
    pending_stops_serve(&f.dir);

    // The last record fails, after the first account was dealt with.
    sql(
        &f.dir,
        "CREATE TRIGGER broken BEFORE INSERT ON grant_audit
             WHEN NEW.change='add' AND NEW.principal_id=
                 (SELECT id FROM principals WHERE name='second')
             BEGIN SELECT RAISE(ABORT,'no'); END;",
    );
    for _ in 0..2 {
        assert_eq!(invalidate(&f.dir), None);
        unchanged(&f, true);
        pending_stops_serve(&f.dir);
    }
    // No other command makes up for it.
    assert!(observe("init", &f.dir));
    assert!(observe("recover-owner", &f.dir));
    pending_stops_serve(&f.dir);
    unchanged(&f, true);

    // The credential of a disabled account counts too.
    sql(
        &f.dir,
        "DROP TRIGGER broken; UPDATE principals SET disabled_at=1 WHERE name='second'",
    );
    assert_eq!(invalidate(&f.dir), Some(2));
    assert!(!f.dir.join(PENDING).exists());
    // Stopped after its commit: repeating it is what lets a server start.
    std::fs::write(f.dir.join(PENDING), "").unwrap();
    pending_stops_serve(&f.dir);
    assert_eq!(invalidate(&f.dir), Some(0));
    let (port, _child) = serve_any_port(&f.dir);
    f.port = port;
    assert_eq!(f.uses(&f.service), [200, 200, 200]);
    assert_eq!(f.access(token).err(), Some(Error::Denied));
    assert_eq!(f.access(&other.token).err(), Some(Error::Unauthenticated));
}

/// A backup from before there were readers is upgraded on the way. One that is no
/// authority, or of a newer format, is refused and not served.
#[test]
fn restoring_another_format() {
    let root = TempDir::new();
    let (mut f, child) = start(&root);
    crash(child);
    let version = "SELECT ''||user_version FROM pragma_user_version";
    sql(&f.dir, "PRAGMA user_version=12");
    assert_eq!(invalidate(&f.dir), None);
    assert_eq!(one(&f.dir, version), "12");
    sql(&f.dir, "PRAGMA user_version=11");
    sql(&f.dir, TO_FORMAT_10);
    assert_eq!(invalidate(&f.dir), Some(0));
    assert_eq!(one(&f.dir, version), "11");
    let (port, child) = serve_any_port(&f.dir);
    f.port = port;
    assert_eq!(f.uses(&f.service), [200, 200, 200]);
    crash(child);

    std::fs::write(f.dir.join("authority.sqlite"), "").unwrap();
    assert_eq!(invalidate(&f.dir), None);
    pending_stops_serve(&f.dir);
}

/// The upgrade from format 10 keeps every id and state, gives nobody a right and ends
/// running tasks. It is made whole or not at all, and not beside a server.
#[test]
fn upgrading_keeps_ids_and_states_and_gives_no_right() {
    let root = TempDir::new();
    let (mut f, child) = start(&root);
    let dir = f.dir.clone();
    assert!(allow_agent_tasks(&dir, &f.alpha).0);
    assert!(allow(&dir, "member-management", &f.alpha).0);
    let agent = field(&create_agent(f.port, &f.owner, &f.alpha, "triage"), "id");
    let body = json!({"name": "ann", "expected_revision": f.revision(&f.alpha)});
    let ann = f.post(&format!("{}/members", base(&f.alpha)), body);
    let ann_path = format!("{}/members/{}/grants", base(&f.alpha), field(&ann, "id"));
    let body = json!({"expected_revision": f.revision(&f.alpha), "add": ["read_status"]});
    assert_eq!(f.post(&ann_path, body).status, 200);
    let body = json!({"task": "check", "expected_revision": f.revision(&f.alpha)});
    let task = f.post(&format!("{}/agents/{agent}/tasks", base(&f.alpha)), body);
    let task = field(&task, "token");
    crash(child);
    sql(
        &dir,
        "UPDATE sqlite_sequence SET seq=2000 WHERE name='grants'",
    );
    let schema = "SELECT name||' '||COALESCE(sql,'') FROM sqlite_master ORDER BY 1";
    let version = "SELECT ''||user_version FROM pragma_user_version";
    let current = column(&dir, schema);
    sql(&dir, TO_FORMAT_10);
    assert_eq!(one(&dir, version), "10");
    assert!(!column(&dir, schema).join(" ").contains("log_metadata"));
    let known = "SELECT 'tenant '||id||public_id||policy_version||capture FROM tenants
        UNION ALL SELECT 'principal '||id||public_id||kind||name||COALESCE(tenant_id,'-')
            ||COALESCE(disabled_at,'-')||first_owner FROM principals
        UNION ALL SELECT 'member '||principal_id||name||hex(digest) FROM members
        UNION ALL SELECT 'credential '||id||public_id||hex(digest)||ingest_logs||ingest_spans
            ||COALESCE(revoked_ns,'-') FROM credentials
        UNION ALL SELECT 'grant '||id||principal_id||COALESCE(tenant_id,'-')||action||resource
            FROM grants
        UNION ALL SELECT 'grant audit '||id||at_ns FROM grant_audit
        UNION ALL SELECT 'member audit '||id||at_ns FROM member_audit
        UNION ALL SELECT 'bootstrap audit '||id||event FROM bootstrap_audit
        UNION ALL SELECT 'owner '||hex(owner_digest) FROM meta
        UNION ALL SELECT 'key '||name||seq FROM sqlite_sequence WHERE name<>'task_audit'
        ORDER BY 1";
    let before = column(&dir, known);
    let running = "SELECT count(*)||'' FROM agent_tasks WHERE ended_ns IS NULL";

    let refused = |op: &str| {
        assert!(!observe(op, &dir), "{op}");
        assert_eq!(one(&dir, version), "10");
        assert_eq!(column(&dir, known), before);
        assert_eq!(one(&dir, running), "1");
    };
    let lock = std::fs::File::open(dir.join("server.lock")).unwrap();
    lock.try_lock().unwrap();
    refused("init");
    refused("recover-owner");
    assert!(!allow(&dir, OPT_IN, &f.alpha).0);
    drop(lock);
    // The very last step fails.
    sql(
        &dir,
        "CREATE TRIGGER grant_log_metadata AFTER DELETE ON meta BEGIN SELECT 1; END;",
    );
    refused("init");
    refused("serve");
    sql(&dir, "DROP TRIGGER grant_log_metadata");

    for _ in 0..2 {
        assert!(observe("init", &dir));
        assert_eq!(one(&dir, version), "11");
        assert_eq!(column(&dir, known), before);
        assert_eq!(column(&dir, schema), current);
    }
    assert_eq!(
        column(&dir, "SELECT ended_reason FROM agent_tasks"),
        ["upgrade"]
    );
    let broken = "SELECT \"table\" FROM pragma_foreign_key_check";
    assert_eq!(column(&dir, broken), Vec::<String>::new());
    let readers = "SELECT public_id FROM credentials WHERE log_metadata_grant IS NOT NULL";
    assert_eq!(column(&dir, readers), Vec::<String>::new());

    let (port, _child) = serve_any_port(&dir);
    f.port = port;
    assert_eq!(f.uses(&f.service), [200, 200, 200]);
    assert_eq!(f.uses(&field(&ann, "token")), [401, 401, 200]);
    assert_eq!(f.uses(&task), [401, 401, 401]);
    assert_eq!(f.access(&f.service).err(), Some(Error::Denied));
    assert_eq!(f.issue().err(), Some(Error::Missing));
    assert!(allow(&dir, OPT_IN, &f.alpha).0);
    let first = "SELECT ''||id FROM grants WHERE resource='log_metadata'";
    assert_eq!(one(&dir, first), "2001", "no key is given twice");
    f.change("add");
    let reader = f.issue().unwrap();
    assert_eq!(f.reads(&reader.credential.token), Ok(()));
    // The rules on grants still apply.
    let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    assert!(db.execute("UPDATE grants SET action='read'", []).is_err());
}
