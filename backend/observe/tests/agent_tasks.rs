//! Tasks that a human delegates to an agent (M3, ADR-026) through the HTTP API and
//! the operator command: who may issue, use and end one, and that an ended task
//! never works again. States no route can reach are written to the authority
//! database.

mod common;

use common::*;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::time::Duration;

const TENANTS: &str = "/api/v1/tenants";

fn sql(dir: &Path, statement: &str) {
    let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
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
         UNION ALL SELECT 'task '||id||' '||expires_ns||' '||COALESCE(ended_ns,'-') FROM agent_tasks
         UNION ALL SELECT 'grant audit '||id FROM grant_audit
         UNION ALL SELECT 'task audit '||id FROM task_audit
         ORDER BY 1",
    )
}

/// Task records in order: event, task label, actor, reason.
fn audit(dir: &Path) -> Vec<String> {
    column(
        dir,
        "SELECT a.event||' '||k.task||' '||COALESCE(p.name,'-')||' '||COALESCE(a.reason,'-')
         FROM task_audit a JOIN agent_tasks k ON k.id=a.task_id
             LEFT JOIN principals p ON p.id=a.actor_id ORDER BY a.id",
    )
}

fn get(port: u16, path: &str, token: &str) -> Response {
    request(port, "GET", path, b"", &[("authorization", bearer(token))])
}

fn status(port: u16, token: &str) -> u16 {
    get(port, "/v1/status", token).status
}

fn seen(r: Response) -> (u16, Vec<u8>) {
    (r.status, r.body)
}

fn field(r: &Response, key: &str) -> String {
    assert!(r.status < 300, "{}", String::from_utf8_lossy(&r.body));
    json_value(r)[key].as_str().unwrap().to_string()
}

fn observe(op: &str, dir: &Path) {
    let status = std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"))
        .arg(op)
        .arg(dir)
        .stdout(std::process::Stdio::null())
        .status()
        .unwrap();
    assert!(status.success(), "{op}");
}

/// A served authority: tenants alpha and bravo, both opted in, each with an agent
/// `triage`.
struct Fixture {
    _root: TempDir,
    dir: PathBuf,
    port: u16,
    child: ChildGuard,
    owner: String,
    /// Alpha's service account credential.
    cred: String,
    alpha: String,
    bravo: String,
    agent: String,
    other: String,
}

fn fixture() -> Fixture {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, child, owner, cred, _) = start_full(&dir, "full");
    let bravo = field(
        &post_json(port, TENANTS, r#"{"tenant":"bravo"}"#, &owner),
        "id",
    );
    let alpha = column(&dir, "SELECT public_id FROM tenants WHERE name='alpha'").remove(0);
    let [agent, other] = [&alpha, &bravo].map(|tenant| {
        assert_eq!(allow_agent_tasks(&dir, tenant), (true, "ALLOWED".into()));
        field(&create_agent(port, &owner, tenant, "triage"), "id")
    });
    Fixture {
        _root: root,
        dir,
        port,
        child,
        owner,
        cred,
        alpha,
        bravo,
        agent,
        other,
    }
}

impl Fixture {
    fn revision(&self, tenant: &str) -> i64 {
        let query = format!("SELECT ''||policy_version FROM tenants WHERE public_id='{tenant}'");
        column(&self.dir, &query)[0].parse().unwrap()
    }

    fn tasks(&self) -> String {
        format!(
            "/api/v1/tenant-ids/{}/agents/{}/tasks",
            self.alpha, self.agent
        )
    }

    /// Issue alpha's agent a task at the current revision.
    fn issue(&self, extra: Value) -> Response {
        let mut body = json!({"task": "triage", "expected_revision": self.revision(&self.alpha)});
        for (key, value) in extra.as_object().unwrap() {
            body[key] = value.clone();
        }
        post_json(self.port, &self.tasks(), &body.to_string(), &self.owner)
    }

    /// The id and token of a new task that works.
    fn task(&self) -> (String, String) {
        let r = self.issue(json!({}));
        assert_eq!(r.status, 201, "{}", String::from_utf8_lossy(&r.body));
        let (id, token) = (field(&r, "id"), field(&r, "token"));
        assert_eq!(status(self.port, &token), 200);
        (id, token)
    }

    fn revoke(&self, tenant: &str, task: &str, token: &str) -> Response {
        let path = format!("/api/v1/tenant-ids/{tenant}/tasks/{task}");
        delete_json(self.port, &path, token)
    }

    fn ended(&self, task: &str) -> String {
        let query = format!(
            "SELECT COALESCE(ended_reason,'live') FROM agent_tasks WHERE public_id='{task}'"
        );
        column(&self.dir, &query).remove(0)
    }

    /// Move every task's times by `seconds`, as a clock set back by as much sees them,
    /// without recording anything.
    fn set_clock_back(&self, seconds: i64) {
        let rules = ["task_unchanged", "task_ended"].map(|name| {
            let rule = format!("SELECT sql FROM sqlite_master WHERE name='{name}'");
            column(&self.dir, &rule).remove(0)
        });
        let by = seconds * 1_000_000_000;
        sql(
            &self.dir,
            &format!(
                "BEGIN; DROP TRIGGER task_unchanged; DROP TRIGGER task_ended;
                 UPDATE agent_tasks SET issued_ns=issued_ns+({by}), expires_ns=expires_ns+({by});
                 {}; {}; COMMIT;",
                rules[0], rules[1]
            ),
        );
    }

    fn stop(&mut self) {
        self.child.kill();
        self.child.wait();
    }

    fn restart(&mut self) {
        self.stop();
        (self.port, self.child) = serve_any_port(&self.dir);
    }

    fn recover(&mut self) {
        self.stop();
        observe("recover-owner", &self.dir);
        (self.port, self.child) = serve_any_port(&self.dir);
        let ticket = std::fs::read_to_string(self.dir.join("bootstrap.token")).unwrap();
        let r = post_json(self.port, "/api/v1/bootstrap", "", ticket.trim());
        self.owner = field(&r, "token");
    }
}

/// SQL that takes a right away, and gives it back.
fn right(principal: &str, tenant: &str, action: &str) -> [String; 2] {
    let id = format!("(SELECT id FROM principals WHERE {principal})");
    let tenant = format!("(SELECT id FROM tenants WHERE name='{tenant}')");
    [
        format!(
            "DELETE FROM grants WHERE principal_id={id} AND tenant_id={tenant}
             AND action='{action}' AND resource='status'"
        ),
        format!(
            "INSERT INTO grants(principal_id,tenant_id,action,resource)
             VALUES({id},{tenant},'{action}','status')"
        ),
    ]
}

const AGENT: &str = "kind='agent' AND tenant_id=(SELECT id FROM tenants WHERE name='alpha')";

/// The operator opt-in is needed, covers one tenant and gives three rights there.
#[test]
fn only_the_operator_lets_the_owner_delegate() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, ..) = start_full(&dir, "full");
    let bravo = post_json(port, TENANTS, r#"{"tenant":"bravo"}"#, &owner);
    let bravo = field(&bravo, "id");
    let alpha = column(&dir, "SELECT public_id FROM tenants WHERE name='alpha'").remove(0);
    let held = "SELECT t.name||' '||action||':'||resource
        FROM grants g JOIN principals p ON p.id=g.principal_id JOIN tenants t ON t.id=g.tenant_id
        WHERE p.kind='human' AND (action IN ('create','delegate','read') OR resource='tasks')
        ORDER BY 1";
    assert_eq!(column(&dir, held), Vec::<String>::new());
    let before = state(&dir);
    assert_eq!(create_agent(port, &owner, &alpha, "triage").status, 404);
    for wrong in ["alpha", "", &"0".repeat(32)] {
        assert!(!allow_agent_tasks(&dir, wrong).0, "{wrong}");
    }
    assert_eq!(state(&dir), before);

    // Beside the running server.
    let [allowed, already] = [(true, "ALLOWED".into()), (true, "ALREADY ALLOWED".into())];
    assert_eq!(allow_agent_tasks(&dir, &alpha), allowed);
    let rights = ["create:agents", "delegate:status", "read:status"];
    assert_eq!(column(&dir, held), rights.map(|r| format!("alpha {r}")));
    let recorded = "SELECT change||' '||action||':'||resource FROM grant_audit
        WHERE source='operator' AND actor_id IS NULL ORDER BY 1";
    assert_eq!(column(&dir, recorded), rights.map(|r| format!("add {r}")));
    let after = state(&dir);
    assert_eq!(allow_agent_tasks(&dir, &alpha), already);
    assert_eq!(state(&dir), after);
    assert_eq!(create_agent(port, &owner, &alpha, "triage").status, 201);
    assert_eq!(create_agent(port, &owner, &bravo, "triage").status, 404);
    assert_eq!(status(port, &owner), 401, "the owner token reads no status");

    // Creating takes the right to create and the one that the agent gets.
    for action in ["create", "read"] {
        let held = format!(
            "tenant_id=(SELECT id FROM tenants WHERE name='alpha') AND action='{action}'
             AND principal_id=(SELECT id FROM principals WHERE kind='human')"
        );
        sql(&dir, &format!("DELETE FROM grants WHERE {held}"));
        let before = state(&dir);
        assert_eq!(create_agent(port, &owner, &alpha, "more").status, 404);
        assert_eq!(state(&dir), before);
        assert_eq!(allow_agent_tasks(&dir, &alpha), allowed);
    }

    // It gives back only what is missing, and nothing without an active owner.
    sql(&dir, "DELETE FROM grants WHERE action='delegate'");
    assert_eq!(allow_agent_tasks(&dir, &alpha), allowed);
    assert_eq!(column(&dir, held), rights.map(|r| format!("alpha {r}")));
    sql(
        &dir,
        "UPDATE principals SET disabled_at=1 WHERE kind='human'",
    );
    let before = state(&dir);
    assert!(!allow_agent_tasks(&dir, &bravo).0);
    assert_eq!(state(&dir), before);
}

/// A task reads its own tenant's status, as a service account would, and nothing
/// else. Every issue, use and end is recorded, without the token.
#[test]
fn a_task_reads_only_its_tenants_status() {
    let mut f = fixture();
    let r = f.issue(json!({"task": "nightly"}));
    let v = json_value(&r);
    let keys: Vec<_> = v.as_object().unwrap().keys().collect();
    assert_eq!(
        keys,
        ["agent", "expires_at_ms", "id", "scope", "task", "token"]
    );
    assert_eq!(v["agent"], f.agent);
    assert_eq!(
        (&v["task"], &v["scope"]),
        (&"nightly".into(), &"read_status".into())
    );
    let (id, token) = (field(&r, "id"), field(&r, "token"));

    // One log record tells alpha from bravo, which has none.
    let sent = post_logs(f.port, &f.cred, logs_request(vec![make_log(1)], vec![]));
    assert_eq!(sent.status, 200);
    let signals = |token: &str| {
        let r = get(f.port, "/v1/status", token);
        assert_eq!(r.status, 200);
        let v = json_value(&r);
        (
            v["tenant"].clone(),
            v["signals"]["logs"]["committed"].clone(),
        )
    };
    let key = "SELECT ''||id FROM tenants WHERE name='alpha'";
    let key: u64 = column(&f.dir, key)[0].parse().unwrap();
    assert_eq!(signals(&f.cred), (json!(key), json!(1)));
    assert_eq!(signals(&token), (json!(key), json!(1)));

    // Nothing else, and it cannot hand anything on.
    let before = state(&f.dir);
    let now = f.revision(&f.alpha);
    let logs = post_logs(f.port, &token, logs_request(vec![make_log(1)], vec![]));
    let spans = post_spans(f.port, &token, traces_request(vec![make_span(1)], vec![]));
    assert_eq!((logs.status, spans.status), (401, 401));
    let alpha = format!("/api/v1/tenant-ids/{}", f.alpha);
    let body = json!({"task": "more", "expected_revision": now}).to_string();
    let agent = json!({"name": "more", "expected_revision": now}).to_string();
    for (path, body) in [
        (f.tasks(), body.as_str()),
        (format!("{alpha}/agents"), &agent),
        (format!("{alpha}/service-accounts"), r#"{"name":"more"}"#),
        (TENANTS.into(), r#"{"tenant":"more"}"#),
    ] {
        assert_eq!(post_json(f.port, &path, body, &token).status, 403, "{path}");
        assert_eq!(
            post_json(f.port, &path, body, &f.cred).status,
            403,
            "{path}"
        );
    }
    assert_eq!(get(f.port, TENANTS, &token).status, 403);
    assert_eq!(f.revoke(&f.alpha, &id, &token).status, 403);
    assert_eq!(
        post_json(f.port, "/api/v1/bootstrap", "", &token).status,
        401
    );
    assert_eq!(state(&f.dir), before);

    // Ended, it stays ended, also after a restart.
    assert_eq!(status(f.port, &token), 200);
    assert_eq!(f.revoke(&f.alpha, &id, &f.owner).status, 204);
    let ended = state(&f.dir);
    assert_eq!(status(f.port, &token), 401);
    assert_eq!(f.revoke(&f.alpha, &id, &f.owner).status, 204, "again");
    f.restart();
    assert_eq!(status(f.port, &token), 401);
    assert_eq!(state(&f.dir), ended);

    let expected = [
        "issue nightly owner -",
        "read_status nightly triage -",
        "read_status nightly triage -",
        "end nightly owner revoked",
    ];
    assert_eq!(audit(&f.dir), expected);
    let recorded = "SELECT ''||count(*) FROM task_audit a JOIN agent_tasks k ON k.id=a.task_id
        JOIN tenants t ON t.id=k.tenant_id
        WHERE a.policy_revision=t.policy_version AND a.at_ns>=k.issued_ns";
    assert_eq!(column(&f.dir, recorded), ["4"]);
    let db = rusqlite::Connection::open(f.dir.join("authority.sqlite")).unwrap();
    for refused in [
        "DELETE FROM task_audit",
        "UPDATE task_audit SET at_ns=0",
        "DELETE FROM agent_tasks",
        "UPDATE agent_tasks SET ended_ns=NULL, ended_reason=NULL, ended_by=NULL",
        "UPDATE agent_tasks SET ended_ns=ended_ns+1",
    ] {
        assert!(db.execute(refused, []).is_err(), "{refused}");
    }
    drop(db);
    // The token is stored nowhere.
    f.stop();
    for entry in std::fs::read_dir(&f.dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let bytes = std::fs::read(&path).unwrap();
            let found = bytes.windows(64).any(|w| w == token.as_bytes());
            assert!(!found, "{path:?}");
        }
    }
}

#[test]
fn requests_are_refused_alike_and_whole() {
    let f = fixture();
    let (id, token) = f.task();
    let now = f.revision(&f.alpha);
    let body = json!({"task": "triage", "expected_revision": now}).to_string();
    let service = "SELECT public_id FROM principals WHERE kind='service_account'";
    let service = column(&f.dir, service).remove(0);
    let human = "SELECT public_id FROM principals WHERE kind='human'";
    let human = column(&f.dir, human).remove(0);
    let before = state(&f.dir);

    // Another tenant's agent or task looks like none at all.
    let nothing = "0".repeat(32);
    let path =
        |tenant: &str, agent: &str| format!("/api/v1/tenant-ids/{tenant}/agents/{agent}/tasks");
    let missing = seen(post_json(
        f.port,
        &path(&nothing, &nothing),
        &body,
        &f.owner,
    ));
    assert_eq!(missing.0, 404);
    for (tenant, agent) in [
        (&f.alpha, &f.other),
        (&f.bravo, &f.agent),
        (&f.alpha, &nothing),
        (&f.alpha, &service),
        (&f.alpha, &human),
        (&nothing, &f.agent),
        (&"alpha".to_string(), &f.agent),
        (&f.alpha, &"triage".to_string()),
    ] {
        let r = post_json(f.port, &path(tenant, agent), &body, &f.owner);
        assert_eq!(seen(r), missing, "{tenant} {agent}");
    }
    for (tenant, task) in [(&f.bravo, &id), (&f.alpha, &nothing), (&nothing, &id)] {
        assert_eq!(seen(f.revoke(tenant, task, &f.owner)), missing);
    }
    // Others learn nothing.
    for token in [&f.cred, &nothing.repeat(2)] {
        assert_eq!(post_json(f.port, &f.tasks(), &body, token).status, 403);
        assert_eq!(f.revoke(&f.alpha, &id, token).status, 403);
    }
    assert_eq!(request(f.port, "POST", &f.tasks(), b"", &[]).status, 401);

    let refused = |extra: Value, status: u16| {
        assert_eq!(f.issue(extra.clone()).status, status, "{extra}");
    };
    for wrong in [
        json!({"lifetime_seconds": 0}),
        json!({"lifetime_seconds": -1}),
        json!({"lifetime_seconds": 901}),
        json!({"lifetime_seconds": i64::MAX}),
        json!({"lifetime_seconds": 1.5}),
        json!({"task": ""}),
        json!({"task": "a b"}),
        json!({"expected_revision": null}),
        // Neither scope nor delegator can be named.
        json!({"scope": "read_status"}),
        json!({"delegator": human}),
    ] {
        refused(wrong, 400);
    }
    refused(json!({"expected_revision": now - 1}), 409);
    refused(json!({"expected_revision": now + 1}), 409);
    assert_eq!(state(&f.dir), before);
    assert_eq!(status(f.port, &token), 200);
}

#[test]
fn a_task_expires_and_is_renewed_only_by_another() {
    let f = fixture();
    // A real one, for a second.
    let r = f.issue(json!({"task": "short", "lifetime_seconds": 1}));
    let (id, short) = (field(&r, "id"), field(&r, "token"));
    let expires = json_value(&r)["expires_at_ms"].as_u64().unwrap();
    while now_ns() / 1_000_000 < expires {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(status(f.port, &short), 401);
    assert_eq!(f.ended(&id), "expired");
    assert_eq!(status(f.port, &short), 401);
    assert_eq!(audit(&f.dir).last().unwrap(), "end short - expired");

    // Five minutes unless asked otherwise, fifteen at most.
    let lifetimes = "SELECT ''||((expires_ns-issued_ns)/1000000000) FROM agent_tasks ORDER BY id";
    let (_, first) = f.task();
    let longest = f.issue(json!({"lifetime_seconds": 900}));
    assert_eq!(longest.status, 201);
    assert_eq!(column(&f.dir, lifetimes), ["1", "300", "900"]);
    let db = rusqlite::Connection::open(f.dir.join("authority.sqlite")).unwrap();
    let longer = "INSERT INTO agent_tasks(public_id,digest,tenant_id,agent_id,delegator_id,task,
            scope,issued_ns,expires_ns)
        SELECT 'x','x',tenant_id,agent_id,delegator_id,task,scope,issued_ns,expires_ns+1
        FROM agent_tasks WHERE id=3";
    assert!(db.execute(longer, []).is_err(), "the database refuses more");
    drop(db);
    // Another task is another token, and changes nothing about the first.
    assert_ne!(field(&longest, "token"), first);
    assert_eq!(status(f.port, &first), 200);
}

/// A clock before the time of issue refuses, and does not end the task.
#[test]
fn a_task_from_the_future_is_refused() {
    let f = fixture();
    let (id, token) = f.task();
    f.set_clock_back(3600);
    assert_eq!(status(f.port, &token), 401);
    assert_eq!(f.ended(&id), "live");
    f.set_clock_back(-3600);
    assert_eq!(status(f.port, &token), 200);
}

/// Setting the clock back does not extend a task that nobody presented after it
/// expired, neither within the server that issued it nor in the next one. The unit
/// tests in `authority.rs` cover the exact times.
#[test]
fn a_clock_set_back_does_not_revive_a_task() {
    let mut f = fixture();
    let issue = || {
        let r = f.issue(json!({"lifetime_seconds": 1}));
        let expires = json_value(&r)["expires_at_ms"].as_u64().unwrap();
        while now_ns() / 1_000_000 < expires + 20 {
            std::thread::sleep(Duration::from_millis(5));
        }
        // As if it had just been issued.
        f.set_clock_back(1);
        let left = "SELECT ''||(expires_ns/1000000) FROM agent_tasks ORDER BY id DESC LIMIT 1";
        let left: u64 = column(&f.dir, left)[0].parse().unwrap();
        (field(&r, "id"), field(&r, "token"), left)
    };
    let (id, token, left) = issue();
    assert_eq!(status(f.port, &token), 401);
    assert!(now_ns() / 1_000_000 < left, "the wall clock allowed it");
    assert_eq!(f.ended(&id), "expired");

    let (id, token, _) = issue();
    assert_eq!(f.ended(&id), "live", "never presented");
    f.restart();
    assert_eq!(f.ended(&id), "expired");
    assert_eq!(status(f.port, &token), 401);
}

/// A server ends the tasks of the one before it, however much time they had left, and
/// does not start if it cannot record that. A second server changes nothing.
#[test]
fn a_restart_ends_every_task() {
    let mut f = fixture();
    let (used, unused) = (f.task(), f.issue(json!({"lifetime_seconds": 900})));
    let unused = (field(&unused, "id"), field(&unused, "token"));
    // It exits without having opened its port.
    let refused = || {
        let child = std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"))
            .arg("serve")
            .arg(&f.dir)
            .env("OBSERVE_LISTEN", "127.0.0.1:0")
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let mut child = ChildGuard(child);
        let mut line = String::new();
        let stdout = child.0.stdout.take().unwrap();
        std::io::BufRead::read_line(&mut std::io::BufReader::new(stdout), &mut line).unwrap();
        assert_eq!(line, "");
        assert!(!child.0.wait().unwrap().success());
    };
    let before = state(&f.dir);
    refused();
    assert_eq!(state(&f.dir), before);
    assert_eq!(status(f.port, &used.1), 200);

    f.child.kill();
    f.child.wait();
    let before = state(&f.dir);
    // Neither while the authority cannot be written, nor without a record.
    let db = rusqlite::Connection::open(f.dir.join("authority.sqlite")).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    refused();
    db.execute_batch("ROLLBACK").unwrap();
    sql(
        &f.dir,
        "CREATE TRIGGER broken BEFORE INSERT ON task_audit
             BEGIN SELECT RAISE(ABORT,'injected'); END;",
    );
    refused();
    assert_eq!(state(&f.dir), before);
    sql(&f.dir, "DROP TRIGGER broken");
    drop(db);

    f.restart();
    let ends = ["end triage - expired", "end triage - expired"].map(String::from);
    assert!(audit(&f.dir).ends_with(&ends));
    for (id, token) in [&used, &unused] {
        assert_eq!(f.ended(id), "expired");
        assert_eq!(status(f.port, token), 401);
    }
    // Everything else is as before, and a new task works.
    assert_eq!(status(f.port, &f.cred), 200);
    f.task();
}

/// Taking away anything a task rests on ends it, and giving it back does not bring
/// the task back, although a new one works.
#[test]
fn nothing_revives_a_task() {
    let mut f = fixture();
    let disabled = |principal: &str| {
        ["1", "NULL"].map(|at| format!("UPDATE principals SET disabled_at={at} WHERE {principal}"))
    };
    let owner = "kind='human'";
    for (what, [take, give], reason) in [
        ("agent reads", right(AGENT, "alpha", "read"), "withdrawn"),
        ("owner reads", right(owner, "alpha", "read"), "withdrawn"),
        (
            "owner delegates",
            right(owner, "alpha", "delegate"),
            "withdrawn",
        ),
        ("agent active", disabled(AGENT), "disabled"),
        ("owner active", disabled(owner), "disabled"),
    ] {
        let (used, unused) = (f.task(), f.task());
        sql(&f.dir, &take);
        for (id, token) in [&used, &unused] {
            assert_eq!(f.ended(id), reason, "{what}");
            assert_eq!(status(f.port, token), 401, "{what}");
        }
        let refused = f.issue(json!({})).status;
        assert!([403, 404, 409].contains(&refused), "{what}: {refused}");
        sql(&f.dir, &give);
        for (_, token) in [&used, &unused] {
            assert_eq!(status(f.port, token), 401, "{what} again");
        }
        f.task();
    }

    // What it does not rest on leaves it alone, and so does another tenant.
    let (id, token) = f.task();
    for unrelated in [
        right(owner, "bravo", "read"),
        right(owner, "bravo", "delegate"),
        right("kind='service_account'", "alpha", "read"),
        disabled("kind='service_account'"),
        disabled("kind='agent' AND tenant_id=(SELECT id FROM tenants WHERE name='bravo')"),
    ] {
        unrelated
            .iter()
            .for_each(|statement| sql(&f.dir, statement));
    }
    sql(
        &f.dir,
        "DELETE FROM grants WHERE action='create' AND resource='agents'",
    );
    assert_eq!((status(f.port, &token), f.ended(&id)), (200, "live".into()));

    // The owner stays the same principal, so recovery says so itself.
    let before = column(
        &f.dir,
        "SELECT public_id FROM principals WHERE kind='human'",
    );
    let old_owner = f.owner.clone();
    f.recover();
    assert_eq!(f.ended(&id), "owner_recovery");
    assert_eq!(status(f.port, &token), 401);
    let after = column(
        &f.dir,
        "SELECT public_id FROM principals WHERE kind='human'",
    );
    assert_eq!(after, before);
    assert_eq!(f.revoke(&f.alpha, &id, &old_owner).status, 403);
    assert_eq!(f.revoke(&f.alpha, &id, &f.owner).status, 204);
    assert_eq!(f.ended(&id), "owner_recovery", "ended once");
    f.task();
}

/// `recover-owner` before `serve`, as documented, ends the tasks a backup contains, and
/// so does `serve` alone.
#[test]
fn a_restored_backup_revives_no_task() {
    let mut f = fixture();
    let (id, token) = f.task();
    f.stop();
    let database = f.dir.join("authority.sqlite");
    sql(&f.dir, "PRAGMA wal_checkpoint(TRUNCATE)");
    let backup = std::fs::read(&database).unwrap();
    f.restart();
    assert_eq!(f.revoke(&f.alpha, &id, &f.owner).status, 204);
    f.stop();
    for suffix in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(f.dir.join(format!("authority.sqlite{suffix}")));
    }
    std::fs::write(&database, &backup).unwrap();
    assert_eq!(f.ended(&id), "live");
    f.restart();
    assert_eq!(status(f.port, &token), 401);
    assert_eq!(f.ended(&id), "expired");
    f.stop();
    std::fs::write(&database, backup).unwrap();
    f.recover();
    assert_eq!(status(f.port, &token), 401);
    assert_eq!(f.ended(&id), "owner_recovery");
}

/// Whoever delegated a task can always end it. Anyone else needs a right of its own.
#[test]
fn the_issuer_or_an_authorized_revoker_ends_a_task() {
    let f = fixture();
    let (first, second) = (f.task(), f.task());
    let everything = "DELETE FROM grants WHERE principal_id=
        (SELECT id FROM principals WHERE kind='human')";

    // Another human issued the second. No route can create one yet.
    sql(
        &f.dir,
        "INSERT INTO principals(public_id,kind,name) VALUES('h','human','someone');",
    );
    let rule = "SELECT sql FROM sqlite_master WHERE name='task_unchanged'";
    let rule = column(&f.dir, rule).remove(0);
    let recorder = "SELECT sql FROM sqlite_master WHERE name='task_ended'";
    let recorder = column(&f.dir, recorder).remove(0);
    let give_away = format!(
        "BEGIN; DROP TRIGGER task_unchanged; DROP TRIGGER task_ended;
         UPDATE agent_tasks SET delegator_id=(SELECT id FROM principals WHERE public_id='h')
             WHERE public_id='{}'; {rule}; {recorder}; COMMIT;",
        second.0
    );
    sql(&f.dir, &give_away);
    assert_eq!(
        status(f.port, &second.1),
        401,
        "its delegator holds nothing"
    );

    // Management rights are not that right, in this tenant or in another.
    let nothing = seen(f.revoke(&f.alpha, &"0".repeat(32), &f.owner));
    assert_eq!(nothing.0, 404);
    assert_eq!(seen(f.revoke(&f.alpha, &second.0, &f.owner)), nothing);
    let grant = |tenant: &str| {
        let owner = "(SELECT id FROM principals WHERE first_owner=1)";
        let tenant = format!("(SELECT id FROM tenants WHERE name='{tenant}')");
        let columns = "grants(principal_id,tenant_id,action,resource)";
        sql(
            &f.dir,
            &format!("INSERT INTO {columns} VALUES({owner},{tenant},'revoke','tasks')"),
        );
    };
    grant("bravo");
    assert_eq!(seen(f.revoke(&f.alpha, &second.0, &f.owner)), nothing);
    assert_eq!(f.ended(&second.0), "live");
    grant("alpha");
    assert_eq!(f.revoke(&f.alpha, &second.0, &f.owner).status, 204);
    assert_eq!(f.ended(&second.0), "revoked");
    assert_eq!(audit(&f.dir).last().unwrap(), "end triage owner revoked");

    // The issuer holds nothing any more, and may still cancel. That the loss ended
    // the task already is undone here to see it.
    let gone = "SELECT sql FROM sqlite_master WHERE name='policy_grant_gone'";
    let gone = column(&f.dir, gone).remove(0);
    sql(
        &f.dir,
        &format!("BEGIN; DROP TRIGGER policy_grant_gone; {everything}; {gone}; COMMIT;"),
    );
    assert_eq!(f.ended(&first.0), "live");
    assert_eq!(
        status(f.port, &first.1),
        401,
        "rights are checked at use too"
    );
    assert_eq!(f.revoke(&f.alpha, &first.0, &f.owner).status, 204);
    assert_eq!(f.ended(&first.0), "revoked");
}

/// Current rights are checked at each use, even if nothing ended the task.
#[test]
fn a_use_checks_current_rights_itself() {
    let f = fixture();
    let (id, token) = f.task();
    sql(
        &f.dir,
        "DROP TRIGGER policy_grant_gone; DROP TRIGGER task_principal;",
    );
    let owner = "kind='human'";
    let disabled = |principal: &str| {
        ["1", "NULL"].map(|at| format!("UPDATE principals SET disabled_at={at} WHERE {principal}"))
    };
    for [take, give] in [
        right(AGENT, "alpha", "read"),
        right(owner, "alpha", "read"),
        right(owner, "alpha", "delegate"),
        disabled(AGENT),
        disabled(owner),
    ] {
        let before = audit(&f.dir);
        sql(&f.dir, &take);
        assert_eq!(status(f.port, &token), 401, "{take}");
        assert_eq!(audit(&f.dir), before);
        sql(&f.dir, &give);
        assert_eq!(status(f.port, &token), 200, "{give}");
    }
    assert_eq!(f.ended(&id), "live");
}

/// A status that was read is withheld if its task ended in the meantime, here as soon
/// as its use was recorded.
#[test]
fn a_task_ended_during_a_read_gets_no_result() {
    let f = fixture();
    let (id, token) = f.task();
    sql(
        &f.dir,
        "CREATE TRIGGER meantime AFTER INSERT ON task_audit WHEN NEW.event='read_status'
             BEGIN UPDATE agent_tasks SET ended_ns=NEW.at_ns, ended_reason='withdrawn'
                 WHERE id=NEW.task_id; END;",
    );
    let r = get(f.port, "/v1/status", &token);
    assert_eq!(r.status, 401);
    assert!(!String::from_utf8_lossy(&r.body).contains("signals"));
    assert_eq!(f.ended(&id), "withdrawn");
    let expected = ["read_status triage triage -", "end triage - withdrawn"];
    assert!(audit(&f.dir).ends_with(&expected.map(String::from)));
}

/// The same if it expired in the meantime, which also ends it for good.
#[test]
fn a_task_expired_during_a_read_is_ended() {
    let f = fixture();
    let (id, token) = f.task();
    let rule = "SELECT sql FROM sqlite_master WHERE name='task_ended'";
    let rule = column(&f.dir, rule).remove(0);
    let only_ends = rule.replace("AFTER UPDATE ON", "AFTER UPDATE OF ended_ns ON");
    assert_ne!(only_ends, rule);
    sql(
        &f.dir,
        &format!(
            "DROP TRIGGER task_unchanged; DROP TRIGGER task_ended; {only_ends};
             CREATE TRIGGER meantime AFTER INSERT ON task_audit WHEN NEW.event='read_status'
             BEGIN UPDATE agent_tasks SET expires_ns=issued_ns+1 WHERE id=NEW.task_id; END;"
        ),
    );
    let revision = f.revision(&f.alpha);
    let r = get(f.port, "/v1/status", &token);
    assert_eq!(r.status, 401);
    assert!(!String::from_utf8_lossy(&r.body).contains("signals"));
    assert_eq!(f.ended(&id), "expired");
    let expected = ["read_status triage triage -", "end triage - expired"];
    assert!(audit(&f.dir).ends_with(&expected.map(String::from)));
    assert_eq!(status(f.port, &token), 401);
    assert!(audit(&f.dir).ends_with(&expected.map(String::from)));
    assert_eq!(f.revision(&f.alpha), revision);
}

/// What cannot be recorded does not happen, and what cannot be decided is refused.
#[test]
fn no_audit_or_authority_means_no_effect() {
    let f = fixture();
    let (id, token) = f.task();
    let before = state(&f.dir);
    sql(
        &f.dir,
        "CREATE TRIGGER broken BEFORE INSERT ON task_audit
             BEGIN SELECT RAISE(ABORT,'injected'); END;",
    );
    for r in [
        get(f.port, "/v1/status", &token),
        f.issue(json!({})),
        f.revoke(&f.alpha, &id, &f.owner),
    ] {
        assert_eq!(r.status, 503);
        assert!(!String::from_utf8_lossy(&r.body).contains("injected"));
    }
    // Nor can a right be withdrawn without recording which tasks that ended.
    let db = rusqlite::Connection::open(f.dir.join("authority.sqlite")).unwrap();
    for change in [
        right(AGENT, "alpha", "read")[0].as_str(),
        "UPDATE principals SET disabled_at=1 WHERE kind='human'",
        "UPDATE meta SET owner_digest=NULL",
    ] {
        assert!(db.execute(change, []).is_err(), "{change}");
    }
    assert_eq!(state(&f.dir), before);
    assert_eq!(
        status(f.port, &f.cred),
        200,
        "service accounts are unaffected"
    );
    sql(
        &f.dir,
        "DROP TRIGGER broken;
         CREATE TRIGGER broken BEFORE INSERT ON grant_audit
             BEGIN SELECT RAISE(ABORT,'injected'); END;",
    );
    let r = create_agent(f.port, &f.owner, &f.alpha, "more");
    assert_eq!(r.status, 503);
    assert_eq!(state(&f.dir), before);
    sql(&f.dir, "DROP TRIGGER broken");

    db.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let body = json!({"task": "triage", "expected_revision": 1}).to_string();
    let agent = json!({"name": "more", "expected_revision": 1}).to_string();
    let agents = format!("/api/v1/tenant-ids/{}/agents", f.alpha);
    for r in [
        get(f.port, "/v1/status", &token),
        post_json(f.port, &f.tasks(), &body, &f.owner),
        post_json(f.port, &agents, &agent, &f.owner),
        f.revoke(&f.alpha, &id, &f.owner),
    ] {
        assert_eq!(r.status, 503);
        assert!(r.head.to_lowercase().contains("retry-after:"));
    }
    db.execute_batch("ROLLBACK").unwrap();
    assert_eq!(state(&f.dir), before);
    assert_eq!(status(f.port, &token), 200);
}
