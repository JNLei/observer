//! Members of a tenant (M3, ADR-026): the operator's opt-in, creating and listing them,
//! their one grant, replacing a token, revoking for good, and the upgrade from format 9.

mod common;

use common::*;
use serde_json::{json, Value};
use std::path::Path;

const NOTHING: &str = "00000000000000000000000000000000";
const OPT_IN: &str = "member-management";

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

fn one(dir: &Path, query: &str) -> String {
    let found = column(dir, query);
    assert_eq!(found.len(), 1, "{query}");
    found[0].clone()
}

/// Everything that a refused or repeated request must leave alone.
fn state(dir: &Path) -> Vec<String> {
    column(
        dir,
        "SELECT 'tenant '||public_id||' '||policy_version FROM tenants
         UNION ALL SELECT 'grant '||id||' '||principal_id||' '||COALESCE(tenant_id,'-')
             ||' '||action||' '||resource FROM grants
         UNION ALL SELECT 'principal '||id||' '||public_id||' '||kind||' '||name||' '
             ||COALESCE(tenant_id,'-')||' '||COALESCE(disabled_at,'-') FROM principals
         UNION ALL SELECT 'member '||principal_id||' '||tenant_id||' '||name||' '
             ||COALESCE(hex(digest),'-')||' '||COALESCE(revoked_ns,'-') FROM members
         UNION ALL SELECT 'credential '||id||' '||COALESCE(revoked_ns,'-') FROM credentials
         UNION ALL SELECT 'task '||id||' '||COALESCE(ended_reason,'-') FROM agent_tasks
         UNION ALL SELECT 'grant audit '||id FROM grant_audit
         UNION ALL SELECT 'audit '||id FROM member_audit
         ORDER BY 1",
    )
}

/// The records about members, without their time.
fn audit(dir: &Path) -> Vec<String> {
    column(
        dir,
        "SELECT a.event||' '||m.name||' by '||b.name||' in '||t.name||' at '||a.policy_revision
         FROM member_audit a JOIN members m ON m.principal_id=a.member_id
         JOIN principals b ON b.id=a.actor_id JOIN tenants t ON t.id=m.tenant_id ORDER BY a.id",
    )
}

fn seen(r: Response) -> (u16, Vec<u8>) {
    (r.status, r.body)
}

fn field(r: &Response, key: &str) -> String {
    assert!(r.status < 300, "{}", String::from_utf8_lossy(&r.body));
    json_value(r)[key].as_str().unwrap().to_string()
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

struct Member {
    id: String,
    token: String,
}

/// The owner's view of one running server.
struct Api {
    port: u16,
    owner: String,
}

impl Api {
    fn get(&self, path: &str) -> Response {
        self.page(path, None)
    }

    fn page(&self, path: &str, after: Option<&str>) -> Response {
        let mut headers = vec![("authorization", bearer(&self.owner))];
        headers.extend(after.map(|after| ("x-observe-continuation", after.to_string())));
        request(self.port, "GET", path, b"", &headers)
    }

    fn post(&self, path: &str, body: Value) -> Response {
        post_json(self.port, path, &body.to_string(), &self.owner)
    }

    /// The tenant's revision, from a listing that needs no opt-in.
    fn revision(&self, tenant: &str) -> i64 {
        let v = json_value(&self.get(&format!("{}/service-accounts", base(tenant))));
        v["policy_revision"].as_i64().unwrap()
    }

    fn create_tenant(&self, name: &str) -> String {
        field(&self.post("/api/v1/tenants", json!({"tenant": name})), "id")
    }

    fn create(&self, tenant: &str, name: &str, revision: i64) -> Response {
        let body = json!({"name": name, "expected_revision": revision});
        self.post(&format!("{}/members", base(tenant)), body)
    }

    fn member(&self, tenant: &str, name: &str) -> Member {
        let r = self.create(tenant, name, self.revision(tenant));
        Member {
            id: field(&r, "id"),
            token: field(&r, "token"),
        }
    }

    /// A POST to `what` below one member.
    fn on(&self, tenant: &str, member: &str, what: &str, body: Value) -> Response {
        self.post(&format!("{}/members/{member}/{what}", base(tenant)), body)
    }

    /// Grant (`add`) or withdraw (`remove`) the right to read status, now.
    fn status_right(&self, tenant: &str, member: &str, change: &str) {
        let now = self.revision(tenant);
        let body = json!({"expected_revision": now, change: ["read_status"]});
        let r = self.on(tenant, member, "grants", body);
        assert_eq!(r.status, 200);
        assert_eq!(json_value(&r), json!({"policy_revision": now + 1}));
    }

    fn reads(&self, token: &str) -> Response {
        let auth = [("authorization", bearer(token))];
        request(self.port, "GET", "/v1/status", b"", &auth)
    }

    /// Statuses of the three things a workload can do.
    fn uses(&self, token: &str) -> [u16; 3] {
        let logs = logs_request(vec![make_log(1)], vec![]);
        let spans = traces_request(vec![make_span(1)], vec![]);
        [
            post_logs(self.port, token, logs).status,
            post_spans(self.port, token, spans).status,
            self.reads(token).status,
        ]
    }
}

/// A server with tenant alpha, whose members the owner may manage, and the token of the
/// service account `svc` there.
fn start(dir: &Path) -> (Api, ChildGuard, String, String) {
    let (port, child, owner, token, _) = start_full(dir, "full");
    let alpha = one(dir, "SELECT public_id FROM tenants");
    assert_eq!(allow(dir, OPT_IN, &alpha), (true, "ALLOWED".into()));
    (Api { port, owner }, child, alpha, token)
}

/// Every route on members needs the operator first, in each tenant. Until then it answers
/// as for a tenant that does not exist, and nothing but the command gives the right.
#[test]
fn managing_members_takes_an_opt_in_in_each_tenant() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (api, child, alpha, _) = start(&dir);
    let bravo = api.create_tenant("bravo");
    let given = "SELECT t.name||' '||p.name FROM grants g JOIN tenants t ON t.id=g.tenant_id
        JOIN principals p ON p.id=g.principal_id WHERE g.action='manage'";
    let owner = one(&dir, "SELECT name FROM principals WHERE first_owner=1");
    assert_eq!(column(&dir, given), [format!("alpha {owner}")]);
    let ann = api.member(&alpha, "ann");

    let all = |api: &Api, tenant: &str, member: &str, now: i64| {
        let at = json!({"expected_revision": now});
        let grant = json!({"expected_revision": now, "add": ["read_status"]});
        [
            seen(api.get(&format!("{}/members", base(tenant)))),
            seen(api.create(tenant, "bob", now)),
            seen(api.get(&format!("{}/members/{member}/grants", base(tenant)))),
            seen(api.on(tenant, member, "grants", grant)),
            seen(api.on(tenant, member, "replace-token", at.clone())),
            seen(api.on(tenant, member, "revoke", at)),
        ]
    };
    let before = state(&dir);
    let missing = all(&api, NOTHING, NOTHING, 1);
    assert_eq!(missing[0].0, 404);
    for answer in &missing {
        assert_eq!(answer, &missing[0]);
    }
    assert_eq!(all(&api, &bravo, &ann.id, api.revision(&bravo)), missing);
    assert_eq!(all(&api, "bravo", &ann.id, 1), missing);
    assert_eq!(state(&dir), before);

    // The command names an existing tenant and says when there is nothing to do.
    assert!(!allow(&dir, OPT_IN, NOTHING).0);
    let again = (true, "ALREADY ALLOWED".to_string());
    assert_eq!(allow(&dir, OPT_IN, &alpha), again);
    assert_eq!(state(&dir), before);

    // Neither a restart nor `init` gives it.
    crash(child);
    assert!(observe("init", &dir));
    let (port, _child) = serve_any_port(&dir);
    let api = Api { port, ..api };
    assert_eq!(all(&api, &bravo, NOTHING, api.revision(&bravo)), missing);
    assert!(allow(&dir, OPT_IN, &bravo).0);
    api.member(&bravo, "ann");
}

#[test]
fn members_are_listed_in_pages() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (api, _child, alpha, _) = start(&dir);
    let bravo = api.create_tenant("bravo");
    assert!(allow(&dir, OPT_IN, &bravo).0);
    api.member(&bravo, "elsewhere");
    let path = format!("{}/members", base(&alpha));
    let empty = json_value(&api.get(&path));
    assert_eq!(empty["members"], json!([]));
    let mut known: Vec<_> = (0..103)
        .map(|n| (api.member(&alpha, &format!("m{n}")).id, format!("m{n}")))
        .collect();
    known.sort();

    let (mut found, mut after, mut sizes) = (Vec::new(), None, Vec::new());
    loop {
        let r = api.page(&path, after.as_deref());
        assert_eq!(r.status, 200);
        let v = json_value(&r);
        assert_eq!(v["policy_revision"], api.revision(&alpha));
        let page = v["members"].as_array().unwrap();
        sizes.push(page.len());
        for m in page {
            assert_eq!(m.as_object().unwrap().len(), 3, "{m}");
            assert_eq!(m["state"], "active");
            let text = |key: &str| m[key].as_str().unwrap().to_string();
            found.push((text("id"), text("name")));
        }
        after = r.head.lines().find_map(|line| {
            let (name, value) = line.split_once(": ")?;
            (name.eq_ignore_ascii_case("x-observe-continuation")).then(|| value.trim().to_string())
        });
        if after.is_none() {
            break;
        }
    }
    assert_eq!(found, known);
    assert_eq!(sizes, [100, 3]);
    assert_eq!(api.page(&path, Some("nonsense")).status, 400);
}

/// A new member can do nothing. It can be given one thing, to read its tenant's status,
/// which ends with the grant. It never sends telemetry or manages anything.
#[test]
fn a_member_reads_status_only_while_granted() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (api, _child, alpha, service) = start(&dir);
    assert!(allow_agent_tasks(&dir, &alpha).0);
    let agent = field(&create_agent(api.port, &api.owner, &alpha, "triage"), "id");
    let now = api.revision(&alpha);
    let r = api.create(&alpha, "ann", now);
    assert_eq!(r.status, 201);
    let ann = Member {
        id: field(&r, "id"),
        token: field(&r, "token"),
    };
    let created = json!({"id": ann.id, "name": "ann", "state": "active",
        "policy_revision": now + 1, "token": ann.token});
    assert_eq!(json_value(&r), created);
    let bob = api.member(&alpha, "bob");
    let grants = format!("{}/members/{}/grants", base(&alpha), ann.id);
    let held = json!({"policy_revision": now + 2, "state": "active", "grants": []});
    assert_eq!(json_value(&api.get(&grants)), held);
    assert_eq!(api.uses(&ann.token), [401, 401, 403]);

    // Any other right is refused, also beside the one that is possible.
    let before = state(&dir);
    let now = api.revision(&alpha);
    for wanted in [
        json!(["ingest_logs"]),
        json!(["read_status", "ingest_spans"]),
        json!(["manage_members"]),
        json!([]),
    ] {
        let body = json!({"expected_revision": now, "add": wanted});
        assert_eq!(api.on(&alpha, &ann.id, "grants", body).status, 400);
    }
    let body = json!({"expected_revision": now, "remove": ["ingest_logs"]});
    assert_eq!(api.on(&alpha, &ann.id, "grants", body).status, 400);
    let body = json!({"expected_revision": now - 1, "add": ["read_status"]});
    assert_eq!(api.on(&alpha, &ann.id, "grants", body).status, 409);
    assert_eq!(state(&dir), before);

    api.status_right(&alpha, &ann.id, "add");
    assert_eq!(api.uses(&ann.token), [401, 401, 200]);
    assert_eq!(
        json_value(&api.get(&grants))["grants"],
        json!(["read_status"])
    );
    // The same answer as for a service account and an agent's task.
    let body = json!({"task": "check", "expected_revision": api.revision(&alpha)});
    let task = api.post(&format!("{}/agents/{agent}/tasks", base(&alpha)), body);
    let task = field(&task, "token");
    let statuses = [&ann.token, &service, &task].map(|t| json_value(&api.reads(t)));
    for other in &statuses {
        assert_eq!(other["tenant"], statuses[0]["tenant"]);
        assert_eq!(other["signals"], statuses[0]["signals"]);
    }
    assert_eq!(api.uses(&bob.token), [401, 401, 403]);

    // It is no owner: it can neither look, nor change, nor hand its right on.
    let before = state(&dir);
    let as_ann = Api {
        port: api.port,
        owner: ann.token.clone(),
    };
    let now = api.revision(&alpha);
    let at = json!({"expected_revision": now});
    for refused in [
        as_ann.get("/api/v1/tenants"),
        as_ann.get(&format!("{}/members", base(&alpha))),
        as_ann.get(&grants),
        as_ann.create(&alpha, "eve", now),
        as_ann.on(&alpha, &ann.id, "replace-token", at.clone()),
        as_ann.on(&alpha, &bob.id, "revoke", at.clone()),
        as_ann.on(
            &alpha,
            &bob.id,
            "grants",
            json!({"expected_revision": now, "add": ["read_status"]}),
        ),
        as_ann.post(
            &format!("{}/agents/{agent}/tasks", base(&alpha)),
            json!({"task": "check", "expected_revision": now}),
        ),
    ] {
        assert_eq!(refused.status, 403);
    }
    assert_eq!(state(&dir), before);

    api.status_right(&alpha, &ann.id, "remove");
    assert_eq!(api.uses(&ann.token), [401, 401, 403]);
    assert_eq!(api.uses(&service), [200, 200, 200]);
    // Its grants are audited like any other.
    let records = "SELECT a.change||' '||p.name||' '||a.action||':'||a.resource
        FROM grant_audit a JOIN principals p ON p.id=a.principal_id WHERE p.name='ann'";
    assert_eq!(column(&dir, records).len(), 2);
}

/// A new token takes over at once, with the grants of the old one, which is dead.
#[test]
fn a_replaced_token_is_dead_at_once() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (api, child, alpha, service) = start(&dir);
    let [ann, bob] = ["ann", "bob"].map(|name| api.member(&alpha, name));
    for member in [&ann, &bob] {
        api.status_right(&alpha, &member.id, "add");
    }
    let now = api.revision(&alpha);
    let before = state(&dir);
    let replace = |now: i64| {
        api.on(
            &alpha,
            &ann.id,
            "replace-token",
            json!({"expected_revision": now}),
        )
    };
    for stale in [now - 1, now + 1] {
        assert_eq!(replace(stale).status, 409);
    }
    assert_eq!(state(&dir), before);
    let r = replace(now);
    assert_eq!(r.status, 201);
    let token = field(&r, "token");
    assert_eq!(
        json_value(&r),
        json!({"token": token, "policy_revision": now + 1})
    );
    assert_eq!(replace(now).status, 409, "a repeat cannot replace it again");
    let check = |api: &Api| {
        assert_eq!(api.uses(&ann.token), [401, 401, 401]);
        assert_eq!(api.uses(&token), [401, 401, 200]);
        assert_eq!(api.uses(&bob.token), [401, 401, 200]);
        assert_eq!(api.uses(&service), [200, 200, 200]);
    };
    check(&api);
    crash(child);
    let (port, _child) = serve_any_port(&dir);
    check(&Api { port, ..api });
}

/// Revoking ends a member's access for good: across a restart, `init` and an owner
/// recovery, and also for its name.
#[test]
fn a_revoked_member_is_over_for_good() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (mut api, child, alpha, service) = start(&dir);
    let [ann, bob] = ["ann", "bob"].map(|name| api.member(&alpha, name));
    for member in [&ann, &bob] {
        api.status_right(&alpha, &member.id, "add");
    }
    let now = api.revision(&alpha);
    let revoke = |api: &Api, now: i64| {
        let r = api.on(&alpha, &ann.id, "revoke", json!({"expected_revision": now}));
        (r.status, json_value(&r))
    };
    assert_eq!(revoke(&api, now - 1).0, 409);
    assert_eq!(api.uses(&ann.token), [401, 401, 200]);
    let done = (200, json!({"policy_revision": now + 1, "state": "revoked"}));
    assert_eq!(revoke(&api, now), done);
    let after = state(&dir);

    let check = |api: &Api| {
        // A repeat says the same and changes nothing, whatever revision it names.
        for revision in [now, now + 1, 0] {
            assert_eq!(revoke(api, revision), done);
        }
        assert_eq!(api.uses(&ann.token), [401, 401, 401]);
        assert_eq!(api.uses(&bob.token), [401, 401, 200]);
        assert_eq!(api.uses(&service), [200, 200, 200]);
        let at = json!({"expected_revision": now + 1});
        let grant = |change: &str| json!({"expected_revision": now + 1, change: ["read_status"]});
        for (what, body) in [
            ("replace-token", at),
            ("grants", grant("add")),
            ("grants", grant("remove")),
        ] {
            assert_eq!(api.on(&alpha, &ann.id, what, body).status, 409);
        }
        assert_eq!(api.create(&alpha, "ann", now + 1).status, 409);
        let v = json_value(&api.get(&format!("{}/members/{}/grants", base(&alpha), ann.id)));
        assert_eq!(v["state"], "revoked");
        let v = json_value(&api.get(&format!("{}/members", base(&alpha))));
        let mut listed = v["members"].as_array().unwrap().iter();
        let entry = json!({"id": ann.id, "name": "ann", "state": "revoked"});
        assert_eq!(listed.find(|m| m["id"] == *ann.id), Some(&entry));
    };
    check(&api);
    assert_eq!(state(&dir), after);

    crash(child);
    assert!(observe("init", &dir));
    let (port, child) = serve_any_port(&dir);
    api.port = port;
    check(&api);
    assert_eq!(state(&dir), after);

    assert!(observe("recover-owner", &dir));
    let ticket = std::fs::read_to_string(dir.join("bootstrap.token")).unwrap();
    let r = post_json(port, "/api/v1/bootstrap", "", ticket.trim());
    let old = std::mem::replace(&mut api.owner, field(&r, "token"));
    check(&api);
    let gone = Api { port, owner: old };
    assert_eq!(revoke(&gone, now).0, 403);
    crash(child);

    // The database refuses to bring it back too, or to move or remove a member.
    let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    for change in [
        "UPDATE members SET digest=x'00', revoked_ns=NULL WHERE name='ann'",
        "UPDATE members SET name='x' WHERE name='bob'",
        "UPDATE members SET tenant_id=tenant_id+1 WHERE name='bob'",
        "DELETE FROM members",
        "DELETE FROM member_audit",
        "UPDATE member_audit SET event='create'",
        "INSERT INTO members(principal_id,tenant_id,name,digest)
             SELECT id,1,'owner',x'01' FROM principals WHERE first_owner=1",
        "INSERT INTO members(principal_id,tenant_id,name,digest)
             SELECT id,1,'svc',x'01' FROM principals WHERE kind='service_account'",
    ] {
        assert!(db.execute(change, []).is_err(), "{change}");
    }
}

/// A member is found only as a member, in its own tenant. Everything else looks the same
/// as nothing at all.
#[test]
fn a_route_names_one_member_of_its_tenant() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (api, _child, alpha, _) = start(&dir);
    let bravo = api.create_tenant("bravo");
    assert!(allow(&dir, OPT_IN, &bravo).0);
    assert!(allow_agent_tasks(&dir, &alpha).0);
    let agent = field(&create_agent(api.port, &api.owner, &alpha, "triage"), "id");
    let id = |of: &str| {
        one(
            &dir,
            &format!("SELECT public_id FROM principals WHERE {of}"),
        )
    };
    let account = id("kind='service_account'");
    let owner = id("first_owner=1");
    let ann = api.member(&alpha, "ann");
    // The same name in another tenant is another human.
    let other = api.member(&bravo, "ann");
    assert_ne!(ann.id, other.id);
    api.status_right(&bravo, &other.id, "add");
    assert_eq!(api.uses(&other.token), [401, 401, 200]);
    assert_eq!(api.uses(&ann.token), [401, 401, 403]);

    let before = state(&dir);
    let now = api.revision(&alpha);
    let at = json!({"expected_revision": now});
    let grant = json!({"expected_revision": now, "add": ["read_status"]});
    let missing = seen(api.on(&alpha, NOTHING, "revoke", at.clone()));
    assert_eq!(missing.0, 404);
    for id in [NOTHING, &other.id, &agent, &account, &owner, "ann", "%00"] {
        for (what, body) in [("revoke", &at), ("replace-token", &at), ("grants", &grant)] {
            let answer = seen(api.on(&alpha, id, what, body.clone()));
            assert_eq!(answer, missing, "{what} {id}");
        }
        let grants = format!("{}/members/{id}/grants", base(&alpha));
        assert_eq!(seen(api.get(&grants)), missing, "{id}");
    }
    // Nor do the routes for the other kinds find a member.
    for path in ["service-accounts", "agents"] {
        assert!(allow(&dir, "agent-disable", &alpha).0);
        assert!(allow(&dir, "service-account-disable", &alpha).0);
        let path = format!("{}/{path}/{}/disable", base(&alpha), ann.id);
        let body = json!({"expected_revision": api.revision(&alpha)});
        assert_eq!(seen(api.post(&path, body)), missing);
    }
    let rest = |state: Vec<String>| -> Vec<String> {
        let kept = |s: &String| s.starts_with("member") || s.starts_with("audit");
        state.into_iter().filter(kept).collect()
    };
    assert_eq!(rest(state(&dir)), rest(before));

    // Malformed requests change nothing.
    let before = state(&dir);
    let now = api.revision(&alpha);
    for body in [
        json!({}),
        json!({"expected_revision": "1"}),
        json!({"expected_revision": now, "token": "chosen"}),
    ] {
        for what in ["revoke", "replace-token"] {
            assert_eq!(api.on(&alpha, &ann.id, what, body.clone()).status, 400);
        }
    }
    assert_eq!(api.create(&alpha, "", now).status, 400);
    assert_eq!(api.create(&alpha, "ann", now).status, 409);
    assert_eq!(api.create(&alpha, "bob", now - 1).status, 409);
    assert_eq!(state(&dir), before);
}

/// Each change is recorded with its actor and revision, or not made. No token is stored,
/// and none reaches the server's output.
#[test]
fn changes_are_recorded_without_tokens_or_not_made() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (api, child, alpha, _) = start(&dir);
    crash(child);
    let log = root.0.join("stderr");
    let port = free_port();
    let child = spawn_serve(&dir, port, Some(&log));
    wait_connect(port);
    let api = Api { port, ..api };
    let ann = api.member(&alpha, "ann");
    api.status_right(&alpha, &ann.id, "add");
    let now = api.revision(&alpha);
    let at = json!({"expected_revision": now});

    // Without its record, no change happens and no token is returned.
    sql(
        &dir,
        "CREATE TRIGGER broken BEFORE INSERT ON member_audit
             BEGIN SELECT RAISE(ABORT,'no'); END;
         CREATE TRIGGER broken_grant BEFORE INSERT ON grant_audit
             BEGIN SELECT RAISE(ABORT,'no'); END;",
    );
    let before = state(&dir);
    let withdraw = json!({"expected_revision": now, "remove": ["read_status"]});
    for r in [
        api.create(&alpha, "bob", now),
        api.on(&alpha, &ann.id, "replace-token", at.clone()),
        api.on(&alpha, &ann.id, "revoke", at.clone()),
        api.on(&alpha, &ann.id, "grants", withdraw),
    ] {
        assert_eq!(r.status, 503);
        assert!(!String::from_utf8_lossy(&r.body).contains("token"));
    }
    assert_eq!(state(&dir), before);
    assert_eq!(api.uses(&ann.token), [401, 401, 200]);
    sql(&dir, "DROP TRIGGER broken; DROP TRIGGER broken_grant;");

    let replaced = field(&api.on(&alpha, &ann.id, "replace-token", at), "token");
    let at = json!({"expected_revision": now + 1});
    assert_eq!(api.on(&alpha, &ann.id, "revoke", at).status, 200);
    let owner = one(&dir, "SELECT name FROM principals WHERE first_owner=1");
    // The grant to `ann` came between the first two.
    let records = [
        ("create", now - 1),
        ("replace_token", now + 1),
        ("revoke", now + 2),
    ];
    let expected = records.map(|(event, at)| format!("{event} ann by {owner} in alpha at {at}"));
    assert_eq!(audit(&dir), expected);
    assert_eq!(
        one(
            &dir,
            "SELECT count(*)||'' FROM members WHERE digest IS NULL"
        ),
        "1"
    );
    crash(child);

    for token in [&ann.token, &replaced] {
        for file in std::fs::read_dir(&dir).unwrap() {
            let path = file.unwrap().path();
            if path.is_file() {
                let bytes = std::fs::read(&path).unwrap();
                let found = bytes.windows(token.len()).any(|w| w == token.as_bytes());
                assert!(!found, "a token is in {path:?}");
            }
        }
        let printed = std::fs::read_to_string(&log).unwrap();
        assert!(!printed.contains(token.as_str()));
    }
}

/// A status that was being read while its member lost the access is not released.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_status_read_is_withheld_if_access_ends_meanwhile() {
    use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};
    use observer_observe::{ingest, ingest::App, Config};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    for (what, expected) in [
        ("nothing", 200),
        ("withdraw", 403),
        ("replace-token", 401),
        ("revoke", 401),
    ] {
        let root = TempDir::new();
        let dir = root.0.join("state");
        let (api, child, alpha, _) = start(&dir);
        let ann = api.member(&alpha, "ann");
        api.status_right(&alpha, &ann.id, "add");
        let now = api.revision(&alpha);
        crash(child);

        let marks = TempDir::new();
        let pause =
            FailpointConfig::at(Failpoint::StatusMidSnapshot, 1).with_barrier(marks.0.clone());
        let app = App::open_with_failpoint(&dir, Config::default(), Some(pause), None).unwrap();
        let app = Arc::new(app);
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(ingest::serve(listener, app.clone()));
        let work = tokio::task::spawn_blocking(move || {
            let reading = std::thread::spawn({
                let token = ann.token.clone();
                move || {
                    let auth = [("authorization", bearer(&token))];
                    request(port, "GET", "/v1/status", b"", &auth)
                }
            });
            let until = Instant::now() + Duration::from_secs(5);
            while !marks.0.join("status_mid_snapshot.reached").exists() {
                assert!(Instant::now() < until, "the status was never being read");
                std::thread::sleep(Duration::from_millis(1));
            }
            let api = Api { port, ..api };
            let at = json!({"expected_revision": now});
            match what {
                "nothing" => (),
                "withdraw" => api.status_right(&alpha, &ann.id, "remove"),
                _ => assert!(api.on(&alpha, &ann.id, what, at).status < 300),
            }
            std::fs::write(marks.0.join("status_mid_snapshot.release"), b"").unwrap();
            let r = reading.join().unwrap();
            assert_eq!(r.status, expected, "{what}");
            let body = String::from_utf8_lossy(&r.body).into_owned();
            assert_eq!(body.contains("signals"), expected == 200, "{what}");
        });
        work.await.unwrap();
    }
}

/// The upgrade from format 9 keeps every id and state, gives nobody a right and ends
/// running tasks. It is made whole or not at all, and not beside a server.
#[test]
fn upgrading_keeps_ids_and_states_and_gives_no_right() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, child, owner, service, _) = start_full(&dir, "full");
    let api = Api { port, owner };
    let alpha = one(&dir, "SELECT public_id FROM tenants");
    assert!(allow_agent_tasks(&dir, &alpha).0);
    let agent = field(&create_agent(port, &api.owner, &alpha, "triage"), "id");
    let issue = |api: &Api| {
        let body = json!({"task": "check", "expected_revision": api.revision(&alpha)});
        api.post(&format!("{}/agents/{agent}/tasks", base(&alpha)), body)
    };
    let task = field(&issue(&api), "token");
    crash(child);
    sql(
        &dir,
        "UPDATE sqlite_sequence SET seq=2000 WHERE name='grants'",
    );
    let schema = "SELECT name||' '||COALESCE(sql,'') FROM sqlite_master ORDER BY 1";
    let version = "SELECT ''||user_version FROM pragma_user_version";
    let current = column(&dir, schema);
    sql(&dir, &format!("{TO_FORMAT_10}{TO_FORMAT_9}"));
    assert_eq!(one(&dir, version), "9");
    assert!(!column(&dir, schema).join(" ").contains("member"));
    let known = "SELECT 'tenant '||id||public_id||policy_version||capture FROM tenants
        UNION ALL SELECT 'principal '||id||public_id||kind||name||COALESCE(tenant_id,'-')
            ||COALESCE(disabled_at,'-')||first_owner FROM principals
        UNION ALL SELECT 'credential '||id||public_id||hex(digest)||COALESCE(revoked_ns,'-')
            FROM credentials
        UNION ALL SELECT 'grant '||id||principal_id||COALESCE(tenant_id,'-')||action||resource
            FROM grants
        UNION ALL SELECT 'grant audit '||id||at_ns FROM grant_audit
        UNION ALL SELECT 'principal audit '||id||at_ns FROM principal_audit
        UNION ALL SELECT 'bootstrap audit '||id||event FROM bootstrap_audit
        UNION ALL SELECT 'owner '||hex(owner_digest) FROM meta
        UNION ALL SELECT 'key '||name||seq FROM sqlite_sequence WHERE name<>'task_audit'
        ORDER BY 1";
    let before = column(&dir, known);
    let running = "SELECT count(*)||'' FROM agent_tasks WHERE ended_ns IS NULL";

    let refused = |op: &str| {
        assert!(!observe(op, &dir), "{op}");
        assert_eq!(one(&dir, version), "9");
        assert_eq!(column(&dir, known), before);
        assert_eq!(one(&dir, running), "1");
    };
    let lock = std::fs::File::open(dir.join("server.lock")).unwrap();
    lock.try_lock().unwrap();
    refused("init");
    refused("recover-owner");
    assert!(!allow(&dir, OPT_IN, &alpha).0);
    drop(lock);
    // The last steps fail, after the grants were rebuilt.
    sql(
        &dir,
        "CREATE TRIGGER member_audit_unchanged AFTER DELETE ON meta BEGIN SELECT 1; END;",
    );
    refused("init");
    refused("serve");
    sql(&dir, "DROP TRIGGER member_audit_unchanged");

    for _ in 0..2 {
        assert!(observe("init", &dir));
        assert_eq!(one(&dir, version), "11");
        assert_eq!(column(&dir, known), before);
        assert_eq!(column(&dir, schema), current);
    }
    let reasons = "SELECT ended_reason FROM agent_tasks";
    assert_eq!(column(&dir, reasons), ["upgrade"]);
    let broken = "SELECT \"table\" FROM pragma_foreign_key_check";
    assert_eq!(column(&dir, broken), Vec::<String>::new());

    let (port, _child) = serve_any_port(&dir);
    let api = Api { port, ..api };
    assert_eq!(api.uses(&service), [200, 200, 200]);
    assert_eq!(api.uses(&task), [401, 401, 401]);
    assert_eq!(api.uses(&field(&issue(&api), "token")), [401, 401, 200]);
    assert_eq!(api.get(&format!("{}/members", base(&alpha))).status, 404);
    assert!(allow(&dir, OPT_IN, &alpha).0);
    let first = "SELECT ''||id FROM grants WHERE action='manage'";
    assert_eq!(one(&dir, first), "2001", "no key is given twice");
    // The rules on grants still apply.
    let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    assert!(db.execute("UPDATE grants SET action='read'", []).is_err());
    let ann = api.member(&alpha, "ann");
    api.status_right(&alpha, &ann.id, "add");
    assert_eq!(api.uses(&ann.token), [401, 401, 200]);
}
