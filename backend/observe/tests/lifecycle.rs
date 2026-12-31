//! Listing agents, and disabling agents and service accounts for good (M3, ADR-026):
//! the operator's opt-ins, the routes, the order against commits, the holds that follow
//! and their repair, and the upgrade from format 8.

mod common;

use common::*;
use observer_ingest_log::{Batch, BatchState, ErrorKind, IngestLog, SqliteLog};
use observer_observe::authority::Capture;
use observer_observe::ingest::App;
use observer_observe::{consumer, Config, Error, Key};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const NOTHING: &str = "00000000000000000000000000000000";
const OPT_INS: [&str; 3] = [
    "agent-discovery",
    "agent-disable",
    "service-account-disable",
];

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
        "SELECT 'tenant '||public_id||' '||policy_version||' '||capture FROM tenants
         UNION ALL SELECT 'grant '||id||' '||principal_id||' '||COALESCE(tenant_id,'-')
             ||' '||action||' '||resource FROM grants
         UNION ALL SELECT 'principal '||id||' '||public_id||' '||kind||' '||name||' '
             ||COALESCE(tenant_id,'-')||' '||COALESCE(disabled_at,'-') FROM principals
         UNION ALL SELECT 'credential '||id||' '||public_id||' '||COALESCE(revoked_ns,'-')
             FROM credentials
         UNION ALL SELECT 'task '||id||' '||COALESCE(ended_reason,'-') FROM agent_tasks
         UNION ALL SELECT 'task audit '||id FROM task_audit
         UNION ALL SELECT 'grant audit '||id FROM grant_audit
         UNION ALL SELECT 'audit '||id FROM principal_audit
         ORDER BY 1",
    )
}

/// The records of disabling, without their time.
fn audit(dir: &Path) -> Vec<String> {
    column(
        dir,
        "SELECT a.event||' '||p.kind||' '||p.name||' by '||b.name||' in '||t.name||' at '
             ||a.policy_revision
         FROM principal_audit a JOIN principals p ON p.id=a.principal_id
         JOIN principals b ON b.id=a.actor_id JOIN tenants t ON t.id=a.tenant_id ORDER BY a.id",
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

    fn revision(&self, tenant: &str) -> i64 {
        let v = json_value(&self.get(&format!("{}/service-accounts", base(tenant))));
        v["policy_revision"].as_i64().unwrap()
    }

    fn create_tenant(&self, name: &str) -> String {
        field(&self.post("/api/v1/tenants", json!({"tenant": name})), "id")
    }

    /// Id and token of a new credential for `service`.
    fn issue(&self, tenant: &str, service: &str) -> Response {
        let body = json!({"service": service, "permissions": ["ingest_logs", "ingest_spans"]});
        self.post(&format!("/api/v1/tenants/{tenant}/credentials"), body)
    }

    fn agent(&self, tenant: &str, name: &str) -> String {
        field(&create_agent(self.port, &self.owner, tenant, name), "id")
    }

    fn task(&self, tenant: &str, agent: &str) -> Response {
        let body = json!({"task": "check", "expected_revision": self.revision(tenant)});
        self.post(&format!("{}/agents/{agent}/tasks", base(tenant)), body)
    }

    fn disable(&self, tenant: &str, kind: &str, id: &str, revision: i64) -> Response {
        let path = format!("{}/{kind}/{id}/disable", base(tenant));
        self.post(&path, json!({"expected_revision": revision}))
    }

    /// Statuses of the three things a workload can do.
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

fn base(tenant: &str) -> String {
    format!("/api/v1/tenant-ids/{tenant}")
}

fn tenant_id(dir: &Path, name: &str) -> String {
    one(
        dir,
        &format!("SELECT public_id FROM tenants WHERE name='{name}'"),
    )
}

fn account_id(dir: &Path, name: &str) -> String {
    let query = "SELECT public_id FROM principals WHERE kind='service_account'";
    one(dir, &format!("{query} AND name='{name}'"))
}

/// A server with tenant alpha, its service account `svc` and that one's token.
fn start(dir: &Path) -> (Api, ChildGuard, String, String) {
    let (port, child, owner, token, _) = start_full(dir, "full");
    (Api { port, owner }, child, tenant_id(dir, "alpha"), token)
}

/// Each command gives one right in one tenant. Without it the route answers as for a
/// tenant that does not exist, and neither creating nor restarting anything gives it.
#[test]
fn each_right_takes_its_own_opt_in_in_each_tenant() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (api, child, alpha, _) = start(&dir);
    let bravo = api.create_tenant("bravo");
    for tenant in [&alpha, &bravo] {
        assert!(allow_agent_tasks(&dir, tenant).0);
        api.agent(tenant, "triage");
    }
    let agents = |tenant: &str| {
        let query = "SELECT p.public_id FROM principals p JOIN tenants t ON t.id=p.tenant_id";
        one(
            &dir,
            &format!("{query} WHERE p.kind='agent' AND t.public_id='{tenant}'"),
        )
    };
    let account = account_id(&dir, "svc");
    // What each route answers now, at a stale revision so that nothing is disabled.
    let routes = |api: &Api, tenant: &str| {
        [
            api.get(&format!("{}/agents", base(tenant))).status,
            api.disable(tenant, "agents", &agents(tenant), 0).status,
            api.disable(tenant, "service-accounts", &account, 0).status,
        ]
    };
    let new = "SELECT count(*)||'' FROM grants WHERE action='disable' OR
        (action='discover' AND resource='agents')";
    assert_eq!(one(&dir, new), "0");
    let missing = seen(api.get(&format!("{}/agents", base(NOTHING))));
    assert_eq!(seen(api.get(&format!("{}/agents", base(&alpha)))), missing);
    assert_eq!(routes(&api, &alpha), [404; 3]);

    let mut open = [404; 3];
    for (i, what) in OPT_INS.iter().enumerate() {
        let revision = api.revision(&alpha);
        assert_eq!(allow(&dir, what, &alpha), (true, "ALLOWED".into()));
        assert!(api.revision(&alpha) > revision);
        open[i] = [200, 409, 409][i];
        assert_eq!(routes(&api, &alpha), open, "{what}");
        assert_eq!(routes(&api, &bravo), [404; 3], "{what}");
        let before = state(&dir);
        assert_eq!(allow(&dir, what, &alpha), (true, "ALREADY ALLOWED".into()));
        assert!(!allow(&dir, what, NOTHING).0 && !allow(&dir, what, "alpha").0);
        assert_eq!(state(&dir), before);
    }
    let records = "SELECT a.source||' '||p.name||' '||a.change||' '||a.action||':'||a.resource
        FROM grant_audit a JOIN principals p ON p.id=a.principal_id
        ORDER BY a.id DESC LIMIT 3";
    assert_eq!(
        column(&dir, records),
        [
            "operator owner add disable:service_accounts",
            "operator owner add disable:agents",
            "operator owner add discover:agents",
        ]
    );

    // Neither a new tenant, a restart, `init` nor recovery adds one or takes one away.
    let charlie = api.create_tenant("charlie");
    assert_eq!(one(&dir, new), "3");
    let list = format!("{}/agents", base(&charlie));
    assert_eq!(seen(api.get(&list)), missing);
    crash(child);
    assert!(observe("init", &dir) && observe("recover-owner", &dir));
    let (port, _child) = serve_any_port(&dir);
    let ticket = std::fs::read_to_string(dir.join("bootstrap.token")).unwrap();
    let r = post_json(port, "/api/v1/bootstrap", "", ticket.trim());
    let owner = field(&r, "token");
    let api = Api { port, owner };
    assert_eq!(routes(&api, &alpha), open);
    assert_eq!(routes(&api, &bravo), [404; 3]);
    // Only an active owner gets one.
    sql(
        &dir,
        "UPDATE principals SET disabled_at=1 WHERE first_owner=1",
    );
    assert!(!allow(&dir, OPT_INS[0], &bravo).0);
}

/// Every agent of one tenant is on exactly one page, disabled ones too, and nothing else
/// is. Pages are decided one by one.
#[test]
fn agents_are_listed_in_pages() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (api, _child, alpha, service) = start(&dir);
    let bravo = api.create_tenant("bravo");
    for tenant in [&alpha, &bravo] {
        assert!(allow_agent_tasks(&dir, tenant).0 && allow(&dir, OPT_INS[0], tenant).0);
    }
    let path = format!("{}/agents", base(&alpha));
    let r = json_value(&api.get(&path));
    let empty = json!({"agents": [], "policy_revision": api.revision(&alpha)});
    assert_eq!(r, empty);

    let first = api.agent(&alpha, "svc");
    let other = api.agent(&bravo, "svc");
    let entry = json!({"id": first, "name": "svc", "state": "active"});
    assert_eq!(json_value(&api.get(&path))["agents"], json!([entry]));
    sql(
        &dir,
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<249)
         INSERT INTO principals(public_id,kind,tenant_id,name,disabled_at)
             SELECT lower(hex(randomblob(16))),'agent',1,'a'||i,iif(i%2,1,NULL) FROM n",
    );
    let known = "SELECT public_id||' '||name||iif(disabled_at,' disabled',' active')
        FROM principals WHERE kind='agent' AND tenant_id=1 ORDER BY public_id";
    let (mut found, mut sizes, mut after) = (Vec::new(), Vec::new(), None::<String>);
    loop {
        let r = api.page(&path, after.as_deref());
        assert_eq!(r.status, 200);
        let v = json_value(&r);
        assert_eq!(v["policy_revision"], api.revision(&alpha));
        let page = v["agents"].as_array().unwrap();
        sizes.push(page.len());
        for a in page {
            let text = |key: &str| a[key].as_str().unwrap().to_string();
            assert_eq!(a.as_object().unwrap().len(), 3);
            found.push(format!("{} {} {}", text("id"), text("name"), text("state")));
        }
        let mut head = r.head.lines();
        after = head.find_map(|l| Some(l.strip_prefix("x-observe-continuation: ")?.to_string()));
        if after.is_none() {
            break;
        }
    }
    assert_eq!(sizes, [100, 100, 50]);
    assert_eq!(found, column(&dir, known));
    assert!(!found.iter().any(|a| a.contains(&other)));

    // A position from elsewhere is only a position; a malformed one is refused.
    assert_eq!(api.page(&path, Some(&other)).status, 200);
    for bad in ["", "x", &other[1..]] {
        assert_eq!(api.page(&path, Some(bad)).status, 400, "{bad:?}");
    }
    let task = field(&api.task(&alpha, &first), "token");
    for token in [&service, &task] {
        let auth = [("authorization", bearer(token))];
        assert_eq!(request(api.port, "GET", &path, b"", &auth).status, 403);
    }
    // The right withdrawn between two pages applies to the next.
    sql(
        &dir,
        "DELETE FROM grants WHERE resource='agents' AND action='discover' AND tenant_id=1",
    );
    let hidden = seen(api.page(&path, Some(&other)));
    assert_eq!(hidden.0, 404);
    let missing = format!("{}/agents", base(NOTHING));
    assert_eq!(hidden, seen(api.page(&missing, Some(&other))));
}

/// What a caller cannot reach looks like nothing at all, and no refusal changes anything.
#[test]
fn a_disable_names_one_active_principal_of_its_tenant_and_kind() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (api, _child, alpha, service) = start(&dir);
    let bravo = api.create_tenant("bravo");
    for tenant in [&alpha, &bravo] {
        assert!(allow_agent_tasks(&dir, tenant).0);
        for what in OPT_INS {
            assert!(allow(&dir, what, tenant).0);
        }
    }
    let agent = api.agent(&alpha, "triage");
    let other_agent = api.agent(&bravo, "triage");
    let account = account_id(&dir, "svc");
    let other_account = field(&api.issue("bravo", "other"), "principal");
    let owner = one(&dir, "SELECT public_id FROM principals WHERE first_owner=1");
    let task = field(&api.task(&alpha, &agent), "token");
    let now = api.revision(&alpha);
    let before = state(&dir);

    for revision in [now, api.revision(&bravo), 0] {
        let missing = seen(api.disable(&alpha, "agents", NOTHING, revision));
        assert_eq!(missing.0, 404);
        for (tenant, kind, id) in [
            // Another tenant's.
            (&alpha, "agents", &other_agent),
            (&alpha, "service-accounts", &other_account),
            (&bravo, "agents", &agent),
            (&bravo, "service-accounts", &account),
            // Another kind.
            (&alpha, "agents", &account),
            (&alpha, "service-accounts", &agent),
            (&alpha, "agents", &owner),
            (&alpha, "service-accounts", &owner),
            // Names are not identifiers.
            (&alpha, "agents", &"triage".to_string()),
            (&"alpha".to_string(), "agents", &agent),
            (&NOTHING.to_string(), "agents", &agent),
            (&NOTHING.to_string(), "service-accounts", &account),
        ] {
            let r = seen(api.disable(tenant, kind, id, revision));
            assert_eq!(r, missing, "{tenant} {kind} {id}");
        }
    }
    for (kind, id) in [("agents", &agent), ("service-accounts", &account)] {
        for stale in [0, now - 1, now + 1, -1, i64::MAX] {
            assert_eq!(api.disable(&alpha, kind, id, stale).status, 409);
        }
        let path = format!("{}/{kind}/{id}/disable", base(&alpha));
        let body = json!({"expected_revision": now});
        for wrong in [
            json!({}),
            json!({"expected_revision": "1"}),
            json!({"expected_revision": now, "force": true}),
            json!({"expected_revision": now, "state": "active"}),
        ] {
            assert_eq!(api.post(&path, wrong).status, 400);
        }
        for token in [&service, &task] {
            let r = post_json(api.port, &path, &body.to_string(), token);
            assert_eq!(r.status, 403);
        }
        // There is no way back, and no deletion.
        let enable = path.replace("/disable", "/enable");
        assert_eq!(api.post(&enable, body).status, 404);
        for path in [&path, path.strip_suffix("/disable").unwrap()] {
            assert_eq!(delete_json(api.port, path, &api.owner).status, 404);
        }
    }
    assert_eq!(state(&dir), before);
    // A disabled owner disables nobody.
    let owner = "UPDATE principals SET disabled_at=1 WHERE first_owner=1";
    sql(&dir, owner);
    let now = one(
        &dir,
        "SELECT ''||policy_version FROM tenants WHERE name='alpha'",
    );
    let now = now.parse().unwrap();
    assert_eq!(api.disable(&alpha, "agents", &agent, now).status, 403);
}

/// Disabling an agent ends its tasks and leaves everything else alone.
#[test]
fn a_disabled_agent_is_over_for_good() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (api, child, alpha, service) = start(&dir);
    assert!(allow_agent_tasks(&dir, &alpha).0);
    for what in &OPT_INS[..2] {
        assert!(allow(&dir, what, &alpha).0);
    }
    let [agent, other] = ["triage", "other"].map(|name| api.agent(&alpha, name));
    let tasks = [&agent, &agent, &other].map(|a| field(&api.task(&alpha, a), "token"));
    for task in &tasks {
        assert_eq!(api.uses(task), [401, 401, 200]);
    }

    // What cannot be recorded does not happen.
    let now = api.revision(&alpha);
    let before = state(&dir);
    sql(
        &dir,
        "CREATE TRIGGER broken BEFORE INSERT ON principal_audit
             BEGIN SELECT RAISE(ABORT,'broken'); END;",
    );
    assert_eq!(api.disable(&alpha, "agents", &agent, now).status, 503);
    sql(&dir, "DROP TRIGGER broken");
    assert_eq!(state(&dir), before);

    let r = api.disable(&alpha, "agents", &agent, now);
    assert_eq!(r.status, 200);
    let v = json_value(&r);
    let next = api.revision(&alpha);
    assert_eq!(v, json!({"policy_revision": next, "state": "disabled"}));
    assert_eq!(next, now + 1);
    let recorded = [format!("disable agent triage by owner in alpha at {next}")];
    assert_eq!(audit(&dir), recorded);
    for (task, status) in tasks.iter().zip([401, 401, 200]) {
        assert_eq!(api.uses(task), [401, 401, status]);
    }
    assert_eq!(api.uses(&service), [200, 200, 200]);
    let ended = "SELECT reason FROM task_audit WHERE event='end'";
    assert_eq!(column(&dir, ended), ["disabled", "disabled"]);
    assert_eq!(api.task(&alpha, &agent).status, 409);
    let again = create_agent(api.port, &api.owner, &alpha, "triage");
    assert_eq!(again.status, 409, "the name stays taken");
    let listed = json_value(&api.get(&format!("{}/agents", base(&alpha))));
    let mut states: Vec<_> = listed["agents"].as_array().unwrap().iter().collect();
    states.sort_by_key(|a| a["name"].to_string());
    assert_eq!(states[0]["state"], "active");
    assert_eq!(
        *states[1],
        json!({"id": agent, "name": "triage", "state": "disabled"})
    );

    // Repeating it, as it was or as it is now, is the same answer and nothing more.
    let after = state(&dir);
    for revision in [now, next] {
        let r = api.disable(&alpha, "agents", &agent, revision);
        assert_eq!((r.status, json_value(&r)), (200, v.clone()));
    }
    assert_eq!(state(&dir), after);
    for refused in ["DELETE FROM", "UPDATE"] {
        let set = if refused == "UPDATE" {
            "SET at_ns=0"
        } else {
            ""
        };
        let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
        let change = format!("{refused} principal_audit {set}");
        assert!(db.execute(&change, []).is_err(), "{change}");
    }

    crash(child);
    let (port, _child) = serve_any_port(&dir);
    let api = Api { port, ..api };
    assert_eq!(api.task(&alpha, &agent).status, 409);
    assert_eq!(api.task(&alpha, &other).status, 201);
    assert_eq!(audit(&dir), recorded);
}

/// Disabling a service account ends every credential it has, on every route, and holds
/// what they stored. Another account of the tenant goes on.
#[test]
fn a_disabled_service_account_is_over_for_good() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (api, child, alpha, original) = start(&dir);
    assert!(allow(&dir, OPT_INS[2], &alpha).0);
    let account = account_id(&dir, "svc");
    let credential = one(&dir, "SELECT public_id FROM credentials");
    let rotate = format!("{}/credentials/{credential}/rotate", base(&alpha));
    let rotated = field(&post_json(api.port, &rotate, "", &api.owner), "token");
    let other = field(&api.issue("alpha", "other"), "token");
    for token in [&original, &rotated, &other] {
        assert_eq!(api.uses(token), [200, 200, 200]);
    }
    let held = |token: &str| {
        let auth = [("authorization", bearer(token))];
        let v = json_value(&request(api.port, "GET", "/v1/status", b"", &auth));
        ["logs", "spans"].map(|s| v["signals"][s]["held"]["count"].as_u64().unwrap())
    };
    assert_eq!(held(&other), [0, 0]);

    let now = api.revision(&alpha);
    let before = state(&dir);
    sql(
        &dir,
        "CREATE TRIGGER broken BEFORE INSERT ON principal_audit
             BEGIN SELECT RAISE(ABORT,'broken'); END;",
    );
    let r = api.disable(&alpha, "service-accounts", &account, now);
    assert_eq!(r.status, 503);
    sql(&dir, "DROP TRIGGER broken");
    assert_eq!((state(&dir), held(&other)), (before, [0, 0]));

    let r = api.disable(&alpha, "service-accounts", &account, now);
    assert_eq!(r.status, 200);
    let v = json_value(&r);
    let next = api.revision(&alpha);
    assert_eq!(v, json!({"policy_revision": next, "state": "disabled"}));
    let recorded = [format!(
        "disable service_account svc by owner in alpha at {next}"
    )];
    assert_eq!(audit(&dir), recorded);
    for token in [&original, &rotated] {
        assert_eq!(api.uses(token), [401, 401, 401]);
    }
    assert_eq!(held(&other), [2, 2]);
    assert_eq!(api.uses(&other), [200, 200, 200]);

    // Nothing gives it anything again.
    let after = state(&dir);
    assert_eq!(api.issue("alpha", "svc").status, 409);
    assert_eq!(post_json(api.port, &rotate, "", &api.owner).status, 409);
    let accounts = format!("{}/service-accounts", base(&alpha));
    let grants = format!("{accounts}/{account}/grants");
    let change = json!({"expected_revision": next, "remove": ["read_status"]});
    assert_eq!(api.post(&grants, change).status, 409);
    assert_eq!(json_value(&api.get(&grants))["state"], "disabled");
    assert_eq!(api.post(&accounts, json!({"name": "svc"})).status, 409);
    for revision in [now, next] {
        let r = api.disable(&alpha, "service-accounts", &account, revision);
        assert_eq!((r.status, json_value(&r)), (200, v.clone()));
    }
    assert_eq!(state(&dir), after);
    assert_eq!(held(&other), [2, 2]);

    // Its credentials can still be revoked one by one.
    let revoke = format!("/api/v1/tenants/alpha/credentials/{credential}");
    assert_eq!(delete_json(api.port, &revoke, &api.owner).status, 204);

    crash(child);
    let (port, _child) = serve_any_port(&dir);
    let api = Api { port, ..api };
    for token in [&original, &rotated] {
        assert_eq!(api.uses(token), [401, 401, 401]);
    }
    assert_eq!(api.uses(&other), [200, 200, 200]);
    assert_eq!(audit(&dir), recorded);
}

/// The application in this process, with tenant alpha and its service account `svc`,
/// which the owner may disable.
struct Fixture {
    dir: TempDir,
    p: Provisioned,
    owner: Key,
    tenant: String,
    account: String,
}

fn fixture() -> Fixture {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let tenant = tenant_id(&dir.0, "alpha");
    assert!(allow(&dir.0, OPT_INS[2], &tenant).0);
    Fixture {
        owner: Key::from_token(&p.owner_token).unwrap(),
        account: account_id(&dir.0, "svc"),
        tenant,
        dir,
        p,
    }
}

impl Fixture {
    fn open(&self) -> Arc<App> {
        Arc::new(App::open(&self.dir.0, Config::default()).unwrap())
    }

    fn revision(&self) -> i64 {
        let query = "SELECT ''||policy_version FROM tenants";
        one(&self.dir.0, query).parse().unwrap()
    }

    fn disable_at(&self, app: &App, revision: i64) -> Result<i64, Error> {
        app.disable_service_account(&self.owner, &self.tenant, &self.account, revision)
    }

    fn disable(&self, app: &App) -> Result<i64, Error> {
        self.disable_at(app, self.revision())
    }

    /// A batch authorized now, as the intake would store it.
    fn batch(&self, app: &App, spans: bool) -> Batch {
        let key = Key::from_token(&self.p.token).unwrap();
        let grant = app.authority().authorize_status(&key).unwrap();
        let envelope = observer_observe::stored::StoredBatch {
            signal: if spans {
                observer_observe::stored::SIGNAL_SPANS
            } else {
                observer_observe::stored::SIGNAL_LOGS
            },
            rejected: 0,
            capture: vec![observer_observe::stored::CaptureStatus::Captured],
            request: if spans {
                traces_request(vec![make_span(1)], vec![])
            } else {
                logs_request(vec![make_log(1)], vec![])
            },
        };
        Batch {
            tenant: grant.tenant_id,
            credential: grant.credential_id,
            policy_version: grant.policy_version,
            n: 1,
            payload: observer_observe::stored::encode(&envelope),
        }
    }

    /// Make every hold on one signal fail. On `full`, as if the disk were, the log keeps
    /// running; any other failure stops it until the next start.
    fn break_holds(&self, spans: bool, full: bool) {
        self.log_sql(
            spans,
            if full {
                // Its key cannot grow further, which SQLite reports as a full database.
                "CREATE TABLE full(id INTEGER PRIMARY KEY AUTOINCREMENT);
                 INSERT INTO full VALUES(9223372036854775807);
                 CREATE TRIGGER broken BEFORE UPDATE OF auth_hold ON batches
                     BEGIN INSERT INTO full(id) VALUES(NULL); END;"
            } else {
                "CREATE TRIGGER broken BEFORE UPDATE OF auth_hold ON batches
                     BEGIN SELECT RAISE(ABORT,'broken'); END;"
            },
        );
    }

    fn mend_holds(&self, spans: bool) {
        self.log_sql(spans, "DROP TRIGGER broken; DROP TABLE IF EXISTS full;");
    }

    fn log_sql(&self, spans: bool, statement: &str) {
        let file = if spans { "spans.sqlite" } else { "logs.sqlite" };
        let db = rusqlite::Connection::open(self.dir.0.join(file)).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        db.execute_batch(statement).unwrap();
    }
}

fn lane(app: &App, spans: bool) -> &Arc<SqliteLog> {
    if spans {
        app.spans()
    } else {
        app.logs()
    }
}

fn stored(log: &SqliteLog) -> Vec<BatchState> {
    let batches = log.read(1, usize::MAX).unwrap();
    batches.iter().map(|b| b.state).collect()
}

const BOTH: [bool; 2] = [false, true];

/// On both signals, a batch accepted before is held, and one that was authorized before
/// but not yet committed is refused.
#[test]
fn both_signals_are_decided_before_or_under_the_change() {
    let f = fixture();
    let app = f.open();
    for spans in BOTH {
        lane(&app, spans).append(f.batch(&app, spans)).unwrap();
    }
    let late = BOTH.map(|spans| f.batch(&app, spans));
    f.disable(&app).unwrap();
    for (spans, batch) in BOTH.into_iter().zip(late) {
        let refused = lane(&app, spans).append(batch).unwrap_err();
        assert_eq!(refused.kind, ErrorKind::Rejected);
        assert_eq!(stored(lane(&app, spans)), [BatchState::Held]);
    }
}

/// While either signal cannot be kept out, or the authority cannot be written, nothing
/// changes. Revoking its credentials one by one still takes effect at once.
#[test]
fn a_stalled_signal_or_authority_changes_nothing() {
    for spans in BOTH {
        let f = fixture();
        let app = f.open();
        lane(&app, !spans).append(f.batch(&app, !spans)).unwrap();
        let now = f.revision();
        let before = state(&f.dir.0);
        let stall = lane(&app, spans).revoke_barrier();
        let start = Instant::now();
        assert_eq!(f.disable_at(&app, now), Err(Error::Unavailable));
        assert!(start.elapsed() < Duration::from_secs(2));
        let start = Instant::now();
        assert_eq!(f.disable_at(&app, now - 1), Err(Error::Conflict));
        assert!(start.elapsed() < Duration::from_millis(200));
        assert_eq!(state(&f.dir.0), before);
        assert_eq!(stored(lane(&app, !spans)), [BatchState::Pending]);
        let key = Key::from_token(&f.p.token).unwrap();
        assert!(app.authority().authorize_status(&key).is_ok());

        std::thread::scope(|s| {
            let id = &f.p.credential_id;
            let revoke = s.spawn(|| app.revoke_and_hold(&f.owner, "alpha", id));
            let until = Instant::now() + Duration::from_secs(5);
            while app.authority().authorize_status(&key).is_ok() {
                assert!(Instant::now() < until, "revocation waited");
                std::thread::sleep(Duration::from_millis(1));
            }
            drop(stall);
            revoke.join().unwrap().unwrap();
        });
        let lock = rusqlite::Connection::open(f.dir.0.join("authority.sqlite")).unwrap();
        lock.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert_eq!(f.disable(&app), Err(Error::Unavailable));
        lock.execute_batch("ROLLBACK").unwrap();
        assert_eq!(audit(&f.dir.0), Vec::<String>::new());
        f.disable(&app).unwrap();
    }
}

/// If a signal cannot hold the batches, the account is disabled all the same and the
/// other signal's are held. The reply says to try again. Repeating it completes the holds
/// if the log still runs, and a restart does in any case, without another record.
#[test]
fn a_failed_hold_is_repaired_by_repeating_or_restarting() {
    for spans in BOTH {
        for (full, restart) in [(true, false), (true, true), (false, true)] {
            let f = fixture();
            let app = f.open();
            for spans in BOTH {
                lane(&app, spans).append(f.batch(&app, spans)).unwrap();
            }
            f.break_holds(spans, full);
            let now = f.revision();
            assert_eq!(f.disable_at(&app, now), Err(Error::Unavailable));
            let after = state(&f.dir.0);
            assert_eq!(audit(&f.dir.0).len(), 1);
            let key = Key::from_token(&f.p.token).unwrap();
            let refused = app.authority().authorize_status(&key).unwrap_err();
            assert_eq!(refused, Error::Unauthenticated);
            assert_eq!(stored(lane(&app, spans)), [BatchState::Pending]);
            assert_eq!(stored(lane(&app, !spans)), [BatchState::Held]);
            assert_eq!(f.disable_at(&app, now), Err(Error::Unavailable));

            let app = if restart {
                drop(app);
                // It does not start with batches that it cannot hold.
                assert!(App::open(&f.dir.0, Config::default()).is_err());
                f.mend_holds(spans);
                f.open()
            } else {
                f.mend_holds(spans);
                assert_eq!(f.disable_at(&app, now), Ok(f.revision()));
                app
            };
            for spans in BOTH {
                assert_eq!(stored(lane(&app, spans)), [BatchState::Held]);
            }
            assert_eq!(state(&f.dir.0), after);
        }
    }
}

/// A writer that stalls while the holds are made keeps only that request waiting:
/// repeating it is refused at once, and revoking another credential is not.
#[test]
fn a_stalled_hold_pins_one_request() {
    let f = fixture();
    let app = f.open();
    let other = observer_observe::CredentialConfig {
        service: "other".into(),
        permissions: vec![observer_observe::Action::IngestLogs],
    };
    let other = app.authority().issue(&f.owner, "alpha", other).unwrap();
    app.logs().append(f.batch(&app, false)).unwrap();
    f.break_holds(false, true);
    assert_eq!(f.disable(&app), Err(Error::Unavailable));
    f.mend_holds(false);

    let now = f.revision();
    let stall = app.logs().revoke_barrier();
    std::thread::scope(|s| {
        let waiting = s.spawn(|| f.disable(&app));
        std::thread::sleep(Duration::from_millis(200));
        assert!(!waiting.is_finished());
        let start = Instant::now();
        assert_eq!(f.disable(&app), Err(Error::Unavailable));
        assert!(start.elapsed() < Duration::from_millis(100));
        let revoke = s.spawn(|| app.revoke_and_hold(&f.owner, "alpha", &other.id));
        let key = Key::from_token(&other.token).unwrap();
        let until = Instant::now() + Duration::from_secs(5);
        while app.authority().authorize_status(&key).is_ok() {
            assert!(Instant::now() < until, "revocation waited");
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(stall);
        assert_eq!(waiting.join().unwrap(), Ok(now));
        revoke.join().unwrap().unwrap();
    });
    assert_eq!(stored(app.logs()), [BatchState::Held]);
}

/// A sink that accepts everything, and the number of requests it got.
async fn sink() -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = count.clone();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let seen = seen.clone();
            tokio::spawn(async move {
                let mut raw = Vec::new();
                let mut buf = [0; 4096];
                loop {
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    raw.extend_from_slice(&buf[..n]);
                    let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let head = String::from_utf8_lossy(&raw[..end]).to_ascii_lowercase();
                    let length = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length: "))
                        .map_or(0, |n| n.trim().parse::<usize>().unwrap());
                    if raw.len() >= end + 4 + length {
                        break;
                    }
                }
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let ok = "HTTP/1.1 200 OK\r\ncontent-type: application/x-protobuf\r\n\
                          content-length: 0\r\nconnection: close\r\n\r\n";
                let _ = stream.write_all(ok.as_bytes()).await;
            });
        }
    });
    (format!("http://127.0.0.1:{port}/v1/logs"), count)
}

/// Run the logs consumer until `done` or two seconds have passed.
async fn consume(app: &Arc<App>, url: &str, done: impl Fn() -> bool) {
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let running = tokio::spawn(consumer::run(
        consumer::Signal::Logs,
        app.logs().clone(),
        app.authority().clone(),
        url.to_string(),
        consumer::ConsumerConfig::default(),
        stopped,
    ));
    let until = Instant::now() + Duration::from_secs(2);
    while !done() && Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop.send(true).unwrap();
    running.await.unwrap();
}

/// What was delivered before stays delivered. What was still queued is never sent, even
/// while it could not be held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_batches_are_not_sent_and_sent_ones_stay() {
    use std::sync::atomic::Ordering::SeqCst;
    let f = fixture();
    let app = f.open();
    let (url, sent) = sink().await;
    app.logs().append(f.batch(&app, false)).unwrap();
    consume(&app, &url, || stored(app.logs()).is_empty()).await;
    assert_eq!((sent.load(SeqCst), stored(app.logs()).len()), (1, 0));

    app.logs().append(f.batch(&app, false)).unwrap();
    f.break_holds(false, true);
    let now = f.revision();
    assert_eq!(f.disable_at(&app, now), Err(Error::Unavailable));
    consume(&app, &url, || sent.load(SeqCst) > 1).await;
    assert_eq!(sent.load(SeqCst), 1);
    assert_eq!(stored(app.logs()), [BatchState::Pending]);
    f.mend_holds(false);
    f.disable_at(&app, now).unwrap();
    consume(&app, &url, || sent.load(SeqCst) > 1).await;
    assert_eq!(sent.load(SeqCst), 1);
    assert_eq!(stored(app.logs()), [BatchState::Held]);
}

/// A batch that passed its final check commits before the change, which waits for it and
/// then holds it, on either signal.
#[cfg(feature = "failpoints")]
#[test]
fn a_disable_does_not_overtake_a_checked_batch() {
    use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};

    for spans in BOTH {
        let f = fixture();
        let marks = TempDir::new();
        let pause = FailpointConfig::at(Failpoint::BeforeCommit, 1)
            .with_barrier(marks.0.clone())
            .releasable();
        let (logs, traces) = if spans {
            (None, Some(pause))
        } else {
            (Some(pause), None)
        };
        let app = App::open_with_failpoint(&f.dir.0, Config::default(), logs, traces).unwrap();
        let before = state(&f.dir.0);
        let now = f.revision();
        let append = {
            let (log, batch) = (lane(&app, spans).clone(), f.batch(&app, spans));
            std::thread::spawn(move || log.append(batch))
        };
        let until = Instant::now() + Duration::from_secs(5);
        while !marks.0.join("before_commit.reached").exists() {
            assert!(Instant::now() < until, "the batch never reached COMMIT");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(f.disable_at(&app, now), Err(Error::Unavailable));
        assert_eq!(state(&f.dir.0), before);

        std::fs::write(marks.0.join("before_commit.release"), b"").unwrap();
        append.join().unwrap().unwrap();
        f.disable_at(&app, now).unwrap();
        assert_eq!(stored(lane(&app, spans)), [BatchState::Held]);
    }
}

/// The upgrade from format 8 keeps every id and state, gives nobody a right and ends
/// running tasks. It is made whole or not at all, and not beside a server.
#[test]
fn upgrading_keeps_ids_and_states_and_gives_no_right() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (api, child, alpha, service) = start(&dir);
    assert!(allow_agent_tasks(&dir, &alpha).0);
    let [agent, off] = ["triage", "off"].map(|name| api.agent(&alpha, name));
    let task = field(&api.task(&alpha, &agent), "token");
    assert_eq!(api.issue("alpha", "gone").status, 201);
    crash(child);
    sql(
        &dir,
        "UPDATE principals SET disabled_at=7 WHERE name IN ('off','gone');
         UPDATE sqlite_sequence SET seq=2000 WHERE name='grants';",
    );
    let schema = "SELECT name||' '||COALESCE(sql,'') FROM sqlite_master ORDER BY 1";
    let version = "SELECT ''||user_version FROM pragma_user_version";
    let current = column(&dir, schema);
    sql(&dir, &format!("{TO_FORMAT_10}{TO_FORMAT_9}{TO_FORMAT_8}"));
    assert_eq!(one(&dir, version), "8");
    assert!(!column(&dir, schema).join(" ").contains("disable:agents"));
    let known = "SELECT 'tenant '||id||public_id||policy_version||capture FROM tenants
        UNION ALL SELECT 'principal '||id||public_id||kind||name||COALESCE(tenant_id,'-')
            ||COALESCE(disabled_at,'-') FROM principals
        UNION ALL SELECT 'credential '||id||public_id||hex(digest)||COALESCE(revoked_ns,'-')
            FROM credentials
        UNION ALL SELECT 'grant '||id||principal_id||COALESCE(tenant_id,'-')||action||resource
            FROM grants
        UNION ALL SELECT 'grant audit '||id||at_ns FROM grant_audit
        UNION ALL SELECT 'bootstrap audit '||id||event FROM bootstrap_audit
        UNION ALL SELECT 'owner '||hex(owner_digest) FROM meta
        UNION ALL SELECT 'key '||name||seq FROM sqlite_sequence WHERE name<>'task_audit'
        ORDER BY 1";
    let before = column(&dir, known);
    let running = "SELECT count(*)||'' FROM agent_tasks WHERE ended_ns IS NULL";

    let refused = |op: &str| {
        assert!(!observe(op, &dir), "{op}");
        assert_eq!(one(&dir, version), "8");
        assert_eq!(column(&dir, known), before);
        assert_eq!(one(&dir, running), "1");
    };
    let lock = std::fs::File::open(dir.join("server.lock")).unwrap();
    lock.try_lock().unwrap();
    refused("init");
    refused("recover-owner");
    assert!(!allow(&dir, OPT_INS[0], &alpha).0);
    drop(lock);
    // The last steps fail, after the table was replaced.
    sql(
        &dir,
        "CREATE TRIGGER principal_audit_kept AFTER DELETE ON meta BEGIN SELECT 1; END;",
    );
    refused("init");
    refused("serve");
    sql(&dir, "DROP TRIGGER principal_audit_kept");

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
    let new = "SELECT count(*)||'' FROM grants WHERE action='disable' OR
        (action='discover' AND resource='agents')";
    assert_eq!(one(&dir, new), "0");

    let (port, _child) = serve_any_port(&dir);
    let api = Api { port, ..api };
    assert_eq!(api.uses(&service), [200, 200, 200]);
    assert_eq!(api.uses(&task), [401, 401, 401]);
    assert_eq!(api.get(&format!("{}/agents", base(&alpha))).status, 404);
    let now = api.revision(&alpha);
    assert_eq!(api.disable(&alpha, "agents", &agent, now).status, 404);
    for what in OPT_INS {
        assert!(allow(&dir, what, &alpha).0);
    }
    let first = "SELECT ''||min(id) FROM grants WHERE id>=1000";
    assert_eq!(one(&dir, first), "2001", "no key is given twice");
    // The rules on grants still apply.
    let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    assert!(db.execute("UPDATE grants SET action='read'", []).is_err());
    // One that was disabled before is so without a record.
    let now = api.revision(&alpha);
    assert_eq!(api.disable(&alpha, "agents", &off, now).status, 200);
    assert_eq!(audit(&dir), Vec::<String>::new());
    let task = field(&api.task(&alpha, &agent), "token");
    assert_eq!(api.disable(&alpha, "agents", &agent, now).status, 200);
    assert_eq!(api.uses(&task), [401, 401, 401]);
}
