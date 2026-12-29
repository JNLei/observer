//! The M3 authority as an operator and its clients use it (toward TEST-005, 006 and
//! 053): one installation from empty storage through recovery and restart, only with
//! the commands and the HTTP API. **Nothing here opens the database**, so what the
//! flow needs, a deployment without a UI can do as well. The only file read is the
//! ticket, as documented. The other test files cover each step in depth.

mod common;

use common::*;
use serde_json::{json, Value};
use std::path::Path;

const TENANTS: &str = "/api/v1/tenants";
const NOTHING: &str = "00000000000000000000000000000000";

/// All that a caller can tell a reply by, except its time: status, then headers but
/// `Date`, then body. Timing is not compared.
fn seen(r: Response) -> (u16, Vec<u8>) {
    let date = |line: &&str| line.to_ascii_lowercase().starts_with("date:");
    let head = r.head.split_inclusive("\r\n").filter(|line| !date(line));
    let mut all = head.collect::<String>().into_bytes();
    all.extend(r.body);
    (r.status, all)
}

fn field(r: &Response, key: &str) -> String {
    assert!(r.status < 300, "{}", String::from_utf8_lossy(&r.body));
    json_value(r)[key].as_str().unwrap().to_string()
}

fn recover(dir: &Path) {
    let status = std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"))
        .arg("recover-owner")
        .arg(dir)
        .status()
        .unwrap();
    assert!(status.success());
}

fn ticket(dir: &Path) -> String {
    let ticket = std::fs::read_to_string(dir.join("bootstrap.token")).unwrap();
    ticket.trim().to_string()
}

/// One running server, as a client sees it.
#[derive(Clone, Copy)]
struct Api(u16);

impl Api {
    fn get(self, path: &str, token: &str) -> Response {
        request(
            self.0,
            "GET",
            path,
            b"",
            &[("authorization", bearer(token))],
        )
    }

    fn post(self, path: &str, body: Value, token: &str) -> Response {
        post_json(self.0, path, &body.to_string(), token)
    }

    fn delete(self, path: &str, token: &str) -> Response {
        delete_json(self.0, path, token)
    }

    fn bootstrap(self, ticket: &str) -> Response {
        post_json(self.0, "/api/v1/bootstrap", "", ticket)
    }

    /// Ids and names of the tenants that the owner sees.
    fn tenants(self, owner: &str) -> Vec<(String, String)> {
        let v = json_value(&self.get(TENANTS, owner));
        let text = |v: &Value| v.as_str().unwrap().to_string();
        let tenants = v["tenants"].as_array().unwrap().iter();
        let mut tenants: Vec<_> = tenants
            .map(|t| (text(&t["name"]), text(&t["id"])))
            .collect();
        tenants.sort();
        tenants
    }

    /// The revision to base a change on, from the listing.
    fn revision(self, owner: &str, tenant: &str) -> i64 {
        let v = json_value(&self.get(TENANTS, owner));
        let mut tenants = v["tenants"].as_array().unwrap().iter();
        let tenant = tenants.find(|t| t["id"] == tenant).unwrap();
        tenant["policy_revision"].as_i64().unwrap()
    }

    /// Statuses of the three things a workload can do: send logs, send spans, and read
    /// its tenant's status.
    fn uses(self, token: &str) -> [u16; 3] {
        [
            post_logs(self.0, token, logs_request(vec![make_log(1)], vec![])).status,
            post_spans(self.0, token, traces_request(vec![make_span(1)], vec![])).status,
            self.get("/v1/status", token).status,
        ]
    }

    /// The tenant key and the number of log batches that the status shows.
    fn status(self, token: &str) -> (u64, u64) {
        let r = self.get("/v1/status", token);
        assert_eq!(r.status, 200);
        let v = json_value(&r);
        let logs = v["signals"]["logs"]["committed"].as_u64().unwrap();
        (v["tenant"].as_u64().unwrap(), logs)
    }

    /// Issue a task at the current revision: its path and token.
    fn task(self, owner: &str, tenant: &str, agent: &str) -> (String, String) {
        let path = format!("/api/v1/tenant-ids/{tenant}");
        let body = json!({"task": "check", "expected_revision": self.revision(owner, tenant)});
        let r = self.post(&format!("{path}/agents/{agent}/tasks"), body, owner);
        assert_eq!(r.status, 201);
        assert_eq!(json_value(&r)["scope"], "read_status");
        let id = field(&r, "id");
        (format!("{path}/tasks/{id}"), field(&r, "token"))
    }
}

#[test]
fn an_installation_works_through_commands_and_api_alone() {
    let root = TempDir::new();
    let dir = root.0.join("state");

    // Bootstrap from nothing: only the ticket makes an owner, once.
    run_init(&dir);
    let (port, mut child) = serve_any_port(&dir);
    let api = Api(port);
    let first = ticket(&dir);
    assert_eq!(api.bootstrap(&"0".repeat(64)).status, 401);
    assert_eq!(api.get(TENANTS, &first).status, 403);
    let owner = field(&api.bootstrap(&first), "token");
    assert_eq!(api.bootstrap(&first).status, 401);

    let [alpha, bravo] = ["alpha", "bravo"]
        .map(|name| field(&api.post(TENANTS, json!({"tenant": name}), &owner), "id"));
    let known = [("alpha", &alpha), ("bravo", &bravo)].map(|(n, id)| (n.into(), id.clone()));
    assert_eq!(api.tenants(&owner), known);
    let base = |tenant: &str| format!("/api/v1/tenant-ids/{tenant}");

    // A service account starts with nothing and gets exactly what it is granted.
    let accounts = format!("{}/service-accounts", base(&alpha));
    let account = field(&api.post(&accounts, json!({"name": "api"}), &owner), "id");
    let credentials = format!("{TENANTS}/alpha/credentials");
    let wanted = json!({"service": "api", "permissions": ["ingest_logs"]});
    assert_eq!(api.post(&credentials, wanted.clone(), &owner).status, 409);
    let grants = format!("{accounts}/{account}/grants");
    let held = json_value(&api.get(&grants, &owner));
    assert_eq!(held["grants"], json!([]));
    let change = json!({"expected_revision": held["policy_revision"],
        "add": ["ingest_logs", "read_status"]});
    assert_eq!(api.post(&grants, change, &owner).status, 200);
    // The old revision alone refuses a change that is possible at the current one.
    let withdraw = |revision: &Value| {
        let change = json!({"expected_revision": revision, "remove": ["read_status"]});
        api.post(&grants, change, &owner)
    };
    let both = json!(["ingest_logs", "read_status"]);
    assert_eq!(withdraw(&held["policy_revision"]).status, 409);
    let current = json_value(&api.get(&grants, &owner));
    assert_eq!(current["grants"], both);
    let withdrawn = withdraw(&current["policy_revision"]);
    assert_eq!(withdrawn.status, 200);
    let now = &json_value(&withdrawn)["policy_revision"];
    let give_back = json!({"expected_revision": now, "add": ["read_status"]});
    assert_eq!(api.post(&grants, give_back, &owner).status, 200);
    let issued = api.post(&credentials, wanted, &owner);
    let (service, service_id) = (field(&issued, "token"), field(&issued, "id"));
    assert_eq!(api.uses(&service), [200, 403, 200]);
    let r = api.post(
        &format!("{TENANTS}/bravo/credentials"),
        json!({"service": "api", "permissions": ["ingest_logs", "ingest_spans"]}),
        &owner,
    );
    let other = field(&r, "token");
    assert_eq!(api.uses(&other), [200, 200, 200]);
    assert_eq!(api.uses(&other), [200, 200, 200]);

    // Agents need the operator, in each tenant. Until then a tenant without the opt-in
    // looks like none at all.
    let missing = seen(create_agent_at(api, &owner, NOTHING, 1));
    assert_eq!(missing.0, 404);
    for tenant in [&alpha, &bravo] {
        let now = api.revision(&owner, tenant);
        assert_eq!(seen(create_agent_at(api, &owner, tenant, now)), missing);
    }
    assert_eq!(allow_agent_tasks(&dir, &alpha), (true, "ALLOWED".into()));
    let now = api.revision(&owner, &alpha);
    let agent = field(&create_agent_at(api, &owner, &alpha, now), "id");
    let now = api.revision(&owner, &bravo);
    assert_eq!(seen(create_agent_at(api, &owner, &bravo, now)), missing);
    let (task_path, task) = api.task(&owner, &alpha, &agent);

    // Each kind of caller keeps to its own scope, and each tenant to its own data: one
    // log batch in alpha, two in bravo.
    let (mine, theirs) = (api.status(&service), api.status(&other));
    assert_eq!((mine.1, theirs.1), (1, 2));
    assert_ne!(mine.0, theirs.0);
    assert_eq!(api.status(&task), mine);
    assert_eq!(api.uses(&owner), [401, 401, 401]);
    assert_eq!(api.uses(&task), [401, 401, 200]);
    let now = api.revision(&owner, &alpha);
    let tasks = format!("{}/agents/{agent}/tasks", base(&alpha));
    let new_task = json!({"task": "more", "expected_revision": now});
    for token in [&service, &task] {
        assert_eq!(api.get(TENANTS, token).status, 403);
        assert_eq!(api.get(&grants, token).status, 403);
        assert_eq!(api.post(&tasks, new_task.clone(), token).status, 403);
        assert_eq!(create_agent_at(api, token, &alpha, now).status, 403);
        assert_eq!(api.delete(&task_path, token).status, 403);
    }

    // With the same rights in bravo, alpha's ids look like missing ones there.
    assert_eq!(allow_agent_tasks(&dir, &bravo), (true, "ALLOWED".into()));
    let task_id = task_path.rsplit('/').next().unwrap();
    let now = api.revision(&owner, &bravo);
    let through_bravo = |account: &str, credential: &str, agent: &str, task: &str| {
        let path = base(&bravo);
        let grants = format!("{path}/service-accounts/{account}/grants");
        let change = json!({"expected_revision": now, "remove": ["read_status"]});
        let new_task = json!({"task": "check", "expected_revision": now});
        let rotate = format!("{path}/credentials/{credential}/rotate");
        let old_route = format!("{TENANTS}/bravo/credentials/{credential}");
        [
            api.get(&grants, &owner),
            api.post(&grants, change, &owner),
            post_json(api.0, &rotate, "", &owner),
            api.delete(&old_route, &owner),
            api.post(&format!("{path}/agents/{agent}/tasks"), new_task, &owner),
            api.delete(&format!("{path}/tasks/{task}"), &owner),
        ]
        .map(seen)
    };
    let hidden = through_bravo(&account, &service_id, &agent, task_id);
    assert_eq!(hidden, through_bravo(NOTHING, NOTHING, NOTHING, NOTHING));
    assert!(hidden.iter().all(|(status, _)| *status == 404));
    assert_eq!(api.revision(&owner, &bravo), now);
    assert_eq!(api.status(&task), mine);

    // Revoking a task ends that task, and revoking a credential that credential.
    let (_, kept_task) = api.task(&owner, &alpha, &agent);
    assert_eq!(api.delete(&task_path, &owner).status, 204);
    assert_eq!(api.uses(&task), [401, 401, 401]);
    assert_eq!(api.status(&kept_task), mine);
    let rotate = format!("{}/credentials/{service_id}/rotate", base(&alpha));
    let replacement = field(&post_json(api.0, &rotate, "", &owner), "token");
    let revoke = format!("{credentials}/{service_id}");
    assert_eq!(api.delete(&revoke, &owner).status, 204);
    assert_eq!(api.uses(&service), [401, 401, 401]);
    assert_eq!(api.uses(&replacement), [200, 403, 200]);
    assert_eq!(api.uses(&other), [200, 200, 200]);

    // Recovery beside the running server replaces the owner's token and ends every
    // task. It changes no tenant, service account or right.
    recover(&dir);
    assert_eq!(api.get(TENANTS, &owner).status, 403);
    assert_eq!(api.uses(&kept_task), [401, 401, 401]);
    assert_eq!(api.uses(&replacement), [200, 403, 200]);
    let second = ticket(&dir);
    assert_eq!(api.bootstrap(&first).status, 401);
    let old_owner = owner;
    let owner = field(&api.bootstrap(&second), "token");
    assert_eq!(api.bootstrap(&second).status, 401);
    assert_eq!(api.tenants(&owner), known);
    assert_eq!(json_value(&api.get(&grants, &owner))["grants"], both);
    let (_, used) = api.task(&owner, &alpha, &agent);
    let (_, unused) = api.task(&owner, &alpha, &agent);
    assert_eq!(api.uses(&used), [401, 401, 200]);

    // A crash and restart end those tasks too, and keep everything else as it was.
    let revisions = [&alpha, &bravo].map(|tenant| api.revision(&owner, tenant));
    let data = [&replacement, &other].map(|token| api.status(token));
    child.kill();
    child.wait();
    let (port, _child) = serve_any_port(&dir);
    let api = Api(port);
    assert_eq!(api.tenants(&owner), known);
    let after = [&alpha, &bravo].map(|tenant| api.revision(&owner, tenant));
    assert_eq!(after, revisions);
    assert_eq!([&replacement, &other].map(|token| api.status(token)), data);
    for ended in [&service, &task, &kept_task, &used, &unused] {
        assert_eq!(api.uses(ended), [401, 401, 401]);
    }
    for used_up in [&first, &second] {
        assert_eq!(api.bootstrap(used_up).status, 401);
    }
    assert_eq!(api.get(TENANTS, &old_owner).status, 403);
    assert_eq!(api.uses(&replacement), [200, 403, 200]);
    assert_eq!(api.uses(&owner), [401, 401, 401]);
    let (_, task) = api.task(&owner, &alpha, &agent);
    assert_eq!(api.uses(&task), [401, 401, 200]);
    assert_eq!(api.status(&task), api.status(&replacement));
}

/// Disabling an agent and a service account, each in one tenant and for good, from the
/// opt-ins to a restart and a recovery.
#[test]
fn principals_are_disabled_through_commands_and_api_alone() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    run_init(&dir);
    let (port, mut child) = serve_any_port(&dir);
    let api = Api(port);
    let owner = field(&api.bootstrap(&ticket(&dir)), "token");
    let [alpha, bravo] = ["alpha", "bravo"]
        .map(|name| field(&api.post(TENANTS, json!({"tenant": name}), &owner), "id"));
    let issue = |tenant: &str, service: &str| {
        let wanted = json!({"service": service, "permissions": ["ingest_logs", "ingest_spans"]});
        api.post(&format!("{TENANTS}/{tenant}/credentials"), wanted, &owner)
    };
    let issued = issue("alpha", "api");
    let (account, token) = (field(&issued, "principal"), field(&issued, "token"));
    let watcher = field(&issue("alpha", "watcher"), "token");
    let other = field(&issue("bravo", "api"), "token");
    let base = |tenant: &str| format!("/api/v1/tenant-ids/{tenant}");
    let rotate = format!(
        "{}/credentials/{}/rotate",
        base(&alpha),
        field(&issued, "id")
    );
    let rotated = field(&post_json(port, &rotate, "", &owner), "token");
    let [agent, other_agent] = [&alpha, &bravo].map(|tenant| {
        assert!(allow_agent_tasks(&dir, tenant).0);
        let now = api.revision(&owner, tenant);
        field(&create_agent_at(api, &owner, tenant, now), "id")
    });
    let (_, task) = api.task(&owner, &alpha, &agent);
    let (_, other_task) = api.task(&owner, &bravo, &other_agent);
    for workload in [&token, &rotated, &other] {
        assert_eq!(api.uses(workload), [200, 200, 200]);
    }

    // Each step takes the operator first. Until then it answers as for no tenant at all.
    let disable = |api: Api, owner: &str, tenant: &str, kind: &str, id: &str, now: i64| {
        let path = format!("{}/{kind}/{id}/disable", base(tenant));
        seen(api.post(&path, json!({"expected_revision": now}), owner))
    };
    let agents = |tenant: &str| format!("{}/agents", base(tenant));
    let now = api.revision(&owner, &alpha);
    let missing = disable(api, &owner, NOTHING, "agents", NOTHING, now);
    assert_eq!(missing.0, 404);
    assert_eq!(seen(api.get(&agents(&alpha), &owner)), missing);
    let targets = [("agents", &agent), ("service-accounts", &account)];
    for (kind, id) in targets {
        assert_eq!(disable(api, &owner, &alpha, kind, id, now), missing);
    }
    for what in [
        "agent-discovery",
        "agent-disable",
        "service-account-disable",
    ] {
        assert_eq!(allow(&dir, what, &alpha), (true, "ALLOWED".into()));
    }
    let listed = json_value(&api.get(&agents(&alpha), &owner));
    let entry = |state: &str| json!([{"id": agent, "name": "triage", "state": state}]);
    assert_eq!(listed["agents"], entry("active"));
    let stale = now;
    let now = listed["policy_revision"].as_i64().unwrap();
    assert_eq!(seen(api.get(&agents(&bravo), &owner)), missing);
    for (kind, id) in targets {
        assert_eq!(disable(api, &owner, &bravo, kind, id, now), missing);
        assert_eq!(disable(api, &owner, &alpha, kind, id, stale).0, 409);
    }
    assert_eq!(
        disable(api, &owner, &alpha, "agents", &other_agent, now),
        missing
    );
    assert_eq!(api.revision(&owner, &alpha), now);

    // The agent's task ends, and the account's credentials with everything they stored.
    let first = disable(api, &owner, &alpha, "agents", &agent, now);
    assert_eq!(first.0, 200);
    let after = api.revision(&owner, &alpha);
    let second = disable(api, &owner, &alpha, "service-accounts", &account, after);
    assert_eq!(second.0, 200);
    let end = api.revision(&owner, &alpha);
    let check = |api: Api, owner: &str, tasks: bool| {
        for ended in [&token, &rotated, &task] {
            assert_eq!(api.uses(ended), [401, 401, 401]);
        }
        let v = json_value(&api.get("/v1/status", &watcher));
        for signal in ["logs", "spans"] {
            assert_eq!(v["signals"][signal]["held"]["count"], 2);
        }
        assert_eq!(api.uses(&other), [200, 200, 200]);
        let status = if tasks { 200 } else { 401 };
        assert_eq!(api.uses(&other_task), [401, 401, status]);
        let listed = json_value(&api.get(&agents(&alpha), owner));
        assert_eq!(listed["agents"], entry("disabled"));
        let accounts = format!("{}/service-accounts", base(&alpha));
        let v = json_value(&api.get(&accounts, owner));
        let mut states = v["service_accounts"].as_array().unwrap().iter();
        let found = states.find(|a| a["id"] == *account).unwrap();
        assert_eq!(found["state"], "disabled");
        // Repeating both, as first sent, changes nothing.
        for (kind, id, revision) in [
            ("agents", &agent, now),
            ("service-accounts", &account, after),
        ] {
            assert_eq!(disable(api, owner, &alpha, kind, id, revision).0, 200);
        }
        assert_eq!(api.revision(owner, &alpha), end);
    };
    check(api, &owner, true);
    assert_eq!(issue("alpha", "api").status, 409);
    assert_eq!(post_json(port, &rotate, "", &owner).status, 409);

    child.kill();
    child.wait();
    let (port, _child) = serve_any_port(&dir);
    let api = Api(port);
    check(api, &owner, false);
    recover(&dir);
    let owner = field(&api.bootstrap(&ticket(&dir)), "token");
    check(api, &owner, false);
}

/// One decision for a human, a service account and an agent: each reads its tenant's
/// status while it is granted that, and the owner manages all three with the same kind
/// of requests. A member's access ends for good, also across a restart and a recovery.
#[test]
fn humans_services_and_agents_are_authorized_alike_through_commands_and_api_alone() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    run_init(&dir);
    let (port, mut child) = serve_any_port(&dir);
    let api = Api(port);
    let owner = field(&api.bootstrap(&ticket(&dir)), "token");
    let [alpha, bravo] = ["alpha", "bravo"]
        .map(|name| field(&api.post(TENANTS, json!({"tenant": name}), &owner), "id"));
    let base = |tenant: &str| format!("/api/v1/tenant-ids/{tenant}");
    let members = |tenant: &str| format!("{}/members", base(tenant));
    let create = |tenant: &str, name: &str| {
        let now = api.revision(&owner, tenant);
        let body = json!({"name": name, "expected_revision": now});
        api.post(&members(tenant), body, &owner)
    };
    let missing = seen(create(&alpha, "ann"));
    assert_eq!(missing.0, 404);
    assert_eq!(seen(api.get(&members(NOTHING), &owner)), missing);
    let allowed = (true, "ALLOWED".to_string());
    assert_eq!(allow(&dir, "member-management", &alpha), allowed);
    assert_eq!(seen(create(&bravo, "ann")), missing);

    // Three principals of alpha. Each is refused until it holds the grant.
    let ann = create(&alpha, "ann");
    let (ann, human) = (field(&ann, "id"), field(&ann, "token"));
    let wanted = json!({"service": "api", "permissions": ["ingest_logs"]});
    let issued = api.post(&format!("{TENANTS}/alpha/credentials"), wanted, &owner);
    let (account, service) = (field(&issued, "principal"), field(&issued, "token"));
    assert!(allow_agent_tasks(&dir, &alpha).0);
    let now = api.revision(&owner, &alpha);
    let agent = field(&create_agent_at(api, &owner, &alpha, now), "id");
    let (task_path, task) = api.task(&owner, &alpha, &agent);
    let right = |path: &str, change: &str| {
        let now = api.revision(&owner, &alpha);
        let body = json!({"expected_revision": now, change: ["read_status"]});
        assert_eq!(api.post(path, body, &owner).status, 200);
    };
    let of_ann = format!("{}/{ann}/grants", members(&alpha));
    let of_api = format!("{}/service-accounts/{account}/grants", base(&alpha));
    let status = |token: &str| seen(api.get("/v1/status", token));
    right(&of_api, "remove");
    let denied = status(&human);
    assert_eq!(denied.0, 403);
    assert_eq!(status(&service), denied);
    right(&of_ann, "add");
    right(&of_api, "add");
    let tenant = api.status(&task);
    assert_eq!([&human, &service].map(|t| api.status(t)), [tenant; 2]);
    // Taking it from one leaves the others, and taking it from all makes them equal.
    right(&of_ann, "remove");
    assert_eq!(status(&human), denied);
    assert_eq!([&task, &service].map(|t| api.status(t)), [tenant; 2]);
    right(&of_ann, "add");
    assert_eq!(api.delete(&task_path, &owner).status, 204);
    let unknown = status(&"0".repeat(64));
    assert_eq!(unknown.0, 401);
    assert_eq!(status(&task), unknown);

    // A new token replaces the old one, and revoking ends both.
    let on_ann = |api: Api, owner: &str, what: &str, now: i64| {
        let path = format!("{}/{ann}/{what}", members(&alpha));
        api.post(&path, json!({"expected_revision": now}), owner)
    };
    let now = api.revision(&owner, &alpha);
    let second = field(&on_ann(api, &owner, "replace-token", now), "token");
    assert_eq!(on_ann(api, &owner, "replace-token", now).status, 409);
    assert_eq!(status(&human), unknown);
    assert_eq!(api.uses(&second), [401, 401, 200]);
    assert_eq!(on_ann(api, &owner, "revoke", now).status, 409);
    assert_eq!(on_ann(api, &owner, "revoke", now + 1).status, 200);
    let check = |api: Api, owner: &str| {
        for ended in [&human, &second] {
            assert_eq!(api.uses(ended), [401, 401, 401]);
        }
        assert_eq!(on_ann(api, owner, "revoke", now).status, 200);
        assert_eq!(on_ann(api, owner, "replace-token", now + 2).status, 409);
        let v = json_value(&api.get(&members(&alpha), owner));
        let entry = json!([{"id": ann, "name": "ann", "state": "revoked"}]);
        assert_eq!(v["members"], entry);
        assert_eq!(v["policy_revision"], now + 2);
        assert_eq!(api.uses(&service), [200, 403, 200]);
    };
    check(api, &owner);
    assert_eq!(create(&alpha, "ann").status, 409);

    child.kill();
    child.wait();
    let (port, _child) = serve_any_port(&dir);
    let api = Api(port);
    check(api, &owner);
    recover(&dir);
    let owner = field(&api.bootstrap(&ticket(&dir)), "token");
    check(api, &owner);
}

/// Whoever asks for the grants of a member or service account, or to change them, cannot
/// tell from the reply whether an id that is not theirs to manage exists elsewhere, is of
/// another kind, or is nothing.
#[test]
fn refusals_do_not_tell_what_exists() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    run_init(&dir);
    let (port, _child) = serve_any_port(&dir);
    let api = Api(port);
    let owner = field(&api.bootstrap(&ticket(&dir)), "token");
    let base = |tenant: &str| format!("/api/v1/tenant-ids/{tenant}");
    let grants =
        |tenant: &str, kind: &str, id: &str| format!("{}/{kind}/{id}/grants", base(tenant));

    // The same in both tenants, rights included, so that only the ids can matter.
    struct Tenant {
        id: String,
        account: String,
        member: String,
        agent: String,
        tokens: [String; 3],
    }
    let [alpha, bravo] = ["alpha", "bravo"].map(|name| {
        let id = field(&api.post(TENANTS, json!({"tenant": name}), &owner), "id");
        assert!(allow_agent_tasks(&dir, &id).0);
        assert!(allow(&dir, "member-management", &id).0);
        let wanted = json!({"service": "api", "permissions": ["ingest_logs"]});
        let service = api.post(&format!("{TENANTS}/{name}/credentials"), wanted, &owner);
        let ann = json!({"name": "ann", "expected_revision": api.revision(&owner, &id)});
        let member = api.post(&format!("{}/members", base(&id)), ann, &owner);
        let now = api.revision(&owner, &id);
        let change = json!({"expected_revision": now, "add": ["read_status"]});
        let of_ann = grants(&id, "members", &field(&member, "id"));
        assert_eq!(api.post(&of_ann, change, &owner).status, 200);
        let agent = field(&create_agent_at(api, &owner, &id, now + 1), "id");
        let (_, task) = api.task(&owner, &id, &agent);
        Tenant {
            account: field(&service, "principal"),
            member: field(&member, "id"),
            tokens: [field(&member, "token"), field(&service, "token"), task],
            agent,
            id,
        }
    });
    let own = [
        ("members", &alpha.member),
        ("service-accounts", &alpha.account),
    ];
    let revisions = || [&alpha, &bravo].map(|t| api.revision(&owner, &t.id));
    let held = || {
        [&alpha, &bravo].map(|t| {
            [("members", &t.member), ("service-accounts", &t.account)]
                .map(|(kind, id)| seen(api.get(&grants(&t.id, kind, id), &owner)))
        })
    };
    let before = (revisions(), held());
    let now = before.0[0];
    // A read, a change that would be possible, and one on a stale revision.
    let ask = |token: &str, tenant: &str, kind: &str, id: &str| {
        let path = grants(tenant, kind, id);
        let change = |revision: i64| {
            let body = json!({"expected_revision": revision, "remove": ["read_status"]});
            seen(api.post(&path, body, token))
        };
        [seen(api.get(&path, token)), change(now), change(now - 1)]
    };

    let missing = ask(&owner, NOTHING, "members", NOTHING);
    let denied = ask(&alpha.tokens[0], NOTHING, "members", NOTHING);
    for (replies, status) in [(&missing, 404), (&denied, 403)] {
        for reply in replies {
            assert_eq!(reply, &replies[0]);
        }
        // Nothing is in it but what every reply has: no id, position or revision.
        let text = String::from_utf8(replies[0].1.clone()).unwrap();
        let (head, body) = text.split_once("\r\n\r\n").unwrap();
        let mut headers: Vec<_> = head.lines().skip(1).collect();
        headers.sort();
        let length = format!("content-length: {}", body.len());
        let expected = [
            "cache-control: no-store",
            "connection: close",
            &length,
            "content-type: application/json",
        ];
        assert_eq!((replies[0].0, headers), (status, expected.to_vec()));
        let body: Value = serde_json::from_str(body).unwrap();
        assert_eq!(body.as_object().unwrap().len(), 1, "{body}");
    }

    for (kind, mine) in own {
        let [foreign, other_kind] = match kind {
            "members" => [&bravo.member, &alpha.account],
            _ => [&bravo.account, &alpha.member],
        };
        for id in [foreign, other_kind, &alpha.agent, NOTHING] {
            assert_eq!(ask(&owner, &alpha.id, kind, id), missing, "{kind} {id}");
        }
        assert_eq!(ask(&owner, &bravo.id, kind, mine), missing);
        // A member, service account or agent's task is refused the same everywhere, its
        // own tenant and itself included.
        for token in &alpha.tokens {
            for id in [mine, foreign, other_kind, NOTHING] {
                assert_eq!(ask(token, &alpha.id, kind, id), denied, "{kind} {id}");
            }
            assert_eq!(ask(token, &bravo.id, kind, foreign), denied);
        }
    }
    assert_eq!((revisions(), held()), before);

    // The same requests do work on what is there.
    for ((kind, id), now) in own.into_iter().zip(now..) {
        let path = grants(&alpha.id, kind, id);
        let listed = json_value(&api.get(&path, &owner));
        assert_eq!(listed["policy_revision"], now);
        let held = listed["grants"].as_array().unwrap();
        assert!(held.contains(&json!("read_status")));
        for (revision, status) in [(now - 1, 409), (now, 200)] {
            let body = json!({"expected_revision": revision, "remove": ["read_status"]});
            assert_eq!(api.post(&path, body, &owner).status, status);
        }
    }
    assert_eq!(revisions(), [now + 2, before.0[1]]);
}

/// Traffic of one tenant never shows in the status of another, whoever of it reads: a
/// human, a service account or an agent. No request can choose its tenant.
#[test]
fn status_counts_only_the_callers_tenant() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    run_init(&dir);
    let (port, _child) = serve_any_port(&dir);
    let api = Api(port);
    let owner = field(&api.bootstrap(&ticket(&dir)), "token");
    // Both tenants have a service of the same name.
    let [(alpha, service), (_, other)] = ["alpha", "bravo"].map(|name| {
        let id = field(&api.post(TENANTS, json!({"tenant": name}), &owner), "id");
        let wanted = json!({"service": "api", "permissions": ["ingest_logs", "ingest_spans"]});
        let issued = api.post(&format!("{TENANTS}/{name}/credentials"), wanted, &owner);
        (id, field(&issued, "token"))
    });
    let base = format!("/api/v1/tenant-ids/{alpha}");
    assert!(allow_agent_tasks(&dir, &alpha).0);
    assert!(allow(&dir, "member-management", &alpha).0);
    let now = api.revision(&owner, &alpha);
    let ann = json!({"name": "ann", "expected_revision": now});
    let ann = api.post(&format!("{base}/members"), ann, &owner);
    let (ann, human) = (field(&ann, "id"), field(&ann, "token"));
    let change = json!({"expected_revision": now + 1, "add": ["read_status"]});
    let path = format!("{base}/members/{ann}/grants");
    assert_eq!(api.post(&path, change, &owner).status, 200);
    let agent = field(&create_agent_at(api, &owner, &alpha, now + 2), "id");
    let (_, task) = api.task(&owner, &alpha, &agent);

    let label = || vec![kv("service.name", any_string("api"))];
    let logs = || logs_request(vec![make_log(1)], label());
    let spans = || traces_request(vec![make_span(1)], label());
    let send = |token: &str, (n_logs, n_spans): (usize, usize)| {
        for _ in 0..n_logs {
            assert_eq!(post_logs(port, token, logs()).status, 200);
        }
        for _ in 0..n_spans {
            assert_eq!(post_spans(port, token, spans()).status, 200);
        }
    };
    // The whole status but for the ages, which grow by themselves.
    let status = |token: &str| {
        let r = api.get("/v1/status", token);
        assert_eq!(r.status, 200);
        let mut v = json_value(&r);
        for signal in ["logs", "spans"] {
            let signal = v["signals"][signal].as_object_mut().unwrap();
            assert!(signal.remove("oldest_unindexed_age_s").is_some());
        }
        v
    };
    let committed = |v: &Value| {
        ["logs", "spans"].map(|signal| v["signals"][signal]["committed"].as_u64().unwrap())
    };
    let readers = [&human, &service, &task];

    send(&service, (2, 1));
    let mine = status(&service);
    assert_eq!(committed(&mine), [2, 1]);
    assert_eq!(committed(&status(&other)), [0, 0]);
    for (traffic, total) in [((3, 0), [3, 0]), ((0, 5), [3, 5])] {
        send(&other, traffic);
        assert_eq!(committed(&status(&other)), total);
        for token in readers {
            assert_eq!(status(token), mine);
        }
    }

    // Naming a tenant is refused, whichever it is, and stores nothing.
    let theirs = status(&other);
    let number = theirs["tenant"].to_string();
    let with = |token: &str, method: &str, path: &str, body: &[u8], header: Option<&str>| {
        let mut headers = vec![("authorization", bearer(token))];
        if method == "POST" {
            headers.push(("content-type", "application/x-protobuf".into()));
        }
        headers.extend(header.map(|tenant| ("x-scope-orgid", tenant.to_string())));
        seen(request(port, method, path, body, &headers))
    };
    let mine_too = mine["tenant"].to_string();
    for (method, path, body) in [
        ("GET", "/v1/status", vec![]),
        ("POST", "/v1/logs", logs()),
        ("POST", "/v1/traces", spans()),
    ] {
        let refused = with(&service, method, path, &body, Some("nothing"));
        assert_eq!(refused.0, 400);
        for token in readers {
            for tenant in ["bravo", &number, &mine_too] {
                let query = format!("{path}?tenant={tenant}");
                assert_eq!(with(token, method, &query, &body, None), refused);
                assert_eq!(with(token, method, path, &body, Some(tenant)), refused);
            }
        }
    }
    assert_eq!(status(&other), theirs);
    for token in readers {
        assert_eq!(status(token), mine);
    }

    // Their own traffic does show, to all three alike and only to them.
    send(&service, (1, 1));
    let grown = status(&service);
    assert_eq!(committed(&grown), [3, 2]);
    for token in readers {
        assert_eq!(status(token), grown);
    }
    assert_eq!(status(&other), theirs);
}

/// Create the agent `triage` at `revision`.
fn create_agent_at(api: Api, token: &str, tenant: &str, revision: i64) -> Response {
    let path = format!("/api/v1/tenant-ids/{tenant}/agents");
    let body = json!({"name": "triage", "expected_revision": revision});
    api.post(&path, body, token)
}
