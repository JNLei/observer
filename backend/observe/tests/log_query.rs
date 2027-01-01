//! The draft query and fetch of log metadata (issue #86): who may read, whose logs, what a
//! reference is worth, what ends a read in progress, and what a faulty backend can do. The
//! backend is a fake in this process, so nothing here is evidence about a real store.
//! Synthetic data only.
//!
//! Credentials are issued as the operator's harness does it: from here, on the database of
//! the running server, because there is no route.

mod common;

use common::*;
use observer_observe::authority::{Authority, Capture, Key};
use observer_observe::{build_runtime, ingest::App, Config};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::{symlink, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

const QUERY: &str = "/api/v1/draft/log-metadata/query";
const FETCH: &str = "/api/v1/draft/log-metadata/fetch";
const SOCKET: &str = "OBSERVE_LOG_READ_SOCKET";
const HOUR: u64 = 3_600_000_000_000;
/// Start of every window here. Beyond what a double holds exactly.
const T: u64 = 1_800_000_000_000_000_001;

// ---------------------------------------------------------------------------
// The fake backend
// ---------------------------------------------------------------------------

/// Answers a path and a request with a whole HTTP reply.
type Answer = Arc<dyn Fn(&str, &Value) -> Vec<u8> + Send + Sync>;

struct Fake {
    socket: PathBuf,
    /// Every path and request, in order of arrival.
    calls: Arc<Mutex<Vec<(String, Value)>>>,
    answer: Arc<Mutex<Answer>>,
    /// What [`honest`] answers from: rows with the tenant stored beside them.
    rows: Arc<Mutex<Vec<Value>>>,
}

fn id(n: u64) -> String {
    format!("{}-{n}", "ab".repeat(16))
}

fn row(tenant: &str, n: u64, time_ns: u64, severity: u64) -> Value {
    let version = format!("{severity:064x}");
    json!({"tenant": tenant, "id": id(n), "time_ns": time_ns, "severity": severity,
        "version": version})
}

fn http(head: &str, body: &str) -> Vec<u8> {
    let length = body.len();
    format!("HTTP/1.1 {head}\r\ncontent-length: {length}\r\n\r\n{body}").into_bytes()
}

fn ok(body: &str) -> Vec<u8> {
    http("200 OK\r\ncontent-type: application/json", body)
}

/// What a sound backend says about `rows`.
fn honest(rows: &[Value], path: &str, asked: &Value) -> Value {
    let time = |row: &Value| row["time_ns"].as_u64().unwrap();
    let own = rows.iter().filter(|r| r["tenant"] == asked["tenant"]);
    let (mut found, limit): (Vec<_>, _) = match path {
        "/draft/v1/logs/range" => {
            let (start, end) = (&asked["start_ns"], &asked["end_ns"]);
            let window = start.as_u64().unwrap()..end.as_u64().unwrap();
            let limit = asked["limit"].as_u64().unwrap() as usize;
            (own.filter(|r| window.contains(&time(r))).collect(), limit)
        }
        "/draft/v1/logs/record" => {
            let same = |r: &&Value| r["id"] == asked["id"] && r["time_ns"] == asked["time_ns"];
            (own.filter(same).collect(), 1)
        }
        other => panic!("{other}"),
    };
    found.sort_by_key(|r| (time(r), r["id"].as_str().unwrap().to_owned()));
    let truncated = found.len() > limit;
    found.truncate(limit);
    json!({"tenant": asked["tenant"], "rows": found, "truncated": truncated, "withheld": false})
}

/// One request and its reply.
fn converse(
    stream: UnixStream,
    calls: &Mutex<Vec<(String, Value)>>,
    answer: &Mutex<Answer>,
) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream);
    let (mut path, mut length) = (String::new(), 0);
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            return Ok(());
        }
        let line = line.trim().to_ascii_lowercase();
        if let Some(rest) = line.strip_prefix("post ") {
            path = rest.split(' ').next().unwrap().to_owned();
        } else if let Some(n) = line.strip_prefix("content-length: ") {
            length = n.parse().unwrap();
        } else if line.is_empty() {
            break;
        } else {
            let harmless = ["host: localhost", "content-type: application/json"];
            assert!(harmless.contains(&line.as_str()), "{line}");
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    let asked: Value = serde_json::from_slice(&body).unwrap();
    calls.lock().unwrap().push((path.clone(), asked.clone()));
    let answer = answer.lock().unwrap().clone();
    reader.get_mut().write_all(&answer(&path, &asked))
}

impl Fake {
    fn start(root: &TempDir) -> Self {
        let fake = Self {
            socket: root.0.join("b.sock"),
            calls: Arc::default(),
            answer: Arc::new(Mutex::new(Arc::new(|_, _| unreachable!()))),
            rows: Arc::default(),
        };
        fake.be_honest();
        fake.listen();
        fake
    }

    fn listen(&self) {
        let listener = UnixListener::bind(&self.socket).unwrap();
        let (calls, answer) = (self.calls.clone(), self.answer.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let (stream, calls, answer) = (stream.unwrap(), calls.clone(), answer.clone());
                // The server may hang up before the reply, as after a timeout.
                std::thread::spawn(move || drop(converse(stream, &calls, &answer)));
            }
        });
    }

    fn answer(&self, answer: impl Fn(&str, &Value) -> Vec<u8> + Send + Sync + 'static) {
        *self.answer.lock().unwrap() = Arc::new(answer);
    }

    fn be_honest(&self) {
        let rows = self.rows.clone();
        self.answer(move |path, asked| ok(&honest(&rows.lock().unwrap(), path, asked).to_string()));
    }

    fn store(&self, rows: Vec<Value>) {
        *self.rows.lock().unwrap() = rows;
    }

    /// How often it was asked since the last time this was.
    fn asked(&self) -> usize {
        std::mem::take(&mut *self.calls.lock().unwrap()).len()
    }

    /// Answer honestly, but each time only once the receiver of the first channel has seen
    /// that a request arrived and something was sent into the second, or that is dropped.
    fn hold(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (arrived, arrivals) = mpsc::channel();
        let (go, gate) = mpsc::channel();
        let (arrived, gate) = (Mutex::new(arrived), Arc::new(Mutex::new(gate)));
        let rows = self.rows.clone();
        self.answer(move |path, asked| {
            // What it read before whatever happens meanwhile.
            let reply = honest(&rows.lock().unwrap(), path, asked);
            let _ = arrived.lock().unwrap().send(());
            let _ = gate.lock().unwrap().recv();
            ok(&reply.to_string())
        });
        (arrivals, go)
    }
}

// ---------------------------------------------------------------------------
// The server and its tenants
// ---------------------------------------------------------------------------

struct Server {
    dir: PathBuf,
    port: u16,
    owner: String,
    authority: Authority,
}

/// A service account that may read log metadata, and its credential for that.
#[derive(Clone)]
struct Reader {
    tenant: String,
    tenant_id: String,
    account: String,
    credential: String,
    token: String,
    /// An ordinary credential of the same account.
    ingest: String,
}

/// A server in this process, so that a test can set its limits and count references.
struct Local {
    server: Server,
    app: Arc<App>,
    fake: Fake,
    _runtime: tokio::runtime::Runtime,
    _root: TempDir,
}

impl std::ops::Deref for Local {
    type Target = Server;
    fn deref(&self) -> &Server {
        &self.server
    }
}

fn local() -> Local {
    local_with(Config::default().log_reference_ttl)
}

fn local_with(log_reference_ttl: Duration) -> Local {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let owner = provision(&dir, Capture::MetadataOnly).owner_token;
    let fake = Fake::start(&root);
    let cfg = Config {
        log_read_socket: Some(fake.socket.clone()),
        log_reference_ttl,
        ..Config::default()
    };
    let runtime = build_runtime(&cfg).unwrap();
    let (port, app) = runtime.block_on(spawn(&dir, cfg));
    Local {
        server: Server::new(&dir, port, owner),
        app,
        fake,
        _runtime: runtime,
        _root: root,
    }
}

fn field(r: &Response, key: &str) -> String {
    assert!(r.status < 300, "{}", String::from_utf8_lossy(&r.body));
    json_value(r)[key].as_str().unwrap().to_string()
}

/// Everything a client can compare: status, body and all headers but `Date`.
fn seen(r: &Response) -> (u16, Vec<String>, String) {
    let head = r.head.lines().filter(|l| !l.starts_with("date:"));
    let body = String::from_utf8(r.body.clone()).unwrap();
    (r.status, head.map(str::to_owned).collect(), body)
}

fn window(start_ns: u64, length: u64, limit: u64) -> Value {
    json!({"start_ns": start_ns, "end_ns": start_ns + length, "limit": limit})
}

fn is_refused(r: &Response, status: u16, outcome: &str) {
    assert_eq!(r.status, status, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(json_value(r), json!({"outcome": outcome}));
}

fn is_unavailable(r: &Response) {
    is_refused(r, 503, "unavailable");
}

impl Server {
    fn new(dir: &Path, port: u16, owner: String) -> Self {
        Self {
            dir: dir.to_owned(),
            port,
            owner,
            authority: Authority::open(dir, false).unwrap(),
        }
    }

    fn post(&self, path: &str, body: Value) -> Response {
        post_json(self.port, path, &body.to_string(), &self.owner)
    }

    fn get(&self, path: &str) -> Value {
        let auth = [("authorization", bearer(&self.owner))];
        json_value(&request(self.port, "GET", path, b"", &auth))
    }

    fn revision(&self, tenant_id: &str) -> i64 {
        let path = format!("/api/v1/tenant-ids/{tenant_id}/service-accounts");
        self.get(&path)["policy_revision"].as_i64().unwrap()
    }

    /// Public id of tenant `name`, made if missing, where the operator allows such reads.
    fn tenant(&self, name: &str) -> String {
        let made = self.post("/api/v1/tenants", json!({"tenant": name}));
        assert!(matches!(made.status, 201 | 409));
        let all = self.get("/api/v1/tenants");
        let all = all["tenants"].as_array().unwrap();
        let id = all.iter().find(|t| t["name"] == name).unwrap()["id"].clone();
        let id = id.as_str().unwrap().to_owned();
        assert!(allow(&self.dir, "log-metadata-reads", &id).0);
        id
    }

    /// The whole way to a reader: account `service` of tenant `tenant`, through the routes,
    /// then its credential through the library.
    fn reader(&self, tenant: &str, service: &str) -> Reader {
        let tenant_id = self.tenant(tenant);
        let path = format!("/api/v1/tenants/{tenant}/credentials");
        let body = json!({"service": service, "permissions": ["ingest_logs"]});
        let ingest = self.post(&path, body);
        let account = field(&ingest, "principal");
        let mut reader = Reader {
            tenant: tenant.into(),
            tenant_id,
            account,
            credential: String::new(),
            token: String::new(),
            ingest: field(&ingest, "token"),
        };
        assert_eq!(self.change(&reader, "add").status, 200);
        let now = self.revision(&reader.tenant_id);
        let owner = Key::from_token(&self.owner).unwrap();
        let issued = self
            .authority
            .issue_log_reader(&owner, &reader.tenant_id, &reader.account, now)
            .unwrap();
        reader.credential = issued.credential.id;
        reader.token = issued.credential.token;
        reader
    }

    fn account(&self, reader: &Reader, what: &str) -> String {
        let (tenant, account) = (&reader.tenant_id, &reader.account);
        format!("/api/v1/tenant-ids/{tenant}/service-accounts/{account}/{what}")
    }

    /// `add` or `remove` the account's right to read.
    fn change(&self, reader: &Reader, change: &str) -> Response {
        let now = self.revision(&reader.tenant_id);
        let body = json!({"expected_revision": now, change: ["read_log_metadata"]});
        self.post(&self.account(reader, "grants"), body)
    }

    fn revoke(&self, reader: &Reader) {
        let (tenant, credential) = (&reader.tenant, &reader.credential);
        let path = format!("/api/v1/tenants/{tenant}/credentials/{credential}");
        assert_eq!(delete_json(self.port, &path, &self.owner).status, 204);
    }

    fn query(&self, token: &str, body: Value) -> Response {
        post_json(self.port, QUERY, &body.to_string(), token)
    }

    fn fetch(&self, token: &str, reference: &str) -> Response {
        let body = json!({"reference": reference}).to_string();
        post_json(self.port, FETCH, &body, token)
    }

    /// The logs in the first hour from [`T`].
    fn logs(&self, token: &str) -> Vec<Value> {
        let r = self.query(token, window(T, HOUR, 100));
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        json_value(&r)["logs"].as_array().unwrap().clone()
    }

    /// A reference to the only log there.
    fn reference(&self, token: &str) -> String {
        let logs = self.logs(token);
        assert_eq!(logs.len(), 1);
        logs[0]["reference"].as_str().unwrap().to_owned()
    }

    fn ingests(&self, token: &str) {
        let logs = logs_request(vec![make_log(1)], vec![]);
        assert_eq!(post_logs(self.port, token, logs).status, 200);
    }
}

// ---------------------------------------------------------------------------
// Switching it on
// ---------------------------------------------------------------------------

/// Without the setting both routes are as unknown as any other path, even to a reader.
/// With it, so is everything beside them.
#[test]
fn off_by_default() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let (port, _child, owner, _, _) = start_full(&dir, "metadata_only");
    let server = Server::new(&dir, port, owner);
    let reader = server.reader("alpha", "svc");
    let body = window(T, HOUR, 1).to_string();
    let unknown = post_json(port, "/api/v1/draft/other", &body, &reader.token);
    is_refused(&unknown, 404, "not_found");
    for path in [QUERY, FETCH] {
        for body in [body.as_str(), r#"{"reference":"x"}"#, "{"] {
            let r = post_json(port, path, body, &reader.token);
            assert_eq!(seen(&r), seen(&unknown), "{path}");
        }
    }

    let f = local();
    let reader = f.reader("alpha", "svc");
    assert_eq!(f.logs(&reader.token), Vec::<Value>::new());
    assert_eq!(f.fake.asked(), 1);
    let auth = [("authorization", bearer(&reader.token))];
    for (method, path) in [
        ("GET", QUERY),
        ("GET", FETCH),
        ("POST", "/api/v1/draft/log-metadata"),
        ("POST", "/api/v1/draft/log-metadata/query/"),
        ("POST", "/draft/v1/logs/range"),
    ] {
        let r = request(f.port, method, path, body.as_bytes(), &auth);
        assert_eq!(seen(&r), seen(&unknown), "{method} {path}");
    }
    assert_eq!(f.fake.asked(), 0);
}

/// What can be in the socket's place, made at the first path. Where it can, it leads to the
/// socket at the second.
type Odd = (&'static str, fn(&Path, &Path));
const ODD: [Odd; 5] = [
    ("link", |node, real| symlink(real, node).unwrap()),
    ("dangling", |node, _| symlink("nowhere", node).unwrap()),
    ("second", |node, real| {
        std::fs::hard_link(real, node).unwrap()
    }),
    ("file", |node, _| std::fs::write(node, "").unwrap()),
    ("directory", |node, _| std::fs::create_dir(node).unwrap()),
];

/// The backend can only be a socket, itself and not a link to one, in a directory that
/// nobody else can enter. Another owner takes root, so `log_read.rs` tests that.
#[test]
fn only_a_private_socket_is_accepted() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    run_init(&dir);
    let open = root.0.join("open");
    std::fs::create_dir(&open).unwrap();
    std::fs::set_permissions(&open, PermissionsExt::from_mode(0o710)).unwrap();
    let link = root.0.join("link");
    symlink(&root.0, &link).unwrap();
    let real = root.0.join("real.sock");
    let _listener = UnixListener::bind(&real).unwrap();
    let refused = |socket: &Path| {
        let mut child = ChildGuard(
            std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"))
                .arg("serve")
                .arg(&dir)
                .env("OBSERVE_LISTEN", "127.0.0.1:0")
                .env(SOCKET, socket)
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap(),
        );
        // Its first line, or the end because it has exited.
        let mut said = String::new();
        let stdout = child.0.stdout.take().unwrap();
        BufReader::new(stdout).read_line(&mut said).unwrap();
        assert_eq!(said, "", "{socket:?}");
        assert!(!child.0.wait().unwrap().success(), "{socket:?}");
    };
    for socket in [
        PathBuf::new(),
        "b.sock".into(),
        "/".into(),
        "http://127.0.0.1:1".into(),
        "127.0.0.1:1".into(),
        open.join("b.sock"),
        link.join("b.sock"),
        root.0.join("missing/b.sock"),
        root.0.join("long".repeat(30)),
    ] {
        refused(&socket);
    }
    for (what, make) in ODD {
        let node = root.0.join(format!("odd-{what}"));
        make(&node, &real);
        refused(&node);
        std::fs::remove_file(&node)
            .or_else(|_| std::fs::remove_dir(&node))
            .unwrap();
    }
    // It need not exist yet.
    serve_with(&dir, &[(SOCKET, &root.0.join("b.sock"))]);

    // One that stops being private while the server runs is not used any more.
    let f = local();
    let reader = f.reader("alpha", "svc");
    let parent = f.fake.socket.parent().unwrap();
    let mode = |mode| std::fs::set_permissions(parent, PermissionsExt::from_mode(mode)).unwrap();
    mode(0o711);
    is_unavailable(&f.query(&reader.token, window(T, HOUR, 1)));
    assert_eq!(f.fake.asked(), 0);
    mode(0o700);
    assert_eq!(f.logs(&reader.token), Vec::<Value>::new());

    // Nor is anything that takes the socket's place, even where it leads to the same
    // backend, which would answer.
    f.fake.store(vec![row("alpha", 1, T, 9)]);
    let reference = f.reference(&reader.token);
    let real = parent.join("real.sock");
    std::fs::rename(&f.fake.socket, &real).unwrap();
    f.fake.asked();
    for (what, make) in ODD {
        make(&f.fake.socket, &real);
        is_unavailable(&f.query(&reader.token, window(T, HOUR, 1)));
        is_unavailable(&f.fetch(&reader.token, &reference));
        assert_eq!(f.fake.asked(), 0, "{what}");
        std::fs::remove_file(&f.fake.socket)
            .or_else(|_| std::fs::remove_dir(&f.fake.socket))
            .unwrap();
    }
    std::fs::rename(&real, &f.fake.socket).unwrap();
    assert_eq!(f.fetch(&reader.token, &reference).status, 200);
}

// ---------------------------------------------------------------------------
// Whose logs
// ---------------------------------------------------------------------------

/// Two tenants with equally named accounts and logs of the same id and time: each sees
/// only its own, and nothing but what was agreed.
#[test]
fn colliding_tenants_stay_apart() {
    let f = local();
    let (alpha, bravo) = (f.reader("alpha", "svc"), f.reader("bravo", "svc"));
    f.fake.store(vec![
        row("alpha", 7, T, 5),
        row("bravo", 7, T, 17),
        row("bravo", 8, T, 0),
    ]);
    let mut references = Vec::new();
    for (reader, severities) in [(&alpha, vec![5]), (&bravo, vec![17, 0])] {
        let r = f.query(&reader.token, window(T, 1, 100));
        let logs = json_value(&r)["logs"].as_array().unwrap().clone();
        let expected: Vec<_> = logs
            .iter()
            .zip(&severities)
            .map(|(log, severity)| {
                json!({"reference": log["reference"], "time_ns": T, "severity": severity})
            })
            .collect();
        let whole = json!({"logs": expected, "truncated": false, "withheld": false});
        assert_eq!(json_value(&r), whole);
        assert_eq!(logs.len(), severities.len());
        for log in logs {
            let reference = log["reference"].as_str().unwrap().to_owned();
            assert_eq!(reference.len(), 32);
            let fetched = f.fetch(&reader.token, &reference);
            assert_eq!(fetched.status, 200);
            assert_eq!(json_value(&fetched), json!({"log": log}));
            references.push(reference);
        }
    }
    // The tenant is the authority's name for it, the request exactly this.
    let calls = std::mem::take(&mut *f.fake.calls.lock().unwrap());
    let range = |tenant| {
        let body = json!({"tenant": tenant, "start_ns": T, "end_ns": T + 1, "limit": 100});
        ("/draft/v1/logs/range".to_owned(), body)
    };
    let record = |tenant, n| {
        let body = json!({"tenant": tenant, "id": id(n), "time_ns": T});
        ("/draft/v1/logs/record".to_owned(), body)
    };
    let expected = [
        range("alpha"),
        record("alpha", 7),
        range("bravo"),
        record("bravo", 7),
        record("bravo", 8),
    ];
    assert_eq!(calls, expected);

    // A reference is worth nothing to the other tenant, nor to another account of its own.
    let other = f.reader("alpha", "other");
    let forged = f.fetch(&alpha.token, &"0".repeat(32));
    is_refused(&forged, 404, "not_found");
    for (token, reference) in [
        (&bravo.token, &references[0]),
        (&alpha.token, &references[1]),
        (&other.token, &references[0]),
    ] {
        assert_eq!(seen(&f.fetch(token, reference)), seen(&forged));
    }
    assert_eq!(f.fake.asked(), 0);
    assert_eq!(f.fetch(&alpha.token, &references[0]).status, 200);
}

/// The backend knows tenants by name, so a name must mean one tenant.
#[test]
fn a_tenant_name_is_unique() {
    let f = local();
    f.reader("bravo", "svc");
    for name in ["alpha", "bravo"] {
        let again = f.post("/api/v1/tenants", json!({"tenant": name}));
        assert_eq!(again.status, 409);
        for near in [name.to_uppercase(), format!("{name} "), format!("{name}\0")] {
            let r = f.post("/api/v1/tenants", json!({"tenant": near}));
            assert_eq!(r.status, 400, "{near:?}");
        }
    }
    let db = rusqlite::Connection::open(f.dir.join("authority.sqlite")).unwrap();
    let twice = db.execute("UPDATE tenants SET name='alpha' WHERE name='bravo'", []);
    assert!(twice.unwrap_err().to_string().contains("UNIQUE"));
}

/// Rotating the credential changes neither the reader nor its references.
#[test]
fn a_rotated_credential_goes_on() {
    let f = local();
    let old = f.reader("alpha", "svc");
    f.fake.store(vec![row("alpha", 1, T, 9)]);
    let reference = f.reference(&old.token);
    let (tenant, credential) = (&old.tenant_id, &old.credential);
    let path = format!("/api/v1/tenant-ids/{tenant}/credentials/{credential}/rotate");
    let token = field(&post_json(f.port, &path, "", &f.owner), "token");
    assert_eq!(f.fetch(&token, &reference).status, 200);
    f.revoke(&old);
    is_refused(&f.fetch(&old.token, &reference), 401, "denied");
    assert_eq!(f.fetch(&token, &reference).status, 200);
    assert_eq!(f.logs(&token).len(), 1);
}

/// Logs come by time in `[start, end)`, and both notes about missing ones get through.
#[test]
fn a_page_says_what_is_missing() {
    let f = local();
    let token = f.reader("alpha", "svc").token;
    let end = T + HOUR;
    let rows = [(3, T - 1), (1, T + 1), (2, T), (5, end - 1), (4, end)];
    f.fake
        .store(rows.map(|(n, time)| row("alpha", n, time, n)).into());
    let page = |limit| {
        let mut page = json_value(&f.query(&token, window(T, HOUR, limit)));
        let logs = page["logs"].take();
        let logs = logs.as_array().unwrap().iter();
        let severities: Vec<_> = logs.map(|l| l["severity"].as_u64().unwrap()).collect();
        (severities, page["truncated"] == true)
    };
    assert_eq!(page(2), (vec![2, 1], true));
    assert_eq!(page(3), (vec![2, 1, 5], false));
    for (truncated, withheld) in [(true, false), (false, true), (true, true)] {
        f.fake.answer(move |_, _| {
            ok(
                &json!({"tenant": "alpha", "rows": [], "truncated": truncated,
                    "withheld": withheld})
                .to_string(),
            )
        });
        let r = f.query(&token, window(T, HOUR, 1));
        let expected = json!({"logs": [], "truncated": truncated, "withheld": withheld});
        assert_eq!(json_value(&r), expected);
    }
}

// ---------------------------------------------------------------------------
// Refusals
// ---------------------------------------------------------------------------

/// Nobody but a reader gets as far as the backend, or even to an opinion on the request.
#[test]
fn nobody_else_reads() {
    let f = local();
    let reader = f.reader("alpha", "svc");
    let tenant = format!("/api/v1/tenant-ids/{}", reader.tenant_id);
    assert!(allow_agent_tasks(&f.dir, &reader.tenant_id).0);
    assert!(allow(&f.dir, "member-management", &reader.tenant_id).0);
    let now = || json!(f.revision(&reader.tenant_id));
    let agent = field(
        &create_agent(f.port, &f.owner, &reader.tenant_id, "triage"),
        "id",
    );
    let body = json!({"name": "ann", "expected_revision": now()});
    let member = field(&f.post(&format!("{tenant}/members"), body), "token");
    let task = |seconds: u64| {
        let body = json!({"task": "check", "expected_revision": now(),
            "lifetime_seconds": seconds});
        field(
            &f.post(&format!("{tenant}/agents/{agent}/tasks"), body),
            "token",
        )
    };
    let (expired, task) = (task(1), task(60));
    std::thread::sleep(Duration::from_millis(1100));

    for (what, token, status) in [
        ("made up", &"0".repeat(64), 401),
        ("owner", &f.owner, 401),
        ("member", &member, 401),
        ("task", &task, 401),
        ("expired task", &expired, 401),
        ("ingest credential", &reader.ingest, 403),
    ] {
        for r in [
            f.query(token, window(T, HOUR, 1)),
            f.query(token, json!("nonsense")),
            f.fetch(token, "x"),
        ] {
            assert_eq!(r.status, status, "{what}");
            assert_eq!(json_value(&r), json!({"outcome": "denied"}), "{what}");
        }
    }
    for path in [QUERY, FETCH] {
        for auth in [None, Some("Bearer x"), Some("Basic eDp5")] {
            let auth: Vec<_> = auth
                .iter()
                .map(|a| ("authorization", a.to_string()))
                .collect();
            is_refused(&request(f.port, "POST", path, b"{}", &auth), 401, "denied");
        }
    }
    assert_eq!(f.fake.asked(), 0);
    assert_eq!(f.app.log_references(), 0);
}

/// A request names a window and a limit or a reference, and nothing else.
#[test]
fn malformed_requests_are_refused() {
    let f = local();
    let token = f.reader("alpha", "svc").token;
    let with = |key: &str, value: Value| {
        let mut body = window(T, HOUR, 1);
        body[key] = value;
        body
    };
    let bad = [
        with("tenant", json!("bravo")),
        with("subject", json!("x")),
        with("cursor", json!("x")),
        with("limit", json!(0)),
        with("limit", json!(101)),
        with("limit", json!("1")),
        with("limit", Value::Null),
        with("end_ns", json!(T)),
        with("end_ns", json!(T - 1)),
        with("end_ns", json!(T + HOUR + 1)),
        with("start_ns", json!(-1)),
        with("start_ns", json!(1.5)),
        json!({"start_ns": T, "limit": 1}),
        json!({"end_ns": T, "limit": 1}),
        json!({"start_ns": T, "end_ns": T + 1}),
        json!({}),
        json!([]),
    ];
    for body in bad {
        is_refused(&f.query(&token, body.clone()), 400, "invalid_request");
    }
    for body in [
        json!({}),
        json!({"reference": 1}),
        json!({"reference": "x", "tenant": "bravo"}),
    ] {
        let r = post_json(f.port, FETCH, &body.to_string(), &token);
        is_refused(&r, 400, "invalid_request");
    }
    let good = window(T, HOUR, 1).to_string();
    let named = post_json(f.port, &format!("{QUERY}?tenant=bravo"), &good, &token);
    is_refused(&named, 400, "invalid_request");
    let mut headers = vec![
        ("authorization", bearer(&token)),
        ("content-type", "application/json".into()),
        ("x-scope-orgid", "bravo".into()),
    ];
    let r = request(f.port, "POST", QUERY, good.as_bytes(), &headers);
    is_refused(&r, 400, "invalid_request");
    headers.truncate(1);
    let r = request(f.port, "POST", QUERY, good.as_bytes(), &headers);
    is_refused(&r, 415, "unsupported_media");
    let long = format!("{good}{}", " ".repeat(4096));
    is_refused(
        &post_json(f.port, QUERY, &long, &token),
        413,
        "request_limit",
    );
    assert_eq!(f.fake.asked(), 0);
    assert_eq!(f.query(&token, window(T, HOUR, 100)).status, 200);
    assert_eq!(f.query(&token, window(0, 1, 1)).status, 200);
}

/// A reference that is no longer good looks exactly like one that never was.
#[test]
fn unusable_references_look_alike() {
    let f = local();
    let token = f.reader("alpha", "svc").token;
    let stored = row("alpha", 1, T, 9);
    f.fake.store(vec![stored.clone()]);
    let reference = f.reference(&token);
    let forged = seen(&f.fetch(&token, &"f".repeat(32)));
    assert_eq!(forged.0, 404);
    for text in ["", "x", &reference[1..], &reference.to_uppercase(), &id(1)] {
        assert_eq!(seen(&f.fetch(&token, text)), forged, "{text:?}");
    }
    assert_eq!(f.fake.asked(), 1, "the query");

    let changed = |key: &str, value: Value| {
        let mut row = stored.clone();
        row[key] = value;
        vec![row]
    };
    for rows in [
        vec![],
        changed("severity", json!(10)),
        changed("version", json!("e".repeat(64))),
        changed("time_ns", json!(T + 1)),
        changed("tenant", json!("bravo")),
    ] {
        f.fake.store(rows.clone());
        assert_eq!(seen(&f.fetch(&token, &reference)), forged, "{rows:?}");
        assert_eq!(f.fake.asked(), 1);
    }
    let ambiguous = json!({"tenant": "alpha", "rows": [], "truncated": false, "withheld": true});
    f.fake.answer(move |_, _| ok(&ambiguous.to_string()));
    assert_eq!(seen(&f.fetch(&token, &reference)), forged);
    f.fake.be_honest();
    f.fake.store(vec![stored]);
    assert_eq!(f.fetch(&token, &reference).status, 200);
}

/// So does an expired one, also if it expires while the backend is asked.
#[test]
fn references_expire() {
    let f = local_with(Duration::from_millis(1500));
    let token = f.reader("alpha", "svc").token;
    f.fake.store(vec![row("alpha", 1, T, 9)]);
    let forged = seen(&f.fetch(&token, &"f".repeat(32)));
    let reference = f.reference(&token);
    let start = Instant::now();
    let (arrived, go) = f.fake.hold();
    let late = std::thread::scope(|s| {
        let late = s.spawn(|| f.fetch(&token, &reference));
        arrived.recv_timeout(Duration::from_secs(5)).unwrap();
        std::thread::sleep(Duration::from_millis(1550).saturating_sub(start.elapsed()));
        drop(go);
        late.join().unwrap()
    });
    assert_eq!(seen(&late), forged);
    f.fake.asked();
    assert_eq!(seen(&f.fetch(&token, &reference)), forged);
    assert_eq!(f.fake.asked(), 0);
}

/// References do not outlive the process. The readers do.
#[test]
fn a_restart_ends_references() {
    let root = TempDir::new();
    let dir = root.0.join("state");
    let owner = provision(&dir, Capture::MetadataOnly).owner_token;
    let fake = Fake::start(&root);
    let env = [(SOCKET, fake.socket.as_path())];
    let (port, mut child) = serve_with(&dir, &env);
    let before = Server::new(&dir, port, owner);
    let token = before.reader("alpha", "svc").token;
    fake.store(vec![row("alpha", 1, T, 9)]);
    let reference = before.reference(&token);
    assert_eq!(before.fetch(&token, &reference).status, 200);
    child.kill();
    child.wait();

    let (port, _child) = serve_with(&dir, &env);
    let after = Server::new(&dir, port, before.owner);
    let old = after.fetch(&token, &reference);
    is_refused(&old, 404, "not_found");
    assert_eq!(seen(&old), seen(&after.fetch(&token, &"f".repeat(32))));
    let new = after.reference(&token);
    assert_ne!(new, reference);
    assert_eq!(after.fetch(&token, &new).status, 200);
}

// ---------------------------------------------------------------------------
// Losing access
// ---------------------------------------------------------------------------

/// Everything that ends a reader, and the status it gets from then on.
type End = (&'static str, u16, fn(&Server, &Reader));
const ENDS: [End; 4] = [
    ("revoked", 401, |s, r| s.revoke(r)),
    ("withdrawn", 403, |s, r| {
        assert_eq!(s.change(r, "remove").status, 200)
    }),
    ("disabled", 401, |s, r| {
        assert!(allow(&s.dir, "service-account-disable", &r.tenant_id).0);
        let body = json!({"expected_revision": s.revision(&r.tenant_id)});
        assert_eq!(s.post(&s.account(r, "disable"), body).status, 200);
    }),
    // Refused beside `serve`, which holds a lock that the server here does not take.
    ("invalidated", 403, |s, _| {
        let ended = s.authority.invalidate_restored_log_readers(&s.dir);
        assert_eq!(ended, Ok(1));
    }),
];

/// Send `ask` with the backend holding its reply, do `meanwhile`, then let it reply.
fn during(f: &Local, ask: impl Fn() -> Response + Sync, meanwhile: impl FnOnce()) -> Response {
    let (arrived, go) = f.fake.hold();
    let reply = std::thread::scope(|s| {
        let asking = s.spawn(&ask);
        arrived.recv_timeout(Duration::from_secs(5)).unwrap();
        meanwhile();
        drop(go);
        asking.join().unwrap()
    });
    f.fake.be_honest();
    reply
}

/// Whatever ends the access stops a read that the backend is already answering, and every
/// later one before the backend is asked. Nothing is released and no reference made.
#[test]
fn lost_access_stops_reads() {
    for (what, status, end) in ENDS {
        for op in ["query", "fetch", "fetch of a deleted log"] {
            let f = local();
            let reader = f.reader("alpha", "svc");
            f.fake.store(vec![row("alpha", 1, T, 9)]);
            let reference = f.reference(&reader.token);
            let query = || f.query(&reader.token, window(T, HOUR, 1));
            let fetch = || f.fetch(&reader.token, &reference);
            let ask = || if op == "query" { query() } else { fetch() };
            // Control: a change that leaves the access alone does not stop it.
            let unrelated = || {
                let made = f.post("/api/v1/tenants", json!({"tenant": "bravo"}));
                assert_eq!(made.status, 201);
            };
            assert_eq!(during(&f, ask, unrelated).status, 200);

            if op == "fetch of a deleted log" {
                f.fake.store(vec![]);
            }
            let held = f.app.log_references();
            let stopped = during(&f, ask, || end(&f, &reader));
            assert_eq!(stopped.status, status, "{what} {op}");
            assert_eq!(json_value(&stopped), json!({"outcome": "denied"}));
            f.fake.asked();
            for later in [query(), fetch(), f.fetch(&reader.token, "x")] {
                assert_eq!(seen(&later), seen(&stopped), "{what} {op}");
            }
            assert_eq!(f.fake.asked(), 0);
            assert_eq!(f.app.log_references(), held, "{what} {op}");
        }
    }
}

/// The access is decided again right before the backend is asked. Here it ends after the
/// first decision, which the server shows by asking for the body.
#[test]
fn lost_access_stops_a_read_before_the_backend() {
    for (path, body) in [
        (QUERY, window(T, HOUR, 1)),
        (FETCH, json!({"reference": "REFERENCE"})),
    ] {
        for ends in [false, true] {
            let f = local();
            let reader = f.reader("alpha", "svc");
            f.fake.store(vec![row("alpha", 1, T, 9)]);
            let reference = f.reference(&reader.token);
            let body = body.to_string().replace("REFERENCE", &reference);
            f.fake.asked();

            let mut stream = std::net::TcpStream::connect(("127.0.0.1", f.port)).unwrap();
            let (auth, length) = (bearer(&reader.token), body.len());
            let head = format!(
                "POST {path} HTTP/1.1\r\nHost: x\r\nAuthorization: {auth}\r\n\
                 Content-Type: application/json\r\nContent-Length: {length}\r\n\
                 Expect: 100-continue\r\n\r\n"
            );
            stream.write_all(head.as_bytes()).unwrap();
            let go_on = b"HTTP/1.1 100 Continue\r\n\r\n";
            let mut said = vec![0; go_on.len()];
            stream.read_exact(&mut said).unwrap();
            assert_eq!(said, go_on);
            if ends {
                f.revoke(&reader);
            }
            stream.write_all(body.as_bytes()).unwrap();
            let mut reply = String::new();
            stream.read_to_string(&mut reply).unwrap();
            let expected = if ends { "HTTP/1.1 401" } else { "HTTP/1.1 200" };
            assert!(reply.starts_with(expected), "{reply}");
            assert_eq!(f.fake.asked(), usize::from(!ends));
        }
    }
}

/// An authority that cannot be read refuses, before the backend is asked and after.
#[test]
fn an_unreadable_authority_releases_nothing() {
    let f = local();
    let token = f.reader("alpha", "svc").token;
    f.fake.store(vec![row("alpha", 1, T, 9)]);
    let reference = f.reference(&token);
    f.fake.asked();
    let db = rusqlite::Connection::open(f.dir.join("authority.sqlite")).unwrap();
    for fetch in [false, true] {
        let ask = || match fetch {
            false => f.query(&token, window(T, HOUR, 1)),
            true => f.fetch(&token, &reference),
        };
        is_unavailable(&during(&f, ask, || {
            db.execute_batch("BEGIN EXCLUSIVE").unwrap()
        }));
        assert_eq!(f.fake.asked(), 1);
        is_unavailable(&ask());
        assert_eq!(f.fake.asked(), 0);
        db.execute_batch("ROLLBACK").unwrap();
        assert_eq!(f.app.log_references(), 1);
        assert_eq!(f.fetch(&token, &reference).status, 200);
        f.fake.asked();
    }
}

// ---------------------------------------------------------------------------
// The backend fails
// ---------------------------------------------------------------------------

/// Whatever is wrong with the backend is one fixed refusal, never an empty answer, and
/// intake and status go on.
#[test]
fn a_faulty_backend_is_unavailable() {
    let f = local();
    let reader = f.reader("alpha", "svc");
    let token = &reader.token;
    let stored = vec![row("alpha", 1, T, 9)];
    f.fake.store(stored.clone());
    let reference = f.reference(token);
    let good = json!({"tenant": "alpha", "rows": stored, "truncated": false, "withheld": false});
    let json_type = "content-type: application/json";

    std::fs::remove_file(&f.fake.socket).unwrap();
    let down = f.query(token, window(T, HOUR, 1));
    is_unavailable(&down);
    let refused = |what: &str| {
        for r in [
            f.query(token, window(T, HOUR, 1)),
            f.fetch(token, &reference),
        ] {
            assert_eq!(seen(&r), seen(&down), "{what}");
        }
    };
    refused("down");
    f.ingests(&reader.ingest);
    f.fake.listen();

    let body = good.to_string();
    let padded = |length: usize| format!("{body}{}", " ".repeat(length - body.len()));
    let found = format!("302 Found\r\nlocation: /draft/v1/logs/range\r\n{json_type}");
    let zipped = format!("200 OK\r\n{json_type}\r\ncontent-encoding: gzip");
    let replies = [
        ("error", http(&format!("500 Error\r\n{json_type}"), &body)),
        ("redirect", http(&found, &body)),
        ("partial", http(&format!("206 Part\r\n{json_type}"), &body)),
        ("no type", http("200 OK", &body)),
        (
            "other type",
            http("200 OK\r\ncontent-type: text/html", &body),
        ),
        ("encoded", http(&zipped, &body)),
        ("no HTTP", b"garbage\r\n\r\n".to_vec()),
        ("nothing", Vec::new()),
        ("no JSON", ok("garbage")),
        ("empty", ok("")),
        ("two", ok(&body.repeat(2))),
        ("too long", ok(&padded(64 * 1024 + 1))),
        ("cut off", {
            let mut reply = ok(&body);
            reply.pop();
            reply
        }),
    ];
    for (what, reply) in replies {
        f.fake.asked();
        f.fake.answer(move |_, _| reply.clone());
        refused(what);
        assert_eq!(f.fake.asked(), 2, "{what}: asked once each");
    }
    let whole = ok(&padded(64 * 1024));
    f.fake.answer(move |_, _| whole.clone());
    assert_eq!(f.query(token, window(T, HOUR, 1)).status, 200);

    // Too slow. Meanwhile the rest of the server goes on.
    let (arrived, go) = f.fake.hold();
    let start = Instant::now();
    std::thread::scope(|s| {
        let slow = s.spawn(|| refused("slow"));
        arrived.recv_timeout(Duration::from_secs(5)).unwrap();
        f.ingests(&reader.ingest);
        assert!(start.elapsed() < Duration::from_secs(2), "not meanwhile");
        slow.join().unwrap();
    });
    assert!(start.elapsed() >= Duration::from_secs(4));
    drop(go);

    f.fake.be_honest();
    assert_eq!(f.fetch(token, &reference).status, 200);
    assert_eq!(f.app.log_references(), 2, "only of the two good queries");
}

/// A reply that breaks the contract in any one place is refused whole.
#[test]
fn a_reply_must_keep_the_contract() {
    let f = local();
    let token = f.reader("alpha", "svc").token;
    f.fake.store(vec![row("alpha", 1, T, 9)]);
    let reference = f.reference(&token);
    let page = |rows: Vec<Value>| json!({"tenant": "alpha", "rows": rows, "truncated": false, "withheld": false});
    let one = |key: &str, value: Value| {
        let mut row = row("alpha", 1, T, 9);
        row[key] = value;
        page(vec![row])
    };
    let whole = |key: &str, value: Value| {
        let mut page = page(vec![]);
        page[key] = value;
        page
    };
    let without = |key: &str| {
        let mut row = row("alpha", 1, T, 9);
        row.as_object_mut().unwrap().remove(key);
        page(vec![row])
    };
    let at = |n, time| row("alpha", n, time, 9);
    // For both reads, then only for a query of two logs in an hour, then only for a fetch.
    let both = vec![
        whole("tenant", json!("bravo")),
        whole("tenant", Value::Null),
        whole("more", json!(1)),
        whole("truncated", json!(0)),
        whole("withheld", Value::Null),
        whole("rows", Value::Null),
        json!({"tenant": "alpha", "rows": []}),
        one("tenant", json!("bravo")),
        one("tenant", json!("")),
        one("body", json!("text")),
        one("id", json!("1")),
        one("id", json!(format!("{}-01", "ab".repeat(16)))),
        one("version", json!("")),
        one("version", json!("E".repeat(64))),
        one("severity", json!(25)),
        one("severity", json!(-1)),
        one("severity", Value::Null),
        one("severity", json!("9")),
        one("time_ns", json!(T - 1)),
        one("time_ns", json!(T + HOUR)),
        one("time_ns", json!(T.to_string())),
        without("tenant"),
        without("severity"),
        without("version"),
        page(vec![at(1, T), at(2, T), at(3, T)]),
    ];
    let query = vec![
        page(vec![at(1, T + 1), at(2, T)]),
        page(vec![at(2, T), at(1, T)]),
        page(vec![at(1, T), at(1, T)]),
        page(vec![at(1, T), at(1, T + 1)]),
        page(vec![at(1, T), row("bravo", 2, T, 9)]),
    ];
    let mut truncated = one("severity", json!(9));
    truncated["truncated"] = json!(true);
    let mut withheld = one("severity", json!(9));
    withheld["withheld"] = json!(true);
    let fetch = vec![
        page(vec![at(2, T)]),
        page(vec![at(1, T), at(2, T)]),
        page(vec![at(1, T + 1)]),
        whole("truncated", json!(true)),
        truncated,
        withheld,
    ];
    let refused = |bad: &[Value], queries: bool, fetches: bool| {
        for reply in bad {
            let bytes = ok(&reply.to_string());
            f.fake.answer(move |_, _| bytes.clone());
            let asks = [
                queries.then(|| f.query(&token, window(T, HOUR, 2))),
                fetches.then(|| f.fetch(&token, &reference)),
            ];
            for r in asks.iter().flatten() {
                assert_eq!(r.status, 503, "{reply}");
                is_unavailable(r);
            }
        }
    };
    refused(&both, true, true);
    refused(&query, true, false);
    refused(&fetch, false, true);
    assert_eq!(f.app.log_references(), 1);

    let sound = ok(&page(vec![at(1, T), at(2, T)]).to_string());
    f.fake.answer(move |_, _| sound.clone());
    assert_eq!(f.query(&token, window(T, HOUR, 2)).status, 200);
}

/// Few reads run at once, fewer for one tenant, and one too many is refused at once. Intake
/// has nothing to do with that.
#[test]
fn reads_are_bounded() {
    let f = local();
    let readers = ["alpha", "bravo", "charlie"].map(|tenant| f.reader(tenant, "svc"));
    let ask = |n: usize| f.query(&readers[n].token, window(T, HOUR, 1));
    let (arrived, go) = f.fake.hold();
    std::thread::scope(|s| {
        let mut asking = Vec::new();
        let mut start = |n: usize| {
            asking.push(s.spawn(move || ask(n)));
            arrived.recv_timeout(Duration::from_secs(5)).unwrap();
        };
        start(0);
        start(0);
        is_unavailable(&ask(0));
        start(1);
        start(1);
        is_unavailable(&ask(2));
        assert_eq!(f.fake.asked(), 4);
        f.ingests(&readers[0].ingest);
        drop(go);
        for read in asking {
            assert_eq!(read.join().unwrap().status, 200);
        }
    });
    assert_eq!(ask(0).status, 200);
    assert_eq!(ask(2).status, 200);
}
