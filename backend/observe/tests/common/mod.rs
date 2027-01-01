//! Shared test helpers: synthetic OTLP fixtures, an in-process server, a raw
//! HTTP client, and authority provisioning. Synthetic data only.

#![allow(dead_code)]

pub mod attempt_sink;

use observer_observe::{
    authority::{Action, Authority, Capture, CredentialConfig, Key, TenantConfig},
    ingest::App,
    Config,
};
use opentelemetry_proto::tonic::{
    collector::logs::v1::ExportLogsServiceRequest,
    collector::trace::v1::ExportTraceServiceRequest,
    common::v1::{any_value, AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList},
    logs::v1::{LogRecord, ResourceLogs, ScopeLogs},
    resource::v1::Resource,
    trace::v1::{ResourceSpans, ScopeSpans, Span, Status},
};
use prost::Message;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

pub const CANARY: &str = "p1-secret-00cafec0de";

pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

// ---------------------------------------------------------------------------
// Fixture builders (synthetic only)
// ---------------------------------------------------------------------------

pub fn any_string(s: &str) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::StringValue(s.to_string())),
    }
}

/// Extract the string value of an `AnyValue` (panics if it is not a string).
pub fn any_string_of(v: &AnyValue) -> &str {
    match v.value.as_ref() {
        Some(any_value::Value::StringValue(s)) => s,
        other => panic!("expected string value, got {other:?}"),
    }
}

pub fn kv(key: &str, v: AnyValue) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(v),
        key_strindex: 0,
    }
}

/// A secret nested inside array -> kvlist, to prove recursive redaction.
pub fn nested_canary() -> KeyValue {
    kv(
        "nested",
        AnyValue {
            value: Some(any_value::Value::ArrayValue(ArrayValue {
                values: vec![AnyValue {
                    value: Some(any_value::Value::KvlistValue(KeyValueList {
                        values: vec![kv("token", any_string(CANARY))],
                    })),
                }],
            })),
        },
    )
}

pub fn resource(attrs: Vec<KeyValue>) -> Resource {
    Resource {
        attributes: attrs,
        ..Default::default()
    }
}

pub fn make_log(seq: u64) -> LogRecord {
    LogRecord {
        time_unix_nano: now_ns(),
        observed_time_unix_nano: now_ns(),
        severity_number: 9,
        severity_text: "INFO".into(),
        body: Some(any_string(&format!("log body {seq}"))),
        attributes: vec![kv("http.method", any_string("GET"))],
        dropped_attributes_count: 0,
        flags: 0x0001_00ff, // high bits preserved, never truncated to u8
        trace_id: vec![1u8; 16],
        span_id: vec![2u8; 8],
        ..Default::default()
    }
}

pub fn make_span(seq: u64) -> Span {
    let start = now_ns() - 1_000;
    Span {
        trace_id: vec![3u8; 16],
        span_id: vec![(seq as u8).wrapping_add(4); 8],
        parent_span_id: vec![],
        name: format!("op-{seq}"),
        kind: 1,
        start_time_unix_nano: start,
        end_time_unix_nano: start + 1_000_000,
        attributes: vec![kv("span.attr", any_string("value"))],
        dropped_attributes_count: 0,
        events: vec![opentelemetry_proto::tonic::trace::v1::span::Event {
            time_unix_nano: start + 100,
            name: "exception".into(),
            attributes: vec![kv("exception.message", any_string("boom"))],
            ..Default::default()
        }],
        links: vec![],
        status: Some(Status {
            code: 2,
            message: "error".into(),
        }),
        ..Default::default()
    }
}

pub fn logs_request(records: Vec<LogRecord>, resource_attrs: Vec<KeyValue>) -> Vec<u8> {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(resource(resource_attrs)),
            scope_logs: vec![ScopeLogs {
                scope: Some(InstrumentationScope {
                    name: "p1-fixture".into(),
                    version: "0.1.0".into(),
                    attributes: vec![],
                    dropped_attributes_count: 0,
                }),
                log_records: records,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
    .encode_to_vec()
}

pub fn scope(name: &str, version: &str) -> InstrumentationScope {
    InstrumentationScope {
        name: name.into(),
        version: version.into(),
        ..Default::default()
    }
}

/// Full-control log request: caller supplies resource/scope schema URLs and the
/// instrumentation scope (for scope name/version redaction tests).
pub fn logs_request_ex(
    records: Vec<LogRecord>,
    resource_attrs: Vec<KeyValue>,
    schema_url: &str,
    scope: InstrumentationScope,
    scope_schema_url: &str,
) -> Vec<u8> {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(resource(resource_attrs)),
            scope_logs: vec![ScopeLogs {
                scope: Some(scope),
                log_records: records,
                schema_url: scope_schema_url.to_string(),
            }],
            schema_url: schema_url.to_string(),
        }],
    }
    .encode_to_vec()
}

/// Full-control trace request (mirror of [`logs_request_ex`]).
pub fn traces_request_ex(
    spans: Vec<Span>,
    resource_attrs: Vec<KeyValue>,
    schema_url: &str,
    scope: InstrumentationScope,
    scope_schema_url: &str,
) -> Vec<u8> {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(resource(resource_attrs)),
            scope_spans: vec![ScopeSpans {
                scope: Some(scope),
                spans,
                schema_url: scope_schema_url.to_string(),
            }],
            schema_url: schema_url.to_string(),
        }],
    }
    .encode_to_vec()
}

pub fn traces_request(spans: Vec<Span>, resource_attrs: Vec<KeyValue>) -> Vec<u8> {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(resource(resource_attrs)),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "p1-fixture".into(),
                    version: "0.1.0".into(),
                    attributes: vec![],
                    dropped_attributes_count: 0,
                }),
                spans,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
    .encode_to_vec()
}

pub fn gzip(data: &[u8]) -> Vec<u8> {
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Write as _;
    let mut e = GzEncoder::new(Vec::new(), Compression::default());
    e.write_all(data).unwrap();
    e.finish().unwrap()
}

// ---------------------------------------------------------------------------
// Provisioning
// ---------------------------------------------------------------------------

/// Turns a current authority without credentials for log metadata back into format 10.
pub const TO_FORMAT_10: &str = "
    DROP TABLE reader_audit;
    DELETE FROM sqlite_sequence WHERE name='reader_audit';
    DROP TRIGGER reader_new;
    DROP TRIGGER reader_unchanged;
    DROP TRIGGER grant_log_metadata;
    ALTER TABLE credentials DROP COLUMN log_metadata_grant;
    DELETE FROM grants WHERE resource='log_metadata';
    PRAGMA writable_schema=ON;
    UPDATE sqlite_master SET sql=replace(sql,',
        ''read:log_metadata'',''grant:log_metadata''','')
        WHERE name='grants';
    PRAGMA writable_schema=RESET;
    PRAGMA user_version=10;";

/// Turns a format 10 authority without members back into format 9.
pub const TO_FORMAT_9: &str = "
    DROP TABLE member_audit;
    DROP TABLE members;
    DELETE FROM sqlite_sequence WHERE name='member_audit';
    DELETE FROM grants WHERE action='manage';
    PRAGMA writable_schema=ON;
    UPDATE sqlite_master SET sql=replace(sql,',
        ''manage:members''','')
        WHERE name='grants';
    PRAGMA writable_schema=RESET;
    PRAGMA user_version=9;";

/// Turns a format 9 authority back into format 8: no right to list or disable agents or
/// to disable service accounts, nor room for one, and no record of disabling.
pub const TO_FORMAT_8: &str = "
    DROP TABLE principal_audit;
    DELETE FROM sqlite_sequence WHERE name='principal_audit';
    DELETE FROM grants WHERE action='disable' OR (action='discover' AND resource='agents');
    PRAGMA writable_schema=ON;
    UPDATE sqlite_master SET sql=replace(sql,',
        ''discover:agents'',''disable:agents'',''disable:service_accounts''','')
        WHERE name='grants';
    PRAGMA writable_schema=RESET;
    PRAGMA user_version=8;";

/// Turns a format 8 authority back into format 7: tickets without a time, and no record
/// of them.
pub const TO_FORMAT_7: &str = "
    DROP TRIGGER ticket_new;
    DROP TRIGGER ticket_changed;
    DROP TABLE bootstrap_audit;
    DELETE FROM sqlite_sequence WHERE name='bootstrap_audit';
    ALTER TABLE meta DROP COLUMN ticket_no;
    ALTER TABLE meta DROP COLUMN ticket_wall_ns;
    ALTER TABLE meta DROP COLUMN ticket_elapsed_ns;
    ALTER TABLE meta DROP COLUMN ticket_clock;
    PRAGMA user_version=7;";

/// Turns a format 7 authority back into format 5: no agents, their tasks and rights,
/// nor room for them, and names unique per tenant alone. The highest keys ever given
/// stay recorded.
pub const TO_FORMAT_5: &str = "
    PRAGMA foreign_keys=OFF;
    BEGIN;
    DROP TRIGGER task_owner;
    DROP TABLE task_audit;
    DROP TABLE agent_tasks;
    CREATE TABLE kept AS SELECT * FROM principals WHERE kind<>'agent';
    CREATE TABLE kept_grants AS SELECT * FROM grants
        WHERE principal_id IN (SELECT id FROM principals WHERE kind<>'agent')
            AND action||':'||resource NOT IN ('create:agents','delegate:status','revoke:tasks');
    CREATE TABLE kept_audit AS SELECT * FROM grant_audit
        WHERE principal_id IN (SELECT id FROM principals WHERE kind<>'agent')
            AND action||':'||resource NOT IN ('create:agents','delegate:status','revoke:tasks');
    CREATE TABLE kept_sequence AS SELECT name,seq FROM sqlite_sequence
        WHERE name IN ('principals','grants','grant_audit');
    DROP TABLE principals;
    DROP TABLE grants;
    DROP TABLE grant_audit;
    CREATE TABLE principals (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        public_id TEXT NOT NULL UNIQUE,
        kind TEXT NOT NULL CHECK(kind IN ('human','service_account')),
        tenant_id INTEGER REFERENCES tenants(id),
        name TEXT NOT NULL,
        first_owner INTEGER NOT NULL DEFAULT 0 CHECK(first_owner IN (0,1)),
        disabled_at INTEGER,
        CHECK((kind='human') = (tenant_id IS NULL)),
        CHECK(first_owner=0 OR kind='human'),
        UNIQUE(tenant_id, name)
    );
    CREATE TABLE grants (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        principal_id INTEGER NOT NULL REFERENCES principals(id),
        tenant_id INTEGER REFERENCES tenants(id),
        action TEXT NOT NULL,
        resource TEXT NOT NULL,
        CHECK(action||':'||resource IN ('ingest:logs','ingest:spans','read:status',
            'create:tenants','issue:credentials','revoke:credentials',
            'discover:tenant','discover:service_accounts','change:grants')),
        CHECK((tenant_id IS NULL) = (resource='tenants'))
    );
    CREATE TABLE grant_audit (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        at_ns INTEGER NOT NULL,
        source TEXT NOT NULL
            CHECK(source IN ('create_tenant','issue_credential','change_grants','operator')),
        actor_id INTEGER REFERENCES principals(id),
        tenant_id INTEGER NOT NULL REFERENCES tenants(id),
        principal_id INTEGER NOT NULL REFERENCES principals(id),
        change TEXT NOT NULL CHECK(change IN ('add','remove')),
        action TEXT NOT NULL,
        resource TEXT NOT NULL,
        policy_revision INTEGER NOT NULL,
        CHECK((actor_id IS NULL) = (source='operator'))
    );
    INSERT INTO principals SELECT * FROM kept;
    INSERT INTO grants SELECT * FROM kept_grants;
    INSERT INTO grant_audit SELECT * FROM kept_audit;
    DELETE FROM sqlite_sequence
        WHERE name IN ('principals','grants','grant_audit','agent_tasks','task_audit');
    INSERT INTO sqlite_sequence SELECT * FROM kept_sequence;
    DROP TABLE kept;
    DROP TABLE kept_grants;
    DROP TABLE kept_audit;
    DROP TABLE kept_sequence;
    CREATE UNIQUE INDEX principals_first_owner ON principals(first_owner) WHERE first_owner=1;
    CREATE INDEX principals_page ON principals(tenant_id, public_id);
    CREATE UNIQUE INDEX grants_binding
        ON grants(principal_id, COALESCE(tenant_id,0), action, resource);
    CREATE TRIGGER policy_principal AFTER UPDATE ON principals WHEN NEW.tenant_id IS NOT NULL
        BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=NEW.tenant_id; END;
    CREATE TRIGGER policy_grant_new AFTER INSERT ON grants WHEN NEW.tenant_id IS NOT NULL
        BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=NEW.tenant_id; END;
    CREATE TRIGGER policy_grant_gone AFTER DELETE ON grants WHEN OLD.tenant_id IS NOT NULL
        BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=OLD.tenant_id; END;
    CREATE TRIGGER grants_immutable BEFORE UPDATE ON grants
        BEGIN SELECT RAISE(ABORT,'grants are added or removed, not changed'); END;
    CREATE TRIGGER grant_audit_kept BEFORE DELETE ON grant_audit
        BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
    CREATE TRIGGER grant_audit_unchanged BEFORE UPDATE ON grant_audit
        BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
    PRAGMA user_version=5;
    COMMIT;
    PRAGMA foreign_keys=ON;";

/// Turns a format 7 authority back into format 6, which only unreleased builds wrote:
/// format 5 plus agents that hold nothing.
pub fn to_format_6() -> String {
    let mut sql = TO_FORMAT_5.to_string();
    for (five, six) in [
        ("FROM principals WHERE kind<>'agent';", "FROM principals;"),
        (
            "kind IN ('human','service_account')",
            "kind IN ('human','service_account','agent')",
        ),
        ("UNIQUE(tenant_id, name)", "UNIQUE(tenant_id, kind, name)"),
        (
            "principals(tenant_id, public_id)",
            "principals(tenant_id, kind, public_id)",
        ),
        ("user_version=5", "user_version=6"),
    ] {
        assert_eq!(sql.matches(five).count(), 1, "{five}");
        sql = sql.replace(five, six);
    }
    sql
}

/// The operator opt-in that agents need: `observe allow-agent-tasks`.
pub fn allow_agent_tasks(dir: &Path, tenant: &str) -> (bool, String) {
    allow(dir, "agent-tasks", tenant)
}

/// The operator opt-in `observe allow-{what}`: whether it succeeded, and its answer.
pub fn allow(dir: &Path, what: &str, tenant: &str) -> (bool, String) {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"))
        .arg(format!("allow-{what}"))
        .arg(dir)
        .arg(tenant)
        .output()
        .unwrap();
    let text = String::from_utf8(out.stdout).unwrap();
    (out.status.success(), text.trim().to_string())
}

/// Create an agent at the tenant's current revision, both by public id.
pub fn create_agent(port: u16, owner: &str, tenant: &str, name: &str) -> Response {
    let path = format!("/api/v1/tenant-ids/{tenant}");
    let accounts = format!("{path}/service-accounts");
    let auth = [("authorization", bearer(owner))];
    let listed = json_value(&request(port, "GET", &accounts, b"", &auth));
    let body = format!(
        r#"{{"name":"{name}","expected_revision":{}}}"#,
        listed["policy_revision"]
    );
    post_json(port, &format!("{path}/agents"), &body, owner)
}

/// Turns a format 5 authority back into format 3: no `change:grants`, nor room for
/// it, and no audit.
pub const TO_FORMAT_3: &str = "
    DROP TABLE grant_audit;
    DELETE FROM grants WHERE action='change';
    PRAGMA writable_schema=ON;
    UPDATE sqlite_master SET sql=replace(sql,',''change:grants''','') WHERE name='grants';
    PRAGMA writable_schema=RESET;
    PRAGMA user_version=3;";

pub struct Provisioned {
    pub tenant: String,
    pub token: String,
    pub credential_id: String,
    pub owner_token: String,
}

pub fn provision(dir: &Path, capture: Capture) -> Provisioned {
    let auth = Authority::open(dir, true).unwrap();
    auth.provision(dir, false).unwrap();
    let ticket = std::fs::read_to_string(dir.join("bootstrap.token"))
        .unwrap()
        .trim()
        .to_string();
    let owner = auth.bootstrap(&Key::from_token(&ticket).unwrap()).unwrap();
    let owner_key = Key::from_token(&owner.token).unwrap();
    let tenant = "alpha".to_string();
    auth.create_tenant(
        &owner_key,
        TenantConfig {
            tenant: tenant.clone(),
            capture,
        },
    )
    .unwrap();
    let cred = auth
        .issue(
            &owner_key,
            &tenant,
            CredentialConfig {
                service: "svc".into(),
                permissions: vec![Action::IngestLogs, Action::IngestSpans],
            },
        )
        .unwrap();
    Provisioned {
        tenant,
        token: cred.token,
        credential_id: cred.id,
        owner_token: owner.token,
    }
}

// ---------------------------------------------------------------------------
// In-process server + raw HTTP client
// ---------------------------------------------------------------------------

pub async fn spawn(dir: &Path, cfg: Config) -> (u16, Arc<App>) {
    let app = Arc::new(App::open(dir, cfg).unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let app2 = app.clone();
    tokio::spawn(async move {
        let _ = observer_observe::ingest::serve(listener, app2).await;
    });
    (port, app)
}

pub struct Response {
    pub status: u16,
    /// Status line and headers.
    pub head: String,
    pub body: Vec<u8>,
}

pub fn request(
    port: u16,
    method: &str,
    path: &str,
    body: &[u8],
    headers: &[(&str, String)],
) -> Response {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    // In one write: a refusal sent before the body arrives would close the
    // connection under it, and the client could lose the reply to a reset.
    let mut req = req.into_bytes();
    req.extend_from_slice(body);
    stream.write_all(&req).unwrap();
    stream.flush().unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let status: u16 = std::str::from_utf8(&raw)
        .unwrap()
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let body_start = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|i| i + 4)
        .unwrap_or(raw.len());
    Response {
        status,
        head: String::from_utf8_lossy(&raw[..body_start]).into_owned(),
        body: raw[body_start..].to_vec(),
    }
}

pub fn bearer(token: &str) -> String {
    format!("Bearer {token}")
}

pub fn post_logs(port: u16, token: &str, body: Vec<u8>) -> Response {
    request(
        port,
        "POST",
        "/v1/logs",
        &body,
        &[
            ("content-type", "application/x-protobuf".into()),
            ("authorization", bearer(token)),
        ],
    )
}

pub fn post_spans(port: u16, token: &str, body: Vec<u8>) -> Response {
    request(
        port,
        "POST",
        "/v1/traces",
        &body,
        &[
            ("content-type", "application/x-protobuf".into()),
            ("authorization", bearer(token)),
        ],
    )
}

/// A disposable, owned temp directory (loopback/local only).
pub struct TempDir(pub PathBuf);

impl TempDir {
    pub fn new() -> Self {
        use std::os::unix::fs::DirBuilderExt;
        let suffix = observer_observe::authority::random_hex::<8>().unwrap();
        let dir =
            std::env::temp_dir().join(format!("observe-test-{}-{suffix}", std::process::id()));
        // 0o700: the authority refuses a state directory with group/other bits.
        std::fs::DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&dir)
            .unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Read every retained batch from a signal log, decoding each envelope.
pub fn read_batches(
    log: &dyn observer_ingest_log::IngestLog,
) -> Vec<(
    observer_ingest_log::StoredBatch,
    observer_observe::stored::StoredBatch,
)> {
    let mut out = Vec::new();
    let mut from = 1i64;
    loop {
        let page = log.read(from, usize::MAX).unwrap();
        if page.is_empty() {
            break;
        }
        let last = page.last().unwrap().position;
        for b in page {
            let env = observer_observe::stored::decode(&b.payload).unwrap();
            out.push((b, env));
        }
        from = last + 1;
    }
    out
}
pub fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

pub fn wait_connect(port: u16) {
    let until = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match TcpStream::connect(("127.0.0.1", port)) {
            Ok(_) => return,
            Err(_) if std::time::Instant::now() < until => {
                std::thread::sleep(std::time::Duration::from_millis(20))
            }
            Err(e) => panic!("server not up: {e}"),
        }
    }
}

/// POST JSON to the management API with the given bearer.
pub fn post_json(port: u16, path: &str, body: &str, token: &str) -> Response {
    request(
        port,
        "POST",
        path,
        body.as_bytes(),
        &[
            ("content-type", "application/json".into()),
            ("authorization", bearer(token)),
        ],
    )
}

pub fn delete_json(port: u16, path: &str, token: &str) -> Response {
    request(
        port,
        "DELETE",
        path,
        b"",
        &[("authorization", bearer(token))],
    )
}

/// Run the `observe` binary's `init` subcommand to completion.
pub fn run_init(dir: &Path) {
    let status = std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"))
        .arg("init")
        .arg(dir)
        .status()
        .unwrap();
    assert!(status.success());
}

pub fn json_value(r: &Response) -> serde_json::Value {
    serde_json::from_slice(&r.body).unwrap()
}

/// `GET /v1/status` for one tenant: the `(attempt_evidence,
/// attempts_outstanding)` pair of `signal`, from a single response (S6d).
pub fn status_attempts(port: u16, token: &str, signal: &str) -> (String, Option<u64>) {
    let r = request(
        port,
        "GET",
        "/v1/status",
        b"",
        &[("authorization", bearer(token))],
    );
    assert_eq!(r.status, 200, "status request");
    let v = json_value(&r);
    let s = &v["signals"][signal];
    let n = &s["attempts_outstanding"];
    assert!(n.is_null() || n.is_u64(), "integer or null: {n}");
    (
        s["attempt_evidence"].as_str().expect("evidence").to_owned(),
        n.as_u64(),
    )
}

/// The pair reported under the durable probe mode.
pub fn probe_count(n: u64) -> (String, Option<u64>) {
    ("probe".to_owned(), Some(n))
}

/// The pair reported when nothing is tracked.
pub fn untracked() -> (String, Option<u64>) {
    ("none".to_owned(), None)
}

pub struct ChildGuard(pub std::process::Child);

impl ChildGuard {
    pub fn kill(&mut self) {
        let _ = self.0.kill();
    }
    pub fn wait(&mut self) {
        let _ = self.0.wait();
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Start the `observe` binary's `serve` subcommand (loopback only).
pub fn spawn_serve(dir: &Path, port: u16, stderr: Option<&Path>) -> ChildGuard {
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"));
    cmd.arg("serve").arg(dir);
    cmd.env("OBSERVE_LISTEN", format!("127.0.0.1:{port}"));
    cmd.stdout(std::process::Stdio::null());
    match stderr {
        Some(p) => {
            cmd.stderr(std::fs::File::create(p).unwrap());
        }
        None => {
            cmd.stderr(std::process::Stdio::null());
        }
    }
    ChildGuard(cmd.spawn().unwrap())
}

/// Start `serve` on a port it picks itself and wait until it listens. Unlike
/// [`free_port`] plus [`spawn_serve`], the port is never released in between,
/// so a server started by a parallel test cannot take it.
pub fn serve_any_port(dir: &Path) -> (u16, ChildGuard) {
    serve_with(dir, &[])
}

/// [`serve_any_port`] with more of its environment set.
pub fn serve_with(dir: &Path, env: &[(&str, &Path)]) -> (u16, ChildGuard) {
    let mut child = ChildGuard(
        std::process::Command::new(env!("CARGO_BIN_EXE_observer-observe"))
            .arg("serve")
            .arg(dir)
            .env("OBSERVE_LISTEN", "127.0.0.1:0")
            .envs(env.iter().copied())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut line = String::new();
    let stdout = child.0.stdout.take().unwrap();
    std::io::BufRead::read_line(&mut std::io::BufReader::new(stdout), &mut line).unwrap();
    let port = line
        .trim()
        .strip_prefix("LISTENING 127.0.0.1:")
        .unwrap_or_else(|| panic!("server did not start: {line:?}"));
    (port.parse().unwrap(), child)
}

/// Full subprocess setup: init, serve, bootstrap, create tenant, issue a
/// logs+spans credential. Returns (port, child, owner_token, cred_token, cred_id).
pub fn start_full(dir: &Path, capture: &str) -> (u16, ChildGuard, String, String, String) {
    run_init(dir);
    let (port, child) = serve_any_port(dir);
    let ticket = std::fs::read_to_string(dir.join("bootstrap.token"))
        .unwrap()
        .trim()
        .to_string();
    let owner = json_value(&post_json(port, "/api/v1/bootstrap", "", &ticket))["token"]
        .as_str()
        .unwrap()
        .to_string();
    let tenant_body = format!(r#"{{"tenant":"alpha","capture":"{capture}"}}"#);
    let r = post_json(port, "/api/v1/tenants", &tenant_body, &owner);
    assert_eq!(
        r.status,
        201,
        "create tenant: {:?}",
        String::from_utf8_lossy(&r.body)
    );
    let cred = json_value(&post_json(
        port,
        "/api/v1/tenants/alpha/credentials",
        r#"{"service":"svc","permissions":["ingest_logs","ingest_spans"]}"#,
        &owner,
    ));
    let cred_id = cred["id"].as_str().unwrap().to_string();
    let cred_token = cred["token"].as_str().unwrap().to_string();
    (port, child, owner, cred_token, cred_id)
}
