//! Durable recording sink. Decodes OTLP/HTTP protobuf, applies a control mode,
//! commits every accepted delivery to a local SQLite file *before* responding,
//! and records received/committed/replied timestamps. A raw TCP control socket
//! switches modes and reports counters, so the orchestrator can fault it.
//!
//! In arm A3 (tenant tokens configured) the sink binds tenant identity from the
//! Collector's trusted `observer.tenant` stamp and requires a stable
//! `bench.record_id`, rather than trusting the record's own `bench.tenant`
//! claim. Every arm verifies `bench.run` matches the trial's run ID, so a
//! leaked Collector from an earlier trial cannot feed a later one.

use crate::record;
use crate::wire;
use anyhow::{anyhow, Result};
use bytes::Bytes;
use flate2::read::MultiGzDecoder;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::header::{self, CONTENT_ENCODING, CONTENT_TYPE};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response};
use hyper_util::rt::TokioIo;
use rusqlite::{params, Connection};
use serde_json::json;
use std::future::Future;
use std::io::Read;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Semaphore};
use tokio::time::timeout;

const PROTO: &str = "application/x-protobuf";
const MAX_BODY: usize = 64 * 1024 * 1024;
const IO_TIME: Duration = Duration::from_secs(10);
const BLOCK_HOLD: Duration = Duration::from_secs(3600);
const DELAY: Duration = Duration::from_secs(2);

type Reply = Response<Full<Bytes>>;
type AnyError = anyhow::Error;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Mode {
    Ok,
    Block,
    Delay,
    Serve503,
    Serve400,
    Partial,
    CommitThenDropReply,
}

impl FromStr for Mode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "ok" => Ok(Mode::Ok),
            "block" => Ok(Mode::Block),
            "delay" => Ok(Mode::Delay),
            "503" => Ok(Mode::Serve503),
            "400" => Ok(Mode::Serve400),
            "partial" => Ok(Mode::Partial),
            "commit_then_drop_reply" => Ok(Mode::CommitThenDropReply),
            other => Err(format!("unknown mode {other}")),
        }
    }
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Mode::Ok => "ok",
            Mode::Block => "block",
            Mode::Delay => "delay",
            Mode::Serve503 => "503",
            Mode::Serve400 => "400",
            Mode::Partial => "partial",
            Mode::CommitThenDropReply => "commit_then_drop_reply",
        }
    }
}

#[derive(Default)]
struct Counts {
    requests: u64,
    received: u64,
    committed: u64,
    replied: u64,
    rejected: u64,
    auth_violations: u64,
    run_violations: u64,
}

#[derive(Clone)]
pub struct SinkArgs {
    pub db: PathBuf,
    pub listen: String,
    pub control: String,
    pub mode: String,
    pub run: String,
    pub tenant_a: Option<String>,
    pub tenant_b: Option<String>,
    pub reject_modulus: u64,
    /// Arm-B identity mode: bind the tenant from the trusted `observer.tenant`
    /// stamp and require `bench.record_id`, never from the record's own
    /// `bench.tenant` claim. No bearer token is checked in this mode (the
    /// intake already authenticated).
    pub trust_stamps: bool,
}

struct Sink {
    db: StdMutex<Connection>,
    mode: Mutex<Mode>,
    counts: Mutex<Counts>,
    tenants: Option<(String, String)>,
    run: String,
    reject_modulus: u64,
    trust_stamps: bool,
    sqlite_version: String,
    pragmas: Mutex<std::collections::BTreeMap<String, String>>,
}

fn now_ns() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}

fn response(code: u16, kind: &str, bytes: impl Into<Bytes>) -> Reply {
    let mut builder = Response::builder()
        .status(code)
        .header(header::CONTENT_TYPE, kind);
    if code == 429 || code == 503 {
        builder = builder.header(header::RETRY_AFTER, "1");
    }
    builder.body(Full::new(bytes.into())).unwrap()
}

fn failure(code: u16) -> Reply {
    response(code, PROTO, Bytes::new())
}

/// Per-record identity fields extracted from attributes.
struct RecordId {
    claimed_tenant: String,
    seq: u64,
    run: String,
    observer_tenant: Option<String>,
    record_id: Option<String>,
}

fn identity(attrs: &[opentelemetry_proto::tonic::common::v1::KeyValue]) -> Option<RecordId> {
    use opentelemetry_proto::tonic::common::v1::any_value::Value as V;
    let mut claimed_tenant = None;
    let mut seq = None;
    let mut run = None;
    let mut observer_tenant = None;
    let mut record_id = None;
    for attr in attrs {
        let value = attr.value.as_ref()?.value.as_ref()?;
        match attr.key.as_str() {
            record::TENANT_KEY => {
                if let V::StringValue(s) = value {
                    claimed_tenant = Some(s.clone());
                }
            }
            record::SEQ_KEY => {
                if let V::IntValue(i) = value {
                    if *i > 0 {
                        seq = Some(*i as u64);
                    }
                }
            }
            record::RUN_KEY => {
                if let V::StringValue(s) = value {
                    run = Some(s.clone());
                }
            }
            record::SECRET_KEY => {}
            record::TRUSTED_TENANT_KEY => {
                if let V::StringValue(s) = value {
                    observer_tenant = Some(s.clone());
                }
            }
            record::RECORD_ID_KEY => {
                if let V::StringValue(s) = value {
                    record_id = Some(s.clone());
                }
            }
            _ => {}
        }
    }
    Some(RecordId {
        claimed_tenant: claimed_tenant?,
        seq: seq?,
        run: run?,
        observer_tenant,
        record_id,
    })
}

struct Delivery {
    tenant: String,
    signal: String,
    seq: u64,
    run: String,
    record_id: Option<String>,
    content: String,
}

struct Rejection {
    tenant: String,
    signal: String,
    seq: u64,
}

/// Commit accepted deliveries plus recorded rejections in one immediate
/// transaction, returning the commit-completion timestamp (taken after
/// `COMMIT`) and the inserted row ids.
fn commit(
    deliveries: &[Delivery],
    rejections: &[Rejection],
    received_ns: u128,
    sink: &Sink,
) -> Result<(u128, Vec<i64>), String> {
    let mut db = sink.db.lock().unwrap();
    let tx = db
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| e.to_string())?;
    let mut ids = Vec::with_capacity(deliveries.len());
    {
        let mut stmt = tx
            .prepare(
                "INSERT INTO deliveries(tenant, signal, seq, run, record_id, received_ns, committed_ns, replied_ns, content)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6, 0, NULL, ?7)",
            )
            .map_err(|e| e.to_string())?;
        for d in deliveries {
            stmt.execute(params![
                d.tenant,
                d.signal,
                d.seq as i64,
                d.run,
                d.record_id,
                received_ns as i64,
                d.content,
            ])
            .map_err(|e| e.to_string())?;
            ids.push(tx.last_insert_rowid());
        }
        if !rejections.is_empty() {
            let mut rs = tx
                .prepare("INSERT INTO rejections(tenant, signal, seq) VALUES(?1, ?2, ?3)")
                .map_err(|e| e.to_string())?;
            for r in rejections {
                rs.execute(params![r.tenant, r.signal, r.seq as i64])
                    .map_err(|e| e.to_string())?;
            }
        }
    }
    tx.commit().map_err(|e| e.to_string())?;
    // The durability point: committed_ns is taken after COMMIT returned, not
    // before. It is written in the same UPDATE as replied_ns below so a request
    // costs one commit plus one finalize, not three syncs.
    let committed_ns = now_ns();
    Ok((committed_ns, ids))
}

/// Record `committed_ns` (and, for a normal reply, `replied_ns` taken
/// immediately before the response is handed to hyper) in one UPDATE.
fn finalize(ids: &[i64], committed_ns: u128, sink: &Sink, replied: bool) -> Result<(), String> {
    if ids.is_empty() {
        return Ok(());
    }
    let db = sink.db.lock().unwrap();
    if replied {
        let replied_ns = now_ns() as i64;
        let mut stmt = db
            .prepare("UPDATE deliveries SET committed_ns = ?1, replied_ns = ?2 WHERE id = ?3")
            .map_err(|e| e.to_string())?;
        for id in ids {
            stmt.execute(params![committed_ns as i64, replied_ns, id])
                .map_err(|e| e.to_string())?;
        }
    } else {
        let mut stmt = db
            .prepare("UPDATE deliveries SET committed_ns = ?1 WHERE id = ?2")
            .map_err(|e| e.to_string())?;
        for id in ids {
            stmt.execute(params![committed_ns as i64, id])
                .map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

async fn read_body(req: Request<Incoming>) -> Result<Vec<u8>, u16> {
    let gzip = match req.headers().get(CONTENT_ENCODING).map(|h| h.as_bytes()) {
        None | Some(b"identity") => false,
        Some(b"gzip") => true,
        _ => return Err(415),
    };
    if req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .is_some_and(|n| n > MAX_BODY as u64)
    {
        return Err(413);
    }
    let wire = match timeout(IO_TIME, Limited::new(req.into_body(), MAX_BODY).collect()).await {
        Err(_) => return Err(408),
        Ok(Err(_)) => return Err(400),
        Ok(Ok(body)) => body.to_bytes().to_vec(),
    };
    if !gzip {
        return Ok(wire);
    }
    let mut inflated = Vec::new();
    MultiGzDecoder::new(&wire[..])
        .take(MAX_BODY as u64 + 1)
        .read_to_end(&mut inflated)
        .map_err(|_| 400u16)?;
    if inflated.len() > MAX_BODY {
        return Err(413);
    }
    Ok(inflated)
}

/// Bind the authoritative tenant for a record.
///
/// * Arm-B identity mode (`trust_stamps`): the trusted `observer.tenant` stamp
///   is authoritative and `bench.record_id` must be present; the record's own
///   `bench.tenant` claim is never trusted.
/// * Arm A3 (tokens configured): the bearer token selects the tenant, and the
///   `observer.tenant` stamp must agree; `bench.record_id` must be present.
/// * Otherwise (plain arm B): the record's own claim is used.
async fn bind_tenant(
    id: &RecordId,
    expected_tenant: Option<&String>,
    sink: &Sink,
) -> Result<String, ()> {
    if sink.trust_stamps && expected_tenant.is_none() {
        let violation =
            id.observer_tenant.as_deref().is_none_or(str::is_empty) || id.record_id.is_none();
        if violation {
            sink.counts.lock().await.auth_violations += 1;
            return Err(());
        }
        return Ok(id.observer_tenant.clone().unwrap());
    }
    match expected_tenant {
        None => Ok(id.claimed_tenant.clone()),
        Some(expected) => {
            let mut violation = false;
            let observer = match &id.observer_tenant {
                Some(o) if o == expected => o.clone(),
                _ => {
                    violation = true;
                    String::new()
                }
            };
            if id.record_id.is_none() {
                violation = true;
            }
            if violation {
                sink.counts.lock().await.auth_violations += 1;
                return Err(());
            }
            Ok(observer)
        }
    }
}

async fn ingest(req: Request<Incoming>, sink: Arc<Sink>) -> Result<Reply, AnyError> {
    let received_ns = now_ns();
    let signal = match req.uri().path() {
        "/v1/logs" => "logs",
        "/v1/traces" => "traces",
        _ => return Ok(failure(404)),
    };
    if !req
        .headers()
        .get(CONTENT_TYPE)
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(PROTO.as_bytes()))
    {
        return Ok(failure(415));
    }

    // Request-level auth (arm A3): the bearer token selects the tenant.
    let expected_tenant: Option<String> = match &sink.tenants {
        Some((a, b)) => {
            let header = req
                .headers()
                .get(header::AUTHORIZATION)
                .map(|v| v.to_str().unwrap_or(""))
                .unwrap_or("");
            if header == a {
                Some("a".to_string())
            } else if header == b {
                Some("b".to_string())
            } else {
                sink.counts.lock().await.auth_violations += 1;
                return Ok(failure(403));
            }
        }
        None => None,
    };

    let mode = *sink.mode.lock().await;
    let body = match read_body(req).await {
        Ok(b) => b,
        Err(code) => return Ok(failure(code)),
    };
    match mode {
        Mode::Block => {
            tokio::time::sleep(BLOCK_HOLD).await;
            Ok(response(200, PROTO, Bytes::new()))
        }
        Mode::Delay => {
            tokio::time::sleep(DELAY).await;
            ingest_store(signal, &body, sink, received_ns, mode, expected_tenant).await
        }
        Mode::Serve503 => Ok(failure(503)),
        Mode::Serve400 => Ok(failure(400)),
        Mode::Ok | Mode::Partial | Mode::CommitThenDropReply => {
            ingest_store(signal, &body, sink, received_ns, mode, expected_tenant).await
        }
    }
}

async fn ingest_store(
    signal: &str,
    body: &[u8],
    sink: Arc<Sink>,
    received_ns: u128,
    mode: Mode,
    expected_tenant: Option<String>,
) -> Result<Reply, AnyError> {
    sink.counts.lock().await.requests += 1;
    let modulus = sink.reject_modulus;
    let expected_run = sink.run.clone();
    let mut deliveries = Vec::new();
    let mut rejections = Vec::new();
    let mut total = 0usize;
    let mut rejected = 0usize;

    if signal == "logs" {
        let batch = match wire::decode_logs_request(body) {
            Ok(b) => b,
            Err(code) => return Ok(failure(code)),
        };
        for entry in &batch.entries {
            let record = &entry.record;
            total += 1;
            let Some(id) = identity(&record.attributes) else {
                return Ok(failure(400));
            };
            if id.run != expected_run {
                sink.counts.lock().await.run_violations += 1;
                return Ok(failure(403));
            }
            let tenant = match bind_tenant(&id, expected_tenant.as_ref(), &sink).await {
                Ok(t) => t,
                Err(()) => return Ok(failure(403)),
            };
            if mode == Mode::Partial && modulus > 0 && id.seq.is_multiple_of(modulus) {
                rejected += 1;
                rejections.push(Rejection {
                    tenant,
                    signal: signal.to_string(),
                    seq: id.seq,
                });
                continue;
            }
            let content = record::canonical_log_content(
                &entry.resource,
                &entry.scope,
                &entry.schema_url,
                &entry.scope_schema_url,
                record,
            )
            .to_string();
            deliveries.push(Delivery {
                tenant,
                signal: signal.to_string(),
                seq: id.seq,
                run: id.run,
                record_id: id.record_id,
                content,
            });
        }
    } else {
        let batch = match wire::decode_traces_request(body) {
            Ok(b) => b,
            Err(code) => return Ok(failure(code)),
        };
        for entry in &batch.entries {
            let span = &entry.span;
            total += 1;
            let Some(id) = identity(&span.attributes) else {
                return Ok(failure(400));
            };
            if id.run != expected_run {
                sink.counts.lock().await.run_violations += 1;
                return Ok(failure(403));
            }
            let tenant = match bind_tenant(&id, expected_tenant.as_ref(), &sink).await {
                Ok(t) => t,
                Err(()) => return Ok(failure(403)),
            };
            if mode == Mode::Partial && modulus > 0 && id.seq.is_multiple_of(modulus) {
                rejected += 1;
                rejections.push(Rejection {
                    tenant,
                    signal: signal.to_string(),
                    seq: id.seq,
                });
                continue;
            }
            let content = record::canonical_span_content(
                &entry.resource,
                &entry.scope,
                &entry.schema_url,
                &entry.scope_schema_url,
                span,
            )
            .to_string();
            deliveries.push(Delivery {
                tenant,
                signal: signal.to_string(),
                seq: id.seq,
                run: id.run,
                record_id: id.record_id,
                content,
            });
        }
    }

    let stored = deliveries.len();
    let (committed_ns, ids) = match commit(&deliveries, &rejections, received_ns, &sink) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("sink commit failed: {e}");
            return Ok(failure(503));
        }
    };
    {
        let mut counts = sink.counts.lock().await;
        counts.received += total as u64;
        counts.committed += stored as u64;
        counts.rejected += rejected as u64;
    }

    if mode == Mode::CommitThenDropReply {
        // Durably stored, then the reply is dropped: the Collector sees a reset
        // and will retry, producing a duplicate delivery the reconciler sees.
        let _ = finalize(&ids, committed_ns, &sink, false);
        return Err(anyhow!("reply dropped after commit"));
    }
    let reply = if signal == "logs" {
        wire::encode_logs_response(rejected)
    } else {
        wire::encode_traces_response(rejected)
    };
    if let Err(e) = finalize(&ids, committed_ns, &sink, true) {
        eprintln!("sink replied-mark failed: {e}");
    }
    sink.counts.lock().await.replied += stored as u64;
    Ok(response(200, PROTO, reply))
}

async fn handle(req: Request<Incoming>, sink: Arc<Sink>) -> Result<Reply, AnyError> {
    match (req.method(), req.uri().path()) {
        (&Method::POST, "/v1/logs") | (&Method::POST, "/v1/traces") => ingest(req, sink).await,
        (&Method::GET, "/health") => Ok(response(200, "application/json", "{\"ok\":true}")),
        _ => Ok(failure(404)),
    }
}

async fn control_client(stream: TcpStream, sink: Arc<Sink>) -> Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut lines = BufReader::new(reader).lines();
    while let Some(line) = lines.next_line().await? {
        let line = line.trim().to_string();
        if line.is_empty() {
            continue;
        }
        let mut parts = line.splitn(2, ' ');
        let command = parts.next().unwrap_or("");
        let out = match command {
            "mode" => {
                if let Some(name) = parts.next() {
                    match Mode::from_str(name) {
                        Ok(m) => {
                            *sink.mode.lock().await = m;
                            format!("mode={}\n", m.name())
                        }
                        Err(e) => format!("error={e}\n"),
                    }
                } else {
                    format!("mode={}\n", sink.mode.lock().await.name())
                }
            }
            "counts" => {
                let c = sink.counts.lock().await;
                let unique: i64 = {
                    let db = sink.db.lock().unwrap();
                    db.query_row(
                        "SELECT COUNT(DISTINCT tenant || '|' || signal || '|' || seq) FROM deliveries",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap_or(-1)
                };
                format!(
                    "{}\n",
                    json!({
                        "requests": c.requests,
                        "received": c.received,
                        "committed": c.committed,
                        "unique": unique,
                        "replied": c.replied,
                        "rejected": c.rejected,
                        "auth_violations": c.auth_violations,
                        "run_violations": c.run_violations,
                    })
                )
            }
            "tenants" => {
                let db = sink.db.lock().unwrap();
                let mut stmt = db
                    .prepare("SELECT tenant, COUNT(*) FROM deliveries GROUP BY tenant")
                    .unwrap();
                let rows: Vec<(String, i64)> = stmt
                    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                    .unwrap()
                    .collect::<Result<_, _>>()
                    .unwrap_or_default();
                format!("{}\n", json!(rows))
            }
            "pragmas" => {
                let p = sink.pragmas.lock().await;
                format!("{}\n", json!(&*p))
            }
            "version" => format!("{}\n", sink.sqlite_version),
            other => format!("error=unknown command {other}\n"),
        };
        writer.write_all(out.as_bytes()).await?;
    }
    Ok(())
}

fn open_db(
    path: &PathBuf,
) -> Result<(
    Connection,
    String,
    std::collections::BTreeMap<String, String>,
)> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let conn = Connection::open(path)?;
    let sqlite_version: String = conn.query_row("SELECT sqlite_version()", [], |r| r.get(0))?;
    // Set durability pragmas, then read each back so the returned value is the
    // verified state (setting `synchronous`/`fullfsync` returns no row).
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")?;
    if cfg!(target_os = "macos") {
        conn.execute_batch("PRAGMA fullfsync=ON;")?;
    }
    let mut pragmas = std::collections::BTreeMap::new();
    let journal_mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
    pragmas.insert("journal_mode".to_string(), journal_mode);
    let synchronous: i64 = conn.query_row("PRAGMA synchronous", [], |r| r.get(0))?;
    pragmas.insert("synchronous".to_string(), synchronous.to_string());
    if cfg!(target_os = "macos") {
        let fullfsync: i64 = conn.query_row("PRAGMA fullfsync", [], |r| r.get(0))?;
        pragmas.insert("fullfsync".to_string(), fullfsync.to_string());
    }
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS deliveries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            tenant TEXT NOT NULL,
            signal TEXT NOT NULL,
            seq INTEGER NOT NULL,
            run TEXT NOT NULL,
            record_id TEXT,
            received_ns INTEGER NOT NULL,
            committed_ns INTEGER NOT NULL,
            replied_ns INTEGER,
            content TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_identity ON deliveries(tenant, signal, seq);
        CREATE TABLE IF NOT EXISTS rejections (
            tenant TEXT NOT NULL,
            signal TEXT NOT NULL,
            seq INTEGER NOT NULL
        );",
    )?;
    Ok((conn, sqlite_version, pragmas))
}

pub async fn run(args: SinkArgs) -> Result<()> {
    let (conn, sqlite_version, pragmas) = open_db(&args.db)?;
    // Tokens are compared against the full `Authorization: Bearer <token>`
    // header the Collector forwards, so keep the scheme prefix.
    let tenants = match (args.tenant_a, args.tenant_b) {
        (Some(a), Some(b)) if !a.is_empty() && !b.is_empty() => {
            Some((format!("Bearer {a}"), format!("Bearer {b}")))
        }
        _ => None,
    };
    let mode = Mode::from_str(&args.mode).map_err(anyhow::Error::msg)?;
    let sink = Arc::new(Sink {
        db: StdMutex::new(conn),
        mode: Mutex::new(mode),
        counts: Mutex::default(),
        tenants,
        run: args.run,
        reject_modulus: args.reject_modulus,
        trust_stamps: args.trust_stamps,
        sqlite_version,
        pragmas: Mutex::new(pragmas),
    });

    let control: SocketAddr = args.control.parse()?;
    let listen: SocketAddr = args.listen.parse()?;
    if !control.ip().is_loopback() || !listen.ip().is_loopback() {
        return Err(anyhow!("sink endpoints must be loopback"));
    }

    let ctl_listener = TcpListener::bind(control).await?;
    let ctl_sink = sink.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = ctl_listener.accept().await else {
                continue;
            };
            let ctl_sink = ctl_sink.clone();
            tokio::spawn(async move {
                let _ = control_client(stream, ctl_sink).await;
            });
        }
    });

    let listener = TcpListener::bind(listen).await?;
    let connections = Arc::new(Semaphore::new(512));
    println!(
        "SINK_READY sqlite={} mode={}",
        sink.sqlite_version,
        mode.name()
    );
    loop {
        let permit = connections.clone().acquire_owned().await?;
        let (stream, _) = listener.accept().await?;
        let sink = sink.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let mut http = http1::Builder::new();
            http.keep_alive(true)
                .max_buf_size(64 * 1024)
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(IO_TIME);
            let service = service_fn(move |req| {
                let sink = sink.clone();
                Box::pin(async move { handle(req, sink).await })
                    as std::pin::Pin<Box<dyn Future<Output = Result<Reply, AnyError>> + Send>>
            });
            let _ = http.serve_connection(TokioIo::new(stream), service).await;
        });
    }
}
