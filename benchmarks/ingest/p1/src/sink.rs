//! Durable recording sink. Decodes OTLP/HTTP protobuf, applies a control mode,
//! commits every accepted delivery to a local SQLite file *before* responding,
//! and records received/committed/replied timestamps. A raw TCP control socket
//! switches modes and reports counters, so the orchestrator can fault it.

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
}

#[derive(Clone)]
pub struct SinkArgs {
    pub db: PathBuf,
    pub listen: String,
    pub control: String,
    pub mode: String,
    pub tenant_a: Option<String>,
    pub tenant_b: Option<String>,
    pub reject_modulus: u64,
}

struct Sink {
    db: StdMutex<Connection>,
    mode: Mutex<Mode>,
    counts: Mutex<Counts>,
    tenants: Option<(String, String)>,
    reject_modulus: u64,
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

/// Extract (tenant, seq, secret) from an attribute list. Missing or malformed
/// identity means the record is invalid for this rig.
fn identity(
    attrs: &[opentelemetry_proto::tonic::common::v1::KeyValue],
) -> Option<(String, u64, String)> {
    use opentelemetry_proto::tonic::common::v1::any_value::Value as V;
    let mut tenant = None;
    let mut seq = None;
    let mut secret = None;
    for attr in attrs {
        let value = attr.value.as_ref()?.value.as_ref()?;
        match attr.key.as_str() {
            record::TENANT_KEY => {
                if let V::StringValue(s) = value {
                    tenant = Some(s.clone());
                }
            }
            record::SEQ_KEY => {
                if let V::IntValue(i) = value {
                    if *i > 0 {
                        seq = Some(*i as u64);
                    }
                }
            }
            record::SECRET_KEY => {
                if let V::StringValue(s) = value {
                    secret = Some(s.clone());
                }
            }
            _ => {}
        }
    }
    Some((tenant?, seq?, secret.unwrap_or_default()))
}

struct Delivery {
    tenant: String,
    signal: String,
    seq: u64,
    content: String,
}

fn commit(deliveries: &[Delivery], received_ns: u128, sink: &Sink) -> Result<u128, String> {
    let mut db = sink.db.lock().unwrap();
    let tx = db
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| e.to_string())?;
    let committed_ns = now_ns();
    {
        let mut stmt = tx
            .prepare(
                "INSERT INTO deliveries(tenant, signal, seq, received_ns, committed_ns, replied_ns, content)
                 VALUES(?1, ?2, ?3, ?4, ?5, NULL, ?6)",
            )
            .map_err(|e| e.to_string())?;
        for d in deliveries {
            stmt.execute(params![
                d.tenant,
                d.signal,
                d.seq as i64,
                received_ns as i64,
                committed_ns as i64,
                d.content,
            ])
            .map_err(|e| e.to_string())?;
        }
    }
    tx.commit().map_err(|e| e.to_string())?;
    Ok(committed_ns)
}

fn mark_replied(committed_ns: u128, sink: &Sink) -> Result<(), String> {
    let db = sink.db.lock().unwrap();
    db.execute(
        "UPDATE deliveries SET replied_ns = ?1 WHERE committed_ns = ?2 AND replied_ns IS NULL",
        params![now_ns() as i64, committed_ns as i64],
    )
    .map_err(|e| e.to_string())?;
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

    // Auth cross-check (test oracle for arm A3): when tenant tokens are
    // configured, the request must carry a matching bearer token, and every
    // record's bench.tenant must agree with the token's tenant.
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
    let mut deliveries = Vec::new();
    let mut total = 0usize;
    let mut rejected = 0usize;

    if signal == "logs" {
        let records = match wire::decode_logs_request(body) {
            Ok(r) => r,
            Err(code) => return Ok(failure(code)),
        };
        for record in &records {
            total += 1;
            let Some((tenant, seq, _secret)) = identity(&record.attributes) else {
                return Ok(failure(400));
            };
            if let Some(expected) = &expected_tenant {
                if &tenant != expected {
                    sink.counts.lock().await.auth_violations += 1;
                    return Ok(failure(403));
                }
            }
            if mode == Mode::Partial && modulus > 0 && seq.is_multiple_of(modulus) {
                rejected += 1;
                continue;
            }
            let content = record::canonical_log(record).to_string();
            deliveries.push(Delivery {
                tenant,
                signal: signal.to_string(),
                seq,
                content,
            });
        }
    } else {
        let spans = match wire::decode_traces_request(body) {
            Ok(s) => s,
            Err(code) => return Ok(failure(code)),
        };
        for span in &spans {
            total += 1;
            let Some((tenant, seq, _secret)) = identity(&span.attributes) else {
                return Ok(failure(400));
            };
            if let Some(expected) = &expected_tenant {
                if &tenant != expected {
                    sink.counts.lock().await.auth_violations += 1;
                    return Ok(failure(403));
                }
            }
            if mode == Mode::Partial && modulus > 0 && seq.is_multiple_of(modulus) {
                rejected += 1;
                continue;
            }
            let content = record::canonical_span(span).to_string();
            deliveries.push(Delivery {
                tenant,
                signal: signal.to_string(),
                seq,
                content,
            });
        }
    }

    let stored = deliveries.len();
    let committed_ns = match commit(&deliveries, received_ns, &sink) {
        Ok(ns) => ns,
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
        return Err(anyhow!("reply dropped after commit"));
    }
    let reply = if signal == "logs" {
        wire::encode_logs_response(rejected)
    } else {
        wire::encode_traces_response(rejected)
    };
    if let Err(e) = mark_replied(committed_ns, &sink) {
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
                format!(
                    "{}\n",
                    json!({
                        "requests": c.requests,
                        "received": c.received,
                        "committed": c.committed,
                        "replied": c.replied,
                        "rejected": c.rejected,
                        "auth_violations": c.auth_violations,
                    })
                )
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
            received_ns INTEGER NOT NULL,
            committed_ns INTEGER NOT NULL,
            replied_ns INTEGER,
            content TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_identity ON deliveries(tenant, signal, seq);",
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
        reject_modulus: args.reject_modulus,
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
