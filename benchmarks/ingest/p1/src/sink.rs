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
//!
//! With the opt-in attempt registry (see [`crate::registry`]) each request runs
//! in a detached, supervised task. A reply other than 200 is evidence that the
//! attempt can never commit, so it is sent only after that is durable; in any
//! other doubtful case the connection is closed without a reply.
//!
//! With `--routes` (see [`crate::routes`]) a request's trusted stamps may pick
//! a mode other than the global one.
//!
//! With `--arrivals` (which requires `--trust-stamps`) each request commits one
//! `arrivals` row before its work starts: after the complete body and, with the
//! registry, after registration; after route choice either way. A route's
//! refusal is such a request. No row, no work: a failed write answers 503,
//! refuses all later work until a restart, and is reported by `arrivals` on the
//! control port. There is no row for a request refused earlier (path, media
//! type, authorization, body, a malformed or repeated attempt header, or a
//! fenced, duplicate or legacy-fenced attempt). A row says the sink received the
//! whole request, not that it stored anything or that a reply reached anyone.
//! Without one whole identity and consecutive sequences, `tenant` and `batch`
//! are empty and the sequences zero.

use crate::record;
use crate::registry::{self, AttemptKey, DbError, End, Registration, State};
use crate::routes::{Identity, Routes};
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
use opentelemetry_proto::tonic::common::v1::KeyValue;
use prost::Message;
use rusqlite::{params, Connection};
use serde_json::json;
use std::fs::File;
use std::future::Future;
use std::io::Read;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Mutex, OwnedSemaphorePermit, Semaphore};
use tokio::time::{timeout, Instant};

const PROTO: &str = "application/x-protobuf";
const MAX_BODY: usize = 64 * 1024 * 1024;
const IO_TIME: Duration = Duration::from_secs(10);
const BLOCK_HOLD: Duration = Duration::from_secs(3600);
const DELAY: Duration = Duration::from_secs(2);
const MAX_CONNECTIONS: usize = 512;
/// Attempt identity is read only from this header, never from telemetry.
const ATTEMPT_HEADER: &str = "x-observer-attempt";
/// Pause between tries to record how a finished attempt ended.
const SETTLE_RETRY: Duration = Duration::from_millis(100);
const ARRIVALS_SQL: &str = "CREATE TABLE IF NOT EXISTS arrivals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    attempt TEXT,
    tenant TEXT NOT NULL,
    signal TEXT NOT NULL,
    batch TEXT NOT NULL,
    first_seq INTEGER NOT NULL,
    last_seq INTEGER NOT NULL,
    records INTEGER NOT NULL,
    route TEXT,
    mode TEXT NOT NULL,
    received_ns INTEGER NOT NULL
)";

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
    /// Registry only: never commit or reply; the attempt deadline ends it.
    Hang,
    /// The last three are selected by routes only, never by `mode`.
    Serve429,
    /// Reject the request's first `k` records.
    PartialFirst(u64),
    DelayMs(u32),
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
    /// `hang` needs the registry's deadline, so it stays unknown without it.
    fn parse(name: &str, registry: bool) -> Result<Self, String> {
        if registry && name == "hang" {
            return Ok(Mode::Hang);
        }
        Mode::from_str(name)
    }

    fn name(self) -> &'static str {
        match self {
            Mode::Ok => "ok",
            Mode::Block => "block",
            Mode::Delay => "delay",
            Mode::Serve503 => "503",
            Mode::Serve400 => "400",
            Mode::Partial => "partial",
            Mode::CommitThenDropReply => "commit_then_drop_reply",
            Mode::Hang => "hang",
            Mode::Serve429 => "429",
            Mode::PartialFirst(_) => "partial",
            Mode::DelayMs(_) => "delay",
        }
    }

    /// How long a delaying mode waits before storing.
    fn pause(self) -> Duration {
        match self {
            Mode::DelayMs(ms) => Duration::from_millis(ms.into()),
            _ => DELAY,
        }
    }

    /// The mode with its argument, as a route spells it.
    fn spec(self) -> String {
        match self {
            Mode::PartialFirst(k) => format!("partial:{k}"),
            Mode::DelayMs(ms) => format!("delay:{ms}"),
            _ => self.name().to_string(),
        }
    }

    /// Whether this mode answers with an error of its own and stores nothing.
    fn refuses(self) -> bool {
        matches!(self, Mode::Serve503 | Mode::Serve400 | Mode::Serve429)
    }

    /// Whether this mode rejects the record at position `index` of its request.
    fn rejects(self, modulus: u64, seq: u64, index: usize) -> bool {
        match self {
            Mode::Partial => modulus > 0 && seq.is_multiple_of(modulus),
            Mode::PartialFirst(k) => (index as u64) < k,
            _ => false,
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
    /// Opt-in attempt registry: the longest one attempt may run.
    pub attempt_registry: Option<Duration>,
    /// Opt-in routes; requires `trust_stamps`.
    pub routes: bool,
    /// Opt-in arrival rows; requires `trust_stamps`.
    pub arrivals: bool,
}

struct Registry {
    id: String,
    max_handle: Duration,
    /// Set when COMMIT failed, so what is durable is unknown. No attempt is
    /// admitted, committed, ended or reported again until a restart.
    faulted: AtomicBool,
    /// Held for the process lifetime: the startup sweep needs a dead owner.
    _lock: File,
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
    registry: Option<Registry>,
    /// Locked only in synchronous code, never across an await.
    routes: Option<StdMutex<Routes>>,
    /// With `--arrivals`, the requests refused because their row was not
    /// written. Above zero, every later request is refused too.
    arrivals: Option<AtomicU64>,
    /// Data requests being handled now, and the most at any one time.
    in_flight: AtomicU64,
    peak_in_flight: AtomicU64,
}

/// Counts one data request until it is answered or dropped.
struct InFlight(Arc<Sink>);

impl InFlight {
    fn enter(sink: Arc<Sink>) -> Self {
        let now = sink.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        sink.peak_in_flight.fetch_max(now, Ordering::SeqCst);
        InFlight(sink)
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Sink {
    /// Choose the route for one complete request and, with `--arrivals`, commit
    /// its row, before any work. `Ok` is the route's mode, or `None` to keep
    /// `global`; `Err` means no work may be done. Choosing counts a hit, so with
    /// the registry call this only once the attempt is registered.
    fn admit(
        &self,
        signal: &'static str,
        body: &[u8],
        expected_tenant: Option<&String>,
        global: Mode,
        attempt: Option<&AttemptKey>,
        received_ns: u128,
    ) -> Result<Option<Mode>, ()> {
        if self.routes.is_none() && self.arrivals.is_none() {
            return Ok(None);
        }
        let records = request_attributes(signal, body);
        let request = records
            .as_deref()
            .and_then(|r| route_identity(signal, r, &self.run, expected_tenant));
        let chosen = self.routes.as_ref().and_then(|routes| {
            let mut routes = routes.lock().unwrap();
            let overflow = routes.overflow();
            let chosen = routes.choose_named(request.as_ref().map(|(identity, _)| identity));
            if overflow == 0 && routes.overflow() > 0 {
                eprintln!("sink route tracking overflowed; this trial is invalid");
            }
            chosen
        });
        let mode = chosen.as_ref().map(|(mode, _)| *mode);
        let Some(failed) = &self.arrivals else {
            return Ok(mode);
        };

        // A row describes a sequence range, so anything else is not attributed.
        let whole = request.as_ref().filter(|(identity, seqs)| {
            let range = identity.first_seq..identity.first_seq + seqs.len() as u64;
            seqs.iter().copied().eq(range)
        });
        let (tenant, batch, first, last) = match whole {
            Some((identity, seqs)) => (
                identity.tenant.as_str(),
                identity.batch.as_str(),
                identity.first_seq,
                identity.first_seq + seqs.len() as u64 - 1,
            ),
            None => ("", "", 0, 0),
        };
        let written = if failed.load(Ordering::SeqCst) > 0 {
            Err("an earlier write failed".to_string())
        } else {
            self.db.lock().map_err(|e| e.to_string()).and_then(|db| {
                db.execute(
                    "INSERT INTO arrivals(attempt, tenant, signal, batch, first_seq, last_seq,
                                          records, route, mode, received_ns)
                     VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                    params![
                        attempt.map(AttemptKey::as_str),
                        tenant,
                        signal,
                        batch,
                        first as i64,
                        last as i64,
                        records.as_ref().map_or(0, Vec::len) as i64,
                        chosen.as_ref().map(|(_, id)| id.as_str()),
                        mode.unwrap_or(global).spec(),
                        received_ns as i64,
                    ],
                )
                .map_err(|e| e.to_string())
            })
        };
        match written {
            Ok(_) => Ok(mode),
            Err(e) => {
                failed.fetch_add(1, Ordering::SeqCst);
                eprintln!("sink arrival write failed: {e}");
                Err(())
            }
        }
    }

    /// Run one registry operation, failing closed once evidence is unreliable.
    fn tracked<T>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, DbError>,
    ) -> Result<T, String> {
        let Ok(mut db) = self.db.lock() else {
            return Err("database lock poisoned".to_string());
        };
        if self.faulted() {
            return Err("attempt registry faulted; restart required".to_string());
        }
        f(&mut db).map_err(|e| {
            if matches!(e, DbError::Commit(_)) {
                self.fault();
            }
            e.to_string()
        })
    }

    fn committed(&self, key: &AttemptKey) -> bool {
        let state = self
            .tracked(|db| registry::state(db, key).map_err(|e| DbError::Statement(e.to_string())));
        matches!(state, Ok(Some(State::Committed { .. })))
    }

    /// Answer a request that will never run. Its ID may still name an earlier
    /// request that does, so fence the ID and stay silent unless that is final.
    fn reject(&self, attempt: Option<&AttemptKey>, code: u16) -> Result<Reply, AnyError> {
        if let Some(key) = attempt {
            let keys = std::slice::from_ref(key);
            let states = self.tracked(|db| registry::resolve(db, keys, now_ns() as i64));
            match states.as_deref() {
                Ok([State::Aborted | State::Refused]) => {}
                _ => return Err(anyhow!("attempt may still commit")),
            }
        }
        Ok(failure(code))
    }

    fn fault(&self) {
        if let Some(r) = &self.registry {
            r.faulted.store(true, Ordering::SeqCst);
        }
    }

    fn faulted(&self) -> bool {
        self.db.is_poisoned()
            || self
                .registry
                .as_ref()
                .is_some_and(|r| r.faulted.load(Ordering::SeqCst))
    }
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

/// `google.rpc.Status`, the body of an OTLP/HTTP error response.
#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}

/// Give a routed request's error reply its `Status` body; 200 is left alone.
fn routed_reply(reply: Reply) -> Reply {
    let status = reply.status().as_u16();
    let (code, message) = match status {
        200 => return reply,
        400 => (3, "synthetic route: invalid data"),
        429 => (8, "synthetic route: resource exhausted"),
        _ => (14, "synthetic route: unavailable"),
    };
    let body = RpcStatus {
        code,
        message: message.to_string(),
    };
    response(status, PROTO, body.encode_to_vec())
}

/// Per-record identity fields extracted from attributes.
struct RecordId {
    claimed_tenant: String,
    seq: u64,
    run: String,
    observer_tenant: Option<String>,
    record_id: Option<String>,
}

fn identity(attrs: &[KeyValue]) -> Option<RecordId> {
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

/// The batch part of a `bench.record_id` of the form `<32 hex>-<ordinal>`.
fn batch_of(record_id: &str) -> Option<&str> {
    let (batch, ordinal) = record_id.split_once('-')?;
    let hex = batch.len() == 32
        && batch
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    let number = !ordinal.is_empty() && ordinal.bytes().all(|b| b.is_ascii_digit());
    (hex && number).then_some(batch)
}

/// Each record's attributes in request order, or `None` if the body does not
/// decode.
fn request_attributes(signal: &str, body: &[u8]) -> Option<Vec<Vec<KeyValue>>> {
    Some(if signal == "logs" {
        let batch = wire::decode_logs_request(body).ok()?;
        batch
            .entries
            .into_iter()
            .map(|e| e.record.attributes)
            .collect()
    } else {
        let batch = wire::decode_traces_request(body).ok()?;
        batch
            .entries
            .into_iter()
            .map(|e| e.span.attributes)
            .collect()
    })
}

/// What routes may key on, with every record's sequence. Every record must carry
/// this run, exactly one `observer.tenant` stamp and `bench.record_id`, the same
/// tenant and the same batch; otherwise the request has no identity and cannot
/// take a route. The record's own `bench.tenant` claim is never read.
fn route_identity(
    signal: &'static str,
    records: &[Vec<KeyValue>],
    run: &str,
    expected_tenant: Option<&String>,
) -> Option<(Identity, Vec<u64>)> {
    let mut request: Option<Identity> = None;
    let mut seqs = Vec::with_capacity(records.len());
    for attrs in records {
        let id = identity(attrs)?;
        let once = |key: &str| attrs.iter().filter(|a| a.key == key).count() == 1;
        if id.run != run || !once(record::TRUSTED_TENANT_KEY) || !once(record::RECORD_ID_KEY) {
            return None;
        }
        let tenant = id.observer_tenant.filter(|t| !t.is_empty())?;
        if expected_tenant.is_some_and(|expected| *expected != tenant) {
            return None;
        }
        let batch = batch_of(id.record_id.as_deref()?)?;
        seqs.push(id.seq);
        match &request {
            Some(r) if r.tenant != tenant || r.batch != batch => return None,
            Some(_) => {}
            None => {
                request = Some(Identity {
                    tenant,
                    signal,
                    first_seq: id.seq,
                    batch: batch.to_string(),
                });
            }
        }
    }
    request.map(|identity| (identity, seqs))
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
/// `COMMIT`) and the inserted row ids. A tracked attempt becomes `committed` in
/// the same transaction, or nothing is written because it already ended. An
/// untracked request stores nothing once the database has a registry.
fn commit(
    deliveries: &[Delivery],
    rejections: &[Rejection],
    received_ns: u128,
    sink: &Sink,
    attempt: Option<&AttemptKey>,
) -> Result<(u128, Vec<i64>), String> {
    let mut db = sink.db.lock().unwrap();
    if attempt.is_some() && sink.faulted() {
        return Err("attempt registry faulted".to_string());
    }
    let tx = db
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| e.to_string())?;
    if let Some(key) = attempt {
        let won = registry::commit_in(&tx, key, rejections.len(), now_ns() as i64)
            .map_err(|e| e.to_string())?;
        if !won {
            return Err("attempt already ended".to_string());
        }
    } else if registry::exists(&tx).map_err(|e| e.to_string())? {
        // Another process created a registry after this one started without it.
        // That registry already reports this work as ended or never seen.
        return Err("untracked work refused: attempt registry exists".to_string());
    }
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
    tx.commit().map_err(|e| {
        sink.fault();
        e.to_string()
    })?;
    // The durability point: committed_ns is taken after COMMIT returned, not
    // before. It is written in the same UPDATE as replied_ns below so a request
    // costs one commit plus one finalize, not three syncs.
    let committed_ns = now_ns();
    Ok((committed_ns, ids))
}

/// Record `committed_ns` (and, for a normal reply, `replied_ns` taken
/// immediately before the response is handed to hyper) for every row of one
/// request in one transaction. A transaction per row would cost one disk sync
/// per record and make the sink, not the system under test, the limit.
fn finalize(ids: &[i64], committed_ns: u128, sink: &Sink, replied: bool) -> Result<(), String> {
    if ids.is_empty() {
        return Ok(());
    }
    let mut db = sink.db.lock().unwrap();
    let tx = db
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| e.to_string())?;
    {
        // NULL leaves `replied_ns` unset for a reply that will never be sent.
        let replied_ns = replied.then(|| now_ns() as i64);
        let mut stmt = tx
            .prepare("UPDATE deliveries SET committed_ns = ?1, replied_ns = ?2 WHERE id = ?3")
            .map_err(|e| e.to_string())?;
        for id in ids {
            stmt.execute(params![committed_ns as i64, replied_ns, id])
                .map_err(|e| e.to_string())?;
        }
    }
    tx.commit().map_err(|e| e.to_string())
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

async fn ingest(
    req: Request<Incoming>,
    sink: Arc<Sink>,
    attempt: Option<AttemptKey>,
    permit: Arc<OwnedSemaphorePermit>,
) -> Result<Reply, AnyError> {
    let received_ns = now_ns();
    let _in_flight = InFlight::enter(sink.clone());
    let signal = match req.uri().path() {
        "/v1/logs" => "logs",
        "/v1/traces" => "traces",
        _ => return sink.reject(attempt.as_ref(), 404),
    };
    if !req
        .headers()
        .get(CONTENT_TYPE)
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(PROTO.as_bytes()))
    {
        return sink.reject(attempt.as_ref(), 415);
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
                return sink.reject(attempt.as_ref(), 403);
            }
        }
        None => None,
    };

    let mode = *sink.mode.lock().await;
    let body = match read_body(req).await {
        Ok(b) => b,
        Err(code) => return sink.reject(attempt.as_ref(), code),
    };
    if let Some(max_handle) = sink.registry.as_ref().map(|r| r.max_handle) {
        // No await between the complete body and the spawn: from here the work
        // no longer depends on the connection, which hyper drops on disconnect.
        let (reply, answer) = oneshot::channel();
        let work = Work {
            signal,
            body,
            received_ns,
            mode,
            expected_tenant,
        };
        tokio::spawn(supervise(sink, work, attempt, max_handle, reply, permit));
        return answer
            .await
            .map_err(|_| anyhow!("attempt closed without a reply"));
    }
    let expected = expected_tenant.as_ref();
    let Ok(route) = sink.admit(signal, &body, expected, mode, None, received_ns) else {
        return Ok(failure(503));
    };
    let mode = route.unwrap_or(mode);
    let reply = match mode {
        Mode::Block => {
            tokio::time::sleep(BLOCK_HOLD).await;
            Ok(response(200, PROTO, Bytes::new()))
        }
        Mode::Delay | Mode::DelayMs(_) => {
            tokio::time::sleep(mode.pause()).await;
            ingest_store(
                signal,
                &body,
                sink,
                received_ns,
                mode,
                expected_tenant,
                None,
            )
            .await
        }
        Mode::Serve503 => Ok(failure(503)),
        Mode::Serve400 => Ok(failure(400)),
        Mode::Serve429 => Ok(failure(429)),
        Mode::Ok | Mode::Partial | Mode::PartialFirst(_) | Mode::CommitThenDropReply => {
            ingest_store(
                signal,
                &body,
                sink,
                received_ns,
                mode,
                expected_tenant,
                None,
            )
            .await
        }
        Mode::Hang => Err(anyhow!("hang requires the attempt registry")),
    };
    // Only the route's own refusal is synthetic; a commit failure is not.
    if route.is_some_and(Mode::refuses) {
        return reply.map(routed_reply);
    }
    reply
}

enum BadIdentity {
    Malformed,
    Repeated,
}

/// The request's attempt identity. A malformed or repeated header is an error,
/// never header-less work.
fn attempt_header(headers: &hyper::HeaderMap) -> Result<Option<AttemptKey>, BadIdentity> {
    let mut values = headers.get_all(ATTEMPT_HEADER).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(BadIdentity::Repeated);
    }
    let key = value.to_str().ok().and_then(AttemptKey::parse);
    key.map(Some).ok_or(BadIdentity::Malformed)
}

/// One fully received request, independent of its connection.
struct Work {
    signal: &'static str,
    body: Vec<u8>,
    received_ns: u128,
    mode: Mode,
    expected_tenant: Option<String>,
}

async fn run_attempt(work: Work, sink: Arc<Sink>, key: AttemptKey) -> Result<Reply, AnyError> {
    match work.mode {
        // Only the deadline ends these; `block` never reaches its untracked
        // 200-without-commit here.
        Mode::Hang | Mode::Block => return std::future::pending().await,
        Mode::Serve503 => return Ok(failure(503)),
        Mode::Serve400 => return Ok(failure(400)),
        Mode::Serve429 => return Ok(failure(429)),
        Mode::Delay | Mode::DelayMs(_) => tokio::time::sleep(work.mode.pause()).await,
        Mode::Ok | Mode::Partial | Mode::PartialFirst(_) | Mode::CommitThenDropReply => {}
    }
    ingest_store(
        work.signal,
        &work.body,
        sink,
        work.received_ns,
        work.mode,
        work.expected_tenant,
        Some(&key),
    )
    .await
}

/// Own one tracked attempt from registration to its durable end. `reply` is
/// dropped, closing the connection, whenever a reply could be untrue. `_permit`
/// is held until the work has really stopped, even if the client is gone.
async fn supervise(
    sink: Arc<Sink>,
    mut work: Work,
    attempt: Option<AttemptKey>,
    max_handle: Duration,
    reply: oneshot::Sender<Reply>,
    _permit: Arc<OwnedSemaphorePermit>,
) {
    let deadline = Instant::now() + max_handle;
    let started_ns = now_ns() as i64;
    let key = match attempt {
        Some(key) => match sink.tracked(|db| registry::register(db, &key, started_ns)) {
            Ok(Registration::Registered) => key,
            Ok(Registration::Existing(State::Aborted | State::Refused)) => {
                let _ = reply.send(failure(503));
                return;
            }
            // The original attempt is running or committed: only a probe may
            // report it, because any status here would speak for that attempt.
            Ok(Registration::Existing(State::Open | State::Committed { .. })) => return,
            Err(e) => return eprintln!("sink attempt not registered: {e}"),
        },
        None => match sink.tracked(|db| registry::register_legacy(db, started_ns)) {
            Ok(Some(key)) => key,
            Ok(None) => {
                // Retryable, so a legacy consumer stalls instead of rejecting.
                let _ = reply.send(failure(503));
                return;
            }
            Err(e) => return eprintln!("sink attempt not registered: {e}"),
        },
    };

    // After registration: a fenced or duplicate request takes no route hit and
    // leaves no arrival row.
    let admitted = sink.admit(
        work.signal,
        &work.body,
        work.expected_tenant.as_ref(),
        work.mode,
        Some(&key),
        work.received_ns,
    );
    let (route, mut worker) = match admitted {
        Ok(route) => {
            work.mode = route.unwrap_or(work.mode);
            let worker = tokio::spawn(run_attempt(work, sink.clone(), key.clone()));
            (route, worker)
        }
        // No row, so no work: refuse as durably as any other refusal.
        Err(()) => (None, tokio::spawn(async { Ok(failure(503)) })),
    };
    let mut finished = tokio::select! {
        result = &mut worker => Some(result),
        () = tokio::time::sleep_until(deadline) => None,
    };
    if finished.is_none() {
        let ended = sink.tracked(|db| registry::terminate(db, &key, End::Aborted, now_ns() as i64));
        if !matches!(ended, Ok(false)) || !sink.committed(&key) {
            // Cancellation is only a request: wait until the task has stopped.
            worker.abort();
        }
        finished = Some(worker.await);
    }

    if let Some(Ok(Ok(mut response))) = finished {
        if route.is_some_and(Mode::refuses) {
            response = routed_reply(response);
        }
        let status = response.status().as_u16();
        let truthful = if status == 200 {
            sink.committed(&key)
        } else {
            let end = End::Refused(status);
            let ended = sink.tracked(|db| registry::terminate(db, &key, end, now_ns() as i64));
            matches!(ended, Ok(true))
        };
        if truthful {
            let _ = reply.send(response);
            return;
        }
    }
    drop(reply);
    // Nothing can commit any more, but the row may still be open. Keep trying to
    // record that, unless the registry can no longer give evidence at all.
    while let Err(e) =
        sink.tracked(|db| registry::terminate(db, &key, End::Aborted, now_ns() as i64))
    {
        eprintln!("sink attempt end not recorded: {e}");
        if sink.faulted() {
            return;
        }
        tokio::time::sleep(SETTLE_RETRY).await;
    }
}

async fn ingest_store(
    signal: &str,
    body: &[u8],
    sink: Arc<Sink>,
    received_ns: u128,
    mode: Mode,
    expected_tenant: Option<String>,
    attempt: Option<&AttemptKey>,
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
            if mode.rejects(modulus, id.seq, total - 1) {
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
            if mode.rejects(modulus, id.seq, total - 1) {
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
    let (committed_ns, ids) = match commit(&deliveries, &rejections, received_ns, &sink, attempt) {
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
        if finalize(&ids, committed_ns, &sink, false).is_err() {
            sink.fault();
        }
        return Err(anyhow!("reply dropped after commit"));
    }
    let reply = if signal == "logs" {
        wire::encode_logs_response(rejected)
    } else {
        wire::encode_traces_response(rejected)
    };
    if let Err(e) = finalize(&ids, committed_ns, &sink, true) {
        eprintln!("sink replied-mark failed: {e}");
        sink.fault();
    }
    sink.counts.lock().await.replied += stored as u64;
    Ok(response(200, PROTO, reply))
}

async fn handle(
    req: Request<Incoming>,
    sink: Arc<Sink>,
    permit: Arc<OwnedSemaphorePermit>,
) -> Result<Reply, AnyError> {
    let attempt = if sink.registry.is_some() {
        match attempt_header(req.headers()) {
            Ok(attempt) => attempt,
            Err(BadIdentity::Malformed) => return Ok(failure(400)),
            // Any status could be read as the end of one of the named attempts.
            Err(BadIdentity::Repeated) => return Err(anyhow!("repeated attempt header")),
        }
    } else {
        None
    };
    match (req.method(), req.uri().path()) {
        (&Method::POST, "/v1/logs") | (&Method::POST, "/v1/traces") => {
            ingest(req, sink, attempt, permit).await
        }
        (&Method::GET, "/health") => Ok(response(200, "application/json", "{\"ok\":true}")),
        _ => sink.reject(attempt.as_ref(), 404),
    }
}

/// Answer `hello`, `resolve <id>...` or `resolve legacy`. Every failure is a
/// non-JSON line, which the consumer never reads as evidence.
fn probe(sink: &Sink, registry: &Registry, command: &str, args: Option<&str>) -> String {
    let answer = match (command, args.map(str::trim)) {
        ("hello", None) if sink.faulted() => Err("attempt registry faulted".to_string()),
        ("hello", None) => Ok(json!({ "registry": registry.id })),
        ("resolve", Some("legacy")) => sink
            .tracked(registry::fence_legacy)
            .map(|open| json!({ "open": open })),
        ("resolve", Some(ids)) => resolve(sink, ids),
        _ => Err(format!("invalid {command}")),
    };
    match answer {
        Ok(json) => format!("{json}\n"),
        Err(e) => format!("error={}\n", e.replace('\n', " ")),
    }
}

fn resolve(sink: &Sink, ids: &str) -> Result<serde_json::Value, String> {
    // Check every ID before fencing any.
    let keys: Vec<AttemptKey> = ids
        .split_whitespace()
        .map(|id| AttemptKey::parse(id).ok_or("malformed attempt id"))
        .collect::<Result<_, _>>()?;
    if keys.is_empty() || keys.len() > registry::MAX_RESOLVE_IDS {
        return Err("invalid attempt id count".to_string());
    }
    let states = sink.tracked(|db| registry::resolve(db, &keys, now_ns() as i64))?;
    let answers = keys.iter().zip(states);
    Ok(answers
        .map(|(key, state)| (key.as_str().to_string(), json!(state.wire())))
        .collect::<serde_json::Map<_, _>>()
        .into())
}

/// Answer `arrivals`: rows stored, and requests refused for want of one.
fn arrival_status(sink: &Sink, failed: &AtomicU64, args: Option<&str>) -> String {
    let rows = if args.is_some() {
        Err("invalid arrivals".to_string())
    } else {
        sink.db.lock().map_err(|e| e.to_string()).and_then(|db| {
            db.query_row("SELECT COUNT(*) FROM arrivals", [], |r| r.get::<_, i64>(0))
                .map_err(|e| e.to_string())
        })
    };
    match rows {
        Ok(rows) => format!(
            "{}\n",
            json!({"rows": rows, "failed": failed.load(Ordering::SeqCst)})
        ),
        Err(e) => format!("error={}\n", e.replace('\n', " ")),
    }
}

/// Answer `route add|del|clear` or `routes`, one line each.
fn route_control(
    routes: &StdMutex<Routes>,
    command: &str,
    args: Option<&str>,
    registry: bool,
) -> String {
    let mut routes = routes.lock().unwrap();
    let args = args.map(str::trim);
    let answer = match (command, args) {
        ("routes", None) => Ok(routes.json().to_string()),
        ("route", Some(args)) => {
            let (verb, rest) = args.split_once(' ').unwrap_or((args, ""));
            match (verb, rest.trim()) {
                ("add", spec) => routes
                    .add(spec, registry)
                    .map(|id| format!("route=added {id}")),
                ("del", id) => routes.del(id).map(|last| last.to_string()),
                ("clear", "") => Ok(routes.clear().to_string()),
                _ => Err("invalid route".to_string()),
            }
        }
        _ => Err(format!("invalid {command}")),
    };
    match answer {
        Ok(line) => format!("{line}\n"),
        Err(e) => format!("error={e}\n"),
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
            "hello" | "resolve" if sink.registry.is_some() => {
                let registry = sink.registry.as_ref().expect("checked");
                probe(&sink, registry, command, parts.next())
            }
            "route" | "routes" if sink.routes.is_some() => {
                let routes = sink.routes.as_ref().expect("checked");
                route_control(routes, command, parts.next(), sink.registry.is_some())
            }
            "arrivals" if sink.arrivals.is_some() => {
                let failed = sink.arrivals.as_ref().expect("checked");
                arrival_status(&sink, failed, parts.next())
            }
            "mode" => {
                if let Some(name) = parts.next() {
                    match Mode::parse(name, sink.registry.is_some()) {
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
            // Memory only: a run can poll this without touching the database.
            "progress" => {
                let c = sink.counts.lock().await;
                format!(
                    "{}\n",
                    json!({
                        "committed": c.committed,
                        "replied": c.replied,
                        "requests": c.requests,
                        "peak_in_flight": sink.peak_in_flight.load(Ordering::SeqCst),
                    })
                )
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
    registry: bool,
) -> Result<(
    Connection,
    String,
    std::collections::BTreeMap<String, String>,
)> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let conn = Connection::open(path)?;
    registry::preflight(&conn, registry)?;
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

/// Create or reopen the registry and sweep the previous process's attempts.
/// Runs after the durability pragmas and before any socket can answer.
fn open_registry(conn: &mut Connection, path: &Path, max_handle: Duration) -> Result<Registry> {
    let lock = registry::lock(path)?;
    let exists = registry::preflight(conn, true)?;
    Ok(Registry {
        id: registry::open(conn, exists, now_ns() as i64)?,
        max_handle,
        faulted: AtomicBool::new(false),
        _lock: lock,
    })
}

fn open_sink(args: SinkArgs) -> Result<Arc<Sink>> {
    if args.routes && !args.trust_stamps {
        return Err(anyhow!("--routes requires --trust-stamps"));
    }
    if args.arrivals && !args.trust_stamps {
        return Err(anyhow!("--arrivals requires --trust-stamps"));
    }
    let (mut conn, sqlite_version, pragmas) = open_db(&args.db, args.attempt_registry.is_some())?;
    let registry = args
        .attempt_registry
        .map(|max_handle| open_registry(&mut conn, &args.db, max_handle))
        .transpose()?;
    if args.arrivals {
        conn.execute_batch(ARRIVALS_SQL)?;
    }
    // Tokens are compared against the full `Authorization: Bearer <token>`
    // header the Collector forwards, so keep the scheme prefix.
    let tenants = match (args.tenant_a, args.tenant_b) {
        (Some(a), Some(b)) if !a.is_empty() && !b.is_empty() => {
            Some((format!("Bearer {a}"), format!("Bearer {b}")))
        }
        _ => None,
    };
    let mode = Mode::parse(&args.mode, registry.is_some()).map_err(anyhow::Error::msg)?;
    Ok(Arc::new(Sink {
        db: StdMutex::new(conn),
        mode: Mutex::new(mode),
        counts: Mutex::default(),
        tenants,
        run: args.run,
        reject_modulus: args.reject_modulus,
        trust_stamps: args.trust_stamps,
        sqlite_version,
        pragmas: Mutex::new(pragmas),
        registry,
        routes: args.routes.then(StdMutex::default),
        arrivals: args.arrivals.then(AtomicU64::default),
        in_flight: AtomicU64::new(0),
        peak_in_flight: AtomicU64::new(0),
    }))
}

pub async fn run(args: SinkArgs) -> Result<()> {
    let (control, listen) = (args.control.clone(), args.listen.clone());
    let sink = open_sink(args)?;
    let mode = *sink.mode.lock().await;

    let control: SocketAddr = control.parse()?;
    let listen: SocketAddr = listen.parse()?;
    if !control.ip().is_loopback() || !listen.ip().is_loopback() {
        return Err(anyhow!("sink endpoints must be loopback"));
    }

    let ctl_listener = TcpListener::bind(control).await?;
    tokio::spawn(serve_control(ctl_listener, sink.clone()));

    let listener = TcpListener::bind(listen).await?;
    // The oracle asks every process of a trial to show that it recorded arrivals.
    let recording = match sink.arrivals {
        Some(_) => " arrivals=on",
        None => "",
    };
    println!(
        "SINK_READY sqlite={} mode={}{recording}",
        sink.sqlite_version,
        mode.name()
    );
    serve_data(listener, sink, MAX_CONNECTIONS).await
}

async fn serve_control(listener: TcpListener, sink: Arc<Sink>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let sink = sink.clone();
        tokio::spawn(async move {
            let _ = control_client(stream, sink).await;
        });
    }
}

async fn serve_data(listener: TcpListener, sink: Arc<Sink>, limit: usize) -> Result<()> {
    let connections = Arc::new(Semaphore::new(limit));
    loop {
        // A detached attempt shares its connection's permit, so work whose
        // client has gone still counts against the limit.
        let permit = Arc::new(connections.clone().acquire_owned().await?);
        let (stream, _) = listener.accept().await?;
        let sink = sink.clone();
        tokio::spawn(async move {
            let mut http = http1::Builder::new();
            http.keep_alive(true)
                .max_buf_size(64 * 1024)
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(IO_TIME);
            let service = service_fn(move |req| {
                let (sink, permit) = (sink.clone(), permit.clone());
                Box::pin(async move { handle(req, sink, permit).await })
                    as std::pin::Pin<Box<dyn Future<Output = Result<Reply, AnyError>> + Send>>
            });
            let _ = http.serve_connection(TokioIo::new(stream), service).await;
        });
    }
}

#[cfg(test)]
#[path = "sink_tests.rs"]
mod tests;
