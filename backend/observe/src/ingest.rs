//! OTLP/HTTP intake: bound, authenticate, decode, redact, validate, commit,
//! reply. This is the whole admission boundary in I3a — there is no consumer
//! or sink, so a 200 means "durably committed to the local ingest log", never
//! "indexed" or "searchable".

use crate::{
    admission::Lane,
    api::api,
    authority::{
        AccountPermission, Action, Authority, Capture, CommitCheck, Grant, GrantChange, Key,
        PrincipalKind,
    },
    capture::{self, RedactionConfig},
    log_read::LogReads,
    otlp::{self, Limits},
    stored::{self, CaptureStatus, StoredBatch},
    Config, Error, Result,
};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    body::Incoming, header, server::conn::http1, service::service_fn, HeaderMap, Method, Request,
    Response,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use observer_ingest_log::{Batch, IngestLog, SqliteLog};
use opentelemetry_proto::tonic::{
    collector::logs::v1::{
        ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse,
    },
    collector::trace::v1::{
        ExportTracePartialSuccess, ExportTraceServiceRequest, ExportTraceServiceResponse,
    },
    logs::v1::{LogRecord, ResourceLogs, ScopeLogs},
    trace::v1::{ResourceSpans, ScopeSpans, Span},
};
use prost::Message;
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use std::{convert::Infallible, path::Path, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::Semaphore,
    time::{timeout, Instant},
};

pub(crate) const PROTO: &str = "application/x-protobuf";
pub(crate) const JSON: &str = "application/json";
const REJECTION_REASON: &str = "record invalid or outside the write window";

type Reply = Response<Full<Bytes>>;

/// Signal selector for the shared intake path.
#[derive(Clone, Copy)]
enum Signal {
    Logs,
    Spans,
}

/// The signals whose commit decisions an authority change can affect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Affects {
    Logs,
    Spans,
    Both,
}

/// Longest wait of one [`App::order_change`] for commits in progress. Each change
/// can delay commits of its signals, for every tenant, by this much plus its
/// authority transaction.
pub const ORDER_WAIT: Duration = Duration::from_millis(250);

/// Decoded, validated, captured and redacted batch, ready to commit.
struct Prepared {
    payload: Vec<u8>,
    accepted: usize,
    rejected: usize,
}

/// The intake application: authority + two per-signal logs + admission bounds.
pub struct App {
    authority: Arc<crate::authority::Authority>,
    logs: Arc<SqliteLog>,
    spans: Arc<SqliteLog>,
    admission: Arc<Lane>,
    /// Per-signal commit capacity: bounds in-flight blocking appends so one
    /// signal's stalled writer cannot exhaust the other signal or the blocking
    /// pool.
    logs_commit: Arc<Semaphore>,
    spans_commit: Arc<Semaphore>,
    /// Bounds concurrent management revokes so repeated revoke retries while a
    /// writer is stalled cannot pin the shared blocking pool.
    revokes: Arc<Semaphore>,
    /// One [`App::order_change`] at a time. Apart from `revokes`, so that neither
    /// can use up the other.
    changes: Semaphore,
    /// One [`App::disable_service_account`] at a time, including its wait for the
    /// writers, so that repeating it while one is stalled cannot pin the shared blocking
    /// pool. Apart from `revokes`, so that revoking still works then.
    disables: Semaphore,
    /// Bounds concurrent `GET /v1/status` snapshots (each uses an independent
    /// read-only connection, never the writer).
    status: Arc<Semaphore>,
    /// Per-signal sink visibility declaration for `GET /v1/status` (B1): an
    /// explicit `AdapterDeclaredSyncVisible` declaration, or `Unknown` for a
    /// missing consumer / unknown adapter / bare URL.
    logs_sink_visibility: crate::VisibilityContract,
    spans_sink_visibility: crate::VisibilityContract,
    decoders: Arc<Semaphore>,
    /// The draft reads of log metadata, if switched on. Intake never waits for them.
    log_reads: Option<LogReads>,
    cfg: Config,
}

impl App {
    /// Open the authority (already provisioned) and both signal logs, wiring
    /// the authority as the pre-commit authorization check for both. A server
    /// must hold [`crate::authority::lock_server`] first.
    pub fn open(dir: &Path, cfg: Config) -> Result<Self> {
        Self::open_with_failpoint(dir, cfg, None, None)
    }

    /// Test-only open with per-signal failpoints injected into the ingest log
    /// (see `observer_ingest_log::failpoint`). A failpoint is a no-op unless
    /// the `failpoints` feature is enabled, which is off by default, in release
    /// and in benchmark builds — so failpoints can never reach production.
    pub fn open_with_failpoint(
        dir: &Path,
        cfg: Config,
        logs_failpoint: Option<observer_ingest_log::failpoint::FailpointConfig>,
        spans_failpoint: Option<observer_ingest_log::failpoint::FailpointConfig>,
    ) -> Result<Self> {
        crate::authority::check_readers_invalidated(dir)?;
        let log_reads = match &cfg.log_read_socket {
            Some(socket) => Some(LogReads::new(socket, cfg.log_reference_ttl)?),
            None => None,
        };
        let authority = Arc::new(crate::authority::Authority::open(dir, false)?);
        // Before the logs: a newer authority is refused without touching them,
        // and the classifier below needs the current format.
        authority.upgrade()?;
        // Before anything can be asked: no earlier task may be used from here on.
        authority.end_earlier_tasks()?;
        // A batch payload is the sanitized envelope: bounded by the decoded
        // limit plus a small sidecar margin.
        //
        // Legacy v1 `state=1` rows are classified against the authority: an
        // active credential keeps the row (auth_hold=0, legacy_unresolved),
        // while a revoked or missing credential is treated as authority-held.
        // The ingest-log core has no authority knowledge, so the classifier is
        // supplied here.
        let classifier_authority = authority.clone();
        let make_opts = |action, failpoint| {
            let classifier = classifier_authority.clone();
            let authority = authority.clone();
            observer_ingest_log::OpenOptions {
                commit_guard: Arc::new(CommitCheck { authority, action }),
                legacy_hold_class: Arc::new(move |tenant, credential| {
                    match classifier.credential_active(tenant, credential) {
                        Ok(true) => observer_ingest_log::LegacyClass::Active,
                        Ok(false) | Err(_) => observer_ingest_log::LegacyClass::RevokedOrMissing,
                    }
                }),
                global_byte_quota: cfg.global_byte_quota,
                tenant_byte_quota: cfg.tenant_byte_quota,
                max_batch_bytes: cfg.limits.decompressed_bytes + (1 << 20),
                failpoint,
                ..Default::default()
            }
        };
        let logs = Arc::new(
            SqliteLog::open(
                &dir.join("logs.sqlite"),
                &make_opts(Action::IngestLogs, logs_failpoint),
            )
            .map_err(log_open)?,
        );
        let spans = Arc::new(
            SqliteLog::open(
                &dir.join("spans.sqlite"),
                &make_opts(Action::IngestSpans, spans_failpoint),
            )
            .map_err(log_open)?,
        );
        let admission = Lane::new(
            cfg.admission_global_requests,
            cfg.admission_global_bytes,
            cfg.admission_tenant_requests,
            cfg.admission_tenant_bytes,
        );
        let app = Self {
            authority,
            logs,
            spans,
            admission,
            logs_commit: Arc::new(Semaphore::new(cfg.commit_concurrency.max(1))),
            spans_commit: Arc::new(Semaphore::new(cfg.commit_concurrency.max(1))),
            revokes: Arc::new(Semaphore::new(cfg.revoke_concurrency.max(1))),
            changes: Semaphore::new(1),
            disables: Semaphore::new(1),
            status: Arc::new(Semaphore::new(cfg.status_concurrency.max(1))),
            logs_sink_visibility: cfg.logs_sink_visibility,
            spans_sink_visibility: cfg.spans_sink_visibility,
            decoders: Arc::new(Semaphore::new(cfg.max_decoders.max(1))),
            log_reads,
            cfg,
        };
        // A crash between revoke and hold leaves already-committed batches
        // Pending; reconcile them so a revoke that committed before the crash
        // still ends up held.
        app.reconcile_holds()?;
        Ok(app)
    }

    /// Public accessors used by tests and revocation.
    pub fn logs(&self) -> &Arc<SqliteLog> {
        &self.logs
    }

    pub fn spans(&self) -> &Arc<SqliteLog> {
        &self.spans
    }

    pub fn authority(&self) -> &Arc<crate::authority::Authority> {
        &self.authority
    }

    /// Status-snapshot concurrency semaphore (bounded, per-request permit).
    pub(crate) fn status_permits(&self) -> &Arc<Semaphore> {
        &self.status
    }

    pub(crate) fn log_reads(&self) -> Option<&LogReads> {
        self.log_reads.as_ref()
    }

    /// Test observability: how many references to logs are held.
    #[doc(hidden)]
    pub fn log_references(&self) -> usize {
        self.log_reads().map_or(0, LogReads::held)
    }

    /// Per-signal sink visibility contract for `GET /v1/status`.
    pub(crate) fn sink_visibility(&self, spans: bool) -> crate::VisibilityContract {
        if spans {
            self.spans_sink_visibility
        } else {
            self.logs_sink_visibility
        }
    }

    /// Test observability: the status snapshot semaphore, so the saturation
    /// regression test can hold a permit deterministically.
    #[doc(hidden)]
    pub fn status_semaphore(&self) -> Arc<Semaphore> {
        self.status.clone()
    }

    /// Number of free commit permits for one signal. Test observability only:
    /// the isolation test staggers its in-flight requests on this so it can
    /// deterministically fill the commit capacity instead of sleeping a fixed
    /// interval that is too short under load.
    #[doc(hidden)]
    pub fn commit_permits_available(&self, spans: bool) -> usize {
        if spans {
            self.spans_commit.available_permits()
        } else {
            self.logs_commit.available_permits()
        }
    }

    /// Hold every committed batch of a revoked credential on both signals. The
    /// authority hold is position-free and idempotent, so this both finishes an
    /// interrupted revoke and is a no-op on a clean reopen.
    fn reconcile_holds(&self) -> Result<()> {
        for (tenant, credential) in self.authority.inactive_credentials()? {
            self.logs
                .hold_authority(tenant, credential)
                .map_err(|_| Error::Internal)?;
            self.spans
                .hold_authority(tenant, credential)
                .map_err(|_| Error::Internal)?;
        }
        Ok(())
    }

    /// Make an authority change that takes ingest rights away or changes capture,
    /// so that on every affected signal each batch is checked and committed
    /// wholly before it or is decided under it. **Such changes must go through
    /// here**: without it one could commit between a batch's final check and the
    /// batch's own commit, and return while that batch is still being accepted.
    ///
    /// `change` runs in one authority transaction and must make its own
    /// authorization decision there. If a commit in progress outlasts `wait`
    /// (normally [`ORDER_WAIT`], shared by both signals), another ordered change
    /// is in progress, or the authority is unavailable, the result is
    /// `Unavailable`; in the first two cases `change` never ran. Locks are always
    /// taken in the order logs, spans, authority, and are all released on return,
    /// so a caller that then holds batches does not wait for a writer it is itself
    /// blocking.
    ///
    /// [`Self::revoke_and_hold`] stays outside on purpose: it must work while a
    /// writer is stalled, and its hold catches a batch that slips in. Changes
    /// made by another process are not ordered.
    ///
    /// This blocks its thread for the wait and the transaction: a route must run
    /// it in `spawn_blocking`, never on an async worker.
    ///
    /// [`Self::change_grants`] and [`Self::disable_service_account`] make such changes.
    #[doc(hidden)]
    pub fn order_change<T>(
        &self,
        affects: Affects,
        wait: Duration,
        change: impl FnOnce(&rusqlite::Connection) -> Result<T>,
    ) -> Result<T> {
        let _permit = self.changes.try_acquire().map_err(|_| Error::Unavailable)?;
        let deadline = std::time::Instant::now() + wait;
        let _logs = match affects {
            Affects::Spans => None,
            _ => Some(
                self.logs
                    .exclude_commits(deadline)
                    .ok_or(Error::Unavailable)?,
            ),
        };
        let _spans = match affects {
            Affects::Logs => None,
            _ => Some(
                self.spans
                    .exclude_commits(deadline)
                    .ok_or(Error::Unavailable)?,
            ),
        };
        self.authority.write(change)
    }

    /// Change the grants of the service account with public id `account` in the
    /// tenant with public id `tenant`, and return the tenant's new policy revision.
    ///
    /// The caller needs `change:grants` on that tenant. The caller, its grant, the tenant, the account and the expected revision are
    /// checked in the transaction that makes the change. They are also checked
    /// before it, so that a request bound to fail does not hold up commits.
    ///
    /// Batches already accepted are not affected. After `Unavailable` the change
    /// was not made, unless the authority's own commit failed; repeating it is safe
    /// because the expected revision is then stale.
    ///
    /// Blocks like [`Self::order_change`].
    pub fn change_grants(
        &self,
        key: &Key,
        tenant: &str,
        account: &str,
        change: &GrantChange,
    ) -> Result<i64> {
        self.authority
            .check_grant_change(key, tenant, account, change)?;
        let apply = |db: &_| Authority::change_grants(db, key, tenant, account, change);
        let affects = match (
            change.names(AccountPermission::IngestLogs),
            change.names(AccountPermission::IngestSpans),
        ) {
            (true, true) => Affects::Both,
            (true, false) => Affects::Logs,
            (false, true) => Affects::Spans,
            // No commit depends on a right to read.
            (false, false) => return self.authority.write(apply),
        };
        self.order_change(affects, ORDER_WAIT, apply)
    }

    /// Disable the service account with public id `account` in the tenant with public id
    /// `tenant` for good, hold its batches, and return the tenant's policy revision.
    ///
    /// The caller needs `disable:service_accounts` on that tenant. It is decided and
    /// ordered against commits like [`Self::change_grants`], on both signals. Then, with
    /// the commits released, everything that is still stored for its credentials is held,
    /// as when each of them is revoked.
    ///
    /// `Unavailable` means that it was not disabled, or that it was and a batch may not be
    /// held yet. Such a batch is not sent either way, because the consumer checks its
    /// credential first. Repeating the request makes the change or finishes the holds,
    /// unless the failure has stopped that log. The next start finishes them in any case.
    ///
    /// Blocks like [`Self::order_change`], and then for as long as the writers take.
    pub fn disable_service_account(
        &self,
        key: &Key,
        tenant: &str,
        account: &str,
        expected_revision: i64,
    ) -> Result<i64> {
        let _permit = self
            .disables
            .try_acquire()
            .map_err(|_| Error::Unavailable)?;
        let kind = PrincipalKind::ServiceAccount;
        let before = self
            .authority
            .check_disable(key, tenant, kind, account, expected_revision)?;
        let done = match before {
            Some(done) => done,
            None => self.order_change(Affects::Both, ORDER_WAIT, |db| {
                Authority::disable(db, key, tenant, kind, account, expected_revision)
            })?,
        };
        // A signal that fails does not keep the other from being held.
        let mut failed = false;
        for (tenant, credential) in done.credentials {
            for log in [&self.logs, &self.spans] {
                failed |= log.hold_authority(tenant, credential).is_err();
            }
        }
        if failed {
            return Err(Error::Unavailable);
        }
        Ok(done.policy_revision)
    }

    /// Revoke a credential across both signals: durably mark it revoked (the
    /// commit guard bars any later commit), then authority-hold every
    /// committed batch of that credential so the data is preserved but never
    /// delivered. The position-free authority hold and the commit guard are
    /// serialised on each signal's writer thread, so no batch from the revoked
    /// credential can escape either rejected or held.
    pub fn revoke_and_hold(&self, key: &Key, tenant: &str, public_id: &str) -> Result<u64> {
        // Bound concurrent management revokes so a stalled writer cannot make
        // repeated revoke retries pin the shared blocking pool. The permit is
        // held for the whole (blocking) operation, including any wait on a
        // stalled writer, and is released only when it actually completes.
        let _permit = self
            .revokes
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Unavailable)?;
        // Durable revoke first: the commit guard rechecks every later commit,
        // so no new batch from this credential can commit after this point.
        let (tenant_id, credential_id) = self.authority.revoke(key, tenant, public_id)?;

        let held = self
            .logs
            .hold_authority(tenant_id, credential_id)
            .map_err(|_| Error::Internal)?;
        Ok(held
            + self
                .spans
                .hold_authority(tenant_id, credential_id)
                .map_err(|_| Error::Internal)?)
    }
}

fn log_open(e: observer_ingest_log::Error) -> Error {
    eprintln!("observe: open ingest log: {}", e.message);
    Error::Internal
}

/// Serve with a bounded connection semaphore, short header timeouts and no
/// keep-alive (one request per connection, matching v0.3).
pub async fn serve(listener: TcpListener, app: Arc<App>) -> Result<()> {
    let connections = Arc::new(Semaphore::new(app.cfg.max_connections.max(1)));
    loop {
        let permit = connections
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::Internal)?;
        let (stream, _) = listener.accept().await?;
        let app = app.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let service = service_fn(move |req| {
                let app = app.clone();
                async move { Ok::<_, Infallible>(handle(app, req).await) }
            });
            let mut http = http1::Builder::new();
            http.keep_alive(false)
                .max_buf_size(8192)
                .max_headers(32)
                .timer(TokioTimer::new())
                .header_read_timeout(Duration::from_secs(2));
            let _ = timeout(
                Duration::from_secs(10),
                http.serve_connection(TokioIo::new(stream), service),
            )
            .await;
        });
    }
}

async fn handle(app: Arc<App>, req: Request<Incoming>) -> Reply {
    let is_trace = req.uri().path() == "/v1/traces";
    let otlp = req.method() == Method::POST && (req.uri().path() == "/v1/logs" || is_trace);
    let is_json = req
        .headers()
        .get(header::CONTENT_TYPE)
        .is_some_and(|s| s.as_bytes().eq_ignore_ascii_case(JSON.as_bytes()));
    if req.uri().query().is_some() || req.headers().contains_key("x-scope-orgid") {
        return if otlp {
            otlp_error(Error::Invalid, is_json)
        } else {
            api_error(Error::Invalid)
        };
    }
    if otlp {
        let key = match Key::from_headers(req.headers()) {
            Ok(key) => key,
            Err(e) => return otlp_error(e, is_json),
        };
        if is_trace {
            ingest(app, key, req, is_json, Signal::Spans)
                .await
                .unwrap_or_else(|e| otlp_error(e, is_json))
        } else {
            ingest(app, key, req, is_json, Signal::Logs)
                .await
                .unwrap_or_else(|e| otlp_error(e, is_json))
        }
    } else {
        api(app, req, Instant::now())
            .await
            .unwrap_or_else(api_error)
    }
}

// ---------------------------------------------------------------------------
// Request reading and encoding checks
// ---------------------------------------------------------------------------

pub(crate) fn single<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>> {
    let mut values = headers.get_all(name).iter();
    let value = values
        .next()
        .map(|s| s.to_str().map_err(|_| Error::Invalid))
        .transpose()?;
    if values.next().is_some() {
        return Err(Error::Invalid);
    }
    Ok(value)
}

pub(crate) async fn body(
    req: Request<Incoming>,
    cap: usize,
    read_timeout: Duration,
) -> Result<Bytes> {
    if single(req.headers(), "content-length")?
        .is_some_and(|s| s.parse::<u64>().is_ok_and(|n| n > cap as u64))
    {
        return Err(Error::TooLarge);
    }
    let incoming = timeout(read_timeout, Limited::new(req.into_body(), cap).collect())
        .await
        .map_err(|_| Error::ReadTimeout)?;
    incoming.map(|r| r.to_bytes()).map_err(|e| {
        if e.is::<http_body_util::LengthLimitError>() {
            Error::TooLarge
        } else {
            Error::Invalid
        }
    })
}

fn encoding(req: &Request<Incoming>) -> Result<bool> {
    if !single(req.headers(), "content-type")?
        .is_some_and(|v| v.eq_ignore_ascii_case(PROTO) || v.eq_ignore_ascii_case(JSON))
    {
        return Err(Error::Media);
    }
    Ok(match single(req.headers(), "content-encoding")? {
        None => false,
        Some(v) if v.eq_ignore_ascii_case("identity") => false,
        Some(v) if v.eq_ignore_ascii_case("gzip") => true,
        _ => return Err(Error::Media),
    })
}

// ---------------------------------------------------------------------------
// Intake path
// ---------------------------------------------------------------------------

async fn ingest(
    app: Arc<App>,
    key: Key,
    req: Request<Incoming>,
    is_json: bool,
    signal: Signal,
) -> Result<Reply> {
    let action = match signal {
        Signal::Logs => Action::IngestLogs,
        Signal::Spans => Action::IngestSpans,
    };
    // Authorization is synchronous (SQLite + mutex): run it off the async
    // workers so a contended authority cannot stall the runtime.
    let authority = app.authority.clone();
    let grant = tokio::task::spawn_blocking(move || authority.authorize(&key, action))
        .await
        .map_err(|_| Error::Internal)??;
    let gzip = encoding(&req)?;
    let raw = body(req, app.cfg.limits.compressed_bytes, app.cfg.body_timeout).await?;
    let decoder = app
        .decoders
        .clone()
        .try_acquire_owned()
        .map_err(|_| Error::Unavailable)?;
    let app2 = app.clone();
    let grant2 = grant.clone();
    let prepared = tokio::task::spawn_blocking(move || {
        let _decoder = decoder;
        prepare(&raw, gzip, is_json, &grant2, &app2.cfg, signal)
    })
    .await
    .map_err(|_| Error::Internal)??;

    // An empty or all-rejected request commits nothing: never write a durable
    // empty batch. The response still carries accurate record-count headers.
    if prepared.accepted == 0 {
        return Ok(with_headers(
            ok_response(signal, prepared.rejected, is_json),
            prepared.accepted,
            prepared.rejected,
            0,
        ));
    }

    // Bound per-signal commit concurrency (503 on exhaustion), then reserve
    // tenant/global in-flight bytes (429/503). Both permits are moved into the
    // blocking closure so they are held until the durable append actually
    // finishes — even if this future is cancelled by the connection timeout.
    let commit_permit = match signal {
        Signal::Logs => app.logs_commit.clone().try_acquire_owned(),
        Signal::Spans => app.spans_commit.clone().try_acquire_owned(),
    }
    .map_err(|_| Error::Unavailable)?;
    let reservation = app
        .admission
        .enter(grant.tenant_id, prepared.payload.len())?;
    let batch = Batch {
        tenant: grant.tenant_id,
        credential: grant.credential_id,
        policy_version: grant.policy_version,
        n: prepared.accepted as u64,
        payload: prepared.payload,
    };
    match signal {
        Signal::Logs => {
            let log = app.logs.clone();
            tokio::task::spawn_blocking(move || {
                let _permit = commit_permit;
                let _reservation = reservation;
                log.append(batch)
            })
            .await
        }
        Signal::Spans => {
            let log = app.spans.clone();
            tokio::task::spawn_blocking(move || {
                let _permit = commit_permit;
                let _reservation = reservation;
                log.append(batch)
            })
            .await
        }
    }
    .map_err(|_| Error::Internal)?
    .map_err(map_log_error)?;

    Ok(with_headers(
        ok_response(signal, prepared.rejected, is_json),
        prepared.accepted,
        prepared.rejected,
        prepared.accepted,
    ))
}

/// Attach the accepted/rejected/durable record-count headers to a reply.
fn with_headers(mut resp: Reply, accepted: usize, rejected: usize, durable: usize) -> Reply {
    for (name, value) in [
        ("x-observe-accepted-records", accepted),
        ("x-observe-rejected-records", rejected),
        ("x-observe-durable-records", durable),
    ] {
        resp.headers_mut().insert(name, value.into());
    }
    resp
}

fn prepare(
    raw: &[u8],
    gzip: bool,
    json: bool,
    grant: &Grant,
    cfg: &Config,
    signal: Signal,
) -> Result<Prepared> {
    match signal {
        Signal::Logs => prepare_logs(raw, gzip, json, grant, &cfg.limits, &cfg.redaction),
        Signal::Spans => prepare_spans(
            raw,
            gzip,
            json,
            grant,
            &cfg.limits,
            &cfg.redaction,
            cfg.span_window_ns,
        ),
    }
}

// ---------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------

fn valid_id(bytes: &[u8], size: usize) -> bool {
    bytes.len() == size && bytes.iter().any(|&b| b != 0)
}

fn log_id_ok(id: &[u8], size: usize) -> bool {
    id.is_empty() || valid_id(id, size)
}

fn valid_log(r: &LogRecord) -> bool {
    r.time_unix_nano < i64::MAX as u64
        && r.observed_time_unix_nano < i64::MAX as u64
        && (0..=24).contains(&r.severity_number)
        && log_id_ok(&r.trace_id, 16)
        && log_id_ok(&r.span_id, 8)
        && (r.span_id.is_empty() || !r.trace_id.is_empty())
}

fn valid_span(s: &Span) -> bool {
    valid_id(&s.trace_id, 16)
        && valid_id(&s.span_id, 8)
        && (s.parent_span_id.is_empty() || valid_id(&s.parent_span_id, 8))
        && s.start_time_unix_nano > 0
        && s.end_time_unix_nano >= s.start_time_unix_nano
        && s.end_time_unix_nano < i64::MAX as u64
        && (0..=5).contains(&s.kind)
        && s.status
            .as_ref()
            .is_none_or(|status| (0..=2).contains(&status.code))
        && s.events
            .iter()
            .all(|e| e.time_unix_nano > 0 && e.time_unix_nano < i64::MAX as u64)
        && s.links
            .iter()
            .all(|link| valid_id(&link.trace_id, 16) && valid_id(&link.span_id, 8))
}

// ---------------------------------------------------------------------------
// Prepare: decode -> validate -> capture/redact -> envelope
// ---------------------------------------------------------------------------

fn prepare_logs(
    raw: &[u8],
    gzip: bool,
    json: bool,
    grant: &Grant,
    limits: &Limits,
    redaction: &RedactionConfig,
) -> Result<Prepared> {
    let request = otlp::logs(raw, gzip, json, limits)?;
    let full = grant.capture == Capture::Full;
    let mut accepted = 0usize;
    let mut rejected = 0usize;
    let mut statuses: Vec<CaptureStatus> = Vec::new();
    let mut out = ExportLogsServiceRequest::default();

    for mut rl in request.resource_logs {
        // Redaction runs in every capture mode, on every supported typed field,
        // before any persistence. Group-level hits (resource + schema URLs)
        // mark every record in that group.
        let mut group_redacted = capture::redact_resource(&mut rl.resource, redaction);
        group_redacted |= capture::redact_str(&mut rl.schema_url, redaction);
        let mut out_scopes = Vec::new();
        for mut sl in rl.scope_logs {
            let mut scope_redacted = group_redacted;
            scope_redacted |= capture::redact_scope(&mut sl.scope, redaction);
            scope_redacted |= capture::redact_str(&mut sl.schema_url, redaction);
            let mut out_records = Vec::new();
            for mut rec in sl.log_records {
                if !valid_log(&rec) {
                    rejected += 1;
                    continue;
                }
                let rec_redacted = scope_redacted | capture::redact_log(&mut rec, redaction);
                let status = if full {
                    if rec_redacted {
                        CaptureStatus::Redacted
                    } else {
                        CaptureStatus::Captured
                    }
                } else {
                    capture::withhold_log(&mut rec);
                    CaptureStatus::Withheld
                };
                accepted += 1;
                statuses.push(status);
                out_records.push(rec);
            }
            if out_records.is_empty() {
                continue;
            }
            out_scopes.push(ScopeLogs {
                scope: if full { sl.scope } else { None },
                log_records: out_records,
                schema_url: if full { sl.schema_url } else { String::new() },
            });
        }
        if out_scopes.is_empty() {
            continue;
        }
        out.resource_logs.push(ResourceLogs {
            resource: if full { rl.resource } else { None },
            scope_logs: out_scopes,
            schema_url: if full { rl.schema_url } else { String::new() },
        });
    }

    Ok(envelope(
        stored::SIGNAL_LOGS,
        accepted,
        rejected,
        statuses,
        out.encode_to_vec(),
    ))
}

fn prepare_spans(
    raw: &[u8],
    gzip: bool,
    json: bool,
    grant: &Grant,
    limits: &Limits,
    redaction: &RedactionConfig,
    span_window_ns: Option<u64>,
) -> Result<Prepared> {
    let request = otlp::traces(raw, gzip, json, limits)?;
    let full = grant.capture == Capture::Full;
    // Realtime window is the production default; `None` accepts synthetic
    // (benchmark) timestamps that are still positive, monotonic and bounded.
    let window = span_window_ns.map(|back| {
        let now = crate::now_ns() as u64;
        now.saturating_sub(back)..=now.saturating_add(600 * 1_000_000_000)
    });
    let mut accepted = 0usize;
    let mut rejected = 0usize;
    let mut statuses: Vec<CaptureStatus> = Vec::new();
    let mut out = ExportTraceServiceRequest::default();

    for mut rs in request.resource_spans {
        let mut group_redacted = capture::redact_resource(&mut rs.resource, redaction);
        group_redacted |= capture::redact_str(&mut rs.schema_url, redaction);
        let mut out_scopes = Vec::new();
        for mut ss in rs.scope_spans {
            let mut scope_redacted = group_redacted;
            scope_redacted |= capture::redact_scope(&mut ss.scope, redaction);
            scope_redacted |= capture::redact_str(&mut ss.schema_url, redaction);
            let mut out_spans = Vec::new();
            for mut span in ss.spans {
                if !valid_span(&span)
                    || window
                        .as_ref()
                        .is_some_and(|w| !w.contains(&span.start_time_unix_nano))
                {
                    rejected += 1;
                    continue;
                }
                let rec_redacted = scope_redacted | capture::redact_span(&mut span, redaction);
                let status = if full {
                    if rec_redacted {
                        CaptureStatus::Redacted
                    } else {
                        CaptureStatus::Captured
                    }
                } else {
                    capture::withhold_span(&mut span);
                    CaptureStatus::Withheld
                };
                accepted += 1;
                statuses.push(status);
                out_spans.push(span);
            }
            if out_spans.is_empty() {
                continue;
            }
            out_scopes.push(ScopeSpans {
                scope: if full { ss.scope } else { None },
                spans: out_spans,
                schema_url: if full { ss.schema_url } else { String::new() },
            });
        }
        if out_scopes.is_empty() {
            continue;
        }
        out.resource_spans.push(ResourceSpans {
            resource: if full { rs.resource } else { None },
            scope_spans: out_scopes,
            schema_url: if full { rs.schema_url } else { String::new() },
        });
    }

    Ok(envelope(
        stored::SIGNAL_SPANS,
        accepted,
        rejected,
        statuses,
        out.encode_to_vec(),
    ))
}

fn envelope(
    signal: u8,
    accepted: usize,
    rejected: usize,
    capture: Vec<CaptureStatus>,
    request: Vec<u8>,
) -> Prepared {
    Prepared {
        payload: stored::encode(&StoredBatch {
            signal,
            rejected: rejected as u64,
            capture,
            request,
        }),
        accepted,
        rejected,
    }
}

// ---------------------------------------------------------------------------
// Response encoding
// ---------------------------------------------------------------------------

pub(crate) fn reply(code: u16, media: &str, data: impl Into<Bytes>) -> Reply {
    let mut response = Response::builder()
        .status(code)
        .header(header::CONTENT_TYPE, media)
        .header(header::CACHE_CONTROL, "no-store");
    if matches!(code, 429 | 503) {
        response = response.header(header::RETRY_AFTER, "1");
    }
    response.body(Full::new(data.into())).unwrap()
}

pub(crate) fn json_reply(code: u16, v: Value) -> Reply {
    reply(code, JSON, v.to_string())
}

fn api_error(err: Error) -> Reply {
    let (code, outcome) = err.status();
    json_reply(code, json!({"outcome": outcome}))
}

#[derive(Message)]
struct RpcStatus {
    #[prost(string, tag = "2")]
    message: String,
}

fn otlp_error(err: Error, is_json: bool) -> Reply {
    let (code, message) = err.status();
    if is_json {
        json_reply(code, json!({"message": message}))
    } else {
        reply(
            code,
            PROTO,
            RpcStatus {
                message: message.into(),
            }
            .encode_to_vec(),
        )
    }
}

fn ok_response(signal: Signal, rejected: usize, is_json: bool) -> Reply {
    match signal {
        Signal::Logs => {
            if is_json {
                json_reply(
                    200,
                    if rejected == 0 {
                        json!({})
                    } else {
                        json!({"partialSuccess": {
                            "rejectedLogRecords": rejected.to_string(),
                            "errorMessage": REJECTION_REASON
                        }})
                    },
                )
            } else {
                reply(
                    200,
                    PROTO,
                    ExportLogsServiceResponse {
                        partial_success: (rejected != 0).then(|| ExportLogsPartialSuccess {
                            rejected_log_records: rejected as i64,
                            error_message: REJECTION_REASON.into(),
                        }),
                    }
                    .encode_to_vec(),
                )
            }
        }
        Signal::Spans => {
            if is_json {
                json_reply(
                    200,
                    if rejected == 0 {
                        json!({})
                    } else {
                        json!({"partialSuccess": {
                            "rejectedSpans": rejected.to_string(),
                            "errorMessage": REJECTION_REASON
                        }})
                    },
                )
            } else {
                reply(
                    200,
                    PROTO,
                    ExportTraceServiceResponse {
                        partial_success: (rejected != 0).then(|| ExportTracePartialSuccess {
                            rejected_spans: rejected as i64,
                            error_message: REJECTION_REASON.into(),
                        }),
                    }
                    .encode_to_vec(),
                )
            }
        }
    }
}

fn map_log_error(e: observer_ingest_log::Error) -> Error {
    use observer_ingest_log::ErrorKind::*;
    match e.kind {
        QuotaExceeded => Error::QuotaExceeded,
        TooLarge => Error::TooLarge,
        Rejected => Error::Unauthenticated,
        Overloaded | Full | Faulted | Io | Corrupt | Closed | CommitFailed | SyncFailed => {
            Error::Unavailable
        }
        AlreadyOpen | InvalidStartup | InvalidPosition => Error::Internal,
        // Attempt accounting never runs on the intake (append) path; a budget
        // miss is a transient capacity condition, a conflict is an invariant
        // violation that the client cannot fix.
        AttemptBudget => Error::Unavailable,
        Conflict => Error::Internal,
    }
}

pub(crate) async fn json_body<T: DeserializeOwned>(req: Request<Incoming>) -> Result<T> {
    if !single(req.headers(), "content-type")?.is_some_and(|s| s.eq_ignore_ascii_case(JSON))
        || single(req.headers(), "content-encoding")?.is_some()
    {
        return Err(Error::Media);
    }
    serde_json::from_slice(&body(req, 4096, Duration::from_secs(2)).await?)
        .map_err(|_| Error::Invalid)
}
