//! The private backend behind `observe`'s draft log reads (issue #86), over either pinned
//! log adapter. For synthetic logs in an operator's own trial only: it is no product
//! service, selects no engine and runs no agent.
//!
//! It answers the two requests of `OBSERVE_LOG_READ_SOCKET` on a Unix socket and nowhere
//! else. Whoever connects must be this user, and is then trusted with every tenant that
//! was [claimed](Claim). That keeps other users out. It does not keep out a process of the
//! same user, which can open the socket, the store and the authority alike.
//!
//! The tenant and ID of a row are the ones stamped into the stored record, never the ones
//! that were asked for, and every row the store returns is checked before any is used. That
//! finds a row that was filed or returned under the wrong tenant. It cannot find one that
//! was stamped wrongly.
//!
//! See `docs/implementation/p2-synthetic-log-swap.md`.

pub mod attempt;
#[cfg(test)]
mod diagnosis_tests;
pub mod inventory;
#[cfg(test)]
mod inventory_tests;
pub mod run;
#[cfg(test)]
mod start_tests;
#[cfg(test)]
mod tests;

use crate::clickhouse::encode_data;
use crate::contract::{
    Adapter, BatchId, Call, Data, Page, RecordId, Row, Signal, StoreError, StoredRow, TenantId,
    Window,
};
use crate::diagnosis::{watch, Exchange};
use crate::recovery::stamp;
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, header, server::conn::http1, service::service_fn, Request, Response};
use hyper_util::rt::TokioIo;
use observer_observe::consumer::{RECORD_ID_KEY, TRUSTED_TENANT_KEY};
use serde::Deserialize;
use serde_json::{json, Value as Json};
use sha2::{Digest, Sha256};
use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    fs::DirBuilder,
    io::ErrorKind,
    ops::Range,
    os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    rc::Rc,
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::UnixListener,
    sync::{oneshot, Semaphore},
    task::{spawn_local, JoinSet},
    time::{timeout, Instant},
};

/// All a store may hold of a claimed tenant lies within this, so that reading it finds
/// every version of a log.
pub const EPOCH_NS: u64 = 3 * 3_600 * 1_000_000_000;
/// Most logs of one tenant there.
const EPOCH_ROWS: usize = 512;
/// Most rows read to see whether a log has one version.
const VERSIONS: usize = 8;
/// The caller's own limits.
const WINDOW_NS: u64 = 3_600 * 1_000_000_000;
const LOGS: usize = 100;

/// Lookups in the store at one time. There is no queue.
const READS: usize = 4;
const CONNECTIONS: usize = 8;
const REQUEST_BYTES: usize = 4096;
const REPLY_BYTES: usize = 64 * 1024;
const RECORD_BYTES: usize = 8 * 1024;
/// What the store is given for one of the at most two reads of a lookup.
const READ_TIME: Duration = Duration::from_millis(600);
/// When the caller gets its answer at the latest: before it gives up, after two seconds.
const ANSWER_TIME: Duration = Duration::from_millis(1500);
const CONNECTION_TIME: Duration = Duration::from_secs(3);

/// The directories of one trial: one authority, and the one store filled under it. Always
/// new, so that neither can meet the other's past. They keep files apart and other users
/// out. They are no barrier to a process of this user.
pub struct Root(PathBuf);

impl Root {
    /// Refuses a path where there is anything, also a link.
    pub fn create(path: &Path) -> Result<Self> {
        ensure!(path.is_absolute(), "the trial directory must be absolute");
        let root = Root(path.to_owned());
        for new in [path, &root.socket_directory()] {
            DirBuilder::new()
                .mode(0o700)
                .create(new)
                .with_context(|| format!("creating {}", new.display()))?;
        }
        Ok(root)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    /// Made by the authority.
    pub fn authority(&self) -> PathBuf {
        self.0.join("authority")
    }

    /// Made by the store's harness, which refuses one that exists.
    pub fn store(&self) -> PathBuf {
        self.0.join("store")
    }

    fn socket_directory(&self) -> PathBuf {
        self.0.join("socket")
    }

    pub fn socket(&self) -> PathBuf {
        self.socket_directory().join("logs")
    }
}

/// A store that held nothing of any tenant of the authority it now belongs to, and since
/// then got only what [`Claim::seed`] lets through.
pub struct Claim<A: 'static> {
    adapter: &'static A,
    epoch: Range<u64>,
    tenants: Vec<TenantId>,
}

impl<A: Adapter> Claim<A> {
    /// `tenants` are all that the authority has; nobody else's logs can be asked for. A
    /// store that already holds logs of one is refused: they were written under another
    /// authority, where the same name was another tenant.
    pub async fn new(
        adapter: &'static A,
        start_ns: u64,
        tenants: Vec<TenantId>,
    ) -> Result<Claim<A>> {
        let end = start_ns.checked_add(EPOCH_NS).context("epoch")?;
        let window = Window {
            start_ns,
            end_ns: end,
        };
        for tenant in &tenants {
            let page = adapter
                .time_range(Call::new(tenant), Signal::Logs, window, 1)
                .await?;
            ensure!(
                page.rows.is_empty() && !page.truncated,
                "the store already holds logs of {}",
                tenant.as_str()
            );
        }
        Ok(Claim {
            adapter,
            epoch: start_ns..end,
            tenants,
        })
    }

    /// Write logs as the stamping consumer would, and only ones that reads can find and
    /// judge: of a claimed tenant, stamped, small, and inside the epoch.
    pub async fn seed(&self, tenant: &TenantId, batch: &BatchId, rows: &[Row]) -> Result<()> {
        ensure!(self.tenants.contains(tenant), "the tenant is not claimed");
        for row in rows {
            let time = row.data.time_ns();
            ensure!(self.epoch.contains(&time), "a log outside the epoch");
            ensure!(
                stamps(&row.data) == Some((tenant.as_str(), row.id.as_str())),
                "a log without its own stamps"
            );
            ensure!(
                encode_data(&row.data).len() <= RECORD_BYTES,
                "a log over the size limit"
            );
        }
        self.adapter.write(Call::new(tenant), batch, rows).await?;
        Ok(())
    }

    /// The same store seen through a wrapper of its adapter, for negative controls.
    fn through<B: Adapter>(&self, adapter: &'static B) -> Claim<B> {
        Claim {
            adapter,
            epoch: self.epoch.clone(),
            tenants: self.tenants.clone(),
        }
    }
}

/// The tenant and ID that were stored in a log, if it has exactly one of each.
fn stamps(data: &Data) -> Option<(&str, &str)> {
    let Data::Log(log) = data else { return None };
    let attributes = &log.record.attributes;
    let tenant = stamp(attributes, TRUSTED_TENANT_KEY).ok()?;
    Some((tenant, stamp(attributes, RECORD_ID_KEY).ok()?))
}

/// Why there is no answer. The caller only learns that there is none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// Not one of the two requests, or beyond their limits.
    Request,
    /// The tenant was not claimed.
    UnknownTenant,
    /// Too many lookups, including ones whose caller has left.
    Busy,
    /// The store returned a log that is stamped with another tenant.
    ForeignTenant,
    /// The store returned a log whose stamps are missing, repeated or not its own ID.
    Unstamped,
    /// The store returned logs that were not asked for, or too many.
    Unasked,
    /// The tenant has more logs than can be searched for other versions.
    TooMany,
    /// The store ended a read at its limit.
    StoreLimit,
    /// The store failed in any other way.
    Store,
    /// The store took too long in all.
    Late,
    /// The reply would be too long.
    TooLong,
}

/// Which read of a lookup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Read {
    /// The logs of the window that was asked for.
    Page,
    /// All of the tenant's epoch, for other versions.
    Epoch,
    /// One log by its ID, in the epoch.
    Record,
}

/// The latest read of one lookup, as far as it got.
#[derive(Default)]
struct Progress {
    /// Which, since when, and how long it took and how it failed, once it has ended.
    read: Cell<Option<(Read, Instant)>>,
    ended: Cell<Option<(Duration, Option<&'static str>)>>,
    exchange: Rc<Cell<Exchange>>,
}

impl Progress {
    /// For the operator's terminal when a lookup is refused: fixed words and numbers only.
    fn describe(&self, started: Instant) -> Option<String> {
        let (read, since) = self.read.get()?;
        let (took, result) = match self.ended.get() {
            Some((took, error)) => (took, error.unwrap_or("Ok")),
            None => (since.elapsed(), "pending"),
        };
        Some(format!(
            "lookup_ms={} read={read:?} read_ms={} result={result} {}",
            started.elapsed().as_millis(),
            took.as_millis(),
            self.exchange.get(),
        ))
    }
}

fn kind(error: &StoreError) -> &'static str {
    match error {
        StoreError::Unsupported(_) => "Unsupported",
        StoreError::Invalid(_) => "Invalid",
        StoreError::Unavailable(_) => "Unavailable",
        StoreError::Refused { .. } => "Refused",
        StoreError::TimedOut => "TimedOut",
        StoreError::Indeterminate(_) => "Indeterminate",
        StoreError::Corrupt(_) => "Corrupt",
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RangeRequest {
    tenant: String,
    start_ns: u64,
    end_ns: u64,
    limit: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordRequest {
    tenant: String,
    id: String,
    time_ns: u64,
}

enum Wanted {
    Range { window: Range<u64>, limit: usize },
    Record { id: RecordId, time_ns: u64 },
}

/// What there is to say about a tenant's logs.
struct Found {
    rows: Vec<Json>,
    truncated: bool,
    withheld: bool,
}

/// A digest of everything stored about a log.
fn version(row: &StoredRow) -> String {
    let mut hash = Sha256::new();
    hash.update(row.time_ns.to_be_bytes());
    hash.update(encode_data(&row.data));
    hash.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

/// A checked log as the caller gets it. `None` if it has no event time of its own, because
/// the adapters then file it under the time it was observed, or a severity that OTLP does
/// not have.
fn describe(row: &StoredRow) -> Option<Json> {
    let (tenant, id) = stamps(&row.data)?;
    let Data::Log(log) = &row.data else {
        return None;
    };
    let severity = log.record.severity_number;
    (log.record.time_unix_nano != 0 && (0..=24).contains(&severity)).then(|| {
        json!({"tenant": tenant, "id": id, "time_ns": row.time_ns, "severity": severity,
            "version": version(row)})
    })
}

struct Reader<A: 'static> {
    claim: Claim<A>,
    read_time: Duration,
    permits: Arc<Semaphore>,
    refusal: Cell<Option<Refusal>>,
    /// What the refused lookup last read, if it read.
    diagnosis: Cell<Option<String>>,
    /// Who may connect: the user that owns the socket, so this one.
    peer: Cell<u32>,
}

impl<A: Adapter> Reader<A> {
    /// One read, and every row of it checked, before the caller looks at any.
    async fn read(
        &self,
        tenant: &TenantId,
        id: Option<&RecordId>,
        window: &Range<u64>,
        limit: usize,
        progress: &Progress,
        read: Read,
    ) -> Result<Page, Refusal> {
        let call = Call::within(tenant, self.read_time);
        let span = Window {
            start_ns: window.start,
            end_ns: window.end,
        };
        let (adapter, logs) = (self.claim.adapter, Signal::Logs);
        let began = Instant::now();
        progress.read.set(Some((read, began)));
        progress.ended.set(None);
        let page = watch(progress.exchange.clone(), async {
            match id {
                None => adapter.time_range(call, logs, span, limit).await,
                Some(id) => adapter.record(call, logs, id, span, limit).await,
            }
        })
        .await;
        let error = page.as_ref().err().map(kind);
        progress.ended.set(Some((began.elapsed(), error)));
        let page = page.map_err(|error| match error {
            StoreError::TimedOut => Refusal::StoreLimit,
            _ => Refusal::Store,
        })?;
        for row in &page.rows {
            let (stamped, own) = stamps(&row.data).ok_or(Refusal::Unstamped)?;
            if stamped != tenant.as_str() {
                return Err(Refusal::ForeignTenant);
            }
            if own != row.id.as_str() {
                return Err(Refusal::Unstamped);
            }
            if !window.contains(&row.time_ns) || id.is_some_and(|id| *id != row.id) {
                return Err(Refusal::Unasked);
            }
        }
        if page.rows.len() > limit {
            return Err(Refusal::Unasked);
        }
        Ok(page)
    }

    async fn look_up(
        &self,
        tenant: &TenantId,
        wanted: Wanted,
        started: Instant,
        progress: &Progress,
    ) -> Result<Found, Refusal> {
        let epoch = &self.claim.epoch;
        match wanted {
            Wanted::Range { window, limit } => {
                // There is nothing outside the epoch, and not every store takes any time.
                let window = window.start.max(epoch.start)..window.end.min(epoch.end);
                let page = match window.is_empty() {
                    true => Page::default(),
                    false => {
                        self.read(tenant, None, &window, limit, progress, Read::Page)
                            .await?
                    }
                };
                if started.elapsed() >= ANSWER_TIME {
                    return Err(Refusal::Late);
                }
                // Also for an empty window, so that a store that is down is not an empty
                // answer. And last, so that it has what was written meanwhile.
                let all = self
                    .read(tenant, None, epoch, EPOCH_ROWS, progress, Read::Epoch)
                    .await?;
                if all.truncated {
                    return Err(Refusal::TooMany);
                }
                let mut versions: BTreeMap<&RecordId, BTreeSet<String>> = BTreeMap::new();
                for row in &all.rows {
                    versions.entry(&row.id).or_default().insert(version(row));
                }
                let mut found = Found {
                    rows: Vec::new(),
                    truncated: page.truncated,
                    withheld: false,
                };
                let mut seen = BTreeSet::new();
                for row in page.rows.iter().filter(|row| seen.insert(&row.id)) {
                    let only = versions.get(&row.id) == Some(&BTreeSet::from([version(row)]));
                    match describe(row).filter(|_| only) {
                        Some(log) => found.rows.push(log),
                        None => found.withheld = true,
                    }
                }
                Ok(found)
            }
            Wanted::Record { id, time_ns } => {
                let page = self
                    .read(tenant, Some(&id), epoch, VERSIONS, progress, Read::Record)
                    .await?;
                let versions: BTreeSet<String> = page.rows.iter().map(version).collect();
                let log = page.rows.first().and_then(describe);
                let sound = versions.len() == 1 && !page.truncated && log.is_some();
                let here = page.rows.first().is_some_and(|row| row.time_ns == time_ns);
                Ok(Found {
                    rows: log.into_iter().filter(|_| sound && here).collect(),
                    truncated: false,
                    withheld: !sound && !page.rows.is_empty(),
                })
            }
        }
    }

    async fn parse(&self, request: Request<Incoming>) -> Result<(TenantId, Wanted), Refusal> {
        let range = match request.uri().to_string().as_str() {
            "/draft/v1/logs/range" => true,
            "/draft/v1/logs/record" => false,
            _ => return Err(Refusal::Request),
        };
        let media = request.headers().get(header::CONTENT_TYPE);
        if request.method() != "POST" || media.is_none_or(|m| m != "application/json") {
            return Err(Refusal::Request);
        }
        let body = Limited::new(request.into_body(), REQUEST_BYTES)
            .collect()
            .await
            .map_err(|_| Refusal::Request)?
            .to_bytes();
        let (tenant, wanted) = if range {
            let r: RangeRequest = serde_json::from_slice(&body).map_err(|_| Refusal::Request)?;
            let length = r.end_ns.checked_sub(r.start_ns);
            if !length.is_some_and(|n| (1..=WINDOW_NS).contains(&n))
                || !(1..=LOGS).contains(&r.limit)
            {
                return Err(Refusal::Request);
            }
            let (window, limit) = (r.start_ns..r.end_ns, r.limit);
            (r.tenant, Wanted::Range { window, limit })
        } else {
            let r: RecordRequest = serde_json::from_slice(&body).map_err(|_| Refusal::Request)?;
            let (id, time_ns) = (RecordId::new(r.id), r.time_ns);
            let id = id.map_err(|_| Refusal::Request)?;
            (r.tenant, Wanted::Record { id, time_ns })
        };
        let tenant = self.claim.tenants.iter().find(|t| t.as_str() == tenant);
        Ok((tenant.ok_or(Refusal::UnknownTenant)?.clone(), wanted))
    }

    async fn answer(
        self: &Rc<Self>,
        request: Request<Incoming>,
        started: Instant,
        progress: &Rc<Progress>,
    ) -> Result<String, Refusal> {
        let (tenant, wanted) = self.parse(request).await?;
        let permit = self.permits.clone().try_acquire_owned();
        let permit = permit.map_err(|_| Refusal::Busy)?;
        // On its own, so that the permit lasts as long as the work and not only as long as
        // somebody waits for it. The adapter ends it: it bounds each exchange.
        let (to, found) = oneshot::channel();
        let (reader, of) = (self.clone(), tenant.clone());
        let progress = progress.clone();
        spawn_local(async move {
            let found = reader.look_up(&of, wanted, started, &progress).await;
            drop(permit);
            let _ = to.send(found);
        });
        let left = ANSWER_TIME.saturating_sub(started.elapsed());
        let found = timeout(left, found).await.map_err(|_| Refusal::Late)?;
        let found = found.map_err(|_| Refusal::Store)??;
        let reply = json!({"tenant": tenant.as_str(), "rows": found.rows,
            "truncated": found.truncated, "withheld": found.withheld})
        .to_string();
        if reply.len() > REPLY_BYTES {
            return Err(Refusal::TooLong);
        }
        Ok(reply)
    }

    async fn respond(
        self: Rc<Self>,
        request: Request<Incoming>,
    ) -> Result<Response<Full<Bytes>>, Infallible> {
        let (started, progress) = (Instant::now(), Rc::default());
        let (status, body) = match self.answer(request, started, &progress).await {
            Ok(body) => (200, body),
            Err(refusal) => {
                let diagnosis = progress.describe(started);
                let read = diagnosis.as_deref().unwrap_or("no read");
                eprintln!("log reads: refused: {refusal:?}; {read}");
                self.refusal.set(Some(refusal));
                self.diagnosis.set(diagnosis);
                (
                    if refusal == Refusal::Request {
                        400
                    } else {
                        503
                    },
                    "{}".into(),
                )
            }
        };
        Ok(Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(body)))
            .expect("fixed response"))
    }
}

/// A running reader. Dropping it takes its socket away.
pub struct Service<A: 'static> {
    reader: Rc<Reader<A>>,
    socket: PathBuf,
    _accepting: JoinSet<()>,
}

impl<A: Adapter> Service<A> {
    /// Serve `claim` at [`Root::socket`]. Needs a [`tokio::task::LocalSet`].
    pub fn start(claim: Claim<A>, root: &Root) -> Result<Self> {
        Self::start_within(claim, root, READ_TIME)
    }

    fn start_within(claim: Claim<A>, root: &Root, read_time: Duration) -> Result<Self> {
        let directory = std::fs::symlink_metadata(root.socket_directory())?;
        ensure!(
            directory.is_dir() && directory.mode() & 0o077 == 0,
            "the socket's directory is not private"
        );
        let socket = root.socket();
        // Binding refuses a path that is taken, but macOS follows a link that leads nowhere.
        let taken = std::fs::symlink_metadata(&socket);
        ensure!(
            taken.is_err_and(|e| e.kind() == ErrorKind::NotFound),
            "something is at the socket's path"
        );
        let listener = UnixListener::bind(&socket).context("binding the socket")?;
        std::fs::set_permissions(&socket, PermissionsExt::from_mode(0o600))?;
        // The socket is this process's, so its owner is this user.
        let owner = std::fs::symlink_metadata(&socket)?.uid();
        ensure!(directory.uid() == owner, "the directory is another user's");
        let reader = Rc::new(Reader {
            claim,
            read_time,
            permits: Arc::new(Semaphore::new(READS)),
            refusal: Cell::new(None),
            diagnosis: Cell::new(None),
            peer: Cell::new(owner),
        });
        let shared = reader.clone();
        let mut accepting = JoinSet::new();
        accepting.spawn_local(async move {
            let mut connections = JoinSet::new();
            while let Ok((stream, _)) = listener.accept().await {
                while connections.try_join_next().is_some() {}
                if connections.len() >= CONNECTIONS
                    || !stream
                        .peer_cred()
                        .is_ok_and(|p| p.uid() == shared.peer.get())
                {
                    continue;
                }
                let reader = shared.clone();
                connections.spawn_local(async move {
                    let connection = http1::Builder::new()
                        .keep_alive(false)
                        .max_buf_size(8192)
                        .serve_connection(
                            TokioIo::new(stream),
                            service_fn(|request| reader.clone().respond(request)),
                        );
                    let _ = timeout(CONNECTION_TIME, connection).await;
                });
            }
        });
        Ok(Service {
            reader,
            socket,
            _accepting: accepting,
        })
    }

    /// The last refusal since this was asked.
    fn refusal(&self) -> Option<Refusal> {
        self.reader.refusal.take()
    }

    /// The last refusal and what it last read.
    fn why(&self) -> (Option<Refusal>, Option<String>) {
        (self.refusal(), self.reader.diagnosis.take())
    }
}

impl<A> Drop for Service<A> {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.socket);
    }
}
