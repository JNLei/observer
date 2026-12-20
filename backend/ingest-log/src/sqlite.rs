//! SQLite-backed [`IngestLog`] (WAL, `synchronous=FULL`).
//!
//! One writer thread owns the single write connection; `append`, `retire` and
//! `checkpoint` join bounded group commits. Reads use separate WAL read
//! connections so a long reader never blocks the writer (and vice versa). WAL
//! checkpoints are throttled by policy and are separate from ACK.

use std::fs::{self, File, OpenOptions as FsOpenOptions};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection, ErrorCode, Transaction, TransactionBehavior};
use sha2::{Digest, Sha256};

use crate::failpoint::{self, Failpoint, FailpointConfig};
use crate::{
    Appended, Batch, BatchState, CommitGuard, DurabilityClass, Error, ErrorKind, IngestLog,
    Position, Result, Stats, StoredBatch, TenantId, TenantStats,
};

/// Minimum linked SQLite version (WAL-reset fix and the WAL contract used here).
const MIN_SUPPORTED_SQLITE: &str = "3.51.3";
const FORMAT_VERSION: i64 = 1;
const READ_TIMEOUT: Duration = Duration::from_secs(5);

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS batches (
    pos INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant INTEGER NOT NULL,
    tenant_seq INTEGER NOT NULL,
    batch_id BLOB NOT NULL UNIQUE,
    credential INTEGER NOT NULL,
    policy_version INTEGER NOT NULL,
    ingested_ns INTEGER NOT NULL,
    n INTEGER NOT NULL,
    sha256 BLOB NOT NULL,
    payload BLOB NOT NULL,
    state INTEGER NOT NULL DEFAULT 0,
    UNIQUE(tenant, tenant_seq)
);
CREATE TABLE IF NOT EXISTS dispositions (
    pos INTEGER NOT NULL,
    ordinal INTEGER NOT NULL,
    reason INTEGER NOT NULL,
    at_ns INTEGER NOT NULL,
    PRIMARY KEY(pos, ordinal)
);
CREATE TABLE IF NOT EXISTS checkpoints (
    consumer TEXT NOT NULL,
    pos INTEGER NOT NULL,
    updated_ns INTEGER NOT NULL,
    PRIMARY KEY(consumer)
);
CREATE TABLE IF NOT EXISTS tenant_usage (
    tenant INTEGER PRIMARY KEY,
    bytes INTEGER NOT NULL DEFAULT 0,
    seq INTEGER NOT NULL DEFAULT 0
);
"#;

const RETIRE_SQL: &str = "DELETE FROM batches WHERE pos <= ?1 AND state != 1";
const CHECKPOINT_SQL: &str = "INSERT INTO checkpoints(consumer, pos, updated_ns) VALUES (?1, ?2, ?3) \
    ON CONFLICT(consumer) DO UPDATE SET pos = MAX(pos, excluded.pos), updated_ns = excluded.updated_ns";
const READ_SQL: &str = "SELECT pos, tenant, tenant_seq, batch_id, credential, policy_version, \
    ingested_ns, n, sha256, state, payload FROM batches WHERE pos >= ?1 ORDER BY pos ASC";

/// Options for [`SqliteLog::open`].
pub struct OpenOptions {
    /// Minimum acceptable linked SQLite version (`"3.51.3"`).
    pub min_sqlite_version: String,
    /// Group commit count bound (default 256).
    pub group_max_requests: usize,
    /// Group commit byte bound (default 4 MiB).
    pub group_max_bytes: usize,
    /// Group commit time bound (default 5 ms).
    pub group_linger: Duration,
    /// WAL checkpoint threshold; `0` checkpoints every group commit (default
    /// 8 MiB). A configured `max_pages` also forces per-commit checkpoints.
    pub wal_checkpoint_bytes: u64,
    /// `PRAGMA max_page_count` page cap (default none).
    pub max_pages: Option<u32>,
    /// Global byte quota across tenants (default none).
    pub global_byte_quota: Option<u64>,
    /// Per-tenant byte quota (default none).
    pub tenant_byte_quota: Option<u64>,
    /// Expected owner UID; default the process effective UID.
    pub expected_owner_uid: Option<u32>,
    /// Reject a database whose file mode exposes group/other bits.
    pub require_private_mode: bool,
    /// Pre-commit credential recheck (I3 revocation seam).
    pub commit_guard: Arc<dyn CommitGuard>,
    /// Failpoint configuration (test only; no-op unless `failpoints` enabled).
    #[doc(hidden)]
    pub failpoint: Option<FailpointConfig>,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self {
            min_sqlite_version: MIN_SUPPORTED_SQLITE.to_string(),
            group_max_requests: 256,
            group_max_bytes: 4 * 1024 * 1024,
            group_linger: Duration::from_millis(5),
            wal_checkpoint_bytes: 8 * 1024 * 1024,
            max_pages: None,
            global_byte_quota: None,
            tenant_byte_quota: None,
            expected_owner_uid: None,
            require_private_mode: true,
            commit_guard: Arc::new(crate::AllowAll),
            failpoint: None,
        }
    }
}

enum Command {
    Append(AppendRequest),
    Retire {
        position: Position,
        reply: mpsc::Sender<Result<u64>>,
    },
    Hold {
        position: Position,
        reply: mpsc::Sender<Result<u64>>,
    },
    Checkpoint {
        consumer: String,
        position: Position,
        reply: mpsc::Sender<Result<()>>,
    },
}

struct AppendRequest {
    batch: Batch,
    reply: mpsc::Sender<Result<Appended>>,
}

impl Command {
    fn payload_bytes(&self) -> usize {
        match self {
            Command::Append(a) => a.batch.payload.len(),
            _ => 0,
        }
    }
}

enum Prep {
    OkAppend(Appended),
    Reject(Error),
    OkRetire(u64),
    OkHold(u64),
    OkCheckpoint,
}

/// Shared state between the [`SqliteLog`] handle and the writer thread.
struct Inner {
    path: PathBuf,
    _lock_file: File,
    committed: AtomicU64,
    syncs: AtomicU64,
    faulted: AtomicBool,
    barrier: RwLock<()>,
    group_max_requests: usize,
    group_max_bytes: usize,
    group_linger: Duration,
    wal_checkpoint_bytes: u64,
    max_pages: Option<u32>,
    tenant_byte_quota: Option<u64>,
    global_byte_quota: Option<u64>,
    commit_guard: Arc<dyn CommitGuard>,
    failpoint: Option<FailpointConfig>,
}

/// SQLite [`IngestLog`].
pub struct SqliteLog {
    inner: Arc<Inner>,
    sender: Option<mpsc::Sender<Command>>,
    writer: Option<std::thread::JoinHandle<()>>,
}

impl std::fmt::Debug for SqliteLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteLog")
            .field("path", &self.inner.path)
            .field("committed", &self.inner.committed.load(Ordering::SeqCst))
            .field("faulted", &self.inner.faulted.load(Ordering::SeqCst))
            .finish()
    }
}

impl Drop for SqliteLog {
    fn drop(&mut self) {
        // Close the channel so the writer drains and exits, then wait for it
        // to close the database connection before releasing the lock file.
        self.sender.take();
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
    }
}

impl SqliteLog {
    /// Open (or create) a log at `path`, validating the environment and
    /// spawning the single writer thread.
    pub fn open(path: &Path, options: &OpenOptions) -> Result<SqliteLog> {
        let lock_path = sidecar_path(path, ".lock");
        let lock_file = FsOpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(|e| Error::io(format!("open lock file {}: {e}", lock_path.display())))?;
        let rc = unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            return Err(Error::new(
                ErrorKind::AlreadyOpen,
                format!("database already open: {err}"),
            ));
        }

        let existed = path.exists();
        if !existed {
            let _ = FsOpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
                .map_err(|e| Error::io(format!("create {}: {e}", path.display())))?;
        }
        validate_file(path, options)?;

        let conn = Connection::open(path).map_err(Error::from_sqlite)?;
        // The single writer never contends for the write lock. Keep the
        // writer busy_timeout at zero so a WAL TRUNCATE checkpoint returns
        // SQLITE_BUSY immediately when a long reader pins the WAL, rather
        // than blocking the writer (and therefore appends) for the timeout.
        conn.busy_timeout(Duration::ZERO)
            .map_err(Error::from_sqlite)?;

        let ver: String = conn
            .query_row("SELECT sqlite_version()", [], |r| r.get(0))
            .map_err(Error::from_sqlite)?;
        if version_less_than(&ver, &options.min_sqlite_version) {
            return Err(Error::new(
                ErrorKind::InvalidStartup,
                format!(
                    "SQLite version {ver} is older than required {}",
                    options.min_sqlite_version
                ),
            ));
        }

        if existed {
            // An existing database must already be in WAL mode; do not
            // silently convert a database opened in a weaker journal mode.
            let jm: String = conn
                .query_row("PRAGMA journal_mode", [], |r| r.get(0))
                .map_err(Error::from_sqlite)?;
            if !jm.eq_ignore_ascii_case("wal") {
                return Err(Error::new(
                    ErrorKind::InvalidStartup,
                    format!("journal_mode is '{jm}', expected wal"),
                ));
            }
        } else {
            conn.execute_batch("PRAGMA journal_mode=WAL;")
                .map_err(Error::from_sqlite)?;
            let jm: String = conn
                .query_row("PRAGMA journal_mode", [], |r| r.get(0))
                .map_err(Error::from_sqlite)?;
            if !jm.eq_ignore_ascii_case("wal") {
                return Err(Error::new(
                    ErrorKind::InvalidStartup,
                    format!("journal_mode is '{jm}', expected wal"),
                ));
            }
        }

        conn.execute_batch("PRAGMA synchronous=FULL;")
            .map_err(Error::from_sqlite)?;
        let sync: i64 = conn
            .query_row("PRAGMA synchronous", [], |r| r.get(0))
            .map_err(Error::from_sqlite)?;
        if sync != 2 {
            return Err(Error::new(
                ErrorKind::InvalidStartup,
                format!("synchronous is {sync}, expected 2 (FULL)"),
            ));
        }

        #[cfg(target_os = "macos")]
        conn.execute_batch("PRAGMA fullfsync=ON;")
            .map_err(Error::from_sqlite)?;

        if let Some(p) = options.max_pages {
            conn.execute_batch(&format!("PRAGMA max_page_count={p};"))
                .map_err(Error::from_sqlite)?;
        }

        conn.execute_batch(SCHEMA_SQL).map_err(Error::from_sqlite)?;
        let existing: Option<i64> = conn
            .query_row(
                "SELECT value FROM meta WHERE key='format_version'",
                [],
                |r| r.get::<_, String>(0),
            )
            .ok()
            .map(|s| s.parse().unwrap_or(-1));
        match existing {
            None => {
                conn.execute(
                    "INSERT INTO meta(key, value) VALUES('format_version', ?1)",
                    params![FORMAT_VERSION.to_string()],
                )
                .map_err(Error::from_sqlite)?;
            }
            Some(v) if v != FORMAT_VERSION => {
                return Err(Error::new(
                    ErrorKind::InvalidStartup,
                    format!("unsupported format_version {v}, expected {FORMAT_VERSION}"),
                ));
            }
            Some(_) => {}
        }

        // Initialize the committed watermark from the true last position so it
        // is monotonic across reopen.
        let max_pos: i64 = conn
            .query_row("SELECT COALESCE(MAX(pos),0) FROM batches", [], |r| r.get(0))
            .unwrap_or(0);

        let (sender, receiver) = mpsc::channel();
        let inner = Arc::new(Inner {
            path: path.to_path_buf(),
            _lock_file: lock_file,
            committed: AtomicU64::new(max_pos as u64),
            syncs: AtomicU64::new(0),
            faulted: AtomicBool::new(false),
            barrier: RwLock::new(()),
            group_max_requests: options.group_max_requests.max(1),
            group_max_bytes: options.group_max_bytes.max(1),
            group_linger: options.group_linger,
            wal_checkpoint_bytes: options.wal_checkpoint_bytes,
            max_pages: options.max_pages,
            tenant_byte_quota: options.tenant_byte_quota,
            global_byte_quota: options.global_byte_quota,
            commit_guard: options.commit_guard.clone(),
            failpoint: options.failpoint.clone(),
        });

        let writer_inner = inner.clone();
        let writer = std::thread::Builder::new()
            .name("ingest-log-writer".into())
            .spawn(move || writer_main(conn, receiver, writer_inner))
            .map_err(|e| Error::io(format!("spawn writer thread: {e}")))?;

        Ok(SqliteLog {
            inner,
            sender: Some(sender),
            writer: Some(writer),
        })
    }

    fn send(&self, cmd: Command) -> Result<()> {
        self.sender
            .as_ref()
            .ok_or_else(|| Error::new(ErrorKind::Closed, "writer closed"))?
            .send(cmd)
            .map_err(|_| Error::new(ErrorKind::Closed, "writer closed"))
    }

    /// Shared side of the commit/revoke lock. I3 holds this across its
    /// recheck-and-commit and [`SqliteLog::revoke_barrier`] across revocation.
    pub fn commit_barrier(&self) -> RwLockReadGuard<'_, ()> {
        self.inner
            .barrier
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Exclusive side of the commit/revoke lock (I3 revocation).
    pub fn revoke_barrier(&self) -> RwLockWriteGuard<'_, ()> {
        self.inner
            .barrier
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Mark batches up to `position` as held (retained, never retired).
    /// Exposed for the I3 revocation hold; goes through the writer.
    pub fn hold(&self, position: Position) -> Result<u64> {
        let (reply, rx) = mpsc::channel();
        self.send(Command::Hold { position, reply })?;
        rx.recv()
            .map_err(|_| Error::new(ErrorKind::Closed, "writer closed"))?
    }

    /// Open a fresh WAL read connection (long-reader tests, low-level reads).
    #[doc(hidden)]
    pub fn read_connection(&self) -> Result<Connection> {
        let conn = Connection::open(&self.inner.path).map_err(Error::from_sqlite)?;
        conn.busy_timeout(READ_TIMEOUT)
            .map_err(Error::from_sqlite)?;
        conn.execute_batch("PRAGMA query_only=ON;")
            .map_err(Error::from_sqlite)?;
        Ok(conn)
    }

    fn wal_path(&self) -> PathBuf {
        sidecar_path(&self.inner.path, "-wal")
    }

    fn wal_bytes(&self) -> u64 {
        fs::metadata(self.wal_path()).map(|m| m.len()).unwrap_or(0)
    }
}

impl IngestLog for SqliteLog {
    fn append(&self, batch: Batch) -> Result<Appended> {
        let (reply, rx) = mpsc::channel();
        self.send(Command::Append(AppendRequest { batch, reply }))?;
        rx.recv()
            .map_err(|_| Error::new(ErrorKind::Closed, "writer closed"))?
    }

    fn read(&self, from: Position, max_bytes: usize) -> Result<Vec<StoredBatch>> {
        let conn = self.read_connection()?;
        let mut stmt = conn.prepare(READ_SQL).map_err(Error::from_sqlite)?;
        let rows = stmt.query_map([from], stored_batch_from_row)?;
        let mut out = Vec::new();
        let mut bytes = 0usize;
        for row in rows {
            let b = row.map_err(Error::from_sqlite)?;
            bytes += b.payload.len();
            out.push(b);
            if bytes >= max_bytes {
                break;
            }
        }
        Ok(out)
    }

    fn checkpoint(&self, consumer: &str, position: Position) -> Result<()> {
        let (reply, rx) = mpsc::channel();
        self.send(Command::Checkpoint {
            consumer: consumer.to_string(),
            position,
            reply,
        })?;
        rx.recv()
            .map_err(|_| Error::new(ErrorKind::Closed, "writer closed"))?
    }

    fn retire(&self, position: Position) -> Result<u64> {
        let (reply, rx) = mpsc::channel();
        self.send(Command::Retire { position, reply })?;
        rx.recv()
            .map_err(|_| Error::new(ErrorKind::Closed, "writer closed"))?
    }

    fn stats(&self) -> Stats {
        let committed = self.inner.committed.load(Ordering::SeqCst) as i64;
        let syncs = self.inner.syncs.load(Ordering::SeqCst);
        let faulted = self.inner.faulted.load(Ordering::SeqCst);
        let wal_bytes = self.wal_bytes();
        let (oldest, bytes, batches) = match self.read_connection() {
            Ok(conn) => conn
                .query_row(
                    "SELECT COALESCE(MIN(pos),0), COALESCE(SUM(length(payload)),0), COUNT(*) FROM batches",
                    [],
                    |r| Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                    )),
                )
                .unwrap_or((0, 0, 0)),
            Err(_) => (0, 0, 0),
        };
        Stats {
            committed,
            oldest_retained: oldest,
            bytes: bytes as u64,
            batches: batches as u64,
            syncs,
            faulted,
            wal_bytes,
        }
    }

    fn tenant_stats(&self, tenant: TenantId) -> Result<TenantStats> {
        let conn = self.read_connection()?;
        let (seq, bytes, batches) = conn
            .query_row(
                "SELECT COALESCE((SELECT seq FROM tenant_usage WHERE tenant = ?1), 0), \
                 COALESCE((SELECT bytes FROM tenant_usage WHERE tenant = ?1), 0), \
                 COALESCE((SELECT COUNT(*) FROM batches WHERE tenant = ?1), 0)",
                params![tenant as i64],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                },
            )
            .map_err(Error::from_sqlite)?;
        Ok(TenantStats {
            tenant_seq: seq,
            bytes: bytes as u64,
            batches: batches as u64,
        })
    }

    fn durability_class(&self) -> DurabilityClass {
        DurabilityClass::LocalSync
    }
}

fn stored_batch_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredBatch> {
    let batch_id: Vec<u8> = row.get(3)?;
    let sha: Vec<u8> = row.get(8)?;
    Ok(StoredBatch {
        position: row.get(0)?,
        tenant: row.get::<_, i64>(1)? as u64,
        tenant_seq: row.get(2)?,
        batch_id: batch_id.try_into().unwrap_or([0u8; 16]),
        credential: row.get::<_, i64>(4)? as u64,
        policy_version: row.get::<_, i64>(5)? as u64,
        ingested_ns: row.get(6)?,
        n: row.get::<_, i64>(7)? as u64,
        sha256: sha.try_into().unwrap_or([0u8; 32]),
        state: BatchState::from_i64(row.get::<_, i64>(9)?),
        payload: row.get(10)?,
    })
}

fn writer_main(mut conn: Connection, rx: mpsc::Receiver<Command>, inner: Arc<Inner>) {
    loop {
        let first = match rx.recv() {
            Ok(c) => c,
            Err(_) => break, // all senders dropped
        };

        let mut group = vec![first];
        let mut group_bytes = group[0].payload_bytes();
        while group.len() < inner.group_max_requests {
            match rx.try_recv() {
                Ok(cmd) => {
                    group_bytes += cmd.payload_bytes();
                    group.push(cmd);
                    if group_bytes >= inner.group_max_bytes {
                        break;
                    }
                }
                Err(mpsc::TryRecvError::Empty) | Err(mpsc::TryRecvError::Disconnected) => break,
            }
        }
        if inner.group_linger > Duration::ZERO
            && group.len() < inner.group_max_requests
            && group_bytes < inner.group_max_bytes
        {
            let deadline = std::time::Instant::now() + inner.group_linger;
            loop {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining == Duration::ZERO {
                    break;
                }
                match rx.recv_timeout(remaining) {
                    Ok(cmd) => {
                        group_bytes += cmd.payload_bytes();
                        group.push(cmd);
                        if group.len() >= inner.group_max_requests
                            || group_bytes >= inner.group_max_bytes
                        {
                            break;
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Timeout)
                    | Err(mpsc::RecvTimeoutError::Disconnected) => break,
                }
            }
        }

        if inner.faulted.load(Ordering::SeqCst) {
            reply_all_err(group, Error::new(ErrorKind::Faulted, "partition faulted"));
            continue;
        }

        commit_group(&mut conn, group, &inner);

        // Separate from ACK: throttle WAL growth by policy.
        let should_checkpoint = inner.max_pages.is_some()
            || inner.wal_checkpoint_bytes == 0
            || fs::metadata(sidecar_path(&inner.path, "-wal"))
                .map(|m| m.len() > inner.wal_checkpoint_bytes)
                .unwrap_or(false);
        if should_checkpoint {
            let _ = failpoint::maybe_trigger(&inner.failpoint, Failpoint::DuringCheckpoint);
            let _ = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            });
        }
    }
}

fn commit_group(conn: &mut Connection, group: Vec<Command>, inner: &Arc<Inner>) {
    let _barrier = inner
        .barrier
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    let tx = match conn.transaction_with_behavior(TransactionBehavior::Immediate) {
        Ok(tx) => tx,
        Err(e) => {
            let e = Error::from_sqlite(e);
            inner.faulted.store(true, Ordering::SeqCst);
            reply_all_err(group, e);
            return;
        }
    };

    let now = now_ns();
    let mut preps: Vec<Prep> = Vec::with_capacity(group.len());
    let mut hard_error: Option<Error> = None;
    let mut refuse: Option<Error> = None;

    for cmd in &group {
        match cmd {
            Command::Append(req) => {
                let _ = failpoint::maybe_trigger(&inner.failpoint, Failpoint::BeforeInsert);
                match insert_batch(&tx, &req.batch, now, inner) {
                    Ok(appended) => preps.push(Prep::OkAppend(appended)),
                    Err(e) if matches!(e.kind, ErrorKind::Rejected | ErrorKind::QuotaExceeded) => {
                        preps.push(Prep::Reject(e));
                    }
                    Err(e) if e.kind == ErrorKind::Full => {
                        refuse = Some(e);
                        break;
                    }
                    Err(e) => {
                        hard_error = Some(e);
                        break;
                    }
                }
                let _ = failpoint::maybe_trigger(&inner.failpoint, Failpoint::AfterInsert);
            }
            Command::Retire { position, .. } => match tx.execute(RETIRE_SQL, params![position]) {
                Ok(n) => preps.push(Prep::OkRetire(n as u64)),
                Err(e) => {
                    let e = Error::from_sqlite(e);
                    if e.kind == ErrorKind::Full {
                        refuse = Some(e);
                    } else {
                        hard_error = Some(e);
                    }
                    break;
                }
            },
            Command::Hold { position, .. } => {
                match tx.execute(
                    "UPDATE batches SET state = 1 WHERE pos <= ?1 AND state != 1",
                    params![position],
                ) {
                    Ok(n) => preps.push(Prep::OkHold(n as u64)),
                    Err(e) => {
                        let e = Error::from_sqlite(e);
                        if e.kind == ErrorKind::Full {
                            refuse = Some(e);
                        } else {
                            hard_error = Some(e);
                        }
                        break;
                    }
                }
            }
            Command::Checkpoint {
                consumer, position, ..
            } => match tx.execute(CHECKPOINT_SQL, params![consumer, position, now]) {
                Ok(_) => preps.push(Prep::OkCheckpoint),
                Err(e) => {
                    let e = Error::from_sqlite(e);
                    if e.kind == ErrorKind::Full {
                        refuse = Some(e);
                    } else {
                        hard_error = Some(e);
                    }
                    break;
                }
            },
        }
    }

    if let Some(e) = refuse {
        drop(tx); // rollback; earlier data survives, partition stays live
        reply_all_err(group, e);
        return;
    }
    if let Some(e) = hard_error {
        drop(tx); // rollback
        inner.faulted.store(true, Ordering::SeqCst);
        reply_all_err(group, e);
        return;
    }

    if let Err(e) = failpoint::maybe_trigger(&inner.failpoint, Failpoint::BeforeCommit) {
        drop(tx);
        inner.faulted.store(true, Ordering::SeqCst);
        reply_all_err(group, e);
        return;
    }
    if let Err(e) = failpoint::maybe_trigger(&inner.failpoint, Failpoint::CommitError) {
        drop(tx);
        inner.faulted.store(true, Ordering::SeqCst);
        reply_all_err(group, e);
        return;
    }

    if let Err(e) = tx.commit() {
        let e = Error::from_sqlite(e);
        inner.faulted.store(true, Ordering::SeqCst);
        reply_all_err(group, e);
        return;
    }

    // COMMIT succeeded: the data is durable. Advance the synced watermark and
    // the commit counter before anything that withholds the ACK.
    let mut max_pos = 0i64;
    for p in &preps {
        if let Prep::OkAppend(a) = p {
            max_pos = max_pos.max(a.position);
        }
    }
    if max_pos > 0 {
        inner.committed.store(max_pos as u64, Ordering::SeqCst);
    }
    inner.syncs.fetch_add(1, Ordering::SeqCst);

    // Post-commit sync failure: the batch is durable but the success is
    // withheld and the partition faults (ambiguous commit).
    if let Err(e) = failpoint::maybe_trigger(&inner.failpoint, Failpoint::SyncError) {
        inner.faulted.store(true, Ordering::SeqCst);
        reply_all_err(group, e);
        return;
    }
    let _ = failpoint::maybe_trigger(&inner.failpoint, Failpoint::AfterCommit);

    reply_success(group, preps);
}

fn insert_batch(tx: &Transaction<'_>, batch: &Batch, now: i64, inner: &Inner) -> Result<Appended> {
    if !inner.commit_guard.allow(batch.tenant, batch.credential)? {
        return Err(Error::new(
            ErrorKind::Rejected,
            format!(
                "credential barred by commit guard (tenant={}, credential={})",
                batch.tenant, batch.credential
            ),
        ));
    }

    if let Some(q) = inner.tenant_byte_quota {
        let used: i64 = tx
            .query_row(
                "SELECT COALESCE(bytes,0) FROM tenant_usage WHERE tenant = ?1",
                params![batch.tenant as i64],
                |r| r.get(0),
            )
            .unwrap_or(0);
        if used as u64 + batch.payload.len() as u64 > q {
            return Err(Error::new(
                ErrorKind::QuotaExceeded,
                format!(
                    "tenant byte quota exceeded (tenant={}, used={used}, want={})",
                    batch.tenant,
                    batch.payload.len()
                ),
            ));
        }
    }

    if let Some(q) = inner.global_byte_quota {
        let used: i64 = tx
            .query_row("SELECT COALESCE(SUM(bytes),0) FROM tenant_usage", [], |r| {
                r.get(0)
            })
            .unwrap_or(0);
        if used as u64 + batch.payload.len() as u64 > q {
            return Err(Error::new(ErrorKind::Full, "global byte quota exceeded"));
        }
    }

    let seq: i64 = tx
        .query_row(
            "SELECT COALESCE(seq,0) FROM tenant_usage WHERE tenant = ?1",
            params![batch.tenant as i64],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let tenant_seq = seq + 1;

    let mut batch_id = [0u8; 16];
    getrandom::fill(&mut batch_id)
        .map_err(|e| Error::new(ErrorKind::Io, format!("random batch id: {e}")))?;
    let sha = Sha256::digest(&batch.payload);

    tx.execute(
        "INSERT INTO batches(tenant, tenant_seq, batch_id, credential, policy_version, ingested_ns, n, sha256, payload, state) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 0)",
        params![
            batch.tenant as i64,
            tenant_seq,
            batch_id.to_vec(),
            batch.credential as i64,
            batch.policy_version as i64,
            now,
            batch.n as i64,
            sha.to_vec(),
            batch.payload,
        ],
    )
    .map_err(Error::from_sqlite)?;
    let position = tx.last_insert_rowid();

    tx.execute(
        "INSERT INTO tenant_usage(tenant, bytes, seq) VALUES (?1, ?2, ?3) \
         ON CONFLICT(tenant) DO UPDATE SET bytes = bytes + excluded.bytes, seq = excluded.seq",
        params![batch.tenant as i64, batch.payload.len() as i64, tenant_seq],
    )
    .map_err(Error::from_sqlite)?;

    Ok(Appended {
        position,
        tenant_seq,
        batch_id,
    })
}

fn reply_success(group: Vec<Command>, preps: Vec<Prep>) {
    for (cmd, prep) in group.into_iter().zip(preps) {
        match (cmd, prep) {
            (Command::Append(req), Prep::OkAppend(a)) => {
                let _ = req.reply.send(Ok(a));
            }
            (Command::Append(req), Prep::Reject(e)) => {
                let _ = req.reply.send(Err(e));
            }
            (Command::Retire { reply, .. }, Prep::OkRetire(n)) => {
                let _ = reply.send(Ok(n));
            }
            (Command::Hold { reply, .. }, Prep::OkHold(n)) => {
                let _ = reply.send(Ok(n));
            }
            (Command::Checkpoint { reply, .. }, Prep::OkCheckpoint) => {
                let _ = reply.send(Ok(()));
            }
            _ => {
                // Mismatch: writer invariant broken; drop the reply so the
                // waiter gets a channel error rather than a false success.
            }
        }
    }
}

fn reply_all_err(group: Vec<Command>, e: Error) {
    for cmd in group {
        match cmd {
            Command::Append(req) => {
                let _ = req.reply.send(Err(e.clone()));
            }
            Command::Retire { reply, .. } => {
                let _ = reply.send(Err(e.clone()));
            }
            Command::Hold { reply, .. } => {
                let _ = reply.send(Err(e.clone()));
            }
            Command::Checkpoint { reply, .. } => {
                let _ = reply.send(Err(e.clone()));
            }
        }
    }
}

impl From<rusqlite::Error> for Error {
    fn from(e: rusqlite::Error) -> Self {
        match e {
            rusqlite::Error::SqliteFailure(f, msg) => {
                let msg = msg.unwrap_or_else(|| format!("{:?}", f.code));
                match f.code {
                    ErrorCode::DiskFull => {
                        Error::new(ErrorKind::Full, format!("sqlite full: {msg}"))
                    }
                    ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked => {
                        Error::new(ErrorKind::Io, format!("sqlite busy: {msg}"))
                    }
                    _ => Error::new(ErrorKind::Io, format!("sqlite: {msg}")),
                }
            }
            other => Error::new(ErrorKind::Io, format!("sqlite: {other}")),
        }
    }
}

impl Error {
    fn from_sqlite(e: rusqlite::Error) -> Self {
        e.into()
    }
}

fn sidecar_path(path: &Path, suffix: &str) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(suffix);
    PathBuf::from(s)
}

fn validate_file(path: &Path, options: &OpenOptions) -> Result<()> {
    let md = fs::metadata(path).map_err(|e| Error::io(format!("stat {}: {e}", path.display())))?;
    let expected = options
        .expected_owner_uid
        .unwrap_or_else(|| unsafe { libc::geteuid() });
    if md.uid() != expected {
        return Err(Error::new(
            ErrorKind::InvalidStartup,
            format!("database owner uid {} != expected {}", md.uid(), expected),
        ));
    }
    if options.require_private_mode && (md.mode() & 0o077) != 0 {
        return Err(Error::new(
            ErrorKind::InvalidStartup,
            format!(
                "database mode {:o} is not private (group/other bits set)",
                md.mode() & 0o7777
            ),
        ));
    }
    Ok(())
}

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

fn parse_version(s: &str) -> Option<(u32, u32, u32)> {
    let mut it = s.trim().split('.');
    let a = it.next()?.parse().ok()?;
    let b = it.next()?.parse().ok()?;
    let c = it.next().unwrap_or("0").parse().ok()?;
    Some((a, b, c))
}

fn version_less_than(a: &str, b: &str) -> bool {
    match (parse_version(a), parse_version(b)) {
        (Some(x), Some(y)) => x < y,
        _ => true,
    }
}
