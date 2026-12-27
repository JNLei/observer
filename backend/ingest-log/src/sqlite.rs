//! SQLite-backed [`IngestLog`] (WAL, `synchronous=FULL`).
//!
//! One writer thread owns the single write connection; `append`, `retire` and
//! `checkpoint` join bounded group commits. Reads use separate WAL read
//! connections so a long reader never blocks the writer (and vice versa). WAL
//! checkpoints are throttled by policy and are separate from ACK.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions as FsOpenOptions};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rusqlite::{
    params, Connection, ErrorCode, OptionalExtension, Transaction, TransactionBehavior,
};
use sha2::{Digest, Sha256};

use crate::failpoint::{self, Failpoint, FailpointConfig};
use crate::{
    Appended, AttemptId, AttemptIntent, AttemptMode, Batch, BatchState, CommitGuard, CredentialId,
    DurabilityClass, Error, ErrorKind, IngestLog, LegacyClass, LegacyHoldClass, Outcome, Position,
    RegistryBinding, Result, Settled, Settlement, Stats, StoredAttempt, StoredBatch, TenantId,
    TenantSeq, TenantStats, TenantStatus, FLAG_INVALID_PARTIAL, FLAG_POSSIBLY_IN_SINK,
    FLAG_REVOKED_AFTER_DISPATCH,
};

/// Meta value for [`AttemptMode::Probe`] (S6c).
const MODE_PROBE: &str = "probe";
/// Meta value for [`AttemptMode::Legacy`] (S6c).
const MODE_LEGACY: &str = "legacy";

/// Minimum linked SQLite version (WAL-reset fix and the WAL contract used here).
const MIN_SUPPORTED_SQLITE: &str = "3.51.3";
const FORMAT_VERSION: i64 = 4;
/// Format version stamped by the v1 → v2 migration. It is always immediately
/// followed by the v2 → v3 and v3 → v4 migrations on the same open, so it only
/// ever appears transiently (or after a crash between the two migrations).
const FORMAT_VERSION_V2: i64 = 2;
/// Format version stamped by the v2 → v3 migration. It is always immediately
/// followed by the v3 → v4 migration on the same open, so it only ever appears
/// transiently (or after a crash between the two migrations).
const FORMAT_VERSION_V3: i64 = 3;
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
    auth_hold INTEGER NOT NULL DEFAULT 0,
    auth_hold_ns INTEGER,
    outcome INTEGER,
    outcome_ns INTEGER,
    http_status INTEGER,
    rejected_count INTEGER,
    delivery_flags INTEGER NOT NULL DEFAULT 0,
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
    seq INTEGER NOT NULL DEFAULT 0,
    retired INTEGER NOT NULL DEFAULT 0
);
"#;

/// Format-4 write-ahead attempt intents (S6a). `pos` is the primary key, so at
/// most one intent is outstanding per batch (structurally); `(epoch, counter)`
/// is globally unique. `epoch`/`counter` are stored as `x as i64` so the full
/// `u64` range round-trips bit-exactly through SQLite's signed INTEGER.
///
/// This table is created only by `migrate_v3_v4` (or the fresh-open v4 path),
/// **not** by `SCHEMA_SQL`, so its presence is the on-disk marker that a file
/// is format 4: a v1/v2/v3 file opened by this release never gets the table
/// before the v3 → v4 migration commits.
const ATTEMPTS_SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS attempts (
    pos INTEGER PRIMARY KEY,
    batch_id BLOB NOT NULL,
    tenant INTEGER NOT NULL,
    epoch INTEGER NOT NULL,
    counter INTEGER NOT NULL,
    started_ns INTEGER NOT NULL,
    UNIQUE(epoch, counter)
);
"#;

const RETIRE_SQL: &str = "DELETE FROM batches WHERE pos <= ?1 AND state = 0 AND auth_hold = 0 \
    AND outcome IS NULL AND pos NOT IN (SELECT pos FROM attempts) \
    RETURNING tenant, length(payload)";
/// Position-scoped I3 hold (`auth_hold=1`, keeping the `state` column as a
/// read-only legacy flag). Test-only seam: the consumer path and the
/// production authority hold use the position-free `hold_authority`.
const HOLD_SQL: &str = "UPDATE batches SET auth_hold = 1, auth_hold_ns = ?1 \
    WHERE pos <= ?2 AND tenant = ?3 AND credential = ?4 AND auth_hold = 0";
/// Position-free authority hold (C10): sets `auth_hold` on every not-yet-held
/// row of one credential, whatever its outcome.
const HOLD_AUTHORITY_SQL: &str = "UPDATE batches SET auth_hold = 1, auth_hold_ns = ?1 \
    WHERE tenant = ?2 AND credential = ?3 AND auth_hold = 0";
const CHECKPOINT_SQL: &str = "INSERT INTO checkpoints(consumer, pos, updated_ns) VALUES (?1, ?2, ?3) \
    ON CONFLICT(consumer) DO UPDATE SET pos = MAX(pos, excluded.pos), updated_ns = excluded.updated_ns";
/// Partial index backing [`read_open`] and the fair scheduler (S4).
const OPEN_INDEX_SQL: &str = "CREATE INDEX IF NOT EXISTS idx_batches_open \
    ON batches(tenant, tenant_seq) WHERE outcome IS NULL AND auth_hold = 0";
const READ_SQL: &str = "SELECT pos, tenant, tenant_seq, batch_id, credential, policy_version, \
    ingested_ns, n, sha256, state, auth_hold, auth_hold_ns, outcome, outcome_ns, http_status, \
    rejected_count, delivery_flags, payload FROM batches WHERE pos >= ?1 ORDER BY pos ASC";
const READ_OPEN_SQL: &str =
    "SELECT pos, tenant, tenant_seq, batch_id, credential, policy_version, \
    ingested_ns, n, sha256, state, auth_hold, auth_hold_ns, outcome, outcome_ns, http_status, \
    rejected_count, delivery_flags, payload FROM batches \
    WHERE tenant = ?1 AND tenant_seq > ?2 AND outcome IS NULL AND auth_hold = 0 \
    ORDER BY tenant_seq ASC LIMIT ?3";
const OPEN_TENANTS_SQL: &str =
    "SELECT DISTINCT tenant FROM batches WHERE outcome IS NULL AND auth_hold = 0 ORDER BY tenant";
/// Read every durable intent in position order (S6a).
const ATTEMPTS_SELECT_SQL: &str =
    "SELECT pos, batch_id, tenant, epoch, counter, started_ns FROM attempts ORDER BY pos ASC";
/// Count one tenant's durable intents (S6d). Scoped by tenant only: an intent
/// on a held row still counts, and the count is never limited.
const TENANT_ATTEMPTS_SQL: &str = "SELECT COUNT(*) FROM attempts WHERE tenant = ?1";
/// Per-tenant status aggregate (C15). One statement over retained rows, so the
/// counts and the completeness bounds come from the same snapshot. `?2` is the
/// precomputed `indexed` boundary; `delivery_flags & 2` is `possibly_in_sink`
/// and `& 1` is `ambiguous_attempt` (see [`crate::FLAG_POSSIBLY_IN_SINK`] /
/// [`crate::FLAG_AMBIGUOUS_ATTEMPT`]).
const STATUS_AGG_SQL: &str = r#"
SELECT
    COALESCE(SUM(CASE WHEN outcome IS NOT NULL AND outcome != 1 THEN 1 ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN outcome = 2 THEN 1 ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN outcome = 3 THEN 1 ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN outcome = 4 THEN 1 ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN outcome = 5 THEN 1 ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN outcome = 6 THEN 1 ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN auth_hold = 1 THEN 1 ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN auth_hold = 1 THEN length(payload) ELSE 0 END), 0),
    MIN(CASE WHEN auth_hold = 1 THEN COALESCE(auth_hold_ns, ingested_ns) END),
    COALESCE(SUM(CASE WHEN auth_hold = 1 AND auth_hold_ns IS NULL THEN 1 ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN auth_hold = 1 AND outcome IS NOT NULL AND outcome != 6 THEN 1 ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN auth_hold = 1 AND (delivery_flags & 2) != 0 THEN 1 ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN auth_hold = 1 AND (outcome IS NULL OR outcome = 6) AND (delivery_flags & 2) = 0 THEN 1 ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN (delivery_flags & 2) != 0 THEN 1 ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN (delivery_flags & 1) != 0 THEN 1 ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN outcome IS NULL AND auth_hold = 0 THEN length(payload) ELSE 0 END), 0),
    MIN(CASE WHEN outcome IS NULL AND auth_hold = 0 THEN ingested_ns END),
    COALESCE(SUM(CASE WHEN outcome IS NOT NULL AND outcome != 1 AND tenant_seq <= ?2 THEN 1 ELSE 0 END), 0),
    COALESCE(SUM(CASE WHEN auth_hold = 1 AND tenant_seq <= ?2 THEN 1 ELSE 0 END), 0)
FROM batches WHERE tenant = ?1
"#;
const SETTLE_SELECT_SQL: &str =
    "SELECT outcome, auth_hold, tenant, n, length(payload) FROM batches \
     WHERE pos = ?1 AND batch_id = ?2";
const SETTLE_UPDATE_SQL: &str = "UPDATE batches SET outcome = ?1, outcome_ns = ?2, \
    http_status = ?3, rejected_count = ?4, delivery_flags = delivery_flags | ?5 \
    WHERE pos = ?6 AND batch_id = ?7 AND outcome IS NULL";
const SETTLE_DELETE_SQL: &str = "DELETE FROM batches WHERE pos = ?1 AND batch_id = ?2";
/// Reclaim the settled row's bytes and count it as retired in the same
/// statement (one writer, one IMMEDIATE transaction: the counter can never
/// drift from the delete).
const SETTLE_RECLAIM_SQL: &str =
    "UPDATE tenant_usage SET bytes = MAX(0, bytes - ?1), retired = retired + 1 WHERE tenant = ?2";
const MARK_FLAGS_SELECT_SQL: &str = "SELECT outcome FROM batches WHERE pos = ?1 AND batch_id = ?2";
const MARK_FLAGS_SQL: &str = "UPDATE batches SET delivery_flags = delivery_flags | ?1 \
     WHERE pos = ?2 AND batch_id = ?3 AND outcome IS NULL";
const MIGRATE_V1_V2_SQL: &str = r#"
ALTER TABLE batches ADD COLUMN auth_hold INTEGER NOT NULL DEFAULT 0;
ALTER TABLE batches ADD COLUMN auth_hold_ns INTEGER;
ALTER TABLE batches ADD COLUMN outcome INTEGER;
ALTER TABLE batches ADD COLUMN outcome_ns INTEGER;
ALTER TABLE batches ADD COLUMN http_status INTEGER;
ALTER TABLE batches ADD COLUMN rejected_count INTEGER;
ALTER TABLE batches ADD COLUMN delivery_flags INTEGER NOT NULL DEFAULT 0;
"#;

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
    /// Hard bound on the WAL file size (default 64 MiB). Appends are refused
    /// with [`ErrorKind::Full`] once the WAL exceeds this and a reader pins it;
    /// the worst-case overshoot is one group commit. Must be at least
    /// `wal_checkpoint_bytes` (rejected at open otherwise) so the checkpoint
    /// policy still runs once this bound is reached.
    pub max_wal_bytes: u64,
    /// Extra WAL headroom above `max_wal_bytes` reserved for maintenance
    /// (retirement/checkpoint) commits (default 4 MiB). Progress is refused
    /// with [`ErrorKind::Full`] only once the WAL exceeds
    /// `max_wal_bytes + maintenance_headroom`, so consumers can keep making
    /// progress (and free space) even after appends stop — but growth is still
    /// bounded.
    pub maintenance_headroom: u64,
    /// Maximum payload bytes for a single batch (default 64 MiB). A larger
    /// batch is refused before enqueue with [`ErrorKind::TooLarge`].
    pub max_batch_bytes: usize,
    /// Maximum number of requests queued to the writer (default 4096).
    /// Exceeding it returns [`ErrorKind::Overloaded`].
    pub queue_max_requests: usize,
    /// Maximum queued payload bytes (default 256 MiB). Exceeding it returns
    /// [`ErrorKind::Overloaded`].
    pub queue_max_bytes: usize,
    /// Pre-commit credential recheck (I3 revocation seam).
    pub commit_guard: Arc<dyn CommitGuard>,
    /// Classifier for legacy I3 `state=1` rows during the v1→v2 migration.
    /// The default treats every legacy row as revoked or missing (the most
    /// conservative choice); the observe app supplies one backed by the
    /// authority.
    pub legacy_hold_class: LegacyHoldClass,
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
            max_wal_bytes: 64 * 1024 * 1024,
            maintenance_headroom: 4 * 1024 * 1024,
            max_batch_bytes: 64 * 1024 * 1024,
            queue_max_requests: 4096,
            queue_max_bytes: 256 * 1024 * 1024,
            commit_guard: Arc::new(crate::AllowAll),
            legacy_hold_class: Arc::new(|_, _| LegacyClass::RevokedOrMissing),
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
        tenant: TenantId,
        credential: CredentialId,
        position: Position,
        reply: mpsc::Sender<Result<u64>>,
    },
    Settle {
        position: Position,
        batch_id: [u8; 16],
        settlement: Settlement,
        reply: mpsc::Sender<Result<Settled>>,
    },
    MarkFlags {
        position: Position,
        batch_id: [u8; 16],
        flags: u32,
        reply: mpsc::Sender<Result<Settled>>,
    },
    HoldAuthority {
        tenant: TenantId,
        credential: CredentialId,
        reply: mpsc::Sender<Result<u64>>,
    },
    Checkpoint {
        consumer: String,
        position: Position,
        reply: mpsc::Sender<Result<()>>,
    },
    BeginAttempts {
        intents: Vec<AttemptIntent>,
        max_outstanding: usize,
        reply: mpsc::Sender<Result<()>>,
    },
    EndAttempts {
        attempts: Vec<AttemptId>,
        reply: mpsc::Sender<Result<u64>>,
    },
    BindRegistry {
        id: [u8; 16],
        reply: mpsc::Sender<Result<RegistryBinding>>,
    },
    SetAttemptMode {
        mode: Option<AttemptMode>,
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
    OkSettle(Settled),
    OkMarkFlags(Settled),
    OkHoldAuthority(u64),
    OkCheckpoint,
    OkBeginAttempts,
    OkEndAttempts(u64),
    OkBindRegistry(RegistryBinding),
    OkSetAttemptMode,
}

/// The acquired exclusive `flock` on the `.lock` sidecar.
///
/// A `flock` belongs to the open file description, so closing this descriptor
/// does not release it while a duplicate exists. A process being spawned by
/// another thread holds such a duplicate between fork and exec, which would
/// make an immediate reopen fail as [`ErrorKind::AlreadyOpen`]. Dropping the
/// owner therefore unlocks explicitly. An owner that dies without dropping it
/// (SIGKILL) still releases the lock through the kernel's descriptor cleanup.
struct LockFile {
    file: File,
    /// The acquiring process. An inherited copy dropped in a forked child must
    /// not unlock the live parent, which shares the open file description.
    owner_pid: u32,
}

impl LockFile {
    /// Acquire the lock for the database at `path` without blocking.
    fn acquire(path: &Path) -> Result<LockFile> {
        let lock_path = sidecar_path(path, ".lock");
        let file = FsOpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(|e| Error::io(format!("open lock file {}: {e}", lock_path.display())))?;
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            return Err(Error::new(
                ErrorKind::AlreadyOpen,
                format!("database already open: {err}"),
            ));
        }
        Ok(LockFile {
            file,
            owner_pid: std::process::id(),
        })
    }
}

impl Drop for LockFile {
    fn drop(&mut self) {
        if std::process::id() == self.owner_pid {
            // Best effort: on failure the close that follows is the fallback.
            let _ = unsafe { libc::flock(self.file.as_raw_fd(), libc::LOCK_UN) };
        }
    }
}

/// Shared state between the [`SqliteLog`] handle and the writer thread.
struct Inner {
    path: PathBuf,
    /// Released when the last owner drops: [`SqliteLog`] joins the writer
    /// (which drains and closes its connection) before dropping its reference.
    _lock_file: LockFile,
    committed: AtomicU64,
    syncs: AtomicU64,
    faulted: AtomicBool,
    /// Queued payload bytes currently in the command channel (soft bound).
    queued_bytes: AtomicU64,
    barrier: RwLock<()>,
    /// Passed by the writer before it takes `barrier` for a group, and held while
    /// waiting for the exclusive side, so a busy writer cannot starve that wait.
    barrier_gate: Mutex<()>,
    /// Odd while the writer waits for `barrier` with a group, even otherwise; only
    /// the writer changes it. A new exclusive wait lets that group go first.
    commit_turn: AtomicU64,
    group_max_requests: usize,
    group_max_bytes: usize,
    group_linger: Duration,
    wal_checkpoint_bytes: u64,
    max_wal_bytes: u64,
    maintenance_headroom: u64,
    max_batch_bytes: usize,
    queue_max_bytes: usize,
    max_pages: Option<u32>,
    tenant_byte_quota: Option<u64>,
    global_byte_quota: Option<u64>,
    commit_guard: Arc<dyn CommitGuard>,
    failpoint: Option<FailpointConfig>,
}

/// SQLite [`IngestLog`].
pub struct SqliteLog {
    inner: Arc<Inner>,
    sender: Option<mpsc::SyncSender<Command>>,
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
        // Resolve symlinks so the lock and ownership checks key on the real
        // file identity, not the path the caller supplied.
        let path = resolve_path(path)?;

        // The hard WAL bound must be at least the soft checkpoint threshold,
        // otherwise the checkpoint policy would never run before appends are
        // refused and the log could stall full even without a reader.
        if options.wal_checkpoint_bytes > 0 && options.max_wal_bytes < options.wal_checkpoint_bytes
        {
            return Err(Error::new(
                ErrorKind::InvalidStartup,
                format!(
                    "max_wal_bytes {} must be >= wal_checkpoint_bytes {}",
                    options.max_wal_bytes, options.wal_checkpoint_bytes
                ),
            ));
        }

        let lock_file = LockFile::acquire(&path)?;
        Self::open_locked(path, options, lock_file)
    }

    /// Whether the log at `path` has ever stored a batch, retired ones
    /// included, i.e. whether its tenant ids are already in use. Read-only and
    /// lock-free, for any format version. A missing or still empty log has
    /// not; an unreadable one is an error.
    pub fn ever_appended(path: &Path) -> Result<bool> {
        if !path
            .try_exists()
            .map_err(|e| Error::io(format!("stat {}: {e}", path.display())))?
        {
            return Ok(false);
        }
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(Error::from_sqlite)?;
        conn.busy_timeout(READ_TIMEOUT)
            .map_err(Error::from_sqlite)?;
        let created: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='batches')",
                [],
                |r| r.get(0),
            )
            .map_err(Error::from_sqlite)?;
        if !created {
            return Ok(false);
        }
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM batches)
                 OR EXISTS(SELECT 1 FROM sqlite_sequence WHERE name='batches' AND seq > 0)",
            [],
            |r| r.get(0),
        )
        .map_err(Error::from_sqlite)
    }

    /// Finish opening the already locked database. `lock_file` is a parameter
    /// so that on an error it is released after every local, including the
    /// connection, has been dropped.
    fn open_locked(path: PathBuf, options: &OpenOptions, lock_file: LockFile) -> Result<SqliteLog> {
        // A zero-length file (a kill between file creation and the first
        // SQLite write) is treated as a brand-new database, not refused.
        let existed_nonempty = fs::metadata(&path).map(|m| m.len() > 0).unwrap_or(false);
        if !existed_nonempty && !path.exists() {
            let _ = FsOpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)
                .map_err(|e| Error::io(format!("create {}: {e}", path.display())))?;
        }
        validate_file(&path, options)?;

        let mut conn = Connection::open(&path).map_err(Error::from_sqlite)?;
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

        if existed_nonempty {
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

        // Disable SQLite's implicit autocheckpoint so checkpoints never run
        // inside COMMIT (before the ACK); only the explicit post-ACK
        // checkpoint in the writer loop may checkpoint. Read it back.
        conn.execute_batch("PRAGMA wal_autocheckpoint=0;")
            .map_err(Error::from_sqlite)?;
        let autockpt: i64 = conn
            .query_row("PRAGMA wal_autocheckpoint", [], |r| r.get(0))
            .map_err(Error::from_sqlite)?;
        if autockpt != 0 {
            return Err(Error::new(
                ErrorKind::InvalidStartup,
                format!("wal_autocheckpoint is {autockpt}, expected 0"),
            ));
        }

        #[cfg(target_os = "macos")]
        {
            conn.execute_batch("PRAGMA fullfsync=ON;")
                .map_err(Error::from_sqlite)?;
            let fullfsync: i64 = conn
                .query_row("PRAGMA fullfsync", [], |r| r.get(0))
                .map_err(Error::from_sqlite)?;
            if fullfsync != 1 {
                return Err(Error::new(
                    ErrorKind::InvalidStartup,
                    format!("fullfsync is {fullfsync}, expected 1 (ON)"),
                ));
            }
        }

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
                // No `format_version` row: either a fresh file or one that
                // crashed after creating its schema but before writing the meta
                // row. Distinguish by the v2 `outcome` column, the v3 `retired`
                // column and the v4 `attempts` table rather than stamping a
                // version that the schema contradicts.
                let has_outcome: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM pragma_table_info('batches') \
                         WHERE name = 'outcome'",
                        [],
                        |r| r.get(0),
                    )
                    .map_err(Error::from_sqlite)?;
                if has_outcome == 0 {
                    // v1 schema with missing meta: migrate v1→v2→v3→v4.
                    migrate_v1_v2(&mut conn, options)?;
                    migrate_v2_v3(&mut conn, options)?;
                    migrate_v3_v4(&mut conn, options)?;
                } else {
                    let has_retired: i64 = conn
                        .query_row(
                            "SELECT COUNT(*) FROM pragma_table_info('tenant_usage') \
                             WHERE name = 'retired'",
                            [],
                            |r| r.get(0),
                        )
                        .map_err(Error::from_sqlite)?;
                    if has_retired == 0 {
                        // v2 schema with missing meta: backfill via migration.
                        migrate_v2_v3(&mut conn, options)?;
                        migrate_v3_v4(&mut conn, options)?;
                    } else {
                        let has_attempts: i64 = conn
                            .query_row(
                                "SELECT COUNT(*) FROM sqlite_master \
                                 WHERE type='table' AND name='attempts'",
                                [],
                                |r| r.get(0),
                            )
                            .map_err(Error::from_sqlite)?;
                        if has_attempts == 0 {
                            // Fresh v3 (or v3 crashed before its meta row):
                            // migrate v3→v4, never re-baseline the counter.
                            migrate_v3_v4(&mut conn, options)?;
                        } else {
                            // Fresh v4 (or v4 crashed before its meta row):
                            // stamp and index directly, never re-baseline.
                            conn.execute(
                                "INSERT INTO meta(key, value) VALUES('format_version', ?1)",
                                params![FORMAT_VERSION.to_string()],
                            )
                            .map_err(Error::from_sqlite)?;
                            conn.execute_batch(OPEN_INDEX_SQL)
                                .map_err(Error::from_sqlite)?;
                        }
                    }
                }
            }
            Some(1) => {
                // v1 → v2 migration, then v2 → v3 → v4.
                migrate_v1_v2(&mut conn, options)?;
                migrate_v2_v3(&mut conn, options)?;
                migrate_v3_v4(&mut conn, options)?;
            }
            Some(2) => {
                // v2 → v3 migration, then v3 → v4.
                migrate_v2_v3(&mut conn, options)?;
                migrate_v3_v4(&mut conn, options)?;
            }
            Some(3) => {
                // v3 → v4 migration.
                migrate_v3_v4(&mut conn, options)?;
            }
            Some(v) if v == FORMAT_VERSION => {
                conn.execute_batch(OPEN_INDEX_SQL)
                    .map_err(Error::from_sqlite)?;
            }
            Some(v) => {
                return Err(Error::new(
                    ErrorKind::InvalidStartup,
                    format!("unsupported format_version {v}, expected {FORMAT_VERSION}"),
                ));
            }
        }

        // Verify integrity of every retained row (digest, field lengths, IDs)
        // so a corrupted database is refused here rather than serving bad
        // bytes on read.
        if existed_nonempty {
            verify_integrity(&conn)?;
        }

        // Committed watermark is the highest position ever allocated: the
        // AUTOINCREMENT sequence, cross-checked against the highest retained
        // row so a reset `sqlite_sequence` (or direct tampering) can never
        // report a watermark below the data that is actually present. It stays
        // monotonic across full retirement. Propagate read errors.
        let seq: i64 = conn
            .query_row(
                "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'batches'), 0)",
                [],
                |r| r.get(0),
            )
            .map_err(Error::from_sqlite)?;
        let max_row: i64 = conn
            .query_row("SELECT COALESCE(MAX(pos),0) FROM batches", [], |r| r.get(0))
            .map_err(Error::from_sqlite)?;
        let max_pos = seq.max(max_row);

        let (sender, receiver) = mpsc::sync_channel(options.queue_max_requests.max(1));
        let inner = Arc::new(Inner {
            path: path.to_path_buf(),
            _lock_file: lock_file,
            committed: AtomicU64::new(max_pos as u64),
            syncs: AtomicU64::new(0),
            faulted: AtomicBool::new(false),
            queued_bytes: AtomicU64::new(0),
            barrier: RwLock::new(()),
            barrier_gate: Mutex::new(()),
            commit_turn: AtomicU64::new(0),
            group_max_requests: options.group_max_requests.max(1),
            group_max_bytes: options.group_max_bytes.max(1),
            group_linger: options.group_linger,
            wal_checkpoint_bytes: options.wal_checkpoint_bytes,
            max_wal_bytes: options.max_wal_bytes,
            maintenance_headroom: options.maintenance_headroom,
            max_batch_bytes: options.max_batch_bytes.max(1),
            queue_max_bytes: options.queue_max_bytes,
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
        let sender = self
            .sender
            .as_ref()
            .ok_or_else(|| Error::new(ErrorKind::Closed, "writer closed"))?;
        let bytes = cmd.payload_bytes();
        // Per-batch size bound: refuse before enqueue, never faulting the
        // partition (excess input must not take the writer down). Too-large is
        // non-retryable, distinct from a transient capacity Full.
        if bytes > self.inner.max_batch_bytes {
            return Err(Error::new(
                ErrorKind::TooLarge,
                format!(
                    "batch of {bytes} bytes exceeds max_batch_bytes {}",
                    self.inner.max_batch_bytes
                ),
            ));
        }
        // Queued-byte bound: reserve atomically (compare-and-swap) so racing
        // senders can never oversubscribe the bound. Account the bytes *before*
        // the channel send so the writer's dequeue decrement never underflows;
        // roll the reservation back if the send is refused.
        if bytes > 0 {
            let limit = self.inner.queue_max_bytes as u64;
            let reserved =
                self.inner
                    .queued_bytes
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |cur| {
                        if cur + (bytes as u64) > limit {
                            None
                        } else {
                            Some(cur + (bytes as u64))
                        }
                    });
            if reserved.is_err() {
                return Err(Error::new(
                    ErrorKind::Overloaded,
                    "ingestion queue byte bound exceeded",
                ));
            }
        }
        match sender.try_send(cmd) {
            Ok(()) => Ok(()),
            Err(mpsc::TrySendError::Full(_)) => {
                if bytes > 0 {
                    self.inner
                        .queued_bytes
                        .fetch_sub(bytes as u64, Ordering::SeqCst);
                }
                Err(Error::new(ErrorKind::Overloaded, "ingestion queue full"))
            }
            Err(mpsc::TrySendError::Disconnected(_)) => {
                if bytes > 0 {
                    self.inner
                        .queued_bytes
                        .fetch_sub(bytes as u64, Ordering::SeqCst);
                }
                Err(Error::new(ErrorKind::Closed, "writer closed"))
            }
        }
    }

    /// Shared side of the commit/revoke lock. I3 holds this across its
    /// recheck-and-commit. Production revocation no longer takes the barrier:
    /// writes are serialized on one writer thread and the commit guard is
    /// re-read inside the group transaction, so an append either commits before
    /// [`SqliteLog::hold_authority`] and is then held, or is guard-rejected.
    /// Both seams remain for the I3 revocation tests.
    pub fn commit_barrier(&self) -> RwLockReadGuard<'_, ()> {
        self.inner
            .barrier
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Exclusive side of the commit/revoke lock, waiting without bound.
    /// **Test-only seam** to stall the writer; authority changes use
    /// [`SqliteLog::exclude_commits`].
    pub fn revoke_barrier(&self) -> RwLockWriteGuard<'_, ()> {
        self.inner
            .barrier
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Keep every commit of this log out while the result is held: each group is
    /// checked by the commit guard and committed either wholly before or wholly
    /// after. `None` if a group in progress has not finished by `deadline`.
    ///
    /// A group already waiting goes first, so that one exclusion after another
    /// cannot keep it out. Later groups wait, so this delays all of this log's
    /// commits, for every tenant, until `deadline` at most and then for as long as
    /// the result is held. Drop it before waiting for the writer (e.g.
    /// [`SqliteLog::hold_authority`]), which would otherwise never answer.
    pub fn exclude_commits(&self, deadline: Instant) -> Option<RwLockWriteGuard<'_, ()>> {
        let turn = self.inner.commit_turn.load(Ordering::SeqCst);
        if turn % 2 == 1 {
            while self.inner.commit_turn.load(Ordering::SeqCst) == turn {
                if Instant::now() >= deadline {
                    return None;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        let _gate = lock_by(deadline, || self.inner.barrier_gate.try_lock())?;
        lock_by(deadline, || self.inner.barrier.try_write())
    }

    /// Mark batches for one credential up to `position` as held (`auth_hold =
    /// 1`, retained, never retired). Scoped to `(tenant, credential)`.
    ///
    /// **Test-only I3 seam**: the production revocation path uses
    /// [`SqliteLog::hold_authority`] (position-free), because a prefix hold is
    /// only correct in order and would mislabel earlier pending batches
    /// otherwise.
    pub fn hold(
        &self,
        tenant: TenantId,
        credential: CredentialId,
        position: Position,
    ) -> Result<u64> {
        let (reply, rx) = mpsc::channel();
        self.send(Command::Hold {
            tenant,
            credential,
            position,
            reply,
        })?;
        rx.recv()
            .map_err(|_| Error::new(ErrorKind::Closed, "writer closed"))?
    }

    /// Settle one batch's outcome, scoped to `(position, batch_id)`.
    pub fn settle(
        &self,
        position: Position,
        batch_id: &[u8; 16],
        settlement: Settlement,
    ) -> Result<Settled> {
        let (reply, rx) = mpsc::channel();
        self.send(Command::Settle {
            position,
            batch_id: *batch_id,
            settlement,
            reply,
        })?;
        rx.recv()
            .map_err(|_| Error::new(ErrorKind::Closed, "writer closed"))?
    }

    /// Durably OR `flags` into the delivery flags of one unsettled row (S4b).
    /// See [`IngestLog::mark_flags`].
    pub fn mark_flags(
        &self,
        position: Position,
        batch_id: &[u8; 16],
        flags: u32,
    ) -> Result<Settled> {
        let (reply, rx) = mpsc::channel();
        self.send(Command::MarkFlags {
            position,
            batch_id: *batch_id,
            flags,
            reply,
        })?;
        rx.recv()
            .map_err(|_| Error::new(ErrorKind::Closed, "writer closed"))?
    }

    /// Authority hold for one credential (position-free). See
    /// [`IngestLog::hold_authority`].
    pub fn hold_authority(&self, tenant: TenantId, credential: CredentialId) -> Result<u64> {
        let (reply, rx) = mpsc::channel();
        self.send(Command::HoldAuthority {
            tenant,
            credential,
            reply,
        })?;
        rx.recv()
            .map_err(|_| Error::new(ErrorKind::Closed, "writer closed"))?
    }

    /// Durably record a group of write-ahead attempt intents. See
    /// [`IngestLog::begin_attempts`].
    pub fn begin_attempts(&self, intents: &[AttemptIntent], max_outstanding: usize) -> Result<()> {
        let (reply, rx) = mpsc::channel();
        self.send(Command::BeginAttempts {
            intents: intents.to_vec(),
            max_outstanding,
            reply,
        })?;
        rx.recv()
            .map_err(|_| Error::new(ErrorKind::Closed, "writer closed"))?
    }

    /// Durably release intents on terminal-without-commit evidence. See
    /// [`IngestLog::end_attempts`].
    pub fn end_attempts(&self, attempts: &[AttemptId]) -> Result<u64> {
        let (reply, rx) = mpsc::channel();
        self.send(Command::EndAttempts {
            attempts: attempts.to_vec(),
            reply,
        })?;
        rx.recv()
            .map_err(|_| Error::new(ErrorKind::Closed, "writer closed"))?
    }

    /// Durably bind (or compare against) the sink registry ID. See
    /// [`IngestLog::bind_attempt_registry`].
    pub fn bind_attempt_registry(&self, id: [u8; 16]) -> Result<RegistryBinding> {
        let (reply, rx) = mpsc::channel();
        self.send(Command::BindRegistry { id, reply })?;
        rx.recv()
            .map_err(|_| Error::new(ErrorKind::Closed, "writer closed"))?
    }

    /// Read the durable attempt-accounting mode (S6c). See
    /// [`IngestLog::attempt_mode`].
    pub fn attempt_mode(&self) -> Result<Option<AttemptMode>> {
        read_attempt_mode(&self.read_connection()?)
    }

    /// Durably record (or clear) the attempt-accounting mode (S6c). See
    /// [`IngestLog::set_attempt_mode`].
    pub fn set_attempt_mode(&self, mode: Option<AttemptMode>) -> Result<()> {
        let (reply, rx) = mpsc::channel();
        self.send(Command::SetAttemptMode { mode, reply })?;
        rx.recv()
            .map_err(|_| Error::new(ErrorKind::Closed, "writer closed"))?
    }

    /// Read the bound sink registry ID, if any (S6c). See
    /// [`IngestLog::attempt_registry`].
    pub fn attempt_registry(&self) -> Result<Option<[u8; 16]>> {
        let conn = self.read_connection()?;
        let existing: Option<String> = conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'registry_id'",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(Error::from_sqlite)?;
        match existing {
            None => Ok(None),
            Some(hex) => hex_decode(&hex)
                .map(Some)
                .ok_or_else(|| Error::new(ErrorKind::Corrupt, "corrupt registry_id meta value")),
        }
    }

    /// Open a fresh read-only WAL read connection (long-reader tests,
    /// low-level reads). Opened with `SQLITE_OPEN_READ_ONLY` and `query_only`
    /// so a read path can never write.
    #[doc(hidden)]
    pub fn read_connection(&self) -> Result<Connection> {
        use rusqlite::OpenFlags;
        let conn = Connection::open_with_flags(
            &self.inner.path,
            OpenFlags::SQLITE_OPEN_READ_ONLY
                | OpenFlags::SQLITE_OPEN_URI
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(Error::from_sqlite)?;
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
        let mut rows = stmt.query(params![from]).map_err(Error::from_sqlite)?;
        let mut out = Vec::new();
        let mut bytes = 0usize;
        while let Some(row) = rows.next().map_err(Error::from_sqlite)? {
            // Verifies the digest and field lengths; returns Corrupt rather
            // than ever handing back corrupt bytes.
            let b = stored_batch_from_row(row)?;
            bytes += b.payload.len();
            out.push(b);
            if bytes >= max_bytes {
                break;
            }
        }
        Ok(out)
    }

    fn checkpoint(&self, consumer: &str, position: Position) -> Result<()> {
        // Reject a checkpoint beyond the committed watermark (never committed).
        let committed = self.inner.committed.load(Ordering::SeqCst) as i64;
        if position > committed {
            return Err(Error::new(
                ErrorKind::InvalidPosition,
                format!("checkpoint position {position} exceeds committed {committed}"),
            ));
        }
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

    fn settle(
        &self,
        position: Position,
        batch_id: &[u8; 16],
        settlement: Settlement,
    ) -> Result<Settled> {
        self.settle(position, batch_id, settlement)
    }

    fn mark_flags(&self, position: Position, batch_id: &[u8; 16], flags: u32) -> Result<Settled> {
        self.mark_flags(position, batch_id, flags)
    }

    fn hold_authority(&self, tenant: TenantId, credential: CredentialId) -> Result<u64> {
        self.hold_authority(tenant, credential)
    }

    fn begin_attempts(&self, intents: &[AttemptIntent], max_outstanding: usize) -> Result<()> {
        self.begin_attempts(intents, max_outstanding)
    }

    fn end_attempts(&self, attempts: &[AttemptId]) -> Result<u64> {
        self.end_attempts(attempts)
    }

    fn attempts(&self) -> Result<Vec<StoredAttempt>> {
        let conn = self.read_connection()?;
        let mut stmt = conn
            .prepare(ATTEMPTS_SELECT_SQL)
            .map_err(Error::from_sqlite)?;
        let mut rows = stmt.query([]).map_err(Error::from_sqlite)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(Error::from_sqlite)? {
            let pos: i64 = row.get(0).map_err(Error::from_sqlite)?;
            let batch_id: Vec<u8> = row.get(1).map_err(Error::from_sqlite)?;
            let tenant: i64 = row.get(2).map_err(Error::from_sqlite)?;
            let epoch: i64 = row.get(3).map_err(Error::from_sqlite)?;
            let counter: i64 = row.get(4).map_err(Error::from_sqlite)?;
            let started_ns: i64 = row.get(5).map_err(Error::from_sqlite)?;
            let batch_id: [u8; 16] = batch_id.try_into().map_err(|b: Vec<u8>| {
                Error::new(
                    ErrorKind::Corrupt,
                    format!("attempt batch_id has {} bytes, expected 16", b.len()),
                )
            })?;
            if batch_id == [0u8; 16] {
                return Err(Error::new(
                    ErrorKind::Corrupt,
                    "attempt batch_id is all-zero",
                ));
            }
            if pos <= 0 {
                return Err(Error::new(
                    ErrorKind::Corrupt,
                    format!("invalid attempt position {pos}"),
                ));
            }
            out.push(StoredAttempt {
                attempt: AttemptId {
                    epoch: epoch as u64,
                    counter: counter as u64,
                },
                position: pos,
                batch_id,
                tenant: tenant as u64,
                started_ns,
            });
        }
        Ok(out)
    }

    fn bind_attempt_registry(&self, id: [u8; 16]) -> Result<RegistryBinding> {
        self.bind_attempt_registry(id)
    }

    fn attempt_mode(&self) -> Result<Option<AttemptMode>> {
        self.attempt_mode()
    }

    fn set_attempt_mode(&self, mode: Option<AttemptMode>) -> Result<()> {
        self.set_attempt_mode(mode)
    }

    fn attempt_registry(&self) -> Result<Option<[u8; 16]>> {
        self.attempt_registry()
    }

    fn read_open(
        &self,
        tenant: TenantId,
        after_seq: TenantSeq,
        limit: usize,
        max_bytes: usize,
    ) -> Result<Vec<StoredBatch>> {
        let conn = self.read_connection()?;
        let mut stmt = conn.prepare(READ_OPEN_SQL).map_err(Error::from_sqlite)?;
        let mut rows = stmt
            .query(params![tenant as i64, after_seq, limit as i64])
            .map_err(Error::from_sqlite)?;
        let mut out = Vec::new();
        let mut bytes = 0usize;
        while let Some(row) = rows.next().map_err(Error::from_sqlite)? {
            let b = stored_batch_from_row(row)?;
            bytes += b.payload.len();
            out.push(b);
            if bytes >= max_bytes {
                break;
            }
        }
        Ok(out)
    }

    fn open_tenants(&self) -> Result<Vec<TenantId>> {
        // A transient discovery read failure is injected here (failpoints
        // feature only) so the consumer can prove it treats it as an error,
        // not an empty tenant set.
        failpoint::maybe_trigger(&self.inner.failpoint, Failpoint::OpenTenantsError)?;
        let conn = self.read_connection()?;
        let mut stmt = conn.prepare(OPEN_TENANTS_SQL).map_err(Error::from_sqlite)?;
        let mut rows = stmt.query([]).map_err(Error::from_sqlite)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(Error::from_sqlite)? {
            let tenant: i64 = row.get(0).map_err(Error::from_sqlite)?;
            out.push(tenant as u64);
        }
        Ok(out)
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
        let (seq, bytes, batches, retired) = conn
            .query_row(
                "SELECT COALESCE((SELECT seq FROM tenant_usage WHERE tenant = ?1), 0), \
                 COALESCE((SELECT bytes FROM tenant_usage WHERE tenant = ?1), 0), \
                 COALESCE((SELECT COUNT(*) FROM batches WHERE tenant = ?1), 0), \
                 COALESCE((SELECT retired FROM tenant_usage WHERE tenant = ?1), 0)",
                params![tenant as i64],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                    ))
                },
            )
            .map_err(Error::from_sqlite)?;
        Ok(TenantStats {
            tenant_seq: seq,
            bytes: bytes as u64,
            batches: batches as u64,
            retired: retired as u64,
        })
    }

    fn tenant_status(&self, tenant: TenantId, now_ns: i64) -> Result<TenantStatus> {
        // Independent read-only connection, wrapped in one read transaction so
        // every field comes from a single consistent WAL snapshot. It never
        // touches the writer thread.
        let conn = self.read_connection()?;
        conn.execute_batch("BEGIN").map_err(Error::from_sqlite)?;
        let result = (|| -> Result<TenantStatus> {
            let committed: i64 = conn
                .query_row(
                    "SELECT COALESCE((SELECT seq FROM tenant_usage WHERE tenant = ?1), 0)",
                    params![tenant as i64],
                    |r| r.get(0),
                )
                .map_err(Error::from_sqlite)?;
            let min_open: Option<i64> = conn
                .query_row(
                    "SELECT MIN(tenant_seq) FROM batches \
                     WHERE tenant = ?1 AND outcome IS NULL AND auth_hold = 0",
                    params![tenant as i64],
                    |r| r.get(0),
                )
                .map_err(Error::from_sqlite)?;
            // indexed: the lowest unsettled un-held sequence minus one, or
            // `committed` when none remain.
            let indexed = min_open.map_or(committed, |m| m - 1);

            let agg: StatusAgg = conn
                .query_row(
                    STATUS_AGG_SQL,
                    params![tenant as i64, indexed],
                    status_agg_from_row,
                )
                .map_err(Error::from_sqlite)?;

            failpoint::maybe_trigger(&self.inner.failpoint, Failpoint::StatusMidSnapshot)?;

            // S6d: same connection and transaction as the positions above, so a
            // concurrent settle is seen entirely or not at all. An error is
            // propagated, never reported as zero or as an absent mode.
            let attempts_outstanding: i64 = conn
                .query_row(TENANT_ATTEMPTS_SQL, params![tenant as i64], |r| r.get(0))
                .map_err(Error::from_sqlite)?;
            let attempt_mode = read_attempt_mode(&conn)?;

            let age_s = |ns: Option<i64>| {
                ns.map(|t| (now_ns.saturating_sub(t).max(0) / 1_000_000_000) as u64)
            };
            let faulted = self.inner.faulted.load(Ordering::SeqCst);

            Ok(TenantStatus {
                committed,
                indexed,
                // COMPLETE only with no quarantine/hold at or below `indexed`
                // and no fault (C15).
                complete: agg.quarantine_below == 0 && agg.held_below == 0 && !faulted,
                quarantined: agg.quarantined as u64,
                partial: agg.partial as u64,
                rejected: agg.rejected as u64,
                corrupt: agg.corrupt as u64,
                retry_exhausted: agg.retry_exhausted as u64,
                legacy: agg.legacy as u64,
                held: agg.held as u64,
                held_bytes: agg.held_bytes as u64,
                oldest_held_age_s: age_s(agg.oldest_held_ns),
                held_since_unknown: agg.held_without_ns != 0,
                held_known_outcome: agg.held_known_outcome as u64,
                held_possibly_in_sink: agg.held_possibly_in_sink as u64,
                held_attempt_unknown: agg.held_attempt_unknown as u64,
                possibly_in_sink: agg.possibly_in_sink as u64,
                ambiguous: agg.ambiguous as u64,
                backlog_bytes: agg.backlog_bytes as u64,
                oldest_unindexed_age_s: age_s(agg.oldest_unindexed_ns),
                faulted,
                attempts_outstanding: attempts_outstanding as u64,
                attempt_mode,
            })
        })();
        // Read-only snapshot: rollback releases the snapshot and never writes.
        conn.execute_batch("ROLLBACK").map_err(Error::from_sqlite)?;
        result
    }

    fn durability_class(&self) -> DurabilityClass {
        DurabilityClass::LocalSync
    }
}

/// Read the durable attempt-accounting mode on `conn`, inside whatever
/// transaction it has open. An unknown value is [`ErrorKind::Corrupt`].
fn read_attempt_mode(conn: &Connection) -> Result<Option<AttemptMode>> {
    let existing: Option<String> = conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'attempt_mode'",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(Error::from_sqlite)?;
    match existing.as_deref() {
        None => Ok(None),
        Some(MODE_PROBE) => Ok(Some(AttemptMode::Probe)),
        Some(MODE_LEGACY) => Ok(Some(AttemptMode::Legacy)),
        Some(other) => Err(Error::new(
            ErrorKind::Corrupt,
            format!("unknown attempt_mode value {other:?}"),
        )),
    }
}

/// Column-ordered aggregate for [`STATUS_AGG_SQL`].
struct StatusAgg {
    quarantined: i64,
    partial: i64,
    rejected: i64,
    corrupt: i64,
    retry_exhausted: i64,
    legacy: i64,
    held: i64,
    held_bytes: i64,
    oldest_held_ns: Option<i64>,
    held_without_ns: i64,
    held_known_outcome: i64,
    held_possibly_in_sink: i64,
    held_attempt_unknown: i64,
    possibly_in_sink: i64,
    ambiguous: i64,
    backlog_bytes: i64,
    oldest_unindexed_ns: Option<i64>,
    quarantine_below: i64,
    held_below: i64,
}

fn status_agg_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<StatusAgg> {
    Ok(StatusAgg {
        quarantined: r.get(0)?,
        partial: r.get(1)?,
        rejected: r.get(2)?,
        corrupt: r.get(3)?,
        retry_exhausted: r.get(4)?,
        legacy: r.get(5)?,
        held: r.get(6)?,
        held_bytes: r.get(7)?,
        oldest_held_ns: r.get(8)?,
        held_without_ns: r.get(9)?,
        held_known_outcome: r.get(10)?,
        held_possibly_in_sink: r.get(11)?,
        held_attempt_unknown: r.get(12)?,
        possibly_in_sink: r.get(13)?,
        ambiguous: r.get(14)?,
        backlog_bytes: r.get(15)?,
        oldest_unindexed_ns: r.get(16)?,
        quarantine_below: r.get(17)?,
        held_below: r.get(18)?,
    })
}

fn stored_batch_from_row(row: &rusqlite::Row<'_>) -> Result<StoredBatch> {
    let batch_id: Vec<u8> = row.get(3).map_err(Error::from_sqlite)?;
    let sha: Vec<u8> = row.get(8).map_err(Error::from_sqlite)?;
    let position: i64 = row.get(0).map_err(Error::from_sqlite)?;
    let tenant_seq: i64 = row.get(2).map_err(Error::from_sqlite)?;
    let n: i64 = row.get(7).map_err(Error::from_sqlite)?;
    let state: i64 = row.get(9).map_err(Error::from_sqlite)?;
    let auth_hold: i64 = row.get(10).map_err(Error::from_sqlite)?;
    let outcome: Option<i64> = row.get(12).map_err(Error::from_sqlite)?;
    let http_status: Option<i64> = row.get(14).map_err(Error::from_sqlite)?;
    let rejected_count: Option<i64> = row.get(15).map_err(Error::from_sqlite)?;
    let flags: i64 = row.get(16).map_err(Error::from_sqlite)?;
    let payload: Vec<u8> = row.get(17).map_err(Error::from_sqlite)?;

    // Validate IDs, digests and retained-row shape; never hand back corrupt
    // bytes or zero-filled placeholders for malformed columns.
    let batch_id: [u8; 16] = batch_id.try_into().map_err(|b: Vec<u8>| {
        Error::new(
            ErrorKind::Corrupt,
            format!("batch_id has {} bytes, expected 16", b.len()),
        )
    })?;
    if batch_id == [0u8; 16] {
        return Err(Error::new(ErrorKind::Corrupt, "batch_id is all-zero"));
    }
    let sha256: [u8; 32] = sha.try_into().map_err(|s: Vec<u8>| {
        Error::new(
            ErrorKind::Corrupt,
            format!("sha256 has {} bytes, expected 32", s.len()),
        )
    })?;
    if Sha256::digest(&payload).as_slice() != sha256.as_slice() {
        return Err(Error::new(ErrorKind::Corrupt, "payload sha256 mismatch"));
    }
    if position <= 0 {
        return Err(Error::new(
            ErrorKind::Corrupt,
            format!("invalid position {position}"),
        ));
    }
    if tenant_seq <= 0 {
        return Err(Error::new(
            ErrorKind::Corrupt,
            format!("invalid tenant_seq {tenant_seq}"),
        ));
    }
    if state != 0 && state != 1 {
        return Err(Error::new(
            ErrorKind::Corrupt,
            format!("invalid batch state {state}"),
        ));
    }
    if auth_hold != 0 && auth_hold != 1 {
        return Err(Error::new(
            ErrorKind::Corrupt,
            format!("invalid auth_hold {auth_hold}"),
        ));
    }
    let outcome =
        match outcome {
            None => None,
            Some(v) => Some(Outcome::from_i64(v).ok_or_else(|| {
                Error::new(ErrorKind::Corrupt, format!("unknown outcome code {v}"))
            })?),
        };
    if let Some(rc) = rejected_count {
        if rc < 0 {
            return Err(Error::new(
                ErrorKind::Corrupt,
                format!("negative rejected_count {rc}"),
            ));
        }
    }
    if let Some(hs) = http_status {
        if !(100..=599).contains(&hs) {
            return Err(Error::new(
                ErrorKind::Corrupt,
                format!("invalid http_status {hs}"),
            ));
        }
    }
    // Derived state: a row is held if it carries the legacy I3 hold flag or an
    // authority hold.
    let state = if state == 1 || auth_hold == 1 {
        BatchState::Held
    } else {
        BatchState::Pending
    };

    Ok(StoredBatch {
        position,
        tenant: row.get::<_, i64>(1).map_err(Error::from_sqlite)? as u64,
        tenant_seq,
        batch_id,
        credential: row.get::<_, i64>(4).map_err(Error::from_sqlite)? as u64,
        policy_version: row.get::<_, i64>(5).map_err(Error::from_sqlite)? as u64,
        ingested_ns: row.get(6).map_err(Error::from_sqlite)?,
        n: n as u64,
        sha256,
        state,
        auth_hold: auth_hold == 1,
        outcome,
        rejected_count: rejected_count.map(|v| v as u64),
        http_status: http_status.map(|v| v as u16),
        flags: flags as u32,
        payload,
    })
}

/// Per-tenant aggregate gathered while scanning retained rows.
struct TenantAgg {
    seqs: Vec<i64>,    // retained tenant_seq, sorted ascending
    pending: Vec<i64>, // retained pending tenant_seq, sorted ascending
    bytes: i64,
}

/// Scan every retained row and validate its digest, field lengths and metadata
/// (per-tenant sequence range and `tenant_usage` byte consistency), plus the
/// v2 settlement invariants. Refuses to open a corrupted database instead of
/// serving bad bytes later.
///
/// Format-independent. The v2→v3 migration then runs the strict suffix check;
/// every v3 open runs the conservation check. Returns the per-tenant aggregate
/// for the caller's format-specific invariant.
fn verify_rows_common(conn: &Connection) -> Result<HashMap<i64, TenantAgg>> {
    let mut stmt = conn
        .prepare(
            "SELECT pos, tenant, tenant_seq, batch_id, credential, policy_version, \
                  ingested_ns, n, sha256, state, auth_hold, auth_hold_ns, outcome, \
                  outcome_ns, http_status, rejected_count, delivery_flags, payload \
                  FROM batches ORDER BY pos ASC",
        )
        .map_err(Error::from_sqlite)?;
    let mut rows = stmt.query([]).map_err(Error::from_sqlite)?;
    let mut per_tenant: HashMap<i64, TenantAgg> = HashMap::new();
    while let Some(row) = rows.next().map_err(Error::from_sqlite)? {
        let b = stored_batch_from_row(row)?;
        let e = per_tenant.entry(b.tenant as i64).or_insert(TenantAgg {
            seqs: Vec::new(),
            pending: Vec::new(),
            bytes: 0,
        });
        e.seqs.push(b.tenant_seq);
        // Only genuinely unsettled rows (no recorded outcome) take part in the
        // pending-continuity check. A settled row with `outcome != NULL` keeps
        // its derived `Pending` state (quarantine: auth_hold=0, state=0) but is
        // not pending for the purpose of this invariant: later rows may have
        // been delivered and deleted while it stays quarantined (B1).
        if b.state == BatchState::Pending && b.outcome.is_none() {
            e.pending.push(b.tenant_seq);
        }
        e.bytes += b.payload.len() as i64;
    }
    drop(rows);
    drop(stmt);

    for (tenant, agg) in &mut per_tenant {
        agg.seqs.sort_unstable();
        agg.pending.sort_unstable();

        let (bytes, high_water): (i64, i64) = conn
            .query_row(
                "SELECT COALESCE((SELECT bytes FROM tenant_usage WHERE tenant = ?1), 0), \
                        COALESCE((SELECT seq FROM tenant_usage WHERE tenant = ?1), 0)",
                params![tenant],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(Error::from_sqlite)?;

        // (1) Every retained sequence is in `[1, high_water]`: the upper bound
        // here, the lower bound (and uniqueness) enforced by the scan/schema.
        let max_seq = agg.seqs.last().copied().unwrap_or(0);
        if max_seq > high_water {
            return Err(Error::new(
                ErrorKind::Corrupt,
                format!(
                    "tenant {tenant} retained tenant_seq {max_seq} exceeds usage seq {high_water}"
                ),
            ));
        }
        // (2) Retained bytes reconcile exactly.
        if agg.bytes != bytes {
            return Err(Error::new(
                ErrorKind::Corrupt,
                format!(
                    "tenant {tenant} usage bytes {bytes} != retained {}",
                    agg.bytes
                ),
            ));
        }
    }

    // A tenant present in tenant_usage with no retained rows must have
    // reclaimed all its bytes (its sequence is preserved).
    let mut stmt = conn
        .prepare("SELECT tenant, bytes FROM tenant_usage")
        .map_err(Error::from_sqlite)?;
    let mut rows = stmt.query([]).map_err(Error::from_sqlite)?;
    while let Some(row) = rows.next().map_err(Error::from_sqlite)? {
        let tenant: i64 = row.get(0).map_err(Error::from_sqlite)?;
        let bytes: i64 = row.get(1).map_err(Error::from_sqlite)?;
        if !per_tenant.contains_key(&tenant) && bytes != 0 {
            return Err(Error::new(
                ErrorKind::Corrupt,
                format!("tenant {tenant} has no rows but {bytes} bytes retained"),
            ));
        }
    }

    // v2-aware settlement invariants (C9/C10). Outcome codes: 1=accepted,
    // 6=legacy_unresolved (see [`Outcome`]).
    //
    // `accepted` without an authority hold must have been deleted by settle,
    // so any surviving such row is a bug (or tampering).
    let accepted_unheld: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM batches WHERE outcome = 1 AND auth_hold = 0",
            [],
            |r| r.get(0),
        )
        .map_err(Error::from_sqlite)?;
    if accepted_unheld != 0 {
        return Err(Error::new(
            ErrorKind::Corrupt,
            format!("{accepted_unheld} accepted rows remain without an authority hold"),
        ));
    }
    // Unknown outcome codes are refused, never served.
    let unknown_outcome: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM batches WHERE outcome IS NOT NULL \
             AND outcome NOT IN (1, 2, 3, 4, 5, 6)",
            [],
            |r| r.get(0),
        )
        .map_err(Error::from_sqlite)?;
    if unknown_outcome != 0 {
        return Err(Error::new(
            ErrorKind::Corrupt,
            format!("{unknown_outcome} rows with an unknown outcome code"),
        ));
    }
    // A legacy I3 hold (`state=1`) must have been classified to
    // legacy_unresolved by migration; anything else is a bug.
    let state_without_legacy: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM batches WHERE state = 1 \
             AND (outcome IS NULL OR outcome != 6)",
            [],
            |r| r.get(0),
        )
        .map_err(Error::from_sqlite)?;
    if state_without_legacy != 0 {
        return Err(Error::new(
            ErrorKind::Corrupt,
            format!("{state_without_legacy} legacy-held rows without outcome=legacy_unresolved"),
        ));
    }
    Ok(per_tenant)
}

/// Strict v2 pending-suffix invariant (the old (3)): if any pending row exists,
/// the range `[first_pending, high_water]` must be fully covered by retained
/// rows (pending or held); older held rows below `first_pending` may be sparse.
///
/// This holds only for files written by an in-order consumer, so it is used
/// solely by the v2→v3 migration to prove that every missing sequence was a
/// legitimate settle/retire delete. v3 files, which permit out-of-order
/// settlement, use [`check_conservation_v3`] instead.
fn check_strict_suffix_v2(conn: &Connection, per_tenant: &HashMap<i64, TenantAgg>) -> Result<()> {
    for (tenant, agg) in per_tenant {
        let high_water: i64 = conn
            .query_row(
                "SELECT COALESCE((SELECT seq FROM tenant_usage WHERE tenant = ?1), 0)",
                params![tenant],
                |r| r.get(0),
            )
            .map_err(Error::from_sqlite)?;
        if let Some(&first_pending) = agg.pending.first() {
            // `agg.seqs` is sorted and unique; the retained suffix from
            // `first_pending` must be exactly the contiguous run up to
            // `high_water`.
            let idx = agg.seqs.partition_point(|&s| s < first_pending);
            let above = &agg.seqs[idx..];
            if above.first() != Some(&first_pending)
                || above.last() != Some(&high_water)
                || above.len() as i64 != high_water - first_pending + 1
            {
                return Err(Error::new(
                    ErrorKind::Corrupt,
                    format!(
                        "tenant {tenant} retained sequence has a gap in [{first_pending}, {high_water}]"
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// v3 conservation invariant (3′): per tenant, every assigned sequence is
/// either retained or counted as deleted, so `retained + retired == high_water`
/// (with `retired >= 0`). This accepts legitimate sparse pending rows after
/// out-of-order settlement — each delete was counted — while still refusing
/// genuine loss (any lost row leaves `retained + retired == high_water - 1`).
fn check_conservation_v3(conn: &Connection, per_tenant: &HashMap<i64, TenantAgg>) -> Result<()> {
    let mut usage: HashMap<i64, (i64, i64)> = HashMap::new(); // tenant -> (seq, retired)
    {
        let mut stmt = conn
            .prepare("SELECT tenant, seq, retired FROM tenant_usage")
            .map_err(Error::from_sqlite)?;
        let mut rows = stmt.query([]).map_err(Error::from_sqlite)?;
        while let Some(row) = rows.next().map_err(Error::from_sqlite)? {
            let tenant: i64 = row.get(0).map_err(Error::from_sqlite)?;
            let seq: i64 = row.get(1).map_err(Error::from_sqlite)?;
            let retired: i64 = row.get(2).map_err(Error::from_sqlite)?;
            usage.insert(tenant, (seq, retired));
        }
    }
    for (tenant, agg) in per_tenant {
        let (seq, retired) = usage.get(tenant).copied().unwrap_or((0, 0));
        if retired < 0 {
            return Err(Error::new(
                ErrorKind::Corrupt,
                format!("tenant {tenant} retired {retired} is negative"),
            ));
        }
        let retained = agg.seqs.len() as i64;
        // `retired` is attacker-controlled on-disk data; use checked arithmetic
        // so a huge value is refused as Corrupt instead of panicking (N1).
        let (sum, overflowed) = retained.overflowing_add(retired);
        if overflowed || sum != seq {
            return Err(Error::new(
                ErrorKind::Corrupt,
                format!(
                    "tenant {tenant} retained {retained} + retired {retired} != usage seq {seq}"
                ),
            ));
        }
    }
    for (tenant, (seq, retired)) in &usage {
        if *retired < 0 {
            return Err(Error::new(
                ErrorKind::Corrupt,
                format!("tenant {tenant} retired {retired} is negative"),
            ));
        }
        // A tenant with no retained rows must have retired exactly its
        // assigned sequence count (bytes already reconciled in common).
        if !per_tenant.contains_key(tenant) && *retired != *seq {
            return Err(Error::new(
                ErrorKind::Corrupt,
                format!("tenant {tenant} has no rows but retired {retired} != seq {seq}"),
            ));
        }
    }
    Ok(())
}

/// Validate a database: common row checks, the conservation invariant, and
/// (format 4) the attempt-intent invariants.
fn verify_integrity(conn: &Connection) -> Result<()> {
    let per_tenant = verify_rows_common(conn)?;
    check_conservation_v3(conn, &per_tenant)?;
    verify_attempts(conn)
}

/// Format-4 attempt invariants: every intent references a retained row with a
/// matching `batch_id` and `tenant` and `outcome IS NULL`, and `(epoch, counter)`
/// is unique. Refuses a dangling or mis-identified intent instead of letting it
/// silently release (or leak) a charge later.
fn verify_attempts(conn: &Connection) -> Result<()> {
    // `(epoch, counter)` uniqueness: the schema UNIQUE constraint makes this
    // structurally impossible, but a foreign schema (or tampering) could lack
    // it, so assert the invariant explicitly.
    let (total, distinct): (i64, i64) = conn
        .query_row(
            "SELECT COUNT(*), COUNT(DISTINCT epoch || ':' || counter) FROM attempts",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(Error::from_sqlite)?;
    if total != distinct {
        return Err(Error::new(
            ErrorKind::Corrupt,
            format!("{total} intents but {distinct} distinct (epoch, counter)"),
        ));
    }

    let mut stmt = conn
        .prepare(
            "SELECT a.pos, a.batch_id, a.tenant, b.batch_id, b.tenant, b.outcome \
             FROM attempts a LEFT JOIN batches b ON b.pos = a.pos",
        )
        .map_err(Error::from_sqlite)?;
    let mut rows = stmt.query([]).map_err(Error::from_sqlite)?;
    while let Some(row) = rows.next().map_err(Error::from_sqlite)? {
        let pos: i64 = row.get(0).map_err(Error::from_sqlite)?;
        let a_batch: Vec<u8> = row.get(1).map_err(Error::from_sqlite)?;
        let a_tenant: i64 = row.get(2).map_err(Error::from_sqlite)?;
        let b_batch: Option<Vec<u8>> = row.get(3).map_err(Error::from_sqlite)?;
        let b_tenant: Option<i64> = row.get(4).map_err(Error::from_sqlite)?;
        let b_outcome: Option<Option<i64>> = row.get(5).map_err(Error::from_sqlite)?;
        let (b_batch, b_tenant, b_outcome) = match (b_batch, b_tenant, b_outcome) {
            (Some(bb), Some(bt), bo) => (bb, bt, bo),
            _ => {
                return Err(Error::new(
                    ErrorKind::Corrupt,
                    format!("intent at position {pos} references a missing row"),
                ));
            }
        };
        if b_batch != a_batch {
            return Err(Error::new(
                ErrorKind::Corrupt,
                format!("intent at position {pos} has a mismatched batch_id"),
            ));
        }
        if b_tenant != a_tenant {
            return Err(Error::new(
                ErrorKind::Corrupt,
                format!("intent at position {pos} has a mismatched tenant"),
            ));
        }
        if b_outcome.is_some() {
            return Err(Error::new(
                ErrorKind::Corrupt,
                format!("intent at position {pos} references a settled row"),
            ));
        }
    }
    Ok(())
}

fn writer_main(mut conn: Connection, rx: mpsc::Receiver<Command>, inner: Arc<Inner>) {
    loop {
        let first = match rx.recv() {
            Ok(c) => c,
            Err(_) => break, // all senders dropped
        };
        dequeue(&inner, &first);

        let mut group = vec![first];
        let mut group_bytes = group[0].payload_bytes();
        while group.len() < inner.group_max_requests {
            match rx.try_recv() {
                Ok(cmd) => {
                    dequeue(&inner, &cmd);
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
            let deadline = Instant::now() + inner.group_linger;
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining == Duration::ZERO {
                    break;
                }
                match rx.recv_timeout(remaining) {
                    Ok(cmd) => {
                        dequeue(&inner, &cmd);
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

        // Separate from ACK: throttle WAL growth by policy, faulting on a
        // checkpoint I/O error and never retrying the sync.
        checkpoint_wal(&conn, &inner);
    }
}

fn dequeue(inner: &Inner, cmd: &Command) {
    let bytes = cmd.payload_bytes();
    if bytes > 0 {
        inner.queued_bytes.fetch_sub(bytes as u64, Ordering::SeqCst);
    }
}

fn wal_ckpt_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<(i64, i64, i64)> {
    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
}

/// Explicit post-ACK WAL checkpoint. Runs the two-stage checkpoint (copy+sync
/// frames, then reset/truncate) with the pause failpoint between the stages so
/// the crash suite can interrupt a checkpoint that has already synced the
/// database file but not yet reset the WAL. A busy reset (pinned reader) is
/// normal; any other error latches the partition (no retry).
fn checkpoint_wal(conn: &Connection, inner: &Inner) {
    // Never checkpoint once faulted.
    if inner.faulted.load(Ordering::SeqCst) {
        return;
    }
    let should_checkpoint = inner.max_pages.is_some()
        || inner.wal_checkpoint_bytes == 0
        || wal_size(inner) > inner.wal_checkpoint_bytes;
    if !should_checkpoint {
        return;
    }

    // Stage 1: copy all WAL frames into the database and sync it (FULL); the
    // WAL stays intact so a crash here is still fully recoverable.
    if conn
        .query_row("PRAGMA wal_checkpoint(FULL)", [], wal_ckpt_row)
        .is_err()
    {
        inner.faulted.store(true, Ordering::SeqCst);
        return;
    }

    // Stage 2: pause failpoint between the database sync and the WAL reset.
    let _ = failpoint::maybe_trigger(&inner.failpoint, Failpoint::DuringCheckpoint);

    // Stage 3: reset/truncate the WAL. Busy (a pinned reader) is normal; any
    // other error latches the partition without retrying. The WAL bound is
    // enforced pre-commit in `commit_appends`/`commit_progress`, not here.
    match conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], wal_ckpt_row) {
        Ok(_) => {}
        Err(_) => {
            inner.faulted.store(true, Ordering::SeqCst);
        }
    }
}

/// Current WAL file size (0 when absent).
fn wal_size(inner: &Inner) -> u64 {
    fs::metadata(sidecar_path(&inner.path, "-wal"))
        .map(|m| m.len())
        .unwrap_or(0)
}

/// Retry `attempt` until it gets its lock, but not past `deadline`.
fn lock_by<G>(
    deadline: Instant,
    attempt: impl Fn() -> std::result::Result<G, TryLockError<G>>,
) -> Option<G> {
    loop {
        match attempt() {
            Ok(guard) => return Some(guard),
            Err(TryLockError::Poisoned(e)) => return Some(e.into_inner()),
            Err(TryLockError::WouldBlock) if Instant::now() >= deadline => return None,
            Err(TryLockError::WouldBlock) => std::thread::sleep(Duration::from_millis(1)),
        }
    }
}

fn commit_group(conn: &mut Connection, group: Vec<Command>, inner: &Arc<Inner>) {
    // The shared/exclusive commit/revoke barrier spans both sub-transactions,
    // so an authority change made under the exclusive side cannot fall between
    // the commit guard's check and COMMIT.
    inner.commit_turn.fetch_add(1, Ordering::SeqCst); // waiting
    drop(
        inner
            .barrier_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
    );
    let _barrier = inner
        .barrier
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    inner.commit_turn.fetch_add(1, Ordering::SeqCst); // has its turn

    // Progress (retire/hold/checkpoint) commits first in its own transaction
    // so a full or failing append group can never lose delivery progress or
    // retirement.
    let mut progress = Vec::new();
    let mut appends = Vec::new();
    for cmd in group {
        match cmd {
            Command::Append(_) => appends.push(cmd),
            _ => progress.push(cmd),
        }
    }

    if !progress.is_empty() && !commit_progress(conn, progress, inner) {
        // Progress hard-error faulted the partition; appends are refused.
        if !appends.is_empty() {
            reply_all_err(appends, Error::new(ErrorKind::Faulted, "partition faulted"));
        }
        return;
    }
    if !appends.is_empty() {
        commit_appends(conn, appends, inner);
    }
}

/// Commit retirement, holds and checkpoints. Returns false only when a hard
/// error faulted the partition (the group has already been replied to).
///
/// Each command commits in its own transaction: SQLite rolls back the *whole*
/// transaction on SQLITE_FULL (savepoints included), so per-command
/// transactions are what let a grouped retirement still free space when a
/// grouped checkpoint hits the page cap. A pre-commit `Full` here is a capacity
/// refusal (roll back, reply `Full`, stay live), never a partition fault.
fn commit_progress(conn: &mut Connection, group: Vec<Command>, inner: &Arc<Inner>) -> bool {
    // Maintenance WAL bound: refuse progress (Full) once the WAL exceeds
    // max_wal_bytes + maintenance_headroom, without faulting, so repeated
    // checkpoints/retirement under a pinned reader stay bounded.
    if wal_size(inner)
        > inner
            .max_wal_bytes
            .saturating_add(inner.maintenance_headroom)
    {
        reply_all_err(
            group,
            Error::new(
                ErrorKind::Full,
                "WAL maintenance bound reached while a reader pins the log",
            ),
        );
        return true; // partition stays live
    }

    let now = now_ns();
    let mut preps: Vec<Prep> = Vec::with_capacity(group.len());
    for cmd in &group {
        let tx = match conn.transaction_with_behavior(TransactionBehavior::Immediate) {
            Ok(tx) => tx,
            Err(e) => {
                let e = Error::from_sqlite(e);
                inner.faulted.store(true, Ordering::SeqCst);
                reply_all_err(group, e);
                return false;
            }
        };
        let step: Result<Prep> = match cmd {
            Command::Retire { position, .. } => retire_rows(&tx, *position).map(Prep::OkRetire),
            Command::Hold {
                tenant,
                credential,
                position,
                ..
            } => tx
                .execute(
                    HOLD_SQL,
                    params![now, *position, *tenant as i64, *credential as i64],
                )
                .map(|n| Prep::OkHold(n as u64))
                .map_err(Error::from_sqlite),
            Command::Settle {
                position,
                batch_id,
                settlement,
                ..
            } => {
                // S2: a non-faulting settle refusal injected once (or the first
                // N times) per open. It returns `Full` before any row change,
                // so the transaction rolls back and the partition stays live;
                // the consumer retries only the settle and never re-dispatches.
                match failpoint::maybe_trigger(&inner.failpoint, Failpoint::SettleRejectOnce) {
                    Ok(()) => {
                        settle_row(&tx, *position, batch_id, *settlement, now).map(Prep::OkSettle)
                    }
                    Err(e) => Err(e),
                }
            }
            Command::MarkFlags {
                position,
                batch_id,
                flags,
                ..
            } => {
                // S4b: a non-faulting mark refusal injected once (or the first
                // N times) per open. It returns `Full` before any row change,
                // so the transaction rolls back and the partition stays live;
                // the consumer retries only the mark and never re-dispatches.
                match failpoint::maybe_trigger(&inner.failpoint, Failpoint::MarkRejectOnce) {
                    Ok(()) => {
                        mark_flags_row(&tx, *position, batch_id, *flags).map(Prep::OkMarkFlags)
                    }
                    Err(e) => Err(e),
                }
            }
            Command::HoldAuthority {
                tenant, credential, ..
            } => tx
                .execute(
                    HOLD_AUTHORITY_SQL,
                    params![now, *tenant as i64, *credential as i64],
                )
                .map(|n| Prep::OkHoldAuthority(n as u64))
                .map_err(Error::from_sqlite),
            Command::Checkpoint {
                consumer, position, ..
            } => tx
                .execute(CHECKPOINT_SQL, params![consumer, position, now])
                .map(|_| Prep::OkCheckpoint)
                .map_err(Error::from_sqlite),
            Command::BeginAttempts {
                intents,
                max_outstanding,
                ..
            } => {
                // S6a: a non-faulting begin-attempts refusal injected once per
                // open. It returns `Full` before any row change, so the
                // transaction rolls back and the partition stays live; the
                // caller retries only the begin, never re-derives intents.
                match failpoint::maybe_trigger(&inner.failpoint, Failpoint::BeginAttemptsRejectOnce)
                {
                    Ok(()) => begin_attempts_tx(&tx, intents, *max_outstanding, now)
                        .map(|_| Prep::OkBeginAttempts),
                    Err(e) => Err(e),
                }
            }
            Command::EndAttempts { attempts, .. } => {
                end_attempts_tx(&tx, attempts).map(Prep::OkEndAttempts)
            }
            Command::BindRegistry { id, .. } => {
                bind_registry_tx(&tx, *id).map(Prep::OkBindRegistry)
            }
            Command::SetAttemptMode { mode, .. } => {
                set_attempt_mode_tx(&tx, *mode).map(|_| Prep::OkSetAttemptMode)
            }
            Command::Append(_) => unreachable!("progress phase has no appends"),
        };
        match step {
            Ok(prep) => {
                // A progress COMMIT failure is ambiguous (we cannot know whether
                // it committed): fault the partition exactly like the append
                // path, rather than treating any kind as a recoverable refusal.
                if let Err(e) =
                    failpoint::maybe_trigger(&inner.failpoint, Failpoint::ProgressCommitError)
                {
                    drop(tx);
                    inner.faulted.store(true, Ordering::SeqCst);
                    reply_all_err(group, e);
                    return false;
                }
                match tx.commit() {
                    Ok(()) => {
                        inner.syncs.fetch_add(1, Ordering::SeqCst);
                        // S4b crash window: pause after the ambiguity mark
                        // commits but before the reply, so a SIGKILL here keeps
                        // the flags durable while the consumer never sees the
                        // reply (it never re-dispatches).
                        if matches!(cmd, Command::MarkFlags { .. }) {
                            let _ = failpoint::maybe_trigger(
                                &inner.failpoint,
                                Failpoint::MarkAfterCommit,
                            );
                        }
                        // S6c crash windows: pause after a begin-attempts (the
                        // intents are durable, the send never happened) and
                        // after an end-attempts (the release is durable, the
                        // reply never arrived) — before the reply.
                        if matches!(cmd, Command::BeginAttempts { .. }) {
                            let _ = failpoint::maybe_trigger(
                                &inner.failpoint,
                                Failpoint::BeginAttemptsAfterCommit,
                            );
                        }
                        if matches!(cmd, Command::EndAttempts { .. }) {
                            let _ = failpoint::maybe_trigger(
                                &inner.failpoint,
                                Failpoint::EndAttemptsAfterCommit,
                            );
                        }
                        preps.push(prep);
                    }
                    Err(e) => {
                        let e = Error::from_sqlite(e);
                        inner.faulted.store(true, Ordering::SeqCst);
                        reply_all_err(group, e);
                        return false;
                    }
                }
            }
            Err(e)
                if matches!(
                    e.kind,
                    ErrorKind::Full | ErrorKind::AttemptBudget | ErrorKind::Conflict
                ) =>
            {
                // A non-faulting refusal (capacity, attempt budget or attempt
                // conflict): the transaction rolled back, the partition stays
                // live, and the caller retries only this command.
                drop(tx);
                preps.push(Prep::Reject(e));
            }
            Err(e) => {
                drop(tx);
                inner.faulted.store(true, Ordering::SeqCst);
                reply_all_err(group, e);
                return false;
            }
        }
    }
    reply_success(group, preps);
    true
}

/// Commit appends with per-request refusal for guard/tenant-quota/global-quota
/// misses and the WAL bound, and a whole-group rollback (partition stays live)
/// for a real SQLITE_FULL.
fn commit_appends(conn: &mut Connection, group: Vec<Command>, inner: &Arc<Inner>) {
    // Append WAL bound: refuse appends (Full) before the transaction once the
    // WAL exceeds its bound (a pinned reader prevents truncation). Progress was
    // already committed in its own transaction.
    if wal_size(inner) > inner.max_wal_bytes {
        reply_all_err(
            group,
            Error::new(
                ErrorKind::Full,
                "WAL bound reached while a reader pins the log",
            ),
        );
        return;
    }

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
    let mut full: Option<Error> = None;

    for cmd in &group {
        let Command::Append(req) = cmd else {
            unreachable!("append phase has only appends")
        };
        let _ = failpoint::maybe_trigger(&inner.failpoint, Failpoint::BeforeInsert);
        // Per-request refusal for guard/tenant-quota/global-quota: reject just
        // this request, never the group.
        if let Err(e) = quota_check(&tx, &req.batch, inner) {
            preps.push(Prep::Reject(e));
            continue;
        }
        match insert_row(&tx, &req.batch, now) {
            Ok(appended) => preps.push(Prep::OkAppend(appended)),
            Err(e) if e.kind == ErrorKind::Full => {
                // Real SQLITE_FULL: SQLite rolls back the whole transaction.
                full = Some(e);
                break;
            }
            Err(e) => {
                hard_error = Some(e);
                break;
            }
        }
        let _ = failpoint::maybe_trigger(&inner.failpoint, Failpoint::AfterInsert);
    }

    if let Some(e) = hard_error {
        drop(tx); // roll back best-effort; the partition is faulted regardless
        inner.faulted.store(true, Ordering::SeqCst);
        reply_all_err(group, e);
        return;
    }
    if let Some(e) = full {
        // SQLITE_FULL already rolled back the whole transaction (SQLite frees
        // the page cache on DiskFull, so COMMIT was never reached and nothing
        // is acknowledged). Reply Full to every waiter and stay live.
        drop(tx);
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
    // count the sync only if at least one batch actually committed (an
    // all-refused group performs no data sync).
    let mut max_pos = 0i64;
    for p in &preps {
        if let Prep::OkAppend(a) = p {
            max_pos = max_pos.max(a.position);
        }
    }
    if max_pos > 0 {
        inner.committed.store(max_pos as u64, Ordering::SeqCst);
        inner.syncs.fetch_add(1, Ordering::SeqCst);
    }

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

/// Delete retired rows and reclaim their bytes from `tenant_usage` in the same
/// transaction (quota is freed and `retired` counted atomically; the tenant
/// sequence is kept).
fn retire_rows(tx: &Transaction<'_>, position: Position) -> Result<u64> {
    let mut per_tenant: HashMap<i64, (i64, i64)> = HashMap::new(); // (bytes, count)
    let mut count = 0i64;
    {
        let mut stmt = tx.prepare(RETIRE_SQL).map_err(Error::from_sqlite)?;
        let mut rows = stmt.query(params![position]).map_err(Error::from_sqlite)?;
        while let Some(row) = rows.next().map_err(Error::from_sqlite)? {
            let tenant: i64 = row.get(0).map_err(Error::from_sqlite)?;
            let bytes: i64 = row.get(1).map_err(Error::from_sqlite)?;
            let e = per_tenant.entry(tenant).or_insert((0, 0));
            e.0 += bytes;
            e.1 += 1;
            count += 1;
        }
    }
    for (tenant, (bytes, n)) in per_tenant {
        tx.execute(
            "UPDATE tenant_usage SET bytes = MAX(0, bytes - ?1), retired = retired + ?2 WHERE tenant = ?3",
            params![bytes, n, tenant],
        )
        .map_err(Error::from_sqlite)?;
    }
    Ok(count as u64)
}

/// Settle one batch scoped to `(position, batch_id)` (C10). Runs inside the
/// caller's IMMEDIATE transaction on the writer thread. Wrong identity or a
/// conflicting settlement never deletes, changes or counts as new progress.
fn settle_row(
    tx: &Transaction<'_>,
    position: Position,
    batch_id: &[u8; 16],
    settlement: Settlement,
    now: i64,
) -> Result<Settled> {
    let existing: Option<(Option<i64>, i64, i64, i64, i64)> = tx
        .query_row(
            SETTLE_SELECT_SQL,
            params![position, batch_id.to_vec()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()
        .map_err(Error::from_sqlite)?;
    let Some((outcome, auth_hold, tenant, n, bytes)) = existing else {
        // No row at (position, batch_id): a wrong identity or an already
        // deleted row. Change nothing.
        return Ok(Settled::Absent);
    };
    if outcome.is_some() {
        // Already settled (any outcome): never change or delete it.
        return Ok(Settled::AlreadySettled);
    }

    // S6a attempt reconciliation. An intent at this position constrains the
    // settle: a settle naming a different attempt (a stale settle) or naming no
    // attempt on an active row is a `Conflict` and rolls back. A matching
    // attempt is deleted in this same transaction, so a settle fault rolls the
    // intent back with the row (F6).
    let stored: Option<(i64, i64)> = tx
        .query_row(
            "SELECT epoch, counter FROM attempts WHERE pos = ?1",
            params![position],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(Error::from_sqlite)?;
    let release: Option<AttemptId> = match (settlement.attempt, stored) {
        (Some(a), Some((e, c))) => {
            if (e, c) != (a.epoch as i64, a.counter as i64) {
                return Err(Error::new(
                    ErrorKind::Conflict,
                    format!(
                        "settle attempt {:?} does not match the intent at position {position}",
                        a
                    ),
                ));
            }
            Some(a)
        }
        // No intent: nothing to release (legacy settle, or the attempt was
        // already ended). Proceed unchanged.
        (Some(_), None) => None,
        (None, Some(_)) => {
            return Err(Error::new(
                ErrorKind::Conflict,
                format!(
                    "settle without an attempt on a row with an outstanding intent at position {position}"
                ),
            ));
        }
        (None, None) => None,
    };

    // A partial count greater than the batch's own record count cannot be a
    // truthful per-record disposition; store it raw and flag it.
    let mut flags = settlement.flags;
    if settlement.outcome == Outcome::Partial {
        if let Some(rejected) = settlement.rejected_count {
            if rejected > n as u64 {
                flags |= FLAG_INVALID_PARTIAL;
            }
        }
    }
    // The consumer never dispatches a row that is already authority-held, so a
    // settle landing on a held row can only be the reply to an in-flight send
    // that raced a revoke (C17): mark it revoked-after-dispatch.
    if auth_hold == 1 {
        flags |= FLAG_REVOKED_AFTER_DISPATCH;
    }

    let changed = tx
        .execute(
            SETTLE_UPDATE_SQL,
            params![
                settlement.outcome.to_i64(),
                now,
                settlement.http_status.map(|s| s as i64),
                settlement.rejected_count.map(|c| c as i64),
                flags as i64,
                position,
                batch_id.to_vec(),
            ],
        )
        .map_err(Error::from_sqlite)?;
    if changed == 0 {
        // Unreachable in the same transaction (we checked `outcome IS NULL`
        // above); treat defensively as already settled, never delete.
        return Ok(Settled::AlreadySettled);
    }

    // Release the matching intent in the same transaction as the settle, so a
    // settle fault (F6) rolls both back together.
    if let Some(a) = release {
        tx.execute(
            "DELETE FROM attempts WHERE epoch = ?1 AND counter = ?2",
            params![a.epoch as i64, a.counter as i64],
        )
        .map_err(Error::from_sqlite)?;
    }

    if settlement.outcome == Outcome::Accepted && auth_hold == 0 {
        tx.execute(SETTLE_DELETE_SQL, params![position, batch_id.to_vec()])
            .map_err(Error::from_sqlite)?;
        tx.execute(SETTLE_RECLAIM_SQL, params![bytes, tenant])
            .map_err(Error::from_sqlite)?;
        Ok(Settled::Deleted)
    } else {
        Ok(Settled::Recorded)
    }
}

/// Durably OR `flags` into `delivery_flags` of the unsettled row at
/// `(position, batch_id)` (S4b). The authority-hold value is irrelevant: a
/// held-but-unsettled row is marked too. Never sets `outcome`, never deletes,
/// and never changes a settled row.
fn mark_flags_row(
    tx: &Transaction<'_>,
    position: Position,
    batch_id: &[u8; 16],
    flags: u32,
) -> Result<Settled> {
    let outcome: Option<Option<i64>> = tx
        .query_row(
            MARK_FLAGS_SELECT_SQL,
            params![position, batch_id.to_vec()],
            |r| r.get(0),
        )
        .optional()
        .map_err(Error::from_sqlite)?;
    let Some(outcome) = outcome else {
        // No row at (position, batch_id): wrong identity or already deleted.
        return Ok(Settled::Absent);
    };
    if outcome.is_some() {
        // Already settled (any outcome): never change its flags.
        return Ok(Settled::AlreadySettled);
    }
    let changed = tx
        .execute(
            MARK_FLAGS_SQL,
            params![flags as i64, position, batch_id.to_vec()],
        )
        .map_err(Error::from_sqlite)?;
    if changed == 0 {
        // Unreachable in the same transaction (outcome IS NULL above); treat
        // defensively as already settled, never overwrite.
        return Ok(Settled::AlreadySettled);
    }
    Ok(Settled::Recorded)
}

/// Durably record a group of attempt intents (S6a). Runs inside the caller's
/// IMMEDIATE transaction on the writer thread; all-or-nothing (any refusal
/// rolls the whole transaction back).
///
/// * `AttemptBudget` when `|attempts| + intents.len() > max_outstanding`.
/// * `Conflict` when an intent targets a row that is absent, settled, held or
///   mis-identified (`batch_id`/`tenant`), when its position already has an
///   intent, or when its `(epoch, counter)` duplicates another intent.
fn begin_attempts_tx(
    tx: &Transaction<'_>,
    intents: &[AttemptIntent],
    max_outstanding: usize,
    now: i64,
) -> Result<()> {
    let count: i64 = tx
        .query_row("SELECT COUNT(*) FROM attempts", [], |r| r.get(0))
        .map_err(Error::from_sqlite)?;
    if count as usize + intents.len() > max_outstanding {
        return Err(Error::new(
            ErrorKind::AttemptBudget,
            format!(
                "attempt budget: {count} outstanding + {} > {max_outstanding}",
                intents.len()
            ),
        ));
    }

    for intent in intents {
        // The row must exist, be open, and match the intent's identity exactly.
        let row: Option<(Vec<u8>, i64, Option<i64>, i64)> = tx
            .query_row(
                "SELECT batch_id, tenant, outcome, auth_hold FROM batches WHERE pos = ?1",
                params![intent.position],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()
            .map_err(Error::from_sqlite)?;
        let Some((batch_id, tenant, outcome, auth_hold)) = row else {
            return Err(Error::new(
                ErrorKind::Conflict,
                format!("no row at position {}", intent.position),
            ));
        };
        if batch_id != intent.batch_id.to_vec() {
            return Err(Error::new(
                ErrorKind::Conflict,
                format!("batch_id mismatch at position {}", intent.position),
            ));
        }
        if tenant != intent.tenant as i64 {
            return Err(Error::new(
                ErrorKind::Conflict,
                format!("tenant mismatch at position {}", intent.position),
            ));
        }
        if outcome.is_some() {
            return Err(Error::new(
                ErrorKind::Conflict,
                format!("row at position {} is already settled", intent.position),
            ));
        }
        if auth_hold != 0 {
            return Err(Error::new(
                ErrorKind::Conflict,
                format!("row at position {} is held", intent.position),
            ));
        }
        // Insert. The schema constraints are the enforcement for "one intent
        // per batch" (`pos PRIMARY KEY`) and "globally unique attempt id"
        // (`UNIQUE(epoch, counter)`); a violation is a clean `Conflict`, not an
        // I/O fault. Relying on the constraint (not a read-then-insert race)
        // is what makes dropping the `pos` key a detectable mutation (T1's
        // negative control).
        if let Err(e) = tx.execute(
            "INSERT INTO attempts(pos, batch_id, tenant, epoch, counter, started_ns) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                intent.position,
                intent.batch_id.to_vec(),
                intent.tenant as i64,
                intent.attempt.epoch as i64,
                intent.attempt.counter as i64,
                now,
            ],
        ) {
            if let rusqlite::Error::SqliteFailure(f, _) = &e {
                if f.code == ErrorCode::ConstraintViolation {
                    return Err(Error::new(
                        ErrorKind::Conflict,
                        format!(
                            "attempt conflict at position {} (duplicate position or attempt id)",
                            intent.position
                        ),
                    ));
                }
            }
            return Err(Error::from_sqlite(e));
        }
    }
    Ok(())
}

/// Durably release intents on terminal-without-commit evidence (S6a). Deletes
/// by exact `(epoch, counter)` identity — never by position — so a stale end can
/// never remove a newer intent. Returns the number deleted.
fn end_attempts_tx(tx: &Transaction<'_>, attempts: &[AttemptId]) -> Result<u64> {
    let mut total = 0u64;
    for a in attempts {
        let n = tx
            .execute(
                "DELETE FROM attempts WHERE epoch = ?1 AND counter = ?2",
                params![a.epoch as i64, a.counter as i64],
            )
            .map_err(Error::from_sqlite)?;
        total += n as u64;
    }
    Ok(total)
}

/// Durably bind (or compare against) the sink registry ID (S6a). Runs inside
/// the caller's IMMEDIATE transaction.
fn bind_registry_tx(tx: &Transaction<'_>, id: [u8; 16]) -> Result<RegistryBinding> {
    let existing: Option<String> = tx
        .query_row(
            "SELECT value FROM meta WHERE key = 'registry_id'",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(Error::from_sqlite)?;
    let hex = hex_encode(&id);
    match existing {
        None => {
            tx.execute(
                "INSERT INTO meta(key, value) VALUES('registry_id', ?1)",
                params![hex],
            )
            .map_err(Error::from_sqlite)?;
            Ok(RegistryBinding::Bound)
        }
        Some(v) if v == hex => Ok(RegistryBinding::Matches),
        // A different or corrupt stored ID: Mismatch, nothing changed.
        Some(_) => Ok(RegistryBinding::Mismatch),
    }
}

/// 16 bytes → 32 lowercase hex characters (registry ID wire form).
fn hex_encode(bytes: &[u8; 16]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(32);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0xf) as usize] as char);
    }
    s
}

/// 32 lowercase hex characters → 16 bytes (`None` on a non-hex/odd-length
/// string). Inverse of [`hex_encode`].
fn hex_decode(s: &str) -> Option<[u8; 16]> {
    if s.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

/// Durably record (or clear) the attempt-accounting mode (S6c). Runs inside the
/// caller's IMMEDIATE transaction; `None` deletes the meta row.
fn set_attempt_mode_tx(tx: &Transaction<'_>, mode: Option<AttemptMode>) -> Result<()> {
    match mode {
        None => {
            tx.execute("DELETE FROM meta WHERE key = 'attempt_mode'", [])
                .map_err(Error::from_sqlite)?;
        }
        Some(AttemptMode::Probe) => {
            tx.execute(
                "INSERT INTO meta(key, value) VALUES('attempt_mode', ?1) \
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![MODE_PROBE],
            )
            .map_err(Error::from_sqlite)?;
        }
        Some(AttemptMode::Legacy) => {
            tx.execute(
                "INSERT INTO meta(key, value) VALUES('attempt_mode', ?1) \
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![MODE_LEGACY],
            )
            .map_err(Error::from_sqlite)?;
        }
    }
    Ok(())
}

/// Per-request admission checks (guard, tenant quota, global quota). Errors are
/// per-request refusals, never a group or partition refusal.
fn quota_check(tx: &Transaction<'_>, batch: &Batch, inner: &Inner) -> Result<()> {
    if !inner
        .commit_guard
        .allow(batch.tenant, batch.credential, batch.policy_version)?
    {
        return Err(Error::new(
            ErrorKind::Rejected,
            format!(
                "credential barred by commit guard (tenant={}, credential={})",
                batch.tenant, batch.credential
            ),
        ));
    }

    // Quota reads propagate SQLite errors (never default to 0 on a real I/O
    // failure, which would silently skip the quota check).
    if let Some(q) = inner.tenant_byte_quota {
        let used: i64 = tx
            .query_row(
                "SELECT COALESCE((SELECT bytes FROM tenant_usage WHERE tenant = ?1), 0)",
                params![batch.tenant as i64],
                |r| r.get(0),
            )
            .map_err(Error::from_sqlite)?;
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
            .query_row(
                "SELECT COALESCE((SELECT SUM(bytes) FROM tenant_usage), 0)",
                [],
                |r| r.get(0),
            )
            .map_err(Error::from_sqlite)?;
        // Global capacity (503): per-request refusal, distinct from tenant
        // quota (429) and from a non-retryable too-large (413).
        if used as u64 + batch.payload.len() as u64 > q {
            return Err(Error::new(
                ErrorKind::Full,
                format!(
                    "global byte quota exceeded (used={used}, want={})",
                    batch.payload.len()
                ),
            ));
        }
    }

    Ok(())
}

/// Insert one batch row and update `tenant_usage`. SQLite errors here are a
/// real capacity (SQLITE_FULL) or I/O failure, not an admission refusal.
fn insert_row(tx: &Transaction<'_>, batch: &Batch, now: i64) -> Result<Appended> {
    let seq: i64 = tx
        .query_row(
            "SELECT COALESCE((SELECT seq FROM tenant_usage WHERE tenant = ?1), 0)",
            params![batch.tenant as i64],
            |r| r.get(0),
        )
        .map_err(Error::from_sqlite)?;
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
            (Command::Retire { reply, .. }, Prep::Reject(e)) => {
                let _ = reply.send(Err(e));
            }
            (Command::Hold { reply, .. }, Prep::OkHold(n)) => {
                let _ = reply.send(Ok(n));
            }
            (Command::Hold { reply, .. }, Prep::Reject(e)) => {
                let _ = reply.send(Err(e));
            }
            (Command::Settle { reply, .. }, Prep::OkSettle(s)) => {
                let _ = reply.send(Ok(s));
            }
            (Command::Settle { reply, .. }, Prep::Reject(e)) => {
                let _ = reply.send(Err(e));
            }
            (Command::MarkFlags { reply, .. }, Prep::OkMarkFlags(s)) => {
                let _ = reply.send(Ok(s));
            }
            (Command::MarkFlags { reply, .. }, Prep::Reject(e)) => {
                let _ = reply.send(Err(e));
            }
            (Command::HoldAuthority { reply, .. }, Prep::OkHoldAuthority(n)) => {
                let _ = reply.send(Ok(n));
            }
            (Command::HoldAuthority { reply, .. }, Prep::Reject(e)) => {
                let _ = reply.send(Err(e));
            }
            (Command::Checkpoint { reply, .. }, Prep::OkCheckpoint) => {
                let _ = reply.send(Ok(()));
            }
            (Command::Checkpoint { reply, .. }, Prep::Reject(e)) => {
                let _ = reply.send(Err(e));
            }
            (Command::BeginAttempts { reply, .. }, Prep::OkBeginAttempts) => {
                let _ = reply.send(Ok(()));
            }
            (Command::BeginAttempts { reply, .. }, Prep::Reject(e)) => {
                let _ = reply.send(Err(e));
            }
            (Command::EndAttempts { reply, .. }, Prep::OkEndAttempts(n)) => {
                let _ = reply.send(Ok(n));
            }
            (Command::EndAttempts { reply, .. }, Prep::Reject(e)) => {
                let _ = reply.send(Err(e));
            }
            (Command::BindRegistry { reply, .. }, Prep::OkBindRegistry(b)) => {
                let _ = reply.send(Ok(b));
            }
            (Command::BindRegistry { reply, .. }, Prep::Reject(e)) => {
                let _ = reply.send(Err(e));
            }
            (Command::SetAttemptMode { reply, .. }, Prep::OkSetAttemptMode) => {
                let _ = reply.send(Ok(()));
            }
            (Command::SetAttemptMode { reply, .. }, Prep::Reject(e)) => {
                let _ = reply.send(Err(e));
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
            Command::Settle { reply, .. } => {
                let _ = reply.send(Err(e.clone()));
            }
            Command::MarkFlags { reply, .. } => {
                let _ = reply.send(Err(e.clone()));
            }
            Command::HoldAuthority { reply, .. } => {
                let _ = reply.send(Err(e.clone()));
            }
            Command::Checkpoint { reply, .. } => {
                let _ = reply.send(Err(e.clone()));
            }
            Command::BeginAttempts { reply, .. } => {
                let _ = reply.send(Err(e.clone()));
            }
            Command::EndAttempts { reply, .. } => {
                let _ = reply.send(Err(e.clone()));
            }
            Command::BindRegistry { reply, .. } => {
                let _ = reply.send(Err(e.clone()));
            }
            Command::SetAttemptMode { reply, .. } => {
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
    // A database reachable through a second name (hard link) would bypass the
    // exclusive lock; reject it.
    if md.nlink() > 1 {
        return Err(Error::new(
            ErrorKind::InvalidStartup,
            format!("database has {} hard links, expected 1", md.nlink()),
        ));
    }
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

/// Resolve a database path to its real (symlink-free) location so the
/// exclusive lock and ownership checks key on file identity. For a file that
/// does not exist yet, canonicalize the parent and keep the file name.
fn resolve_path(path: &Path) -> Result<PathBuf> {
    match fs::canonicalize(path) {
        Ok(p) => Ok(p),
        Err(_) => {
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            let canon_parent = fs::canonicalize(parent)
                .map_err(|e| Error::io(format!("resolve {}: {e}", parent.display())))?;
            let name = path.file_name().ok_or_else(|| {
                Error::new(ErrorKind::InvalidStartup, "database path has no file name")
            })?;
            Ok(canon_parent.join(name))
        }
    }
}

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// v1 → v2 migration in one IMMEDIATE transaction: add the disposition
/// columns, create the partial index, classify every legacy `state=1` row via
/// the caller's classifier, and bump `format_version` to 2. A crash before
/// COMMIT rolls the whole transaction back (format 1 intact); after COMMIT the
/// database is complete format 2 — never a mix.
fn migrate_v1_v2(conn: &mut Connection, options: &OpenOptions) -> Result<()> {
    // Refuse a downgrade attempt: a database labeled `format_version=1` that
    // already carries the v2 columns is a v2 database with its version reset,
    // not a genuine v1 database. Migrating it would corrupt it, so refuse.
    let v2_columns: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('batches') WHERE name = 'outcome'",
            [],
            |r| r.get(0),
        )
        .map_err(Error::from_sqlite)?;
    if v2_columns > 0 {
        return Err(Error::new(
            ErrorKind::InvalidStartup,
            "unsupported format_version 1 (v2 columns already present; refusing downgrade)",
        ));
    }

    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(Error::from_sqlite)?;
    tx.execute_batch(MIGRATE_V1_V2_SQL)
        .map_err(Error::from_sqlite)?;
    tx.execute_batch(OPEN_INDEX_SQL)
        .map_err(Error::from_sqlite)?;

    // Classify every legacy held row before bumping the version.
    let mut legacy: Vec<(i64, LegacyClass)> = Vec::new();
    {
        let mut stmt = tx
            .prepare("SELECT pos, tenant, credential FROM batches WHERE state = 1")
            .map_err(Error::from_sqlite)?;
        let mut rows = stmt.query([]).map_err(Error::from_sqlite)?;
        while let Some(row) = rows.next().map_err(Error::from_sqlite)? {
            let pos: i64 = row.get(0).map_err(Error::from_sqlite)?;
            let tenant: i64 = row.get(1).map_err(Error::from_sqlite)?;
            let credential: i64 = row.get(2).map_err(Error::from_sqlite)?;
            let class = (options.legacy_hold_class)(tenant as u64, credential as u64);
            legacy.push((pos, class));
        }
    }
    let legacy_code = Outcome::LegacyUnresolved.to_i64();
    for (pos, class) in legacy {
        match class {
            LegacyClass::Active => {
                tx.execute(
                    "UPDATE batches SET outcome = ?1, \
                     delivery_flags = delivery_flags | ?2 WHERE pos = ?3",
                    params![legacy_code, FLAG_POSSIBLY_IN_SINK as i64, pos],
                )
                .map_err(Error::from_sqlite)?;
            }
            LegacyClass::RevokedOrMissing => {
                tx.execute(
                    "UPDATE batches SET outcome = ?1, auth_hold = 1, \
                     delivery_flags = delivery_flags | ?2 WHERE pos = ?3",
                    params![legacy_code, FLAG_POSSIBLY_IN_SINK as i64, pos],
                )
                .map_err(Error::from_sqlite)?;
            }
        }
    }

    tx.execute(
        "INSERT INTO meta(key, value) VALUES('format_version', ?1) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![FORMAT_VERSION_V2.to_string()],
    )
    .map_err(Error::from_sqlite)?;

    // Kill window between classification and COMMIT (migration crash test).
    let _ = failpoint::maybe_trigger(&options.failpoint, Failpoint::MigrateBeforeCommit);

    tx.commit().map_err(Error::from_sqlite)?;

    // Kill window after COMMIT (migration crash test): the migration is
    // durable and complete here, but the open has not yet finished.
    let _ = failpoint::maybe_trigger(&options.failpoint, Failpoint::MigrateAfterCommit);

    Ok(())
}

/// v2 → v3 migration in one IMMEDIATE transaction: run the strict v2 integrity
/// check (including the in-order pending-suffix invariant), then add the
/// `retired` column and backfill it as `seq - retained_count` per tenant, then
/// bump `format_version` to 3. A v2 file that fails the strict check is
/// refused (file untouched, still v2): the backfill never launders a gap that
/// v2 can detect; losses v2 never recorded (a held row below the first pending
/// row, a quarantined row, a wholly lost tenant, a lost first pending row) are
/// counted as retired — see the crate docs on v2 evidence limits. A crash
/// before COMMIT rolls the whole transaction back (intact v2, which the next
/// open continues from); after COMMIT the database is complete v3 — never a
/// mix.
fn migrate_v2_v3(conn: &mut Connection, options: &OpenOptions) -> Result<()> {
    // Refuse a downgrade attempt: a database labeled `format_version=2` that
    // already carries the v3 `retired` column is a v3 database with its version
    // reset, not a genuine v2 database. Migrating it would re-baseline the
    // counter, so refuse.
    let has_retired: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('tenant_usage') WHERE name = 'retired'",
            [],
            |r| r.get(0),
        )
        .map_err(Error::from_sqlite)?;
    if has_retired > 0 {
        return Err(Error::new(
            ErrorKind::InvalidStartup,
            "unsupported format_version 2 (v3 `retired` column already present; refusing downgrade)",
        ));
    }

    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(Error::from_sqlite)?;

    // Strict v2 check first: refuse a gap rather than laundering it into the
    // counter. Never re-baseline an existing v3 or a malformed file.
    let per_tenant = verify_rows_common(&tx)?;
    check_strict_suffix_v2(&tx, &per_tenant)?;

    tx.execute_batch("ALTER TABLE tenant_usage ADD COLUMN retired INTEGER NOT NULL DEFAULT 0;")
        .map_err(Error::from_sqlite)?;
    tx.execute(
        "UPDATE tenant_usage SET retired = seq - (SELECT COUNT(*) FROM batches \
         WHERE batches.tenant = tenant_usage.tenant)",
        [],
    )
    .map_err(Error::from_sqlite)?;

    // The strict check plus exact delete accounting guarantees `retired >= 0`;
    // assert it anyway so a bug cannot silently corrupt.
    let negative: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM tenant_usage WHERE retired < 0",
            [],
            |r| r.get(0),
        )
        .map_err(Error::from_sqlite)?;
    if negative != 0 {
        return Err(Error::new(
            ErrorKind::Corrupt,
            format!("{negative} tenants with negative retired after v2→v3 backfill"),
        ));
    }

    tx.execute_batch(OPEN_INDEX_SQL)
        .map_err(Error::from_sqlite)?;
    tx.execute(
        "INSERT INTO meta(key, value) VALUES('format_version', ?1) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![FORMAT_VERSION_V3.to_string()],
    )
    .map_err(Error::from_sqlite)?;

    // Kill window between backfill and COMMIT (migration crash test).
    let _ = failpoint::maybe_trigger(&options.failpoint, Failpoint::MigrateV3BeforeCommit);

    tx.commit().map_err(Error::from_sqlite)?;

    // Kill window after COMMIT (migration crash test): the migration is
    // durable and complete here, but the open has not yet finished.
    let _ = failpoint::maybe_trigger(&options.failpoint, Failpoint::MigrateV3AfterCommit);

    Ok(())
}

/// v3 → v4 migration in one IMMEDIATE transaction: run the strict v3 integrity
/// check (common row checks plus the conservation invariant), create the empty
/// `attempts` table, and bump `format_version` to 4. A v3 file that fails the
/// check is refused (file untouched, still v3). A crash before COMMIT rolls the
/// whole transaction back (intact v3, which the next open continues from);
/// after COMMIT the database is complete v4 — never a mix.
fn migrate_v3_v4(conn: &mut Connection, options: &OpenOptions) -> Result<()> {
    // Refuse a downgrade attempt: a database labeled `format_version=3` that
    // already carries the `attempts` table is a v4 database with its version
    // reset, not a genuine v3 database. Migrating it would re-run the verify
    // against a file whose format is not v3, so refuse.
    let has_attempts: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='attempts'",
            [],
            |r| r.get(0),
        )
        .map_err(Error::from_sqlite)?;
    if has_attempts > 0 {
        return Err(Error::new(
            ErrorKind::InvalidStartup,
            "unsupported format_version 3 (attempts table already present; refusing downgrade)",
        ));
    }

    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(Error::from_sqlite)?;

    // Strict v3 check first: refuse a gap rather than laundering it, and never
    // migrate a malformed file.
    let per_tenant = verify_rows_common(&tx)?;
    check_conservation_v3(&tx, &per_tenant)?;

    tx.execute_batch(ATTEMPTS_SCHEMA_SQL)
        .map_err(Error::from_sqlite)?;
    tx.execute(
        "INSERT INTO meta(key, value) VALUES('format_version', ?1) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![FORMAT_VERSION.to_string()],
    )
    .map_err(Error::from_sqlite)?;

    // Kill window between the table creation and COMMIT (migration crash test).
    let _ = failpoint::maybe_trigger(&options.failpoint, Failpoint::MigrateV4BeforeCommit);

    tx.commit().map_err(Error::from_sqlite)?;

    // Kill window after COMMIT (migration crash test): the migration is
    // durable and complete here, but the open has not yet finished.
    let _ = failpoint::maybe_trigger(&options.failpoint, Failpoint::MigrateV4AfterCommit);

    Ok(())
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

#[cfg(test)]
mod lock_tests;
