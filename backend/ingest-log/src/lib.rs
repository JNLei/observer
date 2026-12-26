//! Durable ingestion log core (Observer P1 increment I2).
//!
//! This crate is the single-node durable commit boundary between admission and
//! every store (ADR-017). It has **no HTTP, store or Collector knowledge**: it
//! stores already-sanitized, complete requests and returns only after the
//! declared sync. Delivery (read), delivery progress (checkpoint) and
//! retirement are explicit, separate operations; an ACK never waits on a
//! downstream store or a WAL checkpoint.
//!
//! # Contract
//!
//! [`IngestLog`] is the replaceable seam. The SQLite implementation
//! ([`SqliteLog`]) is one candidate; a segment-file or replicated
//! implementation can be dropped in behind the same trait and run the same
//! contract tests (`tests/contract.rs`).
//!
//! # Durability
//!
//! * [`DurabilityClass::LocalSync`] — survives process crash and restart.
//!   Power loss only after the target filesystem and disk are tested. Does
//!   not survive disk or node loss. No class acknowledges from memory.
//!
//! # On-disk format and rollback
//!
//! The database carries a `format_version` meta row. This crate writes format
//! 4 (`FORMAT_VERSION`). Format 3 adds a per-tenant `retired` counter to
//! `tenant_usage` so out-of-order settlement can delete middle sequence
//! numbers while still proving that no assigned sequence was silently lost;
//! format 4 adds the `attempts` table that records write-ahead attempt
//! intents. Files at format 1, 2 and 3 migrate forward atomically
//! (v1 → v2 → v3 → v4), each migration its own IMMEDIATE transaction, so a
//! crash leaves either the intact old format or the complete new one — never
//! a mix.
//!
//! There is **no downgrade path**. This release refuses a format-4 database
//! relabeled to 3, 2 or 1 as a downgrade, leaving the file unchanged. A
//! pre-S6a (format-3) build refuses an untouched format-4 database (it
//! reports `unsupported format_version 4, expected 3`), but it opens a
//! format-4 file relabeled to 3 and silently ignores its outstanding attempt
//! intents — after which this release refuses that file. Never relabel the
//! `format_version` row or edit a database in place: the only supported
//! rollback is restoring the pre-S6a snapshot.
//!
//! **Rolling back below S6a** (to a build that predates format 4): **before
//! the first S6a start on a file** — that first open migrates it to v4 — stop
//! the ingest service and back up the database and its `-wal` file **together
//! as a pair**, while stopped, as the consistent pre-upgrade snapshot. Copy
//! both files — never the database alone — and never checkpoint a backup that
//! omits the WAL. To roll back, restore that **pre-S6a snapshot** (the
//! format-3 database and its matching WAL, if one was present); it loses every
//! write made after it, including any attempt intents recorded since the
//! upgrade. A backup that pairs a pre-S6a database with a newer WAL is not a
//! valid rollback point.
//!
//! Four migration limitations are worth knowing before relying on the counter:
//!
//! * **Conservation counts, it does not identify.** The v3 invariant proves no
//!   assigned sequence was *lost* (count), but it cannot prove a retained row
//!   still sits at its original sequence: relabeling a row's `tenant_seq` into
//!   a deleted slot within range still satisfies `retained + retired == seq`,
//!   because the stored digest covers the payload, not the position. Detection
//!   of that relabeling would need per-sequence identity evidence, which v3
//!   does not carry.
//! * **Each migration is a separate transaction.** If a v1 file migrates to
//!   v2 and the v2 → v3 step then refuses a gap, the file is left at v2 — the
//!   v1 → v2 transaction has already committed and is not rolled back.
//!   Likewise a file that reaches v3 can be left at v3 if the v3 → v4 step is
//!   interrupted before its commit. The file remains openable by this release
//!   (which retries the remaining hops). An intermediate format is not
//!   silently accepted by every older build: a pre-S4a (v2) build opens a
//!   file left at v2 but refuses one left at v3 or v4, and a pre-S6a (v3)
//!   build opens a v3 file (safe, since no intents exist yet) but refuses a
//!   v4 file.
//! * **v2 can only detect a gap in its defined shape.** The strict v2 check
//!   refuses a gap at or above the lowest pending row of a tenant, but a held
//!   row below the first pending row, a quarantined row, a wholly lost tenant,
//!   or a lost first pending row were never recorded by v2. Those are counted
//!   as `retired` at the v2 → v3 backfill rather than refused.
//! * **Rollback below S6a loses post-S6a writes.** Because format 4 intents
//!   live in a table a format-3 build does not know, restoring a pre-S6a
//!   snapshot is the only safe way back; the v3 invariant itself is not a
//!   downgrade tool.
//!
//! # Failure semantics
//!
//! An ACK ([`IngestLog::append`] returning `Ok`) is returned only after the
//! group COMMIT succeeded. On a commit/sync error the partition is faulted,
//! every waiter in the group gets an error (never success), and all further
//! writes are refused until the log is reopened and scanned. A batch whose
//! commit outcome is ambiguous (reply lost, or a post-commit sync failure) is
//! durable-but-unacknowledged and is surfaced on reopen, never silently
//! assumed to have failed.
//!
//! # Revocation seam (I3)
//!
//! Each batch is attributed to a tenant and a credential. A [`CommitGuard`]
//! is rechecked inside the group transaction immediately before COMMIT.
//! [`SqliteLog::commit_barrier`] / [`SqliteLog::revoke_barrier`] expose the
//! shared/exclusive lock discipline: the writer holds the read (shared) side
//! across the recheck-and-commit, and I3's revocation holds the write
//! (exclusive) side while it flips credential state, so once revocation
//! returns no new batch from that credential can commit. Already-committed
//! batches carry a [`BatchState`] (`Pending`/`Held`); retirement never drops
//! held batches.
//!
//! # Failpoints
//!
//! See [`failpoint`]. Failpoint behavior is compiled only behind the
//! `failpoints` cargo feature, which is off by default and in release and
//! benchmark builds.
//!
//! # Errors
//!
//! No error variant or message ever contains raw payload bytes (see
//! `tests/contract.rs` for the enforcement test).

use std::fmt;
use std::sync::Arc;

// Failpoints are test-only instrumentation: refuse to compile a release build
// (where `debug_assertions` is off) with the feature enabled, so failpoints can
// never reach production.
#[cfg(all(feature = "failpoints", not(debug_assertions)))]
compile_error!("the `failpoints` feature is for crash/fault tests only and cannot be enabled in release builds");

pub mod failpoint;
pub mod sqlite;

pub use sqlite::{OpenOptions, SqliteLog};

/// Global, monotonic, never-reused position (`INTEGER PRIMARY KEY
/// AUTOINCREMENT`). Stable across retirement, reopen and replay.
pub type Position = i64;

/// Gap-free per-tenant sequence position. Tenant-facing positions use this,
/// so a global position never leaks another tenant's volume.
pub type TenantSeq = i64;

/// Opaque tenant identity, attributed by the authority (I3).
pub type TenantId = u64;

/// Opaque credential identity, attributed by the authority (I3).
pub type CredentialId = u64;

/// Identity of one sink delivery attempt (S6a).
///
/// `epoch` is random per consumer start and per signal (re-drawn if it matches
/// a stored intent); `counter` is monotonic in memory within the epoch. The
/// pair is globally unique for the lifetime of a log. Both are `u64` and are
/// stored bit-exact (SQLite `INTEGER` is signed 64-bit, so values are written
/// as `x as i64` and read back as `x as u64`: the cast is bit-preserving and
/// round-trips the full `u64` range).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AttemptId {
    pub epoch: u64,
    pub counter: u64,
}

/// A write-ahead intent submitted to [`IngestLog::begin_attempts`]: "this batch
/// is about to be dispatched under `attempt`". No attempt is ever sent before
/// its intent is durable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttemptIntent {
    pub attempt: AttemptId,
    pub position: Position,
    pub batch_id: [u8; 16],
    pub tenant: TenantId,
}

/// A durable intent as read back by [`IngestLog::attempts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoredAttempt {
    pub attempt: AttemptId,
    pub position: Position,
    pub batch_id: [u8; 16],
    pub tenant: TenantId,
    /// Wall-clock time the intent was durably recorded (nanoseconds since the
    /// Unix epoch).
    pub started_ns: i64,
}

/// Result of [`IngestLog::bind_attempt_registry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistryBinding {
    /// No registry was bound before: `id` is now durably recorded.
    Bound,
    /// The stored registry ID equals `id` (the binding persists across reopen).
    Matches,
    /// A different (or corrupt) registry ID is stored: nothing changed and the
    /// stored binding must be treated as untrusted.
    Mismatch,
}

/// Durable attempt-accounting mode recorded in `meta` (S6c).
///
/// `None` (no meta row) is the pre-S6c default and means "header-less work may
/// exist": a `Probe` run that has never fenced the sink. `Probe` is recorded
/// only after a matching `hello` plus a `resolve legacy` returning `open == 0`
/// fences header-less work. `Legacy` is an explicit record of the legacy
/// default (only ever written by tests; a legacy run clears the key instead).
///
/// **Mixed-version rollback limitation.** A pre-S6c (S6b) build, run in legacy
/// mode, does not clear this key. If S6c runs in Probe mode, then S6b runs in
/// legacy mode, then S6c runs in Probe mode again, the second S6c run sees the
/// `Probe` key and skips the fence — header-less work could still be open, so a
/// concurrent attempt is possible. S6b was never released standalone, so this
/// is a documented limitation rather than a format bump (which would make the
/// S6b binary refuse the file).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptMode {
    Legacy,
    Probe,
}

/// Durability class of an [`IngestLog`] implementation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurabilityClass {
    /// Survives process crash and restart; power loss only after the target
    /// filesystem and disk are tested. Single-node default.
    LocalSync,
    /// Survives loss of a minority of replicas. Deferred to G1b; never
    /// returned by the single-node SQLite implementation.
    ReplicatedQuorum,
}

/// A complete, sanitized request to commit durably.
///
/// The payload is opaque to the log core (it is sanitized/redacted upstream,
/// before this boundary). `n` is the record count the caller attributes to the
/// batch; it bounds the ordinal space of record IDs.
#[derive(Debug, Clone)]
pub struct Batch {
    pub tenant: TenantId,
    pub credential: CredentialId,
    pub policy_version: u64,
    pub n: u64,
    pub payload: Vec<u8>,
}

/// Result of a durable [`IngestLog::append`].
///
/// `position` is the global monotonic position; `tenant_seq` the gap-free
/// per-tenant position; `batch_id` the stable 16-byte ID assigned before
/// commit and reused on every replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Appended {
    pub position: Position,
    pub tenant_seq: TenantSeq,
    pub batch_id: [u8; 16],
}

/// Post-commit batch disposition state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchState {
    /// Normal, deliverable batch.
    Pending,
    /// Held (e.g. writer revoked post-commit). Retained, never retired,
    /// never silently dropped.
    Held,
}

impl BatchState {
    /// Legacy `state` column encoding (the I3 hold flag; the authority hold is
    /// the separate `auth_hold` column, and the derived state is
    /// `Held` when either is set).
    pub fn to_i64(self) -> i64 {
        match self {
            BatchState::Pending => 0,
            BatchState::Held => 1,
        }
    }
}

/// Delivery flags recorded in the `delivery_flags` column (a bitset).
pub const FLAG_AMBIGUOUS_ATTEMPT: u32 = 1 << 0;
pub const FLAG_POSSIBLY_IN_SINK: u32 = 1 << 1;
pub const FLAG_REVOKED_AFTER_DISPATCH: u32 = 1 << 2;
pub const FLAG_INVALID_PARTIAL: u32 = 1 << 3;

/// Batch settlement outcome (C9). Stored in the `outcome` column; `None` in
/// [`StoredBatch`] means "unsettled".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Sink confirmed durable complete success. Retired (deleted) unless a
    /// later authority hold retained it.
    Accepted,
    /// 200 with a non-zero rejected count. Terminal, never retried.
    Partial,
    /// Permanent 4xx/5xx rejection. Terminal, never retried.
    Rejected,
    /// The sanitized envelope failed to decode. Terminal, never retried.
    Corrupt,
    /// Retry budget exhausted (S3). Terminal, never retried.
    RetryExhausted,
    /// Migrated from a legacy I3 `state=1` row whose cause is unknown.
    LegacyUnresolved,
}

impl Outcome {
    /// Stored integer code (`NULL` is the unsettled state, not an `Outcome`).
    pub(crate) fn to_i64(self) -> i64 {
        match self {
            Outcome::Accepted => 1,
            Outcome::Partial => 2,
            Outcome::Rejected => 3,
            Outcome::Corrupt => 4,
            Outcome::RetryExhausted => 5,
            Outcome::LegacyUnresolved => 6,
        }
    }

    pub(crate) fn from_i64(v: i64) -> Option<Self> {
        Some(match v {
            1 => Outcome::Accepted,
            2 => Outcome::Partial,
            3 => Outcome::Rejected,
            4 => Outcome::Corrupt,
            5 => Outcome::RetryExhausted,
            6 => Outcome::LegacyUnresolved,
            _ => return None,
        })
    }

    /// Whether a settled row with this outcome is a quarantine: retained,
    /// never dispatched, never retired by the consumer.
    pub fn is_quarantine(self) -> bool {
        !matches!(self, Outcome::Accepted)
    }
}

/// What the sink reported for one batch, submitted to [`IngestLog::settle`].
#[derive(Debug, Clone, Copy)]
pub struct Settlement {
    pub outcome: Outcome,
    /// Sink HTTP status for a terminal outcome (e.g. a permanent rejection).
    pub http_status: Option<u16>,
    /// Sink-reported rejected record count (partial outcome).
    pub rejected_count: Option<u64>,
    /// Delivery flags to record with the settlement (`FLAG_*` bits).
    pub flags: u32,
    /// Attempt identity to release on settle (S6a). `None` means "no intent to
    /// release": a legacy settle, or a settle whose attempt was already ended.
    /// Settling with a matching attempt deletes the intent in the same
    /// transaction; a mismatched or missing attempt on a row with an
    /// outstanding intent is a [`ErrorKind::Conflict`] and rolls back.
    attempt: Option<AttemptId>,
}

impl Settlement {
    pub fn accepted() -> Self {
        Self {
            outcome: Outcome::Accepted,
            http_status: None,
            rejected_count: None,
            flags: 0,
            attempt: None,
        }
    }

    pub fn partial(rejected_count: u64) -> Self {
        Self {
            outcome: Outcome::Partial,
            http_status: None,
            rejected_count: Some(rejected_count),
            flags: 0,
            attempt: None,
        }
    }

    pub fn rejected(http_status: u16) -> Self {
        Self {
            outcome: Outcome::Rejected,
            http_status: Some(http_status),
            rejected_count: None,
            flags: 0,
            attempt: None,
        }
    }

    pub fn corrupt() -> Self {
        Self {
            outcome: Outcome::Corrupt,
            http_status: None,
            rejected_count: None,
            flags: 0,
            attempt: None,
        }
    }

    pub fn retry_exhausted(http_status: Option<u16>, flags: u32) -> Self {
        Self {
            outcome: Outcome::RetryExhausted,
            http_status,
            rejected_count: None,
            flags,
            attempt: None,
        }
    }

    /// OR additional delivery flags into this settlement. Never overwrites
    /// flags already present (F2: carry ambiguity flags into a partial/rejected
    /// quarantine without losing others).
    pub fn with_flags(mut self, flags: u32) -> Self {
        self.flags |= flags;
        self
    }

    /// Attach the attempt identity this settle releases. The matching intent
    /// (same `position`, same `(epoch, counter)`) is deleted inside the settle
    /// transaction; a mismatched ID on the intent at that position is a
    /// [`ErrorKind::Conflict`] and rolls the settle back.
    pub fn with_attempt(mut self, a: AttemptId) -> Self {
        self.attempt = Some(a);
        self
    }

    /// A 200 whose rejected count is negative: an invalid sink reply (F6).
    /// Terminal, never accepted, never retried. Quarantined as `Partial` with
    /// no fabricated count and the invalid-partial flag set.
    pub fn invalid_partial() -> Self {
        Self {
            outcome: Outcome::Partial,
            http_status: None,
            rejected_count: None,
            flags: FLAG_INVALID_PARTIAL,
            attempt: None,
        }
    }
}

/// Result of [`IngestLog::settle`]. Only `Deleted` and `Recorded` indicate the
/// settlement changed durable state; the others mean nothing was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settled {
    /// Accepted and not authority-held: the row was deleted and its quota
    /// bytes reclaimed.
    Deleted,
    /// The outcome was recorded and the row is retained (a quarantine, or an
    /// authority hold kept an accepted row).
    Recorded,
    /// The row was already settled: nothing changed, nothing deleted, and
    /// this does not count as new progress.
    AlreadySettled,
    /// No row exists at `(position, batch_id)`: nothing changed.
    Absent,
}

/// Classification of a legacy I3 `state=1` row during the v1→v2 migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyClass {
    /// Credential is still active: the hold was terminal, but the specific
    /// reason (partial/permanent/corrupt) is unknown.
    Active,
    /// Credential is revoked or missing: the cause is unknown and part of it
    /// may be in flight; treat as an authority hold.
    RevokedOrMissing,
}

/// Classifier callback for the v1→v2 migration. The ingest-log core has no
/// authority knowledge, so the caller supplies this.
pub type LegacyHoldClass = Arc<dyn Fn(TenantId, CredentialId) -> LegacyClass + Send + Sync>;

/// A stored batch as read back by [`IngestLog::read`].
#[derive(Debug, Clone)]
pub struct StoredBatch {
    pub position: Position,
    pub tenant: TenantId,
    pub tenant_seq: TenantSeq,
    pub batch_id: [u8; 16],
    pub credential: CredentialId,
    pub policy_version: u64,
    pub ingested_ns: i64,
    pub n: u64,
    pub sha256: [u8; 32],
    pub state: BatchState,
    /// Authority hold (revocation), independent of `outcome`.
    pub auth_hold: bool,
    /// Settled outcome; `None` means unsettled.
    pub outcome: Option<Outcome>,
    /// Sink-reported rejected count (partial outcome); `None` when the sink
    /// did not report one.
    pub rejected_count: Option<u64>,
    /// Sink HTTP status for a terminal outcome; `None` when not applicable.
    pub http_status: Option<u16>,
    /// Delivery flags (`FLAG_*` bits).
    pub flags: u32,
    pub payload: Vec<u8>,
}

/// Coarse error kinds; the full [`Error`] carries a sanitized message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// Underlying I/O or SQLite failure. Message carries no payload bytes.
    Io,
    /// Integrity check failed (e.g. SHA-256 mismatch).
    Corrupt,
    /// Partition is faulted after a commit/sync failure; reopen required.
    Faulted,
    /// Tenant byte quota exceeded (per-request refusal, retryable — 429).
    QuotaExceeded,
    /// Global byte quota, disk/page capacity or WAL bound exhausted
    /// (capacity refusal, retryable — 503). Per-request where the limit is a
    /// quota or the WAL bound; group-wide only for a real SQLITE_FULL, which
    /// rolls back the whole append transaction.
    Full,
    /// Batch is larger than `max_batch_bytes` (non-retryable — 413).
    TooLarge,
    /// Batch barred by the pre-commit guard (revocation seam).
    Rejected,
    /// A second opener is blocked by the exclusive process lock.
    AlreadyOpen,
    /// Startup validation failed (SQLite version, journal mode, synchronous,
    /// owner, file mode, format version).
    InvalidStartup,
    /// Writer thread is gone (log dropped or closed).
    Closed,
    /// Injected/failed COMMIT; outcome withheld, partition faulted.
    CommitFailed,
    /// Injected/failed post-commit sync; outcome ambiguous, partition faulted.
    SyncFailed,
    /// Ingestion queue is at its count or byte bound; caller should back off.
    Overloaded,
    /// A checkpoint/position argument refers to a position beyond the
    /// committed watermark (never committed).
    InvalidPosition,
    /// A write-ahead attempt group would exceed the durable outstanding bound
    /// (`max_outstanding`). Non-faulting, retryable: the caller backs off and
    /// retries once capacity is released by terminal evidence.
    AttemptBudget,
    /// An attempt operation conflicts with durable state: a second intent for
    /// a position, an intent on a settled/held/absent/mis-identified row, a
    /// settle whose attempt does not match (or is missing against) the stored
    /// intent, or a duplicate `(epoch, counter)`. Non-faulting: nothing in the
    /// operation's group is written.
    Conflict,
}

/// Sanitized error. Never contains raw payload bytes.
#[derive(Debug, Clone)]
pub struct Error {
    pub kind: ErrorKind,
    pub message: String,
}

impl Error {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn io(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Io, message)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.kind, self.message)
    }
}

impl std::error::Error for Error {}

/// Shorthand result, with the error type defaulted for precise call sites.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Pre-commit authorization recheck (I3 revocation seam).
///
/// Called inside the group transaction immediately before COMMIT for every
/// batch. `Ok(true)` allows the commit; `Ok(false)` refuses this batch (it is
/// not committed and [`IngestLog::append`] returns [`ErrorKind::Rejected`]);
/// `Err` is an indeterminate guard failure and also refuses only this batch.
pub trait CommitGuard: Send + Sync {
    /// `policy_version` is the one the batch carries, i.e. the policy it was
    /// authorized and prepared under.
    fn allow(
        &self,
        tenant: TenantId,
        credential: CredentialId,
        policy_version: u64,
    ) -> Result<bool>;
}

/// Default guard: allow everything.
#[derive(Debug, Clone, Copy, Default)]
pub struct AllowAll;

impl CommitGuard for AllowAll {
    fn allow(&self, _: TenantId, _: CredentialId, _: u64) -> Result<bool> {
        Ok(true)
    }
}

/// The replaceable ingestion-log contract.
///
/// One instance is one partition (one signal, one writer, one database).
/// All methods are `&self` and may be called concurrently from any thread.
pub trait IngestLog: Send + Sync {
    /// Durably commit one complete batch and return its positions. Returns
    /// only after the declared sync ([`DurabilityClass`]); an `Ok` is the
    /// ACK. On commit/sync failure the partition faults and returns an error
    /// to every waiter in the group — never success.
    fn append(&self, batch: Batch) -> Result<Appended>;

    /// Deliver batches with `position >= from`, in position order, up to
    /// `max_bytes` of payload (at least one batch is returned if any exists).
    fn read(&self, from: Position, max_bytes: usize) -> Result<Vec<StoredBatch>>;

    /// Record delivery progress for a consumer (monotonic per consumer).
    fn checkpoint(&self, consumer: &str, position: Position) -> Result<()>;

    /// Retire batches with `position <= position` that are not held, not
    /// authority-held and not settled. Returns the number retired. Positions
    /// are never reused after retirement. Every retired row increments its
    /// tenant's durable `retired` counter atomically ([`TenantStats::retired`]).
    ///
    /// **Test-only I2 seam.** A prefix retire is correct only while a single
    /// consumer processes strictly in order. With fair or concurrent dispatch
    /// it can drop other tenants' undelivered rows below the prefix; the
    /// scoped [`IngestLog::settle`] replaces it on the consumer path, which
    /// therefore never calls `retire`.
    fn retire(&self, position: Position) -> Result<u64>;

    /// Settle one batch's outcome, scoped to `(position, batch_id)` (C10).
    ///
    /// One transaction on the writer thread:
    /// * an unsettled row is recorded with `settlement`, then deleted (with
    ///   its quota bytes reclaimed) only when the outcome is `accepted` and
    ///   `auth_hold = 0`;
    /// * a row already settled with any outcome is never changed or deleted
    ///   ([`Settled::AlreadySettled`]);
    /// * a missing `(position, batch_id)` changes nothing ([`Settled::Absent`]).
    ///
    /// Every delete (accepted and not authority-held) increments the tenant's
    /// durable `retired` counter atomically, in the same statement as the byte
    /// reclaim ([`TenantStats::retired`]).
    ///
    /// Wrong identity or a conflicting settlement can never delete, change or
    /// count as successful progress.
    fn settle(
        &self,
        position: Position,
        batch_id: &[u8; 16],
        settlement: Settlement,
    ) -> Result<Settled>;

    /// Durably OR `flags` into `delivery_flags` of the single unsettled row at
    /// `(position, batch_id)` (S4b, C17′). The authority-hold value is
    /// irrelevant: a held-but-unsettled row is marked too, so ambiguity flags
    /// survive a revoke that raced the in-flight send.
    ///
    /// One transaction on the writer thread:
    /// * an unsettled row gets `delivery_flags | flags` ([`Settled::Recorded`]);
    /// * a row already settled is never changed ([`Settled::AlreadySettled`]);
    /// * a missing `(position, batch_id)` changes nothing ([`Settled::Absent`]).
    ///
    /// It never sets `outcome`, never deletes, and never counts as delivery
    /// progress: it only records, durably, that an attempt may already be in
    /// flight (a lost reply means the sink may hold the data).
    fn mark_flags(&self, position: Position, batch_id: &[u8; 16], flags: u32) -> Result<Settled>;

    /// Authority hold for one credential (position-free). Sets `auth_hold = 1`
    /// on every not-yet-held row of that credential, whatever its outcome, so
    /// a revocation is orthogonal to settlement. Returns the number of rows
    /// newly held.
    fn hold_authority(&self, tenant: TenantId, credential: CredentialId) -> Result<u64>;

    /// Read open (unsettled, `auth_hold = 0`) batches for one tenant with
    /// `tenant_seq > after_seq`, in sequence order, up to `limit` batches or
    /// `max_bytes` of payload (at least one batch when any exists). The fair
    /// scheduler (S4) uses this; the in-order consumer keeps using [`read`].
    fn read_open(
        &self,
        tenant: TenantId,
        after_seq: TenantSeq,
        limit: usize,
        max_bytes: usize,
    ) -> Result<Vec<StoredBatch>>;

    /// List every tenant that currently has at least one open (unsettled,
    /// `auth_hold = 0`) batch. The fair scheduler (S4c) uses this, one indexed
    /// query per idle tick, to discover the round-robin tenant set.
    fn open_tenants(&self) -> Result<Vec<TenantId>>;

    /// Aggregate stats for the partition.
    fn stats(&self) -> Stats;

    /// Per-tenant stats (gap-free sequence and committed bytes).
    fn tenant_stats(&self, tenant: TenantId) -> Result<TenantStats>;

    /// Durable per-tenant status snapshot for one signal (C15). Computed from
    /// a single read-only connection inside one read transaction, so every
    /// field comes from one consistent WAL snapshot; in-memory progress is
    /// never reported, and a global position never appears. `now_ns` is the
    /// caller's wall-clock (nanoseconds since the Unix epoch) used only to
    /// derive ages.
    fn tenant_status(&self, tenant: TenantId, now_ns: i64) -> Result<TenantStatus>;

    /// Durably record a group of write-ahead attempt intents before any of them
    /// is sent (S6a, C16′). One immediate, all-or-nothing transaction: either
    /// every intent is committed or none is.
    ///
    /// * Refuses [`ErrorKind::AttemptBudget`] (non-faulting) when the durable
    ///   outstanding count plus `intents.len()` would exceed `max_outstanding`.
    /// * Refuses [`ErrorKind::Conflict`] (non-faulting) for an intent whose
    ///   position has no open row (missing, settled, or held), whose
    ///   `batch_id`/`tenant` do not match the row, whose position already has
    ///   an intent, or whose `(epoch, counter)` duplicates another intent.
    /// * Any other error follows the partition's fault rules (F6).
    ///
    /// An intent is deleted **only** by a settle carrying the same
    /// [`AttemptId`] ([`Settlement::with_attempt`]) or by [`IngestLog::end_attempts`]
    /// on terminal-without-commit evidence.
    fn begin_attempts(&self, intents: &[AttemptIntent], max_outstanding: usize) -> Result<()>;

    /// Durably release the named intents on terminal-without-commit evidence
    /// (`aborted`/`refused`). Returns the number of intents actually deleted.
    ///
    /// Deletion is by exact `(epoch, counter)` identity, never by position, so
    /// a stale end can never remove a newer intent that replaced an already
    /// ended one. The rows are left open and eligible for a new intent.
    fn end_attempts(&self, attempts: &[AttemptId]) -> Result<u64>;

    /// Read every durable intent (read connection; at most the outstanding
    /// bound). `epoch`/`counter` round-trip the full `u64` range.
    fn attempts(&self) -> Result<Vec<StoredAttempt>>;

    /// Durably bind (or compare against) the sink registry ID for this signal.
    ///
    /// The first bind records `id` and returns [`RegistryBinding::Bound`]; an
    /// equal stored ID returns [`RegistryBinding::Matches`] (persisting across
    /// reopen); a different or corrupt stored ID returns
    /// [`RegistryBinding::Mismatch`] and changes nothing. A `Mismatch` means a
    /// later "never seen" answer must not be trusted (a wiped sink database),
    /// so the caller keeps the charge rather than releasing it.
    fn bind_attempt_registry(&self, id: [u8; 16]) -> Result<RegistryBinding>;

    /// Read the durable attempt-accounting mode (S6c). `None` means no mode has
    /// been recorded (the pre-S6c default; header-less work may exist). An
    /// unknown stored value is [`ErrorKind::Corrupt`].
    fn attempt_mode(&self) -> Result<Option<AttemptMode>>;

    /// Durably record (or clear) the attempt-accounting mode (S6c). `None`
    /// clears the key, returning the log to the legacy default. A probe run
    /// writes `Probe` only once the sink's legacy fence reports `open == 0`; a
    /// legacy run over a probe-used log clears the key before its first send.
    fn set_attempt_mode(&self, mode: Option<AttemptMode>) -> Result<()>;

    /// Read the bound sink registry ID, if any. `None` means no registry was
    /// bound yet (the next `hello` returns [`RegistryBinding::Bound`]).
    /// Read-only; never writes.
    fn attempt_registry(&self) -> Result<Option<[u8; 16]>>;

    /// The durability class this implementation provides.
    fn durability_class(&self) -> DurabilityClass;
}

/// Aggregate partition stats.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// Last synced (committed) position; `0` when empty.
    pub committed: Position,
    /// Lowest retained position; `0` when empty.
    pub oldest_retained: Position,
    /// Total payload bytes retained.
    pub bytes: u64,
    /// Number of batches retained.
    pub batches: u64,
    /// Number of group commits (syncs) performed since open.
    pub syncs: u64,
    /// Whether the partition is currently faulted.
    pub faulted: bool,
    /// Current `-wal` file size in bytes (`0` when absent).
    pub wal_bytes: u64,
}

/// Per-tenant stats.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TenantStats {
    /// Highest tenant_seq assigned so far (`0` when the tenant has no batches).
    pub tenant_seq: TenantSeq,
    /// Total payload bytes committed for this tenant.
    pub bytes: u64,
    /// Number of batches committed for this tenant.
    pub batches: u64,
    /// Number of this tenant's rows ever deleted (accepted settle or retire).
    /// Monotonic: never decremented, and incremented atomically with each
    /// delete. With `tenant_seq` it makes every assigned sequence accountable
    /// as either retained or retired.
    pub retired: u64,
}

/// Durable per-tenant status snapshot for one signal (C15).
///
/// All counts cover **retained** rows only: a retired (deleted) row is gone and
/// is never overcounted. The held breakdown deliberately never reports
/// "unsent": without S6 attempt evidence a held row is either `possibly_in_sink`
/// (flagged) or `attempt_unknown` (no evidence), and a known outcome is
/// reported separately as `held_known_outcome`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TenantStatus {
    /// Highest `tenant_seq` ever assigned (`tenant_usage.seq`).
    pub committed: TenantSeq,
    /// Lowest unsettled, un-held `tenant_seq` minus one, or `committed` when no
    /// such row exists. Monotonic while an outcome is never cleared and a hold
    /// is never released (I4): it can only advance.
    pub indexed: TenantSeq,
    /// True only when nothing at or below `indexed` is quarantined or held and
    /// the signal is not faulted (C15 completeness). `false` means the
    /// queryable range is `PARTIAL` for the reasons in the counts below.
    pub complete: bool,
    /// Retained quarantined rows (a recorded non-`accepted` outcome).
    pub quarantined: u64,
    /// Retained `partial` rows.
    pub partial: u64,
    /// Retained `rejected` rows.
    pub rejected: u64,
    /// Retained `corrupt` rows.
    pub corrupt: u64,
    /// Retained `retry_exhausted` rows.
    pub retry_exhausted: u64,
    /// Retained `legacy_unresolved` rows.
    pub legacy: u64,
    /// Retained authority-held rows (`auth_hold = 1`).
    pub held: u64,
    /// Payload bytes of retained authority-held rows.
    pub held_bytes: u64,
    /// Oldest held row's age in whole seconds, or `None` when nothing is held.
    pub oldest_held_age_s: Option<u64>,
    /// True when at least one held row's hold time is unknown (a legacy row
    /// migrated with a NULL `auth_hold_ns`): its age is then an ingest-age
    /// upper bound, never an exact hold age.
    pub held_since_unknown: bool,
    /// Held rows with a recorded, real sink disposition (accepted, partial,
    /// rejected, corrupt or retry-exhausted) retained only by the hold, e.g.
    /// revoke-while-in-flight then 2xx/4xx. Excludes `legacy_unresolved`, which
    /// is an unknown cause, not a known disposition.
    pub held_known_outcome: u64,
    /// Held rows flagged `possibly_in_sink` (may already be in the sink).
    pub held_possibly_in_sink: u64,
    /// Held rows with no known disposition and no `possibly_in_sink` flag
    /// (unsettled, or `legacy_unresolved` without a flag): no disposition
    /// evidence at all. Never reported as "unsent".
    pub held_attempt_unknown: u64,
    /// Retained rows flagged `possibly_in_sink` (any hold state).
    pub possibly_in_sink: u64,
    /// Retained rows flagged `ambiguous_attempt` (crash/replay duplicates).
    pub ambiguous: u64,
    /// Payload bytes of open (unsettled, un-held) rows.
    pub backlog_bytes: u64,
    /// Oldest open row's ingest age in whole seconds, or `None` when no open
    /// rows remain.
    pub oldest_unindexed_age_s: Option<u64>,
    /// Whether the partition is currently faulted (commit ambiguous).
    pub faulted: bool,
    /// Durable write-ahead attempt intents of this tenant (S6d), including any
    /// on a held row. Each one is an attempt that **may** still be running at
    /// the sink: never a claim that the batch was sent or unsent. This is the
    /// raw count: it is never clamped to the configured budget, which prior
    /// intents can exceed after a restart with lower limits.
    ///
    /// It covers every attempt only when `attempt_mode` is
    /// [`AttemptMode::Probe`]. Otherwise header-less sends are untracked, so a
    /// zero means "nothing tracked" and a positive value is a known minimum.
    pub attempts_outstanding: u64,
    /// The durable attempt-accounting mode of the whole signal, read in the
    /// same snapshot as the count. `None` means no mode is recorded.
    pub attempt_mode: Option<AttemptMode>,
}

/// Deterministic test payload generator, shared by tests and the crash-child
/// binary so recovery is verified byte-exact without trusting a stored digest.
#[doc(hidden)]
pub fn test_payload(seed: u64, index: u64) -> Vec<u8> {
    let len = 64 + (index % 5) * 64;
    let mut v = Vec::with_capacity(len as usize);
    let mut x = seed ^ index.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    for _ in 0..len {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        v.push((x >> 33) as u8);
    }
    v
}

#[allow(dead_code)]
fn _assert_send_sync<T: Send + Sync>() {}
#[allow(dead_code)]
fn _trait_bounds() {
    fn check<L: IngestLog>(_: &L) {}
    _ = check::<SqliteLog>;
    let _: Option<&dyn CommitGuard> = None;
    let _: Arc<dyn CommitGuard> = Arc::new(AllowAll);
    _assert_send_sync::<SqliteLog>();
}
