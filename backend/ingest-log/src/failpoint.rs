//! Deterministic process failpoints for crash and fault testing.
//!
//! The [`Failpoint`] enum and configuration are always compiled, but the
//! trigger behavior is active only with the `failpoints` cargo feature, which
//! is **off by default**, in release builds and in benchmarks. Without the
//! feature every [`maybe_trigger`] is a no-op and failpoints cannot fire.
//!
//! Three trigger classes:
//!
//! * *Pause* failpoints signal a barrier file and then block until the parent
//!   process SIGKILLs the child (crash/recovery tests).
//! * *Error* failpoints inject a commit or post-commit sync failure (fault
//!   tests).
//! * A *releasable* pause ([`Failpoint::StatusMidSnapshot`], or any pause with
//!   [`FailpointConfig::releasable`]) signals a barrier file and resumes once the
//!   test creates `<point>.release`; it fails the call if that does not happen
//!   within [`RELEASE_TIMEOUT`].

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[cfg(feature = "failpoints")]
use std::time::Duration;

use crate::Result;

#[cfg(feature = "failpoints")]
use crate::{Error, ErrorKind};

/// Bound on a releasable pause, so a broken test fails instead of hanging.
#[cfg(feature = "failpoints")]
const RELEASE_TIMEOUT: Duration = Duration::from_secs(10);

/// A named failpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failpoint {
    /// Pause before inserting a batch row (kill window).
    BeforeInsert,
    /// Pause after inserting a batch row, before COMMIT (kill window).
    AfterInsert,
    /// Pause just before COMMIT (kill window).
    BeforeCommit,
    /// Pause after COMMIT, before replying (kill window: durable,
    /// unacknowledged).
    AfterCommit,
    /// Pause between the checkpoint's database sync (FULL) and its WAL reset
    /// (TRUNCATE), interrupting an in-progress checkpoint on the WAL-reset
    /// recovery path (kill window).
    DuringCheckpoint,
    /// Inject a commit failure: the writer withholds success, rolls back and
    /// faults the partition.
    CommitError,
    /// Inject a post-commit sync failure: the batch is durable but the writer
    /// withholds success and faults the partition (ambiguous commit).
    SyncError,
    /// Inject a commit failure in the progress (retire/hold/checkpoint) path:
    /// the writer withholds success, rolls back and faults the partition.
    ProgressCommitError,
    /// Inject a non-faulting settle refusal (`Full`) exactly once (or the
    /// first N times with [`FailpointConfig::first_n`]). The partition stays
    /// live, so the S2 consumer retries only the settle and never re-dispatches
    /// after a known sink outcome.
    SettleRejectOnce,
    /// Inject a non-faulting ambiguity-mark refusal (`Full`) exactly once (or
    /// the first N times). The partition stays live, so the S4b consumer
    /// retries only the mark and never re-dispatches the ambiguous batch.
    MarkRejectOnce,
    /// Pause after the S4b ambiguity mark commits but before the reply (kill
    /// window: the flags are durable, the consumer never sees the reply and
    /// never re-dispatches).
    MarkAfterCommit,
    /// Pause between the v1→v2 migration's classification and its COMMIT (kill
    /// window: either the whole migration is rolled back or it is complete).
    MigrateBeforeCommit,
    /// Pause after the v1→v2 migration's COMMIT (kill window: the migration is
    /// durable and complete, but the open has not yet finished).
    MigrateAfterCommit,
    /// Pause between the v2→v3 migration's backfill and its COMMIT (kill
    /// window: either the whole migration is rolled back or it is complete).
    MigrateV3BeforeCommit,
    /// Pause after the v2→v3 migration's COMMIT (kill window: the migration is
    /// durable and complete, but the open has not yet finished).
    MigrateV3AfterCommit,
    /// Pause between the v3→v4 migration's table creation and its COMMIT (kill
    /// window: either the whole migration is rolled back or it is complete).
    MigrateV4BeforeCommit,
    /// Pause after the v3→v4 migration's COMMIT (kill window: the migration is
    /// durable and complete, but the open has not yet finished).
    MigrateV4AfterCommit,
    /// Inject a non-faulting begin-attempts refusal (`Full`) exactly once (or
    /// the first N times). The partition stays live, so the S6 consumer retries
    /// only the begin and never re-derives intents.
    BeginAttemptsRejectOnce,
    /// Pause after a `begin_attempts` group commits but before the reply (kill
    /// window: the intents are durable, the consumer never sees the reply and
    /// never sends — S6c "after the intent, before the send").
    BeginAttemptsAfterCommit,
    /// Pause after an `end_attempts` group commits but before the reply (kill
    /// window: the release is durable, the consumer never sees the reply — S6c
    /// "kill during reconciliation").
    EndAttemptsAfterCommit,
    /// Inject a transient read failure (`Io`) in `open_tenants` exactly once
    /// (or the first N times). The consumer must treat it as a discovery
    /// error, not an empty tenant set: keep scheduler state, count the error
    /// and skip dispatch for the tick.
    OpenTenantsError,
    /// Pause a `tenant_status` read between its row aggregate and its attempt
    /// count until the test releases it, so a settle can be committed in the
    /// middle of one snapshot (S6d). Runs on the reader, never the writer.
    StatusMidSnapshot,
}

impl Failpoint {
    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "before_insert" => Failpoint::BeforeInsert,
            "after_insert" => Failpoint::AfterInsert,
            "before_commit" => Failpoint::BeforeCommit,
            "after_commit" => Failpoint::AfterCommit,
            "during_checkpoint" => Failpoint::DuringCheckpoint,
            "commit_error" => Failpoint::CommitError,
            "sync_error" => Failpoint::SyncError,
            "progress_commit_error" => Failpoint::ProgressCommitError,
            "settle_reject_once" => Failpoint::SettleRejectOnce,
            "mark_reject_once" => Failpoint::MarkRejectOnce,
            "mark_after_commit" => Failpoint::MarkAfterCommit,
            "migrate_before_commit" => Failpoint::MigrateBeforeCommit,
            "migrate_after_commit" => Failpoint::MigrateAfterCommit,
            "migrate_v3_before_commit" => Failpoint::MigrateV3BeforeCommit,
            "migrate_v3_after_commit" => Failpoint::MigrateV3AfterCommit,
            "migrate_v4_before_commit" => Failpoint::MigrateV4BeforeCommit,
            "migrate_v4_after_commit" => Failpoint::MigrateV4AfterCommit,
            "begin_attempts_reject_once" => Failpoint::BeginAttemptsRejectOnce,
            "begin_attempts_after_commit" => Failpoint::BeginAttemptsAfterCommit,
            "end_attempts_after_commit" => Failpoint::EndAttemptsAfterCommit,
            "open_tenants_error" => Failpoint::OpenTenantsError,
            "status_mid_snapshot" => Failpoint::StatusMidSnapshot,
            _ => return None,
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Failpoint::BeforeInsert => "before_insert",
            Failpoint::AfterInsert => "after_insert",
            Failpoint::BeforeCommit => "before_commit",
            Failpoint::AfterCommit => "after_commit",
            Failpoint::DuringCheckpoint => "during_checkpoint",
            Failpoint::CommitError => "commit_error",
            Failpoint::SyncError => "sync_error",
            Failpoint::ProgressCommitError => "progress_commit_error",
            Failpoint::SettleRejectOnce => "settle_reject_once",
            Failpoint::MarkRejectOnce => "mark_reject_once",
            Failpoint::MarkAfterCommit => "mark_after_commit",
            Failpoint::MigrateBeforeCommit => "migrate_before_commit",
            Failpoint::MigrateAfterCommit => "migrate_after_commit",
            Failpoint::MigrateV3BeforeCommit => "migrate_v3_before_commit",
            Failpoint::MigrateV3AfterCommit => "migrate_v3_after_commit",
            Failpoint::MigrateV4BeforeCommit => "migrate_v4_before_commit",
            Failpoint::MigrateV4AfterCommit => "migrate_v4_after_commit",
            Failpoint::BeginAttemptsRejectOnce => "begin_attempts_reject_once",
            Failpoint::BeginAttemptsAfterCommit => "begin_attempts_after_commit",
            Failpoint::EndAttemptsAfterCommit => "end_attempts_after_commit",
            Failpoint::OpenTenantsError => "open_tenants_error",
            Failpoint::StatusMidSnapshot => "status_mid_snapshot",
        }
    }

    pub fn is_pause(self) -> bool {
        !matches!(
            self,
            Failpoint::CommitError
                | Failpoint::SyncError
                | Failpoint::ProgressCommitError
                | Failpoint::SettleRejectOnce
                | Failpoint::MarkRejectOnce
                | Failpoint::BeginAttemptsRejectOnce
                | Failpoint::OpenTenantsError
        )
    }
}

/// Per-open failpoint configuration.
///
/// The internal counter is shared so `trigger_at` counts occurrences of this
/// failpoint's trigger site within one open.
#[derive(Debug, Clone)]
pub struct FailpointConfig {
    point: Failpoint,
    trigger_at: u64,
    /// When > 0, error-class failpoints fire on occurrences 1..=reject_n
    /// (repeatedly) instead of a single `trigger_at` occurrence. Pause
    /// failpoints are unaffected in practice (the first trigger blocks until
    /// SIGKILL).
    reject_n: u64,
    barrier_dir: Option<PathBuf>,
    /// A pause ends when the test releases it instead of never.
    releasable: bool,
    counter: Arc<AtomicU64>,
}

impl FailpointConfig {
    /// Trigger `point` on its `trigger_at`-th occurrence (1-based).
    pub fn at(point: Failpoint, trigger_at: u64) -> Self {
        Self {
            point,
            trigger_at,
            reject_n: 0,
            barrier_dir: None,
            releasable: false,
            counter: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Trigger an error-class `point` on each of its first `n` occurrences,
    /// then stop (deterministic "N refusals then recovery" for S2 settle
    /// retry). For pause failpoints the first trigger already blocks, so this
    /// is only meaningful for error failpoints.
    pub fn first_n(point: Failpoint, n: u64) -> Self {
        Self {
            point,
            trigger_at: 1,
            reject_n: n,
            barrier_dir: None,
            releasable: false,
            counter: Arc::new(AtomicU64::new(0)),
        }
    }

    /// For pause failpoints: write `<point>.reached` into `dir` and block.
    pub fn with_barrier(mut self, dir: PathBuf) -> Self {
        self.barrier_dir = Some(dir);
        self
    }

    /// Let a pause failpoint resume once `<point>.release` exists in the barrier
    /// directory, so a test can act in the middle of a commit.
    pub fn releasable(mut self) -> Self {
        self.releasable = true;
        self
    }
}

/// Check whether `point` should fire at this call site. Called by the writer
/// at each instrumented point. Returns an injected error only for error-class
/// failpoints; pause failpoints block and never return unless releasable.
pub(crate) fn maybe_trigger(cfg: &Option<FailpointConfig>, point: Failpoint) -> Result<()> {
    let Some(cfg) = cfg else { return Ok(()) };
    if cfg.point != point {
        return Ok(());
    }
    let n = cfg.counter.fetch_add(1, Ordering::SeqCst) + 1;
    let fire = if cfg.reject_n > 0 {
        n <= cfg.reject_n
    } else {
        n == cfg.trigger_at
    };
    if !fire {
        return Ok(());
    }
    #[cfg(feature = "failpoints")]
    return trigger(cfg, point);

    #[cfg(not(feature = "failpoints"))]
    {
        let _ = (cfg, point);
        Ok(())
    }
}

#[cfg(feature = "failpoints")]
fn trigger(cfg: &FailpointConfig, point: Failpoint) -> Result<()> {
    match point {
        Failpoint::CommitError => Err(Error::new(
            ErrorKind::CommitFailed,
            "failpoint: injected commit failure",
        )),
        Failpoint::SyncError => Err(Error::new(
            ErrorKind::SyncFailed,
            "failpoint: injected post-commit sync failure",
        )),
        Failpoint::ProgressCommitError => Err(Error::new(
            ErrorKind::CommitFailed,
            "failpoint: injected progress commit failure",
        )),
        Failpoint::SettleRejectOnce => Err(Error::new(
            ErrorKind::Full,
            "failpoint: injected settle refusal",
        )),
        Failpoint::MarkRejectOnce => Err(Error::new(
            ErrorKind::Full,
            "failpoint: injected ambiguity-mark refusal",
        )),
        Failpoint::BeginAttemptsRejectOnce => Err(Error::new(
            ErrorKind::Full,
            "failpoint: injected begin-attempts refusal",
        )),
        Failpoint::OpenTenantsError => Err(Error::new(
            ErrorKind::Io,
            "failpoint: injected tenant-discovery read failure",
        )),
        _ => {
            if let Some(dir) = &cfg.barrier_dir {
                let marker = dir.join(format!("{}.reached", point.name()));
                let _ = std::fs::write(&marker, b"reached");
                if let Ok(f) = std::fs::File::open(&marker) {
                    let _ = f.sync_all();
                }
                // Make the parent's poll see the marker promptly.
                if let Ok(d) = std::fs::File::open(dir) {
                    let _ = d.sync_all();
                }
            }
            if cfg.releasable || point == Failpoint::StatusMidSnapshot {
                return wait_for_release(cfg, point);
            }
            // Block until the parent SIGKILLs this process.
            loop {
                std::thread::sleep(Duration::from_secs(3600));
            }
        }
    }
}

/// Block until `<point>.release` exists in the barrier directory.
#[cfg(feature = "failpoints")]
fn wait_for_release(cfg: &FailpointConfig, point: Failpoint) -> Result<()> {
    let deadline = std::time::Instant::now() + RELEASE_TIMEOUT;
    let release = cfg
        .barrier_dir
        .as_ref()
        .map(|d| d.join(format!("{}.release", point.name())));
    while std::time::Instant::now() < deadline {
        if release.as_ref().is_some_and(|r| r.exists()) {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    Err(Error::new(
        ErrorKind::Io,
        "failpoint: pause was never released",
    ))
}
