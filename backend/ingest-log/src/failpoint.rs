//! Deterministic process failpoints for crash and fault testing.
//!
//! The [`Failpoint`] enum and configuration are always compiled, but the
//! trigger behavior is active only with the `failpoints` cargo feature, which
//! is **off by default**, in release builds and in benchmarks. Without the
//! feature every [`maybe_trigger`] is a no-op and failpoints cannot fire.
//!
//! Two trigger classes:
//!
//! * *Pause* failpoints signal a barrier file and then block until the parent
//!   process SIGKILLs the child (crash/recovery tests).
//! * *Error* failpoints inject a commit or post-commit sync failure (fault
//!   tests).

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[cfg(feature = "failpoints")]
use std::time::Duration;

use crate::Result;

#[cfg(feature = "failpoints")]
use crate::{Error, ErrorKind};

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
    /// Pause between the v1→v2 migration's classification and its COMMIT (kill
    /// window: either the whole migration is rolled back or it is complete).
    MigrateBeforeCommit,
    /// Pause after the v1→v2 migration's COMMIT (kill window: the migration is
    /// durable and complete, but the open has not yet finished).
    MigrateAfterCommit,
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
            "migrate_before_commit" => Failpoint::MigrateBeforeCommit,
            "migrate_after_commit" => Failpoint::MigrateAfterCommit,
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
            Failpoint::MigrateBeforeCommit => "migrate_before_commit",
            Failpoint::MigrateAfterCommit => "migrate_after_commit",
        }
    }

    pub fn is_pause(self) -> bool {
        !matches!(
            self,
            Failpoint::CommitError | Failpoint::SyncError | Failpoint::ProgressCommitError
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
    barrier_dir: Option<PathBuf>,
    counter: Arc<AtomicU64>,
}

impl FailpointConfig {
    /// Trigger `point` on its `trigger_at`-th occurrence (1-based).
    pub fn at(point: Failpoint, trigger_at: u64) -> Self {
        Self {
            point,
            trigger_at,
            barrier_dir: None,
            counter: Arc::new(AtomicU64::new(0)),
        }
    }

    /// For pause failpoints: write `<point>.reached` into `dir` and block.
    pub fn with_barrier(mut self, dir: PathBuf) -> Self {
        self.barrier_dir = Some(dir);
        self
    }
}

/// Check whether `point` should fire at this call site. Called by the writer
/// at each instrumented point. Returns an injected error only for error-class
/// failpoints; pause failpoints block and never return.
pub(crate) fn maybe_trigger(cfg: &Option<FailpointConfig>, point: Failpoint) -> Result<()> {
    let Some(cfg) = cfg else { return Ok(()) };
    if cfg.point != point {
        return Ok(());
    }
    let n = cfg.counter.fetch_add(1, Ordering::SeqCst) + 1;
    if n != cfg.trigger_at {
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
            // Block until the parent SIGKILLs this process.
            loop {
                std::thread::sleep(Duration::from_secs(3600));
            }
        }
    }
}
