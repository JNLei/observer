//! Shared helpers for ingest-log integration tests.
#![allow(dead_code)] // some helpers are used by only a subset of the test binaries

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use observer_ingest_log::{Batch, OpenOptions, SqliteLog};

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// Create a fresh, uniquely-named temp dir. Callers clean up best-effort;
/// everything is synthetic and under the OS temp dir.
pub fn temp_dir(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "observer-ingest-log-{name}-{}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

pub fn db_path(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!("{name}.db"))
}

pub fn open(dir: &Path, name: &str) -> SqliteLog {
    SqliteLog::open(&db_path(dir, name), &OpenOptions::default()).expect("open log")
}

pub fn open_with(dir: &Path, name: &str, opts: &OpenOptions) -> SqliteLog {
    SqliteLog::open(&db_path(dir, name), opts).expect("open log")
}

pub fn batch(tenant: u64, payload: Vec<u8>) -> Batch {
    Batch {
        tenant,
        credential: 1,
        policy_version: 1,
        n: 1,
        payload,
    }
}

pub fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}
