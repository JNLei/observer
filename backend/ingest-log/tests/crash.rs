//! SIGKILL crash/recovery suite (requires the `failpoints` feature).
//!
//! 200 seeded process kills (5 pause failpoints × 40 seeds). Each child appends
//! deterministic batches, recording each acknowledged position to an external
//! ledger that is fsynced per line, then blocks at a configured pause failpoint.
//! The parent waits for the failpoint barrier, then waits for the ledger to hold
//! the *complete, nonempty, expected* acknowledged set before SIGKILLing the
//! child. On reopen it reconciles: every acknowledged position is recovered
//! byte-exact, no partial request is ever visible, positions stay monotonic, and
//! the durable row count matches the per-failpoint expectation.
//!
//! These kills are deterministic pause-point interruptions, not real syscall
//! interposition (see the coordinator's external probe for kill-inside-fsync
//! evidence). `DuringCheckpoint` pauses between the database sync and the WAL
//! reset of the explicit two-stage checkpoint, interrupting an in-progress
//! checkpoint on the WAL-reset recovery path.

#![cfg(feature = "failpoints")]

mod common;

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

use observer_ingest_log::failpoint::Failpoint;
use observer_ingest_log::{test_payload, IngestLog, OpenOptions, SqliteLog};

const KILL_FAILPOINTS: [Failpoint; 5] = [
    Failpoint::BeforeInsert,
    Failpoint::AfterInsert,
    Failpoint::BeforeCommit,
    Failpoint::AfterCommit,
    Failpoint::DuringCheckpoint,
];

const COUNT: u64 = 8;

fn seeds() -> u64 {
    std::env::var("OBSERVE_CRASH_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(40)
}

/// The `at`-th occurrence of each failpoint. `at` is always in `[2, COUNT]` so
/// every trial acknowledges at least one record (the ledger is non-vacuous).
fn at_for(seed: u64) -> u64 {
    (seed % (COUNT - 1)) + 2
}

/// Expected durable and acknowledged counts for a failpoint fired at `at`.
fn expectations(point: Failpoint, at: u64) -> (u64, u64) {
    match point {
        // Append `at` is in-flight (inserted but not committed / not inserted):
        // `at - 1` rows durable, all acknowledged.
        Failpoint::BeforeInsert | Failpoint::AfterInsert | Failpoint::BeforeCommit => {
            (at - 1, at - 1)
        }
        // Append `at` committed but not yet replied: durable but unacknowledged.
        Failpoint::AfterCommit => (at, at - 1),
        // Append `at` committed and acknowledged, then the checkpoint is
        // interrupted between its database sync and WAL reset.
        Failpoint::DuringCheckpoint => (at, at),
        // Error failpoints are not part of the crash suite.
        _ => unreachable!("crash suite uses only pause failpoints"),
    }
}

#[test]
fn sigkill_crash_recovery() {
    let bin = env!("CARGO_BIN_EXE_crash-child");
    let seeds = seeds();
    let parent = common::temp_dir("crash");
    let mut total = 0u64;
    let mut failures = 0u64;
    for point in KILL_FAILPOINTS {
        for seed in 0..seeds {
            total += 1;
            let at = at_for(seed);
            if let Err(e) = run_kill(bin, &parent, point, seed, at) {
                failures += 1;
                eprintln!("FAIL {point:?} seed={seed} at={at}: {e}");
            }
        }
    }
    common::cleanup(&parent);
    assert_eq!(
        failures, 0,
        "{failures}/{total} seeded SIGKILL cases failed"
    );
    eprintln!("crash suite: {total} seeded SIGKILLs passed");
}

fn run_kill(bin: &str, parent: &Path, point: Failpoint, seed: u64, at: u64) -> Result<(), String> {
    let run_dir: PathBuf = parent.join(format!("{}-{}", point.name(), seed));
    std::fs::create_dir_all(&run_dir).map_err(|e| e.to_string())?;
    let db = run_dir.join("db.sqlite");
    let ledger = run_dir.join("ledger");
    let barrier = run_dir.join("barrier");
    std::fs::create_dir_all(&barrier).map_err(|e| e.to_string())?;

    let mut child = Command::new(bin)
        .arg("--db")
        .arg(&db)
        .arg("--ledger")
        .arg(&ledger)
        .arg("--barrier")
        .arg(&barrier)
        .arg("--failpoint")
        .arg(point.name())
        .arg("--at")
        .arg(at.to_string())
        .arg("--count")
        .arg(COUNT.to_string())
        .arg("--seed")
        .arg(seed.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| format!("spawn child: {e}"))?;

    let marker = barrier.join(format!("{}.reached", point.name()));
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut reached = false;
    while Instant::now() < deadline {
        if marker.exists() {
            reached = true;
            break;
        }
        if child.try_wait().map_err(|e| e.to_string())?.is_some() {
            break; // child exited before reaching the failpoint
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    if !reached {
        let _ = child.kill();
        let _ = child.wait();
        return Err("child did not reach the failpoint barrier".into());
    }

    // Require the complete, nonempty expected acknowledged ledger before the
    // kill, so the trial is never vacuous and the kill lands at a state where
    // exactly the expected records have been acknowledged.
    let (_, expect_acked) = expectations(point, at);
    if !wait_for_ledger(&ledger, expect_acked, Duration::from_secs(10))? {
        let _ = child.kill();
        let _ = child.wait();
        return Err(format!(
            "ledger did not reach {expect_acked} acknowledged records"
        ));
    }

    child.kill().map_err(|e| format!("SIGKILL: {e}"))?;
    child.wait().map_err(|e| format!("wait: {e}"))?;

    reconcile(&db, &ledger, seed, point, at)
}

fn wait_for_ledger(ledger: &Path, expect: u64, timeout: Duration) -> Result<bool, String> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if ledger_lines(ledger)? == expect {
            return Ok(true);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(ledger_lines(ledger)? == expect)
}

fn ledger_lines(ledger: &Path) -> Result<u64, String> {
    if !ledger.exists() {
        return Ok(0);
    }
    let text = std::fs::read_to_string(ledger).map_err(|e| format!("read ledger: {e}"))?;
    Ok(text.lines().filter(|l| !l.trim().is_empty()).count() as u64)
}

fn read_ledger(ledger: &Path) -> Result<Vec<(u64, i64)>, String> {
    let mut out = Vec::new();
    if !ledger.exists() {
        return Ok(out);
    }
    let text = std::fs::read_to_string(ledger).map_err(|e| format!("read ledger: {e}"))?;
    for line in text.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let mut parts = line.split_whitespace();
        let index: u64 = parts
            .next()
            .ok_or("ledger malformed")?
            .parse::<u64>()
            .map_err(|e| e.to_string())?;
        let position: i64 = parts
            .next()
            .ok_or("ledger malformed")?
            .parse::<i64>()
            .map_err(|e| e.to_string())?;
        out.push((index, position));
    }
    Ok(out)
}

fn reconcile(db: &Path, ledger: &Path, seed: u64, point: Failpoint, at: u64) -> Result<(), String> {
    let (expect_durable, expect_acked) = expectations(point, at);

    // Complete, nonempty ledger: exactly the expected acknowledged set.
    let ledger_entries = read_ledger(ledger)?;
    if ledger_entries.len() as u64 != expect_acked {
        return Err(format!(
            "ledger has {} acknowledged records, expected {expect_acked}",
            ledger_entries.len()
        ));
    }
    if expect_acked == 0 {
        return Err("expected acknowledged ledger is empty (non-vacuous violation)".into());
    }

    let log = SqliteLog::open(db, &OpenOptions::default()).map_err(|e| format!("reopen: {e}"))?;
    // read() verifies digest, ID lengths and row shape; a partial/corrupt row
    // surfaces as an error rather than corrupt bytes.
    let batches = log.read(0, usize::MAX).map_err(|e| format!("read: {e}"))?;

    if batches.len() as u64 != expect_durable {
        return Err(format!(
            "expected {expect_durable} durable batches, found {}",
            batches.len()
        ));
    }

    // Positions monotonic and complete (no partial request).
    let mut prev = 0i64;
    let mut positions = HashSet::new();
    for b in &batches {
        if b.position <= prev {
            return Err(format!(
                "positions not monotonic: {} after {prev}",
                b.position
            ));
        }
        prev = b.position;
        positions.insert(b.position);
        if !(1..=COUNT as i64).contains(&b.position) {
            return Err(format!("position {} out of range", b.position));
        }
        if b.tenant != 1 || b.n != 1 {
            return Err(format!("bad metadata at position {}", b.position));
        }
        if b.batch_id == [0u8; 16] {
            return Err(format!("zero batch_id at position {}", b.position));
        }
        if b.sha256.to_vec() != Sha256::digest(&b.payload).to_vec() {
            return Err(format!("sha256 mismatch at position {}", b.position));
        }
        if b.payload != test_payload(seed, b.position as u64) {
            return Err(format!("payload not byte-exact at position {}", b.position));
        }
    }

    // Every acknowledged record is recovered byte-exact at its recorded
    // position (independent ledger, not the stored digest).
    let acked_positions: HashSet<i64> = ledger_entries.iter().map(|(_, p)| *p).collect();
    for (index, position) in &ledger_entries {
        match batches.iter().find(|b| b.position == *position) {
            Some(b) => {
                if b.payload != test_payload(seed, *index) {
                    return Err(format!(
                        "acknowledged record {index} at position {position} is not byte-exact"
                    ));
                }
            }
            None => return Err(format!("acknowledged position {position} not recovered")),
        }
    }

    // No acknowledged position may be missing, and no partial/extra request.
    if positions.len() as u64 != expect_durable {
        return Err("duplicate or unexpected positions".into());
    }

    match point {
        Failpoint::BeforeInsert | Failpoint::AfterInsert | Failpoint::BeforeCommit => {
            if positions.contains(&(at as i64)) {
                return Err(format!("in-flight batch {at} must not be durable"));
            }
            if acked_positions.contains(&(at as i64)) {
                return Err(format!("in-flight batch {at} was acknowledged"));
            }
        }
        Failpoint::AfterCommit => {
            if !positions.contains(&(at as i64)) {
                return Err(format!("durable-but-unacknowledged batch {at} missing"));
            }
            if acked_positions.contains(&(at as i64)) {
                return Err(format!("batch {at} must be unacknowledged"));
            }
        }
        Failpoint::DuringCheckpoint => {
            if !positions.contains(&(at as i64)) {
                return Err(format!(
                    "acknowledged batch {at} missing after interrupted checkpoint"
                ));
            }
            if !acked_positions.contains(&(at as i64)) {
                return Err(format!("batch {at} must be acknowledged"));
            }
        }
        _ => unreachable!("crash suite uses only pause failpoints"),
    }
    Ok(())
}
