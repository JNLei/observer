//! SIGKILL crash/recovery suite (requires the `failpoints` feature).
//!
//! 200 seeded process kills (5 pause failpoints × 40 seeds). Each child
//! appends deterministic batches, recording acknowledged positions to an
//! external ledger, then blocks at a configured failpoint via a barrier file.
//! The parent SIGKILLs it and reconciles the reopened database against the
//! ledger: every acknowledged position is recovered byte-exact, no partial
//! request is ever visible, and positions stay monotonic.

#![cfg(feature = "failpoints")]

mod common;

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
            let at = (seed % COUNT) + 1;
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

    child.kill().map_err(|e| format!("SIGKILL: {e}"))?;
    child.wait().map_err(|e| format!("wait: {e}"))?;

    reconcile(&db, &ledger, seed, point, at)
}

fn reconcile(db: &Path, ledger: &Path, seed: u64, point: Failpoint, at: u64) -> Result<(), String> {
    let mut ledger_positions: Vec<i64> = Vec::new();
    if ledger.exists() {
        let text = std::fs::read_to_string(ledger).map_err(|e| format!("read ledger: {e}"))?;
        for line in text.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let mut parts = line.split_whitespace();
            let _i: u64 = parts
                .next()
                .ok_or("ledger malformed")?
                .parse::<u64>()
                .map_err(|e| e.to_string())?;
            let pos: i64 = parts
                .next()
                .ok_or("ledger malformed")?
                .parse::<i64>()
                .map_err(|e| e.to_string())?;
            ledger_positions.push(pos);
        }
    }

    let log = SqliteLog::open(db, &OpenOptions::default()).map_err(|e| format!("reopen: {e}"))?;
    let batches = log.read(0, usize::MAX).map_err(|e| format!("read: {e}"))?;

    // Deterministic durable count per failpoint class.
    let expect = match point {
        Failpoint::BeforeInsert | Failpoint::AfterInsert | Failpoint::BeforeCommit => at - 1,
        _ => at,
    };
    if batches.len() as u64 != expect {
        return Err(format!(
            "expected {expect} durable batches, found {}",
            batches.len()
        ));
    }

    // Positions monotonic; every durable batch complete and byte-correct.
    let ledger_set: std::collections::HashSet<i64> = ledger_positions.iter().copied().collect();
    let mut prev = 0i64;
    for b in &batches {
        if b.position <= prev {
            return Err(format!(
                "positions not monotonic: {} after {prev}",
                b.position
            ));
        }
        prev = b.position;
        if !(1..=COUNT as i64).contains(&b.position) {
            return Err(format!("position {} out of range", b.position));
        }
        if b.tenant != 1 || b.n != 1 {
            return Err(format!("bad metadata at position {}", b.position));
        }
        if b.sha256.to_vec() != Sha256::digest(&b.payload).to_vec() {
            return Err(format!("sha256 mismatch at position {}", b.position));
        }
        if b.payload != test_payload(seed, b.position as u64) {
            return Err(format!("payload not byte-exact at position {}", b.position));
        }
    }

    // Every acknowledged (ledger) position must be recovered byte-exact.
    for pos in &ledger_positions {
        if !batches.iter().any(|b| b.position == *pos) {
            return Err(format!("acknowledged position {pos} not recovered"));
        }
    }

    match point {
        Failpoint::BeforeInsert | Failpoint::AfterInsert | Failpoint::BeforeCommit => {
            if batches.iter().any(|b| b.position == at as i64) {
                return Err(format!("in-flight batch {at} must not be durable"));
            }
            if ledger_set.contains(&(at as i64)) {
                return Err(format!("in-flight batch {at} was acknowledged"));
            }
        }
        _ => {
            if !batches.iter().any(|b| b.position == at as i64) {
                return Err(format!("durable-but-unacknowledged batch {at} missing"));
            }
        }
    }
    Ok(())
}
