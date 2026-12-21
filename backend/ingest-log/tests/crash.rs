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

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

use observer_ingest_log::failpoint::Failpoint;
use observer_ingest_log::{test_payload, IngestLog, OpenOptions, Outcome, SqliteLog, StoredBatch};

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

// ---------------------------------------------------------------------------
// A10: sparse out-of-order settlement crash (S4a). Each child appends across
// three tenants, pre-holds a subset, then settles accepted/rejected/held rows
// out of order, logging each *attempt* before the settle and each *receipt*
// after the ACK. The parent kills at a seeded point; on reopen conservation
// must hold, every acknowledged outcome must be exact, and no unattempted row
// may be missing.
// ---------------------------------------------------------------------------

#[test]
fn sparse_settle_crash_random() {
    let bin = env!("CARGO_BIN_EXE_crash-child");
    let parent = common::temp_dir("sparse-settle-crash");
    let mut failures = 0u64;
    let mut uncommitted_seen = false;
    let mut committed_seen = false;
    for seed in 0..20u64 {
        match run_sparse_settle(bin, &parent, seed) {
            Ok(committed) => {
                if committed {
                    committed_seen = true;
                } else {
                    uncommitted_seen = true;
                }
            }
            Err(e) => {
                failures += 1;
                eprintln!("FAIL seed={seed}: {e}");
            }
        }
    }
    common::cleanup(&parent);
    assert_eq!(
        failures, 0,
        "{failures}/20 sparse-settle crash cases failed"
    );
    // B1: both in-flight states must actually be exercised — the ambiguous
    // commit window (committed but not receipted) must not be dead code.
    assert!(
        uncommitted_seen,
        "no uncommitted in-flight attempt (pre-settle kill) was observed"
    );
    assert!(
        committed_seen,
        "no committed in-flight attempt (post-COMMIT kill) was observed"
    );
    eprintln!("sparse-settle crash suite: 20 seeded SIGKILLs passed (both windows)");
}

/// Negative control for the uncommitted accepted-in-flight presence check.
/// Seed 0 kills in the pre-settle window with the one in-flight attempt at
/// position 2 (accepted intent). We delete that row and reconcile the tenant's
/// bytes and `retired` so BOTH the byte reconciliation and conservation still
/// hold, then assert `reconcile_sparse` refuses the loss — proving the presence
/// check catches it independently of accounting.
#[test]
fn sparse_settle_missing_row_uncommitted_accepted() {
    let bin = env!("CARGO_BIN_EXE_crash-child");
    let parent = common::temp_dir("sparse-settle-missing-row");
    // Produces and validates the seed-0 crash state; returns Ok(false) for the
    // uncommitted window.
    assert!(
        !run_sparse_settle(bin, &parent, 0).unwrap(),
        "seed 0 must be the uncommitted window"
    );

    let run_dir = parent.join("seed-0");
    let db = run_dir.join("db.sqlite");
    let ledger = run_dir.join("ledger");

    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        let (tenant, payload_len): (i64, i64) = conn
            .query_row(
                "SELECT tenant, length(payload) FROM batches WHERE pos = 2",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        conn.execute("DELETE FROM batches WHERE pos = 2", [])
            .unwrap();
        conn.execute(
            "UPDATE tenant_usage SET bytes = bytes - ?1, retired = retired + 1 WHERE tenant = ?2",
            rusqlite::params![payload_len, tenant],
        )
        .unwrap();
    }

    let err = reconcile_sparse(&db, &ledger, 2, false).unwrap_err();
    assert!(
        err.contains("missing"),
        "expected a missing-row error, got: {err}"
    );
    common::cleanup(&parent);
}

/// Wait for a marker file to appear, failing if the child exits first (early
/// exit, e.g. a child that bails with no settles must fail, not pass).
fn wait_marker_or_exit(child: &mut Child, marker: &Path) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if marker.exists() {
            return Ok(());
        }
        if child.try_wait().map_err(|e| e.to_string())?.is_some() {
            return Err(format!("child exited before {}", marker.display()));
        }
        if Instant::now() >= deadline {
            // Reap our own child rather than leaving it blocked on a handshake.
            let _ = child.kill();
            let _ = child.wait();
            return Err(format!("timed out waiting for {}", marker.display()));
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Returns `Ok(true)` when the in-flight attempt was killed after COMMIT
/// (committed), `Ok(false)` when killed before settle (uncommitted).
fn run_sparse_settle(bin: &str, parent: &Path, seed: u64) -> Result<bool, String> {
    const N: i64 = 30;
    let run_dir: PathBuf = parent.join(format!("seed-{seed}"));
    std::fs::create_dir_all(&run_dir).map_err(|e| e.to_string())?;
    let db = run_dir.join("db.sqlite");
    let ledger = run_dir.join("ledger");

    // The sync position must not be first in the settle order, so at least one
    // acknowledged (receipted) outcome precedes the kill: nonempty ground truth.
    let rot = (seed % N as u64) as usize;
    let mut order: Vec<i64> = (1..=N).collect();
    order.rotate_left(rot);
    let sync_pos = order[1 + (seed % 20) as usize]; // order index 1..=20, never 0

    let committed = seed % 2 == 1; // even → pre-settle kill; odd → post-COMMIT kill

    let mut child = Command::new(bin)
        .arg("--mode")
        .arg("settle_sparse")
        .arg("--db")
        .arg(&db)
        .arg("--ledger")
        .arg(&ledger)
        .arg("--seed")
        .arg(seed.to_string())
        .arg("--sync-pos")
        .arg(sync_pos.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| format!("spawn child: {e}"))?;

    // All appends and pre-holds must be durable before the kill.
    let started = PathBuf::from(format!("{}.started", ledger.display()));
    wait_marker_or_exit(&mut child, &started).map_err(|e| format!("child did not start: {e}"))?;

    let pre = PathBuf::from(format!("{}.pre", ledger.display()));
    let post = PathBuf::from(format!("{}.post", ledger.display()));
    let go = PathBuf::from(format!("{}.go", ledger.display()));
    let go2 = PathBuf::from(format!("{}.go2", ledger.display()));

    if committed {
        // Drive the child into the post-COMMIT, pre-receipt window.
        wait_marker_or_exit(&mut child, &pre)
            .map_err(|e| format!("child did not reach the pre window: {e}"))?;
        if let Err(e) = std::fs::write(&go, b"go") {
            let _ = child.kill();
            let _ = child.wait();
            return Err(format!("write go marker: {e}"));
        }
        wait_marker_or_exit(&mut child, &post)
            .map_err(|e| format!("child did not reach the post window: {e}"))?;
    } else {
        // Kill in the pre-settle window (uncommitted).
        wait_marker_or_exit(&mut child, &pre)
            .map_err(|e| format!("child did not reach the pre window: {e}"))?;
    }

    // The child must be alive and mid-handshake here; an already-exited child
    // is an early exit (B1), not a valid kill.
    if child.try_wait().map_err(|e| e.to_string())?.is_some() {
        return Err("child exited before the kill (early exit)".into());
    }
    child.kill().expect("SIGKILL");
    child.wait().expect("wait");
    let _ = std::fs::remove_file(&go2);

    reconcile_sparse(&db, &ledger, sync_pos, committed)?;
    Ok(committed)
}

/// Parsed ledger. `attempts` is every `T` record, `receipts` every `R` record.
struct SparseLedger {
    holds: HashSet<i64>,
    attempts: HashMap<i64, char>,
    receipts: HashMap<i64, String>,
    append_positions: Vec<i64>,
}

/// Parse the ledger byte-exactly. Every record is one `write_all`, so a SIGKILL
/// can only tear the trailing record: if the file does not end in `\n`, that
/// final segment is an incomplete fragment and is ignored; every newline-
/// terminated line must parse in full, so missing interior evidence (a torn or
/// malformed interior line) is rejected rather than skipped.
fn parse_sparse_ledger(ledger: &Path) -> Result<SparseLedger, String> {
    let bytes = std::fs::read(ledger).map_err(|e| format!("read ledger: {e}"))?;
    let text = String::from_utf8_lossy(&bytes);
    let mut complete: Vec<&str> = text.split('\n').collect();
    complete.pop(); // final segment: "" if the file ends with '\n', else torn

    let mut holds = HashSet::new();
    let mut attempts = HashMap::new();
    let mut receipts = HashMap::new();
    let mut append_positions = Vec::new();
    for line in complete {
        if line.is_empty() {
            continue;
        }
        let mut parts = line.split_whitespace();
        match parts.next() {
            Some("A") => {
                let p: i64 = parts
                    .next()
                    .ok_or("A malformed")?
                    .parse::<i64>()
                    .map_err(|e| e.to_string())?;
                append_positions.push(p);
            }
            Some("H") => {
                let _t = parts.next();
                let p: i64 = parts
                    .next()
                    .ok_or("H malformed")?
                    .parse::<i64>()
                    .map_err(|e| e.to_string())?;
                holds.insert(p);
            }
            Some("T") => {
                let p: i64 = parts
                    .next()
                    .ok_or("T malformed")?
                    .parse::<i64>()
                    .map_err(|e| e.to_string())?;
                let intent: char = parts
                    .next()
                    .ok_or("T intent")?
                    .parse::<char>()
                    .map_err(|e| e.to_string())?;
                attempts.insert(p, intent);
            }
            Some("R") => {
                let p: i64 = parts
                    .next()
                    .ok_or("R malformed")?
                    .parse::<i64>()
                    .map_err(|e| e.to_string())?;
                let _intent = parts.next();
                let result = parts.next().unwrap_or("").to_string();
                receipts.insert(p, result);
            }
            other => return Err(format!("unrecognized ledger record {:?}", other)),
        }
    }
    Ok(SparseLedger {
        holds,
        attempts,
        receipts,
        append_positions,
    })
}

/// Reconcile a sparse-settle crash: conservation already held on open; here we
/// verify that every acknowledged outcome is exact, every unattempted row is
/// present and unsettled with its setup hold state, and the one in-flight
/// attempt (attempt without receipt) is exactly `sync_pos`, observed in the
/// expected `committed`/uncommitted state.
fn reconcile_sparse(
    db: &Path,
    ledger: &Path,
    sync_pos: i64,
    committed: bool,
) -> Result<(), String> {
    const N: i64 = 30;
    let led = parse_sparse_ledger(ledger)?;

    if led.append_positions.len() as i64 != N {
        return Err(format!(
            "append ledger has {} records, expected {N}",
            led.append_positions.len()
        ));
    }
    // Nonempty acknowledged ground truth (B1): the kill must not land before
    // any receipt, or the test would pass vacuously.
    if led.receipts.is_empty() {
        return Err("no acknowledged outcomes (empty ground truth)".into());
    }

    // A successful open already runs the conservation check; any loss or
    // counter drift would refuse the file here.
    let log = SqliteLog::open(db, &OpenOptions::default()).map_err(|e| format!("reopen: {e}"))?;
    let batches = log.read(0, usize::MAX).map_err(|e| format!("read: {e}"))?;
    let by_pos: HashMap<i64, StoredBatch> = batches.into_iter().map(|b| (b.position, b)).collect();

    let mut in_flight: Vec<i64> = Vec::new();
    for pos in 1..=N {
        let held = led.holds.contains(&pos);
        let batch = by_pos.get(&pos);
        let intent = led.attempts.get(&pos).copied();
        let receipt = led.receipts.get(&pos).map(|s| s.as_str());

        if let Some(result) = receipt {
            // Acknowledged: the outcome must be exact.
            let i = intent.ok_or_else(|| format!("receipt without attempt at pos {pos}"))?;
            match i {
                'a' => {
                    if result != "deleted" {
                        return Err(format!("accepted settle pos {pos} result {result}"));
                    }
                    if batch.is_some() {
                        return Err(format!("acknowledged accepted pos {pos} still retained"));
                    }
                }
                'r' => {
                    let b =
                        batch.ok_or_else(|| format!("acknowledged rejected pos {pos} missing"))?;
                    if b.outcome != Some(Outcome::Rejected) || b.auth_hold {
                        return Err(format!("acknowledged rejected pos {pos} inconsistent"));
                    }
                }
                'h' => {
                    let b = batch.ok_or_else(|| format!("acknowledged held pos {pos} missing"))?;
                    if b.outcome != Some(Outcome::Accepted) || !b.auth_hold {
                        return Err(format!("acknowledged held-accepted pos {pos} inconsistent"));
                    }
                }
                other => return Err(format!("bad intent {other} at pos {pos}")),
            }
        } else if let Some(i) = intent {
            // In-flight attempt: exactly `sync_pos`, in the expected state.
            in_flight.push(pos);
            if pos != sync_pos {
                return Err(format!(
                    "unexpected in-flight attempt at pos {pos} (sync is {sync_pos})"
                ));
            }
            match i {
                'a' => {
                    if committed {
                        if batch.is_some() {
                            return Err(format!("committed accepted pos {pos} still retained"));
                        }
                    } else {
                        // The settle has not run in this window: the row must
                        // still be present, pending and unheld. Requiring
                        // presence (not merely "not settled") is what makes a
                        // missing uncommitted row a loss even when the bytes
                        // and counters have been reconciled.
                        let b = batch
                            .ok_or_else(|| format!("uncommitted accepted pos {pos} missing"))?;
                        if b.outcome.is_some() || b.auth_hold {
                            return Err(format!("uncommitted accepted pos {pos} inconsistent"));
                        }
                    }
                }
                'r' => {
                    let b = batch.ok_or_else(|| format!("in-flight rejected pos {pos} missing"))?;
                    if committed {
                        if b.outcome != Some(Outcome::Rejected) || b.auth_hold {
                            return Err(format!("committed rejected pos {pos} inconsistent"));
                        }
                    } else if b.outcome.is_some() || b.auth_hold {
                        return Err(format!("uncommitted rejected pos {pos} inconsistent"));
                    }
                }
                'h' => {
                    let b = batch.ok_or_else(|| format!("in-flight held pos {pos} missing"))?;
                    if committed {
                        if b.outcome != Some(Outcome::Accepted) || !b.auth_hold {
                            return Err(format!("committed held pos {pos} inconsistent"));
                        }
                    } else if b.outcome.is_some() || !b.auth_hold {
                        return Err(format!("uncommitted held pos {pos} inconsistent"));
                    }
                }
                other => return Err(format!("bad intent {other} at pos {pos}")),
            }
        } else {
            // Unattempted: present and unsettled, with the setup hold state.
            let b = batch.ok_or_else(|| format!("unattempted pos {pos} missing"))?;
            if b.outcome.is_some() {
                return Err(format!("unattempted pos {pos} has an outcome"));
            }
            if b.auth_hold != held {
                return Err(format!("unattempted pos {pos} hold mismatch"));
            }
        }
    }

    if in_flight.len() != 1 {
        return Err(format!(
            "expected exactly one in-flight attempt, got {}",
            in_flight.len()
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// T10: attempt-intent crash random (S6a). Each child appends, begins one
// intent per row, then runs a deterministic mix of settle-with-attempt and end
// operations, logging each *attempt* (`T`) before the call and each *receipt*
// (`R`) after the ACK. The parent kills at a seeded point; on reopen integrity
// must hold, every acknowledged intent is present unless an acknowledged
// settle/end removed it, and nothing unacknowledged was removed.
// ---------------------------------------------------------------------------

#[cfg(feature = "failpoints")]
struct AttemptsLedger {
    appends: Vec<i64>,
    /// position -> (epoch, counter)
    begins: HashMap<i64, (u64, u64)>,
    /// position -> (op, receipt result or None when in-flight)
    ops: HashMap<i64, (char, Option<String>)>,
}

#[cfg(feature = "failpoints")]
fn parse_attempts_ledger(ledger: &Path) -> Result<AttemptsLedger, String> {
    let bytes = std::fs::read(ledger).map_err(|e| format!("read ledger: {e}"))?;
    let text = String::from_utf8_lossy(&bytes);
    let mut complete: Vec<&str> = text.split('\n').collect();
    complete.pop(); // final segment: "" if the file ends with '\n', else torn

    let mut appends = Vec::new();
    let mut begins = HashMap::new();
    let mut ops: HashMap<i64, (char, Option<String>)> = HashMap::new();
    for line in complete {
        if line.is_empty() {
            continue;
        }
        let mut parts = line.split_whitespace();
        match parts.next() {
            Some("A") => {
                let p: i64 = parts
                    .next()
                    .ok_or("A malformed")?
                    .parse::<i64>()
                    .map_err(|e| e.to_string())?;
                appends.push(p);
            }
            Some("B") => {
                let p: i64 = parts
                    .next()
                    .ok_or("B pos")?
                    .parse::<i64>()
                    .map_err(|e| e.to_string())?;
                let epoch: u64 = parts
                    .next()
                    .ok_or("B epoch")?
                    .parse::<u64>()
                    .map_err(|e| e.to_string())?;
                let counter: u64 = parts
                    .next()
                    .ok_or("B counter")?
                    .parse::<u64>()
                    .map_err(|e| e.to_string())?;
                begins.insert(p, (epoch, counter));
            }
            Some("T") => {
                let op: char = parts
                    .next()
                    .ok_or("T op")?
                    .parse::<char>()
                    .map_err(|e| e.to_string())?;
                let p: i64 = parts
                    .next()
                    .ok_or("T pos")?
                    .parse::<i64>()
                    .map_err(|e| e.to_string())?;
                ops.entry(p).or_insert((op, None));
            }
            Some("R") => {
                let op: char = parts
                    .next()
                    .ok_or("R op")?
                    .parse::<char>()
                    .map_err(|e| e.to_string())?;
                let p: i64 = parts
                    .next()
                    .ok_or("R pos")?
                    .parse::<i64>()
                    .map_err(|e| e.to_string())?;
                let result = parts.next().unwrap_or("").to_string();
                ops.insert(p, (op, Some(result)));
            }
            other => return Err(format!("unrecognized ledger record {:?}", other)),
        }
    }
    Ok(AttemptsLedger {
        appends,
        begins,
        ops,
    })
}

/// Reconcile an attempts crash: integrity already held on open; here we verify
/// the intent set and row state are exact. The one in-flight operation
/// (attempt without receipt) is exactly `sync_pos`, observed in the expected
/// `committed`/uncommitted state.
#[cfg(feature = "failpoints")]
fn reconcile_attempts(
    db: &Path,
    ledger: &Path,
    sync_pos: i64,
    committed: bool,
) -> Result<(), String> {
    const N: i64 = 12;
    let led = parse_attempts_ledger(ledger)?;

    if led.appends.len() as i64 != N {
        return Err(format!(
            "append ledger has {} records, expected {N}",
            led.appends.len()
        ));
    }
    if led.begins.len() != N as usize {
        return Err(format!(
            "begin ledger has {} records, expected {N}",
            led.begins.len()
        ));
    }
    // Nonempty acknowledged ground truth (B1).
    if led.ops.values().filter(|(_, r)| r.is_some()).count() == 0 {
        return Err("no acknowledged operations (empty ground truth)".into());
    }

    // A successful open already runs integrity; any dangling/mismatched intent
    // would refuse the file here.
    let log = SqliteLog::open(db, &OpenOptions::default()).map_err(|e| format!("reopen: {e}"))?;
    let attempts = log.attempts().map_err(|e| e.to_string())?;
    let by_pos_attempt: HashMap<i64, (u64, u64)> = attempts
        .iter()
        .map(|s| (s.position, (s.attempt.epoch, s.attempt.counter)))
        .collect();
    let batches = log.read(0, usize::MAX).map_err(|e| format!("read: {e}"))?;
    let rows: HashMap<i64, StoredBatch> = batches.into_iter().map(|b| (b.position, b)).collect();

    let mut in_flight: Vec<i64> = Vec::new();
    for pos in 1..=N {
        let op = if pos % 2 == 0 { 'S' } else { 'E' };
        let intended = *led
            .begins
            .get(&pos)
            .ok_or_else(|| format!("missing begin for pos {pos}"))?;
        let has_intent = by_pos_attempt.get(&pos) == Some(&intended);
        let row = rows.get(&pos);

        match led.ops.get(&pos) {
            Some((o, Some(_))) => {
                if *o != op {
                    return Err(format!("op mismatch at pos {pos}: got {o}, expected {op}"));
                }
                match *o {
                    'S' => {
                        if row.is_some() {
                            return Err(format!("receipted settle pos {pos} still retained"));
                        }
                        if has_intent {
                            return Err(format!("receipted settle pos {pos} still has intent"));
                        }
                    }
                    'E' => {
                        let r = row.ok_or_else(|| format!("receipted end pos {pos} missing"))?;
                        if r.outcome.is_some() || r.auth_hold {
                            return Err(format!("receipted end pos {pos} inconsistent"));
                        }
                        if has_intent {
                            return Err(format!("receipted end pos {pos} still has intent"));
                        }
                    }
                    _ => unreachable!(),
                }
            }
            Some((o, None)) => {
                in_flight.push(pos);
                if pos != sync_pos {
                    return Err(format!(
                        "unexpected in-flight op at pos {pos} (sync is {sync_pos})"
                    ));
                }
                if *o != op {
                    return Err(format!("in-flight op mismatch at pos {pos}"));
                }
                match *o {
                    'S' => {
                        if committed {
                            if row.is_some() {
                                return Err(format!("committed settle pos {pos} still retained"));
                            }
                            if has_intent {
                                return Err(format!("committed settle pos {pos} still has intent"));
                            }
                        } else {
                            let r =
                                row.ok_or_else(|| format!("uncommitted settle pos {pos} missing"))?;
                            if r.outcome.is_some() || r.auth_hold {
                                return Err(format!("uncommitted settle pos {pos} inconsistent"));
                            }
                            if !has_intent {
                                return Err(format!(
                                    "uncommitted settle pos {pos} lost its intent"
                                ));
                            }
                        }
                    }
                    'E' => {
                        let r = row.ok_or_else(|| format!("in-flight end pos {pos} missing"))?;
                        if r.outcome.is_some() || r.auth_hold {
                            return Err(format!("in-flight end pos {pos} inconsistent"));
                        }
                        if committed && has_intent {
                            return Err(format!("committed end pos {pos} still has intent"));
                        }
                        if !committed && !has_intent {
                            return Err(format!("uncommitted end pos {pos} lost its intent"));
                        }
                    }
                    _ => unreachable!(),
                }
            }
            None => {
                if !has_intent {
                    return Err(format!("unattempted pos {pos} lost its intent"));
                }
                let r = row.ok_or_else(|| format!("unattempted pos {pos} missing"))?;
                if r.outcome.is_some() || r.auth_hold {
                    return Err(format!("unattempted pos {pos} inconsistent"));
                }
            }
        }
    }

    if in_flight.len() != 1 {
        return Err(format!(
            "expected exactly one in-flight operation, got {}",
            in_flight.len()
        ));
    }
    Ok(())
}

/// Returns `Ok(true)` when the in-flight operation was killed after COMMIT
/// (committed), `Ok(false)` when killed before the operation (uncommitted).
#[cfg(feature = "failpoints")]
fn run_attempts_crash(bin: &str, parent: &Path, seed: u64) -> Result<bool, String> {
    const N: i64 = 12;
    let run_dir: PathBuf = parent.join(format!("seed-{seed}"));
    std::fs::create_dir_all(&run_dir).map_err(|e| e.to_string())?;
    let db = run_dir.join("db.sqlite");
    let ledger = run_dir.join("ledger");

    // The sync position must not be first in the op order, so at least one
    // acknowledged (receipted) operation precedes the kill.
    let rot = (seed % N as u64) as usize;
    let mut order: Vec<i64> = (1..=N).collect();
    order.rotate_left(rot);
    // order index 1..=(N-2), never 0 (so a receipted op precedes) and never the
    // last element.
    let sync_pos = order[1 + (seed % (N as u64 - 2)) as usize];

    let committed = seed % 2 == 1; // even → pre-op kill; odd → post-COMMIT kill

    let mut child = Command::new(bin)
        .arg("--mode")
        .arg("attempts")
        .arg("--db")
        .arg(&db)
        .arg("--ledger")
        .arg(&ledger)
        .arg("--seed")
        .arg(seed.to_string())
        .arg("--sync-pos")
        .arg(sync_pos.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| format!("spawn child: {e}"))?;

    // All appends and begins must be durable before the kill.
    let started = PathBuf::from(format!("{}.started", ledger.display()));
    wait_marker_or_exit(&mut child, &started).map_err(|e| format!("child did not start: {e}"))?;

    let pre = PathBuf::from(format!("{}.pre", ledger.display()));
    let post = PathBuf::from(format!("{}.post", ledger.display()));
    let go = PathBuf::from(format!("{}.go", ledger.display()));
    let go2 = PathBuf::from(format!("{}.go2", ledger.display()));

    if committed {
        wait_marker_or_exit(&mut child, &pre)
            .map_err(|e| format!("child did not reach the pre window: {e}"))?;
        if let Err(e) = std::fs::write(&go, b"go") {
            let _ = child.kill();
            let _ = child.wait();
            return Err(format!("write go marker: {e}"));
        }
        wait_marker_or_exit(&mut child, &post)
            .map_err(|e| format!("child did not reach the post window: {e}"))?;
    } else {
        wait_marker_or_exit(&mut child, &pre)
            .map_err(|e| format!("child did not reach the pre window: {e}"))?;
    }

    if child.try_wait().map_err(|e| e.to_string())?.is_some() {
        return Err("child exited before the kill (early exit)".into());
    }
    child.kill().expect("SIGKILL");
    child.wait().expect("wait");
    let _ = std::fs::remove_file(&go2);

    reconcile_attempts(&db, &ledger, sync_pos, committed)?;
    Ok(committed)
}

#[cfg(feature = "failpoints")]
#[test]
fn attempts_crash_random() {
    let bin = env!("CARGO_BIN_EXE_crash-child");
    let parent = common::temp_dir("attempts-crash");
    let mut failures = 0u64;
    let mut uncommitted_seen = false;
    let mut committed_seen = false;
    for seed in 0..20u64 {
        match run_attempts_crash(bin, &parent, seed) {
            Ok(c) => {
                if c {
                    committed_seen = true;
                } else {
                    uncommitted_seen = true;
                }
            }
            Err(e) => {
                failures += 1;
                eprintln!("FAIL seed={seed}: {e}");
            }
        }
    }
    common::cleanup(&parent);
    assert_eq!(failures, 0, "{failures}/20 attempts crash cases failed");
    assert!(
        uncommitted_seen,
        "no uncommitted in-flight operation (pre-op kill) was observed"
    );
    assert!(
        committed_seen,
        "no committed in-flight operation (post-COMMIT kill) was observed"
    );
    eprintln!("attempts crash suite: 20 seeded SIGKILLs passed (both windows)");
}
