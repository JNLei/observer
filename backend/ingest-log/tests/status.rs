//! S5 durable status snapshot tests (C15): positions, completeness reasons,
//! held breakdown (never "unsent"), tenant isolation, and legacy rows — all
//! through the `IngestLog` trait surface against `SqliteLog`.

mod common;

use std::path::Path;

use observer_ingest_log::{
    Appended, AttemptId, AttemptIntent, AttemptMode, Batch, ErrorKind, IngestLog, OpenOptions,
    Settled, Settlement, SqliteLog, FLAG_AMBIGUOUS_ATTEMPT, FLAG_POSSIBLY_IN_SINK,
};

fn append(log: &SqliteLog, tenant: u64, credential: u64, tag: u8) -> Appended {
    log.append(Batch {
        tenant,
        credential,
        policy_version: 1,
        n: 1,
        payload: vec![tag; 16],
    })
    .unwrap()
}

/// Fixed wall-clock used only to derive ages (deterministic).
const NOW_NS: i64 = 1_600_000_000_000_000_000 + 5_000_000_000;

// ---------------------------------------------------------------------------
// Indexed, completeness and reason counts.
// ---------------------------------------------------------------------------

#[test]
fn indexed_completeness_and_reasons() {
    let dir = common::temp_dir("status-reasons");
    let log = common::open(&dir, "s");

    // tenant 1, credential 1: seq 1..3; credential 2: seq 4; credential 1: seq 5.
    let a1 = append(&log, 1, 1, 1);
    let a2 = append(&log, 1, 1, 2);
    let a3 = append(&log, 1, 1, 3);
    let _a4 = append(&log, 1, 2, 4);
    let a5 = append(&log, 1, 1, 5);

    assert_eq!(
        log.settle(a1.position, &a1.batch_id, Settlement::accepted())
            .unwrap(),
        Settled::Deleted
    );
    assert_eq!(
        log.settle(a2.position, &a2.batch_id, Settlement::partial(3))
            .unwrap(),
        Settled::Recorded
    );
    assert_eq!(
        log.settle(a3.position, &a3.batch_id, Settlement::rejected(400))
            .unwrap(),
        Settled::Recorded
    );
    // Hold only credential 2 (seq 4); seq 5 stays open.
    assert_eq!(log.hold_authority(1, 2).unwrap(), 1);

    let s = log.tenant_status(1, NOW_NS).unwrap();
    assert_eq!(s.committed, 5);
    // Only seq 5 is open → indexed = 4.
    assert_eq!(s.indexed, 4);
    // seq 2 (partial) and seq 3 (rejected) are quarantined at/below 4; seq 4 is
    // held at/below 4 → PARTIAL.
    assert!(!s.complete);
    assert_eq!(s.quarantined, 2);
    assert_eq!(s.partial, 1);
    assert_eq!(s.rejected, 1);
    assert_eq!(s.corrupt, 0);
    assert_eq!(s.retry_exhausted, 0);
    assert_eq!(s.legacy, 0);
    assert_eq!(s.held, 1);
    assert_eq!(s.held_bytes, 16);
    assert_eq!(s.held_known_outcome, 0);
    assert_eq!(s.held_possibly_in_sink, 0);
    assert_eq!(s.held_attempt_unknown, 1);
    assert_eq!(s.possibly_in_sink, 0);
    assert_eq!(s.ambiguous, 0);
    assert_eq!(s.backlog_bytes, 16, "only seq 5 is open");
    assert!(s.oldest_unindexed_age_s.is_some());
    assert!(s.oldest_held_age_s.is_some());
    assert!(!s.faulted);

    // A fully-drained tenant (no open rows) indexes up to `committed`.
    assert_eq!(
        log.settle(a5.position, &a5.batch_id, Settlement::accepted())
            .unwrap(),
        Settled::Deleted
    );
    // Releasing is out of scope, so seq 4 stays held; open rows are gone.
    let s2 = log.tenant_status(1, NOW_NS).unwrap();
    assert_eq!(s2.indexed, 5);
    assert!(!s2.complete, "the retained held row keeps it PARTIAL");
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Monotonic indexed across sparse out-of-order settlement and reopen.
// ---------------------------------------------------------------------------

#[test]
fn indexed_monotonic_across_sparse_reopen() {
    let dir = common::temp_dir("status-sparse");
    let name = "m";
    let log = common::open(&dir, name);
    let rows: Vec<Appended> = (1..=5u8).map(|t| append(&log, 1, 1, t)).collect();

    // Out-of-order: delete seq 2 and 4 first; 1, 3, 5 stay open.
    for (pos, id) in [(1usize, rows[1].batch_id), (3, rows[3].batch_id)] {
        assert_eq!(
            log.settle(rows[pos].position, &id, Settlement::accepted())
                .unwrap(),
            Settled::Deleted
        );
    }
    let s = log.tenant_status(1, NOW_NS).unwrap();
    assert_eq!(s.committed, 5);
    assert_eq!(s.indexed, 0, "seq 1 is the lowest open row");
    assert!(s.complete, "nothing at/below 0 to break completeness");

    // Reopen: the durable snapshot must not move backwards.
    drop(log);
    let log = common::open(&dir, name);
    let s = log.tenant_status(1, NOW_NS).unwrap();
    assert_eq!(s.committed, 5);
    assert_eq!(s.indexed, 0);

    // Advance: delete seq 1 → lowest open is seq 3.
    assert_eq!(
        log.settle(rows[0].position, &rows[0].batch_id, Settlement::accepted())
            .unwrap(),
        Settled::Deleted
    );
    let s = log.tenant_status(1, NOW_NS).unwrap();
    assert_eq!(s.indexed, 2);

    drop(log);
    let log = common::open(&dir, name);
    assert_eq!(
        log.tenant_status(1, NOW_NS).unwrap().indexed,
        2,
        "monotonic after reopen"
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Held breakdown: never "unsent", three distinct buckets.
// ---------------------------------------------------------------------------

#[test]
fn held_breakdown_never_reports_unsent() {
    let dir = common::temp_dir("status-held");
    let log = common::open(&dir, "h");
    let r1 = append(&log, 1, 1, 1);
    let r2 = append(&log, 1, 1, 2);
    let r3 = append(&log, 1, 1, 3);

    // r1: lost reply → possibly_in_sink; r2: lost reply → ambiguous only.
    assert_eq!(
        log.mark_flags(r1.position, &r1.batch_id, FLAG_POSSIBLY_IN_SINK)
            .unwrap(),
        Settled::Recorded
    );
    assert_eq!(
        log.mark_flags(r2.position, &r2.batch_id, FLAG_AMBIGUOUS_ATTEMPT)
            .unwrap(),
        Settled::Recorded
    );
    // Revoke the credential (authority hold), then a late 2xx for r3 (known
    // outcome retained only by the hold).
    assert_eq!(log.hold_authority(1, 1).unwrap(), 3);
    assert_eq!(
        log.settle(r3.position, &r3.batch_id, Settlement::accepted())
            .unwrap(),
        Settled::Recorded
    );

    let s = log.tenant_status(1, NOW_NS).unwrap();
    assert_eq!(s.held, 3);
    assert_eq!(
        s.held_known_outcome, 1,
        "only r3 has a real sink disposition"
    );
    assert_eq!(
        s.held_possibly_in_sink, 1,
        "only r1 is flagged possibly_in_sink"
    );
    assert_eq!(
        s.held_attempt_unknown, 1,
        "only r2 has no disposition evidence"
    );
    assert_eq!(s.possibly_in_sink, 1);
    assert_eq!(s.ambiguous, 1);
    assert!(!s.complete, "held rows below indexed keep it PARTIAL");
    assert!(!s.faulted);
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Tenant isolation: another tenant's volume never moves this tenant's numbers.
// ---------------------------------------------------------------------------

#[test]
fn tenant_isolation_no_global_position() {
    let dir = common::temp_dir("status-iso");
    let log = common::open(&dir, "i");
    let a1 = append(&log, 1, 1, 1);
    let a2 = append(&log, 1, 1, 2);
    let _b = append(&log, 2, 1, 3);

    // Tenant 2 settling does not move tenant 1's indexed/committed.
    let s = log.tenant_status(1, NOW_NS).unwrap();
    assert_eq!(s.committed, 2);
    assert_eq!(s.indexed, 0);
    // Delete tenant 1's head only; tenant 2 is untouched.
    assert_eq!(
        log.settle(a1.position, &a1.batch_id, Settlement::accepted())
            .unwrap(),
        Settled::Deleted
    );
    let s = log.tenant_status(1, NOW_NS).unwrap();
    assert_eq!(s.committed, 2);
    assert_eq!(s.indexed, 1);
    // Tenant 2's status is independent of tenant 1's settle.
    let s2 = log.tenant_status(2, NOW_NS).unwrap();
    assert_eq!(s2.committed, 1);
    assert_eq!(s2.indexed, 0);
    // No global position anywhere in the snapshot (the struct has none; the
    // committed value is per-tenant only).
    assert_eq!(log.tenant_status(1, NOW_NS).unwrap().committed, 2);
    assert_eq!(a2.tenant_seq, 2, "tenant_seq is gap-free per tenant");
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Legacy rows: migrated v1 `state=1` rows are PARTIAL, held, never "unsent".
// ---------------------------------------------------------------------------

const V1_SCHEMA: &str = r#"
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE batches (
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
CREATE TABLE dispositions (
    pos INTEGER NOT NULL,
    ordinal INTEGER NOT NULL,
    reason INTEGER NOT NULL,
    at_ns INTEGER NOT NULL,
    PRIMARY KEY(pos, ordinal)
);
CREATE TABLE checkpoints (
    consumer TEXT NOT NULL,
    pos INTEGER NOT NULL,
    updated_ns INTEGER NOT NULL,
    PRIMARY KEY(consumer)
);
CREATE TABLE tenant_usage (
    tenant INTEGER PRIMARY KEY,
    bytes INTEGER NOT NULL DEFAULT 0,
    seq INTEGER NOT NULL DEFAULT 0
);
"#;

/// Build a genuine format-1 database: one `state=1` (legacy held) row and one
/// pending row, both for tenant 1 / credential 1. The default classifier treats
/// the legacy credential as revoked-or-missing, so the migrated row is
/// authority-held with an unknown hold time.
fn build_v1(path: &Path) {
    use sha2::Digest;
    use std::os::unix::fs::OpenOptionsExt;
    {
        let _f = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(path)
            .expect("create v1 db");
    }
    let conn = rusqlite::Connection::open(path).expect("open v1 db");
    conn.execute_batch("PRAGMA journal_mode=WAL;").expect("wal");
    conn.execute_batch(V1_SCHEMA).expect("v1 schema");
    conn.execute(
        "INSERT INTO meta(key, value) VALUES('format_version', '1')",
        [],
    )
    .expect("meta");
    for (i, (tenant, credential, state, tag)) in
        [(1u64, 1u64, 1i64, 1u8), (1, 1, 0, 2)].iter().enumerate()
    {
        let payload = vec![*tag; 16];
        let sha = sha2::Sha256::digest(&payload);
        let mut batch_id = [0u8; 16];
        batch_id[0..8].copy_from_slice(&((i as u64) + 1).to_be_bytes());
        conn.execute(
            "INSERT INTO batches(tenant, tenant_seq, batch_id, credential, policy_version, \
             ingested_ns, n, sha256, payload, state) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            rusqlite::params![
                *tenant as i64,
                (i + 1) as i64,
                batch_id.to_vec(),
                *credential as i64,
                1i64,
                1_600_000_000_000_000_000i64,
                1i64,
                sha.to_vec(),
                payload,
                state,
            ],
        )
        .expect("insert row");
    }
    conn.execute(
        "INSERT INTO tenant_usage(tenant, bytes, seq) VALUES (1, 32, 2)",
        [],
    )
    .expect("usage");
}

#[test]
fn legacy_rows_are_partial_held_and_never_unsent() {
    let dir = common::temp_dir("status-legacy");
    let path = common::db_path(&dir, "l");
    build_v1(&path);

    let log = SqliteLog::open(&path, &OpenOptions::default()).expect("migrate v1 → v3");
    let s = log.tenant_status(1, NOW_NS).unwrap();

    assert_eq!(s.committed, 2);
    // The pending row (seq 2) is the only open row → indexed = 1.
    assert_eq!(s.indexed, 1);
    assert!(!s.complete, "a legacy row at/below indexed is PARTIAL");
    assert_eq!(s.legacy, 1);
    assert_eq!(s.quarantined, 1);
    assert_eq!(s.held, 1, "revoked-or-missing legacy row is authority-held");
    assert!(s.held_since_unknown, "legacy hold time is not recorded");
    assert_eq!(
        s.held_known_outcome, 0,
        "legacy is an unknown cause, not a disposition"
    );
    assert_eq!(
        s.held_possibly_in_sink, 1,
        "legacy rows are flagged possibly_in_sink"
    );
    assert_eq!(s.held_attempt_unknown, 0);
    // The legacy row's ingest time is the age upper bound: 5s after NOW_NS base.
    assert_eq!(s.oldest_held_age_s, Some(5));
    assert_eq!(s.backlog_bytes, 16, "only the pending row is open");
    assert!(!s.faulted);
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// S6d: durable attempt counts and mode (D1-D9).
// ---------------------------------------------------------------------------

/// The attempt id these tests give the row at `position`.
fn attempt(position: i64) -> AttemptId {
    AttemptId {
        epoch: 7,
        counter: position as u64,
    }
}

/// Begin one intent per `(tenant, row)` in a single group.
fn begin(
    log: &SqliteLog,
    rows: &[(u64, &Appended)],
    max: usize,
) -> observer_ingest_log::Result<()> {
    let group: Vec<AttemptIntent> = rows
        .iter()
        .map(|(tenant, a)| AttemptIntent {
            attempt: attempt(a.position),
            position: a.position,
            batch_id: a.batch_id,
            tenant: *tenant,
        })
        .collect();
    log.begin_attempts(&group, max)
}

fn settle_attempt(log: &SqliteLog, a: &Appended) -> observer_ingest_log::Result<Settled> {
    log.settle(
        a.position,
        &a.batch_id,
        Settlement::accepted().with_attempt(attempt(a.position)),
    )
}

fn outstanding(log: &SqliteLog, tenant: u64) -> u64 {
    log.tenant_status(tenant, NOW_NS)
        .unwrap()
        .attempts_outstanding
}

/// D1: each tenant sees exactly its own intents.
#[test]
fn attempts_scoped_to_tenant() {
    let dir = common::temp_dir("status-att-scope");
    let log = common::open(&dir, "a");
    let a1 = append(&log, 1, 1, 1);
    let b1 = append(&log, 2, 1, 2);
    let a2 = append(&log, 1, 1, 3);
    let _c1 = append(&log, 3, 1, 4);
    begin(&log, &[(1, &a1), (2, &b1), (1, &a2)], 12).unwrap();
    assert_eq!(outstanding(&log, 1), 2);
    assert_eq!(outstanding(&log, 2), 1);
    assert_eq!(outstanding(&log, 3), 0);
    assert_eq!(outstanding(&log, 99), 0, "unknown tenant");
    common::cleanup(&dir);
}

/// D2: the mode is reported as stored, whatever intents exist.
#[test]
fn mode_absent_legacy_probe() {
    let dir = common::temp_dir("status-att-mode");
    let log = common::open(&dir, "m");
    let _a = append(&log, 1, 1, 1);
    let b = append(&log, 2, 1, 2);
    begin(&log, &[(2, &b)], 12).unwrap();
    for mode in [
        None,
        Some(AttemptMode::Legacy),
        Some(AttemptMode::Probe),
        None,
    ] {
        log.set_attempt_mode(mode).unwrap();
        for (tenant, n) in [(1, 0), (2, 1)] {
            let s = log.tenant_status(tenant, NOW_NS).unwrap();
            assert_eq!(s.attempt_mode, mode, "tenant {tenant}");
            assert_eq!(s.attempts_outstanding, n, "tenant {tenant} {mode:?}");
        }
    }
    common::cleanup(&dir);
}

/// D3: settle and end each release exactly one; a refused settle none.
#[test]
fn settle_and_end_release_count() {
    let dir = common::temp_dir("status-att-release");
    let log = common::open(&dir, "r");
    let a1 = append(&log, 1, 1, 1);
    let a2 = append(&log, 1, 1, 2);
    let a3 = append(&log, 1, 1, 3);
    begin(&log, &[(1, &a1), (1, &a2), (1, &a3)], 12).unwrap();
    assert_eq!(outstanding(&log, 1), 3);

    let err = log
        .settle(a1.position, &a1.batch_id, Settlement::accepted())
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Conflict);
    assert_eq!(outstanding(&log, 1), 3, "a refused settle releases nothing");

    assert_eq!(settle_attempt(&log, &a1).unwrap(), Settled::Deleted);
    assert_eq!(outstanding(&log, 1), 2);
    assert_eq!(log.end_attempts(&[attempt(a2.position)]).unwrap(), 1);
    let s = log.tenant_status(1, NOW_NS).unwrap();
    assert_eq!(s.attempts_outstanding, 1);
    assert_eq!(s.indexed, 1, "ending an attempt leaves its row open");
    common::cleanup(&dir);
}

/// D4: an intent on an authority-held row is still outstanding.
#[test]
fn held_intent_still_counted() {
    let dir = common::temp_dir("status-att-held");
    let log = common::open(&dir, "h");
    let a1 = append(&log, 1, 1, 1);
    let a2 = append(&log, 1, 2, 2);
    begin(&log, &[(1, &a1), (1, &a2)], 12).unwrap();
    assert_eq!(log.hold_authority(1, 1).unwrap(), 1);
    let s = log.tenant_status(1, NOW_NS).unwrap();
    assert_eq!(s.held, 1);
    assert_eq!(s.attempts_outstanding, 2);
    common::cleanup(&dir);
}

/// D5: a count above the current budget is reported in full, also after reopen.
#[test]
fn count_not_clamped() {
    let dir = common::temp_dir("status-att-large");
    let log = common::open(&dir, "l");
    let rows: Vec<Appended> = (1..=14u8).map(|t| append(&log, 1, 1, t)).collect();
    let group: Vec<(u64, &Appended)> = rows[..13].iter().map(|a| (1, a)).collect();
    begin(&log, &group, 20).unwrap();
    assert_eq!(outstanding(&log, 1), 13);

    drop(log);
    let log = common::open(&dir, "l");
    assert_eq!(outstanding(&log, 1), 13, "after reopen");
    let err = begin(&log, &[(1, &rows[13])], 3).unwrap_err();
    assert_eq!(err.kind, ErrorKind::AttemptBudget);
    assert_eq!(outstanding(&log, 1), 13, "after a lower budget refused");
    common::cleanup(&dir);
}

/// D6: an unreadable mode or count is an error, never zero or "no mode".
#[test]
fn errors_are_not_zero() {
    let dir = common::temp_dir("status-att-errors");
    let log = common::open(&dir, "e");
    let _a = append(&log, 1, 1, 1);
    let raw = rusqlite::Connection::open(common::db_path(&dir, "e")).unwrap();

    raw.execute(
        "INSERT INTO meta(key, value) VALUES('attempt_mode', 'bogus')",
        [],
    )
    .unwrap();
    let err = log.tenant_status(1, NOW_NS).unwrap_err();
    assert_eq!(err.kind, ErrorKind::Corrupt);

    raw.execute("DELETE FROM meta WHERE key = 'attempt_mode'", [])
        .unwrap();
    assert_eq!(outstanding(&log, 1), 0, "readable again");
    raw.execute("DROP TABLE attempts", []).unwrap();
    assert!(log.tenant_status(1, NOW_NS).is_err(), "missing table");
    common::cleanup(&dir);
}

/// D7: a settle and a mode change committed in the middle of one snapshot are
/// invisible to it, and fully visible to the next.
#[cfg(feature = "failpoints")]
#[test]
fn mid_snapshot_settle_is_consistent() {
    use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};
    use std::time::{Duration, Instant};

    let dir = common::temp_dir("status-att-snapshot");
    let opts = OpenOptions {
        failpoint: Some(
            FailpointConfig::at(Failpoint::StatusMidSnapshot, 1).with_barrier(dir.clone()),
        ),
        ..OpenOptions::default()
    };
    let log = std::sync::Arc::new(common::open_with(&dir, "s", &opts));
    let a1 = append(&log, 1, 1, 1);
    let a2 = append(&log, 1, 1, 2);
    begin(&log, &[(1, &a1), (1, &a2)], 12).unwrap();
    log.set_attempt_mode(Some(AttemptMode::Probe)).unwrap();

    let reader = {
        let log = log.clone();
        std::thread::spawn(move || log.tenant_status(1, NOW_NS))
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while !dir.join("status_mid_snapshot.reached").exists() {
        assert!(Instant::now() < deadline, "reader never paused");
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(settle_attempt(&log, &a1).unwrap(), Settled::Deleted);
    log.set_attempt_mode(None).unwrap();
    std::fs::write(dir.join("status_mid_snapshot.release"), b"").unwrap();

    let paused = reader.join().unwrap().unwrap();
    assert_eq!(
        (
            paused.indexed,
            paused.attempts_outstanding,
            paused.attempt_mode
        ),
        (0, 2, Some(AttemptMode::Probe)),
        "entirely before the settle"
    );
    let next = log.tenant_status(1, NOW_NS).unwrap();
    assert_eq!(
        (next.indexed, next.attempts_outstanding, next.attempt_mode),
        (1, 1, None),
        "entirely after the settle"
    );
    common::cleanup(&dir);
}

/// D8: while every row has an intent and rows settle in order, each snapshot
/// satisfies `indexed + attempts_outstanding == committed`.
///
/// A failure on either side ends the test with its own error: the writer stops
/// the reader through a drop guard, so also while unwinding, and a reader that
/// fails disconnects the channel the writer waits on.
#[test]
fn concurrent_settle_invariant() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc::{channel, RecvTimeoutError};
    use std::time::{Duration, Instant};

    /// Tells the reader to finish when dropped. `thread::scope` joins the
    /// reader even when the writer panics, so a plain store after the settle
    /// loop would be skipped and the join would never return.
    struct StopOnDrop<'a>(&'a AtomicBool);
    impl Drop for StopOnDrop<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    const ROWS: usize = 64;
    const HALF: u64 = ROWS as u64 / 2;
    let dir = common::temp_dir("status-att-concurrent");
    let log = common::open(&dir, "c");
    let rows: Vec<Appended> = (0..ROWS).map(|t| append(&log, 1, 1, t as u8)).collect();
    let group: Vec<(u64, &Appended)> = rows.iter().map(|a| (1, a)).collect();
    begin(&log, &group, ROWS).unwrap();

    let done = AtomicBool::new(false);
    let seen = std::thread::scope(|scope| {
        let stop = StopOnDrop(&done);
        let (observed, observations) = channel();
        let (log, done) = (&log, &done);
        let reader = scope.spawn(move || {
            let mut seen = std::collections::BTreeSet::new();
            loop {
                let last = done.load(Ordering::SeqCst);
                let s = log.tenant_status(1, NOW_NS).unwrap();
                assert_eq!(s.committed, ROWS as i64);
                assert_eq!(
                    s.indexed + s.attempts_outstanding as i64,
                    s.committed,
                    "mixed snapshot"
                );
                seen.insert(s.attempts_outstanding);
                // The writer may already have stopped listening.
                let _ = observed.send(s.attempts_outstanding);
                if last {
                    return seen;
                }
            }
        });
        'settle: for (i, a) in rows.iter().enumerate() {
            if i as u64 == HALF {
                // Hold the halfway state until the reader reports it, so an
                // intermediate value is always observed.
                let deadline = Instant::now() + Duration::from_secs(5);
                loop {
                    let left = deadline.saturating_duration_since(Instant::now());
                    match observations.recv_timeout(left) {
                        Ok(HALF) => break,
                        Ok(_) => {}
                        Err(RecvTimeoutError::Timeout) => panic!("halfway state never observed"),
                        // The reader failed: join it below for its error.
                        Err(RecvTimeoutError::Disconnected) => break 'settle,
                    }
                }
            }
            settle_attempt(log, a).unwrap();
        }
        drop(stop);
        reader
            .join()
            .unwrap_or_else(|e| std::panic::resume_unwind(e))
    });
    assert!(seen.contains(&HALF), "no intermediate read");
    assert!(seen.contains(&0), "final state read");
    common::cleanup(&dir);
}

/// D9: a rolled-back settle leaves the count unchanged and visibly faulted.
#[cfg(feature = "failpoints")]
#[test]
fn settle_fault_keeps_count() {
    use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};

    let dir = common::temp_dir("status-att-fault");
    // `begin_attempts` is progress commit 1; the settle is 2.
    let opts = OpenOptions {
        failpoint: Some(FailpointConfig::at(Failpoint::ProgressCommitError, 2)),
        ..OpenOptions::default()
    };
    let log = common::open_with(&dir, "f", &opts);
    let a1 = append(&log, 1, 1, 1);
    let a2 = append(&log, 1, 1, 2);
    begin(&log, &[(1, &a1), (1, &a2)], 12).unwrap();
    let err = settle_attempt(&log, &a1).unwrap_err();
    assert_eq!(err.kind, ErrorKind::CommitFailed);
    let s = log.tenant_status(1, NOW_NS).unwrap();
    assert_eq!((s.attempts_outstanding, s.faulted), (2, true));

    drop(log);
    let log = common::open(&dir, "f");
    let s = log.tenant_status(1, NOW_NS).unwrap();
    assert_eq!((s.attempts_outstanding, s.faulted), (2, false));
    common::cleanup(&dir);
}
