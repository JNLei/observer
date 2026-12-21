//! S5 durable status snapshot tests (C15): positions, completeness reasons,
//! held breakdown (never "unsent"), tenant isolation, and legacy rows — all
//! through the `IngestLog` trait surface against `SqliteLog`.

mod common;

use std::path::Path;

use observer_ingest_log::{
    Appended, Batch, IngestLog, OpenOptions, Settled, Settlement, SqliteLog,
    FLAG_AMBIGUOUS_ATTEMPT, FLAG_POSSIBLY_IN_SINK,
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
