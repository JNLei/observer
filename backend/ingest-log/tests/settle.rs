//! S1 regression tests: scoped settlement, authority holds, idempotency,
//! partial counts, and v2 integrity.
//!
//! These exercise only the `IngestLog` trait surface against `SqliteLog`.

mod common;

use observer_ingest_log::{
    Appended, Batch, BatchState, ErrorKind, IngestLog, OpenOptions, Outcome, Settled, Settlement,
    SqliteLog, FLAG_INVALID_PARTIAL, FLAG_REVOKED_AFTER_DISPATCH,
};

fn append(log: &SqliteLog, tenant: u64, credential: u64, tag: u8, n: u64) -> Appended {
    log.append(Batch {
        tenant,
        credential,
        policy_version: 1,
        n,
        payload: vec![tag; 16],
    })
    .unwrap()
}

// ---------------------------------------------------------------------------
// 1. Scoped settlement (out of order) + the prefix-retire negative control.
// ---------------------------------------------------------------------------

#[test]
fn settle_is_scoped_out_of_order() {
    let dir = common::temp_dir("settle-scoped");
    let log = common::open(&dir, "s");
    // tenants a=1, b=2, positions 1..5 = a,b,a,b,a.
    let appended: Vec<Appended> = (0..5u8)
        .map(|i| append(&log, if i % 2 == 0 { 1 } else { 2 }, 1, i + 1, 1))
        .collect();

    // Settle position 4 (tenant b) accepted first, then position 2 (tenant b).
    assert_eq!(
        log.settle(
            appended[3].position,
            &appended[3].batch_id,
            Settlement::accepted()
        )
        .unwrap(),
        Settled::Deleted
    );
    assert_eq!(
        log.settle(
            appended[1].position,
            &appended[1].batch_id,
            Settlement::accepted()
        )
        .unwrap(),
        Settled::Deleted
    );

    // Rows 1, 3 and 5 (tenant a) are byte-equal and still pending.
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 3, "only the two tenant-b rows may be gone");
    assert!(got.iter().all(|b| b.tenant == 1));
    assert!(got.iter().all(|b| b.outcome.is_none() && !b.auth_hold));
    let payloads: Vec<Vec<u8>> = got.iter().map(|b| b.payload.clone()).collect();
    assert_eq!(payloads, vec![vec![1; 16], vec![3; 16], vec![5; 16]]);
    common::cleanup(&dir);
}

/// Negative control: the same out-of-order shape settled via the test-only
/// prefix `retire` loses tenant a's undelivered rows 1 and 3. This is exactly
/// the silent-loss failure (F1) that scoped settlement exists to prevent.
#[test]
fn retire_prefix_drops_undelivered_rows() {
    let dir = common::temp_dir("settle-negctl");
    let log = common::open(&dir, "n");
    let appended: Vec<Appended> = (0..5u8)
        .map(|i| append(&log, if i % 2 == 0 { 1 } else { 2 }, 1, i + 1, 1))
        .collect();

    // Delete row 4 via settle, then prefix-retire everything <= 4.
    assert_eq!(
        log.settle(
            appended[3].position,
            &appended[3].batch_id,
            Settlement::accepted()
        )
        .unwrap(),
        Settled::Deleted
    );
    assert_eq!(log.retire(4).unwrap(), 3, "rows 1,2,3 retired");

    let got = log.read(0, usize::MAX).unwrap();
    // Rows 1 and 3 (tenant a) are missing; only row 5 survives.
    assert_eq!(
        got.len(),
        1,
        "rows 1 and 3 (tenant a) were silently dropped"
    );
    assert_eq!(got[0].position, appended[4].position);
    assert_eq!(got[0].payload, vec![5; 16]);
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// 2. Accepted + authority hold keeps the row and its bytes.
// ---------------------------------------------------------------------------

#[test]
fn settle_accepted_on_auth_hold_keeps_row() {
    let dir = common::temp_dir("settle-hold");
    let log = common::open(&dir, "s");
    let a = append(&log, 1, 1, 7, 1);

    assert_eq!(log.hold_authority(1, 1).unwrap(), 1);
    assert_eq!(
        log.settle(a.position, &a.batch_id, Settlement::accepted())
            .unwrap(),
        Settled::Recorded
    );
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 1, "accepted-but-held row is retained");
    assert_eq!(got[0].outcome, Some(Outcome::Accepted));
    assert!(got[0].auth_hold);
    assert_eq!(got[0].state, BatchState::Held);
    // A settle on a held row is the reply to an in-flight send that raced a
    // revoke: it must be marked revoked-after-dispatch (C17/N1).
    assert_ne!(got[0].flags & FLAG_REVOKED_AFTER_DISPATCH, 0);
    assert_eq!(
        log.tenant_stats(1).unwrap().bytes,
        16,
        "bytes not reclaimed"
    );

    // Without the hold, accepted deletes and reclaims.
    let dir2 = common::temp_dir("settle-hold2");
    let log2 = common::open(&dir2, "s2");
    let b = append(&log2, 1, 1, 8, 1);
    assert_eq!(
        log2.settle(b.position, &b.batch_id, Settlement::accepted())
            .unwrap(),
        Settled::Deleted
    );
    assert!(log2.read(0, usize::MAX).unwrap().is_empty());
    assert_eq!(log2.tenant_stats(1).unwrap().bytes, 0);
    common::cleanup(&dir);
    common::cleanup(&dir2);
}

// ---------------------------------------------------------------------------
// 3. Terminal settle is scoped to one (position, batch_id) row (F2 regression).
// ---------------------------------------------------------------------------

#[test]
fn terminal_settle_does_not_touch_same_credential_rows() {
    let dir = common::temp_dir("settle-terminal");
    let log = common::open(&dir, "s");
    let appended: Vec<Appended> = (0..4u8).map(|i| append(&log, 1, 1, i + 1, 1)).collect();

    assert_eq!(
        log.settle(
            appended[2].position,
            &appended[2].batch_id,
            Settlement::rejected(400)
        )
        .unwrap(),
        Settled::Recorded
    );

    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 4);
    for (i, b) in got.iter().enumerate() {
        if i == 2 {
            assert_eq!(b.outcome, Some(Outcome::Rejected));
            assert_eq!(b.http_status, Some(400));
        } else {
            assert!(b.outcome.is_none(), "row {i} must stay unsettled");
            assert!(!b.auth_hold, "row {i} must stay unheld");
            assert_eq!(b.state, BatchState::Pending);
        }
    }
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// 4. Authority hold is independent of outcome.
// ---------------------------------------------------------------------------

#[test]
fn hold_authority_is_independent_of_outcome() {
    let dir = common::temp_dir("settle-auth");
    let log = common::open(&dir, "s");
    let a = append(&log, 1, 1, 1, 2);

    assert_eq!(
        log.settle(a.position, &a.batch_id, Settlement::partial(1))
            .unwrap(),
        Settled::Recorded
    );
    assert_eq!(log.hold_authority(1, 1).unwrap(), 1);

    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got[0].outcome, Some(Outcome::Partial));
    assert_eq!(
        got[0].rejected_count,
        Some(1),
        "count must survive the hold"
    );
    assert!(
        got[0].auth_hold,
        "authority hold must be set alongside the outcome"
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// 5. Idempotency and absence.
// ---------------------------------------------------------------------------

#[test]
fn settle_idempotent_and_absent() {
    let dir = common::temp_dir("settle-idem");
    let log = common::open(&dir, "s");
    let a = append(&log, 1, 1, 1, 1);

    assert_eq!(
        log.settle(a.position, &a.batch_id, Settlement::rejected(400))
            .unwrap(),
        Settled::Recorded
    );
    // Repeating the same settle is a no-op.
    assert_eq!(
        log.settle(a.position, &a.batch_id, Settlement::rejected(400))
            .unwrap(),
        Settled::AlreadySettled
    );
    // A conflicting settlement never changes or deletes the row.
    assert_eq!(
        log.settle(a.position, &a.batch_id, Settlement::accepted())
            .unwrap(),
        Settled::AlreadySettled
    );
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].outcome, Some(Outcome::Rejected));

    // A deleted position is Absent.
    let b = append(&log, 1, 1, 2, 1);
    assert_eq!(
        log.settle(b.position, &b.batch_id, Settlement::accepted())
            .unwrap(),
        Settled::Deleted
    );
    assert_eq!(
        log.settle(b.position, &b.batch_id, Settlement::accepted())
            .unwrap(),
        Settled::Absent
    );

    // Right position, wrong batch_id: Absent, and nothing changes.
    let c = append(&log, 1, 1, 3, 1);
    let wrong_id = [0xEEu8; 16];
    assert_eq!(
        log.settle(c.position, &wrong_id, Settlement::accepted())
            .unwrap(),
        Settled::Absent
    );
    let got = log.read(0, usize::MAX).unwrap();
    let row = got.iter().find(|x| x.position == c.position).unwrap();
    assert!(row.outcome.is_none(), "wrong identity must change nothing");
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// 6. Partial counts are stored raw, never expanded into invented dispositions.
// ---------------------------------------------------------------------------

#[test]
fn partial_without_count_is_not_invented() {
    let dir = common::temp_dir("settle-partial");
    let log = common::open(&dir, "s");
    let a = append(&log, 1, 1, 1, 2);
    assert_eq!(
        log.settle(a.position, &a.batch_id, Settlement::partial(1))
            .unwrap(),
        Settled::Recorded
    );

    // No per-record disposition rows: the sink never named the failed records.
    let conn = log.read_connection().unwrap();
    let dispositions: i64 = conn
        .query_row("SELECT COUNT(*) FROM dispositions", [], |r| r.get(0))
        .unwrap();
    assert_eq!(dispositions, 0, "failed IDs must never be invented");

    // A count greater than n is stored raw and flagged invalid_partial.
    let b = append(&log, 1, 1, 2, 2);
    assert_eq!(
        log.settle(b.position, &b.batch_id, Settlement::partial(5))
            .unwrap(),
        Settled::Recorded
    );
    let got = log.read(0, usize::MAX).unwrap();
    let row = got.iter().find(|x| x.position == b.position).unwrap();
    assert_eq!(row.rejected_count, Some(5), "count stored raw");
    assert_ne!(
        row.flags & FLAG_INVALID_PARTIAL,
        0,
        "must flag invalid_partial"
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// 11. v2 integrity: impossible or unknown settlement states are refused.
// ---------------------------------------------------------------------------

fn corrupt_and_reopen(dir_name: &str, name: &str, sql: &str) -> ErrorKind {
    let dir = common::temp_dir(dir_name);
    let path = common::db_path(&dir, name);
    {
        let log = common::open(&dir, name);
        append(&log, 1, 1, 1, 1);
        drop(log);
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(sql).unwrap();
    }
    let kind = SqliteLog::open(&path, &OpenOptions::default())
        .unwrap_err()
        .kind;
    common::cleanup(&dir);
    kind
}

#[test]
fn verify_integrity_v2() {
    // `accepted` with no authority hold still present: must have been deleted.
    assert_eq!(
        corrupt_and_reopen(
            "vi-accepted",
            "a",
            "UPDATE batches SET outcome = 1, auth_hold = 0;",
        ),
        ErrorKind::Corrupt
    );
    // An unknown outcome code is refused, never served.
    assert_eq!(
        corrupt_and_reopen("vi-outcome", "b", "UPDATE batches SET outcome = 99;"),
        ErrorKind::Corrupt
    );
    // A legacy `state=1` hold without a legacy_unresolved outcome is refused.
    assert_eq!(
        corrupt_and_reopen("vi-legacy", "c", "UPDATE batches SET state = 1;"),
        ErrorKind::Corrupt
    );
}

// ---------------------------------------------------------------------------
// read_open (S4 seam, exercised here to keep the new trait method honest).
// ---------------------------------------------------------------------------

#[test]
fn read_open_returns_only_open_batches_for_tenant() {
    let dir = common::temp_dir("read-open");
    let log = common::open(&dir, "r");
    let _a1 = append(&log, 1, 1, 1, 1);
    let a2 = append(&log, 1, 1, 2, 1);
    let b1 = append(&log, 2, 1, 3, 1);

    // Settle a2 as a quarantine; then hold the credential: the authority hold
    // covers both the still-unsettled a1 and the already-settled a2 (C17).
    assert_eq!(
        log.settle(a2.position, &a2.batch_id, Settlement::rejected(400))
            .unwrap(),
        Settled::Recorded
    );
    assert_eq!(log.hold_authority(1, 1).unwrap(), 2);

    // Tenant 1 has no open batches (a1 held, a2 settled).
    assert!(log.read_open(1, 0, 10, usize::MAX).unwrap().is_empty());
    // Tenant 2 has its one open batch.
    let open = log.read_open(2, 0, 10, usize::MAX).unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].position, b1.position);
    // after_seq bounds.
    assert!(log
        .read_open(2, b1.tenant_seq, 10, usize::MAX)
        .unwrap()
        .is_empty());
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// 12. S1 regression: a terminal quarantine followed by later same-tenant
// deliveries must reopen cleanly and keep appending (B1 review finding).
// ---------------------------------------------------------------------------

/// A terminal outcome on the first batch, then accepted (delivered+deleted)
/// batches later, must reopen cleanly and keep appending. Regression for the
/// B1 review finding: a settled row with `outcome != NULL` used to be counted
/// as `Pending` (its derived state), so the deletion of later sequence numbers
/// produced a false `tenant ... gap` on the next open.
#[test]
fn terminal_settle_then_later_deliver_reopens_and_appends() {
    let dir = common::temp_dir("settle-reopen");
    let path = common::db_path(&dir, "s");
    let (q1, q2) = {
        let log = common::open(&dir, "s");
        // Tenant 1: partial quarantine first, then accepted deliveries.
        // Tenant 2: rejected quarantine first, then accepted deliveries.
        let t1: Vec<Appended> = (0..3u8).map(|i| append(&log, 1, 1, i + 1, 1)).collect();
        let t2: Vec<Appended> = (0..2u8).map(|i| append(&log, 2, 2, i + 1, 1)).collect();

        assert_eq!(
            log.settle(t1[0].position, &t1[0].batch_id, Settlement::partial(1))
                .unwrap(),
            Settled::Recorded
        );
        assert_eq!(
            log.settle(t2[0].position, &t2[0].batch_id, Settlement::rejected(400))
                .unwrap(),
            Settled::Recorded
        );
        // Later successful same-tenant deliveries delete those rows.
        assert_eq!(
            log.settle(t1[1].position, &t1[1].batch_id, Settlement::accepted())
                .unwrap(),
            Settled::Deleted
        );
        assert_eq!(
            log.settle(t1[2].position, &t1[2].batch_id, Settlement::accepted())
                .unwrap(),
            Settled::Deleted
        );
        assert_eq!(
            log.settle(t2[1].position, &t2[1].batch_id, Settlement::accepted())
                .unwrap(),
            Settled::Deleted
        );
        (t1[0].position, t2[0].position)
    };

    // Reopen after the deliveries: the quarantined rows must not make the
    // pending-continuity check report a false gap.
    let log = SqliteLog::open(&path, &OpenOptions::default())
        .expect("reopen after terminal-then-deliver");
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 2, "only the two quarantined rows remain");
    let partial = got.iter().find(|b| b.position == q1).unwrap();
    assert_eq!(partial.outcome, Some(Outcome::Partial));
    assert_eq!(partial.rejected_count, Some(1));
    assert!(!partial.auth_hold, "quarantine is not an authority hold");
    let rejected = got.iter().find(|b| b.position == q2).unwrap();
    assert_eq!(rejected.outcome, Some(Outcome::Rejected));
    assert_eq!(rejected.http_status, Some(400));
    assert!(!rejected.auth_hold, "quarantine is not an authority hold");

    // Append above the high-water mark and settle it; a second reopen is clean.
    let a = append(&log, 1, 1, 9, 1);
    assert_eq!(
        log.settle(a.position, &a.batch_id, Settlement::accepted())
            .unwrap(),
        Settled::Deleted
    );
    drop(log);

    let log2 = SqliteLog::open(&path, &OpenOptions::default()).expect("reopen after append");
    let got2 = log2.read(0, usize::MAX).unwrap();
    assert_eq!(
        got2.len(),
        2,
        "quarantined rows preserved, appended row deleted"
    );
    common::cleanup(&dir);
}
