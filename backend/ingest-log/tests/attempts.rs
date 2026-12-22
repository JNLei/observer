//! S6a attempt-intent tests (format 4): one intent per batch, open-row
//! requirement, the durable budget, settle-deletes-intent atomicity, the
//! release-only `end_attempts`, reopen stability, the no-downgrade rule, and
//! the sink registry binding.

mod common;

use observer_ingest_log::{
    AttemptId, AttemptIntent, AttemptMode, ErrorKind, IngestLog, OpenOptions, RegistryBinding,
    Settled, Settlement, SqliteLog, StoredAttempt, FLAG_AMBIGUOUS_ATTEMPT,
};

fn intent(
    position: i64,
    batch_id: [u8; 16],
    tenant: u64,
    epoch: u64,
    counter: u64,
) -> AttemptIntent {
    AttemptIntent {
        attempt: AttemptId { epoch, counter },
        position,
        batch_id,
        tenant,
    }
}

// ---------------------------------------------------------------------------
// T1: one intent per batch (structural `pos PRIMARY KEY`), all-or-nothing.
// ---------------------------------------------------------------------------

#[test]
fn one_intent_per_batch() {
    let dir = common::temp_dir("attempts-t1");
    let log = common::open(&dir, "t1");
    let a1 = log.append(common::batch(1, vec![1u8; 16])).unwrap();
    let a2 = log.append(common::batch(1, vec![2u8; 16])).unwrap();
    let a3 = log.append(common::batch(1, vec![3u8; 16])).unwrap();

    // First group: two distinct intents on two distinct open rows.
    log.begin_attempts(
        &[
            intent(a1.position, a1.batch_id, 1, 1, 1),
            intent(a2.position, a2.batch_id, 1, 1, 2),
        ],
        12,
    )
    .unwrap();
    let original = log.attempts().unwrap();
    assert_eq!(original.len(), 2);

    // Refused group: a valid intent for a fresh row (a3, unused attempt id)
    // FIRST, then a conflicting duplicate of an already-intended position (a1).
    // The first INSERT would succeed in isolation, so a partial-write bug would
    // leave it behind; the group must instead roll back atomically.
    let err = log
        .begin_attempts(
            &[
                intent(a3.position, a3.batch_id, 1, 2, 1),
                intent(a1.position, a1.batch_id, 1, 2, 2),
            ],
            12,
        )
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Conflict);

    // Exact original set unchanged; nothing from the refused group written.
    let got = log.attempts().unwrap();
    assert_eq!(got, original, "all-or-nothing: exact set unchanged");
    assert!(
        !got.iter().any(|s| s.position == a3.position),
        "the fresh intent must be absent"
    );
    assert!(
        !got.iter().any(|s| s.attempt.epoch == 2),
        "the refused group's intents must not be written"
    );
    drop(log);

    // The refusal is durable: reopen shows the same exact set, and the fresh
    // intent is still absent.
    let log2 = common::open(&dir, "t1");
    assert_eq!(
        log2.attempts().unwrap(),
        original,
        "exact set unchanged across reopen"
    );
    assert!(
        !log2
            .attempts()
            .unwrap()
            .iter()
            .any(|s| s.position == a3.position),
        "fresh intent still absent after reopen"
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// T2: an intent requires an open row: settled, held, deleted, wrong batch_id
// and wrong tenant are each a Conflict.
// ---------------------------------------------------------------------------

#[test]
fn intent_requires_open_row() {
    let dir = common::temp_dir("attempts-t2");
    let log = common::open(&dir, "t2");

    // Settled (retained quarantine).
    let a = log.append(common::batch(1, vec![1u8; 16])).unwrap();
    log.settle(a.position, &a.batch_id, Settlement::rejected(400))
        .unwrap();
    let err = log
        .begin_attempts(&[intent(a.position, a.batch_id, 1, 1, 1)], 12)
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Conflict, "settled row");

    // Held (unsettled but authority-held).
    let b = log.append(common::batch(2, vec![2u8; 16])).unwrap();
    log.hold_authority(2, 1).unwrap();
    let err = log
        .begin_attempts(&[intent(b.position, b.batch_id, 2, 2, 1)], 12)
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Conflict, "held row");

    // Deleted (accepted then deleted).
    let c = log.append(common::batch(3, vec![3u8; 16])).unwrap();
    assert_eq!(
        log.settle(c.position, &c.batch_id, Settlement::accepted())
            .unwrap(),
        Settled::Deleted
    );
    let err = log
        .begin_attempts(&[intent(c.position, c.batch_id, 3, 3, 1)], 12)
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Conflict, "deleted row");

    // Wrong batch_id on an open row.
    let d = log.append(common::batch(4, vec![4u8; 16])).unwrap();
    let mut wrong_id = d.batch_id;
    wrong_id[0] ^= 0xFF;
    let err = log
        .begin_attempts(&[intent(d.position, wrong_id, 4, 4, 1)], 12)
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Conflict, "wrong batch_id");

    // Wrong tenant on an open row.
    let err = log
        .begin_attempts(&[intent(d.position, d.batch_id, 5, 5, 1)], 12)
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Conflict, "wrong tenant");

    // Nothing was ever written: the log has no intents.
    assert!(log.attempts().unwrap().is_empty());
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// T3: the outstanding bound is enforced durably and survives reopen.
// ---------------------------------------------------------------------------

#[test]
fn budget_enforced_durably() {
    let dir = common::temp_dir("attempts-t3");
    let log = common::open(&dir, "t3");

    let mut appended = Vec::new();
    for i in 0..13 {
        appended.push(log.append(common::batch(1, vec![i as u8; 16])).unwrap());
    }

    // 12 intents at max 12.
    let intents: Vec<AttemptIntent> = (0..12)
        .map(|i| {
            intent(
                appended[i].position,
                appended[i].batch_id,
                1,
                1,
                i as u64 + 1,
            )
        })
        .collect();
    log.begin_attempts(&intents, 12).unwrap();
    assert_eq!(log.attempts().unwrap().len(), 12);

    // The 13th intent is refused, non-faulting, count unchanged.
    let err = log
        .begin_attempts(
            &[intent(
                appended[12].position,
                appended[12].batch_id,
                1,
                1,
                13,
            )],
            12,
        )
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::AttemptBudget);
    assert!(!log.stats().faulted, "budget refusal must not fault");
    assert_eq!(log.attempts().unwrap().len(), 12, "count unchanged");
    drop(log);

    // Reopen with a smaller bound: the 12 durable intents are retained and
    // every new intent is still refused.
    let log2 = common::open(&dir, "t3");
    assert_eq!(
        log2.attempts().unwrap().len(),
        12,
        "intents retained across reopen"
    );
    let err = log2
        .begin_attempts(
            &[intent(
                appended[12].position,
                appended[12].batch_id,
                1,
                2,
                1,
            )],
            4,
        )
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::AttemptBudget);
    assert_eq!(log2.attempts().unwrap().len(), 12);
    assert!(!log2.stats().faulted);
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// T4: settle deletes the intent atomically for accepted, rejected and
// accepted-on-held.
// ---------------------------------------------------------------------------

#[test]
fn settle_deletes_intent_atomically() {
    let dir = common::temp_dir("attempts-t4");
    let log = common::open(&dir, "t4");

    // Accepted: row deleted and intent gone.
    let a = log.append(common::batch(1, vec![1u8; 16])).unwrap();
    log.begin_attempts(&[intent(a.position, a.batch_id, 1, 1, 1)], 12)
        .unwrap();
    assert_eq!(
        log.settle(
            a.position,
            &a.batch_id,
            Settlement::accepted().with_attempt(AttemptId {
                epoch: 1,
                counter: 1
            })
        )
        .unwrap(),
        Settled::Deleted
    );
    assert!(
        log.attempts().unwrap().is_empty(),
        "intent gone on accepted"
    );
    assert!(log.read(0, usize::MAX).unwrap().is_empty(), "row deleted");

    // Rejected: row retained (quarantine), intent gone.
    let b = log.append(common::batch(2, vec![2u8; 16])).unwrap();
    log.begin_attempts(&[intent(b.position, b.batch_id, 2, 2, 1)], 12)
        .unwrap();
    assert_eq!(
        log.settle(
            b.position,
            &b.batch_id,
            Settlement::rejected(400).with_attempt(AttemptId {
                epoch: 2,
                counter: 1
            })
        )
        .unwrap(),
        Settled::Recorded
    );
    assert!(
        log.attempts().unwrap().is_empty(),
        "intent gone on rejected"
    );

    // Accepted on a held row: row retained (held), intent gone.
    let c = log.append(common::batch(3, vec![3u8; 16])).unwrap();
    log.begin_attempts(&[intent(c.position, c.batch_id, 3, 3, 1)], 12)
        .unwrap();
    log.hold_authority(3, 1).unwrap();
    assert_eq!(
        log.settle(
            c.position,
            &c.batch_id,
            Settlement::accepted().with_attempt(AttemptId {
                epoch: 3,
                counter: 1
            })
        )
        .unwrap(),
        Settled::Recorded
    );
    assert!(
        log.attempts().unwrap().is_empty(),
        "intent gone on held-accepted"
    );
    let rows = log.read(0, usize::MAX).unwrap();
    assert_eq!(
        rows.iter().filter(|r| r.position == c.position).count(),
        1,
        "held accepted row retained"
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// T5: a settle naming the wrong attempt conflicts and changes nothing.
// ---------------------------------------------------------------------------

#[test]
fn settle_with_wrong_attempt_conflicts() {
    let dir = common::temp_dir("attempts-t5");
    let log = common::open(&dir, "t5");
    let a = log.append(common::batch(1, vec![1u8; 16])).unwrap();
    log.begin_attempts(&[intent(a.position, a.batch_id, 1, 1, 1)], 12)
        .unwrap();

    let err = log
        .settle(
            a.position,
            &a.batch_id,
            Settlement::accepted().with_attempt(AttemptId {
                epoch: 1,
                counter: 99,
            }),
        )
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Conflict);

    // Nothing changed: intent, row, and quota all intact.
    let got = log.attempts().unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(
        got[0].attempt,
        AttemptId {
            epoch: 1,
            counter: 1
        }
    );
    let rows = log.read(0, usize::MAX).unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].outcome.is_none());
    assert_eq!(log.tenant_stats(1).unwrap().retired, 0, "quota unchanged");
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// T6: end_attempts only releases; the row stays open, flags survive, and a new
// intent with a new id is admitted.
// ---------------------------------------------------------------------------

#[test]
fn end_attempts_only_releases() {
    let dir = common::temp_dir("attempts-t6");
    let log = common::open(&dir, "t6");
    let a = log.append(common::batch(1, vec![1u8; 16])).unwrap();
    log.mark_flags(a.position, &a.batch_id, FLAG_AMBIGUOUS_ATTEMPT)
        .unwrap();
    log.begin_attempts(&[intent(a.position, a.batch_id, 1, 1, 1)], 12)
        .unwrap();

    let n = log
        .end_attempts(&[AttemptId {
            epoch: 1,
            counter: 1,
        }])
        .unwrap();
    assert_eq!(n, 1);
    assert!(log.attempts().unwrap().is_empty());

    let rows = log.read(0, usize::MAX).unwrap();
    assert_eq!(rows.len(), 1, "row stays open");
    assert!(rows[0].outcome.is_none());
    assert_eq!(
        rows[0].flags & FLAG_AMBIGUOUS_ATTEMPT,
        FLAG_AMBIGUOUS_ATTEMPT,
        "flags are never cleared by end_attempts"
    );

    // A stale end never removes a newer intent: end the old id again, then a
    // fresh intent with a new id is still there.
    assert_eq!(
        log.end_attempts(&[AttemptId {
            epoch: 1,
            counter: 1
        }])
        .unwrap(),
        0,
        "stale end deletes nothing"
    );
    log.begin_attempts(&[intent(a.position, a.batch_id, 1, 2, 1)], 12)
        .unwrap();
    assert_eq!(log.attempts().unwrap().len(), 1);
    assert_eq!(
        log.attempts().unwrap()[0].attempt,
        AttemptId {
            epoch: 2,
            counter: 1
        }
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// T7: intents survive reopen byte-exact, without duplicates, across the full
// u64 range (epoch/counter round-trip).
// ---------------------------------------------------------------------------

#[test]
fn intents_survive_reopen_and_repeat() {
    let dir = common::temp_dir("attempts-t7");
    // Extreme u64 values: 0, i64::MAX+1, u64::MAX-1, u64::MAX.
    let ids = [
        AttemptId {
            epoch: 0,
            counter: 0,
        },
        AttemptId {
            epoch: i64::MAX as u64 + 1,
            counter: i64::MAX as u64 + 1,
        },
        AttemptId {
            epoch: u64::MAX - 1,
            counter: u64::MAX - 1,
        },
        AttemptId {
            epoch: u64::MAX,
            counter: u64::MAX,
        },
    ];
    {
        let log = common::open(&dir, "t7");
        let mut intents = Vec::new();
        for (i, id) in ids.iter().enumerate() {
            let a = log
                .append(common::batch(1 + i as u64, vec![i as u8; 16]))
                .unwrap();
            intents.push(intent(
                a.position,
                a.batch_id,
                1 + i as u64,
                id.epoch,
                id.counter,
            ));
        }
        log.begin_attempts(&intents, 12).unwrap();
    }

    let snapshot: Vec<StoredAttempt> = {
        let log = common::open(&dir, "t7");
        log.attempts().unwrap()
    };
    assert_eq!(snapshot.len(), 4);
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(snapshot[i].attempt, *id, "full u64 round-trip at {i}");
    }

    // Three more reopens: byte-equal, no duplicates.
    for _ in 0..3 {
        let log = common::open(&dir, "t7");
        let got = log.attempts().unwrap();
        assert_eq!(got, snapshot, "byte-equal across reopen");
        assert_eq!(got.len(), 4, "no duplicates");
        drop(log);
    }
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// T9: a v4 file relabeled with the v3 constant is a downgrade and refused.
// ---------------------------------------------------------------------------

#[test]
fn downgrade_refused_v4() {
    let dir = common::temp_dir("attempts-t9");
    let path = common::db_path(&dir, "d");
    {
        let log = common::open(&dir, "d");
        log.append(common::batch(1, vec![1u8; 16])).unwrap();
        drop(log);
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute(
            "UPDATE meta SET value = '3' WHERE key = 'format_version'",
            [],
        )
        .unwrap();
    }
    let err = SqliteLog::open(&path, &OpenOptions::default()).unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidStartup);
    assert!(
        err.message.contains("unsupported format_version"),
        "downgrade must be refused, got: {}",
        err.message
    );
    assert!(
        err.message.contains("downgrade"),
        "the refusal must name the downgrade, got: {}",
        err.message
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// T11: the sink registry binding is durable and rejects a mismatch or corrupt
// stored id.
// ---------------------------------------------------------------------------

#[test]
fn registry_binding() {
    let dir = common::temp_dir("attempts-t11");
    let id1 = [0xAAu8; 16];
    let id2 = [0xBBu8; 16];
    {
        let log = common::open(&dir, "r");
        assert_eq!(
            log.bind_attempt_registry(id1).unwrap(),
            RegistryBinding::Bound
        );
        assert_eq!(
            log.bind_attempt_registry(id1).unwrap(),
            RegistryBinding::Matches
        );
        assert_eq!(
            log.bind_attempt_registry(id2).unwrap(),
            RegistryBinding::Mismatch
        );
        // A mismatch changes nothing: id1 is still bound.
        assert_eq!(
            log.bind_attempt_registry(id1).unwrap(),
            RegistryBinding::Matches
        );
    }

    // The binding persists across reopen.
    let log = common::open(&dir, "r");
    assert_eq!(
        log.bind_attempt_registry(id1).unwrap(),
        RegistryBinding::Matches
    );
    assert_eq!(
        log.bind_attempt_registry(id2).unwrap(),
        RegistryBinding::Mismatch
    );
    drop(log);

    // A corrupt stored value is a Mismatch, never silently trusted.
    {
        let conn = rusqlite::Connection::open(common::db_path(&dir, "r")).unwrap();
        conn.execute("UPDATE meta SET value = 'zz' WHERE key = 'registry_id'", [])
            .unwrap();
    }
    let log = common::open(&dir, "r");
    assert_eq!(
        log.bind_attempt_registry(id1).unwrap(),
        RegistryBinding::Mismatch
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// S6c: attempt_mode / set_attempt_mode / attempt_registry round-trip, clear,
// and the unknown-value Corrupt rule.
// ---------------------------------------------------------------------------

#[test]
fn attempt_mode_and_registry_round_trip() {
    let dir = common::temp_dir("attempts-s6c-mode");
    let id = [0x5Cu8; 16];
    {
        let log = common::open(&dir, "m");
        // Absent by default (the pre-S6c legacy default).
        assert_eq!(log.attempt_mode().unwrap(), None);
        assert_eq!(log.attempt_registry().unwrap(), None);
        log.bind_attempt_registry(id).unwrap();
        assert_eq!(log.attempt_registry().unwrap(), Some(id));
        log.set_attempt_mode(Some(AttemptMode::Probe)).unwrap();
        assert_eq!(log.attempt_mode().unwrap(), Some(AttemptMode::Probe));
    }
    // Both persist across reopen.
    let log = common::open(&dir, "m");
    assert_eq!(log.attempt_mode().unwrap(), Some(AttemptMode::Probe));
    assert_eq!(log.attempt_registry().unwrap(), Some(id));
    // Clearing returns to the legacy default.
    log.set_attempt_mode(None).unwrap();
    assert_eq!(log.attempt_mode().unwrap(), None);
    drop(log);

    // An explicit Legacy record round-trips.
    {
        let log = common::open(&dir, "m");
        log.set_attempt_mode(Some(AttemptMode::Legacy)).unwrap();
        assert_eq!(log.attempt_mode().unwrap(), Some(AttemptMode::Legacy));
    }
    // An unknown stored value is Corrupt.
    {
        let conn = rusqlite::Connection::open(common::db_path(&dir, "m")).unwrap();
        conn.execute(
            "UPDATE meta SET value = 'bogus' WHERE key = 'attempt_mode'",
            [],
        )
        .unwrap();
    }
    let log = common::open(&dir, "m");
    assert_eq!(log.attempt_mode().unwrap_err().kind, ErrorKind::Corrupt);
    common::cleanup(&dir);
}
