//! Injected commit/sync fault tests (require the `failpoints` feature).

#![cfg(feature = "failpoints")]

mod common;

use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};
use observer_ingest_log::{
    test_payload, Appended, AttemptId, AttemptIntent, ErrorKind, IngestLog, OpenOptions, Result,
    Settled, Settlement, SqliteLog,
};

fn concurrent_appends(log: &Arc<SqliteLog>, n: usize, seed: u64) -> Vec<Result<Appended>> {
    let barrier = Arc::new(Barrier::new(n));
    let handles: Vec<_> = (0..n)
        .map(|i| {
            let log = log.clone();
            let barrier = barrier.clone();
            thread::spawn(move || {
                barrier.wait();
                log.append(common::batch(1, test_payload(seed, i as u64)))
            })
        })
        .collect();
    handles.into_iter().map(|h| h.join().unwrap()).collect()
}

#[test]
fn commit_error_faults_partition_until_reopen() {
    let dir = common::temp_dir("fault-commit");
    let path = common::db_path(&dir, "c");
    let opts = OpenOptions {
        group_max_requests: 1,
        group_linger: Duration::ZERO,
        failpoint: Some(FailpointConfig::at(Failpoint::CommitError, 3)),
        ..OpenOptions::default()
    };
    let log = SqliteLog::open(&path, &opts).unwrap();

    log.append(common::batch(1, test_payload(1, 1))).unwrap();
    log.append(common::batch(1, test_payload(1, 2))).unwrap();

    // Append 3: injected commit failure; no waiter may get success.
    let err = log
        .append(common::batch(1, test_payload(1, 3)))
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::CommitFailed);
    assert!(log.stats().faulted, "partition must fault on commit error");

    // Further appends are refused until reopen.
    let err = log
        .append(common::batch(1, test_payload(1, 4)))
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Faulted);

    // Reads still see the committed batches 1 and 2, not the rolled-back 3.
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].payload, test_payload(1, 1));
    assert_eq!(got[1].payload, test_payload(1, 2));
    assert!(!got.iter().any(|b| b.payload == test_payload(1, 3)));

    drop(log);

    // Reopen: usable again; positions never go backwards; failed batch absent.
    let log2 = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    assert!(!log2.stats().faulted);
    let a = log2.append(common::batch(1, test_payload(1, 10))).unwrap();
    assert!(a.position >= 3, "position went backwards: {}", a.position);
    let got2 = log2.read(0, usize::MAX).unwrap();
    assert_eq!(got2.len(), 3);
    assert!(
        !got2.iter().any(|b| b.payload == test_payload(1, 3)),
        "failed batch committed"
    );
    common::cleanup(&dir);
}

#[test]
fn sync_error_withholds_success_and_batch_is_durable() {
    let dir = common::temp_dir("fault-sync");
    let path = common::db_path(&dir, "s");
    let opts = OpenOptions {
        group_max_requests: 1,
        group_linger: Duration::ZERO,
        failpoint: Some(FailpointConfig::at(Failpoint::SyncError, 3)),
        ..OpenOptions::default()
    };
    let log = SqliteLog::open(&path, &opts).unwrap();

    log.append(common::batch(1, test_payload(2, 1))).unwrap();
    log.append(common::batch(1, test_payload(2, 2))).unwrap();

    // Append 3: committed, then sync failure — success withheld, partition faults.
    let err = log
        .append(common::batch(1, test_payload(2, 3)))
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::SyncFailed);
    assert!(log.stats().faulted);

    // The batch is durable despite the withheld ACK.
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 3);
    assert_eq!(
        got[2].payload,
        test_payload(2, 3),
        "durable-but-unacknowledged"
    );

    let err = log
        .append(common::batch(1, test_payload(2, 4)))
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Faulted);

    drop(log);

    // Reopen resolves the ambiguous commit: batch 3 is present and complete.
    let log2 = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    let got2 = log2.read(0, usize::MAX).unwrap();
    assert_eq!(got2.len(), 3);
    assert_eq!(got2[2].payload, test_payload(2, 3));
    assert!(!log2.stats().faulted);
    let a = log2.append(common::batch(1, test_payload(2, 10))).unwrap();
    assert!(a.position > 3);
    common::cleanup(&dir);
}

#[test]
fn multiwaiter_commit_error_no_success() {
    // One injected commit failure must fault the partition and give every
    // waiter in the group an error — never a success.
    let dir = common::temp_dir("mw-commit");
    let opts = OpenOptions {
        group_linger: Duration::from_millis(300),
        failpoint: Some(FailpointConfig::at(Failpoint::CommitError, 1)),
        ..OpenOptions::default()
    };
    let log = Arc::new(common::open_with(&dir, "m", &opts));
    let results = concurrent_appends(&log, 16, 20);
    assert_eq!(
        results.iter().filter(|r| r.is_ok()).count(),
        0,
        "no waiter may succeed on a commit fault"
    );
    assert!(results.iter().all(|r| r
        .as_ref()
        .err()
        .map(|e| e.kind == ErrorKind::CommitFailed)
        .unwrap_or(false)));
    assert!(log.stats().faulted, "partition must fault");
    assert_eq!(log.stats().batches, 0, "nothing may commit");
    common::cleanup(&dir);
}

#[test]
fn progress_commit_error_faults_partition() {
    // A progress COMMIT failure is ambiguous: it must fault the partition
    // exactly like the append path, and further progress must be refused until
    // reopen.
    let dir = common::temp_dir("progress-commit");
    let path = common::db_path(&dir, "p");
    let opts = OpenOptions {
        failpoint: Some(FailpointConfig::at(Failpoint::ProgressCommitError, 1)),
        ..OpenOptions::default()
    };
    let log = SqliteLog::open(&path, &opts).unwrap();
    log.append(common::batch(1, test_payload(1, 1))).unwrap();

    let err = log.checkpoint("consumer-1", 1).unwrap_err();
    assert_eq!(
        err.kind,
        ErrorKind::CommitFailed,
        "progress COMMIT must fault"
    );
    assert!(
        log.stats().faulted,
        "progress commit error must latch the partition"
    );

    // Further progress is refused while faulted.
    let err = log.retire(1).unwrap_err();
    assert_eq!(err.kind, ErrorKind::Faulted);

    // The committed append is still readable; the failed checkpoint is absent.
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 1);

    drop(log);
    let log2 = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    assert!(!log2.stats().faulted, "reopen clears the latch");
    log2.checkpoint("consumer-1", 1).unwrap();
    common::cleanup(&dir);
}

#[test]
fn multiwaiter_sync_error_durable_but_unacknowledged() {
    // One injected post-commit sync failure withholds success from every
    // waiter, but the whole group is durable and survives reopen.
    let dir = common::temp_dir("mw-sync");
    let path = common::db_path(&dir, "m");
    let opts = OpenOptions {
        group_linger: Duration::from_millis(300),
        failpoint: Some(FailpointConfig::at(Failpoint::SyncError, 1)),
        ..OpenOptions::default()
    };
    let log = Arc::new(SqliteLog::open(&path, &opts).unwrap());
    let results = concurrent_appends(&log, 16, 21);
    assert_eq!(
        results.iter().filter(|r| r.is_ok()).count(),
        0,
        "success withheld on a sync fault"
    );
    assert!(results.iter().all(|r| r
        .as_ref()
        .err()
        .map(|e| e.kind == ErrorKind::SyncFailed)
        .unwrap_or(false)));
    assert!(log.stats().faulted);
    // All 16 are durable despite the withheld ACK.
    assert_eq!(log.read(0, usize::MAX).unwrap().len(), 16);
    drop(log);
    let log2 = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    assert_eq!(
        log2.read(0, usize::MAX).unwrap().len(),
        16,
        "group survives reopen"
    );
    common::cleanup(&dir);
}

#[test]
fn settle_reject_once_is_non_faulting_and_stays_live() {
    // S2: a settle refusal is a non-faulting `Full` (not a fault). The first N
    // settles are refused, the row is never deleted, the partition stays live,
    // and the (N+1)-th settle succeeds and deletes the accepted row.
    let dir = common::temp_dir("settle-reject");
    let path = common::db_path(&dir, "s");
    let opts = OpenOptions {
        failpoint: Some(FailpointConfig::first_n(Failpoint::SettleRejectOnce, 3)),
        ..OpenOptions::default()
    };
    let log = SqliteLog::open(&path, &opts).unwrap();
    let a = log.append(common::batch(1, test_payload(1, 1))).unwrap();

    for _ in 0..3 {
        let err = log
            .settle(a.position, &a.batch_id, Settlement::accepted())
            .unwrap_err();
        assert_eq!(
            err.kind,
            ErrorKind::Full,
            "a settle refusal must be the non-faulting Full kind"
        );
        assert!(
            !log.stats().faulted,
            "a settle refusal must never fault the partition"
        );
        assert_eq!(
            log.read(0, usize::MAX).unwrap().len(),
            1,
            "the refused row must remain unsettled"
        );
    }

    // The (N+1)-th settle succeeds and deletes the accepted row.
    let settled = log
        .settle(a.position, &a.batch_id, Settlement::accepted())
        .unwrap();
    assert_eq!(settled, Settled::Deleted);
    assert!(!log.stats().faulted);
    assert!(
        log.read(0, usize::MAX).unwrap().is_empty(),
        "the accepted row is deleted once settled"
    );

    drop(log);
    let log2 = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    assert!(!log2.stats().faulted, "reopen stays healthy");
    common::cleanup(&dir);
}

#[test]
fn settle_commit_fault_rolls_back_counter() {
    // A9: a progress COMMIT fault on an accepted settle must roll back both the
    // delete and the `retired` counter increment, fault the partition, and
    // recover atomically on reopen.
    let dir = common::temp_dir("settle-fault");
    let path = common::db_path(&dir, "s");
    let opts = OpenOptions {
        failpoint: Some(FailpointConfig::at(Failpoint::ProgressCommitError, 1)),
        ..OpenOptions::default()
    };
    let log = SqliteLog::open(&path, &opts).unwrap();
    let a = log.append(common::batch(1, test_payload(1, 1))).unwrap();
    assert_eq!(log.tenant_stats(1).unwrap().retired, 0);

    let err = log
        .settle(a.position, &a.batch_id, Settlement::accepted())
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::CommitFailed);
    assert!(
        log.stats().faulted,
        "progress commit fault must latch the partition"
    );

    drop(log);
    let log2 = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    assert!(!log2.stats().faulted, "reopen clears the latch");
    let got = log2.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 1, "row must survive the rolled-back settle");
    assert_eq!(
        log2.tenant_stats(1).unwrap().retired,
        0,
        "counter must roll back with the delete"
    );
    assert_eq!(
        log2.tenant_stats(1).unwrap().bytes,
        test_payload(1, 1).len() as u64,
        "bytes must roll back with the delete"
    );

    // A single settle then deletes the row and gives retired + 1.
    assert_eq!(
        log2.settle(a.position, &a.batch_id, Settlement::accepted())
            .unwrap(),
        Settled::Deleted
    );
    assert_eq!(log2.tenant_stats(1).unwrap().retired, 1);
    assert_eq!(log2.tenant_stats(1).unwrap().bytes, 0);
    common::cleanup(&dir);
}

#[test]
fn settle_with_attempt_commit_fault_rolls_back_intent() {
    // A progress COMMIT fault on a settle-with-attempt must roll back both the
    // delete and the intent, fault the partition, and recover atomically on
    // reopen (T4 F6 rules).
    let dir = common::temp_dir("settle-attempt-fault");
    let path = common::db_path(&dir, "s");
    // `begin_attempts` is a progress command, so it is occurrence 1 of the
    // failpoint; the settle is occurrence 2. Fire on the settle so the intent
    // is durably present before the fault.
    let opts = OpenOptions {
        failpoint: Some(FailpointConfig::at(Failpoint::ProgressCommitError, 2)),
        ..OpenOptions::default()
    };
    let log = SqliteLog::open(&path, &opts).unwrap();
    let a = log.append(common::batch(1, test_payload(1, 1))).unwrap();
    log.begin_attempts(
        &[AttemptIntent {
            attempt: AttemptId {
                epoch: 1,
                counter: 1,
            },
            position: a.position,
            batch_id: a.batch_id,
            tenant: 1,
        }],
        12,
    )
    .unwrap();
    assert_eq!(log.attempts().unwrap().len(), 1);

    let err = log
        .settle(
            a.position,
            &a.batch_id,
            Settlement::accepted().with_attempt(AttemptId {
                epoch: 1,
                counter: 1,
            }),
        )
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::CommitFailed);
    assert!(log.stats().faulted, "progress commit fault must latch");

    drop(log);
    let log2 = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    assert!(!log2.stats().faulted, "reopen clears the latch");
    assert_eq!(log2.read(0, usize::MAX).unwrap().len(), 1, "row survives");
    let got = log2.attempts().unwrap();
    assert_eq!(got.len(), 1, "intent survives the rolled-back settle");
    assert_eq!(
        got[0].attempt,
        AttemptId {
            epoch: 1,
            counter: 1
        }
    );
    assert_eq!(
        log2.tenant_stats(1).unwrap().retired,
        0,
        "counter rolled back"
    );

    // A settle without an attempt on a row with a surviving intent is now a
    // Conflict (missing credential on an active row), proving the intent really
    // stayed durable.
    let err = log2
        .settle(a.position, &a.batch_id, Settlement::accepted())
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Conflict);
    common::cleanup(&dir);
}
