//! Injected commit/sync fault tests (require the `failpoints` feature).

#![cfg(feature = "failpoints")]

mod common;

use std::time::Duration;

use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};
use observer_ingest_log::{test_payload, ErrorKind, IngestLog, OpenOptions, SqliteLog};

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
