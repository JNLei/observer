//! Test-only child process for the SIGKILL crash suite.
//!
//! Appends deterministic batches, recording each acknowledged position to an
//! external ledger, and blocks at a configured pause failpoint so the parent
//! can SIGKILL it at a known point. Only built with the `failpoints` feature.

use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};
use observer_ingest_log::{test_payload, Batch, IngestLog, OpenOptions, SqliteLog};

fn main() {
    let args = parse_args();

    let db = PathBuf::from(&args.db);
    let ledger = PathBuf::from(&args.ledger);
    let barrier = PathBuf::from(&args.barrier);

    // Clean any prior artifacts for a fresh, deterministic run.
    let _ = std::fs::remove_file(&db);
    let _ = std::fs::remove_file(format!("{}-wal", db.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db.display()));
    let _ = std::fs::remove_file(format!("{}.lock", db.display()));
    let _ = std::fs::remove_file(&ledger);
    let _ = std::fs::remove_file(format!("{}.done", ledger.display()));

    let point = Failpoint::from_name(&args.failpoint).expect("valid failpoint name");
    // One batch per group commit, checkpoint every commit so DuringCheckpoint
    // fires, and no lingering so append==group.
    let opts = OpenOptions {
        group_max_requests: 1,
        group_linger: Duration::ZERO,
        wal_checkpoint_bytes: 0,
        failpoint: Some(FailpointConfig::at(point, args.at).with_barrier(barrier)),
        ..OpenOptions::default()
    };

    let log = SqliteLog::open(&db, &opts).expect("open db");

    let mut ledger_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&ledger)
        .expect("open ledger");

    for i in 1..=args.count {
        let batch = Batch {
            tenant: 1,
            credential: 1,
            policy_version: 1,
            n: 1,
            payload: test_payload(args.seed, i),
        };
        match log.append(batch) {
            Ok(appended) => {
                writeln!(ledger_file, "{i}\t{}", appended.position).expect("write ledger");
                ledger_file.sync_all().expect("fsync ledger");
            }
            Err(e) => {
                // The parent drives only pause failpoints; an error here is a
                // test bug. Surface it and exit nonzero.
                eprintln!("append {i} failed: {e}");
                std::process::exit(2);
            }
        }
    }

    // Reached here only if the failpoint never fired.
    let _ = std::fs::write(format!("{}.done", ledger.display()), b"done");
}

struct Args {
    db: String,
    ledger: String,
    barrier: String,
    failpoint: String,
    at: u64,
    count: u64,
    seed: u64,
}

fn parse_args() -> Args {
    let mut args = Args {
        db: String::new(),
        ledger: String::new(),
        barrier: String::new(),
        failpoint: String::new(),
        at: 1,
        count: 1,
        seed: 0,
    };
    let mut it = std::env::args().skip(1);
    while let Some(key) = it.next() {
        let value = it.next().expect("arg value");
        match key.as_str() {
            "--db" => args.db = value,
            "--ledger" => args.ledger = value,
            "--barrier" => args.barrier = value,
            "--failpoint" => args.failpoint = value,
            "--at" => args.at = value.parse().expect("at"),
            "--count" => args.count = value.parse().expect("count"),
            "--seed" => args.seed = value.parse().expect("seed"),
            other => panic!("unknown arg: {other}"),
        }
    }
    assert!(!args.db.is_empty(), "--db required");
    assert!(!args.ledger.is_empty(), "--ledger required");
    assert!(!args.barrier.is_empty(), "--barrier required");
    assert!(!args.failpoint.is_empty(), "--failpoint required");
    assert!(args.count > 0, "count must be > 0");
    assert!(args.at >= 1, "at must be >= 1");
    args
}
