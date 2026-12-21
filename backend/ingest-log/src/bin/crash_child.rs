//! Test-only child process for the SIGKILL crash suite and the v1→v2
//! migration crash suite.
//!
//! Append mode records each acknowledged position to an external ledger and
//! blocks at a configured pause failpoint. Migrate mode builds a format-1
//! database, then reopens it so the v1→v2 migration runs and blocks at the
//! `migrate_before_commit` pause failpoint. Both are only built with the
//! `failpoints` feature.

use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};
use observer_ingest_log::{test_payload, Batch, IngestLog, OpenOptions, SqliteLog};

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

fn main() {
    let args = parse_args();
    match args.mode.as_str() {
        "migrate" => run_migrate(&args),
        _ => run_append(&args),
    }
}

fn clean(db: &Path, ledger: &Path) {
    let _ = std::fs::remove_file(db);
    let _ = std::fs::remove_file(format!("{}-wal", db.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db.display()));
    let _ = std::fs::remove_file(format!("{}.lock", db.display()));
    let _ = std::fs::remove_file(ledger);
    let _ = std::fs::remove_file(format!("{}.done", ledger.display()));
}

fn run_append(args: &Args) {
    let db = PathBuf::from(&args.db);
    let ledger = PathBuf::from(&args.ledger);
    let barrier = PathBuf::from(&args.barrier);
    clean(&db, &ledger);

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

/// Build a format-1 database with a deterministic mix of legacy `state=1` and
/// pending rows, then reopen it so the v1→v2 migration runs and blocks at the
/// `migrate_before_commit` failpoint.
fn run_migrate(args: &Args) {
    let db = PathBuf::from(&args.db);
    let barrier = PathBuf::from(&args.barrier);
    let _ = std::fs::remove_file(&db);
    let _ = std::fs::remove_file(format!("{}-wal", db.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db.display()));
    let _ = std::fs::remove_file(format!("{}.lock", db.display()));

    build_v1(&db, args.seed);

    // Default to the pre-commit kill window; `--failpoint migrate_after_commit`
    // selects the post-commit window.
    let point = if args.failpoint.is_empty() {
        Failpoint::MigrateBeforeCommit
    } else {
        Failpoint::from_name(&args.failpoint).expect("valid failpoint name")
    };
    let opts = OpenOptions {
        failpoint: Some(FailpointConfig::at(point, args.at).with_barrier(barrier)),
        ..OpenOptions::default()
    };
    let _log = SqliteLog::open(&db, &opts).expect("open db (migration)");

    // Reached here only if the failpoint never fired: the migration completed.
    let _ = std::fs::write(format!("{}.done", db.display()), b"done");
}

fn build_v1(db: &Path, seed: u64) {
    use sha2::Digest;
    use std::os::unix::fs::OpenOptionsExt;

    // Private 0o600 file first, so SqliteLog::open's ownership/mode checks pass.
    {
        let _f = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(db)
            .expect("create v1 db");
    }
    let conn = rusqlite::Connection::open(db).expect("open v1 db");
    conn.execute_batch("PRAGMA journal_mode=WAL;").expect("wal");
    conn.execute_batch(V1_SCHEMA).expect("v1 schema");
    conn.execute(
        "INSERT INTO meta(key, value) VALUES('format_version', '1')",
        [],
    )
    .expect("meta");

    let ingested_ns: i64 = 1_600_000_000_000_000_000;
    let n_rows: u64 = 6;
    let legacy_count: u64 = 1 + (seed % 4);
    let mut seq_by_tenant: HashMap<i64, i64> = HashMap::new();
    for i in 1..=n_rows {
        let tenant: i64 = if i % 2 == 0 { 2 } else { 1 };
        let seq = seq_by_tenant.entry(tenant).or_insert(0);
        *seq += 1;
        let tenant_seq = *seq;
        let credential: i64 = if i % 3 == 0 { 2 } else { 1 };
        let payload = test_payload(seed, i);
        let sha = sha2::Sha256::digest(&payload);
        let state: i64 = if i <= legacy_count { 1 } else { 0 };
        let mut batch_id = [0u8; 16];
        batch_id[0..8].copy_from_slice(&i.to_be_bytes());
        conn.execute(
            "INSERT INTO batches(tenant, tenant_seq, batch_id, credential, policy_version, \
             ingested_ns, n, sha256, payload, state) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            rusqlite::params![
                tenant,
                tenant_seq,
                batch_id.to_vec(),
                credential,
                1i64,
                ingested_ns,
                1i64,
                sha.to_vec(),
                payload,
                state
            ],
        )
        .expect("insert v1 row");
        conn.execute(
            "INSERT INTO tenant_usage(tenant, bytes, seq) VALUES (?1, ?2, ?3) \
             ON CONFLICT(tenant) DO UPDATE SET bytes = bytes + excluded.bytes, seq = excluded.seq",
            rusqlite::params![tenant, payload.len() as i64, tenant_seq],
        )
        .expect("v1 usage");
    }
}

struct Args {
    db: String,
    ledger: String,
    barrier: String,
    failpoint: String,
    at: u64,
    count: u64,
    seed: u64,
    mode: String,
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
        mode: "append".to_string(),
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
            "--mode" => args.mode = value,
            other => panic!("unknown arg: {other}"),
        }
    }
    assert!(!args.db.is_empty(), "--db required");
    assert!(!args.barrier.is_empty(), "--barrier required");
    if args.mode == "append" {
        assert!(!args.ledger.is_empty(), "--ledger required");
        assert!(!args.failpoint.is_empty(), "--failpoint required");
        assert!(args.count > 0, "count must be > 0");
        assert!(args.at >= 1, "at must be >= 1");
    }
    args
}
