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
use std::time::{Duration, Instant};

use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};
use observer_ingest_log::{
    test_payload, AttemptId, AttemptIntent, Batch, IngestLog, OpenOptions, Settled, Settlement,
    SqliteLog,
};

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

/// Format-2 schema (the S1–S3 on-disk shape): `batches` carries the disposition
/// columns but `tenant_usage` has no `retired` counter. Used to build a genuine
/// v2 file that the v2→v3 migration then backfills.
const V2_SCHEMA: &str = r#"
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
    auth_hold INTEGER NOT NULL DEFAULT 0,
    auth_hold_ns INTEGER,
    outcome INTEGER,
    outcome_ns INTEGER,
    http_status INTEGER,
    rejected_count INTEGER,
    delivery_flags INTEGER NOT NULL DEFAULT 0,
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
        "migrate_v3" => run_migrate_v3(&args),
        "migrate_v4" => run_migrate_v4(&args),
        "settle_sparse" => run_settle_sparse(&args),
        "attempts" => run_attempts(&args),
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
    let _ = std::fs::remove_file(format!("{}.pre", ledger.display()));
    let _ = std::fs::remove_file(format!("{}.post", ledger.display()));
    let _ = std::fs::remove_file(format!("{}.go", ledger.display()));
    let _ = std::fs::remove_file(format!("{}.go2", ledger.display()));
}

/// Busy-wait for a go file (a handshake the parent controls). Bounded so a bug
/// surfaces as a panic rather than a hung child; the parent kills before the
/// bound in every trial.
fn wait_for(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !path.exists() {
        assert!(
            Instant::now() < deadline,
            "timeout waiting for {}",
            path.display()
        );
        std::thread::sleep(Duration::from_millis(2));
    }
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

/// Build a genuine format-2 database with the S1–S3 shape: a rejected
/// quarantine, an accepted-deleted gap, a held row, a pending suffix, a
/// multi-tenant mix, and a legacy-unresolved row. The strict v2 check accepts
/// this shape (pending rows are a suffix per tenant), and the v2→v3 backfill
/// computes `retired = seq - retained` per tenant.
/// Insert one v2 batch row with a valid digest and a unique `batch_id`
/// derived from `idx`. Payload is [`test_payload`] (deterministic, 64–320
/// bytes); `tenant_usage.bytes` is recomputed exactly afterwards.
fn insert_v2_row(
    conn: &rusqlite::Connection,
    seed: u64,
    idx: u64,
    tenant: i64,
    tenant_seq: i64,
    auth_hold: i64,
    outcome: Option<i64>,
) {
    use sha2::Digest;

    let payload = test_payload(seed, idx);
    let sha = sha2::Sha256::digest(&payload);
    let mut batch_id = [0u8; 16];
    batch_id[0..8].copy_from_slice(&idx.to_be_bytes());
    conn.execute(
        "INSERT INTO batches(tenant, tenant_seq, batch_id, credential, policy_version, \
         ingested_ns, n, sha256, payload, state, auth_hold, outcome) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 0, ?10, ?11)",
        rusqlite::params![
            tenant,
            tenant_seq,
            batch_id.to_vec(),
            1i64,
            1i64,
            1_600_000_000_000_000_000i64,
            1i64,
            sha.to_vec(),
            payload,
            auth_hold,
            outcome,
        ],
    )
    .expect("insert v2 row");
}

/// Build a genuine format-2 database with the S1–S3 shape: a rejected
/// quarantine, an accepted-deleted gap, a held row, a pending suffix, a
/// multi-tenant mix, and a legacy-unresolved row, plus `extra_rows` extra
/// pending rows (used to widen the timed-SIGKILL migration window). The strict
/// v2 check accepts this shape, and the v2→v3 backfill computes
/// `retired = seq - retained` per tenant.
fn build_v2(db: &Path, seed: u64, extra_rows: u64) {
    use std::os::unix::fs::OpenOptionsExt;

    {
        let _f = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(db)
            .expect("create v2 db");
    }
    let conn = rusqlite::Connection::open(db).expect("open v2 db");
    conn.execute_batch("PRAGMA journal_mode=WAL;").expect("wal");
    conn.execute_batch(V2_SCHEMA).expect("v2 schema");
    // One transaction so a large fixture (timed trials) builds quickly: every
    // row and the tenant_usage rows commit together in a single fsync.
    conn.execute_batch("BEGIN IMMEDIATE;").expect("begin");
    conn.execute(
        "INSERT INTO meta(key, value) VALUES('format_version', '2')",
        [],
    )
    .expect("meta");

    // Shape is fixed and always strict-valid. Each entry is `(tenant, present,
    // outcome, auth_hold)`; `present = false` means "accepted then deleted"
    // (its sequence is assigned but no row remains), and `outcome = None` is a
    // plain pending row. Tenant 1: seq1 rejected, seq2 deleted (absent), seq3
    // held, seq4/5 pending. Tenant 2: seq1..3 pending. Tenant 3: seq1
    // legacy-unresolved, seq2 pending.
    let base: &[(i64, bool, Option<i64>, i64)] = &[
        (1, true, Some(3), 0),
        (1, false, None, 0),
        (1, true, None, 1),
        (1, true, None, 0),
        (1, true, None, 0),
        (2, true, None, 0),
        (2, true, None, 0),
        (2, true, None, 0),
        (3, true, Some(6), 1),
        (3, true, None, 0),
    ];

    let mut seq_by_tenant: HashMap<i64, i64> = HashMap::new();
    let mut idx: u64 = 1;
    for &(tenant, present, outcome, auth_hold) in base {
        let s = seq_by_tenant.entry(tenant).or_insert(0);
        *s += 1;
        let tenant_seq = *s;
        if present {
            insert_v2_row(&conn, seed, idx, tenant, tenant_seq, auth_hold, outcome);
        }
        idx += 1;
    }
    for k in 0..extra_rows {
        let tenant: i64 = 1 + (k % 3) as i64;
        let s = seq_by_tenant.entry(tenant).or_insert(0);
        *s += 1;
        let tenant_seq = *s;
        insert_v2_row(&conn, seed, idx, tenant, tenant_seq, 0, None);
        idx += 1;
    }

    // tenant_usage.bytes must equal retained payload bytes only; recompute from
    // the batches table so it stays exact regardless of payload sizes.
    let mut stmt = conn
        .prepare("SELECT tenant, length(payload) FROM batches")
        .expect("prepare");
    let mut rows = stmt.query([]).expect("query");
    let mut bytes_by_tenant: HashMap<i64, i64> = HashMap::new();
    while let Some(row) = rows.next().expect("row") {
        let t: i64 = row.get(0).expect("tenant");
        let n: i64 = row.get(1).expect("bytes");
        *bytes_by_tenant.entry(t).or_insert(0) += n;
    }
    drop(rows);
    drop(stmt);
    for tenant in seq_by_tenant.keys() {
        let bytes = bytes_by_tenant.get(tenant).copied().unwrap_or(0);
        conn.execute(
            "INSERT INTO tenant_usage(tenant, bytes, seq) VALUES (?1, ?2, ?3)",
            rusqlite::params![tenant, bytes, seq_by_tenant[tenant]],
        )
        .expect("v2 usage");
    }
    conn.execute_batch("COMMIT;").expect("commit");
}

/// Build a format-2 database, then reopen it so the v2→v3 migration runs and
/// blocks at the `migrate_v3_before_commit` (default) or
/// `migrate_v3_after_commit` pause failpoint.
fn run_migrate_v3(args: &Args) {
    let db = PathBuf::from(&args.db);
    let barrier = PathBuf::from(&args.barrier);
    let _ = std::fs::remove_file(&db);
    let _ = std::fs::remove_file(format!("{}-wal", db.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db.display()));
    let _ = std::fs::remove_file(format!("{}.lock", db.display()));
    let _ = std::fs::remove_file(format!("{}.built", db.display()));

    build_v2(&db, args.seed, args.rows);

    // `built` marks the v2 file complete and fsynced, so a timed SIGKILL after
    // it lands during the migration, never during a partial build.
    let _ = std::fs::write(format!("{}.built", db.display()), b"built");

    // `--failpoint none` disables the pause (timed-SIGKILL trials). An empty
    // name defaults to the before-commit window; any other name selects that
    // window.
    let opts = if args.failpoint == "none" {
        OpenOptions::default()
    } else {
        let point = if args.failpoint.is_empty() {
            Failpoint::MigrateV3BeforeCommit
        } else {
            Failpoint::from_name(&args.failpoint).expect("valid failpoint name")
        };
        OpenOptions {
            failpoint: Some(FailpointConfig::at(point, args.at).with_barrier(barrier)),
            ..OpenOptions::default()
        }
    };
    let _log = SqliteLog::open(&db, &opts).expect("open db (v3 migration)");

    // Reached only if no failpoint fired (or none was configured): the
    // migration completed.
    let _ = std::fs::write(format!("{}.done", db.display()), b"done");
}

/// Build a genuine format-3 database with the S1–S4a shape (the v2 shape plus a
/// backfilled `retired` counter per tenant). The strict v3 conservation check
/// accepts this shape, and the v3→v4 migration adds the empty `attempts` table.
fn build_v3(db: &Path, seed: u64, extra_rows: u64) {
    // Reuse the v2 builder for the batches rows, then add the retired column
    // and stamp format 3 in a separate pass.
    build_v2(db, seed, extra_rows);
    let conn = rusqlite::Connection::open(db).expect("open v2 db for v3 stamp");
    conn.execute_batch("ALTER TABLE tenant_usage ADD COLUMN retired INTEGER NOT NULL DEFAULT 0;")
        .expect("add retired");
    conn.execute(
        "UPDATE tenant_usage SET retired = seq - (SELECT COUNT(*) FROM batches \
         WHERE batches.tenant = tenant_usage.tenant)",
        [],
    )
    .expect("backfill retired");
    conn.execute(
        "UPDATE meta SET value = '3' WHERE key = 'format_version'",
        [],
    )
    .expect("stamp v3");
}

/// Build a format-3 database, then reopen it so the v3→v4 migration runs and
/// blocks at the `migrate_v4_before_commit` (default) or
/// `migrate_v4_after_commit` pause failpoint.
fn run_migrate_v4(args: &Args) {
    let db = PathBuf::from(&args.db);
    let barrier = PathBuf::from(&args.barrier);
    let _ = std::fs::remove_file(&db);
    let _ = std::fs::remove_file(format!("{}-wal", db.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db.display()));
    let _ = std::fs::remove_file(format!("{}.lock", db.display()));
    let _ = std::fs::remove_file(format!("{}.built", db.display()));

    build_v3(&db, args.seed, args.rows);

    // `built` marks the v3 file complete and fsynced, so a timed SIGKILL after
    // it lands during the migration, never during a partial build.
    let _ = std::fs::write(format!("{}.built", db.display()), b"built");

    // `--failpoint none` disables the pause (timed-SIGKILL trials). An empty
    // name defaults to the before-commit window; any other name selects that
    // window.
    let opts = if args.failpoint == "none" {
        OpenOptions::default()
    } else {
        let point = if args.failpoint.is_empty() {
            Failpoint::MigrateV4BeforeCommit
        } else {
            Failpoint::from_name(&args.failpoint).expect("valid failpoint name")
        };
        OpenOptions {
            failpoint: Some(FailpointConfig::at(point, args.at).with_barrier(barrier)),
            ..OpenOptions::default()
        }
    };
    let _log = SqliteLog::open(&db, &opts).expect("open db (v4 migration)");

    // Reached only if no failpoint fired (or none was configured): the
    // migration completed.
    let _ = std::fs::write(format!("{}.done", db.display()), b"done");
}

/// Append across three tenants, pre-hold a subset, then settle accepted,
/// rejected and held-accepted rows out of order until killed. Each settle is
/// logged as an *attempt* before the call and a *receipt* after the ACK, so the
/// parent can reconcile the crash boundary exactly (the one in-flight attempt
/// may land either way).
fn run_settle_sparse(args: &Args) {
    use std::collections::HashSet;

    let db = PathBuf::from(&args.db);
    let ledger = PathBuf::from(&args.ledger);
    let sync_pos = args.sync_pos;
    clean(&db, &ledger);

    let opts = OpenOptions {
        group_max_requests: 1,
        group_linger: Duration::ZERO,
        ..OpenOptions::default()
    };
    let log = SqliteLog::open(&db, &opts).expect("open db");

    let mut ledger_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&ledger)
        .expect("open ledger");

    // One preformatted record per `write_all` + fsync, so a SIGKILL can only
    // tear the trailing record, never an interior line.
    fn write_ledger(file: &mut std::fs::File, record: &str) {
        file.write_all(record.as_bytes()).expect("write ledger");
        file.sync_all().expect("fsync ledger");
    }

    const N: u64 = 30;
    let mut appended = Vec::with_capacity(N as usize);
    for i in 1..=N {
        let tenant = (i - 1) % 3 + 1;
        let credential = i; // unique per row, so hold_authority targets one row
        let batch = Batch {
            tenant,
            credential,
            policy_version: 1,
            n: 1,
            payload: test_payload(args.seed, i),
        };
        let a = log.append(batch).expect("append");
        write_ledger(
            &mut ledger_file,
            &format!("A {} {} {}\n", a.position, tenant, a.tenant_seq),
        );
        appended.push(a);
    }

    // Pre-hold a deterministic subset (rows with position % 7 == 0).
    let mut held = HashSet::new();
    for a in &appended {
        if a.position % 7 == 0 {
            let tenant = ((a.position - 1) % 3 + 1) as u64;
            let n = log.hold_authority(tenant, a.position as u64).expect("hold");
            assert_eq!(n, 1, "unique credential must hold exactly one row");
            write_ledger(&mut ledger_file, &format!("H {} {}\n", tenant, a.position));
            held.insert(a.position);
        }
    }

    // Signal readiness; the parent drives the sync handshake below.
    let _ = std::fs::write(format!("{}.started", ledger.display()), b"started");

    let pre = PathBuf::from(format!("{}.pre", ledger.display()));
    let post = PathBuf::from(format!("{}.post", ledger.display()));
    let go = PathBuf::from(format!("{}.go", ledger.display()));
    let go2 = PathBuf::from(format!("{}.go2", ledger.display()));

    // Deterministic pseudo-random settle order (rotate by seed).
    let mut order: Vec<i64> = (1..=N as i64).collect();
    let rot = (args.seed % N) as usize;
    order.rotate_left(rot);

    for pos in order {
        let intent = if held.contains(&pos) {
            'h'
        } else if pos % 3 == 0 {
            'r'
        } else {
            'a'
        };
        let a = appended.iter().find(|a| a.position == pos).unwrap();
        // Attempt record before the settle (one write_all).
        write_ledger(&mut ledger_file, &format!("T {} {}\n", pos, intent));

        // At the sync position, expose two deterministic kill windows: `.pre`
        // before the settle (uncommitted) and `.post` after its COMMIT but
        // before the receipt (committed). Each is gated on a go file the parent
        // creates, so the one attempted-not-yet-receipted row is deterministically
        // in one state or the other — no timing luck.
        if pos == sync_pos {
            std::fs::write(&pre, b"pre").expect("write pre");
            wait_for(&go);
        }

        let result = match intent {
            'a' => match log
                .settle(pos, &a.batch_id, Settlement::accepted())
                .expect("settle accepted")
            {
                Settled::Deleted => "deleted",
                Settled::Recorded => "recorded",
                other => panic!("unexpected settle result {other:?}"),
            },
            'r' => match log
                .settle(pos, &a.batch_id, Settlement::rejected(400))
                .expect("settle rejected")
            {
                Settled::Recorded => "recorded",
                other => panic!("unexpected settle result {other:?}"),
            },
            'h' => match log
                .settle(pos, &a.batch_id, Settlement::accepted())
                .expect("settle held-accepted")
            {
                Settled::Recorded => "recorded",
                other => panic!("unexpected settle result {other:?}"),
            },
            _ => unreachable!(),
        };

        if pos == sync_pos {
            std::fs::write(&post, b"post").expect("write post");
            wait_for(&go2);
        }

        // Receipt record after the ACK (one write_all).
        write_ledger(
            &mut ledger_file,
            &format!("R {} {} {}\n", pos, intent, result),
        );
    }

    // Full pass complete (parent kills before this in every trial).
    let _ = std::fs::write(format!("{}.done", ledger.display()), b"done");
}

/// Append across three tenants, begin one attempt intent per row, then run a
/// deterministic mix of settle-with-attempt and end operations until killed.
/// Each operation is logged as an *attempt* (`T`) before the call and a
/// *receipt* (`R`) after the ACK, so the parent can reconcile the crash
/// boundary exactly (the one in-flight operation may land either way).
fn run_attempts(args: &Args) {
    let db = PathBuf::from(&args.db);
    let ledger = PathBuf::from(&args.ledger);
    let sync_pos = args.sync_pos;
    clean(&db, &ledger);

    let opts = OpenOptions {
        group_max_requests: 1,
        group_linger: Duration::ZERO,
        ..OpenOptions::default()
    };
    let log = SqliteLog::open(&db, &opts).expect("open db");

    let mut ledger_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&ledger)
        .expect("open ledger");

    fn write_ledger(file: &mut std::fs::File, record: &str) {
        file.write_all(record.as_bytes()).expect("write ledger");
        file.sync_all().expect("fsync ledger");
    }

    const N: u64 = 12;
    // Append N rows across three tenants; each position is its own batch.
    let mut appended = Vec::with_capacity(N as usize);
    for i in 1..=N {
        let tenant = (i - 1) % 3 + 1;
        let batch = Batch {
            tenant,
            credential: 1,
            policy_version: 1,
            n: 1,
            payload: test_payload(args.seed, i),
        };
        let a = log.append(batch).expect("append");
        write_ledger(&mut ledger_file, &format!("A {}\n", a.position));
        appended.push(a);
    }

    // One begin-attempts group covering every row. `epoch` is an extreme u64
    // (full-range round-trip through the crash path); `counter` is the position.
    let epoch = u64::MAX - args.seed;
    let mut intents = Vec::with_capacity(N as usize);
    for a in &appended {
        intents.push(AttemptIntent {
            attempt: AttemptId {
                epoch,
                counter: a.position as u64,
            },
            position: a.position,
            batch_id: a.batch_id,
            tenant: ((a.position - 1) % 3 + 1) as u64,
        });
    }
    log.begin_attempts(&intents, N as usize)
        .expect("begin attempts");
    for a in &appended {
        write_ledger(
            &mut ledger_file,
            &format!("B {} {} {}\n", a.position, epoch, a.position),
        );
    }

    // Signal readiness; the parent drives the sync handshake below.
    let _ = std::fs::write(format!("{}.started", ledger.display()), b"started");

    // Deterministic op order (rotate by seed).
    let mut order: Vec<i64> = (1..=N as i64).collect();
    let rot = (args.seed % N) as usize;
    order.rotate_left(rot);

    let pre = PathBuf::from(format!("{}.pre", ledger.display()));
    let post = PathBuf::from(format!("{}.post", ledger.display()));
    let go = PathBuf::from(format!("{}.go", ledger.display()));
    let go2 = PathBuf::from(format!("{}.go2", ledger.display()));

    for pos in order {
        // Even position → settle-with-attempt; odd position → end.
        let op = if pos % 2 == 0 { 'S' } else { 'E' };
        let a = appended.iter().find(|a| a.position == pos).unwrap();
        let attempt = AttemptId {
            epoch,
            counter: pos as u64,
        };
        write_ledger(&mut ledger_file, &format!("T {} {}\n", op, pos));

        if pos == sync_pos {
            std::fs::write(&pre, b"pre").expect("write pre");
            wait_for(&go);
        }

        let result = match op {
            'S' => match log
                .settle(
                    pos,
                    &a.batch_id,
                    Settlement::accepted().with_attempt(attempt),
                )
                .expect("settle accepted with attempt")
            {
                Settled::Deleted => "deleted",
                Settled::Recorded => "recorded",
                other => panic!("unexpected settle result {other:?}"),
            },
            'E' => {
                let n = log.end_attempts(&[attempt]).expect("end attempts");
                assert_eq!(n, 1, "end must delete exactly one intent");
                "ended"
            }
            _ => unreachable!(),
        };

        if pos == sync_pos {
            std::fs::write(&post, b"post").expect("write post");
            wait_for(&go2);
        }

        write_ledger(&mut ledger_file, &format!("R {} {} {}\n", op, pos, result));
    }

    // Full pass complete (parent kills before this in every trial).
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
    mode: String,
    /// Position the settle_sparse child handshakes at (the one in-flight
    /// attempt); `-1` means "no handshake" (other modes).
    sync_pos: i64,
    /// Extra pending rows appended to the v2 fixture (widens the timed-SIGKILL
    /// migration window).
    rows: u64,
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
        sync_pos: -1,
        rows: 0,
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
            "--sync-pos" => args.sync_pos = value.parse().expect("sync-pos"),
            "--rows" => args.rows = value.parse().expect("rows"),
            other => panic!("unknown arg: {other}"),
        }
    }
    assert!(!args.db.is_empty(), "--db required");
    match args.mode.as_str() {
        "append" => {
            assert!(!args.ledger.is_empty(), "--ledger required");
            assert!(!args.failpoint.is_empty(), "--failpoint required");
            assert!(!args.barrier.is_empty(), "--barrier required");
            assert!(args.count > 0, "count must be > 0");
            assert!(args.at >= 1, "at must be >= 1");
        }
        "migrate" | "migrate_v3" | "migrate_v4" => {
            assert!(!args.barrier.is_empty(), "--barrier required");
        }
        "settle_sparse" => {
            assert!(!args.ledger.is_empty(), "--ledger required");
            assert!(
                args.sync_pos >= 1,
                "--sync-pos >= 1 required for settle_sparse"
            );
        }
        "attempts" => {
            assert!(!args.ledger.is_empty(), "--ledger required");
            assert!(args.sync_pos >= 1, "--sync-pos >= 1 required for attempts");
        }
        other => panic!("unknown mode: {other}"),
    }
    args
}
