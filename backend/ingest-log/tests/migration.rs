//! S1 migration tests: v1 → v2 classification, crash atomicity, and
//! downgrade refusal.

mod common;

use std::path::Path;

use observer_ingest_log::{
    Batch, ErrorKind, IngestLog, LegacyClass, OpenOptions, Outcome, SqliteLog,
    FLAG_POSSIBLY_IN_SINK,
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
/// columns but `tenant_usage` has no `retired` counter.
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

/// Build a genuine format-1 database with the given `(tenant, credential,
/// state, tag)` rows, valid digests and `tenant_usage` accounting.
fn build_v1(path: &Path, rows: &[(u64, u64, i64, u8)]) {
    use sha2::Digest;
    use std::collections::HashMap;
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

    let mut seq_by_tenant: HashMap<u64, i64> = HashMap::new();
    for (i, (tenant, credential, state, tag)) in rows.iter().enumerate() {
        let s = seq_by_tenant.entry(*tenant).or_insert(0);
        *s += 1;
        let tenant_seq = *s;
        let payload = vec![*tag; 16];
        let sha = sha2::Sha256::digest(&payload);
        let mut batch_id = [0u8; 16];
        batch_id[0..8].copy_from_slice(&((i as u64) + 1).to_be_bytes());
        conn.execute(
            "INSERT INTO batches(tenant, tenant_seq, batch_id, credential, policy_version, \
             ingested_ns, n, sha256, payload, state) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            rusqlite::params![
                *tenant as i64,
                tenant_seq,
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
        .expect("insert v1 row");
        conn.execute(
            "INSERT INTO tenant_usage(tenant, bytes, seq) VALUES (?1, ?2, ?3) \
             ON CONFLICT(tenant) DO UPDATE SET bytes = bytes + excluded.bytes, seq = excluded.seq",
            rusqlite::params![*tenant as i64, 16i64, tenant_seq],
        )
        .expect("v1 usage");
    }
}

/// Build a genuine format-2 database from a `(tenant, present, outcome,
/// auth_hold, tag)` spec. `present = false` is a row that was accepted and
/// deleted (its sequence is assigned but no row remains). Payloads are 16 bytes
/// tagged by `tag`; digests and `tenant_usage` accounting are exact.
fn build_v2(path: &Path, rows: &[(u64, bool, Option<i64>, i64, u8)]) {
    use sha2::Digest;
    use std::collections::HashMap;
    use std::os::unix::fs::OpenOptionsExt;

    {
        let _f = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(path)
            .expect("create v2 db");
    }
    let conn = rusqlite::Connection::open(path).expect("open v2 db");
    conn.execute_batch("PRAGMA journal_mode=WAL;").expect("wal");
    conn.execute_batch(V2_SCHEMA).expect("v2 schema");
    conn.execute(
        "INSERT INTO meta(key, value) VALUES('format_version', '2')",
        [],
    )
    .expect("meta");

    let mut seq_by_tenant: HashMap<u64, i64> = HashMap::new();
    let mut bytes_by_tenant: HashMap<u64, i64> = HashMap::new();
    for (i, &(tenant, present, outcome, auth_hold, tag)) in rows.iter().enumerate() {
        let s = seq_by_tenant.entry(tenant).or_insert(0);
        *s += 1;
        let tenant_seq = *s;
        if present {
            let payload = vec![tag; 16];
            let sha = sha2::Sha256::digest(&payload);
            let mut batch_id = [0u8; 16];
            batch_id[0..8].copy_from_slice(&((i as u64) + 1).to_be_bytes());
            conn.execute(
                "INSERT INTO batches(tenant, tenant_seq, batch_id, credential, policy_version, \
                 ingested_ns, n, sha256, payload, state, auth_hold, outcome) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 0, ?10, ?11)",
                rusqlite::params![
                    tenant as i64,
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
            *bytes_by_tenant.entry(tenant).or_insert(0) += 16i64;
        }
    }
    for tenant in seq_by_tenant.keys() {
        let bytes = bytes_by_tenant.get(tenant).copied().unwrap_or(0);
        conn.execute(
            "INSERT INTO tenant_usage(tenant, bytes, seq) VALUES (?1, ?2, ?3)",
            rusqlite::params![*tenant as i64, bytes, seq_by_tenant[tenant]],
        )
        .expect("v2 usage");
    }
}

/// Build a genuine format-3 database from a v2 shape plus a backfilled `retired`
/// counter (S1–S4a). The v2 builder leaves `tenant_usage` without `retired` and
/// stamped 2; this adds the column, backfills `retired = seq - retained`, and
/// stamps 3, exactly as the v2→v3 migration does.
fn build_v3(path: &Path, rows: &[(u64, bool, Option<i64>, i64, u8)]) {
    build_v2(path, rows);
    let conn = rusqlite::Connection::open(path).expect("open v2 db for v3 stamp");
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

// ---------------------------------------------------------------------------
// 7. Conservative classification of legacy rows.
// ---------------------------------------------------------------------------

#[test]
fn migration_v1_classifies_conservatively() {
    let dir = common::temp_dir("migrate-v1");
    let path = common::db_path(&dir, "m");
    // (tenant, credential, state, tag): an active-credential held row, a
    // revoked-credential held row, a missing-credential held row, and pending.
    let rows: &[(u64, u64, i64, u8)] = &[
        (1, 1, 1, 0xA1),
        (1, 2, 1, 0xA2),
        (2, 9, 1, 0xA3),
        (1, 1, 0, 0xA4),
        (2, 9, 0, 0xA5),
    ];
    build_v1(&path, rows);

    // Credential 1 is "active"; everything else is revoked or missing.
    let classifier: std::sync::Arc<dyn Fn(u64, u64) -> LegacyClass + Send + Sync> =
        std::sync::Arc::new(|_t, c| {
            if c == 1 {
                LegacyClass::Active
            } else {
                LegacyClass::RevokedOrMissing
            }
        });
    let opts = OpenOptions {
        legacy_hold_class: classifier,
        ..OpenOptions::default()
    };
    let log = SqliteLog::open(&path, &opts).unwrap();

    let conn = log.read_connection().unwrap();
    let version: String = conn
        .query_row(
            "SELECT value FROM meta WHERE key='format_version'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(version, "4", "migration must bump the format version");

    // Positions, tenant_usage.seq and the AUTOINCREMENT high-water unchanged.
    let max_row: i64 = conn
        .query_row("SELECT MAX(pos) FROM batches", [], |r| r.get(0))
        .unwrap();
    let seq: i64 = conn
        .query_row(
            "SELECT seq FROM sqlite_sequence WHERE name='batches'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(max_row, 5);
    assert_eq!(seq, 5, "AUTOINCREMENT high-water preserved");
    let t1_seq: i64 = conn
        .query_row("SELECT seq FROM tenant_usage WHERE tenant=1", [], |r| {
            r.get(0)
        })
        .unwrap();
    let t2_seq: i64 = conn
        .query_row("SELECT seq FROM tenant_usage WHERE tenant=2", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(t1_seq, 3);
    assert_eq!(t2_seq, 2);

    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 5);
    // pos 1: active credential → legacy_unresolved, no authority hold.
    assert_eq!(got[0].outcome, Some(Outcome::LegacyUnresolved));
    assert!(!got[0].auth_hold, "active credential: no authority hold");
    assert_ne!(got[0].flags & FLAG_POSSIBLY_IN_SINK, 0);
    // pos 2: revoked credential → authority hold + legacy_unresolved.
    assert_eq!(got[1].outcome, Some(Outcome::LegacyUnresolved));
    assert!(got[1].auth_hold);
    assert_ne!(got[1].flags & FLAG_POSSIBLY_IN_SINK, 0);
    // pos 3: missing credential → authority hold + legacy_unresolved.
    assert_eq!(got[2].outcome, Some(Outcome::LegacyUnresolved));
    assert!(got[2].auth_hold);
    // pos 4, 5: pending rows unchanged.
    assert!(got[3].outcome.is_none() && !got[3].auth_hold);
    assert!(got[4].outcome.is_none() && !got[4].auth_hold);

    // Conservatively-classified rows have an unknown (NULL) hold time.
    let null_hold: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM batches WHERE state = 1 AND auth_hold = 1 \
             AND auth_hold_ns IS NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        null_hold, 2,
        "revoked/missing rows keep an unknown hold time"
    );

    // A new append gets a position higher than the migrated high-water.
    let a = log
        .append(Batch {
            tenant: 1,
            credential: 1,
            policy_version: 1,
            n: 1,
            payload: vec![0xB1; 16],
        })
        .unwrap();
    assert!(a.position > 5, "position must exceed the migrated maximum");
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// 10. A v2 database relabeled with the v1 constant is a downgrade and refused.
// ---------------------------------------------------------------------------

#[test]
fn downgrade_refused() {
    let dir = common::temp_dir("downgrade");
    let path = common::db_path(&dir, "d");
    {
        let log = common::open(&dir, "d");
        log.append(common::batch(1, vec![1u8; 16])).unwrap();
        drop(log);
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute(
            "UPDATE meta SET value = '1' WHERE key = 'format_version'",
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
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// N3: a v1 file that crashed after schema creation but before the meta row
// must be migrated (not partially stamped and left unopenable by both).
// ---------------------------------------------------------------------------

#[test]
fn v1_schema_with_missing_meta_migrates() {
    let dir = common::temp_dir("v1-no-meta");
    let path = common::db_path(&dir, "m");
    {
        use std::os::unix::fs::OpenOptionsExt;
        let _f = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&path)
            .expect("create v1 db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("PRAGMA journal_mode=WAL;").unwrap();
        conn.execute_batch(V1_SCHEMA).unwrap();
        // No meta row: a crash between schema creation and the version insert.
    }
    // Opening must migrate atomically, not stamp-then-fail, leaving a valid v4.
    let log = SqliteLog::open(&path, &OpenOptions::default())
        .expect("v1-with-missing-meta must migrate, not fail");
    let conn = log.read_connection().unwrap();
    let version: String = conn
        .query_row(
            "SELECT value FROM meta WHERE key='format_version'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(version, "4");
    let has_outcome: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('batches') WHERE name='outcome'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(has_outcome, 1);
    drop(conn);
    drop(log);

    // A second open is a no-op v2 open, and appends work.
    let log2 = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    assert!(log2.read(0, usize::MAX).unwrap().is_empty());
    let a = log2
        .append(Batch {
            tenant: 1,
            credential: 1,
            policy_version: 1,
            n: 1,
            payload: vec![1u8; 16],
        })
        .unwrap();
    assert!(a.position > 0);
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// 8. Migration crash atomicity (20 seeded SIGKILL runs).
// ---------------------------------------------------------------------------

#[cfg(feature = "failpoints")]
#[test]
fn migration_crash_is_atomic() {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let bin = env!("CARGO_BIN_EXE_crash-child");
    let parent = common::temp_dir("migrate-crash");
    let mut failures = 0u64;
    for seed in 0..20u64 {
        let run_dir = parent.join(format!("seed-{seed}"));
        std::fs::create_dir_all(&run_dir).unwrap();
        let db = run_dir.join("db.sqlite");
        let barrier = run_dir.join("barrier");
        std::fs::create_dir_all(&barrier).unwrap();

        let mut child = Command::new(bin)
            .arg("--mode")
            .arg("migrate")
            .arg("--db")
            .arg(&db)
            .arg("--barrier")
            .arg(&barrier)
            .arg("--seed")
            .arg(seed.to_string())
            .arg("--at")
            .arg("1")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn crash-child migrate");

        let marker = barrier.join("migrate_before_commit.reached");
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut reached = false;
        while Instant::now() < deadline {
            if marker.exists() {
                reached = true;
                break;
            }
            if child.try_wait().unwrap().is_some() {
                break; // exited before reaching the barrier
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        if !reached {
            let _ = child.kill();
            let _ = child.wait();
            eprintln!("seed {seed}: child did not reach the migrate barrier");
            failures += 1;
            continue;
        }
        child.kill().expect("SIGKILL");
        child.wait().expect("wait");

        // Inspect the raw database: never a mix of v1 and v2 structure.
        let conn = rusqlite::Connection::open(&db).unwrap();
        let version: String = conn
            .query_row(
                "SELECT value FROM meta WHERE key='format_version'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let has_outcome: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('batches') WHERE name='outcome'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        drop(conn);

        match (version.as_str(), has_outcome > 0) {
            ("1", false) | ("2", true) | ("3", true) | ("4", true) => {
                // Intact v1 (which then migrates), complete v2 (which then
                // migrates), complete v3 or complete v4: all open cleanly with
                // every legacy row classified and the counter backfilled.
                let log = SqliteLog::open(&db, &OpenOptions::default()).unwrap();
                let c = log.read_connection().unwrap();
                let v: String = c
                    .query_row(
                        "SELECT value FROM meta WHERE key='format_version'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!(v, "4");
                let bad: i64 = c
                    .query_row(
                        "SELECT COUNT(*) FROM batches \
                         WHERE state = 1 AND (outcome IS NULL OR outcome != 6)",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!(bad, 0, "legacy rows must be classified after migration");
            }
            (v, has) => {
                eprintln!("seed {seed}: mixed state after kill (version={v}, has_outcome={has})");
                failures += 1;
            }
        }
    }
    common::cleanup(&parent);
    assert_eq!(
        failures, 0,
        "{failures}/20 migration crash cases were a mix"
    );
}

// ---------------------------------------------------------------------------
// N5: a deterministic post-COMMIT kill must always leave a complete v2
// database. (The pre-commit test above covers the rolled-back-v1 side; a kill
// *inside* COMMIT itself is not deterministically placeable and is covered by
// SQLite's atomic COMMIT — it rolls back or completes, never a mix.)
// ---------------------------------------------------------------------------

#[cfg(feature = "failpoints")]
#[test]
fn migration_post_commit_crash_is_complete() {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let bin = env!("CARGO_BIN_EXE_crash-child");
    let parent = common::temp_dir("migrate-postcommit");
    for seed in 0..20u64 {
        let run_dir = parent.join(format!("seed-{seed}"));
        std::fs::create_dir_all(&run_dir).unwrap();
        let db = run_dir.join("db.sqlite");
        let barrier = run_dir.join("barrier");
        std::fs::create_dir_all(&barrier).unwrap();

        let mut child = Command::new(bin)
            .arg("--mode")
            .arg("migrate")
            .arg("--db")
            .arg(&db)
            .arg("--barrier")
            .arg(&barrier)
            .arg("--seed")
            .arg(seed.to_string())
            .arg("--failpoint")
            .arg("migrate_after_commit")
            .arg("--at")
            .arg("1")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn crash-child migrate (post-commit)");

        let marker = barrier.join("migrate_after_commit.reached");
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut reached = false;
        while Instant::now() < deadline {
            if marker.exists() {
                reached = true;
                break;
            }
            if child.try_wait().unwrap().is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            reached,
            "seed {seed}: child did not reach the post-commit barrier"
        );
        child.kill().expect("SIGKILL");
        child.wait().expect("wait");

        // A kill after COMMIT must leave a complete v2 database: version=2,
        // the v2 columns present, and every legacy row classified.
        let conn = rusqlite::Connection::open(&db).unwrap();
        let version: String = conn
            .query_row(
                "SELECT value FROM meta WHERE key='format_version'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let has_outcome: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('batches') WHERE name='outcome'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let unclassified: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM batches \
                 WHERE state = 1 AND (outcome IS NULL OR outcome != 6)",
                [],
                |r| r.get(0),
            )
            .unwrap();
        drop(conn);

        assert_eq!(
            version, "2",
            "seed {seed}: version must be 2 after post-commit kill"
        );
        assert_eq!(has_outcome, 1, "seed {seed}: v2 columns must be present");
        assert_eq!(unclassified, 0, "seed {seed}: every legacy row classified");

        // And the file reopens cleanly, migrating v2 → v3 → v4.
        let log = SqliteLog::open(&db, &OpenOptions::default())
            .expect("reopen complete v2 after post-commit kill (migrates to v4)");
        let c = log.read_connection().unwrap();
        let v: String = c
            .query_row(
                "SELECT value FROM meta WHERE key='format_version'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(v, "4");
    }
    common::cleanup(&parent);
}

// ---------------------------------------------------------------------------
// S4a migration tests (A5–A8).
// ---------------------------------------------------------------------------

/// A5: a v2 file in the S1–S3 shape (deletes, quarantines, holds, a pending
/// suffix, a multi-tenant mix) backfills `retired = seq - retained` exactly and
/// leaves positions, `sqlite_sequence` and `tenant_usage.seq`/`bytes` unchanged.
#[test]
fn migrate_v2_to_v3_backfills_exactly() {
    let dir = common::temp_dir("migrate-v2-v3");
    let path = common::db_path(&dir, "m");
    // tenant 1: seq1 rejected, seq2 deleted, seq3 held, seq4/5 pending.
    // tenant 2: seq1..3 pending. tenant 3: seq1 legacy, seq2 pending.
    let rows: &[(u64, bool, Option<i64>, i64, u8)] = &[
        (1, true, Some(3), 0, 0xB1),
        (1, false, None, 0, 0xB2),
        (1, true, None, 1, 0xB3),
        (1, true, None, 0, 0xB4),
        (1, true, None, 0, 0xB5),
        (2, true, None, 0, 0xC1),
        (2, true, None, 0, 0xC2),
        (2, true, None, 0, 0xC3),
        (3, true, Some(6), 1, 0xD1),
        (3, true, None, 0, 0xD2),
    ];
    build_v2(&path, rows);

    let log = SqliteLog::open(&path, &OpenOptions::default()).expect("migrate v2 → v4");
    let conn = log.read_connection().unwrap();
    let version: String = conn
        .query_row(
            "SELECT value FROM meta WHERE key='format_version'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(version, "4");

    // Positions and the AUTOINCREMENT high-water are unchanged.
    let max_row: i64 = conn
        .query_row("SELECT MAX(pos) FROM batches", [], |r| r.get(0))
        .unwrap();
    let seq: i64 = conn
        .query_row(
            "SELECT seq FROM sqlite_sequence WHERE name='batches'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(max_row, 9);
    assert_eq!(seq, 9);

    // retired = seq - retained per tenant; bytes and seq unchanged.
    assert_eq!(
        log.tenant_stats(1).unwrap().retired,
        1,
        "tenant 1 has one delete"
    );
    assert_eq!(log.tenant_stats(2).unwrap().retired, 0);
    assert_eq!(log.tenant_stats(3).unwrap().retired, 0);
    assert_eq!(log.tenant_stats(1).unwrap().bytes, 64);
    assert_eq!(log.tenant_stats(1).unwrap().tenant_seq, 5);
    assert_eq!(log.tenant_stats(2).unwrap().bytes, 48);
    assert_eq!(log.tenant_stats(2).unwrap().tenant_seq, 3);
    assert_eq!(log.tenant_stats(3).unwrap().bytes, 32);
    assert_eq!(log.tenant_stats(3).unwrap().tenant_seq, 2);

    // The next append goes above the high water.
    let a = log.append(common::batch(1, vec![0xE1; 16])).unwrap();
    assert_eq!(a.tenant_seq, 6);
    common::cleanup(&dir);
}

/// A5 (v1 path): a v1 file runs v1 → v2 → v3 and lands at format 3 with the
/// counter backfilled (all rows retained → retired 0).
#[test]
fn migrate_v1_through_v3_backfills() {
    let dir = common::temp_dir("migrate-v1-v3");
    let path = common::db_path(&dir, "m");
    let rows: &[(u64, u64, i64, u8)] = &[
        (1, 1, 1, 0xA1), // legacy held
        (1, 1, 0, 0xA2), // pending
        (1, 1, 0, 0xA3), // pending
    ];
    build_v1(&path, rows);

    let log = SqliteLog::open(&path, &OpenOptions::default()).expect("migrate v1 → v4");
    let conn = log.read_connection().unwrap();
    let version: String = conn
        .query_row(
            "SELECT value FROM meta WHERE key='format_version'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(version, "4");
    assert_eq!(log.tenant_stats(1).unwrap().retired, 0);
    assert_eq!(log.tenant_stats(1).unwrap().tenant_seq, 3);
    let a = log.append(common::batch(1, vec![0xF1; 16])).unwrap();
    assert_eq!(a.tenant_seq, 4);
    common::cleanup(&dir);
}

/// A6: a v2 file with a lost middle pending row is refused (never laundered
/// into the counter); the file stays v2 and byte-identical.
#[test]
fn migrate_v2_refuses_gap_not_launders() {
    let dir = common::temp_dir("migrate-v2-gap");
    let path = common::db_path(&dir, "m");
    let rows: &[(u64, bool, Option<i64>, i64, u8)] = &[
        (1, true, None, 0, 0xA1),
        (1, true, None, 0, 0xA2),
        (1, true, None, 0, 0xA3),
        (1, true, None, 0, 0xA4),
        (1, true, None, 0, 0xA5),
    ];
    build_v2(&path, rows);
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        // Delete a middle pending row and reclaim its bytes so the byte
        // reconciliation still passes: only the strict suffix check (and the
        // conservation backfill after it) can refuse this gap.
        conn.execute_batch(
            "DELETE FROM batches WHERE tenant = 1 AND tenant_seq = 3; \
             UPDATE tenant_usage SET bytes = bytes - 16 WHERE tenant = 1;",
        )
        .unwrap();
    }
    let before = std::fs::read(&path).unwrap();
    let err = SqliteLog::open(&path, &OpenOptions::default()).unwrap_err();
    assert_eq!(err.kind, ErrorKind::Corrupt);
    let after = std::fs::read(&path).unwrap();
    assert_eq!(before, after, "migration must not mutate a corrupt v2 file");

    let conn = rusqlite::Connection::open(&path).unwrap();
    let version: String = conn
        .query_row(
            "SELECT value FROM meta WHERE key='format_version'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(version, "2");
    let has_retired: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('tenant_usage') WHERE name='retired'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(has_retired, 0);
    common::cleanup(&dir);
}

/// A8: a v3 file relabeled with the v2 constant is a downgrade and refused.
#[test]
fn downgrade_refused_v3() {
    let dir = common::temp_dir("downgrade-v3");
    let path = common::db_path(&dir, "d");
    {
        let log = common::open(&dir, "d");
        log.append(common::batch(1, vec![1u8; 16])).unwrap();
        drop(log);
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute(
            "UPDATE meta SET value = '2' WHERE key = 'format_version'",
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
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// A7: v2 → v3 migration crash atomicity.
//   1. 20 failpoint runs, each asserting the specific window it hit: a
//      before-commit kill leaves intact v2 (which the next open migrates), an
//      after-commit kill leaves complete v3. The raw on-disk state is inspected
//      before reopening. These windows are the only evidence of the COMMIT
//      boundary.
//   2. 20 timed SIGKILLs with no failpoint. They land early, in the read-only
//      verify scan before any write (ALTER/backfill/COMMIT), so they observe
//      intact v2 — they do not exercise the write phase and are not treated as
//      evidence of commit atomicity.
// ---------------------------------------------------------------------------

/// Inspect the raw on-disk version and whether the v3 `retired` column exists,
/// without going through `SqliteLog::open` (which would migrate or refuse).
#[cfg(feature = "failpoints")]
fn raw_v3_state(db: &Path) -> (String, bool) {
    let conn = rusqlite::Connection::open(db).unwrap();
    let version: String = conn
        .query_row(
            "SELECT value FROM meta WHERE key='format_version'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let has_retired: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('tenant_usage') WHERE name='retired'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    drop(conn);
    (version, has_retired > 0)
}

/// Reopen and assert the file lands at v4 with exact backfill (tenant 1 has one
/// delete; tenants 2 and 3 have none).
#[cfg(feature = "failpoints")]
fn assert_migrated_to_v4(db: &Path) {
    let log = SqliteLog::open(db, &OpenOptions::default()).unwrap();
    let c = log.read_connection().unwrap();
    let v: String = c
        .query_row(
            "SELECT value FROM meta WHERE key='format_version'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(v, "4");
    assert_eq!(log.tenant_stats(1).unwrap().retired, 1);
    assert_eq!(log.tenant_stats(2).unwrap().retired, 0);
    assert_eq!(log.tenant_stats(3).unwrap().retired, 0);
}

#[cfg(feature = "failpoints")]
fn run_migrate_v3_failpoint(bin: &str, run_dir: &Path, seed: u64) -> Result<(), String> {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let db = run_dir.join("db.sqlite");
    let barrier = run_dir.join("barrier");
    std::fs::create_dir_all(&barrier).unwrap();

    // Even seed → before-commit window; odd → after-commit window.
    let (failpoint, marker) = if seed.is_multiple_of(2) {
        ("", "migrate_v3_before_commit.reached")
    } else {
        ("migrate_v3_after_commit", "migrate_v3_after_commit.reached")
    };
    let mut cmd = Command::new(bin);
    cmd.arg("--mode")
        .arg("migrate_v3")
        .arg("--db")
        .arg(&db)
        .arg("--barrier")
        .arg(&barrier)
        .arg("--seed")
        .arg(seed.to_string())
        .arg("--at")
        .arg("1");
    if !failpoint.is_empty() {
        cmd.arg("--failpoint").arg(failpoint);
    }
    let mut child = cmd
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| e.to_string())?;

    let marker_path = barrier.join(marker);
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut reached = false;
    while Instant::now() < deadline {
        if marker_path.exists() {
            reached = true;
            break;
        }
        if child.try_wait().map_err(|e| e.to_string())?.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    if !reached {
        let _ = child.kill();
        let _ = child.wait();
        return Err(format!("child did not reach {marker}"));
    }
    child.kill().map_err(|e| e.to_string())?;
    child.wait().map_err(|e| e.to_string())?;

    // Inspect the raw state before reopening: each window asserts its own
    // outcome, so a failpoint moved to the wrong side of COMMIT (mutant (e))
    // cannot pass.
    let (version, has_retired) = raw_v3_state(&db);
    if seed.is_multiple_of(2) {
        if version != "2" || has_retired {
            return Err(format!(
                "before-commit kill left version={version} has_retired={has_retired}, expected intact v2"
            ));
        }
    } else if version != "3" || !has_retired {
        return Err(format!(
            "after-commit kill left version={version} has_retired={has_retired}, expected complete v3"
        ));
    }
    assert_migrated_to_v4(&db);
    Ok(())
}

#[cfg(feature = "failpoints")]
fn run_migrate_v3_timed(bin: &str, run_dir: &Path, seed: u64) -> Result<(), String> {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let db = run_dir.join("db.sqlite");
    let barrier = run_dir.join("barrier");
    std::fs::create_dir_all(&barrier).unwrap();

    // A large v2 file keeps open in its early read-only verify scan long enough
    // for the short seeded delay (real SIGKILL, no failpoint). The kill lands
    // before ALTER/backfill/COMMIT, so we observe intact v2, not a write-phase
    // state.
    let rows = 10_000u64;
    let mut cmd = Command::new(bin);
    cmd.arg("--mode")
        .arg("migrate_v3")
        .arg("--db")
        .arg(&db)
        .arg("--barrier")
        .arg(&barrier)
        .arg("--seed")
        .arg(seed.to_string())
        .arg("--at")
        .arg("1")
        .arg("--failpoint")
        .arg("none")
        .arg("--rows")
        .arg(rows.to_string());
    let mut child = cmd
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| e.to_string())?;

    // Wait for the v2 build to finish (fsynced) so the kill lands during the
    // migration, never during a partial build.
    let built = std::path::PathBuf::from(format!("{}.built", db.display()));
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut reached = false;
    while Instant::now() < deadline {
        if built.exists() {
            reached = true;
            break;
        }
        if child.try_wait().map_err(|e| e.to_string())?.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    if !reached {
        let _ = child.kill();
        let _ = child.wait();
        return Err("child did not finish the v2 build".to_string());
    }

    // Seeded delay lands in the verify scan (measured tens of ms before the
    // first write); it is not assumed to hit the write phase.
    std::thread::sleep(Duration::from_millis(seed % 5));

    // Early-exit guard: a child that already finished open is not a valid
    // in-progress kill.
    if child.try_wait().map_err(|e| e.to_string())?.is_some() {
        let _ = child.wait();
        return Err("child exited before the timed kill (early exit)".to_string());
    }
    child.kill().map_err(|e| e.to_string())?;
    child.wait().map_err(|e| e.to_string())?;

    // Never mixed: intact v2 or complete v3, nothing in between.
    let (version, has_retired) = raw_v3_state(&db);
    match (version.as_str(), has_retired) {
        ("2", false) | ("3", true) => {}
        (v, has) => {
            return Err(format!("mixed state (version={v}, has_retired={has})"));
        }
    }
    assert_migrated_to_v4(&db);
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn migrate_v3_crash_is_atomic() {
    let bin = env!("CARGO_BIN_EXE_crash-child");
    let parent = common::temp_dir("migrate-v3-crash");
    let mut failures = 0u64;

    for seed in 0..20u64 {
        let run_dir = parent.join(format!("fp-seed-{seed}"));
        std::fs::create_dir_all(&run_dir).unwrap();
        if let Err(e) = run_migrate_v3_failpoint(bin, &run_dir, seed) {
            failures += 1;
            eprintln!("FAIL failpoint seed={seed}: {e}");
        }
    }
    for seed in 0..20u64 {
        let run_dir = parent.join(format!("timed-seed-{seed}"));
        std::fs::create_dir_all(&run_dir).unwrap();
        if let Err(e) = run_migrate_v3_timed(bin, &run_dir, seed) {
            failures += 1;
            eprintln!("FAIL timed seed={seed}: {e}");
        }
    }
    common::cleanup(&parent);
    assert_eq!(failures, 0, "{failures}/40 migrate-v3 crash cases failed");
}

// ---------------------------------------------------------------------------
// S6a: v3 → v4 migration (A5-A8 for format 4).
// ---------------------------------------------------------------------------

/// A v3 file with a lost middle row (a conservation gap) is refused by the
/// strict v3 verify and left byte-identical, still v3 with no attempts table.
#[test]
fn migrate_v3_refuses_gap_not_launders() {
    let dir = common::temp_dir("migrate-v3-gap");
    let path = common::db_path(&dir, "m");
    let rows: &[(u64, bool, Option<i64>, i64, u8)] = &[
        (1, true, None, 0, 0xA1),
        (1, true, None, 0, 0xA2),
        (1, true, None, 0, 0xA3),
        (1, true, None, 0, 0xA4),
        (1, true, None, 0, 0xA5),
    ];
    build_v3(&path, rows);
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        // Delete a middle pending row and reclaim its bytes so only the
        // conservation check (retained + retired == seq) can refuse the gap.
        conn.execute_batch(
            "DELETE FROM batches WHERE tenant = 1 AND tenant_seq = 3; \
             UPDATE tenant_usage SET bytes = bytes - 16 WHERE tenant = 1;",
        )
        .unwrap();
    }
    let before = std::fs::read(&path).unwrap();
    let err = SqliteLog::open(&path, &OpenOptions::default()).unwrap_err();
    assert_eq!(err.kind, ErrorKind::Corrupt);
    let after = std::fs::read(&path).unwrap();
    assert_eq!(before, after, "migration must not mutate a corrupt v3 file");

    let conn = rusqlite::Connection::open(&path).unwrap();
    let version: String = conn
        .query_row(
            "SELECT value FROM meta WHERE key='format_version'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(version, "3");
    let has_attempts: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='attempts'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(has_attempts, 0);
    common::cleanup(&dir);
}

/// Inspect the raw on-disk version and whether the v4 `attempts` table exists,
/// without going through `SqliteLog::open` (which would migrate or refuse).
#[cfg(feature = "failpoints")]
fn raw_v4_state(db: &Path) -> (String, bool) {
    let conn = rusqlite::Connection::open(db).unwrap();
    let version: String = conn
        .query_row(
            "SELECT value FROM meta WHERE key='format_version'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let has_attempts: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='attempts'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    drop(conn);
    (version, has_attempts > 0)
}

#[cfg(feature = "failpoints")]
fn run_migrate_v4_failpoint(bin: &str, run_dir: &Path, seed: u64) -> Result<(), String> {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let db = run_dir.join("db.sqlite");
    let barrier = run_dir.join("barrier");
    std::fs::create_dir_all(&barrier).unwrap();

    // Even seed → before-commit window; odd → after-commit window.
    let (failpoint, marker) = if seed.is_multiple_of(2) {
        ("", "migrate_v4_before_commit.reached")
    } else {
        ("migrate_v4_after_commit", "migrate_v4_after_commit.reached")
    };
    let mut cmd = Command::new(bin);
    cmd.arg("--mode")
        .arg("migrate_v4")
        .arg("--db")
        .arg(&db)
        .arg("--barrier")
        .arg(&barrier)
        .arg("--seed")
        .arg(seed.to_string())
        .arg("--at")
        .arg("1");
    if !failpoint.is_empty() {
        cmd.arg("--failpoint").arg(failpoint);
    }
    let mut child = cmd
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| e.to_string())?;

    let marker_path = barrier.join(marker);
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut reached = false;
    while Instant::now() < deadline {
        if marker_path.exists() {
            reached = true;
            break;
        }
        if child.try_wait().map_err(|e| e.to_string())?.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    if !reached {
        let _ = child.kill();
        let _ = child.wait();
        return Err(format!("child did not reach {marker}"));
    }
    child.kill().map_err(|e| e.to_string())?;
    child.wait().map_err(|e| e.to_string())?;

    // Inspect the raw state before reopening: each window asserts its own
    // outcome, so a failpoint moved to the wrong side of COMMIT cannot pass.
    let (version, has_attempts) = raw_v4_state(&db);
    if seed.is_multiple_of(2) {
        if version != "3" || has_attempts {
            return Err(format!(
                "before-commit kill left version={version} has_attempts={has_attempts}, expected intact v3"
            ));
        }
    } else if version != "4" || !has_attempts {
        return Err(format!(
            "after-commit kill left version={version} has_attempts={has_attempts}, expected complete v4"
        ));
    }
    assert_migrated_to_v4(&db);
    Ok(())
}

#[cfg(feature = "failpoints")]
fn run_migrate_v4_timed(bin: &str, run_dir: &Path, seed: u64) -> Result<(), String> {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let db = run_dir.join("db.sqlite");
    let barrier = run_dir.join("barrier");
    std::fs::create_dir_all(&barrier).unwrap();

    // A large v3 file keeps open in its early read-only verify scan long enough
    // for the short seeded delay (real SIGKILL, no failpoint). The kill lands
    // before the table creation/COMMIT, so we observe intact v3, not a
    // write-phase state.
    let rows = 10_000u64;
    let mut cmd = Command::new(bin);
    cmd.arg("--mode")
        .arg("migrate_v4")
        .arg("--db")
        .arg(&db)
        .arg("--barrier")
        .arg(&barrier)
        .arg("--seed")
        .arg(seed.to_string())
        .arg("--at")
        .arg("1")
        .arg("--failpoint")
        .arg("none")
        .arg("--rows")
        .arg(rows.to_string());
    let mut child = cmd
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| e.to_string())?;

    // Wait for the v3 build to finish (fsynced) so the kill lands during the
    // migration, never during a partial build.
    let built = std::path::PathBuf::from(format!("{}.built", db.display()));
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut reached = false;
    while Instant::now() < deadline {
        if built.exists() {
            reached = true;
            break;
        }
        if child.try_wait().map_err(|e| e.to_string())?.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    if !reached {
        let _ = child.kill();
        let _ = child.wait();
        return Err("child did not finish the v3 build".to_string());
    }

    // Seeded delay lands in the verify scan (measured tens of ms before the
    // first write); it is not assumed to hit the write phase.
    std::thread::sleep(Duration::from_millis(seed % 5));

    // Early-exit guard: a child that already finished open is not a valid
    // in-progress kill.
    if child.try_wait().map_err(|e| e.to_string())?.is_some() {
        let _ = child.wait();
        return Err("child exited before the timed kill (early exit)".to_string());
    }
    child.kill().map_err(|e| e.to_string())?;
    child.wait().map_err(|e| e.to_string())?;

    // Never mixed: intact v3 or complete v4, nothing in between.
    let (version, has_attempts) = raw_v4_state(&db);
    match (version.as_str(), has_attempts) {
        ("3", false) | ("4", true) => {}
        (v, has) => {
            return Err(format!("mixed state (version={v}, has_attempts={has})"));
        }
    }
    assert_migrated_to_v4(&db);
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn migrate_v4_crash_is_atomic() {
    let bin = env!("CARGO_BIN_EXE_crash-child");
    let parent = common::temp_dir("migrate-v4-crash");
    let mut failures = 0u64;

    for seed in 0..20u64 {
        let run_dir = parent.join(format!("fp-seed-{seed}"));
        std::fs::create_dir_all(&run_dir).unwrap();
        if let Err(e) = run_migrate_v4_failpoint(bin, &run_dir, seed) {
            failures += 1;
            eprintln!("FAIL failpoint seed={seed}: {e}");
        }
    }
    for seed in 0..20u64 {
        let run_dir = parent.join(format!("timed-seed-{seed}"));
        std::fs::create_dir_all(&run_dir).unwrap();
        if let Err(e) = run_migrate_v4_timed(bin, &run_dir, seed) {
            failures += 1;
            eprintln!("FAIL timed seed={seed}: {e}");
        }
    }
    common::cleanup(&parent);
    assert_eq!(failures, 0, "{failures}/40 migrate-v4 crash cases failed");
}
