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
    assert_eq!(version, "2", "migration must bump the format version");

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
    // Opening must migrate atomically, not stamp-then-fail, leaving a valid v2.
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
    assert_eq!(version, "2");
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
            ("1", false) | ("2", true) => {
                // Intact v1 (which then migrates) or complete v2: both open
                // cleanly with every legacy row classified.
                let log = SqliteLog::open(&db, &OpenOptions::default()).unwrap();
                let c = log.read_connection().unwrap();
                let v: String = c
                    .query_row(
                        "SELECT value FROM meta WHERE key='format_version'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!(v, "2");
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

        // And the file reopens cleanly as v2.
        let log = SqliteLog::open(&db, &OpenOptions::default())
            .expect("reopen complete v2 after post-commit kill");
        let c = log.read_connection().unwrap();
        let v: String = c
            .query_row(
                "SELECT value FROM meta WHERE key='format_version'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(v, "2");
    }
    common::cleanup(&parent);
}
