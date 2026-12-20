//! SQLite-specific durability and validation tests (no failpoints needed).

mod common;

use std::path::Path;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use observer_ingest_log::{test_payload, BatchState, ErrorKind, IngestLog, OpenOptions, SqliteLog};

// ---------------------------------------------------------------------------
// Group commit.
// ---------------------------------------------------------------------------

#[test]
fn group_commit_batches_concurrent_appends() {
    let dir = common::temp_dir("group");
    let opts = OpenOptions {
        group_max_requests: 256,
        group_linger: Duration::from_secs(1),
        ..OpenOptions::default()
    };
    let log = Arc::new(common::open_with(&dir, "g", &opts));

    let barrier = Arc::new(Barrier::new(65));
    let mut handles = Vec::new();
    for i in 0..64u64 {
        let log = log.clone();
        let barrier = barrier.clone();
        handles.push(thread::spawn(move || {
            barrier.wait();
            log.append(common::batch(1, test_payload(3, i))).unwrap();
        }));
    }
    barrier.wait();
    for h in handles {
        h.join().unwrap();
    }

    let stats = log.stats();
    assert_eq!(stats.committed, 64);
    assert!(
        stats.syncs < 64,
        "expected fewer than 64 commits, got {}",
        stats.syncs
    );
    assert!(
        stats.syncs <= 4,
        "64 concurrent appends should coalesce into few group commits, got {}",
        stats.syncs
    );
    eprintln!(
        "group commit: 64 concurrent appends -> {} syncs",
        stats.syncs
    );
    common::cleanup(&dir);
}

#[test]
fn group_size_one_commits_each_request() {
    let dir = common::temp_dir("groupsize1");
    let opts = OpenOptions {
        group_max_requests: 1,
        group_linger: Duration::ZERO,
        ..OpenOptions::default()
    };
    let log = common::open_with(&dir, "g", &opts);
    for i in 0..64u64 {
        log.append(common::batch(1, test_payload(4, i))).unwrap();
    }
    assert_eq!(
        log.stats().syncs,
        64,
        "group size 1 must commit per request"
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Positions never repeat through retirement.
// ---------------------------------------------------------------------------

#[test]
fn positions_never_reused_after_retire_and_reopen() {
    let dir = common::temp_dir("reuse");
    let path = common::db_path(&dir, "r");
    {
        let log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
        for i in 0..5u64 {
            log.append(common::batch(1, test_payload(1, i))).unwrap();
        }
        assert_eq!(log.retire(5).unwrap(), 5);
        assert_eq!(log.stats().batches, 0);
    }
    {
        let log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
        assert_eq!(log.stats().batches, 0);
        for i in 0..3u64 {
            let a = log.append(common::batch(1, test_payload(2, i))).unwrap();
            assert!(
                a.position > 5,
                "position {} reused after retire",
                a.position
            );
            assert_eq!(
                a.tenant_seq,
                (5 + i + 1) as i64,
                "tenant_seq must not reuse either"
            );
        }
    }
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Quota isolation.
// ---------------------------------------------------------------------------

#[test]
fn tenant_quota_isolates_tenants() {
    let dir = common::temp_dir("quota");
    let opts = OpenOptions {
        tenant_byte_quota: Some(1000),
        ..OpenOptions::default()
    };
    let log = common::open_with(&dir, "q", &opts);

    let mut committed = 0;
    for _ in 0..100 {
        match log.append(common::batch(1, vec![0x11u8; 200])) {
            Ok(_) => committed += 1,
            Err(e) => {
                assert_eq!(e.kind, ErrorKind::QuotaExceeded);
                break;
            }
        }
    }
    assert!(committed >= 1, "tenant 1 should have committed something");

    // Tenant 2 is unaffected.
    let a = log.append(common::batch(2, vec![0x22u8; 200])).unwrap();
    assert!(a.position > 0);

    // Tenant 1 is still refused.
    let err = log.append(common::batch(1, vec![0x11u8; 200])).unwrap_err();
    assert_eq!(err.kind, ErrorKind::QuotaExceeded);

    // Readable committed data survives.
    assert_eq!(log.stats().batches, committed + 1);
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// SQLITE_FULL via page cap.
// ---------------------------------------------------------------------------

#[test]
fn page_cap_triggers_full_and_preserves_earlier_data() {
    let dir = common::temp_dir("full");
    let opts = OpenOptions {
        max_pages: Some(24),     // schema needs ~12 pages; leave room to fill
        wal_checkpoint_bytes: 0, // checkpoint every commit so the cap is enforced
        ..OpenOptions::default()
    };
    let log = common::open_with(&dir, "f", &opts);

    let payload = vec![0xABu8; 512];
    let mut committed = Vec::new();
    for _ in 0..300 {
        match log.append(common::batch(1, payload.clone())) {
            Ok(a) => committed.push(a.position),
            Err(e) => {
                assert_eq!(e.kind, ErrorKind::Full, "expected Full, got {e:?}");
                break;
            }
        }
    }
    assert!(
        !committed.is_empty(),
        "should have committed before filling"
    );

    let read = log.read(0, usize::MAX).unwrap();
    assert_eq!(read.len(), committed.len(), "earlier data must survive");
    for (b, pos) in read.iter().zip(committed.iter()) {
        assert_eq!(b.position, *pos);
        assert_eq!(b.payload, payload, "earlier data must be byte-exact");
    }

    // New writes are still refused, and the partition is NOT faulted.
    let err = log.append(common::batch(1, vec![0xCDu8; 512])).unwrap_err();
    assert_eq!(err.kind, ErrorKind::Full);
    assert!(
        !log.stats().faulted,
        "page cap must not fault the partition"
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Long reader does not block appends; WAL is measured and bounded by policy.
// ---------------------------------------------------------------------------

#[test]
fn long_reader_does_not_block_and_wal_is_bounded() {
    let dir = common::temp_dir("wal");
    let opts = OpenOptions {
        wal_checkpoint_bytes: 0, // checkpoint every commit (policy)
        ..OpenOptions::default()
    };
    let log = common::open_with(&dir, "w", &opts);

    for i in 0..10u64 {
        log.append(common::batch(1, test_payload(1, i))).unwrap();
    }

    // Long reader: hold an open read transaction on a second connection.
    let reader = log.read_connection().unwrap();
    reader.execute_batch("BEGIN;").unwrap();
    let _: i64 = reader
        .query_row("SELECT COUNT(*) FROM batches", [], |r| r.get(0))
        .unwrap();

    // The writer keeps appending while the reader holds its snapshot.
    let start = Instant::now();
    for i in 0..200u64 {
        log.append(common::batch(1, test_payload(2, i))).unwrap();
    }
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "appends blocked under a long reader: {elapsed:?}"
    );

    // WAL growth is measured.
    let wal_during_reader = log.stats().wal_bytes;
    assert!(wal_during_reader > 0, "WAL size not measured");

    // Once the reader releases, the checkpoint policy truncates the WAL.
    reader.execute_batch("ROLLBACK;").unwrap();
    drop(reader);
    log.append(common::batch(1, test_payload(3, 0))).unwrap(); // triggers checkpoint
    let wal_after = log.stats().wal_bytes;
    assert!(
        wal_after < 64 * 1024,
        "WAL not truncated after reader released: {wal_after} bytes"
    );
    eprintln!(
        "long reader: 200 appends in {elapsed:?}; WAL {wal_during_reader}B during reader, {wal_after}B after release"
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Retirement / hold semantics.
// ---------------------------------------------------------------------------

#[test]
fn retire_skips_held_batches() {
    let dir = common::temp_dir("hold");
    let log = common::open(&dir, "h");
    for i in 0..5u64 {
        log.append(common::batch(1, test_payload(5, i))).unwrap();
    }
    assert_eq!(log.hold(3).unwrap(), 3);
    assert_eq!(log.retire(5).unwrap(), 2, "retire must skip held batches");
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 3);
    assert!(got
        .iter()
        .all(|b| b.state == BatchState::Held && b.position <= 3));
    common::cleanup(&dir);
}

#[test]
fn checkpoint_is_monotonic_per_consumer() {
    let dir = common::temp_dir("ckpt");
    let log = common::open(&dir, "k");
    for i in 0..5u64 {
        log.append(common::batch(1, test_payload(6, i))).unwrap();
    }
    log.checkpoint("c1", 3).unwrap();
    log.checkpoint("c1", 2).unwrap();
    log.checkpoint("c1", 4).unwrap();
    log.checkpoint("c2", 1).unwrap();
    let conn = log.read_connection().unwrap();
    let (c1, c2): (i64, i64) = conn
        .query_row(
            "SELECT COALESCE(MAX(CASE WHEN consumer='c1' THEN pos END),0), \
                    COALESCE(MAX(CASE WHEN consumer='c2' THEN pos END),0) \
             FROM checkpoints",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(c1, 4);
    assert_eq!(c2, 1);
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Batch identity.
// ---------------------------------------------------------------------------

#[test]
fn batch_ids_are_unique_and_stable_across_reopen() {
    let dir = common::temp_dir("bid");
    let path = common::db_path(&dir, "b");
    let mut ids = Vec::new();
    let mut seen = std::collections::HashSet::new();
    {
        let log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
        for i in 0..100u64 {
            let a = log.append(common::batch(1, test_payload(7, i))).unwrap();
            assert_ne!(a.batch_id, [0u8; 16]);
            assert!(seen.insert(a.batch_id), "duplicate batch_id");
            ids.push(a.batch_id);
        }
        let got = log.read(0, usize::MAX).unwrap();
        for (b, id) in got.iter().zip(ids.iter()) {
            assert_eq!(b.batch_id, *id);
        }
    }
    {
        let log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
        let got = log.read(0, usize::MAX).unwrap();
        assert_eq!(got.len(), ids.len());
        for (b, id) in got.iter().zip(ids.iter()) {
            assert_eq!(b.batch_id, *id, "batch_id not stable across reopen");
        }
    }
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Errors never expose payload bytes.
// ---------------------------------------------------------------------------

#[test]
fn errors_never_expose_payload() {
    let dir = common::temp_dir("nopayload");
    let opts = OpenOptions {
        tenant_byte_quota: Some(10),
        ..OpenOptions::default()
    };
    let log = common::open_with(&dir, "n", &opts);
    let sentinel = "SENTINEL_9f3a2c81";
    let mut payload = sentinel.as_bytes().to_vec();
    payload.extend_from_slice(&[0xAAu8; 64]);
    let err = log.append(common::batch(1, payload)).unwrap_err();
    assert_eq!(err.kind, ErrorKind::QuotaExceeded);
    assert!(
        !err.to_string().contains(sentinel),
        "error leaked payload: {err}"
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Startup validation.
// ---------------------------------------------------------------------------

#[test]
fn establishes_wal_full_and_versions() {
    let dir = common::temp_dir("prereq");
    let path = common::db_path(&dir, "p");
    let log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    let conn = rusqlite::Connection::open(&path).unwrap();
    let jm: String = conn
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap();
    assert_eq!(jm.to_lowercase(), "wal");
    let sync: i64 = conn
        .query_row("PRAGMA synchronous", [], |r| r.get(0))
        .unwrap();
    assert_eq!(sync, 2, "synchronous must be FULL (2)");
    let ver: String = conn
        .query_row("SELECT sqlite_version()", [], |r| r.get(0))
        .unwrap();
    assert!(
        version_at_least(&ver, "3.51.3"),
        "linked SQLite {ver} is older than the WAL-reset-fixed 3.51.3"
    );
    drop(log);
    common::cleanup(&dir);
}

#[test]
fn rejects_old_sqlite_version() {
    let dir = common::temp_dir("ver");
    let opts = OpenOptions {
        min_sqlite_version: "4.0.0".to_string(),
        ..OpenOptions::default()
    };
    let err = SqliteLog::open(&common::db_path(&dir, "v"), &opts).unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidStartup);
    assert!(err.to_string().contains("version"), "{err}");
    common::cleanup(&dir);
}

#[test]
fn rejects_existing_wrong_journal_mode() {
    let dir = common::temp_dir("jmode");
    let path = common::db_path(&dir, "j");
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("PRAGMA journal_mode=DELETE; CREATE TABLE t(x);")
            .unwrap();
    }
    let opts = OpenOptions {
        require_private_mode: false, // reach the journal-mode check
        ..OpenOptions::default()
    };
    let err = SqliteLog::open(&path, &opts).unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidStartup);
    assert!(err.to_string().contains("journal_mode"), "{err}");
    common::cleanup(&dir);
}

#[test]
fn rejects_wrong_owner() {
    let dir = common::temp_dir("owner");
    let opts = OpenOptions {
        expected_owner_uid: Some(0), // root; the current user is not root
        ..OpenOptions::default()
    };
    let err = SqliteLog::open(&common::db_path(&dir, "o"), &opts).unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidStartup);
    assert!(err.to_string().contains("owner"), "{err}");
    common::cleanup(&dir);
}

#[test]
fn rejects_world_writable_mode() {
    let dir = common::temp_dir("mode");
    let path = common::db_path(&dir, "m");
    {
        let _log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    }
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o666)).unwrap();
    let err = SqliteLog::open(&path, &OpenOptions::default()).unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidStartup);
    assert!(err.to_string().contains("mode"), "{err}");
    common::cleanup(&dir);
}

#[test]
fn rejects_second_opener() {
    let dir = common::temp_dir("second");
    let path = common::db_path(&dir, "s");
    let log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    let err = SqliteLog::open(&path, &OpenOptions::default()).unwrap_err();
    assert_eq!(err.kind, ErrorKind::AlreadyOpen);
    drop(log);
    common::cleanup(&dir);
}

#[test]
fn rejects_unknown_format_version() {
    let dir = common::temp_dir("fmt");
    let path = common::db_path(&dir, "f");
    {
        let _log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    }
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute("UPDATE meta SET value='99' WHERE key='format_version'", [])
            .unwrap();
    }
    let err = SqliteLog::open(&path, &OpenOptions::default()).unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidStartup);
    assert!(err.to_string().contains("format_version"), "{err}");
    common::cleanup(&dir);
}

fn version_at_least(a: &str, b: &str) -> bool {
    let pa = parse(a);
    let pb = parse(b);
    pa.zip(pb).map(|(x, y)| x >= y).unwrap_or(false)
}

fn parse(s: &str) -> Option<(u32, u32, u32)> {
    let mut it = s.trim().split('.');
    let a = it.next()?.parse().ok()?;
    let b = it.next()?.parse().ok()?;
    let c = it.next().unwrap_or("0").parse().ok()?;
    Some((a, b, c))
}

#[allow(dead_code)]
fn _unused(_: &Path) {}
