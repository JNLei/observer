//! SQLite-specific durability and validation tests (no failpoints needed).

mod common;

use std::path::Path;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use observer_ingest_log::{
    test_payload, BatchState, CommitGuard, ErrorKind, IngestLog, OpenOptions, Result, SqliteLog,
};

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
    // A truly blocked writer hangs forever (SQLITE_BUSY); this deadline only
    // guards against that, so it must stay far above per-append checkpoint
    // cost (each commit now syncs the database) under parallel CI load.
    assert!(
        elapsed < Duration::from_secs(60),
        "appends blocked under a long reader: {elapsed:?}"
    );

    // WAL growth is measured.
    let wal_during_reader = log.stats().wal_bytes;
    assert!(wal_during_reader > 0, "WAL size not measured");

    // Once the reader releases, the post-ACK checkpoint truncates the WAL.
    // The checkpoint runs asynchronously after the append's reply, so poll
    // (each append also triggers a checkpoint) until the WAL shrinks.
    reader.execute_batch("ROLLBACK;").unwrap();
    drop(reader);
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut wal_after = log.stats().wal_bytes;
    while wal_after >= 64 * 1024 && Instant::now() < deadline {
        log.append(common::batch(1, test_payload(3, 0))).unwrap();
        wal_after = log.stats().wal_bytes;
    }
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
    assert_eq!(log.hold(1, 1, 3).unwrap(), 3);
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

// ---------------------------------------------------------------------------
// Retirement reclaims quota (tenant and global) atomically; the committed
// watermark survives full retirement.
// ---------------------------------------------------------------------------

#[test]
fn retirement_reclaims_quota_and_committed_survives() {
    let dir = common::temp_dir("reclaim");
    let path = common::db_path(&dir, "r");
    let opts = OpenOptions {
        tenant_byte_quota: Some(1000),
        global_byte_quota: Some(1000),
        ..OpenOptions::default()
    };
    {
        let log = SqliteLog::open(&path, &opts).unwrap();
        for _ in 0..5u64 {
            log.append(common::batch(1, vec![0x11u8; 200])).unwrap();
        }
        // Tenant 1 is at 1000/1000 and the global quota is at 1000/1000.
        assert_eq!(
            log.append(common::batch(1, vec![0x11u8; 200]))
                .unwrap_err()
                .kind,
            ErrorKind::QuotaExceeded
        );
        // Tenant 2 fits its tenant quota but misses the global quota (503).
        assert_eq!(
            log.append(common::batch(2, vec![0x22u8; 200]))
                .unwrap_err()
                .kind,
            ErrorKind::Full
        );

        // Retiring all reclaims both quotas in the same transaction, and the
        // tenant sequence is not lost.
        assert_eq!(log.retire(5).unwrap(), 5);
        assert_eq!(log.stats().bytes, 0);
        let a = log.append(common::batch(1, vec![0x11u8; 200])).unwrap();
        assert_eq!(a.tenant_seq, 6, "tenant sequence must not reset");
        let b = log.append(common::batch(2, vec![0x22u8; 200])).unwrap();
        assert_eq!(b.tenant_seq, 1);
    }
    {
        // The committed watermark is monotonic across full retirement + reopen.
        let log = SqliteLog::open(&path, &opts).unwrap();
        assert_eq!(log.stats().committed, 7, "committed must not reset to 0");
    }
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// A global-quota miss refuses only the offending request, not the whole group.
// ---------------------------------------------------------------------------

#[test]
fn global_quota_refuses_only_the_offending_request() {
    let dir = common::temp_dir("gqiso");
    let opts = OpenOptions {
        global_byte_quota: Some(10_000),
        group_linger: Duration::from_millis(200),
        ..OpenOptions::default()
    };
    let log = Arc::new(common::open_with(&dir, "g", &opts));

    let barrier = Arc::new(Barrier::new(10)); // 9 workers + the main thread
    let mut handles = Vec::new();
    for t in 1..=8u64 {
        let log = log.clone();
        let barrier = barrier.clone();
        handles.push(thread::spawn(move || {
            barrier.wait();
            log.append(common::batch(t, vec![t as u8; 100]))
        }));
    }
    {
        let log = log.clone();
        let barrier = barrier.clone();
        handles.push(thread::spawn(move || {
            barrier.wait();
            log.append(common::batch(9, vec![9u8; 20_000]))
        }));
    }
    barrier.wait();
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();

    assert_eq!(
        results.iter().filter(|r| r.is_ok()).count(),
        8,
        "8 small tenants fit"
    );
    let refused = results
        .iter()
        .filter(|r| {
            r.as_ref()
                .err()
                .map(|e| e.kind == ErrorKind::Full)
                .unwrap_or(false)
        })
        .count();
    assert_eq!(refused, 1, "only the 20 KB request is refused");
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// A pinned reader removes the page-cap bound; the WAL bound refuses appends
// (Full, not a fault) while still allowing retirement, and recovers.
// ---------------------------------------------------------------------------

#[test]
fn wal_bound_refuses_appends_while_reader_pinned() {
    let dir = common::temp_dir("walbound");
    let opts = OpenOptions {
        max_wal_bytes: 256 * 1024,
        wal_checkpoint_bytes: 0, // checkpoint every commit (policy)
        ..OpenOptions::default()
    };
    let log = common::open_with(&dir, "w", &opts);

    for _ in 0..4u64 {
        log.append(common::batch(1, vec![0u8; 4096])).unwrap();
    }

    let reader = log.read_connection().unwrap();
    reader.execute_batch("BEGIN;").unwrap();
    let _: i64 = reader
        .query_row("SELECT COUNT(*) FROM batches", [], |r| r.get(0))
        .unwrap();

    let mut committed = 4u64;
    let mut got_full = false;
    for _ in 0..10_000 {
        match log.append(common::batch(1, vec![0u8; 4096])) {
            Ok(_) => committed += 1,
            Err(e) => {
                assert_eq!(e.kind, ErrorKind::Full, "WAL bound must yield Full");
                got_full = true;
                break;
            }
        }
    }
    assert!(
        got_full,
        "WAL bound must refuse appends while the reader pins the WAL"
    );
    assert!(
        !log.stats().faulted,
        "WAL bound must not fault the partition"
    );

    // Retirement still progresses while the WAL is at its bound.
    let retired = log.retire(committed as i64).unwrap();
    assert!(retired > 0, "retire must progress at the WAL bound");

    // Once the reader leaves, the next checkpoints truncate the WAL and
    // appends resume.
    reader.execute_batch("ROLLBACK;").unwrap();
    drop(reader);
    let mut resumed = false;
    for _ in 0..10 {
        match log.append(common::batch(1, vec![0u8; 4096])) {
            Ok(_) => {
                resumed = true;
                break;
            }
            Err(e) => assert_eq!(e.kind, ErrorKind::Full),
        }
    }
    assert!(resumed, "appends must resume after the reader leaves");
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Bounded memory: oversized batch and queue overload are refused without
// faulting the partition.
// ---------------------------------------------------------------------------

#[test]
fn oversized_batch_is_refused_without_faulting() {
    let dir = common::temp_dir("oversize");
    let opts = OpenOptions {
        max_batch_bytes: 1024,
        ..OpenOptions::default()
    };
    let log = common::open_with(&dir, "o", &opts);
    let err = log.append(common::batch(1, vec![0u8; 1025])).unwrap_err();
    assert_eq!(err.kind, ErrorKind::TooLarge);
    assert!(
        !log.stats().faulted,
        "oversized batch must not fault the partition"
    );
    // Other tenants are unaffected.
    let a = log.append(common::batch(2, vec![0u8; 10])).unwrap();
    assert!(a.position > 0);
    common::cleanup(&dir);
}

struct OnceSlowGuard(std::sync::atomic::AtomicBool);
impl CommitGuard for OnceSlowGuard {
    fn allow(&self, _tenant: u64, _credential: u64) -> Result<bool> {
        if !self.0.swap(true, std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(300));
        }
        Ok(true)
    }
}

#[test]
fn queue_overload_returns_error() {
    let dir = common::temp_dir("queue");
    let opts = OpenOptions {
        queue_max_requests: 1,
        commit_guard: Arc::new(OnceSlowGuard(std::sync::atomic::AtomicBool::new(false))),
        ..OpenOptions::default()
    };
    let log = Arc::new(common::open_with(&dir, "q", &opts));

    // The first group blocks the writer in the guard for 300 ms while 16
    // writers flood the bounded queue (capacity 1).
    let barrier = Arc::new(Barrier::new(16));
    let handles: Vec<_> = (0..16u64)
        .map(|i| {
            let log = log.clone();
            let barrier = barrier.clone();
            thread::spawn(move || {
                barrier.wait();
                log.append(common::batch(1, vec![i as u8; 8]))
            })
        })
        .collect();
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();

    let overloaded = results
        .iter()
        .filter(|r| {
            r.as_ref()
                .err()
                .map(|e| e.kind == ErrorKind::Overloaded)
                .unwrap_or(false)
        })
        .count();
    let ok = results.iter().filter(|r| r.is_ok()).count();
    assert!(overloaded >= 1, "bounded queue must yield Overloaded");
    assert!(ok >= 1, "some appends must still commit");
    assert!(
        !log.stats().faulted,
        "overload must not fault the partition"
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Integrity: a flipped payload byte is rejected on reopen (and never served).
// ---------------------------------------------------------------------------

#[test]
fn corrupted_payload_is_rejected_on_open() {
    let dir = common::temp_dir("corrupt");
    let path = common::db_path(&dir, "c");
    {
        let log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
        log.append(common::batch(1, vec![0x5Au8; 3000])).unwrap();
        // Force a full checkpoint so the payload is in the main database file.
        let conn = rusqlite::Connection::open(&path).unwrap();
        let _: (i64, i64, i64) = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        drop(conn);
    }
    let mut bytes = std::fs::read(&path).unwrap();
    let pos = bytes
        .windows(64)
        .position(|w| w.iter().all(|&b| b == 0x5A))
        .expect("payload present in the database file");
    bytes[pos + 10] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();

    let err = SqliteLog::open(&path, &OpenOptions::default()).unwrap_err();
    assert_eq!(
        err.kind,
        ErrorKind::Corrupt,
        "reopen must refuse corrupt bytes"
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Exclusive ownership: symlink and hard-link openers are rejected.
// ---------------------------------------------------------------------------

#[test]
fn symlink_opener_is_rejected() {
    let dir = common::temp_dir("symlink");
    let path = common::db_path(&dir, "a");
    let log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    let link = dir.join("link.db");
    std::os::unix::fs::symlink(&path, &link).unwrap();
    let err = SqliteLog::open(&link, &OpenOptions::default()).unwrap_err();
    assert_eq!(
        err.kind,
        ErrorKind::AlreadyOpen,
        "symlink opener must share the real lock"
    );
    drop(log);
    common::cleanup(&dir);
}

#[test]
fn hardlink_is_rejected() {
    let dir = common::temp_dir("hardlink");
    let path = common::db_path(&dir, "a");
    let log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    let link = dir.join("b.db");
    std::fs::hard_link(&path, &link).unwrap();
    drop(log);
    let err = SqliteLog::open(&path, &OpenOptions::default()).unwrap_err();
    assert_eq!(
        err.kind,
        ErrorKind::InvalidStartup,
        "hard-linked database must be refused"
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Interrupted initialization (zero-length file) is treated as new.
// ---------------------------------------------------------------------------

#[test]
fn zero_length_file_is_treated_as_new() {
    use std::os::unix::fs::OpenOptionsExt;
    let dir = common::temp_dir("zerolen");
    let path = common::db_path(&dir, "z");
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .unwrap();
    let log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    let a = log.append(common::batch(1, vec![1u8; 16])).unwrap();
    assert_eq!(a.position, 1);
    common::cleanup(&dir);
}

#[test]
fn checkpoint_beyond_committed_is_rejected() {
    let dir = common::temp_dir("ckptfuture");
    let log = common::open(&dir, "c");
    log.append(common::batch(1, vec![1u8; 8])).unwrap();
    log.append(common::batch(1, vec![2u8; 8])).unwrap();
    let err = log.checkpoint("c", 1_000_000).unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidPosition);
    log.checkpoint("c", 2).unwrap();
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Maintenance (progress) commits are WAL-bounded under a pinned reader.
// ---------------------------------------------------------------------------

#[test]
fn progress_updates_are_wal_bounded() {
    let dir = common::temp_dir("walprogress");
    let opts = OpenOptions {
        max_wal_bytes: 256 * 1024,
        maintenance_headroom: 64 * 1024,
        wal_checkpoint_bytes: 0, // checkpoint every commit
        ..OpenOptions::default()
    };
    let log = common::open_with(&dir, "w", &opts);
    for _ in 0..4u64 {
        log.append(common::batch(1, vec![0u8; 4096])).unwrap();
    }

    let reader = log.read_connection().unwrap();
    reader.execute_batch("BEGIN;").unwrap();
    let _: i64 = reader
        .query_row("SELECT COUNT(*) FROM batches", [], |r| r.get(0))
        .unwrap();

    // Appends stop at the append bound.
    let mut append_full = false;
    for _ in 0..10_000 {
        match log.append(common::batch(1, vec![0u8; 4096])) {
            Ok(_) => {}
            Err(e) => {
                assert_eq!(e.kind, ErrorKind::Full);
                append_full = true;
                break;
            }
        }
    }
    assert!(append_full, "appends must stop at the WAL bound");

    // Sustained checkpoint() progress is refused (Full) once the maintenance
    // headroom is exhausted, without faulting the partition.
    let mut checkpoints_full = false;
    for i in 0..10_000u64 {
        match log.checkpoint(&format!("c{i}"), 1) {
            Ok(()) => {}
            Err(e) => {
                assert_eq!(
                    e.kind,
                    ErrorKind::Full,
                    "progress must be refused, got {e:?}"
                );
                checkpoints_full = true;
                break;
            }
        }
    }
    assert!(
        checkpoints_full,
        "progress must be refused once the headroom is exhausted"
    );
    assert!(
        !log.stats().faulted,
        "the WAL bound must not fault the partition"
    );
    assert!(
        log.stats().wal_bytes <= 256 * 1024 + 64 * 1024 + 64 * 1024,
        "WAL overshot the maintenance bound: {}",
        log.stats().wal_bytes
    );

    // Release the reader: checkpoints resume.
    reader.execute_batch("ROLLBACK;").unwrap();
    drop(reader);
    let mut resumed = false;
    for i in 0..10_000u64 {
        match log.checkpoint(&format!("d{i}"), 1) {
            Ok(()) => {
                resumed = true;
                break;
            }
            Err(e) => assert_eq!(e.kind, ErrorKind::Full),
        }
    }
    assert!(resumed, "checkpoints must resume after the reader leaves");
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// A pre-commit SQLITE_FULL in the progress transaction is a capacity refusal
// (verified rollback), not a partition fault; retirement still frees space.
// ---------------------------------------------------------------------------

#[test]
fn checkpoint_full_stays_live_and_retire_frees_space() {
    let dir = common::temp_dir("ckptfull");
    let opts = OpenOptions {
        max_pages: Some(40),
        wal_checkpoint_bytes: 0, // enforce the page cap every commit
        ..OpenOptions::default()
    };
    let log = common::open_with(&dir, "c", &opts);

    let payload = vec![0xABu8; 512];
    let mut committed = 0i64;
    for _ in 0..1000 {
        match log.append(common::batch(1, payload.clone())) {
            Ok(a) => committed = a.position,
            Err(_) => break,
        }
    }
    assert!(committed > 0, "must have committed before filling");

    // New consumer names grow the checkpoints table until the page cap makes
    // one fail with Full. The partition must stay live.
    let mut consumers = 0u64;
    loop {
        match log.checkpoint(&format!("consumer{consumers}"), 1) {
            Ok(()) => consumers += 1,
            Err(e) => {
                assert_eq!(
                    e.kind,
                    ErrorKind::Full,
                    "checkpoint must be a capacity refusal"
                );
                break;
            }
        }
    }
    assert!(consumers > 0);
    assert!(
        !log.stats().faulted,
        "a checkpoint SQLITE_FULL must not fault the partition"
    );

    // Retirement frees space; a subsequent checkpoint succeeds (no reopen).
    let retired = log.retire(committed).unwrap();
    assert!(retired > 0, "retire must free space at the page cap");
    log.checkpoint(&format!("consumer{consumers}"), 1).unwrap();
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Page-cap SQLITE_FULL rolls back only the offending append group and the
// partition resumes after retirement without reopen.
// ---------------------------------------------------------------------------

#[test]
fn page_cap_resumes_after_retire_without_reopen() {
    let dir = common::temp_dir("pageresume");
    let opts = OpenOptions {
        max_pages: Some(40),
        wal_checkpoint_bytes: 0,
        ..OpenOptions::default()
    };
    let log = common::open_with(&dir, "p", &opts);

    let payload = vec![0xEFu8; 512];
    let mut committed = 0i64;
    for _ in 0..1000 {
        match log.append(common::batch(1, payload.clone())) {
            Ok(a) => committed = a.position,
            Err(e) => {
                assert_eq!(e.kind, ErrorKind::Full);
                break;
            }
        }
    }
    assert!(committed > 0);
    assert!(
        !log.stats().faulted,
        "page cap must not fault the partition"
    );

    assert!(log.retire(committed).unwrap() > 0);
    let a = log.append(common::batch(1, vec![0x01u8; 512])).unwrap();
    assert!(
        a.position > committed,
        "appends resume after retire without reopen"
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// A grouped retirement still commits when a grouped checkpoint hits Full.
// ---------------------------------------------------------------------------

#[test]
fn grouped_retire_survives_checkpoint_full() {
    let dir = common::temp_dir("grpretire");
    let opts = OpenOptions {
        max_pages: Some(40),
        wal_checkpoint_bytes: 0,
        group_linger: Duration::from_millis(20),
        ..OpenOptions::default()
    };
    let log = Arc::new(common::open_with(&dir, "g", &opts));

    let payload = vec![0xCDu8; 512];
    let mut committed = 0i64;
    for _ in 0..1000 {
        match log.append(common::batch(1, payload.clone())) {
            Ok(a) => committed = a.position,
            Err(_) => break,
        }
    }
    // Grow checkpoints to the page cap so a new consumer needs a new page.
    let mut consumers = 0u64;
    while log.checkpoint(&format!("fill{consumers}"), 1).is_ok() {
        consumers += 1;
    }

    // A retire and a new-consumer checkpoint coalesce into one group; the
    // checkpoint may be refused (Full) but the retire must still free space,
    // and the partition must not fault.
    let l2 = log.clone();
    let h = thread::spawn(move || l2.retire(committed));
    let ck = log.checkpoint(&format!("grouped{consumers}"), 1);
    let retired = h.join().unwrap();
    assert!(retired.unwrap() > 0, "grouped retire must still free space");
    assert!(
        !log.stats().faulted,
        "a grouped checkpoint Full must not fault"
    );
    match ck {
        Ok(()) => {}
        Err(e) => assert_eq!(e.kind, ErrorKind::Full),
    }
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Metadata integrity: a tampered tenant attribution and a reset sequence.
// ---------------------------------------------------------------------------

#[test]
fn changed_tenant_is_rejected() {
    let dir = common::temp_dir("changetenant");
    let path = common::db_path(&dir, "c");
    {
        let log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
        log.append(common::batch(1, vec![1u8; 64])).unwrap();
        log.append(common::batch(1, vec![2u8; 64])).unwrap();
        log.append(common::batch(1, vec![3u8; 64])).unwrap();
        let conn = rusqlite::Connection::open(&path).unwrap();
        let _: (i64, i64, i64) = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        drop(conn);
    }
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute("UPDATE batches SET tenant = 2 WHERE pos = 2", [])
            .unwrap();
        drop(conn);
    }
    let err = SqliteLog::open(&path, &OpenOptions::default()).unwrap_err();
    assert_eq!(
        err.kind,
        ErrorKind::Corrupt,
        "changed tenant must be rejected on open"
    );
    common::cleanup(&dir);
}

#[test]
fn sqlite_sequence_reset_is_reconciled() {
    let dir = common::temp_dir("seqreset");
    let path = common::db_path(&dir, "s");
    {
        let log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
        for i in 0..5u64 {
            log.append(common::batch(1, test_payload(9, i))).unwrap();
        }
        let conn = rusqlite::Connection::open(&path).unwrap();
        let _: (i64, i64, i64) = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        drop(conn);
    }
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute("DELETE FROM sqlite_sequence WHERE name='batches'", [])
            .unwrap();
        drop(conn);
    }
    let log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
    assert_eq!(
        log.stats().committed,
        5,
        "committed must reconcile from MAX(pos)"
    );
    let a = log.append(common::batch(1, test_payload(9, 100))).unwrap();
    assert!(
        a.position > 5,
        "positions must not be reused after a sequence reset"
    );
    common::cleanup(&dir);
}

// ---------------------------------------------------------------------------
// syncs accounting: progress commits count, all-refused groups do not.
// ---------------------------------------------------------------------------

#[test]
fn progress_commits_count_as_syncs() {
    let dir = common::temp_dir("syncs");
    let log = common::open(&dir, "s");
    log.append(common::batch(1, test_payload(10, 0))).unwrap();
    let before = log.stats().syncs;
    for i in 0..10u64 {
        log.checkpoint(&format!("c{i}"), 1).unwrap();
    }
    let after = log.stats().syncs;
    assert!(
        after >= before + 10,
        "10 progress commits must each count as a sync (before={before}, after={after})"
    );
    common::cleanup(&dir);
}

#[test]
fn all_refused_group_does_not_count_as_sync() {
    let dir = common::temp_dir("nosync");
    let opts = OpenOptions {
        tenant_byte_quota: Some(10),
        ..OpenOptions::default()
    };
    let log = common::open_with(&dir, "n", &opts);
    let before = log.stats().syncs;
    let err = log.append(common::batch(1, vec![0u8; 100])).unwrap_err();
    assert_eq!(err.kind, ErrorKind::QuotaExceeded);
    assert_eq!(
        log.stats().syncs,
        before,
        "an all-refused group must not count as a sync"
    );
    common::cleanup(&dir);
}

#[test]
fn max_wal_below_checkpoint_threshold_rejected() {
    let dir = common::temp_dir("walcfg");
    let opts = OpenOptions {
        max_wal_bytes: 1024,
        wal_checkpoint_bytes: 8 * 1024 * 1024,
        ..OpenOptions::default()
    };
    let err = SqliteLog::open(&common::db_path(&dir, "w"), &opts).unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidStartup);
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
