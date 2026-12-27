//! I3 revocation seam tests: commit guard, revocation barrier and scoped hold.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use observer_ingest_log::{
    Batch, BatchState, CommitGuard, CredentialId, ErrorKind, IngestLog, OpenOptions, Result,
    SqliteLog, TenantId,
};

fn batch_with_cred(tenant: TenantId, credential: CredentialId) -> Batch {
    Batch {
        tenant,
        credential,
        policy_version: 1,
        n: 1,
        payload: vec![tenant as u8; 32],
    }
}
/// A deterministic batch with a distinct, fixed-size payload tag so reopen
/// tests can verify byte-exact retention and charging without a stored digest.
fn tagged(tenant: TenantId, credential: CredentialId, tag: u8) -> Batch {
    Batch {
        tenant,
        credential,
        policy_version: 1,
        n: 1,
        payload: vec![tag; 16],
    }
}

/// Drop the handle and reopen the same database (the exclusive lock means a
/// second opener must wait for the first handle to drop).
fn reopen(dir: &std::path::Path, name: &str) -> SqliteLog {
    SqliteLog::open(&common::db_path(dir, name), &OpenOptions::default()).expect("reopen log")
}

/// Guard that bars credential 1 once `revoked` is set.
struct CredentialGuard {
    revoked: AtomicBool,
}

impl CommitGuard for CredentialGuard {
    fn allow(&self, _: TenantId, credential: CredentialId, _: u64) -> Result<bool> {
        Ok(!(self.revoked.load(Ordering::SeqCst) && credential == 1))
    }
}

#[test]
fn commit_guard_rejects_only_barred_credential() {
    let dir = common::temp_dir("guard");
    let guard = Arc::new(CredentialGuard {
        revoked: AtomicBool::new(false),
    });
    let opts = OpenOptions {
        commit_guard: guard.clone(),
        ..OpenOptions::default()
    };
    let log = common::open_with(&dir, "g", &opts);

    log.append(batch_with_cred(1, 1)).unwrap();
    log.append(batch_with_cred(1, 2)).unwrap();

    guard.revoked.store(true, Ordering::SeqCst);
    let err = log.append(batch_with_cred(1, 1)).unwrap_err();
    assert_eq!(err.kind, ErrorKind::Rejected);
    assert!(
        !log.stats().faulted,
        "guard refusal must not fault the partition"
    );

    // Other credentials are unaffected.
    log.append(batch_with_cred(1, 2)).unwrap();
    common::cleanup(&dir);
}

#[test]
fn revocation_barrier_stops_new_commits_from_revoked_credential() {
    let dir = common::temp_dir("revoke");
    let guard = Arc::new(CredentialGuard {
        revoked: AtomicBool::new(false),
    });
    let opts = OpenOptions {
        commit_guard: guard.clone(),
        ..OpenOptions::default()
    };
    let log = Arc::new(common::open_with(&dir, "r", &opts));

    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();
    for i in 0..8u64 {
        let log = log.clone();
        let stop = stop.clone();
        handles.push(thread::spawn(move || {
            let mut rejected = 0i32;
            while !stop.load(Ordering::SeqCst) {
                // Even writers use credential 1; odd use credential 2.
                let credential = if i % 2 == 0 { 1 } else { 2 };
                match log.append(batch_with_cred(1, credential)) {
                    Ok(_) => {}
                    Err(e) => {
                        assert_eq!(e.kind, ErrorKind::Rejected);
                        rejected += 1;
                    }
                }
            }
            rejected
        }));
    }

    thread::sleep(Duration::from_millis(150));

    // Flip the guard under the exclusive barrier so once `revoke_barrier`
    // returns, no in-flight credential-1 append can still commit.
    {
        let _w = log.revoke_barrier();
        guard.revoked.store(true, Ordering::SeqCst);
    }

    let at_revoke = log
        .read(0, usize::MAX)
        .unwrap()
        .iter()
        .filter(|b| b.credential == 1)
        .count();
    thread::sleep(Duration::from_millis(200));
    stop.store(true, Ordering::SeqCst);
    let rejected: i32 = handles.into_iter().map(|h| h.join().unwrap()).sum();

    let final_cred1 = log
        .read(0, usize::MAX)
        .unwrap()
        .iter()
        .filter(|b| b.credential == 1)
        .count();
    assert_eq!(
        final_cred1, at_revoke,
        "no credential-1 commit after revoke"
    );
    assert!(rejected > 0, "writers must observe Rejected after revoke");
    assert!(final_cred1 > 0, "credential-1 committed before revoke");
    common::cleanup(&dir);
}

/// Takes long to decide, so that the writer is almost always inside a group.
struct SlowGuard;

impl CommitGuard for SlowGuard {
    fn allow(&self, _: TenantId, _: CredentialId, _: u64) -> Result<bool> {
        thread::sleep(Duration::from_millis(20));
        Ok(true)
    }
}

#[test]
fn excluding_commits_is_bounded_and_not_starved_by_traffic() {
    let dir = common::temp_dir("exclude");
    let opts = OpenOptions {
        commit_guard: Arc::new(SlowGuard),
        // One request per group, so that the queue never runs empty.
        group_max_requests: 1,
        ..OpenOptions::default()
    };
    let log = Arc::new(common::open_with(&dir, "x", &opts));
    let wait = Duration::from_millis(250);
    let exclude = |wait| log.exclude_commits(Instant::now() + wait);

    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..3)
        .map(|_| {
            let (log, stop) = (log.clone(), stop.clone());
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    log.append(batch_with_cred(1, 1)).unwrap();
                }
            })
        })
        .collect();
    thread::sleep(Duration::from_millis(50));
    for round in 0..10 {
        let excluded = exclude(wait).unwrap_or_else(|| panic!("starved in round {round}"));
        // Nothing commits meanwhile.
        let committed = log.stats().committed;
        thread::sleep(Duration::from_millis(5));
        assert_eq!(log.stats().committed, committed);
        drop(excluded);
        thread::sleep(Duration::from_millis(30));
    }
    stop.store(true, Ordering::SeqCst);
    writers.into_iter().for_each(|w| w.join().unwrap());

    // A commit side that does not end costs the bounded wait and no more, and
    // the log is usable afterwards.
    let busy = log.commit_barrier();
    let start = Instant::now();
    assert!(exclude(wait).is_none());
    assert!(start.elapsed() >= wait && start.elapsed() < 8 * wait);
    drop(busy);
    assert!(exclude(Duration::ZERO).is_some());
    log.append(batch_with_cred(1, 1)).unwrap();
    common::cleanup(&dir);
}

#[test]
fn a_waiting_commit_goes_before_the_next_exclusion() {
    let dir = common::temp_dir("turns");
    let log = Arc::new(common::open_with(&dir, "t", &OpenOptions::default()));
    let exclude = || log.exclude_commits(Instant::now() + Duration::from_secs(5));
    let mut excluded = exclude().unwrap();
    for round in 0..20 {
        let committed = log.stats().committed;
        let waiting = {
            let log = log.clone();
            thread::spawn(move || log.append(batch_with_cred(1, 1)).unwrap())
        };
        thread::sleep(Duration::from_millis(20));
        assert_eq!(log.stats().committed, committed);
        // Straight on to the next one, as a queue of changes would.
        drop(excluded);
        excluded = exclude().unwrap();
        assert!(log.stats().committed > committed, "overtaken in {round}");
        waiting.join().unwrap();
    }
    drop(excluded);
    common::cleanup(&dir);
}

#[test]
fn scoped_hold_retains_only_target_credential() {
    let dir = common::temp_dir("scopedhold");
    let log = common::open(&dir, "s");
    // Interleaved credentials: positions 1,3 = credential 1; 2,4 = credential 2.
    log.append(batch_with_cred(1, 1)).unwrap();
    log.append(batch_with_cred(1, 2)).unwrap();
    log.append(batch_with_cred(1, 1)).unwrap();
    log.append(batch_with_cred(1, 2)).unwrap();

    // Hold only (tenant 1, credential 1): 2 rows.
    assert_eq!(log.hold(1, 1, 4).unwrap(), 2);

    // Retire all: only credential-2 rows are retired; credential-1 held.
    assert_eq!(log.retire(4).unwrap(), 2);
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 2);
    assert!(got
        .iter()
        .all(|b| b.credential == 1 && b.state == BatchState::Held));
    common::cleanup(&dir);
}
// ---------------------------------------------------------------------------
// Reopen after scoped hold + retirement: the I3 flow must reopen, not Corrupt.
// ---------------------------------------------------------------------------

/// H1: credentials 1,2,1,2 interleaved; `hold(1,1,4)`; `retire(4)`.
/// Retained tenant_seq {1,3} (held) with gaps 2,4 retired — a legitimate hold.
#[test]
fn reopen_after_interleaved_hold_and_retire() {
    let dir = common::temp_dir("h1");
    let log = common::open(&dir, "h1");
    for (cred, tag) in [(1u64, 0xA1u8), (2, 0xA2), (1, 0xA3), (2, 0xA4)] {
        log.append(tagged(1, cred, tag)).unwrap();
    }
    assert_eq!(log.hold(1, 1, 4).unwrap(), 2);
    assert_eq!(log.retire(4).unwrap(), 2);
    drop(log);

    let log = reopen(&dir, "h1");
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 2, "held rows must survive reopen");
    assert!(got.iter().all(|b| b.state == BatchState::Held));
    let seqs: Vec<i64> = got.iter().map(|b| b.tenant_seq).collect();
    assert_eq!(seqs, vec![1, 3], "interleaved hold must reopen with gaps");
    assert!(got.iter().any(|b| b.payload == vec![0xA1; 16]));
    assert!(got.iter().any(|b| b.payload == vec![0xA3; 16]));
    let ts = log.tenant_stats(1).unwrap();
    assert_eq!(ts.tenant_seq, 4, "high-water preserved across retirement");
    assert_eq!(ts.bytes, 32, "held bytes remain charged");
    assert_eq!(ts.batches, 2);
    common::cleanup(&dir);
}

/// H2: one credential, hold seq 1-2, retire 3-4, append seq 5.
#[test]
fn reopen_after_hold_prefix_retire_append() {
    let dir = common::temp_dir("h2");
    let log = common::open(&dir, "h2");
    for tag in [0xB1u8, 0xB2, 0xB3, 0xB4] {
        log.append(tagged(1, 1, tag)).unwrap();
    }
    assert_eq!(log.hold(1, 1, 2).unwrap(), 2);
    assert_eq!(log.retire(4).unwrap(), 2);
    log.append(tagged(1, 1, 0xB5)).unwrap();
    drop(log);

    let log = reopen(&dir, "h2");
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 3, "held 1,2 plus pending 5");
    let held: Vec<i64> = got
        .iter()
        .filter(|b| b.state == BatchState::Held)
        .map(|b| b.tenant_seq)
        .collect();
    let pending: Vec<i64> = got
        .iter()
        .filter(|b| b.state == BatchState::Pending)
        .map(|b| b.tenant_seq)
        .collect();
    assert_eq!(held, vec![1, 2]);
    assert_eq!(pending, vec![5]);
    assert_eq!(log.tenant_stats(1).unwrap().tenant_seq, 5);
    assert_eq!(log.tenant_stats(1).unwrap().bytes, 48);
    common::cleanup(&dir);
}

/// H3: hold the earliest record (seq 1), retire the rest (seq 2-3).
/// The held newest-surviving record sits below the high-water with no pending.
#[test]
fn reopen_after_hold_newest_record_then_retire() {
    let dir = common::temp_dir("h3");
    let log = common::open(&dir, "h3");
    for tag in [0xC1u8, 0xC2, 0xC3] {
        log.append(tagged(1, 1, tag)).unwrap();
    }
    assert_eq!(log.hold(1, 1, 1).unwrap(), 1);
    assert_eq!(log.retire(3).unwrap(), 2);
    drop(log);

    let log = reopen(&dir, "h3");
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].tenant_seq, 1);
    assert_eq!(got[0].payload, vec![0xC1; 16]);
    assert_eq!(got[0].state, BatchState::Held);
    assert_eq!(log.tenant_stats(1).unwrap().tenant_seq, 3);
    assert_eq!(log.tenant_stats(1).unwrap().bytes, 16);
    common::cleanup(&dir);
}

/// H4: plain retirement (no holds) reopens with nothing retained.
#[test]
fn reopen_after_plain_retirement() {
    let dir = common::temp_dir("h4");
    let log = common::open(&dir, "h4");
    for tag in [0xD1u8, 0xD2, 0xD3] {
        log.append(tagged(1, 1, tag)).unwrap();
    }
    assert_eq!(log.retire(3).unwrap(), 3);
    drop(log);

    let log = reopen(&dir, "h4");
    assert!(log.read(0, usize::MAX).unwrap().is_empty());
    let ts = log.tenant_stats(1).unwrap();
    assert_eq!(
        ts.tenant_seq, 3,
        "sequence preserved across full retirement"
    );
    assert_eq!(ts.bytes, 0, "bytes fully reclaimed");
    common::cleanup(&dir);
}

/// Interleaved credentials held WITHOUT retirement: held rows sit between
/// pending rows and the sequence range must still reopen.
#[test]
fn reopen_after_interleaved_hold_without_retire() {
    let dir = common::temp_dir("h5");
    let log = common::open(&dir, "h5");
    for (cred, tag) in [(1u64, 0xE1u8), (2, 0xE2), (1, 0xE3), (2, 0xE4)] {
        log.append(tagged(1, cred, tag)).unwrap();
    }
    assert_eq!(log.hold(1, 1, 4).unwrap(), 2);
    drop(log);

    let log = reopen(&dir, "h5");
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 4);
    let states: Vec<BatchState> = got.iter().map(|b| b.state).collect();
    assert_eq!(
        states,
        vec![
            BatchState::Held,
            BatchState::Pending,
            BatchState::Held,
            BatchState::Pending,
        ],
        "held rows may interleave with pending rows"
    );
    common::cleanup(&dir);
}

/// Partial retirement leaves a pending-held-pending shape (held seq 2 between
/// retired seq 1 and pending seq 3): the pending range [3,3] is covered.
#[test]
fn reopen_after_partial_retire_pending_held_pending() {
    let dir = common::temp_dir("h6");
    let log = common::open(&dir, "h6");
    log.append(tagged(1, 1, 0xF1)).unwrap();
    log.append(tagged(1, 2, 0xF2)).unwrap();
    log.append(tagged(1, 1, 0xF3)).unwrap();
    assert_eq!(log.hold(1, 2, 2).unwrap(), 1);
    assert_eq!(log.retire(1).unwrap(), 1);
    drop(log);

    let log = reopen(&dir, "h6");
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].tenant_seq, 2);
    assert_eq!(got[0].state, BatchState::Held);
    assert_eq!(got[1].tenant_seq, 3);
    assert_eq!(got[1].state, BatchState::Pending);
    common::cleanup(&dir);
}

/// Held-newest: hold only the newest record; the older pending record and the
/// held newest record must reopen with the range [1,2] covered.
#[test]
fn reopen_after_hold_newest_record_no_retire() {
    let dir = common::temp_dir("h7");
    let log = common::open(&dir, "h7");
    log.append(tagged(1, 1, 0x11)).unwrap();
    log.append(tagged(1, 2, 0x12)).unwrap();
    assert_eq!(log.hold(1, 2, 2).unwrap(), 1);
    drop(log);

    let log = reopen(&dir, "h7");
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].tenant_seq, 1);
    assert_eq!(got[0].state, BatchState::Pending);
    assert_eq!(got[1].tenant_seq, 2);
    assert_eq!(got[1].state, BatchState::Held);
    common::cleanup(&dir);
}

/// After hold+retire, further appends and a reopen keep positions monotonic.
#[test]
fn reopen_append_after_hold_and_retire() {
    let dir = common::temp_dir("h8");
    let log = common::open(&dir, "h8");
    for (cred, tag) in [(1u64, 0x21u8), (2, 0x22), (1, 0x23), (2, 0x24)] {
        log.append(tagged(1, cred, tag)).unwrap();
    }
    assert_eq!(log.hold(1, 1, 4).unwrap(), 2);
    assert_eq!(log.retire(4).unwrap(), 2);
    let a = log.append(tagged(1, 1, 0x25)).unwrap();
    assert!(a.position > 4, "new position must exceed retired positions");
    drop(log);

    let log = reopen(&dir, "h8");
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 3, "held 1,3 plus pending 5");
    let b = log.append(tagged(1, 1, 0x26)).unwrap();
    assert!(
        b.position > a.position,
        "positions stay monotonic across reopen"
    );
    common::cleanup(&dir);
}

/// Multiple tenants: one tenant held+retired, the other untouched; each
/// tenant's sequence and charging are independent and must reopen.
#[test]
fn reopen_multiple_tenants_hold_and_retire() {
    let dir = common::temp_dir("h9");
    let log = common::open(&dir, "h9");
    // Tenant 1 occupies positions 1-4.
    for (cred, tag) in [(1u64, 0x31u8), (2, 0x32), (1, 0x33), (2, 0x34)] {
        log.append(tagged(1, cred, tag)).unwrap();
    }
    // Tenant 2 occupies positions 5-8.
    for tag in [0x41u8, 0x42, 0x43, 0x44] {
        log.append(tagged(2, 1, tag)).unwrap();
    }
    assert_eq!(log.hold(1, 1, 4).unwrap(), 2);
    assert_eq!(
        log.retire(4).unwrap(),
        2,
        "retire only touches positions <= 4"
    );
    drop(log);

    let log = reopen(&dir, "h9");
    let t1 = log.tenant_stats(1).unwrap();
    assert_eq!(t1.tenant_seq, 4);
    assert_eq!(t1.bytes, 32);
    assert_eq!(t1.batches, 2);
    let t2 = log.tenant_stats(2).unwrap();
    assert_eq!(t2.tenant_seq, 4, "tenant 2 untouched");
    assert_eq!(t2.bytes, 64);
    assert_eq!(t2.batches, 4);
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 6, "2 held (tenant 1) + 4 pending (tenant 2)");
    assert!(got
        .iter()
        .filter(|b| b.tenant == 1)
        .all(|b| b.state == BatchState::Held));
    assert!(got
        .iter()
        .filter(|b| b.tenant == 2)
        .all(|b| b.state == BatchState::Pending));
    common::cleanup(&dir);
}
