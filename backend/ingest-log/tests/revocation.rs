//! I3 revocation seam tests: commit guard, revocation barrier and scoped hold.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use observer_ingest_log::{
    Batch, BatchState, CommitGuard, CredentialId, ErrorKind, IngestLog, OpenOptions, Result,
    TenantId,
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

/// Guard that bars credential 1 once `revoked` is set.
struct CredentialGuard {
    revoked: AtomicBool,
}

impl CommitGuard for CredentialGuard {
    fn allow(&self, _tenant: TenantId, credential: CredentialId) -> Result<bool> {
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
