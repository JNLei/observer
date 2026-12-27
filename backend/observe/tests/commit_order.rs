//! Order of authority changes and log commits (M3, ADR-026): a change made
//! through `App::order_change` never falls between a batch's final authorization
//! check and its commit. No route makes such a change yet, so the tests call the
//! function and write the change themselves.

mod common;

use common::*;
use observer_ingest_log::{Batch, BatchState, ErrorKind, IngestLog, SqliteLog};
use observer_observe::authority::Capture;
use observer_observe::ingest::{Affects, App, ORDER_WAIT};
use observer_observe::{Config, Error};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

/// Long enough never to run out in a test that expects success.
const PLENTY: Duration = Duration::from_secs(8);
const DISABLE: &str = "UPDATE principals SET disabled_at=1 WHERE kind='service_account'";
const CAPTURE: &str = "UPDATE tenants SET capture=0";

/// One signal of the test matrix.
#[derive(Clone, Copy, Debug)]
struct Lane {
    spans: bool,
    affects: Affects,
    withdraw: &'static str,
}

const LANES: [Lane; 2] = [
    Lane {
        spans: false,
        affects: Affects::Logs,
        withdraw: "DELETE FROM grants WHERE resource='logs'",
    },
    Lane {
        spans: true,
        affects: Affects::Spans,
        withdraw: "DELETE FROM grants WHERE resource='spans'",
    },
];

impl Lane {
    fn log(self, app: &App) -> &Arc<SqliteLog> {
        if self.spans {
            app.spans()
        } else {
            app.logs()
        }
    }

    fn post(self, port: u16, token: &str) -> u16 {
        if self.spans {
            post_spans(port, token, traces_request(vec![make_span(1)], vec![])).status
        } else {
            post_logs(port, token, logs_request(vec![make_log(1)], vec![])).status
        }
    }
}

fn apply(app: &App, affects: Affects, wait: Duration, sql: &str) -> Result<(), Error> {
    app.order_change(affects, wait, |db| Ok(db.execute_batch(sql)?))
}

/// Everything a refused change could have touched.
fn policy(dir: &Path) -> Vec<String> {
    let conn = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT 'tenant '||id||' '||policy_version||' '||capture FROM tenants
             UNION ALL SELECT 'grant '||id FROM grants
             UNION ALL SELECT 'principal '||id||' '||COALESCE(disabled_at,'-') FROM principals
             UNION ALL SELECT 'credential '||id||' '||COALESCE(revoked_ns,'-') FROM credentials
             ORDER BY 1",
        )
        .unwrap();
    let rows = stmt.query_map([], |r| r.get(0)).unwrap();
    rows.map(Result::unwrap).collect()
}

fn stored(log: &SqliteLog) -> Vec<BatchState> {
    let batches = log.read(1, usize::MAX).unwrap();
    batches.iter().map(|b| b.state).collect()
}

/// A batch authorized under the current policy.
fn batch(app: &App, p: &Provisioned) -> Batch {
    let key = observer_observe::Key::from_token(&p.token).unwrap();
    let grant = app.authority().authorize_status(&key).unwrap();
    Batch {
        tenant: grant.tenant_id,
        credential: grant.credential_id,
        policy_version: grant.policy_version,
        n: 1,
        payload: vec![1, 2, 3, 4],
    }
}

/// The change comes first: a batch authorized earlier but not yet checked waits
/// for it and is then decided under it.
#[test]
fn a_batch_waiting_behind_a_change_is_decided_under_it() {
    for lane in LANES {
        for (change, affects, unrelated) in [
            (lane.withdraw, lane.affects, false),
            (DISABLE, Affects::Both, false),
            (CAPTURE, Affects::Both, false),
            // Unrelated: the batch waits, but is not refused.
            (
                "DELETE FROM grants WHERE resource='status'",
                lane.affects,
                true,
            ),
        ] {
            let dir = TempDir::new();
            let p = provision(&dir.0, Capture::Full);
            let app = App::open(&dir.0, Config::default()).unwrap();
            let batch = batch(&app, &p);
            let log = lane.log(&app).clone();
            let (tx, rx) = mpsc::channel();
            app.order_change(affects, PLENTY, |db| {
                std::thread::spawn(move || tx.send(log.append(batch)).unwrap());
                let early = rx.recv_timeout(Duration::from_millis(100));
                assert!(early.is_err(), "committed during the change: {early:?}");
                Ok(db.execute_batch(change)?)
            })
            .unwrap();
            let result = rx.recv_timeout(PLENTY).expect("append never answered");
            if unrelated {
                result.unwrap();
            } else {
                assert_eq!(result.unwrap_err().kind, ErrorKind::Rejected, "{change}");
            }
            let expected = usize::from(unrelated);
            assert_eq!(stored(lane.log(&app)).len(), expected, "{lane:?} {change}");
        }
    }
}

/// A stalled writer costs a change its bounded wait, and the other signal at most
/// that. Nothing has changed when the wait is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_signal_delays_others_only_within_the_bound() {
    for lane in LANES {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let (port, app) = spawn(&dir.0, Config::default()).await;
        let other = LANES[usize::from(!lane.spans)];
        let before = policy(&dir.0);
        let stall = lane.log(&app).revoke_barrier();

        let start = Instant::now();
        for (affects, change) in [(lane.affects, lane.withdraw), (Affects::Both, DISABLE)] {
            let lost = apply(&app, affects, ORDER_WAIT, change);
            assert_eq!(lost, Err(Error::Unavailable));
        }
        let took = start.elapsed();
        assert!(took >= 2 * ORDER_WAIT && took < 8 * ORDER_WAIT, "{took:?}");
        assert_eq!(policy(&dir.0), before);

        // The other signal commits while changes keep losing their wait, and a
        // change that affects only it does not wait for the stalled one.
        let waiting = {
            let app = app.clone();
            std::thread::spawn(move || apply(&app, Affects::Both, ORDER_WAIT, DISABLE))
        };
        let start = Instant::now();
        assert_eq!(other.post(port, &p.token), 200);
        assert!(start.elapsed() < Duration::from_secs(2));
        assert_eq!(waiting.join().unwrap(), Err(Error::Unavailable));
        assert_eq!(policy(&dir.0), before);
        apply(&app, other.affects, ORDER_WAIT, other.withdraw).unwrap();
        assert_eq!(other.post(port, &p.token), 403);

        // Once the writer moves again, so do its commits and the change.
        drop(stall);
        assert_eq!(lane.post(port, &p.token), 200);
        apply(&app, lane.affects, ORDER_WAIT, lane.withdraw).unwrap();
        assert_eq!(lane.post(port, &p.token), 403);
    }
}

/// Changes to both signals keep coming while spans is stalled, each shutting logs
/// for its whole wait. A log commit that is already waiting goes before the next.
#[test]
fn successive_changes_do_not_overtake_a_waiting_commit() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let app = Arc::new(App::open(&dir.0, Config::default()).unwrap());
    let before = policy(&dir.0);
    let batch = batch(&app, &p);
    let stall = app.spans().revoke_barrier();
    let finished = Arc::new(AtomicUsize::new(0));
    let (started, first) = mpsc::channel();
    let changes = {
        let (app, finished) = (app.clone(), finished.clone());
        std::thread::spawn(move || {
            started.send(()).unwrap();
            for _ in 0..6 {
                let lost = apply(&app, Affects::Both, ORDER_WAIT, DISABLE);
                assert_eq!(lost, Err(Error::Unavailable));
                finished.fetch_add(1, Ordering::SeqCst);
            }
        })
    };
    first.recv().unwrap();
    std::thread::sleep(ORDER_WAIT / 4);
    app.logs().append(batch).unwrap();
    let passed = finished.load(Ordering::SeqCst);
    // The one in progress when it arrived; one more only if this thread is slow.
    assert!(passed <= 2, "waited for {passed} changes");
    changes.join().unwrap();
    assert_eq!(policy(&dir.0), before);
    drop(stall);
}

/// One change at a time: another is refused at once, without waiting or running.
/// Revoking a credential does not count, and takes effect meanwhile.
#[test]
fn concurrent_changes_are_refused_and_revocation_is_not() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let app = Arc::new(App::open(&dir.0, Config::default()).unwrap());
    let start = Instant::now();
    app.order_change(Affects::Logs, PLENTY, |_| {
        let second = app.order_change(Affects::Spans, PLENTY, |_| -> Result<(), Error> {
            panic!("ran beside another change")
        });
        assert_eq!(second, Err(Error::Unavailable));
        Ok(())
    })
    .unwrap();
    assert!(start.elapsed() < PLENTY / 2);

    let stall = app.spans().revoke_barrier();
    let change = {
        let app = app.clone();
        std::thread::spawn(move || apply(&app, Affects::Both, PLENTY, CAPTURE))
    };
    std::thread::sleep(Duration::from_millis(50));
    let revoke = {
        let app = app.clone();
        let owner = observer_observe::Key::from_token(&p.owner_token).unwrap();
        std::thread::spawn(move || app.revoke_and_hold(&owner, &p.tenant, &p.credential_id))
    };
    let key = observer_observe::Key::from_token(&p.token).unwrap();
    while app.authority().authorize_status(&key).is_ok() {
        assert!(start.elapsed() < PLENTY, "revocation waited for the change");
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(!change.is_finished());
    drop(stall);
    change.join().unwrap().unwrap();
    revoke.join().unwrap().unwrap();
    // Both gave their turn back.
    apply(&app, Affects::Both, ORDER_WAIT, DISABLE).unwrap();
}

/// An authority that cannot be written refuses the change, and does not leave the
/// signals shut.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unavailable_authority_changes_nothing() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, Config::default()).await;
    let before = policy(&dir.0);
    let lock = rusqlite::Connection::open(dir.0.join("authority.sqlite")).unwrap();
    lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let refused = apply(&app, Affects::Both, ORDER_WAIT, DISABLE);
    assert_eq!(refused, Err(Error::Unavailable));
    for lane in LANES {
        assert_eq!(lane.post(port, &p.token), 503);
    }
    lock.execute_batch("COMMIT").unwrap();

    // A change that fails part way is rolled back whole, and one that is refused
    // by its own authorization says so.
    let half = format!("{DISABLE}; UPDATE tenants SET policy_version=0");
    let failed = apply(&app, Affects::Both, ORDER_WAIT, &half);
    assert_eq!(failed, Err(Error::Unavailable));
    let denied = app.order_change(Affects::Both, ORDER_WAIT, |db| {
        db.execute_batch(DISABLE)?;
        Err::<(), _>(Error::Denied)
    });
    assert_eq!(denied, Err(Error::Denied));
    assert_eq!(policy(&dir.0), before);
    for lane in LANES {
        assert_eq!(lane.post(port, &p.token), 200);
        assert_eq!(stored(lane.log(&app)).len(), 1, "only the accepted batch");
    }
}

/// After a restart the change is still in force. Batches accepted before it stay
/// deliverable when only a grant went, and are held when the account was disabled
/// but the process ended before holding them.
#[test]
fn a_restart_keeps_the_change_and_repairs_holds() {
    for (change, state) in [
        (LANES[0].withdraw, BatchState::Pending),
        (DISABLE, BatchState::Held),
    ] {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);
        let app = App::open(&dir.0, Config::default()).unwrap();
        for lane in LANES {
            lane.log(&app).append(batch(&app, &p)).unwrap();
        }
        apply(&app, Affects::Both, ORDER_WAIT, change).unwrap();
        // The function returned with nothing locked: a hold can follow at once.
        assert_eq!(app.logs().hold_authority(99, 99).unwrap(), 0);
        let after = policy(&dir.0);
        drop(app);

        let app = App::open(&dir.0, Config::default()).unwrap();
        assert_eq!(policy(&dir.0), after);
        for lane in LANES {
            assert_eq!(stored(lane.log(&app)), [state], "{change}");
        }
        let key = observer_observe::Key::from_token(&p.token).unwrap();
        let logs = app
            .authority()
            .authorize(&key, observer_observe::Action::IngestLogs);
        assert!(logs.is_err());
    }
}

/// The commit comes first: paused after its check and before COMMIT, it keeps the
/// change waiting. Losing that wait changes nothing; outlasting it orders the
/// change after the batch, which stays accepted.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_waits_for_a_checked_batch_to_commit() {
    use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};

    for lane in LANES {
        let (dir, marks) = (TempDir::new(), TempDir::new());
        std::fs::create_dir_all(&marks.0).unwrap();
        let p = provision(&dir.0, Capture::Full);
        let pause = FailpointConfig::at(Failpoint::BeforeCommit, 1)
            .with_barrier(marks.0.clone())
            .releasable();
        let (logs, spans) = if lane.spans {
            (None, Some(pause))
        } else {
            (Some(pause), None)
        };
        let app = App::open_with_failpoint(&dir.0, Config::default(), logs, spans).unwrap();
        let app = Arc::new(app);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(observer_observe::ingest::serve(listener, app.clone()));

        let before = policy(&dir.0);
        let token = p.token.clone();
        let request = std::thread::spawn(move || lane.post(port, &token));
        let until = Instant::now() + Duration::from_secs(5);
        while !marks.0.join("before_commit.reached").exists() {
            assert!(Instant::now() < until, "the batch never reached COMMIT");
            std::thread::sleep(Duration::from_millis(1));
        }

        for (affects, change) in [
            (lane.affects, lane.withdraw),
            (Affects::Both, DISABLE),
            (Affects::Both, CAPTURE),
        ] {
            let lost = apply(&app, affects, Duration::from_millis(50), change);
            assert_eq!(lost, Err(Error::Unavailable), "{change}");
        }
        assert_eq!(policy(&dir.0), before);

        let patient = {
            let app = app.clone();
            std::thread::spawn(move || {
                apply(&app, lane.affects, PLENTY, lane.withdraw).map(|()| {
                    // Seen on return, before anything else can commit it.
                    stored(lane.log(&app)).len()
                })
            })
        };
        std::thread::sleep(Duration::from_millis(100));
        assert!(!patient.is_finished());
        assert_eq!(policy(&dir.0), before, "no change while the commit is open");
        std::fs::write(marks.0.join("before_commit.release"), b"").unwrap();

        assert_eq!(patient.join().unwrap(), Ok(1), "{lane:?}");
        assert_eq!(request.join().unwrap(), 200);
        assert_eq!(lane.post(port, &p.token), 403);
        assert_eq!(stored(lane.log(&app)), [BatchState::Pending]);
    }
}
