//! Changing a service account's grants (M3, ADR-026), through the internal
//! `App::change_grants`. No route calls it and nobody is given `change:grants`,
//! so the tests write that grant to the authority database themselves.

mod common;

use common::*;
use observer_ingest_log::{Batch, BatchState, ErrorKind, IngestLog, SqliteLog};
use observer_observe::authority::AccountPermission::{self, *};
use observer_observe::authority::{Capture, GrantChange};
use observer_observe::ingest::App;
use observer_observe::{Action, Config, CredentialConfig, Error, Key, TenantConfig};
use std::path::Path;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

const OWNER: &str = "(SELECT id FROM principals WHERE first_owner=1)";

fn sql(dir: &Path, statement: &str) {
    let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    db.execute_batch(statement).unwrap();
}

/// One text value per row.
fn column(dir: &Path, query: &str) -> Vec<String> {
    let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    let mut stmt = db.prepare(query).unwrap();
    let rows = stmt.query_map([], |r| r.get(0)).unwrap();
    rows.map(Result::unwrap).collect()
}

/// Everything a refused change could have touched.
fn state(dir: &Path) -> Vec<String> {
    column(
        dir,
        "SELECT 'tenant '||id||' '||policy_version||' '||capture FROM tenants
         UNION ALL SELECT 'grant '||id||' '||principal_id||' '||COALESCE(tenant_id,'-')
             ||' '||action||' '||resource FROM grants
         UNION ALL SELECT 'principal '||id||' '||COALESCE(disabled_at,'-') FROM principals
         UNION ALL SELECT 'credential '||id||' '||COALESCE(revoked_ns,'-')||ingest_logs
             ||ingest_spans FROM credentials
         ORDER BY 1",
    )
}

fn allow(dir: &Path, tenant: &str) {
    sql(
        dir,
        &format!(
            "INSERT INTO grants(principal_id,tenant_id,action,resource)
             SELECT {OWNER},id,'change','grants' FROM tenants WHERE name='{tenant}'"
        ),
    );
}

struct Fixture {
    dir: TempDir,
    p: Provisioned,
    owner: Key,
    tenant: String,
    account: String,
}

/// Tenant alpha with service account `svc`, which holds all three permissions.
/// The owner also gets `change:grants`, which a real installation gives nobody.
fn fixture() -> Fixture {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    allow(&dir.0, "alpha");
    Fixture {
        owner: Key::from_token(&p.owner_token).unwrap(),
        tenant: tenant_id(&dir.0, "alpha"),
        account: account_id(&dir.0, "alpha"),
        dir,
        p,
    }
}

fn tenant_id(dir: &Path, name: &str) -> String {
    let query = format!("SELECT public_id FROM tenants WHERE name='{name}'");
    column(dir, &query).remove(0)
}

fn account_id(dir: &Path, tenant: &str) -> String {
    let query = format!(
        "SELECT p.public_id FROM principals p JOIN tenants t ON t.id=p.tenant_id
         WHERE t.name='{tenant}' AND p.name='svc'"
    );
    column(dir, &query).remove(0)
}

fn change(
    expected_revision: i64,
    add: &[AccountPermission],
    remove: &[AccountPermission],
) -> GrantChange {
    GrantChange {
        expected_revision,
        add: add.to_vec(),
        remove: remove.to_vec(),
    }
}

impl Fixture {
    fn open(&self) -> Arc<App> {
        Arc::new(App::open(&self.dir.0, Config::default()).unwrap())
    }

    fn state(&self) -> Vec<String> {
        state(&self.dir.0)
    }

    fn revision(&self) -> i64 {
        let query = "SELECT ''||policy_version FROM tenants WHERE name='alpha'";
        column(&self.dir.0, query)[0].parse().unwrap()
    }

    /// What `svc` holds, as resources in alphabetical order.
    fn held(&self) -> String {
        let query = "SELECT g.resource FROM grants g JOIN principals p ON p.id=g.principal_id
             JOIN tenants t ON t.id=p.tenant_id WHERE t.name='alpha' ORDER BY 1";
        column(&self.dir.0, query).join(" ")
    }

    fn apply(&self, app: &App, change: &GrantChange) -> Result<i64, Error> {
        app.change_grants(&self.owner, &self.tenant, &self.account, change)
    }

    fn batch(&self, app: &App) -> Batch {
        let key = Key::from_token(&self.p.token).unwrap();
        let grant = app.authority().authorize_status(&key).unwrap();
        Batch {
            tenant: grant.tenant_id,
            credential: grant.credential_id,
            policy_version: grant.policy_version,
            n: 1,
            payload: vec![1, 2, 3, 4],
        }
    }
}

const LANES: [(AccountPermission, bool); 2] = [(IngestLogs, false), (IngestSpans, true)];

fn lane(app: &App, spans: bool) -> &Arc<SqliteLog> {
    if spans {
        app.spans()
    } else {
        app.logs()
    }
}

fn post(port: u16, token: &str, spans: bool) -> u16 {
    if spans {
        post_spans(port, token, traces_request(vec![make_span(1)], vec![])).status
    } else {
        post_logs(port, token, logs_request(vec![make_log(1)], vec![])).status
    }
}

fn stored(log: &SqliteLog) -> Vec<BatchState> {
    let batches = log.read(1, usize::MAX).unwrap();
    batches.iter().map(|b| b.state).collect()
}

/// Withdrawing one signal stops only that one, giving it back restores it, and
/// what was accepted before stays deliverable, also after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_signal_is_withdrawn_and_given_back_alone() {
    for (permission, spans) in LANES {
        let f = fixture();
        let (port, app) = spawn(&f.dir.0, Config::default()).await;
        let token = &f.p.token;
        assert_eq!(
            [post(port, token, spans), post(port, token, !spans)],
            [200; 2]
        );

        let first = f.revision();
        let second = f.apply(&app, &change(first, &[], &[permission])).unwrap();
        assert!(second > first);
        assert_eq!(second, f.revision());
        assert_eq!(post(port, token, spans), 403);
        assert_eq!(post(port, token, !spans), 200);
        assert_eq!(stored(lane(&app, spans)), [BatchState::Pending]);

        let third = f.apply(&app, &change(second, &[permission], &[])).unwrap();
        assert!(third > second);
        assert_eq!(post(port, token, spans), 200);

        // Several permissions change together or not at all.
        let swap = change(third, &[], &[IngestLogs, IngestSpans, ReadStatus]);
        let fourth = f.apply(&app, &swap).unwrap();
        assert!(fourth > third);
        assert_eq!(f.held(), "");
        assert_eq!(
            [post(port, token, spans), post(port, token, !spans)],
            [403; 2]
        );
        let last = f.apply(&app, &change(fourth, &[ReadStatus], &[])).unwrap();
        assert_eq!((f.held().as_str(), f.revision()), ("status", last));
    }
}

#[test]
fn a_restart_keeps_the_change_and_accepted_batches() {
    let f = fixture();
    let app = f.open();
    for (_, spans) in LANES {
        lane(&app, spans).append(f.batch(&app)).unwrap();
    }
    let both = change(f.revision(), &[], &[IngestLogs, IngestSpans]);
    let revision = f.apply(&app, &both).unwrap();
    let after = f.state();
    drop(app);

    let app = f.open();
    assert_eq!(f.state(), after);
    let key = Key::from_token(&f.p.token).unwrap();
    for (action, spans) in [(Action::IngestLogs, false), (Action::IngestSpans, true)] {
        assert_eq!(stored(lane(&app, spans)), [BatchState::Pending]);
        let refused = app.authority().authorize(&key, action);
        assert_eq!(refused.unwrap_err(), Error::Denied);
    }
    // The old revision stays stale, and the returned one is current.
    assert_eq!(f.apply(&app, &both), Err(Error::Conflict));
    let next = f.apply(&app, &change(revision, &[IngestLogs], &[]));
    assert!(next.unwrap() > revision);

    // Revoking the credential still holds what was accepted.
    let id = &f.p.credential_id;
    assert_eq!(app.revoke_and_hold(&f.owner, "alpha", id), Ok(2));
    for (_, spans) in LANES {
        assert_eq!(stored(lane(&app, spans)), [BatchState::Held]);
    }
}

/// A caller needs `change:grants` on that very tenant. Everything it may not
/// reach looks like something that does not exist.
#[test]
fn only_an_explicit_grant_reaches_a_tenants_own_accounts() {
    let f = fixture();
    let dir = &f.dir.0;
    let app = f.open();
    let auth = app.authority();
    let bravo = TenantConfig {
        tenant: "bravo".into(),
        capture: Capture::Full,
    };
    auth.create_tenant(&f.owner, bravo).unwrap();
    let spec = || CredentialConfig {
        service: "svc".into(),
        permissions: vec![Action::IngestLogs, Action::IngestSpans],
    };
    auth.issue(&f.owner, "bravo", spec()).unwrap();
    let (bravo, other) = (tenant_id(dir, "bravo"), account_id(dir, "bravo"));
    let owner = column(dir, "SELECT public_id FROM principals WHERE first_owner=1").remove(0);
    let bravo_revision = "SELECT ''||policy_version FROM tenants WHERE name='bravo'";
    let bravo_revision = column(dir, bravo_revision)[0].parse().unwrap();
    let before = f.state();
    let nothing = "0".repeat(32);
    let alpha = &f.tenant;

    for revision in [f.revision(), bravo_revision, 0] {
        for wanted in [
            change(revision, &[], &[IngestLogs]),
            change(revision, &[], &[ReadStatus]),
        ] {
            for (tenant, account) in [
                // The creator of bravo manages it, but was not given this.
                (&bravo, &other),
                (&nothing, &other),
                // Another tenant's account, a human, and no account at all.
                (alpha, &other),
                (&bravo, &f.account),
                (alpha, &owner),
                (alpha, &nothing),
                // Names are not identifiers.
                (&"alpha".to_string(), &f.account),
                (alpha, &"svc".to_string()),
            ] {
                let refused = app.change_grants(&f.owner, tenant, account, &wanted);
                assert_eq!(refused, Err(Error::Missing), "{tenant} {account}");
            }
        }
    }
    // A credential manages nothing, whatever its account was given.
    let wanted = change(f.revision(), &[], &[IngestLogs]);
    for token in [&f.p.token, &"0".repeat(64)] {
        let key = Key::from_token(token).unwrap();
        let refused = app.change_grants(&key, alpha, &f.account, &wanted);
        assert_eq!(refused, Err(Error::Denied));
    }
    assert_eq!(f.state(), before);

    // A disabled owner, or one whose grant was withdrawn, is refused at once.
    sql(
        dir,
        "UPDATE principals SET disabled_at=1 WHERE first_owner=1",
    );
    assert_eq!(f.apply(&app, &wanted), Err(Error::Denied));
    sql(
        dir,
        "UPDATE principals SET disabled_at=NULL WHERE first_owner=1",
    );
    sql(dir, "DELETE FROM grants WHERE action='change'");
    let wanted = change(f.revision(), &[], &[IngestLogs]);
    assert_eq!(f.apply(&app, &wanted), Err(Error::Missing));
    assert_eq!(f.held(), "logs spans status");
}

/// Malformed, stale and inexact changes, and any for a disabled account, are
/// refused whole.
#[test]
fn a_change_is_exact_or_not_made() {
    let f = fixture();
    let app = f.open();
    let start = f.revision();
    let now = f.apply(&app, &change(start, &[], &[IngestSpans])).unwrap();
    let before = f.state();
    let refused = |change: GrantChange, error| {
        assert_eq!(f.apply(&app, &change), Err(error), "{change:?}");
        assert_eq!(f.state(), before, "{change:?}");
    };
    refused(change(now, &[], &[]), Error::Invalid);
    refused(change(now, &[IngestSpans; 2], &[]), Error::Invalid);
    refused(change(now, &[], &[IngestLogs; 1000]), Error::Invalid);
    refused(change(now, &[IngestLogs], &[IngestLogs]), Error::Invalid);
    for stale in [start, now - 1, now + 1, 0, -1, i64::MAX, i64::MIN] {
        refused(change(stale, &[], &[IngestLogs]), Error::Conflict);
        refused(change(stale, &[], &[ReadStatus]), Error::Conflict);
    }
    // The first part would work; the second is already so.
    refused(change(now, &[IngestLogs], &[ReadStatus]), Error::Conflict);
    refused(
        change(now, &[], &[IngestLogs, IngestSpans]),
        Error::Conflict,
    );

    sql(
        &f.dir.0,
        "UPDATE principals SET disabled_at=1 WHERE name='svc'",
    );
    let before = f.state();
    let disabled = change(f.revision(), &[], &[IngestLogs]);
    assert_eq!(f.apply(&app, &disabled), Err(Error::Conflict));
    assert_eq!(f.state(), before);
}

/// A failure inside the transaction undoes the part already made.
#[test]
fn a_failure_part_way_is_rolled_back() {
    let f = fixture();
    let app = f.open();
    let now = f
        .apply(&app, &change(f.revision(), &[], &[ReadStatus]))
        .unwrap();
    sql(
        &f.dir.0,
        "CREATE TRIGGER broken BEFORE INSERT ON grants WHEN NEW.resource='status'
         BEGIN SELECT RAISE(ABORT,'broken'); END;",
    );
    let before = f.state();
    let wanted = change(now, &[ReadStatus], &[IngestLogs, IngestSpans]);
    assert_eq!(f.apply(&app, &wanted), Err(Error::Unavailable));
    assert_eq!(f.state(), before);
    sql(&f.dir.0, "DROP TRIGGER broken");
    assert!(f.apply(&app, &wanted).unwrap() > now);
    assert_eq!(f.held(), "status");
}

/// Of several changes based on one revision, exactly one is made.
#[test]
fn concurrent_changes_do_not_both_apply() {
    let wanted: [&[AccountPermission]; 4] = [
        &[IngestLogs],
        &[IngestSpans],
        &[ReadStatus],
        &[IngestLogs, ReadStatus],
    ];
    for _ in 0..5 {
        let f = Arc::new(fixture());
        let app = f.open();
        let revision = f.revision();
        let ready = Arc::new(Barrier::new(wanted.len()));
        let threads = wanted.map(|remove| {
            let (f, app, ready) = (f.clone(), app.clone(), ready.clone());
            std::thread::spawn(move || {
                let wanted = change(revision, &[], remove);
                ready.wait();
                // Losing the turn is retryable; losing the revision is not.
                loop {
                    match f.apply(&app, &wanted) {
                        Err(Error::Unavailable) => std::thread::sleep(Duration::from_millis(5)),
                        done => return (remove.len(), done),
                    }
                }
            })
        });
        let done = threads.map(|t| t.join().unwrap());
        let made: Vec<_> = done.iter().filter(|(_, r)| r.is_ok()).collect();
        assert_eq!(made.len(), 1, "{done:?}");
        let stale = |r: &Result<i64, Error>| *r == Err(Error::Conflict);
        assert_eq!(done.iter().filter(|(_, r)| stale(r)).count(), 3, "{done:?}");
        assert_eq!(made[0].1, Ok(f.revision()));
        let left = f.held().split_whitespace().count();
        assert_eq!(left, 3 - made[0].0);
    }
}

/// The policy moves on while a change waits for a commit: it is decided again in
/// its own transaction, not on what was seen before the wait.
#[test]
fn a_change_that_waited_is_decided_on_current_state() {
    for (permission, spans) in LANES {
        for (meanwhile, error) in [
            (
                "UPDATE tenants SET policy_version=policy_version+1",
                Error::Conflict,
            ),
            ("DELETE FROM grants WHERE action='change'", Error::Missing),
            (
                "UPDATE principals SET disabled_at=1 WHERE first_owner=1",
                Error::Denied,
            ),
        ] {
            let f = Arc::new(fixture());
            let app = f.open();
            let wanted = change(f.revision(), &[], &[permission]);
            let stall = lane(&app, spans).revoke_barrier();
            let waiting = {
                let (f, app) = (f.clone(), app.clone());
                std::thread::spawn(move || f.apply(&app, &wanted))
            };
            std::thread::sleep(Duration::from_millis(50));
            sql(&f.dir.0, meanwhile);
            let after = f.state();
            drop(stall);
            assert_eq!(waiting.join().unwrap(), Err(error), "{meanwhile}");
            assert_eq!(f.state(), after);
        }
    }
}

/// A stalled writer or an unavailable authority refuses the change and leaves
/// everything as it was. A change that affects no commit does not wait for one,
/// and one that is refused anyway does not either.
#[test]
fn contention_and_an_unavailable_authority_change_nothing() {
    let f = fixture();
    let app = f.open();
    for (permission, spans) in LANES {
        let now = f.revision();
        let before = f.state();
        let stall = lane(&app, spans).revoke_barrier();
        let refused = f.apply(&app, &change(now, &[], &[permission]));
        assert_eq!(refused, Err(Error::Unavailable));
        let start = Instant::now();
        let stale = f.apply(&app, &change(now - 1, &[], &[permission]));
        assert_eq!(stale, Err(Error::Conflict));
        assert!(start.elapsed() < Duration::from_millis(200));
        assert_eq!(f.state(), before);
        let now = f.apply(&app, &change(now, &[], &[ReadStatus])).unwrap();
        f.apply(&app, &change(now, &[ReadStatus], &[])).unwrap();
        drop(stall);
    }
    let now = f.revision();
    let before = f.state();
    for (begin, remove) in [
        ("BEGIN EXCLUSIVE", IngestLogs),
        // Readable, so only the transaction itself finds out.
        ("BEGIN IMMEDIATE", IngestSpans),
        ("BEGIN IMMEDIATE", ReadStatus),
    ] {
        let lock = rusqlite::Connection::open(f.dir.0.join("authority.sqlite")).unwrap();
        lock.execute_batch(begin).unwrap();
        let refused = f.apply(&app, &change(now, &[], &[remove]));
        assert_eq!(refused, Err(Error::Unavailable), "{begin}");
        lock.execute_batch("ROLLBACK").unwrap();
    }
    assert_eq!(f.state(), before);
    f.apply(&app, &change(now, &[], &[IngestLogs, IngestSpans]))
        .unwrap();
}

/// A batch authorized before the change and committed after it is refused on the
/// changed signal only.
#[test]
fn a_batch_authorized_before_the_change_is_decided_under_it() {
    for (permission, spans) in LANES {
        let f = fixture();
        let app = f.open();
        let batches = [f.batch(&app), f.batch(&app)];
        f.apply(&app, &change(f.revision(), &[], &[permission]))
            .unwrap();
        let [changed, other] = batches;
        let refused = lane(&app, spans).append(changed).unwrap_err();
        assert_eq!(refused.kind, ErrorKind::Rejected);
        lane(&app, !spans).append(other).unwrap();
    }
}

/// A batch that passed its final check commits before the change, which waits for
/// it and leaves it accepted.
#[cfg(feature = "failpoints")]
#[test]
fn a_change_does_not_overtake_a_checked_batch() {
    use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};

    for (permission, spans) in LANES {
        let f = Arc::new(fixture());
        let marks = TempDir::new();
        std::fs::create_dir_all(&marks.0).unwrap();
        let pause = FailpointConfig::at(Failpoint::BeforeCommit, 1)
            .with_barrier(marks.0.clone())
            .releasable();
        let (logs, traces) = if spans {
            (None, Some(pause))
        } else {
            (Some(pause), None)
        };
        let app = App::open_with_failpoint(&f.dir.0, Config::default(), logs, traces).unwrap();
        let app = Arc::new(app);
        let before = f.state();
        let wanted = change(f.revision(), &[], &[permission]);
        let append = {
            let (log, batch) = (lane(&app, spans).clone(), f.batch(&app));
            std::thread::spawn(move || log.append(batch))
        };
        let until = Instant::now() + Duration::from_secs(5);
        while !marks.0.join("before_commit.reached").exists() {
            assert!(Instant::now() < until, "the batch never reached COMMIT");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(f.apply(&app, &wanted), Err(Error::Unavailable));
        assert_eq!(f.state(), before);

        std::fs::write(marks.0.join("before_commit.release"), b"").unwrap();
        append.join().unwrap().unwrap();
        f.apply(&app, &wanted).unwrap();
        assert_eq!(stored(lane(&app, spans)), [BatchState::Pending]);
        let refused = lane(&app, spans).append(f.batch(&app)).unwrap_err();
        assert_eq!(refused.kind, ErrorKind::Rejected);
    }
}

/// Upgrading makes room for `change:grants` and gives it to nobody, nor does
/// anything else an operator or the owner can do.
#[test]
fn nobody_is_given_the_right_to_change_grants() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let owner = Key::from_token(&p.owner_token).unwrap();
    // Back to format 3, which cannot store it.
    sql(
        &dir.0,
        "PRAGMA writable_schema=ON;
         UPDATE sqlite_master SET sql=replace(sql,',''change:grants''','') WHERE name='grants';
         PRAGMA writable_schema=RESET;
         PRAGMA user_version=3;",
    );
    let insert = format!(
        "INSERT INTO grants(principal_id,tenant_id,action,resource)
         VALUES({OWNER},1,'change','grants')"
    );
    let old = rusqlite::Connection::open(dir.0.join("authority.sqlite")).unwrap();
    assert!(old.execute_batch(&insert).is_err());
    drop(old);
    let before = state(&dir.0);

    let app = App::open(&dir.0, Config::default()).unwrap();
    assert_eq!(
        column(&dir.0, "SELECT ''||user_version FROM pragma_user_version"),
        ["4"]
    );
    assert_eq!(state(&dir.0), before);
    let given = "SELECT ''||count(*) FROM grants WHERE action='change'";
    assert_eq!(column(&dir.0, given), ["0"]);
    let (tenant, account) = (tenant_id(&dir.0, "alpha"), account_id(&dir.0, "alpha"));
    let revision = |dir: &Path| -> i64 {
        column(dir, "SELECT ''||policy_version FROM tenants")[0]
            .parse()
            .unwrap()
    };
    let wanted = change(revision(&dir.0), &[], &[IngestLogs]);
    let refused = app.change_grants(&owner, &tenant, &account, &wanted);
    assert_eq!(refused, Err(Error::Missing));

    // The rebuilt table still counts, and still refuses updates.
    allow(&dir.0, "alpha");
    let now = revision(&dir.0);
    assert!(now > wanted.expected_revision);
    let wanted = change(now, &[], &[IngestLogs]);
    let changed = app.change_grants(&owner, &tenant, &account, &wanted);
    assert_eq!(changed, Ok(now + 1));
    let db = rusqlite::Connection::open(dir.0.join("authority.sqlite")).unwrap();
    assert!(db.execute("UPDATE grants SET tenant_id=1", []).is_err());
}
