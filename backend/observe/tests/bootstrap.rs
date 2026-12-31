//! First-owner bootstrap (TEST-053, spec §26 S12), driven only through the
//! normal entry points: the `init` / `serve` / `recover-owner` subcommands and
//! the HTTP API. Trust root: the operator's Unix account, proven by reading the
//! private single-use ticket. The database is opened directly to assert invariants,
//! and to set up only what time or an older binary would have left. Exact times are
//! tested in `authority.rs`.

mod common;

use common::*;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Barrier;
use std::time::{Duration, Instant};

const TENANT: &str = r#"{"tenant":"alpha","capture":"full"}"#;
const CREDENTIAL: &str = r#"{"service":"svc","permissions":["ingest_logs","ingest_spans"]}"#;

/// `observer-observe <op> <dir>`, run to completion.
fn observe(op: &str, dir: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_observer-observe"))
        .arg(op)
        .arg(dir)
        .output()
        .unwrap()
}

fn ok(op: &str, dir: &Path) {
    let out = observe(op, dir);
    assert!(out.status.success(), "{op}: {out:?}");
}

fn refused(op: &str, dir: &Path) {
    let out = observe(op, dir);
    assert_eq!(out.status.code(), Some(1), "{op} must be refused: {out:?}");
}

/// A state directory that does not exist yet: `init` must create it.
fn clean(root: &TempDir) -> PathBuf {
    root.0.join("state")
}

fn ticket(dir: &Path) -> String {
    let raw = std::fs::read_to_string(dir.join("bootstrap.token")).unwrap();
    raw.trim().to_string()
}

/// SIGKILL and reap: no graceful shutdown.
fn crash(mut child: ChildGuard) {
    child.kill();
    child.wait();
}

fn bootstrap(port: u16, token: &str) -> Response {
    post_json(port, "/api/v1/bootstrap", "", token)
}

fn owner_token(r: &Response) -> String {
    assert_eq!(r.status, 201);
    json_value(r)["token"].as_str().unwrap().to_string()
}

/// `(ticket pending, owner present)`: exactly one holds once provisioned. An
/// owner always has its principal.
fn authority_state(dir: &Path) -> (bool, bool) {
    let (pending, owned, principal): (bool, bool, bool) =
        rusqlite::Connection::open(dir.join("authority.sqlite"))
            .unwrap()
            .query_row(
                "SELECT ticket IS NOT NULL, owner_digest IS NOT NULL,
                 EXISTS(SELECT 1 FROM principals WHERE first_owner=1) FROM meta",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
    assert!(principal || !owned, "owner without a principal");
    (pending, owned)
}

#[test]
fn concurrent_init_yields_one_authority_and_one_usable_ticket() {
    for _ in 0..5 {
        let root = TempDir::new();
        let dir = clean(&root);
        let children: Vec<_> = (0..12)
            .map(|_| {
                Command::new(env!("CARGO_BIN_EXE_observer-observe"))
                    .arg("init")
                    .arg(&dir)
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                    .unwrap()
            })
            .collect();
        for child in children {
            let out = child.wait_with_output().unwrap();
            assert!(out.status.success(), "concurrent init: {out:?}");
        }

        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir), 0o700);
        assert_eq!(mode(&dir.join("bootstrap.token")), 0o600);
        assert_eq!(mode(&dir.join("authority.sqlite")), 0o600);
        // Only the winner published: no other ticket is left behind.
        let mut names: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        assert_eq!(names, ["authority.sqlite", "bootstrap.token"]);

        let (port, _child) = serve_any_port(&dir);
        owner_token(&bootstrap(port, &ticket(&dir)));
    }
}

#[test]
fn racing_requests_create_exactly_one_owner() {
    let root = TempDir::new();
    let dir = clean(&root);
    ok("init", &dir);
    let good = ticket(&dir);
    let (port, _child) = serve_any_port(&dir);

    // Unauthorized callers: no bearer, malformed, well-formed but unknown.
    assert_eq!(
        request(port, "POST", "/api/v1/bootstrap", b"", &[]).status,
        401
    );
    assert_eq!(bootstrap(port, "nope").status, 401);
    let unknown = "0".repeat(64);
    assert_eq!(bootstrap(port, &unknown).status, 401);
    // The ticket only bootstraps; it carries no owner rights itself.
    assert_eq!(
        post_json(port, "/api/v1/tenants", TENANT, &good).status,
        403
    );
    assert_eq!(authority_state(&dir), (true, false), "ticket unharmed");

    // 8 ticket holders race 8 unauthorized callers.
    let gate = Barrier::new(16);
    let replies: Vec<(bool, Response)> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..16)
            .map(|i| {
                let (gate, good, unknown) = (&gate, &good, &unknown);
                s.spawn(move || {
                    let holder = i % 2 == 0;
                    gate.wait();
                    (holder, bootstrap(port, if holder { good } else { unknown }))
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert!(replies.iter().all(|(h, r)| *h || r.status == 401));
    let (won, lost): (Vec<_>, Vec<_>) = replies.iter().partition(|(_, r)| r.status == 201);
    assert_eq!(won.len(), 1, "exactly one owner");
    assert!(lost.iter().all(|(_, r)| r.status == 401));
    assert_eq!(authority_state(&dir), (false, true));

    let owner = owner_token(&won[0].1);
    assert_eq!(
        post_json(port, "/api/v1/tenants", TENANT, &owner).status,
        201
    );
}

#[test]
fn consumed_ticket_stays_consumed_across_restart_and_repeated_init() {
    let root = TempDir::new();
    let dir = clean(&root);
    ok("init", &dir);
    let first = ticket(&dir);
    // Repeating init before bootstrap keeps the published ticket.
    ok("init", &dir);
    assert_eq!(ticket(&dir), first);

    // An unused ticket survives a crash.
    let (_, child) = serve_any_port(&dir);
    crash(child);
    let (port, child) = serve_any_port(&dir);
    let owner = owner_token(&bootstrap(port, &first));
    assert_eq!(bootstrap(port, &first).status, 401, "replay");

    // Neither a crash nor another init revives it or displaces the owner.
    crash(child);
    ok("init", &dir);
    assert_eq!(ticket(&dir), first, "init issues no second ticket");
    let (port, _child) = serve_any_port(&dir);
    assert_eq!(bootstrap(port, &first).status, 401, "replay after restart");
    assert_eq!(
        post_json(port, "/api/v1/tenants", TENANT, &owner).status,
        201
    );

    // At rest the authority holds digests only.
    let db = std::fs::read(dir.join("authority.sqlite")).unwrap();
    for secret in [&first, &owner] {
        assert!(!db.windows(64).any(|w| w == secret.as_bytes()));
    }
}

#[test]
fn crash_during_bootstrap_never_splits_owner_from_ticket() {
    use std::io::Write;
    let (mut before, mut after) = (0, 0);
    for i in 0..24u64 {
        let root = TempDir::new();
        let dir = clean(&root);
        ok("init", &dir);
        let good = ticket(&dir);
        let (port, child) = serve_any_port(&dir);
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        write!(
            stream,
            "POST /api/v1/bootstrap HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\nAuthorization: Bearer {good}\r\n\r\n"
        )
        .unwrap();
        std::thread::sleep(Duration::from_micros(i * 150));
        crash(child);

        // The reply is lost either way. Reopen through the server first so
        // SQLite rolls back any interrupted transaction.
        let (port, _child) = serve_any_port(&dir);
        let (pending, owned) = authority_state(&dir);
        assert_ne!(pending, owned, "ticket and owner must change together");
        if pending {
            before += 1;
            owner_token(&bootstrap(port, &good));
        } else {
            after += 1;
            assert_eq!(bootstrap(port, &good).status, 401);
            // The committed owner token was never delivered: recover.
            ok("recover-owner", &dir);
            owner_token(&bootstrap(port, &ticket(&dir)));
        }
    }
    eprintln!("crash landed before commit: {before}, after commit: {after}");
}

#[test]
fn recovery_replaces_the_owner_and_preserves_tenants_and_intake() {
    let root = TempDir::new();
    let dir = clean(&root);
    ok("init", &dir);
    let first = ticket(&dir);
    let (port, child) = serve_any_port(&dir);
    let old = owner_token(&bootstrap(port, &first));
    assert_eq!(post_json(port, "/api/v1/tenants", TENANT, &old).status, 201);
    let cred = json_value(&post_json(
        port,
        "/api/v1/tenants/alpha/credentials",
        CREDENTIAL,
        &old,
    ));
    let cred = cred["token"].as_str().unwrap();
    let intake = |port, n| {
        let r = post_logs(port, cred, logs_request(vec![make_log(n)], vec![]));
        assert_eq!(r.status, 200, "intake {n}");
    };
    intake(port, 1);

    // Recovery works beside a live server and withdraws the old owner at once.
    ok("recover-owner", &dir);
    let second = ticket(&dir);
    let other = r#"{"tenant":"bravo"}"#;
    assert_eq!(post_json(port, "/api/v1/tenants", other, &old).status, 403);
    assert_eq!(bootstrap(port, &first).status, 401);
    intake(port, 2);

    // Repeating recovery supersedes the unused ticket; restart keeps the latest.
    ok("recover-owner", &dir);
    let third = ticket(&dir);
    crash(child);
    let (port, _child) = serve_any_port(&dir);
    assert_eq!(bootstrap(port, &second).status, 401, "superseded ticket");
    let new = owner_token(&bootstrap(port, &third));
    assert_eq!(bootstrap(port, &third).status, 401, "replay");
    assert_eq!(post_json(port, "/api/v1/tenants", other, &old).status, 403);

    // Same tenant row (name taken) and credential; both batches retained.
    assert_eq!(post_json(port, "/api/v1/tenants", TENANT, &new).status, 409);
    intake(port, 3);
    let status = json_value(&request(
        port,
        "GET",
        "/v1/status",
        b"",
        &[("authorization", bearer(cred))],
    ));
    assert_eq!(status["signals"]["logs"]["committed"], 3, "{status}");
}

/// While another process reads the authority, recovery waits a bounded time and
/// live intake keeps working. Giving up changes neither ticket nor owner.
#[test]
fn recovery_behind_a_reader_is_bounded_and_keeps_intake_available() {
    let root = TempDir::new();
    let dir = clean(&root);
    let (port, _child, old, cred, _) = start_full(&dir, "full");
    let used = ticket(&dir);
    let reader = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    let recover = || {
        Command::new(env!("CARGO_BIN_EXE_observer-observe"))
            .arg("recover-owner")
            .arg(&dir)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let mut sent = 0;
    let mut intake = || {
        sent += 1;
        let r = post_logs(port, &cred, logs_request(vec![make_log(sent)], vec![]));
        assert_eq!(r.status, 200, "intake {sent} during recovery");
    };

    // The reader outlasts the wait.
    reader.execute_batch("BEGIN; SELECT * FROM meta;").unwrap();
    let start = Instant::now();
    let mut child = recover();
    while child.try_wait().unwrap().is_none() {
        assert!(start.elapsed() < Duration::from_secs(10), "unbounded wait");
        intake();
    }
    assert!(start.elapsed() > Duration::from_secs(1), "did not wait");
    assert_eq!(child.wait().unwrap().code(), Some(1));
    assert_eq!(ticket(&dir), used, "published ticket untouched");
    assert_eq!(authority_state(&dir), (false, true));
    let bravo = r#"{"tenant":"bravo"}"#;
    let leftover = |e: std::io::Result<std::fs::DirEntry>| {
        let name = e.unwrap().file_name().into_string().unwrap();
        name.starts_with(".ticket-")
    };
    assert!(!std::fs::read_dir(&dir).unwrap().any(leftover));

    // The reader finishes in time.
    let start = Instant::now();
    let child = recover();
    while start.elapsed() < Duration::from_millis(600) {
        intake();
    }
    reader.execute_batch("COMMIT").unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "{out:?}");
    intake();
    assert_eq!(post_json(port, "/api/v1/tenants", bravo, &old).status, 403);
    let new = owner_token(&bootstrap(port, &ticket(&dir)));
    assert_eq!(post_json(port, "/api/v1/tenants", bravo, &new).status, 201);
}

#[test]
fn untrusted_or_missing_authority_fails_closed() {
    // Nothing provisioned: only init may create an authority.
    let root = TempDir::new();
    let dir = clean(&root);
    refused("serve", &dir);
    refused("recover-owner", &dir);
    assert!(!dir.exists());

    // A directory other accounts can enter is not a trust root.
    let open = root.0.join("open");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&open)
        .unwrap();
    std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o755)).unwrap();
    refused("init", &open);
    assert_eq!(std::fs::read_dir(&open).unwrap().count(), 0);

    // An interrupted init (database file only) is not usable, but a retry is.
    let partial = root.0.join("partial");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&partial)
        .unwrap();
    std::fs::write(partial.join("authority.sqlite"), b"").unwrap();
    std::fs::set_permissions(
        partial.join("authority.sqlite"),
        std::fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    refused("recover-owner", &partial);
    ok("init", &partial);
    let (port, _child) = serve_any_port(&partial);
    owner_token(&bootstrap(port, &ticket(&partial)));
}

/// Logs are keyed by tenant ids the authority assigned. Starting a fresh
/// authority over them would hand retained data to whichever tenant is created
/// next, so losing the authority must not look like a clean install.
#[test]
fn init_refuses_to_replace_a_lost_authority() {
    let root = TempDir::new();
    let dir = clean(&root);
    let (_, child, ..) = start_full(&dir, "full");
    crash(child);
    let (db, backup) = (dir.join("authority.sqlite"), root.0.join("backup"));
    std::fs::rename(&db, &backup).unwrap();
    refused("init", &dir);
    assert!(!db.exists(), "refusal leaves nothing behind");
    refused("serve", &dir);

    // Restoring the authority is the supported way back.
    std::fs::rename(&backup, &db).unwrap();
    ok("init", &dir);
    assert_eq!(authority_state(&dir), (false, true));
}

/// An authority file that was never provisioned is as lost as a missing one
/// once a log holds batches, but `init` must still work beside unused logs.
#[test]
fn init_refuses_an_unprovisioned_authority_over_retained_batches() {
    let root = TempDir::new();
    let empty = |path: &Path| {
        std::fs::write(path, b"").unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    };
    for signal in ["logs", "spans"] {
        let dir = root.0.join(signal);
        let (port, child, _, cred, _) = start_full(&dir, "full");
        let r = if signal == "logs" {
            post_logs(port, &cred, logs_request(vec![make_log(1)], vec![]))
        } else {
            post_spans(port, &cred, traces_request(vec![make_span(1)], vec![]))
        };
        assert_eq!(r.status, 200);
        // SIGKILL: the batch may exist only in the write-ahead log.
        crash(child);
        let (db, backup) = (dir.join("authority.sqlite"), root.0.join("backup"));
        std::fs::rename(&db, &backup).unwrap();
        let published = ticket(&dir);

        empty(&db);
        refused("init", &dir);
        // Schema without a provisioned row.
        rusqlite::Connection::open(&db)
            .unwrap()
            .execute_batch("CREATE TABLE meta(slot INTEGER PRIMARY KEY, ticket BLOB, owner BLOB)")
            .unwrap();
        refused("init", &dir);
        assert_eq!(ticket(&dir), published, "no ticket issued");

        // The real authority still reaches its retained batch.
        std::fs::rename(&backup, &db).unwrap();
        let (port, _child) = serve_any_port(&dir);
        let auth = [("authorization", bearer(&cred))];
        let status = json_value(&request(port, "GET", "/v1/status", b"", &auth));
        assert_eq!(status["signals"][signal]["committed"], 1, "{status}");
    }

    // Logs that never stored a batch are not a loss.
    let dir = root.0.join("unused");
    ok("init", &dir);
    let (_, child) = serve_any_port(&dir);
    crash(child);
    assert!(dir.join("logs.sqlite").exists());
    empty(&dir.join("authority.sqlite"));
    refused("serve", &dir);
    ok("init", &dir);
    let (port, _child) = serve_any_port(&dir);
    owner_token(&bootstrap(port, &ticket(&dir)));
}

/// The documented restore step: a backup can hold a ticket that has since been
/// used, and `recover-owner` before serving withdraws it.
#[test]
fn recovery_after_restore_withdraws_a_historical_ticket() {
    let root = TempDir::new();
    let dir = clean(&root);
    ok("init", &dir);
    let used = ticket(&dir);
    let (db, backup) = (dir.join("authority.sqlite"), root.0.join("backup"));
    std::fs::copy(&db, &backup).unwrap();
    let (port, child) = serve_any_port(&dir);
    owner_token(&bootstrap(port, &used));
    crash(child);

    std::fs::rename(&backup, &db).unwrap();
    assert_eq!(authority_state(&dir), (true, false), "backup predates use");
    ok("recover-owner", &dir);
    let (port, _child) = serve_any_port(&dir);
    assert_eq!(bootstrap(port, &used).status, 401);
    owner_token(&bootstrap(port, &ticket(&dir)));
}

fn sql(dir: &Path, statement: &str) {
    let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    db.execute_batch(statement).unwrap();
}

/// One text value per row.
fn column(dir: &Path, query: &str) -> Vec<String> {
    let db = rusqlite::Connection::open(dir.join("authority.sqlite")).unwrap();
    let mut stmt = db.prepare(query).unwrap();
    let rows = stmt.query_map([], |r| r.get(0)).unwrap();
    rows.map(Result::unwrap).collect()
}

/// Each record as `event number reason`.
fn audit(dir: &Path) -> Vec<String> {
    column(
        dir,
        "SELECT event||' '||COALESCE(ticket_no,'-')||' '||COALESCE(reason,'-')
         FROM bootstrap_audit ORDER BY id",
    )
}

/// A ticket issued by one process is used in another, but not once its time is over by
/// either clock or its clock is gone. Every step is recorded, and no secret with it.
#[test]
fn tickets_expire_across_processes_under_audit() {
    let root = TempDir::new();
    let dir = clean(&root);
    ok("init", &dir);
    let (port, child) = serve_any_port(&dir);
    let mut secrets = Vec::new();
    let quarter = 900_000_000_000u64;
    let ends = [
        (
            format!("ticket_wall_ns=ticket_wall_ns-{quarter}"),
            "lifetime",
        ),
        ("ticket_clock='linux of an earlier boot'".into(), "clock"),
    ];
    for (n, (over, reason)) in ends.iter().enumerate() {
        let old = ticket(&dir);
        sql(&dir, &format!("UPDATE meta SET {over}"));
        assert_eq!(bootstrap(port, &old).status, 401, "{over}");
        assert_eq!(authority_state(&dir), (false, false));
        assert_eq!(
            audit(&dir).last().unwrap(),
            &format!("expire {} {reason}", n + 1)
        );
        // Repeating `init` helps nobody to another ticket.
        ok("init", &dir);
        assert_eq!(ticket(&dir), old);
        assert_eq!(bootstrap(port, &old).status, 401);
        ok("recover-owner", &dir);
        secrets.push(old);
    }
    ok("recover-owner", &dir);
    crash(child);
    let (port, _child) = serve_any_port(&dir);
    let good = ticket(&dir);
    let owner = owner_token(&bootstrap(port, &good));
    ok("init", &dir);
    let expected = [
        "issue 1 -",
        "expire 1 lifetime",
        "recover - -",
        "issue 2 -",
        "expire 2 clock",
        "recover - -",
        "issue 3 -",
        "recover - -",
        "replace 3 -",
        "issue 4 -",
        "redeem 4 -",
    ];
    assert_eq!(audit(&dir), expected);
    let columns = "SELECT group_concat(name,' ') FROM pragma_table_info('bootstrap_audit')";
    assert_eq!(column(&dir, columns), ["id at_ns event ticket_no reason"]);
    secrets.extend([good, owner]);
    let db = std::fs::read(dir.join("authority.sqlite")).unwrap();
    for secret in &secrets {
        assert!(!db.windows(64).any(|w| w == secret.as_bytes()));
    }
}

/// Recovery and several holders of a ticket at once: whichever comes first, the
/// records tell one story that fits the state, and only the last ticket is left.
#[test]
fn racing_recovery_and_redemption_leave_one_history() {
    let root = TempDir::new();
    let dir = clean(&root);
    ok("init", &dir);
    let (port, _child) = serve_any_port(&dir);
    let (mut won, mut lost) = (0, 0);
    for round in 0..12u64 {
        let good = ticket(&dir);
        let from = audit(&dir).len();
        let replies: Vec<u16> = std::thread::scope(|s| {
            let recoveries: Vec<_> = (0..2)
                .map(|_| s.spawn(|| ok("recover-owner", &dir)))
                .collect();
            std::thread::sleep(Duration::from_millis(round));
            let holders: Vec<_> = (0..4)
                .map(|_| s.spawn(|| bootstrap(port, &good).status))
                .collect();
            recoveries.into_iter().for_each(|r| r.join().unwrap());
            holders.into_iter().map(|h| h.join().unwrap()).collect()
        });
        // A holder that could not get the lock in time changed nothing.
        assert!(
            replies.iter().all(|r| [201, 401, 500].contains(r)),
            "{replies:?}"
        );
        let redeemed = replies.iter().filter(|r| **r == 201).count();
        assert!(redeemed <= 1);
        let new = audit(&dir).split_off(from);
        let events: Vec<_> = new.iter().map(|r| r.split(' ').next().unwrap()).collect();
        let second = ["recover", "replace", "issue"];
        let expected = if redeemed == 1 {
            won += 1;
            [["redeem", "recover", "issue"], second].concat()
        } else {
            lost += 1;
            [second, second].concat()
        };
        assert_eq!(events, expected);
        assert_eq!(authority_state(&dir), (true, false));
    }
    eprintln!("redeemed before recovery: {won}, after: {lost}");
    let last = ticket(&dir);
    owner_token(&bootstrap(port, &last));
    assert_eq!(bootstrap(port, &last).status, 401);
}

/// A ticket from before tickets had a time ends with the upgrade, under audit. Only
/// `recover-owner` issues another. All or nothing, and not beside a running server.
#[test]
fn an_upgrade_ends_an_unused_undated_ticket() {
    for op in ["serve", "init", "recover-owner"] {
        let root = TempDir::new();
        let dir = clean(&root);
        ok("init", &dir);
        let old = ticket(&dir);
        sql(
            &dir,
            &format!("{TO_FORMAT_10}{TO_FORMAT_9}{TO_FORMAT_8}{TO_FORMAT_7}"),
        );
        let version = "SELECT ''||user_version FROM pragma_user_version";
        let everything = "SELECT name||COALESCE(sql,'') FROM sqlite_master ORDER BY 1";
        let before = column(&dir, everything);

        let lock = std::fs::File::create(dir.join("server.lock")).unwrap();
        lock.try_lock().unwrap();
        refused(op, &dir);
        drop(lock);
        // The last statements fail here, after the ticket was withdrawn.
        sql(
            &dir,
            "CREATE TRIGGER ticket_new AFTER DELETE ON meta BEGIN SELECT 1; END;",
        );
        refused(op, &dir);
        sql(&dir, "DROP TRIGGER ticket_new");
        assert_eq!(column(&dir, version), ["7"]);
        assert_eq!(column(&dir, everything), before);
        assert_eq!(authority_state(&dir), (true, false));
        assert_eq!(ticket(&dir), old);

        if op != "serve" {
            ok(op, &dir);
        }
        let (port, _child) = serve_any_port(&dir);
        assert_eq!(column(&dir, version), ["11"]);
        assert_eq!(bootstrap(port, &old).status, 401);
        let mut expected = vec!["invalidate - undated"];
        if op != "recover-owner" {
            assert_eq!(audit(&dir), expected);
            assert_eq!(authority_state(&dir), (false, false));
            ok("init", &dir);
            assert_eq!(ticket(&dir), old, "init issues none");
            assert_eq!(audit(&dir), expected);
            ok("recover-owner", &dir);
        }
        owner_token(&bootstrap(port, &ticket(&dir)));
        expected.extend(["recover - -", "issue 1 -", "redeem 1 -"]);
        assert_eq!(audit(&dir), expected);
    }
}

/// An installation that has an owner keeps it, its rights and its data's policy. Only
/// a running task ends, as with every upgrade.
#[test]
fn an_upgrade_keeps_the_owner_and_ends_tasks() {
    let root = TempDir::new();
    let dir = clean(&root);
    let (port, child, owner, cred, _) = start_full(&dir, "full");
    let alpha = column(&dir, "SELECT public_id FROM tenants").remove(0);
    assert!(allow_agent_tasks(&dir, &alpha).0);
    let agent = json_value(&create_agent(port, &owner, &alpha, "triage"));
    let path = format!(
        "/api/v1/tenant-ids/{alpha}/agents/{}/tasks",
        agent["id"].as_str().unwrap()
    );
    let body = format!(
        r#"{{"task":"check","expected_revision":{}}}"#,
        agent["policy_revision"]
    );
    let task = |port| {
        let r = post_json(port, &path, &body, &owner);
        assert_eq!(r.status, 201);
        json_value(&r)["token"].as_str().unwrap().to_string()
    };
    let old_task = task(port);
    crash(child);
    let kept = "SELECT 'grant '||id||' '||principal_id||COALESCE(tenant_id,'-')||action||resource
            FROM grants
        UNION ALL SELECT 'principal '||public_id||COALESCE(disabled_at,'-') FROM principals
        UNION ALL SELECT 'tenant '||public_id||policy_version||capture FROM tenants
        UNION ALL SELECT 'credential '||public_id||COALESCE(revoked_ns,'-') FROM credentials
        UNION ALL SELECT 'audit '||id||at_ns FROM grant_audit
        UNION ALL SELECT 'meta '||hex(owner_digest) FROM meta ORDER BY 1";
    let before = column(&dir, kept);
    let schema = "SELECT name||' '||COALESCE(sql,'') FROM sqlite_master ORDER BY 1";
    let current = column(&dir, schema);
    sql(
        &dir,
        &format!("{TO_FORMAT_10}{TO_FORMAT_9}{TO_FORMAT_8}{TO_FORMAT_7}"),
    );

    let (port, child) = serve_any_port(&dir);
    assert_eq!(column(&dir, kept), before);
    assert_eq!(column(&dir, schema), current);
    assert_eq!(audit(&dir), Vec::<String>::new(), "no ticket was pending");
    let ends = "SELECT ended_reason FROM agent_tasks";
    assert_eq!(column(&dir, ends), ["upgrade"]);
    let status = |port, token: &str| {
        let auth = [("authorization", bearer(token))];
        request(port, "GET", "/v1/status", b"", &auth).status
    };
    assert_eq!(status(port, &old_task), 401);
    assert_eq!(status(port, &cred), 200);
    assert_eq!(
        status(port, &task(port)),
        200,
        "the owner token still works"
    );
    crash(child);
    ok("recover-owner", &dir);
    assert_eq!(audit(&dir), ["recover - -", "issue 1 -"]);
}
