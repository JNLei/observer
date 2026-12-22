//! Lifetime of the exclusive `.lock` ownership.
//!
//! Duplicates of the lock descriptor are made with `File::try_clone` or handed
//! to an owned child through `Stdio`, so nothing runs between fork and exec in
//! this multithreaded test process. Every reopen is a single attempt.

use std::io::{Read, Write};
use std::os::fd::AsFd;
use std::process::{Child, Command as Process, Stdio};
use std::sync::Mutex;
use std::time::Instant;

use super::*;

const ROLE: &str = "OBSERVER_LOCK_TEST_ROLE";
const DB: &str = "OBSERVER_LOCK_TEST_DB";
const OWNER_PID: &str = "OBSERVER_LOCK_TEST_OWNER_PID";

struct TempDb {
    dir: PathBuf,
    path: PathBuf,
}

impl TempDb {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "observer-ingest-log-lock-{name}-{}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("log.db");
        TempDb { dir, path }
    }

    fn open(&self) -> Result<SqliteLog> {
        SqliteLog::open(&self.path, &OpenOptions::default())
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// An owned child, always killed and reaped.
struct OwnedChild(Child);

impl OwnedChild {
    fn kill_and_reap(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Drop for OwnedChild {
    fn drop(&mut self) {
        self.kill_and_reap();
    }
}

/// Another descriptor for the same open file description as the held lock.
fn duplicate_lock(log: &SqliteLog) -> File {
    log.inner._lock_file.file.try_clone().unwrap()
}

/// Re-exec this test binary so that only [`child_role`] runs, as `role`.
fn role_process(role: &str) -> Process {
    let mut cmd = Process::new(std::env::current_exe().unwrap());
    cmd.args(["--exact", "sqlite::lock_tests::child_role", "--nocapture"])
        .env(ROLE, role)
        .stdout(Stdio::null());
    cmd
}

fn batch(index: u64) -> Batch {
    Batch {
        tenant: 1,
        credential: 1,
        policy_version: 1,
        n: 1,
        payload: crate::test_payload(7, index),
    }
}

fn assert_already_open<T>(result: Result<T>, what: &str) {
    match result {
        Ok(_) => panic!("{what}: a second owner was admitted"),
        Err(e) => assert_eq!(e.kind, ErrorKind::AlreadyOpen, "{what}: {e}"),
    }
}

/// Body of the re-executed child processes; a no-op in a normal test run.
#[test]
fn child_role() {
    let Ok(role) = std::env::var(ROLE) else {
        return;
    };
    match role.as_str() {
        // Drop a lock guard whose descriptor was inherited as stdin.
        "drop-guard" => {
            let file = File::from(std::io::stdin().as_fd().try_clone_to_owned().unwrap());
            let owner_pid = match std::env::var(OWNER_PID) {
                Ok(pid) => pid.parse().unwrap(),
                Err(_) => std::process::id(),
            };
            drop(LockFile { file, owner_pid });
        }
        // Own the log until killed (or until the parent goes away).
        "own-log" => {
            let path = PathBuf::from(std::env::var_os(DB).unwrap());
            let log = SqliteLog::open(&path, &OpenOptions::default()).unwrap();
            log.append(batch(0)).unwrap();
            std::io::stderr().write_all(b"R").unwrap();
            let _ = std::io::stdin().read(&mut [0u8; 1]);
        }
        other => panic!("unknown role {other}"),
    }
}

#[test]
fn close_releases_lock_while_duplicate_descriptor_is_held() {
    let db = TempDb::new("duplicate");
    let log = db.open().unwrap();
    let duplicate = duplicate_lock(&log);
    assert_already_open(db.open(), "live owner");
    drop(log);

    let reopened = db.open().expect("immediate reopen after close");
    // The stale duplicate neither owns the new lock nor releases it.
    assert_already_open(db.open(), "reopened owner");
    drop(duplicate);
    assert_already_open(db.open(), "reopened owner after the duplicate closed");
    drop(reopened);
}

#[test]
fn close_releases_lock_while_child_holds_inherited_descriptor() {
    let db = TempDb::new("inherited");
    let log = db.open().unwrap();
    // `cat` blocks on its open stdin and never writes to the descriptor it
    // inherits as stderr. The parent keeps no duplicate after the spawn.
    let mut child = OwnedChild(
        Process::new("/bin/cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::from(duplicate_lock(&log)))
            .spawn()
            .unwrap(),
    );
    assert_already_open(db.open(), "live owner");
    drop(log);

    let reopened = db.open().expect("immediate reopen after close");
    assert!(child.0.try_wait().unwrap().is_none(), "child exited early");
    child.kill_and_reap();
    assert_already_open(db.open(), "reopened owner after the child died");
    drop(reopened);
}

#[test]
fn inherited_guard_dropped_in_child_keeps_live_owner_locked() {
    let db = TempDb::new("child-drop");
    let log = db.open().unwrap();
    let run = |owner_pid: Option<u32>| {
        let mut cmd = role_process("drop-guard");
        if let Some(pid) = owner_pid {
            cmd.env(OWNER_PID, pid.to_string());
        }
        let status = cmd.stdin(Stdio::from(duplicate_lock(&log))).status();
        assert!(status.unwrap().success());
    };

    run(Some(std::process::id()));
    assert_already_open(db.open(), "live owner after the child's drop");

    // Control: the child really shares the open file description, so without
    // the owner check its drop would have released the live owner's lock.
    run(None);
    LockFile::acquire(&db.path).expect("control child releases the shared lock");
}

#[test]
fn failed_open_releases_lock_while_duplicate_descriptor_is_held() {
    use std::os::unix::fs::PermissionsExt;
    let db = TempDb::new("failed-open");
    drop(db.open().unwrap());
    let fail = |what: &str| {
        let lock = LockFile::acquire(&db.path).unwrap();
        let duplicate = lock.file.try_clone().unwrap();
        let err = SqliteLog::open_locked(db.path.clone(), &OpenOptions::default(), lock)
            .expect_err("open must fail");
        assert_eq!(err.kind, ErrorKind::InvalidStartup, "{what}: {err}");
        drop(LockFile::acquire(&db.path).expect(what));
        drop(duplicate);
    };

    // Before the connection is opened.
    fs::set_permissions(&db.path, fs::Permissions::from_mode(0o666)).unwrap();
    fail("lock free after a rejected file mode");
    fs::set_permissions(&db.path, fs::Permissions::from_mode(0o600)).unwrap();

    // With the connection open.
    let set_version = |version: &str| {
        Connection::open(&db.path)
            .unwrap()
            .execute(
                "UPDATE meta SET value=?1 WHERE key='format_version'",
                params![version],
            )
            .unwrap();
    };
    set_version("99");
    fail("lock free after a rejected format version");
    set_version(&FORMAT_VERSION.to_string());

    drop(db.open().expect("repaired log opens"));
}

/// Holds the writer before its first commit until told to go, then records
/// whether the lock could be taken while the queue drains.
struct ProbeLock {
    path: PathBuf,
    go: Mutex<Option<mpsc::Receiver<()>>>,
    refusals: Mutex<Vec<Option<ErrorKind>>>,
}

impl CommitGuard for ProbeLock {
    fn allow(&self, _tenant: TenantId, _credential: CredentialId) -> Result<bool> {
        let probe = || LockFile::acquire(&self.path).err().map(|e| e.kind);
        let mut refusals = self.refusals.lock().unwrap();
        if let Some(go) = self.go.lock().unwrap().take() {
            let _ = go.recv();
            // Bounded negative window while the owner is being dropped.
            let start = Instant::now();
            while start.elapsed() < Duration::from_millis(100) {
                refusals.push(probe());
                std::thread::yield_now();
            }
        }
        refusals.push(probe());
        Ok(true)
    }
}

#[test]
fn drop_drains_writer_before_releasing_lock() {
    const QUEUED: u64 = 5;
    let db = TempDb::new("drain");
    let (go, wait) = mpsc::channel();
    let guard = Arc::new(ProbeLock {
        path: db.path.clone(),
        go: Mutex::new(Some(wait)),
        refusals: Mutex::new(Vec::new()),
    });
    let options = OpenOptions {
        commit_guard: guard.clone(),
        ..Default::default()
    };
    let log = SqliteLog::open(&db.path, &options).unwrap();
    let duplicate = duplicate_lock(&log);
    let replies: Vec<_> = (0..QUEUED)
        .map(|i| {
            let (reply, rx) = mpsc::channel();
            let batch = batch(i);
            log.send(Command::Append(AppendRequest { batch, reply }))
                .unwrap();
            rx
        })
        .collect();
    go.send(()).unwrap();
    drop(log);
    assert!(
        !sidecar_path(&db.path, "-wal").exists(),
        "connection not closed by the drop"
    );

    let reopened = db.open().expect("immediate reopen after close");
    for rx in replies {
        rx.try_recv()
            .expect("reply before the drop returned")
            .unwrap();
    }
    let rows = reopened.read(0, usize::MAX).unwrap();
    let payloads: Vec<_> = rows.into_iter().map(|b| b.payload).collect();
    let expected: Vec<_> = (0..QUEUED).map(|i| batch(i).payload).collect();
    assert_eq!(payloads, expected);
    let refusals = guard.refusals.lock().unwrap();
    assert!(refusals.len() as u64 > QUEUED);
    assert!(
        refusals.iter().all(|r| *r == Some(ErrorKind::AlreadyOpen)),
        "lock released before the writer drained"
    );
    drop(duplicate);
}

#[test]
fn live_child_owner_excludes_until_killed_and_reaped() {
    let db = TempDb::new("child-owner");
    let mut child = OwnedChild(
        role_process("own-log")
            .env(DB, &db.path)
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut ready = [0u8; 1];
    let mut stderr = child.0.stderr.take().unwrap();
    stderr.read_exact(&mut ready).expect("child opened the log");
    assert_eq!(&ready, b"R");
    assert_already_open(db.open(), "live child owner");
    child.kill_and_reap();

    let log = db.open().expect("immediate reopen after kill and reap");
    assert_eq!(log.read(0, usize::MAX).unwrap().len(), 1);
}
