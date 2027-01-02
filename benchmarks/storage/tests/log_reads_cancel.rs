//! The log-read harness itself, with an inert shell in the place of `observe` and of the
//! store: what it leaves, its exit status and its receipt agree when it is cancelled, when a
//! start fails, and when it is killed. No real `observe` or store is started.
//!
//! Whether a shell is gone is told by a named pipe that it holds open. Each shell ends by
//! itself after a while.

use serde_json::{json, Value as Json};
use std::{
    fs,
    io::{Read, Write},
    path::PathBuf,
    process::{Child, Command, ExitStatus, Stdio},
    sync::mpsc::{channel, Receiver},
    time::{Duration, Instant},
};

const WAIT: Duration = Duration::from_secs(15);

/// Kills and reaps a harness that a failed assertion would otherwise leave.
struct Owned(Child);

impl Drop for Owned {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Case {
    directory: PathBuf,
    /// Word of when the shell with `LIFE` has started, and of when it is gone.
    life: Receiver<()>,
    harness: Owned,
}

impl Case {
    /// `observe` and `store` are shell scripts.
    fn start(name: &str, observe: &str, store: &str) -> Case {
        let directory = std::env::temp_dir().join(format!("obs-lc-{}-{name}", std::process::id()));
        fs::create_dir(&directory).expect("directory");
        let pipe = directory.join("life");
        assert!(Command::new("mkfifo")
            .arg(&pipe)
            .status()
            .unwrap()
            .success());
        let program = |name: &str, script: &str| {
            let path = directory.join(name);
            let script = script.replace("LIFE", &format!("exec 9>'{}'", pipe.display()));
            // Written by another process, so that no other test's child has it open.
            let mut writer = Command::new("/bin/sh")
                .args(["-c", "cat > \"$1\" && chmod 700 \"$1\"", "sh"])
                .arg(&path)
                .stdin(Stdio::piped())
                .spawn()
                .unwrap();
            let mut stdin = writer.stdin.take().unwrap();
            stdin
                .write_all(format!("#!/bin/sh\n{script}\n").as_bytes())
                .unwrap();
            drop(stdin);
            assert!(writer.wait().unwrap().success());
            path
        };
        let (observe, store) = (program("observe", observe), program("store", store));
        let harness = Command::new(env!("CARGO_BIN_EXE_storage-bench"))
            .args(["--store", "clickhouse", "--bin"])
            .arg(store)
            .arg("--log-reads")
            .arg(observe)
            .arg("--cleanup")
            .arg(directory.join("receipt"))
            .arg("--out")
            .arg(directory.join("report"))
            .env("TMPDIR", &directory)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("harness");
        let (tell, life) = channel();
        std::thread::spawn(move || {
            let mut file = fs::File::open(pipe).unwrap();
            let _ = tell.send(());
            file.read_to_end(&mut Vec::new()).unwrap();
            let _ = tell.send(());
        });
        let harness = Owned(harness);
        let case = Case {
            directory,
            life,
            harness,
        };
        case.life.recv_timeout(WAIT).expect("the shell starts");
        case
    }

    /// A signal to the harness, which is this test's own child and not yet waited for.
    fn signal(&self, name: &str) {
        let harness = self.harness.0.id().to_string();
        let sent = Command::new("/bin/kill").args([name, &harness]).status();
        assert!(sent.unwrap().success());
    }

    fn ended(&mut self) -> ExitStatus {
        let deadline = Instant::now() + WAIT;
        loop {
            if let Some(status) = self.harness.0.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "the harness did not exit");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn receipt(&self) -> Option<Json> {
        assert!(!self.directory.join("report").exists());
        let text = fs::read(self.directory.join("receipt")).ok()?;
        Some(serde_json::from_slice(&text).unwrap())
    }

    fn finish(self) {
        self.life.recv_timeout(WAIT).expect("the shell is gone");
        drop(self.harness);
        fs::remove_dir_all(&self.directory).expect("cleanup");
    }
}

fn of(ended: &[&str]) -> Json {
    json!({"started": ended.len(), "reaped": ended.len(), "ended": ended})
}

fn receipt(outcome: &str, observe: &[&str], store: &[&str]) -> Json {
    json!({"version": 1, "store": "clickhouse", "outcome": outcome, "closed": true,
        "flagged": false, "descendants": "unverified",
        "children": {"observe": of(observe), "store": of(store), "tool": of(&[])}})
}

#[test]
fn a_signal_ends_a_silent_start() {
    for (signal, says) in [
        ("-TERM", ""),
        ("-INT", ""),
        ("-TERM", "printf 'LISTENING 12'"),
    ] {
        let name = format!("silent{signal}{}", says.len());
        let observe = format!("{says}\nLIFE\nexec /bin/sleep 20");
        let mut case = Case::start(&name, &observe, "exit 9");
        case.signal(signal);
        assert_eq!(case.ended().code(), Some(1), "{signal}");
        let expected = receipt("cancelled", &["signal 9"], &[]);
        assert_eq!(case.receipt(), Some(expected), "{signal}");
        case.finish();
    }
}

#[test]
fn a_signal_ends_a_store_that_is_not_ready() {
    let observe = "echo LISTENING 127.0.0.1:9\nexec /bin/sleep 20";
    let mut case = Case::start("store", observe, "LIFE\nexec /bin/sleep 20");
    case.signal("-TERM");
    assert_eq!(case.ended().code(), Some(1));
    let expected = receipt("cancelled", &["signal 9"], &["signal 9"]);
    assert_eq!(case.receipt(), Some(expected));
    case.finish();
}

#[test]
fn a_start_that_fails_has_a_receipt_of_how() {
    let mut case = Case::start("fails", "LIFE\nexit 3", "exit 9");
    assert_eq!(case.ended().code(), Some(1));
    assert_eq!(case.receipt(), Some(receipt("failed", &["exit 3"], &[])));
    case.finish();
}

/// Killed itself, the harness can say nothing, and the absence of a receipt says that. The
/// shell it leaves ends by itself.
#[test]
fn a_killed_harness_has_no_receipt() {
    let mut case = Case::start("killed", "LIFE\nexec /bin/sleep 3", "exit 9");
    case.harness.0.kill().unwrap();
    assert_eq!(case.ended().code(), None);
    assert_eq!(case.receipt(), None);
    case.finish();
}
