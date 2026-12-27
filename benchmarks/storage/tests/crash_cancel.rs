//! Cancelling the process-crash runner must not leave its store running. The
//! runner gets a stub for ClickHouse, the first arm, which only sleeps.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(30);

/// Kills and reaps a child that a failed assertion would otherwise leave.
struct Owned(Child);

impl Drop for Owned {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn signal(name: &str, pid: &str) -> bool {
    Command::new("/bin/kill")
        .args([name, pid])
        .stderr(Stdio::null())
        .status()
        .expect("kill")
        .success()
}

#[test]
fn sigterm_stops_the_runners_own_store_and_nothing_else() {
    let directory = std::env::temp_dir().join(format!("obs-cancel-{}", std::process::id()));
    fs::create_dir(&directory).expect("directory");
    let stub = directory.join("stub");
    let pid_file = directory.join("pid");
    fs::write(
        &stub,
        format!(
            "#!/bin/sh\necho $$ > '{0}.new' && /bin/mv '{0}.new' '{0}'\nexec /bin/sleep 60\n",
            pid_file.display()
        ),
    )
    .expect("stub");
    fs::set_permissions(&stub, fs::Permissions::from_mode(0o700)).expect("mode");

    let mut bystander = Owned(
        Command::new("/bin/sleep")
            .arg("60")
            .spawn()
            .expect("bystander"),
    );
    // Only the ClickHouse path is used before the store is ready.
    let mut runner = Owned(
        Command::new(env!("CARGO_BIN_EXE_storage-crash"))
            .args([&stub, &stub, &stub, &stub, &directory.join("report.json")])
            .env("TMPDIR", &directory)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("runner"),
    );

    let deadline = Instant::now() + WAIT;
    while !pid_file.exists() {
        assert!(Instant::now() < deadline, "the stub never started");
        sleep(Duration::from_millis(20));
    }
    let store = fs::read_to_string(&pid_file)
        .expect("pid")
        .trim()
        .to_owned();
    assert!(signal("-0", &store), "the stub is running");

    assert!(signal("-TERM", &runner.0.id().to_string()));
    let status = loop {
        if let Some(status) = runner.0.try_wait().expect("wait") {
            break status;
        }
        assert!(Instant::now() < deadline, "the runner did not exit");
        sleep(Duration::from_millis(20));
    };

    let alive = signal("-0", &store);
    if alive {
        signal("-KILL", &store);
    }
    assert!(!alive, "the store outlived the runner");
    // It ran its own cleanup and exited, rather than dying of the signal.
    assert_eq!(status.code(), Some(1), "{status:?}");
    assert!(bystander.0.try_wait().expect("wait").is_none());
    fs::remove_dir_all(&directory).expect("cleanup");
}
