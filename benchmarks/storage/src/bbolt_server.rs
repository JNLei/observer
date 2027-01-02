//! Runs the benchmark-only bbolt process for the suite: a child over a private
//! directory, with a relay in front of its socket that can lose a write's reply.

use crate::bbolt::Bbolt;
use crate::contract::StoreError;
use crate::harness::relay;
use crate::loki::exchange;
use crate::suite::Harness;
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use http_body_util::Full;
use hyper::Request;
use serde_json::{json, Value as Json};
use std::fmt;
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UnixListener;
use tokio::task::JoinSet;
use tokio::time::{sleep, Instant};

const READY_WAIT: Duration = Duration::from_secs(20);
const CHECK_WAIT: Duration = Duration::from_secs(60);
/// The most of a check's standard error quoted in its failure.
const QUOTED_BYTES: u64 = 4096;
const SIGKILL: i32 = 9;

/// What became of the process that was to be killed.
#[derive(Clone, Debug)]
pub(crate) enum Ending {
    /// It was running, and SIGKILL ended it.
    Killed(u32),
    /// It had already ended by itself.
    Exited(u32, ExitStatus),
    /// It was running at the kill, but what ended it was not SIGKILL.
    Otherwise(u32, ExitStatus),
    /// It is not known to be gone.
    Unconfirmed(String),
}

impl Ending {
    /// Whether the process is known to be gone, so that nothing writes its file.
    pub(crate) fn reaped(&self) -> bool {
        !matches!(self, Ending::Unconfirmed(_))
    }

    pub(crate) fn json(&self) -> Json {
        let (outcome, pid, status) = match self {
            Ending::Killed(pid) => ("sigkill", Some(*pid), None),
            Ending::Exited(pid, status) => ("exited_before_kill", Some(*pid), Some(status)),
            Ending::Otherwise(pid, status) => ("ended_otherwise", Some(*pid), Some(status)),
            Ending::Unconfirmed(_) => ("unconfirmed", None, None),
        };
        json!({
            "outcome": outcome,
            "pid": pid,
            "status": status.map(ToString::to_string),
            "detail": self.to_string(),
        })
    }
}

impl fmt::Display for Ending {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Ending::Killed(pid) => write!(f, "bbolt-trial {pid} was ended by SIGKILL"),
            Ending::Exited(pid, status) => {
                write!(f, "bbolt-trial {pid} had exited before the kill: {status}")
            }
            Ending::Otherwise(pid, status) => {
                write!(f, "bbolt-trial {pid} was not ended by SIGKILL: {status}")
            }
            Ending::Unconfirmed(why) => f.write_str(why),
        }
    }
}

pub struct BboltServer {
    binary: PathBuf,
    directory: PathBuf,
    child: Option<Child>,
    /// What the running process says it opened the database with.
    settings: Json,
    lose_reply: Arc<AtomicBool>,
    _relay: JoinSet<()>,
}

impl BboltServer {
    /// Start a process in `directory`, which must be new and short enough for a
    /// Unix socket path.
    pub async fn start(binary: &Path, directory: &Path) -> Result<Self> {
        // The process takes the tenant from the request, so only this user may
        // reach it.
        DirBuilder::new()
            .mode(0o700)
            .create(directory)
            .with_context(|| format!("creating {}", directory.display()))?;
        let lose_reply = Arc::new(AtomicBool::new(false));
        let listener = UnixListener::bind(directory.join("relay"))?;
        let mut tasks = JoinSet::new();
        let target = directory.join("s");
        let armed = lose_reply.clone();
        tasks.spawn(async move {
            let mut connections = JoinSet::new();
            while let Ok((client, _)) = listener.accept().await {
                while connections.try_join_next().is_some() {}
                connections.spawn(relay(
                    client,
                    target.clone(),
                    armed.clone(),
                    b"POST /write ",
                ));
            }
        });
        let mut server = BboltServer {
            binary: binary.canonicalize()?,
            directory: directory.to_owned(),
            child: None,
            settings: Json::Null,
            lose_reply,
            _relay: tasks,
        };
        server.spawn().await?;
        Ok(server)
    }

    /// An adapter for this process, connecting through the relay.
    pub fn adapter(&self) -> Bbolt {
        Bbolt::new(self.directory.join("relay"))
    }

    pub(crate) fn settings(&self) -> &Json {
        &self.settings
    }

    pub(crate) fn directory(&self) -> &Path {
        &self.directory
    }

    pub(crate) async fn spawn(&mut self) -> Result<()> {
        let socket = self.directory.join("s");
        if socket.exists() {
            std::fs::remove_file(&socket)?;
        }
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.directory.join("bbolt.log"))?;
        let child = Command::new(&self.binary)
            .arg("serve")
            .arg("-db")
            .arg(self.directory.join("db"))
            .arg("-socket")
            .arg(&socket)
            .env_clear()
            .env("GOMAXPROCS", "2")
            // Held open: the process exits when this end goes away.
            .stdin(Stdio::piped())
            .stdout(log.try_clone()?)
            .stderr(log)
            .spawn()
            .context("starting bbolt-trial")?;
        self.child = Some(child);
        let deadline = Instant::now() + READY_WAIT;
        loop {
            let request = Request::builder()
                .uri("/ready")
                .header("host", "localhost")
                .body(Full::<Bytes>::default())?;
            match exchange(&socket, request).await {
                Ok((200, body)) => {
                    self.settings = serde_json::from_slice(&body)?;
                    for name in ["no_sync", "no_grow_sync", "no_freelist_sync"] {
                        ensure!(
                            self.settings[name] == false,
                            "{name} is {}",
                            self.settings[name]
                        );
                    }
                    return Ok(());
                }
                Ok(_) | Err(StoreError::Unavailable(_) | StoreError::Indeterminate(_)) => {}
                Err(error) => return Err(error.into()),
            }
            if let Some(status) = self.child.as_mut().and_then(|c| c.try_wait().transpose()) {
                bail!(
                    "bbolt-trial exited: {status:?}; see {}",
                    self.directory.display()
                );
            }
            ensure!(
                Instant::now() < deadline,
                "bbolt-trial was not ready in time"
            );
            sleep(Duration::from_millis(5)).await;
        }
    }

    /// SIGKILL the running process and reap it. Returns its PID. Fails if there
    /// is no process, if it had already exited, or if SIGKILL did not end it.
    pub(crate) fn kill(&mut self) -> Result<u32> {
        kill_live(&mut self.child)
    }

    /// SIGKILL and reap the process if it is running, and say what was seen.
    pub(crate) fn end(&mut self) -> Ending {
        end_live(&mut self.child)
    }

    /// End whatever process is left, for cleanup. Proves nothing about it.
    fn discard(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// bbolt's page check and the index check over the file of a stopped
    /// process. Returns the number of rows in it, every tenant's.
    pub(crate) fn check(&self) -> Result<u64> {
        ensure!(self.child.is_none(), "checking a running store");
        let mut command = Command::new(&self.binary);
        command
            .arg("check")
            .arg("-db")
            .arg(self.directory.join("db"))
            .env_clear();
        run_check(command, &self.directory, CHECK_WAIT)
    }
}

impl Harness for BboltServer {
    /// SIGKILL, then a new process over the same file.
    async fn restart(&mut self) -> Result<()> {
        self.kill()?;
        self.spawn().await
    }

    fn set_reply_loss(&mut self, on: bool) {
        self.lose_reply.store(on, Ordering::SeqCst);
    }
}

impl Drop for BboltServer {
    fn drop(&mut self) {
        self.discard();
    }
}

/// A SIGKILL from anyone else after the liveness check would look the same.
fn end_live(owned: &mut Option<Child>) -> Ending {
    let Some(child) = owned.as_mut() else {
        return Ending::Unconfirmed("bbolt-trial is not running".into());
    };
    let pid = child.id();
    let unconfirmed = |what: &str, error: io::Error| {
        Ending::Unconfirmed(format!(
            "bbolt-trial {pid} was not confirmed gone: {what}: {error}"
        ))
    };
    let ending = match child.try_wait() {
        Err(error) => return unconfirmed("checking it", error),
        Ok(Some(status)) => Ending::Exited(pid, status),
        Ok(None) => {
            if let Err(error) = child.kill() {
                return unconfirmed("killing it", error);
            }
            match child.wait() {
                Err(error) => return unconfirmed("waiting for it", error),
                Ok(status) => killed(pid, status),
            }
        }
    };
    *owned = None;
    ending
}

/// What a process that was running at the kill is recorded as.
fn killed(pid: u32, status: ExitStatus) -> Ending {
    if status.signal() == Some(SIGKILL) {
        Ending::Killed(pid)
    } else {
        Ending::Otherwise(pid, status)
    }
}

fn kill_live(owned: &mut Option<Child>) -> Result<u32> {
    match end_live(owned) {
        Ending::Killed(pid) => Ok(pid),
        other => bail!("{other}"),
    }
}

/// What waiting for a check needs of its process, so that the time limit can be
/// tested without one.
pub(crate) trait Awaited {
    fn try_wait(&mut self) -> io::Result<Option<ExitStatus>>;
    fn kill(&mut self) -> io::Result<()>;
    fn wait(&mut self) -> io::Result<ExitStatus>;
}

impl Awaited for Child {
    fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        Child::try_wait(self)
    }
    fn kill(&mut self) -> io::Result<()> {
        Child::kill(self)
    }
    fn wait(&mut self) -> io::Result<ExitStatus> {
        Child::wait(self)
    }
}

/// Blocks its thread, so no caller's timeout can end it.
fn wait_within(child: &mut impl Awaited, limit: Duration) -> Result<ExitStatus> {
    let deadline = std::time::Instant::now() + limit;
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(status);
        }
        if std::time::Instant::now() >= deadline {
            child.kill().context("ending a check that did not finish")?;
            child.wait()?;
            bail!("check did not finish in {limit:?}");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Run an offline check with its output in files, which do not fill up and stop
/// it as a pipe nobody reads would. In `directory`, standard error is added to
/// `check.log` and standard output replaces `check.out`. Returns the row count.
fn run_check(mut command: Command, directory: &Path, limit: Duration) -> Result<u64> {
    let (log_path, out_path) = (directory.join("check.log"), directory.join("check.out"));
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)?;
    let before = log.metadata()?.len();
    let mut child = command
        .stdin(Stdio::null())
        .stdout(File::create(&out_path)?)
        .stderr(log)
        .spawn()
        .context("starting the check")?;
    let status = wait_within(&mut child, limit).with_context(|| quoted(&log_path, before))?;
    ensure!(
        status.success(),
        "check failed: {status}; {}",
        quoted(&log_path, before)
    );
    let mut output = String::new();
    File::open(&out_path)?
        .take(QUOTED_BYTES)
        .read_to_string(&mut output)?;
    output
        .split_whitespace()
        .nth(1)
        .and_then(|rows| rows.parse().ok())
        .context("check output")
}

/// The end of what was added to the file at `path` after byte `from`, and where
/// all of it is.
fn quoted(path: &Path, from: u64) -> String {
    let read = || -> io::Result<Vec<u8>> {
        let mut file = File::open(path)?;
        let length = file.metadata()?.len();
        file.seek(SeekFrom::Start(
            from.max(length.saturating_sub(QUOTED_BYTES)),
        ))?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        Ok(bytes)
    };
    let said = match read() {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(error) => format!("unreadable: {error}"),
    };
    format!("stderr, whole in {}: {said}", path.display())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A disposable shell as the owned child. Nothing here runs the store.
    fn child(script: &str) -> Option<Child> {
        Some(
            Command::new("/bin/sh")
                .args(["-c", script])
                .stdin(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }

    #[test]
    fn a_running_child_is_reaped_as_killed() {
        let mut owned = child("exec sleep 30");
        let pid = owned.as_ref().unwrap().id();
        assert_eq!(kill_live(&mut owned).unwrap(), pid);
        assert!(owned.is_none());
    }

    #[test]
    fn a_missing_child_is_a_failure() {
        let said = kill_live(&mut None).unwrap_err().to_string();
        assert!(said.contains("not running"), "{said}");
    }

    #[test]
    fn a_child_that_already_ended_is_a_failure_however_it_ended() {
        for script in ["exit 0", "exit 3", "kill -TERM $$", "kill -KILL $$"] {
            let mut owned = child(script);
            while owned.as_mut().unwrap().try_wait().unwrap().is_none() {
                std::thread::sleep(Duration::from_millis(5));
            }
            let said = kill_live(&mut owned).unwrap_err().to_string();
            assert!(said.contains("exited before the kill"), "{script}: {said}");
        }
    }

    #[test]
    fn only_sigkill_counts_as_killed() {
        // Raw wait statuses: a signal in the low byte, an exit code above it.
        let ending = killed(1, ExitStatus::from_raw(SIGKILL));
        assert_eq!(ending.json()["outcome"], "sigkill");
        for raw in [0, 3 << 8, 15, 6] {
            let ending = killed(1, ExitStatus::from_raw(raw));
            assert_eq!(ending.json()["outcome"], "ended_otherwise", "{raw}");
            assert!(ending.reaped());
        }
        assert!(!Ending::Unconfirmed("unknown".into()).reaped());
    }

    /// A check that never finishes, and no process at all.
    #[derive(Default)]
    struct Stuck {
        killed: bool,
        waited: bool,
        unkillable: bool,
    }

    impl Awaited for Stuck {
        fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
            Ok(None)
        }
        fn kill(&mut self) -> io::Result<()> {
            if self.unkillable {
                return Err(io::Error::other("refused"));
            }
            self.killed = true;
            Ok(())
        }
        fn wait(&mut self) -> io::Result<ExitStatus> {
            self.waited = true;
            Ok(ExitStatus::from_raw(SIGKILL))
        }
    }

    #[test]
    fn a_check_past_its_limit_is_ended_and_reaped() {
        let mut stuck = Stuck::default();
        let error = wait_within(&mut stuck, Duration::from_millis(20)).unwrap_err();
        assert!(error.to_string().contains("did not finish"), "{error:#}");
        assert!(stuck.killed && stuck.waited);

        // If it cannot be killed, nothing waits for it for ever.
        let mut stuck = Stuck {
            unkillable: true,
            ..Stuck::default()
        };
        assert!(wait_within(&mut stuck, Duration::ZERO).is_err());
        assert!(!stuck.waited);
    }

    /// A disposable shell that writes and exits by itself, in place of a check.
    fn shell(script: &str) -> Command {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", script]);
        command
    }

    /// Several times a pipe's buffer, to standard error.
    const LOUD: &str = "i=0; while [ $i -lt 3000 ]; do printf '%0100d\\n' $i >&2; i=$((i+1)); done";

    #[test]
    fn a_loud_check_does_not_stall_and_its_words_are_kept() {
        let directory = PathBuf::from(format!("/tmp/obs-check-{}", std::process::id()));
        std::fs::create_dir(&directory).unwrap();
        let limit = Duration::from_secs(30);

        let passing = format!("{LOUD}; echo ok 5 rows");
        assert_eq!(run_check(shell(&passing), &directory, limit).unwrap(), 5);
        let first = std::fs::metadata(directory.join("check.log"))
            .unwrap()
            .len();
        assert!(first > 256 * 1024, "{first}");

        // Loud on both streams, then failing.
        let failing = format!("{LOUD}; ( {LOUD} ) 2>&1; echo last-words >&2; exit 1");
        let error = run_check(shell(&failing), &directory, limit).unwrap_err();
        let error = format!("{error:#}");
        assert!(error.contains("check failed"), "{error}");
        assert!(error.contains("last-words") && error.contains("check.log"));
        assert!(error.len() < 2 * QUOTED_BYTES as usize, "{}", error.len());
        let both = std::fs::metadata(directory.join("check.log"))
            .unwrap()
            .len();
        assert!(both > first, "the first check's words were dropped");
        let out = std::fs::metadata(directory.join("check.out"))
            .unwrap()
            .len();
        assert!(out > 256 * 1024, "{out}");
        std::fs::remove_dir_all(directory).unwrap();
    }
}
