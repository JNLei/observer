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
use serde_json::Value as Json;
use std::fs::{DirBuilder, OpenOptions};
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
const SIGKILL: i32 = 9;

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
        let mut child = Command::new(&self.binary)
            .arg("check")
            .arg("-db")
            .arg(self.directory.join("db"))
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        // Blocks its thread, so no caller's timeout can end it.
        let deadline = std::time::Instant::now() + CHECK_WAIT;
        while child.try_wait()?.is_none() {
            if std::time::Instant::now() >= deadline {
                child.kill()?;
                child.wait()?;
                bail!("check did not finish in {CHECK_WAIT:?}");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let output = child.wait_with_output()?;
        ensure!(
            output.status.success(),
            "check failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout)
            .split_whitespace()
            .nth(1)
            .and_then(|rows| rows.parse().ok())
            .context("check output")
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
fn kill_live(owned: &mut Option<Child>) -> Result<u32> {
    let child = owned.as_mut().context("bbolt-trial is not running")?;
    let pid = child.id();
    if let Some(status) = child.try_wait()? {
        bail!("bbolt-trial {pid} had exited before the kill: {status}");
    }
    child
        .kill()
        .with_context(|| format!("killing bbolt-trial {pid}"))?;
    let status = child.wait()?;
    *owned = None;
    died_of_sigkill(pid, status)?;
    Ok(pid)
}

fn died_of_sigkill(pid: u32, status: ExitStatus) -> Result<()> {
    ensure!(
        status.signal() == Some(SIGKILL),
        "bbolt-trial {pid} was not ended by SIGKILL: {status}"
    );
    Ok(())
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
        assert!(died_of_sigkill(1, ExitStatus::from_raw(SIGKILL)).is_ok());
        for raw in [0, 3 << 8, 15, 6] {
            assert!(
                died_of_sigkill(1, ExitStatus::from_raw(raw)).is_err(),
                "{raw}"
            );
        }
    }
}
