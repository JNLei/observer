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
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UnixListener;
use tokio::task::JoinSet;
use tokio::time::{sleep, Instant};

const READY_WAIT: Duration = Duration::from_secs(20);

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

    /// SIGKILL, and wait for the process to be gone.
    pub(crate) fn kill(&mut self) -> Result<()> {
        if let Some(mut child) = self.child.take() {
            child.kill()?;
            child.wait()?;
        }
        Ok(())
    }

    /// bbolt's page check and the index check over the file of a stopped
    /// process. Returns the number of rows in it, every tenant's.
    pub(crate) fn check(&self) -> Result<u64> {
        ensure!(self.child.is_none(), "checking a running store");
        let output = Command::new(&self.binary)
            .arg("check")
            .arg("-db")
            .arg(self.directory.join("db"))
            .env_clear()
            .stdin(Stdio::null())
            .output()?;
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
        ensure!(self.child.is_some(), "bbolt-trial is not running");
        self.kill()?;
        self.spawn().await
    }

    fn set_reply_loss(&mut self, on: bool) {
        self.lose_reply.store(on, Ordering::SeqCst);
    }
}

impl Drop for BboltServer {
    fn drop(&mut self) {
        let _ = self.kill();
    }
}
