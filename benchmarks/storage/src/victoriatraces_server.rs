//! Runs the pinned VictoriaTraces for the suite: a child process over a private
//! directory, listening only on a Unix socket in it, with a relay in front that
//! can lose an insert's reply. The server authenticates nobody, so the
//! directory's mode is what keeps other users out of it.

use crate::contract::StoreError;
use crate::harness::relay;
use crate::suite::Harness;
use crate::victoriatraces::{Connection, VictoriaTraces, QUERY_TIMEOUT};
use anyhow::{bail, ensure, Context, Result};
use std::fs::{DirBuilder, OpenOptions};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UnixListener;
use tokio::task::JoinSet;
use tokio::time::{sleep, Instant};

const READY_WAIT: Duration = Duration::from_secs(30);
/// Rows older than this are dropped, with a 200 reply.
pub(crate) const RETENTION: &str = "7d";

pub struct VictoriaTracesServer {
    binary: PathBuf,
    directory: PathBuf,
    child: Option<Child>,
    lose_reply: Arc<AtomicBool>,
    connections: Arc<AtomicU64>,
    _relay: JoinSet<()>,
}

impl VictoriaTracesServer {
    /// Start the server in `directory`, which must be new and short enough for a
    /// Unix socket path.
    pub async fn start(binary: &Path, directory: &Path) -> Result<Self> {
        DirBuilder::new()
            .mode(0o700)
            .create(directory)
            .with_context(|| format!("creating {}", directory.display()))?;
        let lose_reply = Arc::new(AtomicBool::new(false));
        let connections = Arc::new(AtomicU64::new(0));
        let listener = UnixListener::bind(directory.join("relay"))?;
        let mut tasks = JoinSet::new();
        let target = directory.join("vt");
        let (armed, accepted) = (lose_reply.clone(), connections.clone());
        tasks.spawn(async move {
            let mut running = JoinSet::new();
            while let Ok((client, _)) = listener.accept().await {
                accepted.fetch_add(1, Ordering::SeqCst);
                while running.try_join_next().is_some() {}
                running.spawn(relay(
                    client,
                    target.clone(),
                    armed.clone(),
                    b"POST /insert/",
                ));
            }
        });
        let mut server = VictoriaTracesServer {
            binary: binary.canonicalize()?,
            directory: directory.to_owned(),
            child: None,
            lose_reply,
            connections,
            _relay: tasks,
        };
        server.spawn().await?;
        Ok(server)
    }

    /// The socket the adapter connects to.
    pub(crate) fn socket(&self) -> PathBuf {
        self.directory.join("relay")
    }

    pub fn adapter(&self) -> VictoriaTraces {
        VictoriaTraces::new(self.socket())
    }

    pub fn plain_adapter(&self) -> VictoriaTraces {
        VictoriaTraces::without_barrier(self.socket())
    }

    /// Connections the relay has taken.
    pub(crate) fn connections(&self) -> u64 {
        self.connections.load(Ordering::SeqCst)
    }

    pub(crate) fn directory(&self) -> &Path {
        &self.directory
    }

    pub(crate) fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(Child::id)
    }

    /// The partition snapshots the server holds.
    pub(crate) async fn snapshots(&self) -> Result<Vec<String>> {
        let mut connection = Connection::open(&self.socket(), QUERY_TIMEOUT).await?;
        let reply = connection
            .internal("/internal/partition/snapshot/list")
            .await?;
        Ok(serde_json::from_slice(&reply)?)
    }

    pub(crate) async fn spawn(&mut self) -> Result<()> {
        let socket = self.directory.join("vt");
        if socket.exists() {
            std::fs::remove_file(&socket)?;
        }
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.directory.join("victoria-traces.log"))?;
        let child = Command::new(&self.binary)
            .arg(format!("-httpListenAddr=unix:{}", socket.display()))
            .arg(format!(
                "-storageDataPath={}",
                self.directory.join("data").display()
            ))
            .arg(format!("-retentionPeriod={RETENTION}"))
            .arg(format!(
                "-search.maxQueryDuration={}ms",
                QUERY_TIMEOUT.as_millis()
            ))
            .current_dir(&self.directory)
            .env_clear()
            .env("GOMAXPROCS", "2")
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log)
            .spawn()
            .context("starting victoria-traces")?;
        self.child = Some(child);
        let deadline = Instant::now() + READY_WAIT;
        loop {
            match self.snapshots().await {
                Ok(_) => return Ok(()),
                Err(error) => match error.downcast::<StoreError>()? {
                    StoreError::Unavailable(_) | StoreError::Indeterminate(_) => {}
                    error => return Err(error.into()),
                },
            }
            if let Some(status) = self.child.as_mut().and_then(|c| c.try_wait().transpose()) {
                bail!(
                    "victoria-traces exited: {status:?}; see {}",
                    self.directory.display()
                );
            }
            ensure!(
                Instant::now() < deadline,
                "victoria-traces was not ready in time"
            );
            sleep(Duration::from_millis(50)).await;
        }
    }

    pub(crate) fn kill(&mut self) -> Result<()> {
        if let Some(mut child) = self.child.take() {
            child.kill()?;
            child.wait()?;
        }
        Ok(())
    }
}

impl Harness for VictoriaTracesServer {
    /// SIGKILL, then a new process over the same directory.
    async fn restart(&mut self) -> Result<()> {
        ensure!(self.child.is_some(), "victoria-traces is not running");
        self.kill()?;
        self.spawn().await
    }

    fn set_reply_loss(&mut self, on: bool) {
        self.lose_reply.store(on, Ordering::SeqCst);
    }
}

impl Drop for VictoriaTracesServer {
    fn drop(&mut self) {
        let _ = self.kill();
    }
}
