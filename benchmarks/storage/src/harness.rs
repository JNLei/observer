//! Runs the real Loki for the suite: a child process over a private directory,
//! and a relay in front of its socket that can lose a write's reply.

use crate::children::{Children, Kind, Owned};
use crate::contract::StoreError;
use crate::loki::exchange;
use crate::suite::Harness;
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use http_body_util::Full;
use hyper::Request;
use std::fs::{DirBuilder, OpenOptions};
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::task::JoinSet;
use tokio::time::{sleep, Instant};

const READY_WAIT: Duration = Duration::from_secs(75);

pub struct LokiHarness {
    binary: PathBuf,
    config: PathBuf,
    directory: PathBuf,
    grpc_port: u16,
    child: Option<Owned>,
    children: Children,
    lose_reply: Arc<AtomicBool>,
    _relay: JoinSet<()>,
}

/// Forward one connection. When armed and the connection opens with `write`, let
/// the store answer it and then hang up without passing the answer on.
pub(crate) async fn relay(
    mut client: UnixStream,
    target: PathBuf,
    lose_reply: Arc<AtomicBool>,
    write: &'static [u8],
) {
    let Ok(mut store) = UnixStream::connect(target).await else {
        return;
    };
    let mut first = vec![0; 64 * 1024];
    let Ok(read) = client.read(&mut first).await else {
        return;
    };
    let lose = first[..read].starts_with(write) && lose_reply.swap(false, Ordering::SeqCst);
    if store.write_all(&first[..read]).await.is_err() {
        return;
    }
    if !lose {
        let _ = tokio::io::copy_bidirectional(&mut client, &mut store).await;
        return;
    }
    let (mut request, _client) = client.split();
    let (mut answer, mut upstream) = store.split();
    let mut reply = [0; 512];
    tokio::select! {
        _ = answer.read(&mut reply) => {}
        _ = async {
            let _ = tokio::io::copy(&mut request, &mut upstream).await;
            std::future::pending::<()>().await
        } => {}
    }
}

impl LokiHarness {
    /// Start Loki in `directory`, which must be new and short enough for a Unix
    /// socket path.
    pub async fn start(binary: &Path, config: &Path, directory: &Path) -> Result<Self> {
        Self::start_counted(binary, config, directory, &Children::shared()).await
    }

    /// [`Self::start`] with Loki in the account of `children`.
    pub(crate) async fn start_counted(
        binary: &Path,
        config: &Path,
        directory: &Path,
        children: &Children,
    ) -> Result<Self> {
        // Loki takes the tenant from a header, so only this user may reach it.
        DirBuilder::new()
            .mode(0o700)
            .create(directory)
            .with_context(|| format!("creating {}", directory.display()))?;
        let grpc_port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let lose_reply = Arc::new(AtomicBool::new(false));
        let listener = UnixListener::bind(directory.join("relay"))?;
        let mut tasks = JoinSet::new();
        let target = directory.join("loki-http:0");
        let armed = lose_reply.clone();
        tasks.spawn(async move {
            let mut connections = JoinSet::new();
            while let Ok((client, _)) = listener.accept().await {
                while connections.try_join_next().is_some() {}
                connections.spawn(relay(client, target.clone(), armed.clone(), b"POST "));
            }
        });
        let mut harness = LokiHarness {
            binary: binary.canonicalize()?,
            config: config.canonicalize()?,
            directory: directory.to_owned(),
            grpc_port,
            child: None,
            children: children.clone(),
            lose_reply,
            _relay: tasks,
        };
        harness.spawn().await?;
        Ok(harness)
    }

    /// The socket the adapter connects to.
    pub fn socket(&self) -> PathBuf {
        self.directory.join("relay")
    }

    /// The socket Loki itself listens on, behind the relay.
    pub(crate) fn store_socket(&self) -> PathBuf {
        self.directory.join("loki-http:0")
    }

    /// Where Loki listens for gRPC.
    pub(crate) fn grpc(&self) -> SocketAddr {
        SocketAddr::from((Ipv4Addr::LOCALHOST, self.grpc_port))
    }

    pub(crate) async fn spawn(&mut self) -> Result<()> {
        let socket = self.store_socket();
        if socket.exists() {
            std::fs::remove_file(&socket)?;
        }
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.directory.join("loki.log"))?;
        let mut command = Command::new(&self.binary);
        command
            .arg("-config.expand-env=true")
            .arg(format!("-config.file={}", self.config.display()))
            .current_dir(&self.directory)
            .env_clear()
            .env("TRIAL_DIR", &self.directory)
            .env("LOKI_GRPC_PORT", self.grpc_port.to_string())
            .env("GOMAXPROCS", "2")
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log);
        let child = self.children.spawn(Kind::Store, &mut command);
        self.child = Some(child.context("starting loki")?);
        let deadline = Instant::now() + READY_WAIT;
        loop {
            let request = Request::builder()
                .uri("/ready")
                .header("host", "localhost")
                .body(Full::<Bytes>::default())?;
            match exchange(&socket, request).await {
                Ok((200, _)) => return Ok(()),
                Ok(_) | Err(StoreError::Unavailable(_) | StoreError::Indeterminate(_)) => {}
                Err(error) => return Err(error.into()),
            }
            if let Some(status) = self.child.as_mut().and_then(|c| c.try_wait().transpose()) {
                bail!("loki exited: {status:?}; see {}", self.directory.display());
            }
            ensure!(Instant::now() < deadline, "loki was not ready in time");
            sleep(Duration::from_millis(100)).await;
        }
    }

    pub(crate) fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(Owned::id)
    }

    pub(crate) fn kill(&mut self) -> Result<()> {
        if let Some(mut child) = self.child.take() {
            child.end()?;
        }
        Ok(())
    }
}

impl Harness for LokiHarness {
    /// SIGKILL, then a new process over the same directory.
    async fn restart(&mut self) -> Result<()> {
        ensure!(self.child.is_some(), "loki is not running");
        self.kill()?;
        self.spawn().await
    }

    fn set_reply_loss(&mut self, on: bool) {
        self.lose_reply.store(on, Ordering::SeqCst);
    }
}

impl Drop for LokiHarness {
    fn drop(&mut self) {
        let _ = self.kill();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::children::tests::{is_shared, program, stubborn};
    use std::io::ErrorKind;

    /// Says that it is ready, and is no Loki. It ends by itself.
    const STUB: &str = r#"#!/usr/bin/python3 -I
import socket
s = socket.socket(socket.AF_UNIX)
s.bind('loki-http:0')
s.listen()
s.settimeout(20)
while True:
    c, _ = s.accept()
    c.recv(65536)
    c.sendall(b'HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n')
    c.close()
"#;

    fn kind(error: &anyhow::Error) -> Option<ErrorKind> {
        error.downcast_ref::<std::io::Error>().map(|e| e.kind())
    }

    /// As every caller but the log reads starts it, with the stub ended again.
    async fn with_child() -> LokiHarness {
        let name = observer_observe::authority::random_hex::<6>().unwrap();
        let root = std::env::temp_dir().join(format!("obs-sh-{name}"));
        std::fs::create_dir(&root).unwrap();
        let stub = root.join("stub");
        program(&stub, STUB);
        let place = root.join("t");
        let server = LokiHarness::start(&stub, &stub, &place);
        let mut server = server.await.unwrap();
        assert!(is_shared(&server.children));
        assert!(server.pid().is_some());
        server.kill().unwrap();
        std::fs::remove_dir_all(root).unwrap();
        server
    }

    /// An error is the caller's at once, the process is not tried again, and a restart does
    /// not start another.
    #[tokio::test]
    async fn an_error_of_the_kill_is_returned_at_once() {
        let mut server = with_child().await;
        let (child, killed) = stubborn(&server.children);
        server.child = Some(child);
        let error = server.restart().await.unwrap_err();
        assert_eq!(kind(&error), Some(ErrorKind::PermissionDenied));
        assert!(server.pid().is_none() && server.kill().is_ok());
        drop(server);
        assert_eq!(killed.load(Ordering::SeqCst), 1);
        // Nobody to return it to.
        let mut server = with_child().await;
        let (child, killed) = stubborn(&server.children);
        server.child = Some(child);
        drop(server);
        assert_eq!(killed.load(Ordering::SeqCst), 1);
    }
}
