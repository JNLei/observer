//! Runs the pinned ClickHouse for the suite: a child process over a private
//! directory, listening on 127.0.0.1 only, its schema and users, and a relay in
//! front of it that can lose an insert's reply. Passwords are drawn at each start
//! and only their hashes are written, inside the private directory.

use crate::children::{Children, Kind, Owned};
use crate::clickhouse::{
    database, fields, user, ClickHouse, Pool, Role, QUERY_LIMIT, ROLES, SIGNALS, WRITE_LIMIT,
};
use crate::contract::Signal;
use crate::promote::Field;
use crate::suite::Harness;
use anyhow::{bail, ensure, Context, Result};
use sha2::{Digest, Sha256};
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::Read;
use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdListener};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::{sleep, Instant};

const READY_WAIT: Duration = Duration::from_secs(75);
/// The memory the server may use, unless a caller asks for another limit.
pub const MEMORY_LIMIT: u64 = 4 << 30;
/// Queries each user may run in a minute. Far above what the suite asks, so
/// that only the isolation proof, which lowers it, reaches a quota.
pub const QUOTA_QUERIES: u64 = 100_000;

pub struct ClickHouseServer {
    binary: PathBuf,
    directory: PathBuf,
    port: u16,
    relay: SocketAddr,
    /// Writer and reader of logs, then of spans.
    passwords: [String; 4],
    admin: Pool,
    child: Option<Owned>,
    children: Children,
    lose_reply: Arc<AtomicBool>,
    _relay: JoinSet<()>,
}

fn secret() -> Result<String> {
    let mut bytes = [0; 24];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

fn hash(password: &str) -> String {
    Sha256::digest(password)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn slot(signal: Signal, role: Role) -> usize {
    2 * usize::from(signal == Signal::Spans) + usize::from(role == Role::Reader)
}

/// Forward one connection. When armed and the request is an insert, let the
/// server answer it and then hang up without passing the answer on.
async fn relay(mut client: TcpStream, target: SocketAddr, lose_reply: Arc<AtomicBool>) {
    let Ok(mut server) = TcpStream::connect(target).await else {
        return;
    };
    let (mut from_client, mut to_client) = client.split();
    let (mut from_server, mut to_server) = server.split();
    let (mut request, mut reply) = (vec![0; 64 * 1024], vec![0; 64 * 1024]);
    let mut losing = false;
    loop {
        tokio::select! {
            read = from_client.read(&mut request) => {
                let Ok(read @ 1..) = read else { return };
                let head = &request[..read];
                // A request starts a read: the client waits for each reply.
                if head.starts_with(b"POST ")
                    && head.windows(12).any(|w| w == b"query=INSERT")
                {
                    losing |= lose_reply.swap(false, Ordering::SeqCst);
                }
                if to_server.write_all(head).await.is_err() {
                    return;
                }
            }
            read = from_server.read(&mut reply) => {
                let Ok(read @ 1..) = read else { return };
                if losing || to_client.write_all(&reply[..read]).await.is_err() {
                    return;
                }
            }
        }
    }
}

impl ClickHouseServer {
    /// Start a server in `directory`, which must not exist, and set up its
    /// databases, users and quotas.
    pub async fn start(binary: &Path, directory: &Path) -> Result<Self> {
        Self::start_limited(binary, directory, MEMORY_LIMIT).await
    }

    /// [`Self::start`] with `memory` bytes as the server's limit.
    pub async fn start_limited(binary: &Path, directory: &Path, memory: u64) -> Result<Self> {
        Self::start_counted(binary, directory, memory, &Children::shared()).await
    }

    /// [`Self::start_limited`] with the server in the account of `children`.
    pub(crate) async fn start_counted(
        binary: &Path,
        directory: &Path,
        memory: u64,
        children: &Children,
    ) -> Result<Self> {
        DirBuilder::new()
            .mode(0o700)
            .create(directory)
            .with_context(|| format!("creating {}", directory.display()))?;
        let directory = directory.canonicalize()?;
        let port = StdListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let target = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        let admin_password = secret()?;
        write_config(&directory, port, memory, &hash(&admin_password))?;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let relay_address = listener.local_addr()?;
        let lose_reply = Arc::new(AtomicBool::new(false));
        let armed = lose_reply.clone();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let mut connections = JoinSet::new();
            while let Ok((client, _)) = listener.accept().await {
                while connections.try_join_next().is_some() {}
                connections.spawn(relay(client, target, armed.clone()));
            }
        });
        let mut server = ClickHouseServer {
            binary: binary.canonicalize()?,
            directory,
            port,
            relay: relay_address,
            passwords: [secret()?, secret()?, secret()?, secret()?],
            admin: Pool::new(target, "admin".into(), admin_password),
            child: None,
            children: children.clone(),
            lose_reply,
            _relay: tasks,
        };
        server.spawn().await?;
        server.set_up().await?;
        Ok(server)
    }

    /// An adapter for this server, connecting through the relay.
    pub fn adapter(&self) -> ClickHouse {
        ClickHouse::new(self.relay, |signal, role| self.password(signal, role))
    }

    pub(crate) fn password(&self, signal: Signal, role: Role) -> String {
        self.passwords[slot(signal, role)].clone()
    }

    pub(crate) fn address(&self) -> SocketAddr {
        SocketAddr::from((Ipv4Addr::LOCALHOST, self.port))
    }

    /// Where the relay listens, in this process.
    pub(crate) fn relay(&self) -> SocketAddr {
        self.relay
    }

    pub(crate) fn directory(&self) -> &Path {
        &self.directory
    }

    /// The administrator's own connections, straight to the server, for the
    /// layout experiment.
    pub(crate) fn admin_pool(&self, wait: Duration) -> Pool {
        self.admin.sibling(wait)
    }

    pub(crate) fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(Owned::id)
    }

    /// Run one statement as the administrator, for setup and proofs.
    pub(crate) async fn admin(&self, statement: &str) -> Result<String> {
        let reply = self.admin.send(&[], statement.into()).await?;
        let body = String::from_utf8_lossy(&reply.body).into_owned();
        ensure!(reply.status == 200 && reply.code.is_none(), "{body}");
        Ok(body.trim_end().to_owned())
    }

    async fn set_up(&self) -> Result<()> {
        let query = QUERY_LIMIT.as_secs();
        let write = WRITE_LIMIT.as_secs();
        // A reader may change one setting, downwards: its own time limit.
        self.admin(&format!(
            "CREATE SETTINGS PROFILE obs_reader SETTINGS readonly = 1, \
             max_execution_time = {query} MIN 0.001 MAX {query} CHANGEABLE_IN_READONLY"
        ))
        .await?;
        self.admin(&format!(
            "CREATE SETTINGS PROFILE obs_writer SETTINGS async_insert = 0 READONLY, \
             lightweight_deletes_sync = 2 READONLY, \
             max_execution_time = {write} MIN 0.001 MAX {write}"
        ))
        .await?;
        for signal in SIGNALS {
            let database = database(signal);
            self.admin(&format!("CREATE DATABASE {database}")).await?;
            self.admin(&table(signal)).await?;
            for role in ROLES {
                let user = user(signal, role);
                let (profile, grant) = match role {
                    Role::Writer => (
                        "obs_writer",
                        "INSERT, ALTER DELETE, SELECT(tenant, record_id)",
                    ),
                    Role::Reader => ("obs_reader", "SELECT"),
                };
                self.admin(&format!(
                    "CREATE USER {user} IDENTIFIED WITH sha256_hash BY '{}' \
                     HOST IP '127.0.0.1' SETTINGS PROFILE {profile}",
                    hash(&self.password(signal, role))
                ))
                .await?;
                self.admin(&format!("GRANT {grant} ON {database}.records TO {user}"))
                    .await?;
                self.admin(&format!(
                    "CREATE QUOTA {user} FOR INTERVAL 1 minute MAX queries = {QUOTA_QUERIES} \
                     TO {user}"
                ))
                .await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn spawn(&mut self) -> Result<()> {
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.directory.join("output.log"))?;
        let mut command = Command::new(&self.binary);
        command
            .arg("server")
            .arg("--config-file=config.xml")
            .current_dir(&self.directory)
            .env_clear()
            // Without this a parent process watches a forked server, and
            // killing the parent leaves the server running.
            .env("CLICKHOUSE_WATCHDOG_ENABLE", "0")
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log);
        let child = self.children.spawn(Kind::Store, &mut command);
        self.child = Some(child.context("starting clickhouse")?);
        let deadline = Instant::now() + READY_WAIT;
        loop {
            // A query, not only the port: it needs the users loaded.
            if self.admin("SELECT 1").await.is_ok_and(|one| one == "1") {
                return Ok(());
            }
            if let Some(status) = self.child.as_mut().and_then(|c| c.try_wait().transpose()) {
                bail!(
                    "clickhouse exited: {status:?}; see {}",
                    self.directory.display()
                );
            }
            ensure!(
                Instant::now() < deadline,
                "clickhouse was not ready in time"
            );
            sleep(Duration::from_millis(100)).await;
        }
    }

    pub(crate) fn kill(&mut self) -> Result<()> {
        if let Some(mut child) = self.child.take() {
            child.end()?;
        }
        Ok(())
    }
}

/// The columns of a signal's table, for this schema and the layout
/// experiment's.
pub(crate) fn columns(signal: Signal) -> String {
    let promoted: String = fields(signal)
        .iter()
        .map(|field| {
            let kind = match field {
                // In the sort key, so not nullable.
                Field::Service => "LowCardinality(String)",
                f if f.is_int() => "Nullable(UInt64)",
                _ => "Nullable(String)",
            };
            format!("{} {kind}, ", field.name())
        })
        .collect();
    format!(
        "tenant LowCardinality(String), time_ns UInt64, record_id String, \
         list_version UInt16, present UInt32, rejected UInt32, {promoted}payload String"
    )
}

/// Every table's settings: no remembered inserts, and syncs before a reply.
pub(crate) const TABLE_SETTINGS: &str = "non_replicated_deduplication_window = 0, \
     fsync_after_insert = 1, fsync_part_directory = 1, \
     min_rows_to_fsync_after_merge = 1, min_compressed_bytes_to_fsync_after_merge = 1";

/// The table of a signal. Ordered by tenant, service and time; other layouts are
/// compared by TEST-064, in [`crate::layout`].
fn table(signal: Signal) -> String {
    format!(
        "CREATE TABLE {}.records ({}) ENGINE = MergeTree ORDER BY (tenant, service, time_ns) \
         SETTINGS {TABLE_SETTINGS}",
        database(signal),
        columns(signal)
    )
}

fn write_config(directory: &Path, port: u16, memory: u64, admin_hash: &str) -> Result<()> {
    let root = directory.to_str().context("directory is not UTF-8")?;
    ensure!(
        !root.contains(['<', '&']),
        "directory cannot go into an XML file"
    );
    // Only the HTTP port, on the loopback address. No crash reports leave.
    let config = format!(
        "<clickhouse>
  <path>{root}/data/</path>
  <tmp_path>{root}/tmp/</tmp_path>
  <user_files_path>{root}/user_files/</user_files_path>
  <format_schema_path>{root}/format_schemas/</format_schema_path>
  <listen_host>127.0.0.1</listen_host>
  <http_port>{port}</http_port>
  <max_server_memory_usage>{memory}</max_server_memory_usage>
  <logger><level>information</level><log>{root}/server.log</log>\
<errorlog>{root}/error.log</errorlog><console>0</console></logger>
  <user_directories>
    <users_xml><path>{root}/users.xml</path></users_xml>
    <local_directory><path>{root}/access/</path></local_directory>
  </user_directories>
  <access_control_improvements>\
<settings_constraints_replace_previous>true</settings_constraints_replace_previous>\
</access_control_improvements>
  <send_crash_reports><enabled>false</enabled></send_crash_reports>
  <query_log><database>system</database><table>query_log</table>\
<flush_interval_milliseconds>500</flush_interval_milliseconds></query_log>
  <part_log><database>system</database><table>part_log</table>\
<flush_interval_milliseconds>500</flush_interval_milliseconds></part_log>
</clickhouse>
"
    );
    let users = format!(
        "<clickhouse>
  <profiles><default/></profiles>
  <users><admin>
    <password_sha256_hex>{admin_hash}</password_sha256_hex>
    <networks><ip>127.0.0.1</ip></networks>
    <profile>default</profile><quota>default</quota>
    <access_management>1</access_management>
  </admin></users>
  <quotas><default/></quotas>
</clickhouse>
"
    );
    std::fs::write(directory.join("config.xml"), config)?;
    std::fs::write(directory.join("users.xml"), users)?;
    Ok(())
}

impl Harness for ClickHouseServer {
    /// SIGKILL, then a new process over the same directory.
    async fn restart(&mut self) -> Result<()> {
        ensure!(self.child.is_some(), "clickhouse is not running");
        self.kill()?;
        self.spawn().await
    }

    fn set_reply_loss(&mut self, on: bool) {
        self.lose_reply.store(on, Ordering::SeqCst);
    }
}

impl Drop for ClickHouseServer {
    fn drop(&mut self) {
        let _ = self.kill();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::children::tests::{is_shared, program, stubborn};
    use std::io::ErrorKind;

    /// Answers 1 to every statement, and is no ClickHouse. It ends by itself.
    const STUB: &str = r#"#!/usr/bin/python3 -I
import http.server, os, re, threading

class Answer(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get('Content-Length', 0)))
        self.send_response(200)
        self.send_header('Content-Length', '2')
        self.end_headers()
        self.wfile.write(b'1\n')

    do_GET = do_POST

threading.Timer(20, os._exit, [1]).start()
port = re.search('<http_port>([0-9]+)<', open('config.xml').read()).group(1)
http.server.HTTPServer(('127.0.0.1', int(port)), Answer).serve_forever()
"#;

    fn kind(error: &anyhow::Error) -> Option<ErrorKind> {
        error.downcast_ref::<std::io::Error>().map(|e| e.kind())
    }

    /// As every caller but the log reads starts it, with the stub ended again.
    async fn with_child() -> ClickHouseServer {
        let name = observer_observe::authority::random_hex::<6>().unwrap();
        let root = std::env::temp_dir().join(format!("obs-sh-{name}"));
        std::fs::create_dir(&root).unwrap();
        let stub = root.join("stub");
        program(&stub, STUB);
        let place = root.join("t");
        let server = ClickHouseServer::start(&stub, &place);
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
