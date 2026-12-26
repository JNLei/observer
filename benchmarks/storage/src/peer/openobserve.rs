//! The pinned OpenObserve OSS binary as a child process over a private
//! directory, and the two searches the peer run needs. It listens on loopback
//! only, and a sandbox profile refuses every other outbound connection.

use anyhow::{bail, ensure, Context, Result};
use base64::Engine;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{client::conn::http1, Request};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value as Json};
use std::{
    fs::File,
    io::Read,
    net::{SocketAddr, TcpListener},
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::{net::TcpStream, task::JoinSet, time::sleep, time::Instant};

const LOOPBACK_ONLY: &str = "(version 1)(allow default)\
(deny network-outbound (remote ip))(allow network-outbound (remote ip \"localhost:*\"))";
/// The stream OTLP data lands in when a request names none.
pub const STREAM: &str = "default";

pub struct OpenObserve {
    pub addr: SocketAddr,
    pub authorization: String,
    /// The settings passed, without the account's password.
    pub settings: Vec<(String, String)>,
    child: Child,
}

fn free_port() -> Result<u16> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?.port())
}

pub(super) async fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> Result<(u16, Bytes)> {
    let stream = TcpStream::connect(addr).await?;
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await?;
    let mut transport = JoinSet::new();
    transport.spawn(connection);
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("host", "localhost");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = sender
        .send_request(request.body(Full::new(Bytes::from(body)))?)
        .await?;
    let status = response.status().as_u16();
    let body = Limited::new(response.into_body(), 256 << 20)
        .collect()
        .await
        .map_err(|error| anyhow::anyhow!(error))?
        .to_bytes();
    Ok((status, body))
}

impl OpenObserve {
    /// Start in `directory`, which must not exist. `sync` turns the write-ahead
    /// log's fsync on; without it the server's default applies.
    pub async fn start(binary: &Path, directory: &Path, sync: bool) -> Result<Self> {
        std::fs::create_dir(directory)?;
        let mut random = [0; 12];
        File::open("/dev/urandom")?.read_exact(&mut random)?;
        let password: String = random.iter().map(|b| format!("{b:02x}")).collect();
        let password = format!("Aa1!{password}");
        let addr = SocketAddr::from(([127, 0, 0, 1], free_port()?));
        let mut settings: Vec<(String, String)> = [
            (
                "ZO_DATA_DIR",
                format!("{}/data/", directory.canonicalize()?.display()),
            ),
            ("ZO_ROOT_USER_EMAIL", "peer@example.test".into()),
            ("ZO_HTTP_ADDR", "127.0.0.1".into()),
            ("ZO_HTTP_PORT", addr.port().to_string()),
            ("ZO_GRPC_ADDR", "127.0.0.1".into()),
            ("ZO_GRPC_PORT", free_port()?.to_string()),
            // Both are on by default and reach outside this machine.
            ("ZO_TELEMETRY", "false".into()),
            ("ZO_MMDB_DISABLE_DOWNLOAD", "true".into()),
        ]
        .map(|(name, value)| (name.to_string(), value))
        .to_vec();
        if sync {
            settings.push(("ZO_WAL_FSYNC_DISABLED".into(), "false".into()));
        }
        let log = File::create(directory.join("output.log"))?;
        let child = Command::new("/usr/bin/sandbox-exec")
            .args(["-p", LOOPBACK_ONLY])
            .arg(binary.canonicalize()?)
            // An empty directory, so that no `.env` file is read.
            .current_dir(directory)
            .env_clear()
            .envs(settings.iter().map(|(k, v)| (k, v)))
            .env("ZO_ROOT_USER_PASSWORD", &password)
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log)
            .spawn()
            .context("starting openobserve")?;
        let token = base64::engine::general_purpose::STANDARD
            .encode(format!("peer@example.test:{password}"));
        let mut server = OpenObserve {
            addr,
            authorization: format!("Basic {token}"),
            settings,
            child,
        };
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            if http(addr, "GET", "/healthz", &[], Vec::new())
                .await
                .is_ok_and(|(status, _)| status == 200)
            {
                return Ok(server);
            }
            if let Some(status) = server.child.try_wait()? {
                bail!("openobserve exited: {status}; see {}", directory.display());
            }
            ensure!(Instant::now() < deadline, "openobserve was not ready");
            sleep(Duration::from_millis(100)).await;
        }
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Whether the process is still running.
    pub fn alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }

    /// The rows one SQL statement returns in the tenant's organisation. A
    /// stream that does not exist yet holds no rows.
    pub async fn search(
        &self,
        tenant: &str,
        kind: &str,
        sql: &str,
        window_us: (u64, u64),
        page: (usize, usize),
    ) -> Result<Vec<Json>> {
        let body = json!({"query": {
            "sql": sql,
            "start_time": window_us.0,
            "end_time": window_us.1,
            "from": page.0,
            "size": page.1,
        }});
        let (status, reply) = http(
            self.addr,
            "POST",
            &format!("/api/{tenant}/_search?type={kind}&use_cache=false"),
            &[
                ("authorization", &self.authorization),
                ("content-type", "application/json"),
            ],
            serde_json::to_vec(&body)?,
        )
        .await?;
        let text = String::from_utf8_lossy(&reply);
        if status == 400 && text.contains("Search stream not found") {
            return Ok(Vec::new());
        }
        ensure!(status == 200, "search: {status} {text}");
        let mut reply: Json = serde_json::from_slice(&reply)?;
        ensure!(reply["is_partial"] != true, "search result is partial");
        match reply["hits"].take() {
            Json::Array(hits) => Ok(hits),
            other => bail!("search reply without hits: {other}"),
        }
    }
}

impl Drop for OpenObserve {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
