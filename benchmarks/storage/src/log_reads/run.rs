//! One seeded trial of the draft log reads over one store: a new authority, `observe`, the
//! private reader and the store, each in its place under one new [`Root`]. The same steps
//! run offline over the in-memory adapter, in `tests.rs`.
//!
//! It plays the operator, so it holds everything. It starts no agent and shows nothing
//! about keeping one away from the sockets and files here.

use super::inventory::{Owner, Role, Stage, Watch};
use super::{Claim, Refusal, Root, Service, EPOCH_NS};
use crate::{
    children::{Children, Closes, Kind, Owned},
    clickhouse_server::{ClickHouseServer, MEMORY_LIMIT},
    contract::*,
    controls::{Broken, Fault},
    harness::LokiHarness,
    loki::Loki,
};
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{client::conn::http1, Request};
use hyper_util::rt::TokioIo;
use observer_observe::{
    authority::{Action, Authority, Capture, CredentialConfig, Key, TenantConfig},
    consumer::{RECORD_ID_KEY, TRUSTED_TENANT_KEY},
};
use opentelemetry_proto::tonic::{
    collector::logs::v1::ExportLogsServiceRequest,
    common::v1::{any_value::Value, AnyValue, KeyValue},
    logs::v1::{LogRecord, ResourceLogs, ScopeLogs},
};
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as Json};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    future::Future,
    net::SocketAddr,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    net::{unix::pipe, TcpStream},
    task::{JoinSet, LocalSet},
    time::timeout,
};

const TRIAL_TIME: Duration = Duration::from_secs(180);
/// Most of the line in which `observe` says where it listens.
const LINE_BYTES: u64 = 64;
const MINUTE: u64 = 60_000_000_000;
const HOUR: u64 = 60 * MINUTE;

/// Two tenants whose logs collide, one with more logs than a lookup may search, and one
/// with a log of another filed under it.
pub(super) const ALPHA: &str = "alpha";
pub(super) const BRAVO: &str = "bravo";
const CROWD: &str = "crowd";
const MISFILED: &str = "misfiled";
const TENANTS: [&str; 4] = [ALPHA, BRAVO, CROWD, MISFILED];

pub(super) fn tenant(name: &str) -> TenantId {
    TenantId::new(name).expect("a fixed name")
}

/// An ID of the form that the consumer gives.
pub(super) fn id(n: u64) -> String {
    format!("{}-{n}", "ab".repeat(16))
}

/// A stamped log that carries only an observed time. `text` tells versions apart.
pub(super) fn untimed(tenant: &str, n: u64, observed: u64, severity: i32, text: &str) -> Row {
    let value = |text: &str| {
        Some(AnyValue {
            value: Some(Value::StringValue(text.into())),
        })
    };
    let stamp = |key: &str, text: &str| KeyValue {
        key: key.into(),
        value: value(text),
        ..Default::default()
    };
    Row {
        id: RecordId::new(id(n)).expect("a fixed form"),
        data: Data::Log(Box::new(LogData {
            resource: None,
            scope: None,
            resource_schema_url: String::new(),
            scope_schema_url: String::new(),
            record: LogRecord {
                observed_time_unix_nano: observed,
                severity_number: severity,
                body: value(text),
                attributes: vec![
                    stamp(TRUSTED_TENANT_KEY, tenant),
                    stamp(RECORD_ID_KEY, &id(n)),
                ],
                ..Default::default()
            },
        })),
    }
}

pub(super) fn log(tenant: &str, n: u64, time: u64, severity: i32, text: &str) -> Row {
    let mut row = untimed(tenant, n, time, severity, text);
    let Data::Log(log) = &mut row.data else {
        unreachable!()
    };
    log.record.time_unix_nano = time;
    row
}

/// What each of the colliding tenants has, in batches, from `start`. `base` is the lowest
/// severity, so it tells the tenants apart where ID and time do not.
fn colliding(tenant: &str, start: u64, base: i32) -> Vec<Vec<Row>> {
    let at = |minutes: u64| start + minutes * MINUTE;
    let log = |n, minutes, severity, text| log(tenant, n, at(minutes), severity, text);
    let mut batches = vec![
        vec![log(1, 10, base + 1, ""), log(0, 10, base, "")],
        // An exact repeat, as after a retry.
        vec![log(2, 11, base + 2, "")],
        vec![log(2, 11, base + 2, "")],
        vec![untimed(tenant, 3, at(12), base + 3, "")],
        // Two versions at one time, and two 90 minutes apart.
        vec![log(4, 13, base, "one"), log(4, 13, base, "two")],
        vec![log(5, 14, base, "one")],
        vec![log(5, 104, base, "two")],
    ];
    // What only one of them has.
    batches.push(vec![match tenant {
        BRAVO => log(6, 15, ONLY_BRAVO, ""),
        _ => log(7, 100, 0, ""),
    }]);
    batches
}
const LOWEST: [(&str, i32); 2] = [(ALPHA, 5), (BRAVO, 17)];
const ONLY_BRAVO: i32 = 24;

/// A query's answer as far as it can be compared: no references, and times from the start
/// of the epoch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct Seen {
    pub logs: Vec<(u64, u8)>,
    pub truncated: bool,
    pub withheld: bool,
}

/// Every query of the colliding tenants: who, from which hour, how many, and the answer.
fn expected() -> Vec<(&'static str, u64, usize, Seen)> {
    let seen = |logs: &[(u64, u8)], truncated, withheld| Seen {
        logs: logs.iter().map(|(m, s)| (m * MINUTE, *s)).collect(),
        truncated,
        withheld,
    };
    let only = ONLY_BRAVO as u8;
    let bravo = [(10, 17), (10, 18), (11, 19), (15, only)];
    vec![
        (
            ALPHA,
            0,
            100,
            seen(&[(10, 5), (10, 6), (11, 7)], false, true),
        ),
        (BRAVO, 0, 100, seen(&bravo, false, true)),
        (ALPHA, 0, 1, seen(&[(10, 5)], true, false)),
        (BRAVO, 0, 2, seen(&[(10, 17), (10, 18)], true, false)),
        (ALPHA, 1, 100, seen(&[(100, 0)], false, true)),
        (BRAVO, 1, 100, seen(&[], false, true)),
        (ALPHA, 2, 100, seen(&[], false, false)),
        (BRAVO, 2, 100, seen(&[], false, false)),
    ]
}

/// A public answer may hold this and nothing else.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PublicLog {
    pub reference: String,
    pub time_ns: u64,
    pub severity: u8,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicPage {
    logs: Vec<PublicLog>,
    truncated: bool,
    withheld: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicFetch {
    log: PublicLog,
}

/// The owner of a new authority and, once it is served, a client of `observe`.
pub(super) struct Operator {
    directory: std::path::PathBuf,
    authority: Authority,
    owner: String,
    at: SocketAddr,
}

/// What a caller gets: a token for reading, and here one for sending as well.
pub(super) struct Caller {
    pub token: String,
    ingest: String,
}

impl Operator {
    pub fn provision(root: &Root) -> Result<Self> {
        let directory = root.authority();
        let authority = Authority::open(&directory, true)?;
        authority.provision(&directory, false)?;
        let ticket = std::fs::read_to_string(directory.join("bootstrap.token"))?;
        let owner = authority.bootstrap(&Key::from_token(ticket.trim())?)?.token;
        Ok(Operator {
            directory,
            authority,
            owner,
            at: SocketAddr::from(([127, 0, 0, 1], 0)),
        })
    }

    pub fn served_at(&mut self, at: SocketAddr) {
        self.at = at;
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        token: &str,
        media: &str,
        body: Vec<u8>,
    ) -> Result<(u16, Bytes)> {
        timeout(Duration::from_secs(5), async {
            let socket = TcpStream::connect(self.at).await?;
            let (mut sender, transport) = http1::handshake(TokioIo::new(socket)).await?;
            let mut connection = JoinSet::new();
            connection.spawn(transport);
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header("host", "localhost")
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", media)
                .body(Full::new(Bytes::from(body)))?;
            let response = sender.send_request(request).await?;
            let status = response.status().as_u16();
            let body = Limited::new(response.into_body(), 64 * 1024).collect();
            let body = body.await.map_err(|error| anyhow::anyhow!(error))?;
            Ok((status, body.to_bytes()))
        })
        .await
        .context("observe took too long")?
    }

    async fn post(&self, path: &str, token: &str, body: Json) -> Result<(u16, Bytes)> {
        let body = body.to_string().into_bytes();
        self.request("POST", path, token, "application/json", body)
            .await
    }

    /// The whole way to a service account of tenant `name` that may read, with the tenant
    /// made first.
    pub async fn caller(&self, name: &str) -> Result<Caller> {
        let owner = Key::from_token(&self.owner)?;
        let spec = TenantConfig {
            tenant: name.into(),
            capture: Capture::MetadataOnly,
        };
        let tenant = self.authority.create_tenant(&owner, spec)?;
        let spec = CredentialConfig {
            service: "reader".into(),
            permissions: vec![Action::IngestLogs],
        };
        let sender = self.authority.issue(&owner, name, spec)?;
        let authority = &self.authority;
        authority.allow_log_metadata_reads(&self.directory, &tenant)?;
        let accounts = format!("/api/v1/tenant-ids/{tenant}/service-accounts");
        let revision = || async {
            let none = Vec::new();
            let listed = self.request("GET", &accounts, &self.owner, "application/json", none);
            let listed: Json = serde_json::from_slice(&listed.await?.1)?;
            listed["policy_revision"].as_i64().context("revision")
        };
        let grants = format!("{accounts}/{}/grants", sender.principal);
        let change = json!({"expected_revision": revision().await?,
            "add": ["read_log_metadata"]});
        let (status, _) = self.post(&grants, &self.owner, change).await?;
        ensure!(status == 200, "granting the right got {status}");
        let now = revision().await?;
        let issued = authority.issue_log_reader(&owner, &tenant, &sender.principal, now)?;
        Ok(Caller {
            token: issued.credential.token,
            ingest: sender.token,
        })
    }

    /// Query the hour after `from`.
    pub async fn query(&self, caller: &Caller, from: u64, limit: usize) -> Result<(u16, Bytes)> {
        let body = json!({"start_ns": from, "end_ns": from + HOUR, "limit": limit});
        let path = "/api/v1/draft/log-metadata/query";
        self.post(path, &caller.token, body).await
    }

    /// A query that succeeds: its logs, and the answer as it can be compared.
    pub async fn logs(
        &self,
        caller: &Caller,
        start: u64,
        from: u64,
        limit: usize,
    ) -> Result<(Vec<PublicLog>, Seen)> {
        let (status, body) = self.query(caller, from, limit).await?;
        ensure!(status == 200, "a query got {status}");
        let page: PublicPage = serde_json::from_slice(&body)?;
        let seen = Seen {
            logs: page
                .logs
                .iter()
                .map(|log| (log.time_ns - start, log.severity))
                .collect(),
            truncated: page.truncated,
            withheld: page.withheld,
        };
        Ok((page.logs, seen))
    }

    pub async fn fetch(&self, caller: &Caller, reference: &str) -> Result<(u16, Bytes)> {
        let path = "/api/v1/draft/log-metadata/fetch";
        let body = json!({"reference": reference});
        self.post(path, &caller.token, body).await
    }

    /// Ordinary OTLP intake still accepts a log.
    pub async fn sends(&self, caller: &Caller) -> Result<()> {
        let time = u64::try_from(observer_observe::now_ns())?;
        let Data::Log(log) = log("sent", 0, time, 9, "").data else {
            unreachable!()
        };
        let request = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: vec![log.record],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let (media, body) = ("application/x-protobuf", request.encode_to_vec());
        let sent = self.request("POST", "/v1/logs", &caller.ingest, media, body);
        let (status, _) = sent.await?;
        ensure!(status == 200, "intake got {status}");
        Ok(())
    }
}

/// Labels every row with the tenant that was asked for, as a backend would that takes the
/// label from the request and not from the store.
pub(super) struct Relabels<A: 'static>(pub &'static A);

impl<A: Adapter> Relabels<A> {
    fn label(call: Call<'_>, mut page: Page) -> Page {
        for row in &mut page.rows {
            let Data::Log(log) = &mut row.data else {
                continue;
            };
            for attribute in &mut log.record.attributes {
                if attribute.key == TRUSTED_TENANT_KEY {
                    attribute.value = Some(AnyValue {
                        value: Some(Value::StringValue(call.tenant.as_str().into())),
                    });
                }
            }
        }
        page
    }
}

impl<A: Adapter> Adapter for Relabels<A> {
    fn declarations(&self) -> Declarations {
        self.0.declarations()
    }

    async fn write(&self, _: Call<'_>, _: &BatchId, _: &[Row]) -> Result<(), StoreError> {
        Err(StoreError::Invalid("a control writes nothing"))
    }

    async fn time_range(
        &self,
        call: Call<'_>,
        signal: Signal,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        let page = self.0.time_range(call, signal, window, limit).await?;
        Ok(Self::label(call, page))
    }

    async fn trace(
        &self,
        _: Call<'_>,
        _: Signal,
        _: TraceId,
        _: Window,
        _: usize,
    ) -> Result<Page, StoreError> {
        Err(StoreError::Invalid("the reader looks up no trace"))
    }

    async fn record(
        &self,
        call: Call<'_>,
        signal: Signal,
        id: &RecordId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        let page = self.0.record(call, signal, id, window, limit).await?;
        Ok(Self::label(call, page))
    }
}

/// The steps of the trial. `stop` ends the store, and `look` takes an inventory of what
/// listens, at each [`Stage`], while the reader and every relay are up. Any step that goes otherwise is an error,
/// so a report means that all of them held.
pub(super) async fn trial<A: Adapter>(
    adapter: &'static A,
    root: &Root,
    operator: &Operator,
    start: u64,
    stop: impl FnOnce() -> Result<()>,
    mut look: impl AsyncFnMut(Stage) -> Result<()>,
) -> Result<Json> {
    let mut callers = Vec::new();
    for name in TENANTS {
        callers.push((name, operator.caller(name).await?));
    }
    let caller = |name| &callers.iter().find(|c| c.0 == name).expect("a caller").1;
    let refused = |answer: (u16, Bytes), what: &str| -> Result<()> {
        let same = answer.0 == 503 && answer.1 == r#"{"outcome":"unavailable"}"#;
        ensure!(same, "{what}: got {} {:?}", answer.0, answer.1);
        Ok(())
    };
    // No reader yet: refused, and never an empty answer.
    refused(operator.query(caller(ALPHA), start, 1).await?, "no reader")?;

    let tenants: Vec<TenantId> = TENANTS.map(tenant).into();
    let claim = Claim::new(adapter, start, tenants.clone()).await?;
    let mut batches = 0;
    let mut batch = || {
        batches += 1;
        BatchId::new(format!("seed-{batches}"))
    };
    for (name, lowest) in LOWEST {
        for rows in colliding(name, start, lowest) {
            claim.seed(&tenant(name), &batch()?, &rows).await?;
        }
    }
    let many: Vec<Row> = (0..super::EPOCH_ROWS as u64 + 1)
        .map(|n| log(CROWD, n, start + n, 9, &"x".repeat(1000)))
        .collect();
    claim.seed(&tenant(CROWD), &batch()?, &many).await?;
    // The gate refuses a log stamped with another tenant, so this one goes around it.
    let (misfiled, rows) = (tenant(MISFILED), [log(ALPHA, 9, start, 9, "")]);
    ensure!(
        claim.seed(&misfiled, &batch()?, &rows).await.is_err(),
        "a misfiled log was seeded"
    );
    adapter
        .write(Call::new(&misfiled), &batch()?, &rows)
        .await?;
    ensure!(
        Claim::new(adapter, start, tenants.clone()).await.is_err(),
        "a used store was claimed"
    );

    // The same answers from every store.
    let service = Service::start(claim.through(adapter), root)?;
    look(Stage::Started).await?;
    let mut results = Vec::new();
    let mut references = Vec::new();
    for (name, hour, limit, expected) in expected() {
        let from = start + hour * HOUR;
        let (logs, seen) = operator.logs(caller(name), start, from, limit).await?;
        let why = service.refusal();
        ensure!(seen == expected, "{name} {hour} {limit}: {seen:?} {why:?}");
        for log in logs {
            let other = if name == ALPHA { BRAVO } else { ALPHA };
            let (status, body) = operator.fetch(caller(name), &log.reference).await?;
            ensure!(status == 200, "a fetch got {status}");
            let found: PublicFetch = serde_json::from_slice(&body)?;
            ensure!(found.log == log, "a fetch got another log");
            let (status, _) = operator.fetch(caller(other), &log.reference).await?;
            ensure!(status == 404, "another tenant's fetch got {status}");
            references.push((name, log.reference));
        }
        results.push(json!({"tenant": name, "hour": hour, "limit": limit, "answer": seen}));
    }
    let mut refusals = Vec::new();
    let mut note = |what: &str, service: (Option<Refusal>, Option<String>), expected: Refusal| {
        let (refusal, read) = service;
        ensure!(
            refusal == Some(expected),
            "{what}: refused by {refusal:?}, not {expected:?}; {read:?}"
        );
        refusals.push(json!({"case": what, "refusal": format!("{expected:?}")}));
        Ok(())
    };
    for (name, why) in [
        (CROWD, Refusal::TooMany),
        (MISFILED, Refusal::ForeignTenant),
    ] {
        refused(operator.query(caller(name), start, 1).await?, name)?;
        note(name, service.why(), why)?;
    }
    drop(service);

    // The store itself ends a read, on the tenant whose whole epoch it could just read.
    let short = Duration::from_millis(1);
    let service = Service::start_within(claim.through(adapter), root, short)?;
    refused(operator.query(caller(CROWD), start, 100).await?, "1 ms")?;
    note("1 ms limit", service.why(), Refusal::StoreLimit)?;
    drop(service);

    // Negative controls. A store that answers for every tenant is refused whole, for that.
    let broken: &'static _ = Box::leak(Box::new(Broken::new(adapter, Fault::DropsTenantFilter)));
    for name in [ALPHA, BRAVO] {
        // It knows the tenants that were written through it.
        broken
            .write(Call::new(&tenant(name)), &batch()?, &[])
            .await?;
    }
    let service = Service::start(claim.through(broken), root)?;
    for name in [ALPHA, BRAVO] {
        let what = format!("dropped filter, query of {name}");
        refused(operator.query(caller(name), start, 100).await?, &what)?;
        note(&what, service.why(), Refusal::ForeignTenant)?;
        let mut own = references.iter().filter(|r| r.0 == name);
        let reference = &own.next().context("a reference")?.1;
        let what = format!("dropped filter, fetch of {name}");
        refused(operator.fetch(caller(name), reference).await?, &what)?;
        note(&what, service.why(), Refusal::ForeignTenant)?;
    }
    drop(service);

    // Labelled from the request, the same fault gets through, and only the comparison
    // with what was seeded shows it.
    let relabels: &'static _ = Box::leak(Box::new(Relabels(broken)));
    let service = Service::start(claim.through(relabels), root)?;
    let (_, leaked) = operator.logs(caller(ALPHA), start, start, 100).await?;
    let foreign = (15 * MINUTE, ONLY_BRAVO as u8);
    ensure!(
        leaked != expected()[0].3 && leaked.logs.contains(&foreign),
        "the relabelling control shows nothing: {leaked:?}"
    );
    drop(service);

    // The store goes away. Intake does not notice.
    let service = Service::start(claim.through(adapter), root)?;
    operator.sends(caller(ALPHA)).await?;
    look(Stage::Finished).await?;
    stop()?;
    // Also where the window holds nothing, which is not what the answer says.
    for (what, from) in [("stopped", start), ("stopped, empty", start + 9 * HOUR)] {
        refused(operator.query(caller(ALPHA), from, 1).await?, what)?;
        note(what, service.why(), Refusal::Store)?;
    }
    let what = "stopped, fetch";
    refused(operator.fetch(caller(ALPHA), &references[0].1).await?, what)?;
    note(what, service.why(), Refusal::Store)?;
    operator.sends(caller(ALPHA)).await?;
    ensure!(service.reader.permits.available_permits() == super::READS);
    look(Stage::Stopped).await?;

    Ok(json!({
        "results": results,
        "refusals": refusals,
        "relabelling_control": {"leaked_to": ALPHA, "answer": leaked},
        "batches": batches,
    }))
}

/// The same binary with the same settings for every store. Waiting for its first line holds
/// no thread: dropped, it closes the pipe and ends the process.
pub(super) async fn serve(
    binary: &Path,
    root: &Root,
    children: &Children,
) -> Result<(Owned, SocketAddr)> {
    let mut command = Command::new(binary);
    command
        .arg("serve")
        .arg(root.authority())
        .env_clear()
        .env("OBSERVE_LISTEN", "127.0.0.1:0")
        .env("OBSERVE_LOG_READ_SOCKET", root.socket())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(File::create(root.path().join("observe.log"))?);
    let child = children.spawn(Kind::Observe, &mut command);
    let mut child = child.context("starting observe")?;
    let stdout = child.stdout().context("stdout")?;
    let stdout = pipe::Receiver::from_owned_fd(stdout.into())?;
    let mut line = String::new();
    let mut stdout = BufReader::new(stdout.take(LINE_BYTES));
    stdout.read_line(&mut line).await?;
    // A line without its end was cut off, or is too long.
    let at = line.strip_suffix('\n');
    let at = at.and_then(|line| line.strip_prefix("LISTENING "));
    let at = at.context("observe did not say where it listens")?;
    Ok((child, at.parse()?))
}

fn digest(path: &Path) -> Result<String> {
    let mut hash = Sha256::new();
    std::io::copy(&mut File::open(path)?, &mut hash)?;
    Ok(hash.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

/// The trial did not end in time.
#[derive(Debug)]
pub struct Deadline;

impl std::fmt::Display for Deadline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "trial deadline")
    }
}

impl std::error::Error for Deadline {}

/// One pinned store in a new `directory`, which the caller removes. However this ends, every
/// process it started itself is in the account of `children`, which is closed then.
pub async fn run(
    store: &str,
    binary: &Path,
    config: Option<&Path>,
    observe: &Path,
    directory: &Path,
    children: &Children,
) -> Result<Json> {
    let trial = run_store(store, binary, config, observe, directory, children);
    within(TRIAL_TIME, children, trial).await
}

/// Run `trial` for at most `limit`. The account closes before an unfinished trial is dropped,
/// so that no helper starts a process while the others are ended.
pub(super) async fn within<T>(
    limit: Duration,
    children: &Children,
    trial: impl Future<Output = Result<T>>,
) -> Result<T> {
    let local = LocalSet::new();
    let trial = local.run_until(trial);
    tokio::pin!(trial);
    // Declared last, so dropped first, also when this future is dropped itself.
    let _closes = Closes(children);
    match timeout(limit, trial.as_mut()).await {
        Ok(done) => done,
        Err(_) => Err(Deadline.into()),
    }
}

/// What a trial came to. On the way it makes sure of what became of the store's descendants,
/// for a failed one by ending the store and looking once more.
pub(super) async fn settle(
    done: Result<Json>,
    watch: &mut Watch,
    children: &Children,
    running: bool,
    stop: impl FnOnce() -> Result<()>,
) -> Result<Json> {
    let gone = match &done {
        Ok(_) => watch.alone(),
        Err(_) => match watch.cleared(running, stop).await {
            Ok(()) => true,
            Err(why) => {
                eprintln!("log reads: not known whether the store left a process: {why:#}");
                false
            }
        },
    };
    if gone {
        children.no_descendants();
    }
    done
}

pub(super) async fn run_store(
    store: &str,
    binary: &Path,
    config: Option<&Path>,
    observe: &Path,
    directory: &Path,
    children: &Children,
) -> Result<Json> {
    let root = Root::create(directory)?;
    let mut operator = Operator::provision(&root)?;
    let (mut process, at) = serve(observe, &root, children).await?;
    operator.served_at(at);
    // The epoch ends now: Loki takes nothing much later, nor anything two days old.
    let start = u64::try_from(observer_observe::now_ns())? - EPOCH_NS;
    let observe_owner = Owner::new(Role::Observe, process.id(), &[at], &[]);
    // This process has the reader, and the relay of each harness.
    let trial_owner = |tcp: &[SocketAddr], unix: &[PathBuf]| {
        let unix = [&[root.socket()], unix].concat();
        Owner::new(Role::Trial, std::process::id(), tcp, &unix)
    };
    let (mut report, listening) = match store {
        "loki" => {
            let config = config.context("Loki needs its configuration")?;
            let place = root.store();
            let server = LokiHarness::start_counted(binary, config, &place, children);
            let mut server = server.await?;
            let pid = server.pid().context("loki")?;
            let http = server.store_socket();
            let owners = vec![
                trial_owner(&[], &[server.socket()]),
                observe_owner,
                Owner::new(
                    Role::Store,
                    pid,
                    &[server.grpc()],
                    std::slice::from_ref(&http),
                ),
            ];
            // Killed, it leaves its socket's file.
            let mut watch = Watch::new(root.path(), owners, vec![http], children)?;
            let adapter = Box::leak(Box::new(Loki::new(server.socket())));
            let look = async |stage| watch.check(stage).await;
            let stop = || server.kill();
            let done = self::trial(adapter, &root, &operator, start, stop, look).await;
            let running = server.pid().is_some();
            let done = settle(done, &mut watch, children, running, || server.kill()).await;
            (done?, watch.report()?)
        }
        "clickhouse" => {
            let place = root.store();
            let server = ClickHouseServer::start_counted(binary, &place, MEMORY_LIMIT, children);
            let mut server = server.await?;
            let pid = server.pid().context("clickhouse")?;
            let owners = vec![
                trial_owner(&[server.relay()], &[]),
                observe_owner,
                Owner::new(Role::Store, pid, &[server.address()], &[]),
            ];
            let mut watch = Watch::new(root.path(), owners, Vec::new(), children)?;
            let adapter = Box::leak(Box::new(server.adapter()));
            let look = async |stage| watch.check(stage).await;
            let stop = || server.kill();
            let done = self::trial(adapter, &root, &operator, start, stop, look).await;
            let running = server.pid().is_some();
            let done = settle(done, &mut watch, children, running, || server.kill()).await;
            (done?, watch.report()?)
        }
        other => bail!("no log reads over {other}"),
    };
    for private in [root.path(), &root.authority(), &root.store()] {
        let mode = std::fs::symlink_metadata(private)?.mode();
        ensure!(mode & 0o077 == 0, "{} is not private", private.display());
    }
    process.end().context("ending observe")?;
    report["store"] = json!(store);
    report["listening"] = listening;
    report["observe_sha256"] = json!(digest(observe)?);
    report["store_sha256"] = json!(digest(binary)?);
    report["passed"] = json!(true);
    Ok(report)
}
