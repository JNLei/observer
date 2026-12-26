//! P2 slice 7: the exploratory, unscored peer run. The same synthetic logs and
//! spans go to Observer with the ClickHouse candidate behind it and to
//! OpenObserve OSS directly, one arm at a time, and every record is read back
//! and compared with what was sent. It selects nothing and passes no gate.

mod fidelity;
mod observer;
mod openobserve;

pub use observer::child as observer_child;

use crate::clickhouse::{Role, SIGNALS};
use crate::clickhouse_server::ClickHouseServer;
use crate::contract::*;
use crate::promote::Field;
use anyhow::{bail, ensure, Context, Result};
use fidelity::Verdict;
use observer::{ChildConfig, Ready};
use observer_observe::consumer::{RECORD_ID_KEY, TRUSTED_TENANT_KEY};
use openobserve::{http, OpenObserve, STREAM};
use opentelemetry_proto::tonic::{
    collector::{logs::v1::ExportLogsServiceRequest, trace::v1::ExportTraceServiceRequest},
    common::v1::{any_value::Value as Any, InstrumentationScope, KeyValue},
    logs::v1::{ResourceLogs, ScopeLogs},
    resource::v1::Resource,
    trace::v1::{ResourceSpans, ScopeSpans},
};
use p1_bench::record::{self, Corpus};
use p1_bench::wire;
use prost::Message;
use serde_json::{json, Map, Value as Json};
use std::{
    collections::{BTreeMap, HashMap},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    rc::Rc,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::Semaphore,
    task::{JoinSet, LocalSet},
    time::{sleep, sleep_until, timeout, Instant},
};

const TENANTS: [&str; 2] = ["p2-a", "p2-b"];
const SEED: u64 = 42;
const BATCH: u64 = 20;
const CORPUS: Corpus = Corpus {
    plain_body: true,
    nested_secret: false,
    sparse_fields: false,
};
/// Requests in flight at most: at the steady rate, and in the burst.
const STEADY_IN_FLIGHT: usize = 64;
const BURST_IN_FLIGHT: usize = 8;
/// Every this many steady batches, one is timed until a search finds it.
const PROBE_EVERY: usize = 25;
const REQUEST_LIMIT: Duration = Duration::from_secs(30);
const PROBE_LIMIT: Duration = Duration::from_secs(60);
const DRAIN_LIMIT: Duration = Duration::from_secs(180);
const PAGE: usize = 1000;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Arm {
    Candidate,
    PeerSync,
    PeerDefault,
}

impl Arm {
    pub const ALL: [Arm; 3] = [Arm::Candidate, Arm::PeerSync, Arm::PeerDefault];

    fn name(self) -> &'static str {
        match self {
            Arm::Candidate => "observer-clickhouse",
            Arm::PeerSync => "openobserve-sync",
            Arm::PeerDefault => "openobserve-default",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Plan {
    pub clickhouse: PathBuf,
    pub openobserve: PathBuf,
    pub out: PathBuf,
    pub trials: usize,
    /// Records a second in the steady part, over both tenants.
    pub rate: u64,
    pub seconds: u64,
    pub burst: u64,
}

fn wall_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos() as u64
}

fn kind(signal: Signal) -> &'static str {
    match signal {
        Signal::Logs => "logs",
        Signal::Spans => "traces",
    }
}

fn path(signal: Signal) -> &'static str {
    match signal {
        Signal::Logs => "/v1/logs",
        Signal::Spans => "/v1/traces",
    }
}

/// The corpus without its planted secrets, which Observer redacts and the peer
/// does not: both sides are sent the same bytes, with nothing for either to mask.
fn resource_attributes() -> Vec<KeyValue> {
    let mut attrs = record::resource_attributes();
    attrs.retain(|a| a.key != "resource.canary");
    attrs
}

/// One OTLP request holding `rows`, which share their resource and scope.
fn encode(rows: Vec<Data>) -> Vec<u8> {
    let (mut logs, mut spans, mut context) = (Vec::new(), Vec::new(), None);
    for row in rows {
        match row {
            Data::Log(log) => {
                context.get_or_insert((
                    log.resource,
                    log.scope,
                    log.resource_schema_url,
                    log.scope_schema_url,
                ));
                logs.push(log.record);
            }
            Data::Span(span) => {
                context.get_or_insert((
                    span.resource,
                    span.scope,
                    span.resource_schema_url,
                    span.scope_schema_url,
                ));
                spans.push(span.span);
            }
        }
    }
    let Some((resource, scope, resource_url, scope_url)) = context else {
        return Vec::new();
    };
    if spans.is_empty() {
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource,
                scope_logs: vec![ScopeLogs {
                    scope,
                    log_records: logs,
                    schema_url: scope_url,
                }],
                schema_url: resource_url,
            }],
        }
        .encode_to_vec()
    } else {
        ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource,
                scope_spans: vec![ScopeSpans {
                    scope,
                    spans,
                    schema_url: scope_url,
                }],
                schema_url: resource_url,
            }],
        }
        .encode_to_vec()
    }
}

/// The record sent for `seq`, moved to `base_ns`.
fn sent(signal: Signal, tenant: usize, seq: u64, base_ns: u64) -> Data {
    let resource = Some(Resource {
        attributes: resource_attributes(),
        ..Default::default()
    });
    let scope = Some(InstrumentationScope {
        name: record::SCOPE_NAME.into(),
        version: record::SCOPE_VERSION.into(),
        ..Default::default()
    });
    let (resource_schema_url, scope_schema_url) = (
        record::SCHEMA_URL.to_string(),
        record::SCOPE_SCHEMA_URL.to_string(),
    );
    match signal {
        Signal::Logs => {
            let mut record = record::log_record(CORPUS, SEED, TENANTS[tenant], seq, "peer");
            record::rebase_log(&mut record, base_ns);
            record.attributes.retain(|a| a.key != record::SECRET_KEY);
            Data::Log(Box::new(LogData {
                resource,
                scope,
                resource_schema_url,
                scope_schema_url,
                record,
            }))
        }
        Signal::Spans => {
            let mut span = record::span(CORPUS, SEED, TENANTS[tenant], seq, "peer");
            record::rebase_span(&mut span, base_ns);
            span.attributes.retain(|a| a.key != record::SECRET_KEY);
            for event in &mut span.events {
                event.attributes.retain(|a| a.key != "evt.secret");
            }
            Data::Span(Box::new(SpanData {
                resource,
                scope,
                resource_schema_url,
                scope_schema_url,
                span,
            }))
        }
    }
}

/// The base that puts the event time of `seq` at `at_ns`.
fn base_for(signal: Signal, seq: u64, at_ns: u64) -> u64 {
    let generated = sent(signal, 0, seq, 0).time_ns();
    at_ns - generated
}

struct Job {
    tenant: usize,
    first_seq: u64,
    due: Duration,
    /// Event time of the first record.
    at_ns: u64,
    base_ns: u64,
    trace: TraceId,
    body: Vec<u8>,
}

/// Alternating tenants, each with its own sequence numbers, so that the two
/// share trace IDs. `period` of zero sends as fast as the limit allows.
fn jobs(
    signal: Signal,
    next: &mut [u64; 2],
    batches: u64,
    start_ns: u64,
    period: Duration,
) -> Result<Vec<Job>> {
    (0..batches)
        .map(|index| {
            let tenant = (index % 2) as usize;
            let first_seq = next[tenant];
            next[tenant] += BATCH;
            let due = period * index as u32;
            let at_ns = start_ns + due.as_nanos() as u64 + index;
            let base_ns = base_for(signal, first_seq, at_ns);
            let rows: Vec<Data> = (first_seq..first_seq + BATCH)
                .map(|seq| sent(signal, tenant, seq, base_ns))
                .collect();
            let trace = match &rows[0] {
                Data::Log(log) => &log.record.trace_id,
                Data::Span(span) => &span.span.trace_id,
            };
            let trace = TraceId(trace.as_slice().try_into().context("trace ID")?);
            let body = encode(rows);
            Ok(Job {
                tenant,
                first_seq,
                due,
                at_ns,
                base_ns,
                trace,
                body,
            })
        })
        .collect()
}

/// The Observer child and the ClickHouse server behind it.
struct Candidate {
    store: ClickHouseServer,
    child: Child,
    output: BufReader<std::process::ChildStdout>,
    ready: Ready,
}

impl Candidate {
    async fn start(binary: &Path, directory: &Path) -> Result<Self> {
        std::fs::create_dir(directory)?;
        let store = ClickHouseServer::start(binary, &directory.join("clickhouse")).await?;
        let state = directory.join("observer");
        std::fs::create_dir(&state)?;
        std::fs::set_permissions(&state, std::os::unix::fs::PermissionsExt::from_mode(0o700))?;
        let mut passwords: [String; 4] = Default::default();
        for signal in SIGNALS {
            for role in [Role::Writer, Role::Reader] {
                passwords[observer::password_slot(signal, role)] = store.password(signal, role);
            }
        }
        let config = ChildConfig {
            state,
            store: store.address(),
            passwords,
        };
        let mut child = Command::new(std::env::current_exe()?)
            .arg("observer-child")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(std::fs::File::create(directory.join("observer.log"))?)
            .spawn()?;
        let line = format!("{}\n", serde_json::to_string(&config)?);
        child
            .stdin
            .as_mut()
            .context("child stdin")?
            .write_all(line.as_bytes())?;
        let mut output = BufReader::new(child.stdout.take().context("child stdout")?);
        let mut line = String::new();
        output.read_line(&mut line)?;
        let ready = serde_json::from_str(&line)
            .with_context(|| format!("the observer child did not start: {line:?}"))?;
        Ok(Candidate {
            store,
            child,
            output,
            ready,
        })
    }

    /// Close the child's input and take its sink counts.
    fn finish(&mut self) -> Result<Json> {
        drop(self.child.stdin.take());
        let mut line = String::new();
        self.output.read_line(&mut line)?;
        Ok(serde_json::from_str(&line)?)
    }
}

impl Drop for Candidate {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

enum Target {
    Candidate(Box<Candidate>),
    Peer(Box<OpenObserve>),
}

#[derive(Clone)]
struct Endpoint {
    addr: std::net::SocketAddr,
    /// The path before `/v1/...` and the credential, per tenant.
    prefix: [String; 2],
    authorization: [String; 2],
}

type Compare = Box<dyn FnOnce(&Data) -> Vec<(String, Verdict)>>;

struct Returned {
    tenant: String,
    seq: u64,
    fields: Compare,
}

fn text_attribute(attrs: &[KeyValue], key: &str) -> Option<String> {
    match attrs.iter().find(|a| a.key == key)?.value.as_ref()?.value {
        Some(Any::StringValue(ref s)) => Some(s.clone()),
        Some(Any::IntValue(i)) => Some(i.to_string()),
        _ => None,
    }
}

fn attributes_mut(data: &mut Data) -> &mut Vec<KeyValue> {
    match data {
        Data::Log(log) => &mut log.record.attributes,
        Data::Span(span) => &mut span.span.attributes,
    }
}

fn json_u64(value: &Json) -> Option<u64> {
    value.as_u64().or_else(|| value.as_str()?.parse().ok())
}

impl Target {
    fn endpoint(&self) -> Endpoint {
        match self {
            Target::Candidate(c) => Endpoint {
                addr: c.ready.addr,
                prefix: Default::default(),
                authorization: c
                    .ready
                    .tokens
                    .clone()
                    .map(|token| format!("Bearer {token}")),
            },
            Target::Peer(p) => Endpoint {
                addr: p.addr,
                prefix: TENANTS.map(|tenant| format!("/api/{tenant}")),
                authorization: [p.authorization.clone(), p.authorization.clone()],
            },
        }
    }

    /// Whether a search finds the record `seq` by its trace ID.
    async fn found(
        &self,
        signal: Signal,
        tenant: usize,
        trace: TraceId,
        seq: u64,
        at_ns: u64,
    ) -> Result<bool> {
        let (from, to) = (at_ns - 1_000_000_000, at_ns + 1_000_000_000);
        match self {
            Target::Candidate(c) => {
                let id = TenantId::new(TENANTS[tenant])?;
                let window = Window {
                    start_ns: from,
                    end_ns: to,
                };
                let page = c
                    .store
                    .adapter()
                    .trace(Call::new(&id), signal, trace, window, PAGE)
                    .await?;
                let wanted = seq.to_string();
                Ok(page.rows.into_iter().any(|mut row| {
                    text_attribute(attributes_mut(&mut row.data), record::SEQ_KEY).as_ref()
                        == Some(&wanted)
                }))
            }
            Target::Peer(p) => {
                let trace: String = trace.0.iter().map(|b| format!("{b:02x}")).collect();
                let sql = format!("SELECT * FROM \"{STREAM}\" WHERE trace_id = '{trace}'");
                let hits = p
                    .search(
                        TENANTS[tenant],
                        kind(signal),
                        &sql,
                        (from / 1000, to / 1000),
                        (0, PAGE),
                    )
                    .await?;
                Ok(hits
                    .iter()
                    .any(|hit| json_u64(&hit["bench_seq"]) == Some(seq)))
            }
        }
    }

    /// Searchable records of one tenant in the window. The candidate counts
    /// each record ID once; the peer counts rows.
    async fn count(&self, signal: Signal, tenant: usize, window: Window) -> Result<u64> {
        match self {
            Target::Candidate(c) => {
                let id = TenantId::new(TENANTS[tenant])?;
                let query = AggregateQuery::Count {
                    group_by: Field::Service,
                };
                match c
                    .store
                    .adapter()
                    .aggregate(Call::new(&id), signal, query, window)
                    .await?
                {
                    AggregateResult::Count(groups) => Ok(groups.iter().map(|(_, n)| n).sum()),
                    other => bail!("unexpected aggregate {other:?}"),
                }
            }
            Target::Peer(p) => {
                let hits = p
                    .search(
                        TENANTS[tenant],
                        kind(signal),
                        &format!("SELECT COUNT(*) AS n FROM \"{STREAM}\""),
                        (window.start_ns / 1000, window.end_ns / 1000),
                        (0, 1),
                    )
                    .await?;
                Ok(hits
                    .first()
                    .and_then(|hit| json_u64(&hit["n"]))
                    .unwrap_or(0))
            }
        }
    }

    /// Every row of one tenant in the window.
    async fn read(&self, signal: Signal, tenant: usize, window: Window) -> Result<Vec<Returned>> {
        let mut out = Vec::new();
        match self {
            Target::Candidate(c) => {
                let id = TenantId::new(TENANTS[tenant])?;
                let adapter = c.store.adapter();
                let mut windows = vec![window];
                while let Some(window) = windows.pop() {
                    let page = adapter
                        .time_range(Call::new(&id), signal, window, PAGE)
                        .await?;
                    if page.truncated {
                        ensure!(window.end_ns - window.start_ns > 1, "too many rows at once");
                        let middle = window.start_ns + (window.end_ns - window.start_ns) / 2;
                        windows.push(Window {
                            end_ns: middle,
                            ..window
                        });
                        windows.push(Window {
                            start_ns: middle,
                            ..window
                        });
                        continue;
                    }
                    for mut row in page.rows {
                        let attrs = attributes_mut(&mut row.data);
                        let stamped = text_attribute(attrs, TRUSTED_TENANT_KEY);
                        attrs.retain(|a| a.key != TRUSTED_TENANT_KEY && a.key != RECORD_ID_KEY);
                        let owner = text_attribute(attrs, record::TENANT_KEY).unwrap_or_default();
                        ensure!(
                            stamped.as_deref() == Some(TENANTS[tenant]),
                            "row stamped for another tenant"
                        );
                        let seq = text_attribute(attrs, record::SEQ_KEY)
                            .and_then(|s| s.parse().ok())
                            .context("row without a sequence number")?;
                        let data = row.data;
                        out.push(Returned {
                            tenant: owner,
                            seq,
                            fields: Box::new(move |sent| fidelity::typed(sent, &data)),
                        });
                    }
                }
            }
            Target::Peer(p) => {
                let sql = format!("SELECT * FROM \"{STREAM}\" ORDER BY _timestamp ASC");
                for from in (0..).step_by(PAGE) {
                    let hits = p
                        .search(
                            TENANTS[tenant],
                            kind(signal),
                            &sql,
                            (window.start_ns / 1000, window.end_ns / 1000),
                            (from, PAGE),
                        )
                        .await?;
                    let last = hits.len() < PAGE;
                    for hit in hits {
                        out.push(Returned {
                            tenant: hit["bench_tenant"].as_str().unwrap_or("").into(),
                            seq: json_u64(&hit["bench_seq"])
                                .context("row without a sequence number")?,
                            fields: Box::new(move |sent| fidelity::flattened(sent, &hit)),
                        });
                    }
                    if last {
                        break;
                    }
                }
            }
        }
        Ok(out)
    }

    /// The server processes of this arm, by role.
    fn processes(&self) -> Vec<(&'static str, u32)> {
        let mut out = vec![("generator", std::process::id())];
        match self {
            Target::Candidate(c) => {
                out.push(("observer", c.child.id()));
                out.extend(c.store.pid().map(|pid| ("clickhouse", pid)));
            }
            Target::Peer(p) => out.push(("openobserve", p.pid())),
        }
        out
    }
}

/// Resident KiB and CPU seconds of each process, from `ps`.
fn ps(pids: &[u32]) -> HashMap<u32, (u64, f64)> {
    let list: Vec<String> = pids.iter().map(u32::to_string).collect();
    let Ok(output) = Command::new("ps")
        .args(["-o", "pid=,rss=,time=", "-p", &list.join(",")])
        .output()
    else {
        return HashMap::new();
    };
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let pid = fields.next()?.parse().ok()?;
            let rss = fields.next()?.parse().ok()?;
            // [[hh:]mm:]ss.ss
            let cpu = fields.next()?.split(':').try_fold(0.0, |sum, part| {
                Some(sum * 60.0 + part.parse::<f64>().ok()?)
            })?;
            Some((pid, (rss, cpu)))
        })
        .collect()
}

/// Samples the processes twice a second for their peak memory.
struct Sampler {
    processes: Vec<(&'static str, u32)>,
    peak: Arc<Mutex<HashMap<u32, u64>>>,
    stop: Arc<AtomicBool>,
    start: HashMap<u32, (u64, f64)>,
}

impl Sampler {
    fn start(processes: Vec<(&'static str, u32)>) -> Self {
        let pids: Vec<u32> = processes.iter().map(|(_, pid)| *pid).collect();
        let peak = Arc::new(Mutex::new(HashMap::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let start = ps(&pids);
        let (shared, done) = (peak.clone(), stop.clone());
        std::thread::spawn(move || {
            while !done.load(Ordering::Relaxed) {
                for (pid, (rss, _)) in ps(&pids) {
                    let mut peak = shared.lock().expect("peak");
                    let held: &mut u64 = peak.entry(pid).or_insert(0);
                    *held = (*held).max(rss);
                }
                std::thread::sleep(Duration::from_millis(500));
            }
        });
        Sampler {
            processes,
            peak,
            stop,
            start,
        }
    }

    fn finish(self) -> Json {
        self.stop.store(true, Ordering::Relaxed);
        let pids: Vec<u32> = self.processes.iter().map(|(_, pid)| *pid).collect();
        let end = ps(&pids);
        let peak = self.peak.lock().expect("peak");
        let mut out = Map::new();
        for (role, pid) in &self.processes {
            let cpu = end
                .get(pid)
                .zip(self.start.get(pid))
                .map(|(end, start)| ((end.1 - start.1) * 100.0).round() / 100.0);
            out.insert(
                (*role).into(),
                json!({"cpu_seconds": cpu, "peak_rss_mib": peak.get(pid).map(|kib| kib / 1024)}),
            );
        }
        Json::Object(out)
    }
}

/// Nearest-rank percentiles in milliseconds.
fn percentiles(mut values: Vec<Duration>) -> Json {
    values.sort();
    let at = |p: usize| {
        values
            .get((values.len() * p).div_ceil(100).saturating_sub(1))
            .map(|d| (d.as_secs_f64() * 1e5).round() / 100.0)
    };
    json!({"n": values.len(), "p50": at(50), "p95": at(95), "p99": at(99), "max": at(100)})
}

#[derive(Default)]
struct Sends {
    accepted: [u64; 2],
    /// Tenant and first sequence number of each batch accepted whole.
    whole: Vec<(usize, u64)>,
    rejected_records: u64,
    refused: BTreeMap<String, u64>,
    errors: Vec<String>,
    error_count: u64,
    reply: Vec<Duration>,
    lag: Vec<Duration>,
    search: Vec<Duration>,
    not_found: u64,
    /// From the first due time to the last reply.
    elapsed: Duration,
}

impl Sends {
    fn report(&self) -> Json {
        json!({
            "accepted_records": self.accepted[0] + self.accepted[1],
            "rejected_records_in_200": self.rejected_records,
            "refused_requests_by_status": self.refused,
            "failed_requests": self.error_count,
            "first_failures": self.errors,
            "send_seconds": self.elapsed.as_secs_f64(),
            "reply_ms": percentiles(self.reply.clone()),
            "schedule_lag_ms": percentiles(self.lag.clone()),
        })
    }
}

async fn send(
    target: Rc<Target>,
    signal: Signal,
    jobs: Vec<Job>,
    in_flight: usize,
    probe: bool,
) -> Result<Sends> {
    let endpoint = target.endpoint();
    let limit = Arc::new(Semaphore::new(in_flight));
    let sends = Rc::new(std::cell::RefCell::new(Sends::default()));
    let mut tasks = JoinSet::new();
    let start = Instant::now();
    for (index, job) in jobs.into_iter().enumerate() {
        sleep_until(start + job.due).await;
        let permit = limit.clone().acquire_owned().await?;
        let (endpoint, sends, target) = (endpoint.clone(), sends.clone(), target.clone());
        let sampled = probe && index % PROBE_EVERY == 0;
        tasks.spawn_local(async move {
            let sent_at = Instant::now();
            let lag = sent_at.saturating_duration_since(start + job.due);
            let url = format!("{}{}", endpoint.prefix[job.tenant], path(signal));
            let headers = [
                ("authorization", endpoint.authorization[job.tenant].as_str()),
                ("content-type", "application/x-protobuf"),
            ];
            let reply = timeout(
                REQUEST_LIMIT,
                http(endpoint.addr, "POST", &url, &headers, job.body),
            )
            .await;
            let elapsed = sent_at.elapsed();
            drop(permit);
            let accepted = {
                let mut sends = sends.borrow_mut();
                sends.lag.push(lag);
                let fail = |sends: &mut Sends, why: String| {
                    sends.error_count += 1;
                    if sends.errors.len() < 5 {
                        sends.errors.push(why);
                    }
                };
                match reply {
                    Ok(Ok((200, body))) => {
                        sends.reply.push(elapsed);
                        let rejected = match signal {
                            Signal::Logs => wire::decode_logs_response(&body),
                            Signal::Spans => wire::decode_traces_response(&body),
                        };
                        match rejected {
                            Ok(rejected) => {
                                let rejected = rejected.unwrap_or(0) as u64;
                                sends.rejected_records += rejected;
                                sends.accepted[job.tenant] += BATCH - rejected;
                                if rejected == 0 {
                                    sends.whole.push((job.tenant, job.first_seq));
                                }
                                rejected == 0
                            }
                            Err(()) => {
                                fail(&mut sends, "unreadable 200 reply".into());
                                false
                            }
                        }
                    }
                    Ok(Ok((status, _))) => {
                        *sends.refused.entry(status.to_string()).or_default() += 1;
                        false
                    }
                    Ok(Err(error)) => {
                        fail(&mut sends, format!("{error:#}"));
                        false
                    }
                    Err(_) => {
                        fail(&mut sends, "request timed out".into());
                        false
                    }
                }
            };
            if sampled && accepted {
                loop {
                    let found = target
                        .found(signal, job.tenant, job.trace, job.first_seq, job.at_ns)
                        .await;
                    match found {
                        Ok(true) => {
                            sends.borrow_mut().search.push(sent_at.elapsed());
                            break;
                        }
                        Ok(false) if sent_at.elapsed() < PROBE_LIMIT => {
                            sleep(Duration::from_millis(20)).await;
                        }
                        other => {
                            let mut sends = sends.borrow_mut();
                            sends.not_found += 1;
                            if let Err(error) = other {
                                if sends.errors.len() < 5 {
                                    sends.errors.push(format!("probe: {error:#}"));
                                }
                            }
                            break;
                        }
                    }
                }
            }
        });
    }
    let mut last = start.elapsed();
    while let Some(done) = tasks.join_next().await {
        done?;
        last = start.elapsed();
    }
    let mut sends = Rc::try_unwrap(sends)
        .map_err(|_| anyhow::anyhow!("sender still shared"))?
        .into_inner();
    sends.elapsed = last;
    Ok(sends)
}

/// Poll until each tenant has as many searchable records as it was told were
/// accepted, or the limit passes. Returns the counts and when they were seen.
async fn drain(
    target: &Target,
    signal: Signal,
    window: Window,
    accepted: [u64; 2],
) -> ([u64; 2], bool, Instant) {
    let deadline = Instant::now() + DRAIN_LIMIT;
    let mut counts = [0; 2];
    loop {
        let mut complete = true;
        for tenant in 0..2 {
            match target.count(signal, tenant, window).await {
                Ok(count) => counts[tenant] = count,
                Err(error) => eprintln!("count: {error:#}"),
            }
            complete &= counts[tenant] >= accepted[tenant];
        }
        if complete || Instant::now() >= deadline {
            return (counts, complete, Instant::now());
        }
        sleep(Duration::from_millis(100)).await;
    }
}

/// Read every record back and compare it with what was sent. `bases` gives the
/// time base of each batch, by tenant and first sequence number.
async fn verify(
    target: &Target,
    signal: Signal,
    window: Window,
    bases: &HashMap<(usize, u64), u64>,
    accepted: &[(usize, u64)],
) -> Result<Json> {
    let mut seen: HashMap<(usize, u64), u64> = HashMap::new();
    let (mut rows, mut cross, mut unexpected) = (0u64, 0u64, 0u64);
    let (mut correct, mut exact, mut changed, mut lost) = (0u64, 0u64, 0u64, 0u64);
    let mut fields: BTreeMap<String, BTreeMap<&'static str, u64>> = BTreeMap::new();
    for (tenant, name) in TENANTS.into_iter().enumerate() {
        for row in target.read(signal, tenant, window).await? {
            rows += 1;
            if row.tenant != name {
                cross += 1;
                continue;
            }
            let first = (row.seq - 1) / BATCH * BATCH + 1;
            let Some(&base) = bases.get(&(tenant, first)) else {
                unexpected += 1;
                continue;
            };
            let count = seen.entry((tenant, row.seq)).or_insert(0);
            *count += 1;
            if *count > 1 {
                continue;
            }
            let verdicts = (row.fields)(&sent(signal, tenant, row.seq, base));
            let worst = verdicts
                .iter()
                .map(|(_, v)| *v)
                .max()
                .unwrap_or(Verdict::Changed);
            exact += u64::from(worst == Verdict::Exact);
            correct += u64::from(worst < Verdict::Absent);
            changed += u64::from(verdicts.iter().any(|(_, v)| *v == Verdict::Changed));
            lost += u64::from(verdicts.iter().any(|(_, v)| *v == Verdict::Absent));
            for (field, verdict) in verdicts {
                if verdict != Verdict::Exact {
                    *fields
                        .entry(field)
                        .or_default()
                        .entry(verdict.name())
                        .or_default() += 1;
                }
            }
        }
    }
    let missing: u64 = accepted
        .iter()
        .map(|(tenant, first)| {
            (*first..first + BATCH)
                .filter(|seq| !seen.contains_key(&(*tenant, *seq)))
                .count() as u64
        })
        .sum();
    Ok(json!({
        "rows_returned": rows,
        "unique_searchable_records": seen.len(),
        "unique_searchable_with_every_field_present_and_unchanged": correct,
        "unique_searchable_identical_types_and_precision": exact,
        "accepted_but_missing": missing,
        "duplicate_rows": seen.values().map(|n| n - 1).sum::<u64>(),
        "records_with_a_changed_value": changed,
        "records_with_an_absent_field": lost,
        "cross_tenant_rows": cross,
        "unexpected_rows": unexpected,
        "fields_not_exact": fields,
    }))
}

async fn signal_run(target: &Rc<Target>, signal: Signal, plan: &Plan) -> Result<Json> {
    let began = wall_ns();
    let window = Window {
        start_ns: began - 1_000_000_000,
        end_ns: began + 3_600 * 1_000_000_000,
    };
    let mut next = [1, 1];
    let mut bases = HashMap::new();
    let mut remember = |jobs: &[Job]| {
        for job in jobs {
            bases.insert((job.tenant, job.first_seq), job.base_ns);
        }
    };

    let period = Duration::from_secs_f64(BATCH as f64 / plan.rate as f64);
    let steady = jobs(
        signal,
        &mut next,
        plan.rate * plan.seconds / BATCH,
        wall_ns(),
        period,
    )?;
    remember(&steady);
    let sampler = Sampler::start(target.processes());
    let steady = send(target.clone(), signal, steady, STEADY_IN_FLIGHT, true).await?;
    let replied = Instant::now();
    let (counts, complete, at) = drain(target, signal, window, steady.accepted).await;
    let mut steady_report = steady.report();
    steady_report["search_ms_from_send"] = percentiles(steady.search.clone());
    steady_report["sampled_batches_not_found"] = json!(steady.not_found);
    steady_report["all_searchable_seconds_after_last_reply"] =
        json!(complete.then(|| at.duration_since(replied).as_secs_f64()));
    steady_report["searchable_at_end"] = json!(counts);
    steady_report["processes"] = sampler.finish();

    let burst = jobs(
        signal,
        &mut next,
        plan.burst / BATCH,
        wall_ns(),
        Duration::ZERO,
    )?;
    remember(&burst);
    let sampler = Sampler::start(target.processes());
    let began = Instant::now();
    let burst = send(target.clone(), signal, burst, BURST_IN_FLIGHT, false).await?;
    let total = [0, 1].map(|t| steady.accepted[t] + burst.accepted[t]);
    let (counts, complete, at) = drain(target, signal, window, total).await;
    let mut burst_report = burst.report();
    burst_report["all_searchable_seconds_from_first_send"] =
        json!(complete.then(|| at.duration_since(began).as_secs_f64()));
    burst_report["searchable_at_end"] = json!(counts);
    burst_report["processes"] = sampler.finish();

    // Only a batch accepted whole is owed back.
    let accepted: Vec<(usize, u64)> = steady.whole.iter().chain(&burst.whole).copied().collect();
    let verification = verify(target, signal, window, &bases, &accepted).await?;
    Ok(json!({"steady": steady_report, "burst": burst_report, "verification": verification}))
}

fn disk_kib(directory: &Path) -> Option<u64> {
    let output = Command::new("du").arg("-sk").arg(directory).output().ok()?;
    String::from_utf8_lossy(&output.stdout)
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

fn load_average() -> String {
    Command::new("sysctl")
        .args(["-n", "vm.loadavg"])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default()
}

async fn arm_run(arm: Arm, plan: &Plan, directory: &Path) -> Result<Json> {
    let load_before = load_average();
    let target = Rc::new(match arm {
        Arm::Candidate => Target::Candidate(Box::new(
            Candidate::start(&plan.clickhouse, directory).await?,
        )),
        Arm::PeerSync | Arm::PeerDefault => Target::Peer(Box::new(
            OpenObserve::start(&plan.openobserve, directory, arm == Arm::PeerSync).await?,
        )),
    });
    let mut report = Map::new();
    report.insert("arm".into(), json!(arm.name()));
    report.insert("load_average_before".into(), json!(load_before));
    if let Target::Peer(p) = target.as_ref() {
        report.insert("settings".into(), json!(p.settings));
    }
    for signal in SIGNALS {
        eprintln!("  {} {}", arm.name(), kind(signal));
        report.insert(
            kind(signal).into(),
            signal_run(&target, signal, plan).await?,
        );
    }
    report.insert("disk_kib_at_end".into(), json!(disk_kib(directory)));
    let mut target = Rc::try_unwrap(target).map_err(|_| anyhow::anyhow!("target still shared"))?;
    match &mut target {
        Target::Candidate(c) => {
            report.insert("sink".into(), c.finish()?);
        }
        Target::Peer(p) => {
            report.insert("alive_at_end".into(), json!(p.alive()));
        }
    }
    Ok(Json::Object(report))
}

/// Run every arm once per trial, rotating which goes first. Each arm's report
/// is written as it finishes; a failed arm is reported and the rest still run.
pub async fn run(plan: Plan) -> Result<()> {
    ensure!(
        plan.rate > 0
            && plan.seconds > 0
            && (plan.rate * plan.seconds).is_multiple_of(BATCH)
            && plan.burst.is_multiple_of(BATCH),
        "rate times seconds, and burst, must be multiples of the batch"
    );
    std::fs::create_dir_all(&plan.out)?;
    let work = std::env::temp_dir().join(format!("obs-peer-{}", std::process::id()));
    std::fs::create_dir(&work)?;
    let mut failed = 0;
    LocalSet::new()
        .run_until(async {
            for trial in 0..plan.trials {
                for step in 0..Arm::ALL.len() {
                    let arm = Arm::ALL[(trial + step) % Arm::ALL.len()];
                    let name = format!("t{trial}-{step}-{}", arm.name());
                    eprintln!("== {name}");
                    let directory = work.join(&name);
                    let report = match arm_run(arm, &plan, &directory).await {
                        Ok(report) => {
                            std::fs::remove_dir_all(&directory)?;
                            report
                        }
                        Err(error) => {
                            failed += 1;
                            eprintln!("FAILED {name}: {error:#}");
                            json!({"arm": arm.name(), "failed": format!("{error:#}")})
                        }
                    };
                    std::fs::write(
                        plan.out.join(format!("{name}.json")),
                        format!("{report:#}\n"),
                    )?;
                }
            }
            anyhow::Ok(())
        })
        .await?;
    ensure!(
        failed == 0,
        "{failed} arm runs failed; see {}",
        work.display()
    );
    std::fs::remove_dir_all(&work)?;
    Ok(())
}
