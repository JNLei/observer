//! P2 slice 5. Drive the actual Observer intake and consumer against the
//! benchmark adapters, with separate store reads as the visibility oracle.

mod shim;

use crate::{
    clickhouse_server::ClickHouseServer, contract::*, harness::LokiHarness, suite::Harness,
    victoriatraces_server::VictoriaTracesServer,
};
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{client::conn::http1, Request};
use hyper_util::rt::TokioIo;
use observer_observe::{
    authority::{Action, Authority, Capture, CredentialConfig, Key, TenantConfig},
    consumer::{self, AttemptAccounting, ConsumerConfig, RECORD_ID_KEY, TRUSTED_TENANT_KEY},
    ingest::{self, App},
    Config, VisibilityContract,
};
use opentelemetry_proto::tonic::{
    collector::{logs::v1::ExportLogsServiceRequest, trace::v1::ExportTraceServiceRequest},
    common::v1::{any_value::Value, AnyValue, KeyValue},
    logs::v1::{LogRecord, ResourceLogs, ScopeLogs},
    trace::v1::{ResourceSpans, ScopeSpans, Span},
};
use prost::Message;
use serde_json::{json, Value as Json};
use shim::{Batch, Outcome, Shim, PAGE_LIMIT};
use std::{net::SocketAddr, path::Path, rc::Rc, sync::Arc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    task::{JoinSet, LocalSet},
    time::{sleep, timeout, Instant},
};

const TENANTS: [&str; 2] = ["p2-a", "p2-b"];
const TRACE: TraceId = TraceId([42; 16]);
const WAIT: Duration = Duration::from_secs(25);
const CASE_LIMIT: Duration = Duration::from_secs(240);

trait StoreProcess: Harness {
    fn stop(&mut self) -> Result<()>;
    async fn resume(&mut self) -> Result<()>;
}

macro_rules! store_process {
    ($($store:ty),+ $(,)?) => {$(
        impl StoreProcess for $store {
            fn stop(&mut self) -> Result<()> { self.kill() }
            async fn resume(&mut self) -> Result<()> { self.spawn().await }
        }
    )+};
}
store_process!(LokiHarness, ClickHouseServer, VictoriaTracesServer);

pub(super) fn path(signal: Signal) -> &'static str {
    match signal {
        Signal::Logs => "/v1/logs",
        Signal::Spans => "/v1/traces",
    }
}

fn status_name(signal: Signal) -> &'static str {
    match signal {
        Signal::Logs => "logs",
        Signal::Spans => "spans",
    }
}

fn attribute(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue {
            value: Some(Value::StringValue(value.into())),
        }),
        ..Default::default()
    }
}

// Batch 2 has an earlier event time than batch 1. Tenant fixtures share a trace
// but have distinct content. Every input forges the other tenant and row ID.
fn event_time(base: u64, tenant: usize, seq: u64, ordinal: u64) -> u64 {
    let event_order = match seq {
        1 => 2,
        2 => 1,
        n => n,
    };
    base + event_order * 1_000_000 + tenant as u64 * 1000 + ordinal
}

fn fixture(signal: Signal, base: u64, tenant: usize, seq: u64) -> Vec<u8> {
    let attrs = || {
        vec![
            attribute(TRUSTED_TENANT_KEY, TENANTS[1 - tenant]),
            attribute(RECORD_ID_KEY, "forged"),
        ]
    };
    let label = |ordinal| format!("{}-{seq}-{ordinal}", TENANTS[tenant]);
    let time = |ordinal| event_time(base, tenant, seq, ordinal);
    match signal {
        Signal::Logs => ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: (0..2)
                        .map(|ordinal| LogRecord {
                            time_unix_nano: time(ordinal),
                            severity_number: 9,
                            body: Some(AnyValue {
                                value: Some(Value::StringValue(label(ordinal))),
                            }),
                            trace_id: TRACE.0.to_vec(),
                            span_id: time(ordinal).to_be_bytes().to_vec(),
                            attributes: attrs(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec(),
        Signal::Spans => ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                scope_spans: vec![ScopeSpans {
                    spans: (0..2)
                        .map(|ordinal| Span {
                            start_time_unix_nano: time(ordinal),
                            end_time_unix_nano: time(ordinal) + 1000,
                            name: label(ordinal),
                            trace_id: TRACE.0.to_vec(),
                            span_id: time(ordinal).to_be_bytes().to_vec(),
                            attributes: attrs(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec(),
    }
}

struct Observer {
    addr: SocketAddr,
    tokens: [String; 2],
    signal: Signal,
    visible: bool,
    shutdown: watch::Sender<bool>,
    tasks: JoinSet<()>,
}

impl Observer {
    async fn start(dir: &Path, signal: Signal, shim: &Shim, visible: bool) -> Result<Self> {
        let authority = Authority::open(dir, true)?;
        authority.provision(dir, false)?;
        let ticket = std::fs::read_to_string(dir.join("bootstrap.token"))?;
        let owner = Key::from_token(&authority.bootstrap(&Key::from_token(ticket.trim())?)?.token)?;
        let issue = |tenant: &str| -> Result<String> {
            authority.create_tenant(
                &owner,
                TenantConfig {
                    tenant: tenant.into(),
                    capture: Capture::Full,
                },
            )?;
            Ok(authority
                .issue(
                    &owner,
                    tenant,
                    CredentialConfig {
                        service: "p2-fixture".into(),
                        permissions: vec![Action::IngestLogs, Action::IngestSpans],
                    },
                )?
                .token)
        };
        let tokens = [issue(TENANTS[0])?, issue(TENANTS[1])?];
        let visibility = if visible {
            VisibilityContract::AdapterDeclaredSyncVisible
        } else {
            VisibilityContract::Unknown
        };
        let (logs_sink_visibility, spans_sink_visibility) = match signal {
            Signal::Logs => (visibility, VisibilityContract::Unknown),
            Signal::Spans => (VisibilityContract::Unknown, visibility),
        };
        let app = Arc::new(App::open(
            dir,
            Config {
                tenant_byte_quota: Some(64 * 1024),
                global_byte_quota: Some(128 * 1024),
                logs_sink_visibility,
                spans_sink_visibility,
                ..Config::default()
            },
        )?);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (sink_signal, log) = match signal {
            Signal::Logs => (consumer::Signal::Logs, app.logs().clone()),
            Signal::Spans => (consumer::Signal::Spans, app.spans().clone()),
        };
        let url = format!("http://{}{}", shim.sink, path(signal));
        let (shutdown, stop) = watch::channel(false);
        let mut tasks = JoinSet::new();
        let authority = app.authority().clone();
        let probe_addr = shim.probe;
        tasks.spawn(async move {
            consumer::run(
                sink_signal,
                log,
                authority,
                url,
                ConsumerConfig {
                    stamp_identity: true,
                    attempt_accounting: AttemptAccounting::Probe { probe_addr },
                    // The ClickHouse relay closes on the upstream reply. The longer
                    // consumer deadline also allows the VictoriaTraces barrier.
                    request_timeout: Duration::from_secs(20),
                    backoff_min: Duration::from_millis(200),
                    backoff_max: Duration::from_secs(2),
                    ..ConsumerConfig::default()
                },
                stop,
            )
            .await;
        });
        tasks.spawn(async move {
            ingest::serve(listener, app).await.expect("trial intake");
        });
        Ok(Self {
            addr,
            tokens,
            signal,
            visible,
            shutdown,
            tasks,
        })
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        token: &str,
        body: Vec<u8>,
    ) -> Result<(u16, Bytes)> {
        timeout(Duration::from_secs(4), async {
            let socket = TcpStream::connect(self.addr).await?;
            let (mut sender, transport) = http1::handshake(TokioIo::new(socket)).await?;
            let mut connection = JoinSet::new();
            connection.spawn(transport);
            let response = sender
                .send_request(
                    Request::builder()
                        .method(method)
                        .uri(path)
                        .header("host", "localhost")
                        .header("authorization", format!("Bearer {token}"))
                        .header("content-type", "application/x-protobuf")
                        .body(Full::new(Bytes::from(body)))?,
                )
                .await?;
            let status = response.status().as_u16();
            let bytes = Limited::new(response.into_body(), 32 * 1024)
                .collect()
                .await
                .map_err(|error| anyhow::anyhow!(error))?
                .to_bytes();
            Ok((status, bytes))
        })
        .await
        .context("Observer HTTP deadline")?
    }

    async fn ingest(&self, base: u64, tenant: usize, seq: u64) -> Result<()> {
        let (status, bytes) = self
            .request(
                "POST",
                path(self.signal),
                &self.tokens[tenant],
                fixture(self.signal, base, tenant, seq),
            )
            .await?;
        ensure!(
            status == 200,
            "tenant {tenant} batch {seq}: intake response {status}"
        );
        // Both OTLP responses encode full success as an empty message.
        ensure!(
            bytes.is_empty(),
            "tenant {tenant} batch {seq}: nonempty OTLP acknowledgement"
        );
        Ok(())
    }

    async fn snapshot(&self, committed: [u64; 2], ceiling: [u64; 2]) -> Result<Snapshot> {
        let mut status = Vec::new();
        let mut indexed = [0; 2];
        let mut outstanding = [0; 2];
        let (name, other) = match self.signal {
            Signal::Logs => ("logs", "spans"),
            Signal::Spans => ("spans", "logs"),
        };
        for tenant in 0..2 {
            let (code, body) = self
                .request("GET", "/v1/status", &self.tokens[tenant], vec![])
                .await?;
            ensure!(code == 200, "status endpoint returned {code}");
            let body: Json = serde_json::from_slice(&body)?;
            let s = &body["signals"][name];
            ensure!(
                s["committed"] == committed[tenant],
                "wrong committed position for tenant {tenant}: {s}"
            );
            indexed[tenant] = s["indexed"].as_u64().context("indexed position")?;
            ensure!(
                indexed[tenant] <= ceiling[tenant],
                "tenant {tenant} indexed past confirmed prefix: {s}"
            );
            ensure!(
                if self.visible {
                    s["queryable"] == indexed[tenant]
                        && s["queryable_basis"] == "adapter_declared_sync_visible"
                } else {
                    s["queryable"].is_null() && s["queryable_basis"] == "unknown"
                },
                "wrong queryable contract: {s}"
            );
            ensure!(
                body["signals"][other]["committed"] == 0 && body["signals"][other]["indexed"] == 0,
                "cross-signal position"
            );
            ensure!(
                s["quarantined"]
                    .as_object()
                    .is_some_and(|counts| counts.values().all(|n| n == 0)),
                "unexpected disposition: {s}"
            );
            outstanding[tenant] = s["attempts_outstanding"].as_u64().unwrap_or(0);
            status.push(body);
        }
        ensure!(
            status[0]["tenant"].is_u64()
                && status[1]["tenant"].is_u64()
                && status[0]["tenant"] != status[1]["tenant"],
            "status tenant isolation"
        );
        Ok(Snapshot {
            indexed,
            outstanding,
            status,
        })
    }

    async fn stop(mut self) -> Result<()> {
        let _ = self.shutdown.send(true);
        // The server has no graceful-stop hook. Its abort is expected.
        timeout(Duration::from_secs(5), async {
            // The intake task is still listening after the consumer shutdown.
            // Wait for the first task (the consumer) before aborting intake.
            self.tasks
                .join_next()
                .await
                .context("missing Observer tasks")??;
            self.tasks.shutdown().await;
            Ok(())
        })
        .await
        .context("Observer shutdown deadline")?
    }
}

struct Snapshot {
    indexed: [u64; 2],
    outstanding: [u64; 2],
    status: Vec<Json>,
}

fn shim_ok(shim: &Shim) -> Result<()> {
    if let Some(error) = &shim.ledger.borrow().failure {
        bail!("shim failed: {error}");
    }
    Ok(())
}

async fn checkpoint(
    observer: &Observer,
    shim: &Shim,
    committed: [u64; 2],
    ceiling: [u64; 2],
    ready: impl Fn(&Snapshot) -> bool,
) -> Result<Snapshot> {
    let deadline = Instant::now() + WAIT;
    loop {
        shim_ok(shim)?;
        let snapshot = observer.snapshot(committed, ceiling).await?;
        if ready(&snapshot) {
            return Ok(snapshot);
        }
        ensure!(
            Instant::now() < deadline,
            "checkpoint expired: {:?}",
            snapshot.status
        );
        sleep(Duration::from_millis(30)).await;
    }
}

fn batch_for(
    shim: &Shim,
    base: u64,
    tenant: usize,
    seq: u64,
    outcome: Outcome,
) -> Result<(String, Batch)> {
    let ledger = shim.ledger.borrow();
    let mut matches = ledger.receipts.iter().filter(|(_, r)| {
        r.batch.rows[0].data.time_ns() == event_time(base, tenant, seq, 0) && r.outcome == outcome
    });
    let (attempt, receipt) = matches.next().context("no matching delivery receipt")?;
    ensure!(
        matches.next().is_none(),
        "multiple final receipts for one batch"
    );
    ensure!(
        receipt.batch.tenant.as_str() == TENANTS[tenant],
        "wrong stamped tenant"
    );
    ensure!(
        receipt.batch.rows.len() == 2
            && receipt.batch.rows[1].data.time_ns() == event_time(base, tenant, seq, 1),
        "missing or changed fixture row"
    );
    Ok((attempt.clone(), receipt.batch.clone()))
}

async fn query(
    adapter: &impl Adapter,
    shim: &Shim,
    signal: Signal,
    base: u64,
    counts: [u64; 2],
) -> Result<()> {
    let window = Window {
        start_ns: base,
        end_ns: base + 10_000_000,
    };
    let mut expected = [Vec::new(), Vec::new()];
    for (tenant, count) in counts.into_iter().enumerate() {
        for seq in 1..=count {
            let outcome = if tenant == 0 && seq == 3 {
                Outcome::Reconciled
            } else {
                Outcome::Confirmed
            };
            expected[tenant].extend(batch_for(shim, base, tenant, seq, outcome)?.1.rows);
        }
    }
    for (tenant, name) in TENANTS.into_iter().enumerate() {
        let name = TenantId::new(name)?;
        let call = Call::new(&name);
        for page in [
            adapter.time_range(call, signal, window, PAGE_LIMIT).await?,
            adapter
                .trace(call, signal, TRACE, window, PAGE_LIMIT)
                .await?,
        ] {
            ensure!(!page.truncated, "query truncated fixture");
            for stored in &page.rows {
                ensure!(
                    expected[tenant].iter().any(|row| row.id == stored.id
                        && row.data == stored.data
                        && row.data.time_ns() == stored.time_ns),
                    "unexpected or changed row in query for {}",
                    name.as_str()
                );
            }
            for row in &expected[tenant] {
                ensure!(
                    page.rows.iter().any(|stored| stored.id == row.id),
                    "missing {} from query",
                    row.id.as_str()
                );
            }
        }
        for row in &expected[1 - tenant] {
            let leaked = adapter
                .record(call, signal, &row.id, window, PAGE_LIMIT)
                .await?;
            ensure!(
                leaked.rows.is_empty() && !leaked.truncated,
                "other tenant's record found"
            );
        }
    }
    Ok(())
}

async fn scenario(
    adapter: &impl Adapter,
    store: &mut impl StoreProcess,
    observer: &Observer,
    shim: &Shim,
    base: u64,
    evidence: &mut Vec<Json>,
) -> Result<()> {
    let signal = observer.signal;
    let mut mark =
        |phase, snap: Snapshot| evidence.push(json!({"phase": phase, "status": snap.status}));
    observer.ingest(base, 0, 1).await?;
    mark(
        "baseline",
        checkpoint(observer, shim, [1, 0], [1, 0], |s| s.indexed == [1, 0]).await?,
    );
    query(adapter, shim, signal, base, [1, 0]).await?;

    shim.ledger.borrow_mut().offline = true;
    store.stop()?;
    let baseline = batch_for(shim, base, 0, 1, Outcome::Confirmed)?.1;
    ensure!(
        baseline.visible(adapter).await.is_err(),
        "the stopped store still answers"
    );
    observer.ingest(base, 0, 2).await?;
    observer.ingest(base, 1, 1).await?;
    let saw_outage = |tenant| {
        shim.ledger
            .borrow()
            .receipts
            .values()
            .any(|r| r.outcome == Outcome::Outage && r.batch.tenant.as_str() == tenant)
    };
    mark(
        "store stopped, admissions durable",
        checkpoint(observer, shim, [2, 1], [1, 0], |s| {
            s.indexed == [1, 0] && TENANTS.into_iter().all(saw_outage)
        })
        .await?,
    );

    store.resume().await?;
    query(adapter, shim, signal, base, [1, 0]).await?;
    // Admit another live batch while the earlier batches still have no reply.
    observer.ingest(base, 1, 2).await?;
    mark(
        "restart, backlog and fresh admission",
        observer.snapshot([2, 2], [1, 0]).await?,
    );
    shim.ledger.borrow_mut().offline = false;
    mark(
        "drained",
        checkpoint(observer, shim, [2, 2], [2, 2], |s| {
            s.indexed == [2, 2] && s.outstanding == [0, 0]
        })
        .await?,
    );
    query(adapter, shim, signal, base, [2, 2]).await?;
    {
        let ledger = shim.ledger.borrow();
        for (tenant, seq) in [(0, 2), (1, 1)] {
            let batch = batch_for(shim, base, tenant, seq, Outcome::Confirmed)?.1;
            ensure!(
                ledger
                    .receipts
                    .values()
                    .any(|r| r.outcome == Outcome::Outage && r.batch == batch),
                "outage retry changed the batch ID or rows"
            );
        }
    }

    store.set_reply_loss(true);
    observer.ingest(base, 0, 3).await?;
    mark(
        "lost store and consumer replies, probe open",
        checkpoint(observer, shim, [3, 2], [2, 2], |s| {
            s.outstanding[0] == 1
                && shim.ledger.borrow().open_probes > 0
                && batch_for(shim, base, 0, 3, Outcome::Ambiguous).is_ok()
        })
        .await?,
    );
    store.set_reply_loss(false);
    let (attempt, batch) = batch_for(shim, base, 0, 3, Outcome::Ambiguous)?;
    // No store-side execution may still be running when we retry this ambiguous
    // call. A process kill/reap supplies that boundary for this single node.
    // Sample before new writes: a VictoriaTraces barrier can flush another
    // tenant's data in the same day partition.
    store.restart().await?;
    let seen_before_retry = batch.visible(adapter).await?;
    observer.ingest(base, 0, 4).await?;
    observer.ingest(base, 1, 3).await?;
    mark(
        "restart and later admissions, other tenant indexed with gap still open",
        checkpoint(observer, shim, [4, 3], [2, 3], |s| {
            s.indexed == [2, 3] && s.outstanding[0] >= 1
        })
        .await?,
    );
    batch
        .write(adapter, &AttemptId::new(format!("{attempt}-replay"))?)
        .await?;
    ensure!(
        batch.visible(adapter).await? == batch.rows.len(),
        "retry did not restore all rows"
    );
    {
        let mut ledger = shim.ledger.borrow_mut();
        let receipt = ledger
            .receipts
            .get_mut(&attempt)
            .context("lost receipt disappeared")?;
        ensure!(
            receipt.outcome == Outcome::Ambiguous,
            "lost receipt was already resolved"
        );
        receipt.outcome = Outcome::Reconciled;
    }
    mark(
        "readback confirmed, prefix advanced",
        checkpoint(observer, shim, [4, 3], [4, 3], |s| {
            s.indexed == [4, 3] && s.outstanding == [0, 0]
        })
        .await?,
    );
    query(adapter, shim, signal, base, [4, 3]).await?;
    let ledger = shim.ledger.borrow();
    ensure!(
        ledger
            .receipts
            .values()
            .filter(|r| r.batch.id == batch.id)
            .count()
            == 1,
        "consumer redispatched an open attempt"
    );
    ensure!(
        ledger.receipts.values().all(|r| matches!(
            r.outcome,
            Outcome::Outage | Outcome::Confirmed | Outcome::Reconciled
        )),
        "unresolved shim attempts"
    );
    evidence.push(json!({
        "phase": "exact tenant reads and replay accounting",
        "ambiguous_batch": batch.id.as_str(),
        "rows_visible_after_kill_before_retry": seen_before_retry,
        "rows_visible_after_retry": batch.rows.len(),
        "consumer_sends_of_ambiguous_batch": 1,
        "same_id_store_retries_of_ambiguous_batch": 1,
        "attempts_seen": ledger.receipts.len(),
        "open_probe_answers": ledger.open_probes,
        "outage_replies": ledger.receipts.values().filter(|r| r.outcome == Outcome::Outage).count(),
        "logical_rows_by_tenant": [8, 6],
    }));
    Ok(())
}

async fn run_case<A: Adapter + 'static>(
    adapter: A,
    store: &mut impl StoreProcess,
    signal: Signal,
    directory: &Path,
) -> Json {
    let adapter = Rc::new(adapter);
    let declared = adapter.declarations();
    let mut evidence = Vec::new();
    let result = timeout(CASE_LIMIT, async {
        let shim = Shim::start(adapter.clone(), signal).await?;
        let observer = Observer::start(
            &directory.join(status_name(signal)),
            signal,
            &shim,
            declared.visible_on_success,
        )
        .await?;
        let base = u64::try_from(observer_observe::now_ns())? - 10_000_000_000;
        let result = scenario(
            adapter.as_ref(),
            store,
            &observer,
            &shim,
            base,
            &mut evidence,
        )
        .await;
        let shutdown = observer.stop().await;
        result.and(shutdown)
    })
    .await
    .context("case deadline")
    .and_then(|result| result);
    let error = result.err().map(|e| format!("{e:#}"));
    println!(
        "{} recovery {}: {}",
        declared.adapter,
        status_name(signal),
        error.as_deref().unwrap_or("PASS")
    );
    json!({"signal": signal, "declarations": declared, "passed": error.is_none(), "error": error, "evidence": evidence})
}

pub async fn run(
    store: &str,
    binary: &Path,
    config: Option<&Path>,
    directory: &Path,
) -> Result<Json> {
    LocalSet::new()
        .run_until(async {
            let cases = match store {
                "loki" => {
                    let mut server = LokiHarness::start(
                        binary,
                        config.context("Loki config required")?,
                        directory,
                    )
                    .await?;
                    vec![
                        run_case(
                            crate::loki::Loki::new(server.socket()),
                            &mut server,
                            Signal::Logs,
                            directory,
                        )
                        .await,
                    ]
                }
                "clickhouse" => {
                    let mut server = ClickHouseServer::start(binary, directory).await?;
                    let logs =
                        run_case(server.adapter(), &mut server, Signal::Logs, directory).await;
                    // Reset any fault/child state left by a failed logs case. Use
                    // the independent signal database for the spans case.
                    server.set_reply_loss(false);
                    server.stop()?;
                    server.resume().await?;
                    let spans =
                        run_case(server.adapter(), &mut server, Signal::Spans, directory).await;
                    vec![logs, spans]
                }
                "victoriatraces" => {
                    let mut server = VictoriaTracesServer::start(binary, directory).await?;
                    vec![run_case(server.adapter(), &mut server, Signal::Spans, directory).await]
                }
                _ => bail!("unknown store {store}"),
            };
            Ok(json!({"passed": cases.iter().all(|case| case["passed"] == true), "cases": cases}))
        })
        .await
}
