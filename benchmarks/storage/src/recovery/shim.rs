//! Private synthetic OTLP sink and attempt probe for the P2 recovery trial.
//! The only writer is this run's identity-stamping Observer consumer. Loopback
//! and the fixture allowlist are trial isolation, not a production auth boundary.

use super::reply_loss::{ReplyLoss, Witness};
use crate::contract::*;
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, server::conn::http1, service::service_fn, Request, Response};
use hyper_util::rt::TokioIo;
use observer_observe::consumer::{
    parse_attempt_wire, ATTEMPT_HEADER, RECORD_ID_KEY, TRUSTED_TENANT_KEY,
};
use opentelemetry_proto::tonic::{
    collector::{logs::v1::ExportLogsServiceRequest, trace::v1::ExportTraceServiceRequest},
    common::v1::{any_value::Value, KeyValue},
};
use prost::Message;
use serde::Serialize;
use serde_json::json;
use std::{cell::RefCell, collections::BTreeMap, io, net::SocketAddr, rc::Rc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    task::JoinSet,
    time::timeout,
};

pub(super) const PAGE_LIMIT: usize = 64;
const MAX_BYTES: usize = 32 * 1024;
const MAX_ATTEMPTS: usize = 96;
const MAX_CONNECTIONS: usize = 8;
const CONNECTION_LIMIT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Batch {
    pub tenant: TenantId,
    pub id: BatchId,
    pub rows: Vec<Row>,
}

impl Batch {
    pub async fn write(
        &self,
        adapter: &impl Adapter,
        attempt: &AttemptId,
    ) -> Result<(), StoreError> {
        adapter
            .write(Call::new(&self.tenant).named(attempt), &self.id, &self.rows)
            .await
    }

    /// A single tenant-scoped lookup per row. Exact content matters as well as
    /// ID and time. Identical physical repeats are permitted by the contract.
    pub async fn visible(&self, adapter: &impl Adapter) -> Result<usize> {
        let mut found = 0;
        for row in &self.rows {
            let time = row.data.time_ns();
            let page = adapter
                .record(
                    Call::new(&self.tenant),
                    row.data.signal(),
                    &row.id,
                    Window {
                        start_ns: time,
                        end_ns: time + 1,
                    },
                    PAGE_LIMIT,
                )
                .await?;
            ensure!(!page.truncated, "record probe was truncated");
            ensure!(
                page.rows.iter().all(|stored| {
                    stored.id == row.id && stored.time_ns == time && stored.data == row.data
                }),
                "record probe returned different content for {}",
                row.id.as_str()
            );
            found += usize::from(!page.rows.is_empty());
        }
        Ok(found)
    }
}

/// The one value of a stamp. Missing and repeated ones are errors.
pub(crate) fn stamp<'a>(attrs: &'a [KeyValue], key: &str) -> Result<&'a str> {
    let mut matching = attrs.iter().filter(|attr| attr.key == key);
    let value = matching.next().and_then(|attr| attr.value.as_ref());
    ensure!(matching.next().is_none(), "repeated {key} stamp");
    match value.and_then(|value| value.value.as_ref()) {
        Some(Value::StringValue(value)) => Ok(value),
        _ => anyhow::bail!("missing or invalid {key} stamp"),
    }
}

fn decode(signal: Signal, bytes: Bytes) -> Result<Batch> {
    let mut records = Vec::new();
    match signal {
        Signal::Logs => {
            for resource in ExportLogsServiceRequest::decode(bytes)?.resource_logs {
                for scope in resource.scope_logs {
                    for record in scope.log_records {
                        records.push(Data::Log(Box::new(LogData {
                            resource: resource.resource.clone(),
                            scope: scope.scope.clone(),
                            resource_schema_url: resource.schema_url.clone(),
                            scope_schema_url: scope.schema_url.clone(),
                            record,
                        })));
                    }
                }
            }
        }
        Signal::Spans => {
            for resource in ExportTraceServiceRequest::decode(bytes)?.resource_spans {
                for scope in resource.scope_spans {
                    for span in scope.spans {
                        records.push(Data::Span(Box::new(SpanData {
                            resource: resource.resource.clone(),
                            scope: scope.scope.clone(),
                            resource_schema_url: resource.schema_url.clone(),
                            scope_schema_url: scope.schema_url.clone(),
                            span,
                        })));
                    }
                }
            }
        }
    }
    ensure!((1..=4).contains(&records.len()), "fixture batch size");
    let mut name = None;
    let mut batch = None;
    let mut rows = Vec::new();
    for (ordinal, data) in records.into_iter().enumerate() {
        let attrs = match &data {
            Data::Log(log) => &log.record.attributes,
            Data::Span(span) => &span.span.attributes,
        };
        let tenant = stamp(attrs, TRUSTED_TENANT_KEY)?;
        ensure!(matches!(tenant, "p2-a" | "p2-b"), "tenant outside fixture");
        ensure!(
            name.get_or_insert(TenantId::new(tenant)?).as_str() == tenant,
            "mixed tenant"
        );
        let id = stamp(attrs, RECORD_ID_KEY)?;
        let (prefix, index) = id.split_once('-').context("record ID format")?;
        ensure!(
            prefix.len() == 32
                && prefix.bytes().all(|b| b.is_ascii_hexdigit())
                && index == ordinal.to_string(),
            "record ID format or ordinal"
        );
        ensure!(
            batch.get_or_insert(BatchId::new(prefix)?).as_str() == prefix,
            "mixed batch"
        );
        rows.push(Row {
            id: RecordId::new(id)?,
            data,
        });
    }
    Ok(Batch {
        tenant: name.context("tenant")?,
        id: batch.context("batch ID")?,
        rows,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(super) enum Outcome {
    Running,
    Outage,
    Confirmed,
    Ambiguous,
    Reconciled,
}

pub(super) struct Receipt {
    pub batch: Batch,
    pub outcome: Outcome,
    pub witness: Option<Witness>,
}

#[derive(Default)]
pub(super) struct Ledger {
    pub offline: bool,
    pub receipts: BTreeMap<String, Receipt>,
    pub failure: Option<String>,
    pub open_probes: usize,
}

fn close() -> io::Error {
    io::Error::other("trial closes connection without a reply")
}

async fn deliver(
    adapter: &impl Adapter,
    ledger: &RefCell<Ledger>,
    signal: Signal,
    request: Request<Incoming>,
    fault: &Fault<impl Adapter>,
) -> Result<u16> {
    ensure!(
        request.method() == "POST" && request.uri() == super::path(signal),
        "unexpected request"
    );
    let mut headers = request.headers().get_all(ATTEMPT_HEADER).iter();
    let id = headers.next().context("missing attempt header")?.to_str()?;
    ensure!(
        headers.next().is_none() && parse_attempt_wire(id).is_some(),
        "bad attempt header"
    );
    let id = AttemptId::new(id)?;
    let bytes = Limited::new(request.into_body(), MAX_BYTES)
        .collect()
        .await
        .map_err(|error| anyhow::anyhow!(error))?
        .to_bytes();
    let batch = decode(signal, bytes)?;
    let offline = {
        let mut ledger = ledger.borrow_mut();
        ensure!(
            ledger.receipts.len() < MAX_ATTEMPTS,
            "attempt budget exceeded"
        );
        ensure!(
            !ledger.receipts.contains_key(id.as_str()),
            "reused attempt ID"
        );
        let offline = ledger.offline;
        ledger.receipts.insert(
            id.as_str().into(),
            Receipt {
                batch: batch.clone(),
                outcome: if offline {
                    Outcome::Outage
                } else {
                    Outcome::Running
                },
                witness: None,
            },
        );
        offline
    };
    if offline {
        return Ok(503);
    }
    let (outcome, witness) = if batch.tenant.as_str() == super::TENANTS[0]
        && batch.rows[0].data.time_ns() == fault.time
    {
        let loss = fault
            .relay
            .borrow_mut()
            .take()
            .context("target insert sent twice")?;
        let witness = loss.write(&batch, &id, signal).await?;
        (Outcome::Ambiguous, Some(witness))
    } else {
        batch.write(adapter, &id).await?;
        if adapter.declarations().visible_on_success {
            ensure!(
                batch.visible(adapter).await? == batch.rows.len(),
                "write reply preceded visibility"
            );
        }
        (Outcome::Confirmed, None)
    };
    let mut ledger = ledger.borrow_mut();
    let receipt = ledger
        .receipts
        .get_mut(id.as_str())
        .context("missing attempt")?;
    receipt.outcome = outcome;
    receipt.witness = witness;
    // A lost upstream reply is propagated as a lost downstream reply. It may
    // have written data, so a 503 or a terminal probe answer would be unsound.
    Ok(if outcome == Outcome::Confirmed {
        200
    } else {
        0
    })
}

async fn probe(
    mut stream: tokio::net::TcpStream,
    ledger: Rc<RefCell<Ledger>>,
    registry_id: &str,
) -> io::Result<()> {
    use tokio::io::AsyncReadExt;
    let (reader, mut writer) = stream.split();
    let mut reader = BufReader::new(reader.take(4096));
    // Each consumer probe uses one connection for hello, the startup fence
    // (if needed), and resolution of outstanding attempts.
    for _ in 0..3 {
        let mut line = String::new();
        if reader.read_line(&mut line).await? == 0 {
            return Ok(());
        }
        if !line.ends_with('\n') {
            return Err(close());
        }
        let answer = probe_answer(line.trim(), &ledger, registry_id)?;
        writer.write_all(format!("{answer}\n").as_bytes()).await?;
    }
    Ok(())
}

fn probe_answer(
    line: &str,
    ledger: &RefCell<Ledger>,
    registry_id: &str,
) -> io::Result<serde_json::Value> {
    let answer = match line {
        "hello" => json!({"registry": registry_id}),
        "resolve legacy" => json!({"open": 0}), // This shim accepts only named attempts.
        line => {
            let ids = line.strip_prefix("resolve ").ok_or_else(close)?;
            let mut ledger = ledger.borrow_mut();
            let mut answer = serde_json::Map::new();
            for id in ids.split_whitespace() {
                if parse_attempt_wire(id).is_none() {
                    return Err(close());
                }
                let state = match ledger.receipts.get(id).map(|receipt| receipt.outcome) {
                    Some(Outcome::Confirmed | Outcome::Reconciled) => "committed:0",
                    Some(Outcome::Outage) => "refused",
                    Some(Outcome::Running | Outcome::Ambiguous) => {
                        ledger.open_probes += 1;
                        "open"
                    }
                    // The trial cannot rule out a dispatch that has not arrived.
                    None => "unknown",
                };
                answer.insert(id.into(), json!(state));
            }
            json!(answer)
        }
    };
    Ok(answer)
}

pub(super) struct Shim {
    pub sink: SocketAddr,
    pub probe: SocketAddr,
    pub ledger: Rc<RefCell<Ledger>>,
    _tasks: JoinSet<()>,
}

struct Fault<A> {
    time: u64,
    relay: RefCell<Option<ReplyLoss<A>>>,
}

impl Shim {
    pub async fn start<A: Adapter + 'static>(
        adapter: Rc<A>,
        signal: Signal,
        loss: ReplyLoss<A>,
        target_time: u64,
    ) -> Result<Self> {
        let sink = TcpListener::bind("127.0.0.1:0").await?;
        let control = TcpListener::bind("127.0.0.1:0").await?;
        let (sink_addr, probe_addr) = (sink.local_addr()?, control.local_addr()?);
        let ledger = Rc::new(RefCell::new(Ledger::default()));
        let mut tasks = JoinSet::new();
        let shared = ledger.clone();
        let registry_id = format!(
            "{:016x}{:08x}{:08x}",
            observer_observe::now_ns(),
            std::process::id(),
            probe_addr.port()
        );
        let fault = Rc::new(Fault {
            time: target_time,
            relay: RefCell::new(Some(loss)),
        });
        tasks.spawn_local(async move {
            let mut connections = JoinSet::new();
            while let Ok((stream, _)) = sink.accept().await {
                while connections.try_join_next().is_some() {}
                if connections.len() >= MAX_CONNECTIONS {
                    continue;
                }
                let (adapter, ledger, fault) = (adapter.clone(), shared.clone(), fault.clone());
                connections.spawn_local(async move {
                    let service = service_fn(|request| async {
                        match deliver(adapter.as_ref(), &ledger, signal, request, &fault).await {
                            Ok(0) => Err(close()),
                            Ok(status) => Ok(Response::builder()
                                .status(status)
                                .header("content-type", "application/x-protobuf")
                                .body(Full::<Bytes>::default())
                                .expect("fixed response")),
                            Err(error) => {
                                ledger.borrow_mut().failure = Some(format!("{error:#}"));
                                Err(close())
                            }
                        }
                    });
                    let _ = timeout(
                        CONNECTION_LIMIT,
                        http1::Builder::new()
                            .keep_alive(false)
                            .serve_connection(TokioIo::new(stream), service),
                    )
                    .await;
                });
            }
        });
        let shared = ledger.clone();
        tasks.spawn_local(async move {
            let mut connections = JoinSet::new();
            while let Ok((stream, _)) = control.accept().await {
                while connections.try_join_next().is_some() {}
                if connections.len() < MAX_CONNECTIONS {
                    let ledger = shared.clone();
                    let id = registry_id.clone();
                    connections.spawn_local(async move {
                        let _ = timeout(Duration::from_secs(2), probe(stream, ledger, &id)).await;
                    });
                }
            }
        });
        Ok(Self {
            sink: sink_addr,
            probe: probe_addr,
            ledger,
            _tasks: tasks,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn probe_accepts_hello_fence_and_resolve_on_one_connection() -> Result<()> {
        tokio::task::LocalSet::new()
            .run_until(async {
                let listener = TcpListener::bind("127.0.0.1:0").await?;
                let addr = listener.local_addr()?;
                let mut tasks = JoinSet::new();
                tasks.spawn_local(async move {
                    let (stream, _) = listener.accept().await?;
                    probe(stream, Rc::new(RefCell::new(Ledger::default())), "trial-id").await
                });
                let stream = tokio::net::TcpStream::connect(addr).await?;
                let mut client = BufReader::new(stream);
                let id = "0000000000000001-1";
                for (command, expected) in [
                    ("hello".to_string(), json!({"registry": "trial-id"})),
                    ("resolve legacy".to_string(), json!({"open": 0})),
                    (format!("resolve {id}"), json!({id: "unknown"})),
                ] {
                    client
                        .get_mut()
                        .write_all(format!("{command}\n").as_bytes())
                        .await?;
                    let mut line = String::new();
                    timeout(Duration::from_secs(2), client.read_line(&mut line)).await??;
                    assert_eq!(serde_json::from_str::<serde_json::Value>(&line)?, expected);
                }
                tasks.join_next().await.context("missing probe task")???;
                Ok(())
            })
            .await
    }
}
