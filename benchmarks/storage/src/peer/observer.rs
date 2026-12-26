//! The candidate side of the peer run, as its own process so that its CPU and
//! memory can be told apart from the load generator's: Observer's intake and
//! consumers, and a loopback sink that writes each delivered batch through the
//! ClickHouse adapter. Benchmark only; nothing here is production wiring.

use crate::clickhouse::{ClickHouse, Role};
use crate::contract::*;
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, server::conn::http1, service::service_fn, Request, Response};
use hyper_util::rt::TokioIo;
use observer_observe::{
    authority::{Action, Authority, Capture, CredentialConfig, Key, TenantConfig},
    consumer::{self, ConsumerConfig, RECORD_ID_KEY, TRUSTED_TENANT_KEY},
    ingest::{self, App},
    Config, VisibilityContract,
};
use opentelemetry_proto::tonic::{
    collector::{logs::v1::ExportLogsServiceRequest, trace::v1::ExportTraceServiceRequest},
    common::v1::{any_value::Value, KeyValue},
};
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{cell::RefCell, net::SocketAddr, path::PathBuf, rc::Rc, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::watch, task::JoinSet, task::LocalSet};

/// What the runner tells the child, on standard input, so that no password
/// reaches an argument list or the environment.
#[derive(Serialize, Deserialize)]
pub struct ChildConfig {
    pub state: PathBuf,
    pub store: SocketAddr,
    /// Writer and reader of logs, then of spans.
    pub passwords: [String; 4],
}

/// The child's first line of output.
#[derive(Serialize, Deserialize)]
pub struct Ready {
    pub addr: SocketAddr,
    pub tokens: [String; 2],
}

pub(super) fn password_slot(signal: Signal, role: Role) -> usize {
    2 * usize::from(signal == Signal::Spans) + usize::from(role == Role::Reader)
}

#[derive(Default, Debug)]
struct Stats {
    batches: u64,
    records: u64,
    errors: u64,
    last_error: Option<String>,
}

fn stamp<'a>(attrs: &'a [KeyValue], key: &str) -> Result<&'a str> {
    match attrs
        .iter()
        .find(|attr| attr.key == key)
        .and_then(|attr| attr.value.as_ref())
        .and_then(|value| value.value.as_ref())
    {
        Some(Value::StringValue(value)) => Ok(value),
        _ => anyhow::bail!("missing {key} stamp"),
    }
}

/// The tenant, batch ID and rows of one delivery, from the consumer's stamps.
fn decode(signal: Signal, bytes: Bytes) -> Result<(TenantId, BatchId, Vec<Row>)> {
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
    let (mut tenant, mut batch) = (None, None);
    let mut rows = Vec::with_capacity(records.len());
    for data in records {
        let attrs = match &data {
            Data::Log(log) => &log.record.attributes,
            Data::Span(span) => &span.span.attributes,
        };
        let name = stamp(attrs, TRUSTED_TENANT_KEY)?;
        ensure!(
            tenant.get_or_insert(TenantId::new(name)?).as_str() == name,
            "mixed tenants"
        );
        let id = stamp(attrs, RECORD_ID_KEY)?;
        let (prefix, _) = id.split_once('-').context("record ID format")?;
        ensure!(
            batch.get_or_insert(BatchId::new(prefix)?).as_str() == prefix,
            "mixed batches"
        );
        rows.push(Row {
            id: RecordId::new(id)?,
            data,
        });
    }
    Ok((
        tenant.context("empty batch")?,
        batch.context("empty batch")?,
        rows,
    ))
}

async fn deliver(
    store: &ClickHouse,
    stats: &RefCell<Stats>,
    request: Request<Incoming>,
) -> Result<()> {
    let signal = match request.uri().path() {
        "/v1/logs" => Signal::Logs,
        "/v1/traces" => Signal::Spans,
        other => anyhow::bail!("unexpected path {other}"),
    };
    let bytes = Limited::new(request.into_body(), 8 << 20)
        .collect()
        .await
        .map_err(|error| anyhow::anyhow!(error))?
        .to_bytes();
    let (tenant, batch, rows) = decode(signal, bytes)?;
    store.write(Call::new(&tenant), &batch, &rows).await?;
    let mut stats = stats.borrow_mut();
    stats.batches += 1;
    stats.records += rows.len() as u64;
    Ok(())
}

fn serve_sink(
    listener: TcpListener,
    store: Rc<ClickHouse>,
    stats: Rc<RefCell<Stats>>,
    tasks: &mut JoinSet<()>,
) {
    tasks.spawn_local(async move {
        let mut connections = JoinSet::new();
        while let Ok((stream, _)) = listener.accept().await {
            while connections.try_join_next().is_some() {}
            let (store, stats) = (store.clone(), stats.clone());
            connections.spawn_local(async move {
                let service = service_fn(|request| async {
                    // Any failure asks the consumer to retry: it keeps the
                    // batch in its log until this reply is 200.
                    let status = match deliver(&store, &stats, request).await {
                        Ok(()) => 200,
                        Err(error) => {
                            let mut stats = stats.borrow_mut();
                            stats.errors += 1;
                            stats.last_error = Some(format!("{error:#}"));
                            503
                        }
                    };
                    Response::builder()
                        .status(status)
                        .header("content-type", "application/x-protobuf")
                        .body(Full::<Bytes>::default())
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
}

/// Run until standard input closes, then print the sink's counts.
pub async fn child() -> Result<()> {
    let mut line = String::new();
    std::io::stdin()
        .read_line(&mut line)
        .context("reading the configuration")?;
    let config: ChildConfig = serde_json::from_str(&line)?;
    LocalSet::new()
        .run_until(async move {
            let authority = Authority::open(&config.state, true)?;
            authority.provision(&config.state, false)?;
            let ticket = std::fs::read_to_string(config.state.join("bootstrap.token"))?;
            let owner =
                Key::from_token(&authority.bootstrap(&Key::from_token(ticket.trim())?)?.token)?;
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
                            service: "p2-peer".into(),
                            permissions: vec![Action::IngestLogs, Action::IngestSpans],
                        },
                    )?
                    .token)
            };
            let tokens = [issue(super::TENANTS[0])?, issue(super::TENANTS[1])?];
            drop(authority);

            let mut tasks = JoinSet::new();
            let stats = Rc::new(RefCell::new(Stats::default()));
            let store = Rc::new(ClickHouse::new(config.store, |signal, role| {
                config.passwords[password_slot(signal, role)].clone()
            }));
            let sink = TcpListener::bind("127.0.0.1:0").await?;
            let sink_addr = sink.local_addr()?;
            serve_sink(sink, store, stats.clone(), &mut tasks);

            let app = Arc::new(App::open(
                &config.state,
                Config {
                    logs_sink_visibility: VisibilityContract::AdapterDeclaredSyncVisible,
                    spans_sink_visibility: VisibilityContract::AdapterDeclaredSyncVisible,
                    ..Config::default()
                },
            )?);
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            // Held so that the consumers run for as long as the child does.
            let (_shutdown, stop) = watch::channel(false);
            for (signal, log, path) in [
                (consumer::Signal::Logs, app.logs().clone(), "/v1/logs"),
                (consumer::Signal::Spans, app.spans().clone(), "/v1/traces"),
            ] {
                let authority = app.authority().clone();
                let url = format!("http://{sink_addr}{path}");
                let stop = stop.clone();
                tasks.spawn(async move {
                    consumer::run(
                        signal,
                        log,
                        authority,
                        url,
                        ConsumerConfig {
                            stamp_identity: true,
                            request_timeout: Duration::from_secs(30),
                            backoff_max: Duration::from_secs(2),
                            ..ConsumerConfig::default()
                        },
                        stop,
                    )
                    .await;
                });
            }
            tasks.spawn(async move {
                ingest::serve(listener, app).await.expect("peer intake");
            });
            println!("{}", serde_json::to_string(&Ready { addr, tokens })?);

            // The runner closes the pipe when it is done.
            tokio::task::spawn_blocking(|| {
                std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink())
            })
            .await??;
            let stats = stats.borrow();
            println!(
                "{}",
                json!({
                    "sink_batches": stats.batches,
                    "sink_records": stats.records,
                    "sink_errors": stats.errors,
                    "sink_last_error": stats.last_error,
                })
            );
            Ok(())
        })
        .await
}
