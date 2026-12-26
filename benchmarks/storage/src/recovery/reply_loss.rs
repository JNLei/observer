//! One-shot recovery relay. Only the selected batch uses this listener. The
//! shared adapter suites still use their original relays.

use super::shim::Batch;
use crate::contract::{Adapter, AttemptId, Signal, StoreError};
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, client, server, service::service_fn, Method, Request, Response};
use hyper_util::rt::TokioIo;
use serde::Serialize;
use std::{cell::RefCell, io, net::SocketAddr, path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream, UnixListener, UnixStream},
    task::JoinSet,
    time::timeout,
};

const MAX_BYTES: usize = 64 * 1024;
const RELAY_LIMIT: Duration = Duration::from_secs(12);

pub(super) enum Relay {
    ClickHouse(TcpListener, SocketAddr),
    Loki(UnixListener, PathBuf),
    VictoriaTraces(UnixListener, PathBuf),
}

impl Relay {
    async fn suppress(&self, batch: &Batch, attempt: &AttemptId, signal: Signal) -> Result<u16> {
        let (path, status) = match self {
            Self::ClickHouse(..) => ("/", 200),
            Self::Loki(..) => ("/loki/api/v1/push", 204),
            Self::VictoriaTraces(..) => ("/insert/opentelemetry/v1/traces", 200),
        };
        let check_insert = |request: &Request<Incoming>| -> Result<()> {
            ensure!(
                request.method() == Method::POST && request.uri().path() == path,
                "unexpected request to one-shot insert relay"
            );
            if matches!(self, Self::ClickHouse(..)) {
                use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
                let query_id = crate::clickhouse::query_id(&batch.tenant, attempt);
                let statement = crate::clickhouse::insert_statement(signal);
                let query = request
                    .uri()
                    .query()
                    .context("missing ClickHouse insert query")?;
                for (name, value) in [("query_id", query_id), ("query", statement)] {
                    let param = format!("{name}={}", utf8_percent_encode(&value, NON_ALPHANUMERIC));
                    ensure!(
                        query.split('&').any(|pair| pair == param),
                        "unexpected {name} on insert"
                    );
                }
            }
            Ok(())
        };
        match self {
            Self::ClickHouse(listener, target) => {
                let (downstream, _) = listener.accept().await?;
                suppress(
                    downstream,
                    TcpStream::connect(target).await?,
                    batch,
                    status,
                    check_insert,
                )
                .await
            }
            Self::Loki(listener, target) | Self::VictoriaTraces(listener, target) => {
                let (downstream, _) = listener.accept().await?;
                suppress(
                    downstream,
                    UnixStream::connect(target).await?,
                    batch,
                    status,
                    check_insert,
                )
                .await
            }
        }
    }
}

async fn suppress(
    downstream: impl AsyncRead + AsyncWrite + Unpin,
    upstream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    batch: &Batch,
    status: u16,
    check_insert: impl Fn(&Request<Incoming>) -> Result<()>,
) -> Result<u16> {
    let received = RefCell::new(None);
    let upstream = RefCell::new(Some(upstream));
    let service = service_fn(|request| async {
        let result = async {
            check_insert(&request)?;
            let (parts, body) = request.into_parts();
            let body = Limited::new(body, MAX_BYTES)
                .collect()
                .await
                .map_err(|error| anyhow::anyhow!(error))?
                .to_bytes();
            for row in &batch.rows {
                let id = row.id.as_str().as_bytes();
                ensure!(
                    body.windows(id.len()).any(|bytes| bytes == id),
                    "target record missing from insert"
                );
            }
            let stream = upstream
                .borrow_mut()
                .take()
                .context("relay got a second request")?;
            let (mut sender, connection) =
                client::conn::http1::handshake(TokioIo::new(stream)).await?;
            let mut transport = JoinSet::new();
            transport.spawn(connection);
            let reply = sender
                .send_request(Request::from_parts(parts, Full::new(body)))
                .await
                .context("upstream returned no usable HTTP response")?;
            ensure!(
                reply.status() == status,
                "unexpected upstream insert status {}",
                reply.status()
            );
            ensure!(
                !reply.headers().contains_key("X-ClickHouse-Exception-Code"),
                "upstream insert raised an exception"
            );
            let body = Limited::new(reply.into_body(), MAX_BYTES)
                .collect()
                .await
                .map_err(|error| anyhow::anyhow!(error))?
                .to_bytes();
            ensure!(body.is_empty(), "expected empty upstream success reply");
            Ok(status)
        }
        .await;
        received.replace(Some(result));
        // Terminate this connection without sending any part of the reply.
        Err::<Response<Full<Bytes>>, _>(io::Error::other("close recovery insert relay"))
    });
    let closed = server::conn::http1::Builder::new()
        .keep_alive(false)
        .serve_connection(TokioIo::new(downstream), service)
        .await;
    ensure!(
        closed.is_err(),
        "relay did not close the insert without a reply"
    );
    received
        .into_inner()
        .context("relay closed before receiving a targeted insert")?
}

#[derive(Serialize)]
pub(super) struct Witness {
    attempt: String,
    batch: String,
    tenant: String,
    signal: Signal,
    http_status: u16,
}

pub(super) struct ReplyLoss<A> {
    pub adapter: A,
    pub relay: Relay,
}

impl<A: Adapter> ReplyLoss<A> {
    pub async fn write(
        &self,
        batch: &Batch,
        attempt: &AttemptId,
        signal: Signal,
    ) -> Result<Witness> {
        let (outcome, status) = tokio::join!(
            batch.write(&self.adapter, attempt),
            timeout(RELAY_LIMIT, self.relay.suppress(batch, attempt, signal)),
        );
        // An arbitrary indeterminate adapter error is insufficient. The relay
        // must independently see a successful HTTP response on this insert.
        ensure!(
            matches!(outcome, Err(StoreError::Indeterminate(_))),
            "adapter did not observe the suppressed reply: {outcome:?}"
        );
        let http_status = status
            .context("relay witness deadline")
            .and_then(|result| result)
            .context("missing successful dropped-reply witness")?;
        Ok(Witness {
            attempt: attempt.as_str().into(),
            batch: batch.id.as_str().into(),
            tenant: batch.tenant.as_str().into(),
            signal,
            http_status,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        contract::{BatchId, Data, LogData, RecordId, Row, TenantId},
        loki::Loki,
    };
    use opentelemetry_proto::tonic::logs::v1::LogRecord;

    async fn trial(send_reply: bool) -> Result<Result<Witness>> {
        let dir = std::env::temp_dir().join(format!("p2-witness-{}", std::process::id()));
        std::fs::create_dir(&dir)?;
        let result = timeout(Duration::from_secs(3), async {
            let target = dir.join("up");
            let origin = UnixListener::bind(&target)?;
            let front = dir.join("relay");
            let loss = ReplyLoss {
                adapter: Loki::new(&front),
                relay: Relay::Loki(UnixListener::bind(&front)?, target),
            };
            let batch = Batch {
                tenant: TenantId::new("p2-a")?,
                id: BatchId::new("fixture")?,
                rows: vec![Row {
                    id: RecordId::new("fixture-0")?,
                    data: Data::Log(Box::new(LogData {
                        resource: None,
                        scope: None,
                        resource_schema_url: String::new(),
                        scope_schema_url: String::new(),
                        record: LogRecord {
                            time_unix_nano: 1,
                            ..LogRecord::default()
                        },
                    })),
                }],
            };
            let attempt = AttemptId::new("fixture-attempt")?;
            let run_origin = async {
                let (stream, _) = origin.accept().await?;
                let got_insert = std::cell::Cell::new(false);
                let service = service_fn(|request: Request<Incoming>| async {
                    let body = request
                        .into_body()
                        .collect()
                        .await
                        .expect("insert body")
                        .to_bytes();
                    assert!(body.windows(9).any(|part| part == b"fixture-0"));
                    got_insert.set(true);
                    if send_reply {
                        Ok(Response::builder()
                            .status(204)
                            .body(Full::<Bytes>::default())
                            .unwrap())
                    } else {
                        Err(io::Error::other("origin closes before writing a reply"))
                    }
                });
                let _ = server::conn::http1::Builder::new()
                    .keep_alive(false)
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
                ensure!(got_insert.get(), "negative control must reach the origin");
                Ok::<_, anyhow::Error>(())
            };
            let (result, origin) =
                tokio::join!(loss.write(&batch, &attempt, Signal::Logs), run_origin);
            origin?;
            Ok::<_, anyhow::Error>(result)
        })
        .await;
        std::fs::remove_dir_all(&dir)?;
        result.context("bounded reply loss control timed out")?
    }

    #[tokio::test]
    async fn accepts_suppressed_success_and_rejects_origin_close_without_reply() -> Result<()> {
        let witness = trial(true).await??;
        assert_eq!(witness.http_status, 204);
        assert_eq!(witness.attempt, "fixture-attempt");
        assert_eq!(witness.batch, "fixture");
        let error = trial(false)
            .await?
            .err()
            .context("EOF passed without a witness")?;
        assert!(format!("{error:#}").contains("missing successful dropped-reply witness"));
        assert!(format!("{error:#}").contains("upstream returned no usable HTTP response"));
        Ok(())
    }
}
