//! Corpus generator and open-loop OTLP/HTTP sender. Writes an intent line to
//! the ledger *before* sending, and a result line after the reply, so a
//! generator crash mid-send still leaves the intent for the reconciler.
//!
//! `--first-seq N` starts the sequences at `N`, so a second run for a tenant
//! need not collide with the first. `--copies N` sends each batch's same bytes as
//! `N` separate requests, each with its own ledger lines carrying `copy`; they
//! count towards `--rate`. A reply's `Retry-After` is kept as `retry_after`.
//! Nothing is ever retried. Without these the ledger lines are as before.
//!
//! `--plain-body=true`, `--nested-secret=true` and `--sparse-fields=true` select
//! a [`Corpus`] variant.
//! `--summary=true` prints the request count and uncompressed bytes on stdout.

use crate::record::{log_record, span, timestamps_fit, Corpus};
use crate::wire;
use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use flate2::write::GzEncoder;
use flate2::Compression;
use http_body_util::Full;
use hyper::header::{CONTENT_ENCODING, CONTENT_TYPE, HOST, RETRY_AFTER};
use hyper::{Method, Request};
use hyper_util::rt::TokioIo;
use serde::Serialize;
use serde_json::json;
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::time::Instant;

pub const PROTO: &str = "application/x-protobuf";

#[derive(Debug, Clone)]
pub struct GenArgs {
    pub run: String,
    pub seed: u64,
    pub arm: String,
    pub tenant: String,
    pub signal: String,
    pub records: u64,
    pub batch: usize,
    pub endpoint: String,
    pub ledger: PathBuf,
    pub token: Option<String>,
    pub concurrency: usize,
    pub rate: Option<f64>,
    pub gzip: bool,
    pub first_seq: u64,
    pub copies: u64,
    pub corpus: Corpus,
    pub summary: bool,
}

fn now_ns() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}

#[derive(Serialize)]
struct Intent<'a> {
    kind: &'static str,
    run: &'a str,
    arm: &'a str,
    tenant: &'a str,
    signal: &'a str,
    first_seq: u64,
    last_seq: u64,
    scheduled_ns: u128,
    #[serde(skip_serializing_if = "Option::is_none")]
    copy: Option<u64>,
}

#[derive(Clone)]
struct Job {
    /// Which of the `--copies` requests this is, when there is more than one.
    copy: Option<u64>,
    first_seq: u64,
    last_seq: u64,
    wire: Vec<u8>,
    gzipped: Option<Vec<u8>>,
}

async fn post(
    conn: &mut hyper::client::conn::http1::SendRequest<Full<Bytes>>,
    endpoint: &str,
    path: &str,
    body: Vec<u8>,
    gzip: bool,
    token: Option<&str>,
) -> Result<(u16, Option<String>, Vec<u8>)> {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(format!("{endpoint}{path}"))
        .header(HOST, "localhost")
        .header(CONTENT_TYPE, PROTO);
    if gzip {
        builder = builder.header(CONTENT_ENCODING, "gzip");
    }
    if let Some(token) = token {
        builder = builder.header("Authorization", format!("Bearer {token}"));
    }
    let request = builder.body(Full::new(Bytes::from(body)))?;
    let reply = conn.send_request(request).await?;
    let code = reply.status().as_u16();
    let retry_after = reply
        .headers()
        .get(RETRY_AFTER)
        .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned());
    let data = http_body_util::BodyExt::collect(reply.into_body())
        .await?
        .to_bytes()
        .to_vec();
    Ok((code, retry_after, data))
}

fn outcome_for(status: u16) -> &'static str {
    match status {
        200 => "success",
        429 | 500..=599 => "unknown",
        400..=499 => "reject",
        _ => "unknown",
    }
}

/// Open-loop schedule shared by every worker (period pacing and the epoch
/// anchor used to derive the intended wall-clock send time).
#[derive(Clone, Copy)]
struct Schedule {
    period: Duration,
    epoch_at_start: u128,
    start: Instant,
}

/// One request over a fresh connection: no reuse, no retry, so a transport
/// failure is always an unconfirmed `unknown` outcome.
async fn send_once(
    addr: std::net::SocketAddr,
    endpoint: &str,
    path: &str,
    body: Vec<u8>,
    gzip: bool,
    token: Option<&str>,
) -> Result<(u16, Option<String>, Vec<u8>)> {
    let stream = TcpStream::connect(addr).await?;
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
    let mut transport = tokio::task::JoinSet::new();
    transport.spawn(connection);
    let result = post(&mut sender, endpoint, path, body, gzip, token).await;
    transport.abort_all();
    result
}

async fn worker(
    args: &GenArgs,
    addr: std::net::SocketAddr,
    ledger: &Mutex<tokio::fs::File>,
    jobs: Arc<tokio::sync::Mutex<std::collections::VecDeque<Job>>>,
    worker_index: usize,
    schedule: Schedule,
) -> Result<()> {
    let path = match args.signal.as_str() {
        "logs" => "/v1/logs",
        "traces" => "/v1/traces",
        other => return Err(anyhow!("unknown signal {other}")),
    };
    let mut index = 0usize;
    loop {
        let job = {
            let mut queue = jobs.lock().await;
            let Some(job) = queue.pop_front() else {
                break;
            };
            job
        };
        let global = worker_index + index * args.concurrency;
        index += 1;
        let due = schedule.start + schedule.period * global as u32;
        tokio::time::sleep_until(due).await;

        // The intended (due) wall-clock time, so generator stalls remain visible
        // as sent_ns - scheduled_ns rather than hidden by recording actual time.
        let scheduled_ns = schedule.epoch_at_start + due.duration_since(schedule.start).as_nanos();
        let intent = Intent {
            kind: "intent",
            run: &args.run,
            arm: &args.arm,
            tenant: &args.tenant,
            signal: &args.signal,
            first_seq: job.first_seq,
            last_seq: job.last_seq,
            scheduled_ns,
            copy: job.copy,
        };
        let line = format!("{}\n", json!(intent));
        // Flush so "intent before send" is durable in the ledger before the
        // request goes out, even if the process is killed mid-send.
        {
            let mut ledger = ledger.lock().await;
            ledger.write_all(line.as_bytes()).await?;
            ledger.flush().await?;
        }

        let body = job.gzipped.clone().unwrap_or_else(|| job.wire.clone());
        let sent_ns = now_ns();
        let mut result = match send_once(
            addr,
            &args.endpoint,
            path,
            body,
            args.gzip,
            args.token.as_deref(),
        )
        .await
        {
            Ok((status, retry_after, data)) => {
                let reply_ns = now_ns();
                let rejected = match args.signal.as_str() {
                    "logs" => wire::decode_logs_response(&data)
                        .unwrap_or(None)
                        .unwrap_or(0),
                    _ => wire::decode_traces_response(&data)
                        .unwrap_or(None)
                        .unwrap_or(0),
                };
                let mut line = json!({
                    "kind": "result",
                    "run": args.run,
                    "arm": args.arm,
                    "tenant": args.tenant,
                    "signal": args.signal,
                    "first_seq": job.first_seq,
                    "last_seq": job.last_seq,
                    "scheduled_ns": scheduled_ns,
                    "sent_ns": sent_ns,
                    "reply_ns": reply_ns,
                    "http_status": status,
                    "rejected": rejected,
                    "outcome": outcome_for(status),
                });
                if let Some(value) = retry_after {
                    line["retry_after"] = json!(value);
                }
                line
            }
            Err(e) => {
                // Transport failure: commit state unconfirmed, status 0.
                json!({
                    "kind": "result",
                    "run": args.run,
                    "arm": args.arm,
                    "tenant": args.tenant,
                    "signal": args.signal,
                    "first_seq": job.first_seq,
                    "last_seq": job.last_seq,
                    "scheduled_ns": scheduled_ns,
                    "sent_ns": sent_ns,
                    "reply_ns": null,
                    "http_status": 0,
                    "rejected": 0,
                    "outcome": "unknown",
                    "error": e.to_string(),
                })
            }
        };
        if let Some(copy) = job.copy {
            result["copy"] = json!(copy);
        }
        {
            let mut ledger = ledger.lock().await;
            ledger.write_all(format!("{}\n", result).as_bytes()).await?;
            ledger.flush().await?;
        }
    }
    Ok(())
}

pub async fn run(args: GenArgs) -> Result<()> {
    if !matches!(args.signal.as_str(), "logs" | "traces") {
        return Err(anyhow!("signal must be logs or traces"));
    }
    let endpoint = args.endpoint.clone();
    let addr: std::net::SocketAddr = match endpoint.strip_prefix("http://") {
        Some(hostport) => hostport
            .split('/')
            .next()
            .unwrap_or("")
            .parse()
            .map_err(|e| anyhow!("generator endpoint must be http://host:port: {e}"))?,
        None => return Err(anyhow!("generator endpoint must be http://")),
    };
    if !addr.ip().is_loopback() {
        return Err(anyhow!("generator endpoint must be loopback"));
    }

    if args.first_seq == 0 || args.copies == 0 {
        return Err(anyhow!("--first-seq and --copies must be positive"));
    }
    // `bench.seq` is a signed integer on the wire.
    let end = args
        .first_seq
        .checked_add(args.records)
        .filter(|end| *end <= i64::MAX as u64)
        .ok_or_else(|| anyhow!("--first-seq plus --records is too large"))?;
    if !timestamps_fit(args.seed, &args.signal, end - 1) {
        return Err(anyhow!("--first-seq plus --records overflows a timestamp"));
    }

    let mut jobs: std::collections::VecDeque<Job> = std::collections::VecDeque::new();
    let mut seq = args.first_seq;
    while seq < end {
        let first = seq;
        let last = (seq + args.batch as u64 - 1).min(end - 1);
        let wire = match args.signal.as_str() {
            "logs" => wire::encode_logs_request(
                (first..=last)
                    .map(|s| log_record(args.corpus, args.seed, &args.tenant, s, &args.run))
                    .collect(),
            ),
            _ => wire::encode_traces_request(
                (first..=last)
                    .map(|s| span(args.corpus, args.seed, &args.tenant, s, &args.run))
                    .collect(),
            ),
        };
        let gzipped = if args.gzip {
            let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
            encoder.write_all(&wire)?;
            Some(encoder.finish()?)
        } else {
            None
        };
        let job = Job {
            copy: None,
            first_seq: first,
            last_seq: last,
            wire,
            gzipped,
        };
        if args.copies == 1 {
            jobs.push_back(job);
        } else {
            jobs.extend((1..=args.copies).map(|copy| Job {
                copy: Some(copy),
                ..job.clone()
            }));
        }
        seq = last + 1;
    }

    let requests = jobs.len();
    let wire_bytes: usize = jobs.iter().map(|job| job.wire.len()).sum();

    let file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&args.ledger)
        .await
        .with_context(|| format!("opening ledger {}", args.ledger.display()))?;
    let ledger = Arc::new(Mutex::new(file));

    let jobs = Arc::new(tokio::sync::Mutex::new(jobs));
    let period = Duration::from_secs_f64(match args.rate {
        Some(r) if r > 0.0 => args.batch as f64 / r,
        _ => 0.0,
    });
    let schedule = Schedule {
        period,
        epoch_at_start: now_ns(),
        start: Instant::now(),
    };
    let mut handles = Vec::new();
    for i in 0..args.concurrency {
        let args = args.clone();
        let ledger = ledger.clone();
        let jobs = jobs.clone();
        handles.push(tokio::spawn(async move {
            worker(&args, addr, &ledger, jobs, i, schedule).await
        }));
    }
    // Bound the whole send: a hung Collector must not hang the rig.
    const GEN_TIMEOUT: Duration = Duration::from_secs(300);
    tokio::time::timeout(GEN_TIMEOUT, async {
        for handle in handles {
            handle.await??;
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    if args.summary {
        println!(
            "{}",
            json!({"requests": requests, "wire_bytes": wire_bytes})
        );
    }
    Ok(())
}
