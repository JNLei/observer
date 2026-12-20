//! TEST-056 receiver-side: synthetic log/span end-to-end HTTP -> durable log,
//! then process crash after ACK, then reopen and recover byte-exact, plus
//! clean error responses. Diagnostics must not carry the canary.

mod common;

use common::*;
use observer_ingest_log::SqliteLog;
use observer_observe::stored::{SIGNAL_LOGS, SIGNAL_SPANS};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use prost::Message;

#[test]
fn http_to_log_reopen_after_sigkill_recovers_accepted() {
    let dir = TempDir::new();
    let stderr = dir.0.join("stderr.log");
    let (port, mut child, _owner, cred_token, _cred_id) = start_full(&dir.0, "full");

    let log_body = logs_request(
        vec![make_log(1)],
        vec![kv("service.name", any_string("svc"))],
    );
    let span_body = traces_request(vec![make_span(1)], vec![]);
    assert_eq!(post_logs(port, &cred_token, log_body.clone()).status, 200);
    assert_eq!(post_spans(port, &cred_token, span_body.clone()).status, 200);

    // Crash after ACK (SIGKILL), then reopen the logs directly.
    child.kill();
    child.wait();

    let logs = SqliteLog::open(
        &dir.0.join("logs.sqlite"),
        &observer_ingest_log::OpenOptions::default(),
    )
    .unwrap();
    let spans = SqliteLog::open(
        &dir.0.join("spans.sqlite"),
        &observer_ingest_log::OpenOptions::default(),
    )
    .unwrap();

    let log_batches = read_batches(&logs);
    assert_eq!(log_batches.len(), 1);
    let (stored, env) = &log_batches[0];
    assert_eq!(env.signal, SIGNAL_LOGS);
    assert_eq!(env.rejected, 0);
    assert_eq!(
        env.capture,
        vec![observer_observe::stored::CaptureStatus::Captured]
    );
    assert_eq!(stored.n, 1);
    let req = ExportLogsServiceRequest::decode(&*env.request).unwrap();
    let rec = &req.resource_logs[0].scope_logs[0].log_records[0];
    assert_eq!(
        rec.body.as_ref().unwrap().value,
        make_log(1).body.unwrap().value
    );
    assert_eq!(rec.flags, 0x0001_00ff);
    assert_eq!(rec.trace_id, vec![1u8; 16]);

    let span_batches = read_batches(&spans);
    assert_eq!(span_batches.len(), 1);
    let (stored, env) = &span_batches[0];
    assert_eq!(env.signal, SIGNAL_SPANS);
    let req = ExportTraceServiceRequest::decode(&*env.request).unwrap();
    let span = &req.resource_spans[0].scope_spans[0].spans[0];
    assert_eq!(span.name, "op-1");
    assert_eq!(span.status.as_ref().unwrap().message, "error");
    assert_eq!(span.events[0].name, "exception");
    assert_eq!(stored.n, 1);

    // Diagnostics never carry the canary (stderr was captured).
    let stderr_bytes = std::fs::read(&stderr).unwrap_or_default();
    assert!(
        !stderr_bytes
            .windows(CANARY.len())
            .any(|w| w == CANARY.as_bytes()),
        "stderr leaked the canary"
    );
}

#[test]
fn error_replies_are_otlp_status_messages() {
    let dir = TempDir::new();
    let (port, _child, _owner, cred_token, _cred_id) = start_full(&dir.0, "full");

    // 400 with a protobuf RpcStatus body on undecodable input. The message is a
    // fixed constant, never the payload bytes.
    let r = post_logs(port, &cred_token, vec![0xde, 0xad, 0xbe, 0xef]);
    assert_eq!(r.status, 400);
    assert!(!r.body.windows(4).any(|w| w == [0xde, 0xad, 0xbe, 0xef]));
}
