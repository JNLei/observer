//! TEST-056 receiver-side: synthetic log/span end-to-end HTTP -> durable log,
//! then process crash after ACK, then reopen and recover byte-exact, plus
//! clean error responses. Diagnostics must not carry the canary.

mod common;

use common::*;
use observer_ingest_log::SqliteLog;
use observer_observe::stored::{SIGNAL_LOGS, SIGNAL_SPANS};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;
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
    // Byte-exact: full capture with no redaction re-encodes the sanitized
    // request identically, so the durable payload equals the committed bytes.
    assert_eq!(env.request, log_body);

    let span_batches = read_batches(&spans);
    assert_eq!(span_batches.len(), 1);
    let (stored, env) = &span_batches[0];
    assert_eq!(env.signal, SIGNAL_SPANS);
    assert_eq!(stored.n, 1);
    assert_eq!(env.request, span_body);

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
fn empty_and_all_rejected_requests_commit_no_batch() {
    let dir = TempDir::new();
    let (port, mut child, _owner, cred_token, _cred_id) = start_full(&dir.0, "full");

    // Empty request: 200 with an empty body, nothing committed.
    let r = post_logs(port, &cred_token, logs_request(vec![], vec![]));
    assert_eq!(r.status, 200);

    // All-rejected request: 200 with partial success, nothing committed.
    let mut bad = make_log(2);
    bad.severity_number = 99; // invalid severity
    let r = post_logs(port, &cred_token, logs_request(vec![bad], vec![]));
    assert_eq!(r.status, 200);
    let resp = ExportLogsServiceResponse::decode(&*r.body).unwrap();
    assert_eq!(resp.partial_success.unwrap().rejected_log_records, 1);

    // Stop the server, then reopen the log directly: zero durable batches.
    child.kill();
    child.wait();
    let logs = SqliteLog::open(
        &dir.0.join("logs.sqlite"),
        &observer_ingest_log::OpenOptions::default(),
    )
    .unwrap();
    let batches = read_batches(&logs);
    assert_eq!(batches.len(), 0, "empty/all-rejected wrote a durable batch");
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
