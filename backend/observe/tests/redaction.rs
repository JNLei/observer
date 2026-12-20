//! Redaction evidence: nested canaries never reach the database, WAL or a
//! diagnostic, and metadata-only capture withholds content. I5 / TEST-024,
//! TEST-030 privacy, and the A3 nested-redaction gap.

mod common;

use common::*;
use observer_observe::authority::Capture;
use observer_observe::stored::{CaptureStatus, SIGNAL_LOGS, SIGNAL_SPANS};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use prost::Message;

fn file_contains(path: &std::path::Path, needle: &str) -> bool {
    match std::fs::read(path) {
        Ok(bytes) => bytes.windows(needle.len()).any(|w| w == needle.as_bytes()),
        Err(_) => false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_canary_never_reaches_db_or_wal_under_full_capture() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    // Log: canary nested in a record attribute (array -> kvlist) plus a
    // resource-level canary.
    let mut rec = make_log(1);
    rec.attributes.push(nested_canary());
    let body = logs_request(vec![rec], vec![kv("service.name", any_string(CANARY))]);
    assert_eq!(post_logs(port, &p.token, body).status, 200);

    // Span: canary in an event attribute and in the status message.
    let mut span = make_span(1);
    span.events[0]
        .attributes
        .push(kv("exception.message", any_string(CANARY)));
    span.status.as_mut().unwrap().message = format!("failed {CANARY}");
    assert_eq!(
        post_spans(port, &p.token, traces_request(vec![span], vec![])).status,
        200
    );

    // Nothing in any stored payload.
    for (_, env) in read_batches(app.logs().as_ref()) {
        assert!(!env
            .request
            .windows(CANARY.len())
            .any(|w| w == CANARY.as_bytes()));
        assert_eq!(env.signal, SIGNAL_LOGS);
    }
    for (_, env) in read_batches(app.spans().as_ref()) {
        assert!(!env
            .request
            .windows(CANARY.len())
            .any(|w| w == CANARY.as_bytes()));
        assert_eq!(env.signal, SIGNAL_SPANS);
    }
    // Raw database and WAL bytes must not contain the canary either.
    for name in [
        "logs.sqlite",
        "logs.sqlite-wal",
        "spans.sqlite",
        "spans.sqlite-wal",
    ] {
        assert!(
            !file_contains(&dir.0.join(name), CANARY),
            "canary leaked into {name}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_capture_records_redaction_status() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let mut rec = make_log(1);
    rec.attributes.push(nested_canary());
    assert_eq!(
        post_logs(port, &p.token, logs_request(vec![rec], vec![])).status,
        200
    );

    let batches = read_batches(app.logs().as_ref());
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].1.capture, vec![CaptureStatus::Redacted]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_only_withholds_log_content() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::MetadataOnly);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let mut rec = make_log(1);
    rec.body = Some(any_string("secret body"));
    rec.attributes = vec![kv("user.id", any_string("u-123"))];
    assert_eq!(
        post_logs(
            port,
            &p.token,
            logs_request(vec![rec], vec![kv("service.name", any_string("svc"))]),
        )
        .status,
        200
    );

    let batches = read_batches(app.logs().as_ref());
    let (_, env) = &batches[0];
    assert_eq!(env.capture, vec![CaptureStatus::Withheld]);
    let req = ExportLogsServiceRequest::decode(&*env.request).unwrap();
    let rl = &req.resource_logs[0];
    assert!(rl.resource.is_none());
    assert_eq!(rl.schema_url, "");
    let sl = &rl.scope_logs[0];
    assert!(sl.scope.is_none());
    let rec = &sl.log_records[0];
    assert!(rec.body.is_none());
    assert!(rec.attributes.is_empty());
    // Metadata is preserved.
    assert_eq!(rec.severity_number, 9);
    assert_eq!(rec.flags, 0x0001_00ff);
    assert_eq!(rec.trace_id.len(), 16);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_only_withholds_span_content() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::MetadataOnly);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    assert_eq!(
        post_spans(port, &p.token, traces_request(vec![make_span(1)], vec![])).status,
        200
    );

    let batches = read_batches(app.spans().as_ref());
    let (_, env) = &batches[0];
    assert_eq!(env.capture, vec![CaptureStatus::Withheld]);
    let req = ExportTraceServiceRequest::decode(&*env.request).unwrap();
    let rs = &req.resource_spans[0];
    assert!(rs.resource.is_none());
    let span = &rs.scope_spans[0].spans[0];
    assert_eq!(span.name, "");
    assert!(span.attributes.is_empty());
    assert_eq!(span.status.as_ref().unwrap().message, "");
    assert!(span.events[0].attributes.is_empty());
    assert_eq!(span.events[0].name, "");
    // Structural metadata preserved.
    assert_eq!(span.kind, 1);
    assert_eq!(span.trace_id.len(), 16);
}
