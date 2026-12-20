//! Redaction evidence: nested canaries never reach the database, WAL or a
//! diagnostic, and metadata-only capture withholds content. I5 / TEST-024,
//! TEST-030 privacy, and the A3 nested-redaction gap.

mod common;

use common::*;
use observer_observe::authority::Capture;
use observer_observe::stored::{CaptureStatus, SIGNAL_LOGS, SIGNAL_SPANS};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, EntityRef};
use opentelemetry_proto::tonic::logs::v1::{ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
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
async fn every_log_string_field_is_redacted_under_full_capture() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let mut rec = make_log(1);
    rec.severity_text = format!("sev {CANARY}");
    rec.event_name = format!("evt {CANARY}");
    rec.body = Some(any_string(&format!("body {CANARY}")));
    rec.attributes = vec![
        kv("plain", any_string(&format!("attr {CANARY}"))),
        nested_canary(),
    ];
    let scope = scope(&format!("scope {CANARY}"), &format!("ver {CANARY}"));
    let body = logs_request_ex(
        vec![rec],
        vec![kv("service.name", any_string(&format!("res {CANARY}")))],
        &format!("https://{CANARY}.example/res"),
        scope,
        &format!("https://{CANARY}.example/scope"),
    );
    assert_eq!(post_logs(port, &p.token, body).status, 200);

    let batches = read_batches(app.logs().as_ref());
    assert_eq!(batches.len(), 1);
    let (_, env) = &batches[0];
    // No canary survives in any byte of the durable payload.
    assert!(!env
        .request
        .windows(CANARY.len())
        .any(|w| w == CANARY.as_bytes()));
    assert_eq!(env.capture, vec![CaptureStatus::Redacted]);

    let req = ExportLogsServiceRequest::decode(&*env.request).unwrap();
    let rl = &req.resource_logs[0];
    assert_eq!(rl.schema_url, "[REDACTED]");
    assert_eq!(
        any_string_of(
            rl.resource.as_ref().unwrap().attributes[0]
                .value
                .as_ref()
                .unwrap()
        ),
        "[REDACTED]"
    );
    let sl = &rl.scope_logs[0];
    assert_eq!(sl.schema_url, "[REDACTED]");
    assert_eq!(sl.scope.as_ref().unwrap().name, "[REDACTED]");
    assert_eq!(sl.scope.as_ref().unwrap().version, "[REDACTED]");
    let rec = &sl.log_records[0];
    assert_eq!(rec.severity_text, "[REDACTED]");
    assert_eq!(rec.event_name, "[REDACTED]");
    assert_eq!(any_string_of(rec.body.as_ref().unwrap()), "[REDACTED]");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_span_string_field_is_redacted_under_full_capture() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let mut span = make_span(1);
    span.name = format!("name {CANARY}");
    span.trace_state = format!("ts {CANARY}");
    span.status.as_mut().unwrap().message = format!("status {CANARY}");
    span.events[0].name = format!("evt {CANARY}");
    span.events[0].attributes = vec![kv(
        "exception.message",
        any_string(&format!("exc {CANARY}")),
    )];
    span.links = vec![opentelemetry_proto::tonic::trace::v1::span::Link {
        trace_id: vec![5u8; 16],
        span_id: vec![6u8; 8],
        trace_state: format!("link {CANARY}"),
        attributes: vec![kv("l", any_string(&format!("lattr {CANARY}")))],
        ..Default::default()
    }];
    let scope = scope(&format!("scope {CANARY}"), &format!("ver {CANARY}"));
    let body = traces_request_ex(
        vec![span],
        vec![],
        &format!("https://{CANARY}.example/res"),
        scope,
        &format!("https://{CANARY}.example/scope"),
    );
    assert_eq!(post_spans(port, &p.token, body).status, 200);

    let batches = read_batches(app.spans().as_ref());
    assert_eq!(batches.len(), 1);
    let (_, env) = &batches[0];
    assert!(!env
        .request
        .windows(CANARY.len())
        .any(|w| w == CANARY.as_bytes()));
    assert_eq!(env.capture, vec![CaptureStatus::Redacted]);

    let req = ExportTraceServiceRequest::decode(&*env.request).unwrap();
    let rs = &req.resource_spans[0];
    assert_eq!(rs.schema_url, "[REDACTED]");
    let ss = &rs.scope_spans[0];
    assert_eq!(ss.schema_url, "[REDACTED]");
    assert_eq!(ss.scope.as_ref().unwrap().name, "[REDACTED]");
    assert_eq!(ss.scope.as_ref().unwrap().version, "[REDACTED]");
    let span = &ss.spans[0];
    assert_eq!(span.name, "[REDACTED]");
    assert_eq!(span.trace_state, "[REDACTED]");
    assert_eq!(span.status.as_ref().unwrap().message, "[REDACTED]");
    assert_eq!(span.events[0].name, "[REDACTED]");
    assert_eq!(span.links[0].trace_state, "[REDACTED]");
    assert_eq!(
        any_string_of(span.links[0].attributes[0].value.as_ref().unwrap()),
        "[REDACTED]"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_only_redacts_severity_and_clears_event_name() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::MetadataOnly);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let mut rec = make_log(1);
    rec.severity_text = format!("sev {CANARY}");
    rec.event_name = format!("evt {CANARY}");
    assert_eq!(
        post_logs(port, &p.token, logs_request(vec![rec], vec![])).status,
        200
    );

    let batches = read_batches(app.logs().as_ref());
    let (_, env) = &batches[0];
    assert!(!env
        .request
        .windows(CANARY.len())
        .any(|w| w == CANARY.as_bytes()));
    assert_eq!(env.capture, vec![CaptureStatus::Withheld]);
    let req = ExportLogsServiceRequest::decode(&*env.request).unwrap();
    let rec = &req.resource_logs[0].scope_logs[0].log_records[0];
    // Severity text is kept but redacted; event name is cleared.
    assert_eq!(rec.severity_text, "[REDACTED]");
    assert_eq!(rec.event_name, "");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_encoding_canary_is_redacted() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let body = format!(
        r#"{{"resourceLogs":[{{"scopeLogs":[{{"logRecords":[
            {{"timeUnixNano":"1700000000000000000","severityNumber":9,"severityText":"INFO",
              "body":{{"stringValue":"{CANARY}"}}}}
        ]}}]}}]}}"#
    );
    let r = request(
        port,
        "POST",
        "/v1/logs",
        body.as_bytes(),
        &[
            ("content-type", "application/json".into()),
            ("authorization", bearer(&p.token)),
        ],
    );
    assert_eq!(r.status, 200);

    let batches = read_batches(app.logs().as_ref());
    assert_eq!(batches.len(), 1);
    let (_, env) = &batches[0];
    assert!(!env
        .request
        .windows(CANARY.len())
        .any(|w| w == CANARY.as_bytes()));
    assert_eq!(env.capture, vec![CaptureStatus::Redacted]);
}

fn logs_request_with_resource(
    rec: opentelemetry_proto::tonic::logs::v1::LogRecord,
    res: Resource,
) -> Vec<u8> {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(res),
            scope_logs: vec![ScopeLogs {
                scope: Some(scope("p1-fixture", "0.1.0")),
                log_records: vec![rec],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
    .encode_to_vec()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_capture_redacts_entity_refs_and_preserves_bytes_value() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let mut rec = make_log(1);
    rec.body = Some(AnyValue {
        value: Some(any_value::Value::BytesValue(vec![0xde, 0xad, 0xbe, 0xef])),
    });
    let res = Resource {
        attributes: vec![],
        entity_refs: vec![EntityRef {
            schema_url: format!("https://{CANARY}.example/s"),
            r#type: format!("service.{CANARY}"),
            id_keys: vec![format!("id.{CANARY}")],
            description_keys: vec![format!("desc.{CANARY}")],
        }],
        ..Default::default()
    };
    assert_eq!(
        post_logs(port, &p.token, logs_request_with_resource(rec, res)).status,
        200
    );

    let (_, env) = &read_batches(app.logs().as_ref())[0];
    // Entity-ref strings are redacted: no canary survives.
    assert!(!env
        .request
        .windows(CANARY.len())
        .any(|w| w == CANARY.as_bytes()));
    assert_eq!(env.capture, vec![CaptureStatus::Redacted]);

    let req = ExportLogsServiceRequest::decode(&*env.request).unwrap();
    let er = &req.resource_logs[0].resource.as_ref().unwrap().entity_refs[0];
    assert_eq!(er.schema_url, "[REDACTED]");
    assert_eq!(er.r#type, "[REDACTED]");
    assert_eq!(er.id_keys, vec!["[REDACTED]".to_string()]);
    assert_eq!(er.description_keys, vec!["[REDACTED]".to_string()]);

    // Authorized opaque bytes are preserved verbatim (not substring-scanned).
    let rec = &req.resource_logs[0].scope_logs[0].log_records[0];
    match rec.body.as_ref().unwrap().value.as_ref().unwrap() {
        any_value::Value::BytesValue(b) => assert_eq!(b, &vec![0xdeu8, 0xad, 0xbe, 0xef]),
        other => panic!("expected BytesValue, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_only_withholds_entity_refs_and_bytes_value() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::MetadataOnly);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let mut rec = make_log(1);
    rec.body = Some(AnyValue {
        value: Some(any_value::Value::BytesValue(vec![0xde, 0xad, 0xbe, 0xef])),
    });
    let res = Resource {
        attributes: vec![],
        entity_refs: vec![EntityRef {
            schema_url: format!("https://{CANARY}.example/s"),
            r#type: format!("service.{CANARY}"),
            id_keys: vec![format!("id.{CANARY}")],
            description_keys: vec![format!("desc.{CANARY}")],
        }],
        ..Default::default()
    };
    assert_eq!(
        post_logs(port, &p.token, logs_request_with_resource(rec, res)).status,
        200
    );

    let (_, env) = &read_batches(app.logs().as_ref())[0];
    assert!(!env
        .request
        .windows(CANARY.len())
        .any(|w| w == CANARY.as_bytes()));
    assert_eq!(env.capture, vec![CaptureStatus::Withheld]);

    let req = ExportLogsServiceRequest::decode(&*env.request).unwrap();
    let rl = &req.resource_logs[0];
    assert!(
        rl.resource.is_none(),
        "entity refs must be withheld with the resource"
    );
    let rec = &rl.scope_logs[0].log_records[0];
    assert!(rec.body.is_none(), "opaque bytes must be withheld");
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
