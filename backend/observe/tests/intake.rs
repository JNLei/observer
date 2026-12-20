//! TEST-030 (response meanings, unauthorized never stored) and TEST-043
//! (tenant from authority, not client attributes) intake-side cases.

mod common;

use common::*;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;
use prost::Message;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unauthenticated_and_wrong_token_are_401_and_store_nothing() {
    let dir = TempDir::new();
    let _p = provision(&dir.0, observer_observe::authority::Capture::Full);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let body = logs_request(vec![make_log(1)], vec![]);
    // No Authorization header.
    let r = request(
        port,
        "POST",
        "/v1/logs",
        &body,
        &[("content-type", "application/x-protobuf".into())],
    );
    assert_eq!(r.status, 401);
    // Wrong token.
    let r = post_logs(port, &"0".repeat(64), body.clone());
    assert_eq!(r.status, 401);
    // Revoked-token shape but unknown: nothing committed.
    assert_eq!(read_batches(app.logs().as_ref()).len(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tenant_comes_from_authority_not_client_attributes() {
    let dir = TempDir::new();
    let p = provision(&dir.0, observer_observe::authority::Capture::Full);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    // Client claims observer.tenant = "other-tenant" and bench.tenant; the
    // authority must ignore them and attribute the batch to the credential's
    // own tenant (numeric id 1, first tenant in a fresh authority).
    let mut rec = make_log(1);
    rec.attributes = vec![
        kv("observer.tenant", any_string("other-tenant")),
        kv("bench.tenant", any_string("someone-else")),
    ];
    let r = post_logs(port, &p.token, logs_request(vec![rec], vec![]));
    assert_eq!(r.status, 200);

    let batches = read_batches(app.logs().as_ref());
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].0.tenant, 1);
    assert_eq!(batches[0].0.credential, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_success_reports_rejected_count() {
    let dir = TempDir::new();
    let p = provision(&dir.0, observer_observe::authority::Capture::Full);
    let (port, _app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let mut bad = make_log(2);
    bad.severity_number = 100; // invalid severity
    let body = logs_request(vec![make_log(1), bad], vec![]);
    let r = post_logs(port, &p.token, body);
    assert_eq!(r.status, 200);
    let resp = ExportLogsServiceResponse::decode(&*r.body).unwrap();
    let partial = resp.partial_success.unwrap();
    assert_eq!(partial.rejected_log_records, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_success_has_no_partial_success_block() {
    let dir = TempDir::new();
    let p = provision(&dir.0, observer_observe::authority::Capture::Full);
    let (port, _app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let r = post_logs(port, &p.token, logs_request(vec![make_log(1)], vec![]));
    assert_eq!(r.status, 200);
    let resp = ExportLogsServiceResponse::decode(&*r.body).unwrap();
    assert!(resp.partial_success.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_request_is_400_and_stores_nothing() {
    let dir = TempDir::new();
    let p = provision(&dir.0, observer_observe::authority::Capture::Full);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let r = post_logs(port, &p.token, vec![0xff, 0xff, 0x00, 0x01]);
    assert_eq!(r.status, 400);
    assert_eq!(read_batches(app.logs().as_ref()).len(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unsupported_media_is_415() {
    let dir = TempDir::new();
    let p = provision(&dir.0, observer_observe::authority::Capture::Full);
    let (port, _app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let r = request(
        port,
        "POST",
        "/v1/logs",
        &logs_request(vec![make_log(1)], vec![]),
        &[
            ("content-type", "text/plain".into()),
            ("authorization", bearer(&p.token)),
        ],
    );
    assert_eq!(r.status, 415);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spans_ingest_and_report_partial_success() {
    let dir = TempDir::new();
    let p = provision(&dir.0, observer_observe::authority::Capture::Full);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let mut bad = make_span(2);
    bad.span_id = vec![]; // invalid: span_id must be 8 non-zero bytes
    let body = traces_request(vec![make_span(1), bad], vec![]);
    let r = post_spans(port, &p.token, body);
    assert_eq!(r.status, 200);
    let resp =
        opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceResponse::decode(
            &*r.body,
        )
        .unwrap();
    assert_eq!(resp.partial_success.unwrap().rejected_spans, 1);
    assert_eq!(read_batches(app.spans().as_ref()).len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_logs_ingest_via_otlp_json_path() {
    let dir = TempDir::new();
    let p = provision(&dir.0, observer_observe::authority::Capture::Full);
    let (port, app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let body = r#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[
        {"timeUnixNano":"1700000000000000000","severityNumber":9,"severityText":"INFO",
         "body":{"stringValue":"json body"}}
    ]}]}]}"#;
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
    let req = opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest::decode(
        &*batches[0].1.request,
    )
    .unwrap();
    let rec = &req.resource_logs[0].scope_logs[0].log_records[0];
    assert_eq!(rec.severity_number, 9);
    assert_eq!(
        rec.body.as_ref().unwrap().value,
        any_string("json body").value
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_signal_credential_is_denied() {
    // A credential with only log permission cannot ingest spans (default-deny).
    let dir = TempDir::new();
    let auth = observer_observe::authority::Authority::open(&dir.0, true).unwrap();
    auth.provision(&dir.0, false).unwrap();
    let ticket = std::fs::read_to_string(dir.0.join("bootstrap.token")).unwrap();
    let owner = auth
        .bootstrap(&observer_observe::authority::Key::from_token(ticket.trim()).unwrap())
        .unwrap();
    let owner_key = observer_observe::authority::Key::from_token(&owner.token).unwrap();
    auth.create_tenant(
        &owner_key,
        observer_observe::authority::TenantConfig {
            tenant: "alpha".into(),
            capture: observer_observe::authority::Capture::Full,
        },
    )
    .unwrap();
    let cred = auth
        .issue(
            &owner_key,
            "alpha",
            observer_observe::authority::CredentialConfig {
                service: "logs-only".into(),
                permissions: vec![observer_observe::authority::Action::IngestLogs],
            },
        )
        .unwrap();
    let (port, _app) = spawn(&dir.0, observer_observe::Config::default()).await;

    let r = post_logs(port, &cred.token, logs_request(vec![make_log(1)], vec![]));
    assert_eq!(r.status, 200);
    let r = post_spans(
        port,
        &cred.token,
        traces_request(vec![make_span(1)], vec![]),
    );
    assert_eq!(r.status, 403);
}
