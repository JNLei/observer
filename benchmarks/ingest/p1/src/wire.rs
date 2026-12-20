//! OTLP/HTTP wire helpers shared by the generator and sink: build and decode
//! logs/traces requests and their responses. Both sides use the same encoder so
//! the sink decodes exactly what the generator emits (modulo the Collector).

use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{InstrumentationScope, KeyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;

const SERVICE_NAME: &str = "p1-bench";

fn scope() -> InstrumentationScope {
    InstrumentationScope {
        name: SERVICE_NAME.to_string(),
        version: "0.1.0".to_string(),
        ..Default::default()
    }
}

fn service_attribute() -> KeyValue {
    KeyValue {
        key: "service.name".to_string(),
        value: Some(opentelemetry_proto::tonic::common::v1::AnyValue {
            value: Some(
                opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(
                    SERVICE_NAME.to_string(),
                ),
            ),
        }),
        key_strindex: 0,
    }
}

pub fn encode_logs_request(records: Vec<LogRecord>) -> Vec<u8> {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![service_attribute()],
                ..Default::default()
            }),
            scope_logs: vec![ScopeLogs {
                scope: Some(scope()),
                log_records: records,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
    .encode_to_vec()
}

pub fn encode_traces_request(spans: Vec<Span>) -> Vec<u8> {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![service_attribute()],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(scope()),
                spans,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
    .encode_to_vec()
}

/// Decode a logs request body into its records, in order. Any decode failure is
/// mapped to the HTTP status the sink should return.
pub fn decode_logs_request(bytes: &[u8]) -> Result<Vec<LogRecord>, u16> {
    let request = ExportLogsServiceRequest::decode(bytes).map_err(|_| 400u16)?;
    let mut records = Vec::new();
    for group in request.resource_logs {
        for scope in group.scope_logs {
            records.extend(scope.log_records);
        }
    }
    Ok(records)
}

pub fn decode_traces_request(bytes: &[u8]) -> Result<Vec<Span>, u16> {
    let request = ExportTraceServiceRequest::decode(bytes).map_err(|_| 400u16)?;
    let mut spans = Vec::new();
    for group in request.resource_spans {
        for scope in group.scope_spans {
            spans.extend(scope.spans);
        }
    }
    Ok(spans)
}

/// Decode a logs response, returning the rejected-record count (`None` when the
/// response carries no partial-success block).
pub fn decode_logs_response(bytes: &[u8]) -> Result<Option<usize>, ()> {
    let response = ExportLogsServiceResponse::decode(bytes).map_err(|_| ())?;
    Ok(response
        .partial_success
        .map(|p| p.rejected_log_records.max(0) as usize))
}

pub fn decode_traces_response(bytes: &[u8]) -> Result<Option<usize>, ()> {
    let response = ExportTraceServiceResponse::decode(bytes).map_err(|_| ())?;
    Ok(response
        .partial_success
        .map(|p| p.rejected_spans.max(0) as usize))
}

pub fn encode_logs_response(rejected: usize) -> Vec<u8> {
    ExportLogsServiceResponse {
        partial_success: (rejected > 0).then(|| {
            opentelemetry_proto::tonic::collector::logs::v1::ExportLogsPartialSuccess {
                rejected_log_records: rejected as i64,
                error_message: "record failed sink fixture rule".to_string(),
            }
        }),
    }
    .encode_to_vec()
}

pub fn encode_traces_response(rejected: usize) -> Vec<u8> {
    ExportTraceServiceResponse {
        partial_success: (rejected > 0).then(|| {
            opentelemetry_proto::tonic::collector::trace::v1::ExportTracePartialSuccess {
                rejected_spans: rejected as i64,
                error_message: "span failed sink fixture rule".to_string(),
            }
        }),
    }
    .encode_to_vec()
}
