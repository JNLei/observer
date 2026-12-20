//! OTLP/HTTP wire helpers shared by the generator and sink: build and decode
//! logs/traces requests and their responses. Both sides use the same encoder so
//! the sink decodes exactly what the generator emits (modulo the Collector).

use crate::record::{self, ScopeInfo};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::trace::v1::Span;
use prost::Message;

/// A decoded logs request, preserving the resource, scope and schema URLs the
/// raw `LogRecord` list would otherwise discard.
pub struct LogsBatch {
    pub resource: Vec<KeyValue>,
    pub scope: ScopeInfo,
    pub schema_url: String,
    pub scope_schema_url: String,
    pub records: Vec<LogRecord>,
}

/// A decoded traces request, preserving resource, scope and schema URLs.
pub struct TracesBatch {
    pub resource: Vec<KeyValue>,
    pub scope: ScopeInfo,
    pub schema_url: String,
    pub scope_schema_url: String,
    pub records: Vec<Span>,
}

fn scope_info(name: String, version: String, attributes: Vec<KeyValue>) -> ScopeInfo {
    ScopeInfo {
        name,
        version,
        attributes,
    }
}

pub fn encode_logs_request(records: Vec<LogRecord>) -> Vec<u8> {
    ExportLogsServiceRequest {
        resource_logs: vec![opentelemetry_proto::tonic::logs::v1::ResourceLogs {
            resource: Some(opentelemetry_proto::tonic::resource::v1::Resource {
                attributes: record::resource_attributes(),
                ..Default::default()
            }),
            scope_logs: vec![opentelemetry_proto::tonic::logs::v1::ScopeLogs {
                scope: Some(
                    opentelemetry_proto::tonic::common::v1::InstrumentationScope {
                        name: record::SCOPE_NAME.to_string(),
                        version: record::SCOPE_VERSION.to_string(),
                        ..Default::default()
                    },
                ),
                log_records: records,
                schema_url: record::SCOPE_SCHEMA_URL.to_string(),
            }],
            schema_url: record::SCHEMA_URL.to_string(),
        }],
    }
    .encode_to_vec()
}

pub fn encode_traces_request(spans: Vec<Span>) -> Vec<u8> {
    ExportTraceServiceRequest {
        resource_spans: vec![opentelemetry_proto::tonic::trace::v1::ResourceSpans {
            resource: Some(opentelemetry_proto::tonic::resource::v1::Resource {
                attributes: record::resource_attributes(),
                ..Default::default()
            }),
            scope_spans: vec![opentelemetry_proto::tonic::trace::v1::ScopeSpans {
                scope: Some(
                    opentelemetry_proto::tonic::common::v1::InstrumentationScope {
                        name: record::SCOPE_NAME.to_string(),
                        version: record::SCOPE_VERSION.to_string(),
                        ..Default::default()
                    },
                ),
                spans,
                schema_url: record::SCOPE_SCHEMA_URL.to_string(),
            }],
            schema_url: record::SCHEMA_URL.to_string(),
        }],
    }
    .encode_to_vec()
}

/// Decode a logs request body into its records and request context, in order.
/// Any decode failure is mapped to the HTTP status the sink should return.
pub fn decode_logs_request(bytes: &[u8]) -> Result<LogsBatch, u16> {
    let request = ExportLogsServiceRequest::decode(bytes).map_err(|_| 400u16)?;
    let mut batch = LogsBatch {
        resource: Vec::new(),
        scope: ScopeInfo::default(),
        schema_url: String::new(),
        scope_schema_url: String::new(),
        records: Vec::new(),
    };
    for (i, group) in request.resource_logs.into_iter().enumerate() {
        if i == 0 {
            batch.schema_url = group.schema_url;
            batch.resource = group.resource.map(|r| r.attributes).unwrap_or_default();
        }
        for scope in group.scope_logs {
            if i == 0 {
                batch.scope_schema_url = scope.schema_url;
                if let Some(s) = scope.scope {
                    batch.scope = scope_info(s.name, s.version, s.attributes);
                }
            }
            batch.records.extend(scope.log_records);
        }
    }
    Ok(batch)
}

/// Decode a traces request body into its spans and request context, in order.
pub fn decode_traces_request(bytes: &[u8]) -> Result<TracesBatch, u16> {
    let request = ExportTraceServiceRequest::decode(bytes).map_err(|_| 400u16)?;
    let mut batch = TracesBatch {
        resource: Vec::new(),
        scope: ScopeInfo::default(),
        schema_url: String::new(),
        scope_schema_url: String::new(),
        records: Vec::new(),
    };
    for (i, group) in request.resource_spans.into_iter().enumerate() {
        if i == 0 {
            batch.schema_url = group.schema_url;
            batch.resource = group.resource.map(|r| r.attributes).unwrap_or_default();
        }
        for scope in group.scope_spans {
            if i == 0 {
                batch.scope_schema_url = scope.schema_url;
                if let Some(s) = scope.scope {
                    batch.scope = scope_info(s.name, s.version, s.attributes);
                }
            }
            batch.records.extend(scope.spans);
        }
    }
    Ok(batch)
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
