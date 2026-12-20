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

/// One decoded log record plus its own request context. Carrying resource,
/// scope and both schema URLs per record means a merged request cannot leak one
/// group's context onto another group's records, and a later group's corruption
/// stays attached to its own records instead of being silently dropped.
pub struct LogEntry {
    pub resource: Vec<KeyValue>,
    pub scope: ScopeInfo,
    pub schema_url: String,
    pub scope_schema_url: String,
    pub record: LogRecord,
}

pub struct TraceEntry {
    pub resource: Vec<KeyValue>,
    pub scope: ScopeInfo,
    pub schema_url: String,
    pub scope_schema_url: String,
    pub span: Span,
}

pub struct LogsBatch {
    pub entries: Vec<LogEntry>,
}

pub struct TracesBatch {
    pub entries: Vec<TraceEntry>,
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
    let mut entries = Vec::new();
    for group in request.resource_logs {
        let schema_url = group.schema_url;
        let resource = group.resource.map(|r| r.attributes).unwrap_or_default();
        for scope_logs in group.scope_logs {
            let scope_schema_url = scope_logs.schema_url;
            let scope = match scope_logs.scope {
                Some(s) => scope_info(s.name, s.version, s.attributes),
                None => ScopeInfo::default(),
            };
            for record in scope_logs.log_records {
                entries.push(LogEntry {
                    resource: resource.clone(),
                    scope: scope.clone(),
                    schema_url: schema_url.clone(),
                    scope_schema_url: scope_schema_url.clone(),
                    record,
                });
            }
        }
    }
    Ok(LogsBatch { entries })
}

/// Decode a traces request body into its spans and request context, in order.
pub fn decode_traces_request(bytes: &[u8]) -> Result<TracesBatch, u16> {
    let request = ExportTraceServiceRequest::decode(bytes).map_err(|_| 400u16)?;
    let mut entries = Vec::new();
    for group in request.resource_spans {
        let schema_url = group.schema_url;
        let resource = group.resource.map(|r| r.attributes).unwrap_or_default();
        for scope_spans in group.scope_spans {
            let scope_schema_url = scope_spans.schema_url;
            let scope = match scope_spans.scope {
                Some(s) => scope_info(s.name, s.version, s.attributes),
                None => ScopeInfo::default(),
            };
            for span in scope_spans.spans {
                entries.push(TraceEntry {
                    resource: resource.clone(),
                    scope: scope.clone(),
                    schema_url: schema_url.clone(),
                    scope_schema_url: scope_schema_url.clone(),
                    span,
                });
            }
        }
    }
    Ok(TracesBatch { entries })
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
