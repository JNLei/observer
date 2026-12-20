//! Bounded OTLP wire decoding shared by the log and span paths.
//!
//! Compressed bytes, decompressed bytes, record count, structural field count
//! and nesting depth are all bounded *before* the generated OTLP types
//! allocate the decoded structures, so a gzip bomb, a huge field count or a
//! deep nest fails closed instead of exhausting memory. Limits are configurable
//! (plan §3); defaults are the plan §4 starting proposals.

use crate::{Error, Result};
use flate2::read::MultiGzDecoder;
use opentelemetry_proto::tonic::collector::{
    logs::v1::ExportLogsServiceRequest, trace::v1::ExportTraceServiceRequest,
};
use prost::{
    encoding::{decode_key, decode_varint, skip_field, DecodeContext, WireType},
    Message,
};
use std::io::Read;

/// Decode bounds. Every field is checked before allocation.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Maximum compressed (wire) body bytes.
    pub compressed_bytes: usize,
    /// Maximum decompressed payload bytes.
    pub decompressed_bytes: usize,
    /// Maximum number of records (logs) or spans across the request.
    pub max_records: usize,
    /// Maximum number of structural protobuf fields walked.
    pub max_fields: usize,
    /// Maximum protobuf nesting depth.
    pub max_depth: u8,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            compressed_bytes: 4 * 1024 * 1024,
            decompressed_bytes: 16 * 1024 * 1024,
            max_records: 256,
            max_fields: 4096,
            max_depth: 32,
        }
    }
}

/// Structural node names for the bounded preflight walk (logs and traces).
#[derive(Clone, Copy)]
enum Node {
    Logs,
    Traces,
    ResourceSpans,
    ScopeSpans,
    Span,
    Event,
    Link,
    Status,
    ResourceLogs,
    ScopeLogs,
    Resource,
    Scope,
    Record,
    Pair,
    Any,
    Array,
    Pairs,
    Entity,
}

impl Node {
    fn child(self, tag: u32) -> Option<Self> {
        use Node::*;
        Some(match (self, tag) {
            (Logs, 1) => ResourceLogs,
            (ResourceLogs, 1) => Resource,
            (ResourceLogs, 2) => ScopeLogs,
            (ScopeLogs, 1) => Scope,
            (ScopeLogs, 2) => Record,
            (Record, 5) | (Pair, 2) | (Array, 1) => Any,
            (Resource, 1) | (Scope, 3) | (Record, 6) | (Pairs, 1) => Pair,
            (Traces, 1) => ResourceSpans,
            (ResourceSpans, 1) => Resource,
            (ResourceSpans, 2) => ScopeSpans,
            (ScopeSpans, 1) => Scope,
            (ScopeSpans, 2) => Span,
            (Span, 9) | (Event, 3) | (Link, 4) => Pair,
            (Span, 11) => Event,
            (Span, 13) => Link,
            (Span, 15) => Status,
            (Resource, 3) => Entity,
            (Any, 5) => Array,
            (Any, 6) => Pairs,
            _ => return None,
        })
    }
}

/// Walk the wire once, without allocating the message, enforcing depth, field
/// and record bounds. This is the preflight that runs before `M::decode`.
fn protobuf_budget(
    mut data: &[u8],
    node: Node,
    depth: u8,
    fields: &mut usize,
    records: &mut usize,
    limits: &Limits,
) -> Result<()> {
    if depth > limits.max_depth {
        return Err(Error::TooLarge);
    }
    while !data.is_empty() {
        *fields += 1;
        if *fields > limits.max_fields {
            return Err(Error::TooLarge);
        }
        let (tag, wire) = decode_key(&mut data).map_err(|_| Error::Invalid)?;
        if let (Some(child), WireType::LengthDelimited) = (node.child(tag), wire) {
            let len = decode_varint(&mut data).map_err(|_| Error::Invalid)?;
            if len > data.len() as u64 {
                return Err(Error::Invalid);
            }
            if matches!(child, Node::Record | Node::Span) {
                *records += 1;
                if *records > limits.max_records {
                    return Err(Error::TooLarge);
                }
            }
            let (nested, rest) = data.split_at(len as usize);
            protobuf_budget(nested, child, depth + 1, fields, records, limits)?;
            data = rest;
        } else {
            skip_field(wire, tag, &mut data, DecodeContext::default())
                .map_err(|_| Error::Invalid)?;
        }
    }
    Ok(())
}

fn decode<M: Message + Default>(
    wire: &[u8],
    gzip: bool,
    json: bool,
    node: Node,
    descriptor: &str,
    limits: &Limits,
) -> Result<M> {
    let mut inflated = Vec::new();
    let raw = if gzip {
        MultiGzDecoder::new(wire)
            .take(limits.decompressed_bytes as u64 + 1)
            .read_to_end(&mut inflated)
            .map_err(|_| Error::Invalid)?;
        inflated.as_slice()
    } else {
        wire
    };
    if raw.len() > limits.decompressed_bytes {
        return Err(Error::TooLarge);
    }
    if json {
        crate::otlp_json::decode(raw, descriptor, limits)
    } else {
        protobuf_budget(raw, node, 0, &mut 0, &mut 0, limits)?;
        M::decode(raw).map_err(|_| Error::Invalid)
    }
}

pub fn logs(
    wire: &[u8],
    gzip: bool,
    json: bool,
    limits: &Limits,
) -> Result<ExportLogsServiceRequest> {
    decode(
        wire,
        gzip,
        json,
        Node::Logs,
        crate::otlp_json::LOGS_REQUEST,
        limits,
    )
}

pub fn traces(
    wire: &[u8],
    gzip: bool,
    json: bool,
    limits: &Limits,
) -> Result<ExportTraceServiceRequest> {
    decode(
        wire,
        gzip,
        json,
        Node::Traces,
        crate::otlp_json::TRACES_REQUEST,
        limits,
    )
}

/// Decode a single stored `ResourceSpans` unit back to its typed form
/// (used by readback verification, ported from the v0.3 trace store).
pub fn stored_unit(
    data: &[u8],
    limits: &Limits,
) -> Result<opentelemetry_proto::tonic::trace::v1::ResourceSpans> {
    protobuf_budget(data, Node::ResourceSpans, 0, &mut 0, &mut 0, limits)?;
    Message::decode(data).map_err(|_| Error::Invalid)
}
