//! Canonical synthetic corpus shared by the generator, sink and reconciler.
//!
//! Every record is a pure function of `(seed, signal, seq, tenant, run)`, so
//! the reconciler can reconstruct the full typed record and compare it against
//! what the sink actually stored, instead of trusting a digest. The same module
//! is used to *encode* (generator), *decode and fingerprint* (sink) and
//! *reconstruct* (reconciler), so the three can never drift. `run` is a
//! per-trial label that varies between runs but is stable within a replay, so
//! it cannot be mistaken for the stable identities `(seed, signal, seq, tenant)`.

use opentelemetry_proto::tonic::common::v1::{any_value::Value as V, AnyValue, KeyValue};
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::trace::v1::span::{Event, Link};
use opentelemetry_proto::tonic::trace::v1::{Span, Status};
use serde_json::{json, Value as Json};

/// Attribute keys with a fixed meaning for the rig.
pub const SEQ_KEY: &str = "bench.seq";
pub const TENANT_KEY: &str = "bench.tenant";
pub const RUN_KEY: &str = "bench.run";
pub const SECRET_KEY: &str = "p1.secret";
pub const SECRET_PREFIX: &str = "p1-secret-";
/// Arm A3 stamps a stable record ID and a trusted tenant before the exporter.
pub const RECORD_ID_KEY: &str = "bench.record_id";
pub const TRUSTED_TENANT_KEY: &str = "observer.tenant";

/// Fixed resource-level canary secret (shared by every request), matching the
/// redaction `blocked_values` pattern. Used to prove redaction covers resource
/// attributes, not only record attributes.
pub const RESOURCE_CANARY: &str = "p1-secret-00cafec0de";

/// Secret placed two levels down (map, then array) by [`Corpus::nested_secret`].
/// It matches the same redaction patterns as every other synthetic secret and is
/// distinct from them, so it can be searched for on its own.
pub const NESTED_CANARY: &str = "p1-secret-00bedded0000";
pub const NESTED_KEY: &str = "p1.nested";

/// Fixed scope and schema identity exercised by the wire encoder so resource,
/// scope and schema-URL fidelity is checked, not silently dropped.
pub const SCOPE_NAME: &str = "p1-bench";
pub const SCOPE_VERSION: &str = "0.1.0";
pub const SCHEMA_URL: &str = "https://p1-bench/schema/0.1.0";
pub const SCOPE_SCHEMA_URL: &str = "";
pub const SERVICE_NAME: &str = "p1-bench";

/// Log body sizes exercised by the corpus, cycling with `seq`.
pub const BODY_SIZES: [usize; 4] = [32, 256, 1024, 8192];

/// Number of spans per parentage tree (1 root + 7 descendants).
pub const TREE_SIZE: u64 = 8;

/// Instrumentation scope decoded from a request.
///
/// `Default` is the *absent* scope (no `InstrumentationScope` on the wire):
/// empty name and version. The corpus's expected populated scope is
/// [`ScopeInfo::canonical`], so a request that omits its scope decodes to
/// something visibly different from what the reconciler expects — a missing
/// scope is never silently upgraded to the populated scope.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ScopeInfo {
    pub name: String,
    pub version: String,
    pub attributes: Vec<KeyValue>,
}

impl ScopeInfo {
    /// The corpus's expected populated scope identity (`SCOPE_NAME` /
    /// `SCOPE_VERSION`). The generator emits this and the reconciler
    /// reconstructs it. A request whose scope is absent decodes to
    /// [`ScopeInfo::default`] (empty) instead, so the two stay distinct.
    pub fn canonical() -> Self {
        ScopeInfo {
            name: SCOPE_NAME.to_string(),
            version: SCOPE_VERSION.to_string(),
            attributes: Vec::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Deterministic mixing. splitmix64 keeps every derived field stable and
// independent of hasher seeds or platform endianness.
// ---------------------------------------------------------------------------

fn splitmix64(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

pub fn mix(seed: u64, seq: u64, salt: u64) -> u64 {
    splitmix64(seed ^ seq.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ salt)
}

// ---------------------------------------------------------------------------
// Identities.
// ---------------------------------------------------------------------------

fn trace_id_bytes(seed: u64, key: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(16);
    out.extend_from_slice(&mix(seed, key, 0x5452).to_be_bytes());
    out.extend_from_slice(&mix(seed, key, 0x4143).to_be_bytes());
    out
}

fn span_id_bytes(seed: u64, key: u64) -> Vec<u8> {
    mix(seed, key, 0x5350).to_be_bytes().to_vec()
}

/// The synthetic per-record secret. Redacted by arm A3 before persistence; the
/// reconciler checks it never reaches the sink as its raw value there. Stable
/// across replays because it is a pure function of the identity, not the run.
pub fn secret(seed: u64, tenant: &str, signal: &str, seq: u64) -> String {
    format!(
        "{SECRET_PREFIX}{:016x}",
        mix(seed, seq, 0x53EC) ^ tenant_hash(tenant) ^ signal_hash(signal)
    )
}

fn tenant_hash(t: &str) -> u64 {
    t.bytes().fold(0xcbf2_9ce4_8422_2325u64, |a, b| {
        a.rotate_left(5).wrapping_add(b as u64)
    })
}

fn signal_hash(s: &str) -> u64 {
    s.bytes().fold(0x94d0_49bb_1331_11ebu64, |a, b| {
        a.rotate_left(7).wrapping_add(b as u64)
    })
}

// ---------------------------------------------------------------------------
// AnyValue builders.
// ---------------------------------------------------------------------------

fn sv(s: impl Into<String>) -> AnyValue {
    AnyValue {
        value: Some(V::StringValue(s.into())),
    }
}
fn iv(i: i64) -> AnyValue {
    AnyValue {
        value: Some(V::IntValue(i)),
    }
}
fn dv(d: f64) -> AnyValue {
    AnyValue {
        value: Some(V::DoubleValue(d)),
    }
}
fn bv(b: bool) -> AnyValue {
    AnyValue {
        value: Some(V::BoolValue(b)),
    }
}
fn byv(b: Vec<u8>) -> AnyValue {
    AnyValue {
        value: Some(V::BytesValue(b)),
    }
}

fn kv(key: &str, value: AnyValue) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(value),
        key_strindex: 0,
    }
}

/// Resource attributes shared by every request (service name plus the resource
/// canary). `run` is a per-record attribute, not a resource attribute.
pub fn resource_attributes() -> Vec<KeyValue> {
    vec![
        kv("service.name", sv(SERVICE_NAME)),
        kv("resource.canary", sv(RESOURCE_CANARY)),
    ]
}

/// Mixed attribute types for logs and spans, exercising every AnyValue kind.
/// The secret is embedded only where the pinned redaction processor masks it:
/// the top-level attribute, the log body, span-event attributes and the
/// resource canary. Nested map/array values are deliberately secret-free: the
/// redaction processor does not recurse into them (verified), so a nested
/// secret would reach the sink unredacted.
fn mixed_attributes(seed: u64, tenant: &str, signal: &str, seq: u64, run: &str) -> Vec<KeyValue> {
    let m = mix(seed, seq, 0x4154);
    let s = secret(seed, tenant, signal, seq);
    let mut attrs = vec![
        kv(SEQ_KEY, iv(seq as i64)),
        kv(TENANT_KEY, sv(tenant)),
        kv(RUN_KEY, sv(run)),
        kv(SECRET_KEY, sv(s.clone())),
        kv("attr.str", sv(format!("s-{:016x}", m))),
        kv("attr.int", iv((m as i64).wrapping_mul(31))),
        kv("attr.double", dv((seq as f64) * 0.5)),
        kv("attr.bool", bv(m & 1 == 1)),
        kv(
            "attr.bytes",
            byv(mix(seed, seq, 0x4259).to_be_bytes().to_vec()),
        ),
        kv(
            "attr.arr",
            AnyValue {
                value: Some(V::ArrayValue(
                    opentelemetry_proto::tonic::common::v1::ArrayValue {
                        values: vec![sv("a"), iv(7), dv(3.25), bv(false), byv(vec![1, 2, 3])],
                    },
                )),
            },
        ),
        kv(
            "attr.map",
            AnyValue {
                value: Some(V::KvlistValue(
                    opentelemetry_proto::tonic::common::v1::KeyValueList {
                        values: vec![
                            kv("k.str", sv("v")),
                            kv("k.int", iv(9)),
                            kv("k.bool", bv(true)),
                        ],
                    },
                )),
            },
        ),
    ];
    attrs.sort_by(|a, b| a.key.cmp(&b.key));
    attrs
}

fn severity_text(severity_number: i32) -> String {
    match severity_number {
        1..=4 => "TRACE".into(),
        5..=8 => "DEBUG".into(),
        9..=12 => "INFO".into(),
        13..=16 => "WARN".into(),
        17..=20 => "ERROR".into(),
        21..=24 => "FATAL".into(),
        _ => "UNKNOWN".into(),
    }
}

fn log_body(seed: u64, tenant: &str, seq: u64) -> String {
    let size = BODY_SIZES[((seq - 1) % 4) as usize];
    let prefix = format!(
        "bench-log-{seq:09}-secret={}",
        secret(seed, tenant, "logs", seq)
    );
    let mut body = prefix.clone();
    body.extend(std::iter::repeat_n('x', size.saturating_sub(prefix.len())));
    body
}

/// Full 32-bit flags (never truncated to u8), exercising the high bits.
fn flags(seq: u64) -> u32 {
    1 | (((seq as u32) << 8) & 0xffff_ff00)
}

/// Whether every timestamp `gen_log` or `gen_span` derives for sequences up to
/// `last_seq` fits the wire's `u64`.
pub fn timestamps_fit(seed: u64, signal: &str, last_seq: u64) -> bool {
    // The largest step and offset from the start time used below.
    let (step, offset) = match signal {
        "logs" => (1_000, 11),
        _ => (10_000, 500 + 99),
    };
    seed.checked_mul(1_000_000)
        .zip(last_seq.checked_mul(step))
        .and_then(|(base, at)| base.checked_add(at))
        .and_then(|start| start.checked_add(offset))
        .is_some()
}

// ---------------------------------------------------------------------------
// Log generation.
// ---------------------------------------------------------------------------

pub fn gen_log(seed: u64, tenant: &str, seq: u64, run: &str) -> LogRecord {
    let severity_number = 1 + (seq % 24) as i32;
    LogRecord {
        time_unix_nano: seed * 1_000_000 + seq * 1_000,
        observed_time_unix_nano: seed * 1_000_000 + seq * 1_000 + 11,
        severity_number,
        severity_text: severity_text(severity_number),
        trace_id: trace_id_bytes(seed, seq),
        span_id: span_id_bytes(seed, seq),
        flags: flags(seq),
        body: Some(sv(log_body(seed, tenant, seq))),
        attributes: mixed_attributes(seed, tenant, "logs", seq, run),
        dropped_attributes_count: 0,
        event_name: format!("log-event-{seq}"),
    }
}

// ---------------------------------------------------------------------------
// Span generation. Spans form stable trees of TREE_SIZE: seq `root` is the
// root of its tree, and every other span points at its parent in the tree.
// ---------------------------------------------------------------------------

/// Root seq of the tree containing `seq` (1-based).
pub fn tree_root(seq: u64) -> u64 {
    ((seq - 1) / TREE_SIZE) * TREE_SIZE + 1
}

/// Parent seq of `seq`, or `None` for a root. Binary heap layout inside a tree.
pub fn parent_seq(seq: u64) -> Option<u64> {
    let root = tree_root(seq);
    if seq == root {
        None
    } else {
        Some(root + (seq - root - 1) / 2)
    }
}

fn span_kind(seq: u64) -> i32 {
    (seq % 6) as i32
}

pub fn gen_span(seed: u64, tenant: &str, seq: u64, run: &str) -> Span {
    let root = tree_root(seq);
    let start = seed * 1_000_000 + seq * 10_000;
    let end = start + 500 + (seq % 100);
    let parent = parent_seq(seq);
    let mut events = vec![Event {
        time_unix_nano: start + 100,
        name: format!("evt-{seq}"),
        attributes: vec![
            kv("evt.seq", iv(seq as i64)),
            kv("evt.str", sv(format!("e-{:08x}", mix(seed, seq, 0x4556)))),
            kv("evt.secret", sv(secret(seed, tenant, "traces", seq))),
        ],
        dropped_attributes_count: 0,
    }];
    if seq.is_multiple_of(4) {
        events.push(Event {
            time_unix_nano: start + 200,
            name: "exception".to_string(),
            attributes: vec![
                kv("exception.type", sv("synthetic")),
                kv("exception.message", sv(format!("boom-{seq}"))),
            ],
            dropped_attributes_count: 0,
        });
    }
    let link_target = parent.unwrap_or(seq);
    Span {
        trace_id: trace_id_bytes(seed, root),
        span_id: span_id_bytes(seed, seq),
        trace_state: format!("p1={seq}"),
        parent_span_id: parent.map(|p| span_id_bytes(seed, p)).unwrap_or_default(),
        name: format!("span-{seq}"),
        kind: span_kind(seq),
        start_time_unix_nano: start,
        end_time_unix_nano: end,
        attributes: {
            let mut a = mixed_attributes(seed, tenant, "traces", seq, run);
            a.push(kv("span.depth", iv((seq - root) as i64)));
            a.sort_by(|x, y| x.key.cmp(&y.key));
            a
        },
        dropped_attributes_count: 0,
        events,
        dropped_events_count: 0,
        links: vec![Link {
            trace_id: trace_id_bytes(seed, root),
            span_id: span_id_bytes(seed, link_target),
            trace_state: String::new(),
            attributes: vec![kv("link.rel", sv("parent"))],
            dropped_attributes_count: 0,
            flags: 0,
        }],
        dropped_links_count: 0,
        status: Some(Status {
            message: if seq.is_multiple_of(3) {
                format!("err-{seq}")
            } else {
                "ok".to_string()
            },
            code: if seq.is_multiple_of(3) { 2 } else { 1 },
        }),
        flags: flags(seq),
    }
}

// ---------------------------------------------------------------------------
// Corpus variants. All default to off, which is the corpus every other script
// uses.
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Corpus {
    /// Keep the secret out of log bodies. Observer replaces a whole matching
    /// string and A3 only the match, so a secret in the body leaves the two
    /// storing very different byte counts.
    pub plain_body: bool,
    /// Add [`NESTED_CANARY`] inside a map inside each record's attributes.
    pub nested_secret: bool,
    /// Give some records nonzero dropped counts and leave some optional fields
    /// absent, by `seq % 4`. See [`sparsen_log`] and [`sparsen_span`].
    pub sparse_fields: bool,
}

/// `seq % 4`: 1 has a nonzero dropped count; 2 has no body, severity or event
/// name; 3 has no trace or span ID, flags or observed time; 0 is unchanged.
fn sparsen_log(record: &mut LogRecord, seq: u64) {
    match seq % 4 {
        1 => record.dropped_attributes_count = 3,
        2 => {
            record.body = None;
            record.severity_number = 0;
            record.severity_text.clear();
            record.event_name.clear();
        }
        3 => {
            record.trace_id.clear();
            record.span_id.clear();
            record.flags = 0;
            record.observed_time_unix_nano = 0;
        }
        _ => {}
    }
}

/// `seq % 4`: 1 has nonzero dropped counts on the span, its events and links; 2
/// has no status or trace state; 3 has no events, links or flags; 0 is
/// unchanged. Roots have no parent in every corpus.
fn sparsen_span(span: &mut Span, seq: u64) {
    match seq % 4 {
        1 => {
            span.dropped_attributes_count = 3;
            span.dropped_events_count = 2;
            span.dropped_links_count = 1;
            span.events[0].dropped_attributes_count = 4;
            span.links[0].dropped_attributes_count = 5;
        }
        2 => {
            span.status = None;
            span.trace_state.clear();
        }
        3 => {
            span.events.clear();
            span.links.clear();
            span.flags = 0;
        }
        _ => {}
    }
}

/// The body of [`log_body`] without its secret, at the same nominal size.
fn plain_body(seq: u64) -> String {
    let size = BODY_SIZES[((seq - 1) % 4) as usize];
    let mut body = format!("bench-log-{seq:09}-");
    body.extend(std::iter::repeat_n('x', size.saturating_sub(body.len())));
    body
}

fn add_nested_secret(attrs: &mut Vec<KeyValue>) {
    use opentelemetry_proto::tonic::common::v1::{ArrayValue, KeyValueList};
    let array = AnyValue {
        value: Some(V::ArrayValue(ArrayValue {
            values: vec![sv(NESTED_CANARY)],
        })),
    };
    attrs.push(kv(
        NESTED_KEY,
        AnyValue {
            value: Some(V::KvlistValue(KeyValueList {
                values: vec![kv("inner", array)],
            })),
        },
    ));
}

pub fn log_record(corpus: Corpus, seed: u64, tenant: &str, seq: u64, run: &str) -> LogRecord {
    let mut record = gen_log(seed, tenant, seq, run);
    if corpus.plain_body {
        record.body = Some(sv(plain_body(seq)));
    }
    if corpus.nested_secret {
        add_nested_secret(&mut record.attributes);
    }
    if corpus.sparse_fields {
        sparsen_log(&mut record, seq);
    }
    record
}

pub fn span(corpus: Corpus, seed: u64, tenant: &str, seq: u64, run: &str) -> Span {
    let mut span = gen_span(seed, tenant, seq, run);
    if corpus.nested_secret {
        add_nested_secret(&mut span.attributes);
    }
    if corpus.sparse_fields {
        sparsen_span(&mut span, seq);
    }
    span
}

/// Move a generated record's timestamps forward by `base_ns`. The generator's own
/// times are near 1970; a store with an age limit needs them near now. Zero
/// changes nothing, and an absent (zero) time stays absent.
pub fn rebase_log(record: &mut LogRecord, base_ns: u64) {
    rebase(&mut record.time_unix_nano, base_ns);
    rebase(&mut record.observed_time_unix_nano, base_ns);
}

/// [`rebase_log`] for a span and its events.
pub fn rebase_span(span: &mut Span, base_ns: u64) {
    rebase(&mut span.start_time_unix_nano, base_ns);
    rebase(&mut span.end_time_unix_nano, base_ns);
    for event in &mut span.events {
        rebase(&mut event.time_unix_nano, base_ns);
    }
}

fn rebase(time: &mut u64, base_ns: u64) {
    if *time != 0 {
        *time = time.saturating_add(base_ns);
    }
}

// ---------------------------------------------------------------------------
// Canonical JSON. Deterministic, field-stable fingerprint of a typed record.
// ---------------------------------------------------------------------------

pub fn canonical_anyvalue(v: &AnyValue) -> Json {
    match v.value.as_ref() {
        Some(V::StringValue(s)) => json!({"stringValue": s}),
        Some(V::BoolValue(b)) => json!({"boolValue": b}),
        Some(V::IntValue(i)) => json!({"intValue": i}),
        Some(V::DoubleValue(d)) => json!({"doubleValue": d}),
        Some(V::BytesValue(b)) => json!({"bytesValue": hex(b)}),
        Some(V::ArrayValue(a)) => json!({
            "arrayValue": {"values": a.values.iter().map(canonical_anyvalue).collect::<Vec<_>>()}
        }),
        Some(V::KvlistValue(k)) => json!({
            "kvlistValue": {"values": k.values.iter().map(|kv| json!({
                "key": kv.key,
                "value": canonical_keyvalue(kv),
            })).collect::<Vec<_>>()}
        }),
        Some(V::StringValueStrindex(_)) => json!({"strindex": true}),
        None => json!({"empty": true}),
    }
}

fn canonical_keyvalue(kv: &KeyValue) -> Json {
    match kv.value.as_ref() {
        Some(v) => canonical_anyvalue(v),
        None => json!({"empty": true}),
    }
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// Attributes as a key-sorted array of `{"key", "value"}` pairs. The array form
/// (rather than a map) preserves duplicate keys so they are detected as a
/// difference instead of silently collapsed.
fn canonical_attributes(attrs: &[KeyValue]) -> Json {
    let mut entries: Vec<(&str, Json)> = attrs
        .iter()
        .map(|kv| (kv.key.as_str(), canonical_keyvalue(kv)))
        .collect();
    entries.sort_by(|a, b| a.0.cmp(b.0).then_with(|| json_key(a).cmp(&json_key(b))));
    Json::Array(
        entries
            .into_iter()
            .map(|(k, v)| json!({"key": k, "value": v}))
            .collect(),
    )
}

fn json_key(e: &(&str, Json)) -> String {
    e.1.to_string()
}

pub fn canonical_log(r: &LogRecord) -> Json {
    json!({
        "time_unix_nano": r.time_unix_nano,
        "observed_time_unix_nano": r.observed_time_unix_nano,
        "severity_number": r.severity_number,
        "severity_text": r.severity_text,
        "trace_id": hex(&r.trace_id),
        "span_id": hex(&r.span_id),
        "flags": r.flags,
        "body": r.body.as_ref().map(canonical_anyvalue).unwrap_or_else(|| json!({"empty": true})),
        "attributes": canonical_attributes(&r.attributes),
        "dropped_attributes_count": r.dropped_attributes_count,
        "event_name": r.event_name,
    })
}

pub fn canonical_span(s: &Span) -> Json {
    json!({
        "trace_id": hex(&s.trace_id),
        "span_id": hex(&s.span_id),
        "trace_state": s.trace_state,
        "parent_span_id": hex(&s.parent_span_id),
        "name": s.name,
        "kind": s.kind,
        "start_time_unix_nano": s.start_time_unix_nano,
        "end_time_unix_nano": s.end_time_unix_nano,
        "attributes": canonical_attributes(&s.attributes),
        "dropped_attributes_count": s.dropped_attributes_count,
        "events": s.events.iter().map(|e| json!({
            "time_unix_nano": e.time_unix_nano,
            "name": e.name,
            "attributes": canonical_attributes(&e.attributes),
            "dropped_attributes_count": e.dropped_attributes_count,
        })).collect::<Vec<_>>(),
        "dropped_events_count": s.dropped_events_count,
        "links": s.links.iter().map(|l| json!({
            "trace_id": hex(&l.trace_id),
            "span_id": hex(&l.span_id),
            "trace_state": l.trace_state,
            "attributes": canonical_attributes(&l.attributes),
            "dropped_attributes_count": l.dropped_attributes_count,
            "flags": l.flags,
        })).collect::<Vec<_>>(),
        "dropped_links_count": s.dropped_links_count,
        "status": s.status.as_ref().map(|st| json!({"message": st.message, "code": st.code})).unwrap_or(Json::Null),
        "flags": s.flags,
    })
}

/// Full stored-record content: the request-level resource, scope and schema URL
/// plus the typed record. The sink stores this; the reconciler reconstructs it.
pub fn canonical_log_content(
    resource: &[KeyValue],
    scope: &ScopeInfo,
    schema_url: &str,
    scope_schema_url: &str,
    record: &LogRecord,
) -> Json {
    json!({
        "resource": canonical_attributes(resource),
        "scope": {
            "name": scope.name,
            "version": scope.version,
            "attributes": canonical_attributes(&scope.attributes),
        },
        "schema_url": schema_url,
        "scope_schema_url": scope_schema_url,
        "record": canonical_log(record),
    })
}

pub fn canonical_span_content(
    resource: &[KeyValue],
    scope: &ScopeInfo,
    schema_url: &str,
    scope_schema_url: &str,
    span: &Span,
) -> Json {
    json!({
        "resource": canonical_attributes(resource),
        "scope": {
            "name": scope.name,
            "version": scope.version,
            "attributes": canonical_attributes(&scope.attributes),
        },
        "schema_url": schema_url,
        "scope_schema_url": scope_schema_url,
        "record": canonical_span(span),
    })
}
