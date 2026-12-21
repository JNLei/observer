//! `GET /v1/status` response encoding (C15).
//!
//! Per-tenant, per-signal, and derived only from durable ingest-log state plus
//! the authority grant. A global position and other tenants' numbers never
//! appear, and nothing here reports "unsent": a held row is `possibly_in_sink`
//! or `attempt_unknown`, never claimed un-delivered.

use observer_ingest_log::TenantStatus;
use serde_json::{json, Value};

/// Visibility contract under which `queryable == indexed` is reported.
///
/// The synthetic P1 sink (the only sink in scope) declares sync visibility:
/// it commits before returning 200, so a settled row is visible once it is
/// indexed. This is an **adapter declaration**, not a claim about real or
/// unknown stores; I6 uses `"probe"` and must not claim this basis.
pub(crate) const QUERYABLE_BASIS: &str = "adapter_declared_sync_visible";

fn since_label(s: &TenantStatus) -> Value {
    match (s.held, s.held_since_unknown) {
        (0, _) => Value::Null,
        (_, true) => json!("unknown"),
        (_, false) => json!("known"),
    }
}

pub(crate) fn signal_json(s: &TenantStatus) -> Value {
    json!({
        "committed": s.committed,
        "indexed": s.indexed,
        "queryable": s.indexed,
        "queryable_basis": QUERYABLE_BASIS,
        "completeness": if s.complete { "complete" } else { "partial" },
        "upstream_coverage": "unknown",
        "quarantined": {
            "partial": s.partial,
            "rejected": s.rejected,
            "corrupt": s.corrupt,
            "retry_exhausted": s.retry_exhausted,
            "legacy_unresolved": s.legacy,
        },
        "rejected": s.rejected,
        "held": {
            "count": s.held,
            "bytes": s.held_bytes,
            "oldest_age_s": s.oldest_held_age_s,
            "since": since_label(s),
            "known_outcome": s.held_known_outcome,
            "possibly_in_sink": s.held_possibly_in_sink,
            "attempt_unknown": s.held_attempt_unknown,
        },
        "duplicate_flagged": s.ambiguous,
        "oldest_unindexed_age_s": s.oldest_unindexed_age_s,
        "backlog_bytes": s.backlog_bytes,
        "faulted": s.faulted,
    })
}

pub(crate) fn response(tenant: u64, logs: &TenantStatus, spans: &TenantStatus) -> Value {
    json!({
        "tenant": tenant,
        "signals": {
            "logs": signal_json(logs),
            "spans": signal_json(spans),
        }
    })
}
