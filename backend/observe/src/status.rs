//! `GET /v1/status` response encoding (C15).
//!
//! Per-tenant, per-signal, derived only from durable ingest-log state plus the
//! authority grant. A global position and other tenants' numbers never appear,
//! and nothing here reports "unsent": a held row is `possibly_in_sink` or
//! `attempt_unknown`, never claimed un-delivered.
//!
//! # Units and scopes (C15 clarifications)
//!
//! * **Positions** (`committed`, `indexed`, `queryable`) are gap-free
//!   per-tenant sequence numbers, not global positions.
//! * **Reason counts** (`quarantined.*`, `rejected`, `held.count`,
//!   `ambiguous_retained`) are in **batches**, not records; the per-record
//!   `rejected_count` from a partial-success reply is not surfaced here.
//! * **`rejected`** counts retained batches whose sink outcome was a 4xx, and
//!   equals `quarantined.rejected`.
//! * **`ambiguous_retained`** (and `held.possibly_in_sink`) count **retained,
//!   flagged** rows only: once an ambiguous row is accepted and deleted, its
//!   flag disappears, so these are not historical duplicate totals.
//! * **`held.known_outcome`, `held.possibly_in_sink`, `held.attempt_unknown`
//!   overlap** — a single held row can carry a known outcome *and* a
//!   `possibly_in_sink` flag — so they are **not a partition** of `held.count`.
//! * **`completeness`** is a **prefix** property (C15): it is `"complete"` only
//!   when there is no quarantine, hold or fault at or below `indexed`; rows
//!   above `indexed` never affect it.
//! * **`attempt_evidence`** says how the signal's sink attempts are accounted
//!   for, from the durable mode in the same snapshot. `"probe"`: every attempt
//!   sent under this mode has a durable intent and earlier header-less work was
//!   fenced. `"none"`: sends may exist that nothing tracks (the default). It is
//!   **not a health signal**: it does not say that the probe is reachable, that
//!   a consumer is running, or that the sink registry still matches. It is
//!   never derived from the presence of intents, which would reveal another
//!   tenant's activity.
//! * **`attempts_outstanding`** counts this tenant's durable intents: attempts
//!   that **may** still be running, never a claim that a batch was sent,
//!   delivered or unsent. Under `"probe"` it is exact, including zero. Under
//!   `"none"` it is `null` when nothing is tracked, and a known minimum when
//!   intents remain. It is never clamped to the configured budget, and it can
//!   overlap `held.*`. Each response is its own snapshot, so counts from
//!   different responses must not be summed while a consumer is running.
//! * **Mixed versions:** a pre-S6c build running in legacy mode does not clear
//!   the durable mode, so `"probe"` can be stale after such a rollback (see
//!   [`AttemptMode`]).

use crate::VisibilityContract;
use observer_ingest_log::{AttemptMode, TenantStatus};
use serde_json::{json, Value};

/// Visibility basis for a **declared** synchronous adapter.
///
/// The synthetic P1 sink (the only sink in scope) declares sync visibility: it
/// commits before returning 200, so a settled row is visible once it is
/// indexed. This is an **adapter declaration**, not a claim about real or
/// unknown stores; I6 uses `"probe"` and must not claim this basis.
pub(crate) const QUERYABLE_BASIS: &str = "adapter_declared_sync_visible";

/// Basis used when no visibility is declared (no consumer, unknown adapter or
/// a bare URL): nothing is asserted about sink visibility.
pub(crate) const QUERYABLE_BASIS_UNKNOWN: &str = "unknown";

fn since_label(s: &TenantStatus) -> Value {
    match (s.held, s.held_since_unknown) {
        (0, _) => Value::Null,
        (_, true) => json!("unknown"),
        (_, false) => json!("known"),
    }
}

/// The per-signal `queryable` / `queryable_basis` pair for a declared contract.
fn queryable(s: &TenantStatus, visibility: VisibilityContract) -> (Value, &'static str) {
    match visibility {
        VisibilityContract::AdapterDeclaredSyncVisible => (json!(s.indexed), QUERYABLE_BASIS),
        VisibilityContract::Unknown => (Value::Null, QUERYABLE_BASIS_UNKNOWN),
    }
}

/// The per-signal `attempt_evidence` / `attempts_outstanding` pair (S6d).
fn attempts(s: &TenantStatus) -> (&'static str, Value) {
    match (s.attempt_mode, s.attempts_outstanding) {
        (Some(AttemptMode::Probe), n) => ("probe", json!(n)),
        // Untracked sends may exist, so zero intents is not evidence of zero.
        (Some(AttemptMode::Legacy) | None, 0) => ("none", Value::Null),
        (Some(AttemptMode::Legacy) | None, n) => ("none", json!(n)),
    }
}

pub(crate) fn signal_json(s: &TenantStatus, visibility: VisibilityContract) -> Value {
    let (queryable, basis) = queryable(s, visibility);
    let (attempt_evidence, attempts_outstanding) = attempts(s);
    json!({
        "committed": s.committed,
        "indexed": s.indexed,
        "queryable": queryable,
        "queryable_basis": basis,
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
        "ambiguous_retained": s.ambiguous,
        "oldest_unindexed_age_s": s.oldest_unindexed_age_s,
        "backlog_bytes": s.backlog_bytes,
        "faulted": s.faulted,
        "attempt_evidence": attempt_evidence,
        "attempts_outstanding": attempts_outstanding,
    })
}

pub(crate) fn response(
    tenant: u64,
    logs: &TenantStatus,
    spans: &TenantStatus,
    logs_visibility: VisibilityContract,
    spans_visibility: VisibilityContract,
) -> Value {
    json!({
        "tenant": tenant,
        "signals": {
            "logs": signal_json(logs, logs_visibility),
            "spans": signal_json(spans, spans_visibility),
        }
    })
}
