//! Reconciler: compares the generator's intent/result ledger against what the
//! durable sink actually stored, producing a JSON verdict that separates
//! partial, reject and ambiguous outcomes and flags every loss, duplicate,
//! corruption, missing-parent, stranded, foreign-run, acknowledged-discard and
//! redaction/transform problem. Deterministic: the expected record is
//! regenerated from `(seed, signal, seq, tenant, run)` rather than trusted from
//! a stored digest. The sink's own recorded rejections (not a modulus) decide
//! which acknowledged records were discarded.

use crate::record::{self, Corpus, ScopeInfo};
use serde::Serialize;
use serde_json::{json, Value as Json};
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Debug, Clone)]
pub struct Intent {
    pub tenant: String,
    pub signal: String,
    pub first_seq: u64,
    pub last_seq: u64,
}

#[derive(Debug, Clone)]
pub struct ResultLine {
    pub tenant: String,
    pub signal: String,
    pub first_seq: u64,
    pub last_seq: u64,
    pub http_status: u16,
    pub rejected: usize,
    pub outcome: String,
}

#[derive(Debug, Clone)]
pub struct Delivery {
    pub tenant: String,
    pub signal: String,
    pub seq: u64,
    pub run: String,
    pub record_id: Option<String>,
    pub content: String,
}

#[derive(Debug, Clone)]
pub struct Rejection {
    pub tenant: String,
    pub signal: String,
    pub seq: u64,
}

#[derive(Debug, Default, Serialize)]
pub struct Verdict {
    pub seed: u64,
    pub arm: String,
    pub run: String,
    pub acked_missing: Vec<String>,
    pub acked_discarded: Vec<String>,
    pub rejected_present: Vec<String>,
    pub unknown_present: Vec<String>,
    pub unknown_absent: Vec<String>,
    pub duplicate_deliveries: Vec<String>,
    pub corrupt: Vec<String>,
    pub missing_parent: Vec<String>,
    pub stranded: Vec<String>,
    pub foreign_run: Vec<String>,
    pub redaction_breach: Vec<String>,
    pub record_id_unstable: Vec<String>,
    pub a3_transform_mismatch: Vec<String>,
    pub delivered_count: usize,
    pub unique_delivered_count: usize,
    pub intent_record_count: usize,
    pub sink_rejection_count: usize,
    pub ledger_outcomes: BTreeMap<String, usize>,
    pub ledger_http_statuses: BTreeMap<String, usize>,
    pub ledger_rejected_total: usize,
}

fn key(t: &str, s: &str, seq: u64) -> String {
    format!("{t}/{s}/{seq}")
}

#[cfg(test)]
fn expected_content(
    corpus: Corpus,
    seed: u64,
    run: &str,
    tenant: &str,
    signal: &str,
    seq: u64,
) -> Json {
    expected_content_at(0, corpus, seed, run, tenant, signal, seq)
}

fn expected_content_at(
    time_base_ns: u64,
    corpus: Corpus,
    seed: u64,
    run: &str,
    tenant: &str,
    signal: &str,
    seq: u64,
) -> Json {
    let resource = record::resource_attributes();
    let scope = ScopeInfo::canonical();
    if signal == "logs" {
        let mut log = record::log_record(corpus, seed, tenant, seq, run);
        record::rebase_log(&mut log, time_base_ns);
        record::canonical_log_content(
            &resource,
            &scope,
            record::SCHEMA_URL,
            record::SCOPE_SCHEMA_URL,
            &log,
        )
    } else {
        let mut span = record::span(corpus, seed, tenant, seq, run);
        record::rebase_span(&mut span, time_base_ns);
        record::canonical_span_content(
            &resource,
            &scope,
            record::SCHEMA_URL,
            record::SCOPE_SCHEMA_URL,
            &span,
        )
    }
}

/// Arm A3 transform/redaction normalization: any string value that contains the
/// secret or the canary, or that is the redaction processor's `****` mask, is
/// replaced by a fixed sentinel on both sides; A3-only attribute entries are
/// dropped. This lets the reconciler compare transformed records against the
/// regenerated corpus without depending on the exact mask the Collector emits.
fn mask_a3(v: &Json, secret: &str, canary: &str) -> Json {
    match v {
        Json::Object(map) => {
            if let Some(Json::String(s)) = map.get("stringValue") {
                // Mirror the redaction processor's substring semantics: only the
                // matched secret/canary substring becomes "****".
                let masked = s.replace(secret, "****").replace(canary, "****");
                if masked != *s {
                    return json!({"stringValue": masked});
                }
            }
            Json::Object(
                map.iter()
                    .map(|(k, x)| (k.clone(), mask_a3(x, secret, canary)))
                    .collect(),
            )
        }
        Json::Array(arr) => Json::Array(arr.iter().map(|x| mask_a3(x, secret, canary)).collect()),
        other => other.clone(),
    }
}

/// What Observer's redaction stores: every string value holding a secret is
/// replaced whole, at any depth.
fn redact_whole(v: &Json) -> Json {
    match v {
        Json::Object(map) => {
            if let Some(Json::String(s)) = map.get("stringValue") {
                if s.contains(record::SECRET_PREFIX) {
                    return json!({"stringValue": OBSERVER_REDACTED});
                }
            }
            Json::Object(
                map.iter()
                    .map(|(k, x)| (k.clone(), redact_whole(x)))
                    .collect(),
            )
        }
        Json::Array(arr) => Json::Array(arr.iter().map(redact_whole).collect()),
        other => other.clone(),
    }
}

fn strip_a3(v: &Json) -> Json {
    match v {
        Json::Object(map) => {
            Json::Object(map.iter().map(|(k, x)| (k.clone(), strip_a3(x))).collect())
        }
        Json::Array(arr) => Json::Array(
            arr.iter()
                .filter_map(|x| {
                    if let Json::Object(m) = x {
                        if let Some(Json::String(key)) = m.get("key") {
                            if key == record::RECORD_ID_KEY
                                || key == record::TRUSTED_TENANT_KEY
                                || key.starts_with("redaction.")
                            {
                                return None;
                            }
                        }
                    }
                    Some(strip_a3(x))
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

fn parsed(content: &str) -> Option<Json> {
    serde_json::from_str(content).ok()
}

/// The string value of a record attribute `key`, if present.
fn attr_string(content: &Json, key: &str) -> Option<String> {
    let attrs = content.get("record")?.get("attributes")?.as_array()?;
    for a in attrs {
        if a.get("key").and_then(|k| k.as_str()) == Some(key) {
            return a
                .get("value")
                .and_then(|v| v.get("stringValue"))
                .and_then(|s| s.as_str())
                .map(str::to_string);
        }
    }
    None
}

/// `capture::REDACTED` in `backend/observe`.
const OBSERVER_REDACTED: &str = "[REDACTED]";

#[allow(clippy::too_many_arguments)]
pub fn reconcile(
    seed: u64,
    arm: &str,
    run: &str,
    intents: &[Intent],
    results: &[ResultLine],
    deliveries: &[Delivery],
    rejections: &[Rejection],
    corpus: Corpus,
) -> Verdict {
    reconcile_rebased(
        0, seed, arm, run, intents, results, deliveries, rejections, corpus,
    )
}

/// [`reconcile`] for a corpus whose times were moved by
/// [`record::rebase_log`] or [`record::rebase_span`].
#[allow(clippy::too_many_arguments)]
pub fn reconcile_rebased(
    time_base_ns: u64,
    seed: u64,
    arm: &str,
    run: &str,
    intents: &[Intent],
    results: &[ResultLine],
    deliveries: &[Delivery],
    rejections: &[Rejection],
    corpus: Corpus,
) -> Verdict {
    let mut v = Verdict {
        seed,
        arm: arm.to_string(),
        run: run.to_string(),
        intent_record_count: intents
            .iter()
            .map(|i| (i.last_seq - i.first_seq + 1) as usize)
            .sum(),
        ..Default::default()
    };
    for r in results {
        *v.ledger_outcomes.entry(r.outcome.clone()).or_insert(0) += 1;
        *v.ledger_http_statuses
            .entry(r.http_status.to_string())
            .or_insert(0) += 1;
        v.ledger_rejected_total += r.rejected;
    }

    let result_by_key: HashMap<(&str, &str, u64, u64), &ResultLine> = results
        .iter()
        .map(|r| {
            (
                (
                    r.tenant.as_str(),
                    r.signal.as_str(),
                    r.first_seq,
                    r.last_seq,
                ),
                r,
            )
        })
        .collect();

    let sink_rejections: HashSet<(String, String, u64)> = rejections
        .iter()
        .map(|r| (r.tenant.clone(), r.signal.clone(), r.seq))
        .collect();
    v.sink_rejection_count = sink_rejections.len();

    // delivered multiset + membership.
    let mut delivered_count: HashMap<(String, String, u64), usize> = HashMap::new();
    for d in deliveries {
        *delivered_count
            .entry((d.tenant.clone(), d.signal.clone(), d.seq))
            .or_insert(0) += 1;
    }
    v.delivered_count = deliveries.len();
    v.unique_delivered_count = delivered_count.len();

    // All (tenant, signal, seq) that any intent covers.
    let mut intended: HashSet<(String, String, u64)> = HashSet::new();
    let mut expected_present: HashSet<(String, String, u64)> = HashSet::new();

    for intent in intents {
        let outcome = result_by_key
            .get(&(
                intent.tenant.as_str(),
                intent.signal.as_str(),
                intent.first_seq,
                intent.last_seq,
            ))
            .map(|r| r.outcome.as_str())
            .unwrap_or("unknown");
        for seq in intent.first_seq..=intent.last_seq {
            let id = (intent.tenant.clone(), intent.signal.clone(), seq);
            intended.insert(id.clone());
            let delivered = delivered_count.contains_key(&id);
            match outcome {
                "success" => {
                    if sink_rejections.contains(&id) {
                        v.acked_discarded
                            .push(key(&intent.tenant, &intent.signal, seq));
                        if delivered {
                            v.rejected_present
                                .push(key(&intent.tenant, &intent.signal, seq));
                        }
                    } else {
                        expected_present.insert(id.clone());
                        if !delivered {
                            v.acked_missing
                                .push(key(&intent.tenant, &intent.signal, seq));
                        }
                    }
                }
                "reject" => {
                    if delivered {
                        v.rejected_present
                            .push(key(&intent.tenant, &intent.signal, seq));
                    }
                }
                _ => {
                    if delivered {
                        v.unknown_present
                            .push(key(&intent.tenant, &intent.signal, seq));
                    } else {
                        v.unknown_absent
                            .push(key(&intent.tenant, &intent.signal, seq));
                    }
                }
            }
        }
    }

    let is_a3 = arm == "a3";
    // Arm B with the consumer's identity stamps: typed fidelity is checked in
    // full (no redaction masking) but the trusted tenant and record-ID checks
    // still apply, so a client-claimed tenant or an unstable/missing record ID
    // is flagged instead of silently passing.
    let is_stamped = arm == "b-stamped";
    // Arm B with stamps and redaction on, as Observer ships.
    let is_redacted = arm == "b-redacted";
    // Per-delivery checks: duplicates, corruption, redaction, transform, parents.
    let mut dup_seen: HashSet<(String, String, u64)> = HashSet::new();
    let mut corrupt_seen: HashSet<(String, String, u64)> = HashSet::new();
    let mut missing_parent_seen: HashSet<(String, String, u64)> = HashSet::new();
    let mut record_id_by_key: HashMap<(String, String, u64), String> = HashMap::new();

    for d in deliveries {
        let id = (d.tenant.clone(), d.signal.clone(), d.seq);
        if d.run != run {
            v.foreign_run.push(key(&d.tenant, &d.signal, d.seq));
            continue;
        }
        if !intended.contains(&id) {
            v.stranded.push(key(&d.tenant, &d.signal, d.seq));
            continue;
        }
        if delivered_count.get(&id).copied().unwrap_or(0) > 1 && dup_seen.insert(id.clone()) {
            v.duplicate_deliveries
                .push(key(&d.tenant, &d.signal, d.seq));
        }
        let expected =
            expected_content_at(time_base_ns, corpus, seed, run, &d.tenant, &d.signal, d.seq);
        let raw_secret = record::secret(seed, &d.tenant, &d.signal, d.seq);
        let stored = parsed(&d.content);
        let (stored_stripped, expected_stripped) = if is_a3 {
            let canary = record::RESOURCE_CANARY;
            (
                stored
                    .as_ref()
                    .map(|s| strip_a3(&mask_a3(s, &raw_secret, canary))),
                Some(strip_a3(&mask_a3(&expected, &raw_secret, canary))),
            )
        } else if is_redacted {
            (
                stored.as_ref().map(strip_a3),
                Some(strip_a3(&redact_whole(&expected))),
            )
        } else if is_stamped {
            // Full typed fidelity; only the stamp keys (and any redaction.*
            // markers) are stripped so the stamps themselves are not compared.
            // `bench.tenant` stays, so a wrong client claim diverges here.
            (stored.as_ref().map(strip_a3), Some(strip_a3(&expected)))
        } else {
            (stored.clone(), Some(expected.clone()))
        };
        let corrupt = match (&stored_stripped, &expected_stripped) {
            (Some(s), Some(e)) => *s != *e,
            _ => true,
        };

        if is_a3 {
            // Redaction must have removed the raw secret and resource canary.
            let raw = d.content.clone();
            if raw.contains(&raw_secret) || raw.contains(record::RESOURCE_CANARY) {
                v.redaction_breach.push(key(&d.tenant, &d.signal, d.seq));
            }
        }

        // No synthetic secret of any kind may survive Observer's redaction.
        if is_redacted && d.content.contains(record::SECRET_PREFIX) {
            v.redaction_breach.push(key(&d.tenant, &d.signal, d.seq));
        }

        if is_a3 || is_stamped || is_redacted {
            // The trusted tenant stamp must agree with the stored tenant and a
            // stable record ID must be present (read from the dedicated column).
            let observer = stored
                .as_ref()
                .and_then(|s| attr_string(s, record::TRUSTED_TENANT_KEY));
            let record_id = d.record_id.clone();
            if observer.as_deref() != Some(d.tenant.as_str())
                || record_id.as_deref().unwrap_or("").is_empty()
            {
                v.a3_transform_mismatch
                    .push(key(&d.tenant, &d.signal, d.seq));
            }
            if let Some(rid) = record_id {
                if let Some(prev) = record_id_by_key.insert(id.clone(), rid.clone()) {
                    if prev != rid {
                        v.record_id_unstable.push(key(&d.tenant, &d.signal, d.seq));
                    }
                }
            }
        } else if !d.content.contains(&raw_secret) || !d.content.contains(record::RESOURCE_CANARY) {
            // Secret or resource canary altered/dropped outside the A3/arm-B
            // stamped arms.
            v.corrupt.push(key(&d.tenant, &d.signal, d.seq));
            corrupt_seen.insert(id.clone());
        }

        if corrupt && corrupt_seen.insert(id.clone()) {
            v.corrupt.push(key(&d.tenant, &d.signal, d.seq));
        }
    }

    // Parent checks for delivered spans.
    for d in deliveries {
        if d.signal != "traces" || d.run != run {
            continue;
        }
        if let Some(parent) = record::parent_seq(d.seq) {
            let parent_id = (d.tenant.clone(), "traces".to_string(), parent);
            if expected_present.contains(&parent_id)
                && !delivered_count.contains_key(&parent_id)
                && missing_parent_seen.insert((d.tenant.clone(), d.signal.clone(), d.seq))
            {
                v.missing_parent.push(key(&d.tenant, &d.signal, d.seq));
            }
        }
    }

    macro_rules! finish {
        ($($f:ident),+) => { $(v.$f.sort(); v.$f.dedup();)+ };
    }
    finish!(
        acked_missing,
        acked_discarded,
        rejected_present,
        unknown_present,
        unknown_absent,
        duplicate_deliveries,
        corrupt,
        missing_parent,
        stranded,
        foreign_run,
        redaction_breach,
        record_id_unstable,
        a3_transform_mismatch
    );
    v
}

/// Build a result line for a single-attempt intent with the given outcome.
#[cfg(test)]
fn result_for(intent: &Intent, outcome: &str, http_status: u16) -> ResultLine {
    ResultLine {
        tenant: intent.tenant.clone(),
        signal: intent.signal.clone(),
        first_seq: intent.first_seq,
        last_seq: intent.last_seq,
        http_status,
        rejected: 0,
        outcome: outcome.to_string(),
    }
}

#[cfg(test)]
fn delivery(tenant: &str, signal: &str, seq: u64, run: &str, content: String) -> Delivery {
    Delivery {
        tenant: tenant.to_string(),
        signal: signal.to_string(),
        seq,
        run: run.to_string(),
        record_id: None,
        content,
    }
}

#[cfg(test)]
fn rejection(tenant: &str, signal: &str, seq: u64) -> Rejection {
    Rejection {
        tenant: tenant.into(),
        signal: signal.into(),
        seq,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RUN: &str = "t1";

    fn intent(tenant: &str, signal: &str, first: u64, last: u64) -> Intent {
        Intent {
            tenant: tenant.into(),
            signal: signal.into(),
            first_seq: first,
            last_seq: last,
        }
    }

    fn correct_content(seed: u64, tenant: &str, signal: &str, seq: u64) -> String {
        expected_content(Corpus::default(), seed, RUN, tenant, signal, seq).to_string()
    }

    fn ok(intents: &[Intent]) -> Vec<ResultLine> {
        intents
            .iter()
            .map(|i| result_for(i, "success", 200))
            .collect()
    }

    fn reconcile(
        seed: u64,
        arm: &str,
        run: &str,
        intents: &[Intent],
        results: &[ResultLine],
        deliveries: &[Delivery],
        rejections: &[Rejection],
    ) -> Verdict {
        super::reconcile(
            seed,
            arm,
            run,
            intents,
            results,
            deliveries,
            rejections,
            Corpus::default(),
        )
    }

    #[test]
    fn detects_acked_missing() {
        let intents = vec![intent("a", "logs", 1, 3)];
        let results = ok(&intents);
        let deliveries = vec![
            delivery("a", "logs", 1, RUN, correct_content(7, "a", "logs", 1)),
            delivery("a", "logs", 3, RUN, correct_content(7, "a", "logs", 3)),
        ];
        let v = reconcile(7, "a1", RUN, &intents, &results, &deliveries, &[]);
        assert_eq!(v.acked_missing, vec!["a/logs/2"]);
        assert!(v.corrupt.is_empty());
    }

    #[test]
    fn detects_duplicate() {
        let intents = vec![intent("a", "logs", 1, 2)];
        let results = ok(&intents);
        let deliveries = vec![
            delivery("a", "logs", 1, RUN, correct_content(7, "a", "logs", 1)),
            delivery("a", "logs", 1, RUN, correct_content(7, "a", "logs", 1)),
            delivery("a", "logs", 2, RUN, correct_content(7, "a", "logs", 2)),
        ];
        let v = reconcile(7, "a1", RUN, &intents, &results, &deliveries, &[]);
        assert_eq!(v.duplicate_deliveries, vec!["a/logs/1"]);
        assert!(v.acked_missing.is_empty());
    }

    #[test]
    fn detects_corruption() {
        let intents = vec![intent("a", "logs", 1, 1)];
        let results = ok(&intents);
        let mut content = correct_content(7, "a", "logs", 1);
        content = content.replace("\"flags\":257", "\"flags\":999");
        let deliveries = vec![delivery("a", "logs", 1, RUN, content)];
        let v = reconcile(7, "a1", RUN, &intents, &results, &deliveries, &[]);
        assert_eq!(v.corrupt, vec!["a/logs/1"]);
    }

    #[test]
    fn detects_wrong_parent() {
        let intents = vec![intent("a", "traces", 1, 2)];
        let results = ok(&intents);
        let good = correct_content(7, "a", "traces", 1);
        let mut bad = correct_content(7, "a", "traces", 2);
        bad = bad.replace("\"parent_span_id\":\"", "\"parent_span_id\":\"00");
        let deliveries = vec![
            delivery("a", "traces", 1, RUN, good),
            delivery("a", "traces", 2, RUN, bad),
        ];
        let v = reconcile(7, "a1", RUN, &intents, &results, &deliveries, &[]);
        assert!(v.corrupt.contains(&"a/traces/2".to_string()));
    }

    #[test]
    fn detects_missing_parent() {
        let intents = vec![intent("a", "traces", 1, 2)];
        let results = ok(&intents);
        let deliveries = vec![delivery(
            "a",
            "traces",
            2,
            RUN,
            correct_content(7, "a", "traces", 2),
        )];
        let v = reconcile(7, "a1", RUN, &intents, &results, &deliveries, &[]);
        assert_eq!(v.missing_parent, vec!["a/traces/2"]);
        assert_eq!(v.acked_missing, vec!["a/traces/1"]);
    }

    #[test]
    fn detects_stranded_and_rejected_present() {
        let intents = vec![intent("a", "logs", 1, 2)];
        let results = vec![result_for(&intents[0], "reject", 400)];
        let deliveries = vec![
            delivery("a", "logs", 1, RUN, correct_content(7, "a", "logs", 1)),
            delivery("a", "logs", 99, RUN, correct_content(7, "a", "logs", 99)),
        ];
        let v = reconcile(7, "a1", RUN, &intents, &results, &deliveries, &[]);
        assert_eq!(v.rejected_present, vec!["a/logs/1"]);
        assert_eq!(v.stranded, vec!["a/logs/99"]);
    }

    #[test]
    fn detects_unknown_outcomes() {
        let intents = vec![intent("a", "logs", 1, 2)];
        let results = vec![result_for(&intents[0], "unknown", 503)];
        let deliveries = vec![delivery(
            "a",
            "logs",
            1,
            RUN,
            correct_content(7, "a", "logs", 1),
        )];
        let v = reconcile(7, "a1", RUN, &intents, &results, &deliveries, &[]);
        assert_eq!(v.unknown_present, vec!["a/logs/1"]);
        assert_eq!(v.unknown_absent, vec!["a/logs/2"]);
    }

    #[test]
    fn partial_rejects_by_sink_rejections_not_modulus() {
        // Sink recorded its own rejection of seq 3 (the reconciler must use the
        // recorded rejection, not infer from a modulus).
        let intents = vec![intent("a", "logs", 1, 4)];
        let results = ok(&intents);
        let deliveries = vec![
            delivery("a", "logs", 1, RUN, correct_content(7, "a", "logs", 1)),
            delivery("a", "logs", 2, RUN, correct_content(7, "a", "logs", 2)),
            delivery("a", "logs", 4, RUN, correct_content(7, "a", "logs", 4)),
        ];
        let rejections = vec![rejection("a", "logs", 3)];
        let v = reconcile(7, "a1", RUN, &intents, &results, &deliveries, &rejections);
        assert!(v.acked_missing.is_empty());
        assert_eq!(v.acked_discarded, vec!["a/logs/3"]);
        assert!(v.rejected_present.is_empty());
        assert_eq!(v.sink_rejection_count, 1);
    }

    #[test]
    fn detects_foreign_run_and_record_id_instability() {
        // A delivery from a different run must be flagged, not reconciled.
        let intents = vec![intent("a", "logs", 1, 1)];
        let results = ok(&intents);
        let deliveries = vec![delivery(
            "a",
            "logs",
            1,
            "other-run",
            correct_content(7, "a", "logs", 1),
        )];
        let v = reconcile(7, "a1", RUN, &intents, &results, &deliveries, &[]);
        assert_eq!(v.foreign_run, vec!["a/logs/1"]);
    }

    #[test]
    fn a3_redaction_breach_detected() {
        let intents = vec![intent("a", "logs", 1, 1)];
        let results = ok(&intents);
        // Raw secret present: redaction did not happen before persistence.
        let deliveries = vec![delivery(
            "a",
            "logs",
            1,
            RUN,
            correct_content(7, "a", "logs", 1),
        )];
        let v = reconcile(7, "a3", RUN, &intents, &results, &deliveries, &[]);
        assert_eq!(v.redaction_breach, vec!["a/logs/1"]);
    }

    /// A later resource group's context is part of each record's content, so a
    /// corrupted resource attribute in a merged request is detected as corrupt
    /// (the wire fix that carries per-record resource/scope/schema).
    #[test]
    fn detects_corrupted_resource() {
        let intents = vec![intent("a", "logs", 1, 1)];
        let results = ok(&intents);
        let mut content: serde_json::Value =
            serde_json::from_str(&correct_content(7, "a", "logs", 1)).unwrap();
        for attr in content["resource"].as_array_mut().unwrap() {
            if attr["key"] == "service.name" {
                attr["value"]["stringValue"] = serde_json::json!("corrupted-service");
            }
        }
        let deliveries = vec![delivery("a", "logs", 1, RUN, content.to_string())];
        let v = reconcile(7, "a1", RUN, &intents, &results, &deliveries, &[]);
        assert_eq!(v.corrupt, vec!["a/logs/1"]);
    }

    /// Raw resource canary reaching the sink in A3 must be a redaction breach,
    /// even when the record secret itself was masked (the nested/later-group
    /// redaction regression).
    #[test]
    fn a3_detects_raw_resource_canary() {
        let intents = vec![intent("a", "logs", 1, 1)];
        let results = ok(&intents);
        let mut content = correct_content(7, "a", "logs", 1);
        // Mask the record secret (as redaction would) but leave the resource
        // canary raw, simulating a later group whose resource was not redacted.
        content = content.replace(&record::secret(7, "a", "logs", 1), "****");
        assert!(content.contains(record::RESOURCE_CANARY));
        let deliveries = vec![delivery("a", "logs", 1, RUN, content)];
        let v = reconcile(7, "a3", RUN, &intents, &results, &deliveries, &[]);
        assert_eq!(v.redaction_breach, vec!["a/logs/1"]);
    }

    // -- arm-B stamped identity (b-stamped): trusted tenant + record ID -------

    /// Inject the consumer's identity stamps into a record's attributes,
    /// optionally overriding the client-claimed `bench.tenant`.
    fn stamped_content(
        seed: u64,
        tenant: &str,
        signal: &str,
        seq: u64,
        record_id: &str,
        claimed: Option<&str>,
    ) -> String {
        let mut v: Json =
            serde_json::from_str(&correct_content(seed, tenant, signal, seq)).unwrap();
        let attrs = v["record"]["attributes"].as_array_mut().unwrap();
        if let Some(c) = claimed {
            for a in attrs.iter_mut() {
                if a["key"] == record::TENANT_KEY {
                    a["value"]["stringValue"] = json!(c);
                }
            }
        }
        attrs.push(json!({"key": record::TRUSTED_TENANT_KEY, "value": {"stringValue": tenant}}));
        attrs.push(json!({"key": record::RECORD_ID_KEY, "value": {"stringValue": record_id}}));
        v.to_string()
    }

    fn stamped_delivery(tenant: &str, signal: &str, seq: u64, record_id: &str) -> Delivery {
        Delivery {
            tenant: tenant.to_string(),
            signal: signal.to_string(),
            seq,
            run: RUN.to_string(),
            record_id: Some(record_id.to_string()),
            content: stamped_content(7, tenant, signal, seq, record_id, None),
        }
    }

    #[test]
    fn b_stamped_accepts_stable_identity() {
        let intents = vec![intent("a", "logs", 1, 1)];
        let results = ok(&intents);
        let deliveries = vec![stamped_delivery("a", "logs", 1, "rid-0")];
        let v = reconcile(7, "b-stamped", RUN, &intents, &results, &deliveries, &[]);
        assert!(v.a3_transform_mismatch.is_empty(), "{v:?}");
        assert!(v.record_id_unstable.is_empty(), "{v:?}");
        assert!(v.corrupt.is_empty(), "{v:?}");
        assert_eq!(v.unique_delivered_count, 1);
    }

    #[test]
    fn b_stamped_missing_record_id_flagged() {
        let intents = vec![intent("a", "logs", 1, 1)];
        let results = ok(&intents);
        let d = stamped_delivery("a", "logs", 1, "rid-0");
        let deliveries = vec![Delivery {
            record_id: None,
            ..d
        }];
        let v = reconcile(7, "b-stamped", RUN, &intents, &results, &deliveries, &[]);
        assert_eq!(v.a3_transform_mismatch, vec!["a/logs/1"]);
    }

    #[test]
    fn b_stamped_wrong_tenant_claim_flagged() {
        // The record claims tenant "b" but the trusted stamp and stored tenant
        // are "a": the typed-fidelity check must flag the diverged claim.
        let intents = vec![intent("a", "logs", 1, 1)];
        let results = ok(&intents);
        let deliveries = vec![Delivery {
            tenant: "a".to_string(),
            signal: "logs".to_string(),
            seq: 1,
            run: RUN.to_string(),
            record_id: Some("rid-0".to_string()),
            content: stamped_content(7, "a", "logs", 1, "rid-0", Some("b")),
        }];
        let v = reconcile(7, "b-stamped", RUN, &intents, &results, &deliveries, &[]);
        assert!(v.corrupt.contains(&"a/logs/1".to_string()), "{v:?}");
        // The trusted-tenant stamp itself still agrees (a), so this is a content
        // mismatch, not a transform mismatch.
        assert!(v.a3_transform_mismatch.is_empty(), "{v:?}");
    }

    #[test]
    fn b_stamped_replayed_same_id_is_duplicate_not_unstable() {
        let intents = vec![intent("a", "logs", 1, 1)];
        let results = ok(&intents);
        let deliveries = vec![
            stamped_delivery("a", "logs", 1, "rid-0"),
            stamped_delivery("a", "logs", 1, "rid-0"),
        ];
        let v = reconcile(7, "b-stamped", RUN, &intents, &results, &deliveries, &[]);
        assert_eq!(v.duplicate_deliveries, vec!["a/logs/1"]);
        assert!(v.record_id_unstable.is_empty(), "{v:?}");
    }

    #[test]
    fn b_stamped_mismatched_record_id_flagged() {
        // A replay that reuses the same batch identity but with a different
        // record ID must be flagged as unstable.
        let intents = vec![intent("a", "logs", 1, 1)];
        let results = ok(&intents);
        let deliveries = vec![
            stamped_delivery("a", "logs", 1, "rid-0"),
            stamped_delivery("a", "logs", 1, "rid-1"),
        ];
        let v = reconcile(7, "b-stamped", RUN, &intents, &results, &deliveries, &[]);
        assert_eq!(v.record_id_unstable, vec!["a/logs/1"]);
    }

    // -- arm-B with redaction (b-redacted), as Observer ships -----------------

    const NESTED: Corpus = Corpus {
        plain_body: false,
        nested_secret: true,
        sparse_fields: false,
    };

    /// What a correct Observer delivers: whole-string redaction plus stamps.
    fn redacted_delivery(corpus: Corpus, signal: &str, seq: u64) -> Delivery {
        let mut v = redact_whole(&expected_content(corpus, 7, RUN, "a", signal, seq));
        let attrs = v["record"]["attributes"].as_array_mut().unwrap();
        attrs.push(json!({"key": record::TRUSTED_TENANT_KEY, "value": {"stringValue": "a"}}));
        attrs.push(json!({"key": record::RECORD_ID_KEY, "value": {"stringValue": "rid"}}));
        Delivery {
            record_id: Some("rid".to_string()),
            ..delivery("a", signal, seq, RUN, v.to_string())
        }
    }

    fn redacted_verdict(corpus: Corpus, records: u64, deliveries: &[Delivery]) -> Verdict {
        let intents = vec![intent("a", "logs", 1, records)];
        let results = ok(&intents);
        super::reconcile(
            7,
            "b-redacted",
            RUN,
            &intents,
            &results,
            deliveries,
            &[],
            corpus,
        )
    }

    #[test]
    fn b_redacted_accepts_redacted_content_and_catches_planted_loss() {
        for corpus in [Corpus::default(), NESTED] {
            let mut all = vec![
                redacted_delivery(corpus, "logs", 1),
                redacted_delivery(corpus, "logs", 2),
            ];
            let v = redacted_verdict(corpus, 2, &all);
            assert!(v.corrupt.is_empty(), "{v:?}");
            assert!(v.redaction_breach.is_empty(), "{v:?}");
            assert!(v.a3_transform_mismatch.is_empty(), "{v:?}");
            assert!(v.acked_missing.is_empty(), "{v:?}");
            all.pop();
            let v = redacted_verdict(corpus, 2, &all);
            assert_eq!(v.acked_missing, vec!["a/logs/2"]);
        }
    }

    #[test]
    fn b_redacted_flags_a_secret_that_survived() {
        // Unredacted content: both the breach and the content mismatch.
        let mut d = redacted_delivery(NESTED, "logs", 1);
        d.content = d.content.replacen("[REDACTED]", record::NESTED_CANARY, 1);
        let v = redacted_verdict(NESTED, 1, &[d]);
        assert_eq!(v.redaction_breach, vec!["a/logs/1"]);
        assert_eq!(v.corrupt, vec!["a/logs/1"]);
    }

    #[test]
    fn a3_keeps_a_nested_secret_and_that_is_not_corruption() {
        // A3 masks matches in the body, attributes and resource, and leaves the
        // nested value: what the Collector's processor is documented to do.
        let secret = record::secret(7, "a", "logs", 1);
        let mut v: Json = expected_content(NESTED, 7, RUN, "a", "logs", 1);
        v = mask_a3(&v, &secret, record::RESOURCE_CANARY);
        let attrs = v["record"]["attributes"].as_array_mut().unwrap();
        attrs.push(json!({"key": record::TRUSTED_TENANT_KEY, "value": {"stringValue": "a"}}));
        attrs.push(json!({"key": record::RECORD_ID_KEY, "value": {"stringValue": "rid"}}));
        let content = v.to_string();
        assert!(content.contains(record::NESTED_CANARY));
        let intents = vec![intent("a", "logs", 1, 1)];
        let results = ok(&intents);
        let deliveries = vec![Delivery {
            record_id: Some("rid".to_string()),
            ..delivery("a", "logs", 1, RUN, content)
        }];
        let v = super::reconcile(7, "a3", RUN, &intents, &results, &deliveries, &[], NESTED);
        assert!(v.corrupt.is_empty(), "{v:?}");
        assert!(v.redaction_breach.is_empty(), "{v:?}");
    }

    #[test]
    fn a_plain_body_carries_no_secret_and_keeps_its_size() {
        let plain = Corpus {
            plain_body: true,
            nested_secret: false,
            sparse_fields: false,
        };
        for seq in 1..=4u64 {
            let body = expected_content(plain, 7, RUN, "a", "logs", seq)["record"]["body"]
                ["stringValue"]
                .as_str()
                .unwrap()
                .to_string();
            assert!(!body.contains(record::SECRET_PREFIX), "{body}");
            assert_eq!(body.len(), record::BODY_SIZES[(seq - 1) as usize]);
        }
    }

    // -- nonzero dropped counts and absent optional fields -------------------

    #[test]
    fn a_lost_or_invented_sparse_field_is_corruption() {
        const SPARSE: Corpus = Corpus {
            plain_body: false,
            nested_secret: false,
            sparse_fields: true,
        };
        // (signal, seq, JSON pointer, value the corpus has, wrong value)
        let cases: [(&str, u64, &str, Json, Json); 9] = [
            (
                "logs",
                1,
                "/record/dropped_attributes_count",
                json!(3),
                json!(0),
            ),
            (
                "logs",
                2,
                "/record/body",
                json!({"empty": true}),
                json!({"stringValue": ""}),
            ),
            (
                "logs",
                3,
                "/record/observed_time_unix_nano",
                json!(0),
                json!(1),
            ),
            (
                "logs",
                4,
                "/record/dropped_attributes_count",
                json!(0),
                json!(1),
            ),
            (
                "traces",
                1,
                "/record/dropped_events_count",
                json!(2),
                json!(0),
            ),
            (
                "traces",
                1,
                "/record/dropped_links_count",
                json!(1),
                json!(0),
            ),
            (
                "traces",
                1,
                "/record/events/0/dropped_attributes_count",
                json!(4),
                json!(0),
            ),
            (
                "traces",
                1,
                "/record/links/0/dropped_attributes_count",
                json!(5),
                json!(0),
            ),
            (
                "traces",
                2,
                "/record/status",
                Json::Null,
                json!({"message": "", "code": 0}),
            ),
        ];
        for (signal, seq, pointer, right, wrong) in cases {
            let intents = vec![intent("a", signal, seq, seq)];
            let results = ok(&intents);
            let check = |content: &Json| {
                let d = delivery("a", signal, seq, RUN, content.to_string());
                super::reconcile(7, "", RUN, &intents, &results, &[d], &[], SPARSE)
            };
            let mut content = expected_content(SPARSE, 7, RUN, "a", signal, seq);
            assert_eq!(content.pointer(pointer), Some(&right), "{pointer}");
            // The unstamped arm also checks the canaries, which stay present.
            assert!(check(&content).corrupt.is_empty(), "{signal}/{seq}");
            *content.pointer_mut(pointer).unwrap() = wrong;
            assert_eq!(
                check(&content).corrupt,
                vec![format!("a/{signal}/{seq}")],
                "{pointer}"
            );
        }
    }
}
