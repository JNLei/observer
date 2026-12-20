//! Reconciler: compares the generator's intent/result ledger against what the
//! durable sink actually stored, producing a JSON verdict that separates
//! partial, reject and ambiguous outcomes and flags every loss, duplicate,
//! corruption, missing-parent and stranded record. Deterministic: the expected
//! record is regenerated from `(seed, signal, seq, tenant)` rather than trusted
//! from a stored digest.

use crate::record;
use serde::Serialize;
use serde_json::{json, Value as Json};
use std::collections::{HashMap, HashSet};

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
    pub content: String,
}

#[derive(Debug, Default, Serialize)]
pub struct Verdict {
    pub seed: u64,
    pub arm: String,
    pub acked_missing: Vec<String>,
    pub rejected_present: Vec<String>,
    pub unknown_present: Vec<String>,
    pub unknown_absent: Vec<String>,
    pub duplicate_deliveries: Vec<String>,
    pub corrupt: Vec<String>,
    pub missing_parent: Vec<String>,
    pub stranded: Vec<String>,
    pub redaction_breach: Vec<String>,
    pub delivered_count: usize,
    pub intent_record_count: usize,
    pub rejected_by_sink_rule: usize,
    pub ledger_outcomes: std::collections::BTreeMap<String, usize>,
    pub ledger_http_statuses: std::collections::BTreeMap<String, usize>,
    pub ledger_rejected_total: usize,
}

fn key(t: &str, s: &str, seq: u64) -> String {
    format!("{t}/{s}/{seq}")
}

fn expected_content(seed: u64, tenant: &str, signal: &str, seq: u64) -> Json {
    if signal == "logs" {
        record::canonical_log(&record::gen_log(seed, tenant, seq))
    } else {
        record::canonical_span(&record::gen_span(seed, tenant, seq))
    }
}

/// Normalize a record for comparison: replace the secret value with a fixed
/// sentinel (it is legitimately redacted in arm A3) and drop the redaction
/// processor's own `redaction.masked.*` metadata attributes.
fn normalize(v: &Json) -> Json {
    match v {
        Json::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, val) in map {
                if k == record::SECRET_KEY {
                    out.insert(k.clone(), json!({"stringValue": "<redacted>"}));
                } else if !k.starts_with("redaction.masked.") {
                    out.insert(k.clone(), normalize(val));
                }
            }
            Json::Object(out)
        }
        Json::Array(arr) => Json::Array(arr.iter().map(normalize).collect()),
        other => other.clone(),
    }
}

fn parsed(content: &str) -> Option<Json> {
    serde_json::from_str(content).ok()
}

pub fn reconcile(
    seed: u64,
    arm: &str,
    reject_modulus: u64,
    intents: &[Intent],
    results: &[ResultLine],
    deliveries: &[Delivery],
) -> Verdict {
    let mut v = Verdict {
        seed,
        arm: arm.to_string(),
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

    // delivered multiset + membership.
    let mut delivered_count: HashMap<(String, String, u64), usize> = HashMap::new();
    for d in deliveries {
        *delivered_count
            .entry((d.tenant.clone(), d.signal.clone(), d.seq))
            .or_insert(0) += 1;
    }
    v.delivered_count = deliveries.len();

    // All (tenant, signal, seq) that any intent covers.
    let mut intended: HashSet<(String, String, u64)> = HashSet::new();
    let mut expected_present: HashSet<(String, String, u64)> = HashSet::new();

    let mut classify = |tenant: &str, signal: &str, seq: u64, outcome: &str, v: &mut Verdict| {
        intended.insert((tenant.to_string(), signal.to_string(), seq));
        let delivered =
            delivered_count.contains_key(&(tenant.to_string(), signal.to_string(), seq));
        match outcome {
            "success" => {
                let sink_rejected = reject_modulus > 0 && seq.is_multiple_of(reject_modulus);
                if sink_rejected {
                    v.rejected_by_sink_rule += 1;
                    if delivered {
                        v.rejected_present.push(key(tenant, signal, seq));
                    }
                } else {
                    expected_present.insert((tenant.to_string(), signal.to_string(), seq));
                    if !delivered {
                        v.acked_missing.push(key(tenant, signal, seq));
                    }
                }
            }
            "reject" => {
                if delivered {
                    v.rejected_present.push(key(tenant, signal, seq));
                }
            }
            _ => {
                if delivered {
                    v.unknown_present.push(key(tenant, signal, seq));
                } else {
                    v.unknown_absent.push(key(tenant, signal, seq));
                }
            }
        }
    };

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
            classify(&intent.tenant, &intent.signal, seq, outcome, &mut v);
        }
    }

    // Per-delivery checks: duplicates, corruption, redaction, parents, stranded.
    let mut dup_seen: HashSet<(String, String, u64)> = HashSet::new();
    let mut corrupt_seen: HashSet<(String, String, u64)> = HashSet::new();
    let mut missing_parent_seen: HashSet<(String, String, u64)> = HashSet::new();
    for d in deliveries {
        let id = (d.tenant.clone(), d.signal.clone(), d.seq);
        if !intended.contains(&id) {
            v.stranded.push(key(&d.tenant, &d.signal, d.seq));
            continue;
        }
        if delivered_count.get(&id).copied().unwrap_or(0) > 1 && dup_seen.insert(id.clone()) {
            v.duplicate_deliveries
                .push(key(&d.tenant, &d.signal, d.seq));
        }
        let expected = expected_content(seed, &d.tenant, &d.signal, d.seq);
        let expected_stripped = normalize(&expected);
        let stored = parsed(&d.content);
        let stored_stripped = stored.as_ref().map(normalize);
        let raw_secret = record::secret(seed, &d.tenant, &d.signal, d.seq);
        let is_a3 = arm == "a3";
        let corrupt = match (&stored_stripped, &stored) {
            (Some(s), Some(_)) => *s != expected_stripped,
            (None, _) => true,
            (_, None) => true,
        };
        if is_a3 {
            if stored
                .as_ref()
                .is_some_and(|s| s.to_string().contains(&raw_secret))
            {
                v.redaction_breach.push(key(&d.tenant, &d.signal, d.seq));
            }
        } else if !d.content.contains(&raw_secret) {
            // Secret was altered or dropped outside the A3 arm.
            v.corrupt.push(key(&d.tenant, &d.signal, d.seq));
            corrupt_seen.insert(id.clone());
        }
        if corrupt && corrupt_seen.insert(id.clone()) {
            v.corrupt.push(key(&d.tenant, &d.signal, d.seq));
        }
    }

    // Parent checks for delivered spans.
    for d in deliveries {
        if d.signal != "traces" {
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

    v.acked_missing.sort();
    v.acked_missing.dedup();
    v.rejected_present.sort();
    v.rejected_present.dedup();
    v.unknown_present.sort();
    v.unknown_present.dedup();
    v.unknown_absent.sort();
    v.unknown_absent.dedup();
    v.duplicate_deliveries.sort();
    v.duplicate_deliveries.dedup();
    v.corrupt.sort();
    v.corrupt.dedup();
    v.missing_parent.sort();
    v.missing_parent.dedup();
    v.stranded.sort();
    v.stranded.dedup();
    v.redaction_breach.sort();
    v.redaction_breach.dedup();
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
fn delivery(tenant: &str, signal: &str, seq: u64, content: String) -> Delivery {
    Delivery {
        tenant: tenant.to_string(),
        signal: signal.to_string(),
        seq,
        content,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn intent(tenant: &str, signal: &str, first: u64, last: u64) -> Intent {
        Intent {
            tenant: tenant.into(),
            signal: signal.into(),
            first_seq: first,
            last_seq: last,
        }
    }

    fn correct_content(seed: u64, tenant: &str, signal: &str, seq: u64) -> String {
        expected_content(seed, tenant, signal, seq).to_string()
    }

    fn ok(intents: &[Intent]) -> Vec<ResultLine> {
        intents
            .iter()
            .map(|i| result_for(i, "success", 200))
            .collect()
    }

    #[test]
    fn detects_acked_missing() {
        let intents = vec![intent("a", "logs", 1, 3)];
        let results = ok(&intents);
        // Deliver seq 1 and 3, but not 2.
        let deliveries = vec![
            delivery("a", "logs", 1, correct_content(7, "a", "logs", 1)),
            delivery("a", "logs", 3, correct_content(7, "a", "logs", 3)),
        ];
        let v = reconcile(7, "a1", 0, &intents, &results, &deliveries);
        assert_eq!(v.acked_missing, vec!["a/logs/2"]);
        assert!(v.corrupt.is_empty());
    }

    #[test]
    fn detects_duplicate() {
        let intents = vec![intent("a", "logs", 1, 2)];
        let results = ok(&intents);
        let deliveries = vec![
            delivery("a", "logs", 1, correct_content(7, "a", "logs", 1)),
            delivery("a", "logs", 1, correct_content(7, "a", "logs", 1)),
            delivery("a", "logs", 2, correct_content(7, "a", "logs", 2)),
        ];
        let v = reconcile(7, "a1", 0, &intents, &results, &deliveries);
        assert_eq!(v.duplicate_deliveries, vec!["a/logs/1"]);
        assert!(v.acked_missing.is_empty());
    }

    #[test]
    fn detects_corruption() {
        let intents = vec![intent("a", "logs", 1, 1)];
        let results = ok(&intents);
        let mut content = correct_content(7, "a", "logs", 1);
        // Flip a field that is not the secret.
        content = content.replace("\"flags\":257", "\"flags\":999");
        let deliveries = vec![delivery("a", "logs", 1, content)];
        let v = reconcile(7, "a1", 0, &intents, &results, &deliveries);
        assert_eq!(v.corrupt, vec!["a/logs/1"]);
    }

    #[test]
    fn detects_wrong_parent() {
        // A span whose parent_span_id is altered must be flagged corrupt.
        let intents = vec![intent("a", "traces", 1, 2)];
        let results = ok(&intents);
        let good = correct_content(7, "a", "traces", 1);
        let mut bad = correct_content(7, "a", "traces", 2);
        bad = bad.replace("\"parent_span_id\":\"", "\"parent_span_id\":\"00");
        let deliveries = vec![
            delivery("a", "traces", 1, good),
            delivery("a", "traces", 2, bad),
        ];
        let v = reconcile(7, "a1", 0, &intents, &results, &deliveries);
        assert!(v.corrupt.contains(&"a/traces/2".to_string()));
    }

    #[test]
    fn detects_missing_parent() {
        // Root (seq 1) is delivered but its child (seq 2) is missing its parent.
        let intents = vec![intent("a", "traces", 1, 2)];
        let results = ok(&intents);
        // Child delivered, parent absent.
        let deliveries = vec![delivery(
            "a",
            "traces",
            2,
            correct_content(7, "a", "traces", 2),
        )];
        let v = reconcile(7, "a1", 0, &intents, &results, &deliveries);
        assert_eq!(v.missing_parent, vec!["a/traces/2"]);
        assert_eq!(v.acked_missing, vec!["a/traces/1"]);
    }

    #[test]
    fn detects_stranded_and_rejected_present() {
        let intents = vec![intent("a", "logs", 1, 2)];
        // Outcome reject for the whole attempt: nothing should be stored.
        let results = vec![result_for(&intents[0], "reject", 400)];
        let deliveries = vec![
            delivery("a", "logs", 1, correct_content(7, "a", "logs", 1)),
            // A record no intent ever covered.
            delivery("a", "logs", 99, correct_content(7, "a", "logs", 99)),
        ];
        let v = reconcile(7, "a1", 0, &intents, &results, &deliveries);
        assert_eq!(v.rejected_present, vec!["a/logs/1"]);
        assert_eq!(v.stranded, vec!["a/logs/99"]);
    }

    #[test]
    fn detects_unknown_outcomes() {
        let intents = vec![intent("a", "logs", 1, 2)];
        let results = vec![result_for(&intents[0], "unknown", 503)];
        let deliveries = vec![delivery("a", "logs", 1, correct_content(7, "a", "logs", 1))];
        let v = reconcile(7, "a1", 0, &intents, &results, &deliveries);
        assert_eq!(v.unknown_present, vec!["a/logs/1"]);
        assert_eq!(v.unknown_absent, vec!["a/logs/2"]);
    }

    #[test]
    fn partial_rejects_by_modulus() {
        // Sink partial mode rejects seq % 3 == 0.
        let intents = vec![intent("a", "logs", 1, 4)];
        let results = ok(&intents);
        // Deliver only the accepted seqs (1,2,4).
        let deliveries = vec![
            delivery("a", "logs", 1, correct_content(7, "a", "logs", 1)),
            delivery("a", "logs", 2, correct_content(7, "a", "logs", 2)),
            delivery("a", "logs", 4, correct_content(7, "a", "logs", 4)),
        ];
        let v = reconcile(7, "a1", 3, &intents, &results, &deliveries);
        assert!(
            v.acked_missing.is_empty(),
            "accepted seqs must not be missing: {:?}",
            v.acked_missing
        );
        assert_eq!(v.rejected_by_sink_rule, 1);
        assert!(v.rejected_present.is_empty());
    }

    #[test]
    fn a3_redaction_breach_detected() {
        let intents = vec![intent("a", "logs", 1, 1)];
        let results = ok(&intents);
        // Raw secret present: redaction did not happen before persistence.
        let deliveries = vec![delivery("a", "logs", 1, correct_content(7, "a", "logs", 1))];
        let v = reconcile(7, "a3", 0, &intents, &results, &deliveries);
        assert_eq!(v.redaction_breach, vec!["a/logs/1"]);
    }
}
