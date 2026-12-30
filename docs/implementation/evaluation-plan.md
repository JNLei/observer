# Evaluation plan — v0.6 peer and agent gates

This file holds the detailed v0.6 gate procedures so the specification carries
only requirements. The specification sections are authoritative for scope and
status; this file is the operational procedure. Both gates are **direction
CONFIRMED, numbers PROPOSED**, and nothing has been run. No approved margin
exists and no experimental result is claimed.

## 1. Peer throughput gate (Section 30.2, TEST-067)

1. Same machine type, total resources, corpus, retention, query mix and typed
   fields for both stacks. Count every Observer process and its store.
2. Matched durability: peer sync enabled. Also report the peer's defaults,
   clearly labelled.
3. Find the highest rate with stable backlog through at least one full
   compaction cycle.
4. Count **unique, correct, searchable** records or complete LLM runs per second,
   not accepted requests.
5. Run at least five pairs in random order, plus peer-against-itself runs to
   choose the number of pairs.

Proposed pass condition: lower 95% bound of the paired throughput ratio at least
1.00 and median at least 1.00; a lower bound below 1.00 is fail or inconclusive,
never pass. Peer-against-itself noise is used only to choose the number of pairs,
never as a discount. Matched latency objectives (ACK, first search and full
reconstruction at p50/p95/p99) are derived from the pinned peer's measured
p50/p95/p99 at the same offered load, predeclared before any scored run, and met;
there is no approved tail tolerance. No unexplained loss
and no lost field. Full ingest throughput parity is required; no weakening via
tolerances.

Peers: OpenObserve for logs and spans, Langfuse for LLM runs, a metrics engine
chosen at G2-M (P4 entry); plus N0 (Collector direct to the same store).

For OpenObserve, use the reported run totals (about 95k/s) only as context; do
not combine the storage run and the speed run for a rate. The about 883 B/document
figure is from a separate storage run.

## 2. Agent-effectiveness gate (Section 30.3, TEST-068)

- **Controls:** same model version, prompt frame, incident data, redaction, total
  budget and tuning effort. Arm C gets competent native query tools and
  documentation over the same retained data. Freeze everything before opening the
  held-out set.
- **Arms:** C; O0; O1; O2; O3; O3-minus-X (indexes, relationships, guided
  retrieval, one at a time). Keep per-call deadline and scan budget equal.
- **Incidents:** deploy regressions, dependency failures, resource exhaustion,
  configuration errors, data-dependent faults, LLM tool/retrieval/prompt faults;
  plus no-fault cases, misleading deploys, missing/sampled data, active backlog,
  conflicting duplicates and injected instructions. Hold out whole fault types
  and services.
- **Scoring:** supported solve (primary), evidence validity, abstention, false
  accusation, tokens per solve (all tokens, split input/cached/output), effort.
  Structured answers scored by code; free text by blinded human review with
  agreement reported.
- **Statistics:** pair by incident, repeat each arm per incident (the pilot sets
  the count), resample by incident; report paired confidence intervals and
  inconclusive cases. Compute sample size for the non-inferiority design (no
  regression in accuracy, supported solves, evidence validity or false certainty,
  plus a measurable gain) from a pilot, fix the held-out set size before opening
  it, and recompute after the pilot.

Proposed gate: pass only if, under either path, there is no regression in
accuracy, supported solves, citation (evidence) validity or false certainty, and
there is a measurable gain: (a) paired lower bound of supported-solve gain over C
above zero with tokens per solve no worse, or (b) supported solve and evidence
validity no lower than C (each paired lower bound at or above zero) with tokens
per solve at least 30% lower. Both paths require evidence validity no lower than
C and false accusations no higher than C. A supported-solve rate or evidence
validity below baseline does not pass; the 30% token saving is a proposed
threshold, not an approved margin.

The full ablation is several times a two-arm comparison; both need spending
approval (G5).

## 3. Load and component tests (all NOT RUN)

Component tests TEST-056–TEST-066 run after each part is implemented; integrated
and recovery loads (TEST-067) and controlled agent evaluation (TEST-068) follow.
After runnable implementations exist, compare pinned versions, total resources,
durability, fidelity and retention; replay logs, spans and complete LLM runs
separately, then mixed with metrics and agent queries; vary payload tails,
fan-out, concurrency, compression and batching over compactions, stable backlog
and burst recovery; measure unique accepted/recovered/searchable records and
complete runs/s, raw/wire MB/s, and p50/p95/p99 SDK wait, ACK, first search and
complete reconstruction; force lost replies, restarts, disk full, node loss (only
for `replicated_quorum`), late spans, replay and noisy tenants; reconcile IDs,
metric totals, missing context, isolation and deletion. No source establishes a
common ceiling.

## 4. Status

All gates are NOT RUN. There is no approved noise discount, tail tolerance or
agent margin; matched latency objectives and any threshold are predeclared or set
from a pilot before scoring.
