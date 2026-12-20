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
   measure noise.

Proposed pass condition: median paired ratio at least 1.00, lower 95% bound at
least 1 minus peer-against-itself noise (capped at 5%); p95/p99 for ACK, first
search and full reconstruction no more than 10% worse than the peer at the same
offered load; no unexplained loss and no lost field. A median of 0.99 fails.
Full ingest throughput parity is required; no weakening via tolerances.

Peers: OpenObserve for logs and spans, Langfuse for LLM runs, a metrics engine
chosen at G2; plus N0 (Collector direct to the same store).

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
- **Statistics:** pair by incident, repeat each arm five times, resample by
  incident; report paired confidence intervals and inconclusive cases. Use a
  10-point margin, start at 100 held-out incidents, recompute after a pilot.

Proposed gate: pass if O3 meets either (a) lower bound of supported-solve gain
over C above zero with tokens per solve no worse, or (b) supported solve within
10 points of C with tokens per solve at least 30% lower; and false accusations
are not higher. A solve rate 10 points lower than baseline does not pass. Require
at least baseline accuracy, supported solves and evidence validity, no worse
false certainty, and a demonstrated benefit.

One hundred incidents, two arms and five repeats are 1,000 runs; the full
ablation is several times that. Both need spending approval (G5).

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

All gates are NOT RUN. Margins (5% noise cap, 10% tail allowance, 10-point agent
margin) are proposals from the architect, not sourced or owner-approved values.
