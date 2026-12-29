# ADR-025 — G2: log, span and metric engines

**Status:** PROPOSED (draft for the owner). **No decision is made. No engine is
selected. G2 is open.**

## Context

G2 (spec §31.3) asks the owner to choose log, span and metric engines, with a
license review, after TEST-064. Its current default is "none selected".
REQ-026, ADR-007, ADR-013 and ADR-A8 keep the engines deferred until workload
and operational evaluation. [ADR-020](ADR-020-storage-candidate-gate.md), which
stays PROPOSED, names the candidates to prototype.

The evidence, its limits and the options are in the
[G2 evidence pack](../implementation/p2-g2-evidence.md). In short:

- **Logs:** ClickHouse and Loki adapters pass the shared suite; ClickHouse
  durability is unverified and Loki configures no sync before reply.
- **Spans:** ClickHouse and VictoriaTraces; VictoriaTraces only with a
  trial-only flush barrier that is not viable for real ingestion.
- **Metrics:** no evidence.
- A later process-crash trial and the open durability and license choices are in
  the [decision brief](../implementation/p2-durability-license.md) (unanswered).
- TEST-064 compares layouts within ClickHouse, under unmatched memory caps at
  32M rows. The OpenObserve run is unscored. No license review has been done.

## Proposed decision

Answer **select none** to each of G2-L, G2-S and G2-M, the same default as the
[evidence pack](../implementation/p2-g2-evidence.md#choices-for-the-owner).
Accepting this defers the engine choice and supersedes nothing. **G2 stays
open**: it does not meet the P2 exit "G2 decided by the owner and recorded in an
ADR", and P2 does not complete under the current scope.

For metrics, G2 is a P2 exit (spec §31.2, §31.3) while metrics evidence is
planned in P4, so waiting keeps G2 and P2 open until then, unless evidence is
gathered earlier or the owner approves a change to the exit. Spec §30.2 and
[ADR-022](ADR-022-peer-matching-gate.md) place the metrics peer choice at G2,
separate from the later G4 gate before a scored run. Any move or split is a
proposal needing owner approval; this ADR makes none and changes no exit
criterion.

## Owner answers

IDs, options and defaults are in
[Choices for the owner](../implementation/p2-g2-evidence.md#choices-for-the-owner).
All are unanswered.

### Engine decisions (G2)

| ID | Signal | Owner's answer |
| --- | --- | --- |
| G2-L | Logs | — |
| G2-S | Spans | — |
| G2-M | Metrics | — |

### Follow-ups (none decides an engine)

| ID | Question | Owner's answer |
| --- | --- | --- |
| F1 | Metrics within the P2 exit (process) | — |
| F2 | When the metrics peer is named (peer) | — |
| F3 | OpenObserve artifact expiry (peer) | — |
| F4 | Durability bar before a selection (evidence) | — |
| F5 | Next ClickHouse layout evidence (evidence) | — |
| F6 | Qualified TEST-011 for the P2 exit (process) | — |
| F7 | License review scope (license) | — |

## Consequences while open

- No production store dependency is adopted and `backend/observe` is unchanged.
- M3 authorization remains a prerequisite for production integration.
- TEST-038 stays a separate, unresolved P2 exit; this ADR does not address it.
- P2 is not complete.

## Validation

TEST-064: run, layouts only. TEST-011: qualified, not marked met; none for
metrics. TEST-038 and TEST-067: NOT RUN.
