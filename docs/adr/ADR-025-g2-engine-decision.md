# ADR-025 — G2 and G2-M: log, span and metric engines

**Status:** Gate split ACCEPTED (owner approved, Item 19, approval event e1806).
Engine choices PROPOSED (draft for the owner). **No engine is selected. G2 and
G2-M are open.**

## Context

Until the gate split below, G2 (spec §31.3) asked the owner to choose log, span
and metric engines together, with a license review, after TEST-064, as a P2
exit. Metrics evidence is planned in P4, so P2 could not close before then. The
engine default is "none selected".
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

## Accepted decision: gate split

Owner approved (Item 19, approval event e1806):

- **G2** covers the log and span engines only, with license review, after
  TEST-064. It remains a P2 exit.
- **G2-M** is a separate metrics engine decision, with license review, at P4
  entry. The metrics peer (spec §30.2,
  [ADR-022](ADR-022-peer-matching-gate.md)) is chosen there.
- **G4** is still required before any scored peer work, including P4's.

Before G2-M, unscored exploratory metrics candidate and license evidence may be
collected. That work is outside the P2 and P4 exits and does not require G4.
Production metrics implementation follows engine selection at G2-M. Scored peer
work still requires G4.

This answers follow-up F1 (split by signal) and moves the timing in F2 with the
metrics decision. The split selects no engine, and changes no P2 test gate, M3
sequencing, durability or deployment choice, or the audit required before
anything is bundled or distributed
([decision brief](../implementation/p2-durability-license.md#choice-2-how-stores-reach-a-deployment)).

## Proposed engine answers

Answer **select none** to each of G2-L, G2-S and G2-M, the same default as the
[evidence pack](../implementation/p2-g2-evidence.md#choices-for-the-owner).
Accepting this defers the engine choices and supersedes nothing. **G2 stays
open**: it does not meet the P2 exit "G2 decided by the owner and recorded in an
ADR". G2-M stays open and no longer holds P2.

## Owner answers

IDs, options and defaults are in
[Choices for the owner](../implementation/p2-g2-evidence.md#choices-for-the-owner).
All engine answers are unanswered.

### Engine decisions (G2: logs, spans; G2-M: metrics)

| ID | Signal | Owner's answer |
| --- | --- | --- |
| G2-L | Logs | — |
| G2-S | Spans | — |
| G2-M | Metrics | — |

### Follow-ups (none decides an engine)

| ID | Question | Owner's answer |
| --- | --- | --- |
| F1 | Metrics within the P2 exit (process) | Split by signal (e1806) |
| F2 | When the metrics peer is named (peer) | With G2-M, at P4 entry (e1806) |
| F3 | OpenObserve artifact expiry (peer) | — |
| F4 | Durability bar before a selection (evidence) | — |
| F5 | Next ClickHouse layout evidence (evidence) | — |
| F6 | Qualified TEST-011 for the P2 exit (process) | — |
| F7 | License review scope (license) | — |

## Consequences while open

- P2 no longer waits for a metrics decision; its other exits are unchanged.
- No production store dependency is adopted. `backend/observe` gains only a draft read
  path, off by default and without an engine, for a synthetic proof
  ([ADR-026](ADR-026-m3-local-authority.md#amendment-draft-query-for-a-synthetic-proof)).
- M3 authorization remains a prerequisite for production integration.
- TEST-038 is open. It is no longer a P2 exit: it is a P6 exit (owner approval
  e1814, [ADR-024](ADR-024-p1-exit-criteria.md#amendment-test-038-moves-to-p6));
  this ADR does not address it.
- P2 is not complete.

## Validation

TEST-064: run, layouts only. TEST-011: qualified, not marked met; none for
metrics. TEST-038 and TEST-067: NOT RUN.
