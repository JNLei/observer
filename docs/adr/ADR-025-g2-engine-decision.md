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
- TEST-064 compares layouts within ClickHouse, under unmatched memory caps at
  32M rows. The OpenObserve run is unscored. No license review has been done.

## Proposed decision

Select no engine yet. Keep the adapter contract, and treat every store as a
trial candidate. This records the present state and needs the owner's answer;
it supersedes nothing.

## Owner choices

Numbers refer to
[Choices for the owner](../implementation/p2-g2-evidence.md#choices-for-the-owner).
All are unanswered.

| # | Question | Owner's answer |
| --- | --- | --- |
| 1 | Logs engine | — |
| 2 | Spans engine | — |
| 3 | Metrics engine | — |
| 4 | Metrics peer for P4 | — |
| 5 | Durability bar before a selection | — |
| 6 | Qualified TEST-011 for the P2 exit | — |
| 7 | Next ClickHouse layout evidence | — |
| 8 | License review scope | — |
| 9 | OpenObserve peer pin | — |

## Consequences while open

- No production store dependency is adopted and `backend/observe` is unchanged.
- M3 authorization remains a prerequisite for production integration.
- TEST-038 stays a separate, unresolved P2 exit; this ADR does not address it.
- P2 is not complete.

## Validation

TEST-064: run, layouts only. TEST-011: qualified, not marked met; none for
metrics. TEST-038 and TEST-067: NOT RUN.
