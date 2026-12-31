# ADR-022 — Peer-matched throughput and tail gate

**Status:** PROPOSED; direction CONFIRMED (documentation only; nothing implemented).

## Context

REQ-006 asked for "comparable, not universally superior" performance; ADR-008 set
a comparable-performance target. The owner authorized true peer matching as the
direction. *Source:* OpenObserve EE v0.90.3 loaded 2.75B generated Kubernetes
logs in 8.08 h on an r7gd.2xlarge, about 94,500–94,900/s
([benchmark](https://openobserve.ai/blog/elasticsearch-openobserve-benchmarking/));
the about 883 B/document figure is from a separate storage run and is not
combined with the speed-run rate. Langfuse v3 reports hundreds of
events/s with no matched run throughput
([upgrade guide](https://langfuse.com/self-hosting/upgrade/upgrade-guides/upgrade-v2-to-v3)).
No published ceiling is usable as the gate.

## Decision

Match the selected peer's sustained throughput on a matched profile, with
comparable tail latency, durability and fidelity; a fraction of peer throughput
does not pass (REQ-041). For each signal separately, then mixed: same machine
type, total resources, corpus, retention, query mix and typed fields; matched
durability (peer sync enabled, peer defaults reported and labelled); highest rate
with stable backlog through at least one full compaction cycle; count unique,
correct, searchable records or complete LLM runs per second, not accepted
requests; at least five paired runs in random order plus peer-against-itself
noise runs.

Proposed pass condition (PROPOSED, no approved margin exists): the lower 95%
bound of the paired throughput ratio is at least 1.00 and the median is at least
1.00; a lower bound below 1.00 is fail or inconclusive, never pass.
Peer-against-itself noise is used only to choose the number of pairs, never as a
discount. Matched latency objectives (ACK, first search and full reconstruction
at p50/p95/p99) are derived from the pinned peer's measured p50/p95/p99 at the
same offered load, predeclared before any scored run, and met; there is no
approved tail tolerance. No unexplained loss and no lost field.
Full ingest throughput parity is required; there is no weakening via tolerances.

Peers: OpenObserve for logs and spans, Langfuse for LLM runs, a metrics engine
chosen at G2-M, at P4 entry ([ADR-025](ADR-025-g2-engine-decision.md)); plus N0
(Collector direct to the same store) to expose Observer's own overhead.

## Alternatives

- **Retain the "comparable" wording of ADR-008/REQ-006:** superseded because it
  gives no pass/fail criterion for throughput.

## Consequences

- A concrete, falsifiable throughput gate; matched-durability reporting avoids
  claiming a win from an unmatched peer configuration.

## Supersedes

The performance-target portion of ADR-008 and the acceptance target of REQ-006.
"Not universally superior" and the indexing/retention trade-off are retained.

## Validation

TEST-067 (peer gate). All NOT RUN.

## Owner decision needed

G4 (pinned versions, machine, and the predeclared matched latency objectives)
before any scored run. There is no approved noise discount or tail tolerance.
