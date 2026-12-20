# ADR-022 — Peer-matched throughput and tail gate

**Status:** PROPOSED; direction CONFIRMED (documentation only; nothing implemented).

## Context

REQ-006 asked for "comparable, not universally superior" performance; ADR-008 set
a comparable-performance target. The owner authorized true peer matching as the
direction. *Source:* OpenObserve EE v0.90.3 loaded 2.75B generated Kubernetes
logs in 8.08 h on an r7gd.2xlarge, about 94,500–94,900/s
([benchmark](https://openobserve.ai/blog/elasticsearch-openobserve-benchmarking/));
the about 883 B/document figure is from a separate storage run and the combined
~83 MB/s is illustrative only, not a rate. Langfuse v3 reports hundreds of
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

Proposed pass condition (PROPOSED, no approved margin exists): median paired
ratio at least 1.00, lower 95% bound at least 1 minus peer-against-itself noise
capped at 5%; p95/p99 for ACK, first search and full reconstruction no more than
10% worse than the peer at the same offered load; no unexplained loss and no lost
field. A median of 0.99 fails. Full ingest throughput parity is required; there
is no weakening via tolerances.

Peers: OpenObserve for logs and spans, Langfuse for LLM runs, a metrics engine
chosen at G2; plus N0 (Collector direct to the same store) to expose Observer's
own overhead.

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

G4 (peer pass margins, pinned versions, machine) before any scored run. The 5%
noise cap and 10% tail allowance are proposals, not approved margins.
