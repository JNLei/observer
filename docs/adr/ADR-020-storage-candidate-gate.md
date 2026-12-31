# ADR-020 — Storage candidate gate

**Status:** PROPOSED (documentation only; nothing implemented).

## Context

REQ-026, ADR-007, ADR-013 and ADR-A8 leave the physical storage engine deferred
and require workload evaluation before selection. v0.6 records which candidates
to prototype first, without selecting an engine.

## Decision

Prototype these first candidates, compared against the named alternatives:

| Role | First candidate | Compare against |
| --- | --- | --- |
| Logs and spans | ClickHouse-class columnar store | Loki and VictoriaTraces adapters from v0.3, OpenObserve |
| Metrics | An existing Prometheus-compatible engine | Columnar store |
| AI runs, sessions | A projection in the spans store | Separate store |
| Protected payloads | Encrypted files or object store | Inline columns |
| Control and context | SQLite (single node) | PostgreSQL at G1b |

*Source:* the ClickHouse observability schema guide covers typed and materialized
columns, frequent-filter sort keys, incremental aggregates, events and links
([schema design](https://clickhouse.com/docs/guides/use-cases/observability/build-your-own/schema-design)).

Run a layout experiment (TEST-064) before choosing: L1 (order by tenant, service,
time, plus a trace-ID-to-time lookup) versus L2 (same order with Bloom skip
indexes for trace ID and selected attributes), recording bytes scanned, index
size, write amplification, insert rate and p99 latency. The guide's daily-partition
service/span/time/trace ordering is a third layout to include.

Each adapter declares whether success implies visibility, its batch deduplication,
server-side time limit, aggregate support, deletion method and permitted native
query subset (S09). At least two adapters must pass the same tests (TEST-011).

## Alternatives

- **One columnar store for all signals:** simpler cross-signal queries but
  concentrates failure; rejected in favor of separate databases, pools and quotas
  per signal.

## Consequences

- Engine selection is gated on measured layout and adapter evidence, not a
  platform narrative. No engine is selected by this ADR.

## Supersedes

Preserves ADR-007, ADR-013, ADR-A8. No supersession.

## Validation

TEST-064 (storage layout), TEST-011 (vendor independence). All NOT RUN.

## Owner decision needed

G2 (log/span engines, with license review) after TEST-064, and separately G2-M
(metrics engine, with license review) at P4 entry
([ADR-025](ADR-025-g2-engine-decision.md)).
