# ADR-017 — Durable ingest log

**Status:** PROPOSED (documentation only; nothing implemented).

## Context

CURRENT (v0.3, unmerged) commits `admit`, `begin_send` and `finish` through one
mutex-held SQLite connection, three serialized commits per request, and ACKs
only after Loki 204 plus local settlement. Store latency and outages therefore
become producer latency and errors. The spool is sized in bytes, not against a
published rate. Lost replies leak the log charge until the peer PID exits and
the trace charge for the process lifetime. A producer retry gets new record IDs,
so counts can inflate without a
signal. Traces have no local durability.

## Decision

Put one durable ingest log between admission and every store, and acknowledge
the producer only after that log's synced commit (REQ-042). Index asynchronously
into typed, query-oriented stores and publish indexing progress. One writer per
partition combines waiting requests into one group commit and one sync, which
replaces all three v0.3 commits; consumer progress is a periodic checkpoint, not
a per-request transaction. On sync failure, fault the partition and refuse new
writes; never retry a failed sync and then report success.

Durability classes: `local_sync` (survives process crash/restart; power loss only
after the target filesystem and disk are tested; does not survive disk or node
loss) and `replicated_quorum` (survives loss of a minority of replicas). The
single-node default is `local_sync`; node-loss protection is deferred to G1b.
No class acknowledges from memory.

## Alternatives

- **Collector direct to store (N0):** simpler, but *Source:* Collector queues are
  bounded, lose data on overflow or retry expiry, and prove neither backend commit
  nor visibility ([Collector resiliency](https://opentelemetry.io/docs/collector/resiliency/)).
  Retained as the TEST-059 baseline; the owned log is dropped if N0 gives equal
  guarantees at lower cost.
- **Kafka-class replicated log:** considered when node loss must be survived (G1b),
  not first.

## Consequences

- One meaning for success, independent of query-store availability.
- Per-tenant redaction before persistence; backlog signals agents can read.
- A query right after 200 can miss the record; clients check `indexed`.

## Supersedes

Refines I4, REC-01, REC-05. If the unmerged v0.3 slice lands on `main`, supersedes
its Loki-204 ACK rule and answers its proposed trace custody. Does not affect
`main` until then; the unmerged branch is unchanged.

## Validation

TEST-056 (commit truth), TEST-057 (throughput), TEST-058 (store outage),
TEST-060 (positions), TEST-061 (duplicates), TEST-066 (slot recovery). All NOT RUN.

## Owner decision needed

G1a (SQLite group commit vs segments), G1b (replicated log for node loss),
and whether single-node `local_sync` suffices for the first release. These are
OPEN; no choice is made here.
