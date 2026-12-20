# ADR-019 — Typed signals and payloads

**Status:** PROPOSED (documentation only; nothing implemented).

## Context

CURRENT (v0.3, unmerged) rejects large agent spans (64 KiB / 256 spans per
request, 12 KiB per captured span) and has no deployment/version/service
relationship context, so agents cannot compare across a change.

## Decision

Preserve typed signals end to end and report withheld, truncated or missing
fields (REQ-044). For all records: tenant, verified credential, claimed resource
and scope, original/observed/ingested time, schema URL, dropped counts, capture
status, ingest position. For logs: severity number/text, typed body and
attributes, trace/span ID, flags. For spans: parent, links, kind, start/end,
status, events including exceptions, sampling. For metrics: unit, type,
temporality, monotonic flag, start time, typed value, histogram buckets, resets,
exemplars. For LLM runs: run/session ID, agent, model and prompt versions, tool
calls, retrieval references, usage, cost, evaluation target.

Promote a short versioned list to typed columns (service, environment, version,
deployment, severity, status, operation, duration, trace/span ID, run/session ID,
model, tool, error type); keep other attributes typed but off hot indexes. Run,
user and trace IDs never become metric labels (REQ-017). Absent usage or cost
stays absent, never zero.

Replace the v0.3 slice limits with configurable budgets: 4 MiB compressed and
16 MiB decoded starting proposals, with global pre-auth and per-tenant caps
(S10). A span is never rejected only because one attribute is large; move the
value to the protected payload store and leave its size, a tenant-keyed hash,
capture status and reference on the span. The detached payload is written and
synced in the same durability class as the referencing record before that record
commits and is acknowledged, so a 200 never covers a span whose payload is not
durable; otherwise refuse the request or commit the span with an explicit
withheld/missing status. Orphan payloads are reclaimed by a bounded sweep after a
grace period. A content hash is shown only with content permission, or keyed per
tenant (S01); record the span as withheld without content permission.

## Alternatives

- **Keep fixed slice limits:** rejected because it drops legitimate large agent
  spans and couples admission to a single attribute size.

## Consequences

- Typed, query-oriented stores; correlation via exemplars and IDs, not
  high-cardinality labels. Large payloads are protected and auditable, not lost.

## Supersedes

Refines A1, A2, A7. Replaces the v0.3 (unmerged) slice limits.

## Validation

TEST-062 (fidelity), TEST-063 (payloads), TEST-065 (investigation API). All NOT RUN.

## Owner decision needed

None beyond G6 (capture defaults, retention and deletion times).
