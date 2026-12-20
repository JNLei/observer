# OTLP/HTTP intake (P1 I3a)

Local-only authenticated OTLP/HTTP intake of logs and spans through the I2
durable ingest log (`local_sync`), with correct client responses. Implemented
in `backend/observe`. Reviewed base: `91bd38bf9d909143e8e4a8a3fbc6e971df315d57`.

## Scope and non-goals

**In scope (I3a):** authority, admission, bounded OTLP decode (protobuf + JSON),
capture/redaction, durable commit to per-signal logs, and OTLP
success/partial/4xx/429/503 replies.

**Explicitly not here (I3b/I4):** no consumer, no sink, no real adapter, no
delivery loop, no positions/watermarks status API, no replay or checkpoint
driving. A `200` means *durably committed to the local ingest log*, **never**
indexed, queryable or delivered. There is no searchability and no delivery in
this increment, so "committed" and "searchable" are never conflated.

## Trust boundary

Tenant, credential and capture-policy version come only from the authority,
resolved from the hashed bearer. No header, resource attribute, record
attribute or `x-scope-orgid` value selects a tenant; client-supplied
`observer.tenant`/`bench.tenant` attributes are ignored (and redacted if they
carry a blocked value).

## Admission order (spec §27.2)

```
connection bound → content-type/encoding check → compressed-body bound →
authenticate → reserve decode budget → bounded decode → redact + capture →
validate → reserve tenant/global in-flight bytes → durable commit → reply
```

Fail-closed everywhere: undecodable bodies, deep nests, oversized field/record
counts and unhandled shapes are refused before allocation (`protobuf_budget` /
`json_budget` walk the wire first). A gzip bomb, slow body, oversized body or
deep nest is bounded while another tenant progresses.

## Capture and redaction (metadata-only default)

Two transforms run before any persistence:

1. **Redaction** (always): every string value — log bodies, attribute values
   (nested `ArrayValue`/`KvlistValue` included), span names, status messages,
   event/link details, exception messages — is replaced with a constant marker
   when it contains a configured blocked substring (default `p1-secret-`). This
   closes the nested map/array gap the A3 exercise demonstrated.
2. **Capture** (metadata-only default): content is withheld — resource/scope
   entities and schema URLs are dropped, bodies/attributes/names/events/links/
   status messages are cleared — and the record is marked `Withheld`. Full
   capture is the explicit opt-in that retains typed content (still redacted),
   marking a record `Redacted` if anything was replaced. `Captured` otherwise.

Per-record capture status and the rejected count ride in a versioned
`stored::StoredBatch` envelope committed as the ingest-log payload. Record IDs
are derived `batch_id + ordinal` (batch id assigned by the log before commit),
so replay is stable. `flags` keep all 32 bits; absent is never conflated with
zero. No secret reaches the database, WAL, or any diagnostic output.

## Responses

| Condition | Response |
| --- | --- |
| All records committed | 200, no partial block |
| Some records invalid | 200 with per-signal rejected count |
| Malformed / bad encoding / bad media | 400 / 415, nothing committed |
| Unknown, malformed or revoked bearer; wrong action | 401 / 403, nothing committed |
| Compressed or decoded over limit; too many records | 413 |
| Tenant admission or retained-byte quota | 429 + `Retry-After` |
| Global admission, capacity, I/O, overload, fault, ambiguous commit | 503 + `Retry-After` |

Rejected records are never retried; a 429/503 honours `Retry-After`. A commit
whose reply is lost is durable-but-unacknowledged (surfaced on reopen), never
claimed as exactly-once.

## Revocation

`revoke` sets `revoked_at` (never deletes), so already-committed batches stay
attributable. It then takes both signal logs' revoke barriers (the I2
shared/exclusive lock), so once it returns no new batch from that credential
can commit (the `CommitGuard` recheck is the commit-time second gate), and the
committed batches are `hold`-marked and preserved across restart.

## Defaults (PROPOSED, reversible)

Compressed 4 MiB, decoded 16 MiB, 4 decoders, 32 connections, 256 records /
4096 fields / depth 32 per request; per-tenant retained quota 64 MiB, global
256 MiB; per-tenant admission 16 requests / 32 MiB, global 64 requests /
128 MiB. All configurable via `Config`.

## Backlog

- I3b: sink consumer (adapter write path, adapter error classes).
- I4: async consumer, checkpoint/replay, holds, quarantine, positions
  (`committed`/`indexed`/`queryable`), orphan budget, fairness.
- Detached payloads (large values), per TEST-063, are not implemented.

## Tests (local-only, synthetic fixtures)

`backend/observe/tests/` plus unit tests in `capture`/`stored`. All use
loopback sockets, disposable 0o700 temp dirs and owned child processes; no
host fault injection, disk fill, real data or untrusted network exposure.

- `intake.rs` — TEST-030 response meanings, unauthorized never stored,
  TEST-043 tenant-from-authority (not client attributes), partial success.
- `redaction.rs` — nested canary never in DB/WAL, capture status, metadata-only
  withholding (logs and spans).
- `durability.rs` — TEST-056 receiver-side: HTTP → log → SIGKILL after ACK →
  reopen byte-exact; error replies carry no payload.
- `revocation.rs` — revoke holds committed and blocks new; survives restart.
- `limits.rs` — TEST-051 gzip bomb / oversized / record limit; tenant quota 429
  vs global pressure 503; noisy tenant does not exhaust another's budget.

**Outstanding (I3b/I4):** sink-specific TEST-056 delivery-side cases, TEST-058
(store outage/backlog drain), TEST-060/061 (positions/duplicates), TEST-057
throughput. `TEST-057` must additionally account for I2's separate maintenance
syncs later.

## No claims

`local_sync` survives process crash/restart only; no node, disk or power-loss
survival is claimed. No throughput, durability or zero-loss claim beyond the
crash test above.
