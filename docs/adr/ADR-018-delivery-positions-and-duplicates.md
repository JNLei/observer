# ADR-018 — Delivery positions and duplicates

**Status:** PROPOSED (documentation only; nothing implemented).

## Context

CURRENT (v0.3, unmerged) has no cursor, so rows sharing one timestamp can be
unreachable, and producer retries mint new record IDs that inflate counts
without a signal. A watermark cannot prove producers sent everything, that
sampling kept a trace, or that no later event will arrive for a past time.

## Decision

Publish, per tenant, signal and partition: `committed` (last synced position),
`indexed` (highest position below which every record is written or has a recorded
disposition), `queryable` (equals `indexed` only when the adapter proves success
implies visibility), `oldest_unindexed_age`, backlog bytes, drain rate, largest
lateness seen, and counts of rejected, quarantined and duplicate-flagged records
(REQ-043). Coverage stays `unknown` upstream; completeness information is never
discarded as an optional optimization.

Duplicate/conflict rules: replay reuses the pre-commit record ID and collapses by
ID before counting; a stable producer event ID plus revision deduplicates inside
tenant and credential; same ID with different content is a conflict and both are
kept; same trace/span ID with different content or credential keeps both and
reports a conflict (S02); identical logs without an ID keep all, and a whole-batch
match from the same credential is flagged `possible_retry`, never dropped. Rollups
build only from deduplicated rows.

## Alternatives

- **No `possible_retry` flag:** simpler; removed if TEST-061 shows no difference
  in spike misreads with the flag shown versus hidden.

## Consequences

- An agent can distinguish a retry from an error spike; counts do not inflate on
  replay; conflicting submissions remain visible and attributable.

## Supersedes

Refines REC-03, REC-05, D3.

## Validation

TEST-060 (positions), TEST-061 (duplicates). All NOT RUN.

## Owner decision needed

None beyond G1a/G1b (durability scope feeding the watermark semantics).
