# ADR-021 — Investigation API

**Status:** PROPOSED (documentation only; nothing implemented).

## Context

*Source:* Grafana Cloud Investigations tests hypotheses across signals and cites
outputs or panels, but excludes self-managed Grafana
([docs](https://grafana.com/docs/grafana-cloud/platform/grafana-assistant/platform/investigation/)).
Langfuse MCP v4 groups metrics, pages compact summaries with cursors, and selects
fields within explicit windows ([reference](https://mcp.reference.langfuse.com/)).

## Decision

Provide a small read-only investigation API that aggregates and compares first
and returns raw records last, over all signals (REQ-045). HTTP is the base API;
MCP is a thin wrapper with no extra rights. Draft operations: `describe_scope`,
`aggregate`, `compare`, `search`, `sample_failures`, `get_trace` (skeleton first),
`get_record` (selected redacted fields, content needs its own permission),
`get_changes`, `get_related`.

Every response carries the normalized query, requested and effective window,
snapshot position, watermark, matched/scanned/returned counts, sampling and
truncation flags, limitations, remaining budget, source IDs and evidence
references. The server enforces time range, scan bytes, rows, response bytes,
deadline and concurrency; the agent runtime counts tokens. Pagination orders by
event time then record ID, pins a snapshot of the `indexed` (or `queryable`)
position per partition and excludes rows above it, rechecks permission per page,
and reports rows removed by retention or deletion. Ranking uses plain rate,
error-share and quantile differences with a minimum sample and says "changed",
never "caused". Links carry a method; time-only links are labelled hypotheses.
Evaluations and feedback use a separate permission and endpoint and never change
telemetry. Routine alerts read the metrics store directly and never depend on
this API or a model.

## Alternatives

- **Return raw records first:** rejected in favor of summary-first to bound token
  and scan cost; raw access remains available via `search`/`get_record`.
- **Stored relationship table:** deferred until the Section 30 ablation shows a
  benefit over query-time joins.

## Consequences

- Bounded, evidence-backed investigation; stable pagination fixes the v0.3
  equal-timestamp gap; time-only joins are never presented as exact.

## Supersedes

Refines ADR-011, ADR-012, ADR-EVID-01, ADR-CTX-01.

## Validation

TEST-065 (investigation API). All NOT RUN.

## Owner decision needed

G3 (public evidence schema) after two adapters pass.
