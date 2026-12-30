# AI-Native Observability Platform

### Architecture Requirements, Boundaries, Evidence and Unified Observability v0.6

Document status: Architecture revision v0.6 (documentation only; nothing implemented)
Last updated: 2026-12-20
Project stage: Architecture baseline selected; Rust-first preferred owned backend; production prototype and storage selection pending; v0.6 mechanisms PROPOSED
Intended readers: Project owner, implementation sessions, maintainers, reviewers, contributors

**v0.6 revision (documentation only):** This revision records agent-first investigation direction, peer-matched throughput and agent-effectiveness gates, an owned durable ingest log design, typed-signal and storage-role requirements, a summary-first investigation API, and the decision gates that separate PROPOSED mechanisms from CONFIRMED directions. Nothing here is implemented and no test, benchmark or load run was performed. Every mechanism and number introduced in this revision is PROPOSED until the owner approves it; the direction-level requirements (REQ-040, REQ-046, REQ-047 and the direction parts of ADR-022 and ADR-023) are CONFIRMED direction only. Sections 27–31 carry the new material, and Section 0 defines the state labels used throughout them.

**v0.5 reconciliation (historical):** This revision incorporates the v0.4 architecture blueprint and the subsequent approved Rust-first/recovery direction. It supersedes v0.3 and the conversation's v0.4 design baseline. Sections 0–20 and their existing requirement/test IDs are retained. Sections 21–25 complete ingestion, canonical execution/evaluation, recovery, language validation, and implementation gates. Markdown is the maintained source; Word is an equivalent reading copy.

**v0.5.1 review amendments:** Three isolated reviewer passes with independent research and subsequent cross-review found zero P0 issues, one conditional P1 confidentiality-composition risk, ten P2 implementation gates and three P3 clarifications. Section 26 contains the authoritative review-derived conformance refinements and TEST-042–TEST-055. These do not reverse previous decisions, choose storage engines, or waive deferred choices. Review results are reasoning-based, not proof of an implemented vulnerability or a successful benchmark.

**Decision summary:** Locked architecture: four planes; complete headless backend; shared authZ; Evidence Contract; A1–A8; D1–D6; I1–I6; recovery responsibilities REC-01–REC-06. Approved preferences: Rust for owned backend, Python for AI workers, TypeScript for the optional UI. Deferred hard choices: build versus integrate storage, exact engines, final schemas, policy engine, license, workload/SLO thresholds, and hybrid connectivity. A production-shaped Rust-versus-Go prototype is a required decision gate. No benchmark results are claimed by this specification.

**Navigation:** Requirements (2); boundaries (3–4); performance (5, 23–24); evidence/context (6–10); decision register (11); unresolved decisions (12, 18, 25); acceptance (13, 23–25); unified AI observability (17); execution/evaluation (19); preservation (20); ingest (21); context and agents (22); peer-review conformance gates (26); v0.6 target design and gates (27–31).

> Authority and change control
> This document is the project-level source of truth for agreed architecture and scope. It separates CONFIRMED decisions from PROPOSED / NOT YET APPROVED designs and DEFERRED implementation choices. An implementation session MUST NOT silently promote a proposed or deferred item to a confirmed requirement. Resolve only the decisions that block the task being implemented; ask the project owner at that point. If an implementation conflicts with a confirmed decision, stop and propose an Architecture Decision Record (ADR) instead of making the change implicitly.

## 0. How to use this document in implementation sessions

1. Read Sections 1–5 before starting architecture-affecting work. Read the relevant subsystem section and the acceptance tests in Section 13. For agent observability/evaluation, also read Sections 17–22. For performance or backend implementation, read Sections 23–25. **For any affected subsystem, also read Section 26 and its TEST-042–TEST-055 gates.** For the v0.6 target design (ingest log, typed signals, investigation API, performance/agent gates, migration), read Sections 27–31.

1. Follow requirements marked CONFIRMED and with IDs REQ-* or decisions ADR-*.

1. Treat items marked PROPOSED as design starting points, not settled external APIs or mandatory technologies.

1. Treat DEFERRED choices as deliberately unresolved. When a specific implementation task truly needs the choice, offer a small number of options, trade-offs, and a recommended default; obtain the owner's decision before locking it in.

1. Do not ask the owner to resolve every deferred item in advance. Do not invent decisions to avoid asking later.

1. Add new architectural decisions to the decision register, with rationale and affected requirements. Keep the document versioned.

1. Preserve API-only operation and authorization invariants even in a local prototype.

1. Do not turn an illustrative code snippet, JSON object, technology example, benchmark number, or proposed service name into a hard requirement without an explicit decision.

Requirement language: MUST = required for architectural compliance; SHOULD = expected unless a documented, justified exception is approved; MAY = optional. Status takes precedence: a PROPOSED MUST describes the proposed design, not an approved binding requirement.

Decision statuses: CONFIRMED / LOCKED (approved architectural responsibility or invariant); PREFERRED (approved implementation direction, subject to the stated validation gate); PROPOSED (concrete representation or default awaiting validation); DEFERRED (hard choice not yet settled); SUPERSEDED (historical decision replaced explicitly); REFERENCE (external example, not a platform requirement). Locked does not mean impossible to revise: a conflicting change requires an explicit ADR. A required acceptance procedure does not imply its numeric threshold has been selected or that it has passed.

State labels (used in the v0.6 sections 27–31 and in the supersession record):

- **CURRENT (main):** what `main` implements today — the health endpoint and the M1 log benchmark trial only.
- **CURRENT (v0.3, unmerged):** behavior at the unmerged `83e410d` (Headless Backend v0.3, branch `origin/codex/headless-backend-v0.3`). It is not on `main`.
- **TARGET:** this revision's design. Nothing in it is implemented.
- **DEFERRED:** a named gate with no choice made.

Evidence labels used in sections 27–31: *Source* (a cited page states it), *Observer recommendation*, and *Hypothesis* (unmeasured). Source claims come from the Researcher brief and were not independently re-opened for this revision.

## 1. Product vision and scope

### 1.1 Vision — CONFIRMED

Create a pure open-source, AI-agent-native observability platform. AI agents are first-class consumers of observability and operational data; the platform should help them investigate what happened, understand service and infrastructure context, test hypotheses, and provide prompt, accurate, evidence-backed insights. The platform must support extensive agent customization and company/project-specific context. It must also retain strong conventional observability operations and deployment/IaC support.

Concise position: Machine-first investigation over reliable, modular observability infrastructure; human interfaces are optional clients, not the backend's reason to exist.

### 1.2 Success criteria — CONFIRMED direction; quantitative thresholds DEFERRED

- An organization can run the complete core backend without deploying the project's default UI.

- Organizations can build their own UI or integrate their own agent using versioned, documented APIs.

- Observability ingestion, storage, raw queries, and conventional alerting remain useful when all LLM/agent components are unavailable.

- Agents can retrieve telemetry and operational context through a coherent contract without being coupled to a single storage engine.

- Every high-level conclusion can be linked to the evidence used, with explicit uncertainty and completeness limits.

- The product supports self-hosted deployment and standard IaC/DevOps workflows.

- Traditional metrics/logs/traces performance matches the selected peer's sustained throughput on a matched profile, with comparable tail latency, durability and fidelity (REQ-041); it is not required to outperform all competitors.

- All core OSS capabilities remain available without an externally hosted control plane.

### 1.3 Explicit non-goals for the initial architecture — CONFIRMED direction

- Do not select a final metrics, logs, or traces backend prematurely.

- Do not require one physical database for all telemetry types.

- Do not require one particular LLM, agent framework, or UI. Owned backend language now has an approved Rust-first preference (Section 24); SDK clients and independent OSS components retain their own languages.

- Do not make the AI runtime responsible for ordinary telemetry ingestion or routine alert evaluation.

- Do not require a commercial or hosted service; possible future enterprise offerings are optional and should not compromise OSS independence.

- Do not treat architectural examples from OpenObserve, Grafana, VictoriaMetrics, Braintrust, and other projects as prescribed implementations or exclusively as competitors. They are reference designs.

## 2. Requirements register

REQ-001–REQ-018 are retained from v0.2. Only the explicitly documented status updates below change their approval state. REQ-019–REQ-026 add approved A1–A8. REQ-027–REQ-039 add the reconciled decisions below.

The REQ IDs are stable references for future tasks. If a requirement changes, change its status in an ADR rather than silently reinterpreting it.

| ID | Requirement | Status | Acceptance implication |
| --- | --- | --- | --- |
| REQ-001 | Pure-OSS-first architecture; complete self-hostable core | CONFIRMED | No hosted service needed for core operation |
| REQ-002 | Agent-native investigation rather than AI bolted onto a dashboard | CONFIRMED | Agent access/context/evidence are first-class APIs |
| REQ-003 | Customizable agents, including organization-owned runtimes | CONFIRMED | Evidence APIs remain usable without built-in agent |
| REQ-004 | Company-specific operational context (services, runbooks, deployments, IaC, changes) | CONFIRMED | Context has defined retrieval and update boundaries |
| REQ-005 | High-quality traditional metrics, logs, traces foundation | CONFIRMED | Separate workload-specific performance evaluation |
| REQ-006 | Comparable, not universally superior, performance versus mature systems | CONFIRMED; acceptance target SUPERSEDED by REQ-041 | "Not universally superior" retained; matched-peer acceptance now REQ-041 |
| REQ-007 | Acceptable cost/retention/completeness trade-off, but agent must not overclaim missing data | CONFIRMED | Preserve limitations and sampling/retention signals |
| REQ-008 | Unified authorization model for humans, service accounts, and AI agents | CONFIRMED | Same resource/action model; backend enforcement |
| REQ-009 | UI and backend independently deployable; UI optional | CONFIRMED | Backend-only conformance tests |
| REQ-010 | Custom company UIs via documented backend API | CONFIRMED | No essential UI-only operations |
| REQ-011 | Conventional Terraform/OpenTofu, IaC, Kubernetes, and deployment workflows retained | CONFIRMED | Declarative management and deployment supported |
| REQ-012 | Data plane may reside in customer infrastructure; future hybrid option should remain possible | CONFIRMED as design flexibility; not a release feature | No mandatory external control-plane dependency |
| REQ-013 | Core telemetry and alerting independent of LLM availability | CONFIRMED | Outage isolation tests |
| REQ-014 | Logical separation between Telemetry, Intelligence, Management/Security and Presentation | CONFIRMED as working boundary | Well-defined ownership and interfaces |
| REQ-015 | Agent can access underlying evidence, not only opaque generated summaries | CONFIRMED direction | Source query, references, completeness available |
| REQ-016 | Authorization must be enforced on actual data access, not only a UI or tool list | CONFIRMED | Query-scope and backend access checks |
| REQ-017 | No high-cardinality IDs as ordinary metric labels | CONFIRMED direction in v0.3 under A5; exact limits DEFERRED | Trace/run IDs through traces, logs, exemplars |
| REQ-018 | Canonical evidence envelope and semantic queries | CONFIRMED contract responsibilities and six principles in v0.3; schemas and specific semantic operations PROPOSED/DEFERRED | Sections 6–9; review exact interfaces before public API freeze |
| REQ-019 | Unified traditional and AI-agent telemetry with canonical correlation | CONFIRMED in v0.3 (A1) | Correlate application, agent, model and tool operations without a separate incompatible trace tree |
| REQ-020 | First-class agent observations, runs and sessions over canonical telemetry | CONFIRMED in v0.3 (A2) | Preserve source identity/provenance and relationships in AI projections |
| REQ-021 | First-class evaluation, feedback, datasets and experiment records | CONFIRMED in v0.3 (A3) | Attach later/versioned judgments without rewriting execution history |
| REQ-022 | Independent asynchronous evaluation service and workers | CONFIRMED in v0.3 (A4) | Evaluation outages/backlogs do not block production responses or telemetry |
| REQ-023 | Separate operational metrics from evaluation-derived quality metrics | CONFIRMED in v0.3 (A5) | Retain canonical evaluation records and bounded metric cardinality |
| REQ-024 | Shared authorization and complete headless evaluation APIs | CONFIRMED in v0.3 (A6) | Use evaluation with external agents and without default UI or hosted control |
| REQ-025 | Policy-controlled content capture, privacy and provenance | CONFIRMED in v0.3 (A7) | Protect payload access/egress and surface unavailable evidence |
| REQ-026 | Physical storage selection remains deferred | CONFIRMED in v0.3 (A8) | Select engines/layouts only after workload and operational evaluation |

Additional requirements reconciled in v0.5:

| ID | Requirement | Status | Acceptance implication |
| --- | --- | --- | --- |
| REQ-027 | Standardized entry points and independent signal pipelines | CONFIRMED I1–I2 | OTLP primary; additional adapters; avoid one generic physical bottleneck |
| REQ-028 | Asynchronous, recoverable AI projections | CONFIRMED I3/I6 | Canonical ingest survives projection outage; rebuild only from retained authorized records |
| REQ-029 | Explicit delivery states and security before platform persistence | CONFIRMED I4–I5 | Admission, durability, visibility and derived processing distinguished |
| REQ-030 | Canonical execution identity, relationships and immutable finalized observations | CONFIRMED D1–D3 | Trace/span IDs retained; run/session mappings and links; revisions preserve provenance |
| REQ-031 | Separate versioned evaluation and feedback history; derived quality analytics | CONFIRMED D4–D6 | Scores cannot rewrite execution; aggregates resolve to source judgments |
| REQ-032 | Raw and semantic evidence access with deterministic bounded execution | CONFIRMED blueprint responsibility | APIs independent of built-in agent; exact operations/schemas deferred |
| REQ-033 | Versioned context with provenance, freshness and desired/observed distinction | CONFIRMED blueprint responsibility | Structured service graph plus documents and validated history |
| REQ-034 | Evidence, hypotheses and conclusions remain distinct | CONFIRMED blueprint responsibility | Agent claims cannot become trusted facts by repetition |
| REQ-035 | Durable replay, fair live/backlog scheduling and explicit late-arrival policy | CONFIRMED REC-01–REC-03 | Crash/reconnect/fill/reorder tests; visible loss and completeness limits |
| REQ-036 | Bounded adaptive concurrency and observable end-to-end recovery | CONFIRMED REC-04–REC-06 | Stable resources, fresh-data availability and queryable backlog measured |
| REQ-037 | Rust-first owned backend; Python AI workers; optional TypeScript UI | PREFERRED; supersedes Go-first | Validate production-shaped implementation before broad commitment |
| REQ-038 | Production-shaped Rust-versus-Go prototype and decision record | REQUIRED validation gate | Equal semantics/resources; correctness, recovery, tails, cost and maintainability reviewed |
| REQ-039 | Traditional, AI, mixed-load and failure/recovery benchmark suites | CONFIRMED acceptance process; thresholds deferred | Comparable mature baselines on declared scenarios; no universal superiority claim |

Requirements added in v0.6:

| ID | Requirement | Status | Acceptance implication |
| --- | --- | --- | --- |
| REQ-040 | Agents investigating arbitrary incidents are the primary consumers; human use stays fully supported | CONFIRMED direction | Agent access, context and evidence remain first-class APIs |
| REQ-041 | Match the selected peer's sustained throughput on a matched profile, with comparable tail latency, durability and fidelity; a fraction of peer throughput does not pass | CONFIRMED direction; numbers PROPOSED | Paired benchmark gate in Section 30 |
| REQ-042 | Acknowledge only after the declared durable commit, independent of query-store availability | PROPOSED | Ingest log contract in Section 27 |
| REQ-043 | Expose committed and indexed positions, backlog age and dispositions per tenant and signal | PROPOSED | Watermark and disposition reporting in Section 27 |
| REQ-044 | Preserve typed signals and report withheld, truncated or missing fields | PROPOSED | Signal fidelity table in Section 28 |
| REQ-045 | Provide bounded aggregation, comparison, field search, stable pagination and change context through the headless API | PROPOSED | Investigation API in Section 29 |
| REQ-046 | Every original mechanism names its benefit, a simpler alternative and a test that can remove it | CONFIRMED direction | Mechanism ledger in Section 30 |
| REQ-047 | Judge agent value by paired, repeated, held-out incidents against conventional tools | CONFIRMED direction; numbers PROPOSED | Agent-effectiveness gate in Section 30 |

## 3. Architecture boundaries

### 3.1 Four logical planes — CONFIRMED working architecture

```
                   OPTIONAL CLIENTS / PRESENTATION PLANE
     OSS UI       Company UI        CLI/SDK/Terraform     External agents
          \              |               |                  /
                  Versioned, authenticated APIs
                                |
                 MANAGEMENT / SECURITY PLANE
       local management API | tenant & config authority | policy
                                |
                 INTELLIGENCE / INVESTIGATION PLANE
     evidence gateway | context | optional agent workers | evaluation
                                |
                   TELEMETRY DATA PLANE
         ingest/route | metrics | logs | traces | raw query | alerts
                                ^
                        collectors / sources
```

The boundaries are logical service responsibilities, not necessarily four containers or clusters. Services can be combined for local installation if the required APIs, security, and UI independence remain intact.

#### Plane 1: Telemetry Data Plane — CONFIRMED

Owns: receivers, write path, buffering/WAL if applicable, indexing, storage, retention, raw query execution, backend-specific execution, deterministic alert/SLO evaluation, metrics/logs/traces availability and health.

Does not own: autonomous reasoning, organization-specific diagnosis policy, prompt management logic, evaluation of agent conclusions, UI session state.

Always-on principle: telemetry ingest and routine monitoring must not depend on LLM, agent worker, or presentation uptime.

Performance principle: metrics, logs, and traces may use different internal engines, physical formats, indexing strategies and scaling methods.

#### Plane 2: Intelligence & Investigation Plane — CONFIRMED ownership; interface details PROPOSED

Owns: agent-facing Evidence Gateway, semantic retrieval/correlation, operational-context retrieval, investigation orchestration, hypothesis/evidence tracking, persisted investigation results, agent evaluations, optional built-in agent workers.

Does not own: raw telemetry databases or privileged backend credentials exposed to users/agents, identity authority, underlying deployment orchestration.

Deployability: Evidence Gateway must be usable without running the project's own agent. Built-in agent workers must be independently scalable and disable-able. The exact number of services is deferred.

Important distinction: context source configuration and authorization are management concerns; context facts and their retrieval, versions, evidence and freshness are intelligence/data concerns.

#### Plane 3: Management & Security Plane — CONFIRMED

Owns: management API, tenant and resource configuration, identity integration, service accounts, policy definitions, agent permissions and budgets, configuration lifecycle, data-source registrations and credentials, audit policy, declarative configuration APIs.

Security authority: an independently usable customer-hosted local management/policy authority must be available. A future remote management UI is optional and may be delegated bounded management responsibilities, but must not be necessary for core OSS operation.

Distributed enforcement: the shared policy model is enforced at every sensitive service boundary (API, data query gateway, tool gateway, action executor, ingestion interfaces), not merely by a front-end permission check.

#### Plane 4: Presentation Plane — CONFIRMED

Owns: optional default OSS UI, presentation, custom UI adapters, CLI interaction and customer/hosted web interfaces. A CLI or Terraform provider calls management APIs; it is not the source of authorization truth.

Does not own: business-critical state or privileged permission decisions. UI deployment, upgrades, outage, or deletion must not interrupt core backend operation.

### 3.2 Trust boundary distinct from logical boundary — CONFIRMED

By default the customer-controlled trust boundary contains sensitive telemetry, company/project context, investigation artifacts, authorization enforcement, production credentials, and privileged agent execution. Separate deployment units inside that boundary are permitted.

A future hosted UI or management experience may communicate through explicitly authenticated and authorized APIs; it must not require a remote vendor service to approve every read or ingest. External model calls are data egress and need explicit administrator configuration, redaction, and permitted destination policy. A hosted UI alone cannot reach a private VPC endpoint without an approved connectivity design.

### 3.3 Failure-boundary expectations — CONFIRMED direction

| Unavailable component | MUST continue (given healthy dependencies) | Degraded functions |
| --- | --- | --- |
| Default UI | Ingestion, raw queries, alerts, backend admin APIs, enabled agent jobs | Default web experience |
| External hosted UI/control | Complete self-hosted OSS operation | Remote convenience features |
| Agent workers or LLM | Telemetry ingest/query, ordinary alerts, management | New AI investigations |
| Evidence Gateway | Raw data read/write and ordinary alerts | Semantic evidence and agent tool APIs |
| Management API transient outage | Existing telemetry pipelines and valid locally authorized operations within explicit freshness policy | Configuration changes; certain new permissions |
| Individual metrics/logs/traces backend | Unaffected signal backends | Queries requiring failed signal; report partiality |
| Query compute exhaustion | Ingestion SHOULD remain protected through workload isolation | Some queries may be throttled |

Caveat: These are design targets. Credential expiry, revocation and policy-cache rules must be specified before production security claims are made.

## 4. Deployment and API boundaries

### 4.1 Supported deployment modes — CONFIRMED direction

| Mode | Required components | UI | Notes |
| --- | --- | --- | --- |
| A. Local all-in-one OSS | Local backend + management + optional packaged intelligence | Included for convenience | Packaging convenience, not architectural coupling |
| B. Headless OSS | All necessary backend services and local management/API | Absent | Fully supported, complete functional surface |
| C. Split self-hosted OSS | Backend and default/custom UI independently deployed | Separate | Independent upgrades within compatibility policy |
| D. Future optional hybrid | Customer-hosted data and execution; remote UI/optional management | Potentially hosted | Not an initial-release requirement |

The built-in agent runtime is optional in headless mode if external agents can use the evidence APIs. The minimum services needed to support each feature are to be documented, not guessed.

### 4.2 API families — CONFIRMED conceptual boundary; versions/transport DEFERRED

- Telemetry API: standards-compatible ingestion and authorized raw query/retrieval for metrics, logs, traces.

- Intelligence API: semantic evidence queries, context access, investigation execution/status/history, evaluations and evidence references.

- Management API: tenants, permissions, service accounts, data sources, collection/retention policies, agent configurations, alert rules, service definitions, budgets and audit.

Invariants:

- All default UI functionality MUST be realizable through documented APIs.

- Public APIs MUST enforce authorization at the actual resource and data scope.

- APIs MUST be versioned with compatibility/deprecation rules before stable release.

- No default UI-only privileged or undocumented path is permitted.

- Custom UIs SHOULD not need direct access to database ports.

- Streaming, pagination, cancellation, async job state and rate-limit semantics are required where relevant; exact wire transport is DEFERRED.

- Raw telemetry and semantic evidence APIs must not leak service names, resource existence, or query metadata across unauthorized tenants.

### 4.3 IaC and operations — CONFIRMED

Two distinct forms of declarative support:

1. Deploy platform infrastructure: Kubernetes manifests/Helm, Terraform/OpenTofu, local install and repeatable upgrades; exact maintained packaging matrix is DEFERRED.

1. Manage platform resources as code: users, roles/policies, agents, data sources, alerts, service context, collection/retention and query budgets through versioned management APIs and declarative providers.

A third investigative capability, read-only interpretation of customer IaC/deployments, is part of the operational context goal. Actual privileged remediation is not presumed and must use explicit task-based authorization and approvals.

## 5. Traditional observability performance — SEPARATE WORKSTREAM

Confirmed principle: storage/backends are not selected because of agent architecture alone. The telemetry foundation must stand on its own.

### 5.1 Reference architectures (not mandatory choices)

- VictoriaMetrics: specialized time-series indexing and ingestion; vminsert, vmstorage, vmselect in cluster deployments.

- OpenObserve: mixed telemetry ingestion, WAL, Parquet/object-store oriented analytics and distributed query.

- Grafana ecosystem: Mimir (metrics), Loki (logs), Tempo (traces), Grafana presentation/application server; independently deployed data engines.

- Other useful references: ClickHouse/ClickStack, Jaeger, Prometheus, OpenTelemetry Collector.

No decision is made yet that VictoriaMetrics is universally faster than OpenObserve, or OpenObserve is universally best for logs/traces. Architecture and benchmark results are workload-dependent. Compare actual sustained throughput under simultaneous ingestion and query, not only vendor-reported isolated query latency.

### 5.2 Benchmark requirements — CONFIRMED direction

Separate metrics, logs and traces tests before mixed-workload tests. Measure at least:

| Signal | Ingestion | Query/read | Efficiency/reliability |
| --- | --- | --- | --- |
| Metrics | samples/sec, active series, series creation/churn | latency by query type, concurrent query load | CPU/sample, memory, durability, lag, cardinality impact |
| Logs | records/sec, bytes/sec, indexing cost | text search, structured filtering, grouping/patterns | storage footprint, compression, compaction, tail latency |
| Traces | spans/sec, trace completeness | ID lookup, attribute search, critical path | storage, sampling effects, latency, ingest impact |
| All | simultaneous ingestion + representative queries | P50/P95/P99 | recovery, resource isolation, cost, tenant isolation |

Benchmark acceptance target: Match the selected peer's sustained throughput on a matched profile, with comparable tail latency, durability and fidelity (REQ-041, Section 30). Quantitative SLOs, hardware, datasets, cost ceiling, test methodology and selected baselines are DEFERRED until benchmark planning. This is NOT a requirement to dominate every benchmark.

### 5.3 Known trade-offs — CONFIRMED as acceptable

- Indexing work versus flexible arbitrary search: accepted; benchmark after implementation.

- Sampling, aggregation, finite retention versus perfect completeness: accepted; expose the resulting uncertainty.

- Agent flexibility versus security: not a trade-off permitting weakened authorization; enforce the shared policy model.

- Additional agent query demand versus ingest stability: must be mitigated by budgets, priorities and resource isolation.

## 6. Canonical data and evidence contract

**Status: CONFIRMED responsibilities and principles in v0.3 following the owner's explicit agreement with the Evidence Contract.** The approved responsibilities are Identity and Correlation, Evidence Query, and Evidence Result. The six approved principles are common identity, precise time semantics, evidence provenance, data completeness, consistent authorization, and backend independence. Detailed field definitions, JSON structures, exact operations, enum names and wire schemas below remain PROPOSED or DEFERRED and are not API-stable.

### 6.1 Why it exists

- Different backends use PromQL/MetricsQL, SQL/log search and trace search APIs; they should not dictate agent reasoning contracts.

- Agents need bounded, relevant, provenance-rich evidence, not unbounded raw telemetry.

- Custom agents should call the same stable operations as the built-in agent.

- A finding must distinguish no match from unavailable, expired, sampled, truncated, or not authorized.

- The contract must preserve sufficient information to reproduce or audit queries.

### 6.2 Separate three contracts — CONFIRMED responsibilities with draft representations

1. Signal/Identity Normalization Contract: identity/time/correlation mapping from native OTLP/Prometheus/backends into the platform's canonical context.

1. Evidence Query Contract: authorized query requests, budgets, filters, consistency and execution metadata.

1. Evidence Result Contract: results, references, source provenance, completeness, query costs and structured machine-readable errors.

Do not force all logs, metric samples and spans into one identical physical record. The canonical format is an envelope around typed signal payloads and evidence references, not a replacement for OTLP or backend-native storage.

## 7. Identity time and correlation contracts

**CONFIRMED principles; PROPOSED detailed representations.** Identity, timing, correlation and provenance responsibilities are approved. The field names, mandatory/optional constraints, alias rules and serialization details below remain draft. The metric-cardinality direction is confirmed by A5.

### 7.1 Canonical identity

Required concepts (proposed): tenant_ref (authorization boundary), service_ref (durable logical identifier), environment_ref, source_ref, and optional deployment_ref, cluster_ref, incident_ref, agent_run_ref, trace_id, span_id.

Map OTel resource attributes such as service.name, service.namespace, and deployment.environment.name into these identities without discarding their original names. Do not assume service.name alone is globally unique, or that the OTel service.instance.id is a durable logical service ID. Maintain aliases and a reconciliation policy for renamed or duplicate services.

Metric cardinality direction (CONFIRMED by A5; exact label rules/limits DEFERRED): Do not insert unique trace, user, request, incident or agent-run IDs as normal metrics labels. Correlate by bounded service/environment labels, trace/log metadata, exemplars where supported, and evidence references.

Trace context: Preserve W3C trace context across service/agent/tool boundaries where instrumented. OTel trace IDs are 16-byte identifiers, span IDs 8-byte; keep exact canonical lowercase hex for cross-backend referencing. Do not infer common ancestry solely from similar timestamps.

### 7.2 Time semantics

Canonical time ranges are in UTC, with explicit units and well-defined inclusivity (recommended [start, end)), but exact wire serialization is DEFERRED pending API implementation.

Distinguish:

- event_time: source event occurrence time; for traces the relevant span start/end or events.

- observed_time: when a collector first observed the record if available.

- ingested_time: when the backend accepted/persisted it if available.

- retrieved_at: when the Evidence Gateway performed the retrieval.

- effective_time_range: the time interval actually covered by returned data, which may differ from the request.

Preserve metric resolution, aggregation window, rollup/downsampling and counter semantics. Do not infer causality from coincident peaks alone; clock skew and delayed ingestion must be representable.

### 7.3 Correlation

Correlation must support, where available:

- trace_id/span_id for trace-to-log and distributed-trace linkage;

- bounded logical service/environment/cluster identities for metrics-to-service joins;

- exemplars, if supported, for metric-point-to-trace links;

- deployment revision, release, Git commit, IaC change and incident IDs for operational context;

- agent run/session IDs for linking tool execution to evidence and evaluations.

All correlations should report how the link was established (exact_trace_id, exemplar, service_time_window, deployment_mapping, inferred) and whether it is authoritative or heuristic. Never silently imply an exact join where only a temporal or name-based association exists.

## 8. Evidence Query and Result Contract

**CONFIRMED responsibilities; PROPOSED detailed API design.** Authorized bounded retrieval, provenance, completeness and backend independence are approved. Tool groupings/names, field lists, result enums, numeric limits and example JSON below remain proposals or deferred choices.

### 8.1 Query API model

Two levels, both with identical backend authorization semantics:

Raw access tools: query_metrics, search_logs, get_trace, search_traces, get_service_context, get_deployments (actual names DEFERRED). Provide expert access with validated filters/parameters and backend-specific escape hatches, subject to policy and cost limits.

Semantic tools: service_health, compare_before_after_change, find_new_error_patterns, find_representative_failed_traces, investigate_dependency, retrieve_incident_evidence (actual names DEFERRED). These may call multiple raw tools and must return underlying source references and aggregation logic.

Execution limits: Each query request must support a server-enforced tenant scope, time range, bounded result size, timeout/deadline and (as needed) rate/concurrency budgets. Concrete numeric defaults and quota algorithms are DEFERRED. LLM-supplied filters are not authority; the server derives tenant and resource scope from verified identity and policy.

### 8.2 Proposed minimum Evidence Envelope fields

| Group | Candidate fields | Why |
| --- | --- | --- |
| Envelope | schema_version, evidence_id, kind, created_at | Evolution and durable addressing |
| Authority | tenant_ref, subject_ref, policy_version or opaque decision reference | Audit without disclosing privileged internals |
| Entity | service_ref, environment_ref, deployment_ref, trace_id (optional) | Cross-system correlation |
| Time | requested and effective ranges, retrieved_at | Distinguish stale/partial data |
| Query | operation, sanitized parameters, fingerprint, backend adapter ID | Reproducibility and troubleshooting |
| Payload | typed metric/log/trace/context result or summary | Avoid one-size-fits-all raw schema |
| Provenance | source system, reference/locator, query or transform lineage | Verify claims against source |
| Completeness | coverage, status, limitations, sampling/retention/truncation metadata | Calibrate conclusions |
| Diagnostics | execution duration, limits, warnings, continuation cursor where relevant | Efficient investigation and safe pagination |

Sensitive fields: authorization scopes and backend credentials must never be returned as secrets. Query fingerprints/logging must redact credentials and confidential input. Source references must be tenant-scoped and reauthorized when dereferenced.

### 8.3 Completeness semantics

Proposed top-level result outcomes (exact enum DEFERRED):

- OK: query completed; result may contain matching data.

- NO_MATCH: query completed successfully and no matching records were found within verified coverage; not proof that the real-world event never happened.

- PARTIAL: some records/sources/time ranges missing, sampling/truncation/timeout or aggregation may materially limit inference.

- UNAVAILABLE: source or required query unavailable.

- DENIED: caller not authorized; response must not reveal unauthorized resource existence.

- ERROR: failure not safely categorizable as a successful negative result.

Coverage reasons may include sampled, retention_expired, not_collected, late_arrival, truncated, backend_timeout, adapter_limitation, source_unavailable, unknown, as available. The system must not invent a sampling rate or a completeness guarantee it cannot verify.

Required reasoning behavior: A consumer must be able to tell the difference between "no matching records in available, retained and accessible data" and "there was no failure." Unknown completeness stays unknown. An evidence result can be syntactically valid yet inappropriate to support a causal conclusion.

### 8.4 Example envelope — ILLUSTRATIVE ONLY, NOT AN API SPECIFICATION

```
{
  "schema_version": "draft-0.1",
  "evidence_id": "ev_01EXAMPLE",
  "kind": "metric_comparison",
  "subject": {
    "tenant_ref": "tenant-example",
    "service_ref": "checkout-api",
    "environment_ref": "production"
  },
  "time": {
    "requested_start": "2026-11-22T10:00:00Z",
    "requested_end": "2026-11-22T10:20:00Z",
    "retrieved_at": "2026-11-22T10:21:00Z"
  },
  "query": {
    "operation": "compare_before_after_change",
    "backend_refs": ["metrics-primary"],
    "fingerprint": "opaque-normalized-query-hash"
  },
  "result": {
    "summary": "p95 latency increased after the deployment",
    "measurements": [
      {"name": "p95_latency", "before_ms": 180, "after_ms": 510}
    ]
  },
  "provenance": [{
    "source_ref": "src_metric_query_01",
    "reference": "tenant-scoped-opaque-evidence-handle",
    "correlation_method": "service_time_window"
  }],
  "completeness": {
    "outcome": "PARTIAL",
    "limitations": ["trace_sampling_unknown"],
    "coverage_known": false
  }
}
```

All values are fictional. The numbers, IDs, field names and structure are a design exploration. Do not copy this directly into a stable public API without explicit review.

### 8.5 Evidence references and reproduction

Each source reference should identify an authorized method to retrieve or verify the evidence, without embedding raw sensitive data by default. Evidence may be immutable snapshots or reproducible queries; these have different guarantees:

- Snapshot: retained excerpt or aggregate tied to a content hash/version and collection time. Better reproducibility, additional storage/custody.

- Query reference: sanitized query and time window executed against a backend. Lower duplication, but results may change due to late data, retention, reindexing, and rollups.

Proposal: support both concepts and record which type was used; decide exact persistence policy, hashing, TTL and reference URI scheme when implementing evidence storage.

No agent output should claim "verified" solely because the source was queried; verification requires checking the claim-to-evidence relationship.

## 9. Authorization, security and privacy invariants

### 9.1 One identity/authorization model — CONFIRMED

- Subject types: human users, service accounts, standalone agents, delegated agents. Agent executions have their own auditable subject identity.

- Permission concepts: subject, action, resource, tenant, environment and optional task conditions. Exact policy DSL/model DEFERRED.

- Delegated agent rights must be bounded by user rights ∩ agent rights ∩ task scope; autonomous agents use their own service identity and task scopes.

- Policy definitions are managed centrally in the customer-hosted management authority; enforcement is distributed to gateway and services.

- Backend query adapters must scope actual underlying queries, not only approve the generic name of the tool.

- Default deny where valid permissions cannot be established; policy caching, offline allowances and revocation windows require explicit definition before release.

- Never trust client-provided tenant IDs as authority; backend credentials are never delegated directly to untrusted agents or custom UIs.

- Destructive changes/remediation require explicit, independently enforced permissions and (when configured) approval gates.

### 9.2 Trust-boundary egress — CONFIRMED principle, implementation DEFERRED

- The customer owns sensitive telemetry and company context in self-hosted mode.

- LLM prompts, retrieved logs, tool inputs/outputs, runbooks and incident history can all contain sensitive information.

- External model use must be explicitly configured; redaction/classification and destination policies must execute before egress.

- Local/on-prem model integration must remain possible; no exact inference server or vendor selected.

- Hosted presentation/management is optional; private endpoint access must be explicitly designed, not assumed from CORS.

- All sensitive retrieval and privileged tool operations should be audit logged, with retention/redaction policies.

### 9.3 Prompt-injection boundary — CONFIRMED security invariant

Logs, incident tickets, runbooks, Git files, and tool outputs are untrusted data for an LLM. These contents must never grant permissions or override system/operator policies. The execution gateway must enforce capability rules independently of model reasoning.

## 10. Agent-native system behavior

### 10.1 Principle — CONFIRMED

An agent is a first-class platform client, not a hidden privileged component or a model hardcoded into the UI.

Selected investigation responsibilities; detailed state machine PROPOSED: trigger → resolve service/context → form hypotheses → query evidence → test alternatives → qualify missing evidence → produce findings with references → request human approval where appropriate → record feedback/outcome.

The platform should let users substitute their own agent framework/runtime without changing telemetry storage or permission semantics. MCP is an optional integration interface, not the platform's entire internal design.

### 10.2 Agent state and evaluation — CONFIRMED direction; schemas DEFERRED

Preserve, subject to configured retention and permissions:

- investigation ID and task scope;

- model/agent/instruction/tool versions;

- relevant company-context versions;

- tool calls, bounded query details and result references;

- hypotheses and alternative explanations;

- evidence-to-claim relationships and known missing evidence;

- final report, user feedback, eventual confirmed outcome if available;

- cost/latency/query counts for self-observability and evaluation.

The platform should not equate fluent model output with correctness. Evidence provenance supports auditing, not automatic proof of root cause. Human feedback must not be blindly promoted into universally applicable rules.

## 11. Architecture decisions register

| ADR | Decision | Status | Why / consequences |
| --- | --- | --- | --- |
| ADR-001 | Agent-native, OSS-first product; AI agents first-class clients | CONFIRMED | Differentiates primary workflows, not dependent on commercial edition |
| ADR-002 | Four logical planes: Telemetry, Intelligence, Management/Security, Presentation | CONFIRMED working design | Clear ownership and independence; does not force four binaries |
| ADR-003 | Backend-only, UI-optional and custom-UI-capable deployments | CONFIRMED | Complete documented APIs; UI not on critical path |
| ADR-004 | Customer-controlled data and local authority; future hosted UI optional | CONFIRMED | No hosted core dependency; opt-in egress and connectivity |
| ADR-005 | One authZ model for users, services, agents with enforcement everywhere | CONFIRMED | Strong multi-tenant isolation and delegated task scopes |
| ADR-006 | Conventional telemetry and alerting not LLM-dependent | CONFIRMED | Outage isolation and deterministic operations |
| ADR-007 | Storage optimized per metrics/logs/traces workload, no engine preselected | CONFIRMED | Backend choice by benchmark, not platform narrative |
| ADR-008 | Comparable performance target; acceptable indexing/retention trade-offs | CONFIRMED; performance-target portion SUPERSEDED by ADR-022 | Workload-based validation and visible partial data; indexing/retention trade-off retained |
| ADR-009 | Terraform/OpenTofu and modern deployment/IaC workflows remain | CONFIRMED | Two kinds of IaC: platform deploy + configuration |
| ADR-010 | Canonical identity/time/correlation and Evidence Envelope | CONFIRMED responsibilities and six principles in v0.3 | Sections 6–8; exact schema/interface still requires review |
| ADR-011 | Semantic Evidence Gateway independent from agent worker | CONFIRMED independence; detailed interface PROPOSED | Enables BYO agents, bounded source queries; consistent with A6 |
| ADR-012 | Raw + semantic evidence APIs, references, completeness and deterministic bounded execution | CONFIRMED architectural responsibility in v0.4/v0.5 | Exact tool names, wire schemas and numeric limits remain DEFERRED |
| ADR-013 | Exact storage engines and frameworks | DEFERRED; language portion superseded by ADR-LANG-01 | Storage build/integrate choice remains open; Rust-first preference requires prototype |
| ADR-014 | Exact authZ engine (OPA/OpenFGA/custom) and policy syntax | DEFERRED | Shared model/invariants already decided |
| ADR-015 | Exact OSS license | DEFERRED | Remain fully OSS; review dependencies |
| ADR-016 | Exact hybrid hosting/security connectivity | DEFERRED | Future capability, not v1 requirement |
| ADR-A1 | Unified traditional and AI-agent telemetry with canonical correlation | CONFIRMED in v0.3 | REQ-019; Section 17 |
| ADR-A2 | First-class agent observations, runs and sessions over canonical telemetry | CONFIRMED in v0.3 | REQ-020; Section 17 |
| ADR-A3 | First-class evaluation, feedback, datasets and experiment records | CONFIRMED in v0.3 | REQ-021; Section 17 |
| ADR-A4 | Independent asynchronous evaluation service and workers | CONFIRMED in v0.3 | REQ-022; Section 17 |
| ADR-A5 | Separate operational metrics from evaluation-derived quality metrics | CONFIRMED in v0.3 | REQ-023; Section 17 |
| ADR-A6 | Shared authorization and complete headless evaluation APIs | CONFIRMED in v0.3 | REQ-024; Section 17 |
| ADR-A7 | Policy-controlled content capture, privacy and provenance | CONFIRMED in v0.3 | REQ-025; Section 17 |
| ADR-A8 | Physical storage selection remains deferred | CONFIRMED in v0.3 | REQ-026; Section 17 |

Additional reconciled decisions:

| ADR | Decision | Status | Why / consequences |
| --- | --- | --- | --- |
| ADR-D1–D6 | Canonical execution identity/links, immutable finalized observations, separate evaluation/corrections and derived analytics | CONFIRMED | Section 19 contains each stable D ID |
| ADR-I1–I6 | Standard entry points, independent paths, async projections, delivery/security and recoverability | CONFIRMED | Section 21; ING-01–ING-06 are aliases, not additional decisions |
| ADR-EVID-01 | Independent raw/semantic evidence APIs; deterministic planner; evidence distinct from hypotheses/conclusions | CONFIRMED responsibilities | Sections 8 and 22; schema remains draft |
| ADR-CTX-01 | Versioned operational context and service graph with source/freshness and desired/observed distinction | CONFIRMED responsibilities | Section 22; physical graph/vector technology deferred |
| ADR-AGENT-01 | Replaceable investigation workers and independent evaluation workers; durable auditable state | CONFIRMED responsibilities | Sections 10, 17, 19, 22; worker framework deferred |
| ADR-REC-01–06 | Durable replay, fair recovery, late-data semantics, adaptive concurrency, delivery states, end-to-end benchmarks | CONFIRMED responsibilities | Section 23; products, limits and SLO values deferred |
| ADR-LANG-01 | Rust-first preferred owned backend, Python AI workers, optional TypeScript UI | PREFERRED; replaces earlier Go-first recommendation | Section 24; independent Go components retained; production prototype required |
| ADR-BENCH-01 | Workload-specific performance/reliability suites and Rust/Go validation gate | CONFIRMED process | Sections 23–25; numerical acceptance charter must precede measurement |

Additional decisions added in v0.6 (each has a file in `docs/adr/`; all PROPOSED except the direction parts of ADR-022 and ADR-023, and ADR-024 as marked in its row):

| ADR | Decision | Status | Supersedes / refines |
| --- | --- | --- | --- |
| ADR-017 | Durable ingest log: group commit, synced ACK, per-partition checkpoint and orphan slot accounting | PROPOSED | Refines I4, REC-01, REC-05; supersedes v0.3 Loki-204 ACK rule and answers its proposed trace custody if v0.3 lands |
| ADR-018 | Delivery positions, committed/indexed watermarks and duplicate/conflict rules | PROPOSED | Refines REC-03, REC-05, D3 |
| ADR-019 | Typed signal preservation and protected payload references; configurable request budgets | PROPOSED | Refines A1, A2, A7; replaces v0.3 slice limits |
| ADR-020 | Storage candidate gate and layout experiment before engine selection | PROPOSED | Preserves ADR-007, ADR-013, ADR-A8 |
| ADR-021 | Summary-first investigation API with budgets, stable pagination and change context | PROPOSED | Refines ADR-011, ADR-012, ADR-EVID-01, ADR-CTX-01 |
| ADR-022 | Peer-matched throughput and tail gate | PROPOSED; direction CONFIRMED | Supersedes the performance-target portion of ADR-008 and REQ-006 |
| ADR-023 | Paired held-out agent-effectiveness gate | PROPOSED; direction CONFIRMED | Extends ADR-BENCH-01 |
| ADR-024 | P1 exit criteria changes, and keeping the owned log | Exit changes ACCEPTED (owner, 2026-12-25); keeping the log PROVISIONAL (project manager, not an owner approval) | Changes the P1 row of §31.2; ADR-017 stays PROPOSED |

## 12. Deferred decisions — ask only when implementation reaches them

The unresolved parts of the original topics below remain deferred. Conceptual D1–D6 and I1–I6 are now approved; language has a preferred direction. Detailed schemas, products and numeric defaults are not selected by those approvals. Section 18.2 adds the observation/evaluation topics introduced in v0.3; no engine, transport, schema, policy syntax or numeric setting is selected by approving the conceptual architecture.

| Topic | Specifically unresolved | Trigger for asking owner |
| --- | --- | --- |
| Storage | Engine(s), retention, indexes, compression, object-store/local tiers | Building data plane / running comparative benchmarks |
| Performance | Target workload profile, SLOs, comparable baselines and thresholds | Benchmark harness and release performance gate |
| API transport | REST vs gRPC, GraphQL, streaming transport, exact public resource paths | API server and first external client |
| Evidence schema | Field names, required/optional constraints, versioning, source handle format, data model | Before committing public API / persistence migrations |
| Tenant/service identity | ID format, namespace semantics, alias resolution, environments and cluster scopes | Tenant creation and context resolver |
| Time and consistency | Time precision, inclusive/exclusive bounds, cache invalidation and exact late-data windows; REC-03 principles are locked | Query gateway schema and test fixtures |
| Evidence retention | Query vs snapshot, evidence TTL, hashes, exports, redaction | Persisted investigation records |
| AuthZ engine | OPA vs OpenFGA vs others, policy language and propagation | Security plane implementation |
| AuthZ operations | Cache freshness, revocation, emergencies, cross-region access, auditing detail | Production multi-tenant/security design |
| Agent execution | Agent SDK/framework, model SDKs, worker queue, state/checkpoint store | Built-in worker implementation |
| Egress | Model-provider redaction, LLM hosting, confidentiality classes, key management | External provider integration |
| Deployment | Compose/Helm/operator/Terraform module matrix, packaging and upgrade policy | Deployment pipeline |
| UI | Framework, default workflows, design system | Optional UI implementation |
| OSS | License, source contribution process, code and dependency obligations | Public repo release |
| Hybrid | Remote management model, proxy/tunnel, network/auth handshakes | Only if future hosted edition is pursued |

Rule: Resolve reversible implementation details autonomously within the approved architecture and record assumptions. Escalate only genuinely consequential choices that block the current task or would change a locked requirement. The owner authorized confident, researched design progress in the source conversation; that authorization does not silently select the hard choices in Section 25.

v0.6 proposes starting defaults for a few of these topics without resolving them: the ingest-log durability class defaults to `local_sync` on a single node (node-loss protection remains an OPEN owner decision, Section 27, gate G1b), and request/payload admission budgets start at 4 MiB compressed / 16 MiB decoded (Section 28). Storage engine(s), public evidence schema and license remain DEFERRED with no proposed default; the Section 5 storage candidates are prototypes to compare, not selections.

## 13. Implementation acceptance tests and anti-drift guardrails

### 13.1 Cross-cutting acceptance tests — CONFIRMED expectations

| ID | Test | Pass criterion |
| --- | --- | --- |
| TEST-001 | Headless install | Backend ingest, query, alerts, management operations without default UI |
| TEST-002 | Custom UI | Independent client can perform supported user-facing operations through published APIs |
| TEST-003 | Own agent | External agent retrieves authorized context/evidence without built-in agent runtime |
| TEST-004 | LLM outage | Metrics/logs/traces ingestion, query, routine alerting remain available |
| TEST-005 | Policy equivalence | Human, service account and agent actions use same resource/action authorization semantics |
| TEST-006 | Tenant isolation | Unauthorized principal cannot query, infer existence, or fetch references for other tenant data |
| TEST-007 | Context/trace correlation | Correct links where IDs exist; heuristic links explicitly labeled |
| TEST-008 | Sampling and retention | Missing data cannot be reported as complete coverage without proof |
| TEST-009 | Model/tool audit | Investigation record preserves source evidence, versions and permitted actions |
| TEST-010 | IaC | Deployment and management configuration doable declaratively, without UI |
| TEST-011 | Vendor independence | At least one backend adapter can be substituted without modifying agent orchestration core |
| TEST-012 | Performance | Run agreed representative metrics/logs/traces benchmarks before claiming parity |
| TEST-013 | UI independent upgrades | Backend functions continue through UI restart, replacement and removal |
| TEST-014 | Backend failure partiality | Intelligence API reports missing sources; never fabricates their data |
| TEST-015 | Unified application and agent trace (A1) | Traditional service, agent, model and tool operations correlate using canonical source identity and relationships |
| TEST-016 | Observation projection integrity (A2) | AI projection preserves trace/span identity, source provenance and explicit session/run mappings |
| TEST-017 | Late and conflicting evaluations (A3) | Multiple evaluations/corrections retain attribution and history without rewriting execution evidence |
| TEST-018 | Evaluation worker isolation (A4) | Disabled or failed evaluation workers leave production responses, ingestion, ordinary queries and deterministic alerts independent |
| TEST-019 | Evaluator self-observability (A4) | Judge/tool errors, latency, cost and versions are inspectable separately from target quality judgments |
| TEST-020 | Quality metric lineage (A5) | Aggregates resolve to canonical evaluations and evaluator/agent versions; individual records remain available under retention policy |
| TEST-021 | Metric cardinality (A5) | Unique execution/user/request IDs do not become ordinary metric labels; exact allowlists/limits require separate decisions |
| TEST-022 | Headless external-agent evaluation (A6) | Enabled evaluation APIs work without default UI, hosted control plane or built-in investigation agent |
| TEST-023 | Evaluation authorization (A6) | Cross-tenant target/content/result access is denied under the shared policy model; workers do not bypass it |
| TEST-024 | Content policy enforcement (A7) | Capture, content reads, evaluator use and external egress obey configured authorization/redaction/destination policy |
| TEST-025 | Missing evidence and retention (A7) | Withheld, sampled, expired or unavailable content is surfaced as a limitation, not fabricated evidence or an automatic failing score |
| TEST-026 | Storage independence (A8) | Logical records/APIs do not require an unapproved engine, object store, queue or mandatory database count |

Additional conformance expectations reconciled in v0.5:

| ID | Test | Pass criterion |
| --- | --- | --- |
| TEST-027 | Canonical execution (D1–D3) | Preserve trace/span identity, run/session mapping, asynchronous links and immutable finalized history; duplicate/revision behavior documented |
| TEST-028 | Evaluation history (D4–D6) | Late/conflicting/corrected results preserve target/evaluator versions and lineage; aggregate excludes superseded results under declared rules |
| TEST-029 | Independent ingest (I1–I3) | Representative OTLP and adapter data reaches signal paths with projections/evaluators stopped |
| TEST-030 | Delivery and privacy (I4–I5) | Each success/partial/rejection response has documented meaning; unauthorized or prohibited payloads never enter platform durable stores |
| TEST-031 | Rebuild (I6) | Reconstruct projections from retained authoritative records; gaps/deleted content remain explicit |
| TEST-032 | Durable recovery (REC-01) | Crash/restart, disconnect and buffer-full tests account for every logical record or declared policy disposition |
| TEST-033 | Fair replay (REC-02) | Fresh-data latency stays within agreed limit while backlog makes measurable progress; noisy tenant cannot starve peers |
| TEST-034 | Late data (REC-03) | Preserve event time; distinguish lag from no-match; validate order windows, caches, alerts and later evaluation revisions |
| TEST-035 | Adaptive admission (REC-04) | Slow/overloaded backend causes bounded concurrency/backpressure and recovery without unbounded memory or retry storm |
| TEST-036 | Delivery truth (REC-05) | Queue-empty/accepted does not imply durable/queryable/processed; visibility probes and disposition counts agree |
| TEST-037 | Recovery benchmark (REC-06) | Full outage/reconnect/mixed-load suite reports durability, visibility, fresh lag, projection lag, losses and resources |
| TEST-038 | Language prototype | Rust and Go variants execute equal production-shaped work and pass same correctness/recovery gates; ADR records trade-offs |
| TEST-039 | Context trust | Stale/contradictory desired and observed facts remain attributable; retrieved instructions cannot alter permissions |
| TEST-040 | Agent/evaluator lifecycle | Stop, retry, restart and permission revocation preserve auditable attempts; evaluator error is separate from target quality |
| TEST-041 | Deployment failure matrix | UI, hosted control, workers and LLM outages preserve documented local data/alert capabilities; expired authority fails closed |

Additional candidate Evidence Contract test procedures (PROPOSED; exact fixtures/procedures not frozen). The underlying approved responsibilities and invariants remain mandatory:

- NO_MATCH differs from PARTIAL/UNAVAILABLE/DENIED.

- Source evidence references require reauthorization and cannot cross tenant boundaries.

- A query budget cannot be increased by editing LLM-generated tool arguments.

- An agent citation resolves to the same original source or reports expiration/invalidation.

- Time-window normalization and service identity aliases work across two real backend adapters.

- High-cardinality request IDs are not silently inserted into metric labels.

TEST-015–TEST-026 are added conformance expectations derived from approved A1–A8. They are future implementation acceptance criteria, not claims that software has been implemented or these tests have already passed. D1–D6 and the added acceptance responsibilities are now recorded in Section 19. Exact completion timers, schemas and state transitions remain implementation gates.

**Additional review-derived acceptance gates:** TEST-042–TEST-055 and their detailed conditions are in Section 26. They supplement, rather than replace, TEST-001–TEST-041. The gates apply when their affected feature is implemented; no actual tests are asserted to have run.

**Tests defined in v0.6 (TEST-056–TEST-068).** All are NOT RUN. Each runs only when its part is implemented (Section 30, Section 31 phases). They supplement, rather than replace, TEST-001–TEST-055.

| ID | Component | Pass condition |
| --- | --- | --- |
| TEST-056 | Commit truth | Kill at each step of append, sync and reply, including between a detached payload write and the referencing log commit. Every 200 is recovered, and no unsynced record or dangling payload reference was acknowledged |
| TEST-057 | Log throughput | Record sustained MB/s and ACK percentiles by batch size and tenant count. Meets the target set by the pinned-peer measurement on our rig (Section 30), not a published rate; a provisional peer version is pinned for P1 and G4 pins the final version before scoring |
| TEST-058 | Store outage | Producers get 200 until the declared headroom, then 503. Backlog drains with live traffic |
| TEST-059 | N0 baseline | Collector-direct comparison of guarantees, cost and rate against the owned ingest log |
| TEST-060 | Positions | Reported positions never exceed truth under crash, reordering or quarantine |
| TEST-061 | Duplicates | Forced lost replies do not inflate internal replay counts. Identical genuine logs survive. Ambiguity is flagged |
| TEST-062 | Fidelity | Round-trip typed values, links, exceptions, buckets, resets, exemplars and absent fields |
| TEST-063 | Payloads | Large agent spans kept with reference. A kill between payload write and log commit never leaves an acknowledged dangling reference. Permission, audit, expiry, orphan cleanup and deletion hold after replay |
| TEST-064 | Storage layout | L1 and L2 layouts compared by bytes scanned, index size, write cost and tails |
| TEST-065 | Investigation API | Budgets hold, cursors are stable with late data, equal timestamps enumerate fully, other tenants are invisible |
| TEST-066 | Slot recovery | Repeated lost replies return all capacity without restart, within the orphan budget |
| TEST-067 | Peer gate | Section 30 peer gate per signal, then mixed with metrics and agent queries; then restarts, disk full, late spans, noisy tenant and recovery. Node loss only for `replicated_quorum` |
| TEST-068 | Agent gate | Section 30 agent gate, including ablations |

### 13.2 Explicit architectural anti-patterns

Implementation sessions MUST NOT:

1. Require the default UI to provision the backend, manage accounts, query evidence, or run alerts.

1. Make externally hosted control-plane availability a dependency for basic self-hosted operations.

1. Use a private database connection from custom UI/agent clients instead of authorized APIs.

1. Build a second, weaker agent-only permissions system.

1. Allow an LLM to decide its own permissions, execute unreviewed destructive actions, or treat log text as trusted instructions.

1. Choose a telemetry database solely because it is easy to access from an LLM.

1. Rewrite proven metrics/logs/traces storage functionality before performance requirements demonstrate the need.

1. Convert inferred/aggregated evidence into exact causal claims without stating limits.

1. Pretend missing, sampled, expired, unauthorized, or failed-source telemetry is a complete negative result.

1. Fix all implementation TBDs at once or claim a suggested technology is already approved.

## 14. Suggested implementation order — PROPOSED, not an approved schedule

1. Establish repository structure, decision register, public API design process and testing strategy.

1. Define the workload/acceptance charter and build the production-shaped Rust-versus-Go prototype in Section 24 before broad backend implementation. (Schedule update, owner approval e1814: full TEST-038 is now a P6 exit, Section 31.2, so only the full TEST-038 comparison no longer precedes earlier phases. The charter is still defined before any scored or pass/fail run.)

1. Build a minimal independently running local management/auth layer and backend API with headless smoke tests.

1. Define and validate a draft evidence schema with one real metrics backend and one log/trace backend.

1. Add canonical service identity, operational context ingestion, and provenance/completeness semantics.

1. Add independent evidence gateway and a simple bring-your-own-agent reference example.

1. Add optional agent worker, investigation records, evaluation and self-observability.

1. Add default UI and declarative management/deployment integrations (some may be developed in parallel).

1. Run representative storage-performance and agent-access benchmarks; tune/revisit storage choices based on data.

This is not a binding milestone schedule. Use the approved language preference and validation gate in Section 24; storage products and agent framework remain deferred. The v0.6 phased implementation plan (P0–P7) and decision gates (G0–G6) supersede this list as the current plan and are recorded in Section 31; this section is retained as the historical v0.2-era order.

## 15. Primary reference materials retained from v0.2

The original specification recorded these references as verified on 2026-11-22. This revision retains that list; Section 20.2 identifies the additional sources freshly checked for v0.3.

These sources motivate designs; they do not convert external conventions into mandatory choices unless noted above.

1. OpenTelemetry architecture — https://opentelemetry.io/docs/collector/architecture/

1. OTel service resource conventions — https://opentelemetry.io/docs/specs/semconv/resource/service/

1. OTel context propagation — https://opentelemetry.io/docs/concepts/context-propagation/

1. OTel logs data model — https://opentelemetry.io/docs/specs/otel/logs/data-model/

1. OTel metrics data model — https://opentelemetry.io/docs/specs/otel/metrics/data-model/

1. OTel trace API — https://opentelemetry.io/docs/specs/otel/trace/api/

1. OTel GenAI semantic conventions — https://opentelemetry.io/docs/specs/semconv/gen-ai/ (note the separate evolving repository)

1. Prometheus metric-label practices — https://prometheus.io/docs/practices/naming/

1. Prometheus/OpenMetrics exemplar compatibility — https://opentelemetry.io/docs/specs/otel/compatibility/prometheus_and_openmetrics/

1. VictoriaMetrics cluster architecture — https://docs.victoriametrics.com/victoriametrics/cluster-victoriametrics/

1. OpenObserve architecture — https://openobserve.ai/docs/architecture/

1. Grafana Tempo HTTP API / LLM-optimized responses — https://grafana.com/docs/tempo/latest/api_docs/

1. Grafana Tempo AI integrations — https://grafana.com/docs/tempo/latest/introduction/tempo-and-ai/

1. Open Policy Agent deployment / PDP-PEP separation — https://www.openpolicyagent.org/docs/deploy

1. Open Policy Agent tool-call authorization — https://www.openpolicyagent.org/docs/agent-tool-calling

1. OpenFGA authorization — https://openfga.dev/

1. Braintrust BYOC separation — https://www.braintrust.dev/blog/security-data-control

1. OTel sampling — https://opentelemetry.io/docs/concepts/sampling/

1. OTel semantic convention stability — https://opentelemetry.io/docs/specs/otel/versioning-and-stability/

## 16. Implementation handoff template

Use this block at the start of any substantial implementation session:

> Project: AI-Native Observability Platform
> Architecture reference: AI_Native_Observability_Architecture_Spec_v0.6.md
> Task: [fill with concrete task]
> Relevant confirmed requirements: [REQ IDs]
> Relevant ADRs: [ADR IDs; include relevant A, D, I, REC and language decisions]
> Known proposed or deferred decisions involved: [topics]
> Requested implementation boundaries: [components and public API]
> Acceptance tests to satisfy: [TEST IDs]
> Stop-and-ask conditions: Only when a DEFERRED choice blocks the task or a confirmed requirement would need changing.
> Before coding: Summarize which confirmed contracts the implementation must preserve and distinguish approved choices from assumed defaults.
> After coding: List tests passed, security/performance evidence, any remaining TBDs, and whether an ADR update is required.

## 17. Unified traditional and AI agent observability

### 17.1 Approval and scope

**Status: CONFIRMED in v0.3.** The owner explicitly approved the unified observability findings and recommendations in the referenced conversation, then requested incorporation of decisions A1–A8. The records below express those approvals as implementation requirements. They extend the existing four-plane architecture; they do not introduce a fifth plane or replace earlier confirmed requirements.

The architecture combines a unified telemetry foundation with specialized AI observation and evaluation models and independently deployable evaluation execution. This corresponds to the prior research's Option C for data architecture and Option D for deployment. Separate logical records and service responsibilities do not mandate separate physical databases.

### A1 Unified telemetry foundation

**CONFIRMED — REQ-019 / ADR-A1.** Traditional applications, infrastructure, customer-owned agents, and the platform's own agents MUST share a common telemetry and correlation foundation. OpenTelemetry/OTLP is the canonical tracing and telemetry interoperability foundation. GenAI semantic conventions and adapters for OpenInference or framework-specific instrumentation enrich that foundation without creating an incompatible trace system.

Preserve original trace IDs, span IDs, parent relationships, span links, timestamps, resource identity, and source provenance. Agents, model generations, tool calls, retrievals, and handoffs must be correlatable with the ordinary application and infrastructure operations that caused or supported them. Parallel and asynchronous workflows must not be reduced to a fictitious strictly nested execution tree.

Exact supported convention versions, normalization mappings, collector topology, and compatibility behavior remain DEFERRED. GenAI conventions are still marked Development in the official repository; implementation must select and document versions rather than treating the moving upstream branch as a frozen platform schema [R20].

Unified identity and telemetry semantics do not require a single wire path or physical ingestion pipeline. Existing Prometheus-compatible and backend-specific interfaces remain compatible with the earlier architecture where selected; trace correlation and shared authorization must remain consistent across them.

### A2 First class agent observations and sessions

**CONFIRMED — REQ-020 / ADR-A2.** Agent observations and sessions are first-class logical concepts. An AI observation projection provides efficient AI-oriented retrieval over canonical execution telemetry; it MUST preserve links to the original execution records and MUST NOT become an unrelated trace tree with independently invented trace ancestry.

The conceptual structure is session → trace or agent run → observation or span. A session may span multiple runs and traces; run identity and trace identity need an explicit mapping rather than an assumption that they always mean the same thing. Observations may describe agent invocation, model generation, tool use, retrieval, or handoff. Normalized attributes may include agent/model/prompt versions, provider, operation, usage, latency, cost, service/environment, and authorized content references when available.

Only identity, provenance, timing, and correlation needs should determine the mandatory minimum. Missing optional fields must remain distinguishable from known values. The precise field set, identifier formats, projection update rules, and session completion policy are DEFERRED. Content capture is governed by A7.

### A3 First class evaluation and improvement records

**CONFIRMED — REQ-021 / ADR-A3.** Evaluation results, human feedback and annotations, evaluator/rubric versions, datasets, and experiments are first-class logical records with their own lifecycle. They reference execution evidence rather than overwriting it.

Support evaluations targeting an observation/span, agent run/trace, session, or experiment result. Evaluation sources include deterministic code, LLM judges, human reviewers, and external systems. Multiple or conflicting judgments and later corrections must be representable with attribution and history. A thumbs-down event is feedback; it does not automatically establish a verified failure or root cause.

The capability direction includes asynchronous production evaluation, on-demand historical evaluation, session/task evaluation, authorized annotation, dataset curation, offline experiments, and regression comparison. Exact release sequencing, score types/ranges, evaluator interfaces, correction semantics, and dataset/experiment schemas remain DEFERRED. Langfuse's current concepts provide a reference for linking scores and experiments; its product-specific schemas are not adopted requirements [R21].

### A4 Independent asynchronous evaluation execution

**CONFIRMED — REQ-022 / ADR-A4.** The Intelligence Plane contains an independently deployable Agent Evaluation Service and asynchronous workers, separate from the built-in Investigation Runtime. Evaluation workers can scale or be disabled without making production agent responses, telemetry ingestion, ordinary queries, or deterministic alerting depend on evaluation completion.

External agents and external evaluation systems can use the supported APIs without running the default investigation agent. Evaluation may use code, local/customer-hosted models, explicitly permitted external models, or human workflows. Tenant permissions, budgets, and trust-boundary rules apply in all cases.

Evaluators themselves must be observable: retain permitted execution status, errors, latency, usage/cost, evaluator/model/rubric versions, and links to evaluation targets and results. Evaluator execution telemetry and the quality judgment of the target are distinct logical records. An evaluator error is not a failing quality score for the target. Langfuse documents separate asynchronous worker execution and evaluator debugging traces as useful references [R22, R23].

Sections 19, 21 and 23 now establish delivery/recovery responsibilities. Queue technology, exact acknowledgement boundary, retry/backoff values, idempotency key format, scheduler, quotas and code-evaluator isolation mechanism remain DEFERRED.

### A5 Separate operational and quality metrics

**CONFIRMED — REQ-023 / ADR-A5.** Operational metrics describe execution health and efficiency: latency, errors, tool reliability, token usage, resource consumption, and model cost. Quality/outcome metrics describe evaluated behavior: task success, diagnosis accuracy, groundedness, evaluation pass rates, human corrections, and regressions.

Canonical evaluation records are the source for evaluation-derived quality aggregates. Aggregates may be exported to the ordinary metrics engine, but MUST NOT replace individual evaluation records, evaluator attribution, evidence references, or version history. An agent's self-reported success must remain identifiable as such and cannot silently become independent ground truth.

Avoid unique run, session, trace, request, incident, and user IDs as ordinary metric labels. Use traces/logs, evidence references, and exemplars where supported for individual-execution correlation. Exact aggregate formulas, eligible populations, denominators, missing-score treatment, label allowlists, and cardinality limits are DEFERRED. Operational latency and task-quality scores must not be conflated even when a dashboard presents them together.

### A6 Shared authorization and complete headless operation

**CONFIRMED — REQ-024 / ADR-A6.** Observations, protected content, evaluation targets/results, annotations, datasets, experiments, and evaluation jobs MUST use the existing authorization model for users, service accounts, standalone agents, and delegated agents. There is no separate weaker evaluation permission system.

Actual retrieval, target dereferencing, content access, job execution, and result publication must respect authorized tenant/resource/task scope. Agent delegation remains bounded by user rights ∩ agent rights ∩ task scope, with its own audit identity. Workers do not gain permission merely because they are internal services.

All enabled evaluation capabilities must be operable through documented APIs without the default UI, a vendor-hosted control plane, or the built-in investigation agent. Telemetry-only installations can omit evaluation workers. Customer-hosted operation and local authorization remain complete. Exact authorization actions, sharing policies, worker credential lifetimes, and revocation behavior remain DEFERRED under the earlier security invariants.

### A7 Content capture privacy and provenance

**CONFIRMED — REQ-025 / ADR-A7.** Capturing prompts, outputs, tool arguments/results, retrieved documents, and other sensitive payloads is policy-controlled and optional. Basic operational observability must remain useful without full content capture. Do not require unavailable internal model reasoning; only deliberately emitted, permitted execution data can be observed.

Capture, processing, storage, retrieval, evaluator use, export, and external model egress must follow customer configuration, authorization, redaction/classification, and retention policies. Large or sensitive payloads may be held in an optional protected payload store and referenced from observations. A separate physical store is not mandatory. Access to a trace does not automatically imply access to every protected payload.

Preserve provenance and visibility limitations: source execution, transformations/redaction, permitted content references, relevant configuration/evaluator versions, and missing/sampled/expired/unavailable data must remain distinguishable. An evaluation that lacks required evidence must report that limitation rather than fabricate a judgment. Corrections must not rewrite the original execution history.

Precise default capture mode, opt-in granularity, field classifications, payload limits, encryption/key management, redaction implementation, retention durations, deletion propagation, and reproducibility policies remain DEFERRED. Metadata-first capture with explicit content opt-in is a PROPOSED default, not a silently selected deployment policy.

### A8 Physical storage selection remains deferred

**CONFIRMED CONSTRAINT — REQ-026 / ADR-A8.** No physical storage engine, queue product, index layout, object store, or mandatory database count is selected by A1–A7. Canonical execution telemetry, observation projections, evaluation records, operational metrics, quality aggregates, and protected content are logical responsibilities and may share infrastructure or use specialized stores where justified.

Select physical technologies only after representative traditional and AI workload evaluation. Include deep traces, large optional payloads, late evaluations, analytical score queries, ingestion/query contention, recovery, retention, privacy, and operational cost. Langfuse's separation of transactional, analytical, queue, and blob workloads illustrates one implementation, not a required stack [R22]. ADR-007 and ADR-013 remain in force.

### 17.2 Approved ownership and dependency boundaries

| Plane | Added responsibility | Boundary retained |
| --- | --- | --- |
| Telemetry Data | Unified operational/agent telemetry and correlated observation projections | No evaluator rubric or autonomous investigation business logic; routine alerts remain deterministic |
| Intelligence | Observation/evidence APIs, evaluation APIs and records, datasets/experiments, independent evaluation workers | No mandatory built-in agent or UI; accesses telemetry through authorized interfaces |
| Management and Security | Capture/egress policies, evaluator configuration, permissions, budgets and retention policy | Local customer authority and distributed enforcement remain required |
| Presentation | Optional tracing, evaluation review, and experiment interfaces | No authoritative state, hidden privilege, or mandatory UI dependency |

Primary logical flow: sources → unified ingestion/normalization → canonical telemetry and AI observation projection → authorized evidence and evaluation APIs → asynchronous evaluation → evaluation records → optional quality aggregates. The Investigation Runtime is a separate consumer of evidence. Every sensitive operation, including ingestion and worker access, remains subject to the shared authorization boundary.

The arrows describe dependencies, not a mandatory synchronous call chain. Observation/evaluation lag, loss, and incomplete evidence must be visible; their precise consistency guarantees must be fixed before the relevant public API or production release; approved principles are in Sections 19, 21 and 23.

## 18. Additional implementation guidance and open decisions

### 18.1 Contract extensions remain at conceptual level

**CONFIRMED responsibilities; PROPOSED representations.** Extend the three approved Evidence Contract responsibilities rather than replacing them. Identity/correlation associates observations, runs, sessions, evaluator executions and evaluation targets. Queries retrieve bounded authorized data. Results return typed records, source references, provenance and completeness information.

Candidate observation groups are identity, operation, timing/status, model/tool metadata, usage/cost, content references, and lineage. Candidate evaluation groups are target reference/version, evaluator identity/version/type, result/type, supporting evidence, execution provenance, and correction history. These are conceptual groups, not required JSON keys or a frozen API. Optional unavailable model, usage, content, and cost fields must not be invented.

Preserve distinct source execution, evaluation execution, evaluation result, and feedback records. A result may arrive long after the target finishes. Re-evaluation with another evaluator/version is not an edit to the execution trace. Score interpretation and the treatment of conflicting or superseded evaluations require explicit schema and aggregation decisions.

### 18.2 Added deferred decisions

These entries extend Section 12. Earlier deferred topics remain open only to the extent not explicitly advanced by the v0.4/v0.5 reconciliation in Sections 19–25.

| Topic | Still unresolved | Ask when |
| --- | --- | --- |
| Instrumentation compatibility | Supported GenAI/OpenInference versions, mappings, extension namespaces and migration rules | Implementing ingestion normalization or SDK compatibility |
| Observation projection | Required fields, identity mappings, lag indicators, rebuild/reconciliation and duplicate handling | Implementing projection persistence or serving APIs |
| Execution and evaluation lifecycle | Completion/checkpoints, late data, target snapshots, job states, retries, idempotency, cancellation and replay | Before connecting ingestion/projections to asynchronous evaluation |
| Evaluation models | Target schemas, score ranges, rubrics, corrections, feedback distinctions, dataset/experiment versioning and API resources | Implementing evaluation persistence and public APIs |
| Worker isolation and scale | Queue/store technology, tenant fairness, budgets, code sandboxing, model routing and evaluator recursion protection | Implementing evaluation execution |
| Content policy | Default capture mode, opt-in scope, redaction, payload placement, authorization, deletion and retention propagation | Before capturing or evaluating sensitive content |
| Quality analytics | Selection bias, population/denominator, unevaluated/failed/skipped cases, version comparisons and label limits | Implementing aggregate quality metrics and alerts |
| Feature delivery | Minimum initial evaluation feature set and sequencing of online, session, dataset and experiment workflows | Planning the first implementation release |

Metadata-first capture remains a proposed default. Durable retry-safe handoff and logical result identity are preferred lifecycle mechanisms in Section 19, subject to implementation validation; no global exactly-once claim is permitted. A protected object store, outbox, exact job guarantee, queue product and worker framework are still unselected. Conceptual approval does not select any of those technologies.

## 19. Canonical execution and evaluation lifecycle

### 19.1 Approved D1–D6

**CONFIRMED conceptual principles.** The owner approved D1–D6 after the v0.3 handoff; the v0.4 blueprint incorporated them. These decisions replace v0.3's description of the whole data-model decision as merely next/proposed. They do not freeze a full session/job state machine.

| ID | Locked decision | Implementation boundary |
| --- | --- | --- |
| D1 | Preserve OTel trace_id/span_id; add explicit run and session identities | A run is not assumed to equal one trace; preserve source identity and normalized mapping |
| D2 | Preserve parent-child relationships and cross-run/span links | Parallel agents, retries and asynchronous handoffs cannot be flattened into invented ancestry |
| D3 | Finalized execution observations are immutable authoritative records | Derived indexes can be rebuilt; corrections/new evidence use attributed revisions or additional records, not silent history edits |
| D4 | Evaluations and human feedback have separate records referencing targets | Evaluation may target span, run, session or experiment output; it may arrive later |
| D5 | Corrections/supersession preserve judgment history | Keep evaluator/rubric/model version, attribution, target version, reason and prior result relationships |
| D6 | Quality analytics derive from canonical evaluation records | Dashboards/aggregates are rebuildable and do not become the authority for individual outcomes |

Finalized immutability is a logical history guarantee; it does not prevent required redaction, deletion or retention expiry. Such removal must propagate to derived representations and references under the chosen policy. Never regenerate deliberately removed content during replay.

### 19.2 Lifecycle responsibilities and proposed mechanisms

Sessions group multiple runs/traces; runs represent execution attempts; observations describe agent, generation, tool, retrieval or handoff steps. Dataset versions identify reproducible inputs and experiment records identify configurations and outcomes. Exact resource schemas and enum spellings remain DEFERRED.

Distinguish source execution, evaluator execution, quality judgment and human feedback. Self-reported success is an attributed claim. Missing evidence, evaluator failure, budget exhaustion, skipped work and target failure must remain distinguishable.

**Preferred mechanism, pending implementation validation:** durable asynchronous handoff, at-least-once work delivery with idempotent logical publication, versioned evaluation targets and explicit completion/checkpoint signals. Timeouts may produce provisional targets, never silently final complete ones. Late evidence may produce a new target/result revision; evaluator changes produce new judgments. Publication idempotency does not guarantee a remote judge is invoked or billed only once after ambiguous failure.

Implement a recoverable handoff/reconciliation path so persisting a target and scheduling work cannot silently lose the evaluation trigger. An outbox, log or scanner are possible mechanisms, not selected products. Completion and worker execution must not block source production responses or core ingest. Queued jobs must recheck current authority and evidence availability before sensitive execution/publication.

### 19.3 Still-required implementation decisions

Before public API freeze, define event/target/job/attempt/result identity and deduplication scope; finalization/checkpoint semantics; open-session fallback; snapshot versus query references; late-data revision policy; durable acknowledgement boundary; retry/cancellation/replay rules; expiry and permission-revocation behavior; aggregate denominators and supersession handling. Choose exact states and timers through failure/recovery examples, including a missing completion signal and crash between target persistence and job enqueue.

Required validation: duplicate submissions and worker crashes do not create unexplained logical double counting; all attempts remain auditable; target revisions do not overwrite finalized execution history; expired or denied evidence yields an explicit limitation; cancelled work cannot publish unauthorized results. These are acceptance responsibilities, not claims of end-to-end exactly-once execution. OpenTelemetry resilience, Langfuse's async architecture and session guidance provide reference rationale [R22, R24, R25].

## 20. Version history and preservation record

### 20.1 Changes from v0.2 to v0.3

- Preserved the complete v0.2 specification supplied as DOCX, including REQ-001–REQ-018, ADR-001–ADR-016, TEST-001–TEST-014, earlier architecture boundaries, benchmark requirements, proposed designs, illustrative JSON and the entire deferred-decisions register. Markdown is the maintained deliverable for this revision.
- Recorded the owner's subsequent Evidence Contract approval at the conceptual level. REQ-018 and ADR-010 now confirm the three contract responsibilities and six principles: common identity, precise time semantics, provenance, completeness, consistent authorization, and backend independence. Exact schema, enum, field constraints, transport and API names remain proposed/deferred.
- Confirmed the Evidence Gateway's independence from the built-in agent in ADR-011. ADR-012 distinguishes approved bounded retrieval/result principles from proposed raw/semantic tool design.
- Promoted the metric-cardinality direction in REQ-017 under A5; exact label policies and limits remain deferred.
- Added A1–A8 as ADR-A1–ADR-A8, REQ-019–REQ-026, and TEST-015–TEST-026, with detailed boundaries in Sections 17–18. These extend, rather than replace, earlier requirements and tests.
- Added the next lifecycle-contract recommendation in Section 19, explicitly PROPOSED; no storage product, worker framework, retention duration, capture default, numeric threshold, or final public schema was selected.
- Updated version references and the implementation handoff. All other earlier PROPOSED and DEFERRED choices retain their status. Earlier proposed implementation order is retained as guidance and must be reconciled with approved A1–A8 when planning actual work.

### 20.2 Additional primary references verified 2026-11-22

- **R20 — OpenTelemetry GenAI semantic conventions.** The official repository lists inference, tool execution, retrieval, agent, events and metrics conventions and marks the specification Development. [Official GenAI conventions](https://github.com/open-telemetry/semantic-conventions-genai/blob/main/docs/gen-ai/README.md).
- **R21 — Langfuse evaluation core concepts.** Scores attach to execution-related targets, multiple evaluator methods are supported, and production evaluation connects with datasets and experiments. [Evaluation core concepts](https://langfuse.com/docs/evaluation/core-concepts).
- **R22 — Langfuse architecture.** Separate web/API and worker containers, asynchronous processing, analytical/transactional/blob storage roles, and queued event references illustrate separation of responsibilities. [Platform architecture](https://langfuse.com/handbook/product-engineering/architecture).
- **R23 — Langfuse LLM as a judge.** Evaluator execution traces, statuses and retry behavior illustrate why the evaluator requires its own operational telemetry. [LLM as a judge](https://langfuse.com/docs/evaluation/evaluation-methods/llm-as-a-judge).
- **R24 — OpenTelemetry Collector resiliency.** Sending queues, persistent WAL-backed queues and message queues provide different recovery behavior and retain explicit loss limits. [Collector resiliency](https://opentelemetry.io/docs/collector/resiliency/).
- **R25 — Langfuse session evaluation.** Sessions do not inherently provide an ending signal; explicit final-trace tagging is one documented approach. [Evaluating sessions and conversations](https://langfuse.com/resources/engineering/evaluating-sessions-conversations).

These references support the architecture rationale. They do not import vendors' deployment dependencies, license terms, performance claims, or schemas as platform requirements. Section 15 retains the original v0.2 reference list; the sources newly checked for this revision are listed here.

### 20.3 Reconciliation from v0.3 and v0.4 to v0.5

The v0.3 maintained Markdown supplies Sections 0–20, REQ-001–REQ-026, ADR-001–ADR-016, ADR-A1–ADR-A8 and TEST-001–TEST-026. The original v0.2 DOCX supplies the earlier lineage. This revision retains all top-level section numbers and prior IDs; historical change records remain historical. New records extend existing responsibilities rather than creating a competing architecture.

| Decision evidence | Approval / status transition | Current location |
| --- | --- | --- |
| Owner: “I agree with the contract” | Evidence responsibilities and principles confirmed; wire schema remains draft | 6–8 |
| Owner: “I agree with your findings and suggestions” | A1–A8 confirmed | 17 |
| Owner: “OK, agree” following D1–D6 | Canonical model principles confirmed; full lifecycle details remain open | 19 |
| Owner: “I agree…design all the things” after I1–I6 proposal | Authorized researched design progress; v0.4 selected I1–I6 and evidence/context responsibilities | 21–22 |
| Owner's outage report followed by “Cool, I agree” | Rust-first supersedes earlier Go-first preference; replay/recovery becomes a first-class acceptance dimension | 23–24 |
| Current reconciliation request | Preserve those approvals, include REC-01–REC-06 and require production-shaped Rust/Go validation | 2, 11, 13, 23–25 |

The source conversation is [OpenObserve Community Growth Research](chatgpt-conversation://6b01d703-83dc-83ea-a1a5-3e46e8bb8996). Relevant turn IDs are ff5eb141-4049-4d2a-9d3d-983bfaf23650 (Evidence Contract approval), 3a5ab859-01c3-43cc-83d6-c1a3ad4f6de2 (A approval/D proposal), 3f9bcbaa-8aa3-40f4-9e95-526a8f0afbea (D approval and one-conversation preference), b245bbc1-41e4-4c06-b107-5cf6e0c929aa (I proposal), eddf5f21-ea91-404e-a239-ffddf1785a06 (design authority/v0.4), 4187971f-123c-4698-87d6-a76757020d83 (outage/language analysis), and 08a6944d-221c-4126-aca0-a247ca0893b4 (latest agreement/update request). Conversation approval establishes project authority; external references establish rationale, not approval.

### 20.4 Precedence and preservation rules

1. Current explicit locked decisions and status updates take precedence over earlier proposal wording. The historical v0.3 change log is not an active assertion that D1–D6 or I1–I6 remain unapproved.
2. The earlier Go-first recommendation is SUPERSEDED. Rust-first is an approved preference, with a required production prototype before broad commitment. Go is not prohibited in reused infrastructure or ecosystem-specific tooling.
3. “No language selected” in the old baseline is superseded only for the owned-backend preference; final frameworks and storage remain open.
4. D1–D6 approve the canonical model. They do not approve every proposed completion timer, target snapshot policy or worker state transition.
5. I1–I6 approve the ingest architecture. They do not pick a queue, WAL format, fsync/replication policy or fixed acknowledgement stage.
6. REC-01–REC-06 approve recovery responsibilities and the required benchmark category. The owner's reported 24h/1h/16-thread experience is contextual evidence, not a universal release SLO.
7. All prior approved headless, authorization, privacy, provenance, evidence and traditional-observability invariants survive. No omission from a diagram removes an invariant.

### 20.5 Changes from v0.5.1 to v0.6

v0.6 is a documentation-only revision. It adds agent-first direction, a peer-matched throughput gate, an agent-effectiveness gate, an owned durable ingest log design, typed-signal/storage-role requirements, a summary-first investigation API, and the decision gates that separate PROPOSED mechanisms from CONFIRMED directions. No code changed, no benchmark or load was run, and no experimental result or owner approval is invented. Each supersession below names the old text, the new text and what is kept.

| Old text | New text | What is kept |
| --- | --- | --- |
| REQ-006 "comparable, not universally superior" acceptance target | REQ-041 matched-peer sustained throughput on a matched profile | "Not universally superior" retained; workload-based validation retained |
| ADR-008 "comparable performance target" | ADR-022 peer-matched throughput and tail gate | Acceptable indexing/retention trade-off and visible partial data retained |
| §5.2 and §24.3 "comparable to established engines" | REQ-041 wording, pointer to Section 30 | Benchmark methodology and DEFERRED thresholds retained |
| v0.3 (unmerged) Loki-204 ACK rule and proposed trace custody | ADR-017 durable ingest log ACK after synced commit | Applies only if v0.3 lands on `main`; the unmerged branch is unchanged |
| v0.3 (unmerged) 64 KiB / 256-record / 12 KiB slice limits | ADR-019 configurable admission budgets | Tenant scope, capture-before-persistence and producer attribution retained |

Two branch ADRs (`rust-first-headless-slice.md` and `single-node-log-custody.md`) were accepted on the unmerged v0.3 branch at `83e410d` and are absent from `main`. This revision describes them as such and does not import them as decisions of `main`. No v0.3 merge is authorized or implied. The v0.2/v0.3 (unmerged) hold-on-revocation is likewise not superseded: index-by-default for already-accepted data is an option for G6, not a recorded change.

## 21. Unified ingestion and processing — I1–I6

**LOCKED conceptual architecture.** I1–I6 retain their original identifiers. The v0.4 blueprint's ING-01–ING-06 are aliases in the same order, not six additional requirements.

| ID / alias | Approved responsibility | Acceptance boundary |
| --- | --- | --- |
| I1 / ING-01 | OTLP is the primary standard entry for logs, metrics, traces and compatible GenAI instrumentation; support additional formats through adapters | Versioned normalization preserves source identity; Prometheus-compatible ingest can retain a specialized path |
| I2 / ING-02 | Metrics, logs and traces have independent logical processing pipelines | Separate buffering, scaling, indexing and retention strategies are permitted; one physical pipeline is not mandated |
| I3 / ING-03 | Build AI observation projections asynchronously from canonical execution | Projection/evaluator outage does not block ordinary telemetry intake or source responses |
| I4 / ING-04 | Publish explicit delivery guarantees and states; tolerate retries/duplicates | Document success, partial success, rejection, retryability and stage-specific lag; no global exactly-once claim |
| I5 / ING-05 | Authenticate, resolve authorized tenant scope, validate and apply capture/redaction policy before platform durable persistence | Includes temporary spools, WALs, queues, diagnostic logs and optional payload stores; no bypass through a secondary adapter |
| I6 / ING-06 | Rebuild derived observations/indexes/quality aggregates from retained authority | Rebuild cannot recover expired/redacted/never-collected data and cannot bypass current authorization |

Flow: source/collector → authorized admission and privacy → signal-specific write path → configured durability/storage → query visibility. Canonical traces additionally feed asynchronous AI projections; authorized evaluation submissions/feedback have their own APIs and worker path. Evaluation does not sit in the telemetry critical path.

Independent source collectors may buffer data before platform admission under the source owner's capture policy. I5 governs data entering platform-controlled durable storage; deployments must also configure source-side privacy when unredacted collector disks would violate customer policy.

A durability contract must name the actual failure scope it survives (process, node, disk or replica failure), when acknowledgement occurs and when the source may release buffered data. A memory admission acknowledgement cannot silently be marketed as durable delivery. Different adapters may expose different guarantees if explicitly documented.

OTLP has full-success, partial-success and failure semantics. In particular, a populated partial-success response is not a generic retry signal for the entire batch. Implement protocol-specific retry behavior; report rejected counts/reasons without echoing sensitive payloads [R26]. Collector persistence has finite capacity, retry and disk-failure limits [R24].

Unselected: receiver/distribution choice, queue product, WAL design, partitions, replication/fsync boundary, batching, retry values, idempotency key format, normalization schema and SDK compatibility matrix. Each selected adapter must publish its actual capability and loss envelope before release.

## 22. Semantic evidence, context, agents and evaluation

### 22.1 Evidence API and deterministic execution

**LOCKED responsibilities; exact endpoints and schemas DEFERRED.** Expose both authorized raw telemetry access and semantic evidence operations. The Evidence Service remains independently usable by customer agents without the built-in Investigation Runtime. REST/gRPC/SDK and optional MCP are transport choices; MCP is not the internal architecture.

Candidate capabilities retained from the blueprint are service discovery/context/health, bounded metric queries, log search/aggregation, trace lookup/search, agent-run retrieval, recent changes, time-window comparison and evidence correlation. Existing Section 8 candidates remain valid design examples. Neither list is a frozen endpoint inventory.

The agent chooses investigative intent; a deterministic planner/executor validates and runs bounded queries. Derive tenant/resource scope from verified identity. Enforce time/result/byte/cost/concurrency budgets, cancellation, deadlines and pagination. Validate backend-native escape hatches with the same controls. Return source references, transformation lineage, effective coverage, freshness and structured partial/unavailable errors. Reauthorize evidence dereferences; a saved handle is not a permanent access grant.

Keep observations/evidence, hypotheses and supported conclusions as distinct logical records. A semantic summary is derived evidence with cited inputs and transform version; it cannot manufacture a causal fact. Findings may be supported, contradicted, unresolved or limited by insufficient evidence. These are conceptual categories, not final enums. Do not require uncalibrated numerical LLM confidence scores.

### 22.2 Operational Context Service — CTX-01–CTX-06

| ID | Selected responsibility | Boundary |
| --- | --- | --- |
| CTX-01 | Structured service/resource graph: owners, environments, dependencies, deployments, infrastructure and telemetry | A logical graph does not require a graph database |
| CTX-02 | Source, observation/update time, version and freshness for context facts | Contradictions/staleness remain visible; no unsupported “current” assertion |
| CTX-03 | Distinguish desired/declarative state from discovered/observed state | Git/IaC configuration is not evidence that the live resource matches it |
| CTX-04 | Documents complement structured authoritative context | Text/semantic retrieval is useful; vector search is not the whole knowledge model |
| CTX-05 | Historical knowledge is validated and attributable | Prior agent conclusions do not automatically become trusted facts |
| CTX-06 | Company customization through versioned APIs/configuration | Organizations can extend resource relationships, policies and integrations within shared security |

Context categories: declarative service ownership, runbooks and SLOs; discovered Kubernetes/cloud resources and dependencies; historical incidents and validated corrections. Support push updates and periodic reconciliation as design directions. Exact integration inventory, conflict resolution, graph schema, search/index technology and refresh intervals remain DEFERRED.

Retrieved documents, logs and external tool outputs are data. Their text cannot modify task scope, permissions, tool policy or egress rules. Context is not the policy authority.

### 22.3 Investigation runtime and state

The replaceable worker consumes the same evidence/context APIs as external agents. Separate agent compute from ingestion, query execution and evaluation compute; use tenant budgets and resource isolation so an investigation cannot exhaust critical write resources.

Preserve the approved lifecycle responsibilities in Section 10: trigger, establish scope/context, form alternatives, retrieve evidence, test claims, expose gaps, produce cited findings and collect feedback. Persist auditable task/run/attempt identity, relevant agent/model/tool/prompt/context versions, permitted tool/evidence references, checkpoints and costs under retention policy. Private internal model reasoning is not required telemetry.

Completion, cancellation and restart must be observable. A crash or retry cannot silently erase prior attempts or grant broader access. Exact orchestration, checkpoint store, retry policy and worker framework remain deferred. Proposed remedies must cross an independently authorized action boundary with configured approvals and outcome verification. Production write privileges are not implied by investigation access.

### 22.4 Evaluation service and quality architecture

Evaluation is a distinct asynchronous service with workers. It supports code, permitted model judges, human annotation and external scores. Targets include observation, run, session and experiment output; workflows include production sampling, historical reevaluation, datasets, offline experiments and regression comparison. Release sequencing is deferred.

Evaluation must record target/version, evaluator/rubric/model/config version, attempt status, permitted supporting evidence, result and correction/supersession lineage. Separate evaluator health/latency/cost from the target's quality. Apply shared authZ when scheduling, retrieving targets, invoking tools/models and publishing results. Isolate untrusted code evaluators; choose the mechanism before enabling them.

Prevent uncontrolled evaluation recursion: instrument the platform's workers, but make eligibility/exclusion and budgets explicit before enabling automatic evaluation of evaluator traces. Aggregates require declared populations, denominators, sampling and missing/failed/skipped treatment. Compare agent/evaluator versions deliberately; do not mix incompatible scoring definitions into a single unexplained success rate. Canonical results remain authoritative [R21–R23].

### 22.5 Deployable services and optional hybrid

Implementation responsibilities may be packaged as ingest-gateway, telemetry-query, platform-api, context-service, evidence-service, agent-worker, evaluation-worker and optional web-ui. Names are illustrative. They are independently deployable/scalable responsibilities; a local combined distribution is permitted. Async projection ownership is in the Telemetry Data Plane; Intelligence serves the projection through authorized APIs and owns evaluation semantics. No fifth plane is introduced.

Headless operation and split self-hosted UI are supported product modes. A complete local management/configuration/policy authority is required for self-hosted core operation. Hosted UI/control may be added later as an optional client or explicitly delegated manager. It cannot become an unapproved dependency for local ingest, routine alerts or administration.

Raw telemetry, protected payloads, service context, investigation state, evaluation records and privileged action execution stay within the customer trust boundary unless explicit policy permits otherwise. External model calls are egress and require configured destination/content rules. Local inference remains possible. Remote UI needs an approved network path, authentication and backend enforcement; CORS alone provides none of those.

| Failure | Required independence / limit |
| --- | --- |
| UI or optional hosted management unavailable | Local ingestion, queries, routine alerts, APIs and enabled workers continue |
| Agent/evaluation worker or external LLM unavailable | Traditional ingest/query/alerts and management continue; job lag/failures visible |
| Evidence/context service unavailable | Raw telemetry and deterministic alerts continue; investigations report missing inputs |
| Local management unavailable | Existing operations may continue only with valid local credentials/policy within defined freshness; high-risk or unverifiable authority fails closed |
| One signal store unavailable | Other healthy signal paths remain usable; evidence reports partiality; failed path uses declared buffering/admission policy |
| Query/AI load saturated | Ingestion and routine alerts retain agreed protected resources; throttle/cancel expensive reads |

Exact offline credential windows, revocation behavior, network topology and recovery SLOs must be selected and tested. This matrix does not promise indefinite authorization caching or availability through failure of required durable storage.

## 23. Recovery architecture and benchmark suite — REC-01–REC-06

### 23.1 Why recovery is a separate requirement

The owner reported that a company Vector collector accumulated more than 24 hours of telemetry during an internet outage, then OpenObserve caught up in roughly one hour using 16 threads. **This is user-reported operational experience, not an independently reproduced measurement, language benchmark or universal requirement.** Signal mix, volumes, hardware, thread meaning, configuration, continued live traffic and the exact completion boundary were not established.

Rust alone cannot explain that observation. Buffers, acknowledgement behavior, batching, compression, write durability, network/storage bandwidth and concurrent work all matter. The platform therefore requires explicit replay/recovery design and measurement in addition to steady-state throughput.

### 23.2 Locked recovery responsibilities

| ID | Decision | Required behavior |
| --- | --- | --- |
| REC-01 | Durable replay and controlled backpressure | Configured source/platform queues retain retryable data within declared capacity/failure scope; restart/reconnect resumes; overflow has explicit block/retry/drop disposition and observable counters |
| REC-02 | Fresh-versus-backlog scheduling | Support bounded scheduling classes and tenant fairness; protect fresh telemetry and ensure backlog progresses; logical lanes need not be physical queues |
| REC-03 | Late and out-of-order arrival | Preserve original event time plus ingestion/visibility time; declare signal-specific acceptance windows; handle query/cache/alert/evaluation implications and expose incomplete replay coverage |
| REC-04 | Adaptive bounded concurrency | Adjust admitted/in-flight work to backend latency, throttling/errors and resource pressure within configured bounds; bound memory/queues and avoid retry storms |
| REC-05 | Explicit delivery states | Accepted, durable, queryable and processed are separate milestones; distinguish rejects, partial results, duplicates, drops and pending work; queue drain is not proof of end-to-end completion |
| REC-06 | End-to-end recovery benchmarks | Measure source outage through durability, query visibility and optional projection/evaluation recovery under concurrent live traffic, queries and background work |

REC-01 is finite-capacity reliability, not unconditional zero loss. Publish overflow, retention, disk failure and retry limits. An explicitly chosen lossy profile must identify loss, and cannot silently satisfy a lossless benchmark. Vector's buffering model and OTel Collector resilience document finite buffering/failure boundaries [R24, R27].

REC-02 may reserve or weight capacity for both live traffic and backlog, with hard admission ceilings. Exact weights, minimum progress, ordering and fairness algorithm are deferred. New-over-old scheduling can create out-of-order samples; enable it only where the selected backend/window and downstream semantics support it. vmagent documents concurrent fresh/backlog paths and these limitations [R28].

REC-03 requires documented historical-age/future-skew/out-of-order acceptance per signal and tenant. Accepted late data must be queryable at original event time. Rejected/expired data needs an attributable disposition, not silently altered timestamps. Cache invalidation, recording rules, alert notifications and evaluation target revisions must have explicit policy; replay must not accidentally fire old production notifications as if they were current. Mimir's documentation shows that late data affects query caching and rules [R29].

REC-04 requires a measurable stable controller or justified equivalent bounded strategy, not a particular algorithm. Provide a fixed-concurrency mode for comparison and diagnostics; cap retries with jitter/backoff. Separate CPU-heavy parsing/compression from asynchronous I/O so runtime workers yield. Vector ARC is a design reference [R30]; Tokio fairness depends on bounded tasks and nonblocking work [R31].

### 23.3 Delivery state and loss accounting

| Milestone | Meaning | Must not imply |
| --- | --- | --- |
| Accepted | Admission/validation passed for identified records | Disk persistence or complete query visibility |
| Durable | Configured persistence/replication boundary reached | Survival of failure outside that declared scope |
| Queryable | Authorized queries can retrieve committed records for the relevant signal/time | AI projections, compaction or evaluation finished |
| Processed | Specified derived processing stage completed | Every optional downstream workflow completed |

These are logical milestones, not a fixed wire enum or requirement for per-record status RPCs. Define stage-specific watermarks/counters/probes that can substantiate the claims. Include partial batch acceptance/rejection and ambiguous acknowledgement failures. Keep source submission counts, logical identities, retry attempts and physical duplicates distinct. A duplicate attempt is not necessarily a second logical event; conflicting copies need a defined reconciliation policy.

Reconcile produced/eligible records against pending, queryable unique records and explicitly disposed records under the selected model. Report unexplained gaps separately. Physical downstream duplicates, unsupported deduplication and probabilistic checks must be disclosed. Counts alone cannot prove content correctness; use deterministic IDs/checksums and representative value/relationship checks where supported. Do not require a custom per-event ingest ID to become a normal metrics label.

### 23.4 Recovery capacity model and reference scenario

For a constant live rate lambda, backlog B and sustainable total useful processing capacity mu at the same completion boundary, recovery time is approximately B / (mu - lambda), requiring mu > lambda. A 24-hour backlog cleared in one hour while the original live rate continues implies about 25 times the steady-state useful capacity (24 times backlog plus 1 times live). This is an illustrative fluid-queue calculation, not a measured product claim. Compression, bottleneck changes, compaction, multiple stages, retries and autoscaling may invalidate a single-rate approximation.

**Reference scenario REC-REF-24:** run a 24-hour source-to-backend disconnect, preserve source data durably, reconnect while live traffic continues, and evaluate a one-hour catch-up aspiration. Include a constrained profile described as 16 threads only after defining which workers/runtime threads and the actual CPU quota. Sixteen threads are not automatically sixteen cores or sixteen vCPUs. Use the user's experience as motivation; select actual release SLOs through the workload charter. Faster scaled/compressed simulations may support development, but do not replace a wall-clock endurance run for a production reliability claim.

### 23.5 Required failure/recovery scenarios

- Short and prolonged network loss, timeout/acknowledgement ambiguity, throttling and reconnect storms; include REC-REF-24 as a measured reference or explicitly unrun case.
- Collector and ingest process restart during buffering/replay; node/disk loss according to declared durability scope; disk full, queue full and retry expiry.
- Slow/unavailable signal store, bandwidth/disk constraints, projection worker outage and delayed evaluation backlog.
- Duplicate/reordered batches, late spans, incomplete traces, poisoned records, expired/denied payloads and cross-tenant replay attempts.
- Replay with ongoing live traffic, representative raw/semantic queries, deterministic alerts, compaction and AI/evaluation activity. Isolated recovery tests alone are insufficient.
- Noisy-tenant pressure, fresh-data priority and backlog progress; compare fixed and adaptive concurrency; test reduced capacity and overload, not only unconstrained scaling.

### 23.6 Benchmark measurements and acceptance

Report offered, admitted, durable and queryable rates in both signal units and bytes; source backlog bytes/age; time to reconnect, first fresh visibility and full eligible backlog visibility; fresh-data P50/P95/P99 lag; projection lag and evaluation backlog separately; missing/rejected/dropped/duplicate/conflicting data; CPU, RSS/peak memory, allocations/GC where applicable, disk/network I/O, storage amplification and cost. Report alert freshness and query tail latency during recovery.

Measure the slowest relevant durable/queryable stage, not only intake API throughput. Report post-ingestion compaction/settling separately. Define recovery end from durable/queryable watermarks and integrity checks; source queue empty is insufficient.

Before a pass/fail run, declare workload, hardware/resource limits, engine/collector versions, topology, durability, replication, retention/lateness policy, concurrency and batching, active live rate, query mix, allowed loss/duplicates, freshness/backlog SLOs and cost ceiling. Pass requires correctness, no unexplained loss, bounded resources, tenant isolation and the agreed fresh/backlog completion targets for that profile. Until numbers are approved, outcomes are measurements, not a parity or release-pass claim.

## 24. Language strategy and performance validation

### 24.1 Rust-first preference supersedes Go-first

**PREFERRED direction approved after the outage analysis:** use Rust for backend code the project owns: ingest admission/routing/processing, telemetry adapters/query gateway, evidence/context services, management APIs, authorization enforcement integration and AI observation projections. Prefer Rust if future owned storage/query components become justified. This preference does not decide to build a storage engine.

Use Python for pluggable investigation/model orchestration and evaluation workers. Use TypeScript for the optional default web UI. Client SDKs may use their ecosystem's languages. Existing OTel Collector distributions, VictoriaMetrics and other Go components remain independent dependencies; do not rewrite them for language uniformity. Go may be appropriate for custom Collector extensions, operators or providers when justified.

Rust is favored for explicit ownership/allocation control, predictable resource design under replay and analytical workloads, safe concurrency and access to Arrow/DataFusion. DataFusion is a Rust query-engine ecosystem reference, not the selected platform engine [R32]. Rust does not supply bounded queues, fairness or recovery automatically, and it can still allocate excessively, block runtime threads or run out of memory.

Go remains a credible alternative with mature infrastructure libraries and accessible concurrency. Its concurrent GC involves CPU/memory trade-offs; low memory limits and high allocation pressure can reduce progress [R33]. This does not establish that Go cannot meet the requirements. Compare measured useful work and tails under equal semantics; do not infer a language verdict from two different products or older isolated case studies. Rust complexity, build times, contributor onboarding and implementation quality are material costs.

### 24.2 Required production-shaped Rust-versus-Go prototype

**Required before broad owned-backend commitment.** Implement the same representative vertical slice in both languages: real protocol decoding and validation, shared-authZ enforcement, capture/redaction, batching/compression, bounded async I/O, durable retry/replay path, identical signal-store adapter, query/evidence response serialization and asynchronous projection handoff. Use a real selected candidate store/queue where feasible; label substitutions. A no-op HTTP benchmark cannot settle this decision.

Match functional semantics, durability boundary, payloads, compression, batching, auth policy, storage/network topology, resource quotas and background workloads. Pin compiler/runtime/library versions and release-build options. Give both implementations competent idiomatic tuning; record optimization time. Where ecosystem libraries or engine integration force different designs, report the difference as a stack comparison rather than isolate it as language causality.

Run warm/cold and repeated trials with sustained load, bursts, deep/wide agent traces and large permitted payloads; include mixed ingestion/query/compaction/evaluation activity and the Section 23 recovery suite. Report distributions, run-to-run variability, errors and raw configuration/results. Record CPU quota versus actual OS/runtime threads, Go GOMAXPROCS/GC settings and Rust runtime/blocking-pool limits. Include the defined 16-thread reference profile plus a resource-scaled comparison; do not tune one variant by dropping validation or reducing durability.

The decision record must cover throughput, P95/P99 latency, steady/peak RSS, allocation/GC behavior, recovery to queryable state, fresh/backlog fairness, resource/cost efficiency, correctness and maintainability. Include development/debugging effort, contributor skill needs, compile/build friction and operational complexity.

**Acceptance:** both variants must satisfy the same correctness/security/recovery gates before performance comparisons count. Review against the predeclared workload/SLO/cost charter. Rust remains preferred if it meets those gates with acceptable delivery/maintenance cost and supports long-term requirements. A failure or material trade-off triggers a documented decision with the owner; it does not silently revert to Go. No numeric Rust-over-Go speedup is a required outcome.

### 24.3 Four benchmark suites

| Suite | Workload | Required comparison / measures |
| --- | --- | --- |
| Traditional telemetry | Separate metrics, logs and traces, then concurrent reads/writes; series churn, search selectivity, retention/indexing | VictoriaMetrics/Mimir for matching metrics paths, OpenObserve/Loki for logs, OpenObserve/Tempo for traces where capability matches |
| AI observability and evidence | Deep/multi-agent traces, large optional content, run/session lookup, semantic correlation/context, late scores and quality analytics | Projection correctness/lag, evidence provenance/completeness, bounded retrieval cost, evaluator throughput and reproducibility |
| Mixed-load isolation | Ingest + raw/semantic queries + routine alerts + compaction + projections/evaluation | Query/alert tails, tenant fairness, protected ingest, memory/cost stability; compare enabled and disabled AI workloads |
| Reliability and recovery | Disconnect/restart/overflow/reorder/late data; backlog replay with live traffic | Section 23 end-to-end milestones, integrity, fresh/backlog fairness and resource/cost envelope |

Reference projects are models and guides. Grafana's UI/server is not itself a substitute for benchmarking the corresponding Mimir/Loki/Tempo engines. Select equivalent durability, replication, sampling, indexes, retention and query semantics. Publish relevant feature gaps rather than reporting a misleading aggregate “winner.” The goal remains matched-peer fitness on representative agreed workloads (REQ-041, Section 30), not beating every mature system.

## 25. Implementation gates, unresolved hard choices and next steps

### 25.1 Locked, preferred, proposed and deferred

| Category | Current contents | Change rule |
| --- | --- | --- |
| Locked architecture | Four planes, complete headless core, shared authZ/local authority, deterministic telemetry/alerts, three Evidence Contracts/six principles, A1–A8, D1–D6, I1–I6, evidence/context boundaries, REC-01–REC-06 | Preserve; conflicting changes require explicit ADR |
| Approved preferences | Rust owned backend, Python AI workers, optional TypeScript UI; reuse proven independent OSS | Validate production slice; document material exceptions |
| Proposed representations/defaults | Candidate JSON/enum/tool names, metadata-first capture default, exact logical job states, at-least-once/idempotent handoff mechanism | Prototype and review before stable schema/policy; not implicitly locked |
| Deferred hard choices | Storage build/integrate scope, products, OSS license, public schemas, policy engine/propagation, release workload/SLOs, hybrid connectivity | Resolve only when the implementation task reaches the consequential choice |
| Acceptance criteria | TEST-001–TEST-055 plus suites and prototype procedures | Required future evidence; none are reported as executed by this architecture document |

### 25.2 Genuine unresolved decisions

| Choice | Why it matters / when required | Recommended next action |
| --- | --- | --- |
| Owned storage engine versus integration/distribution | Changes project scope, staffing and operations; must precede major storage implementation | Start with candidate adapter prototypes; decide ownership scope from workload results |
| Workload and quantitative acceptance charter | Without volume, cardinality, trace/payload distributions, retention, hardware and cost envelope, “comparable” cannot pass/fail | Collect representative anonymized shapes; agree profiles and thresholds before scored benchmarks |
| Language commitment | Switching later is expensive; preference is not measured evidence | Run production-shaped Rust/Go gate, then record final commitment/trade-offs |
| Durability/ordering/late-data policies | Determines source release, failure loss envelope, backend compatibility and recovery semantics | v0.6 proposes a `local_sync` single-node default with node-loss limits stated; node-loss protection remains OPEN. Pick and test per-adapter acknowledgement boundary, historical windows and overflow policy (Section 27) |
| Public schema and lifecycle | Completion, revisions, deduplication and result semantics affect compatibility and correctness | Validate D/I/REC examples; freeze only after real adapters and failure tests |
| AuthZ model/engine and offline operation | Shared model is locked; cache/revocation/lifetime trade-offs remain | Define threat/availability cases and local enforcement tests before production exposure |
| Capture, deletion and reproducibility policy | Evaluators may need content that is withheld or later removed | Select defaults/retention/deletion propagation before real sensitive capture |
| OSS license and dependencies | Pure OSS direction is locked; exact license and redistribution conditions are not selected | Resolve before public release or mandatory dependency adoption |
| Initial feature/release scope | Full vision exceeds the first vertical slice | Choose minimum deployable headless path and evaluation workflow after prototype evidence |
| Optional hybrid | Hosting/network/metadata/policy authority is consequential | Defer until a hosted edition is explicitly pursued; preserve local independence now |

There is no demonstrated fundamental contradiction among the approved requirements. These are decision gates for implementation and release, not reasons to reopen the approved architecture. Capacity and recovery aspirations may conflict with a chosen budget/hardware profile; surface the measured trade-off rather than promising all three unconditionally.

### 25.3 Immediate sequence

1. Maintain this specification as the single architectural lineage. Reuse the existing document workspace; do not fork another architecture or start a parallel design conversation. Word is generated from the same Markdown.
2. Define the benchmark workload/acceptance charter and production prototype slice, including the owner's outage reference and exact completion milestones.
3. Implement Rust and Go variants with one metrics candidate and one log/trace candidate as needed to exercise the same contracts; retain backend-only operation and shared authorization. Full TEST-038 is now a P6 exit (owner approval e1814, Section 31.2).
4. Run correctness, isolation and failure/recovery gates, then performance comparisons. Use results to decide language commitment and storage ownership/candidates. The P2 G2 and P4 G2-M engine decisions follow Section 31.3 and need no TEST-038 results; language commitment and broad owned-backend commitment still wait for TEST-038 (Section 24.2).
5. Validate public evidence/execution/evaluation schemas and concrete policies before stable release. Resolve remaining hard choices only at their relevant gate.

The v0.6 revision's phases (P0–P7) and decision gates (G0–G6) are recorded in Section 31; they extend, rather than replace, this sequence.

### 25.4 Additional primary references checked for this revision

- **R26 — [OTLP specification](https://opentelemetry.io/docs/specs/otlp/).** Full/partial success, rejection and retry semantics; not a universal storage-durability promise.
- **R27 — [Vector buffering model](https://vector.dev/docs/architecture/buffering-model/).** Disk/memory buffering, capacity and backpressure rationale.
- **R28 — [vmagent persistence and processing order](https://docs.victoriametrics.com/victoriametrics/vmagent/#on-disk-persistence-and-data-processing-order).** Persistent backlog and concurrent fresh-data path; out-of-order compatibility limits.
- **R29 — [Mimir out-of-order ingestion](https://grafana.com/docs/mimir/latest/configure/configure-out-of-order-samples-ingestion/).** Historical data windows and implications for caching/rules.
- **R30 — [Vector adaptive request concurrency](https://vector.dev/docs/architecture/arc/).** Feedback-based request concurrency as an architectural reference.
- **R31 — [Tokio runtime](https://docs.rs/tokio/latest/tokio/runtime/).** Async runtime behavior and bounded-task/nonblocking fairness assumptions.
- **R32 — [Apache DataFusion introduction](https://datafusion.apache.org/user-guide/introduction.html).** Rust/Arrow query-engine ecosystem; not an engine selection.
- **R33 — [Go garbage collector guide](https://go.dev/doc/gc-guide).** Allocation, CPU/memory trade-offs and soft memory-limit behavior.

External documentation evolves. Pin versions and verify selected component behavior during implementation. Vendor performance reports and workload-specific language case studies are not imported as platform acceptance evidence. No external claim establishes that Rust universally outperforms Go, or that the owner's recovery result will reproduce on different workloads.

## 26. Independent peer-review resolution and implementation gates — v0.5.1

**Status and precedence.** This section records technical *conformance clarifications* derived from the three independent reviewer passes and their adjudicated cross-reviews. It is binding for the affected subsystem **when that feature is enabled**, within the scope of the previously CONFIRMED privacy, authorization, correctness, reliability and evaluation principles. It does not silently choose physical engines, numeric thresholds, full wire schemas, control-plane hosting, a specific authZ provider, or language performance winners. Exact mechanisms remain DEFERRED unless an approved requirement already determines them. In any conflict, the established CONFIRMED security/data integrity invariants remain controlling. No code, benchmark or security test is claimed to have executed.

**Review verdict:** No substantiated P0 architectural contradiction. One conditional P1 issue (derived confidentiality), ten P2 implementation gates and three P3 specificity/compatibility gates. Risks are hypothetical failure modes to test, not observed vulnerabilities in an existing platform. All reviewer source files remain unchanged.

### 26.1 Adjudicated review findings and required refinements

#### S01 (P1) — Derived-artifact confidentiality and authorized disclosure

**Gate:** Before sensitive summaries, reports, evaluation explanations, datasets, caches, indices, worker traces or exports are served.

**Conformance refinement:** The readership and egress policy of every source-derived artifact MUST authorize disclosure of its actual content. Preserve source dependency/classification lineage. Use inherited restrictions, authorized redaction or explicitly approved and audited declassification/aggregation as applicable. A citation or source-handle permission check alone cannot protect sensitive facts copied into a derivative. Revalidate source-dependent access when permissions or deletion state change. A separately authorized declassified publication follows its own declared policy; do not blindly require each aggregate reader to hold every original source ACL.

**Validation:** Two users have equal report visibility but different access to a canary-bearing source payload. Generate reports, evaluator rationales, dataset items, caches, excerpts, search snippets and exports. On read, rebuild, revocation and deletion, the unauthorized user must not obtain the canary unless an explicit audited declassification fixture authorizes the sanitized disclosure.

**Prior specification locations:** §§9, 17 A6–A7, 19, 22. **Primary reference:** https://www.openpolicyagent.org/docs/filtering

#### S02 (P2) — Authenticated producer attribution versus submitted identity claims

**Gate:** Before tenant/service writer isolation, canonical completion authority, deduplication or source-trust claims are enabled.

**Conformance refinement:** Record verified admission principal/channel separately from sender-supplied service names, trace/span/session IDs and parent links. Original W3C IDs and legitimate cross-service traces MUST remain intact. Tenant-scoped storage and authorization keys cannot grant rights from mere ID possession. Deduplication, overwrite, run completion and revision authority must respect declared producer trust; a tenant-wide collector attests collector provenance, not necessarily the emitting workload.

**Validation:** A service-A credential submits B identifiers, copied trace/span/session IDs, parent links and attempted finalization, including across tenants. Preserve authorized cross-service trace correlation but reject or label unsupported attribution and prevent overwrites, ACL changes or unauthorized membership/finalization. Rebuild must retain the same trust result.

**Prior specification locations:** §§7, 17 A1, 19, 21. **Primary reference:** https://www.w3.org/TR/trace-context/#security-considerations

#### S03 (P2) — Cancellation and residual-work accounting

**Gate:** Before bounded query execution, remote fan-out, retries, background scans or Rust/Go prototype performance sign-off.

**Conformance refinement:** Distinguish cancellation requested, confirmed termination and work that may outlive client completion. A timed-out response MUST NOT free all accounting while unbounded local/remote work continues. Charge work until confirmed completion or admit it into an independently bounded orphan/quarantine budget. Propagate deadlines, bound blocking pools and fan-out; choose cooperative cancellation or isolated noncooperative execution. No blanket assumption that closing a connection cancels backend work.

**Validation:** Repeatedly timeout a noncooperative blocking task and a backend scan ignoring disconnects. Measure actual outstanding operations, cancellation-to-stop lag and retry accumulation while verifying protected ingest/alert capacity. A fast timeout response alone is not a passing result.

**Prior specification locations:** §§8, 22, 23–24. **Primary reference:** https://docs.rs/tokio/latest/tokio/task/fn.spawn_blocking.html

#### S04 (P2) — Stateful metric transformations during replay

**Gate:** Only where selected paths perform delta/cumulative conversion, aggregation or another stateful metric transform.

**Conformance refinement:** For every stateful metrics transform, define stream identity, single logical writer/partition ownership, start timestamp and reset epoch, recovery checkpoint and failover/reshard behavior. Splitting fresh/backlog lanes or replay workers MUST preserve declared count, rate, histogram and temporality semantics. Native delta/pass-through paths need not implement an unnecessary accumulator.

**Validation:** Golden delta/cumulative and histogram streams are replayed through duplication, reordering, crashes, worker redistribution and ownership transfer. Verify derived rates and values with declared reset/disposition behavior, not merely record counts.

**Prior specification locations:** §§7, 21, 23. **Primary reference:** https://opentelemetry.io/docs/specs/otel/metrics/data-model/

#### S05 (P3) — GenAI log-event and cross-signal compatibility disposition

**Gate:** Before claiming support for a particular OpenTelemetry GenAI convention version, content mode or evaluation event.

**Conformance refinement:** Publish a versioned SDK/convention capability matrix describing whether each accepted GenAI LogRecord or event is linked/promoted into an AI observation or evaluation, retained only as raw evidence with an explicit limitation, or rejected as unsupported. Preserve trace/span/response/event identifiers. Correlate late/orphan or cross-signal events only where the adapter claims that behavior; never invent a missing span or treat ingest success as proof of AI projection success.

**Validation:** Exercise content-on-span, content-as-event, both, and evaluation events without retained spans, including out-of-order delivery, retries, crashes and rebuild. Every claimed mapping is stable and avoids duplicate scores; unsupported modes are visible.

**Prior specification locations:** §§17 A1, 21. **Primary reference:** https://github.com/open-telemetry/semantic-conventions-genai/blob/4181b1ebe55da7edb3538636c45ae64af369b5ef/docs/gen-ai/gen-ai-events.md

#### S06 (P2) — Evaluation attempt input identity and evidence resolution

**Gate:** Before retryable evaluation and any fixed-input or reproducible-judgment claim.

**Conformance refinement:** Every published evaluation MUST identify its winning attempt, evaluator/config versions and declared input identity/reproducibility mode, with resolution time, coverage and permitted query/source lineage. A query fingerprint is not an immutable input snapshot. Mutable or later-deleted inputs remain explicitly qualified. A bounded judge-input digest or snapshot is one permitted mechanism; a full manifest of all source records or globally consistent cross-store snapshot is NOT universally required.

**Validation:** Resolve evidence, inject late records, crash a judge and retry with changed query results. Verify each published judgment attributes the actual winning input and indicates when attempts used different evidence. Equal query fingerprints cannot masquerade as identical fixed evidence.

**Prior specification locations:** §§8.5, 19, 22.4. **Primary reference:** https://langfuse.com/docs/evaluation/evaluation-methods/llm-as-a-judge

#### S07 (P2) — Correction-safe quality metrics and publication semantics

**Gate:** Before exporting production quality metrics derived from revisable/superseding evaluations.

**Conformance refinement:** Distinguish immutable judgment/attempt event counts from the *current selected judgment per evaluation target*. Quality trends MUST declare eligible/evaluated denominator, supersession, as-of view, target-time versus publication-time windows and writer/rebuild semantics. Monotonic event counters must not be labelled current success counts; gauges cannot retroactively rewrite previously scraped history. Keep canonical evaluation history authoritative.

**Validation:** Pass → fail → corrected result, late judgments, two exporter replicas, restart, rebuild and retention expiry. Current-view exports agree with canonical quality analytics for the same population/time/as-of; event-count exports remain honestly labelled.

**Prior specification locations:** §§17 A5, 19 D5–D6, 22.4. **Primary reference:** https://prometheus.io/docs/concepts/metric_types/

#### S08 (P2) — Evaluator validity before accuracy or automation claims

**Gate:** Before a judge score is marketed as accuracy, used for trusted incident conclusions, deployment gates or quality alerts.

**Conformance refinement:** Versioned evaluators require task-relevant validity evidence: held-out labeled or deterministic cases where available, error/agreement analysis, abstention and repeatability behavior, and adversarial answer-content tests. Store validation status and limitations with the evaluator version. Exploratory or external scores MAY be recorded without validation but MUST NOT silently be described as independently verified accuracy.

**Validation:** Test correct/incorrect diagnoses, missing evidence, unsupported causal claims, verbosity bias, explicit instructions to manipulate the grader and evaluator-version change. Enforce declared task-specific criteria before high-stakes promotion; do not impose a universal model/judge threshold or compulsory ensemble.

**Prior specification locations:** §§17 A4–A5, 22.4. **Primary reference:** https://aclanthology.org/2024.emnlp-main.427/

#### S09 (P2) — Backend-native query capability and egress confinement

**Gate:** Before enabling SQL/LogQL/PromQL escape hatches, UDFs, federation or powerful backend-native query features.

**Conformance refinement:** Query budgets, row filters and tenant predicates are insufficient to constrain all backend capabilities. Each adapter MUST publish a permitted data-only subset, least-privileged backend role and explicit decisions for URL/file/network/UDF/executable/catalog/settings features. Deny unapproved server-side egress with enforceable network/credential policy; authorized federation remains possible. Engine-specific restrictions (such as read-only roles) must be verified, not assumed.

**Validation:** Attempt internal/external URL access, local file reads, UDFs, aliases, subqueries, settings changes and redirects with observable canary destinations. Neither successful nor rejected queries may perform unauthorized side effects. Repeat with actual chosen backend privileges.

**Prior specification locations:** §§8.1, 9, 22. **Primary reference:** https://clickhouse.com/docs/reference/functions/table-functions/url

#### S10 (P2) — Admission budgets before expensive decode or materialization

**Gate:** Before exposing each ingestion protocol or compressed-body adapter to untrusted or bursty sources.

**Conformance refinement:** Apply connection/body rate and size bounds as early as practical before expensive decode, normalization and queue admission. Limit compressed bytes, aggregate decompressed bytes, concurrent decoders, structural expansion and multiply-copied/fanned-out payload memory. Use global preauthentication limits before identity is known and tenant budgets once identity is verified. The rule does not demand authentication from unparsed telemetry or forbid bounded in-memory inspection before redaction.

**Validation:** Flood each enabled receiver with maximum valid compressed inputs, slow bodies, many fields, high structural depth and unauthorized requests. Confirm bounded prequeue memory/CPU, no accidental expansion beyond configured limits and continued progress for peers.

**Prior specification locations:** §§21, 23–24. **Primary reference:** https://opentelemetry.io/docs/specs/otlp/

#### S11 (P2) — Secret-safe IaC state, plan, import and rotation

**Gate:** Before supporting credential-bearing management resources through Terraform/OpenTofu or declarative providers.

**Conformance refinement:** Provide a documented and tested secret-reference or supported write-only/ephemeral path for credential resources; mark-as-sensitive or masked output alone does not prevent state/plan persistence. Define creation, refresh, import, drift, rotation and destroy semantics. Different client versions may have different capabilities; warn accurately when plaintext may persist in user-owned historical state, plans or backups.

**Validation:** Create, rotate, refresh, import, destroy and reconcile a credential resource with a canary. Inspect supported state/plan/log/error/export artifacts for the canary, while preserving stable plans and avoiding false claims about deleting external history.

**Prior specification locations:** §§4.3, 9, 13 TEST-010. **Primary reference:** https://developer.hashicorp.com/terraform/language/manage-sensitive-data

#### S12 (P3) — Headless first-owner bootstrap from empty identity state

**Gate:** Before claiming a clean-install headless deployment is self-sufficient.

**Conformance refinement:** Document operator/installation trust root, a secure atomic first-owner path, idempotent concurrent initialization, one-time credential consumption and the supported recovery procedure. Local operator-controlled provisioning or preseeded declarative configuration is acceptable; no universal remotely exposed first-admin endpoint is required.

**Validation:** Start with empty metadata/identity storage, no default UI, no hosted service and no manual database edits. Establish owner/service accounts, race an unauthorized bootstrap attempt, restart and retry initialization, verify token cannot be reused and perform the declared recovery procedure.

**Prior specification locations:** §§4, 9, 13 TEST-001. **Primary reference:** https://developer.hashicorp.com/vault/api-docs/system/init

#### S13 (P2) — Benchmark arrival model and coordinated-omission controls

**Gate:** Before scoring language, storage, query latency or outage-recovery performance.

**Conformance refinement:** Predeclare open- or closed-loop arrival semantics and workload rationale. Report scheduled, sent, completed, rejected, timed-out and unsent demand where applicable, distinguishing intended-arrival latency from completed-service latency and generator queue time. Do not invent failure latencies or silently drop censored work; benchmark generator saturation is a measured outcome, not an invisible reduction in offered load.

**Validation:** Inject a multi-second stall into a known profile. The harness must expose rate collapse, scheduled demand, drops/timeouts and tail impact rather than showing only fast completed requests. Closed-loop tests remain legitimate if honestly labelled.

**Prior specification locations:** §§23.6, 24.2. **Primary reference:** https://grafana.com/docs/k6/latest/using-k6/scenarios/concepts/open-vs-closed/

#### S14 (P3) — Deployment-level memory and pressure accounting

**Gate:** When running containerized memory-cost/recovery benchmarks or making OOM and resource-isolation claims.

**Conformance refinement:** Define measurement scope across ingest/query/workers and shared dependencies. On Linux container profiles record cgroup charged current/peak, anonymous/file/kernel categories and OOM/pressure/writeback events alongside process RSS and allocations; use equivalent platform measures elsewhere. Avoid double counting shared stores or mandating Linux cgroups for macOS/bare-metal operation.

**Validation:** Exercise replay, compaction and throttled storage under constrained memory. Correlate deployment charged memory/pressure and failure events with fresh-ingestion and alert latency; disclose shared-resource apportionment.

**Prior specification locations:** §§22.5, 23.6, 24.2. **Primary reference:** https://www.kernel.org/doc/html/latest/admin-guide/cgroup-v2.html

### 26.2 Additional acceptance tests — review gate traceability

Each gate applies only to the related enabled functionality. Severity indicates potential impact if an affected implementation violates a guarantee; it does not imply a present defect. A test may remain NOT APPLICABLE only with a documented explanation showing that the relevant feature/path is not implemented.

| Test | Review finding | Required pass condition |
| --- | --- | --- |
| TEST-042 | S01 (P1) | No protected content is disclosed via derived/cached artifacts without authorized policy/declassification |
| TEST-043 | S02 (P2) | Untrusted source claims cannot overwrite or authorize another producer while legitimate trace joins survive |
| TEST-044 | S03 (P2) | Timed-out jobs cannot create unbounded residual query work or bypass quotas |
| TEST-045 | S04 (P2) | Stateful metric replay matches declared temporality, writer and reset semantics |
| TEST-046 | S05 (P3) | Selected GenAI event modes link/promote or declare raw-only/unsupported behavior accurately |
| TEST-047 | S06 (P2) | Published evaluator result identifies winning attempt and actual input resolution mode |
| TEST-048 | S07 (P2) | Current quality aggregates reflect corrections; event counters are not misrepresented |
| TEST-049 | S08 (P2) | Judge-derived accuracy/automation claims meet documented validity checks |
| TEST-050 | S09 (P2) | Backend-native queries cannot invoke unapproved network/file/execution capabilities |
| TEST-051 | S10 (P2) | Compressed/decompressed and prequeue decode work stays bounded under adversarial load |
| TEST-052 | S11 (P2) | Supported secret-safe IaC lifecycle avoids canary exposure in state/plan artifacts |
| TEST-053 | S12 (P3) | Headless install securely establishes first authority from clean storage |
| TEST-054 | S13 (P2) | Known stalls are visible in offered demand, timeouts and tail-latency accounting |
| TEST-055 | S14 (P3) | Container memory pressure and shared cost are measured beyond process RSS |

### 26.3 Release and implementation sequence

1. **Before sensitive derived artifacts:** establish S01 confidentiality/disclosure policy and TEST-042; add producer attribution S02 when claims, joins, or authoritative run updates are accepted.
2. **Before enabling raw/native query escape hatches or untrusted ingestion:** validate S09 and S10; include cancellation S03 when query fan-out or noncooperative tasks exist.
3. **Before stateful metrics replay or complex backfill:** validate S04 and the existing REC-01–REC-06 tests; declare source ordering capabilities and limitations.
4. **Before GenAI convention compatibility claims and evaluator releases:** publish S05 compatibility matrix; validate S06 attempt lineage, S07 corrected analytics, and S08 judge validity for any accuracy/promotion claim.
5. **Before declaring IaC/headless support production-ready:** test S11 secret-safe credential handling and S12 secure bootstrap from empty storage.
6. **Before scored Rust/Go or engine benchmarks:** implement S13 load-generator accounting and S14 relevant deployment-level resource accounting alongside the existing benchmark/recovery suites.

### 26.4 Review integrity, limitations and unresolved choices

- The independent review material reported three isolated instances using the same underlying model family, separate web research and frozen reports before cross-review; independence does not imply three different model families or human reviewers.
- Cross-review **reduced** several initial severities and rejected remedies that would fragment valid distributed traces, require universal source manifests or prohibit legitimate policy-approved aggregation. These restrictions are intentionally absent from this addendum.
- Exact access/egress policy syntax, backend-native capability allowlists, metric reset/replay policy, benchmarking thresholds, observability storage implementation, source identity assurance and evaluator validation thresholds remain implementation-specific or DEFERRED within the original decision register.
- The original v0.5 Markdown and Word versions were materially equivalent by text/source-link audit. This revision preserves all REQ-001–REQ-039 and original TEST-001–TEST-041 identifiers, and introduces review gates TEST-042–TEST-055 without renumbering them.

## 27. Ingest log and delivery — TARGET, PROPOSED

**State: TARGET.** Nothing in this section is implemented. Every mechanism and number is PROPOSED (REQ-042–REQ-045 are PROPOSED and carry no numeric threshold); REQ-040 is CONFIRMED direction. Evidence labels: *Source*, *Observer recommendation*, *Hypothesis* (unmeasured).

### 27.1 Why the ingest log exists

*Source:* OpenTelemetry Collector queues are bounded, lose data on overflow or retry expiry, and can use a disk WAL or Kafka for restart recovery ([Collector resiliency](https://opentelemetry.io/docs/collector/resiliency/)). A Collector queue proves neither backend commit nor query visibility.

*Observer recommendation:* own the commit, because it gives per-tenant redaction before persistence, one meaning for success, and backlog signals agents can read. *Hypothesis:* the owned log is worth its cost versus Collector-direct. TEST-059 runs the Collector-direct path (N0) to the same store as the baseline; if N0 gives equal guarantees at lower cost, the owned log is dropped.

### 27.2 End-to-end data flow

```
producer / OTel Collector (its own bounded or persistent queue)
   │ OTLP gRPC or HTTP
   ▼
[1 admit]   pre-auth limits → authenticate → reserve decode budget → bounded decode
            → redact by capture policy → validate → reserve log bytes
   ▼
[2 commit]  ingest log, per signal and partition: group commit → sync ─► ACK to producer
   ▼
[3 index]   one consumer per store: batch → write → checkpoint after success
   ├─► logs store      ├─► metrics store
   ├─► spans store     └─► AI run projection (async, rebuildable)
   ▼
[4 publish] committed / indexed positions, oldest unindexed age, dispositions
   ▼
[5 query]   tenant-scoped planner, budgets, adapters ◄── context: services, deploys, changes
   ▼
[6 serve]   read-only investigation API, optional MCP wrapper ─► agents, UI, humans
            separate write API ─► evaluations and feedback
```

This keeps I1–I6. Signals keep independent logs, limits and consumers. A slow AI projection cannot stall commit or index; each consumer has a maximum lag, past which the projection is marked behind and later rebuilt from the retained store, so it never pins the log.

### 27.3 Ingest log contract

Small trait, three candidate implementations (all PROPOSED):

```
append(partition, encoded_batch) -> Position        // returns only after the declared sync
read(partition, from, max_bytes) -> [(Position, batch)]
checkpoint(consumer, partition, Position)
stats(partition) -> committed, oldest_retained, bytes
durability_class -> local_sync | replicated_quorum
```

- **Group commit.** One writer per partition combines waiting requests into one sync. One sync covers many requests and replaces all three CURRENT (v0.3, unmerged) commits. Consumer progress is a periodic checkpoint, not a per-request transaction.
- **Order of trial.** (a) SQLite in WAL journal mode with `synchronous=FULL`, one writer, encoded batches as blobs, reusing a tested dependency. (b) An append-only segment file or an embedded log library if (a) misses the component target. (c) A Kafka-class replicated log when node loss must be survived. Gate G1a.
- **Bounds.** Group by bytes, count and time. Starting hypotheses: 4 MiB or 5 ms; tune in TEST-057.
- **Sync failure.** Fault the partition, refuse new writes, recover by scanning on restart. Never retry a failed sync and then report success.

### 27.4 ACK meaning

| Class | Survives | Does not survive | Status |
| --- | --- | --- | --- |
| `local_sync` | Process crash and restart. Power loss only after the target filesystem and disk are tested | Disk or node loss | TARGET default, single node |
| `replicated_quorum` | Loss of a minority of replicas | Loss of quorum | DEFERRED to G1b |

No class acknowledges from memory. *Source:* OpenObserve's write path is WAL, then a searchable memtable, then Parquet, with single-copy exposure; `ZO_WAL_FSYNC_DISABLED` defaults to true and exact ACK ordering is unproven ([architecture](https://openobserve.ai/docs/architecture/), [variables](https://openobserve.ai/docs/administration/configuration/environment-variables/)). Durability must therefore be matched explicitly in any comparison (Section 30).

**OPEN owner decision (G1b):** whether single-node `local_sync` is acceptable for the first release. The TARGET default is yes, with node-loss limits stated in advance. Node-loss protection is not provided by `local_sync` and is not claimed.

### 27.5 Producer responses

*Source:* OTLP ACKs are one-hop; partial success carries rejected counts and must not be retried; 429/503 with `Retry-After` signal overload; lost replies can duplicate ([OTLP 1.12.0](https://opentelemetry.io/docs/specs/otlp/)).

| Condition | Response | State |
| --- | --- | --- |
| All records committed | 200 | Durable, maybe not yet queryable |
| Some records invalid or barred by policy | 200 with rejected count and reason class | Valid remainder durable. Do not retry |
| Malformed, unauthenticated, too large | 4xx, non-retryable | Nothing committed |
| Tenant budget exhausted | 429 + `Retry-After` | Nothing committed |
| Global budget, disk headroom or log fault | 503 + `Retry-After` | Nothing known committed |
| Reply lost after commit | Client sees a timeout | Durable. A retry may duplicate (§27.7) |
| Store down | 200 while log headroom remains, then 503 | Backlog grows and is visible |

The synced ACK, partial success, retry and ambiguous-commit semantics are scoped here and only here. A synced ACK means the batch reached the declared durability boundary; partial success is a committed subset plus an explicit rejected set; retry after a lost reply may duplicate and is resolved by §27.7; an ambiguous commit (no reply) is durable-but-unacknowledged and surfaced by watermark/duplicate accounting, never silently assumed to have failed.

### 27.6 Positions and watermarks

Per tenant, signal and partition, publish:

- `committed`: last synced position.
- `indexed`: highest position below which **every** record is written to the store or has a recorded disposition.
- `queryable`: equals `indexed` only if the adapter proves success implies visibility. Otherwise a probe advances it.
- `oldest_unindexed_age`, backlog bytes, drain rate, largest lateness seen, and counts of rejected, quarantined and duplicate-flagged records.

A watermark covers what reached Observer. It cannot show that producers sent everything, that sampling kept a trace, or that no later event will arrive for a past time. Coverage stays `unknown` upstream. Completeness information is never discarded as an optional optimization: withheld, truncated, sampled, late and duplicate-flagged dispositions are first-class and reported (REQ-044).

### 27.7 Identity and duplicates

| Case | Rule |
| --- | --- |
| Observer replays a batch | Record ID is assigned before commit and stored, so replay reuses it. Collapse by ID before counting |
| Producer supplies a stable event ID and revision | Deduplicate inside tenant and credential. Same ID with different content is a conflict, and both are kept |
| Span resent by the same credential with identical content | Collapse for counts, keep the attempt count |
| Same trace and span ID, different content or credential | Keep both and report a conflict (S02) |
| Identical logs without an ID | Keep all. If the whole batch matches a recent batch from that credential, flag `possible_retry`. Never drop |
| Rollups | Build only from deduplicated rows, by recomputing and replacing a window. Additive rollups need proven batch deduplication in the store |

The `possible_retry` batch flag is an original mechanism (*Hypothesis*: it keeps an agent from mistaking a retry for an error spike). Simpler alternative: no flag. TEST-061 forces lost replies and compares spike misreads with the flag shown and hidden; the flag is removed if there is no difference (REQ-046).

### 27.8 Remote work and lost slots

Every store call carries a store-enforced execution limit. When a reply is lost, the charge moves to a separately bounded orphan budget and expires at that limit plus a grace period. An adapter that cannot enforce a limit keeps the charge until a probe confirms termination. This removes both CURRENT (v0.3, unmerged) leaks (log charge until peer PID exit; trace charge for the process lifetime) and satisfies S03.

### 27.9 Request and payload limits

Replace the CURRENT (v0.3, unmerged) 64 KiB, 256-record and 12 KiB limits with configurable budgets. Starting proposals: 4 MiB compressed and 16 MiB decoded, with global pre-auth and per-tenant caps (S10). A span is never rejected only because one attribute is large; move the value to the protected payload store and leave its size, a tenant-keyed hash, capture status and reference on the span. The detached payload is written and synced in the same durability class as the referencing record before that record commits and is acknowledged, so a 200 never covers a span whose payload is not durable; if the payload cannot be made durable first, refuse the request or commit the span with an explicit withheld/missing status (no success for data promised but not durably stored). Orphan payloads (written but never referenced, or referenced but since deleted) are reclaimed by a bounded sweep after a grace period. A content hash is shown only with content permission, or is keyed per tenant, because a plain hash lets a reader confirm guesses about short secrets or prompts (S01). Without content permission, record the span as withheld.

### 27.10 Security: revocation and deletion (OPEN)

- **Redaction** runs before the log, so it covers replay, diagnostics and backups.
- **Protected content:** separate permission, short retention, audited reads, its own encryption keys.
- **Asynchronous indexing** writes as a service identity limited to the batch's tenant; committed batches keep credential ID and policy version.
- **Revocation:** stops new admission at once. **OPEN owner decision (G6):** whether already-accepted data from a later-revoked writer is indexed by default. *Observer recommendation:* index by default, with an operator quarantine option from a given time after a compromise. If approved at G6, this would replace the v0.2/v0.3 (unmerged) hold-on-revocation; that hold is preserved until the decision and is not superseded by this revision.
- **Deletion:** record a tombstone, apply it to log, stores, projections, caches, evaluation copies and payloads, then recheck on replay. Short log retention bounds the delay. Backups need an expiry date or key destruction.

### 27.11 Failure contracts and scaling

| Failure | Required behavior | Agent sees |
| --- | --- | --- |
| Store down or slow | Keep accepting within log headroom, back off with jitter | Rising lag, `PARTIAL` |
| Log disk reaches threshold | Refuse before the disk is full, never evict committed data | Refusal counts |
| Crash after write, before checkpoint | Replay the same record IDs | No inflated count |
| Bad record blocks a batch | Split the batch, quarantine the record with a reason, continue | Quarantine count |
| Late span | Keep original time, update the trace, mark affected rollups | Late count, gaps filled |
| One signal unavailable | Other signals work | Missing source named |
| Noisy tenant | Own queue share, scan budget and storage quota | Own throttling only |
| Backlog during recovery | Weighted share for live and old data, both progress | Both ages |
| Node loss under `local_sync` | Unindexed data on that node may be lost | Declared in advance |

Admission nodes hold no state beyond their log partition. Consumers scale on oldest age, drain rate and store pressure, not CPU alone. Partition metrics by stream so deltas and resets stay ordered (S04).

## 28. Typed signals and storage roles — TARGET, engine DEFERRED

**State: TARGET** for the fidelity and layout requirements (PROPOSED); **engine DEFERRED.** REQ-026, ADR-007, ADR-013 and ADR-A8 stay in force. No engine is selected.

### 28.1 Signal fidelity

| Record | Must preserve |
| --- | --- |
| All | Tenant, verified credential, claimed resource and scope, original, observed and ingested time, schema URL, dropped counts, capture status, ingest position |
| Log | Severity number and text, typed body, typed attributes, trace and span ID, flags |
| Span | Parent, links, kind, start and end, status, events including exceptions, sampling information when supplied |
| Metric | Unit, type, temporality, monotonic flag, start time, typed value, histogram buckets, resets, exemplars |
| LLM run | Run and session ID, agent, model and prompt versions, tool calls, retrieval references, usage, cost, evaluation target |

**Promoted fields.** Promote a short versioned list to typed columns: service, environment, version, deployment, severity, status, operation, duration, trace and span ID, run and session ID, model, tool and error type. Keep every other attribute typed in the row but off hot indexes. Field search covers promoted fields at first; unpromoted attributes remain searchable under a scan budget.

**Labels.** Run, user and trace IDs never become metric labels (REQ-017). Link metrics to traces by exemplar. *Source:* the ClickHouse observability schema guide prioritizes sort keys by frequent filters, materialized columns, incremental aggregates and Bloom skip indexes for IDs ([schema design](https://clickhouse.com/docs/guides/use-cases/observability/build-your-own/schema-design)). *Observer recommendation:* keep run/user/trace IDs out of metric labels and arbitrary attributes off hot indexes.

**Missing values.** Absent usage or cost stays absent, never zero. Withheld, truncated and missing fields are reported, never fabricated (REQ-044).

### 28.2 Storage candidates (engine DEFERRED)

| Role | First candidate to prototype | Compare against | Why first |
| --- | --- | --- | --- |
| Logs and spans | ClickHouse-class columnar store | Loki and VictoriaTraces adapters from v0.3, OpenObserve | Typed/materialized columns, frequent-filter sort keys, incremental aggregates, events and links |
| Metrics | An existing Prometheus-compatible engine | Columnar store | Temporality, staleness and query language already solved there |
| AI runs, sessions | A projection in the spans store | Separate store | Fewest moving parts |
| Protected payloads | Encrypted files or object store | Inline columns | Separate retention and audit |
| Control and context data | SQLite (single node) | PostgreSQL at G1b | Already used by v0.3 |

These are prototypes to compare, not selections (ADR-020).

### 28.3 Layout experiment before choosing (TEST-064)

Run both layouts on the same data:

- **L1:** order by tenant, service, time, plus a trace-ID-to-time lookup table.
- **L2:** the same order with Bloom skip indexes for trace ID and selected attributes.

Record bytes scanned per query, index size, write amplification, insert rate and p99 latency. The guide's example uses daily partitions and service, span, time and trace ordering, a third layout worth including. Evaluate tenant/service/time plus separate trace-time lookup versus Bloom pruning by bytes scanned, index cost and write amplification. Keep arbitrary attributes off hot indexes and run/user IDs out of metric labels.

### 28.4 Adapter contract

Each adapter declares whether success implies visibility, its batch deduplication, its server-side time limit, aggregate support, deletion method, and permitted native query subset (S09). At least two adapters must pass the same tests (TEST-011).

**Trade-off.** One columnar store simplifies cross-signal queries but concentrates failure. Use separate databases, pools and quotas per signal. The §27.5 failure matrix still applies; metrics should not share that process by default.

## 29. Investigation API — TARGET, PROPOSED

**State: TARGET; PROPOSED.** HTTP is the base API; MCP is a thin wrapper with no extra rights. Names are drafts.

*Source:* Grafana Cloud Investigations tests hypotheses across signals and cites outputs or panels, but excludes self-managed Grafana ([docs](https://grafana.com/docs/grafana-cloud/platform/grafana-assistant/platform/investigation/)). Langfuse MCP v4 groups metrics, pages compact summaries with cursors, and selects fields within explicit windows ([reference](https://mcp.reference.langfuse.com/)). *Observer recommendation:* use the same summary-first pattern over all signals (REQ-045).

| Operation | Returns | Main limit |
| --- | --- | --- |
| `describe_scope` | Services, environments, versions, fields, retention, watermarks | Authorized scope only |
| `aggregate` | Counts, rates, error share, latency quantiles by promoted field | Groups, time range, scan bytes |
| `compare` | Incident against baseline by service, operation, version or deploy, ranked by change with support counts | Two windows, top N |
| `search` | Compact records with a cursor | Rows, scan bytes |
| `sample_failures` | Representative failures and matched successful controls | N per group |
| `get_trace` | Skeleton first: IDs, parentage, timing, status, links, gaps | Spans, depth |
| `get_record` | Selected redacted fields. Content needs its own permission | Bytes, audited |
| `get_changes` | Deploys and configuration changes with source and freshness | Time range |
| `get_related` | Linked records and how each link was made | Hops, fan-out |

**Every response carries** the normalized query, requested and effective window, snapshot position, watermark, matched, scanned and returned counts, sampling and truncation flags, limitations, remaining budget, source IDs and evidence references.

**Budgets.** The server enforces time range, scan bytes, rows, response bytes, deadline and concurrency. The agent runtime counts tokens because the server does not know the model's tokenizer. Responses report bytes so clients can plan.

**Pagination.** Order by event time, then record ID. The cursor pins a snapshot of the `indexed` (or `queryable`) position per partition and excludes rows above it, so rows indexed after the snapshot cannot shift pages and rows already indexed above the watermark are not re-exposed. It is authenticated, expires, and is bound to tenant, subject and query; permission is rechecked on each page. If retention or deletion removed rows, say so. This fixes the CURRENT (v0.3, unmerged) gap at equal timestamps.

**Ranking.** Plain rate, error-share and quantile differences with a minimum sample. Results say "changed", never "caused".

**Links.** Each has a method: exact trace ID, span link, exemplar, deployment mapping or time window only. Time-only links are labelled as hypotheses. Join at query time; build a stored relationship table only if the Section 30 ablation shows a benefit.

**Writes.** Evaluations and feedback use a separate permission and endpoint, with fixture, evaluator and score versions; they never change telemetry.

**Alerts.** Routine alerts read the metrics store directly and never depend on this API or a model.

## 30. Performance and agent gates — direction CONFIRMED, numbers PROPOSED

**State: TARGET; direction CONFIRMED by the task, numbers PROPOSED.** No approved margin exists. All gates are NOT RUN and nothing here is measured.

### 30.1 What the peer evidence supports

*Source:* OpenObserve EE v0.90.3 loaded 2.75B generated Kubernetes logs in 8.08 h on an r7gd.2xlarge (8 vCPU, 64 GB RAM, 474 GB NVMe), about 94,500–94,900/s ([benchmark](https://openobserve.ai/blog/elasticsearch-openobserve-benchmarking/)). The about 883 B/document figure comes from a **separate** storage run; a combined ~83 MB/s figure is illustrative only and is **not** used as a rate. The page gives no matched span workload, speed-run payload, batch, saturation, or ACK/search percentiles. *Source:* Langfuse v3 reports hundreds of events per second, queues before ingestion, can return HTTP 207, and has no matched run throughput ([upgrade guide](https://langfuse.com/self-hosting/upgrade/upgrade-guides/upgrade-v2-to-v3)); its v4 sizing of 9 CPU / 21.5 GiB plus external blobs is a different rig ([scaling](https://langfuse.com/self-hosting/configuration/scaling)).

No published ceiling can be the gate. **Measure the pinned peer on our rig.** The published log rate is a planning figure only. For OpenObserve, use the reported run totals (about 95k/s) only as context; do not combine the storage run and the speed run for a rate.

**Log sizing (planning, illustrative).** `bytes = peak stored bytes/s × outage seconds × (1 + headroom)`. Sizing uses a declared example rate per profile, never a rate formed by combining the separate storage-run document size with the speed-run throughput. The CURRENT (v0.3, unmerged) spool holds only a fraction of a second at the peer's published rate, so a 24-hour outage belongs mostly in producer-side or replicated storage; each profile states its covered outage and its sizing basis.

### 30.2 Peer throughput gate (TEST-067)

For each signal separately, then mixed:

1. Same machine type, total resources, corpus, retention, query mix and typed fields for both stacks. Count every Observer process and its store.
2. Matched durability: peer sync enabled. Also report the peer's defaults, clearly labelled.
3. Find the highest rate with stable backlog through at least one full compaction cycle.
4. Count **unique, correct, searchable** records or complete LLM runs per second, not accepted requests.
5. Run at least five pairs in random order, plus peer-against-itself runs to choose the number of pairs.

**Proposed pass condition (PROPOSED, not approved):** the lower 95% bound of the paired throughput ratio is at least 1.00 and the median is at least 1.00. A lower bound below 1.00 is fail or inconclusive, never pass; peer-against-itself noise is used only to choose the number of pairs, never as a discount. Matched latency objectives (ACK, first search and full reconstruction at p50/p95/p99) are derived from the pinned peer's measured p50/p95/p99 at the same offered load, predeclared before any scored run, and met; there is no approved tail tolerance. No unexplained loss and no lost field. Full ingest throughput parity is required — no weakening via tolerances.

Peers: OpenObserve for logs and spans, Langfuse for LLM runs, and a metrics engine chosen at G2-M (P4 entry). Also run N0 (Collector direct to the same store) to expose Observer's own overhead.

### 30.3 Agent-effectiveness gate (TEST-068)

**Question.** With the same model and telemetry, does Observer help an agent reach a correct, supported answer more often or more cheaply than conventional tools?

**Controls.** Same model version, prompt frame, incident data, redaction, total budget and tuning effort. The conventional arm (C) gets competent native query tools and documentation over the same retained data. Freeze everything before opening the held-out set.

**Arms:** C (conventional); O0 (typed search + trace lookup); O1 (O0 + promoted fields, indexes, `aggregate`); O2 (O1 + relationships and change context); O3 (O2 + `compare`, `sample_failures`, skeletons — full product); O3-minus-X (full product without indexes, relationships or guided retrieval, one at a time). Keep the per-call deadline and scan budget equal across arms; otherwise an index can only show up as latency.

**Incidents.** Include deploy regressions, dependency failures, resource exhaustion, configuration errors, data-dependent faults, and LLM tool/retrieval/prompt faults; plus no-fault cases, misleading deploys, missing or sampled data, active backlog, conflicting duplicates and injected instructions in logs. Hold out whole fault types and services, not just instances.

**Scoring.**

| Measure | Definition |
| --- | --- |
| Supported solve (primary) | Correct component, fault type and onset, **and** every key claim resolves to an authorized record that supports it |
| Evidence validity | Share of citations that resolve and support the claim |
| Abstention | Correct abstentions on unsolvable cases; wrong abstentions on solvable ones |
| False accusation | Cause named in no-fault cases |
| Tokens per solve | **All** tokens including failed runs, divided by supported solves. Split input, cached and output |
| Effort | Tool calls, wall time, model cost, query cost |

Score structured answers by code; blinded human review for free text, with agreement reported.

**Statistics.** Pair by incident, repeat each arm per incident (the pilot sets the count), and compute intervals by resampling incidents, not runs. Report **paired confidence intervals** and **inconclusive cases** explicitly. Sample size is computed for the non-inferiority design below (no regression in accuracy, supported solves, evidence validity or false certainty, plus a measurable gain): estimate the paired-difference variance from a pilot, fix the held-out set size before opening it, and recompute after the pilot. No margin or fixed sample size is assumed.

**Proposed gate (PROPOSED, not approved).** Pass only if, under either path, there is no regression in accuracy, supported solves, citation (evidence) validity or false certainty, and there is a measurable gain:

- (a) The paired lower bound of the supported-solve gain over C is above zero, with tokens per solve no worse.
- (b) Supported solve and evidence validity are no lower than C — each paired lower bound at or above zero — with tokens per solve at least 30% lower.

Both paths also require evidence validity no lower than C and false accusations no higher than C. A supported-solve rate or evidence validity below baseline does not pass, and there is no approved margin: the 30% token saving is a proposed threshold, not an approved margin. The full ablation is several times a two-arm comparison; both need spending approval (G5).

### 30.4 Original mechanisms must earn their place (REQ-046)

| Mechanism | Claimed benefit | Simpler alternative | Remove it if |
| --- | --- | --- | --- |
| Owned ingest log | One ACK meaning, tenant backlog truth | N0, Collector to store | N0 matches guarantees at equal or lower cost |
| Watermarks in answers | Fewer false "no problem" answers during backlog | Omit the field | No change on backlog cases |
| `compare` ranking | Fewer calls and tokens | Agent calls `aggregate` twice | Leave-one-out shows no benefit |
| Failures with controls | Better diagnosis | Newest N failures | No solve gain |
| Stored relationship table | Faster or better linking | Query-time joins | Joins meet the latency budget |
| Trace skeleton | Fewer tokens | Full trace, truncated | No token saving at equal solves |
| `possible_retry` flag | Fewer false spikes | No flag | No difference with forced retries |

### 30.5 Load and component tests (all NOT RUN)

Component tests (TEST-056–066) run after each part is implemented; integrated and recovery loads (TEST-067) and controlled agent evaluation (TEST-068) follow. After runnable implementations exist, compare pinned versions, total resources, durability, fidelity and retention; replay logs, spans and complete LLM runs separately, then mixed with metrics and agent queries; vary payload tails, fan-out, concurrency, compression and batching over compactions, stable backlog and burst recovery; measure unique accepted/recovered/searchable records and complete runs/s, raw/wire MB/s, and p50/p95/p99 SDK wait, ACK, first search and complete reconstruction; force lost replies, restarts, disk full, node loss (only for `replicated_quorum`), late spans, replay and noisy tenants; reconcile IDs, metric totals, missing context, isolation and deletion. No source establishes a common ceiling.

## 31. Migration and decision gates

**State: TARGET.** Nothing here is implemented.

### 31.1 Compatibility

- **OTLP endpoints stay.** The meaning of 200 moves from "the store accepted it" to "Observer holds it durably". Release notes must say a query right after 200 can miss the record; clients check `indexed`.
- **v0.3 APIs are provisional.** Add new operations under a new draft version and keep the old ones until the slice is replaced. `schema_version v0.1` evidence is not silently redefined.
- **Headers.** `X-Observe-Durable-Records` becomes nonzero for traces; `Accepted` means committed.
- **Existing data.** Drain the v0.3 spool through its own path, then switch; do not convert it. Candidate stores hold test data only.
- **Adding or changing a store.** Add a consumer, backfill from the retained log and then from the old store, compare, then switch reads. Roll back by switching reads while the old consumer still runs.

### 31.2 Phases

| Phase | Content | Exit |
| --- | --- | --- |
| P0 | This docs revision | G0 |
| P1 | Ingest log and typed schema for logs and spans, existing adapters as consumers | TEST-056–061, 066; TEST-062 (logs, spans). TEST-057 recorded with no pass line; TEST-058, 060 (test destination), 061 (partial) and 066 (test evidence) as limited by [ADR-024](docs/adr/ADR-024-p1-exit-criteria.md) |
| P2 | Storage candidates and layouts | TEST-064, G2 (logs, spans); logs/spans peer run; a real store for outage, position and visibility checks |
| P3 | `describe_scope`, `aggregate`, `search`, cursors, then `compare`, samples, changes | TEST-065, small agent pilot |
| P4 | Metrics path and exemplars | Entry: G2-M, and G4 before the scored peer run. Exit: TEST-045, TEST-062 (metrics), scored peer run |
| P5 | LLM run projection and evaluation writes | TEST-016, 031, 046, TEST-062 (LLM runs), scored peer run |
| P6 | Integrated mixed load and recovery | TEST-067; TEST-038 (from P2) |
| P7 | Held-out agent comparison | TEST-068 |

**P1 exit changes (owner approved 2026-12-25, [ADR-024](docs/adr/ADR-024-p1-exit-criteria.md)).** TEST-063 moved out of P1 and is still required before large agent payloads. TEST-038 and the logs/spans peer comparison moved to P2 (the TEST-038 destination is superseded: it is now a P6 exit, owner approval e1814). TEST-057 has no pass or fail line until a product to compare against is chosen. TEST-061 is accepted as partial, with no `possible_retry` flag until P3. TEST-066 is accepted on test evidence; the default setup does not recover stuck slots. TEST-058, 060 and query visibility are accepted against a test destination without every crash combination. The D1 speed test stays a gate, decided case by case. Short throughput bursts are accepted for TEST-057 in place of a sustained rate, which is not claimed. P1 closes without crash-image capture, exhaustive failure combinations and cross-process faults, which stay deferred.

P2 pins a provisional peer version and baseline before its exploratory (unscored) peer comparison, which tests commit and storage cost early. G4 (peer latency objectives, pinned versions, machine) supersedes the provisional pin and is an entry condition for the first scored peer run (P4 onward) and must be decided before it. G5 (held-out set and spending) is an entry condition for P7, before opening the set. TEST-038 (Rust/Go language gate) is a P6 exit (moved from P2, owner approval e1814). Its test contract and M2 linkage are unchanged: it runs on the owned-backend slice before broad language commitment, and it is open (NOT RUN). In the roadmap, P1 and P2 extend M2, M4 and M5; P3 extends M6; P4 extends M4; P5 extends M7 and M8; P6 and P7 feed M9. Milestones are not renumbered; M3 authorization remains a prerequisite.

**Metrics evidence before G2-M ([ADR-025](docs/adr/ADR-025-g2-engine-decision.md)).** Unscored, exploratory metrics candidate and license evidence may be collected before G2-M. That work is outside the P2 and P4 exits and does not require G4. Production metrics implementation follows engine selection at G2-M. Scored peer work still requires G4.

### 31.3 Decision gates

| Gate | Question | Default | Decided by |
| --- | --- | --- | --- |
| G0 | Approve v0.6 and ADR directions | Approve directions, keep mechanisms PROPOSED | Owner |
| G1a | Keep SQLite group commit or move to segments | SQLite until TEST-057 fails | Evidence, implementer |
| G1b | Replicated log for node loss | Defer. Kafka-class first | Owner |
| G2 | Log and span engines, with license review (P2 exit) | None selected | Owner, after TEST-064 |
| G2-M | Metrics engine, with license review (P4 entry; [ADR-025](docs/adr/ADR-025-g2-engine-decision.md)) | None selected | Owner, at P4 entry |
| G3 | Public evidence schema | Draft until two adapters pass | Owner |
| G4 | Peer latency objectives, pinned versions, machine | Section 30.2 | Owner before any scored run |
| G5 | Agent gate, held-out set and spending | Section 30.3 | Owner before opening the set |
| G6 | Revocation, capture defaults, retention and deletion times | Section 27.10, metadata only | Owner before real data |

### 31.4 Main risks

| Risk | Response |
| --- | --- |
| Observer's commit plus the store's own write costs more than the peer's single path | Count the full stack, test early in P1, keep N0 as a real exit |
| Matching may be impossible with peer sync off | Gate on matched durability and publish both results |
| Early 200 hides backlog from producers | Publish lag, alert on oldest age, refuse at headroom |
| Single node can lose unindexed data | Name the class in docs and responses; G1b for node loss |
| Promoted field list grows without limit | Versioned list, capped, justified by scan savings |
| Better telemetry tools may not improve diagnosis | Held-out paired test with removal rules |
| Evaluation set leaks or is tuned to Observer | Hold out fault types, freeze arms, give C equal tuning |
| Documents read as if built | State labels and NOT RUN on every target and test |

**End of architecture specification v0.6.**
