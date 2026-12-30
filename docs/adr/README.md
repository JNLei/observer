# Architecture decision records

The authoritative existing decision register is in the [architecture
specification](../architecture/AI_Native_Observability_Architecture_Spec_v0.6.md#11-architecture-decisions-register).
Add new reviewed ADRs here when a consequential architectural decision is made.
The language preference, engines, policy engine, license, and deployment topology
remain at the statuses recorded in that specification.

The v0.6 revision adds ADR-017 through ADR-023 as separate files in this
directory. They are PROPOSED (documentation only) except the direction parts of
ADR-022 and ADR-023, and record the v0.6 ingest log, delivery positions,
typed signals, storage candidates, investigation API, peer-matching gate and
agent-effectiveness gate.

ADR-024 records the owner-approved changes to the P1 exit criteria (ACCEPTED,
with a later amendment moving TEST-038 to P6)
and, separately, the project manager's provisional decision to keep the owned
ingest log (not an owner approval).

ADR-025 records the owner-approved split (ACCEPTED) of gate G2 (log and span
engines, P2) from G2-M (metrics engine, P4 entry). Its engine choices are
PROPOSED: it selects no engine and records the owner choices still unanswered; see the
[G2 evidence pack](../implementation/p2-g2-evidence.md).

ADR-026 records the five owner-approved choices for the M3 local authority
(ACCEPTED) and which of them are implemented.
