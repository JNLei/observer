# ADR-026 — M3 local authority

**Status:** ACCEPTED (owner approval, 2026-12-26). Partly implemented; see the
table.

## Context

M3 needs one authorization model for humans, service accounts and agents
(REQ-008, ADR-005) that works headless with customer-controlled local authority
(ADR-003, ADR-004). The roadmap left five choices open. P1 already has a local
SQLite authority, numeric tenant keys in the ingest logs, and a bootstrap ticket.

## Decision

| | Choice | Implemented |
| --- | --- | --- |
| 1 | **Embedded, typed, default-deny grants** in the local service, not an external policy engine | Only the P1 ingest permissions on credentials. Shared grants and delegation are later slices |
| 2 | **Immutable internal tenant keys plus opaque public ids.** Names are labels. Principals follow the same rule | Yes |
| 3 | **Transactional policy revisions, read per operation** | No. P1 stores a `policy_version`, but nothing changes it or rechecks it at commit |
| 4 | **Deny when current authority is unavailable.** No cached or stale allowance | Each request and commit reads the local authority and fails if it cannot. No timing guarantee is claimed |
| 5 | **The Unix operator is the trust root**, proven by a private, single-use bootstrap ticket | Yes |

Consequences of 2 for the data model:

- The first owner is an installation-wide human principal that survives owner
  recovery. Other humans, agents and delegation are not modelled yet.
- A service account belongs to exactly one tenant. Credentials act for it, so
  rotating a credential does not change who acted.

## Why no external engine now

One local service owns the grants and mediates every protected operation, so an
engine would add a component without removing one.

- **OPA:** [bundles](https://www.openpolicyagent.org/docs/management-bundles)
  allow evaluation while disconnected but do not prove the policy is current,
  which choice 4 requires. Reconsider when rules must roll out independently
  across several services.
- **OpenFGA:** its
  [consistency options](https://openfga.dev/docs/interacting/consistency) concern
  how fresh a check is. They do not make a check atomic with an application
  write, which choice 3 requires. Reconsider when nested groups or inherited
  relationships are needed.

## Consequences

- Policy is limited to what the typed grants can express.
- Authority reads and changes contend on one local database.
- Whoever controls the operator account or root on the host controls the
  installation.

## Still open

Delegation, the management API, ticket expiry, bootstrap audit, stale-backup
detection and production revocation timing. Storage engines stay with G2
([ADR-025](ADR-025-g2-engine-decision.md)).

## Validation

`backend/observe/tests/bootstrap.rs` and `principals.rs`, toward TEST-053,
TEST-005 and TEST-006. None of the three is complete.
