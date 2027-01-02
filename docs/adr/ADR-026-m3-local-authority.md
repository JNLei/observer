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
| 1 | **Embedded, typed, default-deny grants** in the local service, not an external policy engine | Yes, for the ingest, status, credential, listing, grant, agent, task and member routes. Environments and any other delegation are later slices |
| 2 | **Immutable internal tenant keys plus opaque public ids.** Names are labels. Principals follow the same rule | Yes |
| 3 | **Transactional policy revisions, read per operation** | Yes, per tenant. The decision is repeated on current state before each commit |
| 4 | **Deny when current authority is unavailable.** No cached or stale allowance | Each request and commit reads the local authority and fails if it cannot. No timing guarantee is claimed |
| 5 | **The Unix operator is the trust root**, proven by a private, single-use bootstrap ticket | Yes |

Consequences of 2 for the data model:

- The first owner is an installation-wide human principal that survives owner
  recovery. Every other human is a member of exactly one tenant, for good. Only the
  owner is installation-wide, so a member's tenant is kept beside the principal.
- A service account belongs to exactly one tenant. Credentials act for it, so
  rotating a credential does not change who acted.
- An agent also belongs to exactly one tenant. Names are unique per tenant and kind,
  and every decision names the kind it expects, so an agent is never taken for a
  service account. It has no credential of its own.

Consequences of 1 and 3:

- Grants belong to principals. P1 permissions stay on each credential as a scope
  that can only narrow them, so grouping credentials under one service account
  widens nothing.
- The owner has ordinary grants, one tenant at a time, and no bypass.
- A commit repeats the decision rather than requiring an equal revision, so
  unrelated changes do not refuse work in progress. The exception is the capture
  policy, which has already shaped the payload.
- A change that withdraws a grant, disables an account or alters capture must
  exclude commits on the affected signals, for a bounded wait, and fails unchanged
  if it cannot. One runs at a time, and a waiting commit goes before the next.
  Credential revocation does not wait (coordinator decision,
  2026-12-26): it must work while a writer is stalled, and its hold catches a
  batch that slips in.
- Seeing a tenant or its service accounts needs its own grant, apart from
  managing them. Every page of a listing is a new decision.
- Issuing is separate from granting on the public-id routes: creating a service
  account or rotating a credential changes no grant. The P1 issue route
  grants only to an account it creates. For an existing one it refuses the whole
  request if a requested permission is missing (owner decision, 2026-12-27). This
  breaks callers that add a permission by issuing again, which would otherwise undo
  a withdrawal.
- Changing grants needs its own grant, `change:grants`, and names the policy
  revision it is based on. A stale revision changes nothing. The same grant is
  needed to read an account's grants.
- The owner gets `change:grants` with each new tenant. On existing tenants only the
  local operator can give it, one tenant at a time (owner decision, 2026-12-27), so
  an upgrade widens nobody's rights.
- Changes through the grant route and the operator opt-in are audited: recorded in
  the same transaction, without secrets, or not made. So are the grants made when a
  tenant is created and when a service account's first credential creates it.
- Other grants have no audit record: the first owner's at bootstrap, those an upgrade
  derives from older credentials and management rights, any that existed before the
  audit, and direct edits of the database. The audit is therefore not a full history
  of who holds what.
- A bootstrap ticket lasts 15 minutes (owner decision, 2026-12-27), by the wall clock and
  by a clock that cannot be set and counts sleep. The latter is stored with the boot, and
  on Linux the time namespace, in which it was read. A ticket is refused where that does
  not match or cannot be read, so it does not survive a reboot; the wall clock alone is
  never enough. An upgrade ends unused tickets that have no such time.
- Issuing, using, ending and replacing a ticket and owner recovery are audited in the same
  transaction, without secrets.
- Rotation overlaps (owner decision, 2026-12-26). The original credential stays
  valid until it is revoked explicitly, because revoking permanently holds its
  undelivered batches.
- An agent acts only through a task that a human delegates to it (owner decision,
  2026-12-27). A task has its own token, five minutes unless asked otherwise and
  fifteen at most, cannot be extended or passed on, and reads one tenant's status only.
  Each use needs the current rights of both agent and delegator and the task's scope.
- Only the local operator can let the owner create agents and delegate, one tenant at
  a time. New tenants do not bring it, unlike `change:grants`.
- Whoever delegated a task can end it whatever rights they have lost. Anyone else needs
  `revoke:tasks`.
- Whatever takes away something a task rests on ends the task for good in the same
  transaction, by database triggers, so that no path can forget it: a withdrawn grant,
  a disabled principal, owner recovery. Checking current rights alone would revive a
  task when they return, and the owner stays the same principal through recovery. An
  upgrade that replaces `principals`, `grants` or `meta` must recreate the triggers,
  and every later upgrade ends all tasks first.
- A task's lifetime is limited by the wall clock and by the time passed since its issue
  on a clock that cannot be set and counts sleep. The latter means nothing in another
  process, so it is not stored, and starting a server ends every task instead. An
  expiry seen at a use, or by the check before its result is released, ends the task.
- Issuing, using and ending a task are audited as part of the same transaction.
- Listing agents, disabling agents and disabling service accounts are three rights (owner
  decision, 2026-12-29). Only the local operator can give them to the owner, one right and
  tenant at a time; new tenants do not bring them.
- Disabling is one-way, names the policy revision it is based on and is audited in the same
  transaction. Repeating it changes nothing, whatever revision it names, so that a lost
  reply can be answered by sending the request again.
- Disabling a service account is ordered against commits on both signals, and then holds
  its batches as revoking its credentials would. The hold is a separate step because it
  needs the writers that the change keeps out. Until it is done, the consumer's check of
  the credential keeps the batches from being sent; repeating the request or a restart
  completes it.
- Managing members is one right (owner decision, 2026-12-29). Only the local operator can
  give it to the owner, one tenant at a time; new tenants do not bring it.
- A new member holds nothing and can be granted status reads only. Management and
  delegation stay with the owner.
- **The owner has custody of member tokens** (owner decision, 2026-12-29): it receives each
  one when it is issued or replaced, and can use it as the member. Nothing shows which of
  the two did. Attributing reads to a human needs a sign-in the owner cannot see, which is
  a later decision.
- A member has one token, stored as a digest. Replacing it ends the old one at once,
  unlike the rotation of credentials: a member has no stored batches to protect.
- Revoking a member is one-way, like disabling, and removes the digest. Rules in the
  database keep a membership from being moved, deleted or reopened. Creating, replacing
  and revoking are audited in the same transaction.
- Member changes are not ordered against commits, because no commit rests on a member.
- Reading log metadata is a right of its own (owner decision, 2026-12-30): the event time
  and severity number of the tenant's own logs, for service accounts only. No other right
  includes it. It is off until the local operator lets the owner give it, one tenant at a
  time, and the owner then grants it to an account. What follows is only the authority for
  a query; for the one there is, see the [amendment](#amendment-draft-query-for-a-synthetic-proof).
- What the operator gives the owner is the right to give this one, not to read. **The
  owner has custody of these credentials too**, and can read as the service account.
- Such a credential is issued by an operation of its own, never by the P1 route, and does
  nothing else. It names the one grant it was issued for. Because the key of a grant is
  never used twice, withdrawing the right ends the credential for good, unlike an ingest
  credential, which works again when its right is given back.
- Issuing, rotating and revoking these credentials is audited in the same transaction.
- A read is decided again before each query, page and fetch, with nothing locked in
  between. The final decision and the handover of the finished result are one step under
  the authority's lock, which does no I/O and cannot wait. A change that was answered
  before that step always prevents it. What was handed over cannot be recalled.
- After restoring an older authority, the local operator ends every credential for log
  metadata in it with one offline command, before it is served (owner-approved scope,
  [#61](https://github.com/JNLei/observer/issues/61)). It replaces the grants they are
  bound to with equal ones, audited as the operator's, so accounts keep the right and the
  owner must issue again. It ends all of them or none. After any failure the operator must
  not serve until it has succeeded; a file left behind stops a server in most such cases,
  not all. It has to be run: a restore is not detected. Other restored
  credentials and grants stay as they were in the backup.
- Older binaries cannot enforce this, so the upgraded format deliberately stops
  them. There is no rollback in place.

## Amendment: draft query for a synthetic proof

The owner approved, on 2027-01-01 and ahead of G2, a swap of two trial stores behind one
authorized workflow, with synthetic logs only
([#86](https://github.com/JNLei/observer/issues/86), recorded in
[#18](https://github.com/JNLei/observer/issues/18)). Its first part is a draft query and
reference fetch of log metadata in `backend/observe`, on the authority above and
[off by default](../implementation/otlp-intake.md#draft-query-of-log-metadata-synthetic-proof-only).

- It adds no right, no credential and no way to issue one.
- The backend has no authentication, so it is reached only through a Unix socket in a
  directory private to the operator, and only if that socket and its listener are the
  operator's. Processes of the same user are trusted.
- It names tenants to the backend by name, unlike choice 2, because the synthetic consumer
  stamps names. They are unique and are not changed, but only within one authority, so a
  store must not be used with another one. A production path needs the immutable key.
- Its second part, a [trial](../implementation/p2-synthetic-log-swap.md), put a bounded
  reader over pinned Loki and ClickHouse behind it, with seeded logs and no agent.
- It is not the investigation API of [ADR-021](ADR-021-investigation-api.md), freezes no
  interface and selects no engine. G2, G6, TEST-006 and TEST-011 stay open.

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

- Any other right for members, several tenants for one human, a sign-in or a token that
  the owner does not see, and whether member tokens expire.
- Who else may delegate or hold `revoke:tasks`, any scope but status, onward
  delegation, and agents that run without a human's task.
- Listing tasks, enabling or deleting principals, disabling the owner, and withdrawing an
  operator's opt-in.
- Changes to the owner's own grants.
- Whether issuing should refuse an account that lacks `read:status`. It cannot be
  requested, so for now issuing succeeds and the credential cannot read status.
- Reading the audit through the API, and how long to keep it.
- Credential discovery: no route lists credentials, so one whose id was lost
  cannot be revoked through the API.
- A route to issue credentials for log metadata, whether they expire, and an audit of
  reads. Beyond the draft above, the query itself, its references and any other telemetry
  come with the investigation API ([#19](https://github.com/JNLei/observer/issues/19)).
- Audit of upgrades, of issuing, rotating and revoking ordinary credentials, and
  of refused requests, including refused uses of a task.
- Linking a replacement credential to its original. Only their shared service
  account is recorded.
- Stale-backup detection and production revocation timing.

Storage engines stay with G2 ([ADR-025](ADR-025-g2-engine-decision.md)).

## Validation

`backend/observe/tests/bootstrap.rs`, `principals.rs`, `authorization.rs`,
`discovery.rs`, `service_accounts.rs`, `rotation.rs`, `commit_order.rs`,
`grant_changes.rs`, `policy_api.rs`, `agents.rs`, `agent_tasks.rs`, `lifecycle.rs`,
`members.rs`, `log_metadata.rs`, `log_query.rs` and `acceptance.rs`. The owner has accepted TEST-053, and TEST-005 for the local M3
scope: a human, a service account and an agent reading their tenant's status. TEST-006 is
not complete: the draft query and fetch have only met a fake backend;
see [what the acceptance flow shows](../implementation/otlp-intake.md#m3-acceptance-flow).
