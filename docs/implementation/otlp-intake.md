# OTLP/HTTP intake (P1 I3a)

Local-only authenticated OTLP/HTTP intake of logs and spans through the I2
durable ingest log (`local_sync`), with correct client responses. Implemented
in `backend/observe`. Reviewed base: `91bd38bf9d909143e8e4a8a3fbc6e971df315d57`.

## Scope and non-goals

**In scope (I3a):** authority, admission, bounded OTLP decode (protobuf + JSON),
capture/redaction, durable commit to per-signal logs, and OTLP
success/partial/4xx/429/503 replies.

**Not part of I3a intake (I4):** recorded per-record dispositions, the orphan
budget and per-tenant fairness scheduling. A `200` means *durably committed to
the local ingest log*; delivery to a configured sink is the asynchronous I3b
consumer's job, never the ACK's.

**Positions** are reported separately by `GET /v1/status`, per signal and for
the authenticated tenant only: `committed`, `indexed` and `queryable`. They have
limits:

- `indexed` means no open batch remains at or below it. Quarantined and held
  batches do not stop it, so it is not proof of delivery; read it with
  `completeness` and the `quarantined` and `held` counts.
- `queryable` is `null` with basis `"unknown"` unless a configured sink is
  explicitly declared synchronously visible. The declaration is not verified.
- `upstream_coverage` is always `"unknown"`: positions say nothing about data
  that producers never sent.

## Sink consumer (P1 I3b)

An opt-in per-signal sink consumer (`consumer::run`) drains each durable ingest
log into a configured OTLP/HTTP sink, one batch in flight per signal. It is
enabled only when `OBSERVE_SINK_LOGS` / `OBSERVE_SINK_SPANS` name a loopback
`http://` URL; otherwise the binary stays an intake-only I3a server. The
consumer:

* never gates the client ACK (the ACK is the intake's `append`);
* advances its read cursor **strictly past** each settled batch (`position+1`,
  because `read` is inclusive), so a held tail cannot busy-spin and a held head
  never wedges another tenant; a page that dispatched nothing sleeps
  `poll_interval`;
* rechecks the batch credential against the authority before dispatch and
  holds (never sends) a revoked credential, preserving holds across reopen; a
  failed hold or failed retirement keeps the cursor put instead of advancing;
* retires a batch **only** on the sink's confirmed complete success (`200`
  with zero rejected). A partial-success `200`, a permanent 4xx/5xx, or a
  corrupt batch is *preserved* (held) and the consumer *fails closed* (stops
  that signal) with visible stats/stderr — never retried and never replayed
  after restart;
* retries only 429/502/503/504 (honouring `Retry-After`, clamped so
  `Retry-After: 0` cannot hot-loop) and ambiguous (timeout/reset/lost reply)
  outcomes with exponential backoff; a replayed ambiguous delivery may
  duplicate;
* skips held batches without losing them (retirement excludes held rows);
* (benchmark opt-in `OBSERVE_STAMP_IDENTITY`) stamps each replayed record with
  the authority-derived `observer.tenant` and a stable `batch_id + ordinal`
  `bench.record_id`, overwriting any client-supplied claim of those reserved
  keys.

SIGTERM/SIGINT stop accepting at once, then let each consumer finish at most
one in-flight dispatch (bounded by `request_timeout`); outstanding batches stay
durably committed in the log. The I2 schema (dispositions, checkpoints,
per-tenant positions) is left intact for I4.

## Pending sink attempts in `GET /v1/status` (S6d)

Each signal reports two fields for the authenticated tenant only, read from the
ingest log in the same snapshot as `committed` and `indexed`:

| `attempt_evidence` | `attempts_outstanding` | Meaning |
| --- | --- | --- |
| `"probe"` | integer, including `0` | Every attempt sent under this mode has a durable intent; this many may still be running |
| `"none"` | `null` | Nothing is tracked; untracked sends may exist (the default) |
| `"none"` | positive integer | Known minimum: intents remain, and untracked sends may also exist |

An outstanding attempt **may** still be running at the sink. It is not a claim
that the batch was sent, delivered or unsent. The count is never clamped, so
after a restart with lower limits it can exceed the configured budget.

`"probe"` names the durable accounting mode. It is **not** a health signal: the
probe may be unreachable, the sink registry may no longer match, or no consumer
may be running. If the mode or the count cannot be read, the request fails with
500 rather than reporting a default.

Each response is a separate snapshot. Counts from different responses (other
tenants, or the same tenant later) must not be added up while a consumer runs.

**Mixed-version limitation.** A build older than S6c running in legacy mode does
not clear the durable mode. After such a rollback `"probe"` can be stale and the
count can miss header-less sends.

The service binary has no option that selects probe accounting, so a deployment
that has never used it reports `"none"` / `null`.

## Synthetic sink attempt registry (benchmark only, P1 S6e)

`p1-bench sink --attempt-registry --max-handle-ms N` keeps one durable row per
delivery attempt in the sink's own SQLite file and answers `hello`,
`resolve <id>...` and `resolve legacy` on its control socket. It is off by
default, no run script uses it, and it says nothing about a real store.

* An attempt becomes `committed` in the same transaction as its deliveries and
  rejections. Otherwise it ends as `aborted` (deadline `N`, or a sink restart)
  or `refused`, and can never commit afterwards.
* Work continues after a client disconnects and keeps its connection slot until
  it has stopped. A connection closed without a reply means "ask the registry".
* One process owns a registry, enforced by a lock file beside the database. A
  registry database does not start without the flag. A sink that was already
  running without it answers 503 and stores nothing more once the registry
  exists, even if the process that created the registry then failed to start.
* The registry speaks only for attempts made after it was created.
* Any request carrying a valid attempt ID uses that ID up for good, even one
  refused for a missing or wrong token: the ID stays `refused` and a later valid
  request with it gets 503. An open or committed ID is unaffected and gets no
  reply. This suits a loopback-only rig, where every caller is trusted.
* `resolve legacy` refuses header-less requests (503) for the life of that
  database, for both signals. Use a new sink database to go back.
* After a failed COMMIT the sink gives no evidence until it is restarted.
* Restoring an older copy of the database keeps its registry ID and cannot be
  detected. Do not restore one during a trial.

## Scenario runner (benchmark only, P1 S7d1)

`scripts/bench-b-scenarios.sh` runs `run_b.py --scenario`, an opt-in path beside
the default arm-B run. Results and limits of the fault scenarios are in
[validation-p1.md](validation-p1.md#outage-isolation-and-duplicates).

* `outage`, `isolation` and `lost-reply` inject one quota or sink fault each.
  Their `planted-no-*` twins drop the fault and must be rejected.
* `runner-baseline` runs once through `p1-observe` with probe accounting and
  once through `observer-observe` with legacy accounting. `planted-invalid` and
  `planted-unsupported` are negative controls of the checker: the script
  requires each one's exit code, status and exact reason. The baseline supports
  no TEST claim.
* `p1/evidence.py` checks the evidence before `p1/oracle.py` judges it. It can
  only add `invalid` or `unsupported`.
* Exit 0: every claim passed. Exit 1: a `fail`, `invalid` or `error`, or no
  trial. Exit 2: bad arguments. Exit 3: nothing failed, but a claim is
  `unsupported`.
* SIGKILL, sink-restart and failpoint trials are not implemented (S7d2), so a
  plan that needs one is `unsupported` and starts nothing. Killing Observer
  destroys its `ConsumerStats`, so a killed lost-reply trial cannot be judged.
* A lost reply is matched per arrival at the sink but only per signal at the
  consumer.
* After a pass the oracle is rerun on edited evidence, and each edit must give
  its one violation: a removed delivery, a swap of two tenants' status samples
  and, for a claim that slots were released, a release before its attempt's
  end. Such a claim also needs a sampled attempt of every signal.
* Results stay private in the git-ignored results directory. `state/` and the
  captured authority database are kept only for a trial that did not pass.

Left for later slices:

* Each remaining control of the S7 plan §5.5 joins `SELFCHECKS` with the
  scenario that can exercise it: a replayed record ID (needs a replay), an index
  past a backlog and false completeness over a quarantine (need a refused row),
  and a position lowered after a restart.
* An outage trial that killed the sink would be `invalid: lost_reply_signal`: a refused connection
  counts as `ambiguous` too, though no lost reply is planned.
* The trial deadline is not checked again once reconciliation has started.
* `removed` lists what was to be deleted, even if a deletion failed.
* An interrupted run leaves an earlier `result.json` in a reused `--out`.
* No unit test covers the calls to `scrub`, `require_counted` and
  `_environment`, the deletion of `state/`, or two conditions of `drained`.

## Trust boundary

Tenant, credential and capture-policy version come only from the authority,
resolved from the hashed bearer. No header, resource attribute, record
attribute or `x-scope-orgid` value selects a tenant; client-supplied
`observer.tenant`/`bench.tenant` attributes are ignored (and redacted if they
carry a blocked value).

## First-owner bootstrap and recovery (M3 slice 1, spec §26 S12)

The trust root is the operator's Unix account (and root on that host). Whoever
can read the private state directory (mode 0700) can become the owner. There is
no default credential, and no UI or hosted service is involved.

1. `observer-observe init STATE_DIR` creates the authority and writes one ticket
   to `STATE_DIR/bootstrap.token` (mode 0600). **It can be used for 15 minutes.**
   Repeated or concurrent `init`
   succeeds, before or after the owner exists. It issues no new ticket and
   changes nothing except to upgrade an older authority (see below).
2. `observer-observe serve STATE_DIR`, then
   `POST /api/v1/bootstrap` with `Authorization: Bearer <ticket>` and an empty
   body. `201` returns the owner token once. Creating the owner and consuming the
   ticket are one durable update, so of any number of racing requests one gets
   `201` and the rest get `401`. A used ticket does not work again unless an
   older `authority.sqlite` is restored (see below); its file stays but is inert.
3. The owner token creates tenants and credentials.

**Expiry.** A ticket lasts 15 minutes from its issue, by `init` or `recover-owner`. This
is fixed. Two clocks limit it, and the earlier one counts: the wall clock, and the time
passed on a clock that cannot be set and keeps running while the host sleeps. The second
one means something only within one boot of the host, so **a reboot ends a ticket**, as
does presenting it in another Linux time namespace. A restart of the server does not. A
ticket found over is ended for good, and putting a clock right does not bring it back.
If the wall clock is before the issue, the ticket is refused but not ended.

A ticket that is over gets the same `401` as an unknown one. Run `recover-owner` for
another; `init` never issues one again. If a clock or its boot cannot be read, tickets
are neither issued (the command fails) nor accepted (`500`, and the ticket is kept).
There is no fallback to the wall clock alone.

| System | Second clock | Its boot | Needs |
| --- | --- | --- | --- |
| macOS | `CLOCK_MONOTONIC_RAW` | `kern.bootsessionuuid` | A sandbox that allows reading it; one that denies everything by default does not |
| Linux | `CLOCK_BOOTTIME` | `boot_id`, the time namespace and its offsets | Kernel 5.6 or later with `CONFIG_TIME_NS`, and the kernel's own `/proc` with `/proc/self/ns/time` and `timens_offsets` |

Limits: that macOS gives every boot a new `kern.bootsessionuuid` is not documented and was
not tested by rebooting. If it did not, a ticket would still be refused while the host
has been up for less time than at the issue, and otherwise limited by the wall clock and
by the time since the new boot. Sleep was not tested either. A virtual machine that is
paused or restored from a snapshot is not noticed: then only the wall clock limits the
ticket, once it is corrected. No other system builds.

**Audit.** `bootstrap_audit` records each step in the transaction that makes it, with
time, number of the ticket and reason. What cannot be recorded does not happen. It holds
no ticket, token or digest, and names no actor: that is whoever held the operator's
account or the ticket. There is no route for it:

```
$ sqlite3 -readonly STATE_DIR/authority.sqlite \
    "SELECT at_ns, event, ticket_no, reason FROM bootstrap_audit ORDER BY id"
```

| Event | Meaning |
| --- | --- |
| `issue` | `init` or `recover-owner` issued the ticket |
| `redeem` | It made an owner token |
| `expire` | It was presented after its time (`lifetime`), or after its clock was gone (`clock`) |
| `recover` | `recover-owner` withdrew the owner token, if there was one |
| `replace` | That also ended this unused ticket |
| `invalidate` | An upgrade ended a ticket that had no time of issue (`undated`) |

A ticket that nobody presents gets no `expire` record. Refused unknown tickets and failed
commands are not recorded, and records are never removed.

**Recovery.** If the owner token is lost (including a `201` that never arrived),
or the ticket is lost or over, run `observer-observe recover-owner STATE_DIR`, with or
without a running server, and repeat step 2 with the new ticket. An authority in
an older format is the exception: stop the server first
([upgrade](#authority-upgrade-and-rollback)). The previous
owner token and any unused ticket stop working as soon as it succeeds, *before* a
new owner exists. Tenants and credentials are unaffected. If another process is
reading `authority.sqlite`, recovery waits up to 2 seconds without blocking
intake, then fails with the ticket and owner unchanged. After any other failure
run it again: the ticket file may already have been replaced by one that was not
committed.

**Lost authority.** A new authority would reuse the tenant ids that own the
retained data. `init` therefore refuses a state directory that has ingest logs
but no `authority.sqlite`, or logs that have ever stored a batch beside an empty
or unprovisioned one.

**Restoring a backup.** Nothing detects a stale backup, so check it first:

1. Stop the server. Use only a backup taken after the last tenant was created and
   the last credential was issued or revoked. An older one gives the next tenant
   an id that already owns retained data, so that tenant can see it, and makes
   later-revoked credentials valid again; one from before a grant was removed or
   an account disabled undoes that too. `recover-owner` repairs none of this, and step
   3 only ends the credentials for log metadata. A
   backup from before the identity upgrade, or one holding rows an older binary
   added after it, also gets new public ids, different from those handed out
   since; take a new backup after upgrading.
2. Restore `authority.sqlite` (mode 0600). Leave no `authority.sqlite-journal` of the
   replaced database beside it.
3. Run `invalidate-log-readers`, with the server still stopped. It ends every
   [credential for log metadata](#after-restoring-a-backup) in the backup. If it fails,
   do not go on, even though `serve` may start: fix the cause and repeat it until it
   succeeds.
4. Run `recover-owner` **before** `serve`. The backup may hold a ticket that has since
   been used, for as long as it would have lasted, or an earlier
   owner token; both work again until recovery replaces them. It also ends every
   [agent task](#agents-and-their-tasks-m3-slice-8) in the backup.
5. Run `serve`, redeem the new ticket, and only then issue new credentials for log
   metadata, for each account that still should have one.
6. If no backup is recent enough, do not serve the retained logs with it. Keep
   that state directory offline and run `init` on a new one.

Limits: there is one owner.

## Tenants and principals (M3 slice 2, ADR-026)

Each tenant and principal has an internal numeric key, an opaque public id (32
random hex digits) and a name. The key and public id never change; the key
scopes the ingest logs exactly as in P1. The name is a label, although the
current routes still address tenants by it and it stays unique.

| Principal | Scope | Created by |
| --- | --- | --- |
| Human, the first owner | Installation | The first successful bootstrap, in the same transaction that consumes the ticket. Recovery replaces its token, not the principal |
| Human, a member | One tenant, for good | [Its own route](#members-m3-slice-10) |
| Service account | One tenant | [Its own route](#creating-service-accounts-and-rotating-credentials-m3-slice-5), or the first credential issued for a `service` in that tenant. Later credentials for the same tenant and service share it |
| Agent | One tenant | [Its own route](#agents-and-their-tasks-m3-slice-8) |

Replies gain fields and lose none: bootstrap and credential issue return
`principal`, tenant creation returns `id`.

Limits: there is no route to rename or delete principals.

## Authorization (M3 slice 3, ADR-026)

Every decision needs a grant that binds one principal, one tenant, one action
and one kind of resource. Without it the request is refused.

| Grant | Tenant | Held by |
| --- | --- | --- |
| ingest logs, ingest spans | Its own | A service account, from its first credential or an explicit [change](#changing-a-service-accounts-grants-m3-slice-7) |
| read status | Its own | A service account, likewise. The first credential brings it without being asked. An agent, from its creation, usable only through a [task](#agents-and-their-tasks-m3-slice-8). A [member](#members-m3-slice-10), only by an explicit change |
| issue, revoke credentials | Each tenant separately | The owner who created the tenant |
| create tenants | Installation | The first owner |
| discover tenant, discover service accounts | Each tenant separately | The owner who created the tenant; see [listing](#listing-tenants-and-service-accounts-m3-slice-4) |
| change grants | Each tenant separately | The owner who created the tenant; on older tenants, only after the [operator command](#changing-a-service-accounts-grants-m3-slice-7) |
| create agents, delegate status, and read status to delegate it | Each tenant separately | The owner, only after an [operator command](#agents-and-their-tasks-m3-slice-8) |
| discover agents, disable agents, disable service accounts | Each tenant separately | The owner, only after an [operator command](#listing-agents-and-disabling-principals-m3-slice-9) for each |
| manage members | Each tenant separately | The owner, only after an [operator command](#members-m3-slice-10) |
| read log metadata | Its own | A service account, only by an explicit change, and usable only with a [credential of its own](#reading-log-metadata-authority-only-m3-slice-11). Nobody else can hold it |
| grant log metadata | Each tenant separately | The owner, only after an [operator command](#reading-log-metadata-authority-only-m3-slice-11). It does not include reading |
| revoke tasks | Each tenant separately | Nobody yet; whoever delegated a task needs no grant to end it |

- **Credential scope.** A credential can use only the permissions it was issued
  with, even if its service account holds more through another credential. One that
  reads log metadata does nothing else, not even read status.
- **No owner bypass.** The owner token cannot ingest or read status, and manages
  a tenant only through that tenant's grants. An owner who may manage members can still
  read status [as one of them](#members-m3-slice-10).
- **No existence leaks.** A caller that is not the owner gets the same `403`
  whether or not the tenant or credential exists. An owner without the grant gets
  the same `404` as for a missing tenant. "The same" means status, body and all headers
  but `Date`. Response times are not covered: they were not compared and may differ.
- **Current state.** Each request reads the credential, principal and grants
  together. The whole decision is repeated just before a batch commits, so
  access withdrawn in between stores nothing and returns `401`. So does a capture
  policy that changed in between, because the payload was prepared under the old
  one.
- **Policy revision.** Each tenant's `policy_version` advances in the same
  transaction as any change to its credentials, grants, service accounts, members or
  capture policy, and never moves back. Each batch records the one it was
  authorized under. An unrelated change does not refuse a batch in progress.
- **Unreadable authority.** Ingest and status return `503` and store nothing.
  Routes under `/api/v1/tenant-ids` and tenant listing return `503`, other
  management requests `500`.
- **Stored batches.** Batches of a revoked credential or a disabled service
  account are held, not sent. Removing only a grant does not affect batches
  already accepted under it.

Limits: grants bind kinds of resource, not single credentials. No route
yet disables the owner, changes the owner's grants or changes the capture policy;
the rules for those states are enforced and tested on the database directly. Environments
are not modelled, and delegation covers only an agent's
[status reads](#agents-and-their-tasks-m3-slice-8).

## Creating tenants and issuing credentials (P1 routes)

Both routes take the owner token and `Content-Type: application/json`. They come from
P1, so issuing and [revoking](#revocation) address the tenant by name, not public id.

| Route | Body | Needs | `201` reply |
| --- | --- | --- | --- |
| `POST /api/v1/tenants` | `{"tenant":"NAME","capture":"metadata_only"}` | `create tenants` | `outcome`, always `created`, and `id`, the tenant's public id |
| `POST /api/v1/tenants/{name}/credentials` | `{"service":"NAME","permissions":["ingest_logs","ingest_spans"]}` | `issue credentials` on that tenant | `id`, `token`, `principal`, the service account's public id |
| `DELETE /api/v1/tenants/{name}/credentials/{credential}` | Empty | `revoke credentials` on that tenant | None: it answers `204` |

- `capture` may be left out: `metadata_only` is the default, `full` keeps
  [content](#capture-and-redaction-metadata-only-default).
- `permissions` holds one or both of the two values, each once. Reading status cannot
  be requested.
- Names have 1 to 48 characters, `a-z`, `0-9`, `_` and `-`, and start with a letter.
- Any other field is refused.

```
$ curl -H "Authorization: Bearer $OWNER" -H "Content-Type: application/json" \
    -d '{"tenant":"alpha"}' http://127.0.0.1:4318/api/v1/tenants
{"id":"03c2…","outcome":"created"}

$ curl -H "Authorization: Bearer $OWNER" -H "Content-Type: application/json" \
    -d '{"service":"api","permissions":["ingest_logs"]}' \
    http://127.0.0.1:4318/api/v1/tenants/alpha/credentials
{"id":"71ab…","principal":"5e90…","token":"…"}
```

The token is shown once; store it privately. The first credential for a new `service`
creates its service account with the requested permissions and `read status`. For an
existing service account it grants nothing, and the account must already hold every
requested permission; see
[changing grants](#changing-a-service-accounts-grants-m3-slice-7).

| Reply | When |
| --- | --- |
| `400` | Malformed body, unknown field or permission, a bad name, or a permission missing or repeated |
| `401` | No bearer, or a malformed one |
| `403` | The bearer is not the current owner token, the owner is disabled, or, for a new tenant, lacks `create tenants` |
| `404` | Credentials only: no such tenant, no grant on it, or no such credential to revoke. All are identical |
| `409` | The tenant name is taken; or the service account is disabled or lacks a requested permission |
| `415` | Another content type, or an encoded body |
| `413` | A body over 4096 bytes, or any body when revoking |
| `500` | Authority unavailable. If the commit itself failed, the change may still have been made; revoking can be repeated |
| `503` + `Retry-After` | Too many revocations at once |

## Listing tenants and service accounts (M3 slice 4)

Both routes take the owner token and only read.

| Route | Entries | Needs |
| --- | --- | --- |
| `GET /api/v1/tenants` | Tenants with the grant; others are left out | `discover tenant` on each |
| `GET /api/v1/tenant-ids/{id}/service-accounts` | Service accounts of the tenant with that public id | `discover service accounts` on it |

| Field | Meaning |
| --- | --- |
| `id` | Public id of the tenant or service account |
| `name` | Its label. Do not use it as an identifier |
| `state` | Service accounts only: `active` or `disabled`. Tenants have no state yet |
| `policy_revision` | The tenant's current policy revision; on service accounts it applies to the whole page |

Credentials, tokens, digests, grants, capture policy and internal keys are never
returned.

```
$ curl -i -H "Authorization: Bearer $OWNER" http://127.0.0.1:4318/api/v1/tenants
HTTP/1.1 200 OK
x-observe-continuation: 9b1f6c0e5d7a48329b1f6c0e5d7a4832

{"tenants":[{"id":"03c2…","name":"alpha","policy_revision":7}, …]}

$ curl -H "Authorization: Bearer $OWNER" \
    -H "x-observe-continuation: 9b1f6c0e5d7a48329b1f6c0e5d7a4832" \
    http://127.0.0.1:4318/api/v1/tenants

$ curl -H "Authorization: Bearer $OWNER" \
    http://127.0.0.1:4318/api/v1/tenant-ids/03c2…/service-accounts
{"policy_revision":7,"service_accounts":[{"id":"5e90…","name":"api","state":"active"}]}
```

**Pages.** A page holds at most 100 entries in public id order. If more follow,
the reply carries `x-observe-continuation`; send it back unchanged to get the
next page. Without that header in the reply, the listing is complete. The value
is only a position: it does not expire and gives no access.

**Consistency.** Each page checks the caller and its grants and reads its entries
in one snapshot of the authority. Nothing is held between pages, so access
withdrawn in between applies to the next page. An entry visible throughout is
returned exactly once; one added in between may be missed. Finding a page of
tenants reads past every tenant the caller may not see, so its cost grows with
the total number of tenants.

| Reply | When |
| --- | --- |
| `400` | Malformed or repeated `x-observe-continuation`, or any query string |
| `401` | No bearer, or a malformed one |
| `403` | The bearer is not the current owner token, or the owner is disabled |
| `404` | No such tenant, or no grant for its service accounts. The two are identical |
| `503` + `Retry-After` | Authority unreadable, or too many concurrent reads. The limit is shared with `GET /v1/status` |

## Creating service accounts and rotating credentials (M3 slice 5)

Both routes take the owner token and address everything by public id.

| Route | Body | Needs, on that tenant | `201` reply |
| --- | --- | --- | --- |
| `POST /api/v1/tenant-ids/{id}/service-accounts` | `{"name":"api"}` | `issue credentials` | `id`, `name`, `state`, `policy_revision` |
| `POST /api/v1/tenant-ids/{id}/credentials/{credential}/rotate` | Empty | `issue credentials` and `revoke credentials` | `id`, `token`, `principal`, as when issuing |

```
$ curl -H "Authorization: Bearer $OWNER" -H "Content-Type: application/json" \
    -d '{"name":"api"}' http://127.0.0.1:4318/api/v1/tenant-ids/03c2…/service-accounts
{"id":"5e90…","name":"api","policy_revision":8,"state":"active"}

$ curl -X POST -H "Authorization: Bearer $OWNER" \
    http://127.0.0.1:4318/api/v1/tenant-ids/03c2…/credentials/71ab…/rotate
{"id":"c4d2…","principal":"5e90…","token":"…"}
```

**Creation grants nothing.** A new account has no grant and no credential.
[Add grants](#changing-a-service-accounts-grants-m3-slice-7), then issue a
credential by tenant and service name; before that, issuing returns `409`. The name
follows the same rules as `service`, is unique in the tenant and cannot be
changed.

**Rotation adds a replacement and ends nothing.** The replacement acts for the
same service account with exactly the same scope. No grant changes, so a
permission withdrawn from the account stays withdrawn. **The original stays valid
until you revoke it:**

1. Rotate, and store the new token.
2. Switch the service to it and make sure nothing still sends with the old one.
3. Let the [sink consumer](#sink-consumer-p1-i3b) work through the stored
   batches, because any still undelivered when the original is revoked are held
   for good. For each signal that has a sink configured, note `committed` in
   `GET /v1/status`, then wait until `indexed` reaches it.
   - This shows that no batch up to there is still open, **not that all were
     delivered**: `indexed` also passes quarantined and held batches. Check
     `completeness` and the `quarantined` and `held` counts. All of these cover
     the whole tenant, not one credential.
   - `indexed` stops advancing if the consumer has stopped on a failure.
   - A signal without a sink delivers nothing, so do not wait for it. Revoking
     holds all of the original's stored batches there, and a sink configured
     later will not receive them.
4. Revoke the original:
   `DELETE /api/v1/tenants/{name}/credentials/{credential}`.

If the token has leaked, skip step 3 and revoke as soon as the service has
switched, or at once if an interruption is acceptable.

**Lost replies.** The token is shown once.

- *Rotation:* the original still works, so rotate it again. The first replacement
  may exist, unused. Its id was in the lost reply and no route lists credentials,
  so it cannot be revoked through the API.
- *Creation:* a repeat returns `409` if the first one succeeded. Find the id by
  [listing](#listing-tenants-and-service-accounts-m3-slice-4).

Each request and its policy revision are one transaction, so a change is made
completely or not at all. A `503` does not say which: usually nothing changed, but
if the commit itself failed the change may have been made. Treat it as a lost
reply.

| Reply | When |
| --- | --- |
| `400` | Malformed body or name, or any query string |
| `401` | No bearer, or a malformed one |
| `403` | The bearer is not the current owner token, or the owner is disabled |
| `404` | No such tenant, a grant is missing, or the credential is not in that tenant. All are identical |
| `409` | The name is taken, even by a disabled account; or the credential to rotate is revoked or its account disabled |
| `413` | A rotation request with a body |
| `503` + `Retry-After` | Authority unavailable. If the commit itself failed, the change may still have been made |

## Authority upgrade and rollback

`serve`, `init`, `recover-owner`, `invalidate-log-readers` and the `allow-…` commands
upgrade an older authority in one transaction, so an interrupted upgrade leaves the old
format and the next run repeats it. **Stop the server and back up `authority.sqlite` first.** The commands
refuse to upgrade while a server is running, and give up after 2 seconds if
another process keeps reading the file; run them again. Take a new backup
afterwards.

Tokens, keys, revocations and retained batches are unchanged, and no
credential gains or loses a right. Existing credentials with the same tenant and
`service` become one service account.

An upgraded owner gets listing access only where it still holds management
grants: any of them shows the tenant, and `issue credentials` also shows its
service accounts. Withdrawn access is not given back by the upgrade, a restart
or owner recovery.

**After upgrading to slice 7:**

1. Nobody can change grants in existing tenants yet. For each tenant where the
   owner should, run
   [`allow-grant-changes`](#changing-a-service-accounts-grants-m3-slice-7).
2. Change anything that adds a permission by issuing again for an existing service:
   it now gets `409`. Add the grant first, then issue. The same goes for service
   accounts created without a credential.
3. Take the new backup after the last of these, or repeat them after a restore.

**There is no rollback in place.** Older binaries cannot enforce grants, so
their `serve` and `recover-owner` fail on an upgraded authority and leave it
unchanged. This includes every binary before slice 7: its issue route would give
withdrawn grants back. The format number goes from 3 to 5, because an unreleased
build used 4. Going back means restoring the backup, with the limits described under
[Restoring a backup](#first-owner-bootstrap-and-recovery-m3-slice-1-spec-26-s12).
This binary likewise refuses a newer format, before opening the logs.

**Slice 8** goes from format 5 to 7, for [agents and their tasks](#agents-and-their-tasks-m3-slice-8). It changes no
row, right or revision, and is as final as the others: binaries up to slice 7 refuse
it. Unreleased builds used 6 and cannot open 7 either; what they wrote is upgraded, and
agents they created hold nothing, so no task can be issued to them. Create them again
under another name.

**Format 8** gives [bootstrap tickets](#first-owner-bootstrap-and-recovery-m3-slice-1-spec-26-s12)
an end and an audit. An owner, its token and all rights stay as they are. **A ticket that
was issued before and not used stops working**, because its age is unknown: run
`recover-owner`. The upgrade also ends every agent task. Binaries up to format 7 refuse
it.

**Format 9** makes room for the rights to
[list agents and disable principals](#listing-agents-and-disabling-principals-m3-slice-9)
and for their audit. It gives nobody a right and changes no id, state or revision. It ends
every agent task. Binaries up to format 8 refuse it.

**Format 10** adds [members](#members-m3-slice-10) and their audit, and makes room for the
right to manage them. It gives nobody a right and changes no id, state or revision. It
ends every agent task. Binaries up to format 9 refuse it.

**Format 11** makes room for [credentials that read log metadata](#reading-log-metadata-authority-only-m3-slice-11),
the two rights around them and their audit. It gives nobody a right and changes no id,
state or revision. It ends every agent task. Binaries up to format 10 refuse it: they
would let such a credential read status.

## Admission order (spec §27.2)

```
connection bound → content-type/encoding check → authenticate (off async worker)
→ compressed-body bound → reserve decode budget → bounded decode (off async worker)
→ redact + capture → validate → per-signal commit capacity + tenant/global
in-flight bytes → durable append (off async worker) → reply
```

Fail-closed everywhere: undecodable bodies, deep nests, oversized field/record
counts and unhandled shapes are refused before allocation (`protobuf_budget` /
`json_budget` walk the wire first). Authorization, decode and the durable
append run on the blocking pool, not the async runtime. The pool is sized from
`Config` (`max_blocking_threads` = `max_connections + 2·commit_concurrency +
max_decoders`) so a stalled writer on one signal can never exhaust the pool and
block the other signal or authorization — verified in `isolation.rs` against
the exact runtime shape the binary builds (`build_runtime`).

Fairness is bounded to what is verified: decode concurrency is a **shared**
global bound (a gzip bomb or slow body occupies one bounded decode slot), while
request and in-flight-byte admission is per-tenant and reserved after decode.
Cross-tenant fairness *during* decode is not claimed.

## Capture and redaction (metadata-only default)

Two transforms run before any persistence:

1. **Redaction** (always, every capture mode, before any persistence): every
   **string** value — log bodies and `severity_text`/`event_name`, attribute
   values (nested `ArrayValue`/`KvlistValue` included), scope `name`/`version`,
   resource/scope `schema_url`, resource `entity_refs` (`schema_url`, `type`,
   `id_keys`, `description_keys`), span names, `trace_state`, status messages,
   event/link names, states and attributes, exception messages — is replaced
   with a constant marker when it contains a configured blocked substring
   (default `p1-secret-`). This closes the nested map/array gap the A3 exercise
   demonstrated and covers the full typed string field set. Opaque
   `BytesValue` payloads and numeric/bool scalars are **not** substring-scanned:
   they are withheld under metadata-only (content is cleared) and preserved
   verbatim under full capture as authorized typed data.
2. **Capture** (metadata-only default): content is withheld — resource/scope
   entities and schema URLs are dropped, bodies/attributes/event names/span
   names/events/links/status messages are cleared — and the record is marked
   `Withheld`. `severity_text` is standardized metadata and is kept but still
   redacted. Full capture is the explicit opt-in that retains typed content
   (still redacted), marking a record `Redacted` if anything was replaced.
   `Captured` otherwise.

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
| Empty or all-records-invalid request | 200 (with rejected count), no durable batch written; `x-observe-*` headers report `accepted=0`, `durable=0` |
| Malformed / bad encoding / bad media | 400 / 415, nothing committed |
| Unknown, malformed, revoked or disabled bearer; no grant for the action | 401 / 403, nothing committed |
| Access or capture policy changed before the commit | 401, nothing committed |
| Compressed or decoded over limit; too many records | 413 |
| Tenant admission or retained-byte quota | 429 + `Retry-After` |
| Global admission, capacity, I/O, overload, fault, ambiguous commit, unreadable authority | 503 + `Retry-After` |

Rejected records are never retried; a 429/503 honours `Retry-After`. A commit
whose reply is lost is durable-but-unacknowledged (surfaced on reopen), never
claimed as exactly-once. Every 200 carries `x-observe-accepted-records`,
`x-observe-rejected-records` and `x-observe-durable-records`; the durable count
equals the accepted count only for a request that actually committed.

## Order of authority changes and commits (M3 slice 6, internal)

A batch is checked for the last time just before its log commits. A change that
withdraws a grant, disables an account or alters capture must not take effect
between those two steps, or it could return while a batch it forbids is still
being accepted. `App::order_change` is the one internal function for such
changes. [Changing grants](#changing-a-service-accounts-grants-m3-slice-7) and
[disabling a service account](#listing-agents-and-disabling-principals-m3-slice-9) use
it; any later route that makes such a change must too.

1. Let a commit that is already waiting go first. Then wait until none is in
   progress on the affected signals, logs before spans, and keep new ones out.
   One wait of 250 ms (`ORDER_WAIT`) per change covers all of this.
2. Decide and make the change in one authority transaction.
3. Release everything, and only then hold batches if the change calls for it. A
   hold needs the writer that step 1 keeps out.

Each batch is therefore committed before the change, and stays accepted, or is
decided under it.

| If | Then |
| --- | --- |
| A commit outlasts the wait | `503`; the change never ran, and policy and revision are as before |
| Another ordered change is in progress | `503` at once; only one runs at a time, so callers must expect this and retry |
| The authority is unavailable | `503`; commits resume at once |
| The process ends after the change | It stays in force. Batches of a disabled account are held at the next start |

**Cost.** Each change can delay commits of the affected signals, for every tenant,
by up to 250 ms plus its authority transaction. A signal that is not affected is
not delayed. When both are affected and only spans is stalled, logs wait too,
within the same bound.

The bound is per change, but changes in a row do not add up without limit: a new
change lets a waiting group of commits go first. A commit waits for the change in
progress and for at most one more, if its group had already formed when it
arrived.

`App::order_change` blocks its thread for that time, so routes run it off the async
workers (`spawn_blocking`).

**Credential revocation is deliberately not part of this.** `DELETE` must work
while a writer is stalled, so it takes effect at once. A batch that slips in is
held before `DELETE` returns, or at the next start, and is never delivered.

Limits: only changes made inside the server process are ordered, not direct edits
of the database. 250 ms is a default, not a production revocation time (G6).

## Changing a service account's grants (M3 slice 7)

Both routes take the owner token and need `change grants` on that tenant, also to
read.

| Route | Body | `200` reply |
| --- | --- | --- |
| `GET /api/v1/tenant-ids/{id}/service-accounts/{account}/grants` | None | `grants`, `state`, `policy_revision` |
| `POST` on the same path | `expected_revision`, and `add`, `remove` or both | The new `policy_revision` |

```
$ GRANTS=http://127.0.0.1:4318/api/v1/tenant-ids/03c2…/service-accounts/5e90…/grants
$ curl -H "Authorization: Bearer $OWNER" $GRANTS
{"grants":["ingest_logs","ingest_spans","read_status"],"policy_revision":9,"state":"active"}

$ curl -H "Authorization: Bearer $OWNER" -H "Content-Type: application/json" \
    -d '{"expected_revision":9,"remove":["ingest_logs"]}' $GRANTS
{"policy_revision":10}
```

**Who may.** The owner gets `change grants` with each tenant it creates. Tenants
that existed before the upgrade need the local operator, once per tenant:

```
$ observer-observe allow-grant-changes STATE_DIR TENANT_ID
ALLOWED
```

`TENANT_ID` is the public id shown by
[listing](#listing-tenants-and-service-accounts-m3-slice-4). As with owner
recovery, whoever can open the private state directory may do this, and it works
beside a running server. An authority in an older format is upgraded first, which
needs the server stopped. Repeating the command prints `ALREADY ALLOWED` and
changes and records nothing. It is refused while the owner is disabled or not yet
created. Neither a restart, `init` nor `recover-owner` gives the right or takes it
away, and no command withdraws it.

**A change is exact.** Only `ingest_logs`, `ingest_spans`, `read_status` and
`read_log_metadata` can be named, each once. Adding the last one needs
[more](#reading-log-metadata-authority-only-m3-slice-11). Everything removed must be held and everything added must not be;
otherwise nothing changes. `expected_revision` is the tenant's current
`policy_revision`, so any other change in the tenant makes it stale. Use the
returned value for the next change: it can grow by more than one.

**Effect.** It applies to every credential of the account, each within the
permissions it was issued with. So giving a right back also revives older
credentials that were issued with it and never revoked, except those for
`read_log_metadata`, which end with the grant. A change that names an
ingest permission is [ordered against commits](#order-of-authority-changes-and-commits-m3-slice-6-internal)
of that signal: once it returns, nothing the withdrawn right would have allowed is
accepted. Batches accepted before stay deliverable; revoking a credential still
holds its batches.

**Issuing by service name** (`POST /api/v1/tenants/{name}/credentials`) no longer
gives rights to an existing account:

| Account | Result |
| --- | --- |
| Does not exist | Created, and granted the requested permissions and `read_status`, as before |
| Holds every requested permission | `201`; no grant changes |
| Lacks any of them | `409`; nothing is issued. Add the missing ones here first |

- The `409` also applies to an account made by
  [creating it](#creating-service-accounts-and-rotating-credentials-m3-slice-5),
  which holds nothing, and to one whose credentials had all been revoked before the
  upgrade to grants.
- `read_status` cannot be requested when issuing, so lacking it never refuses the
  request and is never repaired by it. The new credential then gets `403` from
  `GET /v1/status` until `read_status` is added here. An account that is only given
  ingest permissions here also has no status access.

**Audit.** Each grant added or removed by the `POST` route or the operator command,
or added when a tenant is created or a first credential creates its service account,
is recorded in `authority.sqlite`, table `grant_audit`, in the same transaction; if
it cannot be recorded, nothing changes. Other grants have no record: the first
owner's at bootstrap, those added by an upgrade, any that existed before the audit,
and direct edits of the database. A record holds the time, the source, the acting principal
(none for the operator), the tenant, the principal whose grant changed, the grant
and the resulting revision, by internal key. It holds no token, digest or name.
Records cannot be updated or deleted through the database's own rules, though
whoever controls the file can. No route returns them; the operator can read them:

```
$ sqlite3 -readonly STATE_DIR/authority.sqlite "SELECT a.at_ns, a.source,
    b.public_id AS actor, t.public_id AS tenant, p.public_id AS principal,
    a.change, a.action, a.resource, a.policy_revision
  FROM grant_audit a JOIN tenants t ON t.id=a.tenant_id
  JOIN principals p ON p.id=a.principal_id
  LEFT JOIN principals b ON b.id=a.actor_id ORDER BY a.id"
```

| Reply | When |
| --- | --- |
| `400` | Malformed body, unknown field or permission, nothing named, or one named twice |
| `401` | No bearer, or a malformed one |
| `403` | The bearer is not the current owner token, or the owner is disabled |
| `404` | No such tenant or account, the account belongs to another tenant, no `change grants` there, or `read_log_metadata` is to be added without `grant log metadata` there. All are identical |
| `409` | Stale revision, inexact change, or a disabled account |
| `503` + `Retry-After` | Too many concurrent reads, a commit or another change is in the way, or the authority is unavailable |

After a `503` nothing has usually changed, but if the commit itself failed the
change may have been made. Repeating it with the same revision cannot apply it
twice; if the answer is `409`, read the grants again.

Limits: refused requests and issued and rotated credentials are not
audited, and audit records are never removed. The owner's own grants and the
grants of a disabled account cannot be changed here.

## Agents and their tasks (M3 slice 8)

An agent is a principal of one tenant with its own public id and name, like a
service account. It has **no credential of its own**. It acts only through a *task*:
a token that the owner delegates to it for a few minutes, which can read that
tenant's status through `GET /v1/status` and nothing else.

**Who may.** Nobody, until the local operator allows it for one tenant, new or old:

```
$ observer-observe allow-agent-tasks STATE_DIR TENANT_ID
ALLOWED
```

This gives the active owner three grants there: create agents, delegate status, and
read status, because nobody can delegate a right they lack. The owner token itself
still cannot read status. The command otherwise works like
[`allow-grant-changes`](#changing-a-service-accounts-grants-m3-slice-7), including
that no command takes the grants back.

**Create an agent**, with the tenant's current `policy_revision` from
[listing its service accounts](#listing-tenants-and-service-accounts-m3-slice-4):

```
POST /api/v1/tenant-ids/{tenant}/agents
{"name": "triage", "expected_revision": 12}

201 {"id": "…", "name": "triage", "state": "active", "policy_revision": 13}
```

It is given `read status` on its tenant, in the same transaction and with an audit
record. Keep the id, or
[list the agents](#listing-agents-and-disabling-principals-m3-slice-9) if the operator
has allowed that.

**Issue a task:**

```
POST /api/v1/tenant-ids/{tenant}/agents/{agent}/tasks
{"task": "nightly-check", "expected_revision": 13, "lifetime_seconds": 300}

201 {"id": "…", "token": "…", "agent": "…", "task": "nightly-check",
     "scope": "read_status", "expires_at_ms": 1798329600000}
```

`task` is a label, by the same rules as names. `lifetime_seconds` may be left out: it
is 300 unless given, and at most 900. The token is shown once, only its digest is
stored, and it stops working at `expires_at_ms` at the latest. Nothing extends a task;
issue another. Agent, delegator, tenant, label, scope and times never change.

**Two clocks limit it**, and the earlier one counts:

- the host's wall clock, which must be before `expires_at_ms`;
- the time that has passed since the issue, on a clock that setting the wall clock does
  not change and that keeps running while the host sleeps (`CLOCK_MONOTONIC_RAW` on
  macOS, `CLOCK_BOOTTIME` on Linux).

So setting the wall clock back extends nothing, and setting it forward can only end a
task early. If either clock cannot be read, the request gets `503`.

**A restart ends every task.** The second limit is kept only in the memory of the
server that issued the task. The next `serve` therefore ends all tasks before it opens
its port, with an audit record for each, and does not start if it cannot. Issue new
ones after a restart.

**End a task early** with `DELETE /api/v1/tenant-ids/{tenant}/tasks/{task}`, which
returns `204`, also when it had already ended. Whoever delegated it may do this even
after losing every grant. Anyone else needs the `revoke tasks` grant on the tenant,
which no command or route gives yet.

**Each use is decided afresh.** The task must not have ended or expired, agent and
delegator must be active, the agent must still hold `read status`, and the delegator
`read status` and `delegate status`. That is checked in the transaction that records
the use, and again before the status is returned. If either check finds that a clock
has reached the task's end, it also ends the task for good, so correcting the clock
afterwards does not bring it back. If that cannot be recorded, the reply is `503`
without the status and the task is not ended yet: the next check decides afresh. A task
that something else ended first keeps that reason.

**Nothing brings a task back.** These end every task they affect, permanently and in
the same transaction:

- withdrawing any grant a task rests on, or disabling its agent or delegator;
- `recover-owner`, for all tasks, although the owner stays the same principal;
- starting `serve`, for all tasks;
- any later format upgrade.

Giving the right back does not revive the task; issue a new one. A restored backup
may contain tasks that ended after it was made. `serve` ends those too, but still run
`recover-owner` first, as [restoring a backup](#first-owner-bootstrap-and-recovery-m3-slice-1-spec-26-s12)
requires.

**Audit.** `task_audit` records each issue, use and end, with time, actor, reason and
policy revision, and never the token. Tasks ended by starting `serve` have the reason
`expired`, at a time that may be before `expires_at_ms`. What cannot be recorded does
not happen. A use is recorded when it is allowed, so the record exists even if the
second check then withholds the result. Refused requests are not recorded, except that
the first to find a task expired records its end. There is no route for the audit; with
the server running or stopped:

```
$ sqlite3 -readonly STATE_DIR/authority.sqlite "
  SELECT a.at_ns, a.event, t.name, g.name AS agent, k.public_id, k.task,
      b.name AS actor, a.reason, a.policy_revision
  FROM task_audit a JOIN agent_tasks k ON k.id=a.task_id
  JOIN tenants t ON t.id=k.tenant_id JOIN principals g ON g.id=k.agent_id
  LEFT JOIN principals b ON b.id=a.actor_id ORDER BY a.id"
```

| Reply | When |
| --- | --- |
| `400` | Malformed body, unknown field, bad name, or a lifetime outside 1 to 900 |
| `401` | On status: the token is unknown, expired or ended, or something it rests on is missing. On the other routes: no bearer, or a malformed one |
| `403` | On management routes: the bearer is not the current owner token, which includes every task token |
| `404` | No such tenant, agent or task, it belongs to another tenant, or the grant is missing. All are identical |
| `409` | Stale revision, an agent name already taken, or an agent that is disabled or cannot read status |
| `503` + `Retry-After` | Authority unavailable, or the change or use could not be recorded. If the commit itself failed, the change may still have been made |

If the reply to an issue is lost, so are the token and the id. The task cannot be used
then, and expires.

- **Names** are unique per tenant and kind, so an agent and a service account may
  share one.
- **Service-account routes do not see agents.** An agent is not listed, its public
  id looks like a missing account to the grant routes, and issuing by service name
  uses or creates the service account, whatever agents exist.
- **Revision.** Creating or disabling an agent advances the tenant's policy
  revision. Issuing, using and ending a task does not.

Limits: no route renames agents, lists tasks or changes what an agent holds, and those
states are tested on the database directly. Each use of a task
writes to the authority database. Records are never removed.

The second clock is tested by replacing its readings and by reading the real one while
the host is awake, on macOS and, for the version merged in PR #60, in
[CI on Linux](https://github.com/JNLei/observer/actions/runs/52153305388). **Not
tested:** a host that sleeps, on either system, and a virtual machine that is paused or
restored from a snapshot while running. That it counts sleep rests on the systems'
documentation. It is not expected to see such a pause or restore: then only the wall
clock limits the task, once it is corrected.

## Listing agents and disabling principals (M3 slice 9)

Three rights, each for one tenant. **Nobody has any of them until the local operator gives
it to the active owner**, in new and old tenants alike. Neither creating a tenant or an
agent nor an upgrade does:

| Command | Grant | Route |
| --- | --- | --- |
| `allow-agent-discovery` | `discover agents` | `GET /api/v1/tenant-ids/{tenant}/agents` |
| `allow-agent-disable` | `disable agents` | `POST /api/v1/tenant-ids/{tenant}/agents/{agent}/disable` |
| `allow-service-account-disable` | `disable service accounts` | `POST /api/v1/tenant-ids/{tenant}/service-accounts/{account}/disable` |

```
$ observer-observe allow-agent-disable STATE_DIR TENANT_ID
ALLOWED
```

The commands work like
[`allow-grant-changes`](#changing-a-service-accounts-grants-m3-slice-7). No command takes
a right back. [Listing service accounts](#listing-tenants-and-service-accounts-m3-slice-4)
is as before.

**Listing** answers `{"policy_revision": 14, "agents": [{"id": "…", "name": "triage",
"state": "active"}]}`, with pages, consistency and replies as for service accounts.

**Disabling is permanent.** There is no route or command to enable or delete a principal,
and its name stays taken. Send the tenant's current revision:

```
POST /api/v1/tenant-ids/{tenant}/agents/{agent}/disable
{"expected_revision": 14}

200 {"policy_revision": 15, "state": "disabled"}
```

- **An agent:** its running tasks end in the same transaction, and it gets no new ones.
- **A service account:** every credential it has, rotated ones included, is refused on
  every route. No credential can be issued or rotated for it, and its grants cannot be
  changed. Everything still stored for its credentials is held for good, as when
  [revoking](#revocation) each of them. To deliver it first, stop the service and wait as
  described for [rotation](#creating-service-accounts-and-rotating-credentials-m3-slice-5).
- **Status:** a read in progress is checked again before its result is released, so it
  gets `401`. For a service account the same check now also covers a revoked credential
  (`401`) and a withdrawn `read status` (`403`).

**Order.** Disabling a service account is
[ordered against commits](#order-of-authority-changes-and-commits-m3-slice-6-internal) on
both signals: each batch is accepted before it, and then held, or refused. So while either
signal is stalled it fails with `503` and changes nothing. **Revoking single credentials
still works then**, at once.

**Holds follow** when the signals are released, one per credential and signal. A batch
that is not held yet is not sent either, because the
[sink consumer](#sink-consumer-p1-i3b) checks its credential first. A batch that passed
that check just before may still go out, and what was sent stays sent. If a hold fails,
the reply is `503`, the account is disabled all the same, and the other signal is held.
Then:

| The log | What completes the holds |
| --- | --- |
| Still runs, e.g. after a full disk or queue | Repeating the request |
| Stopped on the error, so it refuses all batches too | A restart. `serve` holds what is missing and does not start if it cannot |

**Repeating** a disable is safe: with any `expected_revision` it returns `200` and the
current revision, and changes and records nothing. It only finishes missing holds. So
after a `503` or a lost reply, send the same request again. A `409` then means that it had
not been made and the revision has moved on.

**Audit.** `principal_audit` records each disable in the transaction that makes it, with
time, actor, tenant, principal and resulting revision, by internal key and without
secrets. If it cannot be recorded, nothing changes. A principal that was disabled by
editing the database has no record. There is no route for it:

```
$ sqlite3 -readonly STATE_DIR/authority.sqlite "SELECT a.at_ns, a.event, p.kind,
    b.public_id AS actor, t.public_id AS tenant, p.public_id AS principal, a.policy_revision
  FROM principal_audit a JOIN tenants t ON t.id=a.tenant_id
  JOIN principals p ON p.id=a.principal_id JOIN principals b ON b.id=a.actor_id ORDER BY a.id"
```

| Reply to a disable | When |
| --- | --- |
| `400` | Malformed body or unknown field |
| `401` | No bearer, or a malformed one |
| `403` | The bearer is not the current owner token, or the owner is disabled |
| `404` | No such tenant or principal, it belongs to another tenant or is of another kind, or the grant is missing. All are identical |
| `409` | Stale revision, and the principal is still active |
| `503` + `Retry-After` | A commit or another change is in the way, another service account is being disabled, a hold failed, or the authority is unavailable |

Limits: the owner cannot be disabled here. One service account is disabled at a time, and
the holds take two writes per credential it ever had, which the request waits for; if the
client leaves, they still finish.

## Members (M3 slice 10)

A member is a human other than the first owner. It belongs to **one tenant, for good**, and
can do **one thing, if granted: read that tenant's `GET /v1/status`**. It cannot send or
query telemetry, manage anything or delegate to an agent.

**The local operator allows this per tenant.** Nothing else gives the owner the right to
manage members, neither creating a tenant nor an upgrade:

```
$ observer-observe allow-member-management STATE_DIR TENANT_ID
ALLOWED
```

> **The owner can act as any member.** The owner's client receives each member's token when
> it is issued or replaced, hands it to the human, and can use it itself. The owner can
> also replace a token or grant the status right at any time. A use of the token does not
> show who used it, and status reads are not recorded. So a member's reads are no evidence
> that this human made them. Allow this only where that is acceptable.

The command works like [`allow-grant-changes`](#changing-a-service-accounts-grants-m3-slice-7)
and cannot be taken back. All routes are below `/api/v1/tenant-ids/{tenant}/members` and
take the owner token:

| Request | Body | Reply |
| --- | --- | --- |
| `GET …/members` | | `200 {"policy_revision", "members": [{"id", "name", "state"}]}`, in pages as for [service accounts](#listing-tenants-and-service-accounts-m3-slice-4) |
| `POST …/members` | `{"name", "expected_revision"}` | `201 {"id", "name", "state", "policy_revision", "token"}` |
| `GET …/members/{member}/grants` | | `200 {"policy_revision", "state", "grants"}` |
| `POST …/members/{member}/grants` | `{"expected_revision", "add", "remove"}`, only with `read_status` | `200 {"policy_revision"}` |
| `POST …/members/{member}/replace-token` | `{"expected_revision"}` | `201 {"token", "policy_revision"}` |
| `POST …/members/{member}/revoke` | `{"expected_revision"}` | `200 {"policy_revision", "state": "revoked"}` |

- **A new member has no grant.** Its token gets `403` on status until `read_status` is
  added, and again once it is removed.
- **The token** is random and appears only in the two `201` replies. Only its SHA-256 is
  stored. It does not expire.
- **Replacing** ends the old token in the same transaction. The grant stays.
- **Revoking is permanent.** The token is dead and there is no new one, also after a
  restart or [owner recovery](#first-owner-bootstrap-and-recovery-m3-slice-1-spec-26-s12).
  The name stays taken. The same person can only be added as a new member under another
  name, without the old grant. Restoring an older backup does bring the access back, as
  for [everything else](#authority-upgrade-and-rollback).
- **Status** decides as for a service account: active member, current token and grant,
  before the logs are read and again before the result is released. A replaced or
  revoked token gets `401`, a withdrawn grant `403`.
- **Owner recovery does not end member tokens.** If the owner token was stolen, also
  replace the token of every member, or revoke the member.

**After a lost reply,** list the members first. If a create went through, the member is
there but its token is lost: replace it. If a replacement went through, the old token is
dead: replace it again at the current revision. A revoke can simply be repeated: with any
`expected_revision` it returns `200` and changes and records nothing.

**Audit.** `member_audit` records each create, replacement and revoke in the transaction
that makes it, with time, actor, member and resulting revision, and without names or
tokens. Grants are recorded in [`grant_audit`](#changing-a-service-accounts-grants-m3-slice-7).
If a change cannot be recorded, it is not made. There is no route for either:

```
$ sqlite3 -readonly STATE_DIR/authority.sqlite "SELECT a.at_ns, a.event,
    b.public_id AS actor, t.public_id AS tenant, p.public_id AS member, a.policy_revision
  FROM member_audit a JOIN members m ON m.principal_id=a.member_id
  JOIN tenants t ON t.id=m.tenant_id JOIN principals p ON p.id=a.member_id
  JOIN principals b ON b.id=a.actor_id ORDER BY a.id"
```

| Reply | When |
| --- | --- |
| `400` | Malformed body, name or continuation, unknown field, or a grant other than `read_status` |
| `401` | No bearer, or a malformed one |
| `403` | The bearer is not the current owner token, or the owner is disabled |
| `404` | No such tenant or member, it belongs to another tenant or is another kind of principal, or the operator has not allowed it. All are identical |
| `409` | Stale revision, name taken, or the member is revoked and the request is not a revoke |
| `503` + `Retry-After` | The authority is unavailable or too many reads are in progress |

Limits: a member has one tenant and one token. It cannot choose or replace the token
itself, and there is no sign-in.

## Reading log metadata: authority only (M3 slice 11)

This is only the authority that a query has to ask. By default no route returns log data.
The one query is a [draft for a synthetic proof](#draft-query-of-log-metadata-synthetic-proof-only),
switched off unless configured. TEST-006 stays open, and real data stays behind gate G6.

The right covers **the event time and severity number of the tenant's own logs**. It does
not cover bodies, attributes, names, spans, status or another tenant. Only a service
account can hold it. Three steps lead to a read, each off by default:

1. The local operator allows it for one tenant, new or old:

   ```
   $ observer-observe allow-log-metadata-reads STATE_DIR TENANT_ID
   ALLOWED
   ```

   The command works like [`allow-grant-changes`](#changing-a-service-accounts-grants-m3-slice-7)
   and cannot be taken back. It gives the owner `grant log metadata`, not the right to
   read.
2. The owner adds `read_log_metadata` to a service account through the
   [grants route](#changing-a-service-accounts-grants-m3-slice-7), which also needs
   `change grants`. Removing it needs only `change grants`.
3. The owner issues a credential for that account. This has no route or command yet, only
   the library call `Authority::issue_log_reader`. It takes the public ids of tenant and
   account and the current revision, and needs `change grants`, `issue credentials` and
   `grant log metadata`. The account must hold the right already.

> **The owner can read as any such service account.** It receives the token when it is
> issued or rotated, and can use it. Nothing shows who used it.

- **One use.** The credential cannot send telemetry, read status or manage anything, even
  if its account may. No other credential of the account can read log metadata. The P1
  issue route is unchanged and cannot issue one.
- **One grant.** The credential is bound to the grant it was issued for. Removing
  `read_log_metadata` ends it for good, and adding it again does not bring it back: issue
  another.
- **Rotation** through the [usual route](#creating-service-accounts-and-rotating-credentials-m3-slice-5)
  keeps the scope and the grant. It is refused with `409` once the grant is gone. The
  original works until it is revoked.
- **[Revoking](#revocation)** ends it at once, and so does disabling the service account.
  Neither a restart nor owner recovery ends or revives one. So if the owner token was
  stolen, also remove and add `read_log_metadata` again on each account that holds it.
- **Restoring an older backup** brings back the credentials and grants of that time, as
  for everything else, until the [step below](#after-restoring-a-backup) ends the
  credentials.

**Decisions.** A read is decided on the current authority when it begins, before each
query, page and fetch, and once more when the result is released. No lock is held while
data is read. The last decision and the handover of the finished result to the sender are
one step, which excludes any change of the authority, by this process or another. So a
change is either made before, and the result is dropped, or after the handover, and then
the result cannot be called back. Sending it to the client comes later. If the authority
cannot be read, nothing is released.

| Refusal | When |
| --- | --- |
| Unauthenticated | The token is unknown or revoked, its account is disabled, or it is an owner, member or task token |
| Denied | Any other credential, or one whose grant is gone |
| Unavailable | The authority cannot be read now |

**Audit.** Grants are recorded in [`grant_audit`](#changing-a-service-accounts-grants-m3-slice-7).
`reader_audit` records each issue, rotation and first revoke of such a credential in the
transaction that makes it, with time, actor, credential, the rotated original and the
resulting revision, by internal key and without secrets. If it cannot be recorded, nothing
changes. Reads are not recorded.

**If a revoke fails with `500`,** assume that the credential still works. A revoke whose
record in `reader_audit` fails is rolled back with it. There are two cases:

- **The authority can still be written.** End the access another way, with the owner token:
  [remove `read_log_metadata`](#changing-a-service-accounts-grants-m3-slice-7) from the
  account, which ends all its credentials for log metadata, or
  [disable the account](#listing-agents-and-disabling-principals-m3-slice-9), which ends
  everything it does, for good, and needs its own operator command. Neither writes to
  `reader_audit`; each has an audit record of its own and is made only with it.
- **The authority's storage cannot commit changes.** Then these fail too. Make the storage
  writable again first, then retry. If that takes a backup, credentials and grants return
  to their state at that time, and the next step is required.

### After restoring a backup

A backup can hold credentials for log metadata that were revoked, or whose right was
withdrawn, after it was taken. The local operator ends all of them, with the server
stopped and before it serves the restored authority:

```
$ observer-observe invalidate-log-readers STATE_DIR
INVALIDATED 2
```

The number counts the unrevoked credentials whose grant was still there, including those
of disabled accounts, which could not be used anyway. The whole order is under
[restoring a backup](#first-owner-bootstrap-and-recovery-m3-slice-1-spec-26-s12): stop,
restore, `invalidate-log-readers`, `recover-owner`, `serve`, issue again.

- **Effect.** In every tenant, each unrevoked credential for log metadata is refused for
  good, as after a withdrawal. The command replaces the grant it is bound to with an equal
  one, so the service account keeps the right. Nobody can read with it until the owner
  issues a credential for that account again, on the current revision.
- **Not affected.** Every other credential and grant, members, agents, the owner and
  stored batches. The revision of each tenant concerned advances by two for each account.
- **The right itself comes back with the backup.** An account that lost
  `read_log_metadata` after the backup holds it again, though no credential can use it.
  Check the grants, and remove those that should be gone, before issuing.
- **Audit.** For each account, `grant_audit` gets a `remove` and an `add` of
  `read log_metadata` with source `operator`, in the same transaction. `reader_audit`
  gets nothing, as for any withdrawal.
- **Failure.** Whatever the error, do not start the server, and stop it if it is running.
  Fix the cause and repeat the command until it prints `INVALIDATED`. The credentials are
  ended all together with their records, or not at all, but a failure does not tell which.
- **`serve` may still start after a failure.** While `STATE_DIR/log-readers.pending`
  exists, it refuses. The command writes that file before it changes anything and removes
  it last, so an interruption in between leaves it. The file can be missing if the command
  failed earlier, for example because a server was running or the directory could not be
  written. It is also gone if only the very last step failed, which makes its removal
  durable; the credentials are ended then. Do not delete the file yourself. No other
  command removes it, and binaries from before this command ignore it.
- **Repeating** it is safe and prints `INVALIDATED 0` if there is nothing left to end.
  Once new credentials are issued it ends those too, because it cannot tell them from
  restored ones. So do not run it as part of an ordinary restart.

> **Nothing detects a restore.** If an older `authority.sqlite` gets back in any other way,
> such as a snapshot of the disk or virtual machine, a copy of the whole state directory,
> or a restore without this command, `serve` starts and the old credentials work. Stop the
> server and follow the order above. A snapshot of a running virtual machine brings back a
> running server: what it answers before it is stopped cannot be called back.

## Draft query of log metadata (synthetic proof only)

The owner approved this ahead of gate G2, for synthetic logs only
([#86](https://github.com/JNLei/observer/issues/86),
[#18](https://github.com/JNLei/observer/issues/18)). It is a **draft**: paths, fields and
the backend's side may change or go. It selects no engine. The only backends are the fake
in `log_query.rs` and the [trial over two pinned stores](p2-synthetic-log-swap.md).

It is off by default, and then its paths are as unknown as any other. To switch it on, give
`serve` the Unix socket of a backend:

```
$ OBSERVE_LOG_READ_SOCKET=/private/dir/backend.sock observer-observe serve STATE_DIR
```

Only a [credential for log metadata](#reading-log-metadata-authority-only-m3-slice-11)
reads, and only its own tenant's logs. Both requests are JSON, and a field that is not
listed is refused.

| `POST /api/v1/draft/log-metadata/…` | Request | Reply |
| --- | --- | --- |
| `query` | `{start_ns, end_ns, limit}`: `start_ns ≤ time < end_ns`, at most an hour, 1 to 100 logs | `{logs: [{reference, time_ns, severity}], truncated, withheld}`, by time |
| `fetch` | `{reference}` | `{log: {reference, time_ns, severity}}` |

- **`time_ns`** is an integer beyond what a double holds exactly. `severity` is the OTLP
  severity number, 0 if the log has none.
- **`truncated`** means that more logs matched. There is no cursor: ask for a shorter
  window. **`withheld`** means that logs were left out because what is stored for them is
  ambiguous. Neither says anything about logs that have not reached the store.
- **A reference** is random and says nothing. It works for the service account that got it,
  so also after a rotation, for five minutes, until a restart, and while the log is exactly
  as it was. A service account holds 1000; its oldest give way. At most 64 accounts hold
  any; another one's query gets `503` until some have expired.
- **`404`** is the same for a reference that was made up, belongs to somebody else, has
  expired or was displaced, and for a log that was deleted, changed or became ambiguous.
  Replies are alike in status, body and all headers but `Date`. Timing was not compared,
  and does differ: only a live reference of one's own causes a read.
- **Access** is decided before the request body is read, again right before the backend is
  asked, and with the release of the finished reply, `404` included. If it ended, the reply
  is `401` or `403`, and no reference is made.
- **`503`** is all that a caller learns if the backend is down, slow (two seconds in all),
  refuses, or sends more than 64 KiB or anything outside the contract below. It is never
  an empty reply. `stderr` says which, without content. The same goes for one read too
  many: four run at once, two for one tenant. Intake and status do not use the backend.

**The backend** gets two requests, at `/draft/v1/logs/range` with
`{tenant, start_ns, end_ns, limit}` and at `/draft/v1/logs/record` with
`{tenant, id, time_ns}`. It answers both with `200`, `application/json` and
`{tenant, rows: [{tenant, id, time_ns, severity, version}], truncated, withheld}`. The
outer `tenant` repeats the request's. That of a row is **the one stored with the log**,
`id` its [record id](#capture-and-redaction-metadata-only-default), `version` a SHA-256
in hex of everything stored about it. Rows come by time, then id in byte order, no id
twice. A log with more than one version is left out and sets `withheld`. Ids, versions and
tenants are not passed on.

**What keeps tenants apart, and what does not**

- **The backend must be private.** It serves every tenant without asking who calls. So it
  is a Unix socket, never a TCP port, and its directory must belong to the user of `serve`
  with no rights for others. At the path itself there must be a socket of that user: no
  link, no other file, no second name for it. Both are checked at the start, when it may
  still be missing, and before each read, when it may not. Nothing is sent before the
  system says that the process listening there is that user's too. Redirects are
  errors, and no proxy setting is read. This keeps out other users, and anybody who has
  only the server's URL and a token. **It does not keep out a process of the same user**,
  which could also read the authority itself. So run an agent as another user or in a
  sandbox without the socket and `STATE_DIR`.
- **Wrong tenants are refused only as far as the backend is honest.** A reply that names
  another tenant, in any row, is refused whole. A backend that labels another tenant's log
  with the name it was asked for cannot be caught here. Each backend needs its own test.
- **The tenant is named by its name**, because that is what
  [`OBSERVE_STAMP_IDENTITY`](#sink-consumer-p1-i3b) stores with a log. Names are unique in
  the authority's database, and nothing renames or deletes a tenant. That holds within one
  authority only. After restoring an older authority or creating a new one, a new tenant
  can get the name of a lost one, **and would read its logs**. So never use a store with
  an authority other than the one it was filled under.

**Not covered:** whether ending an exchange also ends the work in a store, an audit of
reads, and expiry of the credentials. Real stores only as far as
[the trial](p2-synthetic-log-swap.md) goes.

## Revocation

`revoke` sets `revoked_ns` (never deletes, idempotent: a retried revoke never
overwrites the original revocation time), so already-committed batches stay
attributable. It then asks each signal's writer in turn to hold the credential's
batches. It takes no barrier, so a stalled writer on one signal never blocks
commits on the other. The `CommitGuard` recheck refuses later batches, and one
checked just before the revocation commits ahead of the hold and is held too.
Committed batches are `hold`-marked and preserved
across restart, and on reopen the intake reconciles every revoked credential's
committed batches to `held`, so a crash between revoke and hold self-heals.
Concurrent management revocations are bounded (`revoke_concurrency`), so
repeated revoke retries while a writer is stalled cannot pin the blocking pool.

## Defaults (PROPOSED, reversible)

Compressed 4 MiB, decoded 16 MiB, 4 decoders, 32 connections, 256 records /
4096 fields / depth 32 per request; per-tenant retained quota 64 MiB, global
256 MiB; per-tenant admission 16 requests / 32 MiB, global 64 requests /
128 MiB; 8 concurrent durable commits per signal; 1 concurrent management
revocation; 4 async worker threads and a blocking pool of
`max_connections + 2·commit_concurrency + max_decoders` threads. All
configurable via `Config`. The 256-record / 4096-field per-request
bounds are non-retryable
413s, so a large Collector batch over these defaults is refused (not
truncated); raise them for higher-volume deployments. Content type is matched
exactly (`application/json`), so `application/json; charset=utf-8` is a 415.

## Backlog

- I4: async consumer, checkpoint/replay, per-record dispositions, orphan budget,
  fairness. `GET /v1/status` already reports positions, but their acceptance
  validation is still outstanding (see Tests).
- Detached payloads (large values), per TEST-063, are not implemented. Moved out
  of P1 ([ADR-024](../adr/ADR-024-p1-exit-criteria.md)); still required before
  large agent payloads.

## Tests (local-only, synthetic fixtures)

`backend/observe/tests/` plus unit tests in `capture`/`stored`. All use
loopback sockets, disposable 0o700 temp dirs and owned child processes; no
host fault injection, disk fill, real data or untrusted network exposure.

- `acceptance.rs` — one installation from empty storage through recovery and restart,
  with the commands and the HTTP API alone; see
  [M3 acceptance flow](#m3-acceptance-flow).
- `bootstrap.rs` — toward TEST-053, through the real subcommands and HTTP API:
  concurrent `init`, racing and unauthorized bootstrap, replay, restart, SIGKILL
  around bootstrap, tickets over in another process, recovery racing redemption, the
  audit, the upgrade from format 7, recovery (also behind a reader, with live intake, and after a
  restore), and refusal of untrusted, lost or unprovisioned authority state.
- `principals.rs` — opaque and stable tenant and principal ids across restart and
  recovery; same-named services isolated between tenants; P1 upgrade through
  `serve`, `init` and `recover-owner`, interrupted, concurrent, repeated and
  beside a running server; P1 permissions kept without widening; mismatched or
  newer authorities refused.
- `authorization.rs` — default deny per grant, tenant and principal state; no
  owner bypass or existence leak; policy changes between authorization and commit
  on both signals; monotonic revisions; unreadable authority.
- `discovery.rs` — bounded, complete pages without secrets; access changed
  between pages; hidden and missing tenants alike; tenant isolation; unreadable
  authority; upgrade from the slice 3 format without restoring withdrawn access.
- `service_accounts.rs` — creation grants nothing and fits the P1 issue route;
  hidden and missing tenants alike; failed creation leaves nothing.
- `rotation.rs` — overlap until explicit revocation, which still holds batches;
  same scope and no regained rights; both grants needed; tenant isolation; failed
  rotation leaves the original working.
- `commit_order.rs` — a change against a commit in both orders on both signals
  (commit first needs `failpoints`); a lost wait or an unavailable authority
  changes nothing; bounded stall; successive changes do not overtake a waiting
  commit; one change at a time, without affecting revocation; restart. Turns under
  steady slow traffic are tested in `ingest-log/tests/revocation.rs`.
- `grant_changes.rs` — withdrawal and return on each signal; tenant isolation;
  stale, inexact and concurrent changes; policy moving on during the wait; rollback;
  restart; a checked batch stays accepted (needs `failpoints`).
- `policy_api.rs` — the grant routes and the operator command: default and opt-in
  rights, upgrade from format 3, identical refusals, issuing by name, audit records
  and their atomicity, withdrawal under traffic with competing owners.
- `agents.rs` — durable identity, tenant and kind isolation, same labels, refusal
  through edited credentials and grants, and the upgrade from formats 5 and 6: every
  row, reference and rule kept, no key given twice, all or nothing, and 20,000
  principals without quadratic time.
- `agent_tasks.rs` — the operator command, issue, use and end of a task: tenant
  isolation, identical refusals, stale revisions, lifetimes, no other use, no revival
  after each right is given back, after recovery or from a backup, rights checked at
  use, audit records and their atomicity, unavailable authority, a clock set back, and
  a restart that ends every task or fails. Unit tests in `authority.rs` set both clocks:
  the exact expiry on each, a clock set back for a task never presented, a task that
  ends or expires while status is read, with its record, its failure and a revocation at
  the same time, a missing clock or deadline, and how a later start or
  upgrade ends tasks.
- `lifecycle.rs` — listing agents and disabling principals: one opt-in per right and
  tenant, pages, identical refusals, stale and repeated requests, audit records and their
  atomicity, both signals in order with commits (commit first needs `failpoints`), a
  stalled signal, failed holds repaired by repeating or restarting, queued batches never
  sent, and the upgrade from format 8. Unit tests in `authority.rs` disable, revoke or
  withdraw while status is read.
- `members.rs` — members of a tenant: the opt-in, pages, refusal before and after the
  grant, replacement, revoking across restart, `init` and recovery, identical refusals,
  stale and repeated requests, audit records and their atomicity, tokens in no file or
  output, access lost while status is read (needs `failpoints`; also a unit test in
  `authority.rs`), and the upgrade from format 9.
- `log_query.rs` — the draft query of log metadata against a fake backend: off by default, a
  private socket only and nothing in its place, two tenants with the same record id,
  everybody who may not read, malformed requests, unusable references, access lost before
  and during a read, every failure of the backend beside working intake, and the bounds.
- `log_metadata.rs` — the authority over log metadata, without a query: the three steps
  and what is refused before each, the single use, every right that issuing needs, no
  revival after withdrawal, restart or recovery, rotation, access lost at each decision of
  a read, no release after an answered change made by another process, audit records and
  their atomicity, the command after a restore (what it ends and leaves alone, issuing
  again, repeating, a running server, a busy authority, a failed record, and no `serve`
  until it succeeds), and the upgrade from format 10. A unit test in `authority.rs` checks
  that the release excludes any change.
- `intake.rs` — TEST-030 response meanings, unauthorized never stored,
  TEST-043 tenant-from-authority (not client attributes), partial success, JSON
  path.
- `identity.rs` — interleaved, asymmetric tenant/credential ids mapped
  correctly through both signals; durable identity, policy version, per-tenant
  quota, scoped hold after revoke, and reopen hold reconciliation on **both**
  signals.
- `redaction.rs` — canaries in every typed string field (both encodings),
  including resource `entity_refs`, never reach DB/WAL/diagnostics;
  metadata-only minimization (opaque `BytesValue` withheld) and full redaction
  with authorized typed data preserved.
- `durability.rs` — TEST-056 receiver-side: HTTP → log → SIGKILL after ACK →
  reopen byte-exact; empty/all-rejected writes no durable batch; error replies
  carry no payload.
- `revocation.rs` — revoke holds committed and blocks new; survives restart;
  synchronized commit-guard race on **both** signals; idempotent revoke.
- `revoke_isolation.rs` — under the production runtime shape, a revoke while one
  writer is stalled does not block the other signal, a concurrent revoke retry
  is refused 503 (bounded), and the revoked credential stays revoked with its
  batches held after release.
- `isolation.rs` — under the production runtime shape (`build_runtime`, default
  config) a stalled writer on either signal does not block the other, with
  per-signal commit capacity filled past the old pool size and a 503 on
  overflow.
- `limits.rs` — TEST-051 gzip bomb / oversized / record limit; tenant quota 429
  vs global pressure 503.
- `status.rs` — `GET /v1/status` authorization, tenant isolation, response shape
  and pending-attempt fields. `attempt_probe.rs` and `attempt_restart.rs` check
  those fields under saturation, restart, probe outage, lowered limits and mode
  switches.
- `consumer.rs` — I3b sink consumer: drain/dispatch/retire on success; revoked
  credential held and never dispatched; ambiguous drop-reply not retired;
  partial/permanent rejections preserved and fail closed (never retried);
  503 backs off and is not retired; held tail skipped once (no spin); a held
  head batch does not wedge another tenant; SIGTERM exits promptly with
  blocked consumers; identity stamps override reserved client keys;
  independent logs+spans consumers drain concurrently.

**P1 evidence and gaps:** TEST-058, 060 and 061 have synthetic cross-process
scenarios, with limits listed in [validation-p1.md](validation-p1.md); TEST-061
is partial. On 2026-12-25 the owner accepted TEST-058 and 060 on a test
destination, TEST-061 as partial and TEST-066 on test evidence
([ADR-024](../adr/ADR-024-p1-exit-criteria.md)). TEST-057 is recorded with no
pass or fail line until a product to compare against is chosen, and must
additionally account for I2's separate maintenance syncs. Records for TEST-056,
057 and 062, with their limits, are in
[validation-p1.md](validation-p1.md#commit-truth-test-056).

### M3 acceptance flow

`acceptance.rs` never opens the database, and takes ids and policy revisions from
replies, so it shows that this much can be managed without a UI or a manual edit. It
has three sequential flows, the second for disabling principals and the third for members,
each with one server at a time: another starts after the first was killed. Two more tests
compare refusals and check that status keeps to one tenant. The owner has accepted
TEST-053, and TEST-005 for the local M3 scope, which is reading a tenant's status.
**TEST-006 is not complete.**

| Test | Shown by the flow | Still open |
| --- | --- | --- |
| TEST-053, first authority from clean storage | `init` on nothing; a wrong ticket is refused; one owner per ticket, also after a restart; recovery beside a running server ends the old token and every task, and keeps tenants, accounts and rights | Expiry, the audit, races, crashes and repeated `init` are in `bootstrap.rs` and unit tests, which also use the database. A reboot was not tested, and the audit can only be read with `sqlite3` |
| TEST-005, same authorization for each kind of principal | **Accepted for the local M3 scope.** A human (a member), a service account and an agent with a task are each refused and allowed alike to read their tenant's status. Each does only what it was granted, and the owner can neither ingest nor read status. A revoked member and a disabled agent or service account can do nothing more, also after a restart and recovery | Outside that scope: status is the only action they share, and there are no environments. The owner can use a member's token, so the flow does not tell humans apart. Rights withdrawn from the owner or an agent, and a disabled owner, are tested only by editing the database |
| TEST-006, tenant isolation | Status shows a member, a service account and a task only their own tenant: another tenant's logs and spans, sent under the same service name, change nothing in it. Naming a tenant in a query string or `X-Scope-OrgID` gets `400` on status and intake and stores nothing. For the owner, a tenant without the opt-in, and another tenant's account, credential, agent, task or member, get the same `404` as one that does not exist. For reading and changing grants, so does an id of another kind. A member, service account or task gets the same `403` there for its own, foreign and missing ids | **Not complete.** The only telemetry query and reference fetch are a [draft](#draft-query-of-log-metadata-synthetic-proof-only), tested in `log_query.rs` against a fake backend and in a [trial](p2-synthetic-log-swap.md) with seeded logs, and not part of this flow. No principal but the owner can address another tenant. Replies are compared by status, body and all headers but `Date`, not by timing |

**No public way yet** to enable or delete a principal, disable the owner, list credentials or tasks, withdraw an operator opt-in, let anyone but its issuer end a
task, let a member replace its own token, issue a credential that reads log metadata, or read the audit other than with `sqlite3`. Credentials are still issued and
revoked by tenant name. The flow does without these.

## No claims

`local_sync` survives process crash/restart only; no node, disk or power-loss
survival is claimed. No throughput, durability or zero-loss claim beyond the
crash test above.
