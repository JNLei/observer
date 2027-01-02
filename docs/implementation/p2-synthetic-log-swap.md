# P2: two log stores behind one draft query (synthetic)

Second part of the proof the owner approved ahead of gate G2
([#86](https://github.com/JNLei/observer/issues/86)): the
[draft log reads](otlp-intake.md#draft-query-of-log-metadata-synthetic-proof-only) of
`observe`, over the pinned Loki and then the pinned ClickHouse, with the same binary,
contract and steps. Seeded synthetic logs only, off by default.

**It is not** a production integration, an engine choice or a full qualification. **No
agent was run**, and nothing here isolates one. G2, G6, TEST-006 and TEST-011 stay open.
Related: REQ-008, REQ-015, REQ-016, REQ-026, REQ-032; ADR-020, ADR-025, ADR-026.

## How it works

`observe` → private Unix socket → bounded reader
([`log_reads`](../../benchmarks/storage/src/log_reads/mod.rs)) → unchanged trial adapter →
store. The reader is trial code in `storage-bench`, not a service of the product. Only its
start names a store.

- **Socket.** `observe` needs a private directory and, at the path itself, a socket of its
  own user with one name: no link, file or second name. It looks before each read, and
  after connecting asks the system who listens, before it sends anything. The reader makes
  its socket with mode `0600`, replaces nothing, and hangs up on other users.
- **Tenant and ID** come from the stamps inside the stored record, never from the request.
  Every row a read returns is checked before any is used. One row with another tenant, a
  missing or repeated stamp, another ID, or a time or ID that was not asked for refuses the
  whole reply.
- **Ambiguity.** All logs of a trial lie within three hours, and each query also reads the
  tenant's whole three hours. A log with more than one version there is withheld, however
  far apart they are. So is one without an event time of its own, because the adapters file
  it under the time it was observed.
- **Bounds.** Four lookups at once and no queue; at most two reads each, of at most 101 and
  513 rows; 600 ms for the store per read, 1.5 s for the answer; requests of 4 KiB, replies
  of 64 KiB, seeded logs of 8 KiB. A tenant with more than 512 logs gets `503` for queries.
  A lookup counts until the adapter returns, also when its caller timed out or left, and
  then starts no second read.
- **One store per authority.** A trial makes a new directory with a new authority and a new
  store, and refuses a path that exists. A store that already holds logs of one of the
  authority's tenants cannot be claimed. So a restored authority starts with an empty one.

Reading three hours for every query, and the limit of 512 logs, are for this trial and no
design for a product.

## Evidence

**Offline**, in CI, over the in-memory adapter (so no evidence about a store):

```sh
cargo test --locked -p observer-observe --lib log_read::
cargo test --locked -p observer-observe --test log_query
cargo test --locked -p storage-bench --lib log_reads::
```

They run the steps below behind the real `observe` app, and what needs a store that
misbehaves on purpose: each bad row, a store that hangs, repeats and truncated lookups, a
restored authority with a tenant of the same name, and its control, where the old store
does show the old log. Changing a real owner takes root, so a wrong user is tested by
comparing with another user's number.

Each of 20 checks (5 in `observe`, 15 in the reader) was then taken out by hand, one at a
time, and a test failed each time. The reader's check of who connects survived at first;
its test now sends a request. This was done once and is not in CI.

**Pinned stores**, once each, one after the other, on 2027-01-01 (Apple M4, 16 GiB, macOS
15.6), at commit `f92916614d0f4b71ae463175e47c0e73efa361f1`:

```sh
./scripts/bench-storage.sh --log-reads
```

It needs both pinned executables in `benchmarks/ingest/bin/` on macOS arm64, compares their
digests before running them, and downloads nothing. They were copied from another
worktree. A sandbox profile refuses every connection that is not to loopback. It exited 0;
the [reports and digests](p2-synthetic-log-swap/) are its output.

| Step | Loki 3.7.10 | ClickHouse 26.12.7.8 |
| --- | --- | --- |
| 8 queries of two tenants with colliding IDs and times, compared with what was seeded | equal | equal |
| Every returned reference fetched by its tenant, and by the other one | found; `404` | found; `404` |
| A log without event time; two versions at one time, and 90 minutes apart | withheld | withheld |
| 513 logs of one tenant | `503`, too many | `503`, too many |
| The same read with a limit of 1 ms | `503`, ended by the store | `503`, ended by the store |
| A log stamped with another tenant than it was filed under | `503`, foreign tenant | `503`, foreign tenant |
| Control: dropped tenant filter, query and fetch of both tenants | `503`, foreign tenant | `503`, foreign tenant |
| Control: the same with rows labelled from the request | **foreign log released**, found by the comparison | the same |
| Claiming the used store again | refused | refused |
| Store killed: a query, one of an empty window, a fetch | `503` | `503` |
| OTLP intake with the store up, and killed | `200` | `200` |

The causes are the reader's own, not read off the `503`. The answers of both stores were
identical, and so was the `observe` binary (`dd0d85a9…`).

The run ended its processes and removed its directory. The reports' `"trial": []` was
taken after ClickHouse's relay had closed, so it says nothing. The code now takes it
earlier; that has not been run against a store.

## What this does not show

- **The dropped filter is simulated.** The control asks the adapter again as the other
  tenant. It does not remove the SQL predicate or Loki's header.
- **Stamps are trusted.** The last control shows why they must come from the store. A
  writer that stamps the wrong tenant is not caught at all. The logs were seeded in the
  consumer's form and did not pass through intake and consumer.
- **A process of the same user is not kept out.** The directories keep files apart and
  other users out. Such a process can open the socket, the store and the authority. Both
  stores, ClickHouse's relay and `observe` also listen on loopback TCP, which every local
  user can reach. Loki's gRPC port there has no authentication configured.
- **Work in the store is counted, not stopped.** Whether Loki or ClickHouse stops reading
  when a caller leaves was not tested. ClickHouse has no limit on rows or bytes read.
- No restart of a store, late or concurrent writes, load or durability.

**Before any agent runs:** a separate proof that it cannot reach the stores' ports, the
socket or the files, which needs answers on Loki's gRPC port and on what the macOS sandbox
can confine.
