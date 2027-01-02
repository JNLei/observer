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
- **Listeners.** The trial takes an [inventory](#listener-inventory) of what listens three
  times, and ends with an error unless each is exactly what was expected.

Reading three hours for every query, and the limit of 512 logs, are for this trial and no
design for a product.

### Listener inventory

[`inventory`](../../benchmarks/storage/src/log_reads/inventory.rs) replaces a check that
took a failed `lsof` for "nothing listens". It looks at this process (the reader and every
relay), `observe`, the store, and all their descendants.

| Expected, and nothing else | Loki | ClickHouse |
| --- | --- | --- |
| Trial | sockets `socket/logs`, `store/relay` | socket `socket/logs`; the relay's TCP address |
| `observe` | the TCP address it printed | the same |
| Store | gRPC's TCP address; socket `store/loki-http:0` | the HTTP TCP address |

- **Kinds:** listening TCP and bound UDP, each over IPv4 and IPv6, and bound Unix sockets.
  The manifest must name every kind for every owner, so "none" is said and not assumed. It
  allows only `127.0.0.1` and paths under the trial's directory. The socket files there must
  be the expected ones too.
- **When:** with the store, relay and reader up, before the first query; after the last
  control, with the same up; and after the last step, with the store killed and the rest
  up. Processes and endpoints must be the same each time, except that the store's are gone.
  Loki's socket file stays behind, and is expected to.
- **Fails on:** `lsof` not starting, exiting nonzero, writing to stderr, saying nothing, or
  taking over 10 s; any line, file type or state it does not know; a process that is missing,
  another user's, or changes meanwhile; an endpoint that is missing, extra, elsewhere, or of
  an undeclared process.
- **Sentinels:** each inventory opens one socket of each kind, and must find all five. The
  list of processes must show `lsof` itself. Every process must show its directory and
  program, which tells "no sockets" from "not read".
- **Ambiguity:** `lsof` shows an accepted Unix connection under the listener's path. It is
  told apart by being another socket's peer. Where that cannot be told, as when a connection
  is closing, it looks at most twice more and then fails.
- **Reports** hold kinds, counts, `127.0.0.1` and paths from the trial's directory: no port
  or process number. An error can name them, on the terminal only.

It uses `lsof` for the processes as well, because `ps` is setuid and the script's sandbox
profile refuses to start it. That list has the number, parent and user of each process of
this user. Files are listed for the trial's own processes only.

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

The inventory has its own tests. Invented `lsof` output runs on every system: a sound
Loki trial, and that with one thing wrong at a time. On macOS, real sockets and a real child
process are found, missed and refused, and the steps above run with all three inventories,
with `observe` in the same process and no store. Each of 33 of its checks was taken out
once, by hand, and a test failed each time. Also once, and not in CI: these tests passed
under the script's sandbox profile, and there the built `observe` was found listening once
and on nothing else.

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
taken after ClickHouse's relay had closed, so it says nothing, and the other two would have
passed had `lsof` failed.

**The listener inventory over the pinned stores: NOT RUN.** It awaits its own
[authorization](#next-run). What Loki and ClickHouse really open, beyond the one TCP
listener each that was seen, is not known. If it is more than the table says, the run fails.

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
- **The inventory is an observation, not a boundary.** It sees three moments, and not what
  opens and closes between them. It misses a process that left the trial's tree before the
  first look, and a descendant of another user. It does not cover Mach services, named pipes
  or shared memory. A bound Unix socket counts whether it listens or not. Process numbers
  are compared, not start times. It exists for macOS only, and elsewhere fails.
- No restart of a store, late or concurrent writes, load or durability.

**Before any agent runs:** a separate proof that it cannot reach the stores' ports, the
socket or the files, which needs answers on Loki's gRPC port and on what the macOS sandbox
can confine.

## Next run

Not authorized yet. Nothing below has been run, apart from comparing the digests: on
2027-01-01 both pinned executables were present in two other worktrees of the same Mac, and
equal to the pins. No tool is missing there. If one is, the result is NOT RUN. Nothing is
downloaded.

1. **Before**, in a clean worktree at the reviewed commit. The first two must print nothing.
   The third lists what earlier runs left; note it, and leave it alone. There were three
   such directories on 2027-01-01:

   ```sh
   git status --porcelain
   pgrep -fl 'ingest/bin/(loki|clickhouse)|observer-observe serve|storage-bench --store'
   find "$TMPDIR" -maxdepth 1 -name 'obs-st-*'
   git rev-parse HEAD
   ```

2. **Copy the pins** from the worktree that has them (`FROM`). The script compares both
   digests before it starts either, and stops if one differs:

   ```sh
   mkdir -p benchmarks/ingest/bin
   cp -n "$FROM"/benchmarks/ingest/bin/{loki,clickhouse} benchmarks/ingest/bin/
   ```

3. **Run once.** A failure is a result: keep it, and do not change the manifest to fit.

   ```sh
   CARGO_NET_OFFLINE=true ./scripts/bench-storage.sh --log-reads
   ```

4. **Check.** Exit 0 and "the stores agree". In both reports `listening` must have
   `started` equal to `finished`, `stopped` equal to them without `store`, all five
   sentinels, and the endpoints of the table above. For ClickHouse, `trial` must show one
   TCP listener in all three: its relay.
5. **Hand over** `loki.json`, `clickhouse.json` and `binaries.sha256` from the directory of
   the run under `benchmarks/ingest/results/`, their own SHA-256, and the commit. This must
   find nothing in them:

   ```sh
   grep -nE '127\.0\.0\.1:[0-9]|/Users/|/var/folders/|Bearer|token|password' *.json
   ```

6. **Clean up.** A run that passes ends its processes and removes its directory: the
   second command of step 1 prints nothing again, and the third what it did before. A failed one keeps `$TMPDIR/obs-st-<pid>`, which holds
   the trial's credentials: read it there, share none of it, then remove that one directory.
   End a process that is left only by its number, and only if its command line names this
   worktree or that directory. Remove the two copies.
