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
- **When:** first with the store, relay and reader up, before the first query through the
  reader. That is not before every read: by then the setup has read the store, to claim it,
  and has seeded the logs. Then after the last control, with the same up; and after the last
  step, with the store killed and the rest up. Processes and endpoints must be the same each
  time, except that the store's are gone. Loki's socket file stays behind, and is expected
  to.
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

### Start, end and cleanup

Each store is one attempt of one process of the harness. The whole trial still has 180 s, and
SIGTERM and SIGINT cancel it. Both now also work while `observe` has not said where it listens;
before, that wait blocked them. There is no other limit on that start.

- **Ownership.** [`children`](../../benchmarks/storage/src/children.rs) starts `observe`, the
  store and every `lsof`, and is the only place that does. Each has one owner until its parent
  has waited for it. No process is signalled by its number, and no group and no orphan is.
- **Cancellation** first refuses every further start, also by an inventory that is under way on
  another thread, and then ends what runs. It counts until the receipt is written. A signal
  that comes while it is written makes the exit status 2, which agrees with no receipt. Only in
  the instant between that and the exit is one lost.
- **SIGHUP is not handled.** Closing the terminal ends the harness without any cleanup, as
  SIGKILL does. There is no receipt then, so no other store starts, and processes may be left.
- **Limits of the cleanup:** 10 s for each process and 25 s for helper threads. Passing one is
  told on the terminal, if anybody reads it, and fails the attempt. It **does not end the
  waiting**: a process that cannot be killed keeps the harness running, and no other store
  starts.
- **Descendants** are not the harness's own children, and it has no proof of their end. For an
  attempt that passed, `gone` in the receipt means that **none was seen**: those of the
  inventories were gone in the last one, which showed no process but the harness and `observe`.
  A list of processes is a moment. One that the store starts between the last list and its end,
  or that left the harness's tree before the first, is not seen, and neither is another user's.
  After a failure nothing is said of descendants, whatever was seen before: `unverified`.
- **The receipt** (`loki.cleanup.json`, `clickhouse.cleanup.json`) is written last, and never
  over another: the outcome, and for each kind how many were started and reaped and how each
  ended. It has no process number, port, path or error text. A panic or a SIGKILL leaves none.

[`log-reads-gate.sh`](../../scripts/log-reads-gate.sh) runs the two attempts. In `attempts.txt`
it records each start before it launches it, the exact exit status, and whether the cleanup was
confirmed. ClickHouse starts only after one of these, with a receipt that was not there before:

| Exit | Receipt | Also |
| --- | --- | --- |
| 0 | `passed`, all reaped, descendants `gone` | The report is there |
| 1 | `failed`, and no process was started at all: `none_started` | There is no report |

Everything else stops the run, and ClickHouse is recorded as `NOT RUN`. That is **any failure
after a process was started**, also an ordinary one such as both of
[2027-01-02](#evidence), and a refused inventory; a cancellation; the deadline; a cleanup over
its limit; any other status such as 101 or 137, whatever the receipt says; and a receipt that is
missing, cut, or does not agree. The script exits 1 after any failure, also if ClickHouse then
passes, and ends no process itself. A signal to the script alone waits for the attempt to end.

### What a failure says

For the terminal only, and in no report. None of it changes what is refused or accepted,
any error, or any time limit. It was added after failed runs of issue #86 and has run over
invented replies and `lsof` output only, so it says nothing yet about the cause of any
failure.

- **A refused lookup:** its latest read (`Page`, the asked window; `Epoch`; or `Record`),
  monotonic times of the lookup and of that read, and how it ended (`pending` if the answer
  was late). Then of that read's latest exchange with the store: whether the request was
  sent, the HTTP status if one arrived, ClickHouse's exception code, and any failure on
  this side (connect, transport, body, body over the adapter's limit, the adapter's timer). Of a body that arrived: its length, and for a
  failed reply one word for a known phrase in its first 1,024 bytes. The phrases were not
  checked against the pinned binaries; `unrecognized` rules nothing out.
- **A refused `lsof` record:** only where a file of a known process and owner is refused as
  malformed: the owner's role, whether it is a descendant, process and descriptor numbers,
  type and protocol if on a fixed list, and of the name its form and its length up to
  1,024 bytes, with the id and unit of `[ctl NAME id N unit N]`. No text of a name is
  repeated. Output that fails to parse, a wrong process list and an unsettled socket have no
  such description; their messages are as before and can name addresses and paths. `systm`
  is still refused, and nothing here says what such a socket is or whose it is.

## Evidence

**Offline**, in CI, over the in-memory adapter (so no evidence about a store):

```sh
cargo test --locked -p observer-observe --lib log_read::
cargo test --locked -p observer-observe --test log_query
cargo test --locked -p storage-bench --lib log_reads::
cargo test --locked -p storage-bench --lib children::
cargo test --locked -p storage-bench --lib an_error_of_the_kill
cargo test --locked -p storage-bench --test log_reads_cancel --test log_reads_gate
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

**Start and cleanup** have tests with inert shells in the place of `observe`, the store and the
harness, each of which ends by itself. Checks were taken out one at a time, and a test failed
each time; this is not in CI. No real `observe` or store was started for this, so how long a
real store takes to end was not observed.

**Pinned stores, before there was an inventory**, once each, one after the other, on
2027-01-01 (Apple M4, 16 GiB, macOS 15.6), at commit
`f92916614d0f4b71ae463175e47c0e73efa361f1`:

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

**Pinned stores, with the inventory: both FAILED.** One attempt each, on 2027-01-02 UTC, on
the same Mac with the command under [Next run](#next-run), at the reviewed commit
`acae4647bcd3d15e53e71f80088ed66e5614c9b9` and a clean tree. The script exited 1. Neither
store gave a JSON report, and no set of three inventories was completed, so this is no
evidence of what either store listens on. The earlier reports and the table above are of the
earlier commit, and this changes nothing in them.

| Store | Fault | Where |
| --- | --- | --- |
| Loki | `StoreLimit` | The query of the tenant with 513 logs. The step expects `TooMany`, which the earlier run got |
| ClickHouse | `Malformed` | The first inventory: `lsof` gave a file type that the parser does not know, `systm` |

- **Loki:** the cause is not known. The first inventory comes before this step, and a failed
  one would have ended the run, so it is inferred to have passed. Nothing recorded shows it.
  The other two were not reached.
- **ClickHouse:** the fault does not say which process had the file, and there is no
  evidence of that or of what it was for. The inventory refuses what it does not know, as it
  should. No query went through the reader.

| SHA-256 | Of |
| --- | --- |
| `93a42457a30a682cecc9e6d1bd94b6abe81eb1d176b795791c6a2d811136f597` | Loki, as pinned |
| `dc713c366a0a25bd8681b4fba41ec4ab4bb5dadf1532e42523f972e326d10100` | ClickHouse, as pinned |
| `ae973e749132ef38d4a77e17a85711df6ffc6a6d5a01d4540d46fbff06e8a12d` | `storage-bench` |
| `dd0d85a998be28ab468876dd48d6fcd9fb371c34606b50c8564b38ef9387fa44` | `observe`, as in the earlier run |
| `c5da50ae5c1ee0aeb7fcacd5f520a64325d34990d6b17107b0a584f2a421dfab` | The run's `binaries.sha256`, which lists the four above and is not in this repository |

Cleanup was completed: no process was left, and the directories of this run and the copied
executables were removed. What was there before was not touched. The one attempt that was
authorized is used, and no retry remains. The proof that the listeners are the expected ones
is open, and so is [confinement](#what-this-does-not-show).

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
- **No inventory of a real store was completed.** The expected listeners of Loki and
  ClickHouse are what their configuration says, and not a finding.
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

**None is authorized.** These steps are how the run of 2027-01-02 was made, and are for
another only if it gets an authorization of its own. Both faults above need a reviewed answer
first: unchanged, the same run can fail the same way. The
[cleanup](#start-end-and-cleanup) makes no failure less likely, and if Loki fails, ClickHouse
is not run. Nothing is downloaded. If an executable, a tool or a cached crate is missing, the
result is NOT RUN.

1. **Before**, in a clean worktree at the reviewed commit. The first two must print nothing.
   If the second prints anything, stop, and end none of it. Save what the third lists: those
   directories are from earlier runs and stay, whatever happens:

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

4. **Check.** Exit 0 and "the stores agree". `attempts.txt` must say `cleanup confirmed` for
   both. If it says `NOT CONFIRMED`, or a start has no exit after it, processes may be left: go
   to step 6, and start nothing. In both reports `listening` must have
   `started` equal to `finished`, `stopped` equal to them without `store`, all five
   sentinels, and the endpoints of the table above. For ClickHouse, `trial` must show one
   TCP listener in all three: its relay.
5. **Hand over** `loki.json`, `clickhouse.json`, `attempts.txt`, both `*.cleanup.json` and
   `binaries.sha256`, or what there is of them, from the directory of
   the run under `benchmarks/ingest/results/`, their own SHA-256, and the commit. This must
   find nothing in them:

   ```sh
   grep -nE '127\.0\.0\.1:[0-9]|/Users/|/var/folders/|Bearer|token|password' *.json
   ```

6. **Clean up** only what this run made. One that passes ends its processes and removes its
   directory: the second command of step 1 prints nothing again, and the third what it did
   before.
   - A failed one names the directory that it keeps, which holds the trial's credentials:
     read it there, and share none of it. Remove it only if the error names it, it is not in
     the list saved in step 1, and it is this user's and was made during the run.
   - A directory in that list is never removed, **also if the error names it**. Names come
     from process numbers, which are used again. The trial refuses a directory that exists,
     and the error then names one that is not its own.
   - End a process that is left only by its number, and only if its command line names this
     worktree or the directory of this run.
   - Remove the two copies, and nothing in `FROM`.
