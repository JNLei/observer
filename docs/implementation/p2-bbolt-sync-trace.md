# P2 exploratory trial: bbolt sync-before-acknowledgement trace

Date: 2026-12-31. **Exploratory only.** One transaction, one traced build, one
guest. It selects no engine or language, changes no gate, ADR or roadmap item,
and closes neither TEST-011 nor G2.
[ADR-020](../adr/ADR-020-storage-candidate-gate.md) and
[ADR-025](../adr/ADR-025-g2-engine-decision.md) stay PROPOSED.

References: REQ-026, REQ-029, REQ-041 (context only). Partial input to item 1 of
the process-crash bar in the [bbolt trial](p2-bbolt-trial.md).

## Result

**The one live trace shows both syncs succeeding before the acknowledgement. The
first checker verdict on it was REJECT, and the PASS is an offline re-analysis
with a corrected checker.** A reviewer should decide whether to accept that.

| Run of the checker | Verdict |
| --- | --- |
| Checker at `4ca58cf`, in the guest, right after the trace | REJECT: `the first database call is not its open` |
| Checker at `2430412`, on the host, same trace and receipt bytes | PASS; 10 of 10 damaged copies rejected |

The rejection was a checker defect. It counted `execve` as a database call,
because the `-db` argument names the file, and the synthetic fixture passed no
arguments. The fix excludes `execve` from that one list; the process check still
requires exactly one, first and successful. No ordering rule changed. No second
trace was taken.

Order in the trace, all on one thread (line numbers in the raw trace):

| Step | Lines |
| --- | --- |
| Target `POST /write` read from accepted socket, fd 8 | 822, 824 |
| `mid-transaction`, `before-commit` markers | 830–839 |
| Four 4,096-byte data `pwrite64`s to database fd 4, offsets 180224 to 200704; one holds the batch ID | 842–853 |
| `fdatasync` returns 0 | 856, 860 |
| Meta page `pwrite64`, 4,096 bytes at offset 0, transaction 6 | 862 |
| `fdatasync` returns 0 | 865, 868 |
| `on-commit` (`tx.OnCommit`), then `after-commit` (`Update` returned nil) | 871–874 |
| First response write on that socket: 200, `{"replayed":false}` | 876, 878 |

The database kept one descriptor, one inode and 262,144 bytes across the write.
`/ready` reported `no_sync`, `no_grow_sync` and `no_freelist_sync` false and
4,096-byte pages. All five threads have an exit line.

Hashes, environment, the traced command and the mutant results are in the
[sanitized receipt](p2-bbolt/sync-trace-receipt.json). The raw trace, receipt,
database, mutants and both reports are kept outside git by the operator.

## What ran

- Build: on a macOS arm64 host, the existing Go 1.27.4, offline, after
  `go mod verify`, cross-compiled to linux/arm64 with `-tags acktrace`. The guest
  has no Go toolchain. Only the binary, the driver, the checker and its test were
  copied in, and their SHA-256 values matched there.
- Guest: an existing Lima 2.3.2 VZ machine, plain mode, no host mounts; Debian 13
  arm64, kernel 6.12.122, ext4, strace 6.13 as an ordinary user (`ptrace_scope`
  0, unchanged). Stopped afterwards.
- One untraced rehearsal, then one trace. The warm-up is fixed in
  [the driver](../../benchmarks/storage/bbolt/acktrace/drive.py): four writes,
  the first of 150 KiB, so that the target write needs no file growth.
- Before the trace: the nine checker tests on synthetic traces on host and guest,
  and the Go tests with no tag, `failpoints`, `acktrace` and both, on the host.

The `acktrace` tag adds one `write(2)` per marker. Without it, `traceCommit` is
empty and `failpoint` behaves as before.

## Limits

- It shows the system calls one build made, in order, and their results. It is
  **not evidence that data reached stable media**: the disk is virtual, and
  nothing about host, kernel or power loss was tested.
- No crash, kill or failed-sync injection. The damaged copies test the checker,
  not the store.
- Linux `fdatasync` only. macOS `F_FULLFSYNC`, where the recorded trial ran, was
  not traced.
- One sequential write with no growth. File growth, replayed batches, concurrent
  requests and larger transactions were not examined.
- The traced binary is a tagged cross-compiled build, not the one whose results
  the trial records.
- Order is the order of lines in strace's output, which is sound for events that
  one causes the next, as here.

## Run it

Checker tests, anywhere with Python 3.9 or later:

```sh
python3 -m unittest discover -s benchmarks/storage/bbolt/acktrace
```

A trace needs Linux, strace and an ext4 directory under `$HOME`. Build the
binary, put it with `drive.py` and `check.py` in one directory on that machine,
and run the rest there. `drive.py` allows one traced attempt per parent
directory.

```sh
(cd benchmarks/storage/bbolt &&
  GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -mod=readonly -trimpath \
    -tags acktrace -o <dir>/bbolt-trial-acktrace .)

mkdir ~/acktrace
python3 drive.py rehearsal ./bbolt-trial-acktrace ~/acktrace/rehearsal
python3 drive.py trace     ./bbolt-trial-acktrace ~/acktrace/live
python3 check.py ~/acktrace/live/trace.strace ~/acktrace/live/receipt.json \
  --mutants ~/acktrace/live/mutants
```

Neither the tagged build nor these tests are part of CI.
