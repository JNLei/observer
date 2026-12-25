"""P1 S7d scenario evidence: loaders, capture and the runner contract.

Standard library only; nothing here starts a process. The contract sits in
front of `oracle.judge`, whose rules it does not change: it can add `invalid`
reasons (or, before anything runs, call a plan `unsupported`), and it can never
turn a result into a pass.

`check(plan, facts)` takes what one trial left behind:

- `oracle`: the evidence handed to the oracle.
- `processes`: `name, pid, exit, planned_exit, closed, log_sha256, log_bytes`.
- `sinks`: one `log, counts, hello` per sink process.
- `sink_registry`: `tables, id` read from the captured sink.
- `logs`: per signal, `attempt_mode, registry_id` from the captured ingest log.
- `observers`: one `exit, log, events` per Observer segment. `events` is None
  for the shipped binary, which writes none.
- `status`: `errors, drained, drain_ns` of the status poller.
- `reconcile`: the `seed, run, arm` asked for, and `output_existed`.
- `marks`: `{name: {(tenant, signal): status row plus `acked`}}`, read at named
  points of a fault. `acked` counts the batches acknowledged by then.

A plan's own fault expectations, all empty in a plain plan: `refusals` (the one
non-200 intake status of each named pair), `stalled` and `progressed` (pairs at
mark `fault` with nothing indexed, and with everything indexed), `duplicates`
(records delivered more than once). With `refusals`, a stalled pair must also
still be behind its backlog at mark `live`.

Limit: a lost reply is matched per arrival on the sink side only. The library
reports ambiguity per consumer, so the consumer side is matched per signal.
"""

from collections import Counter, defaultdict
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import tempfile
import time

from oracle import CLASSES

LIMITS = {
    "records": 2000,
    "database_bytes": 64 << 20,
    "log_bytes": 8 << 20,
    "events_bytes": 16 << 20,
    "trial_bytes": 256 << 20,
    "free_bytes": 1 << 30,
    "trial_s": 120,
    "stop_s": 15,
    "max_handle_ms": 20_000,
    "merged_samples": 512,
    "sampler_gap_ns": 250_000_000,
}

INVALID = (
    "accounting_mismatch", "attempt_unsampled", "bad_plan", "capture_changed",
    "capture_custody", "capture_incomplete", "capture_source",
    "consumer_exited_early", "deadline", "drain_unconfirmed", "driver_unclean",
    "duplicate_mismatch", "evidence_unreadable", "lost_reply_arrival",
    "lost_reply_signal", "not_quiescent", "outage_not_observed", "reconcile_stale", "registry_mismatch", "resource_cap",
    "sample_signal", "sampler_error", "sampler_gap", "secret_leak", "selfcheck",
    "sink_refused_unrecorded", "status_sample_error", "stop_stats_missing",
)

# Every key is required and there are no defaults.
PLAN_KEYS = (
    "name", "profile", "accounting", "signals", "tenants", "classes",
    "route_hits", "lost_replies", "max_copies", "drained", "hold_ns",
    "sink_starts", "observer_segments", "failpoint", "sentinel", "claims",
    "selfchecks", "script", "routes", "intake", "refusals", "stalled",
    "progressed", "duplicates",
)
PROFILES = ("shipped", "bench", "fault")
SCRIPTS = ("plain", "isolation", "outage")
SIGNALS = ("logs", "traces")
CAPABILITIES = ("attempt_sampler", "consumer_stats")
SELFCHECKS = (
    "drop_delivery", "misreport_tenant", "swap_tenants", "leak_attempt",
    "release_early",
)

# `ConsumerStats`, every counter. Any other set is not this library's.
STAT_KEYS = (
    "dispatched", "retired", "partial", "permanent", "retryable", "ambiguous",
    "held_skipped", "revoked_held", "quarantined", "corrupt",
    "authority_errors", "log_errors", "faulted", "settle_retries",
    "mark_retries", "orphan_peak", "outstanding_peak", "tenant_orphan_peak",
    "in_flight_peak", "overflow_peak",
)
# The library calls traces `spans` in stderr, status and the file name.
SIGNAL_OF = {"logs": "logs", "spans": "traces"}


class Invalid(Exception):
    """The evidence cannot support a verdict."""

    def __init__(self, reason, detail=""):
        assert reason in INVALID, reason
        super().__init__("%s: %s" % (reason, detail))
        self.reason = reason
        self.detail = detail


# -- plan ---------------------------------------------------------------------

def _count(value, least=0):
    return type(value) is int and value >= least


def _names(value, allowed=None):
    return (isinstance(value, (list, tuple)) and len(value) > 0
            and len(set(value)) == len(value)
            and all(isinstance(v, str) and (allowed is None or v in allowed)
                    for v in value))


def release_claim(plan):
    """Whether any claim rests on the attempt sampler."""
    return any("attempt_sampler" in needs for needs in plan["claims"].values())


def required_selfchecks(plan):
    """The controls a plan must name: each one of these that applies to it."""
    names = ["drop_delivery"]
    if len(plan["tenants"]) > 1:
        names.append("swap_tenants")
    # The shipped binary has no samples to edit: its release claims are
    # `unsupported`.
    if plan["profile"] != "shipped" and release_claim(plan):
        names.append("release_early")
    return names


def check_plan(plan):
    """What is wrong with a plan, as text. Empty when it can be judged."""
    keys = set(plan)
    problems = ["missing key %s" % k for k in PLAN_KEYS if k not in keys]
    problems += ["unknown key %s" % k for k in sorted(keys - set(PLAN_KEYS))]
    if problems:
        return problems

    def counts(value):
        return isinstance(value, dict) and all(map(_count, value.values()))

    def pairs(value):
        return isinstance(value, (list, tuple)) and all(
            isinstance(p, tuple) and len(p) == 2 and p[1] in SIGNALS
            for p in value)

    def claims(value):
        return isinstance(value, dict) and len(value) > 0 and all(
            isinstance(needs, (set, frozenset)) and needs <= set(CAPABILITIES)
            for needs in value.values())

    def segments(value):
        return (isinstance(value, (list, tuple)) and len(value) > 0
                and all(s in ("clean", "sigkill") for s in value)
                and value[-1] == "clean")

    def shaped(value, fields):
        return value is None or (isinstance(value, dict) and set(value) == fields)

    valid = {
        "name": lambda v: isinstance(v, str)
        and re.fullmatch(r"[a-z0-9-]+", v) is not None,
        "profile": lambda v: v in PROFILES,
        "accounting": lambda v: v in ("legacy", "probe"),
        "signals": lambda v: _names(v, SIGNALS),
        "tenants": _names,
        "classes": lambda v: counts(v) and set(v) <= set(CLASSES),
        "route_hits": lambda v: isinstance(v, dict)
        and all(n is None or _count(n) for n in v.values()),
        "script": lambda v: v in SCRIPTS,
        "routes": lambda v: isinstance(v, dict)
        and all(isinstance(spec, str) for spec in v.values()),
        "intake": counts,
        "refusals": lambda v: isinstance(v, dict) and pairs(tuple(v))
        and all(s in (429, 503) for s in v.values()),
        "stalled": pairs,
        "progressed": pairs,
        "duplicates": _count,
        "lost_replies": lambda v: v is None or _count(v),
        "max_copies": lambda v: _count(v, 1),
        "drained": lambda v: type(v) is bool,
        "hold_ns": _count,
        "sink_starts": lambda v: _count(v, 1),
        "observer_segments": segments,
        "failpoint": lambda v: shaped(v, {"signal", "name", "trigger", "marker"}),
        "sentinel": lambda v: shaped(v, {"tenant", "signal", "first_seq"}),
        "claims": claims,
        "selfchecks": lambda v: _names(v, SELFCHECKS),
    }
    problems = ["bad value of %s" % k for k in PLAN_KEYS if not valid[k](plan[k])]
    if problems:
        return problems
    if plan["profile"] == "shipped" and plan["accounting"] != "legacy":
        problems.append("the shipped binary only does legacy accounting")
    if plan["profile"] == "shipped" and plan["intake"]:
        problems.append("the shipped binary has no intake settings")
    if "attempt_sampler" not in plan["claims"].get("slots_released",
                                                   {"attempt_sampler"}):
        problems.append("slots_released needs the attempt sampler")
    problems += ["selfchecks lacks %s" % name for name in required_selfchecks(plan)
                 if name not in plan["selfchecks"]]
    return problems


def refusals(plan):
    """Why no run of a valid plan could be judged. Decided before any process."""
    lost = plan["lost_replies"] is not None
    killed = "sigkill" in plan["observer_segments"]
    reasons = []
    if lost and killed:
        reasons.append("consumer_stats_lost_to_sigkill")
    if lost and plan["sink_starts"] > 1:
        # Refused connections count as `ambiguous` too.
        reasons.append("lost_reply_with_sink_restart")
    if reasons:
        return reasons
    if (killed or plan["sink_starts"] > 1 or plan["profile"] == "fault"
            or plan["failpoint"] is not None or plan["sentinel"] is not None):
        return ["not_implemented_in_runner"]
    return []


# -- bounded loading ----------------------------------------------------------

def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_bounded(path, cap):
    try:
        with open(path, "rb") as f:
            data = f.read(cap + 1)
    except OSError as e:
        raise Invalid("evidence_unreadable", "%s: %s" % (Path(path).name, e.strerror))
    if len(data) > cap:
        raise Invalid("resource_cap", "%s is over %s bytes" % (Path(path).name, cap))
    return data


def read_text(path, cap=LIMITS["log_bytes"]):
    return read_bounded(path, cap).decode("utf-8", errors="replace")


def jsonl(path, cap=LIMITS["events_bytes"]):
    """Every line of a file whose writer exited cleanly: a torn one is invalid."""
    data = read_bounded(path, cap)
    name = Path(path).name
    if data and not data.endswith(b"\n"):
        raise Invalid("evidence_unreadable", "%s ends in a torn line" % name)
    rows = []
    for line in data.split(b"\n")[:-1]:
        try:
            row = json.loads(line.decode())
        except (UnicodeDecodeError, ValueError):
            row = None
        if not isinstance(row, dict):
            raise Invalid("evidence_unreadable", "%s has a bad line" % name)
        rows.append(row)
    return rows


def load_ledger(paths):
    lines = []
    for path in paths:
        rows = jsonl(path)
        sides = defaultdict(Counter)
        for row in rows:
            key = tuple(row.get(k) for k in
                        ("run", "tenant", "signal", "first_seq", "last_seq", "copy"))
            sides[row.get("kind")][key] += 1
        if set(sides) - {"intent", "result"} or sides["intent"] != sides["result"]:
            raise Invalid("evidence_unreadable", "%s is unpaired" % Path(path).name)
        lines += rows
    return lines


def parse_shipped_stats(text):
    """Signal to stats, from the shipped binary's stop lines. A signal with no
    line, a second one or another set of counters is left out."""
    found = defaultdict(list)
    for line in text.splitlines():
        match = re.fullmatch(r"observe consumer (logs|spans): ConsumerStats \{ (.*) \}",
                             line)
        if match:
            fields = [re.fullmatch(r"(\w+): (\d+)", f) for f in match[2].split(", ")]
            stats = None
            if all(fields):
                names = [f[1] for f in fields]
                if sorted(names) == sorted(STAT_KEYS):
                    stats = {f[1]: int(f[2]) for f in fields}
            found[SIGNAL_OF[match[1]]].append(stats)
    return {signal: all_[0] for signal, all_ in found.items()
            if len(all_) == 1 and all_[0] is not None}


def _events(events, name):
    return [e for e in events or () if e.get("event") == name]


def driver_stats(events):
    """Signal to stats, from the driver's `consumer_exit` events."""
    found = defaultdict(list)
    for event in _events(events, "consumer_exit"):
        stats = event.get("stats")
        whole = (event.get("panicked") is False and isinstance(stats, dict)
                 and set(stats) == set(STAT_KEYS) and all(map(_count, stats.values())))
        found[event.get("signal")].append(stats if whole else None)
    return {signal: all_[0] for signal, all_ in found.items()
            if len(all_) == 1 and all_[0] is not None}


def segment_stats(plan, observer):
    if plan["profile"] == "shipped":
        return parse_shipped_stats(observer["log"])
    return driver_stats(observer["events"])


def consumer_evidence(plan, observers):
    """The oracle's `consumer`, or None: never zero and never a partial sum."""
    total = 0
    for observer in observers:
        stats = segment_stats(plan, observer)
        if any(signal not in stats for signal in plan["signals"]):
            return None
        total += sum(stats[signal]["ambiguous"] for signal in plan["signals"])
    return {"ambiguous": total} if observers else None


def merge_samples(samples):
    """For each run of one pair's samples with equal positions, completeness,
    fault flag and reported tenant, keep the first and the last."""
    runs, kept = {}, []
    for sample in sorted(samples, key=lambda s: s["start_ns"]):
        pair = (sample["tenant"], sample["signal"])
        key = tuple(sample[k] for k in ("reported_tenant", "committed", "indexed",
                                        "completeness", "faulted"))
        run = runs.get(pair)
        if run and run[0] == key:
            run[2] = sample
        else:
            if run:
                kept += run[1:] if run[2] is not run[1] else run[1:2]
            runs[pair] = [key, sample, sample]
    for run in runs.values():
        kept += run[1:] if run[2] is not run[1] else run[1:2]
    if len(kept) > LIMITS["merged_samples"]:
        raise Invalid("resource_cap", "%s merged status samples" % len(kept))
    return sorted(kept, key=lambda s: s["start_ns"])


def sum_routes(replies):
    """One `routes` view over every `route del`, `route clear` and final
    `routes` reply. An ID that returns with another spec is refused."""
    specs, requests, overflow = {}, Counter(), 0
    for reply in replies:
        for route in reply["routes"]:
            if specs.setdefault(route["id"], route.get("spec")) != route.get("spec"):
                raise Invalid("evidence_unreadable", "route %s changed" % route["id"])
            requests[route["id"]] += route["requests"]
        overflow = max(overflow, reply.get("overflow", 0))
    return {"overflow": overflow,
            "routes": [{"id": i, "requests": n} for i, n in sorted(requests.items())]}


# -- capture ------------------------------------------------------------------

def _sha_fd(fd):
    os.lseek(fd, 0, os.SEEK_SET)
    digest = hashlib.sha256()
    for chunk in iter(lambda: os.read(fd, 1 << 20), b""):
        digest.update(chunk)
    return digest.hexdigest()


def _copy_bytes(fd, out):
    os.lseek(fd, 0, os.SEEK_SET)
    for chunk in iter(lambda: os.read(fd, 1 << 20), b""):
        view = memoryview(chunk)
        while view:
            view = view[os.write(out, view):]


def _copy_exact(source, dest, cap):
    """Copy one regular, single-link file and show it did not change."""
    name = Path(source).name
    try:
        fd = os.open(str(source), os.O_RDONLY | os.O_NOFOLLOW)
    except OSError as e:
        raise Invalid("capture_source", "%s: %s" % (name, e.strerror))
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise Invalid("capture_source", "%s is not a single-link file" % name)
        if info.st_size > cap:
            raise Invalid("resource_cap", "%s is over the database cap" % name)
        before = _sha_fd(fd)
        target = Path(dest) / name
        out = os.open(str(target), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            _copy_bytes(fd, out)
        finally:
            os.close(out)
        after, now = _sha_fd(fd), os.lstat(str(source))
        if (not before == after == sha256_file(target)
                or (now.st_ino, now.st_size) != (info.st_ino, info.st_size)):
            raise Invalid("capture_changed", "%s changed while copied" % name)
        return {"name": name, "size": info.st_size, "sha256": before,
                "inode": info.st_ino}
    finally:
        os.close(fd)


@contextlib.contextmanager
def _custody(locks):
    """Hold every lock the stopped process held, or refuse the capture."""
    held = []
    try:
        for lock in locks:
            try:
                fd = os.open(str(lock), os.O_RDWR | os.O_NOFOLLOW)
                held.append(fd)
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as e:
                raise Invalid("capture_custody",
                              "%s: %s" % (Path(lock).name, e.strerror))
        yield
    finally:
        for fd in held:
            os.close(fd)


def capture(process, databases, locks, dest):
    """Copy a reaped process's databases, with their exact WALs, into the new
    directory `dest`. Returns the manifest's path and hash. No SQLite connection
    touches the sources."""
    if process.get("exit") is None or process["exit"] != process["planned_exit"]:
        raise Invalid("capture_custody", "%s did not stop as planned" % process["name"])
    with _custody(locks):
        Path(dest).mkdir(mode=0o700, parents=True)
        entries = []
        for database in map(str, databases):
            name = Path(database).name
            if os.path.lexists(database + "-journal"):
                raise Invalid("capture_source", "%s has a journal" % name)
            files = [_copy_exact(database, dest, LIMITS["database_bytes"])]
            wal = os.path.lexists(database + "-wal")
            if wal:
                files.append(_copy_exact(database + "-wal", dest,
                                         LIMITS["database_bytes"] - files[0]["size"]))
            entries.append({"database": name, "files": files, "wal_absent": not wal,
                            "shm_present": os.path.lexists(database + "-shm")})
        manifest = {"process": {k: process[k] for k in
                                ("name", "pid", "exit", "planned_exit")},
                    "signalled_ns": process.get("signalled_ns"),
                    "stopped_ns": process.get("stopped_ns"),
                    "captured_ns": time.time_ns(),
                    "locks": [Path(lock).name for lock in locks],
                    "databases": entries}
        path = Path(dest) / "manifest.json"
        data = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
        out = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(out, "wb") as f:
            f.write(data)
    return path, hashlib.sha256(data).hexdigest()


@contextlib.contextmanager
def clone(manifest_path, manifest_sha, database, scratch):
    """A writable throwaway copy of one captured database, without `-shm` so
    SQLite rebuilds it. The captured copy is never opened."""
    data = read_bounded(manifest_path, 1 << 20)
    if hashlib.sha256(data).hexdigest() != manifest_sha:
        raise Invalid("capture_changed", "the manifest changed")
    entries = [e for e in json.loads(data)["databases"] if e["database"] == database]
    if len(entries) != 1:
        raise Invalid("capture_incomplete", "%s was not captured" % database)
    Path(scratch).mkdir(mode=0o700, parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="clone-", dir=str(scratch)))
    try:
        for entry in entries[0]["files"]:
            source = Path(manifest_path).parent / entry["name"]
            target = work / entry["name"]
            try:
                shutil.copyfile(str(source), str(target))
            except OSError as e:
                raise Invalid("capture_changed", "%s: %s" % (entry["name"], e.strerror))
            if sha256_file(target) != entry["sha256"]:
                raise Invalid("capture_changed", "%s changed" % entry["name"])
        yield work / database
    finally:
        shutil.rmtree(str(work), ignore_errors=True)


def inspect(manifest_path, manifest_sha, database, journal_mode, query, scratch):
    """`query(connection)` on a checked clone of one captured database."""
    with clone(manifest_path, manifest_sha, database, scratch) as path:
        try:
            with contextlib.closing(sqlite3.connect(str(path))) as conn:
                mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
                check = conn.execute("PRAGMA integrity_check").fetchall()
                if mode != journal_mode or check != [("ok",)]:
                    raise Invalid("evidence_unreadable",
                                  "%s: journal %s, integrity %s"
                                  % (database, mode, check[:1]))
                return query(conn)
        except sqlite3.Error as e:
            raise Invalid("evidence_unreadable", "%s: %s" % (database, e))


def _rows(conn, table, columns, order):
    sql = "SELECT %s FROM %s ORDER BY %s" % (", ".join(columns), table, order)
    return [dict(zip(columns, row)) for row in conn.execute(sql)]


def sink_tables(conn):
    """The captured sink's rows and its registry identity."""
    present = {r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table'")}
    tables = {"attempt_registry", "attempts"} <= present
    identity = None
    if tables:
        row = conn.execute(
            "SELECT registry_id FROM attempt_registry WHERE one = 1").fetchone()
        identity = row[0] if row else None
    return {
        "registry": {"tables": tables, "id": identity},
        "arrivals": _rows(conn, "arrivals", (
            "id", "attempt", "tenant", "signal", "batch", "first_seq", "last_seq",
            "records", "route", "mode", "received_ns"), "id"),
        "deliveries": _rows(conn, "deliveries", (
            "tenant", "signal", "seq", "record_id", "received_ns",
            "committed_ns", "replied_ns"), "id"),
        "rejections": _rows(conn, "rejections", ("tenant", "signal", "seq"), "rowid"),
        "attempts": _rows(conn, "attempts", (
            "id", "state", "started_ns", "terminal_ns", "http_status",
            "rejected"), "rowid") if tables else [],
    }


def tenant_ids(conn):
    """Tenant name to numeric ID, from the authority database. Status cannot be
    the source: it is what the IDs are checked against."""
    return {name: ident for ident, name in
            conn.execute("SELECT id, name FROM tenants")}


def log_tables(conn, signal, ids):
    """One signal's retained rows as the oracle reads them, and its meta."""
    names = {ident: name for name, ident in ids.items()}
    meta = dict(conn.execute("SELECT key, value FROM meta"))
    rows = _rows(conn, "batches", (
        "tenant", "tenant_seq", "batch_id", "n", "outcome", "outcome_ns",
        "auth_hold", "auth_hold_ns", "delivery_flags", "rejected_count"), "pos")
    for row in rows:
        if row["tenant"] not in names:
            raise Invalid("evidence_unreadable", "a row of no known tenant")
        row["tenant"] = names[row["tenant"]]
        row["signal"] = signal
        row["batch"] = bytes(row.pop("batch_id")).hex()
    return {"rows": rows, "attempt_mode": meta.get("attempt_mode"),
            "registry_id": meta.get("registry_id")}


# -- contract -----------------------------------------------------------------

def _processes(plan, facts, bad):
    for process in facts["processes"]:
        if (type(process.get("pid")) is not int or process.get("closed") is not True
                or process.get("exit") != process.get("planned_exit")
                or not process.get("log_sha256")):
            bad["capture_incomplete"].append("process %s" % process.get("name"))
        if process.get("log_bytes", 0) > LIMITS["log_bytes"]:
            bad["resource_cap"].append("log of %s" % process.get("name"))
    ready = sum(line.startswith("SINK_READY ") for sink in facts["sinks"]
                for line in sink["log"].splitlines())
    if not len(facts["sinks"]) == ready == plan["sink_starts"]:
        bad["capture_incomplete"].append("%s sinks, %s ready lines" %
                                         (len(facts["sinks"]), ready))
    if len(facts["observers"]) != len(plan["observer_segments"]):
        bad["capture_incomplete"].append("Observer segments")
    for sink in facts["sinks"]:
        counts = sink.get("counts") or {}
        if (counts.get("run_violations"), counts.get("auth_violations")) != (0, 0):
            bad["sink_refused_unrecorded"].append("sink counts %s" % counts)


def _accounting(plan, facts, bad):
    want = "probe" if plan["accounting"] == "probe" else None
    for signal in plan["signals"]:
        if facts["logs"].get(signal, {}).get("attempt_mode") != want:
            bad["accounting_mismatch"].append("%s log mode" % signal)
    if plan["profile"] == "shipped":
        return
    for observer in facts["observers"]:
        starts = _events(observer["events"], "start")
        consumers = {}
        if len(starts) == 1:
            consumers = starts[0].get("config", {}).get("consumers", {})
        if (set(consumers) != set(plan["signals"]) or any(
                c.get("attempt_accounting") != plan["accounting"]
                for c in consumers.values())):
            bad["accounting_mismatch"].append("driver consumers")


def _registry(plan, facts, bad):
    registry = facts["sink_registry"]
    identity = registry.get("id")
    if not registry.get("tables") or not identity:
        bad["registry_mismatch"].append("the sink has no registry")
    hellos = [sink.get("hello") for sink in facts["sinks"]]
    if not hellos or any(h != identity for h in hellos):
        bad["registry_mismatch"].append("hello gave another ID")
    if plan["accounting"] == "probe":
        for signal in plan["signals"]:
            if facts["logs"].get(signal, {}).get("registry_id") != identity:
                bad["registry_mismatch"].append("%s log is bound elsewhere" % signal)
    if any("sink registry id mismatch" in o["log"] for o in facts["observers"]):
        bad["registry_mismatch"].append("the consumer saw another registry")


def _reconcile(facts, bad):
    evidence, asked = facts["oracle"], facts["reconcile"]
    verdict, ledger = evidence["reconcile"], evidence["ledger"]
    if asked["output_existed"]:
        bad["reconcile_stale"].append("the verdict path existed")
    for key in ("seed", "run", "arm"):
        if verdict.get(key) != asked[key]:
            bad["reconcile_stale"].append("verdict %s" % key)
    if any(line.get("run") != asked["run"] for line in ledger):
        bad["reconcile_stale"].append("a ledger line of another run")
    loaded = {
        "delivered_count": len(evidence["deliveries"]),
        "intent_record_count": sum(
            line["last_seq"] - line["first_seq"] + 1
            for line in ledger if line.get("kind") == "intent"),
        "sink_rejection_count": len({(r["tenant"], r["signal"], r["seq"])
                                     for r in evidence["rejections"]}),
    }
    for key, rows in loaded.items():
        if verdict.get(key) != rows:
            bad["reconcile_stale"].append("%s is %s, rows %s"
                                          % (key, verdict.get(key), rows))


def _lost_replies(plan, facts, bad):
    evidence = facts["oracle"]
    attempts = {a["id"]: a for a in evidence["attempts"]}
    owned = defaultdict(list)
    for row in evidence["deliveries"]:
        batch = str(row["record_id"] or "").partition("-")[0]
        owned[batch, row["received_ns"]].append(row)
    seen, faulted = set(), Counter()
    for arrival in evidence["arrivals"]:
        key = (arrival["batch"], arrival["received_ns"])
        where = "arrival %s" % arrival["id"]
        if key in seen:
            bad["lost_reply_arrival"].append("%s shares its batch and time" % where)
        seen.add(key)
        got = owned.get(key, [])
        unreplied = sum(d["replied_ns"] is None for d in got)
        attempt = attempts.get(arrival["attempt"]) or {}
        if arrival["mode"] == "commit_then_drop_reply":
            faulted[arrival["signal"]] += 1
            if not (attempt.get("state") == "committed"
                    and unreplied == len(got)
                    == arrival["records"] - attempt["rejected"]):
                bad["lost_reply_arrival"].append("%s did not lose its reply" % where)
        elif arrival["mode"] == "hang":
            faulted[arrival["signal"]] += 1
            if attempt.get("state") != "aborted" or got:
                bad["lost_reply_arrival"].append("%s was not aborted empty" % where)
        elif unreplied:
            bad["lost_reply_arrival"].append("%s has an unmarked reply" % where)
    if any(d["replied_ns"] is None for key, rows in owned.items()
           if key not in seen for d in rows):
        bad["lost_reply_arrival"].append("an unmarked reply of no arrival")
    stats = [segment_stats(plan, o) for o in facts["observers"]]
    for signal in plan["signals"]:
        if stats and all(signal in s for s in stats):
            ambiguous = sum(s[signal]["ambiguous"] for s in stats)
            if ambiguous != faulted[signal]:
                bad["lost_reply_signal"].append(
                    "%s: %s faulted arrivals, %s ambiguous"
                    % (signal, faulted[signal], ambiguous))


def _observers(plan, facts, bad):
    for observer in facts["observers"]:
        stats = segment_stats(plan, observer)
        if any(signal not in stats for signal in plan["signals"]):
            bad["stop_stats_missing"].append("stats of a signal")
        if any(s["faulted"] for s in stats.values()):
            bad["consumer_exited_early"].append("a consumer faulted")
        if observer["exit"] != 0:
            bad["driver_unclean"].append("exit %s" % observer["exit"])
        if plan["profile"] == "shipped":
            continue
        events = observer["events"]
        stops = _events(events, "stop")
        if (len(stops) != 1 or stops[0].get("clean") is not True
                or _events(events, "shutdown_deadline")
                or _events(events, "intake_exit")):
            bad["driver_unclean"].append("no clean stop")
        exits = _events(events, "consumer_exit")
        if sorted(str(e.get("signal")) for e in exits) != sorted(plan["signals"]):
            bad["stop_stats_missing"].append("consumer exits")
        if any(e.get("early") is not False for e in exits):
            bad["consumer_exited_early"].append("an unasked exit")
        # Neither a clean stop nor a small gap excuses a failed read.
        if (_events(events, "sampler_error")
                or any(s.get("sample_errors") != 0 for s in stops)):
            bad["sampler_error"].append("the attempt sampler failed")


def sampled_attempts(observers, bad):
    """Attempt ID to the one signal it was sampled under."""
    seen = {}
    for observer in observers:
        for event in _events(observer["events"], "attempts"):
            by_signal, ids = event.get("by_signal"), event.get("attempts")
            if (not isinstance(by_signal, dict) or set(by_signal) != set(SIGNALS)
                    or sorted(by_signal["logs"] + by_signal["traces"]) != sorted(ids)
                    or len(set(ids)) != len(ids)):
                bad["sample_signal"].append("a sample without both signals")
                continue
            for signal in SIGNALS:
                for ident in by_signal[signal]:
                    if seen.setdefault(ident, signal) != signal:
                        bad["sample_signal"].append("%s changed signal" % ident)
    return seen


def _sampling(plan, facts, bad):
    if plan["profile"] == "shipped":
        return
    evidence = facts["oracle"]
    seen = sampled_attempts(facts["observers"], bad)
    arrived = {a["attempt"]: a["signal"] for a in evidence["arrivals"]}
    # A probe's fence of an ID the sink never received.
    fenced = {a["id"] for a in evidence["attempts"]
              if a["state"] == "refused" and a["http_status"] is None}
    for ident, signal in seen.items():
        if (arrived[ident] != signal) if ident in arrived else (ident not in fenced):
            bad["sample_signal"].append("%s has no arrival of %s" % (ident, signal))
    if not release_claim(plan):
        return
    # With no attempt of a signal ever sampled, no release of it was checked. A
    # fence does not count: the sink never received it.
    for signal in plan["signals"]:
        if not any(seen[i] == signal for i in seen if i in arrived):
            bad["attempt_unsampled"].append("no %s attempt was sampled" % signal)
    for arrival in evidence["arrivals"]:
        if (arrival["mode"] in ("hang", "commit_then_drop_reply")
                and seen.get(arrival["attempt"]) != arrival["signal"]):
            bad["attempt_unsampled"].append("arrival %s" % arrival["id"])
    for observer in facts["observers"]:
        for stop in _events(observer["events"], "stop"):
            gap = stop.get("sample_max_gap_ns")
            if type(gap) is not int or gap > LIMITS["sampler_gap_ns"]:
                bad["sampler_gap"].append("gap %s ns" % gap)


def _faults(plan, facts, bad):
    """That the planned fault happened and left the rest running."""
    ledger = facts["oracle"]["ledger"]
    refused = defaultdict(set)
    for line in ledger:
        if line.get("kind") == "result" and line.get("http_status") != 200:
            refused[line["tenant"], line["signal"]].add(line["http_status"])
    if dict(refused) != {pair: {s} for pair, s in plan["refusals"].items()}:
        bad["outage_not_observed"].append("intake refusals %s" % dict(refused))

    marks = facts.get("marks", {})
    fault = marks.get("fault", {})
    for pair in tuple(plan["stalled"]) + tuple(plan["progressed"]):
        row = fault.get(pair)
        stalled = pair in plan["stalled"]
        if (row is None or not row["committed"] == row["acked"] > 0
                or row["indexed"] != (0 if stalled else row["committed"])):
            bad["outage_not_observed"].append(
                "%s/%s was not %s" % (pair + ("stalled" if stalled
                                              else "progressing",)))
        elif stalled and plan["refusals"]:
            live = marks.get("live", {}).get(pair)
            if (live is None or not live["acked"] > row["acked"]
                    or not live["indexed"] < row["committed"]):
                bad["outage_not_observed"].append(
                    "%s/%s took no live traffic behind its backlog" % pair)

    copies = Counter((d["tenant"], d["signal"], d["seq"])
                     for d in facts["oracle"]["deliveries"])
    twice = sum(n > 1 for n in copies.values())
    if twice != plan["duplicates"]:
        bad["duplicate_mismatch"].append("%s records delivered twice" % twice)


def _status(plan, facts, bad):
    status = facts["status"]
    if status["errors"]:
        # No outage is planned in any plan this runner accepts.
        bad["status_sample_error"].append("%s failed polls" % status["errors"])
    after = {(s["tenant"], s["signal"]) for s in facts["oracle"].get("samples", ())
             if status["drain_ns"] is not None and s["start_ns"] >= status["drain_ns"]}
    for tenant in plan["tenants"]:
        for signal in plan["signals"]:
            if (tenant, signal) not in after:
                bad["status_sample_error"].append(
                    "no sample of %s/%s after the drain" % (tenant, signal))


def check(plan, facts):
    """`(sorted invalid reasons, detail)` for a valid plan's trial."""
    bad = defaultdict(list)
    _processes(plan, facts, bad)
    _accounting(plan, facts, bad)
    _registry(plan, facts, bad)
    _reconcile(facts, bad)
    _lost_replies(plan, facts, bad)
    _observers(plan, facts, bad)
    _sampling(plan, facts, bad)
    _faults(plan, facts, bad)
    _status(plan, facts, bad)
    reasons = sorted(k for k, v in bad.items() if v)
    assert set(reasons) <= set(INVALID), reasons
    return reasons, {k: bad[k][:5] for k in reasons}
