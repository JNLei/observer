#!/usr/bin/env python3
"""P1 TEST-059: the direct Collector (A3) and Observer as shipped, side by side.

Matched between the arms: redaction on; four requests in flight to the sink
(one per tenant and signal); four generator streams on one schedule, one request
at a time each; the same sink; full disk sync per commit. Not matched, on
purpose: each arm's first retry delay and its queue limits. A1 (no redaction,
no tenants) runs once per measurement as a cost floor.

Load trials send log bodies without the synthetic secret (`--plain-body`), so
both arms store the same bytes. The guarantee tests keep the secret in bodies.

There is no pass threshold. The exit code is 1 only if a trial errored, a
healthy trial lost, corrupted or misfiled a record, or a planted loss was not
caught. A trial whose generator fell behind is marked invalid and still
published. Loopback and synthetic fixtures only.
"""

import argparse
import contextlib
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import sqlite3
import statistics
import struct
import subprocess
import sys
import tempfile
import threading
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import run as rig  # noqa: E402  (the Collector rig: children, control, ports)
import run_b  # noqa: E402  (the Observer rig: provisioning)

TENANTS = ("a", "b")
SIGNALS = ("logs", "traces")
STREAMS = tuple((t, s) for t in TENANTS for s in SIGNALS)
BATCH = 20  # Observer's default field limit refuses larger span batches.
SECRET_PREFIX = b"p1-secret-"
NESTED_CANARY = b"p1-secret-00bedded0000"  # record::NESTED_CANARY
# A trial's generator kept its schedule if, in every stream, at most 5% of
# sends were later than this, and no send was later than the second figure.
LAG_P95_LIMIT_MS = 50.0
LAG_MAX_LIMIT_MS = 1000.0
LOAD_FRACTIONS = (0.25, 0.60)
LOSS_FINDINGS = tuple(f for f in rig.HARD_FINDINGS if f != "duplicate_deliveries")


# --- pure logic (unit tested) ------------------------------------------------

def percentile(values, q):
    """Nearest-rank percentile; None for no values."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, math.ceil(q / 100 * len(ordered)) - 1)]


def latency(values_ns):
    ms = [v / 1e6 for v in values_ns]
    return {"n": len(ms), "p50": percentile(ms, 50), "p95": percentile(ms, 95),
            "max": max(ms) if ms else None}


def schedule_check(streams):
    """`streams` is one list of (scheduled_ns, sent_ns) per generator stream."""
    lags = [[(sent - due) / 1e6 for due, sent in stream] for stream in streams]
    p95 = max((percentile(l, 95) for l in lags if l), default=None)
    worst = max((max(l) for l in lags if l), default=None)
    kept = (p95 is not None and p95 <= LAG_P95_LIMIT_MS and worst <= LAG_MAX_LIMIT_MS)
    return {"lag_p95_ms": p95, "lag_max_ms": worst, "kept": kept}


def judge(verdict, expected_records):
    """Why a healthy trial failed: loss, corruption or a misfiled record.
    Duplicates are measured and reported, not failures."""
    problems = {k: len(verdict[k]) for k in LOSS_FINDINGS if verdict.get(k)}
    if verdict["unique_delivered_count"] != expected_records:
        problems["unique_delivered_count"] = verdict["unique_delivered_count"]
    if verdict["intent_record_count"] != expected_records:
        problems["intent_record_count"] = verdict["intent_record_count"]
    return problems


def round_load(rate):
    return max(100, int(round(rate / 100.0)) * 100)


def choose_loads(end_to_end_rates):
    """Two fixed loads from the slower arm's calibrated end-to-end rate."""
    slower = min(statistics.median(r) for r in end_to_end_rates.values())
    return [round_load(slower * f) for f in LOAD_FRACTIONS]


def alternating(pairs, arms=("a3", "observer")):
    return [arms if i % 2 == 0 else arms[::-1] for i in range(pairs)]


def batches_for(rate, seconds):
    """Batches per stream that last `seconds` at a total of `rate` records/s."""
    return max(1, round(rate / len(STREAMS) * seconds / BATCH))


# --- process helpers ----------------------------------------------------------

def cpu_seconds(pid):
    out = subprocess.run(["ps", "-o", "time=", "-p", str(pid)], capture_output=True,
                         text=True, check=False).stdout.strip()
    total = 0.0
    for part in out.split(":"):
        total = total * 60 + float(part or 0)
    return total


def disk_bytes(directory):
    total = 0
    for base, _dirs, files in os.walk(directory):
        for name in files:
            with contextlib.suppress(OSError):
                total += os.stat(os.path.join(base, name)).st_blocks * 512
    return total


class DiskSampler:
    def __init__(self, directory):
        self.directory, self.peak, self._stop = directory, 0, threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        while not self._stop.wait(0.1):
            self.peak = max(self.peak, disk_bytes(self.directory))

    def stop(self):
        self._stop.set()
        self._thread.join()
        self.peak = max(self.peak, disk_bytes(self.directory))
        return self.peak


def secret_hits(directory):
    """Secrets in any file under `directory`: the nested one, and all others."""
    nested = other = 0
    for path in Path(directory).rglob("*"):
        if path.is_file():
            with contextlib.suppress(FileNotFoundError):
                data = path.read_bytes()
                found = data.count(NESTED_CANARY)
                nested += found
                other += data.count(SECRET_PREFIX) - found
    return {"nested": nested, "other": other}


def clean_env():
    return {k: os.environ[k] for k in ("PATH", "HOME", "TMPDIR", "LANG") if k in os.environ}


# --- arms ---------------------------------------------------------------------

class Trial:
    def __init__(self, ctx, name):
        self.ctx = ctx
        self.dir = Path(tempfile.mkdtemp(prefix=name + "-", dir=ctx.out))
        self.run_id = f"{name}-{secrets.token_hex(4)}"
        self.usage, self.sink, self.sut = [], None, None
        self.sink_port, self.control_port = rig.free_ports(2)
        self.sync_file = self.dir / "syncs.bin"
        self.ledgers = []

    def sut_env(self, extra):
        env = {**clean_env(), **extra, "P1_SYNC_COUNTS": str(self.sync_file)}
        env["DYLD_INSERT_LIBRARIES"] = str(self.ctx.shim)
        return env

    def syncs(self):
        data = self.sync_file.read_bytes() if self.sync_file.exists() else bytes(32)
        full, barrier, fsync, fdatasync = struct.unpack("=4Q", data[:32])
        return {"full": full, "barrier": barrier, "fsync": fsync, "fdatasync": fdatasync}

    def control(self, command):
        return rig.control(self.control_port, command)

    def mode(self, mode):
        rig.require(self.control("mode " + mode) == "mode=" + mode, "sink mode " + mode)

    def progress(self):
        return json.loads(self.control("progress"))


class Collector:
    """Arm A3, unchanged: per-tenant token, port, pipeline and queue."""

    name = reconcile_arm = "a3"
    state_name = "queue"

    def __init__(self, t):
        self.t = t
        self.port_a, self.port_b, self.metrics = rig.free_ports(3)
        self.tokens = {x: secrets.token_hex(16) for x in TENANTS}
        self.config = HERE / "collector" / "a3.yaml"
        self.state = t.dir / "queue"

    def sink_flags(self):
        return ["--tenant-a", self.tokens["a"], "--tenant-b", self.tokens["b"]]

    def ports(self):
        return (self.port_a, self.port_b)

    def port(self, tenant):
        return self.port_a if tenant == "a" else self.port_b

    def token(self, tenant):
        return self.tokens[tenant]

    def start(self):
        env = self.t.sut_env({
            "P1_OTLP_PORT": str(self.port_a), "P1_OTLP_PORT_A": str(self.port_a),
            "P1_OTLP_PORT_B": str(self.port_b), "P1_SINK_PORT": str(self.t.sink_port),
            "P1_QUEUE_DIR": str(self.state), "P1_METRICS_PORT": str(self.metrics),
            "P1_TOKEN_A": self.tokens["a"], "P1_TOKEN_B": self.tokens["b"]})
        child = rig.Child("collector", [self.t.ctx.collector, "--config", str(self.config)],
                          env, self.t.dir, self.t.usage)
        self.t.sut = child
        rig.wait_for(lambda: child.alive() and all(rig.port_open(p) for p in self.ports())
                     and rig.http(self.metrics, "/metrics")[0] == 200, self.name + " ready")

    def metric_lines(self, prefix):
        status, data = rig.http(self.metrics, "/metrics")
        rig.require(status == 200, "Collector metrics")
        return [l for l in data.decode().splitlines() if l.startswith(prefix)]

    def queued(self):
        lines = self.metric_lines("otelcol_exporter_queue_size{")
        return sum(float(l.rsplit(" ", 1)[-1]) for l in lines)

    def view(self):
        lines = self.metric_lines("otelcol_exporter_queue_size{")
        labels = []
        for line in lines:
            fields = dict(part.split("=", 1) for part in
                          line[line.index("{") + 1:line.index("}")].split(",") if "=" in part)
            labels.append({"exporter": fields.get("exporter", "").strip('"'),
                           "data_type": fields.get("data_type", "").strip('"'),
                           "requests": float(line.rsplit(" ", 1)[-1])})
        return {"source": "unauthenticated /metrics; unit is requests", "queues": labels}


class CostFloor(Collector):
    """Arm A1: durable queue only. Two consumers per queue, so that its two
    queues (one per signal) also have four requests in flight."""

    name = reconcile_arm = "a1"

    def __init__(self, t):
        super().__init__(t)
        text = (HERE / "collector" / "a1.yaml").read_text()
        rig.require(text.count("num_consumers: 1") == 1, "a1.yaml consumers")
        self.config = t.dir / "a1-matched.yaml"
        self.config.write_text(text.replace("num_consumers: 1", "num_consumers: 2"))

    def sink_flags(self):
        return []

    def ports(self):
        return (self.port_a,)

    def port(self, tenant):
        return self.port_a

    def token(self, tenant):
        return None


class Observer:
    """The shipped binary with its default limits, redaction and consumer
    settings. The sink URLs, identity stamps (which A3 also writes) and the
    synthetic span window are opt-ins the comparison needs."""

    name = "observer"
    reconcile_arm = "b-redacted"
    state_name = "state"

    def __init__(self, t, redact=True):
        self.t, self.redact = t, redact
        self.api = rig.free_ports(1)[0]
        self.state = t.dir / "state"
        self.helper = run_b.ArmB(t.ctx.observe, t.ctx.bin)
        self.helper.init_state(self.state)
        self.creds = None

    def sink_flags(self):
        return ["--trust-stamps"]

    def port(self, tenant):
        return self.api

    def token(self, tenant):
        return self.creds[tenant][0]

    def start(self):
        sink = f"http://127.0.0.1:{self.t.sink_port}"
        extra = {"OBSERVE_LISTEN": f"127.0.0.1:{self.api}",
                 "OBSERVE_SINK_LOGS": sink + "/v1/logs",
                 "OBSERVE_SINK_SPANS": sink + "/v1/traces",
                 "OBSERVE_SYNTHETIC_SPANS": "1", "OBSERVE_STAMP_IDENTITY": "1"}
        if not self.redact:
            extra["OBSERVE_NO_REDACT"] = "1"
        child = rig.Child("observe", [self.t.ctx.observe, "serve", str(self.state)],
                          self.t.sut_env(extra), self.t.dir, self.t.usage)
        self.t.sut = child
        rig.wait_for(lambda: child.alive() and rig.port_open(self.api), "observe ready")
        if self.creds is None:
            _owner, self.creds = self.helper.provision(self.api, self.state, TENANTS)

    def status(self, token):
        code, data = run_b.http_json(self.api, "GET", "/v1/status", token)
        return code, (json.loads(data) if code == 200 else None)

    def queued(self):
        total = 0
        for tenant in TENANTS:
            code, body = self.status(self.token(tenant))
            rig.require(code == 200, "observe status")
            total += sum(body["signals"][s]["backlog_bytes"] for s in ("logs", "spans"))
        return total

    def view(self):
        out = {"source": "authenticated GET /v1/status; one tenant per credential"}
        for tenant in TENANTS:
            _code, body = self.status(self.token(tenant))
            out["tenant_" + tenant] = {s: {k: body["signals"][s][k] for k in
                                           ("committed", "indexed", "backlog_bytes",
                                            "oldest_unindexed_age_s", "completeness")}
                                       for s in ("logs", "spans")}
        out["no_credential_status"] = run_b.http_json(self.api, "GET", "/v1/status", "0" * 64)[0]
        return out


ARMS = {"a3": Collector, "a1": CostFloor, "observer": Observer}


# --- trial plumbing -------------------------------------------------------------

class Ctx:
    def __init__(self, args, out):
        self.bin = str(args.bin.resolve())
        self.observe = str(args.observe.resolve()) if args.observe else None
        self.collector = str(args.collector.resolve()) if args.collector else None
        self.shim = args.shim.resolve() if args.shim else None
        self.out = out
        self.seed = args.seed


@contextlib.contextmanager
def started(ctx, arm_name, label, **options):
    """A fresh sink and a fresh system under test, both stopped on exit."""
    t = Trial(ctx, label)
    try:
        arm = ARMS[arm_name](t, **options)
        t.sink = rig.Child("sink", [ctx.bin, "sink", "--db", str(t.dir / "sink.db"),
                                    "--listen", f"127.0.0.1:{t.sink_port}",
                                    "--control", f"127.0.0.1:{t.control_port}",
                                    "--mode", "ok", "--run", t.run_id] + arm.sink_flags(),
                           clean_env(), t.dir, t.usage)
        rig.wait_for(lambda: t.sink.alive() and t.control("version") != "", "sink ready")
        arm.start()
        yield t, arm
    finally:
        for child in (t.sut, t.sink):
            if child is not None:
                child.stop()


def generate(t, arm, batches, *, streams=STREAMS, rate=None, first_seq=1, tag="",
             corpus=(), token_of=None, batch=BATCH):
    """Run one generator per stream at once. `rate` is the total in records/s.
    Returns the ledger paths and the uncompressed bytes sent."""
    records = batches * batch
    launched, paths = [], []
    for tenant, signal in streams:
        ledger = t.dir / f"ledger-{tenant}-{signal}{tag}.jsonl"
        auth = token_of or tenant
        cmd = [t.ctx.bin, "gen", "--run", t.run_id, "--seed", str(t.ctx.seed),
               "--arm", arm.name if arm else "sink", "--tenant", tenant, "--signal", signal,
               "--records", str(records), "--batch", str(batch), "--first-seq", str(first_seq),
               "--endpoint", f"http://127.0.0.1:{arm.port(auth) if arm else t.sink_port}",
               "--ledger", str(ledger), "--concurrency", "1", "--gzip=true", "--summary=true"]
        if rate:
            cmd += ["--rate", repr(rate / len(streams))]
        if arm and arm.token(auth):
            cmd += ["--token", arm.token(auth)]
        cmd += list(corpus)
        launched.append(subprocess.Popen(cmd, cwd=t.dir, stdout=subprocess.PIPE,
                                         stderr=subprocess.DEVNULL, text=True))
        paths.append(ledger)
    wire = 0
    try:
        for proc in launched:
            out, _ = proc.communicate(timeout=320)
            rig.require(proc.returncode == 0, "generator failed")
            wire += json.loads(out)["wire_bytes"] if out.strip() else 0
    finally:
        for proc in launched:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    t.ledgers += paths
    return paths, wire


def results(paths):
    rows = []
    for path in paths:
        rows.append([r for r in map(json.loads, path.read_text().splitlines())
                     if r["kind"] == "result"])
    return rows


def flat(streams):
    return [r for stream in streams for r in stream]


def outcomes(rows):
    count = {}
    for row in rows:
        key = f"{row['outcome']}:{row['http_status']}"
        count[key] = count.get(key, 0) + 1
    return count


def wait_idle(t, arm, records, seconds=180, settle=1.0):
    """Wait until the sink has `records` and the arm reports an empty queue."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        t.sut.alive()
        if t.progress()["committed"] >= records and arm.queued() <= 0:
            time.sleep(settle)
            return True
        time.sleep(0.25)
    return False


def sink_rows(t):
    """(tenant, signal, seq) -> (first commit ns, content bytes), and all bytes."""
    db = sqlite3.connect(f"file:{t.dir / 'sink.db'}?mode=ro", uri=True)
    first, total = {}, 0
    try:
        for tenant, signal, seq, at, size in db.execute(
                "SELECT tenant, signal, seq, committed_ns, length(CAST(content AS BLOB))"
                " FROM deliveries ORDER BY id"):
            total += size
            if at:
                first.setdefault((tenant, signal, seq), at)
    finally:
        db.close()
    return first, total


def commit_waits(rows, committed, since="scheduled_ns"):
    """Per batch: from `since` to the sink's commit of its last record."""
    waits = []
    for row in rows:
        at = [committed.get((row["tenant"], row["signal"], seq))
              for seq in range(row["first_seq"], row["last_seq"] + 1)]
        if all(at):
            waits.append(max(at) - row[since])
    return waits


def reconcile(t, arm, corpus=(), db=None, out="verdict.json"):
    cmd = [t.ctx.bin, "reconcile", "--seed", str(t.ctx.seed), "--arm", arm.reconcile_arm,
           "--run", t.run_id, "--db", str(db or t.dir / "sink.db"), "--output", str(t.dir / out)]
    for path in t.ledgers:
        cmd += ["--ledger", str(path)]
    cmd += list(corpus)
    rig.require(subprocess.run(cmd, stdout=subprocess.DEVNULL, check=False).returncode == 0,
                "reconcile failed")
    return json.loads((t.dir / out).read_text())


def findings(verdict):
    return {k: len(verdict[k]) for k in rig.HARD_FINDINGS if verdict.get(k)}


def usage_of(t, name):
    rows = [u for u in t.usage if u["process"] == name]
    return {"peak_rss_mb": max(u["peak_rss_bytes"] for u in rows) / 1e6,
            "process_cpu_s": sum(u["user_cpu_s"] + u["system_cpu_s"] for u in rows)}


def tidy(t, row):
    """Drop the large files of a trial with nothing to investigate."""
    if not row.get("problems"):
        for path in (t.dir / "sink.db", t.dir / "sink.db-wal", t.dir / "sink.db-shm"):
            with contextlib.suppress(FileNotFoundError):
                path.unlink()
        for name in ("queue", "state"):
            shutil.rmtree(t.dir / name, ignore_errors=True)


PLAIN = ("--plain-body=true",)
NESTED = ("--nested-secret=true",)


# --- measurements -------------------------------------------------------------

def sink_only(ctx, batches):
    """Four closed-loop streams straight into the sink: what it can take."""
    t = Trial(ctx, "sink-only")
    try:
        t.sink = rig.Child("sink", [ctx.bin, "sink", "--db", str(t.dir / "sink.db"),
                                    "--listen", f"127.0.0.1:{t.sink_port}",
                                    "--control", f"127.0.0.1:{t.control_port}",
                                    "--run", t.run_id], clean_env(), t.dir, t.usage)
        rig.wait_for(lambda: t.sink.alive() and t.control("version") != "", "sink ready")
        paths, _ = generate(t, None, batches, corpus=PLAIN)
        rows = flat(results(paths))
        seconds = (max(r["reply_ns"] for r in rows) - min(r["sent_ns"] for r in rows)) / 1e9
        rig.require(all(r["outcome"] == "success" for r in rows), "sink refused a request")
        out = {"records": len(rows) * BATCH, "records_per_s": len(rows) * BATCH / seconds,
               "requests_per_s": len(rows) / seconds,
               "reply_ms": latency([r["reply_ns"] - r["sent_ns"] for r in rows])}
    finally:
        if t.sink is not None:
            t.sink.stop()
    tidy(t, out)
    return out


def load_trial(ctx, arm_name, batches, rate):
    """Healthy sink. With `rate` None the generators run closed-loop."""
    records = batches * BATCH * len(STREAMS)
    with started(ctx, arm_name, f"load-{arm_name}") as (t, arm):
        disk = DiskSampler(arm.state)
        cpu0, sync0 = cpu_seconds(t.sut.proc.pid), t.syncs()
        paths, wire = generate(t, arm, batches, rate=rate, corpus=PLAIN)
        drained = wait_idle(t, arm, records)
        cpu1, sync1 = cpu_seconds(t.sut.proc.pid), t.syncs()
        peak_disk = disk.stop()
        peak_in_flight = t.progress()["peak_in_flight"]
    streams = results(paths)
    rows = flat(streams)
    committed, content_bytes = sink_rows(t)
    since = "scheduled_ns" if rate else "sent_ns"
    seconds = (max(committed.values()) - min(r[since] for r in rows)) / 1e9
    verdict = reconcile(t, arm, PLAIN)
    row = {"records": records, "offered_rate": rate, "drained": drained,
           "records_per_s": verdict["unique_delivered_count"] / seconds,
           "input_mb_per_s": wire / seconds / 1e6,
           "input_mb": wire / 1e6, "sink_content_mb": content_bytes / 1e6,
           "ack_ms": latency([r["reply_ns"] - r[since] for r in rows
                              if r["outcome"] == "success"]),
           "commit_ms": latency(commit_waits(rows, committed, since)),
           "cpu_s": cpu1 - cpu0, **usage_of(t, "collector" if arm_name != "observer" else "observe"),
           "disk_peak_mb": peak_disk / 1e6,
           "full_syncs_per_batch": (sync1["full"] - sync0["full"]) / len(rows),
           "syncs": sync1, "peak_in_flight": peak_in_flight, "outcomes": outcomes(rows),
           "lost": len(verdict["acked_missing"]),
           "duplicates": len(verdict["duplicate_deliveries"]),
           "findings": findings(verdict), "problems": judge(verdict, records),
           "dir": t.dir.name}
    if rate:
        row["schedule"] = schedule_check(
            [[(r["scheduled_ns"], r["sent_ns"]) for r in s] for s in streams])
        row["invalid"] = not row["schedule"]["kept"]
    tidy(t, row)
    return row


def capacity_trial(ctx, arm_name, batches):
    """ACK capacity with the sink blocked, then the drain of that backlog."""
    records = batches * BATCH * len(STREAMS)
    with started(ctx, arm_name, f"cap-{arm_name}") as (t, arm):
        t.mode("block")
        disk = DiskSampler(arm.state)
        cpu0, sync0 = cpu_seconds(t.sut.proc.pid), t.syncs()
        paths, wire = generate(t, arm, batches, corpus=PLAIN)
        cpu1, sync1 = cpu_seconds(t.sut.proc.pid), t.syncs()
        rows = flat(results(paths))
        rig.require(t.progress()["committed"] == 0, "the blocked sink committed")
        unblocked = time.time_ns()
        t.mode("ok")
        drained = wait_idle(t, arm, records)
        sync2 = t.syncs()
        peak_disk = disk.stop()
        peak_in_flight = t.progress()["peak_in_flight"]
    committed, _ = sink_rows(t)
    resumed = {}
    for (tenant, signal, _seq), at in committed.items():
        stream = f"{tenant}/{signal}"
        resumed[stream] = min(at, resumed.get(stream, at))
    seconds = (max(r["reply_ns"] for r in rows) - min(r["sent_ns"] for r in rows)) / 1e9
    first, last = min(committed.values()), max(committed.values())
    verdict = reconcile(t, arm, PLAIN)
    row = {"records": records, "drained": drained,
           "ack_records_per_s": records / seconds, "ack_input_mb_per_s": wire / seconds / 1e6,
           "ack_ms": latency([r["reply_ns"] - r["sent_ns"] for r in rows
                              if r["outcome"] == "success"]),
           "accept_cpu_s": cpu1 - cpu0,
           "accept_full_syncs_per_batch": (sync1["full"] - sync0["full"]) / len(rows),
           "unblock_to_first_commit_s": (first - unblocked) / 1e9,
           "unblock_to_stream_resume_s": {k: (v - unblocked) / 1e9 for k, v in resumed.items()},
           "unblock_to_done_s": (last - unblocked) / 1e9, "peak_in_flight": peak_in_flight,
           "drain_records_per_s": records / max((last - first) / 1e9, 1e-9),
           "drain_full_syncs_per_batch": (sync2["full"] - sync1["full"]) / len(rows),
           "disk_peak_mb": peak_disk / 1e6, "outcomes": outcomes(rows),
           "lost": len(verdict["acked_missing"]),
           "duplicates": len(verdict["duplicate_deliveries"]),
           "findings": findings(verdict), "problems": judge(verdict, records),
           "dir": t.dir.name}
    tidy(t, row)
    return row


def backlog_trial(ctx, arm_name, backlog_batches, live_batches, rate):
    """Build a backlog with the sink blocked, then unblock it while live
    traffic runs at `rate`."""
    old = backlog_batches * BATCH * len(STREAMS)
    records = old + live_batches * BATCH * len(STREAMS)
    with started(ctx, arm_name, f"backlog-{arm_name}") as (t, arm):
        t.mode("block")
        disk = DiskSampler(arm.state)
        backlog_paths, _ = generate(t, arm, backlog_batches, corpus=PLAIN, tag="-old")
        cpu0, sync0 = cpu_seconds(t.sut.proc.pid), t.syncs()
        unblocked = time.time_ns()
        t.mode("ok")
        live_paths, _ = generate(t, arm, live_batches, corpus=PLAIN, rate=rate, tag="-live",
                                 first_seq=backlog_batches * BATCH + 1)
        drained = wait_idle(t, arm, records)
        cpu1, sync1 = cpu_seconds(t.sut.proc.pid), t.syncs()
        peak_disk = disk.stop()
    streams = results(live_paths)
    live, backlog = flat(streams), flat(results(backlog_paths))
    committed, _ = sink_rows(t)
    old_commits = [at for (_t, _s, seq), at in committed.items() if seq <= backlog_batches * BATCH]
    verdict = reconcile(t, arm, PLAIN)
    row = {"backlog_records": old, "live_records": records - old, "offered_rate": rate,
           "drained": drained,
           "live_ack_ms": latency([r["reply_ns"] - r["scheduled_ns"] for r in live
                                   if r["outcome"] == "success"]),
           "live_commit_ms": latency(commit_waits(live, committed)),
           "unblock_to_first_commit_s": (min(committed.values()) - unblocked) / 1e9,
           "unblock_to_backlog_done_s": (max(old_commits) - unblocked) / 1e9,
           "mixed_cpu_s": cpu1 - cpu0,
           "mixed_full_syncs_per_batch": (sync1["full"] - sync0["full"]) / (len(live) + len(backlog)),
           "disk_peak_mb": peak_disk / 1e6, "outcomes": outcomes(live + backlog),
           "lost": len(verdict["acked_missing"]),
           "duplicates": len(verdict["duplicate_deliveries"]),
           "findings": findings(verdict), "problems": judge(verdict, records),
           "schedule": schedule_check(
               [[(r["scheduled_ns"], r["sent_ns"]) for r in s] for s in streams]),
           "dir": t.dir.name}
    row["invalid"] = not row["schedule"]["kept"]
    tidy(t, row)
    return row


# --- guarantee tests -------------------------------------------------------------

def planted_loss(t, arm, corpus, records):
    """Delete one delivered record from a copy; the check must report it."""
    copy = t.dir / "planted.db"
    source = sqlite3.connect(str(t.dir / "sink.db"))
    target = sqlite3.connect(str(copy))
    try:
        source.backup(target)
        with target:
            target.execute("DELETE FROM deliveries WHERE id = (SELECT MIN(id) FROM deliveries)")
    finally:
        source.close()
        target.close()
    problems = judge(reconcile(t, arm, corpus, db=copy, out="planted.json"), records)
    copy.unlink()
    return {"caught": problems.get("acked_missing") == 1, "problems": problems}


def g_sigkill(ctx, arm_name):
    records = 5 * BATCH * len(STREAMS)
    with started(ctx, arm_name, f"g-kill-{arm_name}") as (t, arm):
        t.mode("block")
        paths, _ = generate(t, arm, 5)
        rows = flat(results(paths))
        t.sut.stop()
        arm.start()
        rig.require(t.progress()["committed"] == 0, "the blocked sink committed")
        t.mode("ok")
        drained = wait_idle(t, arm, records)
    verdict = reconcile(t, arm)
    out = {"acked_batches": sum(r["outcome"] == "success" for r in rows), "batches": len(rows),
           "drained": drained, "lost": len(verdict["acked_missing"]),
           "duplicates": len(verdict["duplicate_deliveries"]),
           "findings": findings(verdict), "problems": judge(verdict, records),
           "planted_loss": planted_loss(t, arm, (), records)}
    if not out["planted_loss"]["caught"]:
        out["problems"]["planted_loss_not_caught"] = 1
    tidy(t, out)
    return out


def g_lost_reply(ctx, arm_name):
    stream = (("a", "logs"),)
    with started(ctx, arm_name, f"g-reply-{arm_name}") as (t, arm):
        t.mode("commit_then_drop_reply")
        generate(t, arm, 1, streams=stream)
        rig.wait_for(lambda: t.progress()["committed"] >= BATCH, "first commit", 30)
        t.mode("ok")
        rig.wait_for(lambda: t.progress()["committed"] >= 2 * BATCH, "redelivery", 60)
        drained = wait_idle(t, arm, BATCH)
    db = sqlite3.connect(str(t.dir / "sink.db"))
    commits = [at for (at,) in db.execute(
        "SELECT committed_ns FROM deliveries WHERE seq = 1 ORDER BY id")]
    stored = db.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0]
    db.close()
    verdict = reconcile(t, arm)
    out = {"records": BATCH, "drained": drained,
           "redelivery_after_s": (commits[1] - commits[0]) / 1e9,
           "extra_copies": stored - BATCH,
           "lost": len(verdict["acked_missing"]),
           "duplicates": len(verdict["duplicate_deliveries"]),
           "record_id_unstable": len(verdict["record_id_unstable"]),
           "findings": findings(verdict), "problems": judge(verdict, BATCH)}
    tidy(t, out)
    return out


def g_wrong_claim(ctx, arm_name):
    """Records claiming tenant b, sent with tenant a's credential."""
    with started(ctx, arm_name, f"g-claim-{arm_name}") as (t, arm):
        paths, _ = generate(t, arm, 1, streams=(("b", "logs"),), token_of="a")
        rows = flat(results(paths))
        drained = wait_idle(t, arm, BATCH)
        status, _ = rig.http(arm.port("a"), "/v1/logs", token="0" * 64, payload=b"")
        time.sleep(1)
        db = sqlite3.connect(str(t.dir / "sink.db"))
        stored = db.execute("SELECT tenant, content FROM deliveries").fetchall()
        db.close()
    tenants = sorted({tenant for tenant, _ in stored})
    claims = sorted({a["value"]["stringValue"] for _, c in stored
                     for a in json.loads(c)["record"]["attributes"] if a["key"] == "bench.tenant"})
    out = {"sent": outcomes(rows), "drained": drained, "stored_records": len(stored),
           "stored_under_tenants": tenants, "claim_kept_as_data": claims,
           "unknown_token_status": status,
           "problems": {} if tenants == ["a"] and len(stored) == BATCH and status in (401, 403)
           else {"cross_tenant_or_missing": 1}}
    tidy(t, out)
    return out


def g_nested(ctx, arm_name, **options):
    """A secret two levels down in an attribute, looked for on disk while the
    sink is blocked and in what the sink stored."""
    streams = (("a", "logs"), ("a", "traces"))
    records = BATCH * len(streams)
    label = arm_name + ("-noredact" if options else "")
    with started(ctx, arm_name, f"g-nested-{label}", **options) as (t, arm):
        t.mode("block")
        paths, _ = generate(t, arm, 1, streams=streams, corpus=NESTED)
        rows = flat(results(paths))
        on_disk = secret_hits(arm.state)
        t.mode("ok")
        drained = wait_idle(t, arm, records)
    db = sqlite3.connect(str(t.dir / "sink.db"))
    content = [c for (c,) in db.execute("SELECT content FROM deliveries")]
    db.close()
    out = {"sent": outcomes(rows), "drained": drained, "on_disk_while_blocked": on_disk,
           "sink_records": len(content),
           "sink_records_with_nested_secret": sum(NESTED_CANARY.decode() in c for c in content),
           "sink_records_with_other_secret": sum(
               SECRET_PREFIX.decode() in c.replace(NESTED_CANARY.decode(), "") for c in content),
           "sink_content_bytes": sum(len(c.encode()) for c in content),
           "problems": {}}
    if not options:  # A redacting arm; the controls only prove the scanner.
        verdict = reconcile(t, arm, NESTED) if arm_name != "a1" else None
        if verdict:
            out["findings"] = findings(verdict)
            out["problems"] = judge(verdict, records)
    tidy(t, out)
    return out


def g_full_queue(ctx, arm_name, batches):
    """Fill one tenant's queue with the sink blocked, probe the other tenant,
    then drain. Nothing acknowledged may be lost and nothing refused appear."""
    with started(ctx, arm_name, f"g-full-{arm_name}") as (t, arm):
        t.mode("block")
        paths, wire = generate(t, arm, batches, streams=(("a", "logs"),), corpus=PLAIN)
        rows = flat(results(paths))
        other = flat(results(generate(t, arm, 5, streams=(("b", "logs"),), corpus=PLAIN)[0]))
        accepted = [r for r in rows if r["outcome"] == "success"]
        refused = [r for r in rows if r["outcome"] != "success"]
        records = BATCH * (len(accepted) + sum(r["outcome"] == "success" for r in other))
        disk = disk_bytes(arm.state)
        t.mode("ok")
        drained = wait_idle(t, arm, records, seconds=300)
    verdict = reconcile(t, arm, PLAIN)
    refused_present = len(verdict["unknown_present"]) + len(verdict["rejected_present"])
    out = {"offered_batches": len(rows), "accepted_batches": len(accepted),
           "refused": outcomes(refused), "retry_after": sorted({r.get("retry_after", "none")
                                                               for r in refused}),
           "input_mb_per_batch": wire / len(rows) / 1e6, "disk_when_full_mb": disk / 1e6,
           "other_tenant": outcomes(other), "drained": drained,
           "lost": len(verdict["acked_missing"]), "refused_records_delivered": refused_present,
           "duplicates": len(verdict["duplicate_deliveries"]),
           "problems": {k: v for k, v in {
               "lost": len(verdict["acked_missing"]), "refused_delivered": refused_present,
               "corrupt": len(verdict["corrupt"]), "stranded": len(verdict["stranded"]),
               "not_filled": int(not refused)}.items() if v}}
    tidy(t, out)
    return out


def g_visibility(ctx, arm_name):
    """What each arm reports about one tenant's backlog while blocked."""
    with started(ctx, arm_name, f"g-view-{arm_name}") as (t, arm):
        t.mode("block")
        generate(t, arm, 6, streams=(("a", "logs"),))
        generate(t, arm, 2, streams=(("b", "logs"),))
        time.sleep(1)
        blocked = arm.view()
        t.mode("ok")
        drained = wait_idle(t, arm, 8 * BATCH)
        after = arm.view()
    verdict = reconcile(t, arm)
    out = {"backlog_batches": {"a": 6, "b": 2}, "blocked": blocked, "after_drain": after,
           "drained": drained, "findings": findings(verdict),
           "problems": judge(verdict, 8 * BATCH)}
    tidy(t, out)
    return out


# --- report -----------------------------------------------------------------------

def show(value, digits=1):
    if value is None:
        return "-"
    return f"{value:.{digits}f}" if isinstance(value, float) else str(value)


def table(header, rows):
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    return "\n".join(lines + ["| " + " | ".join(show(c) for c in row) + " |" for row in rows])


def lat(x):
    return "/".join(show(x[k]) for k in ("p50", "p95", "max"))


def median_of(rows, key, sub=None):
    values = [r[key][sub] if sub else r[key] for r in rows if "error" not in r]
    return statistics.median(values) if values else None


def report(result):
    out = []
    trials = result["trials"]
    groups = {}
    for row in trials:
        if row["kind"] in ("load", "capacity", "backlog", "calibrate"):
            groups.setdefault((row["kind"], row.get("offered_rate"), row["arm"]), []).append(row)

    out.append("### Medians\n")
    out.append(table(
        ["load records/s", "arm", "trials", "invalid", "ACK p50/p95/max ms",
         "commit p50/p95/max ms", "records/s", "input MB/s", "CPU s", "peak RSS MB",
         "peak disk MB", "full syncs/batch", "lost", "dup"],
        [[rate, arm, len(rows), sum(bool(r.get("invalid")) for r in rows),
          "/".join(show(median_of(rows, "ack_ms", k)) for k in ("p50", "p95", "max")),
          "/".join(show(median_of(rows, "commit_ms", k)) for k in ("p50", "p95", "max")),
          median_of(rows, "records_per_s"), show(median_of(rows, "input_mb_per_s"), 2),
          show(median_of(rows, "cpu_s"), 2), median_of(rows, "peak_rss_mb"),
          median_of(rows, "disk_peak_mb"), median_of(rows, "full_syncs_per_batch"),
          sum(r.get("lost", 0) for r in rows), sum(r.get("duplicates", 0) for r in rows)]
         for (kind, rate, arm), rows in groups.items() if kind == "load"]))

    for kind, header, pick in (
        ("calibrate", ["arm", "records/s", "ACK p50/p95/max ms", "commit p50/p95/max ms", "CPU s",
                       "full syncs/batch", "lost", "dup", "in flight", "problems"],
         lambda r: [r["arm"], r["records_per_s"], lat(r["ack_ms"]), lat(r["commit_ms"]),
                    show(r["cpu_s"], 2), r["full_syncs_per_batch"], r["lost"], r["duplicates"],
                    r["peak_in_flight"], json.dumps(r["problems"])]),
        ("capacity", ["arm", "ACK records/s", "ACK MB/s", "ACK p50/p95/max ms",
                      "accept syncs/batch", "accept CPU s", "unblock to first commit s",
                      "stream resume s", "unblock to done s", "drain records/s",
                      "drain syncs/batch", "peak disk MB", "in flight", "lost", "dup", "problems"],
         lambda r: [r["arm"], r["ack_records_per_s"], show(r["ack_input_mb_per_s"], 2),
                    lat(r["ack_ms"]), r["accept_full_syncs_per_batch"], show(r["accept_cpu_s"], 2),
                    r["unblock_to_first_commit_s"],
                    " ".join(show(v) for _, v in sorted(r["unblock_to_stream_resume_s"].items())),
                    r["unblock_to_done_s"], r["drain_records_per_s"],
                    r["drain_full_syncs_per_batch"], r["disk_peak_mb"], r["peak_in_flight"],
                    r["lost"],
                    r["duplicates"], json.dumps(r["problems"])]),
        ("load", ["load", "arm", "trial", "ACK p50/p95/max ms", "commit p50/p95/max ms",
                  "records/s", "MB/s", "CPU s", "RSS MB", "disk MB", "syncs/batch",
                  "lag p95/max ms", "invalid", "lost", "dup", "in flight", "problems"],
         lambda r: [r["offered_rate"], r["arm"], r["pair"], lat(r["ack_ms"]), lat(r["commit_ms"]),
                    r["records_per_s"], show(r["input_mb_per_s"], 2), show(r["cpu_s"], 2),
                    r["peak_rss_mb"], r["disk_peak_mb"], r["full_syncs_per_batch"],
                    f"{show(r['schedule']['lag_p95_ms'])}/{show(r['schedule']['lag_max_ms'])}",
                    "yes" if r["invalid"] else "no", r["lost"], r["duplicates"],
                    r["peak_in_flight"], json.dumps(r["problems"])]),
        ("backlog", ["arm", "trial", "live ACK p50/p95/max ms", "live commit p50/p95/max ms",
                     "first commit s", "backlog done s", "syncs/batch", "CPU s", "disk MB",
                     "lag p95/max ms", "invalid", "lost", "dup", "problems"],
         lambda r: [r["arm"], r["pair"], lat(r["live_ack_ms"]), lat(r["live_commit_ms"]),
                    r["unblock_to_first_commit_s"], r["unblock_to_backlog_done_s"],
                    r["mixed_full_syncs_per_batch"], show(r["mixed_cpu_s"], 2),
                    r["disk_peak_mb"],
                    f"{show(r['schedule']['lag_p95_ms'])}/{show(r['schedule']['lag_max_ms'])}",
                    "yes" if r["invalid"] else "no", r["lost"], r["duplicates"],
                    json.dumps(r["problems"])]),
    ):
        rows = [r for r in trials if r["kind"] == kind and "error" not in r]
        if rows:
            out.append(f"\n### Every {kind} trial\n")
            out.append(table(header, [pick(r) for r in rows]))

    out.append("\n### Sink alone, guarantee tests and errors\n")
    for row in trials:
        if row["kind"] in ("sink", "guarantee") or "error" in row:
            out.append("```json\n" + json.dumps(row, sort_keys=True) + "\n```")
    return "\n".join(out) + "\n"


# --- orchestration ------------------------------------------------------------

def metadata(ctx, smoke):
    text = lambda *cmd: subprocess.run(cmd, capture_output=True, text=True, check=False,
                                       cwd=ROOT).stdout.strip()
    sources = [HERE / "compare.py", HERE / "synccount.c", HERE / "collector" / "a1.yaml",
               HERE / "collector" / "a3.yaml"]
    return {
        "smoke": smoke, "seed": ctx.seed, "batch": BATCH,
        "git_head": text("git", "rev-parse", "HEAD"),
        "git_tree": text("git", "rev-parse", "HEAD^{tree}"),
        "git_status": text("git", "status", "--short"),
        "host": text("sw_vers", "-productVersion"), "chip": text("sysctl", "-n",
                                                               "machdep.cpu.brand_string"),
        "logical_cpu": os.cpu_count(), "memory_bytes": int(text("sysctl", "-n", "hw.memsize") or 0),
        "filesystem": rig.filesystem(), "rustc": text("rustc", "--version"),
        "python": sys.version.split()[0],
        "collector_version": text(ctx.collector, "--version"),
        "sha256": {**{p.name: rig.digest(p) for p in sources},
                   "p1-bench": rig.digest(Path(ctx.bin)),
                   "observer-observe": rig.digest(Path(ctx.observe)),
                   "otelcol-contrib": rig.digest(Path(ctx.collector)),
                   "synccount.dylib": rig.digest(ctx.shim)},
        "load_average_at_start": os.getloadavg(),
    }


def run_all(ctx, smoke, out):
    size = dict(sink=25, cap=20, cap_reps=1, cal=20, cal_reps=1, pairs=1, seconds=3,
                backlog=10, live_seconds=15, backlog_pairs=1) if smoke else \
        dict(sink=200, cap=300, cap_reps=3, cal=300, cal_reps=3, pairs=5, seconds=30,
             backlog=300, live_seconds=30, backlog_pairs=3)
    result = {"metadata": metadata(ctx, smoke), "plan": dict(size), "trials": []}
    failed = []

    def save():
        (out / "result.json").write_text(json.dumps(result, indent=1, sort_keys=True) + "\n")
        (out / "summary.md").write_text(report(result))

    def trial(kind, arm, fn, *fargs, pair=None, **kwargs):
        row = {"kind": kind, "arm": arm, "pair": pair}
        label = f"{kind}/{arm}" + (f"/{fn.__name__}" if kind == "guarantee" else "")
        try:
            row.update(fn(ctx, *fargs, **kwargs))
        except Exception as exc:  # noqa: BLE001  (published, never rerun)
            row["error"] = f"{type(exc).__name__}: {exc}"
        row["test"] = fn.__name__
        row["load_average"] = os.getloadavg()[0]
        if row.get("error") or row.get("problems"):
            failed.append(label)
        result["trials"].append(row)
        save()
        note = row.get("error") or ("problems=" + json.dumps(row.get("problems") or {}))
        if row.get("invalid"):
            note += " INVALID(generator lag)"
        print(f"{label}: {note}", flush=True)
        return row

    # 1. The sink alone, then capacity and calibration.
    sink = trial("sink", "none", sink_only, size["sink"])
    for i, order in enumerate(alternating(size["cap_reps"])):
        for arm in order:
            trial("capacity", arm, capacity_trial, arm, size["cap"], pair=i + 1)
    trial("capacity", "a1", capacity_trial, "a1", size["cap"], pair=1)
    rates = {"a3": [], "observer": []}
    for i, order in enumerate(alternating(size["cal_reps"])):
        for arm in order:
            row = trial("calibrate", arm, load_trial, arm, size["cal"], None, pair=i + 1)
            if "records_per_s" in row:
                rates[arm].append(row["records_per_s"])
    trial("calibrate", "a1", load_trial, "a1", size["cal"], None, pair=1)
    rig.require(all(rates.values()), "calibration failed")
    loads = [200, 400] if smoke else choose_loads(rates)
    calibration = {
        "rule": f"{LOAD_FRACTIONS} of the slower arm's median closed-loop end-to-end records/s,"
                " rounded to 100" + ("; smoke uses fixed loads" if smoke else ""),
        "end_to_end_records_per_s": rates, "sink_alone_records_per_s": sink.get("records_per_s"),
        "loads": loads,
        "invalid_rule": f"a stream's send lag p95 > {LAG_P95_LIMIT_MS} ms or max >"
                        f" {LAG_MAX_LIMIT_MS} ms",
        "recorded_at_ns": time.time_ns()}
    result["calibration"] = calibration
    (out / "calibration.json").write_text(json.dumps(calibration, indent=1) + "\n")
    save()
    print("calibration: " + json.dumps(calibration), flush=True)

    # 2. The paired runs, at loads fixed above.
    for rate in loads:
        batches = batches_for(rate, size["seconds"])
        for i, order in enumerate(alternating(size["pairs"])):
            for arm in order:
                trial("load", arm, load_trial, arm, batches, rate, pair=i + 1)
        trial("load", "a1", load_trial, "a1", batches, rate, pair=1)
    live = batches_for(loads[0], size["live_seconds"])
    for i, order in enumerate(alternating(size["backlog_pairs"])):
        for arm in order:
            trial("backlog", arm, backlog_trial, arm, size["backlog"], live, loads[0], pair=i + 1)

    # 3. Guarantees by test.
    for arm in ("a3", "observer"):
        for test in (g_sigkill, g_lost_reply, g_wrong_claim, g_nested, g_visibility):
            trial("guarantee", arm, test, arm)
        trial("guarantee", arm, g_full_queue, arm, 1600)
    # Controls: without redaction the disk scan must see both kinds of secret.
    for arm, options in (("a1", {}), ("observer", {"redact": False})):
        row = trial("guarantee", arm + "-unredacted-control", g_nested, arm, **options)
        hits = row.get("on_disk_while_blocked", {})
        if not (hits.get("nested") and hits.get("other")):
            failed.append("scanner control " + arm)

    result["failed"] = failed
    result["invalid"] = sum(bool(r.get("invalid")) for r in result["trials"])
    result["load_average_at_end"] = os.getloadavg()
    save()
    print(f"result: {out / 'result.json'} failed={failed} invalid={result['invalid']}")
    return int(bool(failed))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, default=ROOT / "target" / "release" / "p1-bench")
    parser.add_argument("--observe", type=Path)
    parser.add_argument("--collector", type=Path)
    parser.add_argument("--shim", type=Path, help="synccount.c built as a dylib")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--sink-only", type=int, metavar="BATCHES",
                        help="only measure the sink of --bin")
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    ctx = Ctx(args, out)
    try:
        if args.sink_only:
            print(json.dumps(sink_only(ctx, args.sink_only), sort_keys=True))
            return 0
        if not (ctx.observe and ctx.collector and ctx.shim):
            parser.error("--observe, --collector and --shim are required")
        return run_all(ctx, args.smoke, out)
    finally:
        rig.reap_owned()


if __name__ == "__main__":
    raise SystemExit(main())
