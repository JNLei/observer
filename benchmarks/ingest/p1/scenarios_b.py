"""P1 S7d1 opt-in scenario runner for arm B (`run_b.py --scenario`).

`runner-baseline` and `planted-*` test the runner. `outage`, `isolation` and
`lost-reply` inject one sink or quota fault each; their `planted-no-*` twins
keep the expectations, drop the fault and must be rejected. Their scope is one
local run against a synthetic sink: none is a performance, durability or parity
result. Loopback and synthetic fixtures only.

A trial drives one plan, captures what its stopped processes left, judges the
evidence contract and then the unchanged oracle, and on a pass shows that the
oracle still rejects edited copies of that evidence. Trials with a SIGKILL,
sink restart or failpoint are not implemented (S7d2): a plan that needs one is
`unsupported` and starts no process, and so is one that kills Observer while
planning a lost reply, whose stats would be gone. Nothing is estimated.

`rig` supplies `run_b`'s helpers: importing `run_b` from here would load a
second copy, whose list of owned processes cleanup would not see.
"""

import copy
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time

import evidence
import oracle

ROOT = Path(__file__).resolve().parents[3]

# Per tenant and signal: 10 batches of 5.
RECORDS, BATCH = 50, 5
TENANTS, SIGNALS = ("a", "b"), evidence.SIGNALS
ARM = "b-stamped"
POLL_S, DRAIN_S, QUIET_S, READY_S = 0.05, 60, 0.5, 30
# Worst first. Anything else counts as `error`.
ORDER = ("error", "invalid", "fail", "unsupported", "pass")
# A capability a profile cannot give, and the reason a claim needing it gets.
UNAVAILABLE = {("shipped", "attempt_sampler"): "profile_has_no_sampler"}


# -- plans --------------------------------------------------------------------

def plan(name, profile, accounting, claims, **changes):
    records = RECORDS * len(TENANTS) * len(SIGNALS)
    built = {
        "name": name, "profile": profile, "accounting": accounting,
        "signals": SIGNALS, "tenants": TENANTS, "classes": {"stored": records},
        "route_hits": {}, "lost_replies": None, "max_copies": 1, "drained": True,
        "hold_ns": 0, "sink_starts": 1, "observer_segments": ("clean",),
        "failpoint": None, "sentinel": None, "claims": claims,
        "script": "plain", "routes": {}, "intake": {}, "refusals": {},
        "stalled": (), "progressed": (), "duplicates": 0,
    }
    built.update(changes)
    if "selfchecks" not in built:
        extra = ["misreport_tenant"]
        if profile != "shipped" and evidence.release_claim(built):
            extra.append("leak_attempt")
        built["selfchecks"] = tuple(evidence.required_selfchecks(built) + extra)
    return built


def _probe(name, **changes):
    return plan(name, "bench", "probe",
                {"stored_once": set(), "slots_released": {"attempt_sampler"}},
                **changes)


# -- faults -------------------------------------------------------------------

def _pairs(*signals):
    return tuple((t, s) for t in TENANTS for s in signals)


# Stored logs batches of this corpus repeat 11857, 12060, 12829 and 20003 bytes
# (within a few). Per signal log: tenant a holds 6 (80.7 kB, 429 on the 7th),
# then b holds 4 (137.4 kB together, 503 on the next). The exact class counts
# below catch a corpus that no longer fits.
QUOTAS = {"tenant_byte_quota": 90_000, "global_byte_quota": 147_500}
# Batches per send of the outage script: (tenant, signal, batches).
FILL = (("a", "logs", 8), ("b", "logs", 6))
OTHER = (("a", "traces", 4), ("b", "traces", 4))
LIVE = (("a", "logs", 2), ("b", "logs", 2))
# Old logs backlog at or under which every live batch fits both quotas: each
# tenant has then stored two batches and is still behind on the rest.
ROOM_BYTES = {"a": 57_000, "b": 33_000}


def _outage():
    # Acknowledged records: logs 6 and 4 batches filled, 2 and 2 live; traces
    # 4 and 4.
    stored = (6 + 4 + 2 + 2 + 4 + 4) * BATCH
    return plan(
        "outage", "bench", "legacy", {"recovered": set()}, script="outage",
        intake=dict(QUOTAS), classes={"stored": stored},
        routes={"down": "* logs * always 503",
                "slow": "* logs * always delay:300"},
        route_hits={"down": None, "slow": None},
        refusals={("a", "logs"): 429, ("b", "logs"): 503},
        stalled=_pairs("logs"), progressed=_pairs("traces"))


def _isolation():
    return plan(
        "isolation", "shipped", "legacy", {"isolated": set()},
        script="isolation", routes={"afail": "a * * always 503"},
        route_hits={"afail": None},
        stalled=tuple(("a", s) for s in SIGNALS),
        progressed=tuple(("b", s) for s in SIGNALS))


def _lost_reply(profile, accounting):
    claims = ({"duplicate_same_id": set()} if accounting == "legacy" else
              {"no_duplicate": set(), "slots_released": {"attempt_sampler"}})
    shipped = accounting == "legacy"
    return plan(
        "lost-reply-%s" % ("shipped" if shipped else "probe"), profile,
        accounting, claims,
        routes={"droplog": "a logs 1-5 first:1 commit_then_drop_reply",
                "droptr": "b traces 1-5 first:1 commit_then_drop_reply"},
        route_hits={"droplog": 1, "droptr": 1}, lost_replies=2,
        max_copies=2 if shipped else 1,
        duplicates=2 * BATCH if shipped else 0)


def _faultless(plan_):
    """The same expectations with no fault injected: it must be rejected."""
    return dict(plan_, name="no-" + plan_["name"], routes={}, intake={})


FAULTS = {
    "outage": [_outage()],
    "isolation": [_isolation()],
    "lost-reply": [_lost_reply("shipped", "legacy"),
                   _lost_reply("bench", "probe")],
}


SCENARIOS = {
    "runner-baseline": [
        _probe("runner-baseline-bench"),
        plan("runner-baseline-shipped", "shipped", "legacy",
             {"stored_once": set()}),
    ],
    # Declares a route hit that never happens: the checker must reject it.
    "planted-invalid": [_probe("planted-invalid", route_hits={"never": 1})],
    # A lost reply plus a SIGKILL: no evidence could judge it.
    "planted-unsupported": [_probe(
        "planted-unsupported", route_hits={"drop": 1}, lost_replies=1,
        observer_segments=("sigkill", "clean"))],
    **FAULTS,
    **{"planted-no-" + name: [_faultless(p) for p in plans]
       for name, plans in FAULTS.items()},
}
# Negative controls of the checker: run by name, never part of `all`.
PLANTED = tuple(n for n in SCENARIOS if n.startswith("planted-"))


def select(names):
    """The named scenarios, each once. `all` is every one that is not planted."""
    chosen = []
    for name in names:
        chosen += [n for n in SCENARIOS if n not in PLANTED] if name == "all" else [name]
    return list(dict.fromkeys(chosen))


def expect_for(plan_):
    """All ten oracle keys, so nothing falls back to an oracle default."""
    requires = ["samples", "tenant_ids", "routes"]
    if plan_["profile"] != "shipped":
        requires.append("attempt_samples")
    if plan_["lost_replies"] is not None:
        requires.append("consumer")
    declared = {k: plan_[k] for k in (
        "accounting", "classes", "drained", "hold_ns", "lost_replies",
        "max_copies", "route_hits", "sink_starts")}
    declared["intake_refusals"] = bool(plan_["refusals"])
    return dict(copy.deepcopy(declared), registry=True, requires=requires)


# -- verdicts -----------------------------------------------------------------

def worst(statuses):
    return min((s if s in ORDER else "error" for s in statuses), key=ORDER.index,
               default="error")


def exit_code(trials):
    """0 only when at least one trial exists and every claim of each passed; 3
    when the only thing short of that is an unsupported claim; else 1."""
    statuses = [t["status"] for t in trials]
    statuses += [c["status"] for t in trials for c in t["claims"]]
    if (not trials or any(not t["claims"] for t in trials)
            or any(s not in ("pass", "unsupported") for s in statuses)):
        return 1
    return 3 if "unsupported" in statuses else 0


def claim_rows(plan_, status, reasons):
    rows = []
    for name, needs in sorted(plan_.get("claims", {}).items()):
        missing = sorted(UNAVAILABLE[plan_["profile"], n] for n in needs
                         if (plan_["profile"], n) in UNAVAILABLE)
        rows.append({"name": name,
                     "status": worst([status] + ["unsupported"] * bool(missing)),
                     "reasons": missing + reasons})
    return rows


# -- self-check ---------------------------------------------------------------

def drop_delivery(rows):
    """Remove every delivery of one acknowledged record, from a batch that lost
    no reply: dropping a lost one would disturb that count as well."""
    def batch(row):
        return str(row["record_id"] or "").partition("-")[0]

    unreplied = {batch(d) for d in rows["deliveries"] if d["replied_ns"] is None}
    acked = {(line["tenant"], line["signal"], seq)
             for line in rows["ledger"]
             if line.get("kind") == "result" and line.get("http_status") == 200
             for seq in range(line["first_seq"], line["last_seq"] + 1)}
    for first in rows["deliveries"]:
        record = (first["tenant"], first["signal"], first["seq"])
        if record not in acked or batch(first) in unreplied:
            continue
        rows["deliveries"] = [d for d in rows["deliveries"]
                              if (d["tenant"], d["signal"], d["seq"]) != record]
        return True
    return False


def misreport_tenant(rows):
    """One status sample answers for a tenant that does not exist."""
    if not rows.get("samples"):
        return False
    rows["samples"][0]["reported_tenant"] = max(rows["tenant_ids"].values()) + 1
    return True


def swap_tenants(rows):
    """Two known tenants' status samples answer for each other."""
    known = set(rows.get("tenant_ids", {}).values())
    samples = rows.get("samples") or []
    for first in samples:
        for other in samples:
            one, two = first["reported_tenant"], other["reported_tenant"]
            if first["tenant"] != other["tenant"] and one != two and {one, two} <= known:
                first["reported_tenant"], other["reported_tenant"] = two, one
                return True
    return False


def release_early(rows):
    """One sampled release now comes before its attempt's end."""
    samples = sorted(rows.get("attempt_samples") or (), key=lambda s: s["t_ns"])
    arrivals = sorted(rows["arrivals"], key=lambda a: a["received_ns"])
    batch_of = {a["attempt"]: a["batch"] for a in arrivals}
    # Only the last attempt of a batch: a later one would then overlap it too.
    last = {a["batch"]: a["attempt"] for a in arrivals}
    attempts = {a["id"]: a for a in rows["attempts"]}
    for before, after in zip(samples, samples[1:]):
        for ident in sorted(set(before["attempts"]) - set(after["attempts"])):
            if ident in attempts and last.get(batch_of.get(ident)) == ident:
                attempts[ident]["terminal_ns"] = after["t_ns"] + 1
                return True
    return False


def leak_attempt(rows):
    """An attempt is still outstanding in the last sample."""
    samples = rows.get("attempt_samples")
    if not samples or not rows["attempts"]:
        return False
    samples.append({"t_ns": max(s["t_ns"] for s in samples) + 1,
                    "attempts": [rows["attempts"][0]["id"]]})
    return True


MUTATIONS = {
    "drop_delivery": (drop_delivery, ["acked_missing"]),
    "misreport_tenant": (misreport_tenant, ["tenant_mismatch"]),
    "swap_tenants": (swap_tenants, ["tenant_mismatch"]),
    "leak_attempt": (leak_attempt, ["capacity_not_returned"]),
    "release_early": (release_early, ["released_before_evidence"]),
}
assert tuple(MUTATIONS) == evidence.SELFCHECKS


def selfcheck(names, rows, expect):
    """Each named edit of passing evidence must be a `fail` with its exact set."""
    results = []
    for name in names:
        edit, want = MUTATIONS[name]
        edited = copy.deepcopy(rows)
        applied = edit(edited)
        verdict = oracle.judge(edited, expect) if applied else None
        results.append({
            "mutation": name, "want": want,
            "got": verdict["violations"] if applied else None,
            "ok": applied and verdict["status"] == "fail"
            and verdict["violations"] == want and not verdict["invalid"]})
    return results


def assess(plan_, facts):
    """Contract, then oracle, then self-check, then claims. Pure."""
    reasons, detail = evidence.check(plan_, facts)
    expect = expect_for(plan_)
    verdict = oracle.judge(facts["oracle"], expect)
    if (plan_["drained"] and not facts["status"]["drained"]
            and verdict["status"] == "pass"):
        reasons = sorted(reasons + ["drain_unconfirmed"])
    checks = []
    if not reasons and verdict["status"] == "pass":
        checks = selfcheck(plan_["selfchecks"], facts["oracle"], expect)
        failed = [c["mutation"] for c in checks if not c["ok"]]
        if failed:
            reasons, detail = ["selfcheck"], {"selfcheck": failed}
    status = "invalid" if reasons else verdict["status"]
    claims = claim_rows(plan_, status,
                        reasons + verdict["invalid"] + verdict["violations"])
    return {"status": worst([status] + [c["status"] for c in claims]),
            "claims": claims,
            "contract": {"invalid": reasons, "detail": detail},
            "oracle": verdict, "selfcheck": checks, "expect": expect}


# -- processes ----------------------------------------------------------------

class Deadline:
    def __init__(self, seconds):
        self.end = time.monotonic() + seconds

    def left(self):
        left = self.end - time.monotonic()
        if left <= 0:
            raise evidence.Invalid("deadline", "the trial deadline passed")
        return left


def redact(argv):
    """The argument list without the value of any `--token`."""
    kept, secret = [], False
    for arg in map(str, argv):
        kept.append("<removed>" if secret else arg)
        secret = arg == "--token"
    return kept


class Processes:
    """Every process of one trial, each an owned `rig.Child` with a planned
    exit code."""

    def __init__(self, rig, directory):
        self.rig, self.directory = rig, directory
        self.spawned = []

    def start(self, name, argv, env, planned):
        log = self.directory / ("%s.log" % name)
        child = self.rig.Child(name, [str(a) for a in argv], env, self.directory, log)
        entry = {"name": name, "pid": child.proc.pid, "planned_exit": planned,
                 "argv": redact(argv), "signalled_ns": None, "stopped_ns": None}
        self.spawned.append((child, entry))
        return child

    def entry(self, child):
        return next(e for c, e in self.spawned if c is child)

    def signalled(self, child):
        """Note when the runner asked a process to stop."""
        self.entry(child)["signalled_ns"] = time.time_ns()

    def record(self, child):
        """The entry of one process as it stands now."""
        entry = self.entry(child)
        code = child.proc.poll()
        if code is not None and entry["stopped_ns"] is None:
            entry["stopped_ns"] = time.time_ns()
        entry.update(exit=code, closed=code is not None,
                     planned=code == entry["planned_exit"])
        if code is not None:
            entry.update(log_sha256=evidence.sha256_file(child.log),
                         log_bytes=os.path.getsize(child.log))
        return dict(entry)

    def run(self, name, argv, env, deadline):
        """Start a short process and wait for it to exit 0."""
        child = self.start(name, argv, env, 0)
        try:
            child.proc.wait(timeout=deadline.left())
        except subprocess.TimeoutExpired:
            raise evidence.Invalid("deadline", "%s did not finish" % name)
        record = self.record(child)
        if record["exit"] != 0:
            raise evidence.Invalid("capture_incomplete",
                                   "%s exited %s" % (name, record["exit"]))

    def records(self):
        return [self.record(child) for child, _ in self.spawned]

    def stop_all(self):
        for child, _ in self.spawned:
            child.stop()


def until(ready, child, what, deadline):
    end = time.monotonic() + min(READY_S, deadline.left())
    while time.monotonic() < end:
        if not child.alive():
            raise RuntimeError("%s exited before %s" % (child.name, what))
        try:
            if ready():
                return
        except (OSError, ValueError):
            pass
        time.sleep(0.05)
    deadline.left()
    raise RuntimeError("timed out waiting for " + what)


class Poller(threading.Thread):
    """One thread reading every tenant's status, and one more round on stop."""

    def __init__(self, rig, port, tokens):
        super().__init__(daemon=True)
        self.rig, self.port, self.tokens = rig, port, tokens
        self.stopping = threading.Event()
        self.rows, self.errors, self.latest = [], [], {}

    def round(self):
        for tenant, token in self.tokens.items():
            start = time.time_ns()
            try:
                status, body = self.rig.http_json(self.port, "GET", "/v1/status", token)
                if status != 200:
                    raise ValueError("status %s" % status)
                reply, end = json.loads(body), time.time_ns()
                for wire, signal_ in evidence.SIGNAL_OF.items():
                    got = reply["signals"][wire]
                    row = {"tenant": tenant, "signal": signal_, "start_ns": start,
                           "end_ns": end, "reported_tenant": reply["tenant"]}
                    row.update((k, got[k]) for k in (
                        "committed", "indexed", "completeness", "faulted",
                        "attempts_outstanding", "backlog_bytes"))
                    self.rows.append(row)
                    self.latest[tenant, signal_] = row
            except Exception as e:  # noqa: BLE001 - every failure is evidence
                self.errors.append({"t_ns": start, "kind": type(e).__name__})

    def run(self):
        while not self.stopping.is_set():
            self.round()
            self.stopping.wait(POLL_S)
        self.round()

    def finish(self):
        self.stopping.set()
        if self.is_alive():
            self.join(timeout=30)


def drained(latest, acked, probe):
    """Every pair's positions reached its acknowledged batches, and in probe
    mode nothing is outstanding."""
    for pair, batches in acked.items():
        row = latest.get(pair)
        if (row is None or row["committed"] != batches or row["indexed"] != batches
                or (probe and row["attempts_outstanding"] != 0)):
            return False
    return True


# -- lifecycle ----------------------------------------------------------------

def quiet(ask, may_be_working, deadline):
    """The sink's `arrivals` and `counts`, once two reads of them agree. Where
    work may still be running, its attempt deadline passes first."""
    if may_be_working:
        wait = evidence.LIMITS["max_handle_ms"] / 1000 + 1
        if wait >= deadline.left():
            raise evidence.Invalid("deadline", "no time to wait for the sink")
        time.sleep(wait)
    first = (ask("arrivals"), ask("counts"))
    time.sleep(QUIET_S)
    second = (ask("arrivals"), ask("counts"))
    if second != first:
        raise evidence.Invalid("not_quiescent", "the sink is still changing")
    return second


def require_counted(rows, counts):
    """The captured rows are those the sink had counted when it was last read."""
    if len(rows) != counts.get("committed"):
        raise evidence.Invalid("not_quiescent", "rows moved after the last count")


def load_verdict(path):
    try:
        return json.loads(evidence.read_bounded(path, evidence.LIMITS["events_bytes"]))
    except ValueError:
        raise evidence.Invalid("evidence_unreadable", "the verdict is not JSON")


def _write_private(path, text):
    fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(text)


def _environment():
    """The parent's environment without any `OBSERVE_*` setting."""
    return {k: v for k, v in os.environ.items() if not k.startswith("OBSERVE_")}


def drive(context, plan_, trial_dir, processes, deadline, out):
    """Run one plan to its end and load its evidence. `out` collects what the
    result keeps even when this raises."""
    rig, binaries, seed = context["rig"], context["binaries"], context["seed"]
    probe = plan_["accounting"] == "probe"
    shipped = plan_["profile"] == "shipped"
    run_id, env = out["run_id"], _environment()
    state, sink_dir = trial_dir / "state", trial_dir / "sink"
    sink_dir.mkdir(mode=0o700)
    sink_db = sink_dir / "sink.db"
    obs_port, sink_port, ctrl_port = rig.free_ports(3)
    arm_b = rig.ArmB(binaries["observe"], binaries["bin"])
    clock = [[time.time_ns(), time.monotonic_ns()]]

    def ask(command):
        return json.loads(rig.control(ctrl_port, command))

    processes.run("init", [binaries["observe"], "init", state], env, deadline)
    sink = processes.start("sink", [
        binaries["bin"], "sink", "--db", sink_db,
        "--listen", "127.0.0.1:%s" % sink_port,
        "--control", "127.0.0.1:%s" % ctrl_port, "--mode", "ok", "--run", run_id,
        "--trust-stamps", "--attempt-registry", "--max-handle-ms",
        evidence.LIMITS["max_handle_ms"], "--routes", "--arrivals"], env, -9)
    until(lambda: "SINK_READY " in evidence.read_text(sink.log), sink,
          "sink ready", deadline)
    hello = ask("hello")["registry"]

    events_path = trial_dir / "events.jsonl"
    urls = {s: "http://127.0.0.1:%s/v1/%s" % (sink_port, s) for s in SIGNALS}
    if shipped:
        serve_env = dict(env, OBSERVE_LISTEN="127.0.0.1:%s" % obs_port,
                         OBSERVE_SINK_LOGS=urls["logs"],
                         OBSERVE_SINK_SPANS=urls["traces"],
                         OBSERVE_SYNTHETIC_SPANS="1", OBSERVE_NO_REDACT="1",
                         OBSERVE_STAMP_IDENTITY="1")
        argv = [binaries["observe"], "serve", state]
    else:
        consumers = {}
        for name in plan_["signals"]:
            consumers[name] = {"url": urls[name], "stamp_identity": True}
            if probe:
                consumers[name]["probe"] = "127.0.0.1:%s" % ctrl_port
        if plan_["script"] == "outage":
            # A short ceiling, so the drain resumes soon after the sink does.
            for consumer in consumers.values():
                consumer["backoff_max_ms"] = 200
        config = trial_dir / "driver.json"
        _write_private(config, json.dumps({
            "intake": dict(plan_["intake"], synthetic_spans=True,
                           no_redact=True),
            "consumers": consumers, "attempt_sampler_ms": 5}))
        serve_env = env
        argv = [binaries["driver"], "serve", "--dir", state, "--listen",
                "127.0.0.1:%s" % obs_port, "--config", config, "--events", events_path]
    observer = processes.start("observe", argv, serve_env, 0)
    until(lambda: "LISTENING " in evidence.read_text(observer.log), observer,
          "Observer ready", deadline)

    out["secrets"].append((state / "bootstrap.token").read_text().strip())
    owner, creds = arm_b.provision(obs_port, state, plan_["tenants"])
    out["secrets"] += [owner] + [token for token, _ in creds.values()]

    tokens = {t: creds[t][0] for t in plan_["tenants"]}
    poller = Poller(rig, obs_port, tokens)
    ledgers, acked, marks, removed = [], {}, {}, []
    next_seq = {}

    def send(tenant, name, batches):
        """One generator run, one request at a time, so each batch's
        `tenant_seq` is known."""
        ledger = trial_dir / ("ledger-%s-%s-%s.jsonl" % (tenant, name, len(ledgers)))
        first = next_seq.get((tenant, name), 1)
        next_seq[tenant, name] = first + batches * BATCH
        processes.run("gen-%s-%s-%s" % (tenant, name, len(ledgers)), [
            binaries["bin"], "gen", "--run", run_id, "--seed", seed,
            "--arm", "b", "--tenant", tenant, "--signal", name,
            "--records", batches * BATCH, "--batch", BATCH, "--first-seq", first,
            "--endpoint", "http://127.0.0.1:%s" % obs_port,
            "--ledger", ledger, "--concurrency", "1", "--gzip=true",
            "--token", tokens[tenant]], env, deadline)
        ledgers.append(ledger)
        acked[tenant, name] = acked.get((tenant, name), 0) + sum(
            line.get("kind") == "result" and line.get("http_status") == 200
            for line in evidence.jsonl(ledger))

    def add_route(name):
        if name in plan_["routes"]:
            reply = rig.control(ctrl_port, "route add %s %s" % (name, plan_["routes"][name]))
            if reply != "route=added %s" % name:
                raise RuntimeError("route add: " + reply)

    def del_route(name):
        if name in plan_["routes"]:
            removed.append({"routes": [ask("route del %s" % name)]})

    def wait(ready, seconds=10):
        """Wait for the fault to show. It not showing is judged, not raised."""
        end = time.monotonic() + min(seconds, deadline.left())
        while time.monotonic() < end and observer.alive() and sink.alive():
            if ready(dict(poller.latest)):
                return
            time.sleep(POLL_S)

    def mark(name):
        reader = Poller(rig, obs_port, tokens)
        reader.round()
        poller.errors += reader.errors
        marks[name] = {pair: dict(row, acked=acked.get(pair, 0))
                       for pair, row in reader.latest.items()}

    def caught_up(latest, pairs):
        return all(p in latest and latest[p]["indexed"] == acked[p] for p in pairs)

    def plain():
        for tenant in plan_["tenants"]:
            for name in plan_["signals"]:
                send(tenant, name, RECORDS // BATCH)

    def isolation():
        add_route("afail")
        plain()
        wait(lambda latest: caught_up(latest, plan_["progressed"]))
        mark("fault")
        del_route("afail")

    def outage():
        add_route("down")
        for step in FILL + OTHER:
            send(*step)
        wait(lambda latest: caught_up(latest, plan_["progressed"]))
        mark("fault")
        # Added behind `down`, so it takes over only once `down` is gone. It
        # keeps a backlog standing while the live batches arrive.
        add_route("slow")
        del_route("down")
        wait(lambda latest: all(
            latest[t, s]["backlog_bytes"] <= ROOM_BYTES[t]
            for t, s in plan_["stalled"]))
        for step in LIVE:
            send(*step)
        mark("live")

    def faulted_plain():
        for name in plan_["routes"]:
            add_route(name)
        plain()

    try:
        poller.start()
        {"plain": faulted_plain, "isolation": isolation,
         "outage": outage}[plan_["script"]]()
        end = time.monotonic() + min(DRAIN_S, deadline.left())
        is_drained = False
        while observer.alive() and sink.alive() and time.monotonic() < end:
            is_drained = drained(dict(poller.latest), acked, probe)
            if is_drained:
                break
            time.sleep(POLL_S)
        drain_ns = time.time_ns()
    finally:
        poller.finish()
        _write_private(trial_dir / "samples.jsonl",
                       "".join(json.dumps(r, sort_keys=True) + "\n" for r in poller.rows))

    # Stop Observer only after the sampler, and require it to stop by itself.
    if observer.alive():
        processes.signalled(observer)
        observer.proc.send_signal(signal.SIGTERM)
        try:
            observer.proc.wait(timeout=min(evidence.LIMITS["stop_s"], deadline.left()))
        except subprocess.TimeoutExpired:
            observer.stop()
    observer_record = processes.record(observer)

    arrival_status, counts = quiet(
        ask, not is_drained or plan_["lost_replies"] is not None, deadline)
    routes = evidence.sum_routes(removed + [ask("routes")])
    processes.signalled(sink)
    sink.stop()
    sink_record = processes.record(sink)
    clock.append([time.time_ns(), time.monotonic_ns()])

    sink_manifest = evidence.capture(
        sink_record, [sink_db], [str(sink_db.resolve()) + ".attempt-registry.lock"],
        trial_dir / "capture" / "sink")
    observe_manifest = evidence.capture(
        observer_record,
        [state / "logs.sqlite", state / "spans.sqlite", state / "authority.sqlite"],
        [state / n for n in ("server.lock", "logs.sqlite.lock", "spans.sqlite.lock")],
        trial_dir / "capture" / "observe")
    out["captures"] += [{"manifest": str(path), "sha256": sha}
                        for path, sha in (sink_manifest, observe_manifest)]
    clones = trial_dir / "clones"

    verdict_path = trial_dir / "verdict.json"
    existed = os.path.lexists(str(verdict_path))
    with evidence.clone(*sink_manifest, "sink.db", clones) as copied:
        argv = [binaries["bin"], "reconcile", "--seed", seed, "--arm", ARM,
                "--run", run_id, "--db", copied, "--output", verdict_path]
        for ledger in ledgers:
            argv += ["--ledger", ledger]
        out["reconcile_inputs"] = {
            "sink_capture_sha256": sink_manifest[1],
            "sink_db_sha256": evidence.sha256_file(copied),
            "ledger_sha256": {p.name: evidence.sha256_file(p) for p in ledgers}}
        if not existed:
            processes.run("reconcile", argv, env, deadline)
    verdict = out["verdict"] = load_verdict(verdict_path)

    sink_rows = evidence.inspect(*sink_manifest, "sink.db", "wal",
                                 evidence.sink_tables, clones)
    require_counted(sink_rows["deliveries"], counts)
    # The authority database keeps SQLite's default rollback journal.
    ids = evidence.inspect(*observe_manifest, "authority.sqlite", "delete",
                           evidence.tenant_ids, clones)
    logs, log_rows = {}, []
    for wire, name in evidence.SIGNAL_OF.items():
        table = evidence.inspect(
            *observe_manifest, "%s.sqlite" % wire, "wal",
            lambda conn, name=name: evidence.log_tables(conn, name, ids), clones)
        log_rows += table.pop("rows")
        logs[name] = table

    events = None if shipped else evidence.jsonl(events_path)
    sink_text = evidence.read_text(sink.log)
    observers = [{"exit": observer_record["exit"],
                  "log": evidence.read_text(observer.log), "events": events}]
    rows = {
        "ledger": evidence.load_ledger(ledgers),
        "arrivals": sink_rows["arrivals"], "arrival_status": arrival_status,
        "sink_log": sink_text, "deliveries": sink_rows["deliveries"],
        "rejections": sink_rows["rejections"], "attempts": sink_rows["attempts"],
        "routes": routes, "log": log_rows, "reconcile": verdict, "clock": clock,
        "samples": evidence.merge_samples(poller.rows), "tenant_ids": ids,
    }
    if not shipped:
        rows["attempt_samples"] = [
            {"t_ns": e["t_ns"], "attempts": e["attempts"]}
            for e in events if e.get("event") == "attempts"]
        out["observed"] = {"attempts_sampled": len(
            {i for s in rows["attempt_samples"] for i in s["attempts"]})}
    consumer = evidence.consumer_evidence(plan_, observers)
    if consumer is not None:
        rows["consumer"] = consumer
    return {
        "oracle": rows,
        "processes": processes.records(),
        "sinks": [{"log": sink_text, "counts": counts, "hello": hello}],
        "sink_registry": sink_rows["registry"], "logs": logs,
        "observers": observers,
        "status": {"errors": len(poller.errors), "drained": is_drained,
                   "drain_ns": drain_ns},
        "reconcile": {"seed": seed, "run": run_id, "arm": ARM,
                      "output_existed": existed},
        "marks": marks,
    }


def _tree(root, skip):
    for path in sorted(root.rglob("*")):
        if skip not in path.parents and path.is_file() and not path.is_symlink():
            yield path


def scrub(value, secrets_):
    """`value` with every secret string removed."""
    if isinstance(value, str):
        for secret in filter(None, secrets_):
            value = value.replace(secret, "<removed>")
        return value
    if isinstance(value, dict):
        return {scrub(k, secrets_): scrub(v, secrets_) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [scrub(v, secrets_) for v in value]
    return value


def leaked(trial_dir, secrets_):
    """Files outside `state/` that hold one of the trial's credentials."""
    needles = [s.encode() for s in secrets_ if s]
    found = []
    for path in _tree(trial_dir, trial_dir / "state"):
        data = path.read_bytes()
        if any(n in data for n in needles):
            found.append(path.name)
    return found


def _unjudged(status, reasons, detail=None):
    return {"status": status, "contract": {"invalid": [], "detail": detail or {}},
            "oracle": None, "selfcheck": [], "expect": {}, "reasons": reasons}


def run_trial(context, scenario, plan_):
    """One plan, from refusal to verdict. It never raises on a trial's own
    failure: that is its status."""
    out = {"run_id": "s-%s-%s" % (context["seed"], secrets.token_hex(4)),
           "secrets": [], "captures": [], "observed": {}, "verdict": {},
           "reconcile_inputs": {}}
    trial_dir, processes, records = None, None, []
    problems = evidence.check_plan(plan_)
    if problems:
        # Nothing in a malformed plan is trusted, its claims included.
        judged = _unjudged("invalid", ["bad_plan"], {"bad_plan": problems})
        judged["contract"]["invalid"] = ["bad_plan"]
        judged["claims"] = []
    elif evidence.refusals(plan_):
        judged = _unjudged("unsupported", evidence.refusals(plan_))
    else:
        try:
            limits = evidence.LIMITS
            records_planned = RECORDS * len(plan_["tenants"]) * len(plan_["signals"])
            if records_planned > limits["records"]:
                raise evidence.Invalid("resource_cap", "too many records")
            if shutil.disk_usage(str(context["out"])).free < limits["free_bytes"]:
                raise evidence.Invalid("resource_cap", "not enough free disk")
            trial_dir = Path(tempfile.mkdtemp(prefix="p1s-%s-" % plan_["name"],
                                              dir=str(context["out"])))
            processes = Processes(context["rig"], trial_dir)
            facts = drive(context, plan_, trial_dir, processes,
                          Deadline(limits["trial_s"]), out)
            judged = assess(plan_, facts)
            size = sum(p.stat().st_size for p in _tree(trial_dir, trial_dir / "clones"))
            if size > limits["trial_bytes"]:
                raise evidence.Invalid("resource_cap", "trial directory is %s" % size)
        except evidence.Invalid as e:
            judged = _unjudged("invalid", [e.reason], {e.reason: [e.detail]})
            judged["contract"]["invalid"] = [e.reason]
        except Exception as e:  # noqa: BLE001 - a broken trial is a result
            judged = _unjudged("error", ["error"], {"error": [repr(e)]})
        finally:
            if processes:
                processes.stop_all()
                records = processes.records()
            if trial_dir:
                shutil.rmtree(str(trial_dir / "clones"), ignore_errors=True)
        if trial_dir:
            holding = leaked(trial_dir, out["secrets"])
            if holding:
                judged["status"] = worst([judged["status"], "invalid"])
                judged["contract"]["invalid"] = sorted(
                    set(judged["contract"]["invalid"]) | {"secret_leak"})
                judged["contract"]["detail"]["secret_leak"] = holding
                judged.pop("claims", None)
                judged["reasons"] = ["secret_leak"]

    claims = judged.get("claims")
    if claims is None:
        claims = claim_rows(plan_, judged["status"], judged.get("reasons", []))
    status = judged["status"]
    removed = []
    if status == "pass" and trial_dir:
        # `state/` holds the bootstrap ticket and the authority database.
        shutil.rmtree(str(trial_dir / "state"), ignore_errors=True)
        (trial_dir / "capture" / "observe" / "authority.sqlite").unlink(
            missing_ok=True)
        removed = ["state/", "capture/observe/authority.sqlite"]
    verdict = out["verdict"]
    profile = plan_.get("profile")
    trial = {
        "trial": "%s/%s" % (scenario, profile), "scenario": scenario,
        "profile": profile, "run_id": out["run_id"],
        "dir": str(trial_dir) if trial_dir else None,
        "ok": status == "pass",
        "clean": bool(verdict) and context["rig"].ArmB.clean(verdict),
        "status": status, "claims": claims, "contract": judged["contract"],
        "oracle": judged["oracle"], "selfcheck": judged["selfcheck"],
        "captures": out["captures"], "removed": removed,
        "processes": records, "expect": judged["expect"],
        "reconcile_inputs": out["reconcile_inputs"], "observed": out["observed"],
        "limits": dict(evidence.LIMITS), "verdict": verdict,
    }
    return scrub(trial, out["secrets"])


# -- result -------------------------------------------------------------------

def _git(*args):
    try:
        return subprocess.check_output(["git", "-C", str(ROOT)] + list(args),
                                       text=True, stderr=subprocess.DEVNULL).strip()
    except (subprocess.CalledProcessError, OSError):
        return "unknown"


def metadata(binaries):
    return {
        "git_head": _git("rev-parse", "HEAD"), "git_status": _git("status", "--short"),
        "observe_sha256": evidence.sha256_file(binaries["observe"]),
        "p1_bench_sha256": evidence.sha256_file(binaries["bin"]),
        "driver_sha256": evidence.sha256_file(binaries["driver"]),
        "sqlite_version": sqlite3.sqlite_version,
        "limits": dict(evidence.LIMITS),
        "config": {"capture": "full", "redaction": "none",
                   "span_window": "synthetic", "identity": "stamped",
                   "records_per_tenant_signal": RECORDS, "batch": BATCH,
                   "sink": "p1-bench durable SQLite sink with registry"},
    }


def _terminate(signum, frame):
    raise SystemExit(128 + signum)


def write_result(out_dir, seed, meta, trials):
    code = exit_code(trials)
    statuses = [c["status"] for t in trials for c in t["claims"]]
    result = {
        "schema": 2, "mode": "arm-b", "seed": seed, "metadata": meta,
        "failed": code != 0,
        # Every claim reached a verdict, pass or fail.
        "complete": bool(statuses) and set(statuses) <= {"pass", "fail"},
        "exit_code": code, "trials": trials,
    }
    partial = out_dir / "result.json.tmp"
    fd = os.open(str(partial), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(json.dumps(result, indent=2, sort_keys=True) + "\n")
    os.replace(str(partial), str(out_dir / "result.json"))
    return code


def run(args, rig):
    """The scenario path of `run_b.py`. `args` is already validated."""
    previous = signal.signal(signal.SIGTERM, _terminate)
    umask = os.umask(0o077)
    try:
        out_dir = Path(args.out).resolve()
        out_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        binaries = {k: Path(getattr(args, k)).resolve()
                    for k in ("observe", "bin", "driver")}
        context = {"rig": rig, "binaries": binaries, "seed": args.seed,
                   "out": out_dir}
        meta = metadata(binaries)
        trials = []
        for scenario in select(args.scenario):
            for plan_ in SCENARIOS[scenario]:
                trial = run_trial(context, scenario, plan_)
                trials.append(trial)
                reasons = sorted({r for c in trial["claims"] for r in c["reasons"]})
                print("%s: status=%s ok=%s reasons=%s" % (
                    trial["trial"], trial["status"], trial["ok"], reasons), flush=True)
        code = write_result(out_dir, args.seed, meta, trials)
        print("result: %s exit=%s" % (out_dir / "result.json", code))
        sys.stdout.flush()
        return code
    finally:
        os.umask(umask)
        signal.signal(signal.SIGTERM, previous)
