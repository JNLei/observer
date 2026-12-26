#!/usr/bin/env python3
"""P1 I3b arm-B orchestrator.

Runs the end-to-end arm B: authenticated Observer OTLP/HTTP intake -> I2
durable ingest log -> per-signal sink consumer -> the identical I1 durable
SQLite OTLP sink, then reconciles the generator's intent/result ledger against
the sink's committed deliveries. Loopback and synthetic fixtures only.

Trials:
  1. smoke (fidelity): two tenants x {logs, traces, mixed}, full capture, no
     redaction, synthetic span window. Verifies typed fidelity, scope, parentage
     and duplicate detection via a clean reconcile.
  1b. sparse fields: the same for both signals with nonzero dropped counts and
     absent optional fields, then a negative control that edits a copy of the
     sink database and requires the reconcile to flag exactly those records.
  2. blocked-sink: block the sink, ingest (local ACK), SIGKILL the observe
     child, restart it offline, unblock, drain, reconcile clean.
  3. revoke-while-blocked: block the sink, ingest, revoke the credential, then
     unblock; the revoked data is held and never reaches the sink.
"""

import argparse
import contextlib
import hashlib
import json
import os
import sqlite3
from http import client as http_client
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]

# (signal, seq, path under the stored record, value sent, wrong value). Each
# edits tenant a's copy: nonzero counts are lost, absent values are invented.
SPARSE_EDITS = (
    ("logs", 1, ("dropped_attributes_count",), 3, 0),
    ("logs", 2, ("body",), {"empty": True}, {"stringValue": ""}),
    ("logs", 3, ("observed_time_unix_nano",), 0, 1),
    ("logs", 4, ("dropped_attributes_count",), 0, 1),
    ("traces", 1, ("dropped_events_count",), 2, 0),
    ("traces", 2, ("status",), None, {"message": "", "code": 0}),
    ("traces", 5, ("events", 0, "dropped_attributes_count"), 4, 0),
    ("traces", 9, ("links", 0, "dropped_attributes_count"), 5, 0),
    ("traces", 13, ("dropped_links_count",), 1, 0),
    ("traces", 17, ("dropped_attributes_count",), 3, 0),
)


def plant_sparse_errors(sink_db, copy):
    """Copy the sink database and apply SPARSE_EDITS. Returns the edited keys."""
    source, target = sqlite3.connect(str(sink_db)), sqlite3.connect(str(copy))
    keys = []
    try:
        source.backup(target)
        for sig, seq, path, sent, wrong in SPARSE_EDITS:
            where = ("a", sig, seq)
            rows = target.execute("SELECT content FROM deliveries"
                                  " WHERE tenant=? AND signal=? AND seq=?", where).fetchall()
            assert len(rows) == 1, f"one delivery of {where}"
            content = json.loads(rows[0][0])
            node = content["record"]
            for step in path[:-1]:
                node = node[step]
            assert node[path[-1]] == sent, f"{where} {path}: {node[path[-1]]!r}"
            node[path[-1]] = wrong
            target.execute("UPDATE deliveries SET content=?"
                           " WHERE tenant=? AND signal=? AND seq=?",
                           (json.dumps(content),) + where)
            keys.append(f"a/{sig}/{seq}")
        target.commit()
    finally:
        source.close()
        target.close()
    return sorted(keys)


# Any of these findings is a hard (non-clean) verdict.
HARD_FINDINGS = ("acked_missing", "acked_discarded", "rejected_present",
                 "unknown_present", "unknown_absent", "duplicate_deliveries",
                 "corrupt", "missing_parent", "stranded", "foreign_run",
                 "redaction_breach", "record_id_unstable", "a3_transform_mismatch")

OWNED = []          # Child handles we own.
STARTED_PIDS = []   # every PID this run started.


def free_ports(count):
    with contextlib.ExitStack() as stack:
        socks = [stack.enter_context(socket.socket()) for _ in range(count)]
        for s in socks:
            s.bind(("127.0.0.1", 0))
        return [s.getsockname()[1] for s in socks]


def http_json(port, method, path, token, body=None):
    conn = http_client.HTTPConnection("127.0.0.1", port, timeout=6)
    headers = {"Authorization": "Bearer " + token}
    payload = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        payload = body
    try:
        conn.request(method, path, payload, headers)
        r = conn.getresponse()
        data = r.read(2_097_153)
        return r.status, data
    finally:
        conn.close()


def control(port, command, seconds=5):
    with socket.create_connection(("127.0.0.1", port), timeout=seconds) as sock:
        sock.sendall((command + "\n").encode())
        out = b""
        while b"\n" not in out:
            chunk = sock.recv(4096)
            if not chunk:
                break
            out += chunk
        return out.decode(errors="replace").strip()


def wait_for(fn, description, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if fn():
                return
        except (OSError, http_client.HTTPException, KeyError, json.JSONDecodeError):
            pass
        time.sleep(0.1)
    raise RuntimeError("timed out waiting for " + description)


def port_open(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.5):
            return True
    except OSError:
        return False


def digest(path):
    sha = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            sha.update(chunk)
    return sha.hexdigest()


def observe_held(state_dir, signal="logs"):
    """Number of durably held batches in the observe ingest log (v2: the
    legacy I3 hold flag or the authority hold)."""
    db = Path(state_dir) / f"{signal}.sqlite"
    if not db.exists():
        return 0
    conn = sqlite3.connect(str(db))
    try:
        return conn.execute(
            "SELECT COUNT(*) FROM batches WHERE state = 1 OR auth_hold = 1"
        ).fetchone()[0]
    finally:
        conn.close()


def observe_pending(state_dir, signal="logs"):
    """Number of unsettled, unheld batches in the observe ingest log (v2)."""
    db = Path(state_dir) / f"{signal}.sqlite"
    if not db.exists():
        return 0
    conn = sqlite3.connect(str(db))
    try:
        return conn.execute(
            "SELECT COUNT(*) FROM batches WHERE outcome IS NULL AND auth_hold = 0 AND state = 0"
        ).fetchone()[0]
    finally:
        conn.close()


class Child:
    def __init__(self, name, argv, env, log_dir, out_log):
        self.name = name
        self.log = out_log
        with open(out_log, "wb") as f:
            self.proc = subprocess.Popen(
                argv, env=env, cwd=str(log_dir),
                stdout=f, stderr=subprocess.STDOUT)
        STARTED_PIDS.append(self.proc.pid)
        OWNED.append(self)

    def alive(self):
        return self.proc.poll() is None

    def stop(self, sig=signal.SIGKILL):
        if self.proc.poll() is None:
            self.proc.send_signal(sig)
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()


def reap_all():
    for c in OWNED:
        c.stop()


class ArmB:
    def __init__(self, observe, p1):
        self.observe = str(observe)
        self.p1 = str(p1)

    # -- provisioning --------------------------------------------------------

    def init_state(self, state_dir):
        subprocess.run([self.observe, "init", str(state_dir)], check=True,
                       stdout=subprocess.DEVNULL)

    def start_serve(self, state_dir, port, sink_port, log_dir, out_log, synth=True, no_redact=True,
                    stamp=True):
        env = dict(os.environ)
        env["OBSERVE_LISTEN"] = f"127.0.0.1:{port}"
        env["OBSERVE_SINK_LOGS"] = f"http://127.0.0.1:{sink_port}/v1/logs"
        env["OBSERVE_SINK_SPANS"] = f"http://127.0.0.1:{sink_port}/v1/traces"
        if synth:
            env["OBSERVE_SYNTHETIC_SPANS"] = "1"
        if no_redact:
            env["OBSERVE_NO_REDACT"] = "1"
        if stamp:
            # Arm-B identity: stamp authority-derived tenant + batch/ordinal IDs.
            env["OBSERVE_STAMP_IDENTITY"] = "1"
        return Child("observe", [self.observe, "serve", str(state_dir)], env, log_dir, out_log)

    def provision(self, port, state_dir, tenants):
        ticket = (state_dir / "bootstrap.token").read_text().strip()
        _, body = http_json(port, "POST", "/api/v1/bootstrap", ticket)
        owner = json.loads(body)["token"]
        creds = {}
        for t in tenants:
            status, _ = http_json(port, "POST", "/api/v1/tenants", owner,
                                  json.dumps({"tenant": t, "capture": "full"}))
            assert status == 201, f"create tenant {t}: {status}"
            status, body = http_json(port, "POST", f"/api/v1/tenants/{t}/credentials", owner,
                                     json.dumps({"service": "svc",
                                                 "permissions": ["ingest_logs", "ingest_spans"]}))
            assert status == 201, f"issue credential {t}: {status}"
            cred = json.loads(body)
            creds[t] = (cred["token"], cred["id"])
        return owner, creds

    def start_sink(self, sink_db, sink_port, ctrl_port, mode, run_id, log_dir, out_log):
        argv = [self.p1, "sink", "--db", str(sink_db), "--listen", f"127.0.0.1:{sink_port}",
                "--control", f"127.0.0.1:{ctrl_port}", "--mode", mode, "--run", run_id,
                "--trust-stamps"]
        return Child("sink", argv, dict(os.environ), log_dir, out_log)

    # -- generator + reconcile ----------------------------------------------

    def run_gen(self, run_id, seed, tenant, signal, records, batch, port, ledger, token,
                corpus=()):
        argv = [self.p1, "gen", "--run", run_id, "--seed", str(seed), "--arm", "b",
                "--tenant", tenant, "--signal", signal, "--records", str(records),
                "--batch", str(batch), "--endpoint", f"http://127.0.0.1:{port}",
                "--ledger", str(ledger), "--concurrency", "4", "--gzip=true",
                "--token", token, *corpus]
        subprocess.run(argv, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                       timeout=300)

    def reconcile(self, seed, run_id, ledgers, sink_db, out, arm="b-stamped", corpus=()):
        argv = [self.p1, "reconcile", "--seed", str(seed), "--arm", arm, "--run", run_id,
                "--db", str(sink_db), "--output", str(out), *corpus]
        for l in ledgers:
            argv += ["--ledger", str(l)]
        subprocess.run(argv, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return json.loads(out.read_text())

    def drain(self, ctrl_port, expected_unique, wait_s=120):
        deadline = time.monotonic() + wait_s
        counts = {}
        while time.monotonic() < deadline:
            counts = json.loads(control(ctrl_port, "counts"))
            if counts.get("committed", 0) >= expected_unique:
                break
            time.sleep(0.1)
        return counts

    @staticmethod
    def clean(verdict):
        return all(not verdict.get(k) for k in HARD_FINDINGS)


def run(args):
    ab = ArmB(args.observe, args.bin)
    out_dir = args.out
    out_dir.mkdir(parents=True, exist_ok=True)
    # Metadata only: a disposable (git-less) copy must still run the trials.
    def git_meta():
        try:
            head = subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"],
                                           text=True).strip()
            status = subprocess.check_output(["git", "-C", str(ROOT), "status", "--short"],
                                             text=True)
            return head, status
        except (subprocess.CalledProcessError, FileNotFoundError, OSError):
            return "unknown", "unknown"
    git_head, git_status = git_meta()
    result = {"mode": "arm-b", "seed": args.seed, "records": args.records, "batch": args.batch,
              "metadata": {
                  "git_head": git_head,
                  "git_status": git_status,
                  "observe_sha256": digest(Path(args.observe)),
                  "p1_bench_sha256": digest(Path(args.bin)),
                  "config": {"capture": "full", "redaction": "none (OBSERVE_NO_REDACT)",
                             "span_window": "synthetic (OBSERVE_SYNTHETIC_SPANS)",
                             "identity": "stamped (OBSERVE_STAMP_IDENTITY, sink --trust-stamps, reconcile b-stamped)",
                             "sink": "p1-bench durable SQLite sink, mode per trial"},
              },
              "trials": []}
    failed = False

    def add(name, run):
        result["trials"].append(run)
        print(f"{name}: ok={run.get('ok')} clean={run.get('clean', 'n/a')}", flush=True)

    # --- 1. smoke (fidelity) ------------------------------------------------
    for name, signals, corpus in (("logs", ["logs"], ()), ("traces", ["traces"], ()),
                                  ("mixed", ["logs", "traces"], ()),
                                  ("sparse", ["logs", "traces"], ("--sparse-fields=true",))):
        trial_dir = Path(tempfile.mkdtemp(prefix=f"p1b-{name}-", dir=out_dir))
        run_id = f"b-{args.seed}-{secrets.token_hex(4)}"
        state_dir = trial_dir / "state"
        sink_db = trial_dir / "sink.db"
        ports = free_ports(2)  # observe, sink; + control
        obs_port, sink_port = ports
        ctrl_port = free_ports(1)[0]
        run = {"trial": "sparse-fields" if corpus else "smoke", "signals": signals, "run_id": run_id, "dir": str(trial_dir)}
        sink = observe = None
        ledgers = []
        try:
            ab.init_state(state_dir)
            sink = ab.start_sink(sink_db, sink_port, ctrl_port, "ok", run_id, trial_dir,
                                 trial_dir / "sink.log")
            wait_for(lambda: sink.alive() and control(ctrl_port, "version") != "", "sink ready")
            observe = ab.start_serve(state_dir, obs_port, sink_port, trial_dir,
                                     trial_dir / "observe.log")
            wait_for(lambda: observe.alive() and port_open(obs_port), "observe ready")
            owner, creds = ab.provision(obs_port, state_dir, ("a", "b"))
            for t in ("a", "b"):
                for sig in signals:
                    ledger = trial_dir / f"ledger-{t}-{sig}.jsonl"
                    ab.run_gen(run_id, args.seed, t, sig, args.records, args.batch,
                               obs_port, ledger, creds[t][0], corpus=corpus)
                    ledgers.append(ledger)
            expected = args.records * 2 * len(signals)
            counts = ab.drain(ctrl_port, expected)
            verdict = ab.reconcile(args.seed, run_id, ledgers, sink_db,
                                   trial_dir / "verdict.json", corpus=corpus)
            clean = ab.clean(verdict)
            ok = clean and verdict["unique_delivered_count"] == expected \
                and verdict["ledger_outcomes"].get("success", 0) > 0
            if corpus:
                copy = trial_dir / "sink-planted.db"
                planted = plant_sparse_errors(sink_db, copy)
                caught = ab.reconcile(args.seed, run_id, ledgers, copy,
                                      trial_dir / "verdict-planted.json",
                                      corpus=corpus)["corrupt"]
                run.update(planted=planted, planted_flagged=sorted(caught))
                ok = ok and sorted(caught) == planted
            run.update(ok=ok, clean=clean, verdict=verdict, sink_counts=counts)
            if not ok:
                failed = True
        except Exception as exc:  # noqa: BLE001
            failed = True
            run["error"] = repr(exc)
        finally:
            if observe:
                observe.stop()
            if sink:
                sink.stop()
        add(f"smoke/{name}", run)

    # --- 2. blocked-sink: local ACK, kill, restart offline, drain -----------
    trial_dir = Path(tempfile.mkdtemp(prefix="p1b-blocked-", dir=out_dir))
    run_id = f"b-{args.seed}-{secrets.token_hex(4)}"
    state_dir = trial_dir / "state"
    sink_db = trial_dir / "sink.db"
    obs_port, sink_port = free_ports(2)
    ctrl_port = free_ports(1)[0]
    run = {"trial": "blocked-sink", "run_id": run_id, "dir": str(trial_dir)}
    sink = observe = None
    ledgers = []
    try:
        ab.init_state(state_dir)
        sink = ab.start_sink(sink_db, sink_port, ctrl_port, "ok", run_id, trial_dir,
                             trial_dir / "sink.log")
        wait_for(lambda: sink.alive() and control(ctrl_port, "version") != "", "sink ready")
        observe = ab.start_serve(state_dir, obs_port, sink_port, trial_dir, trial_dir / "observe.log")
        wait_for(lambda: observe.alive() and port_open(obs_port), "observe ready")
        owner, creds = ab.provision(obs_port, state_dir, ("a",))
        # Block the sink, then ingest: the intake must still ACK locally.
        assert control(ctrl_port, "mode block").startswith("mode=block")
        ledger = trial_dir / "ledger-a-logs.jsonl"
        ab.run_gen(run_id, args.seed, "a", "logs", args.records, args.batch, obs_port, ledger,
                   creds["a"][0])
        ledgers.append(ledger)
        outcomes = {}
        for line in ledger.read_text().splitlines():
            d = json.loads(line)
            if d.get("kind") == "result":
                outcomes[d["outcome"]] = outcomes.get(d["outcome"], 0) + 1
        batches = -(-args.records // args.batch)
        run["acked_while_blocked"] = outcomes.get("success", 0)
        assert outcomes.get("success", 0) == batches, f"local ACK while blocked: {outcomes}"
        # Kill the observe child while the sink is still blocked.
        observe.stop(signal.SIGKILL)
        # Restart observe (sink still blocked = offline), then unblock and drain.
        observe = ab.start_serve(state_dir, obs_port, sink_port, trial_dir, trial_dir / "observe2.log")
        wait_for(lambda: observe.alive() and port_open(obs_port), "observe restart")
        assert control(ctrl_port, "mode ok").startswith("mode=ok")
        counts = ab.drain(ctrl_port, args.records)
        verdict = ab.reconcile(args.seed, run_id, ledgers, sink_db, trial_dir / "verdict.json")
        clean = ab.clean(verdict)
        ok = clean and counts.get("committed", 0) >= args.records \
            and verdict["unique_delivered_count"] == args.records
        run.update(ok=ok, clean=clean, verdict=verdict, sink_counts=counts,
                   acked_while_blocked=outcomes.get("success", 0))
        if not ok:
            failed = True
    except Exception as exc:  # noqa: BLE001
        failed = True
        run["error"] = repr(exc)
    finally:
        if observe:
            observe.stop()
        if sink:
            sink.stop()
    add("fault/blocked-sink", run)

    # --- 3. revoke while blocked (B3): durable held identity, restart, and a
    # positive unrelated-tenant control.
    trial_dir = Path(tempfile.mkdtemp(prefix="p1b-revoke-", dir=out_dir))
    run_id = f"b-{args.seed}-{secrets.token_hex(4)}"
    state_dir = trial_dir / "state"
    sink_db = trial_dir / "sink.db"
    obs_port, sink_port = free_ports(2)
    ctrl_port = free_ports(1)[0]
    run = {"trial": "revoke-while-blocked", "run_id": run_id, "dir": str(trial_dir)}
    sink = observe = None
    ledgers = []
    batches = -(-args.records // args.batch)
    try:
        ab.init_state(state_dir)
        sink = ab.start_sink(sink_db, sink_port, ctrl_port, "ok", run_id, trial_dir,
                             trial_dir / "sink.log")
        wait_for(lambda: sink.alive() and control(ctrl_port, "version") != "", "sink ready")
        observe = ab.start_serve(state_dir, obs_port, sink_port, trial_dir, trial_dir / "observe.log")
        wait_for(lambda: observe.alive() and port_open(obs_port), "observe ready")
        owner, creds = ab.provision(obs_port, state_dir, ("a", "b"))
        assert control(ctrl_port, "mode block").startswith("mode=block")
        ledger = trial_dir / "ledger-a-logs.jsonl"
        ab.run_gen(run_id, args.seed, "a", "logs", args.records, args.batch, obs_port, ledger,
                   creds["a"][0])
        ledgers.append(ledger)
        outcomes = {}
        for line in ledger.read_text().splitlines():
            d = json.loads(line)
            if d.get("kind") == "result":
                outcomes[d["outcome"]] = outcomes.get(d["outcome"], 0) + 1
        assert outcomes.get("success", 0) == batches, f"local ACK while blocked: {outcomes}"
        # Revoke while the sink is blocked: the committed batches must be held.
        status, _ = http_json(obs_port, "DELETE",
                              f"/api/v1/tenants/a/credentials/{creds['a'][1]}", owner)
        assert status == 204, f"revoke status {status}"
        # Wait past the retry opportunity (request timeout + backoff): poll the
        # durable ingest log until every a batch is Held.
        wait_for(lambda: observe_held(state_dir, "logs") == batches,
                 "a batches durably held", seconds=60)
        held_before = observe_held(state_dir, "logs")
        assert held_before == batches, f"held before restart: {held_before}/{batches}"
        assert observe_pending(state_dir, "logs") == 0
        counts = json.loads(control(ctrl_port, "counts"))
        assert counts.get("committed", 0) == 0, "revoked data leaked before restart"

        # Kill, restart, and re-assert the held identity survives the reopen.
        observe.stop(signal.SIGKILL)
        observe = ab.start_serve(state_dir, obs_port, sink_port, trial_dir, trial_dir / "observe2.log")
        wait_for(lambda: observe.alive() and port_open(obs_port), "observe restart")
        wait_for(lambda: observe_held(state_dir, "logs") == batches,
                 "held identity survives restart", seconds=20)
        held_after = observe_held(state_dir, "logs")
        counts = json.loads(control(ctrl_port, "counts"))
        assert counts.get("committed", 0) == 0, "revoked data leaked after restart"

        # Positive control: unblock and ingest an unrelated tenant b; it must
        # deliver fully while a's held data is never sent.
        assert control(ctrl_port, "mode ok").startswith("mode=ok")
        ledger_b = trial_dir / "ledger-b-logs.jsonl"
        ab.run_gen(run_id, args.seed, "b", "logs", args.records, args.batch, obs_port, ledger_b,
                   creds["b"][0])
        ledgers.append(ledger_b)
        ab.drain(ctrl_port, args.records)
        # b's delivery alone proves nothing about a: a batch of a's that was
        # sent into the blocked sink is retried only after the consumer's 5 s
        # request timeout. Wait past that for records that must not come.
        counts = ab.drain(ctrl_port, 2 * args.records, wait_s=10)
        tenants = json.loads(control(ctrl_port, "tenants"))
        delivered_tenants = {t for t, _ in tenants}
        # Recorded before the assertion: a leak must be in the result by name.
        run["delivered_tenants"] = tenants
        assert "a" not in delivered_tenants, f"revoked tenant a leaked: {tenants}"
        assert observe_held(state_dir, "logs") == batches, "a held identity changed"
        verdict = ab.reconcile(args.seed, run_id, ledgers, sink_db, trial_dir / "verdict.json")
        a_missing = len([k for k in verdict["acked_missing"] if k.startswith("a/")])
        b_missing = len([k for k in verdict["acked_missing"] if k.startswith("b/")])
        b_clean = (not any(k.startswith("b/") for k in verdict["corrupt"])
                   and not any(k.startswith("b/") for k in verdict["duplicate_deliveries"])
                   and not any(k.startswith("b/") for k in verdict["a3_transform_mismatch"]))
        ok = (counts.get("committed", 0) == args.records
              and a_missing == args.records
              and b_missing == 0
              and b_clean
              and "a" not in delivered_tenants)
        run.update(ok=ok, held_before=held_before, held_after=held_after,
                   sink_committed=counts.get("committed", 0),
                   a_acked_missing=a_missing, intent=verdict["intent_record_count"],
                   delivered_tenants=tenants, clean=ab.clean(verdict), verdict=verdict)
        if not ok:
            failed = True
    except Exception as exc:  # noqa: BLE001
        failed = True
        run["error"] = repr(exc)
    finally:
        if observe:
            observe.stop()
        if sink:
            sink.stop()
    add("fault/revoke-while-blocked", run)

    result["failed"] = failed
    (out_dir / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(f"result: {out_dir / 'result.json'} failed={failed}")
    return int(failed)


def run_scenarios(parser, args):
    """The opt-in path. Bad arguments exit 2 before anything is created."""
    # Imported here, so the default run does not load them.
    import types
    import scenarios_b
    if args.records is not None or args.batch is not None:
        parser.error("a scenario fixes its own --records and --batch")
    unknown = [n for n in args.scenario if n != "all" and n not in scenarios_b.SCENARIOS]
    if unknown:
        parser.error("unknown scenario: " + ", ".join(unknown))
    if args.driver is None:
        parser.error("--scenario needs --driver")
    for f in (args.observe, args.bin, args.driver):
        if not f.is_file():
            parser.error(f"missing binary: {f}")
    rig = types.SimpleNamespace(
        ArmB=ArmB, Child=Child, control=control, http_json=http_json,
        wait_for=wait_for, free_ports=free_ports, digest=digest)
    try:
        return scenarios_b.run(args, rig)
    finally:
        reap_all()
        if args.out.is_dir():
            (args.out / "owned.pids").write_text(" ".join(map(str, sorted(STARTED_PIDS))))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--observe", type=Path, required=True)
    p.add_argument("--bin", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--records", type=int, help="default 100")
    p.add_argument("--batch", type=int, help="default 20")
    p.add_argument("--scenario", action="append",
                   help="opt-in scenario runner (repeatable, or `all`)")
    p.add_argument("--driver", type=Path, help="p1-observe, with --scenario")
    args = p.parse_args()
    if args.scenario:
        return run_scenarios(p, args)
    if args.driver:
        p.error("--driver needs --scenario")
    args.records = 100 if args.records is None else args.records
    args.batch = 20 if args.batch is None else args.batch
    for f in (args.observe, args.bin):
        if not f.exists():
            raise SystemExit(f"missing binary: {f}")
    try:
        return run(args)
    finally:
        reap_all()
        (args.out / "owned.pids").write_text(" ".join(map(str, sorted(STARTED_PIDS))))


if __name__ == "__main__":
    raise SystemExit(main())
