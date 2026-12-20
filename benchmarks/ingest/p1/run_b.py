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

    def start_serve(self, state_dir, port, sink_port, log_dir, out_log, synth=True, no_redact=True):
        env = dict(os.environ)
        env["OBSERVE_LISTEN"] = f"127.0.0.1:{port}"
        env["OBSERVE_SINK_LOGS"] = f"http://127.0.0.1:{sink_port}/v1/logs"
        env["OBSERVE_SINK_SPANS"] = f"http://127.0.0.1:{sink_port}/v1/traces"
        if synth:
            env["OBSERVE_SYNTHETIC_SPANS"] = "1"
        if no_redact:
            env["OBSERVE_NO_REDACT"] = "1"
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
                "--control", f"127.0.0.1:{ctrl_port}", "--mode", mode, "--run", run_id]
        return Child("sink", argv, dict(os.environ), log_dir, out_log)

    # -- generator + reconcile ----------------------------------------------

    def run_gen(self, run_id, seed, tenant, signal, records, batch, port, ledger, token):
        argv = [self.p1, "gen", "--run", run_id, "--seed", str(seed), "--arm", "b",
                "--tenant", tenant, "--signal", signal, "--records", str(records),
                "--batch", str(batch), "--endpoint", f"http://127.0.0.1:{port}",
                "--ledger", str(ledger), "--concurrency", "4", "--gzip=true",
                "--token", token]
        subprocess.run(argv, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                       timeout=300)

    def reconcile(self, seed, run_id, ledgers, sink_db, out):
        argv = [self.p1, "reconcile", "--seed", str(seed), "--arm", "b", "--run", run_id,
                "--db", str(sink_db), "--output", str(out)]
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
    result = {"mode": "arm-b", "seed": args.seed, "records": args.records, "batch": args.batch,
              "metadata": {
                  "git_head": subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"],
                                                      text=True).strip(),
                  "git_status": subprocess.check_output(["git", "-C", str(ROOT), "status", "--short"],
                                                        text=True),
                  "observe_sha256": digest(Path(args.observe)),
                  "p1_bench_sha256": digest(Path(args.bin)),
                  "config": {"capture": "full", "redaction": "none (OBSERVE_NO_REDACT)",
                             "span_window": "synthetic (OBSERVE_SYNTHETIC_SPANS)",
                             "sink": "p1-bench durable SQLite sink, mode per trial"},
              },
              "trials": []}
    failed = False

    def add(name, run):
        result["trials"].append(run)
        print(f"{name}: ok={run.get('ok')} clean={run.get('clean', 'n/a')}", flush=True)

    # --- 1. smoke (fidelity) ------------------------------------------------
    for signals in (["logs"], ["traces"], ["logs", "traces"]):
        name = "mixed" if len(signals) == 2 else signals[0]
        trial_dir = Path(tempfile.mkdtemp(prefix=f"p1b-{name}-", dir=out_dir))
        run_id = f"b-{args.seed}-{secrets.token_hex(4)}"
        state_dir = trial_dir / "state"
        sink_db = trial_dir / "sink.db"
        ports = free_ports(2)  # observe, sink; + control
        obs_port, sink_port = ports
        ctrl_port = free_ports(1)[0]
        run = {"trial": "smoke", "signals": signals, "run_id": run_id, "dir": str(trial_dir)}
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
                               obs_port, ledger, creds[t][0])
                    ledgers.append(ledger)
            expected = args.records * 2 * len(signals)
            counts = ab.drain(ctrl_port, expected)
            verdict = ab.reconcile(args.seed, run_id, ledgers, sink_db,
                                   trial_dir / "verdict.json")
            clean = ab.clean(verdict)
            ok = clean and verdict["unique_delivered_count"] == expected \
                and verdict["ledger_outcomes"].get("success", 0) > 0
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

    # --- 3. revoke while blocked -------------------------------------------
    trial_dir = Path(tempfile.mkdtemp(prefix="p1b-revoke-", dir=out_dir))
    run_id = f"b-{args.seed}-{secrets.token_hex(4)}"
    state_dir = trial_dir / "state"
    sink_db = trial_dir / "sink.db"
    obs_port, sink_port = free_ports(2)
    ctrl_port = free_ports(1)[0]
    run = {"trial": "revoke-while-blocked", "run_id": run_id, "dir": str(trial_dir)}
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
        assert control(ctrl_port, "mode block").startswith("mode=block")
        ledger = trial_dir / "ledger-a-logs.jsonl"
        ab.run_gen(run_id, args.seed, "a", "logs", args.records, args.batch, obs_port, ledger,
                   creds["a"][0])
        ledgers.append(ledger)
        # Revoke while the sink is blocked: the committed batches are held.
        status, _ = http_json(obs_port, "DELETE",
                              f"/api/v1/tenants/a/credentials/{creds['a'][1]}", owner)
        assert status == 204, f"revoke status {status}"
        assert control(ctrl_port, "mode ok").startswith("mode=ok")
        time.sleep(2.0)  # settle: consumer must not deliver the held batch
        counts = json.loads(control(ctrl_port, "counts"))
        verdict = ab.reconcile(args.seed, run_id, ledgers, sink_db, trial_dir / "verdict.json")
        # Safe refusal: revoked data is accepted locally but never delivered.
        committed = counts.get("committed", 0)
        run.update(ok=(committed == 0), sink_committed=committed,
                   acked_missing=len(verdict["acked_missing"]),
                   intent=verdict["intent_record_count"], clean=ab.clean(verdict),
                   verdict=verdict)
        if committed != 0:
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


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--observe", type=Path, required=True)
    p.add_argument("--bin", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--records", type=int, default=100)
    p.add_argument("--batch", type=int, default=20)
    args = p.parse_args()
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
