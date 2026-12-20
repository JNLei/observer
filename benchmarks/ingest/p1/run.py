#!/usr/bin/env python3
"""P1 Collector comparison rig orchestrator.

Runs the p1-bench generator, durable sink and the pinned Collector arm (A0-A3)
in isolated temporary directories, then reconciles the intent/result ledger
against the sink's committed deliveries. Loopback and synthetic fixtures only.
"""

import argparse
import contextlib
import hashlib
import json
from http import client as http_client
import os
from pathlib import Path
import platform
import re
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
INGEST = HERE.parent
ROOT = HERE.parents[2]
BIN = INGEST / "bin"

ARMS = ("a0", "a1", "a2", "a3")

HARD_FINDINGS = ("acked_missing", "rejected_present", "duplicate_deliveries",
                 "corrupt", "missing_parent", "stranded", "redaction_breach")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def free_ports(count):
    with contextlib.ExitStack() as stack:
        socks = [stack.enter_context(socket.socket()) for _ in range(count)]
        for sock in socks:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in socks]


def http(endpoint, path, *, token=None, payload=None):
    conn = http_client.HTTPConnection("127.0.0.1", endpoint, timeout=6)
    headers = {"Authorization": "Bearer " + token} if token else {}
    if payload is not None:
        headers["Content-Type"] = "application/x-protobuf"
    try:
        conn.request("GET" if payload is None else "POST", path, payload, headers)
        reply = conn.getresponse()
        data = reply.read(2_097_153)
        require(len(data) <= 2_097_152, "probe response exceeded cap")
        return reply.status, data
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
            result = fn()
            if result:
                return result
        except (OSError, http_client.HTTPException, KeyError):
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
    with path.open("rb") as stream:
        for piece in iter(lambda: stream.read(1 << 20), b""):
            sha.update(piece)
    return sha.hexdigest()


class Child:
    """A supervised subprocess writing to a per-child log file."""

    def __init__(self, name, cmd, env, directory, usage):
        self.name, self.usage = name, usage
        self.log = directory / (name + ".log")
        with self.log.open("ab") as output:
            self.proc = subprocess.Popen(cmd, cwd=directory, env=env, stdout=output, stderr=output)

    def alive(self):
        if self.proc.poll() is not None:
            with self.log.open("rb") as stream:
                stream.seek(max(0, self.log.stat().st_size - 2000))
                tail = re.sub(r"[0-9a-fA-F]{64,}", "[redacted]", stream.read().decode(errors="replace"))
            raise RuntimeError(f"{self.name} exited {self.proc.returncode}: {tail}")
        return True

    def stop(self, signum=signal.SIGKILL):
        if self.proc.returncode is not None:
            return
        self.proc.send_signal(signum)
        _, status, usage = os.wait4(self.proc.pid, 0)
        self.proc.returncode = os.waitstatus_to_exitcode(status)
        self.usage.append(dict(
            process=self.name, exit_code=self.proc.returncode,
            user_cpu_s=usage.ru_utime, system_cpu_s=usage.ru_stime,
            peak_rss_bytes=usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
            input_blocks=usage.ru_inblock, output_blocks=usage.ru_oublock))


def filesystem():
    try:
        for line in subprocess.check_output(["mount"], text=True).splitlines():
            if " on / " in line or line.rstrip().endswith(" on /"):
                return line.split(" (")[1].rstrip(")")
    except (OSError, IndexError):
        pass
    try:
        return subprocess.check_output(["df", "/"], text=True).splitlines()[-1]
    except OSError:
        return "unknown"


def runtime_env():
    runtime = {k: os.environ[k] for k in ("PATH", "HOME", "TMPDIR", "LANG") if k in os.environ}
    runtime.update(GOMAXPROCS="2", GOGC="100")
    return runtime


class Runner:
    def __init__(self, binary, collector):
        self.binary = binary
        self.collector = collector

    def env_for(self, trial_dir, ports, tokens, queue_dir):
        otlp_a, otlp_b, sink_port, control_port, metrics = ports
        return {
            **runtime_env(),
            "P1_OTLP_PORT": str(otlp_a),
            "P1_OTLP_PORT_A": str(otlp_a),
            "P1_OTLP_PORT_B": str(otlp_b),
            "P1_SINK_PORT": str(sink_port),
            "P1_QUEUE_DIR": str(queue_dir),
            "P1_METRICS_PORT": str(metrics),
            "P1_TOKEN_A": tokens["a"],
            "P1_TOKEN_B": tokens["b"],
        }

    def receiver_ports(self, arm, ports):
        otlp_a, otlp_b = ports[0], ports[1]
        if arm == "a3":
            return {"a": otlp_a, "b": otlp_b}
        return {"a": otlp_a, "b": otlp_a}

    def sink_cmd(self, db, sink_port, control_port, mode, tokens=None, modulus=0):
        cmd = [self.binary, "sink", "--db", str(db), "--listen", f"127.0.0.1:{sink_port}",
               "--control", f"127.0.0.1:{control_port}", "--mode", mode,
               "--reject-modulus", str(modulus)]
        if tokens:
            cmd += ["--tenant-a", tokens["a"], "--tenant-b", tokens["b"]]
        return cmd

    def run_gens(self, arm, seed, trial_dir, receiver_ports, tokens, plans, ledger_paths):
        """plans: list of (tenant, signal, records, batch)."""
        for tenant, signal, records, batch in plans:
            ledger = trial_dir / f"ledger-{tenant}-{signal}.jsonl"
            cmd = [self.binary, "gen", "--run", f"{arm}-{seed}", "--seed", str(seed),
                   "--arm", arm, "--tenant", tenant, "--signal", signal,
                   "--records", str(records), "--batch", str(batch),
                   "--endpoint", f"http://127.0.0.1:{receiver_ports[tenant]}",
                   "--ledger", str(ledger), "--concurrency", "4", "--gzip"]
            if arm == "a3":
                cmd += ["--token", tokens[tenant]]
            require(subprocess.run(cmd, cwd=trial_dir, check=False).returncode == 0, "generator failed")
            ledger_paths.append(ledger)

    def reconcile(self, seed, arm, modulus, ledger_paths, db, out):
        cmd = [self.binary, "reconcile", "--seed", str(seed), "--arm", arm,
               "--reject-modulus", str(modulus), "--db", str(db), "--output", str(out)]
        for path in ledger_paths:
            cmd += ["--ledger", str(path)]
        require(subprocess.run(cmd, cwd=HERE, check=False, stdout=subprocess.DEVNULL).returncode == 0,
                "reconcile failed")
        return json.loads(out.read_text())

    @staticmethod
    def clean(verdict):
        return all(not verdict[k] for k in HARD_FINDINGS)

    def ledger_outcomes(self, ledger_paths):
        outcomes = {}
        for path in ledger_paths:
            for line in path.read_text().splitlines():
                doc = json.loads(line)
                if doc.get("kind") == "result":
                    outcomes[doc["outcome"]] = outcomes.get(doc["outcome"], 0) + 1
        return outcomes

    def _start(self, trial_dir, arm, ports, tokens, queue_dir, sink_mode="ok", modulus=0, tokens_for_sink=None):
        otlp_a, otlp_b, sink_port, control_port, metrics = ports
        env = self.env_for(trial_dir, ports, tokens, queue_dir)
        usage = []
        sink = Child("sink", self.sink_cmd(trial_dir / "sink.db", sink_port, control_port,
                                           sink_mode, tokens_for_sink, modulus),
                     runtime_env(), trial_dir, usage)
        wait_for(lambda: sink.alive() and control(control_port, "version") != "", "sink readiness")
        collector = Child("collector",
                          [self.collector, "--config", str(HERE / "collector" / f"{arm}.yaml")],
                          env, trial_dir, usage)
        # The metrics endpoint comes up before the OTLP receiver binds (the
        # persistent queue init delays the receiver), so wait for the receiver
        # port itself rather than metrics alone.
        receiver_ports_needed = [otlp_a, otlp_b] if arm == "a3" else [otlp_a]
        wait_for(lambda: collector.alive() and all(port_open(p) for p in receiver_ports_needed),
                 f"{arm} Collector receiver readiness", 60)
        wait_for(lambda: collector.alive() and http(metrics, "/metrics")[0] == 200,
                 f"{arm} Collector metrics", 30)
        return sink, collector, usage, env, control_port

    def smoke_trial(self, arm, signals, seed, records, batch, out_dir):
        ports = free_ports(5)
        trial_dir = Path(tempfile.mkdtemp(prefix=f"p1-{arm}-", dir=out_dir))
        tokens = {"a": secrets.token_hex(16), "b": secrets.token_hex(16)}
        run = {"arm": arm, "signals": list(signals), "trial_dir": str(trial_dir)}
        sink, collector, usage, _env, control_port = self._start(
            trial_dir, arm, ports, tokens, trial_dir / "queue",
            tokens_for_sink=tokens if arm == "a3" else None)
        if arm == "a3":
            # Explicit auth-before-persistence: a wrong bearer token must be
            # rejected at the receiver, before any exporter or sink is reached.
            status, _ = http(ports[0], "/v1/logs", token="wrong-token", payload=b"{}")
            require(status in (401, 403), f"a3 wrong token not rejected (HTTP {status})")
            run["auth_wrong_token_rejected"] = status
        ledger_paths = []
        plans = [(t, s, records, batch) for t in ("a", "b") for s in signals]
        self.run_gens(arm, seed, trial_dir, self.receiver_ports(arm, ports), tokens, plans, ledger_paths)
        expected = records * 2 * len(signals)
        def drained():
            return json.loads(control(control_port, "counts"))["committed"] >= expected
        wait_for(drained, f"{arm} sink drain to {expected}", 120)
        pragmas = json.loads(control(control_port, "pragmas"))
        sink.stop()
        collector.stop()
        verdict = self.reconcile(seed, arm, 0, ledger_paths, trial_dir / "sink.db", trial_dir / "verdict.json")
        run.update(verdict=verdict, clean=self.clean(verdict), sink_pragmas=pragmas, process_usage=usage)
        return run

    def fault1_trial(self, arm, seed, records, batch, out_dir):
        ports = free_ports(5)
        trial_dir = Path(tempfile.mkdtemp(prefix=f"p1f-{arm}-", dir=out_dir))
        tokens = {"a": secrets.token_hex(16), "b": secrets.token_hex(16)}
        run = {"arm": arm, "fault": "blocked_sink_sigkill_restart_drain", "trial_dir": str(trial_dir)}
        sink, collector, usage, _env, control_port = self._start(trial_dir, arm, ports, tokens, trial_dir / "queue")
        require(control(control_port, "mode block").startswith("mode=block"), "sink block failed")
        ledger_paths = []
        self.run_gens(arm, seed, trial_dir, self.receiver_ports(arm, ports), tokens,
                      [("a", "logs", records, batch)], ledger_paths)
        outcomes = self.ledger_outcomes(ledger_paths)
        run["acked_while_blocked"] = outcomes.get("success", 0)
        batches = (records + batch - 1) // batch
        require(outcomes.get("success", 0) == batches,
                f"{arm} did not ACK every batch while the sink was blocked: {outcomes}")
        collector.stop(signal.SIGKILL)
        require(control(control_port, "mode ok").startswith("mode=ok"), "sink unblock failed")
        collector = Child("collector",
                          [self.collector, "--config", str(HERE / "collector" / f"{arm}.yaml")],
                          self.env_for(trial_dir, ports, tokens, trial_dir / "queue"),
                          trial_dir, usage)
        wait_for(lambda: collector.alive() and http(ports[4], "/metrics")[0] == 200,
                 f"{arm} Collector restart", 60)
        def drained():
            return json.loads(control(control_port, "counts"))["committed"] >= records
        wait_for(drained, f"{arm} post-kill drain to {records}", 120)
        sink.stop()
        collector.stop()
        verdict = self.reconcile(seed, arm, 0, ledger_paths, trial_dir / "sink.db", trial_dir / "verdict.json")
        run.update(verdict=verdict, clean=self.clean(verdict), process_usage=usage)
        return run

    def a0_blocked_trial(self, seed, records, batch, out_dir):
        ports = free_ports(5)
        trial_dir = Path(tempfile.mkdtemp(prefix="p1f-a0-", dir=out_dir))
        tokens = {"a": secrets.token_hex(16), "b": secrets.token_hex(16)}
        run = {"arm": "a0", "fault": "blocked_sink_no_success", "trial_dir": str(trial_dir)}
        sink, collector, usage, _env, control_port = self._start(trial_dir, "a0", ports, tokens, trial_dir / "queue")
        require(control(control_port, "mode block").startswith("mode=block"), "sink block failed")
        ledger_paths = []
        self.run_gens("a0", seed, trial_dir, self.receiver_ports("a0", ports), tokens,
                      [("a", "logs", records, batch)], ledger_paths)
        sink.stop()
        collector.stop()
        outcomes = self.ledger_outcomes(ledger_paths)
        run.update(ledger_outcomes=outcomes, no_success=outcomes.get("success", 0) == 0,
                   process_usage=usage)
        return run

    def partial_trial(self, arm, seed, records, batch, modulus, out_dir):
        ports = free_ports(5)
        trial_dir = Path(tempfile.mkdtemp(prefix=f"p1p-{arm}-", dir=out_dir))
        tokens = {"a": secrets.token_hex(16), "b": secrets.token_hex(16)}
        run = {"arm": arm, "fault": "partial_reject_modulus", "modulus": modulus, "trial_dir": str(trial_dir)}
        sink, collector, usage, _env, control_port = self._start(
            trial_dir, arm, ports, tokens, trial_dir / "queue", sink_mode="partial", modulus=modulus)
        ledger_paths = []
        self.run_gens(arm, seed, trial_dir, self.receiver_ports(arm, ports), tokens,
                      [("a", "logs", records, batch)], ledger_paths)
        expected = records - sum(1 for s in range(1, records + 1) if s % modulus == 0)
        def drained():
            return json.loads(control(control_port, "counts"))["committed"] >= expected
        wait_for(drained, f"{arm} partial drain to {expected}", 120)
        sink.stop()
        collector.stop()
        verdict = self.reconcile(seed, arm, modulus, ledger_paths, trial_dir / "sink.db", trial_dir / "verdict.json")
        ok = (self.clean(verdict) and verdict["rejected_by_sink_rule"] > 0
              and not verdict["rejected_present"])
        run.update(verdict=verdict, clean=ok, process_usage=usage)
        return run

    def drop_reply_trial(self, arm, seed, records, batch, out_dir):
        ports = free_ports(5)
        trial_dir = Path(tempfile.mkdtemp(prefix=f"p1d-{arm}-", dir=out_dir))
        tokens = {"a": secrets.token_hex(16), "b": secrets.token_hex(16)}
        run = {"arm": arm, "fault": "commit_then_drop_reply", "trial_dir": str(trial_dir)}
        sink, collector, usage, _env, control_port = self._start(
            trial_dir, arm, ports, tokens, trial_dir / "queue", sink_mode="commit_then_drop_reply")
        ledger_paths = []
        # One batch, so the single consumer's retry loop re-sends the same
        # request: the sink commits it twice, proving duplicate risk after an
        # ambiguous (dropped) reply without head-of-line starvation.
        self.run_gens(arm, seed, trial_dir, self.receiver_ports(arm, ports), tokens,
                      [("a", "logs", records, records)], ledger_paths)
        def first_commit():
            return json.loads(control(control_port, "counts"))["committed"] >= records
        wait_for(first_commit, f"{arm} first sink commit", 60)
        time.sleep(7)  # let the 5s retry re-send and commit the same batch again
        sink.stop()
        collector.stop()
        verdict = self.reconcile(seed, arm, 0, ledger_paths, trial_dir / "sink.db", trial_dir / "verdict.json")
        # A duplicate delivery is the expected at-least-once finding; the
        # unique record set must still be complete (zero missing).
        ok = (not verdict["acked_missing"] and len(verdict["duplicate_deliveries"]) > 0
              and not verdict["corrupt"])
        run.update(verdict=verdict, duplicates=len(verdict["duplicate_deliveries"]),
                   clean=ok, process_usage=usage)
        return run


def metadata(binary, collector, arm=None):
    info = {
        "git_head": subprocess.check_output(["git", "-C", ROOT, "rev-parse", "HEAD"], text=True).strip(),
        "git_status": subprocess.check_output(["git", "-C", ROOT, "status", "--short"], text=True),
        "host": platform.platform(),
        "logical_cpu": os.cpu_count(),
        "filesystem": filesystem(),
        "collector_version": subprocess.check_output([collector, "--version"], text=True).strip(),
        "collector_sha256": digest(Path(collector)),
        "p1_bench_sha256": digest(Path(binary)),
    }
    if arm:
        info["config_sha256"] = digest(HERE / "collector" / f"{arm}.yaml")
    return info


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["smoke", "fault"], required=True)
    parser.add_argument("--bin", type=Path, default=ROOT / "target" / "release" / "p1-bench")
    parser.add_argument("--collector", type=Path, default=BIN / "otelcol-contrib")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--records", type=int, default=200)
    parser.add_argument("--batch", type=int, default=50)
    args = parser.parse_args()

    if not args.bin.exists() or not args.collector.exists():
        raise SystemExit("missing binaries; build p1-bench and run fetch_tools.py for the Collector")
    require(args.seed > 0 and args.records > 0 and args.batch > 0, "positive seed/records/batch")

    out_dir = args.out
    out_dir.mkdir(parents=True, exist_ok=True)
    runner = Runner(str(args.bin.resolve()), str(args.collector.resolve()))
    result = {"mode": args.mode, "seed": args.seed, "records": args.records, "batch": args.batch,
              "metadata": metadata(str(args.bin.resolve()), str(args.collector.resolve())),
              "trials": []}
    failed = False

    if args.mode == "smoke":
        for arm in ARMS:
            for signals in (["logs"], ["traces"], ["logs", "traces"]):
                name = "mixed" if len(signals) == 2 else signals[0]
                try:
                    run = runner.smoke_trial(arm, signals, args.seed, args.records, args.batch, out_dir)
                    run["scenario"] = name
                    result["trials"].append(run)
                    if not run["clean"]:
                        failed = True
                    print(f"{arm}/{name}: {'clean' if run['clean'] else 'DIRTY'}", flush=True)
                except Exception as exc:  # noqa: BLE001
                    failed = True
                    result["trials"].append({"arm": arm, "scenario": name, "error": str(exc)})
                    print(f"{arm}/{name}: ERROR {exc}", file=sys.stderr, flush=True)
    else:
        for arm in ("a1", "a2", "a3"):
            try:
                run = runner.fault1_trial(arm, args.seed, args.records, args.batch, out_dir)
                result["trials"].append(run)
                if not run["clean"]:
                    failed = True
                print(f"fault1/{arm}: acked={run['acked_while_blocked']} "
                      f"missing={len(run['verdict']['acked_missing'])} "
                      f"dup={len(run['verdict']['duplicate_deliveries'])}", flush=True)
            except Exception as exc:  # noqa: BLE001
                failed = True
                result["trials"].append({"arm": arm, "fault": "fault1", "error": str(exc)})
                print(f"fault1/{arm}: ERROR {exc}", file=sys.stderr, flush=True)
        try:
            run = runner.a0_blocked_trial(args.seed, args.records, args.batch, out_dir)
            result["trials"].append(run)
            print(f"a0-blocked: no_success={run['no_success']} outcomes={run['ledger_outcomes']}", flush=True)
        except Exception as exc:  # noqa: BLE001
            failed = True
            result["trials"].append({"arm": "a0", "fault": "blocked", "error": str(exc)})
            print(f"a0-blocked: ERROR {exc}", file=sys.stderr, flush=True)
        try:
            run = runner.partial_trial("a1", args.seed, args.records, args.batch, 3, out_dir)
            result["trials"].append(run)
            if not run["clean"]:
                failed = True
            print(f"partial/a1: rejected_by_rule={run['verdict']['rejected_by_sink_rule']}", flush=True)
        except Exception as exc:  # noqa: BLE001
            failed = True
            result["trials"].append({"arm": "a1", "fault": "partial", "error": str(exc)})
            print(f"partial/a1: ERROR {exc}", file=sys.stderr, flush=True)
        try:
            run = runner.drop_reply_trial("a1", args.seed, args.records, args.batch, out_dir)
            result["trials"].append(run)
            if not run["clean"]:
                failed = True
            print(f"drop-reply/a1: duplicates={run['duplicates']} clean={run['clean']}", flush=True)
        except Exception as exc:  # noqa: BLE001
            failed = True
            result["trials"].append({"arm": "a1", "fault": "drop_reply", "error": str(exc)})
            print(f"drop-reply/a1: ERROR {exc}", file=sys.stderr, flush=True)

    result["failed"] = failed
    (out_dir / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(f"result: {out_dir / 'result.json'} failed={failed}")
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
