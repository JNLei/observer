#!/usr/bin/env python3
"""P1 Collector comparison rig orchestrator.

Runs the p1-bench generator, durable sink and the pinned Collector arm (A0-A3)
in isolated temporary directories, then reconciles the intent/result ledger
against the sink's committed deliveries. Loopback and synthetic fixtures only.

Guarantees the review required:
- every trial stops its own children in `finally` and reconciles even on drain
  timeout (loss is a verdict, not an exception);
- a unique run ID is stamped in every record and checked by the sink, so a
  leaked Collector cannot feed a later trial;
- a clean verdict is nonvacuous (expected ACK batches, distinct delivery count,
  no unknown/reject/ambiguous outcomes);
- the sink's own recorded rejections (not a modulus) decide acknowledged
  discards, reported as `acked_discarded`;
- Collector metrics (queue size, enqueue/send failures) are captured and config
  hashes plus binary version/digest are always emitted;
- planted loss, duplicate, no-ACK and partial-discard controls must show a
  non-clean verdict, and A0 blocked must exercise attempts with zero success.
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
import shutil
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

# Any of these findings is a hard (non-clean) verdict.
HARD_FINDINGS = ("acked_missing", "acked_discarded", "rejected_present",
                 "unknown_present", "unknown_absent", "duplicate_deliveries",
                 "corrupt", "missing_parent", "stranded", "foreign_run",
                 "redaction_breach", "record_id_unstable", "a3_transform_mismatch")

# Faults / variants the rig does not yet exercise; reported verbatim so they are
# never implied to be run.
NOT_RUN = [
    "SIGTERM graceful drain (only SIGKILL is exercised)",
    "second kill during recovery window",
    "queue overflow / block_on_overflow",
    "503 recovery and permanent-400 disposition",
    "file_storage size cap (storage limit)",
    "A1 variant max_elapsed_time=300s",
    "A1 variant wait_for_result=true",
    "power-loss / fsync-order safety (SIGKILL proves process-kill only)",
    "sustained throughput / MB/s / p50-p95-p99 (I5 measurement)",
    "Linux",
]

# Live children we own (signalled via their Child handle, never a bare PID), and
# every PID this run started (written to owned.pids so a later re-run can detect
# a crashed predecessor's leftovers).
OWNED: "set[Child]" = set()
STARTED_PIDS: "set[int]" = set()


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
    with path.open("rb") as stream:
        for piece in iter(lambda: stream.read(1 << 20), b""):
            sha.update(piece)
    return sha.hexdigest()


def pid_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except (OSError, ProcessLookupError):
        return False


def pid_command(pid):
    try:
        out = subprocess.run(["ps", "-p", str(pid), "-o", "command="],
                             check=False, capture_output=True, text=True).stdout.strip()
        return out
    except OSError:
        return ""


class Child:
    """A supervised subprocess writing to a per-child log file."""

    def __init__(self, name, cmd, env, directory, usage):
        self.name, self.usage = name, usage
        self.log = directory / (name + ".log")
        with self.log.open("ab") as output:
            self.proc = subprocess.Popen(cmd, cwd=directory, env=env, stdout=output, stderr=output)
        self._reaped = False
        OWNED.add(self)
        STARTED_PIDS.add(self.proc.pid)

    def alive(self):
        if self.proc.poll() is not None:
            with self.log.open("rb") as stream:
                stream.seek(max(0, self.log.stat().st_size - 2000))
                tail = re.sub(r"[0-9a-fA-F]{64,}", "[redacted]", stream.read().decode(errors="replace"))
            raise RuntimeError(f"{self.name} exited {self.proc.returncode}: {tail}")
        return True

    def stop(self, signum=signal.SIGKILL):
        if self._reaped:
            OWNED.discard(self)
            return
        self._reaped = True
        # Reap first, without signalling: a child that already exited must not
        # have its (possibly reused) PID signalled.
        if self.proc.poll() is None:
            try:
                self.proc.send_signal(signum)
            except ProcessLookupError:
                pass
        try:
            _, status, usage = os.wait4(self.proc.pid, 0)
        except ChildProcessError:
            OWNED.discard(self)
            return
        self.proc.returncode = os.waitstatus_to_exitcode(status)
        OWNED.discard(self)
        self.usage.append(dict(
            process=self.name, exit_code=self.proc.returncode,
            user_cpu_s=usage.ru_utime, system_cpu_s=usage.ru_stime,
            peak_rss_bytes=usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
            input_blocks=usage.ru_inblock, output_blocks=usage.ru_oublock))


def reap_owned():
    """Stop (SIGKILL) every child we still own. Each Child reaps its own process
    handle first, so a reused PID is never signalled."""
    for child in list(OWNED):
        child.stop()


def confirm_no_stale_children(out_dir):
    """Reject if a previous run's owned process is still alive, identified by the
    exact PID we recorded and its command line matching our binaries."""
    pidfile = out_dir / "owned.pids"
    if not pidfile.exists():
        return
    try:
        pids = [int(x) for x in pidfile.read_text().split()]
    except (ValueError, OSError):
        return
    stale = [p for p in pids if pid_alive(p)
             and ("p1-bench" in pid_command(p) or "otelcol-contrib" in pid_command(p))]
    if stale:
        raise RuntimeError(f"stale owned children from a previous run still alive: {stale}")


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


def metrics_snapshot(metrics_port):
    """Capture Collector queue-size and exporter failure counters before stop."""
    snapshot = {}
    try:
        status, data = http(metrics_port, "/metrics")
        if status != 200:
            return {"error": f"metrics http {status}"}
        for line in data.decode(errors="replace").splitlines():
            if line.startswith("#") or "{" not in line:
                continue
            name = line.split("{", 1)[0]
            if name in ("otelcol_exporter_queue_size", "otelcol_exporter_enqueue_failed_log_records",
                        "otelcol_exporter_enqueue_failed_spans", "otelcol_exporter_send_failed_log_records",
                        "otelcol_exporter_send_failed_spans"):
                snapshot.setdefault(name, []).append(line)
        return snapshot
    except OSError as exc:
        return {"error": str(exc)}


def metrics_numeric(snapshot, name):
    total = 0.0
    found = False
    for line in snapshot.get(name, []):
        try:
            total += float(line.rsplit(" ", 1)[-1])
            found = True
        except ValueError:
            pass
    return (total, found)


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

    def sink_cmd(self, db, sink_port, control_port, mode, run_id, tokens=None, modulus=0):
        cmd = [self.binary, "sink", "--db", str(db), "--listen", f"127.0.0.1:{sink_port}",
               "--control", f"127.0.0.1:{control_port}", "--mode", mode,
               "--run", run_id, "--reject-modulus", str(modulus)]
        if tokens:
            cmd += ["--tenant-a", tokens["a"], "--tenant-b", tokens["b"]]
        return cmd

    def gen_cmd(self, run_id, seed, arm, tenant, signal, records, batch, endpoint, ledger, token=None):
        cmd = [self.binary, "gen", "--run", run_id, "--seed", str(seed),
               "--arm", arm, "--tenant", tenant, "--signal", signal,
               "--records", str(records), "--batch", str(batch),
               "--endpoint", endpoint, "--ledger", str(ledger),
               "--concurrency", "4", "--gzip=true"]
        if token:
            cmd += ["--token", token]
        return cmd

    def run_gens(self, arm, run_id, seed, trial_dir, receiver_ports, tokens, plans, ledger_paths, concurrent=True):
        """plans: list of (tenant, signal, records, batch). Concurrent = signals
        and tenants actually overlap (mixed scheduling), not run sequentially."""
        procs = []
        for tenant, signal, records, batch in plans:
            ledger = trial_dir / f"ledger-{tenant}-{signal}.jsonl"
            cmd = self.gen_cmd(run_id, seed, arm, tenant, signal, records, batch,
                               f"http://127.0.0.1:{receiver_ports[tenant]}", ledger,
                               tokens[tenant] if arm == "a3" else None)
            ledger_paths.append(ledger)
            procs.append((ledger, cmd))
        if concurrent and len(procs) > 1:
            launched = [subprocess.Popen(cmd, cwd=trial_dir, stdout=subprocess.DEVNULL,
                                         stderr=subprocess.DEVNULL) for _, cmd in procs]
            for proc in launched:
                try:
                    proc.wait(timeout=300)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    raise RuntimeError("generator timeout")
                require(proc.returncode == 0, "generator failed")
        else:
            for ledger, cmd in procs:
                try:
                    require(subprocess.run(cmd, cwd=trial_dir, check=False, timeout=300).returncode == 0,
                            "generator failed")
                except subprocess.TimeoutExpired as exc:
                    raise RuntimeError("generator timeout") from exc

    def reconcile(self, seed, arm, run_id, ledger_paths, db, out):
        cmd = [self.binary, "reconcile", "--seed", str(seed), "--arm", arm,
               "--run", run_id, "--db", str(db), "--output", str(out)]
        for path in ledger_paths:
            cmd += ["--ledger", str(path)]
        require(subprocess.run(cmd, cwd=HERE, check=False, stdout=subprocess.DEVNULL).returncode == 0,
                "reconcile failed")
        return json.loads(out.read_text())

    @staticmethod
    def clean(verdict):
        return all(not verdict.get(k) for k in HARD_FINDINGS)

    @staticmethod
    def verdict_clean(verdict, expected_records, expected_batches):
        """Nonvacuous clean: every record ACKed success, every distinct identity
        delivered exactly once, and no unexpected/rejected/ambiguous outcomes."""
        hard = Runner.clean(verdict)
        outcomes = verdict["ledger_outcomes"]
        nonvacuous = (
            outcomes.get("success", 0) == expected_batches
            and outcomes.get("unknown", 0) == 0
            and outcomes.get("reject", 0) == 0
            and verdict["intent_record_count"] == expected_records
            and verdict["unique_delivered_count"] == expected_records
            and verdict["delivered_count"] == expected_records
        )
        return hard and nonvacuous

    def ledger_outcomes(self, ledger_paths):
        outcomes = {}
        for path in ledger_paths:
            for line in path.read_text().splitlines():
                doc = json.loads(line)
                if doc.get("kind") == "result":
                    outcomes[doc["outcome"]] = outcomes.get(doc["outcome"], 0) + 1
        return outcomes

    def queue_size(self, metrics_port):
        status, data = http(metrics_port, "/metrics")
        if status != 200:
            return None
        total = 0.0
        for line in data.decode(errors="replace").splitlines():
            if line.startswith("otelcol_exporter_queue_size{"):
                try:
                    total += float(line.rsplit(" ", 1)[-1])
                except ValueError:
                    pass
        return total

    def scan_queue_secrets(self, queue_dir):
        """Count raw secret markers in the persistent-queue files (redaction must
        have removed them for A3 before the queue)."""
        total = 0
        if queue_dir is None or not queue_dir.exists():
            return 0
        for path in queue_dir.rglob("*"):
            if path.is_file():
                try:
                    total += path.read_bytes().count(b"p1-secret-")
                except OSError:
                    pass
        return total

    def drain(self, control_port, metrics_port, expected_unique, arm, settle_s=6.0, wait_s=120):
        """Wait for distinct identities, then queue drain, then a settle interval
        beyond the 5s retry so late duplicates are seen rather than hidden."""
        unique = 0
        deadline = time.monotonic() + wait_s
        while time.monotonic() < deadline:
            counts = json.loads(control(control_port, "counts"))
            unique = counts.get("unique", 0)
            if unique >= expected_unique:
                break
            time.sleep(0.1)
        if arm != "a0":
            qdeadline = time.monotonic() + wait_s
            while time.monotonic() < qdeadline:
                q = self.queue_size(metrics_port)
                if q is None or q <= 0:
                    break
                time.sleep(0.2)
        time.sleep(settle_s)
        counts = json.loads(control(control_port, "counts"))
        return {"unique_reached": unique >= expected_unique,
                "unique": counts.get("unique", 0),
                "committed": counts.get("committed", 0),
                "run_violations": counts.get("run_violations", 0),
                "auth_violations": counts.get("auth_violations", 0)}

    def _start(self, trial_dir, arm, ports, tokens, run_id, queue_dir, sink_mode="ok",
               modulus=0, tokens_for_sink=None):
        otlp_a, otlp_b, sink_port, control_port, metrics = ports
        env = self.env_for(trial_dir, ports, tokens, queue_dir)
        usage = []
        sink = Child("sink", self.sink_cmd(trial_dir / "sink.db", sink_port, control_port,
                                           sink_mode, run_id, tokens_for_sink, modulus),
                     runtime_env(), trial_dir, usage)
        try:
            wait_for(lambda: sink.alive() and control(control_port, "version") != "", "sink readiness")
            collector = Child("collector",
                              [self.collector, "--config", str(HERE / "collector" / f"{arm}.yaml")],
                              env, trial_dir, usage)
            receiver_ports_needed = [otlp_a, otlp_b] if arm == "a3" else [otlp_a]
            wait_for(lambda: collector.alive() and all(port_open(p) for p in receiver_ports_needed),
                     f"{arm} Collector receiver readiness", 60)
            wait_for(lambda: collector.alive() and http(metrics, "/metrics")[0] == 200,
                     f"{arm} Collector metrics", 30)
            return sink, collector, usage, env, control_port
        except Exception:
            # A startup failure must not leave the sink running until run end.
            sink.stop()
            raise

    # --- trials ------------------------------------------------------------

    def smoke_trial(self, arm, signals, seed, records, batch, out_dir):
        ports = free_ports(5)
        trial_dir = Path(tempfile.mkdtemp(prefix=f"p1-{arm}-", dir=out_dir))
        tokens = {"a": secrets.token_hex(16), "b": secrets.token_hex(16)}
        run_id = f"{arm}-{seed}-{secrets.token_hex(4)}"
        run = {"arm": arm, "signals": list(signals), "trial_dir": str(trial_dir), "run_id": run_id}
        sink = collector = None
        ledger_paths = []
        expected = records * 2 * len(signals)
        batches = -(-records // batch) * 2 * len(signals)
        drain, pragmas, metrics, usage, sink_counts = {}, {}, {}, [], {}
        try:
            sink, collector, usage, _env, control_port = self._start(
                trial_dir, arm, ports, tokens, run_id, trial_dir / "queue",
                tokens_for_sink=tokens if arm == "a3" else None)
            if arm == "a3":
                # Wrong token must be rejected at the receiver before persistence.
                status, _ = http(ports[0], "/v1/logs", token="wrong-token", payload=b"{}")
                require(status in (401, 403), f"a3 wrong token not rejected (HTTP {status})")
                run["auth_wrong_token_rejected"] = status
                # A record without the trusted observer.tenant, sent straight to
                # the sink, must be rejected and counted as an auth violation.
                # Uses its own ledger so the main reconcile is not polluted.
                direct_ledger = trial_dir / "ledger-direct.jsonl"
                cmd = self.gen_cmd(run_id, seed, arm, "a", "logs", batch, batch,
                                   f"http://127.0.0.1:{ports[2]}", direct_ledger, tokens["a"])
                require(subprocess.run(cmd, cwd=trial_dir, check=False, timeout=300).returncode == 0,
                        "a3 direct sink auth probe failed")
                counts = json.loads(control(control_port, "counts"))
                run["sink_auth_violations"] = counts.get("auth_violations", 0)
                require(counts.get("auth_violations", 0) >= 1,
                        "a3 sink did not reject a record missing observer.tenant")
            plans = [(t, s, records, batch) for t in ("a", "b") for s in signals]
            self.run_gens(arm, run_id, seed, trial_dir, self.receiver_ports(arm, ports),
                          tokens, plans, ledger_paths, concurrent=True)
            drain = self.drain(control_port, ports[4], expected, arm)
            pragmas = json.loads(control(control_port, "pragmas"))
            metrics = metrics_snapshot(ports[4])
            sink_counts = json.loads(control(control_port, "counts"))
        finally:
            if collector is not None:
                collector.stop()
            if sink is not None:
                sink.stop()
        verdict = self.reconcile(seed, arm, run_id, ledger_paths,
                                 trial_dir / "sink.db", trial_dir / "verdict.json")
        run.update(verdict=verdict,
                   clean=self.verdict_clean(verdict, expected, batches),
                   sink_run_violations=sink_counts.get("run_violations", 0),
                   drain=drain, sink_pragmas=pragmas,
                   collector_metrics=metrics, process_usage=usage)
        return run

    def fault1_trial(self, arm, seed, records, batch, out_dir, delete_queue=False):
        ports = free_ports(5)
        trial_dir = Path(tempfile.mkdtemp(prefix=f"p1f-{arm}-", dir=out_dir))
        tokens = {"a": secrets.token_hex(16), "b": secrets.token_hex(16)}
        run_id = f"{arm}-{seed}-{secrets.token_hex(4)}"
        queue_dir = trial_dir / "queue"
        run = {"arm": arm, "fault": "blocked_sink_sigkill_restart_drain", "trial_dir": str(trial_dir),
               "run_id": run_id, "delete_queue": delete_queue}
        sink = collector = None
        ledger_paths = []
        drain, usage = {}, []
        try:
            sink, collector, usage, _env, control_port = self._start(
                trial_dir, arm, ports, tokens, run_id, queue_dir,
                tokens_for_sink=tokens if arm == "a3" else None)
            require(control(control_port, "mode block").startswith("mode=block"), "sink block failed")
            ledger_paths = []
            self.run_gens(arm, run_id, seed, trial_dir, self.receiver_ports(arm, ports), tokens,
                          [("a", "logs", records, batch)], ledger_paths, concurrent=False)
            outcomes = self.ledger_outcomes(ledger_paths)
            run["acked_while_blocked"] = outcomes.get("success", 0)
            batches = -(-records // batch)
            require(outcomes.get("success", 0) == batches,
                    f"{arm} did not ACK every batch while the sink was blocked: {outcomes}")
            run["queue_secrets"] = self.scan_queue_secrets(queue_dir)
            if arm == "a3":
                require(run["queue_secrets"] == 0, "a3 queue still contains raw secrets")
            run["collector_metrics"] = metrics_snapshot(ports[4])
            collector.stop(signal.SIGKILL)
            if delete_queue:
                shutil.rmtree(queue_dir, ignore_errors=True)  # planted loss
            require(control(control_port, "mode ok").startswith("mode=ok"), "sink unblock failed")
            collector = Child("collector",
                              [self.collector, "--config", str(HERE / "collector" / f"{arm}.yaml")],
                              self.env_for(trial_dir, ports, tokens, queue_dir),
                              trial_dir, usage)
            wait_for(lambda: collector.alive() and http(ports[4], "/metrics")[0] == 200,
                     f"{arm} Collector restart", 60)
            drain = self.drain(control_port, ports[4], records, arm, settle_s=2.0, wait_s=60)
        finally:
            if collector is not None:
                collector.stop()
            if sink is not None:
                sink.stop()
        verdict = self.reconcile(seed, arm, run_id, ledger_paths,
                                 trial_dir / "sink.db", trial_dir / "verdict.json")
        clean = self.clean(verdict)
        if delete_queue:
            # Planted loss: every intended record must be missing (full loss), not
            # merely a dirty verdict.
            ok = (not clean
                  and verdict["intent_record_count"] == records
                  and len(verdict["acked_missing"]) == records)
        else:
            ok = clean
        run.update(verdict=verdict, clean=clean, expected_clean=not delete_queue,
                   ok=ok, drain=drain,
                   sink_run_violations=drain.get("run_violations", 0),
                   process_usage=usage)
        return run

    def a0_blocked_trial(self, seed, records, batch, out_dir):
        ports = free_ports(5)
        trial_dir = Path(tempfile.mkdtemp(prefix="p1f-a0-", dir=out_dir))
        tokens = {"a": secrets.token_hex(16), "b": secrets.token_hex(16)}
        run_id = f"a0-{seed}-{secrets.token_hex(4)}"
        run = {"arm": "a0", "fault": "blocked_sink_no_success", "trial_dir": str(trial_dir), "run_id": run_id}
        sink = collector = None
        ledger_paths = []
        usage = []
        try:
            sink, collector, usage, _env, control_port = self._start(
                trial_dir, "a0", ports, tokens, run_id, trial_dir / "queue")
            require(control(control_port, "mode block").startswith("mode=block"), "sink block failed")
            self.run_gens("a0", run_id, seed, trial_dir, self.receiver_ports("a0", ports), tokens,
                          [("a", "logs", records, batch)], ledger_paths, concurrent=False)
        finally:
            if collector is not None:
                collector.stop()
            if sink is not None:
                sink.stop()
        outcomes = self.ledger_outcomes(ledger_paths)
        attempts = sum(outcomes.values())
        no_success = outcomes.get("success", 0) == 0
        run.update(ledger_outcomes=outcomes, attempts=attempts, no_success=no_success,
                   ok=(no_success and attempts > 0), process_usage=usage)
        return run

    def partial_trial(self, arm, seed, records, batch, modulus, out_dir):
        ports = free_ports(5)
        trial_dir = Path(tempfile.mkdtemp(prefix=f"p1p-{arm}-", dir=out_dir))
        tokens = {"a": secrets.token_hex(16), "b": secrets.token_hex(16)}
        run_id = f"{arm}-{seed}-{secrets.token_hex(4)}"
        run = {"arm": arm, "fault": "partial_reject", "modulus": modulus,
               "trial_dir": str(trial_dir), "run_id": run_id}
        sink = collector = None
        ledger_paths = []
        usage = []
        try:
            sink, collector, usage, _env, control_port = self._start(
                trial_dir, arm, ports, tokens, run_id, trial_dir / "queue",
                sink_mode="partial", modulus=modulus)
            self.run_gens(arm, run_id, seed, trial_dir, self.receiver_ports(arm, ports), tokens,
                          [("a", "logs", records, batch)], ledger_paths, concurrent=False)
            expected = records - sum(1 for s in range(1, records + 1) if s % modulus == 0)
            drain = self.drain(control_port, ports[4], expected, arm, settle_s=2.0, wait_s=120)
        finally:
            if collector is not None:
                collector.stop()
            if sink is not None:
                sink.stop()
        verdict = self.reconcile(seed, arm, run_id, ledger_paths,
                                 trial_dir / "sink.db", trial_dir / "verdict.json")
        # The discarded ACKed records must come from the sink's own rejections
        # (acked_discarded), with zero missing and zero rejected-present.
        ok = (not verdict["acked_missing"] and not verdict["rejected_present"]
              and verdict["sink_rejection_count"] > 0
              and len(verdict["acked_discarded"]) == verdict["sink_rejection_count"])
        run.update(verdict=verdict, ok=ok, clean=self.clean(verdict), process_usage=usage)
        return run

    def drop_reply_trial(self, arm, seed, records, batch, out_dir):
        ports = free_ports(5)
        trial_dir = Path(tempfile.mkdtemp(prefix=f"p1d-{arm}-", dir=out_dir))
        tokens = {"a": secrets.token_hex(16), "b": secrets.token_hex(16)}
        run_id = f"{arm}-{seed}-{secrets.token_hex(4)}"
        run = {"arm": arm, "fault": "commit_then_drop_reply", "trial_dir": str(trial_dir), "run_id": run_id}
        sink = collector = None
        ledger_paths = []
        usage = []
        try:
            sink, collector, usage, _env, control_port = self._start(
                trial_dir, arm, ports, tokens, run_id, trial_dir / "queue",
                sink_mode="commit_then_drop_reply", tokens_for_sink=tokens if arm == "a3" else None)
            self.run_gens(arm, run_id, seed, trial_dir, self.receiver_ports(arm, ports), tokens,
                          [("a", "logs", records, records)], ledger_paths, concurrent=False)
            def first_commit():
                return json.loads(control(control_port, "counts"))["committed"] >= records
            wait_for(first_commit, f"{arm} first sink commit", 60)
            # Bounded wait for the retried re-send to actually commit the same
            # batch again (duplicate identities), instead of a fixed sleep that
            # races the Collector's randomized 5s retry.
            def duplicate_committed():
                return json.loads(control(control_port, "counts"))["committed"] >= 2 * records
            wait_for(duplicate_committed, f"{arm} duplicate re-commit", 20)
        finally:
            if collector is not None:
                collector.stop()
            if sink is not None:
                sink.stop()
        verdict = self.reconcile(seed, arm, run_id, ledger_paths,
                                 trial_dir / "sink.db", trial_dir / "verdict.json")
        dups = len(verdict["duplicate_deliveries"])
        clean = self.clean(verdict)
        if arm == "a3":
            ok = (dups > 0
                  and not verdict["acked_missing"]
                  and not verdict["corrupt"]
                  and not verdict["redaction_breach"]
                  and not verdict["a3_transform_mismatch"]
                  and not verdict["record_id_unstable"])
        else:
            ok = (dups > 0 and not verdict["acked_missing"] and not verdict["corrupt"])
        run.update(verdict=verdict, duplicates=dups, ok=ok, clean=clean, process_usage=usage)
        return run

    def a3_wrong_claim_trial(self, seed, records, batch, out_dir):
        ports = free_ports(5)
        trial_dir = Path(tempfile.mkdtemp(prefix="p1w-a3-", dir=out_dir))
        tokens = {"a": secrets.token_hex(16), "b": secrets.token_hex(16)}
        run_id = f"a3-{seed}-{secrets.token_hex(4)}"
        run = {"arm": "a3", "fault": "wrong_tenant_claim", "trial_dir": str(trial_dir), "run_id": run_id}
        sink = collector = None
        usage = []
        counts = {}
        tenants = []
        try:
            sink, collector, usage, _env, control_port = self._start(
                trial_dir, "a3", ports, tokens, run_id, trial_dir / "queue",
                tokens_for_sink=tokens)
            # Records CLAIM tenant b but authenticate with token A to port A:
            # the trusted observer.tenant stamp must win and store them as
            # tenant a (never the client's claim).
            ledger_paths = []
            claim_ledger = trial_dir / "ledger-claim.jsonl"
            cmd = self.gen_cmd(run_id, seed, "a3", "b", "logs", records, batch,
                               f"http://127.0.0.1:{ports[0]}", claim_ledger, tokens["a"])
            require(subprocess.run(cmd, cwd=trial_dir, check=False, timeout=300).returncode == 0,
                    "wrong-claim generator failed")
            self.drain(control_port, ports[4], records, "a3", settle_s=2.0, wait_s=120)
            counts = json.loads(control(control_port, "counts"))
            tenants = json.loads(control(control_port, "tenants"))
        finally:
            if collector is not None:
                collector.stop()
            if sink is not None:
                sink.stop()
        run["auth_violations"] = counts.get("auth_violations", 0)
        run["committed_tenants"] = tenants
        # All committed under the trusted tenant a, zero auth violations.
        ok = (counts.get("auth_violations", 0) == 0
              and counts.get("committed", 0) >= records
              and all(t == "a" for t, _ in tenants) and bool(tenants))
        run["ok"] = bool(ok)
        run.update(process_usage=usage)
        return run

    def a2_batching_trial(self, seed, records, batch, out_dir):
        ports = free_ports(5)
        trial_dir = Path(tempfile.mkdtemp(prefix="p1b-a2-", dir=out_dir))
        tokens = {"a": secrets.token_hex(16), "b": secrets.token_hex(16)}
        run_id = f"a2-{seed}-{secrets.token_hex(4)}"
        run = {"arm": "a2", "fault": "delivery_batching", "trial_dir": str(trial_dir), "run_id": run_id}
        sink = collector = None
        usage = []
        counts = {}
        try:
            sink, collector, usage, _env, control_port = self._start(
                trial_dir, "a2", ports, tokens, run_id, trial_dir / "queue")
            ledger_paths = []
            self.run_gens("a2", run_id, seed, trial_dir, self.receiver_ports("a2", ports), tokens,
                          [("a", "logs", records, batch)], ledger_paths, concurrent=False)
            self.drain(control_port, ports[4], records, "a2", settle_s=2.0, wait_s=120)
            counts = json.loads(control(control_port, "counts"))
        finally:
            if collector is not None:
                collector.stop()
            if sink is not None:
                sink.stop()
        gen_batches = -(-records // batch)
        sink_requests = counts.get("requests", 0)
        # Batching must merge many 50-record requests into fewer downstream
        # requests (512..1024 items), so sink_requests < generator batches.
        run["sink_requests"] = sink_requests
        run["generator_batches"] = gen_batches
        run["committed"] = counts.get("committed", 0)
        run["ok"] = (sink_requests > 0 and sink_requests < gen_batches
                     and counts.get("committed", 0) >= records)
        run.update(process_usage=usage)
        return run


def metadata(binary, collector):
    info = {
        "git_head": subprocess.check_output(["git", "-C", ROOT, "rev-parse", "HEAD"], text=True).strip(),
        "git_status": subprocess.check_output(["git", "-C", ROOT, "status", "--short"], text=True),
        "host": platform.platform(),
        "logical_cpu": os.cpu_count(),
        "filesystem": filesystem(),
        "collector_version": subprocess.check_output([collector, "--version"], text=True).strip(),
        "collector_sha256": digest(Path(collector)),
        "p1_bench_sha256": digest(Path(binary)),
        "config_sha256": {arm: digest(HERE / "collector" / f"{arm}.yaml") for arm in ARMS},
        "not_run": NOT_RUN,
        "redaction_limit": ("top-level record attributes, log body, span-event attributes and "
                            "resource attributes only; nested map/array attribute values are not "
                            "masked by the pinned redactionprocessor"),
        "smoke_scope": {
            "arms": list(ARMS),
            "signals": ["logs", "traces", "logs+traces"],
            "tenants": ["a", "b"],
            "note": "records per tenant+signal and batch are set by --records/--batch",
        },
    }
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
    confirm_no_stale_children(out_dir)
    runner = Runner(str(args.bin.resolve()), str(args.collector.resolve()))
    result = {"mode": args.mode, "seed": args.seed, "records": args.records, "batch": args.batch,
              "metadata": metadata(str(args.bin.resolve()), str(args.collector.resolve())),
              "trials": []}
    failed = False

    try:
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
            def run_trial(name, fn, *fargs):
                nonlocal failed
                try:
                    run = fn(*fargs)
                    result["trials"].append(run)
                    if not run.get("ok", False):
                        failed = True
                    print(f"{name}: ok={run.get('ok')} clean={run.get('clean', 'n/a')}", flush=True)
                except Exception as exc:  # noqa: BLE001
                    failed = True
                    result["trials"].append({"fault": name, "error": str(exc)})
                    print(f"{name}: ERROR {exc}", file=sys.stderr, flush=True)

            for arm in ("a1", "a2", "a3"):
                run_trial(f"fault1/{arm}", runner.fault1_trial, arm, args.seed, args.records, args.batch, out_dir)
            run_trial("planted-loss/a1", runner.fault1_trial, "a1", args.seed, args.records, args.batch, out_dir, True)
            run_trial("a0-blocked", runner.a0_blocked_trial, args.seed, args.records, args.batch, out_dir)
            run_trial("partial/a1", runner.partial_trial, "a1", args.seed, args.records, args.batch, 3, out_dir)
            run_trial("drop-reply/a1", runner.drop_reply_trial, "a1", args.seed, args.records, args.batch, out_dir)
            run_trial("drop-reply/a3", runner.drop_reply_trial, "a3", args.seed, args.records, args.batch, out_dir)
            run_trial("wrong-claim/a3", runner.a3_wrong_claim_trial, args.seed, args.records, args.batch, out_dir)
            run_trial("a2-batching", runner.a2_batching_trial, args.seed, max(args.records, 2000), args.batch, out_dir)
    finally:
        reap_owned()
        (out_dir / "owned.pids").write_text(" ".join(str(p) for p in sorted(STARTED_PIDS)))

    result["failed"] = failed
    (out_dir / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(f"result: {out_dir / 'result.json'} failed={failed}")
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
