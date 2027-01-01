#!/usr/bin/env python3
"""Start the acktrace bbolt-trial build, send a fixed warm-up and one target
write, and record what check.py needs. Linux only, synthetic data only.

    drive.py rehearsal BINARY DIR [logs|spans]    without a tracer
    drive.py trace     BINARY DIR [logs|spans]    under strace; allowed once

The signal, logs unless given, is that of the warm-up and of the target.
DIR must not exist. A trace run first creates ../LIVE_TRACE_ATTEMPTED beside
DIR and refuses to run if it is there, so a failed attempt cannot be repeated.
"""

import base64
import hashlib
import http.client
import json
import os
import platform
import re
import secrets
import signal
import socket
import subprocess
import sys
import time

STRACE = ["/usr/bin/strace", "-f", "--decode-fds=path,socket", "-xx", "-s", "1048576", "-ttt", "-T"]
TENANT = "acktrace-tenant"
# The fixed warm-up: (tenant, payload bytes). The first write grows the file and
# leaves free pages, so the target write does not have to.
WARMUP = [("acktrace-pad", 150 * 1024), (TENANT, 64), (TENANT, 64), (TENANT, 64)]
SIGNALS = ("logs", "spans")


class UnixConnection(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("localhost", timeout=30)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


def request(sock, method, route, body=None):
    connection = UnixConnection(sock)
    try:
        connection.request(method, route, body=None if body is None else json.dumps(body))
        response = connection.getresponse()
        return response.status, response.read().decode()
    finally:
        connection.close()


def write_body(tenant, batch, number, payload, kind="logs"):
    text = lambda data: base64.b64encode(data).decode()
    row = {
        "id": f"row-{batch}",
        "time_ns": 1_000_000 + number,
        "trace": text(bytes([number + 1]) * 16),
        "promoted": text(b"synthetic"),
        "payload": text(payload),
    }
    return {"tenant": tenant, "signal": kind, "batch": batch, "rows": [row]}


def filesystem(path):
    """(type, mount point, options) of the mount holding path."""
    best = None
    with open("/proc/self/mountinfo") as f:
        for line in f:
            left, right = line.split(" - ")
            point, options = left.split()[4], left.split()[5]
            if os.path.commonpath([point, path]) == point and (best is None or len(point) >= len(best[1])):
                best = (right.split()[0], point, f"{options} {right.split()[2]}")
    return best


def database(path, pid):
    info = os.stat(path)
    held = []
    for name in os.listdir(f"/proc/{pid}/fd"):
        try:
            other = os.stat(f"/proc/{pid}/fd/{name}")
        except FileNotFoundError:
            continue
        if (other.st_dev, other.st_ino) == (info.st_dev, info.st_ino):
            held.append(int(name))
    return {"dev": info.st_dev, "ino": info.st_ino, "size": info.st_size, "nlink": info.st_nlink}, sorted(held)


def digest(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def run(mode, binary, directory, receipt, running):
    sock = os.path.join(directory, "s.sock")
    db = os.path.join(directory, "data", "store.db")
    os.mkdir(os.path.join(directory, "data"), 0o700)
    command = [binary, "serve", "-db", db, "-socket", sock]
    if mode == "trace":
        command = STRACE + ["-o", os.path.join(directory, "trace.strace"), "--"] + command
        # Taken before the tracer starts: whatever happens next was the attempt.
        lock = os.path.join(os.path.dirname(directory), "LIVE_TRACE_ATTEMPTED")
        with open(lock, "x") as f:
            f.write(directory + "\n")
    receipt.update(db_path=db, command=command, server_env={"GOMAXPROCS": "2"})
    with open(os.path.join(directory, "server.stderr"), "xb") as err:
        process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=err, stderr=err,
                                   env=receipt["server_env"], start_new_session=True)
    running.append(process)
    for _ in range(300):
        if os.path.exists(sock):
            break
        assert process.poll() is None, "the store did not start"
        time.sleep(0.1)
    time.sleep(0.5)
    status, body = request(sock, "GET", "/ready")
    assert status == 200, "not ready"
    receipt["ready"] = json.loads(body)
    assert receipt["ready"]["page_size"] == receipt["page_size"], "unexpected page size"
    assert not any(receipt["ready"][k] for k in ("no_sync", "no_grow_sync", "no_freelist_sync")), "unsafe settings"

    receipt["warmup_writes"] = len(WARMUP)
    for number, (tenant, size) in enumerate(WARMUP):
        status, body = request(sock, "POST", "/write",
                               write_body(tenant, f"warmup-{number}", number, b"x" * size, receipt["signal"]))
        assert (status, body) == (200, '{"replayed":false}\n'), f"warm-up write {number}: {status}"
    time.sleep(0.5)

    pid = process.pid
    if mode == "trace":
        with open(f"/proc/{pid}/task/{pid}/children") as f:
            children = f.read().split()
        assert len(children) == 1, "expected one traced process"
        pid = int(children[0])
    receipt["db_before"], receipt["db_fds_before"] = database(db, pid)
    receipt["batch"] = "ackbatch-" + secrets.token_hex(16)
    receipt["target_status"], receipt["target_body"] = request(
        sock, "POST", "/write",
        write_body(TENANT, receipt["batch"], len(WARMUP), b"synthetic target", receipt["signal"]))
    time.sleep(0.5)
    receipt["db_after"], receipt["db_fds_after"] = database(db, pid)

    process.stdin.close()  # the store exits 3 when its stdin ends
    receipt["server_exit"] = process.wait(timeout=60)


def arguments(argv):
    """(mode, binary, directory, signal) of a command line, or exit with the usage."""
    if len(argv) not in (4, 5) or argv[1] not in ("rehearsal", "trace"):
        sys.exit(__doc__)
    kind = argv[4] if len(argv) == 5 else "logs"
    if kind not in SIGNALS:
        sys.exit(__doc__)
    return argv[1], os.path.abspath(argv[2]), os.path.realpath(argv[3]), kind


def main():
    mode, binary, directory, chosen = arguments(sys.argv)
    home = os.path.realpath(os.environ["HOME"])
    assert os.path.commonpath([home, directory]) == home, "DIR must be under the home directory"
    os.umask(0o077)
    os.mkdir(directory, 0o700)
    kind, point, options = filesystem(directory)
    receipt = {
        "mode": mode,
        "signal": chosen,
        "page_size": os.sysconf("SC_PAGE_SIZE"),
        "filesystem": kind,
        "mount_point": point,
        "mount_options": options,
        "kernel": platform.release(),
        "machine": platform.machine(),
        "python": platform.python_version(),
        "strace": subprocess.run([STRACE[0], "-V"], capture_output=True, text=True).stdout.splitlines()[0],
        "binary_sha256": digest(binary),
        "driver_sha256": digest(__file__),
        "driver_argv": sys.argv,
        "started_unix": time.time(),
    }
    try:
        with open("/proc/sys/kernel/yama/ptrace_scope") as f:
            receipt["ptrace_scope"] = f.read().strip()
    except FileNotFoundError:
        receipt["ptrace_scope"] = None
    running = []
    def stop(number, _frame):
        raise SystemExit(f"stopped by signal {number}")

    for number in (signal.SIGALRM, signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        signal.signal(number, stop)  # so that the cleanup below runs
    signal.alarm(180)
    try:
        assert kind == "ext4", "not on ext4"
        run(mode, binary, directory, receipt, running)
    except BaseException as error:
        receipt["error"] = f"{type(error).__name__}: {error}"
        raise
    finally:
        for process in running:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
                receipt["killed"] = True
        messages = []
        stderr = os.path.join(directory, "server.stderr")
        if os.path.exists(stderr):
            with open(stderr, errors="replace") as f:
                messages = [line.strip() for line in f
                            if line.startswith("strace:") and not re.fullmatch(r"strace: Process \d+ attached\n?", line)]
        receipt["strace_messages"] = messages
        with open(os.path.join(directory, "receipt.json"), "x") as f:
            json.dump(receipt, f, indent=1)
        print(json.dumps({k: receipt.get(k) for k in
                          ("mode", "error", "server_exit", "target_status", "db_before", "db_after",
                           "db_fds_before", "db_fds_after", "strace_messages")}))


if __name__ == "__main__":
    main()
