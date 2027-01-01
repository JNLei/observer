"""The driver's signal selection, through main() with fakes. No store or tracer
is started.

    python3 -m unittest discover -s benchmarks/storage/bbolt/acktrace
"""

import json
import os
import tempfile
import unittest
from unittest import mock

import drive

READY = {"no_sync": False, "no_grow_sync": False, "no_freelist_sync": False,
         "page_size": os.sysconf("SC_PAGE_SIZE")}


class Process:
    """A store that was never started: it only leaves the socket file."""

    # No such process group. os.killpg is replaced as well: nothing here may signal.
    pid = 2**31 - 1

    def __init__(self, command, **_):
        open(command[command.index("-socket") + 1], "x").close()
        self.stdin = mock.Mock()
        self.returncode = None

    def poll(self):
        return self.returncode

    def wait(self, timeout=None):
        self.returncode = 3
        return self.returncode


def driven(*extra):
    """The write bodies and the receipt of one rehearsal with these arguments."""
    bodies = []

    def request(_sock, method, _route, body=None):
        if method == "GET":
            return 200, json.dumps(READY)
        bodies.append(body)
        return 200, '{"replayed":false}\n'

    held = ({"dev": 1, "ino": 2, "size": 3, "nlink": 1}, [3])
    with tempfile.TemporaryDirectory() as home:
        binary, directory = os.path.join(home, "binary"), os.path.join(home, "run")
        open(binary, "x").close()
        argv = ["drive.py", "rehearsal", binary, directory, *extra]
        before = os.umask(0o077)
        try:
            with mock.patch.object(drive.os, "killpg") as killpg, \
                    mock.patch.dict(os.environ, {"HOME": home}), \
                    mock.patch.object(drive.sys, "argv", argv), \
                    mock.patch.object(drive.signal, "signal"), \
                    mock.patch.object(drive.signal, "alarm"), \
                    mock.patch.object(drive.subprocess, "run", return_value=mock.Mock(stdout="strace x\n")), \
                    mock.patch.object(drive.subprocess, "Popen", Process), \
                    mock.patch.object(drive.time, "sleep"), \
                    mock.patch.object(drive, "filesystem", return_value=("ext4", "/", "rw")), \
                    mock.patch.object(drive, "request", request), \
                    mock.patch.object(drive, "database", return_value=held), \
                    mock.patch("builtins.print"):
                drive.main()
            killpg.assert_not_called()
        finally:
            os.umask(before)
        with open(os.path.join(directory, "receipt.json")) as f:
            return bodies, json.load(f)


class SignalTest(unittest.TestCase):
    def test_the_warmup_and_the_target_use_the_chosen_signal(self):
        for extra, kind in (((), "logs"), (("logs",), "logs"), (("spans",), "spans")):
            bodies, receipt = driven(*extra)
            self.assertEqual(len(bodies), len(drive.WARMUP) + 1)
            self.assertEqual({body["signal"] for body in bodies}, {kind})
            self.assertTrue(bodies[-1]["batch"].startswith("ackbatch-"))
            self.assertEqual((receipt["signal"], receipt["filesystem"]), (kind, "ext4"))

    def test_logs_is_the_default_and_nothing_else_is_taken(self):
        command = ["drive.py", "trace", "binary", "directory"]
        self.assertEqual(drive.arguments(command)[3], "logs")
        self.assertEqual(drive.arguments(command + ["spans"])[3], "spans")
        self.assertEqual(drive.write_body("t", "b", 0, b"x")["signal"], "logs")
        for wrong in (command + ["metrics"], command + ["spans", "extra"], command[:3]):
            with self.assertRaises(SystemExit):
                drive.arguments(wrong)


if __name__ == "__main__":
    unittest.main()
