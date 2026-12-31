"""Synthetic strace-shaped traces for check.py. They test the checker only; none
of them is evidence about the store.

    python3 -m unittest discover -s benchmarks/storage/bbolt/acktrace
"""

import json
import struct
import unittest

import check

PAGE = 4096
DB = b"/home/u/run/data/store.db"
BATCH = "ackbatch-0123456789abcdef"
READY = {"no_sync": False, "no_grow_sync": False, "no_freelist_sync": False, "freelist": "array", "page_size": PAGE}
OK = b'{"replayed":false}\n'


def h(data):
    return "".join(f"\\x{b:02x}" for b in data)


def fd_db(number=3):
    return f"{number}<{h(DB)}>"


def fd_sock(inode, number=4):
    return f'{number}<UNIX-STREAM:[{inode}->{inode + 1},"{h(b"/home/u/run/s.sock")}"]>'


def meta(txid, pgid=12):
    page = bytearray(PAGE)
    struct.pack_into("<QH", page, 0, txid % 2, 4)
    struct.pack_into("<III", page, 16, check.META_MAGIC, 2, PAGE)
    struct.pack_into("<QQ", page, 56, pgid, txid)
    return bytes(page)


def response(body):
    return b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n" % len(body) + body


class Trace:
    def __init__(self):
        self.rows = []
        self.tags = {}

    def add(self, tid, body, tag=None):
        if tag:
            self.tags.setdefault(tag, []).append(len(self.rows))
        self.rows.append(f"{tid}   1700000000.{len(self.rows):06d} {body}")

    def call(self, tid, text, ret="0", tag=None):
        self.add(tid, f"{text} = {ret} <0.000010>", tag)

    def pwrite(self, tid, buf, offset, tag=None):
        self.call(tid, f'pwrite64({fd_db()}, "{h(buf)}", {len(buf)}, {offset})', str(len(buf)), tag)

    def sync(self, tid, tag=None, name="fdatasync"):
        self.call(tid, f"{name}({fd_db()})", tag=tag)

    def marker(self, tid, name, tag=None):
        line = f"ACKTRACE {name}\n".encode()
        self.call(tid, f'write(2<{h(b"/home/u/run/server.stderr")}>, "{h(line)}", {len(line)})', str(len(line)), tag)

    def serve(self, tid, inode, request, reply):
        self.call(tid, f'accept4(6<UNIX-STREAM:[90,"{h(b"/home/u/run/s.sock")}"]>, {{sa_family=AF_UNIX}}, 112 => 2, SOCK_NONBLOCK)', fd_sock(inode))
        self.call(tid, f'read({fd_sock(inode)}, "{h(request)}", 4096)', str(len(request)))
        self.call(tid, f'write({fd_sock(inode)}, "{h(reply)}", {len(reply)})', str(len(reply)))

    def text(self, rows=None):
        return "".join(row + "\n" for row in (self.rows if rows is None else rows))


def post(batch):
    body = json.dumps({"tenant": "t", "signal": "logs", "batch": batch, "rows": [{"id": "r"}]}).encode()
    return b"POST /write HTTP/1.1\r\nHost: localhost\r\nContent-Length: %d\r\n\r\n" % len(body), body


def passing():
    t = Trace()
    # As traced: the program's arguments name the database.
    t.call(100, f'execve("{h(b"/home/u/bin")}", ["{h(b"-db")}", "{h(DB)}"], 0x1 /* 1 var */)')
    t.call(100, "clone(child_stack=0x1, flags=CLONE_VM|CLONE_THREAD)", "101")
    t.call(100, f'openat(AT_FDCWD<{h(b"/home/u")}>, "{h(DB)}", O_RDWR|O_CREAT|O_CLOEXEC, 0600)', fd_db())
    t.call(100, f"epoll_ctl(5<{h(b'anon_inode:[eventpoll]')}>, EPOLL_CTL_ADD, {fd_db()}, {{events=EPOLLIN|EPOLLET, data={{u32=1, u64=1}}}})",
           "-1 EPERM (Operation not permitted)")
    t.call(100, f"fcntl({fd_db()}, F_GETFL)", "0x20002 (flags O_RDWR|O_LARGEFILE)")
    t.call(100, f"flock({fd_db()}, LOCK_EX|LOCK_NB)")
    t.pwrite(100, bytes(4 * PAGE), 0)
    t.sync(100)
    t.call(100, f"mmap(NULL, 32768, PROT_READ, MAP_SHARED, {fd_db()}, 0)", "0xffff0000")
    t.serve(101, 200, b"GET /ready HTTP/1.1\r\n\r\n", response(json.dumps(READY).encode()))

    # One warm-up write that grows the file.
    head, body = post("warmup-0")
    t.call(101, f'accept4(6<UNIX-STREAM:[90,"{h(b"s")}"]>, {{sa_family=AF_UNIX}}, 112 => 2, SOCK_NONBLOCK)', fd_sock(300))
    t.call(101, f'read({fd_sock(300)}, "{h(head + body)}", 4096)', str(len(head + body)))
    t.marker(101, "mid-transaction")
    t.marker(101, "before-commit")
    t.call(101, f"ftruncate({fd_db()}, 65536)")
    t.sync(101, name="fsync")
    t.pwrite(101, bytes(PAGE), 4 * PAGE)
    t.sync(101)
    t.pwrite(101, meta(2), 0)
    t.sync(101)
    t.marker(101, "on-commit")
    t.marker(101, "after-commit")
    t.call(101, f'write({fd_sock(300)}, "{h(response(OK))}", {len(response(OK))})', str(len(response(OK))))

    # The target: headers and body in two reads, the first of them split.
    head, body = post(BATCH)
    t.call(100, f'accept4(6<UNIX-STREAM:[90,"{h(b"s")}"]>, {{sa_family=AF_UNIX}}, 112 => 2, SOCK_NONBLOCK)', fd_sock(400), "accept")
    t.add(100, f"read({fd_sock(400)},  <unfinished ...>", "request")
    t.add(101, "futex(0x1, FUTEX_WAIT_PRIVATE, 0, NULL <unfinished ...>", "wait")
    t.add(100, f'<... read resumed>"{h(head)}", 4096) = {len(head)} <0.000020>', "request")
    t.call(100, f'read({fd_sock(400)}, "{h(body)}", 4096)', str(len(body)), "request-body")
    t.call(100, f"read({fd_sock(400)}, 0x4000, 1)", "-1 EAGAIN (Resource temporarily unavailable)")
    t.call(100, f'write(7<{h(b"anon_inode:[eventfd]")}>, "{h(bytes(8))}", 8)', "8")
    t.marker(100, "mid-transaction", "mid")
    t.marker(100, "before-commit", "before-commit")
    t.call(100, f"fstat({fd_db()}, {{st_mode=S_IFREG|0600, st_size=65536, ...}})")
    t.pwrite(100, bytes(PAGE - len(BATCH)) + BATCH.encode(), 5 * PAGE, "data")
    t.add(100, f"fdatasync({fd_db()} <unfinished ...>", "data sync")
    t.add(100, "--- SIGURG {si_signo=SIGURG, si_code=SI_TKILL, si_pid=100, si_uid=501} ---")
    t.add(100, "<... fdatasync resumed>) = 0 <0.001000>", "data sync")
    t.pwrite(100, meta(3), PAGE, "meta")
    t.sync(100, "meta sync")
    t.marker(100, "on-commit", "on-commit")
    t.marker(100, "after-commit", "after-commit")
    reply = response(OK)
    t.call(100, f'write({fd_sock(400)}, "{h(reply)}", {len(reply)})', str(len(reply)), "response")
    t.call(100, f'read(0<{h(b"pipe:[7]")}>, "", 32768)')
    t.add(100, "exit_group(3)                     = ?", "exit")
    t.add(101, "<... futex resumed>)              = ?", "wait")
    t.add(101, "+++ exited with 3 +++", "exited")
    t.add(100, "+++ exited with 3 +++", "exited")

    state = {"dev": 1, "ino": 2, "size": 65536, "nlink": 1}
    receipt = {
        "mode": "trace", "filesystem": "ext4", "server_exit": 3, "strace_messages": [], "page_size": PAGE,
        "db_path": DB.decode(), "batch": BATCH, "db_before": state, "db_after": dict(state),
        "db_fds_before": [3], "db_fds_after": [3], "target_status": 200, "target_body": OK.decode(),
        "warmup_writes": 1, "ready": READY,
    }
    return t, receipt


class CheckTest(unittest.TestCase):
    def setUp(self):
        self.t, self.receipt = passing()

    def rejects(self, reason, rows=None, text=None, receipt=None):
        with self.assertRaisesRegex(check.Reject, reason):
            check.check(self.t.text(rows) if text is None else text, receipt or self.receipt)

    def index(self, tag, which=0):
        return self.t.tags[tag][which]

    def insert(self, before, body, tid=100):
        rows = list(self.t.rows)
        rows.insert(self.index(before), f"{tid}   1700000000.000000 {body}")
        return rows

    def replace(self, tag, old, new, which=0):
        rows = list(self.t.rows)
        i = self.index(tag, which)
        self.assertIn(old, rows[i])
        rows[i] = rows[i].replace(old, new, 1)
        return rows

    def test_passes_and_orders_the_chain(self):
        facts = check.check(self.t.text(), self.receipt)
        self.assertEqual(
            [s["step"] for s in facts["order"]],
            ["request", "mid-transaction", "before-commit", "data write 1", "data sync", "meta write",
             "meta sync", "on-commit", "after-commit", "response"])
        self.assertEqual((facts["txid"], facts["meta_offset"], facts["database_fd"], facts["socket_fd"]), (3, PAGE, 3, 4))
        self.assertEqual(len(facts["order"][4]["lines"]), 2)

    def test_every_mutant_of_a_passing_trace_is_rejected(self):
        facts = check.check(self.t.text(), self.receipt)
        results = check.run_mutants(self.t.text(), self.receipt, facts)
        expected = {
            "data-sync-absent": "two syncs",
            "meta-sync-absent": "two syncs",
            "data-sync-after-meta-write": "not after",
            "meta-sync-after-response": "not after|during the target",
            "data-sync-error": "data sync failed",
            "meta-sync-error": "meta sync failed",
            "truncated-after-response": "unpaired|exit_group",
            "truncated-mid-line": "cut inside|unreadable|unpaired|exit_group",
            "data-sync-wrong-fd": "two syncs",
            "early-ack": "not after",
        }
        self.assertEqual(set(results), set(expected))
        for name, pattern in expected.items():
            self.assertRegex(results[name], pattern, name)

    def test_unpaired_events(self):
        rows = list(self.t.rows)
        del rows[self.index("data sync", 1)]
        self.rejects("inside a call", rows)
        rows = list(self.t.rows)
        del rows[self.index("data sync", 0)]
        self.rejects("without its entry", rows)
        rows = list(self.t.rows)
        del rows[self.index("exited", 0)]
        self.rejects("unpaired calls|no exit line", rows)

    def test_short_failed_and_truncated_writes(self):
        self.rejects("short or failed", self.replace("data", f"= {PAGE} <", "= 100 <"))
        self.rejects("short or failed", self.replace("meta", f"= {PAGE} <", "= -1 EIO (Input/output error) <"))
        self.rejects("truncated", self.replace("data", f'", {PAGE},', f'"..., {PAGE},'))
        self.rejects("short or failed", self.replace("response", '= ', '= 1'))

    def test_extra_operations_in_the_window(self):
        extra = {
            "growth": f"ftruncate({fd_db()}, 131072) = 0",
            "mapping": f"mmap(NULL, 65536, PROT_READ, MAP_SHARED, {fd_db()}, 0) = 0xffff0000",
            "a third sync": f"fsync({fd_db()}) = 0",
        }
        for name, body in extra.items():
            with self.subTest(name):
                self.rejects("growth, mapping|two syncs", self.insert("response", body))
        page = bytes(PAGE)
        self.rejects("one meta write", self.insert("on-commit", f'pwrite64({fd_db()}, "{h(meta(4))}", {PAGE}, 0) = {PAGE}'))
        self.rejects("not after", self.insert("on-commit", f'pwrite64({fd_db()}, "{h(page)}", {PAGE}, {6 * PAGE}) = {PAGE}'))

    def test_second_descriptor_reopen_and_other_writes(self):
        self.rejects("on the database", self.insert("mid", f"dup3({fd_db()}, 9, 0) = {fd_db(9)}"))
        self.rejects("duplicates", self.insert("mid", f"fcntl({fd_db()}, F_DUPFD_CLOEXEC, 0) = {fd_db(9)}"))
        self.rejects("on the database", self.insert("mid", f"close({fd_db()}) = 0"))
        self.rejects("on the database", self.insert("mid", f'openat(AT_FDCWD<{h(b"/")}>, "{h(DB)}", O_RDWR) = {fd_db(9)}'))
        self.rejects("another descriptor", self.insert("mid", f"fdatasync({fd_db(9)}) = 0"))
        self.rejects("writable", self.insert("accept", f"mmap(NULL, 4096, PROT_READ|PROT_WRITE, MAP_SHARED, {fd_db()}, 0) = 0x1"))
        self.rejects("io_uring", self.insert("mid", "io_uring_enter(9, 1, 0, 0, NULL, 8) = 1"))

    def test_concurrent_and_premature_traffic(self):
        other = fd_sock(600, 8)
        self.rejects("other input", self.insert("mid", f'read({other}, "{h(b"x")}", 4096) = 1'))
        self.rejects("other output", self.insert("mid", f'write({other}, "{h(b"x")}", 1) = 1'))
        self.rejects("accept4", self.insert("mid", f"accept4(6, {{}}, 112, 0) = {other}"))
        early = f'write({fd_sock(400)}, "{h(b"HTTP/1.1 100 Continue")}", 21) = 21'
        self.rejects("not 200", self.insert("meta", early))
        early = f'write({fd_sock(400)}, "{h(response(OK))}", {len(response(OK))}) = {len(response(OK))}'
        self.rejects("not a first acknowledgement", self.insert("meta sync", early))

    def test_markers_and_identity(self):
        rows = list(self.t.rows)
        del rows[self.index("on-commit")]
        self.rejects("markers", rows)
        self.rejects("markers", self.insert("response", self.t.rows[self.index("on-commit")].split(" ", 4)[-1]))
        self.rejects("transaction after", self.replace("meta", h(meta(3)), h(meta(5))))
        self.rejects("holds the target batch", self.replace("data", h(BATCH.encode()), h(bytes(len(BATCH)))))

    def test_settings_receipt_and_process(self):
        for change, reason in [
            ({"filesystem": "tmpfs"}, "ext4"),
            ({"server_exit": 0}, "exit status"),
            ({"strace_messages": ["strace: oops"]}, "strace reported"),
            ({"db_after": {"dev": 1, "ino": 2, "size": 131072, "nlink": 1}}, "size changed"),
            ({"db_fds_after": [3, 9]}, "exactly one"),
            ({"target_body": '{"replayed":true}\n'}, "acknowledgement"),
            ({"db_fds_before": [5], "db_fds_after": [5]}, "disagree"),
            ({"page_size": 16384}, "page|meta"),
            ({"ready": dict(READY, no_sync=True)}, "disagree on /ready"),
        ]:
            with self.subTest(change):
                self.rejects(reason, receipt=dict(self.receipt, **change))
        self.rejects("another process", self.insert("mid", "clone(child_stack=NULL, flags=SIGCHLD) = 555"))
        self.rejects("no exit line", self.insert("mid", "clone(child_stack=0x1, flags=CLONE_THREAD) = 555"))
        self.rejects("did not exit normally", self.replace("exited", "exited with 3", "killed by SIGKILL"))


if __name__ == "__main__":
    unittest.main()
