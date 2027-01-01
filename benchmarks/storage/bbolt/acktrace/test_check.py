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


def page(number, flags, count, body=b"", overflow=0):
    """One bbolt page run: header, elements, data."""
    return (struct.pack("<QHHI", number, flags, count, overflow) + body).ljust((overflow + 1) * PAGE, b"\0")


def leaf_body(items):
    """items: (is a bucket, key, value). An element's position counts from itself."""
    elements, data = b"", b""
    for i, (bucket, key, value) in enumerate(items):
        elements += struct.pack("<IIII", bucket, 16 * (len(items) - i) + len(data), len(key), len(value))
        data += key + value
    return elements + data


def leaf(number, items, overflow=0):
    return page(number, check.LEAF, len(items), leaf_body(items), overflow)


def branch(number, children):
    elements, keys = b"", b""
    for i, (key, child) in enumerate(children):
        elements += struct.pack("<IIQ", 16 * (len(children) - i) + len(keys), len(key), child)
        keys += key
    return page(number, check.BRANCH, len(children), elements + keys)


def freelist(number, free):
    return page(number, check.FREELIST, len(free), struct.pack(f"<{len(free)}Q", *free))


def bucket(root):
    return struct.pack("<QQ", root, 0)


def inline(items):
    """A bucket small enough to live in its parent: no root page of its own."""
    return bucket(0) + struct.pack("<QHHI", 0, check.LEAF, len(items), 0) + leaf_body(items)


def meta(txid, root, free_page, pgid):
    body = struct.pack("<IIIIQQQQQQ", check.META_MAGIC, 2, PAGE, 0, root, 0, free_page, pgid, txid, 0)
    return page(txid % 2, 4, 0, body)


def tenant(number, batches, logs):
    return leaf(number, [(1, b"batches", inline([(0, b, bytes(32)) for b in batches])), (1, b"logs", bucket(logs))])


# A new file, then the warm-up's transaction 2: a root, a tenant bucket holding
# an inline one, and a branch over a two-page leaf and a one-page leaf.
INIT = (meta(0, 3, 2, 4)[:PAGE] + meta(1, 3, 2, 4) + freelist(2, []) + leaf(3, []))
WARM = [
    leaf(4, [(1, b"t", bucket(5))]),
    tenant(5, [b"warmup-0"], 6),
    branch(6, [(b"a", 7), (b"b", 9)]),
    leaf(7, [(0, b"a", bytes(PAGE))], overflow=1),
    leaf(9, [(0, b"b", b"small")]),
    freelist(10, [2, 3]),
]
WARM_META = meta(2, 4, 10, 11)
TARGET_META = meta(3, 12, 13, 14)


def target_pages(row_leaf):
    """Transaction 3 by copy on write: the small leaf and everything above it."""
    free = sorted({2, 4, 5, 6, 9, 10} - {row_leaf})
    pages = {
        row_leaf: leaf(row_leaf, [(0, b"b", b"small"), (0, b"row-" + BATCH.encode(), b"x")]),
        3: branch(3, [(b"a", 7), (b"b", row_leaf)]),
        11: tenant(11, [BATCH.encode(), b"warmup-0"], 3),
        12: leaf(12, [(1, b"t", bucket(11))]),
        13: freelist(13, free),
    }
    return sorted(pages.items())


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


def post(batch, signal="logs"):
    """A write request, without the signal key if `signal` is None."""
    request = {"tenant": "t", "signal": signal, "batch": batch, "rows": [{"id": "r"}]}
    body = json.dumps({k: v for k, v in request.items() if v is not None}).encode()
    return b"POST /write HTTP/1.1\r\nHost: localhost\r\nContent-Length: %d\r\n\r\n" % len(body), body


def passing(row_leaf=2, signal="logs", sent="as the receipt"):
    sent = signal if sent == "as the receipt" else sent
    t = Trace()
    # As traced: the program's arguments name the database.
    t.call(100, f'execve("{h(b"/home/u/bin")}", ["{h(b"-db")}", "{h(DB)}"], 0x1 /* 1 var */)')
    t.call(100, "clone(child_stack=0x1, flags=CLONE_VM|CLONE_THREAD)", "101")
    t.call(100, f'openat(AT_FDCWD<{h(b"/home/u")}>, "{h(DB)}", O_RDWR|O_CREAT|O_CLOEXEC, 0600)', fd_db())
    t.call(100, f"epoll_ctl(5<{h(b'anon_inode:[eventpoll]')}>, EPOLL_CTL_ADD, {fd_db()}, {{events=EPOLLIN|EPOLLET, data={{u32=1, u64=1}}}})",
           "-1 EPERM (Operation not permitted)")
    t.call(100, f"fcntl({fd_db()}, F_GETFL)", "0x20002 (flags O_RDWR|O_LARGEFILE)")
    t.call(100, f"flock({fd_db()}, LOCK_EX|LOCK_NB)")
    t.pwrite(100, INIT, 0)
    t.sync(100)
    t.call(100, f"mmap(NULL, 32768, PROT_READ, MAP_SHARED, {fd_db()}, 0)", "0xffff0000")
    t.serve(101, 200, b"GET /ready HTTP/1.1\r\n\r\n", response(json.dumps(READY).encode()))

    # One warm-up write that grows the file.
    head, body = post("warmup-0", sent)
    t.call(101, f'accept4(6<UNIX-STREAM:[90,"{h(b"s")}"]>, {{sa_family=AF_UNIX}}, 112 => 2, SOCK_NONBLOCK)', fd_sock(300))
    t.call(101, f'read({fd_sock(300)}, "{h(head + body)}", 4096)', str(len(head + body)))
    t.marker(101, "mid-transaction")
    t.marker(101, "before-commit")
    t.call(101, f"ftruncate({fd_db()}, 65536)")
    t.sync(101, name="fsync")
    for buf in WARM:
        t.pwrite(101, buf, struct.unpack_from("<Q", buf)[0] * PAGE, "warm")
    t.sync(101)
    t.pwrite(101, WARM_META, 0)
    t.sync(101)
    t.marker(101, "on-commit")
    t.marker(101, "after-commit")
    t.call(101, f'write({fd_sock(300)}, "{h(response(OK))}", {len(response(OK))})', str(len(response(OK))))

    # The target: headers and body in two reads, the first of them split.
    head, body = post(BATCH, sent)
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
    for number, buf in target_pages(row_leaf):
        t.pwrite(100, buf, number * PAGE, "data")
    t.add(100, f"fdatasync({fd_db()} <unfinished ...>", "data sync")
    t.add(100, "--- SIGURG {si_signo=SIGURG, si_code=SI_TKILL, si_pid=100, si_uid=501} ---")
    t.add(100, "<... fdatasync resumed>) = 0 <0.001000>", "data sync")
    t.pwrite(100, TARGET_META, PAGE, "meta")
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
        "warmup_writes": 1, "ready": READY, "signal": signal,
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
            ["request", "mid-transaction", "before-commit", *(f"data write {i}" for i in range(1, 6)),
             "data sync", "meta write", "meta sync", "on-commit", "after-commit", "response"])
        self.assertEqual(
            [(r["page"], r["role"], r["holds_batch"]) for r in facts["required_runs"]],
            [(2, "leaf", True), (3, "branch", False), (11, "leaf", True), (12, "root", False), (13, "freelist", False)])
        self.assertEqual((facts["txid"], facts["meta_offset"], facts["database_fd"], facts["socket_fd"]), (3, PAGE, 3, 4))
        self.assertEqual(facts["previous_txid"], 2)
        self.assertEqual(len(facts["order"][8]["lines"]), 2)

    def test_the_target_signal_must_be_the_receipts(self):
        for signal in ("logs", "spans"):
            self.t, self.receipt = passing(signal=signal)
            self.assertEqual(check.check(self.t.text(), self.receipt)["signal"], signal)
        # Now a spans trace and receipt.
        self.rejects("not the receipt's", receipt={**self.receipt, "signal": "logs"})
        for value in ("metrics", "", None):
            self.rejects("receipt names no known signal", receipt={**self.receipt, "signal": value})
        legacy = {k: v for k, v in self.receipt.items() if k != "signal"}
        self.rejects("not the receipt's", receipt=legacy)

        # A receipt without the key, as PR 82's is, means logs.
        self.t, self.receipt = passing()
        legacy = {k: v for k, v in self.receipt.items() if k != "signal"}
        self.assertEqual(check.check(self.t.text(), legacy)["signal"], "logs")
        self.rejects("not the receipt's", receipt={**self.receipt, "signal": "spans"})

        for sent in (None, "metrics"):
            self.t, self.receipt = passing(sent=sent)
            self.rejects("request names no known signal")
            legacy = {k: v for k, v in self.receipt.items() if k != "signal"}
            self.rejects("request names no known signal", receipt=legacy)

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
            "leaf-write-absent-page-2": "page 2 of the new tree or freelist was not written",
            "branch-write-absent-page-3": "page 3 of the new tree or freelist was not written",
            "leaf-write-absent-page-11": "page 11 of the new tree or freelist was not written",
            "root-write-absent-page-12": "page 12 of the new tree or freelist was not written",
            "freelist-write-absent-page-13": "page 13 of the new tree or freelist was not written",
            "only-batch-page-2-written": "was not written",
            "only-batch-page-11-written": "was not written",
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
        second = meta(4, 12, 13, 14)
        self.rejects("one meta write", self.insert("on-commit", f'pwrite64({fd_db()}, "{h(second)}", {PAGE}, 0) = {PAGE}'))

    def written(self, number, buf):
        return f'pwrite64({fd_db()}, "{h(buf)}", {len(buf)}, {number * PAGE}) = {len(buf)}'

    def test_data_writes_must_be_exactly_the_new_pages(self):
        for which, (number, _) in enumerate(target_pages(2)):
            with self.subTest(absent=number):
                rows = list(self.t.rows)
                del rows[self.index("data", which)]
                self.rejects(f"page {number} of the new tree or freelist was not written", rows)
        pages = dict(target_pages(2))
        self.rejects("written twice", self.insert("data sync", self.written(12, pages[12])))
        # A page nothing refers to: a freed one, a live unchanged one, and a new one.
        for number in (4, 9):
            with self.subTest(unexpected=number):
                self.rejects(rf"unexpected data writes at pages \[{number}\]",
                             self.insert("data sync", self.written(number, leaf(number, []))))
        rows = list(self.t.rows)
        rows.insert(self.index("meta"), rows.pop(self.index("data", 4)))
        self.rejects("data sync is not after data write 5", rows)

    def test_pages_that_do_not_agree_are_rejected(self):
        pages = dict(target_pages(2))
        for reason, which, number, buf in [
            ("page 2 is not the page", 0, 2, leaf(7, [])),
            ("page 13 is not the page", 4, 13, leaf(13, [])),
            ("neither reachable nor free", 4, 13, freelist(13, [4, 5, 6, 9])),
            ("neither reachable nor free", 4, 13, freelist(13, [2, 4, 5, 6, 9, 10])),
            ("neither reachable nor free", 2, 11, tenant(11, [BATCH.encode()], 6)),
            ("referred to twice", 1, 3, branch(3, [(b"a", 7), (b"b", 7)])),
            ("outside the database", 1, 3, branch(3, [(b"a", 7), (b"b", 99)])),
            ("shorter than its contents", 4, 13, page(13, check.FREELIST, 9999)),
            ("points past its page", 3, 12, page(12, check.LEAF, 1, struct.pack("<IIII", 1, 16, 9999, 16))),
        ]:
            with self.subTest(reason, page=number):
                self.rejects(reason, self.replace("data", h(pages[number]), h(buf), which))

    def test_previous_transaction_must_be_in_the_trace(self):
        rows = list(self.t.rows)
        del rows[self.index("warm", 4)]
        self.rejects("page 9 of the previous transaction was never written", rows)

    def test_a_page_of_the_previous_transaction_is_not_reused(self):
        # Page 10 is the previous freelist, still needed if this commit is lost.
        t, receipt = passing(row_leaf=10)
        with self.assertRaisesRegex(check.Reject, "was overwritten"):
            check.check(t.text(), receipt)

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
        self.rejects("transaction after", self.replace("meta", h(TARGET_META), h(meta(5, 12, 13, 14))))
        rows = list(self.t.rows)
        for which in (0, 2):
            i = self.index("data", which)
            rows[i] = rows[i].replace(h(BATCH.encode()), h(bytes(len(BATCH))))
        self.rejects("holds the target batch", rows)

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
