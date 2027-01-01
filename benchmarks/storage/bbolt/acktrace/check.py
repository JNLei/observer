#!/usr/bin/env python3
"""Fail-closed check of one strace of the acktrace bbolt-trial build.

Input is the output of
    strace -f --decode-fds=path,socket -xx -s 1048576 -ttt -T -o TRACE
and the driver's receipt. It passes only when the trace shows, for the one
target write: data pwrites, a successful sync, one meta page pwrite, a second
successful sync, the commit and return markers, and only then the first response
byte. The data pwrites must be exactly the page runs that the new meta page's
tree and freelist have and the previous one's do not, both read from the pwrite
buffers in the trace. Anything missing, unexpected or unreadable rejects the
trace.

Order is the order of trace lines. A system call split into "unfinished" and
"resumed" enters at the first line and exits at the second. The stopped thread
cannot go on until strace has handled its exit, so what it causes is printed
later. "A before B" below always means A's exit line precedes B's entry line.

    check.py TRACE RECEIPT [--mutants DIR]
"""

import argparse
import hashlib
import json
import os
import re
import struct
import sys

LINE = re.compile(r"^(\d+) +(\d+\.\d+) (.*)$")
START = re.compile(r"^([a-z_][a-z0-9_]*|\?\?\?)\(")
RESUMED = re.compile(r"^<\.\.\. ([a-z_][a-z0-9_]*|\?\?\?) resumed>(.*)$")
UNFINISHED = " <unfinished ...>"
DURATION = re.compile(r" <(?:\d+\.\d+|unavailable)>$")
RETURN = re.compile(r"\)\s+= ")
STRING = re.compile(r'"((?:[^"\\]|\\.)*)"(\.\.\.)?')
ESCAPE = re.compile(r'\\(x[0-9a-fA-F]{2}|[0-7]{1,3}|.)')
ANNOTATION = re.compile(r"(?:(?<![\w])(\d+)|AT_FDCWD)<")
SOCKET = re.compile(r"(?:socket|UNIX[A-Z-]*|TCP[A-Z0-9-]*|UDP[A-Z0-9-]*|NETLINK[A-Z-]*):\[")
# Calls that move no file or socket data. Only these may be left without a
# result by the process exiting under them.
AT_EXIT = {
    "futex", "epoll_pwait", "epoll_wait", "nanosleep", "restart_syscall", "exit", "exit_group",
    "madvise", "sched_yield", "tgkill", "getpid", "gettid", "rt_sigprocmask", "rt_sigreturn", "???",
}
# Calls on the database descriptor that change nothing.
DB_INERT = {"fcntl", "epoll_ctl", "flock", "fstat", "newfstatat", "statx", "pread64", "mmap"}
SYNCS = {"fdatasync", "fsync"}
NEVER = {
    "io_uring_setup", "io_uring_enter", "io_uring_register", "io_submit", "io_setup",
    "msync", "sync", "syncfs", "sync_file_range", "fork", "vfork", "ptrace",
    "pidfd_getfd", "process_vm_writev",
}
SENDS = {"write", "writev", "pwrite64", "pwritev", "pwritev2", "sendto", "sendmsg", "sendmmsg", "sendfile", "splice"}
RECEIVES = {"read", "readv", "recvfrom", "recvmsg", "recvmmsg"}
MARKERS = ["mid-transaction", "before-commit", "on-commit", "after-commit"]
META_MAGIC = 0xED0CDAED
BRANCH, LEAF, FREELIST = 0x01, 0x02, 0x10
KINDS = {BRANCH: "branch", LEAF: "leaf", FREELIST: "freelist"}
EXIT_CODE = 3  # bbolt-trial's exit when its stdin closes


class Reject(Exception):
    pass


def need(condition, reason):
    if not condition:
        raise Reject(reason)


def unescape(text):
    def one(match):
        code = match.group(1)
        if code[0] == "x" and len(code) == 3:
            return chr(int(code[1:], 16))
        if code[0] in "01234567":
            return chr(int(code, 8))
        return {"n": "\n", "r": "\r", "t": "\t", "f": "\f", "v": "\v"}.get(code, code)

    return ESCAPE.sub(one, text).encode("latin-1")


def annotations(text, spans=None):
    """Every N<...> descriptor annotation: (fd or None, "path" or "socket", value).

    spans, if given, collects where each annotation's content lies."""
    found = []
    at = 0
    while match := ANNOTATION.search(text, at):
        start = match.end()
        socket = SOCKET.match(text, start)
        end = text.find("]>" if socket else ">", start)
        need(end >= 0, "unterminated descriptor annotation")
        fd = None if match.group(1) is None else int(match.group(1))
        if spans is not None:
            spans.append((start, end + 1 if socket else end))
        if socket:
            inode = re.match(r"\d+", text[socket.end():end])
            need(inode, "socket annotation without an inode")
            found.append((fd, "socket", int(inode.group())))
            at = end + 2
        else:
            value = unescape(text[start:end])
            at = end + 1
            if text.startswith("(deleted)", at):
                value += b"(deleted)"
            # strace's name for a socket it could not look up further.
            unresolved = re.fullmatch(rb"socket:\[(\d+)\]", value)
            found.append((fd, "socket", int(unresolved.group(1))) if unresolved else (fd, "path", value))
    return found


class Call:
    def __init__(self, tid, name, text, entry, end):
        self.tid, self.name, self.text, self.entry, self.exit = tid, name, text, entry, end

    def finish(self):
        text = DURATION.sub("", self.text)
        matches = list(RETURN.finditer(text))
        need(matches, f"line {self.entry + 1}: no return value")
        last = matches[-1]
        self.args = text[text.index("(") + 1:last.start()]
        self.ret = text[last.end():].strip()
        value = re.match(r"-?(?:0x[0-9a-f]+|\d+)", self.ret)
        self.value = None if value is None else int(value.group(), 0)
        spans = []
        self.fds = annotations(self.args, spans)
        self.ret_fds = annotations(self.ret)
        # A socket annotation quotes its path, which is not an argument.
        bare = self.args
        for start, end in reversed(spans):
            bare = bare[:start] + bare[end:]
        self.strings = [(unescape(m.group(1)), bool(m.group(2))) for m in STRING.finditer(bare)]
        first = re.match(r"(\d+)(?:<|,|$)", self.args)
        self.fd = None if first is None else int(first.group(1))

    def socket(self):
        """The socket inode of the first argument, if it is a socket."""
        if self.fds and self.fd is not None and self.fds[0][0] == self.fd and self.fds[0][1] == "socket":
            return self.fds[0][2]
        return None

    def data(self):
        """The bytes a read or write moved, checked against its return value."""
        need(len(self.strings) == 1, f"line {self.entry + 1}: {self.name} without one buffer")
        value, cut = self.strings[0]
        need(not cut, f"line {self.entry + 1}: {self.name} buffer truncated")
        return value


def parse(text):
    """The calls in entry order, and each thread's exit."""
    need(text.endswith("\n"), "trace is cut inside its last line")
    calls, pending, exited = [], {}, {}
    for index, line in enumerate(text[:-1].split("\n")):
        match = LINE.match(line)
        need(match, f"line {index + 1}: unreadable")
        tid, body = int(match.group(1)), match.group(3)
        need(tid not in exited, f"line {index + 1}: thread seen after its exit")
        if body.startswith("+++ "):
            code = re.fullmatch(r"\+\+\+ exited with (\d+) \+\+\+", body)
            need(code, f"line {index + 1}: thread did not exit normally: {body}")
            exited[tid] = (int(code.group(1)), index)
            if tid in pending:
                call = pending.pop(tid)
                need(call.name in AT_EXIT, f"line {call.entry + 1}: unpaired {call.name}")
        elif body.startswith("--- "):
            need(body.startswith("--- SIGURG "), f"line {index + 1}: unexpected signal")
        elif body.startswith("<... "):
            resumed = RESUMED.match(body)
            need(resumed, f"line {index + 1}: unreadable resumption")
            need(tid in pending and pending[tid].name == resumed.group(1), f"line {index + 1}: resumption without its entry")
            call = pending.pop(tid)
            call.text += resumed.group(2).replace(UNFINISHED, "")
            call.exit = index
        else:
            start = START.match(body)
            need(start, f"line {index + 1}: unreadable call")
            need(tid not in pending, f"line {index + 1}: entry while the thread is inside a call")
            if body.endswith(UNFINISHED):
                pending[tid] = Call(tid, start.group(1), body[: -len(UNFINISHED)], index, None)
                calls.append(pending[tid])
            else:
                calls.append(Call(tid, start.group(1), body, index, index))
    need(not pending, "unpaired calls at the end of the trace")
    leaving = next((c.entry for c in calls if c.name == "exit_group"), None)
    done = []
    for call in calls:
        lost = leaving is not None and call.entry >= leaving
        need(call.name != "???" or lost, f"line {call.entry + 1}: unknown call")
        if call.exit is None:  # still inside it when its thread exited
            continue
        call.finish()
        if call.value is None:
            need(call.ret.startswith("?") and call.name in AT_EXIT, f"line {call.entry + 1}: {call.name} has no result")
        done.append(call)
    return done, exited


def check_process(calls, exited):
    need(calls and calls[0].name == "execve" and calls[0].value == 0, "trace does not start with execve")
    need(sum(c.name in {"execve", "execveat"} for c in calls) == 1, "a second program ran")
    exits = [c for c in calls if c.name == "exit_group"]
    need(len(exits) == 1 and exits[0].args == str(EXIT_CODE), "no single exit_group with the expected status")
    seen = {c.tid for c in calls}
    for call in calls:
        need(call.name not in NEVER, f"line {call.entry + 1}: {call.name}")
        if call.name in {"clone", "clone3"} and call.value and call.value > 0:
            need("CLONE_THREAD" in call.args, "the store started another process")
            seen.add(call.value)
    for tid in seen:
        need(tid in exited, f"thread {tid} has no exit line")
    need(all(code == EXIT_CODE for code, _ in exited.values()), "a thread exited with another status")
    return exits[0]


def touches(call, path):
    return (any(kind == "path" and value.startswith(path) for _, kind, value in call.fds + call.ret_fds)
            or any(value == path for value, _ in call.strings))


def database_calls(calls, path):
    """Every call on the database file; exactly one open, no second descriptor."""
    # The one execve, checked in check_process, names the file in its arguments.
    mine = [c for c in calls if c.name != "execve" and touches(c, path)]
    need(mine, "the database never appears")
    opened = mine[0]
    need(opened.name == "openat" and opened.value is not None and opened.value >= 0
         and opened.ret_fds == [(opened.value, "path", path)], "the first database call is not its open")
    rest = []
    for call in mine[1:]:
        where = f"line {call.entry + 1}: {call.name} on the database"
        need(call.name in DB_INERT | SYNCS | {"pwrite64", "ftruncate"}, where)
        need(all(value == path and fd == opened.value for fd, kind, value in call.fds
                 if kind == "path" and value.startswith(path)), f"{where}: another descriptor or name")
        # These name the file in a later argument. Go's os.OpenFile offers the
        # descriptor to its poller with epoll_ctl, which refuses a regular file.
        need(call.fd == opened.value or call.name in {"mmap", "epoll_ctl", "newfstatat", "statx"},
             f"{where}: not on the one descriptor")
        if call.name == "fcntl":
            need(re.search(r"F_(GETFL|SETFL|GETFD|SETFD)\b", call.args), f"{where}: duplicates or locks")
        if call.name == "mmap":
            need("PROT_WRITE" not in call.args, f"{where}: writable mapping")
        rest.append(call)
    return opened.value, rest


def meta_page(call, page_size):
    """The page number, high water mark, transaction, root and freelist of a meta page pwrite."""
    buf = call.data()
    need(len(buf) == page_size, "meta write is not one page")
    number, flags = struct.unpack_from("<QH", buf, 0)
    magic, version, size = struct.unpack_from("<III", buf, 16)
    pgid, txid = struct.unpack_from("<QQ", buf, 16 + 40)
    need(flags == 0x04 and magic == META_MAGIC and version == 2 and size == page_size, "not a meta page")
    root, = struct.unpack_from("<Q", buf, 16 + 16)
    freelist, = struct.unpack_from("<Q", buf, 16 + 32)
    return number, pgid, txid, root, freelist


def unpack(fmt, buf, at):
    need(at + struct.calcsize(fmt) <= len(buf), "a page is shorter than its contents say")
    return struct.unpack_from(fmt, buf, at)


def walk(root, freelist, high, page_size, fetch):
    """The page runs of one transaction, {first page: (pages, flags)}: its tree
    and its freelist. fetch(page) gives the bytes of the run that starts there.

    Every page below the high water mark must be in exactly one run or in the
    freelist, which is bbolt's own consistency rule."""
    runs = {}

    def load(page, kinds):
        need(2 <= page < high, f"page {page} is outside the database")
        need(page not in runs, f"page {page} is referred to twice")
        buf = fetch(page)
        number, flags, count, overflow = unpack("<QHHI", buf, 0)
        need(number == page and flags in kinds and len(buf) == (overflow + 1) * page_size
             and page + overflow < high, f"page {page} is not the page that is referred to")
        runs[page] = (overflow + 1, flags)
        return buf, flags, count

    def elements(buf, flags, count):
        for i in range(count):
            at = 16 + 16 * i
            if flags == BRANCH:
                tree(unpack("<Q", buf, at + 8)[0])
                continue
            bucket, pos, ksize, vsize = unpack("<IIII", buf, at)
            need(at + pos + ksize + vsize <= len(buf), "a leaf element points past its page")
            if not bucket & 1:
                continue
            value = buf[at + pos + ksize:at + pos + ksize + vsize]
            child, = unpack("<Q", value, 0)
            if child:
                tree(child)
                continue
            inline = value[16:]  # a small bucket's one leaf page, kept in its parent
            _, kind, inner, _ = unpack("<QHHI", inline, 0)
            need(kind == LEAF, "an inline bucket is not a leaf")
            elements(inline, kind, inner)

    def tree(page):
        elements(*load(page, {BRANCH, LEAF}))

    tree(root)
    buf, _, count = load(freelist, {FREELIST})
    start = 16
    if count == 0xFFFF:
        count, start = unpack("<Q", buf, 16)[0], 24
    free = list(unpack(f"<{count}Q", buf, start))
    used = [p for first, (length, _) in runs.items() for p in range(first, first + length)]
    need(sorted(used + free) == list(range(2, high)), "pages neither reachable nor free, or both")
    return runs, set(free)


def commit_pages(history, data, previous, meta, page_size):
    """Require the target's data writes to be exactly the new transaction's runs.

    history is every earlier pwrite of the database, data the target's data
    pwrites, previous and meta the two meta pages."""
    pages = {}
    for call in history:
        offset, length = pwrite(call)
        buf = call.data()
        need(len(buf) == length and offset % page_size == 0 and length % page_size == 0,
             "an earlier database write is not whole pages")
        for at in range(0, length, page_size):
            pages[(offset + at) // page_size] = buf[at:at + page_size]

    def before(page):
        need(page in pages, f"page {page} of the previous transaction was never written")
        overflow = unpack("<I", pages[page], 12)[0]
        run = range(page, page + overflow + 1)
        need(all(p in pages for p in run), f"page {page} of the previous transaction was never written whole")
        return b"".join(pages[p] for p in run)

    _, old_high, _, old_root, old_freelist = previous
    old, old_free = walk(old_root, old_freelist, old_high, page_size, before)
    unchanged = {first for first, (_, flags) in old.items() if flags != FREELIST}

    written = {}
    for call in data:
        first = pwrite(call)[0] // page_size
        need(first not in written, f"page {first} was written twice")
        written[first] = call.data()

    def after(page):
        if page in unchanged:  # copy on write: a live page keeps its contents
            return before(page)
        need(page in written, f"page {page} of the new tree or freelist was not written")
        return written[page]

    _, high, _, root, freelist = meta
    new, _ = walk(root, freelist, high, page_size, after)
    required = {first: run for first, run in new.items() if first not in unchanged}
    extra = sorted(set(written) - set(required))
    need(not extra, f"unexpected data writes at pages {extra}")
    need(all(p in old_free or p >= old_high for first, (length, _) in required.items()
             for p in range(first, first + length)), "a page of the previous transaction was overwritten")
    return [{"page": first, "pages": length,
             "role": "root" if first == root else "freelist" if first == freelist else KINDS[flags]}
            for first, (length, flags) in sorted(required.items())]


def pwrite(call):
    """(offset, length) of a complete pwrite64."""
    match = re.search(r", (\d+), (\d+)$", call.args)
    need(match, f"line {call.entry + 1}: unreadable pwrite64")
    length, offset = int(match.group(1)), int(match.group(2))
    need(call.value == length, f"line {call.entry + 1}: short or failed write")
    return offset, length


def is_meta(call, page_size):
    offset, length = pwrite(call)
    return offset in (0, page_size) and length == page_size


def chain(steps):
    for (before, first), (after, second) in zip(steps, steps[1:]):
        need(first.exit < second.entry, f"{after} is not after {before}")


def check_receipt(receipt):
    need(receipt["mode"] == "trace", "not a traced run")
    need(receipt["filesystem"] == "ext4", "database is not on ext4")
    need(receipt["server_exit"] == EXIT_CODE, "unexpected exit status of the traced store")
    need(receipt["strace_messages"] == [], "strace reported a problem")
    before, after = receipt["db_before"], receipt["db_after"]
    for key in ("dev", "ino", "size", "nlink"):
        need(before[key] == after[key], f"database {key} changed during the target write")
    need(before["nlink"] == 1, "database has another name")
    need(receipt["db_fds_before"] == receipt["db_fds_after"] and len(receipt["db_fds_before"]) == 1,
         "the store does not hold exactly one database descriptor")
    need(receipt["target_status"] == 200 and receipt["target_body"] == '{"replayed":false}\n',
         "the client did not get a first, successful acknowledgement")


def check(trace, receipt):
    """Raise Reject, or return what was proved and where."""
    check_receipt(receipt)
    page_size = receipt["page_size"]
    path, batch = receipt["db_path"].encode(), receipt["batch"].encode()
    calls, exited = parse(trace)
    exit_group = check_process(calls, exited)

    db_fd, db = database_calls(calls, path)
    need(db_fd == receipt["db_fds_before"][0], "the trace and the store disagree on the database descriptor")

    # The one socket that carried the target request.
    received, sent = {}, {}
    for call in calls:
        inode = call.socket()
        if inode is None:
            continue
        if call.name in RECEIVES and call.value and call.value > 0:
            need(call.name == "read", f"line {call.entry + 1}: unexpected {call.name}")
            buf = call.data()
            need(len(buf) == call.value, "read buffer does not match its length")
            received.setdefault(inode, []).append((call, buf))
        if call.name in SENDS:
            sent.setdefault(inode, []).append(call)
    holders = [i for i, parts in received.items() if batch in request_bytes(parts)]
    need(len(holders) == 1, "the target batch is not on exactly one socket")
    target = holders[0]
    reads = [c for c, _ in received[target]]
    request = b"".join(buf for _, buf in received[target])
    head, sep, body = request.partition(b"\r\n\r\n")
    need(sep and head.startswith(b"POST /write HTTP/1.1\r\n"), "the target socket does not start with POST /write")
    length = re.search(rb"(?im)^content-length: (\d+)\r?$", head)
    need(length and int(length.group(1)) == len(body), "extra or missing request bytes on the target socket")
    sent_request = json.loads(body)
    need(sent_request["batch"] == receipt["batch"] and len(sent_request["rows"]) == 1, "another request on the target socket")
    # A receipt without the key is from the driver that only wrote logs (PR 82). A key that is there must be good.
    expected, signal = receipt.get("signal", "logs"), sent_request.get("signal")
    need(expected in ("logs", "spans"), "the receipt names no known signal")
    need(signal in ("logs", "spans"), "the target request names no known signal")
    need(signal == expected, "the target request's signal is not the receipt's")
    accepts = [c for c in calls if c.name in {"accept4", "accept"} and c.value is not None and c.value >= 0]
    mine = [c for c in accepts if c.ret_fds and c.ret_fds[0][1:] == ("socket", target)]
    need(len(mine) == 1 and mine[0].exit < reads[0].entry and mine[0].value == reads[0].fd,
         "the target socket was not accepted once before its request")

    # Its response: every byte sent to that socket.
    responses = sent.get(target, [])
    need(responses, "no response on the target socket")
    reply = b""
    for call in responses:
        where = f"line {call.entry + 1}: response"
        need(call.name == "write" and call.fd == reads[0].fd, f"{where} by another call or descriptor")
        buf = call.data()
        need(call.value == len(buf) and re.search(rf", {len(buf)}$", call.args), f"{where} short or failed")
        reply += buf
    head, sep, body = reply.partition(b"\r\n\r\n")
    need(sep and head.startswith(b"HTTP/1.1 200 OK\r\n"), "the response is not 200")
    need(body == b'{"replayed":false}\n', "the response is not a first acknowledgement")
    window_start, window_end = reads[0].entry, responses[-1].exit

    # Nothing else was served or written while the target request was open.
    for call in calls:
        if call.exit < window_start or call.entry > window_end:
            continue
        where = f"line {call.entry + 1}: {call.name} during the target request"
        need(call.name not in {"accept", "accept4"} or call.value is None or call.value < 0, where)
        inode = call.socket()
        eventfd = bool(call.fds) and call.fds[0][2] == b"anon_inode:[eventfd]"  # the Go poller's wakeup
        if call.name in RECEIVES and call.value and call.value > 0:
            need(inode == target or eventfd, f"{where}: other input")
        if call.name in SENDS and not (call.fds and call.fds[0][2] == path):
            need(call.name == "write" and (inode == target or call.fd == 2 or eventfd), f"{where}: other output")

    # Markers: four per write request, in order, the last four are the target's.
    markers = []
    for call in calls:
        if call.name == "write" and call.strings and call.strings[0][0].startswith(b"ACKTRACE "):
            buf = call.data()
            need(call.fd == 2 and call.value == len(buf), "marker not written whole to stderr")
            need(buf.endswith(b"\n"), "unreadable marker")
            markers.append((buf[len(b"ACKTRACE "):-1].decode(), call))
    writes = receipt["warmup_writes"] + 1
    need([name for name, _ in markers] == MARKERS * writes, "missing, extra or reordered markers")
    mid, before_commit, on_commit, after_commit = (c for _, c in markers[-4:])
    need(window_start < mid.entry, "target markers before the request")

    # The database from the start of the target request to the end of the trace.
    for call in db:
        need(call.exit < window_start or call.entry > window_start, "a database call overlaps the request's start")
    window = [c for c in db if c.entry > window_start]
    changes = [c for c in window if c.name not in {"fstat", "newfstatat", "statx"}]
    need(all(c.name in SYNCS | {"pwrite64"} for c in changes),
         "growth, mapping or another operation on the database during the target write")
    syncs = [c for c in changes if c.name in SYNCS]
    need(len(syncs) == 2, f"expected two syncs, saw {len(syncs)}")
    data_sync, meta_sync = syncs
    for label, call in (("data", data_sync), ("meta", meta_sync)):
        need(call.value == 0 and call.ret == "0", f"the {label} sync failed")
    pwrites = [c for c in changes if c.name == "pwrite64"]
    metas = [c for c in pwrites if is_meta(c, page_size)]
    data = [c for c in pwrites if c not in metas]
    need(len(metas) == 1, f"expected one meta write, saw {len(metas)}")
    meta = metas[0]
    need(data, "no data page write")

    new_meta = meta_page(meta, page_size)
    number, pgid, txid = new_meta[:3]
    offset, _ = pwrite(meta)
    need(number == txid % 2 and offset == number * page_size, "meta write is at the wrong page")
    need(pgid * page_size <= receipt["db_before"]["size"], "the file had to grow")
    earlier = [c for c in db if c.name == "pwrite64" and c.exit < window_start and is_meta(c, page_size)]
    need(earlier, "no earlier meta write")
    previous = meta_page(earlier[-1], page_size)
    need(previous[2] + 1 == txid, "the meta write is not the transaction after the last warm-up write")
    for call in data:
        offset, length = pwrite(call)
        need(offset >= 2 * page_size and offset % page_size == 0 and length % page_size == 0
             and offset + length <= pgid * page_size, "data write outside the data pages")
        need(len(call.data()) == length, "data buffer does not match its length")
    history = [c for c in db if c.name == "pwrite64" and c.exit < window_start]
    required = commit_pages(history, data, previous, new_meta, page_size)
    for run in required:
        call = next(c for c in data if pwrite(c)[0] == run["page"] * page_size)
        run["holds_batch"] = batch in call.data()
        run["step"] = f"data write {data.index(call) + 1}"
    need(any(run["holds_batch"] for run in required), "no data page holds the target batch ID")

    steps = [("request", reads[-1]), ("mid-transaction", mid), ("before-commit", before_commit)]
    steps += [(f"data write {i + 1}", c) for i, c in enumerate(data)]
    steps += [("data sync", data_sync), ("meta write", meta), ("meta sync", meta_sync),
              ("on-commit", on_commit), ("after-commit", after_commit), ("response", responses[0])]
    chain(steps)
    need(window_end < exit_group.entry, "exit before the response was sent")

    # The store's own settings, as it answered before the target.
    ready = []
    for inode, parts in sent.items():
        for call in parts:
            if inode != target and call.strings and b'"no_sync"' in call.strings[0][0] and call.exit < window_start:
                ready.append(json.loads(call.data().partition(b"\r\n\r\n")[2]))
    need(len(ready) == 1, "no single /ready response in the trace")
    ready = ready[0]
    need(ready == receipt["ready"], "trace and client disagree on /ready")
    need(ready["no_sync"] is False and ready["no_grow_sync"] is False and ready["no_freelist_sync"] is False
         and ready["page_size"] == page_size, "unsafe settings or another page size")

    def lines(call):
        return [call.entry + 1] if call.entry == call.exit else [call.entry + 1, call.exit + 1]

    return {
        "signal": signal,
        "page_size": page_size,
        "database_fd": db_fd,
        "socket_fd": reads[0].fd,
        "txid": txid,
        "meta_offset": pwrite(meta)[0],
        "data_writes": [pwrite(c) for c in data],
        "previous_txid": previous[2],
        "required_runs": required,
        "data_sync": data_sync.name,
        "meta_sync": meta_sync.name,
        "threads": len(exited),
        "threads_in_chain": len({c.tid for _, c in steps}),
        "order": [{"step": name, "tid": c.tid, "lines": lines(c)} for name, c in steps],
        "ready": ready,
    }


def request_bytes(parts):
    return b"".join(buf for _, buf in parts)


def mutants(trace, facts):
    """Damaged copies of a passing trace, each of which must be rejected."""
    rows = trace[:-1].split("\n")
    at = {step["step"]: [n - 1 for n in step["lines"]] for step in facts["order"]}

    def joined(out):
        return "".join(row + "\n" for row in out)

    def without(step):
        return [row for i, row in enumerate(rows) if i not in at[step]]

    def moved(step, past, after):
        anchor = at[past][-1] if after else at[past][0]
        out = []
        for i, row in enumerate(rows):
            if i == anchor and not after:
                out += [rows[j] for j in at[step]]
            if i not in at[step]:
                out.append(row)
            if i == anchor and after:
                out += [rows[j] for j in at[step]]
        return out

    def edited(step, line, pattern, replacement):
        out = list(rows)
        index = at[step][line]
        out[index], count = re.subn(pattern, replacement, out[index], count=1)
        need(count == 1, f"mutant of {step} changed nothing")
        return out

    def without_all(steps):
        dropped = {i for step in steps for i in at[step]}
        return [row for i, row in enumerate(rows) if i not in dropped]

    # Each required page write on its own, and everything but one page that holds the batch ID.
    runs = facts["required_runs"]
    partial = {f"{run['role']}-write-absent-page-{run['page']}": joined(without(run["step"])) for run in runs}
    for run in runs:
        others = [other["step"] for other in runs if other is not run]
        if run["holds_batch"] and others:
            partial[f"only-batch-page-{run['page']}-written"] = joined(without_all(others))

    response = at["response"][0]
    return {
        **partial,
        "data-sync-absent": joined(without("data sync")),
        "meta-sync-absent": joined(without("meta sync")),
        "data-sync-after-meta-write": joined(moved("data sync", "meta write", after=True)),
        "meta-sync-after-response": joined(moved("meta sync", "response", after=True)),
        "data-sync-error": joined(edited("data sync", -1, r"= 0\b", "= -1 EIO (Input/output error)")),
        "meta-sync-error": joined(edited("meta sync", -1, r"= 0\b", "= -1 EIO (Input/output error)")),
        "truncated-after-response": joined(rows[: response + 1]),
        "truncated-mid-line": trace[: len(trace) // 2],
        "data-sync-wrong-fd": joined(edited("data sync", 0, r"sync\(\d+<[^>]*>", "sync(999<\\\\x2f\\\\x78>")),
        "early-ack": joined(moved("response", "meta sync", after=False)),
    }


def run_mutants(trace, receipt, facts, directory=None):
    results = {}
    for name, damaged in mutants(trace, facts).items():
        need(damaged != trace, f"mutant {name} changed nothing")
        if directory:
            with open(os.path.join(directory, name + ".strace"), "x") as out:
                out.write(damaged)
        try:
            check(damaged, receipt)
        except Reject as reason:
            results[name] = f"rejected: {reason}"
        else:
            raise Reject(f"mutant {name} was accepted")
    return results


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("trace")
    parser.add_argument("receipt")
    parser.add_argument("--mutants", help="new directory to keep the damaged copies in")
    args = parser.parse_args()
    with open(args.trace, "rb") as f:
        raw = f.read()
    with open(args.receipt, "rb") as f:
        receipt_raw = f.read()
    report = {"trace_sha256": sha256(raw), "receipt_sha256": sha256(receipt_raw), "verdict": "REJECT"}
    try:
        trace, receipt = raw.decode("ascii"), json.loads(receipt_raw)
        facts = check(trace, receipt)
        if args.mutants:
            os.mkdir(args.mutants)
        report["mutants"] = run_mutants(trace, receipt, facts, args.mutants)
        report.update(verdict="PASS", facts=facts)
    except Exception as error:  # anything unexpected is a rejection
        report["reason"] = f"{type(error).__name__}: {error}"
    print(json.dumps(report, indent=1))
    return 0 if report["verdict"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
