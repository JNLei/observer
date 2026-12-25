"""P1 S7b oracle: clean synthetic traces, then one control per violation and per
invalid reason. Each control edits a copy of a passing trace and must give its
exact set. These traces are hand-built rows, not output of a running system."""

import copy
import importlib.util
from pathlib import Path
import unittest

ORACLE_PATH = Path(__file__).resolve().parents[1] / "p1/oracle.py"
spec = importlib.util.spec_from_file_location("p1_oracle", ORACLE_PATH)
oracle = importlib.util.module_from_spec(spec)
spec.loader.exec_module(oracle)

TENANTS = {"a": 1, "b": 2, "d": 4}


def batch_id(n):
    return "%032x" % n


A1, A2, A3, A4, A5, A6, B1, B2, H, C, NEW = map(batch_id, range(1, 12))


class Trace:
    """Builds the rows one trial would leave behind."""

    def __init__(self):
        self.ledger, self.arrivals, self.attempts = [], [], []
        self.deliveries, self.rejections, self.log = [], [], []

    def send(self, tenant, first, last, at, status=200, copy_=None):
        key = {"run": "r", "tenant": tenant, "signal": "logs",
               "first_seq": first, "last_seq": last}
        if copy_ is not None:
            key["copy"] = copy_
        self.ledger.append(dict(key, kind="intent"))
        self.ledger.append(dict(key, kind="result", sent_ns=at, reply_ns=at + 10,
                                http_status=status, rejected=0))

    def arrive(self, batch, tenant, first, last, at, mode="ok", route=None,
               state="committed", ended=None, status=None, rejected=0):
        attempt = "attempt-%d" % (len(self.arrivals) + 1)
        self.arrivals.append({
            "id": len(self.arrivals) + 1, "attempt": attempt, "tenant": tenant,
            "signal": "logs", "batch": batch, "first_seq": first, "last_seq": last,
            "records": last - first + 1, "route": route, "mode": mode,
            "received_ns": at})
        self.attempts.append({
            "id": attempt, "state": state, "started_ns": at,
            "terminal_ns": at + 20 if ended is None else ended,
            "http_status": status,
            "rejected": rejected if state == "committed" else None})
        return attempt

    def store(self, batch, tenant, seqs, at, replied=True, first=None):
        # As the sink does, stamp the request's arrival time on each delivery.
        received = max((a["received_ns"] for a in self.arrivals
                        if a["batch"] == batch and a["received_ns"] <= at), default=at)
        for seq in seqs:
            ordinal = seq - (seqs[0] if first is None else first)
            self.deliveries.append({
                "tenant": tenant, "signal": "logs", "seq": seq,
                "record_id": "%s-%d" % (batch, ordinal), "received_ns": received,
                "committed_ns": at, "replied_ns": at + 1 if replied else None})

    def row(self, batch, tenant, tenant_seq, n, outcome=None, at=None, held=None,
            flags=0, rejected=None):
        self.log.append({
            "tenant": tenant, "signal": "logs", "batch": batch,
            "tenant_seq": tenant_seq, "n": n, "outcome": outcome, "outcome_ns": at,
            "auth_hold": int(held is not None), "auth_hold_ns": held,
            "delivery_flags": flags, "rejected_count": rejected})

    def evidence(self, **extra):
        hits = {}
        for row in self.arrivals:
            if row["route"] is not None:
                hits[row["route"]] = hits.get(row["route"], 0) + 1
        evidence = {
            "ledger": self.ledger, "arrivals": self.arrivals,
            "arrival_status": {"rows": len(self.arrivals), "failed": 0},
            "sink_log": "SINK_READY sqlite=3 mode=ok arrivals=on\n",
            "deliveries": self.deliveries, "rejections": self.rejections,
            "attempts": self.attempts, "log": self.log,
            "reconcile": {name: [] for name in oracle.FIDELITY},
            "clock": [[1000, 0], [2000, 1000]],
            "routes": {"overflow": 0, "routes": [
                {"id": k, "requests": v} for k, v in hits.items()]},
        }
        evidence.update(extra)
        return evidence


def sample(tenant, start, committed, indexed, completeness):
    return {"tenant": tenant, "signal": "logs", "start_ns": start,
            "end_ns": start + 10, "reported_tenant": TENANTS[tenant],
            "committed": committed, "indexed": indexed,
            "completeness": completeness, "faulted": False}


def legacy():
    """Every class, a replay, a lost reply before a rejection, a batch that
    never arrived and two identical genuine copies."""
    t = Trace()
    for n, at in enumerate(range(100, 700, 100)):
        t.send("a", 2 * n + 1, 2 * n + 2, at)
    t.send("b", 1, 1, 100, copy_=1)
    t.send("b", 1, 1, 200, copy_=2)

    t.arrive(A1, "a", 1, 2, 630)
    t.store(A1, "a", [1, 2], 650)
    t.arrive(A2, "a", 3, 4, 980, mode="commit_then_drop_reply", route="lost")
    t.store(A2, "a", [3, 4], 1000, replied=False)
    t.arrive(A2, "a", 3, 4, 1980)
    t.store(A2, "a", [3, 4], 2000)
    t.arrive(A3, "a", 5, 6, 1100, mode="partial:1", route="part", rejected=1)
    t.rejections.append({"tenant": "a", "signal": "logs", "seq": 5})
    t.store(A3, "a", [6], 1120, first=5)
    t.row(A3, "a", 3, 2, outcome=2, at=1130, rejected=1)
    t.arrive(A4, "a", 7, 8, 1200, mode="400", route="bad", state="refused", status=400)
    t.row(A4, "a", 4, 2, outcome=3, at=1230)
    t.row(A5, "a", 5, 2, held=900)
    t.arrive(A6, "a", 11, 12, 1300, mode="commit_then_drop_reply", route="lost")
    t.store(A6, "a", [11, 12], 1320, replied=False)
    t.arrive(A6, "a", 11, 12, 1400, mode="400", route="bad", state="refused", status=400)
    t.row(A6, "a", 6, 2, outcome=3, at=1430, flags=3)
    for batch, at in ((B1, 620), (B2, 640)):
        t.arrive(batch, "b", 1, 1, at - 10)
        t.store(batch, "b", [1], at)

    samples = [sample("a", 700, 6, 1, "complete"), sample("b", 700, 2, 2, "complete"),
               sample("a", 3000, 6, 6, "partial"), sample("b", 3000, 2, 2, "complete")]
    expect = {
        "classes": {"stored": 9, "sink_rejected": 1, "quarantined": 2, "held": 2},
        "route_hits": {"lost": 2, "part": 1, "bad": 2}, "lost_replies": 2,
        "max_copies": 2, "hold_ns": 900,
        "requires": ["samples", "tenant_ids", "consumer"],
    }
    return t.evidence(samples=samples, tenant_ids=TENANTS,
                      consumer={"ambiguous": 2}), expect


def probe():
    """A hang resent after its abort, and a committed lost reply never resent."""
    t = Trace()
    t.send("a", 1, 1, 10)
    t.send("b", 1, 1, 20)
    hung = t.arrive(H, "a", 1, 1, 50, mode="hang", route="hang", state="aborted",
                    ended=500)
    resent = t.arrive(H, "a", 1, 1, 600)
    t.store(H, "a", [1], 610)
    lost = t.arrive(C, "b", 1, 1, 60, mode="commit_then_drop_reply", route="lost")
    t.store(C, "b", [1], 70, replied=False)
    samples = [{"t_ns": at, "attempts": ids} for at, ids in (
        (100, [hung, lost]), (550, []), (605, [resent]), (900, []))]
    expect = {
        "classes": {"stored": 2}, "route_hits": {"hang": 1, "lost": 1},
        "lost_replies": 2, "accounting": "probe",
        "requires": ["attempt_samples", "consumer"],
    }
    return t.evidence(attempt_samples=samples, consumer={"ambiguous": 2}), expect


def find(rows, **where):
    return [r for r in rows if all(r[k] == v for k, v in where.items())]


def one(rows, **where):
    matched = find(rows, **where)
    assert matched, where
    return matched[0]


def extend(evidence, trace):
    """Add `trace`'s rows, keeping IDs unique and the sink's row count true."""
    for n, (row, attempt) in enumerate(zip(trace.arrivals, trace.attempts)):
        row["id"] = 100 + n
        row["attempt"] = attempt["id"] = "extra-%d" % n
    for key, rows in (("ledger", trace.ledger), ("arrivals", trace.arrivals),
                      ("attempts", trace.attempts), ("deliveries", trace.deliveries),
                      ("rejections", trace.rejections), ("log", trace.log)):
        evidence[key] = evidence[key] + rows
    evidence["arrival_status"]["rows"] = len(evidence["arrivals"])


def drop_batch(evidence, batch):
    for row in find(evidence["arrivals"], batch=batch):
        evidence["arrivals"].remove(row)
        evidence["attempts"].remove(one(evidence["attempts"], id=row["attempt"]))
    evidence["deliveries"] = [d for d in evidence["deliveries"]
                              if not d["record_id"].startswith(batch)]
    evidence["arrival_status"]["rows"] = len(evidence["arrivals"])


# --- one control per violation: name -> (base trace, edit of (evidence, expect))

def acked_missing(e, x):
    e["deliveries"].remove(one(e["deliveries"], seq=1, tenant="a"))


def record_id_unstable(e, x):
    one(e["deliveries"], seq=3, committed_ns=2000)["record_id"] = A2 + "-9"


def record_id_collision(e, x):
    one(e["deliveries"], seq=2)["record_id"] = A1 + "-0"


def genuine_copy_lost(e, x):
    drop_batch(e, B2)


def replay_excess(e, x):
    t = Trace()
    for at in (2500, 2600):
        t.arrive(A1, "a", 1, 2, at)
        t.store(A1, "a", [1, 2], at + 10)
    extend(e, t)


def refused_present(e, x):
    t = Trace()
    t.send("c", 1, 1, 10, status=429)
    t.arrive(NEW, "c", 1, 1, 20)
    t.store(NEW, "c", [1], 30)
    extend(e, t)


def held_delivered(e, x):
    t = Trace()
    t.arrive(A5, "a", 9, 10, 2500)
    t.store(A5, "a", [9, 10], 2510)
    extend(e, t)


def unflagged_ambiguity(e, x):
    one(e["log"], batch=A6)["delivery_flags"] = 0


def index_overclaim(e, x):
    first = e["samples"][0]
    first["indexed"] = first["committed"]


def tenant_mismatch(e, x):
    a, b = e["samples"][0], e["samples"][1]
    a["reported_tenant"], b["reported_tenant"] = b["reported_tenant"], a["reported_tenant"]


def position_regressed(e, x):
    e["samples"][2]["indexed"] = 0


def committed_out_of_bounds(e, x):
    e["samples"][2]["committed"] = 7


def completeness_false(e, x):
    e["samples"][2]["completeness"] = "complete"


def not_drained(e, x):
    t = Trace()
    t.send("d", 1, 1, 10)
    t.row(NEW, "d", 1, 1)
    extend(e, t)
    e["samples"].append(sample("d", 5000, 1, 0, "complete"))
    x["classes"]["open"] = 1


def class_count_mismatch(e, x):
    x["classes"]["quarantined"] += 1


def released_before_evidence(e, x):
    one(e["attempts"], id="attempt-3")["terminal_ns"] = 2000


def concurrent_attempt(e, x):
    one(e["attempts"], id="attempt-2")["started_ns"] = 400


def capacity_not_returned(e, x):
    e["attempt_samples"].append({"t_ns": 950, "attempts": ["attempt-2"]})


def resent_after_commit(e, x):
    t = Trace()
    t.arrive(C, "b", 1, 1, 700, mode="503", state="refused", status=503)
    extend(e, t)


def fidelity(name):
    def edit(e, x):
        e["reconcile"][name] = ["a/logs/1"]
    return edit


VIOLATIONS = {
    "acked_missing": (legacy, acked_missing),
    "record_id_unstable": (legacy, record_id_unstable),
    "record_id_collision": (legacy, record_id_collision),
    "genuine_copy_lost": (legacy, genuine_copy_lost),
    "replay_excess": (legacy, replay_excess),
    "refused_present": (legacy, refused_present),
    "held_delivered": (legacy, held_delivered),
    "unflagged_ambiguity": (legacy, unflagged_ambiguity),
    "index_overclaim": (legacy, index_overclaim),
    "tenant_mismatch": (legacy, tenant_mismatch),
    "position_regressed": (legacy, position_regressed),
    "committed_out_of_bounds": (legacy, committed_out_of_bounds),
    "completeness_false": (legacy, completeness_false),
    "not_drained": (legacy, not_drained),
    "class_count_mismatch": (legacy, class_count_mismatch),
    "released_before_evidence": (probe, released_before_evidence),
    "concurrent_attempt": (probe, concurrent_attempt),
    "capacity_not_returned": (probe, capacity_not_returned),
    "resent_after_commit": (probe, resent_after_commit),
    "corrupt": (legacy, fidelity("corrupt")),
    "foreign_run": (legacy, fidelity("foreign_run")),
    "stranded": (legacy, fidelity("stranded")),
    "a3_transform_mismatch": (legacy, fidelity("a3_transform_mismatch")),
}


# --- one control per invalid reason, on the legacy trace

def ambiguous_attribution(e, x):
    one(e["arrivals"], batch=A1)["records"] = 3


def ambiguous_rejection(e, x):
    for n, batch in ((1, B1), (2, B2)):
        e["log"].append(dict(one(e["log"], batch=A3), tenant="b", batch=batch,
                             tenant_seq=n, n=1))
    e["rejections"].append({"tenant": "b", "signal": "logs", "seq": 1})


def arrival_write_failed(e, x):
    e["arrival_status"]["failed"] = 1


def attempt_still_open(e, x):
    one(e["attempts"], id="attempt-1")["state"] = "open"


def attempt_without_arrival(e, x):
    e["attempts"].append(dict(e["attempts"][0], id="lost-row", state="aborted"))


def clock_step(e, x):
    e["clock"][1][0] += 60_000_000


def evidence_missing(e, x):
    del e["log"]


def fault_not_observed(e, x):
    x["route_hits"] = dict(x["route_hits"], part=2)


def intake_partial(e, x):
    one(e["ledger"], kind="result", tenant="a", first_seq=1)["rejected"] = 1


def lost_reply_disagreement(e, x):
    e["consumer"]["ambiguous"] = 1


def nothing_exercised(e, x):
    e.update(ledger=[], arrivals=[], attempts=[], deliveries=[], rejections=[],
             log=[], samples=[], arrival_status={"rows": 0, "failed": 0},
             consumer={"ambiguous": 0}, routes={"routes": [], "overflow": 0})
    x.update(classes={}, route_hits={}, lost_replies=0, requires=[])


def route_overflow(e, x):
    e["routes"]["overflow"] = 1


def sink_commit_failed(e, x):
    e["sink_log"] += "sink commit failed: disk I/O error\n"


def sink_fault(e, x):
    e["sink_log"] += "sink replied-mark failed: disk I/O error\n"


def timing_ambiguous(e, x):
    # No commit time, and no registry to take one from.
    one(e["deliveries"], seq=1, tenant="a")["committed_ns"] = 0
    x["registry"] = False


def unattributed_arrival(e, x):
    t = Trace()
    t.arrive("", "", 0, 0, 20)
    extend(e, t)


def unattributed_delivery(e, x):
    e["deliveries"].append(dict(e["deliveries"][0], record_id=None))


def unclassified_row(e, x):
    one(e["log"], batch=A5).update(outcome=6, outcome_ns=950, auth_hold=0)


def bad_expectation(e, x):
    x["acounting"] = "probe"


def incoherent_delivery(e, x):
    # The replay's copy stays, so no record is lost.
    e["deliveries"].remove(one(e["deliveries"], seq=3, committed_ns=2000))


def unmapped_row(e, x):
    t = Trace()
    t.send("d", 1, 1, 10, status=0)
    t.row(NEW, "d", 1, 1, held=20)
    extend(e, t)


def unresolved_ledger(e, x):
    e["ledger"].remove(one(e["ledger"], kind="intent", tenant="a", first_seq=1))


INVALID = {f.__name__: f for f in (
    ambiguous_attribution, ambiguous_rejection, arrival_write_failed,
    attempt_still_open, attempt_without_arrival, bad_expectation, clock_step,
    evidence_missing, fault_not_observed, incoherent_delivery, intake_partial, lost_reply_disagreement, nothing_exercised, route_overflow,
    sink_commit_failed, sink_fault, timing_ambiguous, unattributed_arrival,
    unattributed_delivery, unclassified_row, unmapped_row, unresolved_ledger)}


def judged(base, edit):
    evidence, expect = copy.deepcopy(base())
    edit(evidence, expect)
    return oracle.judge(evidence, expect)


class P1Oracle(unittest.TestCase):
    def verdict(self, result, status, violations=(), invalid=()):
        self.assertEqual(
            (result["status"], result["violations"], result["invalid"]),
            (status, sorted(violations), sorted(invalid)), result["detail"])

    def test_clean_traces_pass(self):
        for base in (legacy, probe):
            with self.subTest(base.__name__):
                evidence, expect = base()
                before = copy.deepcopy((evidence, expect))
                result = oracle.judge(evidence, expect)
                self.verdict(result, "pass")
                # Pure: the same rows give the same answer, unchanged.
                self.assertEqual((evidence, expect), before)
                self.assertEqual(result, oracle.judge(evidence, expect))
        result = oracle.judge(*legacy())
        self.assertEqual(result["classes"], {
            "stored": 9, "sink_rejected": 1, "quarantined": 2, "held": 2,
            "open": 0, "missing": 0})
        # The replay stored a batch twice; the identical copies once each.
        copies = result["copies"]
        self.assertEqual((copies[A2], copies[B1], copies[B2]), (2, 1, 1))

    def test_without_a_registry_the_clean_trace_still_passes(self):
        evidence, expect = legacy()
        for row in evidence["arrivals"]:
            row["attempt"] = None
        evidence["attempts"] = None
        expect["registry"] = False
        self.verdict(oracle.judge(evidence, expect), "pass")

    def test_every_declared_name_has_a_control(self):
        self.assertEqual(sorted(VIOLATIONS), sorted(oracle.VIOLATIONS))
        self.assertEqual(sorted(INVALID), sorted(oracle.INVALID))

    def test_each_violation_control_gives_its_exact_set(self):
        for name, (base, edit) in VIOLATIONS.items():
            with self.subTest(name):
                self.verdict(judged(base, edit), "fail", violations=[name])

    def test_each_invalid_control_is_never_a_pass(self):
        for name, edit in INVALID.items():
            with self.subTest(name):
                result = judged(legacy, edit)
                self.assertEqual((result["status"], result["invalid"]),
                                 ("invalid", [name]), result["detail"])

    def test_a_refused_row_write_cannot_pass(self):
        """What the sink leaves when it cannot write a row, each sign alone."""
        def unwritten_attempt(e, x):
            e["attempts"].append(dict(e["attempts"][0], id="no-row", state="refused",
                                      http_status=503))

        def reported(e, x):
            e["arrival_status"]["failed"] = 1

        def logged(e, x):
            e["sink_log"] += "sink arrival write failed: injected\n"

        def row_count(e, x):
            e["arrival_status"]["rows"] += 1

        for edit, reason in ((unwritten_attempt, "attempt_without_arrival"),
                             (reported, "arrival_write_failed"),
                             (logged, "arrival_write_failed"),
                             (row_count, "evidence_missing")):
            with self.subTest(edit.__name__):
                result = judged(legacy, edit)
                self.assertEqual((result["status"], result["invalid"]),
                                 ("invalid", [reason]))

    def test_a_probe_fence_needs_no_arrival(self):
        def fence(e, x):
            e["attempts"].append(dict(e["attempts"][0], id="fenced", state="refused",
                                      http_status=None))

        self.verdict(judged(legacy, fence), "pass")

    def test_a_genuine_commit_failure_is_not_the_planned_fault(self):
        """A batch routed to store that the registry ended as refused."""
        def failed(e, x):
            t = Trace()
            t.arrive(A1, "a", 1, 2, 600, state="refused", status=503)
            extend(e, t)

        result = judged(legacy, failed)
        self.assertEqual((result["status"], result["invalid"]),
                         ("invalid", ["sink_commit_failed"]))

    def test_a_missing_optional_input_is_not_skipped(self):
        for key, base in (("samples", legacy), ("tenant_ids", legacy),
                          ("consumer", legacy), ("routes", legacy),
                          ("attempts", legacy), ("attempt_samples", probe)):
            with self.subTest(key):
                result = judged(base, lambda e, x: e.pop(key))
                self.assertEqual((result["status"], result["invalid"]),
                                 ("invalid", ["evidence_missing"]))

    def test_mutants_of_slot_release_give_their_sets(self):
        def never_released(e, x):
            # The sink ends the resend; the consumer keeps its slot and row.
            one(e["attempts"], id="attempt-2")["state"] = "aborted"
            e["deliveries"] = [d for d in e["deliveries"] if d["tenant"] != "a"]
            e["log"].append({
                "tenant": "a", "signal": "logs", "batch": H, "tenant_seq": 1, "n": 1,
                "outcome": None, "outcome_ns": None, "auth_hold": 0,
                "auth_hold_ns": None, "delivery_flags": 0, "rejected_count": None})
            e["attempt_samples"] = e["attempt_samples"][:3]

        self.verdict(judged(probe, never_released), "fail",
                     violations=["capacity_not_returned", "not_drained"])

        def released_on_timeout(e, x):
            one(e["attempts"], id="attempt-1")["terminal_ns"] = 700

        self.verdict(judged(probe, released_on_timeout), "fail",
                     violations=["concurrent_attempt", "released_before_evidence"])

    def test_a_delivery_no_request_explains_is_not_blamed_on_the_product(self):
        def unsent(e, x):
            t = Trace()
            t.arrive(NEW, "c", 1, 1, 20)
            t.store(NEW, "c", [1], 30)
            extend(e, t)

        result = judged(legacy, unsent)
        self.assertEqual((result["status"], result["invalid"], result["violations"]),
                         ("invalid", ["unattributed_delivery"], []))

    def test_an_empty_required_input_is_not_a_check(self):
        for key, base in (("samples", legacy), ("attempt_samples", probe)):
            with self.subTest(key):
                result = judged(base, lambda e, x: e.update({key: []}))
                self.assertEqual((result["status"], result["invalid"]),
                                 ("invalid", ["evidence_missing"]))

    def test_a_record_not_yet_stored_is_not_indexed(self):
        """A crash before `finalize` leaves only the registry's end time."""
        def crashed(e, x):
            one(e["deliveries"], seq=1, tenant="a")["committed_ns"] = 0

        self.verdict(judged(legacy, crashed), "pass")

        def late(e, x):
            crashed(e, x)
            one(e["attempts"], id="attempt-1")["terminal_ns"] = 800

        self.verdict(judged(legacy, late), "fail", violations=["index_overclaim"])


def edits(base, rows):
    """`(name, status, violations, invalid, edit)` rows, each on a fresh trace."""
    for name, status, violations, invalid, edit in rows:
        yield name, judged(base, edit), status, violations, invalid


def held_row(batch, tenant_seq, n, **fields):
    t = Trace()
    t.row(batch, "a", tenant_seq, n, **fields)
    return t.log


class P1OracleReview(unittest.TestCase):
    """One regression per finding of the S7b review."""

    def table(self, rows, base=legacy):
        for name, result, status, violations, invalid in edits(base, rows):
            with self.subTest(name):
                self.assertEqual(
                    (result["status"], result["violations"], result["invalid"]),
                    (status, sorted(violations), sorted(invalid)), result["detail"])

    def test_f1_each_delivery_belongs_to_exactly_one_arrival(self):
        def drop_replay_arrival(e, x):
            # A sink restarted without `--arrivals` stores the replay silently.
            gone = one(e["arrivals"], batch=A2, received_ns=1980)
            e["arrivals"].remove(gone)
            e["arrival_status"]["rows"] -= 1
            for row in e["arrivals"]:
                row["attempt"] = None
            e["attempts"] = None
            x["registry"] = False

        def duplicated(e, x):
            e["arrivals"].append(dict(one(e["arrivals"], batch=A1)))
            e["arrival_status"]["rows"] += 1
            x["registry"] = False

        def other_time(e, x):
            one(e["deliveries"], seq=1, tenant="a")["received_ns"] = 99

        def stored_twice(e, x):
            e["deliveries"].append(dict(one(e["deliveries"], seq=1, tenant="a")))

        def aborted_yet_stored(e, x):
            attempt = one(e["arrivals"], batch=A2, received_ns=1980)["attempt"]
            one(e["attempts"], id=attempt).update(state="aborted", rejected=None)

        self.table([
            ("replay without arrival, no registry", "invalid", [],
             ["unattributed_delivery"], drop_replay_arrival),
            ("duplicate arrival row, no registry", "invalid", [],
             ["ambiguous_attribution"], duplicated),
            ("delivery of no arrival", "invalid", [],
             ["incoherent_delivery", "unattributed_delivery"], other_time),
            ("one request stored a sequence twice", "invalid", [],
             ["incoherent_delivery"], stored_twice),
            ("aborted attempt with deliveries", "invalid", [],
             ["incoherent_delivery"], aborted_yet_stored),
        ])

    def test_f2_an_identical_copy_does_not_stand_for_a_retained_one(self):
        def unsettled_first_copy(e, x):
            # Copy B1 holds position 1 and settles late; copy B2 is stored.
            e["deliveries"].remove(one(e["deliveries"], seq=1, tenant="b",
                                       committed_ns=620))
            e["log"].append({
                "tenant": "b", "signal": "logs", "batch": B1, "tenant_seq": 1,
                "n": 1, "outcome": 3, "outcome_ns": 5000, "auth_hold": 0,
                "auth_hold_ns": None, "delivery_flags": 0, "rejected_count": None})
            attempt = one(e["arrivals"], batch=B1)["attempt"]
            one(e["attempts"], id=attempt).update(
                state="refused", http_status=503, rejected=None)
            one(e["arrivals"], batch=B1).update(mode="503", route="late")
            x["route_hits"]["late"] = 1
            e["routes"]["routes"].append({"id": "late", "requests": 1})
            x["classes"].update(stored=8, quarantined=3)
            e["samples"][1]["indexed"] = 1

        def late_copy_without_rows(e, x):
            # Both rows were deleted, and only one copy is stored by the sample.
            one(e["deliveries"], seq=1, tenant="b",
                committed_ns=620)["committed_ns"] = 1500
            e["samples"][1]["indexed"] = 1

        self.table([
            ("retained first copy unsettled", "fail", ["index_overclaim"], [],
             unsettled_first_copy),
            ("which copy is position 1", "invalid", [],
             ["ambiguous_attribution"], late_copy_without_rows),
        ])

    def test_f3_a_planned_refusal_is_shown_by_its_attempt(self):
        def ended(state, status):
            def edit(e, x):
                attempt = one(e["arrivals"], route="bad", batch=A4)["attempt"]
                one(e["attempts"], id=attempt).update(
                    state=state, http_status=status,
                    rejected=0 if state == "committed" else None)
            return edit

        def nothing_rejected(e, x):
            attempt = one(e["arrivals"], route="part")["attempt"]
            one(e["attempts"], id=attempt)["rejected"] = 0

        self.table([
            (name, "invalid", [], invalid, edit) for name, invalid, edit in (
                ("aborted, nothing answered", ["fault_not_observed"],
                 ended("aborted", None)),
                ("another status", ["fault_not_observed"], ended("refused", 503)),
                ("committed", ["fault_not_observed", "incoherent_delivery"],
                 ended("committed", None)),
                ("partial rejected nothing",
                 ["fault_not_observed", "incoherent_delivery"], nothing_rejected))])

    def test_f4_what_was_not_declared_or_captured_is_not_clean(self):
        def expecting(**values):
            return lambda e, x: x.update(values)

        def undeclared(key, **consumer):
            def edit(e, x):
                del x[key]
                e["consumer"].update(consumer)
            return edit

        def evidence(key, value):
            return lambda e, x: e.update({key: value})

        line = "SINK_READY sqlite=3 mode=ok arrivals=on\n"
        missing, bad = ["evidence_missing"], ["bad_expectation"]
        self.table([
            (name, "invalid", [], invalid, edit) for name, invalid, edit in (
                ("lost_replies", bad, undeclared("lost_replies", ambiguous=0)),
                ("classes", bad, undeclared("classes")),
                ("unknown key", bad, expecting(acounting="probe")),
                ("unknown accounting", bad, expecting(accounting="Probe")),
                ("unknown class", bad, expecting(classes={"lost": 1})),
                ("bad count", bad, expecting(max_copies="2")),
                ("no verdict", missing, evidence("reconcile", {})),
                ("failed reconcile", missing,
                 evidence("reconcile", {"error": "exit 1"})),
                ("empty sink log", missing, evidence("sink_log", "")),
                ("unarmed process", missing,
                 evidence("sink_log", line.replace(" arrivals=on", ""))),
                ("undeclared restart", missing, evidence("sink_log", line * 2)),
                ("first log withheld", missing, expecting(sink_starts=2)),
                ("a pair without samples", missing, lambda e, x: e.update(
                    samples=[s for s in e["samples"] if s["tenant"] == "a"])),
                ("tenant without an ID", missing, lambda e, x: (
                    e.update(tenant_ids={"a": 1}),
                    [s.update(reported_tenant=None) for s in e["samples"]
                     if s["tenant"] == "b"])))])

        def restarted(e, x):
            e["sink_log"] = line * 2
            x["sink_starts"] = 2

        self.table([("declared restart", "pass", [], [], restarted)])

    def test_f5_a_hold_does_not_hide_a_lost_record(self):
        def accepted_and_held(e, x):
            t = Trace()
            t.send("a", 13, 13, 800)
            t.row(NEW, "a", 7, 1, outcome=1, at=850, held=820)
            extend(e, t)
            x["classes"]["held"] += 1
            x["hold_ns"] = 900
            e["samples"][2]["committed"] = 7

        def partial_and_held(e, x):
            one(e["log"], batch=A3).update(auth_hold=1, auth_hold_ns=1140)
            x["hold_ns"] = 1140
            e["rejections"].clear()
            x["classes"].update(sink_rejected=0, held=3)

        # Declared as held, each is exactly a loss.
        self.table([
            ("accepted and held, never stored", "fail", ["acked_missing"], [],
             accepted_and_held),
            ("partial and held, one unaccounted", "fail", ["acked_missing"], [],
             partial_and_held),
        ])

    def test_f6_an_unrelated_count_mismatch_is_reported_too(self):
        def tenant_and_counts(e, x):
            tenant_mismatch(e, x)
            x["classes"]["quarantined"] += 1

        def loss_and_counts(e, x):
            # A loss cannot explain more quarantined records than declared.
            acked_missing(e, x)
            x["classes"].update(quarantined=1, stored=10)

        self.table([
            (name, "fail", [other, "class_count_mismatch"], [], edit)
            for name, other, edit in (
                ("tenant", "tenant_mismatch", tenant_and_counts),
                ("loss", "acked_missing", loss_and_counts))])

    def test_f7_incoherent_positions_and_times(self):
        def untimed(e, x):
            one(e["log"], batch=A6)["outcome_ns"] = None

        def beyond_committed(e, x):
            e["samples"][1].update(committed=1, indexed=2)

        def beyond_acknowledged(e, x):
            e["samples"][3].update(committed=3, indexed=3)

        def shared_position(e, x):
            one(e["log"], batch=A4)["tenant_seq"] = 3

        self.table([
            ("settled at no time", "invalid", [], ["timing_ambiguous"], untimed),
            ("indexed past committed", "fail",
             ["committed_out_of_bounds", "index_overclaim"], [], beyond_committed),
            ("indexed past the acknowledged", "fail",
             ["committed_out_of_bounds", "index_overclaim"], [],
             beyond_acknowledged),
        ])
        result = judged(legacy, shared_position)
        self.assertEqual(result["status"], "invalid")
        self.assertIn("two log rows at a/logs/3",
                      result["detail"]["ambiguous_attribution"])

        def resent_after_a_reply(e, x):
            t = Trace()
            t.arrive(H, "a", 1, 1, 800, mode="503", state="refused", status=503)
            extend(e, t)

        self.table([("refused resend after a replied commit", "fail",
                     ["resent_after_commit"], [], resent_after_a_reply)], probe)

    def test_g1_probe_accounting_needs_the_registry(self):
        def resent(lost):
            """A committed batch sent again and refused, its first reply lost or
            not. Only a probe is forbidden to send it."""
            def trace():
                t = Trace()
                t.send("a", 1, 1, 10)
                t.arrive(C, "a", 1, 1, 20, route="lost" if lost else None,
                         mode="commit_then_drop_reply" if lost else "ok")
                t.store(C, "a", [1], 30, replied=not lost)
                t.arrive(C, "a", 1, 1, 100, mode="503", route="late",
                         state="refused", status=503)
                expect = {"classes": {"stored": 1}, "route_hits": {"late": 1},
                          "accounting": "probe", "requires": ["consumer"]}
                if lost:
                    expect["route_hits"]["lost"] = 1
                    expect["lost_replies"] = 1
                return t.evidence(consumer={"ambiguous": int(lost)}), expect
            return trace

        def overlapping():
            t = Trace()
            t.send("a", 1, 1, 10)
            t.arrive(C, "a", 1, 1, 20, mode="503", route="late", state="refused",
                     status=503, ended=200)
            t.arrive(C, "a", 1, 1, 50)
            t.store(C, "a", [1], 60)
            return t.evidence(), {"classes": {"stored": 1},
                                  "route_hits": {"late": 1}, "accounting": "probe"}

        def as_declared(e, x):
            pass

        def no_registry(e, x):
            x["registry"] = False

        def legacy_no_registry(e, x):
            x.update(accounting="legacy", registry=False)

        def legacy_registry(e, x):
            x["accounting"] = "legacy"

        for name, base, violation in (
            ("resent after a reply", resent(False), "resent_after_commit"),
            ("resent after a lost reply", resent(True), "resent_after_commit"),
            ("overlapping attempts", overlapping, "concurrent_attempt"),
        ):
            with self.subTest(name):
                self.table([
                    ("probe", "fail", [violation], [], as_declared),
                    ("probe without registry", "invalid", [],
                     ["bad_expectation"], no_registry),
                    ("legacy without registry", "pass", [], [],
                     legacy_no_registry),
                    ("legacy with registry", "pass", [], [], legacy_registry),
                ], base)
        self.table([("clean probe", "pass", [], [], as_declared)], probe)

    def test_each_finding_is_raised_where_it_is_found(self):
        """One edit per finding, matched on the text only that check writes."""
        def no_registry(e, x):
            x["registry"] = False

        def same_attempt(e, x):
            one(e["arrivals"], batch=B2)["attempt"] = one(
                e["arrivals"], batch=B1)["attempt"]

        def second_row(e, x):
            e["log"].append(dict(one(e["log"], batch=A3), tenant_seq=9))

        def set_row(batch, **values):
            return lambda e, x: one(e["log"], batch=batch).update(values)

        def same_number(e, x):
            e["arrivals"][1]["id"] = e["arrivals"][0]["id"]

        def same_moment(e, x):
            e["arrivals"].append(dict(one(e["arrivals"], batch=A1), id=99))
            no_registry(e, x)

        def one_seq_twice(e, x):
            one(e["deliveries"], seq=2, tenant="a").update(
                seq=1, record_id=A1 + "-0")

        def partial_stored_all(e, x):
            e["deliveries"].append(dict(one(e["deliveries"], seq=6), seq=5,
                                        record_id=A3 + "-0"))
            e["rejections"].clear()
            no_registry(e, x)

        def stray_rejection(e, x):
            e["rejections"].append({"tenant": "b", "signal": "logs", "seq": 9})

        def under_a_new_batch(e, x):
            t = Trace()
            t.arrive(NEW, "a", 1, 2, 2500)
            t.store(NEW, "a", [1, 2], 2510)
            extend(e, t)

        def either_copy(e, x):
            t = Trace()
            t.send("d", 1, 1, 10)
            t.send("d", 1, 1, 50, status=0)
            t.arrive(NEW, "d", 1, 1, 20)
            t.store(NEW, "d", [1], 30)
            t.arrive(batch_id(12), "d", 1, 1, 60, mode="400", state="refused",
                     status=400)
            t.row(batch_id(12), "d", 2, 1, outcome=3, at=70)
            extend(e, t)

        def unrouted(e, x):
            one(e["arrivals"], batch=A4)["route"] = None

        def counted_twice(e, x):
            e["routes"]["routes"][0]["requests"] += 1

        def no_attempt(e, x):
            one(e["arrivals"], batch=B1)["attempt"] = "gone"

        def without(key):
            def edit(e, x):
                del e[key]
                x["requires"].remove(key)
            return edit

        def replied(e, x):
            one(e["deliveries"], seq=3, replied_ns=None)["replied_ns"] = 1001

        def between_two_commits(e, x):
            for row in find(e["deliveries"], seq=3):
                row["committed_ns"] = 0
            e["samples"].append(sample("a", 1500, 6, 2, "complete"))

        def unordered(e, x):
            t = Trace()
            t.send("b", 2, 2, 300, status=0)
            extend(e, t)

        for name, reason, text, edit in (
            ("line kind", "unresolved_ledger", "unknown line kind",
             lambda e, x: e["ledger"].append(
                 dict(e["ledger"][0], kind="other"))),
            ("attempt twice", "ambiguous_attribution",
             "two arrivals for one attempt", same_attempt),
            ("batch twice", "ambiguous_attribution", "two log rows for batch",
             second_row),
            ("tenant_seq range", "ambiguous_attribution",
             "tenant_seq of batch " + A4, set_row(A4, tenant_seq=99)),
            ("tenant_seq shape", "ambiguous_attribution",
             "tenant_seq of batch " + A4, set_row(A4, tenant_seq=2)),
            ("row size", "ambiguous_attribution", "log row of batch",
             set_row(A3, n=3)),
            ("arrival id", "ambiguous_attribution", "two arrivals numbered",
             same_number),
            ("arrival time", "ambiguous_attribution", "two arrivals of " + A1,
             same_moment),
            ("sequence twice", "incoherent_delivery", "stored a sequence twice",
             one_seq_twice),
            ("partial", "fault_not_observed", "rejected nothing",
             partial_stored_all),
            ("rejection", "unattributed_delivery", "rejection b/logs/9",
             stray_rejection),
            ("which copy", "ambiguous_attribution", "which copy of d/logs/1",
             either_copy),
            ("route hits", "fault_not_observed", "arrival route hits", unrouted),
            ("route counts", "fault_not_observed", "route counts", counted_twice),
            ("attempt", "ambiguous_attribution", "has no attempt", no_attempt),
            ("consumer", "evidence_missing", "consumer", without("consumer")),
            ("tenant_ids", "evidence_missing", "tenant_ids",
             without("tenant_ids")),
            ("reply", "lost_reply_disagreement", "batch " + A2, replied),
            ("commit time", "timing_ambiguous", "may follow the sample",
             between_two_commits),
            ("order", "unmapped_row", "no tenant_seq order for b/logs", unordered),
        ):
            with self.subTest(name):
                result = judged(legacy, edit)
                self.assertEqual(result["status"], "invalid", result["detail"])
                self.assertTrue(
                    any(text in d for d in result["detail"].get(reason, ())),
                    result["detail"])

        with self.subTest("record under a new batch"):
            result = judged(legacy, under_a_new_batch)
            self.assertEqual(
                (result["status"], result["violations"]),
                ("fail", ["record_id_unstable"]), result["detail"])

        with self.subTest("attempt samples"):
            result = judged(probe, no_registry)
            self.assertIn("attempt samples need the registry",
                          result["detail"]["evidence_missing"])


def refused(status):
    """One stored batch, then one the intake refused with `status`."""
    t = Trace()
    t.send("a", 1, 2, 100)
    t.send("a", 3, 4, 200, status=status)
    t.arrive(A1, "a", 1, 2, 300, route="down")
    t.store(A1, "a", [1, 2], 320)
    expect = {"classes": {"stored": 2}, "route_hits": {"down": None},
              "intake_refusals": True, "requires": ["samples", "tenant_ids"]}
    samples = [sample("a", 700, 1, 1, "complete")]
    return t.evidence(samples=samples, tenant_ids=TENANTS), expect


class IntakeRefusals(unittest.TestCase):
    def test_a_declared_refusal_keeps_positions_checkable(self):
        for status in (429, 503):
            with self.subTest(status=status):
                evidence, expect = refused(status)
                self.assertEqual(oracle.judge(evidence, expect)["status"], "pass")

    def test_without_the_declaration_the_order_is_unknown(self):
        for status in (429, 503):
            with self.subTest(status=status):
                evidence, expect = refused(status)
                del expect["intake_refusals"]
                self.assertEqual(oracle.judge(evidence, expect)["invalid"],
                                 ["unmapped_row"])

    def test_a_commit_behind_a_refusal_is_a_violation(self):
        for status in (429, 503):
            with self.subTest(status=status):
                evidence, expect = refused(status)
                evidence["samples"][0]["committed"] = 2
                self.assertEqual(oracle.judge(evidence, expect)["violations"],
                                 ["committed_out_of_bounds"])

    def test_an_open_route_count_still_needs_a_hit(self):
        evidence, expect = refused(429)
        expect["route_hits"]["never"] = None
        self.assertEqual(oracle.judge(evidence, expect)["invalid"],
                         ["fault_not_observed"])


if __name__ == "__main__":
    unittest.main()
