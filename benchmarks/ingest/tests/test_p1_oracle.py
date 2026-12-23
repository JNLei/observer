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

TENANTS = {"a": 1, "b": 2}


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
               state="committed", ended=None, status=None):
        attempt = "attempt-%d" % (len(self.arrivals) + 1)
        self.arrivals.append({
            "id": len(self.arrivals) + 1, "attempt": attempt, "tenant": tenant,
            "signal": "logs", "batch": batch, "first_seq": first, "last_seq": last,
            "records": last - first + 1, "route": route, "mode": mode,
            "received_ns": at})
        self.attempts.append({
            "id": attempt, "state": state, "started_ns": at,
            "terminal_ns": at + 20 if ended is None else ended,
            "http_status": status, "rejected": 0 if state == "committed" else None})
        return attempt

    def store(self, batch, tenant, seqs, at, replied=True, first=None):
        for seq in seqs:
            ordinal = seq - (seqs[0] if first is None else first)
            self.deliveries.append({
                "tenant": tenant, "signal": "logs", "seq": seq,
                "record_id": "%s-%d" % (batch, ordinal), "received_ns": at - 5,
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
            "sink_log": "SINK_READY sqlite=3 mode=ok\n",
            "deliveries": self.deliveries, "rejections": self.rejections,
            "attempts": self.attempts, "log": self.log, "reconcile": {},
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
    t.arrive(A3, "a", 5, 6, 1100, mode="partial:1", route="part")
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
    e["deliveries"] += [dict(one(e["deliveries"], seq=1, tenant="a"))] * 2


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
        e["reconcile"] = {name: ["a/logs/1"]}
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
    x.pop("classes")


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
    one(e["deliveries"], seq=1, tenant="a")["committed_ns"] = 0
    one(e["attempts"], id="attempt-1")["state"] = "aborted"


def unattributed_arrival(e, x):
    t = Trace()
    t.arrive("", "", 0, 0, 20)
    extend(e, t)


def unattributed_delivery(e, x):
    e["deliveries"].append(dict(e["deliveries"][0], record_id=None))


def unclassified_row(e, x):
    one(e["log"], batch=A5).update(outcome=6, outcome_ns=950, auth_hold=0)
    x.pop("classes")


def unmapped_row(e, x):
    t = Trace()
    t.send("d", 1, 1, 10, status=0)
    t.row(NEW, "d", 1, 1, held=20)
    extend(e, t)


def unresolved_ledger(e, x):
    e["ledger"].remove(one(e["ledger"], kind="intent", tenant="a", first_seq=1))


INVALID = {f.__name__: f for f in (
    ambiguous_attribution, ambiguous_rejection, arrival_write_failed,
    attempt_still_open, attempt_without_arrival, clock_step, evidence_missing, fault_not_observed,
    intake_partial, lost_reply_disagreement, nothing_exercised, route_overflow,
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


if __name__ == "__main__":
    unittest.main()
