"""P1 S7d1 runner contract, loaders and capture. The trials here are hand-built
rows, not output of a running system; each control edits a passing copy and
must give its exact reason set."""

import contextlib
import copy
import fcntl
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import types
import unittest
from collections import defaultdict
from unittest import mock

P1 = str(Path(__file__).resolve().parents[1] / "p1")
if P1 not in sys.path:
    sys.path.insert(0, P1)

import evidence  # noqa: E402
import oracle  # noqa: E402
import scenarios_b  # noqa: E402
import test_p1_oracle as traces  # noqa: E402

REG = "ab" * 16
READY = "SINK_READY sqlite=3 mode=ok arrivals=on\n"


def stats(**changes):
    return dict({k: 0 for k in evidence.STAT_KEYS}, **changes)


def event(name, **fields):
    return dict(fields, event=name, t_ns=fields.get("t_ns", 0))


def of(events, name, signal=None):
    return [e for e in events if e["event"] == name
            and (signal is None or e.get("signal") == signal)]


def clean(accounting="probe", lost=False, profile="bench", tenants=("a",)):
    """`(plan, facts)` of one batch per tenant and signal. With `lost`, the
    first logs batch loses its first reply; legacy then sends it again."""
    plan = scenarios_b.plan(
        "unit", profile, accounting,
        {"stored_once": set()} if profile == "shipped" else
        {"stored_once": set(), "slots_released": {"attempt_sampler"}},
        tenants=tenants, classes={"stored": 2 * len(tenants)})
    trace = traces.Trace()
    pairs = [(t, s) for t in tenants for s in evidence.SIGNALS]
    for n, (tenant, signal) in enumerate(pairs):
        batch, at = "%032x" % (n + 1), 100 + 10 * n
        trace.send(tenant, 1, 1, at - 50)
        for line in trace.ledger[-2:]:
            line["signal"] = signal
        drop = lost and n == 0
        trace.arrive(batch, tenant, 1, 1, at, route="drop" if drop else None,
                     mode="commit_then_drop_reply" if drop else "ok")
        trace.store(batch, tenant, [1], at + 5, replied=not drop)
        trace.arrivals[-1]["signal"] = signal
        trace.deliveries[-1]["signal"] = signal
        if drop and accounting == "legacy":
            trace.arrive(batch, tenant, 1, 1, 300)
            trace.store(batch, tenant, [1], 305)
            trace.arrivals[-1]["signal"] = signal
            trace.deliveries[-1]["signal"] = signal
    if lost:
        plan.update(lost_replies=1, route_hits={"drop": 1},
                    max_copies=2 if accounting == "legacy" else 1,
                    duplicates=int(accounting == "legacy"))
    ids = {s: [a["attempt"] for a in trace.arrivals if a["signal"] == s]
           for s in evidence.SIGNALS}
    consumers = {s: {"attempt_accounting": accounting} for s in evidence.SIGNALS}
    events = [event("start", config={"consumers": consumers}),
              event("attempts", t_ns=200, by_signal=ids,
                    attempts=ids["logs"] + ids["traces"]),
              event("attempts", t_ns=900, by_signal={"logs": [], "traces": []},
                    attempts=[])]
    for signal in evidence.SIGNALS:
        ambiguous = int(lost and signal == "logs")
        events.append(event("consumer_exit", signal=signal, early=False,
                            panicked=False, stats=stats(ambiguous=ambiguous)))
    events.append(event("stop", clean=True, sample_errors=0,
                        sample_max_gap_ns=16_000_000, samples=10))
    shipped_log = "".join(
        "observe consumer %s: ConsumerStats { %s }\n"
        % (wire, ", ".join("%s: 0" % k for k in evidence.STAT_KEYS))
        for wire in ("logs", "spans"))
    samples = [dict(traces.sample(tenant, 700, 1, 1, "complete"), signal=signal,
                    faulted=False) for tenant, signal in pairs]
    reconcile = dict({name: [] for name in oracle.FIDELITY}, seed=42, run="r",
                     arm="b-stamped", delivered_count=len(trace.deliveries),
                     intent_record_count=len(pairs), sink_rejection_count=0)
    rows = {
        "ledger": trace.ledger, "arrivals": trace.arrivals,
        "arrival_status": {"rows": len(trace.arrivals), "failed": 0},
        "sink_log": READY, "deliveries": trace.deliveries, "rejections": [],
        "attempts": trace.attempts, "log": [], "reconcile": reconcile,
        "clock": [[1000, 0], [2000, 1000]],
        "routes": {"overflow": 0, "routes":
                   [{"id": "drop", "requests": 1}] if lost else []},
        "samples": samples,
        "tenant_ids": {t: traces.TENANTS[t] for t in tenants},
    }
    if profile != "shipped":
        rows["attempt_samples"] = [
            {"t_ns": e["t_ns"], "attempts": e["attempts"]}
            for e in of(events, "attempts")]
    if lost:
        rows["consumer"] = {"ambiguous": 1}
    mode = "probe" if accounting == "probe" else None
    processes = [{"name": name, "pid": pid, "exit": code, "planned_exit": code,
                  "closed": True, "log_sha256": "0" * 64, "log_bytes": 10}
                 for name, pid, code in (("sink", 1, -9), ("observe", 2, 0))]
    facts = {
        "oracle": rows, "processes": processes,
        "sinks": [{"log": READY, "hello": REG,
                   "counts": {"run_violations": 0, "auth_violations": 0}}],
        "sink_registry": {"tables": True, "id": REG},
        "logs": {s: {"attempt_mode": mode,
                     "registry_id": REG if mode else None}
                 for s in evidence.SIGNALS},
        "observers": [{"exit": 0,
                       "log": shipped_log if profile == "shipped" else "",
                       "events": None if profile == "shipped" else events}],
        "status": {"errors": 0, "drained": True, "drain_ns": 500},
        "reconcile": {"seed": 42, "run": "r", "arm": "b-stamped",
                      "output_existed": False},
    }
    return copy.deepcopy((plan, facts))


def weakened(old, new):
    """A copy of the oracle with one predicate weakened."""
    source = Path(oracle.__file__).read_text()
    assert source.count(old) == 1, old
    module = types.ModuleType("weakened_oracle")
    exec(compile(source.replace(old, new), "weakened_oracle", "exec"),
         module.__dict__)
    return module


def events_of(facts):
    return facts["observers"][0]["events"]


def drop_events(facts, name, signal=None):
    events = events_of(facts)
    for gone in of(events, name, signal):
        events.remove(gone)


class Contract(unittest.TestCase):
    def table(self, rows, **base):
        for name, reasons, edit in rows:
            with self.subTest(name):
                plan, facts = clean(**base)
                edit(plan, facts)
                got, detail = evidence.check(plan, facts)
                self.assertEqual(got, sorted(reasons), detail)

    def test_clean_trials_pass_contract_oracle_and_selfcheck(self):
        for base in ({}, {"accounting": "legacy"}, {"lost": True},
                     {"accounting": "legacy", "lost": True},
                     {"accounting": "legacy", "profile": "shipped"}):
            with self.subTest(**base):
                plan, facts = clean(**base)
                before = copy.deepcopy((plan, facts))
                self.assertEqual(evidence.check_plan(plan), [])
                self.assertEqual(evidence.check(plan, facts), ([], {}))
                judged = scenarios_b.assess(plan, facts)
                self.assertEqual(judged["status"], "pass",
                                 (judged["contract"], judged["oracle"],
                                  judged["selfcheck"]))
                self.assertEqual((plan, facts), before)

    def test_c2_accounting(self):
        def driver(*signals):
            def edit(p, f):
                for s in signals:
                    of(events_of(f), "start")[0]["config"]["consumers"][s][
                        "attempt_accounting"] = "legacy"
            return edit

        def stale_mode(p, f):
            f["logs"]["logs"]["attempt_mode"] = "probe"

        self.table([
            ("wrong", ["accounting_mismatch"], driver("logs", "traces")),
            ("mixed by signal", ["accounting_mismatch"], driver("traces")),
            ("probe mode absent", ["accounting_mismatch"],
             lambda p, f: f["logs"]["traces"].update(attempt_mode=None)),
        ])
        self.table([("stale probe mode", ["accounting_mismatch"], stale_mode)],
                   accounting="legacy")
        plan, _ = clean()
        del plan["accounting"]
        self.assertEqual(evidence.check_plan(plan), ["missing key accounting"])
        plan, _ = clean(profile="shipped", accounting="legacy")
        plan["accounting"] = "probe"
        self.assertTrue(evidence.check_plan(plan))

    def test_c3_registry(self):
        mismatch = ["registry_mismatch"]
        self.table([
            ("tables missing", mismatch,
             lambda p, f: f["sink_registry"].update(tables=False)),
            ("ID changed", mismatch,
             lambda p, f: f["sinks"][0].update(hello="cd" * 16)),
            ("log bound elsewhere", mismatch,
             lambda p, f: f["logs"]["logs"].update(registry_id="cd" * 16)),
            ("consumer saw another", mismatch,
             lambda p, f: f["observers"][0].update(
                 log="observe consumer logs: sink registry id mismatch; keeping\n")),
        ])

    def test_c4_reconciliation_is_of_this_trial(self):
        stale = ["reconcile_stale"]

        def verdict(**values):
            return lambda p, f: f["oracle"]["reconcile"].update(values)

        self.table([
            ("another run", stale, verdict(run="other")),
            ("another seed", stale, verdict(seed=7)),
            ("another arm", stale, verdict(arm="b")),
            ("before the last delivery", stale, verdict(delivered_count=1)),
            ("other intents", stale, verdict(intent_record_count=1)),
            ("other rejections", stale, verdict(sink_rejection_count=1)),
            ("existing path", stale,
             lambda p, f: f["reconcile"].update(output_existed=True)),
            ("a ledger line of another run", stale,
             lambda p, f: f["oracle"]["ledger"][0].update(run="other")),
        ])

    def test_c5_lost_replies_are_matched_per_arrival_and_signal(self):
        def swapped(p, f):
            first, again = [d for d in f["oracle"]["deliveries"]
                            if d["signal"] == "logs"]
            first["replied_ns"], again["replied_ns"] = (again["replied_ns"],
                                                        first["replied_ns"])

        def moved(p, f):
            for e in of(events_of(f), "consumer_exit"):
                e["stats"]["ambiguous"] = int(e["signal"] == "traces")

        for name, reason, edit in (("swapped", "lost_reply_arrival", swapped),
                                   ("moved", "lost_reply_signal", moved)):
            with self.subTest(name):
                plan, facts = clean("legacy", lost=True)
                edit(plan, facts)
                # The oracle alone cannot see it.
                verdict = oracle.judge(facts["oracle"],
                                       scenarios_b.expect_for(plan))
                self.assertEqual(verdict["status"], "pass", verdict["detail"])
                self.assertEqual(evidence.check(plan, facts)[0], [reason])
                self.assertEqual(scenarios_b.assess(plan, facts)["status"],
                                 "invalid")

    def test_c5_each_faulted_arrival_did_what_its_mode_says(self):
        lost = ["lost_reply_arrival"]

        def drop_arrival(f):
            return next(a for a in f["oracle"]["arrivals"]
                        if a["mode"] == "commit_then_drop_reply")

        self.table([
            ("not committed", lost, lambda p, f: next(
                a for a in f["oracle"]["attempts"]
                if a["id"] == drop_arrival(f)["attempt"]).update(state="open")),
            ("hang that stored", lost,
             lambda p, f: drop_arrival(f).update(mode="hang")),
            ("unmarked reply elsewhere", lost,
             lambda p, f: f["oracle"]["deliveries"][-1].update(replied_ns=None)),
        ], lost=True)

    def test_c5_each_arrival_is_identified(self):
        def twin(p, f):
            arrivals = f["oracle"]["arrivals"]
            arrivals.append(dict(arrivals[0], id=99))

        self.table([
            ("two arrivals at once", ["lost_reply_arrival"], twin),
            ("unmarked reply of no arrival", ["lost_reply_arrival"],
             lambda p, f: f["oracle"]["deliveries"][0].update(
                 received_ns=9999, replied_ns=None)),
        ])

    def test_c6_a_sampler_error_is_never_excused(self):
        self.table([
            ("event only", ["sampler_error"], lambda p, f: events_of(f).insert(
                1, event("sampler_error", signal="logs"))),
            ("count only", ["sampler_error"],
             lambda p, f: of(events_of(f), "stop")[0].update(sample_errors=1)),
        ])

    def test_c7_sampling_is_per_signal(self):
        def first(f):
            return of(events_of(f), "attempts")[0]

        def one_signal(p, f):
            del first(f)["by_signal"]["traces"]

        def swapped(p, f):
            by = first(f)["by_signal"]
            by["logs"], by["traces"] = by["traces"], by["logs"]

        def unknown(p, f):
            first(f)["by_signal"]["logs"].append("gone")
            first(f)["attempts"].append("gone")

        def moved_later(p, f):
            ids = first(f)["attempts"]
            events_of(f).insert(2, event(
                "attempts", t_ns=300, attempts=list(ids),
                by_signal={"logs": [], "traces": list(ids)}))

        self.table([
            ("changed signal between samples", ["sample_signal"], moved_later),
            # The only non-empty sample is unreadable, so none was seen.
            ("one signal absent", ["attempt_unsampled", "sample_signal"],
             one_signal),
            ("swapped", ["sample_signal"], swapped),
            ("no arrival and no fence", ["sample_signal"], unknown),
            ("gap", ["sampler_gap"], lambda p, f: of(events_of(f), "stop")[0]
             .update(sample_max_gap_ns=250_000_001)),
        ])

        def never_sampled(p, f):
            gone = first(f)["by_signal"]["logs"].pop(0)
            first(f)["attempts"].remove(gone)

        # Tenant b's logs attempt is still sampled, so only the lost one is not.
        self.table([("lost attempt unsampled", ["attempt_unsampled"],
                     never_sampled)], lost=True, tenants=("a", "b"))
        plan, facts = clean()
        unknown(plan, facts)
        facts["oracle"]["attempts"].append(
            {"id": "gone", "state": "refused", "http_status": None})
        self.assertEqual(evidence.check(plan, facts)[0], [], "a fenced ID")

    def test_m1_a_release_claim_needs_a_sampled_attempt_of_each_signal(self):
        def keep(*signals):
            def edit(plan, facts):
                sample = of(events_of(facts), "attempts")[0]
                for signal in evidence.SIGNALS:
                    if signal not in signals:
                        sample["by_signal"][signal] = []
                sample["attempts"] = (sample["by_signal"]["logs"]
                                      + sample["by_signal"]["traces"])
                facts["oracle"]["attempt_samples"][0]["attempts"] = sample["attempts"]
            return edit

        for name, edit in (("empty", keep()), ("no traces", keep("logs")),
                           ("no logs", keep("traces"))):
            with self.subTest(name):
                plan, facts = clean(tenants=("a", "b"))
                edit(plan, facts)
                # The oracle alone has nothing to object to.
                verdict = oracle.judge(facts["oracle"],
                                       scenarios_b.expect_for(plan))
                self.assertEqual(verdict["status"], "pass", verdict["detail"])
                judged = scenarios_b.assess(plan, facts)
                self.assertEqual(
                    (judged["status"], judged["contract"]["invalid"],
                     judged["selfcheck"]),
                    ("invalid", ["attempt_unsampled"], []))
                self.assertEqual(
                    {c["status"] for c in judged["claims"]}, {"invalid"})
                # Without a release claim the same samples are enough.
                plan["claims"] = {"stored_once": set()}
                self.assertEqual(evidence.check(plan, facts)[0], [])

        with self.subTest("traces sampled only as a fence"):
            plan, facts = clean()
            keep("logs")(plan, facts)
            sample = of(events_of(facts), "attempts")[0]
            sample["by_signal"]["traces"] = ["gone"]
            sample["attempts"] = sample["attempts"] + ["gone"]
            facts["oracle"]["attempts"].append(
                {"id": "gone", "state": "refused", "http_status": None})
            self.assertEqual(evidence.check(plan, facts)[0],
                             ["attempt_unsampled"])

    def test_weakened_oracle_predicates_fail_the_selfcheck(self):
        """Each weakened oracle passes this valid evidence, so only the
        self-check can tell that it is weak."""
        for name, old, new, caught in (
            ("release not checked",
             'if end is None or end > after["t_ns"]:', "if False:",
             "release_early"),
            ("any known tenant accepted",
             'elif sample["reported_tenant"] != ids[sample["tenant"]]:',
             'elif sample["reported_tenant"] not in ids.values():',
             "swap_tenants"),
        ):
            with self.subTest(name):
                plan, facts = clean(tenants=("a", "b"))
                weak = weakened(old, new)
                self.assertEqual(weak.judge(
                    facts["oracle"], scenarios_b.expect_for(plan))["status"], "pass")
                with mock.patch.object(scenarios_b, "oracle", weak):
                    judged = scenarios_b.assess(plan, facts)
                self.assertEqual(
                    (judged["status"], judged["contract"]),
                    ("invalid", {"invalid": ["selfcheck"],
                                 "detail": {"selfcheck": [caught]}}))

    def test_the_unchanged_oracle_sees_what_the_controls_plant(self):
        for edit, violation in (
            (scenarios_b.swap_tenants, "tenant_mismatch"),
            (scenarios_b.release_early, "released_before_evidence"),
        ):
            with self.subTest(violation):
                plan, facts = clean(tenants=("a", "b"))
                self.assertTrue(edit(facts["oracle"]))
                judged = scenarios_b.assess(plan, facts)
                self.assertEqual(
                    (judged["status"], judged["oracle"]["violations"]),
                    ("fail", [violation]))

    def test_release_early_leaves_an_earlier_attempt_of_a_batch_alone(self):
        rows = {
            "arrivals": [{"attempt": a, "batch": "b", "received_ns": n}
                         for n, a in enumerate(("first", "again"))],
            "attempts": [{"id": a, "terminal_ns": 5} for a in ("first", "again")],
            "attempt_samples": [{"t_ns": 10, "attempts": ["first"]},
                                {"t_ns": 20, "attempts": ["again"]},
                                {"t_ns": 30, "attempts": []}],
        }
        self.assertTrue(scenarios_b.release_early(rows))
        self.assertEqual([a["terminal_ns"] for a in rows["attempts"]], [5, 31])

    def test_a_plan_must_name_each_control_that_applies(self):
        base = scenarios_b.SCENARIOS["runner-baseline"][0]
        for name, lacking in (("swap_tenants", "selfchecks lacks swap_tenants"),
                              ("release_early", "selfchecks lacks release_early"),
                              ("drop_delivery", "selfchecks lacks drop_delivery")):
            with self.subTest(name):
                plan = dict(base, selfchecks=tuple(
                    c for c in base["selfchecks"] if c != name))
                self.assertEqual(evidence.check_plan(plan), [lacking])
        self.assertEqual(
            evidence.check_plan(dict(base, claims={"slots_released": set()})),
            ["slots_released needs the attempt sampler"])
        shipped = scenarios_b.plan("p", "shipped", "legacy",
                                   {"slots_released": {"attempt_sampler"}})
        self.assertEqual(evidence.check_plan(shipped), [])
        self.assertNotIn("release_early", shipped["selfchecks"])
        single, _ = clean()
        self.assertNotIn("swap_tenants", single["selfchecks"])

    def test_c8_missing_stop_stats(self):
        def stop(**values):
            return lambda p, f: of(events_of(f), "stop")[0].update(values)

        def counters(change):
            return lambda p, f: change(
                of(events_of(f), "consumer_exit", "logs")[0]["stats"])

        def exit_three(p, f):
            f["observers"][0]["exit"] = 3
            f["processes"][1]["exit"] = 3

        missing = ["stop_stats_missing"]
        self.table([
            # Without `stop` the sampler's error count is unknown too.
            ("missing stop", ["driver_unclean"],
             lambda p, f: drop_events(f, "stop")),
            ("not clean", ["driver_unclean"], stop(clean=False)),
            ("deadline", ["driver_unclean"], lambda p, f: events_of(f).append(
                event("shutdown_deadline"))),
            ("missing exit", missing,
             lambda p, f: drop_events(f, "consumer_exit", "traces")),
            ("missing counter", missing, counters(lambda s: s.pop("ambiguous"))),
            ("extra counter", missing, counters(lambda s: s.update(new=0))),
            ("an exit of no configured signal", missing, lambda p, f: events_of(
                f).append(event("consumer_exit", signal="spans", early=False,
                                panicked=False, stats=stats()))),
            ("panicked", missing, lambda p, f: of(
                events_of(f), "consumer_exit", "logs")[0].update(panicked=True)),
            ("exit 3", ["capture_incomplete", "driver_unclean"], exit_three),
        ])
        plan, facts = clean()
        drop_events(facts, "consumer_exit", "traces")
        self.assertIsNone(evidence.consumer_evidence(plan, facts["observers"]))

    def test_early_or_faulted_consumers(self):
        early = ["consumer_exited_early"]
        self.table([
            ("early", early, lambda p, f: of(
                events_of(f), "consumer_exit", "logs")[0].update(early=True)),
            ("faulted", early, lambda p, f: of(
                events_of(f), "consumer_exit",
                "logs")[0]["stats"].update(faulted=1)),
        ])

    def test_c9_shipped_stats(self):
        line = "observe consumer logs: ConsumerStats { %s }" % ", ".join(
            "%s: %d" % (k, i) for i, k in enumerate(evidence.STAT_KEYS))
        good = {k: i for i, k in enumerate(evidence.STAT_KEYS)}
        self.assertEqual(evidence.parse_shipped_stats(line), {"logs": good})
        self.assertEqual(
            evidence.parse_shipped_stats(line.replace(" logs:", " spans:")),
            {"traces": good})
        for name, text in (
            ("missing", ""),
            ("repeated", line + "\n" + line),
            ("unknown counter", line.replace(" }", ", extra: 1 }")),
            ("one short", line.replace("dispatched: 0, ", "")),
            ("not a number", line.replace("retired: 1", "retired: x")),
            ("task failed", "observe consumer logs: task failed: boom"),
        ):
            with self.subTest(name):
                self.assertEqual(evidence.parse_shipped_stats(text), {})
        self.table([("no line", ["stop_stats_missing"],
                     lambda p, f: f["observers"][0].update(log="")),
                    ("bad exit", ["driver_unclean"],
                     lambda p, f: f["observers"][0].update(exit=1))],
                   accounting="legacy", profile="shipped")

    def test_c10_incomplete_capture(self):
        incomplete = ["capture_incomplete"]

        def second_start(p, f):
            f["sinks"].append(copy.deepcopy(f["sinks"][0]))

        self.table([
            ("no log", incomplete,
             lambda p, f: f["processes"][1].update(log_sha256=None)),
            ("log open", incomplete,
             lambda p, f: f["processes"][0].update(closed=False)),
            ("truncated log", incomplete,
             lambda p, f: f["sinks"][0].update(log="SINK_REA")),
            ("unplanned sink start", incomplete, second_start),
            ("missing segment", incomplete,
             lambda p, f: p.update(observer_segments=("clean", "clean"))),
            ("log over cap", ["resource_cap"], lambda p, f: f["processes"][0]
             .update(log_bytes=evidence.LIMITS["log_bytes"] + 1)),
            ("run violation", ["sink_refused_unrecorded"], lambda p, f:
             f["sinks"][0]["counts"].update(run_violations=1)),
            ("no counts", ["sink_refused_unrecorded"],
             lambda p, f: f["sinks"][0].update(counts=None)),
        ])

    def test_status_polls(self):
        failed = ["status_sample_error"]
        self.table([
            ("an error", failed, lambda p, f: f["status"].update(errors=1)),
            ("none after the drain", failed,
             lambda p, f: f["status"].update(drain_ns=701)),
        ])

    def test_an_unconfirmed_drain_cannot_pass(self):
        plan, facts = clean()
        facts["status"]["drained"] = False
        judged = scenarios_b.assess(plan, facts)
        self.assertEqual(judged["contract"]["invalid"], ["drain_unconfirmed"])
        # Where the oracle already fails the trial, it stays a `fail`.
        facts["oracle"]["reconcile"]["corrupt"] = ["a/logs/1"]
        judged = scenarios_b.assess(plan, facts)
        self.assertEqual((judged["status"], judged["contract"]["invalid"]),
                         ("fail", []))

    def test_c11_merged_samples_judge_as_the_full_ones_do(self):
        controls = ("index_overclaim", "tenant_mismatch", "position_regressed",
                    "committed_out_of_bounds", "completeness_false", "not_drained")
        for name in (None,) + controls:
            with self.subTest(name):
                base, edit = (traces.VIOLATIONS[name] if name else
                              (traces.legacy, lambda e, x: None))
                rows, expect = copy.deepcopy(base())
                edit(rows, expect)
                rows["samples"] = [
                    dict(s, start_ns=s["start_ns"] + d, end_ns=s["end_ns"] + d)
                    for s in rows["samples"] for d in (0, 1, 2)]
                full = oracle.judge(rows, expect)
                merged = oracle.judge(
                    dict(rows, samples=evidence.merge_samples(rows["samples"])),
                    expect)
                self.assertEqual(
                    (merged["status"], merged["violations"], merged["invalid"]),
                    (full["status"], full["violations"], full["invalid"]))
                self.assertLess(len(evidence.merge_samples(rows["samples"])),
                                len(rows["samples"]))

    def test_c12_each_selfcheck_gives_its_exact_set(self):
        plan, facts = clean(tenants=("a", "b"))
        plan["selfchecks"] = evidence.SELFCHECKS
        got = scenarios_b.assess(plan, facts)["selfcheck"]
        self.assertEqual([(c["mutation"], c["got"], c["ok"]) for c in got], [
            ("drop_delivery", ["acked_missing"], True),
            ("misreport_tenant", ["tenant_mismatch"], True),
            ("swap_tenants", ["tenant_mismatch"], True),
            ("leak_attempt", ["capacity_not_returned"], True),
            ("release_early", ["released_before_evidence"], True)])

        # One tenant: there is no second one to swap with.
        plan, facts = clean()
        plan["selfchecks"] += ("swap_tenants",)
        self.assertEqual(scenarios_b.assess(plan, facts)["contract"]["invalid"],
                         ["selfcheck"])

        # No attempt samples to edit: the mutation cannot apply.
        plan, facts = clean("legacy", profile="shipped")
        plan["selfchecks"] = ("drop_delivery", "leak_attempt")
        judged = scenarios_b.assess(plan, facts)
        self.assertEqual((judged["status"], judged["contract"]["invalid"]),
                         ("invalid", ["selfcheck"]))

        plan, facts = clean()
        wrong = (scenarios_b.drop_delivery, ["tenant_mismatch"])
        with mock.patch.dict(scenarios_b.MUTATIONS, {"drop_delivery": wrong}):
            judged = scenarios_b.assess(plan, facts)
        self.assertEqual((judged["status"], judged["contract"]["invalid"]),
                         ("invalid", ["selfcheck"]))

    def test_every_reason_the_contract_raises_is_declared(self):
        with self.assertRaises(AssertionError):
            evidence.Invalid("undeclared")


class Loaders(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.dir = Path(temp.name)

    def write(self, text, name="x.jsonl"):
        path = self.dir / name
        path.write_text(text)
        return path

    def reason(self, call, *args):
        with self.assertRaises(evidence.Invalid) as caught:
            call(*args)
        return caught.exception.reason

    def test_torn_bad_or_unpaired_lines_are_invalid(self):
        intent = json.dumps({"kind": "intent", "run": "r"}) + "\n"
        result = json.dumps({"kind": "result", "run": "r"}) + "\n"
        self.assertEqual(len(evidence.load_ledger([self.write(intent + result)])), 2)
        for text in (intent + result[:-1], intent, "[]\n", "{\n", intent + "\n"):
            with self.subTest(text=text):
                self.assertEqual(
                    self.reason(evidence.load_ledger, [self.write(text)]),
                    "evidence_unreadable")

    def test_a_missing_file_or_a_torn_line_alone_is_invalid(self):
        self.assertEqual(
            self.reason(evidence.read_bounded, self.dir / "none", 10),
            "evidence_unreadable")
        self.assertEqual(self.reason(evidence.jsonl, self.write('{}\n{"a"')),
                         "evidence_unreadable")

    def test_retained_rows_take_the_tenant_name_and_hex_batch(self):
        conn = sqlite3.connect(":memory:")
        self.addCleanup(conn.close)
        conn.execute("CREATE TABLE meta(key, value)")
        conn.execute("INSERT INTO meta VALUES('attempt_mode', 'probe')")
        conn.execute(
            "CREATE TABLE batches(pos, tenant, tenant_seq, batch_id, n, outcome,"
            " outcome_ns, auth_hold, auth_hold_ns, delivery_flags, rejected_count)")
        conn.execute("INSERT INTO batches VALUES(1, 7, 1, x'00ff', 2, NULL, NULL,"
                     " 0, NULL, 0, NULL)")
        table = evidence.log_tables(conn, "traces", {"a": 7})
        self.assertEqual(
            (table["attempt_mode"], table["registry_id"]), ("probe", None))
        self.assertEqual(
            [(r["tenant"], r["signal"], r["batch"]) for r in table["rows"]],
            [("a", "traces", "00ff")])
        self.assertEqual(self.reason(evidence.log_tables, conn, "logs", {"b": 8}),
                         "evidence_unreadable")

    def test_f1_caps(self):
        path = self.write("x" * 11)
        self.assertEqual(self.reason(evidence.read_bounded, path, 10),
                         "resource_cap")
        many = [dict(traces.sample("a", n, n, 0, "complete"), faulted=False)
                for n in range(evidence.LIMITS["merged_samples"] + 1)]
        self.assertEqual(self.reason(evidence.merge_samples, many), "resource_cap")
        self.assertEqual(self.reason(scenarios_b.Deadline(-1).left), "deadline")

    def test_routes_are_summed_and_an_id_keeps_its_spec(self):
        reply = {"overflow": 0, "routes": [{"id": "r", "spec": "s", "requests": 2}]}
        self.assertEqual(evidence.sum_routes([reply, reply]), {
            "overflow": 0, "routes": [{"id": "r", "requests": 4}]})
        other = {"overflow": 1, "routes": [{"id": "r", "spec": "t", "requests": 1}]}
        self.assertEqual(self.reason(evidence.sum_routes, [reply, other]),
                         "evidence_unreadable")


class Capture(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.dir = Path(temp.name).resolve()
        self.db, self.lock = self.dir / "x.sqlite", self.dir / "x.lock"
        self.lock.touch()
        self.process = {"name": "p", "pid": 1, "exit": 0, "planned_exit": 0}

    def database(self, mode="wal"):
        conn = sqlite3.connect(str(self.db))
        self.addCleanup(conn.close)
        conn.execute("PRAGMA journal_mode=%s" % mode)
        conn.execute("CREATE TABLE t(n)")
        conn.execute("INSERT INTO t VALUES(1)")
        conn.commit()
        return conn

    def capture(self, name="out", **process):
        return evidence.capture(dict(self.process, **process), [self.db],
                                [self.lock], self.dir / name)

    def refused(self, call, *args, **kwargs):
        with self.assertRaises(evidence.Invalid) as caught:
            call(*args, **kwargs)
        return caught.exception.reason

    def count(self, captured, mode="wal"):
        return evidence.inspect(
            *captured, "x.sqlite", mode,
            lambda c: c.execute("SELECT COUNT(*) FROM t").fetchone()[0],
            self.dir / "clones")

    def test_a_database_and_its_wal_are_copied_and_only_a_clone_is_opened(self):
        self.database()  # left open, so the WAL stays
        path, sha = self.capture()
        manifest = json.loads(path.read_text())
        [entry] = manifest["databases"]
        self.assertEqual((entry["wal_absent"], entry["shm_present"]), (False, True))
        self.assertEqual([f["name"] for f in entry["files"]],
                         ["x.sqlite", "x.sqlite-wal"])
        copied = sorted(p.name for p in path.parent.iterdir())
        self.assertEqual(copied, ["manifest.json", "x.sqlite", "x.sqlite-wal"])
        before = {p.name: p.read_bytes() for p in path.parent.iterdir()}
        self.assertEqual(self.count((path, sha)), 1)
        self.assertEqual({p.name: p.read_bytes() for p in path.parent.iterdir()},
                         before)
        self.assertEqual(list((self.dir / "clones").iterdir()), [])
        # A journal mode other than the database's own is refused.
        self.assertEqual(self.refused(self.count, (path, sha), "delete"),
                         "evidence_unreadable")

    def test_an_absent_wal_is_recorded(self):
        conn = self.database()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        conn.close()
        # Apple's SQLite keeps the WAL file across a close.
        for suffix in ("-wal", "-shm"):
            with contextlib.suppress(FileNotFoundError):
                Path(str(self.db) + suffix).unlink()
        path, sha = self.capture()
        self.assertTrue(json.loads(path.read_text())["databases"][0]["wal_absent"])
        self.assertEqual(self.count((path, sha)), 1)

    def test_an_unplanned_exit_or_a_held_lock_is_refused(self):
        self.database().close()
        for process in ({"exit": None}, {"exit": 1}):
            with self.subTest(**process):
                self.assertEqual(self.refused(self.capture, **process),
                                 "capture_custody")
        with open(self.lock, "r+") as held:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assertEqual(self.refused(self.capture), "capture_custody")
        self.assertFalse((self.dir / "out").exists())
        self.lock.unlink()
        self.assertEqual(self.refused(self.capture), "capture_custody")

    def test_only_a_plain_single_link_unchanged_file_is_copied(self):
        self.database().close()
        real = self.dir / "real"

        def symlink():
            self.db.rename(real)
            self.db.symlink_to(real)
            return "capture_source"

        def hard_link():
            os.link(str(self.db), str(real))
            return "capture_source"

        def journal():
            Path(str(self.db) + "-journal").touch()
            return "capture_source"

        def undo():
            if self.db.is_symlink():
                self.db.unlink()
                real.rename(self.db)
            for path in (real, Path(str(self.db) + "-journal")):
                with contextlib.suppress(FileNotFoundError):
                    path.unlink()

        for n, plant in enumerate((symlink, hard_link, journal)):
            with self.subTest(plant.__name__):
                reason = plant()
                self.assertEqual(self.refused(self.capture, "out%d" % n), reason)
                undo()

        with mock.patch.dict(evidence.LIMITS, database_bytes=10):
            self.assertEqual(self.refused(self.capture, "big"), "resource_cap")

        copy_bytes = evidence._copy_bytes

        def change_while_copied(fd, out):
            copy_bytes(fd, out)
            with open(self.db, "ab") as f:
                f.write(b"more")

        with mock.patch.object(evidence, "_copy_bytes", change_while_copied):
            self.assertEqual(self.refused(self.capture, "moved"), "capture_changed")

    def test_an_edited_copy_or_manifest_is_refused_before_loading(self):
        self.database().close()
        path, sha = self.capture()
        manifest = path.read_bytes()
        path.write_bytes(manifest + b" ")
        self.assertEqual(self.refused(self.count, (path, sha)), "capture_changed")
        path.write_bytes(manifest)
        with open(path.parent / "x.sqlite", "ab") as f:
            f.write(b"x")
        self.assertEqual(self.refused(self.count, (path, sha)), "capture_changed")
        (path.parent / "x.sqlite").unlink()
        self.assertEqual(self.refused(self.count, (path, sha)), "capture_changed")
        self.assertEqual(list((self.dir / "clones").iterdir()), [])

    def test_a_database_not_captured_or_not_readable_is_refused(self):
        self.database().close()
        captured = self.capture()
        for name, query, reason in (
            ("y.sqlite", None, "capture_incomplete"),
            ("x.sqlite", lambda c: c.execute("SELECT * FROM missing"),
             "evidence_unreadable"),
        ):
            with self.subTest(name):
                self.assertEqual(self.refused(
                    evidence.inspect, *captured, name, "wal", query,
                    self.dir / "clones"), reason)


class Faults(unittest.TestCase):
    """The contract's fault expectations, on the clean trial's own rows."""

    PAIRS = (("a", "logs"), ("a", "traces"))

    def outage(self):
        plan, facts = clean()
        plan.update(refusals={("a", "logs"): 429}, stalled=(self.PAIRS[0],),
                    progressed=(self.PAIRS[1],))
        facts["oracle"]["ledger"] = facts["oracle"]["ledger"] + [
            {"kind": "result", "tenant": "a", "signal": "logs", "http_status": 429}]
        row = {"committed": 1, "indexed": 0, "acked": 1}
        facts["marks"] = {
            "fault": {self.PAIRS[0]: dict(row),
                      self.PAIRS[1]: dict(row, indexed=1)},
            "live": {self.PAIRS[0]: dict(row, acked=2)}}
        return plan, facts

    def reasons(self, plan, facts):
        bad = defaultdict(list)
        evidence._faults(plan, facts, bad)
        return sorted(bad)

    def test_the_planned_outage_is_accepted(self):
        self.assertEqual(self.reasons(*self.outage()), [])

    def test_each_missing_part_of_the_outage_is_rejected(self):
        def refusal_missing(plan, facts):
            facts["oracle"]["ledger"].pop()

        def not_stalled(plan, facts):
            facts["marks"]["fault"][self.PAIRS[0]]["indexed"] = 1

        def refused_but_committed(plan, facts):
            facts["marks"]["fault"][self.PAIRS[0]]["committed"] = 2

        def other_signal_stalled(plan, facts):
            facts["marks"]["fault"][self.PAIRS[1]]["indexed"] = 0

        def backlog_gone_before_live(plan, facts):
            facts["marks"]["live"][self.PAIRS[0]]["indexed"] = 1

        def no_live_batch(plan, facts):
            facts["marks"]["live"][self.PAIRS[0]]["acked"] = 1

        for edit in (refusal_missing, not_stalled, refused_but_committed,
                     other_signal_stalled, backlog_gone_before_live, no_live_batch):
            with self.subTest(edit.__name__):
                plan, facts = self.outage()
                edit(plan, facts)
                self.assertEqual(self.reasons(plan, facts), ["outage_not_observed"])

    def test_the_duplicate_count_is_exact(self):
        plan, facts = clean()
        self.assertEqual(self.reasons(dict(plan, duplicates=1), facts),
                         ["duplicate_mismatch"])


if __name__ == "__main__":
    unittest.main()
