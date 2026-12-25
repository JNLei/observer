"""P1 S7d1 scenario entry point, result and exit code. No Observer or p1-bench
binary is run: a fake rig stands where a process would start."""

import itertools
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import types
import unittest
from unittest import mock

P1 = Path(__file__).resolve().parents[1] / "p1"
if str(P1) not in sys.path:
    sys.path.insert(0, str(P1))

import evidence  # noqa: E402
import scenarios_b  # noqa: E402
import test_p1_evidence as built  # noqa: E402


def no_process(*args, **kwargs):
    raise AssertionError("a process was started")


RIG = types.SimpleNamespace(
    Child=no_process, free_ports=no_process,
    ArmB=types.SimpleNamespace(clean=lambda verdict: True))


def trial(status, *claims):
    return {"status": status, "claims": [{"status": c} for c in claims]}


class Verdicts(unittest.TestCase):
    def test_b1_only_all_pass_gives_zero(self):
        statuses = ("pass", "fail", "invalid", "error", "unsupported", "new", None)
        for one, two, whole in itertools.product(statuses, repeat=3):
            seen = {one, two, whole}
            want = (0 if seen == {"pass"}
                    else 3 if seen <= {"pass", "unsupported"} else 1)
            with self.subTest(one=one, two=two, whole=whole):
                self.assertEqual(
                    scenarios_b.exit_code([trial(whole, one, two)]), want)
        self.assertEqual(scenarios_b.exit_code([]), 1)
        self.assertEqual(scenarios_b.exit_code([trial("pass")]), 1)

    def test_worst_first(self):
        for a, b in itertools.combinations(scenarios_b.ORDER, 2):
            self.assertEqual(scenarios_b.worst([b, a]), a)
        self.assertEqual(scenarios_b.worst(["pass", "new"]), "error")
        self.assertEqual(scenarios_b.worst([]), "error")

    def test_a_shipped_claim_that_needs_a_sampler_is_unsupported(self):
        plan = scenarios_b.plan("p", "shipped", "legacy",
                                {"released": {"attempt_sampler"}, "once": set()})
        rows = scenarios_b.claim_rows(plan, "pass", [])
        self.assertEqual([(c["name"], c["status"], c["reasons"]) for c in rows], [
            ("once", "pass", []),
            ("released", "unsupported", ["profile_has_no_sampler"])])
        self.assertEqual(scenarios_b.claim_rows(plan, "invalid", [])[1]["status"],
                         "invalid")


class Plans(unittest.TestCase):
    def test_every_plan_is_well_formed_and_all_leaves_out_the_planted(self):
        for name, plans in scenarios_b.SCENARIOS.items():
            for plan in plans:
                with self.subTest(plan["name"]):
                    self.assertEqual(evidence.check_plan(plan), [])
        real = ["runner-baseline", "outage", "isolation", "lost-reply"]
        self.assertEqual(scenarios_b.select(["all"]), real)
        self.assertEqual(
            scenarios_b.select(["planted-invalid", "all", "all"]),
            ["planted-invalid"] + real)

    def test_refusals_are_decided_from_the_plan(self):
        base = scenarios_b.SCENARIOS["runner-baseline"][0]
        for changes, want in (
            ({}, []),
            ({"lost_replies": 1}, []),
            ({"lost_replies": 0, "observer_segments": ("sigkill", "clean")},
             ["consumer_stats_lost_to_sigkill"]),
            ({"lost_replies": 1, "sink_starts": 2},
             ["lost_reply_with_sink_restart"]),
            ({"observer_segments": ("sigkill", "clean")},
             ["not_implemented_in_runner"]),
            ({"sink_starts": 2}, ["not_implemented_in_runner"]),
            ({"profile": "fault"}, ["not_implemented_in_runner"]),
        ):
            with self.subTest(**changes):
                self.assertEqual(evidence.refusals(dict(base, **changes)), want)


class Trials(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.out = Path(temp.name)

    def context(self, rig=RIG):
        return {"rig": rig, "seed": 1, "out": self.out,
                "binaries": {k: Path(sys.executable)
                             for k in ("observe", "bin", "driver")}}

    def run_trial(self, plan, rig=RIG):
        return scenarios_b.run_trial(self.context(rig), "s", plan)

    def test_c1_a_plan_with_a_missing_or_unknown_key_starts_nothing(self):
        base = scenarios_b.SCENARIOS["runner-baseline"][0]
        broken = [{k: v for k, v in base.items() if k != gone}
                  for gone in evidence.PLAN_KEYS]
        broken += [dict(base, extra=1), dict(base, claims={}),
                   dict(base, selfchecks=("misreport_tenant",)),
                   dict(base, observer_segments=("sigkill",))]
        for plan in broken:
            got = self.run_trial(plan)
            self.assertEqual((got["status"], got["contract"]["invalid"],
                              got["processes"], got["ok"]),
                             ("invalid", ["bad_plan"], [], False))
            self.assertEqual(scenarios_b.exit_code([got]), 1)
        self.assertEqual(list(self.out.iterdir()), [])

    def test_b2_planted_unsupported_starts_nothing_and_never_exits_0(self):
        got = self.run_trial(scenarios_b.SCENARIOS["planted-unsupported"][0])
        self.assertEqual((got["status"], got["ok"], got["processes"], got["dir"]),
                         ("unsupported", False, [], None))
        self.assertEqual(
            [(c["status"], c["reasons"]) for c in got["claims"]],
            [("unsupported", ["consumer_stats_lost_to_sigkill"])] * 2)
        self.assertEqual(scenarios_b.exit_code([got]), 3)
        passing = trial("pass", "pass")
        self.assertEqual(scenarios_b.exit_code([passing, got]), 3)
        code = scenarios_b.write_result(self.out, 1, {}, [passing, got])
        result = json.loads((self.out / "result.json").read_text())
        self.assertEqual((code, result["exit_code"], result["failed"],
                          result["complete"], result["schema"]),
                         (3, 3, True, False, 2))

    def test_b2_planted_invalid_is_rejected_for_exactly_its_reason(self):
        plan, facts = built.clean()
        plan["route_hits"] = {"never": 1}
        got = scenarios_b.assess(plan, facts)
        self.assertEqual(
            (got["status"], got["contract"]["invalid"], got["oracle"]["invalid"],
             got["oracle"]["violations"], got["selfcheck"]),
            ("invalid", [], ["fault_not_observed"], [], []))
        self.assertEqual({c["status"] for c in got["claims"]}, {"invalid"})

    def fake_rig(self, started, fail_on):
        """Processes that exit 0 at once; spawning `fail_on` raises."""
        def child(name, argv, env, log_dir, log):
            if name == fail_on:
                raise RuntimeError("boom " + name)
            Path(log).write_text("SINK_READY arrivals=on\n")
            proc = types.SimpleNamespace(pid=100 + len(started),
                                         poll=lambda: 0, wait=lambda timeout: 0)
            made = types.SimpleNamespace(
                name=name, proc=proc, log=log, stopped=[],
                alive=lambda: True)
            made.stop = lambda *a: made.stopped.append(True)
            started.append(made)
            return made

        return types.SimpleNamespace(
            Child=child, free_ports=lambda n: list(range(1, n + 1)),
            ArmB=type("ArmB", (), {"__init__": lambda self, *a: None,
                                   "clean": staticmethod(lambda v: True)}),
            control=lambda port, command: '{"registry": "x"}')

    def test_b3_an_exception_is_an_error_with_a_result_and_reaped_children(self):
        started = []
        rig = self.fake_rig(started, fail_on="observe")
        args = types.SimpleNamespace(
            out=self.out, observe=sys.executable, bin=sys.executable,
            driver=sys.executable, seed=1, scenario=["runner-baseline"])
        with mock.patch("sys.stdout"):
            code = scenarios_b.run(args, rig)
        self.assertEqual(code, 1)
        result = json.loads((self.out / "result.json").read_text())
        self.assertEqual([t["status"] for t in result["trials"]], ["error"] * 2)
        self.assertIn("boom observe",
                      result["trials"][0]["contract"]["detail"]["error"][0])
        self.assertEqual([c.name for c in started], ["init", "sink"] * 2)
        self.assertTrue(all(c.stopped for c in started))
        for got in result["trials"]:
            self.assertFalse((Path(got["dir"]) / "clones").exists())

    def test_too_little_disk_or_too_many_records_is_a_resource_cap(self):
        plan = scenarios_b.SCENARIOS["runner-baseline"][0]
        for patch in (mock.patch.dict(evidence.LIMITS, free_bytes=1 << 62),
                      mock.patch.object(scenarios_b, "RECORDS", 10_000)):
            with patch:
                got = self.run_trial(plan)
            self.assertEqual((got["status"], got["contract"]["invalid"],
                              got["processes"]), ("invalid", ["resource_cap"], []))

    def test_f3_tokens_are_removed_and_a_leak_is_invalid(self):
        self.assertEqual(
            scenarios_b.redact(["gen", "--token", "sekret", "--run", "r"]),
            ["gen", "--token", "<removed>", "--run", "r"])
        self.assertEqual(
            scenarios_b.scrub({"a": ["x sekret y", 1, None]}, ["sekret"]),
            {"a": ["x <removed> y", 1, None]})
        (self.out / "state").mkdir()
        (self.out / "state" / "bootstrap.token").write_text("sekret")
        (self.out / "clean.log").write_text("nothing")
        self.assertEqual(scenarios_b.leaked(self.out, ["sekret"]), [])
        (self.out / "observe.log").write_text("token=sekret")
        self.assertEqual(scenarios_b.leaked(self.out, ["sekret"]), ["observe.log"])


class Lifecycle(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.dir = Path(temp.name)

    def reason(self, call, *args):
        with self.assertRaises(evidence.Invalid) as caught:
            call(*args)
        return caught.exception.reason

    def test_a_process_that_fails_or_outlives_the_deadline_is_invalid(self):
        def rig(code):
            def wait(timeout):
                if code is None:
                    raise subprocess.TimeoutExpired("x", timeout)

            def child(name, argv, env, log_dir, log):
                Path(log).write_text("")
                proc = types.SimpleNamespace(pid=1, poll=lambda: code, wait=wait)
                return types.SimpleNamespace(proc=proc, log=log)

            return types.SimpleNamespace(Child=child)

        for code, reason in ((None, "deadline"), (1, "capture_incomplete")):
            with self.subTest(code=code):
                processes = scenarios_b.Processes(rig(code), self.dir)
                self.assertEqual(
                    self.reason(processes.run, "gen", ["x"], {},
                                scenarios_b.Deadline(5)), reason)

    def test_f1_the_sink_must_be_quiet_and_its_rows_counted(self):
        reads = iter([1, 2, 3, 4])
        with mock.patch.object(scenarios_b, "QUIET_S", 0):
            self.assertEqual(
                scenarios_b.quiet(lambda c: c, False, None), ("arrivals", "counts"))
            self.assertEqual(
                self.reason(scenarios_b.quiet, lambda c: next(reads), False, None),
                "not_quiescent")
        with mock.patch("time.sleep") as sleep:
            self.assertEqual(
                self.reason(scenarios_b.quiet, lambda c: c, True,
                            scenarios_b.Deadline(5)), "deadline")
            sleep.assert_not_called()
            scenarios_b.quiet(lambda c: c, True, scenarios_b.Deadline(60))
            sleep.assert_any_call(21.0)
        scenarios_b.require_counted([1], {"committed": 1})
        self.assertEqual(
            self.reason(scenarios_b.require_counted, [1], {"committed": 2}),
            "not_quiescent")

    def test_a_verdict_that_is_not_json_is_invalid(self):
        path = self.dir / "verdict.json"
        path.write_text('{"run": "r"')
        self.assertEqual(self.reason(scenarios_b.load_verdict, path),
                         "evidence_unreadable")

    def test_f1_a_trial_directory_over_its_cap_is_invalid(self):
        def drive(context, plan, trial_dir, processes, deadline, out):
            (trial_dir / "big").write_bytes(b"x" * 100)
            return built.clean()[1]

        context = {"rig": RIG, "seed": 1, "out": self.dir}
        plan = built.clean()[0]
        with mock.patch.object(scenarios_b, "drive", drive), \
                mock.patch.dict(evidence.LIMITS, trial_bytes=10):
            got = scenarios_b.run_trial(context, "s", plan)
        self.assertEqual((got["status"], got["contract"]["invalid"], got["ok"]),
                         ("invalid", ["resource_cap"], False))


    def test_f3_a_trial_that_leaked_a_token_cannot_pass(self):
        def drive(context, plan, trial_dir, processes, deadline, out):
            out["secrets"].append("sekret")
            (trial_dir / "observe.log").write_text("token=sekret")
            return built.clean()[1]

        context = {"rig": RIG, "seed": 1, "out": self.dir}
        with mock.patch.object(scenarios_b, "drive", drive):
            got = scenarios_b.run_trial(context, "s", built.clean()[0])
        self.assertEqual((got["status"], got["contract"]["invalid"], got["ok"]),
                         ("invalid", ["secret_leak"], False))
        self.assertEqual({c["status"] for c in got["claims"]}, {"invalid"})
        self.assertNotIn("sekret", json.dumps(got))


class EntryPoint(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.dir = Path(temp.name)
        self.out = self.dir / "out"
        self.base = ["--observe", sys.executable, "--bin", sys.executable,
                     "--out", str(self.out)]

    def test_a1_without_a_scenario_run_gets_the_same_arguments(self):
        self.out.mkdir()
        code = (
            "import sys; sys.path.insert(0, sys.argv.pop(1)); import run_b\n"
            "def run(a):\n"
            "    print(a.records, a.batch, a.seed,\n"
            "          [m for m in ('scenarios_b', 'evidence', 'oracle')\n"
            "           if m in sys.modules])\n"
            "    return 0\n"
            "run_b.run = run; raise SystemExit(run_b.main())\n")
        for extra, want in (([], "100 20 42 []"),
                            (["--records", "7", "--batch", "3"], "7 3 42 []")):
            got = subprocess.run(
                [sys.executable, "-c", code, str(P1)] + self.base + extra,
                capture_output=True, text=True)
            self.assertEqual((got.returncode, got.stdout.strip()), (0, want),
                             got.stderr)

    def test_a3_bad_arguments_exit_2_and_create_nothing(self):
        driver = ["--driver", sys.executable]
        scenario = ["--scenario", "runner-baseline"]
        for name, args in (
            ("unknown scenario", driver + ["--scenario", "nope"]),
            ("no driver", scenario),
            ("missing binary", scenario + ["--driver", str(self.dir / "none")]),
            ("records", driver + scenario + ["--records", "100"]),
            ("batch", driver + scenario + ["--batch", "20"]),
            ("driver alone", driver),
        ):
            with self.subTest(name):
                got = subprocess.run(
                    [sys.executable, str(P1 / "run_b.py")] + self.base + args,
                    capture_output=True, text=True)
                self.assertEqual(got.returncode, 2, got.stderr)
                self.assertFalse(self.out.exists())


if __name__ == "__main__":
    unittest.main()
