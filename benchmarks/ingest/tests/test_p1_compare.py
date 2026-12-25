"""P1 TEST-059 comparison runner: the rules that decide what a trial shows.
No process is started."""

from pathlib import Path
import sys
import tempfile
import unittest

P1 = str(Path(__file__).resolve().parents[1] / "p1")
if P1 not in sys.path:
    sys.path.insert(0, P1)

import compare  # noqa: E402


def verdict(records=4, **changes):
    clean = {name: [] for name in compare.rig.HARD_FINDINGS}
    return dict(clean, unique_delivered_count=records, intent_record_count=records, **changes)


class JudgeTest(unittest.TestCase):
    def test_a_complete_trial_passes(self):
        self.assertEqual(compare.judge(verdict(), 4), {})

    def test_planted_loss_is_caught(self):
        lost = verdict(acked_missing=["a/logs/2"])
        lost["unique_delivered_count"] = 3
        self.assertEqual(compare.judge(lost, 4),
                         {"acked_missing": 1, "unique_delivered_count": 3})

    def test_records_that_were_never_sent_do_not_pass(self):
        self.assertEqual(compare.judge(verdict(records=0), 4),
                         {"unique_delivered_count": 0, "intent_record_count": 0})

    def test_corruption_and_cross_tenant_records_fail(self):
        for name in ("corrupt", "stranded", "foreign_run", "redaction_breach",
                     "a3_transform_mismatch", "unknown_present"):
            self.assertEqual(compare.judge(verdict(**{name: ["a/logs/1"]}), 4), {name: 1})

    def test_duplicates_are_reported_not_failed(self):
        self.assertEqual(compare.judge(verdict(duplicate_deliveries=["a/logs/1"]), 4), {})


class ScheduleTest(unittest.TestCase):
    @staticmethod
    def stream(*lags_ms):
        return [(i * 10**9, i * 10**9 + int(lag * 1e6)) for i, lag in enumerate(lags_ms)]

    def test_small_lag_keeps_the_schedule(self):
        self.assertTrue(compare.schedule_check([self.stream(*[1] * 100)])["kept"])

    def test_one_slow_stream_is_invalid(self):
        streams = [self.stream(*[1] * 100), self.stream(*[1] * 90 + [60] * 10)]
        result = compare.schedule_check(streams)
        self.assertFalse(result["kept"])
        self.assertEqual(result["lag_p95_ms"], 60)

    def test_one_long_stall_is_invalid(self):
        self.assertFalse(compare.schedule_check([self.stream(*[1] * 99 + [1500])])["kept"])

    def test_no_sends_is_not_a_kept_schedule(self):
        self.assertFalse(compare.schedule_check([[]])["kept"])


class PlanTest(unittest.TestCase):
    def test_percentile_is_nearest_rank(self):
        values = list(range(1, 101))
        self.assertEqual(compare.percentile(values, 50), 50)
        self.assertEqual(compare.percentile(values, 95), 95)
        self.assertEqual(compare.percentile([7], 95), 7)
        self.assertIsNone(compare.percentile([], 50))

    def test_loads_come_from_the_slower_arm(self):
        rates = {"a3": [900, 1000, 5000], "observer": [2000, 2000, 2000]}
        self.assertEqual(compare.choose_loads(rates), [200, 600])

    def test_pairs_alternate_which_arm_goes_first(self):
        self.assertEqual([o[0] for o in compare.alternating(5)],
                         ["a3", "observer", "a3", "observer", "a3"])

    def test_batches_cover_the_duration(self):
        # 400 records/s over four streams for 30 s, in batches of 20.
        self.assertEqual(compare.batches_for(400, 30), 150)
        self.assertEqual(compare.batches_for(1, 1), 1)


class SecretScanTest(unittest.TestCase):
    def test_nested_and_other_secrets_are_counted_apart(self):
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "queue").write_bytes(
                b"x" + compare.NESTED_CANARY + b"y p1-secret-0123 z")
            self.assertEqual(compare.secret_hits(directory), {"nested": 1, "other": 1})
            (Path(directory) / "queue").write_bytes(b"[REDACTED]")
            self.assertEqual(compare.secret_hits(directory), {"nested": 0, "other": 0})


if __name__ == "__main__":
    unittest.main()
