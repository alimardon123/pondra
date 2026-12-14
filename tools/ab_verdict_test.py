"""harness.verdict and ab_compare's floors, on made-up timings: `python3 -I tools/ab_verdict_test.py`."""
import math
import os
import random
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "bench"))
import harness  # noqa: E402
import ab_compare  # noqa: E402


def pairs(ratio, n, jitter, seed):
    """n pairs (a, b) with b = ratio * a, b jittered by up to +-jitter (a is 1.0)."""
    rng = random.Random(seed)
    return [(1.0, ratio * (1 + rng.uniform(-jitter, jitter))) for _ in range(n)]


def entry(lo, hi):
    """One query's verdict as ab_compare writes it to --out."""
    return {"word": "level", "point": 1.0, "lo": lo, "hi": hi, "floor": None}


class Verdict(unittest.TestCase):
    def test_identical_pairs_are_level(self):
        rng = random.Random(3)
        strata = [[(x, x) for x in (rng.uniform(0.5, 2) for _ in range(8))] for _ in range(2)]
        word, point, lo, hi = harness.verdict(strata, 0.03)
        self.assertEqual(word, "level")
        self.assertEqual(point, 1.0)
        self.assertEqual(lo, 1.0)
        self.assertEqual(hi, 1.0)

    def test_slower(self):
        strata = [pairs(1.10, 16, 0.01, 1), pairs(1.10, 16, 0.01, 2)]
        word, point, lo, hi = harness.verdict(strata, 0.03)
        self.assertEqual(word, "slower")
        self.assertGreater(lo, 1.03)

    def test_faster(self):
        strata = [pairs(1 / 1.10, 16, 0.01, 1), pairs(1 / 1.10, 16, 0.01, 2)]
        word, point, lo, hi = harness.verdict(strata, 0.03)
        self.assertEqual(word, "faster")
        self.assertLess(hi, 1 / 1.03)

    def test_level_within_floor(self):
        strata = [pairs(1.02, 16, 0.01, 1), pairs(1.02, 16, 0.01, 2)]
        self.assertEqual(harness.verdict(strata, 0.03)[0], "level")

    def test_wide_noise_is_inconclusive(self):
        strata = [pairs(1.0, 8, 0.40, 1), pairs(1.0, 8, 0.40, 2)]
        self.assertEqual(harness.verdict(strata, 0.03)[0], "inconclusive")

    def test_strata_weigh_the_same(self):
        strata = [[(1.0, 1.2)] * 4, [(1.0, 1.0)] * 40]
        point = harness.verdict(strata, 0.03)[1]
        self.assertLess(abs(point - math.exp((math.log(1.2) + math.log(1.0)) / 2)), 1e-6)
        self.assertGreater(point, 1.05)

    def test_deterministic(self):
        strata = [pairs(1.10, 16, 0.01, 1), pairs(1.10, 16, 0.01, 2)]
        self.assertEqual(harness.verdict(strata, 0.03), harness.verdict(strata, 0.03))

    def test_skips(self):
        # A zero is skipped, not an error: the three usable pairs at 1.2 are the whole answer.
        point = harness.verdict([[(1.0, 0.0), (0.0, 1.0), (1.0, 1.2), (1.0, 1.2), (1.0, 1.2)]], 0.03)[1]
        self.assertLess(abs(point - 1.2), 1e-9)
        # One usable pair is a stratum with fewer than two: dropped, and nothing is left.
        self.assertEqual(harness.verdict([[(1.0, 1.1), (1.0, 0.0)]], 0.03), ("inconclusive", None, None, None))


class Floors(unittest.TestCase):
    def test_interval_above_one(self):
        doc = {"verdicts": {"1": entry(0.95, 1.08)}}
        self.assertAlmostEqual(ab_compare.floors([doc], [1], 0.03)[1], 0.08)

    def test_interval_below_one(self):
        doc = {"verdicts": {"1": entry(0.90, 1.02)}}
        self.assertAlmostEqual(ab_compare.floors([doc], [1], 0.03)[1], 1 / 0.9 - 1)

    def test_missing_query_takes_the_files_largest(self):
        doc = {"verdicts": {"1": entry(0.95, 1.08), "2": entry(0.90, 1.02)}}
        self.assertAlmostEqual(ab_compare.floors([doc], [1, 3], 0.03)[3], 1 / 0.9 - 1)

    def test_null_interval_takes_the_files_largest(self):
        doc = {"verdicts": {"1": entry(0.95, 1.08), "2": {"word": "inconclusive", "point": None, "lo": None, "hi": None, "floor": None}}}
        self.assertAlmostEqual(ab_compare.floors([doc], [2], 0.03)[2], 0.08)

    def test_two_files_take_the_larger(self):
        one = {"verdicts": {"1": entry(0.95, 1.08)}}
        two = {"verdicts": {"1": entry(0.90, 1.02)}}
        self.assertAlmostEqual(ab_compare.floors([one, two], [1], 0.03)[1], 1 / 0.9 - 1)

    def test_min_effect_lifts_a_small_floor(self):
        doc = {"verdicts": {"1": entry(0.95, 1.08)}}
        self.assertAlmostEqual(ab_compare.floors([doc], [1], 0.1)[1], 0.1)

    def test_total_has_its_own_floor(self):
        doc = {"verdicts": {"1": entry(0.95, 1.08), "total": entry(0.99, 1.01)}}
        self.assertAlmostEqual(ab_compare.floors([doc], [1], 0.0)["total"], 1 / 0.99 - 1)

    def test_no_files_gives_min_effect(self):
        self.assertEqual(ab_compare.floors([], [1, 2], 0.03), {1: 0.03, 2: 0.03, "total": 0.03})


if __name__ == "__main__":
    unittest.main()
