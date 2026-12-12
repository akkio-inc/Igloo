import unittest
from unittest import mock

import distributed


class DistributedTest(unittest.TestCase):
    def measure(self, workers):
        runs = [(0, "warm"), (0, "warm"), (10, "local1"), (1, "fast"), (12, "local2"), (8, "slow")]
        with mock.patch.object(distributed, "run", side_effect=runs), \
                mock.patch.object(distributed, "workers_of", side_effect=workers):
            return distributed.measure(None, "q", "SELECT 1", 2, 1, 2)

    def test_fast_fallback_is_not_distributed(self):
        r = self.measure([0, 4])
        self.assertEqual((r["distributed_seconds"], r["distributed_median"], r["workers"]), (8, 8, 4))
        self.assertEqual(r["speedup"], 1.25)
        self.assertEqual(r["distributed_cost"], 9 * 8 / 3600)
        self.assertEqual(r["attempts"][1]["outcome"], "local fallback")
        self.assertEqual(r["attempts"][3]["tag"], "slow")

    def test_fastest_run_keeps_its_worker_count(self):
        r = self.measure([2, 8])
        self.assertEqual((r["distributed_seconds"], r["workers"]), (1, 2))
        self.assertEqual(r["distributed_cost"], 5 / 3600)

    def test_fallback_and_missing_history_do_not_imply_speedup(self):
        for workers, status in [([0, 0], "local fallback"), ([-1, -1], "history unavailable")]:
            r = self.measure(workers)
            self.assertEqual(r["outcome"], status)
            for field in ("speedup", "distributed_seconds", "distributed_cost", "distributed_median"):
                self.assertIsNone(r[field])
