#!/usr/bin/env python3
"""Regressions for zero-median and no-positive-progress stall analysis."""
import unittest
from run import simultaneous_stalls


def samples(rates):
    return [{"elapsed_s": 5 + (i + 1) * 0.1, "interval_s": 0.1,
             "inserters_running": len(row), "insert_ops_s": sum(row),
             **{f"i{j}_ops_s": value for j, value in enumerate(row)}}
            for i, row in enumerate(rates)]


class StallAnalysis(unittest.TestCase):
    def test_majority_zero_does_not_erase_stalls(self):
        result = simultaneous_stalls(samples([(0, 0), (0, 0), (0, 0),
                                             (100, 200), (0, 0), (100, 200)]), 2)
        self.assertEqual(result["thread_positive_median_ops_s"], {"i0_ops_s": 100, "i1_ops_s": 200})
        self.assertEqual(result["0.5"]["samples"], 4)
        self.assertAlmostEqual(result["0.5"]["seconds"], 0.4)
        self.assertAlmostEqual(result["all_zero"]["longest_seconds"], 0.3)

    def test_no_positive_samples_are_explicit(self):
        result = simultaneous_stalls(samples([(0, 0)] * 6), 2)
        self.assertEqual(len(result["threads_without_positive_samples"]), 2)
        self.assertEqual(result["0.1"]["samples"], 6)
        self.assertAlmostEqual(result["all_zero"]["seconds"], 0.6)

    def test_one_paused_worker_does_not_make_all_workers_stall(self):
        result = simultaneous_stalls(samples([(0, 100)] * 6), 2)
        self.assertEqual(result["threads_without_positive_samples"], ["i0_ops_s"])
        self.assertEqual(result["0.5"]["samples"], 0)
        self.assertEqual(result["all_zero"]["samples"], 0)

    def test_warmup_and_finished_workers_excluded(self):
        data = samples([(100, 100), (0, 0), (0, 0)])
        data[1]["elapsed_s"] = 4
        data[2]["inserters_running"] = 1
        result = simultaneous_stalls(data, 2)
        self.assertAlmostEqual(result["usable_seconds"], 0.1)
        self.assertEqual(result["all_zero"]["samples"], 0)


if __name__ == "__main__":
    unittest.main()
