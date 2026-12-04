"""Benchmark regression test: the delta path must stay correct and the
comparison must actually discriminate at scale (otherwise the numbers in the
README would be noise).
"""
import unittest

import _path  # noqa: F401

from minidb.bench import run_benchmark


class TestBenchmark(unittest.TestCase):
    def test_small_run_is_consistent(self):
        r = run_benchmark(rows=100, commits=40, changes_per_commit=2, repeats=1)
        self.assertTrue(r["agree"])
        self.assertGreater(r["log_entries"], 0)
        self.assertGreater(r["final_rows"], 0)

    def test_delta_beats_rescan_as_table_grows(self):
        r = run_benchmark(rows=4000, commits=60, changes_per_commit=1,
                          repeats=1, include_memory=False)
        # At this size the O(rows) rescan per commit must dominate.
        self.assertTrue(r["agree"])
        self.assertGreater(r["end_to_end_speedup"], 1.0)

    def test_log_memory_is_reported(self):
        r = run_benchmark(rows=200, commits=40, changes_per_commit=1, repeats=1)
        self.assertGreater(r["log_bytes_approx"], 0)
        self.assertGreater(r["log_entry_bytes_approx"], 0)
        self.assertTrue(r["agree"])


if __name__ == "__main__":
    unittest.main()
