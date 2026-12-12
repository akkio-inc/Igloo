import contextlib
import io
import json
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

import report

PRICING = pathlib.Path(report.__file__).parent / "pricing.toml"


def burst(q01_error=None):
    """One run.py result of two queries, where q01 may have failed."""
    return {"platform": "snowflake", "size": "XS", "scale": 10.0, "suite": "tpch", "generation": 2,
            "connect_seconds": 1.0, "queries": [
                {"query": "q01", "cold": 2.0, "warm": [1.0], "error": q01_error},
                {"query": "q02", "cold": 1.0, "warm": [0.5], "error": None}]}


class MergeTest(unittest.TestCase):
    def test_counts_disagree_only_within_the_same_suite_and_scale(self):
        a, b, c, other = burst(), burst(), burst(), burst()
        a["queries"][0].update(rows=45, warm_rows=[46])
        b.update(platform="igloo")
        b["queries"][0]["rows"] = 45
        c.update(platform="databricks")  # old file without counts
        other.update(scale=100)
        other["queries"][0]["rows"] = 47
        for result in report.merge([a, b, c, other]):
            summary = report.summarize(result)
            if result["scale"] == 100:
                self.assertEqual(summary["excluded"], {})
                self.assertEqual(summary["cold"], 3)
            else:
                self.assertEqual(summary["excluded"], {"q01": {"snowflake": [45, 46], "igloo": [45]}})
                self.assertEqual((summary["cold"], summary["warm"]), (1, 0.5))
                self.assertNotIn("q01", summary["per_query"])

    def test_saved_results_expose_the_scale_10_disagreement(self):
        paths = sorted((PRICING.parent / "results").glob("*.json"))
        out = io.StringIO()
        with mock.patch.object(sys, "argv", ["report.py", *map(str, paths)]), contextlib.redirect_stdout(out):
            report.main()
        text = out.getvalue()
        self.assertIn("q13 at scale 10 returned databricks 45 rows, igloo 45 rows, snowflake 46 rows", text)
        # Scale 100 is unaffected, including the published per-query times.
        heading = "## Warm run time per query at scale 100"
        old = (PRICING.parent / "results/report.md").read_text()
        self.assertEqual(text.split(heading)[1], old.split(heading)[1])
        self.assertEqual(text.count("| q13 |"), 1)

    def test_failed_attempts_are_counted(self):
        [merged] = report.merge([burst(), burst("OperationalError: connection lost"), burst()])
        s = report.summarize(merged)
        self.assertEqual((s["failed"], s["incomplete"]), ([], {"q01": (1, 3)}))
        self.assertEqual(s["cold"], 3.0)
        [merged] = report.merge([burst("OperationalError: connection lost")])
        s = report.summarize(merged)
        self.assertEqual((s["failed"], s["incomplete"]), (["q01"], {}))

    def test_row_disagreement_keeps_partial_failures_visible(self):
        first, failed, other = burst(), burst("timeout"), burst()
        first["queries"][0]["rows"] = 46
        other["platform"] = "igloo"
        other["queries"][0]["rows"] = 45
        merged = report.merge([first, failed, other])
        s = report.summarize(next(r for r in merged if r["platform"] == "snowflake"))
        self.assertEqual(s["incomplete"], {"q01": (1, 2)})
        self.assertIn("q01", s["excluded"])
        self.assertEqual((s["cold"], s["warm"], s["per_query"]), (1, 0.5, {"q02": 0.5}))

    def test_incomplete_runs_are_shown(self):
        with tempfile.TemporaryDirectory() as d:
            paths = []
            for i, r in enumerate([burst(), burst("OperationalError: connection lost"), burst()]):
                paths.append(pathlib.Path(d, f"{i}.json"))
                paths[-1].write_text(json.dumps(r))
            out = io.StringIO()
            with mock.patch.object(sys, "argv", ["report.py", *map(str, paths)]), contextlib.redirect_stdout(out):
                report.main()
        row = next(line for line in out.getvalue().splitlines() if line.startswith("| snowflake | XS (Gen2)"))
        self.assertTrue(row.endswith("| q01 (failed 1 of 3) |"), row)


class BurstTest(unittest.TestCase):
    def test_minimum_covers_the_idle_tail(self):
        # Billed from resume until the warehouse stops, at least the minimum.
        prices = report.load_pricing(PRICING, [])
        self.assertAlmostEqual(report.burst_seconds(prices, "snowflake", 29.6), 89.6)
        self.assertAlmostEqual(report.burst_seconds(prices, "snowflake", 120), 180)
        self.assertAlmostEqual(report.burst_seconds(prices, "databricks", 10), 310)
        self.assertAlmostEqual(report.burst_seconds(prices, "igloo", 10, resume=17), 87)
        prices = report.load_pricing(PRICING, ["snowflake.auto_suspend_seconds=30", "databricks.minimum_seconds=600"])
        self.assertAlmostEqual(report.burst_seconds(prices, "snowflake", 10), 60)
        self.assertAlmostEqual(report.burst_seconds(prices, "snowflake", 45), 75)
        self.assertAlmostEqual(report.burst_seconds(prices, "databricks", 10), 600)


class PricingAndScaleToZeroTest(unittest.TestCase):
    def test_only_legacy_results_default_to_gen1(self):
        pricing = report.load_pricing(PRICING, [])
        legacy = burst()
        del legacy["generation"]
        unknown = dict(legacy, generation=None)
        self.assertEqual(report.credits_per_hour(pricing, legacy), 1)
        self.assertEqual(report.credits_per_hour(pricing, burst()), 1.35)
        self.assertEqual(len(report.merge([legacy, unknown])), 2)
        self.assertIsNone(report.generation(unknown))
        with self.assertRaisesRegex(ValueError, "generation is unknown"):
            report.hourly_rate(pricing, unknown)

    def test_pricing_supports_5xl_6xl_and_nested_dotted_overrides(self):
        p = report.load_pricing(PRICING, [])
        self.assertEqual(p["snowflake"]["credits_per_hour"]["5XL"], 256)
        self.assertEqual(p["snowflake"]["credits_per_hour"]["6XL"], 512)

        p2 = report.load_pricing(PRICING, [
            "snowflake.credits_per_hour.XS=1.5",
            "igloo.instance_per_hour.c7g.4xlarge=0.5",
            "igloo.instance_per_hour.c8g.4xlarge=0.6",
            "igloo.disks.bench-100gb.gb=200",
            "custom.label=negotiated",
        ])
        self.assertEqual(p2["snowflake"]["credits_per_hour"]["XS"], 1.5)
        self.assertEqual(p2["igloo"]["instance_per_hour"]["c7g.4xlarge"], 0.5)
        self.assertEqual(p2["igloo"]["instance_per_hour"]["c8g.4xlarge"], 0.6)
        self.assertEqual(p2["igloo"]["disks"]["bench-100gb"]["gb"], 200.0)
        self.assertEqual(p2["custom"]["label"], "negotiated")

        for bad in ("no-equals", "no-dot=1", ".a=1", "a.=1", "a..b=1", "snowflake.price_per_credit.sub=1"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                report.load_pricing(PRICING, [bad])

    def test_scale_to_zero_keeps_total_rate_for_hourly_and_warm_cost_and_compute_only_for_burst(self):
        igloo_s2z = {
            "platform": "igloo", "size": "c7g.4xlarge", "scale": 10.0, "suite": "tpch",
            "scale_to_zero": True, "storage": "S3", "result_cache": "off", "connect_seconds": 15.0,
            "queries": [{"query": "q01", "cold": 10.0, "warm": [36.0], "error": None}],
        }
        pricing = report.load_pricing(PRICING, [])
        total_rate = report.hourly_rate(pricing, igloo_s2z)
        disk_hr = report.disk_per_hour(pricing, igloo_s2z)
        compute_rate = total_rate - disk_hr
        expected_warm = 36.0 * total_rate / 3600
        expected_burst = report.burst_seconds(pricing, "igloo", 10.0, 15.0) * compute_rate / 3600
        with tempfile.TemporaryDirectory() as d:
            p = pathlib.Path(d, "s2z.json")
            p.write_text(json.dumps(igloo_s2z))
            out = io.StringIO()
            with mock.patch.object(sys, "argv", ["report.py", str(p)]), contextlib.redirect_stdout(out):
                report.main()
        row = next(line for line in out.getvalue().splitlines() if line.startswith("| igloo, scale to zero |"))
        cells = [c.strip() for c in row.strip("|").split("|")]
        self.assertEqual(cells[3], report.money(total_rate), "$/hour must include disk to match footnote")
        self.assertEqual(cells[7], report.money(expected_warm), "$ per warm run must include disk")
        self.assertEqual(cells[8], report.money(expected_burst), "$ per burst must use compute-only rate")

    def test_merge_groups_by_resolved_disk_and_result_cache(self):
        pricing = report.load_pricing(PRICING, [])
        base = {"platform": "igloo", "size": "c7g.4xlarge", "scale": 10.0, "suite": "tpch",
                "connect_seconds": 1.0, "queries": [{"query": "q01", "cold": 2.0, "warm": [1.0], "error": None}]}
        # Omitted disk resolves to default "bench-100gb" and merges with explicit "bench-100gb".
        r_implicit = {**base, "result_cache": "off"}
        r_explicit = {**base, "disk": "bench-100gb", "result_cache": "off"}
        r_cached = {**base, "disk": "bench-100gb", "result_cache": "on"}
        merged = report.merge([r_implicit, r_explicit, r_cached], pricing)
        self.assertEqual(len(merged), 2)
        self.assertEqual(sorted(m["bursts"] for m in merged), [1, 2])

    def test_runs_zero_and_zero_division_guards(self):
        # --runs 0 (empty warm lists), all-failed Gen2 (queries_ok == 0), and price_per_credit=0.
        g1 = {"platform": "snowflake", "size": "XS", "scale": 10.0, "suite": "tpch", "generation": 1,
              "connect_seconds": 1.0, "queries": [
                  {"query": "q01", "cold": 2.0, "warm": [], "error": None},
                  {"query": "q02", "cold": None, "warm": [], "error": "boom"},
              ]}
        g2 = {"platform": "snowflake", "size": "XS", "scale": 10.0, "suite": "tpch", "generation": 2,
              "connect_seconds": 1.0, "queries": [
                  {"query": "q01", "cold": None, "warm": [], "error": "boom"},
                  {"query": "q02", "cold": None, "warm": [], "error": "boom"},
              ]}
        with tempfile.TemporaryDirectory() as d:
            p1, p2 = pathlib.Path(d, "g1.json"), pathlib.Path(d, "g2.json")
            p1.write_text(json.dumps(g1))
            p2.write_text(json.dumps(g2))
            out = io.StringIO()
            with mock.patch.object(sys, "argv", ["report.py", "--set", "snowflake.price_per_credit=0", str(p1), str(p2)]), \
                    contextlib.redirect_stdout(out):
                report.main()
        text = out.getvalue()
        # Succeeded query with --runs 0 shows "-", NOT "failed"; failed query shows "failed".
        q01_line = next(line for line in text.splitlines() if line.startswith("| q01 |"))
        q02_line = next(line for line in text.splitlines() if line.startswith("| q02 |"))
        self.assertIn("| - |", q01_line)
        self.assertIn("failed", q01_line)
        self.assertEqual(q02_line.count("failed"), 2)
        # Gen1 vs Gen2 comparison renders without ZeroDivisionError.
        self.assertIn("## Snowflake Gen1 and Gen2", text)


if __name__ == "__main__":
    unittest.main()
