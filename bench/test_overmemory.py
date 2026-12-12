import contextlib
import datetime
import decimal
import io
import json
import pathlib
import tempfile
import types
import unittest
from unittest import mock

import overmemory


class FingerprintTest(unittest.TestCase):
    def test_generated_reference_records_fingerprint_version(self):
        with tempfile.TemporaryDirectory() as d:
            path = pathlib.Path(d, "ref.json")
            args = types.SimpleNamespace(suite="tpcds", scale=1, data=d, out=path)
            duckdb = mock.Mock(__version__="test")
            duckdb.connect.return_value.execute.return_value.fetchall.return_value = []
            with mock.patch.dict("sys.modules", duckdb=duckdb):
                overmemory.cmd_reference(args)
            self.assertEqual(overmemory.read_reference(path)["fingerprint_version"], 2)

    def test_old_reference_rejected_before_database_work(self):
        with tempfile.TemporaryDirectory() as d, mock.patch.object(overmemory, "igloo") as connect:
            path = pathlib.Path(d, "ref.json")
            for ref in ({}, {"fingerprint_version": 1}, {"fingerprint_version": 3}):
                path.write_text(json.dumps(ref))
                for command in (overmemory.cmd_load, overmemory.cmd_run):
                    with self.assertRaisesRegex(SystemExit, "Regenerate.*overmemory.py reference"):
                        command(types.SimpleNamespace(reference=path))
            connect.assert_not_called()

    def test_order_and_number_types_do_not_matter(self):
        a = [(1, decimal.Decimal("2.50"), "x", datetime.date(1998, 9, 2)), (2, None, "y", None)]
        b = [(2, None, "y", None), (1.0, 2.5, "x", datetime.date(1998, 9, 2))]
        self.assertEqual(overmemory.fingerprint(a), overmemory.fingerprint(b))

    def test_a_sum_in_another_order_matches_to_six_digits(self):
        self.assertEqual(overmemory.fingerprint([(0.1 + 0.2,)]), overmemory.fingerprint([(0.3,)]))
        self.assertNotEqual(overmemory.fingerprint([(1.0001,)]), overmemory.fingerprint([(1.0002,)]))

    def test_large_counts_and_exact_cents(self):
        for x, y in [(1000000, 1000001), (2**63, 2**63 + 1),
                     (decimal.Decimal("12345678901234567890123456789.12"),
                      decimal.Decimal("12345678901234567890123456789.13"))]:
            self.assertNotEqual(overmemory.fingerprint([(x,)]), overmemory.fingerprint([(y,)]))
        self.assertEqual(overmemory.fingerprint([(1000001,)]),
                         overmemory.fingerprint([(decimal.Decimal("1000001.00"),)]))

    def test_rows_differ(self):
        self.assertNotEqual(overmemory.fingerprint([(1,), (1,)]), overmemory.fingerprint([(1,)]))

    def test_negative_zero_normalizes_to_positive_zero(self):
        self.assertEqual(json.dumps([overmemory.norm(-0.0)]), "[0.0]")
        self.assertEqual(json.dumps([overmemory.norm(decimal.Decimal("-0.00"))]), "[0.0]")
        self.assertEqual(overmemory.fingerprint([(-0.0,)]), overmemory.fingerprint([(0.0,)]))

    def test_exchange_bytes_clamped_non_negative_on_counter_reset(self):
        class Cursor:
            description = [("x",)]

            def fetchall(self):
                return [(1,)]

        class Conn:
            def execute(self, sql, params=None):
                return Cursor()

            def cancel_safe(self):
                pass

        a = types.SimpleNamespace(label="lbl", timeout=10, hosts=["w1"],
                                  coordinator_metrics="http://127.0.0.1:1/m", worker_spill_cmd="")
        sent_vals = iter([5000.0, 100.0])  # worker counter reset mid-query
        with mock.patch.object(overmemory, "igloo", side_effect=OSError("no admin")), \
                mock.patch.object(overmemory.Sampler, "sent", lambda self: next(sent_vals)), \
                mock.patch.object(overmemory, "history", return_value={}):
            rec, _ = overmemory.measure(a, Conn(), Conn(), "q1", "SELECT 1")
        self.assertEqual(rec["exchange_bytes"], 0)


class TimedTest(unittest.TestCase):
    def test_a_write_returns_no_rows_and_no_error(self):
        class Cursor:
            description = None

            def fetchall(self):
                raise AssertionError("the last operation didn't produce records")

        class Conn:
            def execute(self, sql):
                return Cursor()

            def cancel_safe(self):
                pass

        rows, _, err = overmemory.timed(Conn(), "CREATE TABLE t AS SELECT 1", 60)
        self.assertEqual((rows, err), ([], None))


class ReportTest(unittest.TestCase):
    def test_lists_mismatches_first(self):
        base = {"suite": "tpcds", "scale": 100, "mode": "on", "label": "on16", "memory_limit": "8.0 GiB", "seconds": 1.0,
                "coordinator_peak_bytes": 2**30, "coordinator_spill_bytes": 0, "worker_peak_bytes": 2**31,
                "worker_spill_bytes": None, "exchange_bytes": 2**30, "workers": 16, "outcome": "ok", "error": None}
        recs = [dict(base, query="q01", match=True), dict(base, query="q44", match=False, only_igloo=["[1]"], only_reference=["[2]"])]
        with tempfile.TemporaryDirectory() as d:
            p = pathlib.Path(d) / "r.jsonl"
            p.write_text("".join(json.dumps(r) + "\n" for r in recs))
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                overmemory.main(["report", str(p)])
        text = out.getvalue()
        self.assertIn("| tpcds | 100 | on | on16 | 8.0 GiB | 2 | 1 | 1 | 0 |", text)
        self.assertLess(text.index("q44"), text.index("| q01 |"))
        self.assertIn("1 / 1 rows differ", text)
        self.assertIn("16 workers", text)


if __name__ == "__main__":
    unittest.main()
