import datetime as dt
import json
import pathlib
import tempfile
import unittest
from unittest import mock

from migrate import cli, cost, inventory, replay, report, workload
from migrate.igloo import Attempt, IglooTable
from migrate.sources import Meter, Rerun, Spend, TableInfo

PRICING = {"snowflake": {"price_per_credit": 3.0, "credits_per_hour": {"XS": 1, "S": 2}},
           "igloo": {"instance_per_hour": {"c7g.4xlarge": 0.578}}}


def build(show_literals=False):
    groups = [
        workload.Group(key="a", text="SELECT region, SUM(amount) FROM orders WHERE email = 'ann@example.com' "
                                     "GROUP BY region", query_id="1", source_type="SELECT", database="SHOP",
                       schema="SALES", executions=100, succeeded=100, failed=0, elapsed_ms_total=200000.0,
                       execution_ms_total=150000.0, elapsed_ms_median=2000.0, rows_last=4, users=["ANA", "BOB"],
                       warehouse_sizes=["XS"], warehouses=["WH"]),
        workload.Group(key="b", text="SELECT IFF(x > 7, 'big', 'small') FROM orders", query_id="2",
                       source_type="SELECT", database="SHOP", schema="SALES", executions=10, succeeded=10, failed=0,
                       elapsed_ms_total=5000.0, execution_ms_total=4000.0, elapsed_ms_median=500.0, rows_last=3,
                       warehouse_sizes=["XS"]),
        workload.Group(key="c", text="SELECT ZEROIFNULL(x) FROM orders WHERE note = 'secret'", query_id="3",
                       source_type="SELECT", database="SHOP", schema="SALES", executions=3, succeeded=3, failed=0,
                       elapsed_ms_total=900.0, execution_ms_total=600.0, elapsed_ms_median=300.0, rows_last=3),
        workload.Group(key="d", text="SELECT * FROM customers WHERE id = 42", query_id="4", source_type="SELECT",
                       database="SHOP", schema="SALES", executions=50, succeeded=50, failed=0,
                       elapsed_ms_total=100000.0, execution_ms_total=90000.0, elapsed_ms_median=2000.0, rows_last=1),
        workload.Group(key="e", text="ALTER SESSION SET QUERY_TAG = 'x'", query_id="5", source_type="ALTER_SESSION",
                       database=None, schema=None, executions=20, succeeded=20, failed=0),
        workload.Group(key="f", text="SELECT * FROM TABLE(RESULT_SCAN(-1))", query_id="6", source_type="SELECT",
                       database=None, schema=None, executions=7, succeeded=7, failed=0),
    ]
    shapes = workload.build_shapes(groups, "snowflake")
    tables = [IglooTable("lake", "sales", "orders", "mirrored", rows=10, bytes=1000,
                         snapshot="2026-10-19T00:00:00+00:00")]
    mapper = inventory.Mapper(tables, "lake", [])
    st = replay.Settings("snowflake", None, 1000, False, None)
    results, chosen, covs = replay.plan(shapes, mapper, st, 100, "time", 0)
    by_text = {s.text[:20]: s for s in shapes}
    for s in chosen:
        r = results[s.id]
        if "IFF" in s.text:
            r.attempts = [Attempt("as written", s.text, error_class="unknown function",
                                  error="Catalog Error: Scalar Function with name iff does not exist!"),
                          Attempt("sqlglot", "SELECT CASE WHEN x > 7 THEN 'big' ELSE 'small' END FROM orders",
                                  ok=True, seconds=0.05, rows=3, checksum="0" * 16, columns=["x"])]
        elif "ZEROIFNULL" in s.text:
            r.attempts = [Attempt("as written", s.text, error_class="conversion",
                                  error="Conversion Error: Could not convert string 'secret' to INT32"),
                          Attempt("sqlglot", "SELECT CASE WHEN x IS NULL THEN 0 ELSE x END FROM orders WHERE note "
                                             "= 'secret'", error_class="conversion",
                                  error="Conversion Error: Could not convert string 'secret' to INT32")]
        else:
            r.attempts = [Attempt("as written", s.text, ok=True, seconds=0.2, rows=4, checksum="1" * 16,
                                  columns=["region", "sum"])]
        replay._settle(r)
        if r.best:
            r.comparison = {"history": replay.history_check(s, r.best, {})}
    uses = inventory.table_uses(shapes, mapper, {("shop", "sales", "orders"): TableInfo("SHOP.SALES.ORDERS", rows=10,
                                                                                       bytes=2048)})
    meter = Meter(1.0, False, 60, 60, "credits")
    meter.add("extraction", 5)
    c = cost.section(shapes, results, Spend("credits", {"WH": 2.5}, 2.5, source="metering"), PRICING, "snowflake",
                     "credits", 24 * 30, "c7g.4xlarge", 0.578, meter)
    rep = report.build(shapes=shapes, results=results, uses=uses,
                       meta={"source": "snowflake", "history": "SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY",
                             "start": "2026-09-20T00:00:00+00:00", "end": "2026-10-20T00:00:00+00:00",
                             "notes": ["a note"], "totals": {"executions": 190}},
                       igloo_info={"version": "test", "address": "localhost:5433", "native_dialect": None,
                                   "native_dialect_error": "no such setting"},
                       settings={"generated": "2026-10-20T00:00:00+00:00", "max_groups": 20000, "digits": 10},
                       cost=c, dialect="snowflake", show_literals=show_literals)
    return rep, by_text


class ReportTest(unittest.TestCase):
    def test_summary(self):
        rep, _ = build()
        out = {o["outcome"]: o for o in rep["summary"]["outcomes"]}
        self.assertEqual(out["unchanged"]["shapes"], 1)
        self.assertEqual(out["translated"]["executions"], 10)
        self.assertEqual(out["failed"]["executions"], 3)
        self.assertEqual(out["no data"]["executions"], 50)
        self.assertEqual(out["not replayed"]["executions"], 27)
        self.assertEqual(rep["summary"]["not_replayed"], [
            {"reason": "other: ALTER_SESSION", "shapes": 1, "executions": 20},
            {"reason": "reads an earlier statement's result (RESULT_SCAN)", "shapes": 1, "executions": 7},
        ])
        self.assertEqual(rep["summary"]["replayed_executions"], 113)
        self.assertEqual(rep["failures"][0]["class"], "conversion")
        self.assertEqual(sorted(rep["translation"]["rows"], key=lambda r: r["sqlglot"]),
                         [{"native_dialect": None, "sqlglot": False, "shapes": 1},
                          {"native_dialect": None, "sqlglot": True, "shapes": 1}])
        self.assertEqual(rep["comparison"]["history"], {"rows match": 2})
        self.assertEqual(rep["comparison"]["history_match_rate"], 1.0)
        self.assertEqual(rep["tables"][0]["status"], "mirrored")
        self.assertEqual(rep["timing"]["shapes"], 2)
        self.assertEqual(rep["cost"]["source_spend"]["dollars"], 7.5)
        self.assertEqual(rep["cost"]["source_spend"]["label"], "measured")
        self.assertEqual(rep["cost"]["replayed"]["source_units_label"], "estimated")
        self.assertAlmostEqual(rep["cost"]["igloo"]["always_on_dollars"], 0.578 * 720)
        json.dumps(rep, default=str)

    def test_literals_are_redacted_by_default(self):
        rep, _ = build()
        text = json.dumps(rep, default=str) + report.markdown(rep) + report.render_html(rep)
        for secret in ("ann@example.com", "secret", "'big'", "= 42"):
            self.assertNotIn(secret, text)
        self.assertNotIn('"users": ["ANA"', json.dumps(rep), "user names appear only as counts")

    def test_numeric_headings_in_name_and_value_diagnostics(self):
        sql = "SELECT 1, 123456789"
        [s] = workload.build_shapes([workload.Group("g", sql, "q", "SELECT", "d", "s", 1, 1, 0)], "snowflake")
        ours = Attempt("as written", sql, ok=True, rows=1, checksum="x", columns=["x", "987654321"], values=[(1, 2)])
        theirs = Rerun(ok=True, rows=1, checksum="y", columns=["x", "123456789"], values=[(1, 3)])
        result = replay.Result(
            s.id, "unchanged", attempts=[ours], comparison={"rerun": replay.rerun_check(s, ours, theirs, {})}
        )
        for show in (False, True):
            rep = report.build(
                shapes=[s],
                results={s.id: result},
                uses=[],
                meta={"source": "snowflake"},
                igloo_info={},
                settings={},
                cost={},
                dialect="snowflake",
                show_literals=show,
            )
            for text in (json.dumps(rep), report.render_html(rep)):
                self.assertNotIn("_position_notes", text)
                if show:
                    self.assertIn("in 123456789", text)
                    self.assertIn("123456789 / 987654321", text)
                else:
                    self.assertNotIn("123456789", text)
                    self.assertNotIn("987654321", text)
                    self.assertIn("in column 2", text)
                    self.assertIn("column names differ: column 2", text)

    def test_redaction_covers_every_serialized_field(self):
        for dialect, sql, secret in [
            ("databricks", "SELECT * FROM read_files('file_canary_183')", "file_canary_183"),
            ("snowflake", "SELECT * FROM TABLE(information_schema.query_history(user_name=>'user_canary_731'))", "user_canary_731"),
            ("snowflake", "SELECT '" + "x" * 100000 + "truncated_canary_419", "truncated_canary_419"),
        ]:
            with self.subTest(dialect=dialect, secret=secret):
                g = workload.Group("g", sql, "q", "SELECT", "d", "s", 1, 1, 0)
                [s] = workload.build_shapes([g], dialect)
                mapper = inventory.Mapper([], "lake", [])
                results, _, _ = replay.plan([s], mapper, replay.Settings(dialect, None, 100, False, None), 1, "time", 0)
                r = results[s.id]
                r.outcome = "failed"
                ours = Attempt("as written", sql, ok=True, rows=1, checksum="x", columns=["x"])
                theirs = Rerun(ok=True, rows=1, checksum="y", columns=[f"'{secret}'"])
                r.comparison = {"rerun": replay.rerun_check(s, ours, theirs, {})}
                r.attempts = [Attempt("sqlglot", sql, error_class="syntax", error=f"bad input '{secret}",
                                      warnings=[f"cannot translate '{secret}'"])]
                rep = report.build(shapes=[s], results=results, uses=inventory.table_uses([s], mapper, {}),
                                   meta={"source": dialect}, igloo_info={}, settings={}, cost={}, dialect=dialect,
                                   show_literals=False)
                for text in (json.dumps(rep), report.render_html(rep), report.markdown(rep)):
                    self.assertNotIn(secret, text)
                if dialect == "databricks":
                    self.assertEqual(rep["shapes"][0]["reads"], ["READ_FILES"])

    def test_match_rate_includes_limited_and_explained_differences(self):
        queries = ["SELECT 1 AS v LIMIT 1", "SELECT * FROM t ORDER BY id LIMIT 1",
                   "SELECT * FROM t ORDER BY rank LIMIT 1", "SELECT * FROM t LIMIT 1", "SELECT CURRENT_DATE", "SELECT 42"]
        shapes = workload.build_shapes([workload.Group(str(i), q, "q", "SELECT", "d", "s", 1, 1, 0)
                                        for i, q in enumerate(queries)], "snowflake")
        results = {}
        for s in shapes:
            a = Attempt("as written", s.text, ok=True, rows=1, checksum="x", columns=["v"])
            rr = Rerun(ok=True, rows=1, checksum="x" if s.text == "SELECT 42" else "y", columns=["v"])
            check = replay.rerun_check(s, a, rr, {})
            if "LIMIT" in s.text:
                self.assertEqual(check["explained_by"], [])
                self.assertEqual(any("row limit" in note for note in check["notes"]), bool(s.reads))
            results[s.id] = replay.Result(s.id, "unchanged", attempts=[a], comparison={"rerun": check})
        rep = report.build(shapes=shapes, results=results, uses=[], meta={}, igloo_info={}, settings={}, cost={},
                           dialect="snowflake", show_literals=False)
        self.assertEqual(rep["comparison"]["rerun_match_rate"], 1 / 6)

    def test_show_literals(self):
        rep, _ = build(show_literals=True)
        self.assertIn("ann@example.com", json.dumps(rep))

    def test_markdown_and_html(self):
        rep, _ = build()
        md = report.markdown(rep)
        for heading in ("## Outcome", "## Failures on Igloo, by error class", "## Translation", "## Results compared",
                        "## Timing", "## Most-used tables", "## Cost"):
            self.assertIn(heading, md)
        self.assertIn("| Run unchanged | 1 |", md)
        self.assertIn("| reads an earlier statement's result (RESULT_SCAN) | 1 | 7 |", md)
        self.assertIn("(measured)", md)
        self.assertIn("(estimated)", md)
        page = report.render_html(rep)
        self.assertTrue(page.startswith("<!doctype html>"))
        self.assertIn("reads an earlier statement&#x27;s result (RESULT_SCAN)</td>", page)
        self.assertIn("prefers-color-scheme: dark", page)
        self.assertNotIn("<script src", page)
        self.assertNotIn("http://", page.replace("http://www.w3.org", ""))
        self.assertIn("SHOP.SALES.ORDERS", page)

    def test_html_escapes(self):
        rep, _ = build()
        rep["source"]["notes"] = ["<script>alert(1)</script>"]
        self.assertNotIn("<script>alert", report.render_html(rep))

    def test_markdown_does_not_blame_max_groups_for_statement_types_filtering(self):
        rep, _ = build()
        rep["source"]["totals"] = {"groups": 10, "executions": 500}
        rep["settings"]["statement_types"] = ["SELECT"]
        md = report.markdown(rep)
        self.assertIn("--statement-types (SELECT)", md)
        self.assertNotIn("costliest groups", md)

        # When both --max-groups and --statement-types reduce executions, mention both.
        rep["source"]["totals"] = {"groups": 50000, "executions": 500}
        md_both = report.markdown(rep)
        self.assertIn("20,000 costliest groups", md_both)
        self.assertIn("--statement-types (SELECT)", md_both)

        # Without --statement-types, truncation blames --max-groups.
        rep["settings"]["statement_types"] = []
        md_cap = report.markdown(rep)
        self.assertIn("20,000 costliest groups", md_cap)
        self.assertNotIn("--statement-types", md_cap)


class CliTest(unittest.TestCase):
    def test_out_must_be_outside_the_repository(self):
        if (cli.ROOT / ".git").exists():
            with self.assertRaises(SystemExit):
                cli.check_out(cli.ROOT / "migrate-out")
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(cli.check_out(pathlib.Path(d) / "x"), (pathlib.Path(d) / "x").resolve())

    def test_times(self):
        now = dt.datetime(2026, 10, 20, tzinfo=dt.timezone.utc)
        self.assertEqual(cli.parse_time("30d", now), dt.datetime(2026, 9, 20, tzinfo=dt.timezone.utc))
        self.assertEqual(cli.parse_time("12h", now), dt.datetime(2026, 10, 19, 12, tzinfo=dt.timezone.utc))
        self.assertEqual(cli.parse_time("2026-10-01", now), dt.datetime(2026, 10, 1, tzinfo=dt.timezone.utc))

    def test_pricing_is_the_benchmarks(self):
        p = cli.load_pricing(cli.ROOT / "bench" / "pricing.toml", ["snowflake.price_per_credit=2.5"])
        self.assertEqual(p["snowflake"]["price_per_credit"], 2.5)
        self.assertIn("c7g.4xlarge", p["igloo"]["instance_per_hour"])

    def test_extract_round_trip(self):
        from migrate.sources import Extract
        with tempfile.TemporaryDirectory() as d:
            g = workload.Group(key="k", text="SELECT 1", query_id="q", source_type="SELECT", database=None,
                               schema=None, executions=1, succeeded=1, failed=0)
            cli.save_extract(pathlib.Path(d), Extract([g], {"source": "snowflake"}))
            back = cli.load_extract(pathlib.Path(d))
            self.assertEqual(back.groups, [g])
            self.assertEqual(back.meta, {"source": "snowflake"})

    def test_statement_type_filter(self):
        args = cli.main.__globals__["argparse"].Namespace(
            statement_types="select,ctas", since="1d", until=None, users="a, b", roles=None, warehouses=None,
            max_groups=10)
        f = cli.filters(args, dt.datetime(2026, 10, 20, tzinfo=dt.timezone.utc))
        self.assertEqual(f.classes, ["SELECT", "CTAS"])
        self.assertEqual(f.users, ["a", "b"])
        args.statement_types = "selects"
        with self.assertRaises(SystemExit):
            cli.filters(args, dt.datetime(2026, 10, 20, tzinfo=dt.timezone.utc))

    def test_cli_validates_since_until_and_map_before_extract(self):
        now = dt.datetime(2026, 10, 20, tzinfo=dt.timezone.utc)
        ns = cli.main.__globals__["argparse"].Namespace
        # Invalid --since, invalid --until, and --since >= --until all fail cleanly in filters().
        for bad_since, bad_until in (("not-a-date", None), ("1d", "bogus"), ("2026-10-20", "2026-10-19"),
                                     ("2026-10-20", "2026-10-20")):
            args = ns(statement_types=None, since=bad_since, until=bad_until, users=None, roles=None,
                      warehouses=None, max_groups=10)
            with self.subTest(since=bad_since, until=bad_until), self.assertRaises(SystemExit):
                cli.filters(args, now)

        # Invalid --map fails in cmd_report BEFORE connecting or calling src.extract().
        with tempfile.TemporaryDirectory() as d, \
                mock.patch.object(cli, "connect_source", side_effect=AssertionError("must not connect")) as m_conn, \
                mock.patch.object(cli, "Igloo", side_effect=AssertionError("must not connect to igloo")):
            args = ns(source="snowflake", since="7d", until=None, users=None, roles=None, warehouses=None,
                      statement_types=None, max_groups=10, source_warehouse=None, default_namespace=None,
                      timeout=30, pricing=cli.ROOT / "bench" / "pricing.toml", set=[], out=pathlib.Path(d) / "o",
                      igloo="host=localhost", map=["bad-map-without-equals"], from_extract=None, no_source=False)
            with self.assertRaises(SystemExit):
                cli.cmd_report(args)
            m_conn.assert_not_called()

        # Invalid --since >= --until fails in cmd_extract BEFORE connecting.
        with tempfile.TemporaryDirectory() as d, \
                mock.patch.object(cli, "connect_source", side_effect=AssertionError("must not connect")) as m_conn:
            args = ns(source="snowflake", since="2026-10-20", until="2026-10-10", users=None, roles=None,
                      warehouses=None, statement_types=None, max_groups=10, source_warehouse=None,
                      default_namespace=None, timeout=30, pricing=cli.ROOT / "bench" / "pricing.toml", set=[],
                      out=pathlib.Path(d) / "o2")
            with self.assertRaises(SystemExit):
                cli.cmd_extract(args)
            m_conn.assert_not_called()


if __name__ == "__main__":
    unittest.main()
