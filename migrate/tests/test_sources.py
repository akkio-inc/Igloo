import datetime as dt
import types
import unittest
from unittest import mock

from migrate import cost, replay, report, statements, workload
from migrate.igloo import Attempt
from migrate.sources import Filters, Meter, databricks, snowflake
from migrate.tests import fixture

UTC = dt.timezone.utc


def period(**kw):
    return Filters(start=dt.datetime(2026, 9, 20, tzinfo=UTC), end=dt.datetime(2026, 10, 20, tzinfo=UTC), **kw)


class SnowflakeTest(unittest.TestCase):
    def test_partial_attribution_survives_group_and_shape_merges(self):
        r = fixture("snowflake_account_usage.json")[0]
        pricing = {"snowflake": {"credits_per_hour": {"XS": 1}, "price_per_credit": 3}}
        r.update(executions=2, succeeded=2, failed=None, warehouse_sizes=["X-Small"], execution_ms_total=7200000,
                 credits=1, attributed_executions=1, attributed_ms=3600000)
        second = dict(r, key="b", credits=None, attributed_executions=0, attributed_ms=0,
                      executions=1, succeeded=1, execution_ms_total=3600000)
        groups, _ = snowflake.groups_from_account_usage([r, second])
        [s] = workload.build_shapes(groups, "snowflake")
        self.assertEqual((s.attributed_executions, s.attributed_ms), (1, 3600000))
        self.assertEqual(cost.shape_source_cost(s, pricing, "snowflake"), (3, "measured + estimated"))
        result = replay.Result(s.id, "unchanged", attempts=[Attempt("as written", s.text, ok=True, seconds=1)])
        c = cost.section([s], {s.id: result}, None, pricing, "snowflake", "credits", 1, None, None, None)
        self.assertEqual(c["workload_attributed"]["label"], "partial")
        self.assertEqual(c["workload_attributed"]["unattributed_ms"], 7200000)
        self.assertEqual(c["replayed"]["source_units_estimated"], 2)
        self.assertEqual(c["replayed"]["source_units_measured"], 1)
        self.assertIn("partial, 1 of 3 executions", " ".join(report._cost_md(c)))
        groups[0].attributed_executions = None  # historical extract
        old = workload.build_shapes(groups, "snowflake")[0]
        self.assertEqual(cost.shape_source_cost(old, pricing, "snowflake")[1], "partial")

    def test_nullable_status_counts(self):
        sql, _ = snowflake.account_usage_sql(period(), True, False)
        self.assertEqual(sql.count("COALESCE(COUNT_IF("), 2)
        self.assertIn("COUNT(a.credits_attributed_compute) AS attributed_executions", sql)
        r = fixture("snowflake_account_usage.json")[0]
        for ok, failed in ((None, 120), (120, None)):
            [g], _ = snowflake.groups_from_account_usage([dict(r, succeeded=ok, failed=failed)])
            self.assertEqual(g.succeeded + g.failed, g.executions)
            self.assertEqual(g.failed, failed or 0)

    def test_account_usage_groups(self):
        groups, totals = snowflake.groups_from_account_usage(fixture("snowflake_account_usage.json"))
        self.assertEqual(totals, {"groups": 3, "executions": 135, "elapsed_ms": 260000.0})
        g = groups[0]
        self.assertEqual((g.executions, g.succeeded, g.failed), (120, 118, 2))
        self.assertEqual(g.users, ["ANA", "REPORTING_SVC"])
        self.assertEqual(g.warehouse_sizes, ["XS", "S"])
        self.assertEqual(g.credits, 0.25)
        self.assertEqual(g.first_seen, "2026-09-21T00:00:01-07:00")
        self.assertIsNone(g.error, "an error is kept only for groups that never succeeded")
        self.assertEqual(groups[2].error, "Numeric value 'abc@example.com' is not recognized")
        self.assertIsNone(groups[1].credits)

    def test_account_usage_sql(self):
        sql, params = snowflake.account_usage_sql(
            period(users=["ana"], roles=["analyst"], warehouses=["wh"], classes=["SELECT", "CTAS"], max_groups=50),
            attribution=True, access=True)
        self.assertTrue(sql.startswith("/* igloo-migrate */"))
        self.assertIn("SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY", sql)
        self.assertIn("QUERY_ATTRIBUTION_HISTORY", sql)
        self.assertEqual(sql.count("ACCESS_HISTORY"), 1, "one pass over the access history")
        self.assertIn("rows_written_to_result", sql)
        self.assertIn("NOT ILIKE 'igloo-migrate%%'", sql)
        self.assertIn("LIMIT 50", sql)
        self.assertEqual(params["u0"], "ANA")
        self.assertEqual(params["r0"], "ANALYST")
        self.assertEqual(params["w0"], "WH")
        self.assertEqual({params["t0"], params["t1"]}, {"SELECT", "CREATE_TABLE_AS_SELECT"})
        self.assertEqual(params["start"], "2026-09-20T00:00:00+00:00")
        sql, _ = snowflake.account_usage_sql(period(classes=["SELECT", "other"]), attribution=False, access=False)
        self.assertNotIn("query_type IN", sql, "'other' has no server-side filter")
        self.assertNotIn("QUERY_ATTRIBUTION_HISTORY", sql)
        self.assertNotIn("ACCESS_HISTORY", sql)

    def test_account_usage_with_access_history(self):
        rows = fixture("snowflake_account_usage.json")
        access = {r["query_id"]: r for r in fixture("snowflake_access_history.json")}
        for r in rows:
            a = access.get(r["query_id"], {})
            r["direct_objects_accessed"] = a.get("direct_objects_accessed")
            r["objects_modified"] = a.get("objects_modified")
        groups, _ = snowflake.groups_from_account_usage(rows)
        self.assertEqual(groups[0].tables_read, ["SHOP.SALES.ORDERS_V", "SHOP.SALES.REGIONS"])
        self.assertIsNone(groups[1].tables_read, "no access history row: tables come from parsing")
        self.assertEqual(groups[2].tables_written, ["SHOP.SALES.CUSTOMERS"])

    def test_info_schema_rows(self):
        rows = fixture("snowflake_info_schema.json")
        execs = snowflake.executions_from_info_schema(rows, period())
        self.assertEqual([e["query_id"] for e in execs], ["q1", "q2", "q3", "q7"],
                         "the tool's own statements and unfinished ones are left out")
        self.assertEqual(execs[0]["rows"], 1, "rows written to the result, not ROWS_PRODUCED")
        self.assertEqual(execs[2]["status"], "failed")
        self.assertEqual(execs[0]["warehouse_size"], "XS")
        only_bob = snowflake.executions_from_info_schema(rows, period(users=["bob"]))
        self.assertEqual([e["query_id"] for e in only_bob], ["q3"])
        inserts = snowflake.executions_from_info_schema(rows, period(classes=["INSERT"]))
        self.assertEqual([e["query_id"] for e in inserts], ["q7"])

    def test_info_schema_sql_bounds_the_range(self):
        sql, params = snowflake.info_schema_sql(dt.datetime(2026, 10, 1, tzinfo=UTC),
                                                dt.datetime(2026, 10, 2, tzinfo=UTC))
        self.assertIn("END_TIME_RANGE_START", sql)
        self.assertIn("END_TIME_RANGE_END", sql)
        self.assertIn("RESULT_LIMIT => 10000", sql)
        self.assertEqual(params["end"], "2026-10-02T00:00:00+00:00")

    def test_access_history(self):
        rows = fixture("snowflake_access_history.json")
        read, written = snowflake.objects_from_access_history(rows[0])
        self.assertEqual(read, ["SHOP.SALES.ORDERS_V", "SHOP.SALES.REGIONS"], "stages are not tables")
        self.assertEqual(written, [])
        read, written = snowflake.objects_from_access_history(rows[1])
        self.assertEqual(read, ["SHOP.STAGING.NEW_CUSTOMERS"])
        self.assertEqual(written, ["SHOP.SALES.CUSTOMERS"])

    def test_metering(self):
        spend = snowflake.metering_rows_to_spend([{"warehouse_name": "A", "credits": 1.5},
                                                  {"warehouse_name": "B", "credits": None}], "x")
        self.assertEqual(spend.by_warehouse, {"A": 1.5, "B": 0.0})
        self.assertEqual(spend.total, 1.5)
        self.assertEqual(spend.unit, "credits")

    def test_sizes(self):
        self.assertEqual(snowflake.size_name("X-Small"), "XS")
        self.assertEqual(snowflake.size_name("X2LARGE"), "2XL")
        self.assertEqual(snowflake.size_name("Medium"), "M")
        self.assertIsNone(snowflake.size_name(None))

    def test_account_usage_sql_has_attribution_time_predicate_and_all_failed_statuses(self):
        sql, _ = snowflake.account_usage_sql(period(), attribution=True, access=False)
        self.assertIn("a.start_time >= %(start)s::TIMESTAMP_TZ AND a.start_time < %(end)s::TIMESTAMP_TZ", sql)
        self.assertIn("'FAILED_WITH_ERROR'", sql)
        self.assertIn("'FAILED_WITH_INCIDENT'", sql)

    def test_self_referencing_ctas_keeps_source_table_in_reads(self):
        row = {
            "source_type": "CREATE_TABLE_AS_SELECT",
            "direct_objects_accessed": '[{"objectDomain": "Table", "objectName": "SHOP.SALES.T"}]',
            "objects_modified": '[{"objectDomain": "Table", "objectName": "SHOP.SALES.T"}]',
        }
        read, written = snowflake.objects_from_access_history(row)
        self.assertEqual(read, ["SHOP.SALES.T"])
        self.assertEqual(written, ["SHOP.SALES.T"])

        # Also works when source_type is ambiguous CREATE and text is a CTAS.
        row2 = {
            "source_type": "CREATE",
            "text": "CREATE OR REPLACE TABLE t AS SELECT * FROM t",
            "direct_objects_accessed": '[{"objectDomain": "Table", "objectName": "SHOP.SALES.T"}]',
            "objects_modified": '[{"objectDomain": "Table", "objectName": "SHOP.SALES.T"}]',
        }
        self.assertEqual(snowflake.objects_from_access_history(row2), (["SHOP.SALES.T"], ["SHOP.SALES.T"]))

    def test_warehouse_info_matches_exact_name_not_like_wildcard(self):
        class FakeCursor:
            def __init__(self, rows):
                self._rows = rows
                self.description = [("name",), ("size",), ("state",), ("auto_suspend",), ("generation",), ("type",)]

            def execute(self, sql, params=None, timeout=None):
                pass

            def fetchall(self):
                return self._rows

            def close(self):
                pass

        class FakeConn:
            def __init__(self, rows):
                self.rows = rows
                self.closed = False

            def cursor(self):
                return FakeCursor(self.rows)

            def close(self):
                self.closed = True

        # MYXWH comes first due to '_' wildcard in SHOW WAREHOUSES LIKE 'MY_WH'.
        rows = [("MYXWH", "4X-Large", "STARTED", 600, 2, "STANDARD"),
                ("MY_WH", "X-Small", "SUSPENDED", 60, 1, "STANDARD")]
        sf = snowflake.Snowflake(FakeConn(rows), "my_wh", 60, {"snowflake": {"credits_per_hour": {"XS": 1, "4XL": 128}}})
        self.assertEqual(sf.warehouse["name"], "MY_WH")
        self.assertEqual(sf.warehouse["size"], "XS")

        # If only wildcard-colliding name is returned, do not pick it.
        sf2 = snowflake.Snowflake(FakeConn([rows[0]]), "my_wh", 60, {})
        self.assertEqual(sf2.warehouse, {"name": "my_wh"})

    def test_extract_does_not_fall_back_on_timeout_and_guards_old_period(self):
        class TimeoutErr(RuntimeError):
            sqlstate = "57014"

        class AccessErr(RuntimeError):
            sqlstate = "42S02"

        class FakeConn:
            def __init__(self):
                self.closed = False

            def close(self):
                self.closed = True

        sf = snowflake.Snowflake.__new__(snowflake.Snowflake)
        sf.conn = FakeConn()
        sf.warehouse = {"name": "WH"}
        sf.timeout = 60
        sf.meter = Meter(1.0, True, 60, 60, "credits")

        # Timeout on ACCOUNT_USAGE must propagate (never silently drop to 7-day INFORMATION_SCHEMA).
        with mock.patch.object(sf, "_run", side_effect=TimeoutErr("Statement reached its statement timeout")):
            with self.assertRaises(TimeoutErr):
                sf.extract(period())

        # Timeout mentioning ACCESS_HISTORY must also propagate instead of stripping ACCESS_HISTORY.
        with mock.patch.object(sf, "_run", side_effect=TimeoutErr("timeout reading ACCESS_HISTORY")):
            with self.assertRaises(TimeoutErr):
                sf.extract(period())

        # Permission/missing-view error falls back to INFORMATION_SCHEMA; period > 7d old guards start >= end.
        old = Filters(start=dt.datetime(2020, 1, 1, tzinfo=UTC), end=dt.datetime(2020, 1, 10, tzinfo=UTC))
        with mock.patch.object(sf, "_run", side_effect=AccessErr("Object 'SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY' does not exist or not authorized")), \
                mock.patch.object(sf, "_info_schema", side_effect=AssertionError("must not query when start >= end")):
            ex = sf.extract(old)
        self.assertEqual(ex.meta["history"], "INFORMATION_SCHEMA.QUERY_HISTORY()")
        self.assertEqual(ex.groups, [])
        self.assertLessEqual(ex.meta["start"], ex.meta["end"])
        self.assertTrue(any("ended before the last 7 days" in n for n in ex.meta["notes"]))

    def test_dense_subminute_window_and_terminal_warning(self):
        sf = snowflake.Snowflake.__new__(snowflake.Snowflake)
        start = dt.datetime(2026, 10, 1, tzinfo=UTC)
        full = [{"query_id": f"q{i}"} for i in range(snowflake.INFO_SCHEMA_LIMIT)]
        sf._run = mock.Mock(side_effect=[full, [{"query_id": "a"}], [{"query_id": "b"}]])
        rows, notes = [], []
        sf._info_schema(start, start + dt.timedelta(seconds=10), rows, notes)
        self.assertEqual([r["query_id"] for r in rows], ["a", "b"])
        self.assertEqual(notes, [])
        sf._run = mock.Mock(side_effect=[full, full, []])
        rows = []
        sf._info_schema(start, start + dt.timedelta(microseconds=2), rows, notes)
        self.assertEqual(len(rows), snowflake.INFO_SCHEMA_LIMIT)
        self.assertIn("Incomplete extract", notes[0])
        self.assertIn("10,000", notes[0])
        self.assertIn("00:00:00.000001", notes[0])
        self.assertEqual(sf._run.call_args_list[1].args[1]["end"], sf._run.call_args_list[2].args[1]["start"])

    def test_window_deduplicates_query_ids_across_splits(self):
        sf = snowflake.Snowflake.__new__(snowflake.Snowflake)
        calls = 0

        def fake_run(sql, params=None, **kw):
            nonlocal calls
            calls += 1
            if calls == 1:
                # Hit INFO_SCHEMA_LIMIT to trigger split.
                return [{"query_id": f"q{i}"} for i in range(snowflake.INFO_SCHEMA_LIMIT)]
            if calls == 2:
                return [{"query_id": "a"}, {"query_id": "boundary"}]
            return [{"query_id": "boundary"}, {"query_id": "b"}]

        sf._run = fake_run
        out = []
        sf._window(dt.datetime(2026, 10, 1, 0, tzinfo=UTC), dt.datetime(2026, 10, 1, 2, tzinfo=UTC), out)
        self.assertEqual([r["query_id"] for r in out], ["a", "boundary", "b"])

    def test_table_info_uses_key_tuple_for_dotted_names(self):
        sf = snowflake.Snowflake.__new__(snowflake.Snowflake)
        seen_sql = []

        def fake_run(sql, params=None, **kw):
            seen_sql.append((sql, params))
            return [{"table_catalog": "SHOP", "table_schema": "A.B", "table_name": "C.D",
                     "table_type": "BASE TABLE", "row_count": 7, "bytes": 100, "last_altered": None}]

        sf._run = fake_run
        ref = statements.TableRef(written=("a.b", "c.d"), key=("shop", "a.b", "c.d"), name="SHOP.A.B.C.D")
        info = sf.table_info([ref])
        self.assertIn(("shop", "a.b", "c.d"), info)
        self.assertEqual(info[("shop", "a.b", "c.d")].rows, 7)
        self.assertEqual(seen_sql[0][1]["s0"], "A.B")

    def test_snowflake_rerun_resets_session_namespace_when_unset_and_closes_on_init_fail(self):
        class BadConn:
            def __init__(self):
                self.closed = False

            def cursor(self):
                raise RuntimeError("show failed")

            def close(self):
                self.closed = True

        bad = BadConn()
        with self.assertRaises(RuntimeError):
            snowflake.Snowflake(bad, "WH", 60, {})
        self.assertTrue(bad.closed)

        executed = []

        class Cur:
            description = [("x", 0)]

            def execute(self, sql, params=None, timeout=None):
                executed.append(sql)
                self._sql = sql
                self._done = False

            def fetchone(self):
                if "CURRENT_DATABASE" in self._sql:
                    return ("INIT_DB", "INIT_SCH")
                return (1,)

            def fetchmany(self, n):
                if self._done:
                    return []
                self._done = True
                return [(1,)]

            def close(self):
                pass

        class Conn:
            def cursor(self):
                return Cur()

        sf = snowflake.Snowflake.__new__(snowflake.Snowflake)
        sf.conn = Conn()
        sf.timeout = 60
        sf.meter = Meter(1.0, True, 60, 60, "credits")
        sf._initial_namespace = None
        sf._namespace = (None, None)

        s1 = types.SimpleNamespace(text="SELECT 1", database="SHOP", schema="SALES")
        s2 = types.SimpleNamespace(text="SELECT 1", database="SHOP", schema=None)
        s3 = types.SimpleNamespace(text="SELECT 1", database=None, schema=None)
        self.assertTrue(sf.rerun(s1, 30, 100).ok)
        self.assertTrue(sf.rerun(s2, 30, 100).ok)
        self.assertTrue(sf.rerun(s3, 30, 100).ok)
        uses = [q for q in executed if q.startswith("USE ")]
        self.assertEqual(uses, ['USE SCHEMA "SHOP"."SALES"', 'USE DATABASE "SHOP"', 'USE SCHEMA "INIT_DB"."INIT_SCH"'])


class DatabricksTest(unittest.TestCase):
    def test_unknown_warehouse_preserves_priced_busy_time(self):
        pricing = {"databricks": {"dbu_per_hour": {"S": 12}}}
        known = {
            "key": "k",
            "text": "SELECT 1",
            "status": "success",
            "warehouse": "a",
            "warehouse_size": "S",
            "execution_ms": 3600000,
        }
        for ms, label in [(0, "estimated"), (1000, "partial")]:
            other = dict(known, warehouse="b", warehouse_size=None, execution_ms=ms, status="failed")
            [s] = workload.build_shapes(workload.aggregate_rows([other, known]), "databricks")
            self.assertEqual(cost.shape_source_cost(s, pricing, "databricks"), (12, label))
            result = replay.Result(s.id, "unchanged", attempts=[Attempt("as written", s.text, ok=True, seconds=1)])
            c = cost.section([s], {s.id: result}, None, pricing, "databricks", "DBUs", 1, None, None, None)
            self.assertEqual(c["replayed"]["source_units_estimated"], 12)
            self.assertEqual(c["replayed"]["source_units_label"], label)
            # A saved extract can still contain an entry with no busy time.
            s.warehouse_usage.append({"size": None, "execution_ms": 0})
            self.assertEqual(cost.shape_source_cost(s, pricing, "databricks"), (12, label))
        [unknown] = workload.build_shapes(workload.aggregate_rows([dict(known, warehouse_size=None)]), "databricks")
        self.assertEqual(cost.shape_source_cost(unknown, pricing, "databricks"), (None, "unknown"))

    def test_historical_cost_uses_busy_time_by_compute_type_on_both_paths(self):
        wh = {"a": {"size": "S", "serverless": False, "warehouse_type": "PRO"},
              "b": {"size": "S", "serverless": True, "warehouse_type": "PRO"},
              "c": {"size": "M", "serverless": False, "warehouse_type": "CLASSIC"}}
        pricing = {"databricks": {"dbu_per_hour": {"S": 12}, "pro_dbu_per_hour": {"S": 8},
                                  "classic_dbu_per_hour": {"M": 10}}}
        times = [3600000, 1800000, 900000]
        r = fixture("databricks_system_history.json")[0]
        r.update(warehouses=list(wh), execution_ms_total=sum(times),
                 warehouse_usage=[{"id": wid, "execution_ms": ms} for wid, ms in zip(wh, times)])
        system, _ = databricks.groups_from_system_history([r], ("main", "media"), wh)
        api = [{"status": "FINISHED", "warehouse_id": wid, "query_text": "SELECT 1", "statement_type": "SELECT",
                "metrics": {"execution_time_ms": ms}} for wid, ms in zip(wh, times)]
        rows = databricks.executions_from_api(api, period(), ("main", "media"), wh)
        for groups in (system, workload.aggregate_rows(rows)):
            [s] = workload.build_shapes([workload.Group.from_dict(vars(g)) for g in groups], "databricks")
            self.assertEqual(cost.shape_source_cost(s, pricing, "databricks"), (16.5, "estimated"))
            self.assertEqual({u["id"] for u in s.warehouse_usage}, set(wh))

    def test_system_history_groups(self):
        groups, totals = databricks.groups_from_system_history(fixture("databricks_system_history.json"),
                                                               ("main", "media"))
        self.assertEqual(totals["executions"], 43)
        self.assertEqual(groups[0].database, "main")
        self.assertEqual(groups[0].schema, "media")
        self.assertEqual(groups[0].users, ["ana@example.com", "svc-dashboards"])
        self.assertEqual(groups[1].source_type, "CREATE")

    def test_system_history_sql(self):
        sql, params = databricks.system_history_sql(period(users=["Ana@Example.com"], warehouses=["abc123"],
                                                           classes=["SELECT"]))
        self.assertIn("FROM system.query.history", sql)
        self.assertIn("NOT startswith(statement_text, '/* igloo-migrate')", sql)
        self.assertIn("compute.warehouse_id IN (:w0)", sql)
        self.assertEqual(params["u0"], "ana@example.com")
        self.assertEqual(params["t0"], "SELECT")
        self.assertIsNone(params["start"].tzinfo)

    def test_api_queries(self):
        execs = databricks.executions_from_api(fixture("databricks_api.json"), period(), ("main", "media"),
                                               {"abc123": "2XS"})
        self.assertEqual([e["query_id"] for e in execs], ["a1", "a2", "a3"])
        self.assertEqual(execs[0]["source_type"], "SELECT")
        self.assertEqual(execs[0]["warehouse_size"], "2XS")
        self.assertEqual(execs[0]["execution_ms"], 800.0)
        self.assertTrue(execs[0]["start"].startswith("2026-"))
        mine = databricks.executions_from_api(fixture("databricks_api.json"), period(warehouses=["abc123"]),
                                              (None, None), {})
        self.assertEqual([e["query_id"] for e in mine], ["a1", "a2"])

    def test_billing_sql(self):
        sql, params = databricks.billing_sql(period().start, period().end)
        self.assertIn("system.billing.usage", sql)
        self.assertIn("usage_metadata.warehouse_id", sql)

    def test_sizes(self):
        self.assertEqual(databricks.size_name("2X-Small"), "2XS")
        self.assertEqual(databricks.size_name("Medium"), "M")

    def test_system_history_groups_populate_warehouse_sizes(self):
        groups, _ = databricks.groups_from_system_history(
            fixture("databricks_system_history.json"), ("main", "media"), {"abc123": "2XS"})
        self.assertEqual(groups[0].warehouse_sizes, ["2XS"])

    def test_server_hostname_guards(self):
        self.assertEqual(databricks._server_hostname("https://adb-1.azuredatabricks.net/"), "adb-1.azuredatabricks.net")
        self.assertEqual(databricks._server_hostname("http://localhost:8080/"), "localhost:8080")
        self.assertEqual(databricks._server_hostname("HTTPS://foo.cloud.databricks.com///"), "foo.cloud.databricks.com")
        for bad in (None, "", "   ", "https://", "http:///"):
            with self.subTest(bad=bad), self.assertRaises(SystemExit):
                databricks._server_hostname(bad)

    def test_extract_lists_warehouses_warns_roles_and_notes_non_serverless(self):
        class FakeCur:
            def __init__(self, conn):
                self.conn = conn
                self.description = None
                self._rows = []

            def execute(self, sql, params=None):
                self.conn.log.append(sql)
                if "system.query.history" in sql:
                    if self.conn.fail_history:
                        raise RuntimeError("permission denied")
                    data = fixture("databricks_system_history.json")
                    cols = list(data[0].keys())
                    self.description = [(c,) for c in cols]
                    self._rows = [tuple(r[c] for c in cols) for r in data]
                else:
                    self.description = None
                    self._rows = []

            def fetchall(self):
                return self._rows

            def close(self):
                pass

        class FakeConn:
            def __init__(self, fail_history=False):
                self.fail_history = fail_history
                self.log = []
                self.closed = False

            def cursor(self):
                return FakeCur(self)

            def close(self):
                self.closed = True

        wh1 = types.SimpleNamespace(id="abc123", name="main-wh", cluster_size="Small", state="RUNNING",
                                    auto_stop_mins=5, enable_serverless_compute=False, warehouse_type="PRO")
        wh2 = types.SimpleNamespace(id="other", name="other-wh", cluster_size="Medium", state="STOPPED",
                                    auto_stop_mins=10, enable_serverless_compute=True, warehouse_type="PRO")
        api_res = types.SimpleNamespace(res=fixture("databricks_api.json"), has_next_page=False, next_page_token=None)
        w = types.SimpleNamespace(
            warehouses=types.SimpleNamespace(get=lambda wid: wh1, list=lambda: [wh1, wh2]),
            query_history=types.SimpleNamespace(list=lambda **kw: api_res),
        )
        pricing = {"databricks": {"dbu_per_hour": {"S": 12}, "minimum_seconds": 0}}
        db = databricks.Databricks(FakeConn(), w, "abc123", 60, pricing, ("main", "media"))
        ex = db.extract(period(roles=["ANALYST"]))
        self.assertEqual(ex.meta["history"], "system.query.history")
        self.assertEqual(ex.groups[0].warehouse_sizes, ["S"])
        self.assertTrue(any("--roles was ignored" in n for n in ex.meta["notes"]), "must warn on normal path too")
        self.assertTrue(any("not serverless" in n for n in ex.meta["notes"]))

        # When pro_dbu_per_hour is supplied, enable_serverless_compute=False uses it without fallback note.
        pricing_pro = {"databricks": {"dbu_per_hour": {"S": 12}, "pro_dbu_per_hour": {"S": 8}, "minimum_seconds": 0}}
        db_pro = databricks.Databricks(FakeConn(), w, "abc123", 60, pricing_pro, ("main", "media"))
        self.assertEqual(db_pro.meter.rate, 8)
        ex_pro = db_pro.extract(period())
        [g] = ex_pro.groups[:1]
        [shape] = workload.build_shapes([g], "databricks")
        self.assertEqual(cost.shape_source_cost(shape, pricing_pro, "databricks")[0],
                         g.execution_ms_total / 3600000 * db_pro.meter.rate)
        self.assertFalse(any("not serverless" in n for n in ex_pro.meta["notes"]))

        # API fallback also gets sizes for ALL workspace warehouses (including "other" -> "M").
        db_api = databricks.Databricks(FakeConn(fail_history=True), w, "abc123", 60, pricing_pro, ("main", "media"))
        fake_sdk = types.SimpleNamespace(QueryFilter=lambda **kw: kw, TimeRange=lambda **kw: kw)
        with mock.patch.dict("sys.modules", {"databricks": types.SimpleNamespace(),
                                             "databricks.sdk": types.SimpleNamespace(),
                                             "databricks.sdk.service": types.SimpleNamespace(),
                                             "databricks.sdk.service.sql": fake_sdk}):
            ex_api = db_api.extract(period(roles=["ANALYST"]))
        self.assertEqual(ex_api.meta["history"], "Query History API")
        self.assertTrue(any("--roles was ignored" in n for n in ex_api.meta["notes"]))
        all_sizes = {sz for g in ex_api.groups for sz in g.warehouse_sizes}
        self.assertEqual(all_sizes, {"S", "M"})

    def test_databricks_init_closes_conn_on_failure_and_rerun_resets_ns_and_uses_toomany(self):
        class BadConn:
            def __init__(self):
                self.closed = False

            def cursor(self):
                raise RuntimeError("boom")

            def close(self):
                self.closed = True

        bad = BadConn()
        with self.assertRaises(RuntimeError):
            databricks.Databricks(bad, None, "abc", 60, {}, ("main", "media"), warehouse={"name": "w"})
        self.assertTrue(bad.closed)

        executed = []

        class Cur:
            def __init__(self, mode="ok"):
                self.mode = mode
                self.description = None
                self._sent = 0

            def execute(self, sql, params=None):
                executed.append(sql)
                self._sql = sql
                self._sent = 0
                if self.mode == "overflow" and sql.endswith("SELECT 1"):
                    raise OverflowError("numeric overflow in driver")
                self.description = [("x",)] if "SELECT" in sql else None

            def fetchone(self):
                if "current_catalog" in self._sql:
                    return ("init_cat", "init_sch")
                return (1,)

            def fetchmany(self, n):
                if self.mode == "too_many":
                    return [(i,) for i in range(n)]
                if self._sent:
                    return []
                self._sent = 1
                return [(1,)]

            def fetchall(self):
                return []

            def close(self):
                pass

        class Conn:
            def __init__(self):
                self.mode = "ok"

            def cursor(self):
                return Cur(self.mode)

            def close(self):
                pass

        conn = Conn()
        db = databricks.Databricks(conn, None, "abc", 60, {}, ("main", "media"), warehouse={"name": "w"})
        executed.clear()

        # Reset catalog/schema when switching to unset schema or unset namespace.
        s1 = types.SimpleNamespace(text="SELECT 1", database="cat1", schema="sch1")
        s2 = types.SimpleNamespace(text="SELECT 1", database="cat1", schema=None)
        s3 = types.SimpleNamespace(text="SELECT 1", database=None, schema=None)
        self.assertTrue(db.rerun(s1, 30, 10).ok)
        self.assertTrue(db.rerun(s2, 30, 10).ok)
        self.assertTrue(db.rerun(s3, 30, 10).ok)
        marker = "/* igloo-migrate */ "
        self.assertTrue(all(q.startswith(marker) for q in executed))
        history = [{"status": "FINISHED", "query_text": q} for q in executed]
        self.assertEqual(databricks.executions_from_api(history, period(), ("main", "media"), {}), [])
        uses = [q.removeprefix(marker) for q in executed if q.startswith(marker + "USE ")]
        self.assertEqual(uses, [
            "USE CATALOG `cat1`", "USE SCHEMA `sch1`",
            "USE CATALOG `cat1`", "USE SCHEMA `default`",
            "USE CATALOG `init_cat`", "USE SCHEMA `init_sch`",
        ])

        # Exceeding max_rows triggers private _TooMany -> skipped, whereas real OverflowError -> error.
        conn.mode = "too_many"
        rr_many = db.rerun(s3, 30, 5)
        self.assertFalse(rr_many.ok)
        self.assertEqual(rr_many.skipped, "returned more than 5 rows")

        conn.mode = "overflow"
        rr_ovf = db.rerun(s3, 30, 5)
        self.assertFalse(rr_ovf.ok)
        self.assertIsNone(rr_ovf.skipped)
        self.assertIn("numeric overflow", rr_ovf.error)


class MeterTest(unittest.TestCase):
    def test_replay_gap_reserves_a_new_minimum(self):
        now = 1
        m = Meter(3600, False, 60, 60, "credits", clock=lambda: now)
        m.add("extraction", 1)
        self.assertEqual(m.seconds_within(0, 90), 0)
        now += 61
        self.assertEqual(m.seconds_within(119, 90), 0)
        self.assertAlmostEqual(m.seconds_within(120, 90), 60)
        now += 30
        m.add("comparison", 30)
        self.assertEqual(m.comparison_cost(), 120)
        self.assertEqual(m.estimate(), 240)
        now += 61
        self.assertEqual(m.seconds_within(239, 60), 0)
        self.assertEqual(m.comparison_cost(), 120)

    def test_running_warehouse_can_suspend_during_replay(self):
        now = 1
        m = Meter(3600, True, 60, 30, "credits", clock=lambda: now)
        m.add("extraction", 1)
        now += 30
        self.assertEqual(m.seconds_within(89, 10), 0)
        self.assertEqual(m.comparison_cost(10), 90)

    def test_saved_extract_can_leave_a_running_warehouse_suspended(self):
        now = 0
        m = Meter(3600, True, 60, 30, "credits", clock=lambda: now)
        now = 31
        self.assertEqual(m.seconds_within(89, 10), 0)
        self.assertEqual(m.estimate(), 0)

    def test_resumed_warehouse(self):
        m = Meter(rate_per_hour=1.0, was_running=False, minimum_seconds=60, idle_seconds=60, unit="credits")
        self.assertEqual(m.estimate(), 0.0)
        m.add("extraction", 10)
        self.assertAlmostEqual(m.estimate(), 120 / 3600)
        m.add("comparison", 70)
        self.assertAlmostEqual(m.estimate(), 140 / 3600)
        self.assertAlmostEqual(m.comparison_cost(), 20 / 3600)
        self.assertAlmostEqual(m.comparison_cost(extra=10), 30 / 3600)
        d = m.to_dict()
        self.assertEqual(d["busy_seconds"], {"extraction": 10, "comparison": 70}, "reading it changes nothing")
        self.assertAlmostEqual(d["estimated_comparison"], 20 / 3600)

    def test_running_warehouse_has_no_minimum(self):
        m = Meter(rate_per_hour=3.6, was_running=True, minimum_seconds=60, idle_seconds=60, unit="credits")
        m.add("comparison", 10)
        self.assertAlmostEqual(m.estimate(), 3.6 * 70 / 3600)
        self.assertIn("upper bound", m.to_dict()["how"])

    def test_seconds_within_a_budget(self):
        m = Meter(rate_per_hour=3600.0, was_running=False, minimum_seconds=60, idle_seconds=60, unit="credits")
        m.add("extraction", 30)
        # Comparisons cost nothing until the 60-second minimum is used up,
        # then 1 credit a second.
        self.assertAlmostEqual(m.seconds_within(budget=10, cap=120), 40, places=3)
        self.assertEqual(m.seconds_within(budget=10_000, cap=120), 120)
        m.add("comparison", 100)
        self.assertEqual(m.seconds_within(budget=10, cap=120), 0.0)
        self.assertIsNone(Meter(None, False, 60, 60, "DBUs").seconds_within(1, 10))

    def test_unknown_rate(self):
        m = Meter(None, False, 60, 60, "DBUs")
        m.add("extraction", 5)
        self.assertIsNone(m.estimate())
        self.assertIsNone(m.comparison_cost())


if __name__ == "__main__":
    unittest.main()
