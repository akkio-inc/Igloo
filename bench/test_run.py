import contextlib
import io
import json
import os
import pathlib
import sys
import tempfile
import types
import unittest
from unittest import mock

import run


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn

    def execute(self, sql, params=None):
        self.conn.log.append(sql)

    def fetchone(self):
        return (self.conn.result_cache,)

    def fetchall(self):
        return []

    def close(self):
        pass


class FakeConn:
    """An Igloo whose SHOW igloo_result_cache answers result_cache."""

    def __init__(self, result_cache):
        self.result_cache = result_cache
        self.log = []

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        pass


class IglooTest(unittest.TestCase):
    def run_igloo(self, result_cache):
        conn = FakeConn(result_cache)
        psycopg = types.SimpleNamespace(connect=lambda dsn, autocommit: conn)
        with tempfile.TemporaryDirectory() as d, mock.patch.dict(sys.modules, {"psycopg": psycopg}), \
                mock.patch.dict(os.environ, {"IGLOO_DSN": "postgresql://igloo"}), \
                mock.patch.object(sys, "argv", ["run.py", "--platform", "igloo", "--size", "c7g.4xlarge",
                                                "--scale", "1", "--runs", "1", "--out", f"{d}/out.json"]), \
                contextlib.redirect_stdout(io.StringIO()):
            run.main()
            return conn.log, json.loads(pathlib.Path(d, "out.json").read_text())

    def test_warm_results_keep_their_own_cardinality_and_fingerprint(self):
        with mock.patch.object(FakeCursor, "fetchall", side_effect=[[(1,)], [(2,), (3,)]] * 22):
            _, out = self.run_igloo("off")
        for q in out["queries"]:
            self.assertEqual((q["rows"], q["warm_rows"]), (1, [2]))
            self.assertNotEqual(q["fingerprint"], q["warm_fingerprints"][0])

    @mock.patch.dict(os.environ, {"SNOWFLAKE_WAREHOUSE": "BI_WH"})
    def test_snowflake_generation_uses_exact_warehouse(self):
        conn = mock.Mock()
        cursor = conn.cursor.return_value
        cursor.description = [("NAME",), ("GENERATION",)]
        cursor.fetchall.return_value = [("BI1WH", "2"), ("BI_WH", "1")]
        self.assertEqual(run.snowflake_generation(conn), 1)
        cursor.fetchall.return_value = [("BI1WH", "2")]
        self.assertIsNone(run.snowflake_generation(conn))
        self.assertEqual(cursor.close.call_count, 2)
        cursor.fetchall.return_value = [("BI_WH", None)]
        self.assertIsNone(run.snowflake_generation(conn))
        cursor.description.append(("RESOURCE_CONSTRAINT",))
        cursor.fetchall.return_value = [("BI_WH", None, "STANDARD_GEN_2")]
        self.assertEqual(run.snowflake_generation(conn), 2)

    def test_result_cache_off(self):
        log, out = self.run_igloo("off")
        self.assertEqual(log[:2], ["SET igloo_result_cache = off", "SHOW igloo_result_cache"])
        self.assertEqual(out["result_cache"], "off")
        self.assertEqual(len(out["queries"]), 22)

    def test_refuses_to_time_the_result_cache(self):
        with self.assertRaises(SystemExit):
            self.run_igloo("on")

    def test_unknown_suite_fails_before_connecting(self):
        argv = ["run.py", "--platform", "igloo", "--size", "c7g.4xlarge", "--scale", "1", "--suite", "missing"]
        with mock.patch.object(sys, "argv", argv), mock.patch.object(run, "connect") as connect, \
                contextlib.redirect_stderr(io.StringIO()) as errors, self.assertRaises(SystemExit) as exc:
            run.main()
        self.assertEqual(exc.exception.code, 2)
        self.assertIn("no SQL queries found", errors.getvalue())
        connect.assert_not_called()

    def test_failed_query_closes_cursor(self):
        conn = mock.Mock()
        cur = conn.cursor.return_value
        cur.execute.side_effect = RuntimeError("query failed")
        with self.assertRaisesRegex(RuntimeError, "query failed"):
            run.run_query(conn, "SELECT 1")
        cur.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
