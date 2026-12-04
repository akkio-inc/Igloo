import contextlib
import io
import json
import os
import pathlib
import sys
import tempfile
import threading
import types
import unittest
from unittest import mock

import estimates


class _FakeCur:
    def __init__(self, conn):
        self.conn = conn
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        if "duckdb_memory()" in sql:
            self._rows = [(1024,)]
        elif "current_setting('threads')" in sql:
            self._rows = [(4,)]
        elif "information_schema.tables" in sql:
            self._rows = []
        elif sql.startswith("EXPLAIN (FORMAT JSON)"):
            self._rows = [("plan", "{}")]
        elif sql.startswith("EXPLAIN (ANALYZE, FORMAT JSON)"):
            raise RuntimeError("query timed out")
        else:
            self._rows = []

    def fetchone(self):
        return self._rows[0]

    def fetchall(self):
        return self._rows


class _FakeConn:
    def cursor(self):
        return _FakeCur(self)


class SamplerCleanupTest(unittest.TestCase):
    def test_failed_query_stops_sampler_threads(self):
        created = []
        orig_sampler = estimates.Sampler

        class TrackingSampler(orig_sampler):
            def __init__(self, conns):
                super().__init__(conns)
                created.append(self)

        fake_psycopg = types.SimpleNamespace(connect=lambda dsn, autocommit=True: _FakeConn())
        before_threads = set(threading.enumerate())
        with tempfile.TemporaryDirectory() as d:
            stmts_path = pathlib.Path(d, "stmts.jsonl")
            out_path = pathlib.Path(d, "out.jsonl")
            stmts_path.write_text(json.dumps({"name": "q1", "sql": "SELECT 1"}) + "\n")
            with mock.patch.dict(sys.modules, {"psycopg": fake_psycopg}), \
                    mock.patch.dict(os.environ, {"IGLOO_DSN": "postgresql://igloo"}), \
                    mock.patch.object(estimates, "Sampler", TrackingSampler), \
                    contextlib.redirect_stderr(io.StringIO()):
                estimates.main(["--suite", "file", "--statements", str(stmts_path),
                                "--schema", "s", "--out", str(out_path)])
            rec = json.loads(out_path.read_text().strip())
        self.assertEqual(rec["error"], "query timed out")
        self.assertEqual(len(created), 1)
        self.assertTrue(created[0].done.is_set(), "Sampler.stop() must run in finally on query failure")
        self.assertTrue(all(not t.is_alive() for t in created[0].threads))
        self.assertEqual(set(threading.enumerate()) - before_threads, set())


if __name__ == "__main__":
    unittest.main()
