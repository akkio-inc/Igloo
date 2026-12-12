import sys
import types
import unittest
from unittest import mock

from migrate.igloo import Igloo, _strip_trailing_semicolon


class _Col:
    def __init__(self, name):
        self.name = name


class _FakeCursor:
    def __init__(self, conn, rows_by_query=None):
        self.conn = conn
        self.rows_by_query = rows_by_query or {}
        self.description = None
        self.rowcount = 0
        self._rows = []
        self._pos = 0
        self.fetched = 0
        self.fetchall_called = False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql):
        self.conn.log.append(sql)
        if self.conn.fail_on and self.conn.fail_on in sql:
            raise RuntimeError(f"failed: {sql}")
        if sql in self.rows_by_query:
            cols, rows = self.rows_by_query[sql]
            self.description = [_Col(c) for c in cols]
            self._rows = list(rows)
            self._pos = 0
        elif sql.startswith("SELECT count(*)"):
            self.description = [_Col("count")]
            self._rows = [(42,)]
            self._pos = 0
        else:
            self.description = None
            self._rows = []
            self._pos = 0

    def fetchone(self):
        if self._pos >= len(self._rows):
            return None
        row = self._rows[self._pos]
        self._pos += 1
        self.fetched += 1
        return row

    def fetchmany(self, size):
        chunk = self._rows[self._pos:self._pos + size]
        self._pos += len(chunk)
        self.fetched += len(chunk)
        return chunk

    def fetchall(self):
        self.fetchall_called = True
        raise AssertionError("Igloo.run must use capped fetchmany, not unbounded fetchall")


class _FakeConn:
    def __init__(self, rows_by_query=None, fail_on=None):
        self.rows_by_query = rows_by_query or {}
        self.fail_on = fail_on
        self.log = []
        self.closed = False
        self.broken = False
        self.cursors = []

    def execute(self, sql):
        self.log.append(sql)
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError(f"failed: {sql}")

    def cursor(self):
        cur = _FakeCursor(self, self.rows_by_query)
        self.cursors.append(cur)
        return cur

    def close(self):
        self.closed = True

    def cancel_safe(self):
        pass


class IglooTest(unittest.TestCase):
    def test_tables_on_custom_catalog_with_no_managed_tables(self):
        conn = mock.Mock()
        managed = mock.Mock()
        managed.fetchall.return_value = []
        current = mock.Mock()
        current.fetchone.return_value = ("warehouse",)
        visible = mock.Mock()
        visible.fetchall.return_value = [("warehouse", "public", "view_a"), ("crm", "public", "customers")]

        def execute(sql):
            if "FROM igloo.tables" in sql:
                return managed
            if sql == "SELECT current_database()":
                return current
            if "FROM information_schema.tables" in sql:
                return visible
            self.fail(f"unexpected query: {sql}")

        conn.execute.side_effect = execute
        conn.closed = conn.broken = False
        ig = Igloo("host=localhost", timeout=30)
        ig.conns[None] = conn
        tables, lake = ig.tables()

        self.assertEqual(lake, "warehouse")
        self.assertEqual({t.name: t.kind for t in tables}, {"view_a": "mirrored", "customers": "connection"})

    def test_fetchmany_is_capped_at_max_rows_plus_one(self):
        rows = [(i,) for i in range(500)]
        source = "(\nSELECT x FROM big\n) AS igloo_migrate_q"
        conn = _FakeConn(rows_by_query={f"SELECT * FROM {source} LIMIT 6": (["x"], rows[:6]),
                                        f"SELECT * FROM {source} LIMIT 501": (["x"], rows),
                                        f"SELECT count(*) FROM {source}": (["count"], [(len(rows),)])})
        ig = Igloo("host=localhost", timeout=30)
        ig.conns[None] = conn

        # Exceeds max_rows=5: reads at most 6 rows, never calls fetchall(), aborts checksum.
        with mock.patch("migrate.igloo.time.perf_counter", side_effect=[0, 10, 12]):
            att = ig.run("SELECT x FROM big", "as written", search_path="lake.s", max_rows=5)
        self.assertTrue(att.ok)
        self.assertEqual(att.seconds, 2, "only the fallback count should be timed")
        self.assertIsNone(att.checksum)
        self.assertEqual(att.rows, len(rows))
        self.assertTrue(att.counted)
        self.assertEqual(att.columns, ["x"])
        self.assertFalse(conn.cursors[-1].fetchall_called)
        self.assertEqual(conn.cursors[-1].fetched, 7)  # six rows and one count

        # Within max_rows=500: computes full checksum and row count.
        att2 = ig.run("SELECT x FROM big", "as written", search_path="lake.s", max_rows=500)
        self.assertTrue(att2.ok)
        self.assertEqual(att2.rows, 500)
        self.assertIsNotNone(att2.checksum)

    def test_search_path_reset_and_single_quote_escaping(self):
        conn = _FakeConn(rows_by_query={"SELECT 1": (["a"], [(1,)])})
        ig = Igloo("host=localhost", timeout=30)
        ig.conns[None] = conn

        ig.run("SELECT 1", "as written", search_path="lake.o'brien", max_rows=10)
        ig.run("SELECT 1", "as written", search_path=None, max_rows=10)
        self.assertIn("SET search_path = 'lake.o''brien'", conn.log)
        self.assertIn("RESET search_path", conn.log)

    def test_strip_trailing_semicolon_with_comments(self):
        self.assertEqual(_strip_trailing_semicolon("SELECT 1; -- trailing comment\n"), "SELECT 1")
        self.assertEqual(_strip_trailing_semicolon("SELECT 1; /* block */ -- line"), "SELECT 1")
        self.assertEqual(_strip_trailing_semicolon("SELECT 'a; -- b'; -- real"), "SELECT 'a; -- b'")
        self.assertEqual(_strip_trailing_semicolon("SELECT 1; // sf comment", "snowflake"), "SELECT 1")

        conn = _FakeConn()
        ig = Igloo("host=localhost", timeout=30)
        ig.conns[None] = conn
        att = ig.run("SELECT 1; -- trailing comment", "as written", search_path=None, max_rows=10, count_only=True)
        self.assertTrue(att.ok)
        self.assertTrue(att.counted)
        self.assertEqual(att.rows, 42)
        self.assertEqual(conn.log[-1], "SELECT count(*) FROM (\nSELECT 1\n) AS igloo_migrate_q")

    def test_native_dialect_closes_connection_on_init_failure(self):
        created = []

        def fake_connect(*args, **kwargs):
            c = _FakeConn(fail_on="SET sql_dialect")
            created.append(c)
            return c

        fake_psycopg = types.SimpleNamespace(connect=fake_connect)
        ig = Igloo("host=localhost", timeout=30)
        with mock.patch.dict(sys.modules, {"psycopg": fake_psycopg, "psycopg.types.json": mock.Mock()}):
            dialect, err = ig.native_dialect("snowflake")
        self.assertIsNone(dialect)
        self.assertIn("SET sql_dialect", err)
        self.assertEqual(len(created), 1)
        self.assertTrue(created[0].closed, "connection must be closed if SET sql_dialect fails")
        self.assertNotIn("snowflake", ig.conns)


if __name__ == "__main__":
    unittest.main()
