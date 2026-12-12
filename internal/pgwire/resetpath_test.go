package pgwire

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
)

// TestResetSearchPathRestoresDefault checks that the SET and RESET that put
// the search path back to its default leave a session as it started, on
// the catalog's default schema with its views' schema next to it. DuckDB's
// own default is its own database with an empty path: an admin's
// unqualified CREATE SCHEMA landed there, and a non-admin's RESET was
// refused for making it the current database.
func TestResetSearchPathRestoresDefault(t *testing.T) {
	t.Parallel()
	env := newCatalogEnv(t)
	ctx := context.Background()
	admin := env.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, admin, "CREATE SCHEMA lake.sales")
	mustExec(t, admin, "CREATE USER wanda WITH PASSWORD 'wanda-password' ROLE writer")
	writer := connect(t, env.url("wanda", "wanda-password"), pgx.QueryExecModeSimpleProtocol)

	state := func(conn *pgx.Conn) string {
		t.Helper()
		var path, db, schema string
		err := conn.QueryRow(ctx, "SELECT current_setting('search_path')::VARCHAR, current_database(), current_schema()").
			Scan(&path, &db, &schema)
		if err != nil {
			t.Fatal(err)
		}
		return db + "." + schema + ", search_path " + path
	}
	start := state(writer)
	if got := state(admin); got != start {
		t.Fatalf("an admin's session starts at %s, a writer's at %s", got, start)
	}
	for name, conn := range map[string]*pgx.Conn{"admin": admin, "writer": writer} {
		for _, sql := range []string{
			"RESET search_path",
			"RESET SESSION search_path",
			"RESET schema",
			"SET search_path TO DEFAULT",
			"SET search_path = DEFAULT",
			"SET SESSION search_path TO DEFAULT",
			"SET schema TO DEFAULT",
		} {
			mustExec(t, conn, "SET search_path = 'lake.sales'")
			if _, err := conn.Exec(ctx, sql); err != nil {
				t.Errorf("%s: %s: %v", name, sql, err)
				continue
			}
			if got := state(conn); got != start {
				t.Errorf("%s: after %s the session is at %s, want %s as it started", name, sql, got, start)
			}
		}
	}

	// An unqualified name after the RESET means the catalog's default
	// schema, as it did when the session started.
	mustExec(t, admin, "SET search_path = 'lake.sales'")
	mustExec(t, admin, "RESET search_path")
	mustExec(t, admin, "CREATE SCHEMA after_reset")
	if n := count(t, admin, "SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'lake' AND schema_name = 'after_reset'"); n != 1 {
		t.Errorf("CREATE SCHEMA after RESET search_path made %d schemas in lake, want 1", n)
	}
}

func TestPreparedSearchPath(t *testing.T) {
	conn := startServer(t).admin(t, pgx.QueryExecModeCacheStatement)
	mustExec(t, conn, "CREATE SCHEMA first_schema")
	mustExec(t, conn, "CREATE SCHEMA second_schema")
	checkPreparedSearchPath(t, conn, "first_schema", "second_schema")
}

func checkPreparedSearchPath(t *testing.T, conn *pgx.Conn, first, second string) {
	t.Helper()
	ctx := context.Background()
	mustExec(t, conn, "CREATE TABLE "+first+".path_values AS SELECT 10 AS n")
	mustExec(t, conn, "CREATE TABLE "+second+".path_values AS SELECT 20 AS n")
	mustExec(t, conn, "SET search_path = '"+first+"'")
	const read = "SELECT max(n) FROM path_values"
	for name, sql := range map[string]string{"read_path": read, "write_path": "UPDATE path_values SET n=n+1"} {
		if _, err := conn.Prepare(ctx, name, sql); err != nil {
			t.Fatal(err)
		}
	}
	if n := count(t, conn, "read_path"); n != 10 {
		t.Fatalf("first read %d", n)
	}
	mustExec(t, conn, "write_path")
	if n := count(t, conn, "read_path"); n != 11 {
		t.Fatalf("first update %d", n)
	}
	mustExec(t, conn, "SET search_path = '"+second+"'")
	if n := count(t, conn, "read_path"); n != 20 {
		t.Fatalf("second read %d", n)
	}
	mustExec(t, conn, "write_path")
	for schema, want := range map[string]int64{first: 11, second: 21} {
		if n := count(t, conn, "SELECT n FROM "+schema+".path_values"); n != want {
			t.Errorf("%s got %d, want %d", schema, n, want)
		}
	}
	if n := count(t, conn, "read_path"); n != 21 {
		t.Fatalf("second update %d", n)
	}
}

func TestNamedRebindRejectsChangedMetadata(t *testing.T) {
	conn := startServer(t).admin(t, pgx.QueryExecModeExec)
	mustExec(t, conn, "CREATE SCHEMA a")
	mustExec(t, conn, "CREATE SCHEMA b")
	mustExec(t, conn, "CREATE TABLE a.t AS SELECT 1::DECIMAL(9,2) AS n")
	mustExec(t, conn, "CREATE TABLE b.t AS SELECT 2::DECIMAL(9,3) AS n")
	mustExec(t, conn, "SET search_path='a'")
	ctx := context.Background()
	if _, err := conn.Prepare(ctx, "read_n", "SELECT n FROM t"); err != nil {
		t.Fatal(err)
	}
	mustExec(t, conn, "BEGIN")
	mustExec(t, conn, "SET search_path='b'")
	if _, err := conn.Exec(ctx, "read_n"); pgCode(err) != "0A000" || conn.PgConn().TxStatus() != 'E' {
		t.Fatalf("rebind with new decimal scale: %v, status %c", err, conn.PgConn().TxStatus())
	}
	mustExec(t, conn, "ROLLBACK")
	mustExec(t, conn, "SET search_path='a'")
	mustExec(t, conn, "read_n")
}
