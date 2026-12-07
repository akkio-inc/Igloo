package pgwire

import (
	"context"
	"os"
	"testing"

	"github.com/duckdb/duckdb-go/v2"
	"github.com/jackc/pgx/v5"

	"github.com/akkio-inc/igloo/internal/auth"
)

// Each iteration sends a new simple-protocol query over the wire and reads
// its one-row result. The login, grant and warm-up are outside the timer.
func BenchmarkNoneRoleSimpleQuery(b *testing.B) {
	cs := startCatalogServer(b)
	mustExec(b, cs.admin, "CREATE USER nora WITH PASSWORD 'nora-password' ROLE none")
	mustExec(b, cs.admin, "GRANT SELECT ON TABLE lake.public.orders TO nora")
	conn := connect(b, cs.url("nora", "nora-password"), pgx.QueryExecModeSimpleProtocol)
	for _, tc := range []struct {
		name, query string
		want        int
	}{
		{"literal", "SELECT 1", 1},
		{"granted", "SELECT id FROM lake.public.orders WHERE id = 1", 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			read := func() {
				var got int
				if err := conn.QueryRow(context.Background(), tc.query).Scan(&got); err != nil || got != tc.want {
					b.Fatalf("got %d, %v; want %d", got, err, tc.want)
				}
			}
			read()
			for b.Loop() {
				read()
			}
		})
	}
}

func TestNoneRoleReadCacheExtensionLoad(t *testing.T) {
	dir := os.Getenv("IGLOO_TEST_EXTENSION_DIR")
	if dir == "" {
		t.Skip("IGLOO_TEST_EXTENSION_DIR not set")
	}
	ctx := context.Background()
	c, err := duckdb.NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close() //nolint:errcheck
	db, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close() //nolint:errcheck
	sess := &session{conn: db.(*duckdb.Conn)}
	for _, sql := range []string{"SET autoinstall_known_extensions = false", "SET extension_directory = " + quoteLiteral(dir)} {
		if err := sess.exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	s := &Server{}
	before, err := s.tableFunctions(ctx, sess)
	if err != nil {
		t.Fatal(err)
	}
	if before["st_drivers"] {
		t.Fatal("spatial was already loaded")
	}
	// A load outside the SQL handler also changes what functions exist.
	if err := sess.exec(ctx, "LOAD spatial"); err != nil {
		t.Fatal(err)
	}
	after, err := s.tableFunctions(ctx, sess)
	if err != nil || !after["st_drivers"] {
		t.Fatalf("missing spatial table function after LOAD: %v", err)
	}
	if before["st_drivers"] {
		t.Fatal("refresh mutated the previous snapshot")
	}
}

func TestNoneRoleReadCacheLiteral(t *testing.T) {
	for _, sql := range []string{"SELECT 1", "  select 23 ;\n"} {
		if !integerSelect.MatchString(sql) {
			t.Errorf("expected literal fast path for %q", sql)
		}
	}
	for _, sql := range []string{"SELECT $1", "SELECT 1 FROM t", "SELECT 1 WHERE false", "SELECT 1; SELECT 2", "SELECT n()"} {
		if integerSelect.MatchString(sql) {
			t.Errorf("expected full grant check for %q", sql)
		}
	}
}

func TestNoneRoleReadCacheChanges(t *testing.T) {
	t.Parallel()
	cs := startCatalogServer(t)
	conn := cs.user(t, "nora", auth.RoleNone, pgx.QueryExecModeSimpleProtocol)
	const granted = "SELECT id FROM lake.public.orders WHERE id = 2"
	mustExec(t, cs.admin, "GRANT SELECT ON TABLE lake.public.orders TO nora")
	expectRows(t, conn, granted, "2")
	expectRows(t, conn, granted, "2")
	mustExec(t, cs.admin, "REVOKE SELECT ON TABLE lake.public.orders FROM nora")
	expectDenied(t, conn, granted)
	mustExec(t, cs.admin, "GRANT SELECT ON TABLE lake.public.orders TO nora")

	const view = "SELECT id FROM memory.main.visible_orders ORDER BY id"
	mustExec(t, cs.admin, "CREATE VIEW memory.main.visible_orders AS SELECT id FROM lake.public.orders")
	expectRows(t, conn, view, "1", "2")
	expectRows(t, conn, view, "1", "2")
	mustExec(t, cs.admin, "CREATE OR REPLACE VIEW memory.main.visible_orders AS SELECT id FROM lake.sales.leads")
	expectDenied(t, conn, view)

	const relative = "SELECT id FROM orders ORDER BY id"
	mustExec(t, cs.admin, "CREATE TABLE lake.sales.orders AS SELECT 3 AS id")
	expectRows(t, conn, relative, "1", "2")
	mustExec(t, conn, "SET search_path = 'lake.sales,memory.main'")
	expectDenied(t, conn, relative)
	mustExec(t, conn, "SET search_path = 'lake.public,memory.main'")
	expectRows(t, conn, relative, "1", "2")

	expectRows(t, conn, granted, "2")
	expectRows(t, conn, granted, "2")
	mustExec(t, cs.admin, "CREATE ROW ACCESS POLICY first_order AS (n INTEGER) RETURNS BOOLEAN -> n = 1")
	mustExec(t, cs.admin, "ALTER TABLE lake.public.orders ADD ROW ACCESS POLICY first_order ON (id)")
	expectRows(t, conn, granted)
	expectRows(t, conn, granted)
}

func TestNoneRoleReadCacheTemporaryTable(t *testing.T) {
	t.Parallel()
	cs := startCatalogServer(t)
	conn := cs.user(t, "nora", auth.RoleWriter, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, conn, "CREATE TEMP TABLE working_orders AS SELECT 7 AS id")
	mustExec(t, cs.admin, "ALTER USER nora ROLE none")
	const query = "SELECT id FROM working_orders"
	expectRows(t, conn, query, "7")
	expectRows(t, conn, query, "7")
	mustExec(t, cs.admin, "CREATE TABLE lake.public.working_orders AS SELECT 9 AS id")
	mustExec(t, conn, "DISCARD TEMP")
	expectDenied(t, conn, query)
}

func TestNoneRoleReadCacheFunctions(t *testing.T) {
	t.Parallel()
	cs := startCatalogServer(t)
	ctx := context.Background()
	// Embedded sessions follow the wire session setup, and also allow inspecting
	// exactly what the function list contains without exposing it through SQL.
	open := func() *EmbeddedSession {
		es, err := cs.srv.OpenEmbedded(ctx, auth.User{Name: "igloo", Role: auth.RoleAdmin}, "test")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = es.Close() })
		return es
	}
	first, second := open(), open()
	check := func(es *EmbeddedSession, name string, want bool) {
		t.Helper()
		m, err := cs.srv.tableFunctions(ctx, es.sess)
		if err != nil || m[name] != want {
			t.Fatalf("%s listed = %t, want %t: %v", name, m[name], want, err)
		}
	}
	check(first, "range", true)
	base := cs.srv.tableFns.Load()
	binds := second.sess.binds.Load()
	check(second, "range", true)
	if base == nil || cs.srv.tableFns.Load() != base || second.sess.binds.Load() != binds {
		t.Fatal("clean session did not reuse the function list without a DuckDB bind")
	}
	mustExec(t, cs.admin, "BEGIN")
	mustExec(t, cs.admin, "CREATE MACRO memory.main.shared_rows() AS TABLE SELECT 1 AS id")
	check(second, "shared_rows", false)
	mustExec(t, cs.admin, "COMMIT")
	check(second, "shared_rows", true)
	mustExec(t, cs.admin, "DROP MACRO TABLE memory.main.shared_rows")
	check(second, "shared_rows", false)

	run := func(query string) {
		t.Helper()
		if err := first.Run(ctx, query, &collected{}); err != nil {
			t.Fatal(err)
		}
	}
	run("CREATE TEMP MACRO private_rows() AS TABLE SELECT 1 AS id")
	check(first, "private_rows", true)
	private := first.sess.tableFns
	check(first, "private_rows", true)
	if private == nil || first.sess.tableFns != private {
		t.Fatal("session did not reuse its private function list")
	}
	check(second, "private_rows", false)
	run("DROP MACRO TABLE private_rows")
	check(first, "private_rows", false)
	run("BEGIN")
	run("CREATE TEMP MACRO private_rows() AS TABLE SELECT 2 AS id")
	check(first, "private_rows", true)
	check(second, "private_rows", false)
	run("ROLLBACK")
	check(first, "private_rows", false)
}

func TestNoneRoleReadCacheSyntax(t *testing.T) {
	t.Parallel()
	cs := startCatalogServer(t)
	ctx := context.Background()
	es, err := cs.srv.OpenEmbedded(ctx, auth.User{Name: "igloo", Role: auth.RoleAdmin}, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer es.Close() //nolint:errcheck
	r, err := cs.srv.newResolver(ctx, es.sess)
	if err != nil {
		t.Fatal(err)
	}
	parse := func(sql string, wantBind bool) {
		t.Helper()
		before := es.sess.binds.Load()
		if _, err := r.readSyntax(sql); err != nil {
			t.Fatal(err)
		}
		if bound := before != es.sess.binds.Load(); bound != wantBind {
			t.Errorf("%q bound a statement = %t, want %t", sql, bound, wantBind)
		}
	}
	const query = "SELECT id FROM orders WHERE id = 1"
	parse(query, true)
	parse(query, false)
	if err := es.Run(ctx, "SET search_path = 'lake.public'", &collected{}); err != nil {
		t.Fatal(err)
	}
	parse(query, true)
	for range 2 {
		parse("SELECT * FROM range($1)", true)
	}
}
