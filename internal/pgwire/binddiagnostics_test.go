package pgwire

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/akkio-inc/igloo/internal/auth"
	"github.com/akkio-inc/igloo/internal/federation"
)

// Inspect all the fields a PostgreSQL client receives, including hints and detail.
func bindResponse(t *testing.T, conn *pgx.Conn, sql, code string, hidden ...string) string {
	t.Helper()
	err := runQuery(conn, sql)
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || pg.Code != code {
		t.Fatalf("%s: want SQLSTATE %s, got %v", sql, code, err)
	}
	fields := strings.ToLower(fmt.Sprintf("%+v", *pg))
	for _, word := range hidden {
		if strings.Contains(fields, strings.ToLower(word)) {
			t.Errorf("%s: client received %q in %+v", sql, word, *pg)
		}
	}
	return pg.Message
}

func expectBindColumn(t *testing.T, conn *pgx.Conn, sql, column string) {
	t.Helper()
	msg := bindResponse(t, conn, sql, "42703")
	for _, want := range []string{"Binder Error", "Candidate bindings", column} {
		if !strings.Contains(msg, want) {
			t.Errorf("%s: client diagnostic %q is missing %q", sql, msg, want)
		}
	}
}

func TestBindDiagnosticsCatalog(t *testing.T) {
	t.Parallel()
	for name, mode := range modes {
		t.Run(name, func(t *testing.T) {
			cs := startCatalogServer(t)
			nora := cs.user(t, "nora", auth.RoleNone, mode)
			mustExec(t, cs.admin, "GRANT SELECT ON TABLE lake.public.orders TO nora")
			q := "SELECT * FROM lake.sales.quarterly"
			absent := bindResponse(t, nora, q, "42501", "Did you mean")
			mustExec(t, cs.admin, "CREATE TABLE lake.sales.quarterly (net_receipts INT)")
			if present := bindResponse(t, nora, q, "42501"); present != absent {
				t.Errorf("same name before and after creation: %q, %q", absent, present)
			}
			for _, q := range []string{
				"SELECT bogus FROM lake.sales.quarterly",
				"WITH q AS (SELECT bogus FROM sales.quarterly) SELECT * FROM q",
				"SELECT * FROM orders WHERE EXISTS (SELECT bogus FROM lake.sales.quarterly)",
				"SELECT bogus FROM lake.public.orders JOIN lake.sales.quarterly ON true",
			} {
				bindResponse(t, nora, q, "42501", "net_receipts", "Candidate bindings", "Did you mean")
			}
			// Check every named source before returning a failed outer bind.
			bindResponse(t, nora, "WITH q AS (SELECT * FROM lake.sales.quarterly) SELECT bogus FROM orders",
				"42501", "net_receipts", "Candidate bindings")
			mustExec(t, cs.admin, "CREATE VIEW memory.main.totals AS SELECT * FROM lake.sales.quarterly")
			bindResponse(t, nora, "SELECT bogus FROM totals", "42501", "net_receipts", "quarterly", "Candidate bindings")
			bindResponse(t, nora, "SELECT * FROM quarterly", "42P01", "sales", "Did you mean")
			mustExec(t, nora, "SET search_path = 'lake.sales'")
			bindResponse(t, nora, "SELECT bogus FROM quarterly", "42501", "net_receipts", "Candidate bindings")
			bindResponse(t, nora, "SELECT * FROM missing", "42501", "quarterly", "Did you mean")
			mustExec(t, nora, "SET search_path = 'lake.public,memory.main'")
			// A write grant makes metadata visible without granting SELECT.
			mustExec(t, cs.admin, "GRANT INSERT ON TABLE lake.sales.quarterly TO nora")
			bindResponse(t, nora, "SELECT bogus FROM lake.sales.quarterly", "42501", "net_receipts", "Candidate bindings")
			for _, q := range []string{
				"SELECT amoun FROM lake.public.orders",
				"SELECT amoun FROM lake.public.orders CROSS JOIN range(2)",
				"WITH quarterly AS (SELECT * FROM orders) SELECT amoun FROM quarterly",
			} {
				expectBindColumn(t, nora, q, "amount")
			}
			mustExec(t, cs.admin, "GRANT CREATE ON SCHEMA lake.public TO nora")
			snowflakeConn(t, nora)
			for _, input := range []string{
				"TABLE(SELECT bogus FROM lake.sales.quarterly)",
				"SYSTEM$QUERY_REFERENCE('WITH q AS (SELECT bogus FROM sales.quarterly) SELECT * FROM q')",
			} {
				bindResponse(t, nora, "CREATE IGLOO.ML.CLASSIFICATION forecast(INPUT_DATA => "+input+
					", TARGET_COLNAME => 'label')", "42501", "net_receipts", "Candidate bindings", "Did you mean")
			}
			// Exercise the same model-input path with read access.
			expectBindColumn(t, nora, "CREATE IGLOO.ML.CLASSIFICATION forecast(INPUT_DATA => TABLE(SELECT amoun FROM orders), "+
				"TARGET_COLNAME => 'label')", "amount")
		})
	}
}

type diagnosticConnections struct{}

func (diagnosticConnections) Generation() uint64 { return 1 }
func (diagnosticConnections) Catalogs() map[string]federation.Type {
	return map[string]federation.Type{"metrics": federation.Postgres}
}

func TestBindDiagnosticsConnection(t *testing.T) {
	t.Parallel()
	store := federation.NewMemoryStore()
	// A local DuckDB attachment stands in for the registered connection.
	fs := startFedServer(t, store, func(s *Server) { s.remotes = diagnosticConnections{} })
	if err := store.Create(context.Background(), federation.New("metrics", federation.Postgres)); err != nil {
		t.Fatal(err)
	}
	mustExec(t, fs.admin, "ATTACH ':memory:' AS metrics")
	mustExec(t, fs.admin, "CREATE SCHEMA metrics.billing")
	mustExec(t, fs.admin, "CREATE TABLE metrics.billing.invoices (invoice_amount INT)")
	q := "SELECT * FROM invoices"
	expectCode(t, fs.admin, q, "42P01", "Did you mean", "billing")
	for _, role := range []auth.Role{auth.RoleNone, auth.RoleReader} {
		t.Run(string(role), func(t *testing.T) {
			name := "user_" + string(role)
			conn := fs.user(t, name, role, pgx.QueryExecModeSimpleProtocol)
			mustExec(t, fs.admin, "GRANT SELECT ON SCHEMA lake.public TO "+name)
			bindResponse(t, conn, q, "42P01", "metrics", "billing", "Did you mean")
			column := "SELECT invoice_amoun FROM metrics.billing.invoices"
			bindResponse(t, conn, column, "42501", "invoice_amount", "Candidate bindings")
			bindResponse(t, conn, "SELECT * FROM metrics.billing.missing", "42501", "Did you mean")
			mustExec(t, fs.admin, "GRANT SELECT ON TABLE metrics.billing.invoices TO "+name)
			expectBindColumn(t, conn, column, "invoice_amount")
			mustExec(t, fs.admin, "REVOKE SELECT ON TABLE metrics.billing.invoices FROM "+name)
			bindResponse(t, conn, column, "42501", "invoice_amount", "Candidate bindings")
		})
	}
}

func TestBindDiagnosticsWithoutCatalog(t *testing.T) {
	t.Parallel()
	ts := startServer(t)
	admin := ts.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, admin, "CREATE TABLE totals (net_receipts INT)")
	mustExec(t, admin, "CREATE USER nora WITH PASSWORD 'nora-password' ROLE none")
	nora := connect(t, ts.url("nora", "nora-password"), pgx.QueryExecModeSimpleProtocol)
	bindResponse(t, nora, "SELECT bogus FROM totals", "42501", "net_receipts", "Candidate bindings")
}

func TestBindDiagnosticsCleanRoom(t *testing.T) {
	t.Parallel()
	rs := startRoomServer(t)
	rs.setUp(t)
	q := "SELECT * FROM crm"
	expectCode(t, rs.admin, q, "42P01", "Did you mean", "marts")
	bindResponse(t, rs.rita, q, "42P01", "marts", "Did you mean")
	bindResponse(t, rs.rita, "SELECT bogus FROM lake.marts.crm", "42501", "email", "segment", "Candidate bindings")
	expectBindColumn(t, rs.ana, "SELECT segmen FROM lake.marts.crm", "segment")
}
