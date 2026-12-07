package pgwire

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/akkio-inc/igloo/internal/auth"
)

type readCacheExternal struct {
	fakeExternal
	present atomic.Bool
}

func (e *readCacheExternal) IsExternal(schema, table string) (int, bool) {
	return 1, e.present.Load() && schema == "public" && table == "orders"
}

func TestNoneRoleDirectReadPreparation(t *testing.T) {
	t.Parallel()
	external := &readCacheExternal{}
	cs := startCatalogServer(t, func(o *Options) { o.external = external })
	mustExec(t, cs.admin, "CREATE USER nora WITH PASSWORD 'nora-password' ROLE none")
	mustExec(t, cs.admin, "GRANT SELECT ON SCHEMA lake.public TO nora")
	user := auth.User{Name: "nora", Role: auth.RoleNone}
	conn := connect(t, cs.url("nora", "nora-password"), pgx.QueryExecModeSimpleProtocol)
	cs.srv.sessions.mu.Lock()
	sess := cs.srv.sessions.byPID[int32(conn.PgConn().PID())]
	cs.srv.sessions.mu.Unlock()
	if sess == nil {
		t.Fatal("missing wire session")
	}
	ctx := context.WithValue(context.Background(), sessionKey{}, sess)
	const query = "SELECT id FROM lake.public.orders WHERE id = 1"
	prepare := func(wantChecks bool) {
		t.Helper()
		st, err := cs.srv.prepareStatement(ctx, sess, user, query, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer st.close()
		if st.access == nil || st.access.ranStatements != wantChecks {
			t.Fatalf("grant analysis ran SQL = %t, want %t", st.access != nil && st.access.ranStatements, wantChecks)
		}
	}
	prepare(true)
	prepare(false)
	mustExec(t, cs.admin, "ALTER TABLE lake.public.orders OWNER TO nora")
	prepare(true)
	prepare(false)
	mustExec(t, conn, "SET search_path = 'lake.sales,memory.main'")
	prepare(true)
	prepare(false)
	// External catalogs refresh independently of the local DDL generations.
	external.present.Store(true)
	prepare(true)
	prepare(true)
	external.present.Store(false)
	mustExec(t, cs.admin, "CREATE VIEW memory.main.daily AS SELECT 1 AS n")
	prepare(true)
	prepare(false)
	mustExec(t, cs.admin, "DROP TABLE lake.public.orders")
	mustExec(t, cs.admin, "CREATE VIEW lake.public.orders AS SELECT id FROM lake.sales.leads")
	if _, err := conn.Exec(ctx, query); pgCode(err) != "42501" {
		t.Fatalf("query after replacement with a view: %v", err)
	}
}
