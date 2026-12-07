package pgwire

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/akkio-inc/igloo/internal/auth"
	"github.com/akkio-inc/igloo/internal/policy"
)

const rawOrderCount = "SELECT count(*) FROM system.main.duckdb_tables() WHERE database_name='lake' AND schema_name='public' AND table_name='orders'"
const visibleOrderCount = "SELECT count(*) FROM information_schema.tables WHERE table_catalog='lake' AND table_schema='public' AND table_name='orders'"

func prepareOrderCounts(t *testing.T, conn *pgx.Conn) {
	t.Helper()
	for name, sql := range map[string]string{"raw": rawOrderCount, "visible": visibleOrderCount} {
		if _, err := conn.PgConn().Prepare(context.Background(), name, sql, nil); err != nil {
			t.Fatal(err)
		}
		checkPreparedCount(t, conn, name, "1")
	}
}

// Execute the named server statement directly so the client cannot silently
// replace a stale statement with a new Parse. Results use the text format.
func checkPreparedCount(t *testing.T, conn *pgx.Conn, name, want string) {
	t.Helper()
	result := conn.PgConn().ExecPrepared(context.Background(), name, nil, nil, nil).Read()
	if result.Err != nil || len(result.Rows) != 1 || len(result.Rows[0]) != 1 || string(result.Rows[0][0]) != want {
		t.Fatalf("execute %s: want count %s, got %q, %v", name, want, result.Rows, result.Err)
	}
}

func checkPreparedDenied(t *testing.T, conn *pgx.Conn, name string) {
	t.Helper()
	result := conn.PgConn().ExecPrepared(context.Background(), name, nil, nil, nil).Read()
	if pgCode(result.Err) != "42501" || len(result.Rows) != 0 {
		t.Fatalf("execute %s: want permission denied and no rows, got %q, %v", name, result.Rows, result.Err)
	}
}

func TestPreparedMetadataConfinement(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	policies := policy.NewMemoryStore()
	cs := startCatalogServer(t, func(o *Options) { o.Policies = policies })
	reader := cs.user(t, "nora", auth.RoleReader, pgx.QueryExecModeCacheStatement)
	prepareOrderCounts(t, reader)

	// Load the policy as a replica observing another replica's clean room
	// would. Local clean-room DDL also invalidates the catalog, which would
	// hide a missed policy-only recheck.
	setConfinements := func(entries ...policy.Confinement) {
		t.Helper()
		if err := policies.Update(ctx, func(c *policy.Catalog) error { return c.SetConfinements("alpha", entries) }); err != nil {
			t.Fatal(err)
		}
		if err := cs.srv.gov.reload(ctx); err != nil {
			t.Fatal(err)
		}
	}
	setConfinements(policy.Confinement{Room: "alpha", Schema: "public", Table: "orders", Users: []string{"owner"}})
	checkPreparedDenied(t, reader, "raw")
	checkPreparedCount(t, reader, "visible", "0")
	checkPreparedDenied(t, reader, "raw")
	setConfinements()
	checkPreparedCount(t, reader, "raw", "1")
	checkPreparedCount(t, reader, "visible", "1")
}

func TestPreparedMetadataDemotion(t *testing.T) {
	t.Parallel()
	for _, role := range []auth.Role{auth.RoleAdmin, auth.RoleReader} {
		t.Run(string(role), func(t *testing.T) {
			ctx := context.Background()
			cs := startCatalogServer(t)
			conn := cs.user(t, "nora", role, pgx.QueryExecModeCacheStatement)
			mustExec(t, cs.admin, "GRANT SELECT ON TABLE lake.public.orders TO nora")
			prepareOrderCounts(t, conn)
			mustExec(t, cs.admin, "ALTER USER nora ROLE none")
			checkPreparedDenied(t, conn, "raw")
			checkPreparedDenied(t, conn, "visible")
			checkPreparedDenied(t, conn, "raw")

			if _, err := conn.PgConn().Prepare(ctx, "raw_again", rawOrderCount, nil); pgCode(err) != "42501" {
				t.Fatalf("prepare raw metadata after demotion: want permission denied, got %v", err)
			}
			if _, err := conn.PgConn().Prepare(ctx, "visible_again", visibleOrderCount, nil); err != nil {
				t.Fatal(err)
			}
			checkPreparedCount(t, conn, "visible_again", "1")
		})
	}
}
