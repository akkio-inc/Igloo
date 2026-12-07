package pgwire

import (
	"context"

	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/akkio-inc/igloo/internal/auth"
	"github.com/akkio-inc/igloo/internal/federation"
	"github.com/akkio-inc/igloo/internal/policy"
)

func TestRawMetadataSources(t *testing.T) {
	t.Parallel()
	cs := startCatalogServer(t)
	user := cs.user(t, "nora", auth.RoleNone, pgx.QueryExecModeCacheStatement)
	mustExec(t, cs.admin, "GRANT SELECT ON TABLE lake.public.orders TO nora")
	mustExec(t, cs.admin, "CREATE VIEW memory.main.catalog_rows AS SELECT table_name FROM system.main.duckdb_tables()")
	mustExec(t, cs.admin, "CREATE MACRO memory.main.catalog_names() AS TABLE SELECT table_name FROM memory.main.catalog_rows")
	for _, q := range []string{
		"SELECT * FROM duckdb_tables()", "SELECT * FROM system.main.duckdb_columns()",
		"SELECT * FROM duckdb_constraints()", "SELECT * FROM duckdb_schemas()", "SELECT * FROM duckdb_dependencies()",
		"SELECT * FROM duckdb_indexes()", "SELECT * FROM duckdb_views()", "SELECT * FROM pragma_metadata_info()",
		"SELECT * FROM system.main.sqlite_master", "SELECT * FROM lake.main.duckdb_tables",
		"SELECT * FROM memory.main.catalog_rows", "SELECT * FROM memory.main.catalog_names()",
		"SELECT table_name FROM information_schema.tables UNION ALL SELECT * FROM memory.main.catalog_names()",
		"SELECT table_name FROM system.main.duckdb_tables() WHERE system.main.igloo_metadata_visible(database_name,schema_name,table_name)",
		"SELECT * FROM pragma_show('lake.sales.leads')", "SELECT * FROM pragma_table_info('lake.sales.leads')",
		"SELECT * FROM pragma_table_info(concat('lake.sales.', 'leads'))", "DESCRIBE lake.sales.leads", "SUMMARIZE lake.sales.leads",
	} {
		expectRefused(t, user, q, "42501", "Candidate bindings", "Did you mean")
	}
	if _, err := user.Exec(context.Background(), "SELECT name FROM pragma_table_info($1)", "lake.sales.leads"); pgCode(err) != "42501" {
		t.Fatalf("bound metadata target: want permission denied, got %v", err)
	}
	for _, q := range []string{
		"SELECT name FROM system.main.pragma_table_info('lake.public.orders') ORDER BY cid",
		"SELECT column_name FROM (DESCRIBE lake.public.orders) ORDER BY column_name DESC",
		"SELECT column_name FROM (SUMMARIZE lake.public.orders) ORDER BY column_name DESC",
	} {
		expectRows(t, user, q, "id", "amount")
	}
	expectRows(t, user, "SELECT column_name FROM (DESCRIBE SELECT relname FROM pg_catalog.pg_class)", "relname")
	expectRows(t, user, "SELECT column_name FROM (SUMMARIZE SELECT relname FROM pg_catalog.pg_class)", "relname")
	expectRows(t, user, "SELECT name FROM pragma_table_info('temp.main.pg_class') WHERE name = 'relname'", "relname")
	expectRows(t, user, "SELECT column_name FROM pragma_show('lake.public.orders') ORDER BY column_name DESC", "id", "amount")
	expectRows(t, cs.admin, "SELECT table_name FROM system.main.duckdb_tables() WHERE database_name='lake' AND schema_name='sales'", "leads")
}

type metadataConnections struct{}

func (metadataConnections) Catalogs() map[string]federation.Type {
	return map[string]federation.Type{"metrics": federation.Postgres}
}
func (metadataConnections) Generation() uint64 { return 1 }

func TestRawMetadataConnectionTarget(t *testing.T) {
	t.Parallel()
	store := federation.NewMemoryStore()
	fs := startFedServer(t, store, func(s *Server) { s.remotes = metadataConnections{} })
	if err := store.Create(context.Background(), federation.New("metrics", federation.Postgres)); err != nil {
		t.Fatal(err)
	}
	mustExec(t, fs.admin, "ATTACH ':memory:' AS metrics")
	mustExec(t, fs.admin, "CREATE SCHEMA metrics.alpha")
	mustExec(t, fs.admin, "CREATE TABLE metrics.alpha.samples (reading INTEGER)")
	// A stored definition cannot defer the choice of relation to execution.
	expectDenied(t, fs.admin, "CREATE MACRO memory.main.named_rows(src) AS TABLE FROM query_table(coalesce(src, 'lake.public.audiences'))")
	mustExec(t, fs.admin, "CREATE MACRO memory.main.named_rows(min_id) AS TABLE SELECT * FROM query_table('lake.public.audiences') WHERE customer_id >= min_id")
	reader := fs.user(t, "reader1", auth.RoleReader, pgx.QueryExecModeCacheStatement)
	if _, err := reader.Exec(context.Background(), "SELECT count(*) FROM memory.main.named_rows($1)", 1); pgCode(err) != "42501" {
		t.Fatalf("parameterized table macro: want permission denied, got %v", err)
	}
	const describe = "SELECT name FROM pragma_table_info('metrics.alpha.samples')"
	expectRefused(t, reader, describe, "42501", "reading")
	expectRefused(t, reader, "DESCRIBE metrics.alpha.samples", "42501", "reading")
	expectRefused(t, reader, "PRAGMA table_info('metrics.alpha.samples')", "42501", "reading")
	expectRefused(t, reader, "SELECT * FROM system.main.duckdb_columns()", "42501", "reading")
	mustExec(t, fs.admin, "GRANT SELECT ON TABLE metrics.alpha.samples TO reader1")
	expectRows(t, reader, describe, "reading")
	expectAllowed(t, reader, "PRAGMA table_info('metrics.alpha.samples')")
	expectRows(t, reader, "SELECT column_name FROM (DESCRIBE metrics.alpha.samples)", "reading")
	expectRows(t, reader, "SELECT column_name FROM information_schema.columns WHERE table_catalog='metrics' AND table_name='samples'", "reading")
	mustExec(t, fs.admin, "REVOKE SELECT ON TABLE metrics.alpha.samples FROM reader1")
	expectRefused(t, reader, describe, "42501", "reading")
}

func TestRawMetadataCompatibilityDefinition(t *testing.T) {
	t.Parallel()
	cs := startCatalogServer(t)
	editor := cs.user(t, "editor1", auth.RoleWriter, pgx.QueryExecModeCacheStatement)
	// Even a definition with a visibility predicate is caller-owned when
	// it replaces a session view. Only the installed definition is trusted.
	mustExec(t, editor, `CREATE OR REPLACE TEMP VIEW pg_tables AS SELECT table_name AS tablename
		FROM system.main.duckdb_tables() WHERE system.main.igloo_metadata_visible(database_name, schema_name, table_name)`)
	mustExec(t, cs.admin, "ALTER USER editor1 ROLE none")
	expectRefused(t, editor, "SELECT tablename FROM temp.main.pg_tables UNION ALL SELECT viewname FROM pg_views",
		"42501", "Candidate bindings")
	mustExec(t, editor, "DISCARD TEMP")
	expectRows(t, editor, "SELECT tablename FROM pg_tables WHERE tablename = 'orders'")
}

func TestRawMetadataPreparedVisibility(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := policy.NewMemoryStore()
	cs := startCatalogServer(t, func(o *Options) { o.Policies = store })
	const query = "SELECT name FROM pragma_table_info('lake.public.orders') ORDER BY cid"
	nora := cs.user(t, "nora", auth.RoleAdmin, pgx.QueryExecModeCacheStatement)
	expectRows(t, nora, query, "id", "amount")
	mustExec(t, cs.admin, "ALTER USER nora ROLE none")
	expectRefused(t, nora, query, "42501", "amount")

	reader := cs.user(t, "reader1", auth.RoleReader, pgx.QueryExecModeCacheStatement)
	expectRows(t, reader, query, "id", "amount")
	if err := store.Update(ctx, func(c *policy.Catalog) error {
		return c.SetConfinements("alpha", []policy.Confinement{{Room: "alpha", Schema: "public", Table: "orders", Users: []string{"owner1"}}})
	}); err != nil {
		t.Fatal(err)
	}
	if err := cs.srv.gov.reload(ctx); err != nil {
		t.Fatal(err)
	}
	expectRefused(t, reader, query, "42501", "amount")
	expectRefused(t, reader, query, "42501", "amount")
}
