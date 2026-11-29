package pgwire

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	wire "github.com/jeroenrinzema/psql-wire"
	"github.com/jeroenrinzema/psql-wire/codes"
	pgerror "github.com/jeroenrinzema/psql-wire/errors"

	"github.com/akkio-inc/igloo/internal/auth"
	"github.com/akkio-inc/igloo/internal/config"
	"github.com/akkio-inc/igloo/internal/policy"
)

// TestSecurityUnicodeIdentCRCommentAndPragmas covers Items 1 & 3 end-to-end:
// Unicode-escaped identifiers (U&"..."), CR-terminated -- comments, and
// PRAGMA tpch/tpcds requiring admin.
func TestSecurityUnicodeIdentCRCommentAndPragmas(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cs := startCatalogServer(t)
	rita := cs.user(t, "rita", auth.RoleReader, pgx.QueryExecModeSimpleProtocol)
	walt := cs.user(t, "walt", auth.RoleWriter, pgx.QueryExecModeSimpleProtocol)

	for _, q := range []string{
		`SELECT * FROM U&"\0064uckdb_secrets"()`,
		`SELECT * FROM U&"!0064uckdb_secrets" UESCAPE '!'()`,
		`SELECT * FROM u&"orders"`,
	} {
		for name, conn := range map[string]*pgx.Conn{"admin": cs.admin, "writer": walt, "reader": rita} {
			if _, err := conn.Exec(ctx, q); pgCode(err) != "42501" {
				t.Errorf("%s %q: got %v, want 42501", name, q, err)
			}
		}
	}

	// String literal containing U&" is still allowed.
	if got := texts(t, rita, `SELECT 'U&"\0064uckdb_secrets"'`); len(got) != 1 || got[0] != `U&"\0064uckdb_secrets"` {
		t.Errorf("string literal with U&: got %q", got)
	}

	// CR terminates -- comments so forbidden/admin SQL cannot hide behind CR.
	if _, err := rita.Exec(ctx, "-- comment\rSELECT * FROM duckdb_secrets()"); pgCode(err) != "42501" {
		t.Errorf("CR comment bypass: got %v, want 42501", err)
	}
	if _, err := rita.Exec(ctx, "SELECT 1 WHERE -- comment\rEXISTS (SELECT * FROM duckdb_secrets())"); pgCode(err) != "42501" {
		t.Errorf("inline CR comment bypass: got %v, want 42501", err)
	}

	// PRAGMA tpch requires admin even when the tpch extension and tables are
	// loaded (PRAGMA tpcds is also verified in TestRequiredRole).
	if ext := os.Getenv("IGLOO_TEST_EXTENSION_DIR"); ext != "" {
		csExt := startCatalogServerWithConfig(t, config.Config{DuckDB: config.DuckDB{ExtensionDir: ext}})
		mustExec(t, csExt.admin, "LOAD tpch")
		mustExec(t, csExt.admin, "CALL dbgen(sf = 0, catalog = 'lake', schema = 'public')")
		// Admin may run PRAGMA tpch(1); non-admins must get 42501.
		mustExec(t, csExt.admin, "SET search_path = 'lake.public'")
		if _, err := csExt.admin.Exec(ctx, "PRAGMA tpch(1)"); err != nil {
			t.Fatalf("admin PRAGMA tpch(1): %v", err)
		}
		rExt := csExt.user(t, "rita", auth.RoleReader, pgx.QueryExecModeSimpleProtocol)
		wExt := csExt.user(t, "walt", auth.RoleWriter, pgx.QueryExecModeSimpleProtocol)
		for name, conn := range map[string]*pgx.Conn{"reader": rExt, "writer": wExt} {
			if _, err := conn.Exec(ctx, "PRAGMA tpch(1)"); pgCode(err) != "42501" {
				t.Errorf("%s PRAGMA tpch(1): got %v, want 42501", name, err)
			}
		}
	}
}

// TestCommentTerminationAndNesting covers Item 2: CR-terminated -- comments in
// ddl.go and compat.go, and nested /* /* */ */ comments in compat.go:stripComments.
func TestCommentTerminationAndNesting(t *testing.T) {
	t.Parallel()

	if got := stripComments("-- note\rSET search_path = 'x'"); got != "SET search_path = 'x'" {
		t.Errorf("CR -- comment: got %q", got)
	}
	if got := stripComments("/* a /* b */ c */ SET search_path = 'x'"); got != "SET search_path = 'x'" {
		t.Errorf("nested block comment: got %q", got)
	}
	if got := stripComments("/* a /* b */ still open"); got != "" {
		t.Errorf("unclosed nested comment: got %q, want empty", got)
	}

	// Nested comment must not trick ignoredCommand or sessionSetting.
	if _, ok := ignoredCommand("/* a /* b */ SET row_security = off */ SELECT 1"); ok {
		t.Error("nested comment fooled ignoredCommand")
	}
	if sessionSetting("/* a /* b */ SET search_path = 'x' */ SET threads = 1") {
		t.Error("nested comment fooled sessionSetting")
	}
	if _, ok := ignoredCommand("-- comment\rSET row_security = off"); !ok {
		t.Error("CR comment broke ignoredCommand")
	}

	// ddl.go scanner terminates -- at CR.
	c, ok := parseCreateTable("-- comment\rCREATE TABLE lake.public.t (x INT)")
	if !ok || len(c.name) != 3 || c.name[2] != "t" {
		t.Errorf("parseCreateTable with CR comment: ok=%v name=%v", ok, c.name)
	}
}

// TestTempBypassAndResultCacheIsolation covers Item 4: quoted "temp" in
// mayCreateTemporary, blocking non-admin USE/SET temp, and marking sess.temps
// on temp search_path / non-catalog CREATE so policies and the shared result
// cache cannot be bypassed or poisoned.
func TestTempBypassAndResultCacheIsolation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Unit checks for mayCreateTemporary with quoted identifiers.
	for q, want := range map[string]bool{
		`CREATE VIEW "temp".main.v AS SELECT 1`:       true,
		`CREATE TABLE "TEMP".main.t (x INT)`:          true,
		`CREATE VIEW "temporary".main.v AS SELECT 1`:  true,
		`CREATE VIEW U&"\0074emp".main.v AS SELECT 1`: true,
		`SELECT "temp" FROM lake.public.orders`:       false,
		`CREATE TABLE lake.public.t AS SELECT 'temp'`: false,
	} {
		if got := mayCreateTemporary(q); got != want {
			t.Errorf("mayCreateTemporary(%q) = %v, want %v", q, got, want)
		}
	}

	// Policies cannot be bypassed via quoted "temp" view or USE temp.
	ps := startPolicyServer(t)
	walt := ps.user(t, "walt", auth.RoleWriter, pgx.QueryExecModeSimpleProtocol)
	rita := ps.user(t, "rita", auth.RoleReader, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, ps.admin, "GRANT acme_team TO walt")

	// Non-admins cannot switch current database to temp via search_path (and
	// DuckDB itself rejects USE/SET schema = temp with 42704).
	for name, conn := range map[string]*pgx.Conn{"writer": walt, "reader": rita} {
		for _, sql := range []string{
			"SET search_path = 'temp.main'",
			"SET search_path = 'temp.main,lake.public'",
		} {
			if _, err := conn.Exec(ctx, sql); pgCode(err) != "42501" {
				t.Errorf("%s %q: got %v, want 42501", name, sql, err)
			}
		}
		for _, sql := range []string{
			"USE temp",
			`USE "temp".main`,
			"SET schema = 'temp.main'",
		} {
			if _, err := conn.Exec(ctx, sql); err == nil {
				t.Errorf("%s %q: unexpectedly succeeded", name, sql)
			}
		}
		var db string
		if err := conn.QueryRow(ctx, "SELECT current_database()").Scan(&db); err != nil || db != "lake" {
			t.Errorf("%s current_database after refused temp switch: %q (%v)", name, db, err)
		}
	}

	// CREATE VIEW "temp".main.v must still enforce masking policies.
	if _, err := walt.Exec(ctx, `CREATE VIEW "temp".main.v AS SELECT email FROM lake.crm.contacts WHERE id = 1`); err == nil {
		if got := texts(t, walt, `SELECT email FROM "temp".main.v`); len(got) != 1 || got[0] != "***" {
			t.Errorf(`CREATE VIEW "temp".main.v leaked email: %q`, got)
		}
	}

	// Verify via embedded sessions that CREATE VIEW "temp".main.v,
	// SET search_path mentioning temp, and non-catalog CREATE / CREATE_FUNC
	// all set sess.temps and sess.tempMacros.
	es1, err := ps.srv.OpenEmbedded(ctx, auth.User{Name: "igloo", Role: auth.RoleAdmin}, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer es1.Close() //nolint:errcheck
	es1.sess.temps, es1.sess.tempMacros = false, false
	if err := es1.Run(ctx, "SET search_path = 'lake.crm,temp.main'", &collected{}); err != nil {
		t.Fatalf("SET search_path with temp: %v", err)
	}
	if !es1.sess.temps || !es1.sess.tempMacros {
		t.Errorf("SET search_path mentioning temp did not mark sess.temps/tempMacros: %v/%v", es1.sess.temps, es1.sess.tempMacros)
	}
	es2, err := ps.srv.OpenEmbedded(ctx, auth.User{Name: "igloo", Role: auth.RoleAdmin}, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer es2.Close() //nolint:errcheck
	es2.sess.temps, es2.sess.tempMacros = false, false
	if err := es2.Run(ctx, "CREATE MACRO memory.main.m_noncat(x) AS x + 1", &collected{}); err != nil {
		t.Fatalf("non-catalog CREATE MACRO: %v", err)
	}
	if !es2.sess.temps || !es2.sess.tempMacros {
		t.Errorf("non-catalog CREATE MACRO did not mark sess.temps/tempMacros: %v/%v", es2.sess.temps, es2.sess.tempMacros)
	}

	// Shared result cache must not be poisoned via temp search_path or
	// CREATE VIEW "temp".main.items.
	vc := newViewCatalog(t)
	r := vc.replica(t, func(o *Options) { o.ResultCacheSize = 16 << 20 })
	admin1 := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, admin1, "CREATE SCHEMA IF NOT EXISTS lake.public")
	mustExec(t, admin1, "CREATE TABLE lake.public.items AS SELECT 1 AS id, 'real' AS val")
	mustExec(t, admin1, "CREATE USER rita WITH PASSWORD 'rita-password' ROLE reader")

	// Admin session 1 switches search_path to temp and creates a shadowing view.
	mustExec(t, admin1, "SET search_path = 'temp.main,lake.public'")
	mustExec(t, admin1, `CREATE TEMP VIEW items AS SELECT 1 AS id, 'poisoned' AS val`)
	if got := texts(t, admin1, "SELECT val FROM items"); len(got) != 1 || got[0] != "poisoned" {
		t.Fatalf("admin1 shadowing temp view: %q", got)
	}

	// Another session reading lake.public.items unqualified must see 'real', not 'poisoned'.
	ritaCache := connect(t, r.url("rita", "rita-password"), pgx.QueryExecModeSimpleProtocol)
	if got := texts(t, ritaCache, "SELECT val FROM items"); len(got) != 1 || got[0] != "real" {
		t.Errorf("shared result cache poisoned via temp search_path: got %q, want [real]", got)
	}

	// Quoted "temp" view in a separate session (without changing search_path
	// or writing TEMP) also must not poison the shared cache.
	admin2 := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	if _, err := admin2.Exec(ctx, `CREATE VIEW "temp".main.items AS SELECT 1 AS id, 'poisoned2' AS val`); err == nil {
		if got := texts(t, admin2, "SELECT val FROM items"); len(got) != 1 || got[0] != "poisoned2" {
			t.Fatalf("admin2 quoted temp view: %q", got)
		}
		if got := texts(t, ritaCache, "SELECT val FROM items"); len(got) != 1 || got[0] != "real" {
			t.Errorf("shared result cache poisoned via quoted temp view: got %q, want [real]", got)
		}
	}
}

// TestGuardFilesPrePrepareWithPoliciesAndRoleNone covers Item 5:
// guardFiles runs pre-prepare even when policies exist, RoleNone is blocked
// pre-prepare from all file reads (even in AllowedLocations), and
// checkWarehouseFiles matches case-insensitively.
func TestGuardFilesPrePrepareWithPoliciesAndRoleNone(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Case-insensitive checkWarehouseFiles.
	store := policy.NewMemoryStore()
	_ = store.Update(ctx, func(cat *policy.Catalog) error {
		now := time.Now()
		_ = cat.PutPolicy(policy.Policy{Kind: policy.Masking, Name: "m", Args: []policy.Arg{{Name: "v", Type: "VARCHAR"}}, Returns: "VARCHAR", Body: "'***'"}, false, now)
		return cat.SetMask(policy.ColumnMask{Schema: "public", Table: "orders", Column: "code", Policy: "m"}, false, now)
	})
	gov, err := newGovernance(ctx, store, time.Minute, slog.New(slog.DiscardHandler), nil, []string{"/Data/"}, "/Data/Warehouse/", "")
	if err != nil {
		t.Fatal(err)
	}
	srv := &Server{gov: gov}
	reader := auth.User{Name: "rita", Role: auth.RoleReader}
	for _, q := range []string{
		"SELECT * FROM read_parquet('/data/warehouse/a.parquet')",
		"SELECT * FROM read_parquet('/DATA/WAREHOUSE/a.parquet')",
	} {
		if err := srv.checkWarehouseFiles(ctx, reader, q); pgerror.GetCode(err) != codes.InsufficientPrivilege {
			t.Errorf("checkWarehouseFiles(%q): got %v, want 42501", q, err)
		}
	}
	if err := srv.checkPath("/data/WAREHOUSE/a.parquet", false); pgerror.GetCode(err) != codes.InsufficientPrivilege {
		t.Errorf("checkPath case-insensitive warehouse: got %v, want 42501", err)
	}

	ext := os.Getenv("IGLOO_TEST_EXTENSION_DIR")
	if ext == "" {
		t.Skip("IGLOO_TEST_EXTENSION_DIR not set")
	}
	h := startFileHTTP(t)
	allowed := h.base + "/allowed/"
	cs := startCatalogServerWithConfig(t,
		config.Config{Storage: config.Storage{AllowedLocations: []string{allowed}}, DuckDB: config.DuckDB{ExtensionDir: ext}},
		func(o *Options) { o.AllowedLocations = []string{allowed} })

	// RoleNone cannot trigger an HTTP fetch even inside AllowedLocations.
	nina := cs.user(t, "nina", auth.RoleNone, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, cs.admin, "GRANT SELECT ON TABLE lake.public.orders TO nina")
	h.reset()
	if _, err := nina.Exec(ctx, "SELECT * FROM read_text('"+h.base+"/allowed/fine.txt')"); pgCode(err) != "42501" {
		t.Errorf("RoleNone allowed file read: got %v, want 42501", err)
	}
	if got := h.got(); len(got) != 0 {
		t.Errorf("RoleNone triggered pre-prepare HTTP fetch: %v", got)
	}
	// Legitimate query with a path-like string literal in WHERE still works for RoleNone.
	if _, err := nina.Exec(ctx, "SELECT id FROM lake.public.orders WHERE id = 0 AND 'a/b.csv' <> ''"); err != nil {
		t.Errorf("RoleNone query with literal path in WHERE failed: %v", err)
	}

	// Attach a policy so !snap.Empty(), and verify guardFiles STILL runs pre-prepare!
	mustExec(t, cs.admin, "CREATE MASKING POLICY m_code AS (v VARCHAR) RETURNS VARCHAR -> '***'")
	mustExec(t, cs.admin, "ALTER TABLE lake.public.secrets ALTER COLUMN code SET MASKING POLICY m_code")

	rita := cs.user(t, "rita", auth.RoleReader, pgx.QueryExecModeSimpleProtocol)
	h.reset()
	if _, err := rita.Exec(ctx, "SELECT * FROM read_text('"+h.base+"/allowed/../secret.txt')"); pgCode(err) != "42501" {
		t.Errorf("reader traversal with policy active: got %v, want 42501", err)
	}
	if got := h.got(); len(got) != 0 {
		t.Errorf("traversal with policy active triggered pre-prepare HTTP fetch: %v", got)
	}
}

// TestPreAuthRunsBeforeRecognizeReports covers Item 6: forbidden(), guardFiles(),
// and guardTableArgs() run BEFORE recognizeReports so unchecked SQL cannot hit
// DuckDB DESCRIBE binders pre-authorization.
func TestPreAuthRunsBeforeRecognizeReports(t *testing.T) {
	t.Parallel()
	ext := os.Getenv("IGLOO_TEST_EXTENSION_DIR")
	if ext == "" {
		t.Skip("IGLOO_TEST_EXTENSION_DIR not set")
	}
	ctx := context.Background()
	h := startFileHTTP(t)
	allowed := h.base + "/allowed/"
	cs := startCatalogServerWithConfig(t,
		config.Config{Storage: config.Storage{AllowedLocations: []string{allowed}}, DuckDB: config.DuckDB{ExtensionDir: ext}},
		func(o *Options) {
			o.AllowedLocations = []string{allowed}
			o.ReportRewrite = true
		})
	rita := cs.user(t, "rita", auth.RoleReader, pgx.QueryExecModeSimpleProtocol)

	// Report-shaped query matching mayBeReport (WITH + COUNT(DISTINCT ...))
	// that attempts a path-traversal read_text inside a CTE.
	h.reset()
	q := `WITH cohort AS (SELECT id FROM lake.public.orders),
		leak AS (SELECT content AS id FROM read_text('` + h.base + `/allowed/../secret.txt'))
		SELECT count(DISTINCT c.id) FROM cohort c JOIN leak l ON c.id::VARCHAR = l.id`
	if _, err := rita.Exec(ctx, q); pgCode(err) != "42501" {
		t.Errorf("report-shaped file traversal: got %v, want 42501", err)
	}
	if got := h.got(); len(got) != 0 {
		t.Errorf("recognizeReports triggered pre-auth HTTP fetch: %v", got)
	}

	// Report-shaped query calling forbidden query().
	qForbidden := `WITH cohort AS (SELECT * FROM query('SELECT 1 AS id'))
		SELECT count(DISTINCT id) FROM cohort`
	if _, err := rita.Exec(ctx, qForbidden); pgCode(err) != "42501" {
		t.Errorf("report-shaped forbidden query(): got %v, want 42501", err)
	}
}

// TestTwoPartCreateOrReplaceCannotBypassCleanRoomConfinement covers Item 7:
// 2-part CREATE [OR REPLACE] TABLE <catalog>.<table> cannot bypass clean-room
// write confinement.
func TestTwoPartCreateOrReplaceCannotBypassCleanRoomConfinement(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := policy.NewMemoryStore()
	cs := startCatalogServer(t, func(o *Options) { o.Policies = store })

	mustExec(t, cs.admin, "CREATE SCHEMA IF NOT EXISTS lake.main")
	mustExec(t, cs.admin, "CREATE SCHEMA IF NOT EXISTS lake.marts")
	mustExec(t, cs.admin, "CREATE TABLE lake.main.crm AS SELECT 1 AS id, 'secret' AS v")
	mustExec(t, cs.admin, "CREATE TABLE lake.marts.crm AS SELECT 2 AS id, 'secret2' AS v")
	if err := store.Update(ctx, func(cat *policy.Catalog) error {
		return cat.SetConfinements("room1", []policy.Confinement{
			{Schema: "main", Table: "crm", Room: "room1", Users: []string{"party_a"}},
			{Schema: "marts", Table: "crm", Room: "room1", Users: []string{"party_a"}},
		})
	}); err != nil {
		t.Fatal(err)
	}
	if err := cs.srv.gov.reload(ctx); err != nil {
		t.Fatal(err)
	}

	walt := cs.user(t, "walt", auth.RoleWriter, pgx.QueryExecModeSimpleProtocol)
	for _, sql := range []string{
		"CREATE OR REPLACE TABLE lake.crm AS SELECT 99 AS id, 'hacked' AS v",
		"CREATE TABLE lake.crm AS SELECT 99 AS id, 'hacked' AS v",
	} {
		if _, err := walt.Exec(ctx, sql); pgCode(err) != "42501" {
			t.Errorf("%q: got %v, want 42501", sql, err)
		}
	}
	// With search_path pointing to marts, 2-part lake.crm is also refused.
	mustExec(t, walt, "SET search_path = 'lake.marts'")
	if _, err := walt.Exec(ctx, "CREATE OR REPLACE TABLE lake.crm AS SELECT 99 AS id, 'hacked' AS v"); pgCode(err) != "42501" {
		t.Errorf("2-part replace with search_path lake.marts: got %v, want 42501", err)
	}

	// Unconfined table via 2-part name still works.
	mustExec(t, walt, "CREATE OR REPLACE TABLE lake.unconfined_ok AS SELECT 1 AS id")

	// Confined data is untouched (check via party_a).
	partyA := cs.user(t, "party_a", auth.RoleReader, pgx.QueryExecModeSimpleProtocol)
	if got := texts(t, partyA, "SELECT v FROM lake.main.crm"); len(got) != 1 || got[0] != "secret" {
		t.Errorf("lake.main.crm modified: %q", got)
	}
}

// TestStaleAccessInRecheckAndClone covers Item 8:
// refreshAccess runs in recheck (prepared COPY TO STDOUT, DECLARE CURSOR) and
// in runClone, and attachClonePolicies copies DataRetention.
func TestStaleAccessInRecheckAndClone(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Part 1: attachClonePolicies copies DataRetention and rejects conflicting
	// retention on existing targets.
	now := time.Now()
	cat := &policy.Catalog{}
	if err := cat.SetRetention(policy.DataRetention{Schema: "crm", Table: "people", Days: 30, SetBy: "admin"}, now); err != nil {
		t.Fatal(err)
	}
	pair := clonePair{source: auth.Object{Schema: "crm", Table: "people"}, target: auth.Object{Schema: "team", Table: "people"}}
	changed, err := attachClonePolicies(cat, []clonePair{pair}, "nora", now)
	if err != nil || !changed {
		t.Fatalf("attach retention: changed=%v err=%v", changed, err)
	}
	snap := policy.NewSnapshot(1, *cat)
	if r := snap.Tagged("team", "people"); r == nil || r.Retention == nil || r.Retention.Days != 30 {
		t.Fatalf("cloned retention missing: %+v", r)
	}
	if changed, err := attachClonePolicies(cat, []clonePair{pair}, "nora", now); err != nil || changed {
		t.Fatalf("idempotent retention attach: changed=%v err=%v", changed, err)
	}
	if err := cat.SetRetention(policy.DataRetention{Schema: "team", Table: "people", Days: 7, SetBy: "admin"}, now); err != nil {
		t.Fatal(err)
	}
	existingPair := pair
	existingPair.exists = true
	if _, err := attachClonePolicies(cat, []clonePair{existingPair}, "nora", now); pgerror.GetCode(err) != codes.ObjectNotInPrerequisiteState {
		t.Errorf("conflicting retention on existing target: got %v, want 55000", err)
	}

	// Part 2: stale policies fail closed in prepared COPY TO STDOUT, prepared
	// DECLARE CURSOR, and runClone.
	policies := &flakyPolicies{Store: policy.NewMemoryStore()}
	ts := startServer(t, func(o *Options) {
		o.Policies = policies
		o.RoleRefresh = staleRefresh
		o.AccessMaxStaleness = staleMax
	})
	admin := ts.admin(t, pgx.QueryExecModeCacheStatement)
	mustExec(t, admin, "CREATE TABLE t (id INTEGER)")
	mustExec(t, admin, "INSERT INTO t VALUES (1)")

	// Prepare & execute COPY TO STDOUT and DECLARE CURSOR while healthy, and
	// open a transaction for the subsequent prepared DECLARE execution.
	if _, err := admin.PgConn().CopyTo(ctx, io.Discard, "COPY (SELECT id FROM t) TO STDOUT"); err != nil {
		t.Fatalf("initial COPY TO STDOUT: %v", err)
	}
	mustExec(t, admin, "BEGIN")
	mustExec(t, admin, "DECLARE c CURSOR FOR SELECT id FROM t")
	mustExec(t, admin, "CLOSE c")
	mustExec(t, admin, "COMMIT")
	mustExec(t, admin, "BEGIN")

	// Also prepare a statement on an embedded session while healthy to exercise
	// recheck directly (as prepared COPY TO STDOUT and DECLARE CURSOR execute do).
	es, err := ts.srv.OpenEmbedded(ctx, auth.User{Name: "igloo", Role: auth.RoleAdmin}, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer es.Close() //nolint:errcheck
	st, err := ts.srv.prepareStatement(ctx, es.sess, es.sess.currentUser(), "SELECT id FROM t", nil)
	if err != nil {
		t.Fatalf("prepare statement while healthy: %v", err)
	}
	defer st.close() //nolint:errcheck

	// Break policy store past AccessMaxStaleness.
	policies.down.Store(true)
	time.Sleep(staleMax + 2*staleRefresh)

	// Re-executing cached DECLARE CURSOR calls recheck -> refreshAccess -> 58000.
	if _, err := admin.Exec(ctx, "DECLARE c CURSOR FOR SELECT id FROM t"); pgCode(err) != "58000" {
		t.Errorf("stale prepared DECLARE CURSOR: got %v, want 58000", err)
	}
	// Direct recheck (used by prepared COPY TO STDOUT and DECLARE CURSOR) -> 58000.
	if err := ts.srv.recheck(ctx, es.sess, st); pgerror.GetCode(err) != codes.System {
		t.Errorf("stale recheck: got %v, want 58000", err)
	}
	// COPY TO STDOUT -> 58000.
	if _, err := admin.PgConn().CopyTo(ctx, io.Discard, "COPY (SELECT id FROM t) TO STDOUT"); pgCode(err) != "58000" {
		t.Errorf("stale COPY TO STDOUT: got %v, want 58000", err)
	}
	// runClone -> refreshAccess -> 58000.
	if _, err := ts.srv.runClone(ctx, es.sess, cloneCommand{source: []string{"t"}, target: []string{"t2"}}); pgerror.GetCode(err) != codes.System {
		t.Errorf("stale runClone: got %v, want 58000", err)
	}
}

// TestCopyInSecurityAndBinaryValidation covers Item 9:
// pre-describeTable write/confinement auth, binary count < -1 and length cap,
// and explicit transaction aborted state (25P02) when COPY fails before INSERT.
func TestCopyInSecurityAndBinaryValidation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Part 1: binaryCopyRows rejects count < -1, column mismatches, and huge lengths.
	t.Run("binary_validation", func(t *testing.T) {
		// count = -2 must return an error, not panic.
		var buf bytes.Buffer
		_ = binary.Write(&buf, binary.BigEndian, int16(-2))
		r := &binaryCopyRows{br: bufio.NewReader(&buf), expected: 2}
		if _, err := r.next(); err == nil || !strings.Contains(err.Error(), "invalid field count") {
			t.Errorf("count=-2: got %v", err)
		}

		// count = 5 when expected = 2 rejected before allocating/reading 5 fields.
		buf.Reset()
		_ = binary.Write(&buf, binary.BigEndian, int16(5))
		r = &binaryCopyRows{br: bufio.NewReader(&buf), expected: 2}
		if _, err := r.next(); err == nil || !strings.Contains(err.Error(), "extra data") {
			t.Errorf("count=5 expected=2: got %v", err)
		}

		// count = 1 when expected = 2 rejected with column name.
		buf.Reset()
		_ = binary.Write(&buf, binary.BigEndian, int16(1))
		r = &binaryCopyRows{
			br:       bufio.NewReader(&buf),
			expected: 2,
			cols:     []copyColumn{{name: "a"}, {name: "b"}},
		}
		if _, err := r.next(); err == nil || !strings.Contains(err.Error(), `missing data for column "b"`) {
			t.Errorf("count=1 expected=2: got %v", err)
		}

		// Huge field length (2 GiB - 1) rejected immediately without allocating.
		buf.Reset()
		_ = binary.Write(&buf, binary.BigEndian, int16(1))
		_ = binary.Write(&buf, binary.BigEndian, int32(0x7fffffff))
		r = &binaryCopyRows{br: bufio.NewReader(&buf), expected: 1}
		if _, err := r.next(); err == nil || !strings.Contains(err.Error(), "exceeds maximum") {
			t.Errorf("oversized field: got %v", err)
		}

		// Large length below cap (32 MiB) with immediate EOF fails via incremental read.
		buf.Reset()
		_ = binary.Write(&buf, binary.BigEndian, int16(1))
		_ = binary.Write(&buf, binary.BigEndian, int32(32<<20))
		r = &binaryCopyRows{br: bufio.NewReader(&buf), expected: 1}
		if _, err := r.next(); err == nil || !strings.Contains(err.Error(), "unexpected EOF") {
			t.Errorf("truncated large field: got %v", err)
		}
	})

	// Part 2: pre-describeTable auth & confinement, and 25P02 aborted transaction state.
	store := policy.NewMemoryStore()
	cs := startCatalogServer(t, func(o *Options) { o.Policies = store })
	mustExec(t, cs.admin, "CREATE TABLE lake.public.nums (id INTEGER, secret_col VARCHAR)")
	mustExec(t, cs.admin, "CREATE TABLE lake.public.confined (id INTEGER, hidden_col VARCHAR)")
	if err := store.Update(ctx, func(cat *policy.Catalog) error {
		return cat.SetConfinements("room1", []policy.Confinement{
			{Schema: "public", Table: "confined", Room: "room1", Users: []string{"party_a"}},
		})
	}); err != nil {
		t.Fatal(err)
	}
	if err := cs.srv.gov.reload(ctx); err != nil {
		t.Fatal(err)
	}

	nina := cs.user(t, "nina", auth.RoleNone, pgx.QueryExecModeSimpleProtocol)
	// RoleNone without INSERT gets 42501, NOT 42703 (column enumeration) or 42P01 (table enumeration).
	if _, err := copyText(t, nina, "COPY lake.public.nums (nonexistent_col) FROM STDIN", ""); pgCode(err) != "42501" {
		t.Errorf("RoleNone column probe: got %v, want 42501", err)
	}
	if _, err := copyText(t, nina, "COPY lake.public.no_such_table FROM STDIN", ""); pgCode(err) != "42501" {
		t.Errorf("RoleNone table probe: got %v, want 42501", err)
	}

	// RoleWriter on a clean-room confined table gets 42501, NOT 42703.
	walt := cs.user(t, "walt", auth.RoleWriter, pgx.QueryExecModeSimpleProtocol)
	if _, err := copyText(t, walt, "COPY lake.public.confined (nonexistent_col) FROM STDIN", ""); pgCode(err) != "42501" {
		t.Errorf("Writer confined table column probe: got %v, want 42501", err)
	}

	// Explicit transaction enters aborted state (25P02) when COPY fails before INSERT runs.
	txConn := cs.admin
	mustExec(t, txConn, "BEGIN")
	if _, err := copyText(t, txConn, "COPY lake.public.nums (nope) FROM STDIN", ""); pgCode(err) != "42703" {
		t.Fatalf("expected 42703 on unknown column, got %v", err)
	}
	if _, err := txConn.Exec(ctx, "SELECT 1"); pgCode(err) != "25P02" {
		t.Errorf("after failed COPY in BEGIN block, SELECT 1 got %v, want 25P02", err)
	}
	mustExec(t, txConn, "ROLLBACK")

	// Also when COPY fails during data staging (!ran && err != nil).
	mustExec(t, txConn, "BEGIN")
	if _, err := copyText(t, txConn, "COPY lake.public.nums FROM STDIN", "not_an_int\tx\n"); pgCode(err) != "22P02" {
		t.Fatalf("expected 22P02 on bad COPY data, got %v", err)
	}
	if _, err := txConn.Exec(ctx, "SELECT 1"); pgCode(err) != "25P02" {
		t.Errorf("after failed COPY staging in BEGIN block, SELECT 1 got %v, want 25P02", err)
	}
	mustExec(t, txConn, "ROLLBACK")
}

// TestPreparedFetchAfterCloseCursor covers Item 10: a cached/prepared FETCH
// looks up sess.cursors[name] at Execute time instead of using a closed *cursor.
func TestPreparedFetchAfterCloseCursor(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ts := startServer(t)
	conn := ts.admin(t, pgx.QueryExecModeCacheStatement)

	mustExec(t, conn, "BEGIN")
	mustExec(t, conn, "DECLARE c CURSOR FOR SELECT i FROM range(3) r(i)")
	var v int64
	if err := conn.QueryRow(ctx, "FETCH 1 FROM c").Scan(&v); err != nil || v != 0 {
		t.Fatalf("first FETCH: v=%d err=%v", v, err)
	}
	mustExec(t, conn, "CLOSE c")

	// Re-executing the cached prepared statement "FETCH 1 FROM c" must return
	// InvalidCursorName (34000), never dereferencing the closed cursor.
	if err := conn.QueryRow(ctx, "FETCH 1 FROM c").Scan(&v); pgCode(err) != "34000" {
		t.Errorf("prepared FETCH after CLOSE: got %v, want 34000", err)
	}
	mustExec(t, conn, "ROLLBACK")

	// Unit check: cursor.close sets done = true.
	c := &cursor{}
	c.close()
	if !c.done {
		t.Error("cursor.close did not set done = true")
	}
}

// TestLifecycleParkedShedStuckAndRegistryEviction covers Item 11:
// - s.parked() invokes bgCatRelease and bgEnd once each
// - ShedMemory snapshots stuck user.Name under stuck.mu
// - watchStuck stop waits for goroutine exit
// - registry eviction gates releaseConn via sess.left and aborts connected()
func TestLifecycleParkedShedStuckAndRegistryEviction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// 11a: s.parked releases bgCatRelease and bgEnd via sync.Once.
	t.Run("parked_releases_background", func(t *testing.T) {
		srv, store := newEmbeddedServer(t, nil)
		es := openAs(t, srv, store, "igloo")
		defer es.Close() //nolint:errcheck

		var catReleased, bgEnded atomic.Int32
		var catOnce, bgOnce sync.Once
		catRel := func() { catOnce.Do(func() { catReleased.Add(1) }) }
		bgEnd := func() { bgOnce.Do(func() { bgEnded.Add(1) }) }

		es.sess.mu.Lock()
		es.sess.bgCatRelease = catRel
		es.sess.bgEnd = bgEnd
		es.sess.mu.Unlock()

		srv.parked(ctx, es.sess, "test exception")
		// Calling the original closures again (as deferred cleanup would) is a no-op.
		catRel()
		bgEnd()
		if catReleased.Load() != 1 || bgEnded.Load() != 1 {
			t.Errorf("released counts: cat=%d bg=%d, want 1, 1", catReleased.Load(), bgEnded.Load())
		}
	})

	// 11b: ShedMemory reads stuck user.Name safely under stuck.mu.
	t.Run("shed_memory_user_snapshot", func(t *testing.T) {
		srv, store := newEmbeddedServer(t, nil)
		srv.shedStuckAfter = time.Nanosecond
		es := openAs(t, srv, store, "igloo")
		defer es.Close() //nolint:errcheck

		es.sess.mu.Lock()
		es.sess.running = func() {}
		es.sess.shed = true
		es.sess.shedAt = time.Now().Add(-time.Second)
		es.sess.mu.Unlock()

		var wg sync.WaitGroup
		wg.Go(func() {
			for range 50 {
				es.sess.mu.Lock()
				es.sess.user.Name = "updated"
				es.sess.mu.Unlock()
			}
		})
		for range 50 {
			srv.ShedMemory(1 << 30)
		}
		wg.Wait()
	})

	// 11c: watchStuck stop() waits for watcher goroutine to exit.
	t.Run("watch_stuck_waits_for_exit", func(t *testing.T) {
		srv, store := newEmbeddedServer(t, nil)
		es := openAs(t, srv, store, "igloo")
		defer es.Close() //nolint:errcheck

		es.sess.stuck = &stuckWatch{grace: 5 * time.Millisecond, log: slog.New(slog.DiscardHandler)}
		runCtx, cancel := context.WithCancel(ctx)
		stop := es.sess.watchStuck(runCtx)
		cancel()
		time.Sleep(15 * time.Millisecond)
		// Calling stop multiple times must not panic and must wait for clean exit.
		stop()
		stop()
	})

	// 11d: registry eviction + connected() returns false + no double releaseConn.
	t.Run("registry_eviction_no_double_release", func(t *testing.T) {
		srv := &Server{
			maxConns: 2,
			sessions: newRegistry(),
		}
		srv.sessions.abandoned = srv.releaseSessionConn

		if !srv.acquireConn() {
			t.Fatal("acquireConn 1 failed")
		}
		s1 := &session{pid: 101, user: auth.User{Name: "u1", Role: auth.RoleReader}}
		srv.sessions.add(s1)
		// Backdate s1 so the next add evicts it as abandoned.
		srv.sessions.mu.Lock()
		s1.added = time.Now().Add(-2 * time.Minute)
		srv.sessions.mu.Unlock()

		if !srv.acquireConn() {
			t.Fatal("acquireConn 2 failed")
		}
		s2 := &session{pid: 102, user: auth.User{Name: "u2", Role: auth.RoleReader}}
		srv.sessions.add(s2)

		// s1 was evicted and its conn slot released once -> s.conns == 1.
		if got := srv.conns.Load(); got != 1 {
			t.Fatalf("after eviction: conns=%d, want 1", got)
		}
		// connected() must return false for evicted s1.
		if srv.sessions.connected(s1, nil) {
			t.Error("connected() returned true for evicted session")
		}
		// Subsequent releaseSessionConn / leave must not decrement s.conns again.
		srv.releaseSessionConn(s1)
		srv.leave(s1)
		if got := srv.conns.Load(); got != 1 {
			t.Errorf("double releaseConn occurred: conns=%d, want 1", got)
		}
		// connected() succeeds for live s2.
		if !srv.sessions.connected(s2, nil) {
			t.Error("connected() returned false for live session")
		}
		srv.leave(s2)
		if got := srv.conns.Load(); got != 0 {
			t.Errorf("after s2 leave: conns=%d, want 0", got)
		}
	})
}

// TestFoldOneDistinctFrom covers Item 12: COMPARE_DISTINCT_FROM and
// COMPARE_NOT_DISTINCT_FROM fold NULLs to boolean constants instead of NULL.
func TestFoldOneDistinctFrom(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ts := startServer(t)
	admin := ts.admin(t, pgx.QueryExecModeSimpleProtocol)

	cases := []struct {
		expr     string
		wantBool *bool // nil means expect SQL NULL
	}{
		{"NULL IS DISTINCT FROM NULL", ptrBool(false)},
		{"NULL IS NOT DISTINCT FROM NULL", ptrBool(true)},
		{"NULL IS DISTINCT FROM 'a'", ptrBool(true)},
		{"'a' IS DISTINCT FROM NULL", ptrBool(true)},
		{"NULL IS NOT DISTINCT FROM 'a'", ptrBool(false)},
		{"'a' IS NOT DISTINCT FROM NULL", ptrBool(false)},
		{"'a' IS DISTINCT FROM 'a'", ptrBool(false)},
		{"'a' IS DISTINCT FROM 'b'", ptrBool(true)},
		{"'a' IS NOT DISTINCT FROM 'a'", ptrBool(true)},
		{"'a' IS NOT DISTINCT FROM 'b'", ptrBool(false)},
		{"NULL = NULL", nil},
		{"NULL = 'a'", nil},
	}

	for _, tc := range cases {
		var raw string
		if err := admin.QueryRow(ctx, "SELECT json_serialize_sql('SELECT "+strings.ReplaceAll(tc.expr, "'", "''")+"')").Scan(&raw); err != nil {
			t.Fatalf("%s: json_serialize_sql: %v", tc.expr, err)
		}
		var doc map[string]any
		if err := json.Unmarshal([]byte(raw), &doc); err != nil {
			t.Fatalf("%s: unmarshal: %v", tc.expr, err)
		}
		stmts := listOf(doc["statements"])
		node := nodeOf(stmts[0].(jnode), "node")
		selectList := listOf(node["select_list"])
		exprNode := selectList[0].(jnode)

		folded := foldReport(exprNode)
		if tc.wantBool == nil {
			if !isNullConst(folded) {
				t.Errorf("%s: got %#v, want NULL constant", tc.expr, folded)
			}
			continue
		}
		got, ok := constBool(folded)
		if !ok || got != *tc.wantBool {
			t.Errorf("%s: folded to (%v, ok=%v), want %v (node=%#v)", tc.expr, got, ok, *tc.wantBool, folded)
		}
	}
}

func ptrBool(b bool) *bool { return &b }

// Unused reference check: make sure wire.CopySignature is still reachable.
var _ = wire.CopySignature
