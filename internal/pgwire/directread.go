package pgwire

import (
	"context"
	"regexp"

	"github.com/duckdb/duckdb-go/v2"

	"github.com/akkio-inc/igloo/internal/auth"
	"github.com/akkio-inc/igloo/internal/policy"
)

// A directRead remembers what a checked SELECT scans. authorizeByGrants
// still checks SELECT on that object for every execution. Keep one entry
// per session and never reuse it for views, functions or parameterized SQL.
type directRead struct {
	key   directReadKey
	table auth.Object
}

type directReadKey struct {
	query, user, dialect    string
	role                    auth.Role
	privs                   *auth.Privileges
	policy                  *policy.Snapshot
	catalog, listings, data uint64
	owners, settings, ddl   uint64
}

// Ordinary projections and integer equality filters have no dynamic sources.
// The full plan and resolver must still prove the first read.
const directIdentifier = `[a-z_][a-z_0-9]*`

var directProjection = regexp.MustCompile(`(?i)^\s*select\s+(?:\*|` + directIdentifier + `(?:\s*,\s*` + directIdentifier +
	`)*)\s+from\s+` + directIdentifier + `\.` + directIdentifier + `\.` + directIdentifier +
	`(?:\s+where\s+` + directIdentifier + `\s*=\s*[0-9]+)?\s*;?\s*$`)

func (s *Server) directReadKey(ctx context.Context, sess *session, user auth.User, privs *auth.Privileges, st *statement) (directReadKey, bool) {
	// A temporary macro can change how expressions bind. Transactional
	// snapshots, parameters and policy rewrites use the full checker too.
	if sess.inTx || sess.temps || sess.tempMacros || st.stmtType != duckdb.STATEMENT_TYPE_SELECT ||
		len(st.params) != 0 || st.query != st.prepared || len(st.query) > maxReadCacheSQL || !st.inert() {
		return directReadKey{}, false
	}
	return directReadKey{query: st.prepared, user: user.Name, role: user.Role, dialect: sess.sqlDialect(), privs: privs,
		policy: s.gov.snapshot(ctx), catalog: s.catalogGeneration(), listings: s.engine.ListingsGeneration(),
		data: s.engine.DataVersion(), owners: s.ownerCache.gen.Load(), settings: sess.settingGen, ddl: sess.ddlCount}, true
}

func (r *resolver) directBase(query string, table auth.Object) bool {
	// readSyntax retains references only for parses without function calls.
	// Require the very base table named in the query, with all three parts,
	// so a change in name resolution or an external view cannot stand in
	// for it. The verified plan must have only its single scan.
	refs := r.sess.syntax.refs[query]
	if len(refs) != 1 || !sameParts(refs[0].parts, []string{r.catalog, table.Schema, table.Table}) || !directProjection.MatchString(query) {
		return false
	}
	res, err := r.resolve(refs[0], nil)
	return err == nil && len(res.all) == 1 && !res.all[0].view
}
