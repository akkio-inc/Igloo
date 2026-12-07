package pgwire

import (
	"context"
	"errors"
	"strings"

	"github.com/duckdb/duckdb-go/v2"
	"github.com/jeroenrinzema/psql-wire/codes"
	pgerror "github.com/jeroenrinzema/psql-wire/errors"

	"github.com/akkio-inc/igloo/internal/auth"
)

func (s *Server) restrictBindDiagnostics(ctx context.Context, user auth.User) (bool, error) {
	if user.Role == auth.RoleAdmin {
		return false, nil
	}
	snap, err := s.gov.current(ctx)
	return rank[user.Role] < rank[auth.RoleReader] || snap.Confines() || len(s.connectionCatalogs()) > 0, err
}

// A failed bind has no plan to authorize. Only release DuckDB's diagnostics
// when its parser and the session's resolver can account for their sources.
// This check never grants access to a statement.
func (s *Server) bindDiagnostic(ctx context.Context, sess *session, user auth.User, query string, err error) error {
	var de *duckdb.Error
	if user.Role == auth.RoleAdmin || !errors.As(err, &de) {
		return err
	}
	switch de.Type {
	case duckdb.ErrorTypeParser, duckdb.ErrorTypeSyntax, duckdb.ErrorTypeInterrupt, duckdb.ErrorTypeOutOfMemory, duckdb.ErrorTypeTransaction:
		return err
	}
	limited, perr := s.restrictBindDiagnostics(ctx, user)
	if perr != nil {
		return errBindVisibility
	}
	if !limited {
		return err
	}
	if rank[user.Role] < rank[auth.RoleReader] && s.catalogName() == "" {
		// authorizeByGrants has no read path without the managed catalog.
		return errBindVisibility
	}
	defer s.shareCatalog(sess)()
	a, perr := s.metadataAccess(ctx, sess, user)
	if perr != nil || a.privs == nil {
		return errBindVisibility
	}
	r, perr := s.newResolver(ctx, sess)
	if perr != nil {
		return errBindVisibility
	}
	code := sqlState(de)
	d := bindDiagnostics{r: r, user: user, access: a, missing: code == codes.UndefinedTable || code == codes.InvalidSchemaName,
		views: make(map[[3]string]bool)}
	if inner := explainedStatement(query); inner != "" {
		query = inner
	}
	if check := d.checkQuery(query, nil, 0); check != nil {
		return check
	}
	// Even a missing name in a readable schema can suggest a table from
	// anywhere in the catalog. Its SQLSTATE comes from the original error.
	msg, _, _ := strings.Cut(de.Msg, "Did you mean")
	if de.Type == duckdb.ErrorTypeCatalog {
		msg, _, _ = strings.Cut(msg, "Candidate bindings:")
	}
	if msg != de.Msg {
		return pgerror.WithCode(errors.New(strings.TrimSpace(msg)), code)
	}
	return err
}

var errBindVisibility = denied("cannot verify read access to the relations in this statement")

type bindDiagnostics struct {
	r       *resolver
	user    auth.User
	access  *metadataAccess
	missing bool
	views   map[[3]string]bool
}

func (d *bindDiagnostics) checkQuery(query string, view *object, depth int) error {
	r := d.r
	ast, err := r.serialize(query)
	if err != nil || hasNode(ast, func(n map[string]any) bool { return str(n["type"]) == "SHOW_REF" }) {
		return errBindVisibility
	}
	// Include relations in every CTE body, even if the plan would omit one.
	ps := scanParse(ast)
	for _, f := range ps.functions {
		name := strings.ToLower(f.name)
		// Except for generators, a table function can supply columns from
		// a file, a table name or SQL in its arguments.
		if f.tableValue {
			switch name {
			case "range", "generate_series", "unnest", "repeat", "repeat_row", "json_each", "json_tree":
				if f.schema != "" && !strings.EqualFold(f.schema, "main") {
					return errBindVisibility
				}
			default:
				return errBindVisibility
			}
		}
		// User macros can bind relations absent from the caller's SQL and
		// can shadow built-ins, including the table functions above.
		sens, _, err := r.s.sensitivity(r.ctx, r.sess, d.access.policies)
		if err != nil || sens.macros[name] {
			return errBindVisibility
		}
	}
	for _, ref := range ps.refs {
		if ref.cte {
			continue
		}
		parts := ref.parts
		if len(parts) == 0 || len(parts) > 3 {
			return errBindVisibility
		}
		res, err := r.resolve(tableRef{parts: parts}, view)
		if err != nil {
			return errBindVisibility
		}
		objects := res.all
		if len(objects) == 0 {
			// Only a missing relation named by the caller may keep the
			// missing-table diagnostic. A view may name hidden relations.
			if !d.missing || view != nil {
				return errBindVisibility
			}
			if len(parts) == 1 {
				// Selecting an unreadable schema on the search path must
				// give the same refusal as spelling its name in the query.
				path := r.path.entries
				if len(path) == 0 {
					path = []pathEntry{{r.path.defaultDB, "main"}}
				}
				for _, p := range path {
					if strings.EqualFold(p.db, r.catalog) && !d.access.seesSchema(p.schema, nil) ||
						r.isConnection(p.db) && !d.access.seesConnectionTable(p.db, p.schema, parts[0]) {
						return errBindVisibility
					}
				}
				continue
			}
			// Apply the same SELECT check to the name even if no object
			// exists there. A grant on the schema covers future tables.
			positions, anyDB := r.positions(parts[:len(parts)-1], view)
			if anyDB != "" {
				return errBindVisibility
			}
			for _, p := range positions {
				objects = append(objects, object{db: p.db, schema: p.schema, name: parts[len(parts)-1]})
			}
		}
		for _, o := range objects {
			if err := d.checkObject(o, parts, depth); err != nil {
				return err
			}
		}
	}
	return nil
}

func (d *bindDiagnostics) checkObject(o object, parts []string, depth int) error {
	r := d.r
	table := auth.Object{Schema: o.schema, Table: o.name}
	switch {
	case strings.EqualFold(o.db, r.catalog) || o.catalogView || o.external:
		if d.access.kept(o.schema, o.name) {
			return errBindVisibility
		}
	case r.isConnection(o.db):
		table.Catalog = o.db
		if r.distinctInCase(o) != nil {
			return errBindVisibility
		}
	case strings.EqualFold(o.db, "temp"), strings.EqualFold(o.db, "system"), strings.EqualFold(o.db, r.local):
		table = auth.Object{}
	default:
		return errBindVisibility
	}
	if n := (need{auth.PrivilegeSelect, table}); table.Table != "" && !allows(d.user, d.access.privs, n) {
		// Name only what the client already named. For a qualified table,
		// this is the same refusal as a successfully bound SELECT.
		if depth == 0 && len(parts) >= 2 && strings.EqualFold(parts[len(parts)-2], o.schema) &&
			(table.Catalog == "" || len(parts) == 3) {
			return needError(d.user, n)
		}
		return errBindVisibility
	}
	if o.view && !o.external && !o.internal {
		key := [3]string{o.db, o.schema, o.name}
		if !d.views[key] {
			if depth >= maxViewDepth || !r.ownDatabase(o.db) || d.checkQuery(viewBody(o.sql), &o, depth+1) != nil {
				return errBindVisibility
			}
			d.views[key] = true
		}
	}
	return nil
}
