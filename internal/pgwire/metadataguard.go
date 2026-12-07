package pgwire

import (
	"context"
	"slices"
	"strings"

	"github.com/duckdb/duckdb-go/v2"

	"github.com/akkio-inc/igloo/internal/auth"
	"github.com/akkio-inc/igloo/internal/engine"
)

// These native listings contain object names, definitions, or storage records.
// Only Igloo's filtered catalog definitions may use them for a restricted user.
var rawMetadata = map[string]bool{
	"duckdb_tables": true, "duckdb_views": true, "duckdb_columns": true,
	"duckdb_schemas": true, "duckdb_constraints": true, "duckdb_dependencies": true,
	"duckdb_indexes": true, "duckdb_databases": true, "duckdb_sequences": true,
	"duckdb_functions": true, "duckdb_types": true, "duckdb_approx_database_count": true,
	"pragma_database_size": true, "pragma_metadata_info": true, "pragma_storage_info": true,
	"duckdb_table_sample": true, "sql_auto_complete": true,
}

func targetedMetadata(name string) bool {
	return name == "pragma_table_info" || name == "pragma_show"
}

// Capture DuckDB's canonical SQL immediately after Igloo installs the session
// catalog. Matching the entire definition matters: clients may replace temporary
// views and macros, including under an existing compatibility name.
type metadataDefinitions struct {
	views  map[string]string
	macros map[string]bool
}

func (s *Server) recordMetadataDefinitions(ctx context.Context, sess *session) error {
	if s.metadataDefs.Load() != nil {
		return nil
	}
	rows, err := queryRows(ctx, sess.conn, `SELECT database_name, schema_name, view_name, sql
		FROM system.main.duckdb_views() WHERE NOT internal AND
			(database_name = 'temp' OR (database_name = `+quoteLiteral(s.engine.LocalDatabase())+` AND schema_name = `+quoteLiteral(engine.HistorySchema)+`))
		UNION ALL SELECT database_name, schema_name, function_name, macro_definition
		FROM system.main.duckdb_functions()
		WHERE database_name = 'temp' AND function_name = 'pg_get_viewdef' AND NOT internal`)
	if err != nil {
		return err
	}
	d := &metadataDefinitions{views: map[string]string{}, macros: map[string]bool{}}
	for _, row := range rows {
		db, schema, name, sql := str(row[0]), str(row[1]), str(row[2]), str(row[3])
		if !strings.Contains(strings.ToLower(sql), "igloo_metadata_visible(") {
			continue
		}
		if db == "temp" && name == "pg_get_viewdef" {
			d.macros[sql] = true
		} else if db == "temp" && setupTempViews[name] ||
			db == s.engine.LocalDatabase() && schema == engine.HistorySchema && (name == engine.NativeInformationSchemaView("schemata") ||
				name == engine.NativeInformationSchemaView("tables") || name == engine.NativeInformationSchemaView("columns") ||
				name == engine.InformationSchemaView("functions")) {
			d.views[object{db: db, schema: schema, name: name}.key()] = sql
		}
	}
	s.metadataDefs.CompareAndSwap(nil, d)
	return nil
}

func (s *Server) trustedMetadataView(o object) bool {
	if s == nil || !o.view || o.sql == "" {
		return false
	}
	d := s.metadataDefs.Load()
	return d != nil && d.views[o.key()] == o.sql
}

// Every raw leaf must be below a visibility predicate in the unoptimized
// plan. Checking the SQL origin as well prevents a client-written predicate
// (or a predicate in a user macro) from authorizing its own scan.
func hasVisibilityFilter(expr any) bool {
	switch v := expr.(type) {
	case string:
		if strings.Contains(strings.ToLower(v), "igloo_metadata_visible") {
			tokens := sqlTokens(v)
			for i, token := range tokens {
				if token.name == "igloo_metadata_visible" && i+1 < len(tokens) && tokens[i+1].punct == '(' {
					return true
				}
			}
		}
	case []any:
		for _, e := range v {
			if hasVisibilityFilter(e) {
				return true
			}
		}
	}
	return false
}

type metadataSource struct {
	body                string
	scope               [3]string
	trusted, describing bool
}

type metadataGuard struct {
	checked    map[metadataSource]bool
	r          *resolver
	visibility *catalogView
	macros     map[string][]metadataMacro
}

type metadataMacro struct {
	db, schema, name, body string
	table                  bool
}

func (s *Server) checkMetadataPlan(ctx context.Context, sess *session, user auth.User, planned, query string, scans planScans) error {
	if scans.unfiltered != "" {
		return denied("use a filtered catalog view to read %s", scans.unfiltered)
	}
	if !scans.metadata && !strings.Contains(strings.ToLower(planned), "summarize") {
		// EXPLAIN binds parameters to NULL. A view or macro that builds a
		// table name at run time can therefore have a different source when
		// executed. Inspect those definitions even if this plan looks clean.
		sens, _, err := s.sensitivity(ctx, sess, s.gov.snapshot(ctx))
		if err != nil {
			return err
		}
		names := tokensOf(planned)
		if !names.opaque && !names.mentions(sens.risky) && !names.mentions(sens.unsafeFns) {
			return nil
		}
	}
	// The grant parser omits MERGE action expressions and INSERT's conflict
	// and returning clauses. A partial parse cannot attest metadata origins.
	switch fileStmtKind(planned) {
	case statementTypeMergeInto:
		return denied("cannot verify metadata in MERGE actions")
	case duckdb.STATEMENT_TYPE_INSERT:
		if topLevelKeyword(planned, "ON", "CONFLICT") >= 0 || topLevelKeyword(planned, "RETURNING") >= 0 {
			return denied("cannot verify metadata in INSERT conflict or returning clauses")
		}
	}
	sc := &scanner{s: query}
	switch {
	case sc.keywords("CALL"):
		query = "SELECT * FROM " + sc.rest()
	case sc.keywords("PRAGMA"):
		name := strings.ToLower(sc.word())
		if !targetedMetadata("pragma_" + name) {
			return denied("use a filtered catalog view to list metadata")
		}
		sc.keywords(strings.ToUpper(name))
		query = "SELECT * FROM system.main.pragma_" + name + sc.rest()
	}
	r, err := s.newResolver(ctx, sess)
	if err != nil {
		return err
	}
	r.liveDefinitions = true
	a, err := s.metadataAccess(ctx, sess, user)
	if err != nil {
		return denied("cannot check metadata visibility")
	}
	g := metadataGuard{checked: map[metadataSource]bool{}, r: r, visibility: &catalogView{s: s, access: a}}
	return g.check(query, nil, false, false, 0)
}

func (g *metadataGuard) check(query string, view *object, trusted, describing bool, depth int) error {
	if depth > maxViewDepth {
		return denied("metadata definitions nest more than %d deep", maxViewDepth)
	}
	source := metadataSource{body: query, trusted: trusted, describing: describing}
	if view != nil {
		source.scope = [3]string{view.db, view.schema, view.name}
	}
	if g.checked[source] {
		return nil
	}
	ast, err := g.r.serialize(query)
	if err != nil {
		return denied("cannot verify the sources of metadata in this statement")
	}
	ps := &parseScan{metadata: true}
	ps.walk(ast, nil)
	show := hasNode(ast, func(n map[string]any) bool { return str(n["type"]) == "SHOW_REF" })
	if show && !trusted && hasNode(ast, func(n map[string]any) bool {
		return str(n["type"]) == "SHOW_REF" && str(n["show_type"]) != "DESCRIBE" && str(n["show_type"]) != "SUMMARY"
	}) {
		return denied("use a filtered catalog view to list metadata")
	}
	for _, f := range ps.functions {
		name := strings.ToLower(f.name)
		switch {
		case name == "igloo_metadata_visible" && !trusted:
			return denied("only installed catalog filters can authorize a metadata scan")
		case rawMetadata[name]:
			qualified := strings.EqualFold(f.catalog, "system") && strings.EqualFold(f.schema, "main")
			native := view != nil && view.internal && f.catalog == "" && (f.schema == "" || strings.EqualFold(f.schema, "main"))
			if !trusted || !qualified && !native {
				return denied("use a filtered catalog view to read %s", name)
			}
		case targetedMetadata(name):
			if len(f.args) != 1 {
				return denied("cannot verify the table described by %s", name)
			}
			literal := constantString(f.args[0])
			sc := &scanner{s: literal}
			parts, ok := sc.name()
			// A pragma takes a name in a string, not SQL source. Reject
			// whitespace or comments that the SQL scanner would skip but
			// the name parser could take as part of an identifier.
			if !ok || sc.i != len(literal) || len(parts) > 3 || strings.ContainsRune(literal, 0) ||
				!slices.EqualFunc(parts, splitQualified(literal), strings.EqualFold) {
				return denied("%s needs a literal table name to check its visibility", name)
			}
			// A string is resolved by the pragma's binder on the session. A
			// view may also contribute its own search path during binding.
			if err := g.target(parts, nil); err != nil {
				return err
			}
			if view != nil && len(parts) < 3 {
				if err := g.target(parts, view); err != nil {
					return err
				}
			}
		case name == "query" || name == "query_table":
			return denied("cannot verify metadata selected through %s", name)
		}
		if err := g.checkMacros(f, view, show || describing, depth); err != nil {
			return err
		}
	}
	var relations []string
	for _, ref := range ps.refs {
		if !ref.cte {
			relations = append(relations, ref.parts[len(ref.parts)-1])
		}
	}
	if err := g.r.load(relations); err != nil {
		return err
	}
	for _, ref := range ps.refs {
		if ref.cte {
			continue
		}
		if show || describing {
			if err := g.target(ref.parts, view); err != nil {
				return err
			}
		}
		res, err := g.r.resolve(tableRef{parts: ref.parts}, view)
		if err != nil {
			return err
		}
		if len(res.first) == 0 {
			// Replacement file scans are checked separately. They are
			// not catalog definitions that can introduce another source.
			if !show && !describing && len(ref.parts) == 1 && pathLike(ref.parts[0]) {
				continue
			}
			return denied("cannot resolve a metadata source")
		}
		for _, o := range res.first {
			if !o.view {
				continue
			}
			// Follow DuckDB's own definitions too. Inside an installed filter
			// a qualified system view may use raw listings. Its user-defined
			// dependencies, including a shadowing macro, get checked afresh.
			native := trusted && o.internal && (view != nil && view.internal ||
				len(ref.parts) == 3 && strings.EqualFold(o.db, "system") &&
					(strings.EqualFold(o.schema, "pg_catalog") || strings.EqualFold(o.schema, "information_schema")))
			if err := g.check(viewBody(o.sql), &o, native || g.r.s.trustedMetadataView(o), show || describing, depth+1); err != nil {
				return err
			}
		}
	}
	g.checked[source] = true
	return nil
}

func (g *metadataGuard) target(parts []string, view *object) error {
	res, err := g.r.resolve(tableRef{parts: parts}, view)
	if err != nil {
		return err
	}
	if len(res.first) == 0 {
		return denied("cannot verify metadata visibility for %s", strings.Join(parts, "."))
	}
	for _, o := range res.all {
		if g.r.isConnection(o.db) {
			if err := g.r.distinctInCase(o); err != nil {
				return denied("cannot resolve the metadata target unambiguously")
			}
		}
		if !g.visibility.SeesMetadata(o.db, o.schema, o.name) {
			if len(parts) == 3 && g.r.isConnection(o.db) {
				return denied("cannot describe %s without a grant on connection %s", strings.Join(parts, "."), parts[0])
			}
			return denied("cannot describe %s", strings.Join(parts, "."))
		}
	}
	return nil
}

func (g *metadataGuard) checkMacros(f *fnNode, view *object, describing bool, depth int) error {
	if g.macros == nil {
		var err error
		g.macros, err = metadataMacros(g.r.ctx, g.r.sess)
		if err != nil {
			return err
		}
	}
	candidates := g.macros[strings.ToLower(f.name)]
	for _, m := range candidates {
		if f.catalog != "" && !strings.EqualFold(f.catalog, m.db) || f.schema != "" && !strings.EqualFold(f.schema, m.schema) || f.tableValue != m.table {
			continue
		}
		// For the session's macro, DuckDB tries temp.main before system.pg_catalog.
		// A qualified call to the system macro still uses its own definition.
		if f.schema == "" && strings.EqualFold(m.schema, "pg_catalog") && installedViewdef(g.r.s.metadataDefs.Load(), candidates) {
			continue
		}
		d := g.r.s.metadataDefs.Load()
		trusted := m.db == "temp" && m.schema == "main" && m.name == "pg_get_viewdef" && d != nil && d.macros[m.body]
		query := m.body
		if !m.table {
			query = "SELECT " + query
		}
		if err := g.check(query, view, trusted, describing, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func metadataMacros(ctx context.Context, sess *session) (map[string][]metadataMacro, error) {
	rows, err := queryRows(ctx, sess.conn, `SELECT database_name, schema_name, function_name, macro_definition, function_type
		FROM system.main.duckdb_functions() WHERE function_type IN ('macro', 'table_macro')`)
	if err != nil {
		return nil, err
	}
	macros := map[string][]metadataMacro{}
	for _, row := range rows {
		m := metadataMacro{str(row[0]), str(row[1]), str(row[2]), str(row[3]), str(row[4]) == "table_macro"}
		k := strings.ToLower(m.name)
		macros[k] = append(macros[k], m)
	}
	return macros, nil
}

func installedViewdef(d *metadataDefinitions, macros []metadataMacro) bool {
	for _, m := range macros {
		if m.db == "temp" && m.schema == "main" && m.name == "pg_get_viewdef" && d != nil && d.macros[m.body] {
			return true
		}
	}
	return false
}
