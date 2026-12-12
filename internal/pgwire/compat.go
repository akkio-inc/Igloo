package pgwire

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5/pgtype"
	wire "github.com/jeroenrinzema/psql-wire"
	"github.com/jeroenrinzema/psql-wire/codes"
	pgerror "github.com/jeroenrinzema/psql-wire/errors"

	"github.com/akkio-inc/igloo/internal/engine"
	"github.com/akkio-inc/igloo/internal/snowflake"
	"github.com/akkio-inc/igloo/internal/sqllex"
	"github.com/akkio-inc/igloo/internal/workload"
)

// postgresOnlySettings are session settings Postgres drivers send when they
// connect, and pg_dump writes at the top of a dump, but DuckDB does not have.
// Igloo accepts them as no-ops so those drivers can connect and dumps load;
// the values Igloo reports at login already match what they ask for, or
// change nothing Igloo has (row_security: Igloo's row access policies apply
// whatever it is set to).
var postgresOnlySettings = map[string]bool{
	"application_name":                    true,
	"bytea_output":                        true,
	"check_function_bodies":               true,
	"client_encoding":                     true,
	"client_min_messages":                 true,
	"datestyle":                           true,
	"default_table_access_method":         true,
	"default_tablespace":                  true,
	"default_with_oids":                   true,
	"extra_float_digits":                  true,
	"idle_in_transaction_session_timeout": true,
	"intervalstyle":                       true,
	"jit":                                 true,
	"lock_timeout":                        true,
	"row_security":                        true,
	"standard_conforming_strings":         true,
	"transaction_timeout":                 true,
	"xmloption":                           true,
}

// setConfig matches SELECT [pg_catalog.]set_config('name', 'value', local),
// as pg_dump writes to set the search path.
var setConfig = regexp.MustCompile(`(?is)^\s*SELECT\s+(?:pg_catalog\.)?set_config\s*\(\s*'([a-z_.]+)'\s*,\s*'((?:[^']|'')*)'\s*,\s*(?:true|false)\s*\)\s*;?\s*$`)

// setConfigCommand carries out set_config(name, value, local) as SET name =
// value, which it is in PostgreSQL, and answers with the value. An empty
// search path, which a dump sets so that only its qualified names resolve,
// is the session's default one, by which they resolve too.
func (s *Server) setConfigCommand(sess *session, text string) (wire.PreparedStatements, bool) {
	m := setConfig.FindStringSubmatch(stripComments(text))
	if m == nil {
		return nil, false
	}
	name, value := strings.ToLower(m[1]), strings.ReplaceAll(m[2], "''", "'")
	set := "SET " + name + " = " + quoteLiteral(value)
	if name == "search_path" && strings.TrimSpace(value) == "" {
		set = "RESET search_path"
	}
	cols := wire.Columns{{Name: "set_config", Oid: pgtype.TextOID, Width: -1}}
	return wire.Prepared(wire.NewStatement(func(ctx context.Context, w wire.DataWriter, _ []wire.Parameter) error {
		if err := s.runScriptStatement(ctx, set, &innerWriter{DataWriter: w}); err != nil {
			return err
		}
		if err := w.Row([]any{value}); err != nil {
			return err
		}
		return w.Complete("SELECT 1")
	}, wire.WithColumns(cols))), true
}

var (
	setStatement = regexp.MustCompile(`(?is)^\s*SET\s+(?:SESSION\s+|LOCAL\s+)?"?([a-z_]+)"?\s*(?:=|\bTO\b)`)
	// JDBC sends this on connect. DuckDB has one isolation level, so there is
	// nothing to change.
	setTransactionCharacteristics = regexp.MustCompile(`(?is)^\s*SET\s+(?:SESSION\s+CHARACTERISTICS\s+AS\s+)?TRANSACTION\s`)
)

// ignoredCommand reports whether query is a Postgres-only command that Igloo
// acknowledges without running, and the command tag to answer with.
func ignoredCommand(query string) (string, bool) {
	query = strings.TrimSpace(stripComments(query))
	if m := setStatement.FindStringSubmatch(query); m != nil && postgresOnlySettings[strings.ToLower(m[1])] {
		return "SET", true
	}
	if setTransactionCharacteristics.MatchString(query) {
		return "SET", true
	}
	return "", false
}

// keywords returns the first n words of query's SQL code in upper case. It
// is used for command tags and messages.
func keywords(query string, n int) []string {
	words := sqllex.CodeWords(query)
	if len(words) > n {
		words = words[:n]
	}
	return words
}

// stripComments removes leading -- and /* */ comments.
func stripComments(query string) string {
	for {
		query = strings.TrimLeftFunc(query, unicode.IsSpace)
		switch {
		case strings.HasPrefix(query, "--"):
			end := strings.IndexAny(query, "\r\n")
			if end < 0 {
				return ""
			}
			query = query[end+1:]
		case strings.HasPrefix(query, "/*"):
			query = query[sqllex.CloseComment(query, 0):]
		default:
			return query
		}
	}
}

// catalogRewrites adapt PostgreSQL-only syntax that psql and drivers use in
// catalog queries into forms DuckDB understands.
var catalogRewrites = []struct {
	re   *regexp.Regexp
	repl string
}{
	// WHERE relname OPERATOR(pg_catalog.~) '^(t)$'
	{regexp.MustCompile(`(?i)OPERATOR\(\s*pg_catalog\.(~|!~|~~|!~~)\s*\)`), "$1"},
	// ... COLLATE pg_catalog.default
	{regexp.MustCompile(`(?i)\s+COLLATE\s+pg_catalog\."?default"?`), ""},
	// x::pg_catalog.regtype. DuckDB has no reg* object-identifier types;
	// psql only uses them to print names, so text is close enough.
	{regexp.MustCompile(`(?i)::\s*(pg_catalog\.)?(regtype|regclass|regproc|regprocedure|regoper|regnamespace|regrole)\b`), "::VARCHAR"},
	// x::pg_catalog.text
	{regexp.MustCompile(`(?i)::\s*pg_catalog\.`), "::"},
	// pg_catalog.array_to_string(...): DuckDB keeps most functions outside
	// its pg_catalog schema but finds every function, including the ones
	// sessionCatalogSetup adds, when unqualified.
	{regexp.MustCompile(`(?i)\bpg_catalog\.(\w+)\s*\(`), "$1("},
	// FROM generate_series(...) s: PostgreSQL lets s name both the row and
	// its single column; DuckDB needs the column alias spelled out.
	{regexp.MustCompile(`(?i)(\bgenerate_series\((?:[^()]|\([^()]*\))*\))\s+s\s*,`), "$1 AS s(s),"},
	// pg_get_expr(expr, relation, pretty): DuckDB's takes no pretty flag.
	{regexp.MustCompile(`(?i)\bpg_get_expr\(([^(),]+),([^(),]+),\s*(?:true|false)\s*\)`), "pg_get_expr($1,$2)"},
	// a.attnum = ANY(ix.indkey) in a LEFT JOIN, as SQLAlchemy 1.4 lists
	// indexes: DuckDB plans ANY over a list as a subquery, which it cannot
	// join that way.
	{regexp.MustCompile(`(?i)\b(\w+\.\w+)\s*=\s*ANY\s*\(\s*(\w+\.\w+)\s*\)`), "list_contains($2, $1)"},
	// information_schema._pg_expandarray(a), as JDBC lists keys.
	{regexp.MustCompile(`(?i)\binformation_schema\s*\.\s*_pg_expandarray\s*\(`), "_pg_expandarray("},
	// json_build_object(k, v, ...), as SQLAlchemy reads identity columns.
	{regexp.MustCompile(`(?i)\bjson_build_object\s*\(`), "json_object("},
	// typreceive != 0: a type's I/O functions are names here, and a
	// missing one is '-', as PostgreSQL prints it.
	{regexp.MustCompile(`(?i)\b(typinput|typoutput|typreceive|typsend)\s*(!=|<>|=)\s*0\b`), "$1 $2 '-'"},
	// proc.oid = typ.typreceive, as Npgsql looks up array types: the names
	// stand in for the functions' OIDs.
	{regexp.MustCompile(`(?i)\b(\w+)\.oid\s*=\s*(\w+)\.(typinput|typoutput|typreceive|typsend)\b`), "$1.proname = $2.$3"},
	// Relations DuckDB's pg_catalog lacks or lacks columns of, which each
	// session defines as temporary views; see sessionRelations.
	{regexp.MustCompile(`(?i)\bpg_catalog\.(` + strings.Join(sessionRelations, "|") + `)\b`), "$1"},
}

// sessionRelations are the catalog relations DuckDB's pg_catalog lacks or
// lacks columns of. Each session defines them as temporary views (see
// sessionCatalogSetup), which are found only unqualified.
var sessionRelations = []string{
	"pg_class", "pg_attribute", "pg_type", "pg_namespace", "pg_database", "pg_roles", "pg_user", "pg_inherits",
	"pg_policy", "pg_trigger", "pg_statistic_ext", "pg_publication", "pg_publication_rel",
	"pg_publication_namespace", "pg_publication_tables", "pg_partitioned_table", "pg_rewrite", "pg_description",
	"pg_matviews", "pg_collation", "pg_index", "pg_opclass", "pg_settings", "pg_range", "pg_proc",
	"pg_stat_user_tables", "pg_tables", "pg_views",
}

// rewriteCatalogNames points names of the system catalogs, quoted or not,
// at the session's versions of them: pg_catalog.name, where name is one of
// sessionRelations or a function, becomes name (Metabase quotes both
// parts), and information_schema.columns becomes
// pg_information_schema_columns, which also fills in udt_schema and udt_name
// for the clients that join them with pg_type, Npgsql and Metabase. Literals,
// comments and every other name are left as written.
func rewriteCatalogNames(query string) string {
	lower := strings.ToLower(query)
	if !strings.Contains(lower, "pg_catalog") && !strings.Contains(lower, "information_schema") {
		return query
	}
	toks := nameTokens(query)
	var out strings.Builder
	last := 0
	for i := 0; i+2 < len(toks); i++ {
		if i > 0 && toks[i-1].dot || !toks[i+1].dot || toks[i+2].name == "" || i+3 < len(toks) && toks[i+3].dot {
			continue
		}
		schema, name := strings.ToLower(toks[i].name), strings.ToLower(toks[i+2].name)
		switch {
		case schema == "information_schema" && name == "columns":
			out.WriteString(query[last:toks[i].start])
			out.WriteString("pg_information_schema_columns")
			last = toks[i+2].end
		case schema == "pg_catalog" && (slices.Contains(sessionRelations, name) || i+3 < len(toks) && query[toks[i+3].start] == '('):
			out.WriteString(query[last:toks[i].start])
			last = toks[i+2].start
		}
	}
	if last == 0 {
		return query
	}
	out.WriteString(query[last:])
	return out.String()
}

// regclassCast matches the cast immediately after a literal or parameter.
var regclassCast = regexp.MustCompile(`(?i)^\s*::\s*(?:pg_catalog\.)?regclass\b`)

// pgFormat matches PostgreSQL's format() with a literal format string that
// has % placeholders.
var pgFormat = regexp.MustCompile(`(?i)\bformat\s*\(\s*('(?:[^']|'')*%(?:[^']|'')*')`)

// castStart and castToRegclass find CAST(x AS REGCLASS), which SQLAlchemy
// writes.
var (
	castStart      = regexp.MustCompile(`(?i)\bCAST\s*\(`)
	castToRegclass = regexp.MustCompile(`(?is)\s+AS\s+(?:pg_catalog\.)?regclass\s*$`)
)

// catalogOIDs are the system catalogs' OIDs in PostgreSQL, which Igloo's
// pg_description uses too.
var catalogOIDs = map[string]int{
	"pg_type": 1247, "pg_attribute": 1249, "pg_proc": 1255, "pg_class": 1259,
	"pg_database": 1262, "pg_namespace": 2615, "pg_constraint": 2606,
	"pg_depend": 2608, "pg_description": 2609, "pg_index": 2610, "pg_rewrite": 2618,
	"pg_trigger": 2620,
}

// rewriteCatalogQuery applies catalogRewrites to the SQL code of queries
// that mention the system catalogs or reg* types. String literals,
// quoted identifiers and comments are left exactly as written, as is every
// other query.
func rewriteCatalogQuery(query string) string {
	lower := strings.ToLower(query)
	query = rewriteCatalogNames(query)
	if !strings.Contains(lower, "pg_") && !strings.Contains(lower, "reg") && !strings.Contains(lower, "information_schema") {
		return query
	}
	// format('%I.%I', schema, name), as Metabase names relations: DuckDB's
	// format takes {} placeholders, its printf %s.
	query = pgFormat.ReplaceAllStringFunc(query, func(m string) string {
		literal := pgFormat.FindStringSubmatch(m)[1]
		if strings.Contains(literal, "{") {
			return m
		}
		return "printf(" + strings.NewReplacer("%I", "%s", "%L", "%s").Replace(literal)
	})
	if strings.Contains(lower, "regclass") {
		query = rewriteRegclassValues(query)
		query = rewriteRegclassCasts(query)
	}
	return sqllex.MapCode(query, func(code string) string {
		for _, r := range catalogRewrites {
			code = r.re.ReplaceAllString(code, r.repl)
		}
		return code
	})
}

// rewriteRegclassValues resolves 'pg_class'::regclass and other catalog
// OIDs directly. Other names and parameters go through pg_regclass.
func rewriteRegclassValues(query string) string {
	var out strings.Builder
	last := 0
	for _, t := range positionedTokens(query) {
		if t.kind != 's' && (t.kind != 'w' || !bareParam.MatchString(t.text)) {
			continue
		}
		cast := regclassCast.FindString(query[t.end:])
		if cast == "" {
			continue
		}
		start := t.start
		if t.kind == 's' && sqllex.HasEscapePrefix(query, start) {
			start--
		}
		out.WriteString(query[last:start])
		if oid, ok := catalogOIDs[strings.TrimPrefix(strings.ToLower(t.text), "pg_catalog.")]; ok {
			out.WriteString(strconv.Itoa(oid))
		} else {
			out.WriteString(regclassCall(query[start:t.end]))
		}
		last = t.end + len(cast)
	}
	if last == 0 {
		return query
	}
	out.WriteString(query[last:])
	return out.String()
}

// rewriteRegclassCasts replaces CAST(x AS REGCLASS) in SQL code with
// pg_regclass(x).
func rewriteRegclassCasts(query string) string {
	for from := 0; ; {
		loc := castStart.FindStringIndex(query[from:])
		if loc == nil {
			return query
		}
		start, open := from+loc[0], from+loc[1]-1
		close, ok := closingParen(query, open)
		if !ok {
			from = open + 1
			continue
		}
		inner := query[open+1 : close]
		m := castToRegclass.FindStringIndex(inner)
		if m == nil || !inCode(query, start) {
			from = open + 1
			continue
		}
		query = query[:start] + regclassCall(inner[:m[0]]) + query[close+1:]
		from = start + len("pg_regclass(")
	}
}

var bareParam = regexp.MustCompile(`^\s*\$\d+\s*$`)

// regclassCall calls pg_regclass on x. A parameter is a relation's name: in
// pg_regclass, DuckDB could not tell its type, nor so the call's.
func regclassCall(x string) string {
	if bareParam.MatchString(x) {
		x = strings.TrimSpace(x) + "::VARCHAR"
	}
	return "pg_regclass(" + x + ")"
}

// inCode reports whether query[at] is SQL code rather than a literal,
// quoted identifier or comment.
func inCode(query string, at int) bool {
	pos := 0
	for _, seg := range sqllex.Segments(query) {
		if at < pos+len(seg.Text) {
			return seg.Kind == sqllex.Code
		}
		pos += len(seg.Text)
	}
	return false
}

// toCharPatterns are the template patterns of PostgreSQL's to_char for
// dates and times, longest first, and DuckDB's strftime specifiers for
// them. FM (fill mode) is dropped: strftime does not pad names.
var toCharPatterns = [][2]string{
	{"%", "%%"}, {"FM", ""}, {"HH24", "%H"}, {"HH12", "%I"}, {"HH", "%I"}, {"IYYY", "%G"}, {"YYYY", "%Y"},
	{"YY", "%y"}, {"Month", "%B"}, {"Mon", "%b"}, {"MM", "%m"}, {"MI", "%M"}, {"MS", "%g"}, {"US", "%f"},
	{"SS", "%S"}, {"DDD", "%j"}, {"DD", "%d"}, {"Day", "%A"}, {"Dy", "%a"}, {"IW", "%V"}, {"AM", "%p"},
	{"PM", "%p"},
}

// toCharMacro defines to_char(value, pattern) for dates and timestamps,
// as Looker formats months ('YYYY-MM') and BI tools label dates.
var toCharMacro = func() string {
	format := "pattern"
	for _, p := range toCharPatterns {
		format = fmt.Sprintf("replace(%s, '%s', '%s')", format, p[0], p[1])
	}
	return "CREATE OR REPLACE TEMP MACRO to_char(value, pattern) AS strftime(value, " + format + ")"
}()

// pgRegclassMacro defines pg_regclass(x), which stands in for x::regclass:
// x itself when it is an OID, the OID PostgreSQL gives a system catalog, or
// the OID of the relation named, perhaps with its schema.
var pgRegclassMacro = func() string {
	names := make([]string, 0, len(catalogOIDs))
	for name := range catalogOIDs {
		names = append(names, name)
	}
	slices.Sort(names)
	var cases strings.Builder
	for _, name := range names {
		fmt.Fprintf(&cases, " WHEN '%s' THEN %d", name, catalogOIDs[name])
	}
	return `CREATE OR REPLACE TEMP MACRO pg_regclass(x) AS coalesce(
		TRY_CAST(x AS BIGINT),
		CASE regexp_replace(lower(x::VARCHAR), '^pg_catalog\.', '')` + cases.String() + ` END,
		(SELECT min(c.oid) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE c.relname = string_split(x::VARCHAR, '.')[-1]
			AND (strpos(x::VARCHAR, '.') = 0 OR n.nspname = string_split(x::VARCHAR, '.')[-2])))`
}()

// sessionUser matches the SQL functions naming the current user. DuckDB
// answers "duckdb" for them; Igloo substitutes the logged-in user. They are
// reserved words, so they cannot be unquoted column names.
var sessionUser = regexp.MustCompile(`(?i)\b(current_user|session_user|current_role)\b(\s*\(\s*\))?`)

// rewriteSessionUser replaces current_user and friends, in SQL code only,
// with the logged-in user's name. One that is a whole item of a select
// list keeps the name PostgreSQL gives its column, current_user,
// session_user or current_role, which DuckDB would otherwise take from the
// literal ('ana'); clients read the column by that name.
func rewriteSessionUser(query, user string) string {
	lower := strings.ToLower(query)
	if !strings.Contains(lower, "current_user") && !strings.Contains(lower, "session_user") &&
		!strings.Contains(lower, "current_role") {
		return query
	}
	name := "'" + strings.ReplaceAll(user, "'", "''") + "'"
	columns := sessionUserItems(query)
	var out strings.Builder
	pos := 0
	for _, seg := range sqllex.Segments(query) {
		start := pos
		pos += len(seg.Text)
		if seg.Kind != sqllex.Code {
			out.WriteString(seg.Text)
			continue
		}
		last := 0
		for _, m := range sessionUser.FindAllStringIndex(seg.Text, -1) {
			out.WriteString(seg.Text[last:m[0]])
			out.WriteString(name)
			if column, ok := columns[start+m[0]]; ok {
				out.WriteString(` AS "` + column + `"`)
			}
			last = m[1]
		}
		out.WriteString(seg.Text[last:])
	}
	return out.String()
}

// selectListEnd are the words that end a select list.
var selectListEnd = map[string]bool{
	"FROM": true, "WHERE": true, "GROUP": true, "HAVING": true, "WINDOW": true, "QUALIFY": true, "ORDER": true,
	"LIMIT": true, "OFFSET": true, "FETCH": true, "UNION": true, "INTERSECT": true, "EXCEPT": true, "INTO": true,
	"ON": true, "RETURNING": true, "USING": true,
}

// sessionUserItems finds the current_user, session_user and current_role
// (with or without parentheses) in query's code that are whole items of a
// select list, as in SELECT current_user or SELECT a, current_role() FROM t,
// and returns, by where each starts, the name PostgreSQL gives its column.
// One with an alias, or in an expression, is left out.
func sessionUserItems(query string) map[int]string {
	var toks []nameTok
	for _, t := range nameTokens(query) {
		if text := query[t.start:t.end]; !strings.HasPrefix(text, "--") && !strings.HasPrefix(text, "/*") {
			toks = append(toks, t)
		}
	}
	word := func(i int) string {
		if i < 0 || i >= len(toks) || toks[i].name == "" || query[toks[i].start] == '"' || sqllex.IsUnicodeQuoted(query[toks[i].start:toks[i].end]) {
			return ""
		}
		return strings.ToUpper(toks[i].name)
	}
	punct := func(i int) byte {
		if i < 0 || i >= len(toks) || toks[i].name != "" || toks[i].end-toks[i].start != 1 {
			return 0
		}
		return query[toks[i].start]
	}
	out := map[int]string{}
	// inList says, for each level of brackets, whether the tokens are in a
	// select list there.
	inList := []bool{false}
	for i := 0; i < len(toks); i++ {
		top := len(inList) - 1
		switch w := word(i); {
		case punct(i) == '(' || punct(i) == '[' || punct(i) == '{':
			inList = append(inList, false)
		case punct(i) == ')' || punct(i) == ']' || punct(i) == '}':
			if top > 0 {
				inList = inList[:top]
			}
		case w == "SELECT":
			inList[top] = true
		case selectListEnd[w]:
			inList[top] = false
		case w == "CURRENT_USER" || w == "SESSION_USER" || w == "CURRENT_ROLE":
			end := i
			if punct(i+1) == '(' && punct(i+2) == ')' {
				end = i + 2
			}
			before, after := word(i-1), word(end+1)
			starts := before == "SELECT" || before == "DISTINCT" || before == "ALL" || punct(i-1) == ','
			ends := end+1 == len(toks) || selectListEnd[after] || punct(end+1) == ',' || punct(end+1) == ')' || punct(end+1) == ';'
			if inList[top] && starts && ends {
				out[toks[i].start] = strings.ToLower(w)
			}
			i = end
		}
	}
	return out
}

// historyViews are the views of the history, the usage, the policies and
// the catalog (see engine.CatalogViews), data retentions and erasure
// requests, in the local database's schema
// engine.HistorySchema.
var historyViews = append([]string{"query_history", "login_history", "task_history", "load_history", "alert_history", "usage",
	"policy_references", "tag_references", "data_retention", "erasure_requests"}, engine.CatalogViews()...)

// informationSchemaViews are the views of information_schema that Igloo
// adds owners, comments and sizes to, or has Snowflake's of, functions and
// procedures (see engine.InformationSchemaView).
var informationSchemaViews = []string{"schemata", "tables", "functions", "procedures"}

// isHistoryView reports whether name is one of historyViews.
func isHistoryView(name string) bool {
	return slices.ContainsFunc(historyViews, func(v string) bool { return strings.EqualFold(v, name) })
}

// rewriteHistoryRefs points igloo.query_history, igloo.login_history and
// the other historyViews at the local database, where the views are,
// whatever the session's search path, and information_schema.schemata,
// tables, functions and procedures at Igloo's versions of them. Literals,
// comments and every other name are left as written.
func rewriteHistoryRefs(query, local string) string {
	lower := strings.ToLower(query)
	if !(strings.Contains(lower, engine.HistorySchema) &&
		slices.ContainsFunc(historyViews, func(v string) bool { return strings.Contains(lower, v) })) &&
		!strings.Contains(lower, "information_schema") {
		return query
	}
	toks := nameTokens(query)
	var out strings.Builder
	last := 0
	for i := 0; i+2 < len(toks); i++ {
		if i > 0 && toks[i-1].dot || !toks[i+1].dot || i+3 < len(toks) && toks[i+3].dot {
			continue
		}
		switch schema, name := toks[i].name, toks[i+2].name; {
		case strings.EqualFold(schema, engine.HistorySchema) && isHistoryView(name):
			out.WriteString(query[last:toks[i].start])
			out.WriteString(quoteIdent(local) + "." + quoteIdent(engine.HistorySchema))
			last = toks[i].end
		case strings.EqualFold(schema, "information_schema") &&
			slices.ContainsFunc(informationSchemaViews, func(v string) bool { return strings.EqualFold(v, name) }):
			out.WriteString(query[last:toks[i].start])
			out.WriteString(quoteIdent(local) + "." + quoteIdent(engine.HistorySchema) + "." +
				quoteIdent(engine.InformationSchemaView(strings.ToLower(name))))
			last = toks[i+2].end
		}
	}
	if last == 0 {
		return query
	}
	out.WriteString(query[last:])
	return out.String()
}

// Direct references to DuckDB's system catalog get its original column
// layout, with the same access checks as the client compatibility views.
func rewriteNativeCatalogRefs(query, local string) string {
	if !strings.Contains(strings.ToLower(query), "system") {
		return query
	}
	toks := nameTokens(query)
	var out strings.Builder
	last := 0
	for i := 0; i+4 < len(toks); i++ {
		if !strings.EqualFold(toks[i].name, "system") || i > 0 && toks[i-1].dot ||
			!toks[i+1].dot || !toks[i+3].dot {
			continue
		}
		name := strings.ToLower(toks[i+4].name)
		switch strings.ToLower(toks[i+2].name) {
		case "information_schema":
			if name != "schemata" && name != "tables" && name != "columns" {
				continue
			}
			out.WriteString(query[last:toks[i].start])
			out.WriteString(quoteIdent(local) + "." + quoteIdent(engine.HistorySchema) + "." +
				quoteIdent(engine.NativeInformationSchemaView(name)))
			last = toks[i+4].end
		case "pg_catalog":
			if !slices.Contains(sessionRelations, name) && name != "pg_get_viewdef" {
				continue
			}
			out.WriteString(query[last:toks[i].start])
			last = toks[i+2].start
		}
	}
	if last == 0 {
		return query
	}
	out.WriteString(query[last:])
	return out.String()
}

// rewriteShowTables also handles SHOW used as a subquery. Its ordinary form
// lists distinct names on DuckDB's search path. The expanded form preserves
// DuckDB's column lists, types and temporary flag.
func rewriteShowTables(query, local string) string {
	if !strings.Contains(strings.ToLower(query), "show") {
		return query
	}
	var out strings.Builder
	last := 0
	toks := nameTokens(query)
	for i, tok := range toks {
		if !strings.EqualFold(tok.name, "show") || tok.start < last {
			continue
		}
		if i > 0 {
			prev := toks[i-1]
			p := query[prev.start:prev.end]
			if p != "(" && p != ";" && !strings.EqualFold(p, "EXPLAIN") && !strings.EqualFold(p, "AS") &&
				!strings.EqualFold(p, "ANALYZE") {
				continue
			}
		}
		sc := scanner{s: query, i: tok.start}
		if !sc.keywords("SHOW") {
			continue
		}
		all := sc.keywords("ALL")
		if !sc.keywords("TABLES") {
			continue
		}
		var replacement string
		if all {
			replacement = "SELECT * FROM temp.main.pg_show_all_tables"
		} else {
			filter := "system.main.in_search_path(table_catalog, table_schema)"
			if sc.keywords("FROM") {
				name, ok := sc.name()
				if !ok || len(name) > 2 {
					continue
				}
				db := "system.main.lower(table_catalog)"
				schema := "system.main.lower(table_schema)"
				target := quoteLiteral(strings.ToLower(name[0]))
				if len(name) == 2 {
					filter = db + " = " + target + " AND " + schema + " = " + quoteLiteral(strings.ToLower(name[1]))
				} else {
					filter = db + " = " + target + " OR (" + schema + " = " + target +
						" AND table_catalog = system.main.current_database() AND NOT EXISTS " +
						"(SELECT 1 FROM temp.main.pg_database WHERE system.main.lower(datname) = " + target + "))"
				}
			}
			replacement = "SELECT DISTINCT table_name AS name FROM " + quoteIdent(local) + "." +
				quoteIdent(engine.HistorySchema) + "." + quoteIdent(engine.NativeInformationSchemaView("tables")) +
				" WHERE " + filter + " ORDER BY name"
		}
		out.WriteString(query[last:tok.start])
		out.WriteString(replacement)
		last = sc.i
	}
	if last == 0 {
		return query
	}
	out.WriteString(query[last:])
	return out.String()
}

// nameTok is a name, a dot, or (with neither) anything else in a query.
type nameTok struct {
	start, end int
	name       string
	dot        bool
}

// nameTokens splits query into names, dots and other tokens, for rewrites
// of qualified names. Quoted names are unquoted and white space is left
// out; a comment is a token of its own.
func nameTokens(query string) []nameTok {
	var toks []nameTok
	pos := 0
	for _, seg := range sqllex.Segments(query) {
		start := pos
		pos += len(seg.Text)
		switch seg.Kind {
		case sqllex.Comment:
			continue
		case sqllex.Ident:
			if len(seg.Text) >= 2 {
				toks = append(toks, nameTok{start: start, end: pos, name: sqllex.UnquoteIdent(seg.Text)})
			}
		case sqllex.Code:
			for i := 0; i < len(seg.Text); {
				c := seg.Text[i]
				switch {
				case unicode.IsSpace(rune(c)):
					i++
				case c == '.':
					toks = append(toks, nameTok{start: start + i, end: start + i + 1, dot: true})
					i++
				case sqllex.IdentByte(c) && (c < '0' || c > '9'):
					j := i
					for j < len(seg.Text) && sqllex.IdentByte(seg.Text[j]) {
						j++
					}
					toks = append(toks, nameTok{start: start + i, end: start + j, name: seg.Text[i:j]})
					i = j
				default:
					toks = append(toks, nameTok{start: start + i, end: start + i + 1})
					i++
				}
			}
		default:
			toks = append(toks, nameTok{start: start, end: pos})
		}
	}
	return toks
}

// systemSchemas are the schemas DuckDB keeps once, outside every database.
var systemSchemas = []string{"information_schema", "pg_catalog"}

// rewriteSystemSchemaRefs drops the database from catalog.information_schema.x
// and catalog.pg_catalog.x, where catalog is the Iceberg catalog's name.
// PostgreSQL clients qualify these schemas with the database they connected
// to (dbt does, with the database named in its profile); DuckDB has them
// only in its system database. Literals, comments and every other name are
// left as written.
func rewriteSystemSchemaRefs(query, catalog string) string {
	if catalog == "" || !strings.Contains(strings.ToLower(query), strings.ToLower(catalog)) {
		return query
	}
	toks := nameTokens(query)
	var out strings.Builder
	last := 0
	for i := 0; i+3 < len(toks); i++ {
		if !strings.EqualFold(toks[i].name, catalog) || i > 0 && toks[i-1].dot || !toks[i+1].dot ||
			!slices.ContainsFunc(systemSchemas, func(s string) bool { return strings.EqualFold(s, toks[i+2].name) }) ||
			!toks[i+3].dot {
			continue
		}
		out.WriteString(query[last:toks[i].start])
		last = toks[i+2].start
	}
	if last == 0 {
		return query
	}
	out.WriteString(query[last:])
	return out.String()
}

// sessionCatalogSetup creates, for one session, the PostgreSQL catalog
// functions and relations that psql's \d commands need and DuckDB lacks.
// Relations Igloo has no use for (policies, triggers, publications) are
// empty. user owns everything, as far as clients can tell. rb says DuckDB
// has Igloo's rb extension loaded (see snowflake.MacrosFor).
func sessionCatalogSetup(user string, superuser bool, version string, rb bool) []string {
	name := "'" + strings.ReplaceAll(user, "'", "''") + "'"
	return append([]string{
		"CREATE OR REPLACE TEMP MACRO pg_get_userbyid(id) AS " + name,
		// Tools parse version() for "PostgreSQL <major>.<minor>"; 15 matches
		// the server_version Igloo reports at login.
		"CREATE OR REPLACE TEMP MACRO version() AS 'PostgreSQL 15.0 (Igloo " +
			strings.ReplaceAll(version, "'", "''") + ", DuckDB ' || (SELECT library_version FROM pragma_version()) || ')'",
		"CREATE OR REPLACE TEMP MACRO pg_encoding_to_char(e) AS 'UTF8'",
		// Definitions of objects Iceberg tables do not have (indexes,
		// triggers, rules, partitions, statistics) and storage sizes the
		// catalog does not track.
		`CREATE OR REPLACE TEMP MACRO pg_get_statisticsobjdef_columns(oid) AS NULL::VARCHAR`,
		`CREATE OR REPLACE TEMP MACRO pg_get_statisticsobjdef(oid) AS NULL::VARCHAR`,
		`CREATE OR REPLACE TEMP MACRO pg_get_indexdef(oid) AS NULL::VARCHAR, (oid, col, pretty) AS NULL::VARCHAR`,
		`CREATE OR REPLACE TEMP MACRO pg_get_triggerdef(oid) AS NULL::VARCHAR, (oid, pretty) AS NULL::VARCHAR`,
		`CREATE OR REPLACE TEMP MACRO pg_get_ruledef(oid) AS NULL::VARCHAR, (oid, pretty) AS NULL::VARCHAR`,
		`CREATE OR REPLACE TEMP MACRO pg_get_partkeydef(oid) AS NULL::VARCHAR`,
		`CREATE OR REPLACE TEMP MACRO pg_get_partition_constraintdef(oid) AS NULL::VARCHAR`,
		`CREATE OR REPLACE TEMP MACRO pg_get_serial_sequence(t, c) AS NULL::VARCHAR`,
		`CREATE OR REPLACE TEMP MACRO pg_tablespace_location(oid) AS ''`,
		`CREATE OR REPLACE TEMP MACRO pg_relation_is_publishable(oid) AS false`,
		`CREATE OR REPLACE TEMP MACRO pg_table_size(oid) AS NULL::BIGINT`,
		`CREATE OR REPLACE TEMP MACRO pg_relation_size(oid) AS NULL::BIGINT, (oid, fork) AS NULL::BIGINT`,
		`CREATE OR REPLACE TEMP MACRO pg_total_relation_size(oid) AS NULL::BIGINT`,
		`CREATE OR REPLACE TEMP MACRO pg_backend_pid() AS 0`,
		`CREATE OR REPLACE TEMP MACRO pg_is_in_recovery() AS false`,
		// Igloo has no advisory locks, so a session holds none to release.
		// asyncpg's pool calls this when a connection is released.
		`CREATE OR REPLACE TEMP MACRO pg_advisory_unlock_all() AS NULL::VARCHAR`,
		`CREATE OR REPLACE TEMP MACRO array_upper(arr, dim) AS len(arr)`,
		`CREATE OR REPLACE TEMP MACRO array_lower(arr, dim) AS CASE WHEN len(arr) > 0 THEN 1 END`,
		`CREATE OR REPLACE TEMP MACRO quote_ident(s) AS '"' || replace(s, '"', '""') || '"'`,
		`CREATE OR REPLACE TEMP MACRO pg_get_function_result(oid) AS NULL::VARCHAR`,
		`CREATE OR REPLACE TEMP MACRO pg_get_function_arguments(oid) AS NULL::VARCHAR`,
		`CREATE OR REPLACE TEMP MACRO pg_get_function_identity_arguments(oid) AS NULL::VARCHAR`,
		// DuckDB's pg_attribute reports DuckDB's internal type ids, which
		// do not match the PostgreSQL OIDs in pg_type, so clients joining
		// the two (JDBC's getColumns, BI schema browsers) lose columns.
		// These versions report the types Igloo actually sends: see
		// wireType.
		pgNamespaceView,
		pgTypeView,
		pgAttributeView,
		`CREATE OR REPLACE TEMP VIEW pg_show_all_tables AS SELECT t.* REPLACE (
			list_filter(column_names, col -> NOT col ILIKE '\_igloo\_id\_%' ESCAPE '\') AS column_names,
			list_filter(column_types, (typ, i) -> NOT t.column_names[i] ILIKE '\_igloo\_id\_%' ESCAPE '\') AS column_types)
			FROM (SHOW ALL TABLES) t
			WHERE system.main.igloo_metadata_visible(t."database", t."schema", t.name)`,
		formatTypeMacro,
		// Comments, which DuckDB does not read from Iceberg metadata; see
		// igloo_comments().
		pgDescriptionView,
		`CREATE OR REPLACE TEMP MACRO obj_description(obj) AS
			(SELECT description FROM pg_description d WHERE d.objoid = obj AND d.objsubid = 0 LIMIT 1),
			(obj, catalog_name) AS
			(SELECT description FROM pg_description d WHERE d.objoid = obj AND d.objsubid = 0 LIMIT 1)`,
		`CREATE OR REPLACE TEMP MACRO col_description(obj, column_number) AS
			(SELECT description FROM pg_description d WHERE d.objoid = obj AND d.objsubid = column_number LIMIT 1)`,
		// The schema OID on a relation must be the one pg_namespace exposes,
		// including for a local mirror of an Iceberg view.
		`CREATE OR REPLACE TEMP VIEW pg_class AS SELECT c.* REPLACE (NULL::VARCHAR[] AS reloptions,
			n.oid AS relnamespace),
			false AS relforcerowsecurity
			FROM system.pg_catalog.pg_class c
			JOIN system.main.duckdb_schemas() s ON s.oid = c.relnamespace
			JOIN temp.main.pg_namespace n ON n.nspname = CASE WHEN s.database_name = 'temp' THEN 'pg_temp' ELSE s.schema_name END
			LEFT JOIN system.main.duckdb_indexes() i ON c.relkind = 'i' AND i.index_oid = c.oid AND i.schema_oid = s.oid
			WHERE system.main.igloo_metadata_visible(s.database_name, s.schema_name,
				CASE WHEN c.relkind = 'i' THEN i.table_name ELSE c.relname END)`,
		`CREATE OR REPLACE TEMP VIEW pg_tables AS SELECT schema_name AS schemaname, table_name AS tablename,
			'duckdb' AS tableowner, NULL AS tablespace, index_count > 0 AS hasindexes, false AS hasrules, false AS hastriggers
			FROM system.main.duckdb_tables() WHERE system.main.igloo_metadata_visible(database_name, schema_name, table_name)`,
		`CREATE OR REPLACE TEMP VIEW pg_views AS SELECT schema_name AS schemaname, view_name AS viewname,
			'duckdb' AS viewowner, sql AS definition FROM system.main.duckdb_views()
			WHERE system.main.igloo_metadata_visible(database_name, schema_name, view_name)`,
		fmt.Sprintf(`CREATE OR REPLACE TEMP MACRO pg_my_temp_schema() AS %d`, pgTempNamespace),
		`CREATE OR REPLACE TEMP MACRO pg_is_other_temp_schema(oid) AS false`,
		`CREATE OR REPLACE TEMP VIEW pg_database AS SELECT *, 6 AS encoding, 0::BIGINT AS datdba,
			'c' AS datlocprovider, 'C' AS datcollate, 'C' AS datctype, NULL::VARCHAR AS daticulocale,
			NULL::VARCHAR AS datlocale, NULL::VARCHAR AS daticurules, NULL::VARCHAR AS datcollversion,
			-1 AS datconnlimit, 0::BIGINT AS dattablespace, NULL::VARCHAR[] AS datacl
			FROM system.pg_catalog.pg_database WHERE system.main.igloo_metadata_visible(datname, '', '')`,
		fmt.Sprintf(`CREATE OR REPLACE TEMP VIEW pg_roles AS SELECT
			0::BIGINT AS oid, %[1]s AS rolname, %[2]t AS rolsuper, true AS rolinherit,
			%[2]t AS rolcreaterole, %[2]t AS rolcreatedb, true AS rolcanlogin,
			false AS rolreplication, -1 AS rolconnlimit, NULL::TIMESTAMPTZ AS rolvaliduntil,
			false AS rolbypassrls, NULL::VARCHAR[] AS rolconfig`, name, superuser),
		`CREATE OR REPLACE TEMP VIEW pg_user AS SELECT rolname AS usename, 0::BIGINT AS usesysid,
			rolcreatedb AS usecreatedb, rolsuper AS usesuper FROM pg_roles`,
		`CREATE OR REPLACE TEMP VIEW pg_inherits AS SELECT 0::BIGINT AS inhrelid, 0::BIGINT AS inhparent,
			0 AS inhseqno, false AS inhdetachpending WHERE false`,
		`CREATE OR REPLACE TEMP VIEW pg_policy AS SELECT 0::BIGINT AS oid, ''::VARCHAR AS polname,
			0::BIGINT AS polrelid, ''::VARCHAR AS polcmd, true AS polpermissive, []::BIGINT[] AS polroles,
			NULL::VARCHAR AS polqual, NULL::VARCHAR AS polwithcheck WHERE false`,
		`CREATE OR REPLACE TEMP VIEW pg_trigger AS SELECT 0::BIGINT AS oid, 0::BIGINT AS tgrelid,
			''::VARCHAR AS tgname, false AS tgisinternal, ''::VARCHAR AS tgenabled, 0::BIGINT AS tgparentid WHERE false`,
		`CREATE OR REPLACE TEMP VIEW pg_statistic_ext AS SELECT 0::BIGINT AS oid, 0::BIGINT AS stxrelid,
			''::VARCHAR AS stxname, 0::BIGINT AS stxnamespace, []::VARCHAR[] AS stxkind, -1 AS stxstattarget WHERE false`,
		`CREATE OR REPLACE TEMP VIEW pg_publication AS SELECT 0::BIGINT AS oid, ''::VARCHAR AS pubname,
			false AS puballtables WHERE false`,
		`CREATE OR REPLACE TEMP VIEW pg_publication_rel AS SELECT 0::BIGINT AS oid, 0::BIGINT AS prpubid,
			0::BIGINT AS prrelid, NULL::VARCHAR AS prqual, NULL::SMALLINT[] AS prattrs WHERE false`,
		`CREATE OR REPLACE TEMP VIEW pg_publication_namespace AS SELECT 0::BIGINT AS oid, 0::BIGINT AS pnpubid,
			0::BIGINT AS pnnspid WHERE false`,
		`CREATE OR REPLACE TEMP VIEW pg_publication_tables AS SELECT ''::VARCHAR AS pubname,
			''::VARCHAR AS schemaname, ''::VARCHAR AS tablename WHERE false`,
		`CREATE OR REPLACE TEMP VIEW pg_partitioned_table AS SELECT 0::BIGINT AS partrelid WHERE false`,
		`CREATE OR REPLACE TEMP VIEW pg_rewrite AS SELECT 0::BIGINT AS oid, 0::BIGINT AS ev_class,
			''::VARCHAR AS rulename WHERE false`,
		// dbt lists materialized views along with tables and views.
		`CREATE OR REPLACE TEMP VIEW pg_matviews AS SELECT ''::VARCHAR AS schemaname, ''::VARCHAR AS matviewname,
			''::VARCHAR AS matviewowner, NULL::VARCHAR AS tablespace, false AS hasindexes,
			false AS ispopulated, ''::VARCHAR AS definition WHERE false`,
		// Collations and indexes, with the columns SQLAlchemy reads.
		`CREATE OR REPLACE TEMP VIEW pg_collation AS SELECT 0::BIGINT AS oid, ''::VARCHAR AS collname,
			0::BIGINT AS collnamespace, 0::BIGINT AS collowner, 'c' AS collprovider, true AS collisdeterministic,
			6 AS collencoding, 'C' AS collcollate, 'C' AS collctype, NULL::VARCHAR AS colliculocale,
			NULL::VARCHAR AS collicurules, NULL::VARCHAR AS collversion WHERE false`,
		`CREATE OR REPLACE TEMP VIEW pg_index AS SELECT 0::BIGINT AS indexrelid, 0::BIGINT AS indrelid,
			0::SMALLINT AS indnatts, 0::SMALLINT AS indnkeyatts, false AS indisunique, false AS indnullsnotdistinct,
			false AS indisprimary, false AS indisexclusion, true AS indimmediate, false AS indisclustered,
			true AS indisvalid, false AS indcheckxmin, true AS indisready, true AS indislive, false AS indisreplident,
			[]::SMALLINT[] AS indkey, []::BIGINT[] AS indcollation, []::BIGINT[] AS indclass,
			[]::SMALLINT[] AS indoption, NULL::VARCHAR AS indexprs, NULL::VARCHAR AS indpred WHERE false`,
		// Column comments too, which DuckDB does not read from Iceberg
		// metadata, as information_schema.tables has table comments (see
		// engine.InformationSchemaView), also as COMMENT, Snowflake's name
		// for them. The catalog's comment comes first: a comment DuckDB
		// holds can be one replaced since.
		`CREATE OR REPLACE TEMP VIEW pg_information_schema_columns AS SELECT c.* REPLACE (
			'pg_catalog' AS udt_schema, (SELECT typname FROM pg_type WHERE oid = (` + pgTypeOID + `)) AS udt_name,
			coalesce(k.comment, c.column_comment) AS column_comment),
			coalesce(k.comment, c.column_comment) AS comment
			FROM system.information_schema.columns c
			LEFT JOIN system.main.igloo_comments() k ON k.table_catalog = c.table_catalog AND k.table_schema = c.table_schema
				AND k.table_name = c.table_name AND k.column_name = c.column_name
			WHERE NOT c.column_name ILIKE '\_igloo\_id\_%' ESCAPE '\'
				AND system.main.igloo_metadata_visible(c.table_catalog, c.table_schema, c.table_name)`,
		// Metabase's row count estimates; Iceberg tables have none here.
		`CREATE OR REPLACE TEMP VIEW pg_stat_user_tables AS SELECT 0::BIGINT AS relid, ''::VARCHAR AS schemaname,
			''::VARCHAR AS relname, 0::BIGINT AS seq_scan, 0::BIGINT AS idx_scan, 0::BIGINT AS n_live_tup,
			0::BIGINT AS n_dead_tup, NULL::TIMESTAMPTZ AS last_vacuum, NULL::TIMESTAMPTZ AS last_analyze WHERE false`,
		// Npgsql loads types with their ranges and I/O functions.
		`CREATE OR REPLACE TEMP VIEW pg_range AS SELECT 0::BIGINT AS rngtypid, 0::BIGINT AS rngsubtype,
			0::BIGINT AS rngmultitypid, 0::BIGINT AS rngcollation, 0::BIGINT AS rngsubopc,
			NULL::VARCHAR AS rngcanonical, NULL::VARCHAR AS rngsubdiff WHERE false`,
		`CREATE OR REPLACE TEMP VIEW pg_proc AS SELECT p.* FROM system.pg_catalog.pg_proc p
			JOIN system.main.duckdb_schemas() s ON s.oid = p.pronamespace
			WHERE system.main.igloo_metadata_visible(s.database_name, s.schema_name, p.proname)
			UNION ALL BY NAME SELECT proname, ` + fmt.Sprint(pgCatalogNamespace) + `::BIGINT AS pronamespace,
				'f' AS prokind, false AS proretset
			FROM (SELECT typreceive FROM pg_type UNION ALL SELECT typsend FROM pg_type) t(proname)`,
		`CREATE OR REPLACE TEMP VIEW pg_opclass AS SELECT 0::BIGINT AS oid, 0::BIGINT AS opcmethod, ''::VARCHAR AS opcname,
			0::BIGINT AS opcnamespace, 0::BIGINT AS opcowner, 0::BIGINT AS opcfamily, 0::BIGINT AS opcintype,
			false AS opcdefault, 0::BIGINT AS opckeytype WHERE false`,
		// psycopg looks types up by name, as SQLAlchemy does for hstore.
		`CREATE OR REPLACE TEMP MACRO to_regtype(name) AS (SELECT oid FROM pg_type WHERE typname = name)`,
		pgRegclassMacro,
		pgSettingMacro,
		// DuckDB's settings and the PostgreSQL ones drivers read, such as
		// JDBC's max_index_keys.
		`CREATE OR REPLACE TEMP VIEW pg_settings AS
			SELECT name, setting, NULL::VARCHAR AS unit, NULL::VARCHAR AS category, short_desc,
				NULL::VARCHAR AS extra_desc, 'user' AS context, vartype, 'default' AS source
			FROM pg_catalog.pg_settings
			UNION ALL SELECT * FROM (VALUES ('max_index_keys', '32', NULL, NULL, 'Shows the maximum number of index keys.',
				NULL, 'internal', 'integer', 'default')) t
			UNION ALL SELECT name, pg_setting(name), NULL, NULL, '', NULL, 'internal', 'string', 'default'
				FROM (VALUES ` + pgSettingNames() + `) t(name)`,
		// A row (x, n) per element of an array: its value and position.
		`CREATE OR REPLACE TEMP MACRO _pg_expandarray(arr) AS
			unnest(list_transform(range(1, len(arr) + 1), i -> {'x': arr[i], 'n': i}))`,
		toCharMacro,
		`CREATE OR REPLACE TEMP MACRO pg_get_viewdef(p_oid) AS ` + visibleViewDefinition +
			`, (p_oid, pretty) AS ` + visibleViewDefinition,
		// The sf_ macros that statements translated from Snowflake's
		// dialect call, in every session: views, tasks and the like
		// created in that dialect keep calling them.
	}, snowflake.MacrosFor(rb)...)
}

// showSetting matches SHOW of one setting, SHOW TRANSACTION ISOLATION LEVEL
// included.
var showSetting = regexp.MustCompile(`(?is)^\s*SHOW\s+(TRANSACTION\s+ISOLATION\s+LEVEL|"?[a-z_]+"?)\s*;?\s*$`)

// showName matches SHOW of one name, which PostgreSQL reads as a setting
// to show and DuckDB as a table to describe.
var showName = regexp.MustCompile(`(?is)^SHOW\s+("(?:[^"]|"")+"|[a-z_][a-z0-9_$]*)\s*;?\s*$`)

// setParameter matches SET name = value, SET name TO value and RESET name,
// with or without a scope, and gives the name.
var setParameter = regexp.MustCompile(`(?is)^(?:SET\s+(?:(?:SESSION|LOCAL|GLOBAL)\s+)?("(?:[^"]|"")+"|[a-z_][a-z0-9_$]*)\s*(?:=|\bTO\b)|` +
	`RESET\s+(?:(?:SESSION|LOCAL|GLOBAL)\s+)?("(?:[^"]|"")+"|[a-z_][a-z0-9_$]*)\s*;?\s*$)`)

// unrecognizedParameter is PostgreSQL's error for a setting it does not
// have.
func unrecognizedParameter(name string) error {
	return pgerror.WithCode(fmt.Errorf("unrecognized configuration parameter %q", name), codes.UndefinedObject)
}

// shownParameterError turns DuckDB's error for SHOW name, when there is no
// table called name to describe, into PostgreSQL's for a setting it does
// not have (42704), rather than a missing table's (42P01). Igloo answers
// SHOW of the PostgreSQL settings it knows itself (showCommand). isSetting
// says whether DuckDB has a setting of the name, read with
// current_setting instead.
func shownParameterError(query string, err error, isSetting func(name string) bool) error {
	m := showName.FindStringSubmatch(stripComments(query))
	if m == nil || err == nil {
		return err
	}
	name := unquoteName(m[1])
	if !strings.Contains(strings.ToLower(err.Error()), "table with name "+strings.ToLower(name)+" does not exist") {
		return err
	}
	out := unrecognizedParameter(name)
	if isSetting(strings.ToLower(name)) {
		out = pgerror.WithHint(out, fmt.Sprintf("SHOW %s describes a table called %[1]s, as in DuckDB; "+
			"read DuckDB's setting with SELECT current_setting(%s)", name, quoteLiteral(name)))
	}
	return out
}

// unknownParameter refuses SET or RESET of a parameter that neither DuckDB
// nor Igloo has, with PostgreSQL's error (42704). It runs before the check
// of the user's role, which would otherwise refuse it as needing admin,
// the role that may change DuckDB's settings other than sessionSettings.
// Igloo's own parameters, such as sql_dialect, are handled before.
func (s *Server) unknownParameter(ctx context.Context, sess *session, query string) error {
	m := setParameter.FindStringSubmatch(stripComments(query))
	if m == nil {
		return nil
	}
	name := unquoteName(m[1] + m[2])
	lower := strings.ToLower(name)
	if lower == "all" || settingNames[lower] {
		return nil
	}
	known, err := queryStrings(ctx, sess, "SELECT name FROM system.main.duckdb_settings() WHERE system.main.lower(name) = $1", lower)
	if err != nil || len(known) > 0 {
		return nil
	}
	return unrecognizedParameter(name)
}

// pgSettings are the PostgreSQL settings that drivers and tools read with
// SHOW, as SQLAlchemy and JDBC do the isolation level, under PostgreSQL's
// names for them. DuckDB has none of them: SHOW name describes a table.
// An empty value is read from the session (see showCommand).
var pgSettings = map[string]struct{ name, value string }{
	// DuckDB transactions see a snapshot, as in PostgreSQL's REPEATABLE
	// READ, and fail with 40001 when another commits a conflicting change.
	"transaction isolation level":   {"transaction_isolation", "repeatable read"},
	"transaction_isolation":         {"transaction_isolation", "repeatable read"},
	"default_transaction_isolation": {"default_transaction_isolation", "repeatable read"},
	"transaction_read_only":         {"transaction_read_only", "off"},
	"default_transaction_read_only": {"default_transaction_read_only", "off"},
	"standard_conforming_strings":   {"standard_conforming_strings", "on"},
	"server_version":                {"server_version", "15.0"},
	"server_version_num":            {"server_version_num", "150000"},
	"server_encoding":               {"server_encoding", "UTF8"},
	"client_encoding":               {"client_encoding", "UTF8"},
	"datestyle":                     {"DateStyle", "ISO, MDY"},
	"intervalstyle":                 {"IntervalStyle", "postgres"},
	"integer_datetimes":             {"integer_datetimes", "on"},
	"max_identifier_length":         {"max_identifier_length", "63"},
	"lc_collate":                    {"lc_collate", "C"},
	"lc_ctype":                      {"lc_ctype", "C"},
	"default_table_access_method":   {"default_table_access_method", "heap"},
	"timezone":                      {"TimeZone", ""},
	"search_path":                   {"search_path", ""},
	"application_name":              {"application_name", ""},
	"is_superuser":                  {"is_superuser", ""},
}

// currentSetting matches current_setting('name') and current_setting($n).
var currentSetting = regexp.MustCompile(`(?i)^current_setting\s*\(\s*('[^']*'|\$\d+)(\s*::\s*\w+)?\s*\)`)

// rewriteCurrentSetting answers current_setting of the PostgreSQL settings
// in pgSettings, which DuckDB does not have, and current_setting of a
// parameter, which DuckDB refuses (SQLAlchemy reads
// default_table_access_method so): through pg_setting (see
// sessionCatalogSetup). DuckDB's own settings, named in literals, are left
// to DuckDB.
func rewriteCurrentSetting(query string) string {
	if !strings.Contains(strings.ToLower(query), "current_setting") {
		return query
	}
	var out strings.Builder
	last := 0
	for _, t := range positionedTokens(query) {
		if t.kind != 'w' || t.text != "CURRENT_SETTING" {
			continue
		}
		m := currentSetting.FindStringSubmatch(query[t.start:])
		if m == nil {
			continue
		}
		arg := m[1]
		if strings.HasPrefix(arg, "$") {
			arg += "::VARCHAR"
		} else if pgSettings[strings.ToLower(strings.Trim(arg, "'"))].value == "" {
			continue
		}
		out.WriteString(query[last:t.start])
		out.WriteString("pg_setting(" + arg + ")")
		last = t.start + len(m[0])
	}
	if last == 0 {
		return query
	}
	out.WriteString(query[last:])
	return out.String()
}

// staticSettings lists the settings in pgSettings that do not depend on the
// session, sorted.
func staticSettings() []string {
	var names []string
	for name, s := range pgSettings {
		if s.value != "" && !strings.Contains(name, " ") {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// pgSettingNames lists staticSettings as SQL VALUES rows.
func pgSettingNames() string {
	rows := make([]string, 0, len(pgSettings))
	for _, name := range staticSettings() {
		rows = append(rows, "('"+pgSettings[name].name+"')")
	}
	return strings.Join(rows, ", ")
}

// pgSettingMacro defines pg_setting(name), the value of a setting in
// pgSettings that does not depend on the session, or NULL.
var pgSettingMacro = func() string {
	var cases strings.Builder
	for _, name := range staticSettings() {
		fmt.Fprintf(&cases, " WHEN '%s' THEN '%s'", name, pgSettings[name].value)
	}
	return "CREATE OR REPLACE TEMP MACRO pg_setting(name) AS CASE lower(name)" + cases.String() + " END"
}()

var (
	setStatementTimeout   = regexp.MustCompile(`(?is)^\s*SET\s+(?:SESSION\s+|LOCAL\s+)?statement_timeout\s*(?:=|\bTO\b)\s*(.*?)\s*;?\s*$`)
	resetStatementTimeout = regexp.MustCompile(`(?is)^\s*RESET\s+statement_timeout\s*;?\s*$`)
	showStatementTimeout  = regexp.MustCompile(`(?is)^\s*SHOW\s+statement_timeout\s*;?\s*$`)
	setQueuedTimeout      = regexp.MustCompile(`(?is)^\s*SET\s+(?:SESSION\s+|LOCAL\s+)?statement_queued_timeout\s*(?:=|\bTO\b)\s*(.*?)\s*;?\s*$`)
	resetQueuedTimeout    = regexp.MustCompile(`(?is)^\s*RESET\s+statement_queued_timeout\s*;?\s*$`)
	showQueuedTimeout     = regexp.MustCompile(`(?is)^\s*SHOW\s+statement_queued_timeout\s*;?\s*$`)
)

// parseStatementTimeout parses a PostgreSQL statement_timeout value: a
// number of milliseconds, or a quoted number with a unit ('30s', '5min').
// Zero means no timeout; DEFAULT means the server default.
func parseStatementTimeout(value string) (d time.Duration, isDefault bool, err error) {
	if strings.EqualFold(strings.Trim(strings.TrimSpace(value), `'"`), "default") {
		return 0, true, nil
	}
	d, err = workload.ParseTimeout(value)
	return d, false, err
}

// formatTimeout renders a timeout the way PostgreSQL's SHOW does.
func formatTimeout(d time.Duration) string { return workload.FormatTimeout(d) }

// pgCatalogNamespace is the OID clients see for the pg_catalog schema, which
// DuckDB's pg_namespace does not list.
const pgCatalogNamespace = 11

// pgTempNamespace is the OID clients see for the schema of the session's
// temporary objects, which PostgreSQL calls pg_temp_N and DuckDB keeps in
// its temp database. Ibis looks temporary views up there.
const pgTempNamespace = 99

const visibleViewDefinition = `(SELECT v.sql FROM system.main.duckdb_views() v
	WHERE v.view_oid = p_oid AND system.main.igloo_metadata_visible(v.database_name, v.schema_name, v.view_name))`

// PostgreSQL addresses schemas by name within one database. Give matching
// names (including a schema with local mirror views) one stable visible OID.
var pgNamespaceView = fmt.Sprintf(`CREATE OR REPLACE TEMP VIEW pg_namespace AS
	SELECT CASE nspname WHEN 'pg_catalog' THEN %d WHEN 'pg_temp' THEN %d
		ELSE coalesce(min(oid) FILTER (WHERE database_name = current_database()), min(oid)) END AS oid,
		nspname, 0 AS nspowner, NULL AS nspacl
	FROM (SELECT oid, database_name, CASE WHEN database_name = 'temp' THEN 'pg_temp' ELSE schema_name END AS nspname
		FROM system.main.duckdb_schemas() WHERE system.main.igloo_metadata_visible(database_name, schema_name, '')) s
	GROUP BY nspname`, pgCatalogNamespace, pgTempNamespace)

// pgTypes lists the PostgreSQL types Igloo sends: oid, name, length and
// category.
var pgTypes = []struct {
	oid      int
	name     string
	length   int
	category string
}{
	{16, "bool", 1, "B"}, {17, "bytea", -1, "U"}, {18, "char", 1, "S"}, {19, "name", 64, "S"},
	{20, "int8", 8, "N"}, {21, "int2", 2, "N"}, {23, "int4", 4, "N"}, {25, "text", -1, "S"},
	{26, "oid", 4, "N"}, {114, "json", -1, "U"}, {700, "float4", 4, "N"}, {701, "float8", 8, "N"},
	{1042, "bpchar", -1, "S"}, {1043, "varchar", -1, "S"}, {1082, "date", 4, "D"},
	{1083, "time", 8, "D"}, {1114, "timestamp", 8, "D"}, {1184, "timestamptz", 8, "D"},
	{1186, "interval", 16, "T"}, {1266, "timetz", 12, "D"}, {1700, "numeric", -1, "N"},
	{2950, "uuid", 16, "U"},
}

// pgTypeView lists pgTypes, with PostgreSQL's names for their binary I/O
// functions, by which ADBC tells types apart.
var pgTypeView = func() string {
	rows := make([]string, len(pgTypes))
	for i, t := range pgTypes {
		rows[i] = fmt.Sprintf("(%d, '%s', %d, '%s')", t.oid, t.name, t.length, t.category)
	}
	return fmt.Sprintf(`CREATE OR REPLACE TEMP VIEW pg_type AS SELECT
		oid::BIGINT AS oid, typname, %d::BIGINT AS typnamespace, 0::BIGINT AS typowner,
		typlen::SMALLINT AS typlen, typlen > 0 AS typbyval, 'b' AS typtype, typcategory,
		false AS typispreferred, true AS typisdefined, ',' AS typdelim, 0::BIGINT AS typrelid,
		0::BIGINT AS typelem, 0::BIGINT AS typarray, typname || 'in' AS typinput,
		typname || 'out' AS typoutput,
		typname || CASE WHEN oid IN (114, 1082, 1083, 1114, 1184, 1186, 1266, 1700, 2950) THEN '_recv' ELSE 'recv' END AS typreceive,
		typname || CASE WHEN oid IN (114, 1082, 1083, 1114, 1184, 1186, 1266, 1700, 2950) THEN '_send' ELSE 'send' END AS typsend,
		'd' AS typalign, 'p' AS typstorage, false AS typnotnull,
		0::BIGINT AS typbasetype, -1 AS typtypmod, 0 AS typndims, 0::BIGINT AS typcollation,
		NULL::VARCHAR AS typdefault, NULL::VARCHAR[] AS typacl
		FROM (VALUES %s) t(oid, typname, typlen, typcategory)`,
		pgCatalogNamespace, strings.Join(rows, ", "))
}()

// pgTypeOID maps a duckdb_columns() data_type to the PostgreSQL OID that
// wireType sends for it.
const pgTypeOID = `CASE
	WHEN data_type = 'BOOLEAN' THEN 16
	WHEN data_type IN ('TINYINT', 'SMALLINT', 'UTINYINT') THEN 21
	WHEN data_type IN ('INTEGER', 'USMALLINT') THEN 23
	WHEN data_type IN ('BIGINT', 'UINTEGER') THEN 20
	WHEN data_type IN ('UBIGINT', 'HUGEINT', 'UHUGEINT', 'BIGNUM') OR data_type LIKE 'DECIMAL%' THEN 1700
	WHEN data_type = 'FLOAT' THEN 700
	WHEN data_type = 'DOUBLE' THEN 701
	WHEN data_type = 'BLOB' THEN 17
	WHEN data_type = 'UUID' THEN 2950
	WHEN data_type = 'DATE' THEN 1082
	WHEN data_type = 'TIME' THEN 1083
	WHEN data_type = 'TIMESTAMP WITH TIME ZONE' THEN 1184
	WHEN data_type LIKE 'TIMESTAMP%' THEN 1114
	WHEN data_type = 'INTERVAL' THEN 1186
	WHEN data_type = 'JSON' OR data_type LIKE '%[]' OR data_type LIKE '%]'
		OR data_type LIKE 'STRUCT%' OR data_type LIKE 'MAP%' OR data_type LIKE 'UNION%' THEN 114
	ELSE 25
END`

// pgAttributeView is DuckDB's pg_attribute with PostgreSQL type OIDs and
// numeric type modifiers ((precision << 16 | scale) + 4).
var pgAttributeView = `CREATE OR REPLACE TEMP VIEW pg_attribute AS SELECT
	table_oid AS attrelid, column_name AS attname, (` + pgTypeOID + `)::BIGINT AS atttypid,
	0 AS attstattarget, -1::SMALLINT AS attlen, column_index AS attnum, 0 AS attndims, -1 AS attcacheoff,
	CASE WHEN data_type LIKE 'DECIMAL%' THEN (numeric_precision << 16 | numeric_scale) + 4 ELSE -1 END AS atttypmod,
	false AS attbyval, 'x' AS attstorage, 'i' AS attalign, NOT is_nullable AS attnotnull,
	column_default IS NOT NULL AS atthasdef, false AS atthasmissing, '' AS attidentity,
	'' AS attgenerated, false AS attisdropped, true AS attislocal, 0 AS attinhcount,
	0::BIGINT AS attcollation, NULL::VARCHAR AS attcompression, NULL::VARCHAR[] AS attacl,
	NULL::VARCHAR[] AS attoptions, NULL::VARCHAR[] AS attfdwoptions, NULL::VARCHAR AS attmissingval
	FROM system.main.duckdb_columns() WHERE NOT column_name ILIKE '\_igloo\_id\_%' ESCAPE '\'
	AND system.main.igloo_metadata_visible(database_name, schema_name, table_name)`

// formatTypeMacro renders type names as PostgreSQL does, for the OIDs in
// pgTypeView.
const formatTypeMacro = `CREATE OR REPLACE TEMP MACRO format_type(type_oid, typemod) AS CASE type_oid
	WHEN 16 THEN 'boolean' WHEN 17 THEN 'bytea' WHEN 20 THEN 'bigint' WHEN 21 THEN 'smallint'
	WHEN 23 THEN 'integer' WHEN 25 THEN 'text' WHEN 114 THEN 'json' WHEN 700 THEN 'real'
	WHEN 701 THEN 'double precision' WHEN 1043 THEN 'character varying' WHEN 1082 THEN 'date'
	WHEN 1083 THEN 'time without time zone' WHEN 1114 THEN 'timestamp without time zone'
	WHEN 1184 THEN 'timestamp with time zone' WHEN 1186 THEN 'interval' WHEN 2950 THEN 'uuid'
	WHEN 1700 THEN CASE WHEN typemod > 4
		THEN 'numeric(' || ((typemod - 4) >> 16) || ',' || ((typemod - 4) & 65535) || ')'
		ELSE 'numeric' END
	ELSE (SELECT typname FROM pg_type WHERE oid = type_oid)
END`

// pgDescriptionView lists the comments igloo_comments() reports under the
// OIDs that pg_class, pg_attribute and pg_namespace give the tables, views,
// columns and schemas.
const pgDescriptionView = `CREATE OR REPLACE TEMP VIEW pg_description AS
	WITH comments AS MATERIALIZED (SELECT * FROM system.main.igloo_comments())
	SELECT t.table_oid::BIGINT AS objoid, 1259::BIGINT AS classoid, 0 AS objsubid, c.comment AS description
	FROM comments c JOIN system.main.duckdb_tables() t ON t.database_name = c.table_catalog
		AND t.schema_name = c.table_schema AND t.table_name = c.table_name
	WHERE c.column_name IS NULL AND system.main.igloo_metadata_visible(t.database_name, t.schema_name, t.table_name)
	UNION ALL
	SELECT v.view_oid::BIGINT, 1259::BIGINT, 0, c.comment
	FROM comments c JOIN system.main.duckdb_views() v ON v.database_name = c.table_catalog
		AND v.schema_name = c.table_schema AND v.view_name = c.table_name
	WHERE c.column_name IS NULL AND system.main.igloo_metadata_visible(v.database_name, v.schema_name, v.view_name)
	UNION ALL
	SELECT col.table_oid::BIGINT, 1259::BIGINT, col.column_index, c.comment
	FROM comments c JOIN system.main.duckdb_columns() col ON col.database_name = c.table_catalog
		AND col.schema_name = c.table_schema AND col.table_name = c.table_name
		AND lower(col.column_name) = lower(c.column_name)
	WHERE c.column_name IS NOT NULL AND system.main.igloo_metadata_visible(col.database_name, col.schema_name, col.table_name)
	UNION ALL
	SELECT s.oid::BIGINT, 2615::BIGINT, 0, c.comment
	FROM comments c JOIN system.main.duckdb_schemas() s ON s.database_name = c.table_catalog
		AND s.schema_name = c.table_schema
	WHERE c.table_name IS NULL AND system.main.igloo_metadata_visible(s.database_name, s.schema_name, '')`
