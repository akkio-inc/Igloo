package pgwire

import (
	"context"
	"regexp"
	"strings"
)

// A SELECT of a bare decimal integer has no expressions to bind to names.
// Match the entire prepared text. Anything else follows the usual plan check.
var integerSelect = regexp.MustCompile(`(?i)^[ \t\n\r]*select[ \t\n\r]+[0-9]+[ \t\n\r]*;?[ \t\n\r]*$`)

// readSyntaxCache keeps the unbound references from DuckDB's parse. It never
// contains a plan, a resolved object or a grant decision. A replacement view
// is parsed by its new text, and every name is resolved in the current session.
type readSyntaxCache struct {
	settings uint64
	refs     map[string][]tableRef
}

const maxReadCacheSQL = 4096

func (r *resolver) readSyntax(text string) (*astWalk, error) {
	// The resolver for history supplies its own parser and has no session.
	// Don't retain large SQL, argument expressions, or a policy's nonce.
	var cache *readSyntaxCache
	if r.sess != nil && r.parse == nil && !r.lenient && r.policyMarker == "" && len(text) <= maxReadCacheSQL {
		cache = &r.sess.syntax
		if cache.settings != r.sess.settingGen {
			clear(cache.refs)
			cache.settings = r.sess.settingGen
		}
		if refs, ok := cache.refs[text]; ok {
			return &astWalk{refs: refs}, nil
		}
	}
	ast, err := r.serialize(text)
	if err != nil {
		return nil, err
	}
	w := &astWalk{}
	w.walk(ast, nil)
	if cache != nil && len(w.functions) == 0 && len(w.tableFunctions) == 0 {
		if cache.refs == nil || len(cache.refs) >= 32 {
			cache.refs = make(map[string][]tableRef)
		}
		cache.refs[text] = w.refs
	}
	return w, nil
}

type tableFunctionList struct {
	gen, ddl uint64
	stamp    string
	names    map[string]bool
}

// DuckDB may autoload an extension while binding the user's SQL. Observe the
// loaded set after EXPLAIN, even when there was no explicit LOAD or other DDL.
// This listing has one row per extension and does not enumerate the functions.
func (s *Server) visibleTableFunctions(ctx context.Context, sess *session) (map[string]bool, error) {
	defer s.shareCatalog(sess)()
	gen := s.resultGeneration()
	shared := !sess.tempMacros && !sess.inTx
	list := sess.tableFns
	if shared {
		list = s.tableFns.Load()
	}
	current := list != nil && list.gen == gen && (shared || list.ddl == sess.ddlCount)
	// DuckDB cannot re-enable external access once disabled. A list built
	// under lockdown outside a transaction needs no DuckDB call to reuse.
	if current && !sess.inTx && list.stamp == "false" {
		return list.names, nil
	}
	stamp := "SELECT system.main.current_setting('enable_external_access')::VARCHAR"
	if sess.inTx {
		// Keep the private list within the actual DuckDB snapshot, including
		// a block restarted by outsideTransaction or rollbackTo.
		stamp += " || ':' || system.main.current_transaction_id()::VARCHAR"
	}
	state, err := queryStrings(ctx, sess, stamp)
	if err != nil {
		return nil, err
	}
	// In the sandbox no extension can load from disk, and even listing
	// installed extensions would try to walk a forbidden directory.
	if strings.HasPrefix(state[0], "true") {
		ext, err := queryStrings(ctx, sess, "SELECT extension_name FROM system.main.duckdb_extensions() WHERE loaded ORDER BY extension_name")
		if err != nil {
			return nil, err
		}
		state = append(state, ext...)
	}
	key := strings.Join(state, "\x00")
	if current && list.stamp == key {
		return list.names, nil
	}
	query := `SELECT DISTINCT system.main.lower(function_name) FROM system.main.duckdb_functions()
		WHERE function_type IN ('table', 'table_macro')`
	if shared {
		// Session setup creates scalar macros. Only sessions with private
		// macros can have table macros in temp, and they never publish here.
		query += " AND database_name <> 'temp'"
	}
	names, err := queryStrings(ctx, sess, query)
	if err != nil {
		return nil, err
	}
	list = &tableFunctionList{gen: gen, stamp: key, ddl: sess.ddlCount, names: make(map[string]bool, len(names))}
	for _, name := range names {
		list.names[name] = true
	}
	if shared {
		s.tableFns.Store(list)
	} else {
		sess.tableFns = list
	}
	return list.names, nil
}
