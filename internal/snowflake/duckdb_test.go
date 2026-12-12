package snowflake

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/duckdb/duckdb-go/v2"
)

// runCase is a Snowflake statement and what Snowflake returns for it.
type runCase struct {
	name string
	sql  string
	// want is the result, one string per row, values separated by "|", as
	// format writes them; wantErr, if set, is part of the error instead.
	want    []string
	wantErr string
	// types are the DuckDB types of the result's columns, when they matter.
	types []string
	// cols are the result's column names as ColumnName presents them.
	cols []string
	// implicit translates with Options.Implicit.
	implicit bool
}

// session opens a DuckDB connection with the macros defined.
func session(t testing.TB) *sql.Conn {
	t.Helper()
	return sessionFor(t, false)
}

func sessionFor(t testing.TB, native bool) *sql.Conn {
	t.Helper()
	dsn := ""
	if native {
		dsn = "?allow_unsigned_extensions=true"
	}
	db, err := sql.Open("duckdb", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if _, err := conn.ExecContext(ctx, "SET TimeZone = 'UTC'"); err != nil {
		t.Fatal(err)
	}
	if native {
		rb := os.Getenv("IGLOO_TEST_RB_EXTENSION")
		if rb == "" {
			t.Skip("IGLOO_TEST_RB_EXTENSION is not set")
		}
		if _, err := conn.ExecContext(ctx, "LOAD "+quoteString(rb)); err != nil {
			t.Fatal(err)
		}
	}
	for _, m := range MacrosFor(native) {
		if _, err := conn.ExecContext(ctx, m); err != nil {
			t.Fatalf("%v\n%s", err, m)
		}
	}
	return conn
}

// format writes a value as the tests expect it. duckdb-go decodes JSON
// values, a JSON null to nil, so JSON is written as JSON again.
func format(v any, typ string) string {
	if typ == "JSON" && v != nil {
		b, err := json.Marshal(v)
		if err == nil {
			return string(b)
		}
	}
	switch v := v.(type) {
	case nil:
		return "NULL"
	case string:
		return v
	case []byte:
		return fmt.Sprintf("\\x%x", v)
	case bool:
		return strconv.FormatBool(v)
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case float32:
		return strconv.FormatFloat(float64(v), 'f', -1, 32)
	case *big.Int:
		return v.String()
	case duckdb.Decimal:
		s := new(big.Int).Abs(v.Value).String()
		if v.Scale > 0 {
			for len(s) <= int(v.Scale) {
				s = "0" + s
			}
			s = s[:len(s)-int(v.Scale)] + "." + s[len(s)-int(v.Scale):]
		}
		if v.Value.Sign() < 0 {
			s = "-" + s
		}
		return s
	case duckdb.Interval:
		return fmt.Sprintf("%d months %d days %d us", v.Months, v.Days, v.Micros)
	case time.Time:
		switch {
		case typ == "DATE":
			return v.Format("2006-01-02")
		case typ == "TIME":
			return v.Format("15:04:05.999999")
		case strings.HasPrefix(typ, "TIMESTAMP WITH TIME ZONE") || typ == "TIMESTAMPTZ":
			return v.UTC().Format("2006-01-02 15:04:05.999999Z")
		}
		return v.Format("2006-01-02 15:04:05.999999")
	case int, int8, int16, int32, int64, uint8, uint16, uint32, uint64:
		return fmt.Sprint(v)
	}
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}

// run translates and runs c.sql, comparing the result with c's.
func run(t *testing.T, conn *sql.Conn, c runCase) {
	t.Helper()
	ctx := context.Background()
	res, err := Translate(c.sql, Options{IsSetting: func(n string) bool { return n == "timezone" }, Implicit: c.implicit})
	if err != nil {
		if c.wantErr != "" && strings.Contains(err.Error(), c.wantErr) {
			return
		}
		t.Fatalf("translate %s: %v", c.sql, err)
	}
	rows, err := conn.QueryContext(ctx, res.SQL)
	if err != nil {
		if c.wantErr != "" && strings.Contains(err.Error(), c.wantErr) {
			return
		}
		t.Fatalf("%v\nSnowflake: %s\nDuckDB:    %s", err, c.sql, res.SQL)
	}
	defer rows.Close()
	if c.wantErr != "" {
		for rows.Next() {
		}
		if err := rows.Err(); err != nil && strings.Contains(err.Error(), c.wantErr) {
			return
		}
		t.Fatalf("want an error with %q\nDuckDB: %s", c.wantErr, res.SQL)
	}
	types, err := rows.ColumnTypes()
	if err != nil {
		t.Fatal(err)
	}
	names, _ := rows.Columns()
	var got []string
	for rows.Next() {
		vals := make([]any, len(types))
		ptrs := make([]any, len(types))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		parts := make([]string, len(vals))
		for i, v := range vals {
			parts[i] = format(v, types[i].DatabaseTypeName())
		}
		got = append(got, strings.Join(parts, "|"))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%v\nSnowflake: %s\nDuckDB:    %s", err, c.sql, res.SQL)
	}
	if strings.Join(got, "\n") != strings.Join(c.want, "\n") {
		t.Errorf("got\n  %s\nwant\n  %s\nSnowflake: %s\nDuckDB:    %s", strings.Join(got, "\n  "),
			strings.Join(c.want, "\n  "), c.sql, res.SQL)
	}
	for i, typ := range c.types {
		if i < len(types) && typ != "" && types[i].DatabaseTypeName() != typ {
			t.Errorf("column %d is %s, want %s\nDuckDB: %s", i+1, types[i].DatabaseTypeName(), typ, res.SQL)
		}
	}
	for i, name := range c.cols {
		if i < len(names) && ColumnName(names[i], res.Quoted) != name {
			t.Errorf("column %d is named %q, want %q\nDuckDB: %s", i+1, ColumnName(names[i], res.Quoted), name, res.SQL)
		}
	}
}

var _ driver.Value // keep database/sql/driver for Scan helpers

// TestAgainstSnowflake runs translated statements on DuckDB and compares
// their results with what Snowflake returned for the same statements
// (recorded from Snowflake; see the comments).
func TestAgainstSnowflake(t *testing.T) {
	conn := session(t)
	for _, c := range snowflakeCases {
		t.Run(c.name, func(t *testing.T) { run(t, conn, c) })
	}
}

// tokenSearch is the original SEARCH translation, including its NULL and
// empty-list behavior. text and terms are DuckDB expressions.
func tokenSearch(text, terms, mode string) string {
	hay, needle := "sf_search_tokens("+text+")", "sf_search_tokens("+terms+")"
	switch mode {
	case "OR":
		return "list_has_any(" + hay + ", " + needle + ")"
	case "AND":
		return "list_has_all(" + hay + ", " + needle + ")"
	case "PHRASE":
		return "contains(' ' || array_to_string(" + hay + ", ' ') || ' ', ' ' || array_to_string(" + needle + ", ' ') || ' ')"
	}
	panic(mode)
}

func TestSearchMatchesTokens(t *testing.T) {
	conn := session(t)
	ctx := context.Background()
	_, err := conn.ExecContext(ctx, `CREATE TABLE search_inputs AS
		SELECT id, s, tail,
			CASE WHEN id = 1 THEN NULL WHEN id = 2 THEN [] ELSE [s, tail] END AS words,
			CASE WHEN id = 1 THEN NULL WHEN id = 2 THEN 'null'::JSON WHEN id % 2 = 0 THEN json_array(s, tail)
				ELSE json_object('word', s, 'tail', tail) END AS doc
		FROM (VALUES (1, NULL, NULL), (2, '', ''), (3, ' -- ', '?!'), (4, 'one', 'TWO'),
			(5, 'one__TWO', NULL), (6, 'stone twos', 'one'), (7, 'two one', 'two'), (8, 'one.ONE', 'one'),
			(9, 'CAFÉ', '東京'), (10, '東京—CAFÉ Ⅸ ½² ٣', 'Σςσ'), (11, 'café', 'é'), (12, 'İ ẞ 𑼂', '𞓰'),
			(13, 'aꟋb Ᲊ', 'Ɤ'), (14, 'aɤb', 'ᲊ'), (15, 'Ɤ', NULL), (16, 'l''été', 'a+b'),
			(17, 'one' || chr(10) || 'two', 'one2'), (18, 'one2', 'one'), (19, NULL, 'one two'),
			(20, '東京', 'Ⅸ'), (21, 'one' || chr(0) || 'two', 'two')) AS v(id, s, tail)`)
	if err != nil {
		t.Fatal(err)
	}
	check := func(t *testing.T, predicate, reference string) string {
		t.Helper()
		q := translate(t, "SELECT *, "+predicate+" AS hit FROM search_inputs").SQL
		diff := rowsOf(t, conn, "SELECT id, hit, "+reference+" AS expected FROM ("+q+") WHERE hit IS DISTINCT FROM expected")
		if diff != "" {
			t.Errorf("%s differs from token lists (row, result, expected):\n%s", predicate, diff)
		}
		return q
	}
	targets := []struct {
		arg     string
		columns []string
	}{
		{"s", []string{"s"}}, {"words", []string{"words"}}, {"doc", []string{"doc"}},
		{"(s, tail)", []string{"s", "tail"}},
	}
	reference := func(columns []string, terms, mode string) string {
		var predicates []string
		for _, column := range columns {
			predicates = append(predicates, tokenSearch("CAST("+column+" AS VARCHAR)", terms, mode))
		}
		return "(" + strings.Join(predicates, " OR ") + ")"
	}
	for _, target := range targets {
		for _, mode := range []string{"OR", "AND", "PHRASE"} {
			t.Run(target.arg+"/"+mode, func(t *testing.T) {
				var calls, references []string
				for _, term := range []string{"", "  ", "---?!", "one", "one ONE", "oNe.+two", "two one", "one2",
					"CAFÉ 東京", "東京", "café", "Ⅸ ½² ٣", "Σςσ", "İ ẞ", "𑼂 𞓰", "aꟋb", "Ɤ", "Ᲊ", "🫠", "l'été", "null"} {
					lit := quoteString(term)
					calls = append(calls, "SEARCH("+target.arg+", "+lit+", SEARCH_MODE => '"+mode+"')")
					references = append(references, reference(target.columns, lit, mode))
				}
				const from = " FROM search_inputs ORDER BY id"
				got := nativeRows(t, conn, "SELECT "+strings.Join(calls, ", ")+from)
				want := rowsOf(t, conn, "SELECT "+strings.Join(references, ", ")+from)
				if got != want {
					t.Error("literal results differ from token lists")
					for i, call := range calls {
						check(t, call, references[i])
					}
				}
				q := check(t, "SEARCH("+target.arg+", tail, SEARCH_MODE => '"+mode+"')", reference(target.columns, "tail", mode))
				if strings.Count(q, "sf_search_tokens(") != 1+len(target.columns) {
					t.Errorf("computed terms should still tokenize both arguments: %s", q)
				}
			})
		}
	}
	t.Run("disjunctions", func(t *testing.T) {
		for _, target := range targets {
			a, b, d := "SEARCH("+target.arg+", 'one two', SEARCH_MODE => 'PHRASE')", "SEARCH("+target.arg+", 'aꟋb')", "SEARCH("+target.arg+", 'one2')"
			x, y, z := reference(target.columns, "'one two'", "PHRASE"), reference(target.columns, "'aꟋb'", "OR"), reference(target.columns, "'one2'", "OR")
			for _, c := range []struct{ predicate, reference string }{
				{a + " OR " + b + " OR " + d, x + " OR " + y + " OR " + z},
				{"NOT (" + a + " OR (" + b + " OR " + d + "))", "NOT (" + x + " OR (" + y + " OR " + z + "))"},
				{a + " OR " + b + " AND id % 2 = 0", x + " OR " + y + " AND id % 2 = 0"},
			} {
				check(t, c.predicate, c.reference)
			}
		}
		for _, c := range []struct{ term, mode string }{{"---", "PHRASE"}, {"Ɤ", "PHRASE"}, {"🫠", "OR"}, {"東京", "OR"}} {
			term := quoteString(c.term)
			check(t, "SEARCH(s, "+term+", SEARCH_MODE => '"+c.mode+"') OR SEARCH(s, 'one')",
				tokenSearch("s", term, c.mode)+" OR "+tokenSearch("s", "'one'", "OR"))
		}
		var calls, reference []string
		for _, term := range []string{"東京", "Ⅸ ½²", "٣", "Σςσ", "é", "𑼂", "𞓰", "Ɤ", "Ᲊ", "🫠"} {
			lit := quoteString(term)
			calls = append(calls, "SEARCH(s, "+lit+", SEARCH_MODE => 'PHRASE')")
			reference = append(reference, tokenSearch("s", lit, "PHRASE"))
		}
		check(t, strings.Join(calls, " OR "), strings.Join(reference, " OR "))
	})
	t.Run("constant Unicode patterns", func(t *testing.T) {
		for _, mode := range []string{"OR", "AND", "PHRASE"} {
			q := translate(t, "SELECT id FROM search_inputs WHERE SEARCH(s, 'CAFÉ 東京', SEARCH_MODE => '"+mode+"')").SQL
			plan := explain(t, conn, q)
			if !strings.Contains(plan, "regexp_matches") || strings.Contains(plan, "regexp_split") || strings.Contains(plan, "regexp_extract_all") {
				t.Errorf("%s should fold the literal tokens to regexes:\n%s", mode, plan)
			}
		}
	})
}

// Each sequence counts evaluations of one target expression. Terms split
// between columns can satisfy OR alone.
func TestSearchEvaluatesTargetOnce(t *testing.T) {
	conn := session(t)
	const tail = "amber clay fern moss oak pine reed sage elm ash birch cedar maple willow"
	for _, mode := range []string{"OR", "AND", "PHRASE"} {
		for _, c := range []struct{ name, head, needle string }{
			{"ASCII", "iris kite", "iris kite"},
			{"Unicode target", "!İris/Kite", "iris kite"},
			{"Unicode literal", "iris kite", "İris Kite"},
			{"Unicode token tables", "aꟋb", "aꟋb"},
		} {
			t.Run(mode+"/"+c.name, func(t *testing.T) {
				if _, err := conn.ExecContext(t.Context(), `CREATE OR REPLACE SEQUENCE scalar_reads;
					CREATE OR REPLACE SEQUENCE left_reads; CREATE OR REPLACE SEQUENCE right_reads`); err != nil {
					t.Fatal(err)
				}
				once := func(seq, value string) string {
					return "CASE WHEN nextval('" + seq + "') = 1 THEN " + quoteString(value) + " END"
				}
				scalar := once("scalar_reads", c.head+" "+tail)
				tuple := "(" + once("left_reads", c.head) + ", " + once("right_reads", tail) + ")"
				args := ", " + quoteString(c.needle+" "+tail) + ", SEARCH_MODE => '" + mode + "')"
				run(t, conn, runCase{sql: "SELECT SEARCH(" + scalar + args + ", SEARCH(" + tuple + args, want: []string{fmt.Sprintf("true|%t", mode == "OR")}})
				run(t, conn, runCase{sql: "SELECT currval('scalar_reads'), currval('left_reads'), currval('right_reads')", want: []string{"1|1|1"}})
			})
		}
	}
	t.Run("distinct calls on a volatile target", func(t *testing.T) {
		if _, err := conn.ExecContext(t.Context(), "CREATE SEQUENCE call_reads"); err != nil {
			t.Fatal(err)
		}
		// All three phrases match the third value. Merging calls would lose
		// that value, even if the optimizer changed their evaluation order.
		const target = "CASE WHEN nextval('call_reads') = 3 THEN 'iris kite amber clay fern moss' END"
		var calls []string
		for _, term := range []string{"iris kite amber clay", "kite amber clay fern", "amber clay fern moss"} {
			calls = append(calls, "SEARCH("+target+", "+quoteString(term)+", SEARCH_MODE => 'PHRASE')")
		}
		run(t, conn, runCase{sql: "SELECT " + strings.Join(calls, " OR "), want: []string{"true"}})
		run(t, conn, runCase{sql: "SELECT currval('call_reads')", want: []string{"3"}})
	})
}

func TestSearchEmptyTokens(t *testing.T) {
	run(t, session(t), runCase{sql: `SELECT SEARCH(s, '---'), SEARCH(s, '---', SEARCH_MODE => 'AND'),
		SEARCH(s, '---', SEARCH_MODE => 'PHRASE'), SEARCH(s, 'one', SEARCH_MODE => 'PHRASE')
		FROM (VALUES (1, NULL), (2, ''), (3, '---'), (4, 'one')) v(id, s) ORDER BY id`,
		want: []string{"NULL|NULL|NULL|NULL", "false|true|true|false", "false|true|true|false", "false|true|false|true"}})
}

// A long phrase, or a disjunction of individually small phrases, can
// exceed RE2's compiled-program limit after expanding the token boundaries.
func TestSearchLargePattern(t *testing.T) {
	conn := session(t)
	long := strings.TrimSpace(strings.Repeat("a b ", 256))
	part := strings.TrimSpace(strings.Repeat("a b ", 16))
	if _, err := conn.ExecContext(t.Context(), `CREATE TABLE search_long AS
		SELECT * FROM (VALUES (1, ?), (2, ?), (3, 'no'), (4, NULL),
			(5, '東京—' || ?), (6, '東京' || ?), (7, ''), (8, '?!')) t(id, s)`, long, "p18 "+part, long, long); err != nil {
		t.Fatal(err)
	}
	var medium []string
	for i := range 20 {
		medium = append(medium, fmt.Sprintf("p%d %s", i, part))
	}
	for _, terms := range [][]string{{long}, medium, {long, "東京 " + long, "---"}} {
		predicate, reference := searchPhraseDisjunction(terms)
		const from = " AS hit FROM search_long ORDER BY id"
		got := nativeRows(t, conn, "SELECT "+predicate+from)
		want := rowsOf(t, conn, "SELECT "+reference+from)
		if got != want {
			t.Errorf("%d phrases: got %s, want %s", len(terms), got, want)
		}
	}
	t.Run("exceeds ASCII regex program limit", func(t *testing.T) {
		phrase := strings.Repeat("a ", 1<<16) + "z"
		inputs := []string{phrase, "界" + phrase, "界—" + phrase, "other"}
		q := translate(t, "SELECT s, SEARCH(s, "+quoteString(phrase)+", SEARCH_MODE => 'PHRASE') AS hit FROM unnest(?) t(s)").SQL
		var differences int
		err := conn.QueryRowContext(t.Context(), "SELECT count(*) FROM ("+q+") WHERE hit IS DISTINCT FROM "+
			tokenSearch("s", "?", "PHRASE"), inputs, phrase).Scan(&differences)
		if err != nil || differences != 0 {
			t.Fatalf("oversized phrase differed on %d rows: %v", differences, err)
		}
	})
}

func searchPhraseDisjunction(terms []string) (predicate, reference string) {
	var calls, original []string
	for _, term := range terms {
		lit := quoteString(term)
		calls = append(calls, "SEARCH(s, "+lit+", SEARCH_MODE => 'PHRASE')")
		original = append(original, tokenSearch("s", lit, "PHRASE"))
	}
	return strings.Join(calls, " OR "), strings.Join(original, " OR ")
}

func TestSearchLongPhraseDisjunction(t *testing.T) {
	conn := session(t)
	const (
		first  = "iris kite amber clay fern moss oak pine reed sage elm ash birch cedar maple willow"
		second = "a quiet stream winds past the old stone arch where two narrow paths meet by clear water"
		third  = "paper boats drift under the low bridge as a small flock turns above the pale lake"
		mixed  = "café 東京 Ⅸ ½² ٣ cafe\u0301 noir ferns grow along the paths near the old stone bridge"
	)
	if _, err := conn.ExecContext(t.Context(), "CREATE TABLE search_phrases(id INTEGER, s VARCHAR)"); err != nil {
		t.Fatal(err)
	}
	// Include a match for each arm, along with near misses where
	// treating a Unicode letter or number as punctuation would match.
	inputs := []any{first, strings.ToUpper(second), third, mixed,
		"—İris/Kite" + strings.TrimPrefix(first, "iris kite") + "!",
		"İris Kite" + strings.TrimPrefix(first, "iris kite"),
		strings.Replace(mixed, "cafe\u0301 noir", "CAFE\u0301NOIR", 1),
		strings.ReplaceAll(first, " ", "._?!"), "世" + first, first + "²",
		strings.Replace(first, "kite amber", "kite東京amber", 1),
		strings.Replace(first, "iris kite", "iris\u0301kite", 1),
		first + "tail", "tail" + first, strings.Replace(first, "elm ash", "ash elm", 1),
		"", "!—?", nil}
	for id, input := range inputs {
		if _, err := conn.ExecContext(t.Context(), "INSERT INTO search_phrases VALUES (?, ?)", id, input); err != nil {
			t.Fatal(err)
		}
	}
	// Exercise every ASCII byte as a separator on both ASCII and Unicode rows.
	if _, err := conn.ExecContext(t.Context(), `INSERT INTO search_phrases
		SELECT ? + i + off, prefix || sep || replace(?, ' ', sep) || sep
		FROM (SELECT i, chr(i::INTEGER) AS sep FROM range(128) r(i)) chars,
			(VALUES (0, ''), (128, '東京—')) v(off, prefix)`, len(inputs), first); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name  string
		terms []string
	}{
		{"ASCII literals", []string{first, second, third}},
		{"mixed literals", []string{"İris Kite" + strings.TrimPrefix(first, "iris kite"), second, mixed}},
		{"tokenless literals", []string{first, "", "---?!"}},
		{"Unicode punctuation", []string{second, mixed, "—🫠"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			predicate, reference := searchPhraseDisjunction(c.terms)
			const from = " FROM search_phrases ORDER BY id"
			got := nativeRows(t, conn, "SELECT id, "+predicate+" AS hit"+from)
			want := rowsOf(t, conn, "SELECT id, "+reference+" AS hit"+from)
			if got != want {
				t.Fatalf("row and hit:\ngot\n%s\nwant\n%s", got, want)
			}
		})
	}
}

func TestSearchScanFilter(t *testing.T) {
	conn := session(t)
	if _, err := conn.ExecContext(t.Context(), `CREATE TABLE phrases AS SELECT * FROM (VALUES
		(1, ['iris kite', 'amber clay fern moss']), (2, ['iris Kite amber clay fern moss']),
		(3, ['reed sage elm ash willow']), (4, ['東京 sage elm ash willow']),
		(5, ['blue boats near the stone bridge']), (6, ['iris kite amber clay葉']), (7, NULL)) v(id, s)`); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name    string
		terms   []string
		joined  []string
		wantIDs string
	}{
		// In addition to the two outer word boundaries, each inter-word
		// separator contributes one delimiter class to the combined regex.
		{"four classes", []string{"iris kite amber"}, nil, "1\n2\n6"},
		{"five classes", []string{"iris kite amber clay"}, nil, "1\n2"},
		{"four folded classes", []string{"İris Kite amber"}, nil, "1\n2\n6"},
		{"five folded classes", []string{"İris Kite amber clay"}, nil, "1\n2"},
		{"three alternatives", []string{"iris kite amber clay fern moss", "reed sage elm ash willow", "blue boats near the stone bridge"}, []string{"moss|reed", "willow|blue"}, "1\n2\n3\n5"},
		{"mixed alternatives", []string{"iris kite amber clay fern moss", "東京 sage elm ash willow", "blue boats near the stone bridge"}, []string{"moss|東京", "willow|blue"}, "1\n2\n4\n5"},
	} {
		t.Run(c.name, func(t *testing.T) {
			predicate, _ := searchPhraseDisjunction(c.terms)
			q := translate(t, "SELECT id FROM phrases WHERE "+predicate+" ORDER BY id").SQL
			if got := rowsOf(t, conn, q); got != c.wantIDs {
				t.Errorf("matched IDs %q, want %q", got, c.wantIDs)
			}
			var plan string
			if err := conn.QueryRowContext(t.Context(), "EXPLAIN (FORMAT JSON) "+q).Scan(new(string), &plan); err != nil {
				t.Fatal(err)
			}
			type operator struct {
				Extra struct {
					Table   string
					Filters json.RawMessage
				} `json:"extra_info"`
				Children []operator
			}
			var nodes []operator
			if err := json.Unmarshal([]byte(plan), &nodes); err != nil {
				t.Fatal(err)
			}
			var filters string
			for len(nodes) > 0 {
				op := nodes[0]
				nodes = append(nodes[1:], op.Children...)
				if strings.HasSuffix(op.Extra.Table, ".phrases") && len(op.Children) == 0 {
					filters = string(op.Extra.Filters)
				}
			}
			if !strings.Contains(filters, "regexp_matches") || strings.Contains(filters, "regexp_replace") {
				t.Fatalf("expected a single delimiter pattern on the table scan:\n%s", plan)
			}
			for _, joined := range c.joined {
				if !strings.Contains(filters, joined) {
					t.Errorf("missing coalesced alternatives %q in scan filter:\n%s", joined, filters)
				}
			}
		})
	}
}

// TestUniformOfFloats checks UNIFORM's type, which Snowflake takes from its
// bounds: a FLOAT when either is a FLOAT (its documentation's example is
// UNIFORM(0::FLOAT, 1::FLOAT, RANDOM())), else an integer. A float drawn
// between two floats takes as many values as it is drawn, not the two
// integers 0 and 1, from any cast to FLOAT, signed or not.
func TestUniformOfFloats(t *testing.T) {
	conn := session(t)
	for _, c := range []runCase{
		{name: "floats", sql: `select count(distinct a) > 90, min(a) >= 0 and max(a) <= 1, count(distinct b) > 90,
			min(c) >= -1 and max(c) <= -0.5, count(distinct d) > 90 and max(d) <= 1e-6, count(distinct e) > 90
			from (select uniform(0::float, 1::float, random()) a, uniform(cast(0 as double), to_double(1), random()) b,
			uniform(-1::float, -0.5::float, random()) c, uniform(0::float, 1e-6::float, random()) d,
			uniform(0, 1::real, random()) e from table(generator(rowcount => 100)))`,
			want: []string{"true|true|true|true|true|true"}},
		{name: "types", sql: `select uniform(5::float, 5::float, random()), uniform((5::double), 5, random()), uniform(5, 5e0, random()),
			uniform(5, 5, random()), uniform(5.0, 5.0, random())`,
			want: []string{"5|5|5|5|5"}, types: []string{"DOUBLE", "DOUBLE", "DOUBLE", "BIGINT", "BIGINT"}},
	} {
		t.Run(c.name, func(t *testing.T) { run(t, conn, c) })
	}
}

// TestGetOfAnyKey checks that GET, GET_PATH, a path (:) and [] read an
// object's key whatever its text: with double quotes and backslashes, which
// a DuckDB JSONPath escapes, and the empty key and '*', which only a JSON
// pointer can name; from an OBJECT, a VARIANT parsed from text and a column
// of either, one level down and with the key computed from a column. A
// negative index finds nothing, as an index past the end does.
func TestGetOfAnyKey(t *testing.T) {
	conn := session(t)
	const doc = `parse_json('{"5\\" screen": 1, "a\\\\b": 2, "a\\\\": 3, "": 4, "*": 5, "x": {"5\\" screen": 6, "": 7, "*": 8}}')`
	for _, c := range []runCase{
		{name: "literal keys", sql: `select get(o, '5" screen'), get(o, 'a\\b'), get(o, 'a\\'), get(o, ''), get(o, '*'),
			o:"5"" screen", o['5" screen'], o[''], o['*'], get_path(o, '"5"" screen"'), get_path(o, 'x."*"'),
			get(get(o, 'x'), '5" screen'), get(get(o, 'x'), ''), o:x['*'], o:x[''] from (select ` + doc + ` o)`,
			want: []string{"1|2|3|4|5|1|1|4|5|1|8|6|7|8|7"}},
		{name: "keys of an OBJECT", sql: `select get(object_construct('5" screen', 1, '', 2, '*', 3), k) from
			(select column1 as k from values ('5" screen'), (''), ('*'), ('none')) order by k`,
			want: []string{"2", "3", "1", "NULL"}},
		{name: "computed keys", sql: `select k, get(o, k), get(get(o, 'x'), k), o:x[k], get(o, '#' || k) from (select ` + doc +
			` o), (select column1 as k from values ('5" screen'), ('a\\b'), ('a\\'), (''), ('*'), ('none')) order by k`,
			want: []string{"|4|7|7|NULL", "*|5|8|8|NULL", `5" screen|1|6|6|NULL`, `a\|3|NULL|NULL|NULL`, `a\b|2|NULL|NULL|NULL`,
				"none|NULL|NULL|NULL|NULL"}},
		{name: "computed keys as text", sql: `select get(o, k)::varchar, get(get(o, 'x'), k)::int + 1 from (select ` + doc +
			` o, '5" screen' as k)`,
			want: []string{"1|7"}},
		{name: "indexes", sql: `select get(a, 1), a[i], get(a, -1), a[-1], a[j], get(a, 5) from (select parse_json('[10, 20]') a, 1 i, -1 j)`,
			want: []string{"20|20|NULL|NULL|NULL|NULL"}},
	} {
		t.Run(c.name, func(t *testing.T) { run(t, conn, c) })
	}
}

// TestValuesRowsOfWords checks a FROM VALUES list whose rows after the first
// hold only words, NULL, TRUE or FALSE, which the translation once read as
// a parenthesized join of tables so named.
func TestValuesRowsOfWords(t *testing.T) {
	conn := session(t)
	for _, c := range []runCase{
		{name: "null", sql: `select column1 from values (1), (null) order by 1 nulls last`, want: []string{"1", "NULL"}},
		{name: "nulls and booleans", sql: `select * from values (1, 'a'), (NULL, NULL), (2, 'b') order by 1 nulls last`,
			want: []string{"1|a", "2|b", "NULL|NULL"}},
		{name: "booleans", sql: `select column1, column2 from values (null, true), (false, null) order by 1 nulls last`,
			want: []string{"false|NULL", "NULL|true"}},
		{name: "arrays", sql: `select column1, column2 from values ('1', array_construct('a')), ('4', NULL), (NULL, NULL) order by 1 nulls last`,
			want: []string{`1|["a"]`, "4|NULL", "NULL|NULL"}},
		{name: "aliased and joined", sql: `select s.x, v.c from (select 1 x) s join values (1, true), (null, null) v (k, c) on s.x = v.k`,
			want: []string{"1|true"}},
	} {
		t.Run(c.name, func(t *testing.T) { run(t, conn, c) })
	}
}

// TestWideDecimalCasts checks that casts of text to NUMBER of more than 18
// digits, which go through DECIMAL(18,s) first (see decimalCast), give
// exactly what DuckDB's own cast to the wide DECIMAL gives, value, type and
// error alike, for text that fits 18 digits and text that does not, and
// that other types cast as before.
func TestWideDecimalCasts(t *testing.T) {
	conn := session(t)
	ctx := context.Background()
	if _, err := conn.ExecContext(ctx, `CREATE TABLE wide_inputs AS SELECT * FROM (VALUES ('0'), ('42'), (' 42 '), ('-7.5'),
		('1.5'), ('2.5'), ('0.125'), ('999999999999999999'), ('-999999999999999999'), ('1000000000000000000'),
		('12345678901234567890123'), ('99999999999999999999999999999999999999'), ('1e3'), ('1.5e2'), ('+5'), ('.5'),
		('0001'), ('abc'), (''), (NULL)) t(s)`); err != nil {
		t.Fatal(err)
	}
	query := func(q string) (string, error) {
		rows, err := conn.QueryContext(ctx, q)
		if err != nil {
			return "", err
		}
		defer rows.Close()
		types, _ := rows.ColumnTypes()
		var out []string
		for rows.Next() {
			var s, v any
			if err := rows.Scan(&s, &v); err != nil {
				return "", err
			}
			out = append(out, fmt.Sprintf("%v=%v", s, v))
		}
		return types[1].DatabaseTypeName() + " " + strings.Join(out, ","), rows.Err()
	}
	for _, c := range []struct{ snowflake, duckdb string }{
		{"try_cast(s as number)", "TRY_CAST(s AS DECIMAL(38,0))"},
		{"try_to_number(s)", "TRY_CAST(s AS DECIMAL(38,0))"},
		{"try_to_number(s, 38, 2)", "TRY_CAST(s AS DECIMAL(38,2))"},
		{"try_to_decimal(s, 20, 5)", "TRY_CAST(s AS DECIMAL(20,5))"},
		{"try_cast(s as number(38,18))", "TRY_CAST(s AS DECIMAL(38,18))"},
		{"try_cast(length(s) as number)", "TRY_CAST(length(s) AS DECIMAL(38,0))"},
		{"to_number(s)", "CAST(s AS DECIMAL(38,0))"},
		{"s::number(30,3)", "CAST(s AS DECIMAL(30,3))"},
	} {
		for _, where := range []string{"true", "s IS NULL OR TRY_CAST(s AS DECIMAL(38,18)) IS NOT NULL"} {
			res, err := Translate("select s, "+c.snowflake+" from wide_inputs where "+where+" order by s nulls last", Options{})
			if err != nil {
				t.Fatal(err)
			}
			got, gotErr := query(res.SQL)
			want, wantErr := query("select s, " + c.duckdb + " from wide_inputs where " + where + " order by s nulls last")
			if got != want || (gotErr == nil) != (wantErr == nil) {
				t.Errorf("%s where %s:\n got %s (%v)\nwant %s (%v)\nDuckDB: %s", c.snowflake, where, got, gotErr, want, wantErr, res.SQL)
			}
			if !strings.Contains(res.SQL, "DECIMAL(18,") {
				t.Errorf("%s: no narrow cast first: %s", c.snowflake, res.SQL)
			}
		}
	}
}

// TestFlattenMatchesJSONEach compares all six columns with the original
// json_each translation. Cast JSON directly to VARCHAR so the comparison
// includes whitespace, key order and the difference between JSON and SQL NULL.
func TestFlattenMatchesJSONEach(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("duckdb", "?allow_unsigned_extensions=true")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	exec := func(t *testing.T, q string) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, q); err != nil {
			t.Fatalf("%v\n%s", err, q)
		}
	}
	exec(t, `CREATE TABLE docs AS SELECT *, CAST(doc AS JSON) AS j,
		CASE WHEN json_type(doc) = 'ARRAY' THEN CAST(doc::JSON AS VARCHAR[]) END AS items,
		CASE WHEN json_type(doc) = 'OBJECT' THEN CAST(doc::JSON AS MAP(VARCHAR, VARCHAR)) END AS attrs FROM (VALUES
		(1, '[1, null, "x", {"k": [2, 3]}, [4, null]]'), (2, '{"b": 1, "a": null, "c d": {"e": [5]}, "": "empty key"}'),
		(3, '[]'), (4, '{}'), (5, '123'), (6, '"hi"'), (7, 'null'), (8, NULL), (9, '[[], {}, [[1]]]'),
		(10, '{"a": {"b": [7, 8, {"c": 9}]}}'), (11, 'true'), (12, '[null]'),
		(13, '{"a":{"b":{}}}'), (14, '{"a":{"b":null}}'), (15, '{"a":{"b":{"key":1,"":2}}}'),
		(16, '[1, 2]'), (17, '{"a":1,"b":2}')) t(id, doc)`)
	// Native lists and maps can hold nested JSON with its original spacing.
	exec(t, `UPDATE docs SET items = ['{ "x" : [ 2 ] }', NULL], attrs = MAP {'x': '[ 1, 2 ]', 'n': NULL} WHERE id = 1`)
	exec(t, `UPDATE docs SET attrs = MAP {'a': '{"b":{"[key]":1,"":2}}'} WHERE id = 15`)

	for _, backend := range []string{"macros", "native"} {
		t.Run(backend, func(t *testing.T) {
			native := backend == "native"
			if native {
				rb := os.Getenv("IGLOO_TEST_RB_EXTENSION")
				if rb == "" {
					t.Skip("IGLOO_TEST_RB_EXTENSION is not set")
				}
				exec(t, "LOAD "+quoteString(rb))
			}
			for _, m := range MacrosFor(native) {
				exec(t, m)
			}
			check := func(input, ref, path, mode, join, on string, outer bool) {
				t.Helper()
				args, rel := "input => "+input, "e.rel"
				if path != "" {
					args += ", path => " + quoteString(path)
					ref = "json_extract(" + ref + ", " + quoteString("$."+path) + ")"
					rel = quoteString(path) + " || CASE WHEN starts_with(e.rel, '[') THEN '' ELSE '.' END || e.rel"
				}
				cond := "json_type(d.j) IN ('ARRAY', 'OBJECT')"
				if mode != "" {
					args += ", mode => " + quoteString(mode)
					if mode != "BOTH" {
						cond = "json_type(d.j) = " + quoteString(mode)
					}
				}
				refJoin, refOn := ", LATERAL", ""
				if outer {
					args += ", outer => true"
					refJoin, refOn = " LEFT JOIN LATERAL", " ON true"
				}
				q := "select d.id as i, f.seq as s, f.key as k, f.path as p, f.index as x, f.value as v, f.this as th " +
					"from docs d" + join + " flatten(" + args + ") f" + on
				res, err := Translate(q, Options{})
				if err != nil {
					t.Fatal(err)
				}
				if strings.Contains(res.SQL, "json_each") || !strings.Contains(res.SQL, "unnest(") {
					t.Fatalf("expected a vectorized FLATTEN: %s", res.SQL)
				}
				reference := `SELECT d.id, NULL::BIGINT, CASE WHEN json_type(d.j) = 'OBJECT' THEN e.key END,
					coalesce(` + rel + `, ''), CASE WHEN json_type(d.j) = 'ARRAY' THEN CAST(e.key AS BIGINT) END,
					CAST(e.value AS VARCHAR), CAST(d.j AS VARCHAR)
					FROM (SELECT id, ` + ref + ` AS j FROM docs d) d` + refJoin + ` (SELECT *,
					regexp_replace(substring(fullkey, 2), '^\.', '') AS rel FROM json_each(d.j) WHERE ` + cond + ") e" + refOn
				actual := "SELECT i, s, k, p, x, CAST(v AS VARCHAR), CAST(th AS VARCHAR) FROM (" + res.SQL + ")"
				// A LEFT JOIN can reorder its matching rows. Give both sides the same
				// explicit order there; the comma join also checks document order.
				if on != "" {
					actual += " ORDER BY ALL"
					reference += " ORDER BY ALL"
				} else {
					reference += " ORDER BY d.id, e.id"
				}
				if got, want := perDoc(rowsOf(t, conn, actual)), rowsOf(t, conn, reference); got != want {
					t.Fatalf("%s\n got\n%s\nwant\n%s\nDuckDB: %s", q, got, want, res.SQL)
				}
			}
			check("d.doc", "sf_json(d.doc)", "", "", ", lateral", "", false)
			for _, mode := range []string{"", "ARRAY", "OBJECT"} {
				check("parse_json(d.doc)", "json(d.doc)", "", mode, ", lateral", "", false)
			}
			check("parse_json(d.doc)", "json(d.doc)", "a.b", "", ", lateral", "", false)
			for _, c := range []struct{ input, reference string }{
				{"d.doc", "sf_json(d.doc)"}, {"d.j", "d.j"}, {"parse_json(d.doc)", "json(d.doc)"},
				{"d.items", "sf_json(d.items)"}, {"d.attrs", "sf_json(d.attrs)"},
			} {
				for _, path := range []string{"", "a.b"} {
					for _, mode := range []string{"ARRAY", "OBJECT", "BOTH"} {
						check(c.input, c.reference, path, mode, ", lateral", "", true)
						check(c.input, c.reference, path, mode, " left join lateral", " on true", true)
					}
				}
			}
			// A value-only predicate must see the padded row. Filtering first
			// would also manufacture a row for each nonempty list with no match.
			run(t, conn, runCase{name: "filter after padding",
				sql: `select d.id from docs d, lateral flatten(input => d.doc, outer => true) f
					where f.value is null order by d.id`, want: []string{"3", "4", "5", "6", "7", "8", "11"}})
			run(t, conn, runCase{name: "filter on a flattened object field",
				sql: `select d.id from docs d, lateral flatten([object_construct_keep_null('items', d.items)]) g,
					lateral flatten(input => g.value:items, outer => true) f
					where d.id <= 4 and f.value is null order by d.id`, want: []string{"2", "3", "4"}})
			run(t, conn, runCase{name: "left join filters the padded row",
				sql: `select d.id, f.path from docs d left join lateral flatten(input => d.doc, outer => true) f
					on f.value::string = 'x' where d.id in (1, 3, 16) order by d.id`, want: []string{"1|[2]", "3|NULL", "16|NULL"}})
			run(t, conn, runCase{name: "invalid mode",
				sql: `select f.* from table(flatten(input => [], mode => 'OTHER', outer => true)) f`, wantErr: "FLATTEN's MODE"})
			run(t, conn, runCase{name: "partial column aliases",
				sql:  `select f.this from (select '[]' as a) t, lateral flatten(input => t.a, outer => true) f(s)`,
				want: []string{"[]"}})
			run(t, conn, runCase{name: "whole row",
				sql:  `select f from (select '[1]' as a) t, lateral flatten(input => t.a, outer => true) f`,
				want: []string{`{"INDEX":0,"KEY":null,"PATH":"[0]","SEQ":null,"THIS":[1],"VALUE":1}`}})
		})
	}
}

// perDoc lists each document's rows in the order they came, documents in
// order of their id.
func perDoc(s string) string {
	by := map[int][]string{}
	var ids []int
	for _, l := range strings.Split(s, "\n") {
		f, _, _ := strings.Cut(l, "|")
		id, _ := strconv.Atoi(f)
		if _, ok := by[id]; !ok {
			ids = append(ids, id)
		}
		by[id] = append(by[id], l)
	}
	slices.Sort(ids)
	var out []string
	for _, id := range ids {
		out = append(out, by[id]...)
	}
	return strings.Join(out, "\n")
}

// TestCreateViewColumnComments creates a view as dbt-snowflake does, by its
// qualified name with a comment on each column, and reads it.
func TestCreateViewColumnComments(t *testing.T) {
	conn := session(t)
	ctx := context.Background()
	if _, err := conn.ExecContext(ctx, "CREATE SCHEMA analytics"); err != nil {
		t.Fatal(err)
	}
	res, err := Translate("create or replace view memory.analytics.v_spend (\n  \"CLIENT\" COMMENT $$the client$$,\n  \"SPEND\" COMMENT 'in dollars'\n) copy grants as (\n  select 'acme' as client, 1.5 as spend\n)", Options{})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(res.SQL, "COMMENT") || len(res.Notices) == 0 {
		t.Errorf("comments kept or not noticed: %s %q", res.SQL, res.Notices)
	}
	if _, err := conn.ExecContext(ctx, res.SQL); err != nil {
		t.Fatalf("%v\n%s", err, res.SQL)
	}
	var client string
	var spend float64
	if err := conn.QueryRowContext(ctx, `SELECT "CLIENT", "SPEND" FROM memory.analytics.v_spend`).Scan(&client, &spend); err != nil {
		t.Fatal(err)
	}
	if client != "acme" || spend != 1.5 {
		t.Errorf("got %q %v", client, spend)
	}
}

// TestLikeAnyContains checks that LIKE ANY of text anywhere in a value, which it
// translates to one regular expression, is true of the same values as a comparison
// for each pattern: with characters that mean something to a regular expression, on
// more than one line, in other scripts, and for NULL.
func TestLikeAnyContains(t *testing.T) {
	conn := session(t)
	ctx := context.Background()
	values := []string{"NULL", "''", "'plain'", "'has a.b in it'", "'axb'", "'c++ here'", "'cc'", "'(x)'", "'x|y'", "'x'", "'[z]'", "'z'",
		"'line one' || chr(10) || 'needle' || chr(10) || 'line three'", "'Needle'", "'naïve'", "'nai'", "'日本語'", "'本'", "'$^'", "'it''s'", "'{1}'", "'\\d'"}
	patterns := []string{"a.b", "c++", "(x)", "x|y", "[z]", "needle", "ï", "本", "$^", "it''s", "{1}"}
	var quoted, ors []string
	for _, p := range patterns {
		quoted = append(quoted, "'%"+p+"%'")
		ors = append(ors, "(v LIKE '%"+p+"%')")
	}
	res, err := Translate("SELECT v, LOWER(v) LIKE ANY ("+strings.Join(quoted, ", ")+") AS got FROM t", Options{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(res.SQL, "regexp_matches") {
		t.Fatalf("not one regular expression: %s", res.SQL)
	}
	for _, v := range values {
		table := "(SELECT " + v + " AS v) AS t"
		q := "SELECT coalesce(CAST(got AS VARCHAR), 'NULL'), coalesce(CAST(want AS VARCHAR), 'NULL') FROM (SELECT got, want FROM (" +
			strings.Replace(res.SQL, "FROM t", ", ("+strings.ReplaceAll(strings.Join(ors, " OR "), "(v ", "(lower(v) ")+") AS want FROM "+table, 1) + "))"
		var got, want string
		if err := conn.QueryRowContext(ctx, q).Scan(&got, &want); err != nil {
			t.Fatalf("%s: %v\n%s", v, err, q)
		}
		if got != want {
			t.Errorf("%s: %s, want %s", v, got, want)
		}
	}
}

func TestArrayContainsMatchesJSON(t *testing.T) {
	conn := session(t)
	if _, err := conn.ExecContext(t.Context(),
		`CREATE TABLE arrays AS SELECT id, txt, CAST(txt AS JSON) AS doc, CAST(CAST(txt AS JSON) AS VARCHAR[]) AS items
			FROM (VALUES (1, '["red","O''Brien","",null,{"k":1},[1,2],"[broken","{broken"]'),
			(2, '["blue","RED","null","3","true"]'), (3, NULL), (4, '[]'), (5, '[null]'),
			(6, '[true,3]'), (7, '["{\"k\":1}","[1,2]"]')) t(id, txt)`); err != nil {
		t.Fatal(err)
	}
	for _, col := range []string{"items", "doc", "txt"} {
		arr := "t." + col
		call := func(needle string) string { return "array_contains(" + needle + ", " + arr + ")" }
		old := func(needle string) string {
			return "list_contains(CAST(sf_json(" + arr + ") AS JSON[]), to_json(" + needle + "))"
		}
		const from = " FROM arrays t ORDER BY t.id"
		check := func(expr, reference string, singles, combined int) {
			t.Helper()
			res, err := Translate("SELECT ("+expr+") AS found"+from, Options{})
			if err != nil {
				t.Fatal(err)
			}
			if strings.Count(res.SQL, "sf_array_contains_str(") != singles || strings.Count(res.SQL, "sf_array_contains_any(") != combined {
				t.Errorf("unexpected list lookups for %s: %s", expr, res.SQL)
			}
			if got, want := rowsOf(t, conn, res.SQL), rowsOf(t, conn, "SELECT "+reference+from); got != want {
				t.Errorf("%s\ngot  %s\nwant %s", expr, got, want)
			}
		}
		for _, tc := range []struct {
			needle, duck string
			singles      int
		}{
			{"'red'", "'red'", 1}, {"'O''Brien'::VARIANT", "to_json('O''Brien')", 1}, {"''", "''", 1},
			{"'true'", "'true'", 1}, {"'3'", "'3'", 1}, {"'null'", "'null'", 1},
			{"'[broken'", "'[broken'", 0}, {"'{broken'", "'{broken'", 0}, {"'[1,2]'", "'[1,2]'", 0},
			{`'{"k":1}'::VARIANT`, `to_json('{"k":1}')`, 0},
			{"3", "3", 0}, {"true", "true", 0}, {"NULL::VARIANT", "to_json(NULL)", 0},
			{"parse_json('null')", "'null'::JSON", 0}, {`parse_json('{"k":1}')`, `'{"k":1}'::JSON`, 0},
			{"array_construct(1,2)", "json_array(1, 2)", 0},
		} {
			reference := old(tc.duck)
			switch tc.needle {
			case "NULL::VARIANT":
				reference = "NULL"
				if col == "items" {
					reference = "CASE WHEN id IN (1, 5) THEN true END"
				}
			case "parse_json('null')":
				reference = "CASE WHEN id <> 3 THEN id IN (1, 5) END"
				if col == "items" {
					reference = "CASE WHEN id <> 3 THEN false END"
				}
			}
			check(call(tc.needle), reference, tc.singles, 0)
		}
		// Each alternative in the reference is an independent lookup. These
		// include NULL results, tighter-binding operators and nested ORs.
		snow := strings.NewReplacer("@r", call("'red'::variant"), "@b", call("'blue'"), "@c", call("'O''Brien'"))
		duck := strings.NewReplacer("@r", old("'red'"), "@b", old("'blue'"), "@c", old("'O''Brien'"))
		for _, tc := range []struct {
			expr              string
			singles, combined int
		}{
			{"@r OR @b OR @c", 0, 1}, {"(@r OR @b) OR (@c)", 0, 1},
			{"NOT (@r OR @b)", 0, 1}, {"NOT @r OR @b", 2, 0}, {"@r OR @b IS NULL", 2, 0},
			{"t.id > 2 AND @r OR @b", 2, 0}, {"@r OR @b AND t.id > 2", 2, 0},
			{"t.id > 2 AND @r OR @b OR @c", 1, 1}, {"@r OR @b OR @c AND t.id > 2", 1, 1},
			{"true IS DISTINCT FROM @r OR @b", 2, 0}, {"CASE WHEN @r OR @b THEN true ELSE false END", 0, 1},
		} {
			check(snow.Replace(tc.expr), duck.Replace(tc.expr), tc.singles, tc.combined)
		}
		check(call("'red'")+" OR array_contains('blue', T /* qualifier */ . "+strings.ToUpper(col)+")",
			old("'red'")+" OR "+old("'blue'"), 0, 1)
	}

	// EXPLAIN shows the macro after DuckDB resolves the type of the array.
	for _, tc := range []struct{ predicate, op string }{
		{"array_contains('red'::variant, items)", "list_contains"},
		{"array_contains('red', items) OR array_contains('blue'::variant, items)", "list_has_any"},
	} {
		res, err := Translate("SELECT id FROM arrays WHERE "+tc.predicate, Options{})
		if err != nil {
			t.Fatal(err)
		}
		plan := rowsOf(t, conn, "EXPLAIN (FORMAT JSON) "+res.SQL)
		if !strings.Contains(plan, tc.op) || strings.Contains(plan, "to_json") || strings.Contains(plan, "AS JSON") || strings.Contains(plan, "list_transform") {
			t.Errorf("expected a native %s on items: %s", tc.op, plan)
		}
	}
	run(t, conn, runCase{
		sql: `SELECT array_contains('red'::variant, array_construct(1, true, 'red', null)),
			array_contains('3', array_construct(3)), array_contains('true', array_construct(true)),
			array_contains('missing', NULL), array_contains(NULL::variant, array_construct('x', NULL))`,
		want: []string{"true|false|false|NULL|true"},
	})
	for _, expr := range []string{
		"array_contains('red', items) OR array_contains('blue', doc)",
		"array_contains('red', iff(random() > 0.5, items, NULL)) OR array_contains('blue', iff(random() > 0.5, items, NULL))",
	} {
		res, err := Translate("SELECT "+expr+" AS found FROM arrays", Options{})
		if err != nil || strings.Contains(res.SQL, "sf_array_contains_any(") {
			t.Fatalf("combined different or volatile targets: %s (%v)", res.SQL, err)
		}
	}
}

// TestAssignedColumnsLoseTheirTable checks that UPDATE and MERGE, written as
// Snowflake takes them with the target's alias on the columns SET assigns, run
// on DuckDB, and that only the assigned column loses its table.
func TestAssignedColumnsLoseTheirTable(t *testing.T) {
	conn := session(t)
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE meta (audience_id VARCHAR, ver BIGINT, size BIGINT)",
		"INSERT INTO meta VALUES ('a', 1, 3)",
	} {
		if _, err := conn.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	for _, in := range []string{
		"MERGE INTO meta AS m USING (SELECT 'a' AS audience_id) AS s ON m.audience_id = s.audience_id " +
			"WHEN MATCHED THEN UPDATE SET m.ver = m.ver + 1, size = 5 " +
			"WHEN NOT MATCHED THEN INSERT (audience_id, ver, size) VALUES ('a', 0, 5)",
		"UPDATE meta AS m SET m.ver = m.ver * 10, \"M\".size = m.size + 1 WHERE m.audience_id = 'a'",
	} {
		res, err := Translate(in, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(res.SQL, "m.ver") {
			t.Errorf("the value lost its qualifier: %s", res.SQL)
		}
		if _, err := conn.ExecContext(ctx, res.SQL); err != nil {
			t.Fatalf("%v\n%s", err, res.SQL)
		}
	}
	var ver, size int
	if err := conn.QueryRowContext(ctx, "SELECT ver, size FROM meta").Scan(&ver, &size); err != nil {
		t.Fatal(err)
	}
	if ver != 20 || size != 6 {
		t.Errorf("got ver %d size %d, want 20 and 6", ver, size)
	}
}

func TestArrayContainsNullKinds(t *testing.T) {
	conn := session(t)
	for _, tc := range []struct{ array, want string }{
		{"array_construct('x', NULL)", "true|false"},
		{"array_construct('x', parse_json('null'))", "NULL|true"},
		{"array_construct_compact(NULL, parse_json('null'))", "NULL|true"},
		{"array_construct(NULL, parse_json('null'))", "true|true"},
		{"[NULL, parse_json('null')]", "true|true"},
		{"array_construct('x')", "NULL|false"},
		{"array_construct()", "NULL|false"},
		{"parse_json('[null]')", "NULL|true"},
		{"NULL", "NULL|NULL"},
	} {
		run(t, conn, runCase{sql: "SELECT array_contains(NULL::variant, " + tc.array +
			"), array_contains(parse_json('null'), " + tc.array + ")", want: []string{tc.want}})
	}
}

func TestSearchColumnBoundaries(t *testing.T) {
	conn := session(t)
	run(t, conn, runCase{sql: `SELECT SEARCH((a,b), 'red blue', SEARCH_MODE => 'AND'),
		SEARCH((a,b), 'red blue', SEARCH_MODE => 'PHRASE'),
		SEARCH((a,b), 'red blue', SEARCH_MODE => 'OR'),
		SEARCH((a,b), q, SEARCH_MODE => 'AND'), SEARCH((a,b), q, SEARCH_MODE => 'PHRASE')
		FROM (VALUES (1,'red','blue','red blue'), (2,'x','red-blue','red blue')) t(i,a,b,q) ORDER BY i`,
		want: []string{"false|false|true|false|false", "true|true|true|true|true"}})
	run(t, conn, runCase{sql: `SELECT NOT SEARCH(a, 'red blue', SEARCH_MODE => 'AND')
		FROM (SELECT 'red' AS a)`, want: []string{"true"}})
	if _, err := conn.ExecContext(t.Context(), "CREATE SEQUENCE term_reads"); err != nil {
		t.Fatal(err)
	}
	run(t, conn, runCase{sql: `SELECT SEARCH(('red','1'), nextval('term_reads')::string)`, want: []string{"true"}})
	run(t, conn, runCase{sql: "SELECT currval('term_reads')", want: []string{"1"}})
}

func TestSearchDefaultAnalyzer(t *testing.T) {
	// Independent code points from Snowflake's DEFAULT_ANALYZER table.
	conn := session(t)
	run(t, conn, runCase{sql: `SELECT i FROM (
		SELECT i, SEARCH(s, 'red') AS lit, SEARCH(s, needle) AS computed,
			i IN (9,10,13,32,33,34,36,37,38,39,40,41,42,43,44,45,46,47,58,59,60,61,62,63,64,91,92,93,95,123,124,125) AS expected
		FROM (SELECT i, 'red' || chr(i::int) || 'blue' AS s, 'red' AS needle FROM range(128) t(i)))
		WHERE lit IS DISTINCT FROM expected OR computed IS DISTINCT FROM expected`})
	run(t, conn, runCase{sql: `SELECT SEARCH('red~blue','red'), SEARCH('red#blue','red'),
		SEARCH('red—blue','red'), SEARCH('red　blue','red'), SEARCH('red^blue','red^blue'),
		SEARCH('紅—藍','紅'), SEARCH('紅/藍','紅'), SEARCH('a^','a^') OR SEARCH('a^', '---')`,
		want: []string{"false|false|false|false|true|false|true|true"}})
}

func TestWideNumberDivision(t *testing.T) {
	for _, native := range []bool{false, true} {
		t.Run(fmt.Sprintf("native=%t", native), func(t *testing.T) {
			conn := sessionFor(t, native)
			run(t, conn, runCase{sql: `WITH t AS (SELECT 1267650600228229401496703205376::NUMBER(38,0) AS x)
				SELECT x / x = 1, x / 1 = power(2,100), -x / x = -1,
					x / 2 = power(2,99), x / -4 = -power(2,98) FROM t`, want: []string{"true|true|true|true|true"}})
		})
	}
}
