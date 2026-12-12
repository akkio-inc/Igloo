package sqllex

import (
	"reflect"
	"testing"
)

func TestCodeWords(t *testing.T) {
	cases := map[string][]string{
		"EXPLAIN /*x*/ ANALYZE INSERT":         {"EXPLAIN", "ANALYZE", "INSERT"},
		"SELECT 'a b' AS \"c d\" -- e\nFROM t": {"SELECT", "AS", "FROM", "T"},
		// Nested comments end where PostgreSQL's lexer ends them.
		"SELECT /* a /* b */ c */ 1": {"SELECT", "1"},
		// name'..' is not an escape string, so the backslash does not
		// swallow the closing quote.
		"SELECT x LIKE'a\\' FROM t": {"SELECT", "X", "LIKE", "FROM", "T"},
		"SELECT E'it\\'s' FROM t":   {"SELECT", "E", "FROM", "T"},
		// $1 is a parameter, not a dollar quote.
		"SELECT $1 FROM t WHERE x = $1":              {"SELECT", "1", "FROM", "T", "WHERE", "X", "1"},
		"SELECT $tag$ DROP $tag$, $$ DROP $$ FROM t": {"SELECT", "FROM", "T"},
		// CR terminates -- comments just like LF (PostgreSQL/DuckDB).
		"SELECT 1 -- comment\rSELECT duckdb_secrets()": {"SELECT", "1", "SELECT", "DUCKDB_SECRETS"},
		"-- comment\r\nSELECT 1":                       {"SELECT", "1"},
		// U&"..." and U&'...' (with optional UESCAPE) are not SQL code.
		`SELECT U&"\0064uckdb_secrets"()`:             {"SELECT"},
		`SELECT U&"!0064uckdb_secrets" UESCAPE '!'()`: {"SELECT"},
		`SELECT U&'\0061bc' UESCAPE '\' FROM t`:       {"SELECT", "FROM", "T"},
		`SELECT xu&'x' FROM t`:                        {"SELECT", "XU", "FROM", "T"},
	}
	for in, want := range cases {
		if got := CodeWords(in); !reflect.DeepEqual(got, want) {
			t.Errorf("CodeWords(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestEscapeStringContinuation(t *testing.T) {
	for _, sep := range []string{"\n", "\r", " \r\n\t", "\f\n", " -- line\r\n -- next\n"} {
		query := "SELECT e'one'" + sep + "'two'\n'it\\'s; ok' FROM t"
		if got := CodeWords(query); !reflect.DeepEqual(got, []string{"SELECT", "E", "FROM", "T"}) {
			t.Errorf("CodeWords(%q) = %q", query, got)
		}
	}
	// Without a continuation the backslash cannot hide the closing quote.
	for _, sep := range []string{" ", "\v\n", "\n/* break */", ",\n", " +\n"} {
		query := "SELECT E'one'" + sep + "'two\\' FROM t"
		if got := CodeWords(query); !reflect.DeepEqual(got, []string{"SELECT", "E", "FROM", "T"}) {
			t.Errorf("CodeWords(%q) = %q", query, got)
		}
	}
}

func TestQuotedIdentifiers(t *testing.T) {
	got := QuotedIdentifiers(`SELECT "Duckdb_Secrets", 'x', "a""b" FROM t`)
	want := []string{"duckdb_secrets", `a"b`}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}

	unicodeCases := map[string][]string{
		`SELECT * FROM U&"\0064uckdb_secrets"()`:                     {"duckdb_secrets"},
		`SELECT * FROM u&"\+000064uckdb_secrets"()`:                  {"duckdb_secrets"},
		`SELECT * FROM U&"!0064uckdb_secrets" UESCAPE '!'()`:         {"duckdb_secrets"},
		`SELECT * FROM U&"!0064uckdb_secrets" /* c */ UESCAPE '!'()`: {"duckdb_secrets"},
		`SELECT * FROM lake.crm.U&"\0063ontacts"`:                    {"contacts"},
		`SELECT U&"a""b\\c" FROM t`:                                  {`a"b\c`},
		`SELECT U&"\D83D\DE00" FROM t`:                               {"😀"},
		`SELECT U&'\0064uckdb_secrets' FROM t`:                       nil,
		`SELECT xu&"\0064" FROM t`:                                   {`\0064`},
	}
	for in, want := range unicodeCases {
		if got := QuotedIdentifiers(in); !reflect.DeepEqual(got, want) {
			t.Errorf("QuotedIdentifiers(%q) = %q, want %q", in, got, want)
		}
	}
}
