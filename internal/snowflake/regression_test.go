package snowflake

import (
	"context"
	"strings"
	"testing"
)

func TestLexerCommentTerminatesAtCR(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "dash-dash CR only",
			sql:  "-- comment\rSELECT IFF(true, 1, 2) AS x",
			want: "CASE WHEN true THEN 1 ELSE 2 END",
		},
		{
			name: "slash-slash CR only",
			sql:  "// comment\rSELECT IFF(true, 1, 2) AS x",
			want: "CASE WHEN true THEN 1 ELSE 2 END",
		},
		{
			name: "dash-dash CRLF",
			sql:  "-- comment\r\nSELECT IFF(true, 1, 2) AS x",
			want: "CASE WHEN true THEN 1 ELSE 2 END",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := translate(t, tc.sql)
			if !strings.Contains(res.SQL, tc.want) {
				t.Fatalf("Translate(%q) = %q, want substring %q", tc.sql, res.SQL, tc.want)
			}
		})
	}
}

func TestMalformedStatementsDoNotPanic(t *testing.T) {
	cases := []string{
		`ALTER TABLE t ADD COLUMN`,
		`ALTER TABLE t ADD COLUMN IF`,
		`SELECT DATEADD(day, , CURRENT_DATE())`,
		`SELECT CAST(AS INT)`,
		`SELECT TRY_CAST(AS VARCHAR)`,
		`SELECT CAST(   AS TIMESTAMPTZ)`,
		`SELECT TO_DOUBLE(, 1)`,
		`SELECT TRY_TO_DOUBLE(, 1)`,
		`SELECT TO_BOOLEAN(, 1)`,
	}
	for _, sql := range cases {
		t.Run(sql, func(t *testing.T) {
			_, _ = Translate(sql, Options{})
		})
	}
	// Directly verify castValue does not panic on an empty operand slice.
	if n := castValue(nil, sqlType{duck: "TIMESTAMPTZ"}, false); n == nil {
		t.Fatal("castValue returned nil")
	}
}

func TestReadsPostgresCatalogRestricted(t *testing.T) {
	// User identifiers starting with pg_ must be translated as Snowflake SQL,
	// not skipped as PostgreSQL catalog queries.
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{`SELECT IFF(pg_id > 0, 'yes', 'no') AS flag FROM pg_events`, `CASE WHEN (pg_id > 0) THEN 'yes' ELSE 'no' END`},
		{`SELECT NVL(pg_source, 'none') FROM analytics.pg_metrics`, `coalesce(pg_source, 'none')`},
		{`SELECT IFF(pg_catalog > 0, 1, 0) FROM t`, `CASE WHEN (pg_catalog > 0) THEN 1 ELSE 0 END`},
		{`SELECT IFF("pg_catalog" > 0, 1, 0) FROM t`, `CASE WHEN ("pg_catalog" > 0) THEN 1 ELSE 0 END`},
	} {
		res := translate(t, tc.sql)
		if res.Untranslated {
			t.Errorf("%q was marked Untranslated, want Snowflake translation", tc.sql)
		}
		if !strings.Contains(res.SQL, tc.want) {
			t.Errorf("%q translated to %q, want substring %q", tc.sql, res.SQL, tc.want)
		}
	}

	// Genuine PostgreSQL catalog queries must still pass untranslated.
	for _, sql := range []string{
		`SELECT relname FROM pg_catalog.pg_class`,
		`SELECT relname FROM "pg_catalog"."pg_class"`,
		`SELECT typname FROM pg_type`,
		`SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef`,
		`SELECT * FROM pg_catalog.my_custom_view`,
		`SELECT c.relname FROM pg_class c WHERE c.relname OPERATOR(pg_catalog.~) '^t$'`,
	} {
		res := translate(t, sql)
		if !res.Untranslated {
			t.Errorf("%q was translated (%q), want Untranslated", sql, res.SQL)
		}
	}
}

func TestSemanticFixesInDuckDB(t *testing.T) {
	conn := session(t)
	ctx := context.Background()

	run := func(name, sfSQL string) string {
		t.Helper()
		res := translate(t, sfSQL)
		var out any
		if err := conn.QueryRowContext(ctx, res.SQL).Scan(&out); err != nil {
			t.Fatalf("%s (%s -> %s): %v", name, sfSQL, res.SQL, err)
		}
		return format(out, "")
	}

	// DIV0 and DIV0NULL must return NULL when the numerator is NULL.
	for _, tc := range []struct {
		name string
		sql  string
		want string
	}{
		{"DIV0(NULL, 0)", `SELECT DIV0(NULL, 0)`, "NULL"},
		{"DIV0(NULL, 2)", `SELECT DIV0(NULL, 2)`, "NULL"},
		{"DIV0(NULL, NULL)", `SELECT DIV0(NULL, NULL)`, "NULL"},
		{"DIV0(1, 0)", `SELECT DIV0(1, 0)`, "0"},
		{"DIV0(1, NULL)", `SELECT DIV0(1, NULL)`, "NULL"},
		{"DIV0(1, 2)", `SELECT DIV0(1, 2)`, "0.5"},
		{"DIV0NULL(NULL, 0)", `SELECT DIV0NULL(NULL, 0)`, "NULL"},
		{"DIV0NULL(NULL, NULL)", `SELECT DIV0NULL(NULL, NULL)`, "NULL"},
		{"DIV0NULL(NULL, 2)", `SELECT DIV0NULL(NULL, 2)`, "NULL"},
		{"DIV0NULL(1, 0)", `SELECT DIV0NULL(1, 0)`, "0"},
		{"DIV0NULL(1, NULL)", `SELECT DIV0NULL(1, NULL)`, "0"},
		{"DIV0NULL(1, 2)", `SELECT DIV0NULL(1, 2)`, "0.5"},

		// 2-arg CONCAT_WS must return NULL when separator is NULL.
		{"CONCAT_WS(NULL, 'a')", `SELECT CONCAT_WS(NULL, 'a')`, "NULL"},
		{"CONCAT_WS(',', 'a')", `SELECT CONCAT_WS(',', 'a')`, "a"},
		{"CONCAT_WS(',', NULL)", `SELECT CONCAT_WS(',', NULL)`, "NULL"},
		{"CONCAT_WS(',', 42)", `SELECT CONCAT_WS(',', 42)`, "42"},
		{"CONCAT_WS(NULL, 'a', 'b')", `SELECT CONCAT_WS(NULL, 'a', 'b')`, "NULL"},
		{"CONCAT_WS('-', 'a', 'b')", `SELECT CONCAT_WS('-', 'a', 'b')`, "a-b"},
	} {
		if got := run(tc.name, tc.sql); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}

	// sf_num_scale must recognize UBIGINT and UHUGEINT as scale 0, and sf_div
	// must apply Snowflake's 6-decimal-place NUMBER division (not float division).
	for _, tc := range []struct {
		name string
		sql  string
		want string
	}{
		{"sf_num_scale UBIGINT", `SELECT sf_num_scale('UBIGINT')`, "0"},
		{"sf_num_scale UHUGEINT", `SELECT sf_num_scale('UHUGEINT')`, "0"},
		{"sf_div UBIGINT 1/3", `SELECT sf_div(CAST(1 AS UBIGINT), CAST(3 AS UBIGINT))`, "0.333333"},
		{"sf_div UBIGINT 41/640", `SELECT sf_div(CAST(41 AS UBIGINT), CAST(640 AS UBIGINT))`, "0.064063"},
		{"sf_div UHUGEINT 1/3", `SELECT sf_div(CAST(1 AS UHUGEINT), CAST(3 AS UHUGEINT))`, "0.333333"},
		{"sf_div UHUGEINT 41/640", `SELECT sf_div(CAST(41 AS UHUGEINT), CAST(640 AS UHUGEINT))`, "0.064063"},
		{"sf_div UBIGINT large", `SELECT sf_div(CAST(18446744073709551615 AS UBIGINT), CAST(3 AS UBIGINT))`, "6148914691236517000"},
	} {
		var out any
		if err := conn.QueryRowContext(ctx, tc.sql).Scan(&out); err != nil {
			t.Fatalf("%s (%s): %v", tc.name, tc.sql, err)
		}
		if got := format(out, ""); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}
