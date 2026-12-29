package pgwire

import (
	"context"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// TestListParameters: a list parameter holds what the same list holds as a
// literal, in every type and whichever way the client sends it. psycopg sends
// PostgreSQL's text form of an array and declares no type; pgx asks for the
// type and sends that; Flight SQL's lists, and those of clients written while
// Igloo described such a parameter as JSON, are JSON.
func TestListParameters(t *testing.T) {
	t.Parallel()
	conn := startServer(t).admin(t, pgx.QueryExecModeDescribeExec)
	ctx := context.Background()
	const id = "f47ac10b-58cc-4372-a567-0e02b2c3d479"
	for _, c := range []struct {
		typ    string
		array  uint32 // what the parameter is described as
		text   string // PostgreSQL's form
		json   string // the same as JSON, if clients could send it so
		values string // the same as a DuckDB list
	}{
		{"TEXT[]", pgtype.TextArrayOID, `{a,"x, y",NULL,"NULL","","q\"q","b\\s","a<b&c","é"," pad "}`,
			`["a","x, y",null,"NULL","","q\"q","b\\s","a<b&c","é"," pad "]`, `['a', 'x, y', NULL, 'NULL', '', 'q"q', 'b\s', 'a<b&c', 'é', ' pad ']`},
		{"TEXT[]", pgtype.TextArrayOID, "{\"line\nbreak\"}", `["line\nbreak"]`, `['line' || chr(10) || 'break']`},
		{"TEXT[]", pgtype.TextArrayOID, `{}`, `[]`, `[]`},
		{"TEXT[]", pgtype.TextArrayOID, `{NULL}`, `[null]`, `[NULL]`},
		{"BOOLEAN[]", pgtype.BoolArrayOID, `{t,f,NULL}`, `[true,false,null]`, `[true, false, NULL]`},
		{"TINYINT[]", pgtype.Int2ArrayOID, `{1,-2}`, `[1,-2]`, `[1, -2]`},
		{"USMALLINT[]", pgtype.Int4ArrayOID, `{65535}`, `[65535]`, `[65535]`},
		{"INTEGER[]", pgtype.Int4ArrayOID, `{1,NULL,3}`, `[1,null,3]`, `[1, NULL, 3]`},
		{"INTEGER[]", pgtype.Int4ArrayOID, `{}`, `[]`, `[]`},
		{"BIGINT[]", pgtype.Int8ArrayOID, `{9007199254740993}`, `[9007199254740993]`, `[9007199254740993]`},
		{"UBIGINT[]", pgtype.NumericArrayOID, `{18446744073709551615}`, `[18446744073709551615]`, `[18446744073709551615]`},
		{"HUGEINT[]", pgtype.NumericArrayOID, `{170141183460469231731687303715884105727}`, `[170141183460469231731687303715884105727]`, `[170141183460469231731687303715884105727]`},
		{"DECIMAL(38,3)[]", pgtype.NumericArrayOID, `{12345678901234567890.125,1e3}`, `[12345678901234567890.125,1e3]`, `['12345678901234567890.125', '1000']`},
		{"REAL[]", pgtype.Float4ArrayOID, `{1.5}`, `[1.5]`, `[1.5]`},
		{"FLOAT[3]", pgtype.Float4ArrayOID, `{1,2.5,3}`, `[1,2.5,3]`, `[1, 2.5, 3]`},
		{"DOUBLE[]", pgtype.Float8ArrayOID, `{1.5,Infinity}`, `["1.5","Infinity"]`, `['1.5', 'Infinity']`},
		{"DATE[]", pgtype.DateArrayOID, `{2026-12-28,2026-12-28T21:15:33Z}`, `["2026-12-28","2026-12-28"]`, `['2026-12-28', '2026-12-28']`},
		{"TIMESTAMP[]", pgtype.TimestampArrayOID, `{2026-12-28T21:15:33Z}`, `["2026-12-28 21:15:33"]`, `['2026-12-28 21:15:33']`},
		{"TIMESTAMPTZ[]", pgtype.TimestamptzArrayOID, `{2026-12-28T21:15:33+02:00}`, `["2026-12-28 21:15:33+02"]`, `['2026-12-28 19:15:33+00']`},
		{"TIME[]", pgtype.TimeArrayOID, `{21:15,NULL}`, `["21:15",null]`, `['21:15:00', NULL]`},
		{"INTERVAL[]", pgtype.IntervalArrayOID, `{"5 minutes"}`, `["5 minutes"]`, `[INTERVAL 5 MINUTE]`},
		{"UUID[]", pgtype.UUIDArrayOID, `{` + id + `,00000000-0000-0000-0000-000000000001}`, `["` + id + `","00000000-0000-0000-0000-000000000001"]`,
			`['` + id + `', '00000000-0000-0000-0000-000000000001']`},
		{"BLOB[]", pgtype.ByteaArrayOID, `{"\\x6100ff"}`, "", `['a\x00\xFF']`},
		// PostgreSQL has no array for these; DuckDB reads the JSON.
		{"INTEGER[][]", pgtype.JSONOID, "", `[[1,2],[3]]`, `[[1, 2], [3]]`},
		{"STRUCT(id BIGINT, s TEXT)[]", pgtype.JSONOID, "", `[{"id":9007199254740993,"s":"a<b"}]`, `[{'id': 9007199254740993, 's': 'a<b'}]`},
	} {
		// The parameter's own cast, a cast to its type elsewhere, and a column.
		q := fmt.Sprintf("SELECT x IS NOT DISTINCT FROM %s::%s, x::VARCHAR FROM (SELECT $1::%[2]s AS x)", c.values, c.typ)
		d, err := conn.PgConn().Prepare(ctx, "", q, nil)
		if err != nil || len(d.ParamOIDs) != 1 || d.ParamOIDs[0] != c.array {
			t.Errorf("%s is described as %+v, %v; want %d", c.typ, d, err, c.array)
			continue
		}
		table := "CREATE OR REPLACE TEMP TABLE lists (x " + c.typ + ")"
		for _, text := range []string{c.text, c.json} {
			if text == "" {
				continue
			}
			for _, declared := range []uint32{0, c.array} {
				if text == c.json && declared != 0 {
					continue
				}
				r := conn.PgConn().ExecParams(ctx, q, [][]byte{[]byte(text)}, []uint32{declared}, nil, nil).Read()
				if r.Err != nil || string(r.Rows[0][0]) != "t" {
					t.Errorf("%s of %s, declared %d: %s, %v", c.typ, text, declared, r.Rows, r.Err)
				}
			}
			mustExec(t, conn, table)
			if r := conn.PgConn().ExecParams(ctx, "INSERT INTO lists VALUES ($1)", [][]byte{[]byte(text)}, nil, nil, nil).Read(); r.Err != nil {
				t.Errorf("insert %s into %s: %v", text, c.typ, r.Err)
				continue
			}
			var same bool
			if err := conn.QueryRow(ctx, fmt.Sprintf("SELECT x IS NOT DISTINCT FROM %s::%s FROM lists", c.values, c.typ)).Scan(&same); err != nil || !same {
				t.Errorf("%s inserted into %s: %v, %v", text, c.typ, same, err)
			}
		}
	}

	// Go values, as pgx sends them once it knows the type.
	for typ, v := range map[string]any{"TEXT[]": []string{"a<b", "c"}, "INTEGER[]": []int32{1, 2}, "BIGINT[]": []int64{9007199254740993},
		"DOUBLE[]": []float64{1.5}, "UUID[]": []string{id}, "FLOAT[2]": []float32{1, 2}, "INTEGER[][]": [][]int{{1, 2}, {3}}} {
		var n int
		if err := conn.QueryRow(ctx, "SELECT len($1::"+typ+")", v).Scan(&n); err != nil || n == 0 {
			t.Errorf("%T for %s: %d elements, %v", v, typ, n, err)
		}
	}

	// Where DuckDB finds the list's type from what it is used with.
	for _, q := range []string{"list_contains($1, 5)", "list_contains($1, 5::HUGEINT)", "list_has_any([5], $1)", "$1 = [5, 6]", "coalesce($1, [1]) = [5, 6]", "$1 = [5::DECIMAL(9,2), 6]"} {
		var is bool
		if err := conn.QueryRow(ctx, "SELECT "+q, []int32{5, 6}).Scan(&is); err != nil || !is {
			t.Errorf("%s of []int32: %v, %v", q, is, err)
		}
		for _, text := range []string{"{5,6}", "[5,6]"} {
			r := conn.PgConn().ExecParams(ctx, "SELECT "+q, [][]byte{[]byte(text)}, nil, nil, nil).Read()
			if r.Err != nil || string(r.Rows[0][0]) != "t" {
				t.Errorf("%s of %s: %s, %v", q, text, r.Rows, r.Err)
			}
		}
	}

	// A time without an offset is in the session's time zone.
	mustExec(t, conn, "SET TimeZone = 'America/New_York'")
	for _, text := range []string{"{2026-12-28 21:15:33}", `["2026-12-28 21:15:33"]`} {
		r := conn.PgConn().ExecParams(ctx, "SELECT x = ['2026-12-29 02:15:33+00'::TIMESTAMPTZ] FROM (SELECT $1::TIMESTAMPTZ[] AS x)", [][]byte{[]byte(text)}, nil, nil, nil).Read()
		if r.Err != nil || string(r.Rows[0][0]) != "t" {
			t.Errorf("%s in New York: %s, %v", text, r.Rows, r.Err)
		}
	}
	mustExec(t, conn, "RESET TimeZone")

	// The element asked for and no other.
	for _, c := range []struct {
		value, other, typ string
		array             uint32
	}{
		{"9007199254740993", "9007199254740992", "BIGINT", pgtype.NumericArrayOID},
		{"9007199254740993", "9007199254740992", "BIGINT", pgtype.JSONOID},
		{"18446744073709551617", "18446744073709551616", "HUGEINT", pgtype.NumericArrayOID},
		{id, "7" + id[1:], "UUID", pgtype.UUIDArrayOID},
	} {
		text := "{" + c.value + "}"
		if c.array == pgtype.JSONOID {
			text = "[" + c.value + "]"
		}
		q := fmt.Sprintf("SELECT string_agg(x::VARCHAR, ' ') FROM (VALUES ('%s'::%s), ('%s'::%[2]s)) v(x) WHERE x = ANY($1::%[2]s[])", c.value, c.typ, c.other)
		for _, declared := range []uint32{0, c.array} {
			if declared == pgtype.JSONOID {
				continue // DuckDB's own cast of a JSON value
			}
			r := conn.PgConn().ExecParams(ctx, q, [][]byte{[]byte(text)}, []uint32{declared}, nil, nil).Read()
			if r.Err != nil || string(r.Rows[0][0]) != c.value {
				t.Errorf("%s in a list of %s, declared %d, matches %s, %v", c.value, c.typ, declared, r.Rows, r.Err)
			}
		}
	}

	// One UUID, cast or not, declared or not.
	for _, q := range []string{"SELECT count(*) FROM (VALUES ('" + id + "'::UUID)) v(x) WHERE x = $1", "SELECT count(*) WHERE $1::UUID = '" + id + "'::UUID"} {
		for _, declared := range []uint32{0, pgtype.UUIDOID} {
			r := conn.PgConn().ExecParams(ctx, q, [][]byte{[]byte(id)}, []uint32{declared}, nil, nil).Read()
			if r.Err != nil || string(r.Rows[0][0]) != "1" {
				t.Errorf("%s, declared %d: %s, %v", q, declared, r.Rows, r.Err)
			}
		}
	}
	r := conn.PgConn().ExecParams(ctx, "SELECT $1", [][]byte{[]byte(id)}, []uint32{pgtype.UUIDOID}, nil, nil).Read()
	if r.Err != nil || string(r.Rows[0][0]) != id {
		t.Errorf("SELECT $1 of a UUID: %s, %v", r.Rows, r.Err)
	}

	// A cursor's query.
	mustExec(t, conn, "BEGIN")
	r = conn.PgConn().ExecParams(ctx, "DECLARE c CURSOR FOR SELECT x FROM (VALUES ('a'), ('b')) v(x) WHERE x = ANY($1::TEXT[])", [][]byte{[]byte("{b}")}, nil, nil, nil).Read()
	if r.Err != nil {
		t.Fatal(r.Err)
	}
	var got string
	if err := conn.QueryRow(ctx, "FETCH ALL FROM c").Scan(&got); err != nil || got != "b" {
		t.Errorf("a cursor over a list: %q, %v", got, err)
	}
	mustExec(t, conn, "COMMIT")

	// What is no list of the type is refused as invalid text.
	for typ, texts := range map[string][]string{"TEXT[]": {"x", "[a, b]", "{a", `"a"`}, "INTEGER[]": {"{x}", "{1.5}", "1", `["x"]`, "[99999999999]"}, "DATE[]": {"{x}"}, "UUID[]": {"{x}"}, "TIME[]": {"{x}"}} {
		for _, text := range texts {
			r := conn.PgConn().ExecParams(ctx, "SELECT $1::"+typ, [][]byte{[]byte(text)}, nil, nil, nil).Read()
			if pgCode(r.Err) != "22P02" {
				t.Errorf("%s of %s: %s, %v; want it refused as invalid text", typ, text, r.Rows, r.Err)
			}
		}
	}
}
