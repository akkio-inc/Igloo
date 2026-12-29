package duckdb

import (
	"database/sql"
	"testing"
)

func TestBindListOfOthers(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close() //nolint:errcheck
	id := UUID{0xf4, 0x7a, 0xc1, 0x0b, 15: 1}
	const text = "f47ac10b-0000-0000-0000-000000000001"
	for _, c := range []struct {
		query string
		arg   any
		want  string
	}{
		{"SELECT ($1::INTEGER[])::VARCHAR", []any{int32(1), nil, int32(3)}, "[1, NULL, 3]"},
		{"SELECT x::VARCHAR FROM (SELECT $1::INTEGER[] AS x)", []any{"1", nil, "3"}, "[1, NULL, 3]"},
		{"SELECT list_contains($1, 3)::VARCHAR", []any{"1", "3"}, "true"},
		{"SELECT x::VARCHAR FROM (SELECT $1::TINYINT[] AS x)", []any{int16(1)}, "[1]"},
		{"SELECT x::VARCHAR FROM (SELECT $1::BIGINT[] AS x)", []int{1}, "[1]"},
		{"SELECT x::VARCHAR FROM (SELECT $1::DOUBLE[2] AS x)", []any{int64(1), int64(2)}, "[1.0, 2.0]"},
		{"SELECT x::VARCHAR FROM (SELECT $1::DECIMAL(38,1)[] AS x)", []any{"12345678901234567890.5"}, "[12345678901234567890.5]"},
		{"SELECT x::VARCHAR FROM (SELECT $1::BLOB[] AS x)", []any{[]byte("a\x00")}, `[a\x00]`},
		{"SELECT x::VARCHAR FROM (SELECT $1::VARCHAR[] AS x)", []any{[]byte("a"), []byte("b")}, "[a, b]"},
		{"SELECT x::VARCHAR FROM (SELECT $1::UUID[] AS x)", []any{id}, "[" + text + "]"},
		{"SELECT x::VARCHAR FROM (SELECT $1::UUID[] AS x)", []any{text}, "[" + text + "]"},
		{"SELECT x::VARCHAR FROM (SELECT $1::UUID AS x)", id, text},
		{"SELECT x::VARCHAR FROM (SELECT $1::UUID AS x)", &id, text},
		{"SELECT x::VARCHAR FROM (SELECT $1 AS x)", id, text},
	} {
		var got string
		if err := db.QueryRow(c.query, c.arg).Scan(&got); err != nil || got != c.want {
			t.Errorf("%s of %T %[2]v: %q, %v; want %q", c.query, c.arg, got, err, c.want)
		}
	}
	if err := db.QueryRow("SELECT x FROM (SELECT $1::INTEGER[] AS x)", []any{"x"}).Scan(new(any)); err == nil {
		t.Error("'x' is an INTEGER")
	}
}
