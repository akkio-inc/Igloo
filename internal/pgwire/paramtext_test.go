package pgwire

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// TestParameterText: a parameter sent as text means what the same text means
// in a literal, in every form PostgreSQL's clients send, not only the one a
// server prints. pgx sends a Go string as text whatever the parameter's type.
func TestParameterText(t *testing.T) {
	t.Parallel()
	ts := startServer(t)
	ctx := context.Background()
	forms := map[string][]string{
		"DATE": {"2026-12-28", " 2026-12-28 ", "2026-12-28T21:15:33Z", "2026-12-28 21:15:33", "2026/12/28", "2026-1-2", "infinity"},
		"TIMESTAMP": {"2026-12-28 21:15:33", "2026-12-28T21:15:33", "2026-12-28T21:15:33.528Z", "2026-12-28T21:15:33.528757+02:00",
			"2026-12-28 21:15", "2026-12-28", "epoch", "infinity"},
		"TIMESTAMPTZ": {"2026-12-28 21:15:33+00", "2026-12-28T21:15:33Z", "2026-12-28T21:15:33.528+02:00", "2026-12-28T21:15:33.528757-0500",
			"2026-12-28 21:15:33", "2026-12-28", "2026-12-28 21:15:33 America/Chicago", "infinity"},
		"TIME":          {"21:15:33", "21:15", "21:15:33.5"},
		"INTERVAL":      {"1 day 02:03:04", "5 minutes", "1.5 hours", "2 weeks", "1 hour 30 minutes"},
		"DECIMAL(18,3)": {"1.5", " 1.5 ", "1e3", "1.5e-2"},
	}
	for _, mode := range []pgx.QueryExecMode{pgx.QueryExecModeCacheStatement, pgx.QueryExecModeDescribeExec} {
		for _, zone := range []string{"UTC", "America/New_York"} {
			conn := ts.admin(t, mode)
			if _, err := conn.Exec(ctx, "SET TimeZone = '"+zone+"'"); err != nil {
				t.Fatal(err)
			}
			for typ, texts := range forms {
				for _, text := range texts {
					literal := fmt.Sprintf("'%s'::%s", strings.TrimSpace(text), typ)
					// Cast, and where only the other side gives the type.
					for _, param := range []string{"$1::" + typ, "$1"} {
						var equal, less bool
						err := conn.QueryRow(ctx, fmt.Sprintf("SELECT x = %[1]s, x < %[1]s FROM (SELECT %[2]s AS x)", param, literal), text).Scan(&equal, &less)
						if err != nil {
							t.Errorf("%v, %s, %s of %q: %v", mode, zone, param, text, err)
						} else if !equal || less {
							t.Errorf("%v, %s, %s of %q is not %s", mode, zone, param, text, literal)
						}
					}
				}
			}
			for oid, typ := range map[uint32]string{pgtype.DateArrayOID: "DATE", pgtype.TimestampArrayOID: "TIMESTAMP", pgtype.TimestamptzArrayOID: "TIMESTAMPTZ"} {
				q := fmt.Sprintf("SELECT count(*) FROM (VALUES ('2026-12-28T00:00:00Z'::%[1]s), ('2026-12-29'::%[1]s), ('2026-12-30'::%[1]s)) v(x) WHERE x = ANY($1)", typ)
				r := conn.PgConn().ExecParams(ctx, q, [][]byte{[]byte("{2026-12-28T00:00:00Z,NULL,2026-12-29}")}, []uint32{oid}, nil, nil).Read()
				if r.Err != nil || string(r.Rows[0][0]) != "2" {
					t.Errorf("%v, %s, %s[]: %s, %v; want 2 rows", mode, zone, typ, r.Rows, r.Err)
				}
			}
		}
	}

	// What neither reads is refused as before, and the session goes on.
	conn := ts.admin(t, pgx.QueryExecModeDescribeExec)
	for typ, texts := range map[string][]string{"DATE": {"x", "2026-13-45", "2026-12-28 x"}, "TIMESTAMP": {"x", "2026-12-28 x"},
		"TIMESTAMPTZ": {"x", "2026-12-28 25:00"}, "INTERVAL": {"x"}, "TIME": {"x"}, "DECIMAL(18,3)": {"x"}, "INTEGER": {"1.5", "x"}} {
		for _, text := range texts {
			var got any
			err := conn.QueryRow(ctx, "SELECT $1::"+typ, text).Scan(&got)
			if code := pgCode(err); code != "22P02" && code != "22007" && code != "22008" {
				t.Errorf("%s of %q: %v, %v; want it refused as invalid text", typ, text, got, err)
			}
		}
	}

	// A value refused leaves a transaction as it was, so that the client can
	// take it back to a savepoint.
	mustExec(t, conn, "CREATE TEMP TABLE kept (i INTEGER)")
	for _, typ := range []string{"DATE", "TIMESTAMP", "TIMESTAMPTZ", "TIME", "INTERVAL", "DECIMAL(18,3)"} {
		mustExec(t, conn, "BEGIN")
		mustExec(t, conn, "INSERT INTO kept VALUES (1)")
		mustExec(t, conn, "SAVEPOINT before")
		if err := conn.QueryRow(ctx, "SELECT x > $1 FROM (SELECT NULL::"+typ+" AS x)", "2026-12-28 x").Scan(new(*bool)); pgCode(err) != "22P02" {
			t.Errorf("%s: %v", typ, err)
		}
		mustExec(t, conn, "ROLLBACK TO SAVEPOINT before")
		mustExec(t, conn, "COMMIT")
	}
	var n int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM kept").Scan(&n); err != nil || n != 6 {
		t.Errorf("%d rows kept, %v; want 6", n, err)
	}

	// A list may hold NULL.
	r := conn.PgConn().ExecParams(ctx, "SELECT count(*) FROM (VALUES ('a'), ('b')) v(x) WHERE x = ANY($1)",
		[][]byte{[]byte("{NULL,a,NULL}")}, []uint32{pgtype.TextArrayOID}, nil, nil).Read()
	if r.Err != nil || string(r.Rows[0][0]) != "1" {
		t.Errorf("a list with NULL: %s, %v; want 1 row", r.Rows, r.Err)
	}
}
