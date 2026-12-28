package pgwire

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/akkio-inc/igloo/internal/catalog"
	"github.com/akkio-inc/igloo/internal/engine"
	"github.com/akkio-inc/igloo/internal/maintenance"
)

// randomTypes are types a table's column may have, with what makes a value of
// each from i, a row's number, and a number of the column's own, %[1]d. Some
// come sorted, some at random, some in a few values, some mostly alike.
var randomTypes = []struct{ typ, value string }{
	{"BIGINT", "i * 3 - 1000"},
	{"BIGINT", "(hash(i + %[1]d) >> 1)::BIGINT"},
	{"BIGINT", "CASE WHEN i %% 50000 = 7 THEN i ELSE 42 END"},
	{"INTEGER", "((hash(i + %[1]d) >> 40)::BIGINT - 8000000)::INTEGER"},
	{"INTEGER", "(i %% 17)::INTEGER"},
	// No plain zero beside -0.0: they are equal, so either could stand for a group of both.
	{"DOUBLE", "CASE i %% 1001 WHEN 0 THEN 'nan'::DOUBLE WHEN 1 THEN 'inf'::DOUBLE WHEN 2 THEN '-inf'::DOUBLE WHEN 3 THEN -0.0::DOUBLE ELSE (i - 5000.5) / 7.0 END"},
	{"REAL", "((i %% 4096) / 8.0)::REAL"},
	{"DECIMAL(9,2)", "((i %% 1000000) / 100.0)::DECIMAL(9,2)"},
	{"DECIMAL(18,4)", "((hash(i + %[1]d) %% 1000000000)::BIGINT / 10000.0)::DECIMAL(18,4)"},
	{"DECIMAL(38,6)", "((i * 1000003)::DECIMAL(30,0) / 3)::DECIMAL(38,6)"},
	{"DATE", "DATE '2020-01-01' + (i // 700)::INTEGER"},
	{"DATE", "DATE '1960-01-01' + (hash(i + %[1]d) %% 40000)::INTEGER"},
	{"TIMESTAMP", "TIMESTAMP '1999-12-31 23:59:59.999999' + INTERVAL (i) SECOND"},
	{"TIMESTAMPTZ", "TIMESTAMPTZ '2026-03-29 00:00:00+00' + INTERVAL ((hash(i + %[1]d) %% 10000000)::BIGINT) SECOND"},
	{"BOOLEAN", "hash(i + %[1]d) %% 3 = 0"},
	{"VARCHAR", "'v' || (i %% 23)"},
	{"VARCHAR", "md5((i + %[1]d)::VARCHAR)"},
	{"VARCHAR", "CASE WHEN i %% 9 = 0 THEN '' ELSE repeat('é' || (i %% 300), 1 + (i %% 11)::INTEGER) END"},
	{"BLOB", "encode('b' || (i %% 5000))"},
	{"UUID", "md5((i + %[1]d)::VARCHAR)::UUID"},
	{"INTEGER[]", "[(i %% 5)::INTEGER, NULL, (i %% 7)::INTEGER]"},
	{"STRUCT(a VARCHAR, b BIGINT)", "{'a': 's' || (i %% 5), 'b': i}"},
}

type randomColumn struct {
	name, typ, value string
}

// at is the value the column has in row i, an expression.
func (c randomColumn) at(i int) string {
	return "(SELECT " + c.value + " FROM (VALUES (" + strconv.Itoa(i) + "::BIGINT)) r(i))"
}

func (c randomColumn) nested() bool {
	return strings.ContainsAny(c.typ, "[") || strings.HasPrefix(c.typ, "STRUCT")
}

// randomTable is a table that changes at random, and queries of it. Its id is
// unique, and says of a row what its other columns held when it was written.
type randomTable struct {
	*rand.Rand
	name    string
	columns []randomColumn
	made    int // names given to columns
	rows    int // ids given to rows
}

func (r *randomTable) pick(from []randomColumn) randomColumn { return from[r.IntN(len(from))] }

// newColumn is a column of a random type that is NULL in a share of its rows.
func (r *randomTable) newColumn() randomColumn {
	k := randomTypes[r.IntN(len(randomTypes))]
	r.made++
	value := k.value
	if strings.Contains(value, "%[1]d") {
		value = fmt.Sprintf(value, r.IntN(1000))
	} else {
		value = strings.ReplaceAll(value, "%%", "%")
	}
	switch r.IntN(6) {
	case 0:
		value = "CASE WHEN i % 7 = 2 THEN NULL ELSE " + value + " END"
	case 1:
		value = "CASE WHEN i % 1013 <> 5 THEN NULL ELSE " + value + " END"
	}
	return randomColumn{fmt.Sprintf("c%d", r.made), k.typ, value}
}

func (r *randomTable) insert() string {
	n := []int{1, 40, 3000, 122880, 130000, 250000}[r.IntN(6)]
	names, values := []string{"id"}, []string{"i"}
	for _, c := range r.columns {
		names, values = append(names, c.name), append(values, c.value)
	}
	q := fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM range(%d, %d) r(i)", r.name, strings.Join(names, ", "), strings.Join(values, ", "), r.rows, r.rows+n)
	r.rows += n
	return q
}

// where is a random condition on the table's columns.
func (r *randomTable) where(depth int) string {
	if depth > 0 && r.IntN(2) == 0 {
		op := []string{" AND ", " AND ", " OR "}[r.IntN(3)]
		return "(" + r.where(depth-1) + op + r.where(depth-1) + ")"
	}
	c := randomColumn{"id", "BIGINT", "i"}
	if r.IntN(4) > 0 {
		c = r.pick(r.columns)
	}
	v := func() string { return c.at(r.IntN(r.rows + 10)) }
	switch r.IntN(9) {
	case 0:
		return c.name + " IS NULL"
	case 1:
		return c.name + " IS NOT NULL"
	case 2:
		return fmt.Sprintf("%s IN (%s, %s, %s)", c.name, v(), v(), v())
	case 3:
		return fmt.Sprintf("%s BETWEEN %s AND %s", c.name, v(), v())
	case 4:
		return fmt.Sprintf("%s IS DISTINCT FROM %s", c.name, v())
	case 5:
		if c.typ == "VARCHAR" {
			return c.name + " LIKE '" + []string{"v1%", "%9", "é1%", "%ab%", ""}[r.IntN(5)] + "'"
		}
		return fmt.Sprintf("id %% %d = %d", 2+r.IntN(40), r.IntN(3))
	default:
		return c.name + []string{" = ", " <> ", " < ", " <= ", " > ", " >= "}[r.IntN(6)] + v()
	}
}

// query is a random query whose rows come in one order only.
func (r *randomTable) query() string {
	var some []string
	for _, c := range r.columns {
		if r.IntN(3) == 0 {
			some = append(some, c.name)
		}
	}
	list := strings.Join(append([]string{"id"}, some...), ", ")
	c := r.pick(r.columns)
	from := " FROM " + r.name
	switch r.IntN(12) {
	case 0:
		return "SELECT count(*)" + from
	case 1:
		return "SELECT count(*), count(" + c.name + "), count(DISTINCT " + c.name + ")" + from + " WHERE " + r.where(1)
	case 2:
		return "SELECT " + list + from + " WHERE " + r.where(1) + " ORDER BY id LIMIT 200"
	case 3:
		return "SELECT " + c.name + ", id" + from + " ORDER BY 1 DESC NULLS LAST, 2 LIMIT 50"
	case 4:
		return "SELECT " + c.name + ", id" + from + " WHERE " + r.where(0) + " ORDER BY 1, 2 LIMIT 50"
	case 5:
		return "SELECT count(*), sum(a.id), bit_xor(hash(a." + c.name + "))" + from + " a JOIN (SELECT id" + from + " WHERE " + r.where(1) + " AND id % 97 = 3) b ON a.id = b.id"
	case 6:
		return "SELECT count(*)" + from + " WHERE " + c.name + " IN (SELECT " + c.name + from + " WHERE id % 5003 = 1) AND " + r.where(0)
	case 7:
		return "SELECT " + c.name + ", count(*), min(id), max(id)" + from + " WHERE " + r.where(1) + " GROUP BY 1 ORDER BY 3 LIMIT 100"
	case 8:
		return "SELECT count(*), max(rn) FROM (SELECT row_number() OVER (PARTITION BY id % 7 ORDER BY id) AS rn, " + c.name + from + " WHERE " + r.where(1) + ")"
	case 9:
		return "SELECT count(*) FROM (SELECT " + c.name + from + " LIMIT 70000)"
	default:
		return "SELECT count(*), bit_xor(hash(" + list + "))" + from + " WHERE " + r.where(2)
	}
}

// change is a random change of the table, or "" for none.
func (r *randomTable) change() string {
	i := r.IntN(len(r.columns))
	c := &r.columns[i]
	switch r.IntN(13) {
	case 0, 1, 2:
		return r.insert()
	case 3, 4:
		return "DELETE FROM " + r.name + " WHERE " + fmt.Sprintf("id %% %d = %d", 3+r.IntN(60), r.IntN(3))
	case 5:
		from := r.IntN(r.rows)
		return fmt.Sprintf("DELETE FROM %s WHERE id BETWEEN %d AND %d", r.name, from, from+r.IntN(5000))
	case 6:
		return fmt.Sprintf("UPDATE %s SET %s = %s WHERE id %% %d = 1", r.name, c.name, c.at(r.IntN(r.rows)), 5+r.IntN(200))
	case 7:
		from := r.rows - 20
		r.rows += 20
		return fmt.Sprintf("MERGE INTO %s t USING (SELECT i AS id FROM range(%d, %d) r(i)) s ON t.id = s.id "+
			"WHEN MATCHED THEN UPDATE SET %s = NULL WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)", r.name, max(from, 0), from+40, c.name)
	case 8:
		added := r.newColumn()
		if strings.HasSuffix(added.typ, "[]") || strings.HasPrefix(added.typ, "STRUCT") || strings.HasPrefix(added.typ, "MAP") {
			// DuckDB-Iceberg adds none.
			return ""
		}
		if r.IntN(2) == 0 {
			// A name another column had, for a column that is not that one.
			added.name = "again"
			if slices.ContainsFunc(r.columns, func(c randomColumn) bool { return c.name == "again" }) {
				return ""
			}
		}
		r.columns = append(r.columns, added)
		return "ALTER TABLE " + r.name + " ADD COLUMN " + added.name + " " + added.typ
	case 9:
		if len(r.columns) < 4 {
			return ""
		}
		q := "ALTER TABLE " + r.name + " DROP COLUMN " + c.name
		r.columns = slices.Delete(r.columns, i, i+1)
		return q
	case 10:
		r.made++
		was := c.name
		c.name = fmt.Sprintf("c%d", r.made)
		return "ALTER TABLE " + r.name + " RENAME COLUMN " + was + " TO " + c.name
	case 11:
		wider := map[string]string{"INTEGER": "BIGINT", "REAL": "DOUBLE", "DECIMAL(9,2)": "DECIMAL(12,2)"}[c.typ]
		if wider == "" {
			return ""
		}
		c.typ, c.value = wider, "("+c.value+")::"+wider
		return "ALTER TABLE " + r.name + " ALTER COLUMN " + c.name + " SET DATA TYPE " + wider
	default:
		return ""
	}
}

// answer returns query's rows as text, or its error.
func answer(conn *pgx.Conn, query string) string {
	rows, err := conn.Query(context.Background(), query)
	if err != nil {
		return "error: " + err.Error()
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		for _, v := range rows.RawValues() {
			if v == nil {
				b.WriteString("NULL|")
			} else {
				fmt.Fprintf(&b, "%s|", v)
			}
		}
		b.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		return "error: " + err.Error()
	}
	return b.String()
}

// engineExec runs a statement in the engine, as no session does.
func engineExec(t *testing.T, eng *engine.Engine, stmt string) {
	t.Helper()
	conn, err := eng.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close() //nolint:errcheck
	if _, err := conn.ExecContext(context.Background(), stmt, nil); err != nil {
		t.Fatalf("%s: %v", stmt, err)
	}
}

// TestDecodedCopiesAnswerAtRandom changes a table at random and compares what a
// replica that reads copies answers to random queries with what one that reads
// Parquet does. IGLOO_TEST_DECODED_SEEDS has it try so many tables, from the
// seed in IGLOO_TEST_DECODED_SEED.
func TestDecodedCopiesAnswerAtRandom(t *testing.T) {
	t.Parallel()
	number := func(name string, or int) int {
		if v := os.Getenv(name); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			return n
		}
		return or
	}
	first := number("IGLOO_TEST_DECODED_SEED", 1)
	for seed := first; seed < first+number("IGLOO_TEST_DECODED_SEEDS", 1); seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			compareAtRandom(t, uint64(seed))
		})
	}
}

func compareAtRandom(t *testing.T, seed uint64) {
	ctx := context.Background()
	vc := newViewCatalog(t)
	parquet := vc.replica(t)
	copies := decodedReplica(t, vc, 1<<30)
	plain, fast := parquet.admin(t, pgx.QueryExecModeSimpleProtocol), copies.admin(t, pgx.QueryExecModeSimpleProtocol)
	cat, err := catalog.Open(ctx, vc.cfg)
	if err != nil {
		t.Fatal(err)
	}

	r := &randomTable{Rand: rand.New(rand.NewPCG(seed, 0)), name: "lake.public.random", rows: 0}
	defs := []string{"id BIGINT"}
	for range 4 + r.IntN(8) {
		c := r.newColumn()
		r.columns = append(r.columns, c)
		defs = append(defs, c.name+" "+c.typ)
	}
	version := 2 + r.IntN(2)
	mustExec(t, plain, fmt.Sprintf("CREATE TABLE %s (%s) WITH ('format-version' = '%d')", r.name, strings.Join(defs, ", "), version))
	if r.IntN(4) == 0 {
		mustExec(t, plain, "ALTER TABLE "+r.name+" SET PARTITIONED BY (bucket(3, id))")
	}
	mustExec(t, plain, r.insert())
	mustExec(t, plain, r.insert())

	history := []string{}
	refused, asked := 0, 0
	for step := range 12 {
		// The replica that copies files does so whatever the server's order of
		// rows is by default.
		setting := fmt.Sprintf("SET GLOBAL preserve_insertion_order = %t", r.IntN(2) == 0)
		engineExec(t, copies.eng, setting)
		had := slices.Clone(r.columns)
		if q := r.change(); q != "" {
			history = append(history, q)
			_, err := []*pgx.Conn{plain, fast}[r.IntN(2)].Exec(ctx, q)
			switch {
			case err != nil && strings.Contains(err.Error(), "Attempted to add schema with id"):
				// Once a column added is dropped again, DuckDB-Iceberg gives the next schema a number that is taken.
				r.columns = had
			case err != nil:
				t.Fatalf("seed %d, step %d: %.300s: %v", seed, step, q, err)
			}
		}
		switch r.IntN(8) {
		case 0:
			history = append(history, "-- compact")
			m := maintenance.New(cat, vc.cfg.Storage.Location, maintenance.Options{Retention: time.Hour}, slog.New(slog.DiscardHandler))
			m.RunOnce(ctx)
		case 1:
			history = append(history, "-- empty the cache")
			if err := copies.eng.EmptyCache(ctx); err != nil {
				t.Fatal(err)
			}
		}
		// Each replica sees the table's new state.
		for _, c := range []*pgx.Conn{plain, fast} {
			mustExec(t, c, "SELECT count(*) FROM "+r.name)
		}
		var queries []string
		for range 8 {
			queries = append(queries, r.query())
		}
		if snapshots := vc.fake.Metadata("public", "random").Snapshots(); len(snapshots) > 1 {
			at := snapshots[r.IntN(len(snapshots))].SnapshotID
			queries = append(queries, fmt.Sprintf("SELECT count(*), sum(id), bit_xor(hash(id)) FROM %s AT (VERSION => %d) WHERE id %% 5 > 0", r.name, at))
		}
		// Read over and over, the files get copies, of more columns each time.
		for round := range 3 {
			for _, q := range queries {
				want, got := answer(plain, q), answer(fast, q)
				asked++
				if strings.HasPrefix(want, "error: ") {
					refused++
					if strings.HasPrefix(got, "error: ") {
						continue
					}
				}
				if got != want {
					t.Fatalf("seed %d, step %d, round %d, a table of format %d after\n%s\n%s:\n got %.400s\nwant %.400s\n%+v", seed, step, round, version,
						strings.Join(history, "\n"), q, got, want, decodedStats(t, copies.eng))
				}
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	s := decodedStats(t, copies.eng)
	t.Logf("seed %d: %d queries, %d refused alike, %+v", seed, asked, refused, s)
	if s.Hits < 100 {
		t.Errorf("seed %d: few scans read copies", seed)
	}
	if refused > asked/10 {
		t.Errorf("seed %d: %d of %d queries failed on both", seed, refused, asked)
	}
}
