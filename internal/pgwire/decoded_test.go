package pgwire

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/akkio-inc/igloo/internal/engine"
)

func init() {
	// Files are copied once they are worth it, without waiting for other queries.
	engine.DecodedSettle, engine.DecodedLookEvery, engine.DecodedMinFile = 0, 50*time.Millisecond, 0
	// However full the disk of the machine that runs the tests is.
	engine.DiskSpace = func(dir string) (total, avail uint64, err error) {
		if free, set := freeDisk.Load(filepath.Dir(dir)); set {
			return 100 << 30, free.(uint64), nil
		}
		return 100 << 30, 50 << 30, nil
	}
}

// freeDisk is what is free of the disks of some cache directories, of 100 GiB.
var freeDisk sync.Map

// decodedReplica is a replica that copies hot table files into DuckDB's
// format, in up to size bytes.
func decodedReplica(t *testing.T, vc *viewCatalog, size int64) *viewReplica {
	t.Helper()
	was := vc.cfg.Cache
	defer func() { vc.cfg.Cache = was }()
	vc.cfg.Cache.Dir, vc.cfg.Cache.DecodedSize = filepath.Dir(decodedDirOf(vc)), size
	r := vc.replica(t)
	if _, err := os.Stat(decodedDirOf(vc)); err != nil {
		t.Fatalf("copies are not on: %v", err)
	}
	return r
}

// decodedDirOf is where decodedReplica's copies are.
func decodedDirOf(vc *viewCatalog) string {
	if vc.cfg.Cache.Dir != "" {
		return filepath.Join(vc.cfg.Cache.Dir, "decoded")
	}
	return filepath.Join(vc.cfg.Storage.Location+"-cache", "decoded")
}

func decodedStats(t *testing.T, eng *engine.Engine) engine.DecodedStats {
	t.Helper()
	s, err := eng.DecodedStats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// copyFiles reads the table until every file the query opens has a copy.
func copyFiles(t *testing.T, r *viewReplica, conn *pgx.Conn, query string) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		before := decodedStats(t, r.eng)
		mustExec(t, conn, query)
		after := decodedStats(t, r.eng)
		if after.Misses == before.Misses && after.Hits > before.Hits {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("files still without copies: %+v", after)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// allRows returns query's rows as text, in the order they come.
func allRows(t *testing.T, conn *pgx.Conn, query string) string {
	t.Helper()
	rows, err := conn.Query(context.Background(), query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		for _, v := range rows.RawValues() {
			if v == nil {
				b.WriteString("\x00|")
			} else {
				fmt.Fprintf(&b, "%s|", v)
			}
		}
		b.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return b.String()
}

// TestDecodedCopiesAnswerAsParquetDoes compares a replica that reads copies
// with one that reads Parquet, over every change a table can go through once
// its files have copies.
func TestDecodedCopiesAnswerAsParquetDoes(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	parquet := vc.replica(t)
	copies := decodedReplica(t, vc, 1<<30)
	plain, fast := parquet.admin(t, pgx.QueryExecModeSimpleProtocol), copies.admin(t, pgx.QueryExecModeSimpleProtocol)

	mustExec(t, plain, "CREATE TABLE lake.public.visits (id BIGINT, small INTEGER, day DATE, seen TIMESTAMPTZ, moment TIMESTAMP, "+
		"price DECIMAL(18,4), score DOUBLE, ratio REAL, ok BOOLEAN, code VARCHAR, note VARCHAR, raw BLOB, person UUID, "+
		"tags VARCHAR[], place STRUCT(city VARCHAR, zip INTEGER), "+
		// What DuckDB calls a row's place in its file, which is what a copy keeps the rows by.
		"file_row_number BIGINT)")
	insert := func(from, to int) string {
		return fmt.Sprintf("INSERT INTO lake.public.visits SELECT i, (i %% 1000)::INTEGER, DATE '2026-01-01' + (i // 5000)::INTEGER, "+
			"TIMESTAMPTZ '2026-01-01 00:00:00+00' + INTERVAL (i) SECOND, TIMESTAMP '2026-01-01' + INTERVAL (i) MINUTE, "+
			"(i * 1.2345)::DECIMAL(18,4), CASE WHEN i %% 97 = 0 THEN 'nan'::DOUBLE WHEN i %% 89 = 0 THEN NULL ELSE i / 7.0 END, (i / 3.0)::REAL, "+
			"CASE WHEN i %% 11 = 0 THEN NULL ELSE i %% 2 = 0 END, CASE WHEN i %% 13 = 0 THEN NULL ELSE 'c' || (i %% 20) END, "+
			"repeat('é' || i, (i %% 5)::INTEGER), encode('b' || i), md5(i::VARCHAR)::UUID, ['t' || (i %% 3), NULL], "+
			"{'city': 'town ' || (i %% 9), 'zip': (i %% 700)::INTEGER}, -i FROM range(%d, %d) r(i)", from, to)
	}
	mustExec(t, plain, insert(0, 260000))
	mustExec(t, plain, insert(260000, 300000))
	queries := []string{
		"SELECT count(*) FROM lake.public.visits",
		"SELECT count(*), count(ok), count(code), sum(small), min(day), max(seen), sum(price), count(DISTINCT code), bit_xor(hash(id, small, day, seen, moment, price, score, ratio, ok, code, note, raw, person, file_row_number)) FROM lake.public.visits",
		"SELECT id, small, day, seen, moment, price, score, ratio, ok, code, note, raw, person, file_row_number FROM lake.public.visits WHERE id BETWEEN 122870 AND 122890 ORDER BY id",
		"SELECT id, tags, place FROM lake.public.visits WHERE id % 50000 = 3 ORDER BY id",
		"SELECT place.city, count(*) FROM lake.public.visits GROUP BY 1 ORDER BY 1",
		"SELECT count(*) FROM (SELECT id FROM lake.public.visits LIMIT 5000)",
		"SELECT id, code FROM lake.public.visits WHERE small = 7 ORDER BY id",
		"SELECT code, count(*), sum(price) FROM lake.public.visits WHERE day >= '2026-02-01' AND code IN ('c1', 'c5') GROUP BY 1 ORDER BY 1",
		"SELECT count(*) FROM lake.public.visits WHERE score IS NULL OR isnan(score)",
		"SELECT count(*) FROM lake.public.visits WHERE note LIKE '%99%' AND NOT ok",
		"SELECT count(*), sum(a.id) FROM lake.public.visits a JOIN (SELECT id FROM lake.public.visits WHERE small = 3 AND day = '2026-01-04') b ON a.id = b.id",
		"SELECT id FROM lake.public.visits ORDER BY price DESC LIMIT 20",
		"SELECT person FROM lake.public.visits WHERE person = md5('271828')::UUID",
	}
	compare := func(after string) {
		t.Helper()
		for range 2 {
			for _, q := range queries {
				if want, got := allRows(t, plain, q), allRows(t, fast, q); got != want {
					t.Errorf("after %s, %s:\n got %.300s\nwant %.300s", after, q, got, want)
				}
			}
		}
	}
	compare("loading")
	const wide = "SELECT count(DISTINCT id), max(note) FROM lake.public.visits"
	copyFiles(t, copies, fast, wide)
	compare("copying")
	before := decodedStats(t, copies.eng)
	mustExec(t, fast, wide)
	if after := decodedStats(t, copies.eng); after.Hits == before.Hits || after.Misses != before.Misses || after.HandedOver != before.HandedOver {
		t.Errorf("a plain scan did not read the copies: %+v, then %+v", before, after)
	}

	// Each change is made on one replica or the other, and read on both.
	steps := []struct {
		name, sql string
		conn      *pgx.Conn
	}{
		{"an insert", insert(300000, 330000), plain},
		{"a delete", "DELETE FROM lake.public.visits WHERE id % 7 = 3", plain},
		{"a second delete", "DELETE FROM lake.public.visits WHERE id BETWEEN 100000 AND 130000", fast},
		{"an update", "UPDATE lake.public.visits SET code = 'new', price = price + 1 WHERE small = 7", fast},
		{"a merge", "MERGE INTO lake.public.visits v USING (SELECT i AS id FROM range(329990, 330010) r(i)) s ON v.id = s.id " +
			"WHEN MATCHED THEN UPDATE SET note = 'merged' WHEN NOT MATCHED THEN INSERT (id, note) VALUES (s.id, 'added')", fast},
		{"a wider column", "ALTER TABLE lake.public.visits ALTER COLUMN small SET DATA TYPE BIGINT", plain},
		{"a new column", "ALTER TABLE lake.public.visits ADD COLUMN extra INTEGER", plain},
		{"a renamed column", "ALTER TABLE lake.public.visits RENAME COLUMN code TO kind", plain},
	}
	for _, s := range steps {
		mustExec(t, s.conn, s.sql)
		for _, c := range []*pgx.Conn{plain, fast} {
			mustExec(t, c, "SELECT count(*) FROM lake.public.visits")
		}
		if s.name == "a renamed column" {
			for i := range queries {
				queries[i] = strings.ReplaceAll(queries[i], "code", "kind")
			}
			queries = append(queries, "SELECT count(extra), count(*) FROM lake.public.visits WHERE extra IS NULL")
		}
		compare(s.name)
		copyFiles(t, copies, fast, wide)
		compare(s.name + " and copying")
	}
	t.Logf("%+v", decodedStats(t, copies.eng))
}

// TestDecodedCopiesKeepSnapshots checks that a transaction reads the table as
// it was when it began, copies or not, and that policies hold over copies.
func TestDecodedCopiesKeepSnapshots(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	r := decodedReplica(t, vc, 1<<30)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	other := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, admin, "CREATE TABLE lake.public.orders AS SELECT i AS id, i % 4 AS region FROM range(200000) r(i)")
	const q = "SELECT count(*), sum(id) FROM lake.public.orders WHERE region < 4"
	want := allRows(t, admin, q)

	mustExec(t, other, "BEGIN")
	if got := allRows(t, other, q); got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
	copyFiles(t, r, admin, q)
	// Files come in any order, but a file's rows in its own.
	var ids strings.Builder
	for i := range 200000 {
		fmt.Fprintf(&ids, "%d|\n", i)
	}
	if got := allRows(t, admin, "SELECT id FROM lake.public.orders"); got != ids.String() {
		t.Errorf("a file's rows come out of order from its copy: %.200s", got)
	}
	mustExec(t, admin, "DELETE FROM lake.public.orders WHERE region = 1")
	if got := allRows(t, other, q); got != want {
		t.Errorf("an open transaction sees a later delete: got %s, want %s", got, want)
	}
	mustExec(t, other, "COMMIT")
	if got := allRows(t, other, "SELECT count(*) FROM lake.public.orders"); got != "150000|\n" {
		t.Errorf("after the delete: %s rows", got)
	}

	mustExec(t, admin, "GRANT SELECT ON lake.public.orders TO walt")
	mustExec(t, admin, "CREATE ROW ACCESS POLICY own_region AS (region BIGINT) RETURNS BOOLEAN -> current_user() = 'igloo' OR region = 2")
	mustExec(t, admin, "ALTER TABLE lake.public.orders ADD ROW ACCESS POLICY own_region ON (region)")
	copyFiles(t, r, admin, q)
	before := decodedStats(t, r.eng)
	if got := allRows(t, r.dbt(t), "SELECT count(*), min(region), max(region) FROM lake.public.orders"); got != "50000|2|2|\n" {
		t.Errorf("under the policy: %s", got)
	}
	if after := decodedStats(t, r.eng); after.Hits == before.Hits {
		t.Errorf("the policy's scan read no copy: %+v", after)
	}

	// Nothing names the copies' databases, and no one may call their functions.
	for _, c := range []string{"SELECT database_name FROM duckdb_databases()", "SELECT database_name, table_name FROM duckdb_tables()",
		"SELECT database_name, table_name, column_name FROM duckdb_columns()", "SELECT table_catalog, table_name FROM information_schema.tables", "SHOW DATABASES"} {
		if got := allRows(t, admin, c); strings.Contains(got, "igloo_copy") || strings.Contains(got, "decoded") {
			t.Errorf("%s lists the copies: %s", c, got)
		}
	}
	for n := range 40 {
		for _, q := range []string{"SELECT * FROM %q.main.copy", "SELECT * FROM %q.copy", "DETACH %q", "USE %q", "DROP TABLE %q.main.copy", "DELETE FROM %q.main.copy", "SELECT * FROM duckdb_table_sample('%q.main.copy')"} {
			for _, name := range []string{"\x80igloo_copy_", "igloo_copy_", "\u0080igloo_copy_"} {
				q := strings.ReplaceAll(q, "%q", `"`+name+strconv.Itoa(n)+`"`)
				if _, err := admin.Exec(context.Background(), q); err == nil {
					t.Errorf("an admin may name a copy: %q", q)
				}
			}
		}
	}
	if _, err := admin.Exec(context.Background(), "SELECT * FROM igloo_decoded_cache_clear()"); err == nil {
		t.Error("an admin may delete the copies")
	}
	files, err := filepath.Glob(filepath.Join(decodedDirOf(vc), "*.duckdb"))
	if err != nil || len(files) == 0 {
		t.Fatalf("the copies' files: %v, %v", files, err)
	}
	walt := r.dbt(t)
	for _, q := range []string{"SELECT * FROM read_duckdb('%s', table_name = 'f0')", "SELECT size FROM read_blob('%s')", "ATTACH '%s' AS peek (READ_ONLY)", "SELECT * FROM '%s'"} {
		if _, err := walt.Exec(context.Background(), fmt.Sprintf(q, files[0])); err == nil {
			t.Errorf("a writer may read the copies' file: "+q, files[0])
		}
	}
}

// TestDecodedCopiesGo checks that emptying the cache, as erasure requests do,
// leaves no copy on disk, even while a transaction reads one, and that copies
// give way to files read more once they reach their size.
func TestDecodedCopiesGo(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	r := decodedReplica(t, vc, 24<<20)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	const secret = "0123456789-only-in-this-table"
	mustExec(t, admin, "CREATE TABLE lake.public.people AS SELECT i AS id, '"+secret+"' || i AS name FROM range(150000) r(i)")
	const q = "SELECT count(*), max(name) FROM lake.public.people"
	copyFiles(t, r, admin, q)
	dir := decodedDirOf(vc)
	files := func() (names []string) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			names = append(names, e.Name())
		}
		return names
	}
	old := files()
	reading := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, reading, "BEGIN")
	want := allRows(t, reading, q)
	if err := r.eng.EmptyCache(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, name := range files() {
		for _, was := range old {
			if name == was {
				t.Errorf("%s is still there", name)
			}
		}
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(b), "only-in-this-table") {
			t.Errorf("%s still holds rows", name)
		}
	}
	if s := decodedStats(t, r.eng); s.Files != 0 || s.Bytes == 0 {
		t.Errorf("after emptying, with one still open: %+v", s)
	}
	if got := allRows(t, reading, q); got != want {
		t.Errorf("an open transaction after emptying: got %s, want %s", got, want)
	}
	mustExec(t, reading, "COMMIT")
	if s := decodedStats(t, r.eng); s.Files != 0 || s.Bytes != 0 {
		t.Errorf("after emptying: %+v", s)
	}
	copyFiles(t, r, admin, q)

	// A process that makes no copies deletes what an earlier one left.
	cfg := vc.cfg
	cfg.Cache.Dir, cfg.Cache.DecodedSize, cfg.DuckDB.TempDir = t.TempDir(), -1, t.TempDir()
	left := filepath.Join(cfg.Cache.Dir, "decoded", "1.duckdb")
	if err := errors.Join(os.MkdirAll(filepath.Dir(left), 0o750), os.WriteFile(left, []byte("rows"), 0o600)); err != nil {
		t.Fatal(err)
	}
	next, err := engine.Open(context.Background(), cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close() //nolint:errcheck
	if _, err := os.Stat(left); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("an earlier process's copies are still there: %v", err)
	}

	// Random numbers take some 8 bytes each in either format: 9 MB a table.
	for i := range 4 {
		mustExec(t, admin, fmt.Sprintf("CREATE TABLE lake.public.t%d AS SELECT i, (hash(i + %d) >> 1)::BIGINT AS h FROM range(1000000) r(i)", i, i))
	}
	for i := range 4 {
		// Each is read twice as often as the one before, so takes its room.
		for range 4 << i {
			mustExec(t, admin, fmt.Sprintf("SELECT sum(i), bit_xor(h) FROM lake.public.t%d", i))
		}
		copyFiles(t, r, admin, fmt.Sprintf("SELECT sum(i), bit_xor(h) FROM lake.public.t%d", i))
	}
	s := decodedStats(t, r.eng)
	if s.Evicted == 0 || s.Bytes > 24<<20 {
		t.Errorf("past their size: %+v", s)
	}
	t.Logf("%+v", s)
}

// TestDecodedCopiesWaitForRoom checks that a file there is no room for is copied
// once there is.
func TestDecodedCopiesWaitForRoom(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	r := decodedReplica(t, vc, 1<<30)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	// Random numbers take some 8 bytes each in either format.
	mustExec(t, admin, "CREATE TABLE lake.public.waits AS SELECT (hash(i) >> 1)::BIGINT AS h FROM range(1000000) r(i)")
	const query = "SELECT bit_xor(h) FROM lake.public.waits"
	free := func(room uint64) {
		// The caches always leave 5% of the 100 GiB. Until the disk is measured again,
		// they leave half of the 50 GiB that were free at the start, so have no room at
		// all; from then on copies may take half of room.
		freeDisk.Store(filepath.Dir(decodedDirOf(vc)), 5<<30+room)
	}
	until := func(what string, done func() bool) {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); !done(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s: %+v", what, decodedStats(t, r.eng))
			}
		}
	}
	free(6 << 20)
	mustExec(t, admin, query)
	mustExec(t, admin, query)
	until("it was not found too large", func() bool { return wantedOf(t, r.eng, 1<<40) > 0 })
	until("the full disk was not measured", func() bool { return decodedStats(t, r.eng).Wanted == 0 })
	if s := decodedStats(t, r.eng); s.Files != 0 {
		t.Fatalf("copied without room: %+v", s)
	}
	free(24 << 20)
	until("the room was not measured", func() bool { return decodedStats(t, r.eng).Wanted > 0 })
	// The first read after the next look for files to copy, 50 ms later or so, has it
	// copied. A fourth would for the number of reads alone, so there are three at most.
	measured, reads := time.Now(), []time.Duration{200 * time.Millisecond, 2 * time.Second, 8 * time.Second}
	until("it was not copied once there was room", func() bool {
		if len(reads) > 0 && time.Since(measured) >= reads[0] {
			reads = reads[1:]
			mustExec(t, admin, query)
		}
		return decodedStats(t, r.eng).Files == 1
	})
}

// TestDecodedCopiesStay checks that a copy does not give way to a file read only
// a little more often: the two would replace one another for good.
func TestDecodedCopiesStay(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	r := decodedReplica(t, vc, 12<<20)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	for _, name := range []string{"first", "second"} {
		mustExec(t, admin, "CREATE TABLE lake.public."+name+" AS SELECT (hash(i) >> 1)::BIGINT AS h FROM range(1000000) r(i)")
	}
	read := func(name string, times int) {
		for range times {
			mustExec(t, admin, "SELECT bit_xor(h) FROM lake.public."+name)
		}
	}
	read("first", 20)
	copyFiles(t, r, admin, "SELECT bit_xor(h) FROM lake.public.first")
	read("second", 30)
	time.Sleep(time.Second)
	if s := decodedStats(t, r.eng); s.Files != 1 || s.Evicted != 0 {
		t.Errorf("the copy gave way to a file read half as much again: %+v", s)
	}
	read("second", 40)
	copyFiles(t, r, admin, "SELECT bit_xor(h) FROM lake.public.second")
	if s := decodedStats(t, r.eng); s.Files != 1 || s.Evicted != 1 {
		t.Errorf("the copy did not give way to a file read three times as often: %+v", s)
	}
}

// TestDecodedCopiesWhileThreadsChange checks that copies being made neither
// stop DuckDB from changing its number of threads, at which it joins them all,
// nor hold up a stop.
func TestDecodedCopiesWhileThreadsChange(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	r := decodedReplica(t, vc, 1<<30)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	const q = "SELECT count(*), max(c0), max(c1) FROM lake.public.wide"
	mustExec(t, admin, "CREATE TABLE lake.public.wide AS SELECT i::VARCHAR AS c0, md5(i::VARCHAR) AS c1 FROM range(3000000) r(i)")
	mustExec(t, admin, q)
	mustExec(t, admin, q)
	done := make(chan error, 1)
	go func() {
		for i := 0; ; i++ {
			if s, err := r.eng.DecodedStats(context.Background()); err != nil || s.Files > 0 {
				done <- err
				return
			}
			if _, err := admin.Exec(context.Background(), fmt.Sprintf("SET threads = %d", 2+i%3)); err != nil {
				done <- err
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Minute):
		t.Fatal("copying a file and changing the number of threads wait for each other")
	}
}

// TestDecodedCopiesUnderLoad runs readers beside writers, evictions and
// emptyings, and checks an invariant every snapshot keeps.
func TestDecodedCopiesUnderLoad(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	r := decodedReplica(t, vc, 8<<20)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, admin, "CREATE TABLE lake.public.ledger AS SELECT i AS id, i % 1000 AS amount, (hash(i) >> 1)::BIGINT AS noise FROM range(400000) r(i)")
	mustExec(t, admin, "INSERT INTO lake.public.ledger SELECT i, -(i % 1000), (hash(i) >> 1)::BIGINT FROM range(400000) r(i)")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	reads := make([]int, 6)
	for i := range reads {
		conn := r.admin(t, pgx.QueryExecModeSimpleProtocol)
		wg.Go(func() {
			for ctx.Err() == nil {
				var sum, noise, rows int64
				err := conn.QueryRow(context.Background(), "SELECT sum(amount)::BIGINT, count(DISTINCT noise), count(*) FROM lake.public.ledger").Scan(&sum, &noise, &rows)
				if err != nil {
					t.Errorf("read %d: %v", i, err)
					return
				}
				if sum != 0 || rows%2 != 0 || noise*2 != rows {
					t.Errorf("read %d: sum %d, %d distinct in %d rows", i, sum, noise, rows)
					return
				}
				reads[i]++
			}
		})
	}
	wg.Go(func() {
		for n := 400000; ctx.Err() == nil; n += 50000 {
			for _, q := range []string{
				fmt.Sprintf("INSERT INTO lake.public.ledger SELECT i, s * (i %% 1000), (hash(i) >> 1)::BIGINT FROM range(%d, %d) r(i), (VALUES (1), (-1)) v(s)", n, n+50000),
				fmt.Sprintf("DELETE FROM lake.public.ledger WHERE id BETWEEN %d AND %d", n-300000, n-290000),
			} {
				if _, err := admin.Exec(context.Background(), q); err != nil {
					t.Errorf("%s: %v", q, err)
					return
				}
			}
		}
	})
	wg.Go(func() {
		for ctx.Err() == nil {
			time.Sleep(3 * time.Second)
			if err := r.eng.EmptyCache(context.Background()); err != nil {
				t.Errorf("empty the cache: %v", err)
			}
		}
	})
	wg.Wait()
	s := decodedStats(t, r.eng)
	if s.Hits == 0 {
		t.Errorf("no read used a copy: %+v", s)
	}
	t.Logf("reads %v, %+v", reads, s)
}

// copyDisk returns the bytes the copies' directory holds, and whether one is
// being made.
func copyDisk(vc *viewCatalog) (bytes int64, making bool) {
	entries, _ := os.ReadDir(decodedDirOf(vc))
	for _, e := range entries {
		if info, err := e.Info(); err == nil {
			bytes += info.Size()
			making = making || strings.HasSuffix(e.Name(), ".new")
		}
	}
	return bytes, making
}

// TestDecodedCopiesStayWhileRead checks that a query reads the rows of a copy
// to the end though it gives way to others meanwhile, that copies keep within
// their size, and that a transaction left open stops none from being made.
func TestDecodedCopiesStayWhileRead(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	const size = 40 << 20
	r := decodedReplica(t, vc, size)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	for i := range 4 {
		mustExec(t, admin, fmt.Sprintf("CREATE TABLE lake.public.t%d AS SELECT i, (hash(i + %d) >> 1)::BIGINT AS h FROM range(2000000) r(i)", i, i))
	}
	read := func(i int) string { return fmt.Sprintf("SELECT sum(i), bit_xor(h) FROM lake.public.t%d", i) }
	copyFiles(t, r, admin, read(0))

	idle := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, idle, "BEGIN")
	want := allRows(t, idle, read(0))
	slow := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	rows, err := slow.Query(context.Background(), "SELECT i, h FROM lake.public.t0")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var sum, xor, count int64
	next := func(n int) {
		var i, h int64
		for ; n > 0 && rows.Next(); n-- {
			if err := rows.Scan(&i, &h); err != nil {
				t.Fatal(err)
			}
			sum, xor, count = sum+i, xor^h, count+1
		}
	}
	next(1000)

	done, most := make(chan struct{}), int64(0)
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-done:
				return
			case <-time.After(5 * time.Millisecond):
				bytes, _ := copyDisk(vc)
				most = max(most, bytes)
			}
		}
	})
	for n, i := range []int{1, 2, 3, 1} {
		// Each is read twice as often as the one before, so takes its room.
		for range 16 << n {
			mustExec(t, admin, read(i))
		}
		copyFiles(t, r, admin, read(i))
	}
	close(done)
	wg.Wait()
	if s := decodedStats(t, r.eng); s.Evicted < 2 {
		t.Errorf("few copies gave way: %+v", s)
	}
	if most > size+2<<20 {
		t.Errorf("copies took %d bytes", most)
	}

	next(1 << 30)
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprintf("%d|%d|\n", sum, xor); got != want || count != 2000000 {
		t.Errorf("%d rows from a copy that gave way: got %s, want %s", count, got, want)
	}
	if got := allRows(t, idle, read(0)); got != want {
		t.Errorf("an open transaction: got %s, want %s", got, want)
	}

	// Copies go when something else fills their disk.
	freeDisk.Store(filepath.Dir(decodedDirOf(vc)), uint64(1<<30))
	defer freeDisk.Delete(filepath.Dir(decodedDirOf(vc)))
	deadline := time.Now().Add(10 * time.Second)
	for {
		if bytes, _ := copyDisk(vc); bytes == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("copies stay on a full disk")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestDecodedCopiesStop checks that emptying the cache and stopping Igloo wait
// for no copy that is being made, and leave none.
func TestDecodedCopiesStop(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	var stop time.Time
	copying := func(t *testing.T) *viewReplica {
		r := decodedReplica(t, vc, 4<<30)
		admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
		mustExec(t, admin, "CREATE OR REPLACE TABLE lake.public.large AS SELECT md5(i::VARCHAR) AS a, md5((i + 1)::VARCHAR) AS b FROM range(3000000) r(i)")
		for range 2 {
			mustExec(t, admin, "SELECT max(a), max(b) FROM lake.public.large")
		}
		deadline := time.Now().Add(20 * time.Second)
		for {
			if bytes, making := copyDisk(vc); making && bytes > 1<<20 {
				stop = time.Now()
				return r
			}
			if time.Now().After(deadline) {
				t.Fatalf("no copy is being made: %+v", decodedStats(t, r.eng))
			}
			time.Sleep(time.Millisecond)
		}
	}
	stopped := func(t *testing.T, what string) {
		t.Helper()
		if took := time.Since(stop); took > 3*time.Second {
			t.Errorf("%s took %s", what, took)
		}
		if bytes, _ := copyDisk(vc); bytes != 0 {
			t.Errorf("after %s, %d bytes of copies are left", what, bytes)
		}
	}
	t.Run("emptying", func(t *testing.T) {
		r := copying(t)
		if err := r.eng.EmptyCache(context.Background()); err != nil {
			t.Fatal(err)
		}
		stopped(t, "emptying the cache")
		if s := decodedStats(t, r.eng); s.Files != 0 || s.Bytes != 0 {
			t.Errorf("after emptying: %+v", s)
		}
	})
	t.Run("closing", func(t *testing.T) { copying(t) })
	stopped(t, "closing")
}

// TestDecodedCopiesStopTheirReads checks that emptying the cache while a file is
// copied leaves nothing of the copy's read of the file to run: once the file is
// read, while its last rows are written, a task that ends the read waits for a
// thread. Left to run, it broke whatever statement took it over.
func TestDecodedCopiesStopTheirReads(t *testing.T) {
	// Only the test makes copies.
	every := engine.DecodedLookEvery
	t.Cleanup(func() { engine.DecodedLookEvery = every })
	engine.DecodedLookEvery = time.Hour
	ctx := context.Background()
	vc := newViewCatalog(t)
	r := decodedReplica(t, vc, 1<<30)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, admin, "SET GLOBAL threads = 4")
	// DuckDB writes a copy's rows once it has five row groups, 614,400 of them.
	// By then it has read the few that this file has after those.
	mustExec(t, admin, "CREATE TABLE lake.public.texts AS SELECT md5(i::VARCHAR) AS text FROM range(620000) r(i)")

	// A statement that keeps all of DuckDB's threads.
	busy, err := r.eng.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close() //nolint:errcheck
	if _, err := busy.ExecContext(ctx, "CREATE TEMP TABLE many AS SELECT i FROM range(1000000) r(i)", nil); err != nil {
		t.Fatal(err)
	}
	working, rest := context.WithCancel(ctx)
	ended := make(chan error, 1)
	go func() {
		_, err := busy.ExecContext(working, "SELECT max(hash(x.i, y.i)) FROM many x, many y", nil)
		ended <- err
	}()
	defer func() {
		rest()
		if err := <-ended; !errors.Is(err, context.Canceled) {
			t.Errorf("the statement that keeps DuckDB busy: %v", err)
		}
	}()

	// The cache is emptied later in each copy than in the one before, until it is
	// too late: not every copy takes as long.
	tries := 0
	for made := uint64(0); made < 5; tries++ {
		for range 2 {
			mustExec(t, admin, "SELECT sum(length(text)) FROM lake.public.texts")
		}
		emptied := make(chan error, 1)
		go func() {
			for start := time.Now(); ; {
				if bytes, making := copyDisk(vc); making || bytes > 0 {
					break
				}
				if time.Since(start) > 10*time.Second {
					emptied <- errors.New("no copy was begun")
					return
				}
			}
			time.Sleep(time.Duration(tries) * 2 * time.Millisecond)
			emptied <- r.eng.EmptyCache(ctx)
		}()
		made += engineValue(t, r.eng, "SELECT count(result)::UBIGINT FROM system.main.igloo_decoded_cache_copy(1 << 30)")
		if err := <-emptied; err != nil {
			t.Fatal(err)
		}
	}
	if tries == 5 {
		t.Error("no copy was stopped")
	}
}

// TestDecodedCopiesErased checks that emptying the cache says so when copies are
// left on disk, as erasure requests need, and that they are gone once it does not.
func TestDecodedCopiesErased(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root may delete anything")
	}
	vc := newViewCatalog(t)
	ctx := context.Background()
	t.Run("copies on", func(t *testing.T) {
		r := decodedReplica(t, vc, 1<<30)
		admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
		mustExec(t, admin, "CREATE TABLE lake.public.people AS SELECT i AS id, md5(i::VARCHAR) AS name FROM range(100000) r(i)")
		copyFiles(t, r, admin, "SELECT count(id), max(name) FROM lake.public.people")
		if err := os.Chmod(decodedDirOf(vc), 0o500); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := r.eng.EmptyCache(ctx); err == nil {
				t.Error("emptying the cache left copies and did not say so")
			}
		}
		if err := os.Chmod(decodedDirOf(vc), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := r.eng.EmptyCache(ctx); err != nil {
			t.Error(err)
		}
		if bytes, _ := copyDisk(vc); bytes != 0 {
			t.Errorf("%d bytes of copies are left", bytes)
		}
	})
	t.Run("copies off", func(t *testing.T) {
		// A folder with a file in it cannot be deleted as a copy is.
		stuck := filepath.Join(decodedDirOf(vc), "1.duckdb")
		inside := filepath.Join(stuck, "rows")
		if err := errors.Join(os.MkdirAll(stuck, 0o750), os.WriteFile(inside, []byte("rows"), 0o600)); err != nil {
			t.Fatal(err)
		}
		r := decodedReplica(t, vc, 1<<30)
		if err := r.eng.EmptyCache(ctx); err == nil {
			t.Error("emptying the cache left an earlier process's copies and did not say so")
		}
		if err := os.Remove(inside); err != nil {
			t.Fatal(err)
		}
		if err := r.eng.EmptyCache(ctx); err != nil {
			t.Error(err)
		}
		if _, err := os.Stat(stuck); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("an earlier process's copies are left: %v", err)
		}
	})
}

// TestDecodedCopiesLeaveSmallFiles checks that files whose copies would take many
// times their size are left as Parquet. It is not parallel: it sets what others read.
func TestDecodedCopiesLeaveSmallFiles(t *testing.T) {
	defer func(n int) { engine.DecodedMinFile = n }(engine.DecodedMinFile)
	engine.DecodedMinFile = 1 << 20
	r := decodedReplica(t, newViewCatalog(t), 1<<30)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, admin, "CREATE TABLE lake.public.small AS SELECT i, hash(i)::HUGEINT AS h FROM range(1000) r(i)")
	mustExec(t, admin, "CREATE TABLE lake.public.large AS SELECT i, hash(i)::HUGEINT AS h FROM range(500000) r(i)")
	for range 4 {
		mustExec(t, admin, "SELECT sum(i), max(h) FROM lake.public.small")
	}
	copyFiles(t, r, admin, "SELECT sum(i), max(h) FROM lake.public.large")
	files := strings.TrimSpace(strings.ReplaceAll(allRows(t, admin, "SELECT count(*) FROM iceberg_metadata('lake.public.large')"), "|", ""))
	if s := decodedStats(t, r.eng); fmt.Sprint(s.Files) != files || s.Waiting != 0 {
		t.Errorf("want the %s files of the large table copied: %+v", files, s)
	}
}

// TestDecodedCopiesDamaged overwrites a copy before anything has read it, as a
// failing disk may: at most the first statement to read it fails, none gives a
// wrong answer, and the next ones read Parquet until the file has a new copy.
func TestDecodedCopiesDamaged(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	r := decodedReplica(t, vc, 1<<30)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, admin, "CREATE TABLE lake.public.damaged AS SELECT i, hash(i)::HUGEINT AS h FROM range(300000) r(i)")
	const query = "SELECT count(*), sum(i), max(h) FROM lake.public.damaged"
	want := allRows(t, admin, query)
	mustExec(t, admin, query)
	deadline := time.Now().Add(time.Minute)
	for decodedStats(t, r.eng).Files == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no copy was made")
		}
		time.Sleep(20 * time.Millisecond)
	}
	files, err := filepath.Glob(filepath.Join(decodedDirOf(vc), "*.duckdb"))
	if err != nil || len(files) == 0 {
		t.Fatalf("the copies' files: %v, %v", files, err)
	}
	for _, name := range files {
		f, err := os.OpenFile(name, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		size, err := f.Seek(0, io.SeekEnd)
		if err != nil {
			t.Fatal(err)
		}
		// All but the three headers.
		if _, err := f.WriteAt(bytes.Repeat([]byte{0xa5}, int(size)-3*4096), 3*4096); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	failed := 0
	for range 5 {
		rows, err := admin.Query(context.Background(), query)
		if err != nil {
			t.Fatal(err)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Logf("with the copy damaged: %v", err)
			failed++
			continue
		}
		if got := allRows(t, admin, query); got != want {
			t.Fatalf("with the copy damaged: got %s, want %s", got, want)
		}
	}
	if failed != 1 {
		t.Errorf("%d statements failed, want the one that found the damage", failed)
	}
	copyFiles(t, r, admin, query)
	if got := allRows(t, admin, query); got != want {
		t.Errorf("with a new copy: got %s, want %s", got, want)
	}
}

// TestDecodedCopiesFit checks that a copy that comes out larger than the room
// there is, which its Parquet file did not tell, is not kept.
func TestDecodedCopiesFit(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	const limit = 400 << 10
	r := decodedReplica(t, vc, limit)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	// A few kilobytes of Parquet, and at least a block of 256 KiB for each column of a copy.
	mustExec(t, admin, "CREATE TABLE lake.public.fit AS SELECT i, i::VARCHAR AS s, hash(i)::HUGEINT AS h FROM range(200) r(i)")
	const query = "SELECT count(*), sum(i), max(s), max(h) FROM lake.public.fit"
	want := allRows(t, admin, query)
	deadline := time.Now().Add(time.Minute)
	for wantedOf(t, r.eng, 1<<40) == 0 {
		if s := decodedStats(t, r.eng); s.Bytes > limit {
			t.Fatalf("copies take more than their %d bytes: %+v", limit, s)
		}
		if time.Now().After(deadline) {
			t.Fatalf("no copy was found too large: %+v", decodedStats(t, r.eng))
		}
		if got := allRows(t, admin, query); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if s := decodedStats(t, r.eng); s.Files != 0 || s.Bytes != 0 || s.Wanted != 0 {
		t.Errorf("a copy too large was kept, or the read cache is to make room for it: %+v", s)
	}
	if left, err := filepath.Glob(filepath.Join(decodedDirOf(vc), "*")); err != nil || len(left) != 0 {
		t.Errorf("files left of it: %v, %v", left, err)
	}
	if got := allRows(t, admin, query); got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

// wantedOf is what files that found no room want, if they fit in room.
func wantedOf(t *testing.T, eng *engine.Engine, room uint64) uint64 {
	t.Helper()
	return engineValue(t, eng, fmt.Sprintf("SELECT system.main.igloo_decoded_cache_stats(%d).wanted", room))
}

// engineValue is the number that query answers.
func engineValue(t *testing.T, eng *engine.Engine, query string) uint64 {
	t.Helper()
	conn, err := eng.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close() //nolint:errcheck
	rows, err := conn.QueryContext(context.Background(), query, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close() //nolint:errcheck
	v := make([]driver.Value, 1)
	if err := rows.Next(v); err != nil {
		t.Fatal(err)
	}
	return v[0].(uint64)
}

// TestDecodedCopiesKeepToTheirRoomAsWritten checks that a copy many times larger
// than its Parquet file is given up before it fills the disk.
func TestDecodedCopiesKeepToTheirRoomAsWritten(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	const limit = 32 << 20
	r := decodedReplica(t, vc, limit)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	// 160 MB of text that Parquet's compression makes a few of, and DuckDB's does not.
	mustExec(t, admin, "CREATE TABLE lake.public.long AS SELECT i, repeat(md5(i::VARCHAR), 256) AS s FROM range(20000) r(i)")
	const query = "SELECT count(*), sum(len(s)) FROM lake.public.long"
	want := allRows(t, admin, query)
	stop, most := make(chan struct{}), make(chan int64)
	go func() {
		var seen int64
		for {
			select {
			case <-stop:
				most <- seen
				return
			case <-time.After(time.Millisecond):
			}
			var bytes int64
			files, _ := filepath.Glob(filepath.Join(decodedDirOf(vc), "*"))
			for _, name := range files {
				if info, err := os.Stat(name); err == nil {
					bytes += info.Size()
				}
			}
			seen = max(seen, bytes)
		}
	}()
	deadline := time.Now().Add(time.Minute)
	for wantedOf(t, r.eng, 1<<40) == 0 && time.Now().Before(deadline) {
		if got := allRows(t, admin, query); got != want {
			t.Errorf("got %s, want %s", got, want)
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	close(stop)
	seen := <-most
	if s := decodedStats(t, r.eng); s.Files != 0 || wantedOf(t, r.eng, 1<<40) == 0 {
		t.Errorf("the file was not found too large: %+v", s)
	}
	if seen > limit {
		t.Errorf("a copy took %d bytes as it was written, of %d", seen, limit)
	}
	t.Logf("at most %d bytes", seen)
}
