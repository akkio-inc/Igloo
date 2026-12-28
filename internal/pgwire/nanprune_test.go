package pgwire

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/jackc/pgx/v5"

	"github.com/akkio-inc/igloo/internal/audit"
	"github.com/akkio-inc/igloo/internal/catalog"
	"github.com/akkio-inc/igloo/internal/maintenance"
)

// nanFilters are filters of a column, %[1]s, that NaN, which is above every
// other number, passes or does not.
var nanFilters = []string{
	"%[1]s > 50", "%[1]s >= 50", "%[1]s = 'nan'", "%[1]s >= 'nan'", "%[1]s > 'inf'", "isnan(%[1]s)",
	"%[1]s IN (0.0005, 'nan')", "%[1]s BETWEEN 50 AND 'nan'", "NOT (%[1]s < 50)", "NOT (%[1]s <= 50)", "NOT (%[1]s BETWEEN -1 AND 50)",
	"%[1]s > 50 OR %[1]s < 0.0001", "%[1]s IS NOT NULL AND %[1]s > 50",
	"%[1]s < 0.0003", "%[1]s <= 50", "%[1]s <> 0.0005", "%[1]s <> 'nan'", "%[1]s < 'nan'", "NOT (%[1]s > 50)", "NOT (%[1]s = 'nan')",
}

// nanEnv is a writeEnv for tables of (i, d, f), of which some d and f are NaN.
type nanEnv struct {
	*writeEnv
	history *audit.MemoryStore
}

func startNaNServer(t *testing.T) *nanEnv {
	t.Helper()
	history := audit.NewMemoryStore(10000, 10000)
	env := &nanEnv{history: history, writeEnv: startWriteServer(t, func(o *Options) {
		o.Audit = audit.New(history, audit.Options{}, slog.New(slog.DiscardHandler))
	})}
	mustExec(t, env.admin, "SET distributed_execution = off")
	return env
}

// check compares what each filter finds in name, on one machine and on
// workers, with what it finds where no scan can skip anything by it, and
// that nans of d and of f are NaN.
func (e *nanEnv) check(t *testing.T, name string, nans int) {
	t.Helper()
	const kept = "(CASE WHEN i >= 0 THEN %s END)" // no filter passes a CASE
	pairs := [][2]string{}
	for _, col := range []string{"d", "f"} {
		opaque := fmt.Sprintf(kept, col)
		for _, f := range nanFilters {
			q := "SELECT count(*), sum(i) FROM lake.public." + name + " WHERE "
			pairs = append(pairs, [2]string{q + fmt.Sprintf(f, col), q + fmt.Sprintf(f, opaque)})
		}
		// The filters DuckDB makes as it runs: of a top-N, and of a join's keys.
		top := "SELECT i, " + col + " FROM lake.public." + name + " ORDER BY %s DESC NULLS LAST, i LIMIT 9"
		join := "SELECT count(*), sum(i) FROM lake.public." + name + " AS t JOIN (VALUES (50::DOUBLE), ('nan'::DOUBLE)) AS v(x) ON v.x = %s"
		pairs = append(pairs, [2]string{fmt.Sprintf(top, col), fmt.Sprintf(top, opaque)}, [2]string{fmt.Sprintf(join, col), fmt.Sprintf(join, opaque)})
		if got := texts(t, e.admin, "SELECT count(*) FROM lake.public."+name+" WHERE isnan("+opaque+")"); !slices.Equal(got, []string{fmt.Sprint(nans)}) {
			t.Fatalf("%s holds %s NaN in %s, want %d", name, got, col, nans)
		}
	}
	for _, p := range pairs {
		want := texts(t, e.admin, p[1])
		for _, mode := range []string{"off", "on"} {
			mustExec(t, e.admin, "SET distributed_execution = "+mode)
			if got := texts(t, e.admin, p[0]); !slices.Equal(got, want) {
				t.Errorf("distributed_execution = %s: %s: %q, want %q", mode, p[0], got, want)
			}
		}
		if n := lastWorkers(t, e.history, p[0]); n == 0 {
			t.Errorf("%s: ran on one machine", p[0])
		}
		mustExec(t, e.admin, "SET distributed_execution = off")
	}
}

// nanCounts returns the NaN counts of d and f that name's data files have in
// their manifests, sorted: "-" for a column without one.
func (e *nanEnv) nanCounts(t *testing.T, name string) []string {
	t.Helper()
	tasks, err := e.load(t, name).Scan().PlanFiles(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, task := range tasks {
		counts := []string{"-", "-"}
		for i, id := range []int{2, 3} {
			if n, ok := task.File.NaNValueCounts()[id]; ok {
				counts[i] = fmt.Sprint(n)
			}
		}
		out = append(out, strings.Join(counts, " "))
	}
	slices.Sort(out)
	return out
}

func (e *nanEnv) load(t *testing.T, name string) *table.Table {
	t.Helper()
	tbl, err := e.srv.ddl.LoadTable(context.Background(), "public", name)
	if err != nil {
		t.Fatal(err)
	}
	return tbl
}

// filesRead returns how many of name's data files a filter reads.
func (e *nanEnv) filesRead(t *testing.T, name, filter string) string {
	t.Helper()
	plan := strings.Join(texts(t, e.admin, "EXPLAIN ANALYZE SELECT count(*), sum(i) FROM lake.public."+name+" WHERE "+filter), "\n")
	m := regexp.MustCompile(`Total Files Read: (\d+)`).FindStringSubmatch(plan)
	if m == nil {
		t.Fatalf("no files read in\n%s", plan)
	}
	return m[1]
}

// TestNaNSurvivesPruning checks that a filter finds NaN, which is above every
// other number, in files whose statistics leave it out, and still skips the
// files known to hold none.
func TestNaNSurvivesPruning(t *testing.T) {
	t.Parallel()
	env := startNaNServer(t)
	admin := env.admin
	// Values far below the filters', and one NaN of each column in a file.
	rows := "SELECT i, CASE WHEN i = 7 THEN 'nan'::DOUBLE ELSE i / 1e6 END AS d, CASE WHEN i = 9 THEN 'nan'::REAL ELSE i / 1e6 END AS f"

	t.Run("inserted and compacted", func(t *testing.T) {
		for _, name := range []string{"nans", "clean"} {
			mustExec(t, admin, "CREATE TABLE lake.public."+name+" (i BIGINT, d DOUBLE, f REAL)")
			for range 6 {
				q := rows + " FROM range(1000) r(i)"
				if name == "clean" {
					q = "SELECT i, i / 1e6, i / 1e6 FROM range(1000) r(i)"
				}
				mustExec(t, admin, "INSERT INTO lake.public."+name+" "+q)
			}
		}
		// A file without a NaN among those with one.
		mustExec(t, admin, "INSERT INTO lake.public.nans SELECT i, i / 1e6, i / 1e6 FROM range(1000) r(i)")
		env.check(t, "nans", 6)
		if got, want := env.nanCounts(t, "nans"), append(slices.Repeat([]string{"- -"}, 6), "0 0"); !slices.Equal(got, want) {
			t.Errorf("inserted: NaN counts %q, want %q", got, want)
		}
		if got := env.filesRead(t, "nans", "d > 50"); got != "6" {
			t.Errorf("inserted: d > 50 reads %s files, want the 6 with NaN", got)
		}
		if got := env.filesRead(t, "clean", "d > 50"); got != "0" {
			t.Errorf("inserted: d > 50 reads %s files without NaN", got)
		}
		maintenance.New(env.catalog, env.dir, maintenance.Options{Retention: time.Hour}, slog.New(slog.DiscardHandler)).RunOnce(context.Background())
		env.check(t, "nans", 6)
		if got := env.nanCounts(t, "nans"); !slices.Equal(got, []string{"6 6"}) {
			t.Errorf("compacted: NaN counts %q", got)
		}
		if got := env.nanCounts(t, "clean"); !slices.Equal(got, []string{"0 0"}) {
			t.Errorf("compacted: NaN counts %q of a table without", got)
		}
		if got := env.filesRead(t, "clean", "f >= 50"); got != "0" {
			t.Errorf("compacted: f >= 50 reads %s files without NaN", got)
		}
	})

	// Files of several row groups, of which the first alone has a NaN, as
	// workers write them too, and changes in place.
	t.Run("row groups", func(t *testing.T) {
		conn, err := env.srv.engine.Connect(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close() //nolint:errcheck
		mustExec(t, admin, "CREATE TABLE lake.public.wide (i BIGINT, d DOUBLE, f REAL)")
		if _, err := conn.ExecContext(context.Background(), "CALL set_iceberg_table_properties(lake.public.wide, {'write.parquet.row-group-size': '2048'})", nil); err != nil {
			t.Fatal(err)
		}
		mustExec(t, admin, "INSERT INTO lake.public.wide "+rows+" FROM range(10000) r(i)")
		if n := texts(t, admin, "SELECT count(DISTINCT row_group_id) > 2 FROM parquet_metadata('"+dataFile(t, env, "wide")+"')"); !slices.Equal(n, []string{"true"}) && !slices.Equal(n, []string{"t"}) {
			t.Fatalf("the file has more than 2 row groups: %s", n)
		}
		env.check(t, "wide", 1)
		env.addAsBefore(t, "wide", "misbounded")
		env.check(t, "misbounded", 1)
		// Workers write a table of several files' rows.
		mustExec(t, admin, "CREATE TABLE lake.public.parts AS SELECT * FROM lake.public.wide")
		mustExec(t, admin, "INSERT INTO lake.public.parts SELECT i, i / 1e6, i / 1e6 FROM range(10000, 20000) r(i)")
		if got := env.nanCounts(t, "parts"); !slices.Equal(got, []string{"- -", "0 0"}) {
			t.Errorf("NaN counts %q, want none in the second file", got)
		}
		env.force(t)
		mustExec(t, admin, "CREATE TABLE lake.public.written AS SELECT i, d, f FROM lake.public.parts")
		mustExec(t, admin, "SET distributed_execution = off")
		env.checkWrote(t, "written")
		env.check(t, "written", 1)
		if got := env.nanCounts(t, "written"); !slices.Contains(got, "0 0") {
			t.Errorf("workers wrote NaN counts %q, want none in one file", got)
		}
		mustExec(t, admin, "UPDATE lake.public.wide SET d = 'nan', f = 'nan' WHERE i = 5000")
		mustExec(t, admin, "DELETE FROM lake.public.wide WHERE i = 7 OR i = 9")
		env.check(t, "wide", 1)
		mustExec(t, admin, "CREATE TABLE lake.public.copied AS SELECT * FROM lake.public.wide WHERE i < 5000")
		if got := env.nanCounts(t, "copied"); !slices.Equal(got, []string{"0 0"}) {
			t.Errorf("CREATE TABLE AS: NaN counts %q, want none", got)
		}
	})

	t.Run("in a struct", func(t *testing.T) {
		mustExec(t, admin, "CREATE TABLE lake.public.nested (i BIGINT, s STRUCT(x DOUBLE))")
		for range 6 {
			mustExec(t, admin, "INSERT INTO lake.public.nested SELECT i, {'x': d} FROM ("+rows+" FROM range(1000) r(i))")
		}
		for _, when := range []string{"inserted", "compacted"} {
			if when == "compacted" {
				maintenance.New(env.catalog, env.dir, maintenance.Options{Retention: time.Hour}, slog.New(slog.DiscardHandler)).RunOnce(context.Background())
				if got := env.nanCounts(t, "nested"); !slices.Equal(got, []string{"- 6"}) {
					t.Errorf("compacted: NaN counts %q", got)
				}
			}
			for _, mode := range []string{"off", "on"} {
				mustExec(t, admin, "SET distributed_execution = "+mode)
				for _, f := range []string{"s.x > 50", "s.x = 'nan'", "NOT (s.x <= 50)"} {
					if got := texts(t, admin, "SELECT count(*) FROM lake.public.nested WHERE "+f); !slices.Equal(got, []string{"6"}) {
						t.Errorf("%s, distributed_execution = %s: %s finds %s rows, want 6", when, mode, f, got)
					}
				}
			}
			mustExec(t, admin, "SET distributed_execution = off")
		}
	})

	t.Run("partitioned", func(t *testing.T) {
		for name, by := range map[string]string{"by_value": "d", "by_float": "f", "by_group": "truncate(10, i)"} {
			mustExec(t, admin, "CREATE TABLE lake.public."+name+" (i BIGINT, d DOUBLE, f REAL)")
			mustExec(t, admin, "ALTER TABLE lake.public."+name+" SET PARTITIONED BY ("+by+")")
			for n := range 3 {
				// A manifest without a NaN, one with, and one with nothing else.
				where := []string{"i % 10 NOT IN (7, 8)", "true", "i % 10 = 7"}[n]
				mustExec(t, admin, "INSERT INTO lake.public."+name+" SELECT i, v, v FROM (SELECT i, CASE i % 10 WHEN 7 THEN 'nan' WHEN 8 THEN NULL ELSE i % 10 / 1e3 END::DOUBLE AS v FROM range(40) r(i)) WHERE "+where)
			}
			env.check(t, name, 8)
		}
		if got := env.filesRead(t, "by_value", "d > 50"); got != "2" {
			t.Errorf("d > 50 reads %s files, want the 2 of the NaN partition", got)
		}
	})

	// What was written before the counts were: arrow-go leaves NaN out of a row
	// group's min and max, and nothing says so.
	t.Run("uncounted", func(t *testing.T) {
		mustExec(t, admin, "CREATE TABLE lake.public.uncounted (i BIGINT, d DOUBLE, f REAL)")
		id := func(n int) arrow.Metadata {
			return arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{fmt.Sprint(n)})
		}
		sc := arrow.NewSchema([]arrow.Field{
			{Name: "i", Type: arrow.PrimitiveTypes.Int64, Metadata: id(1)},
			{Name: "d", Type: arrow.PrimitiveTypes.Float64, Metadata: id(2)},
			{Name: "f", Type: arrow.PrimitiveTypes.Float32, Metadata: id(3)},
		}, nil)
		b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
		defer b.Release()
		for i := range 1000 {
			d, f := float64(i)/1e6, float32(i)/1e6
			if i == 7 {
				d, f = math.NaN(), float32(math.NaN())
			}
			b.Field(0).(*array.Int64Builder).Append(int64(i))
			b.Field(1).(*array.Float64Builder).Append(d)
			b.Field(2).(*array.Float32Builder).Append(f)
		}
		rec := b.NewRecordBatch()
		defer rec.Release()
		path := filepath.Join(env.location(t, "uncounted"), "data", "old.parquet")
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		out, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		w, err := pqarrow.NewFileWriter(sc, out, parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(300)), pqarrow.DefaultWriterProps())
		if err != nil {
			t.Fatal(err)
		}
		if err := w.WriteBuffered(rec); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		tx := env.load(t, "uncounted").NewTransaction()
		if err := tx.AddFiles(context.Background(), []string{path}, nil, false); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Commit(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := env.nanCounts(t, "uncounted"); !slices.Equal(got, []string{"- -"}) {
			t.Fatalf("NaN counts %q", got)
		}
		env.check(t, "uncounted", 1)
		mustExec(t, admin, "INSERT INTO lake.public.uncounted "+rows+" FROM range(1000) r(i)")
		env.check(t, "uncounted", 2)
	})
}

// TestNaNInCopies checks the same of a replica that reads local copies of a
// compacted file: from the copy, which holds the columns read before, and from
// Parquet, which it hands over to for others.
func TestNaNInCopies(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	r := decodedReplica(t, vc, 1<<30)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, admin, "CREATE TABLE lake.public.copied (d DOUBLE, a BIGINT, b BIGINT, c BIGINT)")
	for range 6 {
		mustExec(t, admin, "INSERT INTO lake.public.copied SELECT CASE WHEN i = 7 THEN 'nan'::DOUBLE ELSE i / 1e6 END, i, i, i FROM range(1000) r(i)")
	}
	cat, err := catalog.Open(context.Background(), vc.cfg)
	if err != nil {
		t.Fatal(err)
	}
	maintenance.New(cat, vc.cfg.Storage.Location, maintenance.Options{Retention: time.Hour}, slog.New(slog.DiscardHandler)).RunOnce(context.Background())
	if files, _ := liveFiles(t, admin, "copied"); len(files) != 1 {
		t.Fatalf("compacted into %q", files)
	}
	copyFiles(t, r, admin, "SELECT sum(d) FROM lake.public.copied")
	// A column is copied once it has been read twice, so each filter reads one of its own.
	for other, f := range map[string]string{"a": "d > 50", "b": "d = 'nan'", "c": "NOT (d <= 50)"} {
		if got := texts(t, admin, "SELECT count(d) FROM lake.public.copied WHERE "+f); !slices.Equal(got, []string{"6"}) {
			t.Errorf("%s finds %s rows in the copy, want 6", f, got)
		}
		before := decodedStats(t, r.eng).HandedOver
		if got := texts(t, admin, "SELECT count(*) FILTER ("+other+" = 7) FROM lake.public.copied WHERE "+f); !slices.Equal(got, []string{"6"}) {
			t.Errorf("%s finds %s rows with a column that is not copied, want 6", f, got)
		}
		if decodedStats(t, r.eng).HandedOver == before {
			t.Errorf("%s: not handed over to Parquet", f)
		}
	}
}

// addAsBefore creates table to, with a copy of the only data file of from and
// the manifest entry that earlier releases gave a file that a worker wrote:
// no NaN counts, and the bounds of the row groups without NaN alone, those
// after the first.
func (e *nanEnv) addAsBefore(t *testing.T, from, to string) {
	t.Helper()
	ctx := context.Background()
	src := dataFile(t, e, from)
	bounds := texts(t, e.admin, "SELECT min(d), min(f), max(d), max(f) FROM lake.public."+from+
		" WHERE NOT isnan(d) AND i >= (SELECT min(row_group_num_rows) FROM parquet_metadata('"+src+"') WHERE row_group_id = 0)")
	val := func(i, bits int) []byte {
		v, err := strconv.ParseFloat(strings.Split(bounds[0], "|")[i], bits)
		if err != nil {
			t.Fatal(err)
		}
		if bits == 32 {
			return binary.LittleEndian.AppendUint32(nil, math.Float32bits(float32(v)))
		}
		return binary.LittleEndian.AppendUint64(nil, math.Float64bits(v))
	}
	mustExec(t, e.admin, "CREATE TABLE lake.public."+to+" (i BIGINT, d DOUBLE, f REAL)")
	content, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(e.location(t, to), "data", "old.parquet")
	if err := errors.Join(os.MkdirAll(filepath.Dir(path), 0o755), os.WriteFile(path, content, 0o644)); err != nil {
		t.Fatal(err)
	}
	b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, path, iceberg.ParquetFile, nil, nil, nil, 10000, int64(len(content)))
	if err != nil {
		t.Fatal(err)
	}
	b.LowerBoundValues(map[int][]byte{2: val(0, 64), 3: val(1, 32)}).UpperBoundValues(map[int][]byte{2: val(2, 64), 3: val(3, 32)})
	tx := e.load(t, to).NewTransaction()
	if err := tx.AddDataFiles(ctx, []iceberg.DataFile{b.Build()}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// dataFile returns the path of name's only data file.
func dataFile(t *testing.T, env *nanEnv, name string) string {
	t.Helper()
	files, _ := liveFiles(t, env.admin, name)
	if len(files) != 1 {
		t.Fatalf("%s has files %q", name, files)
	}
	return files[0]
}
