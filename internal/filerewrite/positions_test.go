package filerewrite

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"

	"github.com/akkio-inc/igloo/internal/clone/clonetest"
)

type posEntry struct {
	path string
	pos  int64
}

func writePosDeletes(t *testing.T, dir, name string, rowGroupRows int64, entries []posEntry) string {
	t.Helper()
	p := filepath.Join(dir, name)
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "file_path", Type: arrow.BinaryTypes.String},
		{Name: "pos", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer b.Release()
	for _, e := range entries {
		b.Field(0).(*array.StringBuilder).Append(e.path)
		b.Field(1).(*array.Int64Builder).Append(e.pos)
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	w, err := pqarrow.NewFileWriter(sc, f,
		parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(rowGroupRows), parquet.WithStats(true)),
		pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(rec); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return p
}

func posDeleteFile(t *testing.T, path, ref string, count int64) iceberg.DataFile {
	t.Helper()
	b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile,
		nil, nil, nil, count, 100)
	if err != nil {
		t.Fatal(err)
	}
	if ref != "" {
		b.ReferencedDataFile(ref)
	}
	return b.Build()
}

func dataFileMeta(t *testing.T, path string, rows int64) iceberg.DataFile {
	t.Helper()
	b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, path, iceberg.ParquetFile,
		nil, nil, nil, rows, 100)
	if err != nil {
		t.Fatal(err)
	}
	return b.Build()
}

// TestFilePositionsNonCanonicalPaths ensures position deletes whose paths use
// alternative URI schemes, file:// forms, percent-encoding, or doubled slashes
// still match the target data file and are never skipped by ReferencedDataFile
// checks, row-group min/max pruning, or string equality.
func TestFilePositionsNonCanonicalPaths(t *testing.T) {
	ctx := context.Background()
	mem := memory.DefaultAllocator

	cases := []struct {
		name       string
		dataPath   string
		deleteRows []posEntry
		ref        string
		want       []int64
	}{
		{
			name:       "different storage backends",
			dataPath:   "s3://bucket/key",
			deleteRows: []posEntry{{"gs://bucket/key", 1}},
		},
		{
			name:     "s3a delete for s3 data file",
			dataPath: "s3://bucket/wh/t/data/0001.parquet",
			deleteRows: []posEntry{
				{"s3a://bucket/wh/t/data/0000.parquet", 0},
				{"s3a://bucket/wh/t/data/0001.parquet", 2},
				{"s3a://bucket/wh/t/data/0001.parquet", 5},
				{"s3a://bucket/wh/t/data/9999.parquet", 1},
			},
			want: []int64{2, 5},
		},
		{
			name:     "s3 delete for s3a data file with ReferencedDataFile",
			dataPath: "s3a://bucket/wh/t/data/0001.parquet",
			ref:      "s3://bucket/wh/t/data/0001.parquet",
			deleteRows: []posEntry{
				{"s3://bucket/wh/t/data/0001.parquet", 1},
				{"s3://bucket/wh/t/data/0001.parquet", 3},
			},
			want: []int64{1, 3},
		},
		{
			name:     "file:// and file://localhost deletes for bare local path",
			dataPath: "/tmp/wh/t/data/part.parquet",
			deleteRows: []posEntry{
				{"file:///tmp/wh/t/data/part.parquet", 0},
				{"file://localhost/tmp/wh/t/data/part.parquet", 4},
				{"file:///tmp/wh/t/data/other.parquet", 2},
			},
			want: []int64{0, 4},
		},
		{
			name:     "bare local delete for file:// data path",
			dataPath: "file:///tmp/wh/t/data/part.parquet",
			deleteRows: []posEntry{
				{"/tmp/wh/t/data/part.parquet", 3},
				{"/tmp/wh/t/data/part.parquet", 7},
			},
			want: []int64{3, 7},
		},
		{
			name:     "percent-encoded hive partition and space vs unencoded",
			dataPath: "s3://bucket/wh/t/data/dt=2025-01-01/a b.parquet",
			deleteRows: []posEntry{
				{"s3://bucket/wh/t/data/dt%3D2025-01-01/a%20b.parquet", 1},
				{"s3://bucket/wh/t/data/dt%3D2025-01-01/a%20b.parquet", 6},
			},
			want: []int64{1, 6},
		},
		{
			name:     "unencoded delete for percent-encoded data path",
			dataPath: "s3://bucket/wh/t/data/dt%3D2025-01-01/a%20b.parquet",
			deleteRows: []posEntry{
				{"s3://bucket/wh/t/data/dt=2025-01-01/a b.parquet", 2},
			},
			want: []int64{2},
		},
		{
			name:     "doubled slashes in delete path",
			dataPath: "s3://bucket/wh/t/data/part.parquet",
			deleteRows: []posEntry{
				{"s3://bucket//wh/t/data/part.parquet", 8},
			},
			want: []int64{8},
		},
		{
			name:     "doubled slashes in data path",
			dataPath: "s3://bucket//wh/t/data/part.parquet",
			deleteRows: []posEntry{
				{"s3://bucket/wh/t/data/part.parquet", 9},
			},
			want: []int64{9},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			delPath := writePosDeletes(t, dir, "deletes.parquet", 1, tc.deleteRows)
			df := posDeleteFile(t, delPath, tc.ref, int64(len(tc.deleteRows)))
			task := table.FileScanTask{File: dataFileMeta(t, tc.dataPath, 10), DeleteFiles: []iceberg.DataFile{df}}
			bits := make([]byte, bitmapBytes(task))
			err := filePositions(ctx, iceio.LocalFS{}, task, table.NewPositionDeleteResolver([]table.FileScanTask{task}), mem, bits)
			var got []int64
			for i := range 10 {
				if bitutil.BitIsSet(bits, i) {
					got = append(got, int64(i))
				}
			}
			if err != nil {
				t.Fatalf("filePositions: %v", err)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("got positions %v, want %v", got, tc.want)
			}
		})
	}
}

// TestApplyPositionsDoesNotResurrectNonCanonicalDeletes exercises applyPositions
// end-to-end when the position delete file spells the target file with s3a://
// while the data file task uses s3://, confirming deleted rows are dropped.
func TestApplyPositionsDoesNotResurrectNonCanonicalDeletes(t *testing.T) {
	ctx := compute.WithAllocator(context.Background(), memory.DefaultAllocator)
	dir := t.TempDir()
	const dataPath = "s3://bucket/wh/t/data/part0.parquet"
	delPath := writePosDeletes(t, dir, "pos-deletes.parquet", 2, []posEntry{
		{"s3a://bucket/wh/t/data/part0.parquet", 1},
		{"s3a://bucket/wh/t/data/part0.parquet", 3},
	})
	ref := "s3a://bucket/wh/t/data/part0.parquet"
	task := table.FileScanTask{
		File:        dataFileMeta(t, dataPath, 5),
		DeleteFiles: []iceberg.DataFile{posDeleteFile(t, delPath, ref, 2)},
	}
	sc := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	for i := range int64(5) {
		b.Field(0).(*array.Int64Builder).Append(i * 10)
	}
	rec := b.NewRecordBatch()
	b.Release()

	recs := func(yield func(arrow.RecordBatch, error) bool) {
		yield(rec, nil)
	}
	var kept []int64
	for out, err := range applyPositions(ctx, iceio.LocalFS{}, []table.FileScanTask{task}, recs) {
		if err != nil {
			t.Fatalf("applyPositions: %v", err)
		}
		col := out.Column(0).(*array.Int64)
		for i := range col.Len() {
			kept = append(kept, col.Value(i))
		}
		out.Release()
	}
	want := []int64{0, 20, 40}
	if !slices.Equal(kept, want) {
		t.Fatalf("kept rows %v, want %v (deleted rows resurrected)", kept, want)
	}
}

// TestMayHoldPrunesMatchingCanonicalForms checks that row-group min/max pruning
// still skips out-of-range row groups when URI scheme/prefix forms match and
// paths have plain canonical characters, while refusing to prune mismatched forms.
func TestMayHoldPrunesMatchingCanonicalForms(t *testing.T) {
	dir := t.TempDir()
	delPath := writePosDeletes(t, dir, "groups.parquet", 2, []posEntry{
		{"s3://bucket/data/a.parquet", 0},
		{"s3://bucket/data/b.parquet", 1},
		{"s3://bucket/data/y.parquet", 2},
		{"s3://bucket/data/z.parquet", 3},
	})
	rdr, err := file.OpenParquetFile(delPath, false)
	if err != nil {
		t.Fatal(err)
	}
	defer rdr.Close() //nolint:errcheck
	col := rdr.MetaData().Schema.ColumnIndexByName("file_path")

	// Matching s3:// plain path in the gap between row group 0 [a,b] and row group 1 [y,z]: both pruned.
	if mayHold(rdr.MetaData().RowGroup(0), col, "s3://bucket/data/m.parquet") {
		t.Error("row group 0 [a,b] should be pruned for matching-scheme path m")
	}
	if mayHold(rdr.MetaData().RowGroup(1), col, "s3://bucket/data/m.parquet") {
		t.Error("row group 1 [y,z] should be pruned for matching-scheme path m")
	}
	// Matching s3:// plain path inside row group 0: kept.
	if !mayHold(rdr.MetaData().RowGroup(0), col, "s3://bucket/data/a.parquet") {
		t.Error("row group 0 [a,b] should hold s3://bucket/data/a.parquet")
	}
	// Mismatched scheme s3a://: must NOT prune either row group.
	if !mayHold(rdr.MetaData().RowGroup(0), col, "s3a://bucket/data/a.parquet") {
		t.Error("row group 0 must not be pruned across mismatched schemes s3:// vs s3a://")
	}
	if !mayHold(rdr.MetaData().RowGroup(1), col, "s3a://bucket/data/a.parquet") {
		t.Error("row group 1 must not be pruned across mismatched schemes s3:// vs s3a://")
	}
}

func TestOverlappingPositionDeletes(t *testing.T) {
	const rows = 8192
	var entries []posEntry
	for i := range int64(rows) {
		entries = append(entries, posEntry{"s3a://bucket/a", i})
	}
	path := writePosDeletes(t, t.TempDir(), "many.parquet", 1024, entries)
	df := posDeleteFile(t, path, "", rows)
	task := table.FileScanTask{File: dataFileMeta(t, "s3://bucket/a", rows)}
	for range 32 {
		task.DeleteFiles = append(task.DeleteFiles, df)
	}
	tasks := []table.FileScanTask{task}
	if n := fileDeleteBytes(tasks); n != rows/8 {
		t.Fatalf("bitmap needs %d bytes", n)
	}
	meter := NewMeter(memory.DefaultAllocator, 0, nil)
	ctx := compute.WithAllocator(t.Context(), meter)
	sc := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	recs := func(yield func(arrow.RecordBatch, error) bool) {
		b := array.NewRecordBuilder(meter, sc)
		defer b.Release()
		b.Field(0).AppendNulls(rows)
		yield(b.NewRecordBatch(), nil)
	}
	for rec, err := range applyPositions(ctx, iceio.LocalFS{}, tasks, recs) {
		if rec != nil {
			rec.Release()
		}
		t.Fatalf("all rows should be deleted: %v", err)
	}
	if meter.Peak() > 1<<20 || meter.Live() != 0 {
		t.Fatalf("peak %d, live %d", meter.Peak(), meter.Live())
	}
}

// aliasFS backs S3 data paths with real local Parquet data.
type aliasFS struct {
	iceio.LocalFS
	objects map[string]string
}

func (fs aliasFS) Open(path string) (iceio.File, error) {
	if local, ok := fs.objects[path]; ok {
		path = local
	}
	return fs.LocalFS.Open(path)
}

func TestRewriteAliasesBothBudgets(t *testing.T) {
	for _, bounds := range []bool{false, true} {
		t.Run(fmt.Sprintf("bounds=%v", bounds), func(t *testing.T) {
			ctx := t.Context()
			cat := clonetest.New(t.TempDir())
			create := func(name string) *table.Table {
				tbl, err := cat.Create(table.Identifier{"test", name}, clonetest.Schema, nil)
				if err != nil {
					t.Fatal(err)
				}
				return tbl
			}
			data := clonetest.Append(t, create("physical"), 0, 1, 2, 3, 4)
			files, err := data.Scan().PlanFiles(ctx)
			if err != nil {
				t.Fatal(err)
			}
			const target = "s3://bucket/data/file.parquet"
			const alias = "s3a://bucket/data/file.parquet"
			fs := aliasFS{objects: map[string]string{target: files[0].File.FilePath()}}
			tbl := create("logical")
			tx := tbl.NewTransaction()
			if err := tx.AddDataFiles(ctx, []iceberg.DataFile{dataFileMeta(t, target, 5)}, nil); err != nil {
				t.Fatal(err)
			}
			tbl, err = tx.Commit(ctx)
			if err != nil {
				t.Fatal(err)
			}
			const n = 200000
			rows := make([]posEntry, n)
			for i := range rows {
				rows[i] = posEntry{alias, int64(i%2*2 + 1)}
			}
			path := writePosDeletes(t, t.TempDir(), "overlap.parquet", 65536, rows)
			b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile, nil, nil, nil, n, 100)
			if err != nil {
				t.Fatal(err)
			}
			if bounds {
				bound := map[int][]byte{iceberg.PositionalDeleteSchema.Field(0).ID: []byte(alias)}
				b.LowerBoundValues(bound).UpperBoundValues(bound)
			}
			tx = tbl.NewTransaction()
			if err := tx.NewRowDelta(nil).AddDeletes(b.Build()).Commit(ctx); err != nil {
				t.Fatal(err)
			}
			tbl, err = tx.Commit(ctx)
			if err != nil {
				t.Fatal(err)
			}
			tbl = table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), func(context.Context) (iceio.IO, error) { return fs, nil }, cat)
			tasks, err := tbl.Scan().PlanFiles(ctx)
			if err != nil || len(tasks) != 1 || len(tasks[0].DeleteFiles) != 1 {
				t.Fatal("planner pruned an alias", err)
			}
			for _, budget := range []int64{8 << 20, 64 << 20} {
				mctx, meter, cancel := Metered(ctx, budget)
				var got []int64
				out, _, err := Rewrite(mctx, tbl, fs, tasks, budget, func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
					got = append(got, r.Column(0).(*array.Int64).Int64Values()...)
					return r, nil
				})
				cancel(nil)
				if err != nil || len(out) == 0 || !slices.Equal(got, []int64{0, 2, 4}) || meter.Peak() > budget {
					t.Fatalf("budget %d peak %d, rows %v: %v", budget, meter.Peak(), got, err)
				}
			}
		})
	}
}

// S3 preserves both keys literally. The filter and the subset each hide the
// first file from the reader, but neither can make its alias unique.
func TestPositionDeleteObjectKeys(t *testing.T) {
	const (
		plain     = "s3://bucket/data/A.parquet"
		encoded   = "s3://bucket/data/%41.parquet"
		ambiguous = "s3://bucket/data//A.parquet"
	)
	ctx := t.Context()
	cat := clonetest.New(t.TempDir())
	create := func(name string) *table.Table {
		t.Helper()
		tbl, err := cat.Create(table.Identifier{"test", name}, clonetest.Schema, nil)
		if err != nil {
			t.Fatal(err)
		}
		return tbl
	}
	fs := aliasFS{objects: map[string]string{
		plain:   clonetest.Files(t, clonetest.Append(t, create("plain"), 1, 2))[0],
		encoded: clonetest.Files(t, clonetest.Append(t, create("encoded"), 3, 4))[0],
	}}
	readIDs := func(scan *table.Scan, tasks []table.FileScanTask, bounded bool) ([]int64, error) {
		read := tasks
		if bounded {
			read = withoutDeletes(tasks)
		}
		_, recs, err := scan.ReadTasks(ctx, read)
		if err != nil {
			return nil, err
		}
		if bounded {
			recs = applyPositions(ctx, fs, tasks, recs)
		}
		var got []int64
		for rec, err := range recs {
			if err != nil {
				return got, err
			}
			got = append(got, rec.Column(0).(*array.Int64).Int64Values()...)
			rec.Release()
		}
		slices.Sort(got)
		return got, nil
	}
	for _, tc := range []struct {
		name    string
		deletes []posEntry
		bounds  bool
		want    []int64
	}{
		{"literal", []posEntry{{plain, 0}}, false, []int64{2, 3, 4}},
		{"both_literals", []posEntry{{encoded, 1}, {plain, 0}}, false, []int64{2, 3}},
		{"literal_with_bounds", []posEntry{{plain, 0}}, true, []int64{2, 3, 4}},
		{"ambiguous", []posEntry{{ambiguous, 0}}, false, nil},
		{"ambiguous_with_bounds", []posEntry{{ambiguous, 0}}, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := create(tc.name).NewTransaction()
			files, err := tx.DataFilesFrom(ctx, fs, []string{plain, encoded})
			if err != nil {
				t.Fatal(err)
			}
			if err := tx.AddDataFiles(ctx, files, nil); err != nil {
				t.Fatal(err)
			}
			tbl, err := tx.Commit(ctx)
			if err != nil {
				t.Fatal(err)
			}
			path := writePosDeletes(t, t.TempDir(), "positions.parquet", 2, tc.deletes)
			d, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile, nil, nil, nil, int64(len(tc.deletes)), 100)
			if err != nil {
				t.Fatal(err)
			}
			if tc.bounds {
				bound := map[int][]byte{iceberg.PositionalDeleteSchema.Field(0).ID: []byte(tc.deletes[0].path)}
				d.LowerBoundValues(bound).UpperBoundValues(bound)
			}
			tx = tbl.NewTransaction()
			if err := tx.NewRowDelta(nil).AddDeletes(d.Build()).Commit(ctx); err != nil {
				t.Fatal(err)
			}
			tbl, err = tx.Commit(ctx)
			if err != nil {
				t.Fatal(err)
			}
			tbl = table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), func(context.Context) (iceio.IO, error) { return fs, nil }, cat)
			for _, mode := range []string{"full", "subset", "filtered"} {
				t.Run(mode, func(t *testing.T) {
					scan := tbl.Scan()
					if mode == "filtered" {
						scan = tbl.Scan(table.WithRowFilter(iceberg.GreaterThan(iceberg.Reference("id"), int64(2))))
					}
					tasks, err := scan.PlanFiles(ctx)
					if tc.bounds && tc.want == nil {
						if err == nil || !strings.Contains(err.Error(), "ambiguous") {
							t.Fatalf("expected an ambiguous path planning error, got %v", err)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					if mode == "subset" {
						tasks = slices.DeleteFunc(tasks, func(task table.FileScanTask) bool { return task.File.FilePath() == plain })
					}
					want := tc.want
					if mode != "full" {
						if len(tasks) != 1 || tasks[0].File.FilePath() != encoded {
							t.Fatal("expected only the literal %41 key")
						}
						if want != nil {
							want = want[1:] // the first survivor is from the plain key
						}
					}
					for _, task := range tasks {
						if tc.bounds && task.File.FilePath() == encoded && len(task.DeleteFiles) != 0 {
							t.Error("planner assigned the exact A delete to %41")
						}
					}
					for _, bounded := range []bool{false, true} {
						got, err := readIDs(scan, tasks, bounded)
						if tc.want == nil {
							if err == nil || !strings.Contains(err.Error(), "ambiguous") || len(got) > 0 {
								t.Errorf("bounded %v: got %v, %v, want ambiguity before any rows", bounded, got, err)
							}
						} else if err != nil || !slices.Equal(got, want) {
							t.Errorf("bounded %v: got %v, %v, want %v", bounded, got, err, want)
						}
					}
				})
			}
		})
	}
}
