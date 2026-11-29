package filerewrite

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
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
			got, err := filePositions(ctx, iceio.LocalFS{}, []iceberg.DataFile{df}, tc.dataPath, mem)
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
