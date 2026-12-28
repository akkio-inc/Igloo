package filerewrite

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"

	"github.com/akkio-inc/igloo/internal/clone/clonetest"
)

// TestDeletesPastAFilesFirstBatch rewrites files of several batches each
// whose position deletes fall in all of them, as compaction, erasure and
// clustering do. iceberg-go took each batch's surviving rows by their
// positions in the file, not in the batch, so every batch but a file's first
// failed with "index error: N out of bounds", N being the batch's size.
func TestDeletesPastAFilesFirstBatch(t *testing.T) {
	const (
		rows  = 10_000 // a file
		batch = 1000
	)
	ctx := t.Context()
	cat := clonetest.New(t.TempDir())
	// Row groups that batches straddle.
	tbl, err := cat.Create(table.Identifier{"test", "events"}, clonetest.Schema, iceberg.Properties{table.ParquetRowGroupLimitKey: "2500"})
	if err != nil {
		t.Fatal(err)
	}
	const files = 3
	for f := range int64(files) {
		ids := make([]int64, rows)
		for i := range ids {
			ids[i] = f*rows + int64(i)
		}
		tbl = clonetest.Append(t, tbl, ids...)
	}
	planned, err := tbl.Scan().PlanFiles(ctx)
	if err != nil || len(planned) != files {
		t.Fatalf("%d files, %v", len(planned), err)
	}

	// The edges of batches and row groups, a whole batch, the end of the
	// file, and rows here and there. The last file has no deletes.
	gone := map[int64]bool{}
	var entries []posEntry
	for _, task := range planned {
		first := int64(-1)
		for _, id := range fileIDs(t, task.File.FilePath()) {
			if first < 0 || id < first {
				first = id
			}
		}
		if first == (files-1)*rows {
			continue
		}
		at := []int64{0, 999, 1000, 1001, 2499, 2500, 7999, 9998, 9999}
		for p := int64(4000); p < 5000; p++ {
			at = append(at, p)
		}
		rng := rand.New(rand.NewPCG(1, uint64(first)))
		for range 50 {
			at = append(at, rng.Int64N(rows))
		}
		for _, p := range at {
			entries = append(entries, posEntry{task.File.FilePath(), p})
			gone[first+p] = true
		}
	}
	path := writePosDeletes(t, t.TempDir(), "deletes.parquet", 500, entries)
	tx := tbl.NewTransaction()
	if err := tx.NewRowDelta(nil).AddDeletes(posDeleteFile(t, path, "", int64(len(entries)))).Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if tbl, err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	// A row group's worth is four batches (see Plan).
	if tbl, err = withProperties(tbl, iceberg.Properties{table.ParquetRowGroupLimitKey: fmt.Sprint(4 * batch)}); err != nil {
		t.Fatal(err)
	}
	tasks, err := tbl.Scan().PlanFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var want []int64
	for id := range int64(files * rows) {
		if !gone[id] {
			want = append(want, id)
		}
	}

	const budget = 64 << 20
	check := func(t *testing.T, out []iceberg.DataFile, lay Layout, want []int64, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if lay.BatchRows != batch {
			t.Fatalf("read in batches of %d rows, not %d: the test covers nothing", lay.BatchRows, batch)
		}
		var got []int64
		var count int64
		for _, df := range out {
			got = append(got, fileIDs(t, df.FilePath())...)
			count += df.Count()
		}
		slices.Sort(got)
		if !slices.Equal(got, want) || count != int64(len(want)) {
			t.Errorf("wrote %d rows, counted %d, want %d; the first that differ: %v", len(got), count, len(want), firstDifference(got, want))
		}
	}
	metered := func(t *testing.T) context.Context {
		alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
		t.Cleanup(func() { alloc.AssertSize(t, 0) })
		ctx, _, cancel := Metered(compute.WithAllocator(ctx, alloc), budget)
		t.Cleanup(func() { cancel(nil) })
		return ctx
	}

	t.Run("rewrite", func(t *testing.T) {
		out, lay, err := Rewrite(metered(t), tbl, iceio.LocalFS{}, tasks, budget, nil)
		check(t, out, lay, want, err)
	})
	t.Run("sorted", func(t *testing.T) {
		out, lay, err := Sorted(metered(t), tbl, iceio.LocalFS{}, tasks, budget, []SortField{{Name: "email"}}, t.TempDir(), "")
		check(t, out, lay, want, err)
	})
	t.Run("filtered", func(t *testing.T) {
		ctx := metered(t)
		odd := slices.DeleteFunc(slices.Clone(want), func(id int64) bool { return id%2 == 0 })
		out, lay, err := Rewrite(ctx, tbl, iceio.LocalFS{}, tasks, budget, func(rec arrow.RecordBatch) (arrow.RecordBatch, error) {
			defer rec.Release()
			b := array.NewBooleanBuilder(compute.GetAllocator(ctx))
			defer b.Release()
			for _, id := range rec.Column(0).(*array.Int64).Int64Values() {
				b.Append(id%2 != 0)
			}
			keep := b.NewBooleanArray()
			defer keep.Release()
			return compute.FilterRecordBatch(ctx, rec, keep, compute.DefaultFilterOptions())
		})
		check(t, out, lay, odd, err)
	})
}

// TestAStoppedRewriteFails stops rewrites while the first of their files is
// written, as one over its memory is. The reader gave up between files and
// ended as at the last row, so that some rewrites returned what they had
// written until then as if it were every row.
func TestAStoppedRewriteFails(t *testing.T) {
	cat := clonetest.New(t.TempDir())
	tbl, err := cat.Create(table.Identifier{"test", "events"}, clonetest.Schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	for f := range int64(4) {
		tbl = clonetest.Append(t, tbl, 2*f, 2*f+1)
	}
	tasks, err := tbl.Scan().PlanFiles(t.Context())
	if err != nil || len(tasks) != 4 {
		t.Fatalf("%d files, %v", len(tasks), err)
	}
	// Which it does is up to the scheduler: about one in fifteen did.
	const tries = 300
	short := 0
	for range tries {
		ctx, cancel := context.WithCancelCause(t.Context())
		_, _, err := Rewrite(ctx, tbl, iceio.LocalFS{}, tasks, 64<<20, func(rec arrow.RecordBatch) (arrow.RecordBatch, error) {
			cancel(ErrOverBudget)
			time.Sleep(time.Millisecond)
			return rec, nil
		})
		cancel(nil)
		if err == nil {
			short++
		} else if !errors.Is(err, ErrOverBudget) {
			t.Fatal(err)
		}
	}
	if short > 0 {
		t.Errorf("%d of %d stopped rewrites said they were done", short, tries)
	}
}

// fileIDs are the ids a data file of clonetest.Schema holds, whatever is
// deleted of it, having checked that each has its own email beside it.
func fileIDs(t *testing.T, path string) []int64 {
	t.Helper()
	f, err := iceio.LocalFS{}.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := pqarrow.ReadTable(t.Context(), f, parquet.NewReaderProperties(nil), pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Release()
	tr := array.NewTableReader(tbl, 0)
	defer tr.Release()
	var ids []int64
	for tr.Next() {
		rec := tr.RecordBatch()
		emails := rec.Column(1).(*array.String)
		for i, id := range rec.Column(0).(*array.Int64).Int64Values() {
			if emails.Value(i) != fmt.Sprintf("user%d@example.com", id) {
				t.Fatalf("id %d is beside %s", id, emails.Value(i))
			}
			ids = append(ids, id)
		}
	}
	return ids
}

func firstDifference(got, want []int64) string {
	for i := range max(len(got), len(want)) {
		if i >= len(got) || i >= len(want) || got[i] != want[i] {
			return fmt.Sprintf("row %d: %v, want %v", i, got[i:min(i+3, len(got))], want[i:min(i+3, len(want))])
		}
	}
	return "none"
}
