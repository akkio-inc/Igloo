package filerewrite

import (
	"context"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

// Position deletes a file at a time.
//
// iceberg-go collects positions for all the data files it will read
// before it reads their rows. An UPDATE of every row of a large table, as
// DuckDB writes one, leaves delete files that cover all of it: 141 million
// positions, which took more memory than compaction's default budget, so
// the table was never compacted, and its hundreds of files stayed. Where
// the deletes alone are what keeps a rewrite over its budget, and they are
// all position deletes, the rewrite applies them itself instead: it reads
// the files without their deletes, one after another as it always does,
// and drops the rows each file's deletes name, loading only those, from
// the row groups of the delete files whose range of paths holds the file's
// (writers sort position deletes by path). What it holds at once is then
// one file's deletes, a bit per data row.

// Keep one bit per data row in a metered buffer. Repeated deletes set
// the same bit and never require another allocation.
func bitmapBytes(t table.FileScanTask) int64 {
	if len(t.DeleteFiles) == 0 {
		return 0
	}
	return bitutil.BytesForBits(t.File.Count())
}

// positionsOnly reports whether every delete of tasks is a position delete
// in a Parquet file, which applyPositions can apply.
func positionsOnly(tasks []table.FileScanTask) bool {
	any := false
	for _, t := range tasks {
		if len(t.EqualityDeleteFiles) > 0 || len(t.DeletionVectorFiles) > 0 {
			return false
		}
		for _, d := range t.DeleteFiles {
			if d.ContentType() != iceberg.EntryContentPosDeletes || d.FileFormat() != iceberg.ParquetFile {
				return false
			}
			any = true
		}
	}
	return any
}

// fileDeleteBytes is the most memory one file's deletes take while
// applyPositions applies them: no more positions than the file has rows.
func fileDeleteBytes(tasks []table.FileScanTask) int64 {
	var most int64
	for _, t := range tasks {
		most = max(most, bitmapBytes(t))
	}
	return most
}

// withoutDeletes returns tasks with no delete files, for applyPositions.
func withoutDeletes(tasks []table.FileScanTask) []table.FileScanTask {
	out := make([]table.FileScanTask, len(tasks))
	for i, t := range tasks {
		t.DeleteFiles = nil
		out[i] = t
	}
	return out
}

// applyPositions returns the batches of recs, the rows of tasks' files in
// order without their deletes, with the rows that tasks' position deletes
// name dropped. It fails if a file's rows are not as many as its metadata
// says, which would put the positions out of step.
func applyPositions(ctx context.Context, fs iceio.IO, tasks []table.FileScanTask, recs func(yield func(arrow.RecordBatch, error) bool)) func(yield func(arrow.RecordBatch, error) bool) {
	return func(yield func(arrow.RecordBatch, error) bool) {
		mem := compute.GetAllocator(ctx)
		resolve := table.NewPositionDeleteResolver(tasks)
		i, at := 0, int64(0) // the file being read, and the position of its next row
		var deleted []byte
		release := func() {
			if deleted != nil {
				mem.Free(deleted)
				deleted = nil
			}
		}
		defer release()
		load := func() error {
			release()
			if i < len(tasks) && bitmapBytes(tasks[i]) > 0 {
				deleted = mem.Allocate(int(bitmapBytes(tasks[i])))
				clear(deleted)
				return filePositions(ctx, fs, tasks[i], resolve, mem, deleted)
			}
			return nil
		}
		// advance moves past the files whose rows are all read; a batch
		// never spans two files, and files without rows give none.
		advance := func() error {
			for i < len(tasks) && at == tasks[i].File.Count() {
				i, at = i+1, 0
				if err := load(); err != nil {
					return err
				}
			}
			return nil
		}
		if err := load(); err != nil {
			yield(nil, err)
			return
		}
		for rec, err := range recs {
			if err == nil {
				err = advance()
			}
			if err == nil && i >= len(tasks) {
				err = fmt.Errorf("more rows than the files' metadata says")
			}
			if err != nil {
				if rec != nil {
					rec.Release()
				}
				yield(nil, err)
				return
			}
			var out arrow.RecordBatch
			if at+rec.NumRows() <= tasks[i].File.Count() {
				out, err = dropPositions(ctx, mem, rec, at, deleted)
			}
			at += rec.NumRows()
			rec.Release()
			if err == nil && at > tasks[i].File.Count() {
				err = fmt.Errorf("%s: more rows than its metadata says (%d)", tasks[i].File.FilePath(), tasks[i].File.Count())
			}
			if err != nil {
				if out != nil {
					out.Release()
				}
				yield(nil, err)
				return
			}
			if out != nil && !yield(out, nil) {
				return
			}
		}
		if err := advance(); err != nil {
			yield(nil, err)
		} else if i < len(tasks) {
			yield(nil, fmt.Errorf("%s: read %d rows, its metadata says %d", tasks[i].File.FilePath(), at, tasks[i].File.Count()))
		}
	}
}

// dropPositions returns rec, whose first row is at position at of its file,
// without the rows at deleted's positions; nil for none left.
func dropPositions(ctx context.Context, mem memory.Allocator, rec arrow.RecordBatch, at int64, deleted []byte) (arrow.RecordBatch, error) {
	n := int(rec.NumRows())
	count := 0
	if len(deleted) > 0 {
		count = bitutil.CountSetBits(deleted, int(at), n)
	}
	if count == 0 {
		rec.Retain()
		return rec, nil
	}
	if count == n {
		return nil, nil
	}
	b := array.NewBooleanBuilder(mem)
	defer b.Release()
	b.Reserve(n)
	for r := range n {
		b.UnsafeAppend(!bitutil.BitIsSet(deleted, int(at)+r))
	}
	keep := b.NewBooleanArray()
	defer keep.Release()
	return compute.FilterRecordBatch(compute.WithAllocator(ctx, mem), rec, keep, compute.DefaultFilterOptions())
}

// filePositions marks positions in the current task's bitmap as they arrive.
func filePositions(ctx context.Context, fs iceio.IO, task table.FileScanTask, resolve table.PositionDeleteResolver, mem memory.Allocator, deleted []byte) error {
	path := task.File.FilePath()
	for _, d := range task.DeleteFiles {
		matches, err := resolve.MatchesReference(path, d.ReferencedDataFile())
		if err != nil {
			return err
		}
		if !matches {
			continue
		}
		if err := deletePositions(ctx, fs, d.FilePath(), path, resolve, mem, task.File.Count(), deleted); err != nil {
			return fmt.Errorf("read the deletes %s: %w", d.FilePath(), err)
		}
	}
	return nil
}

func deletePositions(ctx context.Context, fs iceio.IO, deletes, path string, resolve table.PositionDeleteResolver, mem memory.Allocator, rows int64, deleted []byte) error {
	f, err := fs.Open(deletes)
	if err != nil {
		return err
	}
	rdr, err := file.NewParquetReader(f, file.WithReadProps(parquet.NewReaderProperties(mem)))
	if err != nil {
		_ = f.Close()
		return err
	}
	defer rdr.Close() //nolint:errcheck
	schema := rdr.MetaData().Schema
	pathCol, posCol := schema.ColumnIndexByName("file_path"), schema.ColumnIndexByName("pos")
	if pathCol < 0 || posCol < 0 {
		return fmt.Errorf("no file_path and pos columns")
	}
	var groups []int
	for i := range rdr.NumRowGroups() {
		if mayHold(rdr.MetaData().RowGroup(i), pathCol, path) {
			groups = append(groups, i)
		}
	}
	if len(groups) == 0 {
		return nil
	}
	props := pqarrow.ArrowReadProperties{BatchSize: 64 << 10}
	// A delete repeats the full data file path at every position. Keep one
	// copy per distinct path instead of expanding it for every row in a batch.
	props.SetReadDict(pathCol, true)
	fr, err := pqarrow.NewFileReader(rdr, props, mem)
	if err != nil {
		return err
	}
	rr, err := fr.GetRecordReader(ctx, []int{pathCol, posCol}, groups)
	if err != nil {
		return err
	}
	defer rr.Release()
	for rr.Next() {
		rec := rr.RecordBatch()
		paths, poss := rec.Column(0), rec.Column(1)
		pos, ok := poss.(*array.Int64)
		if !ok {
			return fmt.Errorf("positions as %s", poss.DataType())
		}
		if paths.NullN() != 0 || pos.NullN() != 0 {
			return fmt.Errorf("null path or position")
		}
		// Resolve once per dictionary entry, even for long paths
		// repeated at every row of a large delete file.
		dict, _ := paths.(*array.Dictionary)
		var matches []bool
		if dict != nil {
			matches = make([]bool, dict.Dictionary().Len())
			for j := range matches {
				target, err := resolve(stringAt(dict.Dictionary(), j))
				if err != nil {
					return err
				}
				matches[j] = target == path
			}
		}
		for r := range pos.Len() {
			if dict != nil {
				if !matches[dict.GetValueIndex(r)] {
					continue
				}
			} else {
				target, err := resolve(stringAt(paths, r))
				if err != nil {
					return err
				}
				if target != path {
					continue
				}
			}
			v := pos.Value(r)
			if v < 0 || v >= rows {
				return fmt.Errorf("position %d outside file with %d rows", v, rows)
			}
			bitutil.SetBit(deleted, int(v))
		}
	}
	return rr.Err()
}

// mayHold reports whether a row group's statistics leave room for path in
// its file_path column; without statistics, or when scheme/prefix forms or
// non-canonical spellings could differ from path, it conservatively returns
// true so canonical matches are never pruned.
func mayHold(rg *metadata.RowGroupMetaData, col int, path string) bool {
	cc, err := rg.ColumnChunk(col)
	if err != nil {
		return true
	}
	ok, err := cc.StatsSet()
	if err != nil || !ok {
		return true
	}
	stats, err := cc.Statistics()
	if err != nil || stats == nil || !stats.HasMinMax() {
		return true
	}
	bs, ok := stats.(*metadata.ByteArrayStatistics)
	if !ok {
		return true
	}
	return table.PositionDeleteMayMatch(path, string(bs.Min()), string(bs.Max()))
}

func stringAt(a arrow.Array, i int) string {
	if a.IsNull(i) {
		return ""
	}
	switch c := a.(type) {
	case *array.String:
		return c.Value(i)
	case *array.LargeString:
		return c.Value(i)
	case *array.Binary:
		return string(c.Value(i))
	}
	return ""
}
