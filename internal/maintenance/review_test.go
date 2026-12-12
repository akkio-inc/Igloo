package maintenance

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

// hookCatalog commits one table's metadata in memory, calling before, if
// set, ahead of each commit.
type hookCatalog struct {
	tbl    *table.Table
	before func(updates []table.Update)
}

func (c *hookCatalog) LoadTable(context.Context, table.Identifier) (*table.Table, error) {
	return c.tbl, nil
}

func (c *hookCatalog) CommitTable(_ context.Context, id table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	if c.before != nil {
		c.before(updates)
	}
	for _, r := range reqs {
		if err := r.Validate(c.tbl.Metadata()); err != nil {
			return nil, "", fmt.Errorf("%w: %v", table.ErrCommitFailed, err)
		}
	}
	b, err := table.MetadataBuilderFromBase(c.tbl.Metadata(), "")
	if err != nil {
		return nil, "", err
	}
	for _, u := range updates {
		if err := u.Apply(b); err != nil {
			return nil, "", err
		}
	}
	meta, err := b.Build()
	if err != nil {
		return nil, "", err
	}
	c.tbl = table.New(id, meta, "", func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, c)
	return meta, "", nil
}

// people is a table of emails, one data file per commit of rows.
func people(t *testing.T, props iceberg.Properties, commits ...[]string) *hookCatalog {
	t.Helper()
	ctx := context.Background()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "email", Type: iceberg.PrimitiveTypes.String})
	props[table.WriteDeleteModeKey] = table.WriteModeMergeOnRead
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, t.TempDir(), props)
	if err != nil {
		t.Fatal(err)
	}
	cat := &hookCatalog{}
	cat.tbl = table.New(table.Identifier{"crm", "people"}, meta, "", func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
	id := int64(0)
	for _, rows := range commits {
		appendEmails(t, ctx, cat, &id, rows...)
	}
	return cat
}

func appendEmails(t *testing.T, ctx context.Context, cat *hookCatalog, id *int64, emails ...string) {
	t.Helper()
	arrowSchema, err := table.SchemaToArrowSchema(cat.tbl.Schema(), nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	b := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer b.Release()
	for _, email := range emails {
		*id++
		b.Field(0).(*array.Int64Builder).Append(*id)
		b.Field(1).(*array.StringBuilder).Append(email)
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	tbl := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	defer tbl.Release()
	if _, err := cat.tbl.AppendTable(ctx, tbl, 100, nil); err != nil {
		t.Fatal(err)
	}
}

func emails(t *testing.T, tbl *table.Table) []string {
	t.Helper()
	rows, err := tbl.Scan().ToArrowTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Release()
	var out []string
	for _, chunk := range rows.Column(1).Data().Chunks() {
		col := chunk.(*array.String)
		for i := range col.Len() {
			out = append(out, col.Value(i))
		}
	}
	slices.Sort(out)
	return out
}

// Ordinary compaction, on any table: it rewrites the small files of a
// partition and keeps a large one, and one position delete file
// (partition-scoped, as iceberg-go, DuckDB and Spark before Iceberg 1.6
// write them) deletes a row of a small file and one of the large file.
// iceberg-go's RewriteDataFiles removed the delete file with the small
// files, and the large file's deleted row came back (3004 rows became
// 3005). The review's proof of concept.
func TestCompactionKeepsDeletesOfFilesItKeeps(t *testing.T) {
	ctx := context.Background()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	var big []string
	for i := range 3000 {
		big = append(big, fmt.Sprintf("big-%04d@example.com", i))
	}
	commits := [][]string{big}
	for i := range 6 {
		commits = append(commits, []string{fmt.Sprintf("small-%d@example.com", i)})
	}
	cat := people(t, iceberg.Properties{}, commits...)
	// The target size makes the large file no candidate, and the small
	// ones candidates.
	var bigSize int64
	tasks, err := cat.tbl.Scan().PlanFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range tasks {
		bigSize = max(bigSize, task.File.FileSizeBytes())
	}
	if _, _, err := cat.CommitTable(ctx, cat.tbl.Identifier(), nil, []table.Update{table.NewSetPropertiesUpdate(iceberg.Properties{
		table.WriteTargetFileSizeBytesKey: strconv.FormatInt(bigSize, 10)})}); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.tbl.Delete(ctx, iceberg.IsIn(iceberg.Reference("email"), "big-0007@example.com", "small-2@example.com"), nil); err != nil {
		t.Fatal(err)
	}
	before := emails(t, cat.tbl)
	m := New(nil, "", Options{Retention: 7 * 24 * time.Hour}, log)
	committed, err := m.compact(ctx, cat.tbl, log)
	if err != nil {
		t.Fatal(err)
	}
	if committed.CurrentSnapshot().Summary.Operation != table.OpReplace {
		t.Fatalf("compaction did not run: %s", committed.CurrentSnapshot().Summary.Operation)
	}
	after := emails(t, committed)
	if slices.Contains(after, "big-0007@example.com") {
		t.Errorf("compaction brought back a row deleted from the file it kept")
	}
	if len(after) != len(before) {
		t.Errorf("rows %d -> %d", len(before), len(after))
	}
}

// A compaction that loses a race is not retried by iceberg-go, whatever
// commit.retry.num-retries says: a retry added the new head's manifests,
// which still list the replaced files live, and their rows came back
// twice. Maintenance tries again on its next run.
func TestCompactionIsNotRetried(t *testing.T) {
	ctx := context.Background()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	var commits [][]string
	for i := range 6 {
		commits = append(commits, []string{fmt.Sprintf("p%d@example.com", i)})
	}
	cat := people(t, iceberg.Properties{table.CommitNumRetriesKey: "3", table.CommitMinRetryWaitMsKey: "1"}, commits...)
	if _, err := cat.tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("email"), "p0@example.com"), nil); err != nil {
		t.Fatal(err)
	}
	id, raced := int64(100), false
	cat.before = func(updates []table.Update) {
		if raced || !slices.ContainsFunc(updates, func(u table.Update) bool { return u.Action() == table.UpdateAddSnapshot }) {
			return
		}
		raced = true
		appendEmails(t, ctx, cat, &id, "zed@example.com")
	}
	m := New(nil, "", Options{Retention: 7 * 24 * time.Hour}, log)
	_, err := m.compact(ctx, cat.tbl, log)
	if !raced || !errors.Is(err, table.ErrCommitFailed) {
		t.Fatalf("raced %v, err %v", raced, err)
	}
	want := []string{"p1@example.com", "p2@example.com", "p3@example.com", "p4@example.com", "p5@example.com", "zed@example.com"}
	if got := emails(t, cat.tbl); !slices.Equal(got, want) {
		t.Errorf("rows: %v", got)
	}
}

// Appends are retried as before: a retry of one adds what it wrote to the
// new head's files, which is right.
func TestAppendsAreStillRetried(t *testing.T) {
	ctx := context.Background()
	cat := people(t, iceberg.Properties{table.CommitNumRetriesKey: "3", table.CommitMinRetryWaitMsKey: "1"}, []string{"ann@example.com"})
	id, raced := int64(100), false
	cat.before = func(updates []table.Update) {
		if raced {
			return
		}
		raced = true
		appendEmails(t, ctx, cat, &id, "zed@example.com")
	}
	appendEmails(t, ctx, cat, &id, "bo@example.com")
	if got := emails(t, cat.tbl); !raced || !slices.Equal(got, []string{"ann@example.com", "bo@example.com", "zed@example.com"}) {
		t.Errorf("raced %v, rows %v", raced, got)
	}
}

// Java's Iceberg writes Long.MAX_VALUE milliseconds for "forever", which
// overflowed a duration into a negative retention: every snapshot older
// than now expired.
func TestRetentionForever(t *testing.T) {
	cat := people(t, iceberg.Properties{maxSnapshotAgeProperty: "9223372036854775807"}, []string{"a"})
	m := New(nil, "", Options{Retention: time.Hour}, slog.New(slog.DiscardHandler))
	if age, _ := m.retention(cat.tbl); age <= 0 {
		t.Errorf("retention of Long.MAX_VALUE ms: %v", age)
	}
	if millis(9223372036854775807) <= 0 || millis(1500) != 1500*time.Millisecond {
		t.Errorf("millis")
	}
}

// A rewrite of the files an old delete hits keeps a newer position delete
// file that also deletes rows of a file it does not rewrite: those rows
// stay deleted.
func TestPurgeDeletedKeepsDeletesOfOtherFiles(t *testing.T) {
	ctx := context.Background()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cat := people(t, iceberg.Properties{}, []string{"ann@example.com", "bo@example.com"}, []string{"cy@example.com", "di@example.com"})
	// An old delete: ann, in the first file.
	if _, err := cat.tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("email"), "ann@example.com"), nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	// A recent one: bo (first file) and cy (second file), in one file.
	if _, err := cat.tbl.Delete(ctx, iceberg.IsIn(iceberg.Reference("email"), "bo@example.com", "cy@example.com"), nil); err != nil {
		t.Fatal(err)
	}
	if got := emails(t, cat.tbl); !slices.Equal(got, []string{"di@example.com"}) {
		t.Fatalf("rows before: %v", got)
	}
	m := New(nil, "", Options{Retention: 7 * 24 * time.Hour}, log)
	tbl, err := m.purgeDeleted(ctx, cat.tbl, 150*time.Millisecond, log)
	if err != nil {
		t.Fatal(err)
	}
	if got := emails(t, tbl); !slices.Equal(got, []string{"di@example.com"}) {
		t.Errorf("rows after purgeDeleted: %v: a row a recent DELETE removed came back", got)
	}
}

// The rewrite of rows deleted longer ago than a data retention is not
// retried by iceberg-go either.
func TestPurgeDeletedIsNotRetried(t *testing.T) {
	ctx := context.Background()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cat := people(t, iceberg.Properties{table.CommitNumRetriesKey: "3"}, []string{"ann@example.com", "bo@example.com"}, []string{"cy@example.com"})
	if _, err := cat.tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("email"), "ann@example.com"), nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	id, raced := int64(100), false
	cat.before = func(updates []table.Update) {
		if raced || !slices.ContainsFunc(updates, func(u table.Update) bool { return u.Action() == table.UpdateAddSnapshot }) {
			return
		}
		raced = true
		appendEmails(t, ctx, cat, &id, "zed@example.com")
	}
	m := New(nil, "", Options{Retention: 7 * 24 * time.Hour}, log)
	_, err := m.purgeDeleted(ctx, cat.tbl, 100*time.Millisecond, log)
	if !raced || !errors.Is(err, table.ErrCommitFailed) {
		t.Fatalf("raced %v, err %v", raced, err)
	}
	if got := emails(t, cat.tbl); !slices.Equal(got, []string{"bo@example.com", "cy@example.com", "zed@example.com"}) {
		t.Errorf("rows: %v", got)
	}
}

// iceberg-go cannot read deletion vectors yet: a table that has them is
// left as it is, with a warning, rather than failing every pass.
func TestDeletionVectorsAreSkipped(t *testing.T) {
	ctx := context.Background()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	var commits [][]string
	for i := range 6 {
		commits = append(commits, []string{fmt.Sprintf("p%d@example.com", i)})
	}
	cat := people(t, iceberg.Properties{"format-version": "3"}, commits...)
	tasks, err := cat.tbl.Scan().PlanFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes, cat.tbl.Location()+"/data/dv.puffin",
		iceberg.PuffinFile, nil, nil, nil, 1, 100)
	if err != nil {
		t.Fatal(err)
	}
	tx := cat.tbl.NewTransaction()
	if err := tx.NewRowDelta(nil).AddDeletes(b.ReferencedDataFile(tasks[0].File.FilePath()).Build()).Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	head := cat.tbl.CurrentSnapshot().SnapshotID
	time.Sleep(10 * time.Millisecond)
	m := New(nil, "", Options{Retention: 7 * 24 * time.Hour}, log)
	if _, err := m.purgeDeleted(ctx, cat.tbl, time.Millisecond, log); err != nil {
		t.Errorf("purgeDeleted: %v", err)
	}
	if _, err := m.compact(ctx, cat.tbl, log); err != nil {
		t.Errorf("compact: %v", err)
	}
	if got := cat.tbl.CurrentSnapshot().SnapshotID; got != head {
		t.Errorf("the table was rewritten")
	}
}

func addDeleteFile(t *testing.T, tbl *table.Table, df iceberg.DataFile) {
	t.Helper()
	tx := tbl.NewTransaction()
	if err := tx.NewRowDelta(nil).AddDeletes(df).Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestPromotedEqualityKeysSurviveCompaction(t *testing.T) {
	ctx := t.Context()
	db := openDuckDB(t)
	for _, key := range []string{"0", "NULL", "42"} {
		t.Run(key, func(t *testing.T) {
			cat := people(t, iceberg.Properties{}, []string{"a"}, []string{"b"}, []string{"c"}, []string{"d"}, []string{"e"})
			write := func(name, sql, fields string, content iceberg.ManifestEntryContent, n int64) *iceberg.DataFileBuilder {
				t.Helper()
				path := filepath.Join(cat.tbl.Location(), "data", name+".parquet")
				if _, err := db.Exec(fmt.Sprintf("COPY (%s) TO '%s' (FORMAT parquet, FIELD_IDS %s)", sql, path, fields)); err != nil {
					t.Fatal(err)
				}
				st, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, content, path, iceberg.ParquetFile, nil, nil, nil, n, st.Size())
				if err != nil {
					t.Fatal(err)
				}
				return b
			}
			data := write("old", "SELECT * FROM (VALUES (NULL::INTEGER,'null'),(0,'zero'),(42,'wide')) t(original_id,email)", "{original_id:1,email:2}", iceberg.EntryContentData, 3).Build()
			tx := cat.tbl.NewTransaction()
			if err := tx.AddDataFiles(ctx, []iceberg.DataFile{data}, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			del := write("del", "SELECT "+key+"::BIGINT AS renamed_key", "{renamed_key:1}", iceberg.EntryContentEqDeletes, 1).EqualityFieldIDs([]int{1}).Build()
			addDeleteFile(t, cat.tbl, del)
			want := []string{"a", "b", "c", "d", "e", "null", "wide", "zero"}
			want = slices.DeleteFunc(want, func(s string) bool { return s == map[string]string{"0": "zero", "NULL": "null", "42": "wide"}[key] })
			if got := emails(t, cat.tbl); !slices.Equal(got, want) {
				t.Fatalf("scan %v, want %v", got, want)
			}
			projected, err := cat.tbl.Scan(table.WithSelectedFields("email")).ToArrowTable(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer projected.Release()
			if projected.NumRows() != int64(len(want)) || projected.NumCols() != 1 {
				t.Fatal("incorrect projected scan")
			}
			committed, err := New(nil, "", Options{}, quiet).compact(ctx, cat.tbl, quiet)
			if err != nil {
				t.Fatal(err)
			}
			if committed.CurrentSnapshot().Summary.Operation != table.OpReplace {
				t.Fatal("no compaction")
			}
			if got := emails(t, committed); !slices.Equal(got, want) {
				t.Fatalf("compaction %v, want %v", got, want)
			}
		})
	}
}

func TestReintroducedFileIgnoresOldSharedDeletes(t *testing.T) {
	ctx := t.Context()
	cat := people(t, iceberg.Properties{}, []string{"a"}, []string{"b"}, []string{"c"}, []string{"d"}, []string{"e"}, []string{"f"})
	tasks, err := cat.tbl.Scan().PlanFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	a, b := tasks[0].File, tasks[1].File
	db := openDuckDB(t)
	var removed string
	if err := db.QueryRow("SELECT email FROM read_parquet(?)", b.FilePath()).Scan(&removed); err != nil {
		t.Fatal(err)
	}
	want := slices.DeleteFunc(emails(t, cat.tbl), func(v string) bool { return v == removed })
	path := filepath.Join(cat.tbl.Location(), "data", "shared.parquet")
	if _, err := db.Exec(fmt.Sprintf("COPY (SELECT * FROM (VALUES ('%s', 0::BIGINT), ('%s', 0::BIGINT)) AS t(file_path,pos)) TO '%s' (FORMAT parquet)", a.FilePath(), b.FilePath(), path)); err != nil {
		t.Fatal(err)
	}
	df, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile, nil, nil, nil, 2, 100)
	if err != nil {
		t.Fatal(err)
	}
	addDeleteFile(t, cat.tbl, df.Build())
	tx := cat.tbl.NewTransaction()
	if err := tx.ReplaceDataFilesWithDataFiles(ctx, []iceberg.DataFile{a}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(dataFiles(t, cat.tbl), a.FilePath()) {
		t.Fatal("A is still live")
	}
	tx = cat.tbl.NewTransaction()
	if err := tx.AddDataFiles(ctx, []iceberg.DataFile{a}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := emails(t, cat.tbl); !slices.Equal(got, want) {
		t.Fatalf("scan %v, want %v", got, want)
	}
	committed, err := New(nil, "", Options{}, quiet).compact(ctx, cat.tbl, quiet)
	if err != nil {
		t.Fatal(err)
	}
	if committed.CurrentSnapshot().Summary.Operation != table.OpReplace {
		t.Fatal("no compaction")
	}
	if got := emails(t, committed); !slices.Equal(got, want) {
		t.Fatalf("compaction %v, want %v", got, want)
	}
}
