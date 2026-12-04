package maintenance

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"

	"github.com/akkio-inc/igloo/internal/filerewrite"
)

type failingCommitCatalog struct {
	*localCatalog
	fail bool
	err  error
}

func (c *failingCommitCatalog) CommitTable(ctx context.Context, id table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	if c.fail {
		return nil, "", c.err
	}
	return c.localCatalog.CommitTable(ctx, id, reqs, updates)
}

func dummyDataFile(t *testing.T, path string) iceberg.DataFile {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("PAR1dummyPAR1"), 0o644); err != nil {
		t.Fatal(err)
	}
	b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, path, iceberg.ParquetFile,
		nil, nil, nil, 1, 13)
	if err != nil {
		t.Fatal(err)
	}
	return b.Build()
}

// TestRewriteGroupsCleansUpUncommittedFiles verifies that rewriteGroups deletes
// rewritten Parquet files when a later group fails, when Hold declines, or
// when tx.CommitWithoutRetry fails with ErrCommitFailed, while preserving them
// on an unknown non-ErrCommitFailed commit error.
func TestRewriteGroupsCleansUpUncommittedFiles(t *testing.T) {
	ctx := context.Background()
	db := openDuckDB(t)
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})

	setupTable := func(t *testing.T, commitErr error) (*table.Table, string, table.FileScanTask) {
		t.Helper()
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
			t.Fatal(err)
		}
		oldPath := filepath.Join(dir, "data", "old.parquet")
		if _, err := db.Exec("COPY (SELECT 1::BIGINT AS id) TO '" + oldPath + "' (FORMAT parquet)"); err != nil {
			t.Fatal(err)
		}
		meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		lc := &localCatalog{}
		cat := &failingCommitCatalog{localCatalog: lc, err: commitErr}
		lc.tbl = table.New(table.Identifier{"public", "t"}, meta, "",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
		tx := lc.tbl.NewTransaction()
		if err := tx.AddFiles(ctx, []string{oldPath}, nil, false); err != nil {
			t.Fatal(err)
		}
		committed, err := tx.Commit(ctx)
		if err != nil {
			t.Fatal(err)
		}
		// Rebind the committed table to failingCommitCatalog and arm commit failure.
		cat.fail = true
		tbl := table.New(committed.Identifier(), committed.Metadata(), "",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
		tasks, err := tbl.Scan().PlanFiles(ctx)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("PlanFiles: len=%d err=%v", len(tasks), err)
		}
		return tbl, dir, tasks[0]
	}

	t.Run("ErrCommitFailed deletes uncommitted files", func(t *testing.T) {
		tbl, dir, task := setupTable(t, table.ErrCommitFailed)
		m := New(nil, dir+"/", Options{}, quiet)
		newPath := filepath.Join(dir, "data", "rewritten-conflict.parquet")
		groups := []table.CompactionTaskGroup{{Tasks: []table.FileScanTask{task}}}
		_, _, err := m.rewriteGroups(ctx, tbl, groups, map[string]struct{}{task.File.FilePath(): {}}, "compaction",
			func(context.Context, *table.Table, iceio.IO, table.CompactionTaskGroup, int64) ([]iceberg.DataFile, filerewrite.Layout, error) {
				return []iceberg.DataFile{dummyDataFile(t, newPath)}, filerewrite.Layout{}, nil
			})
		if !errors.Is(err, table.ErrCommitFailed) {
			t.Fatalf("got err %v, want ErrCommitFailed", err)
		}
		if _, statErr := os.Stat(newPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("uncommitted file %s still exists after ErrCommitFailed (stat=%v)", newPath, statErr)
		}
	})

	t.Run("HoldTable refusal deletes uncommitted files", func(t *testing.T) {
		tbl, dir, task := setupTable(t, nil)
		m := New(nil, dir+"/", Options{
			Hold: func(context.Context, string) (func(), bool) { return nil, false },
		}, quiet)
		newPath := filepath.Join(dir, "data", "rewritten-held.parquet")
		groups := []table.CompactionTaskGroup{{Tasks: []table.FileScanTask{task}}}
		_, _, err := m.rewriteGroups(ctx, tbl, groups, map[string]struct{}{task.File.FilePath(): {}}, "compaction",
			func(context.Context, *table.Table, iceio.IO, table.CompactionTaskGroup, int64) ([]iceberg.DataFile, filerewrite.Layout, error) {
				return []iceberg.DataFile{dummyDataFile(t, newPath)}, filerewrite.Layout{}, nil
			})
		if !errors.Is(err, table.ErrCommitFailed) {
			t.Fatalf("got err %v, want ErrCommitFailed", err)
		}
		if _, statErr := os.Stat(newPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("uncommitted file %s still exists after HoldTable refusal (stat=%v)", newPath, statErr)
		}
	})

	t.Run("second group write error deletes first group files", func(t *testing.T) {
		tbl, dir, task := setupTable(t, nil)
		m := New(nil, dir+"/", Options{}, quiet)
		firstPath := filepath.Join(dir, "data", "rewritten-g1.parquet")
		groups := []table.CompactionTaskGroup{
			{Tasks: []table.FileScanTask{task}},
			{Tasks: []table.FileScanTask{task}},
		}
		calls := 0
		_, _, err := m.rewriteGroups(ctx, tbl, groups, map[string]struct{}{task.File.FilePath(): {}}, "compaction",
			func(context.Context, *table.Table, iceio.IO, table.CompactionTaskGroup, int64) ([]iceberg.DataFile, filerewrite.Layout, error) {
				calls++
				if calls == 1 {
					return []iceberg.DataFile{dummyDataFile(t, firstPath)}, filerewrite.Layout{}, nil
				}
				return nil, filerewrite.Layout{}, errors.New("disk full on group 2")
			})
		if err == nil {
			t.Fatal("expected error from group 2")
		}
		if _, statErr := os.Stat(firstPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("uncommitted file %s from group 1 still exists after group 2 error (stat=%v)", firstPath, statErr)
		}
	})

	t.Run("unknown commit error keeps files for orphan cleanup", func(t *testing.T) {
		tbl, dir, task := setupTable(t, errors.New("503 catalog timeout"))
		m := New(nil, dir+"/", Options{}, quiet)
		newPath := filepath.Join(dir, "data", "rewritten-unknown.parquet")
		groups := []table.CompactionTaskGroup{{Tasks: []table.FileScanTask{task}}}
		_, _, err := m.rewriteGroups(ctx, tbl, groups, map[string]struct{}{task.File.FilePath(): {}}, "compaction",
			func(context.Context, *table.Table, iceio.IO, table.CompactionTaskGroup, int64) ([]iceberg.DataFile, filerewrite.Layout, error) {
				return []iceberg.DataFile{dummyDataFile(t, newPath)}, filerewrite.Layout{}, nil
			})
		if err == nil || errors.Is(err, table.ErrCommitFailed) {
			t.Fatalf("got err %v, want non-ErrCommitFailed error", err)
		}
		if _, statErr := os.Stat(newPath); statErr != nil {
			t.Errorf("file %s should be kept on unknown commit outcome (stat=%v)", newPath, statErr)
		}
	})
}
