package sharing

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"

	"github.com/akkio-inc/igloo/internal/clone/clonetest"
)

func dataFileAt(t *testing.T, path string, content iceberg.ManifestEntryContent) iceberg.DataFile {
	t.Helper()
	b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, content, path, iceberg.ParquetFile, nil, nil, nil, 10, 100)
	if err != nil {
		t.Fatal(err)
	}
	return b.NullValueCounts(map[int]int64{1: 2}).
		LowerBoundValues(map[int][]byte{1: bound(t, iceberg.Int64Literal(1))}).
		UpperBoundValues(map[int][]byte{1: bound(t, iceberg.Int64Literal(9))}).Build()
}

func TestCopyPaths(t *testing.T) {
	m := newMaterializer(iceio.LocalFS{}, "s3://b/w/")
	data := dataFileAt(t, "s3://b/w/t/data/1.parquet", iceberg.EntryContentData)
	del1 := dataFileAt(t, "s3://b/w/t/data/d1.parquet", iceberg.EntryContentPosDeletes)
	del2 := dataFileAt(t, "s3://b/w/t/data/d2.parquet", iceberg.EntryContentPosDeletes)

	a := m.copyPath("uuid", table.FileScanTask{File: data, DeleteFiles: []iceberg.DataFile{del1, del2}})
	b := m.copyPath("uuid", table.FileScanTask{File: data, DeleteFiles: []iceberg.DataFile{del2, del1}})
	c := m.copyPath("uuid", table.FileScanTask{File: data, DeleteFiles: []iceberg.DataFile{del1}})
	if a != b || a == c || !strings.HasPrefix(a, "s3://b/w/.igloo/sharing/uuid/") || !strings.HasSuffix(a, ".parquet") {
		t.Errorf("copy paths %q %q %q", a, b, c)
	}

	// A copy keeps the original's bounds, which still hold, with its own
	// row count, and no null counts, which may have changed.
	s := iceberg.NewSchema(0, field(1, "id", iceberg.PrimitiveTypes.Int64, false))
	var st map[string]any
	if err := json.Unmarshal([]byte(copyStats(data, s, 4)), &st); err != nil {
		t.Fatal(err)
	}
	if st["numRecords"] != 4.0 || st["nullCount"] != nil || st["minValues"].(map[string]any)["id"] != 1.0 {
		t.Errorf("copy stats %v", st)
	}
}

func TestCollectCopies(t *testing.T) {
	dir := t.TempDir()
	m := newMaterializer(iceio.LocalFS{}, dir+"/")
	root := filepath.Join(dir, ".igloo", "sharing", "uuid")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-3 * materializedRetention)
	for name, mtime := range map[string]time.Time{"needed.parquet": old, "stale.parquet": old, "recent.parquet": time.Now()} {
		p := filepath.Join(root, name)
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	n, err := m.collect(map[string]bool{filepath.Join(root, "needed.parquet"): true}, nil, time.Now())
	if err != nil || n != 1 {
		t.Fatalf("collect = %d, %v", n, err)
	}
	for name, want := range map[string]bool{"needed.parquet": true, "stale.parquet": false, "recent.parquet": true} {
		if _, err := os.Stat(filepath.Join(root, name)); (err == nil) != want {
			t.Errorf("%s exists: %v, want %v", name, err == nil, want)
		}
	}
	// No sharing area yet is not an error.
	if _, err := newMaterializer(iceio.LocalFS{}, t.TempDir()+"/").collect(nil, nil, time.Now()); err != nil {
		t.Errorf("collect without copies: %v", err)
	}

	// A table that gained policies loses its copies at once, needed or
	// recent; other tables' stay.
	other := filepath.Join(dir, ".igloo", "sharing", "other")
	if err := os.MkdirAll(other, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(other, "keep.parquet"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	n, err = m.collect(map[string]bool{filepath.Join(root, "needed.parquet"): true}, []string{root + "/"}, time.Now())
	if err != nil || n != 2 {
		t.Fatalf("collect with a purge = %d, %v; want the needed and the recent copies gone", n, err)
	}
	for _, p := range []string{filepath.Join(root, "needed.parquet"), filepath.Join(root, "recent.parquet")} {
		if _, err := os.Stat(p); err == nil {
			t.Errorf("%s was kept", p)
		}
	}
	if _, err := os.Stat(filepath.Join(other, "keep.parquet")); err != nil {
		t.Errorf("another table's copy went: %v", err)
	}
}

// sharedRows is how many rows sharedFile's data file has; one is deleted.
const sharedRows = 20_000

// sharedFile is a table of one data file of several row groups, read a
// thousand rows at a time, with its row 1 deleted.
func sharedFile(t *testing.T) (*table.Table, table.FileScanTask) {
	t.Helper()
	ctx := t.Context()
	cat := clonetest.New(t.TempDir())
	tbl, err := cat.Create(table.Identifier{"test", "events"}, clonetest.Schema, iceberg.Properties{
		table.ParquetRowGroupLimitKey: "2500", table.ParquetBatchSizeKey: "1000",
	})
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]int64, sharedRows)
	for i := range ids {
		ids[i] = int64(i)
	}
	tbl = clonetest.Append(t, tbl, ids...)
	tasks, err := tbl.Scan().PlanFiles(ctx)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("%d files, %v", len(tasks), err)
	}

	sc := arrow.NewSchema([]arrow.Field{{Name: "file_path", Type: arrow.BinaryTypes.String}, {Name: "pos", Type: arrow.PrimitiveTypes.Int64}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer b.Release()
	b.Field(0).(*array.StringBuilder).Append(tasks[0].File.FilePath())
	b.Field(1).(*array.Int64Builder).Append(1)
	path := filepath.Join(t.TempDir(), "deletes.parquet")
	writeParquet(t, path, b.NewRecordBatch())
	del, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile, nil, nil, nil, 1, 100)
	if err != nil {
		t.Fatal(err)
	}
	tx := tbl.NewTransaction()
	if err := tx.NewRowDelta(nil).AddDeletes(del.Build()).Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if tbl, err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if tasks, err = tbl.Scan().PlanFiles(ctx); err != nil || len(tasks) != 1 || !hasDeletes(tasks[0]) {
		t.Fatalf("tasks %v, %v", tasks, err)
	}
	return tbl, tasks[0]
}

func writeParquet(t *testing.T, path string, rec arrow.RecordBatch) {
	t.Helper()
	defer rec.Release()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w, err := pqarrow.NewFileWriter(rec.Schema(), f, nil, pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(rec); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// reading returns tbl with at called once a read of a data file is past its
// middle; an error it returns is the read's.
func reading(tbl *table.Table, at func() error) *table.Table {
	fsys := func(context.Context) (iceio.IO, error) { return midwayFS{at: at}, nil }
	return table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), fsys, nil)
}

type midwayFS struct {
	iceio.LocalFS
	at func() error
}

func (m midwayFS) Open(name string) (iceio.File, error) {
	f, err := m.LocalFS.Open(name)
	if err != nil || !strings.Contains(name, "/data/") {
		return f, err
	}
	info, err := f.Stat()
	return midwayFile{f, info.Size(), m.at}, err
}

type midwayFile struct {
	iceio.File
	size int64
	at   func() error
}

func (f midwayFile) ReadAt(p []byte, off int64) (int, error) {
	// The footer, at the end, is read first.
	if off > f.size/2 && off < f.size*3/4 {
		if err := f.at(); err != nil {
			return 0, err
		}
	}
	return f.File.ReadAt(p, off)
}

// objectStore is an S3 endpoint that keeps objects in memory.
type objectStore struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func (o *objectStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil || r.URL.RawQuery != "" && r.URL.Query().Get("x-id") != "PutObject" || r.Header.Get("X-Amz-Decoded-Content-Length") != "" {
			http.Error(w, "not a whole object", http.StatusBadRequest)
			return
		}
		o.mu.Lock()
		defer o.mu.Unlock()
		o.objects[r.URL.Path] = body
	case http.MethodGet, http.MethodHead:
		o.mu.Lock()
		body, ok := o.objects[r.URL.Path]
		o.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, "<Error><Code>NoSuchKey</Code></Error>")
			return
		}
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(body))
	default:
		http.Error(w, r.Method, http.StatusNotImplemented)
	}
}

// newObjectStore returns a store and the file system of its bucket.
func newObjectStore(t *testing.T) (*objectStore, iceio.IO) {
	t.Helper()
	store := &objectStore{objects: map[string][]byte{}}
	srv := httptest.NewServer(store)
	t.Cleanup(srv.Close)
	files, err := iceio.LoadFS(context.Background(), map[string]string{
		iceio.S3EndpointURL: srv.URL, iceio.S3Region: "us-east-1", iceio.S3AccessKeyID: "k", iceio.S3SecretAccessKey: "s",
	}, "s3://bucket/w/")
	if err != nil {
		t.Fatal(err)
	}
	return store, files
}

// TestCopiesAreWholeOrNotThere stops the writing of a copy partway, by a read
// that fails and by a recipient that goes away. The copy was saved as far as
// it had come, and served from then on as if it were whole.
func TestCopiesAreWholeOrNotThere(t *testing.T) {
	tbl, task := sharedFile(t)
	snap := tbl.CurrentSnapshot().SnapshotID
	for name, stop := range map[string]func(cancel func()) error{
		"a read fails":            func(func()) error { return errors.New("connection reset") },
		"the recipient goes away": func(cancel func()) error { cancel(); return nil },
	} {
		t.Run(name, func(t *testing.T) {
			store, files := newObjectStore(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stopped := false
			broken := reading(tbl, func() error { stopped = true; return stop(cancel) })
			f, err := newMaterializer(files, "s3://bucket/w/").copy(ctx, broken, snap, task, tbl.Schema())
			if err == nil || !stopped {
				t.Fatalf("copied %d rows, %v; stopped partway: %v", f.count, err, stopped)
			}
			store.mu.Lock()
			if len(store.objects) > 0 {
				t.Errorf("kept %q", slices.Collect(maps.Keys(store.objects)))
			}
			store.mu.Unlock()

			// The next request, of this server or another.
			f, err = newMaterializer(files, "s3://bucket/w/").copy(t.Context(), tbl, snap, task, tbl.Schema())
			if err != nil {
				t.Fatal(err)
			}
			checkCopy(t, files, f)
		})
	}
}

// TestEarlierCopiesAreNotServed checks that a copy of a release that kept
// those it had not finished is written again, not taken for a whole one.
func TestEarlierCopiesAreNotServed(t *testing.T) {
	tbl, task := sharedFile(t)
	store, files := newObjectStore(t)
	b := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil))
	defer b.Release()
	b.Field(0).(*array.Int64Builder).Append(0)
	path := filepath.Join(t.TempDir(), "short.parquet")
	writeParquet(t, path, b.NewRecordBatch())
	short, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.Sum256([]byte(task.File.FilePath() + "\n" + task.DeleteFiles[0].FilePath()))
	store.objects["/bucket/w/"+materializedDir+tbl.Metadata().TableUUID().String()+"/"+hex.EncodeToString(h[:16])+".parquet"] = short

	f, err := newMaterializer(files, "s3://bucket/w/").copy(t.Context(), tbl, tbl.CurrentSnapshot().SnapshotID, task, tbl.Schema())
	if err != nil {
		t.Fatal(err)
	}
	checkCopy(t, files, f)
}

// checkCopy checks that f holds sharedFile's rows but the deleted one.
func checkCopy(t *testing.T, files iceio.IO, f dataFile) {
	t.Helper()
	r, err := files.Open(f.path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close() //nolint:errcheck
	tbl, err := pqarrow.ReadTable(t.Context(), r, parquet.NewReaderProperties(nil), pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Release()
	var got, want []int64
	for _, c := range tbl.Column(0).Data().Chunks() {
		got = append(got, c.(*array.Int64).Int64Values()...)
	}
	for id := range int64(sharedRows) {
		if id != 1 {
			want = append(want, id)
		}
	}
	if !slices.Equal(got, want) || f.count != int64(len(want)) {
		t.Errorf("the copy holds %d rows and says %d, want %d", len(got), f.count, len(want))
	}
}
