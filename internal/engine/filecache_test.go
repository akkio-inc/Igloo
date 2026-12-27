package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duckdb/duckdb-go/v2"

	"github.com/akkio-inc/igloo/internal/prefetch"
)

func TestRestoreReads(t *testing.T) {
	m := manifest{
		Files: []manifestFile{{Path: "s3://b/w/a.parquet", Size: 200 << 20}, {Path: "s3://b/w/b.parquet", Size: 10 << 20}},
		Ranges: [][3]int64{
			{1, 0, 1 << 20},                     // first used: b's head
			{0, 50 << 20, 1 << 20},              // a, far from the rest of a
			{0, 0, 1 << 20},                     // a's head
			{0, 1<<20 + 100, 1 << 20},           // close after a's head: same request
			{1, 9 << 20, 2 << 20},               // past b's end: dropped
			{0, 2<<20 + 200, restoreRequest},    // would make a's head request too long
			{0, 60 << 20, restoreRangeMost + 1}, // too long to read back: left out
		},
	}
	reads := restoreReads(&m, 1<<40)
	type got struct {
		path       string
		start, end int64
		ranges     int
	}
	var out []got
	for _, r := range reads {
		out = append(out, got{r.file.Path, r.start, r.end, len(r.ranges)})
	}
	want := []got{
		{"s3://b/w/b.parquet", 0, 1 << 20, 1},
		{"s3://b/w/a.parquet", 50 << 20, 51 << 20, 1},
		{"s3://b/w/a.parquet", 0, 2<<20 + 100, 2},
		{"s3://b/w/a.parquet", 2<<20 + 200, 2<<20 + 200 + restoreRequest, 1},
	}
	if !slices.Equal(out, want) {
		t.Fatalf("reads\n got %v\nwant %v", out, want)
	}

	// A budget takes ranges in the manifest's order.
	reads = restoreReads(&m, 2<<20)
	if len(reads) != 2 || reads[0].file.Path != "s3://b/w/b.parquet" || reads[1].start != 50<<20 {
		t.Fatalf("with a budget of two ranges: %+v", reads)
	}
}

// countingObject is an object of zeros a restore reads, which counts the
// bytes its reads hold at once, inFlight, and the most they held, most.
type countingObject struct {
	inFlight, most *atomic.Int64
}

func (o countingObject) ReadAt(p []byte, off int64) (int, error) {
	n := o.inFlight.Add(int64(len(p)))
	defer o.inFlight.Add(-int64(len(p)))
	for {
		m := o.most.Load()
		if n <= m || o.most.CompareAndSwap(m, n) {
			break
		}
	}
	time.Sleep(time.Millisecond)
	clear(p)
	return len(p), nil
}
func (countingObject) Close() error { return nil }
func (countingObject) ETag() string { return "" }

// TestRestoreBounds checks that a restore holds at most restoreInFlight bytes
// of requests at once, whatever its ranges, and that a start that ended
// during a restore leaves a mark from which the next start goes on without
// the manifest.
func TestRestoreBounds(t *testing.T) {
	ctx := context.Background()
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer connector.Close() //nolint:errcheck
	c, err := connector.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close() //nolint:errcheck
	// A budget of three quarters of 64 GiB takes every range.
	if _, err := c.(*duckdb.Conn).ExecContext(ctx, "SET memory_limit = '64GiB'", nil); err != nil {
		t.Fatal(err)
	}
	room := restoreRoom
	restoreRoom = func() bool { return true }
	defer func() { restoreRoom = room }()
	dir := t.TempDir()
	var inFlight, most, opened atomic.Int64
	f := &fileCache{path: filepath.Join(dir, fileCacheManifest), first: map[rangeKey]int64{},
		open: func(context.Context, string) (prefetch.Object, error) {
			opened.Add(1)
			return countingObject{inFlight: &inFlight, most: &most}, nil
		}}
	e := &Engine{connector: connector, fileCache: f}
	// 200 ranges of 32 MiB, 6.25 GiB, each a request of its own.
	m := manifest{Files: []manifestFile{{Path: "s3://b/w/big.parquet", Size: 1 << 40}}}
	for i := range 200 {
		m.Ranges = append(m.Ranges, [3]int64{0, int64(i) * 64 << 20, 32 << 20})
	}
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	e.restoreFileCache(ctx, slog.New(slog.DiscardHandler))
	if got := most.Load(); got == 0 || got > restoreInFlight {
		t.Errorf("a restore held %d bytes in flight at most, want some and no more than %d", got, int64(restoreInFlight))
	}
	mark := filepath.Join(dir, fileCacheRestoring)
	if _, err := os.Stat(mark); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a restore that ended left its mark: %v", err)
	}

	// A start that ended during a restore left the mark: the next goes on
	// without the manifest, and deletes both.
	if err := os.WriteFile(mark, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	opened.Store(0)
	e.restoreFileCache(ctx, slog.New(slog.DiscardHandler))
	if n := opened.Load(); n != 0 {
		t.Errorf("a start after one that ended during a restore opened %d files to restore", n)
	}
	for _, p := range []string{f.path, mark} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s is left: %v", filepath.Base(p), err)
		}
	}
}

func TestManifestOrder(t *testing.T) {
	f := &fileCache{first: map[rangeKey]int64{}}
	a := manifestFile{Path: "s3://b/w/a.parquet", Size: 10}
	b := manifestFile{Path: "s3://b/w/b.parquet", Size: 10, Version: []byte(`"e"`)}
	f.number([]cachedRange{{file: b, offset: 4, length: 2}})
	ranges := []cachedRange{{file: a, offset: 0, length: 4}, {file: b, offset: 0, length: 4}, {file: b, offset: 4, length: 2}}
	f.number(ranges)
	m := f.manifestOf(ranges)
	if len(m.Files) != 2 || m.Files[0].Path != b.Path || string(m.Files[0].Version) != `"e"` || m.Files[1].Path != a.Path {
		t.Fatalf("files %+v", m.Files)
	}
	want := [][3]int64{{0, 4, 2}, {1, 0, 4}, {0, 0, 4}}
	if !slices.Equal(m.Ranges, want) {
		t.Fatalf("ranges %v, want %v", m.Ranges, want)
	}
}

func TestReadManifest(t *testing.T) {
	dir := t.TempDir()
	f := &fileCache{path: filepath.Join(dir, fileCacheManifest)}
	if m, err := f.readManifest(); err != nil || len(m.Ranges) != 0 {
		t.Fatalf("no manifest: %+v, %v", m, err)
	}
	if err := os.WriteFile(f.path, []byte(`{"files":[{"path":"s3://b/w/a.parquet","size":10}],"ranges":[[1,0,4]]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := f.readManifest(); err == nil {
		t.Fatal("a range of a file the manifest does not list was read")
	}
	if err := os.WriteFile(f.path, []byte(`{"files":[{"path":"s3://b/w/a.parquet","size":10}],"ranges":[[0,0,4]]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := f.readManifest()
	if err != nil || len(m.Ranges) != 1 || m.Files[0].Path != "s3://b/w/a.parquet" {
		t.Fatalf("read %+v, %v", m, err)
	}
	if err := f.forget(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(f.path); !os.IsNotExist(err) {
		t.Fatalf("the manifest survived forget: %v", err)
	}
}

func TestSameETag(t *testing.T) {
	if !sameETag(`"abc"`, "abc") || !sameETag("abc", `"abc"`) || sameETag("", "") || sameETag(`"abc"`, `"abd"`) {
		t.Fatal("sameETag")
	}
}

// TestExternalFileCacheGivesWay fills DuckDB's external file cache with
// files read from a stand-in for object storage, to most of DuckDB's memory
// limit, and then runs statements that need that memory: one large hash
// table, a single block of 512 MiB, and many groups, many small blocks.
// DuckDB drops the cached ranges for each, as it did for a single block of 2
// GiB with 5.3 of 6 GB cached, alone and beside scans filling it again.
func TestExternalFileCacheGivesWay(t *testing.T) {
	ext := os.Getenv("IGLOO_TEST_EXTENSION_DIR")
	if ext == "" {
		t.Skip("IGLOO_TEST_EXTENSION_DIR not set")
	}
	ctx := context.Background()
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer connector.Close() //nolint:errcheck
	c, err := connector.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close() //nolint:errcheck
	conn := c.(*duckdb.Conn)
	exec := func(q string) error {
		_, err := conn.ExecContext(ctx, q, nil)
		return err
	}
	dir := t.TempDir()
	for i := range 4 {
		f := filepath.Join(dir, fmt.Sprintf("t%d.parquet", i))
		q := fmt.Sprintf("COPY (SELECT range AS a, hash(range) AS b, hash(range + 1) AS c FROM range(%d, %d)) TO %s (FORMAT parquet)",
			i*20_000_000, (i+1)*20_000_000, literal(f))
		if err := exec(q); err != nil {
			t.Fatal(err)
		}
	}
	srv := httptest.NewServer(http.FileServer(http.Dir(dir)))
	defer srv.Close()
	for _, q := range []string{
		"SET extension_directory = " + literal(ext), "LOAD httpfs", "SET threads = 4", "SET memory_limit = '1200MB'",
		"SET enable_external_file_cache = true",
	} {
		if err := exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	cached := func() int64 {
		t.Helper()
		v, err := queryString(ctx, conn, "SELECT coalesce(sum(memory_usage_bytes), 0)::VARCHAR FROM duckdb_memory() WHERE tag = 'EXTERNAL_FILE_CACHE'")
		if err != nil {
			t.Fatal(err)
		}
		n, _ := strconv.ParseInt(v, 10, 64)
		return n
	}
	fill := func() {
		t.Helper()
		for i := range 4 {
			if err := exec(fmt.Sprintf("SELECT sum(a), sum(b), sum(c) FROM read_parquet('%s/t%d.parquet')", srv.URL, i)); err != nil {
				t.Fatal(err)
			}
		}
		if n := cached(); n < 800<<20 {
			t.Fatalf("the cache holds %d MiB, want most of 1,200", n>>20)
		}
	}
	for _, s := range []struct{ name, q string }{
		{"a large hash table", "SELECT count(*) FROM range(25000000) a(i) JOIN range(25000000) b(j) ON i = j"},
		{"many groups", "SELECT count(*) FROM (SELECT i % 10000000 AS k, sum(i) FROM range(30000000) t(i) GROUP BY 1)"},
	} {
		fill()
		if err := exec(s.q); err != nil {
			t.Errorf("%s, beside %d MiB cached: %v", s.name, cached()>>20, err)
		}
	}
}

// rbStore is a DuckDB with the rb extension and a Parquet file at path in a
// stand-in for object storage, which answers a request with what serve holds
// as it arrives, under one ETag, or that there is no such file if that is
// nil, and a GET once onGet, if set, returns.
type rbStore struct {
	eng   *Engine
	conn  *duckdb.Conn
	path  string
	data  []byte
	serve atomic.Pointer[[]byte]
	onGet atomic.Pointer[func()]
}

func newRBStore(t *testing.T) *rbStore {
	t.Helper()
	rb := testRB(t)
	ext := os.Getenv("IGLOO_TEST_EXTENSION_DIR")
	if ext == "" {
		t.Skip("IGLOO_TEST_EXTENSION_DIR not set")
	}
	connector, err := duckdb.NewConnector(unsignedDSN("", []extensionFile{{name: "rb", path: rb}}), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connector.Close() })
	s := &rbStore{eng: &Engine{connector: connector, bitmaps: true}, path: "s3://bucket/t/data/t.parquet"}
	s.conn = s.connect(t)

	local := filepath.Join(t.TempDir(), "t.parquet")
	s.exec(t, "COPY (SELECT range AS a, range * 2 AS b FROM range(300000)) TO "+literal(local)+" (FORMAT parquet, ROW_GROUP_SIZE 50000)")
	if s.data, err = os.ReadFile(local); err != nil {
		t.Fatal(err)
	}
	s.serve.Store(&s.data)
	modified := time.Now().Add(-time.Hour)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data := s.serve.Load()
		if data == nil {
			http.NotFound(w, r)
			return
		}
		if f := s.onGet.Load(); f != nil && r.Method == http.MethodGet {
			(*f)()
		}
		w.Header().Set("ETag", `"1234-5678"`)
		http.ServeContent(w, r, "t.parquet", modified, bytes.NewReader(*data))
	}))
	t.Cleanup(srv.Close)
	for _, q := range []string{
		"SET extension_directory = " + literal(ext), "LOAD httpfs", "LOAD " + literal(rb),
		"SET GLOBAL s3_endpoint = " + literal(strings.TrimPrefix(srv.URL, "http://")), "SET GLOBAL s3_use_ssl = false",
		"SET GLOBAL s3_url_style = 'path'", "SET GLOBAL s3_region = 'us-east-1'", "SET GLOBAL s3_access_key_id = 'x'",
		"SET GLOBAL s3_secret_access_key = 'y'", "SET GLOBAL enable_external_file_cache = true",
	} {
		s.exec(t, q)
	}
	return s
}

func (s *rbStore) connect(t *testing.T) *duckdb.Conn {
	t.Helper()
	c, err := s.eng.connector.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c.(*duckdb.Conn)
}

func (s *rbStore) exec(t *testing.T, q string) {
	t.Helper()
	if _, err := s.conn.ExecContext(context.Background(), q, nil); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

// sum reads the whole file on conn.
func (s *rbStore) sum(conn *duckdb.Conn) (string, error) {
	return queryString(context.Background(), conn, "SELECT (sum(a) + sum(b))::VARCHAR FROM read_parquet("+literal(s.path)+")")
}

// The rb extension lists DuckDB's external file cache and puts ranges back
// into it, where queries read them: a file in a stand-in for object storage
// is read, its ranges listed, the cache emptied and the ranges put back, and
// then the store serves zeros under the same ETag, which DuckDB checks the
// file by, and the query still sees the rows.
func TestRBFileCacheRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := newRBStore(t)
	e, conn, data := s.eng, s.conn, s.data
	want, err := s.sum(conn)
	if err != nil {
		t.Fatal(err)
	}

	ranges, err := e.fileCacheRanges(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var cached int64
	for _, r := range ranges {
		if r.file.Path != s.path || r.file.Size != int64(len(data)) || string(r.file.Version) == "" {
			t.Fatalf("range %+v of a file of %d bytes", r, len(data))
		}
		cached += r.length
	}
	if cached < int64(len(data))/2 {
		t.Fatalf("the query left %d bytes of %d in DuckDB's cache", cached, len(data))
	}

	s.wantEmptied(t)
	for _, r := range ranges {
		status, err := putRange(ctx, conn, &r.file, r.offset, data[r.offset:r.offset+r.length])
		if err != nil || status != putDone {
			t.Fatalf("put %+v: %d, %v", r, status, err)
		}
		if status, err := putRange(ctx, conn, &r.file, r.offset, data[r.offset:r.offset+r.length]); err != nil || status != putSkipped {
			t.Fatalf("put again: %d, %v", status, err)
		}
	}
	// A file DuckDB holds under another version takes nothing.
	other := ranges[0].file
	other.Version = []byte(`"another"`)
	if status, err := putRange(ctx, conn, &other, 0, data[:4]); err != nil || status != putSkipped {
		t.Fatalf("put of another version: %d, %v", status, err)
	}
	// Nor does a range past the file's end.
	if status, err := putRange(ctx, conn, &ranges[0].file, int64(len(data))-2, data[:4]); err != nil || status != putSkipped {
		t.Fatalf("put past the end: %d, %v", status, err)
	}

	zeros := make([]byte, len(data))
	s.serve.Store(&zeros)
	if got, err := s.sum(conn); err != nil || got != want {
		t.Fatalf("read %s from the cache, %v, want %s", got, err, want)
	}
}

// wantEmptied empties DuckDB's cache of file contents, as EmptyCache does,
// and checks that it neither lists a range nor holds memory after.
func (s *rbStore) wantEmptied(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	if err := s.eng.dropFileCache(ctx, s.conn); err != nil {
		t.Fatal(err)
	}
	s.wantEmpty(t)
}

func (s *rbStore) wantEmpty(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	if left, err := s.eng.fileCacheRanges(ctx); err != nil || len(left) != 0 {
		t.Errorf("the emptied cache lists %d ranges, %v", len(left), err)
	}
	if n, err := s.eng.fileCacheMemory(ctx); err != nil || n != 0 {
		t.Errorf("the emptied cache holds %d bytes, %v", n, err)
	}
}

// TestDropFileCacheUnderRead empties DuckDB's cache of file contents while a
// statement waits for a range of a file. The statement still reads its rows,
// and nothing it waited for or read after is in the cache or in memory once
// it ends: not with the file deleted meanwhile, as an erasure request does,
// and not when that range was the file's first, so that the cache had the
// file but no range of it to list.
func TestDropFileCacheUnderRead(t *testing.T) {
	s := newRBStore(t)
	want, err := s.sum(s.conn)
	if err != nil {
		t.Fatal(err)
	}
	reader := s.connect(t)
	for _, c := range []struct {
		name    string
		read    int64
		deleted bool
	}{
		{"the first range of a file deleted", 1, true},
		{"a later range of a file deleted", 4, true},
		{"a later range", 4, false},
	} {
		s.serve.Store(&s.data)
		s.wantEmptied(t)
		var gets atomic.Int64
		held, release := make(chan struct{}), make(chan struct{})
		hold := func() {
			if gets.Add(1) == c.read {
				close(held)
				<-release
			}
		}
		s.onGet.Store(&hold)
		type result struct {
			sum string
			err error
		}
		done := make(chan result, 1)
		go func() {
			sum, err := s.sum(reader)
			done <- result{sum, err}
		}()
		select {
		case <-held:
		case r := <-done:
			t.Fatalf("%s: the statement ended after %d reads: %s, %v", c.name, gets.Load(), r.sum, r.err)
		}
		if c.deleted {
			s.serve.Store(nil)
		}
		err := s.eng.dropFileCache(context.Background(), s.conn)
		close(release)
		r := <-done
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		// Without its file a statement may fail, but not read other rows.
		if r.err == nil && r.sum != want || r.err != nil && !c.deleted {
			t.Errorf("%s: read %s, %v, want %s", c.name, r.sum, r.err, want)
		}
		s.onGet.Store(nil)
		s.wantEmpty(t)
	}
}
