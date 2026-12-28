package pgwire

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/akkio-inc/igloo/internal/icebergtest"
)

// objectStore stands in for S3, as far as DuckDB writes tables to it and reads
// them: objects by path, each with an ETag of its own.
type objectStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	parts   map[string]map[string][]byte
}

func (s *objectStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key, q := r.URL.Path, r.URL.Query()
	switch {
	case r.Method == http.MethodPost && q.Has("uploads"):
		s.parts[key] = map[string][]byte{}
		fmt.Fprint(w, "<InitiateMultipartUploadResult><UploadId>one</UploadId></InitiateMultipartUploadResult>")
	case r.Method == http.MethodPut && q.Has("partNumber"):
		s.parts[key][fmt.Sprintf("%05s", q.Get("partNumber"))] = body
		w.Header().Set("ETag", `"part"`)
	case r.Method == http.MethodPost && q.Has("uploadId"):
		numbers := make([]string, 0, len(s.parts[key]))
		for n := range s.parts[key] {
			numbers = append(numbers, n)
		}
		slices.Sort(numbers)
		var whole []byte
		for _, n := range numbers {
			whole = append(whole, s.parts[key][n]...)
		}
		s.objects[key] = whole
		fmt.Fprint(w, `<CompleteMultipartUploadResult><ETag>"whole"</ETag></CompleteMultipartUploadResult>`)
	case r.Method == http.MethodPut:
		s.objects[key] = body
		w.Header().Set("ETag", `"whole"`)
	case r.Method == http.MethodGet || r.Method == http.MethodHead:
		object, ok := s.objects[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("ETag", fmt.Sprintf(`"%d-%s"`, len(object), key[strings.LastIndex(key, "/")+1:]))
		http.ServeContent(w, r, "object.bin", time.Unix(1e9, 0), bytes.NewReader(object))
	default:
		http.Error(w, "unexpected "+r.Method+" "+r.URL.String(), http.StatusNotImplemented)
	}
}

// onObjectStore has vc keep its tables in a stand-in for S3.
func onObjectStore(t *testing.T, vc *viewCatalog) {
	t.Helper()
	srv := httptest.NewServer(&objectStore{objects: map[string][]byte{}, parts: map[string]map[string][]byte{}})
	t.Cleanup(srv.Close)
	vc.cfg.Storage.Location = "s3://bucket/warehouse"
	vc.cfg.Storage.S3.Endpoint = strings.TrimPrefix(srv.URL, "http://")
	vc.fake = icebergtest.NewCatalog(vc.cfg.Storage.Location)
	t.Cleanup(vc.fake.Close)
	vc.cfg.Catalog.URI = vc.fake.URL
}

// TestDecodedCopiesLeaveMemory checks that a try to copy a file leaves what
// DuckDB holds of it in memory: queries would have to fetch that again.
func TestDecodedCopiesLeaveMemory(t *testing.T) {
	t.Parallel()
	vc := newViewCatalog(t)
	vc.cfg.Cache.Dir = t.TempDir()
	onObjectStore(t, vc)
	r := decodedReplica(t, vc, 400<<10)
	admin := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, admin, "CREATE TABLE lake.public.held AS SELECT (hash(i) >> 1)::BIGINT AS h FROM range(1000000) r(i)")
	const query = "SELECT bit_xor(h) FROM lake.public.held"
	held := func() uint64 {
		return engineValue(t, r.eng, "SELECT coalesce(sum(nr_bytes), 0)::UBIGINT FROM duckdb_external_file_cache() WHERE path LIKE '%.parquet'")
	}
	mustExec(t, admin, query)
	before := held()
	mustExec(t, admin, query)
	for deadline := time.Now().Add(20 * time.Second); wantedOf(t, r.eng, 1<<40) == 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no try to copy the file: %+v", decodedStats(t, r.eng))
		}
	}
	if after := held(); before < 8000000 || after < before {
		t.Errorf("DuckDB held %d bytes of the file, and %d after a try to copy it", before, after)
	}
}
