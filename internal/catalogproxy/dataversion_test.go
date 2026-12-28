package catalogproxy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestLocationScanner(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{`{"metadata-location": "s3://w/t/metadata/1.json", "metadata": {"format-version": 2}}`, "s3://w/t/metadata/1.json"},
		// Only the top level's key counts, after values that nest or hold
		// quotes and colons.
		{`{"metadata": {"properties": {"metadata-location": "nested"}}, "config": {"a": "x\":y"}, "metadata-location": "top"}`, "top"},
		{`{"metadata": {"refs": [{"metadata-location": "x"}]}, "metadata-location":"s3://b"}`, "s3://b"},
		// A location it cannot read as it stands, or none.
		{`{"metadata-location": "a\/b"}`, ""},
		{`{"metadata-location": null, "metadata": {}}`, ""},
		{`{"metadata": {}}`, ""},
		{`[{"metadata-location": "x"}]`, ""},
		{`{"metadata-location": "` + strings.Repeat("x", maxLocation+1) + `"}`, ""},
	} {
		// Every split of the answer into two writes reads the same.
		for i := 0; i <= len(c.in); i += 1 + len(c.in)/40 {
			s := &locationScanner{}
			s.Write([]byte(c.in[:i]))
			s.Write([]byte(c.in[i:]))
			if s.location != c.want {
				t.Errorf("%.60s split at %d: %q, want %q", c.in, i, s.location, c.want)
				break
			}
		}
	}
}

// TestDataVersion checks that the data version goes up with each change
// and with each load that finds a table elsewhere than the last load did,
// or that it cannot read, and not otherwise.
func TestDataVersion(t *testing.T) {
	var location atomic.Pointer[string]
	var gzipped atomic.Bool
	loc := func(s string) { location.Store(&s) }
	loc("s3://w/carts/metadata/1.json")
	catalog := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if !strings.HasSuffix(r.URL.Path, "/namespaces/sales/tables/carts") {
			http.NotFound(w, r)
			return
		}
		if r.Method == http.MethodPost {
			_, _ = io.Copy(io.Discard, r.Body)
		}
		if gzipped.Load() {
			w.Header().Set("Content-Encoding", "gzip")
		}
		_, _ = w.Write([]byte(`{"metadata-location": "` + *location.Load() + `", "metadata": {"format-version": 2}}`))
	}))
	t.Cleanup(catalog.Close)
	p, err := New(Options{Catalog: catalog.URL + "/catalog"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	send := func(method string) {
		t.Helper()
		req, _ := http.NewRequest(method, p.URL()+"/v1/w/namespaces/sales/tables/carts", strings.NewReader(`{"updates": []}`))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: %d", method, resp.StatusCode)
		}
	}
	step := func(what string, do func(), up bool) {
		t.Helper()
		before := p.DataVersion()
		do()
		if after := p.DataVersion(); (after > before) != up {
			t.Errorf("%s: data version %d, then %d", what, before, after)
		}
	}
	step("the first load", func() { send(http.MethodGet) }, false)
	step("a load at the same location", func() { send(http.MethodGet) }, false)
	step("a load at another location", func() { loc("s3://w/carts/metadata/2.json"); send(http.MethodGet) }, true)
	step("a load at that location again", func() { send(http.MethodGet) }, false)
	step("a commit", func() { send(http.MethodPost) }, true)
	step("a load it cannot read", func() { gzipped.Store(true); send(http.MethodGet) }, true)
	gzipped.Store(false)
	send(http.MethodGet)
	step("Invalidate", p.Invalidate, true)
}

// TestTablesVersion checks that a table's version, as of its loads and by its
// name, changes with changes to
// it, however they reach the catalog, and with loads that find it
// elsewhere, and not with changes to other tables or scans' metrics;
// changes the proxy cannot tell the tables of change every table's.
func TestTablesVersion(t *testing.T) {
	catalog := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"metadata-location": "s3://w/` + r.URL.Path + `/metadata/1.json", "metadata": {"format-version": 2}}`))
	}))
	t.Cleanup(catalog.Close)
	p, err := New(Options{Catalog: catalog.URL + "/catalog"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	send := func(method, path, body string) {
		t.Helper()
		req, _ := http.NewRequest(method, p.URL()+"/v1/w/"+path, strings.NewReader(body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	record := p.RecordLoads(1)
	send(http.MethodGet, "namespaces/sales/tables/carts", "")
	carts := record()
	if len(carts) != 1 {
		t.Fatalf("loads: %v", carts)
	}
	step := func(what string, do func(), up bool) {
		t.Helper()
		before, one := p.TablesVersion(carts), p.TableVersion("sales", "carts")
		do()
		if after := p.TablesVersion(carts); (after != before) != up {
			t.Errorf("%s: carts's version %d, then %d", what, before, after)
		}
		if after := p.TableVersion("sales", "carts"); (after != one) != up {
			t.Errorf("%s: carts's own version %d, then %d", what, one, after)
		}
	}
	step("a commit to another table", func() { send(http.MethodPost, "namespaces/sales/tables/orders", `{"updates": []}`) }, false)
	step("a scan's metrics", func() { send(http.MethodPost, "namespaces/sales/tables/carts/metrics", `{}`) }, false)
	step("a table made", func() { send(http.MethodPost, "namespaces/sales/tables", `{"name": "returns"}`) }, false)
	step("a commit", func() { send(http.MethodPost, "namespaces/sales/tables/carts", `{"updates": []}`) }, true)
	step("a commit of a transaction", func() {
		send(http.MethodPost, "transactions/commit", `{"table-changes": [{"identifier": {"namespace": ["Sales"], "name": "Carts"}}]}`)
	}, true)
	step("a transaction of another table", func() {
		send(http.MethodPost, "transactions/commit", `{"table-changes": [{"identifier": {"namespace": ["sales"], "name": "orders"}}]}`)
	}, false)
	step("a rename", func() {
		send(http.MethodPost, "tables/rename", `{"source": {"namespace": ["sales"], "name": "carts"}, "destination": {"namespace": ["sales"], "name": "old_carts"}}`)
	}, true)
	step("a drop", func() { send(http.MethodDelete, "namespaces/sales/tables/carts", "") }, true)
	step("a namespace made", func() { send(http.MethodPost, "namespaces", `{"namespace": ["staging"]}`) }, false)
	step("a namespace's properties", func() { send(http.MethodPost, "namespaces/sales/properties", `{"updates": {}}`) }, false)
	step("a namespace dropped", func() { send(http.MethodDelete, "namespaces/staging", "") }, false)
	step("a view", func() { send(http.MethodPost, "namespaces/sales/views", `{"name": "v"}`) }, true)
	step("Invalidate", p.Invalidate, true)
}

// TestOnTablesChanged checks that the proxy tells of the tables each change
// commits to, makes, renames or drops, as the change names them, before the
// change's answer goes out, and of none for loads, scans' metrics, changes
// to namespaces and changes whose tables it cannot tell.
func TestOnTablesChanged(t *testing.T) {
	catalog := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"metadata-location": "s3://w/` + r.URL.Path + `/metadata/1.json", "metadata": {"format-version": 2}}`))
	}))
	t.Cleanup(catalog.Close)
	p, err := New(Options{Catalog: catalog.URL + "/catalog"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	var mu sync.Mutex
	var told []string
	p.OnTablesChanged(func(tables []Table) {
		mu.Lock()
		defer mu.Unlock()
		for _, tb := range tables {
			told = append(told, strings.Join(tb.Namespace, ".")+"."+tb.Name)
		}
	})
	for _, c := range []struct {
		what, method, path, body string
		want                     []string
	}{
		{"a load", http.MethodGet, "namespaces/sales/tables/carts", "", nil},
		{"a scan's metrics", http.MethodPost, "namespaces/sales/tables/carts/metrics", `{}`, nil},
		{"a commit", http.MethodPost, "namespaces/sales/tables/Carts", `{"updates": []}`, []string{"sales.Carts"}},
		{"a table made", http.MethodPost, "namespaces/sales/tables", `{"name": "Returns"}`, []string{"sales.Returns"}},
		{"a commit of a transaction", http.MethodPost, "transactions/commit",
			`{"table-changes": [{"identifier": {"namespace": ["sales"], "name": "carts"}}, {"identifier": {"namespace": ["a", "b"], "name": "c"}}]}`,
			[]string{"sales.carts", "a.b.c"}},
		{"a rename", http.MethodPost, "tables/rename",
			`{"source": {"namespace": ["sales"], "name": "carts"}, "destination": {"namespace": ["sales"], "name": "old_carts"}}`,
			[]string{"sales.carts", "sales.old_carts"}},
		{"a drop", http.MethodDelete, "namespaces/sales/tables/old_carts", "", []string{"sales.old_carts"}},
		{"a namespace made", http.MethodPost, "namespaces", `{"namespace": ["staging"]}`, nil},
		{"a view", http.MethodPost, "namespaces/sales/views", `{"name": "v"}`, nil},
	} {
		mu.Lock()
		told = nil
		mu.Unlock()
		req, _ := http.NewRequest(c.method, p.URL()+"/v1/w/"+c.path, strings.NewReader(c.body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		mu.Lock()
		if !slices.Equal(told, c.want) {
			t.Errorf("%s: told of %q, want %q", c.what, told, c.want)
		}
		mu.Unlock()
	}
}

// TestRecordLoads checks whose statements a load is recorded for: its own
// connection's, and everyone's when nothing is known of the connection, so
// that no table a statement reads is missed; and that the catalog is not told
// the connection, nor is a load noted only once DuckDB has its answer.
func TestRecordLoads(t *testing.T) {
	var p *Proxy
	var noted func() int
	catalog := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h := r.Header.Get(connHeader); h != "" {
			t.Errorf("%s reached the catalog with connection %s", r.URL.Path, h)
		}
		if r.Header.Get("X-Iceberg-Access-Delegation") != "vended-credentials" {
			t.Errorf("%s reached the catalog without its other headers", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"metadata-location": "s3://w/1.json"}`))
	}))
	t.Cleanup(catalog.Close)
	p, err := New(Options{Catalog: catalog.URL + "/catalog"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	load := func(table, conn string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, p.URL()+"/v1/w/namespaces/sales/tables/"+table, nil)
		req.Header.Set("X-Iceberg-Access-Delegation", "vended-credentials")
		if conn != "" {
			req.Header.Set(connHeader, conn)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close() //nolint:errcheck
		// Its headers are here, and its body may still be on its way.
		if noted != nil && noted() == 0 {
			t.Errorf("%s was answered before it was noted", table)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
	}
	tables := func(loads []Load) string {
		var out []string
		for _, l := range loads {
			out = append(out, strings.TrimPrefix(l.Table(), "sales."))
		}
		slices.Sort(out)
		return strings.Join(out, " ")
	}

	p.OwnLoads(1, 1)
	second := p.OwnLoads(2, 2)
	p.OwnLoads(3, 1)
	p.OwnLoads(4, 0)
	one, two := p.RecordLoads(1), p.RecordLoads(2)
	load("own1", "1")
	load("own2", "2")
	load("for1", "3")
	load("nobodys", "4")
	load("unknown", "5")
	load("unsaid", "")
	load("garbled", "one")
	loads := one()
	if got, want := tables(loads), "for1 garbled own1 unknown unsaid"; got != want {
		t.Errorf("the first connection's loads: %s, want %s", got, want)
	}
	if got, want := tables(two()), "garbled own2 unknown unsaid"; got != want {
		t.Errorf("the second connection's loads: %s, want %s", got, want)
	}
	// Loaded again as they were, but for the connection.
	if err := p.Reload(t.Context(), loads); err != nil {
		t.Error(err)
	}

	// A connection's loads are its own only until it says otherwise.
	second()
	one = p.RecordLoads(1)
	load("own2", "2")
	if got := tables(one()); got != "own2" {
		t.Errorf("a load on a connection no longer known: %q", got)
	}

	done := p.RecordLoads(1)
	noted = func() int {
		p.data.mu.Lock()
		defer p.data.mu.Unlock()
		r := p.data.recorders[0]
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.loads)
	}
	load("own1", "1")
	done()
}
