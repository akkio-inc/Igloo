package ddl

import (
	"context"
	"database/sql/driver"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akkio-inc/igloo/internal/catalog"
	"github.com/akkio-inc/igloo/internal/config"
	"github.com/akkio-inc/igloo/internal/engine"
	"github.com/akkio-inc/igloo/internal/icebergtest"
)

func TestViewDDLRejectsInvalidNames(t *testing.T) {
	// An uninitialized manager makes a premature catalog or DuckDB call fail the test.
	var mgr Manager
	for _, invalid := range []string{"a+b", "a\x00b", "a\nb", "a\x1fb", "a\x7fb"} {
		t.Run(strconv.Quote(invalid), func(t *testing.T) {
			check := func(op string, err error) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), strconv.Quote(invalid)) || !strings.Contains(err.Error(), "'+' or ASCII control characters") {
					t.Errorf("%s: expected a name error for %q, got %v", op, invalid, err)
				}
			}
			check("create view", mgr.CreateView(t.Context(), nil, "public", invalid, nil, "SELECT 1", false))
			check("rename view", mgr.RenameView(t.Context(), "public", "old", invalid))
			check("create in schema", mgr.CreateView(t.Context(), nil, invalid, "v", nil, "SELECT 1", false))
			check("rename in schema", mgr.RenameView(t.Context(), invalid, "old", "v"))
		})
	}
	if err := validateViewName("sales data", "résumé~"); err != nil {
		t.Fatalf("valid quoted identifiers: %v", err)
	}
}

func openTestManager(t *testing.T) (*icebergtest.Catalog, *catalog.Client, *engine.Engine, *Manager) {
	t.Helper()
	ext := os.Getenv("IGLOO_TEST_EXTENSION_DIR")
	if ext == "" {
		t.Skip("IGLOO_TEST_EXTENSION_DIR not set")
	}
	ctx := context.Background()
	dir := t.TempDir()
	fake := icebergtest.NewCatalog(dir)
	t.Cleanup(fake.Close)
	cfg := config.Config{
		Catalog: config.Catalog{URI: fake.URL, Warehouse: "test", Name: "lake", Schema: "public"},
		Storage: config.Storage{Location: dir, S3: config.S3{
			Region: "us-east-1", URLStyle: "path", AccessKeyID: "unused", SecretAccessKey: "unused",
		}},
		DuckDB: config.DuckDB{ExtensionDir: ext, TempDir: t.TempDir()},
	}
	log := slog.New(slog.DiscardHandler)
	eng, err := engine.Open(ctx, cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	cat, err := catalog.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := New(ctx, cat, eng, log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	return fake, cat, eng, mgr
}

// TestPollDoesNotHoldCatalogLockDuringFetch verifies that ddl.Manager.poll (and
// Manager.Run) fetches catalog views before acquiring the exclusive CatalogLock,
// skips acquiring CatalogLock altogether when nothing changed, and only holds
// CatalogLock when applying local DuckDB view changes.
func TestPollDoesNotHoldCatalogLockDuringFetch(t *testing.T) {
	fake, cat, eng, mgr := openTestManager(t)
	ctx := context.Background()

	// 1. No-op poll: hold CatalogShare across the entire poll to prove
	// CatalogLock is never taken when views have not changed.
	var listCalls atomic.Int32
	fake.HoldViewLists(func(string) {
		listCalls.Add(1)
		if held := eng.CatalogLockedFor(); held > 0 {
			t.Errorf("CatalogLock held for %v during DuckDBViews fetch", held)
		}
	})
	releaseShare := eng.CatalogShare()
	done := make(chan error, 1)
	go func() {
		changed, err := mgr.poll(ctx)
		if err == nil && changed {
			t.Errorf("expected unchanged no-op poll")
		}
		done <- err
	}()
	select {
	case err := <-done:
		releaseShare()
		if err != nil {
			t.Fatalf("no-op poll failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		releaseShare()
		t.Fatal("no-op poll blocked waiting for CatalogLock")
	}
	if listCalls.Load() == 0 {
		t.Fatal("expected catalog view list request during poll")
	}

	// 2. Poll when a view was added externally: DuckDBViews must run without
	// holding CatalogLock (so CatalogShare succeeds inside the list hook), then
	// poll acquires CatalogLock to create the local view.
	if err := cat.PutView(ctx, catalog.View{
		Schema:  "public",
		Name:    "v_poll",
		SQL:     "SELECT 42 AS n",
		Columns: []catalog.Column{{Name: "n", Type: "INTEGER"}},
	}, false); err != nil {
		t.Fatalf("PutView: %v", err)
	}
	var checkedShare atomic.Bool
	fake.HoldViewLists(func(string) {
		if held := eng.CatalogLockedFor(); held > 0 {
			t.Errorf("CatalogLock held for %v during DuckDBViews fetch", held)
		}
		// Taking CatalogShare would deadlock if CatalogLock were already held
		// by this goroutine.
		rel := eng.CatalogShare()
		rel()
		checkedShare.Store(true)
	})
	changed, err := mgr.poll(ctx)
	if err != nil {
		t.Fatalf("poll after CreateView: %v", err)
	}
	if !changed {
		t.Fatal("expected poll to report changed=true for new view")
	}
	if !checkedShare.Load() {
		t.Fatal("view list hook did not run")
	}
	if !mgr.IsView("public", "v_poll") {
		t.Fatal("expected v_poll to be synced locally")
	}

	// 3. Background Run loop also polls without holding CatalogLock during fetch.
	origInterval := syncInterval
	syncInterval = 20 * time.Millisecond
	t.Cleanup(func() { syncInterval = origInterval })

	if err := cat.PutView(ctx, catalog.View{
		Schema:  "public",
		Name:    "v_run",
		SQL:     "SELECT 99 AS n",
		Columns: []catalog.Column{{Name: "n", Type: "INTEGER"}},
	}, false); err != nil {
		t.Fatalf("PutView v_run: %v", err)
	}
	var runFetchedUnlocked atomic.Bool
	fake.HoldViewLists(func(string) {
		if held := eng.CatalogLockedFor(); held > 0 {
			t.Errorf("Run held CatalogLock for %v during DuckDBViews fetch", held)
		}
		rel := eng.CatalogShare()
		rel()
		runFetchedUnlocked.Store(true)
	})
	runCtx, cancel := context.WithCancel(ctx)
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		mgr.Run(runCtx)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for !mgr.IsView("public", "v_run") {
		if time.Now().After(deadline) {
			cancel()
			<-runDone
			t.Fatal("timed out waiting for Run to sync v_run")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-runDone
	if !runFetchedUnlocked.Load() {
		t.Fatal("Run did not execute view list check")
	}
}

func TestViewWriteRacingReplacement(t *testing.T) {
	fake, other, _, mgr := openTestManager(t)
	dest, err := url.Parse(fake.URL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(dest)
	var written atomic.Bool
	proxy.ModifyResponse = func(resp *http.Response) error {
		if strings.HasSuffix(resp.Request.URL.Path, "/v1/config") {
			// Keep the catalog's advertised endpoint behind the barrier.
			b, err := io.ReadAll(resp.Body)
			if err != nil {
				return err
			}
			_ = resp.Body.Close()
			config := strings.ReplaceAll(string(b), fake.URL, "http://"+resp.Request.Host)
			resp.Body = io.NopCloser(strings.NewReader(config))
			resp.ContentLength = int64(len(config))
			resp.Header.Del("Content-Length")
		}
		if resp.Request.Method == http.MethodPost && strings.Contains(resp.Request.URL.Path, "/views") && resp.StatusCode < 300 {
			written.Store(true)
		}
		return nil
	}
	ctx := t.Context()
	next := catalog.View{Schema: "public", Name: "race", SQL: "SELECT 2 AS x", Columns: []catalog.Column{{Name: "b", Type: "INTEGER"}}}
	// Delay the writer's reload until another replica has committed.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/views/race") && written.CompareAndSwap(true, false) {
			if err := other.PutView(ctx, next, true); err != nil {
				t.Error(err)
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	defer server.Close()
	mgr.cat, err = catalog.Open(ctx, config.Config{Catalog: config.Catalog{URI: server.URL, Warehouse: "test", Name: "lake", Schema: "public"}})
	if err != nil {
		t.Fatal(err)
	}
	check := func(name string, value int32) {
		t.Helper()
		if _, err := mgr.PollViews(ctx); err != nil {
			t.Fatal(err)
		}
		rows, err := mgr.conn.QueryContext(ctx, "SELECT "+name+" FROM "+mgr.localName("public", "race"), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		dest := make([]driver.Value, 1)
		if err := rows.Next(dest); err != nil || dest[0] != value {
			t.Fatal(dest, err)
		}
	}
	if err := mgr.CreateView(ctx, mgr.conn, "public", "race", nil, "SELECT 1 AS a", false); err != nil {
		t.Fatal(err)
	}
	check("b", 2)
	next = catalog.View{Schema: "public", Name: "race", SQL: "SELECT 3 AS x", Columns: []catalog.Column{{Name: "c", Type: "INTEGER"}}}
	comment := "column"
	if err := mgr.Comment(ctx, CommentTarget{Kind: "COLUMN", Schema: "public", Name: "race", Column: "b", Text: &comment}); err != nil {
		t.Fatal(err)
	}
	check("c", 3)
}
