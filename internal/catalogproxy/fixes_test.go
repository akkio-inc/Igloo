package catalogproxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	iceio "github.com/apache/iceberg-go/io"

	"github.com/akkio-inc/igloo/internal/icebergtest"
)

// TestAuthorizationForwardedAndCached checks that Proxy.get forwards the
// caller's Authorization header (used by location, landed, discard, takeCommit)
// and that Proxy caches the latest observed Authorization header for background
// calls such as NamespaceExists.
func TestAuthorizationForwardedAndCached(t *testing.T) {
	dir := t.TempDir()
	fake := icebergtest.NewCatalog(dir)
	t.Cleanup(fake.Close)
	faults, err := icebergtest.NewFaults(fake.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(faults.Close)

	target, err := url.Parse(faults.URL)
	if err != nil {
		t.Fatal(err)
	}
	basePath := target.Path
	target.Path = ""
	rev := httputil.NewSingleHostReverseProxy(target)

	var (
		mu        sync.Mutex
		wantToken = "Bearer tok-1"
		seenGet   []string
		unauthed  int
	)
	authGate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		expected := wantToken
		got := r.Header.Get("Authorization")
		if got != expected {
			unauthed++
			mu.Unlock()
			writeError(w, http.StatusUnauthorized, "NotAuthorizedException", "missing or wrong token")
			return
		}
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			seenGet = append(seenGet, r.Method+" "+r.URL.Path+" "+got)
		}
		mu.Unlock()
		rev.ServeHTTP(w, r)
	}))
	t.Cleanup(authGate.Close)

	p, err := New(Options{
		Catalog:        authGate.URL + basePath,
		Files:          func(ctx context.Context) (iceio.IO, error) { return iceio.LoadFS(ctx, nil, dir) },
		AttemptTimeout: 5 * time.Second,
		Patience:       15 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	g := &testGuard{}
	p.SetGuard(g)

	do := func(token, method, path, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, p.URL()+"/v1/"+icebergtest.Prefix+"/"+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close() //nolint:errcheck
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	if code, body := do("Bearer tok-1", http.MethodPost, "namespaces", `{"namespace": ["public"]}`); code != http.StatusOK {
		t.Fatalf("create namespace: %d %s", code, body)
	}
	code, body := do("Bearer tok-1", http.MethodPost, "namespaces/public/tables", `{"name": "t", "schema":
		{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "n", "required": false, "type": "int"}]}}`)
	if code != http.StatusOK {
		t.Fatalf("create table: %d %s", code, body)
	}
	var loaded struct {
		Metadata struct {
			Location string `json:"location"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal([]byte(body), &loaded); err != nil {
		t.Fatal(err)
	}
	location := loaded.Metadata.Location

	// 1. Background NamespaceExists uses the cached Authorization header.
	if exists, ok := p.NamespaceExists(context.Background(), []string{"public"}); !ok || !exists {
		t.Fatalf("NamespaceExists with cached tok-1: exists=%v ok=%v", exists, ok)
	}

	// Rotate token: a new request updates the cached Authorization header.
	mu.Lock()
	wantToken = "Bearer tok-2"
	mu.Unlock()
	if code, body := do("Bearer tok-2", http.MethodGet, "namespaces/public/tables/t", ""); code != http.StatusOK {
		t.Fatalf("load with tok-2: %d %s", code, body)
	}
	if exists, ok := p.NamespaceExists(context.Background(), []string{"public"}); !ok || !exists {
		t.Fatalf("NamespaceExists after token refresh: exists=%v ok=%v", exists, ok)
	}

	// 2. landed(): FailAfterApply without idempotency keys forces p.landed -> p.get with Authorization.
	fake.IgnoreIdempotencyKeys()
	faults.Arm(icebergtest.FailAfterApply)
	nowMs := time.Now().UnixMilli() + 1000
	commitBody := fmt.Sprintf(`{"requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null}],
		"updates": [
			{"action": "add-snapshot", "snapshot": {"snapshot-id": 501, "sequence-number": 1, "timestamp-ms": %d,
				"manifest-list": "%s/metadata/snap-501.avro", "summary": {"operation": "append"}, "schema-id": 0}},
			{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 501}]}`, nowMs, location)
	if code, body := do("Bearer tok-2", http.MethodPost, "namespaces/public/tables/t", commitBody); code != http.StatusOK {
		t.Fatalf("landed recovery with auth: %d %s", code, body)
	}

	// 3. discard(): a refused commit whose snapshot did not land triggers p.discard -> p.get with Authorization.
	conflictBody := fmt.Sprintf(`{"requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null}],
		"updates": [
			{"action": "add-snapshot", "snapshot": {"snapshot-id": 502, "sequence-number": 1, "timestamp-ms": %d,
				"manifest-list": "%s/metadata/snap-502.avro", "summary": {"operation": "append"}, "schema-id": 0}},
			{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 502}]}`, nowMs+1, location)
	if code, _ := do("Bearer tok-2", http.MethodPost, "namespaces/public/tables/t", conflictBody); code != http.StatusConflict {
		t.Fatalf("expected 409 conflict, got %d", code)
	}

	// 4. takeCommit(): a held single-table commit calls p.get with Authorization.
	hold := p.HoldCommit([]string{"public"}, "t", location+"/refresh")
	hold.Arm(7)
	heldBody := fmt.Sprintf(`{"requirements": [], "updates": [
		{"action": "add-snapshot", "snapshot": {"snapshot-id": 503, "sequence-number": 2, "timestamp-ms": %d,
			"manifest-list": "%s/metadata/snap-503.avro", "summary": {"operation": "append", "added-records": "7"}, "schema-id": 0}},
		{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 503}]}`, nowMs+2, location)
	if code, body := do("Bearer tok-2", http.MethodPost, "namespaces/public/tables/t", heldBody); code != http.StatusOK || !strings.Contains(body, `"metadata-location"`) {
		t.Fatalf("takeCommit with auth: %d %s", code, body)
	}
	hold.Release()

	// 5. location(): Guard drop calls p.location -> p.get with Authorization and populates Change.Location.
	if code, body := do("Bearer tok-2", http.MethodDelete, "namespaces/public/tables/t", ""); code != http.StatusNoContent {
		t.Fatalf("drop with auth: %d %s", code, body)
	}
	if last := g.last(); last.Op != OpDrop || last.Location != location {
		t.Errorf("drop guard change = %+v, want Location %q", last, location)
	}

	mu.Lock()
	defer mu.Unlock()
	if unauthed != 0 {
		t.Errorf("catalog saw %d unauthenticated requests; every proxy GET/HEAD must forward Authorization", unauthed)
	}
}

// TestPrefixlessPathsAndGuardFailClosed checks optional warehouse prefixes
// across guard, commitPath, and namespaces, and ensures Guard fails closed on
// unrecognized mutating paths while permitting known safe endpoints.
func TestPrefixlessPathsAndGuardFailClosed(t *testing.T) {
	var (
		mu      sync.Mutex
		reached []string
	)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		reached = append(reached, r.Method+" "+r.URL.Path)
		mu.Unlock()
		switch {
		case r.Method == http.MethodHead && strings.HasSuffix(r.URL.Path, "/namespaces/public"):
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodHead && strings.HasSuffix(r.URL.Path, "/namespaces/namespaces"):
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"metadata-location": "s3://b/m.json", "metadata": {"location": "s3://b/t", "snapshots": []}}`))
		}
	}))
	t.Cleanup(upstream.Close)

	p, err := New(Options{Catalog: upstream.URL, AttemptTimeout: 5 * time.Second, Patience: 15 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	g := &testGuard{}
	p.SetGuard(g)

	do := func(method, rest, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, p.URL()+"/"+rest, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close() //nolint:errcheck
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	// Prefixless namespace check, HideNamespace, and NamespaceExists (including a namespace literally named "namespaces").
	if code, _ := do(http.MethodHead, "v1/namespaces/public", ""); code != http.StatusNoContent {
		t.Fatalf("HEAD v1/namespaces/public: %d", code)
	}
	if exists, ok := p.NamespaceExists(context.Background(), []string{"public"}); !ok || !exists {
		t.Fatalf("prefixless NamespaceExists(public): exists=%v ok=%v", exists, ok)
	}
	if code, _ := do(http.MethodHead, "v1/namespaces/namespaces", ""); code != http.StatusNoContent {
		t.Fatalf("HEAD v1/namespaces/namespaces: %d", code)
	}
	if exists, ok := p.NamespaceExists(context.Background(), []string{"namespaces"}); !ok || !exists {
		t.Fatalf("prefixless NamespaceExists(namespaces): exists=%v ok=%v", exists, ok)
	}
	p.HideNamespace([]string{"public"})
	if code, _ := do(http.MethodHead, "v1/namespaces/public", ""); code != http.StatusNotFound {
		t.Fatalf("prefixless HideNamespace: %d, want 404", code)
	}

	// Prefixless Guard checks for create, commit, transaction commit, rename, register, drop table, drop namespace.
	if code, body := do(http.MethodPost, "v1/namespaces/public/tables", `{"name": "t"}`); code != http.StatusOK {
		t.Fatalf("prefixless create: %d %s", code, body)
	}
	if c := g.last(); c.Op != OpCreate || c.Name != "t" || !slices.Equal(c.Namespace, []string{"public"}) {
		t.Errorf("prefixless create change: %+v", c)
	}
	if code, body := do(http.MethodPost, "v1/namespaces/public/tables/t", `{"requirements": [], "updates": [{"action": "set-properties", "updates": {"k": "v"}}]}`); code != http.StatusOK {
		t.Fatalf("prefixless commit: %d %s", code, body)
	}
	if c := g.last(); c.Op != OpCommit || c.Properties["k"] != "v" {
		t.Errorf("prefixless commit change: %+v", c)
	}
	if code, body := do(http.MethodPost, "v1/transactions/commit", `{"table-changes": [{"identifier": {"namespace": ["public"], "name": "t"}, "requirements": [], "updates": []}]}`); code != http.StatusOK {
		t.Fatalf("prefixless tx commit: %d %s", code, body)
	}
	if c := g.last(); c.Op != OpCommit || c.Name != "t" {
		t.Errorf("prefixless tx commit change: %+v", c)
	}
	if code, body := do(http.MethodPost, "v1/tables/rename", `{"source": {"namespace": ["public"], "name": "t"}, "destination": {"namespace": ["public"], "name": "u"}}`); code != http.StatusOK {
		t.Fatalf("prefixless rename: %d %s", code, body)
	}
	if c := g.last(); c.Op != OpRename || c.Name != "t" || c.To == nil || c.To.Name != "u" {
		t.Errorf("prefixless rename change: %+v", c)
	}
	if code, body := do(http.MethodPost, "v1/namespaces/public/register", `{"name": "r", "metadata-location": "s3://b/m.json"}`); code != http.StatusOK {
		t.Fatalf("prefixless register: %d %s", code, body)
	}
	if c := g.last(); c.Op != OpRegister || c.Name != "r" {
		t.Errorf("prefixless register change: %+v", c)
	}
	if code, body := do(http.MethodDelete, "v1/namespaces/public/tables/u", ""); code != http.StatusNoContent {
		t.Fatalf("prefixless drop table: %d %s", code, body)
	}
	if c := g.last(); c.Op != OpDrop || c.Name != "u" || c.Location != "s3://b/t" {
		t.Errorf("prefixless drop change: %+v", c)
	}
	if code, body := do(http.MethodDelete, "v1/namespaces/public", ""); code != http.StatusNoContent {
		t.Fatalf("prefixless drop namespace: %d %s", code, body)
	}
	if c := g.last(); c.Op != OpDropNamespace || !slices.Equal(c.Namespace, []string{"public"}) {
		t.Errorf("prefixless drop namespace change: %+v", c)
	}

	// Known non-table mutating endpoints still pass without Guard refusal.
	for _, allowed := range []struct{ method, rest, body string }{
		{http.MethodPost, "v1/oauth/tokens", `grant_type=client_credentials`},
		{http.MethodPost, "v1/namespaces", `{"namespace": ["s"]}`},
		{http.MethodPost, "v1/namespaces/public/properties", `{"updates": {}}`},
		{http.MethodPost, "v1/namespaces/public/tables/t/metrics", `{}`},
		{http.MethodPost, "v1/namespaces/public/views", `{"name": "v"}`},
		{http.MethodDelete, "v1/namespaces/public/views/v", ``},
		{http.MethodPost, "v1/views/rename", `{"source": {"namespace": ["public"], "name": "v"}, "destination": {"namespace": ["public"], "name": "v2"}}`},
	} {
		code, body := do(allowed.method, allowed.rest, allowed.body)
		if code >= 400 {
			t.Errorf("allowed %s %s failed: %d %s", allowed.method, allowed.rest, code, body)
		}
	}

	// Unrecognized mutating /v1/ paths must FAIL CLOSED (403 with RefusalMark) and never reach upstream.
	mu.Lock()
	before := len(reached)
	mu.Unlock()
	for _, blocked := range []struct{ method, rest string }{
		{http.MethodPost, "v1/wh/unknown/mutate"},
		{http.MethodPost, "v1/unknown/mutate"},
		{http.MethodPost, "v1/wh/namespaces/public/tables/t/extra"},
		{http.MethodDelete, "v1/wh/namespaces/public/unknown/x"},
		{http.MethodDelete, "v1/namespaces/public/views"},
		{http.MethodPut, "v1/wh/namespaces/public/tables/t"},
		{http.MethodPatch, "v1/namespaces/public/tables/t"},
	} {
		code, body := do(blocked.method, blocked.rest, `{}`)
		if code != http.StatusForbidden || !strings.Contains(body, RefusalMark) {
			t.Errorf("%s %s: got %d %s, want 403 fail-closed", blocked.method, blocked.rest, code, body)
		}
	}
	mu.Lock()
	after := len(reached)
	extra := slices.Clone(reached[before:])
	mu.Unlock()
	if after != before {
		t.Errorf("unrecognized mutating requests reached catalog: %v", extra)
	}
}

// TestCancelSettleClonesHeadersTracksWGAndBoundsProperties ensures that when a
// client cancels while a change is in flight, the cancel-settle goroutine uses
// cloned headers (race-free), is waited on by Close(), and bounds setProperties
// by AttemptTimeout / p.ctx.
func TestCancelSettleClonesHeadersTracksWGAndBoundsProperties(t *testing.T) {
	commitStarted := make(chan struct{})
	releaseCommit := make(chan struct{})
	propSeen := make(chan string, 2)
	var propCalls atomic.Int32
	hangProps := atomic.Bool{}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch {
		case strings.HasSuffix(r.URL.Path, "/properties"):
			propCalls.Add(1)
			propSeen <- r.Header.Get("Authorization")
			if hangProps.Load() {
				<-r.Context().Done()
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"updated": [], "removed": [], "missing": []}`))
		case strings.HasSuffix(r.URL.Path, "/tables"):
			close(commitStarted)
			<-releaseCommit
			// Return 400 so settlePending calls forgetPending -> setProperties.
			writeError(w, http.StatusBadRequest, "BadRequestException", "rejected")
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(upstream.Close)

	p, err := New(Options{
		Catalog:        upstream.URL,
		AttemptTimeout: 150 * time.Millisecond,
		Patience:       2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	reqCtx, cancelReq := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost,
		p.URL()+"/v1/wh/namespaces/sales/tables",
		strings.NewReader(`{"name": "orders", "stage-create": true}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer settle-token")

	doneReq := make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		doneReq <- err
	}()

	// First setProperties call is notePending before the staged create runs.
	if got := <-propSeen; got != "Bearer settle-token" {
		t.Fatalf("notePending auth = %q", got)
	}
	<-commitStarted
	// Client cancels mid-flight; ServeHTTP spawns the cancel-settle goroutine.
	cancelReq()
	<-doneReq

	// Now make the forgetPending setProperties call hang so we prove AttemptTimeout
	// bounds it and Close() waits for the tracked goroutine.
	hangProps.Store(true)
	close(releaseCommit)

	select {
	case got := <-propSeen:
		if got != "Bearer settle-token" {
			t.Errorf("cancel-settle forgetPending auth = %q, want Bearer settle-token", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for cancel-settle goroutine to call setProperties")
	}

	// Close() must complete promptly (bounded by p.ctx / AttemptTimeout) and wait for p.wg.
	start := time.Now()
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("Close took %v, expected bounded timeout", elapsed)
	}
	if propCalls.Load() < 2 {
		t.Errorf("expected notePending + forgetPending property calls, got %d", propCalls.Load())
	}
}

// TestTableVersionNestedNamespace checks that TableVersion splits dotted nested
// schemas to match catalog paths encoded with unit separators.
func TestTableVersionNestedNamespace(t *testing.T) {
	catalog := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"metadata-location": "s3://w/m.json", "metadata": {"format-version": 2}}`))
	}))
	t.Cleanup(catalog.Close)
	p, err := New(Options{Catalog: catalog.URL})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })

	before := p.TableVersion("org.sales", "orders")
	req, _ := http.NewRequest(http.MethodPost, p.URL()+"/v1/w/namespaces/org%1Fsales/tables/orders", strings.NewReader(`{"updates": []}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	if after := p.TableVersion("org.sales", "orders"); after == before {
		t.Errorf("TableVersion(org.sales, orders) did not advance after commit to org%%1Fsales/tables/orders: %d", after)
	}
}
