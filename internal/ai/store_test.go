package ai

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/akkio-inc/igloo/internal/testdb"
)

// testStores runs fn against a MemoryStore, and a PostgresStore when
// IGLOO_TEST_DATABASE_URL is set (make test starts one).
func testStores(t *testing.T, fn func(t *testing.T, s Store)) {
	t.Run("memory", func(t *testing.T) { fn(t, NewMemoryStore()) })
	url := testdb.URL()
	if url == "" {
		return
	}
	t.Run("postgres", func(t *testing.T) {
		s, err := OpenPostgres(ctx, url, bytes.Repeat([]byte{9}, 32))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		for _, q := range []string{"DELETE FROM igloo_ai.usage", "DELETE FROM igloo_ai.integrations", "DELETE FROM igloo_ai.cache"} {
			if _, err := s.pool.Exec(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		fn(t, s)
	})
}

func TestStore(t *testing.T) {
	testStores(t, func(t *testing.T, s Store) {
		in := Integration{Name: "main", Provider: ProviderBedrock, Region: "us-east-1", AWSAccessKeyID: "AKIDEXAMPLE",
			AWSSecretAccessKey: "secret-example", Headers: map[string]string{"x-gateway": "g"}, Models: map[string]string{"m": "provider-m"},
			DefaultModel: "m", DecisionModel: "", Prices: map[string]Price{"provider-m": {Input: 1, Output: 5}}, MaxConcurrency: 4,
			Enabled: true, Comment: "the main one", CreatedBy: "igloo"}
		if err := s.CreateIntegration(ctx, in, false); err != nil {
			t.Fatal(err)
		}
		if err := s.CreateIntegration(ctx, in, false); !errors.Is(err, ErrExists) {
			t.Errorf("again: %v", err)
		}
		got, err := s.Integration(ctx, "main")
		if err != nil || got.AWSSecretAccessKey != "secret-example" || got.Headers["x-gateway"] != "g" || got.Models["m"] != "provider-m" ||
			got.Prices["provider-m"].Output != 5 || got.MaxConcurrency != 4 || got.CreatedBy != "igloo" || got.Region != "us-east-1" {
			t.Fatalf("read back %+v, %v", got, err)
		}
		_, v1, _ := s.State(ctx)
		got.Comment, got.Enabled = "changed", false
		if err := s.UpdateIntegration(ctx, got); err != nil {
			t.Fatal(err)
		}
		if again, _ := s.Integration(ctx, "main"); again.Comment != "changed" || again.Enabled || again.ID == "" || again.ID != got.ID {
			t.Errorf("updated %+v, ID before %q", again, got.ID)
		}
		// CREATE OR REPLACE keeps the integration's ID, as its grants;
		// made again after a drop, it has another.
		if err := s.CreateIntegration(ctx, in, true); err != nil {
			t.Fatal(err)
		}
		if again, _ := s.Integration(ctx, "main"); again.ID != got.ID {
			t.Errorf("replaced: ID %q, before %q", again.ID, got.ID)
		}
		if err := s.DropIntegration(ctx, "main"); err != nil {
			t.Fatal(err)
		}
		if err := s.CreateIntegration(ctx, in, false); err != nil {
			t.Fatal(err)
		}
		if again, _ := s.Integration(ctx, "main"); again.ID == "" || again.ID == got.ID {
			t.Errorf("made again: ID %q, before %q", again.ID, got.ID)
		}
		if err := s.GrantUsage(ctx, Grant{Integration: "main", Grantee: "analysts", GranteeType: "role"}); err != nil {
			t.Fatal(err)
		}
		if err := s.GrantUsage(ctx, Grant{Integration: "nope", Grantee: "x", GranteeType: "user"}); !errors.Is(err, ErrNotFound) {
			t.Errorf("grant on a missing integration: %v", err)
		}
		if gs, _ := s.Grants(ctx); len(gs) != 1 || gs[0].Grantee != "analysts" {
			t.Errorf("grants %+v", gs)
		}
		if _, v2, _ := s.State(ctx); v2 == v1 {
			t.Errorf("the version stayed %d across changes", v1)
		}
		if err := s.ForgetGrantee(ctx, "role", "analysts"); err != nil {
			t.Fatal(err)
		}
		if gs, _ := s.Grants(ctx); len(gs) != 0 {
			t.Errorf("grants after forgetting %+v", gs)
		}
		if err := s.DropIntegration(ctx, "main"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Integration(ctx, "main"); !errors.Is(err, ErrNotFound) {
			t.Errorf("after drop: %v", err)
		}

		// The cache.
		epoch, _, _ := s.State(ctx)
		now := time.Now()
		e := CacheEntry{Key: "k1", Function: "ai_complete", Model: "main/m", Value: []byte(`{"text":"a"}`), Tables: []string{"demo.t"},
			Epoch: epoch, Created: now, Expires: now.Add(time.Hour)}
		old := e
		old.Key, old.Expires = "k2", now.Add(-time.Minute)
		if ok, err := s.Put(ctx, epoch, []CacheEntry{e, old}); err != nil || !ok {
			t.Fatalf("put: %v %v", ok, err)
		}
		hits, err := s.Lookup(ctx, []string{"k1", "k2", "k3"}, now)
		if err != nil || len(hits) != 1 || string(hits["k1"].Value) != `{"text":"a"}` {
			t.Errorf("lookup %v %v", hits, err)
		}
		// Put again from another statement's tables: the tables of both.
		e2 := e
		e2.Tables = []string{"demo.u"}
		if _, err := s.Put(ctx, epoch, []CacheEntry{e2}); err != nil {
			t.Fatal(err)
		}
		if hits, _ := s.Lookup(ctx, []string{"k1"}, now); len(hits["k1"].Tables) != 2 {
			t.Errorf("tables %v", hits["k1"].Tables)
		}
		if n, err := s.Expire(ctx, now); err != nil || n != 1 {
			t.Errorf("expired %d %v", n, err)
		}
		if n, err := s.Purge(ctx, []string{"demo.u"}); err != nil || n != 1 {
			t.Errorf("purged %d %v", n, err)
		}
		if ok, err := s.Put(ctx, epoch, []CacheEntry{e}); err != nil || ok {
			t.Errorf("a put from before the purge was kept: %v %v", ok, err)
		}
		if n, _ := s.Remaining(ctx, []string{"demo.t"}); n != 0 {
			t.Errorf("%d remaining", n)
		}
	})
}

func TestMemoryStoreCacheCaps(t *testing.T) {
	t.Parallel()
	now := time.Now()
	mk := func(k string, val []byte) CacheEntry {
		return CacheEntry{
			Key:      k,
			Function: "ai_complete",
			Model:    "main/m",
			Value:    val,
			Tables:   []string{"demo.t"},
			Epoch:    1,
			Created:  now,
			Expires:  now.Add(time.Hour),
		}
	}

	// Entry count cap with LRU eviction.
	ms := NewMemoryStore()
	ms.maxEntries = 3
	if ok, err := ms.Put(ctx, 1, []CacheEntry{mk("k1", []byte("a")), mk("k2", []byte("b")), mk("k3", []byte("c"))}); err != nil || !ok {
		t.Fatalf("put initial: %v %v", ok, err)
	}
	// Touch k1 so k2 becomes LRU.
	if hits, err := ms.Lookup(ctx, []string{"k1"}, now); err != nil || len(hits) != 1 {
		t.Fatalf("lookup k1: %v %v", hits, err)
	}
	if ok, err := ms.Put(ctx, 1, []CacheEntry{mk("k4", []byte("d"))}); err != nil || !ok {
		t.Fatalf("put k4: %v %v", ok, err)
	}
	hits, err := ms.Lookup(ctx, []string{"k1", "k2", "k3", "k4"}, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := hits["k2"]; ok {
		t.Errorf("k2 should have been evicted as LRU, got %v", hits)
	}
	for _, want := range []string{"k1", "k3", "k4"} {
		if _, ok := hits[want]; !ok {
			t.Errorf("%s missing after LRU eviction", want)
		}
	}

	// Byte cap: evicts oldest entries and skips single entries larger than maxBytes.
	ms2 := NewMemoryStore()
	ms2.maxEntries = 100
	e1 := mk("b1", bytes.Repeat([]byte("a"), 100))
	e2 := mk("b2", bytes.Repeat([]byte("b"), 100))
	e3 := mk("b3", bytes.Repeat([]byte("c"), 100))
	ms2.maxBytes = cacheEntryBytes(e1) + cacheEntryBytes(e2)
	if ok, err := ms2.Put(ctx, 1, []CacheEntry{e1, e2, e3}); err != nil || !ok {
		t.Fatalf("put byte-capped: %v %v", ok, err)
	}
	ms2.mu.Lock()
	gotLen, gotBytes := len(ms2.cache), ms2.cacheBytes
	ms2.mu.Unlock()
	if gotLen != 2 || gotBytes > ms2.maxBytes {
		t.Errorf("after byte cap: len=%d bytes=%d maxBytes=%d", gotLen, gotBytes, ms2.maxBytes)
	}
	if hits, _ := ms2.Lookup(ctx, []string{"b1", "b2", "b3"}, now); len(hits) != 2 || hits["b1"].Key != "" {
		t.Errorf("expected b1 evicted under byte cap, got %v", hits)
	}
	// Oversized entry is not cached and does not wipe existing entries.
	huge := mk("huge", bytes.Repeat([]byte("z"), int(ms2.maxBytes)+10))
	if _, err := ms2.Put(ctx, 1, []CacheEntry{huge}); err != nil {
		t.Fatal(err)
	}
	if hits, _ := ms2.Lookup(ctx, []string{"huge", "b2", "b3"}, now); len(hits) != 2 || hits["huge"].Key != "" {
		t.Errorf("oversized entry should be skipped while preserving b2/b3, got %v", hits)
	}
	// Purge resets tracked cacheBytes to 0.
	if _, err := ms2.Purge(ctx, []string{"demo.t"}); err != nil {
		t.Fatal(err)
	}
	ms2.mu.Lock()
	afterPurgeLen, afterPurgeBytes := len(ms2.cache), ms2.cacheBytes
	ms2.mu.Unlock()
	if afterPurgeLen != 0 || afterPurgeBytes != 0 {
		t.Errorf("after purge: len=%d bytes=%d, want 0/0", afterPurgeLen, afterPurgeBytes)
	}
}
