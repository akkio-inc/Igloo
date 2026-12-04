package icebergrest

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/akkio-inc/igloo/internal/auth"
	"github.com/akkio-inc/igloo/internal/config"
	"github.com/akkio-inc/igloo/internal/engine"
	"github.com/akkio-inc/igloo/internal/pgwire"
	"github.com/akkio-inc/igloo/internal/policy"
)

// ProtectedWriteFor refuses non-admin DDL/writes to Igloo's own schemas,
// clean_rooms, policy-protected tables, and clean-room result tables (which
// even the requester party may only read, never write), while still letting
// a dataset's own party write its dataset and admins perform maintenance.
func TestProtectedWriteGuardEndToEnd(t *testing.T) {
	ctx := context.Background()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng, err := engine.Open(ctx, config.Config{}, log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = eng.Close() })

	users := auth.NewMemoryDirectory()
	add := func(name string, role auth.Role) auth.User {
		v, err := auth.NewVerifier(name + "-password")
		if err != nil {
			t.Fatal(err)
		}
		u := auth.User{Name: name, Role: role, Verifier: v}
		if err := users.Create(ctx, u); err != nil {
			t.Fatal(err)
		}
		return u
	}
	add("ada", auth.RoleAdmin)
	waltUser := add("walt", auth.RoleWriter)
	ritaUser := add("rita", auth.RoleReader)

	policies := policy.NewMemoryStore()
	if err := policies.Update(ctx, func(c *policy.Catalog) error {
		now := time.Now()
		if err := c.PutPolicy(policy.Policy{
			Name: "hide", Kind: policy.Masking,
			Args: []policy.Arg{{Name: "v", Type: "VARCHAR"}}, Returns: "VARCHAR", Body: "'***'",
		}, false, now); err != nil {
			return err
		}
		if err := c.SetMask(policy.ColumnMask{
			Schema: "public", Table: "masked_tbl", Column: "secret", Policy: "hide", SetBy: "ada",
		}, false, now); err != nil {
			return err
		}
		// Clean-room result table: readable by walt, writable ONLY by policy.RoomUser("tv").
		// Clean-room dataset: readable and writable by its own party (walt), confined from rita.
		return c.SetConfinements("tv", []policy.Confinement{
			{Room: "tv", Schema: "clean_rooms", Table: "tv__reach__agency", Users: []string{"walt"}},
			{Room: "tv", Schema: "marts", Table: "crm", Users: []string{"walt"}},
		})
	}); err != nil {
		t.Fatal(err)
	}

	sqlSrv, err := pgwire.New(eng, pgwire.Options{
		Users:       users,
		Policies:    policies,
		RoleRefresh: time.Millisecond,
	}, log)
	if err != nil {
		t.Fatal(err)
	}

	// Direct checks on pgwire.Server.ProtectedWriteFor vs ProtectedFor.
	for _, tc := range []struct {
		name     string
		user     auth.User
		schema   string
		table    string
		wantRead bool
		wantWrt  bool
	}{
		{"igloo_domains schema", waltUser, "igloo_domains", "", false, true},
		{"igloo_bitmaps table", waltUser, "IGLOO_BITMAPS", "idx1", false, true},
		{"igloo_refresh table", waltUser, "igloo_refresh", "mv_state", false, true},
		{"clean_rooms schema", waltUser, "clean_rooms", "", false, true},
		{"clean_rooms mixed case", waltUser, "CLEAN_ROOMS", "any_tbl", false, true},
		{"clean_room result readable by requester, not writable", waltUser, "clean_rooms", "tv__reach__agency", false, true},
		{"clean_room result unreadable by other party", ritaUser, "clean_rooms", "tv__reach__agency", true, true},
		{"clean_room dataset writable by own party", waltUser, "marts", "crm", false, false},
		{"clean_room dataset confined from other party", ritaUser, "marts", "crm", true, true},
		{"masked table protected for both", waltUser, "public", "masked_tbl", true, true},
		{"ordinary table unprotected", waltUser, "public", "users", false, false},
	} {
		gotRead, err := sqlSrv.ProtectedFor(ctx, tc.user, tc.schema, tc.table)
		if err != nil {
			t.Fatalf("%s ProtectedFor: %v", tc.name, err)
		}
		if gotRead != tc.wantRead {
			t.Errorf("%s ProtectedFor = %v, want %v", tc.name, gotRead, tc.wantRead)
		}
		gotWrt, err := sqlSrv.ProtectedWriteFor(ctx, tc.user, tc.schema, tc.table)
		if err != nil {
			t.Fatalf("%s ProtectedWriteFor: %v", tc.name, err)
		}
		if gotWrt != tc.wantWrt {
			t.Errorf("%s ProtectedWriteFor = %v, want %v", tc.name, gotWrt, tc.wantWrt)
		}
	}

	// Wire Protected and ProtectedWrite onto icebergrest.Server just like cmd/igloo/iceberg.go.
	h := newHarness(t)
	h.srv.opts.Protected = func(ctx context.Context, user auth.User, o auth.Object) (bool, error) {
		return sqlSrv.ProtectedFor(ctx, user, o.Schema, o.Table)
	}
	h.srv.opts.ProtectedWrite = func(ctx context.Context, user auth.User, o auth.Object) (bool, error) {
		return sqlSrv.ProtectedWriteFor(ctx, user, o.Schema, o.Table)
	}
	h.cat.mu.Lock()
	for _, ns := range []string{"igloo_domains", "igloo_bitmaps", "igloo_refresh", "clean_rooms", "marts"} {
		h.cat.namespaces[ns] = true
	}
	h.cat.tables["clean_rooms\x1ftv__reach__agency"] = warehouse + "/u-result"
	h.cat.tables["marts\x1fcrm"] = warehouse + "/u-crm"
	h.cat.mu.Unlock()

	walt := h.login("walt", "walt-password")
	ada := h.login("ada", "ada-password")
	vended := []string{accessDelegation, vendedCredentials}

	assertForbidden := func(what string, w *httptest.ResponseRecorder) {
		t.Helper()
		if typ, _ := errorType(t, w); w.Code != 403 || typ != errForbidden {
			t.Errorf("%s: got %d %s, want 403 ForbiddenException", what, w.Code, w.Body)
		}
	}

	// Non-admin DDL on internal and clean_rooms schemas is refused across all namespace handlers.
	for _, ns := range []string{"igloo_domains", "igloo_bitmaps", "igloo_refresh", "clean_rooms", "CLEAN_ROOMS"} {
		assertForbidden("createNamespace "+ns, h.request("POST", "/v1/namespaces", walt, map[string]any{"namespace": []string{ns}}))
		assertForbidden("dropNamespace "+ns, h.request("DELETE", "/v1/namespaces/"+ns, walt, nil))
		assertForbidden("updateNamespace "+ns, h.request("POST", "/v1/namespaces/"+ns+"/properties", walt, map[string]any{"updates": map[string]string{"k": "v"}}))
	}

	// Non-admin table DDL/commits in clean_rooms and igloo_domains are refused.
	assertForbidden("createTable in clean_rooms", h.request("POST", "/v1/namespaces/clean_rooms/tables", walt, map[string]any{"name": "forged"}))
	assertForbidden("createTable in igloo_domains", h.request("POST", "/v1/namespaces/igloo_domains/tables", walt, map[string]any{"name": "dict"}))
	assertForbidden("updateTable clean-room result", h.request("POST", "/v1/namespaces/clean_rooms/tables/tv__reach__agency", walt, map[string]any{
		"updates": []any{map[string]any{"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 1}},
	}))
	assertForbidden("dropTable clean-room result", h.request("DELETE", "/v1/namespaces/clean_rooms/tables/tv__reach__agency", walt, nil))
	assertForbidden("renameTable from clean_rooms", h.request("POST", "/v1/tables/rename", walt, map[string]any{
		"source":      map[string]any{"namespace": []string{"clean_rooms"}, "name": "tv__reach__agency"},
		"destination": map[string]any{"namespace": []string{"clean_rooms"}, "name": "moved"},
	}))
	assertForbidden("renameTable to clean_rooms", h.request("POST", "/v1/tables/rename", walt, map[string]any{
		"source":      map[string]any{"namespace": []string{"clean_rooms"}, "name": "other"},
		"destination": map[string]any{"namespace": []string{"clean_rooms"}, "name": "tv__reach__agency"},
	}))

	// Reading the clean-room result table still works for walt, but vends READ-ONLY
	// credentials (never write credentials) even though walt has the writer role.
	if w := h.request("GET", "/v1/namespaces/clean_rooms/tables/tv__reach__agency", walt, nil, vended...); w.Code != 200 ||
		!strings.Contains(w.Body.String(), "scoped-read") || strings.Contains(w.Body.String(), "scoped-write") {
		t.Errorf("load clean-room result as writer: %d %s", w.Code, w.Body)
	}
	if w := h.request("GET", "/v1/namespaces/clean_rooms/tables/tv__reach__agency/credentials", walt, nil); w.Code != 200 ||
		!strings.Contains(w.Body.String(), "scoped-read") || strings.Contains(w.Body.String(), "scoped-write") {
		t.Errorf("credentials for clean-room result as writer: %d %s", w.Code, w.Body)
	}

	// Walt's own clean-room dataset remains writable with write credentials.
	if w := h.request("GET", "/v1/namespaces/marts/tables/crm", walt, nil, vended...); w.Code != 200 ||
		!strings.Contains(w.Body.String(), "scoped-write") {
		t.Errorf("load own clean-room dataset: %d %s", w.Code, w.Body)
	}

	// Admins can still perform maintenance on clean_rooms and internal schemas.
	if w := h.request("POST", "/v1/namespaces/clean_rooms/properties", ada, map[string]any{"updates": map[string]string{"note": "ok"}}); w.Code != 200 {
		t.Errorf("admin updateNamespace clean_rooms: %d %s", w.Code, w.Body)
	}
	if w := h.request("POST", "/v1/namespaces/clean_rooms/tables/tv__reach__agency", ada, map[string]any{
		"updates": []any{map[string]any{"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": 1}},
	}); w.Code != 200 {
		t.Errorf("admin updateTable clean_rooms: %d %s", w.Code, w.Body)
	}
}

// Manifest lists must lie under the table's own location (not merely under the
// warehouse root) and must not contain ?, #, %, \ or ./.. segments.
func TestStrictManifestListChecks(t *testing.T) {
	h := newHarness(t)
	walt := h.login("walt", "walt-password")
	h.cat.mu.Lock()
	h.cat.tables["public\x1fext"] = "s3://elsewhere/ext"
	h.cat.mu.Unlock()

	// Pre-populate files for another table and a sibling prefix in the same warehouse.
	otherTableList := warehouse + "/u-pay/metadata/snap-7.avro"
	prefixClashList := warehouse + "/u-events-evil/metadata/snap-7.avro"
	ownList := warehouse + "/u-events/metadata/snap-7.avro"
	h.files.Store(otherTableList, true)
	h.files.Store(prefixClashList, true)
	h.files.Store(ownList, true)

	commit := func(table, list string) *httptest.ResponseRecorder {
		t.Helper()
		snap := map[string]any{
			"snapshot-id": 7, "sequence-number": 2, "timestamp-ms": 1,
			"summary":       map[string]string{"operation": "append"},
			"schema-id":     0,
			"manifest-list": list,
		}
		return h.request("POST", "/v1/namespaces/public/tables/"+table, walt, map[string]any{
			"requirements": []any{},
			"updates":      []any{map[string]any{"action": "add-snapshot", "snapshot": snap}},
		})
	}

	for _, tc := range []struct {
		name  string
		table string
		list  string
		want  string
	}{
		{"other table in same warehouse", "events", otherTableList, "outside the table's location"},
		{"sibling prefix collision", "events", prefixClashList, "outside the table's location"},
		{"bare table directory", "events", warehouse + "/u-events", "outside the table's location"},
		{"query string", "events", ownList + "?versionId=1", "malformed"},
		{"fragment", "events", ownList + "#frag", "malformed"},
		{"percent encoding", "events", warehouse + "/u-events/metadata/%2e%2e/u-pay/snap-7.avro", "malformed"},
		{"backslash", "events", warehouse + `/u-events\metadata\snap-7.avro`, "malformed"},
		{"dot segment", "events", warehouse + "/u-events/metadata/./snap-7.avro", "malformed"},
		{"dotdot segment", "events", warehouse + "/u-events/metadata/../../u-pay/metadata/snap-7.avro", "malformed"},
		{"external table pointing elsewhere", "ext", "s3://elsewhere/other/metadata/snap-7.avro", "outside the table's location"},
		{"external table pointing into warehouse", "ext", otherTableList, "outside the table's location"},
	} {
		w := commit(tc.table, tc.list)
		if kind, msg := errorType(t, w); w.Code != 400 || kind != errBadRequest || !strings.Contains(msg, tc.want) {
			t.Errorf("%s (%s): got %d %s %q, want 400 containing %q", tc.name, tc.list, w.Code, kind, msg, tc.want)
		}
	}
	if h.reached("POST "+prefix+"/namespaces/public/tables/events?") || h.reached("POST "+prefix+"/namespaces/public/tables/ext?") {
		t.Fatal("a rejected manifest-list commit reached Lakekeeper")
	}

	// Valid manifest lists under the table's own location succeed.
	if w := commit("events", ownList); w.Code != 200 {
		t.Errorf("valid warehouse manifest list: %d %s", w.Code, w.Body)
	}
	if w := commit("ext", "s3://elsewhere/ext/metadata/snap-7.avro"); w.Code != 200 {
		t.Errorf("valid external manifest list: %d %s", w.Code, w.Body)
	}
}

// Disabling/re-enabling a user (which bumps Epoch) or dropping and recreating
// them under the same name (which changes CreatedAt) invalidates previously
// issued bearer tokens and prevents token exchange.
func TestTokenFingerprintInvalidatesOnEpochAndRecreate(t *testing.T) {
	h := newHarness(t)
	created := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	h.users.change("walt", func(u *auth.User) { u.CreatedAt = created })
	h.users.change("rita", func(u *auth.User) { u.CreatedAt = created })

	waltTok := h.login("walt", "walt-password")
	if w := h.request("GET", "/v1/config", waltTok, nil); w.Code != 200 {
		t.Fatalf("initial token: %d %s", w.Code, w.Body)
	}

	// Disable (Epoch++) then re-enable (Disabled = false, Epoch stays bumped).
	h.users.change("walt", func(u *auth.User) {
		u.Disabled = true
		u.Epoch++
	})
	h.users.change("walt", func(u *auth.User) { u.Disabled = false })

	if w := h.request("GET", "/v1/config", waltTok, nil); w.Code != 401 {
		t.Errorf("old token after disable+re-enable (Epoch bumped): got %d %s, want 401", w.Code, w.Body)
	}
	exchange := url.Values{"grant_type": {grantTokenExchange}, "subject_token": {waltTok}, "subject_token_type": {accessTokenType}}
	if w, _, _ := h.tokenRequest(exchange); w.Code != 401 {
		t.Errorf("token exchange after disable+re-enable: got %d %s, want 401", w.Code, w.Body)
	}
	// A fresh login after re-enable works.
	freshTok := h.login("walt", "walt-password")
	if w := h.request("GET", "/v1/config", freshTok, nil); w.Code != 200 {
		t.Errorf("fresh login after re-enable: %d %s", w.Code, w.Body)
	}

	// Drop and recreate rita with the exact same verifier and Epoch=0, but a newer CreatedAt.
	ritaTok := h.login("rita", "rita-password")
	if w := h.request("GET", "/v1/config", ritaTok, nil); w.Code != 200 {
		t.Fatalf("initial rita token: %d %s", w.Code, w.Body)
	}
	h.users.change("rita", func(u *auth.User) {
		u.CreatedAt = created.Add(time.Minute)
	})
	if w := h.request("GET", "/v1/config", ritaTok, nil); w.Code != 401 {
		t.Errorf("old token after recreate with same verifier (CreatedAt changed): got %d %s, want 401", w.Code, w.Body)
	}
}
