package cleanroom

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/akkio-inc/igloo/internal/sharing"
)

type noRecipients struct{}

func (noRecipients) Recipient(*http.Request) (string, error) {
	return "", errors.New("no such recipient")
}

type blockedRecipients struct{ wait time.Duration }

func (b blockedRecipients) Recipient(*http.Request) (string, error) {
	return "", &sharing.AuthBlockedError{Wait: b.wait}
}

// Without TLS, the API answers only requests to localhost from this
// machine or a private network: one from across the internet that names
// localhost in its Host header used to be let through to authentication.
func TestAPIWithoutTLSOnlyFromNearby(t *testing.T) {
	api := NewAPI(nil, noRecipients{}, nil, 0, nil)
	for peer, want := range map[string]int{
		"127.0.0.1:50123":     http.StatusUnauthorized,
		"172.18.0.1:50123":    http.StatusUnauthorized,
		"198.51.100.23:50123": http.StatusForbidden,
	} {
		r := httptest.NewRequest("GET", "http://localhost:8444"+APIPrefix+"/", nil)
		r.RemoteAddr = peer
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		if w.Code != want {
			t.Errorf("from %s: %d %s", peer, w.Code, w.Body)
		}
	}
}

func TestAPIRateLimitedRecipientReturns429(t *testing.T) {
	api := NewAPI(nil, blockedRecipients{wait: 45 * time.Second}, nil, 0, nil)
	r := httptest.NewRequest("GET", "http://localhost:8444"+APIPrefix+"/", nil)
	r.RemoteAddr = "127.0.0.1:50123"
	w := httptest.NewRecorder()
	api.ServeHTTP(w, r)
	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("blocked recipient: got %d %s, want 429", w.Code, w.Body)
	}
	if got := w.Header().Get("Retry-After"); got != "45" {
		t.Errorf("Retry-After = %q, want 45", got)
	}
	if !strings.Contains(w.Body.String(), "RESOURCE_EXHAUSTED") {
		t.Errorf("body = %s, want RESOURCE_EXHAUSTED", w.Body)
	}
}

// Raw DuckDB, Postgres and OS errors must never be persisted verbatim in
// run.Error or returned in GET /clean-rooms/{room}/runs.
func TestSanitizeAndClassifyRunErrors(t *testing.T) {
	rawErrors := []error{
		errors.New(`Binder Error: Referenced column "secret_ssn" not found in table "lake.marts.crm"`),
		errors.New(`IO Error: Cannot open file "/var/lib/igloo/warehouse/part-0.parquet": permission denied`),
		errors.New(`load the policies: ERROR: relation "igloo_auth.users" does not exist (SQLSTATE 42P01)`),
	}
	for _, err := range rawErrors {
		got := classifyRunError(err)
		if got != errRunFailed {
			t.Errorf("classifyRunError(%q) = %q, want %q", err, got, errRunFailed)
		}
		for _, leak := range []string{"secret_ssn", "marts", "/var/lib/igloo", "igloo_auth", "Binder Error", "IO Error"} {
			if strings.Contains(got, leak) {
				t.Errorf("classified error leaked %q: %q", leak, got)
			}
		}
	}
	if got := classifyRunError(context.DeadlineExceeded); got != errRunTimedOut {
		t.Errorf("deadline: got %q, want %q", got, errRunTimedOut)
	}
	if got := classifyRunError(context.Canceled); got != errRunCanceled {
		t.Errorf("canceled: got %q, want %q", got, errRunCanceled)
	}
	if got := classifyRunError(errors.New("Conversion Error: Could not convert string 'x' to DATE")); got != errRunInvalidParam {
		t.Errorf("conversion: got %q, want %q", got, errRunInvalidParam)
	}
	staleErr := errors.New("the source of dataset crm, marts.crm_audience, is not what it was when it was added")
	if got := classifyRunError(staleErr); got != errRunDatasetStale || strings.Contains(got, "marts") {
		t.Errorf("stale source: got %q, want sanitized stale message without schema/table", got)
	}

	// toRunJSON also sanitizes any legacy raw error already persisted in storage.
	rawRun := &Run{
		ID:     42,
		Status: RunFailed,
		Error:  `Binder Error: Referenced column "secret_ssn" not found in table "lake.marts.crm"`,
	}
	b, err := json.Marshal(toRunJSON(rawRun))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "Binder Error") || strings.Contains(string(b), "secret_ssn") || strings.Contains(string(b), "marts") {
		t.Errorf("toRunJSON leaked raw error: %s", b)
	}
	if !strings.Contains(string(b), errRunFailed) {
		t.Errorf("toRunJSON missing generic failure message: %s", b)
	}

	// Safe RefusedError messages (Unfinished and population narrowing) are preserved.
	narrowMsg := "these parameter values keep fewer than 50 of the distinct email of dataset views, or leave out fewer than that"
	for _, msg := range []string{Unfinished.Error(), narrowMsg} {
		out := toRunJSON(&Run{ID: 43, Status: RunRefused, Error: msg})
		if out.Error != msg {
			t.Errorf("safe refusal altered: got %q, want %q", out.Error, msg)
		}
	}
	// Unknown raw text under RunRefused is replaced by Unfinished.
	if out := toRunJSON(&Run{ID: 44, Status: RunRefused, Error: "raw internal DuckDB crash"}); out.Error != Unfinished.Error() {
		t.Errorf("unexpected refusal text not sanitized: got %q", out.Error)
	}
}
