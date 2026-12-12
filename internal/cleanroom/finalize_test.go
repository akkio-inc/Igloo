package cleanroom

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/akkio-inc/igloo/internal/testdb"
)

type testPartner struct{}

func (testPartner) Recipient(*http.Request) (string, error) { return "member", nil }

func TestRunFinalization(t *testing.T) {
	url := testdb.URL()
	if url == "" {
		t.Skip("IGLOO_TEST_DATABASE_URL not set")
	}
	ctx := t.Context()
	store, err := OpenStore(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	s := &Service{store: store, log: slog.New(slog.DiscardHandler)}
	if err := store.CreateRoom(ctx, Room{Name: "retry"}); err != nil {
		t.Fatal(err)
	}
	defer store.DropRoom(ctx, "retry")
	// PostgreSQL sequences advance even when the first transaction aborts.
	_, err = store.pool.Exec(ctx, `CREATE SEQUENCE igloo_cleanroom.attempts;
 CREATE FUNCTION igloo_cleanroom.fail_once() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF nextval('igloo_cleanroom.attempts')=1 OR NEW.template='persistent' THEN
 RAISE EXCEPTION 'test write failure' USING ERRCODE='40001';
 END IF;
 RETURN NEW;
 END $$;
 CREATE TRIGGER fail_once BEFORE UPDATE ON igloo_cleanroom.runs FOR EACH ROW EXECUTE FUNCTION igloo_cleanroom.fail_once()`)
	if err != nil {
		t.Fatal(err)
	}
	defer store.pool.Exec(ctx, `DROP FUNCTION igloo_cleanroom.fail_once() CASCADE; DROP SEQUENCE igloo_cleanroom.attempts`)
	begin := func(name string) *Run {
		t.Helper()
		run := &Run{Room: "retry", Template: name, Requester: "member", Approvals: []string{}, Datasets: []string{"input"}}
		if err := store.BeginRun(ctx, run, map[string]int{"input": 2}, time.Hour); err != nil {
			t.Fatal(err)
		}
		val := "42"
		run.Rows, run.Status, run.Columns, run.Result = 1, RunSucceeded, []Column{{Name: "id", Type: "bigint"}}, [][]*string{{&val}}
		return run
	}
	r := begin("transient")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := s.finalize(canceled, r, nil); err != nil {
		t.Fatal(err)
	}
	finished := r.Finished
	r.Result = nil
	if err := store.FinishRun(ctx, r); err != nil {
		t.Fatal(err)
	}
	got, err := store.Run(ctx, r.Room, r.ID)
	if err != nil || got.Status != RunSucceeded || got.Finished == nil || !got.Finished.Equal(*finished) || len(got.Result) != 1 || *got.Result[0][0] != "42" {
		t.Fatalf("history: %+v, %v", got, err)
	}
	runs, err := store.Runs(ctx, r.Room, 10)
	if err != nil || len(runs) != 1 || runs[0].Cost != 1 {
		t.Fatalf("charged twice: %+v, %v", runs, err)
	}
	failed := begin("persistent")
	err = s.finalize(ctx, failed, nil)
	var ferr *FinalizationError
	if !errors.As(err, &ferr) || ferr.RunID != failed.ID || ferr.Execution != nil || ferr.Persistence == nil || strings.Contains(err.Error(), "test write failure") {
		t.Fatalf("unreported finalization: %v", err)
	}
	if status, code := errorStatus(err); status != http.StatusInternalServerError || code != "RUN_FINALIZATION_FAILED" {
		t.Fatalf("API error: %d %s", status, code)
	}
	api := NewAPI(s, testPartner{}, nil, 0, nil)
	w := httptest.NewRecorder()
	api.handle(func(*http.Request, Actor) (any, error) { return nil, ferr })(w, httptest.NewRequest("POST", "/", nil))
	if w.Code != 500 || !strings.Contains(w.Body.String(), "RUN_FINALIZATION_FAILED") ||
		!strings.Contains(w.Body.String(), "run "+strconv.FormatInt(failed.ID, 10)) || strings.Contains(w.Body.String(), "test write failure") {
		t.Fatalf("finalization response: %d %s", w.Code, w.Body)
	}
	var attempts int
	if err := store.pool.QueryRow(ctx, "SELECT last_value FROM igloo_cleanroom.attempts").Scan(&attempts); err != nil || attempts != 5 {
		t.Fatalf("attempts=%d, %v", attempts, err)
	}
	// Recovery after the bounded retries uses the same ID and budget.
	if _, err := store.pool.Exec(ctx, `DROP TRIGGER fail_once ON igloo_cleanroom.runs`); err != nil {
		t.Fatal(err)
	}
	if err := store.FinishRun(ctx, failed); err != nil {
		t.Fatal(err)
	}
	got, err = store.Run(ctx, failed.Room, failed.ID)
	if err != nil || got.Status != RunSucceeded || got.Cost != 1 || len(got.Result) != 1 {
		t.Fatalf("recovery: %+v, %v", got, err)
	}
}
