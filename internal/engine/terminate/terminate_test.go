package terminate

import (
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

func TestParkedDeletesStatementEntry(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close() //nolint:errcheck

	const tid int64 = 999999001
	endedCh := make(chan string, 2)

	statementsMu.Lock()
	statements[tid] = func(what string) { endedCh <- what }
	statementsMu.Unlock()
	t.Cleanup(func() {
		statementsMu.Lock()
		delete(statements, tid)
		statementsMu.Unlock()
	})

	type note struct {
		what  string
		known bool
	}
	var (
		notesMu sync.Mutex
		notes   []note
	)
	Watch(func(what string, known bool) {
		notesMu.Lock()
		notes = append(notes, note{what: what, known: known})
		notesMu.Unlock()
	})
	t.Cleanup(func() { Watch(nil) })

	done := make(chan struct{})
	go func() {
		defer close(done)
		parked(r)
	}()

	// Send the same parked thread ID twice: the first line must invoke ended
	// and delete the entry; the second must see known == false and not fire again.
	if _, err := fmt.Fprintf(w, "%d\tout of memory\n%d\tduplicate\n", tid, tid); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("parked did not exit after pipe closed")
	}

	select {
	case got := <-endedCh:
		if got != "out of memory" {
			t.Fatalf("ended got %q, want %q", got, "out of memory")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ended callback was not invoked")
	}

	// Verify entry was deleted from statements map.
	statementsMu.Lock()
	_, stillPresent := statements[tid]
	statementsMu.Unlock()
	if stillPresent {
		t.Fatal("statements entry was not deleted by parked()")
	}

	notesMu.Lock()
	defer notesMu.Unlock()
	if len(notes) != 2 {
		t.Fatalf("got %d notifications, want 2: %+v", len(notes), notes)
	}
	if notes[0] != (note{what: "out of memory", known: true}) {
		t.Fatalf("notes[0] = %+v, want {out of memory, true}", notes[0])
	}
	if notes[1] != (note{what: "duplicate", known: false}) {
		t.Fatalf("notes[1] = %+v, want {duplicate, false}", notes[1])
	}
}

func TestStatementCleansUpAndSupportsNesting(t *testing.T) {
	outerCalled := false
	innerCalled := false

	Statement(func(string) { outerCalled = true }, func() {
		statementsMu.Lock()
		countOuter := len(statements)
		statementsMu.Unlock()
		if countOuter == 0 {
			t.Fatal("expected active statement entry inside outer Statement")
		}
		Statement(func(string) { innerCalled = true }, func() {
			statementsMu.Lock()
			countInner := len(statements)
			statementsMu.Unlock()
			if countInner != countOuter {
				t.Fatalf("nested Statement changed map size from %d to %d", countOuter, countInner)
			}
		})
		statementsMu.Lock()
		countAfterInner := len(statements)
		statementsMu.Unlock()
		if countAfterInner != countOuter {
			t.Fatalf("inner Statement deleted outer entry: got %d, want %d", countAfterInner, countOuter)
		}
	})

	statementsMu.Lock()
	remaining := len(statements)
	statementsMu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected statements map empty after Statement returns, got %d", remaining)
	}
	if outerCalled || innerCalled {
		t.Fatal("ended callbacks must not run on normal return")
	}
}
