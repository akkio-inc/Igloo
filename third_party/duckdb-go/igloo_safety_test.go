package duckdb

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

// Hold the interrupt goroutine inside Done while the query panics.
type blockedDoneContext struct {
	context.Context
	entered, release chan struct{}
}

func (c blockedDoneContext) Done() <-chan struct{} {
	close(c.entered)
	<-c.release
	return c.Context.Done()
}

func TestQueryPanicJoinsInterrupter(t *testing.T) {
	connector, err := NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer connector.Close() //nolint:errcheck
	dc, err := connector.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	conn := dc.(*Conn)
	defer conn.Close() //nolint:errcheck

	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := blockedDoneContext{base, make(chan struct{}), make(chan struct{})}
	panicking := make(chan struct{})
	conn.SetCallGuard(func(func()) {
		<-ctx.entered
		defer close(panicking)
		panic("query panic")
	})
	recovered := make(chan any, 1)
	go func() {
		defer func() { recovered <- recover() }()
		_, _ = conn.QueryContext(ctx, "SELECT 42", nil)
	}()
	<-panicking
	select {
	case p := <-recovered:
		close(ctx.release)
		t.Fatalf("recovered %v while the interrupt goroutine was still running", p)
	case <-time.After(25 * time.Millisecond):
	}
	close(ctx.release)
	select {
	case p := <-recovered:
		if p != "query panic" {
			t.Fatalf("recovered %v, want the original panic", p)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("panic cleanup did not stop the interrupt goroutine")
	}
	conn.SetCallGuard(nil)
	if _, err := conn.ExecContext(context.Background(), "SELECT 42", nil); err != nil {
		t.Fatalf("reuse after panic: %v", err)
	}
}

func TestStmtActiveRows(t *testing.T) {
	ctx := context.Background()
	connector, err := NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer connector.Close() //nolint:errcheck
	dc, err := connector.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	conn := dc.(*Conn)
	defer conn.Close() //nolint:errcheck
	ds, err := conn.PrepareContext(ctx, "SELECT 42")
	if err != nil {
		t.Fatal(err)
	}
	stmt := ds.(*Stmt)
	defer stmt.Close() //nolint:errcheck
	for _, query := range []func(context.Context, []driver.NamedValue) (driver.Rows, error){
		stmt.QueryContext, stmt.QueryStreamContext,
	} {
		r, err := query(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stmt.QueryContext(ctx, nil); !errors.Is(err, errActiveRows) {
			t.Fatalf("QueryContext with open rows: %v", err)
		}
		if _, err := stmt.ExecContext(ctx, nil); !errors.Is(err, errActiveRows) {
			t.Fatalf("ExecContext with open rows: %v", err)
		}
		if err := stmt.Close(); !errors.Is(err, errActiveRows) {
			t.Fatalf("Close with open rows: %v", err)
		}
		dst := make([]driver.Value, 1)
		if err := r.Next(dst); err != nil || dst[0] != int32(42) {
			t.Fatalf("original rows: got %v, %v, want 42", dst, err)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := stmt.ExecContext(ctx, nil); err != nil {
		t.Fatalf("reuse after closing rows: %v", err)
	}
}

func TestConnInterruptProgressCloseRace(t *testing.T) {
	connector, err := NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer connector.Close() //nolint:errcheck

	for range 32 {
		dc, err := connector.Connect(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		conn := dc.(*Conn)
		ctx, cancel := context.WithCancel(context.Background())
		stop := interruptUntil(ctx, conn)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 4 {
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				for range 20 {
					conn.Interrupt()
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				for range 20 {
					conn.Progress()
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_ = conn.Close()
		}()
		close(start)
		cancel()
		wg.Wait()
		stop()

		// Calls after Close must be safe no-ops.
		conn.Interrupt()
		pct, rows, total := conn.Progress()
		if pct != -1 || rows != 0 || total != 0 {
			t.Fatalf("Progress after Close = (%v, %d, %d), want (-1, 0, 0)", pct, rows, total)
		}
	}
}

func TestRowsCloseIdempotentAndReadAfterClose(t *testing.T) {
	connector, err := NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer connector.Close() //nolint:errcheck

	dc, err := connector.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	conn := dc.(*Conn)
	defer conn.Close() //nolint:errcheck

	ctx := context.Background()
	checkRows := func(name string, r driver.Rows) {
		t.Helper()
		dst := make([]driver.Value, 1)
		if err := r.Next(dst); err != nil {
			t.Fatalf("%s: first Next: %v", name, err)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("%s: first Close: %v", name, err)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("%s: second Close: %v", name, err)
		}
		if err := r.Next(dst); !errors.Is(err, io.EOF) {
			t.Fatalf("%s: Next after Close = %v, want io.EOF", name, err)
		}
		if cr, ok := r.(ChunkRows); ok {
			if _, _, err := cr.NextChunk(); !errors.Is(err, io.EOF) {
				t.Fatalf("%s: NextChunk after Close = %v, want io.EOF", name, err)
			}
		}
	}

	// Regular materialized rows.
	r, err := conn.QueryContext(ctx, "SELECT i FROM range(10) t(i)", nil)
	if err != nil {
		t.Fatal(err)
	}
	checkRows("materialized", r)

	// Streaming rows.
	ds, err := conn.PrepareContext(ctx, "SELECT i FROM range(10) t(i)")
	if err != nil {
		t.Fatal(err)
	}
	stmt := ds.(*Stmt)
	defer stmt.Close() //nolint:errcheck
	sr, err := stmt.QueryStreamContext(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	checkRows("streaming", sr)
}

func TestDetachedRowsHaveIndependentLifetimes(t *testing.T) {
	ctx := context.Background()
	connector, err := NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer connector.Close()
	conn, err := connector.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ds, err := conn.(*Conn).PrepareContext(ctx, "SELECT i FROM range(2) t(i) ORDER BY i")
	if err != nil {
		t.Fatal(err)
	}
	stmt := ds.(*Stmt)
	results := make([]driver.Rows, 2)
	for i := range results {
		results[i], err = stmt.QueryDetachedContext(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer results[i].Close()
	}
	if err := stmt.Close(); err != nil {
		t.Fatal(err)
	}
	for want := range int64(2) {
		for i, r := range results {
			row := make([]driver.Value, 1)
			if err := r.Next(row); err != nil || row[0] != want {
				t.Fatalf("result %d: %v %v", i, row, err)
			}
		}
	}
}
