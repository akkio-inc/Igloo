package duckdb

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"sync"
	"testing"
)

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
		wg.Wait()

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
