package pgwire

import (
	"context"
	"errors"
	"testing"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

// TestCancelAsStatementStarts: a statement canceled just before DuckDB starts
// it stops, so that its connection can close. Starting a statement clears an
// interrupt that came before it and hands the statement to DuckDB's threads:
// the driver returned the cancellation at that point and left them to run it.
// The bind hook cancels the statement there and waits for that interrupt.
func TestCancelAsStatementStarts(t *testing.T) {
	t.Parallel()
	srv := startServer(t).srv
	const endless = "SELECT count(*) FROM range(10000000000) a(i), range(1000) b(j) WHERE i + j < 0"
	for name, run := range map[string]func(context.Context, *duckdb.Stmt) error{
		"whole":     func(ctx context.Context, s *duckdb.Stmt) error { _, err := s.QueryContext(ctx, nil); return err },
		"streaming": func(ctx context.Context, s *duckdb.Stmt) error { _, err := s.QueryStreamContext(ctx, nil); return err },
		"exec":      func(ctx context.Context, s *duckdb.Stmt) error { _, err := s.ExecContext(ctx, nil); return err },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			conn, err := srv.engine.Connect(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			stmt, err := conn.PrepareContext(context.Background(), endless)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			conn.SetBindHold(func() func() {
				cancel()
				time.Sleep(2 * time.Millisecond) // the driver interrupts at once, and again 500 ms later
				return func() {}
			})
			if err := run(ctx, stmt.(*duckdb.Stmt)); !errors.Is(err, context.Canceled) {
				t.Errorf("the canceled statement: %v", err)
			}
			time.Sleep(100 * time.Millisecond) // DuckDB's threads take up what is left of it, if anything
			closed := make(chan struct{})
			go func() {
				_ = stmt.Close()
				_ = conn.Close()
				close(closed)
			}()
			select {
			case <-closed:
			case <-time.After(20 * time.Second):
				t.Error("the connection does not close: DuckDB still runs the canceled statement")
			}
		})
	}
}
