package pgwire

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
)

func TestShutdownClosesIdleClientsAndDrainsQuery(t *testing.T) {
	ts := startServer(t)
	const query = "SELECT 42"
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	ts.srv.beforePrepare = func(ctx context.Context, text string) {
		if text == query {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}
	active := ts.admin(t, pgx.QueryExecModeSimpleProtocol)
	idle := ts.admin(t, pgx.QueryExecModeSimpleProtocol)
	starting, err := net.DialTimeout("tcp", ts.addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer starting.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	queryDone := make(chan error, 1)
	var got int
	go func() {
		queryDone <- active.QueryRow(ctx, query).Scan(&got)
	}()
	select {
	case <-entered:
	case err := <-queryDone:
		t.Fatalf("query missed preparation hook: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	done := make(chan error, 1)
	go func() { done <- ts.srv.Shutdown(ctx) }()
	for _, conn := range []net.Conn{idle.PgConn().Conn(), starting} {
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
			t.Fatalf("idle or starting connection did not close: %v", err)
		}
	}
	select {
	case err := <-done:
		t.Fatalf("shutdown returned with an active query: %v", err)
	default:
	}
	resume()
	if err := <-queryDone; err != nil || got != 42 {
		t.Fatalf("drained query returned %d, %v", got, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := len(ts.srv.Sessions()); n != 0 {
		t.Fatalf("shutdown left %d sessions", n)
	}
}

func TestShutdownDeadlineInterruptsDuckDB(t *testing.T) {
	ts := startServer(t)
	conn := ts.admin(t, pgx.QueryExecModeSimpleProtocol)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := conn.Exec(ctx, slowQuery)
		done <- err
	}()
	for len(ts.srv.RunningStatements()) == 0 {
		select {
		case err := <-done:
			t.Fatalf("slow query ended before shutdown: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	grace, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	if err := ts.srv.Shutdown(grace); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown error = %v", err)
	}
	if n := len(ts.srv.Sessions()); n != 0 {
		t.Fatalf("shutdown left %d sessions", n)
	}
	if err := <-done; err == nil || ctx.Err() != nil {
		t.Fatalf("query error = %v, client context = %v", err, ctx.Err())
	}
}

func TestShutdownJoinsSuspendedPortal(t *testing.T) {
	cs := startCatalogServer(t)
	mustExec(t, cs.admin, "ALTER USER igloo SET max_concurrent_statements=1")
	c := rawProtocol(t, cs.testServer.admin(t, pgx.QueryExecModeExec))
	c.expect('T', "", &pgproto3.Query{String: "BEGIN"})
	r := c.expect('T', "", &pgproto3.Parse{Name: "s", Query: "SELECT * FROM range(1000)"},
		&pgproto3.Bind{PreparedStatement: "s", DestinationPortal: "open"},
		&pgproto3.Execute{Portal: "open", MaxRows: 1}, &pgproto3.Sync{})
	if r.suspended != 1 {
		t.Fatalf("expected a suspended portal: %+v", r)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := cs.srv.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if n := len(cs.srv.Sessions()); n != 0 {
		t.Fatalf("%d sessions still open", n)
	}
	if m := cs.srv.workload.Memory(); m.Running != 0 || m.Waiting != 0 || m.Reserved != 0 {
		t.Fatalf("left workload reservations: %+v", m)
	}
}
