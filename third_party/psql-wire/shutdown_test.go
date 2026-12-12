package wire

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"
)

func shutdownServer(t *testing.T, fn PreparedStatementFn, options ...OptionFn) (*Server, net.Listener, <-chan error) {
	t.Helper()
	options = append(options, Logger(slog.New(slog.DiscardHandler)))
	srv, err := NewServer(func(context.Context, Query) (PreparedStatements, error) {
		return Prepared(NewStatement(fn)), nil
	}, options...)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_ = srv.Shutdown(ctx)
	})
	return srv, ln, served
}

func shutdownClient(t *testing.T, ln net.Listener) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp", ln.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	writeStartup(t, c)
	readUntilReady(t, c)
	return c
}

func TestShutdownDrainsCommandAndJoinsCleanup(t *testing.T) {
	entered, finish := make(chan struct{}), make(chan struct{})
	closing, release := make(chan struct{}), make(chan struct{})
	finishCommand := sync.OnceFunc(func() { close(finish) })
	releaseCleanup := sync.OnceFunc(func() { close(release) })
	defer finishCommand()
	defer releaseCleanup()
	commands := 0
	srv, ln, served := shutdownServer(t, func(ctx context.Context, w DataWriter, _ []Parameter) error {
		commands++
		if commands == 1 {
			close(entered)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-finish:
			return w.Complete("OK")
		}
	}, WithShutdownTimeout(0), CloseConn(func(context.Context) error {
		close(closing)
		<-release
		return nil
	}))
	c := shutdownClient(t, ln)
	writeSimpleQuery(t, c, "active")
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("command did not start")
	}
	writeSimpleQuery(t, c, "must not run")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- srv.Shutdown(ctx) }()
	select {
	case err := <-served:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("listener did not stop")
	}
	select {
	case err := <-done:
		t.Fatalf("returned during command: %v", err)
	default:
	}
	finishCommand()
	readUntilReady(t, c)
	select {
	case <-closing:
	case <-ctx.Done():
		t.Fatal("did not close session after command")
	}
	select {
	case err := <-done:
		t.Fatalf("returned during CloseConn: %v", err)
	default:
	}
	releaseCleanup()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if commands != 1 {
		t.Fatalf("ran %d commands, including buffered work after shutdown", commands)
	}
}

func TestShutdownTimeoutCancelsAndJoinsHandler(t *testing.T) {
	entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	srv, ln, _ := shutdownServer(t, func(ctx context.Context, _ DataWriter, _ []Parameter) error {
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-release
		return ctx.Err()
	}, WithShutdownTimeout(50*time.Millisecond))
	c := shutdownClient(t, ln)
	writeSimpleQuery(t, c, "wait for cancellation")
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("command did not start")
	}
	done := make(chan error, 1)
	go func() { done <- srv.Shutdown(t.Context()) }()
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout did not cancel command")
	}
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("socket still open after timeout: %v", err)
	}
	select {
	case err := <-done:
		t.Fatalf("returned before canceled command exited: %v", err)
	default:
	}
	unblock()
	if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown error = %v", err)
	}
}

func TestShutdownClosesLateListener(t *testing.T) {
	srv, err := NewServer(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err := srv.Serve(ln); err != nil {
		t.Fatal(err)
	}
	if err := ln.Close(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Serve left listener open: %v", err)
	}
}
