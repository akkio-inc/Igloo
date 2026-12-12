package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// Run the real entry points in child processes. The engine installs process
// signal handlers, and these tests must not use the caller's configuration.
func TestShutdownEntrypoints(t *testing.T) {
	const roleKey = "IGLOO_TEST_SHUTDOWN_ROLE"
	if role := os.Getenv(roleKey); role != "" {
		addr := os.Getenv("IGLOO_HTTP_ADDR")
		if role == "signal" {
			addr = os.Getenv("IGLOO_LISTEN_ADDR")
			testShutdownSignal(t, addr)
		} else {
			run := map[string]func() error{"server": serve, "worker": serveWorker, "gateway": serveGateway}[role]
			if err := run(); !errors.Is(err, syscall.EADDRINUSE) {
				t.Fatalf("%s startup error = %v, want occupied port", role, err)
			}
		}
		// Do this in the child. Process exit would mask a leaked listener.
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatalf("first listener still open: %v", err)
		}
		_ = ln.Close()
		return
	}
	for _, role := range []string{"server", "worker", "gateway", "signal"} {
		t.Run(role, func(t *testing.T) {
			ext := os.Getenv("IGLOO_TEST_EXTENSION_DIR")
			if role == "worker" && ext == "" {
				t.Skip("IGLOO_TEST_EXTENSION_DIR not set")
			}
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			addr := ln.Addr().String()
			_ = ln.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestShutdownEntrypoints$")
			for _, env := range os.Environ() {
				if !strings.HasPrefix(env, "IGLOO_") {
					cmd.Env = append(cmd.Env, env)
				}
			}
			// Force a late bind failure by sharing a port with the health listener.
			httpAddr := addr
			if role == "signal" {
				httpAddr = "127.0.0.1:0"
			}
			cmd.Env = append(cmd.Env, roleKey+"="+role,
				"IGLOO_DUCKDB_TEMP_DIR="+t.TempDir(), "IGLOO_DUCKDB_THREADS=2", "IGLOO_DUCKDB_MEMORY_LIMIT=512MB",
				"IGLOO_DUCKDB_EXTENSION_DIR="+ext, "IGLOO_ADMIN_PASSWORD="+strongPassword,
				"IGLOO_CONSOLE_ADDR=127.0.0.1:0", "IGLOO_FLIGHT_ADDR=127.0.0.1:0",
				"IGLOO_LISTEN_ADDR="+addr, "IGLOO_HTTP_ADDR="+httpAddr, "IGLOO_WORKER_LISTEN_ADDR="+addr,
				"IGLOO_WORKER_SECRET="+strings.Repeat("a", 32), "IGLOO_WAREHOUSE_LOCATION=s3://shutdown-test/",
				"IGLOO_WORKER_SPOT_NOTICE=off", "IGLOO_S3_ACCESS_KEY_ID=test", "IGLOO_S3_SECRET_ACCESS_KEY=test",
				"IGLOO_GATEWAY_LISTEN_ADDR="+addr, "IGLOO_GATEWAY_HTTP_ADDR="+addr,
				"IGLOO_GATEWAY_COMPUTE=command", "IGLOO_GATEWAY_BACKEND=127.0.0.1:5432",
				"IGLOO_GATEWAY_START_COMMAND=true", "IGLOO_GATEWAY_STOP_COMMAND=true")
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("%s: %v\n%s", role, err, out)
			}
		})
	}
}

func testShutdownSignal(t *testing.T, addr string) {
	done := make(chan error, 1)
	go func() { done <- serve() }()
	for {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			defer conn.Close()
			break
		}
		select {
		case err := <-done:
			t.Fatalf("server exited before signal: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	child, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	defer child.Release()
	if err := child.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestShutdownListenerFailureCancelsAndJoinsHTTP(t *testing.T) {
	s := newServers()
	entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	returned := make(chan struct{})
	s.addHTTP("health", newHealthHTTPServer("127.0.0.1:0", http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		defer close(returned)
		close(entered)
		<-r.Context().Done()
		close(canceled)
		<-release
	})))
	failure := errors.New("listener failed")
	s.add("other", "127.0.0.1:0", func(ln net.Listener) error {
		defer ln.Close()
		<-entered
		return failure
	})
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	request := make(chan error, 1)
	go func() {
		resp, err := client.Get("http://" + s.listeners[0].addr)
		if resp != nil {
			_ = resp.Body.Close()
		}
		request <- err
	}()
	select {
	case err := <-s.errc:
		if !errors.Is(err, failure) {
			t.Fatal(err)
		}
	case err := <-request:
		t.Fatalf("request ended early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("no listener error")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.shutdown(ctx) }()
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not receive cancellation")
	}
	if err := <-request; err == nil {
		t.Fatal("expected the server to close the connection")
	}
	select {
	case err := <-done:
		t.Fatalf("returned while canceled handler still owned the engine: %v", err)
	default:
	}
	unblock()
	if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown error = %v", err)
	}
	select {
	case <-returned:
	default:
		t.Fatal("handler still running")
	}
}

func TestShutdownDrainsConcurrently(t *testing.T) {
	s := newServers()
	started := make(chan struct{})
	other := make(chan struct{})
	s.addHTTP("console", newHealthHTTPServer("127.0.0.1:0", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-other:
			_, _ = io.WriteString(w, "finished")
		case <-r.Context().Done():
		}
	})))
	// The handler can only complete once the second drain begins.
	s.drains = append(s.drains, func(context.Context) error { close(other); return nil })
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	result := make(chan string, 1)
	go func() {
		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Get("http://" + s.listeners[0].addr)
		if err != nil {
			result <- err.Error()
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		result <- string(body)
	}()
	select {
	case <-started:
	case err := <-result:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := s.shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if got := <-result; got != "finished" {
		t.Fatalf("response = %q", got)
	}
}
