package wire

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func writeStartup(t *testing.T, c net.Conn) {
	t.Helper()
	// Protocol 3.0 (0x00030000) + "user\x00test\x00\x00"
	body := []byte{0x00, 0x03, 0x00, 0x00}
	body = append(body, "user\x00test\x00\x00"...)
	pkt := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(pkt[:4], uint32(len(pkt)))
	copy(pkt[4:], body)
	if _, err := c.Write(pkt); err != nil {
		t.Fatalf("write startup: %v", err)
	}
}

func readUntilReady(t *testing.T, c net.Conn) {
	t.Helper()
	hdr := make([]byte, 5)
	for {
		if _, err := io.ReadFull(c, hdr); err != nil {
			t.Fatalf("read msg header: %v", err)
		}
		n := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
		if n > 0 {
			buf := make([]byte, n)
			if _, err := io.ReadFull(c, buf); err != nil {
				t.Fatalf("read msg body: %v", err)
			}
		}
		if hdr[0] == 'Z' {
			return
		}
	}
}

func writeSimpleQuery(t *testing.T, c net.Conn, sql string) {
	t.Helper()
	body := append([]byte(sql), 0)
	pkt := make([]byte, 1+4+len(body))
	pkt[0] = 'Q'
	binary.BigEndian.PutUint32(pkt[1:5], uint32(4+len(body)))
	copy(pkt[5:], body)
	if _, err := c.Write(pkt); err != nil {
		t.Fatalf("write query: %v", err)
	}
}

func TestCommandPanicRecoversAndClosesConnection(t *testing.T) {
	var logs syncBuffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError}))

	closedCh := make(chan struct{}, 2)
	srv, err := NewServer(func(ctx context.Context, query Query) (PreparedStatements, error) {
		if strings.Contains(query.Query, "PANIC_NOW") {
			panic("boom in query handler")
		}
		return Prepared(NewStatement(func(ctx context.Context, writer DataWriter, parameters []Parameter) error {
			return writer.Complete("OK")
		})), nil
	}, Logger(logger), CloseConn(func(ctx context.Context) error {
		closedCh <- struct{}{}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ln)
	}()

	// Connection 1 triggers a panic in command handling.
	c1, err := net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = c1.SetDeadline(time.Now().Add(5 * time.Second))
	writeStartup(t, c1)
	readUntilReady(t, c1)
	writeSimpleQuery(t, c1, "SELECT PANIC_NOW")

	// Connection 1 must be closed by the server after recovering.
	var one [1]byte
	if _, err := c1.Read(one[:]); err == nil {
		t.Fatal("expected connection 1 to close after panic")
	}
	_ = c1.Close()

	select {
	case <-closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected CloseConn hook to run after recovered panic")
	}

	// Connection 2 on the same server must still work normally.
	c2, err := net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = c2.SetDeadline(time.Now().Add(5 * time.Second))
	writeStartup(t, c2)
	readUntilReady(t, c2)
	writeSimpleQuery(t, c2, "SELECT 1")
	readUntilReady(t, c2)
	_ = c2.Close()

	// Shutdown/Close must not deadlock on leaked srv.wg from the panicked command.
	closeDone := make(chan error, 1)
	go func() { closeDone <- srv.Close() }()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("srv.Close: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("srv.Close deadlocked after panic recovery (wg leak)")
	}
	srv.Wait()
	if err := <-serveDone; err != nil {
		t.Fatalf("srv.Serve: %v", err)
	}

	if got := logs.String(); !strings.Contains(got, "boom in query handler") {
		t.Fatalf("expected panic to be logged, got logs: %q", got)
	}
}

func TestSessionPanicRecoversInServe(t *testing.T) {
	var logs syncBuffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError}))

	srv, err := NewServer(nil, Logger(logger), SessionMiddleware(func(ctx context.Context) (context.Context, error) {
		panic("boom in session hook")
	}))
	if err != nil {
		t.Fatal(err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()

	c, err := net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	writeStartup(t, c)
	// Server writes AuthOk/ParameterStatus before SessionMiddleware panics, then closes the connection.
	if _, err := io.ReadAll(c); err != nil {
		t.Fatalf("expected clean EOF on connection close after session panic, got: %v", err)
	}
	_ = c.Close()

	if err := srv.Close(); err != nil {
		t.Fatalf("srv.Close: %v", err)
	}
	srv.Wait()
	if got := logs.String(); !strings.Contains(got, "boom in session hook") {
		t.Fatalf("expected session panic to be logged, got logs: %q", got)
	}
}
