//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package pgwire

import (
	"io"
	"net"
	"testing"
	"time"
)

func TestClientGoneWithUnreadBytes(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	client, err := net.Dial("tcp4", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	socket := clientSocket(server)
	const pending = "unread"
	if _, err := io.WriteString(client, pending); err != nil {
		t.Fatal(err)
	}
	if socketClosed(socket) {
		t.Fatal("unread data on an open socket signaled a disconnect")
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if !comesTrue(time.Second, func() bool { return socketClosed(socket) }) {
		t.Fatal("the peer closed while its last bytes were still queued")
	}
	got, err := io.ReadAll(server)
	if err != nil || string(got) != pending {
		t.Fatalf("read after the disconnect check: %q, %v", got, err)
	}
}
