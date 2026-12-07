//go:build darwin || dragonfly || freebsd || netbsd || openbsd

package pgwire

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// EV_EOF on a socket's read filter reports a peer shutdown even when unread
// bytes, such as a TLS close_notify, are still queued ahead of the FIN.
func socketClosed(socket syscall.RawConn) bool {
	closed := false
	err := socket.Control(func(fd uintptr) {
		kq, err := unix.Kqueue()
		if err != nil {
			return
		}
		defer unix.Close(kq) //nolint:errcheck
		var change, event [1]unix.Kevent_t
		unix.SetKevent(&change[0], int(fd), unix.EVFILT_READ, unix.EV_ADD)
		n, err := unix.Kevent(kq, change[:], event[:], &unix.Timespec{})
		closed = err == nil && n == 1 && event[0].Flags&unix.EV_EOF != 0
	})
	return closed || err != nil
}
