package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"

	"github.com/akkio-inc/igloo/internal/pgwire"
)

// servers owns a command's public listeners. Bind them all before admitting
// the first request. On any exit, drain them against one deadline.
type servers struct {
	listeners  []*endpoint
	errc       chan error
	serving    sync.WaitGroup
	background sync.WaitGroup
	drains     []func(context.Context) error
	sql        *pgwire.Server
}

type endpoint struct {
	name, addr string
	serve      func(net.Listener) error
}

func newServers() *servers {
	return &servers{errc: make(chan error, 1)}
}

func (s *servers) add(name, addr string, serve func(net.Listener) error) *endpoint {
	e := &endpoint{name: name, addr: addr, serve: serve}
	s.listeners = append(s.listeners, e)
	return e
}

func (s *servers) start() error {
	var bound []net.Listener
	for _, e := range s.listeners {
		ln, err := net.Listen("tcp", e.addr)
		if err != nil {
			for _, l := range bound {
				_ = l.Close()
			}
			return fmt.Errorf("%s: %w", e.name, err)
		}
		bound = append(bound, ln)
		e.addr = ln.Addr().String()
	}
	for i, e := range s.listeners {
		s.serving.Go(func() {
			err := e.serve(bound[i])
			if err != nil {
				err = fmt.Errorf("%s: %w", e.name, err)
			}
			// Only the first exit triggers shutdown. The remaining serve
			// loops must be able to return while shutdown is joining them.
			select {
			case s.errc <- err:
			default:
			}
		})
	}
	return nil
}

// shutdown runs after canceling background work, including on startup errors.
// Embedded SQL sessions belong to the other front ends and scheduled jobs.
func (s *servers) shutdown(ctx context.Context) error {
	var draining sync.WaitGroup
	errs := make([]error, len(s.drains))
	for i, drain := range s.drains {
		draining.Go(func() { errs[i] = drain(ctx) })
	}
	wait := func() {
		draining.Wait()
		s.background.Wait()
	}
	if s.sql != nil {
		err := s.sql.ShutdownAfter(ctx, wait)
		errs = append(errs, err)
	} else {
		wait()
	}
	s.serving.Wait()
	return errors.Join(errs...)
}

// addHTTP tracks handlers independently of their sockets. Server.Close
// unblocks I/O but does not wait for handlers to finish using the engine.
func (s *servers) addHTTP(name string, srv *http.Server) {
	base, cancel := context.WithCancel(context.Background())
	srv.BaseContext = func(net.Listener) context.Context { return base }
	handler := srv.Handler
	var admission sync.Mutex
	var handlers sync.WaitGroup
	srv.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		admission.Lock()
		if base.Err() != nil {
			admission.Unlock()
			http.Error(w, "shutting down", http.StatusServiceUnavailable)
			return
		}
		handlers.Add(1)
		admission.Unlock()
		defer handlers.Done()
		handler.ServeHTTP(w, r)
	})
	s.add(name, srv.Addr, func(ln net.Listener) error {
		var err error
		if srv.TLSConfig != nil {
			err = srv.ServeTLS(ln, "", "")
		} else {
			err = srv.Serve(ln)
		}
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	})
	s.drains = append(s.drains, func(ctx context.Context) error {
		err := srv.Shutdown(ctx)
		admission.Lock()
		cancel()
		admission.Unlock()
		if err != nil {
			err = errors.Join(err, srv.Close())
		}
		handlers.Wait()
		return err
	})
}

// runBackground starts work with a matching stop and join for every return
// path, including startup failures before the listeners are configured.
func runBackground(parent context.Context, run func(context.Context)) func() {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		run(ctx)
	}()
	return func() {
		cancel()
		<-done
	}
}
