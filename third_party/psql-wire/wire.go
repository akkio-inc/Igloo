package wire

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	psqlerr "github.com/jeroenrinzema/psql-wire/errors"
	"github.com/jeroenrinzema/psql-wire/pkg/buffer"
	"github.com/jeroenrinzema/psql-wire/pkg/types"
)

type contextKey string

const sessionKey contextKey = "pgsession"

// GetSession retrieves the session from the context.
// The first return value is the session object, which can be used to access all session data.
// The second return value indicates whether the session was found in the context.
func GetSession(ctx context.Context) (*Session, bool) {
	session, ok := ctx.Value(sessionKey).(*Session)
	return session, ok
}

// GetAttribute retrieves a custom attribute from the session by key.
// The first return value is the attribute value, which will be nil if the attribute doesn't exist.
// The second return value indicates whether the attribute was found.
//
// Example:
//
//	tenantID, ok := wire.GetAttribute(ctx, "tenant_id")
//	if ok {
//	    // Use tenantID
//	}
func GetAttribute(ctx context.Context, key string) (interface{}, bool) {
	session, ok := GetSession(ctx)
	if !ok {
		return nil, false
	}

	value, exists := session.Attributes[key]
	return value, exists
}

// SetAttribute sets a custom attribute in the session.
// The key is the attribute name, and value can be any type.
// Returns true if the attribute was set successfully, false if the session wasn't found.
//
// Example:
//
//	wire.SetAttribute(ctx, "tenant_id", "tenant-123")
func SetAttribute(ctx context.Context, key string, value interface{}) bool {
	session, ok := GetSession(ctx)
	if !ok {
		return false
	}

	session.Attributes[key] = value
	return true
}

// ListenAndServe opens a new Postgres server using the given address and
// default configurations. The given handler function is used to handle simple
// queries. This method should be used to construct a simple Postgres server for
// testing purposes or simple use cases.
func ListenAndServe(address string, handler ParseFn) error {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))

	server, err := NewServer(handler, Logger(logger))
	if err != nil {
		return err
	}

	return server.ListenAndServe(address)
}

// NewServer constructs a new Postgres server using the given address and server options.
func NewServer(parse ParseFn, options ...OptionFn) (*Server, error) {
	srv := &Server{
		parse:           parse,
		logger:          slog.Default(),
		closer:          make(chan struct{}),
		connections:     make(map[*serverConn]struct{}),
		ClientAuth:      tls.NoClientCert,
		Statements:      DefaultStatementCacheFn,
		Portals:         DefaultPortalCacheFn,
		Session:         func(ctx context.Context) (context.Context, error) { return ctx, nil },
		ShutdownTimeout: 1 * time.Second,
	}

	for _, option := range options {
		err := option(srv)
		if err != nil {
			return nil, fmt.Errorf("unexpected error while attempting to configure a new server: %w", err)
		}
	}

	return srv, nil
}

// Server contains options for listening to an address.
type Server struct {
	// Serialize shutdown with admission of listeners and connections.
	// Commands check closing without contending on a server-wide lock.
	closingMu        sync.Mutex
	closing          atomic.Bool
	connections      map[*serverConn]struct{}
	wg               sync.WaitGroup // Serve loops and listener closers
	connWg           sync.WaitGroup // through session cleanup and socket close
	logger           *slog.Logger
	Auth             AuthStrategy
	BackendKeyData   BackendKeyDataFunc
	CancelRequest    CancelRequestFn
	BufferedMsgSize  int
	Parameters       Parameters
	TLSConfig        *tls.Config
	ClientAuth       tls.ClientAuthType
	parse            ParseFn
	Session          SessionHandler
	Statements       func() StatementCache
	Portals          func() PortalCache
	CloseConn        CloseFn
	TerminateConn    CloseFn
	FlushConn        FlushFn
	SyncConn         SyncFn
	CommandError     func(context.Context, error)
	ParallelPipeline ParallelPipelineConfig
	ErrorSanitizer   func(error) error
	TxStatus         TxStatusFn
	Version          string
	ShutdownTimeout  time.Duration
	typeExtension    func(*pgtype.Map)
	closer           chan struct{}
}

// ListenAndServe opens a new Postgres server on the preconfigured address and
// starts accepting and serving incoming client connections.
func (srv *Server) ListenAndServe(address string) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}

	return srv.Serve(listener)
}

// Serve accepts and serves incoming Postgres client connections using the
// preconfigured configurations. The given listener will be closed once the
// server is gracefully closed.
func (srv *Server) Serve(listener net.Listener) error {
	srv.closingMu.Lock()
	if srv.closing.Load() {
		// Don't start serving if we're already shutting down or shut down.
		srv.closingMu.Unlock()
		_ = listener.Close()
		return nil
	}
	srv.wg.Add(1)
	srv.closingMu.Unlock()

	defer srv.wg.Done()

	srv.logger.Info("serving incoming connections", slog.String("addr", listener.Addr().String()))
	srv.wg.Go(func() {
		<-srv.closer

		srv.logger.Info("closing server")

		err := listener.Close()
		if err != nil {
			srv.logger.Error("unexpected error while attempting to close the net listener", "err", err)
		}
	})

	for {
		conn, err := listener.Accept()
		if errors.Is(err, net.ErrClosed) {
			return nil
		}

		if err != nil {
			return err
		}

		srv.closingMu.Lock()
		if srv.closing.Load() {
			srv.closingMu.Unlock()
			_ = conn.Close()
			return nil
		}
		ctx, cancel := context.WithCancel(context.Background())
		c := &serverConn{conn: conn, cancel: cancel}
		srv.connections[c] = struct{}{}
		srv.connWg.Go(func() {
			defer func() {
				cancel()
				srv.closingMu.Lock()
				delete(srv.connections, c)
				srv.closingMu.Unlock()
			}()
			err := srv.serve(ctx, c)
			if err != nil {
				if srv.isNormalConnectionClosure(err) {
					srv.logger.Debug("client connection closed", "err", err)
				} else {
					srv.logger.Error("an unexpected error got returned while serving a client connection", "err", err)
				}
			}
		})
		srv.closingMu.Unlock()
	}
}

// newTypeMap creates a fresh pgtype.Map with any configured type extensions applied.
func (srv *Server) newTypeMap() *pgtype.Map {
	m := pgtype.NewMap()
	if srv.typeExtension != nil {
		srv.typeExtension(m)
	}
	return m
}

type serverConn struct {
	conn   net.Conn // raw socket, even after TLS negotiation
	cancel context.CancelFunc
	active atomic.Bool // executing a command
}

// setActive fences both sides of the blocking read. Once shutdown starts,
// never accept a buffered command or go back to waiting for another one.
func (srv *Server) setActive(c *serverConn, active bool) bool {
	// Publish before checking closing so Drain either observes an active
	// command or prevents the command from starting.
	c.active.Store(active)
	return !srv.closing.Load()
}

func (srv *Server) serve(ctx context.Context, c *serverConn) (err error) {
	conn := c.conn
	defer func() {
		if r := recover(); r != nil {
			srv.logger.Error("panic while serving client connection", "panic", r, "stack", string(debug.Stack()))
			err = fmt.Errorf("panic while serving client connection: %v", r)
		}
	}()
	defer conn.Close() //nolint:errcheck

	// Create a per-connection pgx Map to avoid concurrent map writes
	// Each connection gets its own type map instance to prevent race conditions
	// when multiple goroutines access the same map concurrently during query execution
	ctx = setTypeInfo(ctx, srv.newTypeMap())
	ctx = setRemoteAddress(ctx, conn.RemoteAddr())
	ctx = context.WithValue(ctx, ctxConn{}, conn)

	srv.logger.Debug("serving a new client connection")

	conn, version, reader, err := srv.Handshake(conn)
	if err != nil {
		return err
	}
	ctx = setTLS(ctx, conn)

	if version == types.VersionCancel {
		return conn.Close()
	}

	srv.logger.Debug("handshake successful, validating authentication")

	writer := buffer.NewWriter(srv.logger, conn)
	writer.ErrorSanitizer = srv.ErrorSanitizer

	// A differing major protocol version cannot be negotiated down, so reject
	// it before consuming the rest of the startup packet. Only the minor
	// version is negotiable (handled below).
	err = srv.checkProtocolVersion(writer, version)
	if err != nil {
		return err
	}

	ctx, unrecognizedOptions, err := srv.readClientParameters(ctx, reader)
	if err != nil {
		return err
	}

	// A NegotiateProtocolVersion message must be sent (when applicable) after
	// the startup packet has been consumed but before the authentication
	// request, matching the message ordering used by the PostgreSQL backend.
	err = srv.writeProtocolVersionNegotiation(writer, version, unrecognizedOptions)
	if err != nil {
		return err
	}

	ctx, err = srv.handleAuth(ctx, reader, writer)
	if err != nil {
		return err
	}

	// Send BackendKeyData if a BackendKeyDataFunc is configured
	if srv.BackendKeyData != nil {
		srv.logger.Debug("sending backend key data")
		processID, secretKey := srv.BackendKeyData(ctx)
		err = writeBackendKeyData(writer, processID, secretKey)
		if err != nil {
			return err
		}
	}

	srv.logger.Debug("connection authenticated, writing server parameters")

	ctx, err = srv.writeParameters(ctx, writer, srv.Parameters)
	if err != nil {
		return err
	}

	ctx, err = srv.Session(ctx)
	if err != nil {
		// Tell the client why, as a failed authentication does.
		_ = WriteUnterminatedError(writer, psqlerr.WithSeverity(err, psqlerr.LevelFatal))
		return err
	}

	if srv.CloseConn != nil {
		defer func() {
			if err := srv.CloseConn(ctx); err != nil {
				srv.logger.Error("unexpected error while attempting to close connection", "err", err)
			}
		}()
	}

	session := &Session{
		Server:           srv,
		Statements:       srv.Statements(),
		Portals:          srv.Portals(),
		Attributes:       make(map[string]interface{}),
		ParallelPipeline: srv.ParallelPipeline,
	}

	if srv.ParallelPipeline.Enabled {
		session.ResponseQueue = NewResponseQueue()
	}

	ctx = context.WithValue(ctx, sessionKey, session)

	return session.consumeCommands(ctx, conn, reader, writer, c)
}

// Close lets outstanding commands finish and waits for all sessions to close.
func (srv *Server) Close() error {
	return srv.Drain(context.Background())
}

// Shutdown limits the grace period to the shorter of the caller's deadline
// and ShutdownTimeout. A zero ShutdownTimeout leaves it up to the caller.
func (srv *Server) Shutdown(ctx context.Context) error {
	if srv.ShutdownTimeout != 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, srv.ShutdownTimeout)
		defer cancel()
	}
	return srv.Drain(ctx)
}

// Drain uses the caller's grace period. Expiry interrupts running commands
// and blocked I/O, but never lets the caller tear down resources still in use.
func (srv *Server) Drain(ctx context.Context) error {
	srv.closingMu.Lock()
	if !srv.closing.Swap(true) {
		close(srv.closer)
	}
	srv.closingMu.Unlock()
	srv.closeConnections(false)

	done := make(chan struct{})
	go func() {
		srv.wg.Wait()
		srv.connWg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		srv.closeConnections(true)
		<-done
		return ctx.Err()
	}
}

func (srv *Server) closeConnections(force bool) {
	srv.closingMu.Lock()
	var closing []*serverConn
	for c := range srv.connections {
		if force || !c.active.Load() {
			closing = append(closing, c)
		}
	}
	srv.closingMu.Unlock()
	for _, c := range closing {
		c.cancel()
		_ = c.conn.Close()
	}
}

// Wait blocks until all connection-serving goroutines have finished. This is
// intended to be called at the end of a test, so no go-routines are lingering.
// This can block indefinitely if not all clients have disconnected.
func (srv *Server) Wait() {
	srv.connWg.Wait()
}

// isNormalConnectionClosure checks if an error represents a normal client connection closure
// that shouldn't be logged as an error.
func (srv *Server) isNormalConnectionClosure(err error) bool {
	// Check for conn closed or conn termination normally
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		return true
	}

	// Check for syscall errors that indicate normal connection closure
	var errno syscall.Errno
	if errors.As(err, &errno) {
		switch errno {
		case syscall.EPIPE, syscall.ECONNRESET:
			return true
		}
	}

	return false
}
