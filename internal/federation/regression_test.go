package federation

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

func testRSAPublicKeyPEM(t *testing.T) []byte {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
}

func TestMySQLEmptyScrambleReturnsError(t *testing.T) {
	pubPEM := testRSAPublicKeyPEM(t)

	// 1. encryptPassword with empty scramble must return an error, not divide by zero.
	if _, err := encryptPassword("secret", nil, pubPEM); err == nil {
		t.Fatal("encryptPassword(nil scramble) succeeded, want error")
	}
	if _, err := encryptPassword("secret", []byte{}, pubPEM); err == nil {
		t.Fatal("encryptPassword(empty scramble) succeeded, want error")
	}
	// Sanity: non-empty scramble succeeds.
	if out, err := encryptPassword("secret", []byte("12345678901234567890"), pubPEM); err != nil || len(out) == 0 {
		t.Fatalf("encryptPassword(valid scramble) = (%d bytes, %v), want ciphertext", len(out), err)
	}

	// 2. authenticateMySQL with empty greeting scramble returns an error.
	p := &proxy{log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	c := Connection{Type: MySQL, User: "u", Password: "pw", Database: "db", TLS: TLSDisable}
	c1, c2 := net.Pipe()
	defer c1.Close() //nolint:errcheck
	defer c2.Close() //nolint:errcheck
	up := &packetConn{conn: c1, r: bufio.NewReader(c1), w: c1}
	g := &mysqlGreeting{
		version:  "8.4.0",
		caps:     capProtocol41 | capSecureConnection | capPluginAuth,
		plugin:   "caching_sha2_password",
		scramble: nil,
	}
	if err := p.authenticateMySQL(up, g, c, g.caps, &handshakeResponse{charset: 45}); err == nil {
		t.Fatal("authenticateMySQL with empty greeting scramble succeeded, want error")
	}

	// 3. authenticateMySQL on 0xfe AuthSwitchRequest with empty scramble returns an error.
	s1, s2 := net.Pipe()
	defer s1.Close() //nolint:errcheck
	defer s2.Close() //nolint:errcheck
	srvConn := &packetConn{conn: s2, r: bufio.NewReader(s2), w: s2}
	errCh := make(chan error, 1)
	go func() {
		// Read client's initial handshake response packet.
		if _, _, err := srvConn.readPacket(); err != nil {
			errCh <- err
			return
		}
		// Send AuthSwitchRequest (0xfe) for sha256_password with empty scramble.
		pkt := append([]byte{0xfe}, "sha256_password\x00"...)
		errCh <- srvConn.writePacket(2, pkt)
	}()

	g2 := &mysqlGreeting{
		version:  "8.4.0",
		caps:     capProtocol41 | capSecureConnection | capPluginAuth,
		plugin:   nativePasswordPlugin,
		scramble: []byte("12345678901234567890"),
	}
	if err := p.authenticateMySQL(&packetConn{conn: s1, r: bufio.NewReader(s1), w: s1}, g2, c, g2.caps, &handshakeResponse{charset: 45}); err == nil {
		t.Fatal("authenticateMySQL with empty AuthSwitch scramble succeeded, want error")
	}
	if err := <-errCh; err != nil {
		t.Fatalf("mock MySQL server: %v", err)
	}
}

type panicConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *panicConn) Read([]byte) (int, error) {
	panic("boom in proxy client read")
}

func (c *panicConn) SetDeadline(time.Time) error { return nil }

func (c *panicConn) Close() error {
	c.closed.Store(true)
	return nil
}

func TestProxyHandleRecoversPanicAndClosesConn(t *testing.T) {
	var buf bytes.Buffer
	connCfg := Connection{Type: Postgres, ConnectTimeout: time.Second}
	p := &proxy{
		attached: connCfg,
		current:  connCfg,
		log:      slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelError})),
	}
	pc := &panicConn{}
	p.handle(pc)

	if !pc.closed.Load() {
		t.Fatal("expected client connection to be closed after recovered panic")
	}
	if got := buf.String(); !strings.Contains(got, "boom in proxy client read") {
		t.Fatalf("expected panic to be logged, got %q", got)
	}
}

func TestIcebergStorageConfigValidatesADLSHost(t *testing.T) {
	c := Connection{Type: Iceberg}
	in := map[string]string{
		"adls.sas-token.acct.dfs.core.windows.net":          "good1",
		"adls.sas-token.acct.blob.core.windows.net":         "good2",
		"adls.sas-token.evil.com?.dfs.core.windows.net":     "bad-query",
		"adls.sas-token.evil.com@.blob.core.windows.net":    "bad-userinfo",
		"adls.sas-token.evil.com/path.dfs.core.windows.net": "bad-slash",
		"adls.sas-token.evil.com:443.dfs.core.windows.net":  "bad-port",
		"adls.sas-token..dfs.core.windows.net":              "bad-leading-dot",
		"adls.sas-token.evil.com":                           "bad-suffix",
	}
	got := storageConfig(c, in)
	if got["adls.sas-token.acct.dfs.core.windows.net"] != "good1" {
		t.Errorf("valid dfs host dropped: %v", got)
	}
	if got["adls.sas-token.acct.blob.core.windows.net"] != "good2" {
		t.Errorf("valid blob host dropped: %v", got)
	}
	for k := range got {
		if k != "adls.sas-token.acct.dfs.core.windows.net" && k != "adls.sas-token.acct.blob.core.windows.net" {
			t.Errorf("invalid ADLS key was allowed through: %q", k)
		}
	}
}

func TestIcebergInspectValidatesMetadataLocation(t *testing.T) {
	p := &icebergProxy{
		locs: newLocationRules([]string{"s3://warehouse/"}, false),
	}
	c := Connection{Type: Iceberg}

	// Valid metadata-location passes.
	okBody := []byte(`{
		"metadata-location": "s3://remote/table/metadata/v1.metadata.json",
		"metadata": {"location": "s3://remote/table"}
	}`)
	if _, _, err := p.inspect(c, okBody, nil); err != nil {
		t.Fatalf("valid metadata-location rejected: %v", err)
	}

	// Traversal, query/fragment, and percent-encoded metadata-location must be rejected.
	for _, bad := range []string{
		"s3://remote/table/metadata/../../secret/v1.metadata.json",
		"s3://remote/table/metadata/./v1.metadata.json",
		"s3://remote/table/metadata/v1.metadata.json?x=1",
		"s3://remote/table/metadata/v1.metadata.json#frag",
		"s3://remote/table/metadata/v1%2e%2e.json",
	} {
		body := []byte(`{"metadata-location": "` + bad + `", "metadata": {"location": "s3://remote/table"}}`)
		if _, _, err := p.inspect(c, body, nil); err == nil {
			t.Errorf("malicious metadata-location %q was accepted", bad)
		}
	}
}

func TestIcebergFetchTokenRememberedByScrub(t *testing.T) {
	var n atomic.Int32
	tokValues := []string{
		"oauth-secret-access-token-one-111111",
		"oauth-secret-access-token-two-222222",
		"oauth-secret-access-token-three-333333",
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		idx := int(n.Add(1)) - 1
		if idx >= len(tokValues) {
			idx = len(tokValues) - 1
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"` + tokValues[idx] + `","expires_in":3600}`))
	}))
	defer srv.Close()

	c := Connection{
		Name:         "test-oauth",
		Type:         Iceberg,
		QueryTimeout: 5 * time.Second,
		Iceberg: IcebergSettings{
			Endpoint:        srv.URL,
			OAuth2ServerURI: srv.URL + "/oauth/token",
		},
	}
	p := &icebergProxy{name: c.Name}
	settings := catalogSettings{Connection: c, client: srv.Client()}

	tok1, err := p.fetchToken(context.Background(), settings, "id:secret-cred-12345")
	if err != nil {
		t.Fatal(err)
	}
	if tok1.value != tokValues[0] {
		t.Fatalf("got token %q, want %q", tok1.value, tokValues[0])
	}
	if scrubbed := Scrub("failed with " + tok1.value); strings.Contains(scrubbed, tok1.value) || !strings.Contains(scrubbed, "***") {
		t.Fatalf("Scrub did not redact OAuth access token: %q", scrubbed)
	}

	// Renew twice more: newest two tokens stay scrubbed and the oldest is evicted.
	if _, err := p.fetchToken(context.Background(), settings, "id:secret-cred-12345"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.fetchToken(context.Background(), settings, "id:secret-cred-12345"); err != nil {
		t.Fatal(err)
	}
	if scrubbed := Scrub("x " + tokValues[1] + " " + tokValues[2]); strings.Contains(scrubbed, tokValues[1]) || strings.Contains(scrubbed, tokValues[2]) {
		t.Fatalf("Scrub missed recent rotated tokens: %q", scrubbed)
	}
	if _, stillPresent := tokens.Load(tokValues[0]); stillPresent {
		t.Fatalf("oldest rotated OAuth token was not evicted from global tokens map")
	}
}

func TestSFGatewayRegistersSessionBeforeBackendKeyDataAndConstantTimeCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	g := &sfGateway{
		name:     "sf-test",
		token:    "gateway-secret-token",
		ctx:      ctx,
		stop:     cancel,
		sessions: map[*sfSession]bool{},
		log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	c1, c2 := net.Pipe()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		g.handle(c2)
	}()

	fe := pgproto3.NewFrontend(c1, c1)
	fe.Send(&pgproto3.StartupMessage{ProtocolVersion: pgproto3.ProtocolVersion30, Parameters: map[string]string{"user": "igloo"}})
	if err := fe.Flush(); err != nil {
		t.Fatal(err)
	}

	// Read AuthCleartextPassword and reply with token.
	msg, err := fe.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := msg.(*pgproto3.AuthenticationCleartextPassword); !ok {
		t.Fatalf("got %T, want AuthenticationCleartextPassword", msg)
	}
	fe.Send(&pgproto3.PasswordMessage{Password: g.token})
	if err := fe.Flush(); err != nil {
		t.Fatal(err)
	}

	var bkd *pgproto3.BackendKeyData
	for bkd == nil {
		msg, err := fe.Receive()
		if err != nil {
			t.Fatal(err)
		}
		if k, ok := msg.(*pgproto3.BackendKeyData); ok {
			bkd = k
		}
	}

	// Immediately upon receiving BackendKeyData (before ReadyForQuery is even read),
	// the session must ALREADY be registered in g.sessions!
	g.mu.Lock()
	var sess *sfSession
	for s := range g.sessions {
		if s.pid == bkd.ProcessID {
			sess = s
		}
	}
	g.mu.Unlock()
	if sess == nil {
		t.Fatal("session was not registered in g.sessions before BackendKeyData was sent")
	}

	// Verify cancelRequest cancels only when key matches (constant-time comparison).
	canceled := make(chan struct{}, 1)
	sess.mu.Lock()
	sess.cancel = func() { canceled <- struct{}{} }
	sess.mu.Unlock()

	wrongKey := append([]byte(nil), bkd.SecretKey...)
	wrongKey[0] ^= 0xff
	g.cancelRequest(bkd.ProcessID, wrongKey)
	select {
	case <-canceled:
		t.Fatal("cancelRequest fired for mismatched key")
	default:
	}

	g.cancelRequest(bkd.ProcessID, bkd.SecretKey)
	select {
	case <-canceled:
	default:
		t.Fatal("cancelRequest did not fire for matching pid and key")
	}

	_ = c1.Close()
	wg.Wait()
}
