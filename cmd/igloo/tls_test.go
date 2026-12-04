package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadTLSNegotiatesPostQuantumKeyExchange(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile := filepath.Join(dir, "tls.crt")
	keyFile := filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}

	serverCfg, err := loadTLS(certFile, keyFile)
	if err != nil {
		t.Fatalf("loadTLS: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)

	handshake := func(clientCfg *tls.Config) (tls.ConnectionState, error) {
		ln, err := tls.Listen("tcp", "127.0.0.1:0", serverCfg)
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close() //nolint:errcheck

		done := make(chan struct{})
		go func() {
			defer close(done)
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close() //nolint:errcheck
			_ = c.(*tls.Conn).Handshake()
		}()

		conn, err := tls.Dial("tcp", ln.Addr().String(), clientCfg)
		if err != nil {
			<-done
			return tls.ConnectionState{}, err
		}
		state := conn.ConnectionState()
		_ = conn.Close()
		<-done
		return state, nil
	}

	// Default modern client negotiates TLS 1.3 with hybrid X25519MLKEM768.
	state, err := handshake(&tls.Config{RootCAs: roots, ServerName: "127.0.0.1"})
	if err != nil {
		t.Fatalf("TLS 1.3 handshake: %v", err)
	}
	if state.Version != tls.VersionTLS13 {
		t.Errorf("version = %#x, want TLS 1.3 (%#x)", state.Version, tls.VersionTLS13)
	}
	if state.CurveID != tls.X25519MLKEM768 {
		t.Errorf("curve = %v, want X25519MLKEM768", state.CurveID)
	}

	// Legacy SQL/BI clients limited to TLS 1.2 remain accepted.
	state12, err := handshake(&tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MaxVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatalf("TLS 1.2 compatibility handshake: %v", err)
	}
	if state12.Version != tls.VersionTLS12 {
		t.Errorf("TLS 1.2 version = %#x, want TLS 1.2", state12.Version)
	}

	// TLS 1.1 is refused.
	if _, err := handshake(&tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MaxVersion: tls.VersionTLS11}); err == nil {
		t.Error("expected TLS 1.1 client to be refused")
	}
}
