package gateway

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
)

// The pool's startup deadline must reach the drivers even while they're
// still discovering the current worker count.
func TestWorkerStartupCancellation(t *testing.T) {
	for _, driver := range []string{"kubernetes", "ec2"} {
		t.Run(driver, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				cancel()
				select {
				case <-r.Context().Done():
				case <-time.After(2 * time.Second):
					t.Error("startup cancellation did not interrupt discovery")
				}
			}))
			defer srv.Close()
			var err error
			switch driver {
			case "kubernetes":
				token := filepath.Join(t.TempDir(), "token")
				if err := os.WriteFile(token, []byte("token"), 0o600); err != nil {
					t.Fatal(err)
				}
				k := &Kubernetes{client: srv.Client(), base: srv.URL, tokenFile: token}
				err = k.ScaleAtLeast(ctx, 1)
			case "ec2":
				e := &EC2{client: ec2.New(ec2.Options{
					BaseEndpoint: aws.String(srv.URL), Credentials: aws.AnonymousCredentials{}, Region: "us-east-1",
				}), ids: []string{"i-test"}}
				err = e.StartUpTo(ctx, 1)
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("discovery returned %v, want cancellation", err)
			}
		})
	}
	t.Run("command", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := (Command{StartCommand: "exit 0"}).Start(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled command returned %v", err)
		}
	})
}

// fakeScale is a Deployment's scale subresource as the Kubernetes API
// serves it, with optimistic concurrency on its resource version.
type fakeScale struct {
	mu       sync.Mutex
	replicas int
	version  int
	patches  []string
	// race, when set, is a change someone else makes after the next read.
	race func()
}

func (f *fakeScale) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer token" {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch r.Method {
	case http.MethodGet:
		_ = json.NewEncoder(w).Encode(map[string]any{
			"metadata": map[string]any{"resourceVersion": itoa(f.version)},
			"spec":     map[string]any{"replicas": f.replicas},
		})
		if f.race != nil {
			f.race()
			f.race = nil
		}
	case http.MethodPatch:
		body, _ := io.ReadAll(r.Body)
		f.patches = append(f.patches, string(body))
		var p struct {
			Metadata struct {
				ResourceVersion string `json:"resourceVersion"`
			} `json:"metadata"`
			Spec struct {
				Replicas int `json:"replicas"`
			} `json:"spec"`
		}
		_ = json.Unmarshal(body, &p)
		if p.Metadata.ResourceVersion != "" && p.Metadata.ResourceVersion != itoa(f.version) {
			http.Error(w, "conflict", http.StatusConflict)
			return
		}
		f.replicas, f.version = p.Spec.Replicas, f.version+1
		w.WriteHeader(http.StatusOK)
	}
}

func itoa(i int) string { b, _ := json.Marshal(i); return string(b) }

// ShrinkTo lowers the count only from what the caller saw, and loses a
// race rather than undo another change.
func TestShrinkTo(t *testing.T) {
	fake := &fakeScale{replicas: 6, version: 3}
	srv := httptest.NewTLSServer(fake)
	defer srv.Close()
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	k := &Kubernetes{Namespace: "ns", Deployment: "workers", client: srv.Client(), base: srv.URL, tokenFile: token}
	ctx := context.Background()
	// Pods starting: 6 asked for, 5 seen.
	if ok, err := k.ShrinkTo(ctx, 3, 5); ok || err != nil || fake.replicas != 6 {
		t.Fatalf("from 5 of 6: %v %v, replicas %d", ok, err, fake.replicas)
	}
	if ok, err := k.ShrinkTo(ctx, 4, 6); !ok || err != nil || fake.replicas != 4 || !strings.Contains(fake.patches[0], `"resourceVersion":"3"`) {
		t.Fatalf("from 6 to 4: %v %v, replicas %d, patches %v", ok, err, fake.replicas, fake.patches)
	}
	// Scaled up by another between the read and the patch: left alone.
	fake.race = func() { fake.replicas, fake.version = 8, fake.version+1 }
	if ok, err := k.ShrinkTo(ctx, 2, 4); ok || err != nil || fake.replicas != 8 {
		t.Fatalf("during a race: %v %v, replicas %d", ok, err, fake.replicas)
	}
	// A resource version is opaque, including characters JSON must escape.
	if err := k.scale(ctx, 2, `stale"\version`); err != errConflict {
		t.Fatalf("stale version: got %v, want conflict", err)
	}
	if got, want := fake.patches[len(fake.patches)-1], `{"metadata":{"resourceVersion":"stale\"\\version"},"spec":{"replicas":2}}`; got != want {
		t.Errorf("escaped patch: got %s, want %s", got, want)
	}
}

func TestScaleAtLeast(t *testing.T) {
	fake := &fakeScale{replicas: 3, version: 7}
	srv := httptest.NewTLSServer(fake)
	defer srv.Close()
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	k := &Kubernetes{Namespace: "ns", Deployment: "workers", client: srv.Client(), base: srv.URL, tokenFile: token}
	ctx := context.Background()

	// Fewer than running: nothing changes.
	if err := k.ScaleAtLeast(ctx, 2); err != nil || fake.replicas != 3 || len(fake.patches) != 0 {
		t.Fatalf("scale to 2: %v, replicas %d, patches %v", err, fake.replicas, fake.patches)
	}
	// More: it grows, conditionally on the version it read.
	if err := k.ScaleAtLeast(ctx, 5); err != nil || fake.replicas != 5 {
		t.Fatalf("scale to 5: %v, replicas %d", err, fake.replicas)
	}
	if got, want := fake.patches[0], `{"metadata":{"resourceVersion":"7"},"spec":{"replicas":5}}`; got != want {
		t.Errorf("conditional patch: got %s, want %s", got, want)
	}
	// Someone else scales up between the read and the patch: the patch
	// fails, the count is read again, and it is high enough.
	fake.race = func() { fake.replicas, fake.version = 9, fake.version+1 }
	if err := k.ScaleAtLeast(ctx, 6); err != nil || fake.replicas != 9 {
		t.Fatalf("scale to 6 during a race: %v, replicas %d", err, fake.replicas)
	}
	// Zero stops them all.
	if err := k.ScaleAtLeast(ctx, 0); err != nil || fake.replicas != 0 {
		t.Fatalf("scale to 0: %v, replicas %d", err, fake.replicas)
	}
	if got, want := fake.patches[len(fake.patches)-1], `{"spec":{"replicas":0}}`; got != want {
		t.Errorf("unconditional patch: got %s, want %s", got, want)
	}
}

func TestKubernetesTLS13PostQuantum(t *testing.T) {
	writeSA := func(t *testing.T, srv *httptest.Server) string {
		t.Helper()
		dir := t.TempDir()
		certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
		if err := os.WriteFile(filepath.Join(dir, "ca.crt"), certPEM, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "token"), []byte("token\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "namespace"), []byte("igloo\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	var gotVersion uint16
	var gotCurve tls.CurveID
	fake := &fakeScale{replicas: 1, version: 1}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS != nil {
			gotVersion = r.TLS.Version
			gotCurve = r.TLS.CurveID
		}
		fake.ServeHTTP(w, r)
	}))
	defer srv.Close()

	host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	k, err := newKubernetesWithCredentials(writeSA(t, srv), host, port, "", "workers", 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := k.ScaleAtLeast(context.Background(), 2); err != nil {
		t.Fatalf("scale over TLS 1.3: %v", err)
	}
	if gotVersion != tls.VersionTLS13 {
		t.Errorf("TLS version = %#x, want TLS 1.3 (%#x)", gotVersion, tls.VersionTLS13)
	}
	if gotCurve != tls.X25519MLKEM768 {
		t.Errorf("TLS key exchange group = %v, want X25519MLKEM768", gotCurve)
	}

	// A TLS 1.2-only server must be rejected.
	legacy := httptest.NewUnstartedServer(fake)
	legacy.TLS = &tls.Config{MaxVersion: tls.VersionTLS12}
	legacy.StartTLS()
	defer legacy.Close()

	lhost, lport, err := net.SplitHostPort(legacy.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	lk, err := newKubernetesWithCredentials(writeSA(t, legacy), lhost, lport, "igloo", "workers", 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := lk.ScaleAtLeast(context.Background(), 2); err == nil {
		t.Fatal("expected TLS 1.2-only Kubernetes API server to be rejected")
	}
}
