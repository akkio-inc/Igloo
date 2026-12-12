package tsfm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/akkio-inc/igloo/internal/modelpack"
)

// installTiny installs a tiny fixture model into a pack in dir, as an
// admin does from a manifest.
func installTiny(t *testing.T, dir, name, arch, kind string) {
	t.Helper()
	installTinyFrom(t, dir, name, arch, kind, filepath.Join("testdata", "tiny", arch))
}

func installTinyFrom(t *testing.T, dir, name, arch, kind, src string) {
	t.Helper()
	m := modelpack.Manifest{Name: name, Version: "test", License: "Apache-2.0", Kind: kind, Architecture: arch}
	for _, f := range []string{"config.json", "model.safetensors"} {
		b, err := os.ReadFile(filepath.Join(src, f))
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(b)
		m.Files = append(m.Files, modelpack.File{Path: f, URL: "https://example.com/" + f, SHA256: hex.EncodeToString(sum[:]), Size: int64(len(b))})
	}
	if _, err := modelpack.Install(context.Background(), dir, m, modelpack.Source{From: src}); err != nil {
		t.Fatal(err)
	}
}

func TestLoaderReplacesSameVersion(t *testing.T) {
	const name, arch = "tiny-bolt", "chronos-bolt"
	dir := t.TempDir()
	loader := NewLoader(modelpack.Open(dir))
	src := tinyCopy(t, arch)
	install := func() *chronosBolt {
		t.Helper()
		installTinyFrom(t, dir, name, arch, modelpack.KindForecast, src.Dir)
		m, err := loader.Load(name)
		if err != nil {
			t.Fatal(err)
		}
		return m.(*chronosBolt)
	}
	series := []float32{1, 3, 2, 4}
	predict := func(m Model) float64 {
		t.Helper()
		f, err := m.Forecast(series, 1, Options{})
		if err != nil {
			t.Fatal(err)
		}
		return f.Point[0]
	}
	current := install()
	// Changing a file timestamp triggers verification, but identical
	// checksums should still reuse the current model.
	when := time.Unix(1, 0)
	if err := os.Chtimes(filepath.Join(dir, name, "model.safetensors"), when, when); err != nil {
		t.Fatal(err)
	}
	if again, err := loader.Load(name); err != nil || again != current {
		t.Fatalf("unchanged content reloaded: %v", err)
	}
	for _, batch := range []bool{false, true} {
		old := current
		want := predict(old)
		// Hold an actual forecast between two uses of the mapped weights.
		started, resume := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(resume) })
		defer unblock()
		pause := sync.OnceFunc(func() { close(started); <-resume })
		act := old.act
		old.act = func(x []float32) {
			pause()
			act(x)
		}
		var closes atomic.Int32
		unmap := old.modelMapping.close
		old.modelMapping.close = func() error {
			closes.Add(1)
			if err := unmap(); err != nil {
				t.Errorf("unmap: %v", err)
				return err
			}
			return nil
		}
		done := make(chan error, 1)
		go func() {
			if batch {
				rows := make([][]float32, threads+1)
				for i := range rows {
					rows[i] = series
				}
				fs, err := ForecastAll(t.Context(), old, rows, 1, Options{})
				if err == nil {
					for _, f := range fs {
						if f.Point[0] != want {
							t.Errorf("batch used different revisions: got %v, want %v", f.Point[0], want)
						}
					}
				}
				done <- err
			} else {
				f, err := old.Forecast(series, 1, Options{})
				if err == nil && f.Point[0] != want {
					t.Errorf("forecast changed while running: got %v, want %v", f.Point[0], want)
				}
				done <- err
			}
		}()
		select {
		case <-started:
		case err := <-done:
			t.Fatalf("forecast finished before reaching the transformer: %v", err)
		}
		editWeights(t, src, func(all map[string]modelpack.Tensor) {
			bias := all["output_patch_embedding.output_layer.bias"].Data
			for i := range bias {
				bias[i]++
			}
		})
		current = install()
		if current == old || predict(current) == want {
			t.Fatal("same-version replacement kept the old model or prediction")
		}
		if closes.Load() != 0 {
			t.Fatal("mapping closed during inference")
		}
		unblock()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if closes.Load() != 1 {
			t.Fatalf("mapping closed %d times, want once", closes.Load())
		}
		if _, err := old.Forecast(series, 1, Options{}); !errors.Is(err, errRetired) {
			t.Errorf("use of a closed mapping: %v", err)
		}
	}
	current.release()
}

func TestLoader(t *testing.T) {
	dir := t.TempDir()
	installTiny(t, dir, "tiny-bolt", "chronos-bolt", modelpack.KindForecast)
	installTiny(t, dir, "tiny-embedder", "chronos-bolt", modelpack.KindEmbedding)
	l := NewLoader(modelpack.Open(dir))
	m, err := l.Load("tiny-bolt")
	if err != nil {
		t.Fatal(err)
	}
	defer m.(mappedModel).release()
	if again, _ := l.Load("tiny-bolt"); again != m {
		t.Error("the model was loaded twice")
	}
	series := make([][]float32, 20)
	for i := range series {
		series[i] = make([]float32, 30+i)
		for j := range series[i] {
			series[i][j] = float32(10 + math.Sin(float64(j+i)))
		}
	}
	fs, err := ForecastAll(context.Background(), m, series, 12, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i, f := range fs {
		one, _ := m.Forecast(series[i], 12, Options{})
		if len(f.Point) != 12 || f.Point[11] != one.Point[11] || f.QuantileAt(0.5, 3) != f.Point[3] {
			t.Errorf("series %d: %v", i, f.Point)
		}
	}
	if _, err := l.Load("tiny-embedder"); !errors.Is(err, ErrInput) {
		t.Errorf("an embedding model: %v", err)
	}
	if _, err := l.Load("chronos-bolt-small"); !errors.Is(err, modelpack.ErrNotInstalled) || !strings.Contains(err.Error(), "igloo models install") {
		t.Errorf("not installed: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ForecastAll(ctx, m, series, 12, Options{}); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled: %v", err)
	}
	if _, err := m.Forecast(series[0], 0, Options{}); !errors.Is(err, ErrInput) {
		t.Errorf("no horizon: %v", err)
	}
}

func TestQuantileAt(t *testing.T) {
	f := Forecast{Levels: []float64{0.1, 0.5, 0.9}, Quantiles: [][]float64{{8}, {10}, {12}}, Point: []float64{10}}
	if v := f.QuantileAt(0.3, 0); math.Abs(v-9) > 1e-12 {
		t.Errorf("0.3: %v", v)
	}
	// Beyond the levels: a normal through the outermost ones.
	lo, hi := f.QuantileAt(0.025, 0), f.QuantileAt(0.975, 0)
	sigma := 4 / (2 * 1.2815515655446004)
	if math.Abs(hi-(10+1.959963984540054*sigma)) > 1e-9 || math.Abs(lo-(10-1.959963984540054*sigma)) > 1e-9 {
		t.Errorf("0.025, 0.975: %v %v", lo, hi)
	}
}

func TestCDF(t *testing.T) {
	for _, f := range []Forecast{
		{Point: []float64{42}},
		{Levels: []float64{0.5}, Quantiles: [][]float64{{42}}, Point: []float64{42}},
		{Levels: []float64{0.1, 0.5, 0.9}, Quantiles: [][]float64{{42}, {42}, {42}}, Point: []float64{42}},
	} {
		for y, want := range map[float64]float64{41: 0.0001, 42: 0.5, 43: 0.9999} {
			if got := f.CDF(y, 0); got != want {
				t.Errorf("levels %v: CDF(%v) = %v, want %v", f.Levels, y, got, want)
			}
		}
	}
	f := Forecast{Levels: []float64{0.1, 0.3, 0.5, 0.9}, Quantiles: [][]float64{{8}, {10}, {10}, {12}}, Point: []float64{10}}
	for y, want := range map[float64]float64{9: 0.2, 10: 0.4, 11: 0.7} {
		if got := f.CDF(y, 0); math.Abs(got-want) > 1e-12 {
			t.Errorf("CDF(%v) = %v, want %v", y, got, want)
		}
	}
}
