package tsfm

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
)

func tinyModel(t testing.TB, arch string) Model {
	t.Helper()
	m, err := architectures[arch](testModel(t, filepath.Join("testdata", "tiny", arch), arch))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.(mappedModel).release)
	return m
}

// Exercise concurrent products with and without a bias, including
// partial vector tiles and matrices that span several cache panels.
func TestConcurrentMatmul(t *testing.T) {
	const k, n = 513, 259
	w := make([]float32, n*k)
	for j := range n {
		for p := range k {
			w[j*k+p] = float32(j%13 - 6)
		}
	}
	var wg sync.WaitGroup
	for _, m := range []int{1, 2, 3, 101} {
		wg.Go(func() {
			x := make([]float32, m*k)
			for i := range m {
				for p := range k {
					x[i*k+p] = float32(i + 1)
				}
			}
			y := make([]float32, m*n)
			bias := make([]float32, n)
			for j := range bias {
				bias[j] = float32(j)
			}
			for _, b := range [][]float32{bias, nil} {
				matmulNT(y, x, m, k, w, n, b)
				for i, got := range y {
					row, col := i/n, i%n
					want := float32((row + 1) * (col%13 - 6) * k)
					if b != nil {
						want += b[col]
					}
					if got != want {
						t.Errorf("%d rows, y[%d][%d] = %v, want %v", m, row, col, got, want)
						return
					}
				}
			}
		})
	}
	wg.Wait()
}

// Reuse the same model from several batches. Each series has a different
// padding or missing-value pattern and forecasts through multiple windows.
func TestConcurrentForecastAll(t *testing.T) {
	nan := float32(math.NaN())
	for _, arch := range []string{"chronos-bolt", "chronos-2", "timesfm-2.5"} {
		t.Run(arch, func(t *testing.T) {
			m := tinyModel(t, arch)
			long := make([]float32, 64)
			if arch == "timesfm-2.5" {
				long = make([]float32, 1024) // also exercise the parallel projections
			}
			for i := range long {
				long[i] = float32(math.Sin(float64(i)))
			}
			series := [][]float32{{1, 3, nan, 5}, {nan, nan}, long, nil}
			const horizon = 65
			want := make([]Forecast, len(series))
			for i, x := range series {
				f, err := m.Forecast(x, horizon, Options{})
				if err != nil {
					t.Fatal(err)
				}
				want[i] = f
			}
			var wg sync.WaitGroup
			for range 3 {
				wg.Go(func() {
					got, err := ForecastAll(t.Context(), m, series, horizon, Options{})
					if err != nil {
						t.Error(err)
						return
					}
					for i := range want {
						if !reflect.DeepEqual(got[i], want[i]) {
							t.Errorf("series %d differs from its individual forecast", i)
						}
					}
				})
			}
			wg.Wait()
		})
	}
}

func TestChronosBatchMasks(t *testing.T) {
	paths := make([][]float32, 3)
	for i := range paths {
		paths[i] = make([]float32, 64)
		for j := range paths[i] {
			if j/16 == i {
				paths[i][j] = float32(math.NaN())
			} else {
				paths[i][j] = float32(i + j%7)
			}
		}
	}
	bolt := tinyModel(t, "chronos-bolt").(*chronosBolt)
	c2 := tinyModel(t, "chronos-2").(*chronos2)
	for _, forward := range []func(*scratch, [][]float32) []float32{
		bolt.forward,
		func(s *scratch, p [][]float32) []float32 { return c2.forward(s, p, 2) },
	} {
		s := new(scratch)
		got := forward(s, paths)
		for i, path := range paths {
			want := forward(new(scratch), [][]float32{path})
			if !slices.Equal(got[i*len(want):(i+1)*len(want)], want) {
				t.Fatalf("path %d differs from its individual prediction", i)
			}
		}
	}
}

func TestPrepareSeriesWindow(t *testing.T) {
	nan := float32(math.NaN())
	s := new(scratch)
	for _, tc := range []struct {
		input, want []float32
		mask        []bool
	}{
		{[]float32{nan, 1, nan, nan, 7, nan}, []float32{5, 7, 7}, []bool{false, false, false}},
		{[]float32{nan, 2, 4}, []float32{0, 2, 4}, []bool{true, false, false}},
		{[]float32{nan}, []float32{0, 0, 0}, []bool{true, true, false}},
	} {
		s.used = 0
		got, mask := prepareSeries(s, tc.input, len(tc.want))
		if !slices.Equal(got, tc.want) || !slices.Equal(mask, tc.mask) {
			t.Errorf("input %v gave %v with mask %v", tc.input, got, mask)
		}
	}
}

func benchmarkForecast(b *testing.B, m Model, context, horizon int) {
	series := make([]float32, context)
	for i := range series {
		series[i] = float32(10 + 3*math.Sin(2*math.Pi*float64(i)/7) + 0.01*float64(i))
	}
	opts := Options{Context: context}
	if _, err := m.Forecast(series, horizon, opts); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := m.Forecast(series, horizon, opts); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkTSFMInference measures one forecast, including continuation,
// with the model already loaded. The real weights are optional.
func BenchmarkTSFMInference(b *testing.B) {
	for _, arch := range []string{"chronos-bolt", "chronos-2", "timesfm-2.5"} {
		b.Run("tiny/"+arch, func(b *testing.B) {
			benchmarkForecast(b, tinyModel(b, arch), 64, 65)
		})
	}
	if os.Getenv("IGLOO_TEST_MODEL_DIR") == "" {
		return
	}
	loader := realPack(b)
	for _, tc := range []struct {
		name    string
		horizon int
	}{{"chronos-bolt-small", 100}, {"chronos-2", 1100}, {"timesfm-2.5", 300}} {
		b.Run(fmt.Sprintf("real/%s/horizon=%d", tc.name, tc.horizon), func(b *testing.B) {
			m, err := loader.Load(tc.name)
			if err != nil {
				b.Fatal(err)
			}
			benchmarkForecast(b, m, 300, tc.horizon)
		})
	}
}

func BenchmarkMatmulShort(b *testing.B) {
	const k, n = 512, 2048
	x, w, y, bias := make([]float32, 3*k), make([]float32, n*k), make([]float32, 3*n), make([]float32, n)
	for m := 1; m <= 3; m++ {
		b.Run(fmt.Sprintf("rows=%d", m), func(b *testing.B) {
			for b.Loop() {
				matmulNT(y, x, m, k, w, n, bias)
			}
		})
	}
}
