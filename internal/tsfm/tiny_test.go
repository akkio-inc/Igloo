package tsfm

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/akkio-inc/igloo/internal/modelpack"
)

// The fixtures in testdata/tiny are tiny models of each architecture, with
// random weights, built with the official Python classes
// (chronos-forecasting 2.3.2, timesfm at e51928e, torch 2.8.0), and the
// official pipelines' forecasts of a few series: the Go networks must give
// the same numbers.

type fixtureCase struct {
	Series     string     `json:"series"`
	Values     []*float64 `json:"values"`
	Horizon    int        `json:"horizon"`
	Flags      string     `json:"flags"`
	MaxContext int        `json:"max_context"`
	MaxHorizon int        `json:"max_horizon"`
	Point      []float64  `json:"point"`
	Quantiles  []float64  `json:"quantiles"`
}

type fixture struct {
	Levels []float64     `json:"quantile_levels"`
	Cases  []fixtureCase `json:"cases"`
}

func readFixture(t *testing.T, path string) fixture {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var f fixture
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

func (c fixtureCase) series() []float32 {
	out := make([]float32, len(c.Values))
	for i, v := range c.Values {
		if v == nil {
			out[i] = float32(math.NaN())
		} else {
			out[i] = float32(*v)
		}
	}
	return out
}

func testModel(t *testing.T, dir, arch string) *modelpack.Model {
	t.Helper()
	return &modelpack.Model{Manifest: modelpack.Manifest{Name: "tiny-" + arch, Architecture: arch, Kind: modelpack.KindForecast}, Dir: dir}
}

// tinyCopy allows edits without touching the reference model.
func tinyCopy(t *testing.T, arch string) *modelpack.Model {
	t.Helper()
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(filepath.Join("testdata", "tiny", arch))); err != nil {
		t.Fatal(err)
	}
	return testModel(t, dir, arch)
}

func writeConfig(t *testing.T, m *modelpack.Model, cfg any) {
	t.Helper()
	b, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(m.Path("config.json"), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func editWeights(t *testing.T, m *modelpack.Model, edit func(map[string]modelpack.Tensor)) {
	t.Helper()
	b, err := m.ReadFile("model.safetensors")
	if err != nil {
		t.Fatal(err)
	}
	ts, err := modelpack.ParseTensors(b)
	if err != nil {
		t.Fatal(err)
	}
	all := make(map[string]modelpack.Tensor)
	for _, name := range ts.Names() {
		all[name], err = ts.Get(name)
		if err != nil {
			t.Fatal(err)
		}
	}
	edit(all)
	if err := modelpack.WriteTensors(m.Path("model.safetensors"), all); err != nil {
		t.Fatal(err)
	}
}

func TestInvalidBlockWeights(t *testing.T) {
	for arch, name := range map[string]string{
		"chronos-bolt": "decoder.block.0.layer.0.SelfAttention.q.weight",
		"chronos-2":    "encoder.block.0.layer.0.self_attention.q.weight",
		"timesfm-2.5":  "stacked_xf.0.attn.qkv_proj.weight",
	} {
		for _, defect := range []string{"missing", "shape"} {
			t.Run(arch+"/"+defect, func(t *testing.T) {
				m := tinyCopy(t, arch)
				editWeights(t, m, func(all map[string]modelpack.Tensor) {
					if defect == "missing" {
						delete(all, name)
					} else {
						w := all[name]
						w.Shape = []int{len(w.Data)}
						all[name] = w
					}
				})
				if _, err := architectures[arch](m); err == nil || !strings.Contains(err.Error(), name) {
					t.Fatalf("expected an error naming %s, got %v", name, err)
				}
			})
		}
	}
}

func TestTimesFMInvalidDimensions(t *testing.T) {
	m := tinyCopy(t, "timesfm-2.5")
	var valid timesfmConfig
	if err := readConfig(m, &valid); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*timesfmConfig){
		"extra head":            func(c *timesfmConfig) { c.NumHeads = 3 },
		"missing head":          func(c *timesfmConfig) { c.NumHeads = 1 },
		"odd head width":        func(c *timesfmConfig) { c.Hidden, c.HeadDim = 30, 15 },
		"head product overflow": func(c *timesfmConfig) { c.NumHeads = math.MaxInt/16 + 3 },
		"patch":                 func(c *timesfmConfig) { c.Patch = 0 },
		"output":                func(c *timesfmConfig) { c.OutputPatch = 0 },
		"negative output":       func(c *timesfmConfig) { c.OutputPatch = -c.Patch },
		"partial patch":         func(c *timesfmConfig) { c.OutputPatch++ },
		"context":               func(c *timesfmConfig) { c.ContextLimit = c.OutputPatch + c.Patch - 1 },
		"layers":                func(c *timesfmConfig) { c.NumLayers = 0 },
		"context overflow":      func(c *timesfmConfig) { c.ContextLimit = math.MaxInt },
		"projection overflow":   func(c *timesfmConfig) { c.QuantileHorizon = math.MaxInt },
		"intermediate overflow": func(c *timesfmConfig) { c.Intermediate = math.MaxInt },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := valid
			change(&cfg)
			writeConfig(t, m, cfg)
			if _, err := loadTimesFM(m); err == nil || !strings.Contains(err.Error(), "config.json") {
				t.Fatalf("expected a configuration error, got %v", err)
			}
		})
	}
}

func TestChronos2Continuation(t *testing.T) {
	m := tinyCopy(t, "chronos-2")
	x, err := loadChronos2(m)
	if err != nil {
		t.Fatal(err)
	}
	cfg := x.(*chronos2).cfg
	defer x.(*chronos2).release()
	window := cfg.Chronos.OutputPatchSize * cfg.Chronos.MaxOutputPatches
	for _, horizon := range []int{window - 1, window, window + 1} {
		f, err := x.Forecast([]float32{1, 2, 3}, horizon, Options{})
		if err != nil || len(f.Point) != horizon || math.IsNaN(f.Point[horizon-1]) {
			t.Fatalf("horizon %d: %v, %v", horizon, f.Point, err)
		}
	}
	for i := range cfg.Chronos.Quantiles {
		cfg.Chronos.Quantiles[i] += 0.001
	}
	writeConfig(t, m, cfg)
	if _, err := loadChronos2(m); err == nil || !strings.Contains(err.Error(), "continuation") {
		t.Fatalf("accepted quantiles without a continuation path: %v", err)
	}
	if qs := weightedQuantiles([]float32{0.5}, nil, nil); len(qs) != 0 {
		t.Errorf("empty samples gave %v", qs)
	}
	if !isNaN32(interpolateQuantile(nil, nil, 0.5)) {
		t.Error("empty interpolation gave a number")
	}
}

type panickingModel struct{ Model }

func (panickingModel) Forecast(series []float32, horizon int, opts Options) (Forecast, error) {
	if series[0] == 0 {
		panic("test inference panic")
	}
	return Forecast{Point: []float64{1}}, nil
}

func TestForecastAllRecovers(t *testing.T) {
	before := active.Load()
	series := make([][]float32, threads+1)
	for i := range series {
		series[i] = []float32{0}
	}
	series[threads][0] = 1
	fs, err := ForecastAll(context.Background(), panickingModel{}, series, 1, Options{})
	if err == nil || !strings.Contains(err.Error(), "test inference panic") || len(fs[threads].Point) != 1 {
		t.Fatalf("forecast after panic: %v, %v", fs, err)
	}
	if got := active.Load(); got != before {
		t.Errorf("active forecasts changed from %d to %d", before, got)
	}
}

// close reports whether got is within tolerance of want.
func closeTo(got, want, tol float64) bool {
	return math.Abs(got-want) <= tol*math.Max(1, math.Abs(want))
}

func checkQuantiles(t *testing.T, name string, f Forecast, want []float64, horizon int, tol float64) {
	t.Helper()
	checkQuantilesFrom(t, name, f, want, horizon, tol, horizon, tol)
}

// checkQuantilesFrom checks steps from `from` on with tolerance late: the
// steps a model forecasts from its own forecasts, whose tails' quantiles
// are interpolated where tiny differences in float32 rounding move them.
func checkQuantilesFrom(t *testing.T, name string, f Forecast, want []float64, horizon int, tol float64, from int, late float64) {
	t.Helper()
	if len(want) != len(f.Quantiles)*horizon {
		t.Fatalf("%s: %d expected values for %d quantiles of %d steps", name, len(want), len(f.Quantiles), horizon)
	}
	bad := 0
	for q := range f.Quantiles {
		if len(f.Quantiles[q]) != horizon {
			t.Fatalf("%s: quantile %d has %d steps", name, q, len(f.Quantiles[q]))
		}
		for s := 0; s < horizon; s++ {
			tol := tol
			if s >= from {
				tol = late
			}
			if w := want[q*horizon+s]; !closeTo(f.Quantiles[q][s], w, tol) {
				if bad < 5 {
					t.Errorf("%s: quantile %v step %d = %v, want %v", name, f.Levels[q], s, f.Quantiles[q][s], w)
				}
				bad++
			}
		}
	}
}

func TestChronosBoltTiny(t *testing.T) {
	dir := filepath.Join("testdata", "tiny", "chronos-bolt")
	m, err := loadChronosBolt(testModel(t, dir, "chronos-bolt"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.(*chronosBolt).release()
	fx := readFixture(t, filepath.Join(dir, "expected.json"))
	for _, c := range fx.Cases {
		f, err := m.Forecast(c.series(), c.Horizon, Options{})
		if err != nil {
			t.Fatalf("%s h=%d: %v", c.Series, c.Horizon, err)
		}
		checkQuantiles(t, c.Series, f, c.Quantiles, c.Horizon, 1e-4)
	}
}

func TestChronos2Tiny(t *testing.T) {
	dir := filepath.Join("testdata", "tiny", "chronos-2")
	m, err := loadChronos2(testModel(t, dir, "chronos-2"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.(*chronos2).release()
	fx := readFixture(t, filepath.Join(dir, "expected.json"))
	single := m.(*chronos2).cfg.Chronos.MaxOutputPatches * m.(*chronos2).cfg.Chronos.OutputPatchSize
	for _, c := range fx.Cases {
		f, err := m.Forecast(c.series(), c.Horizon, Options{})
		if err != nil {
			t.Fatalf("%s h=%d: %v", c.Series, c.Horizon, err)
		}
		checkQuantilesFrom(t, c.Series, f, c.Quantiles, c.Horizon, 1e-4, single, 2e-3)
	}
}

func TestTimesFMTiny(t *testing.T) {
	dir := filepath.Join("testdata", "tiny", "timesfm-2.5")
	m, err := loadTimesFM(testModel(t, dir, "timesfm-2.5"))
	if err != nil {
		t.Fatal(err)
	}
	tf := m.(*timesfm)
	defer tf.release()
	t.Run("constant history", func(t *testing.T) {
		series := make([]float32, 64)
		for i := range series {
			series[i] = 42
		}
		f, err := tf.Forecast(series, 1, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if p := f.CDF(42, 0); p != 0.5 {
			t.Errorf("constant TimesFM forecast CDF(42) = %v, want 0.5", p)
		}
	})
	fx := readFixture(t, filepath.Join(dir, "expected.json"))
	for _, c := range fx.Cases {
		flags := recommended
		if c.Flags == "raw" {
			flags = timesfmFlags{}
		}
		f := tf.forecast(c.series(), c.Horizon, c.MaxContext, c.MaxHorizon, flags)
		// The fixture holds all ten channels: the mean, then the deciles.
		want := make([]float64, 0, 9*c.Horizon)
		for q := 1; q < 10; q++ {
			for s := 0; s < c.Horizon; s++ {
				want = append(want, c.Quantiles[s*10+q])
			}
		}
		checkQuantiles(t, c.Series+"/"+c.Flags, f, want, c.Horizon, 5e-4)
		for s := 0; s < c.Horizon; s++ {
			if !closeTo(f.Point[s], c.Point[s], 5e-4) {
				t.Errorf("%s/%s: point %d = %v, want %v", c.Series, c.Flags, s, f.Point[s], c.Point[s])
			}
		}
	}
}
