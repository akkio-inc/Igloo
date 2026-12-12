// Package tsfm runs time-series foundation models in Go: Amazon's
// Chronos-Bolt and Chronos-2 and Google's TimesFM 2.5, from their
// published weights in the model pack (package modelpack), on the CPU, as
// their official Python implementations do, without Python, a GPU or a
// runtime library. A model forecasts a series zero-shot: from its history
// alone, no training.
//
// The networks are written out here from the official sources (Apache-2.0),
// layer for layer, and checked against the official implementations'
// outputs: on tiny random models of each architecture in the tests, and on
// the real weights in an opt-in test.
package tsfm

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/akkio-inc/igloo/internal/modelpack"
)

// Forecast is a series' forecast.
type Forecast struct {
	// Levels are the quantile levels of Quantiles, ascending.
	Levels []float64
	// Quantiles holds each level's forecast: Quantiles[l][t] for step t.
	Quantiles [][]float64
	// Point is the point forecast: the median.
	Point []float64
}

// Options tune a forecast.
type Options struct {
	// Context, if positive, is the most recent points of history the
	// model reads (BigQuery's context_window); 0 is the model's default.
	Context int
}

// Model is a forecasting model.
type Model interface {
	// Name is the model's name in the pack.
	Name() string
	// Levels are the quantile levels it forecasts.
	Levels() []float64
	// MaxContext is the most history it reads.
	MaxContext() int
	// MaxHorizon is the most steps it forecasts.
	MaxHorizon() int
	// Forecast forecasts horizon steps after series, whose missing
	// values are NaN.
	Forecast(series []float32, horizon int, opts Options) (Forecast, error)
}

// ErrInput is a series or horizon a model cannot forecast.
var ErrInput = errors.New("invalid forecast input")

// architectures load models by their manifests' architecture.
var architectures = map[string]func(*modelpack.Model) (Model, error){
	"chronos-bolt": loadChronosBolt,
	"chronos-2":    loadChronos2,
	"timesfm-2.5":  loadTimesFM,
}

// Architectures lists the architectures this package runs.
func Architectures() []string {
	out := make([]string, 0, len(architectures))
	for a := range architectures {
		out = append(out, a)
	}
	slices.Sort(out)
	return out
}

// Loader keeps the latest verified revision of each model.
type Loader struct {
	pack *modelpack.Pack

	mu     sync.Mutex
	models map[string]*loadedModel
}

type loadedModel struct {
	mu    sync.Mutex
	model Model
	from  *modelpack.Model
}

// A mapping starts with one reference from the loader. A forecast (or a
// whole batch) keeps the mapping alive even if a replacement drops that
// reference. A handle must never resurrect an unmapped revision.
type modelMapping struct {
	refs  atomic.Int64
	close func() error
}

func newMapping(t *modelpack.Tensors) *modelMapping {
	m := &modelMapping{close: t.Close}
	m.refs.Store(1)
	return m
}

func (m *modelMapping) retain() bool {
	for n := m.refs.Load(); n > 0; n = m.refs.Load() {
		if m.refs.CompareAndSwap(n, n+1) {
			return true
		}
	}
	return false
}

func (m *modelMapping) release() {
	if m.refs.Add(-1) == 0 {
		_ = m.close()
	}
}

type mappedModel interface {
	Model
	retain() bool
	release()
}

var errRetired = errors.New("forecasting model was replaced; load the current revision")

// NewLoader returns a loader of pack's models.
func NewLoader(pack *modelpack.Pack) *Loader {
	return &Loader{pack: pack, models: map[string]*loadedModel{}}
}

// Pack is the loader's pack.
func (l *Loader) Pack() *modelpack.Pack { return l.pack }

// Load returns the forecasting model name: verified by the pack, loaded
// once per revision. It never downloads anything.
func (l *Loader) Load(name string) (Model, error) {
	m, err := l.pack.Load(name)
	if err != nil {
		return nil, err
	}
	if m.Kind != modelpack.KindForecast {
		return nil, fmt.Errorf("%w: model %s is a %s model, not a forecasting one", ErrInput, name, m.Kind)
	}
	l.mu.Lock()
	lm := l.models[name]
	if lm == nil {
		lm = &loadedModel{}
		l.models[name] = lm
	}
	l.mu.Unlock()

	lm.mu.Lock()
	defer lm.mu.Unlock()
	if m.SameRevision(lm.from) {
		lm.from = m
		return lm.model, nil
	}
	load, ok := architectures[m.Architecture]
	if !ok {
		return nil, fmt.Errorf("model %s has architecture %s; Igloo runs %v", name, m.Architecture, Architectures())
	}
	next, err := load(m)
	if err != nil {
		return nil, err
	}
	// Installation can swap the directory between verification and mmap.
	// Never publish a model loaded across two revisions.
	if current, err := l.pack.Load(name); err != nil || current != m {
		if mapped, ok := next.(mappedModel); ok {
			mapped.release()
		}
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("model %s changed while loading", name)
	}
	if old, ok := lm.model.(mappedModel); ok {
		old.release()
	}
	lm.model, lm.from = next, m
	return next, nil
}

// ForecastAll forecasts every series, on the machine's threads; it stops
// when ctx ends.
func ForecastAll(ctx context.Context, m Model, series [][]float32, horizon int, opts Options) ([]Forecast, error) {
	if mapped, ok := m.(mappedModel); ok {
		if !mapped.retain() {
			return nil, errRetired
		}
		defer mapped.release()
	}
	out := make([]Forecast, len(series))
	errs := make([]error, len(series))
	workers := min(len(series), threads)
	next := make(chan int)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				out[i], errs[i] = forecastOne(m, series[i], horizon, opts)
			}
		}()
	}
feed:
	for i := range series {
		select {
		case next <- i:
		case <-ctx.Done():
			break feed
		}
	}
	close(next)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, errors.Join(errs...)
}

// Recover per series so a failed inference cannot strand the sender or
// prevent a worker from processing the next series.
func forecastOne(m Model, series []float32, horizon int, opts Options) (f Forecast, err error) {
	active.Add(1)
	defer func() {
		active.Add(-1)
		if p := recover(); p != nil {
			err = fmt.Errorf("forecast failed: %v", p)
		}
	}()
	return m.Forecast(series, horizon, opts)
}

// QuantileAt returns the value of level p of f at step t: interpolated
// between f's levels, and beyond them extrapolated as a normal
// distribution fitted to its outermost levels.
func (f Forecast) QuantileAt(p float64, t int) float64 {
	n := len(f.Levels)
	switch {
	case n == 0:
		return math.NaN()
	case n == 1:
		return f.Quantiles[0][t]
	}
	i := sort.SearchFloat64s(f.Levels, p)
	if i < n && f.Levels[i] == p {
		return f.Quantiles[i][t]
	}
	if i > 0 && i < n {
		lo, hi := f.Levels[i-1], f.Levels[i]
		w := (p - lo) / (hi - lo)
		return f.Quantiles[i-1][t] + w*(f.Quantiles[i][t]-f.Quantiles[i-1][t])
	}
	// Outside: a normal through the outermost pair, centered on the
	// median.
	lo, hi := f.Quantiles[0][t], f.Quantiles[n-1][t]
	zlo, zhi := normalQuantile(f.Levels[0]), normalQuantile(f.Levels[n-1])
	sigma := (hi - lo) / (zhi - zlo)
	mid := f.Point[t]
	if p < f.Levels[0] {
		return math.Min(lo, mid+normalQuantile(p)*sigma)
	}
	return math.Max(hi, mid+normalQuantile(p)*sigma)
}

// CDF returns the level at which f's forecast of step t is y: the
// forecast's distribution function, as QuantileAt inverts it, within
// [0.0001, 0.9999]. Ties use the midpoint of their probability range.
func (f Forecast) CDF(y float64, t int) float64 {
	const lo, hi = 0.0001, 0.9999
	left, right := f.QuantileAt(lo, t), f.QuantileAt(hi, t)
	if len(f.Levels) == 0 && t >= 0 && t < len(f.Point) {
		left, right = f.Point[t], f.Point[t]
	}
	if y < left {
		return lo
	}
	if y > right {
		return hi
	}
	if left == right {
		return 0.5
	}
	matched := false
	bound := func(upper bool) float64 {
		a, b := lo, hi
		for range 50 {
			mid := (a + b) / 2
			v := f.QuantileAt(mid, t)
			matched = matched || v == y
			if v < y || (upper && v == y) {
				a = mid
			} else {
				b = mid
			}
		}
		return (a + b) / 2
	}
	p := bound(false)
	if matched {
		p = (p + bound(true)) / 2
	}
	return p
}

// normalQuantile is the standard normal distribution's quantile function.
func normalQuantile(p float64) float64 { return math.Sqrt2 * math.Erfinv(2*p-1) }

// prepare returns the series' last n points as float32, and whether any
// is a number.
func lastPoints(series []float32, n int) []float32 {
	if n > 0 && len(series) > n {
		return series[len(series)-n:]
	}
	return series
}

func isNaN32(v float32) bool { return v != v }
