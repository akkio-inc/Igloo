package tsfm

import (
	"fmt"
	"math"
	"slices"

	"github.com/akkio-inc/igloo/internal/modelpack"
)

// TimesFM 2.5 (google-research/timesfm, timesfm_2p5/ and torch/): a
// decoder-only transformer over patches of 32 values and their mask, each
// normalized by the running mean and deviation of the series up to it.
// Each patch's state maps to the next 128 steps' mean and deciles, and
// the last patch's also to 1,024 steps of deciles (the continuous quantile
// head). Horizons past 128 steps feed the median back as four new patches,
// with the keys and values of the patches before cached. Igloo forecasts
// with the flags the TimesFM README recommends: inputs normalized, flip
// invariance (the forecast of -x, negated, averaged in), the continuous
// quantile head up to 1,024 steps, quantile crossing fixed, and
// non-negative series forecast non-negative.

type timesfmConfig struct {
	ContextLimit    int       `json:"context_length"`
	HeadDim         int       `json:"head_dim"`
	Hidden          int       `json:"hidden_size"`
	OutputPatch     int       `json:"horizon_length"`
	Intermediate    int       `json:"intermediate_size"`
	NumHeads        int       `json:"num_attention_heads"`
	NumLayers       int       `json:"num_hidden_layers"`
	Patch           int       `json:"patch_length"`
	QuantileHorizon int       `json:"quantile_horizon_length"`
	Quantiles       []float64 `json:"quantiles"`
	Eps             float32   `json:"rms_norm_eps"`
}

type timesfmLayer struct {
	preAttn, postAttn, preFF, postFF []float32
	qkv, out, ff0, ff1               linear
	queryLN, keyLN                   []float32
	scale                            []float32 // per-dimension query scale
}

type timesfm struct {
	name string
	cfg  timesfmConfig
	*modelMapping
	tokenizer residualBlock
	layers    []timesfmLayer
	point     residualBlock
	quantile  residualBlock
	timescale []float32
}

// timesfmFlags are TimesFM's ForecastConfig flags.
type timesfmFlags struct {
	normalize, flip, continuousHead, positive, fixCrossing bool
}

var recommended = timesfmFlags{normalize: true, flip: true, continuousHead: true, positive: true, fixCrossing: true}

func (c timesfmConfig) validDimensions() bool {
	// Rotary attention splits each head in half. Check the product by
	// division to avoid overflow with dimensions from config.json.
	if c.Hidden <= 0 || c.NumHeads <= 0 || c.HeadDim <= 0 || c.HeadDim%2 != 0 ||
		c.Hidden%c.NumHeads != 0 || c.Hidden/c.NumHeads != c.HeadDim {
		return false
	}
	// At least one input patch and one complete output patch must fit.
	if c.Patch <= 0 || c.OutputPatch <= 0 || c.OutputPatch%c.Patch != 0 || len(c.Quantiles) != 9 ||
		c.QuantileHorizon < c.OutputPatch || c.ContextLimit < c.OutputPatch || c.ContextLimit-c.OutputPatch < c.Patch {
		return false
	}
	rows := c.ContextLimit / c.Patch
	return fitsFloat32(c.ContextLimit, 2) && fitsFloat32(c.QuantileHorizon, len(c.Quantiles)+1, c.Hidden) &&
		fitsFloat32(rows, 3, c.Hidden) && fitsFloat32(rows, c.Intermediate) &&
		fitsFloat32(c.NumLayers, 3, c.Hidden, c.Hidden)
}

func loadTimesFM(m *modelpack.Model) (Model, error) {
	cfg := timesfmConfig{ContextLimit: 16384}
	if err := readConfig(m, &cfg); err != nil {
		return nil, err
	}
	if cfg.HeadDim == 0 && cfg.NumHeads > 0 {
		cfg.HeadDim = cfg.Hidden / cfg.NumHeads
	}
	if !cfg.validDimensions() {
		return nil, fmt.Errorf("model %s: config.json is not a TimesFM 2.5 configuration Igloo runs", m.Name)
	}
	if cfg.Eps == 0 {
		cfg.Eps = 1e-6
	}
	t, err := modelpack.OpenTensors(m.Path("model.safetensors"))
	if err != nil {
		return nil, err
	}
	w := &weights{t: t, err: &err}
	md, hd, q := cfg.Hidden, cfg.HeadDim, len(cfg.Quantiles)+1
	tokHidden := md
	if s := w.shape("tokenizer.hidden_layer.weight"); len(s) == 2 {
		tokHidden = s[0]
	}
	if !fitsFloat32(cfg.ContextLimit/cfg.Patch, tokHidden) {
		_ = t.Close()
		return nil, fmt.Errorf("model %s: invalid TimesFM tokenizer dimensions", m.Name)
	}
	x := &timesfm{name: m.Name, cfg: cfg, modelMapping: newMapping(t)}
	x.tokenizer = w.residualBlock("tokenizer", 2*cfg.Patch, tokHidden, md, true, silu)
	for i := 0; i < cfg.NumLayers && err == nil; i++ {
		lw := w.sub(fmt.Sprintf("stacked_xf.%d.", i))
		l := timesfmLayer{
			preAttn: lw.vec("pre_attn_ln.scale", md), postAttn: lw.vec("post_attn_ln.scale", md),
			preFF: lw.vec("pre_ff_ln.scale", md), postFF: lw.vec("post_ff_ln.scale", md),
			qkv: lw.linear("attn.qkv_proj", md, 3*md, false), out: lw.linear("attn.out", md, md, false),
			ff0: lw.linear("ff0", md, cfg.Intermediate, false), ff1: lw.linear("ff1", cfg.Intermediate, md, false),
			queryLN: lw.vec("attn.query_ln.scale", hd), keyLN: lw.vec("attn.key_ln.scale", hd),
		}
		pds := lw.vec("attn.per_dim_scale.per_dim_scale", hd)
		if err != nil {
			break
		}
		l.scale = make([]float32, hd)
		r := float32(1.442695041 / math.Sqrt(float64(hd)))
		for j, v := range pds {
			l.scale[j] = r * float32(math.Log1p(math.Exp(float64(v))))
		}
		x.layers = append(x.layers, l)
	}
	x.point = w.residualBlock("output_projection_point", md, md, cfg.OutputPatch*q, false, silu)
	x.quantile = w.residualBlock("output_projection_quantiles", md, md, cfg.QuantileHorizon*q, false, silu)
	if err != nil {
		_ = t.Close()
		return nil, fmt.Errorf("model %s: %w", m.Name, err)
	}
	half := hd / 2
	x.timescale = make([]float32, half)
	for i := range half {
		frac := float32(2*i) / float32(hd)
		x.timescale[i] = float32(math.Pow(10000, float64(frac)))
	}
	return x, nil
}

func (x *timesfm) Name() string { return x.name }
func (x *timesfm) Levels() []float64 {
	return slices.Clone(x.cfg.Quantiles)
}
func (x *timesfm) MaxContext() int { return x.cfg.ContextLimit - x.cfg.OutputPatch }
func (x *timesfm) MaxHorizon() int { return 10000 }

// defaultContext is BigQuery's choice of context window for a series of
// n points: the smallest power of two from 64 that holds it, up to
// 8,192, or 15,360.
func defaultContext(n int) int {
	c := 64
	for c < n && c < 8192 {
		c *= 2
	}
	if n > 8192 {
		c = 15360
	}
	return c
}

// Forecast forecasts as TimesFM_2p5.forecast does, compiled with the
// recommended flags, a context of opts.Context (or BigQuery's default) and
// the horizon rounded up to whole output patches.
func (x *timesfm) Forecast(series []float32, horizon int, opts Options) (Forecast, error) {
	if !x.retain() {
		return Forecast{}, errRetired
	}
	defer x.release()
	if horizon <= 0 || horizon > x.MaxHorizon() {
		return Forecast{}, fmt.Errorf("%w: %s forecasts 1 to %d steps", ErrInput, x.name, x.MaxHorizon())
	}
	mc := opts.Context
	if mc <= 0 {
		mc = defaultContext(len(series))
	}
	mc = (min(mc, x.cfg.ContextLimit) + x.cfg.Patch - 1) / x.cfg.Patch * x.cfg.Patch
	mh := (horizon + x.cfg.OutputPatch - 1) / x.cfg.OutputPatch * x.cfg.OutputPatch
	if mc+mh > x.cfg.ContextLimit {
		mc = (x.cfg.ContextLimit - mh) / x.cfg.Patch * x.cfg.Patch
		if mc < x.cfg.Patch {
			return Forecast{}, fmt.Errorf("%w: %s forecasts at most %d steps", ErrInput, x.name, x.cfg.ContextLimit-x.cfg.Patch)
		}
	}
	return x.forecast(series, horizon, mc, mh, recommended), nil
}

// prepareSeries is TimesFM's: leading NaNs stripped, the rest linearly
// interpolated, the last mc points kept, left-padded with masked zeros.
func prepareSeries(s *scratch, series []float32, mc int) ([]float32, []bool) {
	start := 0
	for start < len(series) && isNaN32(series[start]) {
		start++
	}
	allMissing := start == len(series)
	if !allMissing {
		series = series[start:]
	}
	values, mask := s.zeros(mc), s.flags(mc)
	pad := max(0, mc-len(series))
	for i := range pad {
		mask[i] = true
	}
	if allMissing {
		return values, mask
	}
	// A gap at the left edge of the window can still interpolate
	// from a point just outside it.
	from := max(0, len(series)-mc)
	for i := from; i < len(series); {
		if !isNaN32(series[i]) {
			values[pad+i-from] = series[i]
			i++
			continue
		}
		a, b := i-1, i+1
		for isNaN32(series[a]) {
			a--
		}
		for b < len(series) && isNaN32(series[b]) {
			b++
		}
		for ; i < b; i++ {
			v := float64(series[a])
			if b < len(series) {
				v += (float64(series[b]) - v) * float64(i-a) / float64(b-a)
			}
			values[pad+i-from] = float32(v)
		}
	}
	return values, mask
}

func (x *timesfm) forecast(series []float32, horizon, mc, mh int, flags timesfmFlags) Forecast {
	s := workspaces.Get().(*scratch)
	defer s.release()
	inputs, mask := prepareSeries(s, series, mc)
	positive := true
	for _, v := range inputs {
		if v < 0 {
			positive = false
		}
	}
	var mu, sigma float32
	if flags.normalize {
		var sum float32
		for _, v := range inputs {
			sum += v
		}
		mu = sum / float32(len(inputs))
		var ss float32
		for _, v := range inputs {
			ss += (v - mu) * (v - mu)
		}
		sigma = float32(math.Sqrt(float64(ss / float32(len(inputs)-1))))
		div := sigma
		if div < 1e-6 {
			div = 1
		}
		for i, v := range inputs {
			inputs[i] = (v - mu) / div
		}
	}
	nq := len(x.cfg.Quantiles) + 1
	full, spread := x.decode(s, inputs, mask, horizon, flags.flip, flags.continuousHead && mh <= x.cfg.QuantileHorizon)
	if spread != nil {
		for t := range horizon {
			row, quantiles := full[t*nq:(t+1)*nq], spread[t*nq:(t+1)*nq]
			for _, c := range []int{1, 2, 3, 4, 6, 7, 8, 9} {
				row[c] = quantiles[c] - quantiles[5] + row[5]
			}
		}
	}
	if flags.fixCrossing {
		for t := 0; t < horizon; t++ {
			row := full[t*nq : (t+1)*nq]
			for _, c := range []int{4, 3, 2, 1} {
				if !(row[c] < row[c+1]) {
					row[c] = row[c+1]
				}
			}
			for _, c := range []int{6, 7, 8, 9} {
				if !(row[c] > row[c-1]) {
					row[c] = row[c-1]
				}
			}
		}
	}
	if flags.normalize {
		for i, v := range full {
			full[i] = v*sigma + mu
		}
	}
	if positive && flags.positive {
		for i, v := range full {
			if v < 0 {
				full[i] = 0
			}
		}
	}
	f := newForecast(x.Levels(), horizon)
	for c := 1; c < nq; c++ {
		for t := 0; t < horizon; t++ {
			f.Quantiles[c-1][t] = float64(full[t*nq+c])
		}
	}
	for t := range horizon {
		f.Point[t] = float64(full[t*nq+5])
	}
	return f
}

// runningStats is TimesFM's update_running_stats.
type runningStats struct{ n, mu, sigma float32 }

func (s runningStats) update(x []float32, mask []bool) runningStats {
	var incN, sum float32
	for i, v := range x {
		if mask == nil || !mask[i] {
			incN++
			sum += v
		}
	}
	var incMu, incVar float32
	if incN > 0 {
		incMu = sum / incN
		var ss float32
		for i, v := range x {
			if mask == nil || !mask[i] {
				ss += (v - incMu) * (v - incMu)
			}
		}
		incVar = ss / incN
	}
	incSigma := float32(math.Sqrt(float64(incVar)))
	newN := s.n + incN
	if newN == 0 {
		return runningStats{}
	}
	newMu := (s.n*s.mu + incMu*incN) / newN
	newVar := (s.n*s.sigma*s.sigma + incN*incSigma*incSigma + s.n*(s.mu-newMu)*(s.mu-newMu) + incN*(incMu-newMu)*(incMu-newMu)) / newN
	return runningStats{n: newN, mu: newMu, sigma: float32(math.Sqrt(math.Max(0, float64(newVar))))}
}

func revinForward(v, mu, sigma float32) float32 {
	if sigma < 1e-6 {
		sigma = 1
	}
	return (v - mu) / sigma
}

// The two signs share positions, but each has its own running statistics
// and key/value history. With one decode step every layer can reuse the
// same cache storage.
type kvCache struct {
	k, v, rotations              []float32
	batch, capacity, layerStride int
	start, masked                int
}

// decode batches the positive and negative passes for flip invariance.
// Only the median of each pass feeds its own subsequent patches.
func (x *timesfm) decode(s *scratch, inputs []float32, mask []bool, horizon int, flip, continuous bool) ([]float32, []float32) {
	cfg := x.cfg
	p, o, nq := cfg.Patch, cfg.OutputPatch, len(cfg.Quantiles)+1
	steps := (horizon + o - 1) / o
	initial := len(inputs) / p
	// Fully padded patches contribute neither observations nor keys.
	// Keep one token for the output heads if the entire input is padding.
	drop := 0
	for drop < initial-1 && mask[(drop+1)*p-1] {
		drop++
	}
	initial -= drop
	inputs, mask = inputs[drop*p:], mask[drop*p:]
	paths := [2][]float32{inputs}
	batch := 1
	if flip {
		batch = 2
		paths[1] = s.take(len(inputs))
		for i, v := range inputs {
			paths[1][i] = -v
		}
	}
	cache := kvCache{batch: batch, capacity: initial + (steps-1)*(o/p)}
	if mask[p-1] {
		cache.masked = 1
	}
	size := batch * cache.capacity * cfg.Hidden
	if steps > 1 {
		cache.layerStride = size
		size *= len(x.layers)
	}
	cache.k, cache.v = s.take(size), s.take(size)
	cache.rotations = s.rotations(cache.capacity-cache.masked, len(x.timescale), func(pos, i int) float32 {
		return float32(pos) / x.timescale[i]
	})

	full := s.take(horizon * nq)
	var spread, prev []float32
	if continuous {
		spread = s.take(horizon * nq)
	}
	if steps > 1 {
		prev = s.take(batch * o)
	}
	var stats [2]runningStats
	mark := s.used
	n := initial
	for step := range steps {
		s.used = mark
		features := s.zeros(batch * n * 2 * p)
		for path := range batch {
			for i := range n {
				patch := paths[path][i*p : (i+1)*p]
				var padding []bool
				if step == 0 {
					padding = mask[i*p : (i+1)*p]
				}
				st := stats[path].update(patch, padding)
				stats[path] = st
				row := features[(path*n+i)*2*p:][:2*p]
				for j, v := range patch {
					if padding != nil && padding[j] {
						row[p+j] = 1
					} else {
						row[j] = revinForward(v, st.mu, st.sigma)
					}
				}
			}
		}
		h := x.run(s, features, n, &cache)
		if step == 0 && continuous {
			s.predict(x.quantile, h, stats[:batch], nq, spread, nil)
		}
		if step+1 == steps {
			prev = nil
		}
		out := full[step*o*nq : min(horizon, (step+1)*o)*nq]
		s.predict(x.point, h, stats[:batch], nq, out, prev)
		if prev != nil {
			for path := range batch {
				paths[path] = prev[path*o : (path+1)*o]
			}
		}
		n = o / p
	}
	return full, spread
}

// predict projects just the requested prefix of an output head. The two
// passes combine after reversing the deciles of the negated series.
func (s *scratch) predict(head residualBlock, h []float32, stats []runningStats, nq int, dst, prev []float32) {
	mark := s.used
	head.output.out, head.residual.out = len(dst), len(dst)
	out := s.block(head, h, len(stats))
	for path, st := range stats {
		row := out[path*len(dst) : (path+1)*len(dst)]
		for i, v := range row {
			row[i] = v*st.sigma + st.mu
		}
		if prev != nil {
			for t := range len(row) / nq {
				prev[path*(len(row)/nq)+t] = row[t*nq+5]
			}
		}
	}
	copy(dst, out)
	if len(stats) == 2 {
		neg := out[len(dst):]
		for i := 0; i < len(dst); i += nq {
			dst[i] = (dst[i] - neg[i]) / 2
			for q := 1; q < nq; q++ {
				dst[i+q] = (dst[i+q] - neg[i+nq-q]) / 2
			}
		}
	}
	s.used = mark
}

// run consumes n new patches per path and returns their last states.
func (x *timesfm) run(s *scratch, features []float32, n int, cache *kvCache) []float32 {
	cfg := x.cfg
	d := cfg.Hidden
	rows := n * cache.batch
	h := s.block(x.tokenizer, features, rows)
	mark := s.used
	xs := s.take(rows * d)
	scores := s.take(cache.start + n)
	layer := s.used
	for li, l := range x.layers {
		s.used = layer
		rmsNorm(xs, h, d, l.preAttn, cfg.Eps)
		qkv := s.project(l.qkv, xs, rows)
		// Earlier positions in the last layer contribute keys and
		// values but their outputs never reach the prediction heads.
		keep := n
		if li+1 == len(x.layers) {
			keep = 1
			h = suffix(h, h, cache.batch, n, keep, d)
		}
		live := cache.batch * keep
		afterQKV := s.used
		att := s.take(live * d)
		x.attend(cache, li, n, keep, qkv, att, scores)
		// The packed projections are dead once their keys and values
		// have been cached. Reuse them for the attention residual.
		a := qkv[:live*d]
		l.out.apply(a, att, live)
		rmsNorm(a, a, d, l.postAttn, cfg.Eps)
		addTo(a, h)
		rmsNorm(xs, a, d, l.preFF, cfg.Eps)
		s.used = afterQKV
		f := s.project(l.ff0, xs, live)
		silu(f)
		l.ff1.apply(h, f, live)
		rmsNorm(h, h, d, l.postFF, cfg.Eps)
		addTo(h, a)
	}
	cache.start += n
	s.used = mark
	return h
}

// attend caches all n new keys and values per path and computes the
// last keep queries. Each query can see only its own prefix.
func (x *timesfm) attend(cache *kvCache, li, n, keep int, qkv, att, scores []float32) {
	cfg := x.cfg
	d, hd := cfg.Hidden, cfg.HeadDim
	l := &x.layers[li]
	if cache.start < cache.masked {
		clear(att)
	}
	keys, values := cache.k[li*cache.layerStride:], cache.v[li*cache.layerStride:]
	for path := range cache.batch {
		base := path * cache.capacity
		for i := range n {
			pos := cache.start + i
			if pos < cache.masked {
				continue
			}
			rot := cache.rotations[(pos-cache.masked)*hd:][:hd]
			row := qkv[(path*n+i)*3*d:][:3*d]
			k := keys[(base+pos)*d:][:d]
			copy(k, row[d:2*d])
			copy(values[(base+pos)*d:], row[2*d:])
			for j := 0; j < d; j += hd {
				kr := k[j : j+hd]
				rotate(kr, rot)
				rmsNorm(kr, kr, hd, l.keyLN, cfg.Eps)
				if i < n-keep {
					continue
				}
				q := row[j : j+hd]
				rotate(q, rot)
				rmsNorm(q, q, hd, l.queryLN, cfg.Eps)
				for u := range q {
					q[u] *= l.scale[u]
				}
				lo := (base+cache.masked)*d + j
				at := (path*keep+i-(n-keep))*d + j
				attention(att[at:at+hd], q, keys[lo:], values[lo:], d, scores[:pos-cache.masked+1], nil, nil)
			}
		}
	}
}
