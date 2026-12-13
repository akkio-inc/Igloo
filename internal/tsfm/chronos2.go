package tsfm

import (
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/akkio-inc/igloo/internal/modelpack"
)

// Chronos-2 (amazon-science/chronos-forecasting, chronos2/): an encoder
// alone. The context, scaled and then arcsinh-squashed, in patches of 16
// values, their mask and their time (position over the context length),
// each embedded by a residual block; a [REG] token; and a token for each
// output patch, holding only its time. Each layer attends along time, with
// rotary positions, then across the series of a group (one series here: a
// series is its own group), then applies its feed-forward network. The
// output patches' states map to the quantiles of their 16 steps. Horizons
// past max_output_patches×16 steps append nine quantiles' paths to the
// context and forecast again, weighting the paths' quantiles, as the
// official pipeline does.

type chronos2Config struct {
	DModel    int     `json:"d_model"`
	DKV       int     `json:"d_kv"`
	DFF       int     `json:"d_ff"`
	NumLayers int     `json:"num_layers"`
	NumHeads  int     `json:"num_heads"`
	Eps       float32 `json:"layer_norm_epsilon"`
	Act       string  `json:"dense_act_fn"`
	RopeTheta float64 `json:"rope_theta"`
	Chronos   struct {
		ContextLength     int       `json:"context_length"`
		PatchSize         int       `json:"input_patch_size"`
		PatchStride       int       `json:"input_patch_stride"`
		OutputPatchSize   int       `json:"output_patch_size"`
		MaxOutputPatches  int       `json:"max_output_patches"`
		Quantiles         []float64 `json:"quantiles"`
		UseRegToken       bool      `json:"use_reg_token"`
		UseArcsinh        bool      `json:"use_arcsinh"`
		TimeEncodingScale int       `json:"time_encoding_scale"`
	} `json:"chronos_config"`
}

type chronos2Block struct {
	ln1, ln2, ln3 []float32
	time, group   t5Attention
	wi, wo        linear
}

type chronos2 struct {
	name string
	cfg  chronos2Config
	*modelMapping
	shared   []float32
	inEmbed  residualBlock
	blocks   []chronos2Block
	finalLN  []float32
	out      residualBlock
	act      func([]float32)
	invFreq  []float64
	unrolled []float64
}

func loadChronos2(m *modelpack.Model) (Model, error) {
	var cfg chronos2Config
	if err := readConfig(m, &cfg); err != nil {
		return nil, err
	}
	c := &cfg.Chronos
	if cfg.DModel <= 0 || cfg.NumHeads <= 0 || cfg.DKV <= 0 || c.PatchSize <= 0 || c.PatchStride != c.PatchSize ||
		c.OutputPatchSize != c.PatchSize || c.MaxOutputPatches < 0 || len(c.Quantiles) == 0 {
		return nil, fmt.Errorf("model %s: config.json is not a Chronos-2 configuration Igloo runs", m.Name)
	}
	for i, q := range c.Quantiles {
		if q <= 0 || q >= 1 || (i > 0 && q <= c.Quantiles[i-1]) {
			return nil, fmt.Errorf("model %s: invalid Chronos-2 quantile %v", m.Name, q)
		}
	}
	var unrolled []float64
	for i := 1; i <= 9; i++ {
		if q := float64(i) / 10; slices.Contains(c.Quantiles, q) {
			unrolled = append(unrolled, q)
		}
	}
	if len(unrolled) == 0 {
		return nil, fmt.Errorf("model %s: Chronos-2 needs at least one decile for continuation", m.Name)
	}
	if cfg.Eps == 0 {
		cfg.Eps = 1e-6
	}
	if cfg.RopeTheta == 0 {
		cfg.RopeTheta = 10000
	}
	if c.MaxOutputPatches == 0 {
		c.MaxOutputPatches = 1
	}
	if c.TimeEncodingScale == 0 {
		c.TimeEncodingScale = c.ContextLength
	}
	act, err := activation(cfg.Act)
	if err != nil {
		return nil, fmt.Errorf("model %s: %w", m.Name, err)
	}
	t, err := modelpack.OpenTensors(m.Path("model.safetensors"))
	if err != nil {
		return nil, err
	}
	w := &weights{t: t, err: &err}
	d, inner, ff := cfg.DModel, cfg.NumHeads*cfg.DKV, cfg.DFF
	vocab := 1
	if c.UseRegToken {
		vocab = 2
	}
	x := &chronos2{name: m.Name, cfg: cfg, modelMapping: newMapping(t), act: act, unrolled: unrolled}
	x.shared = w.mat("shared.weight", vocab, d)
	x.inEmbed = w.residualBlock("input_patch_embedding", 3*c.PatchSize, ff, d, true, act)
	x.out = w.residualBlock("output_patch_embedding", d, ff, len(c.Quantiles)*c.OutputPatchSize, true, act)
	attn := func(w *weights, name string) t5Attention {
		return t5Attention{q: w.linear(name+".q", d, inner, false), k: w.linear(name+".k", d, inner, false),
			v: w.linear(name+".v", d, inner, false), o: w.linear(name+".o", inner, d, false)}
	}
	for i := 0; i < cfg.NumLayers && err == nil; i++ {
		bw := w.sub(fmt.Sprintf("encoder.block.%d.layer.", i))
		x.blocks = append(x.blocks, chronos2Block{
			ln1: bw.vec("0.layer_norm.weight", d), time: attn(bw, "0.self_attention"),
			ln2: bw.vec("1.layer_norm.weight", d), group: attn(bw, "1.self_attention"),
			ln3: bw.vec("2.layer_norm.weight", d), wi: bw.linear("2.mlp.wi", d, ff, false), wo: bw.linear("2.mlp.wo", ff, d, false),
		})
	}
	x.finalLN = w.vec("encoder.final_layer_norm.weight", d)
	if err != nil {
		_ = t.Close()
		return nil, fmt.Errorf("model %s: %w", m.Name, err)
	}
	for i := 0; i < cfg.DKV; i += 2 {
		x.invFreq = append(x.invFreq, 1/math.Pow(cfg.RopeTheta, float64(float32(i)/float32(cfg.DKV))))
	}
	return x, nil
}

func (x *chronos2) Name() string      { return x.name }
func (x *chronos2) Levels() []float64 { return slices.Clone(x.cfg.Chronos.Quantiles) }
func (x *chronos2) MaxContext() int   { return x.cfg.Chronos.ContextLength }
func (x *chronos2) MaxHorizon() int   { return 10000 }

// Forecast forecasts as Chronos2Pipeline.predict does for one univariate
// series.
func (x *chronos2) Forecast(series []float32, horizon int, opts Options) (Forecast, error) {
	if !x.retain() {
		return Forecast{}, errRetired
	}
	defer x.release()
	if horizon <= 0 || horizon > x.MaxHorizon() {
		return Forecast{}, fmt.Errorf("%w: %s forecasts 1 to %d steps", ErrInput, x.name, x.MaxHorizon())
	}
	c := x.cfg.Chronos
	ctxLen := c.ContextLength
	if opts.Context > 0 && opts.Context < ctxLen {
		ctxLen = opts.Context
	}
	ctx := lastPoints(series, ctxLen)
	ps := c.OutputPatchSize
	patches := func(remaining int) int { return min((remaining+ps-1)/ps, c.MaxOutputPatches) }

	s := workspaces.Get().(*scratch)
	defer s.release()
	np := patches(horizon)
	steps := np * ps
	f := newForecast(x.Levels(), horizon)
	f.writeChunk(0, steps, x.forward(s, [][]float32{ctx}, np))
	if steps < horizon {
		s.used = 0
		paths := s.paths(ctx, len(x.unrolled), c.ContextLength, horizon)
		levels := levels32(c.Quantiles)
		// The loader only selects deciles present in the model's output.
		indices := make([]int, len(x.unrolled))
		for i, level := range x.unrolled {
			indices[i] = sort.Search(len(levels), func(j int) bool { return levels[j] > float32(level) }) - 1
		}
		weights := outer(probMass(x.unrolled), probMass(c.Quantiles))
		w := newQuantileWorkspace(weights)
		column := s.take(len(weights))
		mark := s.used
		for at := steps; at < horizon; at += steps {
			for i, q := range indices {
				paths[i] = advance(paths[i], f.Quantiles[q][at-steps:at])
			}
			np = patches(horizon - at)
			steps = np * ps
			s.used = mark
			samples := x.forward(s, paths, np)
			for t := range min(steps, horizon-at) {
				for i := range column {
					column[i] = samples[i*steps+t]
				}
				if !w.prepare(column) {
					return Forecast{}, fmt.Errorf("model %s: invalid Chronos-2 continuation samples", x.name)
				}
				for q, level := range levels {
					f.Quantiles[q][at+t] = float64(w.at(level))
				}
			}
		}
	}
	f.setMedian()
	return f, nil
}

// probMass is Chronos2Pipeline._get_prob_mass_per_quantile_level, in
// float32 as PyTorch computes it.
func probMass(levels []float64) []float32 {
	out := make([]float32, len(levels))
	var sum float32
	for i := range levels {
		lo, hi := float32(0), float32(1)
		if i > 0 {
			lo = float32(levels[i-1])
		}
		if i+1 < len(levels) {
			hi = float32(levels[i+1])
		}
		out[i] = (hi - lo) / 2
		sum += out[i]
	}
	for i := range out {
		out[i] /= sum
	}
	return out
}

func outer(a, b []float32) []float32 {
	out := make([]float32, 0, len(a)*len(b))
	for _, x := range a {
		for _, y := range b {
			out = append(out, x*y)
		}
	}
	return out
}

// interpolateQuantile is chronos.utils.interpolate_quantiles for one
// query level, in float32: linear between the levels, the outermost
// values beyond.
func interpolateQuantile(levels []float32, value func(int) float32, q float32) float32 {
	if len(levels) == 0 {
		return float32(math.NaN())
	}
	upper := sort.Search(len(levels), func(i int) bool { return levels[i] > q })
	if upper == 0 {
		return value(0)
	}
	if upper == len(levels) {
		return value(upper - 1)
	}
	lo, hi := levels[upper-1], levels[upper]
	a, b := value(upper-1), value(upper)
	return a + (q-lo)/(hi-lo)*(b-a)
}

func levels32(levels []float64) []float32 {
	out := make([]float32, len(levels))
	for i, l := range levels {
		out[i] = float32(l)
	}
	return out
}

// The sample weights are the same at every forecast step. Normalize them
// in float32 once, then accumulate in float64 as PyTorch's CPU cumsum does.
type quantileWorkspace struct {
	weights, cum, sorted []float32
	order                []int
}

func newQuantileWorkspace(weights []float32) quantileWorkspace {
	var total float32
	for _, v := range weights {
		total += v
	}
	if !(total > 0) {
		return quantileWorkspace{}
	}
	n := len(weights)
	w := quantileWorkspace{
		weights: make([]float32, n), cum: make([]float32, n),
		sorted: make([]float32, n), order: make([]int, n),
	}
	for i, v := range weights {
		w.weights[i] = v / total
	}
	return w
}

func (w quantileWorkspace) prepare(samples []float32) bool {
	if len(samples) == 0 || len(samples) != len(w.weights) {
		return false
	}
	for i := range w.order {
		w.order[i] = i
	}
	// Tied predictions may have different weights. Preserve path order.
	slices.SortStableFunc(w.order, func(i, j int) int {
		if samples[i] < samples[j] {
			return -1
		}
		if samples[i] > samples[j] {
			return 1
		}
		return 0
	})
	var acc float64
	for i, j := range w.order {
		acc += float64(w.weights[j])
		w.cum[i] = float32(math.Min(1, math.Max(0, acc)))
		w.sorted[i] = samples[j]
	}
	return true
}

func (w quantileWorkspace) at(q float32) float32 {
	return interpolateQuantile(w.cum, func(i int) float32 { return w.sorted[i] }, q)
}

func weightedQuantiles(levels, weights, samples []float32) []float32 {
	w := newQuantileWorkspace(weights)
	if !w.prepare(samples) {
		return nil
	}
	out := make([]float32, len(levels))
	for i, q := range levels {
		out[i] = w.at(q)
	}
	return out
}

// forward returns one row per path and quantile, with all np output
// patches in time order.
func (x *chronos2) forward(s *scratch, paths [][]float32, np int) []float32 {
	cfg := x.cfg
	c := cfg.Chronos
	ps, nq := c.PatchSize, len(c.Quantiles)
	batch := newChronosBatch(s, paths, ps, np, cfg.NumHeads, cfg.DKV, c.UseRegToken)
	h := batch.embed(paths, x.inEmbed, x.shared, c.TimeEncodingScale, c.UseArcsinh)
	states := x.encode(batch, h)
	out := s.block(x.out, states, batch.count*np)
	result := s.take(len(out))
	for i := range paths {
		for p := range np {
			for q := range nq {
				src := out[((i*np+p)*nq+q)*ps:][:ps]
				dst := result[((i*nq+q)*np+p)*ps:][:ps]
				for j, v := range src {
					if c.UseArcsinh {
						v = float32(math.Sinh(float64(v)))
					}
					dst[j] = v*batch.scale[i] + batch.loc[i]
				}
			}
		}
	}
	return result
}

func (x *chronos2) encode(batch chronosBatch, h []float32) []float32 {
	cfg := x.cfg
	d, n, np := cfg.DModel, batch.n, batch.np
	mark := batch.used
	rotations := batch.rotations(n, len(x.invFreq), func(pos, i int) float32 {
		return float32(pos) * float32(x.invFreq[i])
	})
	xs := batch.take(len(h))
	for i, blk := range x.blocks {
		rmsNorm(xs, h, d, blk.ln1, cfg.Eps)
		queries := xs
		// In the last layer only the prediction tokens need outputs.
		// The full normalized input remains available for keys and values.
		if i+1 == len(x.blocks) {
			h = suffix(h, h, batch.count, n, np, d)
			queries = suffix(batch.take(len(h)), xs, batch.count, n, np, d)
			n = np
		}
		batch.attend(blk.time, h, queries, xs, n, rotations, nil)
		xs = xs[:len(h)]
		// Each univariate path forms a group of one series.
		rmsNorm(xs, h, d, blk.ln2, cfg.Eps)
		batch.attendOne(blk.group, h, xs, batch.count*n)
		rmsNorm(xs, h, d, blk.ln3, cfg.Eps)
		batch.feedForward(h, xs, batch.count*n, blk.wi, blk.wo, x.act)
	}
	if n != np {
		h = suffix(h, h, batch.count, n, np, d)
	}
	rmsNorm(h, h, d, x.finalLN, cfg.Eps)
	batch.used = mark
	return h
}
