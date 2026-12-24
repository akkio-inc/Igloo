package tsfm

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"

	"github.com/akkio-inc/igloo/internal/modelpack"
)

// Chronos-Bolt (amazon-science/chronos-forecasting, chronos_bolt.py): the
// context, scaled to zero mean and unit variance, in patches of 16 values
// and their mask, each embedded by a residual block; a T5 encoder over the
// patches and a [REG] token; one step of a T5 decoder from its start
// token, attending to the encoder; and a residual block that maps the
// decoder's state to the quantiles of the next prediction_length (64)
// steps. Longer horizons append each quantile's path to the context and
// forecast again, reducing the paths' quantiles to the model's levels, as
// the official pipeline does.

type chronosBoltConfig struct {
	DModel         int     `json:"d_model"`
	DKV            int     `json:"d_kv"`
	DFF            int     `json:"d_ff"`
	NumLayers      int     `json:"num_layers"`
	NumDecLayers   int     `json:"num_decoder_layers"`
	NumHeads       int     `json:"num_heads"`
	RelBuckets     int     `json:"relative_attention_num_buckets"`
	RelMaxDistance int     `json:"relative_attention_max_distance"`
	Eps            float32 `json:"layer_norm_epsilon"`
	Act            string  `json:"dense_act_fn"`
	FeedForward    string  `json:"feed_forward_proj"`
	DecoderStart   int     `json:"decoder_start_token_id"`
	Chronos        struct {
		ContextLength    int       `json:"context_length"`
		PredictionLength int       `json:"prediction_length"`
		PatchSize        int       `json:"input_patch_size"`
		PatchStride      int       `json:"input_patch_stride"`
		Quantiles        []float64 `json:"quantiles"`
		UseRegToken      bool      `json:"use_reg_token"`
	} `json:"chronos_config"`
}

// t5Block is a layer of T5: self-attention, cross-attention in the
// decoder, and the feed-forward network, each after an RMS norm and
// added to its input.
type t5Block struct {
	ln1, ln2, ln3 []float32
	self, cross   t5Attention
	wi, wo        linear
}

type t5Attention struct {
	q, k, v, o linear
}

type chronosBolt struct {
	name string
	cfg  chronosBoltConfig
	*modelMapping
	shared  []float32 // vocab × d
	inEmbed residualBlock
	enc     []t5Block
	encLN   []float32
	relBias []float32 // buckets × heads, the encoder's
	dec     []t5Block
	decLN   []float32
	out     residualBlock
	act     func([]float32)
}

func readConfig(m *modelpack.Model, v any) error {
	b, err := m.ReadFile("config.json")
	if err != nil {
		return err
	}
	if err := json.Unmarshal(b, v); err != nil {
		return fmt.Errorf("model %s's config.json: %w", m.Name, err)
	}
	return nil
}

func activation(name string) (func([]float32), error) {
	switch name {
	case "relu":
		return relu, nil
	case "silu", "swish":
		return silu, nil
	}
	return nil, fmt.Errorf("activation %q is not supported", name)
}

func loadChronosBolt(m *modelpack.Model) (Model, error) {
	var cfg chronosBoltConfig
	if err := readConfig(m, &cfg); err != nil {
		return nil, err
	}
	c := cfg.Chronos
	if cfg.DModel <= 0 || cfg.NumHeads <= 0 || cfg.DKV <= 0 || c.PatchSize <= 0 || c.PatchStride != c.PatchSize ||
		c.PredictionLength <= 0 || len(c.Quantiles) == 0 || !slices.IsSorted(c.Quantiles) {
		return nil, fmt.Errorf("model %s: config.json is not a Chronos-Bolt configuration Igloo runs", m.Name)
	}
	if cfg.FeedForward != "" && cfg.FeedForward != "relu" && cfg.FeedForward != cfg.Act {
		return nil, fmt.Errorf("model %s: gated feed-forward layers are not supported", m.Name)
	}
	if cfg.Eps == 0 {
		cfg.Eps = 1e-6
	}
	if cfg.RelBuckets == 0 {
		cfg.RelBuckets = 32
	}
	if cfg.RelMaxDistance == 0 {
		cfg.RelMaxDistance = 128
	}
	if cfg.NumDecLayers == 0 {
		cfg.NumDecLayers = cfg.NumLayers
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
	b := &chronosBolt{name: m.Name, cfg: cfg, modelMapping: newMapping(t), act: act}
	b.shared = w.mat("shared.weight", vocab, d)
	b.inEmbed = w.residualBlock("input_patch_embedding", 2*c.PatchSize, ff, d, true, act)
	b.out = w.residualBlock("output_patch_embedding", d, ff, len(c.Quantiles)*c.PredictionLength, true, act)
	attn := func(w *weights, name string) t5Attention {
		return t5Attention{q: w.linear(name+".q", d, inner, false), k: w.linear(name+".k", d, inner, false),
			v: w.linear(name+".v", d, inner, false), o: w.linear(name+".o", inner, d, false)}
	}
	for i := 0; i < cfg.NumLayers && err == nil; i++ {
		bw := w.sub(fmt.Sprintf("encoder.block.%d.layer.", i))
		b.enc = append(b.enc, t5Block{
			ln1: bw.vec("0.layer_norm.weight", d), self: attn(bw, "0.SelfAttention"),
			ln2: bw.vec("1.layer_norm.weight", d), wi: bw.linear("1.DenseReluDense.wi", d, ff, false),
			wo: bw.linear("1.DenseReluDense.wo", ff, d, false),
		})
	}
	b.relBias = w.mat("encoder.block.0.layer.0.SelfAttention.relative_attention_bias.weight", cfg.RelBuckets, cfg.NumHeads)
	b.encLN = w.vec("encoder.final_layer_norm.weight", d)
	for i := 0; i < cfg.NumDecLayers && err == nil; i++ {
		bw := w.sub(fmt.Sprintf("decoder.block.%d.layer.", i))
		b.dec = append(b.dec, t5Block{
			ln1: bw.vec("0.layer_norm.weight", d), self: attn(bw, "0.SelfAttention"),
			ln2: bw.vec("1.layer_norm.weight", d), cross: attn(bw, "1.EncDecAttention"),
			ln3: bw.vec("2.layer_norm.weight", d), wi: bw.linear("2.DenseReluDense.wi", d, ff, false),
			wo: bw.linear("2.DenseReluDense.wo", ff, d, false),
		})
	}
	b.decLN = w.vec("decoder.final_layer_norm.weight", d)
	if err != nil {
		_ = t.Close()
		return nil, fmt.Errorf("model %s: %w", m.Name, err)
	}
	return b, nil
}

func (b *chronosBolt) Name() string       { return b.name }
func (b *chronosBolt) Levels() []float64  { return slices.Clone(b.cfg.Chronos.Quantiles) }
func (b *chronosBolt) MaxContext() int    { return b.cfg.Chronos.ContextLength }
func (b *chronosBolt) MaxHorizon() int    { return 10000 }
func (b *chronosBolt) predictionLen() int { return b.cfg.Chronos.PredictionLength }
func (b *chronosBolt) numQuantiles() int  { return len(b.cfg.Chronos.Quantiles) }

// Forecast forecasts as ChronosBoltPipeline.predict does.
func (b *chronosBolt) Forecast(series []float32, horizon int, opts Options) (Forecast, error) {
	if !b.retain() {
		return Forecast{}, errRetired
	}
	defer b.release()
	if horizon <= 0 || horizon > b.MaxHorizon() {
		return Forecast{}, fmt.Errorf("%w: %s forecasts 1 to %d steps", ErrInput, b.name, b.MaxHorizon())
	}
	ctxLen := b.cfg.Chronos.ContextLength
	if opts.Context > 0 && opts.Context < ctxLen {
		ctxLen = opts.Context
	}
	ctx := lastPoints(series, ctxLen)
	nq, pl := b.numQuantiles(), b.predictionLen()
	f := newForecast(b.Levels(), horizon)
	s := workspaces.Get().(*scratch)
	defer s.release()
	f.writeChunk(0, pl, b.forward(s, [][]float32{ctx}))
	if pl < horizon {
		s.used = 0
		paths := s.paths(ctx, nq, b.cfg.Chronos.ContextLength, horizon)
		column := make([]float64, nq*nq)
		mark := s.used
		for at := pl; at < horizon; at += pl {
			for q := range paths {
				paths[q] = advance(paths[q], f.Quantiles[q][at-pl:at])
			}
			s.used = mark
			samples := b.forward(s, paths)
			for t := range min(pl, horizon-at) {
				for i := range column {
					column[i] = float64(samples[i*pl+t])
				}
				slices.Sort(column)
				for q, level := range f.Levels {
					f.Quantiles[q][at+t] = float64(float32(linearQuantile(column, level)))
				}
			}
		}
	}
	f.setMedian()
	return f, nil
}

// linearQuantile is torch.quantile's default (linear) interpolation of
// sorted values.
func linearQuantile(sorted []float64, p float64) float64 {
	pos := p * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := min(lo+1, len(sorted)-1)
	w := pos - float64(lo)
	return sorted[lo] + w*(sorted[hi]-sorted[lo])
}

// instanceNorm scales x to zero mean and unit variance over its values
// that are numbers, as Chronos' InstanceNorm: loc, scale.
func instanceNorm(x []float32) (float32, float32) {
	var sum float64
	n := 0
	for _, v := range x {
		if !isNaN32(v) {
			sum += float64(v)
			n++
		}
	}
	if n == 0 {
		return 0, 1
	}
	loc := float32(sum / float64(n))
	var ss float64
	for _, v := range x {
		if !isNaN32(v) {
			d := float64(v - loc)
			ss += d * d
		}
	}
	scale := float32(math.Sqrt(ss / float64(n)))
	if scale == 0 {
		scale = 1e-5
	}
	return loc, scale
}

// forward returns the next prediction_length steps in path, quantile,
// time order. The caller consumes the result before reusing the scratch.
func (b *chronosBolt) forward(s *scratch, paths [][]float32) []float32 {
	cfg := b.cfg
	c := cfg.Chronos
	batch := newChronosBatch(s, paths, c.PatchSize, 0, cfg.NumHeads, cfg.DKV, c.UseRegToken)
	h := batch.embed(paths, b.inEmbed, b.shared, 0, false)
	b.encode(batch, h)
	dec := b.decode(batch, h)
	out := s.block(b.out, dec, len(paths))
	width := b.out.output.out
	for i := range paths {
		row := out[i*width : (i+1)*width]
		for j, v := range row {
			row[j] = v*batch.scale[i] + batch.loc[i]
		}
	}
	return out
}

// t5Bucket is T5's relative position bucket.
func t5Bucket(rel int, bidirectional bool, numBuckets, maxDistance int) int {
	bucket := 0
	if bidirectional {
		numBuckets /= 2
		if rel > 0 {
			bucket += numBuckets
		}
		if rel < 0 {
			rel = -rel
		}
	} else {
		rel = -min(rel, 0)
	}
	maxExact := numBuckets / 2
	if rel < maxExact {
		return bucket + rel
	}
	large := maxExact + int(math.Log(float64(rel)/float64(maxExact))/math.Log(float64(maxDistance)/float64(maxExact))*
		float64(numBuckets-maxExact))
	return bucket + min(large, numBuckets-1)
}

// encode runs the T5 encoder over each path's n tokens.
func (b *chronosBolt) encode(batch chronosBatch, h []float32) {
	cfg := b.cfg
	n, d := batch.n, cfg.DModel
	if n == 0 {
		return
	}
	mark := batch.used
	// Positions with the same distance use the same bias. Store each
	// diagonal once, shared by every path and every encoder layer.
	width := 2*n - 1
	relative := batch.take(cfg.NumHeads * width)
	for j := range width {
		bucket := t5Bucket(j-(n-1), true, cfg.RelBuckets, cfg.RelMaxDistance)
		for hd := range cfg.NumHeads {
			relative[hd*width+j] = b.relBias[bucket*cfg.NumHeads+hd]
		}
	}
	x := batch.take(len(h))
	for _, blk := range b.enc {
		rmsNorm(x, h, d, blk.ln1, cfg.Eps)
		batch.attend(blk.self, h, x, x, n, nil, relative)
		rmsNorm(x, h, d, blk.ln2, cfg.Eps)
		batch.feedForward(h, x, batch.count*n, blk.wi, blk.wo, b.act)
	}
	rmsNorm(h, h, d, b.encLN, cfg.Eps)
	batch.used = mark
}

// decode runs one T5 decoder step from the start token for each path.
func (b *chronosBolt) decode(batch chronosBatch, enc []float32) []float32 {
	cfg := b.cfg
	d := cfg.DModel
	h := batch.take(batch.count * d)
	start := b.shared[cfg.DecoderStart*d : (cfg.DecoderStart+1)*d]
	for i := range batch.count {
		copy(h[i*d:], start)
	}
	mark := batch.used
	x := batch.take(len(h))
	for _, blk := range b.dec {
		rmsNorm(x, h, d, blk.ln1, cfg.Eps)
		batch.attendOne(blk.self, h, x, batch.count)
		rmsNorm(x, h, d, blk.ln2, cfg.Eps)
		batch.attend(blk.cross, h, x, enc, 1, nil, nil)
		rmsNorm(x, h, d, blk.ln3, cfg.Eps)
		batch.feedForward(h, x, batch.count, blk.wi, blk.wo, b.act)
	}
	rmsNorm(h, h, d, b.decLN, cfg.Eps)
	batch.used = mark
	return h
}
