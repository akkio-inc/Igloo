package tsfm

import (
	"math"
	"slices"
)

// Keep the returned forecast independent of scratch and of later calls.
// Each row has its own capacity, so appending cannot change another row.
func newForecast(levels []float64, horizon int) Forecast {
	data := make([]float64, (len(levels)+1)*horizon)
	f := Forecast{Levels: levels, Quantiles: make([][]float64, len(levels)), Point: data[:horizon:horizon]}
	for q := range levels {
		data = data[horizon:]
		f.Quantiles[q] = data[:horizon:horizon]
	}
	return f
}

func (f Forecast) writeChunk(at, steps int, values []float32) {
	width := min(steps, len(f.Point)-at)
	for q, row := range f.Quantiles {
		for i, v := range values[q*steps : q*steps+width] {
			row[at+i] = float64(v)
		}
	}
}

func (f Forecast) setMedian() {
	if i := slices.Index(f.Levels, 0.5); i >= 0 {
		copy(f.Point, f.Quantiles[i])
		return
	}
	for t := range f.Point {
		f.Point[t] = f.QuantileAt(0.5, t)
	}
}

// Each path starts with the same context, then rolls forward along one
// quantile. Only the most recent context window is needed at each step.
func (s *scratch) paths(ctx []float32, count, limit, horizon int) [][]float32 {
	width := len(ctx) + horizon - 1
	if limit > 0 {
		width = min(width, limit)
	}
	data := s.take(count * width)
	paths := make([][]float32, count)
	for i := range paths {
		paths[i] = data[:len(ctx):width]
		copy(paths[i], ctx)
		data = data[width:]
	}
	return paths
}

func advance(path []float32, predictions []float64) []float32 {
	keep := min(len(predictions), cap(path))
	old := min(len(path), cap(path)-keep)
	copy(path, path[len(path)-old:])
	path = path[:old+keep]
	for i, v := range predictions[len(predictions)-keep:] {
		path[old+i] = float32(v)
	}
	return path
}

// A Chronos batch contains equal-length paths from a single forecast.
// Dense layers see one matrix. Attention stays within each path.
type chronosBatch struct {
	*scratch
	count, n, heads, hd int
	ps, nc, np          int // patch size, context patches, prediction patches
	observed            []bool
	loc, scale          []float32
}

func newChronosBatch(s *scratch, paths [][]float32, ps, np, heads, hd int, reg bool) chronosBatch {
	nc := (len(paths[0]) + ps - 1) / ps
	n := nc + np
	if reg {
		n++
	}
	b := chronosBatch{
		scratch: s, count: len(paths), n: n, heads: heads, hd: hd,
		ps: ps, nc: nc, np: np,
	}
	b.observed = s.flags(len(paths) * n)
	b.loc, b.scale = s.take(len(paths)), s.take(len(paths))
	for i, path := range paths {
		b.loc[i], b.scale[i] = instanceNorm(path)
	}
	return b
}

// embed packs normalized context patches and their masks. Chronos-2 also
// embeds time coordinates and one shared set of future patches.
func (b chronosBatch) embed(paths [][]float32, layer residualBlock, shared []float32, timeScale int, arcsinh bool) []float32 {
	d, width := layer.output.out, layer.hidden.in
	ps, nc, np := b.ps, b.nc, b.np
	h := b.take(b.count * b.n * d)
	mark := b.used
	rows := b.count*nc + np
	features := b.zeros(rows * width)
	for i, ctx := range paths {
		pad := nc*ps - len(ctx)
		seen := b.observed[i*b.n : (i+1)*b.n]
		for p := range nc {
			row := features[(i*nc+p)*width:][:width]
			if np > 0 {
				for j := range ps {
					row[j] = float32((p-nc)*ps+j) / float32(timeScale)
				}
				row = row[ps:]
			}
			for j := range ps {
				at := p*ps + j - pad
				if at < 0 || isNaN32(ctx[at]) {
					continue
				}
				v := (ctx[at] - b.loc[i]) / b.scale[i]
				if arcsinh {
					v = float32(math.Asinh(float64(v)))
				}
				row[j], row[ps+j] = v, 1
				seen[p] = true
			}
		}
		for j := nc; j < b.n; j++ {
			seen[j] = true
		}
	}
	for p := range np {
		row := features[(b.count*nc+p)*width:]
		for j := range ps {
			row[j] = float32(p*ps+j) / float32(timeScale)
		}
	}
	emb := b.block(layer, features, rows)
	future := emb[b.count*nc*d:]
	for i := range paths {
		dst := h[i*b.n*d : (i+1)*b.n*d]
		copy(dst, emb[i*nc*d:(i+1)*nc*d])
		if b.n > nc+np {
			copy(dst[nc*d:], shared[d:2*d])
		}
		copy(dst[(b.n-np)*d:], future)
	}
	b.used = mark
	return h
}

// attend adds the attention projection to h. A shorter query sequence
// uses the last nq positions, with all n keys and their original mask.
func (b chronosBatch) attend(l t5Attention, h, queries, memory []float32, nq int, rotations, relative []float32) {
	mark := b.used
	q := b.project(l.q, queries, b.count*nq)
	k := b.project(l.k, memory, b.count*b.n)
	v := b.project(l.v, memory, b.count*b.n)
	// Each head owns a disjoint range of query and key channels.
	// Give each worker a separate score vector for the softmax.
	work := b.count * nq * b.n * b.heads * b.hd
	parts := max(1, min(currentThreads(), b.count*b.heads, work/(1<<17)))
	a := &b.scratch.attention
	*a = attentionHeads{
		batch: b, nq: nq, parts: parts, q: q, k: k, v: v,
		rotations: rotations, relative: relative, scores: b.take(parts * b.n),
	}
	switch {
	case b.n == 0:
		clear(q)
	case parts == 1:
		a.run(0, nil)
	default:
		parallel(a, parts, &b.done, nil)
	}
	*a = attentionHeads{}
	addTo(h, b.project(l.o, q, b.count*nq))
	b.used = mark
}

type attentionHeads struct {
	batch                       chronosBatch
	nq, parts                   int
	q, k, v                     []float32
	rotations, relative, scores []float32
}

func (a *attentionHeads) run(id int, _ *[16]float32) {
	b := a.batch
	stride := b.heads * b.hd
	scores := a.scores[id*b.n : (id+1)*b.n]
	for index := id; index < b.count*b.heads; index += a.parts {
		path, head := index/b.heads, index%b.heads
		seen := b.observed[path*b.n : (path+1)*b.n]
		off := path*b.n*stride + head*b.hd
		keys, values := a.k[off:], a.v[off:]
		query := a.q[path*a.nq*stride+head*b.hd:]
		if a.rotations != nil {
			width := len(a.rotations) / b.n
			for pos := range b.n {
				table := a.rotations[pos*width : (pos+1)*width]
				rotate(keys[pos*stride:][:b.hd], table)
				if i := pos - (b.n - a.nq); i >= 0 {
					rotate(query[i*stride:][:b.hd], table)
				}
			}
		}
		for i := range a.nq {
			qi := query[i*stride:][:b.hd]
			var bias []float32
			if a.relative != nil {
				// The bias depends only on key minus query position.
				start := head*(2*b.n-1) + a.nq - 1 - i
				bias = a.relative[start : start+b.n]
			}
			attention(qi, qi, keys, values, stride, scores, bias, seen)
		}
	}
}

// With just one token to attend to, attention returns its value directly.
func (s *scratch) attendOne(l t5Attention, h, x []float32, rows int) {
	mark := s.used
	v := s.project(l.v, x, rows)
	l.o.apply(x, v, rows)
	addTo(h, x)
	s.used = mark
}

func (s *scratch) feedForward(h, x []float32, rows int, wi, wo linear, act func([]float32)) {
	mark := s.used
	f := s.project(wi, x, rows)
	act(f)
	wo.apply(x, f, rows)
	addTo(h, x)
	s.used = mark
}
