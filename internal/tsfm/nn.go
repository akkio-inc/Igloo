package tsfm

import (
	"fmt"
	"math"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/akkio-inc/igloo/internal/modelpack"
)

// The networks' building blocks, in float32 as the weights are: dense
// layers, residual blocks, RMS norms, attention. Activations are row-major
// matrices, a row a token.

// linear is a dense layer y = xWᵀ + b, its weight W of out rows of in
// values, as PyTorch keeps nn.Linear's.
type linear struct {
	w       []float32
	b       []float32
	in, out int
}

// weights reads a model's tensors by name.
type weights struct {
	t      *modelpack.Tensors
	prefix string
	err    *error // shared by the whole tree of block readers
}

func (w *weights) sub(prefix string) *weights {
	return &weights{t: w.t, prefix: w.prefix + prefix, err: w.err}
}

// fitsFloat32 checks both the element count and the allocation size.
func fitsFloat32(dims ...int) bool {
	size := 4
	for _, d := range dims {
		if d <= 0 || d > math.MaxInt/size {
			return false
		}
		size *= d
	}
	return true
}

func (w *weights) read(name string, shape ...int) []float32 {
	if *w.err != nil {
		return nil
	}
	if !fitsFloat32(shape...) {
		*w.err = fmt.Errorf("tensor %s%s has invalid dimensions %v", w.prefix, name, shape)
		return nil
	}
	t, err := w.t.Get(w.prefix+name, shape...)
	*w.err = err
	return t.Data
}

// vec reads a vector of n values.
func (w *weights) vec(name string, n int) []float32 { return w.read(name, n) }

// mat reads a matrix of rows×cols values.
func (w *weights) mat(name string, rows, cols int) []float32 {
	return w.read(name, rows, cols)
}

// shape returns tensor name's shape, or nil.
func (w *weights) shape(name string) []int {
	t, err := w.t.Get(w.prefix + name)
	if err != nil {
		return nil
	}
	return t.Shape
}

func (w *weights) has(name string) bool { return w.t.Has(w.prefix + name) }

// linear reads a dense layer, with its bias if bias.
func (w *weights) linear(name string, in, out int, bias bool) linear {
	l := linear{w: w.mat(name+".weight", out, in), in: in, out: out}
	if bias {
		l.b = w.vec(name+".bias", out)
	}
	return l
}

// A forecast owns its scratch buffers until its final results have been
// copied out. Restoring used to a saved mark frees the later buffers for
// the next layer, without keeping any reference to mapped weights.
type scratch struct {
	buffers   [][]float32
	used      int
	mask      []bool
	attention attentionHeads
	done      sync.WaitGroup
}

var workspaces = sync.Pool{New: func() any { return new(scratch) }}

func (s *scratch) release() {
	s.used = 0
	workspaces.Put(s)
}

// take returns uninitialized storage. Call zeros for partially filled rows.
func (s *scratch) take(n int) []float32 {
	i := s.used
	s.used++
	if i == len(s.buffers) {
		s.buffers = append(s.buffers, nil)
	}
	if cap(s.buffers[i]) < n {
		s.buffers[i] = make([]float32, n)
	}
	return s.buffers[i][:n:n]
}

func (s *scratch) zeros(n int) []float32 {
	v := s.take(n)
	clear(v)
	return v
}

func (s *scratch) flags(n int) []bool {
	if cap(s.mask) < n {
		s.mask = make([]bool, n)
	}
	clear(s.mask[:n])
	return s.mask[:n]
}

// apply computes y = xWᵀ + b for the rows of x.
func (l linear) apply(y, x []float32, rows int) {
	matmulNT(y, x, rows, l.in, l.w, l.out, l.b)
}

func (s *scratch) project(l linear, x []float32, rows int) []float32 {
	y := s.take(rows * l.out)
	l.apply(y, x, rows)
	return y
}

// residualBlock is Chronos' and TimesFM's ResidualBlock:
// output(act(hidden(x))) + residual(x).
type residualBlock struct {
	hidden, output, residual linear
	act                      func([]float32)
}

func (w *weights) residualBlock(name string, in, hidden, out int, bias bool, act func([]float32)) residualBlock {
	return residualBlock{
		hidden: w.linear(name+".hidden_layer", in, hidden, bias), output: w.linear(name+".output_layer", hidden, out, bias),
		residual: w.linear(name+".residual_layer", in, out, bias), act: act,
	}
}

func (s *scratch) block(r residualBlock, x []float32, rows int) []float32 {
	y := s.take(rows * r.output.out)
	mark := s.used
	h := s.project(r.hidden, x, rows)
	r.act(h)
	r.output.apply(y, h, rows)
	s.used = mark
	addTo(y, s.project(r.residual, x, rows))
	s.used = mark
	return y
}

// rotations computes a cosine/sine pair once per position and frequency.
// Both projections, all heads, paths and layers reuse the same table.
func (s *scratch) rotations(n, half int, angle func(pos, i int) float32) []float32 {
	table := s.take(n * half * 2)
	for pos := range n {
		row := table[pos*half*2:]
		for i := range half {
			sin, cos := math.Sincos(float64(angle(pos, i)))
			row[2*i], row[2*i+1] = float32(cos), float32(sin)
		}
	}
	return table
}

func rotate(v, table []float32) {
	half := len(v) / 2
	for i := range len(table) / 2 {
		a, b := v[i], v[i+half]
		cos, sin := table[2*i], table[2*i+1]
		v[i] = a*cos - b*sin
		v[i+half] = b*cos + a*sin
	}
}

// suffix copies the last keep rows of each path. In place, no copy
// can extend into the next path's source rows.
func suffix(dst, src []float32, batch, n, keep, d int) []float32 {
	width := keep * d
	for i := range batch {
		end := (i + 1) * n * d
		copy(dst[i*width:], src[end-width:end])
	}
	return dst[:batch*width]
}

func addTo(dst, src []float32) {
	for i := range dst {
		dst[i] += src[i]
	}
}

func relu(x []float32) {
	for i, v := range x {
		if v < 0 {
			x[i] = 0
		}
	}
}

// silu is x·sigmoid(x), PyTorch's SiLU and TimesFM's swish.
func silu(x []float32) {
	for i, v := range x {
		x[i] = v / (1 + float32(math.Exp(float64(-v))))
	}
}

// rmsNorm scales each row of x, of n values, to unit root mean square and
// multiplies by weight: T5's layer norm and TimesFM's RMSNorm.
func rmsNorm(dst, x []float32, n int, weight []float32, eps float32) {
	for r := 0; r+n <= len(x); r += n {
		row := x[r : r+n]
		var ss float32
		for _, v := range row {
			ss += v * v
		}
		inv := float32(1 / math.Sqrt(float64(ss/float32(n)+eps)))
		out := dst[r : r+n]
		for i, v := range row {
			out[i] = v * inv * weight[i]
		}
	}
}

// softmax normalizes x in place.
func softmax(x []float32) {
	m := float32(math.Inf(-1))
	for _, v := range x {
		if v > m {
			m = v
		}
	}
	var sum float32
	for i, v := range x {
		e := float32(math.Exp(float64(v - m)))
		x[i] = e
		sum += e
	}
	for i := range x {
		x[i] /= sum
	}
}

// minFloat32 is torch.finfo(torch.float32).min, which masks attention.
const minFloat32 = -math.MaxFloat32

// attention computes softmax(q·kᵀ + bias) v for one query of one head.
// Keys and values are at stride in their matrices. The result can replace q.
func attention(out, q, k, v []float32, stride int, scores, bias []float32, observed []bool) {
	d := len(q)
	for j := range scores {
		var offset float32
		if bias != nil {
			offset = bias[j]
		}
		if observed != nil && !observed[j] {
			offset += minFloat32
		}
		scores[j] = dot(q, k[j*stride:j*stride+d]) + offset
	}
	softmax(scores)
	clear(out)
	j := 0
	for ; j+4 <= len(scores); j += 4 {
		a, b, c, e := scores[j], scores[j+1], scores[j+2], scores[j+3]
		values := v[j*stride:]
		v0, v1 := values[:d], values[stride:stride+d]
		v2, v3 := values[2*stride:2*stride+d], values[3*stride:3*stride+d]
		for i, z := range out {
			z += a * v0[i]
			z += b * v1[i]
			z += c * v2[i]
			z += e * v3[i]
			out[i] = z
		}
	}
	for ; j < len(scores); j++ {
		axpy(out, v[j*stride:j*stride+d], scores[j])
	}
}

func dot(a, b []float32) float32 {
	b = b[:len(a)]
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= len(a); i += 4 {
		s0 += a[i] * b[i]
		s1 += a[i+1] * b[i+1]
		s2 += a[i+2] * b[i+2]
		s3 += a[i+3] * b[i+3]
	}
	for ; i < len(a); i++ {
		s0 += a[i] * b[i]
	}
	return (s0 + s1) + (s2 + s3)
}

// axpy adds a·x to y.
func axpy(y, x []float32, a float32) {
	x = x[:len(y)]
	for i := range y {
		y[i] += a * x[i]
	}
}

// threads is how many goroutines a matrix product may use; 1 when the
// caller parallelizes over series instead.
var threads = runtime.GOMAXPROCS(0)

// matmulNT computes y = xWᵀ + b: x of m rows of k values, W of n rows of k
// values, y of m rows of n values.
func matmulNT(y, x []float32, m, k int, w []float32, n int, b []float32) {
	if m < 0 || k < 0 || n < 0 || len(x) < m*k || len(w) < n*k || len(y) < m*n || (b != nil && len(b) < n) {
		panic(fmt.Sprintf("tsfm: matmul of %d×%d by %d×%d into %d", m, k, n, k, len(y)))
	}
	if m == 0 || n == 0 {
		return
	}
	p := products.Get().(*product)
	// Short projections still process four rows in the vector kernel.
	workers := min(currentThreads(), (n+15)/16, max(4, m)*k*n/(1<<17))
	if workers < 2 {
		gemmNT(&p.acc, y, x, m, k, w, n, b, 0, n)
	} else {
		p.y, p.x, p.w, p.b = y, x, w, b
		p.m, p.k, p.n = m, k, n
		// A few cache-line aligned bands per worker let faster cores
		// pick up more columns without synchronizing on each tile.
		p.band = 16 * max(1, n/(3*workers*16))
		p.next.Store(0)
		parallel(p, workers, &p.done, &p.acc)
		// The weights may be unmapped as soon as the forecast returns.
		p.y, p.x, p.w, p.b = nil, nil, nil, nil
	}
	products.Put(p)
}

type product struct {
	y, x, w, b    []float32
	m, k, n, band int
	next          atomic.Int64
	done          sync.WaitGroup
	acc           [16]float32
}

var products = sync.Pool{New: func() any { return new(product) }}

type kernel interface {
	run(id int, acc *[16]float32)
}

type task struct {
	kernel
	id   int
	done *sync.WaitGroup
}

// Matrix products and attention share a bounded set of workers across all
// forecasts. Each worker owns its accumulators for the life of the loop.
var kernelWorkers = sync.OnceValue(func() chan task {
	count := max(1, runtime.GOMAXPROCS(0)-1)
	jobs := make(chan task, count)
	for range count {
		go func() {
			var acc [16]float32
			for job := range jobs {
				job.run(job.id, &acc)
				job.done.Done()
			}
		}()
	}
	return jobs
})

// The caller takes the first part and waits for every reader before
// returning the forecast's scratch space or releasing mapped weights.
func parallel(k kernel, count int, done *sync.WaitGroup, acc *[16]float32) {
	jobs := kernelWorkers()
	done.Add(count - 1)
	for i := 1; i < count; i++ {
		jobs <- task{k, i, done}
	}
	k.run(0, acc)
	done.Wait()
}

func (p *product) run(_ int, acc *[16]float32) {
	for {
		end := int(p.next.Add(int64(p.band)))
		if end-p.band >= p.n {
			return
		}
		gemmNT(acc, p.y, p.x, p.m, p.k, p.w, p.n, p.b, end-p.band, min(p.n, end))
	}
}

// gemmNT keeps panels of inputs and weights hot while computing the
// columns [from, to). Each kernel call overwrites all 16 accumulators.
func gemmNT(acc *[16]float32, y, x []float32, m, k int, w []float32, n int, b []float32, from, to int) {
	end := from + ((to - from) &^ 3)
	full := m &^ 3
	if k < 4 {
		end = from
	}
	if full > 0 && from < end {
		// Budget 192 KiB each for activations and weights. A panel
		// always contains an integral number of 4×4 tiles.
		panel := max(4, ((48<<10)/k)&^3)
		for left := from; left < end; left += panel {
			right := min(end, left+panel)
			for base := 0; base < full; base += panel {
				stop := min(full, base+panel)
				for j := left; j < right; j += 4 {
					wp := w[j*k : (j+4)*k]
					for i := base; i < stop; i += 4 {
						xp := x[i*k : (i+4)*k]
						dot4x4(acc, xp[:k], xp[k:2*k], xp[2*k:3*k], xp[3*k:],
							wp[:k], wp[k:2*k], wp[2*k:3*k], wp[3*k:])
						at := i*n + j
						if b == nil {
							copy(y[at:at+4], acc[:4])
							copy(y[at+n:at+n+4], acc[4:8])
							copy(y[at+2*n:at+2*n+4], acc[8:12])
							copy(y[at+3*n:at+3*n+4], acc[12:])
						} else {
							bias := b[j : j+4]
							for r := range 4 {
								storeBias(y[at+r*n:], acc[r*4:], bias)
							}
						}
					}
				}
			}
		}
	}
	if full < m && from < end {
		gemvNT(acc, y[full*n:], x[full*k:], m-full, k, w, n, b, from, end)
	}
	for j := end; j < to; j++ {
		wj := w[j*k : (j+1)*k]
		for i := range m {
			v := dot(x[i*k:(i+1)*k], wj)
			if b != nil {
				v += b[j]
			}
			y[i*n+j] = v
		}
	}
}

// gemvNT uses the same vector reductions for one to three rows, including
// the tail of a larger product. Unused lanes read the first row again.
func gemvNT(acc *[16]float32, y, x []float32, m, k int, w []float32, n int, b []float32, from, to int) {
	x0 := x[:k]
	x1, x2 := x0, x0
	if m >= 2 {
		x1 = x[k : 2*k]
	}
	if m == 3 {
		x2 = x[2*k : 3*k]
	}
	for j := from; j < to; j += 4 {
		wp := w[j*k : (j+4)*k]
		dot4x4(acc, x0, x1, x2, x0, wp[:k], wp[k:2*k], wp[2*k:3*k], wp[3*k:])
		for r := range m {
			dst := y[r*n+j : r*n+j+4]
			if b == nil {
				copy(dst, acc[r*4:r*4+4])
			} else {
				storeBias(dst, acc[r*4:], b[j:j+4])
			}
		}
	}
}

func storeBias(dst, src, bias []float32) {
	_ = dst[3]
	_ = src[3]
	_ = bias[3]
	dst[0] = src[0] + bias[0]
	dst[1] = src[1] + bias[1]
	dst[2] = src[2] + bias[2]
	dst[3] = src[3] + bias[3]
}
