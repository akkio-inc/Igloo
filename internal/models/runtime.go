package models

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// cacheModels is how many decoded models a process keeps.
const cacheModels = 16

// Runtime is what a process needs to score models and serve methods'
// results inside DuckDB: the blobs, a cache of decoded models, and the
// results statements read through igloo_ml_result. The server and every
// worker have one.
type Runtime struct {
	blobs atomic.Pointer[Blobs]

	mu    sync.Mutex
	cache map[string]*cached
	tick  uint64
	// loading holds the loads in flight, so that DuckDB's threads binding
	// the same model wait for one load.
	loading map[string]*load

	results sync.Map // token -> *keptResult
	// readerOf tells whose statement DuckDB is preparing or running in a
	// context (see SetReaderOf).
	readerOf atomic.Pointer[func(context.Context) any]
	// gen counts Purges: what was resolved before one may not be used
	// after it.
	gen atomic.Uint64
}

// keptResult is a method's result and its reader: the session whose
// statement computed it, which alone reads it.
type keptResult struct {
	res    *Result
	reader any
}

type cached struct {
	art  *Artifact
	used uint64
	// pins counts active pins for statements' ephemeral models that are
	// in no store; while pins > 0, the model stays until Unpin.
	pins int
}

type load struct {
	done chan struct{}
	art  *Artifact
	err  error
}

// NewRuntime returns a runtime with no blobs: SetBlobs gives it some.
func NewRuntime() *Runtime {
	return &Runtime{cache: map[string]*cached{}, loading: map[string]*load{}}
}

// SetBlobs sets where blobs are read from.
func (r *Runtime) SetBlobs(b Blobs) { r.blobs.Store(&b) }

// Blobs returns where blobs are, or nil.
func (r *Runtime) Blobs() Blobs {
	if b := r.blobs.Load(); b != nil {
		return *b
	}
	return nil
}

// Load returns the model whose blob has SHA-256 sha, from the cache or
// the blobs.
func (r *Runtime) Load(ctx context.Context, sha string) (*Artifact, error) {
	r.mu.Lock()
	if c, ok := r.cache[sha]; ok {
		r.tick++
		c.used = r.tick
		r.mu.Unlock()
		return c.art, nil
	}
	if l, ok := r.loading[sha]; ok {
		r.mu.Unlock()
		select {
		case <-l.done:
			return l.art, l.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	l := &load{done: make(chan struct{})}
	r.loading[sha] = l
	gen := r.gen.Load()
	r.mu.Unlock()

	l.art, l.err = r.fetch(ctx, sha)
	r.mu.Lock()
	delete(r.loading, sha)
	// A Purge meanwhile drops what was read before it: it is not kept.
	if l.err == nil && r.gen.Load() == gen {
		r.put(sha, l.art, false)
	}
	r.mu.Unlock()
	close(l.done)
	return l.art, l.err
}

func (r *Runtime) fetch(ctx context.Context, sha string) (*Artifact, error) {
	b := r.Blobs()
	if b == nil {
		return nil, ErrNoBlob
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	data, err := b.Get(ctx, sha)
	if err != nil {
		return nil, err
	}
	return DecodeArtifact(data, sha)
}

// put adds a model to the cache, evicting the least recently used
// unpinned one when full. r.mu is held.
func (r *Runtime) put(sha string, art *Artifact, pinned bool) {
	r.tick++
	if c, ok := r.cache[sha]; ok {
		c.used = r.tick
		if pinned {
			c.pins++
		}
		return
	}
	unpinned := 0
	oldest := ""
	for k, c := range r.cache {
		if c.pins == 0 {
			unpinned++
			if oldest == "" || c.used < r.cache[oldest].used {
				oldest = k
			}
		}
	}
	if !pinned && unpinned >= cacheModels && oldest != "" {
		delete(r.cache, oldest)
	}
	pins := 0
	if pinned {
		pins = 1
	}
	r.cache[sha] = &cached{art: art, used: r.tick, pins: pins}
}

// Remember caches a model just trained, so its first use need not read
// its blob back; pinned keeps it until a matching Unpin.
func (r *Runtime) Remember(sha string, art *Artifact, pinned bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.put(sha, art, pinned)
}

// Unpin releases one pin on a pinned model, dropping it once no pins remain.
func (r *Runtime) Unpin(sha string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.cache[sha]
	if !ok || c.pins <= 0 {
		return
	}
	c.pins--
	if c.pins == 0 {
		delete(r.cache, sha)
	}
}

// Forget drops a model from the cache: its blob was deleted.
func (r *Runtime) Forget(sha string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.cache[sha]; ok && c.pins == 0 {
		delete(r.cache, sha)
	}
}

// Purge drops every model the process holds in memory, pinned ones
// included, and every method's result, and moves the generation on: an
// erasure request has every replica do so (see engine.Engine.EmptyCache),
// since a model or a result can hold what it learned from rows the request
// erased. Statements prepared before name models or results of an older
// generation, which their sessions refuse to run (see package pgwire's
// checkModelCalls).
func (r *Runtime) Purge() {
	r.mu.Lock()
	r.cache = map[string]*cached{}
	r.gen.Add(1)
	r.mu.Unlock()
	r.results.Range(func(k, _ any) bool {
		r.results.Delete(k)
		return true
	})
}

// Gen is the generation: how many Purges there have been.
func (r *Runtime) Gen() uint64 { return r.gen.Load() }

// SetReaderOf sets how the runtime tells whose statement DuckDB is
// preparing or running in a context: of returns its reader, as AddResult
// was given it, or nil for none. Until it is set, and in a context with
// no reader, igloo_ml_result gives out no result.
func (r *Runtime) SetReaderOf(of func(context.Context) any) { r.readerOf.Store(&of) }

// AddResult keeps a method's result for igloo_ml_result to give to
// reader's statements, and returns its token. The token alone reads
// nothing: a statement of anyone else that names it, however it came by
// it, is told the result is gone.
func (r *Runtime) AddResult(reader any, res *Result) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	token := hex.EncodeToString(b[:])
	r.results.Store(token, &keptResult{res: res, reader: reader})
	return token
}

// DropResult forgets a result.
func (r *Runtime) DropResult(token string) { r.results.Delete(token) }

// result returns the result of token to the reader of the statement that
// runs in ctx, if it is that reader's.
func (r *Runtime) result(ctx context.Context, token string) (*Result, error) {
	if v, ok := r.results.Load(token); ok {
		k := v.(*keptResult)
		if of := r.readerOf.Load(); of != nil && k.reader != nil {
			if reader := (*of)(ctx); reader != nil && reader == k.reader {
				return k.res, nil
			}
		}
	}
	return nil, errors.New("this statement's model results are gone: prepare it again")
}
