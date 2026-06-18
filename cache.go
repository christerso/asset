// Package asset provides a type-safe, reference-counted asset manager for a
// game engine. It does not know about any specific asset format. Callers
// register loader functions per type, and the Cache manages caching, reference
// counting, async loading on a worker pool, and optional polling-based hot
// reload.
package asset

import (
	"errors"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// entryKey identifies a cached entry by the concrete asset type and string key.
type entryKey struct {
	typ reflect.Type
	key string
}

// loadState describes the lifecycle of an entry while it is being loaded.
type loadState int

const (
	stateLoading loadState = iota // a loader is currently running for this entry
	stateReady                    // the value is loaded and usable
)

// entry holds a single cached asset value plus its bookkeeping.
type entry struct {
	value    any           // the loaded asset value (valid once state == stateReady)
	refs     int64         // reference count; entry is evicted when this hits zero
	state    loadState     // current load state
	err      error         // load error, if the in-progress load failed
	done     chan struct{} // closed when a load transitions out of stateLoading
	modTime  time.Time     // file modtime captured at load, used by the watcher
	disposed bool          // true once dispose has run, guards against double dispose
}

// loaderEntry holds the registered loader and dispose functions for one type,
// wrapped to operate on any values.
type loaderEntry struct {
	load    func(key string) (any, error)
	dispose func(any)
}

// Stats holds counters describing Cache activity.
type Stats struct {
	Loads     uint64 // number of loader invocations that completed (success or failure)
	Hits      uint64 // number of Load calls served from cache without a loader invocation
	Misses    uint64 // number of Load calls that triggered a loader invocation
	Evictions uint64 // number of entries disposed and removed
}

// Cache is the central asset registry. It holds assets of many types keyed by
// string, and is safe for concurrent use by multiple goroutines.
type Cache struct {
	mu      sync.RWMutex
	loaders map[reflect.Type]loaderEntry
	entries map[entryKey]*entry

	stats Stats

	// worker pool for async loads
	jobs      chan func()
	workersWG sync.WaitGroup
	closeOnce sync.Once
	closed    chan struct{}

	// watcher
	watchMu       sync.Mutex
	watchStop     chan struct{}
	watchStopped  chan struct{}
	watchInterval time.Duration
	statFile      func(path string) (time.Time, error) // overridable for tests
}

// ErrNoLoader is returned when no loader has been registered for a type.
var ErrNoLoader = errors.New("asset: no loader registered for type")

// New creates a Cache with a worker pool sized to runtime.NumCPU().
func New() *Cache {
	return NewWithWorkers(runtime.NumCPU())
}

// NewWithWorkers creates a Cache with a worker pool of the given size. A size
// below one is treated as one.
func NewWithWorkers(workers int) *Cache {
	if workers < 1 {
		workers = 1
	}
	c := &Cache{
		loaders:  make(map[reflect.Type]loaderEntry),
		entries:  make(map[entryKey]*entry),
		jobs:     make(chan func()),
		closed:   make(chan struct{}),
		statFile: statModTime,
	}
	c.workersWG.Add(workers)
	for range workers {
		go c.worker()
	}
	return c
}

// worker runs queued jobs until the Cache is closed.
func (c *Cache) worker() {
	defer c.workersWG.Done()
	for {
		select {
		case job := <-c.jobs:
			job()
		case <-c.closed:
			return
		}
	}
}

// submit queues a job on the worker pool. If the Cache is closed the job runs
// inline so callers waiting on a Future never block forever.
func (c *Cache) submit(job func()) {
	select {
	case c.jobs <- job:
	case <-c.closed:
		job()
	}
}

// typeOf returns the reflect.Type used to key loaders and entries for T.
func typeOf[T any]() reflect.Type {
	return reflect.TypeOf((*T)(nil)).Elem()
}

// newHandle builds a Handle for an entry whose reference count has already been
// incremented for this Handle.
func newHandle[T any](c *Cache, ek entryKey, e *entry) Handle[T] {
	return Handle[T]{cache: c, ek: ek, entry: e, released: &atomic.Bool{}}
}

// Register registers a loader for type T. Registering twice for the same T
// replaces the loader. No dispose function is used.
func Register[T any](c *Cache, load func(key string) (T, error)) {
	RegisterWithDispose(c, load, nil)
}

// RegisterWithDispose registers a loader and dispose function for type T.
// dispose is called when an asset's reference count reaches zero or when the
// Cache is closed. Registering twice for the same T replaces both functions.
func RegisterWithDispose[T any](c *Cache, load func(key string) (T, error), dispose func(T)) {
	t := typeOf[T]()
	le := loaderEntry{
		load: func(key string) (any, error) {
			v, err := load(key)
			if err != nil {
				return nil, err
			}
			return v, nil
		},
	}
	if dispose != nil {
		le.dispose = func(v any) {
			dispose(v.(T))
		}
	}
	c.mu.Lock()
	c.loaders[t] = le
	c.mu.Unlock()
}

// Load loads the asset at key, caching the result and incrementing its
// reference count. The first call for a (type, key) invokes the loader;
// concurrent and subsequent calls for the same (type, key) share one load and
// return the cached value. A failed load is not cached, so the next call
// retries. The returned Handle must be released with Release when no longer
// needed.
func Load[T any](c *Cache, key string) (Handle[T], error) {
	t := typeOf[T]()
	ek := entryKey{typ: t, key: key}

	for {
		c.mu.Lock()
		loader, ok := c.loaders[t]
		if !ok {
			c.mu.Unlock()
			return Handle[T]{}, ErrNoLoader
		}

		e, exists := c.entries[ek]
		if exists {
			switch e.state {
			case stateReady:
				e.refs++
				c.stats.Hits++
				c.mu.Unlock()
				return newHandle[T](c, ek, e), nil
			case stateLoading:
				// Another goroutine is loading. Wait for it, then retry.
				done := e.done
				c.mu.Unlock()
				<-done
				continue
			}
		}

		// We are the loader for this entry.
		e = &entry{state: stateLoading, done: make(chan struct{})}
		c.entries[ek] = e
		c.stats.Misses++
		c.mu.Unlock()

		v, err := loader.load(key)

		c.mu.Lock()
		c.stats.Loads++
		if err != nil {
			// Failed load: remove the placeholder so future calls retry.
			delete(c.entries, ek)
			e.err = err
			e.state = stateReady
			close(e.done)
			c.mu.Unlock()
			return Handle[T]{}, err
		}
		e.value = v
		e.refs = 1
		e.state = stateReady
		e.modTime, _ = c.statFile(key)
		close(e.done)
		c.mu.Unlock()
		return newHandle[T](c, ek, e), nil
	}
}

// release decrements the reference count for an entry, disposing and evicting
// it when the count reaches zero.
func (c *Cache) release(ek entryKey, e *entry) {
	c.mu.Lock()
	if e.refs <= 0 {
		c.mu.Unlock()
		return
	}
	e.refs--
	if e.refs > 0 {
		c.mu.Unlock()
		return
	}
	// Reached zero: evict.
	if cur, ok := c.entries[ek]; ok && cur == e {
		delete(c.entries, ek)
	}
	c.stats.Evictions++
	value := e.value
	disposed := e.disposed
	e.disposed = true
	loader, hasLoader := c.loaders[ek.typ]
	c.mu.Unlock()

	if !disposed && hasLoader && loader.dispose != nil {
		loader.dispose(value)
	}
}

// Len returns the number of distinct cached entries across all types.
func (c *Cache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	n := 0
	for _, e := range c.entries {
		if e.state == stateReady && e.err == nil {
			n++
		}
	}
	return n
}

// Stats returns a snapshot of the Cache activity counters.
func (c *Cache) Stats() Stats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.stats
}

// Close stops the worker pool and the watcher, then disposes all remaining
// cached assets. After Close the Cache must not be used.
func (c *Cache) Close() {
	c.StopWatch()
	c.closeOnce.Do(func() {
		close(c.closed)
	})
	c.workersWG.Wait()

	c.mu.Lock()
	remaining := make([]struct {
		value   any
		dispose func(any)
	}, 0, len(c.entries))
	for ek, e := range c.entries {
		if e.disposed {
			continue
		}
		e.disposed = true
		loader, ok := c.loaders[ek.typ]
		if ok && loader.dispose != nil && e.state == stateReady && e.err == nil {
			remaining = append(remaining, struct {
				value   any
				dispose func(any)
			}{e.value, loader.dispose})
		}
		c.stats.Evictions++
	}
	c.entries = make(map[entryKey]*entry)
	c.mu.Unlock()

	for _, r := range remaining {
		r.dispose(r.value)
	}
}
