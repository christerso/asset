package asset

import "sync/atomic"

// Future is the pending result of an asynchronous load started by LoadAsync.
type Future[T any] struct {
	done   chan struct{}
	ready  atomic.Bool
	handle Handle[T]
	err    error
}

// Done reports whether the load has finished without blocking.
func (f *Future[T]) Done() bool {
	return f.ready.Load()
}

// Wait blocks until the load finishes and returns the resulting Handle or the
// load error.
func (f *Future[T]) Wait() (Handle[T], error) {
	<-f.done
	return f.handle, f.err
}

// Poll returns the result if the load has finished. The final bool reports
// whether the load is done; when false the Handle and error are zero values.
func (f *Future[T]) Poll() (Handle[T], error, bool) {
	if !f.ready.Load() {
		var zero Handle[T]
		return zero, nil, false
	}
	return f.handle, f.err, true
}

// LoadAsync starts loading the asset at key on the Cache worker pool and
// returns a Future for the result. Multiple async loads of the same (type, key)
// coalesce through the same per-key load that synchronous Load uses.
func LoadAsync[T any](c *Cache, key string) *Future[T] {
	f := &Future[T]{done: make(chan struct{})}
	c.submit(func() {
		h, err := Load[T](c, key)
		f.handle = h
		f.err = err
		f.ready.Store(true)
		close(f.done)
	})
	return f
}
