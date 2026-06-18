package asset

import "sync/atomic"

// Handle is a lightweight reference to a loaded asset of type T. It is safe to
// copy. A copied Handle shares the same underlying entry and reference; calling
// Release on one copy decrements the reference count once, and double-releasing
// the same Handle value is a no-op.
type Handle[T any] struct {
	cache    *Cache
	ek       entryKey
	entry    *entry
	released *atomic.Bool // shared released flag; nil for the zero Handle
}

// Get returns the current asset value. After a hot reload it reflects the
// reloaded value.
func (h Handle[T]) Get() T {
	var zero T
	if h.entry == nil {
		return zero
	}
	h.cache.mu.RLock()
	v := h.entry.value
	h.cache.mu.RUnlock()
	if v == nil {
		return zero
	}
	return v.(T)
}

// Key returns the string key the asset was loaded with.
func (h Handle[T]) Key() string {
	return h.ek.key
}

// Valid reports whether the Handle refers to a loaded asset and has not been
// released.
func (h Handle[T]) Valid() bool {
	if h.entry == nil {
		return false
	}
	if h.released != nil && h.released.Load() {
		return false
	}
	return true
}

// Release decrements the asset's reference count. When the count reaches zero
// the dispose function runs and the entry is evicted. Release is safe to call
// multiple times on the same Handle value; only the first call has effect.
func (h Handle[T]) Release() {
	if h.entry == nil || h.released == nil {
		return
	}
	if !h.released.CompareAndSwap(false, true) {
		return
	}
	h.cache.release(h.ek, h.entry)
}
