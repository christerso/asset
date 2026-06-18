package asset

import (
	"os"
	"time"
)

// statModTime returns the modification time of the file at path.
func statModTime(path string) (time.Time, error) {
	info, err := os.Stat(path)
	if err != nil {
		return time.Time{}, err
	}
	return info.ModTime(), nil
}

// WatchFiles starts a goroutine that periodically stats the file at each cached
// asset's key. When a file's modtime changes the loader is re-invoked and the
// cached value is atomically swapped, with the old value disposed, so existing
// Handles observe the new value through Get. Keys that are not existing files
// are skipped. Calling WatchFiles while a watcher is already running replaces
// it with the new interval.
func (c *Cache) WatchFiles(interval time.Duration) {
	c.StopWatch()
	if interval <= 0 {
		interval = time.Second
	}

	c.watchMu.Lock()
	stop := make(chan struct{})
	stopped := make(chan struct{})
	c.watchStop = stop
	c.watchStopped = stopped
	c.watchInterval = interval
	c.watchMu.Unlock()

	go func() {
		defer close(stopped)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-c.closed:
				return
			case <-ticker.C:
				c.reloadNow()
			}
		}
	}()
}

// StopWatch stops the file watcher if one is running. It is safe to call when
// no watcher is active.
func (c *Cache) StopWatch() {
	c.watchMu.Lock()
	stop := c.watchStop
	stopped := c.watchStopped
	c.watchStop = nil
	c.watchStopped = nil
	c.watchMu.Unlock()

	if stop != nil {
		close(stop)
		<-stopped
	}
}

// reloadNow performs one hot-reload pass over all cached entries. It is called
// by the watcher on each tick and is exported to tests for deterministic
// reload without waiting for the poll interval.
func (c *Cache) reloadNow() {
	// Snapshot the entries to check, releasing the lock during loader calls.
	type candidate struct {
		ek      entryKey
		e       *entry
		loader  loaderEntry
		modTime time.Time
	}
	c.mu.RLock()
	candidates := make([]candidate, 0, len(c.entries))
	for ek, e := range c.entries {
		if e.state != stateReady || e.err != nil {
			continue
		}
		loader, ok := c.loaders[ek.typ]
		if !ok {
			continue
		}
		candidates = append(candidates, candidate{ek: ek, e: e, loader: loader, modTime: e.modTime})
	}
	c.mu.RUnlock()

	for _, cand := range candidates {
		mod, err := c.statFile(cand.ek.key)
		if err != nil {
			// Not an existing file (or unreadable): skip silently.
			continue
		}
		if !mod.After(cand.modTime) {
			continue
		}

		v, err := cand.loader.load(cand.ek.key)
		if err != nil {
			// Keep the old value on a failed reload.
			c.mu.Lock()
			c.stats.Loads++
			c.mu.Unlock()
			continue
		}

		c.mu.Lock()
		c.stats.Loads++
		cur, ok := c.entries[cand.ek]
		if !ok || cur != cand.e || cur.state != stateReady {
			// Entry was evicted or replaced meanwhile; dispose the new value.
			c.mu.Unlock()
			if cand.loader.dispose != nil {
				cand.loader.dispose(v)
			}
			continue
		}
		old := cur.value
		cur.value = v
		cur.modTime = mod
		c.mu.Unlock()

		if cand.loader.dispose != nil {
			cand.loader.dispose(old)
		}
	}
}
