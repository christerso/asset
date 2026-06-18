package asset

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// mesh is a stand-in asset value.
type mesh struct {
	id   string
	data int
}

func TestLoadCachesAndRefcounts(t *testing.T) {
	c := New()
	defer c.Close()

	var loads atomic.Int64
	Register(c, func(key string) (mesh, error) {
		loads.Add(1)
		return mesh{id: key}, nil
	})

	h1, err := Load[mesh](c, "a")
	if err != nil {
		t.Fatalf("first load: %v", err)
	}
	if h1.Get().id != "a" {
		t.Fatalf("got id %q", h1.Get().id)
	}

	h2, err := Load[mesh](c, "a")
	if err != nil {
		t.Fatalf("second load: %v", err)
	}
	if loads.Load() != 1 {
		t.Fatalf("expected 1 loader invocation, got %d", loads.Load())
	}
	if c.Len() != 1 {
		t.Fatalf("expected Len 1, got %d", c.Len())
	}

	st := c.Stats()
	if st.Hits != 1 || st.Misses != 1 || st.Loads != 1 {
		t.Fatalf("stats: %+v", st)
	}

	h1.Release()
	if c.Len() != 1 {
		t.Fatalf("entry evicted too early, Len %d", c.Len())
	}
	h2.Release()
	if c.Len() != 0 {
		t.Fatalf("entry not evicted, Len %d", c.Len())
	}
}

func TestReleaseDisposesAtZero(t *testing.T) {
	c := New()
	defer c.Close()

	var disposed atomic.Int64
	RegisterWithDispose(c,
		func(key string) (mesh, error) { return mesh{id: key}, nil },
		func(m mesh) { disposed.Add(1) },
	)

	h, _ := Load[mesh](c, "x")
	h2, _ := Load[mesh](c, "x")

	h.Release()
	if disposed.Load() != 0 {
		t.Fatalf("disposed before refcount zero")
	}
	h2.Release()
	if disposed.Load() != 1 {
		t.Fatalf("expected 1 dispose, got %d", disposed.Load())
	}

	st := c.Stats()
	if st.Evictions != 1 {
		t.Fatalf("expected 1 eviction, got %d", st.Evictions)
	}
}

func TestDoubleReleaseIsSafe(t *testing.T) {
	c := New()
	defer c.Close()

	var disposed atomic.Int64
	RegisterWithDispose(c,
		func(key string) (mesh, error) { return mesh{id: key}, nil },
		func(m mesh) { disposed.Add(1) },
	)

	h, _ := Load[mesh](c, "x")
	h.Release()
	h.Release() // idempotent
	h.Release()
	if disposed.Load() != 1 {
		t.Fatalf("expected exactly 1 dispose, got %d", disposed.Load())
	}
}

func TestConcurrentLoadLoadsOnce(t *testing.T) {
	c := New()
	defer c.Close()

	var loads atomic.Int64
	Register(c, func(key string) (mesh, error) {
		loads.Add(1)
		// Hold briefly so concurrent loaders overlap on the in-progress entry.
		time.Sleep(5 * time.Millisecond)
		return mesh{id: key}, nil
	})

	const n = 50
	var wg sync.WaitGroup
	handles := make([]Handle[mesh], n)
	wg.Add(n)
	for i := range n {
		go func(i int) {
			defer wg.Done()
			h, err := Load[mesh](c, "shared")
			if err != nil {
				t.Errorf("load %d: %v", i, err)
				return
			}
			handles[i] = h
		}(i)
	}
	wg.Wait()

	if loads.Load() != 1 {
		t.Fatalf("expected exactly 1 loader invocation, got %d", loads.Load())
	}
	if c.Len() != 1 {
		t.Fatalf("expected Len 1, got %d", c.Len())
	}
	for _, h := range handles {
		if h.Get().id != "shared" {
			t.Fatalf("bad value: %q", h.Get().id)
		}
		h.Release()
	}
	if c.Len() != 0 {
		t.Fatalf("expected eviction after releasing all, Len %d", c.Len())
	}
}

func TestAsyncWaitReturnsValue(t *testing.T) {
	c := New()
	defer c.Close()

	Register(c, func(key string) (mesh, error) {
		time.Sleep(2 * time.Millisecond)
		return mesh{id: key, data: 7}, nil
	})

	f := LoadAsync[mesh](c, "async")
	if h, err, done := f.Poll(); done {
		t.Fatalf("poll reported done too early: %v %v", h, err)
	}

	h, err := f.Wait()
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	if !f.Done() {
		t.Fatalf("Done should be true after Wait")
	}
	if h.Get().data != 7 {
		t.Fatalf("got data %d", h.Get().data)
	}
	if _, _, done := f.Poll(); !done {
		t.Fatalf("poll should report done after Wait")
	}
	h.Release()
}

func TestAsyncCoalescing(t *testing.T) {
	c := New()
	defer c.Close()

	var loads atomic.Int64
	Register(c, func(key string) (mesh, error) {
		loads.Add(1)
		time.Sleep(10 * time.Millisecond)
		return mesh{id: key}, nil
	})

	const n = 20
	futures := make([]*Future[mesh], n)
	for i := range n {
		futures[i] = LoadAsync[mesh](c, "coalesce")
	}
	handles := make([]Handle[mesh], n)
	for i, f := range futures {
		h, err := f.Wait()
		if err != nil {
			t.Fatalf("wait %d: %v", i, err)
		}
		handles[i] = h
	}
	if loads.Load() != 1 {
		t.Fatalf("expected 1 loader invocation, got %d", loads.Load())
	}
	for _, h := range handles {
		h.Release()
	}
}

func TestErrorPropagationNotCached(t *testing.T) {
	c := New()
	defer c.Close()

	wantErr := errors.New("boom")
	var attempts atomic.Int64
	Register(c, func(key string) (mesh, error) {
		n := attempts.Add(1)
		if n == 1 {
			return mesh{}, wantErr
		}
		return mesh{id: key}, nil
	})

	_, err := Load[mesh](c, "f")
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected wantErr, got %v", err)
	}
	if c.Len() != 0 {
		t.Fatalf("failed load was cached, Len %d", c.Len())
	}

	// Retry should re-invoke the loader and now succeed.
	h, err := Load[mesh](c, "f")
	if err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected 2 attempts, got %d", attempts.Load())
	}
	if h.Get().id != "f" {
		t.Fatalf("bad value: %q", h.Get().id)
	}
	h.Release()
}

func TestAsyncErrorPropagation(t *testing.T) {
	c := New()
	defer c.Close()

	wantErr := errors.New("nope")
	Register(c, func(key string) (mesh, error) {
		return mesh{}, wantErr
	})

	f := LoadAsync[mesh](c, "bad")
	_, err := f.Wait()
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected wantErr, got %v", err)
	}
}

func TestNoLoader(t *testing.T) {
	c := New()
	defer c.Close()

	_, err := Load[mesh](c, "x")
	if !errors.Is(err, ErrNoLoader) {
		t.Fatalf("expected ErrNoLoader, got %v", err)
	}
}

func TestMultipleTypesShareKey(t *testing.T) {
	c := New()
	defer c.Close()

	Register(c, func(key string) (mesh, error) { return mesh{id: key}, nil })
	Register(c, func(key string) (string, error) { return "str:" + key, nil })

	hm, _ := Load[mesh](c, "same")
	hs, _ := Load[string](c, "same")

	if hm.Get().id != "same" {
		t.Fatalf("mesh value: %q", hm.Get().id)
	}
	if hs.Get() != "str:same" {
		t.Fatalf("string value: %q", hs.Get())
	}
	if c.Len() != 2 {
		t.Fatalf("expected 2 entries, got %d", c.Len())
	}
	hm.Release()
	hs.Release()
}

func TestReplaceLoader(t *testing.T) {
	c := New()
	defer c.Close()

	Register(c, func(key string) (mesh, error) { return mesh{data: 1}, nil })
	Register(c, func(key string) (mesh, error) { return mesh{data: 2}, nil })

	h, _ := Load[mesh](c, "k")
	if h.Get().data != 2 {
		t.Fatalf("expected replaced loader value 2, got %d", h.Get().data)
	}
	h.Release()
}

func TestHotReloadSwapsValue(t *testing.T) {
	c := New()
	defer c.Close()

	dir := t.TempDir()
	path := filepath.Join(dir, "asset.dat")
	if err := os.WriteFile(path, []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}

	var disposed atomic.Int64
	RegisterWithDispose(c,
		func(key string) (mesh, error) {
			b, err := os.ReadFile(key)
			if err != nil {
				return mesh{}, err
			}
			return mesh{id: string(b)}, nil
		},
		func(m mesh) { disposed.Add(1) },
	)

	h, err := Load[mesh](c, path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if h.Get().id != "v1" {
		t.Fatalf("initial value %q", h.Get().id)
	}

	// Rewrite the file and advance its modtime so the watcher detects a change.
	if err := os.WriteFile(path, []byte("v2"), 0o644); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(path, future, future); err != nil {
		t.Fatal(err)
	}

	// Trigger reload deterministically without waiting for a poll interval.
	c.reloadNow()

	if got := h.Get().id; got != "v2" {
		t.Fatalf("expected reloaded value v2, got %q", got)
	}
	if disposed.Load() != 1 {
		t.Fatalf("expected old value disposed once, got %d", disposed.Load())
	}

	// A second reload with no modtime change does nothing.
	c.reloadNow()
	if disposed.Load() != 1 {
		t.Fatalf("reload without change disposed again: %d", disposed.Load())
	}

	h.Release()
	if disposed.Load() != 2 {
		t.Fatalf("expected dispose on release, got %d", disposed.Load())
	}
}

func TestHotReloadSkipsNonFiles(t *testing.T) {
	c := New()
	defer c.Close()

	Register(c, func(key string) (mesh, error) { return mesh{id: key}, nil })

	h, _ := Load[mesh](c, "not-a-real-file-key")
	// Should not panic or change anything.
	c.reloadNow()
	if h.Get().id != "not-a-real-file-key" {
		t.Fatalf("value changed unexpectedly: %q", h.Get().id)
	}
	h.Release()
}

func TestWatchFilesStartStop(t *testing.T) {
	c := New()
	defer c.Close()

	dir := t.TempDir()
	path := filepath.Join(dir, "w.dat")
	if err := os.WriteFile(path, []byte("a"), 0o644); err != nil {
		t.Fatal(err)
	}
	Register(c, func(key string) (mesh, error) {
		b, _ := os.ReadFile(key)
		return mesh{id: string(b)}, nil
	})
	h, _ := Load[mesh](c, path)

	c.WatchFiles(5 * time.Millisecond)

	if err := os.WriteFile(path, []byte("b"), 0o644); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(2 * time.Second)
	os.Chtimes(path, future, future)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if h.Get().id == "b" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if h.Get().id != "b" {
		t.Fatalf("watcher did not reload, value %q", h.Get().id)
	}
	c.StopWatch()
	c.StopWatch() // safe to call twice
	h.Release()
}

func TestCloseDisposesRemaining(t *testing.T) {
	c := New()

	var disposed atomic.Int64
	RegisterWithDispose(c,
		func(key string) (mesh, error) { return mesh{id: key}, nil },
		func(m mesh) { disposed.Add(1) },
	)

	h1, _ := Load[mesh](c, "a")
	h2, _ := Load[mesh](c, "b")
	_ = h1
	_ = h2

	c.Close()
	if disposed.Load() != 2 {
		t.Fatalf("expected 2 disposes on Close, got %d", disposed.Load())
	}
}

func TestValidAndKey(t *testing.T) {
	c := New()
	defer c.Close()

	Register(c, func(key string) (mesh, error) { return mesh{id: key}, nil })

	var zero Handle[mesh]
	if zero.Valid() {
		t.Fatal("zero handle should be invalid")
	}

	h, _ := Load[mesh](c, "k")
	if !h.Valid() {
		t.Fatal("loaded handle should be valid")
	}
	if h.Key() != "k" {
		t.Fatalf("key %q", h.Key())
	}
	h.Release()
	if h.Valid() {
		t.Fatal("released handle should be invalid")
	}
}

func TestHandleCopyShareRelease(t *testing.T) {
	c := New()
	defer c.Close()

	var disposed atomic.Int64
	RegisterWithDispose(c,
		func(key string) (mesh, error) { return mesh{id: key}, nil },
		func(m mesh) { disposed.Add(1) },
	)

	h, _ := Load[mesh](c, "k")
	cp := h // copy
	h.Release()
	cp.Release() // same logical reference; must not double-decrement
	if disposed.Load() != 1 {
		t.Fatalf("expected 1 dispose, got %d", disposed.Load())
	}
}
