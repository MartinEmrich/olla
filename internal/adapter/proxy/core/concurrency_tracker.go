package core

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// slotSemaphore is a per-endpoint semaphore for blocking acquire with timeout.
type slotSemaphore struct {
	cond *sync.Cond // used to signal when a slot becomes available
}

// ConcurrencyTracker manages per-endpoint inflight request counts using a
// CAS-based counter (for filtering/display) and optional condvar-based semaphores
// for blocking slot acquisition with timeout support.
type ConcurrencyTracker struct {
	counters   sync.Map // map[string]*atomic.Int32 — current inflight count per endpoint
	semaphores sync.Map // map[string]*slotSemaphore — lazy-created per endpoint
}

// TryAcquire attempts to claim one slot for endpointURL up to limit. Returns true on success, false if the limit is reached.
func (t *ConcurrencyTracker) TryAcquire(endpointURL string, limit int) bool {
	if limit <= 0 {
		return true // unlimited
	}

	counter, _ := t.counters.LoadOrStore(endpointURL, &atomic.Int32{})
	c := counter.(*atomic.Int32)

	for {
		current := c.Load()
		if current >= int32(limit) {
			return false
		}
		if c.CompareAndSwap(current, current+1) {
			return true
		}
	}
}

// TryAcquireWithTimeout blocks until a slot becomes available, ctx is done, or timeout expires.
// Returns true if a slot was acquired (and counter incremented), false otherwise.
func (t *ConcurrencyTracker) TryAcquireWithTimeout(ctx context.Context, endpointURL string, limit int, timeout time.Duration) bool {
	if limit <= 0 {
		return true // unlimited — always succeeds immediately
	}

	counter, _ := t.counters.LoadOrStore(endpointURL, &atomic.Int32{})
	c := counter.(*atomic.Int32)

	for {
		current := c.Load()
		if current < int32(limit) {
			// Slot available — try CAS directly (fast path).
			if c.CompareAndSwap(current, current+1) {
				return true
			}
			// CAS failed — another goroutine took it; retry the loop.
			continue
		}

		// Slot full — wait for a release signal with timeout.
		sem, _ := t.semaphores.LoadOrStore(endpointURL, &slotSemaphore{cond: sync.NewCond(&sync.Mutex{})})
		s := sem.(*slotSemaphore)

		done := make(chan struct{}, 1)
		go func() {
			s.cond.L.Lock()
			defer s.cond.L.Unlock()
			for c.Load() >= int32(limit) {
				s.cond.Wait() // wait until signaled by Release
			}
			close(done)
		}()

		success := false
		select {
		case <-ctx.Done():
			return false // context cancelled before slot freed
		case <-time.After(timeout):
			// Timeout expired — try CAS one more time (another goroutine may have released).
			current = c.Load()
			if current >= int32(limit) {
				return false // still full after timeout
			}
			if c.CompareAndSwap(current, current+1) {
				success = true
			}
		case <-done:
			// Release signaled that a slot is available — acquire via CAS.
			current = c.Load()
			if current >= int32(limit) {
				// Limit changed or another waiter took it; re-wait instead of racing.
				continue
			}
			if c.CompareAndSwap(current, current+1) {
				success = true
			}
		}

		if success {
			return true
		}
		// CAS failed — retry the loop (another goroutine may have taken it).
		continue
	}
}

// Release decrements the inflight count for endpointURL and signals a waiting semaphore slot.
// Safe to call even if no slot was acquired (e.g. CAS failed before proxy).
func (t *ConcurrencyTracker) Release(endpointURL string) {
	counter, ok := t.counters.Load(endpointURL)
	if !ok {
		return
	}
	counter.(*atomic.Int32).Add(-1)

	// Signal any waiting goroutine that a slot is available.
	sem, loaded := t.semaphores.Load(endpointURL)
	if loaded {
		s := sem.(*slotSemaphore)
		s.cond.L.Lock()
		defer s.cond.L.Unlock()
		s.cond.Broadcast() // wake all waiters so they can race to acquire the released slot
	}
}

// Cleanup removes counters for endpoints no longer in the active set, preventing unbounded map growth across endpoint lifecycles.
func (t *ConcurrencyTracker) Cleanup(activeURLs map[string]bool) {
	t.counters.Range(func(key, _ any) bool {
		url := key.(string)
		if !activeURLs[url] {
			t.counters.Delete(url)
			t.semaphores.Delete(url)
		}
		return true
	})
}

// IsAvailable reports whether endpointURL has at least one free slot up to limit. Does not modify counters.
func (t *ConcurrencyTracker) IsAvailable(endpointURL string, limit int) bool {
	if limit <= 0 {
		return true // unlimited
	}

	counter, ok := t.counters.Load(endpointURL)
	if !ok {
		return true // no counter yet — definitely available
	}

	current := counter.(*atomic.Int32).Load()
	return current < int32(limit)
}
