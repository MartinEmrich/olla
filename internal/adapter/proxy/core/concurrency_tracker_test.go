package core

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestConcurrencyTracker_AcquireAndRelease(t *testing.T) {
	tracker := &ConcurrencyTracker{}

	// Should acquire when limit is 3 (limit > 0 means up to N concurrent slots)
	assert.True(t, tracker.TryAcquire("http://endpoint1:8080", 3))
	assert.True(t, tracker.TryAcquire("http://endpoint1:8080", 3))  // slot 2 of 3
	assert.True(t, tracker.TryAcquire("http://endpoint1:8080", 3))  // slot 3 of 3
	assert.False(t, tracker.TryAcquire("http://endpoint1:8080", 3)) // 4th should fail

	// Release one slot
	tracker.Release("http://endpoint1:8080")
	assert.True(t, tracker.TryAcquire("http://endpoint1:8080", 3)) // Should succeed now (slot re-acquired)

	// Cleanup removes the counter
	tracker.Cleanup(nil)
	assert.True(t, tracker.TryAcquire("http://endpoint1:8080", 3)) // After cleanup, TryAcquire creates a fresh counter and succeeds
}

func TestConcurrencyTracker_IsAvailable(t *testing.T) {
	tracker := &ConcurrencyTracker{}

	// Initially not tracked -> available
	assert.True(t, tracker.IsAvailable("http://endpoint1:8080", 3))

	// Acquire all slots
	for i := 0; i < 3; i++ {
		assert.True(t, tracker.TryAcquire("http://endpoint1:8080", 3))
	}

	// Should be unavailable now
	assert.False(t, tracker.IsAvailable("http://endpoint1:8080", 3))

	// Release one slot
	tracker.Release("http://endpoint1:8080")
	assert.True(t, tracker.IsAvailable("http://endpoint1:8080", 3))

	// Release remaining slots
	tracker.Release("http://endpoint1:8080")
	tracker.Release("http://endpoint1:8080")
}

func TestConcurrencyTracker_MultipleEndpoints(t *testing.T) {
	tracker := &ConcurrencyTracker{}

	// Endpoint A acquires 2 of 3 slots (limit=3 means up to 3 concurrent)
	assert.True(t, tracker.TryAcquire("http://a:8080", 3))
	assert.True(t, tracker.TryAcquire("http://a:8080", 3))
	// Endpoint A still has 1 free slot (limit=3, only 2 acquired)

	// Endpoint B is independent - should acquire all 3 slots
	for i := 0; i < 3; i++ {
		assert.True(t, tracker.TryAcquire("http://b:8080", 3))
	}
	assert.False(t, tracker.TryAcquire("http://b:8080", 3)) // 4th slot fails

	// Release one slot from A and re-acquire it
	tracker.Release("http://a:8080")
	assert.True(t, tracker.TryAcquire("http://a:8080", 3))  // Re-acquire the released slot (now at 2/3)
	assert.True(t, tracker.TryAcquire("http://a:8080", 3))  // Fill to limit=3
	assert.False(t, tracker.TryAcquire("http://a:8080", 3)) // Now full again

	// Release all slots for cleanup
	for i := 0; i < 2; i++ {
		tracker.Release("http://a:8080")
	}
	for i := 0; i < 3; i++ {
		tracker.Release("http://b:8080")
	}
}

func TestConcurrencyTracker_ReleaseWithoutAcquire(t *testing.T) {
	tracker := &ConcurrencyTracker{}

	// Should not panic on release without acquire
	assert.NotPanics(t, func() {
		tracker.Release("http://endpoint1:8080")
	})
}

func TestConcurrencyTracker_Cleanup(t *testing.T) {
	tracker := &ConcurrencyTracker{}

	// Create some counters
	for i := 0; i < 5; i++ {
		endpointURL := "http://endpoint" + string(rune('A'+i)) + ":8080"
		assert.True(t, tracker.TryAcquire(endpointURL, 2))
	}

	// Cleanup should remove all counters
	tracker.Cleanup(nil)

	// All endpoints should be untracked now (available because no counter exists -> unlimited = available)
	for i := 0; i < 5; i++ {
		endpointURL := "http://endpoint" + string(rune('A'+i)) + ":8080"
		assert.True(t, tracker.IsAvailable(endpointURL, 2))
	}
}

func TestConcurrencyTracker_ConcurrentAccess(t *testing.T) {
	tracker := &ConcurrencyTracker{}

	var wg sync.WaitGroup
	numGoroutines := 100
	limit := 5

	// Multiple goroutines trying to acquire concurrently
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tracker.TryAcquire("http://concurrent:8080", limit)
		}()
	}

	wg.Wait()

	// Release all acquired slots - should not panic even if multiple goroutines release simultaneously
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tracker.Release("http://concurrent:8080")
		}()
	}

	wg.Wait()
}

func TestConcurrencyTracker_ZeroLimit(t *testing.T) {
	tracker := &ConcurrencyTracker{}

	// Zero limit means unlimited (no enforcement) -> always succeeds
	assert.True(t, tracker.TryAcquire("http://zero:8080", 0))
	assert.True(t, tracker.IsAvailable("http://zero:8080", 0))
}

func TestConcurrencyTracker_LargeLimit(t *testing.T) {
	tracker := &ConcurrencyTracker{}

	// Large limit should work fine
	limit := 10000
	for i := 0; i < 10000; i++ {
		assert.True(t, tracker.TryAcquire("http://large:8080", limit))
	}

	// Should be unavailable now
	assert.False(t, tracker.IsAvailable("http://large:8080", limit))

	// Release all slots
	for i := 0; i < 10000; i++ {
		tracker.Release("http://large:8080")
	}
}

func TestConcurrencyTracker_TryAcquireWithTimeout_Available(t *testing.T) {
	tracker := &ConcurrencyTracker{}

	// Should succeed immediately when slot available (fast path)
	assert.True(t, tracker.TryAcquireWithTimeout(context.Background(), "http://available:8080", 3, 1*time.Second))
}

func TestConcurrencyTracker_TryAcquireWithTimeout_Unlimited(t *testing.T) {
	tracker := &ConcurrencyTracker{}

	// Zero limit means unlimited — should always succeed immediately
	assert.True(t, tracker.TryAcquireWithTimeout(context.Background(), "http://unlimited:8080", 0, 1*time.Second))
}

func TestConcurrencyTracker_TryAcquireWithTimeout_TimeoutExpiry(t *testing.T) {
	tracker := &ConcurrencyTracker{}

	// Fill all slots
	for i := 0; i < 2; i++ {
		assert.True(t, tracker.TryAcquire("http://full:8080", 2))
	}

	start := time.Now()
	result := tracker.TryAcquireWithTimeout(context.Background(), "http://full:8080", 2, 100*time.Millisecond)
	elapsed := time.Since(start)

	assert.False(t, result) // should timeout and return false
	assert.True(t, elapsed >= 90*time.Millisecond && elapsed < 500*time.Millisecond)
}

func TestConcurrencyTracker_TryAcquireWithTimeout_ContextCancellation(t *testing.T) {
	tracker := &ConcurrencyTracker{}
	ctx, cancel := context.WithCancel(context.Background())

	// Fill all slots
	for i := 0; i < 2; i++ {
		assert.True(t, tracker.TryAcquire("http://full:8080", 2))
	}

	cancel() // cancel before waiting

	result := tracker.TryAcquireWithTimeout(ctx, "http://full:8080", 2, 5*time.Second)
	assert.False(t, result) // should return false due to context cancellation
}

func TestConcurrencyTracker_TryAcquireWithTimeout_ReleaseThenAcquire(t *testing.T) {
	tracker := &ConcurrencyTracker{}

	// Fill all slots (limit=1)
	assert.True(t, tracker.TryAcquire("http://single:8080", 1))

	// Start a goroutine that will wait and then release after a short delay
	done := make(chan bool, 1)
	go func() {
		// Give the waiter time to start blocking
		time.Sleep(50 * time.Millisecond)
		tracker.Release("http://single:8080")
		done <- true
	}()

	// This should block until Release is called, then succeed
	assert.True(t, tracker.TryAcquireWithTimeout(context.Background(), "http://single:8080", 1, 2*time.Second))
	<-done // wait for release goroutine
}

func TestConcurrencyTracker_TryAcquireWithTimeout_RetryAfterReleaseSignal(t *testing.T) {
	tracker := &ConcurrencyTracker{}

	// Fill all slots (limit=1)
	assert.True(t, tracker.TryAcquire("http://single:8080", 1))

	// Start a goroutine that will release after a delay
	released := make(chan struct{})
	go func() {
		time.Sleep(50 * time.Millisecond)
		tracker.Release("http://single:8080")
		close(released)
	}()

	// This should block until the release signal arrives, then succeed via CAS retry
	assert.True(t, tracker.TryAcquireWithTimeout(context.Background(), "http://single:8080", 1, 2*time.Second))
	<-released
}

func TestConcurrencyTracker_TryAcquireWithTimeout_ConcurrentWaiters(t *testing.T) {
	tracker := &ConcurrencyTracker{}
	limit := 3

	// Fill all slots
	for i := 0; i < limit; i++ {
		assert.True(t, tracker.TryAcquire("http://concurrent:8080", limit))
	}

	var wg sync.WaitGroup
	successCount := atomic.Int32{}
	numWaiters := 5

	// Start multiple concurrent waiters — only `limit` should succeed (after releases)
	for i := 0; i < numWaiters; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if tracker.TryAcquireWithTimeout(context.Background(), "http://concurrent:8080", limit, 2*time.Second) {
				successCount.Add(1)
			}
		}()
	}

	// Release all slots after a short delay to let waiters start blocking
	time.Sleep(50 * time.Millisecond)
	for i := 0; i < limit; i++ {
		tracker.Release("http://concurrent:8080")
	}

	wg.Wait()

	// Exactly `limit` waiters should have succeeded (the ones that acquired via CAS)
	assert.Equal(t, int32(limit), successCount.Load())
}
