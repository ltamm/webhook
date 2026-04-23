package execlimit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// drain releases n slots from a filled Limiter so other goroutines can proceed.
func drain(l *Limiter, n int) {
	for i := 0; i < n; i++ {
		l.Release()
	}
}

func fillLimiter(l *Limiter, n int) {
	for i := 0; i < n; i++ {
		if err := l.Acquire(context.Background()); err != nil {
			panic(err)
		}
	}
}

// --- New ---

func TestNew_zeroIsNil(t *testing.T) {
	if New(0, 0) != nil {
		t.Fatal("New(0,0) should return nil")
	}
	if New(-1, 5) != nil {
		t.Fatal("New(-1,5) should return nil")
	}
}

func TestNew_positive(t *testing.T) {
	l := New(3, 10)
	if l == nil {
		t.Fatal("New(3,10) returned nil")
	}
}

// --- Nil receiver safety ---

func TestNilLimiter_Acquire(t *testing.T) {
	var l *Limiter
	if err := l.Acquire(context.Background()); err != nil {
		t.Fatalf("nil Acquire: %v", err)
	}
}

func TestNilLimiter_AcquireAsync(t *testing.T) {
	var l *Limiter
	held, waitFn, err := l.AcquireAsync()
	if !held || waitFn != nil || err != nil {
		t.Fatalf("nil AcquireAsync: held=%v waitFnNil=%v err=%v", held, waitFn == nil, err)
	}
}

func TestNilLimiter_Release(t *testing.T) {
	var l *Limiter
	l.Release() // must not panic
}

func TestNilLimiter_Stats(t *testing.T) {
	var l *Limiter
	r, w := l.Stats()
	if r != 0 || w != 0 {
		t.Fatalf("nil Stats: %d/%d", r, w)
	}
}

// --- Acquire ---

func TestAcquire_fastPath(t *testing.T) {
	l := New(2, 0)
	if err := l.Acquire(context.Background()); err != nil {
		t.Fatalf("first Acquire: %v", err)
	}
	running, waiting := l.Stats()
	if running != 1 || waiting != 0 {
		t.Fatalf("stats after first Acquire: running=%d waiting=%d", running, waiting)
	}
}

func TestAcquire_blocksThenSucceeds(t *testing.T) {
	l := New(1, 5)
	fillLimiter(l, 1) // fill the one slot

	done := make(chan error, 1)
	go func() {
		done <- l.Acquire(context.Background())
	}()

	// Give the goroutine time to block.
	time.Sleep(20 * time.Millisecond)
	running, waiting := l.Stats()
	if waiting != 1 {
		t.Fatalf("expected 1 waiting, got %d (running=%d)", waiting, running)
	}

	l.Release() // free the slot

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("blocked Acquire: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked Acquire did not complete after Release")
	}

	l.Release()
}

func TestAcquire_ctxCancellation(t *testing.T) {
	l := New(1, 5)
	fillLimiter(l, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := l.Acquire(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}

	_, waiting := l.Stats()
	if waiting != 0 {
		t.Fatalf("waiting should be 0 after ctx cancel, got %d", waiting)
	}

	l.Release()
}

func TestAcquire_queueFull(t *testing.T) {
	l := New(1, 2)
	fillLimiter(l, 1) // fill execution slot

	// fill the queue with 2 waiting goroutines
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = l.Acquire(context.Background()) // blocks; cleaned up later
		}()
	}
	// wait until both goroutines are in the queue
	for {
		_, w := l.Stats()
		if w == 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Third Acquire should be rejected immediately.
	err := l.Acquire(context.Background())
	if !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}

	// Clean up: free all slots.
	drain(l, 3) // 1 running + 2 waiting → 3 Releases needed
	wg.Wait()
}

func TestAcquire_unlimitedQueue(t *testing.T) {
	l := New(1, 0) // unlimited queue
	fillLimiter(l, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	// Should not get ErrQueueFull; should time out instead.
	err := l.Acquire(ctx)
	if errors.Is(err, ErrQueueFull) {
		t.Fatal("unlimited queue should not return ErrQueueFull")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}

	l.Release()
}

// --- AcquireAsync ---

func TestAcquireAsync_fastPath(t *testing.T) {
	l := New(2, 0)
	held, waitFn, err := l.AcquireAsync()
	if err != nil || !held || waitFn != nil {
		t.Fatalf("fast path: held=%v waitFnNil=%v err=%v", held, waitFn == nil, err)
	}
	running, _ := l.Stats()
	if running != 1 {
		t.Fatalf("expected running=1, got %d", running)
	}
	l.Release()
}

func TestAcquireAsync_queued(t *testing.T) {
	l := New(1, 5)
	fillLimiter(l, 1) // fill execution slot

	held, waitFn, err := l.AcquireAsync()
	if err != nil {
		t.Fatalf("queue available: unexpected error %v", err)
	}
	if held {
		t.Fatal("no free slot, should not be held")
	}
	if waitFn == nil {
		t.Fatal("waitFn should not be nil when queued")
	}

	_, waiting := l.Stats()
	if waiting != 1 {
		t.Fatalf("expected waiting=1, got %d", waiting)
	}

	// Spawn goroutine that calls waitFn + Release.
	done := make(chan struct{})
	go func() {
		waitFn()
		defer l.Release()
		close(done)
	}()

	l.Release() // free the execution slot

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("waitFn goroutine did not complete")
	}
}

func TestAcquireAsync_queueFull(t *testing.T) {
	l := New(1, 1)
	fillLimiter(l, 1) // fill execution slot

	// Fill the queue.
	held, waitFn, err := l.AcquireAsync()
	if err != nil || held || waitFn == nil {
		t.Fatalf("first queue: held=%v waitFnNil=%v err=%v", held, waitFn == nil, err)
	}

	// Queue is now full (maxQueue=1, waiting=1).
	held2, waitFn2, err2 := l.AcquireAsync()
	if !errors.Is(err2, ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull, got held=%v waitFnNil=%v err=%v", held2, waitFn2 == nil, err2)
	}

	// Clean up.
	go waitFn()
	drain(l, 2)
}

// --- Release counting ---

func TestRelease_decrements(t *testing.T) {
	l := New(3, 0)
	fillLimiter(l, 3)
	running, _ := l.Stats()
	if running != 3 {
		t.Fatalf("expected running=3, got %d", running)
	}
	l.Release()
	running, _ = l.Stats()
	if running != 2 {
		t.Fatalf("expected running=2 after Release, got %d", running)
	}
	drain(l, 2)
}

// --- Concurrency correctness ---

func TestConcurrentAcquireRelease(t *testing.T) {
	const maxConcurrent = 4
	const goroutines = 100

	l := New(maxConcurrent, 0)
	var (
		mu      sync.Mutex
		peak    int
		current int
	)

	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := l.Acquire(context.Background()); err != nil {
				return
			}
			defer l.Release()

			mu.Lock()
			current++
			if current > peak {
				peak = current
			}
			mu.Unlock()

			time.Sleep(time.Millisecond) // simulate work

			mu.Lock()
			current--
			mu.Unlock()
		}()
	}

	wg.Wait()

	if peak > maxConcurrent {
		t.Fatalf("peak concurrent=%d exceeded maxConcurrent=%d", peak, maxConcurrent)
	}
	if peak == 0 {
		t.Fatal("no goroutine ran")
	}
}
