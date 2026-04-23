// Package execlimit provides a global concurrency cap and queue for hook executions.
package execlimit

import (
	"context"
	"errors"
	"sync/atomic"
)

// ErrQueueFull is returned when all concurrent slots are busy and the waiting
// queue is at capacity.
var ErrQueueFull = errors.New("hook queue is full")

// Limiter bounds the number of hook commands running concurrently and the
// number allowed to wait for a free slot. A nil *Limiter is a pass-through
// (unlimited concurrency, no queuing); all methods on a nil Limiter are safe
// to call and behave as no-ops or success returns.
type Limiter struct {
	sem      chan struct{} // len(sem) == maxConcurrent; sending claims a slot
	maxQueue int          // 0 == unlimited
	running  atomic.Int32
	waiting  atomic.Int32
}

// New creates a Limiter. maxConcurrent ≤ 0 returns nil (unlimited).
// maxQueue = 0 means unlimited queue depth.
func New(maxConcurrent, maxQueue int) *Limiter {
	if maxConcurrent <= 0 {
		return nil
	}
	return &Limiter{
		sem:      make(chan struct{}, maxConcurrent),
		maxQueue: maxQueue,
	}
}

// Acquire blocks until an execution slot is available or ctx is cancelled.
// Returns ErrQueueFull immediately if maxQueue > 0 and the queue is at
// capacity. Returns ctx.Err() if the context fires before a slot is obtained.
//
// Callers must call Release exactly once after the guarded work completes.
func (l *Limiter) Acquire(ctx context.Context) error {
	if l == nil {
		return nil
	}

	// Fast path: non-blocking try.
	select {
	case l.sem <- struct{}{}:
		l.running.Add(1)
		return nil
	default:
	}

	// Claim a queue spot before blocking.
	if l.maxQueue > 0 {
		if w := l.waiting.Add(1); int(w) > l.maxQueue {
			l.waiting.Add(-1)
			return ErrQueueFull
		}
	} else {
		l.waiting.Add(1)
	}

	select {
	case l.sem <- struct{}{}:
		l.waiting.Add(-1)
		l.running.Add(1)
		return nil
	case <-ctx.Done():
		l.waiting.Add(-1)
		return ctx.Err()
	}
}

// AcquireAsync is the admission check for fire-and-forget hooks. It must be
// called from the HTTP handler (before the response is sent) so that 503 can
// be returned if the queue is full.
//
// Three outcomes:
//
//   - alreadyHeld=true, waitFn=nil, err=nil — a slot was taken immediately;
//     the caller should spawn a goroutine that calls Release when done.
//   - alreadyHeld=false, waitFn≠nil, err=nil — the queue has room; the caller
//     should spawn a goroutine that calls waitFn() (which blocks until a slot
//     is free) and then calls Release when done.
//   - alreadyHeld=false, waitFn=nil, err=ErrQueueFull — the queue is full;
//     the caller should reject the request with 503.
func (l *Limiter) AcquireAsync() (alreadyHeld bool, waitFn func(), err error) {
	if l == nil {
		return true, nil, nil
	}

	// Fast path: take a slot without blocking.
	select {
	case l.sem <- struct{}{}:
		l.running.Add(1)
		return true, nil, nil
	default:
	}

	// No free slot. Claim a queue spot.
	if l.maxQueue > 0 {
		if w := l.waiting.Add(1); int(w) > l.maxQueue {
			l.waiting.Add(-1)
			return false, nil, ErrQueueFull
		}
	} else {
		l.waiting.Add(1)
	}

	// Return a closure the goroutine will call to wait for its slot.
	waitFn = func() {
		l.sem <- struct{}{} // blocks until a slot is free
		l.waiting.Add(-1)
		l.running.Add(1)
	}
	return false, waitFn, nil
}

// Release returns a previously acquired execution slot.
func (l *Limiter) Release() {
	if l == nil {
		return
	}
	<-l.sem
	l.running.Add(-1)
}

// Stats returns a snapshot of the current number of running and waiting
// executions. Values are approximate due to unsynchronised reads.
func (l *Limiter) Stats() (running, waiting int) {
	if l == nil {
		return 0, 0
	}
	return int(l.running.Load()), int(l.waiting.Load())
}
