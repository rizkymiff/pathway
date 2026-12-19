package queue

import (
	"sync"
	"time"
)

// Policy defines how a bounded queue behaves when full.
type Policy int

const (
	Block Policy = iota
	DropOldest
	DropNewest
)

// Queue is a bounded, concurrency-safe FIFO queue supporting Block, DropOldest,
// and DropNewest overflow policies, plus abortable blocking operations.
type Queue[T any] struct {
	capacity int
	policy   Policy

	// Unbuffered (capacity == 0, Block) fast path.
	unbuf chan T

	// Buffered ring-buffer path (capacity > 0).
	mu       sync.Mutex
	buf      []T
	head     int
	count    int
	closed   bool
	notEmpty chan struct{}
	notFull  chan struct{}

	closeOnce sync.Once
	closedCh  chan struct{}
}

// New creates a bounded Queue with the given capacity and overflow policy.
func New[T any](capacity int, policy Policy) *Queue[T] {
	q := &Queue[T]{
		capacity: capacity,
		policy:   policy,
		closedCh: make(chan struct{}),
	}
	if capacity == 0 {
		q.unbuf = make(chan T)
	} else {
		q.buf = make([]T, capacity)
		q.notEmpty = make(chan struct{}, 1)
		q.notFull = make(chan struct{}, 1)
	}
	return q
}

func signalNonBlocking(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// Push enqueues item according to the queue's Policy.
// Returns (dropped, ok). ok is false only if the queue is closed or abort fired.
func (q *Queue[T]) Push(item T, abort <-chan struct{}) (bool, bool) {
	if q.capacity == 0 {
		select {
		case <-abort:
			return false, false
		case <-q.closedCh:
			return false, false
		case q.unbuf <- item:
			return false, true
		}
	}

	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return false, false
		}

		if q.count < q.capacity {
			tail := (q.head + q.count) % q.capacity
			q.buf[tail] = item
			q.count++
			hasSpace := q.count < q.capacity
			q.mu.Unlock()
			signalNonBlocking(q.notEmpty)
			if hasSpace {
				signalNonBlocking(q.notFull)
			}
			return false, true
		}

		switch q.policy {
		case DropNewest:
			q.mu.Unlock()
			return true, true
		case DropOldest:
			q.buf[q.head] = item
			q.head = (q.head + 1) % q.capacity
			q.mu.Unlock()
			signalNonBlocking(q.notEmpty)
			return true, true
		}

		q.mu.Unlock()

		select {
		case <-abort:
			return false, false
		case <-q.closedCh:
			return false, false
		case <-q.notFull:
		}
	}
}

// Pop removes and returns the oldest item and the remaining queue depth.
// Returns ok=false when closed and empty, or when abort fires.
func (q *Queue[T]) Pop(abort <-chan struct{}) (T, int, bool) {
	var zero T
	if q.capacity == 0 {
		select {
		case <-abort:
			return zero, 0, false
		case item := <-q.unbuf:
			return item, 0, true
		case <-q.closedCh:
			select {
			case item := <-q.unbuf:
				return item, 0, true
			default:
				return zero, 0, false
			}
		}
	}

	for {
		item, depth, popped, closed := q.tryPop()
		if popped {
			return item, depth, true
		}
		if closed {
			return zero, 0, false
		}

		select {
		case <-abort:
			return zero, 0, false
		case <-q.notEmpty:
		case <-q.closedCh:
		}
	}
}

// PopOrTimer removes an item if available or waits until an item arrives,
// timerC fires (nil when inactive), queue closes, or abort fires.
// Returns (item, depth, popped, closedOrAborted).
func (q *Queue[T]) PopOrTimer(abort <-chan struct{}, timerC <-chan time.Time) (T, int, bool, bool) {
	var zero T
	if q.capacity == 0 {
		select {
		case <-abort:
			return zero, 0, false, true
		case item := <-q.unbuf:
			return item, 0, true, false
		case <-q.closedCh:
			select {
			case item := <-q.unbuf:
				return item, 0, true, false
			default:
				return zero, 0, false, true
			}
		case <-timerC:
			return zero, 0, false, false
		}
	}

	for {
		item, depth, popped, closed := q.tryPop()
		if popped {
			return item, depth, true, false
		}
		if closed {
			return zero, 0, false, true
		}

		select {
		case <-abort:
			return zero, 0, false, true
		case <-q.notEmpty:
		case <-q.closedCh:
		case <-timerC:
			return zero, 0, false, false
		}
	}
}

func (q *Queue[T]) tryPop() (T, int, bool, bool) {
	var zero T
	q.mu.Lock()
	if q.count > 0 {
		item := q.buf[q.head]
		q.buf[q.head] = zero // release reference for GC
		q.head = (q.head + 1) % q.capacity
		q.count--
		depth := q.count
		moreItems := q.count > 0
		q.mu.Unlock()

		signalNonBlocking(q.notFull)
		if moreItems {
			signalNonBlocking(q.notEmpty)
		}
		return item, depth, true, false
	}
	closed := q.closed
	q.mu.Unlock()
	return zero, 0, false, closed
}

// Len returns the current number of queued items.
func (q *Queue[T]) Len() int {
	if q.capacity == 0 {
		return 0
	}
	q.mu.Lock()
	n := q.count
	q.mu.Unlock()
	return n
}

// Close marks the queue as closed. Remaining buffered items can still be drained via Pop.
func (q *Queue[T]) Close() {
	q.closeOnce.Do(func() {
		if q.capacity > 0 {
			q.mu.Lock()
			q.closed = true
			q.mu.Unlock()
		}
		close(q.closedCh)
	})
}
