package store

import "sync"

// queue passes things from any goroutine to one goroutine, which takes all that
// wait at once. This is where batches come from: under load the taker finds
// more things each time.
type queue[T any] struct {
	mu    sync.Mutex
	items []T
	wake  chan struct{} // has a token when there may be items
}

func newQueue[T any]() *queue[T] { return &queue[T]{wake: make(chan struct{}, 1)} }

func (q *queue[T]) put(items ...T) {
	q.mu.Lock()
	q.items = append(q.items, items...)
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *queue[T]) take() []T {
	q.mu.Lock()
	defer q.mu.Unlock()
	items := q.items
	q.items = nil
	return items
}

func (q *queue[T]) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}
