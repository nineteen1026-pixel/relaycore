package queue

import (
	"container/heap"
	"errors"
	"sync"
	"time"

	"relaycore/internal/model"
)

var ErrClosed = errors.New("queue: closed")

type Item struct {
	Message    model.Message
	EndpointID string
	DeliveryID string
	ReadyAt    time.Time
	Sequence   uint64
	index      int
}

type itemHeap []*Item

func (h itemHeap) Len() int { return len(h) }
func (h itemHeap) Less(i, j int) bool {
	if !h[i].ReadyAt.Equal(h[j].ReadyAt) {
		return h[i].ReadyAt.Before(h[j].ReadyAt)
	}
	if h[i].Message.Priority != h[j].Message.Priority {
		return h[i].Message.Priority > h[j].Message.Priority
	}
	return h[i].Sequence < h[j].Sequence
}
func (h itemHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *itemHeap) Push(value any) {
	item := value.(*Item)
	item.index = len(*h)
	*h = append(*h, item)
}
func (h *itemHeap) Pop() any {
	old := *h
	item := old[len(old)-1]
	item.index = -1
	*h = old[:len(old)-1]
	return item
}

type Queue struct {
	mu     sync.Mutex
	items  itemHeap
	queued map[string]bool
	next   uint64
	closed bool
}

func New() *Queue {
	q := &Queue{queued: make(map[string]bool)}
	heap.Init(&q.items)
	return q
}

func (q *Queue) Push(item Item) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return ErrClosed
	}
	if item.DeliveryID != "" && q.queued[item.DeliveryID] {
		return nil
	}
	q.next++
	item.Sequence = q.next
	item.Message = item.Message.Clone()
	heap.Push(&q.items, &item)
	if item.DeliveryID != "" {
		q.queued[item.DeliveryID] = true
	}
	return nil
}

func (q *Queue) PopReady(now time.Time) (Item, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 || q.items[0].ReadyAt.After(now) {
		return Item{}, false
	}
	item := heap.Pop(&q.items).(*Item)
	delete(q.queued, item.DeliveryID)
	out := *item
	out.Message = out.Message.Clone()
	return out, true
}

func (q *Queue) Remove(deliveryID string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, item := range q.items {
		if item.DeliveryID == deliveryID {
			heap.Remove(&q.items, item.index)
			delete(q.queued, deliveryID)
			return true
		}
	}
	return false
}

func (q *Queue) Peek() (Item, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 {
		return Item{}, false
	}
	out := *q.items[0]
	out.Message = out.Message.Clone()
	return out, true
}

func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

func (q *Queue) Close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
}

func (q *Queue) Snapshot() []Item {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]Item, 0, len(q.items))
	for _, item := range q.items {
		copy := *item
		copy.Message = copy.Message.Clone()
		out = append(out, copy)
	}
	return out
}
