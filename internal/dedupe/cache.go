package dedupe

import (
	"container/list"
	"sync"
	"time"

	"relaycore/internal/clock"
)

type entry struct {
	key       string
	expiresAt time.Time
}

type Cache struct {
	mu       sync.Mutex
	clock    clock.Clock
	ttl      time.Duration
	capacity int
	items    map[string]*list.Element
	order    *list.List
	hits     uint64
	misses   uint64
	evicted  uint64
}

func New(capacity int, ttl time.Duration, c clock.Clock) *Cache {
	if capacity < 1 {
		capacity = 1
	}
	if ttl <= 0 {
		ttl = time.Minute
	}
	if c == nil {
		c = clock.System()
	}
	return &Cache{clock: c, ttl: ttl, capacity: capacity, items: make(map[string]*list.Element), order: list.New()}
}

// Seen records key and reports whether an unexpired record already existed.
func (c *Cache) Seen(key string) bool {
	if key == "" {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock.Now()
	c.purgeLocked(now)
	if element, ok := c.items[key]; ok {
		item := element.Value.(entry)
		item.expiresAt = now.Add(c.ttl)
		element.Value = item
		c.order.MoveToBack(element)
		c.hits++
		return true
	}
	c.misses++
	element := c.order.PushBack(entry{key: key, expiresAt: now.Add(c.ttl)})
	c.items[key] = element
	for len(c.items) > c.capacity {
		c.removeLocked(c.order.Front())
		c.evicted++
	}
	return false
}

func (c *Cache) Forget(key string) {
	c.mu.Lock()
	if element := c.items[key]; element != nil {
		c.removeLocked(element)
	}
	c.mu.Unlock()
}

func (c *Cache) Len() int {
	c.mu.Lock()
	c.purgeLocked(c.clock.Now())
	n := len(c.items)
	c.mu.Unlock()
	return n
}

type Stats struct{ Hits, Misses, Evicted uint64 }

func (c *Cache) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Stats{Hits: c.hits, Misses: c.misses, Evicted: c.evicted}
}

func (c *Cache) purgeLocked(now time.Time) {
	for element := c.order.Front(); element != nil; {
		next := element.Next()
		if !element.Value.(entry).expiresAt.After(now) {
			c.removeLocked(element)
		}
		element = next
	}
}

func (c *Cache) removeLocked(element *list.Element) {
	delete(c.items, element.Value.(entry).key)
	c.order.Remove(element)
}
