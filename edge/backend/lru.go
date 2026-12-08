package backend

import (
	"container/list"
	"sync"
	"time"
)

// lru is a small thread-safe least-recently-used cache bounded by entry
// count and by a total cost (bytes for artwork). Entries may expire.
type lru[K comparable, V any] struct {
	mu         sync.Mutex
	maxEntries int
	maxCost    int64
	cost       func(V) int64
	order      *list.List // front = most recent
	items      map[K]*list.Element
	total      int64
	now        func() time.Time
}

type lruEntry[K comparable, V any] struct {
	key     K
	value   V
	cost    int64
	expires time.Time // zero: never
}

func newLRU[K comparable, V any](maxEntries int, maxCost int64, cost func(V) int64) *lru[K, V] {
	return &lru[K, V]{maxEntries: maxEntries, maxCost: maxCost, cost: cost, order: list.New(), items: map[K]*list.Element{}, now: time.Now}
}

func (c *lru[K, V]) get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		var zero V
		return zero, false
	}
	e := el.Value.(*lruEntry[K, V])
	if !e.expires.IsZero() && c.now().After(e.expires) {
		c.remove(el)
		var zero V
		return zero, false
	}
	c.order.MoveToFront(el)
	return e.value, true
}

// put stores value under key; ttl 0 never expires.
func (c *lru[K, V]) put(key K, value V, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var cost int64
	if c.cost != nil {
		cost = c.cost(value)
	}
	if c.maxCost > 0 && cost > c.maxCost {
		return // larger than the whole cache
	}
	if el, ok := c.items[key]; ok {
		c.remove(el)
	}
	e := &lruEntry[K, V]{key: key, value: value, cost: cost}
	if ttl > 0 {
		e.expires = c.now().Add(ttl)
	}
	c.items[key] = c.order.PushFront(e)
	c.total += cost
	for c.order.Len() > 0 && ((c.maxEntries > 0 && c.order.Len() > c.maxEntries) || (c.maxCost > 0 && c.total > c.maxCost)) {
		c.remove(c.order.Back())
	}
}

func (c *lru[K, V]) delete(key K) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.remove(el)
	}
}

func (c *lru[K, V]) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.order.Len()
}

func (c *lru[K, V]) remove(el *list.Element) {
	e := el.Value.(*lruEntry[K, V])
	c.order.Remove(el)
	delete(c.items, e.key)
	c.total -= e.cost
}
