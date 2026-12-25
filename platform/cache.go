package platform

import (
	"container/list"
	"sync"
	"time"
)

// defaultCacheBytes is the in-RAM cache budget (keys + values).
const defaultCacheBytes = 64 << 20 // 64 MiB

type cacheEntry struct {
	key     string
	val     []byte
	expires int64 // unix nano, 0 = never
	size    int64
}

// ttlCache is a byte-bounded TTL LRU. Values are copied in and out so
// callers cannot mutate cached data.
type ttlCache struct {
	mu    sync.Mutex
	max   int64
	used  int64
	ll    *list.List // front = most recently used
	byKey map[string]*list.Element
}

func newTTLCache(maxBytes int64) *ttlCache {
	return &ttlCache{max: maxBytes, ll: list.New(), byKey: make(map[string]*list.Element)}
}

func (c *ttlCache) set(key string, val []byte, ttl time.Duration) {
	size := int64(len(key) + len(val))
	if size > c.max {
		return // never cache an entry that alone exceeds the budget
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.byKey[key]; ok {
		c.removeLocked(el)
	}
	e := &cacheEntry{key: key, val: append([]byte(nil), val...), expires: expiry(ttl), size: size}
	c.byKey[key] = c.ll.PushFront(e)
	c.used += size
	for c.used > c.max {
		back := c.ll.Back()
		if back == nil {
			break
		}
		c.removeLocked(back)
	}
}

func (c *ttlCache) get(key string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.byKey[key]
	if !ok {
		return nil, false
	}
	e := el.Value.(*cacheEntry)
	if e.expires != 0 && time.Now().UnixNano() >= e.expires {
		c.removeLocked(el)
		return nil, false
	}
	c.ll.MoveToFront(el)
	return append([]byte(nil), e.val...), true
}

func (c *ttlCache) del(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.byKey[key]
	if !ok {
		return false
	}
	c.removeLocked(el)
	return true
}

func (c *ttlCache) removeLocked(el *list.Element) {
	e := el.Value.(*cacheEntry)
	delete(c.byKey, e.key)
	c.ll.Remove(el)
	c.used -= e.size
}

// CacheSet stores val in the in-RAM cache. ttl <= 0 means no expiry.
// Entries larger than the cache budget are silently not cached.
func (p *Platform) CacheSet(key string, val []byte, ttl time.Duration) {
	p.cache.set(key, val, ttl)
}

// CacheGet returns a copy of the cached value, or false on miss/expiry.
func (p *Platform) CacheGet(key string) ([]byte, bool) {
	return p.cache.get(key)
}

// CacheDelete removes key from the cache. (Extra beyond the core contract,
// used by the HTTP API.)
func (p *Platform) CacheDelete(key string) bool {
	return p.cache.del(key)
}
