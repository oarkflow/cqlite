package geo

import (
	"container/list"
	"hash/maphash"
	"sync"
	"unsafe"
)

// Cache keeps parsed geometries keyed by their GeoJSON text so a SQL
// function applied to the same stored value never re-parses it. Lookups
// first try the string's backing pointer (free when the engine hands back
// the same stored string), then a content hash. It is bounded by total
// vertex count and evicts least-recently-used entries.
type Cache struct {
	mu     sync.Mutex
	max    int
	verts  int
	ll     *list.List
	byPtr  map[ptrKey]*list.Element
	byHash map[uint64][]*list.Element
	seed   maphash.Seed
	hits   uint64
	misses uint64
}

type ptrKey struct {
	p *byte
	n int
}

type cacheEntry struct {
	text string // retained so the pointer key can never be reused
	hash uint64
	g    *Geometry
	ptrs []ptrKey
}

// NewCache returns a cache holding at most maxVertices vertices.
func NewCache(maxVertices int) *Cache {
	return &Cache{
		max: maxVertices, ll: list.New(),
		byPtr: map[ptrKey]*list.Element{}, byHash: map[uint64][]*list.Element{},
		seed: maphash.MakeSeed(),
	}
}

// DefaultCache is used by the SQL geometry functions.
var DefaultCache = NewCache(4_000_000)

func keyOf(s string) ptrKey { return ptrKey{unsafe.StringData(s), len(s)} }

// Get returns the parsed geometry for text, parsing and caching on a miss.
func (c *Cache) Get(text string) (*Geometry, error) {
	if len(text) == 0 {
		return nil, geoErr("empty geometry")
	}
	k := keyOf(text)
	c.mu.Lock()
	if el, ok := c.byPtr[k]; ok {
		c.ll.MoveToFront(el)
		c.hits++
		g := el.Value.(*cacheEntry).g
		c.mu.Unlock()
		return g, nil
	}
	h := c.fingerprint(text)
	for _, el := range c.byHash[h] {
		if e := el.Value.(*cacheEntry); e.text == text {
			c.ll.MoveToFront(el)
			if len(e.ptrs) < 8 {
				e.ptrs = append(e.ptrs, k)
				c.byPtr[k] = el
			}
			c.hits++
			c.mu.Unlock()
			return e.g, nil
		}
	}
	c.misses++
	c.mu.Unlock()

	g, err := ParseGeoJSON([]byte(text))
	if err != nil {
		return nil, err
	}
	c.put(text, h, g)
	return g, nil
}

// fingerprint hashes the length plus a sample of the text (head, tail and
// evenly spaced windows) so keying a multi-megabyte geometry costs about a
// microsecond. Collisions are harmless: a hit is only accepted after a full
// equality check against the cached text.
func (c *Cache) fingerprint(s string) uint64 {
	const win = 32
	var h maphash.Hash
	h.SetSeed(c.seed)
	var n [8]byte
	for i, l := 0, uint64(len(s)); i < 8; i++ {
		n[i] = byte(l >> (8 * i))
	}
	h.Write(n[:])
	if len(s) <= 16*win {
		h.WriteString(s)
		return h.Sum64()
	}
	h.WriteString(s[:win])
	h.WriteString(s[len(s)-win:])
	step := (len(s) - 2*win) / 14
	for i := 1; i <= 13; i++ {
		off := win + i*step
		h.WriteString(s[off : off+win])
	}
	return h.Sum64()
}

// Put primes the cache with an already-parsed geometry.
func (c *Cache) Put(text string, g *Geometry) {
	c.put(text, c.fingerprint(text), g)
}

func (c *Cache) put(text string, h uint64, g *Geometry) {
	if g.Vertices > c.max {
		return // too large to cache
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, el := range c.byHash[h] {
		if el.Value.(*cacheEntry).text == text {
			return
		}
	}
	e := &cacheEntry{text: text, hash: h, g: g, ptrs: []ptrKey{keyOf(text)}}
	el := c.ll.PushFront(e)
	c.byPtr[e.ptrs[0]] = el
	c.byHash[h] = append(c.byHash[h], el)
	c.verts += g.Vertices
	for c.verts > c.max && c.ll.Len() > 1 {
		c.evict(c.ll.Back())
	}
}

func (c *Cache) evict(el *list.Element) {
	e := el.Value.(*cacheEntry)
	c.ll.Remove(el)
	for _, k := range e.ptrs {
		delete(c.byPtr, k)
	}
	bucket := c.byHash[e.hash]
	for i, x := range bucket {
		if x == el {
			bucket = append(bucket[:i], bucket[i+1:]...)
			break
		}
	}
	if len(bucket) == 0 {
		delete(c.byHash, e.hash)
	} else {
		c.byHash[e.hash] = bucket
	}
	c.verts -= e.g.Vertices
}

// Stats reports hits, misses and the cached vertex count.
func (c *Cache) Stats() (hits, misses uint64, vertices int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits, c.misses, c.verts
}

// Reset empties the cache.
func (c *Cache) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ll.Init()
	c.byPtr = map[ptrKey]*list.Element{}
	c.byHash = map[uint64][]*list.Element{}
	c.verts = 0
}
