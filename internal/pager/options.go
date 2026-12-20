package pager

import (
	"bytes"
	"compress/flate"
	"container/list"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"io"
	"sync"

	"github.com/oarkflow/cqlite/internal/page"
)

// Options configures payload transforms and the page cache for a Pager.
type Options struct {
	// Key, when 32 bytes, encrypts record/blob payloads with AES-256-GCM.
	Key []byte
	// Compress flate-compresses payloads when that shrinks them.
	Compress bool
	// CachePages bounds the decoded-page LRU cache. Zero disables it.
	CachePages int
	// NoSync skips fsync on record writes (synchronous=OFF semantics:
	// faster, crash may corrupt/lose recent data).
	NoSync bool
}

// transformMagic prefixes transformed payloads so plain legacy payloads
// remain readable and transformed ones are unambiguous.
var transformMagic = []byte{'C', 'Q', 'P', 'G', '2', 0}

const (
	tFlagCompressed = 1
	tFlagEncrypted  = 2
)

func (o Options) seal(data []byte) ([]byte, error) {
	if len(o.Key) == 0 && !o.Compress {
		return data, nil
	}
	var flags byte
	out := data
	if o.Compress && len(data) > 1024 {
		if compressed := flateCompress(data); len(compressed) < len(data) {
			out = compressed
			flags |= tFlagCompressed
		}
	}
	if len(o.Key) > 0 {
		gcm, err := newGCM(o.Key)
		if err != nil {
			return nil, err
		}
		nonce := make([]byte, gcm.NonceSize())
		if _, err := rand.Read(nonce); err != nil {
			return nil, err
		}
		out = gcm.Seal(nonce, nonce, out, nil)
		flags |= tFlagEncrypted
	}
	if flags == 0 {
		return data, nil
	}
	res := make([]byte, 0, len(transformMagic)+1+len(out))
	res = append(res, transformMagic...)
	res = append(res, flags)
	res = append(res, out...)
	return res, nil
}

func (o Options) open(data []byte) ([]byte, error) {
	if !bytes.HasPrefix(data, transformMagic) {
		return data, nil
	}
	rest := data[len(transformMagic):]
	if len(rest) < 1 {
		return nil, errors.New("truncated transformed payload")
	}
	flags := rest[0]
	out := rest[1:]
	if flags&tFlagEncrypted != 0 {
		if len(o.Key) == 0 {
			return nil, errors.New("payload is encrypted but no key configured")
		}
		gcm, err := newGCM(o.Key)
		if err != nil {
			return nil, err
		}
		if len(out) < gcm.NonceSize() {
			return nil, errors.New("encrypted payload too short")
		}
		plain, err := gcm.Open(nil, out[:gcm.NonceSize()], out[gcm.NonceSize():], nil)
		if err != nil {
			return nil, errors.New("payload decryption failed (wrong key or corruption)")
		}
		out = plain
	}
	if flags&tFlagCompressed != 0 {
		r := flate.NewReader(bytes.NewReader(out))
		plain, err := io.ReadAll(io.LimitReader(r, maxRecordPayload+1))
		_ = r.Close()
		if err != nil {
			return nil, err
		}
		if len(plain) > maxRecordPayload {
			return nil, errors.New("decompressed payload too large")
		}
		out = plain
	}
	return out, nil
}

func newGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// pageCache is a small LRU of decoded pages.
type pageCache struct {
	capacity int
	items    map[page.ID]*list.Element
	order    *list.List
	hits     uint64
	misses   uint64
}

type cacheEntry struct {
	id page.ID
	pg page.Page
}

func newPageCache(capacity int) *pageCache {
	if capacity <= 0 {
		return nil
	}
	return &pageCache{capacity: capacity, items: make(map[page.ID]*list.Element), order: list.New()}
}

func (c *pageCache) get(id page.ID) (page.Page, bool) {
	if c == nil {
		return page.Page{}, false
	}
	el, ok := c.items[id]
	if !ok {
		c.misses++
		return page.Page{}, false
	}
	c.hits++
	c.order.MoveToFront(el)
	pg := el.Value.(cacheEntry).pg
	// Return a copy so callers cannot mutate cached bytes.
	pg.Data = append([]byte(nil), pg.Data...)
	return pg, true
}

func (c *pageCache) put(pg page.Page) {
	if c == nil {
		return
	}
	cp := pg
	cp.Data = append([]byte(nil), pg.Data...)
	if el, ok := c.items[pg.ID]; ok {
		el.Value = cacheEntry{id: pg.ID, pg: cp}
		c.order.MoveToFront(el)
		return
	}
	el := c.order.PushFront(cacheEntry{id: pg.ID, pg: cp})
	c.items[pg.ID] = el
	for c.order.Len() > c.capacity {
		back := c.order.Back()
		if back == nil {
			break
		}
		delete(c.items, back.Value.(cacheEntry).id)
		c.order.Remove(back)
	}
}

func (c *pageCache) invalidate() {
	if c == nil {
		return
	}
	c.items = make(map[page.ID]*list.Element)
	c.order.Init()
}

var flateWriterPool = sync.Pool{
	New: func() any {
		w, _ := flate.NewWriter(io.Discard, flate.BestSpeed)
		return w
	},
}

func flateCompress(data []byte) []byte {
	var buf bytes.Buffer
	w := flateWriterPool.Get().(*flate.Writer)
	w.Reset(&buf)
	_, _ = w.Write(data)
	_ = w.Close()
	flateWriterPool.Put(w)
	return buf.Bytes()
}
