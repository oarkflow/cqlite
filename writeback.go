package cqlite

import (
	"sync"
	"sync/atomic"
)

// A checkpoint has to write every chunk changed since the one before, which
// after many scattered updates is most of a table. So changed chunks are written
// to the data file a few at a time as statements commit, oldest first, and a
// checkpoint is left with the newest ones only. A sealed chunk never changes
// again, so writing it early is safe, and a chunk that has already been replaced
// is not written at all: rows updated over and over are not written over and
// over.

// writeBackAfter is how many changed chunks may wait to be written. It bounds
// what a checkpoint has left to write.
const writeBackAfter = 256

type writeQueue struct {
	on     atomic.Bool // set once there is a data file to write to
	mu     sync.Mutex
	chunks []*rowChunk // sealed and not yet stored, oldest first
	head   int
}

func (q *writeQueue) add(c *rowChunk) {
	if !q.on.Load() {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.chunks = append(q.chunks, c)
}

// next takes the oldest chunk still worth writing, once more than
// writeBackAfter entries are waiting.
func (q *writeQueue) next() *rowChunk {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.chunks)-q.head > writeBackAfter {
		c := q.chunks[q.head]
		q.chunks[q.head] = nil
		q.head++
		if q.head > len(q.chunks)/2 {
			q.chunks = append(q.chunks[:0], q.chunks[q.head:]...)
			q.head = 0
		}
		if !c.replaced.Load() && c.disk.Load() == nil {
			return c
		}
	}
	return nil
}

// writeBackLocked stores the chunks that have waited longest. The caller holds
// the write lock. An error is left for the checkpoint, which tries again and
// reports it.
func (d *DB) writeBackLocked() {
	if !d.paged || d.data == nil || d.mgr == nil {
		return
	}
	d.mgr.dirty.on.Store(true)
	refreshed := false
	for c := d.mgr.dirty.next(); c != nil; c = d.mgr.dirty.next() {
		if !refreshed {
			if d.data.blobs.Refresh() != nil {
				return
			}
			refreshed = true
		}
		rows := c.get()
		ref, err := storeChunk(d.data.blobs, c, rows)
		if err != nil {
			return
		}
		d.mgr.release(c)
		if d.compact != nil {
			d.compact.follow(ref)
		}
	}
}
