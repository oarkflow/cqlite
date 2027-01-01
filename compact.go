package cqlite

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"sync"

	"github.com/oarkflow/cqlite/internal/blobstore"
	"github.com/oarkflow/cqlite/internal/btree"
)

// A data file that has grown past its limit is rewritten without holding up
// writers. Nothing in the file ever changes once written, so a goroutine copies
// what the last checkpoint refers to into a new file while statements carry on.
// A later checkpoint then moves over: it writes only what changed meanwhile.

// copyPasses bounds how often the copier goes over the checkpoints before it
// declares itself ready: writers may keep it from ever catching up.
const copyPasses = 3

type compaction struct {
	file   *dataFile
	from   *blobstore.Store
	cancel context.CancelFunc
	ready  chan struct{} // closed once everything checkpointed has been copied
	stop   chan struct{} // closed to have the copier finish and exit
	done   chan struct{} // closed when the copier has exited
	wake   chan struct{}

	mu      sync.Mutex
	latest  map[string]dataRef // the tables of the newest checkpoint
	written []btree.Ref        // chunks written to from since

	// live is the copy's size once ready, before it gathers what writers have
	// since replaced. Set before ready is closed.
	live int64

	// Set before done is closed.
	moved map[int64]btree.Ref
	err   error
}

func startCompaction(file *dataFile, from *blobstore.Store, tables map[string]dataRef) *compaction {
	ctx, cancel := context.WithCancel(context.Background())
	c := &compaction{
		file: file, from: from, cancel: cancel, latest: tables,
		ready: make(chan struct{}), stop: make(chan struct{}), done: make(chan struct{}),
		wake: make(chan struct{}, 1),
	}
	go c.run(ctx)
	return c
}

// note tells the copier what a checkpoint now refers to.
func (c *compaction) note(tables map[string]dataRef) {
	c.mu.Lock()
	c.latest = tables
	c.mu.Unlock()
	c.signal()
}

// follow tells the copier of a chunk written since, so that moving over does
// not have to copy it.
func (c *compaction) follow(ref btree.Ref) {
	c.mu.Lock()
	c.written = append(c.written, ref)
	c.mu.Unlock()
	c.signal()
}

func (c *compaction) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *compaction) isReady() bool {
	select {
	case <-c.ready:
		return true
	default:
		return false
	}
}

func (c *compaction) run(ctx context.Context) {
	defer close(c.done)
	ready := false
	defer func() {
		// The checkpoint that finds this failed rewrites the file itself,
		// where an error can be reported.
		if r := recover(); r != nil {
			c.err = errTableDesc
		}
		if !ready {
			close(c.ready)
		}
	}()
	moved := make(map[int64]btree.Ref)
	var copied map[string]dataRef
	for passes, stopping := 0, false; ; {
		c.mu.Lock()
		tables, written := c.latest, c.written
		c.written = nil
		c.mu.Unlock()
		for _, ref := range written {
			if c.err = c.copyChunk(ctx, ref, moved); c.err != nil {
				return
			}
		}
		// Once ready, what checkpoints add has been written by this process
		// and so has come through written.
		behind := passes < copyPasses && !sameRefs(tables, copied)
		if behind {
			for _, at := range tables {
				if c.err = c.copyTable(ctx, at, moved); c.err != nil {
					return
				}
			}
			copied = tables
			passes++
		}
		if behind || len(written) > 0 && !ready {
			continue
		}
		if !ready {
			// Flush the bulk of the copy now, not in the checkpoint.
			if c.err = c.file.blobs.Sync(); c.err != nil {
				return
			}
			ready, c.live = true, c.file.blobs.Size()
			close(c.ready)
			continue
		}
		if len(written) > 0 {
			continue
		}
		if stopping {
			c.moved = moved
			return
		}
		select {
		case <-ctx.Done():
			c.err = ctx.Err()
			return
		case <-c.stop:
			stopping = true // one more round for what came just before
		case <-c.wake:
		}
	}
}

func (c *compaction) copyChunk(ctx context.Context, ref btree.Ref, moved map[int64]btree.Ref) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, done := moved[ref.Off]; done {
		return nil
	}
	chunk, err := c.from.Read(ref)
	if err != nil {
		return err
	}
	at, err := c.file.blobs.Append(chunk)
	if err == nil {
		moved[ref.Off] = at
	}
	return err
}

func sameRefs(a, b map[string]dataRef) bool {
	if len(a) != len(b) {
		return false
	}
	for name, ref := range a {
		if b[name] != ref {
			return false
		}
	}
	return true
}

// copyTable copies the row chunks and index nodes a table descriptor (see
// persistTable) leads to. The directories above the chunks are written afresh
// by the checkpoint that moves over.
func (c *compaction) copyTable(ctx context.Context, at dataRef, moved map[int64]btree.Ref) error {
	desc, err := c.from.Read(btree.Ref{Off: at.Off, Len: at.Len})
	if err != nil {
		return err
	}
	bad := false
	number := func() uint64 {
		v, ok := takeUint(&desc)
		bad = bad || !ok
		return v
	}
	part := func() []byte {
		n := number()
		if n > uint64(len(desc)) {
			bad, desc = true, nil
			return nil
		}
		out := desc[:n]
		desc = desc[n:]
		return out
	}
	part() // schema fingerprint
	rows := part()
	if bad || len(desc) == 0 {
		return errTableDesc
	}
	desc = desc[1:] // dense flag
	_, k := binary.Varint(desc)
	if k <= 0 {
		return errTableDesc
	}
	desc = desc[k:]
	trees := [][]byte{part()}
	for n := number(); n > 0 && !bad; n-- {
		part() // index name
		trees = append(trees, part())
	}
	if bad {
		return errTableDesc
	}
	if _, ok := takeUint(&rows); !ok { // row count
		return errRowDesc
	}
	for len(rows) > 0 {
		page, ok := takeRef(&rows)
		if !ok {
			return errRowDesc
		}
		image, err := c.from.Read(page)
		if err != nil {
			return err
		}
		for len(image) > 0 {
			ref, ok := takeRef(&image)
			if !ok {
				return errRowDesc
			}
			if err := c.copyChunk(ctx, ref, moved); err != nil {
				return err
			}
		}
	}
	for _, tree := range trees {
		if err := btree.CopyTree(ctx, c.from, tree, c.file.blobs, moved); err != nil {
			return err
		}
	}
	return nil
}

// dropCompaction stops a rewrite in progress and removes its file.
func (d *DB) dropCompaction() {
	c := d.compact
	if c == nil {
		return
	}
	d.compact = nil
	c.cancel()
	<-c.done
	_ = c.file.blobs.Close()
	_ = os.Remove(filepath.Join(d.path, c.file.name))
}

// takeCompaction stops a rewrite that is ready and returns it for a checkpoint
// to move to, or nil when there is none to use.
func (d *DB) takeCompaction() *compaction {
	c := d.compact
	if c == nil || !c.isReady() {
		return nil
	}
	close(c.stop)
	<-c.done
	// Another handle's checkpoint removes data files it does not know of.
	if _, err := os.Stat(filepath.Join(d.path, c.file.name)); err != nil || c.err != nil || c.from != d.data.blobs {
		d.dropCompaction()
		return nil
	}
	d.compact = nil
	c.cancel()
	return c
}
