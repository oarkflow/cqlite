// Package lsm is an embeddable log-structured merge-tree key-value store.
//
// Writes go to a write-ahead log and an in-memory sorted table (skip list); when
// the table is full it is frozen and written as an immutable sorted file (an
// SSTable) at level 0. Files carry a bloom filter and a block index, so a point
// lookup reads at most one block of each file whose key range and filter admit
// the key. A background worker merges files into larger, non-overlapping runs
// on deeper levels (levelled compaction), dropping overwritten versions and
// deleted keys.
//
// Every write gets a sequence number; Snapshot and iterators read the database
// as of one. Batches are atomic: one WAL record. After a crash the WAL is
// replayed; a torn final record is ignored. Keys and values are byte slices.
package lsm

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Options tune a DB.
type Options struct {
	MemtableBytes int   // flush threshold (default 4 MiB)
	L0Trigger     int   // L0 files that trigger compaction (default 4)
	LevelBase     int64 // target size of level 1 (default 10 MiB); each level is 10x
	TableBytes    int64 // target size of compaction output files (default 2 MiB)
	SyncWrites    bool  // shorthand for Sync: SyncFull
	// Sync is how far a write must get before it returns. Concurrent writers
	// share one sync.
	Sync SyncMode
	// Buffered keeps unsynced writes in process memory until a buffer fills or
	// Flush/Close: faster, and lost if the process dies. Ignored when syncing.
	Buffered bool
	// BlockCacheBytes bounds the table blocks kept in memory (default 8 MiB).
	BlockCacheBytes int64
}

// SyncMode is the durability a write waits for.
type SyncMode int

const (
	SyncOff  SyncMode = iota // handed to the OS: survives a process crash
	SyncData                 // fsync/fdatasync
	SyncFull                 // survives power loss (F_FULLFSYNC on macOS)
)

func (o *Options) fill() {
	if o.MemtableBytes <= 0 {
		o.MemtableBytes = 4 << 20
	}
	if o.L0Trigger <= 0 {
		o.L0Trigger = 4
	}
	if o.LevelBase <= 0 {
		o.LevelBase = 10 << 20
	}
	if o.SyncWrites && o.Sync == SyncOff {
		o.Sync = SyncFull
	}
	if o.Sync != SyncOff {
		o.Buffered = false
	}
	if o.BlockCacheBytes <= 0 {
		o.BlockCacheBytes = 8 << 20
	}
	if o.TableBytes <= 0 {
		o.TableBytes = 2 << 20
	}
}

var ErrClosed = errors.New("lsm: database is closed")

// ErrLocked reports a directory another DB, here or in another process, has open.
var ErrLocked = errors.New("lsm: directory is in use")

type batchOp struct {
	kind     kind
	key, val []byte
}

// Batch is a set of writes applied atomically.
type Batch struct {
	ops   []batchOp
	arena byteArena
}

func (b *Batch) Put(key, value []byte) {
	// Key+value carved from the batch arena; the batch owns the copies.
	// The memtable keeps pointing at these slices after Write, so they
	// must never be overwritten: arena chunks are disjoint and immutable.
	buf := b.arena.carve(len(key) + len(value))
	copy(buf, key)
	copy(buf[len(key):], value)
	b.ops = append(b.ops, batchOp{kindPut, buf[:len(key):len(key)], buf[len(key):]})
}
func (b *Batch) Delete(key []byte) {
	buf := b.arena.carve(len(key))
	copy(buf, key)
	b.ops = append(b.ops, batchOp{kind: kindDel, key: buf})
}
func (b *Batch) Len() int { return len(b.ops) }

type memtable struct {
	mu sync.RWMutex
	sl *skiplist
}

type tableRef struct {
	*table
	refs     atomic.Int32
	obsolete atomic.Bool
	path     string
}

func (t *tableRef) ref() { t.refs.Add(1) }
func (t *tableRef) unref() {
	if t.refs.Add(-1) == 0 {
		t.close()
		if t.obsolete.Load() {
			os.Remove(t.path)
		}
	}
}

type manifestFile struct {
	Num      uint64 `json:"num"`
	Size     int64  `json:"size"`
	Smallest []byte `json:"smallest"`
	Largest  []byte `json:"largest"`
}

type manifest struct {
	NextFile uint64           `json:"next_file"`
	LastSeq  uint64           `json:"last_seq"`
	LogNum   uint64           `json:"log_num"`
	Levels   [][]manifestFile `json:"levels"`
}

// DB is an open store.
type DB struct {
	dir  string
	opts Options

	mu      sync.Mutex
	cond    *sync.Cond
	mem     *memtable
	imm     *memtable
	levels  [][]*tableRef // level 0: newest first; deeper levels sorted by key
	seq     uint64
	nextNum uint64
	logNum  uint64 // the log new writes go to
	immLog  uint64 // the log that follows the frozen memtable's
	flushed uint64 // logs numbered below this are fully in tables
	wal     *wal
	closed  bool
	snaps   map[uint64]int
	bgErr   error

	kick chan struct{}
	done chan struct{}
	wg   sync.WaitGroup

	// commitMu serialises the log: it is taken before mu, and held across the
	// disk sync so that readers, who only take mu, never wait for the disk.
	commitMu sync.Mutex
	groupMu  sync.Mutex
	group    *commitGroup // writers waiting for the next sync

	cache cacheBudget
	lock  *os.File // holds the directory

	stats struct{ flushes, compactions, bloomSkips atomic.Int64 }
}

const maxLevels = 7

// Open opens or creates a database in dir.
func Open(dir string, opts Options) (*DB, error) {
	opts.fill()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := lockDir(dir)
	if err != nil {
		return nil, err
	}
	d, err := openLocked(dir, opts)
	if err != nil {
		if lock != nil {
			lock.Close()
		}
		return nil, err
	}
	d.lock = lock
	return d, nil
}

func openLocked(dir string, opts Options) (*DB, error) {
	d := &DB{dir: dir, opts: opts, levels: make([][]*tableRef, maxLevels), snaps: map[uint64]int{}, kick: make(chan struct{}, 1), done: make(chan struct{})}
	d.cond = sync.NewCond(&d.mu)
	d.cache.limit = opts.BlockCacheBytes
	d.mem = &memtable{sl: newSkiplist()}
	d.nextNum = 1
	if raw, err := os.ReadFile(filepath.Join(dir, "MANIFEST")); err == nil {
		var m manifest
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, fmt.Errorf("lsm: corrupt manifest: %w", err)
		}
		d.nextNum, d.seq, d.flushed = m.NextFile, m.LastSeq, m.LogNum
		for lvl, files := range m.Levels {
			for _, f := range files {
				path := d.tablePath(f.Num)
				t, err := openTable(path, f.Num, f.Smallest, f.Largest)
				if err != nil {
					return nil, fmt.Errorf("lsm: table %d: %w", f.Num, err)
				}
				t.budget = &d.cache
				tr := &tableRef{table: t, path: path}
				tr.refs.Store(1)
				d.levels[lvl] = append(d.levels[lvl], tr)
			}
		}
	}
	// Replay logs that were not yet flushed, then flush them so recovery is one-time.
	logs, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	sort.Strings(logs)
	replayed := false
	for _, p := range logs {
		var num uint64
		fmt.Sscanf(filepath.Base(p), "%d.log", &num)
		if num < d.flushed {
			os.Remove(p)
			continue
		}
		if err := replayWAL(p, func(first uint64, ops []batchOp) {
			for i, o := range ops {
				d.mem.sl.put(entry{key: o.key, seq: first + uint64(i), kind: o.kind, val: o.val})
			}
			if last := first + uint64(len(ops)) - 1; last > d.seq {
				d.seq = last
			}
			replayed = true
		}); err != nil {
			return nil, err
		}
		if num >= d.nextNum {
			d.nextNum = num + 1
		}
	}
	if replayed {
		d.imm, d.mem = d.mem, &memtable{sl: newSkiplist()}
		if err := d.newWALLocked(); err != nil {
			return nil, err
		}
		d.immLog = d.logNum
		if err := d.flushImm(); err != nil {
			return nil, err
		}
	} else if err := d.newWALLocked(); err != nil {
		return nil, err
	}
	for _, p := range logs {
		var num uint64
		fmt.Sscanf(filepath.Base(p), "%d.log", &num)
		if num < d.flushed {
			os.Remove(p)
		}
	}
	d.wg.Add(1)
	go d.background()
	return d, nil
}

func (d *DB) tablePath(num uint64) string { return filepath.Join(d.dir, fmt.Sprintf("%06d.sst", num)) }

// newWALLocked starts a fresh log and records it as the one new writes use.
func (d *DB) newWALLocked() error {
	if d.wal != nil {
		d.wal.close()
	}
	num := d.nextNum
	d.nextNum++
	w, err := openWAL(filepath.Join(d.dir, fmt.Sprintf("%06d.log", num)))
	if err != nil {
		return err
	}
	d.wal = w
	d.logNum = num
	return nil
}

func (d *DB) saveManifest() error {
	m := manifest{NextFile: d.nextNum, LastSeq: d.seq, LogNum: d.flushed}
	for _, lvl := range d.levels {
		var files []manifestFile
		for _, t := range lvl {
			files = append(files, manifestFile{Num: t.num, Size: t.size, Smallest: t.smallest, Largest: t.largest})
		}
		m.Levels = append(m.Levels, files)
	}
	raw, _ := json.Marshal(m)
	tmp := filepath.Join(d.dir, "MANIFEST.tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		f.Close()
		return err
	}
	f.Sync()
	f.Close()
	return os.Rename(tmp, filepath.Join(d.dir, "MANIFEST"))
}

// ---- writes ----

func (d *DB) Put(key, value []byte) error {
	var b Batch
	b.Put(key, value)
	return d.Write(&b)
}

func (d *DB) Delete(key []byte) error {
	var b Batch
	b.Delete(key)
	return d.Write(&b)
}

// commitGroup is a set of batches made durable by one sync.
type commitGroup struct {
	batches []*Batch
	done    chan struct{}
	err     error
}

// Write applies a batch atomically.
func (d *DB) Write(b *Batch) error {
	if len(b.ops) == 0 {
		return nil
	}
	if d.opts.Sync == SyncOff {
		d.commitMu.Lock()
		defer d.commitMu.Unlock()
		return d.commit([]*Batch{b})
	}
	// The first writer to arrive leads: while it waits for the previous sync,
	// later writers join its group and are carried by its sync.
	d.groupMu.Lock()
	g, leader := d.group, false
	if g == nil {
		g, leader = &commitGroup{done: make(chan struct{})}, true
		d.group = g
	}
	g.batches = append(g.batches, b)
	d.groupMu.Unlock()
	if !leader {
		<-g.done
		return g.err
	}
	d.commitMu.Lock()
	d.groupMu.Lock()
	d.group = nil
	d.groupMu.Unlock()
	g.err = d.commit(g.batches)
	d.commitMu.Unlock()
	close(g.done)
	return g.err
}

// commit logs, syncs and applies batches in order. The caller holds commitMu.
func (d *DB) commit(batches []*Batch) error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return ErrClosed
	}
	// Stall while the previous memtable is still being flushed.
	for d.imm != nil && d.mem.sl.size >= d.opts.MemtableBytes && !d.closed && d.bgErr == nil {
		d.cond.Wait()
	}
	if d.bgErr != nil {
		d.mu.Unlock()
		return d.bgErr
	}
	log, seq := d.wal, d.seq
	d.mu.Unlock()

	next := seq + 1
	for _, b := range batches {
		if err := log.append(encodeBatch(next, b.ops)); err != nil {
			return err
		}
		next += uint64(len(b.ops))
	}
	if err := log.commit(d.opts); err != nil {
		return err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	d.mem.mu.Lock()
	for _, b := range batches {
		for _, o := range b.ops {
			seq++
			d.mem.sl.put(entry{key: o.key, seq: seq, kind: o.kind, val: o.val})
		}
	}
	d.mem.mu.Unlock()
	d.seq = seq // the entries become visible here, all at once
	if d.mem.sl.size >= d.opts.MemtableBytes && d.imm == nil {
		d.rotateLocked()
	}
	return nil
}

func (d *DB) rotateLocked() {
	d.imm, d.mem = d.mem, &memtable{sl: newSkiplist()}
	if err := d.newWALLocked(); err != nil {
		d.bgErr = err
		return
	}
	d.immLog = d.logNum
	select {
	case d.kick <- struct{}{}:
	default:
	}
}

// ---- reads ----

type readView struct {
	mem, imm *memtable
	levels   [][]*tableRef
	snap     uint64
}

func (d *DB) view() *readView {
	d.mu.Lock()
	defer d.mu.Unlock()
	v := &readView{mem: d.mem, imm: d.imm, snap: d.seq, levels: make([][]*tableRef, len(d.levels))}
	for i, l := range d.levels {
		v.levels[i] = append([]*tableRef(nil), l...)
		for _, t := range l {
			t.ref()
		}
	}
	return v
}

func (v *readView) release() {
	for _, l := range v.levels {
		for _, t := range l {
			t.unref()
		}
	}
}

func (m *memtable) get(key []byte, snap uint64) (entry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for n := m.sl.seek(key); n != nil && bytes.Equal(n.e.key, key); n = n.next[0] {
		if n.e.seq <= snap {
			return n.e, true
		}
	}
	return entry{}, false
}

// getAt takes the parts of a view rather than the view itself, so that a
// caller's view can live on its stack.
func (d *DB) getAt(mem, imm *memtable, levels [][]*tableRef, key []byte, snap uint64) ([]byte, bool, error) {
	found := func(e entry) ([]byte, bool, error) {
		if e.kind == kindDel {
			return nil, false, nil
		}
		return append([]byte(nil), e.val...), true, nil
	}
	if e, ok := mem.get(key, snap); ok {
		return found(e)
	}
	if imm != nil {
		if e, ok := imm.get(key, snap); ok {
			return found(e)
		}
	}
	for lvl, files := range levels {
		if lvl == 0 {
			for _, t := range files { // newest first
				if bytes.Compare(key, t.smallest) < 0 || bytes.Compare(key, t.largest) > 0 {
					continue
				}
				if !t.bloom.mayContain(key) {
					d.stats.bloomSkips.Add(1)
					continue
				}
				if e, ok, err := t.get(key, snap); err != nil {
					return nil, false, err
				} else if ok {
					return found(e)
				}
			}
			continue
		}
		i := sort.Search(len(files), func(i int) bool { return bytes.Compare(files[i].largest, key) >= 0 })
		if i < len(files) && bytes.Compare(key, files[i].smallest) >= 0 {
			if !files[i].bloom.mayContain(key) {
				d.stats.bloomSkips.Add(1)
				continue
			}
			if e, ok, err := files[i].get(key, snap); err != nil {
				return nil, false, err
			} else if ok {
				return found(e)
			}
		}
	}
	return nil, false, nil
}

// Get returns the value of key, or ok=false if it is absent or deleted.
func (d *DB) Get(key []byte) ([]byte, bool, error) {
	// Stack view: copy only the level slice headers (compaction/flush replace
	// level slices wholesale, never mutate elements in place) and refcount
	// the tables, instead of allocating a readView and per-level copies.
	// Separate locals, not a readView: escape analysis does not tell a
	// struct's fields apart, and would move the array to the heap.
	var arr [maxLevels][]*tableRef
	d.mu.Lock()
	mem, imm, snap, levels := d.mem, d.imm, d.seq, arr[:len(d.levels)]
	for i, l := range d.levels {
		levels[i] = l
		for _, t := range l {
			t.ref()
		}
	}
	d.mu.Unlock()
	defer func() {
		for _, l := range levels {
			for _, t := range l {
				t.unref()
			}
		}
	}()
	return d.getAt(mem, imm, levels, key, snap)
}

// Snapshot is a stable view of the database.
type Snapshot struct {
	d    *DB
	v    *readView
	once sync.Once
}

// Snapshot freezes the current state; Release it when done (it holds files open).
func (d *DB) Snapshot() *Snapshot {
	v := d.view()
	d.mu.Lock()
	d.snaps[v.snap]++
	d.mu.Unlock()
	return &Snapshot{d: d, v: v}
}

func (s *Snapshot) Get(key []byte) ([]byte, bool, error) {
	return s.d.getAt(s.v.mem, s.v.imm, s.v.levels, key, s.v.snap)
}

func (s *Snapshot) NewIterator(lo, hi []byte) *Iterator {
	return s.d.iterAt(s.v, lo, hi, false)
}

func (s *Snapshot) Release() {
	s.once.Do(func() {
		s.d.mu.Lock()
		if s.d.snaps[s.v.snap]--; s.d.snaps[s.v.snap] <= 0 {
			delete(s.d.snaps, s.v.snap)
		}
		s.d.mu.Unlock()
		s.v.release()
	})
}

// NewIterator iterates keys in [lo, hi) (nil bounds are open) as of now.
func (d *DB) NewIterator(lo, hi []byte) *Iterator {
	return d.iterAt(d.view(), lo, hi, true)
}

func (d *DB) iterAt(v *readView, lo, hi []byte, ownView bool) *Iterator {
	var srcs []source
	srcs = append(srcs, newMemSource(v.mem, lo))
	if v.imm != nil {
		srcs = append(srcs, newMemSource(v.imm, lo))
	}
	for _, files := range v.levels {
		for _, t := range files {
			if hi != nil && bytes.Compare(t.smallest, hi) >= 0 {
				continue
			}
			if lo != nil && bytes.Compare(t.largest, lo) < 0 {
				continue
			}
			srcs = append(srcs, tableSource{t.iter(lo)})
		}
	}
	it := &Iterator{m: newMerge(srcs), snap: v.snap, hi: hi, arena: byteArena{minChunk: 4096}}
	if ownView {
		it.release = v.release
	}
	return it
}

// ---- background work ----

func (d *DB) background() {
	defer d.wg.Done()
	for {
		select {
		case <-d.done:
			return
		case <-d.kick:
		}
		for {
			d.mu.Lock()
			hasImm := d.imm != nil
			d.mu.Unlock()
			if hasImm {
				if err := d.flushImm(); err != nil {
					d.fail(err)
					break
				}
				continue
			}
			did, err := d.compactOnce()
			if err != nil {
				d.fail(err)
				break
			}
			if !did {
				break
			}
		}
	}
}

func (d *DB) fail(err error) {
	d.mu.Lock()
	d.bgErr = err
	d.cond.Broadcast()
	d.mu.Unlock()
}

// flushImm writes the frozen memtable to a level-0 file.
func (d *DB) flushImm() error {
	d.mu.Lock()
	imm := d.imm
	num := d.nextNum
	d.nextNum++
	d.mu.Unlock()
	if imm == nil {
		return nil
	}
	path := d.tablePath(num)
	w, err := newTableWriter(path)
	if err != nil {
		return err
	}
	for n := imm.sl.head.next[0]; n != nil; n = n.next[0] {
		if err := w.add(n.e); err != nil {
			w.abort(path)
			return err
		}
	}
	smallest, largest := w.smallest, append([]byte(nil), w.largest...)
	size, err := w.finish()
	if err != nil {
		os.Remove(path)
		return err
	}
	t, err := openTable(path, num, smallest, largest)
	if err != nil {
		return err
	}
	t.budget = &d.cache
	tr := &tableRef{table: t, path: path}
	tr.refs.Store(1)
	_ = size
	d.mu.Lock()
	d.levels[0] = append([]*tableRef{tr}, d.levels[0]...)
	d.imm = nil
	d.flushed = d.immLog
	oldLog := d.flushed
	err = d.saveManifest()
	d.stats.flushes.Add(1)
	d.cond.Broadcast()
	d.mu.Unlock()
	// Logs older than the current one only held data that is now in a table.
	logs, _ := filepath.Glob(filepath.Join(d.dir, "*.log"))
	for _, p := range logs {
		var n uint64
		fmt.Sscanf(filepath.Base(p), "%d.log", &n)
		if n < oldLog {
			os.Remove(p)
		}
	}
	return err
}

func (d *DB) levelLimit(l int) int64 {
	lim := d.opts.LevelBase
	for i := 1; i < l; i++ {
		lim *= 10
	}
	return lim
}

func levelSize(files []*tableRef) int64 {
	var n int64
	for _, f := range files {
		n += f.size
	}
	return n
}

func overlaps(t *tableRef, lo, hi []byte) bool {
	return bytes.Compare(t.largest, lo) >= 0 && bytes.Compare(t.smallest, hi) <= 0
}

func (d *DB) minSnapshot() uint64 {
	min := d.seq
	for s := range d.snaps {
		if s < min {
			min = s
		}
	}
	return min
}

// compactOnce runs at most one compaction and reports whether it did.
func (d *DB) compactOnce() (bool, error) {
	d.mu.Lock()
	level := -1
	if len(d.levels[0]) >= d.opts.L0Trigger {
		level = 0
	} else {
		for l := 1; l < maxLevels-1; l++ {
			if levelSize(d.levels[l]) > d.levelLimit(l) {
				level = l
				break
			}
		}
	}
	if level < 0 {
		d.mu.Unlock()
		return false, nil
	}
	var inputs []*tableRef
	if level == 0 {
		inputs = append(inputs, d.levels[0]...)
	} else {
		inputs = append(inputs, d.levels[level][0])
	}
	lo, hi := inputs[0].smallest, inputs[0].largest
	for _, t := range inputs {
		if bytes.Compare(t.smallest, lo) < 0 {
			lo = t.smallest
		}
		if bytes.Compare(t.largest, hi) > 0 {
			hi = t.largest
		}
	}
	target := level + 1
	var next []*tableRef
	for _, t := range d.levels[target] {
		if overlaps(t, lo, hi) {
			next = append(next, t)
		}
	}
	bottom := true
	for l := target + 1; l < maxLevels; l++ {
		for _, t := range d.levels[l] {
			if overlaps(t, lo, hi) {
				bottom = false
			}
		}
	}
	all := append(append([]*tableRef(nil), inputs...), next...)
	for _, t := range all {
		t.ref()
	}
	minSnap := d.minSnapshot()
	d.mu.Unlock()

	// Merge, newest sources first is irrelevant: entries order by (key, seq desc).
	var srcs []source
	for _, t := range all {
		srcs = append(srcs, tableSource{t.iter(nil)})
	}
	m := newMerge(srcs)
	var outs []*tableRef
	var w *tableWriter
	var wpath string
	var wnum uint64
	var wsmall, wlarge []byte
	finishOut := func() error {
		if w == nil {
			return nil
		}
		wsmall, wlarge = w.smallest, append([]byte(nil), w.largest...)
		if _, err := w.finish(); err != nil {
			return err
		}
		t, err := openTable(wpath, wnum, wsmall, wlarge)
		if err != nil {
			return err
		}
		t.budget = &d.cache
		tr := &tableRef{table: t, path: wpath}
		tr.refs.Store(1)
		outs = append(outs, tr)
		w = nil
		return nil
	}
	fail := func(err error) (bool, error) {
		if w != nil {
			w.abort(wpath)
		}
		for _, o := range outs {
			o.obsolete.Store(true)
			o.unref()
		}
		for _, t := range all {
			t.unref()
		}
		return false, err
	}
	var curKey []byte
	keptOld := false // an entry at or below minSnap has been kept for curKey
	for m.valid() {
		e := m.cur()
		if curKey == nil || !bytes.Equal(curKey, e.key) {
			curKey = append(curKey[:0], e.key...)
			keptOld = false
		}
		drop := false
		switch {
		case keptOld:
			drop = true // shadowed by a newer version every snapshot can see
		case e.seq <= minSnap:
			keptOld = true
			drop = e.kind == kindDel && bottom
		}
		if !drop {
			if w == nil {
				d.mu.Lock()
				wnum = d.nextNum
				d.nextNum++
				d.mu.Unlock()
				wpath = d.tablePath(wnum)
				var err error
				if w, err = newTableWriter(wpath); err != nil {
					return fail(err)
				}
			}
			if err := w.add(*e); err != nil {
				return fail(err)
			}
			// Split between user keys only, so a key's versions share a file.
			if int64(w.off)+int64(w.block.Len()) >= d.opts.TableBytes {
				m.next()
				if m.valid() && !bytes.Equal(m.cur().key, curKey) {
					if err := finishOut(); err != nil {
						return fail(err)
					}
				}
				continue
			}
		}
		m.next()
	}
	if m.errs != nil {
		return fail(m.errs)
	}
	if err := finishOut(); err != nil {
		return fail(err)
	}
	d.mu.Lock()
	remove := map[*tableRef]bool{}
	for _, t := range all {
		remove[t] = true
	}
	keep := func(files []*tableRef) []*tableRef {
		var out []*tableRef
		for _, f := range files {
			if !remove[f] {
				out = append(out, f)
			}
		}
		return out
	}
	d.levels[level] = keep(d.levels[level])
	merged := append(keep(d.levels[target]), outs...)
	sort.Slice(merged, func(i, j int) bool { return bytes.Compare(merged[i].smallest, merged[j].smallest) < 0 })
	d.levels[target] = merged
	err := d.saveManifest()
	d.stats.compactions.Add(1)
	d.mu.Unlock()
	for _, t := range all {
		t.obsolete.Store(true)
		t.unref() // the compaction's reference
		t.unref() // the version's reference
	}
	return true, err
}

// Flush writes the memtable to disk and waits for background work to settle.
func (d *DB) Flush() error {
	d.commitMu.Lock()
	defer d.commitMu.Unlock()
	d.mu.Lock()
	for d.imm != nil && d.bgErr == nil {
		d.cond.Wait()
	}
	if d.mem.sl.n > 0 && !d.closed {
		d.rotateLocked()
	}
	for d.imm != nil && d.bgErr == nil {
		d.cond.Wait()
	}
	err := d.bgErr
	d.mu.Unlock()
	return err
}

// Compact runs compactions until none is due.
func (d *DB) Compact() error {
	if err := d.Flush(); err != nil {
		return err
	}
	d.mu.Lock()
	d.mu.Unlock()
	for {
		select {
		case d.kick <- struct{}{}:
		default:
		}
		d.mu.Lock()
		due := len(d.levels[0]) >= d.opts.L0Trigger
		for l := 1; l < maxLevels-1 && !due; l++ {
			due = levelSize(d.levels[l]) > d.levelLimit(l)
		}
		d.mu.Unlock()
		if !due {
			return d.bgError()
		}
		if err := d.bgError(); err != nil {
			return err
		}
		select {
		case <-d.done:
			return ErrClosed
		default:
		}
		runtimeGosched()
	}
}

func (d *DB) bgError() error { d.mu.Lock(); defer d.mu.Unlock(); return d.bgErr }

// Stats describes the shape of the tree.
type Stats struct {
	Levels      []int // files per level
	Bytes       []int64
	Seq         uint64
	Flushes     int64
	Compactions int64
	BloomSkips  int64
}

func (d *DB) Stats() Stats {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := Stats{Seq: d.seq, Flushes: d.stats.flushes.Load(), Compactions: d.stats.compactions.Load(), BloomSkips: d.stats.bloomSkips.Load()}
	for _, l := range d.levels {
		s.Levels = append(s.Levels, len(l))
		s.Bytes = append(s.Bytes, levelSize(l))
	}
	return s
}

func (s Stats) String() string {
	var parts []string
	for i, n := range s.Levels {
		if n > 0 {
			parts = append(parts, fmt.Sprintf("L%d:%d files/%d B", i, n, s.Bytes[i]))
		}
	}
	return strings.Join(parts, " ")
}

// Close flushes the memtable and stops background work.
func (d *DB) Close() error {
	if err := d.Flush(); err != nil && !errors.Is(err, ErrClosed) {
		d.shutdown()
		return err
	}
	return d.shutdown()
}

func (d *DB) shutdown() error {
	d.commitMu.Lock()
	defer d.commitMu.Unlock()
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	close(d.done)
	d.cond.Broadcast()
	d.mu.Unlock()
	d.wg.Wait()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.wal != nil {
		d.wal.close()
	}
	d.saveManifest()
	for _, l := range d.levels {
		for _, t := range l {
			t.unref()
		}
	}
	if d.lock != nil {
		return d.lock.Close()
	}
	return nil
}

func runtimeGosched() { time.Sleep(time.Millisecond) }
