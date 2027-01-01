package cqlite

import (
	"runtime"
	"sync"
)

// maxReadAhead is the most chunks a scan loads at once.
const maxReadAhead = 32

// rowScan is one pass over a store's chunks, in order. Stored chunks that are
// not in memory are loaded a window at a time, on all processors, and dropped
// once the scan is past them. The window starts at one chunk and doubles, so a
// scan that stops early reads little it did not need.
type rowScan struct {
	s        *rowStore
	from, to int // chunks the window covers
	width    int
	cold     [maxReadAhead]bool // loaded by this scan
}

// rows returns chunk ci's rows. A scan asks for each chunk once, in order.
func (w *rowScan) rows(ci int) []rowVersion {
	s := w.s
	if ci >= w.to {
		w.fill(ci)
	}
	rows := s.at(ci).get()
	if left := s.n - ci<<rowChunkShift; len(rows) > left {
		rows = rows[:left]
	}
	return rows
}

func (w *rowScan) fill(ci int) {
	s := w.s
	w.width = max(1, min(2*w.width, maxReadAhead, 2*runtime.GOMAXPROCS(0)))
	if s.mgr != nil {
		w.width = 1 // reading ahead would spend the memory limit
	}
	w.from, w.to = ci, min(ci+w.width, s.numChunks())
	var wg sync.WaitGroup
	for i := w.from; i < w.to; i++ {
		c := s.at(i)
		w.cold[i-w.from] = c.cold()
		if i > w.from && w.cold[i-w.from] {
			wg.Add(1)
			go func() {
				defer wg.Done()
				// An unreadable chunk is reported when the scan reaches it.
				defer func() { _ = recover() }()
				c.get()
			}()
		}
	}
	wg.Wait()
}

// done says the scan is past chunk ci.
func (w *rowScan) done(ci int) { w.s.finish(w.s.at(ci), w.cold[ci-w.from]) }

// stop drops what was loaded beyond next, for a scan that ends early.
func (w *rowScan) stop(next int) {
	for ci := next; ci < w.to; ci++ {
		w.done(ci)
	}
}
