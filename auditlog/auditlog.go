// Package auditlog is an append-only, hash-chained record of who did what.
//
// Each event carries the hash of the one before it, so changing, removing or
// reordering a stored event breaks Verify. With a key the hashes are HMACs,
// which someone who can rewrite the files cannot recompute. Cutting events off
// the end leaves a valid shorter chain: keep Head somewhere else and give it to
// Verify to catch that.
//
// Merkle roots over ranges of events give compact proofs that one event is in
// a range (RFC 6962 hashing).
package auditlog

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/oarkflow/cqlite/kv"
)

// Outcomes used by the servers; any string is allowed.
const (
	Allowed = "allowed"
	Denied  = "denied"
	Failed  = "failed"
)

// ErrTampered reports a log whose stored events do not form its chain.
var ErrTampered = errors.New("auditlog: chain verification failed")

// Event is one record. Append fills Seq, Time (when zero), Prev and Hash.
type Event struct {
	Seq      uint64            `json:"seq"`
	Time     time.Time         `json:"time"`
	Actor    string            `json:"actor"`
	Action   string            `json:"action"`
	Resource string            `json:"resource,omitempty"`
	Outcome  string            `json:"outcome,omitempty"`
	Detail   map[string]string `json:"detail,omitempty"`
	Prev     []byte            `json:"prev,omitempty"`
	Hash     []byte            `json:"hash,omitempty"`
}

// Options configure a log.
type Options struct {
	Key  []byte // HMAC key; without one plain SHA-256 is used
	Sync kv.Sync
}

// Log is an audit log in a directory of its own.
type Log struct {
	db  *kv.DB
	key []byte

	mu   sync.Mutex // the chain is one sequence
	seq  uint64
	head []byte
}

const headKey = "head"

func eventKey(seq uint64) string { return "e" + string(binary.BigEndian.AppendUint64(nil, seq)) }

// Open opens or creates a log.
func Open(dir string, opts Options) (*Log, error) {
	db, err := kv.Open(dir, kv.Options{Sync: opts.Sync})
	if err != nil {
		return nil, err
	}
	l := &Log{db: db, key: slices.Clone(opts.Key)}
	raw, err := db.Get(headKey)
	switch {
	case errors.Is(err, kv.ErrNotFound):
	case err == nil && len(raw) == 8+sha256.Size:
		l.seq, l.head = binary.BigEndian.Uint64(raw), slices.Clone(raw[8:])
	default:
		db.Close()
		return nil, errors.Join(ErrTampered, err)
	}
	return l, nil
}

// Close closes the log.
func (l *Log) Close() error { return l.db.Close() }

func (l *Log) newHash() hash.Hash {
	if len(l.key) > 0 {
		return hmac.New(sha256.New, l.key)
	}
	return sha256.New()
}

// digest hashes an event, its previous hash included and its own excluded.
func (l *Log) digest(e Event) ([]byte, error) {
	e.Hash = nil
	raw, err := json.Marshal(e)
	if err != nil {
		return nil, err
	}
	h := l.newHash()
	h.Write(raw)
	return h.Sum(nil), nil
}

// Append adds an event and returns it as stored. The event and the new head
// are written together.
func (l *Log) Append(e Event) (Event, error) {
	if e.Actor == "" || e.Action == "" {
		return Event{}, errors.New("auditlog: an event needs an actor and an action")
	}
	if e.Time.IsZero() {
		e.Time = time.Now()
	}
	e.Time = e.Time.UTC().Round(0)
	l.mu.Lock()
	defer l.mu.Unlock()
	e.Seq, e.Prev = l.seq+1, l.head
	sum, err := l.digest(e)
	if err != nil {
		return Event{}, err
	}
	e.Hash = sum
	raw, err := json.Marshal(e)
	if err != nil {
		return Event{}, err
	}
	err = l.db.SetMany([]kv.Pair{
		{Key: eventKey(e.Seq), Value: raw},
		{Key: headKey, Value: append(binary.BigEndian.AppendUint64(nil, e.Seq), sum...)},
	})
	if err != nil {
		return Event{}, err
	}
	l.seq, l.head = e.Seq, sum
	return e, nil
}

// Head returns the number and hash of the last event.
func (l *Log) Head() (uint64, []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.seq, slices.Clone(l.head)
}

// Get returns one event.
func (l *Log) Get(seq uint64) (Event, error) {
	raw, err := l.db.Get(eventKey(seq))
	if err != nil {
		return Event{}, err
	}
	var e Event
	if err := json.Unmarshal(raw, &e); err != nil {
		return Event{}, ErrTampered
	}
	return e, nil
}

// Verify checks every event. anchorSeq and anchor, if given from an earlier
// Head, must still be part of the chain.
func (l *Log) Verify(anchorSeq uint64, anchor []byte) error {
	seq, head := l.Head()
	if anchorSeq > seq {
		return fmt.Errorf("%w: event %d is gone, the log ends at %d", ErrTampered, anchorSeq, seq)
	}
	var prev []byte
	for i := uint64(1); i <= seq; i++ {
		e, err := l.Get(i)
		if err != nil {
			return fmt.Errorf("%w: event %d: %v", ErrTampered, i, err)
		}
		sum, err := l.digest(e)
		if err != nil || e.Seq != i || !hmac.Equal(e.Prev, prev) || !hmac.Equal(e.Hash, sum) {
			return fmt.Errorf("%w: event %d", ErrTampered, i)
		}
		if i == anchorSeq && !hmac.Equal(sum, anchor) {
			return fmt.Errorf("%w: event %d differs from the anchor", ErrTampered, i)
		}
		prev = sum
	}
	if !hmac.Equal(prev, head) {
		return fmt.Errorf("%w: head", ErrTampered)
	}
	return nil
}

// Filter selects events; empty fields match anything.
type Filter struct {
	Actor, Action, Outcome string
	ResourcePrefix         string
	Since, Until           time.Time
	Limit                  int // default 100
}

// Query returns matching events, newest first.
func (l *Log) Query(f Filter) ([]Event, error) {
	if f.Limit <= 0 {
		f.Limit = 100
	}
	seq, _ := l.Head()
	var out []Event
	for i := seq; i > 0 && len(out) < f.Limit; i-- {
		e, err := l.Get(i)
		if err != nil {
			return nil, err
		}
		if !f.Since.IsZero() && e.Time.Before(f.Since) {
			break
		}
		if (f.Actor == "" || e.Actor == f.Actor) && (f.Action == "" || e.Action == f.Action) &&
			(f.Outcome == "" || e.Outcome == f.Outcome) && strings.HasPrefix(e.Resource, f.ResourcePrefix) &&
			(f.Until.IsZero() || !e.Time.After(f.Until)) {
			out = append(out, e)
		}
	}
	return out, nil
}

// ---- Merkle proofs ----

func leafHash(data []byte) []byte {
	s := sha256.Sum256(append([]byte{0}, data...))
	return s[:]
}

func nodeHash(a, b []byte) []byte {
	h := sha256.New()
	h.Write([]byte{1})
	h.Write(a)
	h.Write(b)
	return h.Sum(nil)
}

// split is the largest power of two below n.
func split(n int) int {
	k := 1
	for k*2 < n {
		k *= 2
	}
	return k
}

func root(leaves [][]byte) []byte {
	if len(leaves) == 1 {
		return leaves[0]
	}
	k := split(len(leaves))
	return nodeHash(root(leaves[:k]), root(leaves[k:]))
}

func path(leaves [][]byte, i int) [][]byte {
	if len(leaves) == 1 {
		return nil
	}
	k := split(len(leaves))
	if i < k {
		return append(path(leaves[:k], i), root(leaves[k:]))
	}
	return append(path(leaves[k:], i-k), root(leaves[:k]))
}

func (l *Log) leaves(from, to uint64) ([][]byte, error) {
	seq, _ := l.Head()
	if from < 1 || to < from || to > seq || to-from >= 1<<20 {
		return nil, fmt.Errorf("auditlog: bad range %d-%d of %d", from, to, seq)
	}
	leaves := make([][]byte, 0, to-from+1)
	for i := from; i <= to; i++ {
		e, err := l.Get(i)
		if err != nil {
			return nil, err
		}
		leaves = append(leaves, leafHash(e.Hash))
	}
	return leaves, nil
}

// Root returns the Merkle root of events from through to.
func (l *Log) Root(from, to uint64) ([]byte, error) {
	leaves, err := l.leaves(from, to)
	if err != nil {
		return nil, err
	}
	return root(leaves), nil
}

// Proof shows that one event's hash is under the root of a range.
type Proof struct {
	Index int      `json:"index"` // position within the range
	Size  int      `json:"size"`  // events in the range
	Path  [][]byte `json:"path"`  // sibling hashes, leaf upwards
}

// Prove returns the inclusion proof of event seq in from through to.
func (l *Log) Prove(seq, from, to uint64) (Proof, error) {
	leaves, err := l.leaves(from, to)
	if err != nil {
		return Proof{}, err
	}
	if seq < from || seq > to {
		return Proof{}, errors.New("auditlog: event is outside the range")
	}
	i := int(seq - from)
	return Proof{Index: i, Size: len(leaves), Path: path(leaves, i)}, nil
}

// VerifyProof reports whether the event hash is at the proof's position under
// root. It needs no access to the log.
func VerifyProof(eventHash []byte, p Proof, want []byte) bool {
	if p.Index < 0 || p.Index >= p.Size {
		return false
	}
	// RFC 9162, section 2.1.3.2.
	fn, sn := p.Index, p.Size-1
	got := leafHash(eventHash)
	for _, sibling := range p.Path {
		if sn == 0 {
			return false
		}
		if fn&1 == 1 || fn == sn {
			got = nodeHash(sibling, got)
			for fn&1 == 0 && fn != 0 {
				fn >>= 1
				sn >>= 1
			}
		} else {
			got = nodeHash(got, sibling)
		}
		fn >>= 1
		sn >>= 1
	}
	return sn == 0 && hmac.Equal(got, want)
}
