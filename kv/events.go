package kv

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
)

// subscriberBuffer is how many undelivered items a subscriber may have; a
// slower one loses the excess and can tell from Dropped.
const subscriberBuffer = 1024

// Message is a published message.
type Message struct {
	Channel string
	Pattern string // the pattern that matched, for pattern subscriptions
	Payload []byte
}

// Event is a committed change to a key.
type Event struct {
	Op  string // set, del, expired, incr, push, ...
	Key string
}

// Subscription delivers messages or events until Close.
type Subscription[T any] struct {
	C       <-chan T
	c       chan T
	dropped atomic.Int64
	close   func()
	once    sync.Once
}

// Dropped counts items lost because C was not drained fast enough.
func (s *Subscription[T]) Dropped() int64 { return s.dropped.Load() }

// Close ends the subscription and closes C.
func (s *Subscription[T]) Close() { s.once.Do(s.close) }

func (s *Subscription[T]) offer(v T) {
	select {
	case s.c <- v:
	default:
		s.dropped.Add(1)
	}
}

type channelSub struct {
	sub      *Subscription[Message]
	channels map[string]bool
	patterns []string
}

type keySub struct {
	sub     *Subscription[Event]
	pattern string
}

// KeyGuard records whether any of a set of keys changed, which is what an
// optimistic transaction (Redis WATCH) needs to know.
type KeyGuard struct {
	keys  []string
	dirty atomic.Bool
	close func()
}

// Dirty reports whether a watched key has changed.
func (g *KeyGuard) Dirty() bool { return g.dirty.Load() }

// Close stops watching.
func (g *KeyGuard) Close() { g.close() }

type events struct {
	// listeners counts everything that changes must be reported to, so that
	// a store nobody watches pays one atomic load per change.
	listeners atomic.Int64

	mu       sync.RWMutex
	closed   bool
	channels map[*channelSub]bool
	keys     map[*keySub]bool
	guards   map[string]map[*KeyGuard]bool
	waiters  map[string][]chan struct{}
}

func (e *events) changed(key, op string) {
	if e.listeners.Load() == 0 {
		return
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	for g := range e.guards[key] {
		g.dirty.Store(true)
	}
	for k := range e.keys {
		if Match(k.pattern, key) {
			k.sub.offer(Event{op, key})
		}
	}
}

// pushed wakes blocked pops of a list.
func (e *events) pushed(key string) {
	if e.listeners.Load() == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, w := range e.waiters[key] {
		close(w)
		e.listeners.Add(-1)
	}
	delete(e.waiters, key)
}

func (e *events) close() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.closed = true
	for c := range e.channels {
		close(c.sub.c)
	}
	for k := range e.keys {
		close(k.sub.c)
	}
	e.channels, e.keys, e.guards = nil, nil, nil
}

// Watch delivers changes to keys matching the glob pattern.
func (d *DB) Watch(pattern string) *Subscription[Event] {
	c := make(chan Event, subscriberBuffer)
	s := &Subscription[Event]{C: c, c: c}
	k := &keySub{s, pattern}
	e := &d.events
	s.close = func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.keys[k] {
			delete(e.keys, k)
			e.listeners.Add(-1)
			close(c)
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.keys == nil {
		e.keys = map[*keySub]bool{}
	}
	e.keys[k] = true
	e.listeners.Add(1)
	return s
}

// Guard watches keys for changes made from now on.
func (d *DB) Guard(keys ...string) *KeyGuard {
	g := &KeyGuard{keys: keys}
	e := &d.events
	g.close = func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		for _, k := range g.keys {
			if e.guards[k][g] {
				delete(e.guards[k], g)
				e.listeners.Add(-1)
				if len(e.guards[k]) == 0 {
					delete(e.guards, k)
				}
			}
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.guards == nil {
		e.guards = map[string]map[*KeyGuard]bool{}
	}
	for _, k := range keys {
		if e.guards[k] == nil {
			e.guards[k] = map[*KeyGuard]bool{}
		}
		if !e.guards[k][g] {
			e.guards[k][g] = true
			e.listeners.Add(1)
		}
	}
	return g
}

// Subscribe delivers messages published to the channels, and to channels
// matching any of the glob patterns. Messages are not stored.
func (d *DB) Subscribe(channels, patterns []string) *Subscription[Message] {
	c := make(chan Message, subscriberBuffer)
	s := &Subscription[Message]{C: c, c: c}
	sub := &channelSub{sub: s, channels: map[string]bool{}, patterns: patterns}
	for _, name := range channels {
		sub.channels[name] = true
	}
	e := &d.events
	s.close = func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.channels[sub] {
			delete(e.channels, sub)
			close(c)
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.channels == nil {
		e.channels = map[*channelSub]bool{}
	}
	e.channels[sub] = true
	return s
}

// Publish sends a message and returns how many subscriptions received it.
func (d *DB) Publish(channel string, payload []byte) int {
	e := &d.events
	e.mu.RLock()
	defer e.mu.RUnlock()
	n := 0
	for sub := range e.channels {
		if sub.channels[channel] {
			sub.sub.offer(Message{Channel: channel, Payload: payload})
			n++
		}
		for _, p := range sub.patterns {
			if Match(p, channel) {
				sub.sub.offer(Message{Channel: channel, Pattern: p, Payload: payload})
				n++
			}
		}
	}
	return n
}

// BlockingPop waits until one of the lists has an item and pops it.
func (d *DB) BlockingPop(ctx context.Context, end End, keys ...string) (string, []byte, error) {
	e := &d.events
	for {
		// Register first, so a push between the check and the wait is seen.
		wake := make(chan struct{})
		signal := make(chan struct{}, 1)
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			return "", nil, errors.New("kv: store is closed")
		}
		if e.waiters == nil {
			e.waiters = map[string][]chan struct{}{}
		}
		for _, k := range keys {
			w := make(chan struct{})
			e.waiters[k] = append(e.waiters[k], w)
			e.listeners.Add(1)
			go func() {
				select {
				case <-w:
					select {
					case signal <- struct{}{}:
					default:
					}
				case <-wake:
				}
			}()
		}
		e.mu.Unlock()
		for _, k := range keys {
			v, err := d.Pop(k, end)
			if err == nil {
				close(wake)
				return k, v, nil
			}
			if !errors.Is(err, ErrNotFound) {
				close(wake)
				return "", nil, err
			}
		}
		select {
		case <-signal:
			close(wake)
		case <-ctx.Done():
			close(wake)
			return "", nil, ctx.Err()
		case <-d.done:
			close(wake)
			return "", nil, errors.New("kv: store is closed")
		}
	}
}

// ---- glob ----

func literalPrefix(pattern string) string {
	if i := strings.IndexAny(pattern, `*?[\`); i >= 0 {
		return pattern[:i]
	}
	return pattern
}

// Match reports whether s matches a Redis-style glob: * ? [abc] [^a] [a-z]
// and \ to escape.
func Match(pattern, s string) bool {
	p, i := 0, 0
	star, mark := -1, 0
	for i < len(s) {
		if p < len(pattern) {
			switch pattern[p] {
			case '*':
				star, mark = p, i
				p++
				continue
			case '?':
				p++
				i++
				continue
			case '[':
				if next, ok := matchClass(pattern, p, s[i]); ok {
					p, i = next, i+1
					continue
				}
			case '\\':
				if p+1 < len(pattern) && pattern[p+1] == s[i] {
					p, i = p+2, i+1
					continue
				}
			default:
				if pattern[p] == s[i] {
					p++
					i++
					continue
				}
			}
		}
		if star < 0 {
			return false
		}
		mark++
		p, i = star+1, mark
	}
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}

// matchClass matches c against the class opening at pattern[p].
func matchClass(pattern string, p int, c byte) (int, bool) {
	j := p + 1
	negate := j < len(pattern) && pattern[j] == '^'
	if negate {
		j++
	}
	found := false
	for ; j < len(pattern) && pattern[j] != ']'; j++ {
		if pattern[j] == '\\' && j+1 < len(pattern) {
			j++
		}
		if j+2 < len(pattern) && pattern[j+1] == '-' && pattern[j+2] != ']' {
			found = found || c >= pattern[j] && c <= pattern[j+2]
			j += 2
			continue
		}
		found = found || c == pattern[j]
	}
	return j + 1, found != negate
}
