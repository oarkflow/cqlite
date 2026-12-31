package kv

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strconv"
)

// meta is the header of a collection key.
type meta struct {
	typ      Type
	deadline int64
	count    int64
	// head and tail bound a list: items occupy [head, tail).
	head, tail int64
}

const metaLen = 33

func (m meta) encode() []byte {
	out := make([]byte, 1, metaLen)
	out[0] = byte(m.typ)
	for _, v := range []int64{m.deadline, m.count, m.head, m.tail} {
		out = binary.BigEndian.AppendUint64(out, uint64(v))
	}
	return out
}

func decodeMeta(raw []byte) (meta, bool) {
	if len(raw) != metaLen {
		return meta{}, false
	}
	at := func(i int) int64 { return int64(binary.BigEndian.Uint64(raw[1+8*i:])) }
	return meta{typ: Type(raw[0]), deadline: at(0), count: at(1), head: at(2), tail: at(3)}, true
}

func (m meta) expired() bool { return m.deadline != 0 && m.deadline <= now() }

// meta returns the header of a live collection.
func (t *Tx) meta(key string) (meta, bool, error) {
	raw, ok, err := t.get(recordKey(nsMeta, key))
	if err != nil || !ok {
		return meta{}, false, err
	}
	m, ok := decodeMeta(raw)
	if !ok {
		return meta{}, false, errors.New("kv: corrupt collection header")
	}
	if m.expired() {
		return meta{}, false, nil
	}
	return m, true, nil
}

// open returns the header for an operation of type want. A key that does not
// exist yields an empty header and found=false.
func (t *Tx) openCollection(key string, want Type) (meta, bool, error) {
	m, ok, err := t.meta(key)
	if err != nil {
		return m, false, err
	}
	if ok {
		if m.typ != want {
			return m, false, ErrWrongType
		}
		return m, true, nil
	}
	if _, _, isString, err := t.stringRecord(key); err != nil {
		return m, false, err
	} else if isString {
		return m, false, ErrWrongType
	}
	return meta{typ: want}, false, nil
}

// writable is openCollection for a change: it also clears out an expired
// predecessor, whose elements must not reappear.
func (t *Tx) writable(key string, want Type) (meta, error) {
	m, found, err := t.openCollection(key, want)
	if err != nil || found {
		return m, err
	}
	if _, stale, err := t.get(recordKey(nsMeta, key)); err != nil {
		return m, err
	} else if stale {
		if err := t.drop(key); err != nil {
			return m, err
		}
	}
	return m, nil
}

// save records the new header, deleting the key once it is empty.
func (t *Tx) save(key string, m meta, op string) {
	if m.count <= 0 {
		t.del(recordKey(nsMeta, key))
		t.changes = append(t.changes, change{key, None, op})
		return
	}
	t.put(recordKey(nsMeta, key), m.encode())
	t.changes = append(t.changes, change{key, m.typ, op})
}

// drop removes a collection and all of its elements.
func (t *Tx) drop(key string) error {
	var elements [][]byte
	if err := t.scan(elementKey(key, nil), nil, func(k, _ []byte) bool {
		elements = append(elements, slices.Clone(k))
		return true
	}); err != nil {
		return err
	}
	for _, k := range elements {
		t.del(k)
	}
	t.del(recordKey(nsMeta, key))
	return nil
}

func elementKey(key string, sub []byte) []byte {
	out := make([]byte, 1, 1+binary.MaxVarintLen32+len(key)+len(sub))
	out[0] = nsElement
	out = binary.AppendUvarint(out, uint64(len(key)))
	out = append(out, key...)
	return append(out, sub...)
}

func (t *Tx) element(k []byte) ([]byte, bool, error) {
	raw, ok, err := t.get(k)
	if err != nil || !ok {
		return nil, false, err
	}
	v, err := t.db.open(k, raw)
	return v, err == nil, err
}

func (t *Tx) putElement(k, v []byte) { t.put(k, t.db.seal(nil, k, v)) }

// elements calls fn with the sub-key and value of every element from sub-key
// `from` on whose sub-key starts with prefix.
func (t *Tx) elements(key string, prefix, from []byte, fn func(sub, value []byte) bool) error {
	base := elementKey(key, nil)
	var failed error
	start := elementKey(key, prefix)
	if from != nil {
		start = elementKey(key, from)
	}
	err := t.scan(elementKey(key, prefix), start, func(k, raw []byte) bool {
		v, err := t.db.open(k, raw)
		if err != nil {
			failed = err
			return false
		}
		return fn(k[len(base):], v)
	})
	return errors.Join(err, failed)
}

// Len returns how many elements the collection of the given type holds.
func (t *Tx) Len(key string, typ Type) (int64, error) {
	m, _, err := t.openCollection(key, typ)
	return m.count, err
}

// ---- hashes ----

// HSet sets fields and returns how many were new.
func (t *Tx) HSet(key string, fields ...Pair) (int, error) {
	m, err := t.writable(key, Hash)
	if err != nil {
		return 0, err
	}
	added := 0
	seen := map[string]bool{}
	for _, f := range fields {
		k := elementKey(key, []byte(f.Key))
		_, exists, err := t.get(k)
		if err != nil {
			return 0, err
		}
		if !exists && !seen[f.Key] {
			added++
		}
		seen[f.Key] = true
		t.putElement(k, f.Value)
	}
	m.count += int64(added)
	t.save(key, m, "hset")
	return added, nil
}

// HGet returns a field, or ErrNotFound.
func (t *Tx) HGet(key, field string) ([]byte, error) {
	if _, found, err := t.openCollection(key, Hash); err != nil {
		return nil, err
	} else if !found {
		return nil, ErrNotFound
	}
	v, ok, err := t.element(elementKey(key, []byte(field)))
	if err == nil && !ok {
		err = ErrNotFound
	}
	return v, err
}

// HGetAll returns every field in field order.
func (t *Tx) HGetAll(key string) ([]Pair, error) {
	if _, found, err := t.openCollection(key, Hash); err != nil || !found {
		return nil, err
	}
	var out []Pair
	err := t.elements(key, nil, nil, func(sub, v []byte) bool {
		out = append(out, Pair{string(sub), slices.Clone(v)})
		return true
	})
	return out, err
}

// HDel removes fields and returns how many existed.
func (t *Tx) HDel(key string, fields ...string) (int, error) {
	return t.remove(key, Hash, fields, "hdel")
}

// HIncrBy adds delta to the integer in a field.
func (t *Tx) HIncrBy(key, field string, delta int64) (int64, error) {
	v, err := t.HGet(key, field)
	var n int64
	switch {
	case errors.Is(err, ErrNotFound):
	case err != nil:
		return 0, err
	default:
		if n, err = strconv.ParseInt(string(v), 10, 64); err != nil {
			return 0, ErrNotNumber
		}
	}
	if delta > 0 && n > math.MaxInt64-delta || delta < 0 && n < math.MinInt64-delta {
		return 0, ErrNotNumber
	}
	n += delta
	_, err = t.HSet(key, Pair{field, strconv.AppendInt(nil, n, 10)})
	return n, err
}

// remove deletes the elements of a hash or set named by their sub-keys.
func (t *Tx) remove(key string, typ Type, names []string, op string) (int, error) {
	m, found, err := t.openCollection(key, typ)
	if err != nil || !found {
		return 0, err
	}
	removed := 0
	gone := map[string]bool{}
	for _, name := range names {
		k := elementKey(key, []byte(name))
		_, exists, err := t.get(k)
		if err != nil {
			return 0, err
		}
		if exists && !gone[name] {
			gone[name] = true
			t.del(k)
			removed++
		}
	}
	if removed > 0 {
		m.count -= int64(removed)
		t.save(key, m, op)
	}
	return removed, nil
}

// ---- sets ----

// SAdd adds members and returns how many were new.
func (t *Tx) SAdd(key string, members ...string) (int, error) {
	m, err := t.writable(key, Set)
	if err != nil {
		return 0, err
	}
	added := 0
	seen := map[string]bool{}
	for _, member := range members {
		k := elementKey(key, []byte(member))
		_, exists, err := t.get(k)
		if err != nil {
			return 0, err
		}
		if !exists && !seen[member] {
			seen[member] = true
			t.putElement(k, nil)
			added++
		}
	}
	if added > 0 {
		m.count += int64(added)
		t.save(key, m, "sadd")
	}
	return added, nil
}

// SRem removes members and returns how many existed.
func (t *Tx) SRem(key string, members ...string) (int, error) {
	return t.remove(key, Set, members, "srem")
}

// SIsMember reports whether member is in the set.
func (t *Tx) SIsMember(key, member string) (bool, error) {
	if _, found, err := t.openCollection(key, Set); err != nil || !found {
		return false, err
	}
	_, ok, err := t.get(elementKey(key, []byte(member)))
	return ok, err
}

// SMembers returns the members in order.
func (t *Tx) SMembers(key string) ([]string, error) {
	if _, found, err := t.openCollection(key, Set); err != nil || !found {
		return nil, err
	}
	var out []string
	err := t.elements(key, nil, nil, func(sub, _ []byte) bool {
		out = append(out, string(sub))
		return true
	})
	return out, err
}

// SetOp combines sets.
type SetOp int

const (
	Union SetOp = iota
	Intersect
	Difference
)

// SCombine returns the union, intersection or difference of sets.
func (t *Tx) SCombine(op SetOp, keys ...string) ([]string, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	count := map[string]int{}
	for i, key := range keys {
		members, err := t.SMembers(key)
		if err != nil {
			return nil, err
		}
		for _, member := range members {
			switch {
			case op == Union:
				count[member] = 1
			case i == 0:
				count[member] = 1
			case op == Intersect && count[member] == i:
				count[member]++
			case op == Difference:
				delete(count, member)
			}
		}
	}
	want := 1
	if op == Intersect {
		want = len(keys)
	}
	var out []string
	for member, n := range count {
		if n == want {
			out = append(out, member)
		}
	}
	slices.Sort(out)
	return out, nil
}

// ---- lists ----

// End names a side of a list.
type End bool

const (
	Left  End = false
	Right End = true
)

// listSlot keeps list positions, which grow both ways from zero, in order.
func listSlot(i int64) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(i)^1<<63)
}

// Push adds values one by one to an end and returns the new length.
func (t *Tx) Push(key string, end End, values ...[]byte) (int64, error) {
	m, err := t.writable(key, List)
	if err != nil {
		return 0, err
	}
	for _, v := range values {
		var at int64
		if end == Right {
			at = m.tail
			m.tail++
		} else {
			m.head--
			at = m.head
		}
		t.putElement(elementKey(key, listSlot(at)), v)
		m.count++
	}
	if len(values) > 0 {
		t.save(key, m, "push")
	}
	return m.count, nil
}

// Pop removes and returns the value at an end, or ErrNotFound.
func (t *Tx) Pop(key string, end End) ([]byte, error) {
	m, found, err := t.openCollection(key, List)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrNotFound
	}
	at := m.head
	if end == Right {
		at = m.tail - 1
		m.tail--
	} else {
		m.head++
	}
	k := elementKey(key, listSlot(at))
	v, ok, err := t.element(k)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("kv: list element missing")
	}
	t.del(k)
	m.count--
	t.save(key, m, "pop")
	return v, nil
}

// span resolves Redis-style inclusive indexes, negative from the end, into
// [from, to) offsets.
func span(start, stop, n int64) (int64, int64) {
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	start = max(start, 0)
	stop = min(stop, n-1)
	if start > stop {
		return 0, 0
	}
	return start, stop + 1
}

// Range returns the list items from index start through stop.
func (t *Tx) Range(key string, start, stop int64) ([][]byte, error) {
	m, found, err := t.openCollection(key, List)
	if err != nil || !found {
		return nil, err
	}
	from, to := span(start, stop, m.count)
	if from >= to {
		return nil, nil
	}
	out := make([][]byte, 0, to-from)
	err = t.elements(key, nil, listSlot(m.head+from), func(_, v []byte) bool {
		out = append(out, slices.Clone(v))
		return int64(len(out)) < to-from
	})
	return out, err
}

// LSet replaces the item at index.
func (t *Tx) LSet(key string, index int64, value []byte) error {
	m, found, err := t.openCollection(key, List)
	if err != nil {
		return err
	}
	if index < 0 {
		index += m.count
	}
	if !found || index < 0 || index >= m.count {
		return ErrNotFound
	}
	t.putElement(elementKey(key, listSlot(m.head+index)), value)
	t.save(key, m, "lset")
	return nil
}

// Trim keeps only the items from index start through stop.
func (t *Tx) Trim(key string, start, stop int64) error {
	m, found, err := t.openCollection(key, List)
	if err != nil || !found {
		return err
	}
	from, to := span(start, stop, m.count)
	for i := int64(0); i < m.count; i++ {
		if i < from || i >= to {
			t.del(elementKey(key, listSlot(m.head+i)))
		}
	}
	m.head, m.tail, m.count = m.head+from, m.head+to, to-from
	t.save(key, m, "trim")
	return nil
}

// ---- sorted sets ----

// Member is a sorted-set entry.
type Member struct {
	Name  string
	Score float64
}

// A sorted set keeps two records per member: 'm'+name -> score, for lookup, and
// 's'+score+name, for order.
func zMember(name string) []byte { return append([]byte{'m'}, name...) }

func zScore(score float64, name string) []byte {
	bits := math.Float64bits(score)
	// Flip so that the bytes sort like the numbers.
	if bits&(1<<63) != 0 {
		bits = ^bits
	} else {
		bits |= 1 << 63
	}
	out := binary.BigEndian.AppendUint64([]byte{'s'}, bits)
	return append(out, name...)
}

func decodeZScore(sub []byte) Member {
	bits := binary.BigEndian.Uint64(sub[1:])
	if bits&(1<<63) != 0 {
		bits &^= 1 << 63
	} else {
		bits = ^bits
	}
	return Member{Name: string(sub[9:]), Score: math.Float64frombits(bits)}
}

func (t *Tx) score(key, name string) (float64, bool, error) {
	v, ok, err := t.element(elementKey(key, zMember(name)))
	if err != nil || !ok || len(v) != 8 {
		return 0, false, err
	}
	return math.Float64frombits(binary.BigEndian.Uint64(v)), true, nil
}

// ZAdd inserts or rescores members and returns how many were new.
func (t *Tx) ZAdd(key string, members ...Member) (int, error) {
	m, err := t.writable(key, ZSet)
	if err != nil {
		return 0, err
	}
	added := 0
	latest := map[string]float64{} // duplicates within this call
	for _, z := range members {
		if math.IsNaN(z.Score) {
			return 0, errors.New("kv: score is not a number")
		}
		if z.Score == 0 {
			z.Score = 0 // -0 and 0 are one score
		}
		old, exists := latest[z.Name]
		if !exists {
			if old, exists, err = t.score(key, z.Name); err != nil {
				return 0, err
			}
		}
		if exists {
			t.del(elementKey(key, zScore(old, z.Name)))
		} else {
			added++
		}
		latest[z.Name] = z.Score
		t.putElement(elementKey(key, zMember(z.Name)), binary.BigEndian.AppendUint64(nil, math.Float64bits(z.Score)))
		t.putElement(elementKey(key, zScore(z.Score, z.Name)), nil)
	}
	m.count += int64(added)
	if len(members) > 0 {
		t.save(key, m, "zadd")
	}
	return added, nil
}

// ZIncrBy adds delta to a member's score, which counts as 0 when absent.
func (t *Tx) ZIncrBy(key, name string, delta float64) (float64, error) {
	if _, _, err := t.openCollection(key, ZSet); err != nil {
		return 0, err
	}
	old, _, err := t.score(key, name)
	if err != nil {
		return 0, err
	}
	_, err = t.ZAdd(key, Member{name, old + delta})
	return old + delta, err
}

// ZScore returns a member's score, or ErrNotFound.
func (t *Tx) ZScore(key, name string) (float64, error) {
	if _, _, err := t.openCollection(key, ZSet); err != nil {
		return 0, err
	}
	s, ok, err := t.score(key, name)
	if err == nil && !ok {
		err = ErrNotFound
	}
	return s, err
}

// ZRem removes members and returns how many existed.
func (t *Tx) ZRem(key string, names ...string) (int, error) {
	m, found, err := t.openCollection(key, ZSet)
	if err != nil || !found {
		return 0, err
	}
	removed := 0
	gone := map[string]bool{}
	for _, name := range names {
		s, ok, err := t.score(key, name)
		if err != nil {
			return 0, err
		}
		if ok && !gone[name] {
			gone[name] = true
			t.del(elementKey(key, zMember(name)))
			t.del(elementKey(key, zScore(s, name)))
			removed++
		}
	}
	if removed > 0 {
		m.count -= int64(removed)
		t.save(key, m, "zrem")
	}
	return removed, nil
}

// ZRange returns members by rank, lowest score first, from start through stop.
// With reverse, ranks count from the highest score.
func (t *Tx) ZRange(key string, start, stop int64, reverse bool) ([]Member, error) {
	m, found, err := t.openCollection(key, ZSet)
	if err != nil || !found {
		return nil, err
	}
	from, to := span(start, stop, m.count)
	if from >= to {
		return nil, nil
	}
	if reverse {
		from, to = m.count-to, m.count-from
	}
	out := make([]Member, 0, to-from)
	var rank int64
	err = t.elements(key, []byte{'s'}, nil, func(sub, _ []byte) bool {
		if rank >= from {
			out = append(out, decodeZScore(sub))
		}
		rank++
		return rank < to
	})
	if reverse {
		slices.Reverse(out)
	}
	return out, err
}

// ZRangeByScore returns up to limit members with min <= score <= max, lowest
// first, skipping offset of them. limit < 0 means no limit.
func (t *Tx) ZRangeByScore(key string, lo, hi float64, offset, limit int) ([]Member, error) {
	if _, found, err := t.openCollection(key, ZSet); err != nil || !found {
		return nil, err
	}
	var out []Member
	if limit == 0 {
		return nil, nil
	}
	if lo == 0 {
		lo = 0
	}
	err := t.elements(key, []byte{'s'}, zScore(lo, ""), func(sub, _ []byte) bool {
		z := decodeZScore(sub)
		if z.Score > hi {
			return false
		}
		if offset > 0 {
			offset--
			return true
		}
		out = append(out, z)
		return limit < 0 || len(out) < limit
	})
	return out, err
}

// ZRank returns a member's position from the lowest score, or ErrNotFound.
func (t *Tx) ZRank(key, name string) (int64, error) {
	if _, err := t.ZScore(key, name); err != nil {
		return 0, err
	}
	var rank int64
	err := t.elements(key, []byte{'s'}, nil, func(sub, _ []byte) bool {
		if string(sub[9:]) == name {
			return false
		}
		rank++
		return true
	})
	return rank, err
}

// ---- DB forms ----

// write runs one collection change as a transaction on key.
func write[T any](d *DB, key string, fn func(*Tx) (T, error)) (out T, err error) {
	err = d.updateKeys([]string{key}, func(t *Tx) error {
		out, err = fn(t)
		return err
	})
	return out, err
}

func (d *DB) Len(key string, typ Type) (int64, error) { return d.read().Len(key, typ) }

func (d *DB) HSet(key string, fields ...Pair) (int, error) {
	return write(d, key, func(t *Tx) (int, error) { return t.HSet(key, fields...) })
}
func (d *DB) HGet(key, field string) ([]byte, error) { return d.read().HGet(key, field) }
func (d *DB) HGetAll(key string) ([]Pair, error)     { return d.read().HGetAll(key) }
func (d *DB) HDel(key string, fields ...string) (int, error) {
	return write(d, key, func(t *Tx) (int, error) { return t.HDel(key, fields...) })
}
func (d *DB) HIncrBy(key, field string, delta int64) (int64, error) {
	return write(d, key, func(t *Tx) (int64, error) { return t.HIncrBy(key, field, delta) })
}

func (d *DB) SAdd(key string, members ...string) (int, error) {
	return write(d, key, func(t *Tx) (int, error) { return t.SAdd(key, members...) })
}
func (d *DB) SRem(key string, members ...string) (int, error) {
	return write(d, key, func(t *Tx) (int, error) { return t.SRem(key, members...) })
}
func (d *DB) SIsMember(key, member string) (bool, error) { return d.read().SIsMember(key, member) }
func (d *DB) SMembers(key string) ([]string, error)      { return d.read().SMembers(key) }
func (d *DB) SCombine(op SetOp, keys ...string) ([]string, error) {
	return d.read().SCombine(op, keys...)
}

func (d *DB) Push(key string, end End, values ...[]byte) (int64, error) {
	n, err := write(d, key, func(t *Tx) (int64, error) { return t.Push(key, end, values...) })
	if err == nil {
		d.events.pushed(key)
	}
	return n, err
}
func (d *DB) Pop(key string, end End) ([]byte, error) {
	return write(d, key, func(t *Tx) ([]byte, error) { return t.Pop(key, end) })
}
func (d *DB) Range(key string, start, stop int64) ([][]byte, error) {
	return d.read().Range(key, start, stop)
}
func (d *DB) LSet(key string, index int64, value []byte) error {
	return d.updateKeys([]string{key}, func(t *Tx) error { return t.LSet(key, index, value) })
}
func (d *DB) Trim(key string, start, stop int64) error {
	return d.updateKeys([]string{key}, func(t *Tx) error { return t.Trim(key, start, stop) })
}

func (d *DB) ZAdd(key string, members ...Member) (int, error) {
	return write(d, key, func(t *Tx) (int, error) { return t.ZAdd(key, members...) })
}
func (d *DB) ZIncrBy(key, name string, delta float64) (float64, error) {
	return write(d, key, func(t *Tx) (float64, error) { return t.ZIncrBy(key, name, delta) })
}
func (d *DB) ZScore(key, name string) (float64, error) { return d.read().ZScore(key, name) }
func (d *DB) ZRank(key, name string) (int64, error)    { return d.read().ZRank(key, name) }
func (d *DB) ZRem(key string, names ...string) (int, error) {
	return write(d, key, func(t *Tx) (int, error) { return t.ZRem(key, names...) })
}
func (d *DB) ZRange(key string, start, stop int64, reverse bool) ([]Member, error) {
	return d.read().ZRange(key, start, stop, reverse)
}
func (d *DB) ZRangeByScore(key string, lo, hi float64, offset, limit int) ([]Member, error) {
	return d.read().ZRangeByScore(key, lo, hi, offset, limit)
}
