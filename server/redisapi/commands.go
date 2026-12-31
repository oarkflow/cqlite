package redisapi

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/kv"
)

// redisError is an error reply a command chose, sent as written.
type redisError string

func (e redisError) Error() string { return string(e) }

const (
	errSyntax = redisError("ERR syntax error")
	errInt    = redisError("ERR value is not an integer or out of range")
	errFloat  = redisError("ERR value is not a valid float")
)

// command is either a data command, run against a transaction so that MULTI
// can queue it, or a direct one that talks to the connection.
type command struct {
	min, max int // argument count; max -1 is unbounded
	write    bool
	run      func(t *kv.Tx, a [][]byte) (any, error)
	direct   func(c *client, a [][]byte) any
}

func num(b []byte) (int64, error) {
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return 0, errInt
	}
	return n, nil
}

func score(b []byte) (float64, error) {
	f, err := strconv.ParseFloat(string(b), 64)
	if err != nil || math.IsNaN(f) {
		return 0, errFloat
	}
	return f, nil
}

// duration turns n units into a positive TTL.
func duration(b []byte, unit time.Duration) (time.Duration, error) {
	n, err := num(b)
	if err != nil {
		return 0, err
	}
	if n <= 0 || n > int64(math.MaxInt64/unit) {
		return 0, redisError("ERR invalid expire time")
	}
	return time.Duration(n) * unit, nil
}

// found maps ErrNotFound to a nil reply.
func found(v []byte, err error) (any, error) {
	if errors.Is(err, kv.ErrNotFound) {
		return nilBulk{}, nil
	}
	if err != nil {
		return nil, err
	}
	if v == nil {
		v = []byte{}
	}
	return v, nil
}

func reply[T any](v T, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	return v, nil
}

func cmdSet(t *kv.Tx, a [][]byte) (any, error) {
	var o kv.SetOptions
	get := false
	for i := 2; i < len(a); i++ {
		switch opt := strings.ToUpper(string(a[i])); opt {
		case "NX":
			o.NX = true
		case "XX":
			o.XX = true
		case "KEEPTTL":
			o.KeepTTL = true
		case "GET":
			get = true
		case "EX", "PX":
			if i+1 >= len(a) {
				return nil, errSyntax
			}
			unit := time.Second
			if opt == "PX" {
				unit = time.Millisecond
			}
			ttl, err := duration(a[i+1], unit)
			if err != nil {
				return nil, err
			}
			o.TTL = ttl
			i++
		default:
			return nil, errSyntax
		}
	}
	if o.NX && o.XX || o.KeepTTL && o.TTL != 0 {
		return nil, errSyntax
	}
	var old any = nilBulk{}
	if get {
		v, err := found(t.Get(string(a[0])))
		if err != nil {
			return nil, err
		}
		old = v
	}
	done, err := t.SetWith(string(a[0]), a[1], o)
	switch {
	case err != nil:
		return nil, err
	case get:
		return old, nil
	case !done:
		return nilBulk{}, nil
	}
	return ok, nil
}

func setWithTTL(unit time.Duration) func(*kv.Tx, [][]byte) (any, error) {
	return func(t *kv.Tx, a [][]byte) (any, error) {
		ttl, err := duration(a[1], unit)
		if err != nil {
			return nil, err
		}
		_, err = t.SetWith(string(a[0]), a[2], kv.SetOptions{TTL: ttl})
		return reply(ok, err)
	}
}

// incr applies sign times the argument, or times one.
func incr(sign int64, fromArg bool) func(*kv.Tx, [][]byte) (any, error) {
	return func(t *kv.Tx, a [][]byte) (any, error) {
		delta := int64(1)
		if fromArg {
			n, err := num(a[1])
			if err != nil {
				return nil, err
			}
			if sign < 0 && n == math.MinInt64 {
				return nil, errInt
			}
			delta = n
		}
		return reply(t.IncrBy(string(a[0]), sign*delta))
	}
}

func expire(unit time.Duration) func(*kv.Tx, [][]byte) (any, error) {
	return func(t *kv.Tx, a [][]byte) (any, error) {
		n, err := num(a[1])
		if err != nil {
			return nil, err
		}
		if n <= 0 { // already past: the key goes now
			return reply(t.Delete(string(a[0])))
		}
		ttl, err := duration(a[1], unit)
		if err != nil {
			return nil, err
		}
		return reply(t.Expire(string(a[0]), ttl))
	}
}

func ttl(unit time.Duration) func(*kv.Tx, [][]byte) (any, error) {
	return func(t *kv.Tx, a [][]byte) (any, error) {
		left, err := t.TTL(string(a[0]))
		switch {
		case errors.Is(err, kv.ErrNotFound):
			return -2, nil
		case err != nil:
			return nil, err
		case left == 0:
			return -1, nil
		}
		return int64((left + unit/2) / unit), nil
	}
}

func members(list []kv.Member, withScores bool) any {
	out := []any{}
	for _, m := range list {
		out = append(out, m.Name)
		if withScores {
			out = append(out, double(m.Score))
		}
	}
	return out
}

func zrange(reverse bool) func(*kv.Tx, [][]byte) (any, error) {
	return func(t *kv.Tx, a [][]byte) (any, error) {
		start, err := num(a[1])
		if err != nil {
			return nil, err
		}
		stop, err := num(a[2])
		if err != nil {
			return nil, err
		}
		rev, withScores := reverse, false
		for _, opt := range a[3:] {
			switch strings.ToUpper(string(opt)) {
			case "WITHSCORES":
				withScores = true
			case "REV":
				rev = true
			default:
				return nil, errSyntax
			}
		}
		list, err := t.ZRange(string(a[0]), start, stop, rev)
		if err != nil {
			return nil, err
		}
		return members(list, withScores), nil
	}
}

// bound parses a ZRANGEBYSCORE limit; a leading "(" excludes the value.
func bound(b []byte, toward float64) (float64, error) {
	exclusive := len(b) > 0 && b[0] == '('
	if exclusive {
		b = b[1:]
	}
	f, err := score(b)
	if err != nil {
		return 0, err
	}
	if exclusive {
		f = math.Nextafter(f, toward)
	}
	return f, nil
}

func cmdZRangeByScore(t *kv.Tx, a [][]byte) (any, error) {
	lo, err := bound(a[1], math.Inf(1))
	if err != nil {
		return nil, err
	}
	hi, err := bound(a[2], math.Inf(-1))
	if err != nil {
		return nil, err
	}
	withScores, offset, limit := false, int64(0), int64(-1)
	for i := 3; i < len(a); i++ {
		switch strings.ToUpper(string(a[i])) {
		case "WITHSCORES":
			withScores = true
		case "LIMIT":
			if i+2 >= len(a) {
				return nil, errSyntax
			}
			if offset, err = num(a[i+1]); err != nil {
				return nil, err
			}
			if limit, err = num(a[i+2]); err != nil {
				return nil, err
			}
			i += 2
		default:
			return nil, errSyntax
		}
	}
	list, err := t.ZRangeByScore(string(a[0]), lo, hi, int(offset), int(limit))
	if err != nil {
		return nil, err
	}
	return members(list, withScores), nil
}

func push(end kv.End) func(*kv.Tx, [][]byte) (any, error) {
	return func(t *kv.Tx, a [][]byte) (any, error) {
		return reply(t.Push(string(a[0]), end, a[1:]...))
	}
}

func pop(end kv.End) func(*kv.Tx, [][]byte) (any, error) {
	return func(t *kv.Tx, a [][]byte) (any, error) {
		return found(t.Pop(string(a[0]), end))
	}
}

func combine(op kv.SetOp) func(*kv.Tx, [][]byte) (any, error) {
	return func(t *kv.Tx, a [][]byte) (any, error) {
		out, err := t.SCombine(op, strs(a)...)
		if out == nil {
			out = []string{}
		}
		return reply(out, err)
	}
}

func hashFields(pick func(kv.Pair) []any) func(*kv.Tx, [][]byte) (any, error) {
	return func(t *kv.Tx, a [][]byte) (any, error) {
		pairs, err := t.HGetAll(string(a[0]))
		if err != nil {
			return nil, err
		}
		out := []any{}
		for _, p := range pairs {
			out = append(out, pick(p)...)
		}
		return out, nil
	}
}

func r(min, max int, run func(*kv.Tx, [][]byte) (any, error)) command {
	return command{min: min, max: max, run: run}
}

func w(min, max int, run func(*kv.Tx, [][]byte) (any, error)) command {
	return command{min: min, max: max, run: run, write: true}
}

var commands map[string]command

func init() {
	commands = map[string]command{
		"PING": r(0, 1, func(_ *kv.Tx, a [][]byte) (any, error) {
			if len(a) == 1 {
				return a[0], nil
			}
			return simple("PONG"), nil
		}),
		"ECHO":    r(1, 1, func(_ *kv.Tx, a [][]byte) (any, error) { return a[0], nil }),
		"COMMAND": r(0, -1, func(_ *kv.Tx, _ [][]byte) (any, error) { return []any{}, nil }),
		"SELECT": r(1, 1, func(_ *kv.Tx, a [][]byte) (any, error) {
			if string(a[0]) != "0" {
				return nil, redisError("ERR DB index is out of range")
			}
			return ok, nil
		}),

		"GET":    r(1, 1, func(t *kv.Tx, a [][]byte) (any, error) { return found(t.Get(string(a[0]))) }),
		"SET":    w(2, -1, cmdSet),
		"SETEX":  w(3, 3, setWithTTL(time.Second)),
		"PSETEX": w(3, 3, setWithTTL(time.Millisecond)),
		"SETNX": w(2, 2, func(t *kv.Tx, a [][]byte) (any, error) {
			return reply(t.SetWith(string(a[0]), a[1], kv.SetOptions{NX: true}))
		}),
		"GETSET": w(2, 2, func(t *kv.Tx, a [][]byte) (any, error) {
			old, err := found(t.Get(string(a[0])))
			if err != nil {
				return nil, err
			}
			return reply(old, t.Set(string(a[0]), a[1]))
		}),
		"GETDEL": w(1, 1, func(t *kv.Tx, a [][]byte) (any, error) {
			old, err := found(t.Get(string(a[0])))
			if err != nil {
				return nil, err
			}
			_, err = t.Delete(string(a[0]))
			return reply(old, err)
		}),
		"MGET": r(1, -1, func(t *kv.Tx, a [][]byte) (any, error) {
			out := make([]any, len(a))
			for i, k := range a {
				v, err := t.Get(string(k))
				switch {
				case errors.Is(err, kv.ErrNotFound), errors.Is(err, kv.ErrWrongType):
					out[i] = nilBulk{}
				case err != nil:
					return nil, err
				default:
					out[i] = v
				}
			}
			return out, nil
		}),
		"MSET": w(2, -1, func(t *kv.Tx, a [][]byte) (any, error) {
			if len(a)%2 != 0 {
				return nil, redisError("ERR wrong number of arguments for MSET")
			}
			for i := 0; i < len(a); i += 2 {
				if err := t.Set(string(a[i]), a[i+1]); err != nil {
					return nil, err
				}
			}
			return ok, nil
		}),
		"INCR":   w(1, 1, incr(1, false)),
		"DECR":   w(1, 1, incr(-1, false)),
		"INCRBY": w(2, 2, incr(1, true)),
		"DECRBY": w(2, 2, incr(-1, true)),
		"APPEND": w(2, 2, func(t *kv.Tx, a [][]byte) (any, error) { return reply(t.Append(string(a[0]), a[1])) }),
		"STRLEN": r(1, 1, func(t *kv.Tx, a [][]byte) (any, error) {
			v, err := t.Get(string(a[0]))
			if errors.Is(err, kv.ErrNotFound) {
				return 0, nil
			}
			return reply(len(v), err)
		}),

		"DEL": w(1, -1, func(t *kv.Tx, a [][]byte) (any, error) {
			n := 0
			for _, k := range a {
				done, err := t.Delete(string(k))
				if err != nil {
					return nil, err
				}
				if done {
					n++
				}
			}
			return n, nil
		}),
		"EXISTS": r(1, -1, func(t *kv.Tx, a [][]byte) (any, error) {
			n := 0
			for _, k := range a {
				typ, err := t.Type(string(k))
				if err != nil {
					return nil, err
				}
				if typ != kv.None {
					n++
				}
			}
			return n, nil
		}),
		"TYPE": r(1, 1, func(t *kv.Tx, a [][]byte) (any, error) {
			typ, err := t.Type(string(a[0]))
			return reply(simple(typ.String()), err)
		}),
		"EXPIRE":  w(2, 2, expire(time.Second)),
		"PEXPIRE": w(2, 2, expire(time.Millisecond)),
		"TTL":     r(1, 1, ttl(time.Second)),
		"PTTL":    r(1, 1, ttl(time.Millisecond)),
		"PERSIST": w(1, 1, func(t *kv.Tx, a [][]byte) (any, error) {
			left, err := t.TTL(string(a[0]))
			if errors.Is(err, kv.ErrNotFound) || err == nil && left == 0 {
				return 0, nil
			}
			if err != nil {
				return nil, err
			}
			return reply(t.Expire(string(a[0]), 0))
		}),

		"HSET": w(3, -1, func(t *kv.Tx, a [][]byte) (any, error) {
			if len(a)%2 != 1 {
				return nil, redisError("ERR wrong number of arguments for HSET")
			}
			var fields []kv.Pair
			for i := 1; i < len(a); i += 2 {
				fields = append(fields, kv.Pair{Key: string(a[i]), Value: a[i+1]})
			}
			return reply(t.HSet(string(a[0]), fields...))
		}),
		"HGET": r(2, 2, func(t *kv.Tx, a [][]byte) (any, error) { return found(t.HGet(string(a[0]), string(a[1]))) }),
		"HMGET": r(2, -1, func(t *kv.Tx, a [][]byte) (any, error) {
			var out []any
			for _, f := range a[1:] {
				v, err := found(t.HGet(string(a[0]), string(f)))
				if err != nil {
					return nil, err
				}
				out = append(out, v)
			}
			return out, nil
		}),
		"HGETALL": r(1, 1, func(t *kv.Tx, a [][]byte) (any, error) {
			v, err := hashFields(func(p kv.Pair) []any { return []any{p.Key, p.Value} })(t, a)
			if err != nil {
				return nil, err
			}
			return mapReply(v.([]any)), nil
		}),
		"HKEYS": r(1, 1, hashFields(func(p kv.Pair) []any { return []any{p.Key} })),
		"HVALS": r(1, 1, hashFields(func(p kv.Pair) []any { return []any{p.Value} })),
		"HDEL":  w(2, -1, func(t *kv.Tx, a [][]byte) (any, error) { return reply(t.HDel(string(a[0]), strs(a[1:])...)) }),
		"HLEN":  r(1, 1, func(t *kv.Tx, a [][]byte) (any, error) { return reply(t.Len(string(a[0]), kv.Hash)) }),
		"HEXISTS": r(2, 2, func(t *kv.Tx, a [][]byte) (any, error) {
			_, err := t.HGet(string(a[0]), string(a[1]))
			if errors.Is(err, kv.ErrNotFound) {
				return false, nil
			}
			return reply(true, err)
		}),
		"HINCRBY": w(3, 3, func(t *kv.Tx, a [][]byte) (any, error) {
			n, err := num(a[2])
			if err != nil {
				return nil, err
			}
			return reply(t.HIncrBy(string(a[0]), string(a[1]), n))
		}),

		"SADD":      w(2, -1, func(t *kv.Tx, a [][]byte) (any, error) { return reply(t.SAdd(string(a[0]), strs(a[1:])...)) }),
		"SREM":      w(2, -1, func(t *kv.Tx, a [][]byte) (any, error) { return reply(t.SRem(string(a[0]), strs(a[1:])...)) }),
		"SMEMBERS":  r(1, 1, combine(kv.Union)),
		"SUNION":    r(1, -1, combine(kv.Union)),
		"SINTER":    r(1, -1, combine(kv.Intersect)),
		"SDIFF":     r(1, -1, combine(kv.Difference)),
		"SCARD":     r(1, 1, func(t *kv.Tx, a [][]byte) (any, error) { return reply(t.Len(string(a[0]), kv.Set)) }),
		"SISMEMBER": r(2, 2, func(t *kv.Tx, a [][]byte) (any, error) { return reply(t.SIsMember(string(a[0]), string(a[1]))) }),

		"LPUSH": w(2, -1, push(kv.Left)),
		"RPUSH": w(2, -1, push(kv.Right)),
		"LPOP":  w(1, 1, pop(kv.Left)),
		"RPOP":  w(1, 1, pop(kv.Right)),
		"LLEN":  r(1, 1, func(t *kv.Tx, a [][]byte) (any, error) { return reply(t.Len(string(a[0]), kv.List)) }),
		"LRANGE": r(3, 3, func(t *kv.Tx, a [][]byte) (any, error) {
			start, err := num(a[1])
			if err != nil {
				return nil, err
			}
			stop, err := num(a[2])
			if err != nil {
				return nil, err
			}
			out, err := t.Range(string(a[0]), start, stop)
			if out == nil {
				out = [][]byte{}
			}
			return reply(out, err)
		}),
		"LINDEX": r(2, 2, func(t *kv.Tx, a [][]byte) (any, error) {
			i, err := num(a[1])
			if err != nil {
				return nil, err
			}
			out, err := t.Range(string(a[0]), i, i)
			if err != nil || len(out) == 0 {
				return reply(nilBulk{}, err)
			}
			return out[0], nil
		}),
		"LSET": w(3, 3, func(t *kv.Tx, a [][]byte) (any, error) {
			i, err := num(a[1])
			if err != nil {
				return nil, err
			}
			err = t.LSet(string(a[0]), i, a[2])
			if errors.Is(err, kv.ErrNotFound) {
				return nil, redisError("ERR index out of range")
			}
			return reply(ok, err)
		}),
		"LTRIM": w(3, 3, func(t *kv.Tx, a [][]byte) (any, error) {
			start, err := num(a[1])
			if err != nil {
				return nil, err
			}
			stop, err := num(a[2])
			if err != nil {
				return nil, err
			}
			return reply(ok, t.Trim(string(a[0]), start, stop))
		}),

		"ZADD": w(3, -1, func(t *kv.Tx, a [][]byte) (any, error) {
			if len(a)%2 != 1 {
				return nil, errSyntax
			}
			var list []kv.Member
			for i := 1; i < len(a); i += 2 {
				s, err := score(a[i])
				if err != nil {
					return nil, err
				}
				list = append(list, kv.Member{Name: string(a[i+1]), Score: s})
			}
			return reply(t.ZAdd(string(a[0]), list...))
		}),
		"ZSCORE": r(2, 2, func(t *kv.Tx, a [][]byte) (any, error) {
			s, err := t.ZScore(string(a[0]), string(a[1]))
			if errors.Is(err, kv.ErrNotFound) {
				return nilBulk{}, nil
			}
			return reply(double(s), err)
		}),
		"ZRANK": r(2, 2, func(t *kv.Tx, a [][]byte) (any, error) {
			n, err := t.ZRank(string(a[0]), string(a[1]))
			if errors.Is(err, kv.ErrNotFound) {
				return nilBulk{}, nil
			}
			return reply(n, err)
		}),
		"ZINCRBY": w(3, 3, func(t *kv.Tx, a [][]byte) (any, error) {
			delta, err := score(a[1])
			if err != nil {
				return nil, err
			}
			s, err := t.ZIncrBy(string(a[0]), string(a[2]), delta)
			return reply(double(s), err)
		}),
		"ZREM":          w(2, -1, func(t *kv.Tx, a [][]byte) (any, error) { return reply(t.ZRem(string(a[0]), strs(a[1:])...)) }),
		"ZCARD":         r(1, 1, func(t *kv.Tx, a [][]byte) (any, error) { return reply(t.Len(string(a[0]), kv.ZSet)) }),
		"ZRANGE":        r(3, 5, zrange(false)),
		"ZREVRANGE":     r(3, 4, zrange(true)),
		"ZRANGEBYSCORE": r(3, -1, cmdZRangeByScore),

		"JSON.GET": r(1, 2, func(t *kv.Tx, a [][]byte) (any, error) { return found(t.JSONGet(string(a[0]), path(a))) }),
		"JSON.SET": w(3, 3, func(t *kv.Tx, a [][]byte) (any, error) {
			return reply(ok, t.JSONSet(string(a[0]), string(a[1]), a[2]))
		}),
		"JSON.DEL": w(1, 2, func(t *kv.Tx, a [][]byte) (any, error) { return reply(t.JSONDelete(string(a[0]), path(a))) }),

		// Direct commands: not allowed inside MULTI.
		"KEYS": {min: 1, max: 1, direct: func(c *client, a [][]byte) any {
			keys, err := c.s.db.Keys(string(a[0]), "", 0)
			if err != nil {
				return replyError(err)
			}
			if keys == nil {
				keys = []string{}
			}
			return keys
		}},
		"SCAN": {min: 1, max: 5, direct: cmdScan},
		"DBSIZE": {direct: func(c *client, _ [][]byte) any {
			n, err := c.s.db.Count()
			if err != nil {
				return replyError(err)
			}
			return n
		}},
		"FLUSHDB":      {max: 1, direct: cmdFlush},
		"FLUSHALL":     {max: 1, direct: cmdFlush},
		"BLPOP":        {min: 2, max: -1, direct: blockingPop(kv.Left)},
		"BRPOP":        {min: 2, max: -1, direct: blockingPop(kv.Right)},
		"PUBLISH":      {min: 2, max: 2, direct: func(c *client, a [][]byte) any { return c.s.db.Publish(string(a[0]), a[1]) }},
		"SUBSCRIBE":    {min: 1, max: -1, direct: func(c *client, a [][]byte) any { return c.subscribe(a, false) }},
		"PSUBSCRIBE":   {min: 1, max: -1, direct: func(c *client, a [][]byte) any { return c.subscribe(a, true) }},
		"UNSUBSCRIBE":  {max: -1, direct: func(c *client, a [][]byte) any { return c.unsubscribe(a, false) }},
		"PUNSUBSCRIBE": {max: -1, direct: func(c *client, a [][]byte) any { return c.unsubscribe(a, true) }},
		"CLIENT": {min: 1, max: -1, direct: func(c *client, a [][]byte) any {
			switch strings.ToUpper(string(a[0])) {
			case "SETNAME":
				if len(a) == 2 {
					c.name = string(a[1])
				}
				return ok
			case "GETNAME":
				return c.name
			case "ID":
				return c.id
			}
			return ok
		}},
		"INFO": {max: -1, direct: func(c *client, _ [][]byte) any {
			return "# Server\r\nredis_version:7.0.0\r\nserver_name:cqlite\r\n"
		}},
	}
}

// path is the optional second argument of a JSON command.
func path(a [][]byte) string {
	if len(a) > 1 {
		return string(a[1])
	}
	return "$"
}

func cmdFlush(c *client, _ [][]byte) any {
	if err := c.s.db.Clear(); err != nil {
		return replyError(err)
	}
	return ok
}

// maxCursors bounds the unfinished SCANs one connection may hold.
const maxCursors = 1024

func cmdScan(c *client, a [][]byte) any {
	cursor, err := strconv.ParseUint(string(a[0]), 10, 64)
	if err != nil {
		return errReply("ERR invalid cursor")
	}
	after := ""
	if cursor != 0 {
		var known bool
		if after, known = c.cursors[cursor]; !known {
			return errReply("ERR invalid cursor")
		}
		delete(c.cursors, cursor)
	}
	pattern, count := "*", int64(10)
	for i := 1; i < len(a); i += 2 {
		if i+1 >= len(a) {
			return replyError(errSyntax)
		}
		switch strings.ToUpper(string(a[i])) {
		case "MATCH":
			pattern = string(a[i+1])
		case "COUNT":
			if count, err = num(a[i+1]); err != nil || count < 1 {
				return replyError(errSyntax)
			}
		default:
			return replyError(errSyntax)
		}
	}
	keys, err := c.s.db.Keys(pattern, after, int(min(count, 10000)))
	if err != nil {
		return replyError(err)
	}
	next := uint64(0)
	if int64(len(keys)) == min(count, 10000) {
		if len(c.cursors) >= maxCursors {
			clear(c.cursors)
		}
		c.nextCursor++
		next = c.nextCursor
		c.cursors[next] = keys[len(keys)-1]
	}
	if keys == nil {
		keys = []string{}
	}
	return []any{strconv.FormatUint(next, 10), keys}
}

func blockingPop(end kv.End) func(*client, [][]byte) any {
	return func(c *client, a [][]byte) any {
		seconds, err := score(a[len(a)-1])
		if err != nil || seconds < 0 || seconds > 1e9 {
			return errReply("ERR timeout is not a float or out of range")
		}
		// Anything already queued must reach the client before we block.
		c.out.Lock()
		c.w.Flush()
		c.out.Unlock()
		ctx := context.Background()
		if seconds > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, time.Duration(seconds*float64(time.Second)))
			defer cancel()
		}
		key, v, err := c.s.db.BlockingPop(ctx, end, strs(a[:len(a)-1])...)
		if errors.Is(err, context.DeadlineExceeded) {
			return nilArray{}
		}
		if err != nil {
			return replyError(err)
		}
		return []any{key, v}
	}
}

// ---- pub/sub ----

// resubscribe replaces the store subscription with the current channel list and
// forwards its messages.
func (c *client) resubscribe() {
	if c.sub != nil {
		c.sub.Close()
		c.sub = nil
	}
	if len(c.channels)+len(c.patterns) == 0 {
		return
	}
	keys := func(m map[string]bool) []string {
		var out []string
		for k := range m {
			out = append(out, k)
		}
		return out
	}
	sub := c.s.db.Subscribe(keys(c.channels), keys(c.patterns))
	c.sub = sub
	go func() {
		for m := range sub.C {
			if m.Pattern != "" {
				c.send(pushReply{"pmessage", m.Pattern, m.Channel, m.Payload})
			} else {
				c.send(pushReply{"message", m.Channel, m.Payload})
			}
		}
	}()
}

func (c *client) subscribe(a [][]byte, pattern bool) any {
	set, kind := c.channels, "subscribe"
	if pattern {
		set, kind = c.patterns, "psubscribe"
	}
	var replies []any
	for _, name := range a {
		set[string(name)] = true
		replies = append(replies, pushReply{kind, name, len(c.channels) + len(c.patterns)})
	}
	c.resubscribe()
	for _, rep := range replies {
		c.send(rep)
	}
	return noReply{}
}

func (c *client) unsubscribe(a [][]byte, pattern bool) any {
	set, kind := c.channels, "unsubscribe"
	if pattern {
		set, kind = c.patterns, "punsubscribe"
	}
	names := strs(a)
	if len(names) == 0 {
		for name := range set {
			names = append(names, name)
		}
	}
	var replies []any
	for _, name := range names {
		delete(set, name)
		replies = append(replies, pushReply{kind, name, len(c.channels) + len(c.patterns)})
	}
	if len(replies) == 0 {
		replies = append(replies, pushReply{kind, nilBulk{}, len(c.channels) + len(c.patterns)})
	}
	c.resubscribe()
	for _, rep := range replies {
		c.send(rep)
	}
	return noReply{}
}
