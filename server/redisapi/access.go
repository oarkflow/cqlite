package redisapi

import (
	"context"
	"strings"

	"github.com/oarkflow/cqlite/auditlog"
	"github.com/oarkflow/cqlite/auth"
)

// With Options.Authorizer set, each command needs permission for its actions on
// each key it names:
//
//	kv:read, kv:write   on kv/<key>
//	kv:publish, kv:subscribe  on channel/<name>
//	kv:list             on kv/*    (KEYS, SCAN, DBSIZE)
//	kv:admin            on kv/*    (FLUSHDB, FLUSHALL)
//
// Pattern subscriptions need kv:subscribe on channel/*. Commands that change a
// key and also reveal what was in it need both read and write.

type rule struct {
	actions []string
	keys    func(a [][]byte) []string // resources under the prefix
	prefix  string
}

var (
	readOnly  = []string{"kv:read"}
	writeOnly = []string{"kv:write"}
	readWrite = []string{"kv:read", "kv:write"}
)

func firstArg(a [][]byte) []string { return []string{string(a[0])} }
func allArgs(a [][]byte) []string  { return strs(a) }
func allButLast(a [][]byte) []string {
	return strs(a[:len(a)-1])
}
func everyOther(a [][]byte) []string {
	var keys []string
	for i := 0; i < len(a); i += 2 {
		keys = append(keys, string(a[i]))
	}
	return keys
}
func anyKey([][]byte) []string { return []string{"*"} }

// harmless commands touch no data.
var harmless = map[string]bool{"PING": true, "ECHO": true, "COMMAND": true, "SELECT": true,
	"CLIENT": true, "INFO": true, "UNSUBSCRIBE": true, "PUNSUBSCRIBE": true}

// access describes what a command needs. The arguments have been counted.
func access(name string, a [][]byte) (rule, bool) {
	one := func(actions []string) (rule, bool) { return rule{actions, firstArg, "kv/"}, true }
	all := func(actions []string) (rule, bool) { return rule{actions, allArgs, "kv/"}, true }
	switch name {
	case "GET", "STRLEN", "TYPE", "TTL", "PTTL", "HGET", "HMGET", "HGETALL", "HKEYS", "HVALS", "HLEN",
		"HEXISTS", "SMEMBERS", "SCARD", "SISMEMBER", "LLEN", "LRANGE", "LINDEX", "ZSCORE", "ZRANK",
		"ZCARD", "ZRANGE", "ZREVRANGE", "ZRANGEBYSCORE", "JSON.GET":
		return one(readOnly)
	case "MGET", "EXISTS", "SUNION", "SINTER", "SDIFF", "WATCH":
		return all(readOnly)
	case "SET":
		for _, opt := range a[2:] {
			switch strings.ToUpper(string(opt)) {
			case "GET", "NX", "XX":
				return one(readWrite)
			}
		}
		return one(writeOnly)
	case "SETEX", "PSETEX", "EXPIRE", "PEXPIRE", "PERSIST", "HSET", "LSET", "LTRIM", "LPUSH", "RPUSH",
		"JSON.SET", "JSON.DEL":
		return one(writeOnly)
	case "SETNX", "GETSET", "GETDEL", "INCR", "DECR", "INCRBY", "DECRBY", "APPEND", "HDEL", "HINCRBY",
		"SADD", "SREM", "LPOP", "RPOP", "ZADD", "ZINCRBY", "ZREM":
		return one(readWrite)
	case "DEL":
		return all(writeOnly)
	case "MSET":
		return rule{writeOnly, everyOther, "kv/"}, true
	case "BLPOP", "BRPOP":
		return rule{readWrite, allButLast, "kv/"}, true
	case "PUBLISH":
		return rule{[]string{"kv:publish"}, firstArg, "channel/"}, true
	case "SUBSCRIBE":
		return rule{[]string{"kv:subscribe"}, allArgs, "channel/"}, true
	case "PSUBSCRIBE":
		return rule{[]string{"kv:subscribe"}, anyKey, "channel/"}, true
	case "KEYS", "SCAN", "DBSIZE":
		return rule{[]string{"kv:list"}, anyKey, "kv/"}, true
	}
	// Anything not listed, FLUSHDB included, is administration.
	return rule{[]string{"kv:admin"}, anyKey, "kv/"}, true
}

// permit checks a command against the policies and records the decision.
func (c *client) permit(name string, a [][]byte) error {
	if c.s.opts.Authorizer == nil || harmless[name] {
		return nil
	}
	need, _ := access(name, a)
	ctx := context.Background()
	for _, key := range need.keys(a) {
		for _, action := range need.actions {
			err := c.s.opts.Authorizer.Authorize(ctx, c.principal, action, need.prefix+key)
			if err != nil {
				c.record(action, need.prefix+key, auditlog.Denied, name)
				return err
			}
		}
	}
	// Allowed reads are not recorded; changes and administration are.
	if last := need.actions[len(need.actions)-1]; last == "kv:write" || last == "kv:admin" {
		for _, key := range need.keys(a) {
			c.record(last, need.prefix+key, auditlog.Allowed, name)
		}
	}
	return nil
}

func (c *client) record(action, resource, outcome, command string) {
	if c.s.opts.Audit == nil {
		return
	}
	actor := c.principal.ID
	if actor == "" {
		actor = "anonymous"
	}
	e := auditlog.Event{Actor: actor, Action: action, Resource: resource, Outcome: outcome,
		Detail: map[string]string{"command": command, "from": c.conn.RemoteAddr().String()}}
	c.s.opts.Audit(e)
}

// login verifies a name and password against Options.Authenticate.
func (c *client) login(user, password string) bool {
	p, err := c.s.opts.Authenticate(user, password)
	c.principal = auth.Principal{}
	if err != nil {
		c.authed = false
		c.principal.ID = user
		c.record("auth:login", "redis", auditlog.Denied, "AUTH")
		c.principal.ID = ""
		return false
	}
	c.principal, c.authed = p, true
	c.record("auth:login", "redis", auditlog.Allowed, "AUTH")
	return true
}
