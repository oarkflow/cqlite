package sambandha

import (
	"slices"
	"strconv"
)

// appendRecordPayload encodes the common delta (changed and purged nodes)
// without reflection. Its output is byte-for-byte what json.Marshal writes,
// which matters because a record's CRC and hash cover those bytes and recovery
// encodes the record again to check them. Anything it does not cover exactly —
// schema changes, floats, nested values, text that needs more than a basic
// escape — returns false and the caller uses json.Marshal.
func appendRecordPayload(b []byte, stmt string, d *delta) ([]byte, bool) {
	if d == nil || len(d.Kinds) > 0 || len(d.RemovedKinds) > 0 || len(d.Invariants) > 0 ||
		len(d.Idem) > 0 || len(d.Adopted) > 0 || len(d.AdoptMaps) > 0 || len(d.Replace) > 0 {
		return nil, false
	}
	var ok bool
	b = append(b, `{"stmt":`...)
	if b, ok = appendPlainString(b, stmt); !ok {
		return nil, false
	}
	b = append(b, `,"delta":{`...)
	if len(d.Nodes) > 0 {
		// Object keys are ordered as strings, not as numbers.
		type entry struct {
			key string
			id  int64
		}
		var small [4]entry
		keys := small[:0]
		for id := range d.Nodes {
			keys = append(keys, entry{strconv.FormatInt(id, 10), id})
		}
		slices.SortFunc(keys, func(x, y entry) int {
			if x.key < y.key {
				return -1
			}
			if x.key > y.key {
				return 1
			}
			return 0
		})
		b = append(b, `"nodes":{`...)
		for i, k := range keys {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(b, '"')
			b = append(b, k.key...)
			b = append(b, '"', ':')
			if b, ok = appendNode(b, d.Nodes[k.id]); !ok {
				return nil, false
			}
		}
		b = append(b, '}', ',')
	}
	if len(d.Purged) > 0 {
		b = append(b, `"purged":`...)
		b = appendIDs(b, d.Purged)
		b = append(b, ',')
	}
	b = append(b, `"next_id":`...)
	b = strconv.AppendInt(b, d.NextID, 10)
	return append(b, '}', '}'), true
}

func appendNode(b []byte, n *Node) ([]byte, bool) {
	if n == nil {
		return nil, false
	}
	var ok bool
	b = append(b, `{"id":`...)
	b = strconv.AppendInt(b, n.ID, 10)
	b = append(b, `,"kind":`...)
	if b, ok = appendPlainString(b, n.Kind); !ok {
		return nil, false
	}
	var small [8]string
	if len(n.Fields) > 0 {
		keys := small[:0]
		for k := range n.Fields {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		b = append(b, `,"fields":{`...)
		for i, k := range keys {
			if i > 0 {
				b = append(b, ',')
			}
			if b, ok = appendPlainString(b, k); !ok {
				return nil, false
			}
			b = append(b, ':')
			switch v := n.Fields[k].(type) {
			case nil:
				b = append(b, "null"...)
			case bool:
				b = strconv.AppendBool(b, v)
			case int:
				b = strconv.AppendInt(b, int64(v), 10)
			case int64:
				b = strconv.AppendInt(b, v, 10)
			case string:
				if b, ok = appendPlainString(b, v); !ok {
					return nil, false
				}
			case Decimal:
				if b, ok = appendPlainString(b, string(v)); !ok {
					return nil, false
				}
			default:
				return nil, false
			}
		}
		b = append(b, '}')
	}
	if len(n.Links) > 0 {
		keys := small[:0]
		for k := range n.Links {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		b = append(b, `,"links":{`...)
		for i, k := range keys {
			if i > 0 {
				b = append(b, ',')
			}
			if b, ok = appendPlainString(b, k); !ok {
				return nil, false
			}
			b = append(b, ':')
			if ids := n.Links[k]; ids == nil {
				b = append(b, "null"...)
			} else {
				b = appendIDs(b, ids)
			}
		}
		b = append(b, '}')
	}
	b = append(b, `,"gen":`...)
	b = strconv.AppendInt(b, n.Gen, 10)
	if n.Deleted {
		b = append(b, `,"deleted":true`...)
	}
	return append(b, '}'), true
}

func appendIDs(b []byte, ids []int64) []byte {
	b = append(b, '[')
	for i, id := range ids {
		if i > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendInt(b, id, 10)
	}
	return append(b, ']')
}

// appendPlainString quotes printable ASCII, escaping only the quote, the
// backslash and \n \r \t. It declines everything else (including < > &, which
// json.Marshal rewrites).
func appendPlainString(b []byte, s string) ([]byte, bool) {
	b = append(b, '"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"' || c == '\\':
			b = append(b, '\\', c)
		case c == '\n':
			b = append(b, '\\', 'n')
		case c == '\r':
			b = append(b, '\\', 'r')
		case c == '\t':
			b = append(b, '\\', 't')
		case c < 0x20 || c >= 0x7f || c == '<' || c == '>' || c == '&':
			return nil, false
		default:
			b = append(b, c)
		}
	}
	return append(b, '"'), true
}
