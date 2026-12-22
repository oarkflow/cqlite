package cqlite

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oarkflow/cqlite/internal/catalog"
)

// Shared plumbing for the modern layer (change log, events, policies,
// history, branches, views, jobs, workflows). Everything is stored in ordinary
// tables whose names start with "_cq_", so it is transactional, durable and
// covered by backup, restore and point-in-time recovery like any other data.

var clockOverride atomic.Pointer[func() time.Time]

// SetClock replaces the time source of the modern layer (history timestamps,
// scheduled events, jobs, leases). Pass nil to restore the wall clock. It
// exists so tests and simulations can control time.
func SetClock(fn func() time.Time) {
	if fn == nil {
		clockOverride.Store(nil)
		return
	}
	clockOverride.Store(&fn)
}

func nowTime() time.Time {
	if p := clockOverride.Load(); p != nil {
		return (*p)()
	}
	return time.Now()
}

func nowMicros() int64 { return nowTime().UnixMicro() }

var lastStamp atomic.Int64

// stampMicros is the timestamp written into change-log rows and history
// versions. With the real clock it is strictly increasing within the process: two
// changes made in the same microsecond (an insert then a delete of the same row)
// must not share a stamp, because last-writer-wins sync and replication compare
// stamps, and a tie between two changes from one peer made the later one look
// like a repeat of the earlier and get skipped. A clock installed with SetClock
// is the caller's to control and is returned as is.
func stampMicros() int64 {
	if clockOverride.Load() != nil {
		return nowMicros()
	}
	for {
		now, last := nowMicros(), lastStamp.Load()
		if now <= last {
			now = last + 1
		}
		if lastStamp.CompareAndSwap(last, now) {
			return now
		}
	}
}

func init() {
	// cq_now_us() is the timestamp that triggers stamp history and log rows with.
	RegisterFunction("cq_now_us", func(args []any) (any, error) { return stampMicros(), nil })
}

// litSQL renders a Go value as an SQL literal (used where a statement
// cannot take bound parameters, such as trigger bodies and CTE prefixes).
func litSQL(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case bool:
		if x {
			return "1"
		}
		return "0"
	case int:
		return strconv.FormatInt(int64(x), 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case []byte:
		return "x'" + hex.EncodeToString(x) + "'"
	case string:
		return "'" + strings.ReplaceAll(x, "'", "''") + "'"
	case time.Time:
		return "'" + x.UTC().Format("2006-01-02 15:04:05") + "'"
	default:
		return "'" + strings.ReplaceAll(fmt.Sprint(x), "'", "''") + "'"
	}
}

// userTable returns the catalog entry of a table.
func (d *DB) userTable(name string) (*catalog.Table, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	t, ok := d.state.Catalog.Table(name)
	if !ok {
		return nil, fmt.Errorf("table does not exist: %s", name)
	}
	cp := *t
	cp.Columns = append([]catalog.Column(nil), t.Columns...)
	return &cp, nil
}

// pkColumns returns the primary-key columns of t (empty when it has none).
func pkColumns(t *catalog.Table) []string {
	if len(t.PrimaryKeyColumns) > 0 {
		return t.PrimaryKeyColumns
	}
	var out []string
	for _, c := range t.Columns {
		if c.PrimaryKey {
			out = append(out, c.Name)
		}
	}
	return out
}

// tableColumnNames returns a table's real name and column names (one
// allocation) without cloning the whole catalog entry like userTable.
func (d *DB) tableColumnNames(name string) (string, []string, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	t, ok := d.state.Catalog.Table(name)
	if !ok {
		return "", nil, false
	}
	cols := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		cols[i] = c.Name
	}
	return t.Name, cols, true
}

func (d *DB) tableExists(name string) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	_, ok := d.state.Catalog.Table(name)
	return ok
}

// execAll runs statements one after another, stopping at the first error.
//
// The statements are idempotent system DDL (CREATE ... IF NOT EXISTS, DROP ...
// IF EXISTS, trigger re-creation), so a statement that loses an optimistic
// conflict to a concurrent writer is simply run again.
func (d *DB) execAll(ctx context.Context, stmts ...string) error {
	for _, s := range stmts {
		var err error
		for attempt := 0; attempt < 50; attempt++ {
			if _, err = d.Exec(ctx, s); !errors.Is(err, ErrConflict) {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt+1) * time.Millisecond):
			}
		}
		if err != nil {
			return fmt.Errorf("%w (while running: %s)", err, firstLine(s))
		}
	}
	return nil
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i] + " ..."
	}
	if len(s) > 100 {
		s = s[:100] + "..."
	}
	return s
}

// queryMaps runs a query and returns its rows as column-name maps.
func (d *DB) queryMaps(ctx context.Context, q string, args ...any) ([]map[string]any, error) {
	rows, err := d.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	return rowsToMaps(rows), nil
}

func rowsToMaps(rows *Rows) []map[string]any {
	data := expandRows(rows)
	out := make([]map[string]any, 0, len(data))
	for _, r := range data {
		m := make(map[string]any, len(rows.Columns))
		for i, c := range rows.Columns {
			if i < len(r) {
				m[c] = r[i]
			}
		}
		out = append(out, m)
	}
	return out
}

func (d *DB) queryOne(ctx context.Context, q string, args ...any) (any, bool, error) {
	rows, err := d.Query(ctx, q, args...)
	if err != nil {
		return nil, false, err
	}
	data := expandRows(rows)
	if len(data) == 0 || len(data[0]) == 0 {
		return nil, false, nil
	}
	return data[0][0], true, nil
}

func toInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	}
	return 0
}

// decodeJSONMap parses a JSON object, keeping integers as int64.
func decodeJSONMap(raw any) map[string]any {
	var s string
	switch x := raw.(type) {
	case nil:
		return nil
	case string:
		s = x
	case []byte:
		s = string(x)
	default:
		return nil
	}
	if s == "" {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil
	}
	for k, v := range m {
		m[k] = normalizeJSONNumber(v)
	}
	return m
}

func normalizeJSONNumber(v any) any {
	if n, ok := v.(json.Number); ok {
		if i, err := n.Int64(); err == nil {
			return i
		}
		f, _ := n.Float64()
		return f
	}
	return v
}

// jsonText marshals v for storage in a TEXT column.
func jsonText(v any) (string, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "", err
	}
	return strings.TrimRight(buf.String(), "\n"), nil
}

// sysInit creates a system table once per DB.
type sysOnce struct {
	mu   sync.Mutex
	done map[string]bool
}

var sysTables sync.Map // *DB -> *sysOnce

func (d *DB) ensureSys(ctx context.Context, key string, ddl ...string) error {
	v, _ := sysTables.LoadOrStore(d, &sysOnce{done: map[string]bool{}})
	so := v.(*sysOnce)
	so.mu.Lock()
	defer so.mu.Unlock()
	if so.done[key] {
		return nil
	}
	if err := d.execAll(ctx, ddl...); err != nil {
		return err
	}
	so.done[key] = true
	return nil
}

var errNoPK = errors.New("table needs a primary key")

// mustCtx returns a background context (test and example convenience).
func (d *DB) mustCtx() context.Context { return context.Background() }
