package cqlite

import "testing"

// A store forked before another appended must never write over that append,
// whatever has since been forked from the appender.
func TestForkedStoresDoNotOverwriteAppends(t *testing.T) {
	row := func(id int64) rowVersion { return rowVersion{RowID: id} }
	var base rowStore
	base.Append(row(1))
	old := base.Fork() // still 1 row long
	writer := base.Fork()
	writer.Append(row(2))
	published := writer.Fork() // the writer's commit
	old.Append(row(99))
	writer.Append(row(3))
	published.Append(row(4))
	for name, c := range map[string]struct {
		s    *rowStore
		want []int64
	}{"base": {&base, []int64{1}}, "old": {&old, []int64{1, 99}},
		"writer": {&writer, []int64{1, 2, 3}}, "published": {&published, []int64{1, 2, 4}}} {
		rows := c.s.Slice()
		if len(rows) != len(c.want) {
			t.Fatalf("%s has %d rows, want %d", name, len(rows), len(c.want))
		}
		for i, r := range rows {
			if r.RowID != c.want[i] {
				t.Fatalf("%s row %d = %d, want %d", name, i, r.RowID, c.want[i])
			}
		}
	}
}
