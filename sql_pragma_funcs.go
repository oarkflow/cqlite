package cqlite

import (
	"encoding/json"
	"strconv"
	"strings"

	"github.com/oarkflow/cqlite/internal/catalog"
)

// Pragma table-valued functions and small JSON path helpers.

func jsonRender(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return "null"
	}
	return string(b)
}

// jsonPathGet resolves a simple $.a.b[0] path.
func jsonPathGet(doc any, path string) (any, bool) {
	if path == "$" {
		return doc, true
	}
	if !strings.HasPrefix(path, "$") {
		return nil, false
	}
	rest := path[1:]
	cur := doc
	for len(rest) > 0 {
		switch rest[0] {
		case '.':
			rest = rest[1:]
			end := strings.IndexAny(rest, ".[")
			var key string
			if end < 0 {
				key, rest = rest, ""
			} else {
				key, rest = rest[:end], rest[end:]
			}
			m, ok := cur.(map[string]any)
			if !ok {
				return nil, false
			}
			cur, ok = m[key]
			if !ok {
				return nil, false
			}
		case '[':
			end := strings.Index(rest, "]")
			if end < 0 {
				return nil, false
			}
			idx, err := strconv.Atoi(rest[1:end])
			if err != nil {
				return nil, false
			}
			arr, ok := cur.([]any)
			if !ok || idx < 0 || idx >= len(arr) {
				return nil, false
			}
			cur = arr[idx]
			rest = rest[end+1:]
		default:
			return nil, false
		}
	}
	return cur, true
}

func pragmaArgTable(s *persistedState, args []any) (*catalog.Table, bool) {
	if len(args) < 1 || args[0] == nil {
		return nil, false
	}
	return s.Catalog.Table(sqliteText(args[0]))
}

func pragmaTableInfoRows(s *persistedState, args []any, xinfo bool) ([]string, [][]any, error) {
	cols := []string{"cid", "name", "type", "notnull", "dflt_value", "pk"}
	if xinfo {
		cols = append(cols, "hidden")
	}
	t, ok := pragmaArgTable(s, args)
	if !ok {
		return cols, nil, nil
	}
	var data [][]any
	for i, c := range t.Columns {
		notnull := int64(0)
		if c.NotNull {
			notnull = 1
		}
		// INTEGER PRIMARY KEY is a rowid alias: SQLite reports notnull=0
		// unless NOT NULL was declared explicitly.
		if c.PrimaryKey && declBase(c.DeclType) == "INTEGER" && len(t.PrimaryKeyColumns) == 1 {
			notnull = 0
		}
		var dflt any
		if c.DefaultSQL != "" {
			dflt = c.DefaultSQL
		} else if c.Default != nil {
			dflt = sqliteText(c.Default)
		}
		pk := int64(0)
		for j, pkc := range t.PrimaryKeyColumns {
			if pkc == c.Name {
				pk = int64(j + 1)
			}
		}
		if c.PrimaryKey && pk == 0 {
			pk = 1
		}
		decl := c.DeclType
		if decl == "" {
			decl = strings.ToUpper(string(c.Type))
		}
		row := []any{int64(i), c.Name, decl, notnull, dflt, pk}
		if xinfo {
			hidden := int64(0)
			if c.Generated != "" {
				if c.Stored {
					hidden = 3
				} else {
					hidden = 2
				}
			}
			row = append(row, hidden)
		}
		data = append(data, row)
	}
	return cols, data, nil
}

func pragmaIndexListRows(s *persistedState, args []any) ([]string, [][]any, error) {
	cols := []string{"seq", "name", "unique", "origin", "partial"}
	t, ok := pragmaArgTable(s, args)
	if !ok {
		return cols, nil, nil
	}
	var data [][]any
	for i, idx := range t.Indexes {
		unique := int64(0)
		if idx.Unique {
			unique = 1
		}
		partial := int64(0)
		if idx.Where != "" {
			partial = 1
		}
		origin := "c"
		if idx.Unique && len(t.PrimaryKeyColumns) > 0 {
			origin = "pk"
		}
		data = append(data, []any{int64(i), idx.Name, unique, origin, partial})
	}
	return cols, data, nil
}

func pragmaIndexInfoRows(s *persistedState, args []any) ([]string, [][]any, error) {
	cols := []string{"seqno", "cid", "name"}
	if len(args) < 1 || args[0] == nil {
		return cols, nil, nil
	}
	want := catalog.Normalize(sqliteText(args[0]))
	for _, t := range s.Catalog.Tables {
		for _, idx := range t.Indexes {
			if catalog.Normalize(idx.Name) != want {
				continue
			}
			var data [][]any
			for i, col := range idx.Columns {
				cid := int64(-2)
				for j, c := range t.Columns {
					if c.Name == col {
						cid = int64(j)
					}
				}
				data = append(data, []any{int64(i), cid, col})
			}
			return cols, data, nil
		}
	}
	return cols, nil, nil
}

func pragmaFKListRows(s *persistedState, args []any) ([]string, [][]any, error) {
	cols := []string{"id", "seq", "table", "from", "to", "on_update", "on_delete", "match"}
	t, ok := pragmaArgTable(s, args)
	if !ok {
		return cols, nil, nil
	}
	var data [][]any
	for i, fk := range t.ForeignKeys {
		for j, from := range fk.Columns {
			to := ""
			if j < len(fk.RefColumns) {
				to = fk.RefColumns[j]
			}
			onDelete := fk.OnDelete
			if onDelete == "" {
				onDelete = "NO ACTION"
			}
			onUpdate := fk.OnUpdate
			if onUpdate == "" {
				onUpdate = "NO ACTION"
			}
			data = append(data, []any{int64(i), int64(j), fk.RefTable, from, to, onUpdate, onDelete, "NONE"})
		}
	}
	return cols, data, nil
}

func pragmaFunctionListRows() ([]string, [][]any, error) {
	cols := []string{"name", "builtin", "type", "enc", "narg", "flags"}
	var data [][]any
	for _, name := range builtinFunctionNameList {
		data = append(data, []any{name, int64(1), "s", "utf8", int64(-1), int64(0)})
	}
	return cols, data, nil
}

func pragmaListRows() ([]string, [][]any) {
	names := []string{
		"application_id", "auto_vacuum", "automatic_index", "busy_timeout",
		"cache_size", "case_sensitive_like", "cell_size_check",
		"checkpoint_fullfsync", "collation_list", "compile_options",
		"data_store_directory", "data_version", "database_list",
		"defer_foreign_keys", "encoding", "foreign_key_check",
		"foreign_key_list", "foreign_keys", "freelist_count",
		"full_column_names", "fullfsync", "function_list", "ignore_check_constraints",
		"incremental_vacuum", "index_info", "index_list", "index_xinfo",
		"integrity_check", "journal_mode", "journal_size_limit",
		"legacy_alter_table", "legacy_file_format", "locking_mode",
		"max_page_count", "mmap_size", "module_list", "optimize",
		"page_count", "page_size", "parser_trace", "pragma_list",
		"query_only", "quick_check", "read_uncommitted", "recursive_triggers",
		"reverse_unordered_selects", "schema_version", "secure_delete",
		"short_column_names", "shrink_memory", "soft_heap_limit",
		"stats", "synchronous", "table_info", "table_list", "table_xinfo",
		"temp_store", "threads", "trusted_schema", "user_version",
		"vdbe_trace", "wal_autocheckpoint", "wal_checkpoint", "wal_index",
		"writable_schema",
	}
	var data [][]any
	for _, n := range names {
		data = append(data, []any{n})
	}
	return []string{"name"}, data
}

var builtinFunctionNameList = []string{
	"abs", "avg", "changes", "char", "coalesce", "concat", "concat_ws",
	"count", "date", "datetime", "glob", "group_concat", "hex", "ifnull",
	"iif", "instr", "json", "json_array", "json_array_length",
	"jsonb", "jsonb_array", "jsonb_extract", "jsonb_group_array", "jsonb_group_object", "jsonb_insert", "jsonb_object", "jsonb_patch", "jsonb_remove", "jsonb_replace", "jsonb_set",
	"json_extract", "json_group_array", "json_group_object", "json_insert",
	"json_object", "json_patch", "json_quote", "json_remove",
	"json_replace", "json_set", "json_type", "json_valid", "julianday",
	"last_insert_rowid", "length", "like", "lower", "ltrim", "max", "min",
	"nullif", "printf", "quote", "random", "randomblob", "replace",
	"round", "rtrim", "sign", "sqlite_version", "strftime", "substr",
	"sum", "time", "total", "total_changes", "trim", "typeof", "unhex",
	"unicode", "unixepoch", "upper", "zeroblob",
}
