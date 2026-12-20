package cqlite

import (
	"context"
	"fmt"
	"strings"

	"github.com/oarkflow/cqlite/internal/sqlitefile"
)

// ImportSQLiteFile imports a real SQLite 3 database file into this
// database: schema objects are created from their stored SQL and table
// rows are copied in one transaction per table. The source must be
// checkpointed (no hot -wal sidecar). Existing objects with the same name
// cause an error; import into a fresh database for a clean migration.
func (d *DB) ImportSQLiteFile(ctx context.Context, path string) error {
	if d.opts.ReadOnly {
		return ErrReadOnly
	}
	src, err := sqlitefile.Open(path)
	if err != nil {
		return err
	}
	objects := src.Tables()
	// Tables first (with data), then indexes/views/triggers.
	var tables, others []sqlitefile.Object
	for _, obj := range objects {
		if strings.HasPrefix(strings.ToLower(obj.Name), "sqlite_") {
			continue
		}
		if obj.Type == "table" {
			tables = append(tables, obj)
		} else if obj.SQL != "" {
			others = append(others, obj)
		}
	}
	for _, table := range tables {
		if table.SQL == "" {
			continue
		}
		if _, err := d.Exec(ctx, table.SQL); err != nil {
			return fmt.Errorf("import table %s schema: %w", table.Name, err)
		}
		if err := d.importSQLiteTable(ctx, src, table); err != nil {
			return err
		}
	}
	for _, obj := range others {
		if _, err := d.Exec(ctx, obj.SQL); err != nil {
			return fmt.Errorf("import %s %s: %w", obj.Type, obj.Name, err)
		}
	}
	return nil
}

func (d *DB) importSQLiteTable(ctx context.Context, src *sqlitefile.Database, table sqlitefile.Object) error {
	// Column count from the created schema.
	d.mu.RLock()
	schema := d.state.Catalog.Tables[catalogNormalize(table.Name)]
	d.mu.RUnlock()
	if schema == nil {
		return fmt.Errorf("import table %s: schema not found after create", table.Name)
	}
	ncols := len(schema.Columns)
	placeholders := strings.TrimRight(strings.Repeat("?,", ncols), ",")
	insertSQL := fmt.Sprintf("INSERT INTO %s VALUES (%s)", quoteIdent(table.Name), placeholders)
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	err = src.ScanTable(table.Name, func(rowid int64, values []any) error {
		args := make([]any, ncols)
		for i := 0; i < ncols && i < len(values); i++ {
			args[i] = values[i]
		}
		// INTEGER PRIMARY KEY columns store NULL in the record; the rowid
		// carries the value.
		for i, col := range schema.Columns {
			if col.PrimaryKey && strings.Contains(strings.ToUpper(col.DeclType), "INT") && args[i] == nil {
				args[i] = rowid
			}
		}
		_, err := tx.Exec(ctx, insertSQL, args...)
		return err
	})
	if err != nil {
		return fmt.Errorf("import table %s rows: %w", table.Name, err)
	}
	return tx.Commit()
}

func catalogNormalize(name string) string {
	return strings.ToLower(strings.Trim(name, `"'[]`))
}

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}
