package badgerbench

import (
	"database/sql"
	"database/sql/driver"

	sqlite3 "github.com/mattn/go-sqlite3"
)

func fullFsyncDriver() driver.Driver {
	return &sqlite3.SQLiteDriver{ConnectHook: func(c *sqlite3.SQLiteConn) error {
		_, err := c.Exec("PRAGMA fullfsync=ON; PRAGMA checkpoint_fullfsync=ON", nil)
		return err
	}}
}

func init() { sql.Register("sqlite3_fullfsync", fullFsyncDriver()) }
