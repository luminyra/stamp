package integration

import (
	"database/sql"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"
)

func init() { databases["sqlite"] = sqlite() }

func sqlite() database {
	return database{
		name:    "sqlite",
		dialect: "sqlite",
		dsn: func(t *testing.T) string {
			return "file:" + filepath.Join(t.TempDir(), "stamp.sqlite") + "?_pragma=busy_timeout(30000)&_pragma=journal_mode(WAL)&_txlock=immediate"
		},
		open: func(t *testing.T, dsn string) *sql.DB {
			db, err := sql.Open("sqlite", dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			return db
		},
		table: func(*testing.T, *sql.DB) string { return "stamp_keys" },
		shift: "{} - $1",
		n:     8,
	}
}

func TestSQLite(t *testing.T) { sqlite().run(t) }

// With one connection, calls queue up for it instead of for a lock.
func TestSQLiteOneConnection(t *testing.T) {
	d := sqlite()
	open := d.open
	d.open = func(t *testing.T, dsn string) *sql.DB {
		db := open(t, dsn)
		db.SetMaxOpenConns(1)
		return db
	}
	d.run(t)
}
