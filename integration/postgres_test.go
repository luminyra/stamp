//go:build integration

package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/luminyra/stamp"
)

func init() { databases["postgres"] = postgres() }

var schemas atomic.Int64

func postgres() database {
	return database{
		name:    "postgres",
		dialect: stamp.Postgres,
		dsn: func(t *testing.T) string {
			dsn := os.Getenv("POSTGRES_DSN")
			if dsn == "" {
				t.Skip("set POSTGRES_DSN or run make integration")
			}
			return dsn
		},
		open: func(t *testing.T, dsn string) *sql.DB {
			db, err := sql.Open("pgx", dsn)
			if err != nil {
				t.Fatal(err)
			}
			db.SetMaxOpenConns(32)
			t.Cleanup(func() { _ = db.Close() })
			return db
		},
		// Each test gets a schema of its own, so tests share one database.
		table: func(t *testing.T, db *sql.DB) string {
			name := fmt.Sprintf("stamp_test_%d_%d", os.Getpid(), schemas.Add(1))
			if _, err := db.ExecContext(t.Context(), "CREATE SCHEMA "+name); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP SCHEMA "+name+" CASCADE") })
			return name + ".stamp_keys"
		},
		shift: "{} - $1::bigint * interval '1 microsecond'",
		n:     64,
	}
}

func TestPostgres(t *testing.T) { postgres().run(t) }

// waiting waits until a statement of another session waits for a lock.
func (e *env) waiting() {
	e.Helper()
	for range 1000 {
		var n int
		if err := e.db.QueryRowContext(e.Context(), "SELECT count(*) FROM pg_locks WHERE NOT granted").Scan(&n); err != nil {
			e.Fatal(err)
		}
		if n > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	e.Fatal("nobody waits")
}

// A call in a transaction waits for the one that holds the key, then
// replays its result if it commits and runs if it does not.
func TestPostgresTxWaits(t *testing.T) {
	for _, commit := range []bool{true, false} {
		t.Run(fmt.Sprint("commit=", commit), func(t *testing.T) {
			e := postgres().setup(t)
			first, second := e.begin(), e.begin()
			if _, _, err := e.s.InTx(t.Context(), first, request("k", "p"), e.order(first, "1")); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				_, replayed, err := e.s.InTx(t.Context(), second, request("k", "p"), e.order(second, "1"))
				if err == nil && replayed != commit {
					err = fmt.Errorf("replayed %v", replayed)
				}
				if err == nil {
					err = second.Commit()
				}
				done <- err
			}()
			e.waiting()
			if commit {
				e.commit(first)
			} else if err := first.Rollback(); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			e.wantOrders("1", 1)
		})
	}
}

// The context bounds the wait, and the transaction with it.
func TestPostgresTxWaitCanceled(t *testing.T) {
	e := postgres().setup(t)
	first, second := e.begin(), e.begin()
	if _, _, err := e.s.InTx(t.Context(), first, request("k", "p"), e.order(first, "1")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, _, err := e.s.InTx(ctx, second, request("k", "p"), e.never); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	e.commit(first)
	e.wantOrders("1", 1)
}

// A server that ends the session in the middle of a call undoes it.
func TestPostgresConnectionLost(t *testing.T) {
	e := postgres().setup(t)
	tx := e.begin()
	_, _, err := e.s.InTx(t.Context(), tx, request("k", "p"), func(ctx context.Context) (string, error) {
		var pid int
		if err := tx.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
			return "", err
		}
		if _, err := e.order(tx, "1")(ctx); err != nil {
			return "", err
		}
		e.exec("SELECT pg_terminate_backend($1)", pid)
		return "ordered", nil
	})
	if err == nil {
		t.Fatal("recorded on a dead connection")
	}
	_ = tx.Rollback()
	e.wantOrders("1", 0)
	tx = e.begin()
	if _, replayed, err := e.s.InTx(t.Context(), tx, request("k", "p"), e.order(tx, "1")); err != nil || replayed {
		t.Fatal(replayed, err)
	}
	e.commit(tx)
	e.wantOrders("1", 1)
}

// Above read committed, the loser of a race gets a serialization error.
func TestPostgresSerializable(t *testing.T) {
	e := postgres().setup(t)
	tx, err := e.db.BeginTx(t.Context(), &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var n int
	if err := tx.QueryRowContext(t.Context(), "SELECT count(*) FROM "+e.orders()).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.s.Do(t.Context(), request("k", "p"), e.order(e.db, "1")); err != nil {
		t.Fatal(err)
	}
	_, _, err = e.s.InTx(t.Context(), tx, request("k", "p"), e.never)
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != "40001" {
		t.Fatalf("want a serialization failure: %v", err)
	}
}

// A lease starts when the key is claimed, not when the transaction began.
func TestPostgresClock(t *testing.T) {
	e := postgres().setup(t)
	tx := e.begin()
	if _, err := tx.ExecContext(t.Context(), "SELECT pg_sleep(1.5)"); err != nil {
		t.Fatal(err)
	}
	store := e.store.WithTx(tx)
	for _, owner := range []string{"a", "b"} {
		rec, err := store.Claim(t.Context(), request("k", "p"), owner, time.Second, time.Hour)
		if err != nil || rec.Owner != "a" {
			t.Fatalf("%+v, %v", rec, err)
		}
	}
}

// Purge finds expired records through the index, and skips those that
// another session holds.
func TestPostgresPurge(t *testing.T) {
	e := postgres().setup(t)
	for i := range 3 {
		if _, _, err := e.s.Do(t.Context(), request(fmt.Sprint(i), "p"), e.order(e.db, "1")); err != nil {
			t.Fatal(err)
		}
	}
	e.advance(stamp.DefaultTTL)
	tx := e.begin()
	if _, err := tx.ExecContext(t.Context(), "SELECT 1 FROM "+e.table+" WHERE key = '1' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	if n, err := e.s.Purge(t.Context()); n != 2 || err != nil {
		t.Fatalf("purged %d, %v", n, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if n, err := e.s.Purge(t.Context()); n != 1 || err != nil {
		t.Fatalf("purged %d, %v", n, err)
	}
	e.exec("INSERT INTO "+e.table+` SELECT 's', 'k' || i, $1, 'o', 'completed', 1, NULL, now(), now() + interval '1 day' FROM generate_series(1, 20000) AS i`, make([]byte, 32))
	e.exec("ANALYZE " + e.table)
	rows, err := e.db.QueryContext(t.Context(), "EXPLAIN SELECT scope, key FROM "+e.table+" WHERE expires_at <= now() ORDER BY expires_at LIMIT 500 FOR UPDATE SKIP LOCKED")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(line + "\n")
	}
	if !strings.Contains(plan.String(), "Index Cond") {
		t.Fatalf("plan:\n%s", &plan)
	}
}
