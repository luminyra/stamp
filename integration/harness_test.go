package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/stamp"
	"github.com/luminyra/stamp/stamptest"
)

// database is a database under test.
type database struct {
	name    string
	dialect stamp.Dialect
	dsn     func(t *testing.T) string
	open    func(t *testing.T, dsn string) *sql.DB
	// table returns the name of a table that no other test uses.
	table func(t *testing.T, db *sql.DB) string
	// shift is an expression that moves a time column back by $1
	// microseconds.
	shift string
	// n is how many goroutines the concurrency tests run.
	n int
}

// env is a store on new tables, next to a table of orders.
type env struct {
	*testing.T
	d     database
	dsn   string
	db    *sql.DB
	table string
	store *stamp.SQL
	s     *stamp.Stamper
}

func (d database) setup(t *testing.T) *env {
	e := &env{T: t, d: d, dsn: d.dsn(t)}
	e.db = d.open(t, e.dsn)
	e.table = d.table(t, e.db)
	e.connect()
	// Creating the tables again changes nothing.
	for range 2 {
		if err := e.store.CreateTables(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	e.exec("CREATE TABLE " + e.orders() + " (id TEXT NOT NULL)")
	return e
}

func (e *env) connect() {
	var err error
	if e.store, err = stamp.NewSQL(e.db, stamp.SQLConfig{Dialect: e.d.dialect, Table: e.table}); err != nil {
		e.Fatal(err)
	}
	if e.s, err = stamp.New(e.store, stamp.Config{}); err != nil {
		e.Fatal(err)
	}
}

func (e *env) orders() string { return e.table + "_orders" }

func (e *env) exec(query string, args ...any) {
	e.Helper()
	if _, err := e.db.ExecContext(e.Context(), query, args...); err != nil {
		e.Fatal(err)
	}
}

func (e *env) advance(d time.Duration) {
	e.exec(fmt.Sprintf("UPDATE %s SET lease_until = %s, expires_at = %s", e.table,
		strings.ReplaceAll(e.d.shift, "{}", "lease_until"), strings.ReplaceAll(e.d.shift, "{}", "expires_at")), d.Microseconds())
}

// wantOrders checks how many orders with id are committed.
func (e *env) wantOrders(id string, want int) {
	e.Helper()
	var n int
	if err := e.db.QueryRowContext(e.Context(), "SELECT count(*) FROM "+e.orders()+" WHERE id = $1", id).Scan(&n); err != nil || n != want {
		e.Fatalf("%d orders %s, %v, want %d", n, id, err, want)
	}
}

// order returns a function that writes an order through db.
func (e *env) order(db stamp.DB, id string) func(context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		_, err := db.ExecContext(ctx, "INSERT INTO "+e.orders()+" (id) VALUES ($1)", id)
		return "ordered " + id, err
	}
}

func (e *env) never(context.Context) (string, error) {
	e.Helper()
	e.Error("the function ran")
	return "", nil
}

func (e *env) begin() *sql.Tx {
	e.Helper()
	tx, err := e.db.BeginTx(e.Context(), nil)
	if err != nil {
		e.Fatal(err)
	}
	e.Cleanup(func() { _ = tx.Rollback() })
	return tx
}

func (e *env) commit(tx *sql.Tx) {
	e.Helper()
	if err := tx.Commit(); err != nil {
		e.Fatal(err)
	}
}

func request(key, params string) stamp.Request {
	return stamp.Request{Scope: "tenant", Key: key, Fingerprint: stamp.FingerprintBytes([]byte(params))}
}

func (d database) run(t *testing.T) {
	t.Run("Contract", func(t *testing.T) {
		stamptest.Run(t, stamptest.Harness{Concurrency: d.n, New: func(t *testing.T) stamptest.Backend {
			e := d.setup(t)
			return stamptest.Backend{Store: e.store, Advance: e.advance}
		}})
	})
	for name, fn := range map[string]func(*env){
		"TxCommit":        testTxCommit,
		"TxRollback":      testTxRollback,
		"TxFailure":       testTxFailure,
		"TxPanic":         testTxPanic,
		"TxUnrecorded":    testTxUnrecorded,
		"TxSavepoint":     testTxSavepoint,
		"TxInProgress":    testTxInProgress,
		"TxNested":        testTxNested,
		"TxConcurrent":    testTxConcurrent,
		"TxCanceled":      testTxCanceled,
		"CrashAfterWork":  testCrashAfterWork,
		"CrashInTx":       testCrashInTx,
		"NoTables":        testNoTables,
		"Corrupt":         testCorrupt,
		"VanishingRecord": testVanishingRecord,
	} {
		t.Run(name, func(t *testing.T) { fn(d.setup(t)) })
	}
}

func testTxCommit(e *env) {
	for _, wantReplay := range []bool{false, true} {
		tx := e.begin()
		v, replayed, err := e.s.InTx(e.Context(), tx, request("k", "p"), e.order(tx, "1"))
		if err != nil || replayed != wantReplay || v != "ordered 1" {
			e.Fatalf("%q, %v, %v", v, replayed, err)
		}
		e.commit(tx)
	}
	e.wantOrders("1", 1)
	// Do and InTx share the records.
	if v, replayed, err := e.s.Do(e.Context(), request("k", "p"), e.never); err != nil || !replayed || v != "ordered 1" {
		e.Fatalf("%q, %v, %v", v, replayed, err)
	}
	tx := e.begin()
	if _, _, err := e.s.InTx(e.Context(), tx, request("k", "q"), e.never); !errors.Is(err, stamp.ErrMismatch) {
		e.Fatalf("other parameters: %v", err)
	}
	// A refusal leaves the transaction usable.
	if _, _, err := e.s.InTx(e.Context(), tx, request("k2", "p"), e.order(tx, "2")); err != nil {
		e.Fatal(err)
	}
	e.commit(tx)
	e.wantOrders("2", 1)
}

func testTxRollback(e *env) {
	for range 2 {
		tx := e.begin()
		if _, replayed, err := e.s.InTx(e.Context(), tx, request("k", "p"), e.order(tx, "1")); err != nil || replayed {
			e.Fatal(replayed, err)
		}
		if err := tx.Rollback(); err != nil {
			e.Fatal(err)
		}
		e.wantOrders("1", 0)
	}
	// Nothing is left of the key either.
	if _, replayed, err := e.s.Do(e.Context(), request("k", "q"), e.order(e.db, "1")); err != nil || replayed {
		e.Fatal(replayed, err)
	}
}

// A caller that commits after a failure commits nothing of the call.
func testTxFailure(e *env) {
	failure := errors.New("out of stock")
	tx := e.begin()
	if _, err := e.order(tx, "before")(e.Context()); err != nil {
		e.Fatal(err)
	}
	v, _, err := e.s.InTx(e.Context(), tx, request("k", "p"), func(ctx context.Context) (string, error) {
		_, _ = e.order(tx, "1")(ctx)
		return "partial", failure
	})
	if err != failure || v != "" {
		e.Fatalf("%q, %v", v, err)
	}
	// A failed statement does not spoil the transaction either.
	_, _, err = e.s.InTx(e.Context(), tx, request("k", "p"), func(ctx context.Context) (string, error) {
		_, err := tx.ExecContext(ctx, "INSERT INTO nowhere (id) VALUES (1)")
		return "", err
	})
	if err == nil {
		e.Fatal("wrote nowhere")
	}
	if _, err := e.order(tx, "after")(e.Context()); err != nil {
		e.Fatal(err)
	}
	e.commit(tx)
	e.wantOrders("before", 1)
	e.wantOrders("1", 0)
	e.wantOrders("after", 1)
	tx = e.begin()
	if _, replayed, err := e.s.InTx(e.Context(), tx, request("k", "q"), e.order(tx, "1")); err != nil || replayed {
		e.Fatal(replayed, err)
	}
	e.commit(tx)
}

func testTxPanic(e *env) {
	tx := e.begin()
	func() {
		defer func() {
			if recover() == nil {
				e.Error("no panic")
			}
		}()
		_, _, _ = e.s.InTx(e.Context(), tx, request("k", "p"), func(ctx context.Context) (string, error) {
			_, _ = e.order(tx, "1")(ctx)
			panic("bug")
		})
	}()
	e.commit(tx)
	e.wantOrders("1", 0)
	if _, replayed, err := e.s.Do(e.Context(), request("k", "p"), e.order(e.db, "1")); err != nil || replayed {
		e.Fatal(replayed, err)
	}
}

// Work whose result is not recorded is undone.
func testTxUnrecorded(e *env) {
	tx := e.begin()
	_, _, err := e.s.InTx(e.Context(), tx, request("k", "p"), func(ctx context.Context) (float64, error) {
		_, err := e.order(tx, "1")(ctx)
		return math.NaN(), err
	})
	if err == nil {
		e.Fatal("recorded NaN")
	}
	_, _, err = e.s.InTx(e.Context(), tx, request("k", "p"), func(ctx context.Context) (string, error) {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+e.table); err != nil {
			return "", err
		}
		return e.order(tx, "1")(ctx)
	})
	if !errors.Is(err, stamp.ErrLost) || errors.Is(err, stamp.ErrUnrecorded) {
		e.Fatalf("lost claim: %v", err)
	}
	e.commit(tx)
	e.wantOrders("1", 0)
}

// A function that breaks the savepoint gets an error, not a half-done call.
func testTxSavepoint(e *env) {
	tx := e.begin()
	_, _, err := e.s.InTx(e.Context(), tx, request("k", "p"), func(ctx context.Context) (string, error) {
		_, err := tx.ExecContext(ctx, "RELEASE SAVEPOINT stamp")
		return "", err
	})
	if err == nil || !strings.Contains(err.Error(), "roll back to savepoint") {
		e.Fatalf("released savepoint: %v", err)
	}
	_ = tx.Rollback()
	if _, _, err := e.s.InTx(e.Context(), tx, request("k", "p"), e.never); !errors.Is(err, sql.ErrTxDone) {
		e.Fatalf("ended transaction: %v", err)
	}
}

func testTxInProgress(e *env) {
	if _, _, err := e.s.Do(e.Context(), request("k", "p"), func(context.Context) (string, error) { return "", stamp.ErrUncertain }); !errors.Is(err, stamp.ErrUncertain) {
		e.Fatal(err)
	}
	tx := e.begin()
	if _, _, err := e.s.InTx(e.Context(), tx, request("k", "p"), e.never); !errors.Is(err, stamp.ErrInProgress) {
		e.Fatal(err)
	}
	e.commit(tx)
	e.advance(stamp.DefaultLease)
	tx = e.begin()
	if _, _, err := e.s.InTx(e.Context(), tx, request("k", "p"), func(ctx context.Context) (string, error) {
		if !stamp.Recovered(ctx) {
			e.Error("not recovered")
		}
		return "", nil
	}); err != nil {
		e.Fatal(err)
	}
	e.commit(tx)
}

func testTxNested(e *env) {
	tx := e.begin()
	_, _, err := e.s.InTx(e.Context(), tx, request("outer", "p"), func(ctx context.Context) (string, error) {
		_, _, err := e.s.InTx(ctx, tx, request("bad", "p"), func(ctx context.Context) (string, error) {
			_, _ = e.order(tx, "bad")(ctx)
			return "", errors.New("inner failure")
		})
		if err == nil {
			e.Error("no inner failure")
		}
		_, _, err = e.s.InTx(ctx, tx, request("inner", "p"), e.order(tx, "inner"))
		return "", err
	})
	if err != nil {
		e.Fatal(err)
	}
	e.commit(tx)
	e.wantOrders("bad", 0)
	e.wantOrders("inner", 1)
}

func testTxCanceled(e *env) {
	ctx, cancel := context.WithCancel(e.Context())
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		e.Fatal(err)
	}
	_, _, err = e.s.InTx(ctx, tx, request("k", "p"), func(ctx context.Context) (string, error) {
		_, err := e.order(tx, "1")(ctx)
		cancel()
		return "", err
	})
	if err == nil {
		err = tx.Commit()
	}
	if err == nil {
		e.Fatal("committed after cancellation")
	}
	_ = tx.Rollback()
	e.wantOrders("1", 0)
}

// Many identical requests, some of which fail or roll back, write one order.
func testTxConcurrent(e *env) {
	const keys = 3
	var wg sync.WaitGroup
	var tries, fresh atomic.Int64
	start := make(chan struct{})
	for i := range e.d.n * keys {
		id := fmt.Sprint("order", i%keys)
		wg.Go(func() {
			<-start
			for {
				tx, err := e.db.BeginTx(e.Context(), nil)
				if err != nil {
					e.Error(err)
					return
				}
				v, replayed, err := e.s.InTx(e.Context(), tx, request(id, "p"), func(ctx context.Context) (string, error) {
					v, err := e.order(tx, id)(ctx)
					if err == nil && tries.Add(1)%4 == 1 {
						err = errTry
					}
					return v, err
				})
				if errors.Is(err, errTry) || err == nil && !replayed && tries.Add(1)%4 == 1 {
					_ = tx.Rollback()
					continue
				}
				if err == nil {
					err = tx.Commit()
				}
				_ = tx.Rollback()
				if err != nil || v != "ordered "+id {
					e.Errorf("%q, %v", v, err)
				}
				if !replayed {
					fresh.Add(1)
				}
				return
			}
		})
	}
	close(start)
	wg.Wait()
	for k := range keys {
		e.wantOrders(fmt.Sprint("order", k), 1)
	}
	if fresh.Load() != keys {
		e.Errorf("%d calls ran", fresh.Load())
	}
}

var errTry = errors.New("try again")

// crash runs a call in another process, which exits in the middle of it.
func (e *env) crash(mode string) {
	e.Helper()
	cmd := exec.CommandContext(e.Context(), os.Args[0], "-test.run=^TestCrashHelper$")
	cmd.Env = append(os.Environ(), "STAMP_CRASH="+mode, "STAMP_DB="+e.d.name, "STAMP_DSN="+e.dsn, "STAMP_TABLE="+e.table, "GOCOVERDIR="+e.TempDir())
	out, err := cmd.CombinedOutput()
	if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 42 {
		e.Fatalf("helper: %v\n%s", err, out)
	}
}

// TestCrashHelper is the process that crashes.
func TestCrashHelper(t *testing.T) {
	mode := os.Getenv("STAMP_CRASH")
	if mode == "" {
		t.Skip("runs only as a child process")
	}
	d := databases[os.Getenv("STAMP_DB")]
	e := &env{T: t, d: d, dsn: os.Getenv("STAMP_DSN"), table: os.Getenv("STAMP_TABLE")}
	e.db = d.open(t, e.dsn)
	e.connect()
	work := func(db stamp.DB) func(context.Context) (string, error) {
		return func(ctx context.Context) (string, error) {
			if _, err := e.order(db, "1")(ctx); err != nil {
				t.Fatal(err)
			}
			os.Exit(42)
			return "", nil
		}
	}
	switch mode {
	case "do":
		_, _, _ = e.s.Do(t.Context(), request("k", "p"), work(e.db))
	case "tx":
		tx := e.begin()
		_, _, _ = e.s.InTx(t.Context(), tx, request("k", "p"), work(tx))
	}
}

var databases = map[string]database{}

// Do cannot tell whether the work happened, but the next call can look.
func testCrashAfterWork(e *env) {
	e.crash("do")
	e.wantOrders("1", 1)
	if _, _, err := e.s.Do(e.Context(), request("k", "p"), e.never); !errors.Is(err, stamp.ErrInProgress) {
		e.Fatalf("right after the crash: %v", err)
	}
	e.advance(stamp.DefaultLease)
	if _, _, err := e.s.Do(e.Context(), request("k", "q"), e.never); !errors.Is(err, stamp.ErrMismatch) {
		e.Fatalf("other parameters: %v", err)
	}
	v, replayed, err := e.s.Do(e.Context(), request("k", "p"), func(ctx context.Context) (string, error) {
		if !stamp.Recovered(ctx) {
			e.Error("not recovered")
		}
		e.wantOrders("1", 1)
		return "found 1", nil
	})
	if err != nil || replayed || v != "found 1" {
		e.Fatalf("%q, %v, %v", v, replayed, err)
	}
	if v, replayed, err = e.s.Do(e.Context(), request("k", "p"), e.never); err != nil || !replayed || v != "found 1" {
		e.Fatalf("%q, %v, %v", v, replayed, err)
	}
	e.wantOrders("1", 1)
}

// InTx leaves nothing behind, so the next call runs at once.
func testCrashInTx(e *env) {
	e.crash("tx")
	e.wantOrders("1", 0)
	tx := e.begin()
	if _, replayed, err := e.s.InTx(e.Context(), tx, request("k", "p"), func(ctx context.Context) (string, error) {
		if stamp.Recovered(ctx) {
			e.Error("recovered from a transaction that never committed")
		}
		return e.order(tx, "1")(ctx)
	}); err != nil || replayed {
		e.Fatal(replayed, err)
	}
	e.commit(tx)
	e.wantOrders("1", 1)
}

func testNoTables(e *env) {
	e.exec("DROP TABLE " + e.table)
	ctx := e.Context()
	req := request("k", "p")
	if _, _, err := e.s.Do(ctx, req, e.never); err == nil {
		e.Error("claim without a table")
	}
	if err := e.store.Complete(ctx, req, "a", stamp.Result{}, time.Hour); err == nil || errors.Is(err, stamp.ErrLost) {
		e.Errorf("complete without a table: %v", err)
	}
	if err := e.store.Release(ctx, req, "a"); err == nil {
		e.Error("release without a table")
	}
	if _, err := e.s.Purge(ctx); err == nil {
		e.Error("purge without a table")
	}
	_ = e.db.Close()
	if err := e.store.CreateTables(ctx); err == nil {
		e.Error("tables in a closed database")
	}
}

func testCorrupt(e *env) {
	if _, _, err := e.s.Do(e.Context(), request("k", "p"), e.order(e.db, "1")); err != nil {
		e.Fatal(err)
	}
	e.exec("UPDATE "+e.table+" SET fingerprint = $1", []byte("short"))
	if _, _, err := e.s.Do(e.Context(), request("k", "p"), e.never); err == nil || !strings.Contains(err.Error(), "wrong size") {
		e.Fatalf("short fingerprint: %v", err)
	}
}

// vanishing deletes all records before each read, as another call that
// releases the key at that moment would.
type vanishing struct {
	stamp.DB
	e     *env
	times int
	fail  bool
}

func (v *vanishing) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	if strings.HasPrefix(query, "SELECT") {
		if v.fail {
			query = "SELECT nothing"
			args = nil
		} else if v.times > 0 {
			v.times--
			v.e.exec("DELETE FROM " + v.e.table)
		}
	} else if v.times > 0 {
		// Another call holds the key again by the time of the next claim.
		_, _ = v.e.store.Claim(ctx, request("k", "p"), "other", time.Hour, time.Hour)
	}
	return v.DB.QueryRowContext(ctx, query, args...)
}

func testVanishingRecord(e *env) {
	v := &vanishing{DB: e.db, e: e}
	store, err := stamp.NewSQL(v, stamp.SQLConfig{Dialect: e.d.dialect, Table: e.table})
	if err != nil {
		e.Fatal(err)
	}
	claim := func() (stamp.Record, error) {
		return store.Claim(e.Context(), request("k", "p"), "a", time.Hour, time.Hour)
	}
	v.times = 100
	if rec, err := claim(); err != nil || rec.Owner == "a" || rec.State != stamp.InProgress || rec.Fingerprint != request("k", "p").Fingerprint {
		e.Fatalf("%+v, %v", rec, err)
	}
	v.times = 1
	if rec, err := claim(); err != nil || rec.Owner != "a" {
		e.Fatalf("%+v, %v", rec, err)
	}
	v.fail = true
	if _, err := claim(); err == nil {
		e.Fatal("read failure went unnoticed")
	}
}
