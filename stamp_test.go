package stamp_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/stamp"
)

func request(key, params string) stamp.Request {
	return stamp.Request{Scope: "tenant", Key: key, Fingerprint: stamp.FingerprintBytes([]byte(params))}
}

func newStamper(t testing.TB, store stamp.Store, cfg stamp.Config) *stamp.Stamper {
	t.Helper()
	if store == nil {
		store = newMemory(t, 1000)
	}
	s, err := stamp.New(store, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func value[T any](v T) func(context.Context) (T, error) {
	return func(context.Context) (T, error) { return v, nil }
}

// never returns a function that must not run.
func never[T any](t *testing.T) func(context.Context) (T, error) {
	return func(context.Context) (T, error) {
		t.Helper()
		t.Error("the function ran")
		var zero T
		return zero, nil
	}
}

func TestNew(t *testing.T) {
	m := newMemory(t, 1)
	for name, cfg := range map[string]stamp.Config{
		"negative lease":      {Lease: -1},
		"tiny lease":          {Lease: time.Microsecond},
		"TTL below the lease": {TTL: time.Second},
		"negative TTL":        {TTL: -1},
		"negative limit":      {MaxResult: -1},
	} {
		if _, err := stamp.New(m, cfg); !errors.Is(err, stamp.ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := stamp.New(nil, stamp.Config{}); !errors.Is(err, stamp.ErrInvalid) {
		t.Errorf("nil store: %v", err)
	}
	if _, err := stamp.New(m, stamp.Config{Lease: 48 * time.Hour}); err != nil {
		t.Errorf("a lease above the default TTL: %v", err)
	}
}

func TestDo(t *testing.T) {
	type receipt struct {
		ID     string
		Amount int
	}
	s := newStamper(t, nil, stamp.Config{})
	want := receipt{"r1", 500}
	got, replayed, err := s.Do(t.Context(), request("k", "p"), func(ctx context.Context) (receipt, error) {
		if stamp.Recovered(ctx) {
			t.Error("recovered on the first attempt")
		}
		if _, ok := ctx.Deadline(); !ok {
			t.Error("no deadline")
		}
		return want, nil
	})
	if err != nil || replayed || got != want {
		t.Fatalf("first call: %+v, %v, %v", got, replayed, err)
	}
	got, replayed, err = s.Do(t.Context(), request("k", "p"), never[receipt](t))
	if err != nil || !replayed || got != want {
		t.Fatalf("retry: %+v, %v, %v", got, replayed, err)
	}
	if _, replayed, err = s.Do(t.Context(), request("k", "q"), never[receipt](t)); !errors.Is(err, stamp.ErrMismatch) || replayed {
		t.Fatalf("other parameters: %v", err)
	}
	other := request("k", "q")
	other.Scope = "other tenant"
	if _, replayed, err = s.Do(t.Context(), other, value(want)); err != nil || replayed {
		t.Fatalf("other tenant: %v, %v", replayed, err)
	}
	// The recorded value does not decode as another type; it must not run
	// again, and the error must not show the value.
	_, replayed, err = s.Do(t.Context(), request("k", "p"), never[int](t))
	if !errors.Is(err, stamp.ErrNoResult) || replayed || strings.Contains(err.Error(), "r1") {
		t.Fatalf("other type: %v", err)
	}
}

func TestDoBytes(t *testing.T) {
	s := newStamper(t, nil, stamp.Config{})
	raw := []byte{0, 0xff, '"'}
	for _, wantReplay := range []bool{false, true} {
		got, replayed, err := s.Do(t.Context(), request("k", "p"), value(raw))
		if err != nil || replayed != wantReplay || string(got) != string(raw) {
			t.Fatalf("%q, %v, %v", got, replayed, err)
		}
	}
	// A named byte slice is not taken as it is.
	for range 2 {
		got, _, err := s.Do(t.Context(), request("json", "p"), value(json.RawMessage(`{"a":1}`)))
		if err != nil || string(got) != `{"a":1}` {
			t.Fatalf("%q, %v", got, err)
		}
	}
}

func TestDoInvalid(t *testing.T) {
	s := newStamper(t, nil, stamp.Config{})
	fp := stamp.FingerprintBytes(nil)
	for name, req := range map[string]stamp.Request{
		"no scope":       {Key: "k", Fingerprint: fp},
		"no key":         {Scope: "s", Fingerprint: fp},
		"no fingerprint": {Scope: "s", Key: "k"},
		"long scope":     {Scope: strings.Repeat("s", 256), Key: "k", Fingerprint: fp},
		"long key":       {Scope: "s", Key: strings.Repeat("k", 256), Fingerprint: fp},
		"not UTF-8":      {Scope: "s", Key: "\xff", Fingerprint: fp},
		"NUL":            {Scope: "s", Key: "a\x00b", Fingerprint: fp},
	} {
		if _, _, err := s.Do(t.Context(), req, never[int](t)); !errors.Is(err, stamp.ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestDoError(t *testing.T) {
	s := newStamper(t, nil, stamp.Config{})
	failure := errors.New("provider is down")
	_, _, err := s.Do(t.Context(), request("k", "p"), func(context.Context) (int, error) { return 0, failure })
	if err != failure {
		t.Fatalf("error %v", err)
	}
	// The key is free again, for any parameters.
	if v, replayed, err := s.Do(t.Context(), request("k", "q"), value(1)); err != nil || replayed || v != 1 {
		t.Fatalf("retry: %v, %v, %v", v, replayed, err)
	}
}

func TestDoInProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStamper(t, nil, stamp.Config{Lease: 1500 * time.Millisecond})
		go func() {
			_, _, _ = s.Do(t.Context(), request("k", "p"), func(context.Context) (int, error) {
				time.Sleep(1200 * time.Millisecond)
				return 7, nil
			})
		}()
		synctest.Wait()
		hint := func() time.Duration {
			_, _, err := s.Do(t.Context(), request("k", "p"), never[int](t))
			e, ok := errors.AsType[*stamp.InProgressError](err)
			if !ok || !errors.Is(err, stamp.ErrInProgress) || e.Error() != stamp.ErrInProgress.Error() {
				t.Fatalf("error %v", err)
			}
			return e.RetryAfter
		}
		if d := hint(); d != time.Second {
			t.Errorf("hint %v", d)
		}
		if _, _, err := s.Do(t.Context(), request("k", "q"), never[int](t)); !errors.Is(err, stamp.ErrMismatch) {
			t.Errorf("other parameters: %v", err)
		}
		time.Sleep(time.Second)
		if d := hint(); d != 500*time.Millisecond {
			t.Errorf("hint %v near the end of the lease", d)
		}
		time.Sleep(time.Second)
		if v, replayed, err := s.Do(t.Context(), request("k", "p"), never[int](t)); v != 7 || !replayed || err != nil {
			t.Errorf("replay: %v, %v, %v", v, replayed, err)
		}
	})
}

// After a crash, a panic or an uncertain outcome the key stays claimed until
// the lease expires, and the next call is told.
func TestDoRecovered(t *testing.T) {
	for name, first := range map[string]func(context.Context) (int, error){
		"panic":     func(context.Context) (int, error) { panic("bug") },
		"uncertain": func(context.Context) (int, error) { return 0, errors.Join(errors.New("timeout"), stamp.ErrUncertain) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newStamper(t, nil, stamp.Config{})
				func() {
					defer func() {
						if r := recover(); (r != nil) != (name == "panic") {
							t.Errorf("panic %v", r)
						}
					}()
					if _, _, err := s.Do(t.Context(), request("k", "p"), first); !errors.Is(err, stamp.ErrUncertain) {
						t.Errorf("error %v", err)
					}
				}()
				if _, _, err := s.Do(t.Context(), request("k", "p"), never[int](t)); !errors.Is(err, stamp.ErrInProgress) {
					t.Fatalf("before the lease ends: %v", err)
				}
				time.Sleep(stamp.DefaultLease)
				// The doubt survives a failure of the second attempt.
				for i := range 2 {
					_, _, err := s.Do(t.Context(), request("k", "p"), func(ctx context.Context) (int, error) {
						if !stamp.Recovered(ctx) {
							t.Error("not recovered")
						}
						if i == 0 {
							return 0, errors.New("try again")
						}
						return 1, nil
					})
					if (err != nil) != (i == 0) {
						t.Fatal(err)
					}
				}
			})
		})
	}
	if stamp.Recovered(t.Context()) {
		t.Error("recovered outside a call")
	}
}

func TestDoLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStamper(t, nil, stamp.Config{Lease: time.Second})
		slow := func(context.Context) (string, error) {
			time.Sleep(2 * time.Second)
			return "slow", nil
		}
		// Nobody took the key over, so the late value counts.
		if v, _, err := s.Do(t.Context(), request("late", "p"), slow); err != nil || v != "slow" {
			t.Fatalf("late: %v, %v", v, err)
		}
		// Here somebody does.
		go func() {
			time.Sleep(1500 * time.Millisecond)
			if v, _, err := s.Do(t.Context(), request("k", "p"), value("fast")); err != nil || v != "fast" {
				t.Errorf("takeover: %v, %v", v, err)
			}
		}()
		v, _, err := s.Do(t.Context(), request("k", "p"), slow)
		if v != "slow" || !errors.Is(err, stamp.ErrUnrecorded) || !errors.Is(err, stamp.ErrLost) {
			t.Fatalf("stale: %v, %v", v, err)
		}
		if v, replayed, err := s.Do(t.Context(), request("k", "p"), never[string](t)); v != "fast" || !replayed || err != nil {
			t.Fatalf("replay: %v, %v, %v", v, replayed, err)
		}
		// The context ends with the lease and says why.
		_, _, err = s.Do(t.Context(), request("ctx", "p"), func(ctx context.Context) (int, error) {
			<-ctx.Done()
			if !errors.Is(context.Cause(ctx), stamp.ErrLost) {
				t.Errorf("cause %v", context.Cause(ctx))
			}
			return 0, ctx.Err()
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	})
}

// A caller that goes away must not keep the outcome from being recorded.
func TestDoCanceled(t *testing.T) {
	s := newStamper(t, nil, stamp.Config{})
	ctx, cancel := context.WithCancel(t.Context())
	if _, _, err := s.Do(ctx, request("k", "p"), func(context.Context) (int, error) { cancel(); return 3, nil }); err != nil {
		t.Fatal(err)
	}
	if v, replayed, err := s.Do(t.Context(), request("k", "p"), never[int](t)); v != 3 || !replayed || err != nil {
		t.Fatalf("%v, %v, %v", v, replayed, err)
	}
	ctx, cancel = context.WithCancel(t.Context())
	if _, _, err := s.Do(ctx, request("f", "p"), func(ctx context.Context) (int, error) { cancel(); return 0, ctx.Err() }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if v, _, err := s.Do(t.Context(), request("f", "p"), value(4)); v != 4 || err != nil {
		t.Fatalf("%v, %v", v, err)
	}
}

func TestDoLargeResult(t *testing.T) {
	s := newStamper(t, nil, stamp.Config{MaxResult: 10})
	if v, _, err := s.Do(t.Context(), request("fits", "p"), value("12345678")); err != nil || v == "" {
		t.Fatal(err)
	}
	if _, replayed, err := s.Do(t.Context(), request("fits", "p"), never[string](t)); err != nil || !replayed {
		t.Fatal(err)
	}
	if v, _, err := s.Do(t.Context(), request("k", "p"), value("123456789")); err != nil || v != "123456789" {
		t.Fatalf("%v, %v", v, err)
	}
	if _, _, err := s.Do(t.Context(), request("k", "p"), never[string](t)); !errors.Is(err, stamp.ErrNoResult) {
		t.Fatal(err)
	}
	// What does not encode cannot be replayed either, but has happened.
	if v, _, err := s.Do(t.Context(), request("nan", "p"), value(math.Inf(1))); !errors.Is(err, stamp.ErrUnrecorded) || !math.IsInf(v, 1) {
		t.Fatalf("%v, %v", v, err)
	}
	if _, _, err := s.Do(t.Context(), request("nan", "p"), never[float64](t)); !errors.Is(err, stamp.ErrNoResult) {
		t.Fatal(err)
	}
}

// faulty is a store that fails on demand.
type faulty struct {
	stamp.Store
	claim, complete, release, purge error
	released                        atomic.Int64
	block                           bool
}

func (f *faulty) Claim(ctx context.Context, req stamp.Request, owner string, lease, ttl time.Duration) (stamp.Record, error) {
	if f.block {
		// The claim is made, but the answer does not arrive in time.
		if _, err := f.Store.Claim(ctx, req, owner, lease, ttl); err != nil {
			return stamp.Record{}, err
		}
		<-ctx.Done()
		return stamp.Record{}, ctx.Err()
	}
	if f.claim != nil {
		return stamp.Record{}, f.claim
	}
	return f.Store.Claim(ctx, req, owner, lease, ttl)
}

func (f *faulty) Complete(ctx context.Context, req stamp.Request, owner string, res stamp.Result, ttl time.Duration) error {
	if f.complete != nil {
		return f.complete
	}
	return f.Store.Complete(ctx, req, owner, res, ttl)
}

func (f *faulty) Release(ctx context.Context, req stamp.Request, owner string) error {
	f.released.Add(1)
	if f.release != nil {
		return f.release
	}
	return f.Store.Release(ctx, req, owner)
}

func (f *faulty) Purge(ctx context.Context, limit int) (int, error) {
	if f.purge != nil {
		return 3, f.purge
	}
	return f.Store.Purge(ctx, limit)
}

func TestStoreErrors(t *testing.T) {
	down := errors.New("store is down")
	f := &faulty{Store: newMemory(t, 10), claim: down}
	s := newStamper(t, f, stamp.Config{})
	if _, _, err := s.Do(t.Context(), request("k", "p"), never[int](t)); !errors.Is(err, down) {
		t.Fatalf("claim: %v", err)
	}
	f.claim, f.complete = nil, down
	if v, _, err := s.Do(t.Context(), request("k", "p"), value(1)); !errors.Is(err, down) || !errors.Is(err, stamp.ErrUnrecorded) || v != 1 {
		t.Fatalf("complete: %v, %v", v, err)
	}
	if f.released.Load() != 0 {
		t.Fatal("released work that was done")
	}
	f.release = down
	failure := errors.New("failure")
	if _, _, err := s.Do(t.Context(), request("r", "p"), func(context.Context) (int, error) { return 0, failure }); !errors.Is(err, down) || !errors.Is(err, failure) {
		t.Fatalf("release: %v", err)
	}
	f.purge = down
	if n, err := s.Purge(t.Context()); !errors.Is(err, down) || n != 3 {
		t.Fatalf("purge: %d, %v", n, err)
	}
}

// A claim whose answer was cut off is given back.
func TestClaimCutOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &faulty{Store: newMemory(t, 10), block: true}
		s := newStamper(t, f, stamp.Config{})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, _, err := s.Do(ctx, request("k", "p"), never[int](t)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		f.block = false
		if _, replayed, err := s.Do(t.Context(), request("k", "p"), value(1)); err != nil || replayed {
			t.Fatal(err)
		}
	})
}

// batches counts the calls of Purge.
type batches struct {
	stamp.Store
	left, calls int
}

func (b *batches) Purge(_ context.Context, limit int) (int, error) {
	n := min(limit, b.left)
	b.left -= n
	b.calls++
	return n, nil
}

func TestPurge(t *testing.T) {
	b := &batches{left: 1200}
	if n, err := newStamper(t, b, stamp.Config{}).Purge(t.Context()); n != 1200 || err != nil || b.calls != 3 {
		t.Fatalf("%d in %d batches, %v", n, b.calls, err)
	}
}

func TestInTxInvalid(t *testing.T) {
	if _, _, err := newStamper(t, nil, stamp.Config{}).InTx(t.Context(), new(sql.Tx), request("k", "p"), never[int](t)); !errors.Is(err, stamp.ErrInvalid) {
		t.Errorf("memory store: %v", err)
	}
	store, err := stamp.NewSQL(new(sql.DB), stamp.SQLConfig{Dialect: stamp.SQLite})
	if err != nil {
		t.Fatal(err)
	}
	s := newStamper(t, store, stamp.Config{})
	if _, _, err := s.InTx(t.Context(), nil, request("k", "p"), never[int](t)); !errors.Is(err, stamp.ErrInvalid) {
		t.Errorf("nil transaction: %v", err)
	}
	if _, _, err := s.InTx(t.Context(), new(sql.Tx), stamp.Request{}, never[int](t)); !errors.Is(err, stamp.ErrInvalid) {
		t.Errorf("empty request: %v", err)
	}
}

func TestNewSQL(t *testing.T) {
	db := new(sql.DB)
	for name, tt := range map[string]struct {
		db  stamp.DB
		cfg stamp.SQLConfig
	}{
		"nil database":  {nil, stamp.SQLConfig{Dialect: stamp.Postgres}},
		"transaction":   {new(sql.Tx), stamp.SQLConfig{Dialect: stamp.Postgres}},
		"no dialect":    {db, stamp.SQLConfig{}},
		"other dialect": {db, stamp.SQLConfig{Dialect: "mysql"}},
		"injection":     {db, stamp.SQLConfig{Dialect: stamp.Postgres, Table: "a; DROP TABLE b"}},
		"three parts":   {db, stamp.SQLConfig{Dialect: stamp.Postgres, Table: "a.b.c"}},
		"long name":     {db, stamp.SQLConfig{Dialect: stamp.Postgres, Table: strings.Repeat("t", 51)}},
		"SQLite schema": {db, stamp.SQLConfig{Dialect: stamp.SQLite, Table: "a.b"}},
	} {
		if _, err := stamp.NewSQL(tt.db, tt.cfg); !errors.Is(err, stamp.ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, d := range []stamp.Dialect{stamp.Postgres, stamp.SQLite} {
		s, err := stamp.NewSQL(db, stamp.SQLConfig{Dialect: d, Table: "keys"})
		if err != nil {
			t.Fatal(err)
		}
		ddl := s.Schema()
		ddl[0] = ""
		for _, stmt := range append(s.Schema(), "") {
			if strings.ContainsAny(stmt, "{}") || stmt != "" && !strings.Contains(stmt, "IF NOT EXISTS") {
				t.Errorf("%s: %s", d, stmt)
			}
		}
		if s.Schema()[0] == "" {
			t.Error("Schema returns the store's own slice")
		}
	}
}

func TestFingerprint(t *testing.T) {
	type params struct {
		A string
		B map[string]int
		C float64 `json:",omitzero"`
	}
	of := func(op string, v any) stamp.Fingerprint {
		fp, err := stamp.FingerprintOf(op, v)
		if err != nil {
			t.Fatal(err)
		}
		return fp
	}
	m := map[string]int{"x": 1, "y": 2, "z": 3, "w": 4, "v": 5}
	base := of("op", params{A: "a", B: m})
	for range 20 {
		if of("op", params{A: "a", B: m}) != base {
			t.Fatal("not deterministic")
		}
	}
	for name, fp := range map[string]stamp.Fingerprint{
		"operation": of("op2", params{A: "a", B: m}),
		"field":     of("op", params{A: "b", B: m}),
		"map":       of("op", params{A: "a", B: map[string]int{"x": 1}}),
		"new field": of("op", params{A: "a", B: m, C: 1}),
	} {
		if fp == base {
			t.Errorf("%s does not count", name)
		}
	}
	if _, err := stamp.FingerprintOf("op", func() {}); err == nil {
		t.Error("encoded a function")
	}
	// Replacing invalid UTF-8 would make these two equal.
	for _, s := range []string{"\xff", "\xfe"} {
		if _, err := stamp.FingerprintOf("op", s); err == nil {
			t.Errorf("encoded %q", s)
		}
	}
	if _, err := stamp.FingerprintOf("op", time.Second); err != nil {
		t.Errorf("duration: %v", err)
	}
	fb := stamp.FingerprintBytes
	if fb([]byte("ab"), []byte("c")) == fb([]byte("a"), []byte("bc")) || fb() == fb(nil) || fb(nil) == fb(nil, nil) {
		t.Error("boundaries do not count")
	}
}

func TestErrorStatus(t *testing.T) {
	for err, want := range map[error]int{stamp.ErrInProgress: 409, stamp.ErrMismatch: 422, stamp.ErrNoResult: 410, &stamp.InProgressError{}: 409} {
		e, ok := errors.AsType[interface {
			error
			HTTPStatus() int
		}](err)
		if !ok || e.HTTPStatus() != want {
			t.Errorf("%v: want status %d", err, want)
		}
	}
}
