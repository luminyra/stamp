// Package stamptest checks that a stamp.Store keeps its contract: one owner
// for each key, leases that expire, results that only the owner can record,
// mismatches that never replay, and retention, also under concurrent use.
// stamp runs it against its memory store, SQLite and PostgreSQL.
package stamptest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/stamp"
)

// Harness supplies the stores under test.
type Harness struct {
	// New returns an empty store.
	New func(t *testing.T) Backend
	// Synctest runs each test in a testing/synctest bubble, for stores that
	// need nothing outside the process.
	Synctest bool
	// Concurrency is how many goroutines the concurrency tests run. Zero
	// means 16.
	Concurrency int
}

// Backend is a store and its clock.
type Backend struct {
	Store stamp.Store
	// Advance lets time pass for the store: it may move the clock, or move
	// the times in all records back.
	Advance func(d time.Duration)
}

// Run runs the suite.
func Run(t *testing.T, h Harness) {
	if h.Concurrency == 0 {
		h.Concurrency = 16
	}
	for _, tt := range []struct {
		name string
		fn   func(*fixture)
	}{
		{"Claim", testClaim},
		{"Complete", testComplete},
		{"Results", testResults},
		{"Mismatch", testMismatch},
		{"Scopes", testScopes},
		{"Release", testRelease},
		{"Takeover", testTakeover},
		{"StaleOwner", testStaleOwner},
		{"LateOwner", testLateOwner},
		{"ReleaseAfterTakeover", testReleaseAfterTakeover},
		{"Retention", testRetention},
		{"Purge", testPurge},
		{"Canceled", testCanceled},
		{"Model", testModel},
		{"ConcurrentClaim", testConcurrentClaim},
		{"ConcurrentTakeover", testConcurrentTakeover},
		{"ConcurrentRelease", testConcurrentRelease},
		{"ConcurrentDo", testConcurrentDo},
	} {
		t.Run(tt.name, func(t *testing.T) {
			run := func(t *testing.T) {
				b := h.New(t)
				tt.fn(&fixture{T: t, Store: b.Store, advance: b.Advance, n: h.Concurrency})
			}
			if h.Synctest {
				synctest.Test(t, run)
			} else {
				run(t)
			}
		})
	}
}

const (
	lease = time.Hour
	ttl   = 24 * time.Hour
)

type fixture struct {
	*testing.T
	stamp.Store
	advance func(time.Duration)
	n       int
}

func request(key, params string) stamp.Request {
	return stamp.Request{Scope: "tenant", Key: key, Fingerprint: stamp.FingerprintBytes([]byte(params))}
}

func (f *fixture) claim(req stamp.Request, owner string) stamp.Record {
	f.Helper()
	rec, err := f.Claim(f.Context(), req, owner, lease, ttl)
	if err != nil {
		f.Fatalf("claim: %v", err)
	}
	return rec
}

// claimed claims req and checks that owner now holds it.
func (f *fixture) claimed(req stamp.Request, owner string, attempt int) {
	f.Helper()
	rec := f.claim(req, owner)
	if rec.Owner != owner || rec.State != stamp.InProgress || rec.Attempt != attempt || rec.Fingerprint != req.Fingerprint || len(rec.Result) != 0 {
		f.Fatalf("claim by %s: %+v, want attempt %d", owner, rec, attempt)
	}
}

// refused claims req in vain and checks the record that refused it.
func (f *fixture) refused(req stamp.Request, holder string, state stamp.State, result string) stamp.Record {
	f.Helper()
	rec := f.claim(req, "refused")
	if rec.Owner != holder || rec.State != state || string(rec.Result) != result {
		f.Fatalf("refused claim: %+v, want %s of %s with %q", rec, state, holder, result)
	}
	return rec
}

func (f *fixture) complete(req stamp.Request, owner, result string) {
	f.Helper()
	if err := f.Complete(f.Context(), req, owner, stamp.Result{Data: []byte(result)}, ttl); err != nil {
		f.Fatalf("complete by %s: %v", owner, err)
	}
}

func (f *fixture) lost(req stamp.Request, owner string) {
	f.Helper()
	if err := f.Complete(f.Context(), req, owner, stamp.Result{Data: []byte("stale")}, ttl); !errors.Is(err, stamp.ErrLost) {
		f.Fatalf("complete by %s: %v, want ErrLost", owner, err)
	}
}

func (f *fixture) release(req stamp.Request, owner string) {
	f.Helper()
	if err := f.Release(f.Context(), req, owner); err != nil {
		f.Fatalf("release by %s: %v", owner, err)
	}
}

func testClaim(f *fixture) {
	req := request("k", "p")
	f.claimed(req, "a", 1)
	if rec := f.refused(req, "a", stamp.InProgress, ""); rec.Lease <= 0 || rec.Lease > lease || rec.Attempt != 1 || rec.Fingerprint != req.Fingerprint {
		f.Fatalf("held record %+v", rec)
	}
	f.advance(lease / 2)
	if rec := f.refused(req, "a", stamp.InProgress, ""); rec.Lease <= 0 || rec.Lease > lease/2 {
		f.Fatalf("lease %v after half of it", rec.Lease)
	}
}

func testComplete(f *fixture) {
	req := request("k", "p")
	f.lost(req, "a")
	f.claimed(req, "a", 1)
	f.lost(req, "b")
	f.complete(req, "a", "result")
	f.refused(req, "a", stamp.Completed, "result")
	// As after an answer that was lost on the way.
	f.complete(req, "a", "result")
	f.lost(req, "b")
	f.release(req, "a")
	f.advance(2 * lease)
	f.refused(req, "a", stamp.Completed, "result")
}

func testResults(f *fixture) {
	all := make([]byte, 256)
	for i := range all {
		all[i] = byte(i)
	}
	for i, result := range [][]byte{nil, {}, all, bytes.Repeat(all, 4096)} {
		req := request(fmt.Sprint("k", i), "p")
		f.claimed(req, "a", 1)
		f.complete(req, "a", string(result))
		f.refused(req, "a", stamp.Completed, string(result))
	}
	req := request("omitted", "p")
	f.claimed(req, "a", 1)
	if err := f.Complete(f.Context(), req, "a", stamp.Result{Omitted: true}, ttl); err != nil {
		f.Fatal(err)
	}
	f.refused(req, "a", stamp.CompletedNoResult, "")
}

func testMismatch(f *fixture) {
	req, other := request("k", "p"), request("k", "q")
	f.claimed(req, "a", 1)
	check := func(state stamp.State, result string) {
		f.Helper()
		if rec := f.refused(other, "a", state, result); rec.Fingerprint != req.Fingerprint {
			f.Fatal("record lost its fingerprint")
		}
	}
	check(stamp.InProgress, "")
	// Other parameters do not take over an abandoned claim.
	f.advance(lease + time.Minute)
	check(stamp.InProgress, "")
	f.complete(req, "a", "result")
	check(stamp.Completed, "result")
}

func testScopes(f *fixture) {
	// Pairs that would collide if scope and key were joined, and strings
	// that need quoting.
	pairs := [][2]string{
		{"a", "b"}, {"b", "a"}, {"ab", "c"}, {"a", "bc"}, {"a:b", "c"}, {"a", "b:c"}, {"A", "b"}, {"a", "b "},
		{"a", `'; DROP TABLE stamp_keys; --`}, {"a", `"%_\?$1`}, {"租户", "键 🔑"},
		{strings.Repeat("s", stamp.MaxKeyLength), strings.Repeat("k", stamp.MaxKeyLength)},
	}
	req := func(i int) stamp.Request {
		return stamp.Request{Scope: pairs[i][0], Key: pairs[i][1], Fingerprint: stamp.FingerprintBytes([]byte("p"))}
	}
	for i := range pairs {
		f.claimed(req(i), fmt.Sprint("owner", i), 1)
	}
	for i := range pairs {
		f.complete(req(i), fmt.Sprint("owner", i), fmt.Sprint(i))
	}
	for i := range pairs {
		f.refused(req(i), fmt.Sprint("owner", i), stamp.Completed, fmt.Sprint(i))
	}
}

func testRelease(f *fixture) {
	req := request("k", "p")
	f.release(req, "a")
	f.claimed(req, "a", 1)
	f.release(req, "b")
	f.refused(req, "a", stamp.InProgress, "")
	f.release(req, "a")
	f.lost(req, "a")
	// Nothing happened, so the key is free for any parameters.
	f.claimed(request("k", "q"), "b", 1)
}

func testTakeover(f *fixture) {
	req := request("k", "p")
	for attempt := 1; attempt <= 3; attempt++ {
		owner := fmt.Sprint("owner", attempt)
		f.claimed(req, owner, attempt)
		f.refused(req, owner, stamp.InProgress, "")
		f.advance(lease + time.Minute)
	}
}

func testStaleOwner(f *fixture) {
	req := request("k", "p")
	f.claimed(req, "a", 1)
	f.advance(lease + time.Minute)
	f.claimed(req, "b", 2)
	f.lost(req, "a")
	f.release(req, "a")
	f.refused(req, "b", stamp.InProgress, "")
	f.complete(req, "b", "result of b")
	f.lost(req, "a")
	f.release(req, "a")
	f.refused(req, "b", stamp.Completed, "result of b")
}

func testLateOwner(f *fixture) {
	// Nobody took the key over, so the late result is the only one.
	req := request("k", "p")
	f.claimed(req, "a", 1)
	f.advance(lease + time.Minute)
	f.complete(req, "a", "late")
	f.refused(req, "a", stamp.Completed, "late")
}

func testReleaseAfterTakeover(f *fixture) {
	req := request("k", "p")
	f.claimed(req, "a", 1)
	f.advance(lease + time.Minute)
	f.claimed(req, "b", 2)
	f.release(req, "b")
	// The outcome of a is still unknown: the count goes on and the
	// parameters stay fixed.
	if rec := f.claim(request("k", "q"), "c"); rec.Owner == "c" || rec.Fingerprint != req.Fingerprint {
		f.Fatalf("other parameters took over: %+v", rec)
	}
	f.claimed(req, "c", 3)
}

func testRetention(f *fixture) {
	done, abandoned := request("done", "p"), request("abandoned", "p")
	f.claimed(done, "a", 1)
	f.claimed(abandoned, "a", 1)
	f.advance(lease / 2)
	f.complete(done, "a", "result")
	// Completing starts the retention again.
	f.advance(ttl - lease/4)
	f.refused(done, "a", stamp.Completed, "result")
	f.lost(abandoned, "a")
	f.claimed(request("abandoned", "q"), "b", 1)
	f.advance(lease / 2)
	f.lost(done, "a")
	f.claimed(request("done", "q"), "b", 1)
}

func testPurge(f *fixture) {
	purge := func(limit, want int) {
		f.Helper()
		n, err := f.Store.Purge(f.Context(), limit)
		if err != nil || n != want {
			f.Fatalf("purge %d: %d, %v, want %d", limit, n, err, want)
		}
	}
	purge(10, 0)
	for i := range 7 {
		req := request(fmt.Sprint("old", i), "p")
		f.claimed(req, "a", 1)
		if i%2 == 0 {
			f.complete(req, "a", "result")
		}
	}
	f.advance(ttl / 2)
	kept := request("kept", "p")
	f.claimed(kept, "a", 1)
	f.complete(kept, "a", "result")
	purge(10, 0)
	f.advance(ttl/2 + time.Minute)
	purge(3, 3)
	purge(3, 3)
	purge(3, 1)
	purge(3, 0)
	f.refused(kept, "a", stamp.Completed, "result")
}

func testCanceled(f *fixture) {
	ctx, cancel := context.WithCancel(f.Context())
	cancel()
	req := request("k", "p")
	if _, err := f.Claim(ctx, req, "a", lease, ttl); !errors.Is(err, context.Canceled) {
		f.Errorf("claim: %v", err)
	}
	f.claimed(req, "a", 1)
	if err := f.Complete(ctx, req, "a", stamp.Result{}, ttl); !errors.Is(err, context.Canceled) {
		f.Errorf("complete: %v", err)
	}
	if err := f.Release(ctx, req, "a"); !errors.Is(err, context.Canceled) {
		f.Errorf("release: %v", err)
	}
	if _, err := f.Store.Purge(ctx, 1); !errors.Is(err, context.Canceled) {
		f.Errorf("purge: %v", err)
	}
	f.refused(req, "a", stamp.InProgress, "")
}

// modelRecord is a record of the reference implementation.
type modelRecord struct {
	stamp.Record
	lease, expires time.Duration
}

// testModel runs random operations on the store and on a plain map. Time
// passes in hours, so the seconds that the test takes do not matter.
func testModel(f *fixture) {
	seed := rand.Uint64()
	f.Logf("seed %d", seed)
	rng := rand.New(rand.NewPCG(seed, 0))
	const minute = time.Minute
	model := map[string]*modelRecord{}
	now := time.Duration(0)
	live := func(key string) *modelRecord {
		if r := model[key]; r != nil && now < r.expires {
			return r
		}
		return nil
	}
	for step := range 600 {
		key := fmt.Sprint("k", rng.IntN(3))
		owner := fmt.Sprint("o", rng.IntN(4))
		req := request(key, fmt.Sprint("p", min(1, rng.IntN(5))))
		r := live(key)
		switch op := rng.IntN(10); {
		case op < 4:
			// A new owner token each time, as Stamper makes them.
			owner = fmt.Sprintf("%s-%d", owner, step)
			got := f.claim(req, owner)
			switch {
			case r == nil:
				r = &modelRecord{}
				model[key] = r
				fallthrough
			case r.State == stamp.InProgress && now >= r.lease && r.Fingerprint == req.Fingerprint:
				r.Record = stamp.Record{Owner: owner, Fingerprint: req.Fingerprint, State: stamp.InProgress, Attempt: r.Attempt + 1}
				r.lease, r.expires = now+lease, now+ttl
			}
			if got.Owner != r.Owner || got.State != r.State || got.Attempt != r.Attempt || got.Fingerprint != r.Fingerprint || !bytes.Equal(got.Result, r.Result) {
				f.Fatalf("step %d: claim %+v, want %+v", step, got, r.Record)
			}
		case op < 6:
			if r != nil && rng.IntN(3) > 0 {
				owner = r.Owner
			}
			result := fmt.Sprint("result", step)
			err := f.Complete(f.Context(), req, owner, stamp.Result{Data: []byte(result)}, ttl)
			if r == nil || r.Owner != owner {
				if !errors.Is(err, stamp.ErrLost) {
					f.Fatalf("step %d: stale complete: %v", step, err)
				}
				continue
			}
			if err != nil {
				f.Fatalf("step %d: complete: %v", step, err)
			}
			r.State, r.Result, r.expires = stamp.Completed, []byte(result), now+ttl
		case op < 8:
			if r != nil && rng.IntN(3) > 0 {
				owner = r.Owner
			}
			f.release(req, owner)
			if r != nil && r.Owner == owner && r.State == stamp.InProgress {
				if r.Attempt == 1 {
					delete(model, key)
				} else {
					r.lease = now
				}
			}
		case op < 9:
			// Never exactly at the end of a lease or retention.
			d := []time.Duration{7 * minute, 31 * minute, 67 * minute, 13*time.Hour + 3*minute}[rng.IntN(4)]
			now += d
			f.advance(d)
		default:
			want := 0
			for k, r := range model {
				if now >= r.expires {
					delete(model, k)
					want++
				}
			}
			if n, err := f.Store.Purge(f.Context(), 100); err != nil || n > want {
				f.Fatalf("step %d: purge %d, %v, want at most %d", step, n, err, want)
			}
		}
	}
}

// parallel runs fn in n goroutines that start together.
func (f *fixture) parallel(n int, fn func(i int)) {
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Go(func() {
			<-start
			fn(i)
		})
	}
	close(start)
	wg.Wait()
}

// winners claims req from many goroutines at once and returns the owners
// that hold it afterwards.
func (f *fixture) winners(req stamp.Request, attempt int) []string {
	var mu sync.Mutex
	var won []string
	f.parallel(f.n, func(i int) {
		owner := fmt.Sprintf("racer-%d-%d", attempt, i)
		rec, err := f.Claim(f.Context(), req, owner, lease, ttl)
		if err != nil {
			f.Errorf("claim: %v", err)
			return
		}
		if rec.Owner == owner {
			if rec.Attempt != attempt {
				f.Errorf("attempt %d, want %d", rec.Attempt, attempt)
			}
			mu.Lock()
			won = append(won, owner)
			mu.Unlock()
		}
	})
	return won
}

func testConcurrentClaim(f *fixture) {
	for i := range 10 {
		if won := f.winners(request(fmt.Sprint("k", i), "p"), 1); len(won) != 1 {
			f.Fatalf("winners %v", won)
		}
	}
}

func testConcurrentTakeover(f *fixture) {
	req := request("k", "p")
	f.claimed(req, "crashed", 1)
	for attempt := 2; attempt < 8; attempt++ {
		f.advance(lease + time.Minute)
		if won := f.winners(req, attempt); len(won) != 1 {
			f.Fatalf("attempt %d: winners %v", attempt, won)
		}
	}
	f.lost(req, "crashed")
}

func testConcurrentRelease(f *fixture) {
	// Claims, releases and claims again race; at most one call holds the key
	// at any time.
	req := request("k", "p")
	var holders, total atomic.Int64
	f.parallel(f.n, func(i int) {
		for j := range 20 {
			owner := fmt.Sprintf("%d-%d", i, j)
			rec, err := f.Claim(f.Context(), req, owner, lease, ttl)
			if err != nil {
				f.Errorf("claim: %v", err)
				return
			}
			if rec.Owner != owner {
				continue
			}
			total.Add(1)
			if holders.Add(1) != 1 {
				f.Error("two holders")
			}
			holders.Add(-1)
			if err := f.Release(f.Context(), req, owner); err != nil {
				f.Errorf("release: %v", err)
			}
		}
	})
	if total.Load() == 0 {
		f.Error("nobody held the key")
	}
}

var errFirst = errors.New("the first run fails and may be retried")

func testConcurrentDo(f *fixture) {
	s, err := stamp.New(f.Store, stamp.Config{})
	if err != nil {
		f.Fatal(err)
	}
	const keys = 5
	var runs [keys]atomic.Int64
	var fresh atomic.Int64
	f.parallel(f.n*keys, func(i int) {
		k := i % keys
		req := request(fmt.Sprint("k", k), "p")
		for {
			v, replayed, err := s.Do(f.Context(), req, func(context.Context) (string, error) {
				n := runs[k].Add(1)
				if n == 1 {
					return "", errFirst
				}
				time.Sleep(5 * time.Millisecond)
				return fmt.Sprintf("result %d of %d", n, k), nil
			})
			if err != nil {
				if !errors.Is(err, stamp.ErrInProgress) && !errors.Is(err, errFirst) {
					f.Errorf("do: %v", err)
					return
				}
				time.Sleep(2 * time.Millisecond)
				continue
			}
			if want := fmt.Sprintf("result 2 of %d", k); v != want {
				f.Errorf("value %q, want %q", v, want)
			}
			if !replayed {
				fresh.Add(1)
			}
			return
		}
	})
	for k := range runs {
		if n := runs[k].Load(); n != 2 {
			f.Errorf("key %d ran %d times", k, n)
		}
	}
	if fresh.Load() != keys {
		f.Errorf("%d fresh results", fresh.Load())
	}
}
