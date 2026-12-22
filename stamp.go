package stamp

import (
	"cmp"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Defaults of [Config].
const (
	DefaultLease     = time.Minute
	DefaultTTL       = 24 * time.Hour
	DefaultMaxResult = 1 << 20
)

const (
	// settleTimeout bounds recording or releasing a claim once the function
	// returned, when its context may have ended.
	settleTimeout = 5 * time.Second
	// retryHint is the longest wait that an InProgressError suggests.
	retryHint = time.Second
	// purgeBatch is how many records Purge removes at a time.
	purgeBatch = 500
)

// Config configures a [Stamper]. The zero value uses the defaults.
type Config struct {
	// Lease is how long a call may hold a key without finishing. Once it
	// expires, a retry takes the key over and runs the function again, so
	// set it well above the longest time that the function takes. The
	// function's context ends with the lease. It is [DefaultLease] when zero
	// and at least a millisecond otherwise.
	Lease time.Duration
	// TTL is how long a completed key is remembered; afterwards the key
	// counts as new. Clients must not retry for longer than that. It is
	// [DefaultTTL] when zero, and at least Lease.
	TTL time.Duration
	// MaxResult is the largest encoded result in bytes to keep. A call with
	// a larger one succeeds and is not run again, but its retries fail with
	// [ErrNoResult]. It is [DefaultMaxResult] when zero.
	MaxResult int
}

// Stamper runs calls once for each key and replays their results. It is
// safe for concurrent use.
type Stamper struct {
	store Store
	cfg   Config
}

// New returns a Stamper that keeps its records in store. It fails with
// [ErrInvalid] for a nil store or an invalid cfg.
func New(store Store, cfg Config) (*Stamper, error) {
	if store == nil {
		return nil, invalid("nil store")
	}
	cfg.Lease = cmp.Or(cfg.Lease, DefaultLease)
	cfg.TTL = cmp.Or(cfg.TTL, max(DefaultTTL, cfg.Lease))
	cfg.MaxResult = cmp.Or(cfg.MaxResult, DefaultMaxResult)
	switch {
	case cfg.Lease < time.Millisecond:
		return nil, invalid("lease of %v", cfg.Lease)
	case cfg.TTL < cfg.Lease:
		return nil, invalid("TTL of %v is shorter than the lease of %v", cfg.TTL, cfg.Lease)
	case cfg.MaxResult < 0:
		return nil, invalid("result limit of %d", cfg.MaxResult)
	}
	return &Stamper{store: store, cfg: cfg}, nil
}

// Do runs fn once for the key of req and returns its value. A later call
// with the same request returns the recorded value, with replayed true, and
// does not run fn.
//
// The value is recorded as JSON, except that a []byte is recorded as it is.
// A replayed value has been through that encoding, so it lacks unexported
// fields.
//
// If fn returns an error, Do releases the key and returns the error: the
// next call runs fn again. So an error must mean that running fn again is
// safe. Return a refusal that retries should see again, such as a declined
// card, as a value. If it is unknown whether the work happened, return an
// error that wraps [ErrUncertain].
//
// Do fails without running fn with [ErrInProgress] while another call holds
// the key, [ErrMismatch] if the key was used with another fingerprint,
// [ErrNoResult] if the call completed but its result cannot be replayed, or
// the error of the store. If fn succeeds but its value cannot be recorded,
// Do returns the value with an error that matches [ErrUnrecorded].
//
// The claim is made before fn runs and the value recorded after it returns,
// in separate steps, so Do alone cannot promise that the work happens
// exactly once. If the process stops in between, the lease expires and the
// next call runs fn again, with [Recovered] true: fn must then find out
// whether the work happened, or pass the key on to a system that does. The
// context of fn ends with the lease; fn must stop when it does, or it may
// run at the same time as a retry. When the work is in the same database as
// the records, use [Stamper.InTx], which has none of these gaps.
//
// If fn panics, the key stays claimed until the lease expires, as after a
// crash.
func (s *Stamper) Do[T any](ctx context.Context, req Request, fn func(context.Context) (T, error)) (value T, replayed bool, err error) {
	c, rec, err := s.begin(ctx, req)
	if err != nil {
		return value, false, err
	}
	if c == nil {
		value, err = decode[T](rec.Result)
		return value, err == nil, err
	}
	defer c.cancel()
	value, err = fn(c.ctx)
	if err != nil {
		if !errors.Is(err, ErrUncertain) {
			err = join(err, c.release())
		}
		return value, false, err
	}
	res, err := encode(value, s.cfg.MaxResult)
	if err = join(err, c.complete(res)); err != nil {
		err = fmt.Errorf("%w: %w", ErrUnrecorded, err)
	}
	return value, false, err
}

// InTx is [Stamper.Do] inside the caller's transaction: the claim, what fn
// writes through tx and the result commit together or not at all, so the
// writes happen exactly once however often the call is retried. The store
// must be a [TxStore], such as [SQL], on the database of tx.
//
// The caller commits tx after InTx returns, also after a replay, and only
// then answers its client. Until tx commits, nothing has happened: if the
// process stops, or Commit fails, the next call runs fn. Effects of fn
// outside tx are not covered.
//
// If fn fails or its value cannot be recorded, InTx undoes what fn wrote,
// by rolling back to a savepoint, and returns the error; the caller may roll
// tx back or go on with it. InTx never returns [ErrUnrecorded], and
// [ErrUncertain] has no special meaning. The context of fn has no deadline
// of its own.
//
// On PostgreSQL, a call whose key another open transaction holds waits for
// that transaction to end, and then replays its result or runs fn; bound the
// wait with ctx. At the isolation levels above read committed it fails with
// a serialization error instead; retry the transaction. Transactions that
// take several keys must take them in the same order, or they may deadlock.
// On SQLite, which
// has one writer at a time, begin the transaction as an immediate one.
func (s *Stamper) InTx[T any](ctx context.Context, tx *sql.Tx, req Request, fn func(context.Context) (T, error)) (value T, replayed bool, err error) {
	store, ok := s.store.(TxStore)
	if !ok {
		return value, false, invalid("%T cannot join a transaction", s.store)
	}
	if tx == nil {
		return value, false, invalid("nil transaction")
	}
	if err := req.validate(); err != nil {
		return value, false, err
	}
	if _, err := tx.ExecContext(ctx, "SAVEPOINT stamp"); err != nil {
		return value, false, fmt.Errorf("stamp: savepoint: %w", err)
	}
	done := false
	// Also on a panic, so that a caller who recovers and commits does not
	// commit a claim without a result.
	defer func() {
		if !done {
			err = join(err, rollback(ctx, tx))
		}
	}()
	var zero T
	value, replayed, err = s.inTx(ctx, store.WithTx(tx), req, fn)
	if err != nil {
		return zero, false, err
	}
	if _, err := tx.ExecContext(ctx, "RELEASE SAVEPOINT stamp"); err != nil {
		return zero, false, fmt.Errorf("stamp: release savepoint: %w", err)
	}
	done = true
	return value, replayed, nil
}

func (s *Stamper) inTx[T any](ctx context.Context, store Store, req Request, fn func(context.Context) (T, error)) (value T, replayed bool, err error) {
	owner := rand.Text()
	rec, err := store.Claim(ctx, req, owner, s.cfg.Lease, s.cfg.TTL)
	if err != nil {
		return value, false, fmt.Errorf("stamp: claim: %w", err)
	}
	if rec.Owner != owner {
		if err := refusal(rec, req); err != nil {
			return value, false, err
		}
		value, err = decode[T](rec.Result)
		return value, err == nil, err
	}
	if value, err = fn(withAttempt(ctx, rec.Attempt)); err != nil {
		return value, false, err
	}
	res, err := encode(value, s.cfg.MaxResult)
	if err != nil {
		return value, false, err
	}
	if err := store.Complete(ctx, req, owner, res, s.cfg.TTL); err != nil {
		return value, false, fmt.Errorf("stamp: complete: %w", err)
	}
	return value, false, nil
}

// rollback undoes what happened in tx since its savepoint.
func rollback(ctx context.Context, tx *sql.Tx) error {
	ctx, cancel := settleContext(ctx)
	defer cancel()
	_, err := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT stamp")
	if err == nil {
		_, err = tx.ExecContext(ctx, "RELEASE SAVEPOINT stamp")
	}
	if err == nil || errors.Is(err, sql.ErrTxDone) {
		return nil // a transaction that ended has undone everything
	}
	return fmt.Errorf("stamp: roll back to savepoint: %w", err)
}

// Purge removes the records whose retention has ended, in batches, and
// returns how many it removed. Such records have no effect any more, so it
// only frees space; run it from time to time. Several processes may purge
// at once. A [Memory] store removes its records by itself.
func (s *Stamper) Purge(ctx context.Context) (int, error) {
	total := 0
	for {
		n, err := s.store.Purge(ctx, purgeBatch)
		total += n
		if err != nil {
			return total, fmt.Errorf("stamp: purge: %w", err)
		}
		if n < purgeBatch {
			return total, nil
		}
	}
}

type attemptKey struct{}

func withAttempt(ctx context.Context, attempt int) context.Context {
	return context.WithValue(ctx, attemptKey{}, attempt)
}

// Recovered reports, for the context of a function that a [Stamper] runs or
// of a request that its middleware passes on, whether an earlier attempt
// with the same key and parameters started and never reported an outcome:
// its process stopped, it panicked, it outlived its lease or it returned
// [ErrUncertain]. Its work may have happened, in whole or in part. Before
// doing the work again, find out, for example by looking for its effects.
func Recovered(ctx context.Context) bool {
	n, _ := ctx.Value(attemptKey{}).(int)
	return n > 1
}

// claim is a key that this call holds.
type claim struct {
	s     *Stamper
	req   Request
	owner string
	// ctx is for the work and ends with the lease.
	ctx    context.Context
	cancel context.CancelFunc
}

// begin claims the key of req. It returns a claim if the work is to be done,
// or the completed record whose result is to be replayed.
func (s *Stamper) begin(ctx context.Context, req Request) (*claim, Record, error) {
	if err := req.validate(); err != nil {
		return nil, Record{}, err
	}
	// The local deadline starts before the store starts the lease, so it
	// never ends after it.
	ctx, cancel := context.WithTimeoutCause(ctx, s.cfg.Lease, errLease)
	c := &claim{s: s, req: req, owner: rand.Text(), ctx: ctx, cancel: cancel}
	rec, err := s.store.Claim(ctx, req, c.owner, s.cfg.Lease, s.cfg.TTL)
	if err != nil {
		err = fmt.Errorf("stamp: claim: %w", err)
		if ctx.Err() != nil {
			// The store may have made the claim before the call was cut off.
			err = join(err, c.release())
		}
		cancel()
		return nil, Record{}, err
	}
	if rec.Owner != c.owner {
		cancel()
		return nil, rec, refusal(rec, req)
	}
	c.ctx = withAttempt(ctx, rec.Attempt)
	return c, Record{}, nil
}

var errLease = fmt.Errorf("%w: its lease expired", ErrLost)

// refusal returns why a call must not run or be answered from rec, or nil if
// rec holds its result.
func refusal(rec Record, req Request) error {
	switch {
	case rec.Fingerprint != req.Fingerprint:
		return ErrMismatch
	case rec.State == InProgress:
		return &InProgressError{RetryAfter: min(rec.Lease, retryHint)}
	case rec.State != Completed:
		return ErrNoResult
	}
	return nil
}

func (c *claim) complete(res Result) error {
	ctx, cancel := settleContext(c.ctx)
	defer cancel()
	if err := c.s.store.Complete(ctx, c.req, c.owner, res, c.s.cfg.TTL); err != nil {
		return fmt.Errorf("stamp: complete: %w", err)
	}
	return nil
}

func (c *claim) release() error {
	ctx, cancel := settleContext(c.ctx)
	defer cancel()
	if err := c.s.store.Release(ctx, c.req, c.owner); err != nil {
		return fmt.Errorf("stamp: release: %w", err)
	}
	return nil
}

func settleContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
}

// join is errors.Join, but returns a single error as it is.
func join(a, b error) error {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return errors.Join(a, b)
}

// encode encodes v, leaving out a result above limit. If v does not encode,
// the result is marked as omitted, since the work is done nevertheless.
func encode(v any, limit int) (Result, error) {
	data, ok := v.([]byte)
	if !ok {
		var err error
		if data, err = json.Marshal(v); err != nil {
			return Result{Omitted: true}, fmt.Errorf("stamp: encode result: %w", err)
		}
	}
	if len(data) > limit {
		return Result{Omitted: true}, nil
	}
	return Result{Data: data}, nil
}

func decode[T any](data []byte) (T, error) {
	var v T
	if p, ok := any(&v).(*[]byte); ok {
		*p = data
		return v, nil
	}
	if json.Unmarshal(data, &v) != nil {
		// The decoder's error may quote the result.
		var zero T
		return zero, fmt.Errorf("%w: it does not decode as %T", ErrNoResult, zero)
	}
	return v, nil
}
