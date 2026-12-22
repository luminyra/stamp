package stamp

import (
	"context"
	"database/sql"
	"time"
)

// Store keeps the records of keys. [NewMemory] and [NewSQL] return stores;
// package stamptest checks other implementations. The methods must be safe
// for concurrent use, and each must be atomic. [Stamper] validates the
// arguments it passes.
//
// A record belongs to one (Scope, Key) pair. It is live until its retention
// ends, ttl after the last successful Claim or Complete; a store must treat
// a record that is no longer live as absent.
type Store interface {
	// Claim takes the key of req for owner if it has no live record, or if
	// the live record is in progress, its lease has expired and its
	// fingerprint is req's. The claim is recorded as InProgress with a new
	// lease and retention, and with Attempt 1 for a new record or one more
	// than that of the claim it takes over. Claim returns the resulting
	// record: the caller holds the key if and only if Record.Owner is owner.
	// Otherwise the record is unchanged.
	Claim(ctx context.Context, req Request, owner string, lease, ttl time.Duration) (Record, error)

	// Complete records the result of owner's claim and keeps it for ttl. It
	// fails with ErrLost, changing nothing, if owner does not hold the key.
	// A claim whose lease expired is still owner's until another call takes
	// it over. Completing a claim again is not an error.
	Complete(ctx context.Context, req Request, owner string, res Result, ttl time.Duration) error

	// Release gives up owner's unfinished claim. The first attempt's record
	// is removed. That of a later attempt stays, with its lease ended, since
	// the outcome of an earlier attempt is still unknown. Release does
	// nothing if owner holds no unfinished claim of the key.
	Release(ctx context.Context, req Request, owner string) error

	// Purge removes up to limit records whose retention has ended, and
	// returns how many it removed.
	Purge(ctx context.Context, limit int) (int, error)
}

// TxStore is a [Store] whose records can take part in a caller's
// transaction, as [Stamper.InTx] needs.
type TxStore interface {
	Store
	// WithTx returns the store with its statements run in tx.
	WithTx(tx *sql.Tx) Store
}

// State is the state of a key's record.
type State string

const (
	// InProgress is the state of a claimed key.
	InProgress State = "in_progress"
	// Completed is the state of a key whose result is recorded.
	Completed State = "completed"
	// CompletedNoResult is the state of a key whose call completed with a
	// result that was not kept.
	CompletedNoResult State = "completed_no_result"
)

// Record is what a [Store] holds for a key.
type Record struct {
	// Owner is the token of the call that claimed the key last.
	Owner string
	// Fingerprint is the fingerprint of the claiming request.
	Fingerprint Fingerprint
	// State is the state of the key.
	State State
	// Attempt counts the claims since the record was made, from 1. Above 1,
	// earlier attempts ended without completing or releasing the key.
	Attempt int
	// Lease is the rest of an InProgress record's lease, or 0 if it expired.
	Lease time.Duration
	// Result is the recorded result of a Completed record.
	Result []byte
}

// Result is the outcome that [Store.Complete] records.
type Result struct {
	// Data is the encoded result.
	Data []byte
	// Omitted reports that the result was not kept; Data is then empty.
	Omitted bool
}

func (r Result) state() State {
	if r.Omitted {
		return CompletedNoResult
	}
	return Completed
}
