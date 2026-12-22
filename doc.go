// Package stamp makes API calls take effect once: a request that has been
// handled gets a stamp and is not handled again. A retry with the same
// idempotency key gets the recorded result of the first call.
//
// # Calls
//
// A [Request] names the caller (its Scope), the key that the client sends
// with every retry, and a [Fingerprint] of the parameters. [Stamper.Do] runs
// a function once for a request and replays its typed value. While the
// first call runs, others fail with [ErrInProgress]; the same key with
// other parameters fails with [ErrMismatch].
//
// # HTTP
//
// [Stamper.Middleware] does the same for net/http handlers and the
// Idempotency-Key header of draft-ietf-httpapi-idempotency-key-header-09.
//
// # States
//
// A key is claimed with a lease and an owner token, and then completed with
// a result or released for a retry. A claim whose lease expires, because its
// process stopped, is taken over by the next call with the same parameters,
// which [Recovered] tells about the unfinished attempt. A stale owner
// cannot overwrite the result of the new one. A completed key is remembered
// for Config.TTL.
//
// # Guarantees
//
// [Stamper.InTx] claims the key, runs the function and records its result in
// the caller's database transaction. They commit together, so the writes in
// that transaction happen exactly once.
//
// [Stamper.Do] and the middleware claim first, work, and record afterwards,
// for work outside the database. If the process stops between the work and
// the record, the work runs again after the lease: at least once, not
// exactly once. The function must check [Recovered], or pass the key on to
// the system that does the work.
//
// # Stores
//
// [NewMemory] keeps records in one process, [NewSQL] in PostgreSQL or SQLite
// through database/sql. Package stamptest checks other [Store]
// implementations.
package stamp
