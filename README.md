<img align="right" src="https://images.luminyra.dev/luminyra/github/stamp/logo-v6.webp" alt="A red stamp and a single check mark." width="96" height="96">

# stamp

[![Go Reference](https://pkg.go.dev/badge/github.com/luminyra/stamp.svg)](https://pkg.go.dev/github.com/luminyra/stamp)
[![CI](https://github.com/luminyra/stamp/actions/workflows/ci.yml/badge.svg)](https://github.com/luminyra/stamp/actions/workflows/ci.yml)
[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/doc/devel/release)

stamp gives an API idempotency keys. A client that timed out cannot know whether its order was placed, so it sends the request again with the same key. Like a clerk who stamps each form that has been dealt with, stamp recognizes the key, does not handle the request again, and hands back the first answer.

- **Run once, replay the result.** `Do` runs a function once for each key and gives retries its typed result. A duplicate that arrives while the first call runs is refused with a hint when to come back.
- **No silent mix-ups.** Every request carries a scope, so one tenant cannot read another's response, and a fingerprint of its parameters, so a reused key fails instead of replaying the wrong answer. stamp refuses a request without either.
- **Atomic with your data.** `InTx` puts the claim, your writes and the result in your own `*sql.Tx`. They commit together or not at all.
- **Honest about crashes.** For work outside the database, a claim has a lease and an owner token. When a process dies, a retry takes over and is told that the earlier attempt may have done something.
- **HTTP middleware.** The `Idempotency-Key` header as in the current IETF draft, with its status codes and problem documents, and limits on bodies and stored responses.
- **Only the standard library.** Records live in PostgreSQL or SQLite through `database/sql`, with the driver you already use, or in memory.

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/stamp/cover.webp" alt="A rubber stamp leaves a single check mark on an order slip beside an ink pad." width="640"></p>

## Contents

- [When to use it](#when-to-use-it) · [When not to use it](#when-not-to-use-it) · [Install](#install) · [Getting started](#getting-started)
- [Common tasks](#common-tasks) · [What happens after a crash](#what-happens-after-a-crash) · [How it works](#how-it-works) · [API at a glance](#api-at-a-glance) · [Development](#development)

## When to use it

Use stamp for operations that clients retry and that must not happen twice: placing an order, charging a card, sending a message, starting a job. It fits when the operation writes several rows, calls other systems, or must give the retry the same response as the first request.

## When not to use it

- **The operation creates one row.** Put a unique key on that row, such as `UNIQUE (tenant_id, idempotency_key)`, and on a conflict read the row and return it. That is one statement in one table, it never expires, and there is no second record that can disagree with the first. Store a hash of the parameters next to the key if clients may reuse keys by mistake.
- **You consume messages from a broker.** Deduplicating deliveries belongs to the consumer, which knows the message ID, its consumer group and when to acknowledge. Use what your messaging library offers, or record the message ID in the transaction of the handler.
- **The operation is idempotent already**, such as setting a field to a value, or a `PUT` that replaces a resource.
- **The work outlasts a request.** Record a job under the key, answer 202, and let a worker with its own state do the rest.
- **You need a lock.** A lease ends when its time is up, whether or not the work has stopped.

Compared with middleware that caches responses in Redis, stamp can commit the key with your data, and it treats a crash in the middle as a case of its own. It has no Redis store. `golang.org/x/sync/singleflight` merges concurrent calls within one process and forgets them at once; it does not help a client that retries a minute later.

## Install

```sh
go get github.com/luminyra/stamp@main
```

No version has been released yet, so this installs the latest commit. stamp requires Go 1.27 or later and imports only the standard library.

## Getting started

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/luminyra/stamp"
)

type Order struct {
	Item  string
	Count int
}

func main() {
	store, err := stamp.NewMemory(10_000)
	if err != nil {
		log.Fatal(err)
	}
	keys, err := stamp.New(store, stamp.Config{})
	if err != nil {
		log.Fatal(err)
	}

	orders := 0
	place := func(tenant, key string, o Order) {
		fp, err := stamp.FingerprintOf("place order", o)
		if err != nil {
			log.Fatal(err)
		}
		req := stamp.Request{Scope: tenant, Key: key, Fingerprint: fp}
		id, replayed, err := keys.Do(context.Background(), req, func(context.Context) (string, error) {
			orders++
			return fmt.Sprintf("order-%d", orders), nil
		})
		fmt.Printf("%q replayed=%v err=%v\n", id, replayed, err)
	}

	place("acme", "k1", Order{"tea", 2})
	place("acme", "k1", Order{"tea", 2})   // a retry
	place("acme", "k1", Order{"tea", 3})   // the same key for another order
	place("globex", "k1", Order{"tea", 3}) // another tenant
}
```

```text
"order-1" replayed=false err=<nil>
"order-1" replayed=true err=<nil>
"" replayed=false err=stamp: key was used with different parameters
"order-2" replayed=false err=<nil>
```

Make one `Stamper` and share it: it is safe for concurrent use.

<a href="https://images.luminyra.dev/luminyra/github/stamp/demo.webp"><img src="https://images.luminyra.dev/luminyra/github/stamp/demo.webp" alt="For acme, key k1 creates order-1 for two teas. A retry replays it and three teas are rejected. The same key creates order-2 for globex." width="960"></a>

## Common tasks

### Keep records in a database

```go
store, err := stamp.NewSQL(db, stamp.SQLConfig{Dialect: stamp.Postgres}) // db is your *sql.DB
if err != nil {
	return err
}
if err := store.CreateTables(ctx); err != nil { // or put store.Schema() in a migration
	return err
}
keys, err := stamp.New(store, stamp.Config{})
```

The dialects are `stamp.Postgres` (version 12 or later) and `stamp.SQLite` (3.42 or later). The tests run on PostgreSQL 18 with pgx and on SQLite with modernc.org/sqlite. `SQLConfig.Table` changes the table name, `stamp_keys` by default. The database's clock measures leases, so the clocks of your servers need not agree.

`NewMemory(limit)` suits tests and programs with a single process. When it is full it refuses new keys with `ErrFull` instead of forgetting old ones.

### Commit the key with your data

When the work is in the same database as the records, use `InTx`. This is the only way to get each effect exactly once:

```go
tx, err := db.BeginTx(ctx, nil)
if err != nil {
	return Receipt{}, err
}
defer tx.Rollback()
receipt, _, err := keys.InTx(ctx, tx, req, func(ctx context.Context) (Receipt, error) {
	return placeOrder(ctx, tx, order) // several writes, all through tx
})
if err != nil {
	return Receipt{}, err
}
if err := tx.Commit(); err != nil {
	return Receipt{}, err // nothing happened, or the retry finds the receipt
}
return receipt, nil
```

Commit after a replay, too, and answer the client only after the commit. If the function fails, `InTx` undoes its writes with a savepoint, so your transaction stays usable. On PostgreSQL, a duplicate waits for the transaction that holds the key and then replays its result; bound the wait with the context. On SQLite, open the database so that transactions begin as immediate ones, for example with `_txlock=immediate`.

### Call another system

`Do` claims the key, runs the function, and records the result, in three separate steps. A process can stop between any two of them, so pass the key on, or look before you act:

```go
receipt, replayed, err := keys.Do(ctx, req, func(ctx context.Context) (Receipt, error) {
	if stamp.Recovered(ctx) {
		// An earlier attempt ended without an outcome. Did it charge?
		if r, ok, err := provider.FindCharge(ctx, reference); err != nil || ok {
			return r, err
		}
	}
	r, err := provider.Charge(ctx, reference, amount) // the provider knows the reference, too
	switch {
	case errors.Is(err, provider.ErrDeclined):
		return Receipt{Declined: true}, nil // an answer that retries should see again
	case errors.Is(err, provider.ErrRateLimited):
		return Receipt{}, err // nothing happened, so a retry may run at once
	case err != nil:
		return Receipt{}, fmt.Errorf("charge: %w: %w", stamp.ErrUncertain, err) // it may have happened
	}
	return r, nil
})
```

What the function returns decides what becomes of the key:

| The function | The key | The next call |
| --- | --- | --- |
| returns a value | completed | replays the value |
| returns an error | released | runs the function |
| returns an error that wraps `ErrUncertain` | claimed until the lease expires | runs the function then, with `Recovered` true |
| panics, or its process stops | claimed until the lease expires | runs the function then, with `Recovered` true |

Set `Config.Lease` well above the longest time that the work takes; it is a minute by default. The function's context ends with the lease. A function that ignores its context can still be running when a retry takes over.

### Answer HTTP requests

```go
tenant := func(r *http.Request) (string, error) { return auth.Tenant(r.Context()) }

idempotent := keys.Middleware(tenant, stamp.HTTPConfig{Docs: "https://developer.example.com/idempotency"})
mux.Handle("POST /orders", authenticate(idempotent(createOrder)))
```

The scope function is an argument of its own, so that it cannot be forgotten. Return who the authentication says is calling, never something the caller can choose. Authentication and rate limits go outside the middleware, since a replay does not reach the handler.

The middleware follows [draft-ietf-httpapi-idempotency-key-header-09](https://datatracker.ietf.org/doc/draft-ietf-httpapi-idempotency-key-header/09/), of November 2026. `POST` and `PATCH` requests need a key, which the draft defines as a quoted string: `Idempotency-Key: "8e03978e-40d5-43e8-bc93-6894a57f9324"`. Many existing clients leave out the quotes; `AllowBareKeys` accepts them. Refusals are `application/problem+json` and, if `Docs` is set, link to your documentation:

| Status | When | What the client should do |
| --- | --- | --- |
| 400 | the key is missing (unless `Optional` is set) or malformed | correct the request |
| 409 | the first request is still being processed | retry after `Retry-After` |
| 410 | the request completed, but its response was not kept | look up the result; do not retry |
| 413 | the request body is larger than `MaxBody`, 1 MiB by default | send less |
| 422 | the key was used with another request | use a new key |
| 503 | the store cannot be reached | retry with the same key |

The draft does not cover 410, 413 and 503. Check that your clients retry 409: many retry only 429 and some of 5xx.

**Which responses are replayed.** Every status is, except 401, 403, 408, 409, 421, 423, 424, 425, 429 and all of 5xx: these release the key, so that a retry reaches the handler again. A handler must therefore answer 5xx only if running it again is safe. If it cannot tell whether its work happened, it can panic with `http.ErrAbortHandler`: the connection closes and the key stays claimed until the lease expires, as after a crash. Set `Keep` to choose other statuses.

**What is replayed.** The status, the body, and the headers that the handler set, plus `Idempotent-Replayed: true`. `Set-Cookie`, `Date`, the hop-by-hop headers and trailers are never stored. Headers that outer middleware set, such as a request ID, are those of the new request.

**Large and streaming responses.** A response is held back until it is recorded. When the handler flushes, what it wrote goes out at once, and the whole is still recorded at the end. A response larger than `Config.MaxResult`, 1 MiB by default, reaches the client in full but is not kept, and neither is a hijacked or upgraded connection: a retry gets 410 and the handler does not run again.

**Clients that disconnect.** The handler's context does not end with the connection, only with the lease, so the work is finished and recorded for the retry.

The fingerprint covers the method, the request target, `Content-Type`, `Content-Encoding` and the body, byte for byte. A client must therefore send the same bytes again; a multipart form with a new boundary counts as another request.

### Write an interceptor for another protocol

`Do` is enough. Take the fingerprint with `FingerprintBytes` from the method name and the encoded request, and record the encoded response together with those refusals that retries should see again. A `[]byte` is recorded as it is, other types as JSON. The [interceptor example](example_test.go) shows the whole of it.

### Remove expired records

A completed key is remembered for `Config.TTL`, 24 hours by default, and afterwards counts as new. Tell your clients. Expired records have no effect but take up space:

```go
removed, err := keys.Purge(ctx) // from a periodic job; several processes may run it at once
```

`Purge` deletes in batches of 500, each in its own transaction, and on PostgreSQL skips rows that are locked.

## What happens after a crash

| The process stops | `InTx` | `Do` and the middleware |
| --- | --- | --- |
| before the work | nothing is left; a retry runs at once | the key is claimed until the lease expires, then a retry runs |
| during or after the work, before the result is recorded | the database rolls the work back; a retry runs at once | **the work may have happened**; after the lease a retry runs again with `Recovered` true |
| after the result is recorded | the retry replays it | the retry replays it |

`InTx` therefore gives the writes in its transaction exactly once, for as long as the key is remembered. It does not cover effects outside the transaction, such as an email that the function sends.

`Do` runs the work at least once if clients keep retrying, and usually once. To make that safe, do one of these: pass an idempotency key to the system that you call; check `Recovered` and look for the effects of the earlier attempt; or write an outbox row through `InTx` and call the other system from there.

If the work succeeds but its result cannot be recorded, `Do` returns the value with an error that matches `ErrUnrecorded`. The middleware reports the error to `OnError` and sends the response.

These guarantees are as good as the database: a failover to a replica that lags behind can forget keys along with everything else.

## How it works

Each key has one record, with the primary key `(scope, key)`:

```text
              claim                    complete
  (absent) ----------> in progress ----------------> completed
     ^                  |     ^  |                       |
     |     release      |     |  | lease expires, and a  |
     +------------------+     +--+ retry takes over      |
     |                                                   |
     +------------------ retention ends -----------------+
```

A claim is one `INSERT ... ON CONFLICT DO UPDATE ... WHERE`, which succeeds if there is no record, if its retention has ended, or if its lease has expired and the fingerprint is the same. The database lets one of any number of concurrent claims win. Every claim carries a new random owner token, and recording a result updates the row only where the token matches. A call that outlived its lease thus cannot overwrite the result of the call that replaced it: `Do` reports `ErrLost`, and the middleware answers 409 so that the client fetches the result that counts. If nobody took the key over, the late result is recorded.

A claim that expired keeps its fingerprint and counts its attempts, which is how `Recovered` knows. The count survives a failed second attempt, since the outcome of the first is still unknown.

Limits: scopes and keys are UTF-8 of up to 255 bytes without control characters. The middleware holds up to `MaxBody` and `Config.MaxResult` bytes in memory for each request. Results are stored as they are, so do not put the middleware in front of a handler that returns secrets which your database must not hold. stamp does not limit how many keys a caller creates. Errors and logs never contain keys, scopes or results.

## API at a glance

| Task | API |
| --- | --- |
| Set up | `New`, `Config`, `Stamper` |
| Run once | `Stamper.Do`, `Stamper.InTx`, `Recovered` |
| Identify a call | `Request`, `Fingerprint`, `FingerprintOf`, `FingerprintBytes`, `MaxKeyLength` |
| Serve HTTP | `Stamper.Middleware`, `HTTPConfig`, `KeepStatus`, `KeyHeader`, `ReplayedHeader` |
| Handle refusals | `ErrInProgress`, `InProgressError`, `ErrMismatch`, `ErrNoResult`, `ErrFull`, `ErrInvalid` |
| Handle lost outcomes | `ErrUncertain`, `ErrUnrecorded`, `ErrLost` |
| Keep records | `NewMemory`, `NewSQL`, `SQLConfig`, `SQL.Schema`, `SQL.CreateTables`, `Stamper.Purge` |
| Write a store | `Store`, `TxStore`, `Record`, `State`, `Result`, package `stamptest` |

## Development

`make check` checks formatting and module metadata, vets, runs shuffled race tests, enforces 95% statement coverage and fuzzes the header parser and the response decoder. To fuzz for longer, run `make fuzz FUZZTIME=1m`.

One suite, [stamptest](stamptest/stamptest.go), checks all stores. It compares random operations with a plain map, and races claims, takeovers and releases. The SQL tests are in the [integration](integration) module, which brings the drivers: `make check` runs them on SQLite, and `make integration` also on a disposable PostgreSQL container, which needs Docker. They include processes that exit in the middle of a call, sessions that the server terminates, and transactions that roll back.

`make bench` measures calls and replays on the memory store.

## Versioning

stamp follows [semantic versioning](https://semver.org/). Minor releases before v1.0 may change the API. Changes are listed in the [changelog](CHANGELOG.md).

## Contributing

Questions, bug reports and pull requests are welcome. See the [contributing guide](https://github.com/luminyra/.github/blob/main/CONTRIBUTING.md) and [security policy](https://github.com/luminyra/.github/blob/main/SECURITY.md).

stamp is released under the [MIT License](LICENSE).
