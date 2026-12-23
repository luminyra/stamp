# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-23

Released as `v0.1.0`.

### Added

- `Stamper.Do` runs a function once for a `Request`, made of a scope, a key and a fingerprint of the parameters, and replays its typed result. It refuses a concurrent duplicate with `ErrInProgress` and a retry hint, and other parameters under the same key with `ErrMismatch`. Claims have a lease and an owner token, so an abandoned key is taken over and a stale owner cannot overwrite the new result.
- `Stamper.InTx` does the same inside the caller's `*sql.Tx`: the claim, the writes and the result commit or roll back together.
- `Recovered` tells a function that an earlier attempt ended without an outcome, and `ErrUncertain` reports such an outcome.
- `Stamper.Middleware` serves the `Idempotency-Key` header of draft-ietf-httpapi-idempotency-key-header-09 for net/http, with problem documents for refusals, bounded bodies, and rules for the statuses and headers that are replayed.
- `NewMemory` keeps records in one process, up to a limit. `NewSQL` keeps them in PostgreSQL or SQLite through database/sql, with idempotent DDL from `SQL.Schema`. `Stamper.Purge` removes expired records in batches.
- `FingerprintOf` and `FingerprintBytes` digest the parameters of a call.
- Package `stamptest` checks other `Store` implementations.
