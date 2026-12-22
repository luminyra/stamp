package stamp

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// Dialect selects the database of a [SQL] store.
type Dialect string

const (
	// Postgres is PostgreSQL 12 or later.
	Postgres Dialect = "postgres"
	// SQLite is SQLite 3.42 or later.
	SQLite Dialect = "sqlite"
)

// DB runs the statements of a [SQL] store. [*sql.DB] implements it.
type DB interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// SQLConfig configures a [SQL] store.
type SQLConfig struct {
	// Dialect is the database. It is required.
	Dialect Dialect
	// Table is the table of the records, "stamp_keys" when empty: letters,
	// digits and underscores, on PostgreSQL optionally after a schema and a
	// dot.
	Table string
}

// SQL is a [TxStore] in a PostgreSQL or SQLite table. Leases and retention
// are measured by the clock of the database, so the clocks of the processes
// that share it need not agree. It is safe for concurrent use.
type SQL struct {
	db   DB
	stmt *statements
}

// NewSQL returns a store on db, through any driver of the dialect. Create
// its table with [SQL.CreateTables], or put [SQL.Schema] in a migration.
//
// Every statement must commit by itself, or a claim would not be visible to
// other calls: NewSQL refuses a [*sql.Tx]. To take part in a transaction, use
// [Stamper.InTx].
func NewSQL(db DB, cfg SQLConfig) (*SQL, error) {
	if db == nil {
		return nil, invalid("nil database")
	}
	if _, ok := db.(*sql.Tx); ok {
		return nil, invalid("a store needs a database, not a transaction")
	}
	table := cmp.Or(cfg.Table, "stamp_keys")
	if !tablePattern.MatchString(table) {
		return nil, invalid("table name %q", table)
	}
	schema, base, qualified := strings.Cut(table, ".")
	if !qualified {
		base = schema
	}
	switch cfg.Dialect {
	case Postgres:
		return &SQL{db: db, stmt: newStatements(postgresDialect, table, base)}, nil
	case SQLite:
		if qualified {
			return nil, invalid("table name %q: SQLite tables take no schema", table)
		}
		return &SQL{db: db, stmt: newStatements(sqliteDialect, table, base)}, nil
	}
	return nil, invalid("dialect %q", string(cfg.Dialect))
}

// The base name leaves room for the suffix of the index in PostgreSQL's 63
// bytes.
var tablePattern = regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9_]{0,62}\.)?[A-Za-z_][A-Za-z0-9_]{0,49}$`)

// Schema returns the idempotent DDL of the store's table and index, one
// statement per element.
func (s *SQL) Schema() []string { return append([]string(nil), s.stmt.schema...) }

// CreateTables runs [SQL.Schema]. In production, prefer a migration:
// PostgreSQL may fail when two processes create the same table at once.
func (s *SQL) CreateTables(ctx context.Context) error {
	for _, stmt := range s.stmt.schema {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("stamp: create tables: %w", err)
		}
	}
	return nil
}

// WithTx implements [TxStore].
func (s *SQL) WithTx(tx *sql.Tx) Store { return &SQL{db: tx, stmt: s.stmt} }

// claimAttempts bounds how often Claim tries again when the record that
// refused it is gone by the time it is read.
const claimAttempts = 5

// Claim implements [Store].
func (s *SQL) Claim(ctx context.Context, req Request, owner string, lease, ttl time.Duration) (Record, error) {
	for range claimAttempts {
		rec := Record{Owner: owner, Fingerprint: req.Fingerprint, State: InProgress, Lease: lease}
		err := s.db.QueryRowContext(ctx, s.stmt.claim, req.Scope, req.Key, req.Fingerprint[:], owner,
			lease.Microseconds(), ttl.Microseconds()).Scan(&rec.Attempt)
		if !errors.Is(err, sql.ErrNoRows) {
			return rec, err
		}
		var fingerprint []byte
		var state string
		var micros int64
		err = s.db.QueryRowContext(ctx, s.stmt.read, req.Scope, req.Key).
			Scan(&rec.Owner, &fingerprint, &state, &rec.Attempt, &micros, &rec.Result)
		if errors.Is(err, sql.ErrNoRows) {
			continue // released or expired in between
		}
		if err != nil {
			return Record{}, err
		}
		if len(fingerprint) != len(rec.Fingerprint) {
			return Record{}, errors.New("stored fingerprint has the wrong size")
		}
		rec.Fingerprint, rec.State = Fingerprint(fingerprint), State(state)
		rec.Lease = time.Duration(micros) * time.Microsecond
		return rec, nil
	}
	// Other calls keep claiming and releasing the key.
	return Record{Fingerprint: req.Fingerprint, State: InProgress, Attempt: 1}, nil
}

// Complete implements [Store].
func (s *SQL) Complete(ctx context.Context, req Request, owner string, res Result, ttl time.Duration) error {
	data := res.Data
	if len(data) == 0 {
		data = nil // drivers disagree on whether an empty slice is NULL
	}
	n, err := s.exec(ctx, s.stmt.complete, req.Scope, req.Key, owner, string(res.state()), data, ttl.Microseconds())
	if err == nil && n == 0 {
		return ErrLost
	}
	return err
}

// Release implements [Store].
func (s *SQL) Release(ctx context.Context, req Request, owner string) error {
	n, err := s.exec(ctx, s.stmt.forget, req.Scope, req.Key, owner)
	if err != nil || n > 0 {
		return err
	}
	_, err = s.exec(ctx, s.stmt.release, req.Scope, req.Key, owner)
	return err
}

// Purge implements [Store].
func (s *SQL) Purge(ctx context.Context, limit int) (int, error) {
	n, err := s.exec(ctx, s.stmt.purge, limit)
	return int(n), err
}

func (s *SQL) exec(ctx context.Context, query string, args ...any) (int64, error) {
	res, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

type statements struct {
	schema                                        []string
	claim, read, complete, forget, release, purge string
}

// dialect is a list of replacements for the words in braces of the
// statements below.
type dialect []string

// clock_timestamp moves on during a transaction, unlike now, which would
// date a claim from the start of the caller's transaction. Purge takes now
// all the same, because an index cannot serve a condition on a function that
// moves on.
var postgresDialect = dialect{
	"{now}", "clock_timestamp()",
	"{lease}", "clock_timestamp() + $5::bigint * interval '1 microsecond'",
	"{ttl}", "clock_timestamp() + $6::bigint * interval '1 microsecond'",
	"{left}", "(greatest(0, extract(epoch FROM r.lease_until - clock_timestamp())) * 1000000)::bigint",
	"{dead}", `(scope, key) IN (SELECT scope, key FROM dead)`,
	"{with}", `WITH dead AS MATERIALIZED (
	SELECT scope, key FROM {table} WHERE expires_at <= now() ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED
) `,
	"{time}", "TIMESTAMPTZ",
	"{bytes}", "BYTEA",
}

// SQLite's clock runs in milliseconds; times are kept as Unix microseconds.
var sqliteDialect = dialect{
	"{now}", sqliteNow,
	"{lease}", sqliteNow + " + $5",
	"{ttl}", sqliteNow + " + $6",
	"{left}", "max(0, r.lease_until - " + sqliteNow + ")",
	"{dead}", `rowid IN (SELECT rowid FROM {table} WHERE expires_at <= ` + sqliteNow + ` ORDER BY expires_at LIMIT $1)`,
	"{with}", "",
	"{time}", "INTEGER",
	"{bytes}", "BLOB",
}

const sqliteNow = "CAST(unixepoch('subsec') * 1000000 AS INTEGER)"

func newStatements(d dialect, table, base string) *statements {
	words := strings.NewReplacer(d...)
	names := strings.NewReplacer("{table}", table, "{index}", base+"_expires_at")
	sub := func(s string) string { return names.Replace(words.Replace(s)) }
	if d[1] == sqliteNow {
		// SQLite takes $1 for a name and numbers it by its first appearance.
		numbered := sub
		sub = func(s string) string { return strings.ReplaceAll(numbered(s), "$", "?") }
	}
	return &statements{
		schema: []string{
			sub(`CREATE TABLE IF NOT EXISTS {table} (
	scope       TEXT NOT NULL,
	key         TEXT NOT NULL,
	fingerprint {bytes} NOT NULL,
	owner       TEXT NOT NULL,
	state       TEXT NOT NULL,
	attempt     INTEGER NOT NULL,
	result      {bytes},
	lease_until {time} NOT NULL,
	expires_at  {time} NOT NULL,
	PRIMARY KEY (scope, key)
)`),
			sub(`CREATE INDEX IF NOT EXISTS {index} ON {table} (expires_at)`),
		},
		// Inserts the claim, or takes over a record that has expired or that
		// was abandoned by a call with the same parameters. The times are
		// taken afresh in the update, which may have waited for a lock.
		claim: sub(`INSERT INTO {table} AS r (scope, key, fingerprint, owner, state, attempt, lease_until, expires_at)
VALUES ($1, $2, $3, $4, 'in_progress', 1, {lease}, {ttl})
ON CONFLICT (scope, key) DO UPDATE SET
	fingerprint = excluded.fingerprint, owner = excluded.owner, state = 'in_progress', result = NULL,
	attempt = CASE WHEN r.expires_at <= {now} THEN 1 ELSE r.attempt + 1 END,
	lease_until = {lease}, expires_at = {ttl}
WHERE r.expires_at <= {now}
	OR (r.state = 'in_progress' AND r.lease_until <= {now} AND r.fingerprint = excluded.fingerprint)
RETURNING attempt`),
		read: sub(`SELECT owner, fingerprint, state, attempt, CASE WHEN state = 'in_progress' THEN {left} ELSE 0 END, result
FROM {table} AS r WHERE scope = $1 AND key = $2 AND expires_at > {now}`),
		complete: sub(`UPDATE {table} SET state = $4, result = $5, expires_at = {ttl}
WHERE scope = $1 AND key = $2 AND owner = $3 AND expires_at > {now}`),
		forget:  sub(`DELETE FROM {table} WHERE scope = $1 AND key = $2 AND owner = $3 AND state = 'in_progress' AND attempt = 1`),
		release: sub(`UPDATE {table} SET lease_until = {now} WHERE scope = $1 AND key = $2 AND owner = $3 AND state = 'in_progress'`),
		purge:   sub(`{with}DELETE FROM {table} WHERE {dead}`),
	}
}
