// Package storage owns the Postgres/TimescaleDB connection pool and exposes
// the queries each KafLens service needs.
//
// The interface is intentionally narrow: services depend on Store (a struct,
// not an interface) and we expose methods grouped by the read path (API) and
// the write path (collector, detector). When mocking is required for tests
// we either use a real Timescale via the CI service container, or stand up a
// throwaway one with testcontainers — never a fake.
package storage

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var embeddedMigrations embed.FS

// Store is the only handle services should hold onto. It is safe for
// concurrent use by multiple goroutines.
type Store struct {
	pool *pgxpool.Pool
}

// Open dials Postgres and verifies connectivity. The caller owns the lifecycle
// and must call Close when done. We retry a small number of times because the
// stack starts in parallel under docker compose and Postgres may take a beat
// to accept connections even after the healthcheck passes.
func Open(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	cfg.MaxConns = 10
	cfg.MinConns = 1
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.HealthCheckPeriod = 30 * time.Second

	var pool *pgxpool.Pool
	var lastErr error
	for attempt := 0; attempt < 10; attempt++ {
		pool, lastErr = pgxpool.NewWithConfig(ctx, cfg)
		if lastErr == nil {
			if pingErr := pool.Ping(ctx); pingErr == nil {
				return &Store{pool: pool}, nil
			} else {
				lastErr = pingErr
				pool.Close()
			}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(attempt+1) * time.Second):
		}
	}
	return nil, fmt.Errorf("open postgres after retries: %w", lastErr)
}

// Pool returns the underlying connection pool. Exposed for tests that need to
// issue raw SQL; production code should prefer the methods on Store.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

func (s *Store) Close() {
	if s != nil && s.pool != nil {
		s.pool.Close()
	}
}

// Migrate runs every embedded migration once, in lexical filename order. We
// keep our own tiny migrations runner instead of pulling in golang-migrate
// because (a) the migration set is small, (b) it removes a dependency, and
// (c) it works the same whether Postgres was bootstrapped by docker's
// initdb.d or not — the table itself records which migrations ran.
func (s *Store) Migrate(ctx context.Context) error {
	// All three KafLens services run Migrate at startup. Without coordination,
	// concurrent CREATE TABLE/CREATE EXTENSION statements race on Postgres
	// system catalogs and throw "duplicate key" errors. A session-scoped
	// advisory lock serializes the migrators across processes without
	// needing any external coordination service.
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire conn for migrate: %w", err)
	}
	defer conn.Release()

	const migrationLockKey int64 = 0x4B61664C656E73 // "KafLens"
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationLockKey); err != nil {
		return fmt.Errorf("acquire migration lock: %w", err)
	}
	defer func() {
		_, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, migrationLockKey)
	}()

	if _, err := conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    text PRIMARY KEY,
			applied_at timestamptz NOT NULL DEFAULT now()
		)`); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}

	entries, err := fs.ReadDir(embeddedMigrations, "migrations")
	if err != nil {
		return fmt.Errorf("read embedded migrations: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)

	for _, name := range names {
		var exists bool
		if err := s.pool.QueryRow(ctx,
			`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)`, name,
		).Scan(&exists); err != nil {
			return fmt.Errorf("check migration %s: %w", name, err)
		}
		if exists {
			continue
		}

		body, err := embeddedMigrations.ReadFile("migrations/" + name)
		if err != nil {
			return fmt.Errorf("read %s: %w", name, err)
		}

		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin tx for %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, string(body)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("apply %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO schema_migrations(version) VALUES ($1)`, name,
		); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("record %s: %w", name, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit %s: %w", name, err)
		}
	}
	return nil
}

var ErrNotFound = errors.New("storage: not found")

// Helper for pgx scans where a row is optional.
func isNoRows(err error) bool { return errors.Is(err, pgx.ErrNoRows) }
