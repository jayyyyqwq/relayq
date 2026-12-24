package relayq

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"sort"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

// Migrate creates or upgrades the relayq tables. It is safe to call on every
// start and from several processes at once: they queue on an advisory lock
// and the later ones find nothing left to do.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	names, err := fs.Glob(migrationFiles, "migrations/*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)

	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("relayq: begin migration: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // rollback after commit is a no-op

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('relayq_migrate'))`); err != nil {
		return fmt.Errorf("relayq: migration lock: %w", err)
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS relayq_migrations (
		name       text PRIMARY KEY,
		applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return fmt.Errorf("relayq: create relayq_migrations: %w", err)
	}

	for _, name := range names {
		var done bool
		if err := tx.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM relayq_migrations WHERE name = $1)`, name).Scan(&done); err != nil {
			return fmt.Errorf("relayq: check %s: %w", name, err)
		}
		if done {
			continue
		}
		sql, err := migrationFiles.ReadFile(name)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, string(sql)); err != nil {
			return fmt.Errorf("relayq: apply %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO relayq_migrations (name) VALUES ($1)`, name); err != nil {
			return fmt.Errorf("relayq: record %s: %w", name, err)
		}
	}
	return tx.Commit(ctx)
}
