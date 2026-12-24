// Package testdb gives each test its own migrated schema in a real Postgres.
//
// Set RELAYQ_TEST_DATABASE_URL to a database the tests may create schemas in.
// Without it the tests skip locally; when CI is set they fail instead, so a
// misconfigured pipeline cannot pass by running nothing.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jayyyyqwq/relayq"
)

const envURL = "RELAYQ_TEST_DATABASE_URL"

// URL returns the test database URL, or skips (fails under CI) when unset.
func URL(tb testing.TB) string {
	tb.Helper()
	url := os.Getenv(envURL)
	if url == "" {
		if os.Getenv("CI") != "" {
			tb.Fatalf("%s must be set in CI", envURL)
		}
		tb.Skipf("%s is not set", envURL)
	}
	return url
}

// New returns a pool whose search_path is a fresh schema with all migrations
// applied. The schema is dropped when the test ends.
func New(tb testing.TB) *pgxpool.Pool {
	tb.Helper()
	pool, _ := NewWithURL(tb)
	return pool
}

// NewWithURL is New plus a database URL that routes another process (a worker
// binary under test) into the same schema.
func NewWithURL(tb testing.TB) (*pgxpool.Pool, string) {
	tb.Helper()
	url := URL(tb)
	ctx := context.Background()

	var raw [6]byte
	if _, err := rand.Read(raw[:]); err != nil {
		tb.Fatal(err)
	}
	schema := "t_" + hex.EncodeToString(raw[:])

	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		tb.Fatalf("connect: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		tb.Fatalf("create schema: %v", err)
	}
	admin.Close(ctx)

	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		tb.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.MaxConns = 40
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		tb.Fatalf("open pool: %v", err)
	}

	tb.Cleanup(func() {
		pool.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, err := pgx.Connect(ctx, url)
		if err != nil {
			return
		}
		defer c.Close(ctx)
		_, _ = c.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
	})

	if err := relayq.Migrate(ctx, pool); err != nil {
		tb.Fatalf("migrate: %v", err)
	}

	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	return pool, url + sep + "search_path=" + schema
}
