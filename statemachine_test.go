package relayq_test

import (
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jayyyyqwq/relayq"
)

// These tests write SQL directly and skip the Go code. They show the rules hold
// even if a worker has a bug or someone runs an UPDATE by hand.

func pgCode(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func exec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) error {
	t.Helper()
	_, err := pool.Exec(ctx, sql, args...)
	return err
}

func wantCode(t *testing.T, err error, code string) {
	t.Helper()
	if got := pgCode(err); got != code {
		t.Fatalf("want SQLSTATE %s, got %q (%v)", code, got, err)
	}
}

// finished returns a succeeded job, a dead job, a queued job and a running job.
func fixtures(t *testing.T, q *relayq.Queue) (succeeded, dead, queued, running relayq.Job) {
	t.Helper()
	enqueue(t, q, "a", relayq.WithMaxAttempts(1))
	enqueue(t, q, "b", relayq.WithMaxAttempts(1))
	jobs, err := q.Lease(ctx, "default", "w", 2, time.Minute)
	if err != nil || len(jobs) != 2 {
		t.Fatalf("lease: %v", err)
	}
	if err := q.Complete(ctx, jobs[0].ID, jobs[0].LeaseToken); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Fail(ctx, jobs[1].ID, jobs[1].LeaseToken, errors.New("x"), true); err != nil {
		t.Fatal(err)
	}
	wantRunning := enqueue(t, q, "c")
	enqueue(t, q, "d", relayq.WithPriority(-1))
	got, err := q.Lease(ctx, "default", "w", 1, time.Minute) // leases c (higher priority than d)
	if err != nil || len(got) != 1 {
		t.Fatalf("lease: %v", err)
	}
	running = got[0]
	if running.ID != wantRunning.ID {
		t.Fatalf("leased fixture %d instead of %d", running.ID, wantRunning.ID)
	}
	queued = enqueue(t, q, "e")
	return get(t, q, jobs[0].ID), get(t, q, jobs[1].ID), queued, running
}

func TestDatabaseForbidsChangingASucceededJob(t *testing.T) {
	q, pool := setup(t)
	succeeded, _, _, _ := fixtures(t, q)

	wantCode(t, exec(t, pool, `UPDATE relayq_jobs SET priority = 9 WHERE id = $1`, succeeded.ID), "RQ001")
	wantCode(t, exec(t, pool, `UPDATE relayq_jobs SET state = 'queued', finished_at = NULL WHERE id = $1`, succeeded.ID), "RQ001")
}

func TestDatabaseForbidsIllegalTransitions(t *testing.T) {
	q, pool := setup(t)
	_, dead, queued, running := fixtures(t, q)

	tests := map[string]struct {
		sql  string
		args []any
	}{
		"queued to succeeded": {`UPDATE relayq_jobs SET state = 'succeeded', finished_at = now() WHERE id = $1`, []any{queued.ID}},
		"queued to dead":      {`UPDATE relayq_jobs SET state = 'dead', finished_at = now() WHERE id = $1`, []any{queued.ID}},
		"dead to running": {`UPDATE relayq_jobs SET state = 'running', attempt = attempt + 1, lease_token = gen_random_uuid(),
			lease_expires_at = now() + interval '1 minute', locked_by = 'x', finished_at = NULL WHERE id = $1`, []any{dead.ID}},
		"lease adds two attempts": {`UPDATE relayq_jobs SET state = 'running', attempt = attempt + 2, lease_token = gen_random_uuid(),
			lease_expires_at = now() + interval '1 minute', locked_by = 'x' WHERE id = $1`, []any{queued.ID}},
		"attempts edited while queued": {`UPDATE relayq_jobs SET attempt = 3 WHERE id = $1`, []any{queued.ID}},
		"revive dead without reset":    {`UPDATE relayq_jobs SET state = 'queued', finished_at = NULL WHERE id = $1`, []any{dead.ID}},
		"steal a running lease":        {`UPDATE relayq_jobs SET lease_token = gen_random_uuid() WHERE id = $1`, []any{running.ID}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			wantCode(t, exec(t, pool, tc.sql, tc.args...), "RQ001")
		})
	}
}

func TestDatabaseRejectsInconsistentRows(t *testing.T) {
	q, pool := setup(t)
	_, _, queued, running := fixtures(t, q)

	tests := map[string]struct {
		sql  string
		args []any
	}{
		"running without a lease": {`UPDATE relayq_jobs SET state = 'running', attempt = attempt + 1 WHERE id = $1`, []any{queued.ID}},
		"lease without running":   {`UPDATE relayq_jobs SET lease_token = gen_random_uuid() WHERE id = $1`, []any{queued.ID}},
		"half a lease":            {`UPDATE relayq_jobs SET locked_by = NULL WHERE id = $1`, []any{running.ID}},
		"finished but running":    {`UPDATE relayq_jobs SET finished_at = now() WHERE id = $1`, []any{running.ID}},
		// A new row skips the transition trigger, so the CHECK constraint is what stops it.
		"unknown state on insert": {`INSERT INTO relayq_jobs (kind, state) SELECT 'x', 'paused' WHERE $1::bigint > 0`, []any{queued.ID}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			wantCode(t, exec(t, pool, tc.sql, tc.args...), "23514")
		})
	}

	t.Run("more attempts than allowed", func(t *testing.T) {
		wantCode(t, exec(t, pool,
			`INSERT INTO relayq_jobs (kind, attempt, max_attempts) VALUES ('x', 3, 2)`), "23514")
	})
	t.Run("zero max attempts", func(t *testing.T) {
		wantCode(t, exec(t, pool, `INSERT INTO relayq_jobs (kind, max_attempts) VALUES ('x', 0)`), "23514")
	})
}

func TestDatabaseOnlyDeletesFinishedJobs(t *testing.T) {
	q, pool := setup(t)
	succeeded, dead, queued, running := fixtures(t, q)

	wantCode(t, exec(t, pool, `DELETE FROM relayq_jobs WHERE id = $1`, queued.ID), "RQ002")
	wantCode(t, exec(t, pool, `DELETE FROM relayq_jobs WHERE id = $1`, running.ID), "RQ002")
	if err := exec(t, pool, `DELETE FROM relayq_jobs WHERE id = $1`, succeeded.ID); err != nil {
		t.Fatalf("deleting a succeeded job should work: %v", err)
	}
	if err := exec(t, pool, `DELETE FROM relayq_jobs WHERE id = $1`, dead.ID); err != nil {
		t.Fatalf("deleting a dead job should work: %v", err)
	}
}

func TestDatabaseAllowsTheLegalTransitions(t *testing.T) {
	q, pool := setup(t)
	_, dead, queued, running := fixtures(t, q)

	// Heartbeat: running to running, same lease.
	if err := exec(t, pool, `UPDATE relayq_jobs SET lease_expires_at = now() + interval '5 minutes' WHERE id = $1`, running.ID); err != nil {
		t.Errorf("heartbeat: %v", err)
	}
	// Reschedule: queued to queued.
	if err := exec(t, pool, `UPDATE relayq_jobs SET run_at = now() + interval '1 hour' WHERE id = $1`, queued.ID); err != nil {
		t.Errorf("reschedule: %v", err)
	}
	// Manual retry: dead to queued with attempts reset.
	if err := exec(t, pool, `UPDATE relayq_jobs SET state = 'queued', attempt = 0, finished_at = NULL WHERE id = $1`, dead.ID); err != nil {
		t.Errorf("manual retry: %v", err)
	}
}
