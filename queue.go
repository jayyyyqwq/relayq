// Package relayq is a durable job queue on Postgres.
//
// A job is written in a transaction, so it is never lost once Enqueue
// returns, and it can be enqueued in the same transaction as the business
// change that caused it. Workers lease jobs with FOR UPDATE SKIP LOCKED. A
// lease expires unless the worker keeps renewing it, so a job whose worker
// died is picked up again. Delivery is at-least-once: handlers must be
// idempotent.
package relayq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgreSQL intervals have microsecond precision.
const minLeaseDuration = time.Microsecond

// State is where a job is in its life.
type State string

const (
	StateQueued    State = "queued"
	StateRunning   State = "running"
	StateSucceeded State = "succeeded"
	StateDead      State = "dead"
)

var (
	// ErrLeaseLost means the job is no longer leased to the caller: the lease
	// expired and the job was reclaimed, or it already finished.
	ErrLeaseLost = errors.New("relayq: lease lost")
	// ErrNotFound means no job has that id.
	ErrNotFound = errors.New("relayq: job not found")
	// ErrInvalid means an argument was rejected before touching the database.
	ErrInvalid = errors.New("relayq: invalid argument")
	// ErrNotDead means Retry was called on a job that is not dead.
	ErrNotDead = errors.New("relayq: job is not dead")
)

// Job is one unit of work.
type Job struct {
	ID             int64
	Queue          string
	Kind           string
	Payload        json.RawMessage
	State          State
	Priority       int
	Attempt        int
	MaxAttempts    int
	RunAt          time.Time
	LeaseToken     string
	LeaseExpiresAt time.Time
	LockedBy       string
	LastError      string
	CreatedAt      time.Time
	UpdatedAt      time.Time
	FinishedAt     time.Time
}

// Backoff is the delay before a failed job runs again:
// min(Max, Base * 2^(attempt-1)), then randomly reduced by up to half so that
// jobs that failed together do not retry together.
type Backoff struct {
	Base time.Duration
	Max  time.Duration
}

// DefaultBackoff retries after about 1s, 2s, 4s ... capped at 15 minutes.
var DefaultBackoff = Backoff{Base: time.Second, Max: 15 * time.Minute}

// Queue reads and writes jobs. It is safe for concurrent use.
type Queue struct {
	pool    *pgxpool.Pool
	backoff Backoff
}

// QueueOption configures a Queue.
type QueueOption func(*Queue)

// WithBackoff sets the retry delay curve.
func WithBackoff(b Backoff) QueueOption { return func(q *Queue) { q.backoff = b } }

// New returns a Queue over pool. Call Migrate first.
func New(pool *pgxpool.Pool, opts ...QueueOption) *Queue {
	q := &Queue{pool: pool, backoff: DefaultBackoff}
	for _, o := range opts {
		o(q)
	}
	return q
}

// Querier is the part of pgxpool.Pool and pgx.Tx that EnqueueTx needs.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type enqueueOptions struct {
	queue       string
	priority    int
	maxAttempts int
	runAt       *time.Time
}

// EnqueueOption configures one Enqueue call.
type EnqueueOption func(*enqueueOptions)

// OnQueue picks the queue. The default is "default".
func OnQueue(name string) EnqueueOption { return func(o *enqueueOptions) { o.queue = name } }

// WithPriority sets the priority. Higher runs first. The default is 0.
func WithPriority(p int) EnqueueOption { return func(o *enqueueOptions) { o.priority = p } }

// WithMaxAttempts sets how many times the job may be leased before it is
// declared dead. The default is 5.
func WithMaxAttempts(n int) EnqueueOption { return func(o *enqueueOptions) { o.maxAttempts = n } }

// RunAt delays the job until t.
func RunAt(t time.Time) EnqueueOption { return func(o *enqueueOptions) { o.runAt = &t } }

// cleanText makes s safe for a Postgres text column (no NUL, valid UTF-8) and
// at most max bytes. Error messages can contain anything, including panics
// that print binary data, and a failure to record an error must not itself fail.
func cleanText(s string, max int) string {
	s = strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "?")
	if len(s) > max {
		s = strings.ToValidUTF8(s[:max], "")
	}
	return s
}

// validName reports whether s can be a kind or queue name.
func validName(s string) bool {
	return s != "" && len(s) <= maxNameLen && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

const (
	maxErrorLen = 2000
	maxNameLen  = 200
	jobCols     = `id, queue, kind, payload, state, priority, attempt, max_attempts, run_at,
		COALESCE(lease_token::text, ''), COALESCE(lease_expires_at, 'epoch'), COALESCE(locked_by, ''),
		COALESCE(last_error, ''), created_at, updated_at, COALESCE(finished_at, 'epoch')`
)

var epoch = time.Unix(0, 0)

func scanJob(row pgx.Row) (Job, error) {
	var j Job
	var state string
	err := row.Scan(&j.ID, &j.Queue, &j.Kind, &j.Payload, &state, &j.Priority, &j.Attempt, &j.MaxAttempts,
		&j.RunAt, &j.LeaseToken, &j.LeaseExpiresAt, &j.LockedBy, &j.LastError, &j.CreatedAt, &j.UpdatedAt, &j.FinishedAt)
	j.State = State(state)
	if j.LeaseExpiresAt.Equal(epoch) {
		j.LeaseExpiresAt = time.Time{}
	}
	if j.FinishedAt.Equal(epoch) {
		j.FinishedAt = time.Time{}
	}
	return j, err
}

func scanJobs(rows pgx.Rows) ([]Job, error) {
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Job, error) { return scanJob(r) })
}

// Enqueue adds a job. It is durable once this returns.
func (q *Queue) Enqueue(ctx context.Context, kind string, payload any, opts ...EnqueueOption) (Job, error) {
	return enqueue(ctx, q.pool, kind, payload, opts)
}

// EnqueueTx adds a job inside the caller's transaction. The job becomes
// visible only if the transaction commits, so "update the order and enqueue
// the email" cannot half-happen.
func (q *Queue) EnqueueTx(ctx context.Context, tx pgx.Tx, kind string, payload any, opts ...EnqueueOption) (Job, error) {
	return enqueue(ctx, tx, kind, payload, opts)
}

func enqueue(ctx context.Context, db Querier, kind string, payload any, opts []EnqueueOption) (Job, error) {
	o := enqueueOptions{queue: "default", maxAttempts: 5}
	for _, opt := range opts {
		opt(&o)
	}
	switch {
	case !validName(kind):
		return Job{}, fmt.Errorf("%w: kind must be 1 to %d bytes of valid UTF-8 without NUL", ErrInvalid, maxNameLen)
	case !validName(o.queue):
		return Job{}, fmt.Errorf("%w: queue must be 1 to %d bytes of valid UTF-8 without NUL", ErrInvalid, maxNameLen)
	case o.maxAttempts < 1 || o.maxAttempts > math.MaxInt32:
		return Job{}, fmt.Errorf("%w: max attempts must be between 1 and %d", ErrInvalid, math.MaxInt32)
	case o.priority < math.MinInt32 || o.priority > math.MaxInt32:
		return Job{}, fmt.Errorf("%w: priority must fit in 32 bits", ErrInvalid)
	}
	if payload == nil {
		payload = struct{}{}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return Job{}, fmt.Errorf("%w: payload: %v", ErrInvalid, err)
	}

	j, err := scanJob(db.QueryRow(ctx,
		`INSERT INTO relayq_jobs (queue, kind, payload, priority, max_attempts, run_at)
		 VALUES ($1, $2, $3::text::jsonb, $4, $5, COALESCE($6, now()))
		 RETURNING `+jobCols,
		o.queue, kind, string(raw), o.priority, o.maxAttempts, o.runAt))
	return j, badInput(err)
}

// badInput turns a Postgres "data exception" (SQLSTATE class 22) or an invalid
// text representation (22P02 is in the same class) into ErrInvalid. The usual
// causes are a payload string holding \u0000, which jsonb cannot store, a time
// outside Postgres's range, or text it cannot encode. It is the caller's input,
// not a server fault, and should not look like one.
func badInput(err error) error {
	if code, _ := pgCode(err); strings.HasPrefix(code, "22") {
		return fmt.Errorf("%w: a value cannot be stored: %v", ErrInvalid, err)
	}
	return err
}

// validToken reports whether s looks like a UUID. A token that does not can never
// match a lease, so the caller has lost it.
func validToken(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case i == 8 || i == 13 || i == 18 || i == 23:
			if c != '-' {
				return false
			}
		case c >= '0' && c <= '9', c >= 'a' && c <= 'f', c >= 'A' && c <= 'F':
		default:
			return false
		}
	}
	return true
}

func pgCode(err error) (code, constraint string) {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code, pgErr.ConstraintName
	}
	return "", ""
}

// Lease takes up to n ready jobs from queue for leaseFor, on behalf of worker.
// Several callers can lease at once; no job is given to two of them.
//
// A job is ready when it is queued and its run_at has passed. Jobs whose lease
// expired are not returned until Reap puts them back.
func (q *Queue) Lease(ctx context.Context, queue, worker string, n int, leaseFor time.Duration) ([]Job, error) {
	if n < 1 || leaseFor < minLeaseDuration || !validName(worker) || !validName(queue) {
		return nil, fmt.Errorf("%w: lease needs n >= 1, a duration of at least one microsecond, and valid queue and worker names", ErrInvalid)
	}
	rows, err := q.pool.Query(ctx,
		`WITH picked AS (
		     SELECT id AS pick_id FROM relayq_jobs
		      WHERE queue = $1 AND state = 'queued' AND run_at <= now()
		      ORDER BY priority DESC, run_at, id
		      LIMIT $2
		        FOR UPDATE SKIP LOCKED)
		 UPDATE relayq_jobs j
		    SET state = 'running',
		        attempt = j.attempt + 1,
		        lease_token = gen_random_uuid(),
		        lease_expires_at = now() + make_interval(secs => $3),
		        locked_by = $4,
		        updated_at = now()
		   FROM picked
		  WHERE j.id = picked.pick_id
		 RETURNING `+jobCols,
		queue, n, leaseFor.Seconds(), worker)
	if err != nil {
		return nil, err
	}
	jobs, err := scanJobs(rows)
	if err != nil {
		return nil, err
	}
	// RETURNING does not promise an order.
	sort.Slice(jobs, func(a, b int) bool {
		if jobs[a].Priority != jobs[b].Priority {
			return jobs[a].Priority > jobs[b].Priority
		}
		if !jobs[a].RunAt.Equal(jobs[b].RunAt) {
			return jobs[a].RunAt.Before(jobs[b].RunAt)
		}
		return jobs[a].ID < jobs[b].ID
	})
	return jobs, nil
}

// Heartbeat extends a lease. It returns ErrLeaseLost if the caller no longer
// holds it.
func (q *Queue) Heartbeat(ctx context.Context, id int64, token string, leaseFor time.Duration) error {
	if !validToken(token) {
		return ErrLeaseLost
	}
	if leaseFor < minLeaseDuration {
		return fmt.Errorf("%w: lease duration must be at least one microsecond", ErrInvalid)
	}
	tag, err := q.pool.Exec(ctx,
		`UPDATE relayq_jobs
		    SET lease_expires_at = now() + make_interval(secs => $3), updated_at = now()
		  WHERE id = $1 AND lease_token = $2::text::uuid AND state = 'running'`,
		id, token, leaseFor.Seconds())
	return leaseResult(tag, err)
}

// Complete marks a leased job as succeeded. It returns ErrLeaseLost if the
// caller no longer holds the lease; the work may then be done twice, which is
// what at-least-once means.
func (q *Queue) Complete(ctx context.Context, id int64, token string) error {
	if !validToken(token) {
		return ErrLeaseLost
	}
	tag, err := q.pool.Exec(ctx,
		`UPDATE relayq_jobs
		    SET state = 'succeeded', finished_at = now(), updated_at = now(),
		        lease_token = NULL, lease_expires_at = NULL, locked_by = NULL, last_error = NULL
		  WHERE id = $1 AND lease_token = $2::text::uuid AND state = 'running'`,
		id, token)
	return leaseResult(tag, err)
}

// Fail records that an attempt failed. The job goes back to the queue after
// the backoff delay, or becomes dead when it has used all its attempts or
// permanent is true. It returns the state the job ended up in.
func (q *Queue) Fail(ctx context.Context, id int64, token string, cause error, permanent bool) (State, error) {
	if !validToken(token) {
		return "", ErrLeaseLost
	}
	msg := "unknown error"
	if cause != nil {
		msg = cleanText(cause.Error(), maxErrorLen)
	}
	var state string
	err := q.pool.QueryRow(ctx,
		`UPDATE relayq_jobs
		    SET state = CASE WHEN $3 OR attempt >= max_attempts THEN 'dead' ELSE 'queued' END,
		        run_at = CASE WHEN $3 OR attempt >= max_attempts THEN run_at ELSE now() + `+backoffSQL(5, 6)+` END,
		        finished_at = CASE WHEN $3 OR attempt >= max_attempts THEN now() END,
		        last_error = $4, updated_at = now(),
		        lease_token = NULL, lease_expires_at = NULL, locked_by = NULL
		  WHERE id = $1 AND lease_token = $2::text::uuid AND state = 'running'
		 RETURNING state`,
		id, token, permanent, msg, q.backoff.Base.Seconds(), q.backoff.Max.Seconds()).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrLeaseLost
	}
	return State(state), err
}

// backoffSQL builds the retry delay expression; base and max are the numbers of the
// parameters that hold the base and maximum delay in seconds. It reads the row's attempt.
//
// The exponent is capped at 30. Without the cap power(2, attempt-1) overflows in
// Postgres from about attempt 1025, and because Reap is a single UPDATE over many
// rows, one overflowing row would make every Reap on the queue fail.
func backoffSQL(base, max int) string {
	return fmt.Sprintf(`make_interval(secs => LEAST($%d::float8, $%d::float8 * power(2, LEAST(attempt - 1, 30))) * (0.5 + random() * 0.5))`, max, base)
}

// Reap puts jobs whose lease has expired back on the queue, or marks them dead
// if they have no attempts left. Workers call it periodically; it is safe to
// call from anywhere. An empty queue name reaps every queue.
func (q *Queue) Reap(ctx context.Context, queue string) (requeued, dead int, err error) {
	if queue != "" && !validName(queue) {
		return 0, 0, fmt.Errorf("%w: invalid queue name", ErrInvalid)
	}
	rows, err := q.pool.Query(ctx,
		`UPDATE relayq_jobs
		    SET state = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'queued' END,
		        run_at = CASE WHEN attempt >= max_attempts THEN run_at ELSE now() + `+backoffSQL(2, 3)+` END,
		        finished_at = CASE WHEN attempt >= max_attempts THEN now() END,
		        last_error = 'lease expired', updated_at = now(),
		        lease_token = NULL, lease_expires_at = NULL, locked_by = NULL
		  WHERE id IN (SELECT id FROM relayq_jobs
		                WHERE state = 'running' AND lease_expires_at <= now() AND ($1::text = '' OR queue = $1::text)
		                ORDER BY lease_expires_at
		                LIMIT 1000
		                  FOR UPDATE SKIP LOCKED)
		 RETURNING state`,
		queue, q.backoff.Base.Seconds(), q.backoff.Max.Seconds())
	if err != nil {
		return 0, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return 0, 0, err
		}
		if State(s) == StateDead {
			dead++
		} else {
			requeued++
		}
	}
	return requeued, dead, rows.Err()
}

// Retry puts a dead job back on the queue with a fresh set of attempts.
func (q *Queue) Retry(ctx context.Context, id int64) error {
	tag, err := q.pool.Exec(ctx,
		`UPDATE relayq_jobs
		    SET state = 'queued', attempt = 0, run_at = now(), finished_at = NULL, updated_at = now()
		  WHERE id = $1 AND state = 'dead'`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		if _, gerr := q.Get(ctx, id); gerr != nil {
			return gerr
		}
		return ErrNotDead
	}
	return nil
}

// Get returns one job.
func (q *Queue) Get(ctx context.Context, id int64) (Job, error) {
	j, err := scanJob(q.pool.QueryRow(ctx, `SELECT `+jobCols+` FROM relayq_jobs WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	return j, err
}

// Purge deletes jobs that finished more than olderThan ago and returns how
// many. Queued and running jobs are never deleted. Dead jobs are kept unless
// includeDead is set, because they are the ones someone needs to look at.
func (q *Queue) Purge(ctx context.Context, olderThan time.Duration, includeDead bool) (int64, error) {
	tag, err := q.pool.Exec(ctx,
		`DELETE FROM relayq_jobs
		  WHERE finished_at < now() - make_interval(secs => $1)
		    AND (state = 'succeeded' OR ($2 AND state = 'dead'))`,
		olderThan.Seconds(), includeDead)
	return tag.RowsAffected(), err
}

// QueueStats summarises one queue.
type QueueStats struct {
	Queue     string
	Queued    int64
	Running   int64
	Succeeded int64
	Dead      int64
	// OldestReady is how long the longest-waiting ready job has waited.
	OldestReady time.Duration
}

// Stats returns one row per queue.
func (q *Queue) Stats(ctx context.Context) ([]QueueStats, error) {
	rows, err := q.pool.Query(ctx,
		`SELECT queue,
		        count(*) FILTER (WHERE state = 'queued'),
		        count(*) FILTER (WHERE state = 'running'),
		        count(*) FILTER (WHERE state = 'succeeded'),
		        count(*) FILTER (WHERE state = 'dead'),
		        COALESCE(EXTRACT(EPOCH FROM now() - min(run_at) FILTER (WHERE state = 'queued' AND run_at <= now())), 0)::float8
		   FROM relayq_jobs GROUP BY queue ORDER BY queue`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (QueueStats, error) {
		var s QueueStats
		var secs float64
		err := r.Scan(&s.Queue, &s.Queued, &s.Running, &s.Succeeded, &s.Dead, &secs)
		s.OldestReady = time.Duration(secs * float64(time.Second))
		return s, err
	})
}

func leaseResult(tag pgconn.CommandTag, err error) error {
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}
