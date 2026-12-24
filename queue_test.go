package relayq_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jayyyyqwq/relayq"
	"github.com/jayyyyqwq/relayq/internal/testdb"
)

var ctx = context.Background()

// fastBackoff keeps retry delays short enough for tests.
var fastBackoff = relayq.Backoff{Base: 20 * time.Millisecond, Max: 200 * time.Millisecond}

func setup(t testing.TB) (*relayq.Queue, *pgxpool.Pool) {
	t.Helper()
	pool := testdb.New(t)
	return relayq.New(pool, relayq.WithBackoff(fastBackoff)), pool
}

type tester interface {
	Helper()
	Fatalf(format string, args ...any)
}

func enqueue(t tester, q *relayq.Queue, kind string, opts ...relayq.EnqueueOption) relayq.Job {
	t.Helper()
	j, err := q.Enqueue(ctx, kind, map[string]any{"n": 1}, opts...)
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	return j
}

func lease1(t tester, q *relayq.Queue, lease time.Duration) relayq.Job {
	t.Helper()
	jobs, err := q.Lease(ctx, "default", "w1", 1, lease)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("lease: %d jobs, err %v", len(jobs), err)
	}
	return jobs[0]
}

func get(t tester, q *relayq.Queue, id int64) relayq.Job {
	t.Helper()
	j, err := q.Get(ctx, id)
	if err != nil {
		t.Fatalf("get %d: %v", id, err)
	}
	return j
}

// waitReady polls until a job can be leased again (its backoff has passed).
func waitReady(t *testing.T, q *relayq.Queue, lease time.Duration) relayq.Job {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if jobs, err := q.Lease(ctx, "default", "w2", 1, lease); err != nil {
			t.Fatal(err)
		} else if len(jobs) == 1 {
			return jobs[0]
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("job never became ready")
	return relayq.Job{}
}

func TestEnqueueStoresTheJob(t *testing.T) {
	q, _ := setup(t)
	j, err := q.Enqueue(ctx, "email", map[string]string{"to": "a@example.com"}, relayq.WithPriority(3))
	if err != nil {
		t.Fatal(err)
	}
	if j.ID == 0 || j.Queue != "default" || j.Kind != "email" || j.State != relayq.StateQueued ||
		j.Priority != 3 || j.Attempt != 0 || j.MaxAttempts != 5 || !j.FinishedAt.IsZero() || !j.LeaseExpiresAt.IsZero() {
		t.Fatalf("unexpected job: %+v", j)
	}
	if string(j.Payload) != `{"to": "a@example.com"}` {
		t.Fatalf("payload round trip: %s", j.Payload)
	}
	if got := get(t, q, j.ID); got.ID != j.ID {
		t.Fatalf("get returned %+v", got)
	}
}

func TestEnqueueRejectsBadInput(t *testing.T) {
	q, _ := setup(t)
	tests := map[string]func() error{
		"empty kind":    func() error { _, err := q.Enqueue(ctx, "", nil); return err },
		"NUL in kind":   func() error { _, err := q.Enqueue(ctx, "a\x00b", nil); return err },
		"bad UTF-8":     func() error { _, err := q.Enqueue(ctx, "\xff", nil); return err },
		"empty queue":   func() error { _, err := q.Enqueue(ctx, "k", nil, relayq.OnQueue("")); return err },
		"zero attempts": func() error { _, err := q.Enqueue(ctx, "k", nil, relayq.WithMaxAttempts(0)); return err },
		"unmarshalable": func() error { _, err := q.Enqueue(ctx, "k", make(chan int)); return err },
		// jsonb cannot hold \u0000; this used to surface as a database error.
		"NUL in payload": func() error { _, err := q.Enqueue(ctx, "k", map[string]string{"x": "a\x00b"}); return err },
	}
	for name, run := range tests {
		t.Run(name, func(t *testing.T) {
			if err := run(); !errors.Is(err, relayq.ErrInvalid) {
				t.Fatalf("want ErrInvalid, got %v", err)
			}
		})
	}
}

func TestEnqueueTxIsAtomicWithTheCallersTransaction(t *testing.T) {
	q, pool := setup(t)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.EnqueueTx(ctx, tx, "rolled-back", nil); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	committed, err := q.EnqueueTx(ctx, tx, "committed", nil)
	if err != nil {
		t.Fatal(err)
	}
	// Not visible to anyone else until the caller commits.
	if jobs, _ := q.Lease(ctx, "default", "w", 5, time.Minute); len(jobs) != 0 {
		t.Fatalf("an uncommitted job was leased: %+v", jobs)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	jobs, err := q.Lease(ctx, "default", "w", 5, time.Minute)
	if err != nil || len(jobs) != 1 || jobs[0].ID != committed.ID {
		t.Fatalf("want only the committed job, got %+v (%v)", jobs, err)
	}
}

func TestLeaseOnlyReturnsReadyJobsInPriorityOrder(t *testing.T) {
	q, _ := setup(t)
	low := enqueue(t, q, "low", relayq.WithPriority(0))
	high := enqueue(t, q, "high", relayq.WithPriority(10))
	mid := enqueue(t, q, "mid", relayq.WithPriority(5))
	enqueue(t, q, "later", relayq.RunAt(time.Now().Add(time.Hour)))
	enqueue(t, q, "elsewhere", relayq.OnQueue("other"))

	jobs, err := q.Lease(ctx, "default", "w", 10, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 3 || jobs[0].ID != high.ID || jobs[1].ID != mid.ID || jobs[2].ID != low.ID {
		t.Fatalf("want high, mid, low (the delayed and other-queue jobs excluded), got %+v", ids(jobs))
	}
}

func ids(jobs []relayq.Job) []int64 {
	out := make([]int64, len(jobs))
	for i, j := range jobs {
		out[i] = j.ID
	}
	return out
}

func TestLeaseStampsTheJob(t *testing.T) {
	q, _ := setup(t)
	enqueue(t, q, "k")

	j := lease1(t, q, time.Minute)
	if j.State != relayq.StateRunning || j.Attempt != 1 || j.LeaseToken == "" || j.LockedBy != "w1" {
		t.Fatalf("unexpected leased job: %+v", j)
	}
	if !j.LeaseExpiresAt.After(time.Now().Add(30 * time.Second)) {
		t.Fatalf("lease should run about a minute, expires %v", j.LeaseExpiresAt)
	}
	if jobs, _ := q.Lease(ctx, "default", "w2", 1, time.Minute); len(jobs) != 0 {
		t.Fatal("a leased job must not be leased again")
	}
}

func TestLeaseRejectsBadArguments(t *testing.T) {
	q, _ := setup(t)
	for name, run := range map[string]func() error{
		"n zero":      func() error { _, err := q.Lease(ctx, "default", "w", 0, time.Minute); return err },
		"no duration": func() error { _, err := q.Lease(ctx, "default", "w", 1, 0); return err },
		"sub-microsecond duration": func() error {
			_, err := q.Lease(ctx, "default", "w", 1, time.Nanosecond)
			return err
		},
		"no worker": func() error { _, err := q.Lease(ctx, "default", "", 1, time.Minute); return err },
	} {
		if err := run(); !errors.Is(err, relayq.ErrInvalid) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestHeartbeatDoesNotShortenALeaseForAnInvalidDuration(t *testing.T) {
	q, _ := setup(t)
	enqueue(t, q, "work")
	jobs, err := q.Lease(ctx, "default", "worker", 1, time.Minute)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("lease = %+v: %v", jobs, err)
	}
	job := jobs[0]
	err = q.Heartbeat(ctx, job.ID, job.LeaseToken, time.Nanosecond)
	if !errors.Is(err, relayq.ErrInvalid) {
		t.Fatalf("heartbeat accepted a sub-microsecond extension: %v", err)
	}
	if got := get(t, q, job.ID).LeaseExpiresAt; !got.Equal(job.LeaseExpiresAt) {
		t.Fatalf("invalid heartbeat changed the deadline to %v from %v", got, job.LeaseExpiresAt)
	}
}

// Many workers lease at once. SKIP LOCKED must hand every job to exactly one.
func TestNoJobIsLeasedTwice(t *testing.T) {
	q, _ := setup(t)
	const jobs, workers = 1500, 16
	for i := 0; i < jobs; i++ {
		enqueue(t, q, "k")
	}

	var mu sync.Mutex
	seen := map[int64]int{}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				got, err := q.Lease(ctx, "default", fmt.Sprintf("w%d", w), 7, time.Minute)
				if err != nil {
					t.Errorf("lease: %v", err)
					return
				}
				if len(got) == 0 {
					return
				}
				mu.Lock()
				for _, j := range got {
					seen[j.ID]++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if len(seen) != jobs {
		t.Fatalf("want %d distinct jobs leased, got %d", jobs, len(seen))
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("job %d was leased %d times", id, n)
		}
	}
}

func TestCompleteIsOnlyForTheLeaseHolder(t *testing.T) {
	q, _ := setup(t)
	enqueue(t, q, "k")
	j := lease1(t, q, time.Minute)

	const wrong = "00000000-0000-4000-8000-000000000000"
	if err := q.Complete(ctx, j.ID, wrong); !errors.Is(err, relayq.ErrLeaseLost) {
		t.Fatalf("wrong token: got %v", err)
	}
	if err := q.Complete(ctx, j.ID, j.LeaseToken); err != nil {
		t.Fatal(err)
	}
	done := get(t, q, j.ID)
	if done.State != relayq.StateSucceeded || done.FinishedAt.IsZero() || done.LeaseToken != "" {
		t.Fatalf("unexpected finished job: %+v", done)
	}
	if err := q.Complete(ctx, j.ID, j.LeaseToken); !errors.Is(err, relayq.ErrLeaseLost) {
		t.Fatalf("second complete: got %v", err)
	}
}

func TestExpiredLeaseIsReclaimed(t *testing.T) {
	q, _ := setup(t)
	enqueue(t, q, "k")
	first := lease1(t, q, 100*time.Millisecond)

	if n, d, err := q.Reap(ctx, ""); err != nil || n+d != 0 {
		t.Fatalf("nothing has expired yet, reap found %d/%d (%v)", n, d, err)
	}
	time.Sleep(200 * time.Millisecond)
	requeued, dead, err := q.Reap(ctx, "")
	if err != nil || requeued != 1 || dead != 0 {
		t.Fatalf("want 1 requeued, got %d requeued %d dead (%v)", requeued, dead, err)
	}

	second := waitReady(t, q, time.Minute)
	if second.ID != first.ID || second.Attempt != 2 || second.LeaseToken == first.LeaseToken {
		t.Fatalf("want the same job, attempt 2, new token: %+v then %+v", first, second)
	}
	if second.LastError != "lease expired" {
		t.Fatalf("last_error: %q", second.LastError)
	}
}

// A worker that stalled past its lease must not be able to finish a job that
// someone else now owns. This is what the lease token is for.
func TestStaleWorkerIsFenced(t *testing.T) {
	q, _ := setup(t)
	enqueue(t, q, "k")
	zombie := lease1(t, q, 100*time.Millisecond)

	time.Sleep(200 * time.Millisecond)
	if _, _, err := q.Reap(ctx, ""); err != nil {
		t.Fatal(err)
	}
	owner := waitReady(t, q, time.Minute)

	if err := q.Complete(ctx, zombie.ID, zombie.LeaseToken); !errors.Is(err, relayq.ErrLeaseLost) {
		t.Errorf("stale complete: got %v", err)
	}
	if _, err := q.Fail(ctx, zombie.ID, zombie.LeaseToken, errors.New("boom"), false); !errors.Is(err, relayq.ErrLeaseLost) {
		t.Errorf("stale fail: got %v", err)
	}
	if err := q.Heartbeat(ctx, zombie.ID, zombie.LeaseToken, time.Minute); !errors.Is(err, relayq.ErrLeaseLost) {
		t.Errorf("stale heartbeat: got %v", err)
	}

	if got := get(t, q, owner.ID); got.State != relayq.StateRunning || got.LeaseToken != owner.LeaseToken {
		t.Fatalf("the stale worker disturbed the new owner: %+v", got)
	}
	if err := q.Complete(ctx, owner.ID, owner.LeaseToken); err != nil {
		t.Fatalf("the real owner must still be able to finish: %v", err)
	}
}

// If nobody has reclaimed the job, the original worker finishing late is fine.
func TestLateCompletionWorksIfNobodyReclaimed(t *testing.T) {
	q, _ := setup(t)
	enqueue(t, q, "k")
	j := lease1(t, q, 50*time.Millisecond)
	time.Sleep(120 * time.Millisecond)

	if err := q.Complete(ctx, j.ID, j.LeaseToken); err != nil {
		t.Fatalf("late completion should be accepted: %v", err)
	}
}

func TestHeartbeatExtendsTheLease(t *testing.T) {
	q, _ := setup(t)
	enqueue(t, q, "k")
	j := lease1(t, q, 200*time.Millisecond)

	for i := 0; i < 5; i++ {
		time.Sleep(100 * time.Millisecond)
		if err := q.Heartbeat(ctx, j.ID, j.LeaseToken, 200*time.Millisecond); err != nil {
			t.Fatalf("heartbeat %d: %v", i, err)
		}
		if n, d, _ := q.Reap(ctx, ""); n+d != 0 {
			t.Fatalf("a job with a live heartbeat was reclaimed")
		}
	}
	if err := q.Complete(ctx, j.ID, j.LeaseToken); err != nil {
		t.Fatal(err)
	}
}

func TestFailRetriesWithGrowingBackoffThenDies(t *testing.T) {
	_, pool := setup(t)
	// A wide backoff so the delay can be measured: attempt 1 waits 0.5 to 1s,
	// attempt 2 waits 1 to 2s.
	q := relayq.New(pool, relayq.WithBackoff(relayq.Backoff{Base: time.Second, Max: time.Minute}))
	enqueue(t, q, "k", relayq.WithMaxAttempts(3))

	delayAfter := func(id int64) float64 {
		var secs float64
		if err := pool.QueryRow(ctx,
			`SELECT EXTRACT(EPOCH FROM run_at - now())::float8 FROM relayq_jobs WHERE id = $1`, id).Scan(&secs); err != nil {
			t.Fatal(err)
		}
		return secs
	}

	j := lease1(t, q, time.Minute)
	state, err := q.Fail(ctx, j.ID, j.LeaseToken, errors.New("first"), false)
	if err != nil || state != relayq.StateQueued {
		t.Fatalf("first failure: %v %v", state, err)
	}
	if d := delayAfter(j.ID); d < 0.3 || d > 1.01 {
		t.Fatalf("first backoff should be 0.5 to 1s, was %.2fs", d)
	}
	if got := get(t, q, j.ID); got.LastError != "first" || got.Attempt != 1 {
		t.Fatalf("after first failure: %+v", got)
	}

	// Make it ready now (an operator or a test may reschedule queued jobs).
	if _, err := pool.Exec(ctx, `UPDATE relayq_jobs SET run_at = now() WHERE id = $1`, j.ID); err != nil {
		t.Fatal(err)
	}
	j = lease1(t, q, time.Minute)
	if _, err := q.Fail(ctx, j.ID, j.LeaseToken, errors.New("second"), false); err != nil {
		t.Fatal(err)
	}
	if d := delayAfter(j.ID); d < 0.8 || d > 2.01 {
		t.Fatalf("second backoff should be 1 to 2s, was %.2fs", d)
	}

	if _, err := pool.Exec(ctx, `UPDATE relayq_jobs SET run_at = now() WHERE id = $1`, j.ID); err != nil {
		t.Fatal(err)
	}
	j = lease1(t, q, time.Minute)
	state, err = q.Fail(ctx, j.ID, j.LeaseToken, errors.New("third"), false)
	if err != nil || state != relayq.StateDead {
		t.Fatalf("out of attempts should be dead, got %v %v", state, err)
	}
	dead := get(t, q, j.ID)
	if dead.State != relayq.StateDead || dead.LastError != "third" || dead.Attempt != 3 || dead.FinishedAt.IsZero() {
		t.Fatalf("unexpected dead job: %+v", dead)
	}
}

func TestPermanentFailureSkipsRetries(t *testing.T) {
	q, _ := setup(t)
	enqueue(t, q, "k", relayq.WithMaxAttempts(10))
	j := lease1(t, q, time.Minute)

	state, err := q.Fail(ctx, j.ID, j.LeaseToken, errors.New("bad input"), true)
	if err != nil || state != relayq.StateDead {
		t.Fatalf("want dead, got %v %v", state, err)
	}
}

func TestFailSurvivesErrorTextPostgresCannotStore(t *testing.T) {
	q, _ := setup(t)
	enqueue(t, q, "k")
	j := lease1(t, q, time.Minute)

	// A panic message can contain binary data. Recording it must not fail.
	if _, err := q.Fail(ctx, j.ID, j.LeaseToken, errors.New("bad \x00 byte \xff and more"), false); err != nil {
		t.Fatalf("fail with awkward text: %v", err)
	}
	if got := get(t, q, j.ID); got.LastError == "" {
		t.Fatal("the error should have been recorded in cleaned form")
	}
}

func TestReapDrainsAnExpiredBacklogInBatches(t *testing.T) {
	q, pool := setup(t)
	const jobs = 1107
	if _, err := pool.Exec(ctx,
		`INSERT INTO relayq_jobs (kind) SELECT 'work' FROM generate_series(1, $1::int)`, jobs); err != nil {
		t.Fatal(err)
	}
	leased, err := q.Lease(ctx, "default", "abandoned", jobs, time.Minute)
	if err != nil || len(leased) != jobs {
		t.Fatalf("leased %d jobs: %v", len(leased), err)
	}
	if _, err := pool.Exec(ctx, `UPDATE relayq_jobs SET lease_expires_at = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	for _, want := range []int{1000, 107, 0} {
		requeued, dead, err := q.Reap(ctx, "default")
		if err != nil || dead != 0 || requeued != want {
			t.Fatalf("reaped %d requeued, %d dead: %v, want %d requeued", requeued, dead, err, want)
		}
	}
	if got := countState(t, pool, "queued"); got != jobs {
		t.Fatalf("requeued %d jobs, want %d", got, jobs)
	}
}

func TestReapKillsJobsThatRanOutOfAttempts(t *testing.T) {
	q, _ := setup(t)
	enqueue(t, q, "k", relayq.WithMaxAttempts(1))
	j := lease1(t, q, 50*time.Millisecond)
	time.Sleep(120 * time.Millisecond)

	requeued, dead, err := q.Reap(ctx, "default")
	if err != nil || requeued != 0 || dead != 1 {
		t.Fatalf("want 1 dead, got %d requeued %d dead (%v)", requeued, dead, err)
	}
	if got := get(t, q, j.ID); got.State != relayq.StateDead || got.LastError != "lease expired" {
		t.Fatalf("unexpected: %+v", got)
	}
}

func TestRetryRevivesADeadJob(t *testing.T) {
	q, _ := setup(t)
	enqueue(t, q, "k", relayq.WithMaxAttempts(1))
	j := lease1(t, q, time.Minute)
	if _, err := q.Fail(ctx, j.ID, j.LeaseToken, errors.New("x"), false); err != nil {
		t.Fatal(err)
	}

	if err := q.Retry(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	got := get(t, q, j.ID)
	if got.State != relayq.StateQueued || got.Attempt != 0 || !got.FinishedAt.IsZero() {
		t.Fatalf("unexpected revived job: %+v", got)
	}
	if err := q.Retry(ctx, j.ID); !errors.Is(err, relayq.ErrNotDead) {
		t.Errorf("retrying a queued job: got %v", err)
	}
	if err := q.Retry(ctx, 999999); !errors.Is(err, relayq.ErrNotFound) {
		t.Errorf("retrying a missing job: got %v", err)
	}
}

func TestGetMissingJob(t *testing.T) {
	q, _ := setup(t)
	if _, err := q.Get(ctx, 12345); !errors.Is(err, relayq.ErrNotFound) {
		t.Fatalf("got %v", err)
	}
}

func TestPurgeRemovesOnlyOldFinishedJobs(t *testing.T) {
	q, pool := setup(t)
	done := enqueue(t, q, "done")
	dead := enqueue(t, q, "dead", relayq.WithMaxAttempts(1))
	waiting := enqueue(t, q, "waiting")

	ok := lease1(t, q, time.Minute) // takes the oldest: done
	if ok.ID != done.ID {
		t.Fatalf("expected to lease the first job, got %d", ok.ID)
	}
	if err := q.Complete(ctx, ok.ID, ok.LeaseToken); err != nil {
		t.Fatal(err)
	}
	d := lease1(t, q, time.Minute)
	if d.ID != dead.ID {
		t.Fatalf("expected to lease the second job, got %d", d.ID)
	}
	if _, err := q.Fail(ctx, d.ID, d.LeaseToken, errors.New("x"), false); err != nil {
		t.Fatal(err)
	}

	// Nothing is old enough yet.
	if n, err := q.Purge(ctx, time.Hour, true); err != nil || n != 0 {
		t.Fatalf("fresh jobs purged: %d %v", n, err)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE relayq_jobs DISABLE TRIGGER relayq_jobs_transition`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE relayq_jobs SET finished_at = now() - interval '2 hours' WHERE state IN ('succeeded','dead')`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE relayq_jobs ENABLE TRIGGER relayq_jobs_transition`); err != nil {
		t.Fatal(err)
	}

	if n, err := q.Purge(ctx, time.Hour, false); err != nil || n != 1 {
		t.Fatalf("want only the succeeded job purged, got %d %v", n, err)
	}
	if _, err := q.Get(ctx, dead.ID); err != nil {
		t.Fatalf("dead job should be kept: %v", err)
	}
	if n, err := q.Purge(ctx, time.Hour, true); err != nil || n != 1 {
		t.Fatalf("want the dead job purged with includeDead, got %d %v", n, err)
	}
	if _, err := q.Get(ctx, waiting.ID); err != nil {
		t.Fatalf("queued job must never be purged: %v", err)
	}
}

func TestStats(t *testing.T) {
	q, _ := setup(t)
	enqueue(t, q, "a")
	enqueue(t, q, "b")
	enqueue(t, q, "c", relayq.OnQueue("other"))
	j := lease1(t, q, time.Minute)
	if err := q.Complete(ctx, j.ID, j.LeaseToken); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)

	stats, err := q.Stats(ctx)
	if err != nil || len(stats) != 2 {
		t.Fatalf("want 2 queues, got %+v (%v)", stats, err)
	}
	def := stats[0]
	if def.Queue != "default" || def.Queued != 1 || def.Succeeded != 1 || def.Running != 0 || def.OldestReady <= 0 {
		t.Fatalf("default queue stats: %+v", def)
	}
	if stats[1].Queue != "other" || stats[1].Queued != 1 {
		t.Fatalf("other queue stats: %+v", stats[1])
	}
}
