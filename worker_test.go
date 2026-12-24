package relayq_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jayyyyqwq/relayq"
)

func quick(name string) relayq.WorkerConfig {
	return relayq.WorkerConfig{
		Name:          name,
		Concurrency:   4,
		LeaseDuration: 300 * time.Millisecond,
		PollInterval:  10 * time.Millisecond,
		ReapInterval:  50 * time.Millisecond,
		ShutdownGrace: 2 * time.Second,
	}
}

// start runs w and returns a function that stops it and checks it stopped cleanly.
func start(t *testing.T, w *relayq.Worker) (stop func()) {
	t.Helper()
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("worker stopped with %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Error("worker did not stop")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func waitFor(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func stateOf(t *testing.T, q *relayq.Queue, id int64) relayq.Job { return get(t, q, id) }

func countState(t *testing.T, pool *pgxpool.Pool, state string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM relayq_jobs WHERE state = $1`, state).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestWorkerRunsEveryJob(t *testing.T) {
	q, pool := setup(t)
	const jobs = 60
	for i := 0; i < jobs; i++ {
		enqueue(t, q, "work")
	}
	var ran atomic.Int64
	w := relayq.NewWorker(q, quick("w"))
	w.Handle("work", func(context.Context, relayq.Job) error { ran.Add(1); return nil })
	start(t, w)

	waitFor(t, 10*time.Second, "all jobs to succeed", func() bool { return countState(t, pool, "succeeded") == jobs })
	// The counter is bumped just after the database commit, so wait for it too.
	waitFor(t, 5*time.Second, "the worker's own count", func() bool { return w.Stats().Succeeded == jobs })
	if ran.Load() != jobs {
		t.Fatalf("handler ran %d times for %d jobs", ran.Load(), jobs)
	}
	if s := w.Stats(); s.Succeeded != jobs || s.Failed != 0 || s.LeaseLost != 0 {
		t.Fatalf("stats: %+v", s)
	}
}

func TestWorkerResumesAfterDatabaseDialFailures(t *testing.T) {
	q, observer := setup(t)
	config := observer.Config()
	config.MaxConns = 2
	dial := config.ConnConfig.DialFunc
	var disconnected atomic.Bool
	dialFailed := make(chan struct{}, 1)
	config.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		if disconnected.Load() {
			select {
			case dialFailed <- struct{}{}:
			default:
			}
			return nil, errors.New("simulated worker database disconnection")
		}
		return dial(ctx, network, address)
	}
	workerPool, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(workerPool.Close)
	w := relayq.NewWorker(relayq.New(workerPool), quick("resilient"))
	w.Handle("work", func(context.Context, relayq.Job) error { return nil })
	first := enqueue(t, q, "work")
	start(t, w)
	waitFor(t, 10*time.Second, "first job to succeed", func() bool {
		return stateOf(t, q, first.ID).State == relayq.StateSucceeded
	})

	disconnected.Store(true)
	workerPool.Reset()
	select {
	case <-dialFailed:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not try to reconnect")
	}
	queued := enqueue(t, q, "work")
	if got := stateOf(t, q, queued.ID); got.State != relayq.StateQueued || got.Attempt != 0 {
		t.Fatalf("job during outage = %+v", got)
	}

	disconnected.Store(false)
	waitFor(t, 10*time.Second, "queued job to succeed after reconnect", func() bool {
		return stateOf(t, q, queued.ID).State == relayq.StateSucceeded
	})
	if got := stateOf(t, q, queued.ID); got.Attempt != 1 {
		t.Fatalf("resumed job ran %d times, want 1", got.Attempt)
	}
}

func TestWorkerRejectsLeaseDurationBelowDatabasePrecision(t *testing.T) {
	config := quick("tiny-lease")
	config.LeaseDuration = time.Nanosecond
	w := relayq.NewWorker(nil, config)
	w.Handle("work", func(context.Context, relayq.Job) error { return nil })
	if err := w.Run(t.Context()); !errors.Is(err, relayq.ErrInvalid) {
		t.Fatalf("want ErrInvalid before opening a lease, got %v", err)
	}
}

func TestFailingHandlerRetriesThenJobIsDead(t *testing.T) {
	q, _ := setup(t)
	j := enqueue(t, q, "flaky", relayq.WithMaxAttempts(3))
	var calls atomic.Int64
	w := relayq.NewWorker(q, quick("w"))
	w.Handle("flaky", func(context.Context, relayq.Job) error {
		calls.Add(1)
		return errors.New("upstream is down")
	})
	start(t, w)

	waitFor(t, 10*time.Second, "job to die", func() bool { return stateOf(t, q, j.ID).State == relayq.StateDead })
	got := stateOf(t, q, j.ID)
	if calls.Load() != 3 || got.Attempt != 3 || !strings.Contains(got.LastError, "upstream is down") {
		t.Fatalf("calls=%d job=%+v", calls.Load(), got)
	}
}

func TestPanicIsRecoveredAndRetried(t *testing.T) {
	q, _ := setup(t)
	first := enqueue(t, q, "boom")
	var calls atomic.Int64
	w := relayq.NewWorker(q, quick("w"))
	w.Handle("boom", func(context.Context, relayq.Job) error {
		if calls.Add(1) == 1 {
			panic("kaboom")
		}
		return nil
	})
	w.Handle("ok", func(context.Context, relayq.Job) error { return nil })
	start(t, w)

	waitFor(t, 10*time.Second, "retry to succeed", func() bool { return stateOf(t, q, first.ID).State == relayq.StateSucceeded })
	if got := stateOf(t, q, first.ID); got.Attempt != 2 {
		t.Fatalf("want 2 attempts, got %+v", got)
	}
	// The worker must have survived the panic.
	later := enqueue(t, q, "ok")
	waitFor(t, 10*time.Second, "worker to keep working", func() bool { return stateOf(t, q, later.ID).State == relayq.StateSucceeded })
}

func TestPermanentErrorAndUnknownKindGoStraightToDead(t *testing.T) {
	q, _ := setup(t)
	perm := enqueue(t, q, "bad-input", relayq.WithMaxAttempts(10))
	unknown := enqueue(t, q, "nobody-handles-this", relayq.WithMaxAttempts(10))
	var calls atomic.Int64
	w := relayq.NewWorker(q, quick("w"))
	w.Handle("bad-input", func(context.Context, relayq.Job) error {
		calls.Add(1)
		return relayq.Permanent(errors.New("cannot parse"))
	})
	start(t, w)

	for _, id := range []int64{perm.ID, unknown.ID} {
		waitFor(t, 10*time.Second, "job to die", func() bool { return stateOf(t, q, id).State == relayq.StateDead })
		if got := stateOf(t, q, id); got.Attempt != 1 {
			t.Errorf("job %d should die on the first attempt, got %+v", id, got)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("a permanent failure was retried: %d calls", calls.Load())
	}
	if !strings.Contains(stateOf(t, q, unknown.ID).LastError, "no handler registered") {
		t.Fatalf("last_error: %q", stateOf(t, q, unknown.ID).LastError)
	}
}

// The handler takes four times longer than the lease. Heartbeats must keep the
// lease alive, even with a second worker reaping aggressively.
func TestHeartbeatKeepsALongJobFromBeingStolen(t *testing.T) {
	q, _ := setup(t)
	j := enqueue(t, q, "slow")
	var calls atomic.Int64
	handler := func(context.Context, relayq.Job) error {
		calls.Add(1)
		time.Sleep(1200 * time.Millisecond)
		return nil
	}
	a := relayq.NewWorker(q, quick("a"))
	b := relayq.NewWorker(q, quick("b"))
	a.Handle("slow", handler)
	b.Handle("slow", handler)
	start(t, a)
	start(t, b)

	waitFor(t, 10*time.Second, "job to succeed", func() bool { return stateOf(t, q, j.ID).State == relayq.StateSucceeded })
	if calls.Load() != 1 {
		t.Fatalf("the job ran %d times; its lease should have been kept alive", calls.Load())
	}
	if got := stateOf(t, q, j.ID); got.Attempt != 1 {
		t.Fatalf("unexpected attempts: %+v", got)
	}
}

// When the lease is taken away, the handler is told to stop, and its result is
// not recorded over the new owner's.
func TestLostLeaseCancelsTheHandler(t *testing.T) {
	q, pool := setup(t)
	j := enqueue(t, q, "stuck")

	var calls atomic.Int64
	started := make(chan struct{})
	cause := make(chan error, 1)
	w := relayq.NewWorker(q, quick("w"))
	w.Handle("stuck", func(ctx context.Context, _ relayq.Job) error {
		if calls.Add(1) > 1 {
			return nil // the re-run finishes at once
		}
		close(started)
		<-ctx.Done()
		cause <- context.Cause(ctx)
		return ctx.Err()
	})
	start(t, w)

	<-started
	// Expire the lease and reclaim it, as another worker's reaper would.
	if _, err := pool.Exec(ctx, `UPDATE relayq_jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, j.ID); err != nil {
		t.Fatal(err)
	}
	if _, _, err := q.Reap(ctx, ""); err != nil {
		t.Fatal(err)
	}

	select {
	case c := <-cause:
		if !errors.Is(c, relayq.ErrLeaseLost) {
			t.Fatalf("handler was cancelled for the wrong reason: %v", c)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the handler was never told its lease was lost")
	}
	waitFor(t, 10*time.Second, "the re-run to succeed", func() bool { return stateOf(t, q, j.ID).State == relayq.StateSucceeded })
	waitFor(t, 5*time.Second, "the worker's own counts", func() bool {
		s := w.Stats()
		return s.LeaseLost == 1 && s.Succeeded == 1
	})
	if s := w.Stats(); s.LeaseLost != 1 || s.Succeeded != 1 {
		t.Fatalf("stats: %+v", s)
	}
}

func TestShutdownLetsRunningJobsFinish(t *testing.T) {
	q, _ := setup(t)
	j := enqueue(t, q, "slow")
	started := make(chan struct{})
	w := relayq.NewWorker(q, quick("w"))
	w.Handle("slow", func(context.Context, relayq.Job) error {
		close(started)
		time.Sleep(400 * time.Millisecond)
		return nil
	})
	stop := start(t, w)

	<-started
	stop() // returns only after Run does
	if got := stateOf(t, q, j.ID); got.State != relayq.StateSucceeded {
		t.Fatalf("a job running at shutdown should finish and be recorded: %+v", got)
	}
}

func TestShutdownGraceCancelsAndRecordsStuckJobs(t *testing.T) {
	q, _ := setup(t)
	j := enqueue(t, q, "stuck", relayq.WithMaxAttempts(5))
	started := make(chan struct{})
	cfg := quick("w")
	cfg.ShutdownGrace = 100 * time.Millisecond
	w := relayq.NewWorker(q, cfg)
	w.Handle("stuck", func(ctx context.Context, _ relayq.Job) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	stop := start(t, w)

	<-started
	began := time.Now()
	stop()
	if time.Since(began) > 3*time.Second {
		t.Fatalf("shutdown took %v with a 100ms grace", time.Since(began))
	}
	got := stateOf(t, q, j.ID)
	if got.State != relayq.StateQueued || !strings.Contains(got.LastError, "context canceled") {
		t.Fatalf("a stuck job should be recorded as failed and queued for retry: %+v", got)
	}
}

func TestConcurrencyLimitIsRespected(t *testing.T) {
	q, pool := setup(t)
	const jobs, limit = 24, 3
	for i := 0; i < jobs; i++ {
		enqueue(t, q, "work")
	}
	var inflight, peak atomic.Int64
	cfg := quick("w")
	cfg.Concurrency = limit
	w := relayq.NewWorker(q, cfg)
	w.Handle("work", func(context.Context, relayq.Job) error {
		n := inflight.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(40 * time.Millisecond)
		inflight.Add(-1)
		return nil
	})
	start(t, w)

	waitFor(t, 15*time.Second, "all jobs", func() bool { return countState(t, pool, "succeeded") == jobs })
	if peak.Load() != limit {
		t.Fatalf("want a peak of exactly %d concurrent jobs, saw %d", limit, peak.Load())
	}
}

func TestWorkerIgnoresOtherQueues(t *testing.T) {
	q, _ := setup(t)
	mine := enqueue(t, q, "work", relayq.OnQueue("mine"))
	theirs := enqueue(t, q, "work", relayq.OnQueue("theirs"))
	cfg := quick("w")
	cfg.Queue = "mine"
	w := relayq.NewWorker(q, cfg)
	w.Handle("work", func(context.Context, relayq.Job) error { return nil })
	start(t, w)

	waitFor(t, 10*time.Second, "own job", func() bool { return stateOf(t, q, mine.ID).State == relayq.StateSucceeded })
	time.Sleep(100 * time.Millisecond)
	if got := stateOf(t, q, theirs.ID); got.State != relayq.StateQueued {
		t.Fatalf("a job on another queue was touched: %+v", got)
	}
}

func TestRunNeedsHandlers(t *testing.T) {
	q, _ := setup(t)
	if err := relayq.NewWorker(q, quick("w")).Run(ctx); err == nil {
		t.Fatal("a worker with no handlers should refuse to run")
	}
}

func TestPermanentWrapping(t *testing.T) {
	base := errors.New("x")
	if relayq.IsPermanent(base) || !relayq.IsPermanent(relayq.Permanent(base)) {
		t.Fatal("IsPermanent misreports")
	}
	if !errors.Is(relayq.Permanent(base), base) {
		t.Fatal("Permanent must keep the cause reachable")
	}
	if relayq.Permanent(nil) != nil {
		t.Fatal("Permanent(nil) must stay nil")
	}
}
