package relayq_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jayyyyqwq/relayq"
)

// With a very large max_attempts, power(2, attempt-1) overflows in Postgres around
// attempt 1025. That used to make Fail error, and because Reap is a single UPDATE
// over many rows, one such row made Reap fail for the whole queue, so no
// expired lease was ever reclaimed.
func TestBackoffDoesNotOverflowAtHighAttemptCounts(t *testing.T) {
	q, pool := setup(t)
	high := enqueue(t, q, "high", relayq.WithMaxAttempts(100000))
	healthy := enqueue(t, q, "healthy", relayq.WithMaxAttempts(5))

	// Jump the counter, as ten days of retries would, bypassing the state machine.
	for _, stmt := range []string{
		`ALTER TABLE relayq_jobs DISABLE TRIGGER relayq_jobs_transition`,
		`UPDATE relayq_jobs SET attempt = 1029 WHERE id = ` + itoa(high.ID),
		`ALTER TABLE relayq_jobs ENABLE TRIGGER relayq_jobs_transition`,
	} {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}

	jobs, err := q.Lease(ctx, "default", "w", 2, time.Minute)
	if err != nil || len(jobs) != 2 {
		t.Fatalf("lease: %d jobs, %v", len(jobs), err)
	}
	var onHigh relayq.Job
	for _, j := range jobs {
		if j.ID == high.ID {
			onHigh = j
		}
	}
	if onHigh.Attempt != 1030 {
		t.Fatalf("setup: attempt is %d", onHigh.Attempt)
	}

	if state, err := q.Fail(ctx, onHigh.ID, onHigh.LeaseToken, errors.New("again"), false); err != nil || state != relayq.StateQueued {
		t.Fatalf("Fail at attempt 1030 should retry, got %v %v", state, err)
	}

	// And Reap must still work for everyone else on the queue.
	if _, err := pool.Exec(ctx, `UPDATE relayq_jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, healthy.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE relayq_jobs SET run_at = now() WHERE id = $1`, high.ID); err != nil {
		t.Fatal(err)
	}
	again, err := q.Lease(ctx, "default", "w", 1, time.Minute) // leases the high job a 1031st time
	if err != nil || len(again) != 1 {
		t.Fatalf("lease: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE relayq_jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, high.ID); err != nil {
		t.Fatal(err)
	}
	requeued, dead, err := q.Reap(ctx, "")
	if err != nil || requeued != 2 || dead != 0 {
		t.Fatalf("Reap with a very high attempt count: %d requeued %d dead (%v)", requeued, dead, err)
	}
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{byte('0' + n%10)}, b...)
	}
	return string(b)
}

// Bad input must come back as ErrInvalid (or ErrLeaseLost for a token that cannot
// be a lease), never as a raw database error that looks like a server fault.
func TestBadArgumentsAreRejectedCleanly(t *testing.T) {
	q, _ := setup(t)
	enqueue(t, q, "k")
	j := lease1(t, q, time.Minute)

	invalid := map[string]func() error{
		"priority beyond 32 bits":     func() error { _, err := q.Enqueue(ctx, "k", nil, relayq.WithPriority(1<<40)); return err },
		"max attempts beyond 32 bits": func() error { _, err := q.Enqueue(ctx, "k", nil, relayq.WithMaxAttempts(1<<40)); return err },
		"lease on a NUL queue":        func() error { _, err := q.Lease(ctx, "a\x00", "w", 1, time.Minute); return err },
		"lease by a NUL worker":       func() error { _, err := q.Lease(ctx, "default", "w\x00", 1, time.Minute); return err },
		"lease by a non-UTF-8 worker": func() error { _, err := q.Lease(ctx, "default", "w\xff", 1, time.Minute); return err },
		"reap a NUL queue":            func() error { _, _, err := q.Reap(ctx, "a\x00"); return err },
		"run at year 300000": func() error {
			_, err := q.Enqueue(ctx, "k", nil, relayq.RunAt(time.Date(300000, 1, 1, 0, 0, 0, 0, time.UTC)))
			return err
		},
	}
	for name, run := range invalid {
		t.Run(name, func(t *testing.T) {
			if err := run(); !errors.Is(err, relayq.ErrInvalid) {
				t.Fatalf("want ErrInvalid, got %v", err)
			}
		})
	}

	for _, token := range []string{"", "not-a-uuid", "00000000-0000-4000-8000-00000000000g", j.LeaseToken + "0"} {
		if err := q.Complete(ctx, j.ID, token); !errors.Is(err, relayq.ErrLeaseLost) {
			t.Errorf("Complete with token %q: %v", token, err)
		}
		if err := q.Heartbeat(ctx, j.ID, token, time.Minute); !errors.Is(err, relayq.ErrLeaseLost) {
			t.Errorf("Heartbeat with token %q: %v", token, err)
		}
		if _, err := q.Fail(ctx, j.ID, token, nil, false); !errors.Is(err, relayq.ErrLeaseLost) {
			t.Errorf("Fail with token %q: %v", token, err)
		}
	}
	// The real token still works afterwards.
	if err := q.Complete(ctx, j.ID, j.LeaseToken); err != nil {
		t.Fatalf("the genuine token stopped working: %v", err)
	}
}

func TestWorkerWithAnUnusableNameRefusesToRun(t *testing.T) {
	q, _ := setup(t)
	for _, cfg := range []relayq.WorkerConfig{
		{Name: "bad\x00name"},
		{Name: "bad\xffname"},
		{Queue: "bad\x00queue"},
	} {
		w := relayq.NewWorker(q, cfg)
		w.Handle("k", func(context.Context, relayq.Job) error { return nil })
		if err := w.Run(ctx); !errors.Is(err, relayq.ErrInvalid) {
			t.Errorf("%+v: want ErrInvalid, got %v", cfg, err)
		}
	}
}

// A handler that ends its goroutine with runtime.Goexit (as t.FailNow does) must
// not leak a concurrency slot.
func TestSlotIsFreedWhenAHandlerGoexits(t *testing.T) {
	q, pool := setup(t)
	for i := 0; i < 6; i++ {
		enqueue(t, q, "exit", relayq.WithMaxAttempts(1))
	}
	cfg := quick("w")
	cfg.Concurrency = 1
	w := relayq.NewWorker(q, cfg)
	w.Handle("exit", func(context.Context, relayq.Job) error {
		goexit()
		return nil
	})
	start(t, w)

	// With a leaked slot only the first job would ever be taken.
	waitFor(t, 10*time.Second, "all jobs to be leased", func() bool {
		return countState(t, pool, "queued") == 0
	})
}
