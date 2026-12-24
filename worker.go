package relayq

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

// Handler does the work for one job. Return nil on success. Return an error to
// retry later, or wrap it with Permanent to give up at once.
//
// The context is cancelled when the lease is lost (context.Cause is then
// ErrLeaseLost) or when the worker's shutdown grace period expires. Handlers
// must return promptly on cancellation for the worker to shut down.
// A handler must be idempotent: the same job can be delivered more than once.
type Handler func(ctx context.Context, job Job) error

type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent marks err as not worth retrying: the job goes straight to dead.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

// IsPermanent reports whether err was wrapped with Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

// WorkerConfig tunes a Worker. Zero values take the defaults shown.
type WorkerConfig struct {
	Queue         string        // "default"
	Name          string        // host-pid-random; shows up as locked_by
	Concurrency   int           // 4 jobs at once
	LeaseDuration time.Duration // 30s, minimum 1µs; renewed every third of this while a handler runs
	PollInterval  time.Duration // 1s between looks at an empty queue
	ReapInterval  time.Duration // 10s between reclaiming expired leases
	ShutdownGrace time.Duration // 30s for running jobs to finish after Run's context ends
	Logger        *slog.Logger  // discards by default
}

func (c WorkerConfig) withDefaults() WorkerConfig {
	if c.Queue == "" {
		c.Queue = "default"
	}
	if c.Name == "" {
		host, _ := os.Hostname()
		var b [3]byte
		_, _ = rand.Read(b[:])
		c.Name = fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b[:]))
	}
	if c.Concurrency < 1 {
		c.Concurrency = 4
	}
	if c.LeaseDuration <= 0 {
		c.LeaseDuration = 30 * time.Second
	}
	if c.PollInterval <= 0 {
		c.PollInterval = time.Second
	}
	if c.ReapInterval <= 0 {
		c.ReapInterval = 10 * time.Second
	}
	if c.ShutdownGrace <= 0 {
		c.ShutdownGrace = 30 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	return c
}

// WorkerStats counts what a Worker has done since it was created.
type WorkerStats struct {
	Succeeded int64 // handler returned nil and the job was completed
	Failed    int64 // handler failed; the job was retried or declared dead
	LeaseLost int64 // the lease was lost before the result could be recorded
}

// Worker pulls jobs from one queue and runs handlers for them.
type Worker struct {
	q        *Queue
	cfg      WorkerConfig
	handlers map[string]Handler
	wake     chan struct{}

	succeeded, failed, leaseLost atomic.Int64
}

// NewWorker returns a worker for q. Register handlers with Handle, then Run.
func NewWorker(q *Queue, cfg WorkerConfig) *Worker {
	return &Worker{
		q:        q,
		cfg:      cfg.withDefaults(),
		handlers: map[string]Handler{},
		wake:     make(chan struct{}, 1),
	}
}

// Name is the worker's name, as stored in locked_by.
func (w *Worker) Name() string { return w.cfg.Name }

// Handle registers the handler for a kind of job. Call it before Run.
func (w *Worker) Handle(kind string, h Handler) { w.handlers[kind] = h }

// Stats returns the counters so far.
func (w *Worker) Stats() WorkerStats {
	return WorkerStats{w.succeeded.Load(), w.failed.Load(), w.leaseLost.Load()}
}

// Run works until ctx is cancelled, then waits for running jobs to finish for
// up to ShutdownGrace before cancelling their contexts. It still waits for the
// handlers to return, then records their outcomes. Run returns nil on a clean stop.
func (w *Worker) Run(ctx context.Context) error {
	if len(w.handlers) == 0 {
		return errors.New("relayq: no handlers registered")
	}
	cfg := w.cfg
	if cfg.LeaseDuration < minLeaseDuration {
		return fmt.Errorf("%w: worker lease duration must be at least one microsecond", ErrInvalid)
	}
	if !validName(cfg.Queue) || !validName(cfg.Name) {
		// Every Lease would fail with this, and the worker would log an error
		// every poll without ever working.
		return fmt.Errorf("%w: worker queue and name must be 1 to %d bytes of valid UTF-8 without NUL", ErrInvalid, maxNameLen)
	}

	// Jobs outlive ctx so that stopping the worker lets them finish.
	jobsCtx, cancelJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelJobs()

	slots := make(chan struct{}, cfg.Concurrency)
	var running sync.WaitGroup
	var lastReap time.Time

	for ctx.Err() == nil {
		if time.Since(lastReap) >= cfg.ReapInterval {
			lastReap = time.Now()
			w.reap(ctx)
		}

		if free := cfg.Concurrency - len(slots); free > 0 {
			jobs, err := w.q.Lease(ctx, cfg.Queue, cfg.Name, free, cfg.LeaseDuration)
			if err != nil {
				if ctx.Err() != nil {
					break
				}
				cfg.Logger.Error("lease failed", "err", err)
			}
			for _, j := range jobs {
				slots <- struct{}{}
				running.Add(1)
				go func() {
					defer running.Done()
					// Deferred, so the slot is freed even if the goroutine is
					// ended by runtime.Goexit (a test handler calling t.FailNow).
					defer func() {
						<-slots
						select {
						case w.wake <- struct{}{}:
						default:
						}
					}()
					w.run(jobsCtx, j)
				}()
			}
		}

		timer := time.NewTimer(jitter(cfg.PollInterval))
		select {
		case <-ctx.Done():
		case <-w.wake:
		case <-timer.C:
		}
		timer.Stop()
	}

	done := make(chan struct{})
	go func() { running.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(cfg.ShutdownGrace):
		cfg.Logger.Warn("shutdown grace expired, cancelling running jobs")
		cancelJobs()
		<-done
	}
	return nil
}

func (w *Worker) reap(ctx context.Context) {
	requeued, dead, err := w.q.Reap(ctx, w.cfg.Queue)
	switch {
	case err != nil && ctx.Err() == nil:
		w.cfg.Logger.Error("reap failed", "err", err)
	case requeued+dead > 0:
		w.cfg.Logger.Warn("reclaimed expired leases", "requeued", requeued, "dead", dead)
	}
}

// run executes one leased job and records the outcome.
func (w *Worker) run(ctx context.Context, job Job) {
	cfg := w.cfg
	log := cfg.Logger.With("job", job.ID, "kind", job.Kind, "attempt", job.Attempt)

	// The result must be recorded even if the worker is shutting down, so it
	// gets its own context, started only once the outcome is known.
	finish := func(handlerErr error) {
		record, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		w.finish(record, log, job, handlerErr)
	}

	handler, ok := w.handlers[job.Kind]
	if !ok {
		finish(Permanent(fmt.Errorf("no handler registered for kind %q", job.Kind)))
		return
	}

	jobCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		w.heartbeat(jobCtx, cancel, job)
	}()

	err := call(handler, jobCtx, job)

	lost := errors.Is(context.Cause(jobCtx), ErrLeaseLost)
	cancel(errors.New("job finished"))
	<-hbDone

	if lost {
		// Someone else may be running this job now. Recording a result would be
		// refused anyway, and the other run's result is the one that counts.
		w.leaseLost.Add(1)
		log.Warn("lease lost while running, result discarded")
		return
	}
	finish(err)
}

// finish records the result of a handler, or the reason it never ran.
func (w *Worker) finish(ctx context.Context, log *slog.Logger, job Job, handlerErr error) {
	if handlerErr == nil {
		switch err := w.q.Complete(ctx, job.ID, job.LeaseToken); {
		case err == nil:
			w.succeeded.Add(1)
		case errors.Is(err, ErrLeaseLost):
			w.leaseLost.Add(1)
			log.Warn("lease lost before completion")
		default:
			log.Error("complete failed, the lease will expire and the job will run again", "err", err)
		}
		return
	}

	state, err := w.q.Fail(ctx, job.ID, job.LeaseToken, handlerErr, IsPermanent(handlerErr))
	switch {
	case err == nil:
		w.failed.Add(1)
		log.Warn("job failed", "err", handlerErr, "now", state)
	case errors.Is(err, ErrLeaseLost):
		w.leaseLost.Add(1)
		log.Warn("lease lost before failure could be recorded")
	default:
		log.Error("fail failed, the lease will expire and the job will run again", "err", err)
	}
}

// heartbeat renews the lease until ctx ends. If the lease is gone it cancels
// the handler, since its work is no longer wanted.
func (w *Worker) heartbeat(ctx context.Context, cancel context.CancelCauseFunc, job Job) {
	every := w.cfg.LeaseDuration / 3
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		hb, hbCancel := context.WithTimeout(ctx, every)
		err := w.q.Heartbeat(hb, job.ID, job.LeaseToken, w.cfg.LeaseDuration)
		hbCancel()
		switch {
		case err == nil:
		case errors.Is(err, ErrLeaseLost):
			cancel(ErrLeaseLost)
			return
		case ctx.Err() != nil:
			return
		default:
			// A database blip. Keep trying; if the lease really expires the
			// next successful heartbeat reports ErrLeaseLost.
			w.cfg.Logger.Warn("heartbeat failed", "job", job.ID, "err", err)
		}
	}
}

// call runs the handler and turns a panic into an error.
func call(h Handler, ctx context.Context, job Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			stack := string(debug.Stack())
			if len(stack) > 1500 {
				stack = stack[:1500]
			}
			err = fmt.Errorf("panic: %v\n%s", r, stack)
		}
	}()
	return h(ctx, job)
}

// jitter spreads d by up to 20% either way so idle workers do not poll in step.
func jitter(d time.Duration) time.Duration {
	var b [1]byte
	_, _ = rand.Read(b[:])
	return d - d/5 + time.Duration(int64(d)*2/5*int64(b[0])/255)
}
