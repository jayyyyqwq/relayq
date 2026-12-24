// Command testworker is the worker process the crash test kills. For every job
// it writes a row to e2e_runs the moment the handler starts, so the test can
// count how many times each job was really executed.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jayyyyqwq/relayq"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "testworker:", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer pool.Close()

	q := relayq.New(pool, relayq.WithBackoff(relayq.Backoff{Base: 10 * time.Millisecond, Max: 100 * time.Millisecond}))
	w := relayq.NewWorker(q, relayq.WorkerConfig{
		Concurrency:   8,
		LeaseDuration: 500 * time.Millisecond,
		PollInterval:  20 * time.Millisecond,
		ReapInterval:  100 * time.Millisecond,
		ShutdownGrace: time.Second,
	})
	w.Handle("record", func(ctx context.Context, job relayq.Job) error {
		if _, err := pool.Exec(ctx,
			`INSERT INTO e2e_runs (job_id, attempt, worker) VALUES ($1, $2, $3)`,
			job.ID, job.Attempt, w.Name()); err != nil {
			return err
		}
		select {
		case <-time.After(time.Duration(20+job.ID%100) * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	return w.Run(ctx)
}
