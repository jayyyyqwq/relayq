// Command relayq is a small CLI for the relayq job queue.
//
//	relayq migrate                        create or upgrade the tables
//	relayq enqueue KIND [JSON]            add a job (flags: -queue -priority -max-attempts -delay)
//	relayq work                           run demo handlers: echo, sleep, fail (flags: -queue -concurrency)
//	relayq stats                          jobs per queue and state
//	relayq retry ID                       put a dead job back on the queue
//	relayq purge DURATION                 delete succeeded jobs that finished longer ago than DURATION (flag: -dead)
//
// The database comes from the DATABASE_URL environment variable.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jayyyyqwq/relayq"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// After the first signal, give the default behaviour back so that a second
	// Ctrl-C ends the process instead of waiting out the shutdown grace.
	go func() { <-ctx.Done(); stop() }()

	if err := run(ctx, os.Args[1:], os.Getenv("DATABASE_URL"), os.Stdout, os.Stderr); err != nil {
		msg := err.Error()
		if !strings.HasPrefix(msg, "relayq:") {
			msg = "relayq: " + msg
		}
		fmt.Fprintln(os.Stderr, msg)
		os.Exit(1)
	}
}

const usage = "usage: relayq migrate | enqueue KIND [JSON] | work | stats | retry ID | purge DURATION"

func run(ctx context.Context, args []string, databaseURL string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	cmd, args := args[0], args[1:]
	switch cmd {
	case "migrate", "enqueue", "work", "stats", "retry", "purge":
	default:
		return fmt.Errorf("unknown command %q\n%s", cmd, usage)
	}
	if databaseURL == "" {
		return errors.New("DATABASE_URL is not set")
	}

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("database: %w", err)
	}
	if cmd == "migrate" || cmd == "enqueue" || cmd == "work" {
		if err := relayq.Migrate(ctx, pool); err != nil {
			return err
		}
	} else {
		// Commands that only look at or tidy existing jobs must not create tables
		// in whatever database DATABASE_URL happens to point at.
		var table *string
		if err := pool.QueryRow(ctx, `SELECT to_regclass('relayq_jobs')::text`).Scan(&table); err != nil {
			return err
		}
		if table == nil {
			return errors.New("this database has no relayq tables; run: relayq migrate")
		}
	}
	q := relayq.New(pool)

	switch cmd {
	case "migrate":
		fmt.Fprintln(stdout, "schema is up to date")
		return nil
	case "enqueue":
		return enqueue(ctx, q, args, stdout)
	case "work":
		return work(ctx, q, args, stderr)
	case "stats":
		return stats(ctx, q, stdout)
	case "retry":
		return retry(ctx, q, args, stdout)
	default:
		return purge(ctx, q, args, stdout)
	}
}

func enqueue(ctx context.Context, q *relayq.Queue, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("enqueue", flag.ContinueOnError)
	queue := fs.String("queue", "default", "queue name")
	priority := fs.Int("priority", 0, "higher runs first")
	maxAttempts := fs.Int("max-attempts", 5, "attempts before the job is dead")
	delay := fs.Duration("delay", 0, "do not run before this long from now")
	// Flags may come after the positional arguments, so split them out first.
	pos, flags := splitArgs(args)
	if err := fs.Parse(flags); err != nil {
		return err
	}
	if len(pos) < 1 || len(pos) > 2 {
		return errors.New("usage: relayq enqueue KIND [JSON] [flags]")
	}
	var payload any = struct{}{}
	if len(pos) == 2 {
		var raw json.RawMessage
		if err := json.Unmarshal([]byte(pos[1]), &raw); err != nil {
			return fmt.Errorf("payload is not valid JSON: %w", err)
		}
		payload = raw
	}
	opts := []relayq.EnqueueOption{relayq.OnQueue(*queue), relayq.WithPriority(*priority), relayq.WithMaxAttempts(*maxAttempts)}
	if *delay > 0 {
		opts = append(opts, relayq.RunAt(time.Now().Add(*delay)))
	}
	j, err := q.Enqueue(ctx, pos[0], payload, opts...)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "enqueued job %d (%s on %s)\n", j.ID, j.Kind, j.Queue)
	return nil
}

// splitArgs separates positional arguments from "-flag value" pairs and
// "-flag=value" / "-bool" flags, so that flags can follow the arguments.
func splitArgs(args []string) (positional, flags []string) {
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			// Everything after -- is positional, even if it starts with a dash.
			return append(positional, args[i+1:]...), flags
		}
		if _, err := strconv.ParseFloat(a, 64); err == nil {
			positional = append(positional, a) // a negative number is a value, not a flag
			continue
		}
		if len(a) > 1 && a[0] == '-' {
			flags = append(flags, a)
			if !strings.Contains(a, "=") && a != "-dead" && a != "--dead" && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		positional = append(positional, a)
	}
	return positional, flags
}

func work(ctx context.Context, q *relayq.Queue, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("work", flag.ContinueOnError)
	queue := fs.String("queue", "default", "queue to work")
	concurrency := fs.Int("concurrency", 4, "jobs at once")
	if err := fs.Parse(args); err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(stderr, nil))

	w := relayq.NewWorker(q, relayq.WorkerConfig{Queue: *queue, Concurrency: *concurrency, Logger: log})
	w.Handle("echo", func(_ context.Context, j relayq.Job) error {
		log.Info("echo", "job", j.ID, "payload", string(j.Payload))
		return nil
	})
	w.Handle("sleep", func(ctx context.Context, j relayq.Job) error {
		var p struct {
			MS int `json:"ms"`
		}
		if err := json.Unmarshal(j.Payload, &p); err != nil {
			return relayq.Permanent(fmt.Errorf("payload needs {\"ms\": N}: %w", err))
		}
		select {
		case <-time.After(time.Duration(p.MS) * time.Millisecond):
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	})
	w.Handle("fail", func(context.Context, relayq.Job) error { return errors.New("this handler always fails") })

	log.Info("working", "queue", *queue, "worker", w.Name(), "handlers", "echo, sleep, fail")
	return w.Run(ctx)
}

func stats(ctx context.Context, q *relayq.Queue, out io.Writer) error {
	rows, err := q.Stats(ctx)
	if err != nil {
		return err
	}
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "QUEUE\tQUEUED\tRUNNING\tSUCCEEDED\tDEAD\tOLDEST READY")
	for _, s := range rows {
		fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%d\t%s\n", s.Queue, s.Queued, s.Running, s.Succeeded, s.Dead, s.OldestReady.Round(time.Millisecond))
	}
	return tw.Flush()
}

func retry(ctx context.Context, q *relayq.Queue, args []string, out io.Writer) error {
	if len(args) != 1 {
		return errors.New("usage: relayq retry ID")
	}
	id, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil {
		return fmt.Errorf("job id must be a number: %w", err)
	}
	if err := q.Retry(ctx, id); err != nil {
		return err
	}
	fmt.Fprintf(out, "job %d is queued again\n", id)
	return nil
}

func purge(ctx context.Context, q *relayq.Queue, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("purge", flag.ContinueOnError)
	dead := fs.Bool("dead", false, "also delete dead jobs")
	pos, flags := splitArgs(args)
	if err := fs.Parse(flags); err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("usage: relayq purge DURATION [-dead]")
	}
	age, err := time.ParseDuration(pos[0])
	if err != nil {
		return fmt.Errorf("DURATION must look like 72h or 30m: %v", err)
	}
	if age < 0 {
		return errors.New("DURATION must not be negative")
	}
	n, err := q.Purge(ctx, age, *dead)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "deleted %d jobs\n", n)
	return nil
}
