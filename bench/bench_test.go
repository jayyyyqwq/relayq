// Package bench measures the queue. See bench/README.md for the method.
//
//	RELAYQ_TEST_DATABASE_URL=... go test -run '^$' -bench . -benchtime 2s -count 5 ./bench
package bench

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jayyyyqwq/relayq"
	"github.com/jayyyyqwq/relayq/internal/testdb"
)

var ctx = context.Background()

// BenchmarkEnqueue measures adding jobs from many goroutines.
func BenchmarkEnqueue(b *testing.B) {
	q := relayq.New(testdb.New(b))
	b.SetParallelism(2) // 2 x GOMAXPROCS goroutines
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := q.Enqueue(ctx, "k", map[string]int{"n": 1}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// BenchmarkLeaseAndComplete drains b.N preloaded jobs with a fixed number of
// workers. Each worker leases a batch and completes the jobs one by one, which
// is what Worker does. ns/op is the cost of one job through the whole cycle.
func BenchmarkLeaseAndComplete(b *testing.B) {
	for _, workers := range []int{1, 4, 16} {
		for _, batch := range []int{1, 10} {
			b.Run(fmt.Sprintf("workers=%d/batch=%d", workers, batch), func(b *testing.B) {
				pool := testdb.New(b)
				q := relayq.New(pool)
				if _, err := pool.Exec(ctx,
					`INSERT INTO relayq_jobs (kind) SELECT 'k' FROM generate_series(1, $1::int)`, b.N); err != nil {
					b.Fatal(err)
				}

				var done atomic.Int64
				var wg sync.WaitGroup
				b.ResetTimer()
				for w := 0; w < workers; w++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						name := fmt.Sprintf("w%d", w)
						for {
							jobs, err := q.Lease(ctx, "default", name, batch, time.Minute)
							if err != nil {
								b.Error(err)
								return
							}
							if len(jobs) == 0 {
								return
							}
							for _, j := range jobs {
								if err := q.Complete(ctx, j.ID, j.LeaseToken); err != nil {
									b.Error(err)
									return
								}
							}
							done.Add(int64(len(jobs)))
						}
					}()
				}
				wg.Wait()
				b.StopTimer()
				if int(done.Load()) != b.N {
					b.Fatalf("drained %d of %d jobs", done.Load(), b.N)
				}
			})
		}
	}
}

// BenchmarkPickupLatency measures how long a job waits between being enqueued
// and its handler starting, for an otherwise idle worker. This is the price of
// polling: the configured poll interval is the largest contributor.
func BenchmarkPickupLatency(b *testing.B) {
	for _, poll := range []time.Duration{10 * time.Millisecond, 100 * time.Millisecond, time.Second} {
		b.Run("poll="+poll.String(), func(b *testing.B) {
			pool := testdb.New(b)
			q := relayq.New(pool)

			started := make(chan time.Time, 1)
			w := relayq.NewWorker(q, relayq.WorkerConfig{Concurrency: 1, PollInterval: poll, ReapInterval: time.Minute})
			w.Handle("k", func(context.Context, relayq.Job) error {
				started <- time.Now()
				return nil
			})
			runCtx, cancel := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() { _ = w.Run(runCtx); close(done) }()
			defer func() { cancel(); <-done }()

			// Each iteration takes a fixed number of samples, so even the 1s
			// poll (where b.N stays 1) yields enough for a median.
			const perIteration = 12
			samples := make([]time.Duration, 0, b.N*perIteration)
			b.ResetTimer()
			for i := 0; i < b.N*perIteration; i++ {
				// Arrive at a uniformly random point of the worker's poll cycle.
				// A fixed pattern would phase-lock to the cycle (each sleep starts
				// right after the previous job did) and understate the tail.
				time.Sleep(poll + time.Duration(rand.Int64N(int64(poll))))
				if _, err := q.Enqueue(ctx, "k", nil); err != nil {
					b.Fatal(err)
				}
				at := time.Now() // after Enqueue returns, as documented
				// A worker can start before the producer receives its commit reply.
				samples = append(samples, max((<-started).Sub(at), 0))
			}
			b.StopTimer()
			sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
			b.ReportMetric(float64(samples[len(samples)/2].Microseconds())/1000, "median-ms")
			b.ReportMetric(float64(samples[len(samples)*95/100].Microseconds())/1000, "p95-ms")
		})
	}
}
