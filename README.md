<h1 align="center">relayq</h1>

<p align="center">
  A durable job queue on Postgres, in Go.<br>
  A worker can die at any moment and no job is lost.
</p>

<p align="center">
  <img alt="go" src="https://img.shields.io/badge/go-1.25%2B-00ADD8">
  <img alt="postgres" src="https://img.shields.io/badge/postgres-14%2B-4169E1">
  <img alt="license" src="https://img.shields.io/badge/license-MIT-blue">
</p>

---

## Read this first

Delivery is **at-least-once**. If a worker dies mid-job, the job runs again, so
a handler can run twice for the same job. Handlers must be idempotent. In the
crash test below, about 1 job in 8 ran more than once. Nothing was lost.

## Life of a job

```mermaid
stateDiagram-v2
    [*] --> queued: Enqueue (also inside your transaction)
    queued --> running: Lease (SKIP LOCKED, attempt + 1, new token)
    running --> running: Heartbeat (same token)
    running --> succeeded: Complete
    running --> queued: Fail or lease expired,<br/>after backoff
    running --> dead: out of attempts<br/>or permanent error
    dead --> queued: Retry (attempts reset)
    succeeded --> [*]
```

The database enforces this diagram. An update that leaves it is refused, whoever
sends it.

## What it guarantees

| Guarantee | Enforced by | Shown by |
|---|---|---|
| An enqueued job is never lost | a committed row | `TestKillingWorkersNeverLosesAJob` |
| A job is never leased to two workers | `FOR UPDATE SKIP LOCKED`, and a trigger as a second line | `TestNoJobIsLeasedTwice` |
| A worker whose lease was reclaimed cannot finish the job | random lease token checked on every write | `TestStaleWorkerIsFenced` |
| A dead worker's job comes back | lease expiry plus a reaper | `TestExpiredLeaseIsReclaimed` |
| Failed jobs retry later, then stop | backoff with jitter, then `dead` | `TestFailRetriesWithGrowingBackoffThenDies` |
| No illegal state change, from anyone | `CHECK` constraints and a transition trigger | `statemachine_test.go`, `TestQueueMatchesAModelUnderRandomOperations` |
| A job is enqueued only if your transaction commits | `EnqueueTx` | `TestEnqueueTxIsAtomicWithTheCallersTransaction` |

## Use it as a library

```go
pool, _ := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
_ = relayq.Migrate(ctx, pool) // safe to call on every start
q := relayq.New(pool)

// Enqueue in the same transaction as your own write.
tx, _ := pool.Begin(ctx)
_, _ = tx.Exec(ctx, `INSERT INTO orders (id) VALUES (42)`)
_, _ = q.EnqueueTx(ctx, tx, "send-receipt", map[string]any{"order": 42},
    relayq.WithMaxAttempts(8), relayq.WithPriority(5))
_ = tx.Commit(ctx)

// Elsewhere: a worker.
w := relayq.NewWorker(q, relayq.WorkerConfig{Queue: "default", Concurrency: 8})
w.Handle("send-receipt", func(ctx context.Context, job relayq.Job) error {
    // ctx is cancelled if the lease is lost. Return an error to retry,
    // or relayq.Permanent(err) to give up at once.
    return sendReceipt(ctx, job.Payload)
})
_ = w.Run(ctx) // returns after ctx ends and running jobs finish
```

Error handling is omitted above. `Enqueue` works the same way without a
transaction. A worker heartbeats while a handler runs, recovers panics, and stops
taking new work when its context ends. After `ShutdownGrace` it cancels
active handlers and waits for them to return.

## Try it

Run the demo entirely in containers with `docker compose --profile worker up -d --build --wait`.
Then enqueue and inspect a job from the same image.

```bash
docker compose exec worker relayq enqueue echo '{"hello":"world"}'
docker compose exec worker relayq stats
```

For Go development with just PostgreSQL in Docker, run the scripts below.

```bash
./scripts/setup.sh
docker compose up -d --wait postgres
./scripts/run.sh                       # vet, test, then a demo worker
```

In a second terminal:

```bash
go run ./cmd/relayq enqueue echo '{"hello":"world"}'
go run ./cmd/relayq enqueue sleep '{"ms":3000}' -priority 5
go run ./cmd/relayq enqueue fail -max-attempts 3
go run ./cmd/relayq stats
```

| Command | |
|---|---|
| `relayq migrate` | create or upgrade the tables |
| `relayq enqueue KIND [JSON]` | flags `-queue -priority -max-attempts -delay` |
| `relayq work` | demo handlers `echo`, `sleep`, `fail` |
| `relayq stats` | jobs per queue and state, and the oldest ready job's wait |
| `relayq retry ID` | put a dead job back with fresh attempts |
| `relayq purge 72h [-dead]` | delete old finished jobs |

## Evidence

- **Crash test.** `internal/e2e` builds a real worker binary, enqueues 900 jobs,
  runs 4 worker processes and hard-kills a random one every 80 to 250 ms. A
  run takes about 7 seconds and sees about 25 kills. Every job still succeeds
  and none is dead or stuck. About 110 jobs run more than once, which is the
  at-least-once cost, and the test fails if none does (that would mean recovery
  never ran).
- **Model-based test.** Random sequences of enqueue, lease, complete, fail,
  lease expiry and retry run against an in-memory model of each job's state.
  The database must match the model after every step (100 sequences).
- **Mutation checks.** Removing the lease-token check from `Complete` fails
  three tests. Removing `SKIP LOCKED` makes workers collide, and the trigger
  refuses the double leases, so that test fails with a database error.
- **Recovery tests.** A worker resumes after database connectivity returns.
  The reaper drains 1,107 expired jobs across two batches.
  [Failure modes and test names](docs/failure-modes.md)
- **Benchmarks.** Enqueue, lease and complete, and idle pickup latency have
  recorded Linux and Windows runs. [Method and results](bench/README.md)
- **Decisions.** [`docs/adr/`](docs/adr/) has five records, including what
  polling costs in latency (a bit over half the poll interval at the median).
- **Failure modes.** [`docs/failure-modes.md`](docs/failure-modes.md) says what
  breaks, what happens, and which test shows it, including what is not tested.

## Known limitations

- **At-least-once, not exactly-once.** See the top of this page.
- **Polling.** An idle worker queries once per poll interval (1 s by default),
  and a job waits a little over half of it at the median. No `LISTEN/NOTIFY`.
- **One table.** Throughput is bounded by one Postgres. There is no sharding
  across databases.
- **No uniqueness or dedupe.** Enqueueing the same work twice makes two jobs.
- **No scheduling.** A delayed job runs once at a time you choose. There is no
  cron.
- **Payloads are plain JSON in your database.** Do not put secrets in them.
  A string containing `\u0000` is rejected.
- **No dashboard.** `relayq stats` and SQL are the interface.
- **Benchmarks share one laptop.** Linux results use constrained Docker
  containers. The Windows baseline used native PostgreSQL.

## When to use something else

For production, [River](https://github.com/riverqueue/river) is the mature Go
queue on Postgres, with uniqueness, scheduling, a UI and years of use. This
project is a small, readable implementation whose guarantees are written down
and tested; it is not a replacement for River.

## Layout

```
queue.go               Queue: Enqueue, Lease, Complete, Fail, Reap, Retry, Purge, Stats
worker.go              Worker: leasing loop, heartbeats, panic recovery, shutdown
migrate.go             embedded schema migrations
migrations/            the schema, constraints and state-machine triggers
cmd/relayq/            the CLI
internal/e2e/          kills real worker processes mid-job
internal/testdb/       a fresh schema per test
bench/                 benchmarks, method and recorded results
docs/                  ADRs and the failure-mode table
```

[MIT licence](LICENSE)
