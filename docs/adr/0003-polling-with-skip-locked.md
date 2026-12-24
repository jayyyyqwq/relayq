# 0003: Poll with FOR UPDATE SKIP LOCKED, no LISTEN/NOTIFY

Status: accepted

## Context

Workers have to find ready jobs without two of them taking the same one.

## Options

1. **`SELECT ... FOR UPDATE` without `SKIP LOCKED`.** Workers queue behind
   each other on the first row.
2. **Advisory locks per job.** Works, but every candidate row needs a lock
   attempt and the locks live outside the table's own concurrency control.
3. **`FOR UPDATE SKIP LOCKED` inside a single `UPDATE ... RETURNING`.** Each
   worker takes the first rows nobody else has locked. One statement leases a
   batch.

For waking workers up: poll on an interval, or use `LISTEN/NOTIFY` so an
enqueue wakes them at once.

## Decision

Option 3, with polling. A partial index on `(queue, priority DESC, run_at, id)
WHERE state = 'queued'` keeps the scan away from finished jobs. A worker
leases as many jobs as it has free slots, and wakes itself the moment a slot
frees instead of waiting for the next poll.

Polling is simple and has no failure mode of its own. `LISTEN/NOTIFY` needs a
dedicated connection per process, loses notifications while that connection is
down, and still needs polling as a fallback.

## What polling costs

Pickup latency for an idle worker, time from enqueue to the handler starting
(median of 5 runs, 12 samples each, `bench/results/2026-10-29-windows.txt`):

| Poll interval | Median | 95th percentile |
|---|---|---|
| 10 ms | 6.0 ms | 11.9 ms |
| 100 ms | 69 ms | 105 ms |
| 1 s | 644 ms | 1,084 ms |

The median is a little over half the poll interval (60 to 70 percent) and the
95th percentile is close to the whole interval, as expected for an arrival at
a random point in the cycle. (An earlier version of this benchmark arrived at
fixed phases of the cycle and reported 455 ms and 809 ms at a 1 s poll; a code
review spotted the phase-locking and the numbers above replace them.) The
default poll interval is 1 second, which suits
background work. Lowering it to 10 ms gives low latency at the price of 100
queries per second per idle worker.

Throughput (same file): a single worker leasing one job at a time completes
about 1,650 jobs per second. Leasing in batches of 10 gives about 3,050.
Sixteen workers with batches of 10 give about 12,300. The batch matters
because each completed job is still its own round trip.

## Consequences

- An idle fleet generates constant light query load (`1 / poll interval` per
  worker). That is the price of not depending on notifications.
- Retried and delayed jobs need no timers: they sit in the table with a future
  `run_at` and polling finds them when due.
- If sub-10 ms pickup ever matters, `LISTEN/NOTIFY` can be added as a wake-up
  hint on top of polling without changing the leasing logic.
