# 0005: Retry backoff is computed in SQL

Status: accepted

## Context

A failed job should wait before running again, longer each time, and not all at
the same moment. Two code paths set that delay: a worker reporting a failure
(`Fail`), and the reaper reclaiming an expired lease (`Reap`).

## Decision

The delay is one SQL expression used by both:

```
now() + make_interval(secs =>
    LEAST(max, base * 2^(attempt - 1)) * (0.5 + random() * 0.5))
```

Exponential growth capped at `max`, then reduced by a random 0 to 50 percent
("equal jitter") so jobs that failed together spread out. With the defaults
(base 1 s, max 15 min) the waits are about 0.5 to 1 s, 1 to 2 s, 2 to 4 s, and
so on.

Computing it in the database means the reaper, which runs as a single `UPDATE`
over many rows, needs no round trip per job, and both paths use the same
formula by construction.

## Consequences

- The delay uses the database clock, so workers with skewed clocks do not
  disagree about when a job is due.
- The curve is configured per `Queue` (`WithBackoff`), not per job.
- Tests measure the delay after the first and second failure against the
  expected ranges (`TestFailRetriesWithGrowingBackoffThenDies`).
- A permanent failure, or a job out of attempts, skips the delay and becomes
  dead immediately.
