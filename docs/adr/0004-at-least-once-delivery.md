# 0004: At-least-once delivery, transactional enqueue

Status: accepted

## Context

When a worker dies mid-job, the queue cannot know whether the handler did its
work. It can re-run the job, which risks doing the work twice, or give up on it,
which risks never doing it.

## Decision

At-least-once. A job whose worker dies is run again after its lease expires.
Exactly-once is not claimed, because for work that touches the outside world
(an email, a payment, a webhook) no queue can provide it. Handlers must be
idempotent, and the README says so at the top.

The crash test measures what this costs. With 900 jobs, four worker processes
and a hard kill every 80 to 250 ms (23 to 26 kills per run), every job still
succeeded, and about 12 to 13 percent of jobs ran more than once (in one run,
1,009 executions for 900 jobs, with 109 jobs run more than once). None was lost.

## Enqueue inside your own transaction

`EnqueueTx` takes the caller's `pgx.Tx`. The job exists only if the
surrounding transaction commits, so "save the order and send the receipt"
cannot half-happen. This is the main reason to build a queue on the same
database as the application, and the thing a separate broker cannot offer
without a second system. It is tested (`TestEnqueueTxIsAtomicWithTheCallersTransaction`).

## Attempts are counted when a job is leased

Every lease adds one attempt, whether the handler then succeeds, fails, or its
worker is killed. A job whose workers keep dying consumes its attempts and ends
up dead with `last_error = 'lease expired'`. That is intended: a job that
kills every worker that touches it should stop. The crash test sets
`max_attempts` to 100 so that its kills do not cause it.

## Consequences

- Handlers need an idempotency key of their own (a unique constraint, or a
  check against a record of what was done). The job id and attempt number are
  available on the `Job`.
- A handler that cannot be made idempotent should record its progress in the
  same transaction as its side effect, or the system around it should accept
  rare duplicates.
- Dead jobs are kept, with the last error, until someone retries or purges
  them. `relayq retry` and `relayq purge` do both.
