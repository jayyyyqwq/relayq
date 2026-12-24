# 0002: Leases with a random token per lease

Status: accepted

## Context

A worker can die, or stall for long enough that everyone assumes it died. The
queue must give the job to someone else. But the stalled worker may wake up
and try to finish a job that is no longer its own.

## Options for deciding who may finish a job

1. **Worker name.** `WHERE locked_by = $worker`. A restarted worker with the
   same name, or the same worker leasing the job a second time, would pass
   the check with a stale view.
2. **Lease expiry time.** Compare against `lease_expires_at`. Clock skew and
   races between the check and the update make this unreliable.
3. **A random token per lease** (a fencing token). Each lease sets
   `lease_token = gen_random_uuid()`. Complete, fail and heartbeat all say
   `WHERE id = $1 AND lease_token = $2 AND state = 'running'`. Reclaiming a job
   clears the token, and the next lease creates a new one.

## Decision

Option 3. A worker whose lease was reclaimed holds a token that matches
nothing, so `Complete`, `Fail` and `Heartbeat` return `ErrLeaseLost` and change
nothing. The database trigger also refuses to let a running job's token
change (ADR 0001).

## Behaviour worth knowing

- **Late completion is accepted if nobody reclaimed the job.** A lease that
  expired but was never reaped still has its token, and finishing it is fine:
  the work is done and no one else started it
  (`TestLateCompletionWorksIfNobodyReclaimed`).
- **A lost lease cancels the handler.** The worker heartbeats every third of
  the lease. If a heartbeat reports `ErrLeaseLost`, the handler's context is
  cancelled with `context.Cause` set to `ErrLeaseLost`, and its result is
  discarded (`TestLostLeaseCancelsTheHandler`).
- **Fencing protects the queue, not the outside world.** A stalled handler may
  already have sent an email. Only an idempotent handler makes that safe
  (ADR 0004).
- **Heartbeat failures are survivable.** A database blip logs a warning and
  tries again at the next tick. If the lease really expired, the next
  successful heartbeat reports it.

## Tests

`TestStaleWorkerIsFenced` leases a job, lets the lease expire, has a second
worker take it, then checks that the first worker's complete, fail and
heartbeat are refused and that the second worker can still finish. Removing the
token check from `Complete` was tried: three tests failed, including the
model-based one.
