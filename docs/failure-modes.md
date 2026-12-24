# Failure modes

What goes wrong, what relayq does about it, and which test shows it. "Not
tested" means the behaviour is designed but no automated test covers it.

| What goes wrong | What happens | Evidence |
|---|---|---|
| A worker process is killed mid-job | Its lease expires, the reaper puts the job back, another worker runs it. The job can run twice. | `internal/e2e` `TestKillingWorkersNeverLosesAJob`: 900 jobs, 23 to 26 kills, none lost, about 110 ran more than once |
| A job is committed, then the enqueuing process dies | The job is durable once `Enqueue` returns. | enqueue is a single committed `INSERT` |
| The caller's transaction rolls back after `EnqueueTx` | The job never existed. | `TestEnqueueTxIsAtomicWithTheCallersTransaction` |
| Two workers lease at once | Each job goes to one of them. | `TestNoJobIsLeasedTwice` (1,500 jobs, 16 workers) |
| `SKIP LOCKED` is removed by mistake | The database refuses the second lease (`RQ001`). | tried by hand, see ADR 0001 |
| A stalled worker wakes up after its job was reassigned | Complete, fail and heartbeat are refused with `ErrLeaseLost`. The new owner is undisturbed. | `TestStaleWorkerIsFenced` |
| A lease expires but nobody reclaimed the job yet | The original worker can still complete it. | `TestLateCompletionWorksIfNobodyReclaimed` |
| A handler runs longer than the lease | Heartbeats renew it, even while another worker reaps aggressively. | `TestHeartbeatKeepsALongJobFromBeingStolen` |
| The lease is lost while a handler runs | The handler's context is cancelled with cause `ErrLeaseLost`, and its result is discarded. | `TestLostLeaseCancelsTheHandler` |
| A handler returns an error | The job is retried after a growing, jittered delay, then becomes dead after `max_attempts`. | `TestFailingHandlerRetriesThenJobIsDead`, `TestFailRetriesWithGrowingBackoffThenDies` |
| A handler panics | Recovered and treated as a failure. The worker keeps running. | `TestPanicIsRecoveredAndRetried` |
| A handler reports a permanent error, or no handler exists for the kind | The job goes straight to dead. | `TestPermanentErrorAndUnknownKindGoStraightToDead` |
| An error message contains NUL or invalid UTF-8 | Cleaned before storing, so recording a failure cannot itself fail. | `TestFailSurvivesErrorTextPostgresCannotStore` |
| A payload contains `\u0000` | `ErrInvalid` at enqueue (jsonb cannot store it). | `TestEnqueueRejectsBadInput` |
| The worker is told to stop | Running jobs finish within `ShutdownGrace`. | `TestShutdownLetsRunningJobsFinish` |
| Running jobs outlast the shutdown grace | Their context is cancelled. Cooperative handlers then return, and their outcomes are recorded. | `TestShutdownGraceCancelsAndRecordsStuckJobs` |
| Someone writes an illegal state change by hand | Refused by the database. | `statemachine_test.go`, `TestQueueMatchesAModelUnderRandomOperations` |
| A worker's jobs keep killing it | Each lease uses an attempt, so the job ends up dead with `last_error = 'lease expired'`. | `TestReapKillsJobsThatRanOutOfAttempts` |
| The concurrency limit | Never more than `Concurrency` jobs at once. | `TestConcurrencyLimitIsRespected` |
| The worker cannot connect to PostgreSQL | Leasing fails and is logged. The worker retries its poll and processes queued work after connectivity returns. A running job can lose its lease if another worker reclaims it. | `TestWorkerResumesAfterDatabaseDialFailures` simulates dial failures against a real PostgreSQL fixture. |
| Clocks differ between workers | Not a problem: all deadlines use the database clock. | by construction, not tested |
| The finished-jobs table grows without bound | `relayq purge DURATION` deletes old succeeded (and optionally dead) jobs. | `TestPurgeRemovesOnlyOldFinishedJobs` |
| A backlog of expired leases exceeds one batch | `Reap` handles at most 1,000 per call. Subsequent calls drain the remainder. | `TestReapDrainsAnExpiredBacklogInBatches` |
| An idle fleet | Each worker queries once per poll interval. | measured in ADR 0003 |
