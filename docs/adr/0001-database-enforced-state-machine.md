# 0001: The database enforces the job state machine

Status: accepted

## Context

A queue is a state machine: queued, running, succeeded, dead. The Go code
moves jobs between states. Most of the damage a queue can do comes from an
illegal move: a job leased twice, a finished job revived, a lease handed to a
second worker, an attempt counter that skips.

## Options

1. **Enforce in Go only.** Every transition goes through one function.
2. **Enforce in Go and in Postgres.** Go stays the normal path. A trigger and
   `CHECK` constraints refuse anything illegal, whoever sends it.

## Decision

Option 2: Go is the normal path, and the database refuses everything else.
The same approach is used in the sibling project `tallyd`, a ledger.

| Rule | Mechanism |
|---|---|
| State is one of four values | `CHECK` |
| A job holds a lease exactly while running; a lease is token, expiry and owner together | two `CHECK` constraints |
| Finished exactly when succeeded or dead | `CHECK` |
| `0 <= attempt <= max_attempts` | `CHECK` |
| Only the legal transitions happen (see below) | `BEFORE UPDATE` trigger, SQLSTATE `RQ001` |
| A lease adds exactly one attempt; nothing else touches the counter | same trigger |
| A running lease can be extended but never handed to someone else | same trigger |
| A succeeded job never changes | same trigger |
| Only finished jobs can be deleted | `BEFORE DELETE` trigger, SQLSTATE `RQ002` |

Legal transitions: queued to running (a lease), running to running (a
heartbeat), running to queued (retry), running to succeeded or dead, dead to
queued (manual retry, attempts reset).

## What it caught

To check that the tests are sensitive, `FOR UPDATE SKIP LOCKED` was removed from
`Lease` by hand. Workers then raced for the same rows. The Go code no longer
prevented a double lease, but the database still did: every second lease on an
already-running job failed with `attempts changed outside a lease`, and
`TestNoJobIsLeasedTwice` reported it. The trigger is a second line of defence
that held when the first was gone.

## Consequences

- A bug in a worker, or an operator's hand-written `UPDATE`, cannot move a job
  into an illegal state.
- The trigger costs a little on every update. The benchmarks include it.
- Superusers can disable triggers. Nothing here defends against that.
- Every legal and illegal transition has a test that writes SQL directly
  (`statemachine_test.go`), and a model-based test compares the database with
  an in-memory model after every random operation (`model_test.go`).
