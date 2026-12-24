# Changelog

## Unreleased

- Cover recovery after worker database disconnection and reclaiming more than one batch of expired jobs.
- Reject lease durations shorter than PostgreSQL's interval precision.
- Refresh the Linux image and update the indirect `golang.org/x/text` dependency to v0.41.0.

## 0.1.0

- Durable job queue on Postgres: enqueue (also inside the caller's transaction),
  lease with `FOR UPDATE SKIP LOCKED`, heartbeats, retries with backoff, dead jobs.
- Lease tokens fence off workers whose lease was reclaimed.
- Job state machine enforced by the database.
- Worker with concurrency limit, panic recovery, graceful shutdown.
- `relayq` CLI: migrate, enqueue, work, stats, retry, purge.
