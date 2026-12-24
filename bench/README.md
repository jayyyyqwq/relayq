# Benchmarks

Three things are measured, all against a real Postgres through pgx, not mocks.

- **Enqueue**: adding jobs from 32 goroutines (2 per CPU thread).
- **LeaseAndComplete**: draining a preloaded queue with a fixed number of
  workers. A worker leases a batch, then completes the jobs one by one, which is
  what `Worker` does. Time per op is the cost of one job through the whole cycle.
- **PickupLatency**: time from `Enqueue` returning to the handler starting, for
  an otherwise idle `Worker`. Each iteration takes 12 samples at varying points
  of the poll cycle. If the handler starts before the producer receives its
  reply, pickup after acknowledgement is zero.

## Linux release run

The Go runner used Go 1.27.5 on Linux amd64, two CPUs, and `GOMAXPROCS=2`.
PostgreSQL 16.16 ran in a separate one-CPU Alpine container on the same
AMD Ryzen 7 7730U host. There are eight samples per case. The bounded run
includes pickup at a 10 ms poll interval.

```bash
export RELAYQ_TEST_DATABASE_URL="postgres://relayq:relayq@127.0.0.1:54330/relayq?sslmode=disable"
GOMAXPROCS=2 go test -p 2 -run '^$' -bench '^Benchmark(Enqueue|LeaseAndComplete)$' -benchtime 150ms -count 8 ./bench
GOMAXPROCS=2 go test -p 2 -run '^$' -bench '^BenchmarkPickupLatency$/^poll=10ms$' -benchtime 1x -count 8 ./bench
```

[Linux raw results](results/2026-12-09-linux.txt) · [Linux benchstat](results/2026-12-09-linux-benchstat.txt)

| Representative Linux case | Median |
| --- | ---: |
| Enqueue | 559 µs/job |
| Lease and complete, 1 worker, batch 1 | 2.84 ms/job |
| Lease and complete, 1 worker, batch 10 | 1.53 ms/job |
| Lease and complete, 4 workers, batch 10 | 760 µs/job |
| 10 ms poll interval, pickup median / p95 | 9.41 ms / 14.63 ms |

The pickup figures are benchstat medians of the per-run summaries. The
16-worker cases are noisy under these CPU limits and remain in the raw report
for inspection.

## Command

```bash
export RELAYQ_TEST_DATABASE_URL="postgres://relayq:relayq@localhost:54330/relayq?sslmode=disable"
go test -run '^$' -bench . -benchtime 2s -count 5 ./bench | tee bench/results/<date>-<os>.txt
go run golang.org/x/perf/cmd/benchstat@latest bench/results/<date>-<os>.txt
```

Each benchmark gets a fresh schema.

## Hardware and software of the recorded run

| | |
|---|---|
| CPU | AMD Ryzen 7 7730U, 8 cores / 16 threads |
| RAM | 13.8 GB |
| Disk | Micron MTFDKCD512QFM, NVMe SSD |
| OS | Windows 11 Home |
| Go | 1.27.2 |
| Postgres | 16.13, native Windows build (EnterpriseDB binaries), not in a container |
| Postgres settings | `fsync=on`, `synchronous_commit=on`, `wal_sync_method=open_datasync`, `full_page_writes=on`, `shared_buffers=64MB`, `max_connections=100` |
| Connection | TCP to 127.0.0.1, trust authentication, pool of 40 connections |

Other applications were open on the machine. Docker Desktop was stopped.

## Results

Median of 5 runs, `bench/results/2026-10-29-windows.txt`. "Jobs per second" is
`1 / time per op`.

| Benchmark | Time per op | Jobs per second |
|---|---|---|
| Enqueue | 48 us | about 20,800 |
| 1 worker, lease 1 | 605 us | about 1,650 |
| 1 worker, lease 10 | 328 us | about 3,050 |
| 4 workers, lease 1 | 232 us | about 4,300 |
| 4 workers, lease 10 | 133 us | about 7,510 |
| 16 workers, lease 1 | 149 us | about 6,730 |
| 16 workers, lease 10 | 81 us | about 12,270 |

| Poll interval | Median pickup | 95th percentile |
|---|---|---|
| 10 ms | 6.0 ms | 11.9 ms |
| 100 ms | 69 ms | 105 ms |
| 1 s | 644 ms | 1,084 ms |

Reading them: batching helps because every completion is still a round trip
(leasing 10 at a time roughly doubles single-worker throughput). Adding workers
helps until the single `jobs` table and the commit rate become the limit.
Median latency is a little over half the poll interval and the 95th percentile
close to all of it. The analysis is in
[`docs/adr/0003-polling-with-skip-locked.md`](../docs/adr/0003-polling-with-skip-locked.md).

## Caveats

- benchstat reports "need >= 6 samples" because `-count 5` gives five. Read the
  numbers as a shape, not as exact figures.
- Handlers here do no work. A real handler's time sits on top of these costs.
- One machine, Postgres on the same host. A networked database adds latency to
  every round trip, and the lease-and-complete cycle has several.
- The workers in `LeaseAndComplete` call the queue directly, so they skip the
  `Worker` loop, heartbeats and handler dispatch.
- CI only runs a short smoke pass.
- The 16-worker case shares 16 CPU threads with Postgres and the benchmark
  itself, so it is partly measuring CPU contention on one laptop.
