# go-lease-dispatcher

A zero-dependency Go 1.22+ idempotent task queue and lease dispatcher engineered for **split-brain safety**, **bounded backpressure**, and **automatic zombie-lease recovery**.

Built to demonstrate core distributed task scheduling primitives—idempotency deduplication, monotonic fencing tokens, lease renewal, dead-letter transitions, and clean `Store` persistence boundaries—without third-party framework bloat.

## Why Fencing Tokens?

In distributed task systems, a worker can suffer a long GC pause or network partition after acquiring a lease. Once the lease TTL expires, the dispatcher reclaims the task and assigns it to a healthy worker. If the original zombie worker later wakes up and attempts to commit (`Ack`) or extend (`Renew`) the task, **monotonic fencing tokens** guarantee the stale mutation is rejected with `409 Conflict` (`ErrStaleFencingToken`).

```mermaid
sequenceDiagram
    participant Producer
    participant Dispatcher
    participant WorkerA as Worker A (Paused)
    participant WorkerB as Worker B (Healthy)

    Producer->>Dispatcher: POST /v1/tasks (Idempotency-Key: job-42)
    Dispatcher-->>Producer: 201 Created (tsk_00000001)
    WorkerA->>Dispatcher: POST /v1/leases/acquire
    Dispatcher-->>WorkerA: Lease (fencing_token=1, ttl=10s)
    Note over WorkerA: GC pause / network partition (>10s)
    Note over Dispatcher: Reaper reclaims expired lease -> requeued
    WorkerB->>Dispatcher: POST /v1/leases/acquire
    Dispatcher-->>WorkerB: Lease (fencing_token=2, attempt=2)
    WorkerA->>Dispatcher: POST /v1/tasks/tsk_00000001/ack (token=1)
    Dispatcher-->>WorkerA: 409 Conflict (stale fencing token)
    WorkerB->>Dispatcher: POST /v1/tasks/tsk_00000001/ack (token=2)
    Dispatcher-->>WorkerB: 200 OK (status=succeeded)
```

## Key Capabilities

- **Zero External Dependencies:** Pure Go 1.22 standard library (`net/http` method+path routing, `log/slog`, `sync/atomic`).
- **Atomic Idempotency Keys:** Concurrent duplicate submissions carrying the same `Idempotency-Key` header or JSON field resolve to a single task (`201 Created` on first write, `200 OK` on deduplicated hits).
- **Monotonic Fencing Tokens:** Every lease acquisition increments an atomic fencing sequence; `Renew`, `Ack`, and `Nack` validate both `worker_id`, `fencing_token`, and lease expiration.
- **Background Zombie-Lease Reaper:** Periodically sweeps expired leases back to `pending` until `max_attempts` is exhausted, then transitions to terminal `dead` (DLQ).
- **Bounded Queue Backpressure:** Rejects excess load fast with `429 Too Many Requests` (`ErrQueueFull`) rather than exhausting memory.
- **Swappable Storage Boundary:** Core state mutations live behind `dispatcher.Store`, allowing drop-in backends for `etcd` leases, PostgreSQL (`SELECT ... FOR UPDATE SKIP LOCKED`), or Redis Lua scripts.
- **Deterministic Testing:** Injectable `Clock` eliminates flaky `time.Sleep` assertions; verified under `go test -race -count=3 ./...`.

## HTTP API

| Method & Path | Description | Key Status Codes |
|---|---|---|
| `POST /v1/tasks` | Enqueue task (supports `Idempotency-Key` header) | `201`, `200` (dedup), `429` (full) |
| `GET /v1/tasks/{id}` | Inspect task state, attempts, fencing token, result | `200`, `404` |
| `POST /v1/leases/acquire` | Claim next pending task with a TTL lease | `200`, `204` (idle) |
| `POST /v1/tasks/{id}/renew` | Extend active lease using current fencing token | `200`, `409` (stale/expired) |
| `POST /v1/tasks/{id}/ack` | Commit task result | `200`, `409` (stale/expired) |
| `POST /v1/tasks/{id}/nack` | Report retryable or terminal failure | `200`, `409` (stale/expired) |
| `GET /v1/metrics` | Lock-free atomic counters + queue/lease depths | `200` |
| `GET /healthz` | Liveness probe | `200` |

## Quickstart

```bash
# Run vet, race detector tests, and benchmarks
make vet
make race
make bench

# Start the HTTP server on :8080
make run
```

Example end-to-end flow:

```bash
# 1. Enqueue an idempotent task
curl -s -X POST http://localhost:8080/v1/tasks \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: invoice-2026-001' \
  -d '{"type":"billing.charge","payload":{"order_id":"ord_991"},"max_attempts":3}'

# 2. Acquire a 15s lease
curl -s -X POST http://localhost:8080/v1/leases/acquire \
  -H 'Content-Type: application/json' \
  -d '{"worker_id":"worker-1","lease_ttl_ms":15000}'

# 3. Acknowledge with the returned task_id and fencing_token
curl -s -X POST http://localhost:8080/v1/tasks/tsk_00000001/ack \
  -H 'Content-Type: application/json' \
  -d '{"worker_id":"worker-1","fencing_token":1,"result":{"charged":true}}'

# 4. Inspect real-time counters
curl -s http://localhost:8080/v1/metrics
```

## Benchmarks

Measured on Apple M1 (`darwin/arm64`, Go 1.22+):

```text
BenchmarkSubmitAndAcquire-8             1480528    739.8 ns/op    387 B/op    9 allocs/op
BenchmarkConcurrentIdempotentSubmit-8   7281540    164.4 ns/op      8 B/op    1 allocs/op
```

## Design Trade-offs

- **In-memory default vs. distributed consensus:** `MemoryStore` uses a coarse `sync.RWMutex` + atomic counters to guarantee strict serializability for lease state transitions and make local benchmarks/tests deterministic. For multi-node high availability, implement the `dispatcher.Store` interface over PostgreSQL (`SKIP LOCKED` + `UPDATE ... WHERE fencing_token = $1`) or `etcd` transactions (`Cmp(ModRevision)`).
- **Idempotency key retention:** In production deployments with millions of daily tasks, idempotency keys should be stored with a bounded TTL (e.g., 24h in Redis or a partitioned SQL table) to cap memory growth.

## License

MIT
