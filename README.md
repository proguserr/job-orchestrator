# Job Orchestrator — Design Document

> A scalable, observable background job platform with retries and a dead-letter queue. This is a **design doc**, not a setup tutorial.

---

## 1) Context & Goals

Backends routinely need to run non-blocking work (emails, reports, video processing, webhooks). We want a **small, reliable control plane** that:
- Accepts jobs via an HTTP API.
- Persists job state in a durable store.
- Uses a broker for backpressure and delivery.
- Executes work via a horizontally scalable worker pool.
- Surfaces clear metrics and health.

**Non‑goals (MVP):** multi-tenant auth, priority queues, cron scheduler, UI. All are listed on the roadmap.

---

## 2) Architecture Overview

```mermaid
graph LR
  P["Producer API"] --> MQ["RabbitMQ"]
  MQ --> W["Worker Pool"]
  P --> DB["PostgreSQL (job store)"]
  W --> DB
  W --> PM["Prometheus /metrics"]
  P --> PM
  PM --> GF["Grafana"]
```

### Why this shape
- **RabbitMQ**: battle-tested broker with native TTL + DLQ (perfect for backoff without a scheduler).
- **PostgreSQL**: authoritative job state; easy idempotency with a unique key.
- **Redis**: cheap worker heartbeats to detect stale nodes.
- **FastAPI (async)**: ergonomic HTTP services with clear observability hooks.

---

## 3) Data Model

- `jobs` — `id UUID`, `job_type TEXT`, `payload JSONB`, `status ENUM(queued|running|completed|failed)`, `attempts INT`, `max_attempts INT`, `idempotency_key TEXT UNIQUE`, timestamps.
- `job_events` — append-only event log per job (`enqueued`, `started`, `retry`, `completed`, `failed`).

**Lifecycle:** `queued → running → completed | failed`. Attempts increment on every failure; terminal failures go to DLQ.

---

## 4) Control Flow

```mermaid
sequenceDiagram
  participant Client
  participant API
  participant MQ as RabbitMQ
  participant W as Worker
  participant DB as Postgres

  Client->>API: POST /jobs
  API->>DB: insert job as queued (+event)
  API->>MQ: publish to jobs.main
  W->>MQ: consume message
  W->>DB: mark running (+event)
  W->>W: execute work (idempotent)
  alt success
    W->>DB: mark completed (+event)
  else failure and attempts < max
    W->>MQ: route to jobs.retry.{n} (TTL backoff)
    W->>DB: attempts++ / status queued (+event retry)
  else attempts exhausted
    W->>MQ: route to jobs.dlq
    W->>DB: mark failed (+event)
  end
```

---

## 5) Retry & DLQ Strategy

Three retry queues (`jobs.retry.1/2/3`) with TTLs **5s / 30s / 2m**. Each TTL expires back to `jobs.main`, implementing exponential backoff with **no scheduler**. The worker increments the `attempt` header and decides the next route; the API initializes `attempt=0`.

**DLQ:** `jobs.dlq` captures poison messages for manual inspection and replay.

---

## 6) API Surface

- `POST /jobs` → enqueue job (accepts `job_type`, `payload`, `idempotency_key`, `max_attempts`). Returns `{ id, status }`.
- `GET /jobs/{id}` → status + timestamps.
- `GET /healthz`, `GET /metrics`.

Idempotent submissions with the same key return the original job id and status.

---

## 7) Operational Model

- **Backpressure**: the broker bounds concurrency. When workers lag, *queue depth grows* rather than the API blocking.
- **Graceful shutdown**: workers finish an in-flight message before ack/nack.
- **Observability**: Prometheus counters for created/completed/failed/retried, histograms for job latency, a gauge for API inflight, and Redis-backed worker heartbeats.

**Dashboards to watch**
- Queue depth vs. worker replicas
- Retries by level (1/2/3) and DLQ rate
- Job processing latency (p50/p95/p99)
- API enqueue latency and error rate
- Worker heartbeats (stale workers alert)

---

## 8) Load Test Snapshot

Bursty producer ramp with a **controlled failure window** at t=6:00 triggers retries and queue growth; with more worker replicas, depth flattens.

![Throughput](jobs_throughput.png)

![Queue Depth](queue_depth.png)

**Observed ranges (single worker):** enqueue **50→500 jobs/s**; depth spikes during bursts; retries rise during the failure window and subside after.

---

## 9) Capacity Notes (rule of thumb)

For a job type with average processing time `T` seconds and `N` workers, steady-state capacity ≈ `N / T` jobs/s.  
Add 20–30% headroom for retries and tail latencies. Burst handling is primarily a function of **broker depth × average job duration**.

---

## 10) Debugging Story — The Retry Loop That Ate a Cluster

Initial tests showed growing queue depth after an error storm. Root cause: the worker re‑published failures back to **jobs.main** when the `attempt` header was missing, skipping backoff. This caused a tight loop.

**Fix**
- Initialize `attempt=0` at publish; the worker increments and routes to `jobs.retry.1/2/3` or `jobs.dlq`.  
- Labeled retry metrics (`retries_total{level}`) surfaced misroutes immediately.  
- Tests cover routing for attempts 1..3 and DLQ.

---

## 11) Risks & Mitigations

- **Poison messages** → cap attempts, DLQ, and add replay tooling.
- **Hot DB partition** → keep job table narrow; index `status`; batch event inserts if needed.
- **Clock skew** → rely on broker TTLs instead of wall-clock timestamps for backoff.
- **Worker leaks** → Redis heartbeats with 15s TTL; alert on staleness.

---

## 12) Roadmap

- Priority queues: `jobs.high|normal|low` with separate consumers.
- Scheduled/delayed jobs: cron service that publishes to `jobs.main`.
- Job chaining: DAG execution with dependency tracking and fan-out.
- Admin UI: DLQ replay, filtering, and per-job event timelines.
