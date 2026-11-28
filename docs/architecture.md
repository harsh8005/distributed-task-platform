# Distributed Task Platform Architecture

## 1. Overview

The **Distributed Task Platform** is an asynchronous, multi-process backend system for creating, scheduling, prioritizing, and executing background jobs with strong delivery guarantees and observability.

Core architectural goals:

- **Decoupled request path**: FastAPI handles authentication and job ingestion in milliseconds while background workers execute payloads asynchronously.
- **Dual-write safety**: Jobs and outbox events are persisted in a single ACID database transaction using the **Transactional Outbox** pattern.
- **At-least-once delivery with idempotent execution**: RabbitMQ handles priority dispatch (`x-max-priority: 10`), while workers guard against duplicate execution and record per-attempt audit history.
- **Multi-tenant fairness & self-healing**: Per-tenant concurrency caps prevent noisy neighbors from starving other tenants, and the scheduler reclaims orphaned jobs abandoned by crashed workers.

---

## 2. High-Level Flow

```text
Client
  -> FastAPI API (JWT Auth + Idempotency Key check)
      -> DB Transaction: Insert Job + OutboxEvent
          -> Outbox Relay (FOR UPDATE SKIP LOCKED on PostgreSQL)
              -> RabbitMQ Priority Queue (or DB polling fallback)
                  -> Worker (Tenant Fair Limiter + Idempotency Guard)
                      -> Job marked completed / retrying / dead_letter
                          -> JobAttempt history + Prometheus /metrics + OTel traces
```

For delayed and retryable jobs:

```text
Client creates scheduled job (future run_at) or job enters retrying
  -> Scheduler polls due jobs (run_at <= now)
      -> Moves job to queued + writes OutboxEvent
          -> Outbox Relay dispatches to RabbitMQ (or Worker polls DB)
```

---

## 3. Core Components

### API Layer (`app/main.py`, `app/routers/`)
- **Auth (`app/routers/auth.py`)**: Registration, login, refresh token rotation (`POST /auth/refresh`), and profile lookup (`GET /auth/me`) using bcrypt (`passlib`) and HS256 JWTs (`PyJWT`).
- **Jobs (`app/routers/jobs.py`)**: Job creation (`POST /jobs`), owner-scoped listing/inspection (`GET /jobs`, `GET /jobs/{job_id}`), attempt auditing (`GET /jobs/{job_id}/attempts`), manual replay (`POST /jobs/{job_id}/retry`), and cached dashboard statistics (`GET /jobs/dashboard/stats`).
- **Health & Metrics (`app/routers/health.py`, `app/observability.py`)**: Liveness (`GET /health`), dependency readiness (`GET /ready`), and Prometheus metrics (`GET /metrics`).

### Service & Outbox Layer (`app/services.py`, `app/outbox.py`)
- Enforces user ownership filtering across all job and attempt queries.
- Implements [`create_job`](../app/services.py) and [`retry_job`](../app/services.py) with atomic `OutboxEvent` creation.
- Implements [`claim_next_job`](../app/services.py) with PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED` (and atomic conditional `UPDATE` fallback for SQLite), ordering by `priority DESC, created_at ASC` while skipping tenants at `MAX_CONCURRENT_JOBS_PER_TENANT`.
- Implements [`relay_outbox_events`](../app/outbox.py) to publish pending events with retry tracking and W3C trace context propagation.

### Persistence & Migrations (`app/models.py`, `app/database.py`, `alembic/`)
- **Entities**: `User`, `Job`, `JobAttempt`, `OutboxEvent`.
- **Constraints & Indexes**: Unique `(owner_id, idempotency_key)` constraint on `jobs`, indexed `status`, `run_at`, `priority`, and `owner_id`.
- **Migrations**: Managed via Alembic (`0001_initial` through `0003_add_outbox_and_priorities`), supporting PostgreSQL in Docker/production and SQLite for local development.

### Worker (`worker.py`)
- Consumes from RabbitMQ with bounded-backoff reconnection or falls back to database polling when `ENABLE_RABBITMQ=false`.
- Guards against duplicate redeliveries by skipping jobs already marked `completed`.
- Supports extensible payload actions:
  - `webhook`: Outbound HTTP delivery (`httpx`) with automatic retry/DLQ on non-2xx responses.
  - `report`: Tabular aggregation with optional `group_by` and `sum_field` totals.
  - `batch_transform`: Ordered ETL normalization (`strip`, `lower`, `upper`, `deduplicate`, `sort`).
  - Built-in test/utility actions: `sum`, `uppercase`, `sleep`, `fail`, `echo`.
- Records execution duration (`dtp_job_processing_seconds`) and per-attempt outcomes in `job_attempts`.

### Scheduler (`scheduler.py`)
- Periodically promotes due `scheduled` and `retrying` jobs into `queued` with atomic `OutboxEvent` records.
- Sweeps pending outbox events to recover from transient broker outages.
- Executes `recover_orphaned_jobs()` to transition jobs stuck in `running` past the timeout into `retrying` or `dead_letter`.

### Broker, Cache & Autoscaler (`app/broker.py`, `app/cache.py`, `autoscaler.py`)
- **RabbitMQ (`app/broker.py`)**: Durable priority queues (`x-max-priority: 10`), persistent delivery mode, and automatic connection reset on publish/consume errors.
- **Redis (`app/cache.py`)**: Short-TTL caching for `/jobs/dashboard/stats` with graceful fallback to PostgreSQL if Redis is unavailable.
- **Autoscaler (`autoscaler.py`)**: Computes desired worker pool size from pending queue backlog (`queued` + `retrying`) and exports `dtp_autoscaler_desired_workers` to Prometheus for external orchestrators (e.g., Kubernetes HPA or Compose scaling).

---

## 4. Job Lifecycle State Machine

Valid statuses:
- `queued` — ready for immediate worker pickup
- `scheduled` — waiting for future `run_at` timestamp
- `running` — claimed by a worker with an active `execution_token`
- `retrying` — failed attempt with remaining `max_attempts`, scheduled after `RETRY_DELAY_SECONDS`
- `completed` — finished successfully with persisted `result_json`
- `dead_letter` — exhausted `max_attempts`; eligible for manual replay via `POST /jobs/{job_id}/retry`

---

## 5. Observability & Testing

- **Prometheus (`/metrics`)**: Exposes `dtp_jobs_created_total`, `dtp_jobs_completed_total`, `dtp_jobs_failed_total`, `dtp_jobs_retried_total`, `dtp_worker_active`, `dtp_queue_length`, `dtp_job_processing_seconds`, `dtp_outbox_events_relayed_total`, `dtp_outbox_events_failed_total`, and `dtp_autoscaler_desired_workers`.
- **OpenTelemetry (`app/tracing.py`)**: Instruments FastAPI and propagates W3C `traceparent` headers through outbox payloads and RabbitMQ message headers to Jaeger (`ENABLE_OTEL=true`).
- **Verification**: Covered by unit/integration tests (`tests/test_job_platform.py`), chaos failure-injection tests (`tests/test_chaos_failure_injection.py`), smoke tests (`tests/test_smoke.py`), and Locust load tests (`load_tests/locustfile.py`).
