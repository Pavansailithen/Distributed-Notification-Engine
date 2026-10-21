# Distributed Notification Engine

A high-throughput, idempotent notification dispatch system built with Python, FastAPI, Redis, PostgreSQL, and ARQ. Designed around at-least-once delivery guarantees, atomic rate-limiting, and duplicate-send protection under concurrent load.

**Write-up:** [How I removed 8,153 aborted job claims](WRITEUP.md)

---

## Architecture Overview

```mermaid
flowchart TD
    C["HTTP Client"] -->|"POST /v1/notifications"| I["FastAPI Ingestion<br/>combined lock + rate-limit Lua, 1 round-trip"]
    I -->|"rate limit exceeded"| R429["429 Too Many Requests"]
    I -->|"duplicate idempotency_key"| DUP["202 cached / in-flight"]
    I -->|"new job"| Q[("Redis / ARQ queue")]
    I -->|"accepted"| OK["202 Accepted"]

    Q -->|"atomic claim<br/>LUA_BATCH_CLAIM_SCRIPT"| G1

    subgraph W["ARQ Worker(s)"]
        direction TB
        G1["1. State guard<br/>SENDING / SENT"] --> G2["2. Reconcile lock<br/>fencing token, on SENDING collision"]
        G2 --> G3["3. Gateway dispatch<br/>mock gateway"]
    end

    G3 -->|"success"| ACK["Delivery ack, state = SENT"]
    G1 -.->|"claim collision: jittered backoff requeue"| Q
    G1 -->|"attempts exceed CONTENTION_MAX_ATTEMPTS"| DLQ[("PostgreSQL DLQ")]
    DLQ -->|"POST /v1/admin/dlq/replay"| Q
```

### Key Components

- **FastAPI Ingestion (`POST /v1/notifications`)**:
  - Executes a single atomic Lua script (`COMBINED_LOCK_RATE_LIMIT_LUA`) that checks/acquires a per-user idempotency lock and enforces a sliding-window rate limit in 1 round-trip.
  - Dispatches valid jobs to ARQ and returns `202 Accepted`.
  - Never writes terminal state — terminal updates are delegated to workers.
- **Worker Three-State Guard (`SENDING` / `SENT`)**:
  - Idempotency keys are assumed globally unique (UUIDs); worker guards and downstream delivery operate on the global key (`sent:{idempotency_key}`).
  - Guards against duplicate sends under concurrent worker claims.
  - If a collision occurs on a `SENDING` key, worker acquires a fencing-token reconcile lock before querying gateway status, eliminating duplicate-send race conditions.
- **Atomic Job Claiming (`LuaClaimWorker`)**:
  - Replaces ARQ's default claim mechanism (`WATCH`/`EXISTS`/`ZSCORE`/`MULTI-EXEC`, 4 sequential round-trips) with a custom atomic Lua script (`LUA_BATCH_CLAIM_SCRIPT`), completely eliminating cross-worker `WatchError` contention.
- **Contention Handling & Backoff**:
  - Jobs experiencing claim collisions requeue with jittered backoff.
  - Repeated failures exceeding `CONTENTION_MAX_ATTEMPTS` automatically escalate to a PostgreSQL Dead Letter Queue (DLQ).
- **Redis Pipelining**:
  - Worker Redis operations are pipelined into 2 batched round-trips (down from 4 sequential calls) where dependency ordering permits.

---

## Performance

Queue preseeded with 50,000 jobs; throughput measured over a 15 s steady-state window (Windows + Docker Desktop).

| Configuration | Throughput |
|---|---|
| 1 ARQ worker process | ~737 jobs/sec |
| 2 ARQ worker processes | ~916 jobs/sec |
| 4 ARQ worker processes | ~1,058 jobs/sec |

### Key Optimizations:
- **Atomic Lua-based Job Claiming**: Eliminated `WatchError`-driven transaction aborts (from **8,153 down to 0** under 4-way concurrency).
- **Redis Pipelining**: Reduced round-trips per job from 4 to 2 (**+29.5% throughput**, verified via controlled A/B testing on identical harnesses).
- **Multi-process Scaling**: Verified safe scaling across multiple worker processes with **0 WatchErrors**.

> **Note on Environment Bottlenecks**: Throughput ceilings were root-caused via isolated benchmarks to Windows-to-WSL2-to-Docker socket translation overhead under async concurrency — not application logic or Redis capacity. A native `redis-benchmark` cross-check confirmed the Redis server itself sustains ~64,000 ops/sec with sub-millisecond latency. Native Linux deployment is expected to raise throughput ceilings substantially.

---

## Load Test Results (Locust)

Measures HTTP **ingestion** (`POST /v1/notifications`) in requests/sec. This is separate from the worker drain rate (jobs/sec) in the Performance table above.

**Environment:** Windows + Docker Desktop, 4 ARQ workers, 1 uvicorn process, Redis 7, PostgreSQL 16  
**Command:**  
`locust -f benchmarks/locustfile.py --host http://localhost:8000 --headless -u 100 -r 20 -t 60s --html benchmarks/results/locust_4w_report.html --csv benchmarks/results/locust_4w`

| Metric | Result |
|---|---|
| Users / spawn rate / duration | 100 / 20 per sec / 60 s |
| Total requests | 8,151 |
| Ingestion throughput | 136.6 req/s |
| Latency p50 / p95 / p99 | 650 / 2600 / 2800 ms |
| 202 Accepted | 8,149 |
| 429 (expected rate limit) | 0 *(rate limiting not exercised in this run)* |
| Unexpected failures (5xx, timeouts) | 2 (0.02% `ConnectionResetError` under concurrency) |

> **Note on Ingestion Latency:** Observed latency was p50 650 ms, p99 2.8 s under 100 concurrent clients. Likely contributors (not isolated): `uvicorn --reload` file-watcher overhead and a single event loop on Windows/Docker Desktop competing with 4 active worker processes.

> **Note on Rate Limiting (0 × 429):** In this run, 0 × 429s occurred because the collision tasks in `locustfile.py` generated varied user IDs (`collision-user-{uuid4()}`), keeping each user below the 5 req/60s rate limit. (By system design, duplicate hits on the same user and key also return early without consuming rate-limit tokens via `COMBINED_LOCK_RATE_LIMIT_LUA`).
> 
> *Key Scoping:* Idempotency keys are assumed globally unique (UUIDs). While HTTP ingestion namespaces the initial lock per user (`idempotency:{user_id}:{idempotency_key}`), the worker state guard (`sent:{idempotency_key}`) and mock gateway deduplication operate globally. Varied user IDs therefore bypassed the per-user ingestion lock and exercised the worker state guard (SENT short-circuit); the reconcile-lock path was hit once.

**Correctness after the run** (from `GET /v1/admin/metrics` and Redis):

| Metric | Value |
|---|---|
| `dlq_depth` | 0 |
| `ingestion_lock_contention` | 0 |
| `contention_requeue_exhaustion` | 0 |
| `WatchErrors` | 0 (counted via the `metrics:watch_errors` Redis counter across 4 concurrent ARQ workers) |

**Duplicate-send check (single-worker run):** 3 unique collision keys, ~650 requests each (1,949 total) → 3 delivered once, 0 duplicates (in-memory gateway map, valid within one process). Not re-verified in the 4-worker run.

### Ingestion Comparison: 1 ARQ Worker vs. 4 ARQ Workers

HTTP ingestion rate is likely API-bound (`uvicorn` event loop and Redis round-trip latency), not worker-bound. Adding worker processes scales background queue-draining capacity rather than HTTP ingestion throughput (on a single development machine, additional worker processes also compete for CPU cycles and Docker socket bandwidth):

| Metric | 1 ARQ Worker | 4 ARQ Workers |
|---|---|---|
| Ingestion Throughput | 186.6 req/s | 136.6 req/s |
| Total Requests (60 s) | 10,922 | 8,151 |
| Latency p50 / p95 / p99 | 470 / 750 / 2500 ms | 650 / 2600 / 2800 ms |
| Failures | 0 | 2 (0.02% socket reset) |
| WatchErrors (Claim Contention) | N/A (single worker) | **0** (counted via `metrics:watch_errors`) |

Full reports: [`benchmarks/results/locust_4w_report.html`](benchmarks/results/locust_4w_report.html) (4 workers) | [`benchmarks/results/locust_report.html`](benchmarks/results/locust_report.html) (1 worker)

---

## Tech Stack

- **Application & Ingestion**: Python 3.11+, FastAPI, Uvicorn
- **Asynchronous Task Queue**: ARQ, Redis 7 (with custom Lua scripts)
- **Database & Persistence**: PostgreSQL 16, asyncpg, SQLAlchemy 2.0
- **Validation & Serialization**: Pydantic
- **Testing & Benchmarks**: pytest, pytest-asyncio, Locust, httpx

---

## Getting Started

### Prerequisites

- Python 3.11+
- Docker & Docker Compose

### 1. Setup Environment

```bash
# Clone the repository
git clone https://github.com/Lithinpavansai/Distributed-Notification-Engine.git
cd Distributed-Notification-Engine

# Create and activate virtual environment
python -m venv .venv
source .venv/bin/activate       # On Windows: .venv\Scripts\Activate.ps1

# Install dependencies
pip install -r requirements.txt

# Configure environment variables
cp .env.example .env            # On Windows: copy .env.example .env
```

### 2. Start Infrastructure & Migrations

```bash
# Launch PostgreSQL 16 & Redis 7 in background
docker compose up -d

# Apply database migrations for DLQ tables
python -m app.migrate
```

### 3. Start Services

- **FastAPI API Server**:
  ```bash
  uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
  ```
  Interactive Swagger documentation is available at `http://localhost:8000/docs`.

- **ARQ Worker** (in a separate terminal):
  ```bash
  python -m app.worker
  ```

---

## API Endpoints

### 1. Ingestion & Health

- **`GET /health`**
  - Simple health check endpoint.
  - Returns `{"status": "ok"}`.

- **`POST /v1/notifications`**
  - Ingestion endpoint with atomic sliding-window rate limiting & idempotency protection.
  - **Headers**:
    - `X-User-Id`: User identifier (e.g. `test_user_id`).
  - **Request Body**:
    ```json
    {
      "idempotency_key": "unique-request-uuid-12345",
      "title": "Welcome",
      "message": "Welcome to our platform!"
    }
    ```
  - **Responses**:
    - `202 Accepted`: Job successfully accepted or existing job currently processing.
    - `429 Too Many Requests`: Sliding-window rate limit exceeded.

### 2. Admin & Operational Endpoints

All admin endpoints require the header `X-User-Id: admin_user_id`.

- **`GET /v1/admin/metrics`**
  - Returns real-time metrics including ingestion contention, reconciliation hits, fencing failures, and DLQ depth.
  - **Sample Response**:
    ```json
    {
      "ingestion_lock_contention": 0,
      "reconciliation_hits": 12,
      "reconciliation_lock_contention": 1,
      "fencing_token_release_failures": 0,
      "contention_requeue_exhaustion": 0,
      "dlq_depth": 0
    }
    ```

- **`GET /v1/admin/dlq?limit=50&offset=0`**
  - List dead-letter queue records and their failure stack traces.

- **`POST /v1/admin/dlq/replay`**
  - Re-enqueue a failed job from the DLQ back into the ARQ pipeline for processing.
  - **Request Body**:
    ```json
    {
      "dlq_job_id": "f81d4fae-7dec-11d0-a765-00a0c91e6bf6"
    }
    ```

---

## Running Tests & Benchmarks

### Unit & Integration Tests

```bash
pytest
```

### Load Testing (Locust HTTP Ingestion)

```bash
locust -f benchmarks/locustfile.py --host http://localhost:8000 --headless -u 100 -r 20 -t 60s --html benchmarks/results/locust_report.html --csv benchmarks/results/locust
```

### Verification & Scaling Benchmarks (Worker Drain Throughput)

Commands to reproduce the worker throughput figures (~737 to ~1,058 jobs/sec):

```bash
# 1. Preseed queue with 50,000 jobs
python benchmarks/preseed_50k.py

# 2. Benchmark unpipelined baseline (50,000 jobs, 15s)
python benchmarks/test_unpipelined_50k_15s.py

# 3. Benchmark optimized pipelined worker (50,000 jobs, 15s)
python benchmarks/run_final_50k_15s_verification.py

# 4. Run multi-process worker scaling benchmark (1, 2, and 4 workers)
python benchmarks/test_multi_process_scaling.py
```

---

## Known Limitations

- **Mock Notification Gateway**: External notification dispatch is handled by an in-memory mock gateway (`MockGatewayAdapter`) for testing and local benchmarking rather than live third-party provider integrations (e.g., Twilio, SendGrid, FCM).
- **Adaptive Reconcile-Lock TTL**: The dynamic TTL formula based on rolling p99 queue depth and processing latency is implemented, but real-time queue-depth sampling is currently stubbed and falls back to a bootstrap default.
- **Admin Authentication**: Uses a stub header check (`X-User-Id` mapped to an in-memory role table) for demonstration purposes. A production deployment should implement JWT/OAuth2 authentication.
- **Virtualization Socket Overhead**: Reported throughput figures reflect a Windows + Docker Desktop (WSL2) development machine with virtualization socket translation overhead under async concurrency. Native Linux deployment is expected to achieve higher throughput ceilings.
