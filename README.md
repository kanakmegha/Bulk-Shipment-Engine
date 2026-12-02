# Bulk Shipment Enrichment Engine

Containerized full-stack application for ingesting bulk shipment CSVs, deduplicating tracking numbers, enriching shipments via the Parcelo API (batch lookup, paginated tracking history, and billable address validation) with durable PostgreSQL state, and serving live progress and enriched CSV exports.

> **Development Freeze Notice (2026-12-02):** Feature development and performance optimization are frozen at this checkpoint. See [`RESULTS.md`](./RESULTS.md#development-freeze-checkpoint--performance-baseline-2026-12-02) for the authoritative performance baseline, benchmark history, and roadmap.

---

## Key Features

- **Streaming CSV Ingestion (`POST /jobs`):** Handles UTF-8 BOM, CRLF/LF, quoted fields, tracking-number normalization (`^PX[0-9]{10}$`), duplicate row preservation without duplicate upstream API calls, and bounded-memory streaming.
- **Durable PostgreSQL Task Queue (`0001`–`0006` migrations):** 11 PostgreSQL tables with `synchronous_commit=on`, atomic `FOR UPDATE SKIP LOCKED` fair-share claiming, lease tokens, heartbeats, expired-lease reclamation, and terminal failure propagation.
- **Parcelo API Integration & Rate Limiting:**
  - Shared `LocalParceloRateLimiter` enforcing `core: 50 req/s (burst 100)`, `validate: 1.8 req/s (burst 1)`, and `global concurrency: 16`, with durable `429`/`403` lockout synchronization to PostgreSQL.
  - Strict billable-API safety: `/v1/addresses:validate` is deduplicated by normalized address fingerprint, skipped for `delivered` shipments, and never automatically retried on ambiguous client-side timeouts (`ambiguous_billable_outcome:timeout`).
- **Decoupled HTTP & Bounded Persistence Pipeline (Experimental):**
  - Dedicated batch dispatcher (`claim_tasks_batch` with `ROW_NUMBER()` water-filling fair-share) feeding `dispatch_queue(maxsize=20)`.
  - `12` async HTTP workers releasing global concurrency slots immediately after HTTP completion.
  - Bounded `persist_queue(maxsize=32)` drained by configurable persistence workers (`PERSIST_WORKER_CONCURRENCY`, default `4`), enforcing strict per-shipment sequential pagination (page `N+1` is dispatched only after page `N` commits durably).
- **Live Progress & CSV Export:** Real-time `JobRow` progress aggregation (`GET /jobs/{id}/progress`), paginated row inspection (`GET /jobs/{id}/rows`), streaming enriched CSV export (`GET /jobs/{id}/results`), and React dashboard (`http://localhost:5173`).

---

## Technology Stack

- **Backend:** Python 3.12, FastAPI, Uvicorn, SQLAlchemy 2.0, Psycopg 3, Alembic, Pydantic Settings, HTTPX
- **Frontend:** React 18, TypeScript, Vite
- **Database:** PostgreSQL 16 (`postgres:16-alpine`, `synchronous_commit=on`)
- **Vendor Mock:** `parcelo-mock:1.0` (`serve --seed 42 --brownout`)
- **Orchestration:** Docker & Docker Compose v2

---

## Prerequisites & Setup

- Docker Desktop / Docker Engine with Docker Compose v2

```bash
# Optional: copy environment template
cp .env.example .env

# Build and start all 4 services (postgres, parcelo, backend, frontend)
docker compose up --build -d

# Apply Alembic migrations (if starting from a fresh database)
docker compose exec -T backend alembic upgrade head

# Verify all services are healthy
docker compose ps
```

### Key Environment Variables (`docker-compose.yml` / `backend/app/core/config.py`)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgresql+psycopg://enrichment:enrichment@postgres:5432/enrichment_db` | PostgreSQL connection string |
| `PARCELO_BASE_URL` | `http://parcelo:4000` | Parcelo mock API base URL |
| `PARCELO_API_KEY` | `parcelo-dev-key` | API key header (`X-Api-Key`) |
| `RATE_LIMIT_MODE` | `local` | In-process `LocalParceloRateLimiter` with durable 429/403 sync |
| `WORKER_CONCURRENCY` | `12` | Async HTTP worker coroutines |
| `PERSIST_WORKER_CONCURRENCY` | `4` | Bounded DB persistence worker coroutines (experimental) |
| `WORKER_LEASE_SECONDS` | `60.0` | Durable task lease duration |
| `WORKER_MAX_ATTEMPTS` | `5` | Maximum retry attempts before terminal failure |

---

## Service URLs & API Overview

| Service / Endpoint | URL | Description |
| :--- | :--- | :--- |
| Frontend Dashboard | `http://localhost:5173` | Upload CSVs, monitor live job progress, download results |
| Backend API Docs | `http://localhost:8080/docs` | OpenAPI / Swagger UI |
| Health Checks | `GET /health`, `/health/db`, `/health/parcelo` | Liveness, PostgreSQL readiness, Parcelo reachability |
| Create Job (CSV Upload) | `POST /jobs` | Multipart `file` upload; returns `201` with `id` |
| List / Get Job | `GET /jobs`, `GET /jobs/{job_id}` | Job metadata and live row counters |
| Live Job Progress | `GET /jobs/{job_id}/progress` | Authoritative `JobRow` counts + per-stage task counts |
| Paginated Rows | `GET /jobs/{job_id}/rows` | Filterable by `parse_status` and `processing_status` |
| Export Results CSV | `GET /jobs/{job_id}/results` | Streaming enriched CSV in original `row_index` order |
| Cancel Job | `POST /jobs/{job_id}/cancel` | Cooperatively cancels pending/running work |

### Quick CLI Example

```bash
# Upload a CSV file
curl -s -X POST -F "file=@sample.csv" http://localhost:8080/jobs

# Poll live progress (replace <JOB_ID>)
curl -s http://localhost:8080/jobs/<JOB_ID>/progress

# Download enriched CSV results
curl -s http://localhost:8080/jobs/<JOB_ID>/results -o results.csv
```

---

## Running Tests

```bash
# Run focused regression suites inside the backend container
docker compose exec -T backend pytest \
  tests/test_job_progress_api.py \
  tests/test_job_finalization.py \
  tests/test_batch_lookup.py \
  tests/test_stage10a_batch_dispatcher.py \
  tests/test_stage10b_pipeline.py -q
```

---

## Performance & Assignment Compliance Summary

- **Frozen Performance Reference (Bulk Canonical Shipment Upsert Baseline, `stage1_bench_500.csv`, 3 clean runs):**
  - **500 rows:** `128.74s`, `114.45s`, `121.50s` → **`121.56s` mean / `121.50s` median** (`246.8 rows/min`, all `490 ok / 4 not_found / 6 failed`, `0` aggregate mismatches).
  - **1,000 rows (`bench_1000.csv`):** **`234.82s`** (**`255.0 rows/min`**, `0` aggregate mismatches).
- **Assignment Performance Target (`10,000` shipments in `10` minutes = `1,000 rows/min`):**
  - **Not yet demonstrated.** Measured throughput is `~255 rows/min` (~25% of target). No verified 10,000-row run under 10 minutes exists yet. See [`RESULTS.md`](./RESULTS.md) and [`PERFORMANCE_AUDIT.md`](./PERFORMANCE_AUDIT.md) for the complete analysis.
- **Known Limitations:**
  - The batch task dispatcher and separate HTTP/persistence pipeline are retained in the codebase as **experimental** pending clean multi-run validation across `PERSIST_WORKER_CONCURRENCY=4, 6, 8` and `1,000`-row scaling.
  - Docker Desktop host I/O variance can cause sporadic latency spikes and lease-expiry pressure.

---

## Documentation Map

- [`RESULTS.md`](./RESULTS.md) — Authoritative development freeze checkpoint, benchmark history, and roadmap
- [`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md) — System architecture, pipeline stages, database schema, and transaction boundaries
- [`DECISIONS.md`](./DECISIONS.md) — Architectural decision records (ADRs)
- [`PERFORMANCE_AUDIT.md`](./PERFORMANCE_AUDIT.md) — Historical 10,000-row theoretical feasibility audit
- [`PERFORMANCE_OPTIMIZATION_PLAN.md`](./PERFORMANCE_OPTIMIZATION_PLAN.md) — Optimization plan and implementation status
