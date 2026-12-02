# System Architecture

This document describes the currently implemented components, database schema, constraints, indexes, Docker Compose services, API routes, and migration structure.

---

## 1. Docker Compose Services & Communication

```mermaid
flowchart LR
    Browser["Browser (localhost:5173)"] --> Frontend["frontend\nReact + TypeScript + Vite\n:5173"]
    Browser -->|"GET /health, /health/db, /health/parcelo"| Backend["backend\nFastAPI + SQLAlchemy 2\n:8080"]
    Backend -->|"TCP :5432\n(host: postgres)"| Postgres[("postgres\nPostgreSQL 16\nVolume: postgres_data")]
    Backend -->|"GET /health\n(host: parcelo:4000)"| Parcelo["parcelo\nparcelo-mock:1.0\n:4000"]
```

| Service | Image / Build | Port | Responsibility |
| --- | --- | --- | --- |
| `postgres` | `postgres:16-alpine` | `5432` (internal) | Persistent PostgreSQL database backed by named volume `postgres_data` with `pg_isready` health check |
| `parcelo` | `./parcelo-mock` (`parcelo-mock:1.0`) | `4000:4000` | Unchanged company-provided mock API running `serve --seed 42 --brownout` with built-in `/health` check |
| `backend` | `./backend` (`python:3.12-slim`) | `8080:8080` | FastAPI application waiting on `postgres` and `parcelo` health checks; exposes health endpoints and houses models, migrations, and CSV parser |
| `frontend` | `./frontend` (`node:22-alpine`) | `5173:5173` | Minimal React + TypeScript + Vite status page querying backend health endpoints |

---

## 2. Backend Application Components

- **`backend/app/main.py`**: Creates the FastAPI app, configures CORS from `CORS_ORIGINS`, and mounts `app/api/health.py`.
- **`backend/app/api/health.py`**:
  - `GET /health`: Returns `{"status": "ok"}`.
  - `GET /health/db`: Executes `SELECT 1` via SQLAlchemy session; returns `200` when reachable or `503 {"detail": "Database unavailable"}` without exposing credentials.
  - `GET /health/parcelo`: Calls `GET http://parcelo:4000/health` via `app/services/parcelo_client.py`; never calls `/__stats` or `/__reset`.
- **`backend/app/core/config.py`**: Loads `DATABASE_URL`, `PARCELO_BASE_URL`, `PARCELO_API_KEY`, `PARCELO_TIMEOUT_SECONDS`, `CORS_ORIGINS`, `LOG_LEVEL`, and `ENVIRONMENT` via `pydantic-settings`.
- **`backend/app/database/`**: SQLAlchemy 2 engine (`pool_pre_ping=True`), `SessionLocal`, `get_db`, `check_db_connection`, and `Base`.
- **`backend/app/services/csv_parser.py`**: Pure standard-library streaming CSV parser (`iter_parsed_csv_rows`, `parse_csv`, `normalize_tracking_number`, `is_valid_tracking_number`) independent of database and HTTP layers.
- **`backend/app/models/`**: SQLAlchemy 2 ORM models split across `job.py`, `enrichment.py`, `queue.py`, and `operations.py`, exported via `__init__.py`.

---

## 3. Database Entity Relationship Diagram

```mermaid
erDiagram
    jobs ||--o{ job_rows : "id -> job_id (CASCADE)"
    jobs ||--o{ job_shipments : "id -> job_id (CASCADE)"
    jobs ||--o{ address_validations : "id -> job_id (CASCADE)"
    jobs ||--o{ processing_tasks : "id -> job_id (CASCADE)"
    jobs ||--o{ processing_task_items : "id -> job_id (CASCADE)"

    job_shipments ||--o{ job_rows : "(job_id, id) -> (job_id, job_shipment_id)"
    job_shipments ||--o{ processing_tasks : "(job_id, id) -> (job_id, job_shipment_id)"
    job_shipments ||--o{ processing_task_items : "(job_id, id) -> (job_id, job_shipment_id)"

    shipments ||--o{ job_shipments : "id -> shipment_id (SET NULL)"
    shipments ||--o{ shipment_events : "id -> shipment_id (CASCADE)"

    address_validations ||--o{ job_shipments : "(job_id, id) -> (job_id, address_validation_id)"
    address_validations ||--o{ processing_task_items : "(job_id, address_fingerprint)"

    processing_tasks ||--o{ processing_task_items : "id -> task_id (CASCADE)"
    processing_tasks ||--o{ api_request_logs : "id -> task_id (SET NULL)"

    rate_limit_state {
        varchar bucket_name PK "global | core | validate"
        numeric sustained_rate_per_sec
        int burst_capacity
        numeric available_tokens
        int max_concurrency
        int in_flight_count
        timestamptz retry_after_until
        timestamptz lockout_until
    }

    in_flight_reservations {
        uuid id PK
        varchar worker_id
        varchar bucket_name "core | validate"
        varchar endpoint
        timestamptz created_at
        timestamptz expires_at
    }
```

---

## 4. Database Entities, Constraints & Indexes

### Job & Input Tables (`backend/app/models/job.py`)
- **`jobs`**: UUID PK, `filename`, `status` (`queued`, `running`, `paused`, `done`, `failed`, `cancelled`), non-negative row counters (`total_rows`, `processed_rows`, `successful_rows`, `not_found_rows`, `failed_rows`), and timezone-aware timestamps.
- **`job_shipments`**: UUID PK, `job_id` (FK `jobs.id` `ON DELETE CASCADE`), `normalized_tracking_number`, nullable `shipment_id` (FK `shipments.id` `ON DELETE SET NULL`), nullable `address_validation_id` (composite FK `(job_id, address_validation_id)` → `address_validations(job_id, id)` `ON DELETE SET NULL (address_validation_id)`), and step statuses (`lookup_status`, `events_status`, `address_status`, `overall_status`).
  - Constraints/Indexes: `UNIQUE(job_id, id)`, `UNIQUE(job_id, normalized_tracking_number)`, `ix_job_shipments_job_id`, `ix_job_shipments_overall_status`, `ix_job_shipments_shipment_id`.
- **`job_rows`**: UUID PK, `job_id` (FK `jobs.id` `ON DELETE CASCADE`), `row_index >= 1`, `raw_tracking_number`, nullable `normalized_tracking_number`, nullable `order_id`, `parse_status` (`valid`, `duplicate`, `invalid`), `processing_status`, nullable `error`, nullable `job_shipment_id` (composite FK `(job_id, job_shipment_id)` → `job_shipments(job_id, id)` `ON DELETE SET NULL (job_shipment_id)`).
  - Constraints/Indexes: `UNIQUE(job_id, row_index)`, `ck_job_rows_invalid_no_shipment`, `ix_job_rows_job_id`, `ix_job_rows_processing_status`, `ix_job_rows_job_shipment_id`.

### Canonical Enrichment Tables (`backend/app/models/enrichment.py`)
- **`shipments`**: UUID PK, `parcelo_shipment_id` (`NOT NULL`, `UNIQUE`), `normalized_tracking_number` (`NOT NULL`), `carrier` (`NOT NULL`), `UNIQUE(normalized_tracking_number, carrier)`, `status`, JSONB `origin`/`destination`/`raw_payload`, `event_count >= 0`, `latest_event_*`.
- **`shipment_events`**: UUID PK, `shipment_id` (FK `shipments.id` `ON DELETE CASCADE`), `upstream_event_id`, `occurred_at`, `description`, `location`, JSONB `raw_payload`.
  - Constraints/Indexes: `UNIQUE(shipment_id, upstream_event_id)`, `ix_shipment_events_shipment_id_occurred_at`.
- **`address_validations`**: UUID PK, `job_id` (FK `jobs.id` `ON DELETE CASCADE`), `address_fingerprint`, `normalization_version >= 1`, JSONB `normalized_address`/`validation_result`, `validation_status`, nullable `fetched_at`/`expires_at`.
  - Constraints: `UNIQUE(job_id, id)`, `UNIQUE(job_id, address_fingerprint)`.

### Task Queue Tables (`backend/app/models/queue.py`)
- **`processing_tasks`**: UUID PK, `job_id` (FK `jobs.id` `ON DELETE CASCADE`), `task_type` (`lookup_batch`, `events_page`, `address_validate_batch`), `status` (`queued`, `running`, `retry_wait`, `completed`, `failed`), nullable `job_shipment_id` (same-job composite FK), non-negative `attempt_count`/`pages_completed`/`records_fetched`, lease fields (`locked_by`, `lease_token`, `lease_until`, `heartbeat_at`), pagination fields (`next_cursor`, `last_page_fetched_at`), `last_error`.
  - Constraints/Indexes: `ck_processing_tasks_events_page_requires_shipment`, `ix_processing_tasks_job_id`, partial `ix_processing_tasks_ready` (`WHERE status IN ('queued', 'retry_wait')`), partial `ix_processing_tasks_expired_leases` (`WHERE status = 'running'`), partial unique `uq_processing_tasks_active_events_page` (`WHERE task_type = 'events_page' AND status IN ('queued', 'running', 'retry_wait')`).
- **`processing_task_items`**: UUID PK, `task_id` (FK `processing_tasks.id` `ON DELETE CASCADE`), `job_id` (FK `jobs.id` `ON DELETE CASCADE`), `item_index`, nullable `job_shipment_id` and `address_fingerprint` (same-job composite FKs), `status`, `error`, `result_reference`.
  - Constraints/Indexes: `UNIQUE(task_id, item_index)`, `ck_processing_task_items_single_target` (XOR), `ck_processing_task_items_index_range` (`0..24`), `ck_processing_task_items_address_batch_limit` (`<10` for address items), `ix_processing_task_items_task_id`, partial unique indexes `uq_task_items_task_id_job_shipment_id` and `uq_task_items_task_id_address_fingerprint`.

### Rate-Limit, Reservation & Logging Tables (`backend/app/models/operations.py`)
- **`rate_limit_state`**: PK `bucket_name` (`global`, `core`, `validate`), `sustained_rate_per_sec`, `burst_capacity`, `available_tokens`, `max_concurrency`, `in_flight_count` (`0 <= in_flight_count <= max_concurrency`), `last_refill_at`, `retry_after_until`, `lockout_until`.
- **`in_flight_reservations`**: UUID PK, `worker_id`, nullable `bucket_name` (`core`, `validate`), nullable `endpoint`, `created_at`, `expires_at` (`expires_at > created_at`).
  - Indexes: `ix_in_flight_reservations_expires_at`, `ix_in_flight_reservations_worker_id`.
- **`api_request_logs`**: UUID PK, nullable `task_id` (FK `processing_tasks.id` `ON DELETE SET NULL`), `endpoint`, `attempt_number >= 1`, nullable `http_status`, `duration_ms >= 0`, `request_timestamp`, `error_type`, `error_message`.
  - Indexes: `ix_api_request_logs_task_id`, `ix_api_request_logs_http_status_ts`, `ix_api_request_logs_endpoint_ts`.

---

## 5. Database Migration Architecture

Alembic (`backend/alembic/env.py`) loads `DATABASE_URL` from `app.core.config.get_settings()` and binds `Base.metadata` from `app.models`. Migrations are strictly incremental:

1. `0001_core_job_tables` — `jobs`, `job_shipments`, `job_rows`
2. `0002_enrichment_and_queue` — `shipments`, `shipment_events`, `address_validations`, `processing_tasks`, `processing_task_items`, `rate_limit_state`, `api_request_logs`, plus `job_shipments` links
3. `0003_concurrency_batch_limits` — `'global'` row in `rate_limit_state`, `in_flight_count <= max_concurrency`, and address batch index `< 10`
4. `0004_harden_reservations_tasks` — `in_flight_reservations`, `UNIQUE(task_id, item_index)`, `events_page` shipment check & active uniqueness, and removal of fixed-window 429 columns


---

## Implemented Architecture Update (2026-12-02 Development Freeze)

The current backend implements the following pipeline on top of the 11-table PostgreSQL schema (`0001`–`0006` migrations, `synchronous_commit=on`):

```text
PostgreSQL (processing_tasks, FOR UPDATE SKIP LOCKED)
   │  claim_tasks_batch() — ROW_NUMBER() water-filling fair-share (max 12/batch)
   ▼
WorkerPool._dispatcher_loop() ──► dispatch_queue (maxsize=20, refill <= 8)
   │                                  ▲
   │                                  │ continuation_queue (page N+1 ONLY after page N commits)
   ▼                                  │
12× Async HTTP Workers                │
   ├── Shared ParceloClient (httpx.AsyncClient, max_connections=100)
   ├── Shared LocalParceloRateLimiter (core 50/s burst 100, validate 1.8/s burst 1, global 16)
   ├── Stale-lease guard (drops if now >= lease_until - 5s before HTTP)
   ├── Immediate exact-once global slot release after HTTP
   ▼
persist_queue (maxsize=32, backpressure pauses HTTP & dispatcher when saturated)
   ▼
Persistence Workers (PERSIST_WORKER_CONCURRENCY=4 default, experimental)
   ├── Lease-fenced UPDATE processing_tasks
   ├── UNNEST bulk INSERT INTO shipment_events ... ON CONFLICT DO NOTHING RETURNING id
   ├── Atomic CTE aggregate refresh on final page
   └── Durable JobShipment + JobRow transitions + deferred Job counter reconciliation
```

- **Implementation Status:** Core CSV ingestion, bulk canonical shipment upserts, `UNNEST` transactional event persistence, CTE aggregate refreshes, in-process rate limiting with durable lockout sync, terminal lease-expiry failure propagation (`reclaim_expired_leases()`), and live `JobRow` progress aggregation (`GET /jobs/{id}` and `GET /jobs/{id}/progress`) are **stable and validated**. The batch task dispatcher and separate HTTP/persistence pipeline stages are **implemented and retained as experimental** pending full multi-run scaling validation.
- **Authoritative Benchmark & Freeze Reference:** See [`RESULTS.md`](../RESULTS.md).
