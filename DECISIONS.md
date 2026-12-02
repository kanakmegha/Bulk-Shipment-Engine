# Architecture & Engineering Decisions

This document records the architectural decisions implemented in the codebase so far. Each entry states what was chosen, why, what problem it addresses, relevant trade-offs, and what is actually implemented.

---

## 1. FastAPI Backend & React Frontend (Modular Monolith)

- **Choice**: Single FastAPI modular monolith (`backend/app/`) paired with a React 18 + TypeScript + Vite frontend (`frontend/`).
- **Why**: FastAPI provides low memory overhead, async I/O (`httpx`), Pydantic-based configuration (`pydantic-settings`), and straightforward Pytest integration. A modular monolith keeps deployment, debugging, and database transactions within one service.
- **Problem addressed**: Keeps infrastructure simple and lightweight within Docker Compose memory constraints.
- **Alternatives & trade-offs**: Microservices allow independent scaling but add container, networking, and operational overhead unnecessary for this workload.
- **Implemented**: FastAPI app factory, CORS middleware, environment settings, health endpoints (`/health`, `/health/db`, `/health/parcelo`), streaming CSV parser, ORM models, and minimal React connectivity status page.

## 2. PostgreSQL Persistent Storage

- **Choice**: PostgreSQL 16 (`postgres:16-alpine`) with a named Docker volume (`postgres_data`), SQLAlchemy 2.0, Psycopg 3, and Alembic—without Redis, Celery, or Kafka.
- **Why**: PostgreSQL provides ACID transactions, durable storage across restarts, JSONB support, partial indexes, and row-level locking in a single data store.
- **Problem addressed**: Avoids extra infrastructure memory overhead and eliminates dual-write consistency issues between a database and an external broker.
- **Alternatives & trade-offs**: Redis offers lower-latency in-memory coordination but adds another container and operational surface.
- **Implemented**: PostgreSQL 16 container with `pg_isready` health check, `postgres_data` volume, SQLAlchemy session factory, and 11 tables across migrations `0001`–`0004`.

## 3. Separation of `jobs`, `job_rows`, and `job_shipments`

- **Choice**: Separate `jobs` (one per upload), `job_rows` (every non-blank CSV row), and `job_shipments` (one per unique valid normalized tracking number per job), linked by a same-job composite FK `(job_id, job_shipment_id) REFERENCES job_shipments(job_id, id) ON DELETE SET NULL (job_shipment_id)`.
- **Why**: Input rows (including duplicates and invalid rows) must preserve their original `row_index` and `order_id`, while enrichment state belongs to each unique tracking number within a job.
- **Problem addressed**: Prevents cross-job references, preserves duplicate/invalid rows without creating duplicate enrichment targets, and separates `parse_status` from `processing_status`.
- **Alternatives & trade-offs**: A single table for rows and shipments complicates deduplication; composite FKs add schema verbosity in exchange for database-enforced tenant/job isolation.
- **Implemented**: ORM models in `backend/app/models/job.py`, migration `0001_core_job_tables`, and PostgreSQL constraint/cascade tests in `backend/tests/test_job_models.py`.

## 4. Canonical `shipments` & Deduplicated `shipment_events`

- **Choice**: Store canonical shipment data in `shipments` keyed by `UNIQUE(parcelo_shipment_id)` and `UNIQUE(normalized_tracking_number, carrier)` (both `NOT NULL`), referenced via `job_shipments.shipment_id`. Store tracking history in `shipment_events` with `UNIQUE(shipment_id, upstream_event_id)` and JSONB `raw_payload`.
- **Why**: Tracking numbers are not assumed globally unique across carriers; both `parcelo_shipment_id` and `(normalized_tracking_number, carrier)` reflect Parcelo's OpenAPI schema.
- **Problem addressed**: Allows multiple jobs to reference one canonical shipment and prevents duplicate event rows if pagination replays overlapping events.
- **Alternatives & trade-offs**: Storing events as a JSON array on `shipments` avoids a table join but loses row-level uniqueness and indexed timestamp queries.
- **Implemented**: `Shipment` and `ShipmentEvent` models in `backend/app/models/enrichment.py`, migration `0002_enrichment_and_queue`, and uniqueness tests in `backend/tests/test_enrichment_schema.py`.

## 5. Per-Job Address Validation Deduplication

- **Choice**: Store destination address validations in `address_validations` with `UNIQUE(job_id, address_fingerprint)`, `normalization_version`, JSONB `normalized_address`/`validation_result`, and nullable `expires_at`, linked to `job_shipments` via composite FK `(job_id, address_validation_id)`.
- **Why**: Matches the per-job address deduplication requirement while preventing cross-job foreign-key leakage.
- **Problem addressed**: Enforces one validation record per unique address fingerprint within a job and allows multiple `job_shipments` in that job to reference it.
- **Alternatives & trade-offs**: Global cross-job caching would violate per-job deduplication; per-shipment validation would duplicate billable calls.
- **Implemented**: `AddressValidation` model in `backend/app/models/enrichment.py`, migration `0002_enrichment_and_queue`, and per-job uniqueness / cross-job rejection tests.

## 6. PostgreSQL-Backed Task & Task-Item Tables

- **Choice**: Define `processing_tasks` (`lookup_batch`, `events_page`, `address_validate_batch`) and `processing_task_items` with `UNIQUE(task_id, item_index)`, XOR target check (`job_shipment_id` vs. `address_fingerprint`), index caps (`<25` lookup, `<10` address), and a partial unique index allowing only one active `events_page` task per `job_shipment_id`.
- **Why**: Keeps work units and per-item batch outcomes in the same transactional database as shipment data.
- **Problem addressed**: Allows partial batch outcomes to be recorded independently per item, enforces positional uniqueness and batch-size ceilings, and prevents duplicate active `events_page` tasks for one shipment.
- **Alternatives & trade-offs**: JSON arrays for batch items are simpler but cannot enforce relational FKs or per-item uniqueness constraints.
- **Implemented**: `ProcessingTask` and `ProcessingTaskItem` models in `backend/app/models/queue.py`, migrations `0002`–`0004`, and constraint/index tests.

## 7. Task Lease & Fencing Fields

- **Choice**: Include `locked_by`, `lease_token` (UUID), `lease_until`, `heartbeat_at`, `started_at`, `completed_at`, `next_cursor`, `pages_completed`, `records_fetched`, and `last_page_fetched_at` directly on `processing_tasks`, backed by partial indexes `ix_processing_tasks_ready` and `ix_processing_tasks_expired_leases`.
- **Why**: Keeps lease ownership and pagination checkpoint metadata atomic with task state without a separate lease table.
- **Problem addressed**: Provides the schema fields and indexes needed to fence stale updates via `lease_token` and locate expired running leases.
- **Alternatives & trade-offs**: A separate `worker_leases` table adds join overhead without clear benefit for 1:1 task leases.
- **Implemented**: Columns, check constraints, and partial indexes on `processing_tasks` (`0002_enrichment_and_queue`), plus a SQL-level `lease_token` fencing test.

## 8. Global Concurrency Reservation Schema (`in_flight_reservations`)

- **Choice**: Add a dedicated `in_flight_reservations` table (`id`, `worker_id`, `bucket_name`, `endpoint`, `created_at`, `expires_at`) with `expires_at > created_at` and indexes on `expires_at` and `worker_id`, alongside a `'global'` row in `rate_limit_state`.
- **Why**: A bare integer counter can remain permanently stuck if a process terminates unexpectedly.
- **Problem addressed**: Represents individual in-flight HTTP slots as expiring lease records rather than an unowned counter.
- **Alternatives & trade-offs**: An in-process semaphore only works for a single process; a bare DB counter leaks on `SIGKILL`.
- **Implemented**: `InFlightReservation` model in `backend/app/models/operations.py`, migration `0004_harden_reservations_tasks`, and reservation creation/expiry/reclamation tests.

## 9. Core & Validation Rate-Limit State and API Request Logging

- **Choice**: Seed `rate_limit_state` with `'global'`, `'core'` (50 req/s, burst 100), and `'validate'` (2 req/s, burst 2) rows (without fixed-window 429 columns), and store outbound call logs in `api_request_logs` indexed by `task_id`, `(http_status, request_timestamp)`, and `(endpoint, request_timestamp)`.
- **Why**: Separates `core` and `validate` token-bucket state while keeping `lockout_until` and `retry_after_until` persisted, and enables rolling-window 429 queries and error debugging via `api_request_logs` without storing secrets.
- **Problem addressed**: Avoids fixed-window 429 boundary errors and provides structured request telemetry.
- **Alternatives & trade-offs**: Fixed-window counters on `rate_limit_state` were removed in migration `0004` to avoid inaccurate boundary counting.
- **Implemented**: `RateLimitState` and `ApiRequestLog` models in `backend/app/models/operations.py`, migrations `0002`–`0004`, and rolling-window query tests.

## 10. Incremental Alembic Migrations & Unchanged Parcelo Mock

- **Choice**: Apply schema changes through incremental migrations (`0001` → `0002` → `0003` → `0004`) verified in isolated temporary PostgreSQL databases, and keep `parcelo-mock/` unmodified.
- **Why**: Preserves existing data and migration history while ensuring parity with the company-provided mock API.
- **Problem addressed**: Prevents destructive test runs against `enrichment_db` and avoids drift from the grading mock.
- **Alternatives & trade-offs**: Rewriting earlier migrations is simpler early on but unsafe once applied.
- **Implemented**: Migrations `0001`–`0004` in `backend/alembic/versions/`, isolated migration tests, and untouched `parcelo-mock/`.


---

## Engineering & Performance Architecture Decisions (2026-12-02)

- **API Rate Limiting and Concurrency Control (Implemented & Validated):**
  - *Problem:* Per-request PostgreSQL token-bucket transactions added severe database contention and latency under 12-way concurrency.
  - *Selected Approach:* In-process `LocalParceloRateLimiter` (`RATE_LIMIT_MODE=local`) enforcing `core 50/s burst 100`, `validate 1.8/s burst 1`, and `global 16`, while keeping `429`/`403` lockout state durably synchronized with PostgreSQL.
  - *Trade-off:* Single-process coordination (supersedes the pure-PostgreSQL rate-limit hot path for single-backend deployments).
- **Transactional Event Persistence via `UNNEST` + `RETURNING id` (Implemented & Validated):**
  - *Problem:* Multi-row SQLAlchemy `VALUES` inserts and in-transaction Pydantic JSON serialization were the largest database persistence cost.
  - *Selected Approach:* Out-of-transaction JSONB payload preparation combined with PostgreSQL `UNNEST ... ON CONFLICT (shipment_id, upstream_event_id) DO NOTHING RETURNING id`.
  - *Trade-off:* Retains `RETURNING id` because psycopg3 returns `rowcount=-1` without it; preserves exact idempotent inserted-row counts.
- **Bulk Shipment Lookup and Canonical Data Persistence (Implemented & Validated — Frozen Performance Reference):**
  - *Problem:* Per-shipment `SELECT` + `INSERT` + `UPDATE` loops inside 25-item lookup batches caused 75 sequential SQL round-trips per batch.
  - *Selected Approach:* Replaced with 3 set-based SQL statements (`_bulk_upsert_canonical_shipments()` + set-based `UPDATE job_shipments FROM (VALUES ...)`) while preserving `(tracking_number, carrier)` conflict detection.
- **Decoupled Batch Task Dispatch and Bounded Persistence Pipeline (Implemented — Experimental):**
  - *Problem:* Coupled per-task claiming, HTTP I/O, and synchronous DB persistence capped effective HTTP concurrency at `~5` out of `16`.
  - *Selected Approach:* `ROW_NUMBER()` water-filling fair-share batch claiming (`claim_tasks_batch`) feeding `dispatch_queue(20)`, `12` async HTTP workers releasing global slots immediately after HTTP, and a bounded `persist_queue(32)` drained by configurable persistence workers (`PERSIST_WORKER_CONCURRENCY=4`), with `continuation_queue` dispatching page `N+1` only after page `N` commits durably.
  - *Status:* Functional and unit/E2E tested; multi-run scaling validation across persistence worker counts (`4, 6, 8`) and `1,000`-row workloads remains incomplete.
- **Live Job Progress and Terminal Lease-Expiry Failure Recovery (Implemented & Validated):**
  - *Problem:* Deferred `jobs`-row counter updates caused stale live dashboard progress, and terminal lease-expiry failures on tracking-history tasks did not fail their parent `JobShipment` or `JobRow` records.
  - *Selected Approach:* `GET /jobs/{id}` and `GET /jobs/{id}/progress` aggregate authoritative `JobRow` counts in one `GROUP BY` query for running jobs without writing to `jobs`; `reclaim_expired_leases()` atomically fails `JobShipment`/`JobRow` and finalizes the `Job` when an `events_page` task hits `lease_expired_max_attempts`.
