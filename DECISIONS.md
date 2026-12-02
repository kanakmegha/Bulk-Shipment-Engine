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

## 11. Performance & Concurrency Decisions

- **API Rate Limiting and Concurrency Control (`LocalParceloRateLimiter`):**
  - *Problem:* Per-request PostgreSQL token-bucket transactions (`SELECT ... FOR UPDATE` on `rate_limit_state`) added severe database contention under concurrent workers.
  - *Choice:* In-process `LocalParceloRateLimiter` (`RATE_LIMIT_MODE=local`) enforcing `core` (50 req/s, burst 100), conservative `validate` pacing (1.8 req/s, burst 1), and a strict global 16 in-flight cap, while synchronizing `429`/`403` lockout and `Retry-After` state durably with PostgreSQL.
  - *Trade-off:* Single-process coordination (suitable for a single-backend Docker Compose deployment; multi-replica deployments would use the PostgreSQL-backed limiter mode).
- **CSV Ingestion via Transactional PostgreSQL `COPY`:**
  - *Choice:* `_flush_chunk()` streams bounded 1,000-row chunks through `COPY ... FROM STDIN` on the active SQLAlchemy transaction's `psycopg` connection (with automatic fallback to `executemany`), preserving ACID rollback, all constraints/indexes, and bounded memory.
- **Set-Based Bulk Lookup & `UNNEST` Event Persistence:**
  - *Choice:* Replaced per-shipment lookup loops (75 SQL round-trips per 25-item batch) with 3 set-based SQL statements (`_bulk_upsert_canonical_shipments()` + `UPDATE job_shipments FROM (VALUES ...)`), and replaced multi-row event inserts with out-of-transaction JSONB preparation + PostgreSQL `UNNEST ... ON CONFLICT (shipment_id, upstream_event_id) DO NOTHING RETURNING id`.
- **Fair-Share Batch Dispatch & Decoupled Persistence Pipeline:**
  - *Choice:* `ROW_NUMBER()` water-filling fair-share batch claiming (`claim_tasks_batch`) prevents large jobs from starving smaller concurrent jobs. Async HTTP workers release global concurrency slots immediately after HTTP completion and hand results to a bounded `persist_queue`, with `continuation_queue` dispatching event page `N+1` only after page `N` commits durably.
  - *Trade-off:* Adds bounded in-memory queue coordination; multi-run scaling across persistence worker counts (`4, 6, 8`) and full 10,000-row validation remains in progress.
- **Live Progress Aggregation & Terminal Failure Recovery:**
  - *Choice:* `GET /jobs/{id}` and `GET /jobs/{id}/progress` aggregate authoritative `JobRow` counts in one `GROUP BY` query for running jobs; `reclaim_expired_leases()` and `recover_completed_jobs()` atomically propagate terminal failures (including `shipment_not_found` → `not_found` and `lease_expired_max_attempts` → `failed`) without fabricating rows.

## 12. Benchmark Observations & Known Limitations

- **Theoretical Parcelo Floor (10,000-Row Dataset):** On `phase6b_stress_test.csv` (`9,000` unique shipments, `~16,575` event pages, `360` lookup batches, `3,761` unique addresses → `377` optimal validation batches), the `50 req/s` Core rate-limit floor is `336.7 s` (`5.61 min`), and Little's Law at `16` global in-flight requests and `~566 ms` mean upstream latency yields a `~599 s` (`~10.0 min`) concurrency floor before upstream brownout retries.
- **Measured Throughput:** Verified 500-row runs average `121.56 s` (`246.8 rows/min`), 1,000-row scaling measured `234.82 s` (`255.0 rows/min`), and a full 10,000-row baseline run completed in `53.04 min` (`10,000/10,000` rows, `0` lockouts, `89.43 MiB` backend RSS).
- **Known Limitation — 10,000-Row / 10-Minute Target:** The 10,000-row / 10-minute target has **not yet been demonstrated** in a verified end-to-end 10K benchmark; reaching `>= 1,000 rows/min` on this workload will likely require further reducing per-page DB persistence overhead (e.g., native async `psycopg` / `AsyncSession`) and completing concurrency tuning up to the 16-request cap.
