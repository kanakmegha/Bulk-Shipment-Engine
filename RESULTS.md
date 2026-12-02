# Bulk Shipment Enrichment Engine — Measured Results

All numbers below are **actual observed measurements** from the running Docker Compose stack (`postgres:16-alpine`, `parcelo-mock:1.0 --seed 42 --brownout`, FastAPI + SQLAlchemy backend, React/Vite frontend) and automated test suites. No values are estimated or invented.

---

## 1. End-to-End Verification Run (`sample.csv`)

- **Job ID**: `ce3da883-6c09-43ec-abbb-23c37a72da7c`
- **Input**: `6` rows (`3` duplicates of `PX1234567890`, `1` `PX9876543210`, `1` `INVALID`, `1` empty tracking number → `2` unique shipments)
- **End-to-End Duration**: `~4 seconds` (`created_at: 2026-12-01T02:14:50Z` → `done 6/6` on poll 4)
- **Final Row Counts**: `total_rows = 6`, `processed_rows = 6`, `successful_rows = 4`, `not_found_rows = 0`, `failed_rows = 2`
- **Result CSV (`GET /jobs/{id}/results`)**: Verified 6 rows in exact `row_index` order (`1..6`), preserving `ORD001..ORD006`, duplicate enrichment (`85` events + `99` events, `first_scan_at`, `last_event_at`, `last_event_location`, `address_validation_status = valid`), and explicit errors (`invalid_format`, `empty_tracking_number`).
- **Peak Backend RSS (`docker stats`)**: `72.53 MiB`

### Parcelo `/__stats` Snapshot (After `sample.csv` E2E Run)

```json
{
  "seed": 42,
  "uptime_s": 104,
  "calls": { "total": 6, "lookup": 1, "events": 4, "validate": 1 },
  "rate_limited_429": 0,
  "share_429": 0,
  "lockouts": 0,
  "max_inflight": 3,
  "work": { "lookup_items": 2, "event_pages": 4, "validate_items": 2 },
  "wasted": { "lookup_items": 0, "event_pages": 0, "validate_items": 0, "total": 0, "share": 0 },
  "unique": { "tracking_numbers": 2, "event_pages": 4, "addresses": 2 }
}
```

---

## 2. Large-Scale Profiling Baseline (`phase6b_stress_test.csv`, 10,000 Rows)

- **Job ID**: `2f10f7d3-8cb5-4c11-a124-c8fffb604737` (run prior to deploying the multi-page `events_page` and `to_thread` fixes)
- **Input**: `10,000` rows (`9,000` unique `JobShipment`s, `3,761` unique normalized addresses, `1.863` avg event pages/shipment across `6,974` completed shipments)
- **Observed Progress**: `9,918 / 10,000` processed (`9,686` successful, `104` not_found, `128` failed)
- **Observed Upstream Latencies (`api_request_logs`)**:
  - `/v1/shipments/{id}/events` (HTTP 200): `avg = 566 ms`, `p95 = 1,530 ms`
  - `/v1/addresses:validate` (HTTP 200): `avg = 574 ms`, `p95 = 1,595 ms`
  - **HTTP 429 rate**: `0.0%` (`0` lockouts)
- **Key Findings**: Documented in [`PERFORMANCE_AUDIT.md`](./PERFORMANCE_AUDIT.md) and [`PERFORMANCE_OPTIMIZATION_PLAN.md`](./PERFORMANCE_OPTIMIZATION_PLAN.md).

---

## 3. Automated Verification & Restart Recovery Results

| Test Suite | Command | Result |
| --- | --- | --- |
| Event pagination & durable cursor recovery (16 scenarios) | `pytest tests/test_event_pagination_recovery.py -v` | **10/10 passed** (18.77s) |
| Worker, lease heartbeat, fencing, and crash recovery | `pytest tests/test_worker_and_scheduler.py -v` | **14/14 passed** (20.53s) |
| Live job progress SQL aggregation API | `pytest tests/test_job_progress_api.py -v` | **4/4 passed** (5.55s) |
| Streaming Result CSV export (duplicates, errors, partial) | `pytest tests/test_job_results_csv.py -v` | **2/2 passed** (9.84s) |
| Frontend progress monitor & stale-while-revalidate cache | `node --test frontend/tests/*.test.mjs` | **15/15 passed** (1.19s) |
| Frontend TypeScript + Vite production build | `docker compose exec -T frontend npm run build` | **Passed** (5.64s) |


---

## 4. Full 10,000-Row Baseline Run (`9b9e28e1-3d0a-42ae-87ad-01d45bafc3be`, Completed)

- **Job**: `phase6b_stress_test.csv` (`total_rows = 10,000`, `unique_shipments = 9,000`)
- **Status**: `done` (`processed_rows = 10,000`, `successful_rows = 9,762`, `not_found_rows = 104`, `failed_rows = 134`, `pending_shipments = 0`, `unfinished_tasks = 0`)
- **Result CSV**: Verified **`10,001` lines** (1 header + 10,000 data rows, preserving duplicates)
- **Timestamps**: `created_at = 2026-12-01 03:49:44.01Z`, `completed_at = 2026-12-01 04:42:46.61Z`, `elapsed = 3,182.60 s` (`53.04 min`, `188.5 rows/min` overall — started on 8 workers pre-P0 and switched to 12 workers + P0 mid-run)
- **Task Performance**:
  - `lookup_batch`: `360` completed, `0` failed, `128` retries, `avg_dur = 332.41 s`, `max_wait = 357.1 s`, `0` unfinished
  - `address_validate_batch`: `559` completed, `5` failed, `57` retries, `avg_dur = 65.03 s`, `max_wait = 1,222.2 s`, `0` unfinished
  - `events_page`: `8,909` completed, `0` failed, `376` retries, `avg_dur = 50.53 s`, `max_wait = 2,542.8 s`, `0` unfinished
- **Parcelo `/__stats` (Post-Deploy 12-Worker Window, `uptime_s = 2,097`)**:
  - `calls`: `total = 10,961` (`lookup = 88`, `events = 10,479`, `validate = 394`)
  - `responses`: `200 = 11,081`, `429 = 38` (`share_429 = 0.35%`), `500 = 208`, `503 = 8`
  - `lockouts = 0`, `max_inflight = 12`, `wasted = 121` (`share = 0.94%`, `0` lookup wasted, `0` validate wasted)
- **Infrastructure**:
  - Backend RSS: **`89.43 MiB`** (< 256 MiB target)
  - Total Compose Memory: **`446.55 MiB`** (`backend 89.43` + `postgres 216` + `parcelo 31.72` + `frontend 109.4`, < 1.5 GiB target)
  - PostgreSQL connections: `15` (`pool_size=20, max_overflow=20`, `WORKER_CONCURRENCY=12`)


---

# Development Freeze Checkpoint & Performance Baseline (2026-12-02)

> **Status:** **DEVELOPMENT FROZEN** — Feature development and performance optimization are temporarily frozen. This document (`RESULTS.md`) is the **single authoritative source of truth** for the frozen performance baseline, full development history (Stage 1 through Change 10B + Accounting/Recovery), current architecture, known issues, and future roadmap. See also [ARCHITECTURE.md](./docs/ARCHITECTURE.md), [PERFORMANCE_AUDIT.md](./PERFORMANCE_AUDIT.md), [PERFORMANCE_OPTIMIZATION_PLAN.md](./PERFORMANCE_OPTIMIZATION_PLAN.md), and [DECISIONS.md](./DECISIONS.md).

---

## A. Project Overview

- **Purpose:** BulkShipmentEngine ingests CSV files of shipment tracking numbers, deduplicates unique shipments, enriches them via the Parcelo API (batch lookup, paginated tracking history, and billable address validation), persists durable state in PostgreSQL (`synchronous_commit=on`), and serves live progress + CSV exports via FastAPI and React.
- **Assignment Target:** Process **10,000 shipments within 10 minutes** (`>= 1,000 rows/min`) under fixed Parcelo API constraints (`core: 50 req/s, burst 100`; `validate: 1.8 req/s, burst 1`; `global concurrency: 16`) with zero billing violations, durable checkpoints, and exact aggregate consistency.
- **Current Environment:** Docker Compose (`postgres:16-alpine`, `parcelo-mock:1.0`, FastAPI/SQLAlchemy/psycopg3 backend on `:8080`, React/Vite frontend on `:5173`).

---

## B. Frozen Performance Baseline

- **Selected Performance Baseline:** **Change 8 (Bulk Canonical Shipment Upsert & Set-Based `JobShipment` Update)**
  - **Justification:** Change 8 has the most consistent, reproducible, clean 3-run 500-row benchmark (`121.56s` mean / `121.50s` median, all 3 runs `490 ok / 4 not_found / 6 failed`, `0` aggregate mismatches) AND a validated 1,000-row linear scaling run (`234.82s`, `255.0 rows/min`, `0` aggregate mismatches). Change 10A had one faster individual run (`104.70s`) but severe variance (`376.38s` host stall), and Change 10B is not yet fully performance-validated across all persistence worker counts (`4, 6, 8`) + `1,000`-row scaling.
- **Git State:**
  - Branch: `main`
  - Latest committed `HEAD`: `6319b68` (`feat(enrichment): implement Parcelo shipment enrichment`)
  - **Important:** Changes 1–10B, Stage 1–2B, accounting/recovery fixes, and performance docs are currently **uncommitted in the working tree** (preserved intact). The Git tag `performance-freeze-baseline` was **not** created on `6319b68` because `6319b68` predates Change 8; create the tag only after committing the verified checkpoint.
- **Baseline Benchmark Metrics (`stage1_bench_500.csv`, 500 rows, 491 unique shipments):**
  - **Runs (3):** `128.74s`, `114.45s`, `121.50s`
  - **Mean / Median:** **`121.56s`** / **`121.50s`** (`246.8 rows/min`)
  - **1,000-Row Scaling (`bench_1000.csv`, 998 rows, 980 unique shipments):** **`234.82s`** (**`255.0 rows/min`**)
  - **Correctness:** `490 ok / 4 not_found / 6 failed` on all 3× 500-row runs; `977 ok / 9 not_found / 12 failed` on 1,000-row run; **`0` aggregate mismatches** on all runs.

---

## C. Benchmark Comparison & Complete Development History

### Benchmark Comparison Table (`stage1_bench_500.csv`, 500 rows unless noted)

| Version | Runs / Rows | Processing Time(s) | Mean / Median | Correctness / Notes | Validated? |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Stage 1** | 1× 500 | `123.58s` | `123.58s` | `490/4/6`, `0` mismatches (pre-instrumentation) | Historical ref |
| **Change 5A + 5B** | 1× 500 | `162.47s` | `162.47s` | `490/4/6`, `0` mismatches; `insert_ms` `-81.0%` (`220.1s -> 41.9s`) | Component win |
| **Change 6 (Baseline)** | 3× 500 | `142.29s`, `159.28s`, `121.30s` | `140.96s` / `142.29s` | All `490/4/6`, `0` mismatches; `HttpTrace` added | Baseline |
| **Change 7 (Validation)** | 3× 500 | `138.73s`, `123.04s`, `130.85s` | `130.87s` / `130.85s` | All `490/4/6`, `0` mismatches; claim latency `-45.6%` (`369 -> 201 ms`) | Validated |
| **Change 8 (FROZEN BASELINE)** | **3× 500 + 1× 1,000** | **500:** `128.74s`, `114.45s`, `121.50s` **1,000:** `234.82s` | **`121.56s` / `121.50s`** (`255.0 rows/min` @ 1k) | All `490/4/6`, `0` mismatches; `lookup_batch` `-56.9%` | **Validated Baseline** |
| **Change 9** | 3× 500 | `129.11s`, `126.55s`*, `155.90s` | `137.19s` / `129.11s` | *Run 2 had 1 billable timeout (`479/4/17`); `agg_ms` `-60.9%`, no wall-clock gain | No wall-clock gain |
| **Change 10A** | 3× 500 | `376.38s`*, `144.51s`, `104.70s` | `208.53s` / `144.51s` | *Run 1 host I/O stall (22 stale-lease drops recovered); claim DB time `-90.7%` | Experimental |
| **Change 10B (`persist=4`)** | 3× 500 | `113.89s`, `125.91s`, `122.74s` | `120.85s` / `122.74s` | All `490/4/6`, `0` mismatches; `persist_queue` hit `max=32` (21×) | Experimental |
| **Change 10B (`persist=6`)** | 3× 500 | `118.24s`, `257.85s`*, *(Run 3 host sleep)* | — | *Host sleep/I/O stall; incomplete series | Incomplete |
| **Change 10B (20-row E2E)** | 1× 20 | `7.54s` | `7.54s` | `20/0/0`, `0` mismatches, `0` worker errors | Smoke verified |

### Summary of Major Changes

1. **Stage 1 (Aggregate Safety & Single-Txn Final Page):** Identifier caching across pages, `Shipment FOR UPDATE` locking, single-transaction final-page + `complete_task` + `finalize_job_state`. Retained & validated.
2. **Stage 2A / 2B (Idle Backoff, Observability, Validate Short Wait):** Bounded idle backoff (`0.25s–2.0s`) + `notify_work_available()`, structured `TaskTimings`, immediate post-HTTP slot release, bounded `<=1.0s` validate short wait. Retained & validated.
3. **Change 1 (`LocalParceloRateLimiter`):** In-process token buckets + `global_cap=16` with durable 429/403 sync to PG; cut `events_page` `rate_limit_ms` by `89.3%`. Retained & validated.
4. **Change 2A / 2B (Bulk Scheduling & Pool Config):** Verified bulk `schedule_events_tasks_for_job()`; set `pool_pre_ping=False, pool_recycle=300` with recovery tests. Retained & validated.
5. **Change 3A / 3B (Lookup Batch & Aggregate Refresh):** Set-based `UPDATE processing_task_items FROM (VALUES ...)`, preloaded shipment IDs in `_claim()`, kept `RETURNING ShipmentEvent.id`. Retained & validated.
6. **Change 4 (`PersistPage` Instrumentation):** Non-overlapping phase timers in `event_pagination.py`. Retained.
7. **Change 5A / 5B (Finalization Deferral & `UNNEST` Event Insert):** Deferred `UPDATE jobs` on `events_page` (`update_job_counters=False`); moved JSONB prep outside txn and switched to PostgreSQL `UNNEST ... ON CONFLICT DO NOTHING RETURNING id` (`insert_ms` `-81.0%`). Retained & validated.
8. **Change 6 (`HttpTrace` Instrumentation):** Non-overlapping `httpcore` trace hooks in `parcelo_client.py`. Retained.
9. **Change 7 (Atomic CTE `claim_next_task()`):** Collapsed 5 sequential claim queries into 1 atomic CTE `UPDATE ... RETURNING`; cut claim latency `-45.6%` to `-70.7%`. Retained & validated.
10. **Change 8 (Bulk Lookup Upsert — Frozen Baseline):** Collapsed 75 per-shipment SQL round-trips/batch in `execute_batch_lookup()` to 3 set-based statements (`_bulk_upsert_canonical_shipments()` + `UPDATE job_shipments FROM (VALUES ...)`). Retained & validated.
11. **Change 9 (CTE Aggregate Refresh & Finalization Guard):** Collapsed `_refresh_shipment_event_aggregates()` to 1 CTE `UPDATE` (`agg_ms` `-60.9%`) and `finalize_job_state()` to `UPDATE ... RETURNING`. Retained (correctness verified; no wall-clock gain).
12. **Change 10A (Fair-Share Batch Dispatcher):** `claim_tasks_batch()` with `ROW_NUMBER()` water-filling fair-share + bounded `dispatch_queue` + `release_unstarted_leases()`. Retained (experimental; claim DB time `-90.7%`).
13. **Change 10B (Bounded HTTP & Persistence Stages):** Split `fetch_events_page()` / `persist_events_page()`, `persist_queue(maxsize=32)`, `continuation_queue` (strict page `N` commit before page `N+1`), `PERSIST_WORKER_CONCURRENCY`. Retained (experimental; not yet fully performance-validated across `4/6/8`).
14. **Accounting & Recovery Fixes:** Propagated terminal `events_page` lease-expiry failures in `reclaim_expired_leases()` to `JobShipment`/`JobRow`/`Job` in one transaction; added live `JobRow` `GROUP BY` progress aggregation in `GET /jobs/{id}` and `GET /jobs/{id}/progress`; repaired historical job `efc3c6af-bc7c-44d8-a4d0-bd79c6283140` (`done`, `500/500`, `489 ok / 4 nf / 7 fail`). Retained.

---

## D. Current Implemented Architecture

- **Dispatcher (`WorkerPool._dispatcher_loop`):** Single coroutine batch-claiming up to `12` tasks from PostgreSQL via `claim_tasks_batch()` (`ROW_NUMBER()` water-filling fair-share, `lookup_batch` priority, `max_validate_per_batch=2`, `FOR UPDATE OF pt SKIP LOCKED`, `gen_random_uuid()` lease tokens) into `dispatch_queue(maxsize=20)` with backpressure (`qsize <= 8` and `persist_queue.qsize() < 24`).
- **HTTP Stage (`12` workers):** Drains `continuation_queue` first, then `dispatch_queue`. Checks `lease_until - 5s` before HTTP. Uses shared `LocalParceloRateLimiter` (`core 50/s burst 100`, `validate 1.8/s burst 1`, `global_cap=16`) and shared `ParceloClient` (`httpx.AsyncClient`). Releases global slot exact-once immediately after HTTP.
- **Persistence Stage (`PERSIST_WORKER_CONCURRENCY`, default `4`):** Consumes `persist_queue(maxsize=32)`, executes lease-fenced `persist_events_page()` (`synchronous_commit=on`), and enqueues page `N+1` into `continuation_queue` **only after** page `N` commits durably (renewing lease if `<25s` remain).
- **Recovery & Finalization:** `_recovery_loop()` runs every `10s` (`reclaim_expired_leases`, `reconcile_unscheduled_address_validations`, `recover_completed_jobs`). Terminal `events_page` lease-expiry failures now propagate atomically to `JobShipment`, `JobRow`, and `Job`.

---

## E. Known Issues & Outstanding Validation

1. **Backend Health Check (Resolved):** `docker-compose.yml` healthcheck timeout increased from `3s` → `10s` (`start_period: 15s`); `bulkshipmentengine-backend-1` is **`healthy`**.
2. **`jobs.py` `NameError` (Resolved):** Missing `JobStatus` import fixed; `test_job_progress_api.py` passes (`4/4`).
3. **Uncommitted Working Tree:** All Changes 1–10B sit uncommitted on top of `6319b68` (`main`). Must be committed cleanly before tagging `performance-freeze-baseline`.
4. **Change 10B Incomplete Benchmarking:** `persist=4` completed (`120.85s` mean); `persist=6` and `persist=8` were interrupted by host sleep/restarts and need clean 3-run + 1,000-row validation before promoting 10B.
5. **Lease Expiry Under Host Stalls:** Under heavy Docker Desktop I/O stalls, tasks can still approach the `60s` lease window (mitigated by `lease_until - 5s` stale drop + `<25s` renewal + terminal failure propagation).
6. **Test Fixture Isolation:** `test_event_pagination.py::test_multi_page_pagination_persists_events_aggregates_and_task_checkpoint` hardcodes `("PX9000000001", "UPS")` against the shared DB, and `test_accounting_and_recovery.py` needs a minor `JobRow` column alignment check.

---

## F. Future Roadmap (FROZEN Until Explicitly Reopened)

1. **Reliability:** Commit & tag clean baseline; fix `test_accounting_and_recovery.py` & `test_event_pagination.py` fixture isolation; add automated lease-renewal heartbeat for items waiting in `persist_queue`.
2. **Correctness:** Run full regression suite on a clean isolated test database before reopening performance work.
3. **Performance (Frozen):** Complete clean Change 10B benchmarks (`persist=4, 6, 8` + `1,000`-row scaling); evaluate native async DB driver (`psycopg` async) or `WORKER_CONCURRENCY` scaling to reach `>= 1,000 rows/min` (`10,000` rows in `<10 min`).
4. **Scalability:** Validate 10,000-row end-to-end run on `phase6b_stress_test.csv` with WAL/checkpoint and memory profiling.
5. **Observability:** Surface `persist_queue` depth, effective HTTP concurrency, and lease-reclaim counts on the dashboard.
