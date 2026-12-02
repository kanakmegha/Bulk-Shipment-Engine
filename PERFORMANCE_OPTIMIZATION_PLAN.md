# Bulk Shipment Engine — Prioritised Performance Optimisation Plan

> **Goal**: Maximise safe throughput toward the assignment's **10,000 rows in < 10 minutes** target (and as close to the Parcelo concurrency/rate-limit floor as physically possible) while preserving all rate-limit, idempotency, lease-fencing, and billable-safety guarantees. No Redis required — PostgreSQL is not the ceiling once O(N) scans are removed.

---

## Prioritised Optimisation Items

### P0 — Deploy Already-Implemented Disk Fixes (Multi-Page Events + Bulk Scheduling + `to_thread`)
- **Files**: `worker.py`, `task_scheduler.py`, `event_pagination.py`, `database/session.py`, `alembic/versions/0005_add_cursor_restart_count.py`.
- **Current cost (running container)**: Single-page `events_page` re-queuing caused `4,319` HTTP 410s and ~28 min runtime for 2,947 rows.
- **Expected improvement**: **~4x–6x** throughput immediately upon `docker compose up --build -d backend`.
- **Risks & tests**: Already covered by 10/10 tests in `test_event_pagination_recovery.py` and 14/14 in `test_worker_and_scheduler.py`.

---

### P1 — Tune `worker_concurrency` from `8` to `16` (Benchmark 4, 8, 16)
- **File & function**: [`backend/app/core/config.py`](file:///Users/skanakmegha/Documents/MEGHA/Personal-Development/BulkShipmentEngine/backend/app/core/config.py#L28) (`Settings.worker_concurrency`), [`backend/app/database/session.py`](file:///Users/skanakmegha/Documents/MEGHA/Personal-Development/BulkShipmentEngine/backend/app/database/session.py#L10) (`pool_size=24, max_overflow=24`).
- **Current cost**: Capped at 8 concurrent HTTP requests (`50%` of Parcelo's 16 global in-flight limit; `0.0%` 429s).
- **Proposed implementation**: Benchmark `WORKER_CONCURRENCY=4`, `8`, `16` while keeping `ParceloRateLimiter` (50/s core, 2/s validate, 16 global in-flight) authoritative.
- **Expected improvement**: **~1.8x–2.0x** core throughput (scaling from ~14 req/s ceiling to ~28 req/s ceiling).
- **Risks**: Higher contention on `processing_tasks` (`FOR UPDATE SKIP LOCKED` already mitigates) and `rate_limit_state` row lock. Monitor 429 %, RSS, and `/health` latency.
- **Tests**: Concurrency benchmark at 4, 8, 16 verifying `in_flight_reservations <= 16` and `/health` < 50 ms.

---

### P2 — Incremental Counter Updates in `finalize_job_state()`
- **File & function**: [`backend/app/services/job_finalization.py`](file:///Users/skanakmegha/Documents/MEGHA/Personal-Development/BulkShipmentEngine/backend/app/services/job_finalization.py#L26-L135) (`finalize_job_state()`).
- **Current cost**: Executes `SELECT processing_status, COUNT(id) FROM job_rows WHERE job_id = :id GROUP BY processing_status` (10,000-row scan) on every single task completion (~9,600+ times per 10k job).
- **Proposed implementation**:
  - Use the exact `rowcount` returned by the scoped `UPDATE job_rows SET processing_status = 'ok'` / `'failed'` statements in steps 1–2 to atomically increment `jobs.successful_rows`, `jobs.failed_rows`, and `jobs.processed_rows` via `UPDATE jobs SET ... WHERE id = :job_id RETURNING processed_rows, total_rows`.
  - Run the full `GROUP BY` reconciliation **only** when `processed_rows >= total_rows` (to confirm completion and mark `done`) or when `job_shipment_ids is None`.
- **Expected improvement**: Eliminates ~9,600 full-table `GROUP BY` scans (~95% reduction in finalization DB CPU).
- **Risks**: Counter drift if a row transitions outside `finalize_job_state()` — mitigated by checking `WHERE processing_status != 'ok'` on the `UPDATE` and running authoritative `GROUP BY` before marking `JobStatus.DONE`.
- **Tests**: Unit test verifying incremental counters match `GROUP BY` across duplicate rows, invalid rows, not_found rows, and concurrent completions.

---

### P3 — Full 10-Item Batch Coalescing in `schedule_address_validation_tasks_for_job()`
- **File & function**: [`backend/app/services/task_scheduler.py`](file:///Users/skanakmegha/Documents/MEGHA/Personal-Development/BulkShipmentEngine/backend/app/services/task_scheduler.py#L162-L230) (`schedule_address_validation_tasks_for_job()`).
- **Current cost**: Emits partial remainder batches (1–3 addresses) after every 25-item `lookup_batch`, producing `547` batches (`6.79` avg) instead of `377` (`9.98` avg) — wasting ~170 billable API calls and ~85s at 2 req/s.
- **Proposed implementation**:
  - While any `lookup_batch` task for `job_id` is still in `('queued', 'running', 'retry_wait')`, only enqueue full batches of **10** unscheduled `AddressValidation` records (leaving `< 10` unscheduled in `address_validations` to coalesce with the next lookup batch).
  - Once all `lookup_batch` tasks for `job_id` have finished, flush the single final remainder batch (`< 10`).
- **Expected improvement**: **-31% billable address-validation calls** and **-85s** on the validation stage.
- **Risks**: Must guarantee the final remainder is always flushed when the last `lookup_batch` completes (including when the last lookup batch had 0 pending items).
- **Tests**: Unit test verifying 23 unique addresses across 3 lookup batches produce `2 × 10 + 1 × 3 = 3` batches (not 6).

---

### P4 — Offload Short Pre/Post DB Sessions Inside Phase 5 Services
- **Files & functions**: `execute_batch_lookup()` (`batch_lookup.py`), `execute_events_page()` (`event_pagination.py`), `execute_address_validation_batch()` (`address_validation.py`).
- **Current cost**: Each Phase 5 helper runs 2 short synchronous `with session_factory() as db:` blocks directly on the event loop before and after `await client.*()`.
- **Proposed implementation**: Wrap those pre-HTTP read and post-HTTP write helpers in `await asyncio.to_thread(...)` so zero synchronous SQLAlchemy calls ever execute on Uvicorn's event loop.
- **Expected improvement**: Keeps `/health` and `/jobs/{id}/progress` p95 latency < 20 ms even at 16 concurrent workers.
- **Risks**: Low — each helper already creates, uses, and closes its own `Session`.
- **Tests**: Existing `test_api_health_remains_responsive_during_worker_db_load` + full Phase 5 suite.

---

## Phased Implementation & Benchmarking Plan

| Phase | Action | Verification / Benchmark |
| --- | --- | --- |
| **Phase A** | Rebuild `backend` with P0 fixes (already on disk) | Verify `/health` < 20 ms and 0 HTTP 410s on 500-row run |
| **Phase B** | Implement P2 (incremental `finalize_job_state`) + P3 (10-item address coalescing) + P4 (`to_thread` in Phase 5) | Unit tests + 500-row benchmark |
| **Phase C** | Concurrency sweep (`WORKER_CONCURRENCY = 4, 8, 16`) on **500** and **2,500** rows against Parcelo mock | Measure rows/min, req/s, 429 %, timeout %, wasted reqs, RSS, `/health` latency |
| **Phase D** | Full **10,000-row** benchmark at optimal concurrency (`16`) | Confirm end-to-end completion time vs. 10-minute target and theoretical floor |


---

## Freeze Status Reconciliation (2026-12-02)

> **Status:** Performance optimization work is **frozen** at this checkpoint. See [`RESULTS.md`](./RESULTS.md) for the authoritative benchmark history and frozen performance baseline (`121.56s` mean for 500 rows, `234.82s` / `255 rows/min` for 1,000 rows).

| Category | Items |
| :--- | :--- |
| **Completed & Validated** | Shipment row locking & single-transaction final-page persistence; bounded idle backoff, structured task timings, immediate post-HTTP slot release & bounded address-validation short wait; in-process `LocalParceloRateLimiter` with durable 429/403 sync; bulk event task scheduling & connection pool recovery; set-based lookup task-item updates & shipment ID preloading; deferred `jobs`-row counter updates & PostgreSQL `UNNEST` event insertion; atomic CTE task claiming (`claim_next_task()`); bulk canonical shipment upsert (Frozen Baseline); single-CTE shipment aggregate refresh; terminal lease-expiry failure propagation; live `JobRow` progress aggregation. |
| **Implemented (Experimental)** | Fair-share batch task dispatcher (`claim_tasks_batch`, `dispatch_queue`); decoupled HTTP execution & bounded persistence stages (`persist_queue`, `PERSIST_WORKER_CONCURRENCY`). |
| **Deferred / Frozen** | Native async DB driver (`psycopg` async / `AsyncSession`), `WORKER_CONCURRENCY` scaling above 12, full 10,000-row validation under 10 minutes. |
