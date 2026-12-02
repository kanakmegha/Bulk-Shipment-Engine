# Bulk Shipment Engine — Performance Audit (10,000 Shipments Feasibility)

> **Freeze Notice (2026-12-02):** Feature development and performance optimization are currently **frozen**. For the authoritative frozen performance baseline (Bulk Canonical Shipment Upsert), full benchmark history, current architecture, and roadmap, see [`RESULTS.md`](./RESULTS.md#development-freeze-checkpoint--performance-baseline-2026-12-02).

> **Scope**: Historical read-only performance investigation of the pre-optimization Bulk Shipment Engine codebase and live `enrichment_db` metrics for the 10,000-row dataset (`phase6b_stress_test.csv`, job `2f10f7d3-8cb5-4c11-a124-c8fffb604737`).

---

## 1. Executive Verdict: Is 10,000 Shipments Under 5 Minutes (300s) Achievable?

**No — under 300 seconds (33.33 input rows/sec) is mathematically impossible for this dataset under the fixed Parcelo API constraints**, even with zero database overhead, zero retries, and infinite worker efficiency.

- **Hard Core Rate-Limit Floor (50 req/s, burst 100)**:
  - `360` lookup requests + `16,575` event-page requests = **`16,935` Core requests**.
  - Minimum time: `(16,935 - 100) / 50 = 336.7 seconds (5.61 minutes)` — **already 36.7s over the 300s target** with 0 ms latency and 0% error rate.
- **Hard Global Concurrency Floor (16 in-flight, Little's Law)**:
  - At the observed `/v1/shipments/{id}/events` mean HTTP latency of **`566 ms`**, 16 concurrent slots can sustain at most **`16 / 0.566 = 28.27 req/s`**.
  - Minimum time for `16,575` event pages + `360` lookups: **`~599 seconds (~10.0 minutes)`** (before bad-day 500/503/timeout/corrupt-JSON retries, which add ~3–5%).
  - **Under 10 minutes (600s) IS achievable** if Parcelo's clean uncontended latency is ≤500 ms and all database, scheduling, and concurrency bottlenecks below are eliminated.

---

## 2. Theoretical Throughput & Rate-Limit Calculation

### Observed Dataset Distribution (`phase6b_stress_test.csv`, Measured from `enrichment_db`)

| Metric | Measured Value | Notes |
| --- | ---: | --- |
| Total input rows | `10,000` | `100` invalid, `~900` duplicates |
| Unique `JobShipment`s | `9,000` | `103` not found, `8,897` found |
| Delivered (address skipped) | `3,664` | `41.2%` of found shipments |
| Non-delivered (address validated) | `5,235` | Deduplicated to **`3,761` unique normalized addresses** |
| Event page distribution (`n = 6,974` completed) | `1p: 4,192` (60.1%), `2p: 238` (3.4%), `3p: 1,854` (26.6%), `4p: 690` (9.9%) | **Weighted mean = `1.863` pages/shipment** |
| Projected total event-page requests | **`16,575`** | `8,897 × 1.863` |

### Theoretical Minimum Stage Times

| Pipeline Stage | Requests Needed | Rate-Limit Floor | Concurrency Floor (16 in-flight) | Limiting Factor |
| --- | ---: | ---: | ---: | --- |
| **1. Batch Lookup** (25/batch) | `360` | `7.2 s` (50 req/s) | `12.8 s` (at 570 ms) – `61.1 s` (at 2,716 ms) | Global concurrency (16) |
| **2. Event Pagination** (50/page) | `16,575` | **`329.5 s`** (50 req/s, burst 100) | **`586.3 s`** (at observed 566 ms avg) | **Global concurrency (16) × latency** |
| **3. Address Validation** (10/batch) | `377` (optimal) / `554` (current `6.79`/batch) | **`187.5 s`** (optimal) / `276.0 s` (current) at 2 req/s | `13.5 s` (at 574 ms avg) | Validate token bucket (2 req/s) |
| **End-to-End (overlapped)** | `17,312` total | **`336.7 s` (5.61 min)** | **`~599 s` (~10.0 min)** | **Events × 16 in-flight** |

---

## 3. Pipeline & Bottleneck Audit (Current Codebase)

### A. Synchronous SQLAlchemy Inside Async Workers
- **Status**: **Fixed on disk** in [`backend/app/services/worker.py`](file:///Users/skanakmegha/Documents/MEGHA/Personal-Development/BulkShipmentEngine/backend/app/services/worker.py) via `asyncio.to_thread()` with thread-local sessions and `pool_size=20, max_overflow=20` in [`backend/app/database/session.py`](file:///Users/skanakmegha/Documents/MEGHA/Personal-Development/BulkShipmentEngine/backend/app/database/session.py).
- **Remaining gap**: The `backend` container has not yet been rebuilt with these changes; the Phase 5 services (`execute_batch_lookup`, `execute_events_page`, `execute_address_validation_batch`) still execute their short pre/post SQLAlchemy sessions inline inside `async def` rather than via `asyncio.to_thread()`.

### B. `schedule_events_tasks_for_job()`
- **Status**: **Fixed on disk** in [`backend/app/services/task_scheduler.py`](file:///Users/skanakmegha/Documents/MEGHA/Personal-Development/BulkShipmentEngine/backend/app/services/task_scheduler.py#L110-L159) — now accepts `job_shipment_ids` (≤25 per batch) and executes a single set-based bulk `INSERT ... ON CONFLICT DO NOTHING`.

### C. `schedule_address_validation_tasks_for_job()`
- **Status**: Scoped to `job_shipment_ids` on disk, **but still under-batches (`6.79` avg vs `10.0` max)**:
  - Each 25-item `lookup_batch` yields ~10–12 non-delivered addresses, creating a batch of 10 plus a tiny remainder batch of 1–3 addresses → **547 batches instead of 377** (`+170` wasted billable API calls and `+85 s` at 2 req/s).
  - Inside [`prepare_job_address_validations()`](file:///Users/skanakmegha/Documents/MEGHA/Personal-Development/BulkShipmentEngine/backend/app/services/address_validation.py#L140-L195), each shipment executes 2 individual SQL statements (`INSERT ... ON CONFLICT DO NOTHING` + `SELECT id`).

### D. `finalize_job_state()`
- **Confirmed high-cost bottleneck** in [`backend/app/services/job_finalization.py`](file:///Users/skanakmegha/Documents/MEGHA/Personal-Development/BulkShipmentEngine/backend/app/services/job_finalization.py#L105-L120):
  - Even with `job_shipment_ids` scoping on steps 1–2, **Step 3** still executes `SELECT processing_status, COUNT(id) FROM job_rows WHERE job_id = :id GROUP BY processing_status` on **every single task completion** (~9,600+ full 10,000-row scans per 10k job).

### E. Worker Concurrency & Event Pagination
- **Multi-page pagination**: **Fixed on disk** in [`worker.py`](file:///Users/skanakmegha/Documents/MEGHA/Personal-Development/BulkShipmentEngine/backend/app/services/worker.py#L592-L760) — processes sequential pages in one task with durable `cursor_restart_count` (migration `0005`), post-reservation cursor-age check, and lease fencing.
- **Worker concurrency**: [`backend/app/core/config.py`](file:///Users/skanakmegha/Documents/MEGHA/Personal-Development/BulkShipmentEngine/backend/app/core/config.py#L28) defaults to **`worker_concurrency = 8`**, utilizing at most **50% of the 16 allowed global in-flight requests**.

---

## 4. Measured vs. Estimated Bottlenecks

| Bottleneck | Source | Measured / Estimated | Observed Cost | Expected Impact After Fix |
| --- | --- | --- | --- | --- |
| Single-page `events_page` re-queuing + 410 storm | `worker.py` (pre-rebuild) | **Measured** | `4,319` HTTP 410s; `1.09 s/page` avg; `~3.3 req/s` | **~4x–6x** throughput gain (already fixed on disk) |
| `worker_concurrency = 8` vs 16 allowed | `config.py:28` | **Measured** | Max 8 in-flight (`0.0%` 429 rate) | **~1.8x–2.0x** throughput gain (at 16 workers) |
| Full `job_rows` `GROUP BY` scan in `finalize_job_state()` | `job_finalization.py:105` | **Measured (code)** / **Estimated (time)** | ~9,600 scans × 10k rows (~50–150s cumulative DB CPU) | **~95% reduction** in finalization DB work |
| Address validation under-batching (`6.79` vs `10.0`) | `task_scheduler.py:162` | **Measured** | `547` batches vs `377` optimal (`+170` wasted billable calls) | **-85 s** validation stage, **-31%** billable calls |
| Inline sync DB sessions in Phase 5 services | `batch_lookup.py`, `event_pagination.py`, `address_validation.py` | **Measured (code)** | Short sync DB calls on event loop during HTTP helpers | Eliminates residual event-loop jitter under 16 workers |
| Retry & bad-day overhead (500/503/timeout/corrupt JSON) | `api_request_logs` | **Measured** | `~3.2%` of events requests, `~6.8%` of lookup requests | Unavoidable upstream bad-day floor (~3–5% overhead) |
