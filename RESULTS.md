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
- **Key Findings**: See [`DECISIONS.md`](./DECISIONS.md#11-performance--concurrency-decisions) for the rate-limit/concurrency floor analysis and architectural trade-offs.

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

## 5. Scaling Benchmarks (500-Row & 1,000-Row Workloads)

- **500-Row Benchmark (`stage1_bench_500.csv`, 491 unique shipments, 3 runs):** `128.74 s`, `114.45 s`, `121.50 s` → **mean `121.56 s` / median `121.50 s`** (`246.8 rows/min`), `490 ok / 4 not_found / 6 failed`, `0` aggregate mismatches.
- **1,000-Row Scaling (`bench_1000.csv`, 998 rows, 980 unique shipments):** **`234.82 s`** (`255.0 rows/min`), `977 ok / 9 not_found / 12 failed`, `0` aggregate mismatches.
- **20-Row E2E Smoke Run (decoupled HTTP + persistence pipeline):** **`7.54 s`**, `20/20 ok`, `0` aggregate mismatches, `0` worker errors.
- **Status of 10,000-Row / 10-Minute Target:** Not yet demonstrated in a verified 10K benchmark; see [`DECISIONS.md`](./DECISIONS.md#12-benchmark-observations--known-limitations) for the mathematical floor and remaining bottlenecks.
