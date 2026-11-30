# Bulk Shipment Enrichment Engine

Containerized full-stack application built with FastAPI, React + TypeScript + Vite, PostgreSQL 16, and the company-provided Parcelo mock API.

## Project Overview

The repository currently implements:

- **Containerized four-service stack**: `postgres`, `parcelo`, `backend`, and `frontend` orchestrated with Docker Compose.
- **Health and connectivity API**: FastAPI endpoints for backend liveness, PostgreSQL readiness, and Parcelo mock reachability, surfaced on a minimal React status page.
- **Streaming CSV parser**: Standard-library parser (`backend/app/services/csv_parser.py`) supporting UTF-8 BOM, CRLF/LF line endings, quoted fields, tracking-number normalization (`^PX[0-9]{10}$`), duplicate identification without dropping rows, and bounded-memory streaming.
- **Relational database schema**: 11 PostgreSQL tables defined with SQLAlchemy 2 ORM models and four incremental Alembic migrations (`0001`–`0004`).

## Technology Stack

- **Backend**: Python 3.12, FastAPI, Uvicorn, SQLAlchemy 2.0, Psycopg 3, Alembic, Pydantic Settings, HTTPX
- **Frontend**: React 18, TypeScript, Vite
- **Database**: PostgreSQL 16 (`postgres:16-alpine`)
- **External Vendor Mock**: `parcelo-mock:1.0` (unchanged company-provided source)
- **Containerization**: Docker & Docker Compose v2
- **Testing**: Pytest (backend), TypeScript & Vite build checks (frontend)

## Application Architecture

The backend is organized as a modular monolith under `backend/app/`:

- `app/main.py`: FastAPI application factory and CORS middleware
- `app/api/health.py`: Health-check routes (`/health`, `/health/db`, `/health/parcelo`)
- `app/core/config.py`: Environment-driven Pydantic settings
- `app/database/`: SQLAlchemy 2 engine, `SessionLocal`, `get_db`, and `Base`
- `app/models/`: SQLAlchemy ORM models (`job.py`, `enrichment.py`, `queue.py`, `operations.py`)
- `app/services/csv_parser.py`: Streaming CSV parser and normalizer
- `app/services/parcelo_client.py`: Parcelo `GET /health` reachability check

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for component diagrams, database relationships, constraints, and indexes, and [DECISIONS.md](DECISIONS.md) for architectural rationale.

## Database Structure

PostgreSQL defines 11 tables across four logical groups:

- **Job & Input Tracking**: `jobs`, `job_rows`, `job_shipments`
- **Canonical Enrichment Storage**: `shipments`, `shipment_events`, `address_validations`
- **Task Queue Schema**: `processing_tasks`, `processing_task_items`
- **Rate-Limit & Logging Schema**: `rate_limit_state`, `in_flight_reservations`, `api_request_logs`

### Alembic Migrations (`0001`–`0004`)

| Revision | File | Summary |
| --- | --- | --- |
| `0001_core_job_tables` | `0001_create_core_job_tables.py` | Creates `jobs`, `job_shipments`, `job_rows` with same-job composite FK and non-negative counter checks |
| `0002_enrichment_and_queue` | `0002_add_enrichment_and_queue_tables.py` | Adds `shipments`, `shipment_events`, `address_validations`, `processing_tasks`, `processing_task_items`, `rate_limit_state`, `api_request_logs`, and links `job_shipments` |
| `0003_concurrency_batch_limits` | `0003_enforce_global_concurrency_and_batch_limits.py` | Seeds `'global'` row in `rate_limit_state`, enforces `in_flight_count <= max_concurrency`, and enforces address batch index `< 10` |
| `0004_harden_reservations_tasks` | `0004_harden_reservations_and_task_integrity.py` | Adds `in_flight_reservations`, enforces `UNIQUE(task_id, item_index)`, requires `job_shipment_id` + single active task for `events_page`, and drops fixed-window 429 columns |

Apply or inspect migrations inside the backend container:

```bash
docker compose exec -T backend alembic upgrade head
docker compose exec -T backend alembic current
```

## Docker Compose Setup

### Prerequisites & Environment

- Docker Desktop / Docker Engine with Docker Compose v2
- Optionally copy `.env.example` to `.env` to override default credentials:

```bash
cp .env.example .env
```

### Start & Stop

```bash
docker compose up --build      # foreground
docker compose up --build -d   # detached
docker compose down            # stop stack while preserving postgres_data volume
```

### Implemented Endpoints & Service URLs

| Service | URL | Behaviour |
| --- | --- | --- |
| Frontend | http://localhost:5173 | Minimal React status page querying backend health endpoints |
| Backend API | http://localhost:8080 | FastAPI service |
| Backend Liveness | `GET http://localhost:8080/health` | Returns `{"status": "ok"}` |
| Database Readiness | `GET http://localhost:8080/health/db` | Executes `SELECT 1` against PostgreSQL |
| Parcelo Reachability | `GET http://localhost:8080/health/parcelo` | Queries `http://parcelo:4000/health` |
| Parcelo Mock | http://localhost:4000 | Company-provided mock (`serve --seed 42 --brownout`) |

## Running Tests & Verified Results

### Backend Tests (Pytest)

```bash
docker compose exec -T backend pytest -v
```

Verified result: **54 passed** (`tests/test_health.py`: 5, `tests/test_csv_parser.py`: 18, `tests/test_job_models.py`: 14, `tests/test_enrichment_schema.py`: 17), including isolated temporary-database migration upgrade/downgrade tests.

### Frontend Typecheck & Build

```bash
docker compose exec -T frontend npm run typecheck
docker compose exec -T frontend npm run build
```

Verified result: `tsc --noEmit` and `vite build` pass with zero errors.
