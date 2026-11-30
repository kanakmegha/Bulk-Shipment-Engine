# Bulk Shipment Enrichment Engine

Phase 1 foundation for a containerized bulk shipment enrichment system built with FastAPI, React + TypeScript + Vite, PostgreSQL, and the company-provided Parcelo mock API.

## Technology Stack

- **Backend**: Python 3.12, FastAPI, Uvicorn, SQLAlchemy 2.0, Psycopg 3, Alembic, Pydantic Settings, HTTPX
- **Frontend**: React 18, TypeScript, Vite
- **Database**: PostgreSQL 16 (`postgres:16-alpine`)
- **External Vendor Mock**: `parcelo-mock:1.0` (unchanged company-provided source)
- **Containerization**: Docker & Docker Compose v2
- **Testing**: Pytest (backend), TypeScript & Vite build checks (frontend)

## Prerequisites

- Docker Desktop / Docker Engine with Docker Compose v2
- (Optional for local non-Docker runs) Python 3.11+ and Node.js 20+

## Environment Setup

Copy the example environment file before customizing credentials:

```bash
cp .env.example .env
```

All services work out of the box with Docker Compose defaults if `.env` is not present, while allowing full configuration via `.env` or shell environment variables.

## Start the Application

```bash
docker compose up --build
```

To run in detached mode:

```bash
docker compose up --build -d
```

To stop the stack (preserving PostgreSQL data):

```bash
docker compose down
```

## Service URLs

| Service | URL | Notes |
| --- | --- | --- |
| Frontend | http://localhost:5173 | Phase 1 connectivity status page |
| Backend API | http://localhost:8080 | FastAPI service |
| Backend Health | http://localhost:8080/health | Returns `{"status": "ok"}` |
| Backend DB Health | http://localhost:8080/health/db | Executes `SELECT 1` against PostgreSQL |
| Backend Parcelo Health | http://localhost:8080/health/parcelo | Checks `http://parcelo:4000/health` |
| Parcelo Mock | http://localhost:4000 | Company-provided mock (`serve --seed 42 --brownout`) |

## Running Tests

### Backend Tests (Pytest)

Run inside the backend container:

```bash
docker compose exec backend pytest -v
```

### Frontend Typecheck & Build

Run inside the frontend container:

```bash
docker compose exec frontend npm run typecheck
docker compose exec frontend npm run build
```

### Database Migrations (Alembic)

Alembic is configured in `backend/alembic/` and reads `DATABASE_URL` from the environment. No domain tables are created in Phase 1.

```bash
docker compose exec backend alembic current
```
