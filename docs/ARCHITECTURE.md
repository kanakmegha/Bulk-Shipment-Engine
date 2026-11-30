# System Architecture (Phase 1 Foundation)

## Overview

Phase 1 establishes the four-service containerized foundation for the Bulk Shipment Enrichment Engine:

1. **Frontend** (`frontend`, port `5173`): Minimal React + TypeScript + Vite app that queries the backend health endpoints to display live system connectivity.
2. **Backend** (`backend`, port `8080`): FastAPI service with SQLAlchemy 2.0, Alembic migration setup, and environment-driven configuration.
3. **PostgreSQL** (`postgres`, internal port `5432`): Persistent relational database backed by a named Docker volume (`postgres_data`).
4. **Parcelo Mock** (`parcelo`, port `4000`): Unchanged company-provided mock API running `serve --seed 42 --brownout`.

## Architecture Diagram

```mermaid
flowchart LR
    Browser["Browser (localhost:5173)"] --> Frontend["Frontend\nReact + Vite\n:5173"]
    Browser -->|"HTTP GET /health,\n/health/db, /health/parcelo"| Backend["Backend\nFastAPI + SQLAlchemy\n:8080"]
    Backend -->|"TCP :5432\n(hostname: postgres)"| Postgres[("PostgreSQL 16\nVolume: postgres_data")]
    Backend -->|"HTTP GET /health\n(hostname: parcelo:4000)"| Parcelo["Parcelo Mock\nparcelo-mock:1.0\n:4000"]
```

## Service Communication

- **Frontend -> Backend**: The browser loads the Vite app from `http://localhost:5173` and sends CORS-enabled HTTP requests to `http://localhost:8080` (`VITE_API_BASE_URL`) for `/health`, `/health/db`, and `/health/parcelo`.
- **Backend -> PostgreSQL**: Inside the Docker Compose network, the backend connects to PostgreSQL using the Compose service hostname `postgres` (`postgresql+psycopg://...@postgres:5432/...`). Compose `depends_on` with `condition: service_healthy` ensures PostgreSQL passes `pg_isready` before the backend starts.
- **Backend -> Parcelo Mock**: Inside the Docker Compose network, the backend reaches Parcelo at `http://parcelo:4000`. In Phase 1, it only queries `GET /health` and never calls `/__stats` or `/__reset`.
