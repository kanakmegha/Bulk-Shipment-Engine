# Architecture & Engineering Decisions

This document records the key technical decisions for the Bulk Shipment
Enrichment Engine, distinguishing what is **implemented in Phase 1** from what
is **planned for future phases**.

## 1. Why PostgreSQL Was Selected

- **Implemented (Phase 1)**: PostgreSQL 16 (`postgres:16-alpine`) is provisioned
  with a named Docker volume (`postgres_data`), health checks (`pg_isready`),
  SQLAlchemy 2.0, and Alembic migration scaffolding.
- **Rationale**: PostgreSQL provides ACID transactions, durable storage across
  container restarts, strong indexing, and row-level locking
  (`SELECT ... FOR UPDATE SKIP LOCKED`), which will be essential for reliable
  state tracking and crash recovery in later phases.

## 2. Why FastAPI Was Selected

- **Implemented (Phase 1)**: FastAPI serves the health endpoints (`/health`,
  `/health/db`, `/health/parcelo`) with Pydantic-based configuration
  (`pydantic-settings`) and clean dependency injection for database sessions.
- **Rationale**: FastAPI offers low memory overhead (important for keeping
  backend RSS under 256 MB during the 10,000-row workload), first-class async
  I/O (`httpx`) for outbound Parcelo API calls, automatic OpenAPI documentation,
  and straightforward Pytest integration via `TestClient`.

## 3. Why the Initial Queue Will Be Database-Backed (Planned)

- **Status**: _Planned for future phases (not implemented in Phase 1)._
- **Rationale**: Using PostgreSQL as the job/task queue (via
  `FOR UPDATE SKIP LOCKED` and lease/heartbeat columns) keeps job state,
  shipment rows, and retry state in a single transactional store. This avoids
  dual-write consistency bugs between a database and an external broker and
  simplifies crash recovery when the backend container is killed mid-job.

## 4. Why Redis Is Not Introduced in Phase 1

- **Implemented (Phase 1)**: No Redis container or client dependency is
  included.
- **Rationale**: The entire Compose stack must stay under 1.5 GB RAM. Adding
  Redis in Phase 1 would introduce operational and memory overhead without a
  demonstrated bottleneck. PostgreSQL can handle both durable state and
  rate-limited work coordination for the 10,000-row workload; Redis would only
  be reconsidered if profiling in later phases reveals a concrete need.

## 5. Why a Modular Monolith Was Selected

- **Status**: _Planned architecture for the backend (to be implemented
  progressively in future phases)._
- **Decision**: Build the application as a modular monolith rather than
  splitting it into multiple microservices.

### Rationale

The application has several distinct responsibilities, including CSV processing,
job management, shipment lookup, tracking history retrieval, address validation,
task scheduling and result generation.

Although these responsibilities are logically separate, they do not need to run
as independent services for this assignment.

A modular monolith allows us to organize the backend into clearly separated
modules while keeping them within a single FastAPI application and deployment
unit.

### Why This Approach?

1. **Simpler deployment:** Only one backend service needs to be built, deployed
   and monitored.
2. **Lower infrastructure overhead:** We avoid additional containers and
   inter-service communication.
3. **Easier debugging:** Related operations can be traced within one
   application.
4. **Database consistency:** Modules can use the same PostgreSQL database and
   transactions.
5. **Clear separation of responsibilities:** Each module has a defined purpose,
   making the code easier to test and maintain.
6. **Faster development:** This approach reduces architectural complexity within
   the assignment's time constraints.

### Trade-offs

A modular monolith is simpler to operate but does not provide independent
deployment or scaling of individual modules. If the application grows
substantially, heavily loaded components could eventually be extracted into
separate services.

For the current workload of 10,000 shipment records, the benefits of a modular
monolith outweigh the additional complexity of microservices.

---
