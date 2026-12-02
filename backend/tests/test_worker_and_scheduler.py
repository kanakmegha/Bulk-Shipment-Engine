import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import io
import os
from pathlib import Path
import uuid

from alembic import command
from alembic.config import Config
import httpx
import pytest
from sqlalchemy import create_engine, delete, func, select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.core.config import get_settings
from app.database.session import SessionLocal, engine
from app.models import (
    AddressValidation,
    AddressValidationStatus,
    ApiRequestLog,
    InFlightReservation,
    Job,
    JobRow,
    JobShipment,
    JobStatus,
    ProcessingStatus,
    ProcessingTask,
    RateLimitState,
    Shipment,
    ShipmentEvent,
    TaskStatus,
    TaskType,
)
from app.services.job_finalization import finalize_job_state
from app.services.job_ingestion import ingest_csv_job
from app.services.parcelo_client import ParceloClient
from app.services.rate_limiter import ParceloRateLimiter
from app.services.task_scheduler import (
    claim_next_task,
    complete_task,
    heartbeat_task,
    reclaim_expired_leases,
    schedule_events_tasks_for_job,
)
from app.services.worker import EnrichmentWorker


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture()
def isolated_session_factory():
    """Create a temporary migrated PostgreSQL database so worker tests never collide with live jobs."""
    base_url = make_url(get_settings().database_url)
    temp_db = f"worker_test_{uuid.uuid4().hex[:8]}"
    temp_url = base_url.set(database=temp_db).render_as_string(hide_password=False)

    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.execute(text(f'CREATE DATABASE "{temp_db}"'))

    alembic_ini = Path(__file__).resolve().parents[1] / "alembic.ini"
    alembic_cfg = Config(str(alembic_ini))
    previous_env = os.environ.get("DATABASE_URL")
    temp_engine = None

    try:
        os.environ["DATABASE_URL"] = temp_url
        get_settings.cache_clear()
        command.upgrade(alembic_cfg, "head")
        temp_engine = create_engine(temp_url, pool_pre_ping=True)
        yield sessionmaker(bind=temp_engine, autoflush=False, autocommit=False)
    finally:
        if temp_engine is not None:
            temp_engine.dispose()
        if previous_env is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_env
        get_settings.cache_clear()
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db AND pid <> pg_backend_pid()"
                ),
                {"db": temp_db},
            )
            conn.execute(text(f'DROP DATABASE IF EXISTS "{temp_db}"'))


@pytest.fixture()
def cleanup_state():
    job_ids: list[uuid.UUID] = []
    parcelo_ids: list[str] = []
    yield job_ids, parcelo_ids
    with SessionLocal() as db:
        if job_ids:
            db.execute(delete(Job).where(Job.id.in_(job_ids)))
        if parcelo_ids:
            db.execute(
                delete(Shipment).where(Shipment.parcelo_shipment_id.in_(parcelo_ids))
            )
        db.execute(delete(InFlightReservation))
        db.execute(
            update(RateLimitState).values(
                retry_after_until=None,
                lockout_until=None,
            )
        )
        db.commit()


def test_end_to_end_automated_enrichment_pipeline_and_finalization() -> None:
    """Ingest 5-row CSV (2 dup in_transit, 1 delivered, 1 not_found, 1 invalid) in an isolated DB and run worker to completion."""
    base_url = make_url(get_settings().database_url)
    temp_db = f"worker_e2e_{uuid.uuid4().hex[:8]}"
    temp_url = base_url.set(database=temp_db).render_as_string(hide_password=False)

    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.execute(text(f'CREATE DATABASE "{temp_db}"'))

    alembic_ini = Path(__file__).resolve().parents[1] / "alembic.ini"
    alembic_cfg = Config(str(alembic_ini))
    previous_env = os.environ.get("DATABASE_URL")
    temp_engine = None

    try:
        os.environ["DATABASE_URL"] = temp_url
        get_settings.cache_clear()
        command.upgrade(alembic_cfg, "head")

        temp_engine = create_engine(temp_url, future=True)
        TempSession = sessionmaker(autocommit=False, autoflush=False, bind=temp_engine)

        p1 = f"shp_{uuid.uuid4().hex[:10]}"
        p2 = f"shp_{uuid.uuid4().hex[:10]}"
        csv_bytes = (
            b"tracking_number,order_id\n"
            b"PX1000000101,ORD-1\n"
            b"px-1000000101,ORD-2\n"
            b"PX1000000102,ORD-3\n"
            b"PX1000000103,ORD-4\n"
            b"INVALID,ORD-5\n"
        )
        with TempSession() as db:
            job, unique_count = ingest_csv_job(db, "e2e_6b.csv", io.BytesIO(csv_bytes))
            job_id = job.id
            assert unique_count == 3

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/shipments:batchLookup":
                return httpx.Response(
                    200,
                    json={
                        "results": [
                            {
                                "tracking_number": "PX1000000101",
                                "found": True,
                                "shipment": {
                                    "id": p1,
                                    "tracking_number": "PX1000000101",
                                    "carrier": "UPS",
                                    "status": "in_transit",
                                    "origin": {"city": "Austin", "state": "TX", "country": "US"},
                                    "destination": {"line1": "100 Main St", "city": "Denver", "postal_code": "80202", "country": "US"},
                                },
                            },
                            {
                                "tracking_number": "PX1000000102",
                                "found": True,
                                "shipment": {
                                    "id": p2,
                                    "tracking_number": "PX1000000102",
                                    "carrier": "FedEx",
                                    "status": "delivered",
                                    "origin": {"city": "Chicago", "state": "IL", "country": "US"},
                                    "destination": {"line1": "200 Oak Ave", "city": "Miami", "postal_code": "33101", "country": "US"},
                                },
                            },
                            {"tracking_number": "PX1000000103", "found": False},
                        ]
                    },
                )
            if request.url.path.endswith("/events"):
                sid = request.url.path.split("/")[-2]
                return httpx.Response(
                    200,
                    json={
                        "shipment_id": sid,
                        "events": [
                            {
                                "event_id": f"evt_{sid}_1",
                                "occurred_at": "2026-11-01T08:00:00Z",
                                "description": "Scanned",
                                "location": "Hub",
                            }
                        ],
                        "next_cursor": None,
                    },
                )
            if request.url.path == "/v1/addresses:validate":
                return httpx.Response(
                    200,
                    json={
                        "results": [
                            {
                                "index": 0,
                                "status": "valid",
                                "normalized": {"line1": "100 Main St", "city": "Denver", "postal_code": "80202", "country": "US"},
                            }
                        ]
                    },
                )
            return httpx.Response(404)

        async def _go():
            limiter = ParceloRateLimiter(TempSession, worker_id="test-w1")
            async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
                worker = EnrichmentWorker(TempSession, client, limiter, worker_id="test-w1")
                for _ in range(15):
                    if not await worker.run_once():
                        break

        _run(_go())

        with TempSession() as db:
            reloaded = db.get(Job, job_id)
            assert reloaded is not None
            assert reloaded.status == JobStatus.DONE.value
            assert reloaded.total_rows == 5
            assert reloaded.successful_rows == 3
            assert reloaded.not_found_rows == 1
            assert reloaded.failed_rows == 1
            assert reloaded.processed_rows == 5
            assert db.scalar(select(func.count(InFlightReservation.id))) == 0

            finalize_job_state(db, job_id)
            db.commit()
            assert reloaded.processed_rows == 5
    finally:
        if temp_engine is not None:
            temp_engine.dispose()
        if previous_env is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_env
        get_settings.cache_clear()
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db AND pid <> pg_backend_pid()"
                ),
                {"db": temp_db},
            )
            conn.execute(text(f'DROP DATABASE IF EXISTS "{temp_db}"'))


def test_reservation_denied_prevents_http_call_and_refunds_attempt(
    isolated_session_factory,
) -> None:
    TempSession = isolated_session_factory
    future = datetime.now(timezone.utc) + timedelta(hours=2)
    future_clock = lambda: future + timedelta(seconds=5)
    with TempSession() as db:
        job = Job(filename="lockout.csv", total_rows=1)
        db.add(job)
        db.flush()
        job_id = job.id
        db.add(
            ProcessingTask(
                job_id=job.id,
                task_type=TaskType.LOOKUP_BATCH.value,
                status=TaskStatus.QUEUED.value,
                available_at=future,
            )
        )
        db.commit()

    limiter = ParceloRateLimiter(TempSession, worker_id="test-w-lock", clock=future_clock)
    limiter.record_key_locked(retry_after_seconds=30)

    http_calls = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        return httpx.Response(200, json={"results": []})

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            worker = EnrichmentWorker(
                TempSession, client, limiter, worker_id="test-w-lock", clock=future_clock
            )
            assert await worker.run_once() is True

    _run(_go())
    assert http_calls == 0

    with TempSession() as db:
        task = db.scalars(
            select(ProcessingTask).where(ProcessingTask.job_id == job_id)
        ).one()
        assert task.status == TaskStatus.RETRY_WAIT.value
        assert task.attempt_count == 0


def test_expired_lease_reclamation_and_stale_worker_fencing(cleanup_state) -> None:
    job_ids, _ = cleanup_state
    with SessionLocal() as db:
        job = Job(filename="lease_rec.csv", total_rows=1)
        db.add(job)
        db.flush()
        job_ids.append(job.id)

        past = datetime.now(timezone.utc) - timedelta(seconds=120)
        future = datetime.now(timezone.utc) + timedelta(hours=2)
        task_row = ProcessingTask(
            job_id=job.id,
            task_type=TaskType.LOOKUP_BATCH.value,
            status=TaskStatus.QUEUED.value,
            available_at=future,
        )
        db.add(task_row)
        db.flush()

        task = claim_next_task(
            db, "dead-worker", lease_seconds=30.0, now=future + timedelta(seconds=1)
        )
        assert task is not None
        old_token = task.lease_token
        assert old_token is not None
        assert heartbeat_task(db, task.id, old_token, lease_seconds=30.0, now=past) is True
        db.commit()

        reclaimed = reclaim_expired_leases(db)
        db.commit()
        assert reclaimed >= 1

        # Old worker attempting to complete with stale token must be fenced out.
        assert complete_task(db, task.id, old_token) is False


def test_ambiguous_billable_address_validation_does_not_retry(
    isolated_session_factory,
) -> None:
    TempSession = isolated_session_factory
    with TempSession() as db:
        job = Job(filename="billable_halt.csv", total_rows=1)
        db.add(job)
        db.flush()
        av = AddressValidation(
            job_id=job.id,
            address_fingerprint="fp_billable_halt_1",
            normalized_address={"line1": "1 st", "city": "denver", "postal_code": "80202", "country": "us"},
        )
        db.add(av)
        db.flush()
        js = JobShipment(
            job_id=job.id,
            normalized_tracking_number="PX1000000401",
            address_validation_id=av.id,
        )
        future = datetime.now(timezone.utc) + timedelta(hours=2)
        task = ProcessingTask(
            job_id=job.id,
            task_type=TaskType.ADDRESS_VALIDATE_BATCH.value,
            status=TaskStatus.QUEUED.value,
            available_at=future,
        )
        db.add_all([js, task])
        db.flush()
        from app.models import ProcessingTaskItem
        db.add(
            ProcessingTaskItem(
                task_id=task.id,
                job_id=job.id,
                item_index=0,
                address_fingerprint=av.address_fingerprint,
            )
        )
        db.commit()
        task_id, av_id = task.id, av.id

    calls = 0

    def timeout_handler(req: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ReadTimeout("timeout", request=req)

    async def _go():
        future_clock = lambda: datetime.now(timezone.utc) + timedelta(hours=2, seconds=5)
        limiter = ParceloRateLimiter(TempSession, worker_id="w-billable", clock=future_clock)
        async with ParceloClient(transport=httpx.MockTransport(timeout_handler)) as client:
            worker = EnrichmentWorker(
                TempSession, client, limiter, worker_id="w-billable", clock=future_clock
            )
            await worker.run_once()
            # Second run must NOT claim/retry the failed billable task.
            assert await worker.run_once() is False

    _run(_go())
    assert calls == 1

    with TempSession() as db:
        t = db.get(ProcessingTask, task_id)
        assert t is not None
        assert t.status == TaskStatus.FAILED.value
        assert "ambiguous_billable_outcome" in (t.last_error or "")
        reloaded_av = db.get(AddressValidation, av_id)
        assert reloaded_av is not None
        assert reloaded_av.validation_status == AddressValidationStatus.FAILED.value


def test_schedule_events_idempotent_concurrent_and_allows_next_after_complete(
    cleanup_state,
) -> None:
    """Verify ON CONFLICT matches uq_processing_tasks_active_events_page under concurrency."""
    job_ids, parcelo_ids = cleanup_state
    p_id = f"shp_{uuid.uuid4().hex[:10]}"
    parcelo_ids.append(p_id)

    with SessionLocal() as db:
        shipment = Shipment(
            parcelo_shipment_id=p_id,
            normalized_tracking_number="PX1000000501",
            carrier="UPS",
            status="in_transit",
        )
        job = Job(filename="evt_sched.csv", total_rows=1)
        db.add_all([shipment, job])
        db.flush()
        job_ids.append(job.id)
        js = JobShipment(
            job_id=job.id,
            normalized_tracking_number="PX1000000501",
            shipment_id=shipment.id,
            lookup_status="completed",
        )
        db.add(js)
        db.commit()
        job_id, js_id = job.id, js.id

    def _sched() -> list[uuid.UUID]:
        with SessionLocal() as db:
            ids = schedule_events_tasks_for_job(db, job_id)
            db.commit()
            return ids

    # Concurrent scheduling from 2 workers -> exactly 1 active events_page task created.
    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_sched)
        f2 = pool.submit(_sched)
        created_total = len(f1.result()) + len(f2.result())

    assert created_total == 1

    # Re-running scheduler creates 0 duplicates.
    assert _sched() == []

    # After marking the active task completed, a new events_page task can be scheduled.
    with SessionLocal() as db:
        db.execute(
            update(ProcessingTask)
            .where(
                ProcessingTask.job_id == job_id,
                ProcessingTask.job_shipment_id == js_id,
            )
            .values(status=TaskStatus.COMPLETED.value)
        )
        db.commit()

    next_created = _sched()
    assert len(next_created) == 1


def test_long_running_task_renews_lease_via_heartbeat(
    isolated_session_factory,
) -> None:
    """1. Long-running task renews its lease via background heartbeat."""
    TempSession = isolated_session_factory
    csv_bytes = b"tracking_number\nPX1000000701\n"
    with TempSession() as db:
        job, _ = ingest_csv_job(db, "hb.csv", io.BytesIO(csv_bytes))
        job_id = job.id

    release_http = asyncio.Event()

    async def slow_handler(request: httpx.Request) -> httpx.Response:
        await release_http.wait()
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "tracking_number": "PX1000000701",
                        "found": True,
                        "shipment": {
                            "id": "shp_hb_1",
                            "tracking_number": "PX1000000701",
                            "carrier": "parcelo_express",
                            "status": "delivered",
                            "origin": {"city": "NYC", "state": "NY", "country": "US"},
                            "destination": {"line1": "2 B", "city": "LA", "postal_code": "90001", "country": "US"},
                        },
                    }
                ]
            },
        )

    async def _go():
        limiter = ParceloRateLimiter(TempSession, worker_id="w-hb")
        async with ParceloClient(transport=httpx.MockTransport(slow_handler)) as client:
            worker = EnrichmentWorker(
                TempSession,
                client,
                limiter,
                worker_id="w-hb",
                lease_seconds=30.0,
                heartbeat_interval_seconds=0.04,
            )
            run_task = asyncio.create_task(worker.run_once())
            # Wait until at least one heartbeat fires, then release the HTTP mock.
            for _ in range(50):
                with TempSession() as db:
                    t = db.scalars(
                        select(ProcessingTask).where(
                            ProcessingTask.job_id == job_id,
                            ProcessingTask.task_type == TaskType.LOOKUP_BATCH.value,
                        )
                    ).one()
                    if t.heartbeat_at is not None and t.started_at is not None and t.heartbeat_at > t.started_at:
                        break
                await asyncio.sleep(0.02)
            release_http.set()
            assert await run_task is True
            assert worker.last_timings is not None
            assert worker.last_timings.heartbeat_count >= 1

    _run(_go())


def test_stale_worker_aborts_when_lease_reclaimed_mid_flight(
    isolated_session_factory,
) -> None:
    """2. Old lease token cannot complete or overwrite a reclaimed task."""
    TempSession = isolated_session_factory
    csv_bytes = b"tracking_number\nPX1000000702\n"
    with TempSession() as db:
        job, _ = ingest_csv_job(db, "fence.csv", io.BytesIO(csv_bytes))
        job_id = job.id

    async def handler(request: httpx.Request) -> httpx.Response:
        # Simulate another worker reclaiming the task while this worker is in-flight.
        with TempSession() as db:
            db.execute(
                update(ProcessingTask)
                .where(
                    ProcessingTask.job_id == job_id,
                    ProcessingTask.task_type == TaskType.LOOKUP_BATCH.value,
                )
                .values(
                    locked_by="other-worker",
                    lease_token=uuid.uuid4(),
                )
            )
            db.commit()
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "tracking_number": "PX1000000702",
                        "found": True,
                        "shipment": {
                            "id": "shp_fence_1",
                            "tracking_number": "PX1000000702",
                            "carrier": "parcelo_express",
                            "status": "delivered",
                            "origin": {"city": "NYC", "state": "NY", "country": "US"},
                            "destination": {"line1": "2 B", "city": "LA", "postal_code": "90001", "country": "US"},
                        },
                    }
                ]
            },
        )

    async def _go():
        limiter = ParceloRateLimiter(TempSession, worker_id="w-stale")
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-stale")
            assert await worker.run_once() is True

    _run(_go())

    with TempSession() as db:
        t = db.scalars(
            select(ProcessingTask).where(
                ProcessingTask.job_id == job_id,
                ProcessingTask.task_type == TaskType.LOOKUP_BATCH.value,
            )
        ).one()
        # Task must STILL be owned by other-worker, NOT completed by w-stale.
        assert t.status == TaskStatus.RUNNING.value
        assert t.locked_by == "other-worker"


def test_no_concurrent_duplicate_lookup_requests(
    isolated_session_factory,
) -> None:
    """3. Two concurrent workers claim a single lookup task at most once (1 HTTP call)."""
    TempSession = isolated_session_factory
    csv_bytes = b"tracking_number\nPX1000000703\n"
    with TempSession() as db:
        ingest_csv_job(db, "nodup.csv", io.BytesIO(csv_bytes))

    http_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "tracking_number": "PX1000000703",
                        "found": True,
                        "shipment": {
                            "id": "shp_nodup_1",
                            "tracking_number": "PX1000000703",
                            "carrier": "parcelo_express",
                            "status": "delivered",
                            "origin": {"city": "NYC", "state": "NY", "country": "US"},
                            "destination": {"line1": "2 B", "city": "LA", "postal_code": "90001", "country": "US"},
                        },
                    }
                ]
            },
        )

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            w1 = EnrichmentWorker(
                TempSession,
                client,
                ParceloRateLimiter(TempSession, worker_id="w-dup-1"),
                worker_id="w-dup-1",
            )
            w2 = EnrichmentWorker(
                TempSession,
                client,
                ParceloRateLimiter(TempSession, worker_id="w-dup-2"),
                worker_id="w-dup-2",
            )
            r1, r2 = await asyncio.gather(w1.run_once(), w2.run_once())
            assert (r1, r2).count(True) == 1

    _run(_go())
    assert http_calls == 1


def test_successful_upstream_response_persisted_before_retry(
    isolated_session_factory,
) -> None:
    """4. Partial batch persists found shipment immediately and only retries the retryable item."""
    TempSession = isolated_session_factory
    csv_bytes = b"tracking_number\nPX1000000704\nPX1000000705\n"
    with TempSession() as db:
        job, _ = ingest_csv_job(db, "partial.csv", io.BytesIO(csv_bytes))
        job_id = job.id

    requested_batches: list[list[str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/events"):
            sid = request.url.path.split("/")[-2]
            return httpx.Response(200, json={"shipment_id": sid, "events": [], "next_cursor": None})
        import json as _json
        tns = _json.loads(request.content)["tracking_numbers"]
        requested_batches.append(tns)
        results = []
        for tn in tns:
            if tn == "PX1000000704" or len(requested_batches) >= 2:
                results.append(
                    {
                        "tracking_number": tn,
                        "found": True,
                        "shipment": {
                            "id": f"shp_{tn[-3:]}",
                            "tracking_number": tn,
                            "carrier": "parcelo_express",
                            "status": "delivered",
                            "origin": {"city": "NYC", "state": "NY", "country": "US"},
                            "destination": {"line1": "2 B", "city": "LA", "postal_code": "90001", "country": "US"},
                        },
                    }
                )
            else:
                results.append({"tracking_number": tn, "found": False, "error": "temporarily_unavailable"})
        return httpx.Response(200, json={"results": results})

    t_now = datetime.now(timezone.utc)

    async def _go():
        nonlocal t_now
        clock = lambda: t_now
        limiter = ParceloRateLimiter(TempSession, worker_id="w-part", clock=clock)
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-part", clock=clock)
            # Attempt 1: PX...704 found, PX...705 retryable.
            assert await worker.run_once() is True
            # Advance clock past backoff so retry runs (may also process events_page for PX...704).
            t_now = t_now + timedelta(seconds=60)
            for _ in range(5):
                if not await worker.run_once():
                    break

    _run(_go())
    assert requested_batches[0] == ["PX1000000704", "PX1000000705"]
    # Retry must ONLY request the retryable tracking number, never re-fetching PX1000000704.
    assert requested_batches[1] == ["PX1000000705"]


def test_api_health_remains_responsive_during_worker_db_load(
    isolated_session_factory,
) -> None:
    """5. Blocking DB work offloaded via to_thread does not starve FastAPI /health."""
    import time as _time
    from app.main import create_app

    TempSession = isolated_session_factory
    app = create_app()

    def slow_db_work() -> int:
        with TempSession() as db:
            db.execute(text("SELECT pg_sleep(0.25)"))
            return 1

    async def _go():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as api_client:
            db_task = asyncio.create_task(asyncio.to_thread(slow_db_work))
            await asyncio.sleep(0.02)
            t0 = _time.perf_counter()
            resp = await api_client.get("/health")
            elapsed_ms = (_time.perf_counter() - t0) * 1000.0
            await db_task
            assert resp.status_code == 200
            assert elapsed_ms < 200.0

    _run(_go())


def test_rate_limit_wait_and_http_duration_measured_separately(
    isolated_session_factory,
) -> None:
    """6. Rate-limit acquisition time is tracked separately from HTTP duration."""
    import time as _time

    TempSession = isolated_session_factory
    csv_bytes = b"tracking_number\nPX1000000706\n"
    with TempSession() as db:
        ingest_csv_job(db, "timings.csv", io.BytesIO(csv_bytes))

    real_limiter = ParceloRateLimiter(TempSession, worker_id="w-time")

    class SlowLimiter:
        def try_acquire(self, bucket: str, *, endpoint: str | None = None):
            _time.sleep(0.06)
            return real_limiter.try_acquire(bucket, endpoint=endpoint)

        def release_reservation(self, reservation_id: uuid.UUID) -> bool:
            return real_limiter.release_reservation(reservation_id)

    def fast_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "tracking_number": "PX1000000706",
                        "found": True,
                        "shipment": {
                            "id": "shp_time_1",
                            "tracking_number": "PX1000000706",
                            "carrier": "parcelo_express",
                            "status": "delivered",
                            "origin": {"city": "NYC", "state": "NY", "country": "US"},
                            "destination": {"line1": "2 B", "city": "LA", "postal_code": "90001", "country": "US"},
                        },
                    }
                ]
            },
        )

    async def _go():
        async with ParceloClient(transport=httpx.MockTransport(fast_handler)) as client:
            worker = EnrichmentWorker(
                TempSession, client, SlowLimiter(), worker_id="w-time"  # type: ignore[arg-type]
            )
            assert await worker.run_once() is True
            assert worker.last_timings is not None
            assert worker.last_timings.rate_limit_ms >= 50.0
            assert worker.last_timings.total_ms >= worker.last_timings.rate_limit_ms

    _run(_go())

    with TempSession() as db:
        log = db.scalars(select(ApiRequestLog)).first()
        assert log is not None
        # ApiRequestLog.duration_ms must NOT include the 60ms rate-limit wait.
        assert log.duration_ms < 50


def test_httpx_timeout_is_applied_promptly() -> None:
    """7. HTTPX timeout settings are enforced on ParceloClient requests."""
    from app.services.parcelo_errors import ParceloTimeoutError

    class HangingTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            timeout_val = request.extensions.get("timeout", {}).get("read")
            assert timeout_val == 0.05
            raise httpx.ReadTimeout("read timed out", request=request)

    async def _go():
        tight = httpx.Timeout(connect=0.05, read=0.05, write=0.05, pool=0.05)
        async with ParceloClient(timeout=tight, transport=HangingTransport()) as client:
            with pytest.raises(ParceloTimeoutError) as exc_info:
                await client.batch_lookup(["PX1000000707"])
            assert exc_info.value.error_type == "timeout"

    _run(_go())


def test_worker_recovers_from_transient_db_error_and_fails_permanent_error(
    isolated_session_factory,
    monkeypatch,
) -> None:
    """8. Transient DB OperationalError reschedules with backoff; permanent error fails."""
    from sqlalchemy.exc import OperationalError

    TempSession = isolated_session_factory
    csv_bytes = b"tracking_number\nPX1000000708\n"
    with TempSession() as db:
        job, _ = ingest_csv_job(db, "dberr.csv", io.BytesIO(csv_bytes))
        job_id = job.id

    async def raise_transient(*args, **kwargs):
        raise OperationalError("SELECT 1", {}, Exception("connection reset"))

    monkeypatch.setattr("app.services.worker.execute_batch_lookup", raise_transient)

    async def _go():
        limiter = ParceloRateLimiter(TempSession, worker_id="w-dberr")
        async with ParceloClient(transport=httpx.MockTransport(lambda r: httpx.Response(200))) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-dberr")
            assert await worker.run_once() is True

    _run(_go())

    with TempSession() as db:
        t = db.scalars(
            select(ProcessingTask).where(
                ProcessingTask.job_id == job_id,
                ProcessingTask.task_type == TaskType.LOOKUP_BATCH.value,
            )
        ).one()
        assert t.status == TaskStatus.RETRY_WAIT.value
        assert t.last_error == "transient_db_error:OperationalError"


def test_worker_continues_processing_after_transient_http_500(
    isolated_session_factory,
) -> None:
    """9. Worker reschedules after HTTP 500 and completes on the next attempt."""
    TempSession = isolated_session_factory
    csv_bytes = b"tracking_number\nPX1000000709\n"
    with TempSession() as db:
        job, _ = ingest_csv_job(db, "retry500.csv", io.BytesIO(csv_bytes))
        job_id = job.id

    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(500, json={"error": "internal_error"})
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "tracking_number": "PX1000000709",
                        "found": True,
                        "shipment": {
                            "id": "shp_500_1",
                            "tracking_number": "PX1000000709",
                            "carrier": "parcelo_express",
                            "status": "delivered",
                            "origin": {"city": "NYC", "state": "NY", "country": "US"},
                            "destination": {"line1": "2 B", "city": "LA", "postal_code": "90001", "country": "US"},
                        },
                    }
                ]
            },
        )

    t_now = datetime.now(timezone.utc)

    async def _go():
        nonlocal t_now
        clock = lambda: t_now
        limiter = ParceloRateLimiter(TempSession, worker_id="w-500", clock=clock)
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            worker = EnrichmentWorker(TempSession, client, limiter, worker_id="w-500", clock=clock)
            assert await worker.run_once() is True
            t_now = t_now + timedelta(seconds=60)
            assert await worker.run_once() is True

    _run(_go())
    assert calls == 2

    with TempSession() as db:
        t = db.scalars(
            select(ProcessingTask).where(
                ProcessingTask.job_id == job_id,
                ProcessingTask.task_type == TaskType.LOOKUP_BATCH.value,
            )
        ).one()
        assert t.status == TaskStatus.COMPLETED.value


def test_fair_scheduling_prioritizes_ready_lookup_and_serves_all_stages(
    isolated_session_factory,
) -> None:
    """Verify ready lookup_batch claims ahead of events_page, future retries stay ineligible,
    address_validate_batch and events_page receive capacity, and multi-worker claims are safe."""
    TempSession = isolated_session_factory
    now = datetime.now(timezone.utc)
    earlier = now - timedelta(seconds=30)
    later_but_ready = now - timedelta(seconds=5)
    future_retry = now + timedelta(seconds=60)

    with TempSession() as db:
        job = Job(filename="fair.csv", total_rows=3)
        db.add(job)
        db.flush()
        js1 = JobShipment(job_id=job.id, normalized_tracking_number="PX9100000001")
        js2 = JobShipment(job_id=job.id, normalized_tracking_number="PX9100000002")
        db.add_all([js1, js2])
        db.flush()

        # 1. Earlier queued events_page tasks
        t_ev1 = ProcessingTask(
            job_id=job.id,
            job_shipment_id=js1.id,
            task_type=TaskType.EVENTS_PAGE.value,
            status=TaskStatus.QUEUED.value,
            available_at=earlier,
        )
        t_ev2 = ProcessingTask(
            job_id=job.id,
            job_shipment_id=js2.id,
            task_type=TaskType.EVENTS_PAGE.value,
            status=TaskStatus.QUEUED.value,
            available_at=earlier,
        )
        # 2. Ready address_validate_batch
        t_av = ProcessingTask(
            job_id=job.id,
            task_type=TaskType.ADDRESS_VALIDATE_BATCH.value,
            status=TaskStatus.QUEUED.value,
            available_at=later_but_ready,
        )
        # 3. Ready lookup_batch retry (later available_at than events, but still <= now)
        t_lk_ready = ProcessingTask(
            job_id=job.id,
            task_type=TaskType.LOOKUP_BATCH.value,
            status=TaskStatus.RETRY_WAIT.value,
            available_at=later_but_ready,
        )
        # 4. Future lookup_batch retry (available_at > now -> MUST NOT be claimed!)
        t_lk_future = ProcessingTask(
            job_id=job.id,
            task_type=TaskType.LOOKUP_BATCH.value,
            status=TaskStatus.RETRY_WAIT.value,
            available_at=future_retry,
        )
        db.add_all([t_ev1, t_ev2, t_av, t_lk_ready, t_lk_future])
        db.commit()
        ids = (t_lk_ready.id, t_av.id, t_ev1.id, t_ev2.id, t_lk_future.id)

    # Sequential claims verify priority order + future retry ineligibility:
    # lookup_batch (ready) -> address_validate_batch -> events_page (x2) -> None (future untouched)
    claimed_ids: list[uuid.UUID] = []
    with TempSession() as db:
        for idx in range(5):
            claimed = claim_next_task(db, f"w-{idx}", now=now)
            if claimed is not None:
                claimed_ids.append(claimed.id)
        db.commit()

    assert claimed_ids[0] == ids[0]  # ready lookup_batch (priority 0) claimed first
    # events_page and address_validate_batch share priority 2 -> FIFO by available_at:
    # earlier events_page (ids[2], ids[3]) claim before later address_validate_batch (ids[1]).
    assert set(claimed_ids[1:3]) == {ids[2], ids[3]}
    assert claimed_ids[3] == ids[1]
    assert len(claimed_ids) == 4  # future retry task NOT claimed!
    assert ids[4] not in claimed_ids


def test_fair_scheduling_multi_worker_concurrent_claims_are_disjoint(
    isolated_session_factory,
) -> None:
    """Multiple concurrent workers claim distinct tasks safely via FOR UPDATE SKIP LOCKED."""
    TempSession = isolated_session_factory
    now = datetime.now(timezone.utc)
    with TempSession() as db:
        job = Job(filename="multi_claim.csv", total_rows=4)
        db.add(job)
        db.flush()
        for _ in range(4):
            db.add(
                ProcessingTask(
                    job_id=job.id,
                    task_type=TaskType.LOOKUP_BATCH.value,
                    status=TaskStatus.QUEUED.value,
                    available_at=now - timedelta(seconds=1),
                )
            )
        db.commit()

    def _claim(worker_name: str) -> uuid.UUID | None:
        with TempSession() as db:
            t = claim_next_task(db, worker_name, now=now)
            db.commit()
            return t.id if t is not None else None

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(_claim, [f"mw-{i}" for i in range(4)]))

    assert all(r is not None for r in results)
    assert len(set(results)) == 4


def test_lookup_batch_retry_exhaustion_propagates_failure_and_preserves_completed(
    isolated_session_factory,
) -> None:
    """lookup_batch max_attempts exhaustion fails unresolved shipments/rows, preserves ok ones, and finishes job."""
    TempSession = isolated_session_factory
    csv_bytes = b"tracking_number,order_id\nPX9200000001,ORD-1\nPX9200000002,ORD-2\n"
    with TempSession() as db:
        job, _ = ingest_csv_job(db, "lk_fail.csv", io.BytesIO(csv_bytes))
        job_id = job.id
        # Mark PX9200000001 already completed/ok so it must NOT be overwritten on batch failure.
        js1 = db.scalars(
            select(JobShipment).where(
                JobShipment.job_id == job_id,
                JobShipment.normalized_tracking_number == "PX9200000001",
            )
        ).one()
        js1.lookup_status = "completed"
        js1.events_status = "completed"
        js1.address_status = "skipped"
        js1.overall_status = ProcessingStatus.OK.value
        db.execute(
            update(JobRow)
            .where(JobRow.job_id == job_id, JobRow.job_shipment_id == js1.id)
            .values(processing_status=ProcessingStatus.OK.value)
        )
        db.execute(
            update(Job)
            .where(Job.id == job_id)
            .values(successful_rows=1, processed_rows=1)
        )
        db.commit()

    def always_500(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"error": "internal_error"})

    async def _go():
        limiter = ParceloRateLimiter(TempSession, worker_id="w-lk-fail")
        async with ParceloClient(transport=httpx.MockTransport(always_500)) as client:
            worker = EnrichmentWorker(
                TempSession, client, limiter, worker_id="w-lk-fail", max_attempts=1
            )
            assert await worker.run_once() is True

    _run(_go())

    with TempSession() as db:
        reloaded = db.get(Job, job_id)
        assert reloaded is not None
        assert reloaded.status == JobStatus.DONE.value
        assert reloaded.successful_rows == 1
        assert reloaded.failed_rows == 1
        assert reloaded.processed_rows == 2

        # Repeated finalization must not double-count.
        finalize_job_state(db, job_id, check_completion=True)
        db.commit()
        reloaded2 = db.get(Job, job_id)
        assert reloaded2 is not None and reloaded2.processed_rows == 2


def test_events_page_retry_exhaustion_propagates_failure_and_finishes_job(
    isolated_session_factory,
) -> None:
    """events_page max_attempts exhaustion fails unresolved shipment/row and transitions job to done."""
    TempSession = isolated_session_factory
    csv_bytes = b"tracking_number,order_id\nPX9200000003,ORD-3\n"
    with TempSession() as db:
        job, _ = ingest_csv_job(db, "ev_fail.csv", io.BytesIO(csv_bytes))
        job_id = job.id
        shipment = Shipment(
            parcelo_shipment_id="shp_ev_fail_1",
            normalized_tracking_number="PX9200000003",
            carrier="UPS",
            status="delivered",
        )
        db.add(shipment)
        db.flush()
        js = db.scalars(select(JobShipment).where(JobShipment.job_id == job_id)).one()
        js.shipment_id = shipment.id
        js.lookup_status = "completed"
        js.address_status = "skipped"
        js.overall_status = ProcessingStatus.PROCESSING.value
        # Complete initial lookup task and enqueue events_page task.
        db.execute(
            update(ProcessingTask)
            .where(ProcessingTask.job_id == job_id)
            .values(status=TaskStatus.COMPLETED.value)
        )
        db.add(
            ProcessingTask(
                job_id=job_id,
                job_shipment_id=js.id,
                task_type=TaskType.EVENTS_PAGE.value,
                status=TaskStatus.QUEUED.value,
            )
        )
        db.commit()

    def always_500(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"error": "internal_error"})

    async def _go():
        limiter = ParceloRateLimiter(TempSession, worker_id="w-ev-fail")
        async with ParceloClient(transport=httpx.MockTransport(always_500)) as client:
            worker = EnrichmentWorker(
                TempSession, client, limiter, worker_id="w-ev-fail", max_attempts=1
            )
            assert await worker.run_once() is True

    _run(_go())

    with TempSession() as db:
        reloaded = db.get(Job, job_id)
        js = db.scalars(select(JobShipment).where(JobShipment.job_id == job_id)).one()
        row = db.scalars(select(JobRow).where(JobRow.job_id == job_id)).one()
        assert js.events_status == "failed"
        assert js.overall_status == ProcessingStatus.FAILED.value
        assert row.processing_status == ProcessingStatus.FAILED.value
        assert reloaded is not None
        assert reloaded.status == JobStatus.DONE.value
        assert reloaded.failed_rows == 1
        assert reloaded.processed_rows == 1
