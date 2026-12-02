import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy import delete, func, select, update

from app.database.session import SessionLocal
from app.models import ApiRequestLog, InFlightReservation, RateLimitState
from app.services.rate_limiter import ParceloRateLimiter


class _FakeClock:
    def __init__(self, start: datetime | None = None) -> None:
        self.now = start or datetime(2026, 11, 30, 12, 0, 0, tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now = self.now + timedelta(seconds=seconds)


@pytest.fixture(autouse=True)
def reset_rate_limit_tables():
    """Reset rate_limit_state, in_flight_reservations, and test 429 logs before/after each test."""
    start = datetime(2026, 11, 30, 12, 0, 0, tzinfo=timezone.utc)

    def _reset() -> None:
        with SessionLocal() as db:
            db.execute(delete(InFlightReservation))
            db.execute(delete(ApiRequestLog).where(ApiRequestLog.http_status == 429))
            db.execute(
                update(RateLimitState)
                .where(RateLimitState.bucket_name == "global")
                .values(
                    available_tokens=Decimal("100.0000"),
                    in_flight_count=0,
                    last_refill_at=start,
                    retry_after_until=None,
                    lockout_until=None,
                )
            )
            db.execute(
                update(RateLimitState)
                .where(RateLimitState.bucket_name == "core")
                .values(
                    available_tokens=Decimal("100.0000"),
                    last_refill_at=start,
                    retry_after_until=None,
                    lockout_until=None,
                )
            )
            db.execute(
                update(RateLimitState)
                .where(RateLimitState.bucket_name == "validate")
                .values(
                    available_tokens=Decimal("2.0000"),
                    last_refill_at=start,
                    retry_after_until=None,
                    lockout_until=None,
                )
            )
            db.commit()

    _reset()
    yield
    _reset()


def test_core_and_validate_token_burst_and_refill() -> None:
    clock = _FakeClock()
    limiter = ParceloRateLimiter(SessionLocal, worker_id="w1", clock=clock)

    # Validate bucket: upstream burst=2, rate=2/s; conservative client pacing burst=1, rate=1.8/s
    r1 = limiter.try_acquire("validate")
    r2 = limiter.try_acquire("validate")
    assert r1.acquired and not r2.acquired
    assert r2.reason == "rate_limit"
    assert r2.wait_seconds == pytest.approx(1.0 / 1.8, abs=0.05)

    limiter.release_reservation(r1.reservation_id)  # type: ignore[arg-type]

    # Advance 0.6s -> 1.08 tokens refilled (capped at burst=1)
    clock.advance(0.6)
    r4 = limiter.try_acquire("validate")
    assert r4.acquired
    limiter.release_reservation(r4.reservation_id)  # type: ignore[arg-type]

    # Core bucket: burst=100, rate=50/s -> consume 100 tokens sequentially
    for _ in range(100):
        res = limiter.try_acquire("core")
        assert res.acquired
        limiter.release_reservation(res.reservation_id)  # type: ignore[arg-type]
    blocked = limiter.try_acquire("core")
    assert not blocked.acquired and blocked.reason == "rate_limit"

    clock.advance(0.02)  # 50/s * 0.02s = 1 token
    res_after = limiter.try_acquire("core")
    assert res_after.acquired
    limiter.release_reservation(res_after.reservation_id)  # type: ignore[arg-type]


def test_global_16_concurrency_cap_across_buckets_and_concurrent_threads() -> None:
    clock = _FakeClock()
    limiter_a = ParceloRateLimiter(SessionLocal, worker_id="inst-a", clock=clock)
    limiter_b = ParceloRateLimiter(SessionLocal, worker_id="inst-b", clock=clock)

    def _try(i: int) -> bool:
        lim = limiter_a if i % 2 == 0 else limiter_b
        bucket = "validate" if i < 2 else "core"
        return lim.try_acquire(bucket).acquired

    with ThreadPoolExecutor(max_workers=12) as pool:
        results = list(pool.map(_try, range(24)))

    assert sum(1 for ok in results if ok) == 16
    with SessionLocal() as db:
        active = db.scalar(select(func.count(InFlightReservation.id)))
        assert active == 16


def test_reservation_expiry_reclamation_and_renewal() -> None:
    clock = _FakeClock()
    limiter = ParceloRateLimiter(SessionLocal, worker_id="w1", clock=clock)

    res_ids = []
    for _ in range(16):
        r = limiter.try_acquire("core", ttl_seconds=10.0)
        assert r.acquired
        res_ids.append(r.reservation_id)

    # 17th blocked by concurrency
    blocked = limiter.try_acquire("core")
    assert not blocked.acquired and blocked.reason == "concurrency_limit"

    # Renew one reservation before advancing 11s
    assert limiter.renew_reservation(res_ids[0], ttl_seconds=30.0) is True  # type: ignore[arg-type]
    clock.advance(11.0)

    # 15 expired reservations reclaimed; 1 renewed remains active -> can acquire again
    r_new = limiter.try_acquire("core")
    assert r_new.acquired
    with SessionLocal() as db:
        active = db.scalar(select(func.count(InFlightReservation.id)))
        assert active == 2  # 1 renewed + 1 newly acquired


def test_rolling_10s_429_window_triggers_30s_lockout_and_expires() -> None:
    clock = _FakeClock()
    limiter = ParceloRateLimiter(SessionLocal, worker_id="w1", clock=clock)

    # 6 429s at t=0s
    for _ in range(6):
        assert limiter.record_429("core") is False

    # 5 more 429s at t=8s -> 11 total in rolling 10s window -> triggers 30s lockout!
    clock.advance(8.0)
    for i in range(5):
        triggered = limiter.record_429("core")
        assert triggered is (i == 4)

    # Both core and validate are blocked during lockout
    c_blocked = limiter.try_acquire("core")
    v_blocked = limiter.try_acquire("validate")
    assert not c_blocked.acquired and c_blocked.reason == "lockout"
    assert not v_blocked.acquired and v_blocked.reason == "lockout"

    # After 30s, lockout expires
    clock.advance(30.1)
    c_ok = limiter.try_acquire("core")
    assert c_ok.acquired
    limiter.release_reservation(c_ok.reservation_id)  # type: ignore[arg-type]


def test_retry_after_and_403_key_locked() -> None:
    clock = _FakeClock()
    limiter = ParceloRateLimiter(SessionLocal, worker_id="w1", clock=clock)

    limiter.record_429("validate", retry_after_seconds=5)
    v_wait = limiter.try_acquire("validate")
    assert not v_wait.acquired and v_wait.reason == "retry_after"
    assert v_wait.wait_seconds == pytest.approx(5.0, abs=0.1)

    # Core is unaffected by validate's Retry-After
    c_ok = limiter.try_acquire("core")
    assert c_ok.acquired
    limiter.release_reservation(c_ok.reservation_id)  # type: ignore[arg-type]

    # 403 key_locked blocks both buckets globally
    limiter.record_key_locked(retry_after_seconds=20)
    c_locked = limiter.try_acquire("core")
    assert not c_locked.acquired and c_locked.reason == "lockout"
    assert c_locked.wait_seconds == pytest.approx(20.0, abs=0.1)


def test_acquire_context_releases_on_exception_and_cancellation() -> None:
    clock = _FakeClock()
    limiter = ParceloRateLimiter(SessionLocal, worker_id="w1", clock=clock)

    async def _go() -> None:
        with pytest.raises(RuntimeError):
            async with limiter.acquire("core"):
                raise RuntimeError("boom")

        with SessionLocal() as db:
            assert db.scalar(select(func.count(InFlightReservation.id))) == 0

        async def _cancellable() -> None:
            async with limiter.acquire("core"):
                await asyncio.sleep(10)

        task = asyncio.create_task(_cancellable())
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        with SessionLocal() as db:
            assert db.scalar(select(func.count(InFlightReservation.id))) == 0

    asyncio.run(_go())
