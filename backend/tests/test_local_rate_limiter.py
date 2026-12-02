"""Focused tests for LocalParceloRateLimiter (Change 1)."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from app.services.rate_limiter import LocalParceloRateLimiter


def _no_db():
    raise AssertionError("Happy-path try_acquire/release must not open a DB session")


def test_local_limiter_validate_burst_1_and_refill_no_db() -> None:
    now = [datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)]
    limiter = LocalParceloRateLimiter(_no_db, clock=lambda: now[0])

    r1 = limiter.try_acquire("validate")
    assert r1.acquired and r1.reservation_id is not None

    # Second immediate call denied (burst=1) without touching DB
    r2 = limiter.try_acquire("validate")
    assert not r2.acquired and r2.reason == "rate_limit"
    assert 0.5 <= r2.wait_seconds <= 0.6

    # Advance 0.56s -> 1 token refilled
    now[0] = now[0] + timedelta(seconds=0.56)
    r3 = limiter.try_acquire("validate")
    assert r3.acquired and r3.reservation_id is not None
    assert limiter.release_reservation(r1.reservation_id) is True
    assert limiter.release_reservation(r3.reservation_id) is True
    assert limiter.release_reservation(r3.reservation_id) is False


def test_local_limiter_global_16_cap_and_expiry_reclamation() -> None:
    now = [datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)]
    limiter = LocalParceloRateLimiter(_no_db, clock=lambda: now[0], default_ttl_seconds=10.0)

    def acquire_one(_: int):
        res = limiter.try_acquire("core")
        return res.reservation_id if res.acquired else None

    with ThreadPoolExecutor(max_workers=24) as pool:
        results = list(pool.map(acquire_one, range(24)))

    acquired = [r for r in results if r is not None]
    assert len(acquired) == 16

    # 17th denied with concurrency_limit
    denied = limiter.try_acquire("core")
    assert not denied.acquired and denied.reason == "concurrency_limit"

    # Expire all 16 after TTL -> next acquire succeeds
    now[0] = now[0] + timedelta(seconds=11.0)
    after_ttl = limiter.try_acquire("core")
    assert after_ttl.acquired and after_ttl.reservation_id is not None
    assert limiter.release_reservation(after_ttl.reservation_id) is True
