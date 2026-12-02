"""PostgreSQL-backed rate limiter and global concurrency coordinator (Phase 6A).

Coordinates:
- ``core`` token bucket (50 req/s, burst 100)
- ``validate`` token bucket (2 req/s, burst 2)
- Global 16-request concurrency cap via expiring ``in_flight_reservations``
- Rolling 10-second HTTP 429 detection (>10 triggers 30-second global lockout)
- ``Retry-After`` and HTTP 403 ``key_locked`` handling

Never holds a database transaction open while sleeping or awaiting HTTP calls.
"""

from __future__ import annotations

import asyncio
import threading
import uuid
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from sqlalchemy import delete, func, select, text, update
from sqlalchemy.orm import Session

from app.models import ApiRequestLog, InFlightReservation, RateLimitState

VALID_BUCKETS = frozenset({"core", "validate"})
DEFAULT_RESERVATION_TTL_SECONDS = 30.0
ROLLING_429_WINDOW_SECONDS = 10
LOCKOUT_429_THRESHOLD = 10  # >10 (i.e., 11th) triggers lockout
DEFAULT_LOCKOUT_SECONDS = 30
VALIDATE_EFFECTIVE_RATE = Decimal("1.8")
VALIDATE_EFFECTIVE_BURST = 1


def reconcile_rate_limit_config(db: Session) -> None:
    """Safely sync configured bucket rates without resetting tokens, lockouts, or Retry-After."""
    db.execute(
        update(RateLimitState)
        .where(RateLimitState.bucket_name == "validate")
        .values(
            sustained_rate_per_sec=VALIDATE_EFFECTIVE_RATE,
            burst_capacity=VALIDATE_EFFECTIVE_BURST,
            max_concurrency=16,
        )
    )
    db.execute(
        update(RateLimitState)
        .where(RateLimitState.bucket_name.in_(["core", "global"]))
        .values(
            sustained_rate_per_sec=Decimal("50.00"),
            burst_capacity=100,
            max_concurrency=16,
        )
    )


@dataclass(frozen=True, slots=True)
class AcquireAttemptResult:
    """Outcome of a single non-blocking reservation + token acquisition attempt."""

    acquired: bool
    reservation_id: uuid.UUID | None = None
    expires_at: datetime | None = None
    wait_seconds: float = 0.0
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class ReservationLease:
    """Active global concurrency reservation lease yielded by ``acquire()``."""

    reservation_id: uuid.UUID
    bucket_name: str
    expires_at: datetime
    _limiter: ParceloRateLimiter

    def renew(self, ttl_seconds: float = DEFAULT_RESERVATION_TTL_SECONDS) -> bool:
        """Extend this reservation's expiry timestamp for long-running requests."""
        return self._limiter.renew_reservation(
            self.reservation_id, ttl_seconds=ttl_seconds
        )


class ParceloRateLimiter:
    """Shared PostgreSQL coordinator for Parcelo rate limits and concurrency."""

    def __init__(
        self,
        session_factory: Callable[[], Session],
        *,
        worker_id: str = "worker-default",
        default_ttl_seconds: float = DEFAULT_RESERVATION_TTL_SECONDS,
        clock: Callable[[], datetime] | None = None,
        concurrency_poll_seconds: float = 0.05,
        validate_effective_rate: Decimal = Decimal("1.8"),
        validate_effective_burst: Decimal = Decimal("1"),
    ) -> None:
        self._session_factory = session_factory
        self.worker_id = worker_id
        self.default_ttl_seconds = default_ttl_seconds
        self._clock = clock
        self._concurrency_poll_seconds = concurrency_poll_seconds
        self._validate_effective_rate = validate_effective_rate
        self._validate_effective_burst = validate_effective_burst

    def _now(self, db: Session) -> datetime:
        if self._clock is not None:
            dt = self._clock()
            return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
        server_now = db.execute(text("SELECT now()")).scalar_one()
        return server_now

    def _lock_buckets(
        self, db: Session, bucket_names: Sequence[str]
    ) -> dict[str, RateLimitState]:
        """Lock rate_limit_state rows in deterministic alphabetical order to prevent deadlocks."""
        ordered = sorted(set(bucket_names))
        rows = db.scalars(
            select(RateLimitState)
            .where(RateLimitState.bucket_name.in_(ordered))
            .order_by(RateLimitState.bucket_name.asc())
            .with_for_update()
        ).all()
        by_name = {r.bucket_name: r for r in rows}
        for name in ordered:
            if name not in by_name:
                raise RuntimeError(f"Missing rate_limit_state row for bucket '{name}'")
        return by_name

    def try_acquire(
        self,
        bucket_name: str,
        *,
        endpoint: str | None = None,
        ttl_seconds: float | None = None,
    ) -> AcquireAttemptResult:
        """Atomically check lockout, concurrency cap, and token bucket, reserving a slot if available.

        Never consumes a token when concurrency is full, and never reserves a
        concurrency slot when tokens are unavailable.
        """
        if bucket_name not in VALID_BUCKETS:
            raise ValueError(f"Invalid bucket_name: {bucket_name!r}")
        ttl = ttl_seconds if ttl_seconds is not None else self.default_ttl_seconds
        if ttl <= 0:
            raise ValueError("ttl_seconds must be positive")

        with self._session_factory() as db:
            now = self._now(db)
            locked = self._lock_buckets(db, ("global", bucket_name))
            global_row = locked["global"]
            bucket_row = locked[bucket_name]

            # 1. Global lockout check (applies across both buckets).
            if global_row.lockout_until is not None and global_row.lockout_until > now:
                wait_s = max(0.01, (global_row.lockout_until - now).total_seconds())
                db.rollback()
                return AcquireAttemptResult(
                    acquired=False, wait_seconds=wait_s, reason="lockout"
                )

            # 2. Bucket Retry-After check.
            if (
                bucket_row.retry_after_until is not None
                and bucket_row.retry_after_until > now
            ):
                wait_s = max(0.01, (bucket_row.retry_after_until - now).total_seconds())
                db.rollback()
                return AcquireAttemptResult(
                    acquired=False, wait_seconds=wait_s, reason="retry_after"
                )

            # 3. Reclaim expired reservations and enforce global 16-request cap.
            db.execute(
                delete(InFlightReservation).where(
                    InFlightReservation.expires_at <= now
                )
            )
            active_count = int(
                db.scalar(
                    select(func.count(InFlightReservation.id)).where(
                        InFlightReservation.expires_at > now
                    )
                )
                or 0
            )
            if active_count >= global_row.max_concurrency:
                db.commit()  # persist reclamation of any expired reservations
                return AcquireAttemptResult(
                    acquired=False,
                    wait_seconds=self._concurrency_poll_seconds,
                    reason="concurrency_limit",
                )

            # 4. Token bucket refill calculation (conservative client-side cap for validate).
            effective_rate = (
                min(bucket_row.sustained_rate_per_sec, self._validate_effective_rate)
                if bucket_name == "validate"
                else bucket_row.sustained_rate_per_sec
            )
            effective_burst = (
                min(Decimal(bucket_row.burst_capacity), self._validate_effective_burst)
                if bucket_name == "validate"
                else Decimal(bucket_row.burst_capacity)
            )
            elapsed_s = max(0.0, (now - bucket_row.last_refill_at).total_seconds())
            refilled = min(
                effective_burst,
                bucket_row.available_tokens + Decimal(str(elapsed_s)) * effective_rate,
            )
            if refilled < Decimal("1"):
                needed = Decimal("1") - refilled
                wait_s = max(0.01, float(needed / effective_rate))
                db.commit()
                return AcquireAttemptResult(
                    acquired=False, wait_seconds=wait_s, reason="rate_limit"
                )

            # 5. Consume 1 token AND insert 1 global reservation atomically.
            bucket_row.available_tokens = (refilled - Decimal("1")).quantize(
                Decimal("0.0001")
            )
            bucket_row.last_refill_at = now
            bucket_row.updated_at = now

            res_id = uuid.uuid4()
            expires_at = now + timedelta(seconds=ttl)
            db.add(
                InFlightReservation(
                    id=res_id,
                    worker_id=self.worker_id,
                    bucket_name=bucket_name,
                    endpoint=endpoint,
                    created_at=now,
                    expires_at=expires_at,
                )
            )
            db.commit()
            return AcquireAttemptResult(
                acquired=True,
                reservation_id=res_id,
                expires_at=expires_at,
            )

    def release_reservation(self, reservation_id: uuid.UUID) -> bool:
        """Release an in-flight concurrency reservation."""
        with self._session_factory() as db:
            res = db.execute(
                delete(InFlightReservation).where(
                    InFlightReservation.id == reservation_id
                )
            )
            db.commit()
            return int(res.rowcount or 0) > 0

    def renew_reservation(
        self,
        reservation_id: uuid.UUID,
        *,
        ttl_seconds: float | None = None,
    ) -> bool:
        """Extend an active reservation's expiry timestamp."""
        ttl = ttl_seconds if ttl_seconds is not None else self.default_ttl_seconds
        if ttl <= 0:
            raise ValueError("ttl_seconds must be positive")
        with self._session_factory() as db:
            now = self._now(db)
            res = db.execute(
                update(InFlightReservation)
                .where(InFlightReservation.id == reservation_id)
                .values(expires_at=now + timedelta(seconds=ttl))
            )
            db.commit()
            return int(res.rowcount or 0) > 0

    def record_429(
        self,
        bucket_name: str,
        *,
        retry_after_seconds: int | None = None,
        endpoint: str | None = None,
        log_429: bool = True,
    ) -> bool:
        """Record an HTTP 429 response, apply Retry-After, and trigger 30s global lockout if >10 in rolling 10s.

        Returns True if the 30-second global lockout was triggered.
        """
        if bucket_name not in VALID_BUCKETS:
            raise ValueError(f"Invalid bucket_name: {bucket_name!r}")

        with self._session_factory() as db:
            now = self._now(db)
            locked = self._lock_buckets(db, ("global", bucket_name))
            global_row = locked["global"]
            bucket_row = locked[bucket_name]

            if log_429:
                db.add(
                    ApiRequestLog(
                        endpoint=endpoint or f"/v1/{bucket_name}",
                        attempt_number=1,
                        http_status=429,
                        duration_ms=0,
                        request_timestamp=now,
                        error_type="rate_limited",
                        error_message=(
                            f"Retry-After: {retry_after_seconds}"
                            if retry_after_seconds is not None
                            else None
                        ),
                    )
                )
                db.flush()

            if retry_after_seconds is not None and retry_after_seconds > 0:
                until = now + timedelta(seconds=retry_after_seconds)
                if (
                    bucket_row.retry_after_until is None
                    or until > bucket_row.retry_after_until
                ):
                    bucket_row.retry_after_until = until
                # Prevent token accumulation during Retry-After so retries cannot
                # release a synchronized burst when the pause expires.
                bucket_row.available_tokens = Decimal("0")
                if (
                    bucket_row.last_refill_at is None
                    or bucket_row.retry_after_until > bucket_row.last_refill_at
                ):
                    bucket_row.last_refill_at = bucket_row.retry_after_until
                bucket_row.updated_at = now

            window_start = now - timedelta(seconds=ROLLING_429_WINDOW_SECONDS)
            rolling_count = int(
                db.scalar(
                    select(func.count(ApiRequestLog.id)).where(
                        ApiRequestLog.http_status == 429,
                        ApiRequestLog.request_timestamp > window_start,
                        ApiRequestLog.request_timestamp <= now,
                    )
                )
                or 0
            )

            lockout_triggered = False
            if rolling_count > LOCKOUT_429_THRESHOLD:
                lockout_until = now + timedelta(seconds=DEFAULT_LOCKOUT_SECONDS)
                if (
                    global_row.lockout_until is None
                    or lockout_until > global_row.lockout_until
                ):
                    global_row.lockout_until = lockout_until
                    global_row.updated_at = now
                lockout_triggered = True

            db.commit()
            return lockout_triggered

    def record_key_locked(
        self,
        *,
        retry_after_seconds: int | None = None,
    ) -> datetime:
        """Apply a global lockout when Parcelo returns HTTP 403 ``key_locked``."""
        seconds = (
            retry_after_seconds
            if retry_after_seconds is not None and retry_after_seconds > 0
            else DEFAULT_LOCKOUT_SECONDS
        )
        with self._session_factory() as db:
            now = self._now(db)
            locked = self._lock_buckets(db, ("global",))
            global_row = locked["global"]
            lockout_until = now + timedelta(seconds=seconds)
            if (
                global_row.lockout_until is None
                or lockout_until > global_row.lockout_until
            ):
                global_row.lockout_until = lockout_until
                global_row.updated_at = now
            db.commit()
            return global_row.lockout_until

    @asynccontextmanager
    async def acquire(
        self,
        bucket_name: str,
        *,
        endpoint: str | None = None,
        ttl_seconds: float | None = None,
    ) -> AsyncIterator[ReservationLease]:
        """Wait until capacity is available, yield a reservation lease, and release in finally."""
        reservation_id: uuid.UUID | None = None
        expires_at: datetime | None = None

        while True:
            attempt = self.try_acquire(
                bucket_name, endpoint=endpoint, ttl_seconds=ttl_seconds
            )
            if attempt.acquired and attempt.reservation_id is not None:
                reservation_id = attempt.reservation_id
                expires_at = attempt.expires_at
                break
            await asyncio.sleep(attempt.wait_seconds)

        assert reservation_id is not None and expires_at is not None
        lease = ReservationLease(
            reservation_id=reservation_id,
            bucket_name=bucket_name,
            expires_at=expires_at,
            _limiter=self,
        )
        try:
            yield lease
        finally:
            self.release_reservation(reservation_id)


class LocalParceloRateLimiter(ParceloRateLimiter):
    """In-process thread-safe rate limiter and global concurrency coordinator.

    Eliminates per-request PostgreSQL ``FOR UPDATE`` row-lock serialization and
    WAL ``fsync`` commits on the happy path for single-replica deployments, while
    enforcing the exact same invariants:
    - ``core``: 50 req/s, burst 100
    - ``validate``: 1.8 req/s, burst 1
    - Global 16-request in-flight concurrency cap with expiring reservations
    - Durable ``lockout_until`` and ``retry_after_until`` synced with PostgreSQL
      on startup and on HTTP 429 / 403 responses.
    """

    def __init__(
        self,
        session_factory: Callable[[], Session],
        *,
        worker_id: str = "worker-pool-local",
        default_ttl_seconds: float = DEFAULT_RESERVATION_TTL_SECONDS,
        clock: Callable[[], datetime] | None = None,
        concurrency_poll_seconds: float = 0.05,
        validate_effective_rate: Decimal = VALIDATE_EFFECTIVE_RATE,
        validate_effective_burst: Decimal = Decimal(VALIDATE_EFFECTIVE_BURST),
        max_concurrency: int = 16,
    ) -> None:
        super().__init__(
            session_factory,
            worker_id=worker_id,
            default_ttl_seconds=default_ttl_seconds,
            clock=clock,
            concurrency_poll_seconds=concurrency_poll_seconds,
            validate_effective_rate=validate_effective_rate,
            validate_effective_burst=validate_effective_burst,
        )
        self._lock = threading.Lock()
        self._max_concurrency = max_concurrency
        now = self._local_now()
        self._rates: dict[str, Decimal] = {
            "core": Decimal("50.00"),
            "validate": validate_effective_rate,
        }
        self._bursts: dict[str, Decimal] = {
            "core": Decimal("100"),
            "validate": validate_effective_burst,
        }
        self._tokens: dict[str, Decimal] = {
            "core": Decimal("100"),
            "validate": validate_effective_burst,
        }
        self._last_refill_at: dict[str, datetime] = {
            "core": now,
            "validate": now,
        }
        self._retry_after_until: dict[str, datetime | None] = {
            "core": None,
            "validate": None,
        }
        self._lockout_until: datetime | None = None
        self._in_flight: dict[uuid.UUID, datetime] = {}

    def _local_now(self) -> datetime:
        if self._clock is not None:
            dt = self._clock()
            return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
        return datetime.now(timezone.utc)

    def sync_from_db(self) -> None:
        """Load active lockout_until and retry_after_until from PostgreSQL on startup."""
        with self._session_factory() as db:
            rows = db.scalars(
                select(RateLimitState).where(
                    RateLimitState.bucket_name.in_(["global", "core", "validate"])
                )
            ).all()
            with self._lock:
                for row in rows:
                    if row.bucket_name == "global":
                        self._lockout_until = row.lockout_until
                        self._max_concurrency = int(row.max_concurrency)
                    elif row.bucket_name in VALID_BUCKETS:
                        self._retry_after_until[row.bucket_name] = row.retry_after_until

    def try_acquire(
        self,
        bucket_name: str,
        *,
        endpoint: str | None = None,
        ttl_seconds: float | None = None,
    ) -> AcquireAttemptResult:
        if bucket_name not in VALID_BUCKETS:
            raise ValueError(f"Invalid bucket_name: {bucket_name!r}")
        ttl = ttl_seconds if ttl_seconds is not None else self.default_ttl_seconds
        if ttl <= 0:
            raise ValueError("ttl_seconds must be positive")

        with self._lock:
            now = self._local_now()

            if self._lockout_until is not None and self._lockout_until > now:
                wait_s = max(0.01, (self._lockout_until - now).total_seconds())
                return AcquireAttemptResult(
                    acquired=False, wait_seconds=wait_s, reason="lockout"
                )

            retry_until = self._retry_after_until[bucket_name]
            if retry_until is not None and retry_until > now:
                wait_s = max(0.01, (retry_until - now).total_seconds())
                return AcquireAttemptResult(
                    acquired=False, wait_seconds=wait_s, reason="retry_after"
                )

            # Reclaim expired in-flight reservations
            expired_ids = [
                rid for rid, exp in self._in_flight.items() if exp <= now
            ]
            for rid in expired_ids:
                del self._in_flight[rid]

            if len(self._in_flight) >= self._max_concurrency:
                return AcquireAttemptResult(
                    acquired=False,
                    wait_seconds=self._concurrency_poll_seconds,
                    reason="concurrency_limit",
                )

            rate = self._rates[bucket_name]
            burst = self._bursts[bucket_name]
            elapsed_s = max(0.0, (now - self._last_refill_at[bucket_name]).total_seconds())
            refilled = min(
                burst,
                self._tokens[bucket_name] + Decimal(str(elapsed_s)) * rate,
            )
            if refilled < Decimal("1"):
                needed = Decimal("1") - refilled
                wait_s = max(0.01, float(needed / rate))
                return AcquireAttemptResult(
                    acquired=False, wait_seconds=wait_s, reason="rate_limit"
                )

            self._tokens[bucket_name] = (refilled - Decimal("1")).quantize(
                Decimal("0.0001")
            )
            self._last_refill_at[bucket_name] = now
            res_id = uuid.uuid4()
            expires_at = now + timedelta(seconds=ttl)
            self._in_flight[res_id] = expires_at
            return AcquireAttemptResult(
                acquired=True,
                reservation_id=res_id,
                expires_at=expires_at,
            )

    def release_reservation(self, reservation_id: uuid.UUID) -> bool:
        with self._lock:
            return self._in_flight.pop(reservation_id, None) is not None

    def renew_reservation(
        self,
        reservation_id: uuid.UUID,
        *,
        ttl_seconds: float | None = None,
    ) -> bool:
        ttl = ttl_seconds if ttl_seconds is not None else self.default_ttl_seconds
        if ttl <= 0:
            raise ValueError("ttl_seconds must be positive")
        with self._lock:
            if reservation_id not in self._in_flight:
                return False
            self._in_flight[reservation_id] = self._local_now() + timedelta(seconds=ttl)
            return True

    def record_429(
        self,
        bucket_name: str,
        *,
        retry_after_seconds: int | None = None,
        endpoint: str | None = None,
        log_429: bool = False,
    ) -> bool:
        lockout_triggered = super().record_429(
            bucket_name,
            retry_after_seconds=retry_after_seconds,
            endpoint=endpoint,
            log_429=log_429,
        )
        with self._lock:
            now = self._local_now()
            if retry_after_seconds is not None and retry_after_seconds > 0:
                until = now + timedelta(seconds=retry_after_seconds)
                prev = self._retry_after_until[bucket_name]
                if prev is None or until > prev:
                    self._retry_after_until[bucket_name] = until
                self._tokens[bucket_name] = Decimal("0")
                if self._retry_after_until[bucket_name] is not None:
                    self._last_refill_at[bucket_name] = self._retry_after_until[bucket_name]  # type: ignore[assignment]
            if lockout_triggered:
                until = now + timedelta(seconds=DEFAULT_LOCKOUT_SECONDS)
                if self._lockout_until is None or until > self._lockout_until:
                    self._lockout_until = until
        return lockout_triggered

    def record_key_locked(
        self,
        *,
        retry_after_seconds: int | None = None,
    ) -> datetime:
        lockout_until = super().record_key_locked(
            retry_after_seconds=retry_after_seconds
        )
        with self._lock:
            if self._lockout_until is None or lockout_until > self._lockout_until:
                self._lockout_until = lockout_until
        return lockout_until
