"""Focused tests for Stage 2A worker bounded idle backoff and wakeup notifications."""

from __future__ import annotations

import asyncio
import time
from unittest.mock import patch

import pytest

from app.services.worker import (
    IDLE_BACKOFF_JITTER_RATIO,
    IDLE_BACKOFF_STEPS_SECONDS,
    WorkerPool,
    compute_idle_backoff_seconds,
)


def _run(coro):
    return asyncio.run(coro)


class _StubWorker:
    def __init__(self, script):
        self.worker_id = "stub-worker-1"
        self._script = script
        self.calls = 0

    async def run_once(self) -> bool:
        idx = self.calls
        self.calls += 1
        return await self._script(idx)


def test_idle_backoff_progression_and_jitter_bounds() -> None:
    """1. Idle backoff progresses 0.25 -> 0.5 -> 1.0 -> 2.0s (capped) with ±15% jitter."""
    assert IDLE_BACKOFF_STEPS_SECONDS == (0.25, 0.5, 1.0, 2.0)
    assert IDLE_BACKOFF_JITTER_RATIO == pytest.approx(0.15)

    for step, expected_base in enumerate([0.25, 0.5, 1.0, 2.0, 2.0, 2.0]):
        lo = expected_base * (1.0 - IDLE_BACKOFF_JITTER_RATIO)
        hi = expected_base * (1.0 + IDLE_BACKOFF_JITTER_RATIO)
        for _ in range(25):
            val = compute_idle_backoff_seconds(step)
            assert lo <= val <= hi

    # Verify _worker_loop passes progressively larger timeouts when idle
    recorded_timeouts: list[float] = []

    async def scenario() -> None:
        pool = WorkerPool(
            idle_backoff_steps=(0.01, 0.02, 0.04, 0.08),
            idle_jitter_ratio=0.0,
        )

        async def script(idx: int) -> bool:
            if idx >= 5:
                pool._stop_event.set()
            return False

        worker = _StubWorker(script)
        real_wait_for = asyncio.wait_for

        async def spy_wait_for(aw, timeout=None):
            recorded_timeouts.append(timeout)
            return await real_wait_for(aw, timeout=timeout)

        with patch("app.services.worker.asyncio.wait_for", side_effect=spy_wait_for):
            await pool._worker_loop(worker)  # type: ignore[arg-type]

    _run(scenario())
    assert recorded_timeouts[:5] == [0.01, 0.02, 0.04, 0.08, 0.08]


def test_backoff_resets_after_successful_task_claim() -> None:
    """2. Backoff resets to step 0 immediately after run_once() returns True, with no sleep after work."""
    recorded_timeouts: list[float] = []

    async def scenario() -> None:
        pool = WorkerPool(
            idle_backoff_steps=(0.01, 0.02, 0.04, 0.08),
            idle_jitter_ratio=0.0,
        )

        # 2 idle polls (0.01, 0.02), then 1 work poll (no wait_for), then 2 idle polls (0.01, 0.02)
        async def script(idx: int) -> bool:
            if idx == 2:
                return True
            if idx >= 5:
                pool._stop_event.set()
                return True
            return False

        worker = _StubWorker(script)
        real_wait_for = asyncio.wait_for

        async def spy_wait_for(aw, timeout=None):
            recorded_timeouts.append(timeout)
            return await real_wait_for(aw, timeout=timeout)

        with patch("app.services.worker.asyncio.wait_for", side_effect=spy_wait_for):
            await pool._worker_loop(worker)  # type: ignore[arg-type]

    _run(scenario())
    assert recorded_timeouts == [0.01, 0.02, 0.01, 0.02]


def test_immediate_wakeup_when_new_work_scheduled() -> None:
    """3. Sleeping worker wakes immediately when notify_work_available() is called."""
    async def scenario() -> float:
        pool = WorkerPool(
            idle_backoff_steps=(5.0,),
            idle_jitter_ratio=0.0,
        )
        entered_idle = asyncio.Event()
        woke_at: list[float] = []

        async def script(idx: int) -> bool:
            if idx == 0:
                entered_idle.set()
                return False
            woke_at.append(time.perf_counter())
            pool._stop_event.set()
            return True

        worker = _StubWorker(script)
        loop_task = asyncio.create_task(pool._worker_loop(worker))  # type: ignore[arg-type]
        await entered_idle.wait()
        await asyncio.sleep(0.02)
        t_notify = time.perf_counter()
        pool.notify_work_available()
        await loop_task
        return woke_at[0] - t_notify

    elapsed = _run(scenario())
    assert elapsed < 0.25


def test_no_missed_notification_during_transition_into_sleep() -> None:
    """4. Notification arriving while run_once() is executing is never lost."""
    async def scenario() -> float:
        pool = WorkerPool(
            idle_backoff_steps=(5.0,),
            idle_jitter_ratio=0.0,
        )
        t0 = time.perf_counter()

        async def script(idx: int) -> bool:
            if idx == 0:
                # Notification arrives between seq_before snapshot and returning False
                pool.notify_work_available()
                return False
            pool._stop_event.set()
            return True

        worker = _StubWorker(script)
        await pool._worker_loop(worker)  # type: ignore[arg-type]
        return time.perf_counter() - t0

    elapsed = _run(scenario())
    assert elapsed < 0.25


def test_retry_wait_task_eventually_picked_up_without_wakeup() -> None:
    """5. A retry_wait task becoming eligible is picked up by bounded polling without any wakeup."""
    async def scenario() -> tuple[bool, int]:
        pool = WorkerPool(
            idle_backoff_steps=(0.02, 0.04, 0.04, 0.04),
            idle_jitter_ratio=0.0,
        )
        eligible_at = time.perf_counter() + 0.05
        picked_up = False

        async def script(idx: int) -> bool:
            nonlocal picked_up
            if time.perf_counter() >= eligible_at:
                picked_up = True
                pool._stop_event.set()
                return True
            return False

        worker = _StubWorker(script)
        await asyncio.wait_for(pool._worker_loop(worker), timeout=2.0)  # type: ignore[arg-type]
        return picked_up, worker.calls

    picked_up, calls = _run(scenario())
    assert picked_up is True
    assert calls >= 2


def test_recovery_loop_remains_functional_and_notifies_workers() -> None:
    """6. Recovery loop runs independently and notifies workers when leases are reclaimed."""
    async def scenario() -> tuple[int, int]:
        pool = WorkerPool(idle_backoff_steps=(5.0,), idle_jitter_ratio=0.0)
        pool._recovery_interval = 0.01
        seq_before = pool._work_seq
        reclaim_calls = 0

        def fake_reclaim(db, max_attempts=5):
            nonlocal reclaim_calls
            reclaim_calls += 1
            if reclaim_calls >= 1:
                pool._stop_event.set()
            return 2

        class _DummyDB:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def commit(self):
                pass

        pool._session_factory = lambda: _DummyDB()  # type: ignore[assignment]

        with (
            patch("app.services.worker.reclaim_expired_leases", side_effect=fake_reclaim),
            patch("app.services.worker.reconcile_unscheduled_address_validations"),
            patch("app.services.worker.recover_completed_jobs"),
        ):
            await asyncio.wait_for(pool._recovery_loop(), timeout=2.0)

        return reclaim_calls, pool._work_seq - seq_before

    reclaim_calls, seq_delta = _run(scenario())
    assert reclaim_calls >= 1
    assert seq_delta >= 1


def test_worker_shutdown_while_waiting_cancels_cleanly() -> None:
    """7. WorkerPool.stop() cancels a worker sleeping on a long idle backoff cleanly."""
    async def scenario() -> float:
        pool = WorkerPool(idle_backoff_steps=(10.0,), idle_jitter_ratio=0.0)
        entered_idle = asyncio.Event()

        async def script(idx: int) -> bool:
            entered_idle.set()
            return False

        worker = _StubWorker(script)
        pool._tasks = [asyncio.create_task(pool._worker_loop(worker))]  # type: ignore[arg-type]
        await entered_idle.wait()
        await asyncio.sleep(0.02)
        t0 = time.perf_counter()
        await pool.stop()
        return time.perf_counter() - t0

    elapsed = _run(scenario())
    assert elapsed < 0.25


def test_database_errors_do_not_apply_idle_backoff() -> None:
    """8. Database/unhandled exceptions use fixed _poll_interval and do not escalate idle backoff."""
    sleep_calls: list[float] = []

    async def scenario() -> None:
        pool = WorkerPool(
            idle_backoff_steps=(0.25, 0.5, 1.0, 2.0),
            idle_jitter_ratio=0.0,
        )
        pool._poll_interval = 0.01

        async def script(idx: int) -> bool:
            if idx >= 4:
                pool._stop_event.set()
                return True
            raise RuntimeError("transient_db_error")

        worker = _StubWorker(script)
        real_sleep = asyncio.sleep

        async def spy_sleep(delay: float):
            if delay > 0:
                sleep_calls.append(delay)
            await real_sleep(0)

        with patch("app.services.worker.asyncio.sleep", side_effect=spy_sleep):
            await pool._worker_loop(worker)  # type: ignore[arg-type]

    _run(scenario())
    assert sleep_calls == [0.01, 0.01, 0.01, 0.01]


def test_cross_thread_notification_wakes_idle_worker_promptly() -> None:
    """9. Notification from a separate sync thread marshals via call_soon_threadsafe and wakes worker."""
    import threading

    async def scenario() -> float:
        pool = WorkerPool(idle_backoff_steps=(5.0,), idle_jitter_ratio=0.0)
        pool._loop = asyncio.get_running_loop()
        entered_idle = asyncio.Event()
        woke_at: list[float] = []

        async def script(idx: int) -> bool:
            if idx == 0:
                entered_idle.set()
                return False
            woke_at.append(time.perf_counter())
            pool._stop_event.set()
            return True

        worker = _StubWorker(script)
        loop_task = asyncio.create_task(pool._worker_loop(worker))  # type: ignore[arg-type]
        await entered_idle.wait()
        await asyncio.sleep(0.02)

        t_notify_holder: list[float] = []

        def notify_from_thread() -> None:
            t_notify_holder.append(time.perf_counter())
            pool.notify_work_available()

        t = threading.Thread(target=notify_from_thread)
        t.start()
        t.join(timeout=2.0)
        await asyncio.wait_for(loop_task, timeout=2.0)
        return woke_at[0] - t_notify_holder[0]

    elapsed = _run(scenario())
    assert elapsed < 0.25


def test_notify_before_startup_and_during_shutdown_is_safe() -> None:
    """10. Calling notify_work_available() before start() and during/after stop() never raises."""
    async def scenario() -> None:
        pool = WorkerPool(idle_backoff_steps=(5.0,), idle_jitter_ratio=0.0)
        # Before startup (_loop is None)
        pool.notify_work_available()
        assert pool._work_seq == 1

        # Bind loop, then stop, then notify during/after shutdown
        pool._loop = asyncio.get_running_loop()
        await pool.stop()
        pool.notify_work_available()
        assert pool._work_seq == 2

    _run(scenario())
