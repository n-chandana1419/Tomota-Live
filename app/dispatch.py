"""High-concurrency dispatch worker pool with smart rider scoring, retries, and metrics."""

import asyncio
import json
import logging
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from sqlalchemy import select
from app.config import settings
from app.db import Actor, Order, OrderEvent, SessionLocal, write_lock
from app.store import get_store

logger = logging.getLogger(__name__)


async def record_order_event(
    db,
    order_id: str,
    event_type: str,
    from_status: str | None = None,
    to_status: str | None = None,
    actor_id: str | None = None,
    actor_role: str | None = None,
    reason: str | None = None,
    payload: dict[str, Any] | None = None,
) -> None:
    db.add(
        OrderEvent(
            order_id=order_id,
            event_type=event_type,
            from_status=from_status,
            to_status=to_status,
            actor_id=actor_id,
            actor_role=actor_role,
            reason=reason,
            payload_json=json.dumps(payload or {}),
            created_at=datetime.now(timezone.utc),
        )
    )


@dataclass
class DispatchMetrics:
    orders_enqueued: int = 0
    offers_sent: int = 0
    offers_accepted: int = 0
    offers_rejected: int = 0
    offers_expired: int = 0
    assignments_completed: int = 0
    double_assignments_prevented: int = 0
    capacity_rejections: int = 0
    db_conflicts: int = 0
    rollbacks: int = 0
    requeues: int = 0
    orders_exhausted: int = 0
    assign_latencies_ms: deque[float] = field(default_factory=lambda: deque(maxlen=1000))

    def snapshot(self) -> dict[str, Any]:
        lats = sorted(self.assign_latencies_ms)
        avg = round(sum(lats) / len(lats), 2) if lats else 0.0
        p95 = round(lats[int(len(lats) * 0.95) - 1], 2) if lats else 0.0
        p50 = round(lats[int(len(lats) * 0.50) - 1], 2) if lats else 0.0
        return {
            "orders_enqueued": self.orders_enqueued,
            "offers_sent": self.offers_sent,
            "offers_accepted": self.offers_accepted,
            "offers_rejected": self.offers_rejected,
            "offers_expired": self.offers_expired,
            "assignments_completed": self.assignments_completed,
            "double_assignments_prevented": self.double_assignments_prevented,
            "capacity_rejections": self.capacity_rejections,
            "db_conflicts": self.db_conflicts,
            "rollbacks": self.rollbacks,
            "requeues": self.requeues,
            "orders_exhausted": self.orders_exhausted,
            "assign_latency_p50_ms": p50,
            "assign_latency_p95_ms": p95,
            "assign_latency_avg_ms": avg,
        }

    def reset(self) -> None:
        self.orders_enqueued = 0
        self.offers_sent = 0
        self.offers_accepted = 0
        self.offers_rejected = 0
        self.offers_expired = 0
        self.assignments_completed = 0
        self.double_assignments_prevented = 0
        self.capacity_rejections = 0
        self.db_conflicts = 0
        self.rollbacks = 0
        self.requeues = 0
        self.orders_exhausted = 0
        self.assign_latencies_ms.clear()


class DispatchEngine:
    def __init__(self):
        self.queue: asyncio.Queue[str] = asyncio.Queue()
        self.in_flight: set[str] = set()
        self.metrics = DispatchMetrics()
        self._workers: list[asyncio.Task] = []
        self._offer_wake: dict[str, asyncio.Event] = {}
        self._running = False
        self._rider_caps_cache: dict[str, int] = {}
        self._rider_caps_ts: float = 0.0

    def start(self, num_workers: int | None = None) -> None:
        if self._running:
            return
        self._running = True
        count = num_workers or settings.dispatch_workers
        for i in range(count):
            self._workers.append(asyncio.create_task(self._worker_loop(i), name=f"dispatch-worker-{i}"))
        logger.info("Started %d dispatch workers", count)

    async def stop(self) -> None:
        self._running = False
        for task in self._workers:
            task.cancel()
        if self._workers:
            await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers.clear()
        self.in_flight.clear()
        self._offer_wake.clear()

    def reset_metrics(self) -> None:
        self.metrics.reset()

    def wake_order(self, order_id: str) -> None:
        ev = self._offer_wake.get(order_id)
        if ev:
            ev.set()

    async def enqueue(self, order_id: str) -> bool:
        if order_id in self.in_flight:
            return False
        self.in_flight.add(order_id)
        self.metrics.orders_enqueued += 1
        await self.queue.put(order_id)
        return True

    async def _requeue_later(self, order_id: str, delay: float) -> None:
        await asyncio.sleep(delay)
        if not self._running:
            self.in_flight.discard(order_id)
            return
        self.metrics.requeues += 1
        await self.queue.put(order_id)

    async def _get_rider_capacities(self) -> dict[str, int]:
        now = time.time()
        if now - self._rider_caps_ts < 1.0 and self._rider_caps_cache:
            return self._rider_caps_cache
        async with SessionLocal() as db:
            rows = (await db.execute(select(Actor.id, Actor.capacity).where(Actor.role == "rider"))).all()
            self._rider_caps_cache = {rid: cap for rid, cap in rows}
            self._rider_caps_ts = now
            return self._rider_caps_cache

    def invalidate_capacity_cache(self) -> None:
        self._rider_caps_ts = 0.0

    async def _worker_loop(self, worker_id: int) -> None:
        while self._running:
            try:
                order_id = await self.queue.get()
            except asyncio.CancelledError:
                break
            try:
                await self._process_order(order_id)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Dispatch worker %d error processing order %s", worker_id, order_id)
                self.in_flight.discard(order_id)
            finally:
                self.queue.task_done()

    async def _process_order(self, order_id: str) -> None:
        store = get_store()
        async with SessionLocal() as db:
            order = await db.get(Order, order_id)
            if not order or order.status != "READY" or order.rider_id:
                self.in_flight.discard(order_id)
                return
            if order.dispatch_attempts >= settings.dispatch_max_retries:
                self.metrics.orders_exhausted += 1
                self.in_flight.discard(order_id)
                return
            pickup_lat, pickup_lng = order.pickup_lat, order.pickup_lng
            attempts = order.dispatch_attempts

        capacities = await self._get_rider_capacities()
        candidates = await store.nearest_riders(
            pickup_lat,
            pickup_lng,
            settings.dispatch_radius_km,
            count=15,
            capacities=capacities if capacities else None,
        )

        if not candidates:
            # Expand radius slightly if nothing found on first retry
            if attempts >= 2:
                candidates = await store.nearest_riders(
                    pickup_lat,
                    pickup_lng,
                    settings.dispatch_radius_km * 3.0,
                    count=15,
                    capacities=capacities if capacities else None,
                )

        if not candidates:
            async with write_lock():
                async with SessionLocal() as db:
                    order = await db.get(Order, order_id)
                    if not order or order.status != "READY" or order.rider_id:
                        self.in_flight.discard(order_id)
                        return
                    order.dispatch_attempts += 1
                    order.updated_at = datetime.now(timezone.utc)
                    await db.commit()
            backoff = min(2.0, settings.dispatch_retry_delay_seconds * (1.0 + 0.15 * min(attempts, 10)))
            asyncio.create_task(self._requeue_later(order_id, backoff))
            return

        # Offer sequentially to top scored candidates with fast wake/poll
        assigned = False
        for cand in candidates:
            rider_id = cand["rider_id"]
            # Check again that order still needs a rider
            async with SessionLocal() as db:
                refreshed = await db.get(Order, order_id)
                if not refreshed or refreshed.status != "READY" or refreshed.rider_id:
                    self.in_flight.discard(order_id)
                    return

            offer_id = f"off_{uuid.uuid4().hex[:12]}"
            wake_event = asyncio.Event()
            self._offer_wake[order_id] = wake_event
            await store.create_offer(offer_id, order_id, rider_id, ttl_seconds=settings.offer_ttl_seconds)
            self.metrics.offers_sent += 1

            # Wait up to offer_wait_seconds (default 30s per M4) for accept/reject, waking immediately on signal
            deadline = time.monotonic() + min(settings.offer_ttl_seconds, settings.offer_wait_seconds)
            while time.monotonic() < deadline:
                remaining = deadline - time.monotonic()
                wait_for = min(settings.offer_poll_interval_seconds, max(0.01, remaining))
                try:
                    await asyncio.wait_for(wake_event.wait(), timeout=wait_for)
                    break
                except asyncio.TimeoutError:
                    pass
                async with SessionLocal() as check_db:
                    chk = await check_db.get(Order, order_id)
                    if not chk or chk.status != "READY" or chk.rider_id:
                        assigned = True
                        break

            self._offer_wake.pop(order_id, None)
            if assigned:
                break

            async with SessionLocal() as check_db:
                chk = await check_db.get(Order, order_id)
                if not chk or chk.status != "READY" or chk.rider_id:
                    assigned = True
                    break

            if not wake_event.is_set():
                self.metrics.offers_expired += 1

        if assigned:
            self.in_flight.discard(order_id)
            return

        # Requeue for next wave if still unassigned
        async with write_lock():
            async with SessionLocal() as db:
                order = await db.get(Order, order_id)
                if not order or order.status != "READY" or order.rider_id:
                    self.in_flight.discard(order_id)
                    return
                order.dispatch_attempts += 1
                order.updated_at = datetime.now(timezone.utc)
                await db.commit()
        backoff = min(2.0, settings.dispatch_retry_delay_seconds)
        asyncio.create_task(self._requeue_later(order_id, backoff))


dispatch_engine = DispatchEngine()
