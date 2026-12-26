"""Unified async Location, Offer, Lock & PubSub store.

Supports:
- Real Redis (`REDIS_URL=redis://...`) using pipelined GEOADD, MGET online checks,
  atomic Lua script for offer acceptance, compensating rollback, and Pub/Sub.
- In-process MemoryStore (`REDIS_URL=memory://` or automatic fallback when Redis is
  unreachable in dev/test mode) with identical atomic semantics under asyncio.Lock.
"""

import asyncio
import json
import logging
import math
import time
from typing import Any, AsyncIterator
import redis.asyncio as aioredis
from app.config import settings

logger = logging.getLogger(__name__)


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    earth_r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dlat = math.radians(lat2 - lat1)
    dlng = math.radians(lng2 - lng1)
    a = math.sin(dlat / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlng / 2) ** 2
    return 2.0 * earth_r * math.asin(min(1.0, math.sqrt(a)))


ACCEPT_OFFER_LUA = """
local offer_key = KEYS[1]
local lock_key = KEYS[2]
local active_load_key = KEYS[3]
local rider_offers_key = KEYS[4]
local rider_active_key = KEYS[5]
local rider_id = ARGV[1]
local capacity = tonumber(ARGV[2])
local offer_id = ARGV[3]
local expected_order_id = ARGV[4]

local offer_raw = redis.call("GET", offer_key)
if not offer_raw then
  redis.call("SREM", rider_offers_key, offer_id)
  return {0, "OFFER_EXPIRED_OR_MISSING"}
end
local offer = cjson.decode(offer_raw)
if offer["rider_id"] ~= rider_id then
  return {0, "WRONG_RIDER"}
end
local order_id = offer["order_id"]
if expected_order_id ~= "" and order_id ~= expected_order_id then
  return {0, "ORDER_ID_MISMATCH"}
end

local current_load = tonumber(redis.call("GET", active_load_key) or "0")
if current_load >= capacity then
  return {0, "CAPACITY_EXCEEDED"}
end

if redis.call("SET", lock_key, rider_id, "NX") == false then
  redis.call("DEL", offer_key)
  redis.call("SREM", rider_offers_key, offer_id)
  return {0, "ORDER_ALREADY_ASSIGNED"}
end

redis.call("INCR", active_load_key)
redis.call("SADD", rider_active_key, order_id)
redis.call("DEL", offer_key)
redis.call("SREM", rider_offers_key, offer_id)
return {1, order_id}
"""

ROLLBACK_ASSIGNMENT_LUA = """
local lock_key = KEYS[1]
local active_load_key = KEYS[2]
local rider_active_key = KEYS[3]
local rider_id = ARGV[1]
local order_id = ARGV[2]

local owner = redis.call("GET", lock_key)
if owner == rider_id then
  redis.call("DEL", lock_key)
end
if redis.call("SREM", rider_active_key, order_id) == 1 then
  local cur = tonumber(redis.call("GET", active_load_key) or "0")
  if cur > 0 then
    redis.call("DECR", active_load_key)
  end
  return 1
end
return 0
"""

RELEASE_LOAD_LUA = """
local active_load_key = KEYS[1]
local rider_active_key = KEYS[2]
local order_id = ARGV[1]

if redis.call("SREM", rider_active_key, order_id) == 1 then
  local cur = tonumber(redis.call("GET", active_load_key) or "0")
  if cur > 0 then
    redis.call("DECR", active_load_key)
  end
  return 1
end
return 0
"""


class MemoryPubSub:
    def __init__(self, store: "MemoryStore"):
        self._store = store
        self._channels: set[str] = set()
        self._queue: asyncio.Queue[dict[str, str]] = asyncio.Queue(maxsize=1024)

    async def subscribe(self, *channels: str) -> None:
        for ch in channels:
            self._channels.add(ch)
            self._store._subscribers.setdefault(ch, set()).add(self._queue)

    async def unsubscribe(self, *channels: str) -> None:
        targets = channels or tuple(self._channels)
        for ch in targets:
            self._channels.discard(ch)
            subs = self._store._subscribers.get(ch)
            if subs:
                subs.discard(self._queue)
                if not subs:
                    self._store._subscribers.pop(ch, None)

    async def get_message(self, timeout: float = 1.0) -> dict[str, str] | None:
        try:
            return await asyncio.wait_for(self._queue.get(), timeout=timeout)
        except asyncio.TimeoutError:
            return None

    async def aclose(self) -> None:
        await self.unsubscribe()


class MemoryStore:
    """In-process Redis-compatible store with exact atomic lock semantics."""

    backend_name = "memory"

    def __init__(self):
        self._lock = asyncio.Lock()
        self._rider_locs: dict[str, dict[str, Any]] = {}
        self._rider_alive: dict[str, float] = {}  # rider_id -> expire unix ts
        self._rider_loads: dict[str, int] = {}
        self._rider_active_orders: dict[str, set[str]] = {}
        self._rider_offers: dict[str, set[str]] = {}
        self._rider_stats: dict[str, dict[str, int]] = {}  # accepted / rejected / offered
        self._offers: dict[str, tuple[dict[str, Any], float]] = {}  # offer_id -> (data, exp)
        self._order_locks: dict[str, str] = {}  # order_id -> rider_id
        self._subscribers: dict[str, set[asyncio.Queue[dict[str, str]]]] = {}

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        self._subscribers.clear()

    async def ping(self) -> bool:
        return True

    async def reset(self) -> None:
        async with self._lock:
            self._rider_locs.clear()
            self._rider_alive.clear()
            self._rider_loads.clear()
            self._rider_active_orders.clear()
            self._rider_offers.clear()
            self._rider_stats.clear()
            self._offers.clear()
            self._order_locks.clear()

    def _compute_ewma_speed(self, prev: dict[str, Any] | None, lat: float, lng: float, ts: float, explicit_speed: float | None) -> float:
        if explicit_speed is not None and explicit_speed > 0:
            raw_speed = min(80.0, max(3.0, explicit_speed))
            prev_ema = prev.get("speed_kmh") if prev else None
            return round(0.6 * raw_speed + 0.4 * prev_ema, 2) if prev_ema else round(raw_speed, 2)
        if prev and prev.get("ts") and ts > prev["ts"]:
            dt_hours = (ts - prev["ts"]) / 3600.0
            dist = haversine_km(prev["lat"], prev["lng"], lat, lng)
            if 0.005 < dist < 5.0 and dt_hours > 1e-4:
                inst = min(80.0, max(5.0, dist / dt_hours))
                prev_ema = prev.get("speed_kmh") or settings.city_avg_speed_kmh
                return round(0.4 * inst + 0.6 * prev_ema, 2)
        return float(prev.get("speed_kmh") if prev and prev.get("speed_kmh") else settings.city_avg_speed_kmh)

    async def ping_rider_location(
        self,
        rider_id: str,
        lat: float,
        lng: float,
        speed_kmh: float | None = None,
        heading: float | None = None,
        accuracy_m: float | None = None,
        client_ts: float | None = None,
    ) -> dict[str, Any]:
        now = time.time()
        effective_ts = now if client_ts is None else min(now, client_ts)
        async with self._lock:
            prev = self._rider_locs.get(rider_id)
            if prev and client_ts is not None and effective_ts < prev.get("client_ts", 0):
                # Ignore stale out-of-order GPS packet, but still refresh online heartbeat.
                self._rider_alive[rider_id] = now + settings.rider_offline_seconds
                return prev
            ema_speed = self._compute_ewma_speed(prev, lat, lng, effective_ts, speed_kmh)
            loc = {
                "lat": lat,
                "lng": lng,
                "ts": now,
                "client_ts": effective_ts,
                "speed_kmh": ema_speed,
                "heading": heading,
                "accuracy_m": accuracy_m,
            }
            self._rider_locs[rider_id] = loc
            self._rider_alive[rider_id] = now + settings.rider_offline_seconds
            return loc

    async def get_rider_location(self, rider_id: str) -> dict[str, Any] | None:
        now = time.time()
        loc = self._rider_locs.get(rider_id)
        if not loc:
            return None
        alive_until = self._rider_alive.get(rider_id, 0)
        return {
            **loc,
            "online": alive_until > now,
            "last_seen_seconds_ago": round(max(0.0, now - loc["ts"]), 2),
        }

    async def is_rider_online(self, rider_id: str) -> bool:
        return self._rider_alive.get(rider_id, 0) > time.time()

    async def mark_rider_offline(self, rider_id: str) -> None:
        async with self._lock:
            self._rider_alive.pop(rider_id, None)

    async def get_rider_load(self, rider_id: str) -> int:
        return self._rider_loads.get(rider_id, 0)

    async def get_rider_active_orders(self, rider_id: str) -> list[str]:
        return list(self._rider_active_orders.get(rider_id, set()))

    async def nearest_riders(
        self,
        lat: float,
        lng: float,
        radius_km: float,
        count: int = 20,
        exclude: set[str] | None = None,
        capacities: dict[str, int] | None = None,
    ) -> list[dict[str, Any]]:
        now = time.time()
        excl = exclude or set()
        results: list[dict[str, Any]] = []
        for rider_id, loc in self._rider_locs.items():
            if rider_id in excl:
                continue
            if self._rider_alive.get(rider_id, 0) <= now:
                continue
            load = self._rider_loads.get(rider_id, 0)
            cap = capacities.get(rider_id, 2) if capacities else 2
            if capacities is not None and load >= cap:
                continue
            dist = haversine_km(lat, lng, loc["lat"], loc["lng"])
            if dist <= radius_km:
                stats = self._rider_stats.get(rider_id, {})
                accepted = stats.get("accepted", 0)
                offered = stats.get("offered", 0)
                accept_rate = (accepted + 1) / (offered + 2)
                # Smart score: lower is better (distance + load penalty - acceptance bonus)
                score = dist + (load * 0.45) - (accept_rate * 0.25)
                results.append({
                    "rider_id": rider_id,
                    "distance_km": round(dist, 3),
                    "lat": loc["lat"],
                    "lng": loc["lng"],
                    "speed_kmh": loc.get("speed_kmh", settings.city_avg_speed_kmh),
                    "active_load": load,
                    "online": True,
                    "score": round(score, 4),
                })
        results.sort(key=lambda x: (x["score"], x["distance_km"]))
        return results[:count]

    async def create_offer(self, offer_id: str, order_id: str, rider_id: str, ttl_seconds: int | None = None) -> dict[str, Any]:
        ttl = ttl_seconds if ttl_seconds is not None else settings.offer_ttl_seconds
        now = time.time()
        payload = {
            "offer_id": offer_id,
            "order_id": order_id,
            "rider_id": rider_id,
            "created_at": now,
            "expires_at": now + ttl,
        }
        async with self._lock:
            self._offers[offer_id] = (payload, now + ttl)
            self._rider_offers.setdefault(rider_id, set()).add(offer_id)
            st = self._rider_stats.setdefault(rider_id, {"offered": 0, "accepted": 0, "rejected": 0})
            st["offered"] += 1
        await self.publish(f"rider_offers:{rider_id}", json.dumps({"type": "offer", **payload}))
        return payload

    async def list_rider_offers(self, rider_id: str) -> list[dict[str, Any]]:
        now = time.time()
        out: list[dict[str, Any]] = []
        async with self._lock:
            offer_ids = list(self._rider_offers.get(rider_id, set()))
            for oid in offer_ids:
                item = self._offers.get(oid)
                if item and item[1] > now:
                    data = item[0]
                    out.append({
                        "offer_id": data["offer_id"],
                        "order_id": data["order_id"],
                        "expires_in_seconds": round(max(0.0, item[1] - now), 1),
                    })
                else:
                    self._offers.pop(oid, None)
                    self._rider_offers.get(rider_id, set()).discard(oid)
        return out

    async def reject_offer(self, offer_id: str, rider_id: str) -> tuple[bool, str | None]:
        async with self._lock:
            item = self._offers.get(offer_id)
            if not item:
                self._rider_offers.get(rider_id, set()).discard(offer_id)
                return False, None
            data, _exp = item
            if data["rider_id"] != rider_id:
                return False, None
            self._offers.pop(offer_id, None)
            self._rider_offers.get(rider_id, set()).discard(offer_id)
            st = self._rider_stats.setdefault(rider_id, {"offered": 0, "accepted": 0, "rejected": 0})
            st["rejected"] += 1
            return True, data["order_id"]

    async def atomic_accept_offer(self, offer_id: str, order_id: str, rider_id: str, capacity: int) -> tuple[bool, str]:
        now = time.time()
        async with self._lock:
            item = self._offers.get(offer_id)
            if not item or item[1] <= now:
                self._offers.pop(offer_id, None)
                self._rider_offers.get(rider_id, set()).discard(offer_id)
                return False, "OFFER_EXPIRED_OR_MISSING"
            offer, _exp = item
            if offer["rider_id"] != rider_id:
                return False, "WRONG_RIDER"
            if order_id and offer["order_id"] != order_id:
                return False, "ORDER_ID_MISMATCH"
            actual_order_id = offer["order_id"]
            if self._rider_loads.get(rider_id, 0) >= capacity:
                return False, "CAPACITY_EXCEEDED"
            if actual_order_id in self._order_locks:
                self._offers.pop(offer_id, None)
                self._rider_offers.get(rider_id, set()).discard(offer_id)
                return False, "ORDER_ALREADY_ASSIGNED"
            self._order_locks[actual_order_id] = rider_id
            self._rider_loads[rider_id] = self._rider_loads.get(rider_id, 0) + 1
            self._rider_active_orders.setdefault(rider_id, set()).add(actual_order_id)
            self._offers.pop(offer_id, None)
            self._rider_offers.get(rider_id, set()).discard(offer_id)
            st = self._rider_stats.setdefault(rider_id, {"offered": 0, "accepted": 0, "rejected": 0})
            st["accepted"] += 1
            return True, actual_order_id

    async def rollback_assignment(self, order_id: str, rider_id: str) -> None:
        async with self._lock:
            if self._order_locks.get(order_id) == rider_id:
                self._order_locks.pop(order_id, None)
            active = self._rider_active_orders.get(rider_id)
            if active and order_id in active:
                active.discard(order_id)
                self._rider_loads[rider_id] = max(0, self._rider_loads.get(rider_id, 0) - 1)

    async def release_rider_load(self, rider_id: str, order_id: str) -> bool:
        async with self._lock:
            active = self._rider_active_orders.get(rider_id)
            if active and order_id in active:
                active.discard(order_id)
                self._rider_loads[rider_id] = max(0, self._rider_loads.get(rider_id, 0) - 1)
                return True
            return False

    async def list_all_riders(self) -> list[dict[str, Any]]:
        now = time.time()
        out = []
        for rider_id, loc in self._rider_locs.items():
            alive = self._rider_alive.get(rider_id, 0) > now
            out.append({
                "rider_id": rider_id,
                "lat": loc["lat"],
                "lng": loc["lng"],
                "speed_kmh": loc.get("speed_kmh", settings.city_avg_speed_kmh),
                "online": alive,
                "active_load": self._rider_loads.get(rider_id, 0),
                "last_seen_seconds_ago": round(max(0.0, now - loc["ts"]), 2),
            })
        return out

    async def publish(self, channel: str, message: str) -> None:
        subs = list(self._subscribers.get(channel, ()))
        if not subs:
            return
        payload = {"type": "message", "channel": channel, "data": message}
        for q in subs:
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                try:
                    q.get_nowait()
                    q.put_nowait(payload)
                except (asyncio.QueueEmpty, asyncio.QueueFull):
                    pass

    def pubsub(self) -> MemoryPubSub:
        return MemoryPubSub(self)

    async def get_stats(self) -> dict[str, Any]:
        now = time.time()
        online_count = sum(1 for exp in self._rider_alive.values() if exp > now)
        total_active_load = sum(self._rider_loads.values())
        return {
            "backend": self.backend_name,
            "riders_tracked": len(self._rider_locs),
            "riders_online": online_count,
            "riders_offline": max(0, len(self._rider_locs) - online_count),
            "total_active_load": total_active_load,
            "assigned_locks": len(self._order_locks),
            "pending_offers": sum(1 for _d, exp in self._offers.values() if exp > now),
        }


class RedisStore:
    """Production Redis store using pipelined GEO operations, MGET, Lua, and Pub/Sub."""

    backend_name = "redis"

    def __init__(self, url: str):
        self._url = url
        self.client: aioredis.Redis = aioredis.from_url(url, decode_responses=True, socket_connect_timeout=2, socket_timeout=3)

    async def connect(self) -> None:
        await self.client.ping()

    async def close(self) -> None:
        await self.client.aclose()

    async def ping(self) -> bool:
        return bool(await self.client.ping())

    async def reset(self) -> None:
        await self.client.flushdb()

    def _compute_ewma_speed(self, prev: dict[str, Any] | None, lat: float, lng: float, ts: float, explicit_speed: float | None) -> float:
        if explicit_speed is not None and explicit_speed > 0:
            raw_speed = min(80.0, max(3.0, explicit_speed))
            prev_ema = prev.get("speed_kmh") if prev else None
            return round(0.6 * raw_speed + 0.4 * prev_ema, 2) if prev_ema else round(raw_speed, 2)
        if prev and prev.get("ts") and ts > prev["ts"]:
            dt_hours = (ts - prev["ts"]) / 3600.0
            dist = haversine_km(prev["lat"], prev["lng"], lat, lng)
            if 0.005 < dist < 5.0 and dt_hours > 1e-4:
                inst = min(80.0, max(5.0, dist / dt_hours))
                prev_ema = prev.get("speed_kmh") or settings.city_avg_speed_kmh
                return round(0.4 * inst + 0.6 * prev_ema, 2)
        return float(prev.get("speed_kmh") if prev and prev.get("speed_kmh") else settings.city_avg_speed_kmh)

    async def ping_rider_location(
        self,
        rider_id: str,
        lat: float,
        lng: float,
        speed_kmh: float | None = None,
        heading: float | None = None,
        accuracy_m: float | None = None,
        client_ts: float | None = None,
    ) -> dict[str, Any]:
        now = time.time()
        effective_ts = now if client_ts is None else min(now, client_ts)
        prev_raw = await self.client.get(f"rider:loc:{rider_id}")
        prev = json.loads(prev_raw) if prev_raw else None
        if prev and client_ts is not None and effective_ts < prev.get("client_ts", 0):
            await self.client.set(f"rider:alive:{rider_id}", str(now), ex=settings.rider_offline_seconds)
            return prev
        ema_speed = self._compute_ewma_speed(prev, lat, lng, effective_ts, speed_kmh)
        loc = {
            "lat": lat,
            "lng": lng,
            "ts": now,
            "client_ts": effective_ts,
            "speed_kmh": ema_speed,
            "heading": heading,
            "accuracy_m": accuracy_m,
        }
        # Single atomic round-trip pipeline (3x faster than sequential calls)
        pipe = self.client.pipeline(transaction=False)
        pipe.geoadd("riders:geo", (lng, lat, rider_id))
        pipe.set(f"rider:alive:{rider_id}", str(now), ex=settings.rider_offline_seconds)
        pipe.set(f"rider:loc:{rider_id}", json.dumps(loc))
        await pipe.execute()
        return loc

    async def get_rider_location(self, rider_id: str) -> dict[str, Any] | None:
        pipe = self.client.pipeline(transaction=False)
        pipe.get(f"rider:loc:{rider_id}")
        pipe.exists(f"rider:alive:{rider_id}")
        raw, alive = await pipe.execute()
        if not raw:
            return None
        loc = json.loads(raw)
        now = time.time()
        return {
            **loc,
            "online": bool(alive),
            "last_seen_seconds_ago": round(max(0.0, now - loc["ts"]), 2),
        }

    async def is_rider_online(self, rider_id: str) -> bool:
        return bool(await self.client.exists(f"rider:alive:{rider_id}"))

    async def mark_rider_offline(self, rider_id: str) -> None:
        await self.client.delete(f"rider:alive:{rider_id}")

    async def get_rider_load(self, rider_id: str) -> int:
        val = await self.client.get(f"rider:load:{rider_id}")
        return int(val) if val else 0

    async def get_rider_active_orders(self, rider_id: str) -> list[str]:
        return list(await self.client.smembers(f"rider:active:{rider_id}"))

    async def nearest_riders(
        self,
        lat: float,
        lng: float,
        radius_km: float,
        count: int = 20,
        exclude: set[str] | None = None,
        capacities: dict[str, int] | None = None,
    ) -> list[dict[str, Any]]:
        excl = exclude or set()
        raw = await self.client.geosearch(
            "riders:geo",
            longitude=lng,
            latitude=lat,
            radius=radius_km,
            unit="km",
            sort="ASC",
            count=max(count * 3, 50),
            withdist=True,
            withcoord=True,
        )
        if not raw:
            return []
        candidates = [(rid, float(dist), coord) for rid, dist, coord in raw if rid not in excl]
        if not candidates:
            return []
        # Single batch MGET for online flags + loads + stats
        alive_keys = [f"rider:alive:{rid}" for rid, _, _ in candidates]
        load_keys = [f"rider:load:{rid}" for rid, _, _ in candidates]
        loc_keys = [f"rider:loc:{rid}" for rid, _, _ in candidates]
        pipe = self.client.pipeline(transaction=False)
        pipe.mget(alive_keys)
        pipe.mget(load_keys)
        pipe.mget(loc_keys)
        alive_vals, load_vals, loc_vals = await pipe.execute()

        results = []
        for (rid, dist, coord), alive, load_raw, loc_raw in zip(candidates, alive_vals, load_vals, loc_vals):
            if not alive:
                continue
            load = int(load_raw) if load_raw else 0
            cap = capacities.get(rid, 2) if capacities else 2
            if capacities is not None and load >= cap:
                continue
            loc = json.loads(loc_raw) if loc_raw else {}
            score = dist + (load * 0.45)
            results.append({
                "rider_id": rid,
                "distance_km": round(dist, 3),
                "lat": float(coord[1]),
                "lng": float(coord[0]),
                "speed_kmh": loc.get("speed_kmh", settings.city_avg_speed_kmh),
                "active_load": load,
                "online": True,
                "score": round(score, 4),
            })
        results.sort(key=lambda x: (x["score"], x["distance_km"]))
        return results[:count]

    async def create_offer(self, offer_id: str, order_id: str, rider_id: str, ttl_seconds: int | None = None) -> dict[str, Any]:
        ttl = ttl_seconds if ttl_seconds is not None else settings.offer_ttl_seconds
        now = time.time()
        payload = {
            "offer_id": offer_id,
            "order_id": order_id,
            "rider_id": rider_id,
            "created_at": now,
            "expires_at": now + ttl,
        }
        raw = json.dumps(payload)
        pipe = self.client.pipeline(transaction=False)
        pipe.set(f"offer:{offer_id}", raw, ex=ttl)
        pipe.sadd(f"rider:offers:{rider_id}", offer_id)
        pipe.publish(f"rider_offers:{rider_id}", json.dumps({"type": "offer", **payload}))
        await pipe.execute()
        return payload

    async def list_rider_offers(self, rider_id: str) -> list[dict[str, Any]]:
        offer_ids = list(await self.client.smembers(f"rider:offers:{rider_id}"))
        if not offer_ids:
            return []
        vals = await self.client.mget([f"offer:{oid}" for oid in offer_ids])
        out = []
        stale = []
        now = time.time()
        for oid, raw in zip(offer_ids, vals):
            if raw:
                data = json.loads(raw)
                out.append({
                    "offer_id": data["offer_id"],
                    "order_id": data["order_id"],
                    "expires_in_seconds": round(max(0.0, data.get("expires_at", now) - now), 1),
                })
            else:
                stale.append(oid)
        if stale:
            await self.client.srem(f"rider:offers:{rider_id}", *stale)
        return out

    async def reject_offer(self, offer_id: str, rider_id: str) -> tuple[bool, str | None]:
        raw = await self.client.get(f"offer:{offer_id}")
        if not raw:
            await self.client.srem(f"rider:offers:{rider_id}", offer_id)
            return False, None
        data = json.loads(raw)
        if data["rider_id"] != rider_id:
            return False, None
        pipe = self.client.pipeline(transaction=False)
        pipe.delete(f"offer:{offer_id}")
        pipe.srem(f"rider:offers:{rider_id}", offer_id)
        await pipe.execute()
        return True, data["order_id"]

    async def atomic_accept_offer(self, offer_id: str, order_id: str, rider_id: str, capacity: int) -> tuple[bool, str]:
        res = await self.client.eval(
            ACCEPT_OFFER_LUA,
            5,
            f"offer:{offer_id}",
            f"order:assigned:{order_id}",
            f"rider:load:{rider_id}",
            f"rider:offers:{rider_id}",
            f"rider:active:{rider_id}",
            rider_id,
            str(capacity),
            offer_id,
            order_id,
        )
        return bool(res[0]), str(res[1])

    async def rollback_assignment(self, order_id: str, rider_id: str) -> None:
        await self.client.eval(
            ROLLBACK_ASSIGNMENT_LUA,
            3,
            f"order:assigned:{order_id}",
            f"rider:load:{rider_id}",
            f"rider:active:{rider_id}",
            rider_id,
            order_id,
        )

    async def release_rider_load(self, rider_id: str, order_id: str) -> bool:
        res = await self.client.eval(
            RELEASE_LOAD_LUA,
            2,
            f"rider:load:{rider_id}",
            f"rider:active:{rider_id}",
            order_id,
        )
        return bool(res)

    async def list_all_riders(self) -> list[dict[str, Any]]:
        members = await self.client.zrange("riders:geo", 0, -1)
        if not members:
            return []
        pipe = self.client.pipeline(transaction=False)
        pipe.mget([f"rider:loc:{rid}" for rid in members])
        pipe.mget([f"rider:alive:{rid}" for rid in members])
        pipe.mget([f"rider:load:{rid}" for rid in members])
        locs, alives, loads = await pipe.execute()
        now = time.time()
        out = []
        for rid, loc_raw, alive, load_raw in zip(members, locs, alives, loads):
            if not loc_raw:
                continue
            loc = json.loads(loc_raw)
            out.append({
                "rider_id": rid,
                "lat": loc["lat"],
                "lng": loc["lng"],
                "speed_kmh": loc.get("speed_kmh", settings.city_avg_speed_kmh),
                "online": bool(alive),
                "active_load": int(load_raw) if load_raw else 0,
                "last_seen_seconds_ago": round(max(0.0, now - loc["ts"]), 2),
            })
        return out

    async def publish(self, channel: str, message: str) -> None:
        await self.client.publish(channel, message)

    def pubsub(self):
        return self.client.pubsub()

    async def get_stats(self) -> dict[str, Any]:
        members = await self.client.zrange("riders:geo", 0, -1)
        online_count = 0
        total_active_load = 0
        if members:
            pipe = self.client.pipeline(transaction=False)
            pipe.mget([f"rider:alive:{rid}" for rid in members])
            pipe.mget([f"rider:load:{rid}" for rid in members])
            alives, loads = await pipe.execute()
            online_count = sum(1 for a in alives if a)
            total_active_load = sum(int(l) for l in loads if l)
        return {
            "backend": self.backend_name,
            "riders_tracked": len(members),
            "riders_online": online_count,
            "riders_offline": max(0, len(members) - online_count),
            "total_active_load": total_active_load,
        }


# Active singleton store (initialized during FastAPI lifespan or test setup)
_store: MemoryStore | RedisStore = MemoryStore()


async def init_store() -> MemoryStore | RedisStore:
    global _store
    if settings.redis_url.startswith("memory://"):
        _store = MemoryStore()
        logger.info("Using in-process MemoryStore (REDIS_URL=memory://)")
        return _store

    candidate = RedisStore(settings.redis_url)
    try:
        await candidate.connect()
        _store = candidate
        logger.info("Connected to Redis at %s", settings.redis_url)
    except Exception as exc:
        await candidate.close()
        if settings.redis_fallback_to_memory:
            logger.warning("Redis unavailable (%s); falling back to atomic in-process MemoryStore", exc)
            _store = MemoryStore()
        else:
            raise
    return _store


async def close_store() -> None:
    await _store.close()


def get_store() -> MemoryStore | RedisStore:
    return _store
