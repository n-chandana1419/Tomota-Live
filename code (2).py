import json
import math
import time
import redis.asyncio as redis
from app.config import settings

r = redis.from_url(settings.redis_url, decode_responses=True)

ACCEPT_OFFER_LUA = """
local offer_key = KEYS[1]
local lock_key = KEYS[2]
local active_load_key = KEYS[3]
local rider_id = ARGV[1]
local capacity = tonumber(ARGV[2])

local offer_raw = redis.call("GET", offer_key)
if not offer_raw then
  return {0, "OFFER_EXPIRED_OR_MISSING"}
end
local offer = cjson.decode(offer_raw)
if offer["rider_id"] ~= rider_id then
  return {0, "WRONG_RIDER"}
end
local order_id = offer["order_id"]

if redis.call("SET", lock_key, rider_id, "NX") == false then
  return {0, "ORDER_ALREADY_ASSIGNED"}
end

local current_load = tonumber(redis.call("GET", active_load_key) or "0")
if current_load >= capacity then
  redis.call("DEL", lock_key)
  return {0, "CAPACITY_EXCEEDED"}
end

redis.call("INCR", active_load_key)
redis.call("DEL", offer_key)
return {1, order_id}
"""


async def ping_rider_location(rider_id: str, lat: float, lng: float) -> None:
    await r.geoadd("riders:geo", (lng, lat, rider_id))
    await r.set(f"rider:alive:{rider_id}", str(time.time()), ex=settings.rider_offline_seconds)
    await r.set(f"rider:loc:{rider_id}", json.dumps({"lat": lat, "lng": lng, "ts": time.time()}))


async def get_rider_location(rider_id: str) -> dict | None:
    raw = await r.get(f"rider:loc:{rider_id}")
    return json.loads(raw) if raw else None


async def is_rider_online(rider_id: str) -> bool:
    return bool(await r.exists(f"rider:alive:{rider_id}"))


async def nearest_riders(lat: float, lng: float, radius_km: float, count: int = 20) -> list[str]:
    members = await r.geosearch(
        "riders:geo",
        longitude=lng,
        latitude=lat,
        radius=radius_km,
        unit="km",
        sort="ASC",
        count=count,
    )
    online = []
    for rider_id in members:
        if await is_rider_online(rider_id):
            online.append(rider_id)
    return online


async def create_offer(offer_id: str, order_id: str, rider_id: str) -> None:
    payload = json.dumps({"offer_id": offer_id, "order_id": order_id, "rider_id": rider_id})
    await r.set(f"offer:{offer_id}", payload, ex=settings.offer_ttl_seconds)
    await r.sadd(f"rider:offers:{rider_id}", offer_id)
    await r.publish(f"rider_offers:{rider_id}", payload)


async def list_rider_offers(rider_id: str) -> list[dict]:
    offer_ids = await r.smembers(f"rider:offers:{rider_id}")
    out = []
    for oid in offer_ids:
        raw = await r.get(f"offer:{oid}")
        if raw:
            data = json.loads(raw)
            out.append({"offer_id": data["offer_id"], "order_id": data["order_id"]})
        else:
            await r.srem(f"rider:offers:{rider_id}", oid)
    return out


async def atomic_accept_offer(offer_id: str, order_id: str, rider_id: str, capacity: int) -> tuple[bool, str]:
    res = await r.eval(
        ACCEPT_OFFER_LUA,
        3,
        f"offer:{offer_id}",
        f"order:assigned:{order_id}",
        f"rider:load:{rider_id}",
        rider_id,
        str(capacity),
    )
    await r.srem(f"rider:offers:{rider_id}", offer_id)
    return bool(res[0]), str(res[1])


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    earth_r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dlat = math.radians(lat2 - lat1)
    dlng = math.radians(lng2 - lng1)
    a = math.sin(dlat / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlng / 2) ** 2
    return 2 * earth_r * math.asin(math.sqrt(a))
