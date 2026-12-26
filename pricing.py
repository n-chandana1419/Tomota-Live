"""Bonus: Surge-aware assignment & 2-order route batching compatibility engine."""

import math
from typing import Any
from app.config import settings
from app.store import haversine_km


def compute_surge_snapshot(demand_orders: int, available_riders: int) -> dict[str, Any]:
    """Calculates dynamic demand/supply surge multiplier for a delivery zone."""
    safe_supply = max(1, available_riders)
    ratio = demand_orders / safe_supply

    if ratio < 0.8:
        mult, level = 1.0, "NORMAL"
    elif ratio < 1.2:
        mult, level = 1.15, "ELEVATED"
    elif ratio < 1.8:
        mult, level = 1.35, "HIGH"
    elif ratio < 2.5:
        mult, level = 1.75, "SURGE"
    else:
        mult, level = min(settings.surge_max_multiplier, 2.2), "PEAK_SURGE"

    mult = round(min(settings.surge_max_multiplier, max(1.0, mult)), 2)
    return {
        "surge_multiplier": mult,
        "surge_level": level,
        "demand_orders": demand_orders,
        "available_riders": available_riders,
        "demand_supply_ratio": round(ratio, 2),
        "batching_preferred": mult >= settings.surge_batch_boost_threshold,
        "rider_bonus_pct": int(round((mult - 1.0) * 100)),
        "dispatch_radius_km": round(settings.dispatch_radius_km * (1.3 if mult >= 1.35 else 1.0), 2),
    }


def _direction_vector(lat1: float, lng1: float, lat2: float, lng2: float) -> tuple[float, float]:
    # Local equirectangular projection (accurate over city delivery distances)
    cos_lat = math.cos(math.radians((lat1 + lat2) / 2.0))
    return (lng2 - lng1) * cos_lat, (lat2 - lat1)


def direction_similarity(
    a_pick: tuple[float, float],
    a_drop: tuple[float, float],
    b_pick: tuple[float, float],
    b_drop: tuple[float, float],
) -> float:
    """Cosine similarity in [-1, 1] comparing two orders' pickup->dropoff vectors."""
    ax, ay = _direction_vector(a_pick[0], a_pick[1], a_drop[0], a_drop[1])
    bx, by = _direction_vector(b_pick[0], b_pick[1], b_drop[0], b_drop[1])
    na = math.hypot(ax, ay)
    nb = math.hypot(bx, by)
    if na < 1e-6 or nb < 1e-6:
        return 1.0  # very short/co-located order is compatible with any heading
    return round((ax * bx + ay * by) / (na * nb), 3)


def evaluate_batch_compatibility(
    existing_order: dict[str, Any],
    new_order: dict[str, Any],
) -> dict[str, Any]:
    """Determines whether 2 orders can share one rider route within detour limits."""
    p1 = (existing_order["pickup_lat"], existing_order["pickup_lng"])
    d1 = (existing_order["dropoff_lat"], existing_order["dropoff_lng"])
    p2 = (new_order["pickup_lat"], new_order["pickup_lng"])
    d2 = (new_order["dropoff_lat"], new_order["dropoff_lng"])

    pickup_gap_km = haversine_km(p1[0], p1[1], p2[0], p2[1])
    dropoff_gap_km = haversine_km(d1[0], d1[1], d2[0], d2[1])
    sim = direction_similarity(p1, d1, p2, d2)

    # Compare separate trips vs. batched 4-stop route: P1 -> P2 -> D1 -> D2 or P1 -> P2 -> D2 -> D1
    direct_1 = haversine_km(p1[0], p1[1], d1[0], d1[1])
    direct_2 = haversine_km(p2[0], p2[1], d2[0], d2[1])
    batched_a = pickup_gap_km + haversine_km(p2[0], p2[1], d1[0], d1[1]) + dropoff_gap_km
    batched_b = pickup_gap_km + direct_2 + dropoff_gap_km
    best_batched = min(batched_a, batched_b)
    drop_order = [existing_order["id"], new_order["id"]] if batched_a <= batched_b else [new_order["id"], existing_order["id"]]
    detour_km = max(0.0, best_batched - direct_1)
    saved_km = max(0.0, (direct_1 + direct_2) - best_batched)

    compatible = (
        settings.batching_enabled
        and pickup_gap_km <= settings.batch_pickup_radius_km
        and detour_km <= settings.batch_max_detour_km
        and sim >= settings.batch_min_direction_similarity
    )
    # Lower score is better for dispatch ranking
    score_bonus = round(max(0.0, 1.2 - 0.35 * detour_km + 0.5 * sim), 3) if compatible else 0.0
    return {
        "compatible": compatible,
        "pickup_gap_km": round(pickup_gap_km, 3),
        "dropoff_gap_km": round(dropoff_gap_km, 3),
        "detour_km": round(detour_km, 3),
        "distance_saved_km": round(saved_km, 3),
        "route_similarity": sim,
        "score_bonus": score_bonus,
        "dropoff_sequence": drop_order,
    }


def build_optimized_route(rider_loc: dict[str, Any] | None, active_orders: list[dict[str, Any]]) -> dict[str, Any]:
    """Builds a multi-stop pickup -> dropoff stop sequence for 1 or 2 batched orders."""
    if not active_orders:
        return {"batched": False, "stops": [], "total_distance_km": 0.0}

    start = (rider_loc["lat"], rider_loc["lng"]) if rider_loc else (active_orders[0]["pickup_lat"], active_orders[0]["pickup_lng"])
    stops: list[dict[str, Any]] = []

    if len(active_orders) == 1:
        o = active_orders[0]
        if o["status"] == "READY":
            stops.append({"type": "PICKUP", "order_id": o["id"], "lat": o["pickup_lat"], "lng": o["pickup_lng"]})
        stops.append({"type": "DROPOFF", "order_id": o["id"], "lat": o["dropoff_lat"], "lng": o["dropoff_lng"]})
    else:
        # Order pending pickups nearest-first, then dropoffs nearest-first
        pickups = [o for o in active_orders if o["status"] == "READY"]
        cur = start
        remaining_p = pickups[:]
        while remaining_p:
            nxt = min(remaining_p, key=lambda x: haversine_km(cur[0], cur[1], x["pickup_lat"], x["pickup_lng"]))
            remaining_p.remove(nxt)
            stops.append({"type": "PICKUP", "order_id": nxt["id"], "lat": nxt["pickup_lat"], "lng": nxt["pickup_lng"]})
            cur = (nxt["pickup_lat"], nxt["pickup_lng"])
        remaining_d = active_orders[:]
        while remaining_d:
            nxt = min(remaining_d, key=lambda x: haversine_km(cur[0], cur[1], x["dropoff_lat"], x["dropoff_lng"]))
            remaining_d.remove(nxt)
            stops.append({"type": "DROPOFF", "order_id": nxt["id"], "lat": nxt["dropoff_lat"], "lng": nxt["dropoff_lng"]})
            cur = (nxt["dropoff_lat"], nxt["dropoff_lng"])

    total_km = 0.0
    cur = start
    for s in stops:
        total_km += haversine_km(cur[0], cur[1], s["lat"], s["lng"])
        cur = (s["lat"], s["lng"])

    return {
        "batched": len(active_orders) >= 2,
        "order_count": len(active_orders),
        "stops": stops,
        "total_distance_km": round(total_km * settings.road_factor, 2),
    }
