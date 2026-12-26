"""Multi-stage road-factor ETA engine with EWMA smoothed speed and confidence scoring."""

from datetime import datetime, timezone
from typing import Any
from app.config import settings
from app.db import Order
from app.store import haversine_km


def _travel_seconds(distance_km: float, speed_kmh: float) -> int:
    road_km = distance_km * settings.road_factor
    safe_speed = min(55.0, max(10.0, speed_kmh))
    return max(30, int(round((road_km / safe_speed) * 3600.0)))


def compute_eta(order: Order, rider_loc: dict[str, Any] | None = None) -> dict[str, Any]:
    """Calculates stage-aware ETA, remaining distance, speed used, and confidence."""
    now = datetime.now(timezone.utc)
    pickup_to_drop_km = haversine_km(order.pickup_lat, order.pickup_lng, order.dropoff_lat, order.dropoff_lng)
    speed_kmh = settings.city_avg_speed_kmh
    confidence = "low"

    if rider_loc and rider_loc.get("speed_kmh"):
        speed_kmh = min(55.0, max(10.0, float(rider_loc["speed_kmh"])))

    if order.status == "DELIVERED":
        return {
            "eta_seconds": 0,
            "distance_remaining_km": 0.0,
            "route_speed_kmh": round(speed_kmh, 1),
            "eta_confidence": "high",
            "stage": "DELIVERED",
            "breakdown_seconds": {"prep": 0, "to_pickup": 0, "to_dropoff": 0, "handover": 0},
        }

    if order.status == "CANCELLED":
        return {
            "eta_seconds": None,
            "distance_remaining_km": None,
            "route_speed_kmh": None,
            "eta_confidence": "none",
            "stage": "CANCELLED",
            "breakdown_seconds": None,
        }

    to_drop_sec = _travel_seconds(pickup_to_drop_km, speed_kmh)

    if order.status in ("PLACED", "ACCEPTED"):
        elapsed = 0
        anchor = order.accepted_at or order.created_at
        if anchor:
            if anchor.tzinfo is None:
                anchor = anchor.replace(tzinfo=timezone.utc)
            elapsed = max(0, int((now - anchor).total_seconds()))
        prep_remaining = max(120, settings.default_prep_seconds - elapsed)
        dispatch_buffer = 120 if order.status == "PLACED" else 60
        total_sec = prep_remaining + dispatch_buffer + to_drop_sec + settings.dropoff_handover_seconds
        return {
            "eta_seconds": total_sec,
            "distance_remaining_km": round(pickup_to_drop_km * settings.road_factor, 2),
            "route_speed_kmh": round(speed_kmh, 1),
            "eta_confidence": "low" if order.status == "PLACED" else "medium",
            "stage": "PREPARING" if order.status == "ACCEPTED" else "AWAITING_CONFIRMATION",
            "breakdown_seconds": {
                "prep": prep_remaining,
                "to_pickup": dispatch_buffer,
                "to_dropoff": to_drop_sec,
                "handover": settings.dropoff_handover_seconds,
            },
        }

    if order.status == "READY":
        if order.rider_id and rider_loc:
            rider_to_pickup_km = haversine_km(rider_loc["lat"], rider_loc["lng"], order.pickup_lat, order.pickup_lng)
            to_pickup_sec = _travel_seconds(rider_to_pickup_km, speed_kmh)
            is_online = bool(rider_loc.get("online", True))
            confidence = "high" if is_online else "low"
            total_sec = to_pickup_sec + settings.pickup_handover_seconds + to_drop_sec + settings.dropoff_handover_seconds
            return {
                "eta_seconds": total_sec,
                "distance_remaining_km": round((rider_to_pickup_km + pickup_to_drop_km) * settings.road_factor, 2),
                "route_speed_kmh": round(speed_kmh, 1),
                "eta_confidence": confidence,
                "stage": "RIDER_EN_ROUTE_TO_PICKUP",
                "breakdown_seconds": {
                    "prep": 0,
                    "to_pickup": to_pickup_sec,
                    "to_dropoff": to_drop_sec,
                    "handover": settings.pickup_handover_seconds + settings.dropoff_handover_seconds,
                },
            }
        # Ready but no rider assigned yet
        wait_sec = 180
        total_sec = wait_sec + settings.pickup_handover_seconds + to_drop_sec + settings.dropoff_handover_seconds
        return {
            "eta_seconds": total_sec,
            "distance_remaining_km": round(pickup_to_drop_km * settings.road_factor, 2),
            "route_speed_kmh": round(speed_kmh, 1),
            "eta_confidence": "low",
            "stage": "AWAITING_RIDER",
            "breakdown_seconds": {
                "prep": 0,
                "to_pickup": wait_sec,
                "to_dropoff": to_drop_sec,
                "handover": settings.pickup_handover_seconds + settings.dropoff_handover_seconds,
            },
        }

    # PICKED_UP
    if rider_loc:
        rider_to_drop_km = haversine_km(rider_loc["lat"], rider_loc["lng"], order.dropoff_lat, order.dropoff_lng)
        if rider_to_drop_km < 0.05:
            # Rider has essentially arrived at the dropoff
            return {
                "eta_seconds": 30,
                "distance_remaining_km": round(rider_to_drop_km, 3),
                "route_speed_kmh": round(speed_kmh, 1),
                "eta_confidence": "high" if rider_loc.get("online", True) else "medium",
                "stage": "ARRIVING",
                "breakdown_seconds": {"prep": 0, "to_pickup": 0, "to_dropoff": 0, "handover": 30},
            }
        drive_sec = _travel_seconds(rider_to_drop_km, speed_kmh)
        return {
            "eta_seconds": drive_sec + settings.dropoff_handover_seconds,
            "distance_remaining_km": round(rider_to_drop_km * settings.road_factor, 2),
            "route_speed_kmh": round(speed_kmh, 1),
            "eta_confidence": "high" if rider_loc.get("online", True) else "low",
            "stage": "OUT_FOR_DELIVERY",
            "breakdown_seconds": {
                "prep": 0,
                "to_pickup": 0,
                "to_dropoff": drive_sec,
                "handover": settings.dropoff_handover_seconds,
            },
        }

    # Fallback when rider GPS hasn't been received yet
    return {
        "eta_seconds": to_drop_sec + settings.dropoff_handover_seconds,
        "distance_remaining_km": round(pickup_to_drop_km * settings.road_factor, 2),
        "route_speed_kmh": round(speed_kmh, 1),
        "eta_confidence": "low",
        "stage": "OUT_FOR_DELIVERY",
        "breakdown_seconds": {
            "prep": 0,
            "to_pickup": 0,
            "to_dropoff": to_drop_sec,
            "handover": settings.dropoff_handover_seconds,
        },
    }
