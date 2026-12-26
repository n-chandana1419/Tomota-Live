from app.db import Order
from app.redis_store import get_rider_location, haversine_km


def classify_delay(order: Order, rider_loc: dict | None) -> tuple[str, int | None]:
    eta_sec = None
    if rider_loc:
        dist_km = haversine_km(rider_loc["lat"], rider_loc["lng"], order.dropoff_lat, order.dropoff_lng)
        eta_sec = max(60, int((dist_km / 22.0) * 3600))
    if order.payment_status != "PAID":
        return "PAYMENT_PENDING", eta_sec
    if order.status in ("PLACED", "ACCEPTED"):
        return "KITCHEN_DELAY", eta_sec
    if order.status == "READY" and not order.rider_id:
        return "NO_RIDER_NEARBY", eta_sec
    if order.status == "PICKED_UP":
        return "TRAFFIC_OR_ROUTE", eta_sec
    return "ON_TRACK", eta_sec


async def answer_support_question(order: Order | None, question: str) -> dict:
    if not order:
        return {
            "answer": "I could not find that order in the database.",
            "status": None,
            "reason_code": "NOT_FOUND",
            "eta_seconds": None,
        }
    rider_loc = await get_rider_location(order.rider_id) if order.rider_id else None
    reason, eta_sec = classify_delay(order, rider_loc)
    q = question.lower()
    if "late" in q or "why" in q:
        msg = f"Order {order.id} is {order.status} (payment: {order.payment_status}); primary reason: {reason}."
    else:
        msg = f"Order {order.id} is currently {order.status}, assigned rider: {order.rider_id or 'unassigned'}."
    return {
        "answer": msg,
        "status": order.status,
        "rider_id": order.rider_id,
        "reason_code": reason,
        "eta_seconds": eta_sec,
    }
