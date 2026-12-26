# Tests live WebSocket tracking & rider offer push
import json
import pytest
from starlette.testclient import TestClient
from app.main import app
from app.security import sign_webhook_payload


def test_websocket_order_track_and_rider_offers():
    # Uses the store/db already initialized by conftest without re-entering lifespan on a second loop
    tc = TestClient(app)
    tc.post("/api/eval/reset")
    actors = tc.post(
        "/api/eval/actors",
        json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 17.4486, "lng": 78.3908}, "rider_capacity": 2},
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    order = tc.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "ws-1"},
        json={"restaurant_id": rest["id"], "total": 299.0},
    ).json()
    oid = order["id"]

    # Unauthenticated rider offers WS rejected
    with pytest.raises(Exception):
        with tc.websocket_connect(f"/ws/riders/{rider['id']}/offers"):
            pass

    # Authenticated order tracking WS receives initial snapshot AND live payment event
    with tc.websocket_connect(f"/ws/orders/{oid}/track?token={cust['token']}") as ws:
        snap = ws.receive_json()
        assert snap["type"] == "snapshot"
        assert snap["order_id"] == oid
        assert snap["status"] == "PLACED"

        body = json.dumps({"id": "evt_ws_1", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 299.0}}).encode()
        tc.post("/api/payments/webhook", headers={"X-Signature": sign_webhook_payload(body)}, content=body)
        ev = ws.receive_json()
        assert ev["type"] == "payment"
        assert ev["payment_status"] == "PAID"

    # Authenticated rider offers WS receives initial snapshot
    with tc.websocket_connect(f"/ws/riders/{rider['id']}/offers?token={rider['token']}") as ws:
        snap = ws.receive_json()
        assert snap["type"] == "snapshot"
        assert isinstance(snap["offers"], list)
