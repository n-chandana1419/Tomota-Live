import time
import pytest
from httpx import AsyncClient
from app.store import get_store


@pytest.mark.asyncio
async def test_location_updates_nearest_query_and_offline_detection(client: AsyncClient, actors: dict):
    admin_tok = actors["admin"]["token"]
    r0, r1, r2 = actors["riders"][0], actors["riders"][1], actors["riders"][2]

    # Position r0 closest, r1 medium, r2 far
    await client.post(
        f"/api/riders/{r0['id']}/location",
        headers={"Authorization": f"Bearer {r0['token']}"},
        json={"lat": 17.4486, "lng": 78.3908, "speed_kmh": 24.0},
    )
    await client.post(
        f"/api/riders/{r1['id']}/location",
        headers={"Authorization": f"Bearer {r1['token']}"},
        json={"lat": 17.4520, "lng": 78.3930, "speed_kmh": 20.0},
    )
    await client.post(
        f"/api/riders/{r2['id']}/location",
        headers={"Authorization": f"Bearer {r2['token']}"},
        json={"lat": 17.5500, "lng": 78.5500, "speed_kmh": 30.0},
    )

    near = await client.get(
        "/api/riders/nearby",
        params={"lat": 17.4486, "lng": 78.3908, "radius_km": 3.0},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert near.status_code == 200
    ids = [r["rider_id"] for r in near.json()["riders"]]
    assert ids[0] == r0["id"]
    assert r2["id"] not in ids  # outside 3km radius

    # Mark r0 offline and verify excluded from nearby results
    await client.post(f"/api/eval/riders/{r0['id']}/offline")
    near_after = await client.get(
        "/api/riders/nearby",
        params={"lat": 17.4486, "lng": 78.3908, "radius_km": 3.0},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert r0["id"] not in [r["rider_id"] for r in near_after.json()["riders"]]

    loc_info = await client.get(f"/api/riders/{r0['id']}/location", headers={"Authorization": f"Bearer {admin_tok}"})
    assert loc_info.status_code == 200
    assert loc_info.json()["online"] is False


@pytest.mark.asyncio
async def test_stale_out_of_order_gps_packet_ignored():
    store = get_store()
    now = time.time()
    await store.ping_rider_location("r_gps", 17.4500, 78.3900, client_ts=now)
    # Older packet arrives late -> should NOT overwrite newer lat/lng
    await store.ping_rider_location("r_gps", 17.4000, 78.3000, client_ts=now - 120)
    loc = await store.get_rider_location("r_gps")
    assert abs(loc["lat"] - 17.4500) < 1e-6
    assert loc["online"] is True
