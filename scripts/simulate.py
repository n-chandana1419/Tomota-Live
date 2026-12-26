"""High-concurrency simulator for Tomato Live Backend.

Evaluates the exact checklist scenario:
- 100 riders (capacity 2 = 200 concurrent slots)
- 300 orders created, paid via signed HMAC webhooks, accepted, readied & dispatched within 2 minutes
- Deliberate double-accept race attacks on offers
- Live GPS updates + delivery completion to recycle rider capacity for all 300 orders
- Verifies ZERO double assignments and ZERO rider capacity violations
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import random
import sys
import time
import httpx


def sign_webhook(secret: str, body: str, ts: int | None = None) -> dict[str, str]:
    stamp = int(time.time()) if ts is None else ts
    sig = hmac.new(secret.encode("utf-8"), f"{stamp}.{body}".encode("utf-8"), hashlib.sha256).hexdigest()
    return {"X-Signature": f"t={stamp},v1={sig}", "Content-Type": "application/json"}


async def run_simulation(
    base_url: str = "http://127.0.0.1:8000",
    secret: str = "whsec_aiopen_r2_test",
    num_riders: int = 100,
    num_orders: int = 300,
    rider_capacity: int = 2,
    reset_first: bool = True,
) -> dict:
    limits = httpx.Limits(max_connections=80, max_keepalive_connections=50)
    t_start = time.perf_counter()

    async with httpx.AsyncClient(base_url=base_url, timeout=30.0, limits=limits) as client:
        if reset_first:
            await client.post("/api/eval/reset")

        # 1. Seed actors
        seed_res = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": 20,
                "customers": 100,
                "near": {"lat": 17.4486, "lng": 78.3908},
                "rider_capacity": rider_capacity,
            },
        )
        seed_res.raise_for_status()
        actors = seed_res.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]
        admin_tok = actors["admin"]["token"]

        # Shared tracking state for riders accepting & completing orders
        stop_event = asyncio.Event()
        delivered_count = 0
        assigned_count = 0
        race_attempts = 0
        race_blocks = 0
        order_assigned_to: dict[str, str] = {}
        state_lock = asyncio.Lock()
        http_sem = asyncio.Semaphore(40)

        async def _req(method: str, url: str, **kwargs) -> httpx.Response:
            for attempt in range(4):
                try:
                    async with http_sem:
                        return await client.request(method, url, **kwargs)
                except (httpx.ConnectError, httpx.ReadTimeout, httpx.PoolTimeout):
                    if attempt == 3:
                        raise
                    await asyncio.sleep(0.05 * (attempt + 1))
            raise RuntimeError("unreachable")

        async def rider_loop(idx: int, rinfo: dict):
            nonlocal delivered_count, assigned_count, race_attempts, race_blocks
            rid = rinfo["id"]
            headers = {"Authorization": f"Bearer {rinfo['token']}"}
            active_orders: list[str] = []

            # Initial jitter so 100 riders don't synchronize on the exact same millisecond
            await asyncio.sleep(random.uniform(0.01, 0.20))

            while not stop_event.is_set() or active_orders:
                # Poll offers if we have spare capacity
                if len(active_orders) < rider_capacity and not stop_event.is_set():
                    try:
                        off_res = await _req("GET", f"/api/riders/{rid}/offers", headers=headers)
                        if off_res.status_code == 200:
                            offers = off_res.json().get("offers", [])
                            for off in offers:
                                oid = off["order_id"]
                                off_id = off["offer_id"]
                                # Fire two concurrent accept calls to stress double-accept protection!
                                if idx % 5 == 0:
                                    r1, r2 = await asyncio.gather(
                                        _req("POST", f"/api/riders/{rid}/offers/{off_id}/accept", params={"order_id": oid}, headers=headers),
                                        _req("POST", f"/api/riders/{rid}/offers/{off_id}/accept", params={"order_id": oid}, headers=headers),
                                    )
                                    accepted = [r for r in (r1, r2) if r.status_code == 200]
                                    rejected = [r for r in (r1, r2) if r.status_code == 409]
                                    async with state_lock:
                                        race_attempts += 1
                                        if rejected:
                                            race_blocks += len(rejected)
                                    if len(accepted) > 1:
                                        raise AssertionError(f"DOUBLE ACCEPT SUCCEEDED on order {oid}!")
                                    if accepted:
                                        active_orders.append(oid)
                                        async with state_lock:
                                            assigned_count += 1
                                            order_assigned_to[oid] = rid
                                else:
                                    acc = await _req(
                                        "POST",
                                        f"/api/riders/{rid}/offers/{off_id}/accept",
                                        params={"order_id": oid},
                                        headers=headers,
                                    )
                                    if acc.status_code == 200:
                                        active_orders.append(oid)
                                        async with state_lock:
                                            assigned_count += 1
                                            order_assigned_to[oid] = rid
                                    elif acc.status_code == 409:
                                        async with state_lock:
                                            race_blocks += 1
                    except httpx.HTTPError:
                        pass

                # Complete active orders quickly so capacity recycles across all 300 orders
                if active_orders:
                    oid = active_orders.pop(0)
                    try:
                        await _req("POST", f"/api/orders/{oid}/status", headers=headers, json={"status": "PICKED_UP"})
                        await _req(
                            "POST",
                            f"/api/riders/{rid}/location",
                            headers=headers,
                            json={"lat": 17.441 + (idx % 10) * 0.001, "lng": 78.381 + (idx // 10) * 0.001, "speed_kmh": 28.0},
                        )
                        del_res = await _req("POST", f"/api/orders/{oid}/status", headers=headers, json={"status": "DELIVERED"})
                        if del_res.status_code == 200:
                            async with state_lock:
                                delivered_count += 1
                    except httpx.HTTPError:
                        pass
                else:
                    await asyncio.sleep(random.uniform(0.10, 0.22))

        rider_tasks = [asyncio.create_task(rider_loop(i, r)) for i, r in enumerate(riders)]

        # 2. Create, pay, accept, and ready 300 orders concurrently
        sem = asyncio.Semaphore(16)
        created_order_ids: list[str] = []

        async def submit_order(i: int):
            async with sem:
                cust = customers[i % len(customers)]
                rest = restaurants[i % len(restaurants)]
                order_res = await _req(
                    "POST",
                    "/api/orders",
                    headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": f"sim-idem-{i}"},
                    json={
                        "restaurant_id": rest["id"],
                        "total": 250.0,
                        "pickup_lat": 17.4486 + (i % 10 - 5) * 0.001,
                        "pickup_lng": 78.3908 + ((i // 10) % 10 - 5) * 0.001,
                        "dropoff_lat": 17.4400 + (i % 8 - 4) * 0.001,
                        "dropoff_lng": 78.3800 + ((i // 8) % 8 - 4) * 0.001,
                    },
                )
                order_res.raise_for_status()
                oid = order_res.json()["id"]
                created_order_ids.append(oid)

                payload = json.dumps({"id": f"sim_evt_{i}", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 250.0}})
                wh_res = await _req("POST", "/api/payments/webhook", headers=sign_webhook(secret, payload), content=payload)
                wh_res.raise_for_status()

                rest_hdr = {"Authorization": f"Bearer {rest['token']}"}
                (await _req("POST", f"/api/orders/{oid}/status", headers=rest_hdr, json={"status": "ACCEPTED"})).raise_for_status()
                (await _req("POST", f"/api/orders/{oid}/status", headers=rest_hdr, json={"status": "READY"})).raise_for_status()

        try:
            print(f"[SIM] Launching {num_orders} orders across {num_riders} riders (capacity={rider_capacity})...")
            await asyncio.gather(*(submit_order(i) for i in range(num_orders)))
            t_submitted = time.perf_counter() - t_start
            print(f"[SIM] All {num_orders} orders created, paid & marked READY in {t_submitted:.2f}s. Waiting for full dispatch & delivery...")

            # 3. Wait until all 300 orders are delivered (hard limit 110s, checklist target <120s)
            deadline = t_start + 110.0
            while time.perf_counter() < deadline:
                async with state_lock:
                    cur_del = delivered_count
                if cur_del >= num_orders:
                    break
                await asyncio.sleep(0.25)
        finally:
            stop_event.set()
            await asyncio.gather(*rider_tasks, return_exceptions=True)

        # 4. Security & AI Support spot-checks
        sample_oid = created_order_ids[0]
        forged_res = await client.post(
            "/api/payments/webhook",
            headers={"X-Signature": f"t={int(time.time())},v1={'0' * 64}", "Content-Type": "application/json"},
            content=json.dumps({"id": "sim_forged", "type": "payment.succeeded", "data": {"order_id": sample_oid, "amount": 250.0}}),
        )
        replay_body = json.dumps({"id": "sim_evt_0", "type": "payment.succeeded", "data": {"order_id": sample_oid, "amount": 250.0}})
        replay_res = await client.post("/api/payments/webhook", headers=sign_webhook(secret, replay_body), content=replay_body)
        ai_res = await client.post(
            "/api/support/ask",
            headers={"Authorization": f"Bearer {admin_tok}"},
            json={"order_id": sample_oid, "question": "What is my order status?"},
        )

        summary = (await client.get("/api/eval/summary")).json()
        elapsed = time.perf_counter() - t_start

        report = {
            "elapsed_seconds": round(elapsed, 2),
            "submit_phase_seconds": round(t_submitted, 2),
            "num_riders": num_riders,
            "num_orders": num_orders,
            "assigned_orders": summary["assigned_orders"],
            "delivered_orders": summary["delivered_orders"],
            "double_assignment_count": summary["double_assignment_count"],
            "riders_over_capacity": len(summary["riders_over_capacity"]),
            "race_attacks_tested": race_attempts,
            "race_conflicts_blocked": race_blocks,
            "forged_webhook_status": forged_res.status_code,
            "replayed_webhook_status": replay_res.status_code,
            "ai_support_grounded": ai_res.json().get("grounded", False),
            "dispatch_metrics": summary["dispatch_metrics"],
        }
        print("\n=== TOMATO LIVE CONCURRENCY SIMULATOR REPORT ===")
        print(json.dumps(report, indent=2))

        assert summary["double_assignment_count"] == 0, "FAILED: Double assignment detected!"
        assert len(summary["riders_over_capacity"]) == 0, "FAILED: Rider capacity exceeded!"
        assert forged_res.status_code == 401, "FAILED: Forged webhook not rejected with 401!"
        assert replay_res.status_code == 409, "FAILED: Replayed webhook not rejected with 409!"
        assert elapsed < 120.0, f"FAILED: Took {elapsed:.2f}s (> 120s limit)"
        assert summary["assigned_orders"] == num_orders, f"FAILED: Only {summary['assigned_orders']}/{num_orders} assigned"
        print("\nALL CHECKS PASSED: Zero double assignments, zero capacity violations, under 2 minutes!")
        return report


def main():
    parser = argparse.ArgumentParser(description="Tomato Live Concurrency Simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--secret", default="whsec_aiopen_r2_test")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--orders", type=int, default=300)
    parser.add_argument("--capacity", type=int, default=2)
    args = parser.parse_args()
    try:
        asyncio.run(run_simulation(args.base_url, args.secret, args.riders, args.orders, args.capacity))
    except Exception as exc:
        print(f"SIMULATION FAILED: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
