import asyncio
import hashlib
import hmac
import time
import httpx


def sign_webhook(secret: str, body: str) -> dict[str, str]:
    ts = str(int(time.time()))
    sig = hmac.new(secret.encode(), f"{ts}.{body}".encode(), hashlib.sha256).hexdigest()
    return {"X-Signature": f"t={ts},v1={sig}", "Content-Type": "application/json"}


async def main(base_url: str = "http://localhost:8000", secret: str = "whsec_aiopen_r2_test"):
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0) as client:
        actors = (await client.post("/api/eval/actors", json={
            "riders": 100, "restaurants": 20, "customers": 100,
            "near": {"lat": 17.4486, "lng": 78.3908}, "rider_capacity": 2,
        })).json()
        cust_tok = actors["customers"][0]["token"]
        rest_tok = actors["restaurants"][0]["token"]
        rest_id = actors["restaurants"][0]["id"]

        for i in range(200):
            body = f'{{"id":"evt_{i}","type":"payment.succeeded","data":{{"order_id":"pending","amount":250}}}}'
            order = (await client.post(
                "/api/orders",
                headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": f"idem-{i}"},
                json={"restaurant_id": rest_id, "total": 250.0},
            )).json()
            oid = order["id"]
            payload = f'{{"id":"evt_{i}","type":"payment.succeeded","data":{{"order_id":"{oid}","amount":250}}}}'
            await client.post("/api/payments/webhook", headers=sign_webhook(secret, payload), content=payload)
            await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest_tok}"}, json={"status": "ACCEPTED"})
            await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest_tok}"}, json={"status": "READY"})
        print("Simulated 200 orders against 100 riders.")


if __name__ == "__main__":
    asyncio.run(main())
