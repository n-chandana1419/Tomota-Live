import os
import tempfile
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

# Ensure isolated test DB and in-memory atomic store BEFORE importing app modules
_tmp_db = os.path.join(tempfile.gettempdir(), "tomato_test_suite.db")
os.environ["DATABASE_URL"] = f"sqlite+aiosqlite:///{_tmp_db}"
os.environ["REDIS_URL"] = "memory://"
os.environ["ENABLE_EVAL_HOOKS"] = "true"
os.environ["JWT_SECRET"] = "test-jwt-secret-key-at-least-32-bytes"
os.environ["WEBHOOK_SECRET"] = "whsec_test_secret"
os.environ["OFFER_TTL_SECONDS"] = "5"
os.environ["OFFER_POLL_INTERVAL_SECONDS"] = "0.04"
os.environ["DISPATCH_RETRY_DELAY_SECONDS"] = "0.08"

from app.config import get_settings  # noqa: E402
get_settings.cache_clear()

from app.db import engine, init_db  # noqa: E402
from app.dispatch import dispatch_engine  # noqa: E402
from app.main import app  # noqa: E402
from app.store import init_store  # noqa: E402


@pytest_asyncio.fixture(autouse=True)
async def clean_env():
    await init_db()
    await init_store()
    dispatch_engine.start(8)
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        await client.post("/api/eval/reset")
    yield
    await dispatch_engine.stop()
    await engine.dispose()


@pytest_asyncio.fixture
async def client():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


@pytest_asyncio.fixture
async def actors(client: AsyncClient):
    res = await client.post(
        "/api/eval/actors",
        json={
            "riders": 4,
            "restaurants": 2,
            "customers": 2,
            "near": {"lat": 17.4486, "lng": 78.3908},
            "rider_capacity": 2,
        },
    )
    assert res.status_code == 200
    return res.json()
