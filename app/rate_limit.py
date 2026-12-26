"""Bonus: Sliding-window rate limiter with standard X-RateLimit-* headers."""

import time
from collections import deque
from typing import Any
from fastapi import Request
from fastapi.responses import JSONResponse
from app.config import settings

EXEMPT_PREFIXES = ("/static", "/docs", "/redoc", "/openapi.json", "/api/eval")
EXEMPT_EXACT = {"/", "/healthz", "/readyz", "/metrics"}


class SlidingWindowRateLimiter:
    def __init__(self, window_seconds: int = 60):
        self.window_seconds = window_seconds
        self._buckets: dict[str, deque[float]] = {}
        self.total_allowed: int = 0
        self.total_blocked: int = 0

    def reset(self) -> None:
        self._buckets.clear()
        self.total_allowed = 0
        self.total_blocked = 0

    def _limit_for_path(self, path: str) -> tuple[str, int]:
        if path.startswith("/api/auth/"):
            return "auth", settings.rate_limit_auth_per_min
        if path.startswith("/api/support/"):
            return "support", settings.rate_limit_support_per_min
        if path.startswith("/api/payments/webhook"):
            return "webhook", settings.rate_limit_webhook_per_min
        return "api", settings.rate_limit_default_per_min

    def check(self, key: str, path: str) -> tuple[bool, dict[str, Any]]:
        bucket_name, limit = self._limit_for_path(path)
        full_key = f"{bucket_name}:{key}"
        now = time.monotonic()
        cutoff = now - self.window_seconds

        dq = self._buckets.setdefault(full_key, deque())
        while dq and dq[0] <= cutoff:
            dq.popleft()

        if len(dq) >= limit:
            retry_after = max(1, int(round(self.window_seconds - (now - dq[0]))))
            self.total_blocked += 1
            return False, {
                "bucket": bucket_name,
                "limit": limit,
                "remaining": 0,
                "reset_seconds": retry_after,
            }

        dq.append(now)
        self.total_allowed += 1
        reset_in = max(1, int(round(self.window_seconds - (now - dq[0])))) if dq else self.window_seconds
        return True, {
            "bucket": bucket_name,
            "limit": limit,
            "remaining": max(0, limit - len(dq)),
            "reset_seconds": reset_in,
        }

    def stats(self) -> dict[str, Any]:
        return {
            "enabled": settings.rate_limit_enabled,
            "window_seconds": self.window_seconds,
            "active_keys": len(self._buckets),
            "total_allowed": self.total_allowed,
            "total_blocked": self.total_blocked,
            "limits_per_min": {
                "api": settings.rate_limit_default_per_min,
                "auth": settings.rate_limit_auth_per_min,
                "support": settings.rate_limit_support_per_min,
                "webhook": settings.rate_limit_webhook_per_min,
            },
        }


rate_limiter = SlidingWindowRateLimiter(window_seconds=60)


def is_rate_limit_exempt(path: str) -> bool:
    if path in EXEMPT_EXACT:
        return True
    return any(path.startswith(p) for p in EXEMPT_PREFIXES)


def client_rate_limit_key(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For")
    if forwarded:
        return forwarded.split(",")[0].strip()
    if request.client and request.client.host:
        return request.client.host
    return "unknown"


def rate_limit_response(info: dict[str, Any], request_id: str | None) -> JSONResponse:
    return JSONResponse(
        status_code=429,
        headers={
            "Retry-After": str(info["reset_seconds"]),
            "X-RateLimit-Limit": str(info["limit"]),
            "X-RateLimit-Remaining": "0",
            "X-RateLimit-Reset": str(info["reset_seconds"]),
        },
        content={
            "error": {
                "code": "RATE_LIMITED",
                "message": f"Rate limit exceeded for '{info['bucket']}' ({info['limit']}/min). Retry in {info['reset_seconds']}s.",
                "details": info,
                "request_id": request_id,
            }
        },
    )
