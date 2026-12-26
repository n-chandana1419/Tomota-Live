import hashlib
import hmac
import time
from datetime import datetime, timedelta, timezone
from typing import Any
import jwt
from fastapi import Depends, Header, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from app.config import settings

bearer_scheme = HTTPBearer(auto_error=False)


def api_error(status: int, code: str, message: str, details: Any = None) -> HTTPException:
    return HTTPException(
        status_code=status,
        detail={"error": {"code": code, "message": message, "details": details}},
    )


def create_token(sub: str, role: str, capacity: int | None = None) -> str:
    payload = {
        "sub": sub,
        "role": role,
        "capacity": capacity,
        "exp": datetime.now(timezone.utc) + timedelta(hours=24),
    }
    return jwt.encode(payload, settings.jwt_secret, algorithm="HS256")


def get_current_user(creds: HTTPAuthorizationCredentials | None = Depends(bearer_scheme)) -> dict:
    if not creds:
        raise api_error(401, "UNAUTHORIZED", "Missing bearer token")
    try:
        return jwt.decode(creds.credentials, settings.jwt_secret, algorithms=["HS256"])
    except jwt.PyJWTError:
        raise api_error(401, "INVALID_TOKEN", "Invalid or expired token")


def require_roles(*roles: str):
    def _check(user: dict = Depends(get_current_user)) -> dict:
        if user.get("role") not in roles:
            raise api_error(403, "FORBIDDEN", "Insufficient role permissions")
        return user
    return _check


def verify_webhook_signature(raw_body: bytes, signature_header: str | None, max_age_sec: int = 300) -> None:
    if not signature_header:
        raise api_error(401, "MISSING_SIGNATURE", "X-Signature header required")
    parts = dict(item.split("=", 1) for item in signature_header.split(",") if "=" in item)
    ts_str, sig_v1 = parts.get("t"), parts.get("v1")
    if not ts_str or not sig_v1:
        raise api_error(401, "BAD_SIGNATURE_FORMAT", "Expected t=<unix>,v1=<hex>")
    try:
        ts = int(ts_str)
    except ValueError:
        raise api_error(401, "BAD_TIMESTAMP", "Invalid webhook timestamp")
    if abs(int(time.time()) - ts) > max_age_sec:
        raise api_error(401, "STALE_WEBHOOK", "Webhook timestamp outside tolerance")

    signed_payload = f"{ts}.".encode("utf-8") + raw_body
    expected = hmac.new(settings.webhook_secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, sig_v1):
        raise api_error(401, "INVALID_SIGNATURE", "HMAC signature mismatch")
