import hashlib
import hmac
import re
import secrets
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any
import jwt
from fastapi import Depends, HTTPException, Query
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from app.config import settings

bearer_scheme = HTTPBearer(auto_error=False)
_HEX64_RE = re.compile(r"^[0-9a-fA-F]{64}$")


def api_error(status: int, code: str, message: str, details: Any = None) -> HTTPException:
    return HTTPException(
        status_code=status,
        detail={"error": {"code": code, "message": message, "details": details}},
    )


def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    dk = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=2**14, r=8, p=1)
    return f"scrypt${salt.hex()}${dk.hex()}"


def verify_password(password: str, stored_hash: str | None) -> bool:
    if not stored_hash or not stored_hash.startswith("scrypt$"):
        return False
    parts = stored_hash.split("$")
    if len(parts) != 3:
        return False
    try:
        salt = bytes.fromhex(parts[1])
        expected = bytes.fromhex(parts[2])
    except ValueError:
        return False
    actual = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=2**14, r=8, p=1)
    return hmac.compare_digest(expected, actual)


def create_token(sub: str, role: str, capacity: int | None = None, name: str | None = None) -> str:
    now = datetime.now(timezone.utc)
    payload: dict[str, Any] = {
        "sub": sub,
        "role": role,
        "capacity": capacity if capacity is not None else 2,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(hours=settings.jwt_expire_hours)).timestamp()),
        "jti": uuid.uuid4().hex[:16],
    }
    if name:
        payload["name"] = name
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def decode_token(token: str) -> dict[str, Any]:
    try:
        payload = jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
            options={"require": ["sub", "role", "exp"]},
        )
        return payload
    except jwt.ExpiredSignatureError:
        raise api_error(401, "TOKEN_EXPIRED", "Bearer token has expired")
    except jwt.PyJWTError:
        raise api_error(401, "INVALID_TOKEN", "Invalid bearer token")


def get_current_user(creds: HTTPAuthorizationCredentials | None = Depends(bearer_scheme)) -> dict[str, Any]:
    if not creds or creds.scheme.lower() != "bearer":
        raise api_error(401, "UNAUTHORIZED", "Missing bearer token")
    return decode_token(creds.credentials)


def get_user_for_stream(
    creds: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    token: str | None = Query(default=None),
) -> dict[str, Any] | None:
    """Supports Authorization header OR ?token= query param (for browser EventSource/WebSocket)."""
    if creds and creds.scheme.lower() == "bearer":
        return decode_token(creds.credentials)
    if token:
        return decode_token(token)
    return None


def require_roles(*roles: str):
    allowed = set(roles)

    def _check(user: dict[str, Any] = Depends(get_current_user)) -> dict[str, Any]:
        if user.get("role") not in allowed:
            raise api_error(
                403,
                "FORBIDDEN",
                f"Role '{user.get('role')}' is not permitted for this endpoint",
                {"required_roles": sorted(allowed)},
            )
        return user

    return _check


def sign_webhook_payload(raw_body: bytes, secret: str | None = None, timestamp: int | None = None) -> str:
    sec = (secret if secret is not None else settings.webhook_secret).encode("utf-8")
    ts = int(time.time()) if timestamp is None else timestamp
    signed_payload = f"{ts}.".encode("utf-8") + raw_body
    sig = hmac.new(sec, signed_payload, hashlib.sha256).hexdigest()
    return f"t={ts},v1={sig}"


def verify_webhook_signature(
    raw_body: bytes,
    signature_header: str | None,
    max_age_sec: int | None = None,
    future_skew_sec: int | None = None,
) -> int:
    """Validates HMAC-SHA256 webhook signature (t=<unix>,v1=<hex64>) and timestamp window."""
    if not signature_header:
        raise api_error(401, "MISSING_SIGNATURE", "X-Signature header is required")

    parts: dict[str, str] = {}
    for item in signature_header.split(","):
        item = item.strip()
        if "=" in item:
            k, v = item.split("=", 1)
            parts[k.strip()] = v.strip()

    ts_str = parts.get("t")
    sig_v1 = parts.get("v1")
    if not ts_str or not sig_v1 or not _HEX64_RE.match(sig_v1):
        raise api_error(401, "BAD_SIGNATURE_FORMAT", "Expected X-Signature format: t=<unix>,v1=<64-char-hex>")

    try:
        ts = int(ts_str)
    except ValueError:
        raise api_error(401, "BAD_TIMESTAMP", "Invalid webhook timestamp")

    now = int(time.time())
    age_limit = max_age_sec if max_age_sec is not None else settings.webhook_max_age_seconds
    skew_limit = future_skew_sec if future_skew_sec is not None else settings.webhook_future_skew_seconds

    if ts <= 0:
        raise api_error(401, "BAD_TIMESTAMP", "Webhook timestamp must be positive")
    if now - ts > age_limit:
        raise api_error(401, "STALE_WEBHOOK", f"Webhook timestamp is older than {age_limit}s")
    if ts - now > skew_limit:
        raise api_error(401, "FUTURE_WEBHOOK", f"Webhook timestamp is more than {skew_limit}s in the future")

    signed_payload = f"{ts}.".encode("utf-8") + raw_body
    expected = hmac.new(settings.webhook_secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, sig_v1.lower()):
        raise api_error(401, "INVALID_SIGNATURE", "HMAC signature mismatch")
    return ts
