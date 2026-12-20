"""RBAC authentication and structured audit logging for Serving API (F-16)."""
from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
import hmac
import json
import logging
import os
from threading import Lock
from typing import Any

from fastapi import Request
from fastapi.responses import JSONResponse

audit_logger = logging.getLogger("serving_api.audit")

PUBLIC_PATHS = {"/health", "/metrics", "/openapi.json", "/docs", "/redoc"}
ADMIN_PREFIXES = ("/admin",)
SENSITIVE_PREFIXES = ("/admin", "/lineage", "/catalog", "/metadata")

_AUDIT_LOCK = Lock()
_AUDIT_LOG: deque[dict[str, Any]] = deque(maxlen=500)


def _token_map() -> dict[str, str]:
    mapping: dict[str, str] = {}
    for env_key, role in (
        ("API_ADMIN_TOKEN", "admin"),
        ("API_OPERATOR_TOKEN", "operator"),
        ("API_VIEWER_TOKEN", "viewer"),
    ):
        val = os.getenv(env_key, "").strip()
        if val and val != "change-me":
            mapping[role] = val
    return mapping


def is_auth_enabled() -> bool:
    flag = os.getenv("API_AUTH_ENABLED", "").strip().lower()
    if flag in ("1", "true", "yes"):
        return True
    if flag in ("0", "false", "no"):
        return False
    return bool(_token_map())


def _extract_token(request: Request) -> str | None:
    auth = request.headers.get("Authorization", "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip() or None
    api_key = request.headers.get("X-API-Key", "").strip()
    return api_key or None


def _authenticate(token: str | None) -> str | None:
    if not token:
        return None
    for role, expected in _token_map().items():
        if hmac.compare_digest(token, expected):
            return role
    return None


def _required_roles(path: str) -> set[str]:
    if any(path.startswith(prefix) for prefix in ADMIN_PREFIXES):
        return {"admin"}
    return {"viewer", "operator", "admin"}


def record_audit(
    *,
    service: str,
    role: str | None,
    method: str,
    path: str,
    status_code: int,
    outcome: str,
    client_ip: str | None,
) -> dict[str, Any]:
    entry = {
        "event": "api_audit",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": service,
        "role": role or "anonymous",
        "method": method,
        "path": path,
        "status_code": status_code,
        "outcome": outcome,
        "client_ip": client_ip or "unknown",
    }
    with _AUDIT_LOCK:
        _AUDIT_LOG.append(entry)
    audit_logger.info(json.dumps(entry, ensure_ascii=False))
    return entry


def get_audit_entries(limit: int = 100) -> list[dict[str, Any]]:
    with _AUDIT_LOCK:
        items = list(_AUDIT_LOG)
    return list(reversed(items[-limit:]))


def clear_audit_entries() -> None:
    with _AUDIT_LOCK:
        _AUDIT_LOG.clear()


async def rbac_audit_middleware(request: Request, call_next):
    path = request.url.path
    if path in PUBLIC_PATHS or not is_auth_enabled():
        return await call_next(request)

    client_ip = request.client.host if request.client else None
    token = _extract_token(request)
    role = _authenticate(token)
    if role is None:
        record_audit(
            service="serving_api",
            role=None,
            method=request.method,
            path=path,
            status_code=401,
            outcome="unauthenticated",
            client_ip=client_ip,
        )
        return JSONResponse(
            status_code=401,
            content={"detail": "Authentication required (Bearer token or X-API-Key)"},
            headers={"WWW-Authenticate": "Bearer"},
        )

    allowed = _required_roles(path)
    if role not in allowed:
        record_audit(
            service="serving_api",
            role=role,
            method=request.method,
            path=path,
            status_code=403,
            outcome="forbidden",
            client_ip=client_ip,
        )
        return JSONResponse(
            status_code=403,
            content={"detail": f"Role '{role}' is not authorized for {path}"},
        )

    response = await call_next(request)
    if any(path.startswith(prefix) for prefix in SENSITIVE_PREFIXES) or response.status_code >= 400:
        record_audit(
            service="serving_api",
            role=role,
            method=request.method,
            path=path,
            status_code=response.status_code,
            outcome="allowed" if response.status_code < 400 else "error",
            client_ip=client_ip,
        )
    return response
