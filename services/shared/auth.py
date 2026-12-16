"""Shared JWT HS256 auth and RBAC matrix for Capstone Day 28.

Used independently by agent-api AND every MCP server (2-layer defense-in-depth).
"""

from __future__ import annotations

import os
import time
from typing import Any

import jwt
from fastapi import HTTPException

JWT_ISSUER = "vin-day28"
JWT_ALGORITHM = "HS256"
VALID_ROLES = frozenset({"viewer", "analyst", "admin", "research"})

# Tool RBAC matrix (docs/API-SPEC.md)
TOOL_ROLES: dict[str, frozenset[str]] = {
    "describe_dataset": frozenset({"viewer", "analyst", "admin", "research"}),
    "read_crm": frozenset({"viewer", "analyst", "admin"}),
    "read_erp": frozenset({"analyst", "admin"}),
    "query_gold": frozenset({"viewer", "analyst", "admin"}),
    "get_lineage": frozenset({"viewer", "analyst", "admin"}),
    "search_documents": frozenset({"viewer", "analyst", "admin", "research"}),
    "get_document": frozenset({"viewer", "analyst", "admin", "research"}),
    "create_credit_request": frozenset({"analyst", "admin"}),
    "run_python": frozenset({"viewer", "analyst", "admin"}),
    "ask_research_agent": frozenset({"analyst", "admin"}),
}

ROLE_ALLOWED_DOC_ROLES: dict[str, list[str]] = {
    "viewer": ["viewer"],
    "research": ["viewer"],
    "analyst": ["viewer", "analyst"],
    "admin": ["viewer", "analyst", "admin"],
}


def get_jwt_secret() -> str:
    secret = os.environ.get("JWT_SECRET", "")
    if not secret:
        raise RuntimeError("JWT_SECRET environment variable is not set")
    return secret


def issue_token(sub: str, role: str, ttl_seconds: int = 3600) -> str:
    if role not in VALID_ROLES:
        raise ValueError(f"Unsupported role: {role!r}")
    now = int(time.time())
    payload = {
        "iss": JWT_ISSUER,
        "sub": sub,
        "role": role,
        "iat": now,
        "exp": now + int(ttl_seconds),
    }
    return jwt.encode(payload, get_jwt_secret(), algorithm=JWT_ALGORITHM)


def verify_token(token: str) -> dict[str, Any]:
    if not token:
        raise HTTPException(status_code=401, detail="Missing bearer token")
    try:
        claims = jwt.decode(
            token,
            get_jwt_secret(),
            algorithms=[JWT_ALGORITHM],  # Fixed HS256; never accepts "none"
            issuer=JWT_ISSUER,
            options={"require": ["exp", "sub", "role", "iat", "iss"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise HTTPException(status_code=401, detail="Token expired") from exc
    except jwt.InvalidTokenError as exc:
        raise HTTPException(status_code=401, detail=f"Invalid token: {exc}") from exc

    role = claims.get("role")
    if role not in VALID_ROLES:
        raise HTTPException(status_code=403, detail=f"Unknown role: {role!r}")
    return claims


def extract_bearer_from_headers(headers: dict[str, str], server_name: str | None = None) -> str:
    """Read user JWT from Authorization or LiteLLM-forwarded x-mcp-<server>-authorization."""
    lower = {k.lower(): v for k, v in headers.items()}
    candidates = []
    if server_name:
        candidates.append(f"x-mcp-{server_name}-authorization")
        candidates.append(f"x-mcp-{server_name.replace('-', '_')}-authorization")
    candidates.extend(
        [
            "x-user-authorization",
            "authorization",
        ]
    )
    for key in candidates:
        raw = lower.get(key, "").strip()
        if not raw:
            continue
        if raw.lower().startswith("bearer "):
            return raw.split(" ", 1)[1].strip()
        return raw
    return ""


def check_tool_permission(role: str, tool_name: str) -> bool:
    allowed = TOOL_ROLES.get(tool_name)
    if allowed is None:
        return False
    return role in allowed


def allowed_min_roles(role: str) -> list[str]:
    return ROLE_ALLOWED_DOC_ROLES.get(role, ["viewer"])
