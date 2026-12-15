# @status: ACTIVE_SSOT
# @ttl: permanent
# @owner: agent-06
# @created: 2026-12-15
# @expires: never
"""HS256 JWT authentication and RBAC matrix for Day 28 Capstone."""

from __future__ import annotations

import os
import time
from typing import Any

import jwt

JWT_ISSUER = "vin-day28"
JWT_ALGORITHM = "HS256"
VALID_ROLES: frozenset[str] = frozenset({"viewer", "analyst", "admin", "research"})
DOC_ROLE_RANK: dict[str, int] = {
    "viewer": 1,
    "research": 1,
    "analyst": 2,
    "admin": 3,
}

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


class AuthError(Exception):
    """Raised when JWT authentication fails (HTTP 401)."""

    status_code = 401


class ForbiddenError(PermissionError):
    """Raised when authenticated caller lacks required role (HTTP 403)."""

    status_code = 403


def _get_jwt_secret(secret: str | None = None) -> str:
    resolved = secret if secret is not None else os.environ.get("JWT_SECRET", "")
    if not resolved or not resolved.strip():
        raise AuthError("JWT_SECRET environment variable is not configured")
    return resolved


def extract_bearer_token(authorization_header: str | None) -> str:
    """Extract token from an HTTP Authorization: Bearer <token> header."""
    if not authorization_header:
        raise AuthError("Missing Authorization header")
    parts = authorization_header.strip().split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise AuthError("Invalid Authorization header format; expected Bearer <token>")
    return parts[1].strip()


def issue_token(
    sub: str,
    role: str,
    ttl_seconds: int = 3600,
    secret: str | None = None,
) -> str:
    """Issue an HS256 JWT with iss='vin-day28', sub, role, iat, and exp."""
    if not isinstance(sub, str) or not sub.strip():
        raise ValueError("sub must be a non-empty string")
    if role not in VALID_ROLES:
        raise ValueError(f"Invalid role '{role}'; must be one of {sorted(VALID_ROLES)}")
    if ttl_seconds <= 0:
        raise ValueError("ttl_seconds must be positive")

    now = int(time.time())
    payload: dict[str, Any] = {
        "iss": JWT_ISSUER,
        "sub": sub.strip(),
        "role": role,
        "iat": now,
        "exp": now + int(ttl_seconds),
    }
    return jwt.encode(payload, _get_jwt_secret(secret), algorithm=JWT_ALGORITHM)


def verify_token(token: str, secret: str | None = None) -> dict[str, Any]:
    """Verify HS256 JWT, enforcing iss='vin-day28', exp, sub, role, and known role."""
    if not token or not isinstance(token, str):
        raise AuthError("Missing JWT token")
    try:
        claims = jwt.decode(
            token,
            _get_jwt_secret(secret),
            algorithms=[JWT_ALGORITHM],
            issuer=JWT_ISSUER,
            options={"require": ["exp", "sub", "role", "iss"]},
        )
    except jwt.PyJWTError as exc:
        raise AuthError(f"Invalid or expired JWT: {exc}") from exc

    sub = claims.get("sub")
    role = claims.get("role")
    if not isinstance(sub, str) or not sub.strip():
        raise AuthError("JWT missing valid 'sub' claim")
    if not isinstance(role, str) or role not in VALID_ROLES:
        raise ForbiddenError(f"Role '{role}' is not permitted")
    return claims


def verify_authorization_header(
    authorization_header: str | None,
    secret: str | None = None,
) -> dict[str, Any]:
    """Extract and verify Bearer JWT from an Authorization header."""
    token = extract_bearer_token(authorization_header)
    return verify_token(token, secret=secret)


def check_tool_permission(role: str, tool_name: str) -> None:
    """Raise ForbiddenError if role is not allowed to invoke tool_name."""
    allowed = TOOL_ROLES.get(tool_name)
    if allowed is None:
        raise ForbiddenError(f"Unknown tool '{tool_name}'")
    if role not in allowed:
        raise ForbiddenError(f"Role '{role}' is not authorized to call '{tool_name}'")


def allowed_doc_roles(role: str) -> list[str]:
    """Return document min_role values visible to the caller's role."""
    caller_rank = DOC_ROLE_RANK.get(role, 0)
    return [
        doc_role
        for doc_role in ("viewer", "analyst", "admin")
        if DOC_ROLE_RANK[doc_role] <= caller_rank
    ]
