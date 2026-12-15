# @status: ACTIVE_SSOT
# @ttl: permanent
# @owner: agent-06
# @created: 2026-12-15
# @expires: never
"""MCP Actions Server (port 28114): idempotent ERP credit request creation."""

from __future__ import annotations

import contextvars
import hashlib
import os
import re
from typing import Any

import psycopg
from mcp.server.fastmcp import Context, FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.types import ASGIApp, Receive, Scope, Send

from shared.auth import (
    AuthError,
    ForbiddenError,
    check_tool_permission,
    verify_authorization_header,
)

ACCOUNT_ID_RE = re.compile(r"^C-\d+$")
MAX_REQUESTED_VND = 5_000_000_000

_auth_header_ctx: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "mcp_actions_auth_header", default=None
)

day28_agent_tool_denied_total = Counter(
    "day28_agent_tool_denied_total",
    "Total denied MCP tool calls",
    ["tool", "role"],
)
day28_mcp_tool_calls_total = Counter(
    "day28_mcp_tool_calls_total",
    "Total MCP tool calls",
    ["server", "tool", "outcome"],
)


def _get_db_dsn() -> str:
    dsn = os.environ.get("DATABASE_URL") or os.environ.get("POSTGRES_DSN", "")
    if not dsn:
        raise RuntimeError("DATABASE_URL environment variable is required")
    return dsn


def _extract_auth_header(ctx: Context | None) -> str | None:
    if ctx is not None:
        try:
            req = ctx.request_context.request
            if req is not None and hasattr(req, "headers"):
                header = req.headers.get("authorization")
                if header:
                    return header
        except Exception:
            pass
    return _auth_header_ctx.get()


def _authorize(tool_name: str, ctx: Context | None) -> dict[str, Any]:
    auth_header = _extract_auth_header(ctx)
    try:
        claims = verify_authorization_header(auth_header)
    except ForbiddenError as exc:
        day28_agent_tool_denied_total.labels(tool=tool_name, role="unknown").inc()
        day28_mcp_tool_calls_total.labels(server="mcp-actions", tool=tool_name, outcome="denied").inc()
        raise PermissionError(f"403 Forbidden: {exc}") from exc
    except AuthError as exc:
        day28_agent_tool_denied_total.labels(tool=tool_name, role="anonymous").inc()
        day28_mcp_tool_calls_total.labels(server="mcp-actions", tool=tool_name, outcome="denied").inc()
        raise PermissionError(f"401 Unauthorized: {exc}") from exc

    role = claims["role"]
    try:
        check_tool_permission(role, tool_name)
    except ForbiddenError as exc:
        day28_agent_tool_denied_total.labels(tool=tool_name, role=role).inc()
        day28_mcp_tool_calls_total.labels(server="mcp-actions", tool=tool_name, outcome="denied").inc()
        raise PermissionError(f"403 Forbidden: {exc}") from exc
    return claims


def _derive_request_id(idempotency_key: str) -> str:
    digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:8]
    return f"R-{int(digest, 16) % 900000 + 100000}"


mcp = FastMCP("mcp-actions", stateless_http=True, json_response=True)


@mcp.custom_route("/health", methods=["GET"])
async def health(_request: Request) -> JSONResponse:
    return JSONResponse({"status": "ok", "service": "mcp-actions"})


@mcp.custom_route("/metrics", methods=["GET"])
async def metrics(_request: Request) -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@mcp.tool()
def create_credit_request(
    account_id: str,
    requested_vnd: int,
    reason: str,
    idempotency_key: str,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Create an idempotent credit limit increase request in erp.credit_requests.

    Use ONLY after explicit human approval (HITL) to submit a credit increase request.
    Parameters:
      - account_id: customer ID matching '^C-\\d+$'.
      - requested_vnd: positive integer VND amount (1 .. 5,000,000,000).
      - reason: non-empty justification string.
      - idempotency_key: unique key (8..80 chars) ensuring retries do not duplicate rows.
    Allowed roles: analyst, admin ONLY (viewer is denied with 403).
    """
    _authorize("create_credit_request", ctx)

    if not isinstance(account_id, str) or not ACCOUNT_ID_RE.match(account_id.strip()):
        raise ValueError("account_id must match pattern ^C-\\d+$")
    if (
        not isinstance(requested_vnd, int)
        or isinstance(requested_vnd, bool)
        or not (0 < requested_vnd <= MAX_REQUESTED_VND)
    ):
        raise ValueError(f"requested_vnd must be an integer between 1 and {MAX_REQUESTED_VND}")
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("reason must be a non-empty string")
    if not isinstance(idempotency_key, str) or not (8 <= len(idempotency_key) <= 80):
        raise ValueError("idempotency_key must be between 8 and 80 characters")

    clean_account_id = account_id.strip()
    clean_reason = reason.strip()
    request_id = _derive_request_id(idempotency_key)

    try:
        with psycopg.connect(_get_db_dsn()) as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT 1 FROM crm.accounts WHERE id = %s",
                        (clean_account_id,),
                    )
                    if cur.fetchone() is None:
                        raise ValueError(f"Account '{clean_account_id}' does not exist")

                    cur.execute(
                        """
                        INSERT INTO erp.credit_requests
                            (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at)
                        VALUES
                            (%s, %s, %s, %s, 'submitted', %s, NOW())
                        ON CONFLICT (idempotency_key) DO NOTHING
                        RETURNING id, status
                        """,
                        (request_id, clean_account_id, requested_vnd, clean_reason, idempotency_key),
                    )
                    row = cur.fetchone()
                    if row is not None:
                        created = True
                    else:
                        cur.execute(
                            "SELECT id, status FROM erp.credit_requests WHERE idempotency_key = %s",
                            (idempotency_key,),
                        )
                        row = cur.fetchone()
                        if row is None:
                            raise RuntimeError("Idempotent lookup failed after conflict")
                        created = False

        day28_mcp_tool_calls_total.labels(
            server="mcp-actions", tool="create_credit_request", outcome="ok"
        ).inc()
        return {
            "request_id": row[0],
            "status": row[1],
            "created": created,
            "idempotent_replay": not created,
        }
    except Exception:
        day28_mcp_tool_calls_total.labels(
            server="mcp-actions", tool="create_credit_request", outcome="error"
        ).inc()
        raise


class _AuthHeaderMiddleware:
    """ASGI middleware capturing Authorization header for MCP tool verification."""

    def __init__(self, inner: ASGIApp) -> None:
        self.inner = inner

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.inner(scope, receive, send)
            return

        auth_val: str | None = None
        for key, value in scope.get("headers", []):
            if key.lower() == b"authorization":
                auth_val = value.decode("latin-1")
                break

        token = _auth_header_ctx.set(auth_val)
        try:
            await self.inner(scope, receive, send)
        finally:
            _auth_header_ctx.reset(token)


app = _AuthHeaderMiddleware(mcp.streamable_http_app())
