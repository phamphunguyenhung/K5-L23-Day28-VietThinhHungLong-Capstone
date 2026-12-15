# @status: ACTIVE_SSOT
# @ttl: permanent
# @owner: agent-06
# @created: 2026-12-15
# @expires: never
"""MCP Data Server (port 28112): read-only CRM, ERP, Gold, and Lineage tools."""

from __future__ import annotations

import contextvars
import os
import re
from datetime import datetime
from typing import Any

import httpx
import psycopg
from mcp.server.fastmcp import Context, FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from psycopg.rows import dict_row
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
VALID_SEGMENTS = frozenset({"sme", "mid", "enterprise"})
VALID_ERP_KINDS = frozenset({"orders", "credit_requests"})
VALID_GOLD_VIEWS = frozenset({"account_facts", "region_summary"})

_auth_header_ctx: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "mcp_data_auth_header", default=None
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

DATASETS: dict[str, dict[str, Any]] = {
    "crm.accounts": {
        "layer": "source_postgres",
        "description": "Customer master accounts with credit limits, region, segment, and status.",
        "columns": ["id", "display_name", "region", "segment", "status", "credit_vnd", "updated_at"],
        "allowed_roles": ["viewer", "analyst", "admin"],
    },
    "erp.orders": {
        "layer": "source_postgres",
        "description": "ERP customer orders (draft, confirmed, paid) and amounts in VND.",
        "columns": ["id", "account_id", "amount_vnd", "status", "updated_at"],
        "allowed_roles": ["analyst", "admin"],
    },
    "erp.credit_requests": {
        "layer": "source_postgres",
        "description": "ERP credit limit increase requests and approval statuses.",
        "columns": ["id", "account_id", "requested_vnd", "reason", "status", "idempotency_key", "updated_at"],
        "allowed_roles": ["analyst", "admin"],
    },
    "gold.account_facts": {
        "layer": "lakehouse_gold",
        "description": "Published per-account facts: credit_vnd, confirmed_orders, confirmed_total_vnd, open_credit_requests, gold_version.",
        "columns": ["account_id", "credit_vnd", "confirmed_orders", "confirmed_total_vnd", "open_credit_requests", "gold_version"],
        "allowed_roles": ["viewer", "analyst", "admin"],
    },
    "gold.region_summary": {
        "layer": "lakehouse_gold",
        "description": "Published regional aggregations of accounts, confirmed order totals, and credit exposure.",
        "columns": ["region", "accounts_count", "confirmed_total_vnd", "total_credit_vnd", "gold_version"],
        "allowed_roles": ["viewer", "analyst", "admin"],
    },
    "documents": {
        "layer": "qdrant_knowledge",
        "description": "Vietnamese policy and operations documents indexed with min_role RBAC.",
        "columns": ["id", "title", "category", "min_role", "content"],
        "allowed_roles": ["viewer", "analyst", "admin", "research"],
    },
}


def _get_db_dsn() -> str:
    dsn = os.environ.get("DATABASE_URL") or os.environ.get("POSTGRES_DSN", "")
    if not dsn:
        raise RuntimeError("DATABASE_URL environment variable is required")
    return dsn


def _get_pipeline_url() -> str:
    return os.environ.get("PIPELINE_URL", "http://pipeline:28116").rstrip("/")


def _get_pipeline_headers() -> dict[str, str]:
    token = os.environ.get("PIPELINE_TOKEN", "")
    if not token:
        raise RuntimeError("PIPELINE_TOKEN environment variable is required")
    return {"Authorization": f"Bearer {token}"}


def _serialize_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    serialized: list[dict[str, Any]] = []
    for row in rows:
        item: dict[str, Any] = {}
        for k, v in row.items():
            if isinstance(v, datetime):
                item[k] = v.isoformat()
            else:
                item[k] = v
        serialized.append(item)
    return serialized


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
        day28_mcp_tool_calls_total.labels(server="mcp-data", tool=tool_name, outcome="denied").inc()
        raise PermissionError(f"403 Forbidden: {exc}") from exc
    except AuthError as exc:
        day28_agent_tool_denied_total.labels(tool=tool_name, role="anonymous").inc()
        day28_mcp_tool_calls_total.labels(server="mcp-data", tool=tool_name, outcome="denied").inc()
        raise PermissionError(f"401 Unauthorized: {exc}") from exc

    role = claims["role"]
    try:
        check_tool_permission(role, tool_name)
    except ForbiddenError as exc:
        day28_agent_tool_denied_total.labels(tool=tool_name, role=role).inc()
        day28_mcp_tool_calls_total.labels(server="mcp-data", tool=tool_name, outcome="denied").inc()
        raise PermissionError(f"403 Forbidden: {exc}") from exc
    return claims


mcp = FastMCP("mcp-data", stateless_http=True, json_response=True)


@mcp.custom_route("/health", methods=["GET"])
async def health(_request: Request) -> JSONResponse:
    return JSONResponse({"status": "ok", "service": "mcp-data"})


@mcp.custom_route("/metrics", methods=["GET"])
async def metrics(_request: Request) -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@mcp.tool()
def describe_dataset(name: str | None = None, ctx: Context | None = None) -> dict[str, Any]:
    """Describe available datasets or a specific dataset schema.

    Use when you need to discover table names, columns, or role requirements.
    Parameters:
      - name (optional): specific dataset name (e.g. 'crm.accounts', 'gold.account_facts').
    Allowed roles: viewer, analyst, admin, research.
    """
    _authorize("describe_dataset", ctx)
    if name is not None:
        key = name.strip()
        if key not in DATASETS:
            day28_mcp_tool_calls_total.labels(server="mcp-data", tool="describe_dataset", outcome="error").inc()
            raise ValueError(f"Unknown dataset '{key}'. Available: {sorted(DATASETS)}")
        day28_mcp_tool_calls_total.labels(server="mcp-data", tool="describe_dataset", outcome="ok").inc()
        return {"dataset": key, **DATASETS[key]}

    day28_mcp_tool_calls_total.labels(server="mcp-data", tool="describe_dataset", outcome="ok").inc()
    return {"datasets": DATASETS}


@mcp.tool()
def read_crm(
    account_id: str | None = None,
    region: str | None = None,
    segment: str | None = None,
    limit: int = 20,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Read customer master records from crm.accounts (read-only).

    Use for looking up customer name, region, segment, status, and current credit_vnd.
    Parameters:
      - account_id (optional): exact ID matching '^C-\\d+$' (e.g. 'C-1001').
      - region (optional): filter by region name.
      - segment (optional): one of 'sme', 'mid', 'enterprise'.
      - limit (default 20): integer between 1 and 100.
    Allowed roles: viewer, analyst, admin.
    """
    _authorize("read_crm", ctx)
    if not isinstance(limit, int) or isinstance(limit, bool) or not (1 <= limit <= 100):
        raise ValueError("limit must be an integer between 1 and 100")
    if account_id is not None and not ACCOUNT_ID_RE.match(account_id.strip()):
        raise ValueError("account_id must match pattern ^C-\\d+$")
    if segment is not None and segment.strip() not in VALID_SEGMENTS:
        raise ValueError(f"segment must be one of {sorted(VALID_SEGMENTS)}")

    clauses: list[str] = []
    params: list[Any] = []
    if account_id is not None:
        clauses.append("id = %s")
        params.append(account_id.strip())
    if region is not None and region.strip():
        clauses.append("region = %s")
        params.append(region.strip())
    if segment is not None:
        clauses.append("segment = %s")
        params.append(segment.strip())

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = (
        "SELECT id, display_name, region, segment, status, credit_vnd, updated_at "
        f"FROM crm.accounts {where_sql} ORDER BY id LIMIT %s"
    )
    params.append(limit)

    try:
        with psycopg.connect(_get_db_dsn(), row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                rows = _serialize_rows(cur.fetchall())
        day28_mcp_tool_calls_total.labels(server="mcp-data", tool="read_crm", outcome="ok").inc()
        return {"count": len(rows), "accounts": rows}
    except Exception:
        day28_mcp_tool_calls_total.labels(server="mcp-data", tool="read_crm", outcome="error").inc()
        raise


@mcp.tool()
def read_erp(
    account_id: str | None = None,
    kind: str = "orders",
    status: str | None = None,
    limit: int = 20,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Read sensitive ERP orders or credit requests (read-only).

    Use for inspecting customer orders or credit limit request history.
    Parameters:
      - account_id (optional): exact ID matching '^C-\\d+$'.
      - kind (default 'orders'): 'orders' or 'credit_requests'.
      - status (optional): filter by record status.
      - limit (default 20): integer between 1 and 100.
    Allowed roles: analyst, admin ONLY (viewer is denied with 403).
    """
    _authorize("read_erp", ctx)
    if not isinstance(limit, int) or isinstance(limit, bool) or not (1 <= limit <= 100):
        raise ValueError("limit must be an integer between 1 and 100")
    if kind not in VALID_ERP_KINDS:
        raise ValueError(f"kind must be one of {sorted(VALID_ERP_KINDS)}")
    if account_id is not None and not ACCOUNT_ID_RE.match(account_id.strip()):
        raise ValueError("account_id must match pattern ^C-\\d+$")

    clauses: list[str] = []
    params: list[Any] = []
    if account_id is not None:
        clauses.append("account_id = %s")
        params.append(account_id.strip())
    if status is not None and status.strip():
        clauses.append("status = %s")
        params.append(status.strip())

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    if kind == "orders":
        sql = (
            "SELECT id, account_id, amount_vnd, status, updated_at "
            f"FROM erp.orders {where_sql} ORDER BY updated_at DESC, id LIMIT %s"
        )
    else:
        sql = (
            "SELECT id, account_id, requested_vnd, reason, status, idempotency_key, updated_at "
            f"FROM erp.credit_requests {where_sql} ORDER BY updated_at DESC, id LIMIT %s"
        )
    params.append(limit)

    try:
        with psycopg.connect(_get_db_dsn(), row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                rows = _serialize_rows(cur.fetchall())
        day28_mcp_tool_calls_total.labels(server="mcp-data", tool="read_erp", outcome="ok").inc()
        return {"kind": kind, "count": len(rows), "records": rows}
    except Exception:
        day28_mcp_tool_calls_total.labels(server="mcp-data", tool="read_erp", outcome="error").inc()
        raise


@mcp.tool()
def query_gold(
    view: str = "account_facts",
    account_id: str | None = None,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Query published Gold Lakehouse metrics via the pipeline API.

    Use for confirmed order revenue, account facts, or regional summaries.
    Always returns the published gold_version.
    Parameters:
      - view (default 'account_facts'): 'account_facts' or 'region_summary'.
      - account_id (required when view='account_facts'): '^C-\\d+$'.
    Allowed roles: viewer, analyst, admin.
    """
    _authorize("query_gold", ctx)
    if view not in VALID_GOLD_VIEWS:
        raise ValueError(f"view must be one of {sorted(VALID_GOLD_VIEWS)}")
    if view == "account_facts":
        if not account_id or not ACCOUNT_ID_RE.match(account_id.strip()):
            raise ValueError("account_id matching ^C-\\d+$ is required for view='account_facts'")

    base_url = _get_pipeline_url()
    headers = _get_pipeline_headers()
    try:
        with httpx.Client(timeout=15.0) as client:
            pub_resp = client.get(f"{base_url}/publication", headers=headers)
            pub_resp.raise_for_status()
            publication = pub_resp.json()

            if view == "account_facts":
                data_resp = client.get(
                    f"{base_url}/facts/{account_id.strip()}",
                    headers=headers,
                )
            else:
                data_resp = client.get(
                    f"{base_url}/gold/region_summary",
                    headers=headers,
                )
            data_resp.raise_for_status()
            payload = data_resp.json()

        gold_version = (
            payload.get("gold_version")
            if isinstance(payload, dict) and payload.get("gold_version") is not None
            else publication.get("gold_version")
        )
        day28_mcp_tool_calls_total.labels(server="mcp-data", tool="query_gold", outcome="ok").inc()
        return {
            "view": view,
            "gold_version": gold_version,
            "publication": publication,
            "data": payload,
        }
    except Exception:
        day28_mcp_tool_calls_total.labels(server="mcp-data", tool="query_gold", outcome="error").inc()
        raise


@mcp.tool()
def get_lineage(limit: int = 10, ctx: Context | None = None) -> dict[str, Any]:
    """Retrieve recent OpenLineage pipeline run events from the pipeline API.

    Use when answering questions about data provenance, pipeline runs, or Gold freshness.
    Parameters:
      - limit (default 10): integer between 1 and 100.
    Allowed roles: viewer, analyst, admin.
    """
    _authorize("get_lineage", ctx)
    if not isinstance(limit, int) or isinstance(limit, bool) or not (1 <= limit <= 100):
        raise ValueError("limit must be an integer between 1 and 100")

    base_url = _get_pipeline_url()
    headers = _get_pipeline_headers()
    try:
        with httpx.Client(timeout=15.0) as client:
            resp = client.get(
                f"{base_url}/lineage/events",
                params={"limit": limit},
                headers=headers,
            )
            resp.raise_for_status()
            payload = resp.json()
        events = payload if isinstance(payload, list) else payload.get("events", [])
        day28_mcp_tool_calls_total.labels(server="mcp-data", tool="get_lineage", outcome="ok").inc()
        return {"count": len(events), "events": events}
    except Exception:
        day28_mcp_tool_calls_total.labels(server="mcp-data", tool="get_lineage", outcome="error").inc()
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
