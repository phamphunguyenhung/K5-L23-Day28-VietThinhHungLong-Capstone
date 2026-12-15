# @status: ACTIVE_SSOT
# @ttl: permanent
# @owner: agent-05
# @created: 2026-12-15
# @expires: never
"""MCP Knowledge Server (port 28113) for Day 28 Capstone.

Exposes Streamable HTTP MCP endpoint at /mcp with tools:
- search_documents(query, top_k=5, category=None)
- get_document(doc_id)

Every tool call verifies HS256 JWT (iss="vin-day28", sub, role, exp) from
Authorization or x-mcp-knowledge-authorization header and enforces min_role
filtering directly inside Qdrant queries.
"""

from __future__ import annotations

import contextvars
import logging
import os
from contextlib import asynccontextmanager
from typing import Any

import httpx
import jwt
from fastapi import FastAPI, Request, Response
from mcp.server.fastmcp import Context, FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from qdrant_client import QdrantClient
from qdrant_client.models import FieldCondition, Filter, MatchAny, MatchValue

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s [mcp-knowledge] %(message)s",
)
logger = logging.getLogger("mcp-knowledge")

JWT_ISSUER = "vin-day28"
EMBED_DIM = 384
VALID_ROLES = {"viewer", "analyst", "admin", "research"}
VALID_CATEGORIES = {"credit", "order", "data", "ops", "privacy", "agent", "vendor"}

ALLOWED_DOC_ROLES: dict[str, list[str]] = {
    "viewer": ["viewer"],
    "research": ["viewer"],
    "analyst": ["viewer", "analyst"],
    "admin": ["viewer", "analyst", "admin"],
}

ROLE_RANK: dict[str, int] = {
    "viewer": 1,
    "research": 1,
    "analyst": 2,
    "admin": 3,
}

day28_mcp_calls_total = Counter(
    "day28_mcp_calls_total",
    "Total MCP tool calls",
    ["server", "tool", "outcome"],
)

_auth_header_var: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "auth_header", default=None
)


def _get_env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def _extract_bearer_token(raw_header: str | None) -> str:
    if not raw_header:
        raise PermissionError("Unauthorized: missing Authorization header")
    value = raw_header.strip()
    if value.lower().startswith("bearer "):
        token = value[7:].strip()
    else:
        token = value
    if not token:
        raise PermissionError("Unauthorized: empty Bearer token")
    return token


def _verify_jwt(tool_name: str, ctx: Context | None = None) -> dict[str, Any]:
    raw_header = _auth_header_var.get()
    if not raw_header and ctx is not None:
        try:
            req = ctx.request_context.request
            if req is not None:
                raw_header = req.headers.get(
                    "x-mcp-knowledge-authorization"
                ) or req.headers.get("authorization")
        except Exception:
            raw_header = None

    jwt_secret = _get_env("JWT_SECRET")
    if not jwt_secret:
        logger.error("JWT_SECRET is not configured")
        day28_mcp_calls_total.labels(
            server="mcp-knowledge", tool=tool_name, outcome="error"
        ).inc()
        raise RuntimeError("Server authentication is not configured")

    try:
        token = _extract_bearer_token(raw_header)
        claims = jwt.decode(
            token,
            jwt_secret,
            algorithms=["HS256"],
            issuer=JWT_ISSUER,
            options={"require": ["exp", "sub", "role"]},
        )
    except PermissionError:
        day28_mcp_calls_total.labels(
            server="mcp-knowledge", tool=tool_name, outcome="denied"
        ).inc()
        raise
    except jwt.PyJWTError as exc:
        day28_mcp_calls_total.labels(
            server="mcp-knowledge", tool=tool_name, outcome="denied"
        ).inc()
        raise PermissionError(f"Unauthorized: invalid JWT ({type(exc).__name__})") from exc

    role = claims.get("role")
    if role not in VALID_ROLES:
        day28_mcp_calls_total.labels(
            server="mcp-knowledge", tool=tool_name, outcome="denied"
        ).inc()
        raise PermissionError(f"Forbidden: unknown role '{role}'")

    return claims


def _get_qdrant_client() -> QdrantClient:
    qdrant_url = _get_env("QDRANT_URL", "http://qdrant:6333")
    qdrant_api_key = _get_env("QDRANT_API_KEY") or None
    return QdrantClient(url=qdrant_url, api_key=qdrant_api_key, timeout=15.0)


async def _embed_query(text: str) -> list[float]:
    litellm_url = _get_env("LITELLM_URL", "http://litellm:4000").rstrip("/")
    litellm_api_key = _get_env("LITELLM_API_KEY")
    embed_model = _get_env("EMBED_MODEL", "embed")

    headers = {"Content-Type": "application/json"}
    if litellm_api_key:
        headers["Authorization"] = f"Bearer {litellm_api_key}"

    async with httpx.AsyncClient(timeout=20.0) as client:
        resp = await client.post(
            f"{litellm_url}/v1/embeddings",
            headers=headers,
            json={"model": embed_model, "input": [text]},
        )
        resp.raise_for_status()
        payload = resp.json()

    vector = payload["data"][0]["embedding"]
    if not isinstance(vector, list) or len(vector) != EMBED_DIM:
        raise RuntimeError(
            f"Invalid embedding dimension: expected {EMBED_DIM}, got {len(vector) if isinstance(vector, list) else type(vector).__name__}"
        )
    return vector


mcp = FastMCP(
    "mcp-knowledge",
    stateless_http=True,
    json_response=True,
    streamable_http_path="/mcp",
)


@mcp.tool()
async def search_documents(
    query: str,
    top_k: int = 5,
    category: str | None = None,
    ctx: Context | None = None,
) -> list[dict[str, Any]]:
    """Tìm kiếm ngữ nghĩa tài liệu chính sách doanh nghiệp từ Qdrant.

    Khi nào dùng: Tra cứu quy định hạn mức tín dụng, điều kiện nâng hạn mức, quy trình duyệt,
    định nghĩa dữ liệu Lakehouse, bảo mật, hoặc chính sách nhà cung cấp.
    Tham số:
    - query: Câu hỏi hoặc từ khóa tìm kiếm tiếng Việt (1..2000 ký tự).
    - top_k: Số lượng tài liệu trả về (1..20, mặc định 5).
    - category: Tùy chọn lọc theo nhóm (credit|order|data|ops|privacy|agent|vendor).
    Quyền: viewer, analyst, admin, research (tự động lọc tài liệu theo min_role trong Qdrant).
    """
    claims = _verify_jwt("search_documents", ctx)
    role = claims["role"]

    if not isinstance(query, str) or not (1 <= len(query.strip()) <= 2000):
        day28_mcp_calls_total.labels(
            server="mcp-knowledge", tool="search_documents", outcome="error"
        ).inc()
        raise ValueError("query must be a non-empty string up to 2000 characters")

    if not isinstance(top_k, int) or not (1 <= top_k <= 20):
        day28_mcp_calls_total.labels(
            server="mcp-knowledge", tool="search_documents", outcome="error"
        ).inc()
        raise ValueError("top_k must be an integer between 1 and 20")

    if category is not None:
        category = category.strip().lower()
        if category not in VALID_CATEGORIES:
            day28_mcp_calls_total.labels(
                server="mcp-knowledge", tool="search_documents", outcome="error"
            ).inc()
            raise ValueError(
                f"category must be one of {sorted(VALID_CATEGORIES)}, got '{category}'"
            )

    try:
        vector = await _embed_query(query.strip())
        allowed_roles = ALLOWED_DOC_ROLES[role]
        must_conditions: list[FieldCondition] = [
            FieldCondition(key="min_role", match=MatchAny(any=allowed_roles))
        ]
        if category:
            must_conditions.append(
                FieldCondition(key="category", match=MatchValue(value=category))
            )

        collection = _get_env("QDRANT_COLLECTION", "docs")
        qdrant = _get_qdrant_client()
        response = qdrant.query_points(
            collection_name=collection,
            query=vector,
            query_filter=Filter(must=must_conditions),
            limit=top_k,
            with_payload=True,
        )

        results: list[dict[str, Any]] = []
        for point in response.points:
            pl = point.payload or {}
            results.append(
                {
                    "doc_id": pl.get("doc_id") or pl.get("id"),
                    "title": pl.get("title", ""),
                    "category": pl.get("category", ""),
                    "min_role": pl.get("min_role", ""),
                    "score": round(float(point.score), 6),
                    "content": pl.get("content", ""),
                }
            )

        day28_mcp_calls_total.labels(
            server="mcp-knowledge", tool="search_documents", outcome="ok"
        ).inc()
        return results
    except Exception:
        day28_mcp_calls_total.labels(
            server="mcp-knowledge", tool="search_documents", outcome="error"
        ).inc()
        raise


@mcp.tool()
async def get_document(
    doc_id: str,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Lấy toàn văn một tài liệu chính sách theo mã tài liệu (doc_id).

    Khi nào dùng: Khi cần đọc đầy đủ nội dung của một mã tài liệu cụ thể như DOC-CREDIT-01
    hoặc DOC-VENDOR-07.
    Tham số:
    - doc_id: Mã tài liệu dạng DOC-<NHÓM>-<NN> (1..64 ký tự).
    Quyền: viewer, analyst, admin, research. Trả về lỗi 403/PermissionError nếu vai trò
    người gọi thấp hơn min_role của tài liệu.
    """
    claims = _verify_jwt("get_document", ctx)
    role = claims["role"]

    if not isinstance(doc_id, str) or not (1 <= len(doc_id.strip()) <= 64):
        day28_mcp_calls_total.labels(
            server="mcp-knowledge", tool="get_document", outcome="error"
        ).inc()
        raise ValueError("doc_id must be a non-empty string up to 64 characters")

    clean_doc_id = doc_id.strip()
    collection = _get_env("QDRANT_COLLECTION", "docs")
    allowed_roles = ALLOWED_DOC_ROLES[role]

    try:
        qdrant = _get_qdrant_client()
        points, _ = qdrant.scroll(
            collection_name=collection,
            scroll_filter=Filter(
                must=[
                    FieldCondition(key="doc_id", match=MatchValue(value=clean_doc_id)),
                    FieldCondition(key="min_role", match=MatchAny(any=allowed_roles)),
                ]
            ),
            limit=1,
            with_payload=True,
        )

        if points:
            pl = points[0].payload or {}
            day28_mcp_calls_total.labels(
                server="mcp-knowledge", tool="get_document", outcome="ok"
            ).inc()
            return {
                "doc_id": pl.get("doc_id") or pl.get("id"),
                "title": pl.get("title", ""),
                "category": pl.get("category", ""),
                "min_role": pl.get("min_role", ""),
                "content": pl.get("content", ""),
            }

        # Check if document exists at a higher min_role (fetch min_role only, no content)
        meta_points, _ = qdrant.scroll(
            collection_name=collection,
            scroll_filter=Filter(
                must=[FieldCondition(key="doc_id", match=MatchValue(value=clean_doc_id))]
            ),
            limit=1,
            with_payload=["min_role"],
        )
        if meta_points:
            doc_min_role = (meta_points[0].payload or {}).get("min_role", "admin")
            if ROLE_RANK.get(role, 0) < ROLE_RANK.get(doc_min_role, 99):
                day28_mcp_calls_total.labels(
                    server="mcp-knowledge", tool="get_document", outcome="denied"
                ).inc()
                raise PermissionError(
                    f"Forbidden (403): role '{role}' cannot access document requiring '{doc_min_role}'"
                )

        day28_mcp_calls_total.labels(
            server="mcp-knowledge", tool="get_document", outcome="error"
        ).inc()
        raise ValueError(f"Document '{clean_doc_id}' not found")
    except (PermissionError, ValueError):
        raise
    except Exception:
        day28_mcp_calls_total.labels(
            server="mcp-knowledge", tool="get_document", outcome="error"
        ).inc()
        raise


mcp_http_app = mcp.streamable_http_app()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    async with mcp.session_manager.run():
        yield


app = FastAPI(title="mcp-knowledge", lifespan=lifespan)


@app.middleware("http")
async def capture_auth_header(request: Request, call_next):
    raw = request.headers.get("x-mcp-knowledge-authorization") or request.headers.get(
        "authorization"
    )
    ctx_token = _auth_header_var.set(raw)
    try:
        return await call_next(request)
    finally:
        _auth_header_var.reset(ctx_token)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok", "service": "mcp-knowledge"}


@app.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


app.mount("/", mcp_http_app)
