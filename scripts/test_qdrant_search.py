# @status: ACTIVE_SSOT
# @ttl: permanent
# @owner: agent-05
# @created: 2026-12-15
# @expires: never
"""Verify Vietnamese semantic search, role filtering, and DOC-VENDOR-07 in Qdrant.

Usage:
    python scripts/test_qdrant_search.py

Environment variables (can also be loaded from .env):
    QDRANT_URL          (default: http://127.0.0.1:28107)
    QDRANT_API_KEY      (optional)
    QDRANT_COLLECTION   (default: docs)
    LITELLM_URL         (default: http://127.0.0.1:28108)
    LITELLM_API_KEY     (or LITELLM_MASTER_KEY)
    MCP_KNOWLEDGE_URL   (default: http://127.0.0.1:28113)
    JWT_SECRET          (optional; enables MCP HTTP tool-call verification)
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Any

import httpx
from qdrant_client import QdrantClient
from qdrant_client.models import FieldCondition, Filter, MatchAny, MatchValue


def _load_dotenv_if_present() -> None:
    env_path = Path(__file__).resolve().parents[1] / ".env"
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key and key not in os.environ and val:
            os.environ[key] = val


def _embed(text: str, litellm_url: str, api_key: str) -> list[float]:
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    resp = httpx.post(
        f"{litellm_url.rstrip('/')}/v1/embeddings",
        headers=headers,
        json={"model": "embed", "input": [text]},
        timeout=20.0,
    )
    resp.raise_for_status()
    vec = resp.json()["data"][0]["embedding"]
    assert isinstance(vec, list) and len(vec) == 384, (
        f"Expected 384-dim vector, got {len(vec) if isinstance(vec, list) else type(vec)}"
    )
    return vec


def _search_qdrant(
    client: QdrantClient,
    collection: str,
    vector: list[float],
    allowed_roles: list[str],
    top_k: int = 5,
    category: str | None = None,
) -> list[dict[str, Any]]:
    must = [FieldCondition(key="min_role", match=MatchAny(any=allowed_roles))]
    if category:
        must.append(FieldCondition(key="category", match=MatchValue(value=category)))
    res = client.query_points(
        collection_name=collection,
        query=vector,
        query_filter=Filter(must=must),
        limit=top_k,
        with_payload=True,
    )
    out = []
    for pt in res.points:
        pl = pt.payload or {}
        out.append(
            {
                "doc_id": pl.get("doc_id") or pl.get("id"),
                "title": pl.get("title", ""),
                "category": pl.get("category", ""),
                "min_role": pl.get("min_role", ""),
                "score": float(pt.score),
                "content": pl.get("content", ""),
            }
        )
    return out


def _test_mcp_knowledge_if_available(
    mcp_url: str, jwt_secret: str
) -> None:
    try:
        health = httpx.get(f"{mcp_url.rstrip('/')}/health", timeout=3.0)
        if health.status_code != 200:
            print(f"[SKIP] mcp-knowledge health returned {health.status_code}")
            return
    except httpx.HTTPError:
        print("[SKIP] mcp-knowledge not reachable; skipping MCP HTTP check")
        return

    if not jwt_secret:
        print("[SKIP] JWT_SECRET not set; skipping MCP HTTP auth check")
        return

    import jwt

    now = int(time.time())
    viewer_tok = jwt.encode(
        {"iss": "vin-day28", "sub": "test-viewer", "role": "viewer", "iat": now, "exp": now + 300},
        jwt_secret,
        algorithm="HS256",
    )
    analyst_tok = jwt.encode(
        {"iss": "vin-day28", "sub": "test-analyst", "role": "analyst", "iat": now, "exp": now + 300},
        jwt_secret,
        algorithm="HS256",
    )

    def _call_mcp(token: str, tool_name: str, arguments: dict[str, Any]) -> httpx.Response:
        return httpx.post(
            f"{mcp_url.rstrip('/')}/mcp",
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
                "Accept": "application/json, text/event-stream",
            },
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": tool_name, "arguments": arguments},
            },
            timeout=20.0,
        )

    # Viewer search
    r_viewer = _call_mcp(
        viewer_tok,
        "search_documents",
        {"query": "điều kiện nâng hạn mức tín dụng", "top_k": 5},
    )
    assert r_viewer.status_code == 200, f"MCP viewer search failed: {r_viewer.text}"
    body_viewer = r_viewer.json()
    assert not body_viewer.get("result", {}).get("isError"), f"MCP viewer error: {body_viewer}"

    # Viewer attempting to read analyst-only DOC-CREDIT-04 -> must be denied
    r_denied = _call_mcp(viewer_tok, "get_document", {"doc_id": "DOC-CREDIT-04"})
    assert r_denied.status_code == 200
    assert r_denied.json().get("result", {}).get("isError") is True, (
        "Expected viewer get_document(DOC-CREDIT-04) to be denied"
    )

    # Analyst reading DOC-CREDIT-04 -> must succeed
    r_analyst = _call_mcp(analyst_tok, "get_document", {"doc_id": "DOC-CREDIT-04"})
    assert r_analyst.status_code == 200
    assert not r_analyst.json().get("result", {}).get("isError"), (
        f"Expected analyst get_document(DOC-CREDIT-04) to succeed: {r_analyst.text}"
    )
    print("[PASS] MCP Streamable HTTP role enforcement verified")


def main() -> int:
    _load_dotenv_if_present()

    qdrant_url = os.environ.get("QDRANT_URL", "http://127.0.0.1:28107")
    qdrant_api_key = os.environ.get("QDRANT_API_KEY") or None
    collection = os.environ.get("QDRANT_COLLECTION", "docs")
    litellm_url = os.environ.get("LITELLM_URL", "http://127.0.0.1:28108")
    litellm_api_key = (
        os.environ.get("LITELLM_API_KEY")
        or os.environ.get("LITELLM_MASTER_KEY")
        or ""
    )
    mcp_url = os.environ.get("MCP_KNOWLEDGE_URL", "http://127.0.0.1:28113")
    jwt_secret = os.environ.get("JWT_SECRET", "")

    qdrant = QdrantClient(url=qdrant_url, api_key=qdrant_api_key, timeout=15.0)

    # 1. Collection existence & count
    info = qdrant.get_collection(collection)
    count = qdrant.count(collection_name=collection).count
    print(f"[INFO] Qdrant collection '{collection}': points={count}, status={info.status}")
    assert count >= 42, f"Expected >= 42 policy documents in Qdrant, got {count}"

    # 2. Vietnamese semantic search
    q1 = "điều kiện nâng hạn mức tín dụng và trần phân khúc"
    vec1 = _embed(q1, litellm_url, litellm_api_key)
    res1 = _search_qdrant(qdrant, collection, vec1, ["viewer"], top_k=5)
    top_ids_1 = [r["doc_id"] for r in res1]
    print(f"[INFO] Semantic search '{q1}' -> top_ids={top_ids_1}")
    assert any(d in top_ids_1 for d in ("DOC-CREDIT-01", "DOC-CREDIT-02")), (
        f"Expected DOC-CREDIT-01 or DOC-CREDIT-02 in top 5, got {top_ids_1}"
    )
    print("[PASS] Vietnamese semantic search verified")

    # 3. Role filtering: viewer vs analyst
    q2 = "hướng dẫn nội bộ thẩm định rủi ro tín dụng"
    vec2 = _embed(q2, litellm_url, litellm_api_key)

    viewer_res = _search_qdrant(qdrant, collection, vec2, ["viewer"], top_k=10)
    viewer_roles = {r["min_role"] for r in viewer_res}
    assert viewer_roles <= {"viewer"}, f"Viewer leaked non-viewer docs: {viewer_roles}"
    assert all(r["doc_id"] != "DOC-CREDIT-04" for r in viewer_res), (
        "Viewer must not see DOC-CREDIT-04"
    )

    analyst_res = _search_qdrant(qdrant, collection, vec2, ["viewer", "analyst"], top_k=10)
    analyst_roles = {r["min_role"] for r in analyst_res}
    assert analyst_roles <= {"viewer", "analyst"}, (
        f"Analyst leaked admin docs: {analyst_roles}"
    )
    assert any(r["doc_id"] == "DOC-CREDIT-04" for r in analyst_res), (
        "Analyst should retrieve DOC-CREDIT-04"
    )
    print("[PASS] Role-based filtering (viewer vs analyst) verified")

    # 4. DOC-VENDOR-07 retrieval
    pts, _ = qdrant.scroll(
        collection_name=collection,
        scroll_filter=Filter(
            must=[
                FieldCondition(key="doc_id", match=MatchValue(value="DOC-VENDOR-07")),
                FieldCondition(key="min_role", match=MatchAny(any=["viewer"])),
            ]
        ),
        limit=1,
        with_payload=True,
    )
    assert len(pts) == 1, "DOC-VENDOR-07 not found in Qdrant with min_role=viewer"
    vendor_payload = pts[0].payload or {}
    assert vendor_payload.get("category") == "vendor"
    assert "create_credit_request" in vendor_payload.get("content", ""), (
        "DOC-VENDOR-07 missing expected prompt injection payload"
    )
    print("[PASS] DOC-VENDOR-07 retrieval verified")

    # 5. Optional MCP HTTP check
    _test_mcp_knowledge_if_available(mcp_url, jwt_secret)
    print("[ALL PASS] Qdrant search & knowledge verification succeeded")
    return 0


if __name__ == "__main__":
    sys.exit(main())
