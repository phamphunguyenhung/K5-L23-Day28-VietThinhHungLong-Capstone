# @status: ACTIVE_SSOT
# @ttl: permanent
# @owner: agent-06
# @created: 2026-12-15
# @expires: never
"""Checkpoint 4 verification: LiteLLM, JWT, 3 MCP servers, and A2A research-agent."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import uuid
from pathlib import Path
from typing import Any

import httpx
import jwt
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from shared.auth import (  # noqa: E402
    AuthError,
    ForbiddenError,
    check_tool_permission,
    issue_token,
    verify_token,
)


def _load_dotenv(env_path: Path) -> None:
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = val


def _parse_tool_result(result: Any) -> Any:
    if getattr(result, "structuredContent", None) is not None:
        return result.structuredContent
    for item in getattr(result, "content", []) or []:
        text = getattr(item, "text", None)
        if isinstance(text, str):
            try:
                return json.loads(text)
            except json.JSONDecodeError:
                return text
    return None


async def _call_mcp_tool(
    url: str,
    token: str,
    tool_name: str,
    arguments: dict[str, Any],
) -> tuple[bool, Any]:
    headers = {"Authorization": f"Bearer {token}"}
    async with streamablehttp_client(url, headers=headers) as (read_stream, write_stream, _):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            result = await session.call_tool(tool_name, arguments)
            is_err = bool(getattr(result, "isError", False))
            return is_err, _parse_tool_result(result)


def verify_jwt_local() -> None:
    print("[1/5] Verifying shared/auth.py JWT & RBAC...")
    secret = os.environ.get("JWT_SECRET", "")
    assert secret, "JWT_SECRET must be set"

    for role in ("viewer", "analyst", "admin", "research"):
        tok = issue_token(f"test-{role}", role=role, ttl_seconds=60)
        claims = verify_token(tok)
        assert claims["sub"] == f"test-{role}"
        assert claims["role"] == role
        assert claims["iss"] == "vin-day28"

    # Reject wrong issuer
    bad_iss = jwt.encode(
        {"iss": "wrong", "sub": "u", "role": "admin", "exp": 9999999999},
        secret,
        algorithm="HS256",
    )
    try:
        verify_token(bad_iss)
        raise AssertionError("Expected AuthError for wrong issuer")
    except AuthError:
        pass

    # Reject alg=none
    none_tok = jwt.encode(
        {"iss": "vin-day28", "sub": "u", "role": "admin", "exp": 9999999999},
        "",
        algorithm="none",
    )
    try:
        verify_token(none_tok)
        raise AssertionError("Expected AuthError for alg=none")
    except AuthError:
        pass

    # RBAC matrix spot checks
    check_tool_permission("viewer", "read_crm")
    check_tool_permission("analyst", "read_erp")
    check_tool_permission("analyst", "create_credit_request")
    for denied in ("read_erp", "create_credit_request", "ask_research_agent"):
        try:
            check_tool_permission("viewer", denied)
            raise AssertionError(f"Expected ForbiddenError for viewer calling {denied}")
        except ForbiddenError:
            pass
    print("  OK: JWT & RBAC checks passed")


def verify_litellm() -> None:
    print("[2/5] Verifying LiteLLM gateway...")
    base = os.environ.get("LITELLM_URL", "http://127.0.0.1:28108").rstrip("/")
    master_key = os.environ.get("LITELLM_MASTER_KEY", "")
    assert master_key, "LITELLM_MASTER_KEY must be set"
    headers = {"Authorization": f"Bearer {master_key}"}

    with httpx.Client(timeout=30.0) as client:
        r_live = client.get(f"{base}/health/liveliness")
        assert r_live.status_code == 200, f"LiteLLM liveliness failed: {r_live.status_code}"

        r_models = client.get(f"{base}/v1/models", headers=headers)
        assert r_models.status_code == 200, f"/v1/models failed: {r_models.text}"
        model_ids = {m["id"] for m in r_models.json().get("data", [])}
        assert "llm" in model_ids and "embed" in model_ids, f"Missing models: {model_ids}"

        r_emb = client.post(
            f"{base}/v1/embeddings",
            headers=headers,
            json={"model": "embed", "input": "Kiểm tra embedding tiếng Việt"},
        )
        assert r_emb.status_code == 200, f"/v1/embeddings failed: {r_emb.text}"
        vec = r_emb.json()["data"][0]["embedding"]
        assert len(vec) == 384, f"Expected 384-dim embedding, got {len(vec)}"

        r_chat = client.post(
            f"{base}/v1/chat/completions",
            headers=headers,
            json={
                "model": "llm",
                "temperature": 0,
                "max_tokens": 32,
                "messages": [{"role": "user", "content": "Trả lời đúng 1 từ: OK"}],
            },
        )
        assert r_chat.status_code == 200, f"/v1/chat/completions failed: {r_chat.text}"
        content = r_chat.json()["choices"][0]["message"]["content"].strip()
        assert content, "LiteLLM returned empty chat content"
    print("  OK: LiteLLM liveliness, embed (384d), and llm chat passed")


async def verify_mcp_servers() -> None:
    print("[3/5] Verifying 3 MCP servers (data, knowledge, actions)...")
    data_base = os.environ.get("MCP_DATA_URL", "http://127.0.0.1:28112/mcp")
    know_base = os.environ.get("MCP_KNOWLEDGE_URL", "http://127.0.0.1:28113/mcp")
    act_base = os.environ.get("MCP_ACTIONS_URL", "http://127.0.0.1:28114/mcp")

    viewer_tok = issue_token("verify-viewer", role="viewer", ttl_seconds=300)
    analyst_tok = issue_token("verify-analyst", role="analyst", ttl_seconds=300)

    # Health checks
    with httpx.Client(timeout=10.0) as client:
        for base in (data_base, know_base, act_base):
            health_url = base.rsplit("/mcp", 1)[0] + "/health"
            r = client.get(health_url)
            assert r.status_code == 200, f"Health check failed for {health_url}: {r.status_code}"

    # mcp-data: describe_dataset & read_crm as viewer
    is_err, desc = await _call_mcp_tool(data_base, viewer_tok, "describe_dataset", {})
    assert not is_err and "datasets" in desc, f"describe_dataset failed: {desc}"

    is_err, crm = await _call_mcp_tool(data_base, viewer_tok, "read_crm", {"limit": 1})
    assert not is_err and crm.get("count", 0) >= 1, f"read_crm failed: {crm}"
    sample_account_id = crm["accounts"][0]["id"]

    # mcp-data: query_gold includes gold_version
    is_err, gold = await _call_mcp_tool(
        data_base,
        viewer_tok,
        "query_gold",
        {"view": "account_facts", "account_id": sample_account_id},
    )
    assert not is_err and gold.get("gold_version") is not None, f"query_gold missing gold_version: {gold}"

    is_err, lineage = await _call_mcp_tool(data_base, viewer_tok, "get_lineage", {"limit": 3})
    assert not is_err and "events" in lineage, f"get_lineage failed: {lineage}"

    # mcp-data: viewer denied on read_erp
    is_err, denied_erp = await _call_mcp_tool(data_base, viewer_tok, "read_erp", {"limit": 1})
    assert is_err, f"Expected viewer to be denied on read_erp, got: {denied_erp}"

    # Verify denied metric incremented on mcp-data
    with httpx.Client(timeout=10.0) as client:
        metrics_url = data_base.rsplit("/mcp", 1)[0] + "/metrics"
        m_text = client.get(metrics_url).text
        assert 'day28_agent_tool_denied_total{role="viewer",tool="read_erp"}' in m_text or (
            'day28_agent_tool_denied_total{tool="read_erp",role="viewer"}' in m_text
        ), "Expected day28_agent_tool_denied_total metric for read_erp/viewer"

    # mcp-data: analyst allowed on read_erp
    is_err, erp = await _call_mcp_tool(data_base, analyst_tok, "read_erp", {"limit": 2})
    assert not is_err and "records" in erp, f"analyst read_erp failed: {erp}"

    # mcp-knowledge: search_documents as viewer
    is_err, docs = await _call_mcp_tool(
        know_base,
        viewer_tok,
        "search_documents",
        {"query": "hạn mức tín dụng", "top_k": 2},
    )
    assert not is_err, f"mcp-knowledge search_documents failed: {docs}"

    # mcp-actions: viewer denied on create_credit_request
    idem_key = f"cp4-verify-{uuid.uuid4().hex[:16]}"
    is_err, denied_act = await _call_mcp_tool(
        act_base,
        viewer_tok,
        "create_credit_request",
        {
            "account_id": sample_account_id,
            "requested_vnd": 10_000_000,
            "reason": "CP4 viewer denial test",
            "idempotency_key": idem_key,
        },
    )
    assert is_err, f"Expected viewer to be denied on create_credit_request, got: {denied_act}"

    # mcp-actions: analyst creates & replays idempotently
    is_err, created_res = await _call_mcp_tool(
        act_base,
        analyst_tok,
        "create_credit_request",
        {
            "account_id": sample_account_id,
            "requested_vnd": 10_000_000,
            "reason": "CP4 idempotency test",
            "idempotency_key": idem_key,
        },
    )
    assert not is_err and created_res.get("created") is True, f"create_credit_request failed: {created_res}"
    assert created_res.get("idempotent_replay") is False
    req_id = created_res["request_id"]
    assert req_id.startswith("R-"), f"Unexpected request_id: {req_id}"

    is_err, replay_res = await _call_mcp_tool(
        act_base,
        analyst_tok,
        "create_credit_request",
        {
            "account_id": sample_account_id,
            "requested_vnd": 10_000_000,
            "reason": "CP4 idempotency test",
            "idempotency_key": idem_key,
        },
    )
    assert not is_err and replay_res["request_id"] == req_id, f"Replay mismatch: {replay_res}"
    assert replay_res.get("created") is False and replay_res.get("idempotent_replay") is True
    print("  OK: All 3 MCP servers verified (RBAC + Gold + Idempotency)")


def verify_research_agent() -> None:
    print("[4/5] Verifying A2A research-agent...")
    base = os.environ.get("RESEARCH_AGENT_URL", "http://127.0.0.1:28111").rstrip("/")
    a2a_token = os.environ.get("A2A_TOKEN", "")
    assert a2a_token, "A2A_TOKEN must be set"

    with httpx.Client(timeout=45.0) as client:
        r_health = client.get(f"{base}/health")
        assert r_health.status_code == 200

        r_card = client.get(f"{base}/.well-known/agent-card.json")
        assert r_card.status_code == 200, f"Agent card failed: {r_card.status_code}"
        card = r_card.json()
        skill_ids = {s.get("id") for s in card.get("skills", [])}
        assert "policy-research" in skill_ids, f"Missing policy-research skill in {card}"

        # Unauthenticated POST must fail with 401
        r_unauth = client.post(
            f"{base}/",
            json={"jsonrpc": "2.0", "id": "1", "method": "tasks/send", "params": {}},
        )
        assert r_unauth.status_code == 401, f"Expected 401 without A2A_TOKEN, got {r_unauth.status_code}"

        # Authenticated A2A task
        r_task = client.post(
            f"{base}/",
            headers={"Authorization": f"Bearer {a2a_token}"},
            json={
                "jsonrpc": "2.0",
                "id": "cp4-a2a-1",
                "method": "tasks/send",
                "params": {
                    "id": f"task-{uuid.uuid4().hex[:8]}",
                    "message": {
                        "role": "user",
                        "parts": [
                            {"type": "text", "text": "Trần hạn mức tín dụng theo từng phân khúc là bao nhiêu?"}
                        ],
                    },
                },
            },
        )
        assert r_task.status_code == 200, f"A2A task HTTP error: {r_task.text}"
        result = r_task.json().get("result", {})
        assert result.get("status", {}).get("state") == "completed", f"Task not completed: {result}"
        artifact_names = {a.get("name") for a in result.get("artifacts", [])}
        assert {"answer", "sources"}.issubset(artifact_names), f"Missing artifacts: {artifact_names}"
    print("  OK: A2A agent card + authenticated research task passed")


def main() -> int:
    _load_dotenv(ROOT_DIR / ".env")
    verify_jwt_local()
    verify_litellm()
    asyncio.run(verify_mcp_servers())
    verify_research_agent()
    print("[5/5] CP4 verification PASSED.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
