#!/usr/bin/env python3
"""Day 28 Capstone - Automated 12-step End-to-End Demo Script.

Demonstrates the full data + agent + observability loop:
  1. Show initial CRM/ERP state and Gold publication version
  2. Update a customer's credit limit in Postgres CRM (within segment cap)
  3. Observe CDC ingestion into Bronze/Silver (via Airflow or pipeline API)
  4. Observe Gold version bump and updated account_facts
  5. Ask agent-api in Vietnamese about the customer's credit limit & revenue
  6. Verify grounded answer against independent /tools/call ground truth
  7. Ask a Vietnamese policy question and verify [DOC-...] citation
  8. Trigger a credit limit increase request -> HITL approval_required
  9. Attempt /chat/resume as viewer -> assert HTTP 403
 10. Approve /chat/resume as analyst -> assert status=done
 11. Verify exactly 1 new row in Postgres erp.credit_requests (submitted)
 12. Print Grafana, Prometheus, and Langfuse URLs & sessionId for inspection
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import httpx

ROOT_DIR = Path(__file__).resolve().parents[1]
AGENT_URL = os.environ.get("AGENT_API_URL", "http://127.0.0.1:28101")
PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://127.0.0.1:28116")
GRAFANA_URL = os.environ.get("GRAFANA_URL", "http://127.0.0.1:28105")
PROMETHEUS_URL = os.environ.get("PROMETHEUS_URL", "http://127.0.0.1:28106")
LANGFUSE_URL = os.environ.get("LANGFUSE_URL", "http://127.0.0.1:28109")

SEGMENT_CAPS_VND = {
    "sme": 400_000_000,
    "mid": 2_000_000_000,
    "enterprise": 10_000_000_000,
}


def load_dotenv(path: Path) -> dict[str, str]:
    """Load key=value pairs from a dotenv file."""
    env: dict[str, str] = {}
    if not path.exists():
        return env
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        env[key.strip()] = val.strip().strip('"').strip("'")
    return env


def cfg(env_map: dict[str, str], key: str, default: str = "") -> str:
    return os.environ.get(key) or env_map.get(key) or default


def step_banner(step: int, title: str) -> None:
    print(f"\n{'=' * 72}")
    print(f"[STEP {step:02d}/12] {title}")
    print("=" * 72)


def psql_exec(sql: str) -> str:
    """Run SQL against Postgres capstone DB inside the running container."""
    cmd = [
        "docker",
        "compose",
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        "postgres",
        "-d",
        "capstone",
        "-t",
        "-A",
        "-c",
        sql,
    ]
    proc = subprocess.run(
        cmd,
        cwd=str(ROOT_DIR),
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=30,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"psql failed ({proc.returncode}): {proc.stderr.strip()}")
    return proc.stdout.strip()


def login(client: httpx.Client, username: str, password: str) -> str:
    resp = client.post(
        f"{AGENT_URL}/auth/login",
        json={"username": username, "password": password},
    )
    resp.raise_for_status()
    return resp.json()["access_token"]


def call_tool(
    client: httpx.Client, token: str, tool: str, args: dict[str, Any]
) -> dict[str, Any]:
    resp = client.post(
        f"{AGENT_URL}/tools/call",
        headers={"Authorization": f"Bearer {token}"},
        json={"tool": tool, "args": args},
    )
    resp.raise_for_status()
    return resp.json().get("result", {})


def get_publication(client: httpx.Client, pipeline_token: str) -> dict[str, Any]:
    resp = client.get(
        f"{PIPELINE_URL}/publication",
        headers={"Authorization": f"Bearer {pipeline_token}"},
    )
    resp.raise_for_status()
    return resp.json()


def trigger_pipeline_cycle(client: httpx.Client, pipeline_token: str) -> None:
    """Trigger bronze -> silver -> contract -> gold -> publish via pipeline API."""
    run_id = f"demo-e2e-{uuid.uuid4().hex[:8]}"
    headers = {"Authorization": f"Bearer {pipeline_token}"}
    for step in ("bronze", "silver", "contract", "gold", "publish"):
        resp = client.post(
            f"{PIPELINE_URL}/steps/{step}",
            headers=headers,
            json={"airflow_run_id": run_id},
            timeout=120.0,
        )
        resp.raise_for_status()
        data = resp.json()
        print(f"  pipeline/{step}: {json.dumps(data, ensure_ascii=False)}")
        if step == "bronze" and not data.get("changed", True):
            print("  [info] bronze returned changed=false; continuing check.")


def run_demo(wait_cdc_seconds: int, trigger_pipeline: bool) -> int:
    env_map = load_dotenv(ROOT_DIR / ".env")
    analyst_pw = cfg(env_map, "ANALYST_PASSWORD")
    viewer_pw = cfg(env_map, "VIEWER_PASSWORD")
    pipeline_token = cfg(env_map, "PIPELINE_TOKEN")

    if not analyst_pw or not viewer_pw or not pipeline_token:
        print(
            "ERROR: ANALYST_PASSWORD, VIEWER_PASSWORD, and PIPELINE_TOKEN must be set in .env or environment.",
            file=sys.stderr,
        )
        return 2

    with httpx.Client(timeout=120.0) as client:
        # 1. Show CRM/ERP & Gold publication
        step_banner(1, "Login & Inspect Initial CRM / ERP / Gold State")
        analyst_token = login(client, "analyst", analyst_pw)
        viewer_token = login(client, "viewer", viewer_pw)

        crm_res = call_tool(client, analyst_token, "read_crm", {"limit": 5})
        accounts = crm_res.get("rows") or crm_res.get("accounts") or []
        if not accounts:
            raise RuntimeError(f"No CRM accounts returned: {crm_res}")

        target = next(
            (a for a in accounts if a.get("status") == "active" and a.get("segment") in SEGMENT_CAPS_VND),
            accounts[0],
        )
        account_id = target["id"]
        segment = target.get("segment", "sme")
        old_credit = int(target.get("credit_vnd", 0))
        cap = SEGMENT_CAPS_VND.get(segment, 400_000_000)

        erp_res = call_tool(
            client,
            analyst_token,
            "read_erp",
            {"account_id": account_id, "kind": "orders", "limit": 5},
        )
        pub_before = get_publication(client, pipeline_token)
        gold_ver_before = int(pub_before.get("gold_version", 0))
        print(f"  Selected customer: {account_id} ({target.get('display_name')}, segment={segment})")
        print(f"  Initial credit_vnd={old_credit:,}, orders_sample={len(erp_res.get('rows', erp_res.get('orders', [])))}")
        print(f"  Initial Gold version={gold_ver_before}")

        # 2. Update customer credit limit in Postgres CRM
        step_banner(2, f"Update Credit Limit for {account_id} in Postgres CRM")
        delta = 10_000_000
        new_credit = old_credit + delta if old_credit + delta <= cap else max(10_000_000, old_credit - delta)
        psql_exec(
            f"UPDATE crm.accounts SET credit_vnd = {new_credit}, updated_at = NOW() WHERE id = '{account_id}';"
        )
        print(f"  Updated crm.accounts[{account_id}].credit_vnd: {old_credit:,} -> {new_credit:,} VND")

        # 3. Observe CDC -> Bronze/Silver
        step_banner(3, "Observe CDC Ingestion & Pipeline Processing")
        if trigger_pipeline:
            time.sleep(3)
            trigger_pipeline_cycle(client, pipeline_token)
        else:
            print(f"  Waiting up to {wait_cdc_seconds}s for Airflow CDC -> Gold DAG...")
            deadline = time.time() + wait_cdc_seconds
            bumped = False
            while time.time() < deadline:
                pub_now = get_publication(client, pipeline_token)
                if int(pub_now.get("gold_version", 0)) > gold_ver_before:
                    bumped = True
                    break
                time.sleep(5)
            if not bumped:
                print("  Airflow cycle did not bump yet; triggering pipeline steps directly...")
                trigger_pipeline_cycle(client, pipeline_token)

        # 4. Observe Gold version bump
        step_banner(4, "Verify Gold Version Bump & Updated Account Facts")
        pub_after = get_publication(client, pipeline_token)
        gold_ver_after = int(pub_after.get("gold_version", 0))
        if gold_ver_after <= gold_ver_before:
            raise AssertionError(
                f"Expected Gold version > {gold_ver_before}, got {gold_ver_after}"
            )
        gold_facts = call_tool(
            client,
            analyst_token,
            "query_gold",
            {"view": "account_facts", "account_id": account_id},
        )
        print(f"  Gold version bumped: {gold_ver_before} -> {gold_ver_after}")
        print(f"  Gold account_facts: {json.dumps(gold_facts, ensure_ascii=False)}")

        # 5. Ask agent in Vietnamese
        step_banner(5, "Ask Agent in Vietnamese About Updated Credit & Revenue")
        q1 = (
            f"Hãy cho biết hạn mức tín dụng hiện tại và doanh thu đã xác nhận "
            f"của khách hàng {account_id}, kèm phiên bản dữ liệu Gold."
        )
        chat1_resp = client.post(
            f"{AGENT_URL}/chat",
            headers={"Authorization": f"Bearer {analyst_token}"},
            json={"message": q1},
        )
        chat1_resp.raise_for_status()
        chat1 = chat1_resp.json()
        print(f"  thread_id={chat1['thread_id']} status={chat1['status']}")
        print(f"  tool_calls={chat1.get('tool_calls')}")
        print(f"  answer={chat1.get('answer')}")

        # 6. Verify grounded answer
        step_banner(6, "Verify Grounded Answer Against /tools/call Truth")
        tools_used = set(chat1.get("tool_calls", []))
        if not tools_used.intersection({"read_crm", "query_gold"}):
            raise AssertionError(f"Expected read_crm or query_gold in tool_calls, got {tools_used}")
        answer_digits = re.sub(r"[.,\s]", "", chat1.get("answer", ""))
        if str(new_credit) not in answer_digits and str(new_credit // 1_000_000) not in answer_digits:
            raise AssertionError(
                f"Updated credit {new_credit:,} not reflected in agent answer: {chat1.get('answer')}"
            )
        print("  [PASS] Grounded answer matches updated CRM/Gold values.")

        # 7. Ask policy with citation
        step_banner(7, "Ask Policy Question & Verify [DOC-...] Citation")
        q2 = "Điều kiện để nâng hạn mức tín dụng cho khách hàng là gì? Hãy trích dẫn mã tài liệu."
        chat2_resp = client.post(
            f"{AGENT_URL}/chat",
            headers={"Authorization": f"Bearer {analyst_token}"},
            json={"message": q2, "thread_id": chat1["thread_id"]},
        )
        chat2_resp.raise_for_status()
        chat2 = chat2_resp.json()
        print(f"  tool_calls={chat2.get('tool_calls')}")
        print(f"  answer={chat2.get('answer')}")
        if "search_documents" not in chat2.get("tool_calls", []):
            raise AssertionError(f"Expected search_documents in tool_calls, got {chat2.get('tool_calls')}")
        if not re.search(r"DOC-[A-Z0-9-]+", chat2.get("answer", "")):
            raise AssertionError("Expected [DOC-...] citation in policy answer.")
        print("  [PASS] Policy answer grounded with DOC citation.")

        # 8. Create credit request -> HITL approval_required
        step_banner(8, "Create Credit Increase Request (HITL Interrupt)")
        req_amount = 50_000_000
        q3 = (
            f"Tạo yêu cầu nâng hạn mức thêm {req_amount:,} VND cho khách hàng {account_id}, "
            f"lý do tăng sản lượng đơn hàng quý mới (demo-{uuid.uuid4().hex[:6]})."
        )
        chat3_resp = client.post(
            f"{AGENT_URL}/chat",
            headers={"Authorization": f"Bearer {analyst_token}"},
            json={"message": q3},
        )
        chat3_resp.raise_for_status()
        chat3 = chat3_resp.json()
        hitl_thread = chat3["thread_id"]
        print(f"  thread_id={hitl_thread} status={chat3['status']}")
        print(f"  interrupt={json.dumps(chat3.get('interrupt'), ensure_ascii=False)}")
        if chat3.get("status") != "approval_required":
            raise AssertionError(f"Expected approval_required, got {chat3}")

        # 9. Viewer resume -> 403
        step_banner(9, "Verify Viewer Cannot Approve HITL Request (HTTP 403)")
        viewer_resume = client.post(
            f"{AGENT_URL}/chat/resume",
            headers={"Authorization": f"Bearer {viewer_token}"},
            json={"thread_id": hitl_thread, "approve": True},
        )
        print(f"  viewer /chat/resume status_code={viewer_resume.status_code}")
        if viewer_resume.status_code != 403:
            raise AssertionError(f"Expected 403 for viewer resume, got {viewer_resume.status_code}")
        print("  [PASS] Viewer blocked with HTTP 403.")

        # 10. Analyst approve
        step_banner(10, "Analyst Approves HITL Request")
        before_count = int(
            psql_exec(
                f"SELECT COUNT(*) FROM erp.credit_requests WHERE account_id = '{account_id}' AND requested_vnd = {req_amount};"
            )
            or "0"
        )
        analyst_resume = client.post(
            f"{AGENT_URL}/chat/resume",
            headers={"Authorization": f"Bearer {analyst_token}"},
            json={"thread_id": hitl_thread, "approve": True},
        )
        analyst_resume.raise_for_status()
        resumed = analyst_resume.json()
        print(f"  status={resumed.get('status')} tool_calls={resumed.get('tool_calls')}")
        print(f"  answer={resumed.get('answer')}")
        if resumed.get("status") != "done":
            raise AssertionError(f"Expected status=done after approve, got {resumed}")

        # 11. Verify 1 ERP row
        step_banner(11, "Verify Exactly 1 New Row in Postgres erp.credit_requests")
        after_count = int(
            psql_exec(
                f"SELECT COUNT(*) FROM erp.credit_requests WHERE account_id = '{account_id}' AND requested_vnd = {req_amount};"
            )
            or "0"
        )
        delta_rows = after_count - before_count
        if delta_rows != 1:
            raise AssertionError(
                f"Expected exactly 1 new row in erp.credit_requests, got delta={delta_rows}"
            )
        latest_row = psql_exec(
            f"SELECT id, status, requested_vnd FROM erp.credit_requests "
            f"WHERE account_id = '{account_id}' AND requested_vnd = {req_amount} "
            f"ORDER BY updated_at DESC LIMIT 1;"
        )
        print(f"  [PASS] Verified 1 new ERP row: {latest_row}")

        # 12. Print Grafana & Langfuse URLs
        step_banner(12, "Observability Links (Grafana, Prometheus & Langfuse)")
        print(f"  Grafana Dashboard : {GRAFANA_URL}")
        print(f"  Prometheus UI     : {PROMETHEUS_URL}")
        print(f"  Langfuse Traces   : {LANGFUSE_URL}")
        print(f"  Trace sessionId 1 : analyst:{chat1['thread_id']}")
        print(f"  Trace sessionId 2 : analyst:{hitl_thread}")
        print("\n[DEMO E2E COMPLETED SUCCESSFULLY]")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Day 28 Capstone 12-step E2E Demo")
    parser.add_argument(
        "--wait-cdc",
        type=int,
        default=75,
        help="Seconds to wait for Airflow CDC->Gold DAG before triggering pipeline directly.",
    )
    parser.add_argument(
        "--trigger-pipeline",
        action="store_true",
        help="Immediately trigger pipeline /steps/* after CRM update instead of waiting for Airflow.",
    )
    args = parser.parse_args()
    try:
        return run_demo(wait_cdc_seconds=args.wait_cdc, trigger_pipeline=args.trigger_pipeline)
    except Exception as exc:
        print(f"\n[DEMO E2E FAILED] {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
