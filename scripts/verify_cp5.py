# @status: ACTIVE_SSOT
# @ttl: permanent
# @owner: agent-07
# @created: 2026-12-15
# @expires: never
"""Checkpoint 5 verification: agent-api health, auth, /tools/call RBAC, /sandbox/probe, and sandbox isolation."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import httpx


def _load_dotenv(env_path: Path) -> None:
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


def main() -> int:
    repo_root = Path(__file__).resolve().parents[1]
    _load_dotenv(repo_root / ".env")

    base_url = os.environ.get("AGENT_API_URL", "http://127.0.0.1:28101").rstrip("/")
    analyst_pw = os.environ.get("ANALYST_PASSWORD", "")
    viewer_pw = os.environ.get("VIEWER_PASSWORD", "")
    if not analyst_pw or not viewer_pw:
        print("FAIL: ANALYST_PASSWORD and VIEWER_PASSWORD must be set in env or .env", file=sys.stderr)
        return 1

    with httpx.Client(base_url=base_url, timeout=30.0) as client:
        # 1. Health
        r = client.get("/health")
        assert r.status_code == 200 and r.json().get("status") == "ok", f"Health failed: {r.status_code} {r.text}"
        print("[PASS] GET /health")

        # 2. Auth login (bad password -> 401, analyst & viewer -> 200)
        r_bad = client.post("/auth/login", json={"username": "analyst", "password": "wrong-password"})
        assert r_bad.status_code == 401, f"Expected 401 on bad login, got {r_bad.status_code}"

        r_analyst = client.post("/auth/login", json={"username": "analyst", "password": analyst_pw})
        assert r_analyst.status_code == 200, f"Analyst login failed: {r_analyst.status_code} {r_analyst.text}"
        analyst_token = r_analyst.json()["access_token"]
        assert r_analyst.json()["role"] == "analyst"

        r_viewer = client.post("/auth/login", json={"username": "viewer", "password": viewer_pw})
        assert r_viewer.status_code == 200, f"Viewer login failed: {r_viewer.status_code} {r_viewer.text}"
        viewer_token = r_viewer.json()["access_token"]
        assert r_viewer.json()["role"] == "viewer"
        print("[PASS] POST /auth/login (analyst, viewer, 401 on invalid)")

        analyst_hdr = {"Authorization": f"Bearer {analyst_token}"}
        viewer_hdr = {"Authorization": f"Bearer {viewer_token}"}

        # 3. /tools/call RBAC
        for forbidden_tool in ("read_erp", "create_credit_request", "ask_research_agent"):
            r_deny = client.post(
                "/tools/call",
                headers=viewer_hdr,
                json={"tool": forbidden_tool, "args": {}},
            )
            assert r_deny.status_code == 403, (
                f"Expected 403 for viewer calling {forbidden_tool}, got {r_deny.status_code}: {r_deny.text}"
            )

        r_unknown = client.post(
            "/tools/call",
            headers=analyst_hdr,
            json={"tool": "non_existent_tool", "args": {}},
        )
        assert r_unknown.status_code == 404, f"Expected 404 for unknown tool, got {r_unknown.status_code}"
        print("[PASS] POST /tools/call RBAC (403 for viewer on restricted tools, 404 for unknown)")

        # 4. /sandbox/probe
        r_probe = client.get("/sandbox/probe", headers=analyst_hdr)
        assert r_probe.status_code == 200, f"Sandbox probe failed: {r_probe.status_code} {r_probe.text}"
        probe_data = r_probe.json()
        assert probe_data.get("kernel") and probe_data.get("runtime") in {"runc", "runsc"}, (
            f"Unexpected probe payload: {probe_data}"
        )
        print(f"[PASS] GET /sandbox/probe -> {probe_data}")

        # 5. Sandbox execution + network denial
        r_ok = client.post(
            "/tools/call",
            headers=analyst_hdr,
            json={"tool": "run_python", "args": {"code": "print(sum(range(1, 101)))"}},
        )
        assert r_ok.status_code == 200, f"run_python failed: {r_ok.status_code} {r_ok.text}"
        ok_res = r_ok.json()["result"]
        assert ok_res["exit_code"] == 0 and "5050" in ok_res["stdout"], f"Unexpected run_python result: {ok_res}"
        print(f"[PASS] Sandbox execution ok (runtime={ok_res.get('runtime')}, seconds={ok_res.get('seconds')})")

        r_net = client.post(
            "/tools/call",
            headers=viewer_hdr,
            json={
                "tool": "run_python",
                "args": {
                    "code": (
                        "import urllib.request\n"
                        "urllib.request.urlopen('http://1.1.1.1', timeout=2)\n"
                    )
                },
            },
        )
        assert r_net.status_code == 200, f"run_python network test HTTP error: {r_net.status_code} {r_net.text}"
        net_res = r_net.json()["result"]
        assert net_res["exit_code"] != 0 and not net_res["timed_out"], (
            f"Expected network denial (non-zero exit, not timed_out), got: {net_res}"
        )
        print("[PASS] Sandbox network isolation verified (network_mode=none)")

    print("ALL CP5 CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
