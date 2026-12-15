#!/usr/bin/env python3
"""CP6 Verification Script: Prometheus, SLO rules, Grafana, Langfuse, and optional chaos test."""

from __future__ import annotations

import argparse
import base64
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

EXPECTED_JOBS = {
    "agent-api",
    "litellm",
    "mcp-data",
    "mcp-knowledge",
    "mcp-actions",
    "pipeline",
    "research-agent",
    "sandbox-runner",
    "qdrant",
    "prometheus",
}

EXPECTED_RECORDING_RULES = {
    "day28:availability_1h",
    "day28:latency_p95_5m",
}

EXPECTED_ALERT_RULES = {
    "AgentAvailabilityLow",
    "AgentLatencyHigh",
    "PipelineStalled",
    "PipelineErrors",
    "ScrapeDown",
}


def load_dotenv_if_present(dotenv_path: Path) -> None:
    """Populate os.environ from .env without overriding already-set variables."""
    if not dotenv_path.is_file():
        return
    for raw_line in dotenv_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def http_get_json(
    url: str,
    headers: dict[str, str] | None = None,
    timeout: float = 10.0,
) -> tuple[int, Any]:
    """Perform an HTTP GET and return (status_code, parsed_json)."""
    req = urllib.request.Request(url, headers=headers or {}, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            return resp.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(body)
        except json.JSONDecodeError:
            parsed = {"raw": body}
        return exc.code, parsed


def basic_auth_header(username: str, password: str) -> dict[str, str]:
    token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
    return {"Authorization": f"Basic {token}"}


def check_prometheus_targets(prom_url: str) -> list[str]:
    """Verify all 10 expected Prometheus scrape jobs are present and UP."""
    errors: list[str] = []
    status, data = http_get_json(f"{prom_url}/api/v1/targets")
    if status != 200 or data.get("status") != "success":
        return [f"Prometheus /api/v1/targets failed: HTTP {status} {data}"]

    active = data.get("data", {}).get("activeTargets", [])
    up_jobs: set[str] = set()
    down_details: list[str] = []

    for target in active:
        job = target.get("labels", {}).get("job", "")
        health = target.get("health", "unknown")
        if health == "up":
            up_jobs.add(job)
        else:
            last_err = target.get("lastError", "")
            down_details.append(f"{job} ({health}: {last_err})")

    missing = sorted(EXPECTED_JOBS - up_jobs)
    if missing:
        errors.append(
            f"Prometheus targets not UP ({len(up_jobs)}/{len(EXPECTED_JOBS)}): "
            f"missing/down={missing}; details={down_details}"
        )
    else:
        print(f"[PASS] Prometheus targets: {len(EXPECTED_JOBS)}/{len(EXPECTED_JOBS)} UP")
    return errors


def check_prometheus_rules(prom_url: str) -> list[str]:
    """Verify SLO recording and alert rules are loaded in Prometheus."""
    errors: list[str] = []
    status, data = http_get_json(f"{prom_url}/api/v1/rules")
    if status != 200 or data.get("status") != "success":
        return [f"Prometheus /api/v1/rules failed: HTTP {status} {data}"]

    found_recording: set[str] = set()
    found_alerts: set[str] = set()
    for group in data.get("data", {}).get("groups", []):
        for rule in group.get("rules", []):
            rtype = rule.get("type")
            name = rule.get("name", "")
            if rtype == "recording":
                found_recording.add(name)
            elif rtype == "alerting":
                found_alerts.add(name)

    missing_rec = sorted(EXPECTED_RECORDING_RULES - found_recording)
    missing_alerts = sorted(EXPECTED_ALERT_RULES - found_alerts)
    if missing_rec:
        errors.append(f"Missing Prometheus recording rules: {missing_rec}")
    if missing_alerts:
        errors.append(f"Missing Prometheus alert rules: {missing_alerts}")
    if not missing_rec and not missing_alerts:
        print(
            f"[PASS] Prometheus SLO rules loaded: "
            f"{len(EXPECTED_RECORDING_RULES)} recording, {len(EXPECTED_ALERT_RULES)} alerting"
        )
    return errors


def check_grafana(grafana_url: str, user: str, password: str) -> list[str]:
    """Verify Grafana health, Prometheus datasource health, and >= 12 dashboard panels."""
    errors: list[str] = []
    status, health = http_get_json(f"{grafana_url}/api/health")
    if status != 200 or health.get("database") != "ok":
        errors.append(f"Grafana /api/health unhealthy: HTTP {status} {health}")
        return errors

    headers = basic_auth_header(user, password)

    ds_status, ds_list = http_get_json(f"{grafana_url}/api/datasources", headers=headers)
    if ds_status != 200 or not isinstance(ds_list, list):
        errors.append(f"Grafana /api/datasources failed: HTTP {ds_status} {ds_list}")
    else:
        prom_ds = next((d for d in ds_list if d.get("type") == "prometheus"), None)
        if not prom_ds:
            errors.append("Grafana has no provisioned Prometheus datasource")
        else:
            uid = prom_ds.get("uid")
            h_status, h_data = http_get_json(
                f"{grafana_url}/api/datasources/uid/{uid}/health", headers=headers
            )
            if h_status != 200 or h_data.get("status", "").upper() != "OK":
                errors.append(f"Grafana Prometheus datasource unhealthy: HTTP {h_status} {h_data}")
            else:
                print(f"[PASS] Grafana datasource '{prom_ds.get('name')}' (uid={uid}) healthy")

    dash_status, dash_data = http_get_json(
        f"{grafana_url}/api/dashboards/uid/day28-overview", headers=headers
    )
    if dash_status != 200:
        errors.append(f"Grafana dashboard 'day28-overview' not found: HTTP {dash_status}")
    else:
        panels = dash_data.get("dashboard", {}).get("panels", [])
        if len(panels) < 12:
            errors.append(f"Grafana dashboard has {len(panels)} panels (< 12 required)")
        else:
            print(f"[PASS] Grafana dashboard 'day28-overview' loaded with {len(panels)} panels")

    return errors


def check_langfuse(langfuse_url: str, public_key: str, secret_key: str) -> list[str]:
    """Verify Langfuse health and presence of recent traces."""
    errors: list[str] = []
    status, health = http_get_json(f"{langfuse_url}/api/public/health")
    if status != 200 or health.get("status") != "OK":
        errors.append(f"Langfuse /api/public/health unhealthy: HTTP {status} {health}")
        return errors

    if not public_key or not secret_key:
        errors.append(
            "LANGFUSE_PUBLIC_KEY / LANGFUSE_SECRET_KEY not set; cannot verify Langfuse traces"
        )
        return errors

    headers = basic_auth_header(public_key, secret_key)
    t_status, t_data = http_get_json(f"{langfuse_url}/api/public/traces?limit=10", headers=headers)
    if t_status != 200:
        errors.append(f"Langfuse /api/public/traces failed: HTTP {t_status} {t_data}")
        return errors

    traces = t_data.get("data", [])
    if not traces:
        errors.append("Langfuse has 0 recent traces (expected agent-chat / litellm traces)")
    else:
        names = {t.get("name") for t in traces if t.get("name")}
        print(f"[PASS] Langfuse healthy with {len(traces)} recent traces (names={sorted(names)})")
    return errors


def get_pipeline_alerts(prom_url: str) -> list[dict[str, Any]]:
    status, data = http_get_json(f"{prom_url}/api/v1/alerts")
    if status != 200 or data.get("status") != "success":
        return []
    alerts = data.get("data", {}).get("alerts", [])
    matched = []
    for alert in alerts:
        labels = alert.get("labels", {})
        name = labels.get("alertname", "")
        job = labels.get("job", "")
        service = labels.get("service", "")
        if (name == "ScrapeDown" and job == "pipeline") or (
            name == "PipelineStalled" and service == "pipeline"
        ):
            matched.append(alert)
    return matched


def run_chaos_test(prom_url: str, compose_file: str | None, timeout_s: int) -> list[str]:
    """Stop pipeline, wait for ScrapeDown/PipelineStalled alert, restart, wait for resolution."""
    errors: list[str] = []
    base_cmd = ["docker", "compose"]
    if compose_file:
        base_cmd.extend(["-f", compose_file])

    print("[CHAOS] Stopping 'pipeline' service...")
    stop_res = subprocess.run([*base_cmd, "stop", "pipeline"], capture_output=True, text=True)
    if stop_res.returncode != 0:
        return [f"Failed to stop pipeline: {stop_res.stderr.strip()}"]

    try:
        deadline = time.monotonic() + timeout_s
        triggered = False
        while time.monotonic() < deadline:
            alerts = get_pipeline_alerts(prom_url)
            active = [a for a in alerts if a.get("state") in {"pending", "firing"}]
            if active:
                names = [f"{a['labels'].get('alertname')}:{a.get('state')}" for a in active]
                print(f"[PASS] Chaos alert triggered: {names}")
                triggered = True
                break
            time.sleep(5)

        if not triggered:
            errors.append(
                f"Chaos test timed out after {timeout_s}s waiting for ScrapeDown/PipelineStalled"
            )
    finally:
        print("[CHAOS] Restarting 'pipeline' service...")
        start_res = subprocess.run([*base_cmd, "start", "pipeline"], capture_output=True, text=True)
        if start_res.returncode != 0:
            errors.append(f"Failed to restart pipeline: {start_res.stderr.strip()}")

    if errors and start_res.returncode != 0:
        return errors

    deadline = time.monotonic() + timeout_s
    resolved = False
    while time.monotonic() < deadline:
        alerts = get_pipeline_alerts(prom_url)
        scrape_down_active = [
            a
            for a in alerts
            if a.get("labels", {}).get("alertname") == "ScrapeDown"
            and a.get("state") in {"pending", "firing"}
        ]
        if not scrape_down_active:
            print("[PASS] Chaos recovery: ScrapeDown for pipeline resolved")
            resolved = True
            break
        time.sleep(5)

    if not resolved:
        errors.append(f"Chaos recovery timed out after {timeout_s}s waiting for ScrapeDown to clear")

    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify Day 28 CP6 Observability & SLO")
    parser.add_argument(
        "--prometheus-url",
        default=os.environ.get("PROMETHEUS_URL", "http://127.0.0.1:28106"),
    )
    parser.add_argument(
        "--grafana-url",
        default=os.environ.get("GRAFANA_URL", "http://127.0.0.1:28105"),
    )
    parser.add_argument(
        "--langfuse-url",
        default=os.environ.get("LANGFUSE_URL", "http://127.0.0.1:28109"),
    )
    parser.add_argument(
        "--chaos",
        action="store_true",
        help="Run pipeline stop/alert/restart chaos test",
    )
    parser.add_argument(
        "--chaos-timeout",
        type=int,
        default=120,
        help="Timeout in seconds for chaos alert trigger/recovery (default: 120)",
    )
    parser.add_argument(
        "--compose-file",
        default=None,
        help="Optional docker-compose file path for --chaos",
    )
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parents[1]
    load_dotenv_if_present(repo_root / ".env")

    grafana_user = os.environ.get("GRAFANA_ADMIN_USER", "admin")
    grafana_password = os.environ.get("GRAFANA_ADMIN_PASSWORD", "admin")
    langfuse_pk = os.environ.get("LANGFUSE_PUBLIC_KEY", "")
    langfuse_sk = os.environ.get("LANGFUSE_SECRET_KEY", "")

    all_errors: list[str] = []
    all_errors.extend(check_prometheus_targets(args.prometheus_url.rstrip("/")))
    all_errors.extend(check_prometheus_rules(args.prometheus_url.rstrip("/")))
    all_errors.extend(check_grafana(args.grafana_url.rstrip("/"), grafana_user, grafana_password))
    all_errors.extend(check_langfuse(args.langfuse_url.rstrip("/"), langfuse_pk, langfuse_sk))

    if args.chaos:
        all_errors.extend(
            run_chaos_test(args.prometheus_url.rstrip("/"), args.compose_file, args.chaos_timeout)
        )

    if all_errors:
        print("\n[FAIL] CP6 verification failed:")
        for err in all_errors:
            print(f"  - {err}")
        return 1

    print("\n[OK] All CP6 observability & SLO checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
