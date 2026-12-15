#!/usr/bin/env python3
"""Day 28 Capstone - Chaos & Load Resilience Test.

1. Measures baseline latency (p50/p95) and availability on agent-api & pipeline.
2. Stops the `pipeline` container (`docker compose stop pipeline`).
3. Verifies pipeline health fails and Prometheus detects `up == 0` / alert.
4. Restarts `pipeline` (`docker compose start pipeline`) and measures recovery time.
5. Verifies post-recovery health, Prometheus `up == 1`, and availability.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import httpx

ROOT_DIR = Path(__file__).resolve().parents[1]
DEFAULT_AGENT_URL = "http://127.0.0.1:28101"
DEFAULT_PIPELINE_URL = "http://127.0.0.1:28116"
DEFAULT_PROM_URL = "http://127.0.0.1:28106"


def measure_health_burst(
    client: httpx.Client, url: str, count: int = 20
) -> dict[str, Any]:
    latencies_ms: list[float] = []
    ok = 0
    for _ in range(count):
        t0 = time.perf_counter()
        try:
            r = client.get(url, timeout=5.0)
            elapsed = (time.perf_counter() - t0) * 1000.0
            latencies_ms.append(elapsed)
            if r.status_code == 200:
                ok += 1
        except Exception:
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
    sorted_lat = sorted(latencies_ms)
    p50 = statistics.median(sorted_lat) if sorted_lat else 0.0
    p95_idx = max(0, int(0.95 * len(sorted_lat)) - 1)
    p95 = sorted_lat[p95_idx] if sorted_lat else 0.0
    return {
        "requests": count,
        "ok": ok,
        "availability": round(ok / count, 4) if count else 0.0,
        "p50_ms": round(p50, 2),
        "p95_ms": round(p95, 2),
    }


def query_prom_pipeline_up(client: httpx.Client, prom_url: str) -> float | None:
    try:
        r = client.get(
            f"{prom_url}/api/v1/query",
            params={"query": 'up{job=~".*pipeline.*"}'},
            timeout=5.0,
        )
        if r.status_code != 200:
            return None
        results = r.json().get("data", {}).get("result", [])
        if not results:
            return None
        return float(results[0]["value"][1])
    except Exception:
        return None


def query_prom_alerts(client: httpx.Client, prom_url: str) -> list[dict[str, Any]]:
    try:
        r = client.get(f"{prom_url}/api/v1/alerts", timeout=5.0)
        if r.status_code == 200:
            return r.json().get("data", {}).get("alerts", [])
    except Exception:
        pass
    return []


def run_compose(args: list[str]) -> None:
    proc = subprocess.run(
        ["docker", "compose", *args],
        cwd=str(ROOT_DIR),
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=60,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"docker compose {' '.join(args)} failed: {proc.stderr.strip()}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Day 28 chaos & recovery test.")
    parser.add_argument("--out", default=str(ROOT_DIR / "evidence"), help="Evidence output directory")
    parser.add_argument("--burst", type=int, default=20, help="Requests per health burst")
    args = parser.parse_args()

    agent_url = os.environ.get("AGENT_API_URL", DEFAULT_AGENT_URL).rstrip("/")
    pipeline_url = os.environ.get("PIPELINE_URL", DEFAULT_PIPELINE_URL).rstrip("/")
    prom_url = os.environ.get("PROMETHEUS_URL", DEFAULT_PROM_URL).rstrip("/")

    report: dict[str, Any] = {
        "timestamp_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "passed": False,
    }

    with httpx.Client() as client:
        # 1. Baseline
        baseline_agent = measure_health_burst(client, f"{agent_url}/health", args.burst)
        baseline_pipe = measure_health_burst(client, f"{pipeline_url}/health", args.burst)
        prom_up_before = query_prom_pipeline_up(client, prom_url)
        report["baseline"] = {
            "agent_api": baseline_agent,
            "pipeline": baseline_pipe,
            "prom_pipeline_up": prom_up_before,
        }
        print(f"[BASELINE] agent={baseline_agent} pipeline={baseline_pipe} prom_up={prom_up_before}")
        if baseline_agent["availability"] < 1.0 or baseline_pipe["availability"] < 1.0:
            print("[FAIL] Baseline availability < 100%")
            return 1

        # 2. Inject failure: stop pipeline
        print("[CHAOS] Stopping pipeline container...")
        run_compose(["stop", "pipeline"])

        try:
            # Verify pipeline endpoint is down
            pipe_down = False
            try:
                r = client.get(f"{pipeline_url}/health", timeout=2.0)
                pipe_down = r.status_code != 200
            except Exception:
                pipe_down = True

            # Wait up to 45s for Prometheus scrape (10s interval) to observe up == 0
            prom_detected_down = False
            alerts_seen: list[str] = []
            deadline = time.time() + 45.0
            while time.time() < deadline:
                up_val = query_prom_pipeline_up(client, prom_url)
                if up_val == 0.0:
                    prom_detected_down = True
                    alerts = query_prom_alerts(client, prom_url)
                    alerts_seen = [
                        f"{a.get('labels', {}).get('alertname')}:{a.get('state')}"
                        for a in alerts
                    ]
                    break
                time.sleep(3.0)

            report["chaos"] = {
                "pipeline_unreachable": pipe_down,
                "prom_detected_down": prom_detected_down,
                "alerts_seen": alerts_seen,
            }
            print(f"[CHAOS] pipe_down={pipe_down} prom_detected_down={prom_detected_down} alerts={alerts_seen}")
        finally:
            # 3. Always restart pipeline
            print("[RECOVERY] Starting pipeline container...")
            t_rec0 = time.perf_counter()
            run_compose(["start", "pipeline"])

        # 4. Measure recovery time
        health_recovered_s: float | None = None
        prom_recovered_s: float | None = None
        rec_deadline = time.time() + 60.0
        while time.time() < rec_deadline:
            if health_recovered_s is None:
                try:
                    hr = client.get(f"{pipeline_url}/health", timeout=2.0)
                    if hr.status_code == 200:
                        health_recovered_s = round(time.perf_counter() - t_rec0, 2)
                except Exception:
                    pass
            if health_recovered_s is not None and prom_recovered_s is None:
                up_val = query_prom_pipeline_up(client, prom_url)
                if up_val == 1.0:
                    prom_recovered_s = round(time.perf_counter() - t_rec0, 2)
                    break
            time.sleep(2.0)

        # 5. Post-recovery burst
        post_agent = measure_health_burst(client, f"{agent_url}/health", args.burst)
        post_pipe = measure_health_burst(client, f"{pipeline_url}/health", args.burst)
        report["recovery"] = {
            "health_recovered_s": health_recovered_s,
            "prom_recovered_s": prom_recovered_s,
            "post_agent": post_agent,
            "post_pipeline": post_pipe,
        }
        print(
            f"[RECOVERY] health={health_recovered_s}s prom_up={prom_recovered_s}s "
            f"post_pipe={post_pipe}"
        )

        passed = (
            bool(report["chaos"]["pipeline_unreachable"])
            and bool(report["chaos"]["prom_detected_down"])
            and health_recovered_s is not None
            and prom_recovered_s is not None
            and post_agent["availability"] == 1.0
            and post_pipe["availability"] == 1.0
        )
        report["passed"] = passed

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    ts = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_file = out_dir / f"chaos_{ts}.json"
    out_file.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Chaos test {'PASSED' if passed else 'FAILED'}. Evidence: {out_file}")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
