"""Wait for all Compose services to become healthy, ignoring exited-0 one-shot containers."""

from __future__ import annotations

import json
import subprocess
import sys
import time

COMPOSE_CMD = [
    "docker",
    "compose",
    "--profile",
    "core",
    "--profile",
    "data",
    "--profile",
    "agents",
    "--profile",
    "observability",
]


def get_containers() -> list[dict]:
    res = subprocess.run(
        [*COMPOSE_CMD, "ps", "-a", "--format", "json"],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"docker compose ps failed: {res.stderr.strip()}")
    raw = res.stdout.strip()
    if not raw:
        return []
    if raw.startswith("["):
        return json.loads(raw)
    return [json.loads(line) for line in raw.splitlines() if line.strip()]


def wait_for_services(timeout_sec: int = 300, poll_sec: int = 5) -> int:
    deadline = time.monotonic() + timeout_sec
    while True:
        containers = get_containers()
        if not containers:
            print("[wait] No containers found for project.")
            return 1

        pending: list[str] = []
        failed: list[str] = []

        for c in containers:
            name = c.get("Service") or c.get("Name", "unknown")
            state = (c.get("State") or "").lower()
            health = (c.get("Health") or "").lower()
            exit_code = c.get("ExitCode", 0)

            if state == "exited":
                if exit_code == 0:
                    # One-shot container (e.g. register-cdc) completed cleanly
                    continue
                failed.append(f"{name}(exited:{exit_code})")
                continue

            if state in {"dead", "removing"}:
                failed.append(f"{name}({state})")
                continue

            if state != "running":
                pending.append(f"{name}({state})")
                continue

            if health in {"", "healthy"}:
                continue
            if health == "unhealthy":
                pending.append(f"{name}(unhealthy)")
            else:
                pending.append(f"{name}({health})")

        if failed:
            print(f"[wait] ERROR: Failed containers: {', '.join(failed)}", file=sys.stderr)
            return 1

        if not pending:
            print(f"[wait] All {len(containers)} services are ready.")
            return 0

        if time.monotonic() >= deadline:
            print(
                f"[wait] TIMEOUT after {timeout_sec}s. Still waiting on: {', '.join(pending)}",
                file=sys.stderr,
            )
            return 1

        print(f"[wait] Waiting ({len(pending)} pending): {', '.join(pending)}")
        time.sleep(poll_sec)


if __name__ == "__main__":
    timeout = int(sys.argv[1]) if len(sys.argv) > 1 else 300
    sys.exit(wait_for_services(timeout_sec=timeout))
