"""Print a clean status table and docker stats for all Day 28 Capstone containers."""

from __future__ import annotations

import json
import subprocess
import sys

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
        print(f"Error running docker compose ps: {res.stderr.strip()}", file=sys.stderr)
        return []
    raw = res.stdout.strip()
    if not raw:
        return []
    if raw.startswith("["):
        return json.loads(raw)
    return [json.loads(line) for line in raw.splitlines() if line.strip()]


def format_ports(publishers: list[dict] | None) -> str:
    if not publishers:
        return "-"
    ports = []
    for p in publishers:
        pub = p.get("PublishedPort")
        tgt = p.get("TargetPort")
        ip = p.get("URL") or "127.0.0.1"
        if pub:
            ports.append(f"{ip}:{pub}->{tgt}")
    return ", ".join(ports) if ports else "-"


def main() -> int:
    containers = get_containers()
    if not containers:
        print("No containers found for vin-day28.")
        return 0

    rows = []
    running_names = []
    for c in sorted(containers, key=lambda x: x.get("Service", "")):
        service = c.get("Service", "-")
        name = c.get("Name", "-")
        state = c.get("State", "-")
        health = c.get("Health") or ("exited-0" if state == "exited" and c.get("ExitCode") == 0 else "-")
        ports = format_ports(c.get("Publishers"))
        rows.append((service, state, health, ports))
        if state == "running":
            running_names.append(name)

    widths = [
        max(len("SERVICE"), *(len(r[0]) for r in rows)),
        max(len("STATE"), *(len(r[1]) for r in rows)),
        max(len("HEALTH"), *(len(r[2]) for r in rows)),
        max(len("PORTS"), *(len(r[3]) for r in rows)),
    ]
    fmt = f"{{:<{widths[0]}}}  {{:<{widths[1]}}}  {{:<{widths[2]}}}  {{:<{widths[3]}}}"
    print(fmt.format("SERVICE", "STATE", "HEALTH", "PORTS"))
    print("-" * (sum(widths) + 6))
    for r in rows:
        print(fmt.format(*r))

    if running_names:
        print("\nResource usage (docker stats --no-stream):")
        subprocess.run(
            ["docker", "stats", "--no-stream", *running_names],
            check=False,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
