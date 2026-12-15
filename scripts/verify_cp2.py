#!/usr/bin/env python3
"""Verify CP2: Deterministic seed, Postgres schemas/counts, Debezium CDC, and Kafka topics."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
SEED_SCRIPT = ROOT_DIR / "scripts" / "seed_data.py"

CONNECT_URL = os.environ.get("CONNECT_URL", "http://127.0.0.1:28115")
CONNECTOR_NAME = os.environ.get("CONNECTOR_NAME", "day28-postgres-connector")
POSTGRES_CONTAINER = os.environ.get("POSTGRES_CONTAINER", "postgres")
KAFKA_CONTAINER = os.environ.get("KAFKA_CONTAINER", "kafka")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_INTERNAL", "localhost:9092")

EXPECTED_TOPICS = (
    "vin.crm.accounts",
    "vin.erp.orders",
    "vin.erp.credit_requests",
)


def _run_cmd(cmd: list[str], timeout: int = 30) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(ROOT_DIR),
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=timeout,
    )


def _psql_query(sql: str) -> str:
    """Execute SQL against capstone DB via psycopg (if reachable) or docker compose exec."""
    dsn = os.environ.get("DATABASE_URL")
    if dsn:
        try:
            import psycopg  # type: ignore

            with psycopg.connect(dsn) as conn:
                with conn.cursor() as cur:
                    cur.execute(sql)
                    if cur.description:
                        rows = cur.fetchall()
                        return "\n".join("|".join(str(c) for c in r) for r in rows)
                    return ""
        except Exception:
            pass

    pg_user = os.environ.get("PGUSER", "postgres")
    res = _run_cmd(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            POSTGRES_CONTAINER,
            "psql",
            "-U",
            pg_user,
            "-d",
            "capstone",
            "-t",
            "-A",
            "-c",
            sql,
        ]
    )
    if res.returncode != 0:
        raise RuntimeError(f"psql failed: {res.stderr.strip()}")
    return res.stdout.strip()


def _kafka_topics() -> list[str]:
    res = _run_cmd(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            KAFKA_CONTAINER,
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            KAFKA_BOOTSTRAP,
            "--list",
        ]
    )
    if res.returncode != 0:
        raise RuntimeError(f"kafka-topics.sh --list failed: {res.stderr.strip()}")
    return [line.strip() for line in res.stdout.splitlines() if line.strip()]


def _consume_topic_tail(topic: str, max_messages: int = 50, timeout_ms: int = 8000) -> list[str]:
    res = _run_cmd(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            KAFKA_CONTAINER,
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            KAFKA_BOOTSTRAP,
            "--topic",
            topic,
            "--from-beginning",
            "--timeout-ms",
            str(timeout_ms),
            "--max-messages",
            str(max_messages),
        ],
        timeout=25,
    )
    return [line.strip() for line in res.stdout.splitlines() if line.strip()]


def check_deterministic_seed() -> tuple[bool, str]:
    r1 = _run_cmd([sys.executable, str(SEED_SCRIPT), "--seed", "28", "--out-checksum"])
    r2 = _run_cmd([sys.executable, str(SEED_SCRIPT), "--seed", "28", "--out-checksum"])
    if r1.returncode != 0 or r2.returncode != 0:
        return False, f"seed_data.py failed: {r1.stderr or r2.stderr}"
    c1 = r1.stdout.strip()
    c2 = r2.stdout.strip()
    if len(c1) != 64 or c1 != c2:
        return False, f"Checksum mismatch: {c1!r} != {c2!r}"
    return True, f"Deterministic SHA256 verified ({c1[:16]}...)"


def check_postgres_counts() -> tuple[bool, str]:
    sql = (
        "SELECT "
        "(SELECT count(*) FROM crm.accounts), "
        "(SELECT count(*) FROM erp.orders), "
        "(SELECT count(*) FROM erp.credit_requests), "
        "(SELECT count(*) FROM pg_publication WHERE pubname = 'day28_publication');"
    )
    out = _psql_query(sql)
    parts = [int(x) for x in out.split("|")]
    acc, orders, cr, pub = parts
    if acc < 200 or orders < 2000 or cr < 300 or pub < 1:
        return (
            False,
            f"Unexpected counts: accounts={acc}, orders={orders}, credit_requests={cr}, pub={pub}",
        )
    return (
        True,
        f"Postgres OK: accounts={acc}, orders={orders}, credit_requests={cr}, publication=1",
    )


def check_debezium_running() -> tuple[bool, str]:
    url = f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/status"
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.URLError as exc:
        return False, f"Connect unreachable at {url}: {exc}"

    conn_state = data.get("connector", {}).get("state")
    tasks = data.get("tasks", [])
    task_states = [t.get("state") for t in tasks]
    if conn_state != "RUNNING" or not task_states or any(s != "RUNNING" for s in task_states):
        return False, f"Connector not RUNNING: {data}"
    return True, f"Debezium connector '{CONNECTOR_NAME}' RUNNING (tasks={task_states})"


def check_kafka_topics() -> tuple[bool, str]:
    topics = set(_kafka_topics())
    missing = [t for t in EXPECTED_TOPICS if t not in topics]
    if missing:
        return False, f"Missing Kafka topics: {missing}"
    return True, f"All CDC topics present: {', '.join(EXPECTED_TOPICS)}"


def check_live_cdc_update_delete() -> tuple[bool, str]:
    probe_id = "C-9999"
    try:
        # Insert, update, and delete a temporary probe account
        _psql_query(
            f"INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd) "
            f"VALUES ('{probe_id}', 'Probe CDC Company', 'Hà Nội', 'sme', 'active', 100000000) "
            f"ON CONFLICT (id) DO UPDATE SET credit_vnd = 100000000;"
        )
        time.sleep(1)
        _psql_query(f"UPDATE crm.accounts SET credit_vnd = 150000000 WHERE id = '{probe_id}';")
        time.sleep(1)
        _psql_query(f"DELETE FROM crm.accounts WHERE id = '{probe_id}';")

        # Poll topic for update ('u') and delete ('d') events for probe_id
        deadline = time.time() + 20
        found_update = False
        found_delete = False
        while time.time() < deadline and not (found_update and found_delete):
            lines = _consume_topic_tail("vin.crm.accounts", max_messages=500, timeout_ms=5000)
            for line in lines:
                if probe_id not in line:
                    continue
                try:
                    evt = json.loads(line)
                except json.JSONDecodeError:
                    continue
                payload = evt.get("payload", evt)
                op = payload.get("op")
                if op == "u" and payload.get("after", {}).get("id") == probe_id:
                    found_update = True
                if op == "d" and payload.get("before", {}).get("id") == probe_id:
                    found_delete = True
            if not (found_update and found_delete):
                time.sleep(2)

        if not (found_update and found_delete):
            return (
                False,
                f"Live CDC propagation incomplete for {probe_id}: update={found_update}, delete={found_delete}",
            )
        return True, f"Live CDC update & delete events propagated to vin.crm.accounts for {probe_id}"
    finally:
        try:
            _psql_query(f"DELETE FROM crm.accounts WHERE id = '{probe_id}';")
        except Exception:
            pass


def main() -> int:
    checks = [
        ("seed_determinism", check_deterministic_seed),
        ("postgres_tables", check_postgres_counts),
        ("debezium_status", check_debezium_running),
        ("kafka_topics", check_kafka_topics),
        ("live_cdc_u_d", check_live_cdc_update_delete),
    ]

    all_ok = True
    for name, fn in checks:
        try:
            ok, msg = fn()
        except Exception as exc:
            ok, msg = False, f"Exception: {exc}"
        tag = "PASS" if ok else "FAIL"
        print(f"[{tag}] {name}: {msg}")
        if not ok:
            all_ok = False

    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
