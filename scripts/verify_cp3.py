# @status: ACTIVE_SSOT
# @ttl: permanent
# @owner: agent-04
# @created: 2026-12-15
# @expires: never
"""Verify Checkpoint 3 (CP3): Lakehouse, Data Contract, Airflow/Pipeline, and Qdrant invariants."""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import boto3
import psycopg
from botocore.client import Config


def load_env_file(env_path: Path) -> None:
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


ROOT = Path(__file__).resolve().parents[1]
load_env_file(ROOT / ".env")

PIPELINE_URL = os.getenv("PIPELINE_URL", "http://127.0.0.1:28116").rstrip("/")
PIPELINE_TOKEN = os.getenv("PIPELINE_TOKEN", "")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://127.0.0.1:28103").rstrip("/")
MINIO_USER = os.getenv("MINIO_ROOT_USER") or os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
MINIO_PASS = os.getenv("MINIO_ROOT_PASSWORD") or os.getenv("AWS_SECRET_ACCESS_KEY", "")
LAKE_BUCKET = os.getenv("LAKE_BUCKET", "lake")

PG_HOST = os.getenv("POSTGRES_HOST", "127.0.0.1")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "capstone")
PG_USER = os.getenv("POSTGRES_USER", "postgres")
PG_PASS = os.getenv("PG_ADMIN_PASSWORD") or os.getenv("POSTGRES_PASSWORD", "")
PG_DSN = os.getenv("POSTGRES_DSN") or f"postgresql://{PG_USER}:{PG_PASS}@{PG_HOST}:{PG_PORT}/{PG_DB}"

LITELLM_URL = os.getenv("LITELLM_URL", "http://127.0.0.1:28108").rstrip("/")
LITELLM_KEY = os.getenv("LITELLM_API_KEY") or os.getenv("LITELLM_MASTER_KEY", "")

QDRANT_URL = os.getenv("QDRANT_URL", "http://127.0.0.1:28107").rstrip("/")
QDRANT_KEY = os.getenv("QDRANT_API_KEY", "")


def http_json(
    method: str,
    url: str,
    body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: int = 60,
) -> tuple[int, Any]:
    req_headers = {"Content-Type": "application/json", **(headers or {})}
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers=req_headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}


def run_step(step: str, run_id: str) -> tuple[int, dict[str, Any]]:
    return http_json(
        "POST",
        f"{PIPELINE_URL}/steps/{step}",
        body={"airflow_run_id": run_id},
        headers={"Authorization": f"Bearer {PIPELINE_TOKEN}"},
    )


def wait_for_bronze_change(run_id: str, max_wait: float = 15.0) -> dict[str, Any]:
    deadline = time.monotonic() + max_wait
    while time.monotonic() < deadline:
        code, res = run_step("bronze", run_id)
        assert code == 200, f"bronze returned {code}: {res}"
        if res.get("changed"):
            return res
        time.sleep(1.0)
    raise AssertionError("Timed out waiting for Debezium CDC event in bronze")


def run_full_cdc_pipeline(run_id: str, expect_contract_fail: bool = False) -> int | None:
    wait_for_bronze_change(f"{run_id}_bronze")
    code, res = run_step("silver", f"{run_id}_silver")
    assert code == 200, f"silver failed: {code} {res}"

    code, res = run_step("contract", f"{run_id}_contract")
    if expect_contract_fail:
        assert code == 422, f"Expected HTTP 422 from contract, got {code}: {res}"
        return None
    assert code == 200, f"contract failed unexpectedly: {code} {res}"

    code, res = run_step("gold", f"{run_id}_gold")
    assert code == 200, f"gold failed: {code} {res}"

    code, res = run_step("publish", f"{run_id}_publish")
    assert code == 200, f"publish failed: {code} {res}"
    return int(res["gold_version"])


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_USER,
        aws_secret_access_key=MINIO_PASS,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def count_quarantine_objects(s3) -> int:
    resp = s3.list_objects_v2(Bucket=LAKE_BUCKET, Prefix="quarantine/contracts/")
    return len(resp.get("Contents", []))


def main() -> int:
    assert PIPELINE_TOKEN, "PIPELINE_TOKEN must be set in environment or .env"
    run_prefix = f"cp3_{int(time.time())}"
    s3 = s3_client()

    print("[1/7] Checking initial pipeline health, publication, tables, lineage, and metrics...")
    code, health = http_json("GET", f"{PIPELINE_URL}/health")
    assert code == 200 and health.get("status") == "ok", f"Health check failed: {code} {health}"

    # Ensure initial CDC + docs are loaded if publication is at version 0
    _, pub0 = http_json("GET", f"{PIPELINE_URL}/publication")
    if pub0.get("gold_version", 0) == 0:
        code, br = run_step("bronze", f"{run_prefix}_init_bronze")
        assert code == 200
        if br.get("changed"):
            for s in ("silver", "contract", "gold", "publish"):
                c, r = run_step(s, f"{run_prefix}_init_{s}")
                assert c == 200, f"Initial {s} failed: {c} {r}"

    code, pub1 = http_json("GET", f"{PIPELINE_URL}/publication")
    assert code == 200 and pub1.get("gold_version", 0) >= 1, f"Publication missing: {pub1}"
    v1 = int(pub1["gold_version"])

    code, tables = http_json("GET", f"{PIPELINE_URL}/tables")
    assert code == 200 and len(tables.get("tables", [])) >= 6
    code, lineage = http_json("GET", f"{PIPELINE_URL}/lineage/events?limit=10")
    assert code == 200 and len(lineage.get("events", [])) >= 1
    print(f"  OK: initial gold_version={v1}")

    print("[2/7] Testing source update -> gold_version increments & facts + serving update...")
    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, segment, credit_vnd FROM crm.accounts WHERE segment = 'sme' ORDER BY id LIMIT 1"
            )
            row = cur.fetchone()
            assert row is not None, "No SME account found in crm.accounts"
            acc_id, _seg, orig_credit = row[0], row[1], int(row[2])

        new_credit = 250_000_000 if orig_credit != 250_000_000 else 300_000_000
        with conn.transaction():
            conn.execute(
                "UPDATE crm.accounts SET credit_vnd = %s, updated_at = NOW() WHERE id = %s",
                (new_credit, acc_id),
            )

    v2 = run_full_cdc_pipeline(f"{run_prefix}_upd")
    assert v2 > v1, f"Expected gold_version > {v1}, got {v2}"

    code, facts = http_json("GET", f"{PIPELINE_URL}/facts/{acc_id}")
    assert code == 200 and int(facts["credit_vnd"]) == new_credit, f"Facts mismatch: {facts}"
    with psycopg.connect(PG_DSN) as conn:
        s_row = conn.execute(
            "SELECT credit_vnd, gold_version FROM serving.account_features WHERE account_id = %s",
            (acc_id,),
        ).fetchone()
        assert s_row and int(s_row[0]) == new_credit and int(s_row[1]) == v2, f"Serving mismatch: {s_row}"
    print(f"  OK: {acc_id} updated to {new_credit}, gold_version={v2}")

    print("[3/7] Testing contract violation (422) -> Gold unchanged & quarantine written...")
    q_before = count_quarantine_objects(s3)
    with psycopg.connect(PG_DSN) as conn:
        with conn.transaction():
            conn.execute(
                "UPDATE crm.accounts SET credit_vnd = %s, updated_at = NOW() WHERE id = %s",
                (999_000_000_000, acc_id),
            )

    run_full_cdc_pipeline(f"{run_prefix}_bad", expect_contract_fail=True)
    _, pub_after_bad = http_json("GET", f"{PIPELINE_URL}/publication")
    assert int(pub_after_bad["gold_version"]) == v2, f"Gold changed on contract fail: {pub_after_bad}"
    q_after = count_quarantine_objects(s3)
    assert q_after > q_before, "Expected new quarantine object in MinIO"
    print("  OK: HTTP 422 returned, Gold unchanged, quarantine recorded")

    print("[4/7] Testing recovery after fixing source violation...")
    with psycopg.connect(PG_DSN) as conn:
        with conn.transaction():
            conn.execute(
                "UPDATE crm.accounts SET credit_vnd = %s, updated_at = NOW() WHERE id = %s",
                (orig_credit, acc_id),
            )

    v3 = run_full_cdc_pipeline(f"{run_prefix}_fix")
    assert v3 > v2, f"Expected gold_version > {v2} after fix, got {v3}"
    print(f"  OK: recovered cleanly, gold_version={v3}")

    print("[5/7] Testing delete propagation -> removed from Silver, Gold, and serving...")
    temp_id = "C-999999"
    with psycopg.connect(PG_DSN) as conn:
        with conn.transaction():
            conn.execute(
                """
                INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd, updated_at)
                VALUES (%s, 'Cong ty Tam Thoi', 'Ha Noi', 'sme', 'active', 100000000, NOW())
                ON CONFLICT (id) DO UPDATE SET updated_at = NOW()
                """,
                (temp_id,),
            )
    v4 = run_full_cdc_pipeline(f"{run_prefix}_ins_del")
    code, _ = http_json("GET", f"{PIPELINE_URL}/facts/{temp_id}")
    assert code == 200, f"Temp account {temp_id} should exist in Gold"

    with psycopg.connect(PG_DSN) as conn:
        with conn.transaction():
            conn.execute("DELETE FROM crm.accounts WHERE id = %s", (temp_id,))
    v5 = run_full_cdc_pipeline(f"{run_prefix}_del")
    assert v5 > v4
    code, _ = http_json("GET", f"{PIPELINE_URL}/facts/{temp_id}")
    assert code == 404, f"Deleted account {temp_id} still in Gold (code={code})"
    with psycopg.connect(PG_DSN) as conn:
        cnt = conn.execute(
            "SELECT COUNT(*) FROM serving.account_features WHERE account_id = %s", (temp_id,)
        ).fetchone()[0]
        assert cnt == 0, f"Deleted account {temp_id} still in serving.account_features"
    print(f"  OK: deleted {temp_id} removed from Gold & serving, gold_version={v5}")

    print("[6/7] Testing bronze replay idempotency (no duplicates, changed=False)...")
    _, tables_before = http_json("GET", f"{PIPELINE_URL}/tables")
    bronze_rows_before = next(t["rows"] for t in tables_before["tables"] if t["table"] == "bronze/cdc")
    code, replay_res = run_step("bronze", f"{run_prefix}_replay")
    assert code == 200 and replay_res.get("changed") is False and replay_res.get("rows") == 0, (
        f"Bronze replay should return changed=False, rows=0: {replay_res}"
    )
    _, tables_after = http_json("GET", f"{PIPELINE_URL}/tables")
    bronze_rows_after = next(t["rows"] for t in tables_after["tables"] if t["table"] == "bronze/cdc")
    assert bronze_rows_after == bronze_rows_before, "Bronze replay created duplicate rows"
    print("  OK: bronze replay idempotent")

    print("[7/7] Testing Vietnamese semantic search in Qdrant with min_role filter...")
    # Ensure docs are embedded if collection doesn't exist yet
    code, db_res = run_step("docs_bronze", f"{run_prefix}_docs_bronze")
    assert code == 200
    if db_res.get("changed"):
        for s in ("docs_silver", "docs_contract", "docs_embed"):
            c, r = run_step(s, f"{run_prefix}_{s}")
            assert c == 200, f"{s} failed: {c} {r}"

    emb_headers = {"Authorization": f"Bearer {LITELLM_KEY}"} if LITELLM_KEY else {}
    code, emb_resp = http_json(
        "POST",
        f"{LITELLM_URL}/v1/embeddings",
        body={"model": "embed", "input": ["Điều kiện nâng hạn mức tín dụng"]},
        headers=emb_headers,
    )
    assert code == 200, f"LiteLLM embed failed: {code} {emb_resp}"
    vec = emb_resp["data"][0]["embedding"]
    assert len(vec) == 384, f"Expected 384-dim vector, got {len(vec)}"

    q_headers = {"api-key": QDRANT_KEY} if QDRANT_KEY else {}
    code, search_res = http_json(
        "POST",
        f"{QDRANT_URL}/collections/docs/points/search",
        body={
            "vector": vec,
            "limit": 5,
            "with_payload": True,
            "filter": {"must": [{"key": "min_role", "match": {"any": ["viewer"]}}]},
        },
        headers=q_headers,
    )
    assert code == 200, f"Qdrant search failed: {code} {search_res}"
    hits = search_res.get("result", [])
    assert len(hits) >= 1, "Expected >= 1 Vietnamese policy hit for viewer"
    for h in hits:
        assert h["payload"]["min_role"] == "viewer", f"Role leak in Qdrant filter: {h['payload']}"
    print(f"  OK: Qdrant returned {len(hits)} viewer-accessible Vietnamese docs")

    print("ALL 7 CP3 INVARIANTS PASSED!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
