# @status: ACTIVE_SSOT
# @ttl: permanent
# @owner: agent-04
# @created: 2026-12-15
# @expires: never
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
import duckdb
import httpx
import psycopg
import pyarrow as pa
import yaml
from botocore.client import Config
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, KafkaError, TopicPartition
from deltalake import DeltaTable, write_deltalake
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pydantic import BaseModel
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, PayloadSchemaType, PointStruct, VectorParams

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [pipeline] %(message)s",
)
logger = logging.getLogger("pipeline")

# ---------------------------------------------------------------------------
# Configuration (from environment variables — no hardcoded secrets)
# ---------------------------------------------------------------------------
PIPELINE_TOKEN = os.getenv("PIPELINE_TOKEN", "")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID") or os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY") or os.getenv("MINIO_ROOT_PASSWORD", "")
LAKE_BUCKET = os.getenv("LAKE_BUCKET", "lake")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")

STORAGE_OPTIONS: dict[str, str] = {
    "AWS_ENDPOINT_URL": MINIO_ENDPOINT,
    "AWS_ACCESS_KEY_ID": MINIO_ACCESS_KEY,
    "AWS_SECRET_ACCESS_KEY": MINIO_SECRET_KEY,
    "AWS_REGION": AWS_REGION,
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPICS = [
    t.strip()
    for t in os.getenv(
        "KAFKA_TOPICS",
        "vin.crm.accounts,vin.erp.orders,vin.erp.credit_requests",
    ).split(",")
    if t.strip()
]

TOPIC_ID_PREFIX = {
    "vin.crm.accounts": "C-",
    "vin.erp.orders": "O-",
    "vin.erp.credit_requests": "R-",
}
VALID_OPS = {"c", "u", "d", "r"}
ID_PATTERN = re.compile(r"^[COR]-\d+$")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "capstone")
INGEST_DB_USER = os.getenv("INGEST_DB_USER", "ingest")
INGEST_DB_PASSWORD = os.getenv("INGEST_DB_PASSWORD", "")
POSTGRES_DSN = os.getenv("POSTGRES_DSN") or (
    f"postgresql://{INGEST_DB_USER}:{INGEST_DB_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

LITELLM_URL = os.getenv("LITELLM_URL", "http://litellm:4000").rstrip("/")
LITELLM_API_KEY = os.getenv("LITELLM_API_KEY") or os.getenv("LITELLM_MASTER_KEY", "")

QDRANT_URL = os.getenv("QDRANT_URL", "http://qdrant:6333").rstrip("/")
QDRANT_API_KEY = os.getenv("QDRANT_API_KEY", "")
QDRANT_COLLECTION = os.getenv("QDRANT_COLLECTION", "docs")

CONTRACT_PATH = Path(os.getenv("CONTRACT_PATH", "/app/contracts/silver_contract.yaml"))
POLICIES_PATH = Path(os.getenv("POLICIES_PATH", "/app/data/policies/policies.json"))

# ---------------------------------------------------------------------------
# Prometheus Metrics
# ---------------------------------------------------------------------------
STEPS_TOTAL = Counter(
    "day28_pipeline_steps_total",
    "Total pipeline step executions",
    ["step", "outcome"],
)
GOLD_VERSION = Gauge(
    "day28_pipeline_gold_version",
    "Current published Gold version",
)
PUBLISHED_SECONDS = Gauge(
    "day28_pipeline_published_seconds",
    "Unix timestamp of last Gold publication",
)
CDC_DELAY_SECONDS = Gauge(
    "day28_pipeline_cdc_delay_seconds",
    "CDC delay in seconds",
)
BRONZE_HEARTBEAT_SECONDS = Gauge(
    "day28_pipeline_bronze_heartbeat_seconds",
    "Unix timestamp of last bronze step execution",
)
CONTRACT_FAILURES = Counter(
    "day28_pipeline_contract_failures_total",
    "Total contract or envelope failures",
    ["stage"],
)

# ---------------------------------------------------------------------------
# Arrow Schemas
# ---------------------------------------------------------------------------
BRONZE_CDC_SCHEMA = pa.schema(
    [
        ("topic", pa.string()),
        ("offset_id", pa.int64()),
        ("key_id", pa.string()),
        ("op", pa.string()),
        ("after_json", pa.string()),
        ("source_ms", pa.int64()),
    ]
)

SILVER_ACCOUNTS_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("display_name", pa.string()),
        ("region", pa.string()),
        ("segment", pa.string()),
        ("status", pa.string()),
        ("credit_vnd", pa.int64()),
        ("updated_at", pa.string()),
    ]
)

SILVER_ORDERS_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("account_id", pa.string()),
        ("amount_vnd", pa.int64()),
        ("status", pa.string()),
        ("updated_at", pa.string()),
    ]
)

SILVER_CREDIT_REQUESTS_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("account_id", pa.string()),
        ("requested_vnd", pa.int64()),
        ("reason", pa.string()),
        ("status", pa.string()),
        ("idempotency_key", pa.string()),
        ("updated_at", pa.string()),
    ]
)

BRONZE_DOCS_SCHEMA = pa.schema(
    [
        ("doc_id", pa.string()),
        ("content_hash", pa.string()),
        ("raw_json", pa.string()),
        ("ingested_at_ms", pa.int64()),
        ("is_deleted", pa.bool_()),
    ]
)

SILVER_DOCS_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("title", pa.string()),
        ("category", pa.string()),
        ("min_role", pa.string()),
        ("content", pa.string()),
    ]
)

# ---------------------------------------------------------------------------
# S3 / MinIO & Delta Helpers
# ---------------------------------------------------------------------------
def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name=AWS_REGION,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def ensure_lake_bucket() -> None:
    s3 = get_s3_client()
    try:
        s3.head_bucket(Bucket=LAKE_BUCKET)
    except ClientError:
        try:
            s3.create_bucket(Bucket=LAKE_BUCKET)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                raise


def delta_uri(table_path: str) -> str:
    return f"s3://{LAKE_BUCKET}/{table_path.lstrip('/')}"


def read_delta_table(table_path: str) -> DeltaTable | None:
    uri = delta_uri(table_path)
    try:
        return DeltaTable(uri, storage_options=STORAGE_OPTIONS)
    except Exception:
        return None


def read_delta_arrow(table_path: str) -> pa.Table | None:
    dt = read_delta_table(table_path)
    if dt is None:
        return None
    return dt.to_pyarrow_table()


def s3_put_json(key: str, payload: Any) -> None:
    ensure_lake_bucket()
    s3 = get_s3_client()
    body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
    s3.put_object(
        Bucket=LAKE_BUCKET,
        Key=key.lstrip("/"),
        Body=body,
        ContentType="application/json; charset=utf-8",
    )


def s3_get_json(key: str) -> Any | None:
    s3 = get_s3_client()
    try:
        resp = s3.get_object(Bucket=LAKE_BUCKET, Key=key.lstrip("/"))
        return json.loads(resp["Body"].read().decode("utf-8"))
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in ("NoSuchKey", "404", "NoSuchBucket"):
            return None
        raise


def sanitize_run_id(run_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", run_id)[:80] or "manual"


def emit_lineage(
    job_name: str,
    run_id: str,
    event_type: str,
    inputs: list[str] | None = None,
    outputs: list[str] | None = None,
    row_count: int | None = None,
    extra: dict[str, Any] | None = None,
) -> None:
    now = datetime.now(timezone.utc)
    date_prefix = now.strftime("%Y%m%d")
    ts_ms = int(now.timestamp() * 1000)
    safe_id = sanitize_run_id(run_id)
    run_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"vin-day28:{job_name}:{run_id}"))

    output_list = []
    for idx, name in enumerate(outputs or []):
        out_entry: dict[str, Any] = {"namespace": f"s3://{LAKE_BUCKET}", "name": name}
        if idx == 0 and row_count is not None:
            out_entry["facets"] = {
                "outputStatistics": {
                    "_producer": "https://vin-day28/pipeline",
                    "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/OutputStatisticsOutputDatasetFacet.json",
                    "rowCount": int(row_count),
                }
            }
        output_list.append(out_entry)

    event = {
        "eventType": event_type,
        "eventTime": now.isoformat(),
        "run": {
            "runId": run_uuid,
            "facets": {
                "airflow": {
                    "_producer": "https://vin-day28/pipeline",
                    "airflow_run_id": run_id,
                    **(extra or {}),
                }
            },
        },
        "job": {
            "namespace": "vin-day28",
            "name": job_name,
        },
        "inputs": [{"namespace": f"s3://{LAKE_BUCKET}", "name": n} for n in (inputs or [])],
        "outputs": output_list,
        "producer": "https://vin-day28/pipeline",
        "schemaURL": "https://openlineage.io/spec/1-0-5/OpenLineage.json",
    }
    key = f"lineage/{date_prefix}/{ts_ms}_{job_name}_{event_type}_{safe_id}.json"
    try:
        s3_put_json(key, event)
    except Exception as exc:
        logger.warning("Failed to write OpenLineage event %s: %s", key, exc)


# ---------------------------------------------------------------------------
# FastAPI App & Auth
# ---------------------------------------------------------------------------
app = FastAPI(title="Day 28 Lakehouse Pipeline", version="1.0.0")


class StepRequest(BaseModel):
    airflow_run_id: str = "manual"


def require_pipeline_auth(authorization: str | None = Header(default=None)) -> None:
    if not PIPELINE_TOKEN:
        raise HTTPException(status_code=500, detail="PIPELINE_TOKEN is not configured")
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing Bearer token")
    token = authorization[len("Bearer ") :].strip()
    if not hmac.compare_digest(token, PIPELINE_TOKEN):
        raise HTTPException(status_code=401, detail="Invalid pipeline token")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


# ---------------------------------------------------------------------------
# Step 1: Bronze (Kafka Debezium CDC -> Delta bronze/cdc)
# ---------------------------------------------------------------------------
def _extract_key_id(raw_key: bytes | None, payload: dict[str, Any] | None) -> str | None:
    if raw_key:
        try:
            decoded = raw_key.decode("utf-8")
            try:
                kobj = json.loads(decoded)
                if isinstance(kobj, dict):
                    kpayload = kobj.get("payload", kobj)
                    if isinstance(kpayload, dict) and kpayload.get("id"):
                        return str(kpayload["id"])
            except json.JSONDecodeError:
                if decoded.strip():
                    return decoded.strip()
        except Exception:
            pass
    if payload:
        after = payload.get("after") or {}
        before = payload.get("before") or {}
        if isinstance(after, dict) and after.get("id"):
            return str(after["id"])
        if isinstance(before, dict) and before.get("id"):
            return str(before["id"])
    return None


def _quarantine_bronze(run_id: str, topic: str, offset_id: int, reason: str, raw_value: str) -> None:
    date_prefix = datetime.now(timezone.utc).strftime("%Y%m%d")
    safe_id = sanitize_run_id(run_id)
    key = f"quarantine/bronze/{date_prefix}/{safe_id}_{topic}_{offset_id}.json"
    s3_put_json(
        key,
        {
            "stage": "bronze",
            "reason": reason,
            "topic": topic,
            "offset_id": offset_id,
            "raw_value": raw_value[:4000],
            "quarantined_at": datetime.now(timezone.utc).isoformat(),
        },
    )


@app.post("/steps/bronze", dependencies=[Depends(require_pipeline_auth)])
def step_bronze(req: StepRequest) -> dict[str, Any]:
    run_id = req.airflow_run_id
    BRONZE_HEARTBEAT_SECONDS.set(time.time())
    emit_lineage("bronze", run_id, "START", inputs=KAFKA_TOPICS, outputs=["bronze/cdc"])
    ensure_lake_bucket()

    try:
        max_offsets: dict[str, int] = {}
        bronze_arrow = read_delta_arrow("bronze/cdc")
        if bronze_arrow is not None and bronze_arrow.num_rows > 0:
            con = duckdb.connect(":memory:")
            con.register("bronze_cdc", bronze_arrow)
            rows = con.execute(
                "SELECT topic, MAX(offset_id) AS max_off FROM bronze_cdc GROUP BY topic"
            ).fetchall()
            for t, off in rows:
                if off is not None:
                    max_offsets[str(t)] = int(off)
            con.close()

        consumer = Consumer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP,
                "group.id": "day28-pipeline-bronze-reader",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
        try:
            meta = consumer.list_topics(timeout=10.0)
            partitions_to_read: list[TopicPartition] = []
            target_high: dict[tuple[str, int], int] = {}

            for topic in KAFKA_TOPICS:
                t_meta = meta.topics.get(topic)
                if not t_meta or t_meta.error is not None:
                    continue
                for pid in t_meta.partitions:
                    tp = TopicPartition(topic, pid)
                    low, high = consumer.get_watermark_offsets(tp, timeout=5.0)
                    last_off = max_offsets.get(topic, -1)
                    start_off = max(low, last_off + 1)
                    if start_off < high:
                        partitions_to_read.append(TopicPartition(topic, pid, start_off))
                        target_high[(topic, pid)] = high

            if not partitions_to_read:
                STEPS_TOTAL.labels(step="bronze", outcome="no_change").inc()
                emit_lineage("bronze", run_id, "COMPLETE", inputs=KAFKA_TOPICS, outputs=["bronze/cdc"], row_count=0)
                return {"changed": False, "rows": 0}

            consumer.assign(partitions_to_read)
            valid_rows: list[dict[str, Any]] = []
            quarantined = 0
            completed_parts: set[tuple[str, int]] = set()
            deadline = time.monotonic() + 12.0
            max_batch = 10000

            while (
                len(completed_parts) < len(target_high)
                and (len(valid_rows) + quarantined) < max_batch
                and time.monotonic() < deadline
            ):
                msg = consumer.poll(timeout=0.5)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        completed_parts.add((msg.topic(), msg.partition()))
                        continue
                    logger.warning("Kafka consumer error: %s", msg.error())
                    continue

                topic = msg.topic()
                pid = msg.partition()
                offset_id = msg.offset()
                expected_prefix = TOPIC_ID_PREFIX.get(topic, "")

                raw_val = msg.value()
                if raw_val is None:
                    key_id = _extract_key_id(msg.key(), None)
                    if key_id and key_id.startswith(expected_prefix) and ID_PATTERN.match(key_id):
                        valid_rows.append(
                            {
                                "topic": topic,
                                "offset_id": int(offset_id),
                                "key_id": key_id,
                                "op": "tombstone",
                                "after_json": "",
                                "source_ms": int(time.time() * 1000),
                            }
                        )
                    else:
                        quarantined += 1
                        CONTRACT_FAILURES.labels(stage="bronze").inc()
                        _quarantine_bronze(run_id, topic, offset_id, "invalid_tombstone_key", "")
                else:
                    raw_str = raw_val.decode("utf-8", errors="replace")
                    try:
                        parsed = json.loads(raw_str)
                        if not isinstance(parsed, dict):
                            raise ValueError("Envelope is not a JSON object")
                        payload = parsed.get("payload", parsed) if isinstance(parsed.get("payload"), dict) else parsed
                        op = payload.get("op")
                        if op not in VALID_OPS:
                            raise ValueError(f"Invalid op: {op}")
                        key_id = _extract_key_id(msg.key(), payload)
                        if not key_id or not key_id.startswith(expected_prefix) or not ID_PATTERN.match(key_id):
                            raise ValueError(f"Invalid key_id '{key_id}' for topic '{topic}'")

                        after = payload.get("after")
                        after_json = json.dumps(after, ensure_ascii=False) if after is not None else ""
                        source_ms = (
                            payload.get("ts_ms")
                            or (payload.get("source") or {}).get("ts_ms")
                            or int(time.time() * 1000)
                        )
                        valid_rows.append(
                            {
                                "topic": topic,
                                "offset_id": int(offset_id),
                                "key_id": key_id,
                                "op": str(op),
                                "after_json": after_json,
                                "source_ms": int(source_ms),
                            }
                        )
                    except Exception as exc:
                        quarantined += 1
                        CONTRACT_FAILURES.labels(stage="bronze").inc()
                        _quarantine_bronze(run_id, topic, offset_id, str(exc), raw_str)

                if offset_id + 1 >= target_high.get((topic, pid), 0):
                    completed_parts.add((topic, pid))
        finally:
            consumer.close()

        if not valid_rows:
            STEPS_TOTAL.labels(step="bronze", outcome="no_change").inc()
            emit_lineage(
                "bronze",
                run_id,
                "COMPLETE",
                inputs=KAFKA_TOPICS,
                outputs=["bronze/cdc"],
                row_count=0,
                extra={"quarantined": quarantined},
            )
            return {"changed": False, "rows": 0, "quarantined": quarantined}

        arrow_batch = pa.Table.from_pylist(valid_rows, schema=BRONZE_CDC_SCHEMA)
        write_deltalake(
            delta_uri("bronze/cdc"),
            arrow_batch,
            mode="append",
            storage_options=STORAGE_OPTIONS,
        )
        STEPS_TOTAL.labels(step="bronze", outcome="success").inc()
        emit_lineage(
            "bronze",
            run_id,
            "COMPLETE",
            inputs=KAFKA_TOPICS,
            outputs=["bronze/cdc"],
            row_count=len(valid_rows),
            extra={"quarantined": quarantined},
        )
        return {"changed": True, "rows": len(valid_rows), "quarantined": quarantined}
    except Exception as exc:
        STEPS_TOTAL.labels(step="bronze", outcome="failed").inc()
        emit_lineage("bronze", run_id, "FAIL", inputs=KAFKA_TOPICS, outputs=["bronze/cdc"], extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=f"Bronze step failed: {exc}") from exc


# ---------------------------------------------------------------------------
# Step 2: Silver (Bronze CDC -> Silver accounts, orders, credit_requests)
# ---------------------------------------------------------------------------
def _to_iso_str(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, (int, float)):
        # Debezium timestamps may be microseconds or milliseconds
        ts = float(val)
        if ts > 1e14:
            ts = ts / 1_000_000.0
        elif ts > 1e11:
            ts = ts / 1_000.0
        return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
    return str(val)


def _to_int(val: Any, default: int = 0) -> int:
    if val is None:
        return default
    return int(val)


@app.post("/steps/silver", dependencies=[Depends(require_pipeline_auth)])
def step_silver(req: StepRequest) -> dict[str, Any]:
    run_id = req.airflow_run_id
    outputs = ["silver/accounts", "silver/orders", "silver/credit_requests"]
    emit_lineage("silver", run_id, "START", inputs=["bronze/cdc"], outputs=outputs)

    try:
        bronze_arrow = read_delta_arrow("bronze/cdc")
        if bronze_arrow is None:
            raise HTTPException(status_code=400, detail="bronze/cdc does not exist yet")

        con = duckdb.connect(":memory:")
        con.register("bronze_cdc", bronze_arrow)

        def latest_for_topic(topic: str) -> list[dict[str, Any]]:
            rows = con.execute(
                """
                WITH ranked AS (
                    SELECT
                        key_id,
                        op,
                        after_json,
                        offset_id,
                        ROW_NUMBER() OVER (PARTITION BY key_id ORDER BY offset_id DESC) AS rn
                    FROM bronze_cdc
                    WHERE topic = ?
                )
                SELECT after_json
                FROM ranked
                WHERE rn = 1
                  AND op NOT IN ('d', 'tombstone')
                  AND after_json IS NOT NULL
                  AND after_json != ''
                """,
                [topic],
            ).fetchall()
            return [json.loads(r[0]) for r in rows]

        raw_accounts = latest_for_topic("vin.crm.accounts")
        raw_orders = latest_for_topic("vin.erp.orders")
        raw_credit = latest_for_topic("vin.erp.credit_requests")
        con.close()

        accounts_rows = [
            {
                "id": str(r.get("id", "")),
                "display_name": str(r.get("display_name", "")),
                "region": str(r.get("region", "")),
                "segment": str(r.get("segment", "")),
                "status": str(r.get("status", "")),
                "credit_vnd": _to_int(r.get("credit_vnd")),
                "updated_at": _to_iso_str(r.get("updated_at")),
            }
            for r in raw_accounts
        ]
        orders_rows = [
            {
                "id": str(r.get("id", "")),
                "account_id": str(r.get("account_id", "")),
                "amount_vnd": _to_int(r.get("amount_vnd")),
                "status": str(r.get("status", "")),
                "updated_at": _to_iso_str(r.get("updated_at")),
            }
            for r in raw_orders
        ]
        credit_rows = [
            {
                "id": str(r.get("id", "")),
                "account_id": str(r.get("account_id", "")),
                "requested_vnd": _to_int(r.get("requested_vnd")),
                "reason": str(r.get("reason", "")),
                "status": str(r.get("status", "")),
                "idempotency_key": str(r.get("idempotency_key", "")),
                "updated_at": _to_iso_str(r.get("updated_at")),
            }
            for r in raw_credit
        ]

        write_deltalake(
            delta_uri("silver/accounts"),
            pa.Table.from_pylist(accounts_rows, schema=SILVER_ACCOUNTS_SCHEMA),
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=STORAGE_OPTIONS,
        )
        write_deltalake(
            delta_uri("silver/orders"),
            pa.Table.from_pylist(orders_rows, schema=SILVER_ORDERS_SCHEMA),
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=STORAGE_OPTIONS,
        )
        write_deltalake(
            delta_uri("silver/credit_requests"),
            pa.Table.from_pylist(credit_rows, schema=SILVER_CREDIT_REQUESTS_SCHEMA),
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=STORAGE_OPTIONS,
        )

        total_rows = len(accounts_rows) + len(orders_rows) + len(credit_rows)
        STEPS_TOTAL.labels(step="silver", outcome="success").inc()
        emit_lineage("silver", run_id, "COMPLETE", inputs=["bronze/cdc"], outputs=outputs, row_count=total_rows)
        return {
            "changed": True,
            "tables": {
                "accounts": len(accounts_rows),
                "orders": len(orders_rows),
                "credit_requests": len(credit_rows),
            },
        }
    except HTTPException:
        raise
    except Exception as exc:
        STEPS_TOTAL.labels(step="silver", outcome="failed").inc()
        emit_lineage("silver", run_id, "FAIL", inputs=["bronze/cdc"], outputs=outputs, extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=f"Silver step failed: {exc}") from exc


# ---------------------------------------------------------------------------
# Step 3: Contract Check (ODCS YAML -> DuckDB SQL -> 422 on violation)
# ---------------------------------------------------------------------------
def _load_contract() -> dict[str, Any]:
    path = CONTRACT_PATH
    if not path.exists():
        alt = Path(__file__).resolve().parents[2] / "contracts" / "silver_contract.yaml"
        if alt.exists():
            path = alt
        else:
            raise FileNotFoundError(f"Contract YAML not found at {CONTRACT_PATH}")
    with path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def _run_contract_checks(
    run_id: str,
    target_datasets: set[str],
    stage_name: str,
) -> tuple[bool, list[dict[str, Any]], list[dict[str, Any]]]:
    contract = _load_contract()
    con = duckdb.connect(":memory:")
    table_map = {
        "accounts": "silver/accounts",
        "orders": "silver/orders",
        "credit_requests": "silver/credit_requests",
        "documents": "silver/documents",
    }

    loaded: set[str] = set()
    for ds_name, path in table_map.items():
        if ds_name in target_datasets or (ds_name == "accounts" and ("orders" in target_datasets or "credit_requests" in target_datasets)):
            arrow_tbl = read_delta_arrow(path)
            if arrow_tbl is not None:
                con.register(ds_name, arrow_tbl)
                loaded.add(ds_name)

    results: list[dict[str, Any]] = []
    failed: list[dict[str, Any]] = []

    for ds in contract.get("datasets", []):
        ds_name = ds.get("name")
        if ds_name not in target_datasets:
            continue
        if ds_name not in loaded:
            # If documents hasn't been ingested yet during CDC run, skip unless explicitly targeted
            if ds_name == "documents" and "accounts" in target_datasets:
                continue
            raise RuntimeError(f"Silver table '{ds_name}' does not exist")

        for chk in ds.get("checks", []):
            row = con.execute(chk["sql"]).fetchone()
            violations = int(row[0]) if row else 0
            entry = {
                "id": chk["id"],
                "dataset": ds_name,
                "description": chk.get("description", ""),
                "violations": violations,
                "passed": violations == 0,
            }
            results.append(entry)
            if violations > 0:
                failed.append(entry)

    con.close()

    now = datetime.now(timezone.utc)
    date_prefix = now.strftime("%Y%m%d")
    safe_id = sanitize_run_id(run_id)
    report = {
        "run_id": run_id,
        "stage": stage_name,
        "checked_at": now.isoformat(),
        "total_checks": len(results),
        "failed_count": len(failed),
        "passed": len(failed) == 0,
        "results": results,
    }
    s3_put_json(f"contracts/{date_prefix}/{safe_id}_{stage_name}.json", report)
    s3_put_json("contracts/latest.json", report)

    if failed:
        s3_put_json(
            f"quarantine/contracts/{date_prefix}/{safe_id}_{stage_name}_failed.json",
            {
                "run_id": run_id,
                "stage": stage_name,
                "quarantined_at": now.isoformat(),
                "failed": failed,
            },
        )
        CONTRACT_FAILURES.labels(stage=stage_name).inc(len(failed))

    return len(failed) == 0, results, failed


@app.post("/steps/contract", dependencies=[Depends(require_pipeline_auth)])
def step_contract(req: StepRequest):
    run_id = req.airflow_run_id
    inputs = ["silver/accounts", "silver/orders", "silver/credit_requests"]
    emit_lineage("contract", run_id, "START", inputs=inputs, outputs=["contracts/latest.json"])

    try:
        targets = {"accounts", "orders", "credit_requests"}
        if read_delta_table("silver/documents") is not None:
            targets.add("documents")
        ok, results, failed = _run_contract_checks(run_id, targets, "contract")
        if not ok:
            STEPS_TOTAL.labels(step="contract", outcome="failed").inc()
            emit_lineage(
                "contract",
                run_id,
                "FAIL",
                inputs=inputs,
                outputs=["quarantine/contracts"],
                extra={"failed_checks": [f["id"] for f in failed]},
            )
            return JSONResponse(
                status_code=422,
                content={
                    "message": "Silver data contract violation",
                    "failed": failed,
                },
            )

        STEPS_TOTAL.labels(step="contract", outcome="success").inc()
        emit_lineage("contract", run_id, "COMPLETE", inputs=inputs, outputs=["contracts/latest.json"], row_count=len(results))
        return {"ok": True, "changed": True, "checks": len(results)}
    except Exception as exc:
        STEPS_TOTAL.labels(step="contract", outcome="failed").inc()
        emit_lineage("contract", run_id, "FAIL", inputs=inputs, outputs=["contracts/latest.json"], extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=f"Contract step failed: {exc}") from exc


# ---------------------------------------------------------------------------
# Step 4: Gold (Silver -> gold/account_facts & gold/region_summary)
# ---------------------------------------------------------------------------
@app.post("/steps/gold", dependencies=[Depends(require_pipeline_auth)])
def step_gold(req: StepRequest) -> dict[str, Any]:
    run_id = req.airflow_run_id
    inputs = ["silver/accounts", "silver/orders", "silver/credit_requests"]
    outputs = ["gold/account_facts", "gold/region_summary"]
    emit_lineage("gold", run_id, "START", inputs=inputs, outputs=outputs)

    try:
        accounts = read_delta_arrow("silver/accounts")
        orders = read_delta_arrow("silver/orders")
        credit_requests = read_delta_arrow("silver/credit_requests")
        if accounts is None or orders is None or credit_requests is None:
            raise HTTPException(status_code=400, detail="Silver tables are missing")

        con = duckdb.connect(":memory:")
        con.register("accounts", accounts)
        con.register("orders", orders)
        con.register("credit_requests", credit_requests)

        account_facts_arrow = con.execute(
            """
            SELECT
                a.id AS account_id,
                a.display_name,
                a.region,
                a.segment,
                a.status,
                a.credit_vnd::BIGINT AS credit_vnd,
                COALESCE(o.confirmed_orders_count, 0)::BIGINT AS confirmed_orders_count,
                COALESCE(o.confirmed_total_vnd, 0)::BIGINT AS confirmed_total_vnd,
                COALESCE(cr.open_credit_requests, 0)::BIGINT AS open_credit_requests
            FROM accounts a
            LEFT JOIN (
                SELECT
                    account_id,
                    COUNT(*) AS confirmed_orders_count,
                    SUM(amount_vnd) AS confirmed_total_vnd
                FROM orders
                WHERE status IN ('confirmed', 'paid')
                GROUP BY account_id
            ) o ON a.id = o.account_id
            LEFT JOIN (
                SELECT
                    account_id,
                    COUNT(*) AS open_credit_requests
                FROM credit_requests
                WHERE status = 'submitted'
                GROUP BY account_id
            ) cr ON a.id = cr.account_id
            ORDER BY a.id
            """
        ).to_arrow_table()

        con.register("account_facts", account_facts_arrow)
        region_summary_arrow = con.execute(
            """
            SELECT
                region,
                COUNT(*)::BIGINT AS accounts_count,
                SUM(credit_vnd)::BIGINT AS total_credit_vnd,
                SUM(confirmed_orders_count)::BIGINT AS confirmed_orders_count,
                SUM(confirmed_total_vnd)::BIGINT AS confirmed_total_vnd,
                SUM(open_credit_requests)::BIGINT AS open_credit_requests
            FROM account_facts
            GROUP BY region
            ORDER BY region
            """
        ).to_arrow_table()
        con.close()

        write_deltalake(
            delta_uri("gold/account_facts"),
            account_facts_arrow,
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=STORAGE_OPTIONS,
        )
        write_deltalake(
            delta_uri("gold/region_summary"),
            region_summary_arrow,
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=STORAGE_OPTIONS,
        )

        dt = read_delta_table("gold/account_facts")
        gold_version = (dt.version() + 1) if dt is not None else 1

        STEPS_TOTAL.labels(step="gold", outcome="success").inc()
        emit_lineage(
            "gold",
            run_id,
            "COMPLETE",
            inputs=inputs,
            outputs=outputs,
            row_count=account_facts_arrow.num_rows,
            extra={"gold_version": gold_version},
        )
        return {
            "changed": True,
            "gold_version": gold_version,
            "account_facts_rows": account_facts_arrow.num_rows,
            "region_summary_rows": region_summary_arrow.num_rows,
        }
    except HTTPException:
        raise
    except Exception as exc:
        STEPS_TOTAL.labels(step="gold", outcome="failed").inc()
        emit_lineage("gold", run_id, "FAIL", inputs=inputs, outputs=outputs, extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=f"Gold step failed: {exc}") from exc


# ---------------------------------------------------------------------------
# Step 5: Publish (Gold -> Postgres serving.account_features + manifest)
# ---------------------------------------------------------------------------
@app.post("/steps/publish", dependencies=[Depends(require_pipeline_auth)])
def step_publish(req: StepRequest) -> dict[str, Any]:
    run_id = req.airflow_run_id
    inputs = ["gold/account_facts", "gold/region_summary"]
    outputs = ["manifests/latest.json", "serving.account_features"]
    emit_lineage("publish", run_id, "START", inputs=inputs, outputs=outputs)

    try:
        dt = read_delta_table("gold/account_facts")
        if dt is None:
            raise HTTPException(status_code=400, detail="gold/account_facts does not exist")

        gold_version = dt.version() + 1
        facts_rows = dt.to_pyarrow_table().to_pylist()

        # Compute CDC delay from latest bronze/cdc source_ms
        cdc_delay = 0.0
        bronze_arrow = read_delta_arrow("bronze/cdc")
        if bronze_arrow is not None and bronze_arrow.num_rows > 0:
            con = duckdb.connect(":memory:")
            con.register("bronze_cdc", bronze_arrow)
            max_ms = con.execute("SELECT MAX(source_ms) FROM bronze_cdc").fetchone()[0]
            con.close()
            if max_ms:
                cdc_delay = max(0.0, (time.time() * 1000.0 - float(max_ms)) / 1000.0)

        with psycopg.connect(POSTGRES_DSN) as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    upsert_sql = """
                        INSERT INTO serving.account_features (
                            account_id,
                            display_name,
                            region,
                            segment,
                            status,
                            credit_vnd,
                            confirmed_orders_count,
                            confirmed_total_vnd,
                            open_credit_requests,
                            gold_version,
                            updated_at
                        ) VALUES (
                            %(account_id)s,
                            %(display_name)s,
                            %(region)s,
                            %(segment)s,
                            %(status)s,
                            %(credit_vnd)s,
                            %(confirmed_orders_count)s,
                            %(confirmed_total_vnd)s,
                            %(open_credit_requests)s,
                            %(gold_version)s,
                            NOW()
                        )
                        ON CONFLICT (account_id) DO UPDATE SET
                            display_name = EXCLUDED.display_name,
                            region = EXCLUDED.region,
                            segment = EXCLUDED.segment,
                            status = EXCLUDED.status,
                            credit_vnd = EXCLUDED.credit_vnd,
                            confirmed_orders_count = EXCLUDED.confirmed_orders_count,
                            confirmed_total_vnd = EXCLUDED.confirmed_total_vnd,
                            open_credit_requests = EXCLUDED.open_credit_requests,
                            gold_version = EXCLUDED.gold_version,
                            updated_at = NOW()
                    """
                    params = [{**r, "gold_version": gold_version} for r in facts_rows]
                    if params:
                        cur.executemany(upsert_sql, params)
                    cur.execute(
                        "DELETE FROM serving.account_features WHERE gold_version <> %s",
                        (gold_version,),
                    )

        published_ts = time.time()
        manifest = {
            "gold_version": gold_version,
            "published_at": datetime.fromtimestamp(published_ts, tz=timezone.utc).isoformat(),
            "cdc_delay_seconds": round(cdc_delay, 3),
            "account_facts_rows": len(facts_rows),
            "run_id": run_id,
        }
        s3_put_json("manifests/latest.json", manifest)

        GOLD_VERSION.set(gold_version)
        PUBLISHED_SECONDS.set(published_ts)
        CDC_DELAY_SECONDS.set(cdc_delay)
        STEPS_TOTAL.labels(step="publish", outcome="success").inc()

        emit_lineage(
            "publish",
            run_id,
            "COMPLETE",
            inputs=inputs,
            outputs=outputs,
            row_count=len(facts_rows),
            extra={"gold_version": gold_version},
        )
        return {
            "changed": True,
            "gold_version": gold_version,
            "published_rows": len(facts_rows),
            "cdc_delay_seconds": round(cdc_delay, 3),
        }
    except HTTPException:
        raise
    except Exception as exc:
        STEPS_TOTAL.labels(step="publish", outcome="failed").inc()
        emit_lineage("publish", run_id, "FAIL", inputs=inputs, outputs=outputs, extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=f"Publish step failed: {exc}") from exc


# ---------------------------------------------------------------------------
# Docs Steps: docs_bronze -> docs_silver -> docs_contract -> docs_embed
# ---------------------------------------------------------------------------
def _load_policies_file() -> list[dict[str, Any]]:
    path = POLICIES_PATH
    if not path.exists():
        alt = Path(__file__).resolve().parents[2] / "data" / "policies" / "policies.json"
        if alt.exists():
            path = alt
        else:
            raise FileNotFoundError(f"Policies JSON not found at {POLICIES_PATH}")
    with path.open("r", encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, dict) and "documents" in data:
        return list(data["documents"])
    if isinstance(data, list):
        return data
    raise ValueError("Unsupported policies.json format")


@app.post("/steps/docs_bronze", dependencies=[Depends(require_pipeline_auth)])
def step_docs_bronze(req: StepRequest) -> dict[str, Any]:
    run_id = req.airflow_run_id
    emit_lineage("docs_bronze", run_id, "START", inputs=[str(POLICIES_PATH)], outputs=["bronze/documents"])
    ensure_lake_bucket()

    try:
        docs = _load_policies_file()
        now_ms = int(time.time() * 1000)

        existing_hashes: dict[str, str] = {}
        existing_deleted: dict[str, bool] = {}
        bronze_docs = read_delta_arrow("bronze/documents")
        if bronze_docs is not None and bronze_docs.num_rows > 0:
            con = duckdb.connect(":memory:")
            con.register("bronze_documents", bronze_docs)
            latest_rows = con.execute(
                """
                WITH ranked AS (
                    SELECT doc_id, content_hash, is_deleted,
                           ROW_NUMBER() OVER (PARTITION BY doc_id ORDER BY ingested_at_ms DESC) AS rn
                    FROM bronze_documents
                )
                SELECT doc_id, content_hash, is_deleted FROM ranked WHERE rn = 1
                """
            ).fetchall()
            con.close()
            for did, chash, is_del in latest_rows:
                existing_hashes[str(did)] = str(chash)
                existing_deleted[str(did)] = bool(is_del)

        new_rows: list[dict[str, Any]] = []
        current_ids: set[str] = set()
        for doc in docs:
            doc_id = str(doc.get("id", ""))
            current_ids.add(doc_id)
            canonical = json.dumps(doc, ensure_ascii=False, sort_keys=True)
            chash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if existing_hashes.get(doc_id) != chash or existing_deleted.get(doc_id, False):
                new_rows.append(
                    {
                        "doc_id": doc_id,
                        "content_hash": chash,
                        "raw_json": canonical,
                        "ingested_at_ms": now_ms,
                        "is_deleted": False,
                    }
                )

        # Tombstones for documents removed from policies.json
        for old_id, was_deleted in existing_deleted.items():
            if old_id not in current_ids and not was_deleted:
                new_rows.append(
                    {
                        "doc_id": old_id,
                        "content_hash": "deleted",
                        "raw_json": "{}",
                        "ingested_at_ms": now_ms,
                        "is_deleted": True,
                    }
                )

        if not new_rows:
            STEPS_TOTAL.labels(step="docs_bronze", outcome="no_change").inc()
            emit_lineage("docs_bronze", run_id, "COMPLETE", inputs=[str(POLICIES_PATH)], outputs=["bronze/documents"], row_count=0)
            return {"changed": False, "rows": 0}

        arrow_batch = pa.Table.from_pylist(new_rows, schema=BRONZE_DOCS_SCHEMA)
        write_deltalake(
            delta_uri("bronze/documents"),
            arrow_batch,
            mode="append",
            storage_options=STORAGE_OPTIONS,
        )
        STEPS_TOTAL.labels(step="docs_bronze", outcome="success").inc()
        emit_lineage("docs_bronze", run_id, "COMPLETE", inputs=[str(POLICIES_PATH)], outputs=["bronze/documents"], row_count=len(new_rows))
        return {"changed": True, "rows": len(new_rows)}
    except Exception as exc:
        STEPS_TOTAL.labels(step="docs_bronze", outcome="failed").inc()
        emit_lineage("docs_bronze", run_id, "FAIL", inputs=[str(POLICIES_PATH)], outputs=["bronze/documents"], extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=f"docs_bronze failed: {exc}") from exc


@app.post("/steps/docs_silver", dependencies=[Depends(require_pipeline_auth)])
def step_docs_silver(req: StepRequest) -> dict[str, Any]:
    run_id = req.airflow_run_id
    emit_lineage("docs_silver", run_id, "START", inputs=["bronze/documents"], outputs=["silver/documents"])

    try:
        bronze_docs = read_delta_arrow("bronze/documents")
        if bronze_docs is None:
            raise HTTPException(status_code=400, detail="bronze/documents does not exist")

        con = duckdb.connect(":memory:")
        con.register("bronze_documents", bronze_docs)
        rows = con.execute(
            """
            WITH ranked AS (
                SELECT doc_id, raw_json, is_deleted,
                       ROW_NUMBER() OVER (PARTITION BY doc_id ORDER BY ingested_at_ms DESC) AS rn
                FROM bronze_documents
            )
            SELECT raw_json FROM ranked WHERE rn = 1 AND NOT is_deleted
            """
        ).fetchall()
        con.close()

        silver_rows = []
        for (raw_json,) in rows:
            d = json.loads(raw_json)
            silver_rows.append(
                {
                    "id": str(d.get("id", "")),
                    "title": str(d.get("title", "")),
                    "category": str(d.get("category", "")),
                    "min_role": str(d.get("min_role", "")),
                    "content": str(d.get("content", "")),
                }
            )

        write_deltalake(
            delta_uri("silver/documents"),
            pa.Table.from_pylist(silver_rows, schema=SILVER_DOCS_SCHEMA),
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=STORAGE_OPTIONS,
        )
        STEPS_TOTAL.labels(step="docs_silver", outcome="success").inc()
        emit_lineage("docs_silver", run_id, "COMPLETE", inputs=["bronze/documents"], outputs=["silver/documents"], row_count=len(silver_rows))
        return {"changed": True, "rows": len(silver_rows)}
    except HTTPException:
        raise
    except Exception as exc:
        STEPS_TOTAL.labels(step="docs_silver", outcome="failed").inc()
        emit_lineage("docs_silver", run_id, "FAIL", inputs=["bronze/documents"], outputs=["silver/documents"], extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=f"docs_silver failed: {exc}") from exc


@app.post("/steps/docs_contract", dependencies=[Depends(require_pipeline_auth)])
def step_docs_contract(req: StepRequest):
    run_id = req.airflow_run_id
    emit_lineage("docs_contract", run_id, "START", inputs=["silver/documents"], outputs=["contracts/latest.json"])

    try:
        ok, results, failed = _run_contract_checks(run_id, {"documents"}, "docs_contract")
        if not ok:
            STEPS_TOTAL.labels(step="docs_contract", outcome="failed").inc()
            emit_lineage(
                "docs_contract",
                run_id,
                "FAIL",
                inputs=["silver/documents"],
                outputs=["quarantine/contracts"],
                extra={"failed_checks": [f["id"] for f in failed]},
            )
            return JSONResponse(
                status_code=422,
                content={
                    "message": "Documents data contract violation",
                    "failed": failed,
                },
            )
        STEPS_TOTAL.labels(step="docs_contract", outcome="success").inc()
        emit_lineage("docs_contract", run_id, "COMPLETE", inputs=["silver/documents"], outputs=["contracts/latest.json"], row_count=len(results))
        return {"ok": True, "changed": True, "checks": len(results)}
    except Exception as exc:
        STEPS_TOTAL.labels(step="docs_contract", outcome="failed").inc()
        emit_lineage("docs_contract", run_id, "FAIL", inputs=["silver/documents"], outputs=["contracts/latest.json"], extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=f"docs_contract failed: {exc}") from exc


def _doc_point_id(doc_id: str) -> int:
    return int.from_bytes(hashlib.sha256(doc_id.encode("utf-8")).digest()[:8], "big")


@app.post("/steps/docs_embed", dependencies=[Depends(require_pipeline_auth)])
def step_docs_embed(req: StepRequest) -> dict[str, Any]:
    run_id = req.airflow_run_id
    emit_lineage("docs_embed", run_id, "START", inputs=["silver/documents"], outputs=[f"qdrant:{QDRANT_COLLECTION}"])

    try:
        silver_docs = read_delta_arrow("silver/documents")
        if silver_docs is None:
            raise HTTPException(status_code=400, detail="silver/documents does not exist")

        docs = silver_docs.to_pylist()
        qdrant = QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY or None, timeout=30.0)

        existing_cols = {c.name for c in qdrant.get_collections().collections}
        if QDRANT_COLLECTION not in existing_cols:
            qdrant.create_collection(
                collection_name=QDRANT_COLLECTION,
                vectors_config=VectorParams(size=384, distance=Distance.COSINE),
            )
            for field in ("doc_id", "category", "min_role"):
                qdrant.create_payload_index(
                    collection_name=QDRANT_COLLECTION,
                    field_name=field,
                    field_schema=PayloadSchemaType.KEYWORD,
                )

        headers = {"Content-Type": "application/json"}
        if LITELLM_API_KEY:
            headers["Authorization"] = f"Bearer {LITELLM_API_KEY}"

        points: list[PointStruct] = []
        batch_size = 16
        with httpx.Client(timeout=60.0) as client:
            for i in range(0, len(docs), batch_size):
                chunk = docs[i : i + batch_size]
                texts = [f"{d['title']}\n\n{d['content']}" for d in chunk]
                resp = client.post(
                    f"{LITELLM_URL}/v1/embeddings",
                    headers=headers,
                    json={"model": "embed", "input": texts},
                )
                resp.raise_for_status()
                emb_data = resp.json().get("data", [])
                if len(emb_data) != len(chunk):
                    raise RuntimeError(f"Embedding count mismatch: expected {len(chunk)}, got {len(emb_data)}")

                for doc, emb_item in zip(chunk, emb_data):
                    vec = emb_item.get("embedding", [])
                    if len(vec) != 384:
                        raise RuntimeError(f"Expected 384-dim embedding, got {len(vec)} for {doc['id']}")
                    points.append(
                        PointStruct(
                            id=_doc_point_id(doc["id"]),
                            vector=vec,
                            payload={
                                "doc_id": doc["id"],
                                "id": doc["id"],
                                "title": doc["title"],
                                "category": doc["category"],
                                "min_role": doc["min_role"],
                                "content": doc["content"],
                            },
                        )
                    )

        if points:
            qdrant.upsert(collection_name=QDRANT_COLLECTION, points=points)

        # Delete points no longer present in silver/documents
        active_point_ids = {_doc_point_id(d["id"]) for d in docs}
        stale_ids: list[int] = []
        next_offset = None
        while True:
            scrolled, next_offset = qdrant.scroll(
                collection_name=QDRANT_COLLECTION,
                limit=256,
                offset=next_offset,
                with_payload=False,
                with_vectors=False,
            )
            for pt in scrolled:
                if pt.id not in active_point_ids:
                    stale_ids.append(pt.id)
            if next_offset is None:
                break

        if stale_ids:
            qdrant.delete(collection_name=QDRANT_COLLECTION, points_selector=stale_ids)

        STEPS_TOTAL.labels(step="docs_embed", outcome="success").inc()
        emit_lineage(
            "docs_embed",
            run_id,
            "COMPLETE",
            inputs=["silver/documents"],
            outputs=[f"qdrant:{QDRANT_COLLECTION}"],
            row_count=len(points),
            extra={"deleted": len(stale_ids)},
        )
        return {"changed": True, "embedded": len(points), "deleted": len(stale_ids)}
    except HTTPException:
        raise
    except Exception as exc:
        STEPS_TOTAL.labels(step="docs_embed", outcome="failed").inc()
        emit_lineage("docs_embed", run_id, "FAIL", inputs=["silver/documents"], outputs=[f"qdrant:{QDRANT_COLLECTION}"], extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=f"docs_embed failed: {exc}") from exc


# ---------------------------------------------------------------------------
# Read Endpoints
# ---------------------------------------------------------------------------
@app.get("/publication")
def get_publication() -> dict[str, Any]:
    manifest = s3_get_json("manifests/latest.json")
    if manifest is None:
        return {"gold_version": 0, "published_at": None, "cdc_delay_seconds": None}
    return manifest


@app.get("/facts/{account_id}")
def get_account_facts(account_id: str) -> dict[str, Any]:
    dt = read_delta_table("gold/account_facts")
    if dt is None:
        raise HTTPException(status_code=404, detail="gold/account_facts not available")
    gold_version = dt.version() + 1
    manifest = s3_get_json("manifests/latest.json")
    if manifest and isinstance(manifest.get("gold_version"), int):
        gold_version = manifest["gold_version"]

    con = duckdb.connect(":memory:")
    con.register("account_facts", dt.to_pyarrow_table())
    rel = con.execute("SELECT * FROM account_facts WHERE account_id = ?", [account_id])
    cols = [d[0] for d in rel.description]
    row = rel.fetchone()
    con.close()
    if row is None:
        raise HTTPException(status_code=404, detail=f"Account {account_id} not found in Gold")
    result = dict(zip(cols, row))
    result["gold_version"] = gold_version
    return result


@app.get("/gold/region_summary")
def get_region_summary() -> dict[str, Any]:
    dt = read_delta_table("gold/region_summary")
    if dt is None:
        raise HTTPException(status_code=404, detail="gold/region_summary not available")
    manifest = s3_get_json("manifests/latest.json")
    gold_version = manifest["gold_version"] if manifest and isinstance(manifest.get("gold_version"), int) else (dt.version() + 1)
    rows = dt.to_pyarrow_table().to_pylist()
    return {"gold_version": gold_version, "regions": rows}


@app.get("/tables")
def get_tables() -> dict[str, Any]:
    table_names = [
        "bronze/cdc",
        "bronze/documents",
        "silver/accounts",
        "silver/orders",
        "silver/credit_requests",
        "silver/documents",
        "gold/account_facts",
        "gold/region_summary",
    ]
    tables = []
    for name in table_names:
        dt = read_delta_table(name)
        if dt is None:
            tables.append({"table": name, "exists": False, "version": None, "rows": 0})
        else:
            tables.append(
                {
                    "table": name,
                    "exists": True,
                    "version": dt.version(),
                    "rows": dt.to_pyarrow_table().num_rows,
                }
            )
    return {"tables": tables}


@app.get("/lineage/events")
def get_lineage_events(limit: int = Query(default=20, ge=1, le=200)) -> dict[str, Any]:
    s3 = get_s3_client()
    try:
        paginator = s3.get_paginator("list_objects_v2")
        objs = []
        for page in paginator.paginate(Bucket=LAKE_BUCKET, Prefix="lineage/"):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(".json"):
                    objs.append(obj)
    except ClientError:
        return {"events": []}

    objs.sort(key=lambda o: o["Key"], reverse=True)
    events = []
    for obj in objs[:limit]:
        ev = s3_get_json(obj["Key"])
        if ev is not None:
            events.append(ev)
    return {"events": events}
