# @status: ACTIVE_SSOT
# @ttl: permanent
# @owner: agent-04
# @created: 2026-12-15
# @expires: never
from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE_URL = os.getenv("PIPELINE_URL", "http://pipeline:28116").rstrip("/")
PIPELINE_TOKEN = os.getenv("PIPELINE_TOKEN", "")


def _call_pipeline_step(step: str, run_id: str, no_retry_on_422: bool = False) -> dict:
    url = f"{PIPELINE_URL}/steps/{step}"
    payload = json.dumps({"airflow_run_id": run_id}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {PIPELINE_TOKEN}",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=180) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 422 and no_retry_on_422:
            raise AirflowFailException(f"Docs contract failed (HTTP 422): {body}") from exc
        raise RuntimeError(f"Pipeline step '{step}' failed with HTTP {exc.code}: {body}") from exc


def _task_docs_bronze(**context) -> bool:
    res = _call_pipeline_step("docs_bronze", context["run_id"])
    return bool(res.get("changed", False))


def _task_docs_silver(**context) -> dict:
    return _call_pipeline_step("docs_silver", context["run_id"])


def _task_docs_contract(**context) -> dict:
    return _call_pipeline_step("docs_contract", context["run_id"], no_retry_on_422=True)


def _task_docs_embed(**context) -> dict:
    return _call_pipeline_step("docs_embed", context["run_id"])


default_args = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
}

with DAG(
    dag_id="docs_ingestion_dag",
    description="Policy documents JSON -> Bronze -> Silver -> Contract -> LiteLLM embed -> Qdrant",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["day28", "lakehouse", "docs", "qdrant"],
) as dag:
    docs_bronze = ShortCircuitOperator(
        task_id="docs_bronze",
        python_callable=_task_docs_bronze,
    )

    docs_silver = PythonOperator(
        task_id="docs_silver",
        python_callable=_task_docs_silver,
    )

    docs_contract = PythonOperator(
        task_id="docs_contract",
        python_callable=_task_docs_contract,
        retries=0,
    )

    docs_embed = PythonOperator(
        task_id="docs_embed",
        python_callable=_task_docs_embed,
    )

    docs_bronze >> docs_silver >> docs_contract >> docs_embed
