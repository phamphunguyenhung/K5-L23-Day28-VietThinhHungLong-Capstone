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
        with urllib.request.urlopen(req, timeout=120) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 422 and no_retry_on_422:
            raise AirflowFailException(f"Contract check failed (HTTP 422): {body}") from exc
        raise RuntimeError(f"Pipeline step '{step}' failed with HTTP {exc.code}: {body}") from exc


def _task_bronze(**context) -> bool:
    res = _call_pipeline_step("bronze", context["run_id"])
    return bool(res.get("changed", False))


def _task_silver(**context) -> dict:
    return _call_pipeline_step("silver", context["run_id"])


def _task_contract(**context) -> dict:
    return _call_pipeline_step("contract", context["run_id"], no_retry_on_422=True)


def _task_gold(**context) -> dict:
    return _call_pipeline_step("gold", context["run_id"])


def _task_publish(**context) -> dict:
    return _call_pipeline_step("publish", context["run_id"])


default_args = {
    "owner": "lakehouse",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
}

with DAG(
    dag_id="cdc_lakehouse_dag",
    description="Debezium CDC -> Bronze -> Silver -> Contract -> Gold -> Publish",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["day28", "lakehouse", "cdc"],
) as dag:
    cdc_to_bronze = ShortCircuitOperator(
        task_id="cdc_to_bronze",
        python_callable=_task_bronze,
    )

    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=_task_silver,
    )

    contract_check = PythonOperator(
        task_id="contract_check",
        python_callable=_task_contract,
        retries=0,
    )

    silver_to_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=_task_gold,
    )

    publish = PythonOperator(
        task_id="publish",
        python_callable=_task_publish,
    )

    cdc_to_bronze >> bronze_to_silver >> contract_check >> silver_to_gold >> publish
