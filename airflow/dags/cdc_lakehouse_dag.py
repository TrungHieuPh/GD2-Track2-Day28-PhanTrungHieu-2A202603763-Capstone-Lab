"""Airflow DAG 1: CDC -> Bronze -> Silver -> Contract -> Gold -> Publish (every 1 min)."""

from __future__ import annotations

import datetime
import json
import os
import urllib.error
import urllib.request

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000").rstrip("/")
PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]


def call_step(step: str, run_id: str) -> dict:
    body = json.dumps({"airflow_run_id": run_id}).encode("utf-8")
    req = urllib.request.Request(
        f"{PIPELINE_URL}/steps/{step}",
        data=body,
        method="POST",
        headers={
            "Authorization": f"Bearer {PIPELINE_TOKEN}",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        if e.code == 422:
            # Data contract violation: fail immediately WITHOUT retry so Gold stays unchanged
            raise AirflowFailException(f"Step '{step}' contract violation (HTTP 422): {raw}")
        raise RuntimeError(f"Step '{step}' failed with HTTP {e.code}: {raw}") from e


def run_bronze(**context) -> bool:
    resp = call_step("bronze", context["run_id"])
    print(f"[dag] bronze response: {resp}")
    conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
    if conf.get("force"):
        return True
    return bool(resp.get("changed", False))


def make_step_fn(step: str):
    def _fn(**context) -> dict:
        resp = call_step(step, context["run_id"])
        print(f"[dag] {step} response: {resp}")
        return resp
    return _fn


with DAG(
    dag_id="cdc_lakehouse",
    description="CDC Kafka -> Delta Bronze/Silver -> Contract -> Gold -> Publish",
    start_date=datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
    schedule="*/1 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "vin-day28",
        "retries": 2,
        "retry_delay": datetime.timedelta(seconds=10),
    },
    tags=["day28", "lakehouse", "cdc"],
) as dag:
    t_bronze = ShortCircuitOperator(
        task_id="cdc_to_bronze",
        python_callable=run_bronze,
    )
    t_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=make_step_fn("silver"),
    )
    t_contract = PythonOperator(
        task_id="contract_check",
        python_callable=make_step_fn("contract"),
        retries=0,  # Never retry contract violations (HTTP 422)
    )
    t_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=make_step_fn("gold"),
    )
    t_publish = PythonOperator(
        task_id="publish",
        python_callable=make_step_fn("publish"),
    )

    t_bronze >> t_silver >> t_contract >> t_gold >> t_publish
