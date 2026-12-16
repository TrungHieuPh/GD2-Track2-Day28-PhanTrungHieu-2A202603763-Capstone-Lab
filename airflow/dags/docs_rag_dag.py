"""Airflow DAG 2: Policy JSON -> Bronze -> Silver -> Contract -> Embed -> Qdrant (every 10 min)."""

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
        with urllib.request.urlopen(req, timeout=180) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        if e.code == 422:
            raise AirflowFailException(f"Step '{step}' contract violation (HTTP 422): {raw}")
        raise RuntimeError(f"Step '{step}' failed with HTTP {e.code}: {raw}") from e


def run_docs_bronze(**context) -> bool:
    resp = call_step("docs_bronze", context["run_id"])
    print(f"[dag] docs_bronze response: {resp}")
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
    dag_id="docs_rag_pipeline",
    description="Policy JSON -> Delta Bronze/Silver -> Contract -> LiteLLM Embed -> Qdrant",
    start_date=datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "vin-day28",
        "retries": 2,
        "retry_delay": datetime.timedelta(seconds=15),
    },
    tags=["day28", "docs", "qdrant"],
) as dag:
    t_bronze = ShortCircuitOperator(
        task_id="docs_bronze",
        python_callable=run_docs_bronze,
    )
    t_silver = PythonOperator(
        task_id="docs_silver",
        python_callable=make_step_fn("docs_silver"),
    )
    t_contract = PythonOperator(
        task_id="docs_contract",
        python_callable=make_step_fn("docs_contract"),
        retries=0,
    )
    t_embed = PythonOperator(
        task_id="docs_embed",
        python_callable=make_step_fn("docs_embed"),
    )

    t_bronze >> t_silver >> t_contract >> t_embed
