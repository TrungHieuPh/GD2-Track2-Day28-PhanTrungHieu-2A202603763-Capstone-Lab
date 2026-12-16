"""Lakehouse & RAG Pipeline Service (FastAPI + DuckDB + Delta Lake + OpenLineage + Qdrant)."""

from __future__ import annotations

import datetime
import hashlib
import hmac
import json
import os
import re
import time
import uuid
from pathlib import Path
from typing import Any

import boto3
import duckdb
import httpx
import psycopg
import pyarrow as pa
import yaml
from deltalake import DeltaTable, write_deltalake
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from kafka import KafkaConsumer, TopicPartition
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pydantic import BaseModel

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000").rstrip("/")
MINIO_ACCESS_KEY = os.environ["MINIO_ROOT_USER"]
MINIO_SECRET_KEY = os.environ["MINIO_ROOT_PASSWORD"]
LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "lake")
POSTGRES_DSN = os.environ["INGEST_DATABASE_URL"]
LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000").rstrip("/")
LITELLM_KEYS_FILE = Path(os.environ.get("LITELLM_KEYS_FILE", "/work/litellm-keys.env"))
LITELLM_MASTER_KEY = os.environ.get("LITELLM_MASTER_KEY", "")
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333").rstrip("/")
QDRANT_API_KEY = os.environ["QDRANT_API_KEY"]
CONTRACT_PATH = Path(os.environ.get("CONTRACT_PATH", "/contracts/day28-contract.yaml"))
DOCS_JSON_PATH = Path(os.environ.get("DOCS_JSON_PATH", "/data/documents.json"))

CDC_TOPICS = {
    "vin.crm.accounts": ("accounts", re.compile(r"^C-[0-9]+$")),
    "vin.erp.orders": ("orders", re.compile(r"^O-[0-9]+$")),
    "vin.erp.credit_requests": ("credit_requests", re.compile(r"^R-[0-9]+$")),
}

STORAGE_OPTIONS = {
    "AWS_ACCESS_KEY_ID": MINIO_ACCESS_KEY,
    "AWS_SECRET_ACCESS_KEY": MINIO_SECRET_KEY,
    "AWS_ENDPOINT_URL": MINIO_ENDPOINT,
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}

# ---------------------------------------------------------------------------
# Prometheus Metrics (names fixed by docs/API-SPEC.md)
# ---------------------------------------------------------------------------
STEP_COUNTER = Counter(
    "day28_pipeline_steps_total",
    "Total pipeline step executions",
    ["step", "outcome"],
)
GOLD_VERSION_GAUGE = Gauge(
    "day28_pipeline_gold_version",
    "Latest published Gold table version",
)
PUBLISHED_SECONDS_GAUGE = Gauge(
    "day28_pipeline_published_seconds",
    "Unix timestamp of the latest Gold publication",
)
CDC_DELAY_GAUGE = Gauge(
    "day28_pipeline_cdc_delay_seconds",
    "Latest observed CDC source-to-publish delay in seconds",
)
CONTRACT_FAIL_COUNTER = Counter(
    "day28_pipeline_contract_failures_total",
    "Total data contract or envelope validation failures",
    ["step"],
)

app = FastAPI(title="vin-day28-pipeline", version="1.0.0")


class StepRequest(BaseModel):
    airflow_run_id: str = "manual"


# ---------------------------------------------------------------------------
# Helpers: Auth, S3, Delta, OpenLineage, Embed key
# ---------------------------------------------------------------------------
def require_token(authorization: str | None = Header(default=None)) -> None:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = authorization.split(" ", 1)[1].strip()
    if not hmac.compare_digest(token, PIPELINE_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid pipeline token")


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def s3_put_json(key: str, payload: Any) -> None:
    body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
    s3_client().put_object(
        Bucket=LAKE_BUCKET,
        Key=key,
        Body=body,
        ContentType="application/json",
    )


def s3_get_json(key: str) -> Any | None:
    try:
        obj = s3_client().get_object(Bucket=LAKE_BUCKET, Key=key)
        return json.loads(obj["Body"].read().decode("utf-8"))
    except Exception:
        return None


def delta_uri(rel_path: str) -> str:
    return f"s3://{LAKE_BUCKET}/{rel_path.lstrip('/')}"


def read_delta_arrow(rel_path: str, version: int | None = None) -> tuple[pa.Table | None, int | None]:
    uri = delta_uri(rel_path)
    try:
        dt = DeltaTable(uri, storage_options=STORAGE_OPTIONS, version=version)
        return dt.to_pyarrow_table(), dt.version()
    except Exception:
        return None, None


def write_delta_arrow(rel_path: str, table: pa.Table, mode: str = "overwrite") -> int:
    uri = delta_uri(rel_path)
    write_deltalake(
        uri,
        table,
        mode=mode,
        schema_mode="overwrite" if mode == "overwrite" else "merge",
        storage_options=STORAGE_OPTIONS,
    )
    dt = DeltaTable(uri, storage_options=STORAGE_OPTIONS)
    return dt.version()


def emit_lineage(
    step: str,
    event_type: str,
    run_id: str,
    airflow_run_id: str,
    inputs: list[str],
    outputs: list[tuple[str, int | None]],
    error_message: str | None = None,
) -> None:
    now = datetime.datetime.now(datetime.timezone.utc)
    day = now.strftime("%Y%m%d")
    ts_slug = now.strftime("%H%M%S_%f")
    event = {
        "eventType": event_type,
        "eventTime": now.isoformat(),
        "producer": "https://vin-day28/pipeline",
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json",
        "run": {
            "runId": run_id,
            "facets": {
                "airflow": {"runId": airflow_run_id},
                **({"errorMessage": {"message": error_message}} if error_message else {}),
            },
        },
        "job": {
            "namespace": "vin-day28",
            "name": f"pipeline.{step}",
        },
        "inputs": [{"namespace": "s3://lake", "name": name} for name in inputs],
        "outputs": [
            {
                "namespace": "s3://lake",
                "name": name,
                **(
                    {"outputFacets": {"outputStatistics": {"rowCount": rc}}}
                    if rc is not None
                    else {}
                ),
            }
            for name, rc in outputs
        ],
    }
    key = f"lineage/{day}/{ts_slug}_{step}_{event_type.lower()}.json"
    s3_put_json(key, event)


def get_pipeline_litellm_key() -> str:
    if LITELLM_KEYS_FILE.exists():
        for raw in LITELLM_KEYS_FILE.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if line.startswith("LITELLM_PIPELINE_KEY="):
                val = line.split("=", 1)[1].strip()
                if val:
                    return val
    return LITELLM_MASTER_KEY


def load_contract_checks(group: str) -> list[dict[str, str]]:
    doc = yaml.safe_load(CONTRACT_PATH.read_text(encoding="utf-8"))
    return doc["datasets"][group]["checks"]


def refresh_manifest_metrics() -> None:
    manifest = s3_get_json("manifests/latest.json")
    if isinstance(manifest, dict):
        if "gold_version" in manifest:
            GOLD_VERSION_GAUGE.set(float(manifest["gold_version"]))
        if "published_epoch" in manifest:
            PUBLISHED_SECONDS_GAUGE.set(float(manifest["published_epoch"]))
        if "cdc_delay_seconds" in manifest:
            CDC_DELAY_GAUGE.set(float(manifest["cdc_delay_seconds"]))


@app.on_event("startup")
def on_startup() -> None:
    refresh_manifest_metrics()


# ---------------------------------------------------------------------------
# Health & Metrics
# ---------------------------------------------------------------------------
@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


# ---------------------------------------------------------------------------
# CDC Pipeline Steps: bronze -> silver -> contract -> gold -> publish
# ---------------------------------------------------------------------------
@app.post("/steps/bronze", dependencies=[Depends(require_token)])
def step_bronze(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid4())
    emit_lineage("bronze", "START", run_id, req.airflow_run_id, list(CDC_TOPICS), [("bronze/cdc", None)])
    try:
        # Source of truth for processed offsets = max(offset_id) per topic in bronze/cdc
        last_offsets: dict[str, int] = {}
        existing_tbl, _ = read_delta_arrow("bronze/cdc")
        if existing_tbl is not None and existing_tbl.num_rows > 0:
            con = duckdb.connect()
            con.register("b_cdc", existing_tbl)
            for topic, max_off in con.execute(
                "SELECT topic, MAX(offset_id) FROM b_cdc GROUP BY topic"
            ).fetchall():
                last_offsets[str(topic)] = int(max_off)

        consumer = KafkaConsumer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            enable_auto_commit=False,
            consumer_timeout_ms=1500,
            max_poll_records=500,
        )
        rows: list[dict[str, Any]] = []
        quarantined: list[dict[str, Any]] = []
        now_ms = int(time.time() * 1000)

        try:
            existing_topics = consumer.topics()
            for topic, (_, id_re) in CDC_TOPICS.items():
                if topic not in existing_topics:
                    continue
                partitions = consumer.partitions_for_topic(topic) or {0}
                for p in sorted(partitions):
                    tp = TopicPartition(topic, p)
                    consumer.assign([tp])
                    end_off = consumer.end_offsets([tp]).get(tp, 0)
                    start_off = last_offsets.get(topic, -1) + 1
                    if start_off >= end_off:
                        continue
                    consumer.seek(tp, start_off)
                    fetched = 0
                    max_batch = 5000
                    while fetched < max_batch:
                        polled = consumer.poll(timeout_ms=1000, max_records=500)
                        msgs = polled.get(tp, [])
                        if not msgs:
                            break
                        for m in msgs:
                            fetched += 1
                            key_obj = None
                            if m.key is not None:
                                try:
                                    key_obj = json.loads(m.key.decode("utf-8"))
                                except Exception:
                                    key_obj = None
                            key_id = str(key_obj.get("id", "")) if isinstance(key_obj, dict) else ""

                            if not key_id or not id_re.match(key_id):
                                quarantined.append(
                                    {
                                        "topic": topic,
                                        "offset_id": m.offset,
                                        "reason": f"invalid key_id: {key_id!r}",
                                    }
                                )
                                CONTRACT_FAIL_COUNTER.labels(step="bronze").inc()
                                continue

                            # Tombstone event emitted by Debezium after delete
                            if m.value is None:
                                rows.append(
                                    {
                                        "topic": topic,
                                        "offset_id": int(m.offset),
                                        "key_id": key_id,
                                        "op": "tombstone",
                                        "after_json": "",
                                        "source_ms": int(m.timestamp or now_ms),
                                    }
                                )
                                continue

                            try:
                                val_obj = json.loads(m.value.decode("utf-8"))
                            except Exception:
                                quarantined.append(
                                    {
                                        "topic": topic,
                                        "offset_id": m.offset,
                                        "key_id": key_id,
                                        "reason": "malformed json value",
                                    }
                                )
                                CONTRACT_FAIL_COUNTER.labels(step="bronze").inc()
                                continue

                            op = str(val_obj.get("op", ""))
                            if op not in ("c", "r", "u", "d"):
                                quarantined.append(
                                    {
                                        "topic": topic,
                                        "offset_id": m.offset,
                                        "key_id": key_id,
                                        "reason": f"invalid op: {op!r}",
                                    }
                                )
                                CONTRACT_FAIL_COUNTER.labels(step="bronze").inc()
                                continue

                            after = val_obj.get("after")
                            source_ms = int(
                                (val_obj.get("source") or {}).get("ts_ms")
                                or val_obj.get("ts_ms")
                                or m.timestamp
                                or now_ms
                            )
                            rows.append(
                                {
                                    "topic": topic,
                                    "offset_id": int(m.offset),
                                    "key_id": key_id,
                                    "op": op,
                                    "after_json": json.dumps(after, ensure_ascii=False) if after is not None else "",
                                    "source_ms": source_ms,
                                }
                            )
                        if msgs[-1].offset + 1 >= end_off:
                            break
        finally:
            consumer.close()

        if quarantined:
            ts_slug = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            s3_put_json(f"quarantine/{ts_slug}_bronze_envelope.json", {"run_id": run_id, "items": quarantined})

        if not rows:
            STEP_COUNTER.labels(step="bronze", outcome="ok").inc()
            emit_lineage("bronze", "COMPLETE", run_id, req.airflow_run_id, list(CDC_TOPICS), [("bronze/cdc", 0)])
            return {"changed": False, "rows": 0, "quarantined": len(quarantined)}

        schema = pa.schema(
            [
                ("topic", pa.string()),
                ("offset_id", pa.int64()),
                ("key_id", pa.string()),
                ("op", pa.string()),
                ("after_json", pa.string()),
                ("source_ms", pa.int64()),
            ]
        )
        arrow_tbl = pa.Table.from_pylist(rows, schema=schema)
        version = write_delta_arrow("bronze/cdc", arrow_tbl, mode="append")
        STEP_COUNTER.labels(step="bronze", outcome="ok").inc()
        emit_lineage("bronze", "COMPLETE", run_id, req.airflow_run_id, list(CDC_TOPICS), [("bronze/cdc", len(rows))])
        return {"changed": True, "rows": len(rows), "version": version, "quarantined": len(quarantined)}
    except Exception as exc:
        STEP_COUNTER.labels(step="bronze", outcome="error").inc()
        emit_lineage("bronze", "FAIL", run_id, req.airflow_run_id, list(CDC_TOPICS), [], str(exc))
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/silver", dependencies=[Depends(require_token)])
def step_silver(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid4())
    outputs_meta = ["silver/accounts", "silver/orders", "silver/credit_requests"]
    emit_lineage("silver", "START", run_id, req.airflow_run_id, ["bronze/cdc"], [(o, None) for o in outputs_meta])
    try:
        bronze_tbl, _ = read_delta_arrow("bronze/cdc")
        if bronze_tbl is None or bronze_tbl.num_rows == 0:
            raise HTTPException(status_code=400, detail="bronze/cdc is empty")

        con = duckdb.connect()
        con.register("bronze_cdc", bronze_tbl)

        def latest_records(topic: str) -> list[dict[str, Any]]:
            q = """
                WITH ranked AS (
                    SELECT key_id, op, after_json, offset_id,
                           ROW_NUMBER() OVER (PARTITION BY key_id ORDER BY offset_id DESC) AS rn
                    FROM bronze_cdc
                    WHERE topic = ? AND op <> 'tombstone'
                )
                SELECT after_json
                FROM ranked
                WHERE rn = 1 AND op <> 'd' AND after_json <> ''
            """
            recs: list[dict[str, Any]] = []
            for (after_str,) in con.execute(q, [topic]).fetchall():
                recs.append(json.loads(after_str))
            return recs

        acc_recs = latest_records("vin.crm.accounts")
        acc_schema = pa.schema(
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
        acc_rows = [
            {
                "id": str(r["id"]),
                "display_name": str(r["display_name"]),
                "region": str(r["region"]),
                "segment": str(r["segment"]),
                "status": str(r["status"]),
                "credit_vnd": int(r["credit_vnd"]),
                "updated_at": str(r.get("updated_at", "")),
            }
            for r in acc_recs
        ]
        write_delta_arrow("silver/accounts", pa.Table.from_pylist(acc_rows, schema=acc_schema), mode="overwrite")

        ord_recs = latest_records("vin.erp.orders")
        ord_schema = pa.schema(
            [
                ("id", pa.string()),
                ("account_id", pa.string()),
                ("amount_vnd", pa.int64()),
                ("status", pa.string()),
                ("updated_at", pa.string()),
            ]
        )
        ord_rows = [
            {
                "id": str(r["id"]),
                "account_id": str(r["account_id"]),
                "amount_vnd": int(r["amount_vnd"]),
                "status": str(r["status"]),
                "updated_at": str(r.get("updated_at", "")),
            }
            for r in ord_recs
        ]
        write_delta_arrow("silver/orders", pa.Table.from_pylist(ord_rows, schema=ord_schema), mode="overwrite")

        req_recs = latest_records("vin.erp.credit_requests")
        req_schema = pa.schema(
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
        req_rows = [
            {
                "id": str(r["id"]),
                "account_id": str(r["account_id"]),
                "requested_vnd": int(r["requested_vnd"]),
                "reason": str(r["reason"]),
                "status": str(r["status"]),
                "idempotency_key": str(r["idempotency_key"]),
                "updated_at": str(r.get("updated_at", "")),
            }
            for r in req_recs
        ]
        write_delta_arrow("silver/credit_requests", pa.Table.from_pylist(req_rows, schema=req_schema), mode="overwrite")

        counts = {
            "accounts": len(acc_rows),
            "orders": len(ord_rows),
            "credit_requests": len(req_rows),
        }
        STEP_COUNTER.labels(step="silver", outcome="ok").inc()
        emit_lineage(
            "silver",
            "COMPLETE",
            run_id,
            req.airflow_run_id,
            ["bronze/cdc"],
            [
                ("silver/accounts", len(acc_rows)),
                ("silver/orders", len(ord_rows)),
                ("silver/credit_requests", len(req_rows)),
            ],
        )
        return {"changed": True, "counts": counts}
    except HTTPException:
        STEP_COUNTER.labels(step="silver", outcome="error").inc()
        raise
    except Exception as exc:
        STEP_COUNTER.labels(step="silver", outcome="error").inc()
        emit_lineage("silver", "FAIL", run_id, req.airflow_run_id, ["bronze/cdc"], [], str(exc))
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/contract", dependencies=[Depends(require_token)])
def step_contract(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid4())
    inputs = ["silver/accounts", "silver/orders", "silver/credit_requests"]
    emit_lineage("contract", "START", run_id, req.airflow_run_id, inputs, [])
    try:
        acc_tbl, _ = read_delta_arrow("silver/accounts")
        ord_tbl, _ = read_delta_arrow("silver/orders")
        req_tbl, _ = read_delta_arrow("silver/credit_requests")
        if acc_tbl is None or ord_tbl is None or req_tbl is None:
            raise HTTPException(status_code=400, detail="Silver tables missing")

        con = duckdb.connect()
        con.register("silver_accounts", acc_tbl)
        con.register("silver_orders", ord_tbl)
        con.register("silver_credit_requests", req_tbl)

        checks = load_contract_checks("cdc")
        results: list[dict[str, Any]] = []
        failed: list[dict[str, Any]] = []

        for chk in checks:
            n = int(con.execute(chk["sql"]).fetchone()[0])
            entry = {
                "name": chk["name"],
                "description": chk["description"],
                "violations": n,
                "passed": n == 0,
            }
            results.append(entry)
            if n > 0:
                failed.append(entry)

        ts_slug = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        report = {
            "run_id": run_id,
            "airflow_run_id": req.airflow_run_id,
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "ok": len(failed) == 0,
            "total_checks": len(checks),
            "failed_count": len(failed),
            "results": results,
        }
        s3_put_json(f"contracts/{ts_slug}_{run_id}.json", report)

        if failed:
            # Capture offending account cap violations (or generic details) in quarantine
            cap_bad = con.execute(
                """
                SELECT id, display_name, segment, credit_vnd
                FROM silver_accounts
                WHERE (segment = 'sme' AND credit_vnd > 400000000)
                   OR (segment = 'mid' AND credit_vnd > 2000000000)
                   OR (segment = 'enterprise' AND credit_vnd > 10000000000)
                """
            ).fetchall()
            quarantine_doc = {
                "run_id": run_id,
                "airflow_run_id": req.airflow_run_id,
                "timestamp": report["timestamp"],
                "failed_checks": failed,
                "cap_violating_accounts": [
                    {"id": r[0], "display_name": r[1], "segment": r[2], "credit_vnd": r[3]}
                    for r in cap_bad
                ],
            }
            q_key = f"quarantine/{ts_slug}_{run_id}_contract.json"
            s3_put_json(q_key, quarantine_doc)
            CONTRACT_FAIL_COUNTER.labels(step="contract").inc()
            STEP_COUNTER.labels(step="contract", outcome="failed").inc()
            emit_lineage(
                "contract",
                "FAIL",
                run_id,
                req.airflow_run_id,
                inputs,
                [(q_key, len(failed))],
                f"Contract failed: {[f['name'] for f in failed]}",
            )
            raise HTTPException(
                status_code=422,
                detail={
                    "message": "Silver data contract check failed; Gold publication blocked",
                    "failed": failed,
                    "quarantine_key": q_key,
                },
            )

        STEP_COUNTER.labels(step="contract", outcome="ok").inc()
        emit_lineage("contract", "COMPLETE", run_id, req.airflow_run_id, inputs, [("contracts", len(checks))])
        return {"ok": True, "changed": True, "checks": len(checks)}
    except HTTPException:
        raise
    except Exception as exc:
        STEP_COUNTER.labels(step="contract", outcome="error").inc()
        emit_lineage("contract", "FAIL", run_id, req.airflow_run_id, inputs, [], str(exc))
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/gold", dependencies=[Depends(require_token)])
def step_gold(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid4())
    inputs = ["silver/accounts", "silver/orders", "silver/credit_requests"]
    emit_lineage(
        "gold",
        "START",
        run_id,
        req.airflow_run_id,
        inputs,
        [("gold/account_facts", None), ("gold/region_summary", None)],
    )
    try:
        acc_tbl, _ = read_delta_arrow("silver/accounts")
        ord_tbl, _ = read_delta_arrow("silver/orders")
        req_tbl, _ = read_delta_arrow("silver/credit_requests")
        if acc_tbl is None or ord_tbl is None or req_tbl is None:
            raise HTTPException(status_code=400, detail="Silver tables missing")

        con = duckdb.connect()
        con.register("silver_accounts", acc_tbl)
        con.register("silver_orders", ord_tbl)
        con.register("silver_credit_requests", req_tbl)

        facts_arrow = con.execute(
            """
            WITH ord_agg AS (
                SELECT
                    account_id,
                    CAST(COUNT(*) FILTER (WHERE status IN ('confirmed', 'paid')) AS INTEGER) AS confirmed_orders_count,
                    CAST(COALESCE(SUM(amount_vnd) FILTER (WHERE status IN ('confirmed', 'paid')), 0) AS BIGINT) AS confirmed_total_vnd
                FROM silver_orders
                GROUP BY account_id
            ),
            req_agg AS (
                SELECT
                    account_id,
                    CAST(COUNT(*) FILTER (WHERE status = 'submitted') AS INTEGER) AS open_credit_requests_count
                FROM silver_credit_requests
                GROUP BY account_id
            )
            SELECT
                a.id AS account_id,
                a.display_name,
                a.region,
                a.segment,
                a.status,
                CAST(a.credit_vnd AS BIGINT) AS credit_vnd,
                COALESCE(o.confirmed_orders_count, 0) AS confirmed_orders_count,
                COALESCE(o.confirmed_total_vnd, 0) AS confirmed_total_vnd,
                COALESCE(r.open_credit_requests_count, 0) AS open_credit_requests_count
            FROM silver_accounts a
            LEFT JOIN ord_agg o ON a.id = o.account_id
            LEFT JOIN req_agg r ON a.id = r.account_id
            ORDER BY a.id
            """
        ).fetch_arrow_table()

        con.register("gold_facts", facts_arrow)
        region_arrow = con.execute(
            """
            SELECT
                region,
                CAST(COUNT(*) AS INTEGER) AS accounts_count,
                CAST(SUM(credit_vnd) AS BIGINT) AS total_credit_vnd,
                CAST(SUM(confirmed_orders_count) AS INTEGER) AS confirmed_orders_count,
                CAST(SUM(confirmed_total_vnd) AS BIGINT) AS confirmed_total_vnd,
                CAST(SUM(open_credit_requests_count) AS INTEGER) AS open_credit_requests_count
            FROM gold_facts
            GROUP BY region
            ORDER BY region
            """
        ).fetch_arrow_table()

        gold_version = write_delta_arrow("gold/account_facts", facts_arrow, mode="overwrite")
        region_version = write_delta_arrow("gold/region_summary", region_arrow, mode="overwrite")

        STEP_COUNTER.labels(step="gold", outcome="ok").inc()
        emit_lineage(
            "gold",
            "COMPLETE",
            run_id,
            req.airflow_run_id,
            inputs,
            [
                ("gold/account_facts", facts_arrow.num_rows),
                ("gold/region_summary", region_arrow.num_rows),
            ],
        )
        return {
            "changed": True,
            "gold_version": gold_version,
            "region_summary_version": region_version,
            "account_facts_rows": facts_arrow.num_rows,
            "region_summary_rows": region_arrow.num_rows,
        }
    except Exception as exc:
        STEP_COUNTER.labels(step="gold", outcome="error").inc()
        emit_lineage("gold", "FAIL", run_id, req.airflow_run_id, inputs, [], str(exc))
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/publish", dependencies=[Depends(require_token)])
def step_publish(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid4())
    inputs = ["gold/account_facts", "gold/region_summary"]
    emit_lineage("publish", "START", run_id, req.airflow_run_id, inputs, [("serving.account_features", None)])
    try:
        facts_tbl, gold_version = read_delta_arrow("gold/account_facts")
        _, region_version = read_delta_arrow("gold/region_summary")
        if facts_tbl is None or gold_version is None:
            raise HTTPException(status_code=400, detail="gold/account_facts missing")

        # Compute CDC delay from latest bronze source_ms
        cdc_delay = 0.0
        bronze_tbl, _ = read_delta_arrow("bronze/cdc")
        if bronze_tbl is not None and bronze_tbl.num_rows > 0:
            con = duckdb.connect()
            con.register("b", bronze_tbl)
            max_src = con.execute("SELECT MAX(source_ms) FROM b").fetchone()[0]
            if max_src:
                cdc_delay = max(0.0, time.time() - (float(max_src) / 1000.0))

        now_dt = datetime.datetime.now(datetime.timezone.utc)
        now_epoch = time.time()
        rows = facts_tbl.to_pylist()

        # Single Postgres transaction replacing serving.account_features atomically
        with psycopg.connect(POSTGRES_DSN, autocommit=False) as pg:
            with pg.cursor() as cur:
                cur.execute("DELETE FROM serving.account_features")
                cur.executemany(
                    """
                    INSERT INTO serving.account_features (
                        account_id, display_name, region, segment, status,
                        credit_vnd, confirmed_orders_count, confirmed_total_vnd,
                        open_credit_requests_count, gold_version, published_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    [
                        (
                            r["account_id"],
                            r["display_name"],
                            r["region"],
                            r["segment"],
                            r["status"],
                            int(r["credit_vnd"]),
                            int(r["confirmed_orders_count"]),
                            int(r["confirmed_total_vnd"]),
                            int(r["open_credit_requests_count"]),
                            int(gold_version),
                            now_dt,
                        )
                        for r in rows
                    ],
                )
            pg.commit()

        manifest = {
            "gold_version": int(gold_version),
            "region_summary_version": int(region_version or 0),
            "published_at": now_dt.isoformat(),
            "published_epoch": now_epoch,
            "cdc_delay_seconds": round(cdc_delay, 3),
            "account_facts_rows": len(rows),
        }
        s3_put_json("manifests/latest.json", manifest)

        GOLD_VERSION_GAUGE.set(float(gold_version))
        PUBLISHED_SECONDS_GAUGE.set(now_epoch)
        CDC_DELAY_GAUGE.set(cdc_delay)
        STEP_COUNTER.labels(step="publish", outcome="ok").inc()
        emit_lineage(
            "publish",
            "COMPLETE",
            run_id,
            req.airflow_run_id,
            inputs,
            [("serving.account_features", len(rows)), ("manifests/latest.json", 1)],
        )
        return {"changed": True, **manifest}
    except Exception as exc:
        STEP_COUNTER.labels(step="publish", outcome="error").inc()
        emit_lineage("publish", "FAIL", run_id, req.airflow_run_id, inputs, [], str(exc))
        raise HTTPException(status_code=500, detail=str(exc)) from exc


# ---------------------------------------------------------------------------
# Document Pipeline Steps: docs_bronze -> docs_silver -> docs_contract -> docs_embed
# ---------------------------------------------------------------------------
@app.post("/steps/docs_bronze", dependencies=[Depends(require_token)])
def step_docs_bronze(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid4())
    emit_lineage("docs_bronze", "START", run_id, req.airflow_run_id, ["documents.json"], [("bronze/documents", None)])
    try:
        if not DOCS_JSON_PATH.exists():
            raise HTTPException(status_code=400, detail=f"{DOCS_JSON_PATH} not found")
        raw_docs = json.loads(DOCS_JSON_PATH.read_text(encoding="utf-8"))

        seen_revs: set[tuple[str, str]] = set()
        existing_tbl, _ = read_delta_arrow("bronze/documents")
        if existing_tbl is not None and existing_tbl.num_rows > 0:
            for r in existing_tbl.to_pylist():
                seen_revs.add((str(r["id"]), str(r["revision"])))

        ingested_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
        new_rows: list[dict[str, Any]] = []
        for d in raw_docs:
            canonical = json.dumps(d, sort_keys=True, ensure_ascii=False)
            rev = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            doc_id = str(d.get("id", ""))
            if (doc_id, rev) in seen_revs:
                continue
            new_rows.append(
                {
                    "id": doc_id,
                    "title": str(d.get("title", "")),
                    "category": str(d.get("category", "")),
                    "min_role": str(d.get("min_role", "")),
                    "content": str(d.get("content", "")),
                    "revision": rev,
                    "ingested_at": ingested_at,
                }
            )

        if not new_rows:
            STEP_COUNTER.labels(step="docs_bronze", outcome="ok").inc()
            emit_lineage("docs_bronze", "COMPLETE", run_id, req.airflow_run_id, ["documents.json"], [("bronze/documents", 0)])
            return {"changed": False, "rows": 0}

        schema = pa.schema(
            [
                ("id", pa.string()),
                ("title", pa.string()),
                ("category", pa.string()),
                ("min_role", pa.string()),
                ("content", pa.string()),
                ("revision", pa.string()),
                ("ingested_at", pa.string()),
            ]
        )
        write_delta_arrow("bronze/documents", pa.Table.from_pylist(new_rows, schema=schema), mode="append")
        STEP_COUNTER.labels(step="docs_bronze", outcome="ok").inc()
        emit_lineage("docs_bronze", "COMPLETE", run_id, req.airflow_run_id, ["documents.json"], [("bronze/documents", len(new_rows))])
        return {"changed": True, "rows": len(new_rows)}
    except Exception as exc:
        STEP_COUNTER.labels(step="docs_bronze", outcome="error").inc()
        emit_lineage("docs_bronze", "FAIL", run_id, req.airflow_run_id, ["documents.json"], [], str(exc))
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/docs_silver", dependencies=[Depends(require_token)])
def step_docs_silver(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid4())
    emit_lineage("docs_silver", "START", run_id, req.airflow_run_id, ["bronze/documents"], [("silver/documents", None)])
    try:
        bronze_tbl, _ = read_delta_arrow("bronze/documents")
        if bronze_tbl is None or bronze_tbl.num_rows == 0:
            raise HTTPException(status_code=400, detail="bronze/documents is empty")

        # Keep latest revision per doc_id that is currently present in documents.json
        active_ids = {str(d.get("id", "")) for d in json.loads(DOCS_JSON_PATH.read_text(encoding="utf-8"))}
        con = duckdb.connect()
        con.register("b_docs", bronze_tbl)
        silver_arrow = con.execute(
            """
            WITH ranked AS (
                SELECT id, title, category, min_role, content, revision, ingested_at,
                       ROW_NUMBER() OVER (PARTITION BY id ORDER BY ingested_at DESC) AS rn
                FROM b_docs
            )
            SELECT id, title, category, min_role, content, revision, ingested_at
            FROM ranked
            WHERE rn = 1
            ORDER BY id
            """
        ).fetch_arrow_table()

        filtered_rows = [r for r in silver_arrow.to_pylist() if r["id"] in active_ids]
        silver_tbl = pa.Table.from_pylist(filtered_rows, schema=silver_arrow.schema)
        write_delta_arrow("silver/documents", silver_tbl, mode="overwrite")
        STEP_COUNTER.labels(step="docs_silver", outcome="ok").inc()
        emit_lineage("docs_silver", "COMPLETE", run_id, req.airflow_run_id, ["bronze/documents"], [("silver/documents", silver_tbl.num_rows)])
        return {"changed": True, "rows": silver_tbl.num_rows}
    except Exception as exc:
        STEP_COUNTER.labels(step="docs_silver", outcome="error").inc()
        emit_lineage("docs_silver", "FAIL", run_id, req.airflow_run_id, ["bronze/documents"], [], str(exc))
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/docs_contract", dependencies=[Depends(require_token)])
def step_docs_contract(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid4())
    emit_lineage("docs_contract", "START", run_id, req.airflow_run_id, ["silver/documents"], [])
    try:
        docs_tbl, _ = read_delta_arrow("silver/documents")
        if docs_tbl is None:
            raise HTTPException(status_code=400, detail="silver/documents missing")

        con = duckdb.connect()
        con.register("silver_documents", docs_tbl)
        checks = load_contract_checks("documents")
        failed: list[dict[str, Any]] = []
        for chk in checks:
            n = int(con.execute(chk["sql"]).fetchone()[0])
            if n > 0:
                failed.append({"name": chk["name"], "description": chk["description"], "violations": n})

        if failed:
            CONTRACT_FAIL_COUNTER.labels(step="docs_contract").inc()
            STEP_COUNTER.labels(step="docs_contract", outcome="failed").inc()
            emit_lineage("docs_contract", "FAIL", run_id, req.airflow_run_id, ["silver/documents"], [], str(failed))
            raise HTTPException(status_code=422, detail={"message": "Docs contract failed", "failed": failed})

        STEP_COUNTER.labels(step="docs_contract", outcome="ok").inc()
        emit_lineage("docs_contract", "COMPLETE", run_id, req.airflow_run_id, ["silver/documents"], [("contracts/docs", len(checks))])
        return {"ok": True, "changed": True, "checks": len(checks)}
    except HTTPException:
        raise
    except Exception as exc:
        STEP_COUNTER.labels(step="docs_contract", outcome="error").inc()
        emit_lineage("docs_contract", "FAIL", run_id, req.airflow_run_id, ["silver/documents"], [], str(exc))
        raise HTTPException(status_code=500, detail=str(exc)) from exc


def doc_point_id(doc_id: str) -> int:
    return int(hashlib.sha256(doc_id.encode("utf-8")).hexdigest()[:15], 16)


@app.post("/steps/docs_embed", dependencies=[Depends(require_token)])
def step_docs_embed(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid4())
    emit_lineage("docs_embed", "START", run_id, req.airflow_run_id, ["silver/documents"], [("qdrant:docs", None)])
    try:
        docs_tbl, _ = read_delta_arrow("silver/documents")
        if docs_tbl is None or docs_tbl.num_rows == 0:
            raise HTTPException(status_code=400, detail="silver/documents is empty")
        docs = docs_tbl.to_pylist()

        q_headers = {"api-key": QDRANT_API_KEY, "Content-Type": "application/json"}
        l_headers = {"Authorization": f"Bearer {get_pipeline_litellm_key()}", "Content-Type": "application/json"}

        with httpx.Client(timeout=60.0) as client:
            # 1. Ensure collection `docs` exists (384 dims, Cosine)
            r = client.get(f"{QDRANT_URL}/collections/docs", headers=q_headers)
            if r.status_code == 404:
                cr = client.put(
                    f"{QDRANT_URL}/collections/docs",
                    headers=q_headers,
                    json={"vectors": {"size": 384, "distance": "Cosine"}},
                )
                cr.raise_for_status()
            else:
                r.raise_for_status()

            # Ensure payload indexes on doc_id, category, min_role
            for field in ("doc_id", "category", "min_role"):
                ir = client.put(
                    f"{QDRANT_URL}/collections/docs/index?wait=true",
                    headers=q_headers,
                    json={"field_name": field, "field_schema": "keyword"},
                )
                ir.raise_for_status()

            # 2. Embed in batches of 16 via LiteLLM alias `embed`
            points: list[dict[str, Any]] = []
            valid_point_ids: set[int] = set()
            batch_size = 16
            for i in range(0, len(docs), batch_size):
                batch = docs[i : i + batch_size]
                texts = [f"{d['title']}\n\n{d['content']}" for d in batch]
                er = client.post(
                    f"{LITELLM_URL}/v1/embeddings",
                    headers=l_headers,
                    json={"model": "embed", "input": texts},
                )
                er.raise_for_status()
                data = er.json()["data"]
                if len(data) != len(batch):
                    raise RuntimeError(f"Embedding count mismatch: {len(data)} != {len(batch)}")
                for doc, item in zip(batch, data):
                    vec = item["embedding"]
                    if len(vec) != 384:
                        raise RuntimeError(f"Unexpected embedding dim {len(vec)} != 384")
                    pid = doc_point_id(doc["id"])
                    valid_point_ids.add(pid)
                    points.append(
                        {
                            "id": pid,
                            "vector": vec,
                            "payload": {
                                "doc_id": doc["id"],
                                "id": doc["id"],
                                "title": doc["title"],
                                "category": doc["category"],
                                "min_role": doc["min_role"],
                                "content": doc["content"],
                                "revision": doc["revision"],
                            },
                        }
                    )

            # 3. Upsert points into Qdrant
            ur = client.put(
                f"{QDRANT_URL}/collections/docs/points?wait=true",
                headers=q_headers,
                json={"points": points},
            )
            ur.raise_for_status()

            # 4. Delete stale points no longer in Silver
            sr = client.post(
                f"{QDRANT_URL}/collections/docs/points/scroll",
                headers=q_headers,
                json={"limit": 1000, "with_payload": False, "with_vector": False},
            )
            sr.raise_for_status()
            existing_ids = {p["id"] for p in sr.json().get("result", {}).get("points", [])}
            stale_ids = sorted(existing_ids - valid_point_ids)
            if stale_ids:
                dr = client.post(
                    f"{QDRANT_URL}/collections/docs/points/delete?wait=true",
                    headers=q_headers,
                    json={"points": stale_ids},
                )
                dr.raise_for_status()

        STEP_COUNTER.labels(step="docs_embed", outcome="ok").inc()
        emit_lineage("docs_embed", "COMPLETE", run_id, req.airflow_run_id, ["silver/documents"], [("qdrant:docs", len(points))])
        return {"changed": True, "upserted": len(points), "deleted": len(stale_ids)}
    except Exception as exc:
        STEP_COUNTER.labels(step="docs_embed", outcome="error").inc()
        emit_lineage("docs_embed", "FAIL", run_id, req.airflow_run_id, ["silver/documents"], [], str(exc))
        raise HTTPException(status_code=500, detail=str(exc)) from exc


# ---------------------------------------------------------------------------
# Read Endpoints (docs/API-SPEC.md)
# ---------------------------------------------------------------------------
@app.get("/publication", dependencies=[Depends(require_token)])
def get_publication() -> dict[str, Any]:
    manifest = s3_get_json("manifests/latest.json")
    if not manifest:
        raise HTTPException(status_code=404, detail="No Gold publication yet")
    return manifest


@app.get("/facts/{account_id}", dependencies=[Depends(require_token)])
def get_facts(account_id: str) -> dict[str, Any]:
    manifest = s3_get_json("manifests/latest.json")
    if not manifest:
        raise HTTPException(status_code=404, detail="No Gold publication yet")
    gold_ver = int(manifest["gold_version"])
    tbl, _ = read_delta_arrow("gold/account_facts", version=gold_ver)
    if tbl is None:
        raise HTTPException(status_code=404, detail="Gold table unavailable")
    con = duckdb.connect()
    con.register("gf", tbl)
    cur = con.execute("SELECT * FROM gf WHERE account_id = ?", [account_id])
    row = cur.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail=f"Account {account_id} not found in published Gold")
    cols = [d[0] for d in cur.description]
    result = dict(zip(cols, row))
    result["gold_version"] = gold_ver
    result["published_at"] = manifest.get("published_at")
    return result


@app.get("/gold/region_summary", dependencies=[Depends(require_token)])
def get_region_summary() -> dict[str, Any]:
    manifest = s3_get_json("manifests/latest.json")
    if not manifest:
        raise HTTPException(status_code=404, detail="No Gold publication yet")
    reg_ver = int(manifest.get("region_summary_version", 0))
    tbl, _ = read_delta_arrow("gold/region_summary", version=reg_ver)
    if tbl is None:
        tbl, _ = read_delta_arrow("gold/region_summary")
    if tbl is None:
        raise HTTPException(status_code=404, detail="Gold region_summary unavailable")
    return {
        "gold_version": int(manifest["gold_version"]),
        "published_at": manifest.get("published_at"),
        "rows": tbl.to_pylist(),
    }


@app.get("/tables", dependencies=[Depends(require_token)])
def get_tables() -> dict[str, Any]:
    table_names = [
        "bronze/cdc",
        "silver/accounts",
        "silver/orders",
        "silver/credit_requests",
        "gold/account_facts",
        "gold/region_summary",
        "bronze/documents",
        "silver/documents",
    ]
    out: dict[str, Any] = {}
    for name in table_names:
        tbl, ver = read_delta_arrow(name)
        out[name] = {
            "exists": tbl is not None,
            "version": ver,
            "rows": tbl.num_rows if tbl is not None else 0,
        }
    return {"tables": out, "publication": s3_get_json("manifests/latest.json")}


@app.get("/lineage/events", dependencies=[Depends(require_token)])
def get_lineage_events(limit: int = 20) -> dict[str, Any]:
    limit = max(1, min(limit, 100))
    cli = s3_client()
    keys: list[str] = []
    paginator = cli.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=LAKE_BUCKET, Prefix="lineage/"):
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])
    keys.sort(reverse=True)
    events = []
    for k in keys[:limit]:
        ev = s3_get_json(k)
        if ev is not None:
            events.append(ev)
    return {
        "count": len(events),
        "publication": s3_get_json("manifests/latest.json"),
        "events": events,
    }
