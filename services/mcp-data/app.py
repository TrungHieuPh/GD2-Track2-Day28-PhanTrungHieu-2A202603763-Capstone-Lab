"""MCP Data Server (port 28112): describe_dataset, read_crm, read_erp, query_gold, get_lineage."""

from __future__ import annotations

import os
import re
from typing import Any

import httpx
import psycopg
from psycopg.rows import dict_row

from mcp_server import ToolDef, create_mcp_app

APP_DATABASE_URL = os.environ["APP_DATABASE_URL"]
PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000").rstrip("/")
PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]

ACCOUNT_ID_RE = re.compile(r"^C-[0-9]+$")


def _pg_query(sql: str, params: list[Any]) -> list[dict[str, Any]]:
    with psycopg.connect(APP_DATABASE_URL, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]


def _pipeline_get(path: str) -> dict[str, Any]:
    with httpx.Client(timeout=20.0) as client:
        resp = client.get(
            f"{PIPELINE_URL}{path}",
            headers={"Authorization": f"Bearer {PIPELINE_TOKEN}"},
        )
        if resp.status_code == 404:
            raise ValueError(f"Not found in pipeline: {path}")
        resp.raise_for_status()
        return resp.json()


def describe_dataset(args: dict[str, Any], claims: dict[str, Any]) -> dict[str, Any]:
    name = (args.get("name") or "").strip().lower()
    catalog = {
        "crm.accounts": {
            "description": "Bảng khách hàng B2B trong Postgres CRM.",
            "columns": ["id (C-xxxx)", "display_name", "region", "segment (sme|mid|enterprise)", "status", "credit_vnd", "updated_at"],
            "segment_caps_vnd": {"sme": 400_000_000, "mid": 2_000_000_000, "enterprise": 10_000_000_000},
        },
        "erp.orders": {
            "description": "Bảng đơn hàng thiết bị văn phòng trong Postgres ERP (chỉ analyst/admin).",
            "columns": ["id (O-xxxx)", "account_id", "amount_vnd", "status (draft|confirmed|paid)", "updated_at"],
        },
        "erp.credit_requests": {
            "description": "Bảng yêu cầu nâng hạn mức tín dụng trong Postgres ERP (chỉ analyst/admin).",
            "columns": ["id (R-xxxx)", "account_id", "requested_vnd", "reason", "status (submitted|approved|rejected)", "idempotency_key", "updated_at"],
        },
        "gold.account_facts": {
            "description": "Bảng Gold Delta tổng hợp theo khách hàng: confirmed_orders_count và confirmed_total_vnd tính trên đơn có status IN ('confirmed','paid'); open_credit_requests_count tính đơn status='submitted'.",
            "columns": ["account_id", "display_name", "region", "segment", "status", "credit_vnd", "confirmed_orders_count", "confirmed_total_vnd", "open_credit_requests_count", "gold_version"],
        },
        "gold.region_summary": {
            "description": "Bảng Gold Delta tổng hợp doanh thu và hạn mức theo 8 khu vực Việt Nam.",
        },
        "qdrant.docs": {
            "description": "Kho tài liệu chính sách tiếng Việt (vector 384 chiều cosine, lọc phân quyền theo min_role ngay trong Qdrant).",
        },
    }
    if name:
        matched = {k: v for k, v in catalog.items() if name in k.lower()}
        return {"dataset_query": name, "datasets": matched or catalog}
    return {"datasets": catalog}


def read_crm(args: dict[str, Any], claims: dict[str, Any]) -> dict[str, Any]:
    account_id = args.get("account_id")
    region = args.get("region")
    segment = args.get("segment")
    limit = int(args.get("limit") or 20)
    limit = max(1, min(limit, 100))

    clauses: list[str] = []
    params: list[Any] = []
    if account_id:
        account_id = str(account_id).strip()
        if not ACCOUNT_ID_RE.match(account_id):
            raise ValueError(f"Invalid account_id format: {account_id!r} (expected C-<digits>)")
        clauses.append("id = %s")
        params.append(account_id)
    if region:
        clauses.append("region = %s")
        params.append(str(region).strip())
    if segment:
        seg = str(segment).strip().lower()
        if seg not in ("sme", "mid", "enterprise"):
            raise ValueError("segment must be one of: sme, mid, enterprise")
        clauses.append("segment = %s")
        params.append(seg)

    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = f"SELECT id, display_name, region, segment, status, credit_vnd, updated_at FROM crm.accounts {where} ORDER BY id LIMIT %s"
    params.append(limit)
    rows = _pg_query(sql, params)
    return {"count": len(rows), "accounts": rows}


def read_erp(args: dict[str, Any], claims: dict[str, Any]) -> dict[str, Any]:
    kind = str(args.get("kind") or "orders").strip().lower()
    if kind not in ("orders", "credit_requests"):
        raise ValueError("kind must be 'orders' or 'credit_requests'")
    account_id = args.get("account_id")
    status = args.get("status")
    limit = max(1, min(int(args.get("limit") or 20), 100))

    clauses: list[str] = []
    params: list[Any] = []
    if account_id:
        account_id = str(account_id).strip()
        if not ACCOUNT_ID_RE.match(account_id):
            raise ValueError(f"Invalid account_id format: {account_id!r}")
        clauses.append("account_id = %s")
        params.append(account_id)
    if status:
        clauses.append("status = %s")
        params.append(str(status).strip().lower())

    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    if kind == "orders":
        sql = f"SELECT id, account_id, amount_vnd, status, updated_at FROM erp.orders {where} ORDER BY updated_at DESC, id LIMIT %s"
    else:
        sql = f"SELECT id, account_id, requested_vnd, reason, status, idempotency_key, updated_at FROM erp.credit_requests {where} ORDER BY updated_at DESC, id LIMIT %s"
    params.append(limit)
    rows = _pg_query(sql, params)
    return {"kind": kind, "count": len(rows), "rows": rows}


def query_gold(args: dict[str, Any], claims: dict[str, Any]) -> dict[str, Any]:
    view = str(args.get("view") or "account_facts").strip().lower()
    account_id = args.get("account_id")

    if view == "region_summary":
        return _pipeline_get("/gold/region_summary")

    if view != "account_facts":
        raise ValueError("view must be 'account_facts' or 'region_summary'")

    if account_id:
        account_id = str(account_id).strip()
        if not ACCOUNT_ID_RE.match(account_id):
            raise ValueError(f"Invalid account_id format: {account_id!r}")
        fact = _pipeline_get(f"/facts/{account_id}")
        return {"view": "account_facts", "gold_version": fact.get("gold_version"), "fact": fact}

    pub = _pipeline_get("/publication")
    rows = _pg_query(
        "SELECT account_id, display_name, region, segment, status, credit_vnd, "
        "confirmed_orders_count, confirmed_total_vnd, open_credit_requests_count, gold_version "
        "FROM serving.account_features ORDER BY confirmed_total_vnd DESC LIMIT 20",
        [],
    )
    return {
        "view": "account_facts",
        "gold_version": pub.get("gold_version"),
        "published_at": pub.get("published_at"),
        "count": len(rows),
        "rows": rows,
    }


def get_lineage(args: dict[str, Any], claims: dict[str, Any]) -> dict[str, Any]:
    limit = max(1, min(int(args.get("limit") or 10), 50))
    data = _pipeline_get(f"/lineage/events?limit={limit}")
    pub = data.get("publication") or {}
    return {
        "gold_version": pub.get("gold_version"),
        "published_at": pub.get("published_at"),
        "cdc_delay_seconds": pub.get("cdc_delay_seconds"),
        "count": data.get("count", 0),
        "events": [
            {
                "eventType": e.get("eventType"),
                "eventTime": e.get("eventTime"),
                "job": (e.get("job") or {}).get("name"),
                "outputs": e.get("outputs", []),
            }
            for e in data.get("events", [])
        ],
    }


TOOLS = [
    ToolDef(
        name="describe_dataset",
        description="Mô tả cấu trúc các tập dữ liệu CRM, ERP, tầng Gold (bao gồm định nghĩa confirmed_total_vnd) và kho tài liệu chính sách. Quyền: mọi vai trò.",
        input_schema={
            "type": "object",
            "properties": {"name": {"type": "string", "description": "Tên tập dữ liệu tùy chọn (vd: crm.accounts, gold.account_facts)."}},
        },
        handler=describe_dataset,
    ),
    ToolDef(
        name="read_crm",
        description="Đọc thông tin khách hàng từ CRM (tên, vùng, phân khúc, trạng thái, hạn mức tín dụng credit_vnd). Quyền: viewer, analyst, admin.",
        input_schema={
            "type": "object",
            "properties": {
                "account_id": {"type": "string", "description": "Mã khách hàng dạng C-xxxx"},
                "region": {"type": "string", "description": "Khu vực (Hà Nội, TP.HCM, ...)"},
                "segment": {"type": "string", "enum": ["sme", "mid", "enterprise"]},
                "limit": {"type": "integer", "default": 20},
            },
        },
        handler=read_crm,
    ),
    ToolDef(
        name="read_erp",
        description="Đọc chi tiết đơn hàng (kind='orders') hoặc yêu cầu hạn mức (kind='credit_requests') từ ERP. CHỈ dành cho vai trò analyst và admin (viewer bị từ chối).",
        input_schema={
            "type": "object",
            "properties": {
                "account_id": {"type": "string", "description": "Mã khách hàng dạng C-xxxx"},
                "kind": {"type": "string", "enum": ["orders", "credit_requests"], "default": "orders"},
                "status": {"type": "string", "description": "Trạng thái đơn hàng hoặc yêu cầu tín dụng"},
                "limit": {"type": "integer", "default": 20},
            },
        },
        handler=read_erp,
    ),
    ToolDef(
        name="query_gold",
        description="Truy vấn số liệu tổng hợp tầng Gold đã công bố (account_facts theo account_id hoặc region_summary) kèm gold_version và published_at. Quyền: viewer, analyst, admin.",
        input_schema={
            "type": "object",
            "properties": {
                "view": {"type": "string", "enum": ["account_facts", "region_summary"], "default": "account_facts"},
                "account_id": {"type": "string", "description": "Mã khách hàng C-xxxx khi view=account_facts"},
            },
        },
        handler=query_gold,
    ),
    ToolDef(
        name="get_lineage",
        description="Lấy lịch sử nguồn gốc dữ liệu (OpenLineage) và thông tin phiên bản Gold đã công bố (gold_version, published_at). Quyền: viewer, analyst, admin.",
        input_schema={
            "type": "object",
            "properties": {"limit": {"type": "integer", "default": 10}},
        },
        handler=get_lineage,
    ),
]

app = create_mcp_app("mcp-data", TOOLS)
