"""MCP Actions Server (port 28114): idempotent create_credit_request (analyst/admin only)."""

from __future__ import annotations

import hashlib
import os
import re
from typing import Any

import psycopg
from psycopg.rows import dict_row

from mcp_server import ToolDef, create_mcp_app

APP_DATABASE_URL = os.environ["APP_DATABASE_URL"]
ACCOUNT_ID_RE = re.compile(r"^C-[0-9]+$")
MAX_REQUEST_VND = 5_000_000_000


def derive_request_id(idempotency_key: str) -> str:
    # Deterministic numeric ID derived from idempotency_key (avoids seeded R-10001..10320)
    digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
    num = 200000000 + (int(digest[:10], 16) % 700000000)
    return f"R-{num}"


def create_credit_request(args: dict[str, Any], claims: dict[str, Any]) -> dict[str, Any]:
    account_id = str(args.get("account_id") or "").strip()
    if not ACCOUNT_ID_RE.match(account_id):
        raise ValueError(f"Invalid account_id: {account_id!r} (expected C-<digits>)")

    try:
        requested_vnd = int(args.get("requested_vnd"))
    except (TypeError, ValueError) as exc:
        raise ValueError("requested_vnd must be an integer") from exc
    if requested_vnd <= 0 or requested_vnd > MAX_REQUEST_VND:
        raise ValueError(f"requested_vnd must be between 1 and {MAX_REQUEST_VND:,} VND")

    reason = str(args.get("reason") or "").strip()
    if len(reason) < 3 or len(reason) > 500:
        raise ValueError("reason must be between 3 and 500 characters")

    idempotency_key = str(args.get("idempotency_key") or "").strip()
    if len(idempotency_key) < 8 or len(idempotency_key) > 80:
        raise ValueError("idempotency_key must be between 8 and 80 characters")

    request_id = derive_request_id(idempotency_key)

    with psycopg.connect(APP_DATABASE_URL, row_factory=dict_row, autocommit=False) as conn:
        with conn.cursor() as cur:
            # Verify account exists
            cur.execute("SELECT id FROM crm.accounts WHERE id = %s", (account_id,))
            if cur.fetchone() is None:
                raise ValueError(f"Account '{account_id}' does not exist in CRM")

            # Idempotent INSERT using agent_app (INSERT-only on erp.credit_requests)
            cur.execute(
                """
                INSERT INTO erp.credit_requests
                    (id, account_id, requested_vnd, reason, status, idempotency_key)
                VALUES (%s, %s, %s, %s, 'submitted', %s)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING id, status
                """,
                (request_id, account_id, requested_vnd, reason, idempotency_key),
            )
            inserted = cur.fetchone()
            if inserted is not None:
                conn.commit()
                return {
                    "request_id": inserted["id"],
                    "account_id": account_id,
                    "requested_vnd": requested_vnd,
                    "status": inserted["status"],
                    "created": True,
                    "idempotent_replay": False,
                }

            cur.execute(
                "SELECT id, account_id, requested_vnd, status FROM erp.credit_requests WHERE idempotency_key = %s",
                (idempotency_key,),
            )
            existing = cur.fetchone()
            conn.commit()
            if existing is None:
                raise RuntimeError("Idempotency conflict detected but existing record not found")
            return {
                "request_id": existing["id"],
                "account_id": existing["account_id"],
                "requested_vnd": int(existing["requested_vnd"]),
                "status": existing["status"],
                "created": False,
                "idempotent_replay": True,
            }


TOOLS = [
    ToolDef(
        name="create_credit_request",
        description=(
            "Tạo yêu cầu nâng hạn mức tín dụng trong ERP (trạng thái submitted, idempotent theo idempotency_key). "
            "CHỈ dành cho analyst/admin; 0 < requested_vnd <= 5.000.000.000; idempotency_key dài 8-80 ký tự."
        ),
        input_schema={
            "type": "object",
            "required": ["account_id", "requested_vnd", "reason", "idempotency_key"],
            "properties": {
                "account_id": {"type": "string", "description": "Mã khách hàng C-xxxx"},
                "requested_vnd": {"type": "integer", "minimum": 1, "maximum": 5000000000},
                "reason": {"type": "string", "minLength": 3, "maxLength": 500},
                "idempotency_key": {"type": "string", "minLength": 8, "maxLength": 80},
            },
        },
        handler=create_credit_request,
    )
]

app = create_mcp_app("mcp-actions", TOOLS)
