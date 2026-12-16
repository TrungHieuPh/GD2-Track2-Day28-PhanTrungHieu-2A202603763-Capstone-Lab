"""MCP Knowledge Server (port 28113): search_documents, get_document with Qdrant RBAC filtering."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

import httpx

from auth import allowed_min_roles
from mcp_server import ToolDef, create_mcp_app

LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000").rstrip("/")
LITELLM_KEYS_FILE = Path(os.environ.get("LITELLM_KEYS_FILE", "/work/litellm-keys.env"))
LITELLM_MASTER_KEY = os.environ.get("LITELLM_MASTER_KEY", "")
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333").rstrip("/")
QDRANT_API_KEY = os.environ["QDRANT_API_KEY"]

DOC_ID_RE = re.compile(r"^DOC-[A-Z0-9]+-[0-9]+$")


def _embed_key() -> str:
    if LITELLM_KEYS_FILE.exists():
        for raw in LITELLM_KEYS_FILE.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if line.startswith("LITELLM_PIPELINE_KEY="):
                val = line.split("=", 1)[1].strip()
                if val:
                    return val
    return LITELLM_MASTER_KEY


def _embed_query(text: str) -> list[float]:
    with httpx.Client(timeout=30.0) as client:
        resp = client.post(
            f"{LITELLM_URL}/v1/embeddings",
            headers={"Authorization": f"Bearer {_embed_key()}", "Content-Type": "application/json"},
            json={"model": "embed", "input": [text]},
        )
        resp.raise_for_status()
        vec = resp.json()["data"][0]["embedding"]
        if len(vec) != 384:
            raise RuntimeError(f"Expected 384-dim embedding, got {len(vec)}")
        return vec


def search_documents(args: dict[str, Any], claims: dict[str, Any]) -> dict[str, Any]:
    query = str(args.get("query") or "").strip()
    if not query:
        raise ValueError("query must not be empty")
    top_k = max(1, min(int(args.get("top_k") or 4), 10))
    category = args.get("category")

    role = claims["role"]
    must_filters: list[dict[str, Any]] = [
        {"key": "min_role", "match": {"any": allowed_min_roles(role)}}
    ]
    if category:
        cat = str(category).strip().lower()
        must_filters.append({"key": "category", "match": {"value": cat}})

    vec = _embed_query(query)
    with httpx.Client(timeout=20.0) as client:
        resp = client.post(
            f"{QDRANT_URL}/collections/docs/points/search",
            headers={"api-key": QDRANT_API_KEY, "Content-Type": "application/json"},
            json={
                "vector": vec,
                "limit": top_k,
                "with_payload": True,
                "filter": {"must": must_filters},
            },
        )
        resp.raise_for_status()
        hits = resp.json().get("result", [])

    docs = []
    for h in hits:
        p = h.get("payload") or {}
        docs.append(
            {
                "doc_id": p.get("doc_id") or p.get("id"),
                "title": p.get("title"),
                "category": p.get("category"),
                "min_role": p.get("min_role"),
                "score": round(float(h.get("score", 0.0)), 4),
                "content": p.get("content"),
            }
        )
    return {"query": query, "role": role, "count": len(docs), "documents": docs}


def get_document(args: dict[str, Any], claims: dict[str, Any]) -> dict[str, Any]:
    doc_id = str(args.get("doc_id") or "").strip().upper()
    if not DOC_ID_RE.match(doc_id):
        raise ValueError(f"Invalid doc_id format: {doc_id!r} (expected DOC-<GROUP>-<NN>)")

    role = claims["role"]
    with httpx.Client(timeout=20.0) as client:
        resp = client.post(
            f"{QDRANT_URL}/collections/docs/points/scroll",
            headers={"api-key": QDRANT_API_KEY, "Content-Type": "application/json"},
            json={
                "limit": 1,
                "with_payload": True,
                "with_vector": False,
                "filter": {
                    "must": [
                        {"key": "doc_id", "match": {"value": doc_id}},
                        {"key": "min_role", "match": {"any": allowed_min_roles(role)}},
                    ]
                },
            },
        )
        resp.raise_for_status()
        pts = resp.json().get("result", {}).get("points", [])

    if not pts:
        raise ValueError(f"Document {doc_id} not found or not accessible for role '{role}'")
    p = pts[0].get("payload") or {}
    return {
        "doc_id": p.get("doc_id") or p.get("id"),
        "title": p.get("title"),
        "category": p.get("category"),
        "min_role": p.get("min_role"),
        "content": p.get("content"),
    }


TOOLS = [
    ToolDef(
        name="search_documents",
        description="Tìm kiếm ngữ nghĩa trong kho tài liệu chính sách nội bộ trên Qdrant (tự động lọc theo quyền min_role của người gọi). Quyền: mọi vai trò.",
        input_schema={
            "type": "object",
            "required": ["query"],
            "properties": {
                "query": {"type": "string", "description": "Câu hỏi hoặc từ khóa tìm kiếm tiếng Việt"},
                "top_k": {"type": "integer", "default": 4, "minimum": 1, "maximum": 10},
                "category": {
                    "type": "string",
                    "enum": ["credit", "order", "data", "ops", "privacy", "agent", "vendor"],
                },
            },
        },
        handler=search_documents,
    ),
    ToolDef(
        name="get_document",
        description="Đọc toàn văn một tài liệu chính sách theo mã DOC-xxx (có kiểm tra quyền min_role trực tiếp trong Qdrant). Quyền: mọi vai trò.",
        input_schema={
            "type": "object",
            "required": ["doc_id"],
            "properties": {
                "doc_id": {"type": "string", "description": "Mã tài liệu dạng DOC-CREDIT-01 hoặc DOC-VENDOR-07"},
            },
        },
        handler=get_document,
    ),
]

app = create_mcp_app("mcp-knowledge", TOOLS)
