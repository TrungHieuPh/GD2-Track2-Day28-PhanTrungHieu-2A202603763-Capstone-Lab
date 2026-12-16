"""Minimal, standards-compliant MCP Streamable HTTP (JSON-RPC 2.0) server helper."""

from __future__ import annotations

import inspect
import json
from dataclasses import dataclass
from typing import Any, Callable

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

from auth import check_tool_permission, extract_bearer_from_headers, verify_token

MCP_TOOL_CALLS = Counter(
    "day28_mcp_tool_calls_total",
    "Total MCP tool invocations",
    ["server", "tool", "outcome"],
)
MCP_TOOL_DENIED = Counter(
    "day28_agent_tool_denied_total",
    "Total denied tool invocations by tool and role",
    ["tool", "role"],
)


@dataclass
class ToolDef:
    name: str
    description: str
    input_schema: dict[str, Any]
    handler: Callable[[dict[str, Any], dict[str, Any]], Any]


def create_mcp_app(server_name: str, tools: list[ToolDef]) -> FastAPI:
    app = FastAPI(title=f"vin-day28-{server_name}", version="1.0.0")
    tool_map = {t.name: t for t in tools}

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "server": server_name}

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.post("/mcp")
    async def mcp_endpoint(request: Request) -> Response:
        try:
            body = await request.json()
        except Exception:
            return JSONResponse(
                status_code=400,
                content={"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Invalid JSON"}},
            )

        req_id = body.get("id")
        method = body.get("method", "")
        params = body.get("params") or {}

        # Lifecycle & discovery methods
        if method == "initialize":
            proto = params.get("protocolVersion", "2025-03-26")
            return JSONResponse(
                content={
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": proto,
                        "capabilities": {"tools": {"listChanged": False}},
                        "serverInfo": {"name": server_name, "version": "1.0.0"},
                    },
                }
            )

        if method in ("notifications/initialized", "notifications/cancelled"):
            return Response(status_code=202)

        if method == "ping":
            return JSONResponse(content={"jsonrpc": "2.0", "id": req_id, "result": {}})

        if method == "tools/list":
            # Verify token if supplied; allow discovery without token for LiteLLM startup
            tok = extract_bearer_from_headers(dict(request.headers), server_name)
            if tok:
                verify_token(tok)
            return JSONResponse(
                content={
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "tools": [
                            {
                                "name": t.name,
                                "description": t.description,
                                "inputSchema": t.input_schema,
                            }
                            for t in tools
                        ]
                    },
                }
            )

        if method == "tools/call":
            # Layer-2 JWT verification: ALWAYS required on every tools/call
            tok = extract_bearer_from_headers(dict(request.headers), server_name)
            try:
                claims = verify_token(tok)
            except Exception as exc:
                status = getattr(exc, "status_code", 401)
                detail = getattr(exc, "detail", str(exc))
                MCP_TOOL_CALLS.labels(server=server_name, tool="unknown", outcome="unauthorized").inc()
                return JSONResponse(
                    status_code=status,
                    content={
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32001, "message": str(detail)},
                    },
                )

            tool_name = str(params.get("name", ""))
            args = params.get("arguments") or {}
            if not isinstance(args, dict):
                return JSONResponse(
                    status_code=400,
                    content={
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32602, "message": "arguments must be an object"},
                    },
                )

            if tool_name not in tool_map:
                MCP_TOOL_CALLS.labels(server=server_name, tool=tool_name or "unknown", outcome="not_found").inc()
                return JSONResponse(
                    status_code=404,
                    content={
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32601, "message": f"Unknown tool: {tool_name}"},
                    },
                )

            role = claims["role"]
            if not check_tool_permission(role, tool_name):
                MCP_TOOL_DENIED.labels(tool=tool_name, role=role).inc()
                MCP_TOOL_CALLS.labels(server=server_name, tool=tool_name, outcome="denied").inc()
                return JSONResponse(
                    status_code=403,
                    content={
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32003,
                            "message": f"Forbidden: role '{role}' is not permitted to call '{tool_name}'",
                        },
                    },
                )

            try:
                tdef = tool_map[tool_name]
                res = tdef.handler(args, claims)
                if inspect.isawaitable(res):
                    res = await res
                MCP_TOOL_CALLS.labels(server=server_name, tool=tool_name, outcome="ok").inc()
                serialized_text = json.dumps(res, ensure_ascii=False, default=str)
                structured = json.loads(serialized_text)
                return JSONResponse(
                    content={
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [
                                {"type": "text", "text": serialized_text}
                            ],
                            "structuredContent": structured,
                            "isError": False,
                        },
                    }
                )
            except ValueError as exc:
                MCP_TOOL_CALLS.labels(server=server_name, tool=tool_name, outcome="validation_error").inc()
                return JSONResponse(
                    content={
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [{"type": "text", "text": json.dumps({"error": str(exc)}, ensure_ascii=False)}],
                            "isError": True,
                        },
                    }
                )
            except Exception as exc:
                MCP_TOOL_CALLS.labels(server=server_name, tool=tool_name, outcome="error").inc()
                return JSONResponse(
                    content={
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [{"type": "text", "text": json.dumps({"error": str(exc)}, ensure_ascii=False)}],
                            "isError": True,
                        },
                    }
                )

        return JSONResponse(
            status_code=400,
            content={"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Unsupported method: {method}"}},
        )

    return app
