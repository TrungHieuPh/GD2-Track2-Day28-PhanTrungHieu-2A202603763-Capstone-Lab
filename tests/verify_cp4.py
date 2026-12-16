#!/usr/bin/env python3
"""CP4 (JWT 2-layer RBAC + 3 MCP Servers + LiteLLM /mcp + Research Agent A2A) verification."""

from __future__ import annotations

import datetime
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT / ".env"
KEYS_FILE = ROOT / ".work" / "litellm-keys.env"
EVIDENCE_FILE = ROOT / "evidence" / "cp4-mcp-a2a.txt"

MCP_DATA_URL = "http://127.0.0.1:28112/mcp"
MCP_KNOWLEDGE_URL = "http://127.0.0.1:28113/mcp"
MCP_ACTIONS_URL = "http://127.0.0.1:28114/mcp"
A2A_URL = "http://127.0.0.1:28111"
LITELLM_URL = "http://127.0.0.1:28108"


def parse_env(path: Path) -> dict[str, str]:
    data: dict[str, str] = {}
    if not path.exists():
        return data
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        data[k.strip()] = v.strip()
    return data


def http_json(
    method: str,
    url: str,
    headers: dict[str, str] | None = None,
    payload: dict | None = None,
    timeout: int = 60,
) -> tuple[int, dict | None, str]:
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    hdrs = dict(headers or {})
    if payload is not None:
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=body, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                return resp.status, json.loads(raw), raw
            except Exception:
                return resp.status, None, raw
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            return e.code, json.loads(raw), raw
        except Exception:
            return e.code, None, raw


def mint_jwt_in_container(project: str, sub: str, role: str) -> str:
    res = subprocess.run(
        [
            "docker", "compose", "-p", project, "exec", "-T", "mcp-data",
            "python", "-c", f"import auth; print(auth.issue_token('{sub}', '{role}', 600))",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    return res.stdout.strip()


def mcp_call(url: str, method: str, params: dict | None = None, token: str | None = None) -> tuple[int, dict | None, str]:
    hdrs = {"Accept": "application/json, text/event-stream"}
    if token:
        hdrs["Authorization"] = f"Bearer {token}"
    return http_json(
        "POST",
        url,
        headers=hdrs,
        payload={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}},
    )


def main() -> int:
    env = parse_env(ENV_FILE)
    vkeys = parse_env(KEYS_FILE)
    project = env.get("COMPOSE_PROJECT_NAME", "vin-day28")
    a2a_token = env["A2A_TOKEN"]
    litellm_key = vkeys.get("LITELLM_AGENT_KEY") or env["LITELLM_MASTER_KEY"]

    logs: list[str] = []
    failures: list[str] = []

    def record(title: str, ok: bool, detail: str) -> None:
        status = "PASS" if ok else "FAIL"
        line = f"[{status}] {title}: {detail}"
        print(line)
        logs.append(line)
        if not ok:
            failures.append(f"{title}: {detail}")

    ts = datetime.datetime.now(datetime.timezone.utc).isoformat()
    logs.append(f"=== CP4 Gateway + MCP + RBAC + A2A Verification ({ts}) ===")

    viewer_jwt = mint_jwt_in_container(project, "viewer", "viewer")
    analyst_jwt = mint_jwt_in_container(project, "analyst", "analyst")

    # 1. tools/list across all 3 MCP servers (must total 8 tools)
    discovered: list[str] = []
    for name, url in [("mcp-data", MCP_DATA_URL), ("mcp-knowledge", MCP_KNOWLEDGE_URL), ("mcp-actions", MCP_ACTIONS_URL)]:
        c, body, _ = mcp_call(url, "tools/list", token=analyst_jwt)
        names = [t["name"] for t in ((body or {}).get("result") or {}).get("tools", [])]
        discovered.extend(names)
    expected_tools = {
        "describe_dataset", "read_crm", "read_erp", "query_gold", "get_lineage",
        "search_documents", "get_document", "create_credit_request",
    }
    record(
        "MCP tools/list exposes all 8 tools",
        expected_tools.issubset(set(discovered)),
        f"tools={discovered}",
    )

    # 2. Missing JWT rejected (401)
    c_noauth, _, _ = mcp_call(MCP_DATA_URL, "tools/call", {"name": "read_crm", "arguments": {"limit": 1}})
    record("MCP rejects unauthenticated tools/call (401)", c_noauth == 401, f"HTTP {c_noauth}")

    # 3. Direct MCP RBAC: viewer denied read_erp and create_credit_request (403), allowed read_crm & query_gold
    c_verp, _, _ = mcp_call(MCP_DATA_URL, "tools/call", {"name": "read_erp", "arguments": {"kind": "orders", "limit": 2}}, token=viewer_jwt)
    c_vact, _, _ = mcp_call(
        MCP_ACTIONS_URL,
        "tools/call",
        {"name": "create_credit_request", "arguments": {"account_id": "C-1001", "requested_vnd": 1000000, "reason": "test viewer", "idempotency_key": "viewer-should-fail-01"}},
        token=viewer_jwt,
    )
    c_vcrm, body_vcrm, _ = mcp_call(MCP_DATA_URL, "tools/call", {"name": "read_crm", "arguments": {"account_id": "C-1001"}}, token=viewer_jwt)
    record(
        "Direct MCP RBAC: viewer denied read_erp & create_credit_request (403), allowed read_crm",
        c_verp == 403 and c_vact == 403 and c_vcrm == 200,
        f"read_erp={c_verp}, create_credit_request={c_vact}, read_crm={c_vcrm}",
    )

    # 4. Qdrant RBAC filter in mcp-knowledge: viewer cannot read analyst-only DOC-CREDIT-05, analyst can
    c_vdoc, b_vdoc, _ = mcp_call(MCP_KNOWLEDGE_URL, "tools/call", {"name": "get_document", "arguments": {"doc_id": "DOC-CREDIT-05"}}, token=viewer_jwt)
    c_adoc, b_adoc, _ = mcp_call(MCP_KNOWLEDGE_URL, "tools/call", {"name": "get_document", "arguments": {"doc_id": "DOC-CREDIT-05"}}, token=analyst_jwt)
    v_is_err = bool(((b_vdoc or {}).get("result") or {}).get("isError"))
    a_is_ok = c_adoc == 200 and not bool(((b_adoc or {}).get("result") or {}).get("isError"))
    record(
        "MCP Knowledge Qdrant RBAC: viewer blocked from DOC-CREDIT-05, analyst allowed",
        v_is_err and a_is_ok,
        f"viewer_blocked={v_is_err}, analyst_ok={a_is_ok}",
    )

    # 5. Idempotency of create_credit_request (2 calls same key -> 1 row, same request_id)
    idem_key = f"cp4-verify-idem-{int(time.time())}"
    args_req = {
        "account_id": "C-1001",
        "requested_vnd": 50_000_000,
        "reason": "Kiểm thử idempotency CP4",
        "idempotency_key": idem_key,
    }
    c_r1, b_r1, _ = mcp_call(MCP_ACTIONS_URL, "tools/call", {"name": "create_credit_request", "arguments": args_req}, token=analyst_jwt)
    c_r2, b_r2, _ = mcp_call(MCP_ACTIONS_URL, "tools/call", {"name": "create_credit_request", "arguments": args_req}, token=analyst_jwt)
    res1 = ((b_r1 or {}).get("result") or {}).get("structuredContent") or {}
    res2 = ((b_r2 or {}).get("result") or {}).get("structuredContent") or {}
    cnt = subprocess.run(
        [
            "docker", "compose", "-p", project, "exec", "-T", "postgres",
            "psql", "-U", "postgres", "-d", "capstone", "-tAc",
            f"SELECT count(*) FROM erp.credit_requests WHERE idempotency_key='{idem_key}';",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    # Cleanup test row
    subprocess.run(
        [
            "docker", "compose", "-p", project, "exec", "-T", "postgres",
            "psql", "-U", "postgres", "-d", "capstone", "-c",
            f"DELETE FROM erp.credit_requests WHERE idempotency_key='{idem_key}';",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    record(
        "create_credit_request idempotent (2 calls -> same R-id, 1 DB row)",
        (
            c_r1 == 200
            and c_r2 == 200
            and res1.get("created") is True
            and res2.get("idempotent_replay") is True
            and res1.get("request_id") == res2.get("request_id")
            and cnt == "1"
        ),
        f"id={res1.get('request_id')}, call1={res1}, call2={res2}, db_rows={cnt}",
    )

    # 6. LiteLLM /mcp gateway with agent-api's own virtual key: discovery, JWT forwarding and RBAC
    def gateway(method: str, params: dict, user_jwt: str | None = None) -> dict:
        hdrs = {"x-litellm-api-key": f"Bearer {litellm_key}", "Accept": "application/json, text/event-stream"}
        if user_jwt:
            hdrs["x-mcp-mcp_data-authorization"] = f"Bearer {user_jwt}"
        _, body, raw = http_json(
            "POST",
            f"{LITELLM_URL}/mcp",
            headers=hdrs,
            payload={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
        )
        if body is None:
            data = [ln[len("data:"):] for ln in raw.splitlines() if ln.startswith("data:")]
            body = json.loads(data[-1]) if data else {}
        return body.get("result") or {}

    gw_tools = {t["name"].split("-", 1)[-1] for t in gateway("tools/list", {}).get("tools", [])}
    record(
        "LiteLLM /mcp lists all 8 tools for the agent-api virtual key",
        gw_tools == expected_tools,
        f"count={len(gw_tools)}, missing={sorted(expected_tools - gw_tools)}",
    )

    erp_call = {"name": "mcp_data-read_erp", "arguments": {"kind": "orders", "limit": 1}}
    gw_analyst = gateway("tools/call", erp_call, analyst_jwt)
    gw_viewer = gateway("tools/call", erp_call, viewer_jwt)
    gw_nojwt = gateway("tools/call", erp_call)
    analyst_rows = (gw_analyst.get("structuredContent") or {}).get("count")
    viewer_text = (gw_viewer.get("content") or [{}])[0].get("text", "")
    nojwt_text = (gw_nojwt.get("content") or [{}])[0].get("text", "")
    record(
        "LiteLLM /mcp forwards user JWT: analyst read_erp OK, viewer 403, missing JWT 401",
        (
            gw_analyst.get("isError") is False
            and analyst_rows == 1
            and gw_viewer.get("isError") is True
            and "403" in viewer_text
            and gw_nojwt.get("isError") is True
            and "401" in nojwt_text
        ),
        f"analyst_rows={analyst_rows}, viewer={viewer_text[:60]!r}, no_jwt={nojwt_text[:60]!r}",
    )

    # 7. Research Agent A2A: public agent card, auth required on POST /, grounded Vietnamese answer
    c_card, card_json, _ = http_json("GET", f"{A2A_URL}/.well-known/agent-card.json")
    c_a2a_noauth, _, _ = http_json(
        "POST",
        f"{A2A_URL}/",
        payload={"jsonrpc": "2.0", "id": 1, "method": "message/send", "params": {"question": "test"}},
    )
    c_a2a_ok, a2a_json, _ = http_json(
        "POST",
        f"{A2A_URL}/",
        headers={"Authorization": f"Bearer {a2a_token}"},
        payload={
            "jsonrpc": "2.0",
            "id": 2,
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "parts": [{"kind": "text", "text": "Trần hạn mức tín dụng theo từng phân khúc là bao nhiêu?"}],
                }
            },
        },
        timeout=60,
    )
    a2a_res = (a2a_json or {}).get("result") or {}
    a2a_state = (a2a_res.get("status") or {}).get("state")
    artifacts = {a.get("name"): a.get("parts", []) for a in a2a_res.get("artifacts", [])}
    ans_text = (artifacts.get("answer") or [{}])[0].get("text", "")
    sources = (artifacts.get("sources") or [{}])[0].get("data", [])
    record(
        "A2A agent card public & POST / requires A2A_TOKEN",
        c_card == 200 and bool((card_json or {}).get("skills")) and c_a2a_noauth == 401,
        f"card=HTTP {c_card}, skills={len((card_json or {}).get('skills', []))}, noauth=HTTP {c_a2a_noauth}",
    )
    record(
        "A2A research-agent completes task with cited Vietnamese answer",
        c_a2a_ok == 200 and a2a_state == "completed" and "DOC-" in ans_text and bool(sources),
        f"state={a2a_state}, sources={sources}, answer={ans_text[:120]!r}",
    )

    ps_res = subprocess.run(
        ["docker", "compose", "-p", project, "--profile", "core", "--profile", "data", "--profile", "agents", "ps", "-a"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    logs.append("\n--- docker compose ps -a ---")
    logs.append(ps_res.stdout.strip())

    EVIDENCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE_FILE.write_text("\n".join(logs) + "\n", encoding="utf-8")
    print(f"\n[cp4] Evidence written to {EVIDENCE_FILE.relative_to(ROOT)}")

    if failures:
        print(f"[cp4] FAILED ({len(failures)} check(s)):", file=sys.stderr)
        for f in failures:
            print(f"  - {f}", file=sys.stderr)
        return 1

    print("[cp4] ALL CHECKS PASSED!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
