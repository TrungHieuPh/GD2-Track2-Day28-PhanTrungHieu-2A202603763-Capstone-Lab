#!/usr/bin/env python3
"""Idempotently provision LiteLLM virtual keys with budgets into .work/litellm-keys.env."""

from __future__ import annotations

import json
import os
import stat
import sys
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT / ".env"
KEYS_FILE = ROOT / ".work" / "litellm-keys.env"
LITELLM_URL = os.environ.get("LITELLM_URL", "http://127.0.0.1:28108")

KEY_SPECS = [
    {
        "env_var": "LITELLM_AGENT_KEY",
        "key_alias": "agent-api",
        "max_budget": 1.0,
        "models": ["llm", "embed"],
        "mcp_servers": ["mcp_data", "mcp_knowledge", "mcp_actions"],
    },
    {
        "env_var": "LITELLM_RESEARCH_KEY",
        "key_alias": "research-agent",
        "max_budget": 0.5,
        "models": ["llm", "embed"],
        "mcp_servers": [],
    },
    {
        "env_var": "LITELLM_PIPELINE_KEY",
        "key_alias": "pipeline",
        "max_budget": 0.5,
        "models": ["embed"],
        "mcp_servers": [],
    },
]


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


def api_call(method: str, path: str, token: str, payload: dict | None = None) -> tuple[int, dict]:
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        f"{LITELLM_URL}{path}",
        data=body,
        method=method,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"error": raw}


def key_is_valid(key_value: str) -> bool:
    if not key_value:
        return False
    status, _ = api_call("GET", "/key/info", key_value)
    return status == 200


def main() -> int:
    env = parse_env(ENV_FILE)
    master_key = env.get("LITELLM_MASTER_KEY", "")
    if not master_key:
        print("[litellm-keys] ERROR: LITELLM_MASTER_KEY missing in .env", file=sys.stderr)
        return 1

    existing = parse_env(KEYS_FILE)
    result = dict(existing)

    for spec in KEY_SPECS:
        var = spec["env_var"]
        alias = spec["key_alias"]
        current = existing.get(var, "")
        permission = {"mcp_servers": spec["mcp_servers"]}
        if key_is_valid(current):
            # Keys created before MCP access was granted must be upgraded in place
            status, body = api_call(
                "POST", "/key/update", master_key, {"key": current, "object_permission": permission}
            )
            if status != 200:
                print(f"[litellm-keys] ERROR updating key for {alias}: HTTP {status} {body}", file=sys.stderr)
                return 1
            print(f"[litellm-keys] Reusing valid virtual key for {alias}")
            continue

        # Delete stale alias if DB already has it (ignore errors if absent)
        api_call("POST", "/key/delete", master_key, {"key_aliases": [alias]})

        status, body = api_call(
            "POST",
            "/key/generate",
            master_key,
            {
                "key_alias": alias,
                "max_budget": spec["max_budget"],
                "models": spec["models"],
                "object_permission": permission,
                "metadata": {"service": alias, "project": "vin-day28"},
            },
        )
        if status != 200 or "key" not in body:
            print(
                f"[litellm-keys] ERROR creating key for {alias}: HTTP {status} {body}",
                file=sys.stderr,
            )
            return 1

        result[var] = body["key"]
        print(f"[litellm-keys] Created virtual key for {alias} (budget=${spec['max_budget']})")

    KEYS_FILE.parent.mkdir(parents=True, exist_ok=True)
    lines = ["# Auto-generated LiteLLM virtual keys (DO NOT COMMIT)"]
    for spec in KEY_SPECS:
        var = spec["env_var"]
        lines.append(f"{var}={result[var]}")
    KEYS_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    try:
        os.chmod(KEYS_FILE, stat.S_IRUSR | stat.S_IWUSR)
    except OSError:
        pass

    print(f"[litellm-keys] Saved virtual keys to {KEYS_FILE.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
