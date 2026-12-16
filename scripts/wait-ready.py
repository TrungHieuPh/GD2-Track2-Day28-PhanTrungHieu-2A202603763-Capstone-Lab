#!/usr/bin/env python3
"""Wait for Compose services to become healthy/ready without hanging on one-shot containers."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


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


def check_container_health(project: str, service: str) -> tuple[bool, str]:
    cmd = [
        "docker",
        "compose",
        "-p",
        project,
        "ps",
        "--all",
        "--format",
        "json",
        service,
    ]
    res = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    if res.returncode != 0 or not res.stdout.strip():
        return False, "not found"

    lines = [ln for ln in res.stdout.strip().splitlines() if ln.strip()]
    info = json.loads(lines[0])
    state = str(info.get("State", "")).lower()
    health = str(info.get("Health", "")).lower()
    exit_code = info.get("ExitCode", None)

    if service.endswith("-init") or service == "register-cdc":
        if state == "exited" and exit_code == 0:
            return True, "exited(0)"
        return False, f"{state}(exit={exit_code})"

    if state != "running":
        return False, f"state={state}"
    if health in ("", "healthy"):
        return True, health or "running"
    return False, f"health={health}"


def check_http(url: str, headers: dict[str, str] | None = None) -> tuple[bool, str]:
    req = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=4) as resp:
            return 200 <= resp.status < 300, f"HTTP {resp.status}"
    except urllib.error.HTTPError as e:
        return False, f"HTTP {e.code}"
    except Exception as e:
        return False, str(e)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", default="core", choices=["core", "cdc", "data", "agents", "all"])
    parser.add_argument("--timeout", type=int, default=300)
    args = parser.parse_args()

    env = parse_env(ROOT / ".env")
    project = env.get("COMPOSE_PROJECT_NAME", "vin-day28")
    qdrant_key = env.get("QDRANT_API_KEY", "")

    services = ["postgres", "minio", "minio-init", "qdrant", "vllm-embedding", "litellm"]
    http_checks: list[tuple[str, str, dict[str, str]]] = [
        ("minio", "http://127.0.0.1:28103/minio/health/live", {}),
        ("qdrant", "http://127.0.0.1:28107/collections", {"api-key": qdrant_key}),
        ("litellm", "http://127.0.0.1:28108/health/liveliness", {}),
    ]

    if args.stage in ("cdc", "data", "agents", "all"):
        services.extend(["kafka", "connect", "register-cdc"])
        http_checks.append(("connect", "http://127.0.0.1:28115/connectors", {}))

    if args.stage in ("data", "agents", "all"):
        services.extend(["pipeline", "airflow-init", "airflow-webserver", "airflow-scheduler"])
        http_checks.extend([
            ("pipeline", "http://127.0.0.1:28116/health", {}),
            ("airflow", "http://127.0.0.1:28102/health", {}),
        ])

    if args.stage in ("agents", "all"):
        services.extend(["mcp-data", "mcp-knowledge", "mcp-actions", "research-agent", "sandbox-runner", "agent-api"])
        http_checks.extend([
            ("mcp-data", "http://127.0.0.1:28112/health", {}),
            ("mcp-knowledge", "http://127.0.0.1:28113/health", {}),
            ("mcp-actions", "http://127.0.0.1:28114/health", {}),
            ("research-agent", "http://127.0.0.1:28111/.well-known/agent-card.json", {}),
            ("agent-api", "http://127.0.0.1:28101/health", {}),
        ])

    if args.stage == "all":
        services.extend(["clickhouse", "redis", "langfuse-web", "langfuse-worker", "prometheus", "grafana"])
        http_checks.extend([
            ("prometheus", "http://127.0.0.1:28106/-/ready", {}),
            ("grafana", "http://127.0.0.1:28105/api/health", {}),
            ("langfuse", "http://127.0.0.1:28109/api/public/health", {}),
        ])

    deadline = time.time() + args.timeout
    print(f"[wait-ready] Waiting up to {args.timeout}s for stage={args.stage}...")

    while time.time() < deadline:
        pending: list[str] = []
        for svc in services:
            ok, detail = check_container_health(project, svc)
            if not ok:
                pending.append(f"{svc}({detail})")

        if not pending:
            for name, url, hdrs in http_checks:
                ok, detail = check_http(url, hdrs)
                if not ok:
                    pending.append(f"http:{name}({detail})")

        if not pending:
            print("[wait-ready] All services are ready!")
            return 0

        print(f"[wait-ready] Waiting: {', '.join(pending)}")
        time.sleep(5)

    print("[wait-ready] ERROR: Timed out waiting for services.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
