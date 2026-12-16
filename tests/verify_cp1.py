#!/usr/bin/env python3
"""CP1 (Core) verification script.

Verifies every CP1 checkpoint requirement in guides/PHASES.md and writes
sanitized evidence (no secrets) to evidence/cp1-core.txt.
"""

from __future__ import annotations

import datetime
import hashlib
import hmac
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT / ".env"
LLM_ENV_FILE = ROOT / ".llm.env"
KEYS_FILE = ROOT / ".work" / "litellm-keys.env"
EVIDENCE_FILE = ROOT / "evidence" / "cp1-core.txt"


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


def run(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=check)


def http_json(
    method: str,
    url: str,
    headers: dict[str, str] | None = None,
    payload: dict | None = None,
    timeout: int = 30,
) -> tuple[int, str, dict | None]:
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    hdrs = dict(headers or {})
    if payload is not None:
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=body, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                return resp.status, raw, json.loads(raw)
            except Exception:
                return resp.status, raw, None
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            return e.code, raw, json.loads(raw)
        except Exception:
            return e.code, raw, None


def s3_head_bucket(endpoint: str, bucket: str, access_key: str, secret_key: str) -> int:
    parsed = urlparse(endpoint.rstrip("/"))
    host = parsed.netloc
    canonical_uri = f"/{bucket}"
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    datestamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(b"").hexdigest()
    canonical_headers = (
        f"host:{host}\n"
        f"x-amz-content-sha256:{payload_hash}\n"
        f"x-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join(
        ["HEAD", canonical_uri, "", canonical_headers, signed_headers, payload_hash]
    )
    scope = f"{datestamp}/us-east-1/s3/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )
    k_date = hmac.new(("AWS4" + secret_key).encode("utf-8"), datestamp.encode("utf-8"), hashlib.sha256).digest()
    k_region = hmac.new(k_date, b"us-east-1", hashlib.sha256).digest()
    k_service = hmac.new(k_region, b"s3", hashlib.sha256).digest()
    k_signing = hmac.new(k_service, b"aws4_request", hashlib.sha256).digest()
    sig = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    auth = f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={sig}"
    req = urllib.request.Request(
        f"{endpoint.rstrip('/')}{canonical_uri}",
        method="HEAD",
        headers={
            "Host": host,
            "x-amz-content-sha256": payload_hash,
            "x-amz-date": amz_date,
            "Authorization": auth,
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def sanitize(text: str, secrets: list[str]) -> str:
    out = text
    for sec in secrets:
        if sec and len(sec) >= 6:
            out = out.replace(sec, "***REDACTED***")
    return out


def main() -> int:
    env = parse_env(ENV_FILE)
    llm_env = parse_env(LLM_ENV_FILE)
    vkeys = parse_env(KEYS_FILE)
    project = env.get("COMPOSE_PROJECT_NAME", "vin-day28")
    qdrant_key = env.get("QDRANT_API_KEY", "")
    master_key = env.get("LITELLM_MASTER_KEY", "")
    agent_vkey = vkeys.get("LITELLM_AGENT_KEY", "")
    pipeline_vkey = vkeys.get("LITELLM_PIPELINE_KEY", "")

    secret_values = (
        [v for k, v in env.items() if any(t in k for t in ("PASSWORD", "KEY", "SECRET", "TOKEN"))]
        + [v for k, v in llm_env.items() if "KEY" in k or "TOKEN" in k]
        + list(vkeys.values())
    )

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
    logs.append(f"=== CP1 Core Verification ({ts}) ===")

    # 1. Postgres: pg_isready, wal_level=logical, pgvector, DBs, roles, least privilege
    res = run(["docker", "compose", "-p", project, "exec", "-T", "postgres", "pg_isready", "-U", "postgres", "-d", "capstone"], check=False)
    record("postgres pg_isready", res.returncode == 0, res.stdout.strip() or res.stderr.strip())

    res = run(
        [
            "docker", "compose", "-p", project, "exec", "-T", "postgres",
            "psql", "-U", "postgres", "-d", "capstone", "-tAc", "SHOW wal_level;",
        ],
        check=False,
    )
    record("postgres wal_level=logical", res.stdout.strip() == "logical", f"wal_level={res.stdout.strip()}")

    res = run(
        [
            "docker", "compose", "-p", project, "exec", "-T", "postgres",
            "psql", "-U", "postgres", "-d", "capstone", "-c", "\\dx",
        ],
        check=False,
    )
    record("postgres pgvector extension", "vector" in res.stdout, "extension 'vector' installed in capstone")

    res = run(
        [
            "docker", "compose", "-p", project, "exec", "-T", "postgres",
            "psql", "-U", "postgres", "-d", "capstone", "-tAc",
            "SELECT string_agg(datname, ',' ORDER BY datname) FROM pg_database WHERE datname IN ('capstone','airflow','litellm','langfuse','agent');",
        ],
        check=False,
    )
    expected_dbs = "agent,airflow,capstone,langfuse,litellm"
    record("postgres 5 databases", res.stdout.strip() == expected_dbs, res.stdout.strip())

    # Verify agent_app cannot UPDATE erp.credit_requests (INSERT-only check)
    res = run(
        [
            "docker", "compose", "-p", project, "exec", "-T",
            "-e", f"PGPASSWORD={env.get('APP_DB_PASSWORD', '')}",
            "postgres",
            "psql", "-U", "agent_app", "-d", "capstone", "-c",
            "UPDATE erp.credit_requests SET status='approved' WHERE id='nonexistent';",
        ],
        check=False,
    )
    denied = res.returncode != 0 and "permission denied" in res.stderr.lower()
    record("postgres agent_app least-privilege (no UPDATE)", denied, res.stderr.strip().splitlines()[0] if res.stderr else "unexpected allow")

    # 2. MinIO: live + 3 buckets (verified directly via S3 HEAD)
    code, _, _ = http_json("GET", "http://127.0.0.1:28103/minio/health/live")
    record("minio health/live", code == 200, f"HTTP {code}")

    minio_user = env.get("MINIO_ROOT_USER", "vinminio")
    minio_pass = env.get("MINIO_ROOT_PASSWORD", "")
    expected_buckets = ["lake", "artifacts", "langfuse"]
    bucket_statuses = {
        b: s3_head_bucket("http://127.0.0.1:28103", b, minio_user, minio_pass)
        for b in expected_buckets
    }
    all_buckets_ok = all(st == 200 for st in bucket_statuses.values())
    record("minio 3 buckets", all_buckets_ok, f"statuses={bucket_statuses}")

    # 3. Qdrant: reject missing api-key, accept valid api-key
    code_no_key, _, _ = http_json("GET", "http://127.0.0.1:28107/collections")
    record("qdrant rejects missing api-key", code_no_key in (401, 403), f"HTTP {code_no_key}")

    code_ok, _, _ = http_json("GET", "http://127.0.0.1:28107/collections", headers={"api-key": qdrant_key})
    record("qdrant accepts valid api-key", code_ok == 200, f"HTTP {code_ok}")

    # 4. LiteLLM: health, 401 on bad key, virtual key chat (`llm`), embed (`embed` 384d), spend, `/metrics/`
    code, _, _ = http_json("GET", "http://127.0.0.1:28108/health/liveliness")
    record("litellm /health/liveliness", code == 200, f"HTTP {code}")

    code_bad, _, _ = http_json(
        "POST",
        "http://127.0.0.1:28108/v1/embeddings",
        headers={"Authorization": "Bearer sk-invalid-key-12345"},
        payload={"model": "embed", "input": "test"},
    )
    record("litellm rejects bad key (401)", code_bad == 401, f"HTTP {code_bad}")

    record("litellm virtual keys provisioned", bool(agent_vkey and pipeline_vkey), "agent-api & pipeline keys present")

    # Chat test via alias `llm`
    code_chat, raw_chat, chat_json = http_json(
        "POST",
        "http://127.0.0.1:28108/v1/chat/completions",
        headers={"Authorization": f"Bearer {agent_vkey or master_key}"},
        payload={
            "model": "llm",
            "messages": [{"role": "user", "content": "Trả lời đúng 2 từ tiếng Việt: Xin chào."}],
            "max_tokens": 64,
        },
        timeout=60,
    )
    chat_reply = ""
    if chat_json and chat_json.get("choices"):
        chat_reply = (chat_json["choices"][0].get("message") or {}).get("content", "").strip()
    record("litellm chat alias `llm`", code_chat == 200 and bool(chat_reply), f"HTTP {code_chat}, reply={chat_reply[:80]!r}")

    # Embedding test via alias `embed` (must be exactly 384 dims)
    code_emb, raw_emb, emb_json = http_json(
        "POST",
        "http://127.0.0.1:28108/v1/embeddings",
        headers={"Authorization": f"Bearer {pipeline_vkey or master_key}"},
        payload={"model": "embed", "input": ["Chính sách phê duyệt hạn mức tín dụng"]},
        timeout=60,
    )
    dim = 0
    if emb_json and emb_json.get("data"):
        vec = emb_json["data"][0].get("embedding") or []
        dim = len(vec)
    record("litellm embed alias `embed` (384 dims)", code_emb == 200 and dim == 384, f"HTTP {code_emb}, dim={dim}")

    # Check spend/usage tracking in LiteLLM DB (LiteLLM batches spend logs; wait briefly if needed)
    spend_count = 0
    for _ in range(6):
        res = run(
            [
                "docker", "compose", "-p", project, "exec", "-T", "postgres",
                "psql", "-U", "postgres", "-d", "litellm", "-tAc",
                "SELECT count(*) FROM \"LiteLLM_SpendLogs\";",
            ],
            check=False,
        )
        if res.returncode == 0 and res.stdout.strip().isdigit():
            spend_count = int(res.stdout.strip())
            if spend_count > 0:
                break
        time.sleep(5)
    record("litellm spend/usage logged in DB", spend_count > 0, f"LiteLLM_SpendLogs rows={spend_count}")

    # Prometheus metrics endpoint (trailing slash!)
    code_m, raw_m, _ = http_json("GET", "http://127.0.0.1:28108/metrics/")
    has_litellm_metrics = code_m == 200 and ("litellm_" in raw_m)
    record("litellm /metrics/ has litellm_*", has_litellm_metrics, f"HTTP {code_m}, bytes={len(raw_m)}")

    # Capture compose ps summary
    ps_res = run(["docker", "compose", "-p", project, "ps", "-a"], check=False)
    logs.append("\n--- docker compose ps -a ---")
    logs.append(ps_res.stdout.strip())

    # Write sanitized evidence
    EVIDENCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    clean_text = sanitize("\n".join(logs) + "\n", secret_values)
    EVIDENCE_FILE.write_text(clean_text, encoding="utf-8")
    print(f"\n[cp1] Evidence written to {EVIDENCE_FILE.relative_to(ROOT)}")

    if failures:
        print(f"[cp1] FAILED ({len(failures)} check(s)):", file=sys.stderr)
        for f in failures:
            print(f"  - {f}", file=sys.stderr)
        return 1

    print("[cp1] ALL CHECKS PASSED!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
