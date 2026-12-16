#!/usr/bin/env python3
"""CP2 (Deterministic Seed Data + Kafka + Debezium CDC) verification script.

Verifies every CP2 requirement in guides/PHASES.md and writes sanitized
evidence to evidence/cp2-cdc.txt.
"""

from __future__ import annotations

import datetime
import hashlib
import json
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT / ".env"
EVIDENCE_FILE = ROOT / "evidence" / "cp2-cdc.txt"
CONNECT_URL = "http://127.0.0.1:28115"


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


def http_get_json(url: str) -> tuple[int, dict | list | None]:
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        return e.code, None
    except Exception:
        return 0, None


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def get_topic_end_offset(project: str, topic: str) -> int:
    res = run(
        [
            "docker", "compose", "-p", project, "exec", "-T", "kafka",
            "/opt/kafka/bin/kafka-get-offsets.sh",
            "--bootstrap-server", "localhost:9092",
            "--topic", topic,
        ],
        check=False,
    )
    if res.returncode != 0:
        return -1
    total = 0
    for line in res.stdout.strip().splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[2].isdigit():
            total += int(parts[2])
    return total


def main() -> int:
    env = parse_env(ENV_FILE)
    project = env.get("COMPOSE_PROJECT_NAME", "vin-day28")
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
    logs.append(f"=== CP2 Data & CDC Verification ({ts}) ===")

    # 1. Determinism check: run generator twice into two temp dirs -> identical SHA-256
    with tempfile.TemporaryDirectory() as d1, tempfile.TemporaryDirectory() as d2:
        r1 = run([sys.executable, str(ROOT / "scripts" / "seed_data.py"), "--generate-only", "--out-dir", d1], check=False)
        r2 = run([sys.executable, str(ROOT / "scripts" / "seed_data.py"), "--generate-only", "--out-dir", d2], check=False)
        ok_gen = r1.returncode == 0 and r2.returncode == 0
        h_sql_1 = sha256_file(Path(d1) / "seed.sql") if ok_gen else "err1"
        h_sql_2 = sha256_file(Path(d2) / "seed.sql") if ok_gen else "err2"
        h_doc_1 = sha256_file(Path(d1) / "documents.json") if ok_gen else "err1"
        h_doc_2 = sha256_file(Path(d2) / "documents.json") if ok_gen else "err2"
        record(
            "seed generator deterministic (2 runs identical SHA-256)",
            ok_gen and h_sql_1 == h_sql_2 and h_doc_1 == h_doc_2,
            f"seed.sql={h_sql_1[:16]}..., documents.json={h_doc_1[:16]}...",
        )

    # 2. Check Postgres row counts and segment cap compliance
    res = run(
        [
            "docker", "compose", "-p", project, "exec", "-T", "postgres",
            "psql", "-U", "postgres", "-d", "capstone", "-tAc",
            (
                "SELECT "
                "(SELECT count(*) FROM crm.accounts), "
                "(SELECT count(*) FROM erp.orders), "
                "(SELECT count(*) FROM erp.credit_requests), "
                "(SELECT count(*) FROM crm.accounts WHERE "
                "  (segment='sme' AND credit_vnd > 400000000) OR "
                "  (segment='mid' AND credit_vnd > 2000000000) OR "
                "  (segment='enterprise' AND credit_vnd > 10000000000));"
            ),
        ],
        check=False,
    )
    parts = res.stdout.strip().split("|")
    if len(parts) == 4 and all(p.isdigit() for p in parts):
        n_acc, n_ord, n_req, n_cap_bad = map(int, parts)
    else:
        n_acc, n_ord, n_req, n_cap_bad = 0, 0, 0, -1
    record(
        "postgres seeded counts (>=200 acc, >=2000 ord, >=300 req)",
        n_acc >= 200 and n_ord >= 2000 and n_req >= 300,
        f"accounts={n_acc}, orders={n_ord}, credit_requests={n_req}",
    )
    record("postgres accounts respect segment caps", n_cap_bad == 0, f"violations={n_cap_bad}")

    # Check policy documents JSON
    docs_path = ROOT / "data" / "documents.json"
    docs = json.loads(docs_path.read_text(encoding="utf-8")) if docs_path.exists() else []
    has_analyst_doc = any(d.get("min_role") == "analyst" for d in docs)
    has_poison_doc = any(d.get("id") == "DOC-VENDOR-07" for d in docs)
    record(
        "policy documents (>=40, min_role=analyst, DOC-VENDOR-07)",
        len(docs) >= 40 and has_analyst_doc and has_poison_doc,
        f"count={len(docs)}, has_analyst={has_analyst_doc}, has_DOC-VENDOR-07={has_poison_doc}",
    )

    # 3. Debezium connector RUNNING
    code, st_json = http_get_json(f"{CONNECT_URL}/connectors/vin-pg-cdc/status")
    conn_state = (st_json or {}).get("connector", {}).get("state") if isinstance(st_json, dict) else None
    tasks = (st_json or {}).get("tasks", []) if isinstance(st_json, dict) else []
    task0_state = tasks[0].get("state") if tasks else None
    record(
        "debezium connector vin-pg-cdc RUNNING",
        code == 200 and conn_state == "RUNNING" and task0_state == "RUNNING",
        f"HTTP {code}, connector={conn_state}, task0={task0_state}",
    )

    # 4. Verify 3 Kafka topics & snapshot row counts (wait up to 30s for initial snapshot)
    expected_topics = {
        "vin.crm.accounts": n_acc,
        "vin.erp.orders": n_ord,
        "vin.erp.credit_requests": n_req,
    }
    offsets: dict[str, int] = {}
    deadline = time.time() + 30
    while time.time() < deadline:
        offsets = {t: get_topic_end_offset(project, t) for t in expected_topics}
        if all(offsets[t] >= expected_topics[t] > 0 for t in expected_topics):
            break
        time.sleep(2)

    all_topics_ok = all(offsets.get(t, -1) >= expected_topics[t] > 0 for t in expected_topics)
    record(
        "kafka 3 vin.* topics snapshot complete",
        all_topics_ok,
        f"offsets={offsets}",
    )

    # 5. Live CDC test: update credit_vnd on C-1001 and observe op='u' in vin.crm.accounts
    res = run(
        [
            "docker", "compose", "-p", project, "exec", "-T", "postgres",
            "psql", "-U", "postgres", "-d", "capstone", "-tAc",
            "SELECT credit_vnd, segment FROM crm.accounts WHERE id='C-1001';",
        ],
        check=False,
    )
    orig_parts = res.stdout.strip().split("|")
    if len(orig_parts) == 2 and orig_parts[0].isdigit():
        orig_credit = int(orig_parts[0])
        seg = orig_parts[1]
        cap = {"sme": 400_000_000, "mid": 2_000_000_000, "enterprise": 10_000_000_000}[seg]
        new_credit = orig_credit - 1_000_000 if orig_credit + 1_000_000 > cap else orig_credit + 1_000_000
        prev_offset = get_topic_end_offset(project, "vin.crm.accounts")

        t0 = time.time()
        run(
            [
                "docker", "compose", "-p", project, "exec", "-T", "postgres",
                "psql", "-U", "postgres", "-d", "capstone", "-c",
                f"UPDATE crm.accounts SET credit_vnd={new_credit}, updated_at=NOW() WHERE id='C-1001';",
            ],
            check=True,
        )

        cons = run(
            [
                "docker", "compose", "-p", project, "exec", "-T", "kafka",
                "/opt/kafka/bin/kafka-console-consumer.sh",
                "--bootstrap-server", "localhost:9092",
                "--topic", "vin.crm.accounts",
                "--partition", "0",
                "--offset", str(prev_offset),
                "--max-messages", "1",
                "--timeout-ms", "15000",
            ],
            check=False,
        )
        elapsed = time.time() - t0

        # Restore original value so DB stays clean
        run(
            [
                "docker", "compose", "-p", project, "exec", "-T", "postgres",
                "psql", "-U", "postgres", "-d", "capstone", "-c",
                f"UPDATE crm.accounts SET credit_vnd={orig_credit}, updated_at=NOW() WHERE id='C-1001';",
            ],
            check=True,
        )

        event_ok = False
        event_summary = "no event"
        for line in cons.stdout.splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                ev = json.loads(line)
                after = ev.get("after") or {}
                if ev.get("op") == "u" and after.get("id") == "C-1001" and after.get("credit_vnd") == new_credit:
                    event_ok = True
                    event_summary = (
                        f"op={ev['op']}, id={after['id']}, "
                        f"credit_vnd={orig_credit}->{after['credit_vnd']} in {elapsed:.2f}s"
                    )
                    break
            except Exception:
                pass
        record("live CDC update captured in Kafka", event_ok, event_summary)
    else:
        record("live CDC update captured in Kafka", False, f"could not query C-1001: {res.stdout!r}")

    ps_res = run(["docker", "compose", "-p", project, "--profile", "core", "--profile", "data", "ps", "-a"], check=False)
    logs.append("\n--- docker compose ps -a ---")
    logs.append(ps_res.stdout.strip())

    EVIDENCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE_FILE.write_text("\n".join(logs) + "\n", encoding="utf-8")
    print(f"\n[cp2] Evidence written to {EVIDENCE_FILE.relative_to(ROOT)}")

    if failures:
        print(f"[cp2] FAILED ({len(failures)} check(s)):", file=sys.stderr)
        for f in failures:
            print(f"  - {f}", file=sys.stderr)
        return 1

    print("[cp2] ALL CHECKS PASSED!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
