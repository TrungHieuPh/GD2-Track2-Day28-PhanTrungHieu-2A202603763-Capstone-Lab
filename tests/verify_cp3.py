#!/usr/bin/env python3
"""CP3 (Lakehouse + Data Contract + Airflow + OpenLineage + Qdrant) verification script.

Verifies all 5 mandatory CP3 self-checks in guides/PHASES.md:
  1. Source update -> gold_version increments & GET /facts/<id> reflects new credit_vnd.
  2. Segment cap violation -> Airflow DAG fails at contract_check (422, no retry),
     silver_to_gold = upstream_failed, Gold unchanged, quarantine recorded;
     fix source -> DAG turns green & publishes new Gold.
  3. Delete customer -> disappears from Gold.
  4. Replay bronze twice -> bronze row count unchanged (idempotent).
  5. Semantic search on Qdrant `docs`: "Ai được phê duyệt hạn mức tín dụng?" returns credit approval doc.
"""

from __future__ import annotations

import base64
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
EVIDENCE_FILE = ROOT / "evidence" / "cp3-lakehouse.txt"

PIPELINE_URL = "http://127.0.0.1:28116"
AIRFLOW_URL = "http://127.0.0.1:28102"
QDRANT_URL = "http://127.0.0.1:28107"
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


def run(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=check)


def http_json(
    method: str,
    url: str,
    headers: dict[str, str] | None = None,
    payload: dict | None = None,
    timeout: int = 60,
) -> tuple[int, dict | list | None, str]:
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


def airflow_headers(password: str) -> dict[str, str]:
    tok = base64.b64encode(f"admin:{password}".encode("utf-8")).decode("ascii")
    return {"Authorization": f"Basic {tok}", "Content-Type": "application/json"}


def trigger_and_wait_dag(
    dag_id: str,
    af_hdrs: dict[str, str],
    conf: dict | None = None,
    timeout: int = 120,
) -> tuple[str, dict[str, str]]:
    run_id = f"verify_{dag_id}_{int(time.time() * 1000)}"
    code, body, raw = http_json(
        "POST",
        f"{AIRFLOW_URL}/api/v1/dags/{dag_id}/dagRuns",
        headers=af_hdrs,
        payload={"dag_run_id": run_id, "conf": conf or {}},
    )
    if code not in (200, 201):
        raise RuntimeError(f"Failed triggering {dag_id}: HTTP {code} {raw}")

    deadline = time.time() + timeout
    state = "queued"
    while time.time() < deadline:
        _, info, _ = http_json(
            "GET",
            f"{AIRFLOW_URL}/api/v1/dags/{dag_id}/dagRuns/{run_id}",
            headers=af_hdrs,
        )
        state = (info or {}).get("state", "unknown") if isinstance(info, dict) else "unknown"
        if state in ("success", "failed"):
            break
        time.sleep(2)

    _, ti_data, _ = http_json(
        "GET",
        f"{AIRFLOW_URL}/api/v1/dags/{dag_id}/dagRuns/{run_id}/taskInstances",
        headers=af_hdrs,
    )
    tasks = {
        ti["task_id"]: ti.get("state", "unknown")
        for ti in ((ti_data or {}).get("task_instances", []) if isinstance(ti_data, dict) else [])
    }
    return state, tasks


def psql_exec(project: str, sql: str) -> str:
    res = run(
        [
            "docker", "compose", "-p", project, "exec", "-T", "postgres",
            "psql", "-U", "postgres", "-d", "capstone", "-tAc", sql,
        ],
        check=True,
    )
    return res.stdout.strip()


def main() -> int:
    env = parse_env(ENV_FILE)
    vkeys = parse_env(KEYS_FILE)
    project = env.get("COMPOSE_PROJECT_NAME", "vin-day28")
    p_hdrs = {"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"}
    af_hdrs = airflow_headers(env["ANALYST_PASSWORD"])
    q_hdrs = {"api-key": env["QDRANT_API_KEY"]}
    embed_key = vkeys.get("LITELLM_PIPELINE_KEY") or env["LITELLM_MASTER_KEY"]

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
    logs.append(f"=== CP3 Lakehouse + Airflow + Qdrant Verification ({ts}) ===")

    # Wait until Airflow recognizes both DAGs
    for _ in range(30):
        c1, _, _ = http_json("GET", f"{AIRFLOW_URL}/api/v1/dags/cdc_lakehouse", headers=af_hdrs)
        c2, _, _ = http_json("GET", f"{AIRFLOW_URL}/api/v1/dags/docs_rag_pipeline", headers=af_hdrs)
        if c1 == 200 and c2 == 200:
            break
        time.sleep(2)

    # Ensure initial CDC & Docs DAGs run cleanly
    st_cdc, tasks_cdc = trigger_and_wait_dag("cdc_lakehouse", af_hdrs, conf={"force": True}, timeout=150)
    record("airflow initial cdc_lakehouse run", st_cdc == "success", f"state={st_cdc}, tasks={tasks_cdc}")

    st_docs, tasks_docs = trigger_and_wait_dag("docs_rag_pipeline", af_hdrs, conf={"force": True}, timeout=180)
    record("airflow initial docs_rag_pipeline run", st_docs == "success", f"state={st_docs}, tasks={tasks_docs}")

    _, pub0, _ = http_json("GET", f"{PIPELINE_URL}/publication", headers=p_hdrs)
    v0 = int((pub0 or {}).get("gold_version", -1)) if isinstance(pub0, dict) else -1
    record("initial Gold publication exists", v0 >= 0, f"gold_version={v0}, manifest={pub0}")

    # ------------------------------------------------------------------
    # Check 1: Update source credit_vnd -> gold_version increases & /facts/<id> changes
    # ------------------------------------------------------------------
    orig_row = psql_exec(project, "SELECT credit_vnd, segment FROM crm.accounts WHERE id='C-1002';")
    orig_credit, seg = orig_row.split("|")
    orig_credit_i = int(orig_credit)
    cap = {"sme": 400_000_000, "mid": 2_000_000_000, "enterprise": 10_000_000_000}[seg]
    new_credit = orig_credit_i - 2_000_000 if orig_credit_i + 2_000_000 > cap else orig_credit_i + 2_000_000

    psql_exec(project, f"UPDATE crm.accounts SET credit_vnd={new_credit}, updated_at=NOW() WHERE id='C-1002';")
    time.sleep(3)
    st1, tasks1 = trigger_and_wait_dag("cdc_lakehouse", af_hdrs, timeout=120)
    _, pub1, _ = http_json("GET", f"{PIPELINE_URL}/publication", headers=p_hdrs)
    v1 = int((pub1 or {}).get("gold_version", -1)) if isinstance(pub1, dict) else -1
    _, fact1, _ = http_json("GET", f"{PIPELINE_URL}/facts/C-1002", headers=p_hdrs)
    fact_credit = (fact1 or {}).get("credit_vnd") if isinstance(fact1, dict) else None
    record(
        "1. source update -> gold_version increments & /facts/C-1002 updates",
        st1 == "success" and v1 > v0 and fact_credit == new_credit,
        f"v{v0}->v{v1}, credit_vnd={orig_credit_i}->{fact_credit}",
    )

    # ------------------------------------------------------------------
    # Check 2: Violate segment cap -> contract_check FAIL (422, no retry),
    #          silver_to_gold=upstream_failed, Gold unchanged, quarantine exists;
    #          fix source -> DAG green & Gold publishes!
    # ------------------------------------------------------------------
    bad_credit = cap + 500_000_000
    psql_exec(project, f"UPDATE crm.accounts SET credit_vnd={bad_credit}, updated_at=NOW() WHERE id='C-1002';")
    time.sleep(3)
    st_bad, tasks_bad = trigger_and_wait_dag("cdc_lakehouse", af_hdrs, timeout=120)
    _, pub_after_bad, _ = http_json("GET", f"{PIPELINE_URL}/publication", headers=p_hdrs)
    v_after_bad = int((pub_after_bad or {}).get("gold_version", -1)) if isinstance(pub_after_bad, dict) else -1
    _, fact_bad, _ = http_json("GET", f"{PIPELINE_URL}/facts/C-1002", headers=p_hdrs)
    fact_credit_bad = (fact_bad or {}).get("credit_vnd") if isinstance(fact_bad, dict) else None

    # Check quarantine recorded in MinIO via pipeline container boto3 or lineage FAIL event
    _, lin_data, _ = http_json("GET", f"{PIPELINE_URL}/lineage/events?limit=10", headers=p_hdrs)
    has_quarantine_fail = any(
        ev.get("eventType") == "FAIL" and ev.get("job", {}).get("name") == "pipeline.contract"
        for ev in ((lin_data or {}).get("events", []) if isinstance(lin_data, dict) else [])
    )
    record(
        "2a. cap violation -> contract_check failed, silver_to_gold upstream_failed, Gold unchanged",
        (
            st_bad == "failed"
            and tasks_bad.get("contract_check") == "failed"
            and tasks_bad.get("silver_to_gold") == "upstream_failed"
            and v_after_bad == v1
            and fact_credit_bad == new_credit
            and has_quarantine_fail
        ),
        f"state={st_bad}, tasks={tasks_bad}, gold_v={v_after_bad} (still {v1}), fact_credit={fact_credit_bad}, quarantine_fail_event={has_quarantine_fail}",
    )

    # Fix back to valid original value -> DAG turns green and publishes
    psql_exec(project, f"UPDATE crm.accounts SET credit_vnd={orig_credit_i}, updated_at=NOW() WHERE id='C-1002';")
    time.sleep(3)
    st_fix, tasks_fix = trigger_and_wait_dag("cdc_lakehouse", af_hdrs, timeout=120)
    _, pub_fix, _ = http_json("GET", f"{PIPELINE_URL}/publication", headers=p_hdrs)
    v_fix = int((pub_fix or {}).get("gold_version", -1)) if isinstance(pub_fix, dict) else -1
    _, fact_fix, _ = http_json("GET", f"{PIPELINE_URL}/facts/C-1002", headers=p_hdrs)
    record(
        "2b. fix source -> DAG green & Gold publishes restored value",
        st_fix == "success" and v_fix > v1 and (fact_fix or {}).get("credit_vnd") == orig_credit_i,
        f"state={st_fix}, v{v1}->v{v_fix}, credit_vnd={(fact_fix or {}).get('credit_vnd')}",
    )

    # ------------------------------------------------------------------
    # Check 3: Insert + delete temp customer C-9999 -> disappears from Gold
    # ------------------------------------------------------------------
    psql_exec(
        project,
        "INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd) "
        "VALUES ('C-9999', 'Công ty TNHH Kiểm Thử Xóa', 'Hà Nội', 'sme', 'active', 100000000) "
        "ON CONFLICT (id) DO UPDATE SET credit_vnd=100000000;",
    )
    time.sleep(3)
    trigger_and_wait_dag("cdc_lakehouse", af_hdrs, timeout=120)
    c_before_del, _, _ = http_json("GET", f"{PIPELINE_URL}/facts/C-9999", headers=p_hdrs)

    psql_exec(project, "DELETE FROM crm.accounts WHERE id='C-9999';")
    time.sleep(3)
    st_del, _ = trigger_and_wait_dag("cdc_lakehouse", af_hdrs, timeout=120)
    c_after_del, _, _ = http_json("GET", f"{PIPELINE_URL}/facts/C-9999", headers=p_hdrs)
    record(
        "3. delete customer -> disappears from Gold",
        c_before_del == 200 and st_del == "success" and c_after_del == 404,
        f"before_delete=HTTP {c_before_del}, after_delete=HTTP {c_after_del}",
    )

    # ------------------------------------------------------------------
    # Check 4: Replay bronze twice -> row count unchanged (idempotent)
    # ------------------------------------------------------------------
    _, tbl_before, _ = http_json("GET", f"{PIPELINE_URL}/tables", headers=p_hdrs)
    rows_before = ((tbl_before or {}).get("tables") or {}).get("bronze/cdc", {}).get("rows", -1)
    _, r_rep1, _ = http_json("POST", f"{PIPELINE_URL}/steps/bronze", headers=p_hdrs, payload={"airflow_run_id": "replay-1"})
    _, r_rep2, _ = http_json("POST", f"{PIPELINE_URL}/steps/bronze", headers=p_hdrs, payload={"airflow_run_id": "replay-2"})
    _, tbl_after, _ = http_json("GET", f"{PIPELINE_URL}/tables", headers=p_hdrs)
    rows_after = ((tbl_after or {}).get("tables") or {}).get("bronze/cdc", {}).get("rows", -2)
    record(
        "4. replay bronze twice -> row count unchanged",
        rows_before > 0 and rows_before == rows_after and not (r_rep1 or {}).get("changed") and not (r_rep2 or {}).get("changed"),
        f"bronze_rows={rows_before}->{rows_after}, replay1={r_rep1}, replay2={r_rep2}",
    )

    # ------------------------------------------------------------------
    # Check 5: Qdrant semantic search "Ai được phê duyệt hạn mức tín dụng?"
    #          + verify RBAC filter excludes analyst-only doc for viewer
    # ------------------------------------------------------------------
    c_emb, emb_json, _ = http_json(
        "POST",
        f"{LITELLM_URL}/v1/embeddings",
        headers={"Authorization": f"Bearer {embed_key}"},
        payload={"model": "embed", "input": ["Ai được phê duyệt hạn mức tín dụng?"]},
    )
    vec = (emb_json or {}).get("data", [{}])[0].get("embedding", []) if isinstance(emb_json, dict) else []
    c_q, q_res, _ = http_json(
        "POST",
        f"{QDRANT_URL}/collections/docs/points/search",
        headers=q_hdrs,
        payload={
            "vector": vec,
            "limit": 3,
            "with_payload": True,
            "filter": {"must": [{"key": "min_role", "match": {"any": ["viewer"]}}]},
        },
    )
    hits = (q_res or {}).get("result", []) if isinstance(q_res, dict) else []
    top_ids = [h.get("payload", {}).get("doc_id") for h in hits]
    top_roles = [h.get("payload", {}).get("min_role") for h in hits]
    credit_hit = any(doc_id and doc_id.startswith("DOC-CREDIT-") for doc_id in top_ids)
    rbac_clean = all(r == "viewer" for r in top_roles)
    record(
        "5. Qdrant semantic search returns credit doc & enforces min_role filter",
        c_emb == 200 and c_q == 200 and credit_hit and rbac_clean,
        f"top_ids={top_ids}, roles={top_roles}",
    )

    # Check OpenLineage events present
    _, lin_all, _ = http_json("GET", f"{PIPELINE_URL}/lineage/events?limit=20", headers=p_hdrs)
    lin_count = (lin_all or {}).get("count", 0) if isinstance(lin_all, dict) else 0
    record("OpenLineage events recorded in MinIO", lin_count >= 5, f"recent_events={lin_count}")

    ps_res = run(["docker", "compose", "-p", project, "--profile", "core", "--profile", "data", "ps", "-a"], check=False)
    logs.append("\n--- docker compose ps -a ---")
    logs.append(ps_res.stdout.strip())

    EVIDENCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE_FILE.write_text("\n".join(logs) + "\n", encoding="utf-8")
    print(f"\n[cp3] Evidence written to {EVIDENCE_FILE.relative_to(ROOT)}")

    if failures:
        print(f"[cp3] FAILED ({len(failures)} check(s)):", file=sys.stderr)
        for f in failures:
            print(f"  - {f}", file=sys.stderr)
        return 1

    print("[cp3] ALL CHECKS PASSED!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
