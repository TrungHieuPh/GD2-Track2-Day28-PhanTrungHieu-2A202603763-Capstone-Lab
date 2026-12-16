#!/usr/bin/env python3
"""CP6 (Observability: Prometheus 10/10 + SLO alerts + Grafana >=12 panels + Langfuse traces)."""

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
EVIDENCE_FILE = ROOT / "evidence" / "cp6-obs.txt"

PROM_URL = "http://127.0.0.1:28106"
GRAFANA_URL = "http://127.0.0.1:28105"
LANGFUSE_URL = "http://127.0.0.1:28109"
AGENT_URL = "http://127.0.0.1:28101"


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
    timeout: int = 30,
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


def main() -> int:
    env = parse_env(ENV_FILE)
    project = env.get("COMPOSE_PROJECT_NAME", "vin-day28")
    logs: list[str] = []
    failures: list[str] = []

    def record(title: str, ok: bool, detail: str) -> None:
        status = "PASS" if ok else "FAIL"
        line = f"[{status}] {title}: {detail}"
        print(line, flush=True)
        logs.append(line)
        if not ok:
            failures.append(f"{title}: {detail}")

    ts = datetime.datetime.now(datetime.timezone.utc).isoformat()
    logs.append(f"=== CP6 Observability Verification ({ts}) ===")

    # 1. Prometheus 10/10 targets UP (wait up to 30s for first scrape cycle)
    active_targets = []
    up_targets = []
    for _ in range(10):
        c, body, _ = http_json("GET", f"{PROM_URL}/api/v1/targets")
        active_targets = ((body or {}).get("data") or {}).get("activeTargets", []) if isinstance(body, dict) else []
        up_targets = [t for t in active_targets if t.get("health") == "up"]
        if len(active_targets) >= 10 and len(up_targets) == len(active_targets):
            break
        time.sleep(3)
    target_summary = {t.get("labels", {}).get("job"): t.get("health") for t in active_targets}
    record(
        "Prometheus 10/10 targets UP",
        len(active_targets) >= 10 and len(up_targets) == len(active_targets),
        f"{len(up_targets)}/{len(active_targets)} UP -> {target_summary}",
    )

    # 2. SLO rules loaded in Prometheus
    c_r, r_body, _ = http_json("GET", f"{PROM_URL}/api/v1/rules")
    groups = ((r_body or {}).get("data") or {}).get("groups", []) if isinstance(r_body, dict) else []
    rule_names = [r.get("name") for g in groups for r in g.get("rules", [])]
    expected_rules = {"day28:agent_availability_1h", "day28:agent_latency_p95_5m", "PipelineStalled", "ScrapeDown"}
    record(
        "Prometheus SLO recording & alert rules loaded",
        c_r == 200 and expected_rules.issubset(set(rule_names)),
        f"rules={rule_names}",
    )

    # 3. Grafana healthy + provisioned dashboard >= 12 panels + Prometheus datasource queryable
    c_g, _, _ = http_json("GET", f"{GRAFANA_URL}/api/health")
    gf_auth = base64.b64encode(f"admin:{env['ANALYST_PASSWORD']}".encode("utf-8")).decode("ascii")
    gf_hdr = {"Authorization": f"Basic {gf_auth}"}
    c_db, db_body, _ = http_json("GET", f"{GRAFANA_URL}/api/dashboards/uid/vin-day28-overview", headers=gf_hdr)
    panels = ((db_body or {}).get("dashboard") or {}).get("panels", []) if isinstance(db_body, dict) else []
    record(
        "Grafana dashboard provisioned (>=12 panels)",
        c_g == 200 and c_db == 200 and len(panels) >= 12,
        f"health={c_g}, dashboard={c_db}, panels={len(panels)}",
    )

    # 4. Trigger real chat to generate Langfuse trace + tool span, then query Langfuse API
    c_l, b_l, _ = http_json("POST", f"{AGENT_URL}/auth/login", payload={"username": "analyst", "password": env["ANALYST_PASSWORD"]})
    tid = f"cp6-trace-{int(time.time())}"
    if c_l == 200:
        http_json(
            "POST",
            f"{AGENT_URL}/chat",
            headers={"Authorization": f"Bearer {b_l['access_token']}"},
            payload={"message": "Hạn mức tín dụng của C-1001 là bao nhiêu?", "thread_id": tid},
            timeout=90,
        )
    lf_auth = base64.b64encode(f"{env['LANGFUSE_PUBLIC_KEY']}:{env['LANGFUSE_SECRET_KEY']}".encode("utf-8")).decode("ascii")
    lf_hdr = {"Authorization": f"Basic {lf_auth}"}
    c_tr = 0
    traces = []
    obs_names: list[str] = []
    has_tool_span = False
    for _ in range(12):
        c_tr, tr_body, _ = http_json("GET", f"{LANGFUSE_URL}/api/public/traces?sessionId=analyst:{tid}&limit=5", headers=lf_hdr)
        traces = (tr_body or {}).get("data", []) if isinstance(tr_body, dict) else []
        if traces:
            tr_id = traces[0]["id"]
            _, obs_body, _ = http_json("GET", f"{LANGFUSE_URL}/api/public/observations?traceId={tr_id}&limit=20", headers=lf_hdr)
            obs = (obs_body or {}).get("data", []) if isinstance(obs_body, dict) else []
            obs_names = [o.get("name", "") for o in obs]
            has_tool_span = any(n.startswith("tool:") for n in obs_names)
            if has_tool_span:
                break
        time.sleep(2)
    record(
        "Langfuse trace agent-chat with tool spans recorded",
        c_tr == 200 and len(traces) >= 1 and has_tool_span,
        f"traces={len(traces)}, observations={obs_names}",
    )

    # 5. Live Alert test: stop pipeline -> wait for ScrapeDown pending/firing -> start pipeline -> clears!
    subprocess.run(["docker", "compose", "-p", project, "stop", "pipeline"], cwd=ROOT, check=True, capture_output=True)
    alert_triggered = False
    triggered_state = "none"
    for _ in range(18):
        _, al_body, _ = http_json("GET", f"{PROM_URL}/api/v1/alerts")
        alerts = ((al_body or {}).get("data") or {}).get("alerts", []) if isinstance(al_body, dict) else []
        for a in alerts:
            if a.get("labels", {}).get("alertname") == "ScrapeDown" and a.get("labels", {}).get("job") == "pipeline":
                triggered_state = a.get("state", "")
                if triggered_state in ("pending", "firing"):
                    alert_triggered = True
                    break
        if alert_triggered:
            break
        time.sleep(5)

    subprocess.run(["docker", "compose", "-p", project, "start", "pipeline"], cwd=ROOT, check=True, capture_output=True)
    alert_cleared = False
    for _ in range(18):
        _, al_body, _ = http_json("GET", f"{PROM_URL}/api/v1/alerts")
        alerts = ((al_body or {}).get("data") or {}).get("alerts", []) if isinstance(al_body, dict) else []
        still_down = any(
            a.get("labels", {}).get("alertname") == "ScrapeDown" and a.get("labels", {}).get("job") == "pipeline"
            for a in alerts
        )
        if not still_down:
            alert_cleared = True
            break
        time.sleep(5)

    record(
        "Alert test: stop pipeline -> ScrapeDown triggers -> restart -> clears",
        alert_triggered and alert_cleared,
        f"triggered={alert_triggered} (state={triggered_state}), cleared={alert_cleared}",
    )

    ps_res = subprocess.run(
        ["docker", "compose", "-p", project, "--profile", "core", "--profile", "data", "--profile", "agents", "--profile", "observability", "ps", "-a"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    logs.append("\n--- docker compose ps -a ---")
    logs.append(ps_res.stdout.strip())

    EVIDENCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE_FILE.write_text("\n".join(logs) + "\n", encoding="utf-8")
    print(f"\n[cp6] Evidence written to {EVIDENCE_FILE.relative_to(ROOT)}")

    if failures:
        print(f"[cp6] FAILED ({len(failures)} check(s)):", file=sys.stderr)
        for f in failures:
            print(f"  - {f}", file=sys.stderr)
        return 1

    print("[cp6] ALL CHECKS PASSED!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
