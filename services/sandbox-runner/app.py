"""Hardened Sandbox Runner (internal only, Bearer SANDBOX_TOKEN).

Executes untrusted Python code inside an ephemeral, networkless, read-only,
non-root, capability-dropped Docker container (gVisor `runsc` when supported,
otherwise hardened `runc`).
"""

from __future__ import annotations

import hmac
import os
import time
from typing import Any

import docker
from docker.errors import APIError, NotFound
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

SANDBOX_TOKEN = os.environ["SANDBOX_TOKEN"]
SANDBOX_IMAGE = os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
SANDBOX_TIMEOUT = int(os.environ.get("SANDBOX_TIMEOUT_SECONDS", "10"))
MAX_STDOUT = 4000
MAX_STDERR = 2000

SANDBOX_RUNS = Counter(
    "day28_sandbox_runs_total",
    "Total sandbox execution runs by outcome",
    ["outcome"],
)

app = FastAPI(title="vin-day28-sandbox-runner", version="1.0.0")


class RunRequest(BaseModel):
    code: str = Field(..., min_length=1, max_length=8000)


def require_sandbox_token(authorization: str | None = Header(default=None)) -> None:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    tok = authorization.split(" ", 1)[1].strip()
    if not hmac.compare_digest(tok, SANDBOX_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid sandbox token")


def _docker_client() -> docker.DockerClient:
    return docker.from_env()


def _detect_runtime(cli: docker.DockerClient) -> str:
    try:
        info = cli.info()
        runtimes = info.get("Runtimes") or {}
        if "runsc" in runtimes:
            return "runsc"
    except Exception:
        pass
    return "runc"


def _run_ephemeral(code: str, timeout: int = SANDBOX_TIMEOUT) -> dict[str, Any]:
    cli = _docker_client()
    runtime = _detect_runtime(cli)
    container = None
    t0 = time.monotonic()
    timed_out = False
    exit_code = -1
    oom_killed = False
    actual_runtime = runtime

    try:
        container = cli.containers.create(
            image=SANDBOX_IMAGE,
            command=["python", "-I", "-c", code],
            network_mode="none",
            read_only=True,
            cap_drop=["ALL"],
            security_opt=["no-new-privileges:true"],
            user="65534:65534",
            pids_limit=64,
            mem_limit="128m",
            memswap_limit="128m",
            nano_cpus=500_000_000,
            tmpfs={"/tmp": "rw,noexec,nosuid,size=32m"},
            runtime=runtime,
            environment={"PYTHONDONTWRITEBYTECODE": "1", "HOME": "/tmp"},
        )
        container.start()
        try:
            wait_res = container.wait(timeout=timeout)
            exit_code = int(wait_res.get("StatusCode", -1))
        except Exception:
            timed_out = True
            exit_code = 137
            try:
                container.kill()
            except Exception:
                pass

        container.reload()
        attrs = container.attrs or {}
        state = attrs.get("State") or {}
        oom_killed = bool(state.get("OOMKilled", False))
        actual_runtime = (attrs.get("HostConfig") or {}).get("Runtime") or runtime

        stdout = container.logs(stdout=True, stderr=False).decode("utf-8", errors="replace")[:MAX_STDOUT]
        stderr = container.logs(stdout=False, stderr=True).decode("utf-8", errors="replace")[:MAX_STDERR]
    finally:
        if container is not None:
            try:
                container.remove(force=True)
            except (NotFound, APIError, Exception):
                pass

    elapsed = round(time.monotonic() - t0, 3)
    if timed_out:
        outcome = "timeout"
    elif exit_code == 0:
        outcome = "ok"
    else:
        outcome = "error"
    SANDBOX_RUNS.labels(outcome=outcome).inc()

    return {
        "exit_code": exit_code,
        "timed_out": timed_out,
        "stdout": stdout,
        "stderr": stderr,
        "oom_killed": oom_killed,
        "runtime": actual_runtime,
        "seconds": elapsed,
    }


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe", dependencies=[Depends(require_sandbox_token)])
def probe() -> dict[str, str]:
    res = _run_ephemeral("import platform; print(platform.release())", timeout=10)
    return {
        "kernel": res["stdout"].strip() or "unknown",
        "runtime": res["runtime"],
    }


@app.post("/run", dependencies=[Depends(require_sandbox_token)])
def run_code(req: RunRequest) -> dict[str, Any]:
    return _run_ephemeral(req.code, timeout=SANDBOX_TIMEOUT)
