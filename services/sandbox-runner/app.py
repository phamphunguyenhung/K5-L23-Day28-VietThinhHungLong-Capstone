# @status: ACTIVE_SSOT
# @ttl: permanent
# @owner: agent-07
# @created: 2026-12-15
# @expires: never
"""Ephemeral Python sandbox runner using Docker SDK with strict isolation."""

from __future__ import annotations

import hmac
import logging
import os
import platform
import time
from typing import Any

import docker
from docker.errors import DockerException, NotFound
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field
from requests.exceptions import ConnectionError as RequestsConnectionError
from requests.exceptions import ReadTimeout as RequestsReadTimeout

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))
logger = logging.getLogger("sandbox-runner")

SANDBOX_TOKEN = os.environ.get("SANDBOX_TOKEN", "")
SANDBOX_IMAGE = os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
SANDBOX_RUNTIME = os.environ.get("SANDBOX_RUNTIME", "runc")
SANDBOX_TIMEOUT = float(os.environ.get("SANDBOX_TIMEOUT", "10"))
STDOUT_MAX_CHARS = 4000
STDERR_MAX_CHARS = 2000

SANDBOX_RUNS_TOTAL = Counter(
    "day28_sandbox_runs_total",
    "Total sandbox code executions by outcome",
    ["outcome"],
)

app = FastAPI(title="day28-sandbox-runner", version="1.0.0")

_docker_client: docker.DockerClient | None = None


def get_docker_client() -> docker.DockerClient:
    """Return a lazily initialized Docker client."""
    global _docker_client
    if _docker_client is None:
        _docker_client = docker.from_env()
    return _docker_client


def _configured_runtime() -> str:
    """Resolve container runtime: explicit 'runsc'/'runc', or auto-detect gVisor when 'auto'."""
    mode = (SANDBOX_RUNTIME or "runc").strip().lower()
    if mode == "runsc":
        return "runsc"
    if mode == "auto":
        try:
            runtimes = get_docker_client().info().get("Runtimes") or {}
            if "runsc" in runtimes:
                return "runsc"
        except Exception as exc:
            logger.debug("Runtime auto-detection fell back to runc: %s", exc)
    return "runc"


def verify_sandbox_token(authorization: str | None = Header(default=None)) -> None:
    """Verify Bearer SANDBOX_TOKEN using constant-time comparison (fail-closed)."""
    if not SANDBOX_TOKEN:
        raise HTTPException(status_code=503, detail="Sandbox token is not configured")
    if not authorization:
        raise HTTPException(status_code=401, detail="Missing bearer token")
    parts = authorization.strip().split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = parts[1].strip()
    if not hmac.compare_digest(token.encode("utf-8"), SANDBOX_TOKEN.encode("utf-8")):
        raise HTTPException(status_code=401, detail="Invalid bearer token")


class RunRequest(BaseModel):
    code: str = Field(..., min_length=1, max_length=8000)


class RunResponse(BaseModel):
    exit_code: int
    timed_out: bool
    stdout: str
    stderr: str
    oom_killed: bool
    runtime: str
    seconds: float


@app.get("/health")
def health() -> dict[str, str]:
    """Liveness/readiness endpoint."""
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    """Prometheus metrics endpoint."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe")
def probe() -> dict[str, str]:
    """Report host kernel and active container runtime."""
    return {
        "kernel": platform.release(),
        "runtime": _configured_runtime(),
    }


@app.post("/run", response_model=RunResponse, dependencies=[Depends(verify_sandbox_token)])
def run_code(req: RunRequest) -> RunResponse:
    """Execute untrusted Python code in an ephemeral, network-disabled container."""
    client = get_docker_client()
    runtime = _configured_runtime()

    create_kwargs: dict[str, Any] = {
        "image": SANDBOX_IMAGE,
        "command": ["python", "-I", "-c", req.code],
        "network_disabled": True,
        "network_mode": "none",
        "read_only": True,
        "cap_drop": ["ALL"],
        "security_opt": ["no-new-privileges:true"],
        "pids_limit": 64,
        "mem_limit": "128m",
        "memswap_limit": "128m",
        "nano_cpus": 500_000_000,
        "user": "65534:65534",
        "tmpfs": {"/tmp": "rw,noexec,nosuid,nodev,size=16m"},
        "environment": {
            "PYTHONDONTWRITEBYTECODE": "1",
            "HOME": "/tmp",
            "TMPDIR": "/tmp",
        },
        "labels": {"managed-by": "day28-sandbox-runner"},
        "detach": True,
    }
    if runtime == "runsc":
        create_kwargs["runtime"] = "runsc"

    container = None
    t0 = time.monotonic()
    timed_out = False
    exit_code = 1
    oom_killed = False
    actual_runtime = runtime
    stdout = ""
    stderr = ""

    try:
        container = client.containers.create(**create_kwargs)
        container.start()
        try:
            wait_res = container.wait(timeout=SANDBOX_TIMEOUT)
            exit_code = int(wait_res.get("StatusCode", 1))
        except (RequestsReadTimeout, RequestsConnectionError, TimeoutError):
            timed_out = True
            exit_code = 137
            try:
                container.kill()
            except DockerException:
                pass

        try:
            container.reload()
            state = container.attrs.get("State") or {}
            oom_killed = bool(state.get("OOMKilled", False))
            host_cfg = container.attrs.get("HostConfig") or {}
            if host_cfg.get("Runtime"):
                actual_runtime = str(host_cfg["Runtime"])
        except DockerException:
            pass

        try:
            stdout = (
                container.logs(stdout=True, stderr=False)
                .decode("utf-8", errors="replace")[:STDOUT_MAX_CHARS]
            )
            stderr = (
                container.logs(stdout=False, stderr=True)
                .decode("utf-8", errors="replace")[:STDERR_MAX_CHARS]
            )
        except DockerException as exc:
            stderr = f"Failed to read container logs: {exc}"[:STDERR_MAX_CHARS]

    except DockerException as exc:
        SANDBOX_RUNS_TOTAL.labels(outcome="error").inc()
        logger.error("Sandbox Docker error: %s", exc)
        raise HTTPException(status_code=500, detail=f"Sandbox execution failed: {exc}") from exc
    finally:
        if container is not None:
            try:
                container.remove(force=True)
            except NotFound:
                pass
            except DockerException as exc:
                logger.warning("Failed to remove sandbox container: %s", exc)

    elapsed = round(time.monotonic() - t0, 3)
    outcome = "timeout" if timed_out else ("ok" if exit_code == 0 else "error")
    SANDBOX_RUNS_TOTAL.labels(outcome=outcome).inc()

    return RunResponse(
        exit_code=exit_code,
        timed_out=timed_out,
        stdout=stdout,
        stderr=stderr,
        oom_killed=oom_killed,
        runtime=actual_runtime,
        seconds=elapsed,
    )
