"""Unit & isolation-flag tests for services/sandbox-runner."""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from requests.exceptions import ReadTimeout

SERVICE_DIR = Path(__file__).resolve().parent


def _install_stubs_if_needed() -> None:
    if "prometheus_client" not in sys.modules and importlib.util.find_spec("prometheus_client") is None:
        prom = types.ModuleType("prometheus_client")

        class _Counter:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                pass

            def labels(self, **kwargs: Any) -> "_Counter":
                return self

            def inc(self, amount: float = 1.0) -> None:
                pass

        prom.CONTENT_TYPE_LATEST = "text/plain; version=0.0.4"
        prom.Counter = _Counter
        prom.generate_latest = lambda: b""
        sys.modules["prometheus_client"] = prom

    if "docker" not in sys.modules and importlib.util.find_spec("docker") is None:
        dk = types.ModuleType("docker")
        dk_err = types.ModuleType("docker.errors")

        class DockerException(Exception):
            pass

        class NotFound(DockerException):
            pass

        class DockerClient:
            pass

        dk.DockerClient = DockerClient
        dk.from_env = lambda: DockerClient()
        dk_err.DockerException = DockerException
        dk_err.NotFound = NotFound
        sys.modules["docker"] = dk
        sys.modules["docker.errors"] = dk_err


def _load_sandbox_module():
    _install_stubs_if_needed()
    spec = importlib.util.spec_from_file_location("sandbox_runner_app", SERVICE_DIR / "app.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _FakeContainer:
    def __init__(
        self,
        *,
        status_code: int = 0,
        stdout: bytes = b"5050\n",
        stderr: bytes = b"",
        oom_killed: bool = False,
        runtime: str = "runc",
        raise_timeout: bool = False,
    ) -> None:
        self.status_code = status_code
        self._stdout = stdout
        self._stderr = stderr
        self._raise_timeout = raise_timeout
        self.started = False
        self.killed = False
        self.removed = False
        self.attrs = {
            "State": {"OOMKilled": oom_killed},
            "HostConfig": {"Runtime": runtime},
        }

    def start(self) -> None:
        self.started = True

    def wait(self, timeout: float = 10.0) -> dict[str, int]:
        if self._raise_timeout:
            raise ReadTimeout("container timed out")
        return {"StatusCode": self.status_code}

    def kill(self) -> None:
        self.killed = True

    def reload(self) -> None:
        pass

    def logs(self, stdout: bool = True, stderr: bool = False) -> bytes:
        return self._stdout if stdout else self._stderr

    def remove(self, force: bool = False) -> None:
        self.removed = True


class _FakeDockerClient:
    def __init__(self, container: _FakeContainer, runtimes: dict[str, Any] | None = None) -> None:
        self.container = container
        self.last_create_kwargs: dict[str, Any] = {}
        self._runtimes = runtimes or {"runc": {}}
        self.containers = self

    def create(self, **kwargs: Any) -> _FakeContainer:
        self.last_create_kwargs = kwargs
        return self.container

    def info(self) -> dict[str, Any]:
        return {"Runtimes": self._runtimes}


@pytest.fixture()
def sandbox_mod(monkeypatch: pytest.MonkeyPatch):
    mod = _load_sandbox_module()
    monkeypatch.setattr(mod, "SANDBOX_TOKEN", "test-sandbox-secret-token")
    monkeypatch.setattr(mod, "SANDBOX_RUNTIME", "runc")
    return mod


def test_auth_fail_closed_and_health(sandbox_mod, monkeypatch: pytest.MonkeyPatch):
    client = TestClient(sandbox_mod.app)
    assert client.get("/health").status_code == 200
    assert client.post("/run", json={"code": "print(1)"}).status_code == 401
    assert (
        client.post(
            "/run",
            headers={"Authorization": "Bearer wrong-token"},
            json={"code": "print(1)"},
        ).status_code
        == 401
    )

    monkeypatch.setattr(sandbox_mod, "SANDBOX_TOKEN", "")
    assert (
        client.post(
            "/run",
            headers={"Authorization": "Bearer anything"},
            json={"code": "print(1)"},
        ).status_code
        == 503
    )


def test_run_enforces_strict_isolation_flags_and_cleanup(sandbox_mod, monkeypatch: pytest.MonkeyPatch):
    fake_ctr = _FakeContainer(status_code=0, stdout=b"5050\n")
    fake_docker = _FakeDockerClient(fake_ctr)
    monkeypatch.setattr(sandbox_mod, "get_docker_client", lambda: fake_docker)

    client = TestClient(sandbox_mod.app)
    resp = client.post(
        "/run",
        headers={"Authorization": "bearer test-sandbox-secret-token"},
        json={"code": "print(sum(range(1, 101)))"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["exit_code"] == 0
    assert body["timed_out"] is False
    assert body["stdout"] == "5050\n"
    assert body["runtime"] == "runc"
    assert fake_ctr.started is True
    assert fake_ctr.removed is True

    kw = fake_docker.last_create_kwargs
    assert kw["image"] == "python:3.12-slim"
    assert kw["command"][:3] == ["python", "-I", "-c"]
    assert kw["network_disabled"] is True
    assert kw["network_mode"] == "none"
    assert kw["read_only"] is True
    assert kw["cap_drop"] == ["ALL"]
    assert kw["security_opt"] == ["no-new-privileges:true"]
    assert kw["pids_limit"] == 64
    assert kw["mem_limit"] == "128m"
    assert kw["memswap_limit"] == "128m"
    assert kw["user"] == "65534:65534"
    assert "noexec" in kw["tmpfs"]["/tmp"]
    assert "nosuid" in kw["tmpfs"]["/tmp"]
    assert "nodev" in kw["tmpfs"]["/tmp"]


def test_run_timeout_kills_and_removes_container(sandbox_mod, monkeypatch: pytest.MonkeyPatch):
    fake_ctr = _FakeContainer(raise_timeout=True)
    fake_docker = _FakeDockerClient(fake_ctr)
    monkeypatch.setattr(sandbox_mod, "get_docker_client", lambda: fake_docker)

    client = TestClient(sandbox_mod.app)
    resp = client.post(
        "/run",
        headers={"Authorization": "Bearer test-sandbox-secret-token"},
        json={"code": "while True: pass"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["timed_out"] is True
    assert body["exit_code"] == 137
    assert fake_ctr.killed is True
    assert fake_ctr.removed is True


def test_runtime_auto_detect_and_validation(sandbox_mod, monkeypatch: pytest.MonkeyPatch):
    fake_ctr = _FakeContainer(runtime="runsc")
    fake_docker = _FakeDockerClient(fake_ctr, runtimes={"runc": {}, "runsc": {}})
    monkeypatch.setattr(sandbox_mod, "get_docker_client", lambda: fake_docker)
    monkeypatch.setattr(sandbox_mod, "SANDBOX_RUNTIME", "auto")

    client = TestClient(sandbox_mod.app)
    probe = client.get("/probe")
    assert probe.status_code == 200
    assert probe.json()["runtime"] == "runsc"

    # Empty or oversized code must be rejected with 422
    assert (
        client.post(
            "/run",
            headers={"Authorization": "Bearer test-sandbox-secret-token"},
            json={"code": ""},
        ).status_code
        == 422
    )
    assert (
        client.post(
            "/run",
            headers={"Authorization": "Bearer test-sandbox-secret-token"},
            json={"code": "x" * 8001},
        ).status_code
        == 422
    )
