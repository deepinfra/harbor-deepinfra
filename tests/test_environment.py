"""DeepInfraEnvironment against a fake sandbox API that runs commands on this machine."""

import asyncio
import json
import os
import subprocess
from pathlib import Path
from typing import Any

import httpx
import pytest
from harbor.models.task.config import EnvironmentConfig
from harbor.models.trial.paths import TrialPaths

from harbor_deepinfra import DeepInfraEnvironment, environment

CATALOG = [
    {"id": "nano", "vcpu": 1, "ram_gb": 1, "disk_gb": 5, "price_per_hour": 0.054},
    {"id": "medium", "vcpu": 2, "ram_gb": 4, "disk_gb": 20, "price_per_hour": 0.134},
    {"id": "small", "vcpu": 2, "ram_gb": 2, "disk_gb": 10, "price_per_hour": 0.107},
    {"id": "large", "vcpu": 4, "ram_gb": 8, "disk_gb": 40, "price_per_hour": 0.268},
]
IMAGE = "ubuntu:24.04"


class FakeApi:
    """The sandbox REST API. Exec runs locally; the file API only reaches `staging`."""

    def __init__(self, staging: Path) -> None:
        self.staging = staging
        self.created: list[dict[str, Any]] = []
        self.deleted: list[str] = []
        self.execs: list[dict[str, Any]] = []
        self.file_calls: list[str] = []
        self.states = ["creating", "running"]
        self.image = "docker.io/library/%s@sha256:%s" % (IMAGE, "0" * 64)
        self.fail_reason = ""
        self.exec_error = ""
        self.create_gate: asyncio.Event | None = None

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        path, method = request.url.path, request.method
        if request.headers.get("authorization") != "Bearer test-key":
            return httpx.Response(401, json={"detail": {"error": "bad key"}})
        if path == "/v1/sandboxes/catalog":
            return httpx.Response(200, json=CATALOG)
        if path == "/v1/sandboxes":
            if self.create_gate is not None:
                await self.create_gate.wait()
            self.created.append(json.loads(request.content))
            return httpx.Response(200, json={"sandbox_id": "sb-1"})
        if path == "/v1/sandboxes/sb-1" and method == "DELETE":
            self.deleted.append("sb-1")
            return httpx.Response(200, json={})
        if path == "/v1/sandboxes/sb-1":
            state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
            return httpx.Response(200, json={
                "sandbox_id": "sb-1", "state": state, "image": self.image,
                "fail_reason": self.fail_reason,
            })
        if path == "/v1/sandboxes/sb-1/exec":
            return self._exec(json.loads(request.content))
        if path == "/v1/sandboxes/sb-1/fs/content":
            return self._file(method, Path(request.url.params["path"]), request.content)
        return httpx.Response(404, json={"detail": {"error": "no route"}})

    def _exec(self, body: dict[str, Any]) -> httpx.Response:
        self.execs.append(body)
        if self.exec_error:
            events: list[dict[str, Any]] = [{"stdout": "partial"}, {"error": self.exec_error}]
        else:
            done = subprocess.run(body["command"], capture_output=True, text=True)
            events = [{"stdout": done.stdout}, {"stderr": done.stderr},
                      {"returncode": done.returncode}]
        return httpx.Response(200, content="".join(json.dumps(e) + "\n" for e in events))

    def _file(self, method: str, path: Path, content: bytes) -> httpx.Response:
        self.file_calls.append("%s %s" % (method, path.name))
        if self.staging not in path.parents:
            return httpx.Response(400, json={"detail": {"error": "outside /workspace"}})
        if method == "PUT":
            assert len(content) <= environment.CHUNK_BYTES
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
            return httpx.Response(200, json={})
        return httpx.Response(200, content=path.read_bytes())


@pytest.fixture
def api(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakeApi:
    fake = FakeApi(tmp_path / "workspace" / ".harbor")
    monkeypatch.setenv(environment.API_KEY_ENV, "test-key")
    monkeypatch.setattr(environment, "STAGING_DIR", str(fake.staging))
    monkeypatch.setattr(environment, "_POLL_INTERVAL_SEC", 0)
    monkeypatch.setattr(DeepInfraEnvironment, "_transport", httpx.MockTransport(fake))
    return fake


def make_env(tmp_path: Path, config: EnvironmentConfig, dockerfile: str = "",
             **options: Any) -> DeepInfraEnvironment:
    environment_dir = tmp_path / "environment"
    environment_dir.mkdir(exist_ok=True)
    if dockerfile:
        (environment_dir / "Dockerfile").write_text(dockerfile)
    paths = TrialPaths(trial_dir=tmp_path / "trial")
    paths.mkdir()
    return DeepInfraEnvironment(
        environment_dir=environment_dir, environment_name="test", session_id="test__env",
        trial_paths=paths, task_env_config=config, **options,
    )


async def test_start_takes_the_smallest_fitting_plan_and_stop_deletes(api, tmp_path):
    env = make_env(tmp_path, EnvironmentConfig(docker_image=IMAGE, cpus=2, memory_mb=2048))
    await env.start(force_build=False)
    assert api.created == [{
        "plan": "small", "image": IMAGE,
        "tags": {"created_by": "harbor", "harbor_session": "test__env"},
    }]
    await env.stop(delete=False)
    assert api.deleted == ["sb-1"]


async def test_failed_sandbox_raises_its_reason_and_is_deleted(api, tmp_path):
    api.states, api.fail_reason = ["creating", "failed"], "image pull failed"
    env = make_env(tmp_path, EnvironmentConfig(docker_image=IMAGE))
    with pytest.raises(RuntimeError, match="is failed: image pull failed"):
        await env.start(force_build=False)
    assert api.deleted == ["sb-1"]


async def test_sandbox_on_another_image_is_an_error(api, tmp_path):
    api.image = ""
    env = make_env(tmp_path, EnvironmentConfig(docker_image=IMAGE))
    with pytest.raises(RuntimeError, match="did not start image"):
        await env.start(force_build=False)
    assert api.deleted == ["sb-1"]


async def test_cancelled_start_still_deletes_the_sandbox(api, tmp_path):
    api.create_gate = asyncio.Event()
    env = make_env(tmp_path, EnvironmentConfig(docker_image=IMAGE))
    task = asyncio.create_task(env.start(force_build=False))
    while env._pending_create is None:
        await asyncio.sleep(0)
    task.cancel()
    await asyncio.sleep(0)
    api.create_gate.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert api.created and api.deleted == ["sb-1"]


async def test_task_needs_a_prebuilt_image_and_runs_in_its_workdir(api, tmp_path):
    workdir = tmp_path / "app"
    dockerfile = "FROM %s\nWORKDIR %s\n" % (IMAGE, workdir)
    with pytest.raises(ValueError, match="requires a prebuilt"):
        make_env(tmp_path, EnvironmentConfig(), dockerfile)
    env = make_env(tmp_path, EnvironmentConfig(docker_image=IMAGE), dockerfile)
    await env.start(force_build=False)
    assert api.created[0]["image"] == IMAGE
    assert (await env.exec("pwd")).stdout.strip() == str(workdir)


async def test_exec_applies_cwd_env_and_the_timeout_cap(api, tmp_path):
    env = make_env(tmp_path, EnvironmentConfig(docker_image=IMAGE))
    await env.start(force_build=False)
    result = await env.exec(
        "echo $GREETING; pwd; echo oops >&2; exit 3",
        cwd=str(tmp_path), env={"GREETING": "hi there"}, timeout_sec=7200,
    )
    assert (result.stdout, result.stderr, result.return_code) == (
        "hi there\n%s\n" % tmp_path, "oops\n", 3)
    await env.exec("true")
    await env.exec("true", timeout_sec=5)
    assert [e["timeout_seconds"] for e in api.execs[-3:]] == [1800, 1800, 5]
    api.exec_error = "Command timed out after 5s"
    with pytest.raises(RuntimeError, match="timed out after 5s"):
        await env.exec("sleep 60", timeout_sec=5)


async def test_transfers_round_trip_in_chunks_through_the_staging_dir(
    api, tmp_path, monkeypatch
):
    monkeypatch.setattr(environment, "CHUNK_BYTES", 4096)
    source = tmp_path / "source"
    (source / "nested").mkdir(parents=True)
    (source / "nested" / "blob.bin").write_bytes(os.urandom(20_000))
    (source / "run.sh").write_text("#!/bin/sh\necho hi\n")
    (source / "run.sh").chmod(0o755)
    env = make_env(tmp_path, EnvironmentConfig(docker_image=IMAGE))
    await env.start(force_build=False)

    remote = tmp_path / "remote" / "tests"
    await env.upload_dir(source, str(remote))
    await env.download_dir(str(remote), tmp_path / "back")
    await env.upload_file(source / "run.sh", str(remote / "copy" / "run.sh"))
    await env.download_file(str(remote / "nested" / "blob.bin"), tmp_path / "blob.bin")

    for copy in (remote, tmp_path / "back"):
        assert (copy / "nested" / "blob.bin").read_bytes() == (
            source / "nested" / "blob.bin").read_bytes()
        assert os.access(copy / "run.sh", os.X_OK)
    assert os.access(remote / "copy" / "run.sh", os.X_OK)
    assert (tmp_path / "blob.bin").read_bytes() == (source / "nested" / "blob.bin").read_bytes()
    assert sum(c.startswith("PUT") and c.endswith(".aab") for c in api.file_calls) == 1
    assert sum(c.startswith("GET") and c.endswith(".aab") for c in api.file_calls) == 2
    assert list(api.staging.iterdir()) == []
