"""DeepInfra sandboxes as a Harbor environment: one sandbox per task, prebuilt images only."""

from __future__ import annotations

import asyncio
import itertools
import json
import os
import shlex
import stat
import string
import uuid
from pathlib import Path, PurePosixPath
from typing import Any, override

import httpx
from harbor.environments.base import BaseEnvironment, ExecResult
from harbor.environments.capabilities import (
    EnvironmentCapabilities,
    EnvironmentResourceCapabilities,
)
from harbor.environments.definition import effective_exec_cwd, parse_dockerfile_workdir
from harbor.environments.options import EnvironmentOptions
from harbor.environments.tar_transfer import (
    extract_dir_from_bytes,
    pack_dir_to_bytes,
    remote_pack_command,
    remote_unpack_command,
    tar_pack_succeeded,
)
from pydantic import Field

API_KEY_ENV = "DEEPINFRA_API_KEY"
CREATED_BY_TAG = {"created_by": "harbor"}
# The API ends a command after 30 minutes at most, and 0 would mean its 60 s default.
MAX_EXEC_TIMEOUT_SEC = 1800
# The file API reaches only /workspace, so every transfer is staged there.
STAGING_DIR = "/workspace/.harbor"
# Bytes per file request; a larger transfer goes in several requests.
CHUNK_BYTES = 8 * 1024 * 1024
_API_TIMEOUT_SEC = 60
_POLL_INTERVAL_SEC = 1.0
_TRANSFER_TIMEOUT_SEC = 600
_ATTEMPTS = 4


class SandboxApiError(RuntimeError):
    def __init__(self, method: str, path: str, response: httpx.Response) -> None:
        self.status_code = response.status_code
        super().__init__(
            f"DeepInfra API {method} {path} returned {response.status_code}: "
            f"{response.text[:500]}"
        )


def api_key() -> str:
    key = os.environ.get(API_KEY_ENV)
    if not key:
        raise RuntimeError(f"DeepInfra sandboxes need an API key. Set {API_KEY_ENV}.")
    return key


async def _request(
    http: httpx.AsyncClient, method: str, path: str, *, retry: bool = True, **kwargs: Any
) -> httpx.Response:
    """Send one request. Pass retry=False for a call that is not safe to repeat."""
    attempts = _ATTEMPTS if retry else 1
    for attempt in range(1, attempts + 1):
        try:
            response = await http.request(method, path, **kwargs)
        except httpx.TransportError:
            if attempt == attempts:
                raise
        else:
            if response.status_code not in (502, 503, 504) or attempt == attempts:
                if response.is_error:
                    raise SandboxApiError(method, path, response)
                return response
        await asyncio.sleep(2**attempt)
    raise AssertionError("unreachable")


def _part_names(staged: str, count: int) -> list[str]:
    """The names `split -a 3` gives its output files. They sort in order."""
    suffixes = itertools.product(string.ascii_lowercase, repeat=3)
    return [f"{staged}.{''.join(s)}" for s in itertools.islice(suffixes, count)]


def _image_name(image: str) -> str:
    """The last path component of an image reference, without tag or digest."""
    return image.split("@")[0].rsplit("/", 1)[-1].split(":")[0]


class DeepInfraOptions(EnvironmentOptions):
    """User-facing kwargs for DeepInfraEnvironment."""

    api_base: str = Field(
        default="https://api.deepinfra.com", description="Root URL of the DeepInfra API."
    )
    plan: str | None = Field(
        default=None,
        description="Sandbox plan to use instead of the smallest one that fits the "
        "task's cpus and memory_mb.",
    )


class DeepInfraEnvironment(BaseEnvironment):
    """A DeepInfra sandbox per task. The API key is read from DEEPINFRA_API_KEY."""

    options_model = DeepInfraOptions
    options: DeepInfraOptions
    _transport: httpx.AsyncBaseTransport | None = None

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._http: httpx.AsyncClient | None = None
        self._sandbox_id: str | None = None
        self._pending_create: asyncio.Task[httpx.Response] | None = None
        self._shell = "sh"
        self._warned_users: set[str] = set()
        # A prebuilt image comes from the task's Dockerfile, so its WORKDIR is the same.
        self._workdir = parse_dockerfile_workdir(self.environment_dir / "Dockerfile")

    @staticmethod
    @override
    def type() -> str:
        return "deepinfra"

    @property
    @override
    def capabilities(self) -> EnvironmentCapabilities:
        return EnvironmentCapabilities()

    @classmethod
    @override
    def resource_capabilities(cls) -> EnvironmentResourceCapabilities:
        # A plan is a fixed size at or above what the task asks for, so the task's
        # numbers are met as a minimum and never as an exact ceiling.
        return EnvironmentResourceCapabilities(
            cpu_request=True, memory_request=True, fractional_cpus=True
        )

    @classmethod
    @override
    def preflight(cls, kwargs: dict[str, Any] | None = None) -> None:
        super().preflight(kwargs)
        try:
            api_key()
        except RuntimeError as exc:
            raise SystemExit(str(exc)) from None

    @override
    def _validate_definition(self) -> None:
        if (self.environment_dir / "docker-compose.yaml").exists():
            raise ValueError("DeepInfra cannot run a Docker Compose task.")
        if not self.task_env_config.docker_image:
            raise ValueError(
                "DeepInfra requires a prebuilt task.environment.docker_image."
            )

    def _new_http(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=self.options.api_base,
            headers={"Authorization": f"Bearer {api_key()}"},
            timeout=_API_TIMEOUT_SEC,
            transport=self._transport,
        )

    def _require_sandbox(self) -> tuple[httpx.AsyncClient, str]:
        if self._http is None or self._sandbox_id is None:
            raise RuntimeError("DeepInfra sandbox not started.")
        return self._http, f"/v1/sandboxes/{self._sandbox_id}"

    async def _pick_plan(self, http: httpx.AsyncClient) -> str:
        cpus = self._effective_cpus or 1
        memory_mb = self._effective_memory_mb or 1024
        plans = (await _request(http, "GET", "/v1/sandboxes/catalog")).json()
        fitting = [
            plan
            for plan in plans
            if plan["vcpu"] >= cpus and plan["ram_gb"] * 1024 >= memory_mb
        ]
        if not fitting:
            raise ValueError(
                f"No DeepInfra sandbox plan has {cpus} CPUs and {memory_mb} MB of memory."
            )
        return min(fitting, key=lambda plan: plan["price_per_hour"])["id"]

    async def _wait_until_running(self) -> dict[str, Any]:
        http, sandbox = self._require_sandbox()
        while True:
            info = (await _request(http, "GET", sandbox)).json()
            if info["state"] == "running":
                return info
            if info["state"] not in ("creating", "starting"):
                raise RuntimeError(
                    f"DeepInfra sandbox {info['sandbox_id']} is {info['state']}: "
                    f"{info.get('fail_reason') or 'no reason given'}"
                )
            await asyncio.sleep(_POLL_INTERVAL_SEC)

    @override
    async def start(self, force_build: bool) -> None:
        image = self.task_env_config.docker_image
        if force_build and (self.environment_dir / "Dockerfile").exists():
            raise ValueError("DeepInfra cannot build a task Dockerfile.")
        if image is None:
            raise ValueError("DeepInfra requires a prebuilt task image.")
        self._http = http = self._new_http()
        try:
            body: dict[str, Any] = {
                "plan": self.options.plan or await self._pick_plan(http),
                "tags": {**CREATED_BY_TAG, "harbor_session": self.session_id[:256]},
                "image": image,
            }
            # Shielded so that a cancelled start still learns the id it must delete.
            self._pending_create = asyncio.create_task(
                _request(http, "POST", "/v1/sandboxes", retry=False, json=body)
            )
            response = await asyncio.shield(self._pending_create)
            self._sandbox_id = response.json()["sandbox_id"]
            self._pending_create = None
            self.logger.debug(
                "DeepInfra sandbox %s created with %s", self._sandbox_id, body
            )
            info = await self._wait_until_running()
            # Check that the sandbox runs the image that was asked for.
            if _image_name(image) not in info.get("image", ""):
                raise RuntimeError(
                    f"The DeepInfra API did not start image {image!r} (the sandbox "
                    f"runs {info.get('image') or 'the default image'})."
                )
            if (await self._sh("command -v bash", 60)).return_code == 0:
                self._shell = "bash"
            # Every later command starts with a cd into this directory.
            workdir = effective_exec_cwd(None, self.task_env_config.workdir, self._workdir)
            if workdir:
                await self._sh_checked(
                    f"mkdir -p {shlex.quote(workdir)}", "create the working directory"
                )
            result = await self.ensure_dirs(self._mount_targets(writable_only=True))
            if result is not None and result.return_code != 0:
                raise RuntimeError(
                    f"Failed to create directories in the DeepInfra sandbox: {result.stderr}"
                )
            await self._upload_environment_dir_after_start()
        except BaseException:
            try:
                await self.stop(delete=True)
            except Exception:
                self.logger.exception(
                    "Failed to clean up DeepInfra sandbox %s after a start error",
                    self._sandbox_id,
                )
            raise

    @override
    async def stop(self, delete: bool) -> None:
        if self._sandbox_id is None and self._pending_create is None:
            if self._http is not None:
                await self._http.aclose()
                self._http = None
            return
        # A stop that failed to delete has closed its client; a retry opens a new one.
        http, self._http = self._http or self._new_http(), None
        try:
            if self._pending_create is not None:
                done, _ = await asyncio.wait([self._pending_create])
                task = done.pop()
                if not task.cancelled() and task.exception() is None:
                    self._sandbox_id = task.result().json()["sandbox_id"]
                self._pending_create = None
            if self._sandbox_id is None:
                return
            if not delete:
                self.logger.info(
                    "DeepInfra sandbox %s is deleted even though delete=False; "
                    "this provider keeps nothing.",
                    self._sandbox_id,
                )
            try:
                await _request(http, "DELETE", f"/v1/sandboxes/{self._sandbox_id}")
            except SandboxApiError as exc:
                if exc.status_code != 404:
                    raise
            self._sandbox_id = None
        finally:
            await http.aclose()

    async def _run(self, argv: list[str], timeout_sec: int) -> ExecResult:
        http, sandbox = self._require_sandbox()
        emit = self._output_callback()
        output: dict[str, list[str]] = {"stdout": [], "stderr": []}
        async with http.stream(
            "POST",
            f"{sandbox}/exec",
            json={"command": argv, "timeout_seconds": timeout_sec},
            timeout=httpx.Timeout(_API_TIMEOUT_SEC, read=timeout_sec + 60),
        ) as response:
            if response.is_error:
                await response.aread()
                raise SandboxApiError("POST", f"{sandbox}/exec", response)
            async for line in response.aiter_lines():
                if not line:
                    continue
                event = json.loads(line)
                if "returncode" in event:
                    return ExecResult(
                        stdout="".join(output["stdout"]),
                        stderr="".join(output["stderr"]),
                        return_code=event["returncode"],
                    )
                if "error" in event:
                    raise RuntimeError(f"DeepInfra sandbox exec failed: {event['error']}")
                for stream in ("stdout", "stderr"):
                    if stream in event:
                        output[stream].append(event[stream])
                        if emit is not None:
                            await emit(event[stream], stream)
        raise RuntimeError("DeepInfra sandbox exec ended without a result.")

    async def _sh(
        self, script: str, timeout_sec: int = _TRANSFER_TIMEOUT_SEC
    ) -> ExecResult:
        """Run a provider-side script, without the task's environment or directory."""
        return await self._run(["sh", "-c", script], timeout_sec)

    async def _sh_checked(self, script: str, what: str) -> str:
        result = await self._sh(script)
        if result.return_code != 0:
            raise RuntimeError(
                f"DeepInfra sandbox could not {what} (exit code {result.return_code}): "
                f"{result.stderr or result.stdout}"
            )
        return result.stdout or ""

    @override
    async def exec(
        self,
        command: str,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        timeout_sec: int | None = None,
        user: str | int | None = None,
    ) -> ExecResult:
        user = self._resolve_user(user)
        if user is not None and str(user) not in ("root", "0", *self._warned_users):
            self._warned_users.add(str(user))
            self.logger.warning(
                "DeepInfra sandboxes run every command as root; ignoring user=%r", user
            )
        if timeout_sec is not None and timeout_sec > MAX_EXEC_TIMEOUT_SEC:
            self.logger.warning(
                "A DeepInfra sandbox command runs for at most %d s; %d s was asked for",
                MAX_EXEC_TIMEOUT_SEC,
                timeout_sec,
            )
        cwd = effective_exec_cwd(cwd, self.task_env_config.workdir, self._workdir)
        if cwd:
            command = f"cd {shlex.quote(cwd)} || exit 1\n{command}"
        argv = [self._shell, "-c", command]
        if merged_env := self._merge_env(env):
            argv = ["env", *(f"{k}={v}" for k, v in merged_env.items()), *argv]
        return await self._run(
            argv, min(timeout_sec or MAX_EXEC_TIMEOUT_SEC, MAX_EXEC_TIMEOUT_SEC)
        )

    async def _stage(self, data: bytes) -> str:
        """Write bytes to a new file in the staging directory and return its path."""
        http, sandbox = self._require_sandbox()
        staged = f"{STAGING_DIR}/{uuid.uuid4().hex}"
        parts = [data[i : i + CHUNK_BYTES] for i in range(0, len(data), CHUNK_BYTES)]
        names = [staged] if len(parts) < 2 else _part_names(staged, len(parts))
        for name, part in zip(names, parts or [b""], strict=True):
            await _request(
                http, "PUT", f"{sandbox}/fs/content", params={"path": name}, content=part
            )
        if len(parts) > 1:
            await self._sh_checked(
                f"cat {staged}.* > {staged} && rm -f {staged}.*", "join an upload"
            )
        return staged

    async def _fetch(self, staged: str, size: int) -> bytes:
        """Read a staged file of `size` bytes and remove it."""
        http, sandbox = self._require_sandbox()
        names = [staged]
        if size > CHUNK_BYTES:
            await self._sh_checked(
                f"split -b {CHUNK_BYTES} -a 3 {staged} {staged}. && rm -f {staged}",
                "split a download",
            )
            names = _part_names(staged, -(-size // CHUNK_BYTES))
        parts = [
            (
                await _request(http, "GET", f"{sandbox}/fs/content", params={"path": name})
            ).content
            for name in names
        ]
        await self._sh(f"rm -f {staged} {staged}.*")
        return b"".join(parts)

    @override
    async def upload_file(self, source_path: Path | str, target_path: str) -> None:
        source = Path(source_path)
        staged = await self._stage(source.read_bytes())
        target = shlex.quote(target_path)
        parent = shlex.quote(str(PurePosixPath(target_path).parent))
        mode = stat.S_IMODE(source.stat().st_mode)
        await self._sh_checked(
            f"mkdir -p {parent} && mv -f {staged} {target} && chmod {mode:o} {target}",
            f"write {target_path}",
        )

    @override
    async def upload_dir(self, source_dir: Path | str, target_dir: str) -> None:
        archive = pack_dir_to_bytes(source_dir, compress=True, include_root=False)
        staged = await self._stage(archive.getvalue())
        unpack = remote_unpack_command(staged, target_dir, no_same_owner=True)
        await self._sh_checked(
            f"{unpack}; rc=$?; rm -f {staged}; exit $rc", f"unpack into {target_dir}"
        )

    @override
    async def download_file(self, source_path: str, target_path: Path | str) -> None:
        staged = f"{STAGING_DIR}/{uuid.uuid4().hex}"
        size = await self._sh_checked(
            f"mkdir -p {STAGING_DIR} && cp {shlex.quote(source_path)} {staged} "
            f"&& wc -c < {staged}",
            f"read {source_path}",
        )
        target = Path(target_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(await self._fetch(staged, int(size)))

    @override
    async def download_dir(self, source_dir: str, target_dir: Path | str) -> None:
        staged = f"{STAGING_DIR}/{uuid.uuid4().hex}"
        result = await self._sh(
            f"mkdir -p {STAGING_DIR} && {remote_pack_command(source_dir, staged)}; "
            f"rc=$?; wc -c < {staged}; exit $rc"
        )
        if not tar_pack_succeeded(
            result.return_code, stderr=result.stderr, logger=self.logger
        ):
            raise RuntimeError(f"Failed to archive {source_dir}: {result.stderr}")
        size = int((result.stdout or "").split()[-1])
        extract_dir_from_bytes(await self._fetch(staged, size), target_dir)
