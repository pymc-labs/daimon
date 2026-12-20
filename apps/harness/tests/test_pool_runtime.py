"""The pool's runtime seam: golden Docker create request, list, remove, version refusal, fake."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping

import httpx
import pytest
from daimon_harness.pool_runtime import (
    CHECKPOINT_MOUNT,
    RUN_MOUNT,
    DockerRuntime,
    FakeRuntime,
    Instance,
    Limits,
    PoolRuntimeError,
    own_container,
)

KEY = "sh-" + "ab12" * 10
OTHER = "sh-" + "cd34" * 10
LIMITS = Limits(memory_mb=2048, cpus=1.0, pids=512)
OWN = {
    "Image": "sha256:image",
    "Name": "/stack-harness-1",
    "Config": {"Labels": {"com.docker.compose.project": "stack"}},
    "HostConfig": {"LogConfig": {"Type": "json-file", "Config": {"max-size": "10m"}}},
    "Mounts": [
        {"Type": "volume", "Name": "stack_harness_run", "Source": "/x", "Destination": RUN_MOUNT},
        {"Type": "bind", "Source": "/srv/ckpt", "Destination": CHECKPOINT_MOUNT},
        {"Type": "bind", "Source": "/etc/hosts", "Destination": "/etc/hosts"},
    ],
}

Handler = Callable[[httpx.Request], httpx.Response]


def runtime(handler: Handler, calls: list[httpx.Request] | None = None) -> DockerRuntime:
    def route(request: httpx.Request) -> httpx.Response:
        if calls is not None:
            calls.append(request)
        if request.url.path == "/version":
            return httpx.Response(200, json={"ApiVersion": "1.47"})
        if request.url.path == "/v1.45/containers/box/json":
            return httpx.Response(200, json=OWN)
        return handler(request)

    client = httpx.AsyncClient(transport=httpx.MockTransport(route), base_url="http://docker")
    return DockerRuntime(client, hostname="box")


async def test_start_sends_the_golden_create_request() -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/create"):
            return httpx.Response(201, json={"Id": "c1"})
        return httpx.Response(204)

    docker = runtime(handler, calls)
    await docker.start(KEY, "n0nce", {"HARNESS_LOOP": "pi", "A": "b=c"}, LIMITS)
    create = next(c for c in calls if c.url.path.endswith("/create"))
    assert create.url.params["name"] == f"stack-conv-{KEY}"
    assert json.loads(create.content) == {
        "Image": "sha256:image",
        "Labels": {"daimon.pool": "stack", "daimon.pool.key": KEY, "daimon.pool.nonce": "n0nce"},
        "Env": ["HARNESS_LOOP=pi", "A=b=c"],
        "HostConfig": {
            "NetworkMode": "none",
            "CapDrop": ["ALL"],
            "CapAdd": ["CHOWN", "DAC_OVERRIDE", "FOWNER", "KILL", "SETUID", "SETGID"],
            "SecurityOpt": ["no-new-privileges:true"],
            "Memory": 2048 << 20,
            "MemorySwap": 2048 << 20,
            "NanoCpus": 1_000_000_000,
            "PidsLimit": 512,
            "ShmSize": 64 << 20,
            "RestartPolicy": {"Name": "no"},
            "LogConfig": {"Type": "json-file", "Config": {"max-size": "10m"}},
            "Mounts": [
                {
                    "Type": "volume",
                    "Source": f"stack_conv_{KEY}",
                    "Target": "/home/harness",
                    "VolumeOptions": {"Labels": {"daimon.pool": "stack", "daimon.pool.key": KEY}},
                },
                {
                    "Type": "volume",
                    "Source": "stack_harness_run",
                    "Target": "/run/daimon/conv",
                    "ReadOnly": False,
                    "VolumeOptions": {"Subpath": f"conv/{KEY}"},
                },
                {
                    "Type": "volume",
                    "Source": "stack_harness_run",
                    "Target": "/run/daimon/pool",
                    "ReadOnly": True,
                    "VolumeOptions": {"Subpath": "shared"},
                },
                {
                    "Type": "bind",
                    "Source": f"/srv/ckpt/{KEY}",
                    "Target": "/var/lib/daimon/checkpoints",
                    "ReadOnly": False,
                },
            ],
        },
    }
    assert calls[-1].url.path == f"/v1.45/containers/stack-conv-{KEY}/start"


async def test_a_container_that_fails_to_start_is_removed() -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/start"):
            return httpx.Response(500, json={"message": "no such mount"})
        return (
            httpx.Response(201, json={"Id": "c1"})
            if request.method == "POST"
            else httpx.Response(204)
        )

    with pytest.raises(PoolRuntimeError, match="no such mount"):
        await runtime(handler, calls).start(KEY, "n0nce", {}, LIMITS)
    assert [c.method for c in calls[-2:]] == ["POST", "DELETE"]


async def test_an_old_engine_is_refused_by_version() -> None:
    def route(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"ApiVersion": "1.44"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(route), base_url="http://docker")
    with pytest.raises(PoolRuntimeError, match="1.44"):
        await DockerRuntime(client, hostname="box").self_info()


async def test_self_info_reads_image_project_mounts_and_log_config() -> None:
    info = await runtime(lambda r: httpx.Response(404)).self_info()
    assert (info.image, info.project) == ("sha256:image", "stack")
    assert dict(info.mounts) == {
        RUN_MOUNT: info.mounts[RUN_MOUNT],
        CHECKPOINT_MOUNT: info.mounts[CHECKPOINT_MOUNT],
        "/etc/hosts": info.mounts["/etc/hosts"],
    }
    assert (info.mounts[RUN_MOUNT].kind, info.mounts[RUN_MOUNT].source) == (
        "volume",
        "stack_harness_run",
    )
    assert info.log_config["Type"] == "json-file"


async def test_list_returns_only_this_projects_labelled_containers() -> None:
    seen: list[Mapping[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(dict(request.url.params))
        return httpx.Response(
            200,
            json=[
                {
                    "State": "running",
                    "ImageID": "sha256:image",
                    "Labels": {"daimon.pool.key": KEY, "daimon.pool.nonce": "a1"},
                },
                {
                    "State": "exited",
                    "Labels": {"daimon.pool.key": OTHER, "daimon.pool.nonce": "b2"},
                },
                {"State": "running", "Labels": {"daimon.pool": "stack"}},
            ],
        )

    found = await runtime(handler).list()
    assert found == [Instance(KEY, "a1", True, "sha256:image"), Instance(OTHER, "b2", False)]
    assert json.loads(seen[0]["filters"]) == {"label": ["daimon.pool=stack"]}
    assert seen[0]["all"] == "1"


async def test_remove_stops_then_deletes_and_tolerates_absent() -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404 if request.method == "POST" else 204)

    await runtime(handler, calls).remove(KEY)
    stop, delete = calls[-2:]
    assert (stop.method, stop.url.params["t"], delete.method) == ("POST", "10", "DELETE")
    assert delete.url.path == f"/v1.45/containers/stack-conv-{KEY}"


async def test_volumes_list_and_drop() -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(
                200, json={"Volumes": [{"Labels": {"daimon.pool.key": KEY}}, {"Labels": None}]}
            )
        return httpx.Response(204)

    docker = runtime(handler, calls)
    assert await docker.volumes() == [KEY]
    await docker.drop_volume(KEY)
    assert (calls[-1].method, calls[-1].url.path) == ("DELETE", f"/v1.45/volumes/stack_conv_{KEY}")


async def test_logs_joins_the_engine_frames_and_tolerates_absent() -> None:
    def frame(stream: int, text: bytes) -> bytes:
        return bytes([stream, 0, 0, 0]) + len(text).to_bytes(4) + text

    def handler(request: httpx.Request) -> httpx.Response:
        if KEY not in request.url.path:
            return httpx.Response(404, json={"message": "no such container"})
        assert dict(request.url.params) == {"stdout": "1", "stderr": "1", "tail": "40"}
        return httpx.Response(200, content=frame(1, b"starting\n") + frame(2, b"refused\n"))

    assert await runtime(handler).logs(KEY) == "starting\nrefused\n"
    assert await runtime(handler).logs("sh-" + "1" * 40) == ""


@pytest.mark.parametrize("key", ["", "sh-abc", "../x", KEY + "0", "sh-" + "G" * 40])
async def test_a_key_that_is_not_a_conversation_digest_is_refused(key: str) -> None:
    calls: list[httpx.Request] = []
    with pytest.raises(PoolRuntimeError):
        await runtime(lambda r: httpx.Response(204), calls).remove(key)
    with pytest.raises(PoolRuntimeError):
        await FakeRuntime().start(key, "n0nce", {}, LIMITS)
    assert not [c for c in calls if "/containers/stack" in c.url.path]


async def test_fake_runtime_lifecycle_runs_the_launcher_and_keeps_volumes() -> None:
    log: list[str] = []

    async def launcher(key: str, env: Mapping[str, str]):
        log.append(f"up {env['X']}")

        async def stop() -> None:
            log.append("down")

        return stop

    fake = FakeRuntime(launcher=launcher)
    await fake.start(KEY, "n0nce", {"X": "1"}, LIMITS)
    with pytest.raises(PoolRuntimeError):
        await fake.start(KEY, "n0nce", {"X": "1"}, LIMITS)
    assert await fake.list() == [Instance(KEY, "n0nce", True, "sha256:fake")]
    await fake.crash(KEY)
    assert await fake.list() == [Instance(KEY, "n0nce", False, "sha256:fake")]
    await fake.remove(KEY)
    await fake.remove(KEY)
    assert (await fake.list(), await fake.volumes(), log) == ([], [KEY], ["up 1", "down", "down"])
    await fake.drop_volume(KEY)
    assert await fake.volumes() == []


def test_the_managers_own_container_is_found_by_its_hostname_file() -> None:
    container = "ab" * 32
    mountinfo = (
        "612 590 0:52 / / rw,relatime - overlay overlay rw\n"
        f"620 612 8:1 /var/lib/docker/containers/{container}/hostname /etc/hostname rw - ext4\n"
    )
    assert own_container(mountinfo, "custom-name") == container
    assert own_container("612 590 0:52 / / rw - overlay overlay rw\n", "box") == "box"
