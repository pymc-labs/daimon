"""The receiver, core, and MCP wheels work outside the source checkout."""

from __future__ import annotations

import io
import os
import subprocess
import tarfile
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _run(*args: str, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        args, cwd=ROOT, env=env, capture_output=True, text=True, timeout=60, check=True
    )


def test_installed_receiver_and_relay(tmp_path: Path) -> None:
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)
    wheels = tmp_path / "wheels"
    for package in ("door", "mux", "core", "adapters/mcp"):
        _run(
            "uv",
            "build",
            "--wheel",
            "--out-dir",
            str(wheels),
            str(ROOT / "packages" / package),
            env=env,
        )
    files = sorted(wheels.glob("*.whl"))
    assert len(files) == 4
    locked = {
        item["name"]: item["version"]
        for item in tomllib.loads((ROOT / "uv.lock").read_text())["package"]
    }

    door_env = tmp_path / "door"
    _run("uv", "venv", "--python", "3.14", str(door_env), env=env)
    _run(
        "uv",
        "pip",
        "install",
        "--python",
        str(door_env / "bin/python"),
        str(next(wheels.glob("daimon_door-*.whl"))),
        env=env,
    )
    receiver = """
import asyncio
import daimon_door
import jwt
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from daimon_door import Door, MemorySpentIds, Refused, digest, key_id, strict_json, validate_tools

assert "validate_tools" in daimon_door.__all__
assert dict(validate_tools((("find", "read"),))) == {"find": "read"}
assert strict_json('{"a":1}') == {"a": 1}
assert digest("x") == "LXEWQrcmsEQBYnyp-6wy9chTD7GQPMTbAiWHF5IaSIE"
key = Ed25519PrivateKey.generate()
receiver = Door(
    "orchard-ledger", [key.public_key()], workspace="discord:1",
    spent=MemorySpentIds(lambda: 1_800_000_000), tools=(("find", "read"),),
    clock=lambda: 1_800_000_000,
)
base = {"iss": "daimon", "aud": "orchard-ledger", "iat": 1_800_000_000,
        "exp": 1_800_000_120, "jti": "synthetic-id", "ws": "discord:1"}
def signed(payload):
    return jwt.encode(payload, key, algorithm="EdDSA", headers={"kid": key_id(key.public_key())})

async def check():
    for credential in (
        "", "Bearer malformed", "personal-bearer", "session-bearer",
        signed(base | {"aud": "ordinary"}),
        signed(base | {"aud": "https://data.example.com", "sub": "discord:user"}),
    ):
        try:
            await receiver.token(credential, "tools/list")
        except Refused as error:
            assert error.stage == "door"
        else:
            raise AssertionError("invalid credential accepted")
    identity = await receiver.token(signed(base), "tools/call")
    try:
        receiver.call(identity, {"name": "find", "arguments": {}})
    except Refused as error:
        assert (error.stage, error.code) == ("document", "no_document")
    else:
        raise AssertionError("undocumented call accepted")

asyncio.run(check())
"""
    _run(str(door_env / "bin/python"), "-I", "-c", receiver, env=env)

    core_env = tmp_path / "core"
    _run("uv", "venv", "--python", "3.14", str(core_env), env=env)
    _run(
        "uv",
        "pip",
        "install",
        "--python",
        str(core_env / "bin/python"),
        *(str(path) for path in files if "adapter_mcp" not in path.name),
        f"anthropic=={locked['anthropic']}",
        env=env,
    )
    registration = """
from daimon.core.config import McpIdentitySettings, Settings

base = {
    "database": {"url": "postgresql+asyncpg://u:p@localhost/db"},
    "mcp": {"public_url": "https://app.example/mcp"},
}
door = {
    "name": "orchard-ledger", "url": "https://orchard.example/mcp", "issuer": "daimon",
    "audience": "orchard-ledger", "workspaces": ["discord:1"], "door": {"tools": []},
}
ordinary = {
    "name": "billing", "url": "https://billing.example/mcp", "issuer": "daimon",
    "audience": "billing",
}
settings = Settings.model_validate(base | {"mcp_identity": {"servers": [ordinary, door]}})
assert [server.name for server in settings.mcp_identity.servers] == ["billing"]
assert [server.name for server in settings.mcp_identity.doors] == ["orchard-ledger"]
assert settings.mcp_identity.door_names == frozenset({"orchard-ledger"})
try:
    McpIdentitySettings.model_validate({"servers": [door | {"door": None}]})
except ValueError as error:
    assert "invalid door registration" in str(error)
else:
    raise AssertionError("null door accepted")
try:
    McpIdentitySettings.model_validate({"servers": [ordinary | {"audience": "orchard-ledger"}, door]})
except ValueError as error:
    assert "invalid door audience" in str(error)
else:
    raise AssertionError("reserved audience accepted")
assert McpIdentitySettings.model_validate({"servers": []}).servers == []
assert McpIdentitySettings.model_validate_json(
    '{"servers":[{"door":null}],"servers":[]}'
).servers == []
"""
    _run(str(core_env / "bin/python"), "-I", "-c", registration, env=env)

    mcp_env = tmp_path / "mcp"
    _run("uv", "venv", "--python", "3.14", str(mcp_env), env=env)
    _run(
        "uv",
        "pip",
        "install",
        "--python",
        str(mcp_env / "bin/python"),
        *(str(path) for path in files),
        *(
            f"{name}=={locked[name]}"
            for name in ("anthropic", "fastmcp", "mcp", "sentry-sdk", "openai")
        ),
        env=env,
    )
    mounted = """
import asyncio
import httpx
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.config import Settings
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier

settings = Settings.model_validate({
    "database": {"url": "postgresql+asyncpg://u:p@localhost/db"},
    "mcp": {"public_url": "https://app.example/mcp"},
    "mcp_identity": {"servers": [{
        "name": "orchard-ledger", "url": "https://orchard.example/mcp", "issuer": "daimon",
        "audience": "orchard-ledger", "workspaces": ["discord:1"], "door": {"tools": []}
    }]},
})
app = create_mcp_app(settings=settings, auth=StaticTokenVerifier(tokens={}))

async def check():
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://app.example"
    ) as client:
        for path in ("/mcp-identity/orchard-ledger", "/mcp-identity/orchard-ledger/"):
            for method in ("GET", "POST", "DELETE", "OPTIONS"):
                response = await client.request(method, path, follow_redirects=False)
                assert (response.status_code, response.content) == (503, b"")
    mixed = Settings.model_validate({
        "database": {"url": "postgresql+asyncpg://u:p@localhost/db"},
        "mcp": {"public_url": "https://app.example/mcp"},
        "mcp_identity": {"servers": [
            settings.mcp_identity.doors[0],
            {"name": "billing", "url": "https://billing.example/mcp", "auth": "bearer",
             "workspaces": ["discord:1"], "agents": ["Billing"]},
        ], "bearers": {"billing": "synthetic-key"}},
    })
    mixed_app = create_mcp_app(settings=mixed, auth=StaticTokenVerifier(tokens={}))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=mixed_app), base_url="https://app.example"
    ) as client:
        sealed = await client.get("/mcp-identity/orchard-ledger")
        ordinary = await client.get("/mcp-identity/billing")
    assert (sealed.status_code, sealed.content) == (503, b"")
    assert ordinary.status_code == 401

asyncio.run(check())
"""
    _run(str(mcp_env / "bin/python"), "-I", "-c", mounted, env=env)

    archive = subprocess.run(
        ("git", "archive", "2740b4823af85e46eb94556cafaa17627fa12ead", "packages/door"),
        cwd=ROOT,
        env=env,
        capture_output=True,
        timeout=60,
        check=True,
    ).stdout
    before = tmp_path / "before"
    before.mkdir()
    with tarfile.open(fileobj=io.BytesIO(archive)) as contents:
        contents.extractall(before, filter="data")
    incompatible = tmp_path / "incompatible"
    _run(
        "uv",
        "build",
        "--wheel",
        "--out-dir",
        str(incompatible),
        str(before / "packages/door"),
        env=env,
    )
    assert len(list(incompatible.glob("daimon_door-0.5.0-*.whl"))) == 1
    result = subprocess.run(
        (
            "uv",
            "pip",
            "install",
            "--python",
            str(core_env / "bin/python"),
            "--no-index",
            "--find-links",
            str(incompatible),
            str(next(wheels.glob("daimon_core-*.whl"))),
            str(next(incompatible.glob("daimon_door-*.whl"))),
        ),
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode != 0
    assert "daimon-door>=0.6.0" in result.stderr
