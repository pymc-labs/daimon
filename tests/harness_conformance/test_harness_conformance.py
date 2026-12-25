"""The harness conformance kit against the current apps/harness, offline.

The harness runs as a child process on 127.0.0.1 (HARNESS_TEST_MODE=1) on each of its model loops:
the Agents SDK, Codex and, once per API style, the pinned pi. Its model endpoint is the scripted
fake model server on 127.0.0.1. Nothing leaves the machine and no real provider key is set.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
from collections.abc import AsyncIterator, Callable, MutableMapping
from pathlib import Path
from typing import Any

import pytest
from mux.testing.fake_model_server import FakeModelServer
from mux.testing.fake_model_server.runner import serve_app
from mux.testing.harness_conformance import CASES, FakeProvider, HarnessTarget, run_conformance
from mux.testing.harness_conformance.client import HarnessClient

CODEX_BINARY_VARIABLE = "HARNESS_CODEX_BINARY"
PI_BINARY_VARIABLE = "HARNESS_PI_BINARY"
# The pi loop runs once per API style it speaks: the style's name, the fake's API name and the
# path the harness's relay must call on the fake.
PI_STYLES = {
    "chat_completions": ("chat_completions", "/v1/chat/completions"),
    "responses": ("responses", "/v1/responses"),
    "messages": ("anthropic_messages", "/v1/messages"),
}
LOOPS = ["agents_sdk", "codex", *(f"pi:{style}" for style in PI_STYLES)]
# What every loop must list, and pi besides. A case gated on these alone must pass: a skip
# fails, so a loop that stops listing one of them turns the suite red. `isolation` may
# skip anywhere: it needs one tool identity per session, which this target does not run.
LISTED = {"command_limit", "file_parts", "keys_file", "open_events", "repositories", "search_tools"}
PI_LISTED = LISTED | {
    "complete",
    "cost_limit",
    "effort",
    "providers",
    "steer",
    "web_search",
    "workers",
    "zero_retention",
}
# How each loop names tools to the model. Codex exposes every harness tool as `harness_<name>`.
MODEL_NAMES: dict[str, dict[str, Callable[..., str]]] = {
    "agents_sdk": {},
    "codex": {
        "tool_name": lambda name: f"harness_{name}",
        "mcp_tool_name": lambda server, tool: f"harness_{server}__{tool}",
    },
}
PROCESS = Path(__file__).with_name("harness_process.py")
PROVIDER_KEY = "fake-provider-key"  # the fake never checks it
MODELS_TTL_S = 1.0
TOKEN = "conformance-token"  # not a secret: the harness listens on loopback only
SCRUBBED_PREFIXES = (
    "AZURE_",
    "OPENAI_",
    "ANTHROPIC_",
    "HARNESS_",
    "IDENTITY_",
    "MSI_",
    "GOOGLE_",
)
PROXY_VARIABLES = {"http_proxy", "https_proxy", "all_proxy"}


def offline_environment() -> dict[str, str]:
    """The parent's environment minus credentials and proxies, plus test mode."""
    kept = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith(SCRUBBED_PREFIXES) and name.lower() not in PROXY_VARIABLES
    }
    return {**kept, "HARNESS_TEST_MODE": "1", "NO_PROXY": "*"}


class HarnessProcess:
    """One harness child process on a fixed home; ``restart`` kills it and starts another."""

    def __init__(
        self, home: Path, fake_model_url: str, log: Path, loop: str, extra_env: dict[str, str]
    ) -> None:
        self.home, self.fake_model_url, self.log, self.loop = home, fake_model_url, log, loop
        self.extra_env = extra_env
        self.process: asyncio.subprocess.Process | None = None

    async def start(self) -> str:
        with self.log.open("ab") as stderr:
            self.process = await asyncio.create_subprocess_exec(
                sys.executable,
                str(PROCESS),
                "--home",
                str(self.home),
                "--fake-model-url",
                self.fake_model_url,
                "--token",
                TOKEN,
                "--loop",
                self.loop.partition(":")[0],
                "--codex-binary",
                os.environ.get(CODEX_BINARY_VARIABLE, ""),
                stdout=asyncio.subprocess.PIPE,
                stderr=stderr,
                env={**offline_environment(), **self.extra_env},
            )
        assert self.process.stdout is not None
        async with asyncio.timeout(60):
            line = (await self.process.stdout.readline()).decode().strip()
        assert line.startswith("PORT="), f"harness did not start; see {self.log}"
        return f"http://127.0.0.1:{line.removeprefix('PORT=')}"

    async def kill(self) -> None:
        """SIGKILL our own child: a crash, with no chance to clean up."""
        assert self.process is not None
        if self.process.returncode is None:
            self.process.send_signal(signal.SIGKILL)
        await self.process.wait()

    async def restart(self) -> str:
        await self.kill()
        return await self.start()


class ModelListing:
    """The fake model server, plus the ``GET .../models`` list a discovering provider reads."""

    def __init__(self, fake: FakeModelServer) -> None:
        self.fake = fake
        self.failing = False

    async def break_listing(self, failing: bool) -> None:
        self.failing = failing

    async def __call__(
        self,
        scope: MutableMapping[str, Any],
        receive: Callable[..., Any],
        send: Callable[..., Any],
    ) -> None:
        if scope["type"] != "http" or not (
            scope["method"] == "GET" and scope["path"].endswith("/models")
        ):
            await self.fake(scope, receive, send)
            return
        status = 500 if self.failing else 200
        body = {"data": [{"id": "fake-model"}]} if status == 200 else {"error": {"message": "down"}}
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [(b"content-type", b"application/json")],
            }
        )
        await send({"type": "http.response.body", "body": json.dumps(body).encode()})


def pi_providers(style: str) -> tuple[FakeProvider, ...]:
    """Two providers on the style under test: one that reports its cost, one that is free."""
    paid = FakeProvider(
        f"fake-{style}".replace("_", "-"),
        web_search_tool={"type": "fake_web_search"},
        zero_retention={"provider": {"zdr": True}},
    )
    return (paid, FakeProvider(f"{paid.id}-free", price="free"))


def providers_file(path: Path, fake_url: str, style: str) -> None:
    """The harness's providers file for ``pi_providers``; the first one is the default."""
    entries = [
        {
            "id": provider.id,
            "api": style,
            "base_url": fake_url + ("" if style == "messages" else "/v1"),
            "key_env": "FAKE_PROVIDER_KEY",
            "auth": "x_api_key" if style == "messages" else "bearer",
            "price": provider.price,
            "defaults": {"supports": ["effort"]},
            "web_search_tool": dict(provider.web_search_tool) if provider.web_search_tool else None,
            "zero_retention": dict(provider.zero_retention) if provider.zero_retention else None,
        }
        for provider in pi_providers(style)
    ]
    path.write_text(json.dumps({"default": entries[0]["id"], "provider": entries}))


async def expire_turn_deadline(client: HarnessClient, turn_id: str) -> None:
    response = await client.request("POST", f"/test/expire-deadline/{turn_id}")
    assert response.status_code == 204, response.text


@pytest.fixture(scope="module", params=LOOPS)
def loop(request: pytest.FixtureRequest) -> str:
    """Each model loop gets its own harness, fake model and full run of the cases."""
    name = str(request.param)
    variable = {"codex": CODEX_BINARY_VARIABLE, "pi": PI_BINARY_VARIABLE}.get(
        name.partition(":")[0]
    )
    if variable and not Path(os.environ.get(variable, "")).is_file():
        pytest.skip(f"{variable} does not point at the pinned binary")
    return name


@pytest.fixture(scope="module")
async def fake_model(loop: str) -> AsyncIterator[tuple[str, FakeModelServer, ModelListing]]:
    fake = FakeModelServer()
    listing = ModelListing(fake)
    async with serve_app(listing) as url:
        yield url, fake, listing


@pytest.fixture(scope="module")
async def target(
    loop: str,
    fake_model: tuple[str, FakeModelServer, ModelListing],
    tmp_path_factory: pytest.TempPathFactory,
) -> AsyncIterator[HarnessTarget]:
    url, fake, listing = fake_model
    root = tmp_path_factory.mktemp("harness")
    kind, _, style = loop.partition(":")
    extra: dict[str, str] = {}
    options: dict[str, Any] = {}
    if kind == "pi":
        providers_file(root / "providers.json", url, style)
        extra = {
            "HARNESS_LOOP": "pi",
            PI_BINARY_VARIABLE: os.environ[PI_BINARY_VARIABLE],
            "HARNESS_PROVIDERS_FILE": str(root / "providers.json"),
            "HARNESS_MODELS_TTL_S": str(MODELS_TTL_S),
            "FAKE_PROVIDER_KEY": PROVIDER_KEY,
        }
        options = {
            "providers": pi_providers(style),
            "models_ttl_s": MODELS_TTL_S,
            "fail_listing": listing.break_listing,
        }
    harness = HarnessProcess(root / "home", url, root / "harness.log", kind, extra)
    (root / "home").mkdir()
    base_url = await harness.start()
    try:
        yield HarnessTarget(
            base_url=base_url,
            token=TOKEN,
            model=fake,
            restart=harness.restart,
            timeout_s=30,
            expire_turn_deadline=expire_turn_deadline,
            **MODEL_NAMES.get(kind, {}),
            **options,
        )
    finally:
        await harness.kill()
    # Every model call the real loop made landed on the local fake, on the loop's own API path.
    api, path = PI_STYLES[style] if kind == "pi" else ("responses", "/openai/responses")
    assert {request.api for request in fake.requests} <= {api}
    assert all(request.headers["host"].startswith("127.0.0.1:") for request in fake.requests)
    assert all(request.path == path for request in fake.requests)
    secrets = {name for name in offline_environment() if name.startswith(SCRUBBED_PREFIXES)}
    assert secrets == {"HARNESS_TEST_MODE"}


@pytest.mark.parametrize("case", [case.name for case in CASES])
async def test_case(case: str, loop: str, target: HarnessTarget) -> None:
    [result] = await run_conformance(target, only=[case])
    print(f"{result.status.upper()} {result.name} {result.detail}")
    needs = {need for listed in CASES if listed.name == case for need in listed.needs}
    must_list = PI_LISTED if loop.startswith("pi:") else LISTED
    if result.status == "skip" and (case == "isolation" or not needs <= must_list):
        pytest.skip(result.detail)
    assert result.status == "pass", result.detail
