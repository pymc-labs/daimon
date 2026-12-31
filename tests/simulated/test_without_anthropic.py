"""An install keyed only for OpenAI or Gemini: the seeded default agent replies, through the real bot."""

from __future__ import annotations

import httpx
import pytest
from daimon.adapters.mcp.server import create_mcp_app  # pyright: ignore[reportUnknownVariableType]
from daimon.core.backend_check import CheckContext, CheckIdentity, check_backend
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.config import McpSettings
from daimon.core.defaults.owned import owned_scope, resolve_owned_agent
from daimon.testing.asgi import asgi_lifespan
from daimon.testing.sim.discord import DiscordAPI
from daimon.testing.sim.network import StrictFake
from daimon.testing.sim.script import Turn
from mux.contracts.config import BackendConfig
from mux.contracts.ids import Provider
from pydantic import HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from .discord import CHANNEL, GUILD, PERSON, Discord, answer_of
from .world import world

MCP = McpSettings(
    public_url=HttpUrl("https://daimon.example.com/mcp"),
    jwt_secret=SecretStr("sim-mcp-secret-of-at-least-32-bytes"),
)


class _Daimon(StrictFake):
    """Daimon's own MCP server at its public URL, as the provider and the catalogue read reach it."""

    def __init__(self, transport: httpx.ASGITransport) -> None:
        super().__init__(host="daimon.example.com")
        for method in ("GET", "POST", "DELETE"):
            self.route(method, "/mcp", lambda r, m: transport.handle_async_request(r))

    def refuse(self, status: int, message: str, param: str | None = None) -> httpx.Response:
        return httpx.Response(status, json={"error": message})


@pytest.mark.parametrize("provider", ["openai", "gemini"])
async def test_the_seeded_agent_replies_on_a_keyless_install(
    provider: Provider,
    db_preflight: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The seeded agent is born on the keyed provider and replies with no admin opt-in."""
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with world(sessions, keyed=(provider,), mcp=MCP) as w:
        app = create_mcp_app(settings=w.settings, sessionmaker=w.sessions, anthropic=w.anthropic)
        rest = DiscordAPI(guild=GUILD, owner=PERSON)
        w.network.fakes[rest.host] = rest
        daimon = _Daimon(httpx.ASGITransport(app=app))  # pyright: ignore[reportArgumentType]
        w.network.fakes[daimon.host] = daimon
        async with asgi_lifespan(app):
            d = Discord(w)
            await d.install()
            fake = w.openai if provider == "openai" else w.gemini
            real_handle = fake.handle
            held_at_provider: list[bool] = []
            identity = CheckIdentity.of(
                d.tenant_id, routing_name="daimon", agent_id="daimon", names=("daimon",)
            )

            async def observe_provider_request(request: httpx.Request) -> httpx.Response:
                if request.method == "POST":
                    async with sessions() as db:
                        rows = await check_backend(
                            db,
                            CheckContext(platform="discord", identity=identity),
                            tenant_id=d.tenant_id,
                            target=provider,
                        )
                    held_at_provider.append(
                        any(
                            item.kind == "running-reply" and item.verdict == "breaks"
                            for item in rows
                        )
                    )
                return await real_handle(request)

            monkeypatch.setattr(fake, "handle", observe_provider_request)
            w.script.add(Turn("Hello."))
            w.script.add(Turn("Still here."))
            first = await d.say("hello")
            assert "Hello." in answer_of(first), f"the seeded agent replies: {first}"
            assert any(held_at_provider), "the provider-born turn was listed while it ran"
            async with sessions() as db:
                ended = await check_backend(
                    db,
                    CheckContext(platform="discord", identity=identity),
                    tenant_id=d.tenant_id,
                    target=provider,
                )
            assert not any(item.kind == "running-reply" for item in ended)
            thread = d.thread_of_last_reply()
            again = await d.say("are you there?", thread=thread)
            assert "Still here." in answer_of(again), f"the next turn replies too: {again}"
        fake = w.openai if provider == "openai" else w.gemini
        assert len(fake.reported) == 3, (
            f"the title and both turns ran on {provider}: {fake.reported}"
        )
        assert not w.api.seen, f"no Anthropic request on a keyless install: {w.api.seen}"
        assert not d.bot.errors, f"the bot raised: {d.bot.errors}"
        w.network.assert_clean()


async def test_a_pinned_channel_turn_has_a_running_reply(
    db_preflight: None, db_nullpool_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with world(sessions, keyed=("openai", "gemini"), mcp=MCP) as w:
        app = create_mcp_app(settings=w.settings, sessionmaker=w.sessions, anthropic=w.anthropic)
        rest = DiscordAPI(guild=GUILD, owner=PERSON)
        w.network.fakes[rest.host] = rest
        daimon = _Daimon(httpx.ASGITransport(app=app))  # pyright: ignore[reportArgumentType]
        w.network.fakes[daimon.host] = daimon
        async with asgi_lifespan(app):
            d = Discord(w)
            await d.install()
            born = await resolve_owned_agent(sessions, owned_scope(d.tenant_id, None), "daimon")
            assert born.spec.model.provider == "openai"
            async with sessions.begin() as db:
                await set_channel_backend(
                    db,
                    channel_ref(d.tenant_id, "discord", str(CHANNEL)),
                    BackendConfig(
                        backend="gemini", profile="gemini.inline_reuse", model="gemini-3.8-flash"
                    ),
                )
            identity = CheckIdentity.of(
                d.tenant_id, routing_name="daimon", agent_id="daimon", names=("daimon",)
            )
            real_handle = w.gemini.handle
            saw_running: list[bool] = []

            async def observe_provider_request(request: httpx.Request) -> httpx.Response:
                if request.method == "POST":
                    async with sessions() as db:
                        rows = await check_backend(
                            db,
                            CheckContext(platform="discord", identity=identity),
                            tenant_id=d.tenant_id,
                            target="openai",
                        )
                    saw_running.append(any(row.kind == "running-reply" for row in rows))
                return await real_handle(request)

            monkeypatch.setattr(w.gemini, "handle", observe_provider_request)
            w.script.add(Turn("Hello from the pinned channel."))
            reply = await d.say("hello")
            assert "Hello from the pinned channel." in answer_of(reply)
            assert any(saw_running), "the pinned turn was listed while its reply ran"
            async with sessions() as db:
                ended = await check_backend(
                    db,
                    CheckContext(platform="discord", identity=identity),
                    tenant_id=d.tenant_id,
                    target="openai",
                )
            assert not any(row.kind == "running-reply" for row in ended)
        w.network.assert_clean()
