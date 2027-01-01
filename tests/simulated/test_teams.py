"""A Teams turn from a fresh install: boot provisioning, then the real Bot Framework service."""

from __future__ import annotations

import asyncio
import itertools
import math
import os
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass, field
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
from cryptography.fernet import Fernet
from daimon.adapters.mcp.server import create_mcp_app  # pyright: ignore[reportUnknownVariableType]
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.http_service import TeamsHttpService, create_teams_http_service
from daimon.adapters.teams.runtime import TeamsRuntime
from daimon.core.config import CryptoSettings, TeamsSettings
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.process_owner import OwnerHeartbeat
from daimon.core.turn import TerminationReason, render_termination_notice
from daimon.testing.asgi import asgi_lifespan
from daimon.testing.sim.script import Tool, Turn
from daimon.testing.sim.teams import BotFrameworkAPI
from microsoft_teams.apps.token_manager import TokenManager
from mux.contracts.ids import Provider
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from structlog.testing import capture_logs

from .test_without_anthropic import (
    MCP,
    _Daimon,  # pyright: ignore[reportPrivateUsage]
)
from .world import World, metering, switch_to, world

ENTRA, PERSON = str(uuid.UUID(int=0x5E7)), str(uuid.UUID(int=0xB0B))
CHANNEL, BOT = "19:sim@thread.tacv2", "28:sim-bot"


def _mention(text: str, *, id_: int) -> dict[str, Any]:
    """A channel post that @mentions the bot, as Bot Framework delivers it."""
    mention = "<at>daimon</at>"
    return {
        "type": "message",
        "id": str(id_),
        "channelId": "msteams",
        "serviceUrl": "https://smba.trafficmanager.net/teams",
        "from": {"id": f"29:{PERSON}", "aadObjectId": PERSON},
        "recipient": {"id": BOT, "name": "daimon"},
        "conversation": {
            "id": CHANNEL,
            "conversationType": "channel",
            "tenantId": ENTRA,
            "isGroup": True,
        },
        "channelData": {
            "tenant": {"id": ENTRA},
            "channel": {"id": CHANNEL},
            "team": {"id": "19:team@thread.tacv2"},
        },
        "text": f"{mention} {text}",
        "entities": [{"type": "mention", "text": mention, "mentioned": {"id": BOT}}],
    }


async def _idle(app: TeamsApp) -> None:
    """Wait for the work the service spawned: its boot sweep, provisioning and turns."""
    async with asyncio.timeout(30):
        await app._recovery  # pyright: ignore[reportPrivateUsage, reportGeneralTypeIssues]
        while tasks := list(app._tasks):  # pyright: ignore[reportPrivateUsage]
            await asyncio.gather(*tasks, return_exceptions=True)


@dataclass
class _Install:
    """A Teams service on its own install, signed in and answering."""

    world: World
    bot: BotFrameworkAPI
    tenant_id: uuid.UUID
    service: TeamsHttpService
    _ids: Iterator[int] = field(default_factory=lambda: itertools.count(1_700_000_000_100))

    async def ask(self, text: str) -> list[str]:
        """Post a mention, wait out its turn, and return everything it sent, in order."""
        sent = len(self.bot.texts())
        transport = httpx.ASGITransport(app=self.service.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://sim") as ingress:
            response = await ingress.post("/api/messages", json=_mention(text, id_=next(self._ids)))
        await _idle(self.service.turns)
        assert response.status_code == 200, f"{response.status_code}: {response.text}"
        return self.bot.texts()[sent:]


@asynccontextmanager
async def _own_tools(w: World) -> AsyncIterator[None]:
    """Daimon's own MCP server, up: a turn copies an agent's skills only when it can read it."""
    app = create_mcp_app(settings=w.settings, sessionmaker=w.sessions, anthropic=w.anthropic)
    daimon = _Daimon(httpx.ASGITransport(app=app))  # pyright: ignore[reportArgumentType]
    w.network.fakes[daimon.host] = daimon
    async with asgi_lifespan(app):
        yield


@asynccontextmanager
async def _installed(
    engine: AsyncEngine, provider: Provider, *, skills: tuple[str, ...] = ()
) -> AsyncIterator[_Install]:
    """The service provisions its tenant at boot; an admin then gives the default agent
    custom `skills` and picks `provider`."""
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    teams = TeamsSettings(
        client_id="sim-bot", client_secret=SecretStr("sim"), tenant_id=ENTRA, enabled=True
    )
    crypto = CryptoSettings(keys=(SecretStr(Fernet.generate_key().decode()),))
    async with (
        world(sessions, teams=teams, crypto=crypto, **({"mcp": MCP} if skills else {})) as w,
        httpx.AsyncClient() as http,
    ):
        bot = BotFrameworkAPI(tenant=ENTRA)
        w.network.fakes[bot.host] = bot
        runtime = TeamsRuntime(
            settings=w.settings,
            anthropic=w.anthropic,
            sessionmaker=w.sessions,
            billing_config=None,
            http_client=http,
            resolver_cache=w.deps.resolver_cache,
            turn_deps=w.deps,
            deployment_default=w.deps.deployment_default,
            heartbeat=OwnerHeartbeat(confirmed_at=math.inf),  # alive until the test ends it
        )
        tenant_id = derive_tenant_uuid(platform="teams", workspace_id=ENTRA)
        # Bot Framework's sign-in (MSAL) and its JWT checks are the platform's, not ours.
        with (
            patch.dict(os.environ, {"DANGEROUSLY_ALLOW_UNAUTHENTICATED_REQUESTS": "true"}),
            patch.object(TokenManager, "get_app_token", AsyncMock(return_value="sim-token")),
        ):
            service = create_teams_http_service(settings=teams, runtime=runtime)
            async with _own_tools(w) if skills else nullcontext(), asgi_lifespan(service.app):
                await _idle(service.turns)  # the boot sweep provisioned and seeded the tenant
                if skills:
                    (agent,) = [a for a in w.api.ma.agents.values() if a["name"] == "default"]
                    held = [w.api.add_skill(name, "Fixture.", {}) for name in skills]
                    await w.anthropic.beta.agents.update(
                        agent["id"],
                        version=agent["version"],
                        skills=[{"type": "custom", "skill_id": id_} for id_ in held],
                    )
                await switch_to(w, tenant_id, provider, platform="teams", user_id=PERSON)
                yield _Install(w, bot, tenant_id, service)
        w.network.assert_clean()


async def test_a_fresh_install_answers_on_gemini(
    db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    async with _installed(db_nullpool_engine, "gemini") as install:
        w, bot = install.world, install.bot
        tool = Tool("discord_search_messages", {"query": "launch notes"}, server="daimon-mcp")
        w.script.add(Turn("Found the launch notes.", tool, input_tokens=1500, output_tokens=90))
        await install.ask("launch notes?")
        shown, ids = bot.texts(), [i for i, _ in bot.activities]
        card = [t for i, t in zip(ids, shown, strict=True) if i == ids[0]]
        assert card[0].startswith("**Thinking…**"), f"the turn shows progress first: {shown}"
        assert card[-1] == "Done.", f"the card closes: {shown}"
        assert "<at>you</at>\n\nFound the launch notes." in shown, (
            f"the answer is a new message that mentions the asker: {shown}"
        )
        assert "used" in shown[-1] and "gemini" in shown[-1], f"the footer shows cost: {shown}"
        metered, billed = await metering(w, install.tenant_id, "gemini")
        assert metered == billed and w.gemini.reported, f"metered on Gemini: {metered} != {billed}"


async def test_a_first_openai_answer_outlasts_a_busy_skill_check(
    db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    """The first turn copies the agent's skills to OpenAI, which refuses uploads while its
    archive check is busy: a short spell costs nothing, a long one says so and when to retry."""
    async with _installed(db_nullpool_engine, "openai", skills=("report", "notes")) as install:
        openai = install.world.openai
        openai.busy_skill_uploads = 10_000
        with capture_logs() as logs:
            shown = await install.ask("launch notes?")
        busy = render_termination_notice(TerminationReason.RATE_LIMITED)
        assert busy is not None
        assert f"{busy.title}\n\n{busy.next_step}" in shown[-1], f"it says who is busy: {shown}"
        [failed] = [line for line in logs if line["event"] == "turn.user_failure"]
        assert failed["reason"] == "rate_limited", failed
        assert not openai.sessions, "no conversation began without the agent's skills"

        openai.busy_skill_uploads, before = 3, len(openai.requests("POST", "/v1/skills"))
        install.world.script.add(Turn("Found the launch notes."))
        shown = await install.ask("launch notes?")
        assert any("Found the launch notes." in text for text in shown), f"it answers: {shown}"
        uploads = openai.requests("POST", "/v1/skills")[before:]
        keys = {seen.headers["idempotency-key"] for seen in uploads}
        assert len(uploads) == len(keys) + 3, "each refused upload went again under its own key"
