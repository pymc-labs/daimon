"""J10: a chat with an agent whose skills are Dynamic, from the first message to the files.

One person, one Discord guild, the real bot, turn pipeline, feature write path, session store
and MCP app; only the provider is simulated. The agent calls Daimon's tools with the
credential its provider session was given, while its turn is live (`Turn.during`).
Each test builds a whole install and runs about 30 seconds, which is why it is a journey.
"""

from __future__ import annotations

import io
import re
import tarfile
import uuid
from dataclasses import dataclass, field
from typing import Any

import httpx
import pytest
from daimon.adapters.mcp.server import create_mcp_app  # pyright: ignore[reportUnknownVariableType]
from daimon.core.agent_editing import (
    AgentActor,
    AgentEditDeps,
    AgentPatch,
    write_agent_patch,
)
from daimon.core.authz import Subject, Surface
from daimon.core.config import McpSettings
from daimon.core.features.registry import DYNAMIC
from daimon.core.features.service import FeatureActor, change_feature
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.thread_sessions import get_live_thread_session
from daimon.testing.asgi import asgi_lifespan, call_mcp_tool
from daimon.testing.sim.script import Turn
from pydantic import HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from starlette.types import ASGIApp

from .discord import PERSON, Discord, answer_of
from .world import World, world

SECRET = "sim-mcp-secret-of-at-least-32-bytes"
REPORT = (
    "quarterly-report",
    "Draft the quarterly report from the sales sheet",
    {
        "SKILL.md": b"# Quarterly report\nRun scripts/chart.py first.\n",
        "scripts/chart.py": b"x = 1\n",
    },
)
NOTES = (
    "meeting-notes",
    "Turn a call transcript into short notes",
    {"SKILL.md": b"# Meeting notes\nKeep it short.\n"},
)
NOTICE = "<daimon_skills>"
NONE_TO_LOAD = "no skills to load"


@dataclass
class Calls:
    """What the agent saw from Daimon's tools, as `(is_error, text)`, by label."""

    seen: dict[str, tuple[bool, str]] = field(default_factory=dict[str, tuple[bool, str]])
    credential: str = ""


@dataclass
class Setup:
    world: World
    discord: Discord
    app: ASGIApp
    report_id: str
    notes_id: str
    account_id: uuid.UUID
    own: frozenset[str]
    """The agent's own skills: the ones the feature governs."""


def _text(reply: dict[str, object]) -> tuple[bool, str]:
    """The tool result of one JSON-RPC reply, whether it succeeded or was refused."""
    if "error" in reply:
        return True, str(reply["error"])
    result: Any = reply["result"]
    return bool(result.get("isError")), "\n".join(c["text"] for c in result["content"])


async def _setup(w: World, *, dynamic: bool) -> Setup:
    """An installed guild whose default agent holds two custom skills of its own."""
    d = Discord(w)
    await d.install()
    tenant_id = d.tenant_id
    (agent,) = [a for a in w.api.ma.agents.values() if a["name"] == "default"]
    skill_ids = [w.api.add_skill(*skill) for skill in (REPORT, NOTES)]
    async with w.sessions.begin() as db:
        person = await get_or_create_platform_principal(
            db, tenant_id=tenant_id, platform="discord", external_id=str(PERSON)
        )
        await set_role(db, person.account_id, Role.ADMIN)
    editor = AgentActor(
        tenant_id=tenant_id,
        account_id=person.account_id,
        subject=Subject(is_admin=True, platform_user_id=str(person.account_id)),
        surface=Surface.WEB,
    )
    edit = AgentEditDeps(
        w.anthropic,
        w.sessions,
        public_url=str(w.settings.mcp.public_url),
        resolver_cache=w.deps.resolver_cache,
        door_names=frozenset(),
    )
    held = await w.anthropic.beta.agents.retrieve(str(agent["id"]))
    await write_agent_patch(
        edit,
        actor=editor,
        agent=held,
        patch=AgentPatch(
            skills=[{"type": "custom", "skill_id": i, "version": "latest"} for i in skill_ids]
        ),
        label="default",
        mcp_replace_allowed=False,
    )

    async def admin(_: object) -> bool:
        return True

    if dynamic:
        await change_feature(
            w.sessions,
            w.settings,
            FeatureActor(tenant_id, person.account_id, "web", None, admin),
            key="agent_skills",
            tier="agent",
            value=DYNAMIC,
            place=FeaturePlace(tenant_id, "discord", agent_id=str(agent["id"])),
        )
    app = create_mcp_app(settings=w.settings, sessionmaker=w.sessions, anthropic=w.anthropic)
    own = frozenset(k.skill_id for k in (await w.anthropic.beta.agents.retrieve(held.id)).skills)
    assert set(skill_ids) <= own, f"the agent holds its skills: {own}"
    report_id, notes_id = skill_ids
    return Setup(w, d, app, report_id, notes_id, person.account_id, own)


def _chat_credential(w: World) -> str:
    """The Daimon credential the newest provider session was given: the bearer token in the
    vault slot that names that session (its URL carries `daimon_session`)."""
    session = list(w.api.sessions.sessions.values())[-1]
    found = [
        c["auth"]["token"]
        for c in w.api.vaults.credentials.values()
        if c["vault_id"] in session.vault_ids and "daimon_session=" in c["auth"]["mcp_server_url"]
    ]
    assert len(found) == 1, f"one credential names the conversation: {len(found)}"
    return found[0]


async def _as_agent(s: Setup, token: str, tool: str, **arguments: object) -> tuple[bool, str]:
    """One call to a Daimon tool, as the provider session makes it with its credential."""
    return _text(await call_mcp_tool(s.app, token=token, name=tool, arguments=arguments))


def _sent(w: World, session_id: str) -> list[str]:
    """The text of every message the provider received for a session, in order."""
    return [
        part["text"]
        for sid, events in w.api.sessions.sent_batches
        if sid == session_id
        for event in events
        if event["type"] == "user.message"
        for part in event["content"]
        if part["type"] == "text"
    ]


async def _recorded(s: Setup, thread: int) -> tuple[tuple[str, str], ...]:
    """The skills the conversation's session record holds to load."""
    async with s.world.sessions() as db:
        row = await get_live_thread_session(
            db,
            tenant_id=s.discord.tenant_id,
            platform="discord",
            thread_id=str(thread),
            account_id=s.account_id,
        )
    assert row is not None and row.effective_config is not None, "the thread has a live session"
    return row.effective_config.loadable_skills


def _provider_skills(w: World, session_id: str) -> dict[str, str]:
    """skill id -> type, of what the provider session carries."""
    return {k.skill_id: k.type for k in w.api.sessions.sessions[session_id].agent.skills}


@pytest.fixture
def mcp() -> McpSettings:
    return McpSettings(
        public_url=HttpUrl("https://daimon.example.com/mcp"), jwt_secret=SecretStr(SECRET)
    )


async def test_a_dynamic_conversation_names_loads_and_serves_its_skills(
    mcp: McpSettings, db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with world(sessions, mcp=mcp) as w:
        s = await _setup(w, dynamic=True)
        mine, stale = Calls(), Calls()

        async def first() -> None:
            token = mine.credential = _chat_credential(w)
            mine.seen["list"] = await _as_agent(s, token, "list_loadable_skills")
            mine.seen["report"] = await _as_agent(s, token, "load_skill", name=REPORT[0])
            mine.seen["notes"] = await _as_agent(s, token, "load_skill", name=NOTES[0])
            mine.seen["unknown"] = await _as_agent(s, token, "load_skill", name="payroll")

        w.script.add(Turn("Report drafted.", during=first), Turn("Anything else?"))
        shown = await s.discord.say("draft the quarterly report")
        assert "Report drafted." in answer_of(shown), f"the reply is posted: {shown}"
        thread = s.discord.thread_of_last_reply()
        (sid,) = w.api.sessions.sessions

        sent = _sent(w, sid)
        assert len(sent) == 1 and NOTICE in sent[0], f"the first message carries the notice: {sent}"
        assert REPORT[0] in sent[0] and NOTES[0] in sent[0], "and names each skill"
        assert REPORT[1] in sent[0], "with what it is for"
        attached = _provider_skills(w, sid)
        assert not s.own & set(attached), f"none of the agent's skills attach: {attached}"
        assert attached, "the chat app's own skills still attach"
        recorded = await _recorded(s, thread)
        assert s.own == {skill_id for skill_id, _ in recorded}, (
            f"the session records them: {recorded}"
        )

        assert not w.api.violations, f"the agent's tool calls failed: {w.api.violations}"
        failed, listing = mine.seen["list"]
        assert not failed and REPORT[0] in listing and REPORT[1] in listing, listing
        assert NOTES[0] in listing and NOTES[1] in listing, listing
        failed, report = mine.seen["report"]
        assert not failed and "# Quarterly report" in report, f"SKILL.md loads: {report}"
        failed, notes = mine.seen["notes"]
        assert not failed and "# Meeting notes" in notes, f"SKILL.md loads: {notes}"
        assert "skill-files" not in notes, "a skill of one file gets no download"
        assert mine.seen["unknown"][0], "a skill the conversation does not hold is refused"

        link = re.search(r'curl -fsSL "https://daimon\.example\.com/skill-files/([^"]+)"', report)
        assert link, f"a skill with a second file gets its download command: {report}"
        async with (
            asgi_lifespan(s.app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=s.app),  # pyright: ignore[reportArgumentType]
                base_url="https://daimon.example.com",
            ) as http,
        ):
            got = await http.get(f"/skill-files/{link[1]}")
            forged = await http.get(f"/skill-files/{link[1]}x")
        assert got.status_code == 200, f"the link serves the files: {got.status_code}"
        with tarfile.open(fileobj=io.BytesIO(got.content), mode="r:gz") as tar:
            packed = {m.name: tar.extractfile(m).read() for m in tar if m.isfile()}  # type: ignore[union-attr]
        assert set(packed) == {"SKILL.md", "scripts/chart.py"}, f"both files: {sorted(packed)}"
        assert packed["scripts/chart.py"] == REPORT[2]["scripts/chart.py"], "byte for byte"
        assert forged.status_code == 404, "a tampered link serves nothing"

        # The same conversation again: no second notice, and the session stays.
        again = await s.discord.say("and a summary line", thread=thread)
        assert "Anything else?" in answer_of(again), f"the second reply: {again}"
        assert list(w.api.sessions.sessions) == [sid], "the session is not replaced"
        sent = _sent(w, sid)
        assert len(sent) == 2 and NOTICE not in sent[1], f"the notice is sent once: {sent}"

        # A different conversation: its own session, its own credential. The first one's
        # credential has no running conversation, so it reads none of this one's skills.
        async def second() -> None:
            stale.seen["list"] = await _as_agent(s, mine.credential, "list_loadable_skills")
            stale.seen["load"] = await _as_agent(s, mine.credential, "load_skill", name=REPORT[0])
            token = stale.credential = _chat_credential(w)
            stale.seen["own"] = await _as_agent(s, token, "list_loadable_skills")

        w.script.add(Turn("Other chat.", during=second))
        await s.discord.say("start something else")
        assert len(w.api.sessions.sessions) == 2, "a new conversation has its own session"
        assert stale.credential != mine.credential, "with its own credential"
        for label in ("list", "load"):
            failed, text = stale.seen[label]
            assert failed and NONE_TO_LOAD in text, f"another conversation's credential: {text}"
        assert not stale.seen["own"][0], "its own credential lists its skills"
        assert not s.discord.bot.errors, f"the bot raised: {s.discord.bot.errors}"
        w.network.assert_clean()


async def test_a_conversation_with_the_feature_at_its_default_has_its_skills_attached(
    mcp: McpSettings, db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with world(sessions, mcp=mcp) as w:
        s = await _setup(w, dynamic=False)
        calls = Calls()

        async def ask() -> None:
            token = _chat_credential(w)
            calls.seen["list"] = await _as_agent(s, token, "list_loadable_skills")
            calls.seen["load"] = await _as_agent(s, token, "load_skill", name=REPORT[0])

        w.script.add(Turn("Report drafted.", during=ask))
        shown = await s.discord.say("draft the quarterly report")
        assert "Report drafted." in answer_of(shown), f"the reply is posted: {shown}"
        (sid,) = w.api.sessions.sessions
        assert s.own <= set(_provider_skills(w, sid)), "the agent's skills attach"
        assert NOTICE not in "".join(_sent(w, sid)), "no notice is sent"
        assert await _recorded(s, s.discord.thread_of_last_reply()) == (), "nothing to load"
        for label in ("list", "load"):
            failed, text = calls.seen[label]
            assert failed and NONE_TO_LOAD in text, f"the loader refuses: {text}"
        assert not s.discord.bot.errors, f"the bot raised: {s.discord.bot.errors}"
        w.network.assert_clean()
