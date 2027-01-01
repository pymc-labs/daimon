"""A private job's fire on hosted Gemini, from the scheduler's tick to its owner's chat, on an
agent of the shape a deployment has. The product makes every row of the run here: its
execution, binding, lease and origin. Only the provider, Discord and the clock are replaced."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import closing, nullcontext
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import jwt
import pytest
from daimon.adapters.discord.routine_delivery import make_discord_routine_poster
from daimon.adapters.scheduler.main import _build_fire  # pyright: ignore[reportPrivateUsage]
from daimon.core._models import (
    Account,
    AgentToolRuleRecord,
    ExecutionGrant,
    McpToken,
    OpsEvent,
    SkillSize,
    Tenant,
    TurnOrigin,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import DirectMessagePolicy, McpIdentitySettings
from daimon.core.defaults.loader import load_platform_skills
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    tenant_scoped_display_title,
)
from daimon.core.discord_membership import open_discord_dm
from daimon.core.features.registry import DYNAMIC
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.mcp_auth import token_jti
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.neutral_resources import NeutralResourceHost
from daimon.core.ops_events import drain_ops_events
from daimon.core.private_job_words import (
    PRIVATE_CHAT_REFUSAL,
    PRIVATE_CHAT_UNAVAILABLE,
    PRIVATE_GATE_REFUSAL,
    PRIVATE_PINNED_REFUSAL,
    PRIVATE_PROVIDER_REFUSAL,
)
from daimon.core.routine_delivery import poll_deliveries_once
from daimon.core.scheduler import RoutineDispatcher, run_one_tick
from daimon.core.stores import tenant_ledger
from daimon.core.stores.direct_messages import set_dm_agent_name, set_dm_enabled
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.routines import get_routine
from daimon.core.stores.seeded_skills import record_seeded_skill
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.gemini_state import SQLiteGeminiStorage
from daimon.core.turn.runtime_manifest import prepare_source
from daimon.core.turn.unattended import dm_private_run
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.asgi import mcp_session
from daimon.testing.builders import new_routine, set_routine_private
from daimon.testing.factories import make_platform_principal
from daimon.testing.private_job_grid import (
    GUIDE,
    GUIDE_NAME,
    SKILL_EDITS,
    SKILL_ROWS,
    TOOL_EDITS,
    TOOL_ROWS,
    SkillRow,
    ToolRow,
    record_saved_list,
    set_row_features,
    skill_list,
)
from daimon.testing.settings_mock import bare_settings
from mux.drivers.gemini import GeminiManagedAgents
from mux.drivers.gemini.deployment import configured_catalog_transport, configured_transport
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from mux.testing.drivers.gemini.edge import UNUSED, USED, environment_read, setup_failed
from sqlalchemy import delete, event, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from ..test_agent_backend import owned as owned
from .test_contained_preparation import bound, deployed_server, sent
from .test_declared_drop_preparation import switched_request as switched_request
from .test_gemini_template_mcp import _prepared  # pyright: ignore[reportPrivateUsage]
from .test_gemini_template_mcp import template as template
from .test_private_run import (
    CHAT_APP,
    EMPTY_ENVIRONMENT,
    LOADER,
    OF_THEM,
    PRODUCTION,
    SKILLS,
    recorded,
    served_skills,
    server_id,
)

OWNER, OWNER_CHAT, ROOM = "555", "456", "777"
SWITCHED = pytest.mark.parametrize("switched_request", [PRODUCTION], indirect=True)
#: The same agent with one of its 29 skills, for the cases that are not about skills.
ONE_SKILL = {**PRODUCTION, "skills": PRODUCTION["skills"][:1]}
WITH_ONE_SKILL = pytest.mark.parametrize("switched_request", [ONE_SKILL], indirect=True)

#: The one setting a private job on Gemini needs.
FEATURES = {"provider_private_jobs": "on"}
#: Its server lists no memory tool while nobody is there. The long jobs are off here, which
#: leaves the tool that reads one.
GIVEN = OF_THEM | LOADER
SHOWN = GIVEN - {"memory_view"}


@pytest.fixture(scope="module")
def server_features() -> dict[str, str]:
    """What the tool server has On; a case may set its own (`monkeypatch.setitem`)."""
    return dict(FEATURES)


@pytest.fixture(scope="module")
async def one_server(
    db_committing_pool: AsyncEngine, server_features: dict[str, str]
) -> AsyncIterator[Callable[[Any], Any]]:
    """The deployed server for a case's agent, built once for the file: making its 296 tools
    takes seconds. It reads every row live, and each case has a workspace of its own."""
    case: dict[str, Any] = {}
    sessions = async_sessionmaker(db_committing_pool, expire_on_commit=False)

    def serve(switched: Any) -> Any:
        request, *_ = switched
        case["router"] = switched[5]
        if "server" not in case:
            deps = replace(request.deps, sessionmaker=sessions, anthropic=client)
            whole = (replace(request, deps=deps), *switched[1:])
            case["server"] = deployed_server(whole, discord=CHAT_APP, features=server_features)
        return case["server"]

    async with build_fake_anthropic(lambda call: case["router"].dispatch(call)) as client:
        yield serve


@pytest.fixture
async def source_mcp(switched_request: Any, one_server: Callable[[Any], Any]) -> Any:
    await recorded(switched_request)
    switched_request[5].add_agent_list(switched_request[0].admission.agent)
    return one_server(switched_request)


@dataclass
class Fire:
    """One saved private job, the scheduler that fires it, and what the edges saw."""

    request: Any
    deps: Any
    settings: Any
    server: Any
    routine: Any
    calls: list[httpx.Request]
    opened: list[httpx.Request] = field(default_factory=list[httpx.Request])
    told: list[str] = field(default_factory=list[str])
    chat_status: int = 200
    chat: str | None = OWNER_CHAT

    @property
    def made(self) -> list[str]:
        """What the provider was asked to make for the run. The saved copy of its agent is not
        the run's: admission makes that one, for whoever asks the agent first."""
        asked = [str(call.url.path) for call in self.calls if call.method != "GET"]
        return [path for path in asked if path != "/v1beta/agents"]

    @property
    def runs(self) -> list[dict[str, Any]]:
        """The bodies of the runs asked of the provider."""
        sent = [c for c in self.calls if c.method == "POST" and "interactions" in c.url.path]
        return [json.loads(call.content) for call in sent]

    async def tick(self) -> Any:
        async def notify(row: Any, reason: str, _channel_told: bool) -> None:
            if row.id == self.routine.id:  # the tick also fires what other tests left due
                self.told.append(reason)

        fire = await _build_fire(
            client=self.deps.anthropic,
            sm=self.deps.sessionmaker,
            settings=self.settings,
            deployment_default=self.deps.deployment_default,
            resolver_cache=new_resolver_cache(),
            membership_resolver=self.deps.membership_resolver,
            dm_turn_deps=self.deps,
            notify_owner=notify,
        )
        dispatcher = RoutineDispatcher(1)
        try:
            await run_one_tick(
                now=datetime.now(UTC),
                sm=self.deps.sessionmaker,
                fire=fire,
                max_age=timedelta(minutes=5),
                max_concurrent_fires=1,
                dispatch_timeout_s=60,
                dispatcher=dispatcher,
                wait_for_completion=True,
                notify_owner=notify,
            )
        finally:
            await dispatcher.close()
        async with self.deps.sessionmaker() as db:
            return await get_routine(db, self.routine.id, tenant_id=self.routine.tenant_id)

    async def origins(self) -> int:
        async with self.deps.sessionmaker() as db:
            mine = TurnOrigin.tenant_id == self.request.tenant_id
            return await db.scalar(select(func.count(TurnOrigin.id)).where(mine)) or 0


@pytest.fixture
async def fire(
    template: Any, switched_request: Any, source_mcp: Any, monkeypatch: pytest.MonkeyPatch
) -> Fire:
    ordinary, _, _, calls, _ = template
    switched_request[5].add_agent_list(ordinary.admission.agent)

    async def member(*_args: object) -> Membership:
        return Membership(is_member=True, is_admin=False)

    settings = bare_settings().model_copy(
        update={
            "features": FEATURES,
            "mcp": ordinary.deps.mcp,
            "mcp_identity": McpIdentitySettings(),
            "discord": CHAT_APP,
        }
    )
    deps = replace(
        ordinary.deps,
        settings=settings,
        public_url=str(ordinary.deps.mcp.public_url),
        membership_resolver=CachedMembershipResolver(member),
    )
    agent = ordinary.admission.agent
    name = (agent.metadata or {}).get(MA_METADATA_KEY_NAME, agent.name)
    async with deps.sessionmaker.begin() as db:
        tenant = await db.get(Tenant, ordinary.tenant_id)
        account = await db.get(Account, ordinary.admission.account_id)
        assert tenant is not None
        tenant.external_id = server_id(tenant.id)
        await tenant_ledger.insert_entry(
            db, tenant_id=tenant.id, delta_usd=Decimal("10.00"), reason="trial",
            idempotency_key=f"trial:{tenant.id}",
        )  # fmt: skip
        await make_platform_principal(
            db, platform="discord", external_id=OWNER, tenant=tenant, account=account
        )
        await set_dm_enabled(db, tenant_id=tenant.id, enabled=True)
        await set_dm_agent_name(db, tenant_id=tenant.id, agent_name=name)
        routine = await new_routine(
            db, tenant.id, created_by_user_id=OWNER, agent_id=agent.id, agent_name=name,
            cron_expr="0 9 * * *", trigger_message="Read my rooms", destination_kind="dm",
            destination_id=OWNER, channel_id=ROOM, source_channel_id=ROOM, source_provenance_known=True,
            # A tick claims twenty, the oldest first: this one before what other tests left due.
            next_fire_at=datetime.now(UTC) - timedelta(minutes=4),
        )  # fmt: skip
        await set_routine_private(db, routine.id)
    await _prepared(ordinary)  # the switch, long before any fire, made the agent's copy
    calls.clear()
    made = Fire(ordinary, deps, settings, source_mcp, routine, calls)

    def discord(request: httpx.Request) -> httpx.Response:
        made.opened.append(request)
        return httpx.Response(made.chat_status, json={"id": made.chat})

    async def offline_open(token: str, user_id: str) -> str:
        return await open_discord_dm(token, user_id, transport=httpx.MockTransport(discord))

    monkeypatch.setattr(
        "daimon.adapters.scheduler.main.open_discord_dm", offline_open
    )  # patch-ok: the scheduler factory binds this opener by module name; the wrapper calls the real opener at an offline HTTP edge
    return made


def at_the_provider(monkeypatch: pytest.MonkeyPatch, answer: Callable[..., Any]) -> None:
    """`answer(request)` before the provider's ordinary answer; None leaves that one."""
    ordinary = httpx.MockTransport.handle_async_request

    async def handle(self: httpx.MockTransport, call: httpx.Request) -> httpx.Response:
        found = await answer(call) if "v1beta" in call.url.path else None
        return found if found is not None else await ordinary(self, call)

    monkeypatch.setattr(httpx.MockTransport, "handle_async_request", handle)


async def _call(fire: Fire, token: str, name: str, arguments: dict[str, Any]) -> tuple[bool, str]:
    answer = await mcp_session(
        fire.server, token=token, method="tools/call",
        params={"name": name, "arguments": arguments},
    )  # fmt: skip
    result = answer["result"]
    return not result["isError"], "".join(part.get("text", "") for part in result["content"])


@SWITCHED
async def test_a_private_job_runs_on_gemini_and_reports_to_its_owner_alone(
    fire: Fire, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its first tool calls come before the create is answered, so all they need is saved."""
    seen: dict[str, Any] = {}

    async def while_it_runs(call: httpx.Request) -> None:
        if call.method != "POST" or "interactions" not in call.url.path:
            return
        (server,) = json.loads(call.content)["tools"]
        token = server["headers"]["Authorization"].removeprefix("Bearer ")
        listed = await mcp_session(fire.server, token=token, method="tools/list")
        seen["listed"] = {tool["name"] for tool in listed["result"]["tools"]}
        seen["skills"] = await _call(fire, token, "list_loadable_skills", {})
        seen["now"] = await _call(fire, token, "now", {})
        seen["last skill"] = await _call(fire, token, "load_skill", {"name": SKILLS[-1]})
        seen["send"] = await _call(fire, token, "send_message", {"channel_id": "1", "text": "hi"})
        async with fire.deps.sessionmaker() as db:
            mine = TurnOrigin.tenant_id == fire.request.tenant_id
            (origin,) = (await db.scalars(select(TurnOrigin).where(mine))).all()
            seen["stamped"] = origin.lease_holder is not None and origin.lease_fence is not None
            seen["person"] = (origin.attended, origin.human_invocation)

    at_the_provider(monkeypatch, while_it_runs)
    after = await fire.tick()
    assert after.last_error is None
    (run,) = fire.runs
    assert run["tools"][0]["name"] == "daimon_mcp"
    assert set(run["tools"][0]["allowed_tools"][0]["tools"]) == GIVEN
    made = [c for c in fire.calls if c.method == "POST" and c.url.path.endswith("/environments")]
    assert [json.loads(call.content) for call in made] == [EMPTY_ENVIRONMENT]
    assert seen["listed"] == SHOWN
    assert all(f"About {skill}" in seen["skills"][1] for skill in SKILLS)
    assert seen["now"][0] is True
    assert seen["last skill"][0] is True and f"The text of {SKILLS[-1]}." in seen["last skill"][1]
    assert seen["send"][0] is False
    assert (seen["stamped"], seen["person"]) == (True, (False, False))
    assert [json.loads(call.content) for call in fire.opened] == [{"recipient_id": OWNER}]

    ((recipient, said),) = await _delivered(fire)
    assert recipient == int(OWNER) and said.endswith("answer")
    assert fire.told == []


@WITH_ONE_SKILL
async def test_each_fire_of_a_private_job_runs_and_reports_in_a_scope_of_its_own(
    fire: Fire, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports: list[list[tuple[int, str]]] = []
    scopes: list[tuple[str, str]] = []  # each run's place, and the chat its tools call from
    mine = {"tenant": fire.request.tenant_id}

    async def while_it_runs(call: httpx.Request) -> None:
        if _running(call):
            async with fire.deps.sessionmaker() as db:
                asked = text(
                    "SELECT thread_id, chat_session_id FROM turn_origins WHERE tenant_id = :tenant"
                )
                ((thread, chat),) = (await db.execute(asked, mine)).all()
                scopes.append((thread, chat))

    at_the_provider(monkeypatch, while_it_runs)
    for _ in range(2):
        async with fire.deps.sessionmaker.begin() as db:
            await db.execute(
                text("UPDATE routines SET next_fire_at = :due WHERE id = :id"),
                {"due": datetime.now(UTC) - timedelta(minutes=4), "id": fire.routine.id},
            )
        assert (await fire.tick()).last_error is None
        reports.append(await _delivered(fire))
    assert [[user for user, _ in report] for report in reports] == [[int(OWNER)], [int(OWNER)]]
    assert all(said.endswith("answer") for report in reports for _, said in report)
    first, second = fire.runs
    assert first["environment"] != second["environment"]
    async with fire.deps.sessionmaker() as db:
        sessions = (
            await db.execute(
                text(
                    "SELECT session_id, run_id, replaces FROM contained_sessions"
                    " WHERE tenant_id = :tenant"
                ),
                mine,
            )
        ).all()
    assert len(scopes) == len(dict(scopes)) == len({chat for _, chat in scopes}) == 2
    assert len({row.run_id for row in sessions}) == len({row.session_id for row in sessions}) == 2
    assert [row.replaces for row in sessions] == [None, None]


async def _delivered(fire: Fire, changed: str | None = None) -> list[tuple[int, str]]:
    """What Discord's own poster sends of the job's result; `changed` runs on the job once the
    delivery is claimed and the chat is open."""
    sent: list[tuple[int, str]] = []
    server = int(server_id(fire.request.tenant_id))

    async def open_dm(guild: int, user: int) -> Any:
        if guild != server:  # the poll also takes what other tests left due
            return SimpleNamespace(send=nowhere)
        if changed is not None:
            async with fire.deps.sessionmaker.begin() as db:
                await db.execute(text(changed), {"id": fire.routine.id})

        async def send(content: str, **_rest: object) -> None:
            sent.append((user, content))

        return SimpleNamespace(send=send)

    async def nowhere(_content: str, **_rest: object) -> None: ...

    async def no_channel(_channel: int) -> Any:
        raise AssertionError("a private job's result goes to no channel")

    poster = make_discord_routine_poster(
        fire.deps.sessionmaker,
        fetch_channel=no_channel,
        open_dm=open_dm,
        dm_policy=lambda _job: DirectMessagePolicy(),
        membership_resolver=fire.deps.membership_resolver,
    )
    await poll_deliveries_once(
        fire.deps.sessionmaker, platform="discord", post=poster, now=datetime.now(UTC)
    )
    return sent


@WITH_ONE_SKILL
@pytest.mark.parametrize(
    "changed",
    [
        "UPDATE routines SET private = false WHERE id = :id",
        "UPDATE routines SET private = false, destination_kind = 'channel', destination_id = '77' "
        "WHERE id = :id",
    ],
    ids=["made-shared", "sent-elsewhere"],
)
async def test_a_private_result_is_sent_nowhere_once_its_job_changed(
    fire: Fire, changed: str
) -> None:
    assert (await fire.tick()).delivery_payload == "answer"
    assert await _delivered(fire, changed) == []


@pytest.mark.parametrize(
    "switched_request",
    [{**ONE_SKILL, "metadata": {MA_METADATA_KEY_MANAGED: "true", MA_METADATA_KEY_NAME: "default"}}],
    indirect=True,
)
@pytest.mark.parametrize(
    ("features", "readable", "granted", "named"),
    [
        ({"platform_skills": "on"}, True, [[SKILLS[0], "1"], [GUIDE, "1"]], True),
        ({"platform_skills": "off"}, True, [[SKILLS[0], "1"]], False),
        ({"platform_skills": "on"}, False, [[SKILLS[0], "1"]], True),
        ({"platform_skills": "off"}, False, [[SKILLS[0], "1"]], False),
        # Gemini opens no skill with this tool, so having it Off takes none away.
        (
            {"platform_skills": "on", "tool.read": "off"},
            True,
            [[SKILLS[0], "1"], [GUIDE, "1"]],
            True,
        ),
    ],
    ids=["on", "off", "on-unreadable", "off-unreadable", "on-without-read"],
)
async def test_a_skill_that_daimon_adds_reaches_a_private_job_only_where_it_is_on(
    fire: Fire,
    switched_request: Any,
    monkeypatch: pytest.MonkeyPatch,
    features: dict[str, str],
    readable: bool,
    granted: list[list[str]],
    named: bool,
) -> None:
    """The default agent's guide on Discord, which its own list does not name: what the run is
    granted, whether it loads, and whether the agent is told of it, to load or to go without."""
    router, tenant = switched_request[5], fire.request.tenant_id
    served_skills(router, gone=frozenset() if readable else frozenset({GUIDE}))
    title = tenant_scoped_display_title(tenant_id=tenant, name=GUIDE_NAME)
    router.add("GET", r"/v1/skills$", lambda *_: skill_list(title))
    async with fire.deps.sessionmaker.begin() as db:
        await record_seeded_skill(
            db, tenant_id=tenant, name=GUIDE_NAME, content_hash="1", anthropic_id=GUIDE
        )
        for key, value in features.items():
            await set_feature_value(
                db, tenant_id=tenant, target=FeatureTarget("workspace"), key=key,
                value=value, set_by=None, surface="chat",
            )  # fmt: skip
    fire.deps = replace(
        fire.deps, platform_skills=load_platform_skills(fire.settings.defaults_root)
    )
    loaded: list[bool] = []

    async def while_it_runs(call: httpx.Request) -> None:
        if call.method == "POST" and "interactions" in call.url.path:
            (server,) = json.loads(call.content)["tools"]
            token = server["headers"]["Authorization"].removeprefix("Bearer ")
            loaded.append((await _call(fire, token, "load_skill", {"name": GUIDE}))[0])

    at_the_provider(monkeypatch, while_it_runs)
    after = await fire.tick()
    assert after.last_error is None
    assert loaded == [[GUIDE, "1"] in granted]
    async with fire.deps.sessionmaker() as db:
        (grant,) = await db.scalars(
            select(McpToken.contained).where(
                McpToken.tenant_id == tenant, McpToken.contained.is_not(None)
            )
        )
    assert sorted(grant["skills"]) == sorted(granted)
    (run,) = fire.runs
    assert (GUIDE in json.dumps(run["input"])) is named


def _token(call: httpx.Request) -> str:
    (server,) = json.loads(call.content)["tools"]
    return server["headers"]["Authorization"].removeprefix("Bearer ")


def _running(call: httpx.Request) -> bool:
    return call.method == "POST" and "interactions" in call.url.path


def _edited(switched_request: Any, **fields: Any) -> None:
    """Its admin edits the agent at the provider."""
    router, agent = switched_request[5], switched_request[0].admission.agent
    whole = {**agent.model_dump(mode="json"), **fields}
    router.add_agent(type(agent).model_validate(whole))
    router.routes.insert(0, router.routes.pop())


def _shaped(tools: dict[str, Any]) -> dict[str, Any]:
    return {**ONE_SKILL, "tools": [ONE_SKILL["tools"][0], tools]}


@pytest.mark.parametrize(
    ("switched_request", "row"),
    [(_shaped(row.tools) | {"metadata": row.metadata}, row) for row in TOOL_ROWS.values()],
    ids=list(TOOL_ROWS),
    indirect=["switched_request"],
)
async def test_a_private_job_is_given_what_its_agent_and_the_rules_let_it_use(
    fire: Fire, monkeypatch: pytest.MonkeyPatch, row: ToolRow
) -> None:
    if row.denied is not None:
        policy = ToolSafetyPolicy(enabled=True, agent_rules=True)
        fire.settings = fire.settings.model_copy(update={"tool_safety": policy})
        fire.deps = replace(fire.deps, settings=fire.settings, tool_safety=policy)
        async with fire.deps.sessionmaker.begin() as db:
            db.add(
                AgentToolRuleRecord(
                    tenant_id=fire.routine.tenant_id, agent_id=fire.routine.agent_id,
                    agent_name="bound", tool_key=f"daimon-mcp/{row.denied}",
                    server_url=fire.deps.public_url, channel_id=None, rule="deny",
                    scope="chat_and_routines", revision=1, set_by="admin",
                    set_at=datetime.now(UTC),
                )
            )  # fmt: skip
    await record_saved_list(
        fire.deps.sessionmaker, row, fire.routine.tenant_id, fire.routine.agent_id
    )
    async with fire.deps.sessionmaker.begin() as db:
        await set_row_features(db, row, fire.routine.tenant_id, fire.routine.agent_id)
    listed: list[set[str]] = []

    async def while_it_runs(call: httpx.Request) -> None:
        if _running(call):
            answer = await mcp_session(fire.server, token=_token(call), method="tools/list")
            listed.append({tool["name"] for tool in answer["result"]["tools"]})

    at_the_provider(monkeypatch, while_it_runs)
    after = await fire.tick()
    assert after.last_error is None
    (run,) = fire.runs
    assert set(run["tools"][0]["allowed_tools"][0]["tools"]) == row.named
    assert listed == [row.given]


@pytest.mark.parametrize(
    ("switched_request", "began", "edited"),
    [
        (_shaped(TOOL_ROWS[began].tools), TOOL_ROWS[began], TOOL_ROWS[edited])
        for began, edited in TOOL_EDITS
    ],
    ids=[f"{began}-then-{edited}" for began, edited in TOOL_EDITS],
    indirect=["switched_request"],
)
async def test_an_agent_edited_while_its_private_job_runs_only_takes_tools_from_it(
    fire: Fire,
    switched_request: Any,
    monkeypatch: pytest.MonkeyPatch,
    began: ToolRow,
    edited: ToolRow,
) -> None:
    """With the credential it was given at the start, in the list and when it calls one."""
    seen: list[set[str]] = []
    refused: dict[str, tuple[bool, str]] = {}
    lost = began.given - edited.given
    async with fire.deps.sessionmaker.begin() as db:
        await set_row_features(db, edited, fire.routine.tenant_id, fire.routine.agent_id)

    async def while_it_runs(call: httpx.Request) -> None:
        if not _running(call):
            return
        token = _token(call)

        async def listed() -> set[str]:
            answer = await mcp_session(fire.server, token=token, method="tools/list")
            return {tool["name"] for tool in answer["result"]["tools"]}

        seen.append(await listed())
        whole = switched_request[0].admission.agent.metadata
        tools = [ONE_SKILL["tools"][0], edited.tools]
        _edited(switched_request, tools=tools, metadata={**whole, **edited.metadata})
        seen.append(await listed())
        for name in lost & _READS.keys():
            refused[name] = await _call(fire, token, name, _READS[name])

    at_the_provider(monkeypatch, while_it_runs)
    assert (await fire.tick()).last_error is None
    assert seen == [began.given, began.given & edited.given]
    assert refused == {
        name: (False, f"{name} isn't available here. Nothing was done.")
        for name in lost & _READS.keys()
    }


_READS: dict[str, dict[str, Any]] = {
    "get_long_job": {"job_id": str(uuid.UUID(int=7))},
    "read_channel": {"channel_id": ROOM},
    "read_thread": {"thread_id": ROOM},
    "read_window": {"channel_id": ROOM, "start": "2026-12-30", "end": "2026-12-31"},
}


def _skilled(row: SkillRow) -> dict[str, Any]:
    default = {MA_METADATA_KEY_MANAGED: "true", MA_METADATA_KEY_NAME: "default"}
    server = {"type": "url", "name": "daimon-mcp", "url": "https://mcp.invalid/mcp"}
    shape = {**_shaped(row.tools), "mcp_servers": [server]}
    return {**shape, "skills": row.skills, "metadata": default}


async def _guided(fire: Fire, switched_request: Any, *, dynamic: bool) -> None:
    """The guide where a deployment has it: at the provider, in Daimon's record and defaults."""
    router, tenant = switched_request[5], fire.request.tenant_id
    title = tenant_scoped_display_title(tenant_id=tenant, name=GUIDE_NAME)
    router.add("GET", r"/v1/skills$", lambda *_: skill_list(title))
    async with fire.deps.sessionmaker.begin() as db:
        await record_seeded_skill(
            db, tenant_id=tenant, name=GUIDE_NAME, content_hash="1", anthropic_id=GUIDE
        )
        if dynamic:
            await _dynamic(db, tenant)
    defaults = load_platform_skills(fire.settings.defaults_root)
    fire.deps = replace(fire.deps, platform_skills=defaults)


async def _dynamic(db: Any, tenant: Any, value: str = DYNAMIC) -> None:
    await set_feature_value(
        db, tenant_id=tenant, target=FeatureTarget("workspace"), key="agent_skills",
        value=value, set_by=None, surface="chat",
    )  # fmt: skip


@pytest.mark.parametrize(
    ("switched_request", "row"),
    [(_skilled(row), row) for row in SKILL_ROWS.values()],
    ids=list(SKILL_ROWS),
    indirect=["switched_request"],
)
async def test_a_private_job_has_the_skills_a_session_of_its_agent_would_have(
    fire: Fire, switched_request: Any, row: SkillRow
) -> None:
    await _guided(fire, switched_request, dynamic=row.dynamic)
    after = await fire.tick()
    assert after.last_error is None
    async with fire.deps.sessionmaker() as db:
        mine = McpToken.tenant_id == fire.request.tenant_id, McpToken.contained.is_not(None)
        (grant,) = await db.scalars(select(McpToken.contained).where(*mine))
    assert {skill for skill, _ in grant["skills"]} == row.held
    told = json.dumps(fire.runs[0]["input"])
    limit = "can have only 50 skills attached"
    assert (limit in told) is bool(row.left_out)
    missing = {*row.left_out, *([row.deleted] if row.deleted else [])}
    lines = [line for line in told.split("\\n") if "so they are missing" in line]
    assert {name for line in lines for name in re.findall(r"`(skill_\w+)`", line)} == missing
    offered = {name for name in re.findall(r"- `(skill_\w+)`", told)}
    assert offered == row.held


@pytest.mark.parametrize(
    "switched_request", [{**PRODUCTION, "skills": SkillRow(3, frozenset()).skills}], indirect=True
)
async def test_a_private_job_is_told_of_its_skills_by_its_loader_alone(
    fire: Fire, switched_request: Any
) -> None:
    """Three skills of 900,000 bytes are more than Gemini installs for one agent. None is
    installed for this run, so nothing tells it that one is missing."""
    served_skills(switched_request[5], chapters=5)
    async with fire.deps.sessionmaker.begin() as db:
        # `fire` made the agent's copy with the small ones, and a size is read only once.
        sized = delete(SkillSize).where(SkillSize.tenant_id == fire.request.tenant_id)
        assert len((await db.scalars(sized.returning(SkillSize.skill_id))).all()) == 3
    after = await fire.tick()
    assert after.last_error is None
    (run,) = fire.runs
    offered = set(re.findall(r"- `(skill_\w+)`", json.dumps(run["input"])))
    assert offered == {"skill_01", "skill_02", "skill_03"}
    (its_agent,) = [
        json.loads(call.content)
        for call in fire.calls
        if call.url.path == "/v1beta/agents" and json.loads(call.content)["id"] == run["agent"]
    ]
    assert "skill" not in its_agent["system_instruction"]


@WITH_ONE_SKILL
async def test_a_private_job_held_to_another_list_sends_nothing_and_says_so(
    fire: Fire, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What the same fire is told on Claude (`test_dm_routine_real_path`)."""

    async def another_list(call: httpx.Request) -> None:
        if call.method == "POST" and call.url.path.endswith("/environments"):
            async with fire.deps.sessionmaker.begin() as db:
                await db.execute(
                    update(ExecutionGrant)
                    .where(ExecutionGrant.routine_id == fire.routine.id)
                    .values(tools_digest="earlier")
                )

    at_the_provider(monkeypatch, another_list)
    after = await fire.tick()
    assert fire.runs == []
    assert (fire.told, after.last_error, after.delivery_payload) == (
        ["private_job_unconfirmed"],
        "Daimon could not confirm this private job's run.\n\nRun it again.",
        None,
    )


@pytest.mark.parametrize(
    ("switched_request", "began", "edited"),
    [
        (_skilled(SKILL_ROWS[began]), SKILL_ROWS[began], SKILL_ROWS[edited])
        for began, edited in SKILL_EDITS
    ],
    ids=[f"{began}-then-{edited}" for began, edited in SKILL_EDITS],
    indirect=["switched_request"],
)
async def test_an_agent_edited_while_its_private_job_runs_keeps_the_runs_skills(
    fire: Fire,
    switched_request: Any,
    monkeypatch: pytest.MonkeyPatch,
    began: SkillRow,
    edited: SkillRow,
) -> None:
    await _guided(fire, switched_request, dynamic=began.dynamic)
    seen: list[set[str]] = []
    guide: list[bool] = []

    async def while_it_runs(call: httpx.Request) -> None:
        if not _running(call):
            return
        token = _token(call)

        async def listed() -> set[str]:
            return set(
                re.findall(r"skill_\w+", (await _call(fire, token, "list_loadable_skills", {}))[1])
            )

        seen.append(await listed())
        _edited(switched_request, skills=edited.skills)
        if began.dynamic is not edited.dynamic:
            async with fire.deps.sessionmaker.begin() as db:
                await _dynamic(db, fire.request.tenant_id, DYNAMIC if edited.dynamic else "on")
        seen.append(await listed())
        guide.append((await _call(fire, token, "load_skill", {"name": GUIDE}))[0])

    at_the_provider(monkeypatch, while_it_runs)
    assert (await fire.tick()).last_error is None
    assert seen == [began.held, began.held]
    assert guide == [GUIDE in began.held]


JOBS, SIGNING = "provider_private_jobs", "provider_dm_signing"


@WITH_ONE_SKILL
@pytest.mark.parametrize(
    ("scheduler", "server", "signed"),
    [
        ({JOBS}, {JOBS}, False),
        ({JOBS, SIGNING}, {JOBS, SIGNING}, True),
        ({JOBS}, set[str](), False),
        ({JOBS}, {JOBS, SIGNING}, False),
    ],
    ids=["jobs", "jobs-and-signing", "jobs-off-at-the-server", "signing-at-the-server-alone"],
)
async def test_a_private_job_is_bound_to_its_owners_chat_whether_or_not_facts_are_signed(
    fire: Fire,
    server_features: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    scheduler: set[str],
    server: set[str],
    signed: bool,
) -> None:
    """Private jobs On is enough for the chat, the stamp and a credential the tool server
    accepts; the DM facts are in that credential only where they are signed."""
    _turned_on(fire, server_features, monkeypatch, scheduler, server)
    seen: list[dict[str, Any]] = []

    async def while_it_runs(call: httpx.Request) -> None:
        if call.method != "POST" or "interactions" not in call.url.path:
            return
        token = json.loads(call.content)["tools"][0]["headers"]["Authorization"][len("Bearer ") :]
        claims = jwt.decode(token, options={"verify_signature": False})
        async with fire.deps.sessionmaker() as db:
            mine = TurnOrigin.tenant_id == fire.request.tenant_id
            (origin,) = (await db.scalars(select(TurnOrigin).where(mine))).all()
        seen.append(
            {
                "bound": [json.loads(opened.content) for opened in fire.opened],
                "stamped": origin.lease_holder is not None and origin.lease_fence is not None,
                "fact": claims.get("dm_routine", {}).get("channel"),
                "tool": (await _call(fire, token, "now", {}))[0],
                "skill": (await _call(fire, token, "load_skill", {"name": SKILLS[0]}))[0],
            }
        )

    at_the_provider(monkeypatch, while_it_runs)
    after = await fire.tick()
    assert (after.last_error, fire.told) == (None, [])
    fact = OWNER_CHAT if signed else None
    assert seen == [
        {
            "bound": [{"recipient_id": OWNER}],
            "stamped": True,
            "fact": fact,
            "tool": True,
            "skill": True,
        }
    ]


@WITH_ONE_SKILL
@pytest.mark.parametrize(
    ("scheduler", "gate", "server", "reason", "words"),
    [
        ({SIGNING}, "on", {SIGNING}, "private_job_agent_elsewhere", PRIVATE_PROVIDER_REFUSAL),
        (set[str](), "on", {JOBS}, "private_job_agent_elsewhere", PRIVATE_PROVIDER_REFUSAL),
        ({JOBS}, "off", {JOBS}, "private_job_calls_unchecked", PRIVATE_GATE_REFUSAL),
    ],
    ids=["signing", "jobs-at-the-server-alone", "calls-unchecked"],
)
async def test_a_private_job_that_may_not_run_on_gemini_makes_nothing(
    fire: Fire,
    server_features: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    scheduler: set[str],
    gate: str,
    server: set[str],
    reason: str,
    words: str,
) -> None:
    """It is refused with the real cause, in the panel, in Issues and to its owner."""
    _turned_on(fire, server_features, monkeypatch, scheduler, server, gate=gate)
    after = await fire.tick()
    assert (after.last_error, fire.told) == (words, [reason])
    assert (fire.made, fire.opened, await fire.origins()) == ([], [], 0)
    await drain_ops_events()
    async with fire.deps.sessionmaker() as db:
        issues = await db.execute(
            select(OpsEvent.code, OpsEvent.reason).where(
                OpsEvent.tenant_id == fire.request.tenant_id
            )
        )
    assert [tuple(row) for row in issues] == [("routine.fire_failed", reason)]


async def _pinned(fire: Fire, *, named: bool, copied: bool) -> None:
    """The operator's file fixes the agent's deployment, for everyone or for one account, on a
    copy made by hand that is still in the catalogue (`copied`) or is not."""
    admission, manifest = (
        fire.request.admission, Path(os.environ["DAIMON_TURN__PROVIDER_RUNTIME_FILE"])
    )  # fmt: skip
    agent = derive_agent_uuid(tenant_id=fire.request.tenant_id, ma_agent_id=admission.agent.id)
    (row,) = json.loads(manifest.read_text())
    row |= {
        "root_materialization": False, "template_capabilities": None,
        "source_agent_id": str(agent), "source_agent_version": admission.agent.version,
        "account_id": str(admission.account_id) if named else "*",
        "agent_id": "fixed", "counterpart_catalog_id": "fixed",
        "counterpart_catalog_revision": 1,
    }  # fmt: skip
    manifest.write_text(json.dumps([row]))
    if not copied:
        return
    request = replace(fire.request, deps=fire.deps)
    target = (await prepare_source(request)).target_spec
    assert target is not None
    scope = request.scope
    key = os.environ[row["api_key_env"]]
    backend = GeminiManagedAgents(
        configured_transport(api_key=key),
        storage=SQLiteGeminiStorage(
            Path(row["records_path"]),
            namespace=json.dumps(
                [scope.tenant_id, scope.account_id, row["project"]], separators=(",", ":")
            ),
        ),
        state_store=fire.deps.state_store,
        account_scope_id=row["project"],
        resource_catalog_enabled=True,
        resource_catalog_transport=configured_catalog_transport(api_key=key),
    )
    made = await NeutralResourceHost(
        backend, fire.deps.sessionmaker, scope=scope, account_scope_id=row["project"],
        operation_key="by-hand", resource_catalog_enabled=True,
        catalog_adapter=backend.catalog_adapter,
    ).publish("fixed", target, expected_revision=0, key="by-hand")  # fmt: skip
    row |= {
        "agent_id": made.agent.ref.id, "counterpart_catalog_revision": made.local_revision,
        "skill_ids": [skill.id for skill in target.skills or ()],
    }  # fmt: skip
    manifest.write_text(json.dumps([row]))


@WITH_ONE_SKILL
@pytest.mark.parametrize("named", [False, True], ids=["whoever-asks", "its-owner"])
@pytest.mark.parametrize(
    ("copied", "error", "reason"),
    [
        (True, PRIVATE_PINNED_REFUSAL, "private_job_agent_pinned"),
        # Admission reads the copy first, and says of a missing one what it says of any turn.
        (False, "backend_unsupported", "backend_unsupported"),
        # Where private jobs are Claude's alone, as it was before they were not.
        (None, PRIVATE_PROVIDER_REFUSAL, "private_job_agent_elsewhere"),
    ],
    ids=["its-copy-is-there", "its-copy-is-gone", "off"],
)
async def test_a_private_job_does_not_run_on_a_setup_pinned_to_its_agent(
    fire: Fire,
    server_features: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    named: bool,
    copied: bool | None,
    error: str,
    reason: str,
) -> None:
    await _pinned(fire, named=named, copied=bool(copied))
    if copied is None:
        _turned_on(fire, server_features, monkeypatch, set(), set())
    fire.calls.clear()
    after = await fire.tick()
    assert (after.last_error, fire.told) == (error, [reason])
    assert (fire.made, fire.opened, await fire.origins()) == ([], [], 0)


def _turned_on(
    fire: Fire,
    server_features: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    scheduler: set[str],
    server: set[str],
    gate: str = "on",
) -> None:
    for key in (JOBS, SIGNING):
        monkeypatch.setitem(server_features, key, "on" if key in server else "off")
    features = {key: "on" if key in scheduler else "off" for key in (JOBS, SIGNING)}
    features["host_call_gate"] = gate
    fire.settings = fire.settings.model_copy(update={"features": features})
    fire.deps = replace(fire.deps, settings=fire.settings)


CLOSED = ("private_job_chat_closed", PRIVATE_CHAT_REFUSAL)
LATER = ("private_job_chat_unavailable", PRIVATE_CHAT_UNAVAILABLE)


@WITH_ONE_SKILL
@pytest.mark.parametrize(
    ("status", "chat", "told"),
    [(403, OWNER_CHAT, CLOSED), (429, OWNER_CHAT, LATER), (503, OWNER_CHAT, LATER),
     (401, OWNER_CHAT, LATER), (200, None, LATER)],
    ids=["closed", "too many asked", "discord is down", "daimon's own token", "no chat id"],
)  # fmt: skip
async def test_a_private_job_whose_owners_chat_will_not_open_makes_nothing(
    fire: Fire, status: int, chat: str | None, told: tuple[str, str]
) -> None:
    """Only the first is the owner's setting, so only then is the owner asked to change it."""
    fire.chat_status, fire.chat = status, chat
    after = await fire.tick()
    assert (fire.told, after.last_error) == ([told[0]], told[1])
    assert (fire.made, len(fire.opened), await fire.origins()) == ([], 1, 0)


@WITH_ONE_SKILL
@pytest.mark.parametrize(
    ("lost", "told"),
    [
        ("DELETE FROM turn_origins", LATER),
        # A hold that another turn took ends any turn so, whatever it was for.
        ("UPDATE thread_lease SET last_fence = last_fence + 1", ("unknown", "execution_failed")),
    ],
    ids=["the turn's row", "its hold on the chat"],
)
async def test_a_private_job_not_bound_to_its_owners_chat_sends_nothing(
    fire: Fire, lost: str, told: tuple[str, str]
) -> None:
    """Lost after it was prepared, in the moment before the binding is written."""
    engine = fire.deps.sessionmaker.kw["bind"].sync_engine
    done: list[str] = []

    def lose(_c: Any, cursor: Any, statement: str, _p: Any, _x: Any, _many: bool) -> None:
        if not done and statement.startswith("UPDATE turn_origins") and "lease_holder" in statement:
            done.append(statement)
            cursor.execute(f"{lost} WHERE tenant_id = '{fire.request.tenant_id}'")

    event.listen(engine, "before_cursor_execute", lose)
    try:
        after = await fire.tick()
    finally:
        event.remove(engine, "before_cursor_execute", lose)
    assert len(done) == 1
    assert fire.runs == []
    assert (fire.told, after.last_error) == ([told[0]], told[1])
    assert after.delivery_payload is None


SETUP_FAILED = setup_failed()
# Synthetic, each never seen: the same code outside `error`, another code, a run without its id.
FLAT_BODY = httpx.Response(500, json={"code": "api_error", "message": "no"})
OTHER_FAILURE = httpx.Response(500, json={"error": {"code": "internal", "message": "no"}})
ERROR = {"code": "api_error", "message": "no"}
BEGAN = {
    "its-id-beside-it": {"error": ERROR, "id": "i1"},
    "its-status-beside-it": {"error": ERROR, "status": "in_progress"},
    "its-usage-beside-it": {"error": ERROR, "usage": {"total_tokens": 1}},
    "its-id-inside": {"error": {**ERROR, "interaction_id": "i1"}},
    "no-words": {"error": {**ERROR, "message": None}},
    "empty-words": {"error": {**ERROR, "message": ""}},
    "a-run-for-words": {"error": {**ERROR, "message": {"id": "i1", "status": "in_progress"}}},
}
BUSY = httpx.Response(500, json={"error": {"code": "api_error", "message": "high demand"}})
NO_RUN = httpx.Response(200, json={"status": "in_progress"})
# The answers to its first creates, then ordinary ones | when its environment was last used, by
# how often that was asked after a create | creates | what its owner is told | how each create
# ended in the ledger, and what it still keeps back.
KEPT, FREED, BILLED = "unknown 0.05", "refused 0", "accepted 0"
_OFFERS: dict[str, tuple[list[Any], list[str], int, list[str], list[str]]] = {
    "once": ([SETUP_FAILED], ["unused"], 2, [], [FREED, BILLED]),
    "twice": ([SETUP_FAILED] * 2, ["unused"], 2, ["upstream"], [FREED, FREED]),
    "a-run-began": ([SETUP_FAILED], ["moved"], 1, ["connection_lost"], [KEPT]),
    "cannot-tell": ([SETUP_FAILED], ["unread"], 1, ["connection_lost"], [KEPT]),
    "a-run-began-before-the-second": (
        [SETUP_FAILED], ["unused", "moved"], 1, ["connection_lost"], [FREED, KEPT],
    ),
    "cannot-tell-before-the-second": (
        [SETUP_FAILED], ["unused", "unread"], 1, ["connection_lost"], [FREED, KEPT],
    ),
    "a-run-began-by-the-second": (
        [SETUP_FAILED] * 2, ["unused", "unused", "moved"], 2, ["connection_lost"], [FREED, KEPT],
    ),
    "another-environment": ([SETUP_FAILED], ["other"], 1, ["connection_lost"], [KEPT]),
    "no-time": ([SETUP_FAILED], ["never"], 1, ["connection_lost"], [KEPT]),
    "answer-lost": ([httpx.ReadError("lost")], ["unused"], 1, ["connection_lost"], [KEPT]),
    "answer-late": ([httpx.ReadTimeout("late")], ["unused"], 1, ["connection_lost"], [KEPT]),
    "another-failure": ([OTHER_FAILURE], ["unused"], 1, ["connection_lost"], [KEPT]),
    "flat-body": ([FLAT_BODY], ["unused"], 1, ["connection_lost"], [KEPT]),
    # The environment alone does not clear an answer that may tell of a run.
    **{
        case: ([httpx.Response(500, json=body)], ["unused"], 1, ["connection_lost"], [KEPT])
        for case, body in BEGAN.items()
    },
    # Refused before the first POST, and in the same way before the second. A job changed while
    # it runs has nothing written to its new state.
    "no-longer-private-before-the-first": ([], ["made shared"], 0, [], [FREED]),
    "no-longer-private-before-the-second": (
        [SETUP_FAILED], ["unused", "made shared"], 1, [], [FREED, FREED],
    ),
    # What the first send asked of the workspace is asked again after the environment was read.
    "room-sealed-before-the-first": ([], ["sealed"], 0, ["source_sealed"], [FREED]),
    "room-sealed-before-the-second": (
        [SETUP_FAILED], ["unused", "sealed"], 1, ["source_sealed"], [FREED, FREED],
    ),
    "messages-off-before-the-first": ([], ["messages off"], 0, ["invoker_not_allowed"], [FREED]),
    "messages-off-before-the-second": (
        [SETUP_FAILED], ["unused", "messages off"], 1, ["invoker_not_allowed"], [FREED, FREED],
    ),
    "busy": ([BUSY], ["unused"], 1, ["connection_lost"], [KEPT]),
    "no-run-named": ([NO_RUN], ["unused"], 1, ["connection_lost"], [KEPT]),
}  # fmt: skip


@WITH_ONE_SKILL
@pytest.mark.parametrize("case", _OFFERS)
async def test_a_create_is_offered_again_only_when_gemini_says_it_began_no_run(
    fire: Fire, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """Only its answer that the set-up failed, and only while the run's own environment stays
    unused up to the second create. The ledger has room for one create at a time. The second
    asks for its credential again, and gets the run's own, which ends with the turn."""
    answers, uses, runs, told, holds = _OFFERS[case]
    creates: list[dict[str, Any]] = []
    asked: list[str] = []
    carried: list[uuid.UUID] = []

    async def live() -> set[uuid.UUID]:
        mine = McpToken.tenant_id == fire.request.tenant_id, McpToken.revoked_at.is_(None)
        async with fire.deps.sessionmaker() as db:
            return set((await db.scalars(select(McpToken.jti).where(*mine))).all())

    async def provider(call: httpx.Request) -> httpx.Response | None:
        path = call.url.path
        if call.method == "GET" and "/environments/" in path and "/files" not in path:
            used = uses[min(len(asked), len(uses) - 1)] if creates or not runs else "unused"
            asked.extend([used] if creates else [])
            if used == "unread":
                return httpx.Response(503, json={"error": {"code": "unavailable"}})
            if used == "made shared":
                async with fire.deps.sessionmaker.begin() as db:
                    await set_routine_private(db, fire.routine.id, private=False)
            if used in ("sealed", "messages off"):
                async with fire.deps.sessionmaker.begin() as db:
                    tenant = fire.routine.tenant_id
                    if used == "sealed":
                        room = TenantAccessPolicy(sealed_channel_ids=(ROOM,))
                        await seed_access_policy(db, tenant_id=tenant, policy=room)
                    else:
                        await set_dm_enabled(db, tenant_id=tenant, enabled=False)
            own = path.rpartition("/")[2]
            at = {"never": "never", "moved": USED}.get(used, UNUSED)
            read = environment_read("another" if used == "other" else own, at)
            return httpx.Response(200, json=read)
        if call.method == "POST" and "interactions" in path:
            creates.append(json.loads(call.content))
            bearer = creates[-1]["tools"][0]["headers"]["Authorization"]
            carried.append(token_jti(bearer.removeprefix("Bearer ")))
            assert carried[-1] in await live()
            if len(creates) == 1:
                _others_hold(4)
            answer = answers[len(creates) - 1] if len(creates) <= len(answers) else None
            if isinstance(answer, Exception):
                raise answer
            return answer
        return None

    at_the_provider(monkeypatch, provider)
    after = await fire.tick()
    assert len(creates) == runs
    assert ("unread" in asked) is ("unread" in uses), "the read that fails was made"
    environments = {str(body["environment"]) for body in creates}
    assert len(environments) == min(runs, 1), "the run's own environment, both times"
    assert len(set(carried)) == min(runs, 1), "the credential it was checked with, both times"
    assert not await live() & set(carried), "revoked as the turn ended"
    failed = {"connection_lost": "execution_failed", "upstream": "execution_failed"}
    assert after.last_error == (failed.get(told[0], told[0]) if told else None)
    assert fire.told == told
    assert (after.delivery_payload is not None) is (BILLED in holds)
    kept = [
        f"{row['outcome']} {row['held_usd']}" for id_, row in _holds().items() if "other" not in id_
    ]
    assert sorted(kept) == sorted(holds)


def _holds() -> dict[str, Any]:
    with closing(sqlite3.connect(_ledger())) as db:
        ((body,),) = db.execute("SELECT body FROM payloads")
    return json.loads(body)


def _ledger() -> str:
    (plan,) = json.loads(Path(os.environ["DAIMON_TURN__PROVIDER_RUNTIME_FILE"]).read_text())
    return plan["holds_path"]


def _others_hold(count: int) -> None:
    """The account's other conversations hold this much too: with one more, the cap is full."""
    ((id_, own),) = _holds().items()
    rows = {id_: own, **{f"other-{n}": own for n in range(count)}}
    with closing(sqlite3.connect(_ledger())) as db, db:
        db.execute("UPDATE payloads SET body = ?", (json.dumps(rows),))


# Without built-in tools, which stop any turn nobody attends that keeps them.
@pytest.mark.parametrize(
    "switched_request", [{**ONE_SKILL, "tools": ONE_SKILL["tools"][1:]}], indirect=True
)
@pytest.mark.parametrize("private", [False, True])
async def test_a_private_turn_on_gemini_without_its_policy_is_not_sent(
    fire: Fire, private: bool
) -> None:
    """The last gate before the send refuses a private job that the fire did not contain, and
    nothing else about the same turn."""
    # The gate that lets Daimon's own tools run in a turn nobody attends.
    gated = fire.settings.model_copy(update={"features": {**FEATURES, "host_call_gate": "on"}})
    request = replace(fire.request, deps=replace(fire.deps, settings=gated))
    prepared = await bound(request)
    fire.calls.clear()
    held = dm_private_run.set(private)
    refused = pytest.raises(AdmissionDenied, match="backend_unsupported")
    try:
        with refused if private else nullcontext():
            await sent(request, prepared, origin="routine", attended=False)
    finally:
        dm_private_run.reset(held)
    assert len(fire.runs) == (0 if private else 1)
