"""A private job's contained run made from its agent and the live rules, on an agent of the
shape a deployment has: Daimon's tools named one by one, two that ask first, the rest off."""

from __future__ import annotations

import io
import json
import uuid
import zipfile
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from anthropic.types.beta import BetaManagedAgentsCustomSkill
from daimon.adapters.mcp.search_transform import private_names_for
from daimon.core.config import DiscordSettings
from daimon.core.contained_run import ContainedGrant, ContainedRun, RunIdentity
from daimon.core.defaults.metadata import MA_METADATA_KEY_ISOLATED
from daimon.core.errors import TurnError
from daimon.core.features.model_input import SessionToolset
from daimon.core.features.session_identity import SessionIdentity
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.private_run import private_run_policy
from daimon.core.skills.latest_versions import LATEST_VERSIONS
from daimon.core.stores import connection_approvals
from daimon.core.stores.agent_daimon_tools import record_enabled_daimon_tools
from daimon.core.stores.agent_notices import take_agent_notices
from daimon.core.stores.connections import ToolNote, add_share, create_connection, note_tools
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.seeded_skills import record_seeded_skill
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn.session_skills import ChannelSkills, contained_skills
from daimon.testing.asgi import mcp_session
from daimon.testing.settings_mock import bare_settings
from pydantic import SecretStr
from sqlalchemy import event, text
from sqlalchemy.exc import SQLAlchemyError

from packages.adapters.mcp.tests.harness import auth_identity

from ..test_agent_backend import owned as owned
from ..test_private_job import attached_settings
from .test_contained_preparation import (
    CONTAINED_PARAMS,
    OWN,
    _credential,  # pyright: ignore[reportPrivateUsage]
    bound,
    contained,
    deployed_server,
    firing,
    posted,
    sent,
)
from .test_declared_drop_preparation import switched_request as switched_request
from .test_gemini_full_source import PARAMS
from .test_gemini_template_mcp import template as template

NAMED = (
    "add_skill", "ask_human", "cancel_timer", "convert", "create_agent",
    "create_environment", "create_routine", "create_thread", "create_timer", "create_watch",
    "create_workflow", "delete_message", "delete_routine", "delete_watch", "edit_message",
    "explain_agent_resolution", "fork_agent", "fork_workflow_run", "get_agent",
    "get_channel_budget", "get_environment", "get_long_job", "get_message",
    "get_my_credits", "get_routine", "get_session", "get_skill", "get_workflow",
    "get_workflow_run", "list_admins", "list_agent_keys", "list_agents", "list_channels",
    "list_environments", "list_helpers", "list_long_jobs", "list_models", "list_routines",
    "list_session_events", "list_sessions", "list_skills", "list_threads", "list_timers",
    "list_watches", "list_workflow_runs", "list_workflows", "memory_create",
    "memory_delete", "memory_str_replace", "memory_view", "now", "parse_link",
    "pause_watch", "publish_workflow", "read_channel", "read_daimon_docs", "read_thread",
    "remove_skill", "rename_thread", "resume_watch", "run_routine", "run_workflow",
    "search_daimon_docs", "search_messages", "send_message", "start_long_job",
    "update_agent", "update_watch", "validate_workflow", "where_am_i",
)  # fmt: skip
ASKS_FIRST = frozenset({"add_skill", "create_agent"})
#: What a private job keeps of them, and `read_window`, which a routine's run has beside a reader.
OF_THEM = frozenset(
    {
        "convert", "get_long_job", "get_message", "get_session", "list_channels", "list_session_events",
        "list_sessions", "list_threads", "memory_view", "now", "parse_link", "read_channel",
        "read_daimon_docs", "read_thread", "read_window", "search_daimon_docs", "search_messages",
        "where_am_i",
    }
)  # fmt: skip


def toolset(default: bool = False, **configs: bool) -> dict[str, Any]:
    return {
        "type": "mcp_toolset",
        "mcp_server_name": "daimon-mcp",
        "default_config": {"enabled": default, "permission_policy": {"type": "always_allow"}},
        "configs": [
            {
                "name": name,
                "enabled": on,
                "permission_policy": {
                    "type": "always_ask" if name in ASKS_FIRST else "always_allow"
                },
            }
            for name, on in configs.items()
        ],
    }


#: 29 skills, most of them at whatever version is the newest.
SKILLS = tuple(f"skill_{n:02}" for n in range(1, 30))
PINS = tuple((skill, "1") for skill in SKILLS)
LOADER = {"list_loadable_skills", "load_skill"}
CHAT_APP = DiscordSettings(bot_token=SecretStr("offline"))
EMPTY_ENVIRONMENT = {"sources": [], "network": "disabled"}

PRODUCTION: dict[str, Any] = {
    **CONTAINED_PARAMS,
    "skills": [
        {"type": "custom", "skill_id": skill, "version": "latest" if n < 20 else "1"}
        for n, skill in enumerate(SKILLS)
    ],
    "tools": [PARAMS["tools"][0], toolset(**dict.fromkeys(NAMED, True))],
}


def skill_archive(name: str, chapters: int = 0) -> bytes:
    """`name`'s own file, and as many text files of 180,000 bytes as it has `chapters`."""
    found = io.BytesIO()
    with zipfile.ZipFile(found, "w") as archive:
        about = f"---\nname: {name}\ndescription: About {name}\n---\nThe text of {name}.\n"
        archive.writestr(f"{name}/SKILL.md", about)
        for n in range(chapters):
            archive.writestr(f"{name}/chapter_{n}.md", "word " * 36_000)
    return found.getvalue()


def served_skills(
    router: Any, *, newest: str = "1", gone: frozenset[str] = frozenset(), chapters: int = 0
) -> None:
    """The provider's skills, each at version 1 and `newest`; one that is `gone` is not found."""

    def answer(request: httpx.Request, _match: object) -> httpx.Response:
        skill, _, rest = request.url.path.removeprefix("/v1/skills/").partition("/")
        if skill in gone:
            error = {"type": "not_found_error", "message": "gone"}
            return httpx.Response(404, json={"type": "error", "error": error})
        if rest.endswith("/content"):
            return httpx.Response(200, content=skill_archive(skill, chapters))
        if rest == "versions":
            about = {
                "type": "skill_version", "skill_id": skill, "name": skill, "directory": skill,
                "description": f"About {skill}", "created_at": "2026-10-14T00:00:00Z",
            }  # fmt: skip
            versions = [
                {**about, "id": f"v-{skill}-{v}", "version": v}
                for v in dict.fromkeys(["1", newest])
            ]
            return httpx.Response(200, json={"data": versions, "has_more": False})
        about = {"id": skill, "type": "skill", "source": "custom", "latest_version": newest}
        when = {"created_at": "2026-10-14T00:00:00Z", "updated_at": None}
        return httpx.Response(200, json={**about, "display_title": skill, **when})

    router.routes[:] = [route for route in router.routes if "skill_" not in str(route)]
    router.add("GET", r"/v1/skills/skill_.+", answer)


async def recorded(switched_request: Any) -> None:
    """A session of the agent has recorded the tools it names, as its first one does."""
    request, _, _, _, _, router, *_ = switched_request
    served_skills(router)
    agent = request.admission.agent
    await record_enabled_daimon_tools(
        request.deps.sessionmaker,
        tenant_id=request.tenant_id,
        agent_id=derive_agent_uuid(tenant_id=request.tenant_id, ma_agent_id=agent.id),
        tools=[tool.model_dump(mode="json") for tool in agent.tools],
        agent_version=agent.version,
    )


def server_id(tenant_id: uuid.UUID) -> str:
    """A Discord server's id for the workspace: a run's tools ask whether Daimon serves it."""
    return str(tenant_id.int % 10**18)


@pytest.fixture
async def source_mcp(switched_request: Any) -> Any:
    request = switched_request[0]
    # Before any fire begins: a change of the workspace ends it.
    async with request.deps.sessionmaker.begin() as db:
        await db.execute(
            text("UPDATE tenants SET external_id = :server WHERE id = :id"),
            {"server": server_id(request.tenant_id), "id": request.tenant_id},
        )
    await recorded(switched_request)
    return deployed_server(switched_request, discord=CHAT_APP)


async def policy_of(
    request: Any,
    fire: tuple[uuid.UUID, uuid.UUID],
    *,
    settings: Any = None,
    agent: Any = None,
    skills: Any = None,
    place: SessionToolset | None = None,
) -> tuple[ContainedRun, RunIdentity]:
    settings = settings or bare_settings()
    return await private_run_policy(
        request.deps.sessionmaker,
        settings.model_copy(update={"mcp": request.deps.mcp}),
        request.deps.anthropic,
        tenant_id=request.tenant_id,
        account_id=request.admission.account_id,
        agent=(whole := agent or request.admission.agent),
        skills=whole.skills if skills is None else skills,
        toolset=place or request.admission.toolset,
        routine_id=fire[0],
        execution_id=fire[1],
        platform=request.admission.contained_identity.platform,
        scope_id="dm:private",
    )


@pytest.mark.parametrize("switched_request", [PRODUCTION], indirect=True)
async def test_a_private_run_is_given_what_its_server_lists(template: Any, source_mcp: Any) -> None:
    assert len(NAMED) == len(set(NAMED)) == 70
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    policy, identity = await policy_of(request, fire)
    assert identity == request.admission.contained_identity
    assert policy == ContainedRun(
        "private_job", OF_THEM | LOADER, frozenset(), PINS, (), agent_id="agent_contained", own_url=OWN,
        agent_name=request.admission.agent.name,
    )  # fmt: skip
    admission = replace(request.admission, contained=policy, contained_identity=identity)
    request = replace(request, admission=admission)
    with firing(fire):
        hold, credential, reference = await _credential(request)
        assert hold.verified.grant.daimon_tools == OF_THEM | LOADER
        assert hold.verified.grant.skills == PINS
        token = await credential.resolve(request.scope, reference, OWN)
        # The long jobs are off in this workspace, which leaves the tool that reads one; memory
        # is off while nobody is there, and no conversation holds the skills yet.
        shown = OF_THEM - {"memory_view"}
        assert hold.listed == shown
        answer = await mcp_session(source_mcp, token=token, method="tools/list")
        assert {tool["name"] for tool in answer["result"]["tools"]} == shown
    await credential.finalize()


EVERY_TOOL: dict[str, Any] = {
    **PRODUCTION,
    "skills": [],
    "tools": [PARAMS["tools"][0], toolset(True)],
}


@pytest.mark.parametrize("switched_request", [EVERY_TOOL], indirect=True)
async def test_a_private_run_without_a_skill_is_not_shown_the_loader(template: Any) -> None:
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    policy, identity = await policy_of(request, fire)
    assert policy.skills == () and policy.daimon_tools > LOADER
    admission = replace(request.admission, contained=policy, contained_identity=identity)
    request = replace(request, admission=admission)
    with firing(fire):
        hold, credential, reference = await _credential(request)
        await credential.resolve(request.scope, reference, OWN)
        assert hold.listed is not None and "now" in hold.listed
        assert hold.listed & LOADER == set()
    await credential.finalize()


def _asking(tools: dict[str, Any], name: str) -> dict[str, Any]:
    ask = {"type": "always_ask"}
    configs = [c | {"permission_policy": ask} if c["name"] == name else c for c in tools["configs"]]
    return {**tools, "configs": configs}


@pytest.mark.parametrize(
    ("switched_request", "shown"),
    [
        ({**PRODUCTION, "skills": [], "tools": [PARAMS["tools"][0], tools]}, shown)
        for tools, shown in (
            (
                toolset(now=True, read_channel=True, read_window=True),
                {"now", "read_channel", "read_window"},
            ),
            (
                _asking(toolset(now=True, read_channel=True), "read_channel"),
                {"now", "read_channel", "read_window"},
            ),
            (_asking(toolset(get_message=True), "get_message"), {"get_message"}),
        )
    ],
    ids=["names-the-window-read", "asks-before-a-read", "asks-before-all-it-has"],
    indirect=["switched_request"],
)
async def test_a_tool_the_rules_let_run_is_in_the_run_however_its_agent_names_it(
    template: Any, source_mcp: Any, shown: set[str]
) -> None:
    """Nobody is there to ask, so the same rules answer as for an ordinary run."""
    request, fire = await contained(template[0])
    shown = shown | {"get_long_job"}  # Whatever its agent names: a running one can be read.
    policy, identity = await policy_of(request, fire)
    admission = replace(request.admission, contained=policy, contained_identity=identity)
    request = replace(request, admission=admission)
    with firing(fire):
        hold, credential, reference = await _credential(request)
        token = await credential.resolve(request.scope, reference, OWN)
        answer = await mcp_session(source_mcp, token=token, method="tools/list")
        assert hold.listed == shown
        await sent(request, await bound(request))
    await credential.finalize()
    (run,) = posted(template[3], "/interactions")
    assert set(run["tools"][0]["allowed_tools"][0]["tools"]) == shown
    assert [told for told in await _told(request) if "get_message" in told] == []
    assert {tool["name"] for tool in answer["result"]["tools"]} == shown


@pytest.mark.parametrize("switched_request", [PRODUCTION], indirect=True)
@pytest.mark.parametrize(
    ("tools", "recorded", "names"),
    [
        (toolset(now=True, read_channel=True), {"now", "read_channel"}, {"now", "read_channel", "read_window"}),
        (toolset(now=True, read_thread=True), {"now", "read_thread"}, {"now", "read_thread"}),
        (toolset(send_message=True), {"send_message"}, set[str]()),
        (toolset(now=True, use_tool=True), {"now", "use_tool"}, {"now", "use_tool"}),
    ],
    ids=["reads-a-room", "reads-one-thread", "nothing-private", "uses-connections"],
)  # fmt: skip
async def test_the_run_and_its_server_take_the_same_names_from_an_agent(
    template: Any, tools: dict[str, Any], recorded: set[str], names: set[str]
) -> None:
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    whole = request.admission.agent
    agent = type(whole).model_validate(
        {**whole.model_dump(mode="json"), "tools": [tools], "skills": []}
    )
    policy, _ = await policy_of(request, fire, agent=agent)
    names = names | {"get_long_job"}  # a run always has it: a long call ends there
    assert policy.daimon_tools == names
    server = auth_identity(
        uuid.uuid4(), uuid.uuid4(), role=Role.USER, daimon_tools=frozenset(recorded),
        routine_id=fire[0], execution_id=fire[1],
    )  # fmt: skip
    assert private_names_for(server) == names


@pytest.mark.parametrize("switched_request", [PRODUCTION], indirect=True)
@pytest.mark.parametrize(
    ("tools", "names"),
    [
        ([], {"what_can_i_use", "use_tool"}),
        ([toolset(True, use_tool=False)], {"what_can_i_use"}),
    ],
    ids=["names-none-of-daimons", "turned-one-off"],
)
async def test_an_isolated_agents_private_run_has_its_connection_tools(
    template: Any, tools: list[dict[str, Any]], names: set[str]
) -> None:
    """As its session at Claude is made, whatever the agent itself names of Daimon's."""
    request, fire = await contained(template[0])
    whole = request.admission.agent
    agent = type(whole).model_validate(
        {
            **whole.model_dump(mode="json"), "tools": tools, "skills": [],
            "metadata": {**whole.metadata, MA_METADATA_KEY_ISOLATED: "true"},
        }
    )  # fmt: skip
    opened = SessionToolset(daimon_tools=False, connections=True)
    policy, _ = await policy_of(request, fire, agent=agent, place=opened)
    assert policy.daimon_tools == names


@pytest.mark.parametrize("switched_request", [PRODUCTION], indirect=True)
@pytest.mark.parametrize("unread", ["agent_tool_rules", "FROM connections"])
async def test_a_private_run_is_not_made_from_what_could_not_be_read(
    template: Any, unread: str
) -> None:
    """Only a rule that was read takes a tool or a connection from the whole run."""
    request, fire = await contained(template[0])
    whole = request.admission.agent
    agent = type(whole).model_validate(
        {**whole.model_dump(mode="json"), "tools": [toolset(now=True, use_tool=True)], "skills": []}
    )
    settings = attached_settings().model_copy(
        update={"tool_safety": ToolSafetyPolicy(enabled=True, agent_rules=True)}
    )

    def unreadable(_c: object, _cursor: object, statement: str, *_rest: object) -> None:
        if unread in statement:
            raise SQLAlchemyError("it cannot be read")

    policy, _ = await policy_of(request, fire, settings=settings, agent=agent)
    assert policy.daimon_tools == {"now", "use_tool", "get_long_job"}
    bind = request.deps.sessionmaker.kw["bind"]
    target = getattr(bind, "sync_engine", None) or bind.sync_connection
    event.listen(target, "before_cursor_execute", unreadable)
    try:
        with pytest.raises(TurnError, match="could not be read"):
            await policy_of(request, fire, settings=settings, agent=agent)
    finally:
        event.remove(target, "before_cursor_execute", unreadable)


@pytest.mark.parametrize("switched_request", [PRODUCTION], indirect=True)
async def test_a_window_read_its_agent_turned_off_stays_off(template: Any) -> None:
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    whole = request.admission.agent
    off = toolset(read_channel=True, read_window=False)
    agent = type(whole).model_validate(
        {**whole.model_dump(mode="json"), "tools": [off], "skills": []}
    )
    policy, _ = await policy_of(request, fire, agent=agent)
    assert policy.daimon_tools == {"get_long_job", "read_channel"}


@pytest.mark.parametrize("switched_request", [PRODUCTION], indirect=True)
@pytest.mark.parametrize(
    ("offered", "approved", "given"),
    [(True, True, True), (False, True, False), (True, False, False)],
    ids=["approved", "without-use-tool", "not-approved"],
)
async def test_a_private_run_is_given_only_the_reads_of_an_attached_server(
    template: Any, offered: bool, approved: bool, given: bool
) -> None:
    """Of two connections its owner may use, the one that is no attached server is left out."""
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    async with request.deps.sessionmaker.begin() as db:
        await set_feature_value(
            db, tenant_id=request.tenant_id, target=FeatureTarget("workspace"),
            key="connections", value="on", set_by=None, surface="chat",
        )  # fmt: skip
        for key, signed, url in (
            ("records", "records", "https://receiver.example/mcp"),
            ("wiki", None, "https://wiki.example.test/mcp"),
        ):
            row = await create_connection(
                db, tenant_id=request.tenant_id, key=key, name=key, url=url,
                sign_in="signed" if signed else "none", signed_server=signed, added_by=None,
                preapproved=signed is None,
            )  # fmt: skip
            await add_share(
                db, tenant_id=request.tenant_id, connection_id=row.id, audience="person",
                person_id=request.admission.account_id, requested_by=None,
            )  # fmt: skip
            if approved:
                await connection_approvals.approve(
                    db, tenant_id=request.tenant_id, account_id=request.admission.account_id,
                    connection_id=row.id,
                )  # fmt: skip
            await note_tools(
                db, tenant_id=request.tenant_id, connection_id=row.id,
                listed=[ToolNote("summary", "read", {})],
            )  # fmt: skip
    whole = request.admission.agent
    tools = [toolset(now=True, **({"use_tool": True} if offered else {}))]
    agent = type(whole).model_validate({**whole.model_dump(mode="json"), "tools": tools})
    settings = attached_settings()
    policy, _ = await policy_of(request, fire, settings=settings, agent=agent)
    reads = dict(policy.connector_reads)
    assert policy.connection_servers == (("records",) if given else ())
    assert set(reads) == ({"records"} if given else set())
    assert policy.definition_urls == (
        (("records", "https://receiver.example/mcp"),) if given else ()
    )
    assert policy.servers == ()
    if given:
        assert "summary" in reads["records"] and "revise" not in reads["records"]


async def _told(request: Any) -> list[str]:
    async with request.deps.sessionmaker.begin() as db:
        return await take_agent_notices(
            db, tenant_id=request.tenant_id, platform=request.platform, thread_id=request.thread_id,
            agent_id=request.admission.agent.id, since=datetime.now(UTC) - timedelta(minutes=5),
        )  # fmt: skip


@pytest.mark.parametrize("switched_request", [PRODUCTION], indirect=True)
async def test_a_private_runs_skills_are_told_and_never_mounted(template: Any) -> None:
    ordinary, _, _, calls, _ = template
    request, fire = await contained(ordinary)
    policy, identity = await policy_of(request, fire)
    admission = replace(request.admission, contained=policy, contained_identity=identity)
    request = replace(request, admission=admission)
    with firing(fire):
        prepared = await bound(request)
    (environment,) = posted(calls, "/environments")
    assert environment == EMPTY_ENVIRONMENT
    assert [call for call in calls if call.method == "PUT"] == []
    recorded = await _binding(request)
    assert tuple((i, v) for i, v in json.loads(recorded["loadable_skills"])) == PINS
    assert "skill_files" not in recorded, "no shell, so no command that saves a skill's files"
    (told,) = await _told(request)
    assert all(f"`{skill}`" in told for skill in SKILLS)
    assert "`load_skill`" in told and "search_tools" not in told, "its server lists the loader"
    assert prepared.admission.contained == policy


def test_a_private_run_is_told_once_what_it_goes_without_and_nothing_it_has() -> None:
    """A built-in's open copy can also be a skill past the attached limit."""
    copy, room, lost = (
        BetaManagedAgentsCustomSkill(type="custom", skill_id=f"skill_{n}", version="1")
        for n in ("copy", "room", "lost")
    )
    run = ContainedRun(
        "private_job", frozenset(LOADER), frozenset(), (("skill_copy", "1"), ("skill_lost", "1")), (),
        skills_left_out=("pptx", "skill_room"),
    )  # fmt: skip
    grant = ContainedGrant(
        "private_job", frozenset(LOADER), frozenset(), (("skill_copy", "1"),), (), ()
    )
    split = ChannelSkills(SessionIdentity({}), (lost,), (), left_out=(copy, room))
    told = contained_skills(split, run, grant)
    assert (told.attached, [s.skill_id for s in told.loadable]) == ((), ["skill_copy"])
    assert (told.left_out, told.unread) == ((room,), ("pptx", "skill_lost"))


async def _binding(request: Any) -> dict[str, str]:
    async with request.deps.sessionmaker() as db:
        rows = await db.scalars(text("SELECT binding FROM provider_binding"))
        own = [r for r in rows if r["thread"]["channel"]["tenant_id"] == str(request.tenant_id)]
    (found,) = [row for row in own if "session" in row["native_refs"]]
    return found["native_refs"]


READ_ASKS: dict[str, Any] = {
    "type": "agent_toolset_20260401",
    "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
    "configs": [
        {"name": "read", "enabled": True, "permission_policy": {"type": "always_ask"}},
    ],
}


@pytest.mark.parametrize("switched_request", [PRODUCTION], indirect=True)
@pytest.mark.parametrize(
    ("case", "pins", "left_out"),
    [
        ("one-gone", PINS[1:], ("skill_01",)),
        ("newer", tuple((s, "2" if n < 20 else "1") for n, s in enumerate(SKILLS)), ()),
        ("read-asks", (), SKILLS),
        ("office", (("skill_docx_copy", "1"),), ("pptx",)),
        ("none", (), ()),
    ],
)
async def test_a_private_run_names_each_skill_it_goes_without(
    template: Any,
    switched_request: Any,
    case: str,
    pins: tuple[tuple[str, str], ...],
    left_out: tuple[str, ...],
) -> None:
    LATEST_VERSIONS.clear()
    ordinary, *_ = template
    request, fire = await contained(ordinary)
    served_skills(
        switched_request[5],
        newest="2" if case == "newer" else "1",
        gone=frozenset({"skill_01"}) if case == "one-gone" else frozenset(),
    )
    whole = request.admission.agent.model_dump(mode="json")
    if case == "read-asks":
        whole["tools"] = [READ_ASKS, *whole["tools"][1:]]
    if case in {"office", "none"}:
        office = ["docx", "pptx"] if case == "office" else []
        whole["skills"] = [{"type": "anthropic", "skill_id": s, "version": "1"} for s in office]
        async with request.deps.sessionmaker.begin() as db:
            await record_seeded_skill(
                db, tenant_id=request.tenant_id, name="open-docx", content_hash="1",
                anthropic_id="skill_docx_copy",
            )  # fmt: skip
    agent = type(request.admission.agent).model_validate(whole)
    policy, identity = await policy_of(request, fire, agent=agent)
    assert (policy.skills, policy.skills_left_out) == (pins, left_out)
    assert policy.daimon_tools & LOADER == (LOADER if pins else set())
    admission = replace(request.admission, contained=policy, contained_identity=identity)
    request = replace(request, admission=admission)
    with firing(fire):
        await bound(request)
    missing = [notice for notice in await _told(request) if "they are missing" in notice]
    assert len(missing) == (1 if left_out else 0)
    assert all(f"`{skill}`" in missing[0] for skill in left_out)
