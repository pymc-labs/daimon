from __future__ import annotations

import ast
import datetime as dt
import re
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, fields
from functools import partial
from pathlib import Path
from typing import Any

import httpx
import pytest
from daimon.core.agent_editing import AgentActor, AgentEditDeps, create_agent
from daimon.core.agent_editing import AgentPatch as EditPatch
from daimon.core.agent_fork import copy_agent
from daimon.core.agent_lifecycle import create_user_agent
from daimon.core.agent_ownership import record_agent_creator
from daimon.core.agent_rename import plan_from_listing
from daimon.core.authz import Subject, Surface
from daimon.core.channel_rules import copy_name
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_CONVERTED_FROM,
    MA_METADATA_KEY_ISOLATED,
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_READER_OF,
    MA_METADATA_KEY_READER_SOURCE,
    MA_METADATA_KEY_SPEC_HASH,
    MA_METADATA_KEY_TENANT,
    compute_spec_fingerprint,
    is_reader_variant_of,
    tenant_scoped_display_title,
)
from daimon.core.errors import AgentNameReserved, DaimonError, UserFacingError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.reader_agent import (
    READER_BLOCK,
    READER_SKILL_NAME,
    derive_reader_spec,
    ensure_reader_variant,
    refuse_reader_name,
)
from daimon.core.specs import AgentSpec, SkillRef
from daimon.testing.builders import skill_listed
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    json_body,
    list_response,
    patch_agent_metadata,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

TENANT_ID = uuid.UUID("00000000-0000-0000-0000-0000000000a1")
ACCOUNT_ID = uuid.UUID("00000000-0000-0000-0000-0000000000a2")

# No records: a test that finds a reader's stamps passes a real database, for its owners.
_ensure_reader_variant = partial(
    ensure_reader_variant,
    sessionmaker=async_sessionmaker(),
    tenant_id=TENANT_ID,
    account_id=ACCOUNT_ID,
    source_name="alpha",
)


def _agent_spec(**overrides: object) -> AgentSpec:
    defaults: dict[str, object] = {
        "name": "alpha",
        "model": "claude-sonnet-5",
        "system": "You are alpha, a data analyst.",
    }
    defaults.update(overrides)
    return AgentSpec.model_validate(defaults)


def test_derive_reader_spec_appends_reader_suffix_to_name() -> None:
    source = _agent_spec(name="alpha")

    derived = derive_reader_spec(source)

    assert derived.name == "alpha-reader"


def test_derive_reader_spec_marks_isolated_with_no_mcp_servers() -> None:
    source = _agent_spec(
        mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": "https://x/mcp"}],
        tools=[{"type": "mcp_toolset", "mcp_server_name": "daimon-mcp"}],
    )

    derived = derive_reader_spec(source)

    assert derived.isolated is True, "reader variant must be created via create_isolated_session"
    assert derived.mcp_servers is None, "reader variant must have no MCP surface"


def test_derive_reader_spec_drops_only_mcp_toolset_tool() -> None:
    tools: list[dict[str, Any]] = [
        {"type": "mcp_toolset", "mcp_server_name": "daimon-mcp"},
        {
            "type": "custom",
            "name": "lookup",
            "description": "Look something up.",
            "input_schema": {"type": "object", "properties": {}},
        },
    ]
    source = _agent_spec(
        mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": "https://x/mcp"}],
        tools=tools,
    )

    derived = derive_reader_spec(source)

    assert derived.tools is not None
    tool_types = [tool.get("type") for tool in derived.tools]
    assert tool_types == ["custom"], "only the mcp_toolset entry should be dropped"


def test_derive_reader_spec_collapses_tools_to_none_when_only_mcp_toolset_present() -> None:
    source = _agent_spec(
        mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": "https://x/mcp"}],
        tools=[{"type": "mcp_toolset", "mcp_server_name": "daimon-mcp"}],
    )

    derived = derive_reader_spec(source)

    assert derived.tools is None, (
        "an empty list and None are not equivalent downstream — must collapse to None"
    )


def test_derive_reader_spec_adds_report_reader_skill_alongside_existing_skills() -> None:
    source = _agent_spec(skills=[SkillRef(type="custom", skill_id="chart-style")])

    derived = derive_reader_spec(source)

    skill_ids = [ref.skill_id for ref in derived.skills]
    assert skill_ids == ["chart-style", READER_SKILL_NAME]


def test_derive_reader_spec_is_idempotent_on_skills_and_system() -> None:
    source = _agent_spec(skills=[SkillRef(type="custom", skill_id="chart-style")])

    once = derive_reader_spec(source)
    twice = derive_reader_spec(once)

    reader_skill_count = sum(1 for ref in twice.skills if ref.skill_id == READER_SKILL_NAME)
    assert reader_skill_count == 1, "deriving twice must not duplicate the report-reader skill ref"
    assert twice.system is not None
    assert twice.system.count(READER_BLOCK) == 1, (
        "deriving twice must not duplicate the appended reader block"
    )


def test_derive_reader_spec_appends_reader_block_to_source_system() -> None:
    source = _agent_spec(system="You are alpha, a data analyst.")

    derived = derive_reader_spec(source)

    assert derived.system is not None
    assert derived.system.startswith(source.system or "")
    assert "cite the file and the column" in derived.system, (
        "reader block must carry the citation clause"
    )


def test_derive_reader_spec_does_not_mutate_source() -> None:
    source = _agent_spec(
        mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": "https://x/mcp"}],
        tools=[{"type": "mcp_toolset", "mcp_server_name": "daimon-mcp"}],
    )

    derive_reader_spec(source)

    assert source.mcp_servers is not None, "source spec must be untouched by derivation"
    assert source.isolated is False


# ---------------------------------------------------------------------------
# ensure_reader_variant — find, create or update, keyed by the source's shape
# ---------------------------------------------------------------------------


def _source_agent_dict(
    *,
    id_: str,
    name: str = "alpha",
    tenant_id: uuid.UUID = TENANT_ID,
    spec_hash: str | None = "src-hash-1",
    version: int = 1,
    system: str = "You are alpha, a data analyst.",
) -> dict[str, Any]:
    metadata: dict[str, str] = {
        MA_METADATA_KEY_TENANT: str(tenant_id),
        MA_METADATA_KEY_NAME: name,
    }
    if spec_hash is not None:
        metadata[MA_METADATA_KEY_SPEC_HASH] = spec_hash
    return ma_agent(
        id=id_, name=name, metadata=metadata, system=system, version=version
    ).model_dump(mode="json")


def _reader_agent_dict(
    *,
    id_: str,
    name: str,
    tenant_id: uuid.UUID,
    metadata_extra: dict[str, str],
    version: int = 1,
) -> dict[str, Any]:
    metadata: dict[str, str] = {
        MA_METADATA_KEY_TENANT: str(tenant_id),
        MA_METADATA_KEY_NAME: name,
        **metadata_extra,
    }
    return ma_agent(
        id=id_,
        name=name,
        metadata=metadata,
        system="",
        skills=[{"type": "custom", "skill_id": "sk_reader_resolved", "version": "1"}],
        version=version,
    ).model_dump(mode="json")


_reader_agent_dict_with = partial(
    _reader_agent_dict, id_="ag_reader", name="alpha-reader", tenant_id=TENANT_ID
)


_NOT_FOUND = {"type": "error", "error": {"type": "not_found_error", "message": "not found"}}


def _router(
    agents: list[dict[str, Any]], born: dict[str, dict[str, Any] | None] | None = None
) -> MARouter:
    """List + per-id retrieve + a skills list that resolves the report-reader ref.

    `born` is an agent's version 1 where it differs from the agent now (None: unreadable).
    """
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, _m: list_response(agents))

    def _retrieve(req: httpx.Request, match: re.Match[str]) -> httpx.Response:
        agent_id = match.group(1)
        if req.url.params.get("version") == "1" and born is not None and agent_id in born:
            first = born[agent_id]
            return (
                httpx.Response(404, json=_NOT_FOUND)
                if first is None
                else httpx.Response(200, json=first)
            )
        for agent in agents:
            if agent["id"] == agent_id:
                return httpx.Response(200, json=agent)
        return httpx.Response(404, json=_NOT_FOUND)

    router.add("GET", r"/v1/agents/([^/]+)", _retrieve)
    canonical_title = tenant_scoped_display_title(tenant_id=TENANT_ID, name=READER_SKILL_NAME)
    router.add(
        "GET",
        r"/v1/skills",
        lambda req, _m: list_response(
            [
                skill_listed(
                    id="sk_reader_resolved",
                    display_title=canonical_title,
                    created_at="2026-09-01T00:00:00Z",
                    updated_at="2026-09-01T00:00:00Z",
                ).model_dump(mode="json")
            ]
        ),
    )
    return router


def _add_create_route(router: MARouter, captured: dict[str, Any]) -> None:
    def on_create(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        captured.update(json_body(req))
        return httpx.Response(
            200,
            json=_reader_agent_dict_with(metadata_extra=captured["metadata"]),
        )

    router.add("POST", r"/v1/agents", on_create)


async def test_ensure_reader_variant_creates_when_no_existing_variant() -> None:
    """No existing variant -> exactly one agents.create, stamped isolated/unmanaged."""
    source = _source_agent_dict(id_="ag_src", spec_hash="src-hash-1")
    source["skills"] = [{"type": "custom", "skill_id": "sk_notes", "version": "3"}]
    router = _router([source])
    created: dict[str, Any] = {}
    _add_create_route(router, created)
    client = build_fake_anthropic(router.dispatch)

    result = await _ensure_reader_variant(client)

    assert result.id == "ag_reader"
    md = created["metadata"]
    assert md[MA_METADATA_KEY_ISOLATED] == "true"
    assert MA_METADATA_KEY_MANAGED not in md, "a reader variant must never be stamped managed"
    assert md[MA_METADATA_KEY_READER_OF] == "src-hash-1"
    assert is_reader_variant_of(md, source_name="alpha", source_metadata=source["metadata"]), (
        "the stamp is what a skill update reads to let the source's own reader get it"
    )
    assert {"type": "custom", "skill_id": "sk_notes"} in created["skills"], (
        "the reader holds the source's skill with no version, which MA reads as latest"
    )


async def test_ensure_reader_variant_reuses_on_unchanged_source(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Second call against an unchanged source issues zero create/update calls."""
    source = _source_agent_dict(id_="ag_src", spec_hash="src-hash-1")
    router = _router([source])
    created: dict[str, Any] = {}
    _add_create_route(router, created)
    client = build_fake_anthropic(router.dispatch)
    first = await _ensure_reader_variant(client)

    # No POST route registered at all on this router — any create or update
    # attempt raises AssertionError from MARouter, failing the test. The reader is
    # at a later version now; its version 1 was created stamped, as every reader is.
    reader_variant = _reader_agent_dict_with(metadata_extra=first.metadata, version=5)
    born = _reader_agent_dict_with(
        metadata_extra={**first.metadata, MA_METADATA_KEY_READER_OF: "0"}
    )
    router2 = _router([source, reader_variant], born={"ag_reader": born})
    client2 = build_fake_anthropic(router2.dispatch)

    second = await _ensure_reader_variant(client2, sessionmaker=db_session_factory)

    assert second.id == "ag_reader"


async def test_ensure_reader_variant_updates_when_source_spec_hash_changes(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A changed source spec hash issues exactly one agents.update, zero agents.create."""
    source = _source_agent_dict(id_="ag_src", spec_hash="src-hash-1")
    router = _router([source])
    created: dict[str, Any] = {}
    _add_create_route(router, created)
    client = build_fake_anthropic(router.dispatch)
    first = await _ensure_reader_variant(client)

    changed_source = _source_agent_dict(id_="ag_src", spec_hash="src-hash-2")
    reader_variant = _reader_agent_dict_with(metadata_extra=first.metadata, version=first.version)
    router2 = _router([changed_source, reader_variant])
    updated: dict[str, Any] = {}

    def on_update(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        updated.update(json_body(req))
        return httpx.Response(
            200,
            json=_reader_agent_dict_with(
                metadata_extra=patch_agent_metadata(
                    reader_variant["metadata"], updated.get("metadata", {})
                ),
                version=first.version + 1,
            ),
        )

    # No POST /v1/agents (create) route on this router — a stray create call
    # raises AssertionError from MARouter, failing the test.
    router2.add("POST", r"/v1/agents/ag_reader", on_update)
    client2 = build_fake_anthropic(router2.dispatch)

    second = await _ensure_reader_variant(client2, sessionmaker=db_session_factory)

    assert updated["version"] == first.version, "update must use MA's version, not a stale one"
    assert updated["metadata"][MA_METADATA_KEY_READER_OF] == "src-hash-2"
    assert second.version == first.version + 1


async def test_ensure_reader_variant_reader_of_fallback_changes_with_source_version(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """No daimon_spec_hash on the source -> reader_of falls back to (id, version); bumping
    version changes it, forcing an update even though nothing else about the source moved."""
    source_v1 = _source_agent_dict(id_="ag_src", spec_hash=None, version=1)
    router = _router([source_v1])
    created: dict[str, Any] = {}
    _add_create_route(router, created)
    client = build_fake_anthropic(router.dispatch)
    first = await _ensure_reader_variant(client)

    expected_reader_of_v1 = compute_spec_fingerprint({"agent_id": "ag_src", "version": 1})
    assert first.metadata[MA_METADATA_KEY_READER_OF] == expected_reader_of_v1

    source_v2 = _source_agent_dict(id_="ag_src", spec_hash=None, version=2)
    reader_variant = _reader_agent_dict_with(metadata_extra=first.metadata, version=first.version)
    router2 = _router([source_v2, reader_variant])
    updated: dict[str, Any] = {}

    def on_update(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        updated.update(json_body(req))
        return httpx.Response(
            200,
            json=_reader_agent_dict_with(
                metadata_extra=patch_agent_metadata(
                    reader_variant["metadata"], updated.get("metadata", {})
                ),
                version=first.version + 1,
            ),
        )

    router2.add("POST", r"/v1/agents/ag_reader", on_update)
    client2 = build_fake_anthropic(router2.dispatch)

    await _ensure_reader_variant(client2, sessionmaker=db_session_factory)

    expected_reader_of_v2 = compute_spec_fingerprint({"agent_id": "ag_src", "version": 2})
    assert expected_reader_of_v2 != expected_reader_of_v1
    assert updated["metadata"][MA_METADATA_KEY_READER_OF] == expected_reader_of_v2


async def test_ensure_reader_variant_raises_for_unknown_source() -> None:
    """Unknown source_name raises DaimonError and issues no create/update calls."""
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, _m: list_response([]))
    client = build_fake_anthropic(router.dispatch)

    with pytest.raises(DaimonError, match="ghost"):
        await _ensure_reader_variant(client, source_name="ghost")


async def test_ensure_reader_variant_ignores_the_source_toolset_and_servers() -> None:
    """A live agent's toolset carries per-config fields the create shape rejects.

    Managed Agents returns each toolset config entry with a ``type`` next to
    its ``name`` (and ``enabled`` / ``permission_policy`` filled in). Feeding
    that back into an agent spec fails validation, which is exactly what
    happened on the first live publish. The same live agent also names the
    daimon-mcp server, and once its tools are gone a spec that names a server
    without its toolset fails the spec's own rule. The reader must be created
    from the base toolset alone, with no servers, whatever the source carries.
    """
    source = _source_agent_dict(id_="ag_src", spec_hash="src-hash-1")
    source["tools"] = [
        {
            "type": "agent_toolset_20260401",
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            "configs": [
                {
                    "type": name,
                    "name": name,
                    "enabled": True,
                    "permission_policy": {"type": "always_allow"},
                }
                for name in ("bash", "read", "edit", "grep", "glob", "write")
            ],
        }
    ]
    source["mcp_servers"] = [
        {"type": "url", "name": "daimon-mcp", "url": "https://mcp.example.test/mcp"}
    ]
    router = _router([source])
    created: dict[str, Any] = {}
    _add_create_route(router, created)
    client = build_fake_anthropic(router.dispatch)

    result = await _ensure_reader_variant(client)

    assert result.id == "ag_reader"
    tools = created["tools"]
    assert [tool["type"] for tool in tools] == ["agent_toolset_20260401"], (
        "the reader must carry exactly the base agent toolset"
    )
    config_names = [config["name"] for config in tools[0]["configs"]]
    assert config_names == ["bash", "read", "edit", "grep", "glob", "write"], (
        "the base toolset's six tools, in the spec's own order"
    )
    assert all("type" not in config for config in tools[0]["configs"]), (
        "no per-config type may leak from the live response into the create call"
    )
    assert tools[0]["default_config"]["permission_policy"] == {"type": "always_allow"}, (
        "readers run headless, so the dump step must inject always-allow"
    )
    assert "mcp_servers" not in created or not created["mcp_servers"], (
        "a reader must be created with no MCP servers, whatever the source names"
    )


async def _own(sessions: async_sessionmaker[AsyncSession], agent_id: str) -> None:
    """A member's agent: its creator is recorded as its owner."""
    async with sessions() as session, session.begin():
        member = await make_account(session, tenant=await make_tenant(session, id=TENANT_ID))
    await record_agent_creator(
        sessions,
        tenant_id=TENANT_ID,
        agent_id=derive_agent_uuid(tenant_id=TENANT_ID, ma_agent_id=agent_id),
        account_id=member.id,
    )


_STAMPS = {MA_METADATA_KEY_READER_OF: "src-hash-1", MA_METADATA_KEY_READER_SOURCE: "alpha"}


@pytest.mark.parametrize(
    ("stamps", "owned", "born"),
    [
        pytest.param({}, True, "as now", id="a member's own, made before any publish"),
        pytest.param(_STAMPS, True, "unstamped", id="a member's own, an older publish adopted"),
        pytest.param(_STAMPS, False, "unstamped", id="adopted, and nobody owns it now"),
        pytest.param(
            _STAMPS, False, "converted", id="an interrupted conversion made it, owner not moved"
        ),
        pytest.param(_STAMPS, False, "unreadable", id="its first version can't be read"),
    ],
)
async def test_ensure_reader_variant_never_adopts_an_agent_that_is_not_its_own(
    stamps: dict[str, str],
    owned: bool,
    born: str,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An `alpha-reader` Daimon did not make is refused and left as it is, whatever its stamps."""
    source = _source_agent_dict(id_="ag_src", spec_hash="src-hash-1")
    squatter = _reader_agent_dict_with(
        metadata_extra={MA_METADATA_KEY_ACCOUNT: str(uuid.UUID(int=9)), **stamps}, version=6
    )
    if owned:
        await _own(db_session_factory, squatter["id"])
    account = {MA_METADATA_KEY_ACCOUNT: str(uuid.UUID(int=9))}
    # A conversion back to Claude copies the record's stamps into its create.
    converted = account | stamps | {MA_METADATA_KEY_CONVERTED_FROM: "dm_agent_1"}
    first = {
        "unstamped": _reader_agent_dict_with(metadata_extra=account),
        "converted": _reader_agent_dict_with(metadata_extra=converted),
        "unreadable": None,
    }
    router = _router(
        [source, squatter], born={} if born == "as now" else {squatter["id"]: first[born]}
    )
    writes: list[str] = []

    def on_write(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        writes.append(req.url.path)
        return httpx.Response(200, json=squatter)

    router.add("POST", r"/v1/agents(/[^/]+)?", on_write)
    client = build_fake_anthropic(router.dispatch)

    with pytest.raises(UserFacingError) as refused:
        await _ensure_reader_variant(client, sessionmaker=db_session_factory)

    assert writes == [], "neither its skills nor its metadata are written"
    assert str(refused.value) == (
        "This report can't be published while another agent is named alpha-reader. "
        "An admin can archive alpha-reader; then publish again."
    ), "archiving works for both (test_an_admin_archives_an_agent); a rename skips a stamped one"


async def test_publishing_again_stamps_a_reader_made_before_the_source_stamp(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The recovery a skill update names: publish, and the old reader is the source's."""
    source = _source_agent_dict(id_="ag_src", spec_hash="src-hash-1")
    old = _reader_agent_dict_with(metadata_extra={MA_METADATA_KEY_READER_OF: "src-hash-0"})
    router = _router([source, old])
    updated: dict[str, Any] = {}

    def on_update(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        updated.update(json_body(req))
        metadata = patch_agent_metadata(old["metadata"], updated.get("metadata", {}))
        return httpx.Response(200, json=_reader_agent_dict_with(metadata_extra=metadata))

    router.add("POST", r"/v1/agents/ag_reader", on_update)

    await _ensure_reader_variant(
        build_fake_anthropic(router.dispatch), sessionmaker=db_session_factory
    )

    assert is_reader_variant_of(
        updated["metadata"], source_name="alpha", source_metadata=source["metadata"]
    )


async def test_an_agent_made_before_its_readers_name_was_kept_is_never_adopted(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Accepted: `alpha-reader` first, then `alpha`. The check reserves a reader's name
    only while its agent exists, so neither step refuses; publishing alpha then refuses
    the older agent and writes nothing, as for any agent with the name."""
    refuse_reader_name("alpha-reader", [])
    refuse_reader_name("alpha", ["alpha-reader"])
    source = _source_agent_dict(id_="ag_src", spec_hash="src-hash-1")
    earlier = _reader_agent_dict_with(metadata_extra={})
    await _own(db_session_factory, earlier["id"])
    router = _router([source, earlier])
    client = build_fake_anthropic(router.dispatch)  # no POST route: any write fails

    with pytest.raises(UserFacingError, match="while another agent is named alpha-reader"):
        await _ensure_reader_variant(client, sessionmaker=db_session_factory)


# ---------------------------------------------------------------------------
# The reader variant's name: every path that names an agent refuses it
# ---------------------------------------------------------------------------


def _listing() -> MARouter:
    """A tenant whose one agent is `alpha`; any create past the name check fails here."""
    router = MARouter()
    source = _source_agent_dict(id_="ag_src")
    router.add("GET", r"/v1/agents", lambda req, _m: list_response([source]))
    router.add("GET", r"/v1/agents/ag_src", lambda req, _m: httpx.Response(200, json=source))
    return router


async def _create_from_a_panel(name: str, _sessions: async_sessionmaker[AsyncSession]) -> None:
    await create_user_agent(
        build_fake_anthropic(_listing().dispatch),
        None,
        subject=Subject(),
        tenant_id=TENANT_ID,
        spec=_agent_spec(name=name),
        account_id=ACCOUNT_ID,
        public_url=None,
        creator_account_id=None,
        taken_message="taken",
        settings=None,
    )


async def _create_from_the_web(name: str, sessions: async_sessionmaker[AsyncSession]) -> None:
    deps = AgentEditDeps(
        settings=None,
        client=build_fake_anthropic(_listing().dispatch),
        session_factory=sessions,
        public_url=None,
    )
    actor = AgentActor(
        tenant_id=TENANT_ID,
        account_id=ACCOUNT_ID,
        subject=Subject(is_admin=True, operator=True),
        surface=Surface.CONFIG,
    )
    await create_agent(deps, actor=actor, spec=_agent_spec(name=name), owner=False)


async def _copy(name: str, sessions: async_sessionmaker[AsyncSession]) -> None:
    await copy_agent(
        build_fake_anthropic(_listing().dispatch),
        sessions,
        tenant_id=TENANT_ID,
        source=ma_agent(id="ag_src", name="alpha", tenant_id=TENANT_ID),
        new_name=name,
        settings=None,
        subject=Subject(is_admin=True, operator=True),
        default_agent_name=None,
    )


async def _rename(name: str, _sessions: async_sessionmaker[AsyncSession]) -> None:
    plan_from_listing(
        [
            ma_agent(id="ag_src", name="alpha", tenant_id=TENANT_ID),
            ma_agent(id="ag_notes", name="notes", tenant_id=TENANT_ID),
        ],
        tenant_id=TENANT_ID,
        old="notes",
        new=name,
        replace_seeded=False,
        today=dt.date(2026, 12, 3),
    )


async def _name_a_channel_copy(name: str, _sessions: async_sessionmaker[AsyncSession]) -> None:
    if copy_name(name, "c1", taken={"alpha"}) != name:
        raise AgentNameReserved(name)  # it skipped the name, as the copy must


# Each path that names an agent, by the function that checks the name. A path whose
# setup lives with its own tests points at the test that runs it.
_NAMING_PATHS: dict[
    str, Callable[[str, async_sessionmaker[AsyncSession]], Awaitable[None]] | str
] = {
    "agent_lifecycle.create_user_agent": _create_from_a_panel,
    "agent_editing.create_agent": _create_from_the_web,
    "agent_fork.copy_agent": _copy,
    "agent_rename.plan_from_listing": _rename,
    "channel_rules.copy_name": _name_a_channel_copy,
    "neutral_resources.NeutralResourceHost.fork": (
        "packages/core/tests/test_neutral_resource_host.py"
        "::test_fork_refuses_another_agents_reader_name_before_native_writes"
    ),
    "agents.agents_create": (
        "packages/adapters/cli/tests/commands/test_agents.py"
        "::test_agents_create_rejects_when_name_exists_in_tenant"
    ),
    "selfhosted._rename_record": (
        "packages/adapters/cli/tests/commands/test_selfhosted_init.py"
        "::test_init_refuses_to_rename_its_record_to_another_agents_reader_name"
    ),
}
_CHECKS = {"refuse_reader_name", "refuse_reader_name_in_tenant", "reader_name_source"}


def test_every_function_that_checks_a_reader_name_has_a_case_below() -> None:
    """Found by the AST: each product function calling the check has a case above."""
    packages = Path(__file__).resolve().parents[2]
    found: set[str] = set()
    for root in (packages / "core" / "daimon", *packages.glob("adapters/*/daimon")):
        for path in root.rglob("*.py"):
            if path.name in ("reader_agent.py", "metadata.py"):
                continue  # where the check is defined
            text = path.read_text()
            if not any(check in text for check in _CHECKS):
                continue
            found |= _callers(ast.parse(text), path.stem)
    assert found == set(_NAMING_PATHS), "add the new naming path to _NAMING_PATHS"
    repo = packages.parent
    for where in (v for v in _NAMING_PATHS.values() if isinstance(v, str)):
        file, test = where.split("::")
        assert f"def {test}(" in (repo / file).read_text(), where


def _callers(tree: ast.Module, module: str) -> set[str]:
    found: set[str] = set()

    def visit(node: ast.AST, prefix: str) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.ClassDef):
                visit(child, f"{prefix}{child.name}.")
            elif isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)) and any(
                isinstance(call, ast.Call)
                and isinstance(call.func, ast.Name)
                and call.func.id in _CHECKS
                for call in ast.walk(child)
            ):
                found.add(f"{module}.{prefix}{child.name}")

    visit(tree, "")
    return found


# Where an agent is made or gets a new name, at the bottom: a provider driver's
# create, an update that passes a name, and the self-hosted rename. Found apart
# from the check, so a new caller that skips it fails below.
_DRIVER_CREATE = "a provider driver's agents.create"
_RENAMING_UPDATE = "an agent update that passes a name"
_NEUTRAL_PUBLISH = "daimon.core.neutral_resources.NeutralResourceHost.publish"
_PRIMITIVES = frozenset(
    {
        _DRIVER_CREATE,
        _RENAMING_UPDATE,
        "daimon.core.stores.agent_rename.rename_selfhosted_agent",
    }
)
# Agent updates, by where their payload is: a call counts when it passes a name.
_UPDATES = {
    "daimon.core.mux_compat.update_agent": ("payload", None),
    "daimon.core.mux_compat.update_agent_ignored": ("payload", None),
    "mux.drivers.anthropic.update_agent_ignored": ("patch", 3),
}
# Each makes or renames the agent its caller names, so its callers are checked instead.
_PASS_THROUGH = frozenset(
    {
        "daimon.core.mux_compat.update_agent",
        "daimon.core.mux_compat.update_agent_ignored",
        "daimon.core.defaults.rename_agents.rename_on_provider",
        "daimon.core.mux_compat.create_agent",
        "daimon.core.mux_compat.create_owned_agent",
        "daimon.core.defaults.owned.create_owned_record",
        "daimon.core.defaults.owned.reconcile_owned_agent",
        "daimon.core.defaults.reconcile_agents.reconcile_agent",
        "daimon.core.defaults.reconcile_agents._reconcile_owned",
        "daimon.core.defaults.reconcile_agents._write_agent",
        "daimon.core.agent_fork._copy_owned_agent",
        _NEUTRAL_PUBLISH,
    }
)
_GUARDS = frozenset(
    {
        "daimon.core.reader_agent.refuse_reader_name",
        "daimon.core.reader_agent.refuse_reader_name_in_tenant",
        "daimon.core.defaults.metadata.reader_name_source",
    }
)
_OPERATOR = "An operator's setup command: the operator writes the name."
_DEFAULTS = (
    "An operator writes these names in the defaults tree. A reader's name taken here is "
    "never adopted: publishing refuses an agent Daimon did not make "
    "(test_ensure_reader_variant_never_adopts_an_agent_that_is_not_its_own)."
)
_SAME_NAME = "It writes the agent under the name it already has."
_EVAL_ITEM = "An eval item's agent in the eval tenant, named `eval-<item id>`, never a reader's."
# The callers that name an agent without the check, each with its reason.
_UNCHECKED: dict[str, str] = {
    "daimon.core.reader_agent.ensure_reader_variant": "It makes the reader, under its name.",
    "daimon.core.agent_convert.convert_agent_to_daimon": _SAME_NAME,
    "daimon.core.agent_convert.convert_agent_to_anthropic": _SAME_NAME,
    "daimon.core.skill_sync.selfhosted.SelfHostedSkillSync.pin": _SAME_NAME,
    "daimon.core.agent_fork._copy_managed_agent": "`copy_agent`, its one caller, checks first.",
    "daimon.core.agent_rename._move_back": "An undo gives the agent back its old name.",
    "daimon.core.defaults._reconcile._reconcile_core": _DEFAULTS,
    "daimon.core.defaults._reconcile._reconcile_owned": _DEFAULTS,
    "daimon.core.defaults.rename_agents.move_seeded_rename": (
        "It renames the seeded agent and moves that agent's readers with it."
    ),
    "daimon.core.defaults.rename_agents.write_seeded_rename": (
        "It renames the seeded agent and moves that agent's readers with it."
    ),
    "daimon.core.defaults.preflight.check_model_accepted": (
        "A probe agent with a random name, archived at once."
    ),
    "daimon.core.connections.definitions.change": _SAME_NAME,
    "daimon.core.neutral_resources._NeutralSkillAddHost.attach": _SAME_NAME,
    "daimon.core.turn.runtime_manifest.materialize_root_counterpart": _SAME_NAME,
    "daimon.core.turn.gemini_prepare._prepare_gemini_turn": _SAME_NAME,
    "daimon.adapters.cli.commands.agents.agents_update": _SAME_NAME,
    "daimon.core.agent_editing.write_agent_patch": (
        "Its payload holds an edit's fields, and an edit (`agent_editing.AgentPatch`) has no name."
    ),
    "daimon.adapters.cli.commands.openai.openai_init_command": _OPERATOR,
    "daimon.adapters.cli.commands.openai.openai_smoke_command": _OPERATOR,
    "daimon.adapters.cli.commands.selfhosted.initialize": _OPERATOR,
    "daimon.core.evals.runner.turns.EvalTurns._opened": _EVAL_ITEM,
    "daimon.core.evals.runner.turns.EvalTurns._own": _EVAL_ITEM,
}
# Text a module needs to matter here; the rest are not parsed. A check reached
# only through a module without any of these is missed, which fails closed.
_TOKENS = (
    "agents.create",
    "update_agent",
    "AgentPatch",
    "create_owned",
    "create_agent",
    "reconcile_agent",
    "reconcile_owned_agent",
    "_copy_owned_agent",
    "expected_revision",
    "rename_on_provider",
    "rename_selfhosted_agent",
    "refuse_reader_name",
    "reader_name_source",
)


@dataclass
class _Module:
    tree: ast.Module
    defined: set[str]
    imports: dict[str, str]


def _product_modules() -> dict[str, _Module]:
    packages = Path(__file__).resolve().parents[2]
    modules: dict[str, _Module] = {}
    for root in (packages / "core" / "daimon", *packages.glob("adapters/*/daimon")):
        for path in root.rglob("*.py"):
            text = path.read_text()
            if path.name != "__init__.py" and not any(token in text for token in _TOKENS):
                continue
            parts = path.relative_to(root.parent).with_suffix("").parts
            package = parts[:-1]
            name = ".".join(package if parts[-1] == "__init__" else parts)
            here = parts[:-1]
            tree = ast.parse(text)
            imports: dict[str, str] = {}
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom):
                    base = here[: len(here) - node.level + 1] if node.level else ()
                    source = ".".join((*base, *([node.module] if node.module else [])))
                    for alias in node.names:
                        imports[alias.asname or alias.name] = f"{source}.{alias.name}"
                elif isinstance(node, ast.Import):
                    for alias in node.names:
                        imports[alias.asname or alias.name.split(".")[0]] = (
                            alias.name if alias.asname else alias.name.split(".")[0]
                        )
            defined = {
                node.name
                for node in tree.body
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
            }
            modules[name] = _Module(tree, defined, imports)
    return modules


def _argument(call: ast.Call, keyword: str, position: int | None) -> ast.expr | None:
    named = next((k.value for k in call.keywords if k.arg == keyword), None)
    if named is not None or position is None or position >= len(call.args):
        return named
    return call.args[position]


def _is_agent_patch(value: ast.expr | None) -> bool:
    return isinstance(value, ast.Call) and ast.unparse(value.func).endswith("AgentPatch")


def _passes_name(value: ast.expr | None) -> bool:
    """Whether an update's payload or patch may carry a name.

    A literal does when it names one or spreads another mapping in; anything
    else is not read here, so it counts (fails closed).
    """
    if value is None:
        return False
    if isinstance(value, ast.Dict):
        return any(
            key is None or (isinstance(key, ast.Constant) and key.value == "name")
            for key in value.keys
        )
    if _is_agent_patch(value):
        assert isinstance(value, ast.Call)
        return any(k.arg in (None, "name") for k in value.keywords)
    return True


def _calls_by_function(modules: dict[str, _Module]) -> dict[str, set[str]]:
    """Each product function (or method), to what it calls that resolves to a name."""

    def canonical(target: str) -> str:
        for _ in range(10):  # follow re-exports
            module, _, name = target.rpartition(".")
            found = modules.get(module)
            if found is None or name in found.defined or name not in found.imports:
                break
            target = found.imports[name]
        return target

    def resolve(call: ast.Call, module: str, found: _Module, cls: str | None) -> str | None:
        target = resolve_name(call, module, found, cls)
        if target in _UPDATES:
            keyword, position = _UPDATES[target]
            return _RENAMING_UPDATE if _passes_name(_argument(call, keyword, position)) else None
        func = call.func
        patch = _argument(call, "patch", 2)
        if (
            isinstance(func, ast.Attribute)
            and func.attr in ("update", "update_owned")
            and (ast.unparse(func.value).endswith("agents") or _is_agent_patch(patch))
        ):
            return _RENAMING_UPDATE if _passes_name(patch) else None
        return target

    def resolve_name(call: ast.Call, module: str, found: _Module, cls: str | None) -> str | None:
        func = call.func
        if isinstance(func, ast.Attribute):
            if func.attr in ("create", "create_owned") and ast.unparse(func.value).endswith(
                "agents"
            ):
                return _DRIVER_CREATE
            if func.attr == "publish" and any(k.arg == "expected_revision" for k in call.keywords):
                return _NEUTRAL_PUBLISH  # the one `publish` with a catalog revision
            if isinstance(func.value, ast.Name):
                if func.value.id == "self" and cls is not None:
                    return f"{module}.{cls}.{func.attr}"
                if func.value.id in found.imports:
                    return canonical(f"{found.imports[func.value.id]}.{func.attr}")
        elif isinstance(func, ast.Name):
            if func.id in found.defined:
                return f"{module}.{func.id}"
            if func.id in found.imports:
                return canonical(found.imports[func.id])
        return None

    calls: dict[str, set[str]] = {}
    for module, found in modules.items():
        units: list[tuple[str, ast.AST, str | None]] = []
        for node in found.tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                units.append((f"{module}.{node.name}", node, None))
            elif isinstance(node, ast.ClassDef):
                units.extend(
                    (f"{module}.{node.name}.{item.name}", item, node.name)
                    for item in node.body
                    if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef))
                )
        for unit, node, cls in units:
            calls[unit] = {
                target
                for call in ast.walk(node)
                if isinstance(call, ast.Call)
                and (target := resolve(call, module, found, cls)) is not None
            }
    return calls


def test_every_call_that_names_an_agent_checks_a_readers_name_or_says_why_not() -> None:
    """Every product call that creates or renames an agent, found by the AST.

    Its function must run the check (itself or through a function it calls),
    pass the name up to callers that are checked in turn, or be listed with
    its reason.
    """
    assert "name" not in {field.name for field in fields(EditPatch)}, "see _UNCHECKED"
    calls = _calls_by_function(_product_modules())
    guarded = {unit for unit, targets in calls.items() if targets & _GUARDS}
    while grew := {u for u, targets in calls.items() if u not in guarded and targets & guarded}:
        guarded |= grew
    naming = {
        unit: targets & (_PRIMITIVES | _PASS_THROUGH)
        for unit, targets in calls.items()
        if targets & (_PRIMITIVES | _PASS_THROUGH)
    }
    missing = sorted(
        f"{unit} -> {sorted(targets)}"
        for unit, targets in naming.items()
        if unit not in guarded and unit not in _PASS_THROUGH and unit not in _UNCHECKED
    )
    assert missing == [], "run refuse_reader_name_in_tenant, or add the caller to _UNCHECKED"
    assert set(_UNCHECKED) <= set(naming) - guarded, "drop listed callers that no longer apply"
    assert set(naming) >= _PASS_THROUGH, "drop pass-throughs that no longer create an agent"
    assert {
        "daimon.core.agent_fork.copy_agent",
        "daimon.core.agent_lifecycle.create_user_agent",
        "daimon.core.agent_editing.create_agent",
        "daimon.core.agent_rename.rename_user_agent",
        "daimon.core.neutral_resources.NeutralResourceHost.fork",
        "daimon.adapters.cli.commands.agents.agents_create",
    } <= set(naming) & guarded, "the discovery lost a path it must see"


@pytest.mark.parametrize(
    "path", [key for key, driver in _NAMING_PATHS.items() if not isinstance(driver, str)]
)
async def test_a_path_refuses_an_agents_reader_name_and_allows_any_other(
    path: str, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with db_session_factory() as session, session.begin():
        await make_tenant(session, id=TENANT_ID)
    driver = _NAMING_PATHS[path]
    assert not isinstance(driver, str)

    async def outcome(name: str) -> BaseException | None:
        try:
            await driver(name, db_session_factory)
        except Exception as exc:  # a free name may fail later, past the name check
            return exc
        return None

    refused, free = await outcome("Alpha-Reader"), await outcome("beta-reader")

    assert refused is not None and "is kept for the copy of an agent" in str(refused), refused
    assert free is None or "is kept for the copy" not in str(free), free


def test_a_reader_name_is_reserved_only_while_its_agent_exists() -> None:
    refuse_reader_name("notes", ["alpha"])
    refuse_reader_name("beta-reader", ["alpha"])
    refuse_reader_name("alpha-readers", ["alpha"])
    with pytest.raises(AgentNameReserved, match="Pick another name"):
        refuse_reader_name("ALPHA-reader", ["alpha"])
