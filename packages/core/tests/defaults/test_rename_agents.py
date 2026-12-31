"""`daimon defaults apply` renames the seeded `daimon` agent to `default` in place."""

from __future__ import annotations

import asyncio
import datetime as dt
import re
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest
from anthropic import APIStatusError, AsyncAnthropic
from daimon.core import agent_lifecycle, agent_rename
from daimon.core._models import TenantAccessPolicyRecord
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.agent_lifecycle import archive_agent_and_cleanup
from daimon.core.agent_rename import AgentRenameRefused, AgentRenameResult, rename_user_agent
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.config import SignedIdentityServer
from daimon.core.defaults import _reconcile, apply_defaults
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_READER_OF,
    MA_METADATA_KEY_READER_SOURCE,
)
from daimon.core.defaults.rename_agents import (
    SeededRename,
    agent_scope,
    move_seeded_rename,
    rename_seeded_agent,
)
from daimon.core.defaults.report import Action, ApplyReport, ResourceOutcome
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.spaces import SpaceSpec, spaces_of
from daimon.core.stores.access_policy import load_access_policy, set_access_policy
from daimon.core.stores.agent_avatars import get_or_create_avatar
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.who_answers import Answers, Person, Place, Setup, who_answers
from daimon.testing.factories import make_account, make_routine, make_tenant
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import ModelRef
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    build_fake_anthropic,
    list_response,
    make_fake_ma_handler,
)
from sqlalchemy import bindparam, event, select, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from ..stores.test_selfhosted_resources import agent_spec, scope

_TENANT = derive_tenant_uuid(platform="cli", workspace_id="local")
_MANAGED = {MA_METADATA_KEY_MANAGED: "true"}


def _tree(root: Path) -> Path:
    (root / "agents").mkdir()
    (root / "agents" / "default.yaml").write_text(
        "name: default\nmodel: claude-sonnet-4-6\nsystem: You are Daimon.\n"
    )
    return root


def _seed(state: FakeMAState, *agents: object) -> None:
    for agent in agents:
        dumped = agent.model_dump(mode="json")  # type: ignore[attr-defined]  # BetaManagedAgentsAgent
        state.agents[dumped["id"]] = dumped


def _legacy_daimon() -> object:
    return ma_agent(id="ag_daimon", name="daimon", tenant_id=_TENANT, metadata=_MANAGED)


async def _selfhosted(
    session: AsyncSession, factory: async_sessionmaker[AsyncSession], *names: str
) -> None:
    """The cli tenant with a routine on `daimon` and live self-hosted records `names`."""
    tenant = await make_tenant(session, platform="cli", workspace_id="local")
    account = await make_account(session, tenant=tenant)
    await make_routine(session, tenant=tenant, agent_name="daimon")
    await session.commit()
    agents = SelfHostedAgents(factory)
    for name in names:
        metadata = {**_MANAGED, MA_METADATA_KEY_NAME: name}
        spec = agent_spec(name).model_copy(update={"metadata": metadata})
        await agents.create(scope(str(_TENANT), str(account.id)), spec, key=name)


async def _names(session: AsyncSession, sql: str) -> list[str]:
    return list((await session.execute(text(sql), {"t": _TENANT})).scalars())


def _live(state: FakeMAState) -> dict[str, dict[str, object]]:
    return {
        str(agent["name"]): agent for agent in state.agents.values() if not agent.get("archived_at")
    }


def _actions(report: ApplyReport) -> list[tuple[str, Action]]:
    return [(outcome.name, outcome.action) for outcome in report.agents]


def _deferred(report: ApplyReport) -> str:
    """The deferred rename's reason; asserts the apply did not fail over it."""
    assert not report.is_failure(), f"a deferred rename fails nothing: {report}"
    deferred = [o for o in report.agents if o.action is Action.DEFERRED]
    assert deferred, f"the rename is deferred: {report}"
    return deferred[0].error or ""


async def _apply(
    factory: async_sessionmaker[AsyncSession],
    state: FakeMAState,
    root: Path,
    *,
    dry_run: bool,
    refuse_update: str | None = None,
    requests: list[str] | None = None,
    fail_first_list: bool = False,
) -> ApplyReport:
    agents = make_fake_ma_handler(state)
    listed: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if requests is not None:
            requests.append(f"{request.method} {request.url.path}")
        if request.method == "GET" and request.url.path == "/v1/agents":
            listed.append(request.url.path)
            if fail_first_list and len(listed) == 1:
                return httpx.Response(400, json={"type": "error", "error": {"message": "down"}})
        if request.method == "GET" and request.url.path == "/v1/environments":
            return list_response([])
        if request.method == "POST" and request.url.path == f"/v1/agents/{refuse_update}":
            return httpx.Response(400, json={"type": "error", "error": {"message": "refused"}})
        return agents(request)

    client = build_fake_anthropic(handler)
    return await apply_defaults(
        factory, client, root, dry_run=dry_run, run_preflight=False, settings=None
    )


async def test_apply_when_fresh_tenant_then_creates_default_without_rename(
    tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    state = FakeMAState()
    report = await _apply(db_session_factory, state, _tree(tmp_path), dry_run=False)
    assert not report.is_failure(), f"a fresh apply succeeds: {report}"
    assert ("default", Action.RENAMED) not in _actions(report), (
        "nothing to rename on a fresh tenant"
    )
    assert list(_live(state)) == ["default"], "a fresh tenant gets one agent named default"


async def test_apply_when_seeded_daimon_exists_then_renames_it_in_place(
    tmp_path: Path,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    root = _tree(tmp_path)
    await _apply(db_session_factory, FakeMAState(), root, dry_run=True)  # provisions the tenant row
    await get_or_create_avatar(db_session, tenant_id=_TENANT, agent_name="daimon")
    await db_session.commit()
    reader = ma_agent(
        id="ag_reader",
        name="daimon-reader",
        tenant_id=_TENANT,
        metadata={
            MA_METADATA_KEY_READER_OF: "ag_daimon",
            MA_METADATA_KEY_READER_SOURCE: "daimon",
        },
    )
    copy = ma_agent(id="ag_copy", name="daimon-copy", tenant_id=_TENANT)
    state = FakeMAState()
    _seed(state, _legacy_daimon(), reader, copy)

    report = await _apply(db_session_factory, state, root, dry_run=False)

    assert not report.is_failure(), f"the upgrade apply succeeds: {report}"
    assert ("default", Action.RENAMED) in _actions(report), "the report names the rename"
    live = _live(state)
    assert sorted(live) == ["daimon-copy", "default", "default-reader"], (
        f"daimon and its reader are renamed, the copy is untouched and nothing is created: {live}"
    )
    renamed = live["default"]
    assert renamed["id"] == "ag_daimon", "the same agent keeps its id, sessions and threads"
    metadata = renamed["metadata"]
    assert isinstance(metadata, dict)
    assert metadata[MA_METADATA_KEY_NAME] == "default", "the daimon tag follows the rename"
    assert metadata[MA_METADATA_KEY_MANAGED] == "true", "the agent stays managed"
    reader_metadata = live["default-reader"]["metadata"]
    assert isinstance(reader_metadata, dict)
    assert reader_metadata[MA_METADATA_KEY_NAME] == "default-reader", "the reader tag is renamed"
    assert reader_metadata[MA_METADATA_KEY_READER_SOURCE] == "default", (
        "the reader points at its renamed source"
    )
    avatars = (
        await db_session.execute(
            text("SELECT agent_name FROM agent_avatars WHERE tenant_id = :t"), {"t": _TENANT}
        )
    ).scalars()
    assert list(avatars) == ["default"], "the avatar row follows the agent"

    again = await _apply(db_session_factory, state, root, dry_run=False)
    assert not again.is_failure(), f"a re-run succeeds: {again}"
    assert ("default", Action.RENAMED) not in _actions(again), "a re-run renames nothing"
    assert sorted(_live(state)) == sorted(live), "a re-run creates and archives nothing"


async def test_apply_when_workspace_has_own_default_then_defers_and_leaves_both(
    tmp_path: Path,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _selfhosted(db_session, db_session_factory)
    own = ma_agent(id="ag_own", name="default", tenant_id=_TENANT)
    state = FakeMAState()
    _seed(state, _legacy_daimon(), own)

    report = await _apply(db_session_factory, state, _tree(tmp_path), dry_run=False)

    assert "already has its own agent named 'default'" in _deferred(report), (
        "the deferral says what to do"
    )
    live = _live(state)
    assert live["daimon"]["id"] == "ag_daimon", "the seeded agent keeps its name"
    assert live["default"]["id"] == "ag_own", "the workspace's own agent is not taken over"
    assert len(state.agents) == 2, "no agent is created or archived"
    routines = await _names(db_session, "SELECT agent_name FROM routines WHERE tenant_id = :t")
    assert routines == ["daimon"], "database references are unchanged"


async def test_apply_when_dry_run_then_reports_rename_without_writing(
    tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    state = FakeMAState()
    _seed(state, _legacy_daimon())

    report = await _apply(db_session_factory, state, _tree(tmp_path), dry_run=True)

    assert ("default", Action.RENAMED) in _actions(report), "a dry run reports the pending rename"
    assert list(_live(state)) == ["daimon"], "a dry run renames and creates nothing"


@pytest.mark.parametrize("own_daimon", [True, False])
async def test_apply_when_reader_source_is_not_seeded_then_reader_stays(
    own_daimon: bool, tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    reader = ma_agent(
        id="ag_reader",
        name="daimon-reader",
        tenant_id=_TENANT,
        metadata={MA_METADATA_KEY_READER_SOURCE: "daimon"},
    )
    state = FakeMAState()
    seeded = ma_agent(
        id="ag_daimon", name="daimon", tenant_id=_TENANT, metadata=None if own_daimon else _MANAGED
    )
    _seed(state, seeded, reader)

    report = await _apply(db_session_factory, state, _tree(tmp_path), dry_run=False)

    assert not report.is_failure(), f"apply succeeds: {report}"
    live = _live(state)
    if own_daimon:
        assert {"daimon", "daimon-reader", "default"} == set(live), (
            "a workspace's own daimon keeps its name and its reader"
        )
    else:
        assert {"default", "default-reader"} == set(live), "the seeded agent's reader follows it"


async def test_apply_when_only_own_default_exists_then_defers_adopting_it(
    tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    name = "default"
    own = ma_agent(id="ag_own", name=name, tenant_id=_TENANT)
    state = FakeMAState()
    _seed(state, own)

    report = await _apply(db_session_factory, state, _tree(tmp_path), dry_run=False)

    assert _actions(report) == [("default", Action.DEFERRED)], (
        f"the agent pass refuses to adopt it without failing the boot: {report}"
    )
    live = _live(state)
    assert list(live) == [name], f"nothing is created or archived: {live}"
    metadata = live[name]["metadata"]
    assert isinstance(metadata, dict)
    assert MA_METADATA_KEY_MANAGED not in metadata, "the workspace's agent is never stamped managed"


async def test_apply_when_seeded_and_own_default_exist_then_keeps_both(
    tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    seeded = ma_agent(id="ag_seeded", name="default", tenant_id=_TENANT, metadata=_MANAGED)
    own = ma_agent(id="ag_own", name="default", tenant_id=_TENANT)
    state = FakeMAState()
    _seed(state, seeded, own)

    report = await _apply(db_session_factory, state, _tree(tmp_path), dry_run=False)

    assert not report.is_failure(), f"the seeded agent is reconciled: {report}"
    live = sorted(str(a["id"]) for a in state.agents.values() if not a.get("archived_at"))
    assert live == ["ag_own", "ag_seeded"], "the workspace's agent is neither adopted nor archived"


@pytest.mark.parametrize(
    "names", [("daimon", "default"), ("Daimon", "daimon")], ids=["taken", "case-duplicates"]
)
async def test_apply_when_selfhosted_rename_unsafe_then_defers_and_moves_nothing(
    names: tuple[str, str],
    tmp_path: Path,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _selfhosted(db_session, db_session_factory, *names)
    state = FakeMAState()
    _seed(state, _legacy_daimon())

    report = await _apply(db_session_factory, state, _tree(tmp_path), dry_run=False)

    _deferred(report)
    assert list(_live(state)) == ["daimon"], "the seeded agent keeps its name on the provider"
    routines = await _names(db_session, "SELECT agent_name FROM routines WHERE tenant_id = :t")
    assert routines == ["daimon"], "database references are unchanged"
    records = await _names(
        db_session,
        "SELECT name FROM selfhosted_agents WHERE tenant_id = :t AND archived_at IS NULL ORDER BY 1",
    )
    assert sorted(records) == sorted(names), "both self-hosted records keep their names"


async def test_rename_when_nothing_pending_then_returns_without_taking_the_lock(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _selfhosted(db_session, db_session_factory, "default")
    state = FakeMAState()
    _seed(state, ma_agent(id="ag_seeded", name="default", tenant_id=_TENANT, metadata=_MANAGED))
    key = f"test-lock:{_TENANT}"

    async with db_session_factory() as holder, holder.begin():
        await holder.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": key}
        )
        outcome = await asyncio.wait_for(
            rename_seeded_agent(
                build_fake_anthropic(make_fake_ma_handler(state)),
                db_session_factory,
                tenant_id=_TENANT,
                old="daimon",
                new="default",
                lock_key=key,
                dry_run=False,
            ),
            timeout=10,
        )

    assert outcome is None, "a migrated tenant has nothing to rename"


async def test_apply_when_new_reader_exists_then_defers_and_moves_nothing(
    tmp_path: Path,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _selfhosted(db_session, db_session_factory)
    reader = {**_MANAGED, MA_METADATA_KEY_READER_SOURCE: "daimon"}
    state = FakeMAState()
    _seed(
        state,
        _legacy_daimon(),
        ma_agent(id="ag_reader", name="daimon-reader", tenant_id=_TENANT, metadata=reader),
        ma_agent(id="ag_taken", name="default-reader", tenant_id=_TENANT),
    )

    report = await _apply(db_session_factory, state, _tree(tmp_path), dry_run=False)

    assert "'default-reader'" in _deferred(report), "the deferral names the reader"
    assert set(_live(state)) == {"daimon", "daimon-reader", "default-reader"}, (
        "no agent is renamed, created or archived"
    )
    routines = await _names(db_session, "SELECT agent_name FROM routines WHERE tenant_id = :t")
    assert routines == ["daimon"], "database references are unchanged"


async def test_apply_when_provider_rename_fails_after_commit_then_rerun_finishes(
    tmp_path: Path,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _selfhosted(db_session, db_session_factory)
    root = _tree(tmp_path)
    state = FakeMAState()
    _seed(state, _legacy_daimon())

    failed = await _apply(db_session_factory, state, root, dry_run=False, refuse_update="ag_daimon")

    assert ("default", Action.FAILED) in _actions(failed), "a provider error fails, never defers"
    assert list(_live(state)) == ["daimon"], "the agent keeps its old name and nothing is created"
    routines = await _names(db_session, "SELECT agent_name FROM routines WHERE tenant_id = :t")
    assert routines == ["default"], "the database references committed first"

    again = await _apply(db_session_factory, state, root, dry_run=False)

    assert not again.is_failure(), f"the re-run succeeds: {again}"
    assert ("default", Action.RENAMED) in _actions(again), "the re-run finishes the rename"
    live = _live(state)
    assert list(live) == ["default"] and live["default"]["id"] == "ag_daimon", (
        f"the same agent now holds the new name: {live}"
    )


async def test_apply_when_listing_fails_while_planning_then_fails_and_skips_the_agent_pass(
    tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    state = FakeMAState()
    _seed(state, _legacy_daimon())

    report = await _apply(
        db_session_factory, state, _tree(tmp_path), dry_run=False, fail_first_list=True
    )

    assert report.is_failure(), f"a provider error fails the apply, never defers it: {report}"
    assert [o.action for o in report.agents] == [Action.FAILED], f"only the rename ran: {report}"
    assert list(_live(state)) == ["daimon"], "nothing is renamed, created or archived"


async def test_rename_when_reader_name_differs_in_case_then_reader_is_renamed(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A reader tagged `Daimon-Reader` moves with its source and keeps its `-reader` suffix."""
    reader = ma_agent(
        id="ag_reader",
        name="Daimon-Reader",
        tenant_id=_TENANT,
        metadata={MA_METADATA_KEY_READER_SOURCE: "daimon"},
    )
    state = FakeMAState()
    _seed(state, reader)

    outcome = await rename_seeded_agent(
        build_fake_anthropic(make_fake_ma_handler(state)),
        db_session_factory,
        tenant_id=_TENANT,
        old="daimon",
        new="default",
        lock_key="rename-case-test",
        dry_run=False,
    )

    assert outcome is not None, "a pending reader is a rename to do"
    live = _live(state)
    assert list(live) == ["default-reader"], f"the reader takes the new name: {live}"
    metadata = live["default-reader"]["metadata"]
    assert isinstance(metadata, dict)
    assert metadata[MA_METADATA_KEY_NAME] == "default-reader", "the tag keeps the reader suffix"


async def test_apply_when_new_reader_serves_renamed_agent_then_leaves_old_reader(
    tmp_path: Path, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The agent moved, its reader rename failed, and a turn then made `default-reader`."""
    state = FakeMAState()
    _seed(
        state,
        ma_agent(id="ag_daimon", name="default", tenant_id=_TENANT, metadata=_MANAGED),
        ma_agent(
            id="ag_old_reader",
            name="daimon-reader",
            tenant_id=_TENANT,
            metadata={MA_METADATA_KEY_READER_OF: "old", MA_METADATA_KEY_READER_SOURCE: "daimon"},
        ),
        ma_agent(
            id="ag_new_reader",
            name="default-reader",
            tenant_id=_TENANT,
            metadata={MA_METADATA_KEY_READER_OF: "new", MA_METADATA_KEY_READER_SOURCE: "default"},
        ),
    )
    root = _tree(tmp_path)

    for attempt in ("first", "second"):
        report = await _apply(db_session_factory, state, root, dry_run=False)

        assert not report.is_failure(), f"the {attempt} apply is not blocked: {report}"
        assert ("default", Action.RENAMED) not in _actions(report), "no rename is left to do"
        assert set(_live(state)) == {"default", "daimon-reader", "default-reader"}, (
            "the new reader stays and the stale old reader is left unarchived"
        )


async def test_rename_when_a_concurrent_apply_moved_the_reader_then_keeps_its_suffix(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A rename planned before another apply moved the reader leaves it as moved."""
    stale = ma_agent(id="ag_reader", name="daimon-reader", tenant_id=_TENANT, metadata=_MANAGED)
    state = FakeMAState()
    _seed(state, ma_agent(id="ag_reader", name="default-reader", tenant_id=_TENANT))
    rename = SeededRename(
        old="daimon",
        new="default",
        moves=(stale,),
        outcome=ResourceOutcome(kind="agent", name="default", action=Action.RENAMED),
    )

    await move_seeded_rename(
        build_fake_anthropic(make_fake_ma_handler(state)),
        db_session_factory,
        rename,
        tenant_id=_TENANT,
    )

    assert list(_live(state)) == ["default-reader"], "the reader never becomes `default`"


async def test_apply_when_renamed_then_lists_agents_no_more_than_without_a_rename(
    tmp_path: Path,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = FakeMAState()
    _seed(state, ma_agent(id="ag_seeded", name="default", tenant_id=_TENANT, metadata=_MANAGED))
    root = _tree(tmp_path)
    with_rename: list[str] = []
    await _apply(db_session_factory, state, root, dry_run=False, requests=with_rename)
    monkeypatch.setattr(_reconcile, "pending_renames", lambda _names: [])
    without: list[str] = []
    await _apply(db_session_factory, state, root, dry_run=False, requests=without)

    listings = "GET /v1/agents"
    assert with_rename.count(listings) == without.count(listings), (
        "the rename check reuses the agent pass's listing"
    )


# --- `rename_user_agent`: the operator rename of a tenant's own agent -------------------

_OWN = "daimon-internal"


def _own_agent() -> object:
    """The tenant's own agent: no managed stamp, so defaults never owns it."""
    return ma_agent(id="ag_internal", name=_OWN, tenant_id=_TENANT)


def _seeded_default() -> object:
    return ma_agent(id="ag_seeded", name="default", tenant_id=_TENANT, metadata=_MANAGED)


async def _tenant_with_routines(
    db_session: AsyncSession, *agent_names: str
) -> dict[str, uuid.UUID]:
    """The cli tenant with one routine per name and a policy rule on `daimon-internal`."""
    tenant = await make_tenant(db_session, platform="cli", workspace_id="local")
    ids = {
        name: (await make_routine(db_session, tenant=tenant, agent_name=name)).id
        for name in agent_names
    }
    db_session.add(
        TenantAccessPolicyRecord(tenant_id=tenant.id, policy={"agent_rules": {_OWN: {"x": 1}}})
    )
    await db_session.commit()
    return ids


def _fake_client(
    state: FakeMAState,
    *,
    refuse_update: str | None = None,
    requests: list[str] | None = None,
    archived: dict[str, dict[str, object]] | None = None,
    fail_after_apply: str | None = None,
) -> AsyncAnthropic:
    """The fake provider; its fake list ignores `archived_at`, so an archive removes the agent."""
    handler = make_fake_ma_handler(state)
    retired = archived if archived is not None else {}

    def route(request: httpx.Request) -> httpx.Response:
        if requests is not None:
            requests.append(f"{request.method} {request.url.path}")
        if request.method == "POST" and request.url.path == f"/v1/agents/{refuse_update}":
            return httpx.Response(400, json={"type": "error", "error": {"message": "refused"}})
        if request.method == "POST" and request.url.path == f"/v1/agents/{fail_after_apply}":
            handler(request)  # the update lands, then the caller sees an error
            return httpx.Response(400, json={"type": "error", "error": {"message": "timeout"}})
        match = re.fullmatch(r"/v1/agents/(?P<id>[^/]+)/archive", request.url.path)
        if request.method == "POST" and match:
            agent = state.agents.pop(match["id"])
            retired[match["id"]] = agent
            return httpx.Response(200, json=agent)
        return handler(request)

    return build_fake_anthropic(route)


async def _rename_own(
    factory: async_sessionmaker[AsyncSession],
    state: FakeMAState,
    *,
    new: str = "default",
    replace_seeded: bool = False,
    dry_run: bool = False,
    refuse_update: str | None = None,
    requests: list[str] | None = None,
    archived: dict[str, dict[str, object]] | None = None,
    fail_after_apply: str | None = None,
    relay_servers: tuple[SignedIdentityServer, ...] = (),
    old: str = _OWN,
) -> AgentRenameResult:
    return await rename_user_agent(
        _fake_client(
            state,
            refuse_update=refuse_update,
            requests=requests,
            archived=archived,
            fail_after_apply=fail_after_apply,
        ),
        factory,
        tenant_id=_TENANT,
        old=old,
        new=new,
        replace_seeded=replace_seeded,
        dry_run=dry_run,
        today=dt.date(2026, 11, 21),
        relay_servers=relay_servers,
    )


@pytest.mark.parametrize(
    ("agents", "message"),
    [
        ([], "no agent named"),
        ([ma_agent(id="ag_x", name=_OWN, tenant_id=_TENANT, metadata=_MANAGED)], "built-in"),
        (
            [_own_agent(), ma_agent(id="ag_theirs", name="default", tenant_id=_TENANT)],
            "its own agent named 'default'",
        ),
        ([_own_agent(), _seeded_default()], "--replace-seeded"),
        (
            [
                _own_agent(),
                ma_agent(
                    id="ag_r",
                    name=f"{_OWN}-reader",
                    tenant_id=_TENANT,
                    metadata={MA_METADATA_KEY_READER_SOURCE: _OWN},
                ),
                ma_agent(id="ag_stray", name="default-reader", tenant_id=_TENANT),
            ],
            "'default-reader' already exists",
        ),
    ],
    ids=["missing", "old-managed", "new-unmanaged", "new-managed-no-flag", "reader-collision"],
)
async def test_rename_user_agent_when_unsafe_then_refuses_and_writes_nothing(
    agents: list[object],
    message: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    ids = await _tenant_with_routines(db_session, _OWN)
    state = FakeMAState()
    _seed(state, *agents)
    requests: list[str] = []

    with pytest.raises(AgentRenameRefused, match=message):
        await _rename_own(db_session_factory, state, requests=requests)

    assert not [r for r in requests if r.startswith(("POST", "DELETE"))], "no provider write"
    names = await _names(db_session, "SELECT agent_name FROM routines WHERE tenant_id = :t")
    assert names == [_OWN] and len(ids) == 1, "database references are unchanged"


async def test_rename_user_agent_when_dry_run_then_reports_counts_and_writes_nothing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _tenant_with_routines(db_session, _OWN, _OWN, "default")
    state = FakeMAState()
    _seed(state, _own_agent(), _seeded_default())
    requests: list[str] = []

    result = await _rename_own(
        db_session_factory, state, replace_seeded=True, dry_run=True, requests=requests
    )

    plan = result.plan
    assert plan.references["routines.agent_name"] == 2, "only rows naming the old agent count"
    assert plan.policy_keys == ("agent_rules",), "the policy rule would move"
    assert plan.retired_name == "default-seeded-retired-20261121"
    assert [a.id for a in plan.seeded] == ["ag_seeded"], "the seeded agent would be retired"
    assert not [r for r in requests if r.startswith("POST")], "a dry run writes to no provider"
    names = await _names(db_session, "SELECT agent_name FROM routines WHERE tenant_id = :t")
    assert sorted(names) == ["daimon-internal", "daimon-internal", "default"], "no row moved"


async def test_rename_user_agent_when_replacing_seeded_then_keeps_id_and_retires_seeded(
    tmp_path: Path,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    ids = await _tenant_with_routines(db_session, _OWN, "default")
    reader = {MA_METADATA_KEY_READER_OF: "x", MA_METADATA_KEY_READER_SOURCE: _OWN}
    seeded_reader = {MA_METADATA_KEY_READER_OF: "y", MA_METADATA_KEY_READER_SOURCE: "default"}
    state = FakeMAState()
    _seed(
        state,
        _own_agent(),
        ma_agent(id="ag_r", name=f"{_OWN}-reader", tenant_id=_TENANT, metadata=reader),
        _seeded_default(),
        ma_agent(id="ag_sr", name="default-reader", tenant_id=_TENANT, metadata=seeded_reader),
    )

    archived: dict[str, dict[str, object]] = {}
    result = await _rename_own(db_session_factory, state, replace_seeded=True, archived=archived)

    assert result.unarchived == ("ag_seeded",), "report the agent kept because policy is unreadable"
    live = _live(state)
    retired = "default-seeded-retired-20261121"
    assert set(live) == {"default", "default-reader", retired, f"{retired}-reader"}, (
        f"the renamed pair and both retired agents are live: {live}"
    )
    assert live[retired]["id"] == "ag_seeded"
    assert live["default"]["id"] == "ag_internal", "the agent keeps its id"
    metadata = live["default"]["metadata"]
    assert isinstance(metadata, dict)
    assert metadata[MA_METADATA_KEY_NAME] == "default", "the tag follows the name"
    assert MA_METADATA_KEY_MANAGED not in metadata, "the agent stays unmanaged"
    assert live["default-reader"]["id"] == "ag_r", "its reader moves with it"
    kept = live[f"{retired}-reader"]
    assert kept["id"] == "ag_sr", "the seeded reader keeps its id, so published reports still work"
    kept_metadata = kept["metadata"]
    assert isinstance(kept_metadata, dict)
    assert kept_metadata[MA_METADATA_KEY_NAME] == f"{retired}-reader", "its tag follows its name"
    assert kept_metadata[MA_METADATA_KEY_READER_SOURCE] == retired, "and names the retired source"
    assert archived == {}, "an unreadable policy prevents every archive request"
    rows = dict(
        (await db_session.execute(text("SELECT id, agent_name FROM routines"))).tuples().all()
    )
    assert rows == {ids[_OWN]: "default", ids["default"]: "default"}, (
        "the scope rows that named the seeded agent are kept and now name the renamed one"
    )
    policy = await db_session.scalar(
        text("SELECT policy->'agent_rules' FROM tenant_access_policies WHERE tenant_id = :t"),
        {"t": _TENANT},
    )
    assert policy == {"default": {"x": 1}}, "the per-agent policy rule moved"


async def test_rename_user_agent_when_later_defaults_apply_then_defers_and_leaves_it(
    tmp_path: Path,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _tenant_with_routines(db_session, _OWN)
    state = FakeMAState()
    _seed(state, _own_agent(), _seeded_default())
    await _rename_own(db_session_factory, state, replace_seeded=True)
    before = dict(_live(state))

    report = await _apply(db_session_factory, state, _tree(tmp_path), dry_run=False)

    _deferred(report)
    assert _live(state) == before, "a later apply creates, updates and archives nothing"
    assert before["default"]["id"] == "ag_internal"


async def test_rename_user_agent_when_provider_fails_midway_then_restores_everything(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _tenant_with_routines(db_session, _OWN, "default")
    state = FakeMAState()
    _seed(state, _own_agent(), _seeded_default())

    with pytest.raises(APIStatusError):
        await _rename_own(
            db_session_factory, state, replace_seeded=True, refuse_update="ag_internal"
        )

    assert set(_live(state)) == {_OWN, "default"}, "the seeded agent got its name back"
    assert _live(state)["default"]["id"] == "ag_seeded", "nothing was archived"
    names = await _names(db_session, "SELECT agent_name FROM routines WHERE tenant_id = :t")
    assert sorted(names) == [_OWN, "default"], "the database rolled back"


async def test_rename_user_agent_when_plain_rename_then_moves_name_only(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _tenant_with_routines(db_session, _OWN)
    row = await db_session.get(TenantAccessPolicyRecord, _TENANT)
    assert row is not None
    row.policy = {
        **row.policy,
        "spaces": {
            "outside": SpaceSpec(
                "outside", guest_roles=("710000000000000001",), agent=_OWN
            ).to_json()
        },
    }
    await db_session.commit()
    state = FakeMAState()
    _seed(state, _own_agent())

    await _rename_own(db_session_factory, state, new="helper")

    assert _live(state)["helper"]["id"] == "ag_internal"
    names = await _names(db_session, "SELECT agent_name FROM routines WHERE tenant_id = :t")
    assert names == ["helper"]
    stored = await db_session.scalar(
        select(TenantAccessPolicyRecord.policy)
        .where(TenantAccessPolicyRecord.tenant_id == _TENANT)
        .execution_options(populate_existing=True)
    )
    assert stored is not None
    answer = who_answers(
        Place("room", "discord", "room"),
        Person(False, frozenset({"710000000000000001"})),
        Setup(spaces=tuple(spaces_of(stored).values())),
    )
    assert isinstance(answer, Answers)
    assert _live(state)[answer.agent_name]["id"] == "ag_internal"


async def test_rename_user_agent_when_update_lands_but_errors_then_undo_still_restores_it(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _tenant_with_routines(db_session, _OWN)
    state = FakeMAState()
    _seed(state, _own_agent())

    with pytest.raises(APIStatusError):
        await _rename_own(db_session_factory, state, fail_after_apply="ag_internal")

    assert list(_live(state)) == [_OWN], "the rename that landed server-side was undone"
    names = await _names(db_session, "SELECT agent_name FROM routines WHERE tenant_id = :t")
    assert names == [_OWN], "the database rolled back"


async def test_rename_user_agent_when_undoing_then_still_holds_its_locks(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    db_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _tenant_with_routines(db_session, _OWN)
    state = FakeMAState()
    _seed(
        state,
        ma_agent(
            id="ag_internal",
            name="provider-name",
            tenant_id=_TENANT,
            metadata={MA_METADATA_KEY_NAME: _OWN},
        ),
        _seeded_default(),
    )
    free: list[bool] = []
    real = agent_rename._move_back  # pyright: ignore[reportPrivateUsage]
    keys = [
        _reconcile.reconcile_lock_key(_TENANT),
        f"agent_name:{_TENANT}:{_OWN}",
        f"agent_name:{_TENANT}:default",
        f"agent_name:{_TENANT}:provider-name",
        f"agent_name:{_TENANT}:daimon",
        f"agent_name:{_TENANT}:default-seeded-retired-20261121",
    ]

    async def probe(*args: object, **kwargs: object) -> None:
        # The test factory shares one connection, so ask from another one.
        async with db_engine.connect() as other:
            for key in keys:
                got = await other.scalar(
                    text("SELECT pg_try_advisory_xact_lock(hashtextextended(:k, 0))"), {"k": key}
                )
                free.append(bool(got))
        await real(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(agent_rename, "_move_back", probe)

    with pytest.raises(APIStatusError):
        await _rename_own(
            db_session_factory, state, refuse_update="ag_internal", replace_seeded=True
        )

    assert free == [False] * len(keys), "apply, archive and create must wait for the undo"


@pytest.mark.parametrize("dry_run", [True, False], ids=["dry-run", "real"])
async def test_rename_user_agent_when_both_names_have_entries_then_refuses_naming_them(
    dry_run: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _tenant_with_routines(db_session, _OWN)
    for name in (_OWN, "helper"):
        await get_or_create_avatar(db_session, tenant_id=_TENANT, agent_name=name)
    await db_session.execute(
        text("UPDATE tenant_access_policies SET policy = :p WHERE tenant_id = :t").bindparams(
            bindparam("p", type_=JSONB)
        ),
        {"p": {"agent_rules": {_OWN: {}, "helper": {}}}, "t": _TENANT},
    )
    await db_session.commit()
    state = FakeMAState()
    _seed(state, _own_agent())
    requests: list[str] = []

    with pytest.raises(AgentRenameRefused) as raised:
        await _rename_own(
            db_session_factory, state, new="helper", dry_run=dry_run, requests=requests
        )

    assert "agent_avatars.agent_name: 1" in str(raised.value), "the table and count are named"
    assert "rules agent_rules" in str(raised.value), "the policy key is named"
    assert not [r for r in requests if r.startswith("POST")], "nothing was written"
    names = await _names(db_session, "SELECT agent_name FROM routines WHERE tenant_id = :t")
    assert names == [_OWN], "the database is unchanged"


async def _record_tenant(
    db_session: AsyncSession, factory: async_sessionmaker[AsyncSession], *names: str, provider: str
) -> dict[str, str]:
    """The cli tenant with a routine and a policy rule on `daimon-internal`, and one
    record per name that Daimon keeps (its ids by name)."""
    tenant = await make_tenant(db_session, platform="cli", workspace_id="local")
    account = await make_account(db_session, tenant=tenant)
    await make_routine(db_session, tenant=tenant, agent_name=_OWN)
    db_session.add(
        TenantAccessPolicyRecord(tenant_id=tenant.id, policy={"agent_rules": {_OWN: {"x": 1}}})
    )
    await db_session.commit()
    agents = SelfHostedAgents(factory)
    ids: dict[str, str] = {}
    for name in names:
        spec = agent_spec(name).model_copy(update={"model": ModelRef(provider=provider, id="m")})
        created = await agents.create(scope(str(_TENANT), str(account.id)), spec, key=name)
        ids[name] = created.ref.id
    return ids


def _client_for_records(keyed: bool) -> AsyncAnthropic:
    """No Claude agent: a keyed install lists none, a keyless one never reaches Anthropic."""
    if keyed:
        return build_fake_anthropic(make_fake_ma_handler(FakeMAState()))

    def refuse(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"a keyless install reached Anthropic: {request.url.path}")

    client = build_fake_anthropic(refuse)
    client.api_key = ANTHROPIC_UNCONFIGURED_PLACEHOLDER
    return client


@pytest.mark.parametrize("keyed", [False, True], ids=["keyless", "keyed"])
@pytest.mark.parametrize(
    ("provider", "prefix"), [("selfhosted", "sh_agent_"), ("openai", "dm_agent_")]
)
async def test_rename_user_agent_when_daimon_keeps_the_record_then_renames_it_and_its_names(
    keyed: bool,
    provider: str,
    prefix: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    ids = await _record_tenant(db_session, db_session_factory, _OWN, provider=provider)
    assert ids[_OWN].startswith(prefix)

    result = await rename_user_agent(
        _client_for_records(keyed),
        db_session_factory,
        tenant_id=_TENANT,
        old=_OWN,
        new="helper",
        relay_servers=(),
    )

    assert result.plan.agent.id == ids[_OWN]
    row = (
        await db_session.execute(
            text("SELECT id, name, spec->'metadata'->>'daimon_name' FROM selfhosted_agents")
        )
    ).one()
    assert tuple(row) == (ids[_OWN], "helper", "helper"), "the record keeps its id under the name"
    names = await _names(db_session, "SELECT agent_name FROM routines WHERE tenant_id = :t")
    assert names == ["helper"], "what is keyed by the name follows"
    policy = await db_session.scalar(
        text("SELECT policy->'agent_rules' FROM tenant_access_policies WHERE tenant_id = :t"),
        {"t": _TENANT},
    )
    assert policy == {"helper": {"x": 1}}


async def test_rename_waits_for_archive_policy_fence_before_moving_the_record(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    ids = await _record_tenant(db_session, sessions, "a", "b", provider="selfhosted")
    await set_access_policy(
        db_session,
        tenant_id=_TENANT,
        policy=TenantAccessPolicy(
            agent_rules={"a": AgentRule(runs_in=("c1",)), "b": AgentRule(runs_in=("c2",))}
        ),
    )
    await db_session.commit()
    archive_committed = asyncio.Event()
    rename_asked_for_policy = asyncio.Event()
    rename_entered_move = asyncio.Event()
    move = agent_rename.rename_on_provider
    cleanup = agent_lifecycle._forget_archived_agent  # pyright: ignore[reportPrivateUsage]

    async def move_agent(*args: Any, **kwargs: Any) -> None:
        rename_entered_move.set()
        await move(*args, **kwargs)

    def watch_policy_wait(_conn: object, _cursor: object, statement: str, *_args: object) -> None:
        if "pg_try_advisory_xact_lock" in statement:
            rename_asked_for_policy.set()

    async def clean_up_after_archive(session: AsyncSession, **kwargs: Any) -> None:
        async with sessions() as reader:
            archived = await reader.scalar(
                text("SELECT archived_at IS NOT NULL FROM selfhosted_agents WHERE id = :id"),
                {"id": ids["b"]},
            )
        assert archived is True
        archive_committed.set()
        await rename_asked_for_policy.wait()
        assert not rename_entered_move.is_set()
        await cleanup(session, **kwargs)

    monkeypatch.setattr(agent_rename, "rename_on_provider", move_agent)
    monkeypatch.setattr(agent_lifecycle, "_forget_archived_agent", clean_up_after_archive)
    try:
        async with (
            _client_for_records(False) as client,
            hang_limit("rename waiting for the archive policy fence"),
            asyncio.TaskGroup() as tasks,
        ):
            tasks.create_task(
                archive_agent_and_cleanup(
                    client,
                    sessions,
                    tenant_id=_TENANT,
                    name="b",
                    agent=ma_agent(id=ids["b"], name="b", tenant_id=_TENANT),
                    scope=agent_scope(ids["b"], _TENANT),
                )
            )
            await archive_committed.wait()
            event.listen(
                db_committing_engine.sync_engine, "before_cursor_execute", watch_policy_wait
            )
            rename = tasks.create_task(
                rename_user_agent(
                    client, sessions, tenant_id=_TENANT, old="a", new="a2", relay_servers=()
                )
            )
    finally:
        if event.contains(
            db_committing_engine.sync_engine, "before_cursor_execute", watch_policy_wait
        ):
            event.remove(
                db_committing_engine.sync_engine, "before_cursor_execute", watch_policy_wait
            )

    assert rename.result().plan.agent.id == ids["a"]
    assert await _names(
        db_session,
        "SELECT name FROM selfhosted_agents WHERE tenant_id = :t AND archived_at IS NULL",
    ) == ["a2"]
    policy = await load_access_policy(db_session, tenant_id=_TENANT)
    assert policy.agent_rules == {"a2": AgentRule(runs_in=("c1",))}


async def test_rename_undoes_the_provider_move_if_the_policy_write_fails(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _tenant_with_routines(db_session, _OWN)
    state = FakeMAState()
    _seed(state, _own_agent())

    async def fail_policy_write(session: AsyncSession, **_kwargs: Any) -> None:
        assert list(_live(state)) == ["helper"], "the provider move comes before the policy write"
        await session.execute(text("SELECT 1 / 0"))

    monkeypatch.setattr(agent_rename, "rename_policy_keys", fail_policy_write)
    with pytest.raises(DBAPIError, match="division by zero"):
        await _rename_own(db_session_factory, state, new="helper")

    assert list(_live(state)) == [_OWN]
    assert await _names(db_session, "SELECT agent_name FROM routines WHERE tenant_id = :t") == [
        _OWN
    ]


async def test_rename_user_agent_when_a_record_holds_the_new_name_then_refuses(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _record_tenant(db_session, db_session_factory, _OWN, "helper", provider="selfhosted")

    with pytest.raises(AgentRenameRefused, match="its own agent named 'helper'"):
        await rename_user_agent(
            _client_for_records(False),
            db_session_factory,
            tenant_id=_TENANT,
            old=_OWN,
            new="helper",
            relay_servers=(),
        )

    names = await _names(db_session, "SELECT agent_name FROM routines WHERE tenant_id = :t")
    assert names == [_OWN], "nothing moved"


def _relay(*agents: str, workspaces: frozenset[str] | None = None) -> SignedIdentityServer:
    return SignedIdentityServer(
        name="tools",
        url="https://tools.example.com/mcp",
        auth="bearer",
        workspaces=workspaces or frozenset({"cli:local"}),
        agents=agents,
    )


_AGENT_ID = str(derive_agent_uuid(tenant_id=_TENANT, ma_agent_id="ag_internal"))


@pytest.mark.parametrize("dry_run", [True, False], ids=["dry-run", "real"])
@pytest.mark.parametrize("typed", [_OWN, _OWN.upper()], ids=["as stored", "other case"])
@pytest.mark.parametrize(
    ("server", "message"),
    [
        (_relay(_OWN), f"'tools'.*'{_OWN}'.*{_AGENT_ID}"),
        (_relay(_OWN, _AGENT_ID), f"'tools'.*'{_OWN}'"),
        (_relay("internal"), "'tools'.*'internal'"),
    ],
    ids=["old name only", "old name left beside the id", "new name listed for another agent"],
)
async def test_rename_user_agent_when_a_relay_list_would_lock_out_or_let_in_then_refuses(
    dry_run: bool,
    typed: str,
    server: SignedIdentityServer,
    message: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _tenant_with_routines(db_session, _OWN)
    state = FakeMAState()
    _seed(state, _own_agent())
    requests: list[str] = []

    with pytest.raises(AgentRenameRefused, match=message):
        await _rename_own(
            db_session_factory,
            state,
            new="internal",
            old=typed,
            dry_run=dry_run,
            requests=requests,
            relay_servers=(server,),
        )

    assert not [r for r in requests if r.startswith(("POST", "DELETE"))], "no provider write"
    assert set(_live(state)) == {_OWN}, "the agent kept its name"
    names = await _names(db_session, "SELECT agent_name FROM routines WHERE tenant_id = :t")
    assert names == [_OWN], "no database row moved"


@pytest.mark.parametrize(
    "server",
    [
        _relay(_AGENT_ID),
        _relay("someone-else"),
        _relay(_OWN, workspaces=frozenset({"discord:other"})),
    ],
    ids=["listed by id", "list of other agents", "other workspace"],
)
async def test_rename_user_agent_when_no_relay_list_is_affected_then_renames(
    server: SignedIdentityServer,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _tenant_with_routines(db_session, _OWN)
    state = FakeMAState()
    _seed(state, _own_agent())

    await _rename_own(db_session_factory, state, new="internal", relay_servers=(server,))

    assert set(_live(state)) == {"internal"}


async def test_the_plan_says_how_many_server_lists_it_checked(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _tenant_with_routines(db_session, _OWN)
    state = FakeMAState()
    _seed(state, _own_agent())
    servers = (
        _relay(_AGENT_ID),
        _relay("someone-else", workspaces=frozenset({"discord:other"})),
    )

    plan = (
        await _rename_own(
            db_session_factory, state, new="internal", dry_run=True, relay_servers=servers
        )
    ).plan
    none = (await _rename_own(db_session_factory, state, new="internal", dry_run=True)).plan

    assert (plan.relay_lists_checked, plan.relay_servers_configured) == (1, 2)
    assert (none.relay_lists_checked, none.relay_servers_configured) == (0, 0)
