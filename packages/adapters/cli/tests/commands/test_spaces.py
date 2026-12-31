"""`daimon spaces check | apply | export-yaml` on a made-up Discord workspace.

The workspace has two teams. "north" holds every room whose viewers all hold the north role;
"south" is pinned to the south room. Every name, id and repository here is invented.
"""

from __future__ import annotations

import asyncio
import errno
import json
import os
import re
import stat
import subprocess
import sys
import uuid
from collections.abc import Awaitable, Callable, Mapping
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from io import BytesIO, StringIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import click
import httpx
import pytest
import yaml
from click.testing import Result
from daimon.adapters.cli.commands import spaces as spaces_cmd
from daimon.adapters.cli.commands.spaces import (
    SpacesRefused,
    spaces_apply,
    spaces_check,
    spaces_export,
)
from daimon.adapters.cli.main import app
from daimon.adapters.cli.tenant import TenantSelector
from daimon.core import agent_rename, spaces
from daimon.core.access_policy import AgentRule, TenantAccessPolicy, is_discord_snowflake
from daimon.core.agent_lifecycle import (
    AgentDiscardFailedError,
    agent_creation,
    archive_agent_and_cleanup,
)
from daimon.core.agent_names import normalize_agent_name
from daimon.core.audience_facts import RoomFacts
from daimon.core.channel_visibility import DISCORD_READ_HISTORY, DISCORD_VIEW_CHANNEL
from daimon.core.config import Settings
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.defaults.owned import resource_scope
from daimon.core.defaults.sweep import sweep_removed_agents
from daimon.core.errors import UserFacingError
from daimon.core.mux_compat import create_agent
from daimon.core.scope import ChannelScopeRef, DeploymentDefault
from daimon.core.space_access import Access, NoRoom, Place, Room, Standing, resolve_place
from daimon.core.spaces import CARRIED_KEYS, WORKSPACE, Audience, Call, spaces_of
from daimon.core.stores import spaces as space_store
from daimon.core.stores.access_policy import (
    PolicyBase,
    compiled_spaces,
    load_access_policy,
    load_access_policy_and_revision,
    set_access_policy,
)
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.discord_raw_facts import (
    ROLE,
    Channel,
    Member,
    Overwrite,
    RawFacts,
    StoredRawFacts,
    replace_raw_facts,
)
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.spaces import Pin, named_space_id
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn.runtime_manifest import ProviderRuntimeConfigurationError
from daimon.core.turn_hold import RequesterOrg
from daimon.core.who_answers import Answers, Person, Setup, who_answers
from daimon.core.who_answers import Place as AnswerPlace
from daimon.testing.builders import admit_chat, plain_turn_deps
from daimon.testing.factories import (
    make_account,
    make_ledger_entry,
    make_tenant,
    make_tenant_config,
    make_tenant_github_repo,
)
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent, ma_environment
from hypothesis import given
from hypothesis import strategies as st
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    build_fake_anthropic,
    list_response,
    make_archive_agent_handler,
    make_fake_ma_handler,
)
from mux.testing.isolated_sdk import build_async_anthropic
from rich.console import Console
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typer.testing import CliRunner

GUILD = "1300000000000000001"
NORTH_ROLE, SOUTH_ROLE = "1300000000000000021", "1300000000000000022"
OPEN_ROLE = "1300000000000000023"
ALICE, BOB, CAROL = "1300000000000000011", "1300000000000000012", "1300000000000000013"
OPEN_ROOM, NORTH_ROOM, SOUTH_ROOM = (
    "1300000000000000031",
    "1300000000000000032",
    "1300000000000000033",
)
READS = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY
DEFAULT_AGENT = "daimon"

FILE = f"""\
why: Keep each team's things in its own rooms.
approved_by: A test admin
spaces:
  north:
    member_roles: ["{NORTH_ROLE}"]
    repos_read: [example-org/north-tools]
  south:
    member_roles: ["{SOUTH_ROLE}"]
    rooms: ["{SOUTH_ROOM}"]
"""

RECORDS = {"drive": {"folders": [{"shared": False}]}, "meetings": ["101", "102"]}


@dataclass(frozen=True)
class World:
    sessions: async_sessionmaker[AsyncSession]
    tenant: uuid.UUID
    person: uuid.UUID

    @property
    def selector(self) -> TenantSelector:
        return TenantSelector(tenant_id=str(self.tenant))


def _kept_for(role: str) -> tuple[Overwrite, ...]:
    """A room only the holders of `role` view."""
    return (Overwrite(ROLE, GUILD, 0, DISCORD_VIEW_CHANNEL), Overwrite(ROLE, role, READS, 0))


async def _world(
    sessions: async_sessionmaker[AsyncSession],
    rooms: Mapping[str, StoredRoom] | None = None,
    *,
    internal_roles: tuple[str, ...] = (),
    team_rooms: tuple[str, ...] = (),
    north_room: Channel | None = None,
) -> World:
    """The workspace, with the audience hold's room facts `rooms` (none by default)."""
    now = datetime.now(UTC)
    async with sessions.begin() as session:
        row = await make_tenant(session, platform="discord", workspace_id=GUILD)
        tenant, person = row.id, (await make_account(session, tenant=row)).id
        await make_tenant_github_repo(
            session,
            tenant_id=tenant,
            repo_id=7101,
            full_name="example-org/north-tools",
            installation_id=4401,
        )
        if internal_roles:
            await set_access_policy(
                session,
                tenant_id=tenant,
                policy=TenantAccessPolicy(
                    internal_role_ids=internal_roles, team_room_ids=team_rooms
                ),
            )
        generation = await publish_facts(
            session,
            tenant_id=tenant,
            rooms=rooms or {},
            now=now,
            fresh_until=now + timedelta(hours=1),
        )
        await replace_raw_facts(
            session,
            tenant_id=tenant,
            facts=RawFacts(
                guild_id=GUILD,
                owner_id="1300000000000000099",
                roles={GUILD: READS, NORTH_ROLE: 0, SOUTH_ROLE: 0},
                channels=(
                    Channel(OPEN_ROOM, 0, name="open-room"),
                    north_room
                    or Channel(NORTH_ROOM, 0, name="north-room", overwrites=_kept_for(NORTH_ROLE)),
                    Channel(SOUTH_ROOM, 0, name="south-room", overwrites=_kept_for(SOUTH_ROLE)),
                ),
                members=(
                    Member(ALICE, (NORTH_ROLE,)),
                    Member(BOB, (NORTH_ROLE,)),
                    Member(CAROL, (SOUTH_ROLE,)),
                ),
            ),
            generation=generation,
            now=now,
        )
    return World(sessions, tenant, person)


def _file(tmp_path: Path, text: str = FILE, name: str = "spaces.yaml") -> Path:
    path = tmp_path / name
    path.write_text(text)
    return path


async def _checked(w: World, path: Path, *, full: bool = False) -> tuple[str, int]:
    """The check's report and exit code."""
    out = StringIO()
    code = await spaces_check(
        sessions=w.sessions,
        console=Console(file=out, width=400),
        selector=w.selector,
        path=path,
        full=full,
    )
    return out.getvalue(), code


async def _check(w: World, path: Path) -> str:
    return (await _checked(w, path))[0]


async def _invoke_spaces(*args: str, env: Mapping[str, str] | None = None) -> Result:
    runner = CliRunner()
    return await asyncio.to_thread(runner.invoke, app, ["spaces", *args], env=env)


def _spaces_runner(monkeypatch: pytest.MonkeyPatch) -> Callable[..., Awaitable[Result]]:
    async def run(w: World, *args: str) -> Result:
        @asynccontextmanager
        async def runtime(_settings: object, *, role: str = "app"):
            yield SimpleNamespace(
                sessionmaker=w.sessions,
                deployment_default=SimpleNamespace(agent_name=DEFAULT_AGENT),
                anthropic=None,
            )

        monkeypatch.setattr(spaces_cmd, "build_runtime", runtime)
        return await _invoke_spaces(*args, "--tenant", str(w.tenant), env={"COLUMNS": "80"})

    monkeypatch.setattr(
        spaces_cmd,
        "load_settings",
        lambda: SimpleNamespace(cli=SimpleNamespace(local_user="operator")),
    )
    return run


@pytest.fixture
def spaces_cli(monkeypatch: pytest.MonkeyPatch) -> Callable[..., Awaitable[bytes]]:
    invoke = _spaces_runner(monkeypatch)

    async def run(w: World, *args: str) -> bytes:
        result = await invoke(w, *args)
        assert result.exit_code == 0, (result.output, result.exception)
        return result.stdout_bytes

    return run


def _base(report: str) -> str:
    found = re.search(r"--base (\S+)", report)
    assert found, report
    return found.group(1)


def _proposal(report: str) -> str:
    found = re.search(r"Proposed access settings digest: (\w+)", report)
    assert found, report
    return found.group(1)


async def _apply(w: World, path: Path, base: str, *, stage_only: bool) -> str:
    out = StringIO()
    await spaces_apply(
        sessions=w.sessions,
        console=Console(file=out, width=400),
        selector=w.selector,
        path=path,
        base=base,
        stage_only=stage_only,
        why=None,
        approved_by=None,
        os_user="operator",
    )
    return out.getvalue()


async def _revision(w: World) -> int:
    async with w.sessions() as session:
        return (await load_access_policy_and_revision(session, tenant_id=w.tenant))[1].rev


async def _base_of(w: World) -> PolicyBase:
    async with w.sessions() as session:
        return (await load_access_policy_and_revision(session, tenant_id=w.tenant))[1]


async def _switch(w: World, value: str) -> None:
    async with w.sessions.begin() as session:
        await set_feature_value(
            session,
            tenant_id=w.tenant,
            target=FeatureTarget("workspace"),
            key="spaces",
            value=value,
            set_by=None,
            surface="cli",
        )


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("staff", "fits"),
        ("guest", "fits"),
        ("contained", "contained room"),
        ("excluded", "excluded room"),
        ("voice", "unsupported room type"),
        ("stage", "unsupported room type"),
        ("implicit", "no named Space is configured"),
        ("empty", "no human viewers"),
    ],
)
async def test_spaces_check_data_server_fit(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    case: str,
    reason: str,
) -> None:
    overwrites = {
        "contained": (),
        "empty": (Overwrite(ROLE, GUILD, 0, DISCORD_VIEW_CHANNEL),),
    }.get(case, _kept_for(NORTH_ROLE))
    w = await _world(
        schema_sessionmaker,
        internal_roles=(NORTH_ROLE,),
        team_rooms=(OPEN_ROOM,) if case == "guest" else (),
        north_room=Channel(
            NORTH_ROOM,
            {"voice": 2, "stage": 13}.get(case, 0),
            name="north-room",
            overwrites=overwrites,
        ),
    )
    policy = yaml.safe_load(FILE)
    north = policy["spaces"]["north"]
    north["mcp_servers"] = ["reports"]
    if case in ("guest", "contained"):
        north["guest_roles"] = [SOUTH_ROLE]
    if case == "contained":
        north["rooms"] = [NORTH_ROOM]
    elif case == "excluded":
        policy["excluded_rooms"] = [NORTH_ROOM]
    elif case == "implicit":
        policy["spaces"] = {}
    report, status = await _checked(w, _file(tmp_path, yaml.safe_dump(policy)), full=True)
    assert status == 0
    assert f"#north-room ({NORTH_ROOM}) | data server: {reason}" in report, report
    fitting = int(reason == "fits")
    assert f"Data server fit: {fitting} fit, {3 - fitting} do not fit." in report
    if case == "guest":
        assert (
            f"#open-room ({OPEN_ROOM}) | data server: every viewer must be a staff member "
            "of a Space without pinned rooms"
        ) in report


async def test_check_says_what_apply_would_change_and_who_reaches_less_and_changes_nothing(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    w = await _world(schema_sessionmaker)
    report = await _check(w, _file(tmp_path))
    assert (
        'Adds the Space "north": 1 member role, no guest role, no pinned room, so it holds '
        "each other room whose viewers all hold its roles, 1 repository to read." in report
    )
    assert 'Adds the Space "south": 1 member role, no guest role, 1 pinned room.' in report
    assert "The rooms and roles the file names: all found in the Discord server." in report
    assert (
        "Rooms where someone would reach less: 1\n"
        f"- #open-room ({OPEN_ROOM}), for 3 of its 3 viewers: loses the whole workspace.\n"
        in report
    ), "carol, of the south team, views the open room"
    assert (
        f"- #north-room ({NORTH_ROOM}), for 2 of its 2 viewers: gains the Space "
        '"north", example-org/north-tools (7101) to read; loses the whole workspace.' in report
    ), "what a Space opens counts, not only its name"
    assert (
        f'- #south-room ({SOUTH_ROOM}), for 1 of its 1 viewers: gains the Space "south"; '
        f"loses the whole workspace, chat from #open-room ({OPEN_ROOM})." in report
    )
    assert (
        "People in a private place (a direct message, the web app, their own AI app):\n"
        '- 2 would reach more and less: gains the Space "north"; loses the whole workspace. '
        f"Discord ids: {ALICE}, {BOB}." in report
    )
    assert (
        "- People, across the rooms they view and their private place: 3 would reach more "
        "and less, 0 the same as today." in report
    )
    assert "Nothing changes for any room or person until the spaces switch is On here." in report
    assert re.fullmatch(r"0:none:[0-9a-f]{16}", _base(report)), "no row yet: bound to the file"
    assert f"--base {_base(report)} --stage-only --tenant {w.tenant}" in report
    assert await _revision(w) == 0, "check changes nothing"
    async with w.sessions() as session:
        assert (await space_store.space_ids(session, tenant_id=w.tenant)).named == {}


async def test_stage_only_stores_the_spaces_and_changes_nothing_any_place_reaches(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    spaces_cli: Callable[..., Awaitable[bytes]],
) -> None:
    w = await _world(schema_sessionmaker)
    path = _file(tmp_path)
    base = _base(await _check(w, path))
    places = [
        Place(w.tenant, "discord", Room(room), w.person, standing=standing, known=True)
        for room in (OPEN_ROOM, NORTH_ROOM, SOUTH_ROOM)
        for standing in (None, Standing((WORKSPACE,)), Standing(("north",)))
    ] + [
        Place(
            w.tenant,
            "discord",
            NoRoom("direct message"),
            w.person,
            standing=Standing(s),
            known=True,
        )
        for s in ((WORKSPACE,), ("north",), ("north", "south"))
    ]

    async def reach() -> list[Access]:
        async with w.sessions() as session:
            return [await resolve_place(session, p) for p in places]

    before = await reach()
    with pytest.raises(SpacesRefused, match="The spaces switch is Off here.*Nothing was changed"):
        await _apply(w, path, base, stage_only=False)
    with pytest.raises(SpacesRefused, match="changed since you checked"):
        await _apply(w, path, "0:stale", stage_only=True)
    out = await _apply(w, path, base, stage_only=True)
    assert "Stored as access settings revision 1." in out
    assert "Verified the stored access settings and room assignments." in out
    assert "Nothing changes for any room or person until the spaces switch is On" in out
    async with w.sessions() as session:
        policy, _ = await load_access_policy_and_revision(session, tenant_id=w.tenant)
        assert list(policy.spaces) == ["north", "south"]
        assert policy.spaces["north"]["repos_read"] == ["7101"], "resolved from the connection"
        ids = await space_store.space_ids(session, tenant_id=w.tenant)
        assert ids.named == {n: named_space_id(w.tenant, n) for n in ("north", "south")}
        assert ids.pinned == {SOUTH_ROOM: named_space_id(w.tenant, "south")}
    assert await reach() == before, "staged Spaces change nothing a place reaches"
    # Keys and grants in reach are compared with real rows in core's
    # `test_spaces_stored_while_the_switch_is_off_change_nothing_a_place_reaches`.

    await _switch(w, "on")
    after = await reach()
    north = places.index(
        Place(
            w.tenant,
            "discord",
            NoRoom("direct message"),
            w.person,
            standing=Standing(("north",)),
            known=True,
        )
    )
    assert after[north].spaces.named and after[north] != before[north], "On, they count"
    with pytest.raises(SpacesRefused, match="On here, so a stored change takes effect at once"):
        await _apply(w, path, _base(await _check(w, path)), stage_only=True)

    await _switch(w, "off")
    async with w.sessions.begin() as session:
        await space_store.put_named_spaces(
            session, tenant_id=w.tenant, rooms={"retired": (), "north": (), "south": (SOUTH_ROOM,)}
        )
        await session.execute(
            text(
                "INSERT INTO spaces (id, tenant_id, kind, label) "
                "VALUES (:id, :tenant, 'room_set', 'example')"
            ),
            {"id": uuid.uuid4(), "tenant": w.tenant},
        )
        await session.execute(
            text(
                "INSERT INTO space_rooms (tenant_id, channel_id, space_id) "
                "SELECT tenant_id, :room, id FROM spaces "
                "WHERE tenant_id = :tenant AND kind = 'room_set'"
            ),
            {"tenant": w.tenant, "room": OPEN_ROOM},
        )
    checked = await _check(w, path)
    unchanged = (
        await spaces_cli(w, "apply", str(path), "--base", _base(checked), "--stage-only")
    ).decode()
    assert unchanged == (
        "- Nothing changed in the Spaces.\n"
        "Stored as access settings revision 2.\n"
        "Verified the stored access settings and room assignments.\n"
        "Nothing changes for any room or person until the spaces switch is On here.\n"
    )
    async with w.sessions() as session:
        ids = await space_store.space_ids(session, tenant_id=w.tenant)
        assert ids.named["retired"] == named_space_id(w.tenant, "retired"), "keep the retired row"
        assert await space_store.room_pins(session, tenant_id=w.tenant) == {
            OPEN_ROOM: Pin("room_set", "example"),
            SOUTH_ROOM: Pin("space", "south"),
        }, "keep the unrelated room-set pin"


async def test_apply_refuses_a_change_made_since_the_check(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    w = await _world(schema_sessionmaker)
    path = _file(tmp_path)
    base = _base(await _check(w, path))
    async with w.sessions.begin() as session:
        await set_access_policy(
            session, tenant_id=w.tenant, policy=TenantAccessPolicy(excluded_room_ids=(OPEN_ROOM,))
        )
    with pytest.raises(SpacesRefused, match=r"changed since you checked \(now revision 1\)"):
        await _apply(w, path, base, stage_only=True)
    assert await _revision(w) == 1


@pytest.mark.parametrize(
    ("drift", "diagnostic"),
    [
        (
            "revision",
            "the settings changed before verification. Run daimon spaces check again before continuing.",
        ),
        (
            "policy",
            "the saved settings differ from the checked file. Stop and run daimon spaces check again.",
        ),
        (
            "nested-type",
            "the saved settings differ from the checked file. Stop and run daimon spaces check again.",
        ),
        (
            "space-order",
            "the saved settings differ from the checked file. Stop and run daimon spaces check again.",
        ),
        (
            "missing-space",
            "the room assignments do not match. Stop and run daimon spaces check again.",
        ),
        (
            "missing-pin",
            "the room assignments do not match. Stop and run daimon spaces check again.",
        ),
        ("extra-pin", "the room assignments do not match. Stop and run daimon spaces check again."),
        ("wrong-pin", "the room assignments do not match. Stop and run daimon spaces check again."),
        (
            "unreadable-policy",
            "verification could not finish. Check the database and run daimon spaces check again before applying anything else.",
        ),
        (
            "database-error",
            "verification could not finish. Check the database and run daimon spaces check again before applying anything else.",
        ),
    ],
)
async def test_apply_reports_verification_failure_after_commit(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    drift: str,
    diagnostic: str,
) -> None:
    w = await _world(schema_sessionmaker)
    doc = yaml.safe_load(FILE)
    doc["spaces"]["north"]["mcp_servers"] = {"records": {"options": {"shared": False}}}
    path = _file(tmp_path, yaml.safe_dump(doc, sort_keys=False))
    base = _base(await _check(w, path))

    async def unavailable(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
        raise OperationalError(None, None, OSError("test read failure"))

    @asynccontextmanager
    async def write_then_drift():
        async with w.sessions.begin() as write_session:
            yield write_session
        async with w.sessions.begin() as session:
            policy, stored = await load_access_policy_and_revision(session, tenant_id=w.tenant)
            assert stored.rev == 1, "the apply committed before the intervening change"
            match drift:
                case "revision":
                    await set_access_policy(session, tenant_id=w.tenant, policy=policy)
                case "policy" | "nested-type" | "space-order" | "unreadable-policy":
                    key, value = {
                        "policy": (["excluded_room_ids"], [OPEN_ROOM]),
                        "nested-type": (
                            ["spaces", "north", "mcp_servers", "records", "options", "shared"],
                            0,
                        ),
                        "space-order": (["space_order"], ["south", "north"]),
                        "unreadable-policy": (["excluded_room_ids"], "invalid"),
                    }[drift]
                    await session.execute(
                        text(
                            "UPDATE tenant_access_policies "
                            "SET policy = jsonb_set(policy, CAST(:key AS text[]), CAST(:value AS jsonb)) "
                            "WHERE tenant_id = :tenant"
                        ),
                        {"key": key, "value": json.dumps(value), "tenant": w.tenant},
                    )
                case "missing-space":
                    await session.execute(
                        text("DELETE FROM spaces WHERE tenant_id = :tenant AND id = :id"),
                        {"tenant": w.tenant, "id": named_space_id(w.tenant, "north")},
                    )
                case "missing-pin" | "extra-pin" | "wrong-pin":
                    rooms = {
                        "missing-pin": {"north": (), "south": ()},
                        "extra-pin": {"north": (NORTH_ROOM,), "south": (SOUTH_ROOM,)},
                        "wrong-pin": {"north": (SOUTH_ROOM,), "south": ()},
                    }[drift]
                    await space_store.put_named_spaces(session, tenant_id=w.tenant, rooms=rooms)
                case "database-error":
                    monkeypatch.setattr(spaces_cmd, "load_access_policy_and_revision", unavailable)

    class DriftSessions:
        def __call__(self) -> AsyncSession:
            return w.sessions()

        def begin(self):
            return write_then_drift()

    drift_world = World(
        cast("async_sessionmaker[AsyncSession]", DriftSessions()), w.tenant, w.person
    )
    invoke = _spaces_runner(monkeypatch)
    result = await invoke(drift_world, "apply", str(path), "--base", base, "--stage-only")
    async with w.sessions() as session:
        revisions = await session.scalars(
            text("SELECT rev FROM access_policy_revisions WHERE tenant_id = :tenant ORDER BY rev"),
            {"tenant": w.tenant},
        )
        assert list(revisions) == ([1, 2] if drift == "revision" else [1]), "keep the first commit"
    assert result.exit_code == 1, (result.output, result.exception)
    assert result.stdout == f"✗ Stored access settings revision 1, but {diagnostic}\n", (
        result.output,
        result.exception,
    )
    assert result.stderr == "", result.stderr


async def test_a_room_kept_for_an_agent_cannot_be_pinned_to_a_space(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = await _world(schema_sessionmaker)

    async def pins(session: AsyncSession, *, tenant_id: uuid.UUID) -> dict[str, Pin]:
        return {SOUTH_ROOM: Pin("room_set", "helper")}

    monkeypatch.setattr(space_store, "room_pins", pins)
    path = _file(tmp_path)
    report = await _check(w, path)
    refusal = (
        f'#south-room ({SOUTH_ROOM}) is kept for the agent "helper". Unpin the agent, '
        'apply, then pin it again: it will answer there with what the Space "south" gives.'
    )
    assert f"Apply would refuse:\n- {refusal}" in report and "--base" not in report
    async with w.sessions() as session:
        _, base = await load_access_policy_and_revision(session, tenant_id=w.tenant)
    shown = f"{base.rev}:{base.digest[:16]}:{_proposal(report)[:16]}"
    with pytest.raises(SpacesRefused, match=re.escape(refusal)):
        await _apply(w, path, shown, stage_only=True)
    assert await _revision(w) == 0


@pytest.mark.parametrize(
    "attachments",
    [
        pytest.param(["records", "archive"], id="list"),
        pytest.param({"records": RECORDS, "archive": {}}, id="mapping"),
        pytest.param(
            {
                "records": {
                    "v": [
                        None,
                        False,
                        True,
                        0,
                        -1,
                        100000000000000000000,
                        "1e20",
                        "é",
                        "😀",
                        "\u0001",
                        "\\u0000",
                        {},
                        [],
                    ]
                }
            },
            id="stored-json-types",
        ),
        pytest.param({"records": {"a\u0085b": "a\u0085b"}}, id="unicode-line-break"),
        pytest.param({"records": {"project:id:123": True}}, id="literal-key"),
        pytest.param({"records": {"新しいプロジェクトの名前": False}}, id="long-escaped-key"),
    ],
)
async def test_export_reads_back_as_no_change(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    attachments: list[str] | dict[str, object],
    spaces_cli: Callable[..., Awaitable[bytes]],
) -> None:
    w = await _world(schema_sessionmaker)
    doc = yaml.safe_load(FILE)
    doc["spaces"]["north"]["mcp_servers"] = attachments
    path = _file(tmp_path, yaml.safe_dump(doc, sort_keys=False))
    first = await _check(w, path)
    applied = await _apply(w, path, _base(first), stage_only=True)
    redirected = tmp_path / "redirected.yaml"
    redirected.write_bytes(await spaces_cli(w, "export-yaml"))
    output = tmp_path / "exported.yaml"
    await spaces_cli(w, "export-yaml", "-o", str(output))
    assert redirected.read_bytes() == output.read_bytes(), "redirected YAML differs from -o"
    if attachments == {"records": RECORDS, "archive": {}}:
        assert (
            'Space "north" changes the settings for "records" (drive, meetings). '
            "The server decides what these settings open."
        ) in applied
    for exported_file in (redirected, output):
        exported = exported_file.read_text()
        assert "example-org/north-tools" in exported and f"'{SOUTH_ROOM}'" in exported
        actual = yaml.safe_load(exported)["spaces"]["north"]["mcp_servers"]
        assert json.dumps(actual, sort_keys=True) == json.dumps(attachments, sort_keys=True)
        again = (await spaces_cli(w, "check", str(exported_file))).decode()
        assert "- Nothing: the Spaces are as stored." in again
        assert _proposal(again) == _proposal(first)


@pytest.mark.parametrize(
    ("text", "said"),
    [
        ("spaces:\n  north:\n    member_roles: ['1']\n    colour: blue\n", "unknown keys"),
        (
            "spaces:\n  north:\n    member_roles: ['1']\n    repos_read: [example-org/elsewhere]\n",
            "'example-org/elsewhere', which has no numeric GitHub repository id",
        ),
        ("- not a mapping\n", "must be a YAML mapping"),
        (
            "spaces:\n  north:\n    member_roles: ['1']\n  north:\n    member_roles: ['2']\n",
            "names 'north' twice in one place (line 4)",
        ),
        (
            "spaces:\n  north:\n    member_roles: ['1']\nspaces:\n  south:\n"
            "    member_roles: ['2']\n",
            "names 'spaces' twice in one place (line 4)",
        ),
        (
            "spaces:\n  north:\n    member_roles: ['1']\n    member_roles: ['2']\n",
            "names 'member_roles' twice in one place (line 4)",
        ),
        (
            "spaces:\n  north:\n    member_roles: ['1']\n    mcp_servers:\n"
            "      records:\n        drive:\n          folders: []\n          folders: [other]\n",
            "names 'folders' twice in one place (line 8)",
        ),
    ],
)
async def test_a_file_with_a_problem_is_refused_before_anything_is_read_or_written(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path, text: str, said: str
) -> None:
    w = await _world(schema_sessionmaker)
    with pytest.raises(SpacesRefused, match=re.escape(said)):
        await _check(w, _file(tmp_path, text))
    assert await _revision(w) == 0


async def test_apply_is_bound_to_the_policy_the_check_showed(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    w = await _world(schema_sessionmaker)
    path = _file(tmp_path)
    shown = _base(await _check(w, path))
    other = _base(await _check(w, _file(tmp_path, FILE.replace("south:", "east:"), "other.yaml")))
    assert shown != other, "with no stored row, two files still get two tokens"
    path.write_text(FILE.replace("    repos_read: [example-org/north-tools]\n", ""))
    with pytest.raises(SpacesRefused, match="differs from what the check showed"):
        await _apply(w, path, shown, stage_only=True)
    path.write_text(FILE)
    with pytest.raises(SpacesRefused, match="differs from what the check showed"):
        await _apply(w, path, other, stage_only=True)
    assert await _revision(w) == 0
    await _apply(w, path, shown, stage_only=True)
    assert await _revision(w) == 1


@pytest.mark.parametrize(
    ("before", "after", "refusal"),
    [
        pytest.param(
            {"drive": {"folders": [{"shared": False}]}},
            {"drive": {"folders": [{"shared": 0}]}},
            None,
            id="nested-type",
        ),
        pytest.param({}, {"optional": None}, None, id="null-presence"),
        pytest.param(
            {"v": 1},
            {"v": 1.0},
            "The Spaces file has a problem: space 'north' mcp_servers['records'] "
            "must use integers for numbers. Nothing was changed.",
            id="float",
        ),
        pytest.param(
            {"v": 1},
            {"v": "a\u0000b"},
            "The Spaces file has a problem: space 'north' mcp_servers['records'] "
            "must not contain U+0000. Nothing was changed.",
            id="nul",
        ),
    ],
)
async def test_apply_refuses_a_server_settings_edit_after_check(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    before: dict[str, object],
    after: dict[str, object],
    refusal: str | None,
) -> None:
    w = await _world(schema_sessionmaker)
    doc = yaml.safe_load(FILE)
    north = doc["spaces"]["north"]
    north["mcp_servers"] = {"records": before, "archive": {"enabled": False}}
    path = _file(tmp_path, yaml.safe_dump(doc))
    shown = _base(await _check(w, path))
    north["mcp_servers"]["records"] = after
    path.write_text(yaml.safe_dump(doc))
    with pytest.raises(SpacesRefused) as err:
        await _apply(w, path, shown, stage_only=True)
    if refusal is None:
        assert "differs from what the check showed" in str(err.value)
    else:
        assert str(err.value) == refusal
    async with w.sessions() as session:
        assert (await space_store.space_ids(session, tenant_id=w.tenant)).named == {}
        assert await space_store.room_pins(session, tenant_id=w.tenant) == {}
    assert await _revision(w) == 0


async def test_check_reports_nested_setting_keys_without_values_or_attachment_changes(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    spaces_cli: Callable[..., Awaitable[bytes]],
) -> None:
    w = await _world(schema_sessionmaker)
    doc = yaml.safe_load(FILE)
    north = doc["spaces"]["north"]
    north["mcp_servers"] = {"records": RECORDS, "archive": {}}
    path = _file(tmp_path, yaml.safe_dump(doc, sort_keys=False))
    original = await _check(w, path)
    await _apply(w, path, _base(original), stage_only=True)

    north["mcp_servers"] = {
        "archive": {},
        "records": {"meetings": ["101", "102"], "drive": {"folders": [{"shared": False}]}},
    }
    path.write_text(yaml.safe_dump(doc, sort_keys=False))
    reordered = await _check(w, path)
    assert "- Nothing: the Spaces are as stored." in reordered
    assert _proposal(reordered) == _proposal(original)

    north["mcp_servers"]["records"] = {
        "meetings": ["102", "101"],
        "drive": {"folders": [{"shared": 0}]},
    }
    path.write_text(yaml.safe_dump(doc, sort_keys=False))
    changed = await _check(w, path)
    assert [line for line in changed.splitlines() if 'for "records"' in line] == [
        '- Space "north" changes the settings for "records" (drive, meetings). '
        "The server decides what these settings open."
    ]
    assert 'The Space "north", tool servers:' not in changed
    assert "- Changes to the Spaces: 1." in changed
    assert _proposal(changed) != _proposal(original)

    north["mcp_servers"]["records"]["meetings"] = ["101", "102"]
    path.write_text(yaml.safe_dump(doc, sort_keys=False))
    assert _proposal(await _check(w, path)) != _proposal(changed), "list order affects the proposal"

    north["mcp_servers"]["records"].update(
        {"": True, "[bold]": None, "drive, meetings": [], "project:id:123": [False]}
    )
    path.write_text(yaml.safe_dump(doc, sort_keys=False))
    checked = (await spaces_cli(w, "check", str(path), "--full")).decode()
    applied = (
        await spaces_cli(w, "apply", str(path), "--base", _base(checked), "--stage-only")
    ).decode()
    for report in (checked, applied):
        assert [line for line in report.splitlines() if 'for "records"' in line] == [
            '- Space "north" changes the settings for "records" '
            '("", [bold], drive, "drive, meetings", project:id:123). '
            "The server decides what these settings open."
        ]


async def test_check_reports_settings_when_attachments_or_spaces_change(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    w = await _world(schema_sessionmaker)
    doc = yaml.safe_load(FILE)
    north, south = doc["spaces"].values()
    north["mcp_servers"] = {"records": {"old": None}}
    south["mcp_servers"] = {"archive": {"enabled": False}}
    path = _file(tmp_path, yaml.safe_dump(doc))
    await _apply(w, path, _base(await _check(w, path)), stage_only=True)

    north["mcp_servers"] = []
    del doc["spaces"]["south"]
    doc["spaces"]["east"] = {"member_roles": [SOUTH_ROLE], "mcp_servers": {"notes": {"scope": []}}}
    path.write_text(yaml.safe_dump(doc, sort_keys=False))
    report = await _check(w, path)
    assert 'The Space "north", tool servers: removes records.' in report
    assert 'Adds the Space "east":' in report
    assert 'Stops naming the Space "south":' in report
    assert [line for line in report.splitlines() if "changes the settings for" in line] == [
        '- Space "north" changes the settings for "records" (old). '
        "The server decides what these settings open.",
        '- Space "east" changes the settings for "notes" (scope). '
        "The server decides what these settings open.",
        '- Space "south" changes the settings for "archive" (enabled). '
        "The server decides what these settings open.",
    ]


async def test_space_order_is_part_of_what_the_check_showed(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """The first Space's key is used where two hold one for a tool server, so swapping two
    Spaces is a different policy even though it sorts the same."""
    w = await _world(schema_sessionmaker)
    north, south = FILE.split("  south:\n")
    head, north_block = north.split("spaces:\n")
    swapped = f"{head}spaces:\n  south:\n{south}{north_block}"
    first = await _check(w, _file(tmp_path))
    second = await _check(w, _file(tmp_path, swapped))
    assert _proposal(first) != _proposal(second)
    with pytest.raises(SpacesRefused, match="differs from what the check showed"):
        await _apply(w, _file(tmp_path, swapped), _base(first), stage_only=True)


async def test_a_space_whose_contents_change_is_a_change_for_everyone_who_reaches_it(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    w = await _world(schema_sessionmaker)
    async with w.sessions.begin() as session:
        await make_tenant_github_repo(
            session,
            tenant_id=w.tenant,
            repo_id=7102,
            full_name="example-org/north-docs",
            installation_id=4401,
        )
    await _switch(w, "on")
    path = _file(tmp_path)
    out = await _apply(w, path, _base(await _check(w, path)), stage_only=False)
    assert "Verified the stored access settings and room assignments." in out
    assert "Rooms and people reach these Spaces from their next message." in out
    path.write_text(
        FILE.replace(
            "    repos_read: [example-org/north-tools]\n",
            "    repos_read: [example-org/north-tools, 7102]\n"
            "    mcp_servers: [https://wiki.example.test/mcp]\n",
        )
    )
    report = await _check(w, path)
    assert (
        "Rooms where someone would reach more: 1\n"
        f"- #north-room ({NORTH_ROOM}), for 2 of its 2 viewers: gains example-org/north-docs "
        "(7102) to read.\n" in report
    ), "the same people, the same Space, one more repository; no key is claimed"
    assert 'The Space "north", tool servers: adds https://wiki.example.test/mcp.' in report
    assert spaces_cmd.NOT_COMPARED in report
    assert "People in a private place" not in report, "repositories open in rooms only"
    assert (
        "- People, across the rooms they view and their private place: 2 would reach "
        "more, 1 the same as today." in report
    )
    assert "- Rooms: 1 would reach more, 2 the same as today." in report


async def test_a_place_that_cannot_be_decided_is_never_counted_the_same(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = await _world(schema_sessionmaker)

    def undecided(
        snapshot: spaces.SpacesSnapshot, policy: Mapping[str, Any]
    ) -> Callable[[Call], Audience]:
        return lambda call: Audience("unknown", (), (), (), "not decided")

    monkeypatch.setattr(spaces.SpacesSnapshot, "with_policy", undecided)
    report = await _check(w, _file(tmp_path))
    assert "Rooms where someone cannot be decided: 3" in report
    assert (
        f"- #open-room ({OPEN_ROOM}), with no viewers: Daimon cannot decide what they reach."
        in report
    )
    assert (
        f"- 3 cannot be decided: Daimon cannot decide what they reach. Discord ids: {ALICE}"
        in report
    )
    assert "their private place: 3 cannot be decided, 0 the same as today." in report
    assert "- Rooms: 3 cannot be decided, 0 the same as today." in report


async def test_a_pin_dropped_after_staging_shows_in_the_check_and_apply_puts_it_back(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """A change to an agent's pinned rooms can drop a named Space's pin (migration
    0258's trigger) without a new settings revision."""
    w = await _world(schema_sessionmaker)
    path = _file(tmp_path)
    await _apply(w, path, _base(await _check(w, path)), stage_only=True)
    assert "Pinned rooms that differ" not in await _check(w, path)
    async with w.sessions.begin() as session:
        await space_store.put_named_spaces(
            session, tenant_id=w.tenant, rooms={"north": (), "south": ()}
        )
    report = await _check(w, path)
    dropped = (
        f'#south-room ({SOUTH_ROOM}) is not pinned, but the stored Spaces pin it to "south". '
        "Apply pins it again."
    )
    assert f"Pinned rooms that differ from the stored Spaces:\n- {dropped}" in report
    assert "- Nothing: the Spaces are as stored." in report, "the revision did not move"
    out = await _apply(w, path, _base(report), stage_only=True)
    assert f"- Pinned rooms put back as the file says: {dropped}" in out
    async with w.sessions() as session:
        ids = await space_store.space_ids(session, tenant_id=w.tenant)
    assert ids.pinned == {SOUTH_ROOM: named_space_id(w.tenant, "south")}
    assert "Pinned rooms that differ" not in await _check(w, path)


MISSING_ROLE, MISSING_ROOM, MISSING_EXCLUDED = (
    "1300000000000000029",
    "1300000000000000039",
    "1300000000000000038",
)


async def test_rooms_and_roles_the_server_lacks_warn_when_staged_and_refuse_when_live(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    w = await _world(schema_sessionmaker)
    path = _file(
        tmp_path,
        FILE.replace(f'["{NORTH_ROLE}"]', f'["{NORTH_ROLE}", "{MISSING_ROLE}"]')
        .replace(f'["{SOUTH_ROOM}"]', f'["{SOUTH_ROOM}", "{MISSING_ROOM}"]')
        .replace("spaces:\n", f'excluded_rooms: ["{MISSING_EXCLUDED}"]\nspaces:\n', 1),
    )
    missing = [
        f'The Space "north" names role {MISSING_ROLE} in member_roles, which the server lacks.',
        f'The Space "south" pins room {MISSING_ROOM}, which the server lacks.',
        f"excluded_rooms names room {MISSING_EXCLUDED}, which the server lacks.",
    ]
    report = await _check(w, path)
    listed = "\n".join(f"- {m}" for m in missing)
    assert f"Warnings (apply refuses these once the spaces switch is On):\n{listed}" in report
    assert "- The rooms and roles the file names: 3 not found (listed above)." in report
    out = await _apply(w, path, _base(report), stage_only=True)
    assert f"apply refuses them once the switch is On:\n{listed}" in out
    await _switch(w, "on")
    report = await _check(w, path)
    assert "Apply would refuse while the spaces switch is On" in report
    shown = f"1:{(await _base_of(w)).digest[:16]}:{_proposal(report)[:16]}"
    with pytest.raises(SpacesRefused, match=re.escape(missing[0])):
        await _apply(w, path, shown, stage_only=False)
    assert await _revision(w) == 1


async def test_repositories_the_workspace_has_not_connected_are_refused(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    w = await _world(schema_sessionmaker)
    path = _file(
        tmp_path,
        FILE.replace("[example-org/north-tools]", "[example-org/north-tools, 7999]")
        + "resolved_repo_ids:\n  example-org/elsewhere: 7998\n",
    )
    report = await _check(w, path)
    problems = [
        "resolved_repo_ids gives example-org/elsewhere the number 7998, which is not a "
        "repository this workspace has connected.",
        'The Space "north" names repository 7999 in repos_read, which this workspace has not '
        "connected.",
    ]
    assert all(p in report for p in problems) and "--base" not in report
    with pytest.raises(SpacesRefused, match=re.escape(problems[1])):
        await _apply(w, path, f"0:none:{_proposal(report)[:16]}", stage_only=True)
    assert await _revision(w) == 0


async def test_with_no_discord_facts_the_check_says_how_to_get_them(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = await _world(schema_sessionmaker)

    async def none(sessions: object, *, tenant_id: uuid.UUID) -> StoredRawFacts | None:
        return None

    monkeypatch.setattr(spaces_cmd, "read_raw_facts", none)
    path = _file(tmp_path)
    report = await _check(w, path)
    assert (
        "Daimon records these facts only while the spaces switch is at "
        "Report only or On for this workspace. To get them:\n"
        f"1. daimon features set spaces shadow --tenant {w.tenant}\n"
        "2. Wait for the next Discord facts refresh" in report
    )
    assert "The rooms and roles the file names: not checked" in report
    out = await _apply(w, path, _base(report), stage_only=True)
    assert "could not be checked: Daimon holds no fresh Discord facts" in out
    await _switch(w, "on")
    report = await _check(w, path)
    shown = f"1:{(await _base_of(w)).digest[:16]}:{_proposal(report)[:16]}"
    with pytest.raises(SpacesRefused, match="could not be checked"):
        await _apply(w, path, shown, stage_only=False)


async def _pin_agent(w: World, room: str, agent: str) -> None:
    async with w.sessions.begin() as session:
        await set_fields(
            session,
            scope=ChannelScopeRef(tenant_id=w.tenant, channel_id=room),
            tenant_id=w.tenant,
            agent_name=agent,
            mode="agent",
        )


async def test_a_room_pinned_to_a_space_keeps_its_answering_agent(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    w = await _world(schema_sessionmaker)
    path = _file(tmp_path)
    await _apply(w, path, _base(await _check(w, path)), stage_only=True)
    await _switch(w, "on")
    await _pin_agent(w, OPEN_ROOM, "helper")
    await _pin_agent(w, SOUTH_ROOM, "helper")
    notice = (
        f'#south-room ({SOUTH_ROOM}) is pinned to the Space "south"; '
        'the agent "helper" answers there.'
    )
    report, code = await _checked(w, path)
    assert code == 0, report
    assert report.count(notice) == 1
    assert report.count('the agent "helper" answers there') == 1

    await _apply(w, path, _base(report), stage_only=False)
    assert notice in await _check(w, path)
    async with w.sessions() as session:
        assert (await space_store.agent_pins(session, tenant_id=w.tenant))[SOUTH_ROOM] == "helper"


async def test_space_preview_ignores_a_kept_non_agent_channel_config(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    w = await _world(schema_sessionmaker)
    path = _file(tmp_path)
    await _apply(w, path, _base(await _check(w, path)), stage_only=True)
    await _switch(w, "on")
    async with w.sessions.begin() as session:
        await set_fields(
            session,
            scope=ChannelScopeRef(tenant_id=w.tenant, channel_id=SOUTH_ROOM),
            tenant_id=w.tenant,
            agent_name="helper",
            mode="user_active",
        )

    report, code = await _checked(w, path)
    assert code == 0, report
    assert 'the agent "helper" answers there' not in report


@pytest.mark.parametrize("agent", ["former-agent", None])
async def test_staged_space_agent_is_stored_without_changing_answers(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path, agent: str | None
) -> None:
    w = await _world(schema_sessionmaker)
    path = _file(tmp_path, FILE.replace("  south:\n", f"  south:\n    agent: {agent or 'null'}\n"))
    report, code = await _checked(w, path)
    assert code == 0, report
    result = await _apply(w, path, _base(report), stage_only=True)
    assert "Nothing changes for any room or person until the spaces switch is On" in result
    assert (await _stored_spaces(w))["south"]["agent"] == agent
    assert _proposal(await _check(w, path)) == _proposal(report)

    if agent is None:
        assert _proposal(await _check(w, _file(tmp_path, FILE))) == _proposal(report)
    else:
        edited = _file(tmp_path, FILE.replace("  south:\n", "  south:\n    agent: other\n"))
        assert "its agent former-agent becomes other" in await _check(w, edited)


async def test_space_agent_check_refuses_an_unknown_name_and_shows_role_effects(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    from daimon.core.stores.discord_raw_facts import read_raw_facts

    w = await _world(schema_sessionmaker)
    path = _file(tmp_path, FILE.replace("  south:\n", "  south:\n    agent: agent-a\n"))
    await _switch(w, "on")
    raw = await read_raw_facts(w.sessions, tenant_id=w.tenant)
    agent = ma_agent(tenant_id=w.tenant, name="agent-a")
    async with w.sessions() as session:
        unknown = await spaces_cmd._plan(  # pyright: ignore[reportPrivateUsage]
            session, w.tenant, spaces_cmd._read(path), raw, datetime.now(UTC), frozenset()
        )
        known = await spaces_cmd._plan(  # pyright: ignore[reportPrivateUsage]
            session,
            w.tenant,
            spaces_cmd._read(path),
            raw,
            datetime.now(UTC),
            frozenset({"agent-a"}),
            [agent],
        )
    assert any("does not exist" in problem for problem in unknown.problems)
    assert not any("does not exist" in problem for problem in known.problems)
    assert any("agent-a" in line and "roles" in line for line in known.agent_notices)
    assert any(
        "key names: none" in line and "repositories: 0" in line for line in known.agent_notices
    )


async def test_two_spaces_can_store_the_same_answering_agent(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    w = await _world(schema_sessionmaker)
    path = _file(
        tmp_path,
        FILE.replace("  north:\n", "  north:\n    agent: agent-a\n").replace(
            "  south:\n", "  south:\n    agent: agent-a\n"
        ),
    )
    report, code = await _checked(w, path)
    assert code == 0, report
    await _apply(w, path, _base(report), stage_only=True)
    stored = await _stored_spaces(w)
    assert stored["north"]["agent"] == stored["south"]["agent"] == "agent-a"


@pytest.mark.parametrize(
    ("north_name", "south_name"), [("Support", "support"), ("support", "Support")]
)
async def test_apply_stores_one_catalog_spelling_for_two_space_spellings(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    north_name: str,
    south_name: str,
) -> None:
    w = await _world(
        schema_sessionmaker, rooms={OPEN_ROOM: StoredRoom(RoomFacts(contained=False, narrow=False))}
    )
    path = _file(
        tmp_path,
        FILE.replace("  north:\n", f"  north:\n    agent: {north_name}\n").replace(
            "  south:\n", f"  south:\n    agent: {south_name}\n"
        ),
    )
    router = MARouter()
    catalog_agent = ma_agent(id="ag_support", tenant_id=w.tenant, name="support")
    router.add_agent_list(catalog_agent)
    router.add_agent(catalog_agent)
    environment = ma_environment(id="env_1", name="default", tenant_id=w.tenant)
    router.add_environment_list(environment)
    router.add_environment(environment)
    async with build_fake_anthropic(router.dispatch) as client:
        checked = StringIO()
        code = await spaces_check(
            sessions=w.sessions,
            console=Console(file=checked, width=400),
            selector=w.selector,
            path=path,
            anthropic=client,
        )
        assert code == 0, checked.getvalue()
        await spaces_apply(
            sessions=w.sessions,
            console=Console(file=StringIO(), width=400),
            selector=w.selector,
            path=path,
            base=_base(checked.getvalue()),
            stage_only=True,
            why=None,
            approved_by=None,
            os_user="operator",
            anthropic=client,
        )
        async with w.sessions() as session:
            policy = await load_access_policy(session, tenant_id=w.tenant)
            answer = who_answers(
                AnswerPlace("room", "discord", OPEN_ROOM),
                Person(False, frozenset({NORTH_ROLE, SOUTH_ROLE})),
                Setup(spaces=tuple(compiled_spaces(policy).values())),
            )
        assert isinstance(answer, Answers)
        found = await find_agent_by_daimon_tag(client, tenant_id=w.tenant, name=answer.agent_name)
        assert found is not None and found.id == catalog_agent.id
        async with w.sessions.begin() as session:
            tenant = await get_tenant(session, w.tenant)
            assert tenant is not None
            await make_tenant_config(
                session, tenant=tenant, agent_name="room-agent", environment_name="default"
            )
            await make_ledger_entry(session, tenant=tenant, delta_usd=Decimal("10"))
            for key in ("spaces", "audience_hold"):
                await set_feature_value(
                    session,
                    tenant_id=w.tenant,
                    target=FeatureTarget("workspace"),
                    key=key,
                    value="on",
                    set_by=None,
                    surface="cli",
                )
        admitted = await admit_chat(
            plain_turn_deps(
                client,
                w.sessions,
                deployment_default=DeploymentDefault(
                    agent_name="room-agent", environment_name="default"
                ),
                defaults_root=tmp_path,
            ),
            w.tenant,
            platform="discord",
            external_user_id=ALICE,
            channel_id=OPEN_ROOM,
            event_role_ids=(NORTH_ROLE, SOUTH_ROLE),
            requester_org=RequesterOrg.OUTSIDER,
            role=Role.USER,
            now=datetime.now(UTC),
        )
        assert admitted.agent.id == catalog_agent.id
    stored = await _stored_spaces(w)
    assert stored["north"]["agent"] == stored["south"]["agent"] == "support"


async def test_apply_holds_the_agent_name_while_it_reads_and_writes(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """An archive started after the catalog read cannot retire the new Space's agent."""
    w = await _world(schema_sessionmaker)
    path = _file(tmp_path, FILE.replace("  south:\n", "  south:\n    agent: support\n"))
    base = _base(await _check(w, path))
    agent = ma_agent(id="ag_support", tenant_id=w.tenant, name="support")
    listed, release, archive_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
    archive = make_archive_agent_handler(name=agent.name)
    archived = False

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal archived
        if request.method == "GET" and request.url.path == "/v1/agents":
            if not listed.is_set():
                listed.set()
                await release.wait()
            return list_response([] if archived else [agent.model_dump(mode="json")])
        if request.method == "POST" and request.url.path.endswith("/archive"):
            archived = True
            return archive(request)
        raise AssertionError(f"unexpected provider request: {request.method} {request.url.path}")

    async with (
        build_async_anthropic(transport=httpx.MockTransport(handler)) as client,
        hang_limit("the apply/archive name-lock interleaving"),
        asyncio.TaskGroup() as tasks,
    ):

        async def retire() -> str | None:
            try:
                archive_started.set()
                await archive_agent_and_cleanup(
                    client,
                    w.sessions,
                    tenant_id=w.tenant,
                    name=agent.name,
                    agent=agent,
                    scope=resource_scope(tenant_id=str(w.tenant)),
                )
            except UserFacingError as err:
                return str(err)
            return None

        applying = tasks.create_task(
            spaces_apply(
                sessions=w.sessions,
                console=Console(file=StringIO(), width=400),
                selector=w.selector,
                path=path,
                base=base,
                stage_only=True,
                why=None,
                approved_by=None,
                os_user="operator",
                anthropic=client,
            )
        )
        await listed.wait()
        # A second database session cannot take the name lock once the
        # catalog is read. The old pre-lock read makes this assertion fail.
        async with w.sessions.begin() as observer:
            available = await observer.scalar(
                text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": f"agent_name:{w.tenant}:{normalize_agent_name(agent.name)}"},
            )
        assert available is False
        retiring = tasks.create_task(retire())
        await archive_started.wait()
        release.set()
        await applying
        assert "support answers for south" in (await retiring or "")
    assert not archived


@pytest.mark.parametrize(
    ("case", "selected"),
    [("create", "support"), ("rename", "default-seeded-retired-20261121")],
)
async def test_space_apply_keeps_an_agent_selected_before_archive_cleanup(
    case: str,
    selected: str,
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = await _world(schema_sessionmaker)
    scope = resource_scope(tenant_id=str(w.tenant))
    state = FakeMAState()
    created = ma_agent(id="ag_selected", name="support", tenant_id=w.tenant)
    if case == "rename":
        seeded = ma_agent(
            id="ag_seeded", name="default", tenant_id=w.tenant, metadata={"daimon_managed": "true"}
        )
        for agent in (created, seeded):
            state.agents[agent.id] = agent.model_dump(mode="json")
    path = _file(tmp_path, FILE.replace("  south:\n", f"  south:\n    agent: {selected}\n"))
    base = _base(await _check(w, path))
    fake = make_fake_ma_handler(state)
    archived: list[str] = []

    async def serve(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/archive"):
            agent_id = request.url.path.split("/")[-2]
            archived.append(agent_id)
            return httpx.Response(200, json=state.agents.pop(agent_id))
        return fake(request)

    async with build_async_anthropic(transport=httpx.MockTransport(serve)) as client:

        async def apply() -> None:
            await spaces_apply(
                sessions=w.sessions,
                console=Console(file=StringIO(), width=400),
                selector=w.selector,
                path=path,
                base=base,
                stage_only=True,
                why=None,
                approved_by=None,
                os_user="operator",
                anthropic=client,
            )

        if case == "create":

            async def fail_start(_agent_id: str) -> None:
                await apply()
                raise OSError("the backend did not start")

            with pytest.raises(
                AgentDiscardFailedError,
                match=r"^support couldn.t be set up and was kept\. support answers for south\. Give those Spaces another agent first\.$",
            ):
                async with agent_creation(
                    client,
                    w.sessions,
                    tenant_id=w.tenant,
                    name="support",
                    scope=scope,
                    discard_error=lambda: AgentDiscardFailedError("support"),
                    start=fail_start,
                ) as (creation, records):
                    made = await create_agent(
                        client,
                        {
                            "name": "support",
                            "model": "claude-sonnet-4-6",
                            "metadata": created.metadata,
                        },
                        scope=scope,
                        records=records,
                    )
                    made_id = made.id
                    creation.remember(made_id)
            assert state.agents[made_id]["name"] == "support"
        else:
            retire = agent_rename._archive_retired  # pyright: ignore[reportPrivateUsage]

            async def apply_then_retire(*args: Any, **kwargs: Any) -> list[str]:
                await apply()
                return await retire(*args, **kwargs)

            monkeypatch.setattr(agent_rename, "_archive_retired", apply_then_retire)
            result = await agent_rename.rename_user_agent(
                client,
                w.sessions,
                tenant_id=w.tenant,
                old="support",
                new="default",
                replace_seeded=True,
                today=datetime(2026, 11, 21, tzinfo=UTC).date(),
                relay_servers=(),
            )
            assert result.unarchived == ("ag_seeded",)
            assert state.agents["ag_seeded"]["name"] == "default-seeded-retired-20261121"
    assert archived == []
    stored = await _stored_spaces(w)
    assert stored["south"]["agent"] == selected


async def test_defaults_archive_preview_respects_a_saved_space(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    w = await _world(schema_sessionmaker)
    agent = ma_agent(
        id="ag_default", name="support", tenant_id=w.tenant, metadata={"daimon_managed": "true"}
    )
    async with w.sessions.begin() as session:
        await set_access_policy(
            session,
            tenant_id=w.tenant,
            policy=TenantAccessPolicy.model_validate(
                {"spaces": {"clients": {"guest_roles": [NORTH_ROLE], "agent": "support"}}}
            ),
        )

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        return list_response([agent.model_dump(mode="json")])

    async with build_fake_anthropic(respond) as client, w.sessions() as session:
        preview = await sweep_removed_agents(
            client, present_names=set(), tenant_id=w.tenant, dry_run=True, session=session
        )
    assert [(item.action.value, item.error) for item in preview] == [
        (
            "deferred",
            "Kept support. support answers for clients. Give those Spaces another agent first.",
        )
    ]


def test_case_only_space_agent_edit_uses_exact_authorization_rule_key() -> None:
    before = {"outside": spaces.SpaceSpec("outside", guest_roles=("456",), agent="Support")}
    after = {"outside": spaces.SpaceSpec("outside", guest_roles=("456",), agent="support")}
    policy = TenantAccessPolicy(agent_rules={"SUPPORT": AgentRule(runs_in=("room",))})

    effects = spaces_cmd._agent_effects(before, after, policy)  # pyright: ignore[reportPrivateUsage]

    assert not any("will let" in line for line in effects)
    assert not any("only in" in line or "does not admit" in line for line in effects)
    both = TenantAccessPolicy(
        agent_rules={
            "Support": AgentRule(runs_in=("room",)),
            "support": AgentRule(runs_in=None),
        }
    )
    assert not spaces_cmd._agent_effects(before, after, both)  # pyright: ignore[reportPrivateUsage]


async def test_check_shows_why_a_workspace_must_be_prepared_again(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A prepared workspace names its own default agent, and records why it is stale."""
    w = await _world(schema_sessionmaker)
    reason = f"room {SOUTH_ROOM} is pinned to a named Space and to agent other"

    async def status(session: AsyncSession, *, tenant_id: uuid.UUID) -> object:
        return SimpleNamespace(
            prepared_at=datetime.now(UTC), default_agent_name="helper", stale_reason=reason
        )

    monkeypatch.setattr(space_store, "status_of", status)
    await _pin_agent(w, SOUTH_ROOM, "helper")
    report = await _check(w, _file(tmp_path))
    notice = f"Prepare this workspace again before you turn Spaces On: {reason}."
    assert notice in report
    assert 'the agent "helper" answers there.' in report
    await _switch(w, "on")
    assert "Prepare this workspace again" not in await _check(w, _file(tmp_path)), "already On"


async def test_space_order_survives_storage_and_export(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """The stored JSON keeps no key order, and the first Space's key wins: "south" before
    "north" must come back in that order, though both sort and store the other way."""
    w = await _world(schema_sessionmaker)
    file_with_servers = FILE.replace(
        "  north:\n", "  north:\n    mcp_servers: [archive, records]\n"
    )
    north, south = file_with_servers.split("  south:\n")
    head, north_block = north.split("spaces:\n")
    path = _file(tmp_path, f"{head}spaces:\n  south:\n{south}{north_block}")
    first = await _check(w, path)
    await _apply(w, path, _base(first), stage_only=True)
    async with w.sessions() as session:
        policy, _ = await load_access_policy_and_revision(session, tenant_id=w.tenant)
    assert policy.space_order == ("south", "north")
    assert list(spaces_of(policy.model_dump(mode="json"))) == ["south", "north"], "as decided"
    exported = await spaces_export(sessions=w.sessions, selector=w.selector)
    assert exported.index("  south:") < exported.index("  north:")
    again = await _check(w, _file(tmp_path, exported, "exported.yaml"))
    assert "- Nothing: the Spaces are as stored." in again
    assert _proposal(again) == _proposal(first)
    reordered = await _check(
        w, _file(tmp_path, exported.replace("- archive\n    - records", "- records\n    - archive"))
    )
    assert 'The Space "north", tool servers: changes their order.' in reordered
    assert _proposal(reordered) != _proposal(again)


async def test_chat_is_compared_with_the_audience_holds_room_facts(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """With the audience hold On, a room with no room facts reads as kept to itself, so the
    check reads the stored ones, as a turn does: the open room's chat shows elsewhere."""
    w = await _world(
        schema_sessionmaker,
        {
            OPEN_ROOM: StoredRoom(RoomFacts(contained=False, narrow=False)),
            SOUTH_ROOM: StoredRoom(RoomFacts(contained=False, narrow=True)),
        },
    )
    async with w.sessions.begin() as session:
        await set_feature_value(
            session,
            tenant_id=w.tenant,
            target=FeatureTarget("workspace"),
            key="audience_hold",
            value="on",
            set_by=None,
            surface="cli",
        )
    path = _file(
        tmp_path, f'why: x\napproved_by: y\nexcluded_rooms: ["{OPEN_ROOM}"]\nspaces: {{}}\n'
    )
    parse = spaces._parse
    build_policy = spaces._policy
    parses = policies = 0

    def counted_parse(facts: Mapping[str, Any]) -> spaces._Facts | None:
        nonlocal parses
        parses += 1
        return parse(facts)

    def counted_policy(facts: Mapping[str, Any]) -> spaces._Policy | None:
        nonlocal policies
        policies += 1
        return build_policy(facts)

    monkeypatch.setattr(spaces, "_parse", counted_parse)
    monkeypatch.setattr(spaces, "_policy", counted_policy)
    ticks = iter((0, 9, 10, 19, 20))
    monkeypatch.setattr(spaces_cmd, "monotonic", lambda: next(ticks, 20))
    report = await _check(w, path)
    assert parses == 1
    assert policies == 2  # Today's and the proposed policy each prepare one decision.
    assert "Checking room" not in report
    progress = [
        line for line in capsys.readouterr().err.splitlines() if line.startswith("Checking ")
    ]
    assert len(progress) == 2
    assert (
        f"- #north-room ({NORTH_ROOM}), for 2 of its 2 viewers: loses chat from #open-room "
        f"({OPEN_ROOM}).\n" in report
    ), "the open room's chat showed there today"
    assert f"chat from #south-room ({SOUTH_ROOM})" not in report, "narrow: read only inside"

    async def no_status(session: AsyncSession, *, tenant_id: uuid.UUID, now: datetime) -> None:
        return None

    monkeypatch.setattr(spaces_cmd, "read_status", no_status)
    report = await _check(w, path)
    assert "Chat from other rooms is not compared" in report
    assert "- Rooms: 3 cannot be decided, 0 the same as today." in report, "never the same"


async def test_the_everyone_role_is_refused_and_check_exits_3_when_apply_would_refuse(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    w = await _world(schema_sessionmaker)
    report, code = await _checked(w, _file(tmp_path))
    assert code == 0, "a clean plan"
    path = _file(tmp_path, FILE.replace(f'["{SOUTH_ROLE}"]', f'["{GUILD}"]'), "everyone.yaml")
    report, code = await _checked(w, path)
    refusal = (
        f'The Space "south" names the server\'s everyone role ({GUILD}) in member_roles. '
        "Everyone holds it, so the Spaces decision ignores it and it lets nobody in."
    )
    assert code == spaces_cmd.REFUSES == 3
    assert f"Apply would refuse:\n- {refusal}" in report and "--base" not in report
    assert report.index("Summary:") < report.index("Apply would refuse:")
    assert report.index("Apply would refuse:") < report.index("What apply would change:")
    with pytest.raises(SpacesRefused, match=re.escape(refusal)):
        await _apply(w, path, f"0:none:{_proposal(report)[:16]}", stage_only=True)
    await _apply(w, _file(tmp_path), _base(await _check(w, _file(tmp_path))), stage_only=True)
    report, code = await _checked(w, _file(tmp_path))
    assert code == 0 and "- Changes to the Spaces: none, they are as stored." in report


async def test_the_report_shows_a_few_of_each_list_unless_asked_for_all(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    w = await _world(schema_sessionmaker)
    many = "".join(f"  s{i:02}:\n    member_roles: ['{NORTH_ROLE}']\n" for i in range(12))
    path = _file(tmp_path, f"why: x\napproved_by: y\nspaces:\n{many}")
    report, _ = await _checked(w, path)
    assert "- Changes to the Spaces: 12." in report
    assert 'Adds the Space "s09"' in report and 'Adds the Space "s10"' not in report
    assert "- And 2 more. Run the check with --full to see them all." in report
    report, _ = await _checked(w, path, full=True)
    assert 'Adds the Space "s11"' in report and "--full to see them all" not in report


async def test_a_room_put_in_a_room_set_after_the_check_is_refused_under_the_lock(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Apply's plan reads the pins before the rooms are locked; the write reads them again
    under the lock. Needs a test database at migration 0263_named_space_pins_stay."""
    w = await _world(schema_sessionmaker)
    path = _file(
        tmp_path,
        FILE.replace("  north:\n", "  north:\n    mcp_servers: {records: {keep: false}}\n"),
    )
    base = _base(await _check(w, path))
    reads: list[None] = []

    async def pins(session: AsyncSession, *, tenant_id: uuid.UUID) -> dict[str, Pin]:
        reads.append(None)
        return {SOUTH_ROOM: Pin("room_set", "helper")} if len(reads) > 1 else {}

    monkeypatch.setattr(space_store, "room_pins", pins)
    with pytest.raises(SpacesRefused, match="pinned to the agent after the check"):
        await _apply(w, path, base, stage_only=True)
    assert await _base_of(w) == PolicyBase(0, "none"), "the whole policy write rolled back"
    async with w.sessions() as session:
        assert (await space_store.space_ids(session, tenant_id=w.tenant)).named == {}
        assert (
            await session.scalar(
                text("SELECT count(*) FROM cli_principals WHERE tenant_id = :tenant"),
                {"tenant": w.tenant},
            )
            == 0
        )


# ---- Old settings: kept or removed by a file, never added or changed --------------------------
# The release before old settings were carried reads them, and refuses a Space it cannot
# read, which makes the whole policy unreadable: every DM and routine of the workspace then
# refuses. So whatever this release stores after a rollback must be something it reads.
# Both releases cannot run in one suite: its reader and its own export-then-apply are
# copied here from `core/spaces.py` and `commands/spaces.py` as that release had them.

#: The keys of a stored Space the earlier release read; any other refuses the Space.
EARLIER_KEYS = (
    "rooms",
    "member_roles",
    "guest_roles",
    "meetings",
    "drive",
    "integrations",
    "mcp_servers",
    "repos_read",
    "repos_write",
    "agent",
)
#: Integrations from the earlier release's own table that a Space could name; the table
#: also held seven vendor integrations, which these tests do not use.
EARLIER_INTEGRATIONS = frozenset({"site_stats", "spend"})
_DRIVE_KEYS = frozenset({"folders", "personal_access"})


def _list(value: object, where: str) -> list[object]:
    if value is None:
        return []
    if isinstance(value, list | tuple):
        return list(cast("list[object]", value))
    raise ValueError(f"{where} must be a list")


def _text(value: object, where: str) -> str:
    if isinstance(value, bool) or not isinstance(value, str | int):
        raise ValueError(f"{where} holds {value!r}, which is not an id or a name")
    if not (text := str(value).strip()):
        raise ValueError(f"{where} holds an empty entry")
    return text


def _names(value: object, where: str, *, ids: bool = False) -> list[str]:
    out = [_text(entry, where) for entry in _list(value, where)]
    if ids and not all(is_discord_snowflake(x) for x in out):
        raise ValueError(f"{where} holds an id that is not numeric")
    return list(dict.fromkeys(out))


def earlier_release_reads(space: Mapping[str, object]) -> dict[str, Any]:
    """One stored Space as the earlier release read it, written back as it wrote it (every
    key, the old ones empty where unset). Raises `ValueError` where it refused.

    A copy of that release's reader (`spaces._space` at 818187495, read as `spaces_of`
    reads a stored policy). It was checked against the real one, loaded from that commit
    with its integration table: the two agreed, accepting or refusing and on what they
    wrote back, for 20,000 generated Spaces, wrong types and unknown keys among them."""
    if unknown := set(space) - set(EARLIER_KEYS):
        raise ValueError(f"unknown keys: {sorted(unknown)}")
    members = _names(space.get("member_roles"), "member_roles", ids=True)
    guests = [
        g for g in _names(space.get("guest_roles"), "guest_roles", ids=True) if g not in members
    ]
    if not members and not guests:
        raise ValueError("no member_roles or guest_roles")
    drive = {} if (found := space.get("drive")) is None else found
    if not isinstance(drive, Mapping):
        raise ValueError("drive must be a mapping")
    drive = cast("Mapping[str, object]", drive)
    if set(drive) - _DRIVE_KEYS:
        raise ValueError("drive has unknown keys")
    personal = drive.get("personal_access", False)
    if not isinstance(personal, bool):
        raise ValueError("drive.personal_access must be true or false")
    integrations = _names(space.get("integrations"), "integrations")
    if unknown_integrations := set(integrations) - EARLIER_INTEGRATIONS:
        raise ValueError(f"unknown integrations: {sorted(unknown_integrations)}")
    agent = space.get("agent")
    return {
        "rooms": _names(space.get("rooms"), "rooms", ids=True),
        "member_roles": members,
        "guest_roles": guests,
        "meetings": _names(space.get("meetings"), "meetings"),
        "drive": {"folders": _names(drive.get("folders"), "drive.folders"), "personal_access": personal},
        "integrations": integrations,
        "mcp_servers": _names(space.get("mcp_servers"), "mcp_servers"),
        "repos_read": [str(int(r)) if r.isdecimal() else r for r in _names(space.get("repos_read"), "repos_read")],
        "repos_write": [str(int(r)) if r.isdecimal() else r for r in _names(space.get("repos_write"), "repos_write")],
        "agent": None if agent is None else _text(agent, "agent"),
    }  # fmt: skip


def earlier_release_applies(policy: Mapping[str, Any]) -> dict[str, Any]:
    """What the earlier release stored on applying its own export of `policy`: each Space
    read and written back whole."""
    spaces = {n: earlier_release_reads(sp) for n, sp in policy["spaces"].items()}
    return {**policy, "spaces": spaces}


def this_release_applies(policy: Mapping[str, Any]) -> dict[str, Any]:
    """What this release stores on applying its own export of `policy`: `export-yaml`'s
    document, as YAML, made into a policy as `check` and `apply` make it."""
    current = TenantAccessPolicy.model_validate(policy)
    text = yaml.safe_dump(spaces_cmd.export_doc(current, {}), sort_keys=False)
    _, _, made = spaces_cmd.filed_policy(yaml.safe_load(text), current, {})
    return made.model_dump(mode="json")


def _as_stored(policy: Mapping[str, Any]) -> str:
    """The stored Spaces, byte for byte (JSON keeps `true` and `1` apart)."""
    return json.dumps(policy["spaces"], sort_keys=True)


def _saying(policy: Mapping[str, Any]) -> dict[str, dict[str, object]]:
    """Each Space's old settings that hold something."""
    held = {n: {k: sp.get(k) for k in CARRIED_KEYS} for n, sp in policy["spaces"].items()}
    return {n: {k: v for k, v in old.items() if v and v != EMPTY_DRIVE} for n, old in held.items()}


EMPTY_DRIVE = {"folders": [], "personal_access": False}
_SPACE = {
    "rooms": [],
    "guest_roles": [],
    "mcp_servers": ["notes"],
    "repos_read": [],
    "repos_write": [],
    "agent": None,
}
#: Three Spaces: two as the earlier release stored them (one with old settings, one with
#: them all empty) and one as this release stores a Space a file kept no old setting in.
MIXED = {
    "spaces": {
        "alpha": {
            **_SPACE,
            "member_roles": [NORTH_ROLE],
            "meetings": ["m-north", "7"],
            "drive": {"folders": ["f-north"], "personal_access": True},
            "integrations": ["spend", "site_stats"],
        },
        "beta": {
            **_SPACE,
            "rooms": [SOUTH_ROOM],
            "member_roles": [SOUTH_ROLE],
            "meetings": [],
            "drive": EMPTY_DRIVE,
            "integrations": [],
        },
        "gamma": {**_SPACE, "member_roles": [OPEN_ROLE], "repos_read": ["7101"], "agent": "scribe"},
    },
    "excluded_room_ids": [],
}


def test_the_earlier_release_reader_refuses_what_that_release_refused() -> None:
    space = MIXED["spaces"]["alpha"]
    assert earlier_release_reads(space) == space, "it reads a Space it wrote as it is"
    for broken in (
        {**space, "drive": {"folders": [], "personal_access": None}},
        {**space, "drive": {"folders": [], "shared": []}},
        {**space, "integrations": ["crm"]},
        {**space, "meetings": [True]},
        {**space, "mcp_servers": "notes"},
        {**space, "colour": "blue"},
        *({**space, "drive": not_a_mapping} for not_a_mapping in ([], "", 0, False)),
    ):
        with pytest.raises(ValueError):
            earlier_release_reads(broken)
    with pytest.raises(ValueError, match="mcp_servers must be a list"):
        earlier_release_reads({**space, "mcp_servers": {"notes": {"keep": False}}})


def test_every_order_of_up_to_four_applies_by_either_release_keeps_every_old_setting() -> None:
    """Applies by the earlier release and this one, in any order, during a rolling deploy or
    after a rollback: the old settings that hold something never change, the earlier release
    reads every result, and this release's apply stores what it read unchanged. The 30
    orders are the paths of a tree, walked once."""
    said = _saying(MIXED)
    releases = {"earlier": earlier_release_applies, "this": this_release_applies}
    walked = 0
    level: list[dict[str, Any]] = [MIXED]
    for _ in range(4):
        level = [releases[r](stored) for stored in level for r in releases]
        for stored in level:
            assert _saying(stored) == said
            for space in stored["spaces"].values():
                earlier_release_reads(space)
            assert _as_stored(this_release_applies(stored)) == _as_stored(stored)
        walked += len(level)
    assert walked == 30


_names_drawn = st.lists(
    st.text("abcdefgh-7", min_size=1, max_size=5).filter(lambda t: t.strip() == t),
    max_size=3,
    unique=True,
)
_EARLIER_OLD = st.fixed_dictionaries(
    {
        "meetings": _names_drawn,
        "drive": st.fixed_dictionaries({"folders": _names_drawn, "personal_access": st.booleans()}),
        "integrations": st.lists(st.sampled_from(sorted(EARLIER_INTEGRATIONS)), unique=True),
    }
)


@st.composite
def stored_policies(draw: st.DrawFn) -> dict[str, Any]:
    """A stored policy of up to three Spaces, each as the earlier release stored it (every
    old key, empty or not) or as this release stores it after a file removed some or all."""
    stored: dict[str, Any] = {}
    for n, role in enumerate((NORTH_ROLE, SOUTH_ROLE, OPEN_ROLE)[: draw(st.integers(1, 3))]):
        old = draw(_EARLIER_OLD)
        kept = draw(st.sampled_from(("all", "some")))
        if kept == "some":
            old = {k: v for k, v in old.items() if draw(st.booleans())}
        stored[f"space-{n}"] = {**_SPACE, "member_roles": [role], **old}
    if draw(st.booleans()):
        selected = draw(st.sampled_from(tuple(stored)))
        stored[selected]["mcp_servers"] = {
            "notes": {},
            "records": {
                "scope": draw(_names_drawn),
                "options": [draw(st.booleans()), draw(st.integers()), None],
            },
        }
    return {"spaces": stored, "excluded_room_ids": []}


@given(stored=stored_policies())
def test_export_then_apply_stores_every_stored_shape_unchanged(stored: dict[str, Any]) -> None:
    """Export and reapply preserve stored values and types. Lists still read on rollback."""
    again = this_release_applies(stored)
    assert _as_stored(again) == _as_stored(stored)
    for space in again["spaces"].values():
        if isinstance(space["mcp_servers"], list):
            earlier_release_reads(space)


async def _saved(w: World, policy: Mapping[str, Any]) -> None:
    stored = {**policy, "space_order": list(policy["spaces"])}
    async with w.sessions.begin() as session:
        await set_access_policy(
            session, tenant_id=w.tenant, policy=TenantAccessPolicy.model_validate(stored)
        )


async def _stored_spaces(w: World) -> dict[str, dict[str, object]]:
    async with w.sessions() as session:
        policy = (await load_access_policy_and_revision(session, tenant_id=w.tenant))[0]
    return policy.model_dump(mode="json")["spaces"]


async def _exported(w: World) -> dict[str, Any]:
    return yaml.safe_load(await spaces_export(sessions=w.sessions, selector=w.selector))


def _file_of(tmp_path: Path, doc: Mapping[str, object]) -> Path:
    return _file(tmp_path, yaml.safe_dump({"why": "test", "approved_by": "an admin", **doc}))


CONVERSION_INSTRUCTION = (
    "Old settings open nothing. Keep them unchanged, remove them, or place them on a signed "
    "receiver with `daimon spaces convert --server NAME`."
)


async def test_check_and_apply_of_the_export_change_nothing_and_say_old_settings_open_nothing(
    schema_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    w = await _world(schema_sessionmaker)
    await _saved(w, MIXED)
    before = await _stored_spaces(w)
    exported = await _exported(w)
    assert exported["spaces"]["beta"]["drive"] == EMPTY_DRIVE, "an empty one is kept by naming it"
    assert not set(CARRIED_KEYS) & set(exported["spaces"]["gamma"])
    path = _file_of(tmp_path, exported)

    report, code = await _checked(w, path)
    assert code == 0, report
    assert "- Nothing: the Spaces are as stored." in report
    assert (
        f"{CONVERSION_INSTRUCTION} "
        'Kept as stored: "alpha" (meetings, drive, integrations), "beta" (meetings, drive, '
        "integrations)."
    ) in report
    applied = await _apply(w, path, _base(report), stage_only=True)
    assert CONVERSION_INSTRUCTION in applied, applied
    assert json.dumps(await _stored_spaces(w), sort_keys=True) == json.dumps(before, sort_keys=True)


def _alpha(**changes: object) -> Callable[[dict[str, Any]], dict[str, Any]]:
    def change(doc: dict[str, Any]) -> dict[str, Any]:
        doc["spaces"]["alpha"].update(changes)
        return doc

    return change


def _alpha_drive(**changes: object) -> Callable[[dict[str, Any]], dict[str, Any]]:
    def change(doc: dict[str, Any]) -> dict[str, Any]:
        doc["spaces"]["alpha"]["drive"] = {**doc["spaces"]["alpha"]["drive"], **changes}
        return doc

    return change


def _without(key: str) -> Callable[[dict[str, Any]], dict[str, Any]]:
    def change(doc: dict[str, Any]) -> dict[str, Any]:
        del doc["spaces"]["alpha"][key]
        return doc

    return change


def _reordered_drive(doc: dict[str, Any]) -> dict[str, Any]:
    doc["spaces"]["alpha"]["drive"] = dict(reversed(doc["spaces"]["alpha"]["drive"].items()))
    return doc


def _beta_drive_unset(doc: dict[str, Any]) -> dict[str, Any]:
    doc["spaces"]["beta"]["drive"] = {}
    return doc


@pytest.mark.parametrize(
    ("change", "kept"),
    [
        (_without("drive"), {"meetings": ["m-north", "7"], "integrations": ["spend", "site_stats"]}),
        (_reordered_drive, None),
        (_beta_drive_unset, None),
    ],
    ids=["one-removed", "drive-keys-in-another-order", "drive-written-without-its-unset-keys"],
)  # fmt: skip
async def test_a_file_that_keeps_or_removes_old_settings_applies_and_the_earlier_release_reads_it(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    change: Callable[[dict[str, Any]], dict[str, Any]],
    kept: dict[str, object] | None,
) -> None:
    """What a kept old setting stores is the stored value, whatever spelling the file used."""
    w = await _world(schema_sessionmaker)
    await _saved(w, MIXED)
    before = await _stored_spaces(w)
    path = _file_of(tmp_path, change(await _exported(w)))

    report, code = await _checked(w, path)
    assert code == 0, report
    applied = await _apply(w, path, _base(report), stage_only=True)
    assert CONVERSION_INSTRUCTION in report, report
    assert CONVERSION_INSTRUCTION in applied, applied

    stored = await _stored_spaces(w)
    if kept is None:
        assert json.dumps(stored, sort_keys=True) == json.dumps(before, sort_keys=True)
    else:
        assert 'The Space "alpha", old settings: removes drive.' in report
        assert {k: stored["alpha"][k] for k in CARRIED_KEYS if k in stored["alpha"]} == kept
    for space in stored.values():
        earlier_release_reads(space)


@pytest.mark.parametrize(
    ("change", "said"),
    [
        (
            lambda doc: {**doc, "spaces": {**doc["spaces"], "gamma": {**doc["spaces"]["gamma"], "integrations": ["site_stats"]}}},
            'The Space "gamma" adds the old setting integrations.',
        ),
        (_alpha(meetings=["m-north", "7", "m-elsewhere"]), 'The Space "alpha" changes the old setting meetings.'),
        (_alpha(meetings=["m-north", 7]), 'The Space "alpha" changes the old setting meetings.'),
        (_alpha_drive(personal_access=1), 'The Space "alpha" changes the old setting drive.'),
        (_alpha_drive(personal_access=None), 'The Space "alpha" changes the old setting drive.'),
        (_alpha_drive(shared=[]), 'The Space "alpha" changes the old setting drive.'),
        (_alpha_drive(bogus=False), 'The Space "alpha" changes the old setting drive.'),
        (
            lambda doc: {**doc, "spaces": {"alpha-2": doc["spaces"]["alpha"], "beta": doc["spaces"]["beta"]}},
            'The Space "alpha-2" adds the old setting meetings.',
        ),
    ],
    ids=[
        "added",
        "changed",
        "number-for-text",
        "one-for-true",
        "null-for-a-bool",
        "an-extra-empty-key",
        "an-extra-false-key",
        "renamed",
    ],
)  # fmt: skip
async def test_a_file_that_adds_or_changes_an_old_setting_is_refused_by_check_and_apply(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    change: Callable[[dict[str, Any]], dict[str, Any]],
    said: str,
) -> None:
    """Each of these the earlier release would refuse, or read as something else."""
    w = await _world(schema_sessionmaker)
    await _saved(w, MIXED)
    before = await _stored_spaces(w)
    path = _file_of(tmp_path, change(await _exported(w)))
    revision = await _revision(w)

    report, code = await _checked(w, path)
    assert code == spaces_cmd.REFUSES, report
    assert f"- {said} Old settings open nothing: a Spaces file may keep" in report
    assert report.count(CONVERSION_INSTRUCTION) == 1, report
    assert "Kept as stored:" in report, report
    stored = await _base_of(w)
    base = f"{stored.rev}:{stored.digest[:16]}:{_proposal(report)[:16]}"  # check prints none
    with pytest.raises(SpacesRefused, match=re.escape(said)) as refusal:
        await _apply(w, path, base, stage_only=True)
    assert str(refusal.value).count(CONVERSION_INSTRUCTION) == 1, str(refusal.value)
    assert await _revision(w) == revision
    assert await _stored_spaces(w) == before


def _records_declaration() -> dict[str, object]:
    return {
        "name": "records",
        "url": "https://service.example/mcp",
        "issuer": "example",
        "audience": "records",
        "workspaces": [f"discord:{GUILD}"],
        "channel_scoped": False,
        "door": {"tools": [["summary", "read"]]},
    }


def _conversion_settings(
    *servers: Mapping[str, object], public_url: str | None = "https://host.example/mcp"
) -> Settings:
    return Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "cli": {"local_user": "operator"},
            "mcp": {"public_url": public_url},
            "mcp_identity": {"servers": list(servers) or [_records_declaration()]},
        }
    )


def _forbid_conversion_runtime(monkeypatch: pytest.MonkeyPatch) -> None:
    def unexpected_runtime(_settings: Settings) -> None:
        pytest.fail("Conversion must run without a database runtime.")

    monkeypatch.setattr(spaces_cmd, "build_runtime", unexpected_runtime)


@pytest.fixture
def conversion_settings(monkeypatch: pytest.MonkeyPatch) -> Settings:
    settings = _conversion_settings()
    _forbid_conversion_runtime(monkeypatch)
    monkeypatch.setattr(spaces_cmd, "load_settings", lambda: settings)
    return settings


def _conversion_error_is(result: Result, code: int, message: str) -> None:
    assert result.exit_code == code, (result.output, result.exception)
    assert result.stdout_bytes == b"", result.stdout_bytes
    assert result.stderr == message + "\n", result.stderr


@pytest.mark.parametrize(
    ("before", "after", "message"),
    [
        pytest.param([], [], "Missing option", id="missing-server"),
        pytest.param(
            [], ["--server", "records", "--server=records"],
            "Invalid value for --server: Give --server exactly once with the signed receiver's name.",
            id="same-server",
        ),
        pytest.param(
            [], ["--server", "records", "--server", "archive"],
            "Invalid value for --server: Give --server exactly once with the signed receiver's name.",
            id="different-server",
        ),
        pytest.param(
            [], ["--server", " "],
            "Invalid value for --server: Give --server exactly once with the signed receiver's name.",
            id="blank-server",
        ),
        pytest.param(
            [], ["--server", "records", "--dry-run"], "No such option: --dry-run", id="dry-run",
        ),
        pytest.param(
            ["--tenant", "unused"], ["--server", "records"],
            "Conversion reads a file. Leave out --tenant and --guild.", id="group-tenant",
        ),
        pytest.param(
            ["--guild", GUILD], ["--server", "records"],
            "Conversion reads a file. Leave out --tenant and --guild.", id="group-guild",
        ),
        pytest.param(
            [], ["--server", "records", "--tenant", "unused"], "No such option: --tenant",
            id="command-tenant",
        ),
        pytest.param(
            [], ["--server", "records", "--guild", GUILD], "No such option: --guild",
            id="command-guild",
        ),
    ],
)  # fmt: skip
async def test_convert_usage_errors_precede_loading_configuration(
    conversion_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    before: list[str],
    after: list[str],
    message: str,
) -> None:
    source, output = tmp_path / "missing.yaml", tmp_path / "output.yaml"
    if after:

        def invalid_configuration() -> Settings:
            raise ValueError("configuration should never be loaded for invalid usage")

        monkeypatch.setattr(spaces_cmd, "load_settings", invalid_configuration)
    result = await _invoke_spaces(*before, "convert", str(source), *after, "-o", str(output))
    assert result.exit_code == 2, (result.output, result.exception)
    assert result.stdout_bytes == b"", result.stdout_bytes
    # Typer forces rich styling under CI, which splits the option name.
    plain = click.unstyle(result.stderr)
    diagnostic = " ".join(line.strip(" │") for line in plain.splitlines())
    assert message in diagnostic, result.stderr
    assert not list(tmp_path.iterdir()), "usage errors must not create files"


@pytest.mark.parametrize(
    ("case", "message"),
    [
        ('case-sensitive', 'There is no signed receiver named "Records".'),
        ("ordinary-signed", '"records" is an ordinary server. Choose a new signed receiver.'),
        ("ordinary-bearer", '"records" is an ordinary server. Choose a new signed receiver.'),
        ("no-public-url", 'The signed receiver "records" is unavailable for Space conversion. Check its registration.'),
        ("unsuitable-public-url", 'The signed receiver "records" is unavailable for Space conversion. Check its registration.'),
        ("ordinary-upstream", 'The registered address for "records" conflicts with another connection.'),
        ("own-relay", 'The registered address for "records" conflicts with another connection.'),
        ("other-receiver", 'The registered address for "records" conflicts with another connection.'),
    ],
    ids=lambda value: value if " " not in value else "",
)  # fmt: skip
async def test_convert_refuses_ineligible_receivers_before_reading_input(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, case: str, message: str
) -> None:
    records = _records_declaration()
    servers = [records]
    public_url = "https://host.example/mcp"
    server = "records"
    match case:
        case "case-sensitive":
            server = "Records"
        case "ordinary-signed":
            del records["door"]
        case "ordinary-bearer":
            del records["door"], records["issuer"], records["audience"]
            records["auth"] = "bearer"
            records["agents"] = ["reader"]
        case "no-public-url":
            public_url = None
        case "unsuitable-public-url":
            public_url += "?variant=1"
        case "ordinary-upstream":
            servers.append(
                {
                    "name": "archive",
                    "issuer": "example",
                    "audience": "archive",
                    "url": "https://host.example/mcp-identity/records/",
                }
            )
        case "own-relay":
            records["url"] = "https://host.example/mcp-identity/records"
        case "other-receiver":
            servers.append(
                {
                    **records,
                    "name": "archive",
                    "audience": "archive",
                    "url": "https://service.example/mcp/",
                }
            )
    settings = _conversion_settings(*servers, public_url=public_url)
    _forbid_conversion_runtime(monkeypatch)
    monkeypatch.setattr(spaces_cmd, "load_settings", lambda: settings)
    output = tmp_path / "output.yaml"
    result = await _invoke_spaces(
        "convert", str(tmp_path / "missing.yaml"), "--server", server, "-o", str(output)
    )
    _conversion_error_is(result, 3, message + " Nothing was written.")
    assert not list(tmp_path.iterdir()), "registration refusals must not create files"


def _conversion_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _forbid_conversion_runtime(monkeypatch)
    monkeypatch.chdir(tmp_path)
    for name in tuple(os.environ):
        if name.startswith("DAIMON_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://example.invalid/example")
    monkeypatch.setenv("DAIMON_CLI__LOCAL_USER", "operator")
    monkeypatch.setenv("DAIMON_MCP__PUBLIC_URL", "https://host.example/mcp")
    monkeypatch.setenv("DAIMON_MCP_IDENTITY__SERVERS", json.dumps([_records_declaration()]))


@pytest.mark.parametrize("case", ["invalid-settings", "io", "manifest"])
async def test_convert_reports_configuration_failure_before_reading_input(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    _conversion_environment(monkeypatch, tmp_path)
    if case == "invalid-settings":
        monkeypatch.setenv("DAIMON_MCP__PUBLIC_URL", "invalid-address")
    else:

        def unreadable_settings() -> Settings:
            if case == "io":
                raise OSError("private configuration path")
            raise ProviderRuntimeConfigurationError("invalid_manifest")

        monkeypatch.setattr(spaces_cmd, "load_settings", unreadable_settings)
    result = await _invoke_spaces(
        "convert", "missing.yaml", "--server", "records", "-o", "out.yaml"
    )
    _conversion_error_is(
        result, 1, "Cannot load the server settings. Check the configuration. Nothing was written."
    )
    assert not list(tmp_path.iterdir()), "a configuration failure must not create files"


@pytest.mark.parametrize(
    ("content", "code", "message"),
    [
        pytest.param(None, 1, "Cannot read {path}: No such file or directory. Nothing was changed.", id="missing"),
        pytest.param(b"spaces: \xff", 1, "Cannot read {path}: the file is not valid UTF-8. Nothing was changed.", id="encoding"),
        pytest.param(
            b"spaces:\n  north:\n    drive: {{folders: [], folders: []}}\n",
            3,
            "{path} names 'folders' twice in one place (line 3). Keep one and merge what the other said. Nothing was changed.",
            id="duplicate-nested",
        ),
        pytest.param(
            f'spaces:\n  north:\n    member_roles: ["{NORTH_ROLE}"]\n'
            '    drive: {<<: {folders: [a], folders: [b]}}\n'.encode(),
            3,
            "{path} names 'folders' twice in one place (line 4). Keep one and merge what the other said. Nothing was changed.",
            id="duplicate-merge",
        ),
        pytest.param(
            f'spaces:\n  north:\n    member_roles: ["{NORTH_ROLE}"]\n'
            '    drive: {<<: [{shared: false}, {<<: {folders: [a], folders: [b]}}]}\n'.encode(),
            3,
            "{path} names 'folders' twice in one place (line 4). Keep one and merge what the other said. Nothing was changed.",
            id="duplicate-nested-merge-list",
        ),
        pytest.param(
            f'spaces:\n  north:\n    member_roles: ["{NORTH_ROLE}"]\n'
            '    drive: {<<: [&settings {<<: {folders: [a], folders: [b]}}, *settings]}\n'.encode(),
            3,
            "{path} names 'folders' twice in one place (line 4). Keep one and merge what the other said. Nothing was changed.",
            id="duplicate-reused-anchor",
        ),
        pytest.param(
            f'spaces: {{<<: {{1: {{member_roles: ["{NORTH_ROLE}"]}}, true: {{member_roles: ["{SOUTH_ROLE}"]}}}}}}'.encode(),
            3,
            "{path} names True twice in one place (line 1). Keep one and merge what the other said. Nothing was changed.",
            id="duplicate-python-equality",
        ),
        pytest.param(
            f'spaces: {{<<: {{1: {{member_roles: ["{NORTH_ROLE}"]}}}}, true: {{member_roles: ["{SOUTH_ROLE}"]}}}}'.encode(),
            3,
            "{path} names True twice in one place (line 1). Keep one and merge what the other said. Nothing was changed.",
            id="duplicate-python-equality-across-merge",
        ),
        pytest.param(
            f'spaces: {{<<: {{1: {{member_roles: ["{NORTH_ROLE}"]}}}}, "1": {{member_roles: ["{SOUTH_ROLE}"]}}}}'.encode(),
            3,
            "The Spaces file has a problem: space '1' is named twice. Nothing was written.",
            id="number-and-text-space-names",
        ),
        pytest.param(
            f'spaces:\n  north:\n    member_roles: ["{NORTH_ROLE}"]\n'
            '    drive: {<<: {"é": a, "\\u00e9": b}}\n'.encode(),
            3,
            "{path} names 'é' twice in one place (line 4). Keep one and merge what the other said. Nothing was changed.",
            id="duplicate-escaped-unicode",
        ),
        pytest.param(b"spaces: [", 3, "{path} is not valid YAML. Nothing was changed.", id="invalid-yaml"),
        pytest.param(b"[north]", 3, "{path} must be a YAML mapping. Nothing was changed.", id="nonmapping"),
    ],
)  # fmt: skip
async def test_convert_preserves_reader_errors_and_leaves_files_alone(
    conversion_settings: Settings, tmp_path: Path, content: bytes | None, code: int, message: str
) -> None:
    source, output = tmp_path / "source.yaml", tmp_path / "output.yaml"
    if content is not None:
        source.write_bytes(content)
    result = await _invoke_spaces("convert", str(source), "--server", "records", "-o", str(output))
    _conversion_error_is(result, code, message.format(path=source))
    assert set(tmp_path.iterdir()) == ({source} if content is not None else set()), result.output
    if content is not None:
        assert source.read_bytes() == content, "the reader must leave the input intact"


@pytest.mark.parametrize(
    ("kind", "problem"),
    [
        ("unreadable", "Permission denied"),
        ("directory", "Is a directory"),
        ("dangling-symlink", "No such file or directory"),
    ],
)
async def test_convert_source_path_errors_are_read_failures(
    conversion_settings: Settings, tmp_path: Path, kind: str, problem: str
) -> None:
    source, output = tmp_path / "source.yaml", tmp_path / "output.yaml"
    missing = tmp_path / "missing.yaml"
    match kind:
        case "unreadable":
            source.write_bytes(b"spaces: {}\n")
            source.chmod(0)
            if os.access(source, os.R_OK):
                pytest.skip("This process bypasses file permissions")
        case "directory":
            source.mkdir()
        case "dangling-symlink":
            source.symlink_to(missing)
    try:
        result = await _invoke_spaces(
            "convert", str(source), "--server", "records", "-o", str(output)
        )
        _conversion_error_is(result, 1, f"Cannot read {source}: {problem}. Nothing was changed.")
        assert list(tmp_path.iterdir()) == [source], result.output
    finally:
        if kind == "unreadable":
            assert stat.S_IMODE(source.stat().st_mode) == 0, "permissions must be preserved"
            source.chmod(0o600)
    match kind:
        case "unreadable":
            assert source.read_bytes() == b"spaces: {}\n", "the source must stay intact"
        case "directory":
            assert source.is_dir() and not list(source.iterdir()), "the directory must stay empty"
        case "dangling-symlink":
            assert source.readlink() == missing, "the dangling link must survive"


async def test_check_and_apply_report_a_duplicate_inside_a_merge(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = await _world(schema_sessionmaker)
    invoke = _spaces_runner(monkeypatch)
    content = (
        f'spaces:\n  north:\n    member_roles: ["{NORTH_ROLE}"]\n'
        "    drive: {<<: {folders: [a], folders: [b]}}\n"
    )
    source = _file(tmp_path, content)
    for args in [
        ("check",),
        ("apply", "--base", "0:0000000000000000:0000000000000000", "--stage-only"),
    ]:
        result = await invoke(w, *args, str(source))
        assert result.exit_code == 1, (result.output, result.exception)
        assert result.stdout == (
            f"✗ {source} names 'folders' twice in one place (line 4). "
            "Keep one and merge what the other said. Nothing was changed.\n"
        ), result.stdout
        assert result.stderr == "", result.stderr
    assert source.read_text() == content, "the file must stay intact"
    assert await _revision(w) == 0, "neither command may write a policy"


@pytest.mark.parametrize(
    ("extra", "problem"),
    [
        ("    mcp_servers: {archive: {v: 1.5}}\n", "space 'north' mcp_servers['archive'] must use integers for numbers"),
        ("    rooms: [invalid-room]\n", "space 'north' rooms holds 'invalid-room', which is not a numeric id"),
        ("resolved_repo_ids: {example-org/north-tools: invalid-id}\n", "resolved_repo_ids maps 'example-org/north-tools' to 'invalid-id', not a repository id"),
        ("    mcp_servers: [{records: {drive: {folders: [private-sentinel]}}}]\n", "space 'north' mcp_servers holds an entry that is not an id or a name"),
    ],
    ids=["unrelated-block", "room-id", "repo-resolution", "compound-entry"],
)  # fmt: skip
async def test_convert_compiles_the_original_before_moving_settings(
    conversion_settings: Settings, tmp_path: Path, extra: str, problem: str
) -> None:
    source = _file(
        tmp_path,
        f'spaces:\n  north:\n    member_roles: ["{NORTH_ROLE}"]\n    drive: {{v: .inf}}\n' + extra,
    )
    output = tmp_path / "output.yaml"
    result = await _invoke_spaces("convert", str(source), "--server", "records", "-o", str(output))
    _conversion_error_is(
        result, 3, f"The Spaces file has a problem: {problem}. Nothing was written."
    )
    assert list(tmp_path.iterdir()) == [source], result.output


@pytest.mark.parametrize("mode", ["file", "stdout"])
async def test_convert_late_conflict_does_not_publish_earlier_spaces(
    conversion_settings: Settings, tmp_path: Path, mode: str
) -> None:
    content = f"""\
spaces:
  south:
    member_roles: ["{SOUTH_ROLE}"]
    meetings: ["102"]
  north:
    member_roles: ["{NORTH_ROLE}"]
    drive: {{folders: [{{shared: false}}]}}
    mcp_servers:
      records: {{drive: {{folders: [{{shared: 0}}]}}}}
"""
    source = _file(tmp_path, content)
    output = tmp_path / "output.yaml"
    args = ["-o", str(output)] if mode == "file" else []
    result = await _invoke_spaces("convert", str(source), "--server", "records", *args)
    _conversion_error_is(
        result, 3, 'Space "north", server "records": drive differs. Nothing was written.'
    )
    assert list(tmp_path.iterdir()) == [source], result.output
    assert source.read_bytes() == content.encode("utf-8"), "a refusal must leave the input intact"


@pytest.mark.parametrize(
    "value", ["2026-01-01", ".inf", "{1: invalid-key}"], ids=["date", "infinity", "integer-key"]
)
async def test_convert_names_a_late_carried_value_that_is_not_json(
    conversion_settings: Settings, tmp_path: Path, value: str
) -> None:
    source = _file(
        tmp_path,
        f"""\
spaces:
  south:
    member_roles: ["{SOUTH_ROLE}"]
    meetings: ["102"]
  north:
    member_roles: ["{NORTH_ROLE}"]
    drive: {{v: {value}}}
""",
    )
    before = source.read_bytes()
    output = tmp_path / "output.yaml"
    result = await _invoke_spaces("convert", str(source), "--server", "records", "-o", str(output))
    _conversion_error_is(
        result, 3, 'Space "north", server "records": drive is not valid JSON. Nothing was written.'
    )
    assert list(tmp_path.iterdir()) == [source], result.output
    assert source.read_bytes() == before, "a refusal must leave the input intact"


@pytest.mark.parametrize(
    ("value", "problem"),
    [
        ("1.5", "must use integers for numbers"),
        (r'"a\u0000b"', "must not contain U+0000"),
    ],
    ids=["float", "nul"],
)
async def test_convert_validates_the_complete_result_before_rendering_or_publishing(
    conversion_settings: Settings,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    value: str,
    problem: str,
) -> None:
    source = _file(
        tmp_path,
        f'spaces:\n  north:\n    member_roles: ["{NORTH_ROLE}"]\n    drive: {{v: {value}}}\n',
    )
    before = source.read_bytes()
    output = tmp_path / "output.yaml"

    def unexpected_render(*_args: object, **_kwargs: object) -> None:
        pytest.fail("The converted document must pass validation before rendering.")

    with monkeypatch.context() as patch:
        patch.setattr(spaces_cmd.yaml, "safe_dump", unexpected_render)
        result = await _invoke_spaces(
            "convert", str(source), "--server", "records", "-o", str(output)
        )
    _conversion_error_is(
        result,
        3,
        f"The Spaces file has a problem: space 'north' mcp_servers['records'] {problem}. Nothing was written.",
    )
    assert list(tmp_path.iterdir()) == [source], result.output
    assert source.read_bytes() == before, "a refusal must leave the input intact"


@pytest.mark.parametrize(
    "kind", ["file", "unreadable", "same-path", "directory", "symlink", "dangling-symlink"]
)
async def test_convert_never_replaces_an_existing_destination(
    conversion_settings: Settings, tmp_path: Path, kind: str
) -> None:
    source = _file(tmp_path, "spaces: {}\n")
    output = tmp_path / "output.yaml"
    match kind:
        case "file" | "unreadable":
            output.write_bytes(b"keep this file")
            if kind == "unreadable":
                output.chmod(0)
                if os.access(output, os.R_OK):
                    pytest.skip("This process bypasses file permissions")
        case "same-path":
            output = source
        case "directory":
            output.mkdir()
        case "symlink":
            output.symlink_to(source)
        case "dangling-symlink":
            output.symlink_to(tmp_path / "missing.yaml")
    before = set(tmp_path.iterdir())
    result = await _invoke_spaces("convert", str(source), "--server", "records", "-o", str(output))
    _conversion_error_is(
        result, 3, f"{output} already exists. Choose another output file. Nothing was written."
    )
    assert set(tmp_path.iterdir()) == before, "the destination and directory entries must survive"
    assert source.read_bytes() == b"spaces: {}\n", "the source must survive unchanged"
    match kind:
        case "file" | "unreadable":
            if kind == "unreadable":
                assert stat.S_IMODE(output.stat().st_mode) == 0, "permissions must be preserved"
                output.chmod(0o600)
            assert output.read_bytes() == b"keep this file", "the output bytes must survive"
        case "directory":
            assert output.is_dir() and not list(output.iterdir()), "the directory must stay empty"
        case "symlink":
            assert output.readlink() == source, "the existing symlink must survive"
        case "dangling-symlink":
            assert output.readlink() == tmp_path / "missing.yaml", "the dangling link must survive"


@pytest.mark.parametrize("case", ["missing-parent", "write", "link"])
async def test_convert_does_not_leave_output_or_temporary_files_on_publication_failure(
    conversion_settings: Settings, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    source = _file(tmp_path, "spaces: {}\n")
    output = tmp_path / "output.yaml"
    real_fdopen = os.fdopen

    class UnwritableFile:
        def write(self, _data: bytes) -> None:
            raise OSError(errno.ENOSPC, "No space left on device")

    @contextmanager
    def open_unwritable(fd: int, mode: str):
        with real_fdopen(fd, mode):
            yield UnwritableFile()

    def link_unavailable(_temporary: str, _output: Path) -> None:
        raise OSError(errno.EOPNOTSUPP, "Operation not supported")

    with monkeypatch.context() as patch:
        match case:
            case "missing-parent":
                output = tmp_path / "missing-directory" / "output.yaml"
                problem = "No such file or directory"
            case "write":
                patch.setattr(spaces_cmd.os, "fdopen", open_unwritable)
                problem = "No space left on device"
            case "link":
                patch.setattr(spaces_cmd.os, "link", link_unavailable)
                problem = "Operation not supported"
        result = await _invoke_spaces(
            "convert", str(source), "--server", "records", "-o", str(output)
        )
    _conversion_error_is(result, 1, f"Cannot write {output}: {problem}. Nothing was written.")
    assert list(tmp_path.iterdir()) == [source], result.output
    assert source.read_bytes() == b"spaces: {}\n", "a write failure must leave the input intact"


async def test_convert_leaves_a_competing_writers_bytes_in_place(
    conversion_settings: Settings, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _file(tmp_path, "spaces: {}\n")
    output = tmp_path / "output.yaml"
    real_link = os.link

    def competing_link(temporary: str, destination: Path) -> None:
        destination.write_bytes(b"the other writer arrived first\n")
        real_link(temporary, destination)

    with monkeypatch.context() as patch:
        patch.setattr(spaces_cmd.os, "link", competing_link)
        result = await _invoke_spaces(
            "convert", str(source), "--server", "records", "-o", str(output)
        )
    _conversion_error_is(
        result, 3, f"{output} already exists. Choose another output file. Nothing was written."
    )
    assert output.read_bytes() == b"the other writer arrived first\n", "the first writer wins"
    assert set(tmp_path.iterdir()) == {source, output}, result.output


async def test_convert_reports_cleanup_failure_and_keeps_the_completed_file(
    conversion_settings: Settings, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _file(tmp_path, "spaces: {}\n")
    output = tmp_path / "output.yaml"
    real_unlink = os.unlink

    def refuse_unlink(path: str | Path, *, dir_fd: int | None = None) -> None:
        if Path(path).parent == tmp_path:
            raise PermissionError(errno.EACCES, "Permission denied")
        real_unlink(path, dir_fd=dir_fd)

    with monkeypatch.context() as patch:
        patch.setattr(spaces_cmd.os, "unlink", refuse_unlink)
        result = await _invoke_spaces(
            "convert", str(source), "--server", "records", "-o", str(output)
        )
    assert output.read_bytes() == b"spaces: {}\n", "the published file should still be complete"
    (temporary,) = set(tmp_path.iterdir()) - {source, output}
    _conversion_error_is(
        result,
        1,
        f"Wrote {output}. Could not remove the temporary file {temporary}. No policy was changed.",
    )
    assert temporary.read_bytes() == b"spaces: {}\n", (
        "only the temporary name remains to be removed"
    )


@pytest.mark.parametrize("case", ["yaml", "encoding"])
async def test_convert_reports_render_failure_before_writing(
    conversion_settings: Settings, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    source = _file(tmp_path, "spaces: {}\n")
    output = tmp_path / "output.yaml"

    def broken_render(*_args: object, **_kwargs: object) -> str:
        if case == "yaml":
            raise yaml.YAMLError("unprintable value")
        return "\ud800"

    with monkeypatch.context() as patch:
        patch.setattr(spaces_cmd.yaml, "safe_dump", broken_render)
        result = await _invoke_spaces(
            "convert", str(source), "--server", "records", "-o", str(output)
        )
    _conversion_error_is(result, 1, "Cannot write the converted Spaces file. Nothing was written.")
    assert list(tmp_path.iterdir()) == [source], result.output


@pytest.mark.parametrize(
    ("case", "accepted"),
    [("write", b""), ("flush", b"spaces: {}\n"), ("short-then-closed", b"spa"), ("zero", b"")],
)
async def test_convert_reports_a_stdout_device_failure(
    conversion_settings: Settings,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    accepted: bytes,
) -> None:
    source = _file(tmp_path, "spaces: {}\n")

    class BrokenOutput(BytesIO):
        accepted = b""

        def write(self, data: bytes) -> int:
            if case == "write":
                raise OSError(errno.EIO, "Input/output error")
            if case == "short-then-closed":
                if self.tell():
                    raise BrokenPipeError(errno.EPIPE, "Broken pipe")
                return super().write(data[:3])
            if case == "zero":
                return 0
            return super().write(data)

        def flush(self) -> None:
            if case == "flush":
                raise OSError(errno.EIO, "Input/output error")

        def close(self) -> None:
            self.accepted = self.getvalue()
            super().close()

    buffer = BrokenOutput()
    with monkeypatch.context() as patch:
        patch.setattr(spaces_cmd, "sys", SimpleNamespace(stdout=SimpleNamespace(buffer=buffer)))
        result = await _invoke_spaces("convert", str(source), "--server", "records")
        _conversion_error_is(result, 1, "Cannot write the converted Spaces file to stdout.")
        assert buffer.accepted == accepted, "a failed flush can follow accepted bytes"
    assert source.read_bytes() == b"spaces: {}\n", "the source must stay intact"


async def test_convert_keeps_exit_one_at_process_shutdown_after_a_stdout_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _conversion_environment(monkeypatch, tmp_path)
    source = _file(tmp_path, "spaces: {}\n")
    entry_point = """\
from daimon.adapters.cli.commands import spaces
from daimon.adapters.cli.main import main

def unexpected_runtime(*args, **kwargs):
    raise AssertionError("Conversion must run without a database runtime.")

spaces.build_runtime = unexpected_runtime
main()
"""
    read_fd, write_fd = os.pipe()
    os.close(read_fd)
    with os.fdopen(write_fd, "wb") as stream:
        result = await asyncio.to_thread(
            subprocess.run,
            [
                sys.executable,
                "-c",
                entry_point,
                "spaces",
                "convert",
                source.name,
                "--server",
                "records",
            ],
            stdout=stream,
            stderr=subprocess.PIPE,
            check=False,
            timeout=30,
        )
    assert result.returncode == 1, (result.returncode, result.stderr)
    assert result.stderr == b"Cannot write the converted Spaces file to stdout.\n", result.stderr


_NO_OLD = "No old settings were found. No policy was changed."
_ONLY_DEFAULTS = "Removed empty old settings. No server was added. No policy was changed."


@pytest.mark.parametrize(
    ("content", "message", "servers"),
    [
        pytest.param("why: Keep the file\n", _NO_OLD, None, id="absent"),
        pytest.param("spaces: null\n", _NO_OLD, None, id="null"),
        pytest.param("spaces: {}\n", _NO_OLD, None, id="empty"),
        pytest.param("    mcp_servers: [archive]\n", _NO_OLD, ["archive"], id="general"),
        pytest.param("    drive: null\n", _ONLY_DEFAULTS, None, id="null-drive"),
        pytest.param("    meetings: null\n    drive: null\n    integrations: null\n", _ONLY_DEFAULTS, None, id="all-null"),
        pytest.param("    meetings: []\n    drive: {folders: [], personal_access: false}\n    integrations: []\n    mcp_servers: null\n", _ONLY_DEFAULTS, [], id="defaults"),
    ],
)  # fmt: skip
async def test_convert_reports_no_move_when_no_old_setting_has_substance(
    conversion_settings: Settings,
    tmp_path: Path,
    content: str,
    message: str,
    servers: list[str] | None,
) -> None:
    if content.startswith("    "):
        content = f'spaces:\n  north:\n    member_roles: ["{NORTH_ROLE}"]\n' + content
        entry: dict[str, object] = {"member_roles": [NORTH_ROLE]}
        if servers is not None:
            entry["mcp_servers"] = servers
        expected = {"spaces": {"north": entry}}
    else:
        expected = yaml.safe_load(content)
    source = _file(tmp_path, content)
    result = await _invoke_spaces("convert", str(source), "--server", "records")
    assert result.exit_code == 0, (result.output, result.exception)
    assert result.stderr == message + "\n", result.stderr
    assert yaml.safe_load(result.stdout_bytes) == expected, result.stdout


async def test_convert_counts_an_equal_target_value_as_moved_without_adding_a_server(
    conversion_settings: Settings, tmp_path: Path
) -> None:
    source = _file(
        tmp_path,
        f"""\
spaces:
  north:
    member_roles: ["{NORTH_ROLE}"]
    meetings: ["101"]
    mcp_servers:
      records: {{meetings: ["101"]}}
""",
    )
    result = await _invoke_spaces("convert", str(source), "--server", "records")
    assert result.exit_code == 0, (result.output, result.exception)
    assert (
        result.stderr == 'Moved old settings into "records" in 1 Space. No policy was changed.\n'
    ), result.stderr
    assert yaml.safe_load(result.stdout_bytes) == {
        "spaces": {
            "north": {
                "member_roles": [NORTH_ROLE],
                "mcp_servers": {"records": {"meetings": ["101"]}},
            }
        }
    }, result.stdout


@pytest.mark.parametrize("short_writes", [False, True], ids=["full-write", "short-writes"])
async def test_convert_writes_only_yaml_to_stdout_and_reports_attachments_on_stderr(
    conversion_settings: Settings,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    short_writes: bool,
) -> None:
    source = _file(
        tmp_path,
        f'spaces:\n  north:\n    member_roles: ["{NORTH_ROLE}"]\n    meetings: [example]\n',
    )

    class ShortOutput(BytesIO):
        def write(self, data: bytes) -> int:
            return super().write(data[:3])

    with ShortOutput() as buffer, monkeypatch.context() as patch:
        if short_writes:
            patch.setattr(spaces_cmd, "sys", SimpleNamespace(stdout=SimpleNamespace(buffer=buffer)))
        result = await _invoke_spaces("convert", str(source), "--server=records")
        if short_writes:
            assert result.stdout_bytes == b"", result.stdout_bytes
        written = buffer.getvalue() if short_writes else result.stdout_bytes
    assert result.exit_code == 0, (result.output, result.exception)
    assert written == (
        b"spaces:\n  north:\n    member_roles:\n"
        + f"    - '{NORTH_ROLE}'\n".encode()
        + b"    mcp_servers:\n      records:\n        meetings:\n        - example\n"
    ), written
    assert result.stderr == (
        'Moved old settings into "records" in 1 Space. No policy was changed.\n'
        'Added "records" to 1 Space. Review these attachments with `daimon spaces check FILE`.\n'
    ), result.stderr


async def test_convert_mixed_file_preserves_typed_values_and_converts_twice_to_identical_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _conversion_environment(monkeypatch, tmp_path)
    source = _file(
        tmp_path,
        f"""\
why: "Réunion"
approved_by: Example admin
spaces:
  " north ": &north
    member_roles: ["{NORTH_ROLE}"]
    repos_read: &repos [example-org/north-tools]
    repos_write: *repos
    drive:
      <<:
        - &drive {{folders: [{{shared: false}}, ["a\\u0085b", null, 0]], "é": a}}
        - *drive
        - {{folders: [discarded]}}
      <<: {{"e\\u0301": b}}
    mcp_servers:
      archive: {{}}
      records:
        drive: {{folders: [{{shared: false}}, ["a\\u0085b", null, 0]], "é": a, "e\\u0301": b}}
        "a\\u0085b": "a\\u0085b"
  east:
    <<: *north
    mcp_servers: [archive]
  west:
    member_roles: ["{SOUTH_ROLE}"]
    meetings: [example]
    drive: null
  south:
    member_roles: ["{SOUTH_ROLE}"]
    integrations: []
    mcp_servers: [archive]
""",
        name="source.yaml",
    )
    before = source.read_bytes()
    source.chmod(0o644)
    directory = tmp_path / "converted"
    directory.mkdir()
    output = Path("converted/first.yaml")
    result = await _invoke_spaces("convert", source.name, "--server", "records", "-o", str(output))
    assert result.exit_code == 0, (result.output, result.exception)
    assert result.stderr == "", result.stderr
    assert result.stdout == (
        'Wrote converted/first.yaml. Moved old settings into "records" in 3 Spaces. No policy was changed.\n'
        'Added "records" to 2 Spaces. Review these attachments with `daimon spaces check converted/first.yaml`.\n'
    ), result.stdout
    assert stat.S_IMODE(output.stat().st_mode) == 0o600, (
        "publication should keep the temporary file mode"
    )
    assert output.read_bytes().startswith(b"why: "), "converted YAML has no header"
    document = yaml.safe_load(output.read_bytes())
    assert document["why"] == "Réunion", document
    assert document["approved_by"] == "Example admin", document
    assert list(document["spaces"]) == [" north ", "east", "west", "south"], document
    north, east, west, south = document["spaces"].values()
    block = {"folders": [{"shared": False}, ["a\u0085b", None, 0]], "é": "a", "e\u0301": "b"}
    assert list(north["mcp_servers"]) == ["archive", "records"], north
    assert north["mcp_servers"] == {
        "archive": {},
        "records": {"drive": block, "a\u0085b": "a\u0085b"},
    }, north
    assert north["mcp_servers"]["records"]["drive"]["folders"][0]["shared"] is False, north
    assert type(north["mcp_servers"]["records"]["drive"]["folders"][1][2]) is int, north
    assert north["repos_read"] == ["example-org/north-tools"], north
    assert north["repos_read"] is north["repos_write"], "shared lists survive the YAML round trip"
    assert east["repos_read"] == ["example-org/north-tools"], east
    assert east["mcp_servers"] == {"archive": {}, "records": {"drive": block}}, east
    assert west["mcp_servers"] == {"records": {"meetings": ["example"], "drive": None}}, west
    assert south["mcp_servers"] == ["archive"], south
    assert all(not set(CARRIED_KEYS) & space.keys() for space in (north, east, west, south)), (
        document
    )

    second = Path("converted/second.yaml")
    result = await _invoke_spaces("convert", str(output), "--server", "records", "-o", str(second))
    assert result.exit_code == 0, (result.output, result.exception)
    assert (
        result.stdout
        == "Wrote converted/second.yaml. No old settings were found. No policy was changed.\n"
    ), result.stdout
    assert result.stderr == "", result.stderr
    assert second.read_bytes() == output.read_bytes(), (
        "successive conversions must be byte-identical"
    )
    assert source.read_bytes() == before, "conversion must leave the original file alone"
    assert set(directory.iterdir()) == {tmp_path / output, tmp_path / second}, (
        "no temporary file remains"
    )


@pytest.mark.parametrize("mode", ["file", "stdout"])
async def test_convert_refuses_if_rendered_yaml_cannot_be_read_back(
    conversion_settings: Settings, tmp_path: Path, mode: str
) -> None:
    key = "🌎" * 110
    content = (
        f'spaces:\n  north:\n    member_roles: ["{NORTH_ROLE}"]\n'
        f'    drive:\n      ? "{key}"\n      : value\n'
    )
    source = _file(tmp_path, content)
    output_args = ["-o", str(tmp_path / "output.yaml")] if mode == "file" else []
    result = await _invoke_spaces("convert", str(source), "--server", "records", *output_args)
    _conversion_error_is(
        result,
        3,
        "The Spaces file has a problem: the converted YAML could not be read back. Nothing was written.",
    )
    assert list(tmp_path.iterdir()) == [source], result.output
    assert source.read_text() == content, "a refusal must leave the input intact"
