"""The list of workspaces a deployment may set up or bring back."""

from __future__ import annotations

import uuid
from decimal import Decimal

import pytest
from daimon.core._models import Tenant
from daimon.core.config import Settings
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.tenants import get_tenant, set_provision_status
from daimon.core.workspace_admission import AllowedWorkspaces, WorkspaceNotAllowed
from pydantic import ValidationError
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_LISTED = "111111111111111111"
_OTHER = "222222222222222222"
_ONLY_LISTED = AllowedWorkspaces(discord=frozenset({_LISTED}))


def _settings(monkeypatch: pytest.MonkeyPatch, **env: str) -> Settings:
    for key, value in env.items():
        monkeypatch.setenv(f"DAIMON_ALLOWED_WORKSPACES__{key.upper()}", value)
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@localhost/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "test")
    return Settings(_env_file=None)  # pyright: ignore[reportCallIssue]


def test_the_lists_are_not_set_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    allowed = AllowedWorkspaces.of(_settings(monkeypatch))
    assert allowed == AllowedWorkspaces()
    assert allowed.allows("discord", _OTHER)
    assert allowed.allows("slack", "TANY")
    assert allowed.allows("teams", "anything")


def test_a_list_names_its_platform_only(monkeypatch: pytest.MonkeyPatch) -> None:
    allowed = AllowedWorkspaces.of(
        _settings(monkeypatch, discord=f" {_LISTED}, 333 ", slack="T0ABC", teams="")
    )
    assert allowed.allows("discord", _LISTED)
    assert allowed.allows("discord", "333")
    assert not allowed.allows("discord", _OTHER)
    assert allowed.allows("slack", "T0ABC")
    assert not allowed.allows("slack", "T0XYZ")
    # An empty variable is "not set", never "allow nobody".
    assert allowed.allows("teams", "6f2e8c1a-0000-4000-8000-000000000000")
    assert allowed.allows("cli", "local")


def test_a_teams_directory_id_is_compared_in_canonical_form(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    upper = "85E8E0E4-C400-4AEB-9EDB-78DB438DAD1F"
    allowed = AllowedWorkspaces.of(_settings(monkeypatch, teams=upper))
    assert allowed.allows("teams", upper.lower())


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("discord", "my-server"),
        ("discord", "0123456789012345678"),
        ("discord", "0"),
        ("slack", "t0abc"),
        ("teams", "not-a-uuid"),
    ],
)
def test_a_malformed_entry_stops_startup(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    with pytest.raises(ValidationError):
        _settings(monkeypatch, **{name: value})


@pytest.mark.parametrize("name", ["discord", "slack", "teams"])
@pytest.mark.parametrize("value", ["[]", ",", " , ", "[ ]", ",,"])
def test_a_list_with_no_entry_stops_startup(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    with pytest.raises(ValidationError, match="list at least one id, or unset the variable"):
        _settings(monkeypatch, **{name: value})


@pytest.mark.parametrize("value", ["", "   "])
def test_a_blank_variable_is_not_set(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    assert AllowedWorkspaces.of(_settings(monkeypatch, discord=value)) == AllowedWorkspaces()


async def test_a_new_workspace_that_is_not_listed_is_not_provisioned(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    with pytest.raises(WorkspaceNotAllowed):
        await provision_tenant(
            db_session_factory,
            platform="discord",
            workspace_id=_OTHER,
            signup_credit=Decimal("10"),
            allowed=_ONLY_LISTED,
        )
    assert (await db_session.execute(select(func.count()).select_from(Tenant))).scalar_one() == 0


async def test_a_listed_workspace_is_provisioned(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    result = await provision_tenant(
        db_session_factory, platform="discord", workspace_id=_LISTED, allowed=_ONLY_LISTED
    )
    assert result.external_id == _LISTED


async def test_with_no_list_anyone_is_provisioned(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    for allowed in (None, AllowedWorkspaces()):
        await provision_tenant(
            db_session_factory, platform="discord", workspace_id=_OTHER, allowed=allowed
        )


async def test_a_live_workspace_that_is_not_listed_keeps_working(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await provision_tenant(db_session_factory, platform="discord", workspace_id=_OTHER)
    again = await provision_tenant(
        db_session_factory, platform="discord", workspace_id=_OTHER, allowed=_ONLY_LISTED
    )
    assert (
        await set_provision_status(
            db_session_factory, tenant_id=again.tenant_id, clear_archive=True, allowed=_ONLY_LISTED
        )
    ) is False
    row = await get_tenant(db_session, again.tenant_id)
    assert row is not None
    assert row.archived_at is None


async def test_an_archived_workspace_that_is_not_listed_is_not_brought_back(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    first = await provision_tenant(db_session_factory, platform="discord", workspace_id=_OTHER)
    await set_provision_status(db_session_factory, tenant_id=first.tenant_id, archive=True)

    with pytest.raises(WorkspaceNotAllowed):
        await provision_tenant(
            db_session_factory, platform="discord", workspace_id=_OTHER, allowed=_ONLY_LISTED
        )
    with pytest.raises(WorkspaceNotAllowed):
        await set_provision_status(
            db_session_factory, tenant_id=first.tenant_id, clear_archive=True, allowed=_ONLY_LISTED
        )
    db_session.expire_all()
    row = await get_tenant(db_session, first.tenant_id)
    assert row is not None
    assert row.archived_at is not None


async def test_an_archived_workspace_on_the_list_is_brought_back(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    first = await provision_tenant(db_session_factory, platform="discord", workspace_id=_LISTED)
    await set_provision_status(db_session_factory, tenant_id=first.tenant_id, archive=True)

    await provision_tenant(
        db_session_factory, platform="discord", workspace_id=_LISTED, allowed=_ONLY_LISTED
    )
    assert await set_provision_status(
        db_session_factory, tenant_id=first.tenant_id, clear_archive=True, allowed=_ONLY_LISTED
    )
    db_session.expire_all()
    row = await get_tenant(db_session, derive_tenant_uuid(platform="discord", workspace_id=_LISTED))
    assert row is not None
    assert row.archived_at is None


async def test_a_retired_workspace_is_refused_while_unlisted_then_comes_back_once_listed(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The whole life: refused while unlisted, restored once listed, one trial credit only."""
    from daimon.core.stores.tenant_ledger import get_balance
    from sqlalchemy import update

    credit = Decimal("10")
    first = await provision_tenant(
        db_session_factory, platform="discord", workspace_id=_OTHER, signup_credit=credit
    )
    await set_provision_status(db_session_factory, tenant_id=first.tenant_id, archive=True)
    async with db_session_factory.begin() as session:
        await session.execute(
            update(Tenant).where(Tenant.id == first.tenant_id).values(retired_at=func.now())
        )

    unlisted = AllowedWorkspaces(discord=frozenset({_LISTED}))
    with pytest.raises(WorkspaceNotAllowed):
        await provision_tenant(
            db_session_factory,
            platform="discord",
            workspace_id=_OTHER,
            signup_credit=credit,
            allowed=unlisted,
        )
    row = await get_tenant(db_session, first.tenant_id)
    assert row is not None and row.archived_at is not None and row.retired_at is not None
    assert unlisted.refuses_row("discord", _OTHER, row)

    listed = AllowedWorkspaces(discord=frozenset({_OTHER}))
    await provision_tenant(
        db_session_factory,
        platform="discord",
        workspace_id=_OTHER,
        signup_credit=credit,
        allowed=listed,
    )
    assert await set_provision_status(
        db_session_factory, tenant_id=first.tenant_id, clear_archive=True, allowed=listed
    )
    db_session.expire_all()
    row = await get_tenant(db_session, first.tenant_id)
    assert row is not None and (row.archived_at, row.retired_at) == (None, None)
    assert not listed.refuses_row("discord", _OTHER, row)
    assert await get_balance(db_session, tenant_id=first.tenant_id) == credit, "no second credit"


async def test_archiving_works_for_a_workspace_that_is_not_listed(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    live = await provision_tenant(db_session_factory, platform="discord", workspace_id=_OTHER)
    assert await set_provision_status(db_session_factory, tenant_id=live.tenant_id, archive=True)
    db_session.expire_all()
    row = await get_tenant(db_session, live.tenant_id)
    assert row is not None
    assert row.archived_at is not None


@pytest.mark.parametrize(
    ("state", "listed", "keeps"),
    [
        ("archived", False, True),
        ("retired", False, True),
        ("archived", True, False),
        ("retired", True, False),
        ("live", False, False),
        ("live", True, False),
    ],
)
async def test_archiving_keeps_the_clock_of_a_workspace_the_list_refuses(
    db_session_factory: async_sessionmaker[AsyncSession], state: str, listed: bool, keeps: bool
) -> None:
    """One rule: archiving an already archived or retired workspace the list refuses leaves
    `archived_at` and `retired_at` as they were. Everything else archives as before."""

    first = await provision_tenant(db_session_factory, platform="discord", workspace_id=_OTHER)
    if state != "live":
        await set_provision_status(db_session_factory, tenant_id=first.tenant_id, archive=True)
    if state == "retired":
        await _mark_retired(db_session_factory, first.tenant_id)
    async with db_session_factory() as session:
        before = await get_tenant(session, first.tenant_id)
    allowed = AllowedWorkspaces(discord=frozenset({_OTHER if listed else _LISTED}))
    await set_provision_status(
        db_session_factory, tenant_id=first.tenant_id, archive=True, allowed=allowed
    )
    async with db_session_factory() as session:
        after = await get_tenant(session, first.tenant_id)
    assert before is not None and after is not None
    same = (after.archived_at, after.retired_at) == (before.archived_at, before.retired_at)
    assert same is keeps
    assert after.archived_at is not None


def _calls_without_the_list() -> list[str]:
    """Every way into a chat platform's workspace that does not pass the list."""
    import ast
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    missing: list[str] = []
    for path in sorted(root.glob("adapters/*/daimon/**/*.py")):
        for node in ast.walk(ast.parse(path.read_text())):
            if not isinstance(node, ast.Call):
                continue
            name = getattr(node.func, "id", getattr(node.func, "attr", ""))
            keywords = {k.arg: k.value for k in node.keywords}
            provisions = name == "provision_tenant" and not (
                isinstance(keywords.get("platform"), ast.Constant)
                and keywords["platform"].value == "cli"
            )
            clears = name == "set_provision_status" and bool(
                {"clear_archive", "archive"} & keywords.keys()
            )
            installs = name == "TeamInstalls"
            given = keywords.get("allowed")
            none_given = isinstance(given, ast.Constant) and given.value is None
            if (provisions or clears or installs) and (given is None or none_given):
                missing.append(f"{path.relative_to(root)}:{node.lineno} {name}")
    return missing


def test_every_adapter_way_in_passes_the_list() -> None:
    assert _calls_without_the_list() == []


def test_teams_installs_cannot_be_built_without_the_list() -> None:
    import inspect

    from daimon.adapters.teams.installations import TeamInstalls

    allowed = inspect.signature(TeamInstalls).parameters["allowed"]
    assert allowed.default is inspect.Parameter.empty


async def _mark_retired(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID
) -> None:
    """Mark an archived workspace retired, as `daimon tenants retire` does when it finishes."""
    async with sessionmaker.begin() as session:
        await session.execute(
            text("UPDATE tenants SET retired_at = now() WHERE id = :id"), {"id": tenant_id}
        )
