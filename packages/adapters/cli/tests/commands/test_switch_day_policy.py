"""Read back the committed policy and place calls after converting its file."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.call_place import CallPlace
from daimon.core.place_decision import Off, Operation, Placed, decide_operation
from daimon.core.stores.access_policy import load_access_policy_and_revision
from daimon.core.stores.spaces import named_space_id, put_named_spaces, space_ids
from daimon.testing.access_policy import seed_access_policy
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_spaces import (
    ALICE as NORTH_MEMBER,
)
from .test_spaces import (
    CAROL as SOUTH_MEMBER,
)
from .test_spaces import (
    NORTH_ROLE,
    NORTH_ROOM,
    OPEN_ROOM,
    SOUTH_ROLE,
    SOUTH_ROOM,
    _base,
    _base_of,
    _switch,
    _world,
)
from .test_spaces import (
    spaces_cli as spaces_cli,
)
from .test_switch_day_convert import (
    _assert_no_carried,
    _export_convert_check,
    _policy_revisions,
    _stage_converted,
)


async def test_switch_day_preserves_the_rest_of_the_policy_and_the_effective_spaces(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    spaces_cli: Callable[..., Awaitable[bytes]],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    w = await _world(schema_sessionmaker)
    policy = TenantAccessPolicy.model_validate(
        {
            "space_order": ["south", "north"],
            "excluded_room_ids": [OPEN_ROOM],
            "invoker_user_ids": [NORTH_MEMBER],
            "invoker_admin_bypass": False,
            "spaces": {
                "south": {
                    "member_roles": [SOUTH_ROLE],
                    "rooms": [SOUTH_ROOM],
                    "mcp_servers": ["archive"],
                    "meetings": [],
                    "drive": {},
                    "integrations": [],
                },
                "north": {
                    "member_roles": [NORTH_ROLE],
                    "rooms": [NORTH_ROOM],
                    "repos_read": ["7101"],
                    "agent": "scribe",
                    "mcp_servers": {
                        "archive": {"retention": {"folders": ["other"]}},
                        "records": {"scope": "north"},
                    },
                    "meetings": ["101"],
                    "drive": {"folders": ["f1"], "personal_access": False},
                    "integrations": [],
                },
            },
        }
    )
    async with w.sessions.begin() as session:
        rev = await seed_access_policy(
            session,
            tenant_id=w.tenant,
            policy=policy,
            why="Previous settings",
            approved_by="First admin",
        )
        assert rev == 1, rev
        await put_named_spaces(
            session, tenant_id=w.tenant, rooms={"south": (SOUTH_ROOM,), "north": (NORTH_ROOM,)}
        )
    async with w.sessions() as session:
        original_ids = await space_ids(session, tenant_id=w.tenant)
    starting_base = await _base_of(w)

    output, _, report = await _export_convert_check(spaces_cli, w, monkeypatch, tmp_path)
    assert _base(report).startswith("1:"), report
    assert await _base_of(w) == starting_base, "conversion and check leave the policy untouched"
    applied = await _stage_converted(
        spaces_cli, w, output, report, "--why", "Move the settings", "--approved-by", "Second admin"
    )
    assert "Stored as access settings revision 2." in applied, applied

    records = {
        "scope": "north",
        "meetings": ["101"],
        "drive": {"folders": ["f1"], "personal_access": False},
        "integrations": [],
    }
    archive = {"retention": {"folders": ["other"]}}
    async with w.sessions() as session:
        stored, base = await load_access_policy_and_revision(session, tenant_id=w.tenant)
        ids = await space_ids(session, tenant_id=w.tenant)
        raw = (
            await session.execute(
                text("SELECT policy FROM tenant_access_policies WHERE tenant_id = :t"),
                {"t": w.tenant},
            )
        ).scalar_one()
    assert base.rev == 2, base
    first, second = await _policy_revisions(w)
    assert tuple(first[:4]) == (1, None, "Previous settings", "First admin"), first
    assert tuple(second[:4]) == (2, 1, "Move the settings", "Second admin"), second
    assert second.written_by_account_id is not None, second
    assert stored.space_order == ("south", "north"), stored.space_order
    assert stored.excluded_room_ids == policy.excluded_room_ids, stored.excluded_room_ids
    assert stored.invoker_user_ids == policy.invoker_user_ids, stored.invoker_user_ids
    assert stored.invoker_admin_bypass is False, stored.invoker_admin_bypass
    south_id, north_id = named_space_id(w.tenant, "south"), named_space_id(w.tenant, "north")
    assert ids.named == original_ids.named == {"south": south_id, "north": north_id}, ids
    assert ids.pinned == original_ids.pinned == {SOUTH_ROOM: south_id, NORTH_ROOM: north_id}, ids
    assert raw["spaces"] == stored.spaces, raw["spaces"]
    north, south = raw["spaces"]["north"], raw["spaces"]["south"]
    assert north["member_roles"] == [NORTH_ROLE] and north["rooms"] == [NORTH_ROOM], north
    assert south["member_roles"] == [SOUTH_ROLE] and south["rooms"] == [SOUTH_ROOM], south
    assert north["agent"] == "scribe" and north["repos_read"] == ["7101"], north
    assert north["mcp_servers"] == {"archive": archive, "records": records}, north
    assert south["mcp_servers"] == ["archive"], south
    _assert_no_carried(raw["spaces"])

    exported = yaml.safe_load(await spaces_cli(w, "export-yaml"))
    assert list(exported["spaces"]) == ["south", "north"], exported
    assert exported["resolved_repo_ids"] == {"example-org/north-tools": 7101}, exported

    north_caller = CallPlace(
        w.tenant, "turn", "discord", "channel", w.person, NORTH_MEMBER, NORTH_ROOM, attended=True
    )
    south_caller = CallPlace(
        w.tenant, "turn", "discord", "channel", w.person, SOUTH_MEMBER, SOUTH_ROOM, attended=True
    )
    records_read = Operation(
        "reader", "records", "https://host.example/mcp-identity/records", "summary"
    )
    archive_read = Operation(
        "reader", "archive", "https://host.example/mcp-identity/archive", "summary"
    )
    off = await decide_operation(
        w.sessions, north_caller, records_read, clock=lambda: datetime.now(UTC)
    )
    assert isinstance(off, Off), off
    await _switch(w, "on")
    for caller, operation, name, block in (
        (north_caller, records_read, "north", records),
        (north_caller, archive_read, "north", archive),
        (south_caller, records_read, "south", None),
    ):
        placed = await decide_operation(
            w.sessions, caller, operation, clock=lambda: datetime.now(UTC)
        )
        assert isinstance(placed, Placed), placed
        assert placed.release.policy_rev == 2, placed.release
        (opened,) = placed.spaces
        assert opened.name == name, opened
        if block is None:
            assert opened.settings is None, opened.settings
        else:
            assert opened.settings is not None, opened
            assert json.loads(opened.settings) == block, opened.settings
