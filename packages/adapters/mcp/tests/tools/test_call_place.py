"""`call_place`: each kind of caller gets the place Daimon can prove, and anything it cannot
prove is unknown. The turn record lookups are faked; `daimon.core.call_place` is tested on
its own."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.tools import _call_place
from daimon.adapters.mcp.tools._call_place import call_place
from daimon.core.lead_intake_execution import current_intake_execution
from daimon.core.routine_approval import revision_now
from daimon.core.stores.domain import Role
from daimon.core.stores.lead_intake import routine_execution
from daimon.core.stores.routines import get_routine
from daimon.core.turn_hold import TurnHold
from daimon.testing.builders import revision_of
from daimon.testing.factories import make_platform_principal, make_routine, make_tenant
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

TENANT = uuid.uuid4()
ANA = uuid.uuid4()
BOB = uuid.uuid4()
ORIGIN = SimpleNamespace(
    tenant_id=TENANT,
    account_id=ANA,
    platform="discord",
    parent_channel_id="C1",
    thread_id="T1",
    public_thread=False,
    own_dm_reach=False,
    attended=True,
)


def _auth(tenant_id: uuid.UUID = TENANT, **fields: Any) -> AuthIdentity:
    return AuthIdentity(account_id=BOB, tenant_id=tenant_id, role=Role.USER, **fields)


@pytest.fixture
def origin(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """What the session's turn record lookup finds (nothing until a test sets it)."""
    found: list[Any] = []

    async def lookup(_runtime: object, _auth: AuthIdentity, **_kwargs: object) -> Any:
        return found[0] if found else None

    monkeypatch.setattr(_call_place, "get_session_turn_origin", lookup)
    monkeypatch.setattr(_call_place, "web_origin", lookup)
    return found


async def test_a_chat_turn_is_its_room_for_its_asker(origin: list[Any]) -> None:
    origin.append(ORIGIN)
    auth = _auth(
        platform="discord",
        platform_user_id="u-ana",
        chat_session_id="s1",
        requester_account_id=ANA,
        hold=TurnHold(platform="discord", channel_id="C1", client=False),
    )

    place = await call_place(cast(Any, None), auth)

    assert place.path == ("turn", "discord", "channel")
    assert (place.person, place.asker_user_id, place.room_id, place.thread_id, place.held) == (
        ANA,
        "u-ana",
        "C1",
        "T1",
        "C1",
    )


CHAT_AGENT = uuid.uuid4()
HELD = TurnHold(platform="discord", channel_id="C7", client=False)


@pytest.mark.parametrize(
    "fields",
    [
        # Each kind of credential Daimon mints that proves no place (mint sites: the
        # identity middleware's token claims, the watch executor, the relay, the hub).
        {"chat_session_id": "s1"},  # a turn whose record is gone
        {"chat_agent_id": CHAT_AGENT},  # an older chat credential with no session
        {"chat_agent_id": CHAT_AGENT, "token_kind": "agent", "is_chat_execution": True},
        # The watch executor's own identity: the agent and its owner, no session.
        {"chat_agent_id": CHAT_AGENT, "platform_user_id": "u-ana"},
        {"slack_turn_context_id": uuid.uuid4()},
        {"workflow_run_id": uuid.uuid4()},
        {"agent_id": uuid.uuid4(), "token_kind": "agent"},  # an agent key bound to no room
        {"token_kind": "operator"},
        {},  # a credential with no registered kind
        {"routine_id": uuid.uuid4()},  # a routine with no fire grant
        {"token_kind": "cli", "hold": HELD},  # a person's key held to a room
    ],
    ids=[
        "gone-turn",
        "legacy-chat",
        "legacy-chat-execution",
        "watch",
        "slack-turn",
        "workflow",
        "unbound-agent-key",
        "operator",
        "no-kind",
        "routine-no-grant",
        "held-cli",
    ],
)
async def test_what_cannot_be_proven_is_unknown(origin: list[Any], fields: dict[str, Any]) -> None:
    place = await call_place(cast(Any, None), _auth(platform="discord", **fields))

    assert (place.known, place.person, place.room_id) == (False, None, None)
    assert place.held == ("C7" if "hold" in fields else None), "a credential's hold stays"


async def test_a_key_is_its_room_or_its_person_s_own_place(origin: list[Any]) -> None:
    bound = _auth(
        platform="discord", agent_id=uuid.uuid4(), token_kind="agent", bound_channel_id="C9"
    )
    cli = _auth(platform="discord", token_kind="cli")
    hub = _auth(platform="discord", agent_id=uuid.uuid4(), signed_in_person=True)

    assert (await call_place(cast(Any, None), bound)).path == ("handle", "discord", "bound")
    for own in (cli, hub):
        mine = await call_place(cast(Any, None), own)
        assert (mine.path, mine.person, mine.hide_personal) == (
            ("handle", "mcp", "personal"),
            BOB,
            False,
        )


@pytest.mark.parametrize(
    ("edit", "placed"),
    [
        (None, True),
        ("created_by_user_id = 'u-bob'", False),  # another owner
        ("channel_id = 'C2', destination_id = 'C2'", False),  # another room
        ("cron_expr = '5 * * * *'", True),  # a new schedule keeps the revision
    ],
    ids=["unedited", "owner-edited", "destination-edited", "schedule-edited"],
)
async def test_a_routine_s_fire_keeps_the_owner_and_room_it_began_with(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    edit: str | None,
    placed: bool,
) -> None:
    tenant = await make_tenant(db_session)
    owner = await make_platform_principal(
        db_session, platform="discord", external_id="u-ana", tenant=tenant
    )
    await make_platform_principal(
        db_session, platform="discord", external_id="u-bob", tenant=tenant
    )
    routine = await make_routine(db_session, tenant=tenant, created_by_user_id="u-ana")
    await db_session.execute(
        text(
            "UPDATE routines SET destination_kind = 'channel', destination_id = 'C1',"
            " channel_id = 'C1' WHERE id = :r"
        ),
        {"r": routine.id},
    )
    await db_session.commit()
    async with db_session_factory() as session:
        row = await get_routine(session, routine.id, tenant_id=tenant.id)
        assert row is not None
        began = await revision_now(session, row)
    runtime = cast(Any, SimpleNamespace(session_factory=db_session_factory, settings=None))

    async with routine_execution(
        db_session_factory,
        tenant.id,
        routine.id,
        lifetime_s=60,
        started_private=False,
        revision=revision_of(began),
    ):
        grant = current_intake_execution.get()
        assert grant is not None
        if edit is not None:
            await db_session.execute(
                text(f"UPDATE routines SET {edit} WHERE id = :r"), {"r": routine.id}
            )
            await db_session.commit()
        auth = _auth(tenant.id, platform="discord", routine_id=routine.id, execution_id=grant[1])
        place = await call_place(runtime, auth)

    if placed:
        assert (place.path, place.person, place.room_id) == (
            ("routine", "discord", "channel"),
            owner.account_id,
            "C1",
        )
    else:
        assert (place.known, place.person, place.room_id) == (False, None, None)
