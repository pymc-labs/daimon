"""A Teams process that records how its messages end, and what it left in the database.

Shared by the tests of `teams_message_lifecycle`. Every app here is a process of its own: it
registers on its first claim (`teams_claims`) and counts as alive until `end`.
"""

from __future__ import annotations

import asyncio
import dataclasses
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Literal, NamedTuple
from unittest.mock import patch

import pytest
from daimon.adapters.teams import admissions
from daimon.adapters.teams.admissions import TeamsAdmissions
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.commands import CommandHandler, fresh_start
from daimon.adapters.teams.identity import TeamsInbound
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.turn.state import TextBlock, TurnState
from daimon.testing.hang_limit import hang_limit
from daimon.testing.teams_claims import end_process, start_process
from microsoft_teams.api import MessageActivity, MessageActivityInput, SentActivity
from sqlalchemy import QueuePool, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .conftest import (
    AAD_OBJECT_ID,
    CHANNEL_ID,
    ENTRA_TENANT_ID,
    SERVICE_URL,
    THREAD_ID,
    FakeSender,
    bot_token,
    build_teams_runtime,
    make_inbound,
    patched_admission,
    shown_text,
)

type Sessions = async_sessionmaker[AsyncSession]

TENANT = derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID)


class Row(NamedTuple):
    """What a test asks of a row: `ending` is None while it waits."""

    ending: str | None
    shown: bool
    words: bool


def app(
    sessions: Sessions,
    sender: Any = None,
    *,
    writes: bool = True,
    commands: Mapping[str, CommandHandler] | None = None,
    **given: Any,
) -> TeamsApp:
    return TeamsApp(
        runtime=build_teams_runtime(sessions, writes_messages=writes),
        sender=sender or FakeSender(),
        commands=commands or {"new": fresh_start},
        bot_token=bot_token,
        **given,
    )


def ask(
    words: str = "hi",
    seconds: float = 0,
    *,
    user: str = AAD_OBJECT_ID,
    thread: str = THREAD_ID,
    kind: Literal["channel", "group", "dm"] = "channel",
    **given: Any,
) -> TeamsInbound:
    """A message of a channel thread, `seconds` after now, from a person with a Teams id."""
    inbound = make_inbound(words, user=user, conversation=thread, kind=kind)
    sent = datetime.now(UTC) + timedelta(seconds=seconds)
    channel = CHANNEL_ID if kind == "channel" else thread
    fields: dict[str, Any] = {
        "channel_id": channel,
        "timestamp": sent.isoformat(),
        "sender_id": f"29:{user}",
        "bot_name": "daimon",
    }
    return dataclasses.replace(inbound, **(fields | given))


def message(payload: dict[str, object]) -> Any:
    activity = MessageActivity.model_validate(payload)
    return SimpleNamespace(
        activity=activity, conversation_ref=SimpleNamespace(service_url=SERVICE_URL), reply=None
    )


async def rows(sessions: Sessions) -> dict[str, Row]:
    """Every row by its message id."""
    async with sessions() as session:
        found = await session.execute(
            text(
                "SELECT message_id, ending, shown_at IS NOT NULL AS shown, handled,"
                " coalesce(jsonb_typeof(message) = 'object', false) AS words FROM teams_message_admissions"
            )
        )
        return {
            row.message_id: Row(
                row.ending or ("handled" if row.handled else None), row.shown, row.words
            )
            for row in found
        }


async def row(sessions: Sessions, inbound: TeamsInbound) -> Row | None:
    return (await rows(sessions)).get(inbound.activity_id)


async def change(sessions: Sessions, assignments: str, inbound: TeamsInbound) -> None:
    async with sessions.begin() as session:
        await session.execute(
            text(f"UPDATE teams_message_admissions SET {assignments} WHERE message_id = :id"),
            {"id": inbound.activity_id},
        )


async def left_by(
    sessions: Sessions,
    *inbounds: TeamsInbound,
    mode: Literal["reader", "writer"] = "writer",
    alive: bool = False,
) -> int:
    """A process that claimed `inbounds` and, unless `alive`, stopped before it did more."""
    owner = uuid.uuid4().int >> 66
    async with sessions.begin() as session:
        await start_process(session, owner, mode)
    gate = TeamsAdmissions(sessions, TENANT, owner_key=owner, mode=mode)
    for inbound in inbounds:
        assert await gate.claim(inbound, now=datetime.now(UTC)) == admissions.Claim.ROW
    if not alive:
        await end_process(sessions, owner)
    return owner


async def end(teams: TeamsApp) -> None:
    """The process stops counting as alive: from here others may take what it left."""
    await end_process(teams.runtime.sessionmaker, teams.runtime.owner_key)


async def settle(teams: TeamsApp) -> None:
    """Wait for the app's tasks, and for what its queue and pass still do."""
    await until(lambda: not teams._tasks and not teams._messages.held._tokens, "the Teams tasks")


async def until(true: Callable[[], bool | Awaitable[bool]], what: str) -> None:
    """Wait for `true`, asked again and again; only a failing test sits out the limit."""
    async with hang_limit(what):
        while not (found if isinstance(found := true(), bool) else await found):
            await asyncio.sleep(0.005)  # sleep-ok: a poll of state that has no event


async def gone(teams: TeamsApp) -> None:
    """Every chat of a process that stopped or was lost is let go of."""
    await settle(teams)
    await until(lambda: not set(teams._processing), "the chats to be let go")


async def look(teams: TeamsApp) -> None:
    """One round of the pass, by a process that registered as one does when it starts."""
    async with teams.runtime.sessionmaker.begin() as session:
        mode = "writer" if teams.runtime.writes_messages else "reader"
        await start_process(session, teams.runtime.owner_key, mode)
    await teams._run_pass()


async def rounds(teams: TeamsApp, count: int = 1) -> None:
    """Rounds of the pass, each with what it started."""
    for _ in range(count):
        await look(teams)
        await settle(teams)


def texts(sender: FakeSender) -> list[str | None]:
    return [shown_text(activity) for activity in sender.activities]


def private(activity: MessageActivityInput) -> bool:
    """Whether only its recipient sees an activity."""
    return bool(activity.recipient and activity.recipient.is_targeted)


def idle(teams: TeamsApp) -> None:
    """Nothing of a message is left behind in the process."""
    assert dict(teams._messages.held._tokens) == {}, "a token was never given back"
    assert teams._replays == {} and teams._replay_queued == {}, "a replay's place was kept"
    assert teams._queued_here == set() and set(teams._processing) == set()


@pytest.fixture
async def sessions(db_clean: None, db_committing_engine: AsyncEngine) -> AsyncIterator[Sessions]:
    """Pooled connections, as in production, and all of them free again at the end: a call that
    was given up may still be on its way back then."""
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    await provision_tenant(factory, platform="teams", workspace_id=ENTRA_TENANT_ID)
    yield factory
    pool = db_committing_engine.pool
    if isinstance(pool, QueuePool):
        await until(lambda: pool.checkedout() == 0, "the database connections to come back")


class Turns:
    """The turns that reached the model, in order, each run by `script` until it returns."""

    def __init__(self) -> None:
        self.seen: list[str] = []
        self.script: Callable[[str], Awaitable[None]] | None = None

    def given(self, *words: str) -> list[list[str]]:
        """Which of `words` each turn was given. Pick words that no prompt has ("one" is in
        "timezone")."""
        return [[word for word in words if word in message] for message in self.seen]


@pytest.fixture
def scripted() -> Iterator[Turns]:
    turns = Turns()

    async def run_turn(*, lifecycle: Any, **given: Any) -> TurnState:
        turns.seen.append(str(given["user_message"]))
        if turns.script is not None:
            await turns.script(turns.seen[-1])
        state = TurnState(content=[TextBlock(kind="text", text="On it.")])
        await lifecycle.on_terminal_success(state)
        return state

    with patched_admission(), patch("daimon.core.turn.run.run_turn", side_effect=run_turn):
        yield turns


@dataclasses.dataclass
class GatedSender(FakeSender):
    """A sender whose posts wait or fail when `gate` says so, by text and place."""

    gate: Callable[[str, MessageActivityInput], Any] | None = None

    async def send(
        self, conversation_id: str, activity: MessageActivityInput, *, service_url: str | None
    ) -> SentActivity:
        if self.gate is not None:
            await self.gate(conversation_id, activity)
        return await super().send(conversation_id, activity, service_url=service_url)
