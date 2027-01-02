"""Each Teams message admitted once, and one a restart caught replayed after it.

Every inbound message claims a `teams_message_admissions` row before any work
(the in-memory seen-set is only a pre-filter), so a duplicate delivery, a
redelivery after a restart, or a replay racing either runs at most once. A
message that could start a turn keeps its parsed content on the row until it
is handled: before its turn starts or it is otherwise answered. When the
process exits first (a drain, a crash), the next boot reclaims the row and
feeds it through the ordinary intake again; one older than `REPLAY_MAX_AGE`
gets a "send it again" notice instead. The notices of this module are recorded
before they are sent, so none goes out twice; a failed send is lost, never
repeated. Nothing is said before its write succeeds: on a database error the
chat hears nothing. The notices of the pass (`message_lifecycle`), which a
process sends with `teams_message_lifecycle` on or off, are recorded after they
went out: they are tried again until that is confirmed or they expire.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Literal

import structlog
from daimon.adapters.teams.identity import TeamsInbound
from daimon.core.stores.domain import TeamsMessageAdmissionRow
from daimon.core.stores.message_endings import Key
from daimon.core.stores.message_workers import prune_workers
from daimon.core.stores.teams_message_admissions import (
    TEAMS_MESSAGES,
    Claim,
    Kind,
    Mode,
    TakeOverStopped,
    claim_teams_message,
    finish_teams_messages,
    hold_teams_messages,
    list_unhandled_teams_messages,
    mark_restart_notice,
    own_teams_messages,
    prune_teams_messages,
    reclaim_teams_messages,
    record_settled_teams_message,
    teams_key,
    teams_message_exists,
    teams_message_standing,
    unhold_teams_message,
)
from daimon.core.teams_threads import is_personal_chat
from pydantic import JsonValue, TypeAdapter, ValidationError
from sqlalchemy import ColumnElement
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

# Past this a replayed answer would surprise more than help: the restart went wrong.
REPLAY_MAX_AGE = timedelta(minutes=10)
# Receipts outlive any Bot Framework redelivery by far; older ones are pruned.
ADMISSION_HORIZON = timedelta(hours=24)
# How often a running process looks for rows a predecessor left once it exited.
RECLAIM_INTERVAL_S = 30.0
HOLDING = "I'm restarting for an update. I'll pick this up as soon as I'm back."
NOT_HELD = "I restarted for an update and couldn't get to this in time. Please send it again."

_INBOUND = TypeAdapter(TeamsInbound)


def _nothing() -> None:
    """A process without `teams_message_lifecycle` gives no handler up."""


type Take = Callable[[Key, dict[str, JsonValue]], object]
"""Hold a message from before the commit that makes it this process's."""


def body(inbound: TeamsInbound) -> dict[str, JsonValue]:
    """An inbound as its row stores it, flags and all."""
    return _INBOUND.dump_python(inbound, mode="json")


def decode(stored: object) -> TeamsInbound | None:
    """A stored inbound; None when a version with another message shape wrote it."""
    try:
        return _INBOUND.validate_python(stored)
    except ValidationError:
        return None


def admission_channel(conversation_id: str) -> str:
    """The channel or chat a message is keyed under: a thread id without `;messageid=`.

    Graph names a channel message by this channel id and the same message id
    as the Bot Framework activity, so a Graph-delivered copy claims the same row.
    """
    return conversation_id.split(";", 1)[0]


def _kind(conversation_id: str) -> Kind:
    return "personal" if is_personal_chat(conversation_id) else "channel"


def _sent_at(inbound: TeamsInbound, now: datetime) -> datetime:
    if inbound.timestamp is None:
        return now
    sent = datetime.fromisoformat(inbound.timestamp)
    return sent if sent.tzinfo is not None else sent.replace(tzinfo=UTC)


def sent_by(inbound: TeamsInbound) -> datetime:
    """When a message read from Graph was sent; before everything when that is unknown."""
    return _sent_at(inbound, datetime.min.replace(tzinfo=UTC))


def too_old_to_replay(inbound: TeamsInbound, now: datetime) -> bool:
    """One with no timestamp counts as old: its age is unknown."""
    return inbound.timestamp is None or _sent_at(inbound, now) < now - REPLAY_MAX_AGE


@dataclass(frozen=True)
class Reclaimed:
    """What a dead process left: to replay (oldest sent first), and to tell to resend."""

    replay: list[TeamsInbound] = field(default_factory=list[TeamsInbound])
    stale: list[TeamsInbound] = field(default_factory=list[TeamsInbound])


@dataclass(frozen=True)
class TeamsAdmissions:
    """The admission gate for one process: its tenant and its owner key.

    `lost` says that it may be cut off before it answers, so it begins nothing; `stopping`,
    that or an ordinary shutdown, so it takes no message over from a dead process.
    """

    sessionmaker: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID
    owner_key: int
    lost: Callable[[], bool] = lambda: False
    stopping: Callable[[], bool] = lambda: False
    #: What this process registered as at its start (`teams_message_lifecycle`).
    mode: Mode = "reader"
    #: Raise once a stop gave the handlers up, or once the process sends and writes nothing
    #: more. Not asked for what already happened: a message answered, or taken by a reply.
    require_handler: Callable[[], None] = _nothing
    require_open: Callable[[], None] = _nothing
    #: A refusal can no longer be sent.
    unanswerable: Callable[[], bool] = lambda: False

    @asynccontextmanager
    async def _write(self, require: Callable[[], None]) -> AsyncIterator[AsyncSession]:
        """A transaction that `require` can forbid, and roll back until its commit."""
        require()
        async with self.sessionmaker.begin() as session:
            yield session
            require()

    def key_of(self, inbound: TeamsInbound) -> Key:
        """The full key of an inbound's row."""
        channel = admission_channel(inbound.conversation_id)
        return teams_key(self.tenant_id, channel, inbound.activity_id)

    async def claim(self, inbound: TeamsInbound, *, now: datetime, ended: bool = False) -> Claim:
        """Admit `inbound` once; one that may start a turn keeps its content for a replay.

        A typed "@<bot name>" thread reply may too: its replay reads the switch again. `ended`
        stores it as failed and not told instead.
        """
        try:
            async with self.sessionmaker.begin() as session:
                return await self.claim_in(session, inbound, now=now, ended=ended)
        except TakeOverStopped:
            return Claim.NO

    async def claim_in(
        self, session: AsyncSession, inbound: TeamsInbound, *, now: datetime, ended: bool = False
    ) -> Claim:
        """`claim` inside the caller's transaction, which it makes fail once the process gave
        its handlers up, also while the claim waited."""
        self.require_handler()
        asks = not inbound.unprompted or inbound.by_name
        claimed = await claim_teams_message(
            session,
            tenant_id=self.tenant_id,
            channel_id=admission_channel(inbound.conversation_id),
            message_id=inbound.activity_id,
            conversation_id=inbound.conversation_id,
            owner_key=self.owner_key,
            sent_at=_sent_at(inbound, now),
            user_id=inbound.user_id,
            message=body(inbound) if asks else None,
            kind="personal" if inbound.kind == "dm" else "channel",
            sender_only=inbound.is_targeted,
            mode=self.mode,
            stopping=self.stopping,
            ended=ended,
        )
        self.require_handler()
        return claimed

    async def exists(self, inbound: TeamsInbound) -> bool:
        """Whether the message was routed before, whoever by."""
        async with self.sessionmaker() as session:
            return await teams_message_exists(session, key=self.key_of(inbound))

    async def standing_of(self, inbound: TeamsInbound) -> Literal["mine", "other", "none"]:
        """What a claim whose reply was lost left behind."""
        async with self.sessionmaker.begin() as session:
            return await teams_message_standing(
                session, key=self.key_of(inbound), owner_key=self.owner_key
            )

    async def still_mine(self, items: Sequence[TeamsInbound]) -> set[Key]:
        """Which of one chat's messages still wait for a turn of this process."""
        channel = admission_channel(items[0].conversation_id)
        async with self.sessionmaker() as session:
            mine = await own_teams_messages(
                session,
                tenant_id=self.tenant_id,
                channel_id=channel,
                message_ids=[item.activity_id for item in items],
                owner_key=self.owner_key,
            )
        return {teams_key(self.tenant_id, channel, message_id) for message_id in mine}

    async def hold(self, inbound: TeamsInbound, *, proceed: Callable[[], bool]) -> bool:
        """Record the restart notice on a waiting message; whether its chat is still owed it.

        `unhold` takes it back when it did not go out.
        """
        async with self._write(self.require_open) as session:
            marked = await hold_teams_messages(
                session,
                tenant_id=self.tenant_id,
                channel_id=admission_channel(inbound.conversation_id),
                conversation_id=inbound.conversation_id,
                message_ids=[inbound.activity_id],
                owner_key=self.owner_key,
                proceed=proceed,
            )
        return marked is not None

    async def unhold(self, inbound: TeamsInbound) -> None:
        async with self._write(self.require_open) as session:
            await unhold_teams_message(session, key=self.key_of(inbound), owner_key=self.owner_key)

    async def claim_receipt(self, conversation_id: str, message_id: str, *, now: datetime) -> Claim:
        """Permission to answer a message at once (a refusal), asked before the answer is
        sent; handled from the start. After the answer it is `record_settled`."""
        try:
            async with self._write(self.require_handler) as session:
                return await claim_teams_message(
                    session,
                    tenant_id=self.tenant_id,
                    channel_id=admission_channel(conversation_id),
                    message_id=message_id,
                    conversation_id=conversation_id,
                    owner_key=self.owner_key,
                    sent_at=now,
                    kind=_kind(conversation_id),
                    mode=self.mode,
                    stopping=self.stopping,
                    unanswerable=self.unanswerable,
                )
        except TakeOverStopped:
            return Claim.NO

    async def record_settled(self, conversation_id: str, message_id: str, *, now: datetime) -> None:
        """Keep a receipt for a message already answered, even once this process counts as dead."""
        async with self.sessionmaker.begin() as session:
            await record_settled_teams_message(
                session,
                tenant_id=self.tenant_id,
                channel_id=admission_channel(conversation_id),
                message_id=message_id,
                conversation_id=conversation_id,
                owner_key=self.owner_key,
                sent_at=now,
                mode=self.mode,
            )

    async def finish(
        self, items: Sequence[TeamsInbound], *, answered: bool = False
    ) -> list[TeamsInbound]:
        """The fence before a turn or an answer, one transaction for one chat's batch.

        Returns the items this process may act on; one another process has is left out, and
        so is one that waits for the next process because this one is lost. `answered` ones,
        which a running reply took or a notice spoke for, are closed all the same.
        """
        async with self._write(_nothing if answered else self.require_handler) as session:
            held = await finish_teams_messages(
                session,
                tenant_id=self.tenant_id,
                channel_id=admission_channel(items[0].conversation_id),
                message_ids=[i for item in items for i in item.message_ids],
                owner_key=self.owner_key,
                answered=answered,
                lost=self.lost,
            )
        return [item for item in items if held.issuperset(item.message_ids)]

    async def unhandled(self, items: Sequence[TeamsInbound]) -> list[TeamsInbound]:
        """The items still waiting on this process's fence: none of their rows handled."""
        async with self.sessionmaker() as session:
            return [
                item
                for item in items
                if set(item.message_ids)
                <= await list_unhandled_teams_messages(
                    session,
                    tenant_id=self.tenant_id,
                    channel_id=admission_channel(item.conversation_id),
                    message_ids=item.message_ids,
                    owner_key=self.owner_key,
                )
            ]

    async def mark_notice(self, items: Sequence[TeamsInbound]) -> bool:
        """Record the restart notice for one chat's messages; True if it is still owed."""
        async with self._write(self.require_handler) as session:
            return await mark_restart_notice(
                session,
                tenant_id=self.tenant_id,
                channel_id=admission_channel(items[0].conversation_id),
                conversation_id=items[0].conversation_id,
                message_ids=[i for item in items for i in item.message_ids],
                owner_key=self.owner_key,
            )

    async def reclaim(self, *, now: datetime, take: Take | None = None) -> Reclaimed:
        """Take what dead processes left, or nothing once this process counts as dead itself;
        stale rows are already handled when returned.

        A writer gives `take`: it is called for every channel message to replay, before the
        commit, so the pass never sees one of this process's that no task holds. One of
        those that cannot be read keeps its row, and the pass tells its sender.
        """
        try:
            async with self._write(self.require_handler) as session:
                rows = await reclaim_teams_messages(
                    session,
                    tenant_id=self.tenant_id,
                    owner_key=self.owner_key,
                    replay_after=now - REPLAY_MAX_AGE,
                    horizon=now - ADMISSION_HORIZON,
                    mode=self.mode,
                    stopping=self.stopping,
                )
                for row in rows.replay if take is not None else ():
                    if take is not None and row.kind == "channel":
                        key = teams_key(row.tenant_id, row.channel_id, row.message_id)
                        take(key, row.message or {})
        except TakeOverStopped:
            return Reclaimed()
        replay: list[TeamsInbound] = []
        for row in rows.replay:
            inbound = self._decode(row)
            if inbound is not None:
                replay.append(inbound)
            elif take is None or row.kind != "channel":
                await self._drop(row)
        stale = [inbound for row in rows.stale if (inbound := self._decode(row)) is not None]
        return Reclaimed(replay=replay, stale=stale)

    async def prune(self, *, now: datetime, scope: ColumnElement[bool] | None = None) -> int:
        """Forget old messages, then the dead processes no message names any more. `scope`:
        what the pass still looks after, by default every channel message here."""
        async with self._write(self.require_handler) as session:
            pruned = await prune_teams_messages(
                session,
                tenant_id=self.tenant_id,
                before=now - ADMISSION_HORIZON,
                owner_key=self.owner_key,
                scope=scope,
            )
        async with self._write(self.require_handler) as session:
            await prune_workers(session, platform="teams", rows=TEAMS_MESSAGES)
        return pruned

    def _decode(self, row: TeamsMessageAdmissionRow) -> TeamsInbound | None:
        if (inbound := decode(row.message)) is None:
            # Kept by a version whose message shape this one cannot read.
            log.warning("teams.admission.unreadable", message_id=row.message_id)
            return None
        if row.kind != "channel":
            return inbound
        if row.sender_only is None:  # `classify` asked the column and the words
            log.warning("teams.admission.audience_unknown", message_id=row.message_id)
            return None
        return replace(inbound, is_targeted=row.sender_only)

    async def _drop(self, row: TeamsMessageAdmissionRow) -> None:
        async with self._write(self.require_handler) as session:
            await finish_teams_messages(
                session,
                tenant_id=self.tenant_id,
                channel_id=row.channel_id,
                message_ids=[row.message_id],
                owner_key=self.owner_key,
                lost=self.lost,
            )
