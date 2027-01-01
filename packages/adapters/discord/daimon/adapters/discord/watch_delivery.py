"""Discord delivery for watch reports: the owner's DM, or a new public thread per fire.

The bot's report poller (`daimon.core.continuity.watch_reports`) hands each
started `watch_report` row here with its seed. The approved owner is always the
DM recipient: nothing on the row or the card can name anyone else.

A DM report runs as a fresh private DM turn of the owner under watch posture
(`direct_messages.run_dm_watch`). Before the turn and before each chunk the
tenant's DMs must be on, the owner allowed to receive them, still a human member
of the guild (read over REST), and the watch still due to report. Once the turn ran,
its own access question is asked there too (`FinishedReport.may_leave`). Turned-off DMs,
DMs Discord refuses, or a sealed source pause the watch; anything else stops this
report only. A watch made in a DM leaves the person's open conversation there as it
was: its next turn is told what the report said (`agent_notices.dm_report_notice`).

A new-thread report checks the owner's rights on the parent channel over REST
(`require_watch_parent_access`), makes one public thread and records it on the
firing, so a retry reuses it, then runs in that thread on a fresh session. Each
output there is guarded as a thread report is (`require_watch_thread_access`).
Mentions are off on everything posted.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime

import structlog
from daimon.adapters.discord.watch_access import require_watch_parent_access
from daimon.core.channel_audience import audience_mode, log_shadow, owner_is_outsider
from daimon.core.config import DirectMessagePolicy
from daimon.core.continuity.watch_notices import watch_label
from daimon.core.continuity.watch_turn import pause_for_lost_access
from daimon.core.discord_rest import classify_discord_member_404
from daimon.core.dm_access import roles_by_membership, sender_admission
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.membership import MembershipResolver, OneLookup
from daimon.core.message_split import split_fenced
from daimon.core.notice_facts import small_line
from daimon.core.stores.agent_notices import record_agent_notices
from daimon.core.stores.direct_messages import DM_SCOPE_PREFIX, dm_enabled
from daimon.core.stores.domain import TaskContinuationRow, WatchFiringRow, WatchRow
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.watches import (
    get_firing,
    get_watch,
    record_delivery_thread,
    watch_seed,
)
from daimon.core.turn.agent_notices import dm_report_notice
from daimon.core.turn.errors import AdmissionDenied, OutputRefused, is_decided
from daimon.core.turn.output import ask_until_decided
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import discord

log = structlog.get_logger(__name__)

__all__ = [
    "FinishedReport",
    "deliver_dm_report",
    "open_report_thread",
    "report_thread_name",
]

_DISCORD_MAX_CHARS = 2000
_THREAD_NAME_CHARS = 90


@dataclass(frozen=True)
class FinishedReport:
    """A report's text, and the question whether its owner may still have it, which raises the
    refusal."""

    text: str
    may_leave: Callable[[], Awaitable[None]]


#: Runs the DM turn.
RunDmTurn = Callable[[WatchRow], Awaitable[FinishedReport]]
#: Opens a DM with a human member of a guild: `(guild_id, user_id)`.
DmOpener = Callable[[int, int], Awaitable[discord.abc.Messageable]]
#: Whether `(guild_id, user_id)` is still a human member, read over REST.
MemberPresent = Callable[[int, int], Awaitable[bool]]
DmPolicyLookup = Callable[[uuid.UUID], DirectMessagePolicy]


async def _watch_of(
    sessionmaker: async_sessionmaker[AsyncSession], row: TaskContinuationRow
) -> tuple[WatchRow, WatchFiringRow]:
    async with sessionmaker() as db:
        firing = await get_firing(db, row.idempotency_key)
        watch = None if firing is None else await get_watch(db, firing.watch_id)
    if firing is None or watch is None or watch.owner_external_id != row.requester_external_user_id:
        raise AdmissionDenied(reason="invoker_not_allowed")
    return watch, firing


async def deliver_dm_report(
    sessionmaker: async_sessionmaker[AsyncSession],
    row: TaskContinuationRow,
    *,
    run_turn: RunDmTurn,
    open_dm: DmOpener,
    member_present: MemberPresent,
    dm_policy: DmPolicyLookup,
    membership_resolver: MembershipResolver | None,
    server_of: Callable[[str], str | None] = lambda _guild_id: None,
) -> int:
    """Run the DM turn and send its text to the owner in chunks; how many chunks were sent.

    The report opens with a small line naming the watch and its server (`server_of`).
    Raises `AdmissionDenied` when the report may not start or stops partway, and
    `OutputRefused` when the turn ran and a check could not tell whether its answer may leave.
    What the opening or a send raised comes as it is.
    """
    watch, _ = await _watch_of(sessionmaker, row)
    if watch.delivery != "dm":
        raise AdmissionDenied(reason="invoker_not_allowed")
    owner = watch.owner_external_id

    async def guild_id() -> int:
        async with sessionmaker() as db:
            tenant = await get_tenant(db, watch.tenant_id)
            enabled = await dm_enabled(db, tenant_id=watch.tenant_id)
            audience = await audience_mode(db, FeaturePlace(watch.tenant_id, "discord"))
        if tenant is None or tenant.archived_at is not None:
            raise AdmissionDenied(reason="invoker_not_allowed")
        if not enabled:
            raise await pause_for_lost_access(
                sessionmaker, row, "Watch paused: Daimon DMs are off here."
            )
        members = None if membership_resolver is None else OneLookup(membership_resolver)
        granted = await sender_admission(
            sessionmaker,
            tenant_id=watch.tenant_id,
            agent_name=watch.agent_name,
            user_id=owner,
            groups=roles_by_membership(
                members, tenant_id=watch.tenant_id, guild_id=tenant.external_id
            ),
        )
        if granted is None:
            raise AdmissionDenied(
                reason="invoker_not_allowed" if members is None else "membership_unavailable"
            )
        if not (dm_policy(watch.tenant_id).allows(owner) and granted):
            raise await pause_for_lost_access(
                sessionmaker, row, "Watch paused: you can no longer get DMs from Daimon here."
            )
        if audience != "off":
            await require_insider(members, tenant.external_id, held=audience == "on")
        return int(tenant.external_id)

    async def require_insider(
        members: MembershipResolver | None, guild: str, *, held: bool
    ) -> None:
        """While `audience_hold` is not off, the owner must hold an internal role
        (`owner_is_outsider`). A failed lookup could not tell: it is never an outsider, and
        only a `held` audience waits for it."""
        found = None if members is None else await members.resolve(watch.tenant_id, guild, owner)
        if found is None or found.is_member is None:
            if not held:
                log_shadow(
                    "dm_refused",
                    tenant_id=watch.tenant_id,
                    channel_id=None,
                    agent=None,
                    reason="membership_unavailable",
                )
                return
            raise AdmissionDenied(
                reason="invoker_not_allowed" if members is None else "membership_unavailable"
            )
        async with sessionmaker() as db:
            outsider = await owner_is_outsider(
                db, tenant_id=watch.tenant_id, user_id=owner, role_ids=found.role_ids
            )
        if outsider:
            log.info(
                "audience.private_delivery_refused",
                tenant_id=str(watch.tenant_id),
                watch_id=str(watch.id),
            )
            raise AdmissionDenied(reason="invoker_not_allowed")

    async def still_due() -> None:
        """The watch still runs this firing: its owner has not paused or changed it since."""
        async with sessionmaker() as db:
            if await watch_seed(db, row, now=datetime.now(UTC)) is None:
                raise AdmissionDenied(reason="runs_elsewhere")

    async def still_open(report: FinishedReport | None = None) -> int:
        guild = await guild_id()
        try:
            present = await member_present(guild, int(owner))
        except discord.NotFound as exc:
            if classify_discord_member_404(exc.status, {"code": exc.code}) != "not_member":
                raise
            present = False
        except discord.Forbidden as exc:
            # Discord does not say who is there; only the 404 above does.
            raise AdmissionDenied(reason="membership_unavailable") from exc
        if not present:
            raise AdmissionDenied(reason="invoker_not_allowed")
        if report is not None:
            await report.may_leave()
        await still_due()
        return guild

    async def after_turn[T](check: Callable[[], Awaitable[T]]) -> T:
        """`check` once the turn ran. Only a found refusal comes as it is: any fault ends the
        report as one that could not tell. It is not the opening's, and must not put a report
        that ran back on the queue."""
        try:
            return await check()
        except Exception as error:
            if isinstance(error, AdmissionDenied) and is_decided(error):
                raise
            raise OutputRefused(error) from error

    await still_open()
    try:
        report = await run_turn(watch)
    except OutputRefused:
        # Closed DMs and a lost agent grant pause the watch, as after any other turn.
        try:
            await still_open()
        except Exception as error:
            # One that cannot tell, either, must not put a report that ran back on the queue.
            if isinstance(error, AdmissionDenied) and is_decided(error):
                raise
        raise

    async def may_send() -> int:
        """The one check before the opening's every try and before every part."""
        return await after_turn(lambda: still_open(report))

    async def opened() -> tuple[int, discord.abc.Messageable]:
        """The server and the owner's DM, opened right after the check that allows it."""
        guild = await may_send()
        return guild, await open_dm(guild, int(owner))

    label = f'Watch "{watch_label(watch)}"' if watch.instructions.strip() else "Watch"
    head = ""
    posted: list[str] = []
    try:
        # Opening sends nothing, so it may be tried again, each time from the check on: access
        # may have changed during the wait. A send is never tried again.
        guild, dm = await ask_until_decided(opened, final=(discord.Forbidden, LookupError))
        head = f"{small_line(label, server_of(str(guild)))}\n\n"
        for chunk in split_fenced(head + report.text, _DISCORD_MAX_CHARS, word_boundary=True):
            # The first part too: access may have changed while the DM was opened.
            await ask_until_decided(may_send)
            await dm.send(content=chunk, allowed_mentions=discord.AllowedMentions.none())
            posted.append(chunk)
    except discord.Forbidden:
        # The owner closed their DMs to Daimon: every later report would fail the same way.
        raise await pause_for_lost_access(
            sessionmaker, row, "Watch paused: Discord does not let Daimon DM you."
        ) from None
    finally:
        # Whatever reached the DM, even a cut-off report, is told to the conversation.
        if posted and watch.thread_id.startswith(DM_SCOPE_PREFIX):
            try:
                async with sessionmaker.begin() as db:
                    await record_agent_notices(
                        db,
                        tenant_id=watch.tenant_id,
                        platform=watch.platform,
                        thread_id=watch.thread_id,
                        agent_id=watch.agent_id,
                        texts=[dm_report_notice("\n".join(posted).removeprefix(head))],
                    )
            except SQLAlchemyError as error:  # a lost notice must not re-run the report
                log.warning("watch_report.notice_failed", error=type(error).__name__)
    return len(posted)


def report_thread_name(watch: WatchRow) -> str:
    """`Watch report: <first words of the instructions>`, within Discord's name limit."""
    words = " ".join(watch.instructions.split())
    name = f"Watch report: {words}" if words else "Watch report"
    return name if len(name) <= _THREAD_NAME_CHARS else name[: _THREAD_NAME_CHARS - 1] + "…"


async def open_report_thread(
    sessionmaker: async_sessionmaker[AsyncSession],
    row: TaskContinuationRow,
    *,
    client: discord.Client,
) -> discord.Thread:
    """The public thread this firing reports in: the one it recorded, or a new one.

    The owner's rights on the parent are checked over REST first; a proved loss
    pauses the watch and raises `AdmissionDenied`.
    """
    watch, _ = await _watch_of(sessionmaker, row)
    if watch.delivery != "new_thread":
        raise AdmissionDenied(reason="invoker_not_allowed")
    await require_watch_parent_access(sessionmaker, row, client)
    async with sessionmaker() as db:
        firing = await get_firing(db, row.idempotency_key)
    if firing is None:
        raise AdmissionDenied(reason="runs_elsewhere")
    if firing.delivery_thread_id is not None:
        thread = await client.fetch_channel(int(firing.delivery_thread_id))
        if not isinstance(thread, discord.Thread) or str(thread.parent_id) != row.parent_channel_id:
            raise AdmissionDenied(reason="runs_elsewhere")
        return thread
    parent = client.get_channel(int(row.parent_channel_id)) or await client.fetch_channel(
        int(row.parent_channel_id)
    )
    if not isinstance(parent, discord.TextChannel):
        raise AdmissionDenied(reason="invoker_not_allowed")
    thread = await parent.create_thread(
        name=report_thread_name(watch),
        type=discord.ChannelType.public_thread,
        auto_archive_duration=1440,
    )
    async with sessionmaker.begin() as db:
        recorded = await record_delivery_thread(db, row.idempotency_key, str(thread.id))
    if recorded != str(thread.id):
        log.warning("watch_report.thread_already_recorded", watch_id=str(watch.id))
        raise AdmissionDenied(reason="runs_elsewhere")
    return thread
