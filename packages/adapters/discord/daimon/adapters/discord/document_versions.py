"""One current copy of each document in a Discord thread or DM (`daimon.core.document_versions`).

A sweep records every file it delivered. With the feature on and a person's turn, a
newer version of a document takes the older copy's file off its message: that message
keeps its text and embeds and gains two buttons, a link to the newer copy and "Get
version N", which hands that version only to whoever presses it.

The order keeps the two rules that matter:

1. Delivery comes first and stands. `settle` runs after the sweep cleared each file
   from the session's listing, and nothing it does can raise into the sweep, so no
   failure here posts a file twice.
2. A file leaves a message only after its bytes are stored and committed. An edit
   whose outcome is unknown is checked against the message, as the answer edit is
   (`output_delivery._AnswerTarget._reconcile`), never repeated blind.

Every database step is a short transaction of its own, and none is open during a
Discord call: a fold claims the older copy, does its Discord work, then settles the
claim. The edit and the record of it run to their end even when the sweep is
cancelled; a claim cut off before that is settled from the message by the next fold
of the document (`CLAIM_STALE_AFTER`).
"""

from __future__ import annotations

import asyncio
import io
import re
import uuid
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, Self

import structlog
from daimon.adapters.discord.post_transport import DiscordPostTransport
from daimon.adapters.discord.press import acknowledge, pressed_in_dm, tell_presser
from daimon.core.config import Settings
from daimon.core.document_versions import (
    CLAIM_STALE_AFTER,
    FOLD_MAX_BYTES,
    FOLD_WINDOW,
    delivered_document_key,
    fold_target,
)
from daimon.core.features.snapshot import FeaturePlace, place_feature
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores import delivered_files as store
from daimon.core.stores.delivered_files import ClaimOutcome, DeliveredRow, NewDelivery
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import discord
from discord.ext import commands

if TYPE_CHECKING:
    from daimon.core.turn.admission import Admission

log = structlog.get_logger(__name__)

_UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
CUSTOM_ID_TEMPLATE: Final = rf"dv:(?P<tenant_id>{_UUID}):(?P<row_id>{_UUID})"
NEWER_LABEL: Final = "Newer version ↗"
# Set on a message whose file was all it carried, if Discord refuses one left with only buttons.
EARLIER_TEXT: Final = "-# Earlier version"
GONE: Final = "This version is no longer kept."
_FAILED: Final = "I couldn't get that version just now. Try again in a minute."
_LABEL_MAX = 80
# Discord's "Cannot send an empty message": nothing was changed.
_EMPTY_MESSAGE = 50006
_MAX_ROWS = 5


def version_custom_id(tenant_id: uuid.UUID | str, row_id: uuid.UUID | str) -> str:
    return f"dv:{tenant_id}:{row_id}"


def get_label(version_no: int, name: str | None = None) -> str:
    """The Get button's label; `name` tells two documents folded on one message apart."""
    label = f"Get version {version_no}"
    return _named(label, name)


def newer_label(name: str | None = None) -> str:
    if name is None:
        return NEWER_LABEL
    return _named("Newer version", name, suffix=" ↗")


def _named(label: str, name: str | None, *, suffix: str = "") -> str:
    if name is None:
        return label + suffix
    room = _LABEL_MAX - len(label) - len(" of ") - len(suffix)
    short = name if len(name) <= room else name[: max(room - 1, 1)] + "…"
    return f"{label} of {short}{suffix}"


def jump_url(conversation: discord.abc.Messageable, message_id: int) -> str:
    guild = getattr(conversation, "guild", None)
    place = guild.id if guild is not None else "@me"
    return f"https://discord.com/channels/{place}/{getattr(conversation, 'id', 0)}/{message_id}"


def add_version_buttons(
    view: discord.ui.View,
    *,
    row: int,
    newer_url: str,
    tenant_id: uuid.UUID,
    row_id: uuid.UUID,
    version_no: int,
    name: str | None = None,
) -> discord.ui.View:
    """An older version's pair on `row`: a link to the newer copy, and its Get button."""
    view.add_item(
        discord.ui.Button(
            label=newer_label(name), style=discord.ButtonStyle.link, url=newer_url, row=row
        )
    )
    button = VersionButton(
        tenant_id=str(tenant_id), row_id=str(row_id), label=get_label(version_no, name)
    )
    button.row = row
    view.add_item(button)
    return view


class VersionButton(
    discord.ui.DynamicItem[discord.ui.Button[discord.ui.View]], template=CUSTOM_ID_TEMPLATE
):
    """ "Get version N" on an older message: its ids are all a press needs, after a restart too."""

    def __init__(self, *, tenant_id: str, row_id: str, label: str = "Get version") -> None:
        super().__init__(
            discord.ui.Button(
                label=label,
                style=discord.ButtonStyle.secondary,
                custom_id=version_custom_id(tenant_id, row_id),
            )
        )
        self.tenant_id, self.row_id = tenant_id, row_id

    @classmethod
    async def from_custom_id(  # type: ignore[override]  # discord.py's ClientT is a free TypeVar
        cls,
        interaction: discord.Interaction[commands.Bot],
        item: discord.ui.Item[Any],
        match: re.Match[str],
        /,
    ) -> Self:
        return cls(tenant_id=match["tenant_id"], row_id=match["row_id"])

    async def callback(  # type: ignore[override]  # see from_custom_id
        self, interaction: discord.Interaction[commands.Bot]
    ) -> None:
        # Deferred first: reading the bytes never loses the press to the 3-second window.
        await acknowledge(interaction)
        try:
            await hand_back(interaction, uuid.UUID(self.tenant_id), uuid.UUID(self.row_id))
        except Exception as err:  # dynamic-item dispatch swallows anything raised here
            log.exception("discord.document_versions.press_failed", err_type=type(err).__name__)
            await tell_presser(interaction, _FAILED)


async def hand_back(
    interaction: discord.Interaction[Any], tenant_id: uuid.UUID, row_id: uuid.UUID
) -> None:
    """Send the presser the version the button names: in a server only they get it.

    Anyone who sees the message could open its file before; they still can. The version
    must belong to this server and this conversation.
    """
    runtime = interaction.client.runtime
    guild_id = interaction.guild_id
    same_place = guild_id is None or (
        derive_tenant_uuid(platform="discord", workspace_id=str(guild_id)) == tenant_id
    )
    found = None
    if same_place:
        async with runtime.sessionmaker() as session:
            found = await store.stored_version(session, tenant_id=tenant_id, row_id=row_id)
    if found is None or found.channel_id != str(interaction.channel_id) or found.content is None:
        await tell_presser(interaction, GONE)
        return
    file = discord.File(io.BytesIO(found.content), filename=found.filename)
    if pressed_in_dm(interaction) is not None:
        # A file the person asked for, in a conversation of their own: an ordinary message.
        await interaction.followup.send(file=file)
    else:
        await interaction.followup.send(file=file, ephemeral=True)


@dataclass(frozen=True)
class SweepOwner:
    """Whose files a sweep delivers: the tenant they are recorded under, and whether a
    person started the turn. Only a person's turn may replace an older copy: a routine
    or a wake that sends a file again sends a new issue, not a new version."""

    tenant_id: uuid.UUID
    person_started: bool


def started_by_person(admission: Admission) -> bool:
    """A person's message or click started this turn (`human_invocation`)."""
    grant = admission.grant
    return grant is not None and grant.human_invocation


@dataclass(frozen=True)
class _Landed:
    message: discord.Message
    attachment_id: int | None
    filename: str
    shown: str
    content_type: str
    size_bytes: int


class _Skip(Exception):
    """The fold stops before the older message changes; `reason` is logged."""


class DocumentVersions:
    """Records each file one sweep delivered, then folds older copies of the same documents.

    One instance per sweep: its `batch` is the sweep's `delivery_batch`. `landed` notes
    a delivered file during the sweep; `settle` records and folds them once the sweep
    is over and never raises.
    """

    def __init__(
        self,
        *,
        sessions: async_sessionmaker[AsyncSession],
        settings: Settings | None,
        client: discord.Client,
        tenant_id: uuid.UUID,
        conversation: discord.Thread | discord.DMChannel,
        session_id: str,
        requester_id: int | None,
        person_started: bool,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._sessions = sessions
        self._settings = settings
        self._client = client
        self._tenant_id = tenant_id
        self._conversation = conversation
        self._session_id = session_id
        self._requester_id = requester_id
        self._person_started = person_started
        self._clock = clock
        self._batch: uuid.UUID | None = None
        self._landed: list[_Landed] = []

    @property
    def batch(self) -> uuid.UUID:
        """The sweep's `delivery_batch`, made with its first record: a sweep that delivers
        nothing, as most turns do, has none."""
        if self._batch is None:
            self._batch = uuid.uuid4()
        return self._batch

    def landed(
        self,
        message: discord.Message,
        attachment_id: int | None,
        *,
        filename: str,
        shown: str,
        content_type: str,
        size_bytes: int,
    ) -> None:
        self._landed.append(
            _Landed(message, attachment_id, filename, shown, content_type, size_bytes)
        )

    async def settle(self) -> None:
        """Record and fold each delivered file in order; a failure stays with its file."""
        landed, self._landed = self._landed, []
        for item in landed:
            try:
                await self._record_and_fold(item)
            except Exception as exc:  # named boundary: the file is delivered, whatever happens here
                log.warning(
                    "discord.document_versions.failed",
                    session_id=self._session_id,
                    channel_id=self._conversation.id,
                    error_type=type(exc).__name__,
                )

    @property
    def _channel_id(self) -> str:
        return str(self._conversation.id)

    async def _record_and_fold(self, item: _Landed) -> None:
        async with self._sessions.begin() as session:
            new = await store.record_delivery(
                session,
                NewDelivery(
                    tenant_id=self._tenant_id,
                    platform="discord",
                    channel_id=self._channel_id,
                    session_id=self._session_id,
                    delivery_batch=self.batch,
                    filename=item.shown,
                    document_key=delivered_document_key(item.filename, item.shown),
                    content_type=item.content_type,
                    size_bytes=item.size_bytes,
                    delivered_at=self._clock(),
                    message_id=str(item.message.id),
                    attachment_id=str(item.attachment_id) if item.attachment_id else None,
                    requester_id=str(self._requester_id) if self._requester_id else None,
                ),
            )
        if not self._person_started or new.document_key is None:
            return
        if not await self._feature_on():
            return
        now = self._clock()
        current = await self._current(new.document_key, now)
        stale = [
            row
            for row in current
            if row.fold_state == "folding"
            and row.claimed_at is not None
            and row.claimed_at <= now - CLAIM_STALE_AFTER
        ]
        if stale:
            for row in stale:
                await self._settle_stale(row)
            current = await self._current(new.document_key, now)
        target = fold_target(new.copy, [row.copy for row in current], now=now)
        if target is None:
            return
        old = next(row for row in current if row.id == target.id)
        async with self._sessions.begin() as session:
            claimed_at = await store.claim_fold(
                session, tenant_id=self._tenant_id, row=old, now=self._clock()
            )
        if claimed_at is None:
            # Another fold holds this copy, or edits the same message: leave it be.
            log.info(
                "discord.document_versions.fold_busy",
                session_id=self._session_id,
                message_id=old.message_id,
            )
            return
        await self._fold(old, new, claimed_at)

    async def _current(self, document_key: str, now: datetime) -> list[DeliveredRow]:
        async with self._sessions() as session:
            return await store.current_copies(
                session,
                tenant_id=self._tenant_id,
                platform="discord",
                channel_id=self._channel_id,
                document_key=document_key,
                since=now - FOLD_WINDOW,
            )

    async def _feature_on(self) -> bool:
        found = await place_feature(
            self._sessions,
            self._settings,
            FeaturePlace(self._tenant_id, "discord"),
            "document_versions",
        )
        return found.on

    async def _fold(self, old: DeliveredRow, new: DeliveredRow, claimed_at: datetime) -> None:
        """Take claimed `old`'s file off its message for `new`: bytes first, then the edit."""
        assert old.message_id is not None and old.attachment_id is not None
        try:
            message = await self._conversation.fetch_message(int(old.message_id))
            attachment = next(
                (a for a in message.attachments if str(a.id) == old.attachment_id), None
            )
            if attachment is None:
                raise _Skip("file_gone")
            if not self._ours(message):
                raise _Skip("not_ours")
            if attachment.size > FOLD_MAX_BYTES:
                raise _Skip("too_large")
            view = self._with_buttons(message, old, new)
            content = await attachment.read()
            async with self._sessions.begin() as session:
                kept = await store.keep_content(
                    session,
                    tenant_id=self._tenant_id,
                    row_id=old.id,
                    content=content,
                    claimed_at=claimed_at,
                )
            if not kept:
                raise _Skip("bytes_not_kept")
        except Exception as exc:  # the message is untouched; the copy stays where it was
            reason = str(exc) if isinstance(exc, _Skip) else None
            await self._settle(old, claimed_at, "failed", new=new, reason=reason, exc=exc)
            return
        remaining = [a for a in message.attachments if a.id != attachment.id]
        await _to_the_end(self._edit_and_settle(message, old, new, claimed_at, remaining, view))

    async def _edit_and_settle(
        self,
        message: discord.Message,
        old: DeliveredRow,
        new: DeliveredRow,
        claimed_at: datetime,
        remaining: list[discord.Attachment],
        view: discord.ui.View,
    ) -> None:
        """The edit and its record, as one step: a file never leaves unrecorded."""
        outcome = await self._apply(message, old, new, attachments=remaining, view=view)
        if outcome is None:
            return  # unknown: the claim stays, and goes stale for the next fold to settle
        await self._settle(old, claimed_at, outcome, new=new, reason=outcome)
        if outcome == "folded":
            log.info(
                "output_delivery.folded",
                session_id=self._session_id,
                channel_id=self._conversation.id,
                message_id=old.message_id,
                replaced_by=new.message_id,
                version_no=old.version_no,
            )

    async def _apply(
        self,
        message: discord.Message,
        old: DeliveredRow,
        new: DeliveredRow,
        *,
        attachments: list[discord.Attachment],
        view: discord.ui.View,
    ) -> ClaimOutcome | None:
        """How the edit ended: folded, failed (nothing changed), or None when unknown.

        A message whose file was all it carried may be refused as empty once only buttons
        are left (Discord's 50006, nothing changed): it then gets `EARLIER_TEXT` as text.
        """
        try:
            await self._edit(message, attachments=attachments, view=view)
            return "folded"
        except Exception as exc:  # classified below: refused, empty, or unknown
            failure = exc
        if _empty_message(failure):
            try:
                await self._edit(message, content=EARLIER_TEXT, attachments=attachments, view=view)
                return "folded"
            except Exception as exc:  # classified below, as the first attempt
                failure = exc
        if _refused_before_sending(failure) or _empty_message(failure):
            return "failed"
        return await self._reconcile(message, old, new, failure)

    async def _reconcile(
        self, before: discord.Message, old: DeliveredRow, new: DeliveredRow, exc: Exception
    ) -> ClaimOutcome | None:
        """After an edit whose outcome is unknown: what it did, read from the message.

        The bytes are stored either way. The file still there: failed. Gone with the
        buttons: folded. Gone without them: the buttons are added once more, else
        removed. An unreadable message: None, and the claim is left to go stale.
        """
        try:
            after = await self._conversation.fetch_message(before.id)
        except Exception as fetch_exc:  # unreadable: nothing is claimed about the message
            log.warning(
                "discord.document_versions.edit_unknown",
                session_id=self._session_id,
                message_id=before.id,
                error_type=type(fetch_exc).__name__,
            )
            return None
        still_there = any(str(a.id) == old.attachment_id for a in after.attachments)
        log.warning(
            "discord.document_versions.edit_uncertain",
            session_id=self._session_id,
            message_id=before.id,
            error_type=type(exc).__name__,
            file_removed=not still_there,
        )
        if still_there:
            return "failed"
        if _has_button(after, version_custom_id(self._tenant_id, old.id)):
            return "folded"
        try:
            view = self._with_buttons(after, old, new)
        except Exception:  # no room left for the buttons
            return "removed"
        if await self._edit_quietly(after, attachments=list(after.attachments), view=view):
            return "folded"
        return "removed"

    async def _settle_stale(self, row: DeliveredRow) -> None:
        """Settle a claim a cut-off fold left behind, from the message as it stands now."""
        assert row.message_id is not None and row.claimed_at is not None
        try:
            message = await self._conversation.fetch_message(int(row.message_id))
        except discord.NotFound:
            outcome: ClaimOutcome = "removed"  # the message, and its file, are gone
        except Exception as exc:  # unreadable now: the next fold tries again
            log.warning(
                "discord.document_versions.stale_unreadable",
                message_id=row.message_id,
                error_type=type(exc).__name__,
            )
            return
        else:
            if any(str(a.id) == row.attachment_id for a in message.attachments):
                outcome = "none"
            elif _has_button(message, version_custom_id(self._tenant_id, row.id)):
                outcome = "folded"
            else:
                outcome = "removed"
        async with self._sessions.begin() as session:
            await store.settle_claim(
                session,
                tenant_id=self._tenant_id,
                row_id=row.id,
                claimed_at=row.claimed_at,
                outcome=outcome,
                at=self._clock(),
            )
        log.warning(
            "discord.document_versions.stale_claim_settled",
            message_id=row.message_id,
            outcome=outcome,
        )

    def _ours(self, message: discord.Message) -> bool:
        me = self._client.user
        if message.webhook_id is not None:
            return (
                self._client.application_id is not None
                and message.application_id == self._client.application_id
            )
        return me is not None and message.author.id == me.id

    def _with_buttons(
        self, message: discord.Message, old: DeliveredRow, new: DeliveredRow
    ) -> discord.ui.View:
        """The message's own components, then this version's two buttons on a row of their own.

        A message that already carries a version's buttons holds another document too, so
        this pair names its file. Raises when the message has no room or is a layout.
        """
        if message.flags.components_v2:
            raise _Skip("layout_message")
        view = discord.ui.View.from_message(message, timeout=None)
        rows = len(message.components)
        if rows >= _MAX_ROWS:
            raise _Skip("no_room")
        assert new.message_id is not None
        return add_version_buttons(
            view,
            row=rows,
            newer_url=jump_url(self._conversation, int(new.message_id)),
            tenant_id=self._tenant_id,
            row_id=old.id,
            version_no=old.version_no,
            name=old.filename if _has_any_version_button(message) else None,
        )

    async def _edit(self, message: discord.Message, **kwargs: Any) -> None:  # noqa: ANN401
        """Edit an own message in place: a webhook answer through its webhook, never reposted."""
        transport = DiscordPostTransport(
            self._client,
            self._conversation,
            name=message.author.name,
            avatar_url=None,
            builtin=False,
            identity_enabled=False,
        )
        await transport.edit(message, _allow_replacement=False, **kwargs)

    async def _edit_quietly(self, message: discord.Message, **kwargs: Any) -> bool:  # noqa: ANN401
        try:
            await self._edit(message, **kwargs)
        except Exception as exc:  # the caller records what that leaves
            log.warning(
                "discord.document_versions.retry_failed",
                session_id=self._session_id,
                message_id=message.id,
                error_type=type(exc).__name__,
            )
            return False
        return True

    async def _settle(
        self,
        old: DeliveredRow,
        claimed_at: datetime,
        outcome: ClaimOutcome,
        *,
        new: DeliveredRow,
        reason: str | None,
        exc: BaseException | None = None,
    ) -> None:
        if outcome != "folded":
            log.warning(
                "discord.document_versions.fold_failed",
                session_id=self._session_id,
                message_id=old.message_id,
                reason=reason,
                error_type=type(exc).__name__ if exc is not None else None,
            )
        async with self._sessions.begin() as session:
            held = await store.settle_claim(
                session,
                tenant_id=self._tenant_id,
                row_id=old.id,
                claimed_at=claimed_at,
                outcome=outcome,
                at=self._clock(),
                by=new.id,
            )
        if not held:
            log.warning(
                "discord.document_versions.claim_lost",
                session_id=self._session_id,
                message_id=old.message_id,
                outcome=outcome,
            )


async def _to_the_end(work: Coroutine[Any, Any, None]) -> None:
    """Run `work` to its end even when the caller is cancelled, then pass the cancel on.

    A cancel between an applied edit and its record would leave a file off its message
    with its copy still current for good.
    """
    task = asyncio.ensure_future(work)
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        while not task.done():
            try:
                await asyncio.shield(task)
            except BaseException:  # another cancel, or the work's own end: wait on
                continue
        if not task.cancelled() and task.exception() is not None:
            log.warning(
                "discord.document_versions.cancelled_fold_failed",
                error_type=type(task.exception()).__name__,
            )
        raise


def _empty_message(exc: Exception) -> bool:
    return isinstance(exc, discord.HTTPException) and exc.code == _EMPTY_MESSAGE


def _refused_before_sending(exc: Exception) -> bool:
    """The transport's own refusal, with no HTTP error behind it: nothing reached Discord."""
    return isinstance(exc, discord.ClientException) and exc.__cause__ is None


def _buttons(message: discord.Message) -> list[str]:
    found: list[str] = []
    for component in message.components:
        children = getattr(component, "children", None) or [component]
        found.extend(
            custom_id
            for child in children
            if isinstance(custom_id := getattr(child, "custom_id", None), str)
        )
    return found


def _has_button(message: discord.Message, custom_id: str) -> bool:
    return custom_id in _buttons(message)


def _has_any_version_button(message: discord.Message) -> bool:
    template = re.compile(CUSTOM_ID_TEMPLATE)
    return any(template.fullmatch(custom_id) for custom_id in _buttons(message))
