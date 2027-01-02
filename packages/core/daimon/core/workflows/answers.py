"""Answers to workflow asks from chat, decided by `waits.decide_wait` as the inbox does.

`claim_reply` runs before a chat message is admitted as a turn: a message in the thread
an ask opened, or an explicit reply to an ask, is that ask's answer (or a refusal, or a
hint); anything else returns None and goes on as ordinary chat. `press` is an ask's
buttons and its answer form. A person answers as their linked account; a refusal says
why and who can help, at most `REFUSALS_PER_WAIT` times a wait.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final, Literal, cast

import anthropic
import structlog
from anthropic import AsyncAnthropic
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.config import Settings
from daimon.core.mux_backend import managed_agents
from daimon.core.mux_compat import legacy_call
from daimon.core.routine_files import MAX_FILES, RoutineFile
from daimon.core.stores import (
    web_identities,
    workflow_deliveries,
    workflow_runs,
    workflow_waits,
    workflows,
)
from daimon.core.stores.accounts import get_account
from daimon.core.stores.domain import Role
from daimon.core.stores.file_uploads import MAX_UPLOAD_BYTES
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.workflow_deliveries import DeliveryRow
from daimon.core.stores.workflow_run_events import NewEvent, append_events, list_events
from daimon.core.stores.workflow_waits import Wait, WaitPost
from daimon.core.workflows import asks, waits
from daimon.core.workflows.access import Who
from daimon.core.workflows.asks import Box, box_of
from daimon.core.workflows.runs import Sessions
from daimon.core.workflows.views import people_of
from mux.contracts.ids import Scope
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession

__all__ = [
    "ASK_ACTION",
    "MAX_FILE_BYTES",
    "MAX_FILES",
    "NOT_SAVED",
    "REFUSALS_PER_WAIT",
    "AskForm",
    "Attachment",
    "Button",
    "Claimed",
    "Ingest",
    "Reply",
    "action_id",
    "ask_form",
    "buttons",
    "claim_reply",
    "form_answer",
    "form_of",
    "ingest_files",
    "parse_action",
    "press",
]

Chat = Literal["discord", "slack", "teams"]
#: Button ids: `wfa:<wait id>:<route>`; the route `answer` opens the answer form.
ASK_ACTION: Final = "wfa"
REFUSALS_PER_WAIT: Final = 3
_ACTION = re.compile(rf"^{ASK_ACTION}:([0-9a-f-]{{36}}):([\w-]{{1,64}})$")
#: An answer file's ceiling: what an ask's chat posts can carry on again.
MAX_FILE_BYTES: Final = MAX_UPLOAD_BYTES
#: What a press reads when Daimon failed on it.
NOT_SAVED: Final = (
    "Your answer was not saved, because Daimon had a problem. Press the button again in a "
    "minute. If this happens again, tell an admin or an owner."
)
_COUNTED: Final = "Thanks, your answer is counted. More answers are needed."
_COUNTED_BEFORE: Final = "Your answer is already counted. More answers are needed."
_NOT_YOURS: Final = "You can't answer this one."
log = structlog.get_logger(__name__)


def action_id(wait_id: str, route: str) -> str:
    return f"{ASK_ACTION}:{wait_id}:{route}"


def parse_action(custom_id: str) -> tuple[uuid.UUID, str] | None:
    found = _ACTION.match(custom_id)
    return None if found is None else (uuid.UUID(found[1]), found[2])


@dataclass(frozen=True)
class Reply:
    """A chat message that may answer an ask, in platform ids."""

    platform: Chat
    tenant_ids: tuple[uuid.UUID, ...]
    author: str
    message_id: str
    text: str
    #: The thread the message is in, as asks record it (`workflow_wait_posts.thread_id`).
    thread_id: str | None = None
    #: The message it explicitly replies to.
    reply_to: str | None = None
    #: Its attachments as Files API refs, fetched only once it answers; None: it has none.
    files: Ingest | None = None
    #: When it was sent, for one read back later: an earlier ask may have refused it, and it
    #: must not decide one that was opened after it. None: it is new.
    sent_at: datetime | None = None
    #: Its words were changed since: what it answered before says nothing about them.
    edited: bool = False

    @property
    def key(self) -> str:
        """What its answer is recorded under, once."""
        return f"{self.platform}:{self.message_id}"


@dataclass(frozen=True)
class Attachment:
    """A file a chat answer carries, downloaded by the adapter."""

    name: str
    mime_type: str
    content: bytes


#: A reply's attachments ingested as Files API refs (`ingest_files`).
Ingest = Callable[[], Awaitable[list[dict[str, JsonValue]]]]


async def ingest_files(
    client: AsyncAnthropic, attachments: Sequence[Attachment]
) -> list[dict[str, JsonValue]]:
    """Upload an answer's files to the Files API, as refs the wait and later steps keep.

    The refs have the shape a step's files have, so asks attach them and the run's files
    route downloads them. A file that fails to upload is left out; the answer stands.
    """
    scope = Scope.legacy_host_authorized(call_site="workflow_answers:ingest_files")
    artifacts = managed_agents(client, scope=scope).artifacts
    refs: list[dict[str, JsonValue]] = []
    for file in attachments[:MAX_FILES]:
        if not 0 < len(file.content) <= MAX_FILE_BYTES:
            continue

        async def body(content: bytes = file.content) -> AsyncIterator[bytes]:
            yield content

        try:
            made = await legacy_call(
                artifacts.upload(
                    scope,
                    body(),
                    filename=file.name,
                    media_type=file.mime_type,
                    key=uuid.uuid4().hex,
                )
            )
        except anthropic.APIError as err:
            log.warning(
                "workflow_answer.file_upload_failed",
                err_type=type(err).__name__,
                causes=backend_refusal_causes(err),
            )
            continue
        refs.append(
            RoutineFile(
                file_id=made.ref.id,
                filename=made.filename or file.name,
                mime_type=made.media_type or file.mime_type,
                size_bytes=made.size_bytes or len(file.content),
            ).model_dump()
        )
    return refs


@dataclass(frozen=True)
class Claimed:
    """What became of a message or press; `text` is for the person, None for silence.
    `update` is the question's own final words when it is over: the edit queued for the
    message pressed or replied to, which the surface may show at once."""

    #: `repeat`: it answered an ask before, and nothing is left to say or do.
    status: Literal["answered", "refused", "hint", "repeat"]
    text: str | None = None
    update: DeliveryRow | None = None


async def _who(
    session: AsyncSession, tenant_id: uuid.UUID, platform: str, author: str
) -> Who | None:
    principal = await find_platform_principal(
        session, tenant_id=tenant_id, platform=platform, external_id=author
    )
    if principal is None or principal.foreign_home_id is not None:
        return None
    account = await get_account(session, principal.account_id)
    if account is None:
        return None
    groups = await web_identities.groups_of_account(
        session, tenant_id=tenant_id, account_id=account.id
    )
    return Who(tenant_id, account.id, admin=account.role is Role.ADMIN, groups=groups)


async def _ask(session: AsyncSession, wait: Wait) -> dict[str, Any]:
    for row in await workflow_deliveries.deliveries_of_wait(session, wait.id):
        if row.kind == "ask" and (found := asks.ask_of(row.payload)) is not None:
            return found
    return {}


async def _helper(session: AsyncSession, wait: Wait) -> str:
    """Who to ask for help: the workflow's owner by name."""
    run = await workflow_runs.get_run(session, wait.run_id)
    workflow = (
        None
        if run is None
        else await workflows.get_workflow(
            session, tenant_id=wait.tenant_id, workflow_id=run.workflow_id
        )
    )
    owner = None if workflow is None else workflow.owner_account_id
    names = await people_of(session, wait.tenant_id, [owner])
    if owner is not None and owner in names:
        return f"Ask {names[owner].name}, who owns this workflow."
    return "Ask the workflow's owner or an admin."


async def _refused(sm: Sessions, wait: Wait, why: str, *, now: datetime) -> Claimed:
    """A refusal in plain words naming who can help; silent once the wait had its share."""
    async with sm.begin() as session:
        earlier = [
            e
            for e in await list_events(session, wait.run_id)
            if e.type == "wait.answer_refused" and e.data.get("id") == str(wait.id)
        ]
        if len(earlier) >= REFUSALS_PER_WAIT:
            # The person hears nothing more; the log keeps what was refused.
            log.info("workflow_ask.refusal_suppressed", wait_id=str(wait.id), why=why)
            return Claimed("refused", None)
        helper = await _helper(session, wait)
        await append_events(
            session,
            run_id=wait.run_id,
            events=[NewEvent("wait.answer_refused", None, {"id": str(wait.id), "why": why})],
            actor="chat",
            at=now,
        )
    return Claimed("refused", f"{why}\n{helper}")


def _routes(ask: dict[str, Any]) -> list[tuple[str, str]]:
    routes = cast("list[dict[str, Any]]", ask.get("routes") or [])
    return [(str(r.get("name")), str(r.get("label"))) for r in routes]


def _from_text(ask: dict[str, Any], text: str) -> waits.Answer | None:
    """A typed answer: any text for a question, else a leading option word and a comment, else
    (with `otherwise`) the reply itself."""
    shape = ask.get("shape")
    if shape in ("text", "question"):
        return waits.Answer(route=waits.ANSWER, values={"text": text}) if text.strip() else None
    if shape not in ("approve", "choice"):
        return None
    routes = _routes(ask)
    # The longest option it starts with, before any option's first word: "yes and post" isn't "yes".
    whole = sorted(((w, r) for r in routes for w in (r[1], r[0])), key=lambda o: -len(o[0]))
    for words, route in [*whole, *((r[1].split(" ")[0], r) for r in routes)]:
        found = re.match(rf"\W*{re.escape(words)}\b\W*(.*)$", text, re.S | re.I)
        if found and not (found[1] and route == asks.ALWAYS_ALLOW):
            return waits.Answer(route=route[0], comment=found[1].strip() or None)
    if ask.get("otherwise") and text.strip():
        return waits.Answer(route=waits.OTHERWISE, values={"text": text.strip()})
    return None


async def _decide(
    sm: Sessions,
    settings: Settings,
    *,
    post: WaitPost,
    wait: Wait,
    platform: Chat,
    author: str,
    answer: waits.Answer,
    key: str,
    now: datetime,
    files: Ingest | None = None,
) -> Claimed:
    async with sm() as session:
        who = await _who(session, wait.tenant_id, platform, author)
    if who is None:
        why = "Only people with a Daimon account here can answer this."
        return await _refused(sm, wait, why, now=now)
    if files is not None:
        # Uploaded only for someone with an account here: a stranger's reply stores nothing.
        answer = answer.model_copy(update={"files": await files()})
    try:
        decided = await waits.decide_wait(
            sm,
            settings,
            who,
            wait.id,
            answer,
            via=platform,
            idempotency_key=key,
            in_thread=_in_thread(post),
            now=now,
        )
        claimed = Claimed("answered", _COUNTED if decided.status == "counted" else None)
    except waits.NotYours as err:
        return await _refused(sm, wait, str(err), now=now)
    except waits.WaitError as err:
        claimed = Claimed("hint", str(err))
    async with sm() as session:
        update = await asks.update_of(
            session, wait.id, channel_id=post.channel_id, message_id=post.message_id
        )
    # Over, by this answer or before it: the question itself says how.
    return claimed if update is None else Claimed(claimed.status, None, update)


@dataclass(frozen=True)
class AskForm:
    """What an ask's answer form asks: one text box, or a form's fields; a reject's reason."""

    title: str
    fields: tuple[Box, ...]


@dataclass(frozen=True)
class Button:
    custom_id: str
    label: str
    primary: bool


def buttons(ask: dict[str, Any]) -> list[Button]:
    """An ask's buttons in order, the primary last: Reply (with `otherwise`) and its options,
    or Answer."""
    wait_id = str(ask.get("wait_id"))
    if ask.get("shape") in ("approve", "choice"):
        named = _routes(ask)
        reply = [Button(action_id(wait_id, waits.OTHERWISE), "Reply", False)]
        return (reply if ask.get("otherwise") else []) + [
            Button(action_id(wait_id, name), label, i == len(named) - 1)
            for i, (name, label) in enumerate(named)
        ]
    return [Button(action_id(wait_id, waits.ANSWER), "Answer", True)]


def form_of(ask: dict[str, Any], route: str) -> AskForm | None:
    """The form `route`'s button opens before it answers, or None when it answers at once."""
    title = str(ask.get("title") or "Answer")[:45]
    if ask.get("shape") == "approve" and route == waits.REJECT:
        return AskForm(title, (Box("comment", "Why are you rejecting it?"),))
    if route == waits.OTHERWISE:
        return AskForm(title, (Box("text", "Your reply"),))
    if route != waits.ANSWER:
        return None
    if ask.get("shape") == "form":
        named = cast("list[dict[str, Any]]", ask.get("fields") or [])
        return AskForm(title, tuple(box_of(f) for f in named))
    return AskForm(title, (Box("text", "Your answer"),))


@dataclass(frozen=True)
class Pressed:
    """A press on an ask's post, in platform ids: the post must match every one."""

    platform: Chat
    #: The tenants the press can come from; None when the ids are global (a Discord DM).
    tenant_ids: tuple[uuid.UUID, ...] | None
    channel_id: str
    message_id: str
    #: The wait the button names (`parse_action`).
    wait_id: uuid.UUID


def _channel(channel_id: str) -> str:
    """Teams names a channel post `<channel>;messageid=<id>`: the channel alone."""
    return channel_id.split(";", 1)[0]


async def _post_pressed(session: AsyncSession, at: Pressed) -> tuple[WaitPost, Wait] | None:
    found = await workflow_waits.posts_by_message(
        session,
        tenant_ids=at.tenant_ids,
        platform=at.platform,
        message_id=at.message_id,
        wait_id=at.wait_id,
    )
    return next((f for f in found if _channel(f[0].channel_id) == _channel(at.channel_id)), None)


async def ask_form(sm: Sessions, *, at: Pressed, route: str) -> AskForm | None:
    """`form_of` the ask pressed `at`."""
    async with sm() as session:
        found = await _post_pressed(session, at)
        ask = {} if found is None else await _ask(session, found[1])
    return form_of(ask, route)


def form_answer(route: str, values: dict[str, str]) -> tuple[dict[str, JsonValue], str | None]:
    """A sent form as `press` takes it: the values, and a reject's reason as its comment."""
    if route == waits.REJECT:
        return {}, values.get("comment")
    return dict(values), None


def _in_thread(post: WaitPost) -> bool:
    """A thread ask (no addressee) is answered by anyone the wait's `thread` token admits."""
    return post.addressee_account_id is None


async def awaits_reply(sm: Sessions, reply: Reply) -> bool:
    """Whether `claim_reply` would take it: an open ask waits where it was written, or it
    answered one before. Decides nothing."""
    if not reply.tenant_ids or (reply.thread_id is None and reply.reply_to is None):
        return False
    async with sm() as session:
        return bool(await _open_posts(session, reply)) or await _answered_before(session, reply)


async def answered_before(sm: Sessions, reply: Reply) -> bool:
    """Whether it answered an ask already. Offers it to none."""
    if not reply.tenant_ids or (reply.thread_id is None and reply.reply_to is None):
        return False
    async with sm() as session:
        return await _answered_before(session, reply)


async def _answered_before(session: AsyncSession, reply: Reply) -> bool:
    """The platform delivered it again, or it was read back: it was an ask's, whatever is open
    now. Asked after `_open_posts`: an answer saved between the two is seen here, where the
    other way round both would miss it."""
    return not reply.edited and await workflow_waits.message_answered(
        session,
        tenant_ids=reply.tenant_ids,
        platform=reply.platform,
        thread_id=reply.thread_id,
        reply_to=reply.reply_to,
        idempotency_key=reply.key,
    )


async def _open_posts(session: AsyncSession, reply: Reply) -> list[tuple[WaitPost, Wait]]:
    """What the reply may be for: none once all that were open when it was sent are over."""
    found = await workflow_waits.list_open_posts_for(
        session,
        tenant_ids=reply.tenant_ids,
        platform=reply.platform,
        thread_id=reply.thread_id,
        reply_to=reply.reply_to,
        sent_at=reply.sent_at,
    )
    return found if any(wait.status == "waiting" for _, wait in found) else []


async def claim_reply(
    sm: Sessions, settings: Settings, reply: Reply, *, now: datetime | None = None
) -> Claimed | None:
    """The ask `reply` answers, decided; None when it answers no open ask."""
    if not reply.tenant_ids or (reply.thread_id is None and reply.reply_to is None):
        return None
    async with sm() as session:
        found = await _open_posts(session, reply)
        if await _answered_before(session, reply):
            return Claimed("repeat")
        if not found:
            return None
        if len(found) > 1:
            # Slack and Teams send no reply_to, so the newest ask would take any answer.
            return Claimed("hint", "Several requests are open here. Use a button, or reply to one.")
        ((post, wait),) = found
        ask = await _ask(session, wait)
    answer = _from_text(ask, reply.text)
    if answer is None:
        hint = (
            "Use the Answer button to fill this in."
            if ask.get("shape") == "form"
            else "Write your answer in words, or use the Answer button."
            if ask.get("shape") in ("text", "question")
            else f"Use a button, or reply {asks.reply_words(_routes(ask))}."
        )
        return Claimed("hint", hint)
    return await _decide(
        sm,
        settings,
        post=post,
        wait=wait,
        platform=reply.platform,
        author=reply.author,
        answer=answer,
        key=reply.key,
        now=now or datetime.now(UTC),
        files=reply.files,
    )


async def press(
    sm: Sessions,
    settings: Settings,
    *,
    at: Pressed,
    author: str,
    route: str,
    values: dict[str, JsonValue] | None = None,
    comment: str | None = None,
    now: datetime | None = None,
) -> Claimed:
    """A press of the buttons on the ask pressed `at`, or its answer form sent. A press always
    hears back: words for the person, or the question's own last words (`Claimed.update`)."""
    platform, message_id = at.platform, at.message_id
    async with sm() as session:
        found = await _post_pressed(session, at)
    if found is None:
        return Claimed("hint", "This request is gone.")
    post, wait = found
    answer = waits.Answer(route=route, comment=comment, values=values or {})
    claimed = await _decide(
        sm,
        settings,
        post=post,
        wait=wait,
        platform=platform,
        author=author,
        answer=answer,
        key=f"{platform}:{message_id}:{author}",
        now=now or datetime.now(UTC),
    )
    if claimed.text is None and claimed.update is None:
        if claimed.status == "answered":
            return Claimed("answered", _COUNTED_BEFORE)
        async with sm() as session:
            return Claimed(claimed.status, f"{_NOT_YOURS}\n{await _helper(session, wait)}")
    return claimed
