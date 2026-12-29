"""Message triggers: any chat message in a channel a workflow listens to, tagging Daimon or not.

The bot calls `record_message` for each new message. It only records: an accepted event the
starts loop turns into a run as the live version's publisher, as for a webhook. Nobody
addressed Daimon, so the message still goes to chat, its author gets no row and no answer,
and one that matches nothing leaves no trace. It fires only where the publisher can read.
Nobody sees it fail, so publishing tries it on samples first (`sample_problems`).
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Final

import structlog
from daimon.core.away import AwayKind
from daimon.core.config import Settings
from daimon.core.permissions import channel_permissions
from daimon.core.stores import workflow_triggers as store
from daimon.core.stores import workflows
from daimon.core.stores.access_policy import AccessPolicyUnreadable, load_access_policy
from daimon.core.stores.away import away_in_room
from daimon.core.stores.identity import platform_external_ids
from daimon.core.stores.workflow_triggers import TriggerRow
from daimon.core.workflows import engine, gate, runs
from daimon.core.workflows.ingress import over_rate_limit
from daimon.core.workflows.mentions import Mention
from daimon.core.workflows.preflight import Refusal
from daimon.core.workflows.runs import Sessions
from daimon.core.workflows.spec import MessageTrigger, Spec, parse_spec
from daimon.core.workflows.triggers import MappingError, map_inputs, passes
from pydantic import JsonValue
from sqlalchemy import func, select

#: What one expression may cost: they run in the chat bot, which does nothing else meanwhile.
_STEPS: Final = 20_000
log = structlog.get_logger(__name__)


@dataclass(frozen=True)
class SeenMessage:
    """A new message and what the platform says of its room."""

    message: Mention
    #: The people it tags, but not its author or a bot.
    tagged: Sequence[str]
    #: Whether a person (their platform user id) can read the channel now.
    reads: Callable[[str], Awaitable[bool]]
    public_thread: bool = False
    category_id: str | None = None


async def record_message(
    sm: Sessions, settings: Settings, seen: SeenMessage, *, now: datetime
) -> None:
    """Record the message for each trigger it matches; one query when none listens here."""
    said = seen.message
    async with sm() as session:
        listening = await store.chat_triggers_at(
            session,
            kind="message",
            tenant_id=said.tenant_id,
            places=[said.channel_id, *([said.thread_id] if said.thread_id else [])],
        )
        if not listening:
            return
        away = await away_in_room(
            session,
            tenant_id=said.tenant_id,
            platform=said.platform,
            channel_id=said.thread_id or said.channel_id,
            parent_id=said.channel_id if said.thread_id else None,
            public_thread=seen.public_thread,
            user_ids=seen.tagged,
            now=now,
        )
    mentions: list[JsonValue] = [{"id": who, "away": away.get(who)} for who in seen.tagged]
    for trigger in listening:
        # With or without its words: `_record` knows which this channel allows.
        if any(_matches(trigger, said, mentions, now, content=c) for c in (True, False)):
            await _record(sm, settings, trigger, seen, mentions, now)
        await asyncio.sleep(0)  # let the bot answer people between two matches


def sample_problems(spec: Spec, trigger: MessageTrigger, *, now: datetime) -> Iterator[str]:
    """Why a message with only text, or one with many tags and files, would start no run. One
    whose `match` fails for want of a tag or a file is only a message it does not take."""
    away = (AwayKind.AWAY, AwayKind.LIMITED, None)
    for name, count in (("with no tags or files", 0), ("with many tags and files", 200)):
        said = Mention(
            tenant_id=uuid.UUID(int=0),
            platform="discord",
            author="1",
            message_id="2",
            text="Hello",
            channel_id="3",
            files=tuple(f"{n}.pdf" for n in range(count // 20)),
            link="https://discord.com/channels/4/3/2",
        )
        mentions: list[JsonValue] = [{"id": str(n), "away": away[n % 3]} for n in range(count)]
        facts = _facts(trigger.id, said, mentions, content=True)
        problem = None
        try:
            if passes(trigger.match, facts, now=now, steps=_STEPS):
                inputs = _inputs(spec, trigger.inputs, facts, now)
                problem = inputs.message if isinstance(inputs, Refusal) else None
        except MappingError as err:
            problem = str(err) if count else None
        if problem is not None:
            yield f"A message {name} starts no run: {problem}"


def _facts(
    trigger_id: str, said: Mention, mentions: list[JsonValue], *, content: bool
) -> dict[str, JsonValue]:
    """What `match` and `inputs` read. `content`: with the text and files."""
    facts = said.context()
    withheld: dict[str, JsonValue] = {} if content else {"text": "", "files": []}
    message = facts["message"]
    assert isinstance(message, dict), "a message is an object"
    return {
        **facts,
        "message": {**message, **withheld, "mentions": mentions},
        "trigger": {"id": trigger_id},
    }


def _matches(
    trigger: TriggerRow,
    said: Mention,
    mentions: list[JsonValue],
    now: datetime,
    *,
    content: bool,
) -> bool:
    facts = _facts(trigger.trigger_key, said, mentions, content=content)
    try:
        return passes((trigger.live or {}).get("match"), facts, now=now, steps=_STEPS)
    except MappingError:
        return False


def _inputs(
    spec: Spec, mapping: JsonValue, facts: dict[str, JsonValue], now: datetime
) -> dict[str, JsonValue] | Refusal:
    """The run's inputs, or what is wrong with them."""
    if mapping is None:  # only what the workflow takes: the text is kept nowhere it did not ask for
        takes = spec.inputs.properties if spec.inputs else {}
        given = {k: facts[k] for k in ("message", "thread") if k in takes}
    else:
        try:
            given = map_inputs(mapping, facts, now=now, steps=_STEPS)
        except MappingError as err:
            return Refusal("mapping", str(err))
    inputs, problems = engine.resolve_inputs(spec, given)
    return Refusal("invalid_inputs", problems[0]) if problems else inputs


async def _record(
    sm: Sessions,
    settings: Settings,
    trigger: TriggerRow,
    seen: SeenMessage,
    mentions: list[JsonValue],
    now: datetime,
) -> None:
    said = seen.message
    features = await gate.home_features(sm, settings, trigger.tenant_id, trigger.workflow_id)
    if features is None or not (features.enabled and features.messages):
        return
    async with sm() as session:
        workflow = await workflows.get_workflow(
            session, tenant_id=trigger.tenant_id, workflow_id=trigger.workflow_id
        )
        live = (
            None
            if workflow is None or workflow.live_version is None
            else await workflows.get_version(
                session,
                tenant_id=trigger.tenant_id,
                workflow_id=workflow.id,
                number=workflow.live_version,
            )
        )
        if live is None or live.maker_account_id is None:
            return
        publisher = await platform_external_ids(
            session,
            tenant_id=trigger.tenant_id,
            platform=said.platform,
            account_ids=[live.maker_account_id],
        )
    # With no session open: it may ask the platform.
    if not (who := publisher.get(live.maker_account_id)) or not await seen.reads(who):
        log.info("workflow_message.unread", trigger_id=str(trigger.id))
        return
    async with sm.begin() as session:
        try:
            policy = await load_access_policy(session, tenant_id=trigger.tenant_id)
        except AccessPolicyUnreadable:
            return
        # A channel kept to its own agents: nobody addressed Daimon, so its words stay there.
        content = not channel_permissions(
            policy,
            channel_id=said.thread_id or said.channel_id,
            parent_channel_id=said.channel_id if said.thread_id else None,
            category_id=seen.category_id,
        ).keeps_content
        if not _matches(trigger, said, mentions, now, content=content):
            return
        if await over_rate_limit(session, settings, trigger, now):
            await store.note_rate_limited(session, trigger=trigger, now=now, test=False)
            log.info("workflow_message.rate_limited", trigger_id=str(trigger.id))
            return
        facts = _facts(trigger.trigger_key, said, mentions, content=content)
        inputs = _inputs(parse_spec(live.spec), (trigger.live or {}).get("inputs"), facts, now)
        refused = inputs if isinstance(inputs, Refusal) else None
        event, first = await store.record_event(
            session,
            trigger=trigger,
            status="rejected" if refused else "accepted",
            received_at=now,
            delivery_id=f"{said.platform}:{said.message_id}",
            verified=True,
            reason=refused.reason if refused else None,
            payload={"origin": said.origin()},
            inputs=None if isinstance(inputs, Refusal) else inputs,
        )
        if first is not None:
            return
        if refused is None:
            await session.execute(select(func.pg_notify(runs.START_CHANNEL, "message")))
            return
        log.warning(
            "trigger.refused",
            event_id=str(event.id),
            trigger_id=str(trigger.id),
            workflow_id=str(trigger.workflow_id),
            kind=trigger.kind,
            reason=refused.reason,
        )
        await store.mark_event(
            session, event.id, status="rejected", reason=refused.reason, message=refused.message
        )
