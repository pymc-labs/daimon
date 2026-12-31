"""One conversation's model pick as a chat card shows it: the choices, then the outcome.

Slack and Teams share these; Discord `/model` runs the same core call (`pick_thread`).
A pick is kept at once; the note says what is off on the new provider, if anything.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

from daimon.core import backend_capture, channel_backend
from daimon.core.authz import build_subject
from daimon.core.config import load_turn_settings
from daimon.core.errors import DaimonError
from daimon.core.model_switch import SELECT_LIMIT, SwitchRefusal
from daimon.core.models_catalog import priced_label
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.thread_model_switch import (
    ThreadPick,
    pick_thread,
    pick_value,
    thread_model_picker,
    thread_pick_for,
)
from daimon.core.thread_models import ThreadModelChange, choose_thread_model
from sqlalchemy.exc import SQLAlchemyError

if TYPE_CHECKING:
    import uuid

    from anthropic import AsyncAnthropic
    from daimon.core.config import Settings
    from daimon.core.scope import DeploymentDefault
    from daimon.core.stores.domain import Platform
    from daimon.core.turn.deps import TurnDeps
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NO_AGENT: Final = "No agent answers in this conversation yet."
NOTHING_CHANGED: Final = "Nothing changed."


@dataclass(frozen=True)
class ThreadOption:
    """One entry of the model select."""

    label: str
    value: str
    #: The provider heading a long list is grouped under.
    group: str | None = None


@dataclass(frozen=True)
class ThreadOptions:
    """The model select: what fits it, and whether the catalog is longer than that."""

    options: tuple[ThreadOption, ...]
    #: True when a search can reach models the select does not show.
    more: bool = False


LEGACY_OPTIONS: Final = (
    ThreadOption("Opus", "opus"),
    ThreadOption("Sonnet", "sonnet"),
    ThreadOption("Haiku", "haiku"),
    ThreadOption("Agent default", "default"),
)


async def thread_actor(
    *,
    turn_deps: TurnDeps | None,
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings | None,
    tenant_id: uuid.UUID,
    platform: Platform,
    user_id: str,
    admin: bool,
) -> tuple[channel_backend.BackendActor, channel_backend.AgentBackendService]:
    """Who picks, and the backend service that previews and keeps their pick."""
    async with sessionmaker() as session:
        principal = await get_or_create_platform_principal(
            session, tenant_id=tenant_id, platform=platform, external_id=user_id
        )
        await session.commit()
    subject = build_subject(is_admin=admin, platform_user_id=user_id)
    actor = channel_backend.BackendActor(
        tenant_id=tenant_id, account_id=principal.account_id, subject=subject
    )
    service = channel_backend.make_backend_service(
        sessionmaker,
        settings.turn if settings is not None else load_turn_settings(),
        capture_source=backend_capture.for_agent(
            turn_deps, account_id=principal.account_id, subject=subject
        ),
        deployment=settings,
    )
    return actor, service


async def build_thread_pick(
    *,
    turn_deps: TurnDeps | None,
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    settings: Settings,
    default: DeploymentDefault,
    tenant_id: uuid.UUID,
    platform: Platform,
    user_id: str,
    admin: bool,
    channel_id: str,
    conversation_id: str,
) -> ThreadPick | None:
    """The pick for the agent answering in this conversation; None when none answers."""
    actor, service = await thread_actor(
        turn_deps=turn_deps,
        sessionmaker=sessionmaker,
        settings=settings,
        tenant_id=tenant_id,
        platform=platform,
        user_id=user_id,
        admin=admin,
    )
    return await thread_pick_for(
        service=service,
        anthropic=anthropic,
        sessionmaker=sessionmaker,
        settings=settings,
        default=default,
        actor=actor,
        platform=platform,
        channel_id=channel_id,
        thread_id=conversation_id,
        platform_user_id=user_id,
    )


async def thread_options(
    settings: Settings, pick: ThreadPick | None, *, limit: int = SELECT_LIMIT, query: str = ""
) -> ThreadOptions:
    """The model select of at most `limit` options: the catalog models matching `query`
    (`ModelPicker.limited`) with prices where provider choice is on, then the agent's own.
    Else the words."""
    if pick is None or not channel_backend.backend_selection_enabled(settings.turn):
        return ThreadOptions(LEGACY_OPTIONS)
    try:
        picker = await thread_model_picker(pick)
    except (DaimonError, SQLAlchemyError):
        return ThreadOptions(LEGACY_OPTIONS)
    room = limit - 1
    offered = tuple(
        ThreadOption(priced_label(c.label, c.price) if c.price else c.label, c.value, c.group)
        for c in picker.limited(room, query)
    )
    return ThreadOptions((*offered, LEGACY_OPTIONS[-1]), more=len(picker.choices) > room)


async def pick_thread_model(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    pick: ThreadPick | None,
    tenant_id: uuid.UUID,
    platform: str,
    conversation_id: str,
    choice: str,
    admin: bool,
) -> str:
    """Keep a pick at once; the note to show, or why it was refused."""
    word = choice.strip().lower()
    if word == "default" or not channel_backend.backend_selection_enabled(settings.turn):
        if pick is None and word != "default":
            return NO_AGENT
        change = await choose_thread_model(
            sessionmaker,
            tenant_id=tenant_id,
            platform=platform,
            thread_id=conversation_id,
            choice=choice,
            agent_id=pick.agent.agent_id if pick is not None else None,
        )
        return change.note
    if pick is None:
        return NO_AGENT
    done = await pick_thread(pick, pick_value(choice), thread_id=conversation_id, admin=admin)
    return thread_pick_result(done)


def thread_pick_result(done: ThreadModelChange | SwitchRefusal) -> str:
    """A pick's outcome as a chat shows it: the note, or the refusal. Pure."""
    if isinstance(done, SwitchRefusal):
        return f"{done.line} {NOTHING_CHANGED}"
    return done.note


async def confirm_thread_pick(
    pick: ThreadPick, value: str, *, conversation_id: str, admin: bool
) -> str:
    """Switch on a card posted before picks applied at once: keeps its pick as a new pick would."""
    done = await pick_thread(pick, value, thread_id=conversation_id, admin=admin)
    return thread_pick_result(done)
