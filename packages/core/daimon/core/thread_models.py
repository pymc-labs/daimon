"""The model a conversation runs on when its people pick one (`/model`, or asking in words).

A conversation (a thread, or a DM) keeps the choice until someone changes it
back; no choice means the agent's own model. It is a session override: the
stored agent never changes, and every other conversation keeps the agent's
model. Admission applies it (`apply_thread_model`), so the session check sees
a different desired model and replaces the session the way it does when an
agent's model is edited, carrying the work over.

A Claude pick is a Managed Agents session override: it names a model and keeps the
agent's effort unless the conversation chose one (`/model`'s effort, which can also be
chosen alone). A pick on another provider, or Claude for an agent that runs
elsewhere, runs through `thread_backend` with the consent `thread_model_switch`
stored. A choice that is no longer allowed falls back to the agent's own model
and the turn says so (`MODEL_FALLBACK_NOTICE`).
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Final, TypedDict, cast

from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsModelConfig
from daimon.core.admin_actions import DelegatedAction
from daimon.core.agent_model_names import model_name
from daimon.core.authz import Action, authorize, build_subject, build_turn_place
from daimon.core.channel_backend import ThreadBackend
from daimon.core.config import Settings
from daimon.core.constants import MODEL_DISPLAY_NAMES
from daimon.core.errors import UserFacingError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.membership import MembershipResolver
from daimon.core.membership_subject import resolve_subject
from daimon.core.model_presets import OPUS_FAST, ModelConfig, ModelSelection, resolve_model
from daimon.core.models_catalog import is_priced_claude_model
from daimon.core.stores import agent_backends, mux_state
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.domain import AgentBackendRevision
from daimon.core.stores.thread_models import (
    clear_thread_model,
    get_thread_choice,
    get_thread_consent,
    get_thread_effort,
    get_thread_model_agent,
    set_thread_model,
)
from mux.contracts.config import DEFAULT_BACKEND, ConfigRevision, ResolvedBackend
from mux.contracts.ids import PROVIDERS, ModelRef, Provider
from mux.profiles import fixed_default_model, open_models, selectable_models
from mux.profiles.selfhosted import LOOP
from mux.state.store import ConfigRevisionConflict
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.selfhosted_models import ModelOffer

# What someone can pick, by the word they would use. "default" is the agent's own.
THREAD_MODEL_CHOICES: Final[Mapping[str, str]] = {
    "fable": "claude-fable-5-2",
    "opus": "claude-opus-5-6",
    "sonnet": "claude-sonnet-5-6",
    "haiku": "claude-haiku-5-5",
}

#: The efforts a conversation can pick, plus "default" for the agent's own.
THREAD_EFFORTS: Final = ("low", "medium", "high", "xhigh", "max")

EFFORT_OFF_CLAUDE: Final = "The effort was not set: this agent doesn't run on Anthropic."


_NO_XHIGH: Final = ("low", "medium", "high", "max")

#: The efforts each Claude model takes, from Anthropic's model documentation. A model
#: not listed (Haiku 4.5 and older, or an id not confirmed) takes none.
_MODEL_EFFORTS: Final[Mapping[str, tuple[str, ...]]] = {
    **dict.fromkeys(
        (
            "claude-fable-5",
            "claude-fable-5-1",
            "claude-fable-5-2",
            "claude-mythos-5-1",
            "claude-mythos-5-2",
            "claude-opus-5-6",
            "claude-opus-5-5",
            "claude-opus-5",
            "claude-opus-4-8",
            "claude-opus-4-7",
            "claude-sonnet-5-6",
            "claude-sonnet-5-5",
            "claude-sonnet-5",
            "claude-haiku-5-5",
        ),
        THREAD_EFFORTS,
    ),
    "claude-opus-4-6": _NO_XHIGH,
    "claude-sonnet-4-6": _NO_XHIGH,
}


def model_efforts(model_id: str) -> tuple[str, ...]:
    """The efforts a Claude model takes; none for a model not confirmed to take any."""
    return _MODEL_EFFORTS.get(model_id, ())


def conversation_efforts(provider: Provider, model_id: str | None) -> tuple[str, ...]:
    """The efforts a conversation on `provider` takes: a Claude model's own, else its profile's.

    OpenAI takes low, medium and high; Gemini runs the agent as its own named agent
    and takes none.
    """
    from daimon.core.agent_catalog import provider_efforts

    if provider == DEFAULT_BACKEND:
        return model_efforts(model_id or "")
    return provider_efforts(provider)


async def thread_efforts(
    session: AsyncSession, tenant_id: uuid.UUID, provider: Provider, model_id: str | None
) -> tuple[str, ...]:
    """`conversation_efforts`, where a self-hosted model's catalog entry decides."""
    if provider == DEFAULT_BACKEND or not open_models(provider):
        return conversation_efforts(provider, model_id)
    from daimon.core.selfhosted_models import load_model_offer, pickable_efforts

    offer = await load_model_offer(session, tenant_id, settings=None, now=datetime.now(UTC))
    return pickable_efforts(offer, provider, model_id)


def effort_refusal(
    provider: Provider, model_id: str | None, takes: tuple[str, ...] | None = None
) -> str:
    """Why `provider` takes no such effort, in words for the person; it names what it takes."""
    from daimon.core.turn.notices import provider_name

    claude = provider == DEFAULT_BACKEND and model_id is not None
    if takes is None:
        takes = conversation_efforts(provider, model_id)
    subject = model_label(model_id or "") if claude else f"{provider_name(provider)} models"
    if not takes:
        return f"{subject} {'doesn' if claude else 'don'}'t take an effort."
    return f"{subject} take{'s' if claude else ''} {', '.join(takes)} only."


MODEL_FALLBACK_NOTICE: Final = (
    "\n<model_notice>The model chosen for this conversation is not available here, so "
    "this reply runs on the agent's own model. Tell the requester that in one plain "
    "sentence before answering.</model_notice>\n"
)


class ThreadModelRefused(UserFacingError):
    """A model this conversation can't be switched to, in words for the person."""


def model_label(model_id: str) -> str:
    """A model id as cards and lists name it: Claude's short name ("Opus 5.5"), another
    provider's full one ("GPT-6 Luna"), a self-hosted model's own ("GLM 5.3 Flash"), and an
    id nobody knows as it is."""
    if model_id in MODEL_DISPLAY_NAMES:
        return MODEL_DISPLAY_NAMES[model_id]
    if "/" in model_id:
        return model_name(ModelRef(provider=LOOP.provider, id=model_id))
    for provider in PROVIDERS:
        if provider != DEFAULT_BACKEND and model_id in selectable_models(provider):
            return model_name(ModelRef(provider=provider, id=model_id))
    return model_id


def resolve_choice(choice: str) -> str | None:
    """The Claude model a choice names (a word, "opus 5.5" or an id), None for the agent's
    default; refuses anything else."""
    word = choice.strip().lower()
    if word == "default":
        return None
    name = word.removeprefix("claude ")
    model_id = THREAD_MODEL_CHOICES.get(word) or next(
        (
            id_
            for id_, label in MODEL_DISPLAY_NAMES.items()
            if id_ != OPUS_FAST and name in (id_, label.lower())
        ),
        None,
    )
    if model_id is None or not is_priced_claude_model(model_id):
        offered = ", ".join((*THREAD_MODEL_CHOICES, "default"))
        raise ThreadModelRefused(
            f"{choice.strip() or 'That'} isn't a model this conversation can use. "
            f"Pick one of: {offered}."
        )
    return model_id


def resolve_effort(effort: str | None) -> tuple[str | None, bool]:
    """The effort a pick names and whether it returns to the agent's own; refuses the unknown."""
    if effort is None or not effort.strip():
        return None, False
    word = effort.strip().lower()
    if word == "default":
        return None, True
    if word not in THREAD_EFFORTS:
        offered = ", ".join((*THREAD_EFFORTS, "default"))
        raise ThreadModelRefused(
            f"{effort.strip()} isn't an effort this conversation can use. Pick one of: {offered}."
        )
    return word, False


def conversation_key(*, channel_id: str, thread_id: str | None, is_dm: bool) -> str | None:
    """The id a conversation's choice is kept under: its thread, or a DM's own channel."""
    if thread_id is not None:
        return thread_id
    return channel_id if is_dm else None


@dataclass(frozen=True, slots=True)
class ThreadModelChange:
    model_id: str | None
    """The model now chosen, None for the agent's own."""
    note: str
    """What to tell the person: the change, then anything off on the new provider."""
    effort: str | None = None
    """The effort now chosen, None for the agent's own."""


async def choose_thread_model(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    choice: str | None = None,
    effort: str | None = None,
    agent_provider: Provider | None = None,
    agent_model: str | None = None,
    agent_id: uuid.UUID | None = None,
) -> ThreadModelChange:
    """Keep `choice` and/or `effort` for this conversation; refuses before any write.

    A pick without a model keeps the one already chosen, and one without an effort
    keeps that. "default" returns the model (or, for the effort, the effort) to the
    agent's own; "default" alone clears both. `agent_provider` is where the agent runs
    when the conversation chose no model, and `agent_model` its model there: the effort
    must suit them.
    """
    if choice is None and effort is None:
        raise ThreadModelRefused("Pick a model, an effort, or both.")
    model_id = resolve_choice(choice) if choice is not None else None
    chosen, reset = resolve_effort(effort)
    if agent_id is None and (model_id is not None or chosen is not None or reset):
        raise ThreadModelRefused("This conversation has no answering agent to own that choice.")
    async with sessionmaker.begin() as session:
        if chosen is not None:
            running = (
                ModelRef(provider=DEFAULT_BACKEND, id=model_id) if model_id is not None else None
            )
            if running is None and choice is None:
                running = await get_thread_choice(
                    session, tenant_id=tenant_id, platform=platform, thread_id=thread_id
                )
            provider = running.provider if running is not None else agent_provider
            if provider is not None:
                model_of = running.id if running else agent_model
                takes = await thread_efforts(session, tenant_id, provider, model_of)
                if chosen not in takes:
                    raise ThreadModelRefused(effort_refusal(provider, model_of, takes))
        if choice is not None and model_id is None:
            await clear_thread_model(
                session, tenant_id=tenant_id, platform=platform, thread_id=thread_id
            )
        if model_id is not None or chosen is not None or reset:
            await set_thread_model(
                session,
                tenant_id=tenant_id,
                platform=platform,
                thread_id=thread_id,
                model=model_id,
                effort=chosen,
                reset_effort=reset,
                agent_id=agent_id,
            )
        current = await get_thread_choice(
            session, tenant_id=tenant_id, platform=platform, thread_id=thread_id
        )
        kept = await get_thread_effort(
            session, tenant_id=tenant_id, platform=platform, thread_id=thread_id
        )
        shown = current or _agent_ref(agent_provider, agent_model)
        takes = (
            await thread_efforts(session, tenant_id, shown.provider, shown.id)
            if shown is not None
            else ()
        )
    kept = _shown_effort(shown, kept, takes)
    return ThreadModelChange(
        model_id=current.id if current is not None else None,
        note=_change_note(current, kept),
        effort=kept,
    )


def _agent_ref(provider: Provider | None, model: str | None = None) -> ModelRef | None:
    """The agent's provider and model, for the effort it takes."""
    return None if provider is None else ModelRef(provider=provider, id=model or "")


def _shown_effort(model: ModelRef | None, effort: str | None, takes: tuple[str, ...]) -> str | None:
    """The stored effort, only where the model it runs on takes it."""
    if effort is None or model is None:
        return effort
    return effort if effort in takes else None


def _change_note(model: ModelRef | None, effort: str | None) -> str:
    if model is None and effort is None:
        return "This conversation is back on the agent's own model from the next reply."
    return f"This conversation runs on {_running(model, effort)} from the next reply."


def _running(model: ModelRef | None, effort: str | None) -> str:
    name = chosen_label(model) if model is not None and model.id else "the agent's own model"
    return name if effort is None else f"{name} at {effort} effort"


async def describe_thread_model(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
) -> str:
    async with sessionmaker() as session:
        choice = await get_thread_choice(
            session, tenant_id=tenant_id, platform=platform, thread_id=thread_id
        )
        effort = await get_thread_effort(
            session, tenant_id=tenant_id, platform=platform, thread_id=thread_id
        )
        takes = (
            await thread_efforts(session, tenant_id, choice.provider, choice.id)
            if choice is not None
            else ()
        )
    effort = _shown_effort(choice, effort, takes)
    if choice is None and effort is None:
        return "This conversation runs on the agent's own model."
    name = chosen_label(choice) if choice is not None else "the agent's own model"
    return f"This conversation runs on {name if effort is None else f'{name} at {effort} effort'}."


def chosen_label(choice: ModelRef) -> str:
    """A chosen model's name; another provider's model names its provider too."""
    if choice.provider == DEFAULT_BACKEND:
        return model_label(choice.id)
    return model_name(choice)


async def may_choose_thread_model(
    sessionmaker: async_sessionmaker[AsyncSession],
    resolver: MembershipResolver | None,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    user_id: str,
    is_admin: bool,
    channel_id: str,
    thread_id: str,
    category_id: str | None = None,
    category_unresolved: bool = False,
) -> bool:
    """Whether this person may start a turn in the conversation, as admission decides it."""
    async with sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
    subject = build_subject(is_admin=is_admin, platform_user_id=user_id)
    if platform == "discord" and (policy.invoker_role_ids or resolver is not None):
        subject = await resolve_subject(
            sessionmaker,
            resolver,
            tenant_id=tenant_id,
            user_id=user_id,
            action=DelegatedAction.MODEL,
        )
        if subject.verified_membership is not True:
            return False
    place = build_turn_place(
        channel_id=channel_id,
        thread_id=thread_id,
        category_id=category_id,
        category_unresolved=category_unresolved,
    )
    return bool(authorize(policy, subject=subject, action=Action.START_TURN, place=place))


def agent_effort(agent: BetaManagedAgentsAgent) -> str | None:
    """The effort the agent's own model runs at. Managed Agents answers with an object, and
    fills in the model's default when none was sent."""
    effort: object = (agent.model.model_extra or {}).get("effort")
    if isinstance(effort, Mapping):
        effort = cast("Mapping[str, object]", effort).get("type")
    return effort if isinstance(effort, str) else None


def keep_effort(agent: BetaManagedAgentsAgent, model: ModelSelection) -> ModelSelection:
    """`model` at the effort the agent runs at now, unless it names one: a model sent without
    an effort goes to its own default, which can be lower (Sonnet 5.6's is)."""
    resolved = resolve_model(model)
    config: ModelConfig = {"id": resolved} if isinstance(resolved, str) else resolved
    kept = agent_effort(agent)
    if "effort" in config or kept not in model_efforts(config["id"]):
        return model
    return cast(ModelConfig, {**config, "effort": kept})


def sent_effort(
    agent: BetaManagedAgentsAgent, model_override: str, chosen: str | None
) -> str | None:
    """The effort a session on `model_override` is created with: the chosen, else the agent's."""
    kept = chosen or agent_effort(agent)
    return kept if kept in model_efforts(model_override) else None


def with_model_override(
    agent: BetaManagedAgentsAgent, model_override: str | None, effort: str | None = None
) -> BetaManagedAgentsAgent:
    """The agent as a turn runs it: the stored agent with the conversation's model, if any.

    The agent's effort carries over to the picked model unless the conversation chose
    one, and is dropped where the model takes none. Its speed carries over only when no
    model was picked: a pick is its own choice, even of the agent's model.
    """
    if model_override is None and effort is None:
        return agent
    model_id = model_override or agent.model.id
    speed = agent.model.speed if model_override is None else "standard"
    kept = effort or agent_effort(agent)
    if kept is not None and kept not in model_efforts(model_id):
        kept = None
    extra = {} if kept is None else {"effort": kept}
    return agent.model_copy(
        update={"model": BetaManagedAgentsModelConfig(id=model_id, speed=speed, **extra)}
    )


class _ThreadKey(TypedDict):
    tenant_id: uuid.UUID
    platform: str
    thread_id: str


@dataclass(frozen=True, slots=True)
class AppliedThreadModel:
    agent: BetaManagedAgentsAgent
    """The agent as this turn runs it: the chosen model in place of its own."""
    model_override: str | None
    """The id the session is created with, None when the agent's own model runs."""
    model_effort: str | None
    """The effort it is created with: the conversation's, else the agent's own."""
    fell_back: bool
    """A choice was kept but can't run here, so the agent's own model does."""


def _consented(model: ModelRef, provider: str | None, picked: str | None) -> bool:
    return model.provider == provider and model.id == (
        picked or fixed_default_model(model.provider)
    )


async def thread_backend(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    conversation_id: str | None,
    agent_id: uuid.UUID,
    daimon_record: bool,
) -> ThreadBackend | None:
    """This conversation's choice as `resolve_turn_backend`'s thread tier, if it has one.

    A pick off the agent's provider runs only with this agent's consent for it, so a
    Claude pick moves a non-Claude agent only when one was confirmed. Without one the
    turn runs the agent's own provider and says so. A conversation's effort on a
    provider that takes one (OpenAI) replaces the revision's own: it is a thread
    revision of its own, so the session is selected afresh.
    """
    if conversation_id is None:
        return None
    key = _ThreadKey(tenant_id=tenant_id, platform=platform, thread_id=conversation_id)
    choice = await get_thread_choice(session, **key)
    effort = await get_thread_effort(session, **key)
    if choice is None:
        # No pick: an effort alone still reaches an agent that runs on another provider.
        own = await agent_backends.current(session, tenant_id, agent_id) if effort else None
        return _with_effort(
            conversation_id, own, effort, await _revision_efforts(session, tenant_id, own)
        )
    consent = await get_thread_consent(session, agent_id=agent_id, **key)
    if consent is None:
        return None
    if choice.provider == DEFAULT_BACKEND:
        claude = consent.backend in (None, DEFAULT_BACKEND) and not daimon_record
        return ThreadBackend(conversation_id, None) if claude else None
    if not _consented(choice, consent.backend, consent.model):
        return None
    takes = await _revision_efforts(session, tenant_id, consent)
    return _with_effort(conversation_id, consent, effort, takes) or ThreadBackend(
        conversation_id, consent
    )


async def _revision_efforts(
    session: AsyncSession, tenant_id: uuid.UUID, revision: AgentBackendRevision | None
) -> tuple[str, ...]:
    if revision is None or revision.backend in (None, DEFAULT_BACKEND):
        return ()
    return await thread_efforts(session, tenant_id, revision.backend, revision.model)


def _with_effort(
    conversation_id: str,
    revision: AgentBackendRevision | None,
    effort: str | None,
    takes: tuple[str, ...],
) -> ThreadBackend | None:
    """The conversation's own run of `revision` at `effort`; None when it changes nothing."""
    if (
        revision is None
        or effort is None
        or revision.backend in (None, DEFAULT_BACKEND)
        or effort not in takes
        or effort == revision.effort
    ):
        return None
    digest = hashlib.sha256(f"{revision.digest}:effort={effort}".encode()).hexdigest()
    return ThreadBackend(
        conversation_id, revision.model_copy(update={"effort": effort, "digest": digest})
    )


def step_selection(offer: ModelOffer, revision: ConfigRevision, model: str) -> ResolvedBackend:
    """`revision` on a workflow step's own `model`, which its provider must offer here
    (`AdmissionDenied`, `model_unavailable`, when not). Its effort stays where `model` takes it."""
    from daimon.core.selfhosted_models import pickable_efforts, pickable_models
    from daimon.core.turn.errors import AdmissionDenied

    if model not in pickable_models(offer, revision.backend):
        raise AdmissionDenied(
            reason="backend_unsupported", cause="model_unavailable", provider=revision.backend
        )
    takes = pickable_efforts(offer, revision.backend, model)
    fields = revision.model_dump(include=set(ResolvedBackend.model_fields))
    effort = revision.effort if revision.effort in takes else None
    return ResolvedBackend.model_validate({**fields, "model": model, "effort": effort})


async def step_revision(
    session: AsyncSession, revision: ConfigRevision, model: str, *, settings: Settings | None
) -> ConfigRevision:
    """The revision a workflow step runs: its lane's on the step's own `model`
    (`step_selection`), stored as one of its own (`mux_state.put_step_revision`). A Claude
    lane's is unchanged: there the step's model is its session's override."""
    if revision.backend == DEFAULT_BACKEND or model == revision.model:
        return revision
    from daimon.core.selfhosted_models import load_model_offer
    from daimon.core.turn.errors import AdmissionDenied

    tenant_id = uuid.UUID(revision.channel.tenant_id)
    offer = await load_model_offer(session, tenant_id, settings=settings, now=datetime.now(UTC))
    try:
        return await mux_state.put_step_revision(
            session, revision, step_selection(offer, revision, model)
        )
    except ConfigRevisionConflict as error:
        raise AdmissionDenied(
            reason="backend_unsupported", cause="preparation_busy", provider=revision.backend
        ) from error


async def apply_thread_model(
    session: AsyncSession,
    *,
    agent: BetaManagedAgentsAgent,
    tenant_id: uuid.UUID,
    platform: str,
    conversation_id: str | None,
    anthropic_backend: bool,
    thread_applied: bool = False,
) -> AppliedThreadModel:
    """The agent a turn in this conversation runs, read fresh for every turn.

    `thread_applied` says the turn already runs another provider's pick through
    `thread_backend`; such a pick is never a session override.
    """
    unchanged = AppliedThreadModel(
        agent=agent, model_override=None, model_effort=None, fell_back=False
    )
    if conversation_id is None:
        return unchanged
    choice = await get_thread_choice(
        session, tenant_id=tenant_id, platform=platform, thread_id=conversation_id
    )
    effort = await get_thread_effort(
        session, tenant_id=tenant_id, platform=platform, thread_id=conversation_id
    )
    if choice is None:
        if effort is None or not anthropic_backend or thread_applied:
            return unchanged
        # Only the effort was chosen: the agent's own model runs at it.
        applied = with_model_override(agent, None, effort)
        if agent_effort(applied) is None:
            return unchanged
        return AppliedThreadModel(
            agent=applied,
            model_override=agent.model.id,
            model_effort=effort,
            fell_back=False,
        )
    picked_for = await get_thread_model_agent(
        session, tenant_id=tenant_id, platform=platform, thread_id=conversation_id
    )
    own_pick = picked_for is None or picked_for == derive_agent_uuid(
        tenant_id=tenant_id, ma_agent_id=agent.id
    )
    if choice.provider != DEFAULT_BACKEND:
        return AppliedThreadModel(
            agent=agent,
            model_override=None,
            model_effort=None,
            fell_back=own_pick and not thread_applied,
        )
    model_id = choice.id
    if not anthropic_backend or not is_priced_claude_model(model_id):
        return AppliedThreadModel(
            agent=agent, model_override=None, model_effort=None, fell_back=own_pick
        )
    applied = with_model_override(agent, model_id, effort)
    return AppliedThreadModel(
        agent=applied,
        model_override=model_id,
        # Only the conversation's own pick is a session identity; the agent's
        # effort that carries over is sent (`sent_effort`) but not recorded.
        model_effort=effort if effort in model_efforts(model_id) else None,
        fell_back=False,
    )
