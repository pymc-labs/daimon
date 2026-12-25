"""Conversational task handoff and fresh start.

Two tools, both called from inside the mention turn that carries the request;
the only extra billed turn is the destination's own answer. Both are authorized the
same way as `set_setup_target`: a trusted `origin_context_id` bound to this
caller, tenant and platform, and a concrete MA agent id — a recreated namesake
has a different id and cannot receive a handoff.

Neither tool writes channel or workspace routing. A handoff binds one thread;
who answers everywhere else is untouched. But the thread then runs as the
destination, with its repo, keys, connectors and memory, so a member may only
hand a thread to an agent of this channel: the one it answers with, one pinned
to it, or one of an isolated channel's own agents. Bringing in any other agent
channels can't be brought in at all. `daimon.core.thread_handoff` decides and
writes the switch under the tenant policy lock.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Literal, cast

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._dm_groups import handoff_dm_groups
from daimon.adapters.mcp.tools._owner import may_own
from daimon.adapters.mcp.tools._rule_view import load_isolation_view
from daimon.adapters.mcp.tools._words import admin_noun
from daimon.adapters.mcp.tools.setup_target import refuse_helper, require_turn_origin
from daimon.core.agent_fork import awaits_its_switch
from daimon.core.authz import Action, build_agent_ref
from daimon.core.continuity.continuation import (
    HANDOFF_PICKUP_SEED,
    MAX_REQUESTED_WORK,
    ContinuationRequest,
    can_start_turn,
    sanitize_requested_work,
)
from daimon.core.continuity.handoff import HandoffRefused, HandoffRefusedInSetupThread
from daimon.core.continuity.messages import render_fresh_start, render_handoff_acknowledged
from daimon.core.continuity.tool_messages import (
    render_tool_refusal_setup_thread,
    render_tool_refusal_unreachable,
    render_tool_unsaved_work_question,
)
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    forked_in,
)
from daimon.core.handoff_context import redact_handoff_summary
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.native_admins import AdminCaller
from daimon.core.relay_scope import agent_has_identity_relay
from daimon.core.security_audit import record_authz_denial
from daimon.core.stores import agent_backends
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.domain import ChatPlatform, TurnOriginRow
from daimon.core.stores.task_continuations import record_continuation
from daimon.core.stores.thread_agent_bindings import set_handoff_summary
from daimon.core.stores.thread_session_lineage import request_fresh_start
from daimon.core.stores.thread_sessions import (
    get_live_thread_session,
    get_thread_session_for_chat_grant,
    set_pending_unsaved_work,
)
from daimon.core.thread_handoff import (
    HandoffCaller,
    HandoffDestination,
    RecordedSession,
    ThreadHandoffRefused,
    hand_over_thread,
    locked_thread_sessions,
    may_carry_work,
    recorded_thread_sessions,
    render_handoff_refused,
)
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from mux.contracts.config import DEFAULT_BACKEND
from pydantic import Field
from sqlalchemy.ext.asyncio import AsyncSession

#: What the model must do with the returned copy. Both tools return final
#: person-facing text, so the model's job is to relay it, not to rewrite it.
_REPLY_VERBATIM = "Reply with `confirmation` verbatim and nothing else."


def _channel_mention(platform: ChatPlatform, channel_id: str) -> str:
    """Render a parent channel id as this platform's channel-link mention.

    Discord and Slack both render `<#id>` as a clickable channel link. Teams has
    no text syntax for one, so it names the place: a 1:1 chat id starts `a:`.
    """
    if platform == "teams":
        return "this chat" if channel_id.startswith("a:") else "this channel"
    return f"<#{channel_id}>"


@dataclass(frozen=True)
class TaskHandoffResult:
    """Result returned from hand_off_task."""

    destination_name: str
    """The agent that answers in this thread from the next message."""
    destination_ma_agent_id: str
    """Its concrete MA id — the identity the handoff was bound to."""
    previous_responder_name: str
    """Who was answering here until now."""
    continuation_recorded: bool
    """True when the destination's first turn was queued: it answers without another message."""
    confirmation: str
    """Final person-facing copy. Relay it verbatim."""
    instruction: str
    """What to do with `confirmation`."""


@dataclass(frozen=True)
class TaskFreshStartResult:
    """Result returned from start_fresh_task."""

    confirmation: str
    """Final person-facing copy. Relay it verbatim."""
    instruction: str
    """What to do with `confirmation`."""


def forked_in_value(origin: TurnOriginRow) -> str:
    """This conversation, as a copy made in it records it (`MA_METADATA_KEY_FORKED_IN`)."""
    return forked_in(origin.platform, origin.parent_channel_id, origin.thread_id)


async def copy_awaiting_its_switch(
    runtime: McpRuntime,
    auth: AuthIdentity,
    origin: TurnOriginRow,
    *,
    ma_agent_id: str,
    metadata: Mapping[str, str] | None,
) -> bool:
    """A copy awaiting its switch to answer this conversation (J1,
    `agent_fork.awaits_its_switch`, which admission asks too)."""
    async with runtime.session_factory() as session:
        return await awaits_its_switch(
            session,
            tenant_id=auth.tenant_id,
            copy_ma_agent_id=ma_agent_id,
            metadata=metadata,
            responder_ma_agent_id=origin.responder_ma_agent_id,
            platform=origin.platform,
            parent_channel_id=origin.parent_channel_id,
            thread_id=origin.thread_id,
        )


class _HandOffChecked(Exception):
    """Rolls back a hand-off that was only checked (`switch="check"`)."""


_RELAY_HANDOFF_REFUSAL = (
    "This agent stays in its channel and keeps no conversation past it, so it can't hand "
    "this task to another agent. Nothing was changed. Do not retry."
)


def _is_relay_agent(runtime: McpRuntime, agent: BetaManagedAgentsAgent | None) -> bool:
    """Whether `agent` has a channel-scoped identity MCP server (`daimon.core.relay_scope`)."""
    public_url = runtime.settings.mcp.public_url
    return agent is not None and agent_has_identity_relay(
        (server.url for server in agent.mcp_servers),
        public_url=None if public_url is None else str(public_url),
        unscoped=runtime.settings.mcp_identity.unscoped_names,
    )


async def _hand_off_task_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin_context_id: str,
    agent_id: str,
    continuation: str | None = None,
    unsaved_work: Literal["copy", "leave"] | None = None,
    keep_provider: bool = False,
    switch: Literal["check", "commit"] | None = None,
    summary: str | None = None,
) -> TaskHandoffResult:
    """Bind this thread's responder to another agent, and queue its first turn when the
    person's own new message asked for the hand-off.

    Every check runs before anything is written, so a refused handoff leaves
    the conversation exactly as it was — including the uncommitted-work
    question, which is a refusal the caller answers and retries.

    `switch` is a confirmed backend switch handing this thread to a copy awaiting
    it (`copy_awaiting_its_switch`): "check" runs every check and writes nothing,
    before the switch; "commit" hands over after it, when the copy is already on
    the provider the switch moves this thread to.
    """
    origin = refuse_helper(await require_turn_origin(runtime, auth, origin_context_id))
    # `require_turn_origin` already refused any non-chat platform.
    platform = cast(ChatPlatform, origin.platform)

    agents = await list_agents_by_tenant(
        runtime.client, tenant_id=auth.tenant_id, records=runtime.session_factory
    )
    # A relay agent (channel turn or DM) hands nothing to anyone: one coarse rule.
    caller_agent = next((a for a in agents if a.id == origin.responder_ma_agent_id), None)
    if (auth.hold is not None and auth.hold.relay) or _is_relay_agent(runtime, caller_agent):
        raise ToolError(_RELAY_HANDOFF_REFUSAL)
    # A thread under an isolated channel hands off only to that channel's own
    # agents; anywhere else, never to them.
    caller = await load_isolation_view(
        runtime, auth, agents=agents, location_channel_id=origin.parent_channel_id
    )
    destination = next((agent for agent in agents if agent.id == agent_id), None)
    if destination is None or not caller.sees_agent(destination):
        raise ToolError(
            "That agent is not here, or it was recreated and has a new id. "
            "Look it up with list_agents and pass the id it reports now. Nothing was changed."
        )
    destination_name = destination.metadata.get(MA_METADATA_KEY_NAME)
    if not destination_name:
        raise ToolError(
            "That agent has no configuration name, so nobody can reach it by name. "
            "Choose a named agent here. Nothing was changed."
        )
    if (
        switch is None
        and not keep_provider
        and await copy_awaiting_its_switch(
            runtime, auth, origin, ma_agent_id=destination.id, metadata=destination.metadata
        )
    ):
        # J1: the switch hands the thread over itself. A hand-off first left the copy
        # answering on the old provider.
        raise ToolError(
            f"{destination_name} is a new copy of you, still on your model provider. If "
            "the person asked for it on another provider, switch it now instead "
            f"(request_agent_backend_switch for {destination_name}): the switch hands "
            "this thread to it, in one step. If the copy should stay on this provider, call "
            "hand_off_task again with keep_provider=true. Nothing was changed."
        )
    named_work = sanitize_requested_work(continuation, echoes=(destination_name,))
    summary = _clean_summary(summary)
    # The destination answers at once only when the person's own new message asked
    # for this hand-off: never for a resumed or queued turn (a hand-off's own first
    # turn among them), a wake, a routine, an agent key or a provider switch.
    starts_turn = (
        switch is None
        and origin.human_invocation is True
        and origin.platform_message_id is not None
        and auth.agent_id is None
    )
    if starts_turn and named_work is not None and auth.platform_user_id is None:
        raise ToolError(
            "Continuing work needs the requester's platform identity, which this "
            "connection does not carry. Ask from the conversation itself."
        )

    summary_space: str | None = None
    async with runtime.session_factory() as session:
        live_session = await get_live_thread_session(
            session,
            tenant_id=auth.tenant_id,
            platform=platform,
            thread_id=origin.thread_id,
            account_id=auth.account_id,
        )
        if summary is not None and platform == "discord":
            source = (
                await get_thread_session_for_chat_grant(
                    session,
                    tenant_id=auth.tenant_id,
                    platform=platform,
                    thread_id=origin.thread_id,
                    account_id=auth.account_id,
                    grant=origin.chat_session_id,
                )
                if origin.chat_session_id is not None
                else None
            )
            if source is not None:
                summary_space = (
                    source.effective_config.space_binding
                    if source.effective_config is not None
                    else None
                )
            else:
                from daimon.core.stores import mux_state
                from daimon.core.thread_release import caller_slot

                slot = caller_slot(
                    tenant_id=auth.tenant_id,
                    platform=platform,
                    channel_id=origin.parent_channel_id,
                    thread_id=origin.thread_id,
                    account_id=auth.account_id,
                )
                binding = await mux_state.get_binding(session, slot)
                if binding is not None:
                    grant = binding.native_refs.get("daimon_chat_session_id")
                    source_matches = origin.chat_session_id == str(origin.id) or (
                        binding.provider == "openai" and grant == origin.chat_session_id
                    )
                    if origin.lease_holder is not None and origin.lease_fence is not None:
                        active = await mux_state.current_lease(session, slot, lock=False)
                        source_matches = (
                            source_matches
                            and not isinstance(active, str)
                            and (active[0].holder, active[0].fence)
                            == (origin.lease_holder, origin.lease_fence)
                        )
                    if source_matches:
                        summary_space = binding.native_refs.get("space_binding")

    # We cannot know whether the checkout is dirty without spending a turn in
    # the session, so the rule is: ask only for a meaningful choice involving loss — when a
    # repo is bound at all, ask once, and let the answer ride the retry. A
    # thread with no repo bound has no uncommitted work to lose and is never
    # interrupted with the question.
    repo = (
        live_session.effective_config.repo_url
        if live_session is not None and live_session.effective_config is not None
        else None
    )

    work = None if named_work is None else named_work[:MAX_REQUESTED_WORK]
    queued_work = (work or HANDOFF_PICKUP_SEED) if starts_turn else None
    request = (
        None
        if queued_work is None or auth.platform_user_id is None
        else ContinuationRequest(
            tenant_id=auth.tenant_id,
            platform=platform,
            parent_channel_id=origin.parent_channel_id,
            thread_id=origin.thread_id,
            requester_account_id=auth.account_id,
            requester_external_user_id=auth.platform_user_id,
            target_ma_agent_id=destination.id,
            target_name=destination_name,
            requested_work=queued_work,
            reason="task_handoff",
            attended=origin.attended,
            idempotency_key=uuid.uuid4(),
        )
    )

    # Queued work reaches only a destination that can read the caller's session.
    admin = AdminCaller(
        platform_user_id=auth.platform_user_id,
        is_server_admin=auth.is_platform_admin,
        role_ids=auth.verified_role_ids,
    )
    recorded = (
        await recorded_thread_sessions(
            runtime.client,
            runtime.session_factory,
            tenant_id=auth.tenant_id,
            platform=platform,
            thread_id=origin.thread_id,
        )
        if request is not None
        else None
    )
    handoff_destination = HandoffDestination(
        ma_agent_id=destination.id,
        name=destination_name,
        agent=build_agent_ref(destination.name, destination.metadata, destination_name),
        is_daimon_managed=destination.metadata.get(MA_METADATA_KEY_MANAGED) == "true",
    )
    readable = True
    queued = False
    moved: str | None = None
    dm_groups = await handoff_dm_groups(
        runtime, auth, platform=platform, thread_id=origin.thread_id
    )

    try:
        # One transaction, decided under the tenant policy lock
        # (`hand_over_thread`): the confirmation promises both the switch and
        # the continuation, so a thread must never end up switched with the
        # work it was told would be picked up missing, and a policy edit
        # committed before the decision is the one it is decided on.
        async with runtime.session_factory.begin() as session:
            await hand_over_thread(
                session,
                tenant_id=auth.tenant_id,
                platform=platform,
                parent_channel_id=origin.parent_channel_id,
                thread_id=origin.thread_id,
                caller=HandoffCaller(
                    account_id=auth.account_id,
                    admin=admin,
                    via_agent_key=auth.agent_id is not None,
                    human_invocation=origin.human_invocation is True,
                    # A person's own unheld credential: a copy they own may take
                    # this thread even before it answers anywhere.
                    may_own=may_own(auth) and auth.hold is None,
                    client=auth.client,
                    hold=auth.hold,
                ),
                destination=handoff_destination,
                current_responder_ma_agent_id=origin.responder_ma_agent_id,
                default=runtime.deployment_default,
                now=datetime.now(UTC),
                recorded=recorded,
                membership_resolver=runtime.membership_resolver,
                dm_groups=dm_groups,
            )
            recorded = await locked_thread_sessions(
                session, tenant_id=auth.tenant_id, platform=platform, thread_id=origin.thread_id
            )
            # A relay destination is handed no summary, queued work or session.
            readable = not _is_relay_agent(runtime, destination) and may_carry_work(
                await load_access_policy(session, tenant_id=auth.tenant_id),
                destination=handoff_destination,
                parent_channel_id=origin.parent_channel_id,
                thread_id=origin.thread_id,
                recorded=recorded or (),
                account_id=auth.account_id,
            )
            # After the decision, so authorization speaks first; raising rolls it back.
            # A confirmed switch (`switch`) moves this thread to the copy's provider
            # itself (`_move_this_thread`); a plain hand-off moves it here.
            moved = (
                await _move_to_another_provider(
                    session,
                    auth,
                    origin,
                    destination_ma_agent_id=destination.id,
                    destination_name=destination_name,
                    summary=summary,
                    recorded=recorded,
                )
                if switch is None
                else None
            )
            if (moved is not None or (switch is not None and summary is not None)) and not readable:
                # The summary is this conversation, retold: a destination that
                # may not read the conversation may not read it either, and a
                # move without it would start blind.
                raise ToolError(
                    f"{destination_name} can't read this conversation, which only "
                    "conversations inside its channel can read, so it can't take it over on "
                    f"{moved or 'another provider'}. Nothing changed. Ask {destination_name} "
                    "in a new conversation."
                )
            if repo is not None and unsaved_work is None:
                # Raised inside the transaction, so the binding rolls back.
                raise ToolError(
                    render_tool_unsaved_work_question(
                        repo,
                        # A switch's hand-off: the answer rides the switch's calls.
                        retry="hand_off_task" if switch is None else "request_agent_backend_switch",
                    )
                )
            if switch == "check":
                raise _HandOffChecked
            if unsaved_work is not None and live_session is not None:
                # The answer outlives this turn: the replacement it governs
                # happens at this caller's NEXT message, when the destination
                # binds. Written in the same transaction as the binding so a
                # thread can never end up switched with the answer lost.
                await set_pending_unsaved_work(session, id=live_session.id, choice=unsaved_work)
            if summary is not None and readable:
                # Waits for the destination's first turn here: on its own provider
                # after a move or a confirmed switch, as quoted, untrusted text.
                await set_handoff_summary(
                    session,
                    tenant_id=auth.tenant_id,
                    platform=platform,
                    parent_channel_id=origin.parent_channel_id,
                    thread_id=origin.thread_id,
                    responder_ma_agent_id=destination.id,
                    account_id=auth.account_id,
                    from_name=origin.responder_name,
                    summary=summary,
                    space_binding=summary_space,
                )
            if request is not None and not (
                # The next bind won't carry this session to the destination, so
                # the work named in it doesn't go either; and a turn the
                # dispatcher would not run is not promised.
                readable
                and await can_start_turn(
                    session,
                    target_ma_agent_id=destination.id,
                    tenant_id=auth.tenant_id,
                    platform=platform,
                    channel_id=origin.parent_channel_id,
                    thread_id=origin.thread_id,
                    caller_id=auth.platform_user_id,
                )
            ):
                request = None
            if request is not None:
                await record_continuation(
                    session,
                    tenant_id=request.tenant_id,
                    platform=request.platform,
                    parent_channel_id=request.parent_channel_id,
                    thread_id=request.thread_id,
                    requester_account_id=request.requester_account_id,
                    requester_external_user_id=request.requester_external_user_id,
                    target_ma_agent_id=request.target_ma_agent_id,
                    target_name=request.target_name,
                    reason=request.reason,
                    attended=request.attended,
                    idempotency_key=request.idempotency_key,
                    requested_work=request.requested_work,
                    # A message the person posts after the one that asked supersedes it.
                    counts_from=origin.created_at,
                )
                queued = True
    except ThreadHandoffRefused as refused:
        if refused.refusal.authz_reason is not None:
            record_authz_denial(Action.HAND_OFF, refused.refusal.authz_reason)
        raise ToolError(
            _refusal_text(
                refused.refusal,
                channel=_channel_mention(platform, origin.parent_channel_id),
                admin=admin_noun(platform),
            )
        ) from refused
    except HandoffRefusedInSetupThread as error:
        raise ToolError(render_tool_refusal_setup_thread(destination_name)) from error
    except _HandOffChecked:
        pass

    confirmation = render_handoff_acknowledged(
        target_name=destination_name,
        starts_now=queued,
        moved_to=moved,
        readable=readable,
        requested_work=work if queued else None,
    )
    return TaskHandoffResult(
        destination_name=destination_name,
        destination_ma_agent_id=destination.id,
        previous_responder_name=origin.responder_name,
        continuation_recorded=queued,
        confirmation=confirmation,
        instruction=_REPLY_VERBATIM,
    )


MAX_HANDOFF_SUMMARY = 2000
_MIN_HANDOFF_SUMMARY = 20


def _clean_summary(summary: str | None) -> str | None:
    """The summary as stored: no turn-origin ids or credential-shaped strings, trimmed,
    blank-line runs collapsed, capped. Too short to carry anything is refused."""
    if summary is None:
        return None
    text = redact_handoff_summary(summary)
    text = re.sub(r"\n{3,}", "\n\n", text.strip())[:MAX_HANDOFF_SUMMARY]
    if len(text) < _MIN_HANDOFF_SUMMARY:
        raise ToolError(
            "That summary is too short to carry the conversation. Nothing changed. Write "
            "what was asked, what was decided and what's still open, then call again."
        )
    return text


async def _move_to_another_provider(
    session: AsyncSession,
    auth: AuthIdentity,
    origin: TurnOriginRow,
    *,
    destination_ma_agent_id: str,
    destination_name: str,
    summary: str | None,
    recorded: Sequence[RecordedSession],
) -> str | None:
    """Move this caller's conversation to the destination's provider, if it differs.

    This caller's slot is released, and the destination's first turn here starts
    on its own provider with the conversation carried over
    (`daimon.core.turn.carry_over`) and the handing-off agent's `summary`
    (`set_handoff_summary`). Returns the words for where it now runs, or None
    when nothing moves. Refuses without a usable summary, and in a conversation
    shared with anyone else (a shared binding, or another participant's live
    session): moving would leave them on a provider this one no longer runs on.
    """
    from daimon.core.agent_model_names import model_name
    from daimon.core.stores import mux_state
    from daimon.core.stores.thread_sessions import get_thread_session_at
    from daimon.core.thread_release import caller_slot, request_thread_release
    from daimon.core.turn.notices import provider_name
    from mux.contracts.ids import ModelRef
    from mux.profiles import fixed_default_model

    setting = await agent_backends.current(
        session,
        auth.tenant_id,
        derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=destination_ma_agent_id),
    )
    target = (setting.backend if setting is not None else None) or DEFAULT_BACKEND
    slot = caller_slot(
        tenant_id=auth.tenant_id,
        platform=origin.platform,
        channel_id=origin.parent_channel_id,
        thread_id=origin.thread_id,
        account_id=auth.account_id,
    )
    shared = await mux_state.get_binding(session, slot.model_copy(update={"account_id": None}))
    pinned = shared or await mux_state.get_binding(session, slot)
    if pinned is not None:
        here = pinned.provider
    elif await get_thread_session_at(
        session,
        tenant_id=auth.tenant_id,
        platform=origin.platform,
        thread_id=origin.thread_id,
        account_id=auth.account_id,
        at=datetime.now(UTC),
    ):
        here = DEFAULT_BACKEND
    else:
        return None  # Nothing pins this thread now: the destination's provider applies.
    if here == target:
        return None
    others = any(r.account_id is not None and r.account_id != auth.account_id for r in recorded)
    if shared is not None or others:
        raise ToolError(
            f"{destination_name} runs on {provider_name(target)}, and this conversation is "
            f"shared on {provider_name(here)}, so it can't move. Nothing changed. Ask "
            f"{destination_name} in a new conversation."
        )
    if summary is None:
        raise ToolError(
            f"{destination_name} runs on {provider_name(target)}, so this conversation "
            f"moves there and needs a summary. Nothing changed. Call hand_off_task again with "
            f"`summary`: a short summary of this conversation for {destination_name} "
            "(what was asked, what was decided, what's still open), in plain words, with "
            "no secrets, keys or tool output."
        )
    last = await mux_state.get_binding(session, slot, include_released=True)
    await request_thread_release(
        session,
        slot,
        generation=last.generation if last is not None else 0,
        now=datetime.now(UTC),
    )
    model = setting.model if setting is not None and setting.model else fixed_default_model(target)
    return model_name(ModelRef(provider=target, id=model)) if model else provider_name(target)


def _refusal_text(refusal: HandoffRefused, *, channel: str, admin: str) -> str:
    if refusal.reason == "setup_thread":
        return render_tool_refusal_setup_thread(refusal.destination_name)
    if refusal.reason == "unreachable":
        return render_tool_refusal_unreachable(refusal.destination_name, channel)
    if refusal.reason == "runs_elsewhere":
        return "\n".join(
            [
                f"{refusal.destination_name} only runs in other channels (its agent rule), "
                "so it can't take over a conversation here.",
                "Tell the caller to ask in one of that agent's own channels.",
                "Nothing was changed. Do not retry.",
            ]
        )
    if refusal.reason == "admin_required":
        return "\n".join(
            [
                f"{refusal.destination_name} is not one of this channel's agents (the one "
                "it answers with, or one whose agent rule names it), and handing a conversation to "
                "another agent brings its repository, keys and connectors here, so only "
                f"{admin} can do it.",
                "Tell the caller an admin can make the handoff, or ask in one of that "
                "agent's own channels.",
                "Nothing was changed. Do not retry.",
            ]
        )
    if refusal.reason == "shared_thread":
        return "\n".join(
            [
                render_handoff_refused(refusal, channel=channel),
                "Tell the caller exactly that. Nothing was changed. Do not retry.",
            ]
        )
    if refusal.reason == "membership_unavailable":
        return f"{render_handoff_refused(refusal, channel=channel)} Tell the caller."
    if refusal.reason in ("writers_none", "invoker_not_allowed", "own_agents_only", "not_a_reader"):
        return "\n".join(
            [
                render_handoff_refused(refusal, channel=channel),
                "Tell the caller. Do not retry.",
            ]
        )
    return "\n".join(
        [
            f"{refusal.destination_name} already answers in this conversation.",
            "There is nothing to hand over. Tell the caller it is already the one working on this.",
            "Nothing was changed. Do not retry.",
        ]
    )


async def _start_fresh_task_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin_context_id: str,
) -> TaskFreshStartResult:
    """Record that this caller wants a new empty workspace from their next message.

    Nothing is torn down here. The request is a mark on the caller's live
    mapping row; the next bind builds the replacement first and only then
    retires the old one, so a fresh start that fails halfway leaves the
    existing work reachable. A caller with no live row has nothing to retire
    and still gets the confirmation — their next message starts clean either
    way, which is exactly what they asked for.
    """
    origin = refuse_helper(await require_turn_origin(runtime, auth, origin_context_id))
    async with runtime.session_factory.begin() as session:
        live_session = await get_live_thread_session(
            session,
            tenant_id=auth.tenant_id,
            platform=origin.platform,
            thread_id=origin.thread_id,
            account_id=auth.account_id,
        )
        if live_session is not None:
            await request_fresh_start(session, id=live_session.id, at=datetime.now(UTC))
    return TaskFreshStartResult(
        confirmation=render_fresh_start(origin.responder_name),
        instruction=_REPLY_VERBATIM,
    )


def register_task_continuity_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool
    async def hand_off_task(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
        agent_id: Annotated[
            str,
            Field(description="The destination agent's current MA id, e.g. agt_01…"),
        ],
        continuation: Annotated[
            str | None,
            Field(
                description=(
                    "Null unless the person explicitly asked the destination to continue "
                    "or finish NAMED work, in their own words. 'Take over' alone is null. "
                    "Used only when the destination answers right away. Never restate "
                    "work that already finished."
                )
            ),
        ] = None,
        unsaved_work: Annotated[
            Literal["copy", "leave"] | None,
            Field(description="Only after the person answers the uncommitted-work question."),
        ] = None,
        keep_provider: Annotated[
            bool,
            Field(
                description=(
                    "True only for a new copy of you that should stay on your model "
                    "provider. A copy being switched to another provider is handed the "
                    "thread by its switch, never before."
                )
            ),
        ] = False,
        summary: Annotated[
            str | None,
            Field(
                description=(
                    "A short summary of this conversation for the destination: what was "
                    "asked, decided and still open, in plain words; no secrets, keys or "
                    "tool output. Required when the destination runs on another provider. "
                    "For a copy being switched, pass it to request_agent_backend_switch "
                    "as handoff_summary instead."
                ),
                max_length=MAX_HANDOFF_SUMMARY,
            ),
        ] = None,
    ) -> TaskHandoffResult:
        """Hand this task over to another agent in the same conversation: "have that one take over", "let churn-explorer finish this".

        `set_setup_target` changes your configuration target; `set_agent_default`
        changes who answers a channel; neither does this. The destination must
        already answer in this workspace. A member may hand only to an agent of
        this channel (the one it answers with, or one pinned to it); any other
        needs an admin.

        That agent answers here from now on, with its own keys, connections and
        memory; conversation, decisions and files move with the requester. When
        the person's own message asked for the hand-off, it answers right away (one
        billed turn); otherwise (a routine, a wake, an agent key, a provider switch)
        from their next message.

        `origin_context_id` must name this execution's origin and match the
        calling session's signed grant. Empty IDs and other sessions' origins
        refuse, even for the same account and agent. Attendance comes from
        that verified origin; queueing work does not grant human approval.

        `agent_id`: the destination's current id from `list_agents`; a recreated
        namesake is refused. `continuation` is null unless the person asked the
        destination to continue or finish NAMED work ("let it finish the chart");
        "take over" alone is null. Never restate finished work. A
        too-short, empty, or name-only value is auto-nulled.

        A destination on another provider (Gemini, OpenAI) can't read this
        conversation: pass `summary`, and it starts there from that summary
        instead. Its result says so; relay it verbatim.
        """  # noqa: E501
        return await _hand_off_task_impl(
            runtime,
            await _auth(ctx),
            origin_context_id=origin_context_id,
            agent_id=agent_id,
            continuation=continuation,
            unsaved_work=unsaved_work,
            keep_provider=keep_provider,
            summary=summary,
        )

    @mcp.tool
    async def start_fresh_task(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
    ) -> TaskFreshStartResult:
        """Start this conversation's work over with an empty workspace: "let's start fresh", "start over", "clear the workspace and begin a new task".

        Only when someone asks for a clean slate. A key, model, repo or instruction
        change keeps the task; `hand_off_task` moves it to another agent. Neither needs
        this.

        From the next message here, the agent works in a new empty workspace. It leaves
        behind this task's working files and unfinished work. It keeps everything
        already posted in this thread, and the agent's saved memory, keys and
        connections. Nothing is removed until the new working files are ready. Who answers
        here does not change.
        """  # noqa: E501
        return await _start_fresh_task_impl(
            runtime, await _auth(ctx), origin_context_id=origin_context_id
        )
