"""Propagation tools: set and clear agent defaults at workspace or channel scope.

``register_propagation_tools(mcp, runtime)`` wires the ``@mcp.tool`` closures for
this group; each closure delegates to a module-private ``_*_impl`` function
that can be unit-tested without a FastMCP Context.

These tools close the conversational-parity gap: there was no
MCP tool for propagation / set-default. The same core scoped-config writes that the
modal scope picker uses (``set_fields`` / ``unset_fields`` / ``get_scope``) are now
reachable conversationally via ``@bot help me set up``.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._authz_facts import mcp_subject
from daimon.adapters.mcp.tools._ctx import (
    _auth,  # pyright: ignore[reportPrivateUsage]
    _require_admin,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools._rule_view import (
    CallerView,
    load_caller_view,
    load_policy_or_refuse,
    require_bindable,
)
from daimon.adapters.mcp.tools._scopes import require_scope, scope_tags
from daimon.adapters.mcp.tools._words import space_noun
from daimon.adapters.mcp.tools.reachability import (
    channel_default_refusal,
    require_admin,
    target_names,
)
from daimon.adapters.mcp.tools.setup_target import (
    get_chat_origin,
    origin_channel_id,
    resolve_setup_agent,
)
from daimon.core.admin_actions import DelegatedAction
from daimon.core.agent_pins import POLICY_UNREADABLE_REFUSAL
from daimon.core.channel_changes import (
    ChannelActor,
    ChannelChangeRefused,
    clear_default_agent,
    set_default_agent,
)
from daimon.core.channel_environments import build_environment_resolution_note
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.github_connect_cards import repos_come_too_line
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.permissions import any_agent_rules
from daimon.core.routing_facts import (
    build_clear_default_note,
    build_resolution_note,
    build_set_default_note,
)
from daimon.core.scope import (
    ChannelConfigRow,
    ChannelScopeRef,
    TenantConfigRow,
    TenantScopeRef,
    answering_agent_pin,
    merge,
)
from daimon.core.stores.access_policy import AccessPolicyUnreadable
from daimon.core.stores.answering import answering, person_for_request
from daimon.core.stores.channel_changes import write_workspace_default
from daimon.core.stores.domain import CHAT_PLATFORMS, ThreadAgentBindingRow
from daimon.core.stores.github_connected_repos import agent_repo_summary
from daimon.core.stores.scoped_config_read import get_scope
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_agent_bindings import get_binding, list_active_bindings
from daimon.core.who_answers import Answers, describe_no_answer
from daimon.core.who_answers import Place as AnswerPlace
from daimon.core.who_answers import Setup as AnswerSetup
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError


@dataclass(frozen=True)
class SetDefaultResult:
    """Result returned from set_agent_default."""

    scope: str
    """'workspace' or 'channel:<channel_id>'"""
    agent_name: str
    """The newly-set default agent name."""
    previous_agent_name: str | None
    """The agent name that was overwritten, or None if the scope had no prior default."""
    routing_note: str
    """The routing truth the caller should report back: members reach the agent
    only by @mentioning the bot, and there is one bot for the whole workspace,
    not one per agent. Supplied by the tool rather than recalled from a prompt."""


@dataclass(frozen=True)
class ClearDefaultResult:
    """Result returned from clear_agent_default."""

    scope: str
    """'workspace' or 'channel:<channel_id>'"""
    cleared: bool
    """True if there was an agent_name to clear; False if the scope had none."""
    routing_note: str
    """The routing truth the caller should report back: which scope no longer
    has a default (or had none to begin with), and the same mention
    requirement. Supplied by the tool rather than recalled from a prompt."""


async def _require_scope_admin(
    runtime: McpRuntime, auth: AuthIdentity, channel_id: str | None
) -> None:
    """Only a server or workspace admin may change a default agent.

    Operator tokens change only channel defaults, never the workspace one."""
    if channel_id is None:
        if auth.is_operator:
            raise ToolError("An operator token changes only a channel's default; pass channel_id.")
        _require_admin(auth, action=DelegatedAction.AGENT_SETTINGS)
    else:
        await require_admin(runtime, auth, channel_id=channel_id)


def _channel_actor(auth: AuthIdentity) -> ChannelActor:
    return ChannelActor(
        tenant_id=auth.tenant_id,
        account_id=auth.account_id,
        subject=mcp_subject(auth, is_admin=auth.admin_for(DelegatedAction.CHANNEL_PERMISSIONS)),
        surface="chat",
    )


async def _tenant_platform(runtime: McpRuntime, auth: AuthIdentity) -> str:
    """The platform a channel id belongs to: the caller's, else the tenant's."""
    if auth.platform is not None:
        return auth.platform
    async with runtime.session_factory() as session:
        tenant = await get_tenant(session, auth.tenant_id)
    return tenant.platform if tenant is not None else "discord"


async def _set_agent_default_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    agent_name: str,
    channel_id: str | None,
    expected_ma_agent_id: str | None = None,
) -> SetDefaultResult:
    require_scope(auth, "channels:write")
    await _require_scope_admin(runtime, auth, channel_id)
    agent = None
    if expected_ma_agent_id is not None or auth.platform in CHAT_PLATFORMS:
        agent = await resolve_setup_agent(
            runtime, auth, name=agent_name, expected_ma_agent_id=expected_ma_agent_id
        )
    if channel_id is None:
        # The workspace default answers everywhere, so no pinned agent can be it.
        policy = await load_policy_or_refuse(runtime, auth.tenant_id)
        if any_agent_rules(policy):
            if agent is None:
                agent = await find_agent_by_daimon_tag(
                    runtime.client,
                    tenant_id=auth.tenant_id,
                    name=agent_name,
                    records=runtime.session_factory,
                )
            require_bindable(policy, agent_name, agent=agent, channel_id=None)

    tenant_id: uuid.UUID = auth.tenant_id
    space = space_noun(auth.platform)
    if agent is None:
        agent = await find_agent_by_daimon_tag(
            runtime.client,
            tenant_id=auth.tenant_id,
            name=agent_name,
            records=runtime.session_factory,
        )
    if channel_id is not None:
        scope_label = note_scope = f"channel:{channel_id}"
        try:
            change = await set_default_agent(
                runtime.session_factory,
                _channel_actor(auth),
                platform=await _tenant_platform(runtime, auth),
                channel_id=channel_id,
                agent_name=agent_name,
                agent_names=target_names(agent_name, agent),
            )
        except AccessPolicyUnreadable as exc:
            raise ToolError(POLICY_UNREADABLE_REFUSAL) from exc
        except ChannelChangeRefused as exc:
            raise channel_default_refusal(auth, exc, agent_name=agent_name) from exc
        prior_agent = change.before
    else:
        scope_label = "workspace"
        note_scope = space
        async with runtime.session_factory.begin() as session:
            prior_agent = await write_workspace_default(
                session,
                tenant_id=tenant_id,
                platform=auth.platform or "",
                agent_name=agent_name,
                actor_account_id=auth.account_id,
                surface="chat",
                set_by_admin=auth.admin_for(DelegatedAction.AGENT_SETTINGS)
                and auth.agent_id is None,
            )
    # The agent answers in one more place, so its repos reach that place too.
    async with runtime.session_factory() as session:
        brings_repos = agent is not None and bool(
            (await agent_repo_summary(session, tenant_id=tenant_id)).by_agent.get(
                derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(agent.id))
            )
        )

    return SetDefaultResult(
        scope=scope_label,
        agent_name=agent_name,
        previous_agent_name=prior_agent,
        routing_note=build_set_default_note(
            agent_name=agent_name, scope_label=note_scope, space=space
        )
        + (f" {repos_come_too_line(agent_name)}" if brings_repos else ""),
    )


async def _clear_agent_default_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    channel_id: str | None,
) -> ClearDefaultResult:
    require_scope(auth, "channels:write")
    await _require_scope_admin(runtime, auth, channel_id)
    space = space_noun(auth.platform)
    if channel_id is not None:
        scope_label = note_scope = f"channel:{channel_id}"
        try:
            change = await clear_default_agent(
                runtime.session_factory,
                _channel_actor(auth),
                platform=await _tenant_platform(runtime, auth),
                channel_id=channel_id,
            )
        except AccessPolicyUnreadable as exc:
            raise ToolError(POLICY_UNREADABLE_REFUSAL) from exc
        except ChannelChangeRefused as exc:
            if exc.reason == "keeps_own":
                raise ToolError(f"{exc}") from exc
            raise channel_default_refusal(auth, exc, agent_name=None) from exc
        had_default = change.before is not None
    else:
        scope_label = "workspace"
        note_scope = space
        async with runtime.session_factory.begin() as session:
            had_default = (
                await write_workspace_default(
                    session,
                    tenant_id=auth.tenant_id,
                    platform=auth.platform or "",
                    agent_name=None,
                    actor_account_id=auth.account_id,
                    surface="chat",
                )
                is not None
            )

    return ClearDefaultResult(
        scope=scope_label,
        cleared=had_default,
        routing_note=build_clear_default_note(
            scope_label=note_scope, cleared=had_default, space=space
        ),
    )


@dataclass(frozen=True)
class AgentResolutionExplanation:
    """Result returned from explain_agent_resolution."""

    channel_id: str
    """The channel the question was asked about."""
    effective_agent_name: str | None
    """The agent that would actually answer a mention in that channel."""
    winning_tier: str | None
    """Which tier supplied it: 'channel', 'tenant', or 'deployment'."""
    channel_default: str | None
    """The channel tier's own setting, or None if it has none."""
    tenant_default: str | None
    """The workspace tier's own setting, or None if it has none."""
    deployment_default: str | None
    """The deployment fallback from defaults/config.yaml."""
    effective_environment_name: str | None
    """The environment that would be used, resolved over the same cascade."""
    environment_winning_tier: str | None
    """Which tier supplied the environment."""
    channel_environment: str | None
    """The channel tier's own environment, or None if it has none."""
    tenant_environment: str | None
    """The workspace tier's own environment, or None if it has none."""
    deployment_environment: str | None
    """The deployment fallback environment from defaults/config.yaml."""
    environment_explanation: str
    """One sentence naming the environment and the tier it came from; a thread
    binding changes who answers, never the environment."""
    responder_ma_agent_id: str | None
    configuration_target_ma_agent_id: str | None
    configuration_target_name: str | None
    recent_setup_conversations: tuple[ThreadAgentBindingRow, ...]
    explanation: str
    """One sentence naming the winner and the tier it came from, so the caller
    can answer 'why that one' without re-deriving the cascade."""


def _thread_explanation(binding: ThreadAgentBindingRow) -> str:
    """Say why this thread has its own responder, in the words that thread's kind earns.

    A setup conversation and a handed-over task both outrank channel routing,
    but for opposite reasons: one is a place to configure another agent, the
    other is that other agent now doing the work. Reporting both as "setup
    thread" would tell somebody asking "why is this agent answering?" a
    confident falsehood.
    """
    if binding.kind == "handoff":
        return (
            f"{binding.responder_name} answers in this thread because this task was handed "
            "to it; the channel's own default is unchanged."
        )
    if binding.kind == "owner":
        return (
            f"{binding.responder_name} answers in this thread because its owner handed it "
            "their own conversation; it answers only them, and the channel's own default "
            "is unchanged."
        )
    return (
        f"{binding.responder_name} answers in this setup thread; configuring "
        f"{binding.configuration_target_name or 'no visible configuration target'}."
    )


_ACROSS_LINE_MSG = (
    "{place} is on the other side of a channel kept to its own agents from this "
    "conversation, so its routing can't be shown here."
)


_NO_OWN_AGENT_NOTE = (
    "None of this channel's own agents answers here, so a mention is refused until an "
    "admin sets the channel's agent."
)


def _visible(caller: CallerView, agent_name: str | None) -> str | None:
    return agent_name if agent_name is not None and caller.sees(agent_name) else None


def _visible_binding(caller: CallerView, binding: ThreadAgentBindingRow) -> ThreadAgentBindingRow:
    if (
        binding.configuration_target_name is not None
        and not caller.sees(binding.configuration_target_name)
    ) or (
        caller.is_active
        and binding.configuration_target_name is None
        and binding.configuration_target_ma_agent_id is not None
    ):
        return binding.model_copy(
            update={"configuration_target_name": None, "configuration_target_ma_agent_id": None}
        )
    return binding


async def _explain_agent_resolution_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    channel_id: str,
    thread_id: str | None = None,
    origin_context_id: str | None = None,
) -> AgentResolutionExplanation:
    """Resolve the cascade for one channel and report every tier's contribution.

    Deliberately NOT admin-gated. This is a read of routing that any member can
    already infer from a turn's footer, and the people most often confused about
    which agent answers are ordinary members. Gating it would leave the question
    unanswerable by exactly the callers who ask it.

    Isolation still applies: a channel across an isolated channel's line from
    the caller is refused, and agents the caller can't see are left out.
    """
    tenant_id: uuid.UUID = auth.tenant_id
    origin = await get_chat_origin(runtime, auth, origin_context_id)
    caller = await load_caller_view(
        runtime,
        auth,
        location_channel_id=origin_channel_id(origin),
        location_thread_id=origin.thread_id if origin is not None else None,
    )
    if caller.restrict_to_location and (
        channel_id != caller.location_channel_id
        or (thread_id is not None and (origin is None or thread_id != origin.thread_id))
    ):
        raise ToolError(
            "Routing details are available only for this conversation's verified channel/thread. "
            "Pass turn_controls.origin_context_id or use a channel-bound key."
        )
    if caller.home_place(channel_id) != caller.inside_channel_id:
        raise ToolError(_ACROSS_LINE_MSG.format(place=f"channel '{channel_id}'"))

    async with runtime.session_factory() as session:
        channel_row = await get_scope(
            session, scope=ChannelScopeRef(tenant_id=tenant_id, channel_id=channel_id)
        )
        tenant_row = await get_scope(session, scope=TenantScopeRef(tenant_id=tenant_id))
        binding = None
        recent: list[ThreadAgentBindingRow] = []
        if auth.platform in CHAT_PLATFORMS:
            if thread_id is not None:
                binding = await get_binding(
                    session,
                    tenant_id=tenant_id,
                    platform=auth.platform,
                    parent_channel_id=channel_id,
                    thread_id=thread_id,
                )
                if binding is not None and binding.kind != "setup":
                    binding = None
                if binding is not None and binding.deleted:
                    if caller.restrict_to_location:
                        raise ToolError(
                            "This conversation was deleted. Continue in a new conversation."
                        )
                    if not caller.sees(binding.responder_name):
                        raise ToolError(_ACROSS_LINE_MSG.format(place=f"thread '{thread_id}'"))
                    binding = _visible_binding(caller, binding)
                    target = (
                        f"{binding.configuration_target_name} "
                        f"({binding.configuration_target_ma_agent_id})"
                        if binding.configuration_target_ma_agent_id is not None
                        else "not selected"
                    )
                    kind_label = (
                        "Setup conversation" if binding.kind == "setup" else "Handoff conversation"
                    )
                    next_step = (
                        "Open a new setup conversation to continue."
                        if binding.kind == "setup"
                        else "Start the task again in a new conversation to continue."
                    )
                    raise ToolError(
                        f"{kind_label} '{thread_id}' in '{channel_id}' was deleted. "
                        f"Its recorded agent is {binding.responder_name} "
                        f"({binding.responder_ma_agent_id}); configuration target: {target}. "
                        f"{next_step}"
                    )
            if binding is not None and not caller.sees(binding.responder_name):
                raise ToolError(_ACROSS_LINE_MSG.format(place=f"thread '{thread_id}'"))
            if binding is not None:
                binding = _visible_binding(caller, binding)
            recent = [
                _visible_binding(caller, row)
                for row in await list_active_bindings(
                    session,
                    tenant_id=tenant_id,
                    platform=auth.platform,
                    parent_channel_id=channel_id,
                    limit=10,
                )
                if row.kind == "setup"
                if caller.sees(row.responder_name)
                and (
                    not caller.restrict_to_location
                    or (origin is not None and row.thread_id == origin.thread_id)
                )
            ]
        channel_cfg = channel_row if isinstance(channel_row, ChannelConfigRow) else None
        tenant_cfg = tenant_row if isinstance(tenant_row, TenantConfigRow) else None
        person = (
            await person_for_request(
                session,
                tenant_id=tenant_id,
                platform=auth.platform,
                channel_id=channel_id,
                user_id=auth.platform_user_id,
                event_role_ids=auth.verified_role_ids if auth.is_chat_execution else None,
            )
            if auth.platform is not None
            and auth.platform_user_id is not None
            and (auth.signed_in_person or auth.is_chat_execution)
            else None
        )
        answer = await answering(
            session,
            tenant_id=tenant_id,
            place=AnswerPlace("room", auth.platform or "discord", channel_id),
            person=person,
            setup=AnswerSetup(
                room_agent=answering_agent_pin(channel_cfg.mode, channel_cfg.agent_name)
                if channel_cfg is not None
                else None,
                workspace_agent=answering_agent_pin(tenant_cfg.mode, tenant_cfg.agent_name)
                if tenant_cfg is not None
                else None,
                deployment_agent=runtime.deployment_default.agent_name,
            ),
        )
    resolved = merge(channel=channel_cfg, tenant=tenant_cfg, default=runtime.deployment_default)
    chosen_name = answer.agent_name if isinstance(answer, Answers) else None
    hidden_winner = (
        binding is None and chosen_name is not None and _visible(caller, chosen_name) is None
    )
    if not isinstance(answer, Answers):
        winning_tier = None
    elif answer.row == 1:
        winning_tier = "space"
    else:
        winning_tier = resolved.agent_name_tier

    return AgentResolutionExplanation(
        channel_id=channel_id,
        effective_agent_name=binding.responder_name if binding else _visible(caller, chosen_name),
        winning_tier="thread" if binding else winning_tier,
        channel_default=_visible(
            caller, channel_cfg.agent_name if channel_cfg is not None else None
        ),
        tenant_default=_visible(caller, tenant_cfg.agent_name if tenant_cfg is not None else None),
        deployment_default=_visible(caller, runtime.deployment_default.agent_name),
        effective_environment_name=resolved.environment_name,
        environment_winning_tier=resolved.environment_name_tier,
        channel_environment=channel_cfg.environment_name if channel_cfg is not None else None,
        # An isolated channel's insiders see no workspace picks (`hide_across_homes`).
        tenant_environment=tenant_cfg.environment_name
        if tenant_cfg is not None and caller.inside_channel_id is None
        else None,
        deployment_environment=runtime.deployment_default.environment_name
        if caller.inside_channel_id is None
        else None,
        environment_explanation=build_environment_resolution_note(
            environment_name=resolved.environment_name,
            tier=resolved.environment_name_tier,
            channel_id=channel_id,
            space=space_noun(auth.platform),
        ),
        responder_ma_agent_id=binding.responder_ma_agent_id if binding else None,
        configuration_target_ma_agent_id=binding.configuration_target_ma_agent_id
        if binding
        else None,
        configuration_target_name=binding.configuration_target_name if binding else None,
        recent_setup_conversations=tuple(recent),
        explanation=_thread_explanation(binding)
        if binding
        else _NO_OWN_AGENT_NOTE
        if hidden_winner
        else f"Row {answer.row}: {chosen_name} answers this person in this channel."
        if isinstance(answer, Answers) and answer.row == 1
        else describe_no_answer(answer)
        if not isinstance(answer, Answers)
        else build_resolution_note(
            agent_name=chosen_name,
            tier=winning_tier,
            channel_id=channel_id,
            space=space_noun(auth.platform),
        ),
    )


def register_propagation_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags={"admin", *scope_tags("channels:write")})
    async def set_agent_default(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent_name: str,
        channel_id: str | None = None,
        expected_ma_agent_id: str | None = None,
    ) -> SetDefaultResult:
        """Make an agent answer in a channel or become the whole workspace's default.
        For example, make churn-explorer answer in #growth. Changes the agent that answers;
        use ``clear_agent_default`` to stop that routing.

        When ``channel_id`` is provided the default is scoped to that channel;
        omit it to set the workspace-wide default.  Any existing default at the
        chosen scope is replaced (last-write-wins; an audit stamp is recorded by
        core). Requires an admin.

        ``channel_id`` MUST be the parent channel's id: ``parent_channel_id`` from
        turn_controls, the same id your context gives on the ``<channel ...
        role="parent_channel">`` element where it has one. Never pass the current
        thread's id here. A channel default is resolved from the parent;
        setup threads keep their bound responder. A default
        written against a thread id is a scope nothing ever reads: the write
        succeeds, this tool reports success, and the channel keeps answering
        with the old agent.
        """
        return await _set_agent_default_impl(
            runtime, await _auth(ctx), agent_name, channel_id, expected_ma_agent_id
        )

    @mcp.tool(tags={"admin", *scope_tags("channels:write")})
    async def clear_agent_default(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        channel_id: str | None = None,
    ) -> ClearDefaultResult:
        """Stop an agent answering in a channel by clearing its default routing.
        For example, stop churn-explorer answering in #growth. Use
        ``set_agent_default`` to choose a replacement instead.

        When ``channel_id`` is provided only that channel's default is cleared;
        omit it to clear the workspace-wide default.  If the scope had no
        default the call is a no-op (idempotent). Requires an admin.

        ``channel_id`` MUST be the parent channel's id: ``parent_channel_id`` from
        turn_controls, never the current thread's id. Clearing a thread id is a
        silent no-op that leaves the channel's real default in place.
        """
        return await _clear_agent_default_impl(runtime, await _auth(ctx), channel_id)

    @mcp.tool
    async def explain_agent_resolution(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        channel_id: str,
        thread_id: str | None = None,
        origin_context_id: str | None = None,
    ) -> AgentResolutionExplanation:
        """Who answers this person in this channel, for example #growth? Report who
        answers, the rule row, and the environment it runs in.

        Supply thread_id to include a setup conversation. The person's role may
        choose a Space agent; otherwise the room, workspace or deployment
        default answers. The result also reports each default for comparison.

        Use it when someone asks which agent is configured here, when an agent
        answers that seems wrong for the channel, or before changing a default —
        the tier that currently wins is the tier worth changing.

        Members must pass turn_controls.origin_context_id and use its channel/thread;
        channel-bound keys can read their own channel. Hidden agents and configuration
        targets are omitted. Admins retain their routing view within channel isolation.

        ``channel_id`` MUST be the parent channel's id: ``parent_channel_id``
        from turn_controls, with its ``thread_id``. Asking about a thread id
        reports that thread's own (almost always empty) scope, which reads
        as a confident answer about the channel and is not one — and if the
        same wrong id was just passed to ``set_agent_default``, this tool
        will agree with it.
        """
        return await _explain_agent_resolution_impl(
            runtime, await _auth(ctx), channel_id, thread_id, origin_context_id
        )
