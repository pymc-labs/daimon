"""Agent removal tools: remove_skill, remove_agent_key, list_agent_keys.

``register_agent_removal_tools(mcp, runtime)`` wires the ``@mcp.tool`` closures
for this group; each closure delegates to a module-private ``_*_impl``
coroutine that can be unit-tested without a FastMCP Context.

A sibling of ``agents.py`` rather than more of it: these tools detach an
attached skill, remove an env variable, and enumerate the env variable key
names currently set (never their values).
"""

from __future__ import annotations

import uuid
from typing import Annotated, cast

import anthropic
from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsSkillParams
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import reachability
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._pin_guard import require_pin_write_access
from daimon.adapters.mcp.tools._words import admin_noun
from daimon.adapters.mcp.tools.agents import (
    AgentInfo,
    _build_agent_info,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.setup_target import (
    get_chat_origin,
    origin_channel_id,
    resolve_setup_agent,
)
from daimon.adapters.mcp.tools.skill_uploads import require_skill_change
from daimon.core.defaults.metadata import MA_METADATA_KEY_MANAGED, MA_METADATA_KEY_NAME
from daimon.core.defaults.skills import resolve_custom_skill_titles
from daimon.core.ma import update_agent_with_version_retry
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import update_agent
from daimon.core.operation_policy import decide_operation
from daimon.core.stores.agent_files import delete_agent_file, list_agent_files
from daimon.core.stores.connection_consents import end_for_change
from daimon.core.stores.user_skills import delete_uploaded_user_skills
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, ConfigDict, Field


class RemoveEnvCredentialResult(BaseModel):
    """Result of ``remove_agent_key``. Never carries a value."""

    model_config = ConfigDict(frozen=True)

    agent_name: str
    key: str
    removed: bool
    """True if the key was present and deleted; False if it was already absent
    (the delete is idempotent, so the call still succeeds either way)."""


def _agent_names(agent: BetaManagedAgentsAgent, requested: str) -> tuple[str, ...]:
    """Every name `agent` may be configured under: the one asked for, its MA
    display name and its ``daimon_name`` routing name."""
    return (requested, agent.name, str(agent.metadata.get(MA_METADATA_KEY_NAME) or ""))


async def _remove_skill_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    agent_name: str,
    skill_id: str,
    expected_ma_agent_id: str | None = None,
    origin_context_id: str | None = None,
) -> AgentInfo:
    origin = await get_chat_origin(runtime, auth, origin_context_id)
    agent = await resolve_setup_agent(
        runtime,
        auth,
        name=agent_name,
        expected_ma_agent_id=expected_ma_agent_id,
        location_channel_id=origin_channel_id(origin),
    )
    await require_pin_write_access(runtime, auth, ma_agent=agent, origin=None)
    await require_skill_change(
        runtime, auth, agent, agent_name=agent_name, operation="skill_remove"
    )

    titles, _truncated = await resolve_custom_skill_titles(
        runtime.client,
        agents=[agent],
        tenant_id=auth.tenant_id,
        sessions=runtime.session_factory,
    )
    by_id = [sk.skill_id for sk in agent.skills if sk.skill_id == skill_id]
    by_title = [sk.skill_id for sk in agent.skills if titles.get(sk.skill_id) == skill_id]
    matches = by_id or by_title

    def _listing(ids: list[str]) -> str:
        return ", ".join(f"{i} ({titles[i]})" if i in titles else i for i in ids) or "none"

    if len(matches) > 1:
        raise ToolError(
            f"'{skill_id}' names more than one skill on '{agent_name}': "
            f"{_listing(matches)}. Pass the skill id."
        )
    if not matches:
        raise ToolError(
            f"'{skill_id}' is not attached to '{agent_name}'. "
            f"Currently attached: {_listing([sk.skill_id for sk in agent.skills])}"
        )
    target_id = matches[0]
    async with runtime.session_factory.begin() as session:
        await end_for_change(
            session, tenant_id=auth.tenant_id, agent_id=agent.id, by=auth.account_id
        )

    # Version-retry closure: only `skills` is recomputed from `fresh` and
    # patched. `tools` is left untouched — the base toolset must stay whether
    # or not skills remain attached.
    async def _apply(fresh: BetaManagedAgentsAgent) -> BetaManagedAgentsAgent:
        new_skills: list[BetaManagedAgentsSkillParams] = [
            cast(BetaManagedAgentsSkillParams, {"skill_id": sk.skill_id, "type": sk.type})
            for sk in fresh.skills
            if sk.skill_id != target_id
        ]
        return await update_agent(
            runtime.client,
            fresh.id,
            version=fresh.version,
            payload={"skills": new_skills},
            scope=resource_scope(tenant_id=str(auth.tenant_id), account_id=str(auth.account_id)),
            records=runtime.session_factory,
        )

    try:
        updated = await update_agent_with_version_retry(
            runtime.client,
            agent.id,
            _apply,
            scope=resource_scope(tenant_id=str(auth.tenant_id), account_id=str(auth.account_id)),
            records=runtime.session_factory,
        )
    except anthropic.ConflictError as exc:
        raise ToolError("the agent was modified concurrently — please retry the operation") from exc
    async with runtime.session_factory.begin() as session:
        await delete_uploaded_user_skills(
            session, tenant_id=auth.tenant_id, agent_name=agent_name, anthropic_id=target_id
        )
    return await _build_agent_info(runtime, updated, tenant_id=auth.tenant_id)


async def _list_agent_keys_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    agent_name: str,
    expected_ma_agent_id: str | None = None,
    origin_context_id: str | None = None,
) -> list[str]:
    # Deliberately NOT reachability-gated and NOT _reject_system_agent-guarded:
    # env variables are per-agent daimon rows keyed (tenant_id, agent_id, key)
    # that never enter the MA agent spec, so neither the spec-drift guard nor
    # the approved-configuration gate applies. This is a read; the ungated-
    # reads convention (_ctx.py's _require_admin docstring) covers it too.
    origin = await get_chat_origin(runtime, auth, origin_context_id)
    agent = await resolve_setup_agent(
        runtime,
        auth,
        name=agent_name,
        expected_ma_agent_id=expected_ma_agent_id,
        require_identity=False,
        discovery=True,
        location_channel_id=origin_channel_id(origin),
        location_thread_id=origin.thread_id if origin is not None else None,
    )
    agent_id: uuid.UUID = derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=str(agent.id))
    async with runtime.session_factory() as session:
        rows = await list_agent_files(session, tenant_id=auth.tenant_id, agent_id=agent_id)
    return [row.key for row in rows]


async def _remove_agent_key_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    agent_name: str,
    key: str,
    expected_ma_agent_id: str | None = None,
    origin_context_id: str | None = None,
) -> RemoveEnvCredentialResult:
    # Adding and removing a key are deliberately NOT symmetric. Adding is a
    # contribution: one new value, held by the requester alone, that overwrites
    # nothing — so any member may add one, to the seeded agent included. Removing
    # takes a key away from everyone who talks to the agent, and on a shared or
    # built-in agent that is the whole install's blast radius, so it needs an
    # admin. `key_remove` is in `decide_operation`'s attachment family, where the
    # admin check comes first: an admin can still remove a key from the built-in
    # agent, which is the point of gating rather than forbidding.
    #
    # _reject_system_agent and require_admin_for_reachable_agent still do not
    # apply: those guard the MA agent spec, and these keys are per-agent daimon
    # rows that never enter it.
    origin = await get_chat_origin(runtime, auth, origin_context_id)
    agent = await resolve_setup_agent(
        runtime,
        auth,
        name=agent_name,
        expected_ma_agent_id=expected_ma_agent_id,
        location_channel_id=origin_channel_id(origin),
    )
    await require_pin_write_access(runtime, auth, ma_agent=agent, origin=None, action=None)
    is_daimon_managed = agent.metadata.get(MA_METADATA_KEY_MANAGED) == "true"
    # Every name the agent answers to, live thread bindings and personal
    # defaults: a removal followed by a fresh add is a replacement, so it
    # needs the same wide check `key_replace` uses.
    facts = await reachability.target_facts(
        runtime,
        auth,
        "key_remove",
        agent_names=_agent_names(agent, agent_name),
        ma_agent_id=str(agent.id),
        is_daimon_managed=is_daimon_managed,
    )
    outcome = decide_operation("key_remove", is_admin=auth.admin_for(), target=facts)
    if outcome != "allow":
        raise ToolError(
            f"Removing {key} from '{agent_name}' needs {admin_noun(auth.platform)}, and the "
            f"caller is not one. Tell them an admin can ask Daimon: remove {key} from "
            f"{agent_name}. The key is unchanged. Do not retry."
        )
    agent_id: uuid.UUID = derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=str(agent.id))
    async with runtime.session_factory.begin() as session:
        # The store delete is idempotent (no raise when absent) — read first
        # so the result can report a truthful removed flag instead of an
        # unconditional success.
        rows = await list_agent_files(session, tenant_id=auth.tenant_id, agent_id=agent_id)
        was_present = any(row.key == key for row in rows)
        await delete_agent_file(
            session,
            tenant_id=auth.tenant_id,
            agent_id=agent_id,
            key=key,
            deleted_by_account_id=auth.account_id,
        )
    return RemoveEnvCredentialResult(agent_name=agent_name, key=key, removed=was_present)


def register_agent_removal_tools(mcp: FastMCP, runtime: McpRuntime) -> None:

    @mcp.tool
    async def remove_skill(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent_name: str,
        skill_id: str,
        expected_ma_agent_id: str | None = None,
        origin_context_id: str | None = None,
    ) -> AgentInfo:
        """Stop an agent using an attached skill, such as eda. Remove that one
        attachment while preserving other skills; it applies from the agent's next
        message, not the one running now.

        ``delete_skill`` destroys the shared workspace skill instead;
        ``update_agent`` adds existing skills and ``add_skill`` new ones. Accept a skill
        name or raw ``skill_id``. The resource and other agents stay intact. A built-in
        agent is refused; changing a default agent needs admin.
        Pass this turn's ``origin_context_id`` so its channel counts."""
        return await _remove_skill_impl(
            runtime,
            await _auth(ctx),
            agent_name=agent_name,
            skill_id=skill_id,
            expected_ma_agent_id=expected_ma_agent_id,
            origin_context_id=origin_context_id,
        )

    @mcp.tool
    async def remove_agent_key(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent_name: str,
        key: Annotated[
            str,
            Field(
                description=(
                    "Stored environment variable name, UPPER_SNAKE, e.g. TOGGL_TOKEN "
                    "or OPENAI_API_KEY; never the secret value."
                )
            ),
        ],
        expected_ma_agent_id: str | None = None,
        origin_context_id: str | None = None,
    ) -> RemoveEnvCredentialResult:
        """Revoke or remove an agent's stored API key or token, such as a Toggl key.

        Use ``request_agent_key`` to add a key privately and ``list_agent_keys`` to
        inspect stored names. Removing a missing key also succeeds; ``removed`` says
        whether it was present. This deletes the stored environment variable and never
        returns its secret value. Removing it stops it being supplied from the next
        message; it does not cancel it at the service or stop work already using it.
        Anyone may add a key, but removing one from an agent that answers a channel
        or the whole workspace needs an admin.
        Pass this turn's ``origin_context_id`` so its channel counts."""
        return await _remove_agent_key_impl(
            runtime,
            await _auth(ctx),
            agent_name=agent_name,
            key=key,
            expected_ma_agent_id=expected_ma_agent_id,
            origin_context_id=origin_context_id,
        )

    @mcp.tool
    async def list_agent_keys(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent_name: str,
        expected_ma_agent_id: str | None = None,
        origin_context_id: str | None = None,
    ) -> list[str]:
        """What keys does an agent have? List its stored API key names, never values.

        Use ``get_agent`` for skills and MCP access, ``request_agent_key`` to add
        keys or ``remove_agent_key`` to remove them. Stored names on this target
        are not proof that the answering agent can use those keys.
        Pass this turn's ``origin_context_id`` so its channel counts."""
        return await _list_agent_keys_impl(
            runtime,
            await _auth(ctx),
            agent_name=agent_name,
            expected_ma_agent_id=expected_ma_agent_id,
            origin_context_id=origin_context_id,
        )
