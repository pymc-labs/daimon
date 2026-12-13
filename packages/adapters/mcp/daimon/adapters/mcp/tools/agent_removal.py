"""Agent removal tools: detach_mcp_server, remove_skill, remove_agent_key,
list_agent_keys.

``register_agent_removal_tools(mcp, runtime)`` wires the ``@mcp.tool`` closures
for this group; each closure delegates to a module-private ``_*_impl``
coroutine that can be unit-tested without a FastMCP Context.

A sibling of ``agents.py`` rather than more of it: these four tools close the
last gap between what other setup surfaces can do to an agent and what
chatting with the agent can do — detach an attached MCP server, detach an
attached skill, remove an env variable, and enumerate the env variable key
names currently set (never their values).
"""

from __future__ import annotations

import time
import uuid
from collections import OrderedDict
from typing import Annotated, Final, cast

import anthropic
from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsSkillParams
from anthropic.types.beta.agent_create_params import Tool
from anthropic.types.beta.beta_managed_agents_url_mcp_server_params import (
    BetaManagedAgentsURLMCPServerParams,
)
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import reachability
from daimon.adapters.mcp.tools._call_place import place_for, switch_for
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._pin_guard import require_pin_write_access
from daimon.adapters.mcp.tools._words import admin_noun
from daimon.adapters.mcp.tools.agents import (
    AgentInfo,
    _build_agent_info,  # pyright: ignore[reportPrivateUsage]
    _ma_tool_to_param,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.setup_target import (
    get_chat_origin,
    origin_channel_id,
    resolve_setup_agent,
)
from daimon.adapters.mcp.tools.skill_uploads import require_skill_change
from daimon.core import key_saves, space_reads
from daimon.core.agent_mcp_credentials import forget_mirrored_mcp_token
from daimon.core.call_place import CallPlace
from daimon.core.defaults.mcp_merge import get_reserved_mcp_rejection
from daimon.core.defaults.metadata import MA_METADATA_KEY_MANAGED, MA_METADATA_KEY_NAME
from daimon.core.defaults.skills import resolve_custom_skill_titles
from daimon.core.ma import update_agent_with_version_retry
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import update_agent
from daimon.core.operation_policy import decide_operation
from daimon.core.stores.agent_files import delete_agent_file, list_agent_files
from daimon.core.stores.agent_mcp_credentials import (
    delete_credential as delete_agent_mcp_credential,
)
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


async def _detach_mcp_server_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    agent_name: str,
    server_name: str,
    expected_ma_agent_id: str | None = None,
    origin_context_id: str | None = None,
) -> AgentInfo:
    # Reserved-name check first and unconditionally — before any agent lookup
    # or I/O, mirroring _attach_mcp_server_impl's guard.
    rejection = get_reserved_mcp_rejection(server_name=server_name, url="", public_url=None)
    if rejection is not None:
        raise ToolError(rejection)

    origin = await get_chat_origin(runtime, auth, origin_context_id)
    agent = await resolve_setup_agent(
        runtime,
        auth,
        name=agent_name,
        expected_ma_agent_id=expected_ma_agent_id,
        location_channel_id=origin_channel_id(origin),
    )
    await require_pin_write_access(runtime, auth, ma_agent=agent, origin=None, action=None)
    # `mcp_remove` sits in `decide_operation`'s attachment family, not the spec
    # family `_reject_system_agent` enforces: the token form attaches a server
    # to the seeded agent for any member, and the defaults reconciler unions
    # whatever foreign servers MA holds, so detaching one can never drift the
    # seed. Gating removal harder than the attach it undoes is what left a
    # rejected Notion token stuck on the built-in agent with no way off, even
    # for an admin. Now an admin may always detach, and a member may detach
    # from an agent nobody has scoped; a member's own attach to a shared agent
    # still needs an admin to undo, because the removal reaches everyone.
    is_daimon_managed = agent.metadata.get(MA_METADATA_KEY_MANAGED) == "true"
    facts = await reachability.target_facts(
        runtime,
        auth,
        "mcp_remove",
        agent_names=_agent_names(agent, agent_name),
        ma_agent_id=str(agent.id),
        is_daimon_managed=is_daimon_managed,
    )
    outcome = decide_operation("mcp_remove", is_admin=auth.admin_for(), target=facts)
    if outcome != "allow":
        raise ToolError(
            f"Disconnecting '{server_name}' from '{agent_name}' needs {admin_noun(auth.platform)}, "
            "and the caller is not one. Tell them an admin can ask Daimon: disconnect "
            f"{server_name} from {agent_name}. Nothing was changed. Do not retry."
        )

    existing = list(agent.mcp_servers or [])
    target_server = next((s for s in existing if s.name == server_name), None)
    if target_server is None:
        attached = ", ".join(s.name for s in existing) or "none"
        raise ToolError(
            f"'{server_name}' is not attached to '{agent_name}'. Currently attached: {attached}"
        )

    # Version-retry closure: mcp_servers and the matching mcp_toolset tool
    # entry are recomputed from `fresh` on every attempt and removed together
    # — MA rejects an agent whose mcp_servers aren't each referenced by a
    # mcp_toolset, so leaving one behind would make the update inconsistent.
    async def _apply(fresh: BetaManagedAgentsAgent) -> BetaManagedAgentsAgent:
        fresh_existing = list(fresh.mcp_servers or [])
        new_mcp_servers: list[BetaManagedAgentsURLMCPServerParams] = [
            {"name": s.name, "type": "url", "url": s.url}
            for s in fresh_existing
            if s.name != server_name
        ]
        new_tools: list[Tool] = []
        for t in fresh.tools:
            if t.type == "mcp_toolset" and t.mcp_server_name == server_name:
                continue
            new_tools.append(_ma_tool_to_param(t))
        return await update_agent(
            runtime.client,
            fresh.id,
            version=fresh.version,
            payload={"mcp_servers": new_mcp_servers, "tools": new_tools},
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
    # The shared token the form stored for this URL is mirrored into every
    # caller's vault at session create; without these deletes a re-attach at
    # the same URL would silently reuse the token that was just rejected. The
    # stored token goes first, so a mirror that starts after it has nothing to copy.
    agent_id: uuid.UUID = derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=str(agent.id))
    async with runtime.session_factory.begin() as session:
        await delete_agent_mcp_credential(
            session,
            tenant_id=auth.tenant_id,
            agent_id=agent_id,
            mcp_server_url=target_server.url.rstrip("/"),
        )
    failed = await forget_mirrored_mcp_token(
        runtime.client,
        sessionmaker=runtime.session_factory,
        tenant_id=auth.tenant_id,
        agent_id=agent_id,
        mcp_server_url=target_server.url,
    )
    if failed:
        raise ToolError(
            f"'{server_name}' is disconnected from '{agent_name}' and its saved key is deleted, "
            "but some saved copies of that key could not be removed. "
            "Tell them an operator needs to remove those copies. Do not retry."
        )
    return await _build_agent_info(runtime.client, updated, tenant_id=auth.tenant_id)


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
        runtime.client, agents=[agent], tenant_id=auth.tenant_id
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
    return await _build_agent_info(runtime.client, updated, tenant_id=auth.tenant_id)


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
    found = await _keys_here(runtime, auth, "the list of saved keys")
    if found is not None:
        here, place = found
        async with runtime.session_factory() as session:
            shown = await key_saves.listed(session, here)
        _remember_listed(place, shown)
        return [k.key for k in shown]
    agent_id: uuid.UUID = derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=str(agent.id))
    async with runtime.session_factory() as session:
        rows = await list_agent_files(session, tenant_id=auth.tenant_id, agent_id=agent_id)
    return [row.key for row in rows]


async def _keys_here(
    runtime: McpRuntime, auth: AuthIdentity, held: str
) -> tuple[key_saves.Here, CallPlace] | None:
    """None Off and Report only (today's keys by agent); where the call is, Spaces On. A
    switch with no value refuses, in the one wording, `held` being what it holds back."""
    mode = await space_reads.key_mode(switch_for(runtime, auth))
    if mode == "by agent":
        return None
    if mode == "none":
        raise ToolError(space_reads.unknown_key_text(held))
    place = await place_for(runtime, auth)()
    here = await key_saves.here_at(runtime.session_factory, place, admin=auth.admin_for())
    return here, place


# ---- What a list showed, for the removal after it (Spaces On) -------------------------------

#: How long a list's copies stand for a removal after it, and how many lists are kept.
_LISTED_FOR: Final = 3600.0
_LISTED_MAX: Final = 4096
_Seen = tuple[uuid.UUID, uuid.UUID | None, tuple[str, str | None, str | None], str | None]
#: The copies `list_agent_keys` last showed a person at a place, by key: what
#: `remove_agent_key` removes there, so a copy replaced since is never removed unseen. Server
#: side, so the tools' arguments and answers stay as they are; kept in this process only, and
#: a removal with no list standing acts on the copy the place lists at the time.
_listed: OrderedDict[_Seen, tuple[float, dict[str, key_saves.Listed]]] = OrderedDict()


def _seen_at(place: CallPlace) -> _Seen:
    return (place.tenant_id, place.person, place.path, place.speaks_in)


def _remember_listed(place: CallPlace, shown: list[key_saves.Listed]) -> None:
    at = _seen_at(place)
    _listed.pop(at, None)
    _listed[at] = (time.monotonic() + _LISTED_FOR, {k.key: k for k in shown})
    while len(_listed) > _LISTED_MAX:
        _listed.popitem(last=False)


def _listed_copy(place: CallPlace, key: str) -> key_saves.Listed | None:
    """The copy of `key` the last list at `place` showed, while that list stands."""
    found = _listed.get(_seen_at(place))
    if found is None:
        return None
    until, copies = found
    if until < time.monotonic():
        _listed.pop(_seen_at(place), None)
        return None
    return copies.get(key)


def _forget_listed(place: CallPlace, key: str) -> None:
    found = _listed.get(_seen_at(place))
    if found is not None:
        found[1].pop(key, None)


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
    found = await _keys_here(runtime, auth, key)
    if found is not None:
        here, place = found
        seen = _listed_copy(place, key)
        if seen is not None and seen.note is not None and not here.admin:
            # The list showed this copy as one only an admin changes: say that line.
            raise ToolError(f"{key}: {seen.note} The key is unchanged. Do not retry.")
        try:
            removed = await key_saves.remove(
                runtime.session_factory,
                here,
                key=key,
                version=None if seen is None else seen.version,
            )
        except key_saves.KeySaveRefused as exc:
            if exc.kind == "stale":
                raise ToolError(
                    f"{key} changed after the keys were listed, so it was not removed. "
                    "List the keys again and check with them before removing it."
                ) from exc
            raise ToolError(f"{exc} The key is unchanged. Do not retry.") from exc
        _forget_listed(place, key)
        return RemoveEnvCredentialResult(agent_name=agent_name, key=key, removed=removed)
    agent_id: uuid.UUID = derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=str(agent.id))
    async with runtime.session_factory.begin() as session:
        # The store delete is idempotent (no raise when absent) — read first
        # so the result can report a truthful removed flag instead of an
        # unconditional success.
        rows = await list_agent_files(session, tenant_id=auth.tenant_id, agent_id=agent_id)
        was_present = any(row.key == key for row in rows)
        await delete_agent_file(session, tenant_id=auth.tenant_id, agent_id=agent_id, key=key)
    return RemoveEnvCredentialResult(agent_name=agent_name, key=key, removed=was_present)


def register_agent_removal_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool
    async def detach_mcp_server(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent_name: str,
        server_name: Annotated[
            str, Field(description="Name of the attached MCP server to disconnect.")
        ],
        expected_ma_agent_id: str | None = None,
        origin_context_id: str | None = None,
    ) -> AgentInfo:
        """Disconnect an MCP server such as Linear or Notion from an agent. Detach
        the named connection and its tools while preserving other servers and
        skills, and forget the shared token stored for it; the change reaches the
        agent on its next message, not the one running now.

        ``attach_mcp_server`` adds public endpoints; ``request_mcp_token`` and
        ``request_mcp_oauth`` enroll authenticated connections. The built-in
        daimon server cannot be removed. Use this when a connection keeps
        failing: an admin can disconnect from any agent, built-in Daimon
        included; a member can disconnect from an agent that is not a channel or
        workspace default.
        Pass this turn's ``origin_context_id`` so its channel counts."""
        return await _detach_mcp_server_impl(
            runtime,
            await _auth(ctx),
            agent_name=agent_name,
            server_name=server_name,
            expected_ma_agent_id=expected_ma_agent_id,
            origin_context_id=origin_context_id,
        )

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
