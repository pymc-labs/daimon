"""Copy an agent under a new name: the one copy behind every `fork_agent`.

The copy takes the source's prompt, model, tools, MCP definitions and skills
from its live MA state, with the default daimon MCP server and base toolset
guaranteed and the credential guidance applied. It starts with no credentials
and with only the servers a definition may hold (`definition_may_hold`): the
people who ask the copy reach their own connections. Skills scoped to the
source are uploaded again under the copy's own name, so the two never share a
skill id; skills scoped to another agent, and any copy that fails, are left
off and named. Its face starts rendering as soon as it exists, so its first
post has it. Whether it may be copied is `authorize(FORK)`'s: an admin's
call, and never a pinned agent. The chat `fork_agent` tool, the CLI and
channel isolation use it.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from contextlib import nullcontext
from dataclasses import dataclass
from typing import Literal, cast

import structlog
from anthropic import APIError, AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core import agent_lifecycle
from daimon.core.agent_guidance import apply_credential_guidance, has_new_own_tools_in
from daimon.core.agent_identity import queue_agent_face
from daimon.core.agent_ownership import record_agent_creator
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.authz import Action, Subject, authorize, build_agent_ref
from daimon.core.channel_backend import backend_refusal_causes, copy_host_rule
from daimon.core.config import Settings
from daimon.core.defaults.ma_index import (
    download_skill_version,
    find_agent_by_daimon_tag,
    find_agents_by_daimon_tag,
    list_agents_by_tenant,
    list_skills_strict,
)
from daimon.core.defaults.mcp_merge import merge_default_mcp_server, merge_default_mcp_toolset
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_FORKED_FROM,
    MA_METADATA_KEY_FORKED_IN,
    MA_METADATA_KEY_ISOLATED,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_SETUP_HIDDEN,
    build_metadata,
    forked_in,
    strip_tenant_prefix,
)
from daimon.core.defaults.owned import create_owned_record, owned_scope
from daimon.core.defaults.provisioning import derive_guild_account_uuid
from daimon.core.errors import AgentNameCollision, DaimonError, UserFacingError
from daimon.core.features.model_input import MEMORY_KEYS, guidance_applies, memory_applies
from daimon.core.features.snapshot import resolve_agent_features
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_connection_names import definition_may_hold
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import create_agent, retrieve_agent
from daimon.core.neutral_resources import HostAgentCopy, NeutralResourceHost
from daimon.core.reader_agent import refuse_reader_name_in_tenant
from daimon.core.skills.add import add_agent_skill
from daimon.core.skills.ingest import bundle_from_stored, left_off_reason
from daimon.core.skills.ownership import AttachedSkillOwnership, partition_copy_skills
from daimon.core.specs import merge_default_agent_toolset
from daimon.core.stores import agent_backends, agent_owners, agent_tool_rules, thread_agent_bindings
from daimon.core.stores.access_policy import AccessPolicyUnreadable, load_access_policy
from daimon.core.stores.domain import UserSkillRow
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.stores.user_skills import list_user_skills_for_tenant
from daimon.core.turn_hold import TurnHold
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import Scope
from mux.contracts.resources import Agent
from mux.errors import ProviderError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_FORK_COPY_FIELDS = frozenset(
    {"name", "model", "description", "system", "tools", "mcp_servers", "skills", "metadata"}
)


_log = structlog.get_logger(__name__)


@dataclass(frozen=True)
class AgentCopy:
    agent: BetaManagedAgentsAgent
    dropped_skills: tuple[str, ...]
    """Skills left off the copy: another agent's, or the source's own that failed to copy."""
    copied_skills: tuple[str, ...] = ()
    """The source's own skills, uploaded again under the copy's name."""


@dataclass(frozen=True)
class _OwnSkill:
    skill_id: str
    body: str
    version: str | None
    upload: UserSkillRow | None


@dataclass(frozen=True)
class _SkillSplit:
    kept: list[dict[str, object]]
    own: list[_OwnSkill]
    dropped: list[str]


async def _split_scoped_skills(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    source_name: str,
    skills: list[dict[str, object]],
) -> _SkillSplit:
    """Split off the skills scoped to one agent: a copy must not reach into another's."""
    if not any(skill.get("type") == "custom" for skill in skills):
        return _SkillSplit(skills, [], [])
    rows = {row.id: row for row in await list_skills_strict(anthropic)}
    body_by_id = {
        skill_id: body
        for skill_id, row in rows.items()
        if (body := strip_tenant_prefix(tenant_id=tenant_id, display_title=row.display_title or ""))
    }
    async with sessionmaker() as session:
        uploads = await list_user_skills_for_tenant(session, tenant_id=tenant_id)
    upload_by_id = {row.anthropic_id: row for row in uploads if row.anthropic_id}
    agent_names = [
        agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name
        for agent in await list_agents_by_tenant(
            anthropic, tenant_id=tenant_id, records=sessionmaker
        )
    ]
    attached: list[AttachedSkillOwnership] = []
    for skill in skills:
        skill_id = str(skill.get("skill_id"))
        body = body_by_id.get(skill_id)
        upload = upload_by_id.get(skill_id)
        pinned = skill.get("version")
        attached.append(
            AttachedSkillOwnership(
                id=skill_id,
                custom=skill.get("type") == "custom",
                title=body,
                version=str(pinned) if pinned else None,
                upload_owner=upload.agent_name if upload is not None else None,
            )
        )
    partition = partition_copy_skills(attached, source_name=source_name, agent_names=agent_names)
    own: list[_OwnSkill] = []
    for skill in partition.own:
        # The old consumer read latest_version only for source-owned skills.
        # Shared/catalog rows may be SDK-accepted partial records.
        latest = rows[skill.id].latest_version
        own.append(
            _OwnSkill(
                skill.id,
                skill.title,
                skill.version if skill.version is not None else latest,
                upload_by_id.get(skill.id),
            )
        )
    return _SkillSplit(
        [skills[position] for position in partition.kept_positions],
        own,
        list(partition.dropped),
    )


async def _no_recheck(_agent: BetaManagedAgentsAgent) -> None:
    """The copy was authorized as a whole and no channel reaches it yet."""


async def _copy_own_skills(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    source_name: str,
    copy: BetaManagedAgentsAgent,
    new_name: str,
    own: list[_OwnSkill],
) -> tuple[list[str], list[str]]:
    """Upload each of the source's own skills again as `copy`'s: (copied, failed)."""
    copied: list[str] = []
    failed: list[str] = []
    for skill in own:
        try:
            if skill.version is None:
                raise DaimonError(f"{skill.body} has no version to copy.")
            data = await download_skill_version(
                anthropic,
                skill_id=skill.skill_id,
                version=skill.version,
                scope=resource_scope(tenant_id=str(tenant_id)),
            )
            # A new skill under the copy's title, never a share of the source's id.
            added = await add_agent_skill(
                anthropic,
                sessionmaker,
                tenant_id=tenant_id,
                agent=await retrieve_agent(
                    anthropic,
                    copy.id,
                    scope=resource_scope(tenant_id=str(tenant_id)),
                    records=sessionmaker,
                ),
                agent_name=new_name,
                bundle=bundle_from_stored(data),
                origin=skill.upload.origin if skill.upload else f"copied from {source_name}",
                added_by_account_id=skill.upload.added_by_account_id if skill.upload else None,
                recheck=_no_recheck,
            )
        except (DaimonError, APIError, ProviderError) as exc:
            _log.warning(
                "agent_fork.skill_copy_failed",
                tenant_id=str(tenant_id),
                skill_id=skill.skill_id,
                skill=skill.body,
                why=(why := left_off_reason(exc, "couldn't be copied")),
                error=type(exc).__name__,
                causes=backend_refusal_causes(exc),
            )
            failed.append(f"{skill.body} ({why})")
            continue
        copied.append(f"{new_name}/{added.name}")
    return copied, failed


async def _record_copy_owner(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    source_id: str,
    copy_id: str,
    owner: uuid.UUID | Literal["source"] | None,
) -> None:
    if owner == "source":
        async with sessionmaker() as session:
            owner = await agent_owners.owner_of(
                session, tenant_id, derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=source_id)
            )
    if owner is None:
        return
    await record_agent_creator(
        sessionmaker,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=copy_id),
        account_id=owner,
    )


async def copy_agent(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    source: BetaManagedAgentsAgent | str,
    new_name: str,
    settings: Settings | None,
    subject: Subject,
    default_agent_name: str | None,
    extra_metadata: Mapping[str, str] | None = None,
    owner: uuid.UUID | Literal["source"] | None = None,
    answering: bool = False,
    hold: TurnHold | None = None,
    hide_setup: bool = False,
    queue_face: bool = True,
    on_provider_create: Callable[[str, Scope], None] | None = None,
) -> AgentCopy:
    """Create a copy of the source record or name, subject to the source's copy policy.

    `extra_metadata` is stamped on the copy too (an isolation copy's channel).
    `default_agent_name` is the deployment default, which gets no face.
    `owner` is who owns the copy: the person who made it, or `"source"` to keep
    the source agent's owner (a channel's copy); None leaves it admin-only.
    `answering`: `source` is the agent answering the subject's own chat turn
    (host-verified), which any person may copy; any other agent needs an admin.
    `hold` is the calling turn's hold, if any. `hide_setup` marks a copy whose
    inherited setup its non-admin owner may not read (`MA_METADATA_KEY_SETUP_HIDDEN`).
    The copy gets every tool rule its source has, so it runs no looser.
    Callers using a transaction-bound session factory queue the face after commit.
    When supplied, `on_provider_create` receives the ID and the scope used to create it
    before any follow-up writes. The caller owns cleanup through commit.
    """
    async with (
        agent_lifecycle.agent_creation(
            anthropic,
            sessionmaker,
            tenant_id=tenant_id,
            name=new_name,
            scope=resource_scope(tenant_id=str(tenant_id)),
            discard_error=lambda: agent_lifecycle.AgentDiscardFailedError(new_name),
        )
        if on_provider_create is None
        else nullcontext((None, sessionmaker))
    ) as (creation, records):
        assert records is not None
        remember = creation.remember if creation is not None else on_provider_create
        assert remember is not None
        if (creation is not None or isinstance(source, str)) and await find_agents_by_daimon_tag(
            anthropic, tenant_id=tenant_id, name=new_name, records=records
        ):
            raise AgentNameCollision(
                f"An agent named {new_name} already exists. Pick another name."
            )
        if isinstance(source, str):
            found = await find_agent_by_daimon_tag(
                anthropic, tenant_id=tenant_id, name=source, records=records
            )
            if found is None:
                raise UserFacingError(
                    "The agent you want to copy is missing. Choose another agent."
                )
            source = found
        async with records() as session:
            try:
                policy = await load_access_policy(session, tenant_id=tenant_id)
            except AccessPolicyUnreadable as exc:
                raise UserFacingError(
                    "The access settings can't be read. Ask an admin to check them."
                ) from exc
        source_name = source.metadata.get(MA_METADATA_KEY_NAME) or source.name
        decision = authorize(
            policy,
            subject=subject,
            action=Action.FORK,
            agent=build_agent_ref(source.name, source.metadata),
            answering=answering,
            hold=hold,
        )
        if decision.reason == "agent_has_rule":
            # The copy would run anywhere with the prompt and skills of one that may not.
            raise UserFacingError(
                "This agent has an agent rule limiting where it runs, so it can't be copied."
            )
        if not decision:
            raise UserFacingError("Only an admin can copy an agent.")
        await refuse_reader_name_in_tenant(
            anthropic, tenant_id=tenant_id, name=new_name, records=records
        )
        if source.id.startswith(DAIMON_ID_PREFIXES):
            made = await _copy_owned_agent(
                records,
                settings=settings,
                tenant_id=tenant_id,
                source=source,
                new_name=new_name,
                extra_metadata=extra_metadata,
                owner=owner,
                hide_setup=hide_setup,
                on_provider_create=remember,
            )
        else:
            made = await _copy_managed_agent(
                anthropic,
                records,
                tenant_id=tenant_id,
                source=source,
                source_name=source_name,
                new_name=new_name,
                settings=settings,
                extra_metadata=extra_metadata,
                owner=owner,
                hide_setup=hide_setup,
                on_provider_create=remember,
            )
    if queue_face:
        queue_agent_face(
            sessionmaker,
            tenant_id=tenant_id,
            agent_name=new_name,
            metadata=made.agent.metadata,
            default_agent_name=default_agent_name,
        )
    return made


async def _copy_managed_agent(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    source: BetaManagedAgentsAgent,
    source_name: str,
    new_name: str,
    settings: Settings | None,
    extra_metadata: Mapping[str, str] | None,
    owner: uuid.UUID | Literal["source"] | None,
    hide_setup: bool,
    on_provider_create: Callable[[str, Scope], None],
) -> AgentCopy:
    source_ma = await retrieve_agent(
        anthropic, source.id, scope=resource_scope(tenant_id=str(tenant_id))
    )
    params = source_ma.model_dump(mode="json")
    fork_params: dict[str, object] = {k: params[k] for k in _FORK_COPY_FIELDS if k in params}
    fork_params["name"] = new_name
    fork_params["metadata"] = build_metadata(
        tenant_id=tenant_id, name=new_name, account_id=derive_guild_account_uuid(tenant_id)
    ) | dict(extra_metadata or {})
    # A copy of a copy whose setup is hidden keeps it hidden (a channel's copy of a
    # member's private copy is still the member's).
    if hide_setup or source_ma.metadata.get(MA_METADATA_KEY_SETUP_HIDDEN) == "true":
        fork_params["metadata"][MA_METADATA_KEY_SETUP_HIDDEN] = "true"
    public = settings.mcp.public_url if settings is not None else None
    public_url = str(public) if public is not None else None
    servers = [s for s in params["mcp_servers"] if definition_may_hold(str(s["url"]), settings)]
    kept = {str(server["name"]) for server in servers}
    fork_params["mcp_servers"] = merge_default_mcp_server(servers, public_url)
    toolset = merge_default_mcp_toolset(
        [t for t in params["tools"] if t["type"] != "mcp_toolset" or t["mcp_server_name"] in kept],
        public_url,
    )
    # A fork copies raw MA state past `dump_agent_spec`, so the base toolset is guaranteed here.
    fork_params["tools"] = merge_default_agent_toolset(toolset)
    # An isolated reader mounts no secrets; the guidance would send it looking for them.
    # A copy takes its source's `guidance` until someone sets the copy's own.
    features = await resolve_agent_features(
        sessionmaker,
        None,
        tenant_id=tenant_id,
        agent_id=source_ma.id,
        keys=("guidance", *MEMORY_KEYS),
    )
    isolated = source_ma.metadata.get(MA_METADATA_KEY_ISOLATED) == "true"
    fork_params["system"] = apply_credential_guidance(
        str(fork_params.get("system") or ""),
        guidance=guidance_applies(isolated=isolated, features=features),
        isolated=isolated,
        new_tools=has_new_own_tools_in(fork_params["tools"]),
        memory=memory_applies(features),
    )
    split = await _split_scoped_skills(
        anthropic,
        sessionmaker,
        tenant_id=tenant_id,
        source_name=source_name,
        skills=cast("list[dict[str, object]]", fork_params.get("skills") or []),
    )
    if "skills" in fork_params:
        fork_params["skills"] = split.kept
    scope = resource_scope(tenant_id=str(tenant_id))
    created = await create_agent(anthropic, fork_params, scope=scope)
    on_provider_create(created.id, scope)
    await _copy_rules(
        sessionmaker,
        tenant_id=tenant_id,
        source_id=str(source.id),
        copy_id=created.id,
        new_name=new_name,
    )
    await _record_copy_owner(
        sessionmaker, tenant_id=tenant_id, source_id=str(source.id), copy_id=created.id, owner=owner
    )
    if not split.own:
        return AgentCopy(created, tuple(split.dropped))
    copied, failed = await _copy_own_skills(
        anthropic,
        sessionmaker,
        tenant_id=tenant_id,
        source_name=source_name,
        copy=created,
        new_name=new_name,
        own=split.own,
    )
    try:
        agent = await retrieve_agent(
            anthropic, created.id, scope=resource_scope(tenant_id=str(tenant_id))
        )
    except APIError as exc:
        # The copy exists: raising would leave it orphaned and unreported, so
        # return the create's snapshot; `copied_skills` names what it lacks.
        _log.warning(
            "agent_fork.reread_failed",
            tenant_id=str(tenant_id),
            agent_id=created.id,
            error=type(exc).__name__,
            causes=backend_refusal_causes(exc),
        )
        agent = created
    return AgentCopy(agent, (*split.dropped, *failed), tuple(copied))


async def _copy_rules(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    source_id: str,
    copy_id: str,
    new_name: str,
) -> None:
    """Copy its tool rules and its hosts, in one step, before ownership. Failure goes
    through the create's cleanup guard."""
    try:
        async with sessionmaker.begin() as session:
            await agent_tool_rules.copy_rules(
                session,
                tenant_id=tenant_id,
                source_agent_id=source_id,
                agent_id=copy_id,
                agent_name=new_name,
                set_by=f"copy-of:{source_id}",
            )
            await copy_host_rule(
                session,
                tenant_id=tenant_id,
                source_id=source_id,
                copy_id=copy_id,
                copy_name=new_name,
            )
    except Exception as exc:
        _log.warning(
            "agent_fork.rule_copy_failed",
            tenant_id=str(tenant_id),
            agent_id=copy_id,
            error=type(exc).__name__,
        )
        raise UserFacingError(
            "The copy couldn't take its source's tool rules, so it wasn't kept. "
            "Try again in a moment."
        ) from exc


async def _copy_owned_agent(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    settings: Settings | None,
    tenant_id: uuid.UUID,
    source: BetaManagedAgentsAgent,
    new_name: str,
    extra_metadata: Mapping[str, str] | None,
    owner: uuid.UUID | Literal["source"] | None,
    hide_setup: bool,
    on_provider_create: Callable[[str, Scope], None],
) -> AgentCopy:
    """Copy a Daimon-owned agent as another Daimon record on the same model.

    Its skills are neutral references, so they carry over as they are.
    """
    scope = resource_scope(tenant_id=str(tenant_id))
    record = await SelfHostedAgents(sessionmaker).resolve(scope, source.id)
    spec = record.spec
    metadata = build_metadata(
        tenant_id=tenant_id, name=new_name, account_id=derive_guild_account_uuid(tenant_id)
    ) | dict(extra_metadata or {})
    if hide_setup or (spec.metadata or {}).get(MA_METADATA_KEY_SETUP_HIDDEN) == "true":
        metadata[MA_METADATA_KEY_SETUP_HIDDEN] = "true"
    servers = tuple(s for s in spec.mcp_servers or () if definition_may_hold(s.url, settings))
    kept = {server.name for server in servers}
    features = await resolve_agent_features(
        sessionmaker, None, tenant_id=tenant_id, agent_id=source.id, keys=("guidance", *MEMORY_KEYS)
    )
    isolated = (spec.metadata or {}).get(MA_METADATA_KEY_ISOLATED) == "true"
    copy = spec.model_copy(
        update={
            "name": new_name,
            "metadata": metadata,
            "system": apply_credential_guidance(
                spec.system or "",
                guidance=guidance_applies(isolated=isolated, features=features),
                isolated=isolated,
                new_tools=has_new_own_tools_in(
                    [tool.model_dump(mode="json") for tool in spec.tools or ()]
                ),
                memory=memory_applies(features),
            ),
            "mcp_servers": servers or None,
            # An emptied list stays a list: no list at all would allow every built-in tool.
            "tools": None
            if spec.tools is None
            else tuple(
                tool for tool in spec.tools if tool.kind != "mcp_toolset" or tool.name in kept
            ),
        }
    )
    write_scope = owned_scope(tenant_id, None)
    created = await create_owned_record(
        sessionmaker,
        type(spec).model_validate(copy.model_dump(mode="json")),
        scope=write_scope,
        tenant_id=tenant_id,
    )
    on_provider_create(created.id, write_scope)
    await _copy_rules(
        sessionmaker,
        tenant_id=tenant_id,
        source_id=source.id,
        copy_id=created.id,
        new_name=new_name,
    )
    await _record_copy_owner(
        sessionmaker, tenant_id=tenant_id, source_id=source.id, copy_id=created.id, owner=owner
    )
    return AgentCopy(created, ())


async def awaits_its_switch(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    copy_ma_agent_id: str,
    metadata: Mapping[str, str] | None,
    responder_ma_agent_id: str | None,
    platform: str | None,
    parent_channel_id: str | None,
    thread_id: str | None,
) -> bool:
    """`copy_ma_agent_id` is a copy fork_agent made of this conversation's responder, in
    this conversation, still on the responder's provider and not answering here yet (J1).

    Its confirmed switch hands it this conversation and switches it in one step; any
    other copy (an older one, a channel rule's) is an ordinary agent. So is a helper
    copy (`fork_agent(as_helper=True)`): it carries no conversation stamp, as it works
    alongside the responder and its switch must never take this conversation from it.
    """
    stamp = metadata or {}
    if (
        responder_ma_agent_id is None
        or copy_ma_agent_id == responder_ma_agent_id
        or stamp.get(MA_METADATA_KEY_FORKED_FROM) != responder_ma_agent_id
        or stamp.get(MA_METADATA_KEY_FORKED_IN) != forked_in(platform, parent_channel_id, thread_id)
    ):
        return False
    if platform is not None and parent_channel_id is not None and thread_id is not None:
        handed = await thread_agent_bindings.get_binding(
            session,
            tenant_id=tenant_id,
            platform=platform,
            parent_channel_id=parent_channel_id,
            thread_id=thread_id,
        )
        if (
            thread_agent_bindings.answers_here(handed, thread_id)
            and handed is not None
            and handed.responder_ma_agent_id == copy_ma_agent_id
        ):
            return False
    copy, responder = (
        (revision.backend if revision is not None else None) or DEFAULT_BACKEND
        for revision in [
            await agent_backends.current(
                session, tenant_id, derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent)
            )
            for agent in (copy_ma_agent_id, responder_ma_agent_id)
        ]
    )
    return copy == responder


async def fork_agent(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    source_name: str,
    new_name: str,
    settings: Settings | None,
    subject: Subject,
    default_agent_name: str | None,
    extra_metadata: Mapping[str, str] | None = None,
    owner: uuid.UUID | Literal["source"] | None = None,
    on_provider_create: Callable[[str, Scope], None] | None = None,
) -> AgentCopy:
    """Resolve and copy an agent by name on the creation transaction."""
    return await copy_agent(
        anthropic,
        sessionmaker,
        tenant_id=tenant_id,
        source=source_name,
        new_name=new_name,
        settings=settings,
        subject=subject,
        default_agent_name=default_agent_name,
        extra_metadata=extra_metadata,
        owner=owner,
        queue_face=on_provider_create is None,
        on_provider_create=on_provider_create,
    )


async def fork_host_agent(
    host: NeutralResourceHost,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    source_name: str,
    new_name: str,
    subject: Subject,
    default_agent_name: str | None,
    settings: Settings | None = None,
    extra_metadata: Mapping[str, str] | None = None,
    on_provider_create: Callable[[Agent], None] | None = None,
) -> HostAgentCopy:
    """The same fork policy, with explicit neutral catalog/native resources.

    Admin-only (no `answering` path) and ownerless, unlike `copy_agent`: a member's
    copy is never made here. It doesn't copy tool rules (they are keyed by the
    provider agent id this neutral copy doesn't have yet); a hidden-setup source
    keeps the copy hidden.
    """
    tenant_id = uuid.UUID(host.scope.tenant_id)
    source = await host.find(source_name)
    if source is None:
        raise UserFacingError("The agent you want to copy is missing. Choose another agent.")
    if (source.revision.agent.spec.metadata or {}).get(MA_METADATA_KEY_SETUP_HIDDEN) == "true":
        extra_metadata = {**(extra_metadata or {}), MA_METADATA_KEY_SETUP_HIDDEN: "true"}

    async def recheck(agent: Agent) -> None:
        async with sessionmaker() as session:
            try:
                policy = await load_access_policy(session, tenant_id=tenant_id)
            except AccessPolicyUnreadable as exc:
                raise UserFacingError(
                    "The access settings can't be read. Ask an admin to check them."
                ) from exc
        decision = authorize(
            policy,
            subject=subject,
            action=Action.FORK,
            agent=build_agent_ref(agent.spec.name, agent.spec.metadata or {}),
        )
        if decision.reason == "agent_has_rule":
            raise UserFacingError(
                "This agent has an agent rule limiting where it runs, so it can't be copied."
            )
        if not decision:
            raise UserFacingError("Only an admin can copy an agent.")

    await recheck(source.revision.agent)
    made = await host.fork(
        source.revision.catalog_id,
        new_name,
        recheck=recheck,
        settings=settings,
        extra_metadata=extra_metadata,
        on_provider_create=on_provider_create,
    )
    async with sessionmaker.begin() as session:
        await copy_host_rule(
            session,
            tenant_id=tenant_id,
            source_id=source.id,
            copy_id=made.agent.id,
            copy_name=new_name,
        )
    if on_provider_create is None:
        queue_agent_face(
            sessionmaker,
            tenant_id=tenant_id,
            agent_name=new_name,
            metadata=made.agent.metadata,
            default_agent_name=default_agent_name,
        )
    return made


__all__ = ["AgentCopy", "copy_agent", "fork_agent", "fork_host_agent"]
