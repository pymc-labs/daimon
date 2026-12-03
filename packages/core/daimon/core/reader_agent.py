"""Derive a read-only reader variant of a publisher's agent.

A published report is answered by a *variant* of whatever
agent the publisher names, not a fixed generic `report-reader` agent. The
variant keeps the source's prompt, model and skills (so it answers in the
voice the client already knows) and loses every MCP server and every
`mcp_toolset` tool (so a report reader can never reach the source's
integrations).

Split in two, functional-core/imperative-shell:

- `derive_reader_spec` is the pure `AgentSpec -> AgentSpec` transform. No I/O,
  fully unit-testable, and the only place the isolation guarantees are
  decided.
- `ensure_reader_variant` is the thin shell: resolve the source agent on MA,
  derive its spec, then find-or-create-or-update the variant, keyed so that
  publishing twice from an unchanged source reuses one variant instead of
  creating a second.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Mapping
from typing import cast

import structlog
from anthropic import AnthropicError, AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsSkillParams
from daimon.core.defaults.ma_index import (
    find_agent_by_daimon_tag,
    find_agents_by_daimon_tag,
    list_agents_by_tenant,
)
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_CONVERTED_FROM,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_READER_OF,
    MA_METADATA_KEY_READER_SOURCE,
    MA_METADATA_KEY_SPEC_HASH,
    MA_METADATA_KEY_TENANT,
    READER_NAME_SUFFIX,
    build_metadata,
    compute_spec_fingerprint,
    reader_name_prefix,
    reader_name_source,
)
from daimon.core.defaults.skills import resolve_refs
from daimon.core.errors import AgentNameReserved, DaimonError, UserFacingError
from daimon.core.ma import update_agent_with_version_retry
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import create_agent, retrieve_agent_version, update_agent
from daimon.core.specs import AgentSpec, SkillRef, dump_agent_spec
from daimon.core.stores.agent_owners import with_owners
from mux.contracts.errors import ScopeViolation
from mux.errors import ProviderError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)

# Skill seeded from the defaults tree (its SKILL.md lands in a later plan)
# that teaches the model how to unpack and read the mounted report bundle.
READER_SKILL_NAME = "report-reader"

# Appended to the source agent's system prompt. Prose the model reads, not a
# spec citation — carries the five clauses the spec names for a reader
# variant's behaviour.
READER_BLOCK = """

## Answering questions about this report

You are now a reader for one published report, not the general-purpose \
agent you were before. Answer only from the bundle mounted in this session \
— never fall back on outside knowledge or on what you remember from other \
conversations. For every number you state, cite the file and the column it \
came from. If the bundle genuinely cannot answer a question, say so plainly \
instead of guessing or extrapolating a plausible-sounding figure — never \
invent data to fill a gap. Only rebuild or refit a model when the reader \
explicitly asks for it, and when you do, say up front that a refit takes a \
few minutes so they know to wait.
"""


def derive_reader_spec(source: AgentSpec) -> AgentSpec:
    """Pure transform: the source agent's spec, stripped to a report reader.

    - `name` gains a `-reader` suffix.
    - `isolated=True` and `mcp_servers=None` — a reader variant is created
      via `create_isolated_session` (no vault, no env mount), so it has
      nothing to authenticate an MCP server with.
    - `tools` drops every `mcp_toolset` entry, collapsing to `None` when
      nothing is left (an empty list and `None` are not equivalent to
      `dump_agent_spec`'s downstream merge).
    - `mcp_servers` and every `mcp_toolset` tool are dropped *together*:
      `AgentSpec._require_mcp_toolset_when_mcp_servers_set` rejects a spec
      that declares one without the other, so dropping only one half would
      raise at validation instead of producing a clean variant.
    - `skills` gains exactly one `report-reader` ref, added only when no
      existing ref already carries that `skill_id` — deriving from an
      already-derived spec must not duplicate it.
    - `system` gains `READER_BLOCK`, appended only when not already present,
      for the same idempotence reason.
    - `model`, `description`, `multiagent` and `skill_repos` carry through
      unchanged.

    `source` is never mutated — `model_copy` returns a new instance.
    """
    non_mcp_tools = [tool for tool in (source.tools or []) if tool.get("type") != "mcp_toolset"]
    skills = list(source.skills)
    if not any(ref.skill_id == READER_SKILL_NAME for ref in skills):
        skills.append(SkillRef(type="custom", skill_id=READER_SKILL_NAME))
    system = source.system or ""
    if READER_BLOCK not in system:
        system += READER_BLOCK
    return source.model_copy(
        update={
            "name": f"{source.name}{READER_NAME_SUFFIX}",
            "isolated": True,
            "mcp_servers": None,
            "tools": non_mcp_tools or None,
            "skills": skills,
            "system": system,
        }
    )


def refuse_reader_name(name: str, agent_names: Iterable[str]) -> None:
    """Refuse `name` when it is `<agent>-reader` for an agent among `agent_names`.

    That is the name `ensure_reader_variant` gives the agent's reader variant,
    so nobody may create, copy or rename an agent into it. A name ending in
    `-reader` with no such agent stays free, and an agent that already has the
    name is left alone (publishing then refuses to adopt it). Every path that
    names an agent calls this or `refuse_reader_name_in_tenant`.
    """
    if reader_name_source(name, agent_names) is not None:
        raise AgentNameReserved(name)


async def refuse_reader_name_in_tenant(
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    name: str,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> None:
    """`refuse_reader_name` against the tenant's live agents, by provider and config name."""
    if reader_name_prefix(name) is None:
        return  # no listing for a name that can't be one
    agents = await list_agents_by_tenant(client, tenant_id=tenant_id, records=records)
    refuse_reader_name(
        name, (n for a in agents for n in (a.name, a.metadata.get(MA_METADATA_KEY_NAME, "")))
    )


def _marked_in(metadata: Mapping[str, str], tenant_id: uuid.UUID) -> bool:
    return bool(metadata.get(MA_METADATA_KEY_READER_OF)) and metadata.get(
        MA_METADATA_KEY_TENANT
    ) == str(tenant_id)


async def daimon_made_readers(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agents: Iterable[tuple[str, Mapping[str, str]]],
) -> frozenset[str]:
    """The ids, among `agents` (Managed Agents id and metadata), of readers Daimon made here.

    A reader is born one: `ensure_reader_variant` writes `daimon_reader_of` and
    the tenant in the create itself, so its version 1 carries them. A person's
    agent that an older publish adopted got the stamps in a later update, so its
    version 1 lacks them, whatever its metadata now and whoever owns it. A
    conversion back to Claude copies a record's stamps into the agent it creates,
    and marks that create `daimon_converted_from`, which a reader's never has. An
    agent with any owner or co-owner is a person's too: only an admin can give a
    reader one, and the owner may then change it. The stamp and the owners are
    read first, so version 1 is fetched only for an agent that passed both; a
    failed fetch counts as not a reader. Both the reuse below and the
    shared-skill exemption (`daimon.core.skills.service.refuse_shared_skill`)
    decide through here. Readers are made on Managed Agents only.
    """
    stamped = {
        agent_id: derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
        for agent_id, metadata in agents
        if _marked_in(metadata, tenant_id)
    }
    if not stamped:
        return frozenset()
    async with sessionmaker() as session:
        owned = await with_owners(session, tenant_id, list(stamped.values()))
    made: set[str] = set()
    for agent_id in (agent_id for agent_id, key in stamped.items() if key not in owned):
        try:
            born = await retrieve_agent_version(
                anthropic, agent_id, 1, scope=resource_scope(tenant_id=str(tenant_id))
            )
        except (AnthropicError, ProviderError, ScopeViolation) as exc:
            # Imported here: `channel_backend` imports this module through `neutral_resources`.
            from daimon.core.channel_backend import backend_refusal_causes

            _log.warning(
                "reader_agent.first_version_unread",
                tenant_id=str(tenant_id),
                agent_id=agent_id,
                causes=backend_refusal_causes(exc),
            )
            continue
        if _marked_in(born.metadata, tenant_id) and (
            MA_METADATA_KEY_CONVERTED_FROM not in born.metadata
        ):
            made.add(agent_id)
    return frozenset(made)


async def ensure_reader_variant(
    anthropic: AsyncAnthropic,
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    source_name: str,
) -> BetaManagedAgentsAgent:
    """Find, create or update the reader variant of `source_name`, on MA only.

    Reuse is keyed on `daimon_reader_of`, a fingerprint of the *source's*
    shape: `daimon_spec_hash` off the source's own metadata when it carries
    one (every defaults-reconciled agent does), else a fingerprint of the
    source's `(id, version)` pair. Both change exactly when the source
    changes — a reconciled agent's spec hash moves on edit, and MA bumps
    `version` on every update regardless of how the agent got created — so
    either branch is a stable "has the source changed" signal.

    Raises `DaimonError` when `source_name` does not resolve to an agent on
    MA — fails loudly rather than silently falling back to a different
    agent. Raises `UserFacingError`, writing nothing, when an agent that is not
    a reader Daimon made (`daimon_made_readers`) holds the variant's name: it is
    never adopted. A reader Daimon made before the source stamp is updated,
    which stamps it.
    """
    backend_scope = resource_scope(
        tenant_id=str(tenant_id),
        account_id=str(account_id),
    )
    source_ma = await find_agent_by_daimon_tag(anthropic, tenant_id=tenant_id, name=source_name)
    if source_ma is None:
        raise DaimonError(f"agent {source_name!r} not found")

    reader_of = source_ma.metadata.get(MA_METADATA_KEY_SPEC_HASH) or compute_spec_fingerprint(
        {"agent_id": source_ma.id, "version": source_ma.version}
    )

    # The source's skills are already resolved MA skill params (real skill
    # ids, not authoring names) — reconstructed as SkillRef only so
    # `derive_reader_spec` can run its dedup check against them. They are
    # never re-resolved through `resolve_refs` (see below): a custom skill's
    # already-resolved id would not match any tenant display_title.
    source_skills = [
        SkillRef(type=skill.type, skill_id=skill.skill_id) for skill in source_ma.skills
    ]
    source_spec = AgentSpec(
        name=source_ma.name,
        model=source_ma.model.id,
        description=source_ma.description,
        system=source_ma.system,
        # A reader carries only the base agent toolset, which `dump_agent_spec`
        # injects (with always-allow) on every create/update. The source's
        # toolset is deliberately not round-tripped: the live agent response
        # carries per-tool fields (a `type` on each config entry) that the
        # create-params shape rejects, and a reader has no use for the
        # source's toolset overrides anyway.
        tools=None,
        # Likewise the source's MCP servers are not carried over: a reader has
        # none by construction, and a spec that names servers without their
        # paired toolset (which is exactly what the source looks like once its
        # tools are dropped) fails the spec's own validator.
        mcp_servers=None,
        skills=source_skills,
    )
    reader_spec = derive_reader_spec(source_spec)

    # Only the newly-derived `report-reader` ref is an authoring name that
    # needs resolving; every other entry in `reader_spec.skills` came
    # straight off `source_ma.skills` above and is already a resolved MA
    # skill param — pass it through unchanged instead of routing it through
    # `resolve_refs`'s display_title lookup (see `source_skills` comment).
    resolved_skills: list[BetaManagedAgentsSkillParams] = []
    new_refs: list[SkillRef] = []
    for ref in reader_spec.skills:
        if ref.skill_id == READER_SKILL_NAME:
            new_refs.append(ref)
        else:
            resolved_skills.append(
                cast("BetaManagedAgentsSkillParams", {"type": ref.type, "skill_id": ref.skill_id})
            )
    resolved_skills.extend(await resolve_refs(anthropic, refs=new_refs, tenant_id=tenant_id))

    reader_spec_dump = dump_agent_spec(reader_spec, mode="json")
    reader_spec_hash = compute_spec_fingerprint(
        {"spec": reader_spec_dump, "skills": resolved_skills}
    )
    # managed=False is load-bearing: a variant stamped managed would be
    # archived by the next `defaults apply` sweep because it is not in the
    # seeded spec list.
    metadata = build_metadata(
        tenant_id=tenant_id,
        name=reader_spec.name,
        account_id=account_id,
        managed=False,
        spec_hash=reader_spec_hash,
        isolated=True,
    )
    metadata[MA_METADATA_KEY_READER_OF] = reader_of
    metadata[MA_METADATA_KEY_READER_SOURCE] = "\n".join(
        dict.fromkeys(name for name in (source_name, source_ma.name) if name)
    )

    matches = await find_agents_by_daimon_tag(anthropic, tenant_id=tenant_id, name=reader_spec.name)
    made = await daimon_made_readers(
        anthropic, sessionmaker, tenant_id=tenant_id, agents=[(m.id, m.metadata) for m in matches]
    )
    taken = next((m for m in matches if m.id not in made), None)
    if taken is not None:
        # A person's agent has the name: adopting it would hand it the source's
        # prompt and skills, and stamp it as the source's reader.
        # Archiving is the way out for every such agent: a rename skips one that
        # carries a reader's stamps (`agent_rename.plan_from_listing`).
        shown = taken.metadata.get(MA_METADATA_KEY_NAME) or taken.name
        raise UserFacingError(
            f"This report can't be published while another agent is named {shown}. "
            f"An admin can archive {shown}; then publish again."
        )
    match = matches[0] if matches else None

    if match is None:
        # No `queue_agent_face`: a reader answers a published report and never posts in chat.
        return await create_agent(
            anthropic,
            {**dump_agent_spec(reader_spec), "skills": resolved_skills, "metadata": metadata},
            scope=backend_scope,
        )

    if (
        match.metadata.get(MA_METADATA_KEY_READER_OF) == reader_of
        and match.metadata.get(MA_METADATA_KEY_SPEC_HASH) == reader_spec_hash
        and match.metadata.get(MA_METADATA_KEY_READER_SOURCE)
        == metadata[MA_METADATA_KEY_READER_SOURCE]
    ):
        # Reuse across publishes: neither the source nor the derived shape
        # changed since the variant was last written. No MA write.
        return match

    async def _apply(fresh: BetaManagedAgentsAgent) -> BetaManagedAgentsAgent:
        return await update_agent(
            anthropic,
            fresh.id,
            payload={
                **dump_agent_spec(reader_spec),
                "skills": resolved_skills,
                "metadata": cast("dict[str, str | None]", metadata),
            },
            version=fresh.version,
            scope=backend_scope,
        )

    return await update_agent_with_version_retry(anthropic, match.id, _apply, scope=backend_scope)
