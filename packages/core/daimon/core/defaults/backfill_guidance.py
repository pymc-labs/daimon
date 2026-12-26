"""Refresh the safety preamble and guidance on existing user agents during tenant reconcile."""

from __future__ import annotations

import uuid

import structlog
from anthropic import AsyncAnthropic
from daimon.core.agent_guidance import apply_credential_guidance, has_new_own_tools_in
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_ISOLATED,
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
)
from daimon.core.features.model_input import MEMORY_KEYS, guidance_applies, memory_applies
from daimon.core.features.snapshot import Sessions, resolve_agent_features
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import update_agent_ignored

_log = structlog.get_logger(__name__)


async def backfill_credential_guidance(
    client: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    seeded_agent_ids: set[str],
    seeded_agent_names: set[str],
    seeded_account_id: uuid.UUID | None,
    sessions: Sessions | None = None,
) -> None:
    """Update only ``system`` on live user agents; never fail boot. An isolated agent
    gets the safety block alone; the `guidance` feature decides the rest."""
    updated = skipped = failed = 0
    try:
        agents = await list_agents_by_tenant(client, tenant_id=tenant_id)
    except Exception:
        _log.exception("agents.guidance_backfill_list_failed", tenant_id=str(tenant_id))
        _log.info(
            "agents.guidance_backfill_done",
            tenant_id=str(tenant_id),
            updated=updated,
            skipped=skipped,
            failed=1,
        )
        return

    for agent in agents:
        if (
            agent.id in seeded_agent_ids
            or (
                agent.metadata.get(MA_METADATA_KEY_NAME) in seeded_agent_names
                and agent.metadata.get(MA_METADATA_KEY_ACCOUNT)
                in (None, str(seeded_account_id) if seeded_account_id is not None else None)
            )
            or agent.archived_at is not None
            or agent.metadata.get(MA_METADATA_KEY_MANAGED) == "true"
        ):
            skipped += 1
            continue
        features = await resolve_agent_features(
            sessions, None, tenant_id=tenant_id, agent_id=agent.id, keys=("guidance", *MEMORY_KEYS)
        )
        isolated = agent.metadata.get(MA_METADATA_KEY_ISOLATED) == "true"
        guidance = guidance_applies(isolated=isolated, features=features)
        system = apply_credential_guidance(
            agent.system or "",
            guidance=guidance,
            isolated=isolated,
            new_tools=has_new_own_tools_in([tool.model_dump(mode="json") for tool in agent.tools]),
            memory=memory_applies(features),
        )
        if system == agent.system:
            skipped += 1
            continue
        try:
            # A conflict is left for the next boot, so this pass never overwrites
            # a concurrent edit using stale prompt text.
            await update_agent_ignored(
                client,
                agent.id,
                version=agent.version,
                payload={"system": system},
                scope=resource_scope(tenant_id=str(tenant_id)),
            )
        except Exception:
            failed += 1
            _log.exception(
                "agents.guidance_backfill_failed", agent_id=agent.id, tenant_id=str(tenant_id)
            )
            continue
        updated += 1
        _log.info("agents.guidance_backfilled", agent_id=agent.id, tenant_id=str(tenant_id))

    # Quiet when nothing changed: this runs inside CLI commands whose stdout
    # is JSON, and an every-run summary line would corrupt it.
    if not updated and not failed:
        return
    _log.info(
        "agents.guidance_backfill_done",
        tenant_id=str(tenant_id),
        updated=updated,
        skipped=skipped,
        failed=failed,
    )
