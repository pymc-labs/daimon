"""The harness agent and environment of a team without its own `daimon selfhosted init`: rows
made from the deployment's settings (`daimon.core.selfhosted_setup`), never saved."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Final

from daimon.core._models import SelfHostedAgentRecord, SelfHostedEnvironmentRecord
from daimon.core.selfhosted_setup import deployment_setup, harness_config, process_settings
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec, EnvironmentSpec
from mux.profiles.selfhosted import LOOP

_CREATED: Final = datetime(2026, 1, 1, tzinfo=UTC)


def deployment_record(
    tenant_id: uuid.UUID, record_id: str
) -> SelfHostedAgentRecord | SelfHostedEnvironmentRecord | None:
    """The harness agent or environment `deployment_setup` names, as an unsaved row."""
    setup = deployment_setup(tenant_id)
    if setup is None or record_id not in (setup.agent_id, setup.environment_id):
        return None
    if record_id == setup.agent_id:
        # A turn serves its own agent's spec on this record; this one never answers anyone.
        agent = AgentSpec(
            name="self-hosted", model=ModelRef(provider=LOOP.provider, id="deployment/default")
        )
        return SelfHostedAgentRecord(
            id=record_id,
            tenant_id=tenant_id,
            name=agent.name,
            spec=agent.model_dump(mode="json"),
            skill_attachments=[],
            revision=1,
            created_at=_CREATED,
            updated_at=_CREATED,
        )
    config = harness_config(process_settings())
    environment = EnvironmentSpec(
        name="self-hosted",
        execution="self_hosted",
        native_config=ExtensionConfig(
            namespace="selfhosted.environment", version=1, value=config.model_dump(mode="json")
        ),
    )
    return SelfHostedEnvironmentRecord(
        id=record_id,
        tenant_id=tenant_id,
        name=environment.name,
        spec=environment.model_dump(mode="json"),
        revision=1,
        created_at=_CREATED,
        updated_at=_CREATED,
    )
