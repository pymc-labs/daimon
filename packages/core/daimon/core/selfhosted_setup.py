"""The deployment's own harness, as the setup of every team without one of its own.

Everything here is computed from `DAIMON_SELFHOSTED__*`: nothing is stored, so a new team
has it at once and a changed address reaches every team that follows the deployment. Its
agent and environment records are answered by id only (`deployment_record`), so no list,
picker or count shows them.
"""

from __future__ import annotations

import os
import uuid
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Final, Literal
from urllib.parse import urlsplit

from daimon.core._models import SelfHostedAgentRecord, SelfHostedEnvironmentRecord
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec, EnvironmentSpec
from mux.drivers.selfhosted import HarnessConfig
from mux.profiles.selfhosted import LOOP

if TYPE_CHECKING:
    from daimon.core.config import SelfHostedSettings, Settings
    from daimon.core.stores.domain import SelfHostedSetupRow

TOKEN_PREFIX: Final = "DAIMON_SELFHOSTED__HARNESS_TOKEN_"
DEPLOYMENT_TOKEN: Final = f"{TOKEN_PREFIX}PRIMARY"
HARNESS_URL: Final = "DAIMON_SELFHOSTED__HARNESS_URL"
DEPLOYMENT_TEAM: Final = uuid.UUID(int=0)
"""Stands for no team where a read is the deployment's own, as the scheduler's is."""

_IDS: Final = uuid.UUID("5a0a3c1e-6b0e-4b53-9d0f-0f1a7a5a4c11")
_CREATED: Final = datetime(2026, 1, 1, tzinfo=UTC)

HarnessProblem = Literal["harness_url_missing", "harness_token_missing"]


def harness_origin(url: str) -> str:
    """`scheme://host[:port]`, lowercased: what a setup's `harness_origin` holds."""
    parts = urlsplit(url)
    host = parts.hostname or ""
    host = f"[{host}]" if ":" in host else host
    port = f":{parts.port}" if parts.port is not None else ""
    return f"{parts.scheme.lower()}://{host}{port}"


def harness_config(settings: SelfHostedSettings) -> HarnessConfig:
    return HarnessConfig.model_validate(
        {
            "harness_url": settings.harness_url,
            "auth_ref": DEPLOYMENT_TOKEN,
            "allow_insecure_http": settings.allow_insecure_http,
        }
    )


def _settings() -> SelfHostedSettings:
    """The process env's own values, as the harness token and the provider keys are read."""
    from daimon.core.config import SelfHostedEnvSettings  # it reads the stores this serves

    return SelfHostedEnvSettings().selfhosted


def harness_on(settings: Settings | None) -> bool:
    """The `selfhosted_harness` deployment switch; without settings the process env answers."""
    from daimon.core.features.snapshot import deployment_on

    return deployment_on(settings, "selfhosted_harness", "*")


def _token_set() -> bool:
    return bool(os.environ.get(DEPLOYMENT_TOKEN, "").strip())


def harness_problem() -> HarnessProblem | None:
    """Which half of the deployment's harness is missing; None when both or neither are set."""
    url = _settings().harness_url is not None
    if url == _token_set():
        return None
    return "harness_token_missing" if url else "harness_url_missing"


def deployment_setup(tenant_id: uuid.UUID) -> SelfHostedSetupRow | None:
    """The setup of a team without its own; None unless the harness URL and token are set.

    The environment's id names its address, so a conversation begun on another address
    starts a new session. An empty `default_model` is one Daimon picks from the offer.
    """
    from daimon.core.stores.domain import SelfHostedSetupRow  # the stores read this module

    settings = _settings()
    if settings.harness_url is None or not _token_set():
        return None
    routing = harness_config(settings).model_dump_json()
    return SelfHostedSetupRow(
        tenant_id=tenant_id,
        environment_id=f"sh_env_{uuid.uuid5(_IDS, f'{tenant_id}:{routing}').hex}",
        agent_id=f"sh_agent_{uuid.uuid5(_IDS, str(tenant_id)).hex}",
        harness_origin=harness_origin(settings.harness_url),
        auth_ref=DEPLOYMENT_TOKEN,
        default_model=settings.default_model or "",
        side_call_model=settings.side_call_model,
        infrastructure_usd=settings.infrastructure_usd,
        reply_limit_cents=int(settings.reply_limit_usd * 100),
    )


_last_read: dict[str, str] = {}


def note_harness_read(result: str) -> None:
    """`ok`, or why the deployment's harness gave this process no model list."""
    _last_read["result"] = result


def harness_status() -> str:
    """The deployment's harness for the operator: `off`, `not_set`, the half that is missing,
    `ok`, or why it last gave no list; `set` where this process has not asked it."""
    if not harness_on(None):
        return "off"
    problem = harness_problem()
    if problem is not None:
        return problem
    if deployment_setup(DEPLOYMENT_TEAM) is None:
        return "not_set"
    return _last_read.get("result", "set")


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
    config = harness_config(_settings())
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
