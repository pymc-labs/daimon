"""A workflow step picks its own model on OpenAI, Gemini and self-hosted alike.

Publish and the run apply one rule to a step's `model` on every provider: any model its
place's provider offers runs, the lane's own or another, and one it doesn't offer is
refused at publish and at the run alike.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.channel_backend import channel_ref
from daimon.core.config import Settings
from daimon.core.defaults.owned import owned_scope
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.selfhosted_models import catalog_row
from daimon.core.stores import mux_state, selfhosted_catalog
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import SelfHostedSetupRow
from daimon.core.stores.selfhosted_resources import SelfHostedEnvironments
from daimon.core.thread_models import step_revision
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.workflows.preflight import provider_refusals
from daimon.core.workflows.spec import parse_spec
from daimon.testing.factories import make_tenant
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import Provider
from mux.contracts.resources import EnvironmentSpec
from mux.drivers.selfhosted.wire import ModelEntry
from mux.profiles import backend_profile, selectable_models
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

TOKEN_VAR = "DAIMON_SELFHOSTED__HARNESS_TOKEN_PRIMARY"
PRICE = {"input": "0.1", "output": "0.3", "source": "reported", "as_of": "2026-12-01T00:00:00Z"}
GATEWAY = ("openrouter/acme/swift-1", "openrouter/acme/deep-2")


async def _offered_models(session: AsyncSession, tenant_id: uuid.UUID, provider: Provider):
    """Two models `provider` offers the team; self-hosted's come from its harness catalog."""
    if provider != "selfhosted":
        return selectable_models(provider)[:2]
    native = {"harness_url": "https://harness.example/", "auth_ref": TOKEN_VAR}
    created = await SelfHostedEnvironments(
        async_sessionmaker(bind=session.bind, expire_on_commit=False)
    ).create(
        owned_scope(tenant_id, None),
        EnvironmentSpec(
            name="default",
            execution="self_hosted",
            native_config=ExtensionConfig(
                namespace="selfhosted.environment", version=1, value=native
            ),
        ),
        key="test-environment",
    )
    environment = created.ref.id
    setup = SelfHostedSetupRow(
        tenant_id=tenant_id, environment_id=environment, agent_id="sh_agent_a",
        harness_origin="https://harness.example", auth_ref=TOKEN_VAR, default_model=GATEWAY[0],
    )  # fmt: skip
    await selfhosted_catalog.upsert_setup(session, setup)
    entries = [{"id": m, "provider": "openrouter", "name": m, "supports": ["tools"], "price": PRICE}
               for m in GATEWAY]  # fmt: skip
    rows = [
        catalog_row(ModelEntry.model_validate(e), tenant_id=tenant_id,
                    environment_id=environment, now=datetime.now(UTC))
        for e in entries
    ]  # fmt: skip
    await selfhosted_catalog.replace_models(
        session, tenant_id=tenant_id, environment_id=environment, rows=rows
    )
    return GATEWAY


def _place(tenant_id: uuid.UUID, model: str) -> Any:
    nodes: dict[str, Any] = {
        "a": {"kind": "agent", "agent": "helper", "instructions": "go", "model": model,
              "next": "f"},
        "f": {"kind": "finish"},
    }  # fmt: skip
    spec = parse_spec({"schema": "daimon.workflow/v1", "name": "T", "start": "a", "nodes": nodes})
    workflow = SimpleNamespace(
        id=uuid.uuid4(), tenant_id=tenant_id, name="T", home_channel_id="C1", made_in=None,
        converted_from=None, updated_at=datetime.now(UTC),
    )  # fmt: skip
    return SimpleNamespace(tenant_id=tenant_id, spec=spec, workflow=workflow, mode="test")


@pytest.mark.parametrize("provider", ["openai", "gemini", "selfhosted"])
async def test_publish_and_the_run_take_any_offered_model_and_refuse_the_rest(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, provider: Provider
) -> None:
    for key in DEFAULT_KEY_ENV.values():
        monkeypatch.setenv(key, "set")
    tenant = await make_tenant(db_session)
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(enabled_backends=("anthropic", provider)),
    )
    own, other = await _offered_models(db_session, tenant.id, provider)
    selection = BackendConfig(backend=provider, profile=backend_profile(provider), model=own)
    lane = await mux_state.put_config_revision(
        db_session,
        ConfigRevision.create(channel_ref(tenant.id, "slack", "C1"), 1, resolve_default(selection)),
    )
    await db_session.commit()
    settings = cast("Settings", None)  # read only for a Code step
    for model, offered in ((own, True), (other, True), ("acme/unoffered-0", False)):
        refused = await provider_refusals(db_session, settings, _place(tenant.id, model), "slack")
        try:
            ran = (await step_revision(db_session, lane, model, settings=None)).model
        except AdmissionDenied as denied:
            assert (denied.cause, denied.provider) == ("model_unavailable", provider)
            ran = None
        assert [r.reason for r in refused] == ([] if offered else ["model_unavailable"]), model
        assert ran == (model if offered else None), "the run takes what publish takes"
