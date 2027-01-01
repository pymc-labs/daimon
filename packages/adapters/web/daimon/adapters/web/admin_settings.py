"""`/api/admin/settings`: the workspace's web chat agent, who may use the agents, and the
self-hosted models it offers.

The switches for web modules, direct messages, read-only DM memory and typed mentions are
features; the feature list is their one place."""

from __future__ import annotations

import uuid
from dataclasses import asdict
from typing import Any, Literal

from daimon.adapters.web.admin_common import WorkspaceAdmin, admin_of, listed_agents, refused
from daimon.adapters.web.audit import audit
from daimon.adapters.web.caller import WebCaller
from daimon.adapters.web.runtime import WebRuntime
from daimon.core import web_admin
from daimon.core import workspace_settings as access_settings
from daimon.core.agent_configuration import configuration_refusal
from daimon.core.authz import Subject
from daimon.core.channel_backend import (
    NO_CAPTURE,
    AgentBackendRefused,
    AgentBackendService,
    BackendActor,
    make_backend_service,
)
from daimon.core.stores import web_workspace_settings as workspace_settings
from daimon.core.stores.access_policy import (
    PolicyBase,
    PolicyBusyError,
    PolicyMovedOn,
    policy_base,
)
from daimon.core.web_admin import WebAdminError
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, ConfigDict, model_validator

_BUSY = "Settings are being changed. Try again."


class InvokersChange(BaseModel):
    """Who may start turns: everyone, or exactly these people."""

    everyone: bool = False
    people: list[uuid.UUID] = []


class SettingsChange(BaseModel):
    """One setting, and the `revision` of the settings it was chosen from. Only these fields;
    a removed one (modules, dm_enabled, ...) is a 422, not a silent no-op."""

    model_config = ConfigDict(extra="forbid")

    revision: PolicyBase | None = None
    default_agent: str | None = None
    invokers: InvokersChange | None = None
    # Model ids the self-hosted harness offers here; "all" offers every one.
    selfhosted_models: list[str] | Literal["all"] | None = None

    @model_validator(mode="after")
    def _one_setting(self) -> SettingsChange:
        # The self-hosted models are saved after the rest: a refusal there would leave half.
        if len(self.model_fields_set - {"revision"}) > 1:
            raise ValueError("Change one setting at a time.")
        return self


def settings_router(runtime: WebRuntime) -> APIRouter:
    router = APIRouter(prefix="/api/admin")

    def backends() -> AgentBackendService:
        return make_backend_service(
            runtime.sessionmaker,
            runtime.settings.turn,
            capture_source=NO_CAPTURE,
            deployment=runtime.settings,
        )

    async def models_json(tenant_id: uuid.UUID) -> dict[str, Any] | None:
        """The harness's models and the admin's list; None where there are none to choose."""
        service = backends()
        catalog = await service.selfhosted_catalog(tenant_id) if service.enabled else ()
        if not catalog:
            return None
        listed = (await service.tenant_policy(tenant_id)).selfhosted_models
        return {
            "models": [{"id": m.model_id, "label": m.name, "group": m.provider} for m in catalog],
            # The admin's own list: ids and `*` patterns, edited as they are.
            "allowed": None if listed is None else list(listed),
        }

    async def settings_json(caller: WebCaller) -> dict[str, Any]:
        tenant_id = caller.person.tenant_id
        async with runtime.sessionmaker() as db:
            # First: a change between these reads then refuses the next save, and is not lost.
            revision = await policy_base(db, tenant_id=tenant_id)
            chosen = await workspace_settings.get_settings(db, tenant_id=tenant_id)
            invokers = await access_settings.load_invoker_people(db, tenant_id=tenant_id)
        default = chosen.default_agent
        if default is None and runtime.turns is not None:
            name = runtime.turns.deps.deployment_default.agent_name
            default = next(
                (a.id for a in await listed_agents(runtime, tenant_id) if a.name == name), None
            )
        return {
            "revision": asdict(revision),
            "default_agent": default or "",
            "access": {
                "people": (
                    [{"id": str(p.id), "name": p.display_name} for p in invokers.people]
                    if invokers.limited
                    else None
                ),
                "others": invokers.others,
            },
            "selfhosted_models": await models_json(tenant_id),
        }

    @router.get("/settings")
    async def settings(caller: WorkspaceAdmin) -> dict[str, Any]:  # pyright: ignore[reportUnusedFunction]
        return await settings_json(caller)

    @router.patch("/settings")
    async def change_settings(body: SettingsChange, caller: WorkspaceAdmin) -> dict[str, Any]:  # pyright: ignore[reportUnusedFunction]
        tenant_id = caller.person.tenant_id
        async with runtime.sessionmaker() as db:
            now = await policy_base(db, tenant_id=tenant_id)
        if body.revision is None or body.revision != now:  # None: a page from before revisions
            raise HTTPException(status_code=409, detail=_BUSY)
        subject = caller.subject(str(caller.person.account_id))
        agents = {a.id: a.name for a in await listed_agents(runtime, tenant_id)}
        invokers = body.invokers
        try:
            await web_admin.change_settings(
                runtime.sessionmaker,
                admin_of(caller),
                runtime.now(),
                agents=agents,
                base=body.revision,
                default_agent=body.default_agent,
                everyone_invokes=None if invokers is None else invokers.everyone,
                invoker_people=[] if invokers is None else invokers.people,
            )
        except WebAdminError as error:
            raise refused(error) from error
        if body.selfhosted_models is not None:
            await set_models(caller, subject, body.selfhosted_models, body.revision)
        return await settings_json(caller)

    async def set_models(
        caller: WebCaller, subject: Subject, models: list[str] | Literal["all"], base: PolicyBase
    ) -> None:
        """The self-hosted model list, through the service that audits it as a security event.

        The service runs its own transaction, so the web audit row follows it.
        """
        tenant_id, account_id = caller.person.tenant_id, caller.person.account_id
        service = backends()
        if not service.enabled:
            raise HTTPException(status_code=422, detail=configuration_refusal("feature_disabled"))
        current = await service.tenant_policy(tenant_id)
        patterns = tuple(models) if isinstance(models, list) else None
        if patterns == current.selfhosted_models:
            return
        actor = BackendActor(tenant_id=tenant_id, account_id=account_id, subject=subject)
        try:
            await service.set_selfhosted_models(
                tenant_id, patterns, current.revision, actor, base=base
            )
        except (PolicyBusyError, PolicyMovedOn) as exc:
            raise HTTPException(status_code=409, detail=_BUSY) from exc
        except AgentBackendRefused as exc:
            raise HTTPException(status_code=422, detail=configuration_refusal(exc.reason)) from exc
        async with runtime.sessionmaker.begin() as db:
            await audit(
                db,
                tenant_id=tenant_id,
                actor_account_id=account_id,
                action="Changed setting",
                target="Self-hosted models",
                detail="All models" if patterns is None else f"{len(patterns)} models",
                at=runtime.now(),
            )

    return router
