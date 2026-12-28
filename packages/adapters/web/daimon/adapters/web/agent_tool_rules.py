"""`/api/agents/{id}/tool-rules`: an agent's rules for every channel, with routine scope."""

from __future__ import annotations

from daimon.adapters.web.agent_access import (
    Editor,
    Viewer,
    actor_of,
    call_deps,
    change_deps,
    edit_refusal,
)
from daimon.adapters.web.agent_audit import recorded
from daimon.adapters.web.runtime import WebRuntime
from daimon.core import agent_tool_rule_admin
from daimon.core.agent_editing import AgentEditError
from daimon.core.agent_tool_rule_admin import AgentRule, RuleChoice
from daimon.core.audit_trail import RULE_CHANGED
from daimon.core.channel_settings import connection_urls
from daimon.core.stores.agent_tool_rules import Rule, Scope
from fastapi import APIRouter
from pydantic import BaseModel


class RulesDoc(BaseModel):
    """`active` is false while tool safety is off: only the rules of a connection's tools,
    whose addresses are `connection_urls`, can then be changed. `choices` are the tools of the
    workspace's connections a rule can name."""

    active: bool
    connection_urls: list[str]
    choices: list[RuleChoice]
    rules: list[AgentRule]


class RuleBody(BaseModel):
    tool: str
    rule: Rule | None
    scope: Scope = "chat"
    expected_revision: int


def agent_tool_rules_router(runtime: WebRuntime) -> APIRouter:
    router = APIRouter(prefix="/api/agents")
    safety = runtime.settings.tool_safety

    def switched_on() -> bool:
        return safety.enabled and safety.agent_rules

    @router.get("/{agent_id}/tool-rules")
    async def rules(caller: Viewer, agent_id: str) -> RulesDoc:  # pyright: ignore[reportUnusedFunction]
        try:
            rows = await agent_tool_rule_admin.list_agent_rules(
                change_deps(runtime).edit,
                actor=actor_of(caller),
                ma_agent_id=agent_id,
                enabled=switched_on(),
                calls=call_deps(runtime),
            )
        except AgentEditError as exc:
            raise edit_refusal(exc) from exc
        async with runtime.sessionmaker() as session:
            urls = await connection_urls(session, tenant_id=caller.person.tenant_id)
        choices = await agent_tool_rule_admin.connection_choices(
            change_deps(runtime).edit, actor=actor_of(caller), calls=call_deps(runtime)
        )
        return RulesDoc(
            active=switched_on(), connection_urls=sorted(urls), choices=choices, rules=rows
        )

    @router.put("/{agent_id}/tool-rules")
    async def put_rule(caller: Editor, agent_id: str, body: RuleBody) -> AgentRule:  # pyright: ignore[reportUnusedFunction]
        try:
            return await agent_tool_rule_admin.set_agent_rule(
                change_deps(runtime).edit,
                actor=actor_of(caller),
                ma_agent_id=agent_id,
                tool=body.tool,
                rule=body.rule,
                scope=body.scope,
                expected_revision=body.expected_revision,
                enabled=switched_on(),
                audited=recorded(runtime, caller, RULE_CHANGED, body.tool),
            )
        except AgentEditError as exc:
            raise edit_refusal(exc) from exc

    return router
