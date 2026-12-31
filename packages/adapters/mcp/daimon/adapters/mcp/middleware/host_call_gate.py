"""The MCP side of press-applies confirmation (`daimon.core.host_calls`).

A provider-turn credential has no confirmation card, so a gated Daimon tool, or one
an agent's `ask` or channel rule covers, is not refused here when the gate is on: the
call is checked, recorded and carded, and the model gets a waiting result. The wake
turn's one-shot `confirmed_call` credential later runs exactly that call, consumed
once, on exactly that tool and arguments.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, cast

import structlog
from daimon.adapters.mcp.confirmed_call import (
    CONDITIONAL_PERSON_CALL_TOOLS,
    host_confirmed_call,
    needs_person_for_call,
)
from daimon.core import host_calls
from daimon.core.features.snapshot import deployment_on
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.security_audit import record_denial
from daimon.core.stores import host_call_cards as cards
from daimon.core.stores.mcp_tokens import revoke_mcp_token
from daimon.core.stores.turn_origins import get_session_origin
from daimon.core.stores.web_people import get_person_for_account
from daimon.core.switch_cards import SWITCH_CARD_MAX_S
from daimon.core.tool_safety import (
    CONNECTION_CARD_TOOLS,
    DAIMON_SERVER_NAME,
    DELETE_APPROVAL_TOOLS,
    OPERATOR_DENIAL_REASON,
    ToolCall,
    ToolVerdict,
    confirmation_gated_tools,
    operator_denied_key,
    operator_refusal,
)
from daimon.core.turn.invocation import person_refusal
from daimon.core.web_identity import linked_identity
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, MiddlewareContext
from fastmcp.tools import ToolResult

from mcp.types import TextContent

if TYPE_CHECKING:
    from daimon.adapters.mcp.auth.resolver import AuthIdentity
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.core.stores.domain import TurnOriginRow

log = structlog.get_logger()

MISMATCH_TEXT = "This call isn't the one that was approved. Nothing ran."
REACH_PLAN_TEXT = "Nothing was asked: threads, places and people must be whole numbers."
APPROVALS_OFF_TEXT = "An admin must turn on approvals for this agent."
_OUTCOME_MAX = 2000


def _call_of(context: MiddlewareContext) -> tuple[str, dict[str, Any]]:
    # `call_tool` re-enters the middleware with the inner tool's name and arguments.
    name = str(getattr(context.message, "name", ""))
    raw: object = getattr(context.message, "arguments", None)
    return name, dict(cast("Mapping[str, Any]", raw)) if isinstance(raw, Mapping) else {}


def _refuse(reason: str, text: str = host_calls.REFUSED_TEXT) -> ToolError:
    record_denial(f"host_call_{reason}")
    log.info("host_call.refused", reason=reason)
    return ToolError(text)


def schema_problem(schema: Mapping[str, Any], args: Mapping[str, Any]) -> str | None:
    """Why `args` can't be a call of this tool; the full type check runs when it executes."""
    properties: Mapping[str, Any] = schema.get("properties") or {}
    missing = [key for key in schema.get("required") or () if key not in args]
    if missing:
        return f"Missing arguments: {', '.join(sorted(missing))}. Nothing was asked."
    if schema.get("additionalProperties") is not True:
        unknown = [key for key in args if key not in properties]
        if unknown:
            return f"Unknown arguments: {', '.join(sorted(unknown))}. Nothing was asked."
    return None


def _result_text(result: object) -> str:
    content = getattr(result, "content", None)
    if not isinstance(content, list):
        return "Done."
    parts = [item.text for item in content if isinstance(item, TextContent)]  # pyright: ignore[reportUnknownVariableType]
    return ("\n".join(parts) or "Done.")[:_OUTCOME_MAX]  # pyright: ignore[reportUnknownArgumentType]


class HostCallGate:
    """Record-and-card a gated call, or run the one approved call; one per server."""

    def __init__(self, runtime: McpRuntime, *, public_url: str) -> None:
        self._runtime = runtime
        self._server = public_url

    def _digest(self, name: str, args: Mapping[str, Any], agent_id: uuid.UUID) -> str:
        return host_calls.canonical_call_digest(
            route=host_calls.ROUTE_DAIMON,
            server=self._server,
            tool=name,
            args=args,
            executing_agent_id=agent_id,
        )

    async def run_confirmed(
        self, context: MiddlewareContext, call_next: CallNext, identity: AuthIdentity
    ) -> object:
        """Consume the approved record this credential names, then run it once."""
        name, args = _call_of(context)
        card_id = identity.confirmed_call_id
        if card_id is None or identity.chat_agent_id is None or context.method != "tools/call":
            raise _refuse("confirmed_shape", MISMATCH_TEXT)
        now = datetime.now(UTC)
        async with self._runtime.session_factory.begin() as session:
            row = await cards.consume(
                session,
                card_id=card_id,
                tool_name=name,
                args_digest=self._digest(name, args, identity.chat_agent_id),
                executing_agent_id=identity.chat_agent_id,
                requester_account_id=identity.account_id,
                now=now,
            )
            if row is not None and identity.token_jti is not None:
                # One call per credential: nothing else may run under it.
                await revoke_mcp_token(session, jti=identity.token_jti, now=now)
        if row is None:
            raise _refuse("confirmed_mismatch", MISMATCH_TEXT)
        denied_key = operator_denied_key(
            self._runtime.settings.tool_safety,
            server_name=DAIMON_SERVER_NAME,
            tool_name=name,
            arguments=args,
            own=True,
        )
        if denied_key is not None:
            # Denied since the press: the approval does not outlive the operator's list.
            await self._finish(row.id, "failed", host_calls.TURNED_OFF_TEXT)
            raise _refuse(OPERATOR_DENIAL_REASON, operator_refusal(denied_key))
        token = host_confirmed_call.set(row.id)
        try:
            result = await call_next(context)
        except ToolError as exc:
            await self._finish(row.id, "failed", str(exc)[:_OUTCOME_MAX])
            raise
        except Exception:
            # Anything else may have half-run: record it as failed, never retried.
            await self._finish(row.id, "failed", host_calls.CRASHED_TEXT)
            raise
        finally:
            host_confirmed_call.reset(token)
        await self._finish(row.id, "applied", _result_text(result))
        log.info("host_call.applied", card_id=str(row.id), tool=name)
        return result

    async def _finish(self, card_id: uuid.UUID, status: cards.Finished, outcome: str) -> None:
        async with self._runtime.session_factory.begin() as session:
            await cards.finish(session, card_id=card_id, status=status, outcome=outcome)

    async def _presser(self, identity: AuthIdentity, origin: TurnOriginRow) -> str | None:
        """Whose press a page's card takes. A member with no chat account presses in the web
        app, as the id their own sign-in has there."""
        if identity.platform_user_id is not None or origin.platform != "web":
            return identity.platform_user_id
        async with self._runtime.session_factory() as session:
            person = await get_person_for_account(
                session, tenant_id=identity.tenant_id, account_id=origin.account_id
            )
            return None if person is None else (await linked_identity(session, person))[1]

    def _off(self, name: str) -> ToolError:
        connections = name in CONNECTION_CARD_TOOLS
        return _refuse("off", APPROVALS_OFF_TEXT if connections else host_calls.REFUSED_TEXT)

    async def ask(
        self, context: MiddlewareContext, identity: AuthIdentity, run: CallNext
    ) -> object:
        """Record the gated call and post its card; fail closed on anything missing.
        A call Claude's session runs without a card runs through `run` here too, and so
        does a call that only an agent tool rule sent here, where the rule allows it."""
        from daimon.adapters.mcp.tools._admin import current_admin
        from daimon.adapters.mcp.tools._call_place import web_origin
        from daimon.adapters.mcp.tools._live_asker import live_asker
        from daimon.adapters.mcp.tools._own_card import post_own_card
        from daimon.core.confirmation import (
            SKILL_PLAN_TOOLS,
            ConnectionCard,
            reach_title,
            skill_plan_card,
        )
        from daimon.core.connections.agent_safety import connection_card
        from daimon.core.connections.agent_use import own_turn
        from daimon.core.connections.model import Refused
        from daimon.core.routine_approval import approval_for
        from daimon.core.turn.approvals import (
            admitted_person_change,
            origin_rule_lookup,
            read_error_verdict,
            refusal_message,
            rule_for,
            tool_call_verdict,
        )
        from daimon.core.turn.unattended_capabilities import protected_tools

        name, args = _call_of(context)
        settings = self._runtime.settings
        platform = identity.platform or ""
        # A held turn gets here only with a held-allowlisted tool, as Claude's card asks.
        # Only a page needs no chat account: most need no card, so nobody to press one.
        if (
            identity.chat_agent_id is None
            or identity.chat_session_id is None
            or (identity.platform_user_id is None and name != "artifact_publish")
        ):
            raise _refuse("no_claim")
        now = datetime.now(UTC)
        async with self._runtime.session_factory() as session:
            origin = await get_session_origin(
                session,
                tenant_id=identity.tenant_id,
                account_id=identity.requester_account_id or identity.account_id,
                platform=platform,
                chat_session_id=identity.chat_session_id,
                now=now,
            )
            origin = origin or await web_origin(self._runtime, identity, session=session)
        if (
            origin is None
            or derive_agent_uuid(
                tenant_id=origin.tenant_id, ma_agent_id=origin.responder_ma_agent_id
            )
            != identity.chat_agent_id
        ):
            raise _refuse("no_origin")
        # The switch of the place the turn runs in, where the card is pressed. With the gate
        # off a gated tool is refused as before; a tool only a rule sent here still runs
        # where its rule allows it.
        off = not deployment_on(settings, "host_call_gate", origin.platform)
        if off and name in confirmation_gated_tools():
            raise self._off(name)
        fastmcp_ctx = context.fastmcp_context
        tool = None if fastmcp_ctx is None else await fastmcp_ctx.fastmcp.get_tool(name)
        if tool is None:
            raise _refuse("no_tool")
        if (problem := schema_problem(tool.parameters, args)) is not None:
            raise ToolError(problem)
        title = None
        if name == "approve_reach":
            try:
                title = reach_title(args)
            except ValueError:
                raise ToolError(REACH_PLAN_TEXT) from None
        note, values = None, True
        policy = settings.tool_safety
        call = ToolCall(
            tool_use_id=f"host-{uuid.uuid4()}",
            server_name=DAIMON_SERVER_NAME,
            tool_name=name,
            input=args,
        )
        # The agent's and the channel's tool rules, read as Claude's decider reads them.
        rule, read_error = await rule_for(
            policy,
            call,
            origin_rule_lookup(
                self._runtime.session_factory,
                origin,
                {DAIMON_SERVER_NAME: self._server},
                also_urls={DAIMON_SERVER_NAME: self._server},
            ),
        )
        # A routine's fire signed this credential: its approved writes run unattended.
        routine_approved = (
            not origin.attended
            and identity.routine_id is not None
            and identity.execution_id is not None
            and await approval_for(
                self._runtime.session_factory,
                tenant_id=identity.tenant_id,
                routine_id=identity.routine_id,
                execution_id=identity.execution_id,
            )(call)
        )
        verdict = await tool_call_verdict(
            policy,
            call,
            attended=origin.attended,
            trusted_servers=frozenset({DAIMON_SERVER_NAME}),
            # As a chat turn's (`confirmed_tools_for_turn`): a reach and a delete always ask.
            confirmed_tools=protected_tools(policy) | {"approve_reach"} | DELETE_APPROVAL_TOOLS,
            agent_rule=rule,
            routine_approved=routine_approved,
        )
        if read_error:
            verdict = read_error_verdict(verdict, attended=origin.attended)
        person_call = needs_person_for_call(name, args)
        no_person = (
            person_refusal(origin.human_invocation, helper=origin.helper_of is not None)
            if person_call
            else None
        )
        if name in CONDITIONAL_PERSON_CALL_TOOLS and (
            private_refusal := admitted_person_change(
                call,
                platform=origin.platform,
                human_invocation=origin.human_invocation,
                helper=origin.helper_of is not None,
            )
        ):
            raise _refuse("no_person" if no_person is not None else "private_web", private_refusal)
        page_decision = None
        if name == "artifact_publish":
            # Before the page is read, so such a turn learns nothing of a closed one.
            if no_person is not None:
                raise _refuse("no_person", no_person)
            from daimon.adapters.mcp.tools.artifacts import hosted_page_publish_requires_approval

            page_decision = await hosted_page_publish_requires_approval(
                self._runtime, identity, origin, args
            )
            if page_decision.refusal is not None:
                raise _refuse("page_permission", page_decision.refusal)
            if page_decision.needs_card and verdict.outcome == "allow":
                verdict = ToolVerdict(
                    outcome="ask" if origin.attended else "deny",
                    effect="write",
                    reason="publish_needs_confirmation"
                    if origin.attended
                    else "unattended_publish",
                )
        if verdict.outcome == "allow":
            return await run(context)
        if verdict.outcome != "ask":
            # An unattended, operator or rule refusal, in Claude's words.
            raise _refuse(f"verdict_{verdict.reason}", refusal_message(call, verdict))
        if off:
            raise self._off(name)
        if no_person is not None:
            raise _refuse("no_person", no_person)
        presser = await self._presser(identity, origin)
        if presser is None:
            raise _refuse("no_claim")
        if name in CONNECTION_CARD_TOOLS:
            asking = await live_asker(self._runtime, identity)
            if asking is None:
                raise _refuse("no_origin")
            async with self._runtime.session_factory() as session:
                admin = await current_admin(session, identity)
            card = await connection_card(
                self._runtime.session_factory,
                settings,
                asking.turn,
                origin.responder_name,
                call,
                client=self._runtime.client,
                admin=admin,
            )
            if not isinstance(card, ConnectionCard):
                # A server's own card is shown by the turn of a Claude agent only.
                text = card.text if isinstance(card, Refused) else host_calls.REFUSED_TEXT
                raise _refuse("no_connection_card", text)
            title, note = card.title, card.note
            values = card.values
        if name in SKILL_PLAN_TOOLS:
            plan_card = skill_plan_card(name, args)
            title, note, values = plan_card.title, plan_card.note, False
        async with self._runtime.session_factory() as session:
            own = await own_turn(session, origin, now=now)
            helper = await host_calls.helper_reference(session, origin)
        expires_at = now + timedelta(seconds=min(policy.confirmation_timeout_s, SWITCH_CARD_MAX_S))
        async with self._runtime.session_factory.begin() as session:
            created = await cards.create_card(
                session,
                tenant_id=identity.tenant_id,
                origin_id=origin.id,
                requester_account_id=origin.account_id,
                requester_platform_user_id=presser,
                platform=origin.platform,
                channel_id=origin.parent_channel_id,
                thread_id=origin.thread_id,
                executing_agent_id=identity.chat_agent_id,
                executing_ma_agent_id=origin.responder_ma_agent_id,
                agent_name=origin.responder_name,
                tool_name=name,
                args_digest=self._digest(name, args, identity.chat_agent_id),
                reference={
                    "route": host_calls.ROUTE_DAIMON,
                    "server": self._server,
                    "args": args,
                    "title": title,
                    "note": note,
                    "values": values,
                    **(
                        {
                            "page_name": page_decision.title,
                            "page_audience": page_decision.audience,
                            "page_readers": list(page_decision.readers),
                        }
                        if page_decision is not None
                        else {}
                    ),
                    # An admin's ask is pressed by a person who must still be one.
                    "admin": identity.is_admin,
                    host_calls.OWN_TURN: own,
                    **helper,
                    host_calls.ASKED_AT: now.isoformat(),
                    # The confirmed call's credential answers for the same eval item.
                    "eval_item": str(identity.eval_item_id) if identity.eval_item_id else None,
                },
                expires_at=expires_at,
            )
        person = "the person who asked"
        if created is None:
            raise _refuse("too_many", host_calls.TOO_MANY_TEXT.format(person=person))
        if created.fresh:
            posted = await host_calls.post_call_card(
                self._runtime.session_factory,
                created.row,
                post=lambda card: post_own_card(self._runtime, identity, origin=origin, card=card),
            )
            if not posted:
                raise _refuse("post_failed", host_calls.NOT_RUN_TEXT)
        log.info("host_call.recorded", card_id=str(created.row.id), tool=name)
        waiting = host_calls.waiting_text(person)
        # Listed tools are checked against their result's schema: this is what one that returns
        # text gives, and `meta` keeps a waiting line out of the check for every other.
        return ToolResult(
            content=[TextContent(type="text", text=waiting)],
            structured_content={"result": waiting},
            meta={},
        )
