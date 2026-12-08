"""The MCP side of press-applies confirmation (`daimon.core.host_calls`).

A provider-turn credential has no confirmation card, so a gated Daimon tool, or one
an agent's `ask` or channel rule covers, is not refused here when the gate is on: the
call is checked, recorded and carded, and the model gets a waiting result. The wake
turn's one-shot `confirmed_call` credential later runs exactly that call, consumed
once, on exactly that tool and arguments.

A call the owner's rule asks on gets the same stored card on every model provider: on
OpenAI and Gemini through `ask`, on a Managed Agents chat through `ask_owner`. Its card
is version 2: it binds the part the call resolved to and the description's revision,
and is worded only by its presentation (`daimon.core.described.presentation`).
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Final, Literal, cast

import structlog
from daimon.adapters.mcp.confirmed_call import host_confirmed_call
from daimon.adapters.mcp.middleware.capability_gate import caller_places
from daimon.adapters.mcp.tools._channel_policy import get_verified_origin
from daimon.core import host_calls
from daimon.core.described.asks import NO_TURN_TEXT
from daimon.core.described.presentation import PRESENTATIONS, Presentation, presentation_for
from daimon.core.described.shape import Described
from daimon.core.described.table import TABLE
from daimon.core.features.snapshot import deployment_on, on_somewhere, resolve_features
from daimon.core.ids import AccountId, AgentId, Platform, TenantId
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.security_audit import record_denial
from daimon.core.stores import host_call_cards as cards
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.mcp_tokens import revoke_mcp_token
from daimon.core.stores.turn_origins import get_session_origin, session_origins
from daimon.core.switch_cards import SWITCH_CARD_MAX_S
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    DELETE_APPROVAL_TOOLS,
    OPERATOR_DENIAL_REASON,
    ToolCall,
    ToolVerdict,
    confirmation_gated_tools,
    operator_denied_key,
    operator_refusal,
)
from daimon.core.turn.hosted_codec import SELFHOSTED
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, MiddlewareContext
from fastmcp.tools import ToolResult
from mux.profiles import MANAGED_AGENTS

from mcp.types import TextContent

if TYPE_CHECKING:
    from daimon.adapters.mcp.auth.resolver import AuthIdentity
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.core.stores.host_call_cards import HostCallCardRow

log = structlog.get_logger()

MISMATCH_TEXT = "This call isn't the one that was approved. Nothing ran."
REACH_PLAN_TEXT = "Nothing was asked: threads, places and people must be whole numbers."
_OUTCOME_MAX = 2000
_WAITING_META: Final[Mapping[str, object]] = {"daimon_waiting_on_card": True}
"""Marks a waiting result as Daimon's, not the tool's output, where it can't fit the
tool's output schema: a result with metadata goes out as it is (`waiting_result`)."""
_PERSON: Final = "the person who asked"

Presentations = Mapping[tuple[str, str | None], Presentation]
"""Authored presentations by tool and part (`daimon.core.described.presentation`)."""

Unresolved = Literal["unresolved"]
"""Two or more conversations run on one grant and at least one has a person watching."""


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


def _platform(raw: str | None) -> Platform | None:
    """A credential's platform claim as a platform; None for none or another value."""
    match raw:
        case "discord" | "cli" | "slack" | "teams" | "web" as platform:
            return platform
        case _:
            return None


def _marks_owner(described: Described) -> bool:
    """Whether the tool, or any part of it, is marked for the owner's rule."""
    return described.rule == "owner" or any(part.rule == "owner" for part in described.parts)


@dataclass(frozen=True, slots=True)
class _Ask:
    """One call to decide and card: who asked, from which turn, and how its card reads."""

    origin: TurnOriginRow
    name: str
    args: Mapping[str, object]
    #: The OpenAI and Gemini switch is off here (`ask` only; `ask_owner` has no switch).
    off: bool
    #: Asked by a Managed Agents chat (`ask_owner`): its session may still pause on the
    #: tool, and its card answers to no off switch.
    managed_agents: bool


def _result_text(result: object) -> str:
    content = getattr(result, "content", None)
    if not isinstance(content, list):
        return "Done."
    parts = [item.text for item in content if isinstance(item, TextContent)]  # pyright: ignore[reportUnknownVariableType]
    return ("\n".join(parts) or "Done.")[:_OUTCOME_MAX]  # pyright: ignore[reportUnknownArgumentType]


class HostCallGate:
    """Record-and-card a gated call, or run the one approved call; one per server.

    `table` and `presentations` are where Daimon's own tools are described and their
    owner cards worded. Only a test passes its own, to put a made-up tool through the
    gate; production builds the gate with neither."""

    def __init__(
        self,
        runtime: McpRuntime,
        *,
        public_url: str,
        table: Mapping[str, Described] = TABLE,
        presentations: Presentations = PRESENTATIONS,
    ) -> None:
        self._runtime = runtime
        self._server = public_url
        self._table = table
        self._presentations = presentations

    def _digest(
        self,
        name: str,
        args: Mapping[str, Any],
        agent_id: uuid.UUID,
        binding: host_calls.Binding | None = None,
    ) -> str:
        if binding is None:
            return host_calls.canonical_call_digest(
                route=host_calls.ROUTE_DAIMON,
                server=self._server,
                tool=name,
                args=args,
                executing_agent_id=agent_id,
            )
        return host_calls.bound_call_digest(
            route=host_calls.ROUTE_DAIMON,
            server=self._server,
            tool=name,
            args=args,
            executing_agent_id=agent_id,
            binding=binding,
        )

    async def run_confirmed(
        self, context: MiddlewareContext, call_next: CallNext, identity: AuthIdentity
    ) -> object:
        """Consume the approved record this credential names, then run it once.

        A version-1 card runs under the rule it was asked under. A version-2 card is
        matched on its own digest only, never version 1's; one whose tool changed since
        it was asked is spent and failed with `CHANGED_TEXT`, and the tool does not run."""
        name, args = _call_of(context)
        card_id = identity.confirmed_call_id
        agent_id = identity.chat_agent_id
        if card_id is None or agent_id is None or context.method != "tools/call":
            raise _refuse("confirmed_shape", MISMATCH_TEXT)
        row, changed = await self._consume(identity, card_id, AgentId(agent_id), name, args)
        if row is None:
            raise _refuse("confirmed_mismatch", MISMATCH_TEXT)
        if changed:
            raise _refuse("confirmed_changed", host_calls.CHANGED_TEXT)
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

    async def _consume(
        self,
        identity: AuthIdentity,
        card_id: uuid.UUID,
        agent_id: AgentId,
        name: str,
        args: Mapping[str, object],
    ) -> tuple[HostCallCardRow | None, bool]:
        """Take the approved call to run it, in one transaction that commits before any
        refusal: the row consumed (None: no match, the card untouched), and whether its
        tool changed since it was asked, which fails the consumed row."""
        now = datetime.now(UTC)
        async with self._runtime.session_factory.begin() as session:
            stored = await cards.get_card(session, tenant_id=identity.tenant_id, card_id=card_id)
            if stored is None or stored.tool_name != name:
                return None, False
            binding = host_calls.binding_of(stored.reference)
            row = await cards.consume(
                session,
                card_id=card_id,
                tool_name=name,
                args_digest=self._digest(name, args, agent_id, binding),
                executing_agent_id=agent_id,
                requester_account_id=identity.account_id,
                now=now,
            )
            if row is None:
                return None, False
            if identity.token_jti is not None:
                # One call per credential: nothing else may run under it.
                await revoke_mcp_token(session, jti=identity.token_jti, now=now)
            if binding is None or host_calls.still_bound(name, args, binding, table=self._table):
                return row, False
            # Executing now, so the store's own finish step closes it.
            await cards.finish(
                session, card_id=row.id, status="failed", outcome=host_calls.CHANGED_TEXT
            )
        log.info("host_call.changed_before_run", card_id=str(row.id), tool=name)
        return row, True

    async def _finish(self, card_id: uuid.UUID, status: cards.Finished, outcome: str) -> None:
        async with self._runtime.session_factory.begin() as session:
            await cards.finish(session, card_id=card_id, status=status, outcome=outcome)

    def off_for(self, identity: AuthIdentity) -> bool:
        """Whether the host call gate is off on this credential's platform."""
        return not deployment_on(self._runtime.settings, "host_call_gate", identity.platform or "")

    async def owner_features_here(
        self, identity: AuthIdentity, name: str, args: Mapping[str, object]
    ) -> frozenset[str]:
        """The owner feature of `name` when it is on where the call may run, else none.

        Reads nothing for a tool no part of which is marked for the owner's rule. Else it
        reads the feature in every place the call may run (`caller_places`): on in any of
        them counts, as asking is the stricter side."""
        described = self._table.get(name)
        key = None if described is None else described.owner_feature
        if described is None or key is None or not _marks_owner(described):
            return frozenset()
        runtime = self._runtime
        for place in await caller_places(runtime, identity, args.get("origin_context_id")):
            features = await resolve_features(
                runtime.session_factory, runtime.settings, place, keys=(key,)
            )
            if features.on(key):
                return frozenset({key})
        return frozenset()

    async def refuse_unasked(
        self, identity: AuthIdentity, name: str, args: Mapping[str, object], refusal: str
    ) -> None:
        """Refuse a call the owner's rule decides from a credential whose place the server
        cannot trust, so nobody can be asked (`described.asks`): wherever its feature
        may be on in the workspace (`on_somewhere`), as reading the place the call names
        would trust it. A tool whose feature is Off everywhere, and a call the credential
        proves nobody watches (`nobody_watches`), go on as today."""
        described = self._table.get(name)
        key = None if described is None else described.owner_feature
        if (
            described is None
            or key is None
            or described.rule_for(args, frozenset({key})) != "owner"
        ):
            return
        if await self.nobody_watches(identity):
            return
        runtime = self._runtime
        backend = SELFHOSTED.provider if identity.anthropic_disabled else MANAGED_AGENTS.provider
        # A credential with no platform it may run on cannot be read: a doubt reads On.
        if (platform := _platform(identity.platform)) is None or await on_somewhere(
            runtime.session_factory,
            runtime.settings,
            tenant_id=TenantId(identity.tenant_id),
            platform=platform,
            backend=backend,
            key=key,
        ):
            raise _refuse("nobody_to_ask", refusal)

    async def nobody_watches(self, identity: AuthIdentity) -> bool:
        """Whether the credential proves its call is one nobody watches: it carries a
        routine's or a workflow step's signed grant, or the grant it signs names live turns
        that each recorded nobody watching. Anything else, a credential naming no
        conversation among them, cannot be told from a watched call."""
        if identity.fire_bound:
            return True
        platform = _platform(identity.platform)
        if platform is None or identity.chat_session_id is None:
            return False
        async with self._runtime.session_factory() as session:
            live = await session_origins(
                session,
                tenant_id=TenantId(identity.tenant_id),
                account_id=AccountId(identity.requester_account_id or identity.account_id),
                platform=platform,
                chat_session_id=identity.chat_session_id,
                now=datetime.now(UTC),
            )
        return bool(live) and not any(origin.attended for origin in live)

    async def owner_rule_here(
        self, identity: AuthIdentity, name: str, args: Mapping[str, object]
    ) -> bool:
        """Whether the owner's rule decides this call where it may run."""
        described = self._table.get(name)
        if described is None or not _marks_owner(described):
            return False
        on = await self.owner_features_here(identity, name, args)
        return described.rule_for(args, on) == "owner"

    async def ask(
        self, context: MiddlewareContext, identity: AuthIdentity, run: CallNext
    ) -> object:
        """Record the gated call and post its card; fail closed on anything missing.
        A call Claude's session runs without a card runs through `run` here too, and so
        does a call that only an agent tool rule sent here, where the rule allows it."""
        name, args = _call_of(context)
        # With the gate off a gated tool is refused as before; a tool only a rule sent
        # here still runs where its rule allows it.
        off = self.off_for(identity)
        if off and name in confirmation_gated_tools():
            raise _refuse("off")
        _require_claim(identity)
        async with self._runtime.session_factory() as session:
            origin = await get_session_origin(
                session,
                tenant_id=identity.tenant_id,
                account_id=identity.requester_account_id or identity.account_id,
                platform=identity.platform or "",
                chat_session_id=identity.chat_session_id or "",
                now=datetime.now(UTC),
            )
        if origin is None or not _responds(origin, identity):
            raise _refuse("no_origin")
        asked = _Ask(origin, name, args, off=off, managed_agents=False)
        return await self._decide(context, identity, run, asked)

    async def ask_owner(
        self, context: MiddlewareContext, identity: AuthIdentity, run: CallNext
    ) -> object:
        """`ask` for a Managed Agents chat's call the owner's rule decides, with no off
        switch. It asks only a person it can name: a call proven nobody watches runs as
        today (`nobody_watches`); one it cannot tie to one conversation is refused with
        `UNRESOLVED_TEXT`, and one with no live turn and no such proof with `NO_TURN_TEXT`,
        as an absent record proves nothing."""
        name, args = _call_of(context)
        _require_claim(identity)
        origin = await self._asker(identity, args)
        if origin == "unresolved":
            raise _refuse("unresolved", host_calls.UNRESOLVED_TEXT)
        if origin is None and not await self.nobody_watches(identity):
            raise _refuse("no_live_turn", NO_TURN_TEXT)
        if origin is None or not origin.attended:
            return await run(context)
        if not _responds(origin, identity):
            raise _refuse("no_origin")
        asked = _Ask(origin, name, args, off=False, managed_agents=True)
        return await self._decide(context, identity, run, asked)

    async def _asker(
        self, identity: AuthIdentity, args: Mapping[str, object]
    ) -> TurnOriginRow | Unresolved | None:
        """The turn that asked: the one the call names, once verified; else the one live
        origin on the credential's grant. None when no turn runs there, or when every one
        that does runs with nobody watching."""
        named = args.get("origin_context_id")
        if isinstance(named, str):
            verified = await get_verified_origin(self._runtime, identity, named)
            if verified is not None:
                return verified
        platform = _platform(identity.platform)
        if platform is None or identity.chat_session_id is None:
            return None
        async with self._runtime.session_factory() as session:
            live = await session_origins(
                session,
                tenant_id=TenantId(identity.tenant_id),
                account_id=AccountId(identity.requester_account_id or identity.account_id),
                platform=platform,
                chat_session_id=identity.chat_session_id,
                now=datetime.now(UTC),
            )
        if len(live) == 1:
            return live[0]
        return "unresolved" if any(origin.attended for origin in live) else None

    async def _decide(
        self, context: MiddlewareContext, identity: AuthIdentity, run: CallNext, asked: _Ask
    ) -> object:
        """Decide the call as Claude's decider would, then run it, refuse it or card it."""
        fastmcp_ctx = context.fastmcp_context
        tool = None if fastmcp_ctx is None else await fastmcp_ctx.fastmcp.get_tool(asked.name)
        if tool is None:
            raise _refuse("no_tool")
        if (problem := schema_problem(tool.parameters, asked.args)) is not None:
            raise ToolError(problem)
        title = _reach_title(asked)
        verdict, owner = await self._verdict(identity, asked)
        if verdict.outcome == "allow":
            return await run(context)
        if verdict.outcome != "ask":
            # An unattended, operator or rule refusal, in Claude's words.
            raise _refuse(f"verdict_{verdict.reason}", _refusal_text(asked, verdict))
        if asked.off:
            raise _refuse("off")
        presentation = None
        if owner:
            part = self._part(asked)
            presentation = presentation_for(asked.name, part, presentations=self._presentations)
            if presentation is None:
                # No authored words: no card is worded from the tool's name or arguments.
                raise _refuse("no_presentation")
        await self._record(
            identity, asked, presentation=presentation, title=None if owner else title
        )
        return waiting_result(tool.output_schema)

    async def _verdict(self, identity: AuthIdentity, asked: _Ask) -> tuple[ToolVerdict, bool]:
        """The safety check's verdict, rules and owner features included, and whether the
        owner's rule asked (`owner_rule_ask`) before any rule read error widened it."""
        from daimon.core.turn.approvals import (
            origin_rule_lookup,
            read_error_verdict,
            rule_for,
            tool_call_verdict,
        )
        from daimon.core.turn.unattended_capabilities import protected_tools

        policy = self._runtime.settings.tool_safety
        call = ToolCall(
            tool_use_id=f"host-{uuid.uuid4()}",
            server_name=DAIMON_SERVER_NAME,
            tool_name=asked.name,
            input=dict(asked.args),
        )
        # The agent's and the channel's tool rules, read as Claude's decider reads them.
        rule, read_error = await rule_for(
            policy,
            call,
            origin_rule_lookup(
                self._runtime.session_factory,
                asked.origin,
                {DAIMON_SERVER_NAME: self._server},
                also_urls={DAIMON_SERVER_NAME: self._server},
            ),
        )
        verdict = await tool_call_verdict(
            policy,
            call,
            attended=asked.origin.attended,
            trusted_servers=frozenset({DAIMON_SERVER_NAME}),
            # As a chat turn's (`confirmed_tools_for_turn`): a reach and a delete always ask.
            confirmed_tools=protected_tools(policy) | {"approve_reach"} | DELETE_APPROVAL_TOOLS,
            agent_rule=rule,
            owner_features=await self.owner_features_here(identity, asked.name, asked.args),
            table=self._table,
        )
        owner = verdict.reason == "owner_rule_ask"
        if read_error:
            verdict = read_error_verdict(verdict, attended=asked.origin.attended)
        return verdict, owner

    def _part(self, asked: _Ask) -> str | None:
        described = self._table.get(asked.name)
        part = None if described is None else described.picked(asked.args)
        return None if part is None else part.name

    def _binding(self, asked: _Ask) -> host_calls.Binding:
        """What a version-2 card binds: the call's part and its description's revision."""
        described = self._table[asked.name]
        return host_calls.Binding(part=self._part(asked), revision=described.revision)

    async def _record(
        self,
        identity: AuthIdentity,
        asked: _Ask,
        *,
        presentation: Presentation | None,
        title: str | None,
    ) -> None:
        """Record the call and post its card; the model then gets a waiting result."""
        from daimon.adapters.mcp.tools._own_card import post_own_card

        origin, agent_id, user = asked.origin, identity.chat_agent_id, identity.platform_user_id
        assert agent_id is not None and user is not None  # `_require_claim`
        # Only an owner's ask has a presentation (`_decide`): its card is version 2.
        binding = None if presentation is None else self._binding(asked)
        reference = self._reference(identity, asked, binding, title)
        policy = self._runtime.settings.tool_safety
        now = datetime.now(UTC)
        expires_at = now + timedelta(seconds=min(policy.confirmation_timeout_s, SWITCH_CARD_MAX_S))
        async with self._runtime.session_factory.begin() as session:
            created = await cards.create_card(
                session,
                tenant_id=identity.tenant_id,
                origin_id=origin.id,
                requester_account_id=origin.account_id,
                requester_platform_user_id=user,
                platform=origin.platform,
                channel_id=origin.parent_channel_id,
                thread_id=origin.thread_id,
                executing_agent_id=agent_id,
                executing_ma_agent_id=origin.responder_ma_agent_id,
                agent_name=origin.responder_name,
                tool_name=asked.name,
                args_digest=self._digest(asked.name, asked.args, agent_id, binding),
                reference=dict(reference),
                expires_at=expires_at,
            )
        if created is None:
            raise _refuse("too_many", host_calls.TOO_MANY_TEXT.format(person=_PERSON))
        if created.fresh:
            posted = await host_calls.post_call_card(
                self._runtime.session_factory,
                created.row,
                post=lambda card: post_own_card(self._runtime, identity, origin=origin, card=card),
                presentation=presentation,
            )
            if not posted:
                raise _refuse("post_failed", host_calls.NOT_RUN_TEXT)
        log.info("host_call.recorded", card_id=str(created.row.id), tool=asked.name)

    def _reference(
        self,
        identity: AuthIdentity,
        asked: _Ask,
        binding: host_calls.Binding | None,
        title: str | None,
    ) -> Mapping[str, object]:
        """What the card stores beside its digest: the call, and for a version-2 card what
        it binds. A card a Managed Agents chat asked for answers to no off switch."""
        bound: Mapping[str, object] = (
            {}
            if binding is None
            else {"digest": 2, "part": binding.part, "revision": binding.revision, "rule": "owner"}
        )
        return {
            "route": host_calls.ROUTE_DAIMON,
            "server": self._server,
            "args": dict(asked.args),
            "title": title,
            # An admin's ask is pressed by a person who must still be one.
            "admin": identity.is_admin,
            **bound,
            **({"off_switch": None} if asked.managed_agents else {}),
        }


def _takes_waiting(schema: Mapping[str, object]) -> bool:
    """Whether an object holding one more string key fits `schema`: an object schema that
    requires no key, names no property `waiting` and lets any other key hold a string."""
    match schema.get("additionalProperties", True):
        case True | {"type": "string"}:
            extra_fits = True
        case _:
            extra_fits = False
    properties = schema.get("properties")
    return (
        extra_fits
        and schema.get("type") == "object"
        and not schema.get("required")
        and not (isinstance(properties, Mapping) and "waiting" in properties)
    )


def waiting_result(output_schema: Mapping[str, object] | None) -> ToolResult:
    """What the model gets while the card waits. A tool with an output schema gets the
    words as structured content too, as the MCP server and clients refuse a result
    without it (`mcp.server.lowlevel`, `mcp.client.session`); where the schema can't take
    them, the result is marked as Daimon's own and goes out as it is."""
    words = host_calls.waiting_text(_PERSON)
    content = [TextContent(type="text", text=words)]
    if output_schema is None:
        return ToolResult(content=content)
    if _takes_waiting(output_schema):
        return ToolResult(content=content, structured_content={"waiting": words})
    return ToolResult(content=content, meta=dict(_WAITING_META))


def _reach_title(asked: _Ask) -> str | None:
    """An `approve_reach` card's headline, so it never understates the plan it stores."""
    from daimon.core.confirmation import reach_title

    if asked.name != "approve_reach":
        return None
    try:
        return reach_title(asked.args)
    except ValueError:
        raise ToolError(REACH_PLAN_TEXT) from None


def _require_claim(identity: AuthIdentity) -> None:
    """A provider-turn call must name its agent, its conversation and its person."""
    # A held turn gets here only with a held-allowlisted tool, as Claude's card asks.
    if (
        identity.chat_agent_id is None
        or identity.chat_session_id is None
        or identity.platform_user_id is None
    ):
        raise _refuse("no_claim")


def _responds(origin: TurnOriginRow, identity: AuthIdentity) -> bool:
    """Whether the origin's responder is the agent the credential runs."""
    responder = derive_agent_uuid(
        tenant_id=origin.tenant_id, ma_agent_id=origin.responder_ma_agent_id
    )
    return responder == identity.chat_agent_id


def _refusal_text(asked: _Ask, verdict: ToolVerdict) -> str:
    from daimon.core.turn.approvals import refusal_message

    call = ToolCall(
        tool_use_id="host",
        server_name=DAIMON_SERVER_NAME,
        tool_name=asked.name,
        input=dict(asked.args),
    )
    return refusal_message(call, verdict)
