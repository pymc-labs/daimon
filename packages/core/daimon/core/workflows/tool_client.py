"""The tool client Actions and approved proposals call through: the step agent's attached
MCP server, with the agent's own credential for that exact URL, as the watch poller does, or a
connection of the person the run runs as, through `connections.calls`. A company data server
is read through Daimon's own server, which alone holds the key that signs for it."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final

import anthropic
from daimon.core.agent_servers import reached_by
from daimon.core.call_place import CallPlace
from daimon.core.config import PollableTool, Settings
from daimon.core.connections import calls
from daimon.core.connections.agent_safety import (
    connection_rule,
    inner_verdict,
    names_of,
    runs_alone,
)
from daimon.core.connections.agent_use import AgentTurn, owner_turn
from daimon.core.connections.calls import ByAgent, CallDeps
from daimon.core.connections.decide import Rule
from daimon.core.connections.model import Offered, Reach, Refused
from daimon.core.connections.upstream import asked_here
from daimon.core.continuity.poll_tools import (
    SourceChanged,
    ToolUnlisted,
    catalogue_digest,
    require_listed,
    require_read_only_listing,
    require_schema_arguments,
)
from daimon.core.github_credentials import build_multifernet, decrypt_token
from daimon.core.lead_intake_execution import WorkflowExecution
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import internal_token_label, mint_agent_mcp_token
from daimon.core.mcp_oauth.urls import McpUrlError, assert_public_https_url
from daimon.core.mcp_server_url import ascii_mcp_url, same_ascii_mcp_url
from daimon.core.mcp_tool_annotations import annotations_from_mcp
from daimon.core.mcp_tool_call import (
    INTERACTIVE_LIMITS,
    WATCH_LIMITS,
    Limits,
    McpCallError,
    mcp_tool_session,
    result_value,
)
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.own_tools import ACTION_STEP_TOOLS, RETRY_HINT
from daimon.core.stores import agent_mcp_credentials as credential_store
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.domain import AgentMcpCredentialRow
from daimon.core.stores.mcp_tokens import revoke_mcp_token
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import ANY_KEY, DAIMON_SERVER_NAME, ToolCall, classify_tool
from daimon.core.turn.approvals import agent_rule_lookup, rule_for
from daimon.core.workflows.action_step import Claim, NotClaimed, ToolFailed
from daimon.core.workflows.connected import connection_address, connection_at, turn_of_run
from daimon.core.workflows.polls import Polled, PollFailed, PollPaused
from daimon.core.workflows.runs import Sessions, StepWork, Targets
from daimon.core.workflows.unattended import Call, decide_unattended_call
from pydantic import JsonValue

#: How long the credential for one own-tool call lives.
_OWN_CALL_TTL_S: Final = 900
#: A whole chat window, sent as text and as structured content.
_OWN_LIMITS: Final = Limits(16 << 20, 300.0)
_TRANSIENT: Final = frozenset(("timeout", "transport", "unavailable"))
# What happened, then the step a person can take. A kind is a `CallFailure` or "unavailable"
# (a 429 or 5xx answer, which a retry may get past).
_FAILURES: Final[dict[str, tuple[str, str]]] = {
    "address": (
        "Daimon can't reach {server}: its address doesn't lead to a public server.",
        "Ask an admin to check it.",
    ),
    "redirect": ("{server} moved to another address.", "Ask an admin to update it."),
    "refused": (
        "{server} refused the call.",
        "Ask an admin to check the agent's access to {server}.",
    ),
    "unavailable": ("{server} is busy or down right now.", "Try again."),
    "too_large": (
        "{server} sent back more than Daimon can read.",
        "Change the step to ask for less.",
    ),
    "protocol": (
        "{server} sent an answer Daimon couldn't read.",
        "Ask an admin to check {server}.",
    ),
    "tool_error": (
        "{server} reported an error for this call.",
        "Check what the step sends, or ask an admin.",
    ),
    "timeout": ("{server} took too long to answer.", "Try again."),
    "transport": ("The connection to {server} dropped.", "Try again."),
}
# A server signed in per person answers 401 or 403 before any call.
NO_SIGN_IN: Final = (
    "The agent has no sign-in of its own for {server}."
    " An agent step can use the sign-in of the person the workflow runs as."
)
_NO_SIGN_IN_STEP: Final = "Ask an admin to connect {server} for the agent."
_LOOSEST: Final = ("allow", "ask", "deny")


def failure_kind(err: McpCallError) -> str:
    """`err`'s kind, or "unavailable" for a refusal that is a 429 or a server error."""
    status = err.status
    outage = err.kind == "refused" and status is not None and (status == 429 or status >= 500)
    return "unavailable" if outage else err.kind


def failure_text(kind: str, server: str, *, no_sign_in: bool = False) -> tuple[str, str]:
    """What happened and the step a person can take, for a failed call. `no_sign_in` when the
    server turned the call away and the agent has no credential of its own for it."""
    text, step = _FAILURES[kind]
    if no_sign_in:
        text, step = f"{text} {NO_SIGN_IN}", _NO_SIGN_IN_STEP
    return text.format(server=server), step.format(server=server)


def _enabled(agent: Any, server: str, tool: str) -> bool:  # noqa: ANN401 - MA agent
    toolsets = [t for t in agent.tools if t.type == "mcp_toolset" and t.mcp_server_name == server]
    if len(toolsets) != 1:
        return False
    configs = [c for c in toolsets[0].configs if c.name == tool]
    config = configs[0] if len(configs) == 1 else toolsets[0].default_config
    return config is None or bool(config.enabled)


def own_server_url(settings: Settings) -> str | None:
    """Daimon's own server, when this deployment serves it to Action steps at a public https URL."""
    mcp = settings.mcp
    if not (mcp.public_url and mcp.jwt_secret):
        return None
    try:
        return assert_public_https_url(str(mcp.public_url))
    except McpUrlError:
        return None


@dataclass(frozen=True)
class McpToolClient:
    client: anthropic.AsyncAnthropic
    sm: Sessions
    settings: Settings
    targets: Targets
    #: For the connections of the person; None leaves only what the agent's definition attaches.
    connections: CallDeps | None = None

    async def _agent(self, work: StepWork) -> tuple[str, Any]:
        agent_id, _ = await self.targets(work)
        scope = resource_scope(tenant_id=str(work.run.tenant_id))
        return agent_id, await retrieve_agent(self.client, agent_id, scope=scope, records=self.sm)

    def _own_url(self) -> str | None:
        return own_server_url(self.settings)

    async def server_url(self, work: StepWork, server: str) -> str | None:
        if server == DAIMON_SERVER_NAME:
            return self._own_url()
        agent_id, agent = await self._agent(work)
        urls = [str(s.url) for s in agent.mcp_servers if s.name == server]
        if urls or self.connections is None:
            return urls[0] if len(urls) == 1 else None
        return await connection_address(self.sm, work.run, agent_id, server)

    async def call(
        self,
        work: StepWork,
        url: str,
        tool: str,
        args: dict[str, JsonValue],
        *,
        timeout_s: float | None = None,
        asked: bool = False,
        channel: str | None = None,
        claim: Claim | None = None,
    ) -> JsonValue:
        own = self._own_url()
        if own is not None and url == own:
            if tool not in ACTION_STEP_TOOLS:
                raise ToolFailed("An Action cannot call this Daimon tool.", sent=False)
            return await self._call_own(work, own, tool, args, timeout_s=timeout_s, claim=claim)
        try:
            agent_id, agent = await self._agent(work)
        except anthropic.APIError:
            raise ToolFailed(
                "Daimon couldn't load the step's agent.", sent=False, transient=True
            ) from None
        names = [str(s.name) for s in agent.mcp_servers if same_ascii_mcp_url(str(s.url), url)]
        if not names and self.connections is not None:
            held = await connection_at(self.sm, work.run, agent_id, url)
            if held is not None:
                name, conn = held
                if own is not None and not asked_here(self.connections.upstream, conn):
                    # Its own rules, the agent's and the room's are all decided there.
                    through: dict[str, JsonValue]
                    through = {"connection": name, "tool": tool, "arguments": args}
                    return await self._call_own(
                        work, own, "use_tool", through, timeout_s=timeout_s, claim=claim
                    )
                return await self._call_connection(
                    self.connections,
                    work,
                    agent_id,
                    name,
                    tool,
                    args,
                    timeout_s=timeout_s,
                    asked=asked,
                    channel=channel,
                    claim=claim,
                )
        if len(names) != 1 or names[0] == DAIMON_SERVER_NAME or not _enabled(agent, names[0], tool):
            raise ToolFailed(
                "The agent no longer allows this tool.",
                sent=False,
                step="Ask an admin to allow it for the agent.",
            )
        server = names[0]
        await self._check_rule(work, agent_id, server, tool, url, channel=channel, asked=asked)
        token = await self._token(work, agent_id, url)
        return await self._send(
            work, agent_id, server, url, token, tool, args, timeout_s=timeout_s, claim=claim
        )

    async def _call_own(
        self,
        work: StepWork,
        url: str,
        tool: str,
        args: dict[str, JsonValue],
        *,
        timeout_s: float | None,
        claim: Claim | None,
    ) -> JsonValue:
        """`tool` of Daimon's own server, with a credential that ends with the call."""
        agent_id, token, jti = await self._own_token(work)
        server = DAIMON_SERVER_NAME
        try:
            return await self._send(
                work, agent_id, server, url, token, tool, args, timeout_s=timeout_s, claim=claim
            )
        finally:
            async with self.sm.begin() as s:
                await revoke_mcp_token(s, jti=jti, now=datetime.now(UTC))

    async def _send(
        self,
        work: StepWork,
        agent_id: str,
        server: str,
        url: str,
        token: str | None,
        tool: str,
        args: dict[str, JsonValue],
        *,
        timeout_s: float | None,
        claim: Claim | None,
    ) -> JsonValue:
        own = server == DAIMON_SERVER_NAME
        limits = _OWN_LIMITS if own else INTERACTIVE_LIMITS
        net: dict[str, Any] = {}
        if own and self.connections is not None:
            upstream = self.connections.upstream
            net = {"resolve": upstream.resolve, "transport": upstream.wire}
        sent = False  # set once the session is up, so a failure at `initialize` never counts
        try:
            async with (
                asyncio.timeout(timeout_s),
                mcp_tool_session(ascii_mcp_url(url), token, limits=limits, **net) as s,
            ):
                if claim is not None and not await claim():
                    raise NotClaimed
                sent = True
                return await s.call_tool(tool, args)
        except TimeoutError:
            text, step = failure_text("timeout", server)
            raise ToolFailed(text, sent=sent, transient=True, step=step) from None
        except McpCallError as err:
            kind = failure_kind(err)
            if own and kind == "tool_error" and err.text:
                # Daimon's own words: why the step failed, and whether a retry may help. A
                # connection's refusals say so in several ways.
                again = err.text.endswith(RETRY_HINT) or (
                    tool == "use_tool" and "try again" in err.text.casefold()
                )
                raise ToolFailed(err.text, sent=sent, transient=again) from err
            turned_away = (
                token is None
                and not sent
                and err.asks_sign_in
                and not await self._stored(work, agent_id, url)
            )
            text, step = failure_text(kind, server, no_sign_in=turned_away)
            raise ToolFailed(text, sent=sent, transient=kind in _TRANSIENT, step=step) from err

    async def _call_connection(
        self,
        deps: CallDeps,
        work: StepWork,
        agent_id: str,
        name: str,
        tool: str,
        args: dict[str, JsonValue],
        *,
        timeout_s: float | None,
        asked: bool,
        channel: str | None,
        claim: Claim | None,
    ) -> JsonValue:
        """`tool` of the person's connection `name`, by the connection's own rules and the agent's
        for it. A change that asks a person first runs where one approved it (`asked`), or where
        its maker granted the write by publishing the workflow."""
        safety = self.settings.tool_safety
        granted = classify_tool(safety, server_name=name, tool_name=tool) == "write"
        let = safety.model_copy(update={"unattended_writes": (ANY_KEY,) if granted else ()})
        async with self.sm() as s:
            turn = await turn_of_run(s, work, agent_id)

        async def verdict(reach: Reach, offered: Offered, _: object) -> Rule:
            url, name = reach.connection.url, offered.name
            rules: list[Rule] = [
                await self._rule(work, agent_id, server, name, url, channel, held=True)
                for server in await names_of(self.sm, reach)
            ]
            strictest = max(rules, key=_LOOSEST.index)
            alone = strictest == "allow" and runs_alone(let, turn, reach, offered)
            return "alone" if alone else strictest

        async def sending() -> None:
            if claim is not None and not await claim():
                raise NotClaimed

        result = await calls.call(
            deps,
            ByAgent(turn, verdict, approved=asked),
            name,
            tool,
            args,
            via="run",
            timeout_s=timeout_s,
            sending=sending,
        )
        if isinstance(result, Refused):
            raise ToolFailed(result.text, sent=result.sent, transient=result.again)
        try:
            return result_value(result)
        except McpCallError as err:
            text, step = failure_text(failure_kind(err), name)
            raise ToolFailed(text, sent=True, step=step) from err

    async def _rule(
        self,
        work: StepWork,
        agent_id: str,
        server: str,
        tool: str,
        url: str,
        channel: str | None,
        *,
        held: bool = False,
    ) -> Rule:
        """The agent's tool rules as a step's turn reads them (`rule_for`), at `channel`; `held`
        for a connection's tool, whose rules always count. The step's own `writes` were decided
        before the call."""
        lookup = agent_rule_lookup(
            self.sm,
            tenant_id=work.run.tenant_id,
            agent_id=agent_id,
            server_urls={server: url},
            channel_id=channel,
        )
        call = ToolCall(tool_use_id="", server_name=server, tool_name=tool)
        read = connection_rule if held else rule_for
        rule, read_error = await read(self.settings.tool_safety, call, lookup)
        if read_error:
            raise ToolFailed(
                "Daimon couldn't check the agent's tool rules.", sent=False, transient=True
            )
        return "allow" if rule is None else rule.rule

    async def _check_rule(
        self,
        work: StepWork,
        agent_id: str,
        server: str,
        tool: str,
        url: str,
        *,
        channel: str | None,
        asked: bool,
    ) -> None:
        """A deny refuses, and an ask refuses unless a person approved this exact call (`asked`)."""
        rule = await self._rule(work, agent_id, server, tool, url, channel)
        if rule == "allow" or (rule == "ask" and asked):
            return
        deny = rule == "deny"
        raise ToolFailed(
            "The agent's tool rules refuse this tool."
            if deny
            else "The agent's tool rules ask a person before this tool runs.",
            sent=False,
            step="Ask an admin to allow it for the agent."
            if deny
            else "Bind this Action to an Approval, or ask an admin to allow the tool.",
        )

    async def _own_token(self, work: StepWork) -> tuple[str, str, uuid.UUID]:
        """A one-call credential for Daimon's own server: the run-as person with no admin
        standing, signed with the run and the step. The server checks that the call is for this
        running Action's own tool. `_call_own` revokes it."""
        if work.run.run_as_account_id is None:
            raise ToolFailed("An Action cannot call this Daimon tool.", sent=False)
        try:
            agent_id, _ = await self.targets(work)
        except anthropic.APIError:
            raise ToolFailed(
                "Daimon couldn't load the step's agent.", sent=False, transient=True
            ) from None
        secret = self.settings.mcp.jwt_secret
        assert secret is not None, "`_own_url` holds a secret"
        jti = uuid.uuid4()
        async with self.sm.begin() as s:
            token = await mint_agent_mcp_token(
                s,
                account_id=work.run.run_as_account_id,
                tenant_id=work.run.tenant_id,
                agent_id=derive_agent_uuid(tenant_id=work.run.tenant_id, ma_agent_id=agent_id),
                label=internal_token_label(jti),
                secret=secret.get_secret_value().encode(),
                now=datetime.now(UTC),
                ttl_days=_OWN_CALL_TTL_S / 86400,  # pyright: ignore[reportArgumentType]
                chat_execution=True,
                surface="provider_turn",
                jti=jti,
                workflow_execution=WorkflowExecution(work.run.id, work.step.id),
                action_step=True,
            )
        return agent_id, token, jti

    async def _token(self, work: StepWork, agent_id: str, url: str) -> str | None:
        return await agent_token(self.sm, self.settings, work.run.tenant_id, agent_id, url)

    async def _stored(self, work: StepWork, agent_id: str, url: str) -> bool:
        """Whether the agent has a credential for the server, readable or not."""
        return bool(await stored_credentials(self.sm, work.run.tenant_id, agent_id, url))


async def stored_credentials(
    sm: Sessions, tenant_id: uuid.UUID, agent_id: str, url: str
) -> list[AgentMcpCredentialRow]:
    """The agent's credential rows for exactly this server URL."""
    async with sm() as s:
        rows = await credential_store.list_credentials(
            s,
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id),
        )
    return [r for r in rows if same_ascii_mcp_url(r.mcp_server_url, url)]


async def agent_token(
    sm: Sessions, settings: Settings, tenant_id: uuid.UUID, agent_id: str, url: str
) -> str | None:
    """The agent's own credential for exactly this server URL, or None when it has none."""
    keys = tuple(k.get_secret_value() for k in settings.crypto.keys)
    matches = await stored_credentials(sm, tenant_id, agent_id, url)
    if not matches or not keys:
        return None
    if len(matches) > 1:
        raise ToolFailed("The agent has more than one credential for this server.", sent=False)
    return decrypt_token(build_multifernet(keys), matches[0].encrypted_token)


@dataclass(frozen=True)
class McpPollClient:
    """Polls read through the step agent's attached server like the watch poller does: the
    server must be on the operator's list, say it only reads, and fit the arguments."""

    client: anthropic.AsyncAnthropic
    sm: Sessions
    settings: Settings
    #: The Managed Agents id of a workspace agent by its spec key.
    agent_id: Callable[[uuid.UUID, str], Awaitable[str]]
    #: For the connections of the person; None leaves only what the agent's definition attaches.
    connections: CallDeps | None = None

    async def read(
        self,
        tenant_id: uuid.UUID,
        agent: str,
        tool: str,
        args: dict[str, JsonValue],
        /,
        *,
        workflow_id: uuid.UUID,
        person: uuid.UUID | None,
    ) -> Polled:
        server, _, name = tool.partition("/")
        agent_id = await self.agent_id(tenant_id, agent)
        scope = resource_scope(tenant_id=str(tenant_id))
        record = await retrieve_agent(self.client, agent_id, scope=scope, records=self.sm)
        urls = [str(s.url) for s in record.mcp_servers if s.name == server]
        if not urls and self.connections is not None:
            held = await reached_by(self.sm, tenant_id=tenant_id, account_id=person)
            conn = next((s.connection for s in held if s.name_for(agent_id) == server), None)
            if conn is not None:
                async with self.sm() as s:
                    tenant = await get_tenant(s, tenant_id)
                    platform = "" if tenant is None else tenant.platform
                    place = CallPlace(tenant_id, "routine", platform, "dm", person, None, None)
                    task = ("workflow", str(workflow_id))
                    turn = await owner_turn(s, place, agent_id, task=task)
                return await self._read_connection(self.connections, turn, conn, server, name, args)
        if len(urls) != 1 or not _enabled(record, server, name):
            raise PollPaused("tool_unlisted")
        url = urls[0]
        listed = self._on_list(url, name)
        token = await self._credential(tenant_id, agent_id, url, listed.credential)
        try:
            async with mcp_tool_session(ascii_mcp_url(url), token, limits=WATCH_LIMITS) as s:
                entry = self._checked(await s.list_tools(), server, name, args)
                return Polled(await s.call_tool(name, args), catalogue_digest(entry))
        except McpCallError as err:
            raise PollFailed(f"The read failed ({err.kind})") from err

    def _on_list(self, url: str, name: str) -> PollableTool:
        try:
            listed = require_listed(url, name)
        except ToolUnlisted as err:
            raise PollPaused("tool_unlisted") from err
        if listed.credential == "owner":
            raise PollPaused("tool_unlisted")  # a workflow has no owner key to read with
        return listed

    async def _read_connection(
        self,
        deps: CallDeps,
        turn: AgentTurn,
        conn: ConnectionRow,
        server: str,
        name: str,
        args: dict[str, JsonValue],
    ) -> Polled:
        """The same read through the person's connection: only the workflow reads the answer.
        While the connection refuses, the next interval tries again."""
        self._on_list(conn.url, name)
        caller = ByAgent(turn, inner_verdict(self.sm, self.settings.tool_safety, turn))
        entry = await calls.readable(deps, caller, server, name)
        if isinstance(entry, Refused):
            raise PollFailed(entry.text)
        checked = self._checked([entry], server, name, args)
        result = await calls.call(deps, caller, server, name, args, via="read")
        if isinstance(result, Refused):
            raise PollFailed(result.text)
        try:
            return Polled(result_value(result), catalogue_digest(checked))
        except McpCallError as err:
            raise PollFailed(f"The read failed ({err.kind})") from err

    async def _credential(
        self, tenant_id: uuid.UUID, agent_id: str, url: str, kind: str
    ) -> str | None:
        if kind == "none":
            return None
        try:
            token = await agent_token(self.sm, self.settings, tenant_id, agent_id, url)
        except ToolFailed as err:
            raise PollFailed(str(err)) from err
        if token is None:
            raise PollPaused("credential_missing")
        return token

    def _checked(
        self,
        tools: Iterable[Mapping[str, JsonValue]],
        server: str,
        name: str,
        args: dict[str, JsonValue],
    ) -> Mapping[str, JsonValue]:
        """The tool as listed now; it must still say it only reads and fit `args`."""
        listed = [e for e in tools if e.get("name") == name]
        if len(listed) != 1:
            raise PollPaused("source_changed")
        entry = listed[0]
        try:
            require_read_only_listing(entry)
            require_schema_arguments(entry, args)
        except SourceChanged as err:
            raise PollPaused("source_changed") from err
        except ValueError as err:
            raise PollFailed(str(err)) from err
        call = Call(server, name, "refuse", annotations=annotations_from_mcp(entry))
        if decide_unattended_call(self.settings.tool_safety, call).verdict != "allow":
            raise PollPaused("tool_unlisted")
        return entry
