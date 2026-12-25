"""The locked workers: Claude reviews (Managed Agents), Gemini answers (Interactions).

A worker holds the repository's files and the pull request's text and nothing else: no
GitHub token, agent keys, memory, connectors, web search or web page tool. Its network
reaches Python package sites only. An order without files gives Claude no tools and Gemini an
empty sandbox with no network; that is how a pull request from someone who cannot push is
read, so its code never runs.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
import uuid
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Final, Literal, Protocol, cast

import anthropic
import structlog
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.config import Settings
from daimon.core.defaults.metadata import MA_METADATA_KEY_ACCOUNT, MA_METADATA_KEY_TENANT
from daimon.core.defaults.provisioning import derive_guild_account_uuid
from daimon.core.github_reviews import prompts
from daimon.core.mux_backend import managed_agents
from daimon.core.mux_compat import (
    create_agent,
    create_environment,
    legacy_call,
    list_agents,
    list_environments,
    model_provider,
    retrieve_environment,
)
from daimon.core.pricing import provider_price_on
from daimon.core.session_ports_compat import (
    archive_session_record,
    create_session_record,
    retrieve_session_record,
    session_scope,
)
from daimon.core.stores import usage_events
from daimon.core.stores.github_asks import RunCost, Step
from daimon.core.stores.pending_file_deletes import enqueue_pending_file_delete
from daimon.core.turn.driver import run_turn
from daimon.core.turn.lifecycle import TurnLifecycle
from daimon.core.turn.posture import Billed
from daimon.core.turn.state import TurnState, extract_final_response
from daimon.core.turn.termination import TerminationReason
from daimon.core.usage_recording import record_auxiliary_usage
from daimon.core.usage_sweep import session_billing, settle_session
from mux.contracts.ids import Scope
from mux.drivers.gemini import EnvironmentTransport, Transport
from mux.errors import ProviderError
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

REVIEW_MODEL: Final = "claude-opus-5-6"
ANSWER_MODEL: Final = "gemini-4-neon"
PACKAGE_SITES: Final = ("files.pythonhosted.org", "pypi.org")
_ARCHIVE: Final = "work.tar.gz"
_MOUNTS: Final = "/mnt/session/uploads/"
"""Where Claude's sandbox puts a mounted file, whatever path it is given."""
_FILE_SLACK: Final = timedelta(minutes=10)
_TOOLS: Final = ("bash", "read", "write", "edit", "glob", "grep")
_STAMP: Final = "daimon_github_reviews"
_ANTIGRAVITY: Final = "antigravity-preview-05-2026"

type Outcome = Literal["done", "stopped", "over_budget", "timed_out", "failed"]


@dataclass(frozen=True)
class Order:
    """One model run. `files` is a .tar.gz of `repo/` and `pr/`; None: text only."""

    ask_id: uuid.UUID
    tenant_id: uuid.UUID
    step: Step
    prompt: str
    files: bytes | None
    max_usd: Decimal
    deadline: datetime
    stop: asyncio.Event
    #: Asked with the first answer; a text it returns is sent as one more turn.
    follow_up: Callable[[str], str | None] = lambda _text: None


@dataclass(frozen=True)
class Answer:
    outcome: Outcome
    text: str
    cost: RunCost


class Worker(Protocol):
    setup: str
    """How the worker reaches its files, for the prompt."""

    async def run(self, order: Order) -> Answer: ...


class _Quiet(TurnLifecycle):
    async def on_render(self, state: TurnState) -> None:
        pass

    async def on_terminal_success(self, state: TurnState) -> None:
        pass

    async def on_terminal_failure(self, state: TurnState, err: Exception) -> None:
        pass


def _agent_payload() -> dict[str, object]:
    return {
        "name": "GitHub reviewer",
        "model": {"id": REVIEW_MODEL, "effort": "high"},
        "tools": [
            {
                "type": "agent_toolset_20260401",
                "default_config": {
                    "enabled": False,
                    "permission_policy": {"type": "always_allow"},
                },
                "configs": [
                    {
                        "name": name,
                        "enabled": True,
                        "permission_policy": {"type": "always_allow"},
                    }
                    for name in _TOOLS
                ],
            }
        ],
    }


def _environment_payload() -> dict[str, object]:
    return {
        "name": "GitHub reviewer",
        "config": {
            "type": "cloud",
            "networking": {
                "type": "limited",
                "allowed_hosts": list(PACKAGE_SITES),
                # This one also opens GitHub and npm; the two sites above are enough.
                "allow_package_managers": False,
                "allow_mcp_servers": False,
            },
        },
    }


def _digest(payload: Mapping[str, object]) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:16]


class EnvironmentNotLocked(Exception):
    """The review environment reaches more than the package sites; no review starts in it."""


@dataclass
class ClaudeWorker:
    client: anthropic.AsyncAnthropic
    sm: async_sessionmaker[AsyncSession]
    settings: Settings
    setup: str = prompts.CLAUDE_SETUP.format(archive=_MOUNTS + _ARCHIVE)
    _made: tuple[str, str] | None = field(default=None, init=False)
    _making: asyncio.Lock = field(default_factory=asyncio.Lock, init=False)

    async def _resources(self, scope: Scope) -> tuple[str, str]:
        """The reviewer's agent and locked environment, found by their stamp or made once."""
        async with self._making:
            if self._made is None:
                agent, environment = _agent_payload(), _environment_payload()
                agent_id = environment_id = None
                async for found in list_agents(self.client, scope=scope):
                    if found.metadata.get(_STAMP) == _digest(agent):
                        agent_id = found.id
                        break
                async for made in list_environments(self.client, scope=scope):
                    if made.metadata.get(_STAMP) == _digest(environment):
                        environment_id = made.id
                        break
                if agent_id is None:
                    stamped = {**agent, "metadata": {_STAMP: _digest(agent)}}
                    agent_id = (await create_agent(self.client, stamped, scope=scope)).id
                if environment_id is None:
                    stamped = {**environment, "metadata": {_STAMP: _digest(environment)}}
                    environment_id = (
                        await create_environment(self.client, stamped, scope=scope)
                    ).id
                self._made = agent_id, environment_id
            return self._made

    async def _require_locked(self, environment_id: str, scope: Scope) -> None:
        environment = await retrieve_environment(self.client, environment_id, scope=scope)
        network = cast(Any, environment.config).networking
        if (
            environment.archived_at is not None
            or network.type != "limited"
            or network.allow_package_managers
            or network.allow_mcp_servers
            or set(network.allowed_hosts) != set(PACKAGE_SITES)
        ):
            self._made = None
            raise EnvironmentNotLocked

    async def run(self, order: Order) -> Answer:
        started = time.monotonic()
        account_id = derive_guild_account_uuid(order.tenant_id)
        scope = session_scope(
            tenant_id=order.tenant_id, account_id=account_id, call_site="github_reviews:worker"
        )
        agent_id, environment_id = await self._resources(scope)
        await self._require_locked(environment_id, scope)
        artifacts = managed_agents(self.client, scope=scope).artifacts
        upload = None
        if order.files is not None:
            files = order.files

            async def body() -> AsyncIterator[bytes]:
                yield files

            upload = await legacy_call(
                artifacts.upload(
                    scope,
                    body(),
                    filename=_ARCHIVE,
                    media_type="application/gzip",
                    key=f"github-ask:{order.ask_id}:{order.step}",
                )
            )
            # Queued before it is used, so a process that dies leaves no copy of the code there.
            async with self.sm.begin() as db:
                await enqueue_pending_file_delete(
                    db, file_id=upload.ref.id, delete_after=order.deadline + _FILE_SLACK
                )
        session_id = None
        try:
            session = await create_session_record(
                self.client,
                scope=scope,
                agent=agent_id
                if order.files is not None
                else {"type": "agent_with_overrides", "id": agent_id, "tools": []},
                environment_id=environment_id,
                resources=[]
                if upload is None
                else [{"type": "file", "file_id": upload.ref.id, "mount_path": _ARCHIVE}],
                vault_ids=[],
                metadata={
                    MA_METADATA_KEY_TENANT: str(order.tenant_id),
                    MA_METADATA_KEY_ACCOUNT: str(account_id),
                    "daimon_github_ask": str(order.ask_id),
                    "daimon_github_step": order.step,
                },
                budget={
                    "type": "limit",
                    "max_list_cost": {
                        "amount": str(max(int(order.max_usd * 100), 1)),
                        "currency": "USD",
                    },
                },
            )
            session_id = session.id
            return await self._drive(order, session_id, scope, started)
        finally:
            if session_id is not None:
                with suppress(anthropic.APIError):
                    await archive_session_record(self.client, session_id, scope=scope)

    async def _drive(self, order: Order, session_id: str, scope: Scope, started: float) -> Answer:
        session = await retrieve_session_record(self.client, session_id, scope=scope)
        billing = await session_billing(self.sm, session)
        if billing is None:
            raise RuntimeError("the workspace that pays for GitHub reviews does not exist")
        record = billing.recorder(self.sm, session_id, markup=self.settings.billing.markup)

        async def turn(message: str) -> TurnState:
            return await run_turn(
                anthropic=self.client,
                session_id=session_id,
                scope=scope,
                user_message=message,
                lifecycle=_Quiet(),
                cancel=order.stop,
                render_interval_s=20,
                billing=Billed(record=record),
                deadline=order.deadline,
            )

        states = [await turn(order.prompt)]
        text, outcome = extract_final_response(states[0].content), _outcome(states[0])
        more = order.follow_up(text) if outcome == "done" else None
        if more is not None and not order.stop.is_set():
            states.append(await turn(more))
            # A follow-up that ran out keeps the first answer; only a stop discards it.
            if _outcome(states[1]) == "done":
                text = extract_final_response(states[1].content) or text
            elif _outcome(states[1]) == "stopped":
                outcome = "stopped"
        await settle_session(
            self.client, self.sm, session_id, record=record, scope=scope, streamed=True
        )
        guessed: set[str | None] = set()
        async with self.sm() as db:
            spent = await usage_events.cost_for_session(
                db, tenant_id=order.tenant_id, session_id=session_id, estimated=guessed
            )
        totals = [state.usage_totals for state in states]
        cost = RunCost(
            step=order.step,
            provider=model_provider(REVIEW_MODEL),
            model=REVIEW_MODEL,
            native_id=session_id,
            outcome=outcome,
            input_tokens=sum(t.input_tokens for t in totals),
            cached_tokens=sum(t.cache_read_input_tokens for t in totals),
            cache_write_tokens=sum(t.cache_creation_input_tokens for t in totals),
            output_tokens=sum(t.output_tokens for t in totals),
            cost_usd=Decimal(str(round(spent, 6))),
            cost_estimated=bool(guessed),
            seconds=round(time.monotonic() - started, 1),
        )
        return Answer(outcome, text, cost)


def _outcome(state: TurnState) -> Outcome:
    if state.stop_reason is not None and str(state.stop_reason.type) == "budget_reached":
        return "over_budget"
    match state.termination:
        case TerminationReason.COMPLETED:
            return "done"
        case TerminationReason.INTERRUPTED | TerminationReason.INTERRUPT_TIMEOUT:
            return "stopped"
        case TerminationReason.CEILING:
            return "timed_out"
        case _:
            return "failed"


@dataclass
class NeonWorker:
    """Gemini reports no cost to a plain read until a run ends, so its event stream is
    followed for the money stop. Google also refuses to cancel while a stream is attached:
    the stream is closed first."""

    transport: Transport
    sm: async_sessionmaker[AsyncSession]
    settings: Settings
    poll_s: float = 5.0
    setup: str = prompts.NEON_SETUP

    async def run(self, order: Order) -> Answer:
        started = time.monotonic()
        transport = self.transport
        assert isinstance(transport, EnvironmentTransport)
        # Its one tool both reads and runs code, so an order without files gets no network.
        network: JsonValue = (
            "disabled"
            if order.files is None
            else {"allowlist": [{"domain": site} for site in PACKAGE_SITES]}
        )
        environment = await transport.create_environment({"network": network})
        try:
            if order.files is not None:
                await transport.upload_archive(
                    environment, "/workspace", order.files, overwrite=False
                )
            made = await transport.create(
                {
                    "agent": _ANTIGRAVITY,
                    "agent_config": {
                        "type": "antigravity",
                        "model": ANSWER_MODEL,
                        # Google's own stop, for when this process dies: it counts new input
                        # and output. 200,000 tokens cost about $1 at an answer's usual mix.
                        "max_total_tokens": int(order.max_usd * 200_000),
                    },
                    "tools": [{"type": "code_execution"}],
                    "environment": environment,
                    "background": True,
                    "store": True,
                    "input": [
                        {
                            "type": "user_input",
                            "content": [{"type": "text", "text": order.prompt}],
                        }
                    ],
                }
            )
            return await self._follow(order, str(made["id"]), started)
        finally:
            with suppress(ProviderError):
                await transport.delete_environment(environment)

    async def _follow(self, order: Order, run_id: str, started: float) -> Answer:
        live: dict[str, JsonValue] = {}

        async def watch() -> None:
            after: str | None = None
            while True:
                try:
                    async for event in await self.transport.open_stream(run_id, after=after):
                        inner = event.get("interaction")
                        usage = event.get("usage") or (
                            inner.get("usage") if isinstance(inner, dict) else None
                        )
                        if isinstance(usage, dict):
                            live.update(usage)
                        if isinstance(event.get("event_id"), str):
                            after = cast(str, event["event_id"])
                except Exception as error:  # without it the money stop sees nothing
                    log.warning(
                        "github_reviews.stream_lost", run_id=run_id, error=type(error).__name__
                    )
                await asyncio.sleep(self.poll_s)

        watcher = asyncio.create_task(watch())
        why: Outcome | None = None
        try:
            while True:
                with suppress(TimeoutError):
                    await asyncio.wait_for(order.stop.wait(), self.poll_s)
                try:
                    run = await self.transport.get(run_id)
                except ProviderError as error:
                    if not error.retryable or datetime.now(UTC) >= order.deadline:
                        raise
                    continue
                if run.get("status") not in ("in_progress", "queued"):
                    break
                spent = _spent(live)
                why = (
                    "stopped"
                    if order.stop.is_set()
                    else "timed_out"
                    if datetime.now(UTC) >= order.deadline
                    else "over_budget"
                    if spent >= order.max_usd
                    else None
                )
                if why is not None:
                    watcher.cancel()
                    await asyncio.gather(watcher, return_exceptions=True)
                    run = await self._cancel(run_id)
                    break
        except BaseException:
            # Nobody will read this run, so it must not go on spending.
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
            with suppress(ProviderError):
                await self._cancel(run_id)
            raise
        finally:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
        if not run.get("usage"):
            run = {**run, "usage": dict(live)}
        usage = cast(Mapping[str, JsonValue], run["usage"])
        fresh, cached, output = _tokens(usage)
        # The workspace's usage and balance, as for any other call on a provider's key.
        await record_auxiliary_usage(
            purpose="github_answer",
            provider=model_provider(ANSWER_MODEL),
            sessionmaker=self.sm,
            tenant_id=order.tenant_id,
            platform_user_id=None,
            model_id=ANSWER_MODEL,
            input_tokens=fresh,
            output_tokens=output,
            cache_read_input_tokens=cached,
            managed_session_id=run_id,
            event_id=order.step,
            markup=self.settings.billing.markup,
            summed=True,
        )
        status = run.get("status")
        ended: Outcome = (
            "done"
            if status == "completed"
            else "over_budget"
            if status == "incomplete"
            else "failed"
        )
        outcome = why or ended
        cost = RunCost(
            step=order.step,
            provider=model_provider(ANSWER_MODEL),
            model=ANSWER_MODEL,
            native_id=run_id,
            outcome=outcome,
            input_tokens=fresh,
            cached_tokens=cached,
            output_tokens=output,
            # With nothing reported the cost is unknown, so it counts as the most it can be.
            cost_usd=_spent(usage) or order.max_usd,
            cost_estimated=not _spent(usage),
            seconds=round(time.monotonic() - started, 1),
        )
        return Answer(outcome, _last_text(run), cost)

    async def _cancel(self, run_id: str) -> dict[str, JsonValue]:
        """Cancel, and try again while Google still counts the closed stream as attached."""
        for wait_s in (1, 2, 4, 8, 16):
            try:
                await self.transport.cancel(run_id)
                break
            except ProviderError as error:
                log.warning(
                    "github_reviews.cancel_refused",
                    run_id=run_id,
                    causes=backend_refusal_causes(error),
                )
                await asyncio.sleep(min(wait_s, self.poll_s))
        else:
            await self.transport.cancel(run_id)
        return await self.transport.get(run_id)


def _tokens(usage: Mapping[str, JsonValue]) -> tuple[int, int, int]:
    """New input, cached input and output with thinking; one not reported yet is 0."""

    def count(name: str) -> int:
        value = usage.get(name)
        return value if isinstance(value, int) else 0

    cached = count("total_cached_tokens")
    fresh = max(count("total_input_tokens") - cached, 0)
    return fresh, cached, count("total_output_tokens") + count("total_thought_tokens")


def _spent(usage: Mapping[str, JsonValue]) -> Decimal:
    price = provider_price_on(ANSWER_MODEL, datetime.now(UTC).date())
    assert price is not None, "the answer model has a price"
    fresh, cached, output = _tokens(usage)
    return (fresh * price.input + cached * price.cache_read + output * price.output) / Decimal(
        1_000_000
    )


def _last_text(run: Mapping[str, JsonValue]) -> str:
    """The run's last message."""
    steps = run.get("steps")
    for step in reversed(steps if isinstance(steps, list) else []):
        if not isinstance(step, dict) or step.get("type") != "model_output":
            continue
        content = step.get("content")
        texts = [
            str(part.get("text") or "")
            for part in (content if isinstance(content, list) else [])
            if isinstance(part, dict) and part.get("type") == "text"
        ]
        if any(texts):
            return "".join(texts)
    return ""
