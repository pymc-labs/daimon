"""Self-hosted replies end to end, in process.

Daimon's real turn path (admission, the self-hosted backend, the mux `selfhosted` driver over
HTTP) runs against a real `daimon-harness` on the pi loop, which reaches Daimon's real MCP
server. Only pi and the model gateway are scripted: pi by `apps/harness/tests/fake_pi.py`
(`E2E.pi.script`), the gateway by `FakeModelServer` (`E2E.gateway`). All three listen on
loopback and stop with the kit. The relay, journal, metering and catalog code are the real ones.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import sys
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager, nullcontext
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.mcp.tools._conversation_calls import journal_calls
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.channel_backend import record_born_backend
from daimon.core.config import DatabaseSettings, McpSettings, Settings
from daimon.core.confirmation import ConfirmationHook
from daimon.core.defaults.owned import owned_scope
from daimon.core.media.files import WorkspaceFile
from daimon.core.selfhosted_models import refresh_catalog
from daimon.core.stores import selfhosted_catalog, tenant_ledger, usage_events
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import Platform, Role, SelfHostedSetupRow, TenantLedgerRow
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.stores.selfhosted_resources import SelfHostedAgents, SelfHostedEnvironments
from daimon.core.stores.tenants import set_funding_mode
from daimon.core.stores.watches import live_conversation
from daimon.core.turn import steering
from daimon.core.turn.admission import admit
from daimon.core.turn.outcomes import drain_outcomes
from daimon.core.turn.prepare import bind_session_impl
from daimon.core.turn.run import RunOutcome, run_prepared_turn
from daimon.core.turn.runtimes import build_channel_runtime
from daimon.core.turn.selfhosted_late_usage import SelfhostedRereads
from daimon.core.turn_hold import RequesterOrg
from daimon.core.turn_origin import current_origin_id, turn_origin
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    make_tenant_config,
)
from daimon.testing.turn_fakes import (
    RecordingLifecycle,
    deps_for,
    recovery_lifecycle,
    reseed_user_message,
)
from daimon.testing.turn_leg import MUX_LEG
from daimon_harness import relay
from daimon_harness.pi_adapter import PiModelAdapter
from daimon_harness.pi_history import Entry, append_message
from daimon_harness.providers import load_registry
from daimon_harness.relay import provider_auth
from daimon_harness.service import create_app
from fastapi import FastAPI
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec, EnvironmentSpec, ToolSpec
from mux.testing.fake_model_server import FakeModelServer
from mux.testing.fake_model_server.runner import serve_app
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.requests import Request
from starlette.responses import Response

ROOT = Path(__file__).resolve().parents[2]
FAKE_PI = ROOT / "apps" / "harness" / "tests" / "fake_pi.py"
MODEL = "openrouter/m"
"""The model Daimon admits: model `m` of the harness's gateway preset, at the fake gateway."""
OTHER_MODEL = "openrouter/m2"
"""Another model the harness lists, at the same gateway and price."""
INPUT_USD, CACHED_USD, OUTPUT_USD = Decimal(2), Decimal("0.2"), Decimal(10)
"""What the harness lists the model at, USD per million tokens."""
MARKUP = Decimal("1.5")
PLATFORM: Platform = "slack"
WORKSPACE, CHANNEL, THREAD, PERSON = "T1", "C1", "1.0", "U1"
HARNESS_TOKEN = "e2e-harness-token"
TOKEN_ENV = "DAIMON_SELFHOSTED__HARNESS_TOKEN_E2E"
SIGNING = "offline-e2e-signing-material-32-bytes"
PROVIDERS = """[[provider]]
id = "openrouter"
base_url = "{url}/v1"
key_env = "E2E_GATEWAY_KEY"
price = "table"
[[provider.model]]
id = "m"
supports = ["tools"]
price = {{ input = "2", cache_read = "0.2", output = "10", as_of = "2026-12-01" }}
[[provider.model]]
id = "m2"
supports = ["tools"]
price = {{ input = "2", output = "10", as_of = "2026-12-01" }}
"""

type Step = dict[str, Any]
type CallNext = Callable[[Request], Awaitable[Response]]
type Fault = Callable[[Request, CallNext], Awaitable[Response]]
# pi's steps (`fake_pi.py`): it reads the prompt, asks the gateway through the relay, streams
# the answer and writes its session.
PROMPT: Step = {"expect": "prompt"}
ASK: Step = {"request": {"body": {"messages": [{"role": "user", "content": "{prompt}"}]}}}
SETTLED: Step = {"emit": {"type": "agent_settled"}}


def answer(text: str) -> list[Step]:
    """pi's events for one assistant message, and its session as it stands after."""
    message: Entry = {"role": "assistant", "content": [{"type": "text", "text": text}]}
    asked: Entry = {"role": "user", "content": [{"type": "text", "text": "{prompt}"}]}
    header: JsonValue = {"type": "session", "version": 3, "id": "s1", "cwd": "/work"}
    return [
        {"emit": {"type": "message_start", "message": {"role": "assistant", "content": []}}},
        {
            "emit": {
                "type": "message_update",
                "assistantMessageEvent": {"type": "text_delta", "delta": text},
            }
        },
        {"emit": {"type": "message_end", "message": {**message, "stopReason": "stop"}}},
        {"write_session": append_message(append_message([header], asked), message)},
    ]


def asking(call: Entry) -> Step:
    """pi's session as it stands when `call` asks: the prompt and the call."""
    header: JsonValue = {"type": "session", "version": 3, "id": "s1", "cwd": "/work"}
    asked: Entry = {"role": "user", "content": [{"type": "text", "text": "{prompt}"}]}
    part = {"type": "toolCall", **call, "id": call["call_id"]}
    entries = append_message([header], asked)
    return {"write_session": append_message(entries, {"role": "assistant", "content": [part]})}


def replying(text: str, *, stream: bool = False) -> list[Step]:
    """pi's whole run for a plain reply: the prompt, one gateway request, the answer."""
    ask = {"request": {"body": {**ASK["request"]["body"], "stream": True}}} if stream else ASK
    return [PROMPT, ask, *answer(text), SETTLED]


class Pi:
    """The scripted pi: every pi process the harness starts runs `script`'s steps."""

    def __init__(self, directory: Path) -> None:
        directory.mkdir(parents=True)
        self.directory = directory
        self.binary = directory / "fake-pi"
        self.binary.write_text(f"#!{sys.executable}\n" + FAKE_PI.read_text())
        self.binary.chmod(0o755)

    def script(self, steps: Sequence[Step]) -> None:
        (self.directory / "fake_pi.json").write_text(json.dumps(list(steps)))

    def records(self, kind: str) -> list[Any]:
        """What pi logged: `start` (how each process began) or `command` (each one read)."""
        log = self.directory / "fake_pi.log"
        lines = log.read_text().splitlines() if log.exists() else []
        return [record[kind] for line in lines if kind in (record := json.loads(line))]


class _NoAnthropic:
    def __getattr__(self, name: str) -> object:
        raise AssertionError(f"a self-hosted reply reached Anthropic: {name}")


@dataclass
class Reply:
    outcome: RunOutcome
    lifecycle: RecordingLifecycle

    @property
    def text(self) -> str:
        return str(self.outcome.state.content)


@dataclass
class E2E:
    """A prepaid team whose own agent runs `MODEL` on the harness, and the services it uses."""

    sessionmaker: async_sessionmaker[AsyncSession]
    deps: Any
    settings: Settings
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    gateway: FakeModelServer
    pi: Pi
    home: Path
    harness_port: int
    agent_id: str = ""
    """The team's own agent, as `daimon selfhosted init` records it."""
    harness: AsyncExitStack | None = None
    steering: steering.Reply | None = None
    """The running reply's steering, set when `reply` starts it."""
    fault: Fault | None = None
    """Answers a request in the harness's place, as a proxy or a failing harness would."""

    async def start_harness(self) -> None:
        """The harness on its home and port; a second start is a restart."""
        await self.stop_harness()
        self.harness = AsyncExitStack()
        app = self.app()
        app.middleware("http")(self._faulty)
        await self.harness.enter_async_context(serve_app(app, port=self.harness_port))

    def app(self) -> FastAPI:
        """A harness on `home`, not started."""
        registry = load_registry(os.environ)
        auth = provider_auth(registry, os.environ)
        loop = PiModelAdapter(registry, auth, str(self.pi.binary), self.home.parent / "pi", None, 2)
        return create_app(home=self.home, token=HARNESS_TOKEN, adapter=loop)

    async def _faulty(self, request: Request, call_next: CallNext) -> Response:
        return await (self.fault(request, call_next) if self.fault else call_next(request))

    async def stop_harness(self) -> None:
        if self.harness is not None:
            await self.harness.aclose()
            self.harness = None

    async def reply(
        self,
        text: str,
        *,
        confirm: ConfirmationHook | None = None,
        cancel: asyncio.Event | None = None,
        files: Sequence[WorkspaceFile] = (),
        thread: str = THREAD,
        origin: bool = True,
        lifecycle: RecordingLifecycle | None = None,
        wake: str | None = None,
    ) -> Reply:
        """The person's message in `thread` through admission, the session and the turn; its
        reply. `confirm` decides approvals; `files` go into the workspace. Unless the caller opened
        one, the turn's origin is registered around it as a chat adapter does; `origin=False`
        registers none, as a Discord wizard's submit. `wake` names what started the turn when no
        person did."""
        admitted = await admit(
            self.deps,
            origin=wake or "chat",
            attended=False if wake else None,
            tenant_id=self.tenant_id,
            requester_org=RequesterOrg.HOST,
            platform=PLATFORM,
            external_user_id=PERSON,
            channel_id=CHANNEL,
            thread_id=thread,
            now=datetime.now(UTC),
        )
        prepared = await bind_session_impl(
            self.deps,
            admitted,
            tenant_id=self.tenant_id,
            platform=PLATFORM,
            external_user_id=PERSON,
            thread_id=thread,
            session_account_id=self.account_id,
            reuse_existing=True,
        )
        self.steering = steering.begin()
        if lifecycle is None:
            lifecycle = RecordingLifecycle()
        admission = prepared.admission
        registered = turn_origin(
            self.sessionmaker,
            tenant_id=self.tenant_id,
            account_id=admission.account_id,
            platform=PLATFORM,
            parent_channel_id=CHANNEL,
            thread_id=thread,
            responder_ma_agent_id=admission.agent.id,
            responder_name=admission.config.agent_name or admission.agent.id,
            role=Role.USER,  # as the origin a turn without one gets (`provider_origin`)
            sender_foreign=admission.hold is not None and admission.hold.client,
            shared_channel=admission.shared_channel,
            platform_channel_id=CHANNEL,
        )
        async with registered if origin and current_origin_id.get() is None else nullcontext():
            outcome = await run_prepared_turn(
                self.deps,
                prepared,
                tenant_id=self.tenant_id,
                platform=PLATFORM,
                thread_id=thread,
                external_user_id=PERSON,
                user_message=text,
                lifecycle=lifecycle,
                cancel=cancel or asyncio.Event(),
                reseed_user_message=reseed_user_message,
                recovery_lifecycle=recovery_lifecycle,
                render_interval_s=0.01,
                confirm_write=confirm,
                workspace_files=files,
            )
        await drain_outcomes()
        return Reply(outcome, lifecycle)

    async def assert_answered_by(self, agent_id: str, thread: str = THREAD) -> None:
        """Approved-call checks and watches find `agent_id`'s own conversation in `thread`."""
        origin = SimpleNamespace(
            platform=PLATFORM,
            parent_channel_id=CHANNEL,
            session_thread_id=thread,
            responder_ma_agent_id=agent_id,
        )
        auth = SimpleNamespace(
            tenant_id=self.tenant_id, account_id=self.account_id, slack_turn_context_id=None
        )
        runtime = SimpleNamespace(session_factory=self.sessionmaker)
        calls = await journal_calls(cast(Any, runtime), cast(Any, auth), cast(Any, origin))
        async with self.sessionmaker() as db:
            live = await live_conversation(
                db,
                tenant_id=self.tenant_id,
                platform=PLATFORM,
                channel_id=CHANNEL,
                thread_id=thread,
                account_id=self.account_id,
                agent_id=agent_id,
            )
        assert calls is not None and live is not None and live.selfhosted, (calls, live)
        assert live.session_id == calls.session_id

    async def late_usage(self) -> None:
        """Usage reported after a reply, billed as the scheduler bills it: the harness's
        lookups finish, then one pass of re-reads runs."""
        await asyncio.gather(*relay.lookups.values())
        rereads = SelfhostedRereads(delays_s=(0.0,), take_after=timedelta(0))
        await rereads.run(self.sessionmaker, markup=MARKUP, now=datetime.now(UTC))
        await rereads.wait()

    async def ledger(self) -> list[TenantLedgerRow]:
        """The team's ledger after its opening credit."""
        async with self.sessionmaker() as db:
            rows = await tenant_ledger.list_for_tenant(db, tenant_id=self.tenant_id)
        return [row for row in rows if row.reason != "manual_credit"]

    async def estimated(self) -> bool:
        """Whether the team's spend holds an estimate."""
        async with self.sessionmaker() as db:
            since = datetime(2000, 1, 1, tzinfo=UTC)
            return await usage_events.estimated_in_tenant_since(
                db, tenant_id=self.tenant_id, since=since
            )

    async def paid(self) -> Decimal:
        return -sum((row.delta_usd for row in await self.ledger()), Decimal(0))


def cost(input_tokens: int, output_tokens: int, cached: int = 0) -> Decimal:
    """What a request costs at the listed price, `cached` of its input read from the cache,
    before the markup."""
    fresh = (input_tokens - cached) * INPUT_USD
    return (fresh + cached * CACHED_USD + output_tokens * OUTPUT_USD) / 1_000_000


@contextmanager
def _reserved_port() -> Iterator[int]:
    """A free loopback port. On Linux no other socket is given it before its server listens."""
    with socket.socket() as reserved:
        reserved.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)  # shared with `serve_app`
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
        if sys.platform != "linux":
            reserved.close()  # elsewhere a held port refuses the server too
        yield port


@asynccontextmanager
async def selfhosted_e2e(
    sm: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    platform: Platform = PLATFORM,
    workspace_id: str = WORKSPACE,
    person: str = PERSON,
    claude: Callable[[uuid.UUID, str], Any] | None = None,
) -> AsyncIterator[E2E]:
    """The gateway, Daimon's MCP server and the harness on loopback, and a team on `platform`
    set up as `daimon selfhosted init` leaves it, its catalog read from the harness. `person`
    is the member's id on `platform`. `claude` makes the client for a team with an agent of
    Claude's, from the team and Daimon's address; without it nothing may reach Claude."""
    with _reserved_port() as mcp_port, _reserved_port() as harness_port:
        async with _on_ports(
            sm,
            tmp_path,
            monkeypatch,
            platform,
            workspace_id,
            person,
            mcp_port,
            harness_port,
            claude,
        ) as kit:
            yield kit


@asynccontextmanager
async def _on_ports(
    sm: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    platform: Platform,
    workspace_id: str,
    person: str,
    mcp_port: int,
    harness_port: int,
    claude: Callable[[uuid.UUID, str], Any] | None,
) -> AsyncIterator[E2E]:
    database_url = os.environ["DAIMON_DATABASE__TEST_URL"]
    mcp = McpSettings.model_validate(
        {"public_url": f"http://127.0.0.1:{mcp_port}/mcp", "jwt_secret": SIGNING}
    )
    harness_url = f"http://127.0.0.1:{harness_port}"
    providers = tmp_path / "providers.toml"
    pi = Pi(tmp_path / "bin")
    for name in ("ANTHROPIC_API_KEY", "DAIMON_ANTHROPIC__API_KEY", "OPENAI_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    for name, value in {
        "DAIMON_DATABASE__URL": database_url,
        "DAIMON_MCP__PUBLIC_URL": str(mcp.public_url),
        "DAIMON_MCP__JWT_SECRET": SIGNING,
        TOKEN_ENV: HARNESS_TOKEN,
        "HARNESS_TEST_MODE": "1",
        "HARNESS_LOOP": "pi",
        "HARNESS_PROVIDERS_FILE": str(providers),
        "HARNESS_CONFIRM_TOOLS": "",
        "E2E_GATEWAY_KEY": "sk-e2e-gateway-key",
    }.items():
        monkeypatch.setenv(name, value)
    async with sm() as db, db.begin():
        tenant = await make_tenant(db, platform=platform, workspace_id=workspace_id)
        account = await make_account(db, tenant=tenant)
        await make_platform_principal(
            db, tenant=tenant, account=account, platform=platform, external_id=person
        )
        await make_tenant_config(db, tenant=tenant, agent_name="e2e", environment_name="e2e")
        await set_funding_mode(db, tenant_id=tenant.id, funding_mode="prepaid")
        await set_access_policy(
            db,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(enabled_backends=("anthropic", "selfhosted")),
        )
        await tenant_ledger.insert_entry(
            db,
            tenant_id=tenant.id,
            delta_usd=Decimal(10),
            reason="manual_credit",
            idempotency_key=f"e2e-credit-{tenant.id}",
        )
    scope = owned_scope(tenant.id, None)
    agent = await SelfHostedAgents(sm).create(
        scope,
        AgentSpec(
            name="e2e",
            model=ModelRef(provider="selfhosted", id=MODEL),
            tools=(ToolSpec(name="write", kind="builtin", permission="ask"),),
        ),
        key="e2e-agent",
    )
    environment = await SelfHostedEnvironments(sm).create(
        scope,
        EnvironmentSpec(
            name="e2e",
            execution="self_hosted",
            native_config=ExtensionConfig(
                namespace="selfhosted.environment",
                version=1,
                value={
                    "harness_url": harness_url,
                    "auth_mode": "bearer_env",
                    "auth_ref": TOKEN_ENV,
                    "allow_insecure_http": True,
                },
            ),
        ),
        key="e2e-environment",
    )
    setup = SelfHostedSetupRow(
        tenant_id=tenant.id,
        environment_id=environment.ref.id,
        agent_id=agent.ref.id,
        harness_origin=harness_url,
        auth_ref=TOKEN_ENV,
        default_model=MODEL,
    )
    async with sm() as db, db.begin():
        await selfhosted_catalog.upsert_setup(db, setup)
        # The team's own agent runs on the harness wherever it answers; no channel names it.
        await record_born_backend(
            db,
            tenant_id=tenant.id,
            record_id=agent.ref.id,
            agent_name="e2e",
            provider="selfhosted",
            model=MODEL,
        )
    anthropic = cast(
        "AsyncAnthropic",
        claude(tenant.id, str(mcp.public_url)) if claude is not None else _NoAnthropic(),
    )
    deps = replace(
        deps_for(None, sm, leg=MUX_LEG),
        anthropic=anthropic,
        public_url=str(mcp.public_url),
        mcp=mcp,
        markup=MARKUP,
        defaults_root=ROOT / "defaults",
        state_store=PostgresStateStore(sm),
        turn_runtimes={},
        turn_runtime_factory=build_channel_runtime,
    )
    gateway = FakeModelServer()
    settings = Settings(
        database=DatabaseSettings.model_validate({"url": database_url}),
        mcp=mcp,
        _env_file=None,  # pyright: ignore[reportCallIssue] -- BaseSettings admission argument
    )
    mcp_app = create_mcp_app(settings=settings, sessionmaker=sm, anthropic=anthropic)
    async with AsyncExitStack() as stack:
        gateway_url = await stack.enter_async_context(serve_app(gateway))
        providers.write_text(PROVIDERS.format(url=gateway_url))
        await stack.enter_async_context(serve_app(mcp_app, port=mcp_port))
        home = tmp_path / "home"
        kit = E2E(
            sm, deps, settings, tenant.id, account.id, gateway, pi, home, harness_port, agent.ref.id
        )
        stack.push_async_callback(kit.stop_harness)
        await kit.start_harness()
        async with httpx.AsyncClient() as http:
            listed = await refresh_catalog(
                sm, setup, http=http, environ=os.environ, now=datetime.now(UTC)
            )
        assert listed, "the harness lists the gateway's model"
        yield kit
