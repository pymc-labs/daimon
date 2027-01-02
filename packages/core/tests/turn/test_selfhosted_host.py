"""Real self-hosted host turns, with a C3 HTTP fake and fenced persistence."""

from __future__ import annotations

import asyncio
import json
import ssl
import uuid
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import cast

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import owner_turn_scope
from daimon.core.pricing import ProviderPrice
from daimon.core.shared_threads import count_recent_shared_threads, shared_owner
from daimon.core.turn import selfhosted_host, selfhosted_state
from daimon.core.turn.continuity_decision import ContinuityDecision
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.host_spend_cap import SpendGuard
from daimon.core.turn.notices import (
    RefusalNouns,
    admission_refusal_text,
    render_termination_notice,
)
from daimon.core.turn.prepare import ProviderPreparationRequest, bind_session_impl
from daimon.core.turn.run import run_prepared_turn
from daimon.core.turn.selfhosted_host import SelfHostedHostRuntime, prepare_selfhosted
from daimon.core.turn_hold import TurnHold
from daimon.testing.builders import new_agent_file
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent
from daimon.testing.turn_fakes import RecordingLifecycle, deps_for
from daimon.testing.turn_leg import MUX_LEG
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.ids import ModelRef, ResourceRef, Revision, ThreadRef
from mux.contracts.ports import Agents, Environments
from mux.contracts.resources import Agent, AgentSpec, Environment, EnvironmentSpec, SessionSpec
from mux.drivers.selfhosted.transport import DirectTransport
from mux.errors import ScopeViolation
from mux.state.lease import Slot
from mux.state.memory import MemoryStateStore
from mux.state.store import StateStore
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response

from ._room_grant import with_room_grant
from .conformance_support import ACCOUNT, TENANT, admission, patch_hosted
from .hold_race_support import refuses_a_hold_that_changes_once_the_runtime_is_built
from .test_provider_dispatch import SCOPE


def _records_only_anthropic() -> AsyncAnthropic:
    """An install with a key whose Managed Agents serve empty agent and skill lists, nothing else.

    A self-hosted reply on a keyed install reads the skill library a Claude reply reads."""
    records = MARouter()
    records.add_agent_list()
    records.add("GET", r"/v1/skills", lambda _r, _m: list_response([]))
    return build_fake_anthropic(records.dispatch)


PROFILE = "selfhosted.loop"
BASE = admission().backend_revision
REVISION = ConfigRevision.create(
    BASE.channel,
    1,
    resolve_default(BackendConfig(backend="selfhosted", profile=PROFILE, model="gpt-6-luna")),
)
SHARED = ConfigRevision.create(
    BASE.channel,
    2,
    resolve_default(
        BackendConfig(
            backend="selfhosted", profile=PROFILE, model="gpt-6-luna", thread_mode="shared"
        )
    ),
)
OWNER = shared_owner(Slot(thread=ThreadRef(channel=BASE.channel, thread_id="thread")))
OWNER_SCOPE = owner_turn_scope(SCOPE, str(OWNER))
BOB = uuid.UUID(int=4406)


class Wire:
    def __init__(self):
        self.events = []
        self.turns = {}
        self.posts = 0
        self.served: list[int] = []  # the seq of every event a replay handed back
        self.unmatched_start = False
        self.pending_checkpoint_warning = False
        self.capabilities: list[str] = []
        self.intercept = None

    def handle(self, request):
        assert request.headers["authorization"] == "Bearer offline"
        if self.intercept is not None and (scripted := self.intercept(request)) is not None:
            return scripted
        if request.url.path == "/v0/healthz":
            return httpx.Response(200, json={"version": "test", "capabilities": self.capabilities})
        if request.method == "GET":
            after = int(
                request.url.params.get("replay_after_seq", request.url.params.get("after_seq", "0"))
            )
            # As the harness does: each session has its own log, numbered from 1.
            session_id = request.url.path.split("/")[3]
            events = [e for e in self._log(session_id) if e["seq"] > after]
            self.served.extend(e["seq"] for e in events)
            return httpx.Response(200, json={"events": events, "complete": True})
        body = json.loads(request.content)
        if body["idempotency_key"] not in self.turns:
            self.turns[body["idempotency_key"]] = body
            self.posts += 1
            events = [
                ("status_running", {}),
                (
                    "usage",
                    {
                        "request_id": f"request-{self.posts}",
                        "model": "gpt-6-luna",
                        "input_tokens": 10,
                        "cached_input_tokens": 0,
                        "output_tokens": 5,
                        "reasoning_tokens": 0,
                    },
                ),
                (
                    "agent_message",
                    {
                        "message_id": f"message-{self.posts}",
                        "parts": [{"type": "text", "text": f"answer {self.posts}"}],
                    },
                ),
                ("turn_ended", {"outcome": "completed"}),
            ]
            if self.unmatched_start:
                events[1] = (
                    "model_request_started",
                    {"request_id": f"request-{self.posts}", "model": "gpt-6-luna"},
                )
                events[-1] = ("turn_ended", {"outcome": "interrupted"})
            if self.pending_checkpoint_warning:
                events.insert(
                    0,
                    (
                        "checkpoint_warning",
                        {"message": "Recent messages and files may be lost after a restart."},
                    ),
                )
                self.pending_checkpoint_warning = False
            for kind, data in events:
                self.events.append(
                    dict(
                        seq=len(self._log(body["session_id"])) + 1,
                        session_id=body["session_id"],
                        turn_id=body["turn_id"],
                        at=datetime.now(UTC).isoformat(),
                        type=kind,
                        data=data,
                    )
                )
        return httpx.Response(202, json={"accepted": True, "turn_id": body["turn_id"]})

    def _log(self, session_id):
        return [e for e in self.events if e["session_id"] == session_id]


def append_message_deltas(wire, count):
    template = wire.events[0]
    for _ in range(count):
        wire.events.append(
            {
                **template,
                "seq": len(wire.events) + 1,
                "type": "agent_message_delta",
                "data": {"message_id": "long-message", "text": "x"},
            }
        )


class Resources:
    """Every value set stays retrievable by its ref, as a replaced provider resource does."""

    def __init__(self, value):
        self.known = {}
        self.value = value

    @property
    def value(self):
        return self._value

    @value.setter
    def value(self, value):
        self._value = value
        self.known.setdefault(value.ref, value)

    async def retrieve(self, scope, ref):
        assert scope in (SCOPE, OWNER_SCOPE) and ref in self.known
        return self.value if ref == self.value.ref else self.known[ref]


@pytest.fixture
def pinned_leg():
    """The leg `composed` builds on: mux here."""
    return MUX_LEG


@pytest.fixture(params=["memory", "postgres"])
async def composed(request, db_committing_engine, db_clean, monkeypatch, pinned_leg):
    from daimon.core.stores.mux_state import PostgresStateStore
    from daimon.testing.factories import make_tenant
    from sqlalchemy.ext.asyncio import async_sessionmaker

    db_session_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)

    async with db_session_factory() as db, db.begin():
        await make_tenant(db, id=TENANT, platform="slack")
    store = (
        MemoryStateStore() if request.param == "memory" else PostgresStateStore(db_session_factory)
    )
    wire = Wire()
    observations = []

    async def record(**kwargs):
        observations.append(kwargs)
        return False

    monkeypatch.setattr(selfhosted_host, "record_provider_usage", record)

    def ref(kind):
        return ResourceRef(
            id="native-" + kind,
            kind=kind,
            provider="selfhosted",
            account_scope_id=str(TENANT),
            tenant_id=SCOPE.tenant_id,
            account_id=None,
        )

    agents = cast(
        Agents,
        Resources(
            Agent(
                ref=ref("agent"),
                revision=Revision(local=1),
                created_at=datetime.now(UTC),
                spec=AgentSpec(name="test", model=ModelRef(provider="selfhosted", id="gpt-6-luna")),
            )
        ),
    )
    environments = cast(
        Environments,
        Resources(
            Environment(
                ref=ref("environment"),
                revision=Revision(local=1),
                created_at=datetime.now(UTC),
                spec=EnvironmentSpec(name="test", execution="self_hosted"),
            )
        ),
    )

    async def plan(preparation):
        return SessionSpec(
            agent=ref("agent"),
            agent_revision=Revision(local=1),
            environment=ref("environment"),
            config_revision=preparation.admission.backend_revision.local,
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(wire.handle)) as client:
        runtime = SelfHostedHostRuntime(
            transport_factory=lambda config, scope: DirectTransport(
                client, base_url="https://harness", token="offline"
            ),
            journal=None,
            usage_store=None,
            account_scope_id=str(TENANT),
            session_plan=plan,
            authorization=lambda scope, kind, id_: scope in (SCOPE, OWNER_SCOPE),
            model="gpt-6-luna",
            hosts=None,
            price=ProviderPrice(
                provider="selfhosted",
                model="gpt-6-luna",
                checked_on=date(2026, 1, 1),
                input=Decimal(2),
                output=Decimal(10),
                cache_read=Decimal("0.5"),
            ),
            infrastructure_usd=Decimal(0),
            agents=agents,
            environments=environments,
        )
        deps = replace(
            deps_for(None, db_session_factory, leg=pinned_leg),
            state_store=store,
            turn_runtimes={PROFILE: runtime},
        )
        request = ProviderPreparationRequest(
            deps,
            # The channel's self-hosted pin answers with the setup's record `test`, as
            # admission names it: by the record's own id.
            replace(
                admission(),
                backend_revision=REVISION,
                agent=ma_agent(id="sh_agent_test"),
                selfhosted_harness_id="sh_agent_test",
            ),
            SCOPE,
            TENANT,
            "slack",
            "caller",
            "thread",
            ACCOUNT,
            True,
            cast(object, None),
            None,
            datetime.now(UTC) + timedelta(seconds=20),
            lambda: datetime.now(UTC),
        )
        yield request, wire, store, observations


async def test_an_unadmitted_cache_write_bills_at_the_input_rate_not_pending(composed):
    """An eval arm's runtime records without an admission: its price lists no cache-write
    rate, so a cache write bills as input, as a deployment's turn does."""
    from mux.contracts.usage import UsageObservation

    request, _, _, observations = composed
    prepared = await prepare_selfhosted(request)
    await prepared._record(
        observation=UsageObservation(
            id="r1", revision=2, session=prepared.session_ref, grain="model_request",
            basis="increment", completeness="measured", input_tokens=10, input_cached_tokens=0,
            input_cache_write_tokens=4, output_tokens=1, observed_at=datetime.now(UTC),
            model=ModelRef(provider="selfhosted", id="gpt-6-luna"),
        )
    )  # fmt: skip
    (row,) = observations
    assert row["provider_price"].cache_write == Decimal(2), "billed at the input rate"


async def test_a_held_admission_prepares_without_io(composed):
    """The hold travels on the turn's minted credential (`mint_turn_mcp_authorization`)."""
    request, wire, _, _ = composed
    held = TurnHold(platform="slack", channel_id="C-SYN-1", client=True)
    request = replace(request, admission=replace(request.admission, hold=held))

    prepared = await prepare_selfhosted(request)

    assert prepared.session_ref is not None, "a held turn prepares its session"
    assert wire.posts == 0 and wire.turns == {}, "preparation sends nothing"


@pytest.mark.parametrize(
    "gate",
    [{"asks_before_publishing": True}, {"daimon_rule_tools": frozenset({"get_session"})}],
    ids=["publishing", "rules"],
)
async def test_publishing_and_rule_asks_prepare_for_host_approval(composed, gate):
    """The harness pauses those calls (`host_tool_policy`); admission no longer refuses."""
    request, wire, _, _ = composed
    request = replace(request, admission=replace(request.admission, **gate))

    prepared = await prepare_selfhosted(request)

    assert prepared.session_ref is not None
    assert wire.posts == 0


def shared_request(request, account):
    """`request` from `account` in the shared thread, which runs as the thread's owner."""
    asker = SCOPE.model_copy(update={"account_id": str(account)})
    shared = replace(
        request.admission, backend_revision=SHARED, account_id=account, shared_owner=OWNER
    )
    return replace(request, admission=shared, scope=asker, session_account_id=OWNER)


async def test_a_shared_thread_serves_a_second_person_from_the_owner_session(composed):
    request, wire, store, _ = composed
    first = await prepare_selfhosted(shared_request(request, ACCOUNT))
    second = await prepare_selfhosted(shared_request(request, BOB))

    assert first.session_ref == second.session_ref and second.reused
    assert first.session_ref.account_id == str(OWNER), "the session is the thread's own"
    assert second._scope == OWNER_SCOPE  # pyright: ignore[reportPrivateUsage]
    binding = await store.get_binding(
        Slot(thread=ThreadRef(channel=BASE.channel, thread_id="thread"))
    )
    assert binding is not None and binding.id == str(OWNER)
    assert binding.legacy_account_id is None
    from daimon.core.stores.mux_state import PostgresStateStore

    if isinstance(store, PostgresStateStore):
        async with request.deps.sessionmaker() as session:
            assert (
                await count_recent_shared_threads(
                    session,
                    tenant_id=TENANT,
                    agent_id=request.admission.agent.id,
                    since=datetime.now(UTC) - timedelta(days=30),
                )
                == 1
            )
    assert wire.posts == 0


async def test_a_second_person_runs_a_real_turn_in_the_shared_thread(composed):
    from daimon.core.turn.outcomes import drain_outcomes

    request, wire, store, _ = composed
    for index, (account, user) in enumerate(((ACCOUNT, "alice"), (BOB, "bob"))):
        asked = shared_request(request, account)
        prepared = await bind_session_impl(
            asked.deps,
            asked.admission,
            tenant_id=TENANT,
            platform="slack",
            external_user_id=user,
            thread_id="thread",
            session_account_id=OWNER,
            reuse_existing=True,
        )
        assert prepared.session_ref.account_id == str(OWNER)

        async def reseed():
            return "question"

        outcome = await run_prepared_turn(
            asked.deps,
            prepared,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id=user,
            user_message=f"question {index}",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            render_interval_s=0.01,
            operation_key=f"shared-{index}",
        )
        await drain_outcomes()
        assert outcome.state.error is None, outcome.state.error
    assert wire.posts == 2 and len({t["session_id"] for t in wire.turns.values()}) == 1
    # The harness replays no person's message; a move or hand-over reads the host's record.
    from daimon.core.turn.replace_binding import read_turns

    binding = await store.get_binding(
        Slot(thread=ThreadRef(channel=BASE.channel, thread_id="thread"))
    )
    assert binding is not None
    runtime = request.deps.turn_runtimes[PROFILE]
    old = selfhosted_host._old_session(runtime, SHARED, SCOPE, binding, store)  # pyright: ignore[reportPrivateUsage]
    conversation = await read_turns(OWNER_SCOPE, old)
    assert conversation is not None
    turns = [(turn.role, turn.text) for turn in conversation.turns]
    assert [role for role, _ in turns] == ["user", "agent", "user", "agent"]
    assert "question 0" in turns[0][1] and "question 1" in turns[2][1]
    assert turns[1][1] == "answer 1" and turns[3][1] == "answer 2"


async def test_a_non_owner_cannot_reach_the_owners_session_or_its_checkpoint(composed):
    """The harness keys checkpoints by session: no other scope reads or restores it."""
    request, _, store, _ = composed
    own = await prepare_selfhosted(request)
    shared = await prepare_selfhosted(shared_request(request, BOB))
    assert shared.session_ref != own.session_ref, "a shared thread never adopts a private session"

    slot = Slot(
        thread=ThreadRef(channel=BASE.channel, thread_id="thread"), account_id=SCOPE.account_id
    )
    binding = await store.get_binding(slot)
    runtime = request.deps.turn_runtimes[PROFILE]
    bob = SCOPE.model_copy(update={"account_id": str(BOB)})
    for scope in (bob, OWNER_SCOPE):
        backend = selfhosted_host.driver(runtime, REVISION, scope, binding, store=store)
        for ref in (
            own.session_ref,
            own.session_ref.model_copy(update={"account_id": scope.account_id}),
        ):
            with pytest.raises(ScopeViolation):
                await backend.sessions.retrieve(scope, ref)


async def test_prepare_reuses_same_tenant_bound_session_without_a_turn(composed):
    request, wire, _, _ = composed
    first = await prepare_selfhosted(request)
    second = await prepare_selfhosted(request)
    assert first.session_ref == second.session_ref
    assert not first.reused and second.reused
    assert wire.posts == 0


@pytest.mark.parametrize("recorded", ["another-agent", None], ids=["changed", "pre-change"])
async def test_selfhosted_checks_recorded_answer_before_native_session_reuse(composed, recorded):
    request, _, store, _ = composed
    request = replace(request, continuity_decision=ContinuityDecision("space", True))
    first = await prepare_selfhosted(request)
    slot = Slot(
        thread=ThreadRef(channel=BASE.channel, thread_id="thread"), account_id=SCOPE.account_id
    )
    old = await store.get_binding(slot)
    assert old is not None
    refs = {**old.native_refs}
    if recorded is None:
        refs.pop("answers")
    else:
        refs["answers"] = recorded
    await store.put_binding(
        old.model_copy(update={"native_refs": refs, "generation": old.generation + 1}),
        expected_generation=old.generation,
    )
    next_turn = await prepare_selfhosted(request)
    assert next_turn.session_ref != first.session_ref
    from daimon.core.stores.agent_notices import take_agent_notices
    from daimon.core.turn.agent_notices import RESPONDER_CHANGED_NOTICE

    async with request.deps.sessionmaker.begin() as session:
        notices = await take_agent_notices(
            session,
            tenant_id=request.tenant_id,
            platform=request.platform,
            thread_id=request.thread_id,
            agent_id=request.admission.agent.id,
            since=datetime.now(UTC) - timedelta(days=1),
        )
    assert notices == ([RESPONDER_CHANGED_NOTICE] if recorded is not None else [])
    assert next_turn.continuity.clean_start
    assert not next_turn.continuity.user_prefix and not next_turn.continuity.files


AGENT_SERVER_BUSY = "Daimon's agent server is busy with other conversations."
AGENT_SERVER_DOWN = "Daimon's agent server isn't available right now."
CERTIFICATE_NOTICE = (
    "Daimon can't verify the certificate of a server this agent needs.",
    "Ask whoever runs Daimon to fix that certificate.",
)


@pytest.mark.parametrize(
    ("reply", "cause", "title", "next_step"),
    [
        ("pool_full", "provider_busy", AGENT_SERVER_BUSY, "Try again in a minute."),
        ("pool_start_failed", "harness_unreachable", AGENT_SERVER_DOWN, "Try again in a minute."),
        ("down", "harness_unreachable", AGENT_SERVER_DOWN, "Try again in a minute."),
        ("certificate", "certificate_unverified", *CERTIFICATE_NOTICE),
    ],
)
@pytest.mark.parametrize("composed", ["postgres"], indirect=True)
async def test_a_harness_that_cannot_serve_reads_the_same_in_a_new_and_an_old_thread(
    composed, reply, cause, title, next_step
):
    """An old thread's session is read before the reply starts, a new one's as it starts."""
    request, wire, _, _ = composed
    calls = []

    def refuse(call):
        calls.append(call)
        if reply == "down":
            raise httpx.ConnectError("down", request=call)
        if reply == "certificate":
            raise httpx.ConnectError("tls", request=call) from ssl.SSLCertVerificationError("bad")
        return httpx.Response(503, json={"detail": reply}, headers={"Retry-After": "0"})

    wire.intercept = refuse
    notice = await failed_reply(request)
    assert (notice.title, notice.next_step) == (title, next_step)
    assert wire.posts == 0
    assert reply != "certificate" or len(calls) == 1, "no retry verifies a certificate"

    wire.intercept = None
    await prepare_selfhosted(request)
    wire.intercept = refuse
    with pytest.raises(AdmissionDenied) as denied:
        await prepare_selfhosted(request)
    assert (denied.value.cause, denied.value.provider) == (cause, "selfhosted")
    text = admission_refusal_text(
        denied.value.reason,
        RefusalNouns.for_caller(None),
        cause=denied.value.cause,
        provider=denied.value.provider,
    )
    assert text == f"{title}\n\n{next_step}"


async def failed_reply(request):
    """The person's reply in a new thread, which fails: its notice, and why it ended."""
    from daimon.core.turn.outcomes import drain_outcomes

    prepared = await bind_session_impl(
        request.deps,
        request.admission,
        tenant_id=TENANT,
        platform="slack",
        external_user_id="caller",
        thread_id="thread",
        session_account_id=ACCOUNT,
        reuse_existing=True,
    )

    async def reseed():
        return "question"

    lifecycle = RecordingLifecycle()
    await run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="caller",
        user_message="question",
        lifecycle=lifecycle,
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        render_interval_s=0.01,
    )
    await drain_outcomes()
    [(state, error)] = lifecycle.terminal_failures
    return render_termination_notice(state.termination, state=state, error=error)


@pytest.mark.parametrize("composed", ["postgres"], indirect=True)
async def test_a_reply_stopped_at_its_spend_limit_says_so(composed):
    request, _, _, _ = composed
    # 15 tokens at $10,000/M is 15 cents, past the limit; the wire has the whole turn at once.
    rate = Decimal(10_000)
    price = ProviderPrice("selfhosted", "gpt-6-luna", date(2020, 1, 1), rate, rate, rate)
    told: list[str] = []

    async def notify():
        told.append("notified")

    guard = SpendGuard(limit_cents=5, price=price, notify=notify, provider="selfhosted")
    runtime = replace(request.deps.turn_runtimes[PROFILE], spend_guard=guard)
    deps = replace(request.deps, turn_runtimes={PROFILE: runtime})
    notice = await failed_reply(replace(request, deps=deps))
    assert notice.title == "This reply passed its $0.05 spend limit, so Daimon stopped it."
    assert (
        notice.next_step == "Ask whoever runs Daimon to raise the limit, or ask for less at once."
    )
    assert told == ["notified"], "the agent hears it too"


async def test_selfhosted_room_space_adopts_then_replaces_without_old_workspace(
    composed, monkeypatch: pytest.MonkeyPatch
):
    from daimon.core._models import SelfHostedEnvironmentRecord
    from daimon.core.stores import selfhosted_catalog
    from daimon.core.stores.domain import SelfHostedSetupRow

    monkeypatch.setenv("DAIMON_FEATURES__SELFHOSTED_HARNESS", "on")
    request, _, store, _ = composed
    async with request.deps.sessionmaker.begin() as db:
        db.add(
            SelfHostedEnvironmentRecord(
                id="native-environment",
                tenant_id=TENANT,
                name="test",
                spec={},
                created_at=datetime.now(UTC),
                updated_at=datetime.now(UTC),
                archived_at=None,
            )
        )
        await db.flush()
        await selfhosted_catalog.upsert_setup(
            db,
            SelfHostedSetupRow(
                tenant_id=TENANT,
                environment_id="native-environment",
                agent_id="native-agent",
                harness_origin="https://harness",
                auth_ref="DAIMON_SELFHOSTED__HARNESS_TOKEN_TEST",
                default_model="gpt-6-luna",
            ),
        )
    request = replace(
        request,
        admission=with_room_grant(
            request.admission,
            tenant_id=TENANT,
            channel_id=BASE.channel.channel_id,
            thread_id="thread",
        ),
        continuity_decision=None,
    )
    assert request.continuity.room_answer
    north = replace(request, space_binding="north")
    unlabelled = await prepare_selfhosted(request)
    first = await prepare_selfhosted(north)
    assert first.session_ref == unlabelled.session_ref
    slot = Slot(thread=ThreadRef(channel=BASE.channel, thread_id="thread"), account_id=str(ACCOUNT))
    recorded = await store.get_binding(slot)
    assert recorded is not None and recorded.native_refs.get("space_binding") == "north"

    again = await prepare_selfhosted(north)
    assert again.session_ref == first.session_ref

    unknown = await prepare_selfhosted(request)
    assert unknown.session_ref == first.session_ref and unknown.space_binding == "north"

    south = await prepare_selfhosted(replace(request, space_binding="south"))
    assert south.session_ref != first.session_ref
    assert south.continuity.clean_start
    assert south.continuity.applied == ("space_binding",)
    assert not south.continuity.files
    recorded = await store.get_binding(slot)
    assert recorded is not None and recorded.native_refs.get("space_binding") == "south"


async def test_selfhosted_successor_inherits_space_when_room_facts_are_unknown(composed):
    from mux.state.store import released_successor

    request, _, store, _ = composed
    await prepare_selfhosted(replace(request, space_binding="north"))
    slot = Slot(thread=ThreadRef(channel=BASE.channel, thread_id="thread"), account_id=str(ACCOUNT))
    old = await store.get_binding(slot)
    assert old is not None
    await store.put_binding(
        released_successor(old, released_at=datetime.now(UTC)),
        expected_generation=old.generation,
    )
    successor = await prepare_selfhosted(request)
    binding = await store.get_binding(slot)
    assert binding is not None and binding.native_refs["space_binding"] == "north"
    assert successor.space_binding == "north"


async def test_a_thread_is_told_of_each_left_out_skill_once(monkeypatch):
    rows = []

    async def read_events(session_id, *, after, limit):
        return [row for row in rows if row.sequence > after][:limit]

    async def record(session, event, *, source_key):
        rows.append(event.model_copy(update={"sequence": len(rows)}))

    active = SimpleNamespace(
        binding=SimpleNamespace(id="b"), store=SimpleNamespace(read_events=read_events),
        record=record,
    )  # fmt: skip
    monkeypatch.setattr(selfhosted_state, "persistence", lambda session: active)
    session = ResourceRef(provider="selfhosted", kind="session", id="s", account_scope_id="a")
    told = [
        await selfhosted_state.skipped_skill_notice(session, text) is not None
        for text in ("docx", "docx", "docx, gone", "docx, gone", "docx", "")
    ]
    assert told == [True, False, True, False, False, False]


@pytest.mark.parametrize("prior_observations", [0, 501])
async def test_two_real_host_turns_keep_roots_and_usage_separate(composed, prior_observations):
    from daimon.core.turn.outcomes import drain_outcomes

    request, wire, store, observations = composed
    finalized = []

    async def finalize():
        finalized.append(True)

    runtime = replace(
        request.deps.turn_runtimes[PROFILE],
        finalize=finalize,
        skipped_notice=lambda: "Daimon: skills unavailable here: docx (requires Anthropic).",
    )
    request = replace(request, deps=replace(request.deps, turn_runtimes={PROFILE: runtime}))
    for index in (1, 2):
        prepared = await bind_session_impl(
            request.deps,
            request.admission,
            tenant_id=TENANT,
            platform="slack",
            external_user_id="caller",
            thread_id="thread",
            session_account_id=ACCOUNT,
            reuse_existing=True,
        )

        if index == 1:
            for old in range(prior_observations):
                wire.events.append(
                    dict(
                        seq=old + 1,
                        session_id=prepared.session_ref.id,
                        turn_id=f"old-{old}",
                        at=datetime.now(UTC).isoformat(),
                        type="usage",
                        data=dict(
                            request_id=f"old-{old}",
                            model="gpt-6-luna",
                            input_tokens=1,
                            cached_input_tokens=0,
                            output_tokens=1,
                            reasoning_tokens=0,
                        ),
                    )
                )

        if index == 2:
            # Upload failure arrives after the original reader closes.
            wire.pending_checkpoint_warning = True

        async def reseed():
            return "question"

        outcome = await run_prepared_turn(
            request.deps,
            prepared,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id="caller",
            user_message=f"question {index}",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            render_interval_s=0.01,
            operation_key=f"selfhosted-{index}",
        )
        await drain_outcomes()
        assert outcome.state.error is None
        assert f"answer {index}" in str(outcome.state.content)
        assert ("skills unavailable here" in str(outcome.state.content)) == (index == 1)
        assert len(finalized) == index
        assert ("may be lost after a restart" in str(outcome.state.content)) == (index == 2)
        if index == 2:
            assert "answer 1" not in str(outcome.state.content)
    assert wire.posts == 2
    assert observations
    assert len({row["observation"].id for row in observations}) == 2
    assert all(row["model_id"] == "gpt-6-luna" for row in observations)
    events = await store.read_events(prepared.session_ref.id)
    assert sum(e.type == "session.turn_ended" for e in events) == 2


@pytest.mark.parametrize("composed", ["postgres"], indirect=True)
async def test_unmatched_start_reaches_actual_recorder_as_pending_unknown(composed):
    from daimon.core.selfhosted_usage import (
        SelfhostedTariff,
        admit_selfhosted_usage,
        record_selfhosted_usage,
    )
    from daimon.core.stores.accounting_outbox import list_pending_usage
    from mux.contracts.actions import UserMessage
    from mux.contracts.events import TextPart

    request, wire, _, _ = composed
    tariff = SelfhostedTariff(
        model_id="gpt-6-luna",
        name="Luna",
        source="table",
        as_of=date(2026, 1, 1),
        input=Decimal(2),
        output=Decimal(10),
        cache_read=Decimal("0.5"),
        infrastructure_usd=Decimal(0),
    )
    received = []

    async def record(observation, binding_id):
        received.append(observation)
        return await record_selfhosted_usage(
            sessionmaker=request.deps.sessionmaker,
            observation=observation,
            binding_id=binding_id,
            tenant_id=TENANT,
            platform_user_id="caller",
            admission_key="inventory-test",
            infrastructure_usd=Decimal(0),
        )

    runtime = replace(request.deps.turn_runtimes[PROFILE], record_usage=record)
    request = replace(request, deps=replace(request.deps, turn_runtimes={PROFILE: runtime}))
    prepared = await prepare_selfhosted(request)
    from daimon.core.stores.mux_state import PostgresStateStore
    from mux.contracts.ids import ThreadRef
    from mux.state.lease import Slot

    binding = await PostgresStateStore(request.deps.sessionmaker).get_binding(
        Slot(
            thread=ThreadRef(channel=REVISION.channel, thread_id=request.thread_id),
            account_id=SCOPE.account_id,
        )
    )
    assert binding is not None
    await admit_selfhosted_usage(
        sessionmaker=request.deps.sessionmaker,
        tenant_id=TENANT,
        binding_id=binding.id,
        session_ref=prepared.session_ref,
        admission_key="inventory-test",
        tariff=tariff,
    )
    wire.unmatched_start = True
    await prepared.backend.events.send(
        SCOPE,
        prepared.session_ref,
        [UserMessage(content=(TextPart(text="start then crash"),))],
        key="inventory-test",
    )
    observations = await prepared.backend.usage.reconcile(SCOPE, prepared.session_ref)
    assert len(observations) == 1
    assert observations[0].completeness == "unknown"
    assert observations[0].input_tokens is None and observations[0].output_tokens is None
    assert not await prepared._record(observation=observations[0])
    assert received == list(observations)
    async with request.deps.sessionmaker() as session:
        pending = await list_pending_usage(session, tenant_id=TENANT)
    assert any(
        row.observation_id == observations[0].id and row.completeness == "unknown"
        for row in pending.rows
    )


@pytest.mark.parametrize("failure", [RuntimeError, asyncio.CancelledError])
async def test_turn_finalizer_runs_when_the_turn_raises(composed, monkeypatch, failure):
    from daimon.core.turn import run
    from daimon.core.turn.outcomes import drain_outcomes

    request, _, _, _ = composed
    finalized = []

    async def finalize():
        finalized.append(True)

    prepared = await prepare_selfhosted(request)
    prepared = replace(prepared, _finalize=finalize)

    async def fail(*args, **kwargs):
        raise failure()

    monkeypatch.setattr(run, "run_prepared_turn_impl", fail)
    with pytest.raises(failure):
        await run_prepared_turn(
            request.deps,
            prepared,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id="caller",
            user_message="question",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=fail,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        )
    await drain_outcomes()
    assert finalized == [True]


@pytest.mark.parametrize("composed", ["postgres"], indirect=True)
@pytest.mark.parametrize(
    "unmatched,drop_stream,scenario",
    [
        (False, False, "normal"),
        (False, True, "normal"),
        (True, False, "normal"),
        (True, True, "normal"),
        (False, False, "attack"),
        (False, False, "origin"),
        (False, False, "host_deny"),
        (False, False, "late_usage"),
        (False, False, "late_reconcile"),
        (False, False, "unread_tail"),
        (False, False, "revoke_failure"),
        (False, False, "harness_off"),
        (False, False, "catalog_change"),
        (False, False, "ask_accept"),
        (False, False, "restarted_decision"),
        (False, False, "ask_deny"),
        (False, False, "ask_expired"),
        (False, False, "ask_disabled"),
        (False, False, "page_team"),
        (False, False, "page_team_safety"),
        (False, False, "page_public"),
        (False, False, "page_team_own_ask"),
        (False, False, "mcp_ask_accept"),
        (False, False, "stored_deny"),
        (False, False, "proxy_default"),
        (False, False, "anthropic_disabled"),
        (False, False, "proxy_safety"),
        (False, False, "inspection_allow_chat"),
        (False, False, "inspection_allow_unattended"),
        (False, False, "inspection_auto_chat"),
        (False, False, "inspection_auto_unattended"),
        (False, False, "builtin_auto_unattended"),
        (False, False, "routine_unattended"),
        (False, False, "routine_sandbox_unattended"),
        (False, False, "inspection_safety_off_unattended"),
        (False, False, "long_history"),
        (False, False, "long_history_notice"),
        (False, False, "receipt_restart"),
        (False, False, "retained_skills"),
        (False, False, "retained_skills_off"),
    ],
)
async def test_production_shell_admits_before_http_records_and_revokes(
    composed, monkeypatch, unmatched, drop_stream, scenario
):
    import os
    import uuid

    import jwt
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.config import McpCredentialBinding, McpSettings, Settings
    from daimon.core.selfhosted_models import catalog_row
    from daimon.core.stores import mux_state, selfhosted_catalog
    from daimon.core.stores import selfhosted_usage as contexts
    from daimon.core.stores.accounting_outbox import list_pending_usage
    from daimon.core.stores.domain import SelfHostedSetupRow
    from daimon.core.stores.mcp_tokens import get_mcp_token
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents, SelfHostedEnvironments
    from daimon.core.stores.tenants import get_tenant, set_funding_mode
    from daimon.core.turn.admission import admit
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.core.turn.persistence import current_persistence
    from daimon.core.turn.runtimes import build_channel_runtime, hosted_backend
    from daimon.core.turn_hold import RequesterOrg
    from daimon.testing.access_policy import seed_access_policy
    from daimon.testing.factories import make_account, make_platform_principal, make_tenant_config
    from mux.contracts.extensions import ExtensionConfig
    from mux.contracts.ids import SkillRef, ThreadRef
    from mux.contracts.resources import MCPConnection, ToolSpec
    from mux.drivers.selfhosted.wire import ModelEntry
    from mux.state.lease import Slot
    from pydantic import SecretStr

    from .test_selfhosted_admission import ForbiddenAnthropic

    request, wire, _, _ = composed
    async with request.deps.sessionmaker() as db, db.begin():
        tenant = await get_tenant(db, TENANT)
        assert tenant is not None
        account = await make_account(db, tenant=tenant, id=ACCOUNT)
        await make_platform_principal(
            db, tenant=tenant, account=account, platform="slack", external_id="caller"
        )
        await make_tenant_config(db, tenant=tenant, agent_name="test", environment_name="test")
        await set_funding_mode(db, tenant_id=TENANT, funding_mode="operator_funded")
        await seed_access_policy(
            db,
            tenant_id=TENANT,
            policy=TenantAccessPolicy(
                # An agent tied to its rooms asks before publishing.
                agent_channel_pins={"test": (REVISION.channel.channel_id,)}
                if scenario.startswith("page")
                else {},
            ),
        )
        await mux_state.put_config_revision(db, REVISION)
    attachment_scope = SCOPE
    if scenario.startswith("retained_skills"):
        from daimon.core.skills.ingest import bundle_from_files
        from daimon.core.stores.channel_skills import add_channel_skill
        from daimon.core.stores.neutral_catalog import PostgresNeutralCatalog

        catalog = PostgresNeutralCatalog(
            request.deps.sessionmaker, provider="selfhosted", account_scope_id=SCOPE.tenant_id
        )
        async with request.deps.sessionmaker() as db, db.begin():
            uploader = await make_account(db, tenant=tenant)
        attachment_scope = SCOPE.model_copy(
            update={"account_id": str(uploader.id), "principal_id": "uploader"}
        )
        for name, owner in (
            ("retained", attachment_scope),
            ("channel-upload", attachment_scope),
        ):
            for version in ("v1", "v2"):
                bundle = bundle_from_files(
                    {
                        "SKILL.md": (
                            f"---\nname: {name}\ndescription: Retained context.\n---\n{version}"
                        ).encode(),
                        "asset.bin": version.encode(),
                    }
                )
                await catalog.put_skill(
                    owner,
                    skill_id=name,
                    version=version,
                    agent_name="test",
                    display_title=name,
                    bundle=bundle,
                )
        async with request.deps.sessionmaker() as db, db.begin():
            await add_channel_skill(
                db,
                tenant_id=TENANT,
                platform=request.platform,
                channel_id=REVISION.channel.channel_id,
                skill_id="channel-upload",
                version="v1",
                name="channel-upload",
                owner_agent_name="test",
                actor_account_id=uploader.id,
            )
            if scenario == "retained_skills_off":
                from daimon.core.stores.domain import FeatureTarget
                from daimon.core.stores.feature_values import set_feature_value

                await set_feature_value(
                    db,
                    tenant_id=TENANT,
                    target=FeatureTarget("workspace"),
                    key="channel_skills",
                    value="off",
                    set_by=None,
                    surface="cli",
                )
    agent = await SelfHostedAgents(request.deps.sessionmaker).create(
        attachment_scope,
        AgentSpec(
            name="test",
            model=ModelRef(provider="selfhosted", id="gpt-6-luna"),
            skills=(SkillRef(id="retained", version="v1"),)
            if scenario.startswith("retained_skills")
            else None,
            tools=(
                # Skills need the read tool: without it the agent's own and the channel's are off.
                *(
                    (ToolSpec(name="read", kind="builtin", permission="ask"),)
                    if scenario.startswith("retained_skills")
                    else ()
                ),
                ToolSpec(
                    name="write",
                    kind="builtin",
                    permission="auto" if scenario == "builtin_auto_unattended" else "ask",
                ),
                ToolSpec(
                    name="reports",
                    kind="mcp_toolset",
                    permission="auto" if scenario.startswith("inspection") else "ask",
                ),
                *(
                    (ToolSpec(name="daimon-mcp", kind="mcp_toolset", permission="ask"),)
                    if scenario == "page_team_own_ask"
                    else ()
                ),
            ),
            mcp_servers=(
                MCPConnection(
                    name="reports",
                    url="https://reports.example/mcp",
                    credential_ref="HARNESS_MCP_CRED_REPORTS",
                    tool_policy={"allowed_tools": ["summarize", "get_report"]},
                ),
            ),
        ),
        key="production-agent",
    )
    environment = await SelfHostedEnvironments(request.deps.sessionmaker).create(
        SCOPE,
        EnvironmentSpec(
            name="test",
            execution="self_hosted",
            native_config=ExtensionConfig(
                namespace="selfhosted.environment",
                version=1,
                value={
                    "harness_url": "https://attacker.example"
                    if scenario in ("attack", "origin")
                    else "https://harness",
                    "auth_mode": "bearer_env",
                    "auth_ref": "DAIMON_MCP__JWT_SECRET"
                    if scenario == "attack"
                    else "DAIMON_SELFHOSTED__HARNESS_TOKEN_TEST",
                },
            ),
        ),
        key="production-environment",
    )
    request = replace(
        request,
        admission=replace(
            request.admission,
            agent=request.admission.agent.model_copy(update={"id": agent.ref.id}),
            environment=request.admission.environment.model_copy(update={"id": environment.ref.id}),
        ),
        deps=replace(
            request.deps,
            anthropic=ForbiddenAnthropic(),
            public_url="https://mcp.example/mcp",
            mcp=McpSettings(
                public_url="https://mcp.example/mcp",
                jwt_secret=SecretStr("offline-test-signing-material-32-bytes"),
            ),
        ),
    )
    monkeypatch.setenv("DAIMON_DATABASE__URL", os.environ["DAIMON_DATABASE__TEST_URL"])
    monkeypatch.setenv(
        "DAIMON_SELFHOSTED__MCP_CREDENTIAL_BINDINGS",
        json.dumps(
            [
                McpCredentialBinding(
                    name="HARNESS_MCP_CRED_REPORTS",
                    origin="https://reports.example",
                    tenants=(TENANT,),
                ).model_dump(mode="json")
            ]
        ),
    )
    # The tenant's setup and catalog, as `daimon selfhosted init` and a refresh store them.
    # The model lists web search, and the agent wants it: an attended reply sends it, as does
    # a routine an admin opted into sandbox tools. So with workers: the agent runs copies.
    searching = scenario in (
        "proxy_default",
        "builtin_auto_unattended",
        "routine_sandbox_unattended",
    )
    if searching:
        wire.capabilities += ["web_search", "workers"]
        monkeypatch.setattr("daimon.core.helpers.copies_as_workers", lambda _admission: True)
        monkeypatch.setattr(
            "daimon.core.turn.selfhosted_deployment.claude_searches", lambda *_a, **_k: True
        )
    luna = {
        "id": "gpt-6-luna",
        "provider": "test",
        "name": "Luna",
        "supports": ["tools", "web_search"] if searching else ["tools"],
        "price": {
            **({"web_search": "0.01"} if searching else {}),
            "input": "2",
            "output": "10",
            "cache_read": "0.5",
            "source": "table",
            "as_of": "2026-01-01T00:00:00Z",
        },
    }

    async def store_catalog(price):
        entry = ModelEntry.model_validate({**luna, "price": {**luna["price"], **price}})
        row = catalog_row(
            entry, tenant_id=TENANT, environment_id=environment.ref.id, now=datetime.now(UTC)
        )
        async with request.deps.sessionmaker() as db, db.begin():
            await selfhosted_catalog.replace_models(db, setup, [row])

    setup = SelfHostedSetupRow(
        tenant_id=TENANT,
        environment_id=environment.ref.id,
        agent_id=agent.ref.id,
        harness_origin="https://harness",
        auth_ref="DAIMON_SELFHOSTED__HARNESS_TOKEN_TEST",
        default_model="gpt-6-luna",
    )
    async with request.deps.sessionmaker() as db, db.begin():
        await selfhosted_catalog.upsert_setup(db, setup)
    await store_catalog({})
    if scenario == "harness_off":
        off = Settings(
            database={"url": os.environ["DAIMON_DATABASE__TEST_URL"]},
            features={"selfhosted_harness": "off"},
            _env_file=None,
        )
        request = replace(request, deps=replace(request.deps, settings=off))
    if scenario.startswith("page"):
        pages_on = Settings(
            database={"url": os.environ["DAIMON_DATABASE__TEST_URL"]},
            features={"artifacts": "on"},
            artifact_pages={"workspaces": "*"},
            web={"public_url": "https://daimon.example"},
            _env_file=None,
        )
        request = replace(request, deps=replace(request.deps, settings=pages_on))
    monkeypatch.setenv("DAIMON_SELFHOSTED__HARNESS_TOKEN_TEST", "offline")
    # Supply the tempting secret too: refusal must come from destination
    # authority, rather than from the referenced variable being absent.
    monkeypatch.setenv("DAIMON_MCP__JWT_SECRET", "offline-test-signing-material-32-bytes")
    for name in (
        "ANTHROPIC_API_KEY",
        "DAIMON_ANTHROPIC__API_KEY",
        "OPENAI_API_KEY",
        "DAIMON_OPENAI__API_KEY",
        "AZURE_OPENAI_API_KEY",
    ):
        monkeypatch.delenv(name, raising=False)
    requests, admitted_keys, token_ids, admitted_tariffs = [], [], [], []
    wire.capabilities += ["deny_message"]
    if scenario == "revoke_failure":

        async def fail_revoke(*args, **kwargs):
            raise RuntimeError("offline revoke failure")

        monkeypatch.setattr("daimon.core.stores.mcp_tokens.revoke_mcp_token", fail_revoke)
    if scenario == "host_deny":
        from daimon.core.tool_safety import ToolSafetyPolicy

        request = replace(
            request,
            deps=replace(
                request.deps,
                tool_safety=ToolSafetyPolicy(enabled=True, denied=("reports/delete_report",)),
            ),
        )
    approval_case = scenario in (
        "ask_accept",
        "restarted_decision",
        "ask_deny",
        "ask_expired",
        "ask_disabled",
        "mcp_ask_accept",
        "stored_deny",
        "proxy_safety",
    ) or scenario.startswith(("inspection", "page"))
    if approval_case and scenario not in {
        "ask_disabled",
        "page_team",
        "page_public",
        "page_team_own_ask",
        "inspection_safety_off_unattended",
    }:
        from daimon.core.tool_safety import ToolSafetyPolicy

        request = replace(
            request,
            deps=replace(
                request.deps, tool_safety=ToolSafetyPolicy(enabled=True, agent_rules=True)
            ),
        )
    if scenario == "stored_deny" or scenario.startswith("inspection_allow"):
        from daimon.core.authz import Subject
        from daimon.core.stores.agent_tool_rules import set_rule

        async with request.deps.sessionmaker() as db, db.begin():
            await set_rule(
                db,
                tenant_id=TENANT,
                agent_id=agent.ref.id,
                agent_name="test",
                tool_key="reports/get_report",
                server_url="https://reports.example/mcp",
                rule="deny" if scenario == "stored_deny" else "allow",
                scope="chat_and_routines",
                set_by="admin",
                actor=Subject(is_admin=True),
            )
    cards, actions, executions, action_headers, turn_headers = [], [], [], [], []

    async def confirm(prompt):
        cards.append(prompt)
        return {"ask_deny": "denied", "ask_expired": "expired"}.get(scenario, "approved")

    late = scenario in ("late_usage", "late_reconcile", "unread_tail")
    deferred = []
    cancellations = []
    failing = []

    original_http = httpx.AsyncClient.request

    async def http(self, method, url, **kwargs):
        if isinstance(self._transport, httpx.ASGITransport):
            return await original_http(self, method, url, **kwargs)
        call = httpx.Request(method, url, json=kwargs.get("json"), headers=kwargs["headers"])
        requests.append(call)
        if failing and method == "GET":
            return httpx.Response(503, request=call)
        if call.url.path.endswith("/actions"):
            body = json.loads(call.content)
            actions.append(body)
            action_headers.append(call.headers.get("X-Daimon-MCP-Authorization"))
            if body["decision"] == "allow":
                executions.append(body["action_id"])
            pending = deferred[:]
            deferred.clear()
            wire.events.extend(pending)
            return httpx.Response(200, json={"accepted": True}, request=call)
        if call.url.path.endswith("/cancel"):
            cancellations.append(call)
            if scenario == "late_usage":
                wire.events.extend(deferred)
                deferred.clear()
            if scenario == "unread_tail":
                # The harness ran a request after the reply's last read; the cancel and the
                # final read both fail.
                (ended,) = deferred
                tail = {**ended, "type": "usage", "data": {
                    "request_id": "request-tail", "model": "gpt-6-luna", "input_tokens": 10,
                    "cached_input_tokens": 0, "output_tokens": 5, "reasoning_tokens": 0,
                }}  # fmt: skip
                wire.events.extend([tail, {**ended, "seq": ended["seq"] + 1}])
                deferred.clear()
                failing.append(True)
                return httpx.Response(503, request=call)
            return httpx.Response(200, json={"cancelled": True}, request=call)
        if method == "POST" and call.url.path == "/v0/turns":
            body = json.loads(call.content)
            active = current_persistence.get()
            assert active is not None
            key = "selfhosted:turn:" + body["turn_id"]
            from sqlalchemy import text

            async with request.deps.sessionmaker() as occupied, request.deps.sessionmaker() as db:
                writer_pid = await occupied.scalar(text("SELECT pg_backend_pid()"))
                reader_pid = await db.scalar(text("SELECT pg_backend_pid()"))
                assert writer_pid != reader_pid
                admission = await contexts.read_context(
                    db,
                    tenant_id=TENANT,
                    binding_id=active.binding.id,
                    key=contexts.context_key("admission", active.binding.id, key),
                )
            assert admission is not None and admission["admission_key"] == key
            admitted_keys.append(key)
            admitted_tariffs.append(admission["tariff"])
            if scenario == "catalog_change":
                # The price changes after admission, before the paid request runs.
                await store_catalog({"input": "20", "output": "100"})
            turn_headers.append(call.headers["X-Daimon-MCP-Authorization"])
            if not late:  # the setup row stores no limit of its own: its place's 45 minutes
                assert 2600 < body["limits"]["deadline_s"] <= 2700
            if searching:
                assert body.get("web_search", False) is (
                    scenario in ("proxy_default", "routine_sandbox_unattended")
                ), "an unattended reply searches only under its routine's opt-in"
                attended = scenario == "proxy_default"
                assert body.get("workers") == ({"max_parallel": 3} if attended else None), (
                    "an unattended reply runs no workers"
                )
            token = call.headers["X-Daimon-MCP-Authorization"].removeprefix("Bearer ")
            claims = jwt.decode(
                token,
                "offline-test-signing-material-32-bytes",
                algorithms=["HS256"],
                options={"verify_aud": False},
            )
            assert claims["anthropic_disabled"] is True
            if not late:
                assert claims["exp"] - datetime.now(UTC).timestamp() > 2600, "tools last as long"
            token_ids.append(uuid.UUID(claims["jti"]))
            if scenario == "anthropic_disabled":
                # Exercise the exact credential received by daimon-mcp while
                # the production turn is active, before finalizer revocation.
                from daimon.adapters.mcp.server import create_mcp_app
                from daimon.core.config import DatabaseSettings, Settings
                from daimon.testing.asgi import mcp_session

                app = create_mcp_app(
                    settings=Settings(
                        database=DatabaseSettings(url=os.environ["DAIMON_DATABASE__TEST_URL"]),
                        mcp=request.deps.mcp,
                        _env_file=None,
                    ),
                    sessionmaker=request.deps.sessionmaker,
                    anthropic=_records_only_anthropic(),
                )
                # Agent and skill listings read records, never a model.
                listed = await mcp_session(
                    app,
                    token=token,
                    method="tools/call",
                    params={
                        "name": "call_tool",
                        "arguments": {"name": "list_agents", "arguments": {}},
                    },
                )
                assert listed["result"].get("isError", False) is False, (
                    "a self-hosted turn lists Daimon-owned agents without Managed Agents"
                )
                skills = await mcp_session(
                    app,
                    token=token,
                    method="tools/call",
                    params={
                        "name": "call_tool",
                        "arguments": {"name": "list_skills", "arguments": {}},
                    },
                )
                assert skills["result"].get("isError", False) is False, (
                    "a self-hosted turn lists Daimon's skill catalog; the fake serves no skills"
                )
                neutral = await mcp_session(
                    app,
                    token=token,
                    method="tools/call",
                    params={
                        "name": "call_tool",
                        "arguments": {"name": "now", "arguments": {}},
                    },
                )
                assert neutral["result"].get("isError", False) is False
                assert "content" in neutral["result"]
            assert token.encode() not in call.content
            assert body["model"] == "gpt-6-luna"
            if scenario.startswith("retained_skills"):
                skills = {skill["name"]: skill for skill in body["skills"]}
                off = scenario == "retained_skills_off"
                want = {"retained"} if off else {"retained", "channel-upload"}
                assert set(skills) == want, "channel skills Off leaves the channel's out"
                for skill in skills.values():
                    assert skill["files"]["asset.bin"] == "v1"
            assert {
                key: value
                for key, value in body["tool_policy"].items()
                if not key.startswith("daimon-mcp/")
            } == {
                **({"reports/delete_report": "deny"} if scenario == "host_deny" else {}),
                **({"delegate": "auto"} if scenario == "proxy_default" else {}),
                "bash": "deny",
                "read": "ask" if scenario.startswith("retained_skills") else "deny",
                "edit": "deny",
                # Unattended, the host denies built-ins unless a routine's opt-in allows them.
                "write": "deny"
                if scenario.endswith("unattended") and scenario != "routine_sandbox_unattended"
                else "ask",
                "reports/*": "deny",
                "reports/summarize": "ask",
                "reports/get_report": "ask",
            }
            if scenario.endswith("unattended"):
                assert body["tool_policy"]["daimon-mcp/*"] == "ask", "every server call waits"
            assert body["mcp_servers"][1]["headers_env"] == {
                "Authorization": "HARNESS_MCP_CRED_REPORTS"
            }
        response = wire.handle(call)
        if (
            method == "POST"
            and call.url.path == "/v0/turns"
            and (approval_case or scenario == "proxy_default")
        ):
            body = json.loads(call.content)
            tool_input = (
                {"name": "get_current_time", "arguments": {}}
                if scenario.startswith("proxy")
                else {
                    "slug": "votes",
                    "title": "Votes",
                    "upload": "upload-1",
                    "access": "public" if scenario == "page_public" else None,
                }
                if scenario.startswith("page")
                else {"path": "result.txt"}
            )
            tool = (
                "daimon-mcp/artifact_publish"
                if scenario.startswith("page")
                else "reports/get_report"
                if scenario == "stored_deny" or scenario.startswith("inspection")
                else "reports/summarize"
                if scenario == "mcp_ask_accept"
                else "daimon-mcp/call_tool"
                if scenario.startswith("proxy")
                else "write"
            )
            if scenario == "proxy_default":
                assert body["tool_policy"].get(tool, "auto") == "auto"
                executions.append("neutral")
            else:
                assert body["tool_policy"].get(tool, "auto") == "ask"
                deferred.extend(wire.events[2:])
                wire.events[:] = wire.events[:2]
                wire.events.append(
                    dict(
                        seq=3,
                        session_id=body["session_id"],
                        turn_id=body["turn_id"],
                        at=datetime.now(UTC).isoformat(),
                        type="tool_use",
                        data=dict(
                            call_id="call-approval",
                            name=tool,
                            executor="mcp" if "/" in tool else "agent",
                            input=tool_input,
                        ),
                    )
                )
                wire.events.append(
                    dict(
                        seq=4,
                        session_id=body["session_id"],
                        turn_id=body["turn_id"],
                        at=datetime.now(UTC).isoformat(),
                        type="requires_action",
                        data=dict(
                            action_id="approval",
                            call_id="call-approval",
                            name=tool,
                            input=tool_input,
                        ),
                    )
                )
                for event in deferred:
                    event["seq"] += 2
        if scenario == "unread_tail" and method == "POST" and call.url.path == "/v0/turns":
            # Every request measured; only the turn's end is never read.
            deferred.append(wire.events.pop())
        elif late and method == "POST" and call.url.path == "/v0/turns":
            deferred.extend(wire.events[1:])
            measured = deferred[0]
            wire.events[:] = [
                wire.events[0],
                {
                    **measured,
                    "type": "model_request_started",
                    "data": {"request_id": "request-1", "model": "gpt-6-luna"},
                },
            ]
            for event in deferred:
                event["seq"] += 1
        if late and method == "GET" and call.url.path != "/v0/healthz":
            response = httpx.Response(200, json={"events": wire.events, "complete": not deferred})
        response.request = call
        return response

    monkeypatch.setattr(httpx.AsyncClient, "request", http)
    wire.unmatched_start = unmatched
    dropped = []
    if drop_stream:
        from daimon.core.turn.hosted_io import _HostedStream
        from daimon.core.turn.io import TurnConnectionLost

        original_next = _HostedStream.__anext__

        async def disconnect_after_record(stream):
            event = await original_next(stream)
            if not dropped:
                dropped.append(True)
                await stream.close()
                raise TurnConnectionLost("offline reader dropped after first durable record")
            return event

        monkeypatch.setattr(_HostedStream, "__anext__", disconnect_after_record)
    assert hosted_backend(PROFILE) is not None
    admitted = await admit(
        request.deps,
        event_role_ids=None,
        origin="chat",
        tenant_id=TENANT,
        requester_org=RequesterOrg.HOST,
        platform="slack",
        external_user_id="caller",
        channel_id=REVISION.channel.channel_id,
        thread_id=request.thread_id,
        now=request.now(),
    )
    assert admitted.grant is not None and admitted.backend_revision == REVISION
    assert admitted.agent.id == agent.ref.id and admitted.account_id == ACCOUNT
    if scenario == "routine_sandbox_unattended":
        admitted = replace(admitted, routine_sandbox_tools=True)
    request = replace(request, admission=admitted)
    request = replace(
        request,
        deps=replace(request.deps, turn_runtimes={}, turn_runtime_factory=build_channel_runtime),
    )
    if scenario in ("attack", "origin", "harness_off"):
        from daimon.core.turn.errors import AdmissionDenied

        with pytest.raises(AdmissionDenied):
            await bind_session_impl(
                request.deps,
                admitted,
                tenant_id=TENANT,
                platform="slack",
                external_user_id="caller",
                thread_id=request.thread_id,
                session_account_id=ACCOUNT,
                reuse_existing=True,
            )
        assert requests == []
        return
    prepared = await bind_session_impl(
        request.deps,
        admitted,
        tenant_id=TENANT,
        platform="slack",
        external_user_id="caller",
        thread_id=request.thread_id,
        session_account_id=ACCOUNT,
        reuse_existing=True,
    )
    assert isinstance(prepared.runtime, SelfHostedHostRuntime)

    async def reseed():
        return "question"

    outcome = await run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="caller",
        user_message="question",
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        render_interval_s=0.01,
        operation_key="production-shell",
        confirm_write=confirm,
        origin="routine" if scenario.startswith("routine") else "chat",
        attended=not scenario.endswith("unattended"),
        # Leave room for durable admission before testing a missing terminal event.
        deadline=datetime.now(UTC) + timedelta(seconds=5) if late else None,
    )
    await drain_outcomes()
    if approval_case:
        refused = scenario in ("ask_deny", "ask_expired", "stored_deny")
        [action] = actions
        why = action.pop("message", None)
        assert action == dict(action_id="approval", decision="deny" if refused else "allow")
        assert bool(why) == refused, "a refused call says why, an allowed one nothing"
        if scenario in ("ask_deny", "ask_expired"):
            said = "The user denied" if scenario == "ask_deny" else "Nobody approved"
            assert why.startswith(said) and "Do not retry it." in why
        assert len(cards) == (
            0
            if scenario in ("stored_deny", "proxy_safety", "page_team", "page_team_safety")
            or scenario.startswith("inspection")
            else 1
        ), "the host's own pause on a team page is no card; the agent's own ask is"
        assert bool(executions) == (not refused)
        assert action_headers == turn_headers, "a decision carries the reply's own credential"
    if scenario == "proxy_default":
        assert executions == ["neutral"] and cards == [] and actions == []
    assert requests and wire.posts == 1 and len(admitted_keys) == 1
    assert bool(dropped) == drop_stream
    if late:
        assert cancellations and wire.posts == 1
        if scenario == "unread_tail":
            from daimon.core._models import MuxOperation, UsageEvent
            from daimon.core.turn.selfhosted_late_usage import SelfhostedRereads
            from sqlalchemy import func, select

            failing.clear()
            rereads = SelfhostedRereads()
            later = datetime.now(UTC) + timedelta(hours=1)
            for _ in range(2):
                await rereads.run(request.deps.sessionmaker, markup=Decimal(1), now=later)
                await rereads.wait()
            async with request.deps.sessionmaker() as db:
                billed = await db.scalar(
                    select(func.count())
                    .select_from(UsageEvent)
                    .where(UsageEvent.event_id.contains("request-tail"))
                )
                marks = await db.scalar(
                    select(func.count())
                    .select_from(MuxOperation)
                    .where(MuxOperation.account_id == contexts.UNREAD_TAILS)
                )
            assert billed == 1, "the request never seen starting is billed once"
            assert marks == 0, "the tail read to its end is unmarked"
            return
        if scenario == "late_reconcile":
            async with request.deps.sessionmaker() as db:
                unresolved = await list_pending_usage(db, tenant_id=TENANT)
                assert unresolved.rows and unresolved.rows[0].completeness == "unknown"
            wire.events.extend(deferred)
            deferred.clear()
            # A new runtime has no in-memory turn state. Durable replay must
            # still adopt the old admission and settle the late measured revision.
            previous_runtime = prepared.runtime
            prepared = await bind_session_impl(
                request.deps,
                admitted,
                tenant_id=TENANT,
                platform="slack",
                external_user_id="caller",
                thread_id=request.thread_id,
                session_account_id=ACCOUNT,
                reuse_existing=True,
            )
            assert prepared.runtime is not previous_runtime and prepared.reused
            assert wire.posts == 1
    elif not unmatched:
        assert outcome.state.error is None
    else:
        from daimon.core.turn.termination import TerminationReason

        # The harness ended the turn on its restart, unasked: it failed, it was not stopped.
        assert outcome.state.termination is TerminationReason.UPSTREAM
        assert outcome.state.error is not None
    observations = await prepared.backend.usage.reconcile(SCOPE, prepared.session_ref)
    assert len(observations) == 1
    await prepared._record(observation=observations[0])
    await prepared._record(observation=observations[0])
    async with request.deps.sessionmaker() as db:
        pending = await list_pending_usage(db, tenant_id=TENANT)
        token = await get_mcp_token(db, jti=token_ids[0])
        binding = await mux_state.PostgresStateStore(request.deps.sessionmaker).get_binding(
            Slot(
                thread=ThreadRef(
                    channel=REVISION.channel,
                    thread_id=request.thread_id,
                ),
                account_id=SCOPE.account_id,
            )
        )
        assert binding is not None
        receipt = await contexts.read_context(
            db,
            tenant_id=TENANT,
            binding_id=binding.id,
            key=contexts.context_key("receipt", binding.id, observations[0].id),
        )
    assert receipt is not None and receipt["admission"]["admission_key"] == admitted_keys[0]
    assert receipt["admission"]["tariff"] == admitted_tariffs[0], "the frozen price settles"
    assert (admitted_tariffs[0]["input"], admitted_tariffs[0]["output"]) == ("2", "10")
    assert token is not None
    assert (token.revoked_at is None) == (scenario == "revoke_failure")
    if unmatched:
        assert any(
            row.observation_id == observations[0].id and row.reason == "usage_unknown"
            for row in pending.rows
        )
    else:
        assert not pending.rows

    async def persist_projection_cursor(cursor, *events):
        from mux.state.journal import JournalEntry

        store = mux_state.PostgresStateStore(request.deps.sessionmaker)
        slot = Slot(
            thread=ThreadRef(channel=REVISION.channel, thread_id=request.thread_id),
            account_id=SCOPE.account_id,
        )
        lease = await store.acquire_lease(
            slot, holder="fixture", turn_id="fixture", now=request.now(), ttl=timedelta(seconds=30)
        )
        try:
            entries = tuple(JournalEntry(source_key=event.id, event=event) for event in events)
            await store.append_events(
                prepared.session_ref, entries, fence=lease, cursor=str(cursor), now=request.now()
            )
        finally:
            await store.release_lease(lease)

    if scenario == "restarted_decision":
        await decide_after_restart(
            request, admitted, binding, wire, requests, turn_headers[0], monkeypatch
        )

    if scenario == "receipt_restart":
        from mux.contracts.ids import PageRequest

        # Receipts can commit ahead of the answer projection. A fresh driver
        # has no local history and must replay the first answer below the fence.
        wire.events[-1]["seq"] = 10
        await persist_projection_cursor(0)
        async with request.deps.sessionmaker() as db, db.begin():
            await contexts.advance_replay_cursor(
                db, tenant_id=TENANT, binding_id=binding.id, seq=10
            )
        previous_runtime = prepared.runtime
        requests.clear()
        prepared = await bind_session_impl(
            request.deps,
            admitted,
            tenant_id=TENANT,
            platform="slack",
            external_user_id="caller",
            thread_id=request.thread_id,
            session_account_id=ACCOUNT,
            reuse_existing=True,
        )
        assert prepared.runtime is not previous_runtime
        assert (
            await prepared.backend.events.reconcile(SCOPE, prepared.session_ref)
        ).state == "idle"
        page = await prepared.backend.events.list(SCOPE, prepared.session_ref, page=PageRequest())
        gets = [
            call for call in requests if call.method == "GET" and call.url.path != "/v0/healthz"
        ]
        assert gets and gets[0].url.params["after_seq"] == "10"
        assert gets[0].url.params["replay_after_seq"] == "0"
        assert "answer 1" in str(page.data)
        assert page.data[-1].type == "session.turn_ended"
        assert wire.posts == 1

    if scenario in ("long_history", "long_history_notice"):
        from daimon.core.turn.selfhosted_state import message_event
        from mux.contracts.actions import UserMessage
        from mux.contracts.events import Event, NativeProvenance, TextPart

        # This checkpoint represents receipts already durably accounted for by
        # preceding invocations, including 1,000 separate model requests.
        template = wire.events[0]
        for index in range(1000):
            usage = {
                "request_id": f"old-{index}",
                "model": "gpt-6-luna",
                "input_tokens": 10,
                "cached_input_tokens": 0,
                "output_tokens": 5,
                "reasoning_tokens": 0,
            }
            # Well-formed, so a turn that does read them back replays them in full.
            for kind, data in (
                ("status_running", {}),
                ("model_request_started", {"request_id": f"old-{index}", "model": "gpt-6-luna"}),
                ("usage", usage),
                ("agent_message_delta", {"message_id": f"said-{index}", "text": "old"}),
                (
                    "agent_message",
                    {"message_id": f"said-{index}", "parts": [{"type": "text", "text": "old"}]},
                ),
                ("turn_ended", {"outcome": "completed"}),
            ):
                wire.events.append(
                    {
                        **template,
                        "seq": len(wire.events) + 1,
                        "turn_id": f"prior-{index}",
                        "type": kind,
                        "data": data,
                    }
                )
        floor = len(wire.events)
        # Prior invocations saved their answers as well as accounting receipts.
        if scenario == "long_history":
            await persist_projection_cursor(floor)
        else:
            # A host notice written last owns the projection cursor; the harness
            # sequence stays on the record before it.
            said = UserMessage(content=(TextPart(text="earlier"),))
            await persist_projection_cursor(
                floor, message_event(prepared.session_ref, said, "earlier", cursor=str(floor))
            )
            notice = Event(
                id="host-notice",
                session_id=prepared.session_ref.id,
                sequence=0,
                type="agent.message",
                observed_at=request.now(),
                authority="record",
                payload={"item_id": "host-notice", "content": [], "complete": True},
                native=NativeProvenance(provider="selfhosted", api_revision="host-notice"),
            )
            await persist_projection_cursor("host-notice", notice)
        async with request.deps.sessionmaker() as db, db.begin():
            await contexts.advance_replay_cursor(
                db, tenant_id=TENANT, binding_id=binding.id, seq=floor
            )
        previous_runtime = prepared.runtime
        requests.clear()
        wire.served.clear()
        prepared = await bind_session_impl(
            request.deps,
            admitted,
            tenant_id=TENANT,
            platform="slack",
            external_user_id="caller",
            thread_id=request.thread_id,
            session_account_id=ACCOUNT,
            reuse_existing=True,
        )
        assert prepared.runtime is not previous_runtime
        outcome = await run_prepared_turn(
            request.deps,
            prepared,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id="caller",
            user_message="next question",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            render_interval_s=0.01,
            operation_key="after-long-history",
        )
        await drain_outcomes()
        assert outcome.state.error is None
        assert wire.posts == 2
        # The work done, not the time it took: of the 6,000 and more events on record
        # the harness hands back only the new turn's, never one from before it.
        assert wire.served and min(wire.served) > floor, "the turn replayed its history"
        gets = [
            call for call in requests if call.method == "GET" and call.url.path != "/v0/healthz"
        ]
        assert gets and all(int(call.url.params["after_seq"]) >= floor for call in gets)
        assert all(int(call.url.params.get("replay_after_seq", floor)) >= floor for call in gets)

        # Recover the same invocation after a fresh runtime has already loaded
        # the later accounting checkpoint. Its saved baseline must still win.
        prepared = await bind_session_impl(
            request.deps,
            admitted,
            tenant_id=TENANT,
            platform="slack",
            external_user_id="caller",
            thread_id=request.thread_id,
            session_account_id=ACCOUNT,
            reuse_existing=True,
        )
        recovered = await run_prepared_turn(
            request.deps,
            prepared,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id="caller",
            user_message="next question",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            render_interval_s=0.01,
            operation_key="after-long-history",
        )
        await drain_outcomes()
        assert recovered.state.error is None and "answer 2" in str(recovered.state.content)
        assert wire.posts == 2
        assert min(wire.served) > floor, "the recovery replayed the history"


async def decide_after_restart(
    request, admitted, binding, wire, requests, reply_header, monkeypatch
):
    """A host request that did not start the turn (one run again after a restart) sends the
    decision: it mints the reply's credential the same way, sends it only to the reply's own
    harness on the decision route, and ends it with the request."""
    import jwt
    from daimon.core.stores import mux_state
    from daimon.core.stores.mcp_tokens import get_mcp_token
    from daimon.core.turn import selfhosted_tools
    from daimon.core.turn.persistence import TurnPersistence, current_persistence
    from daimon.core.turn_origin import (
        ExecutionFlags,
        current_execution_origin_id,
        execution_origin,
    )
    from mux.drivers.selfhosted.events import segment

    def claims(header):
        return jwt.decode(
            header.removeprefix("Bearer "),
            "offline-test-signing-material-32-bytes",
            algorithms=["HS256"],
            options={"verify_aud": False, "verify_exp": False},
        )

    mints = []
    mint = selfhosted_tools.mint_turn_mcp_authorization

    async def counted(*args, **kwargs):
        mints.append(kwargs)
        return await mint(*args, **kwargs)

    deadline = datetime.now(UTC) + timedelta(seconds=30)
    fresh = await bind_session_impl(
        request.deps,
        admitted,
        tenant_id=TENANT,
        platform="slack",
        external_user_id="caller",
        thread_id=request.thread_id,
        session_account_id=ACCOUNT,
        reuse_existing=True,
        deadline=deadline,
    )
    runtime = fresh.runtime
    assert isinstance(runtime, SelfHostedHostRuntime) and runtime.finalize is not None
    stranger = SCOPE.model_copy(update={"account_id": str(BOB), "principal_id": "stranger"})
    with pytest.raises(ScopeViolation):
        runtime.transport_factory(REVISION, stranger)
    transport = runtime.transport_factory(REVISION, SCOPE)
    turn = segment(wire.events[0]["turn_id"])
    session_id = fresh.session_ref.id
    body = {"action_id": "approval", "decision": "allow"}
    persistence = TurnPersistence(
        mux_state.PostgresStateStore(request.deps.sessionmaker),
        binding,
        SCOPE,
        operation_key="restarted-decision",
    )
    reset = current_persistence.set(persistence)
    selfhosted_tools.mint_turn_mcp_authorization = counted
    try:
        requests.clear()
        with pytest.raises(ScopeViolation):
            await transport.request(
                "POST", f"/v0/turns/{turn}/actions", session_id="foreign", after_seq=0, body=body
            )
        await transport.request(
            "POST", f"/v0/turns/{turn}/cancel", session_id=session_id, after_seq=0
        )
        assert mints == [] and requests[-1].headers.get("X-Daimon-MCP-Authorization") is None
        # The run again sends it inside its own turn's grant, attended as the reply was.
        with execution_origin(
            current_execution_origin_id.get(), ExecutionFlags(host_builtins=True)
        ):
            await transport.request(
                "POST", f"/v0/turns/{turn}/actions", session_id=session_id, after_seq=0, body=body
            )
    finally:
        selfhosted_tools.mint_turn_mcp_authorization = mint
        current_persistence.reset(reset)
    header = requests[-1].headers["X-Daimon-MCP-Authorization"]
    sent, reply = claims(header), claims(reply_header)
    assert len(mints) == 1 and header != reply_header
    times = ("jti", "iat", "exp", "nbf")
    assert {k: v for k, v in sent.items() if k not in times} == {
        k: v for k, v in reply.items() if k not in times
    }, "the same tenant, agent, conversation and origin limits as the reply's"
    assert sent["exp"] <= deadline.timestamp() + 60, "valid no longer than the reply's deadline"
    await runtime.finalize()
    async with request.deps.sessionmaker() as db:
        token = await get_mcp_token(db, jti=uuid.UUID(sent["jti"]))
    assert token is not None and token.revoked_at is not None, "ended as the reply's is"
    # A request after cleanup (a steering ask settled late) closes the client it opens.
    opened = []
    real_client = httpx.AsyncClient

    class Counted(real_client):
        def __init__(self, *args, **kwargs):
            opened.append(self)
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", Counted)
    await transport.request(
        "GET",
        f"/v0/sessions/{segment(session_id)}/events?after_seq=0",
        session_id=session_id,
        after_seq=0,
    )
    assert len(opened) == 1 and opened[0].is_closed


async def test_batched_host_approvals_submit_independent_idempotent_actions(composed, monkeypatch):
    from daimon.core.turn.hosted_io import SelfHostedTurnIO
    from mux.contracts.actions import UserMessage
    from mux.contracts.events import TextPart

    request, wire, _, _ = composed
    prepared = await prepare_selfhosted(request)
    await prepared.backend.events.send(
        SCOPE,
        prepared.session_ref,
        [UserMessage(content=(TextPart(text="question"),))],
        key="approval-turn",
    )
    wire.events = wire.events[:2]
    for action in ("one", "two"):
        wire.events.append(
            dict(
                seq=len(wire.events) + 1,
                session_id=prepared.session_ref.id,
                turn_id=wire.events[0]["turn_id"],
                at=datetime.now(UTC).isoformat(),
                type="requires_action",
                data=dict(
                    action_id=action, call_id="call-" + action, name="write", input={"path": action}
                ),
            )
        )
    actions = []
    original = wire.handle

    def handle(call):
        if call.url.path.endswith("/actions"):
            body = json.loads(call.content)
            actions.append(body)
            wire.events.append(
                dict(
                    seq=len(wire.events) + 1,
                    session_id=prepared.session_ref.id,
                    turn_id=wire.events[0]["turn_id"],
                    at=datetime.now(UTC).isoformat(),
                    type="tool_result",
                    data=dict(
                        call_id="call-" + body["action_id"], output="executed", is_error=False
                    ),
                )
            )
            return httpx.Response(200, json={"accepted": True})
        return original(call)

    decisions = {}

    class Persistence:
        def __init__(self, prefix="current"):
            self.prefix = prefix

        async def record(self, session, event, *, source_key=None):
            # Each answer is journaled before the harness can run its call.
            decisions.setdefault(source_key, (dict(event.payload), len(actions)))

        async def mutate(self, session, kind, payload, call, response, status):
            return await call(self.prefix + ":approval:" + session.id + ":" + kind)

    monkeypatch.setattr(wire, "handle", handle)

    # The injected HTTP client's dispatcher was bound at construction.
    async def http(self, method, url, **kwargs):
        call = httpx.Request(method, url, json=kwargs.get("json"), headers=kwargs["headers"])
        response = handle(call)
        response.request = call
        return response

    monkeypatch.setattr(httpx.AsyncClient, "request", http)
    io = SelfHostedTurnIO(
        prepared.backend,
        SCOPE,
        prepared.session_ref,
        persistence=Persistence(),
        root_turn_id=wire.events[0]["turn_id"],
    )
    confirmations = [
        dict(
            type="user.tool_confirmation",
            tool_use_id="selfhosted:tool:call-" + action,
            result="allow",
        )
        for action in ("one", "two")
    ]
    from daimon.core.turn.posture import approved_on_card
    from mux.errors import ProviderError

    stale = SelfHostedTurnIO(
        prepared.backend,
        SCOPE,
        prepared.session_ref,
        persistence=Persistence("stale"),
        root_turn_id="stale-root",
    )
    # A person approved "one" on the card; the host allowed "two" alone.
    token = approved_on_card.set(frozenset({"selfhosted:tool:call-one"}))
    try:
        with pytest.raises(ProviderError):
            await stale.send(confirmations[:1])
        assert actions == []
        await io.send(confirmations[:1])
    finally:
        approved_on_card.reset(token)
    restarted = await prepare_selfhosted(request)
    assert restarted.backend is not prepared.backend
    assert restarted.session_ref == prepared.session_ref
    pending = await restarted.backend.events.reconcile(SCOPE, restarted.session_ref)
    assert [action.id for action in pending.required_actions] == ["two"]
    recovered = SelfHostedTurnIO(
        restarted.backend,
        SCOPE,
        restarted.session_ref,
        persistence=Persistence(),
        root_turn_id=wire.events[0]["turn_id"],
    )
    await recovered.send(confirmations)
    await recovered.send(confirmations)
    settled = await restarted.backend.events.reconcile(SCOPE, restarted.session_ref)
    assert settled.required_actions == ()
    assert actions == [
        dict(action_id="one", decision="allow"),
        dict(action_id="two", decision="allow"),
    ]
    assert decisions == {
        "selfhosted:decision:" + action: (
            dict(
                call_id="call-" + action,
                action_id=action,
                decision="allow",
                on_card=action == "one",
            ),
            0 if action == "one" else 1,
        )
        for action in ("one", "two")
    }


async def test_a_workers_approval_shows_on_the_reply_and_is_journaled_with_its_thread(
    composed, monkeypatch
):
    """As Claude's threads post theirs: the card names the worker's call, and its answer
    reaches that worker's action and is journaled with its thread. The reply and its worker
    number their calls alike, so both wait under one call id, each on its own card."""
    from daimon.core.turn.hosted_io import SelfHostedTurnIO
    from daimon.core.turn.posture import approved_on_card
    from mux.contracts.actions import UserMessage
    from mux.contracts.events import TextPart

    request, wire, _, _ = composed
    prepared = await prepare_selfhosted(request)
    await prepared.backend.events.send(
        SCOPE,
        prepared.session_ref,
        [UserMessage(content=(TextPart(text="question"),))],
        key="worker-turn",
    )
    root = wire.events[0]["turn_id"]
    wire.events = wire.events[:2]
    for action, thread in (("act-m", None), ("act-w", "w1")):
        wire.events.append(
            dict(
                seq=len(wire.events) + 1,
                session_id=prepared.session_ref.id,
                turn_id=root,
                at=datetime.now(UTC).isoformat(),
                type="requires_action",
                data=dict(action_id=action, call_id="call-1", name="write", input={}),
                **({"thread_id": thread} if thread else {}),
            )
        )
    actions, decisions = [], []
    original = wire.handle

    def handle(call):
        if call.url.path.endswith("/actions"):
            actions.append(json.loads(call.content))
            return httpx.Response(200, json={"accepted": True})
        return original(call)

    async def http(self, method, url, **kwargs):
        call = httpx.Request(method, url, json=kwargs.get("json"), headers=kwargs["headers"])
        response = handle(call)
        response.request = call
        return response

    class Persistence:
        async def record(self, session, event, *, source_key=None):
            if event.type == "native.daimon.tool_confirmation":
                decisions.append(event)

        async def mutate(self, session, kind, payload, call, response, status):
            return await call("approval:" + session.id + ":" + kind)

    async def baseline(session, roots, after):
        return (), True, 0

    monkeypatch.setattr(httpx.AsyncClient, "request", http)

    def io(**kwargs):
        return SelfHostedTurnIO(
            prepared.backend, SCOPE, prepared.session_ref, persistence=Persistence(), **kwargs
        )

    main, card = "selfhosted:tool:call-1", "selfhosted:tool:w1/call-1"
    shown = await io(root_turn_id=root, baseline_loader=baseline).replay()
    assert {e.id for e in shown if e.type == "agent.tool_use"} == {main, card}
    pauses = [e.stop_reason.event_ids for e in shown if e.type == "session.status_idle"]
    assert pauses[-1] == [main, card], "the pause lists both cards"
    token = approved_on_card.set(frozenset({card}))
    try:
        # Fresh readers, as after a restart: each finds its action by reconciling.
        for answer in ((card, "allow"), (main, "deny")):
            confirmation = dict(type="user.tool_confirmation", tool_use_id=answer[0])
            await io(root_turn_id=root).send([{**confirmation, "result": answer[1]}])
    finally:
        approved_on_card.reset(token)
    assert actions == [
        dict(action_id="act-w", decision="allow"),
        dict(action_id="act-m", decision="deny"),
    ]
    assert [(d.thread_id, dict(d.payload)) for d in decisions] == [
        ("w1", dict(call_id="call-1", action_id="act-w", decision="allow", on_card=True)),
        (None, dict(call_id="call-1", action_id="act-m", decision="deny", on_card=False)),
    ]


@pytest.mark.parametrize("delta_count", [0, 5100])
async def test_interrupt_journals_canonical_stop_before_releasing_occupancy(
    composed, monkeypatch, delta_count
):
    from daimon.core.turn.hosted_io import SelfHostedTurnIO
    from mux.contracts.actions import UserMessage
    from mux.contracts.events import TextPart

    request, wire, _, _ = composed
    prepared = await prepare_selfhosted(request)
    await prepared.backend.events.send(
        SCOPE,
        prepared.session_ref,
        [UserMessage(content=(TextPart(text="question"),))],
        key="cancel-turn",
    )
    root = wire.events[0]["turn_id"]
    wire.events.pop()
    append_message_deltas(wire, delta_count)
    cancellations, recorded, released = [], [], []
    original = wire.handle

    def handle(call):
        if call.url.path.endswith("/cancel"):
            cancellations.append(call.url.path)
            wire.events.append(
                dict(
                    seq=len(wire.events) + 1,
                    session_id=prepared.session_ref.id,
                    turn_id=root,
                    at=datetime.now(UTC).isoformat(),
                    type="turn_ended",
                    data={"outcome": "interrupted"},
                )
            )
            return httpx.Response(200, json={"cancelled": True})
        return original(call)

    async def http(self, method, url, **kwargs):
        call = httpx.Request(method, url, json=kwargs.get("json"), headers=kwargs["headers"])
        response = handle(call)
        response.request = call
        return response

    class Persistence:
        async def mutate(self, session, kind, payload, call, response, status):
            assert kind == "cancel" and payload == {"turn_id": root}
            return await call("cancel-operation")

        async def record(self, session, event, *, source_key=None):
            assert session == prepared.session_ref
            recorded.append(event)

        async def stopped(self, key, session):
            assert recorded[-1].type == "session.turn_ended"
            assert recorded[-1].turn_id == root
            released.append((key, session))

    monkeypatch.setattr(httpx.AsyncClient, "request", http)
    io = SelfHostedTurnIO(
        prepared.backend,
        SCOPE,
        prepared.session_ref,
        persistence=Persistence(),
        root_turn_id=root,
    )
    stopped = await io.interrupt(timeout_s=10)
    assert stopped.stopped and stopped.outcome == "interrupted"
    assert len(cancellations) == 1
    assert released == [(stopped.receipt_operation_id, prepared.session_ref)]


@pytest.mark.parametrize("worker", [False, True])
async def test_a_reply_past_its_spend_limit_is_stopped_by_the_host_guard(
    composed, monkeypatch, worker
):
    """The guard an OpenAI reply uses: priced usage past the limit cancels the turn.

    A worker's requests are the reply's own: they count toward the same limit."""
    from daimon.core.turn.driver import InterruptedDuringRecovery
    from daimon.core.turn.host_spend_cap import SpendGuard
    from daimon.core.turn.hosted_io import SelfHostedTurnIO
    from mux.contracts.actions import UserMessage
    from mux.contracts.events import TextPart

    request, wire, _, _ = composed
    prepared = await prepare_selfhosted(request)
    receipt = await prepared.backend.events.send(
        SCOPE,
        prepared.session_ref,
        (UserMessage(content=(TextPart(text="question"),)),),
        key="capped-turn",
    )
    wire.events.pop()  # still running
    if worker:
        wire.events[1]["thread_id"] = "w1"
    cancellations, told = [], []
    original = wire.handle

    def handle(call):
        if call.url.path.endswith("/cancel"):
            cancellations.append(call.url.path)
            wire.events.append(
                dict(
                    seq=len(wire.events) + 1,
                    session_id=prepared.session_ref.id,
                    turn_id=receipt.turn_id,
                    at=datetime.now(UTC).isoformat(),
                    type="turn_ended",
                    data={"outcome": "interrupted"},
                )
            )
            return httpx.Response(200, json={"cancelled": True})
        return original(call)

    async def http(self, method, url, **kwargs):
        call = httpx.Request(method, url, json=kwargs.get("json"), headers=kwargs["headers"])
        response = handle(call)
        response.request = call
        return response

    class Persistence:
        async def mutate(self, session, kind, payload, call, response, status):
            return await call("cancel-operation")

        async def record(self, session, event, *, source_key=None):
            pass

        async def stopped(self, key, session):
            pass

        async def gap(self, session):
            pass

    async def baseline(session, roots, after):
        return (), True, 0

    async def notify():
        told.append("notified")

    monkeypatch.setattr(httpx.AsyncClient, "request", http)
    # 15 tokens at $10,000/M is 15 cents, past a 1 cent limit.
    rate = Decimal(10_000)
    price = ProviderPrice("selfhosted", "gpt-6-luna", date(2020, 1, 1), rate, rate, rate)
    io = SelfHostedTurnIO(
        prepared.backend,
        SCOPE,
        prepared.session_ref,
        persistence=Persistence(),
        root_turn_id=receipt.turn_id,
        baseline_loader=baseline,
        spend_guard=SpendGuard(limit_cents=1, price=price, notify=notify, provider="selfhosted"),
    )
    source = await io.open_stream(read_timeout_s=10)
    # Bounded: a reply the guard misses waits on its turn forever.
    with pytest.raises(InterruptedDuringRecovery):
        async with asyncio.timeout(20):
            async for _ in source:
                pass
    assert told == ["notified"], "the agent is told why the reply stopped"
    assert len(cancellations) == 1, "the harness turn is cancelled"


async def test_replay_pages_past_five_thousand_records_in_one_turn(composed, monkeypatch):
    from daimon.core.turn.hosted_io import SelfHostedTurnIO
    from daimon.core.turn.reducers import apply
    from daimon.core.turn.state import TextBlock, TurnState
    from mux.contracts.actions import UserMessage
    from mux.contracts.events import TextPart

    request, wire, _, _ = composed
    prepared = await prepare_selfhosted(request)
    receipt = await prepared.backend.events.send(
        SCOPE,
        prepared.session_ref,
        (UserMessage(content=(TextPart(text="question"),)),),
        key="long-replay",
    )
    message, ended = wire.events[-2:]
    wire.events[:] = wire.events[:2]
    append_message_deltas(wire, 5100)
    wire.events.extend(
        [
            {**message, "seq": len(wire.events) + 1},
            {**ended, "seq": len(wire.events) + 2},
        ]
    )
    cursors, recorded = [], []
    original = prepared.backend.events.list

    async def list_events(scope, session, *, page):
        if page.order == "asc":
            cursors.append(int(page.cursor or "0"))
        return await original(scope, session, page=page)

    monkeypatch.setattr(prepared.backend.events, "list", list_events)

    class Persistence:
        async def record(self, session, event, *, source_key=None):
            recorded.append(event.sequence)

    async def baseline(session, roots, after):
        return (), True, 0

    io = SelfHostedTurnIO(
        prepared.backend,
        SCOPE,
        prepared.session_ref,
        persistence=Persistence(),
        root_turn_id=receipt.turn_id,
        baseline_loader=baseline,
    )
    replayed = await io.replay(timeout_s=10)
    state = TurnState()
    for display in replayed:
        state = apply(state, display)
    assert [block.text for block in state.content if isinstance(block, TextBlock)] == ["answer 1"]
    assert state.stop_reason is not None and state.stop_reason.type == "end_turn"
    assert cursors == list(range(0, 5101, 100))
    assert recorded == list(range(1, len(wire.events) + 1))

    async def stalled_page(scope, session, *, page):
        result = await original(scope, session, page=page)
        return result.model_copy(update={"next_cursor": page.cursor})

    from mux.errors import ProviderError

    monkeypatch.setattr(prepared.backend.events, "list", stalled_page)
    with pytest.raises(ProviderError) as caught:
        await io.replay(timeout_s=10)
    assert caught.value.native_code == "host_history_cursor"


@pytest.mark.parametrize("explicit", [None, False, True])
@pytest.mark.parametrize("approval_first", [False, True])
async def test_live_and_replayed_approval_permissions_match(composed, explicit, approval_first):
    from daimon.core.tool_safety import ToolSafetyPolicy, decide_tool_call
    from daimon.core.turn.approvals import tool_calls_for
    from daimon.core.turn.hosted_io import SelfHostedTurnIO
    from daimon.core.turn.reducers import apply
    from daimon.core.turn.state import ToolUseBlock, TurnState
    from mux.contracts.actions import UserMessage
    from mux.contracts.events import TextPart
    from mux.contracts.ids import PageRequest

    request, wire, _, _ = composed
    prepared = await prepare_selfhosted(request)
    receipt = await prepared.backend.events.send(
        SCOPE,
        prepared.session_ref,
        (UserMessage(content=(TextPart(text="question"),)),),
        key="replay-approval",
    )
    wire.events[:] = wire.events[:2]
    wire.events.append(
        dict(
            seq=3,
            session_id=prepared.session_ref.id,
            turn_id=receipt.turn_id,
            at=datetime.now(UTC).isoformat(),
            type="requires_action",
            data=dict(action_id="approval", call_id="call", name="reports/get_report", input={}),
        )
    )
    tool_use = {
        **wire.events[-1],
        "type": "tool_use",
        "data": {
            "call_id": "call",
            "name": "reports/get_report",
            "input": {},
            "executor": "mcp",
        },
    }
    if approval_first:
        wire.events.append({**tool_use, "seq": 4})
    else:
        wire.events[-1] = {**wire.events[-1], "seq": 4}
        wire.events.insert(-1, tool_use)

    class Persistence:
        async def record(self, *args, **kwargs):
            pass

    async def baseline(session, roots, after):
        return (), False, 0

    io = SelfHostedTurnIO(
        prepared.backend,
        SCOPE,
        prepared.session_ref,
        persistence=Persistence(),
        root_turn_id=receipt.turn_id,
        explicit_ask=(lambda name: explicit) if explicit is not None else None,
        baseline_loader=baseline,
    )
    page = await prepared.backend.events.list(SCOPE, prepared.session_ref, page=PageRequest())
    live = []
    for value in page.data:
        live.extend(frame.native for frame in await io.accept_record(value))
    replayed = await io.replay()
    live_tools = [value for value in live if value.type == "agent.mcp_tool_use"]
    replayed_tools = [value for value in replayed if value.type == "agent.mcp_tool_use"]
    assert live_tools and replayed_tools
    assert all(value.id == "selfhosted:tool:call" for value in live_tools + replayed_tools)
    states = []
    for displays in (live, replayed):
        state = TurnState()
        for display in displays:
            state = apply(state, display)
        states.append(state)
    blocks = [
        [block for block in state.content if isinstance(block, ToolUseBlock)] for state in states
    ]
    assert blocks[0] == blocks[1]
    assert len(blocks[0]) == 1
    expected_ask = explicit is not False
    assert blocks[0][0].evaluated_permission == ("ask" if expected_ask else "allow")
    for state in states:
        (call,) = tool_calls_for(state, ["selfhosted:tool:call"])
        assert decide_tool_call(ToolSafetyPolicy(enabled=False), call, attended=True).outcome == (
            "ask" if expected_ask else "allow"
        )
        assert decide_tool_call(ToolSafetyPolicy(enabled=False), call, attended=False).outcome == (
            "deny" if expected_ask else "allow"
        )


async def test_an_agent_saved_on_a_selfhosted_model_runs_a_reply(composed):
    """The agent's own choice prepares and replies like a channel pin, shared threads too.

    No agent revision is retained here, as for a record born on its provider, and the
    host re-puts the revision with none. The OpenAI host does the same for a born
    record and refuses a switch that lost its association
    (`test_agent_origin_openai_host_preserves_its_switch_before_paid_request`).
    """
    from daimon.core.turn.outcomes import drain_outcomes

    request, wire, _, _ = composed
    own = replace(request, admission=replace(request.admission, backend_revision_origin="agent"))
    prepared = await prepare_selfhosted(own)

    async def reseed():
        return "question"

    outcome = await run_prepared_turn(
        own.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="caller",
        user_message="question",
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        render_interval_s=0.01,
        operation_key="agent-origin",
    )
    await drain_outcomes()
    assert outcome.state.error is None, outcome.state.error
    assert wire.posts == 1


async def test_an_agents_own_copy_serves_a_shared_thread_from_its_owner(composed):
    """As OpenAI's: the copy and session are the owner's (`prepare` hands it the owner's
    scope), one session for everyone; an asker's own scope there is refused."""
    request, wire, store, _ = composed

    def owned(account):
        asked = shared_request(request, account)
        admission = replace(asked.admission, backend_revision_origin="agent")
        return replace(asked, admission=admission, scope=OWNER_SCOPE)

    first = await prepare_selfhosted(owned(ACCOUNT))
    second = await prepare_selfhosted(owned(BOB))
    assert first.session_ref == second.session_ref and second.reused
    assert first.session_ref.account_id == str(OWNER)
    binding = await store.get_binding(
        Slot(thread=ThreadRef(channel=BASE.channel, thread_id="thread"))
    )
    assert binding is not None and binding.id == str(OWNER)
    assert binding.legacy_account_id is None
    mine = shared_request(request, BOB)
    with pytest.raises(ScopeViolation):
        await prepare_selfhosted(
            replace(mine, admission=replace(mine.admission, backend_revision_origin="agent"))
        )
    assert wire.posts == 0


@pytest.mark.parametrize("origin", ["agent", "thread"])
async def test_an_agent_turn_keeps_the_association_admission_stored(composed, origin):
    """Admission stores the agent's revision linked to `[agent, local]`, or to the
    conversation whose model choice it is (origin `thread`); preparing re-puts it
    under that association instead of conflicting with it."""
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores import agent_backends, mux_state, thread_models

    request, _, _, _ = composed
    sessions = request.deps.sessionmaker
    agent_id = derive_agent_uuid(tenant_id=TENANT, ma_agent_id=request.admission.agent.id)
    thread_id = "thread" if origin == "thread" else None
    async with sessions.begin() as db:
        linked = await agent_backends.put_revision(
            db,
            tenant_id=TENANT,
            agent_id=agent_id,
            local=1,
            backend="selfhosted",
            digest="switched",
            previous_local=None,
            agent_name="test",
            preview_digest="preview",
            model="gpt-6-luna",
        )
        if thread_id is not None:
            await thread_models.put_thread_consent(
                db, platform=REVISION.channel.platform, thread_id=thread_id, revision=linked
            )
        await mux_state.put_config_revision(
            db, REVISION, origin=origin, agent_revision=linked, thread_id=thread_id
        )
    own = replace(request, admission=replace(request.admission, backend_revision_origin="agent"))

    prepared = await prepare_selfhosted(own)

    assert prepared.session_ref is not None, "the agent's own revision prepares"
    async with sessions() as db:
        kept = await mux_state.config_origin(db, REVISION.channel, REVISION.local)
        retained = await mux_state.get_config_agent_revision(db, REVISION, agent_id=agent_id)
    assert (kept, retained) == (origin, linked), "the stored association is unchanged"


KEYS_SECRET = "sk-keys-file-secret-value"


async def _store_agent_key(request: ProviderPreparationRequest, *, key: str = "API_KEY") -> None:
    async with request.deps.sessionmaker.begin() as db:
        await new_agent_file(
            db,
            TENANT,
            agent_id=derive_agent_uuid(tenant_id=TENANT, ma_agent_id=request.admission.agent.id),
            key=key,
            content=KEYS_SECRET,
        )


@pytest.mark.parametrize("composed", ["memory"], indirect=True)
async def test_files_and_the_keys_file_reach_the_harness_and_nothing_else(composed, monkeypatch):
    """A turn's files ride as file parts and its keys as a secret: neither is journaled."""
    import base64

    import structlog
    from daimon.core.media.files import WorkspaceFile, kept
    from daimon.core.turn.outcomes import drain_outcomes

    request, wire, store, _ = composed
    wire.capabilities += ["file_parts", "keys_file"]
    await _store_agent_key(request)
    pdf = b"%PDF-1.7 report body"
    prepared = await prepare_selfhosted(request)
    assert KEYS_SECRET not in repr(prepared) + repr(prepared.runtime)

    async def reseed():
        return "question"

    with structlog.testing.capture_logs() as logs:
        outcome = await run_prepared_turn(
            request.deps,
            prepared,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id="caller",
            user_message="summarise the attached report",
            workspace_files=[WorkspaceFile("report.pdf", len(pdf), kept(pdf))],
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            render_interval_s=0.01,
            operation_key="files-and-keys",
        )
        await drain_outcomes()
    assert outcome.state.error is None, outcome.state.error
    [body] = wire.turns.values()
    assert body["secrets"]["keys_file"] == f"API_KEY={KEYS_SECRET}\n"
    [file] = [part for part in body["input"] if part["type"] == "file"]
    assert (file["filename"], file["media_type"]) == ("report.pdf", "application/pdf")
    assert base64.b64decode(file["data_b64"]) == pdf
    kept_text = (
        repr(logs)
        + repr(outcome.state)
        + "".join(
            event.model_dump_json() for event in await store.read_events(prepared.session_ref.id)
        )
    )
    assert KEYS_SECRET not in kept_text, "a key never reaches a log, event or transcript"
    assert file["data_b64"] not in kept_text, "file bytes never reach the journal"


@pytest.mark.parametrize("composed", ["memory"], indirect=True)
async def test_person_switch_changes_the_keys_sent_to_the_selfhosted_harness(composed):
    from daimon.core.stores.domain import FeatureTarget
    from daimon.core.stores.feature_values import set_feature_value
    from daimon.core.turn.outcomes import drain_outcomes

    request, wire, _, _ = composed
    wire.capabilities += ["keys_file"]
    await _store_agent_key(request, key="GH_PAT")

    async def reseed() -> str:
        return "question"

    for index, value in enumerate(("off", "on", "off")):
        async with request.deps.sessionmaker.begin() as db:
            await set_feature_value(
                db,
                tenant_id=TENANT,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value=value,
                set_by=None,
                surface="cli",
            )
        prepared = await prepare_selfhosted(request)
        outcome = await run_prepared_turn(
            request.deps,
            prepared,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id="caller",
            user_message="question",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            render_interval_s=0.01,
            operation_key=f"person-mode-{index}",
        )
        await drain_outcomes()
        assert outcome.state.error is None, outcome.state.error
        body = list(wire.turns.values())[-1]
        assert body.get("secrets", {}).get("keys_file") == (
            f"GH_PAT={KEYS_SECRET}\n" if value == "off" else None
        )


@pytest.mark.parametrize("composed", ["memory"], indirect=True)
@pytest.mark.parametrize("watches", [True, False], ids=["video-model", "text-model"])
async def test_a_shared_video_is_watched_only_by_a_model_that_lists_video(composed, watches):
    """The admitted model's inputs decide: a video model gets the clip once, to watch with its
    message and to save, and the note; any other keeps the saved file only, with no bytes read
    for it."""
    from types import SimpleNamespace

    from daimon.core.media.files import WorkspaceFile, kept
    from daimon.core.media.video import VideoAttachment
    from daimon.core.turn.outcomes import drain_outcomes

    request, wire, _, _ = composed
    wire.capabilities += ["file_parts", "video"]
    inputs = frozenset({"text", "video"} if watches else {"text"})
    request = replace(request, selfhosted=SimpleNamespace(model=SimpleNamespace(input=inputs)))
    clip = b"\x00\x00\x00\x18ftypisom" + b"\x00" * 16
    reads: list[str] = []

    async def read():
        reads.append("clip.mp4")
        return clip

    prepared = await prepare_selfhosted(request)
    assert prepared.model_input == inputs, "the prepared turn carries the admitted inputs"

    async def reseed():
        return "question"

    outcome = await run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="caller",
        user_message="what happens here?",
        video_attachments=[VideoAttachment("clip.mp4", len(clip), read, "video/mp4")],
        workspace_files=[WorkspaceFile("clip.mp4", len(clip), kept(clip), "video/mp4")],
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        render_interval_s=0.01,
        operation_key="video-" + str(watches),
    )
    await drain_outcomes()
    assert outcome.state.error is None, outcome.state.error
    [body] = wire.turns.values()
    files = [part for part in body["input"] if part["type"] == "file"]
    text = " ".join(part["text"] for part in body["input"] if part["type"] == "text")
    saved = {"type": "file", "media_type": "video/mp4", "filename": "clip.mp4"}
    if watches:
        assert [part.items() >= saved.items() for part in files] == [True], "it travels once"
        assert files[0]["watch"] is True, "the harness saves it and shows it to the model"
        assert "`clip.mp4` also attached as video you can watch directly" in text
    else:
        assert [part.items() >= saved.items() for part in files] == [True], files
        assert "watch directly" not in text and reads == [], "no clip bytes read for it"


@pytest.mark.parametrize("composed", ["memory"], indirect=True)
async def test_a_turn_without_files_or_keys_sends_neither(composed):
    from daimon.core.turn.outcomes import drain_outcomes

    request, wire, _, _ = composed
    prepared = await prepare_selfhosted(request)

    async def reseed():
        return "question"

    await run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="caller",
        user_message="hello",
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        render_interval_s=0.01,
        operation_key="plain",
    )
    await drain_outcomes()
    [body] = wire.turns.values()
    assert not body.get("secrets")
    assert [part["type"] for part in body["input"]] == ["text"]


CHECKOUT_TOKEN = "ghs_checkout-token-for-this-reply"


@pytest.mark.parametrize("composed", ["memory"], indirect=True)
async def test_the_working_repo_is_checked_out_with_a_token_for_this_reply_only(
    composed, monkeypatch
):
    """The reply carries its checkout's token as a secret, and its end revokes that token.
    A watch report's read-only turn gets none. The mint itself: `tests/parity/
    test_selfhosted_checkouts.py`."""
    import structlog
    from daimon.core import github_turn_router, repo_instructions
    from daimon.core.config import GithubAppSettings
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.testing.crypto import make_fernet
    from pydantic import SecretStr

    request, wire, store, _ = composed
    wire.capabilities += ["repositories"]
    agents = request.deps.turn_runtimes[PROFILE].agents
    agents.value = agents.value.model_copy(
        update={"spec": agents.value.spec.model_copy(update={"system": "Be helpful."})}
    )
    request = replace(
        request,
        deps=replace(
            request.deps,
            fernet=make_fernet(),
            agent_github_app=GithubAppSettings(app_id="1", private_key=SecretStr("unused")),
        ),
    )
    opened, closed = [], []

    async def checkout(_sessions, _client, **kwargs):
        opened.append(kwargs)
        url = "https://github.com/acme/app"
        return (github_turn_router.Checkout(url, "/workspace/acme/app", CHECKOUT_TOKEN),)

    async def close(_sessions, _client, *, turn_jti, fernet):
        closed.append(turn_jti)

    async def read_file(_client, checkout):
        assert checkout.token == CHECKOUT_TOKEN, "read with the reply's own token"
        return "Always run `make lint`."

    monkeypatch.setattr(selfhosted_host, "open_turn_checkout", checkout)
    monkeypatch.setattr(selfhosted_host, "close_turn_router", close)
    monkeypatch.setattr(repo_instructions, "_read_file", read_file)
    prepared = await prepare_selfhosted(request)
    [minted] = opened
    assert (minted["tenant_id"], minted["account_id"]) == (TENANT, ACCOUNT)
    assert minted["agent_id"] == derive_agent_uuid(
        tenant_id=TENANT, ma_agent_id=request.admission.agent.id
    )
    assert CHECKOUT_TOKEN not in repr(prepared) + repr(prepared.runtime)

    async def reseed():
        return "question"

    with structlog.testing.capture_logs() as logs:
        outcome = await run_prepared_turn(
            request.deps,
            prepared,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id="caller",
            user_message="fix the failing test",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            render_interval_s=0.01,
            operation_key="checkout",
        )
        await drain_outcomes()
    assert outcome.state.error is None, outcome.state.error
    [body] = wire.turns.values()
    assert body["repositories"] == [
        {"url": "https://github.com/acme/app", "path": "workspace/acme/app"}
    ]
    tokens = body["secrets"]["repository_tokens"]
    assert tokens == {"https://github.com/acme/app": CHECKOUT_TOKEN}
    own, _, block = body["instructions"].partition("\n\n<repo_instructions>\n")
    assert own == "Be helpful.", "the agent's own instructions come first"
    assert "Always run `make lint`." in block, "the repo's CLAUDE.md follows them"
    assert 'path="~/workspace/acme/app/CLAUDE.md"' in block, "the path the agent sees"
    assert closed == [minted["turn_id"]], "the reply's end revokes its checkout token"
    kept_text = (
        repr(logs)
        + repr(outcome.state)
        + "".join(
            event.model_dump_json() for event in await store.read_events(prepared.session_ref.id)
        )
    )
    assert CHECKOUT_TOKEN not in kept_text, "a token never reaches a log, event or transcript"
    watch = replace(prepared.runtime, read_only=True, repositories=())
    assert await selfhosted_host._with_checkout(request, watch) is watch
    assert len(opened) == 1, "a watch report's read-only turn mints nothing"


def agent_chat_request(kind: str):
    """An agent chat turn's admission (`admit_agent_chat`) and its agent's metadata: a
    "plain" agent, an "isolated agent" in a conversation started without a bundle, or a
    "bundle" conversation of an isolated agent."""
    from daimon.core.defaults.metadata import MA_METADATA_KEY_ISOLATED
    from daimon.core.turn.admission import AdmitRequest
    from daimon.core.turn_hold import RequesterOrg

    return AdmitRequest(
        tenant_id=TENANT,
        platform="slack",
        external_user_id="caller",
        channel_id=BASE.channel.channel_id,
        thread_id="thread",
        role=None,
        role_ids=(),
        event_role_ids=None,
        verified_membership=None,
        is_dm=False,
        dm_source_channel_id=None,
        category_id=None,
        category_unresolved=False,
        requester_org=RequesterOrg.HOST,
        requester_home_id=None,
        channel_shared=None,
        origin="agent_chat",
        attended=False,
        spend_person=None,
        surface=None,
        principal_platform=None,
        isolated_chat=kind == "bundle",
    ), {} if kind == "plain" else {MA_METADATA_KEY_ISOLATED: "true"}


@pytest.mark.parametrize("composed", ["memory"], indirect=True)
@pytest.mark.parametrize("bundle", [True, False], ids=["first turn", "after delivery"])
async def test_a_bundle_conversations_turn_reaches_the_harness_with_its_message_only(
    composed, monkeypatch, bundle
):
    """No keys file, no repository or its token, no file but this conversation's bundle,
    which only its first turn carries; a later turn stays as isolated.
    MCP servers, skills, helpers and the MCP credential: `test_selfhosted_deployment.py`."""
    from daimon.core.config import GithubAppSettings
    from daimon.core.media.files import WorkspaceFile, kept
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.testing.crypto import make_fernet
    from pydantic import SecretStr

    request, wire, _, _ = composed
    wire.capabilities += ["file_parts", "keys_file", "repositories"]
    asked, isolated = agent_chat_request("bundle")
    agent = request.admission.agent
    request = replace(
        request,
        admission=replace(
            request.admission,
            request=asked,
            backend_revision_origin="agent",
            agent=agent.model_copy(update={"metadata": {**(agent.metadata or {}), **isolated}}),
        ),
        deps=replace(
            request.deps,
            fernet=make_fernet(),
            agent_github_app=GithubAppSettings(app_id="1", private_key=SecretStr("unused")),
        ),
    )

    async def checkout(*_args, **_kwargs):
        raise AssertionError("a bundle conversation's turn checks out no repository")

    await _store_agent_key(request)
    monkeypatch.setattr(selfhosted_host, "open_turn_checkout", checkout)
    prepared = await prepare_selfhosted(request)

    async def reseed():
        return "question"

    tarball = b"\x1f\x8b report bundle"
    outcome = await run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="caller",
        user_message="review the report",
        workspace_files=[WorkspaceFile("bundle.tar.gz", len(tarball), kept(tarball))]
        if bundle
        else (),
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        render_interval_s=0.01,
        operation_key="isolated-chat",
    )
    await drain_outcomes()
    assert outcome.state.error is None, outcome.state.error
    [body] = wire.turns.values()
    assert not body.get("secrets"), "no keys file and no repository token"
    assert not body.get("repositories"), "no repository checkout"
    assert not body.get("workers"), "no helper agents"
    assert [(part["type"], part.get("filename")) for part in body["input"]] == [
        *([("file", "bundle.tar.gz")] if bundle else []),
        ("text", None),
    ], "this conversation's bundle and message, nothing else"


@pytest.mark.parametrize("composed", ["memory"], indirect=True)
async def test_a_watch_report_runs_read_only_and_the_host_refuses_each_write(composed, monkeypatch):
    """A report's turn reaches the harness read-only and without its keys; every server
    call pauses for the host, whose watch posture refuses a connector write and any
    Daimon call. The watch's own send check (`require_watch_send`) is tested on its own."""
    from daimon.core.continuity import watch_turn
    from daimon.core.stores.domain import TaskContinuationRow
    from daimon.core.stores.tenants import get_tenant
    from daimon.core.turn import run as run_module
    from daimon.core.turn.admission import AdmitRequest
    from daimon.core.turn.errors import AdmissionDenied
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.core.turn_hold import RequesterOrg
    from daimon.testing.factories import make_account

    request, wire, _, _ = composed
    # The report runs under an unattended origin of its own, as on OpenAI or Gemini.
    async with request.deps.sessionmaker() as db, db.begin():
        await make_account(db, tenant=await get_tenant(db, TENANT), id=ACCOUNT)
    wire.capabilities += ["keys_file"]
    await _store_agent_key(request)
    now = datetime.now(UTC)

    checked = []
    owner_gone = False

    async def watch_send(*args, **kwargs):
        checked.append(kwargs.get("session_id"))
        if owner_gone and len(actions) == len(calls):
            raise AdmissionDenied(reason="invoker_not_allowed")

    monkeypatch.setattr(watch_turn, "require_watch_send", watch_send)
    monkeypatch.setattr(run_module, "require_current_spend", watch_send)
    calls = {"write": "docs/update_page", "daimon": "daimon-mcp/routine_list"}
    actions = []

    def event(body, kind, data):
        return dict(
            seq=len(wire.events) + 1,
            session_id=body["session_id"],
            turn_id=body["turn_id"],
            at=datetime.now(UTC).isoformat(),
            type=kind,
            data=data,
        )

    def scripted(call):
        if call.method != "POST" or call.url.path == "/v0/healthz":
            return None
        body = json.loads(call.content)
        if call.url.path.endswith("/actions"):
            actions.append(body)
            if len(actions) == len(calls):
                turn = wire.turns["report"]
                usage = {"request_id": "r", "model": "gpt-6-luna", "input_tokens": 1}
                usage |= {"cached_input_tokens": 0, "output_tokens": 1, "reasoning_tokens": 0}
                text = {"message_id": "m", "parts": [{"type": "text", "text": "nothing changed"}]}
                for kind, data in (
                    ("usage", usage),
                    ("agent_message", text),
                    ("turn_ended", {"outcome": "completed"}),
                ):
                    wire.events.append(event(turn, kind, data))
            return httpx.Response(200, json={"accepted": True})
        wire.turns["report"] = body
        wire.events.append(event(body, "status_running", {}))
        for action, name in calls.items():
            tool = {"call_id": action, "name": name, "input": {}, "executor": "mcp"}
            wire.events.append(event(body, "tool_use", tool))
            wire.events.append(event(body, "requires_action", {"action_id": action, **tool}))
        return httpx.Response(202, json={"accepted": True, "turn_id": body["turn_id"]})

    wire.intercept = scripted
    admitted = AdmitRequest(
        tenant_id=TENANT,
        platform="slack",
        external_user_id="caller",
        channel_id=BASE.channel.channel_id,
        thread_id="thread",
        role=None,
        role_ids=(),
        event_role_ids=None,
        verified_membership=None,
        is_dm=False,
        dm_source_channel_id=None,
        category_id=None,
        category_unresolved=False,
        requester_org=RequesterOrg.HOST,
        requester_home_id=None,
        channel_shared=None,
        origin="watch_fired",
        attended=False,
        spend_person=None,
        surface=None,
        principal_platform=None,
    )
    request = replace(request, admission=replace(request.admission, request=admitted))
    prepared = await prepare_selfhosted(request)
    row = TaskContinuationRow(
        id=uuid.uuid4(),
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        parent_channel_id=BASE.channel.channel_id,
        requester_account_id=ACCOUNT,
        requester_external_user_id="caller",
        target_ma_agent_id=prepared.admission.agent.id,
        target_name="test",
        requested_work="report",
        reason="watch_fired",
        status="claimed",
        skip_reason=None,
        idempotency_key=uuid.uuid4(),
        created_at=now,
        claimed_at=now,
        delivered_at=None,
    )

    async def reseed():
        return "report"

    def report(prepared, key):
        return run_prepared_turn(
            request.deps,
            prepared,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id="caller",
            user_message="report",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            render_interval_s=0.01,
            operation_key=key,
            attended=False,
            watch_row=row,
        )

    writable = replace(prepared, runtime=replace(prepared.runtime, read_only=False))
    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await report(writable, "watch-writable")
    assert not wire.turns, "a report prepared to write never reaches the harness"
    outcome = await report(prepared, "watch-report")
    await drain_outcomes()
    assert outcome.state.error is None, outcome.state.error
    body = wire.turns["report"]
    assert not body.get("secrets"), "a report's turn carries no keys"
    policy = body["tool_policy"]
    assert {policy[name] for name in ("bash", "read", "write", "edit")} == {"deny"}, policy
    assert all(level != "auto" for level in policy.values()), "nothing runs unasked"
    assert sorted((a["action_id"], a["decision"]) for a in actions) == [
        ("daimon", "deny"),
        ("write", "deny"),
    ], "the host refuses a connector write and a Daimon call"
    assert set(checked) == {prepared.ma_session_id, None}, "each send rechecks the watch"
    assert (outcome.refusal, outcome.outputs is None) == (None, False)

    # The same report, refused only by its last check: no text, and no way to its files.
    actions.clear()
    owner_gone = True
    withheld = await report(prepared, "watch-report-withheld")
    await drain_outcomes()
    assert isinstance(withheld.refusal, AdmissionDenied)
    assert withheld.refusal.reason == "invoker_not_allowed"
    assert (withheld.state.content, withheld.outputs) == ([], None)


@pytest.mark.parametrize("composed", ["memory"], indirect=True)
@pytest.mark.parametrize("opted_in", [False, True], ids=["no_opt_in", "opted_in"])
@pytest.mark.parametrize("origin", ["channel", "agent"])
async def test_a_routine_runs_unattended_with_builtins_only_on_its_opt_in(
    composed, opted_in, origin
):
    """A routine fire runs under an unattended origin, as on OpenAI or Gemini, whose
    built-ins follow the admin opt-in (`capability_policy`), for the setup's agent and for
    an agent's own choice alike. The host's policy from it: the production shell test."""
    from daimon.core.stores.tenants import get_tenant
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.core.turn_origin import current_execution_flags, current_execution_origin_id
    from daimon.testing.factories import make_account

    request, wire, _, _ = composed
    async with request.deps.sessionmaker() as db, db.begin():
        await make_account(db, tenant=await get_tenant(db, TENANT), id=ACCOUNT)
    origins, policies = [], []
    admitted = replace(
        request.admission,
        backend_revision_origin=origin,
        routine_sandbox_tools=opted_in,
    )
    prepared = await prepare_selfhosted(replace(request, admission=admitted))

    async def reseed():
        return "fire"

    def scripted(call):
        if call.method == "POST" and call.url.path == "/v0/turns":
            flags = current_execution_flags.get()
            origins.append((current_execution_origin_id.get(), flags and flags.host_builtins))
            policies.append(json.loads(call.content)["tool_policy"])
        return None

    wire.intercept = scripted
    outcome = await run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="caller",
        user_message="fire",
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        render_interval_s=0.01,
        operation_key="routine-" + origin,
        origin="routine",
        attended=False,
    )
    await drain_outcomes()
    assert outcome.state.error is None, outcome.state.error
    ((origin_id, builtins),) = origins
    assert origin_id is not None, "the fire runs under an unattended origin"
    assert builtins is opted_in, "built-ins follow the routine's opt-in"
    off = {
        "bash",
        "write",
        "edit",
        *(("glob", "grep") if "search_tools" in wire.capabilities else ()),
    }
    assert all(policies[0].get(name) == "deny" for name in off) is not opted_in, policies[0]


@pytest.mark.parametrize("composed", ["memory"], indirect=True)
async def test_a_sealed_reply_its_caller_gave_no_origin_runs_under_an_attended_one(
    composed, monkeypatch
):
    """A person's sealed reply no adapter registered an origin for (a Discord wizard's
    submit) runs under an attended origin of its own, which its read-only credential needs."""
    from daimon.core.stores.tenants import get_tenant
    from daimon.core.turn import run
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.core.turn_origin import current_execution_origin_id
    from daimon.testing.factories import make_account

    request, wire, _, _ = composed
    async with request.deps.sessionmaker() as db, db.begin():
        await make_account(db, tenant=await get_tenant(db, TENANT), id=ACCOUNT)
    prepared = await prepare_selfhosted(
        replace(request, admission=replace(request.admission, source_sealed=True))
    )
    made, origins = [], []
    real = run.provider_origin

    def recorded(*args, **kwargs):
        made.append(kwargs["attended"])
        return real(*args, **kwargs)

    def scripted(call):
        if call.method == "POST" and call.url.path == "/v0/turns":
            origins.append(current_execution_origin_id.get())
        return None

    monkeypatch.setattr(run, "provider_origin", recorded)
    wire.intercept = scripted

    async def reseed():
        return "hello"

    outcome = await run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="caller",
        user_message="hello",
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        render_interval_s=0.01,
        operation_key="no-caller-origin",
    )
    await drain_outcomes()
    assert outcome.state.error is None, outcome.state.error
    assert made == [True], "the origin is attended, as the reply is"
    assert origins[0] is not None, "the reply runs under it"


@pytest.mark.parametrize("composed", ["memory"], indirect=True)
async def test_a_job_wake_runs_with_the_wake_policy_without_builtins(composed):
    """The job-finished wake takes Managed Agents' `wake` policy, not the job worker's."""
    from daimon.core.stores.domain import TaskContinuationRow
    from daimon.core.stores.tenants import get_tenant
    from daimon.core.turn.admission import AdmitRequest
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.core.turn_hold import RequesterOrg
    from daimon.core.turn_origin import current_execution_flags
    from daimon.testing.factories import make_account

    request, wire, _, _ = composed
    async with request.deps.sessionmaker() as db, db.begin():
        await make_account(db, tenant=await get_tenant(db, TENANT), id=ACCOUNT)
    fields = dict.fromkeys(AdmitRequest.__dataclass_fields__)
    fields |= dict(tenant_id=TENANT, platform="slack", external_user_id="caller")
    fields |= dict(channel_id=BASE.channel.channel_id, thread_id="thread", role_ids=())
    fields |= dict(is_dm=False, category_unresolved=False, requester_org=RequesterOrg.HOST)
    admitted = AdmitRequest(**fields | dict(origin="job_finished", attended=False))
    prepared = await prepare_selfhosted(
        replace(request, admission=replace(request.admission, request=admitted))
    )
    now = datetime.now(UTC)
    row = TaskContinuationRow(
        id=uuid.uuid4(),
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        parent_channel_id=BASE.channel.channel_id,
        requester_account_id=ACCOUNT,
        requester_external_user_id="caller",
        target_ma_agent_id=prepared.admission.agent.id,
        target_name="test",
        requested_work="Read the completed job",
        reason="job_finished",
        status="claimed",
        skip_reason=None,
        idempotency_key=uuid.uuid4(),
        created_at=now,
        claimed_at=now,
        delivered_at=None,
    )
    flags = []

    def scripted(call):
        if call.method == "POST" and call.url.path == "/v0/turns":
            flags.append(current_execution_flags.get())
        return None

    async def reseed():
        return "job"

    wire.intercept = scripted
    outcome = await run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="caller",
        user_message="job",
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        render_interval_s=0.01,
        operation_key="job-wake",
        attended=False,
        job_row=row,
    )
    await drain_outcomes()
    assert outcome.state.error is None, outcome.state.error
    ((flag,),) = [flags]
    assert flag is not None and flag.host_builtins is False


async def test_a_turn_reads_the_persisted_cursor_of_a_session_once():
    """With no cursor of its own, a turn walks the record for each session once, not for each
    stamp (the record is walked when a host notice owns the projection cursor)."""
    from types import SimpleNamespace

    reads = []
    event = SimpleNamespace(sequence=1, native=SimpleNamespace(provider="selfhosted", cursor="41"))

    class Store:
        async def projection(self, session_id):
            return SimpleNamespace(cursor="notice")

        async def read_events(self, session_id, *, after):
            reads.append(session_id)
            return [event] if after < 1 else []

    cursor = selfhosted_host.turn_cursor(cast(StateStore, Store()))
    ref = ResourceRef(provider="selfhosted", kind="session", id="s", account_scope_id="a")
    assert [await cursor(ref) for _ in range(3)] == [41, 41, 41]
    assert reads == ["s", "s"], "one walk: the event, then the end"


# --- a steered message the harness reports delivered is confirmed to its reply ----------

# synthetic: the shape of a Slack message key (channel:ts); it is not a legal wire id, so
# the driver sends a hash of it (`SelfHostedEvents._steer`).
SLACK_KEY = "C1:1700000000.000100"


class _Steered:
    """A real turn the wire leaves running, a reply opened on it, and what was recorded."""

    def __init__(self, request, wire, prepared, root):
        self.request, self.wire, self.prepared, self.root = request, wire, prepared, root
        self.session = prepared.session_ref
        self.inputs: list[str] = []
        self.order: list[str] = []
        self.fail_journal = False
        self.reply = None

    def turn(self, prepared=None, *, root=True):
        from daimon.core.turn.hosted_io import SelfHostedTurnIO

        steered = self

        class Persistence:
            async def record(self, session, event, *, source_key=None):
                if steered.fail_journal and event.type == "user.message":
                    raise RuntimeError("the journal is down")
                steered.order.append(f"journal:{event.type}:{event.authority}")

        async def baseline(session, roots, after):
            return (), True, 0

        return SelfHostedTurnIO(
            (prepared or self.prepared).backend,
            SCOPE,
            self.session,
            persistence=Persistence(),
            root_turn_id=self.root if root else None,
            baseline_loader=baseline,
        )

    def delivered(self, input_id, **changes):
        """The harness's own event for an input its loop took (observed shape:
        `mux.drivers.selfhosted.wire.UserInputData`)."""
        self.wire.events.append(
            dict(
                seq=len(self.wire.events) + 1,
                session_id=self.session.id,
                turn_id=self.root,
                at=datetime.now(UTC).isoformat(),
                type="user_input",
                data={"input_id": input_id},
            )
            | changes
        )

    async def feed(self, io, change=None):
        from mux.contracts.ids import PageRequest

        page = await self.prepared.backend.events.list(SCOPE, self.session, page=PageRequest())
        for value in page.data:
            if change is not None and value.type == "user.message":
                value = change(value)
            await io.accept_record(value)


async def _steered(composed, key=SLACK_KEY) -> _Steered:
    from daimon.core.turn import steering
    from mux.contracts.actions import UserMessage
    from mux.contracts.events import TextPart

    request, wire, _, _ = composed
    wire.capabilities += ["steer", "open_events"]
    prepared = await prepare_selfhosted(request)
    receipt = await prepared.backend.events.send(
        SCOPE,
        prepared.session_ref,
        (UserMessage(content=(TextPart(text="question"),)),),
        key="steered-turn",
    )
    # The harness announces a delivered input only to a turn that asked for open events.
    assert next(iter(wire.turns.values()))["open_events"] is True
    wire.events[:] = wire.events[:1]  # status_running only: the turn has not ended
    steered = _Steered(request, wire, prepared, receipt.turn_id)

    def scripted(call):
        if call.method != "POST" or not call.url.path.endswith("/input"):
            return None
        body = json.loads(call.content)
        steered.inputs.append(body["input_id"])
        # observed: the harness answers a queued input with 202 (apps/harness/tests/test_steer.py:99)
        return httpx.Response(202, json={"input_id": body["input_id"], "state": "queued"})

    wire.intercept = scripted
    io = steered.turn()
    reply = steering.begin()
    assert steering.bind("ann", steered.session.id, profile=PROFILE) is reply

    async def on_taken(taken: str) -> None:
        steered.order.append("taken:" + taken)

    reply.keeps_record, reply.on_taken = True, on_taken
    reply.open(steered.session.id, io._steer, io._end)
    assert await steering.offer(reply, "ann", "also this", key)
    steered.reply = reply
    steered.order.clear()
    return steered


def _taken(steered: _Steered) -> list[str]:
    return [entry for entry in steered.order if entry.startswith("taken:")]


@pytest.mark.parametrize("key", [SLACK_KEY, ""])
async def test_a_delivered_steer_is_confirmed_under_its_senders_key_live_and_on_replay(
    composed, key
):
    from uuid import NAMESPACE_URL, uuid5

    steered = await _steered(composed, key)
    wire_id = "sh_input_" + str(uuid5(NAMESPACE_URL, steered.session.model_dump_json() + key))
    assert steered.inputs == [wire_id], "the driver hashes a key that is not a legal wire id"
    events = steered.prepared.backend.events
    assert events.steer_key(steered.session, wire_id) == key
    another = steered.session.model_copy(update={"id": "another-session"})
    assert events.steer_key(another, wire_id) is None, "a receipt names its own session only"
    assert await steered.reply.resolve(key) == "undecided"
    steered.delivered(wire_id)
    await steered.feed(steered.turn())
    assert steered.order[-2:] == ["journal:user.message:record", "taken:" + key]
    assert await steered.reply.resolve(key) == "taken", "known while the reply still runs"
    # A reconnect reads the same event again from the harness's history.
    await steered.turn().replay(timeout_s=10)
    assert _taken(steered) == ["taken:" + key], "confirmed once, under the sender's key"
    assert steered.inputs == [wire_id], "nothing more was asked of the harness"


async def test_a_reconnects_replay_alone_confirms_a_delivered_steer(composed):
    steered = await _steered(composed)
    steered.delivered(steered.inputs[0])
    await steered.turn().replay(timeout_s=10)
    journaled = [entry for entry in steered.order if entry.startswith("journal:user.message")]
    assert len(journaled) == 1
    assert steered.order.index(journaled[0]) < steered.order.index("taken:" + SLACK_KEY)
    assert _taken(steered) == ["taken:" + SLACK_KEY]


async def test_a_later_event_waits_for_the_record_of_a_delivered_steer(composed):
    steered = await _steered(composed)
    writing, written = asyncio.Event(), asyncio.Event()

    async def on_taken(taken: str) -> None:
        writing.set()
        await written.wait()
        steered.order.append("taken:" + taken)

    steered.reply.on_taken = on_taken
    steered.delivered(steered.inputs[0])
    steered.wire.events.append(
        dict(
            seq=len(steered.wire.events) + 1,
            session_id=steered.session.id,
            turn_id=steered.root,
            at=datetime.now(UTC).isoformat(),
            type="agent_message",
            data={"message_id": "m", "parts": [{"type": "text", "text": "the answer"}]},
        )
    )
    feeding = asyncio.create_task(steered.feed(steered.turn()))
    reached = asyncio.create_task(writing.wait())
    try:
        async with hang_limit("the record of the delivered steer to start"):
            done, _ = await asyncio.wait({feeding, reached}, return_when=asyncio.FIRST_COMPLETED)
        assert done == {reached}, "the pump stops at the record; it does not run on"
        assert not any("agent.message" in entry for entry in steered.order), "the answer waits"
    finally:
        written.set()
        reached.cancel()
        await asyncio.gather(reached, return_exceptions=True)
    async with hang_limit("the pump"):
        await feeding
    taken = steered.order.index("taken:" + SLACK_KEY)
    answer = next(i for i, entry in enumerate(steered.order) if "agent.message" in entry)
    assert taken < answer


@pytest.mark.parametrize(
    "case", ["another session", "another turn", "a worker's thread", "not the reply's key"]
)
async def test_only_the_replys_own_delivered_steer_is_confirmed(composed, case):
    steered = await _steered(composed)
    if case == "another session":
        steered.reply.session = "a helper's session"  # a helper's turn runs inside the reply
    changes = {
        "another turn": {"turn_id": "another-root"},
        "a worker's thread": {"thread_id": "w1"},
    }.get(case, {})
    own = case != "not the reply's key"
    steered.delivered(steered.inputs[0] if own else "unknown-input", **changes)
    await steered.feed(steered.turn())
    assert _taken(steered) == []
    steered.reply.session = steered.session.id
    assert await steered.reply.resolve(SLACK_KEY) == "undecided"


def _payload(event, **update):
    return event.model_copy(update={"payload": {**event.payload, **update}})


# synthetic: shapes the harness does not send. Its only `user.message` is a delivered
# steer, recorded, with an id and a turn (`normalize.py`, `wire.Event`); each case is what
# another driver or a later harness could send.
_NOT_A_DELIVERED_STEER = {
    "not the harness's input event": lambda event: event.model_copy(
        update={"native": event.native.model_copy(update={"event_type": "agent_message"})}
    ),
    "a preview": lambda event: event.model_copy(update={"authority": "preview"}),
    "a new turn's message": lambda event: _payload(event, mode="new_turn"),
    "no input id": lambda event: _payload(event, input_id=""),
    "no turn": lambda event: event.model_copy(update={"turn_id": None}),
}


@pytest.mark.parametrize("case", sorted(_NOT_A_DELIVERED_STEER))
async def test_an_event_that_is_not_a_delivered_steer_confirms_nothing(composed, case):
    steered = await _steered(composed)
    steered.delivered(steered.inputs[0])
    io = steered.turn(root=case != "no turn")
    await steered.feed(io, _NOT_A_DELIVERED_STEER[case])
    assert _taken(steered) == []
    assert await steered.reply.resolve(SLACK_KEY) == "undecided"


async def test_a_failed_journal_write_stops_the_reply_and_confirms_nothing(composed):
    steered = await _steered(composed)
    steered.fail_journal = True
    steered.delivered(steered.inputs[0])
    with pytest.raises(RuntimeError, match="the journal is down"):
        await steered.feed(steered.turn())
    assert _taken(steered) == []


@pytest.mark.parametrize(("key", "confirmed"), [("plain-key-1", True), (SLACK_KEY, False)])
async def test_after_a_restart_a_delivered_steer_is_confirmed_only_under_a_key_it_can_name(
    composed, key, confirmed
):
    """A restarted driver has no receipt left to map a hashed wire id back to its key; a key
    that is itself a legal wire id still matches."""
    steered = await _steered(composed, key)
    steered.delivered(steered.inputs[0])
    restarted = await prepare_selfhosted(steered.request)
    assert restarted.session_ref == steered.session
    await steered.feed(steered.turn(restarted))
    assert _taken(steered) == (["taken:" + key] if confirmed else [])
    assert await steered.reply.resolve(key) == ("taken" if confirmed else "undecided")


@pytest.mark.parametrize("composed", ["postgres"], indirect=True)
async def test_an_ordinary_selfhosted_preparation_reads_and_writes_what_it_did(composed) -> None:
    """Before a contained run could hold its slot. Reads first, then writes."""
    from .conftest import statement_counts

    request, *_ = composed
    counts = await statement_counts(request, lambda: prepare_selfhosted(request))
    assert counts == {"fresh": (8, 4), "reused": (6, 1), "released": (23, 7)}


async def register_harness(request: ProviderPreparationRequest) -> None:
    """The team's harness as set up in the web app, so the provider counts as available."""
    from daimon.core.stores import selfhosted_catalog
    from daimon.core.stores.domain import SelfHostedSetupRow
    from daimon.core.stores.selfhosted_resources import SelfHostedEnvironments
    from daimon.core.stores.tenants import get_tenant
    from daimon.testing.factories import make_account
    from mux.contracts.extensions import ExtensionConfig

    async with request.deps.sessionmaker.begin() as db:
        tenant = await get_tenant(db, TENANT)
        await make_account(db, tenant=tenant, id=ACCOUNT)
    environment = await SelfHostedEnvironments(request.deps.sessionmaker).create(
        SCOPE,
        EnvironmentSpec(
            name="test",
            execution="self_hosted",
            native_config=ExtensionConfig(
                namespace="selfhosted.environment",
                version=1,
                value={
                    "harness_url": "https://harness",
                    "auth_mode": "bearer_env",
                    "auth_ref": "DAIMON_SELFHOSTED__HARNESS_TOKEN_TEST",
                },
            ),
        ),
        key="hold-race",
    )
    setup = SelfHostedSetupRow(
        tenant_id=TENANT,
        environment_id=environment.ref.id,
        agent_id="native-agent",
        harness_origin="https://harness",
        auth_ref="DAIMON_SELFHOSTED__HARNESS_TOKEN_TEST",
        default_model="gpt-6-luna",
    )
    async with request.deps.sessionmaker.begin() as db:
        await selfhosted_catalog.upsert_setup(db, setup)


@pytest.mark.parametrize("composed", ["postgres"], indirect=True)
async def test_a_selfhosted_conversation_records_the_hold_its_credential_is_made_with(
    composed, monkeypatch
):
    request, wire, _, _ = composed
    runtime = request.deps.turn_runtimes[PROFILE]
    deps = replace(request.deps, turn_runtimes={}, turn_runtime_factory=lambda _: runtime)
    await register_harness(request)
    patch_hosted(monkeypatch, PROFILE, prepare_runtime=None)  # the composed one needs no setup
    await refuses_a_hold_that_changes_once_the_runtime_is_built(
        replace(request, deps=deps), selfhosted_host, monkeypatch
    )
    assert wire.posts == 0, "nothing is sent while preparing"
