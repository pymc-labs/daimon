"""Explicit host preparation, scoped persistent binding and real neutral billing."""

import asyncio
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, cast

import pytest
from daimon.core.channel_backend import BackendUnsupported, check_backend
from daimon.core.config import McpSettings
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.mux_backend import TurnRuntime
from daimon.core.pricing import ProviderPrice
from daimon.core.scope import DeploymentDefault, ResolvedConfig
from daimon.core.session_compat import DEFAULT_MA_CAPABILITIES
from daimon.core.shared_threads import shared_owner
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn import gemini_prepare
from daimon.core.turn.admission import Admission
from daimon.core.turn.binding import prepared_persistence
from daimon.core.turn.continuity_decision import ContinuityDecision
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.gemini import (
    PROFILE,
    GeminiDeployment,
    GeminiJournal,
    GeminiTransportRuntime,
    GeminiUsageRuntime,
)
from daimon.core.turn.prepare import (
    PreparedTurn,
    ProviderPreparationRequest,
    admitted_session_scope,
    bind_session_impl,
)
from daimon.core.turn.provider_env import EnvFile
from daimon.core.turn.run import run_prepared_turn, run_prepared_turn_impl
from daimon.core.turn_hold import TurnHold
from daimon.core.usage_billing import ObservationRecorder
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.turn_fakes import RecordingLifecycle
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.events import AgentMessagePayload, TextPart
from mux.contracts.ids import ChannelRef, ModelRef, Scope, ThreadRef
from mux.contracts.resources import AgentSpec, EnvironmentSpec
from mux.drivers.gemini import core as gemini_core
from mux.drivers.gemini.flash import FLASH_PRIMARY, FlashAttempt
from mux.drivers.gemini.transport import Object
from mux.errors import ProviderError, ScopeViolation
from mux.state.lease import Slot
from mux.testing.drivers.anthropic.ma_transport import ScriptedTransport
from mux.testing.drivers.gemini.fake import MemoryStorage
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ._observed_store import LostBeforeBinding, ObservedStore, WorkerLost
from ._room_grant import with_room_grant
from .test_gemini_codec import TrackedTransport, interaction

TENANT, ACCOUNT = uuid.UUID(int=12001), uuid.UUID(int=12002)
CHANNEL = ChannelRef(tenant_id=str(TENANT), platform="slack", channel_id="explicit-channel")
CONFIG = ConfigRevision.create(
    CHANNEL,
    1,
    resolve_default(
        BackendConfig(backend="gemini", profile=PROFILE, model=FLASH_PRIMARY),
    ),
)


class Accounting:
    def __init__(self) -> None:
        self.holds: list[ModelRef] = []
        self.receipts: list[FlashAttempt] = []
        self.released: list[str] = []

    async def before_attempt(self, *, model: ModelRef, attempt: int) -> None:
        self.holds.append(model)

    async def after_attempt(self, *, receipt: FlashAttempt) -> None:
        self.receipts.append(receipt)

    async def release_unbilled(self, *, interaction_id: str) -> bool:
        self.released.append(interaction_id)
        return True


@dataclass
class Host:
    deps: TurnDeps
    admission: Admission
    transport: TrackedTransport
    journal: GeminiJournal
    ancillary: ScriptedTransport


@pytest.fixture
async def host(db_session_factory: async_sessionmaker[AsyncSession]) -> AsyncIterator[Host]:
    async with db_session_factory() as session, session.begin():
        await make_tenant(session, id=TENANT)
    store = PostgresStateStore(db_session_factory)
    deployment = GeminiDeployment(
        config_digest=CONFIG.digest,
        config_revision=CONFIG.local,
        account_scope_id="project",
        agent=AgentSpec(name="explicit-agent", model=ModelRef(provider="gemini", id=FLASH_PRIMARY)),
        environment=EnvironmentSpec(name="inline"),
    )
    journal = GeminiJournal(MemoryStorage(), store, deployment)
    transport, ancillary = TrackedTransport(), ScriptedTransport()
    price = ProviderPrice(
        provider="gemini",
        model=FLASH_PRIMARY,
        checked_on=date(2026, 10, 10),
        admitted_on=date(2026, 10, 10),  # this rate, whatever day the test runs
        input=Decimal("0.75"),
        output=Decimal("3.75"),
        cache_read=Decimal("0.075"),
    )
    runtime = TurnRuntime(
        transport_factory=lambda config, scope: GeminiTransportRuntime(transport),
        journal=journal,
        usage_store=GeminiUsageRuntime(Accounting(), {FLASH_PRIMARY: price}, Decimal(0)),
    )
    async with ancillary.client() as client:
        deps = TurnDeps(
            anthropic=client,
            sessionmaker=db_session_factory,
            deployment_default=DeploymentDefault(),
            resolver_cache=new_resolver_cache(),
            defaults_root=Path("/unused"),
            mcp=McpSettings(),
            billing_config=None,
            markup=Decimal(1),
            fernet=None,
            github_fallback_pat=None,
            github_app_id=None,
            github_app_private_key=None,
            public_url=None,
            channel_backends=True,
            turn_runtimes={PROFILE: runtime},
            state_store=store,
            tool_safety=OPEN_TOOL_SAFETY,
        )
        admission = Admission(
            account_id=ACCOUNT,
            agent=ma_agent(),
            environment=ma_environment(),
            config=ResolvedConfig(agent_name="configured", environment_name="configured"),
            backend_revision=CONFIG,
            backend_revision_origin="channel",
            backend=check_backend(CONFIG),
            origin_channel_id=CHANNEL.channel_id,
        )
        yield Host(deps, admission, transport, journal, ancillary)


async def prepare(
    host: Host, admission: Admission | None = None, *, reuse_existing: bool = True
) -> PreparedTurn:
    return await bind_session_impl(
        host.deps,
        admission or host.admission,
        tenant_id=TENANT,
        platform="slack",
        external_user_id="user",
        thread_id="thread",
        session_account_id=ACCOUNT,
        reuse_existing=reuse_existing,
    )


async def prepare_room(host: Host, *, answer_source: str) -> PreparedTurn:
    """Prepare through the host with a room decision, bypassing only hand-built admission."""

    def now() -> datetime:
        return datetime.now(UTC)

    request = ProviderPreparationRequest(
        host.deps,
        host.admission,
        admitted_session_scope(host.admission, tenant_id=TENANT, session_id="preparation"),
        TENANT,
        "slack",
        "user",
        "thread",
        ACCOUNT,
        True,
        DEFAULT_MA_CAPABILITIES,
        None,
        now() + timedelta(seconds=30),
        now,
        continuity_decision=ContinuityDecision(answer_source, True),
    )
    return await gemini_prepare.prepare_gemini_turn(request)


async def test_explicit_registered_preparation_reuses_authorized_persisted_binding(
    host: Host,
) -> None:
    first = await prepare(host)
    second = await prepare(host)
    assert not first.reused and second.reused and first.session_ref == second.session_ref
    assert first.backend is not None and first.backend.capabilities().profile_id == PROFILE
    binding = await host.journal.state_store.get_binding(
        Slot(
            thread=ThreadRef(channel=CHANNEL, thread_id="thread"),
            account_id=str(ACCOUNT),
        )
    )
    assert binding is not None and binding.native_refs["session"] == first.ma_session_id
    assert binding.profile == PROFILE and binding.legacy_account_id == str(ACCOUNT)
    assert not host.transport.requests and not host.ancillary.requests


@pytest.mark.parametrize("recorded", ["another-agent", None], ids=["changed", "pre-change"])
async def test_gemini_checks_recorded_answer_before_inline_session_reuse(
    host: Host, recorded: str | None
) -> None:
    await prepare(host)
    store = host.journal.state_store
    slot = Slot(thread=ThreadRef(channel=CHANNEL, thread_id="thread"), account_id=str(ACCOUNT))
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
    next_turn = await prepare_room(host, answer_source="space")
    assert not next_turn.reused
    from daimon.core.stores.agent_notices import take_agent_notices
    from daimon.core.turn.agent_notices import RESPONDER_CHANGED_NOTICE

    async with host.deps.sessionmaker.begin() as session:
        notices = await take_agent_notices(
            session,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            agent_id=host.admission.agent.id,
            since=datetime.now(UTC) - timedelta(days=1),
        )
    assert notices == ([RESPONDER_CHANGED_NOTICE] if recorded is not None else [])
    assert next_turn.continuity.clean_start
    assert not next_turn.continuity.user_prefix and not next_turn.continuity.files


async def test_unstamped_gemini_binding_keeps_the_places_continuation(host: Host) -> None:
    first = await prepare(host)
    store = host.journal.state_store
    slot = Slot(thread=ThreadRef(channel=CHANNEL, thread_id="thread"), account_id=str(ACCOUNT))
    bound = await store.get_binding(slot)
    assert bound is not None
    unstamped = bound.model_copy(
        update={
            "native_refs": {k: v for k, v in bound.native_refs.items() if k != "answers"},
            "generation": bound.generation + 1,
        }
    )
    await store.put_binding(unstamped, expected_generation=bound.generation)
    continued = await prepare_room(host, answer_source="place")
    assert continued.reused and continued.session_ref == first.session_ref
    assert not continued.continuity.clean_start
    assert await store.get_binding(slot) == unstamped


async def test_gemini_place_continuation_prepares_without_a_write_or_lease(host: Host) -> None:
    from daimon.testing.hang_limit import hang_limit

    await prepare(host)
    store = host.journal.state_store
    slot = Slot(thread=ThreadRef(channel=CHANNEL, thread_id="thread"), account_id=str(ACCOUNT))
    stamped = await store.get_binding(slot)
    assert stamped is not None
    unstamped = stamped.model_copy(
        update={
            "native_refs": {k: v for k, v in stamped.native_refs.items() if k != "answers"},
            "generation": stamped.generation + 1,
        }
    )
    await store.put_binding(unstamped, expected_generation=stamped.generation)
    held = await store.acquire_lease(
        slot, holder="first", turn_id="first-root", now=datetime.now(UTC), ttl=timedelta(minutes=5)
    )
    observed = ObservedStore(store)
    runtime = host.deps.turn_runtimes[PROFILE]
    journal = replace(host.journal, state_store=observed)  # pyright: ignore[reportArgumentType]
    queued_host = replace(
        host,
        deps=replace(
            host.deps,
            state_store=observed,  # pyright: ignore[reportArgumentType]
            turn_runtimes={PROFILE: replace(runtime, journal=journal)},
        ),
        journal=journal,
    )
    second = await prepare_room(queued_host, answer_source="place")
    assert second.reused and observed.binding_writes == observed.lease_attempts == 0
    assert await store.get_binding(slot) == unstamped
    host.transport.responses.append(interaction("queued"))
    sends_before = len(host.transport.requests)
    task = asyncio.create_task(_turn(queued_host, second, "queued"))
    async with hang_limit("the prepared room turn to queue behind its predecessor"):
        await observed.blocked.wait()
        await store.release_lease(held)
        await task
    assert len(host.transport.requests) == sends_before + 1
    assert await store.get_binding(slot) == unstamped


@pytest.mark.parametrize("final_space", ["south", ""])
@pytest.mark.parametrize("reuse_existing", [True, False])
async def test_gemini_adopts_room_space_without_losing_its_session(
    host: Host, final_space: str, reuse_existing: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline")
    room_admission = with_room_grant(
        host.admission, tenant_id=TENANT, channel_id=CHANNEL.channel_id, thread_id="thread"
    )

    async def with_space(space: str | None, *, reuse: bool = True) -> PreparedTurn:
        def now() -> datetime:
            return datetime.now(UTC)

        request = ProviderPreparationRequest(
            host.deps,
            room_admission,
            admitted_session_scope(room_admission, tenant_id=TENANT, session_id="preparation"),
            TENANT,
            "slack",
            "user",
            "thread",
            ACCOUNT,
            reuse,
            DEFAULT_MA_CAPABILITIES,
            None,
            now() + timedelta(seconds=30),
            now,
            space_binding=space,
        )
        assert request.continuity.room_answer
        return await gemini_prepare.prepare_gemini_turn(request)

    before = await with_space(None)
    after = await with_space("north")
    assert after.reused and after.session_ref == before.session_ref
    slot = Slot(thread=ThreadRef(channel=CHANNEL, thread_id="thread"), account_id=str(ACCOUNT))
    binding = await host.journal.state_store.get_binding(slot)
    assert binding is not None and binding.native_refs["space_binding"] == "north"
    stale = await with_space(None)
    assert stale.session_ref == before.session_ref
    stale_binding = await host.journal.state_store.get_binding(slot)
    assert stale_binding is not None and stale_binding.generation == binding.generation
    moved = await with_space(final_space, reuse=reuse_existing)
    changed = await host.journal.state_store.get_binding(slot)
    assert changed is not None and changed.generation == binding.generation + 1
    assert changed.native_refs["space_binding"] == final_space
    assert moved.continuity.user_prefix == ""
    assert moved.continuity.transfer_kind is None
    assert moved.continuity.clean_start
    if reuse_existing:
        assert moved.continuity.applied == ("space_binding",)
    from mux.state.store import released_successor

    await host.journal.state_store.put_binding(
        released_successor(changed, released_at=datetime.now(UTC)),
        expected_generation=changed.generation,
    )
    successor = await with_space(None)
    inherited = await host.journal.state_store.get_binding(slot)
    assert inherited is not None and inherited.native_refs["space_binding"] == final_space
    assert successor.space_binding == final_space


async def test_the_keys_file_is_placed_in_the_sandbox_before_each_reply(
    host: Host, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = EnvFile(body=b"API_KEY=s3cret\n", sha256="hash")

    async def keys(_request: object) -> EnvFile:
        return env

    monkeypatch.setattr(gemini_prepare, "turn_env_file", keys)
    first = await prepare(host)
    ((environment, config),) = host.transport.environments.items()
    assert "s3cret" not in str(config), "never in the config interactions echo"
    assert host.transport.environment_files[environment] == {".daimon/.env": len(env.body)}
    second = await prepare(host)
    assert (first.env_sha256, second.env_sha256) == ("hash", "hash")
    assert len(host.transport.uploads) == 1, "an unchanged file is not sent again"


async def test_person_switch_replaces_the_actual_gemini_workspace_file(
    host: Host, monkeypatch: pytest.MonkeyPatch
) -> None:
    import io
    import tarfile

    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores.domain import FeatureTarget
    from daimon.core.stores.feature_values import set_feature_value
    from daimon.testing.builders import new_agent_file

    async with host.deps.sessionmaker.begin() as db:
        await new_agent_file(
            db,
            TENANT,
            agent_id=derive_agent_uuid(tenant_id=TENANT, ma_agent_id=host.admission.agent.id),
            key="GH_PAT",
            content="saved-secret",
        )
    original_upload = host.transport.upload_archive
    placed: list[bytes] = []

    async def record_upload(
        environment_id: str, path: str, archive: bytes, *, overwrite: bool
    ) -> None:
        with tarfile.open(fileobj=io.BytesIO(archive), mode="r:gz") as packed:
            for entry in packed.getmembers():
                if entry.name.endswith(".env"):
                    source = packed.extractfile(entry)
                    assert source is not None
                    placed.append(source.read())
        await original_upload(environment_id, path, archive, overwrite=overwrite)

    monkeypatch.setattr(host.transport, "upload_archive", record_upload)

    async def mode(value: str) -> None:
        async with host.deps.sessionmaker.begin() as db:
            await set_feature_value(
                db,
                tenant_id=TENANT,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value=value,
                set_by=None,
                surface="cli",
            )

    await prepare(host)
    assert placed == [b"GH_PAT=saved-secret\n"]
    await mode("on")
    await prepare(host)
    assert placed == [b"GH_PAT=saved-secret\n", b""]
    await mode("off")
    await prepare(host)
    assert placed == [b"GH_PAT=saved-secret\n", b"", b"GH_PAT=saved-secret\n"]


async def test_fresh_preparation_creates_empty_slot_then_replaces_binding(host: Host) -> None:
    first = await prepare(host, reuse_existing=False)
    assert not first.reused
    assert first.backend is not None and first.session_ref is not None
    slot = Slot(thread=ThreadRef(channel=CHANNEL, thread_id="thread"), account_id=str(ACCOUNT))
    retained = await host.journal.state_store.get_binding(slot)
    assert retained is not None

    second = await prepare(host, reuse_existing=False)
    replaced = await host.journal.state_store.get_binding(slot)
    assert replaced is not None and not second.reused
    assert (replaced.id, replaced.generation) == (retained.id, retained.generation + 1)
    assert second.session_ref != first.session_ref
    assert second.continuity.state in {"replaced", "replaced_after_loss"}
    assert "summar" not in second.continuity.user_prefix


@pytest.mark.parametrize("moved", [False, True])
async def test_the_next_slack_dm_message_keeps_the_conversation_unless_the_space_changed(
    host: Host, moved: bool
) -> None:
    """A Slack DM asks for a new session on every message. A new Gemini session takes the
    words, and says that the earlier files stayed behind."""

    async def next_message(space: str) -> PreparedTurn:
        now = datetime.now(UTC)
        return await gemini_prepare.prepare_gemini_turn(
            ProviderPreparationRequest(
                host.deps,
                host.admission,
                admitted_session_scope(host.admission, tenant_id=TENANT, session_id="preparation"),
                TENANT,
                "slack",
                "user",
                "thread",
                ACCOUNT,
                False,
                DEFAULT_MA_CAPABILITIES,
                None,
                now + timedelta(seconds=30),
                lambda: datetime.now(UTC),
                space_binding=space,
            )
        )

    async def reseed() -> str:
        return "draw a chart"

    host.transport.responses.append(interaction("one", text="saved it as chart.png"))
    first = await next_message("north")
    outcome = await run_prepared_turn_impl(
        host.deps,
        first,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="user",
        user_message="draw a chart",
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        operation_key="offline-host:dm",
    )
    assert outcome.state.error is None
    second = await next_message("south" if moved else "north")
    assert second.session_ref != first.session_ref
    assert second.continuity.clean_start is moved
    if moved:
        assert second.continuity.user_prefix == "" and second.continuity.system_blocks == ()
    else:
        assert "saved it as chart.png" in second.continuity.user_prefix


async def test_a_hold_change_replaces_the_gemini_conversation_and_carries_nothing(
    host: Host,
) -> None:
    """The same hold continues it; another, or one its binding never recorded, starts over."""
    ordinary = host.admission
    store = host.journal.state_store
    slot = Slot(thread=ThreadRef(channel=CHANNEL, thread_id="thread"), account_id=str(ACCOUNT))

    def under(client: bool) -> None:
        host.admission = replace(ordinary, hold=TurnHold("slack", "C-SYN-1", client))

    async def reseed() -> str:
        return "draw a chart"

    under(False)
    host.transport.responses.append(interaction("one", text="saved it as chart.png"))
    first = await prepare(host)
    outcome = await run_prepared_turn_impl(
        host.deps,
        first,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="user",
        user_message="draw a chart",
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        operation_key="offline-host:hold",
    )
    assert outcome.state.error is None
    assert (await prepare(host)).reused

    under(True)
    crossed = await prepare(host)
    assert not crossed.reused and crossed.continuity.applied == ("credential_hold",)
    assert crossed.continuity.clean_start
    assert crossed.continuity.user_prefix == "" and crossed.continuity.system_blocks == ()
    bound = await store.get_binding(slot)
    assert bound is not None and bound.native_refs["credential_hold"] == "slack:C-SYN-1:client"

    refs = {k: v for k, v in bound.native_refs.items() if k != "credential_hold"}
    unrecorded = bound.model_copy(update={"native_refs": refs, "generation": bound.generation + 1})
    await store.put_binding(unrecorded, expected_generation=bound.generation)
    once = await prepare(host)
    assert not once.reused and once.continuity.clean_start
    assert once.continuity.applied == ("credential_hold",)
    assert (await prepare(host)).reused, "the new binding records its hold"


@pytest.mark.parametrize("then", ["same", "other"])
async def test_a_gemini_session_made_but_never_bound_is_kept_for_its_own_hold(
    host: Host, then: str
) -> None:
    """The worker was lost before the binding. The same hold's next turn takes the session it
    made; another hold's makes its own."""
    ordinary, store = host.admission, host.journal.state_store
    slot = Slot(thread=ThreadRef(channel=CHANNEL, thread_id="thread"), account_id=str(ACCOUNT))

    def under(client: bool) -> Admission:
        return replace(ordinary, hold=TurnHold("slack", "C-SYN-1", client))

    async def made() -> set[str]:
        async with host.journal.storage.read() as records:
            return set(records.sessions)

    lost = LostBeforeBinding(store)
    journal = replace(host.journal, state_store=lost)  # pyright: ignore[reportArgumentType]
    runtime = replace(host.deps.turn_runtimes[PROFILE], journal=journal)
    deps = replace(
        host.deps,
        state_store=lost,  # pyright: ignore[reportArgumentType]
        turn_runtimes={PROFILE: runtime},
    )
    with pytest.raises(WorkerLost):
        await prepare(replace(host, deps=deps, journal=journal), under(False))
    (first,) = await made()

    prepared = await prepare(host, under(then == "other"))
    assert (prepared.ma_session_id == first) is (then == "same")
    assert await made() == {first, prepared.ma_session_id}
    bound = await store.get_binding(slot)
    assert bound is not None and bound.native_refs["session"] == prepared.ma_session_id
    standing = "member" if then == "same" else "client"
    assert bound.native_refs["credential_hold"] == f"slack:C-SYN-1:{standing}"


@pytest.mark.parametrize("failure", ["runtime", "deployment", "tenant", "revision"])
async def test_missing_or_foreign_dependencies_refuse_before_provider_factory(
    host: Host,
    failure: str,
) -> None:
    opened: list[Scope] = []
    runtime = host.deps.turn_runtimes[PROFILE]

    def factory(config: ConfigRevision, scope: Scope) -> object:
        opened.append(scope)
        raise AssertionError("invalid preparation accessed a provider")

    runtime = replace(runtime, transport_factory=factory)
    admission = host.admission
    if failure == "runtime":
        host.deps = replace(host.deps, turn_runtimes={})
    elif failure == "deployment":
        host.deps = replace(
            host.deps,
            turn_runtimes={
                PROFILE: replace(
                    runtime,
                    journal=replace(host.journal, deployment=None),
                )
            },
        )
    elif failure == "tenant":
        admission = replace(
            admission,
            backend_revision=CONFIG.model_copy(
                update={
                    "channel": CHANNEL.model_copy(update={"tenant_id": "foreign"}),
                }
            ),
        )
    else:
        admission = replace(
            admission,
            backend_revision=ConfigRevision.create(
                CHANNEL,
                2,
                resolve_default(
                    BackendConfig(backend="gemini", profile=PROFILE, model=FLASH_PRIMARY)
                ),
            ),
        )
    if failure in {"tenant", "revision"}:
        host.deps = replace(host.deps, turn_runtimes={PROFILE: runtime})
    with pytest.raises((ScopeViolation, AdmissionDenied)):
        await prepare(host, admission)
    assert not opened and not host.transport.requests and not host.ancillary.requests


async def test_two_host_turns_bill_actual_interactions_and_journal_under_fence(host: Host) -> None:
    host.transport.responses.extend(
        [interaction("one", text="first"), interaction("two", text="second")]
    )
    prepared = await prepare(host)
    for index in range(2):
        prepared = await prepare(host)
        assert prepared.session_ref is not None

        async def reseed() -> str:
            raise AssertionError("Gemini host turn must never use Anthropic recovery")

        outcome = await run_prepared_turn_impl(
            host.deps,
            prepared,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id="user",
            user_message="question",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            operation_key=f"offline-host:{index}",
        )
        assert not outcome.recovered and outcome.ma_session_id == prepared.ma_session_id
        state = outcome.state
        assert state.error is None and state.usage_totals.output_tokens == 11
    assert host.transport.requests[1]["previous_interaction_id"] == "one"
    assert len(host.transport.requests) == 2 and not host.ancillary.requests
    async with host.deps.sessionmaker() as session:
        spent = await session.scalar(
            text("SELECT -sum(delta_usd) FROM tenant_ledger WHERE tenant_id=:tenant"),
            {"tenant": TENANT},
        )
        assert spent == Decimal("0.000156")
        assert (
            await session.scalar(
                text("SELECT count(*) FROM accounting_outbox WHERE applied_at IS NOT NULL")
            )
            == 2
        )
    assert prepared.session_ref is not None
    journal = await host.journal.state_store.read_events(prepared.session_ref.id)
    assert len({e.turn_id for e in journal if e.type == "session.turn_ended"}) == 2
    assert len([e for e in journal if e.type == "user.message"]) == 2
    assert len([e for e in journal if e.type == "usage.observed"]) == 2
    messages = [e.typed_payload() for e in journal if e.type == "agent.message"]
    assert len(messages) == 2
    assert [
        part.text
        for payload in messages
        if isinstance(payload, AgentMessagePayload)
        for part in payload.content
        if isinstance(part, TextPart)
    ] == ["first", "second"]


async def test_a_shared_thread_binds_once_and_a_second_caller_continues_it(host: Host) -> None:
    """Both callers reach one shared-owner session; no caller credential is minted."""
    owner = shared_owner(Slot(thread=ThreadRef(channel=CHANNEL, thread_id="thread")))
    other = uuid.UUID(int=12003)
    revision = ConfigRevision.create(
        CHANNEL,
        1,
        resolve_default(
            BackendConfig(
                backend="gemini", profile=PROFILE, model=FLASH_PRIMARY, thread_mode="shared"
            )
        ),
    )
    shared = replace(
        host.admission,
        backend_revision=revision,
        backend=check_backend(revision),
        shared_owner=owner,
    )
    runtime = host.deps.turn_runtimes[PROFILE]
    deployment = replace(
        host.journal.deployment, config_digest=revision.digest, config_revision=revision.local
    )
    host.deps = replace(
        host.deps,
        turn_runtimes={
            PROFILE: replace(runtime, journal=replace(host.journal, deployment=deployment))
        },
    )

    async def as_caller(account: uuid.UUID, admission: Admission) -> PreparedTurn:
        return await bind_session_impl(
            host.deps,
            replace(admission, account_id=account),
            tenant_id=TENANT,
            platform="slack",
            external_user_id=str(account),
            thread_id="thread",
            session_account_id=owner,
            reuse_existing=True,
        )

    first = await as_caller(ACCOUNT, shared)
    second = await as_caller(other, shared)
    assert first.session_ref == second.session_ref and second.reused and not first.reused
    assert first.session_ref is not None and first.session_ref.account_id == str(owner)
    assert first._scope is not None and first._scope.account_id == str(owner)  # pyright: ignore[reportPrivateUsage]
    store = host.journal.state_store
    thread = ThreadRef(channel=CHANNEL, thread_id="thread")
    binding = await store.get_binding(Slot(thread=thread, account_id=None))
    assert binding is not None, "the shared slot holds the binding"
    assert binding.id == str(owner) and binding.legacy_account_id is None
    assert binding.native_refs["agent"] != host.admission.agent.id
    for account in (ACCOUNT, other):
        assert await store.get_binding(Slot(thread=thread, account_id=str(account))) is None, (
            "no per-caller slot is bound for a shared thread"
        )
    assert first._finalize is None, "a shared turn mints no per-caller credential"  # pyright: ignore[reportPrivateUsage]
    agent_origin = replace(shared, backend_revision_origin="agent")
    with pytest.raises(AdmissionDenied):
        await as_caller(other, agent_origin)


@pytest.mark.parametrize("failure", ["runtime", "model"])
async def test_unsupported_host_configuration_is_visible_refusal_before_factory(
    host: Host, failure: str
) -> None:
    opened: list[Scope] = []

    def forbidden(config: ConfigRevision, scope: Scope) -> object:
        opened.append(scope)
        raise AssertionError("unsupported configuration reached the transport factory")

    runtime = replace(host.deps.turn_runtimes[PROFILE], transport_factory=forbidden)
    host.deps = replace(host.deps, turn_runtimes={PROFILE: runtime})
    admission = host.admission
    if failure == "runtime":
        host.deps = replace(host.deps, turn_runtimes={})
    elif failure == "model":
        revision = ConfigRevision.create(
            CHANNEL,
            1,
            resolve_default(
                BackendConfig(backend="gemini", profile=PROFILE, model="gemini-3.5-pro")
            ),
        )
        with pytest.raises(BackendUnsupported):
            check_backend(revision)
        # Independently prove the preparation boundary also refuses a stale or
        # manually supplied admission, rather than relying on the first gate.
        admission = replace(admission, backend_revision=revision)
    with pytest.raises(AdmissionDenied) as refusal:
        await prepare(host, admission)
    assert refusal.value.reason == "backend_unsupported"
    assert not opened and not host.transport.requests and not host.ancillary.requests


async def test_fallback_alias_usage_is_preserved_as_pending_after_restart(host: Host) -> None:
    from mux.contracts.actions import UserMessage
    from mux.contracts.events import TextPart
    from mux.errors import ProviderError

    first = await prepare(host)
    assert first.backend is not None and first.session_ref is not None
    host.transport.responses.extend(
        [
            ProviderError("overloaded", retryable=True, native_code="503"),
            interaction("alias"),
        ]
    )
    scope = Scope(
        tenant_id=str(TENANT),
        account_id=str(ACCOUNT),
        principal_id="daimon",
        authorization_id="admitted-turn",
    )
    await first.backend.events.send(
        scope,
        first.session_ref,
        (UserMessage(content=(TextPart(text="hi"),)),),
        key="alias-attempt",
    )
    restarted = await prepare(host)
    assert restarted.backend is not None and restarted.session_ref == first.session_ref
    observations = await restarted.backend.usage.reconcile(scope, first.session_ref)
    assert observations and observations[-1].model == ModelRef(
        provider="gemini", id="gemini-flash-latest"
    )
    callback = cast(ObservationRecorder, restarted._record)  # pyright: ignore[reportPrivateUsage]
    assert await callback(observation=observations[-1]) is False
    assert observations[-1].input_tokens == 64 and observations[-1].output_tokens == 11
    async with host.deps.sessionmaker() as session:
        assert await session.scalar(text("SELECT count(*) FROM tenant_ledger")) == 0
        assert (
            await session.scalar(
                text("SELECT count(*) FROM accounting_outbox WHERE applied_at IS NULL")
            )
            == 1
        )
    assert len(host.transport.requests) == 2 and not host.ancillary.requests


async def test_each_tool_round_has_its_own_hold_and_settles_at_requires_action(
    host: Host, tmp_path: Path
) -> None:
    import json
    import sqlite3

    from daimon.core.turn.gemini import GeminiTurnIO
    from daimon.core.turn.gemini_state import SQLiteFlashAccounting

    path = tmp_path / "holds.sqlite3"
    accounting = SQLiteFlashAccounting(
        path, namespace="n", hold_usd=Decimal("0.05"), cap_usd=Decimal("0.15")
    )
    runtime = host.deps.turn_runtimes[PROFILE]
    assert isinstance(runtime.usage_store, GeminiUsageRuntime)
    usage = replace(runtime.usage_store, accounting=accounting)
    host.deps = replace(host.deps, turn_runtimes={PROFILE: replace(runtime, usage_store=usage)})
    prepared = await prepare(host)
    assert prepared.backend is not None and prepared.session_ref is not None
    scope = Scope(
        tenant_id=str(TENANT),
        account_id=str(ACCOUNT),
        principal_id="daimon",
        authorization_id="admitted-turn",
    )
    persistence = await prepared_persistence(
        host.deps,
        prepared.admission,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        session_id=prepared.ma_session_id,
        mapping_id=None,
        session_ref=prepared.session_ref,
        operation_key="tool-rounds",
    )
    rounds = []
    for name in ("round-1", "round-2"):
        reply = interaction(name, status="requires_action")
        reply["steps"] = [
            {"type": "function_call", "id": f"{name}-call", "name": "weather", "arguments": {}}
        ]
        rounds.append(reply)
    host.transport.responses.extend([*rounds, interaction("answer")])
    io = GeminiTurnIO(prepared.backend, scope, prepared.session_ref, persistence=persistence)

    async def drive() -> None:
        await io.send([{"type": "user.message", "content": [{"type": "text", "text": "weather"}]}])
        for _ in range(2):
            frames = await io.replay_turn_events()
            tool = [
                f.native
                for f in frames
                if f.native is not None and f.native.type == "agent.custom_tool_use"
            ][-1]
            await io.send(
                [
                    {
                        "type": "user.custom_tool_result",
                        "custom_tool_use_id": tool.id,
                        "content": [{"type": "text", "text": "cold"}],
                    }
                ]
            )
        await io.replay_turn_events()

    await persistence.run(drive)

    def ledger() -> list[dict]:
        with sqlite3.connect(path) as connection:
            (body,) = connection.execute("SELECT body FROM payloads").fetchone()
        return sorted(json.loads(body).values(), key=lambda row: row["interaction_id"])

    # Every round, continuation included, reserved its own hold on its own interaction.
    assert [(row["interaction_id"], row["held_usd"]) for row in ledger()] == [
        ("answer", "0.05"),
        ("round-1", "0.05"),
        ("round-2", "0.05"),
    ]
    observations = await prepared.backend.usage.reconcile(scope, prepared.session_ref)
    # A requires_action interaction is final: its tool result continued as a new one.
    assert sorted((o.id, o.final) for o in observations) == [
        ("gemini:answer:usage", True),
        ("gemini:round-1:usage", True),
        ("gemini:round-2:usage", True),
    ]
    record = cast(ObservationRecorder, prepared._record)  # pyright: ignore[reportPrivateUsage]
    for observation in observations:
        await record(observation=observation)
    assert [(row["interaction_id"], row["held_usd"], row["settled_usd"]) for row in ledger()] == [
        ("answer", "0", "0.05"),
        ("round-1", "0", "0.05"),
        ("round-2", "0", "0.05"),
    ]


async def test_fenced_function_result_has_its_own_claim_and_preserves_root(host: Host) -> None:
    from daimon.core.turn.gemini import GeminiTurnIO

    prepared = await prepare(host)
    assert prepared.backend is not None and prepared.session_ref is not None
    scope = Scope(
        tenant_id=str(TENANT),
        account_id=str(ACCOUNT),
        principal_id="daimon",
        authorization_id="admitted-turn",
    )
    persistence = await prepared_persistence(
        host.deps,
        prepared.admission,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        session_id=prepared.ma_session_id,
        mapping_id=None,
        session_ref=prepared.session_ref,
        operation_key="fenced-action",
    )
    reply = interaction("required", status="requires_action")
    reply["steps"] = [
        {"type": "function_call", "id": "native-action", "name": "weather", "arguments": {}}
    ]
    next_reply = interaction("required-next", status="requires_action")
    next_reply["steps"] = [
        {"type": "function_call", "id": "next-action", "name": "weather", "arguments": {}}
    ]
    host.transport.responses.extend([reply, next_reply, interaction("result")])
    io = GeminiTurnIO(prepared.backend, scope, prepared.session_ref, persistence=persistence)

    async def drive() -> None:
        await io.send([{"type": "user.message", "content": [{"type": "text", "text": "weather"}]}])
        root = io.root
        for _ in range(2):
            frames = await io.replay_turn_events()
            tool = [
                f.native
                for f in frames
                if f.native is not None and f.native.type == "agent.custom_tool_use"
            ][-1]
            await io.send(
                [
                    {
                        "type": "user.custom_tool_result",
                        "custom_tool_use_id": tool.id,
                        "content": [{"type": "text", "text": "cold"}],
                    }
                ]
            )
            assert io.root == root
        await io.replay_turn_events()

    await persistence.run(drive)
    assert len(host.transport.requests) == 3
    assert host.transport.requests[1]["input"] == [
        {"type": "function_result", "name": "weather", "call_id": "native-action", "result": "cold"}
    ]
    initial = await host.journal.state_store.get_operation(
        scope, f"{persistence.operation_key}:send:0"
    )
    result = await host.journal.state_store.get_operation(
        scope, f"{persistence.operation_key}:results:native-action:0"
    )
    assert initial is not None and result is not None
    assert initial.operation.status == result.operation.status == "accepted"
    second_result = await host.journal.state_store.get_operation(
        scope, f"{persistence.operation_key}:results:next-action:0"
    )
    assert second_result is not None and second_result.operation.status == "accepted"
    journal = await host.journal.state_store.read_events(prepared.session_ref.id)
    actions = [e for e in journal if e.type == "session.requires_action"]
    assert len(actions) == 2
    assert {e.turn_id for e in actions} == {io.root}
    assert host.transport.requests[2]["input"] == [
        {"type": "function_result", "name": "weather", "call_id": "next-action", "result": "cold"}
    ]


@pytest.mark.parametrize(
    ("status", "replay"),
    [
        ("failed", False),
        ("failed", True),
        ("cancelled", True),
        ("cancelled", False),
        ("incomplete", False),
        ("budget_exceeded", False),
    ],
)
async def test_final_host_outcome_preserves_failed_or_cancelled_root(
    host: Host, monkeypatch: pytest.MonkeyPatch, status: str, replay: bool
) -> None:
    from daimon.core.turn.gemini import GeminiTurnIO
    from daimon.core.turn.io import TurnConnectionLost, TurnEvent, TurnStream
    from daimon.core.turn.termination import TerminationReason

    prepared = await prepare(host)
    host.transport.responses.append(interaction("terminal-root", status=status))
    if replay:
        openings = 0

        class DroppedStream:
            def __aiter__(self) -> "DroppedStream":
                return self

            async def __anext__(self) -> TurnEvent:
                if openings == 1:
                    raise TurnConnectionLost("lost connection before saved terminal delivery")
                raise StopAsyncIteration

            async def close(self) -> None:
                pass

        async def dropped(self: GeminiTurnIO, *, read_timeout_s: float) -> TurnStream:
            nonlocal openings
            openings += 1
            return DroppedStream()

        monkeypatch.setattr(GeminiTurnIO, "open_stream", dropped)

    async def reseed() -> str:
        raise AssertionError("foreign failure must not recover through Anthropic")

    lifecycle = RecordingLifecycle()
    outcome = await run_prepared_turn_impl(
        host.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="user",
        user_message="question",
        lifecycle=lifecycle,
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        operation_key="terminal-probe",
    )
    assert not outcome.recovered and len(host.transport.requests) == 1
    assert not host.ancillary.requests
    assert outcome.termination != TerminationReason.COMPLETED
    if status != "cancelled":
        assert outcome.termination == (
            TerminationReason.SESSION_TERMINATED
            if status in {"incomplete", "budget_exceeded"}
            else TerminationReason.UPSTREAM
        )
        assert outcome.state.error is not None and outcome.state.error.kind == "upstream"
        assert len(lifecycle.terminal_failures) == 1 and not lifecycle.terminal_success
    elif replay:
        assert outcome.termination == TerminationReason.INTERRUPTED
        assert outcome.state.error is not None and outcome.state.error.kind == "interrupted"
        assert len(lifecycle.terminal_failures) == 1 and not lifecycle.terminal_success
    else:
        # Live externally cancelled roots use the existing interrupt convention;
        # SDK-only replay needs the explicit interruption signal to avoid success.
        assert outcome.termination == TerminationReason.INTERRUPTED
        assert outcome.state.error is None
        assert len(lifecycle.terminal_success) == 1 and not lifecycle.terminal_failures
    journal = await host.journal.state_store.read_events(prepared.ma_session_id)
    terminal = [e for e in journal if e.type == "session.turn_ended"]
    assert len(terminal) == 1
    assert (
        terminal[0].payload["outcome"]
        == {
            "failed": "errored",
            "cancelled": "interrupted",
            "incomplete": "terminated",
            "budget_exceeded": "terminated",
        }[status]
    )
    async with host.deps.sessionmaker() as session:
        assert (
            await session.scalar(
                text("SELECT count(*) FROM accounting_outbox WHERE applied_at IS NOT NULL")
            )
            == 1
        )


async def test_a_completed_turns_recorded_usage_settles_its_real_hold(
    host: Host, tmp_path: Path
) -> None:
    import json
    import sqlite3

    from daimon.core.turn.gemini_state import SQLiteFlashAccounting

    path = tmp_path / "holds.sqlite3"
    accounting = SQLiteFlashAccounting(
        path, namespace="n", hold_usd=Decimal("0.05"), cap_usd=Decimal("0.05")
    )
    runtime = host.deps.turn_runtimes[PROFILE]
    assert isinstance(runtime.usage_store, GeminiUsageRuntime)
    usage = replace(runtime.usage_store, accounting=accounting)
    host.deps = replace(host.deps, turn_runtimes={PROFILE: replace(runtime, usage_store=usage)})

    async def reseed() -> str:
        raise AssertionError("Gemini host turn must never use Anthropic recovery")

    # The cap equals one hold: the second turn runs only if the first one's settled.
    for index, name in enumerate(("one", "two")):
        host.transport.responses.append(interaction(name))
        prepared = await prepare(host)
        outcome = await run_prepared_turn_impl(
            host.deps,
            prepared,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id="user",
            user_message="question",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            operation_key=f"settle:{index}",
        )
        assert outcome.state.error is None
    with sqlite3.connect(path) as connection:
        (body,) = connection.execute("SELECT body FROM payloads").fetchone()
    rows = sorted(json.loads(body).values(), key=lambda row: row["interaction_id"])
    # 48 uncached at $0.75 + 16 cached at $0.075 + 11 output at $3.75, per million.
    assert [
        (row["interaction_id"], row["held_usd"], row["settled_usd"], row["actual_usd"])
        for row in rows
    ] == [("one", "0", "0.05", "0.00007845"), ("two", "0", "0.05", "0.00007845")]


async def test_host_requested_cancel_remains_interrupted_and_journals_observed_stop(
    host: Host,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from daimon.core.turn.gemini_state import SQLiteFlashAccounting
    from daimon.core.turn.termination import TerminationReason

    settled: list[str] = []

    class Spy(SQLiteFlashAccounting):
        async def settle(self, *, interaction_id: str, model: str, actual_usd: Decimal) -> bool:
            settled.append(interaction_id)
            return await super().settle(
                interaction_id=interaction_id, model=model, actual_usd=actual_usd
            )

    runtime = host.deps.turn_runtimes[PROFILE]
    assert isinstance(runtime.usage_store, GeminiUsageRuntime)
    spy = Spy(tmp_path / "holds.sqlite3", namespace="n", hold_usd=Decimal(1), cap_usd=Decimal(1))
    usage = replace(runtime.usage_store, accounting=spy)
    host.deps = replace(host.deps, turn_runtimes={PROFILE: replace(runtime, usage_store=usage)})
    prepared = await prepare(host)
    host.transport.responses.append(interaction("cancel-root", status="in_progress"))
    host.transport.block = True
    cancel = asyncio.Event()
    native_cancel = host.transport.cancel

    async def cancel_provider(interaction_id: str) -> Object:
        host.transport.saved[interaction_id] = interaction(interaction_id, status="cancelled")
        return await native_cancel(interaction_id)

    monkeypatch.setattr(host.transport, "cancel", cancel_provider)

    async def stop_when_attached() -> None:
        await host.transport.read_started.wait()
        cancel.set()

    async def reseed() -> str:
        raise AssertionError("cancel must not recreate a provider session")

    stop = asyncio.create_task(stop_when_attached())
    try:
        outcome = await run_prepared_turn_impl(
            host.deps,
            prepared,
            tenant_id=TENANT,
            platform="slack",
            thread_id="thread",
            external_user_id="user",
            user_message="question",
            lifecycle=RecordingLifecycle(),
            cancel=cancel,
            reseed_user_message=reseed,
            recovery_lifecycle=lambda cancel: RecordingLifecycle(),
            operation_key="cancel-probe",
        )
    finally:
        stop.cancel()
        await asyncio.gather(stop, return_exceptions=True)
    assert outcome.termination == TerminationReason.INTERRUPTED and outcome.state.error is None
    assert not outcome.recovered and len(host.transport.requests) == 1
    assert not host.ancillary.requests and host.transport.close_count == 1
    assert host.transport.cancelled == ["cancel-root"]
    journal = await host.journal.state_store.read_events(prepared.ma_session_id)
    assert any(
        e.type == "session.turn_ended" and e.payload["outcome"] == "interrupted" for e in journal
    )
    async with host.deps.sessionmaker() as session:
        applied = (
            await session.execute(
                text(
                    "SELECT observation_id, revision, prior_applied_revision FROM accounting_outbox "
                    "WHERE applied_at IS NOT NULL ORDER BY revision"
                )
            )
        ).all()
    # The running snapshot, then the cancelled (final) reading of the same meter: a
    # correction of revision 1, never a second charge.
    assert [(row.revision, row.prior_applied_revision) for row in applied] == [(1, None), (2, 1)]
    assert len({row.observation_id for row in applied}) == 1
    # Both readings were recorded; only the final (cancelled) one settled the hold.
    assert settled == ["cancel-root"]


async def test_a_released_gemini_slot_is_adopted_with_a_fresh_session_not_a_replay(
    host: Host,
) -> None:
    from mux.state.store import ERA_REF, released_successor

    first = await prepare(host)
    slot = Slot(thread=ThreadRef(channel=CHANNEL, thread_id="thread"), account_id=str(ACCOUNT))
    store = host.journal.state_store
    bound = await store.get_binding(slot)
    assert bound is not None
    await store.put_binding(released_successor(bound), expected_generation=bound.generation)
    assert await store.get_binding(slot) is None
    second = await prepare(host)
    assert not second.reused and second.session_ref != first.session_ref
    adopted = await store.get_binding(slot)
    assert adopted is not None
    assert (adopted.id, adopted.generation) == (bound.id, bound.generation + 2)
    assert adopted.native_refs[ERA_REF] == f":g{bound.generation + 1}"
    third = await prepare(host)
    assert third.reused and third.session_ref == second.session_ref


async def _turn(host: Host, prepared: PreparedTurn, key: str, *, error: bool = False) -> None:
    async def reseed() -> str:
        raise AssertionError("Gemini host turn must never use Anthropic recovery")

    outcome = await run_prepared_turn(
        host.deps,
        prepared,
        tenant_id=TENANT,
        platform="slack",
        thread_id="thread",
        external_user_id="user",
        user_message=f"question {key}",
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=reseed,
        recovery_lifecycle=lambda cancel: RecordingLifecycle(),
        operation_key=f"offline-host:{key}",
    )
    assert (outcome.state.error is not None) == error


def _gateway_timeout() -> ProviderError:
    return ProviderError("upstream", retryable=True, native_error_code="http_504")


async def test_dropped_send_replaces_once_and_carries_only_confirmed_history(host: Host) -> None:
    host.transport.responses.extend(
        [
            interaction("one", text="first answer"),
            ProviderError("transient_network", retryable=False),
            interaction("three", text="third answer"),
            interaction("four", text="fourth answer"),
        ]
    )
    first = await prepare(host)
    await _turn(host, first, "1")
    continued = await prepare(host)
    await _turn(host, continued, "2", error=True)
    assert len(host.transport.requests) == 2

    successor = await prepare(host)
    assert not successor.reused and successor.session_ref != first.session_ref
    assert "question 1" in successor.continuity.user_prefix
    assert "first answer" in successor.continuity.user_prefix
    assert "question 2" not in successor.continuity.user_prefix
    await _turn(host, successor, "3")
    sent = str(host.transport.requests[-1])
    assert "couldn’t tell what happened to their previous request" in sent
    assert "question 2" not in sent
    assert "previous_interaction_id" not in host.transport.requests[-1]

    again = await prepare(host)
    assert again.reused and again.session_ref == successor.session_ref
    await _turn(host, again, "4")
    assert "couldn’t tell what happened to their previous request" not in str(
        host.transport.requests[-1]
    )
    assert host.transport.requests[-1]["previous_interaction_id"] == "three"


async def test_an_unreadable_last_interaction_starts_a_fresh_session_not_a_failed_turn(
    host: Host, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Replays a stuck thread: every read of the last reply's interaction answers 504.

    Before, the reused session's read retried 6 times and the turn failed in setup, and
    every later turn in the thread failed the same way. Now the turn replaces the session,
    carrying the stored transcript, and the new interaction does not chain on the old one.
    """
    monkeypatch.setattr(gemini_core, "INTERACTION_READ_RETRY_DELAYS_S", (0.0,) * 5)
    host.transport.responses.extend(
        [interaction("one", text="first answer"), interaction("two", text="second answer")]
    )
    first = await prepare(host)
    await _turn(host, first, "1")
    host.transport.reads["one"] = [_gateway_timeout() for _ in range(6)]
    reads = host.transport.read_requests.count("one")
    slot = Slot(thread=ThreadRef(channel=CHANNEL, thread_id="thread"), account_id=str(ACCOUNT))
    before = await host.journal.state_store.get_binding(slot)
    assert before is not None

    second = await prepare(host)

    assert host.transport.read_requests.count("one") - reads == 6, "every retry ran first"
    assert not second.reused and second.session_ref != first.session_ref
    after = await host.journal.state_store.get_binding(slot)
    assert after is not None and (after.id, after.generation) == (
        before.id,
        before.generation + 1,
    )
    assert second.continuity.state == "replaced"
    assert second.continuity.applied == ("history_unreadable",)
    # The stored transcript carries into the fresh session's first message.
    assert "question 1" in second.continuity.user_prefix
    assert "first answer" in second.continuity.user_prefix
    await _turn(host, second, "2")
    assert "previous_interaction_id" not in host.transport.requests[-1]
    third = await prepare(host)
    assert third.reused and third.session_ref == second.session_ref


async def test_a_last_interaction_read_that_hangs_is_bounded_then_replaced(
    host: Host, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gemini_prepare, "PRIOR_READ_BUDGET_S", 0.05)
    host.transport.responses.append(interaction("one"))
    first = await prepare(host)
    await _turn(host, first, "1")
    read = host.transport.get

    async def hangs(interaction_id: str) -> Object:
        if interaction_id == "one":
            await asyncio.Event().wait()
        return await read(interaction_id)

    monkeypatch.setattr(host.transport, "get", hangs)
    second = await asyncio.wait_for(prepare(host), 10)
    assert not second.reused and second.continuity.applied == ("history_unreadable",)


async def test_a_last_interaction_google_no_longer_has_continues_from_the_transcript(
    host: Host,
) -> None:
    """The deployment's key moved to another Google project, which answers 404 for the
    old project's interactions. The thread carries on in a fresh session that starts
    from Daimon's stored transcript, instead of telling the person to start over."""
    host.transport.responses.extend(
        [interaction("one", text="first answer"), interaction("two", text="second answer")]
    )
    first = await prepare(host)
    await _turn(host, first, "1")
    host.transport.reads["one"] = [
        ProviderError("not_found", retryable=False, native_error_code="http_404")
    ]

    second = await prepare(host)

    assert not second.reused and second.session_ref != first.session_ref
    assert second.continuity.state == "replaced"
    assert second.continuity.applied == ("history_unreadable",)
    assert "question 1" in second.continuity.user_prefix
    assert "first answer" in second.continuity.user_prefix
    # The thread only exchanged text, so nothing is reported missing to the person.
    assert second.continuity.session_state().lost == ()
    assert not second.continuity.announces_replacement()
    await _turn(host, second, "2")
    assert "previous_interaction_id" not in host.transport.requests[-1]


async def test_a_refused_last_interaction_read_still_fails_the_turn(
    host: Host, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only a provider that cannot serve the read, or no longer has the interaction,
    replaces the session: any other 4xx is final."""
    host.transport.responses.append(interaction("one"))
    first = await prepare(host)
    await _turn(host, first, "1")
    host.transport.reads["one"] = [
        ProviderError("invalid_request", retryable=False, native_error_code="http_400")
    ]
    reads = host.transport.read_requests.count("one")
    with pytest.raises(ProviderError):
        await prepare(host)
    assert host.transport.read_requests.count("one") - reads == 1


@pytest.mark.parametrize(
    "failure",
    [
        ProviderError(
            "overloaded", retryable=True, native_code="high_demand", native_error_code="http_500"
        ),
        ProviderError("overloaded", retryable=True, native_error_code="http_503"),
        ProviderError("transient_network", retryable=True, native_code="connect_failed"),
    ],
    ids=["high_demand", "unavailable", "connect_failed"],
)
async def test_capacity_or_network_failures_keep_the_session(
    host: Host, monkeypatch: pytest.MonkeyPatch, failure: ProviderError
) -> None:
    """These pass: the message fails as before and the conversation stays whole."""
    monkeypatch.setattr(gemini_core, "INTERACTION_READ_RETRY_DELAYS_S", (0.0,) * 5)
    host.transport.responses.append(interaction("one"))
    first = await prepare(host)
    await _turn(host, first, "1")
    host.transport.reads["one"] = [failure for _ in range(6)]
    with pytest.raises(ProviderError):
        await prepare(host)
    host.transport.reads["one"] = []
    again = await prepare(host)
    assert again.reused and again.session_ref == first.session_ref


async def test_a_hold_that_changes_while_a_gemini_turn_is_prepared_refuses_it(
    host: Host, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The requester is marked foreign once the conversation is bound, before the last check."""
    from daimon.core.stores.identity import get_or_create_platform_principal, mark_principal_foreign
    from daimon.core.turn.errors import SessionBusyError

    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline")

    class MarksForeignOnBinding(ObservedStore):
        async def put_binding(self, *args: Any, **kwargs: Any) -> Any:
            bound = await super().put_binding(*args, **kwargs)
            async with host.deps.sessionmaker.begin() as db:
                principal = await get_or_create_platform_principal(
                    db, tenant_id=TENANT, platform="slack", external_id="requester"
                )
                await mark_principal_foreign(db, principal_id=principal.id, home_id="elsewhere")
            return bound

    observed = MarksForeignOnBinding(host.journal.state_store)
    runtime = host.deps.turn_runtimes[PROFILE]
    journal = replace(host.journal, state_store=observed)  # pyright: ignore[reportArgumentType]
    deps = replace(
        host.deps,
        state_store=observed,  # pyright: ignore[reportArgumentType]
        turn_runtimes={PROFILE: replace(runtime, journal=journal)},
    )
    admission = with_room_grant(
        host.admission, tenant_id=TENANT, channel_id=CHANNEL.channel_id, thread_id="thread"
    )
    assert admission.grant is not None and admission.hold is None
    grant = replace(admission.grant, platform="slack", human_invocation=True)
    with pytest.raises(SessionBusyError) as refused:
        await prepare(replace(host, deps=deps, journal=journal), replace(admission, grant=grant))
    assert observed.binding_writes == 1, "the first check passed; the last one refused"
    assert refused.value.pending_reasons == ("seal",)
    assert not host.transport.requests
