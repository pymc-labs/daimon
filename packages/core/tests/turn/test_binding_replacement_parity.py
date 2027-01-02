"""Every provider host replaces a mismatched binding through one helper, never refuses it.

Hosts come from the live preparation registry; each is checked for the shared
decision and replacement calls, then every binding field is changed on each one.
"""

from __future__ import annotations

import ast
import inspect
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest
from daimon.core.session_compat import ReplaceSession, ReuseAsIs, UpdateInPlace
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.turn import prepare as preparation
from daimon.core.turn.binding_origin import binding_origin
from daimon.core.turn.carry_over import replaced_session
from daimon.core.turn.continuity_decision import ContinuityDecision
from daimon.core.turn.replace_binding import (
    BINDING_FIELDS,
    BindingFacts,
    BindingField,
    OldSession,
    binding_decision,
    recorded_facts,
    replace_binding,
)
from daimon.core.who_answers import NO_HOLD, HoldRecord, Origin
from daimon.testing.factories import make_tenant
from mux.contracts.events import (
    AgentMessagePayload,
    ArtifactPart,
    ImagePart,
    TextPart,
    ToolUsePayload,
    UserMessagePayload,
)
from mux.contracts.ids import ChannelRef, ResourceRef, Scope, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.errors import UnsupportedCapability
from mux.profiles import MANAGED_AGENTS
from mux.state.lease import Slot
from mux.state.memory import MemoryStateStore
from mux.state.store import ERA_REF

from tests.test_session_compat import make_snapshot  # pyright: ignore[reportMissingTypeStubs]

SCOPE = Scope(tenant_id="t", account_id="a", principal_id="daimon", authorization_id="turn")
THREAD = ThreadRef(
    channel=ChannelRef(tenant_id="t", platform="slack", channel_id="c"), thread_id="x"
)
SLOT = Slot(thread=THREAD, account_id="a")


@pytest.mark.parametrize(
    "profile",
    [
        "openai.persistent_workspace",
        "openai.conversation_only",
        "gemini.inline_reuse",
        "selfhosted.loop",
    ],
)
def test_one_continuity_decision_covers_recorded_and_unstamped_hosted_work(
    profile: str,
) -> None:
    binding = ProviderBinding(
        id="prior",
        thread=THREAD,
        provider="openai"
        if profile.startswith("openai")
        else "gemini"
        if profile.startswith("gemini")
        else "selfhosted",
        profile=profile,
        native_refs={"session": "prior"},
        generation=1,
        config_revision=1,
    )
    now = Origin("agent-a", None, NO_HOLD)
    room_space = ContinuityDecision("space", True)
    room_place = ContinuityDecision("place", True)
    supplied = ContinuityDecision("explicit", False)
    private = ContinuityDecision("place", False)
    assert room_space.permits(binding, Origin("agent-a", None, NO_HOLD), now)
    assert not room_space.permits(binding, Origin("agent-b", None, NO_HOLD), now)
    assert not room_space.permits(binding, Origin(None, None, NO_HOLD), now)
    assert room_place.permits(binding, Origin(None, None, NO_HOLD), now) is (
        profile
        in {"openai.persistent_workspace", "openai.conversation_only", "gemini.inline_reuse"}
    )
    assert supplied.permits(binding, Origin(None, None, NO_HOLD), now)
    assert private.permits(binding, Origin(None, None, NO_HOLD), now)


@pytest.mark.parametrize("decision", ["place", "space", "explicit", "private"])
@pytest.mark.parametrize("profile", sorted({"openai.conversation_only", "gemini.inline_reuse"}))
@pytest.mark.parametrize("source", ["discord:room:member", None])
def test_a_hold_change_replaces_a_hosted_conversation_on_every_path(
    decision: str, profile: str, source: str | None
) -> None:
    """The hold is asked before the two answers that never compare the responder: a private
    chat's, and an unstamped binding's."""
    chosen = {
        "place": ContinuityDecision("place", True),
        "space": ContinuityDecision("space", True),
        "explicit": ContinuityDecision("explicit", False),
        "private": ContinuityDecision("place", False),
    }[decision]
    binding = _binding(_facts(profile))
    now = Origin("agent-1", None, HoldRecord("discord:room:client"))
    for agent in ("agent-1", None):
        recorded = Origin(agent, None, None if source is None else HoldRecord(source))
        assert not chosen.permits(binding, recorded, now)
        for base, reasons in (
            (ReuseAsIs(), ("credential_hold",)),
            (UpdateInPlace(ops=(), reasons=("tools",)), ("tools", "credential_hold")),
        ):
            assert chosen.select_replacement(base, binding, recorded, now) == ReplaceSession(
                reasons=reasons  # pyright: ignore[reportArgumentType]
            )
    alike = Origin("agent-1", None, now.hold)
    assert chosen.permits(binding, alike, now)
    assert chosen.select_replacement(ReuseAsIs(), binding, alike, now) == ReuseAsIs()


def test_fresh_room_replacement_keeps_all_main_reasons() -> None:
    binding = ProviderBinding(
        id="prior",
        thread=THREAD,
        provider="openai",
        profile="openai.persistent_workspace",
        native_refs={"session": "prior", "space_binding": "north"},
        generation=1,
        config_revision=1,
    )
    base = ReplaceSession(reasons=("space_binding", "model"))
    decision = ContinuityDecision("place", True)
    assert (
        decision.select_replacement(
            base, binding, Origin(None, "north", NO_HOLD), Origin("agent-a", "south", NO_HOLD)
        )
        == base
    )


@pytest.mark.parametrize("responder", ["agent-1", "agent-2", None])
async def test_live_first_provider_binding_uses_its_session_row_before_any_file_read(
    db_session_factory, responder: str | None
) -> None:
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        await create_thread_session(
            db,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread",
            account_id=UUID(int=1),
            ma_session_id="old-session",
            ma_agent_id=responder,
            effective_config=make_snapshot(),
        )
    binding = ProviderBinding(
        id="live-shared",
        thread=ThreadRef(
            channel=ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="room"),
            thread_id="thread",
        ),
        provider=MANAGED_AGENTS.provider,
        profile=MANAGED_AGENTS.profile_id,
        native_refs={"session": "old-session"},
        generation=1,
        config_revision=1,
    )
    source = await binding_origin(binding, tenant_id=tenant.id, sessions=db_session_factory)
    assert (source.agent if source is not None else None) == responder
    old = OldSession(
        binding=binding,
        ref=ResourceRef(
            id="old-session",
            kind="session",
            provider=MANAGED_AGENTS.provider,
            account_scope_id="scope-1",
        ),
        backend=_Backend(),  # pyright: ignore[reportArgumentType]
    )
    request = SimpleNamespace(
        tenant_id=tenant.id,
        deps=SimpleNamespace(sessionmaker=db_session_factory),
        admission=SimpleNamespace(
            agent=SimpleNamespace(id="agent-1"), shared_owner=None, hold=None
        ),
        space_binding=None,
        continuity=ContinuityDecision("space", True),
    )
    selected = await replaced_session(request, MemoryStateStore(), binding, old)
    if responder == "agent-1":
        assert selected is old
    else:
        assert selected.ref is None and selected.backend is None


def _registered_hosts() -> dict[str, object]:
    from daimon.core.turn.runtimes import hosted_backend, hosted_profiles

    backends = {profile: hosted_backend(profile) for profile in hosted_profiles()}
    return {
        profile: backend.prepare
        for profile, backend in backends.items()
        if backend is not None
        and getattr(backend.prepare, "__module__", "").startswith("daimon.core.")
    }


def _updatable(profile: str) -> frozenset[BindingField]:
    from daimon.core.turn import selfhosted_host

    return selfhosted_host.UPDATABLE_FIELDS if profile.startswith("selfhosted.") else frozenset()


HOSTS = _registered_hosts()


def test_registry_finds_every_provider_host() -> None:
    providers = {profile.split(".", 1)[0] for profile in HOSTS}
    assert providers == {"openai", "gemini", "selfhosted"}


@pytest.mark.parametrize("profile", sorted(HOSTS))
def test_host_decides_and_replaces_through_the_core_helper(profile: str) -> None:
    module = inspect.getmodule(HOSTS[profile])
    assert module is not None
    called = {
        node.func.id
        for node in ast.walk(ast.parse(inspect.getsource(module)))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }
    assert {"binding_decision", "replace_binding"} <= called, module.__name__


def test_each_host_records_one_changed_responder_notice() -> None:
    modules = {inspect.getmodule(host) for host in HOSTS.values()}
    for module in modules:
        assert module is not None
        calls = [
            node
            for node in ast.walk(ast.parse(inspect.getsource(module)))
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "record_provider_answer_change"
        ]
        assert len(calls) == 1, module.__name__


def test_every_host_uses_the_shared_space_label_rule() -> None:
    from daimon.core import session_preparation

    hosts = [
        *HOSTS.values(),
        session_preparation._prepare_session_for_turn_locked,  # pyright: ignore[reportPrivateUsage]
    ]
    for host in hosts:
        module = inspect.getmodule(host)
        assert module is not None
        functions = {
            node.name: node
            for node in ast.parse(inspect.getsource(module)).body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        }
        visited: set[str] = set()
        pending = [host.__name__]
        while pending:
            name = pending.pop()
            if name in visited or name not in functions:
                continue
            visited.add(name)
            # Every name it uses: a host may hand its own step to a shared wrapper.
            called = {node.id for node in ast.walk(functions[name]) if isinstance(node, ast.Name)}
            if "resolve_space_label" in called:
                break
            pending.extend(called & functions.keys())
        else:
            pytest.fail(f"{module.__name__}.{host.__name__} misses resolve_space_label")


TEXT_ONLY: tuple[object, ...] = (
    AgentMessagePayload(item_id="i", content=(TextPart(text="It is 42."),)),
    UserMessagePayload(input_id="u", content=(TextPart(text="What is the answer?"),)),
)


@dataclass
class _Backend:
    """An old session's Events, Sessions and Artifacts ports, counting terminations."""

    ended: list[str] = field(default_factory=list[str])
    archive_supported: bool = False
    payloads: tuple[object, ...] = TEXT_ONLY
    more_pages: bool = False
    reads: int = 0

    def __post_init__(self) -> None:
        self.events = SimpleNamespace(list=self._list)
        self.sessions = SimpleNamespace(archive=self._archive, delete=self._delete)
        self.artifacts = SimpleNamespace(list=self._files)

    async def _files(self, scope: Scope, ref: ResourceRef, *, page: object) -> object:
        return SimpleNamespace(data=())

    async def _list(self, scope: Scope, ref: ResourceRef, *, page: object) -> object:
        self.reads += 1
        events = [SimpleNamespace(typed_payload=lambda p=p: p) for p in self.payloads]
        cursor = "next" if self.more_pages else None
        return SimpleNamespace(data=events, has_more=self.more_pages, next_cursor=cursor)

    async def _archive(self, scope: Scope, ref: ResourceRef, *, key: str) -> None:
        if not self.archive_supported:
            raise UnsupportedCapability(("archive",), "test")
        self.ended.append(ref.id)

    async def _delete(self, scope: Scope, ref: ResourceRef, *, key: str) -> None:
        self.ended.append(ref.id)


def _facts(profile: str) -> BindingFacts:
    return BindingFacts(
        profile=profile,
        provider=profile.split(".", 1)[0],
        config_revision=1,
        agent="agent-1",
        account_scope="scope-1",
        model="model-1",
        plan_digest="plan-1",
    )


def _changed(facts: BindingFacts, name: BindingField) -> BindingFacts:
    value = getattr(facts, name)
    return replace(facts, **{name: value + 1 if isinstance(value, int) else f"{value}-new"})


def _binding(facts: BindingFacts) -> ProviderBinding:
    return ProviderBinding(
        id="binding-1",
        thread=THREAD,
        provider=facts.provider,  # pyright: ignore[reportArgumentType]
        profile=facts.profile,
        native_refs={
            "session": "old-session",
            "agent": facts.agent,
            "answers": "agent-1",
            "credential_hold": NO_HOLD,
            "account_scope": facts.account_scope,
            "model": facts.model,
            "plan_digest": facts.plan_digest,
        },
        generation=1,
        config_revision=facts.config_revision,
        legacy_account_id="a",
    )


@pytest.mark.parametrize("profile", sorted(HOSTS))
def test_a_provider_binding_replaces_when_its_room_moves_spaces(profile: str) -> None:
    recorded = _facts(profile)
    binding = _binding(recorded)
    origin = Origin(agent="agent-1", space=None, hold=NO_HOLD)
    assert recorded_facts(binding, source=origin).space_binding is None
    assert (
        binding_decision(
            recorded_facts(binding, source=origin), replace(recorded, space_binding="north")
        )
        == ReuseAsIs()
    )
    north = binding.model_copy(
        update={"native_refs": {**binding.native_refs, "space_binding": "north"}}
    )
    north_origin = Origin(agent="agent-1", space="north", hold=NO_HOLD)
    assert recorded_facts(north, source=north_origin).space_binding == "north"
    assert isinstance(
        binding_decision(
            recorded_facts(north, source=north_origin), replace(recorded, space_binding="south")
        ),
        ReplaceSession,
    )
    assert isinstance(
        binding_decision(
            recorded_facts(north, source=north_origin), replace(recorded, space_binding="")
        ),
        ReplaceSession,
    )


@pytest.mark.parametrize("name", BINDING_FIELDS)
@pytest.mark.parametrize("profile", sorted(HOSTS))
async def test_every_binding_field_change_continues_without_raising(
    profile: str, name: BindingField
) -> None:
    recorded = _facts(profile)
    old = _binding(recorded)
    assert recorded_facts(old, source=Origin(agent="agent-1", space=None, hold=NO_HOLD)) == recorded
    decision = binding_decision(recorded, _changed(recorded, name), updatable=_updatable(profile))
    if name in _updatable(profile):
        assert isinstance(decision, UpdateInPlace)
        return
    assert isinstance(decision, ReplaceSession) and decision.reasons

    store = MemoryStateStore()
    await store.put_binding(old, expected_generation=0)
    stored = await store.get_binding(SLOT)
    assert stored is not None
    backend = _Backend(archive_supported=recorded.provider == "openai")
    created: list[str] = []

    async def create(era: str, mounts: object, lease: object) -> ProviderBinding:
        created.append(era)
        return stored.model_copy(update={"native_refs": {"session": f"new{era}"}})

    replaced = await replace_binding(
        store=store,
        slot=SLOT,
        scope=SCOPE,
        old=OldSession(
            binding=stored,
            ref=ResourceRef(
                id="old-session",
                kind="session",
                provider=recorded.provider,  # pyright: ignore[reportArgumentType]
                account_scope_id="scope-1",
            ),
            backend=backend,  # pyright: ignore[reportArgumentType]
        ),
        reasons=decision.reasons,
        create=create,
        now=datetime.now(UTC),
        model_id="gpt-5",
        agent_name="Daimon",
        now_origin=Origin(agent="agent-1", space=recorded.space_binding, hold=NO_HOLD),
        continuity_decision=ContinuityDecision("space", True),
    )
    assert created == [f":g{stored.generation}"]
    assert backend.ended == ["old-session"], "one terminate per replacement"
    bound = await store.get_binding(SLOT)
    assert bound is not None and bound == replaced.binding
    assert bound.generation == stored.generation + 1
    assert bound.native_refs[ERA_REF] == created[0]
    continuity = replaced.continuity
    assert continuity.state == "replaced" and continuity.applied == decision.reasons
    assert "What is the answer?" in continuity.user_prefix
    assert "Not carried over" in continuity.user_prefix
    assert "summar" not in continuity.user_prefix.lower()
    # Only text was exchanged, so the transcript carried all of it.
    assert continuity.transfer_kind == "full" and continuity.session_state().lost == ()
    assert "held no files" in continuity.user_prefix


@pytest.mark.parametrize("profile", ["openai.persistent_workspace", "gemini.inline_reuse"])
async def test_an_unstamped_space_replacement_lists_no_old_conversation_or_files(
    profile: str,
) -> None:
    old = _binding(_facts(profile))
    old = old.model_copy(
        update={"native_refs": {k: v for k, v in old.native_refs.items() if k != "answers"}}
    )
    store = MemoryStateStore()
    await store.put_binding(old, expected_generation=0)
    backend = _Backend()

    async def files(*args: object, **kwargs: object) -> object:
        raise AssertionError("old files must not be listed")

    backend.artifacts = SimpleNamespace(list=files)
    uploads = SimpleNamespace(upload=files)

    async def create(era: str, mounts: object, lease: object) -> ProviderBinding:
        return old.model_copy(
            update={"native_refs": {"session": f"new{era}", "answers": "agent-1"}}
        )

    replaced = await replace_binding(
        store=store,
        slot=SLOT,
        scope=SCOPE,
        old=OldSession(
            binding=old,
            ref=ResourceRef(
                id="old-session",
                kind="session",
                provider=old.provider,
                account_scope_id="scope-1",
            ),
            backend=backend,  # pyright: ignore[reportArgumentType]
        ),
        reasons=(),
        create=create,
        now=datetime.now(UTC),
        model_id="model",
        agent_name="Daimon",
        now_origin=Origin("agent-1", None, NO_HOLD),
        continuity_decision=ContinuityDecision("space", True),
        target_artifacts=uploads,  # pyright: ignore[reportArgumentType]
    )
    assert replaced.continuity.clean_start
    assert backend.reads == 0


async def test_a_space_replacement_reads_none_of_the_old_conversation() -> None:
    old = _binding(_facts("openai.persistent_workspace"))
    old = old.model_copy(update={"native_refs": {**old.native_refs, "space_binding": "north"}})
    store = MemoryStateStore()
    await store.put_binding(old, expected_generation=0)
    backend = _Backend(archive_supported=True)
    file_reads = 0

    async def files(*args: object, **kwargs: object) -> object:
        nonlocal file_reads
        file_reads += 1
        raise AssertionError("old files must not be read across Spaces")

    backend.artifacts = SimpleNamespace(list=files)
    uploads = SimpleNamespace(upload=files)
    ref = ResourceRef(
        id="old-session", kind="session", provider="openai", account_scope_id="scope-1"
    )

    async def create(era: str, mounts: object, lease: object) -> ProviderBinding:
        return old.model_copy(update={"native_refs": {"session": f"new{era}"}})

    replaced = await replace_binding(
        store=store, slot=SLOT, scope=SCOPE,
        old=OldSession(binding=old, ref=ref, backend=backend),  # pyright: ignore[reportArgumentType]
        reasons=("space_binding",), create=create, now=datetime.now(UTC),
        model_id="gpt-5", agent_name="Daimon", now_origin=Origin(agent="agent-1", space="south", hold=NO_HOLD), continuity_decision=ContinuityDecision("space", True), target_artifacts=uploads,
    )  # fmt: skip
    assert backend.reads == 0
    assert file_reads == 0
    assert backend.ended == ["old-session"]
    assert replaced.continuity.user_prefix == ""
    assert replaced.continuity.system_blocks == ()
    assert replaced.continuity.transfer_kind is None


def _framing(continuity: object) -> str:
    prefix = getattr(continuity, "user_prefix", "")
    blocks = getattr(continuity, "system_blocks", ())
    return prefix + "".join(block["text"] for block in blocks)


_REF = ResourceRef(id="file-1", kind="artifact", provider="openai", account_scope_id="scope-1")


@pytest.mark.parametrize(
    ("payloads", "more_pages"),
    [
        pytest.param(
            (
                *TEXT_ONLY,
                ToolUsePayload(call_id="c", tool_name="code_execution", input={}, executor="agent"),
            ),
            False,
            id="a tool ran",
        ),
        pytest.param(
            (UserMessagePayload(input_id="u", content=(ArtifactPart(artifact=_REF),)),),
            False,
            id="a person sent a file",
        ),
        pytest.param(
            (
                AgentMessagePayload(
                    item_id="i", content=(ImagePart(media_type="image/png", data_base64="AA=="),)
                ),
            ),
            False,
            id="the agent sent an image",
        ),
        pytest.param(TEXT_ONLY, True, id="older pages went unread"),
    ],
)
async def test_an_old_session_that_may_hold_work_says_its_files_did_not_come_across(
    payloads: tuple[object, ...], more_pages: bool
) -> None:
    store = MemoryStateStore()
    old = _binding(_facts("gemini.inline_reuse"))
    await store.put_binding(old, expected_generation=0)
    stored = await store.get_binding(SLOT)
    assert stored is not None

    async def create(era: str, mounts: object, lease: object) -> ProviderBinding:
        return stored.model_copy(update={"native_refs": {"session": "new"}})

    replaced = await replace_binding(
        store=store,
        slot=SLOT,
        scope=SCOPE,
        old=OldSession(
            binding=stored,
            ref=ResourceRef(
                id="old-session", kind="session", provider="gemini", account_scope_id="scope-1"
            ),
            backend=_Backend(payloads=payloads, more_pages=more_pages),  # pyright: ignore[reportArgumentType]
        ),
        reasons=("history_unreadable",),
        create=create,
        now=datetime.now(UTC),
        model_id="gemini-3.8-flash",
        agent_name="Daimon",
        now_origin=Origin(agent="agent-1", space=None, hold=NO_HOLD),
        continuity_decision=ContinuityDecision("space", True),
    )
    continuity = replaced.continuity
    assert continuity.state == "replaced" and continuity.transfer_kind == "transcript"
    assert continuity.session_state().lost == ("working files",)
    assert continuity.announces_replacement()
    assert "files could not be saved" in _framing(continuity)


async def test_unreadable_old_session_gets_the_lost_workspace_framing() -> None:
    store = MemoryStateStore()
    old = _binding(_facts("openai.persistent_workspace"))
    await store.put_binding(old, expected_generation=0)
    stored = await store.get_binding(SLOT)
    assert stored is not None

    async def create(era: str, mounts: object, lease: object) -> ProviderBinding:
        return stored.model_copy(update={"native_refs": {"session": "new"}})

    replaced = await replace_binding(
        store=store,
        slot=SLOT,
        scope=SCOPE,
        old=OldSession(binding=stored, ref=None, backend=None),
        reasons=("environment",),
        create=create,
        now=datetime.now(UTC),
        model_id="gpt-5",
        agent_name="Daimon",
        now_origin=Origin(agent="agent-1", space=None, hold=NO_HOLD),
        continuity_decision=ContinuityDecision("space", True),
    )
    assert replaced.continuity.state == "replaced_after_loss"
    assert "was lost" in replaced.continuity.user_prefix
    assert replaced.continuity.predecessor_session_id == "old-session", (
        "an unread session is still named, so its kept framing is taken over"
    )


async def test_replacement_when_binding_lost_during_create_then_ends_the_new_session() -> None:
    """A successor that lost the binding race is ended, not orphaned, and the turn waits."""
    from daimon.core.turn.errors import SessionBusyError

    store = MemoryStateStore()
    await store.put_binding(_binding(_facts("openai.persistent_workspace")), expected_generation=0)
    stored = await store.get_binding(SLOT)
    assert stored is not None
    abandoned: list[str] = []
    dated: list[str] = []

    async def create(era: str, mounts: object, lease: object) -> ProviderBinding:
        # Another writer moves the binding on while the slow create runs.
        await store.put_binding(stored.model_copy(update={"generation": 2}), expected_generation=1)
        return stored.model_copy(update={"native_refs": {"session": "new"}})

    async def abandon(lost: ProviderBinding) -> None:
        abandoned.append(lost.native_refs["session"])

    def clock() -> datetime:
        dated.append("renewed")
        return datetime.now(UTC)

    with pytest.raises(SessionBusyError):
        await replace_binding(
            store=store,
            slot=SLOT,
            scope=SCOPE,
            old=OldSession(binding=stored, ref=None, backend=None),
            reasons=("environment",),
            create=create,
            now=datetime.now(UTC),
            model_id="gpt-5",
            agent_name="Daimon",
            now_origin=Origin(agent="agent-1", space=None, hold=NO_HOLD),
            continuity_decision=ContinuityDecision("space", True),
            clock=clock,
            abandon=abandon,
        )
    assert abandoned == ["new"], f"the losing session was not ended: {abandoned}"
    assert dated == ["renewed"], "the renewal must be dated after the create"


# Each `raise ContinuityLost` left in core, and why it is not a binding mismatch.
CONTINUITY_LOST_ALLOWED = {
    ("turn/openai_host.py", "OpenAI session terminated during creation"): "provider ended it",
    ("turn/openai_host.py", "OpenAI session terminated"): "provider ended it",
    ("turn/selfhosted_host.py", "self-hosted session terminated"): "provider ended it",
    ("turn/gemini.py", "Gemini stream history has an unrecoverable gap."): "stream gap",
}


def test_no_binding_mismatch_raises_continuity_lost_outside_mux_drivers() -> None:
    root = Path(preparation.__file__).parents[1]
    found: set[tuple[str, str]] = set()
    for path in root.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if not (
                isinstance(node, ast.Raise)
                and isinstance(node.exc, ast.Call)
                and isinstance(node.exc.func, ast.Name)
                and node.exc.func.id == "ContinuityLost"
            ):
                continue
            evidence = next(
                (
                    item.value
                    for arg in node.exc.args
                    if isinstance(arg, ast.Tuple)
                    for item in arg.elts
                    if isinstance(item, ast.Constant) and isinstance(item.value, str)
                ),
                "",
            )
            found.add((path.relative_to(root).as_posix(), evidence))
    assert found == set(CONTINUITY_LOST_ALLOWED)
