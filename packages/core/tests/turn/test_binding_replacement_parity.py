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
from typing import Any

import pytest
from daimon.core.session_compat import ReplaceSession, UpdateInPlace
from daimon.core.turn import prepare as preparation
from daimon.core.turn.replace_binding import (
    BINDING_FIELDS,
    BindingFacts,
    BindingField,
    OldSession,
    binding_decision,
    carries_nothing,
    github_refs,
    recorded_facts,
    replace_binding,
    wait_for_github_answer,
)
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
from mux.state.lease import Slot
from mux.state.memory import MemoryStateStore
from mux.state.store import ERA_REF

SCOPE = Scope(tenant_id="t", account_id="a", principal_id="daimon", authorization_id="turn")
THREAD = ThreadRef(
    channel=ChannelRef(tenant_id="t", platform="slack", channel_id="c"), thread_id="x"
)
SLOT = Slot(thread=THREAD, account_id="a")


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


@pytest.mark.parametrize("profile", sorted(HOSTS))
def test_every_host_records_and_compares_the_room_rules_github_answer(profile: str) -> None:
    """Each host writes the answer on the binding it creates (`github_refs`), compares it
    (`BindingFacts.github_withheld`) and carries nothing when it takes GitHub away."""
    module = inspect.getmodule(HOSTS[profile])
    assert module is not None
    calls = [
        (node.func.id, node)
        for node in ast.walk(ast.parse(inspect.getsource(module)))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    ]
    assert any(name == "github_refs" for name, _ in calls), module.__name__
    for name, call in calls:
        needed = {"BindingFacts": "github_withheld", "replace_binding": "carry"}.get(name)
        if needed is not None:
            assert needed in {k.arg for k in call.keywords}, (module.__name__, call.lineno)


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

    def __post_init__(self) -> None:
        self.events = SimpleNamespace(list=self._list)
        self.sessions = SimpleNamespace(archive=self._archive, delete=self._delete)

    async def _list(self, scope: Scope, ref: ResourceRef, *, page: object) -> object:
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
            "account_scope": facts.account_scope,
            "model": facts.model,
            "plan_digest": facts.plan_digest,
        },
        generation=1,
        config_revision=facts.config_revision,
        legacy_account_id="a",
    )


@pytest.mark.parametrize("name", BINDING_FIELDS)
@pytest.mark.parametrize("profile", sorted(HOSTS))
async def test_every_binding_field_change_continues_without_raising(
    profile: str, name: BindingField
) -> None:
    recorded = _facts(profile)
    old = _binding(recorded)
    assert recorded_facts(old) == recorded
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


@pytest.mark.parametrize("profile", sorted(HOSTS))
async def test_taking_github_away_replaces_the_session_and_carries_nothing(profile: str) -> None:
    """The old session may hold a repo's content: nothing of it is read or carried, as a
    Managed Agents session that loses GitHub. Giving GitHub back replaces it and carries."""
    recorded = _facts(profile)
    withheld = replace(recorded, github_withheld=True)
    old = _binding(recorded)
    assert recorded_facts(old) == recorded
    marked = old.model_copy(update={"native_refs": {**old.native_refs, **github_refs(True)}})
    assert recorded_facts(marked) == withheld and github_refs(False) == {}
    for before, after in ((recorded, withheld), (withheld, recorded)):
        decision = binding_decision(before, after, updatable=_updatable(profile))
        assert isinstance(decision, ReplaceSession) and "github_access" in decision.reasons
    assert carries_nothing(recorded, without_github=True)
    assert not carries_nothing(withheld, without_github=True)
    assert not carries_nothing(recorded, without_github=False)

    store = MemoryStateStore()
    await store.put_binding(old, expected_generation=0)
    stored = await store.get_binding(SLOT)
    assert stored is not None
    backend = _Backend(archive_supported=recorded.provider == "openai")
    read: list[object] = []
    listing = backend.events.list

    async def counting(*args: object, **kwargs: object) -> object:
        read.append(args)
        return await listing(*args, **kwargs)

    backend.events = SimpleNamespace(list=counting)
    mounted: list[object] = []

    async def create(era: str, mounts: object, lease: object) -> ProviderBinding:
        mounted.append(mounts)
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
        reasons=("github_access",),
        create=create,
        now=datetime.now(UTC),
        model_id="model-1",
        agent_name="Daimon",
        target_artifacts=SimpleNamespace(),  # pyright: ignore[reportArgumentType]
        carry=not carries_nothing(recorded, without_github=True),
    )
    assert read == [] and mounted == [()], "the old session is neither read nor carried"
    assert backend.ended == ["old-session"], "it is still ended"
    continuity = replaced.continuity
    assert (continuity.state, continuity.transfer_kind, continuity.user_prefix) == (
        "replaced",
        None,
        "",
    )
    assert continuity.predecessor_session_id == "old-session"


@pytest.mark.parametrize("profile", sorted(HOSTS))
def test_every_host_waits_for_an_unknown_answer_before_it_replaces(profile: str) -> None:
    module = inspect.getmodule(HOSTS[profile])
    assert module is not None
    called = {
        node.func.id
        for node in ast.walk(ast.parse(inspect.getsource(module)))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }
    assert "wait_for_github_answer" in called, module.__name__


@pytest.mark.parametrize("publish_coming", [False, True])
async def test_an_unknown_answer_neither_runs_nor_replaces_a_session_with_github(
    monkeypatch: pytest.MonkeyPatch, publish_coming: bool
) -> None:
    """As for Managed Agents: the session's work stays while Daimon checks again. A provider
    conversation has no session row for the button (`mapping_id` None)."""
    import contextlib
    import uuid
    from collections.abc import AsyncIterator

    from daimon.core.outside_access import GithubAccess
    from daimon.core.turn import replace_binding as module
    from daimon.core.turn.errors import GithubAccessUnknown

    async def publish_expected(_db: object, **_: object) -> bool:
        return publish_coming

    monkeypatch.setattr(module, "facts_publish_expected", publish_expected)

    @contextlib.asynccontextmanager
    async def sessionmaker() -> AsyncIterator[None]:
        yield None

    def request(*, reuse: bool = True) -> Any:
        return SimpleNamespace(
            reuse_existing=reuse,
            transfer=None,
            tenant_id=uuid.uuid4(),
            deps=SimpleNamespace(sessionmaker=sessionmaker),
        )

    with_github = _facts("openai.persistent_workspace")
    without = replace(with_github, github_withheld=True)
    for reason, still in (("room_unknown", publish_coming), ("standing_unknown", False)):
        unknown = GithubAccess("unknown", reason, "on")  # pyright: ignore[reportArgumentType]
        with pytest.raises(GithubAccessUnknown) as refused:
            await wait_for_github_answer(request(), with_github, unknown)
        assert (refused.value.reason, refused.value.still_checking) == (reason, still)
        assert refused.value.mapping_id is None
        # Built without GitHub, a fresh start, or a mode that does not apply: it goes on.
        await wait_for_github_answer(request(), without, unknown)
        await wait_for_github_answer(request(reuse=False), with_github, unknown)
        await wait_for_github_answer(
            request(),
            with_github,
            GithubAccess("unknown", reason, "shadow"),  # pyright: ignore[reportArgumentType]
        )
    for answer in ("keep", "withhold"):
        await wait_for_github_answer(
            request(),
            with_github,
            GithubAccess(answer, "contained", "on"),  # pyright: ignore[reportArgumentType]
        )


def test_the_card_offers_no_button_a_provider_conversation_does_not_have() -> None:
    from daimon.core.continuity.messages import START_FRESH_WITHOUT_REPOS, render_github_unknown

    with_row = render_github_unknown(still_checking=False, person=False)
    without_row = render_github_unknown(still_checking=False, person=False, can_start_fresh=False)
    assert START_FRESH_WITHOUT_REPOS in with_row
    assert START_FRESH_WITHOUT_REPOS not in without_row
    assert without_row.endswith("Start a new conversation to continue without repos.")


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
