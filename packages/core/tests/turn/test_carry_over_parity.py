"""Every provider move carries the conversation over, in every direction.

Pairs come from the live preparation registry plus Managed Agents; each host
module and the Managed Agents bind path are checked for the one core helper.
"""

from __future__ import annotations

import ast
import base64
import contextlib
import inspect
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest
from daimon.core._models import ThreadSession
from daimon.core.channel_backend import channel_ref
from daimon.core.media.files import UPLOADS_DIR, workspace_file_blocks
from daimon.core.turn import carry_over, gemini_prepare
from daimon.core.turn import prepare as preparation
from daimon.core.turn.admission import Admission
from daimon.core.turn.carry_over import CarriedOver, carry_on_adoption
from daimon.core.turn.continuity_decision import ContinuityDecision
from daimon.core.turn.prepare import ContinuityOutcome, ProviderPreparationRequest
from daimon.core.turn.replace_binding import HeldFiles, OldSession, replace_binding
from daimon.core.turn.runtimes import hosted_backend
from daimon.core.turn_hold import TurnHold
from daimon.core.who_answers import NO_HOLD, Origin
from daimon.testing.factories import make_account, make_tenant, make_thread_session
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.ids import ResourceRef
from mux.contracts.resources import ProviderBinding, ResourceBinding
from mux.profiles import MANAGED_AGENTS, backend_selection, open_models
from mux.state.memory import MemoryStateStore
from mux.state.store import RELEASED_REF, released_successor
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from tests.turn.conformance_support import patch_hosted  # pyright: ignore[reportMissingTypeStubs]
from tests.turn.test_binding_replacement_parity import (  # pyright: ignore[reportMissingTypeStubs]
    HOSTS,
    SCOPE,
    SLOT,
    THREAD,
    _Backend,  # pyright: ignore[reportPrivateUsage]
)

MA = MANAGED_AGENTS.profile_id
PROFILES = (*sorted(HOSTS), MA)
PAIRS = [(s, t) for s in PROFILES for t in PROFILES if s.split(".")[0] != t.split(".")[0]]
RELEASED_AT = datetime(2026, 11, 1, 12, tzinfo=UTC)


def _provider(profile: str) -> str:
    return MANAGED_AGENTS.provider if profile == MA else profile.split(".", 1)[0]


def _revision(profile: str, local: int) -> ConfigRevision:
    backend = _provider(profile)
    # An open backend (self-hosted) has no default model: the harness's catalog names it.
    model = "gpt-6-luna" if open_models(backend) else backend_selection(backend).model  # pyright: ignore[reportArgumentType]
    resolved = resolve_default(
        BackendConfig(backend=backend, profile=profile, model=model)  # pyright: ignore[reportArgumentType]
    )
    return ConfigRevision.create(THREAD.channel, local, resolved)


def _old_binding(profile: str, revision: int, refs: dict[str, str]) -> ProviderBinding:
    return ProviderBinding(
        id="binding-1",
        thread=THREAD,
        provider=_provider(profile),  # pyright: ignore[reportArgumentType]
        profile=profile,
        native_refs=refs,
        generation=1,
        config_revision=revision,
        legacy_account_id="a",
    )


def _ref(binding: ProviderBinding) -> ResourceRef:
    return ResourceRef(
        id="old-session",
        kind="session",
        provider=binding.provider,
        account_scope_id="scope-1",
    )


async def _request(
    monkeypatch: pytest.MonkeyPatch,
    store: MemoryStateStore,
    *,
    target: str,
    rows: list[SimpleNamespace],
    sessions: async_sessionmaker[AsyncSession] | None = None,
    runtimes: dict[str, object] | None = None,
    backend: object | None = None,
    space_binding: str | None = None,
    answering_agent: str = "agent-a",
    answer_source: str = "space",
    hold: TurnHold | None = None,
) -> ProviderPreparationRequest:
    """A preparation into `target`; `rows` are the thread's session rows, newest last."""
    backend = backend if backend is not None else _Backend()

    async def get_row(session: object, **_: object) -> object:
        return rows[-1] if rows else None

    def reader(
        runtime: object, revision: object, scope: object, binding: ProviderBinding, store: object
    ) -> OldSession:
        return OldSession(binding=binding, ref=_ref(binding), backend=backend)  # pyright: ignore[reportArgumentType]

    @contextlib.asynccontextmanager
    async def sessionmaker() -> AsyncIterator[None]:
        yield None

    tenant_id = uuid.uuid4()
    account_id = uuid.uuid4()
    if sessions is not None:
        async with sessions.begin() as session:
            tenant = await make_tenant(session, platform="slack")
            account = await make_account(session, tenant=tenant)
            tenant_id, account_id = tenant.id, account.id
            for source in rows:
                mapped = await make_thread_session(
                    session,
                    tenant=tenant,
                    account=account,
                    platform="slack",
                    thread_id="x",
                    ma_session_id=source.ma_session_id,
                    ma_agent_id=source.ma_agent_id,
                    created_at=source.created_at,
                )
                await session.execute(
                    update(ThreadSession)
                    .where(ThreadSession.id == mapped.id)
                    .values(
                        effective_config={
                            "space_binding": source.effective_config.space_binding,
                            "mcp_hold": None,
                        }
                    )
                )

    def ma_backend(*_: object, **__: object) -> _Backend:
        return backend

    def ma_ref(*_: object, **__: object) -> ResourceRef:
        return _ref(_old_binding(MA, 0, {}))

    monkeypatch.setattr(carry_over, "get_thread_session_at", get_row)
    monkeypatch.setattr(carry_over, "managed_agents", ma_backend)
    monkeypatch.setattr(carry_over, "resource_ref", ma_ref)
    for profile in HOSTS:
        patch_hosted(monkeypatch, profile, reader=reader)
    request = SimpleNamespace(
        deps=SimpleNamespace(
            sessionmaker=sessions if sessions is not None else sessionmaker,
            turn_runtimes=runtimes if runtimes is not None else {p: object() for p in HOSTS},
            turn_runtime_factory=None,
            anthropic=None,
        ),
        admission=SimpleNamespace(
            agent=SimpleNamespace(id=answering_agent),
            shared_owner=None,
            hold=hold,
            backend_revision=None
            if target == MA
            else await store.put_config_revision(_revision(target, 2)),
        ),
        scope=SCOPE,
        tenant_id=tenant_id,
        platform="slack",
        thread_id="x",
        session_account_id=account_id,
        reuse_existing=True,
        space_binding=space_binding,
        continuity=ContinuityDecision(answer_source, True),
        now=lambda: RELEASED_AT + timedelta(minutes=1),
    )
    return cast(ProviderPreparationRequest, request)


def _row(
    at: datetime, session_id: str = "old-session", space_binding: str | None = None
) -> SimpleNamespace:
    return SimpleNamespace(
        ma_session_id=session_id,
        ma_agent_id="agent-a",
        created_at=at,
        effective_config=SimpleNamespace(space_binding=space_binding),
    )


async def _move(
    monkeypatch: pytest.MonkeyPatch,
    store: MemoryStateStore,
    *,
    source: str,
    target: str,
    ma_row_at: datetime | None,
    sessions: async_sessionmaker[AsyncSession] | None = None,
    runtimes: dict[str, object] | None = None,
    space_binding: str | None = None,
    predecessor_space: str | None = None,
    answering_agent: str = "agent-a",
    answer_source: str = "space",
    hold: TurnHold | None = None,
) -> CarriedOver | None:
    rows = [_row(ma_row_at, space_binding=predecessor_space)] if ma_row_at is not None else []
    request = await _request(
        monkeypatch,
        store,
        target=target,
        rows=rows,
        sessions=sessions,
        runtimes=runtimes,
        space_binding=space_binding,
        answering_agent=answering_agent,
        answer_source=answer_source,
        hold=hold,
    )
    return await carry_on_adoption(
        request,
        store=store,
        slot=SLOT,
        model_id="model-1",
        agent_name="Daimon",
    )


async def _released(
    store: MemoryStateStore,
    profile: str,
    *,
    space_binding: str | None = None,
    legacy_answer: bool = False,
    answering_agent: str = "agent-a",
    hold: str | None = NO_HOLD,
) -> None:
    revision = await store.put_config_revision(_revision(profile, 1))
    old = _old_binding(
        profile,
        revision.local,
        {
            "session": "old-session",
            "account_scope": "scope-1",
            **({"credential_hold": hold} if hold is not None else {}),
            **({} if legacy_answer else {"answers": answering_agent}),
            **({"space_binding": space_binding} if space_binding is not None else {}),
        },
    )
    await store.put_binding(old, expected_generation=0)
    await store.put_binding(released_successor(old, released_at=RELEASED_AT), expected_generation=1)


@pytest.mark.parametrize("source", sorted(HOSTS))
async def test_old_provider_binding_without_a_responder_carries_no_work(
    monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    store = MemoryStateStore()
    await _released(store, source, legacy_answer=True)
    carried = await _move(
        monkeypatch,
        store,
        source=source,
        target=MA,
        ma_row_at=None,
        answering_agent="agent-b",
    )
    assert carried is not None
    assert carried.continuity.clean_start
    assert not carried.continuity.user_prefix and not carried.mounts


@pytest.mark.parametrize("source", ["openai.persistent_workspace", "gemini.inline_reuse"])
async def test_unstamped_hosted_predecessor_keeps_the_places_adoption(
    monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    store = MemoryStateStore()
    await _released(store, source, legacy_answer=True)
    carried = await _move(
        monkeypatch,
        store,
        source=source,
        target=MA,
        ma_row_at=None,
        answer_source="place",
    )
    assert carried is not None
    assert not carried.continuity.clean_start
    assert "What is the answer?" in carried.continuity.user_prefix


async def test_released_claude_pointer_uses_the_session_rows_responder(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    store = MemoryStateStore()
    await _released(store, MA, answering_agent="wrong-binding-answer")
    request = await _request(
        monkeypatch,
        store,
        target="selfhosted.loop",
        rows=[_row(RELEASED_AT - timedelta(hours=1), space_binding="north")],
        sessions=db_session_factory,
        space_binding="north",
    )
    predecessor = await carry_over.thread_predecessor(request, store, SLOT)
    assert predecessor is not None
    assert predecessor.native_refs["answers"] == "agent-a"
    assert predecessor.native_refs["space_binding"] == "north"


@pytest.mark.parametrize("target", sorted(HOSTS))
async def test_live_shared_claude_binding_carries_to_each_host_for_its_recorded_responder(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    target: str,
) -> None:
    store = MemoryStateStore()
    old = _old_binding(MA, 1, {"session": "old-session"})
    await store.put_binding(old, expected_generation=0)
    request = await _request(
        monkeypatch,
        store,
        target=target,
        rows=[_row(RELEASED_AT - timedelta(hours=1))],
        sessions=db_session_factory,
    )
    source = await carry_over.replaced_session(request, store, old, None)
    assert source.ref is not None, "the live pointer reads its session row"

    async def create(era: str, mounts: object, lease: object) -> ProviderBinding:
        return old.model_copy(
            update={
                "provider": _provider(target),
                "profile": target,
                "native_refs": {"session": f"new{era}", "answers": "agent-a"},
            }
        )

    replaced = await replace_binding(
        store=store,
        slot=SLOT,
        scope=SCOPE,
        old=source,
        reasons=("provider",),
        create=create,
        now=RELEASED_AT,
        model_id="model-1",
        agent_name="Daimon",
        now_origin=Origin(agent="agent-a", space=None, hold=NO_HOLD),
        continuity_decision=ContinuityDecision("space", True),
        sessions=db_session_factory,
        tenant_id=request.tenant_id,
    )
    assert "What is the answer?" in replaced.continuity.user_prefix
    assert not replaced.continuity.clean_start


@pytest.mark.parametrize(("source", "target"), PAIRS)
async def test_provider_move_when_confirmed_then_carries_the_excerpt(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    source: str,
    target: str,
) -> None:
    store = MemoryStateStore()
    if source != MA:
        await _released(store, source)
    carried = await _move(
        monkeypatch,
        store,
        source=source,
        target=target,
        ma_row_at=RELEASED_AT - timedelta(hours=1) if source == MA else None,
        sessions=db_session_factory if source == MA else None,
    )
    assert carried is not None, f"{source} -> {target} carried nothing"
    continuity = carried.continuity
    assert continuity.state == "replaced", f"{source} -> {target}: {continuity.state}"
    assert "What is the answer?" in continuity.user_prefix, "excerpt missing"


@pytest.mark.parametrize("source", ["openai.persistent_workspace", "gemini.inline_reuse", MA])
async def test_provider_move_to_another_agent_carries_no_transcript(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    source: str,
) -> None:
    store = MemoryStateStore()
    if source != MA:
        await _released(store, source)
    carried = await _move(
        monkeypatch,
        store,
        source=source,
        target="selfhosted.loop",
        ma_row_at=RELEASED_AT - timedelta(hours=1) if source == MA else None,
        sessions=db_session_factory if source == MA else None,
        answering_agent="agent-b",
    )
    assert carried is not None
    assert carried.continuity.clean_start
    assert not carried.continuity.user_prefix
    assert not carried.mounts


@pytest.mark.parametrize("source", ["openai.persistent_workspace", MA])
@pytest.mark.parametrize(
    ("predecessor_space", "current_space", "carries"),
    [
        ("north", "north", True),
        (None, "north", True),
        ("north", None, True),
        ("north", "south", False),
    ],
)
async def test_provider_move_respects_the_recorded_room_space(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    source: str,
    predecessor_space: str | None,
    current_space: str | None,
    carries: bool,
) -> None:
    """Both directions carry legacy or matching work, and refuse a known boundary."""
    store = MemoryStateStore()
    if source != MA:
        await _released(store, source, space_binding=predecessor_space)
    carried = await _move(
        monkeypatch,
        store,
        source=source,
        target=MA if source != MA else "openai.persistent_workspace",
        ma_row_at=RELEASED_AT - timedelta(hours=1) if source == MA else None,
        sessions=db_session_factory if source == MA else None,
        space_binding=current_space,
        predecessor_space=predecessor_space,
    )
    assert carried is not None
    if carries:
        assert "What is the answer?" in carried.continuity.user_prefix
        assert carried.space_binding == (
            predecessor_space if current_space is None else current_space
        )
    else:
        assert carried.continuity.clean_start
        assert carried.continuity.session_state().lost
        assert not carried.continuity.user_prefix and not carried.mounts


@pytest.mark.parametrize(
    ("recorded", "carries"),
    [("slack:c:member", True), ("slack:c:client", False), (NO_HOLD, False), (None, False)],
)
@pytest.mark.parametrize("source", sorted(HOSTS))
async def test_provider_move_keeps_the_recorded_hold_and_carries_only_under_it(
    monkeypatch: pytest.MonkeyPatch, source: str, recorded: str | None, carries: bool
) -> None:
    """The hold survives the release and the predecessor read, so the next provider sees it."""
    store = MemoryStateStore()
    await _released(store, source, hold=recorded)
    member = TurnHold("slack", "c", False)
    request = await _request(monkeypatch, store, target=MA, rows=[], hold=member)
    predecessor = await carry_over.thread_predecessor(request, store, SLOT)
    assert predecessor is not None
    assert predecessor.native_refs.get("credential_hold") == recorded
    carried = await _move(monkeypatch, store, source=source, target=MA, ma_row_at=None, hold=member)
    assert carried is not None
    assert ("What is the answer?" in carried.continuity.user_prefix) is carries
    assert carried.continuity.clean_start is not carries


@pytest.mark.parametrize("target", [p for p in PROFILES if p != "openai.persistent_workspace"])
async def test_legacy_release_without_a_responder_starts_clean(
    monkeypatch: pytest.MonkeyPatch, target: str
) -> None:
    store = MemoryStateStore()
    old = _old_binding("openai.persistent_workspace", 1, {"session": "old-session"})
    await store.put_binding(old, expected_generation=0)
    legacy = old.model_copy(update={"generation": 2, "native_refs": {RELEASED_REF: "1"}})
    await store.put_binding(legacy, expected_generation=1)
    carried = await _move(monkeypatch, store, source="", target=target, ma_row_at=None)
    assert carried is not None, f"legacy release into {target} carried nothing"
    assert carried.continuity.state == "replaced", carried.continuity.state
    assert carried.continuity.clean_start
    assert not carried.continuity.user_prefix and not carried.mounts


async def test_missing_runtime_when_carried_then_degrades_to_the_lost_framing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = MemoryStateStore()
    await _released(store, "openai.persistent_workspace")
    carried = await _move(
        monkeypatch,
        store,
        source="openai.persistent_workspace",
        target=MA,
        ma_row_at=None,
        runtimes={},
    )
    assert carried is not None, "a missing runtime must still carry the framing"
    assert carried.continuity.state == "replaced_after_loss", carried.continuity.state
    assert carried.continuity.predecessor_session_id == "old-session", (
        "an unread session is still named, so its kept framing is taken over"
    )


async def test_managed_agents_target_when_found_before_the_create_then_carries_once(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The predecessor is found before the new session's row exists; that row is then
    the newest, so the next new session (a fresh start) carries nothing again."""
    store = MemoryStateStore()
    await _released(store, "openai.persistent_workspace")
    rows: list[SimpleNamespace] = []
    request = await _request(monkeypatch, store, target=MA, rows=rows, sessions=db_session_factory)
    found = await carry_over.thread_predecessor(request, store, SLOT)
    rows.append(_row(RELEASED_AT + timedelta(seconds=1), "new-session"))
    assert found is not None and found.provider == "openai", f"nothing found: {found}"
    again = await carry_over.thread_predecessor(request, store, SLOT)
    assert again is None, "a session started after the move carries nothing again"


class _FilesBackend(_Backend):
    """An old session with one file, which is also the new session's upload target."""

    def __post_init__(self) -> None:
        super().__post_init__()
        self.mounted: list[str] = []
        listed = SimpleNamespace(
            size_bytes=3,
            ref=ResourceRef(id="f-old", kind="file", provider="openai", account_scope_id="s"),
            filename="notes.txt",
            media_type="text/plain",
        )
        self.artifacts = SimpleNamespace(
            list=self._list_files, download=lambda *_: b"abc", upload=self._upload
        )
        self.session_admin = SimpleNamespace(add_file=self._add_file)
        self._listed = listed

    async def _list_files(self, *_: object, **__: object) -> object:
        return SimpleNamespace(data=[self._listed])

    async def _upload(self, *_: object, **__: object) -> object:
        ref = ResourceRef(id="f-new", kind="file", provider="anthropic", account_scope_id="s")
        return SimpleNamespace(ref=ref)

    async def _add_file(self, scope: object, session: object, mount: object, **_: object) -> None:
        self.mounted.append(cast(ResourceBinding, mount).target_path or "")


@pytest.mark.parametrize("readable", [True, False])
@pytest.mark.parametrize("recorded_space", [None, "north"])
async def test_openai_to_claude_default_when_created_then_carries_transcript_and_files(
    monkeypatch: pytest.MonkeyPatch, readable: bool, recorded_space: str | None
) -> None:
    """Found before the new session exists, the OpenAI session's conversation and file
    reach the new Claude session; unreadable, it starts with the loss framing, whose
    `replaced_after_loss` state is what the adapters tell the person."""
    store = MemoryStateStore()
    await _released(store, "openai.persistent_workspace", space_binding=recorded_space)
    backend = _FilesBackend()
    rows: list[SimpleNamespace] = []
    request = await _request(
        monkeypatch,
        store,
        target=MA,
        rows=rows,
        runtimes=None if readable else {},
        backend=backend,
        space_binding="north",
    )
    predecessor = await carry_over.thread_predecessor(request, store, SLOT)
    assert predecessor is not None, "the released OpenAI session is the predecessor"
    rows.append(_row(RELEASED_AT + timedelta(seconds=1), "new-session"))
    carried = await carry_over.carry_into_managed_agents(
        request,
        store=store,
        slot=SLOT,
        predecessor=predecessor,
        session_id="new-session",
        model_id="model-1",
        agent_name="Daimon",
    )
    continuity = carried.continuity
    if readable:
        assert continuity.state == "replaced", continuity.state
        assert "What is the answer?" in continuity.user_prefix, "transcript missing"
        assert backend.mounted == ["/workspace/previous/notes.txt"], (
            f"file not mounted: {backend.mounted}"
        )
    else:
        assert continuity.state == "replaced_after_loss", continuity.state
        assert "was lost" in continuity.user_prefix, "loss framing missing"
        assert backend.mounted == [], "nothing is mounted from an unreadable session"


class _StreamingFilesBackend(_FilesBackend):
    def __post_init__(self) -> None:
        super().__post_init__()
        self.artifacts.download = self._download

    async def _download(self, *_: object) -> AsyncIterator[bytes]:
        yield b"a"
        yield b"bc"


async def test_claude_to_hosted_carries_files_only_within_the_same_space(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    backend = _StreamingFilesBackend()
    store = MemoryStateStore()
    rows = [_row(RELEASED_AT - timedelta(hours=1), space_binding="north")]
    request = await _request(
        monkeypatch,
        store,
        target="gemini.inline_reuse",
        rows=rows,
        sessions=db_session_factory,
        backend=backend,
        space_binding="north",
    )
    carried = await carry_on_adoption(
        request,
        store=store,
        slot=SLOT,
        model_id="model-1",
        agent_name="Daimon",
        target_artifacts=HeldFiles(),
        files_dir=UPLOADS_DIR,
    )
    assert carried is not None
    assert "What is the answer?" in carried.continuity.user_prefix
    [block] = await workspace_file_blocks("selfhosted.loop", carried.continuity.files)
    assert block["filename"] == "notes.txt"

    changed = await _request(
        monkeypatch,
        store,
        target="gemini.inline_reuse",
        rows=rows,
        sessions=db_session_factory,
        backend=backend,
        space_binding="south",
    )
    crossed = await carry_on_adoption(
        changed,
        store=store,
        slot=SLOT,
        model_id="model-1",
        agent_name="Daimon",
        target_artifacts=HeldFiles(),
        files_dir=UPLOADS_DIR,
    )
    assert crossed is not None and crossed.space_binding == "south"
    assert (crossed.mounts, crossed.continuity.user_prefix, crossed.continuity.files) == (
        (),
        "",
        (),
    )
    state = crossed.continuity.session_state()
    assert state.state == "replaced" and "earlier conversation" in state.lost


async def test_a_move_to_a_selfhosted_agent_brings_the_files_as_file_parts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No upload port exists there: the files are held, named in the framing at the
    workspace's uploads folder, and sent with the first message within the shared caps."""
    store = MemoryStateStore()
    await _released(store, "openai.persistent_workspace")
    request = await _request(
        monkeypatch,
        store,
        target="gemini.inline_reuse",  # only the slot matters; carrying is the host's call
        rows=[],
        backend=_StreamingFilesBackend(),
    )
    carried = await carry_on_adoption(
        request,
        store=store,
        slot=SLOT,
        model_id="model-1",
        agent_name="Daimon",
        target_artifacts=HeldFiles(),
        files_dir=UPLOADS_DIR,
    )
    assert carried is not None
    assert "~/uploads/notes.txt" in carried.continuity.user_prefix
    [block] = await workspace_file_blocks("selfhosted.loop", carried.continuity.files)
    assert block["filename"] == "notes.txt"
    assert base64.b64decode(block["source"]["data"]) == b"abc"
    assert "abc" not in repr(carried.continuity), "file bytes stay out of every repr"


async def test_bound_slot_when_host_prepares_then_carries_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = MemoryStateStore()
    await store.put_binding(
        _old_binding("openai.persistent_workspace", 1, {"session": "s"}), expected_generation=0
    )
    carried = await _move(
        monkeypatch, store, source="", target="gemini.inline_reuse", ma_row_at=None
    )
    assert carried is None, "a live binding is the host's to replace, not carry over"


def test_every_move_path_when_scanned_then_calls_the_core_helper() -> None:
    modules = {inspect.getmodule(prepare) for prepare in HOSTS.values()}
    paths = {Path(inspect.getfile(m)) for m in modules if m is not None}
    paths.add(Path(inspect.getfile(preparation)))  # the Managed Agents bind path
    for path in paths:
        tree = ast.parse(path.read_text())
        called = {
            node.func.id
            for node in ast.walk(tree)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
        }
        helpers = {"carry_on_adoption", "carry_into_managed_agents"}
        assert called & helpers, f"{path.name} does not carry over"
    missing = {profile for profile in HOSTS if not getattr(hosted_backend(profile), "reader", None)}
    assert not missing, f"no session reader for {missing}"


def test_claude_default_target_when_slot_resolved_then_uses_the_thread_channel() -> None:
    """Claude default has no revision; its slot must still be found, or nothing carries."""
    tenant = uuid.uuid4()
    admission = SimpleNamespace(backend_revision=None, origin_channel_id="C1")
    channel = carry_over.carry_over_channel(
        cast(Admission, admission), tenant_id=tenant, platform="slack"
    )
    assert channel == channel_ref(tenant, "slack", "C1"), f"wrong channel: {channel}"
    revision = _revision("openai.persistent_workspace", 1)
    admission = SimpleNamespace(backend_revision=revision, origin_channel_id="C1")
    channel = carry_over.carry_over_channel(
        cast(Admission, admission), tenant_id=tenant, platform="slack"
    )
    assert channel == revision.channel, "a revision's own channel wins"


async def test_claude_default_target_when_files_carried_then_mounts_them_on_the_new_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A move back to Claude mounts the carried files on the session just created."""
    store = MemoryStateStore()
    await _released(store, "openai.persistent_workspace")
    mount = ResourceBinding(
        id="m1",
        kind="artifact",
        target_path="carried/a.txt",
        resource=ResourceRef(id="file-1", kind="file", provider="anthropic", account_scope_id="s"),
    )
    added: list[tuple[str, frozenset[tuple[str, str]]]] = []

    async def carried(*_: object, **kwargs: object) -> CarriedOver:
        assert kwargs["target_artifacts"] is not None, "Claude target must take files"
        return CarriedOver(continuity=cast(ContinuityOutcome, None), mounts=(mount,))

    class _Admin:
        def __init__(self, resources: frozenset[tuple[str, str]]) -> None:
            self.resources = resources

        async def add_file(self, scope: object, session: object, binding: object, **_: object):
            added.append((cast(ResourceBinding, binding).id, self.resources))

    def ma_backend(*_: object, resources: frozenset[tuple[str, str]], **__: object) -> object:
        return SimpleNamespace(artifacts=object(), session_admin=_Admin(resources))

    monkeypatch.setattr(carry_over, "carry_over", carried)
    monkeypatch.setattr(carry_over, "managed_agents", ma_backend)
    monkeypatch.setattr(carry_over, "resource_ref", lambda *_, **__: None)
    request = SimpleNamespace(deps=SimpleNamespace(anthropic=object()), scope=SCOPE)
    result = await carry_over.carry_into_managed_agents(
        cast(ProviderPreparationRequest, request),
        store=store,
        slot=SLOT,
        predecessor=_old_binding("openai.persistent_workspace", 1, {"session": "s"}),
        session_id="new-session",
        model_id="m",
        agent_name="Daimon",
    )
    assert result.mounts == (mount,), f"mounts lost: {result}"
    assert added == [("m1", frozenset({("session", "new-session"), ("file", "file-1")}))], added


async def test_replacement_when_host_cannot_read_old_session_then_uses_its_provider_reader(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An old session of another provider or account is read by its own reader, so its
    conversation carries and it can be archived; a readable one is used as is."""
    old = _old_binding(
        "gemini.inline_reuse",
        1,
        {"session": "old-session", "answers": "agt", "credential_hold": NO_HOLD},
    )
    read = OldSession(binding=old, ref=_ref(old), backend=_Backend())  # pyright: ignore[reportArgumentType]
    calls: list[str] = []

    async def reader(request: object, store: object, binding: ProviderBinding) -> OldSession:
        calls.append(binding.id)
        return read

    monkeypatch.setattr(carry_over, "_old_session", reader)
    request = cast(
        ProviderPreparationRequest,
        SimpleNamespace(
            tenant_id=uuid.UUID(int=1),
            deps=SimpleNamespace(sessionmaker=None),
            admission=SimpleNamespace(
                agent=SimpleNamespace(id="agt"), shared_owner=None, hold=None
            ),
            space_binding=None,
            continuity=ContinuityDecision("space", True),
        ),
    )
    store = MemoryStateStore()
    assert await carry_over.replaced_session(request, store, old, None) is read, "not read"
    own = OldSession(binding=old, ref=None, backend=None)
    assert await carry_over.replaced_session(request, store, old, own) is own, "own replaced"
    assert calls == ["binding-1"], calls


def test_every_host_replacement_when_scanned_then_falls_back_to_the_provider_reader() -> None:
    """A host that replaces a binding reads an old session it cannot read through its own reader."""
    modules = {inspect.getmodule(prepare) for prepare in HOSTS.values()}
    sources = {Path(inspect.getfile(m)).read_text() for m in modules if m is not None}
    sources.add(Path(inspect.getfile(gemini_prepare)).read_text())
    for source in sources:
        called = {
            node.func.id
            for node in ast.walk(ast.parse(source))
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
        }
        if "replace_binding" in called:
            assert "replaced_session" in called, "a replacement skips the provider reader"
