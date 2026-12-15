"""Tests for chat context-fragment placement at the turn attention tail."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import uuid
from collections.abc import AsyncIterator
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
from anthropic.types.beta.sessions.beta_managed_agents_image_block_param import (
    BetaManagedAgentsImageBlockParam,
)
from daimon.core.context_prompt import (
    ContextFragment,
    TurnContext,
    context_prompt,
    encode_fragments,
)
from daimon.core.turn import run as run_module
from daimon.core.turn.run import (
    _frame_user_message,  # pyright: ignore[reportPrivateUsage]
    run_prepared_turn_impl,
)
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.turn_fakes import RecordingLifecycle
from mux.state.memory import MemoryStateStore

from .test_run_prepared_turn import (
    _admission,  # pyright: ignore[reportPrivateUsage]
    _deps,  # pyright: ignore[reportPrivateUsage]
    _prepared_turn,  # pyright: ignore[reportPrivateUsage]
    _router,  # pyright: ignore[reportPrivateUsage]
)

_TENANT_ID = uuid.UUID("11111111-1111-1111-1111-111111111111")
_ACCOUNT_ID = uuid.UUID("22222222-2222-2222-2222-222222222222")


def _sent_text(batch: list[dict[str, Any]]) -> str:
    return "".join(block["text"] for block in batch[0]["content"] if block["type"] == "text")


def _noop_deps(router: Any) -> Any:
    return dataclasses.replace(
        _deps(sessionmaker=MagicMock(), router=router),
        state_store=MemoryStateStore(),
    )


def _stub_db_boundaries(monkeypatch: pytest.MonkeyPatch) -> None:
    @contextlib.asynccontextmanager
    async def _noop_fence(_sessionmaker: object, _session_id: str) -> AsyncIterator[None]:
        yield

    def _noop_before_send(*_args: object, **_kwargs: object) -> Any:
        async def _ok() -> None:
            return None

        return _ok

    async def _empty_memory(*_args: object, **_kwargs: object) -> Any:
        return MagicMock(prefix="", rendered="")

    async def _noop_record_memory(*_args: object, **_kwargs: object) -> None:
        return None

    async def _no_pending(*_args: object, **_kwargs: object) -> None:
        return None

    monkeypatch.setattr(run_module, "session_mutation_fence", _noop_fence)
    monkeypatch.setattr(run_module, "decide_before_send", _noop_before_send)
    monkeypatch.setattr(run_module, "_repo_memory_state", _empty_memory)
    monkeypatch.setattr(run_module, "_record_memory_state", _noop_record_memory)
    monkeypatch.setattr(run_module, "get_pending_carry_over", _no_pending)


@pytest.mark.parametrize("origin", ["routine", "handoff", "relay", "helper"])
def test_frame_user_message_keeps_non_chat_origins_prepended(origin: TurnContext) -> None:
    """Every non-chat origin keeps its turn_context block ahead of the user query."""
    ctx = context_prompt(origin)
    query = "<user_query>Run the daily check.</user_query>"
    framed = _frame_user_message(prefix="<plans/>", message=query, context=ctx, origin=origin)
    marker = f'<turn_context origin="{origin}">'
    assert marker in framed
    assert framed.index(marker) < framed.index("<plans/>") < framed.index(query)


def test_frame_user_message_places_chat_fragment_at_tail_for_normal_and_reseed() -> None:
    """Chat reply contracts append after the user query (both fresh and reseeded turns)."""
    system = encode_fragments(
        "Base instructions.",
        {"chat": ContextFragment(text="<reply_contract>Stay direct.</reply_contract>")},
    )
    ctx = context_prompt("chat", system=system)
    reseed = "<thread_history>earlier</thread_history>\n<user_query>Status?</user_query>"
    framed = _frame_user_message(prefix="<loss_note/>", message=reseed, context=ctx, origin="chat")
    assert framed.index("<loss_note/>") < framed.index(reseed)
    assert framed.index(reseed) < framed.index('<turn_context origin="chat">')
    assert framed.endswith("</turn_context>")


async def test_chat_context_fragment_appended_after_user_query(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Chat reply contracts sit at the attention tail after <user_query>."""
    _stub_db_boundaries(monkeypatch)
    system = encode_fragments(
        "Base instructions.",
        {"chat": ContextFragment(text="<reply_contract>Keep replies direct.</reply_contract>")},
    )
    sent: list[tuple[str, list[dict[str, object]]]] = []
    router = _router(session_bodies=[], dead_session_ids=set(), sent_batches=sent)
    deps = _noop_deps(router)
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(
            account_id=_ACCOUNT_ID,
            agent=ma_agent(id="ag_1", tenant_id=_TENANT_ID, system=system),
            env=ma_environment(id="env_1", tenant_id=_TENANT_ID),
        ),
        tenant_id=_TENANT_ID,
        external_user_id="user-1",
        ma_session_id="sess_1",
        mapping_id=None,
        session_account_id=_ACCOUNT_ID,
    )

    query = "<user_query>Did the upload job finish?</user_query>"
    await run_prepared_turn_impl(
        deps,
        prepared,
        tenant_id=_TENANT_ID,
        platform="discord",
        thread_id="thread-chat-tail",
        external_user_id="user-1",
        user_message=query,
        lifecycle=RecordingLifecycle(),
        recovery_lifecycle=lambda _c: RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=lambda: asyncio.sleep(0, result=query),
        origin="chat",
    )

    _, batch = sent[0]
    text = _sent_text(batch)
    assert query in text
    assert '<turn_context origin="chat">' in text
    assert "<reply_contract>Keep replies direct.</reply_contract>" in text
    assert text.index(query) < text.index('<turn_context origin="chat">')
    assert text.rstrip().endswith("</turn_context>")


async def test_chat_context_fragment_tail_preserves_image_blocks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Multimodal turns keep image blocks intact before the text block with tail contract."""
    _stub_db_boundaries(monkeypatch)
    system = encode_fragments(
        "Base instructions.",
        {"chat": ContextFragment(text="<reply_contract>Lead with the answer.</reply_contract>")},
    )
    image_block: BetaManagedAgentsImageBlockParam = {
        "type": "image",
        "source": {
            "type": "base64",
            "media_type": "image/png",
            "data": "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
        },
    }
    sent: list[tuple[str, list[dict[str, object]]]] = []
    router = _router(session_bodies=[], dead_session_ids=set(), sent_batches=sent)
    deps = _noop_deps(router)
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(
            account_id=_ACCOUNT_ID,
            agent=ma_agent(id="ag_1", tenant_id=_TENANT_ID, system=system),
            env=ma_environment(id="env_1", tenant_id=_TENANT_ID),
        ),
        tenant_id=_TENANT_ID,
        external_user_id="user-1",
        ma_session_id="sess_1",
        mapping_id=None,
        session_account_id=_ACCOUNT_ID,
    )

    query = "<user_query>What does this chart show?</user_query>"
    await run_prepared_turn_impl(
        deps,
        prepared,
        tenant_id=_TENANT_ID,
        platform="discord",
        thread_id="thread-chat-img",
        external_user_id="user-1",
        user_message=query,
        image_blocks=[image_block],
        lifecycle=RecordingLifecycle(),
        recovery_lifecycle=lambda _c: RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=lambda: asyncio.sleep(0, result=query),
        origin="chat",
    )

    _, batch = sent[0]
    blocks = cast(list[dict[str, Any]], batch[0]["content"])
    assert len(blocks) == 2
    assert blocks[0] == image_block
    assert blocks[1]["type"] == "text"
    text = str(blocks[1]["text"])
    assert text.index(query) < text.index('<turn_context origin="chat">')
    assert "<reply_contract>Lead with the answer.</reply_contract>" in text


@pytest.mark.parametrize("origin", ["handoff", "relay"])
async def test_non_chat_origin_fragment_stays_prepended(
    origin: TurnContext,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Non-chat framing fragments stay prepended ahead of the user message."""
    _stub_db_boundaries(monkeypatch)
    sent: list[tuple[str, list[dict[str, object]]]] = []
    router = _router(session_bodies=[], dead_session_ids=set(), sent_batches=sent)
    deps = _noop_deps(router)
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(
            account_id=_ACCOUNT_ID,
            agent=ma_agent(id="ag_1", tenant_id=_TENANT_ID),
            env=ma_environment(id="env_1", tenant_id=_TENANT_ID),
        ),
        tenant_id=_TENANT_ID,
        external_user_id="user-1",
        ma_session_id="sess_1",
        mapping_id=None,
        session_account_id=_ACCOUNT_ID,
    )

    query = "<user_query>Continue the review.</user_query>"
    await run_prepared_turn_impl(
        deps,
        prepared,
        tenant_id=_TENANT_ID,
        platform="discord",
        thread_id=f"thread-{origin}",
        external_user_id="user-1",
        user_message=query,
        lifecycle=RecordingLifecycle(),
        recovery_lifecycle=lambda _c: RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=lambda: asyncio.sleep(0, result=query),
        origin=origin,
    )

    _, batch = sent[0]
    text = _sent_text(batch)
    marker = f'<turn_context origin="{origin}">'
    assert marker in text
    assert text.index(marker) < text.index(query)


async def test_chat_fragment_disabled_leaves_message_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When no chat fragment is configured, the sent user message is unchanged."""
    _stub_db_boundaries(monkeypatch)
    sent: list[tuple[str, list[dict[str, object]]]] = []
    router = _router(session_bodies=[], dead_session_ids=set(), sent_batches=sent)
    deps = _noop_deps(router)
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(
            account_id=_ACCOUNT_ID,
            agent=ma_agent(id="ag_1", tenant_id=_TENANT_ID, system="Base instructions."),
            env=ma_environment(id="env_1", tenant_id=_TENANT_ID),
        ),
        tenant_id=_TENANT_ID,
        external_user_id="user-1",
        ma_session_id="sess_1",
        mapping_id=None,
        session_account_id=_ACCOUNT_ID,
    )

    query = "<user_query>Hello</user_query>"
    await run_prepared_turn_impl(
        deps,
        prepared,
        tenant_id=_TENANT_ID,
        platform="discord",
        thread_id="thread-chat-plain",
        external_user_id="user-1",
        user_message=query,
        lifecycle=RecordingLifecycle(),
        recovery_lifecycle=lambda _c: RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=lambda: asyncio.sleep(0, result=query),
        origin="chat",
    )

    _, batch = sent[0]
    assert _sent_text(batch) == query


async def test_dead_session_recovery_reseed_places_chat_fragment_at_tail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the original session is dead, the recovered reseed send puts chat framing at the tail."""
    _stub_db_boundaries(monkeypatch)
    sent: list[tuple[str, list[dict[str, object]]]] = []
    router = _router(session_bodies=[], dead_session_ids={"sess_dead"}, sent_batches=sent)
    deps = _noop_deps(router)
    contract = "<reply_contract>\nLead with the answer.\n</reply_contract>"
    system = encode_fragments(
        "Base instructions.",
        {"chat": ContextFragment(text=contract, mode="extend")},
    )
    agent = ma_agent(id="ag_1", tenant_id=_TENANT_ID, system=system)
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(
            account_id=_ACCOUNT_ID,
            agent=agent,
            env=ma_environment(id="env_1", tenant_id=_TENANT_ID),
        ),
        tenant_id=_TENANT_ID,
        external_user_id="user-1",
        ma_session_id="sess_dead",
        mapping_id=uuid.uuid4(),
        session_account_id=_ACCOUNT_ID,
    )

    async def _fake_replace(*_args: object, **_kwargs: object) -> Any:
        return run_module._Replacement(  # pyright: ignore[reportPrivateUsage]
            ma_session_id="sess_recovered",
            mapping_id=uuid.uuid4(),
            model_id=agent.model.id,
            transfer_kind="history",
            previous_session=None,
            adopted=False,
        )

    monkeypatch.setattr(run_module, "_replace_dead_session", _fake_replace)

    from daimon.core.turn import binding as binding_module

    real_prepared_persistence = binding_module.prepared_persistence

    async def _memory_persistence(*args: Any, **kwargs: Any) -> Any:
        kwargs["mapping_id"] = None
        return await real_prepared_persistence(*args, **kwargs)

    monkeypatch.setattr(run_module, "prepared_persistence", _memory_persistence)

    reseeded_query = "<thread_history>earlier</thread_history>\n<user_query>Status?</user_query>"

    async def _reseed() -> str:
        return reseeded_query

    outcome = await run_prepared_turn_impl(
        deps,
        prepared,
        tenant_id=_TENANT_ID,
        platform="discord",
        thread_id="thread-chat-recover",
        external_user_id="user-1",
        user_message="<user_query>Status?</user_query>",
        lifecycle=RecordingLifecycle(),
        recovery_lifecycle=lambda _c: RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=_reseed,
        origin="chat",
    )

    assert outcome.recovered is True
    assert outcome.state.error is None
    recovered_sends = [batch for sid, batch in sent if sid == "sess_recovered"]
    assert len(recovered_sends) == 1
    text = _sent_text(recovered_sends[0])
    assert reseeded_query in text
    assert '<turn_context origin="chat">' in text
    assert contract in text
    assert text.index(reseeded_query) < text.index('<turn_context origin="chat">')
    assert text.rstrip().endswith("</turn_context>")
