"""Replay the tool-rule approval card races against the live rule store."""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import UTC, datetime, timedelta
from typing import Literal

import pytest
from daimon.core._models import AgentToolRuleHistoryRecord, Tenant
from daimon.core.authz import Subject
from daimon.core.confirmation import ConfirmationPrompt, ToolRuleCardReference
from daimon.core.posted_controls.confirmation import (
    ConfirmationHow,
    build_confirmation_blocks,
    build_confirmation_card,
    confirmation_custom_id,
    parse_always_custom_id,
    parse_confirmation_custom_id,
)
from daimon.core.posted_controls.lifecycle import PostedConfirmations
from daimon.core.posted_controls.tool_rule_confirmation import (
    SAVE_FAILED_MESSAGE,
    allowed_rule_scope,
    save_always_allow,
    snapshot_tool_rule,
)
from daimon.core.stores import agent_tool_rules as store
from daimon.testing.db import build_test_engine
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql.asyncpg import AsyncAdapt_asyncpg_connection
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def _admin(clicker: str, db: AsyncSession | None) -> Subject:
    assert db is not None
    return Subject(is_admin=True, platform_user_id=clicker)


def _prompt(tenant_id: uuid.UUID, *, channel: str | None = "home") -> ConfirmationPrompt:
    return ConfirmationPrompt(
        title="Append note?",
        requester_platform_user_id="requester",
        expires_at=datetime.now(UTC) + timedelta(minutes=10),
        tool_rules_enabled=True,
        tool_rule=ToolRuleCardReference(
            tenant_id=tenant_id,
            agent_id="ma-1",
            agent_name="Helper",
            tool_key="remote/append_note",
            server_url="https://example.test/mcp",
            channel_id=channel,
        ),
    )


def test_save_failure_notice_copy() -> None:
    assert SAVE_FAILED_MESSAGE == (
        "Approved this time only.\nAlways allow wasn't saved. Try again on the next card."
    )


def test_flag_off_card_stays_legacy_and_flag_on_card_names_the_actor() -> None:
    prompt = _prompt(uuid.uuid4())
    legacy = prompt.model_copy(update={"tool_rule": None, "tool_rules_enabled": False})
    card = build_confirmation_card(legacy, state="pending", token="tok_abcdefgh")
    assert card.model_dump_json() == (
        '{"state":"pending","headline":"Append note?","detail_lines":[],"consequence":null,'
        '"body":null,"footer":"Only {requester} can approve or deny\\nExpires {expires}",'
        '"token":"tok_abcdefgh"}'
    )
    assert "allow_always" not in card.model_dump()
    assert [
        b["action_id"]
        for block in build_confirmation_blocks(card, prompt=legacy)
        if block["type"] == "actions"
        for b in block["elements"]
    ] == [
        "dcf:tok_abcdefgh:approve",
        "dcf:tok_abcdefgh:deny",
        "dcf:tok_abcdefgh:details",
    ]
    assert build_confirmation_card(legacy, state="approved").footer == "by {requester}"
    enabled = build_confirmation_card(
        prompt, state="pending", token="tok_abcdefgh", allow_always=True
    )
    assert [
        b["text"]["text"]
        for block in build_confirmation_blocks(enabled, prompt=prompt)
        if block["type"] == "actions"
        for b in block["elements"]
    ] == ["Approve", "Deny", "Always allow", "Details"]
    always = confirmation_custom_id("tok_abcdefgh", "always")
    assert parse_always_custom_id(always) == "tok_abcdefgh"
    assert parse_confirmation_custom_id(always) is None
    footers: tuple[tuple[ConfirmationHow, str], ...] = (
        ("once", "Approved once by <@admin>"),
        ("always", "Always allowed by <@admin>"),
        ("channel", "Always allowed in this channel by <@admin>"),
    )
    for how, expected in footers:
        settled = build_confirmation_card(
            prompt, state="approved", answered_by_platform_user_id="admin", how=how
        )
        assert (
            build_confirmation_blocks(settled, prompt=prompt)[-1]["elements"][0]["text"] == expected
        )
    denied = build_confirmation_card(
        prompt, state="denied", answered_by_platform_user_id="admin", how="once"
    )
    assert build_confirmation_blocks(denied, prompt=prompt)[-1]["elements"][0]["text"] == (
        "Denied by <@admin>"
    )


async def _blocked(task, event):
    barrier = asyncio.create_task(event.wait())
    try:
        async with asyncio.timeout(3):
            await asyncio.wait((task, barrier), return_when=asyncio.FIRST_COMPLETED)
        if task.done():
            result = task.result()
            raise AssertionError(f"operation ended before its obstruction: {result!r}")
        assert event.is_set()
    finally:
        barrier.cancel()
        await asyncio.gather(barrier, return_exceptions=True)


@pytest.mark.parametrize("loser", ["deny", "expiry"])
async def test_save_if_lost_admin_check_returns_after_settlement(loser: str) -> None:
    """ToolRulesSaveIfLost: the role lookup awaits while the card settles."""
    prompt = _prompt(uuid.uuid4())
    controls: PostedConfirmations[object] = PostedConfirmations()  # type: ignore[type-var]
    token, future = controls.pending.open()
    controls.cards[token] = type("Card", (), {"prompt": prompt})()
    started = asyncio.Event()
    release = asyncio.Event()
    saved = False

    async def click() -> str | None:
        nonlocal saved
        started.set()
        await release.wait()
        refusal = controls.claim_admin(token)
        if refusal is None:
            saved = True
        return refusal

    task = asyncio.create_task(click())
    try:
        await _blocked(task, started)
        if loser == "deny":
            assert controls.claim(token, "requester", "denied") is None
            assert future.result() == "denied"
        else:
            controls.cards[token] = type(
                "Card", (), {"prompt": prompt.model_copy(update={"expires_at": datetime.now(UTC)})}
            )()
        release.set()
        assert await task == (
            "This request was already answered." if loser == "deny" else "This request expired."
        )
    finally:
        release.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        if not future.done():
            future.cancel()
    assert not saved


async def test_approved_click_without_save_has_no_rule_to_replay(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A restart after settlement does not synthesize a rule write."""
    tenant = Tenant(platform="discord", external_id=str(uuid.uuid4()))
    db_session.add(tenant)
    await db_session.flush()
    await db_session.commit()
    prompt = _prompt(tenant.id)
    controls: PostedConfirmations[object] = PostedConfirmations()  # type: ignore[type-var]
    token, future = controls.pending.open()
    controls.cards[token] = type("Card", (), {"prompt": prompt})()
    assert controls.claim_admin(token) is None
    assert future.result() == "approved"
    restarted: PostedConfirmations[object] = PostedConfirmations()  # type: ignore[type-var]
    assert restarted.claim_admin(token) == "This request was already answered."
    async with db_session_factory() as session:
        assert (
            await store.get_rule(
                session, tenant_id=tenant.id, agent_id="ma-1", tool_key="remote/append_note"
            )
            is None
        )


@pytest.mark.parametrize("lost", [False, True], ids=["delayed", "lost"])
async def test_committed_save_waits_for_ack_before_reporting_saved(
    lost: bool,
    monkeypatch: pytest.MonkeyPatch,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    db_schema: str,
) -> None:
    tenant = Tenant(platform="discord", external_id=str(uuid.uuid4()))
    db_session.add(tenant)
    await db_session.commit()
    prompt = await snapshot_tool_rule(_prompt(tenant.id), db_session_factory)
    assert prompt.tool_rule is not None
    real_commit = AsyncAdapt_asyncpg_connection._commit_and_discard
    committed = asyncio.Event()
    release = asyncio.Event()

    async def delayed_ack(connection: AsyncAdapt_asyncpg_connection) -> None:
        await real_commit(connection)
        committed.set()
        await release.wait()
        if lost:
            raise OSError("commit acknowledgement lost")

    monkeypatch.setattr(AsyncAdapt_asyncpg_connection, "_commit_and_discard", delayed_ack)
    independent_engine = build_test_engine(os.environ["DAIMON_DATABASE__TEST_URL"], db_schema)
    save = asyncio.create_task(
        save_always_allow(
            db_session_factory,
            reference=prompt.tool_rule,
            scope="agent",
            subject=Subject(is_admin=True, platform_user_id="admin"),
            clicker="admin",
            reload_subject=_admin,
        )
    )
    try:
        await _blocked(save, committed)
        assert not save.done(), "the commit landed but its acknowledgement is delayed"
        async with async_sessionmaker(independent_engine)() as session:
            row = await store.get_rule(
                session, tenant_id=tenant.id, agent_id="ma-1", tool_key="remote/append_note"
            )
            count = await session.scalar(
                select(func.count())
                .select_from(AgentToolRuleHistoryRecord)
                .where(AgentToolRuleHistoryRecord.tenant_id == tenant.id)
            )
            assert row is not None and row.rule == "allow" and count == 1
        release.set()
        async with asyncio.timeout(3):
            assert await asyncio.shield(save) == ("failed" if lost else "saved")
    finally:
        release.set()
        try:
            await asyncio.gather(save, return_exceptions=True)
        finally:
            await independent_engine.dispose()


def test_any_clicker_cannot_claim_a_rule_scope() -> None:
    reference = _prompt(uuid.uuid4()).tool_rule
    assert reference is not None
    assert allowed_rule_scope(reference, Subject(platform_user_id="requester")) is None
    assert allowed_rule_scope(reference, Subject(platform_user_id="other")) is None
    assert (
        allowed_rule_scope(
            reference,
            Subject(platform_user_id="member"),
        )
        is None
    )
    assert (
        allowed_rule_scope(reference, Subject(platform_user_id="admin", is_admin=True)) == "agent"
    )


@pytest.mark.parametrize("intervening_rule", [None, "ask"])
async def test_blind_upsert_and_scoped_saves(
    intervening_rule: Literal["ask"] | None,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """ToolRulesBlindUpsert: a clear or set after posting makes the click's CAS stale."""
    tenant = Tenant(platform="discord", external_id=str(uuid.uuid4()))
    db_session.add(tenant)
    await db_session.flush()
    await db_session.commit()
    prompt = await snapshot_tool_rule(_prompt(tenant.id), db_session_factory)
    reference = prompt.tool_rule
    assert reference is not None
    assert reference.agent_revision == reference.channel_revision == 0
    admin = Subject(is_admin=True, platform_user_id="admin")
    async with db_session_factory() as session:
        await store.set_rule(
            session,
            tenant_id=tenant.id,
            agent_id="ma-1",
            agent_name="Helper",
            tool_key="remote/append_note",
            server_url=reference.server_url,
            rule=intervening_rule,
            set_by="other-admin",
            actor=admin,
        )
        await session.commit()
    assert (
        await save_always_allow(
            db_session_factory,
            reference=reference,
            scope="agent",
            subject=admin,
            clicker="admin",
            reload_subject=_admin,
        )
        == "stale"
    )
    async with db_session_factory() as session:
        row = await store.get_rule(
            session, tenant_id=tenant.id, agent_id="ma-1", tool_key="remote/append_note"
        )
        assert row is not None and row.rule == intervening_rule and row.revision == 1
    assert (
        await save_always_allow(
            db_session_factory,
            reference=reference,
            scope="channel",
            subject=admin,
            clicker="admin",
            reload_subject=_admin,
        )
        == "saved"
    )
    async with db_session_factory() as session:
        scoped = await store.get_rule(
            session,
            tenant_id=tenant.id,
            agent_id="ma-1",
            tool_key="remote/append_note",
            channel_id="home",
        )
        assert scoped is not None and scoped.rule == "allow" and scoped.scope == "chat"
        assert scoped.set_by == "admin"
    fresh = await snapshot_tool_rule(_prompt(tenant.id), db_session_factory)
    assert fresh.tool_rule is not None
    assert (
        await save_always_allow(
            db_session_factory,
            reference=fresh.tool_rule,
            scope="agent",
            subject=admin,
            clicker="admin",
            reload_subject=_admin,
        )
        == "saved"
    )
    async with db_session_factory() as session:
        global_rule = await store.get_rule(
            session, tenant_id=tenant.id, agent_id="ma-1", tool_key="remote/append_note"
        )
        assert global_rule is not None and global_rule.rule == "allow"
        assert global_rule.set_by == "admin" and global_rule.revision == 2


async def test_rule_save_drain_observes_owned_tasks(monkeypatch) -> None:
    from daimon.core.posted_controls import tool_rule_confirmation as rules

    entered, release = asyncio.Event(), asyncio.Event()

    async def write() -> rules.SaveResult:
        entered.set()
        await release.wait()
        return "saved"

    other_entered, other_release = asyncio.Event(), asyncio.Event()

    async def second_write() -> rules.SaveResult:
        other_entered.set()
        await other_release.wait()
        return "stale"

    task = rules.start_rule_save(write())
    other = rules.start_rule_save(second_write())
    try:
        await _blocked(task, entered)
        await _blocked(other, other_entered)
        assert await rules.drain_rule_saves(0) == 2
        assert not task.cancelled() and not other.cancelled()
        assert {task, other} <= rules._RULE_SAVES
        from types import SimpleNamespace

        loop = asyncio.get_running_loop()
        clock = [100.0]
        budgets = []
        warnings = []
        original_wait = asyncio.wait

        async def controlled_wait(pending, *, timeout):
            budgets.append(timeout)
            if len(budgets) == 1:
                assert pending == {task, other}
                other_release.set()
                await original_wait({other})
                assert other.result() == "stale"
                assert not task.done()
                clock[0] += 2.0
                return {other}, {task}
            assert pending == {task}
            if len(budgets) == 2:
                clock[0] += 3.0
                return set(), pending
            assert len(budgets) == 3
            release.set()
            return await original_wait(pending)

        def warning(event, **fields):
            warnings.append((event, fields))

        with monkeypatch.context() as patch:
            patch.setattr(loop, "time", lambda: clock[0])
            patch.setattr(
                rules,
                "asyncio",
                SimpleNamespace(get_running_loop=lambda: loop, wait=controlled_wait),
            )
            patch.setattr(rules, "_log", SimpleNamespace(warning=warning))
            await rules.shutdown_rule_saves(5.0)
            assert budgets == [5.0, 3.0]
            assert warnings == [
                (
                    "tool_confirmation.shutdown_rule_saves_pending",
                    {"remaining": 1, "budget_s": 5.0},
                )
            ]
            assert not task.done()
            await rules.shutdown_rule_saves(5.0)
            assert budgets == [5.0, 3.0, 5.0]
            assert task.done() and task.result() == "saved"
            assert len(warnings) == 1
        callbacks_finished = asyncio.Event()
        task.add_done_callback(lambda _: callbacks_finished.set())
        release.set()
        assert await asyncio.shield(task) == "saved"
        await callbacks_finished.wait()
        assert await rules.drain_rule_saves(0) == 0
        assert task not in rules._RULE_SAVES
    finally:
        release.set()
        other_release.set()
        await asyncio.gather(task, other, return_exceptions=True)


@pytest.mark.parametrize("remaining", [0, 1])
async def test_database_fixture_drains_rule_saves_before_reuse(monkeypatch, remaining):
    from daimon.core.posted_controls import tool_rule_confirmation as rules
    from daimon.testing import db

    calls = []

    async def drain(budget):
        calls.append(budget)
        return remaining

    monkeypatch.setattr(rules, "drain_rule_saves", drain, raising=False)
    if remaining:
        with pytest.raises(RuntimeError, match="1 rule saves still own the test database"):
            await db._drain_background_tasks()
    else:
        await db._drain_background_tasks()
    assert calls == [0.1]
