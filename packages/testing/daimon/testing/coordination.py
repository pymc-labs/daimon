"""Wait for a live background operation to reach a named boundary."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Coroutine
from contextlib import AbstractAsyncContextManager, nullcontext
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.core.authz import Subject
from daimon.core.confirmation import ApprovedConfirmation, ConfirmationPrompt, ToolRuleCardReference
from daimon.core.posted_controls import tool_rule_confirmation as rules
from daimon.core.posted_controls.confirmation import ConfirmationCard
from daimon.core.posted_controls.lifecycle import drain_card_edits
from daimon.core.stores import agent_tool_rules
from daimon.core.stores.daimon_admins import change_grant
from daimon.core.stores.domain import ChatPlatform
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def wait_parked(
    reached: asyncio.Event,
    owner: asyncio.Task[None],
    boundary: str,
) -> None:
    """Require the boundary while its owner is alive. Never cancel the owner."""

    async def signal() -> None:
        await reached.wait()

    waiter = asyncio.create_task(signal())
    try:
        await asyncio.wait((owner, waiter), return_when=asyncio.FIRST_COMPLETED)
        if owner.done():
            if owner.cancelled():
                raise AssertionError(f"{boundary}: owner was cancelled")
            owner.result()
            raise AssertionError(f"{boundary}: owner ended before interruption")
        await waiter
        if not reached.is_set():
            raise AssertionError(f"{boundary}: signal was withdrawn")
    finally:
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)


RETIREMENT_CASES = ("complete", "cancel", "construction-failure")
LIVE_SAVE_CASES = ("cancel-live", "stale", "revoked")
MEMBERSHIP_CASES = ("departed", "lookup-failed")
REFUSED_SAVE_CASES = ("revoked", *MEMBERSHIP_CASES)
APPROVAL_CASES = (*RETIREMENT_CASES, *LIVE_SAVE_CASES, "native")
MEMBERSHIP_APPROVAL_CASES = (*APPROVAL_CASES, *MEMBERSHIP_CASES)
SHUTDOWN_CASES = ("normal", "close", "both")


async def intervening_rule(
    factory: async_sessionmaker[AsyncSession], reference: ToolRuleCardReference
) -> None:
    """Another administrator changes exactly the key the posted card captured."""
    async with factory.begin() as session:
        await agent_tool_rules.set_rule(
            session,
            tenant_id=reference.tenant_id,
            agent_id=reference.agent_id,
            agent_name=reference.agent_name,
            tool_key=reference.tool_key,
            server_url=reference.server_url,
            rule="ask",
            set_by="other-admin",
            actor=Subject(is_admin=True, platform_user_id="other-admin"),
        )


async def assert_saved_rule(
    factory: async_sessionmaker[AsyncSession],
    reference: ToolRuleCardReference,
    clicker: str,
    mode: str,
) -> None:
    async with factory() as session:
        row = await agent_tool_rules.get_rule(
            session,
            tenant_id=reference.tenant_id,
            agent_id=reference.agent_id,
            tool_key=reference.tool_key,
        )
    if mode in {"removed", "failure", *REFUSED_SAVE_CASES}:
        from daimon.core._models import AgentToolRuleHistoryRecord
        from sqlalchemy import func, select

        assert row is None
        async with factory() as session:
            assert not await agent_tool_rules.list_stored_rules(
                session, tenant_id=reference.tenant_id
            )
            history = await session.scalar(
                select(func.count())
                .select_from(AgentToolRuleHistoryRecord)
                .where(AgentToolRuleHistoryRecord.tenant_id == reference.tenant_id)
            )
        assert history == 0
        return
    assert row is not None
    expected = ("ask", "other-admin") if mode == "stale" else ("allow", clicker)
    assert (row.rule, row.set_by) == expected
    assert (row.revision, row.scope, row.channel_id) == (1, "chat", None)


class ApprovalRace:
    """One obstruction and one set of outcomes for the three chat card paths."""

    def __init__(
        self,
        factory: async_sessionmaker[AsyncSession],
        mode: str,
        clicker: str,
    ) -> None:
        self.factory = factory
        self.mode = mode
        self.clicker = clicker
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.platform: ChatPlatform
        self.tasks: list[asyncio.Task[rules.SaveResult]] = []
        self.registrations: list[int] = []
        self.writes = 0

    async def prompt(
        self,
        original: ConfirmationPrompt,
        *,
        platform: ChatPlatform,
        workspace_id: str,
    ) -> ConfirmationPrompt:
        from daimon.testing.factories import make_tenant

        self.platform = platform
        async with self.factory.begin() as session:
            tenant = await make_tenant(session, platform=platform, workspace_id=workspace_id)
        reference = ToolRuleCardReference(
            tenant_id=tenant.id,
            agent_id="ma-1",
            agent_name="Helper",
            tool_key="issues/create_issue",
            server_url="https://example.test/mcp",
        )
        if self.mode != "native":
            await self.change_grant(reference)
        prompt = original.model_copy(update={"tool_rules_enabled": True, "tool_rule": reference})
        return await rules.snapshot_tool_rule(prompt, self.factory)

    async def change_grant(self, reference: ToolRuleCardReference, *, revoke: bool = False) -> None:
        async with self.factory.begin() as session:
            await change_grant(
                session,
                tenant_id=reference.tenant_id,
                platform=self.platform,
                subject_kind="user",
                subject_id=self.clicker,
                actor_user_id="owner",
                is_platform_admin=True,
                revoke=revoke,
            )

    async def arm(
        self,
        monkeypatch: pytest.MonkeyPatch,
        module: ModuleType,
        prompt: ConfirmationPrompt,
    ) -> None:
        reference = prompt.tool_rule
        assert reference is not None
        assert reference.agent_revision == 0
        if self.mode == "stale":
            await intervening_rule(self.factory, reference)

        build: Callable[..., ConfirmationCard] = vars(module)["build_confirmation_card"]

        def register(
            operation: Coroutine[Any, Any, rules.SaveResult],
        ) -> asyncio.Task[rules.SaveResult]:
            task = rules.start_rule_save(operation)
            self.tasks.append(task)
            return task

        def observe(*args: object, **kwargs: object) -> ConfirmationCard:
            if kwargs.get("state") == "approved":
                self.registrations.append(len(self.tasks))
                if self.mode == "construction-failure" and len(self.registrations) == 1:
                    raise RuntimeError("answer edit construction failed")
            return build(*args, **kwargs)

        def pause_write[**P, R](write: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
            async def paused(*args: P.args, **kwargs: P.kwargs) -> R:
                self.writes += 1
                self.entered.set()
                await self.release.wait()
                return await write(*args, **kwargs)

            return paused

        blocked = pause_write(agent_tool_rules.set_rule)

        monkeypatch.setattr(module, "start_rule_save", register)
        monkeypatch.setattr(module, "build_confirmation_card", observe)
        monkeypatch.setattr(agent_tool_rules, "set_rule", blocked)

    async def check(
        self,
        prompt: ConfirmationPrompt,
        waiting: asyncio.Future[object],
        click: asyncio.Task[None],
        rendered: Callable[[], str],
        notice: Callable[[], str],
    ) -> None:
        reference = prompt.tool_rule
        assert reference is not None
        try:
            async with asyncio.timeout(3):
                await wait_parked(self.entered, click, "standing-rule write")
                assert self.registrations == [1]
                assert len(self.tasks) == 1
                save = self.tasks[0]
                assert save is not click
                assert await rules.drain_rule_saves(0) == 1
                result = await waiting
                assert isinstance(result, ApprovedConfirmation)
                assert result.answer == "approved"
                assert await drain_card_edits(1) == 0
                if self.mode != "construction-failure":
                    assert "Approved once by" in rendered()
                if self.mode in RETIREMENT_CASES:
                    await result.retire_unsent()
                    assert "Stopped" in rendered()
                assert not click.done()
                if self.mode in {"cancel", "cancel-live"}:
                    click.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await click
                    assert not save.done()
                if self.mode == "revoked":
                    await self.change_grant(reference, revoke=True)
                self.release.set()
                outcome = await asyncio.shield(save)
                if self.mode not in {"cancel", "cancel-live"}:
                    await click
                assert self.writes == 1
                assert await rules.drain_rule_saves(1) == 0
                assert await drain_card_edits(1) == 0
                await assert_saved_rule(self.factory, reference, self.clicker, self.mode)
                if self.mode in RETIREMENT_CASES:
                    assert outcome == "saved"
                    assert "Stopped" in rendered()
                    assert self.registrations == [1]
                elif self.mode == "stale":
                    assert outcome == "stale"
                    assert "Approved once by" in rendered()
                    assert notice() == rules.STALE_RULE_MESSAGE
                elif self.mode in REFUSED_SAVE_CASES:
                    assert outcome == "failed"
                    assert "Approved once by" in rendered()
                    assert "Always allowed by" not in rendered()
                    assert notice() == rules.SAVE_FAILED_MESSAGE
                else:
                    assert outcome == "saved"
                    assert "Always allowed by" in rendered()
                    assert self.registrations == [1, 1]
        finally:
            self.release.set()
            if not click.done():
                click.cancel()
            if not waiting.done():
                waiting.cancel()
            await asyncio.gather(waiting, click, *self.tasks, return_exceptions=True)
            await drain_card_edits(1)


async def check_rule_shutdown(
    monkeypatch: pytest.MonkeyPatch,
    runtime: ModuleType,
    build: Callable[[], AbstractAsyncContextManager[object]],
    *,
    mode: str,
    engines: int,
) -> None:
    from daimon.core.scope import DeploymentDefault
    from daimon.core.turn import lifecycle
    from daimon.testing.turn_fakes import deps_for

    entered, release = asyncio.Event(), asyncio.Event()
    calls: list[tuple[str, float] | tuple[str]] = []
    original = RuntimeError("earlier cleanup failed")
    secondary = RuntimeError("save drain failed")
    deps = deps_for()

    async def shutdown(budget: float) -> None:
        calls.append(("drain", budget))
        entered.set()
        await release.wait()
        if mode == "both":
            raise secondary

    async def dispose() -> None:
        calls.append(("dispose",))

    monkeypatch.setattr(
        runtime, "build_engine", MagicMock(return_value=SimpleNamespace(dispose=dispose))
    )
    monkeypatch.setattr(runtime, "build_session_factory", MagicMock(return_value=None))
    monkeypatch.setattr(runtime, "ensure_database_migrated", AsyncMock())
    monkeypatch.setattr(runtime, "build_turn_deps", MagicMock(return_value=deps))
    monkeypatch.setattr(
        runtime, "parse_deployment_default", MagicMock(return_value=DeploymentDefault())
    )
    monkeypatch.setattr(runtime, "load_billing_config", MagicMock(return_value=None))
    monkeypatch.setattr(runtime, "AsyncAnthropic", MagicMock(return_value=nullcontext()))
    monkeypatch.setattr(runtime, "open_legacy_client", MagicMock(return_value=nullcontext()))
    monkeypatch.setattr(runtime, "shutdown_rule_saves", shutdown)
    if mode in {"close", "both"}:
        monkeypatch.setattr(deps.provider_clients, "aclose", AsyncMock(side_effect=original))
    elif mode == "earlier":
        monkeypatch.setattr(runtime, "drain_outcomes", AsyncMock(side_effect=original))

    ended: list[bool] = []

    async def turn() -> None:
        with deps.running_turns.track():
            try:
                await asyncio.Event().wait()
            finally:
                ended.append(deps.running_turns.is_drain_cancel())

    context = build()
    await context.__aenter__()
    running = asyncio.create_task(turn())  # no drain ran: closing the runtime ends it
    await asyncio.sleep(0)

    async def exit_runtime() -> None:
        await context.__aexit__(None, None, None)

    exiting = asyncio.create_task(exit_runtime())
    try:
        async with asyncio.timeout(2):
            await wait_parked(entered, exiting, "shutdown rule-save drain")
            assert ended == [True], "the turn was cut by the ending process, which marked it"
            assert lifecycle.CLEANUP_BUDGET_S == 3.0
            assert calls == [("drain", 3.0)]
            release.set()
            if mode == "normal":
                await exiting
            else:
                with pytest.raises(RuntimeError) as caught:
                    await exiting
                assert caught.value is original
            assert calls == [("drain", 3.0)] + [("dispose",)] * engines
    finally:
        release.set()
        running.cancel()
        await asyncio.gather(exiting, running, return_exceptions=True)
