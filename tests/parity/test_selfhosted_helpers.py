"""A self-hosted agent's helper runs in its own backend's context, never its asker's."""

from __future__ import annotations

import asyncio
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import cast

import pytest
from daimon.core.anthropic_guard import anthropic_disabled, without_anthropic
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.helpers import _Desk  # pyright: ignore[reportPrivateUsage]
from daimon.core.stores import helper_asks
from daimon.core.stores.domain import HelperAskRow, Role, TurnOriginRow
from daimon.core.stores.turn_origins import create_origin
from daimon.core.turn.admission import AdmitRequest
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.turn_fakes import deps_for
from mux.contracts.config import BackendConfig
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

SELFHOSTED_HELPER = "sh_agent_01"
OTHER_HELPER = "agent_claude"


async def _asked(
    engine: AsyncEngine, helper: str, *, pinned: bool = False, asker_guarded: bool = True
) -> tuple[bool, HelperAskRow]:
    """Whether the helper's turn runs under the self-hosted guard, whoever asks."""
    sm = async_sessionmaker(engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        now = datetime.now(UTC)
        origin: TurnOriginRow = await create_origin(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="slack",
            parent_channel_id="C1",
            thread_id="1.2",
            responder_ma_agent_id=SELFHOSTED_HELPER,
            responder_name="lead",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            sender_foreign=False,
            shared_channel=False,
            expires_at=now + timedelta(minutes=10),
            now=now,
        )
        if pinned:
            await set_channel_backend(
                session,
                channel_ref(tenant.id, "slack", "C1"),
                BackendConfig(backend="selfhosted", profile="selfhosted.loop", model="m"),
            )
        ask = await helper_asks.create_ask(
            session,
            tenant_id=tenant.id,
            origin_id=origin.id,
            helper_agent_id=helper,
            helper_name="helper",
            message="go",
            now=now,
        )
    seen: list[bool] = []

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        seen.append(anthropic_disabled())
        return "done", "ok", None

    request = SimpleNamespace(
        tenant_id=tenant.id, platform="slack", channel_id="C1", external_user_id="U1"
    )
    desk = _Desk(
        deps=deps_for(sm=sm),
        request=cast(AdmitRequest, request),
        origin=origin,
        asker_name="lead",
        deadline=now + timedelta(minutes=5),
        confirm_write=None,
        provider_action=None,
        runner=runner,
    )
    with without_anthropic() if asker_guarded else nullcontext():  # the asking turn's own guard
        await desk._answer(ask, asyncio.Event(), None)  # pyright: ignore[reportPrivateUsage]
    return seen[0], ask


@pytest.mark.parametrize("asker_guarded", [True, False], ids=["self-hosted asker", "other asker"])
@pytest.mark.parametrize(
    ("helper", "pinned", "guarded"),
    [
        (SELFHOSTED_HELPER, False, True),
        (OTHER_HELPER, False, False),
        (OTHER_HELPER, True, True),
    ],
    ids=["self-hosted helper", "helper on another backend", "channel pinned to self-hosted"],
)
async def test_a_helper_turn_is_guarded_by_its_own_backend_not_its_askers(
    db_committing_engine: AsyncEngine, helper: str, pinned: bool, guarded: bool, asker_guarded: bool
) -> None:
    got = await _asked(db_committing_engine, helper, pinned=pinned, asker_guarded=asker_guarded)
    assert got[0] is guarded
