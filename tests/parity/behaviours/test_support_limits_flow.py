"""Support requests on the web app's admin page: an admin settles a request sent from a chat
app, at a charge, or declines it; nobody else can.

These cases run on the web app only; Discord, Slack and Teams have no support calls in
their drivers yet.
"""

from __future__ import annotations

import uuid
from decimal import Decimal

from daimon.core.stores import support_escalation as ledger
from daimon.core.support import RequestChoice, SupportPlace
from daimon.testing.builders import provision_workspace
from daimon.testing.turn_router import build_turn_router
from mux.testing.drivers.anthropic.ma import MARouter
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from ..drivers.web import WebDriver

_ADMIN = str(uuid.UUID(int=0x42))
_MEMBER = str(uuid.UUID(int=0x43))


async def _requested(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> tuple[uuid.UUID, MARouter, uuid.UUID]:
    """A workspace with one open support request from a chat channel: its id, its router
    and the request."""
    workspace = await provision_workspace(
        sessionmaker, f"w-{uuid.uuid4().hex[:8]}", signup_credit=Decimal("100")
    )
    async with sessionmaker.begin() as db:
        sent = await ledger.submit_request(
            db,
            tenant_id=workspace.tenant_id,
            account_id=None,
            platform="discord",
            platform_user_id="1",
            channel_id="c1",
            message_id="m1",
            ma_session_id=None,
            place=SupportPlace(channel_id="c1", agent_id=None),
            choice=RequestChoice.default("help"),
            default_allowance=20,
        )
    assert sent.row is not None, "the request is recorded"
    return workspace.tenant_id, build_turn_router(str(workspace.tenant_id)), sent.row.id


async def _request(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, request_id: uuid.UUID
) -> tuple[str, Decimal | None]:
    async with sessionmaker() as db:
        row = await ledger.get_request(db, escalation_id=request_id, tenant_id=tenant_id)
    assert row is not None
    return row.status, row.charge


async def test_setting_a_charge_charges_and_closes_the_request(
    web_driver: WebDriver, db_committing_engine: AsyncEngine
) -> None:
    sessionmaker = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_id, router, request_id = await _requested(sessionmaker)

    settled = await web_driver.support_settle(
        request_id,
        sessionmaker=sessionmaker,
        router=router,
        tenant_id=tenant_id,
        user_id=_ADMIN,
        is_admin=True,
        charge=Decimal("1"),
    )

    assert (settled.status, settled.private_text, settled.error) == (200, None, None), settled
    assert await _request(sessionmaker, tenant_id, request_id) == (
        "settled",
        Decimal("1"),
    )


async def test_declining_releases_the_hold(
    web_driver: WebDriver, db_committing_engine: AsyncEngine
) -> None:
    sessionmaker = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_id, router, request_id = await _requested(sessionmaker)

    declined = await web_driver.support_decline(
        request_id,
        sessionmaker=sessionmaker,
        router=router,
        tenant_id=tenant_id,
        user_id=_ADMIN,
        is_admin=True,
    )

    assert (declined.status, declined.private_text, declined.error) == (200, None, None), declined
    assert await _request(sessionmaker, tenant_id, request_id) == ("declined", 0)


async def test_only_an_admin_settles_or_declines(
    web_driver: WebDriver, db_committing_engine: AsyncEngine
) -> None:
    sessionmaker = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_id, router, request_id = await _requested(sessionmaker)

    settled = await web_driver.support_settle(
        request_id,
        sessionmaker=sessionmaker,
        router=router,
        tenant_id=tenant_id,
        user_id=_MEMBER,
        is_admin=False,
        charge=Decimal("1"),
    )
    declined = await web_driver.support_decline(
        request_id,
        sessionmaker=sessionmaker,
        router=router,
        tenant_id=tenant_id,
        user_id=_MEMBER,
        is_admin=False,
    )

    assert (settled.status, declined.status) == (403, 403), "a member is refused"
    assert await _request(sessionmaker, tenant_id, request_id) == ("pending", None)
