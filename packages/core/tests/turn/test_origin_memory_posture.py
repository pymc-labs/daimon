"""A provider turn's credential stamps its origin's memory posture as a Claude turn's grant
does (`turn.run`): a person's own reply writes memory, a sealed or read-only one reads."""

from __future__ import annotations

import ast
import datetime as dt
from importlib import import_module
from inspect import getsource
from types import SimpleNamespace
from typing import Any, cast

import jwt as pyjwt
import pytest
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import bind_execution_session, mint_jwt
from daimon.core.stores.domain import Role
from daimon.core.stores.turn_origins import get_active_origin
from daimon.core.turn.template_mcp import origin_read_only
from daimon.core.turn_origin import execution_origin, turn_origin
from daimon.testing.factories import make_account, make_tenant
from mux.contracts.ids import Scope
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.parametrize("provider", ["openai", "gemini", "selfhosted"])
def test_every_provider_turn_stamps_its_origin_through_the_one_rule(provider: str) -> None:
    module = import_module(f"daimon.core.turn.{provider}_deployment")
    stamps = [
        keyword.value
        for node in ast.walk(ast.parse(getsource(module)))
        if isinstance(node, ast.Call)
        for keyword in node.keywords
        if keyword.arg == "memory_read_only"
    ]
    assert stamps, f"{provider} stamps its turn's memory posture"
    for value in stamps:
        assert isinstance(value, ast.Call) and ast.unparse(value.func) == "origin_read_only"


@pytest.mark.parametrize(
    ("read_only", "sealed", "stamped"),
    [(False, False, False), (True, False, True), (False, True, True)],
)
async def test_an_attended_reply_writes_memory_and_a_sealed_or_read_only_one_reads(
    db_session_factory: async_sessionmaker[AsyncSession],
    read_only: bool,
    sealed: bool,
    stamped: bool,
) -> None:
    now = dt.datetime.now(dt.UTC)
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    scope = Scope(
        tenant_id=str(tenant.id),
        account_id=str(account.id),
        principal_id="person",
        authorization_id="turn",
    )
    admission = cast(Any, SimpleNamespace(memory_read_only=read_only, source_sealed=sealed))
    async with turn_origin(
        db_session_factory,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        parent_channel_id="c",
        thread_id="t",
        responder_ma_agent_id="dm_agent_own",
        responder_name="own",
        role=Role.USER,
        sender_foreign=False,
        shared_channel=False,
    ) as origin:
        with execution_origin(origin.id):
            bound = await bind_execution_session(
                db_session_factory,
                token=mint_jwt(account_id=account.id, secret=b"s" * 32, now=now),
                secret=b"s" * 32,
                scope=scope,
                agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="dm_agent_own"),
                now=now,
                memory_read_only=origin_read_only(admission),
            )
        async with db_session_factory() as db:
            row = await get_active_origin(
                db,
                origin_id=origin.id,
                tenant_id=tenant.id,
                account_id=account.id,
                platform="discord",
                now=now,
            )
    claims = pyjwt.decode(bound, b"s" * 32, algorithms=["HS256"], options={"verify_exp": False})
    assert claims["chat_session_id"] == str(origin.id)
    # The memory tools read None as read-only (`open_host_memory`): False is what writes.
    assert row is not None and row.memory_read_only is stamped
