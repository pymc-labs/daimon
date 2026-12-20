"""Existing helper outcomes survive a lost statement when the owed exits complete."""

import asyncio
import uuid
from datetime import UTC, datetime

import pytest
from cryptography.fernet import Fernet, MultiFernet
from daimon.core import sessions
from daimon.core._models import FeatureValue
from daimon.core.call_place import CallPlace
from daimon.core.features.snapshot import FeaturePlace, place_guardrail
from daimon.core.mcp_oauth.connector_tokens import refresh_due_grants
from daimon.core.mux_backend import resource_scope
from daimon.core.place_decision import Operation, Unreadable, decide_operation
from daimon.core.session_exit import creation_sessions, release_failed
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.factories import make_tenant
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker

from .evidence import select_fresh

pytestmark = pytest.mark.asyncio(loop_scope="session")


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
@pytest.mark.parametrize("guarded", [True, False], ids=["protected", "ordinary"])
@pytest.mark.parametrize(
    ("helper", "statement_index", "expected"),
    [
        ("placement_switch", 1, Unreadable),
        ("placement_snapshot", 4, Unreadable),
        ("guardrail", 0, "off"),
        ("open_router", 0, None),
        ("skill_name", 0, None),
        ("connector_refresh", 0, DBAPIError),
    ],
)
async def test_connection_dropped_in_helper(
    bounded_engine, helper, statement_index, expected, guarded, monkeypatch
):
    from contextlib import nullcontext

    source = async_sessionmaker(bounded_engine)
    async with source.begin() as setup:
        tenant = (await make_tenant(setup)).id
        if helper != "placement_switch":
            setup.add(
                FeatureValue(
                    tenant_id=tenant, tier="workspace", key="spaces", value="on", surface="cli"
                )
            )
    observer = sibling_nullpool_engine(bounded_engine)
    from daimon.core import place_decision

    monkeypatch.setattr(place_decision, "SWITCH_STATEMENT_TIMEOUT_MS", 350)
    marker = uuid.uuid4().hex
    lock = int(marker[:15], 16)
    position = 0
    terminated = []
    disconnects = []

    def cut(_connection, _cursor, statement, params, *_):
        nonlocal position
        current = position
        position += 1
        if current == statement_index:
            return f"SELECT pg_advisory_xact_lock({lock}) /* {marker} */", ()
        return statement, params

    async def terminate():
        async with asyncio.timeout(2), observer.connect() as control:
            await control.execution_options(isolation_level="AUTOCOMMIT")
            while True:
                pid = await control.scalar(
                    text("""
                    SELECT pid FROM pg_stat_activity
                    WHERE query LIKE :marker AND wait_event_type = 'Lock'
                    AND pid <> pg_backend_pid()
                """),
                    {"marker": f"%{marker}%"},
                )
                if pid is not None:
                    break
                await asyncio.sleep(0.003)
            assert await control.scalar(text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})
            terminated.append(pid)

    def capture_disconnect(context):
        if context.is_disconnect:
            disconnects.append(context.sqlalchemy_exception)

    async def call(factory):
        if helper.startswith("placement"):
            caller = CallPlace(tenant, "turn", "discord", "channel", None, None, "test-room")
            work = Operation("agent-1", "tools", "https://service.example", "search")
            return await decide_operation(factory, caller, work, clock=lambda: datetime.now(UTC))
        if helper == "guardrail":
            result = await place_guardrail(factory, None, FeaturePlace(tenant, "discord"), "spaces")
            return result.value
        if helper == "open_router":
            return await sessions._open_github_router(
                None,
                session_factory=factory,
                tenant_id=tenant,
                agent_id=uuid.UUID(int=42),
                account_id=None,
                vault_id="vlt-1",
                public_url="https://host.example/mcp",
                scope=resource_scope(tenant_id=str(tenant), account_id="service"),
            )
        if helper == "skill_name":
            return await sessions._channel_skill_name(factory, tenant_id=tenant, skill_id="skill-1")
        return await refresh_due_grants(
            factory,
            tenant_id=tenant,
            agent_id=uuid.UUID(int=42),
            account_id=uuid.UUID(int=43),
            fernet=MultiFernet([Fernet(Fernet.generate_key())]),
        )

    event.listen(bounded_engine.sync_engine, "before_cursor_execute", cut, retval=True)
    event.listen(bounded_engine.sync_engine, "handle_error", capture_disconnect)
    try:
        async with observer.begin() as locker, asyncio.timeout(3):
            await locker.execute(text("SELECT pg_advisory_xact_lock(:lock)"), {"lock": lock})
            with creation_sessions(source) if guarded else nullcontext(source) as factory:
                operation = asyncio.create_task(call(factory))
                try:
                    await terminate()
                    if expected is DBAPIError:
                        with pytest.raises(DBAPIError) as caught:
                            await operation
                        assert caught.value.connection_invalidated and caught.value in disconnects
                    else:
                        result = await operation
                        if expected is Unreadable:
                            assert isinstance(result, Unreadable)
                            assert result.what == helper.split("_")[1]
                        else:
                            assert result == expected
                finally:
                    if not operation.done():
                        operation.cancel()
                        await asyncio.gather(operation, return_exceptions=True)
        assert len(terminated) == 1 and len(disconnects) == 1
        assert not release_failed(factory)
    finally:
        event.remove(bounded_engine.sync_engine, "before_cursor_execute", cut)
        event.remove(bounded_engine.sync_engine, "handle_error", capture_disconnect)
        await observer.dispose()
    assert await select_fresh(bounded_engine)
