"""TTL deletion keeps the original Files API headers and queue outcomes."""

from contextlib import nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock

import httpx
import pytest
from anthropic import InternalServerError, NotFoundError
from daimon.core import pending_file_sweeper
from daimon.core.stores.pending_file_deletes import (
    enqueue_pending_file_delete,
    list_due_pending_file_deletes,
)
from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.parametrize("status", [200, 404, 500])
async def test_ttl_delete_matches_original_request_and_retains_failed_queue_row(
    status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    due = AsyncMock(return_value=[SimpleNamespace(file_id="file_ttl")])
    clear = AsyncMock()
    monkeypatch.setattr(pending_file_sweeper, "list_due_pending_file_deletes", due)
    monkeypatch.setattr(pending_file_sweeper, "delete_pending_file_delete", clear)
    session = SimpleNamespace(begin=nullcontext)

    def session_factory() -> nullcontext[SimpleNamespace]:
        return nullcontext(session)

    # A context-only fake exercises queue outcomes without a database.
    factory = cast(async_sessionmaker[AsyncSession], session_factory)

    old, new = ScriptedTransport(), ScriptedTransport()
    for transport in (old, new):
        transport.queue(
            ScriptedReply(
                "DELETE",
                "/v1/files/file_ttl",
                httpx.Response(
                    status,
                    json={"id": "file_ttl", "type": "file_deleted"}
                    if status == 200
                    else {"error": {"type": "api_error", "message": "gone or failed"}},
                ),
            )
        )
    async with old.client() as legacy, new.client() as client:
        if status == 500:
            with pytest.raises(InternalServerError):
                await legacy.beta.files.delete("file_ttl")
            with pytest.raises(InternalServerError):
                await pending_file_sweeper.sweep_pending_file_deletes(
                    client, factory, now=datetime(2026, 10, 9, tzinfo=UTC)
                )
            clear.assert_not_awaited()
        else:
            try:
                await legacy.beta.files.delete("file_ttl")
            except NotFoundError:
                assert status == 404
            assert await pending_file_sweeper.sweep_pending_file_deletes(
                client, factory, now=datetime(2026, 10, 9, tzinfo=UTC)
            ) == ["file_ttl"]
            clear.assert_awaited_once_with(session, file_id="file_ttl")
    old.assert_consumed()
    new.assert_consumed()
    assert old.requests == new.requests


@pytest.mark.parametrize("in_previous_workspace", [True, False], ids=["found", "gone-from-both"])
async def test_a_file_the_current_key_cannot_find_is_deleted_in_the_previous_workspace(
    db_session_factory: async_sessionmaker[AsyncSession], in_previous_workspace: bool
) -> None:
    """After a deployment moves Anthropic workspaces, a 404 from the current key is
    retried with the previous workspace's; a 404 from both still clears the row."""
    now = datetime(2026, 10, 9, tzinfo=UTC)
    async with db_session_factory() as session, session.begin():
        await enqueue_pending_file_delete(session, file_id="file_old", delete_after=now)
    gone = httpx.Response(404, json={"error": {"type": "not_found_error", "message": "gone"}})
    current, previous = ScriptedTransport(), ScriptedTransport()
    current.queue(ScriptedReply("DELETE", "/v1/files/file_old", gone))
    previous.queue(
        ScriptedReply(
            "DELETE",
            "/v1/files/file_old",
            httpx.Response(200, json={"id": "file_old", "type": "file_deleted"})
            if in_previous_workspace
            else gone,
        )
    )

    async with current.client() as client, previous.client() as legacy:
        swept = await pending_file_sweeper.sweep_pending_file_deletes(
            client, db_session_factory, now=now, legacy_anthropic=legacy
        )

    assert swept == ["file_old"], "deleted in the previous workspace, or gone from both"
    current.assert_consumed()
    previous.assert_consumed()
    async with db_session_factory() as session:
        assert await list_due_pending_file_deletes(session, now=now) == [], "the row is cleared"
