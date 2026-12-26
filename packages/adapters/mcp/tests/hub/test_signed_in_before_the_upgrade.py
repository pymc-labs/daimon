"""A person who signed in before the move to FastMCP 4 is still signed in after it.

`signed_in_on_fastmcp3.json` holds the rows a Discord sign-in left in the hub's
store when it ran on FastMCP 3.4.17 (observed, not written by hand): the
client, the upstream grant, the token ids and the refresh token, as that
release encrypted them with the key this test uses. Their stored times are
moved to now when they are put back; the times inside them are met by moving
the clock to the moment they were written.
"""

# ruff: noqa: F811
from __future__ import annotations

import base64
import json
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from cryptography.fernet import Fernet, MultiFernet
from sqlalchemy import text

from . import test_hub_oauth as hub_oauth
from .test_hub_oauth import asked, hub  # noqa: F401

FIXTURE = json.loads(Path(__file__).with_name("signed_in_on_fastmcp3.json").read_text())
KEY = MultiFernet([Fernet(base64.urlsafe_b64encode(b"a" * 32))])


@pytest.fixture(autouse=True)
def fixture_key(monkeypatch):
    """The key the fixture's rows were encrypted with."""
    monkeypatch.setattr(hub_oauth, "FERNET", KEY)


async def test_a_refresh_token_from_fastmcp_3_still_signs_the_person_in(
    hub,
    asked,
    committing_sessionmaker,
    db_engine,
    db_schema,
    monkeypatch,
):
    serve, _ = hub
    captured = FIXTURE["captured_at"]
    now = datetime.now(UTC)
    async with db_engine.begin() as conn:
        for row in FIXTURE["rows"]:
            await conn.execute(
                text(
                    f'insert into "{db_schema}".hub_oauth_kv'
                    " (collection, key, value, ttl, created_at, expires_at)"
                    " values (:collection, :key, cast(:value as jsonb), :ttl, :created_at,"
                    " :expires_at)"
                ),
                {
                    "collection": row["collection"],
                    "key": row["key"],
                    "value": json.dumps(row["value"]),
                    "ttl": row["ttl"],
                    "created_at": now + timedelta(seconds=row["created_after"]),
                    "expires_at": (
                        now + timedelta(seconds=row["expires_after"])
                        if row["expires_after"] is not None
                        else None
                    ),
                },
            )
    async with committing_sessionmaker.begin() as session:
        tenant = await hub_oauth.make_tenant(session, platform="discord", workspace_id="19")
    # The times inside the stored values were written at `captured`; the same
    # distance on, they are still ahead.
    monkeypatch.setattr(time, "time", lambda: captured + 60)

    async with serve() as client:
        renewed = await hub_oauth.refresh(
            client, "discord", FIXTURE["client_id"], FIXTURE["refresh_token"]
        )
        answered = await hub_oauth.list_daimons(client, "discord", renewed["access_token"])

    assert answered.status_code == 200, "the new access token works without a new sign-in"
    assert asked == [{tenant.id}], "and reaches their workspace"
