"""A person who signed in before the move to FastMCP 4 is still signed in after it.

`signed_in_on_fastmcp3.json` holds what a Discord and a Slack sign-in left when the hub
ran on FastMCP 3.4.17 (observed, not written by hand): the rows in the hub's store (the
client, the upstream grant, the token ids and the refresh token, as that release encrypted
them with the key this test uses) and the tokens it handed out. A Slack sign-in has no
refresh token: that person keeps using the access token until it ends. Their stored times are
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


@pytest.fixture
async def restored(hub, asked, committing_sessionmaker, db_engine, db_schema, monkeypatch):
    """The hub, with the rows of both sign-ins put back and the clock where they were made."""
    serve, _ = hub
    now = datetime.now(UTC)
    async with db_engine.begin() as conn:
        for platform in FIXTURE["platforms"].values():
            for row in platform["rows"]:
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
    tenants = {}
    for platform, workspace in (("discord", "19"), ("slack", "T19")):
        async with committing_sessionmaker.begin() as session:
            tenants[platform] = await hub_oauth.make_tenant(
                session, platform=platform, workspace_id=workspace
            )
    # The times inside the stored values were written at `captured`; the same distance on,
    # they are still ahead.
    monkeypatch.setattr(time, "time", lambda: FIXTURE["captured_at"] + 60)
    return serve, tenants


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_an_access_token_from_fastmcp_3_still_works(restored, asked, platform):
    serve, tenants = restored
    async with serve() as client:
        answered = await hub_oauth.list_daimons(
            client, platform, FIXTURE["platforms"][platform]["access_token"]
        )
    assert answered.status_code == 200, answered.text
    assert asked == [{tenants[platform].id}], "and reaches their workspace"


async def test_a_refresh_token_from_fastmcp_3_still_signs_the_person_in(restored, asked):
    serve, tenants = restored
    discord = FIXTURE["platforms"]["discord"]
    async with serve() as client:
        renewed = await hub_oauth.refresh(
            client, "discord", discord["client_id"], discord["refresh_token"]
        )
        answered = await hub_oauth.list_daimons(client, "discord", renewed["access_token"])

    assert answered.status_code == 200, "the new access token works without a new sign-in"
    assert asked == [{tenants["discord"].id}], "and reaches their workspace"
