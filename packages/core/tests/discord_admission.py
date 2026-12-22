"""Discord REST responses for signed admission tests."""

from __future__ import annotations

import asyncio
import json
from contextlib import contextmanager
from uuid import uuid4

import httpx
from daimon.adapters.discord.signed_events import GatewayState, SignedObservationHandle
from daimon.core.config import DiscordSettings
from daimon.core.ma_identity import derive_tenant_uuid
from pydantic import SecretStr
from sqlalchemy import event, text

from packages.adapters.discord.tests.audience_fakes import RestDiscord, RestServer, rest_member

from .stores.test_discord_signed_evidence import _at
from .test_signed_evidence import BOT, GUILD


class DiscordAPI:
    def __init__(self, monkeypatch, settings, raw):
        self.token = SecretStr(f"example-{uuid4().hex}")
        self.settings = settings
        settings.discord = DiscordSettings(bot_token=self.token)
        self.observer = SignedObservationHandle()
        self.observer.socket_epoch = 1
        self.connected = True
        self.server = RestServer(int(GUILD))
        self.api = RestDiscord(self.server)
        self.bot = {"id": BOT, "bot": True}
        self.bot_reads = 0
        self.bot_response = None
        self.before = None
        self.load(raw)
        original = httpx.AsyncHTTPTransport.handle_async_request

        async def answer(transport, request):
            if request.url.host != "discord.com":
                return await original(transport, request)
            assert request.method == "GET"
            assert request.headers["Authorization"] == f"Bot {self.token.get_secret_value()}"
            if self.before is not None:
                reply = await self.before(request)
                if reply is not None:
                    return reply
            if request.url.path == "/api/v10/users/@me":
                self.bot_reads += 1
                if self.bot_response is not None:
                    return self.bot_response
                return httpx.Response(200, json=self.bot)
            assert request.url.path.startswith("/api/v10/guilds/")
            return await self.api.handler(request)

        monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", answer)

    def bind(self):
        from daimon.adapters.discord.admission import admission_reader
        from daimon.core.discord_admission import using_discord_reader

        return using_discord_reader(admission_reader(self.token, self.observer, self.state))

    async def observe(self, guild_id=GUILD, *, ready_by=None):
        from daimon.core.discord_admission import read_discord

        with self.bind():
            return await read_discord(
                self.settings,
                tenant_id=derive_tenant_uuid(platform="discord", workspace_id=guild_id),
                guild_id=guild_id,
                ready_by=asyncio.get_running_loop().time() + 5 if ready_by is None else ready_by,
            )

    def state(self):
        return GatewayState(
            allowed_available=frozenset(int(gid) for gid in self.api.servers),
            members_intent=True,
            bot_user_id=self.bot["id"],
            connected=self.connected,
            leased=True,
            hook_current=True,
            socket_epoch=self.observer.socket_epoch,
        )

    def frame(self, name, data):
        self.observer.frame(json.dumps({"op": 0, "s": 1, "t": name, "d": data}))

    def another_server(self):
        server = RestServer(4001)
        server.channels.clear()
        server.threads.clear()
        server.members.append(rest_member(int(BOT), bot=True))
        self.api.servers[str(server.guild_id)] = server
        return server

    def load(self, raw):
        server = self.server
        server.owner_id = int(raw.owner_id)
        server.roles = {int(role): bits for role, bits in raw.roles.items()}
        server.members = []
        for member in raw.members:
            entry = rest_member(
                int(member.id),
                *(int(role) for role in member.role_ids),
                bot=member.is_bot,
            )
            if member.timed_out_until is not None:
                entry["communication_disabled_until"] = member.timed_out_until.isoformat()
            server.members.append(entry)
        server.channels = []
        server.threads = []
        for channel in raw.channels:
            row = {
                "id": channel.id,
                "type": channel.type,
                "name": channel.name,
                "parent_id": channel.parent_id,
            }
            if channel.type in (10, 11, 12):
                row["thread_metadata"] = {"archived": False}
                server.threads.append(row)
            else:
                row["permission_overwrites"] = [
                    {
                        "id": overwrite.target_id,
                        "type": overwrite.target_type,
                        "allow": str(overwrite.allow),
                        "deny": str(overwrite.deny),
                    }
                    for overwrite in channel.overwrites
                ]
                server.channels.append(row)

    def channel(self, channel_id):
        return next(row for row in self.server.channels if row["id"] == channel_id)

    def member(self, user_id):
        return next(row for row in self.server.members if row["user"]["id"] == user_id)


def act_during_member_load_wait(monkeypatch, act):
    """Run `act` when a request first sleeps on the member load, then wake it at once."""
    loop = asyncio.get_running_loop()
    original = loop.call_later
    polls = []

    async def settle(wake, args):
        try:
            await act()
        finally:
            wake(*args)

    def timer(delay, callback, *args, **kwargs):
        # asyncio.sleep schedules its wake-up with this callback.
        if delay == 0.5 and getattr(callback, "__name__", "") == "_set_result_unless_cancelled":
            assert not polls, "the request must wake once"
            polls.append(asyncio.ensure_future(settle(callback, args)))
            return original(0, lambda: None)
        return original(delay, callback, *args, **kwargs)

    monkeypatch.setattr(loop, "call_later", timer)
    return polls


def assert_live_queries(statements):
    sql = "\n".join(statements).lower()
    assert "workspace_members" in sql
    for table in (
        "discord_signed_evidence",
        "discord_gateway_lease",
        "discord_guild_facts",
        "discord_role_facts",
        "discord_member_facts",
        "discord_channel_facts",
        "discord_overwrite_facts",
        "discord_channel_audience",
    ):
        assert table not in sql, table


@contextmanager
def evidence_clock(engine, *, outer=3, snapshot=3):
    def install(connection, cursor, statement, parameters, context, many):
        if not statement.startswith("SET TRANSACTION ISOLATION LEVEL"):
            return
        seconds = snapshot if "READ ONLY" in statement else outer
        connection.execute(
            text("""
            SELECT set_config('search_path', current_schema() || ', pg_catalog, public', true),
                   set_config('test.evidence_clock', :instant, true)
            """),
            {"instant": _at(seconds).isoformat()},
        )

    event.listen(engine, "after_cursor_execute", install)
    try:
        yield
    finally:
        event.remove(engine, "after_cursor_execute", install)
