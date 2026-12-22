"""Discord REST responses for signed admission tests."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from uuid import uuid4

import httpx
from daimon.core.config import DiscordSettings
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.ma_identity import derive_tenant_uuid
from pydantic import SecretStr
from sqlalchemy import event

from packages.adapters.discord.tests.audience_fakes import RestDiscord, RestServer, rest_member

from .stores.test_discord_signed_evidence import EVIDENCE_CLOCK, _at
from .test_signed_evidence import BOT, GUILD


class DiscordAPI:
    def __init__(self, monkeypatch, settings, raw, sessions):
        self.token = SecretStr(f"example-{uuid4().hex}")
        settings.discord = DiscordSettings(bot_token=self.token)
        self.reader = DiscordAdmission(settings, sessions)
        self.server = RestServer(int(GUILD))
        self.api = RestDiscord(self.server)
        self.bot = {"id": BOT, "bot": True}
        self.bot_reads = 0
        self.thread_reads = []
        self.bot_response = None
        self.before = None
        self.load(raw)
        original = httpx.AsyncHTTPTransport.handle_async_request

        async def answer(transport, request):
            if request.url.host != "discord.com":
                return await original(transport, request)
            assert request.method == "GET"
            assert request.headers["Authorization"] == f"Bot {self.token.get_secret_value()}"
            path = request.url.path
            channel_id = path.removeprefix("/api/v10/channels/")
            channel_lookup = channel_id != path
            if channel_lookup:
                self.thread_reads.append(channel_id)
            if self.before is not None:
                reply = await self.before(request)
                if reply is not None:
                    return reply
            if request.url.path == "/api/v10/users/@me":
                self.bot_reads += 1
                if self.bot_response is not None:
                    return self.bot_response
                return httpx.Response(200, json=self.bot)
            if channel_lookup:
                for server in self.api.servers.values():
                    for thread in server.threads:
                        if thread["id"] == channel_id:
                            return httpx.Response(
                                200, json={"guild_id": str(server.guild_id), **thread}
                            )
                return httpx.Response(404, json={"code": 10003})
            assert path.startswith("/api/v10/guilds/")
            return await self.api.handler(request)

        monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", answer)

    async def observe(self, guild_id=GUILD, *, ready_by=None, reader=None):
        return await (reader or self.reader).read(
            tenant_id=derive_tenant_uuid(platform="discord", workspace_id=guild_id),
            guild_id=guild_id,
            ready_by=asyncio.get_running_loop().time() + 5 if ready_by is None else ready_by,
        )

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


def assert_live_queries(statements, *, members):
    sql = "\n".join(statements).lower()
    assert ("workspace_member" in sql) is members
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


def scan_failures(logs):
    return [
        (entry["outcome"], entry["reason"])
        for entry in logs
        if entry["event"] == "discord.admission.scan_failed"
    ]


@contextmanager
def evidence_clock(engine, *, outer=3, snapshot=3):
    def install(connection, cursor, statement, parameters, context, many):
        if not statement.startswith("SET TRANSACTION ISOLATION LEVEL"):
            return
        seconds = snapshot if "READ ONLY" in statement else outer
        connection.execute(EVIDENCE_CLOCK, {"now": _at(seconds).isoformat()})

    event.listen(engine, "after_cursor_execute", install)
    try:
        yield
    finally:
        event.remove(engine, "after_cursor_execute", install)
