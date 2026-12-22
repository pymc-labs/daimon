"""Discord REST responses for signed admission tests."""

from __future__ import annotations

from contextlib import contextmanager

import httpx
from daimon.core.config import DiscordSettings
from pydantic import SecretStr
from sqlalchemy import event, text

from packages.adapters.discord.tests.audience_fakes import RestDiscord, RestServer, rest_member

from .stores.test_discord_signed_evidence import _at
from .test_signed_evidence import BOT, GUILD


class DiscordAPI:
    def __init__(self, monkeypatch, settings, raw):
        settings.discord = DiscordSettings(bot_token=SecretStr("offline-discord"))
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
            assert request.headers["Authorization"] == "Bot offline-discord"
            if self.before is not None:
                await self.before(request)
            if request.url.path == "/api/v10/users/@me":
                self.bot_reads += 1
                if self.bot_response is not None:
                    return self.bot_response
                return httpx.Response(200, json=self.bot)
            assert request.url.path.startswith(f"/api/v10/guilds/{GUILD}")
            return await self.api.handler(request)

        monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", answer)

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
