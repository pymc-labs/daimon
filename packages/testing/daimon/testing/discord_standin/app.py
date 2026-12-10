"""The made-up server as an ASGI app at Discord's paths (`/api/v10/...`), and `/control` for a
booted demo that drives it from outside the process."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Final, Literal

from daimon.testing.discord_standin.server import (
    ANSWERS,
    BOT,
    OWNER_BOT,
    Author,
    ChannelRow,
    MemberRow,
    MessageRow,
    ThreadRow,
    WorldServer,
)
from pydantic import BaseModel, TypeAdapter
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Route

#: How long a route's 429 asks a taker to wait.
ROUTE_RETRY: Final = 0.05
_JSON: Final = "application/json"

type Handler = Callable[[Request], Awaitable[Response]]


@dataclass
class _Role:
    id: str
    permissions: str
    name: str


@dataclass
class _Guild:
    id: str
    name: str
    owner_id: str
    roles: list[_Role]


@dataclass
class _Threads:
    threads: list[ThreadRow]
    members: list[str] = field(default_factory=list[str])
    has_more: bool = False


@dataclass
class _Limited:
    message: str
    retry_after: float
    global_: bool


@dataclass
class _Error:
    message: str
    code: int


@dataclass
class _Hold:
    """A channel's message requests held: the next `let` answer, then each waits until the
    hold is released."""

    let: int
    released: asyncio.Event = field(default_factory=asyncio.Event)
    waiting: int = 0

    async def wait(self) -> None:
        if self.let > 0:
            self.let -= 1
            return
        self.waiting += 1
        try:
            await self.released.wait()
        finally:
            self.waiting -= 1


class _Delete(BaseModel):
    channel: str
    day: str


class _Message(BaseModel):
    """A new message: at `at`, or at the server's `end` when not given."""

    channel: str
    content: str
    login: str = "alice"
    at: datetime | None = None


class _RoleOf(BaseModel):
    login: str
    role: str


type AnswerName = Literal[
    "generic_403",
    "html_403",
    "no_code_403",
    "missing_access",
    "missing_permissions",
    "not_found",
    "unknown_channel",
    "malformed",
]


class Control(BaseModel):
    """What `/control` may change, applied in this order: named answers cleared, then set
    (`WorldServer.answers`, by route or channel id); holds released, then set (`hold`: by
    channel id, how many of its message requests answer before each next one waits until
    released; `ControlOut.waiting` names the channels with one waiting); a global 429 armed
    (`global_429`: the next request answers it, asking to wait this many seconds, and so does
    every request until they pass); the first message of a day deleted; a message added; a
    channel or thread deleted (Discord's 10003 from then on); channels hidden from the bot
    with a named answer, or shown again; a role taken from a person; the log cleared once
    answered. With `expected`, the answer holds what a reader of every room the bot may read
    sees now (`WorldServer.expected`)."""

    clear_answers: list[str] = []
    answers: dict[str, AnswerName] = {}
    release: list[str] = []
    hold: dict[str, int] = {}
    global_429: float | None = None
    delete: _Delete | None = None
    add: _Message | None = None
    delete_channel: str | None = None
    hide: dict[str, AnswerName] = {}
    show: list[str] = []
    remove_role: _RoleOf | None = None
    reset_log: bool = False
    expected: bool = False


class ControlOut(BaseModel):
    """What `/control` answers: a deleted message, an added message's id, the request log
    (time, route, status), the channels with a held request waiting, the credentials seen,
    every server id a request named, and what the bot may read, when asked."""

    deleted: str | None = None
    content: str | None = None
    added: str | None = None
    log: list[tuple[float, str, int]] = []
    waiting: list[str] = []
    credentials: list[str] = []
    servers: list[str] = []
    expected: dict[str, str] | None = None


def _json[T](
    value: T, kind: type[T], status: int = 200, headers: dict[str, str] | None = None
) -> Response:
    body = TypeAdapter(kind).dump_json(value, by_alias=True)
    return Response(body, status_code=status, media_type=_JSON, headers=headers)


_LIMITED: Final = TypeAdapter(_Limited)


def _limited(value: _Limited, scope: str) -> Response:
    body = _LIMITED.dump_json(value).replace(b'"global_"', b'"global"')
    return Response(body, status_code=429, media_type=_JSON, headers={"X-RateLimit-Scope": scope})


def _error(status: int, code: int, message: str) -> Response:
    return _json(_Error(message, code), _Error, status)


@dataclass
class _Answers:
    """The routes' answers over one server."""

    server: WorldServer
    clock: Callable[[], float]
    holds: dict[str, _Hold] = field(default_factory=dict[str, _Hold])
    global_429: float | None = None
    """A global 429 armed for the next request: the seconds it asks to wait."""

    def log(self, route: str, status: int) -> None:
        self.server.log.append((self.clock(), route, status))

    def limited(self, route: str) -> Response | None:
        s = self.server
        now = self.clock()
        if self.global_429 is not None:
            s.global_429_until, self.global_429 = now + self.global_429, None
        if s.global_429_next > 0:
            s.global_429_next -= 1
            s.global_429_until = max(s.global_429_until, now + ROUTE_RETRY)
        if now < s.global_429_until:
            self.log(route, 429)
            wait = round(s.global_429_until - now, 3)
            return _limited(
                _Limited("You are being rate limited.", wait, not s.global_by_header), "global"
            )
        if s.route_429.get(route, 0) > 0:
            s.route_429[route] -= 1
            self.log(route, 429)
            return _limited(_Limited("You are being rate limited.", ROUTE_RETRY, False), "user")
        return None

    def named(self, route: str, cid: str | None = None) -> Response | None:
        """The answer a test named for this route, or for every route about `cid` or, for a
        thread, about its parent (a hidden channel hides its threads)."""
        answers = self.server.answers
        answer = answers.get(route)
        if answer is None and cid is not None:
            thread = self.server.find_channel(cid)
            parent = thread.parent_id if isinstance(thread, ThreadRow) else None
            answer = answers.get(cid) or (answers.get(parent) if parent else None)
        if answer is None:
            return None
        self.log(route, answer.status)
        return Response(answer.body, status_code=answer.status, media_type=answer.media)

    def gate(self, cid: str, route: str) -> Response | ChannelRow | ThreadRow:
        """The channel, when the bot may read it. Else a named answer; else Discord's 10003
        for a channel that does not exist. A channel the bot may not read answers only what
        the test named: asked unnamed, it is the test's mistake, so the stand-in answers 500."""
        named = self.named(route, cid)
        if named is not None:
            return named
        found = self.server.find_channel(cid)
        if found is None:
            self.log(route, 404)
            return _error(404, 10003, "Unknown Channel")
        if not self.server.bot_reads(cid):
            self.log(route, 500)
            return Response(f"no refusal named for {route}", status_code=500)
        return found

    def other_server(self, request: Request, route: str) -> Response | None:
        """Discord's Unknown Guild for a server this one is not; every id is recorded."""
        gid = _param(request, "gid")
        self.server.servers.add(gid)
        if gid == self.server.guild:
            return None
        self.log(route, 404)
        return _error(404, 10004, "Unknown Guild")

    def ok[T](self, route: str, value: T, kind: type[T]) -> Response:
        refused = self.limited(route) or self.named(route)
        if refused is not None:
            return refused
        self.log(route, 200)
        return _json(value, kind)

    # --- Discord's routes -------------------------------------------------------------

    async def guild(self, request: Request) -> Response:
        if (other := self.other_server(request, "guild")) is not None:
            return other
        s = self.server
        roles = [_Role(r, str(p), r) for r, p in s.roles.items()]
        return self.ok("guild", _Guild(s.guild, "Example Co", OWNER_BOT, roles), _Guild)

    async def channels(self, request: Request) -> Response:
        if (other := self.other_server(request, "channels")) is not None:
            return other
        s = self.server
        return self.ok("channels", _with_heads(s, s.bot_views()), list[ChannelRow])

    async def active(self, request: Request) -> Response:
        if (other := self.other_server(request, "threads")) is not None:
            return other
        s = self.server
        return self.ok("threads", _Threads(_threads_with_heads(s, s.threads)), _Threads)

    async def me(self, request: Request) -> Response:
        del request
        if (named := self.named("users/@me")) is not None:
            return named
        return self.ok("users/@me", Author(BOT, "daimon", bot=True), Author)

    async def one_channel(self, request: Request) -> Response:
        cid = _param(request, "cid")
        route = f"channel:{cid}"
        found = self.gate(cid, route)
        if isinstance(found, Response):
            return found
        if isinstance(found, ChannelRow):
            return self.ok(route, found, ChannelRow)
        return self.ok(route, found, ThreadRow)

    async def members(self, request: Request) -> Response:
        if (other := self.other_server(request, "members")) is not None:
            return other
        s = self.server
        after = int(request.query_params.get("after", "0"))
        limit = int(request.query_params.get("limit", "1"))
        ordered = sorted(s.members.values(), key=lambda m: int(m.user.id))
        page = [m for m in ordered if int(m.user.id) > after][:limit]
        return self.ok("members", page, list[MemberRow])

    async def member(self, request: Request) -> Response:
        if (other := self.other_server(request, "member")) is not None:
            return other
        uid = _param(request, "uid")
        if uid not in self.server.members:
            return _error(404, 10007, "Unknown Member")
        return self.ok("member", self.server.members[uid], MemberRow)

    async def messages(self, request: Request) -> Response:
        s = self.server
        cid = _param(request, "cid")
        route = f"messages:{cid}"
        refused = self.gate(cid, route)
        if isinstance(refused, Response):
            return refused
        if (hold := self.holds.get(cid)) is not None:
            await hold.wait()
        limit = min(int(request.query_params.get("limit", "50")), 100)
        after = 0 if cid in s.repeat_page else int(request.query_params.get("after", "0"))
        page = [m for m in s.messages.get(cid, []) if int(m.id) > after][:limit]
        return self.ok(route, list(reversed(page)), list[MessageRow])

    async def archived(self, request: Request) -> Response:
        s = self.server
        cid = _param(request, "cid")
        route = f"archived:{cid}"
        refused = self.gate(cid, route)
        if isinstance(refused, Response):
            return refused
        limit = min(int(request.query_params.get("limit", "50")), 100)
        ordered = sorted(
            (t for t in s.archived.get(cid, []) if t.id not in s.unlisted),
            key=lambda t: (t.thread_metadata.archive_timestamp, t.id),
            reverse=True,
        )
        before = request.query_params.get("before")
        if before is not None:
            cut = datetime.fromisoformat(before)
            ordered = [
                t
                for t in ordered
                if datetime.fromisoformat(t.thread_metadata.archive_timestamp) < cut
            ]
        page = _threads_with_heads(s, ordered[:limit])
        return self.ok(route, _Threads(page, has_more=len(ordered) > limit), _Threads)

    # --- outside Discord: the credential check and `/control` --------------------------

    def checked(self, handler: Handler) -> Handler:
        """`handler` behind Discord's credential check: a request without a bot's, or with a
        token the test said Discord refuses, is a 401."""

        async def answer(request: Request) -> Response:
            authorization = request.headers.get("Authorization", "")
            self.server.credentials.add(authorization)
            if not authorization.startswith("Bot "):
                return _error(401, 0, "401: Unauthorized")
            if authorization.removeprefix("Bot ") in self.server.refused_tokens:
                self.log(request.url.path, 401)
                return _error(401, 0, "401: Unauthorized")
            return await handler(request)

        return answer

    async def control(self, request: Request) -> Response:
        s = self.server
        body = Control.model_validate_json(await request.body())
        out = ControlOut()
        for gone in body.clear_answers:
            _ = s.answers.pop(gone, None)
        s.answers.update({route: ANSWERS[name] for route, name in body.answers.items()})
        for cid in (*body.release, *body.hold):  # a hold set again lets the old one go
            if (held := self.holds.pop(cid, None)) is not None:
                held.released.set()
        self.holds.update({cid: _Hold(let) for cid, let in body.hold.items()})
        if body.global_429 is not None:
            self.global_429 = body.global_429
        if body.delete is not None:
            hit = _first_of_day(s.messages[body.delete.channel], body.delete.day)
            s.delete_message(body.delete.channel, hit.id)
            out = ControlOut(deleted=hit.id, content=hit.content)
        if (new := body.add) is not None:
            at = new.at or s.end
            out.added = s.add_message(new.channel, at, new.content, new.login)
        if body.delete_channel is not None:
            s.delete_channel(body.delete_channel)
        for cid, name in body.hide.items():
            s.hide_from_bot(cid, ANSWERS[name])
        for cid in body.show:
            s.show_to_bot(cid)
        if (taken := body.remove_role) is not None:
            s.remove_role(taken.login, taken.role)
        waiting = sorted(cid for cid, held in self.holds.items() if held.waiting)
        seen = {"log": list(s.log), "waiting": waiting, "credentials": sorted(s.credentials)}
        out = out.model_copy(update={**seen, "servers": sorted(s.servers)})
        if body.expected:
            out.expected = s.expected()
        if body.reset_log:
            s.log.clear()
        return Response(out.model_dump_json(), media_type=_JSON)


def _with_heads(s: WorldServer, rows: Sequence[ChannelRow]) -> list[ChannelRow]:
    return [replace(c, last_message_id=s.last_id.get(c.id)) for c in rows]


def _threads_with_heads(s: WorldServer, rows: Sequence[ThreadRow]) -> list[ThreadRow]:
    return [replace(t, last_message_id=s.last_id.get(t.id)) for t in rows]


def make_app(server: WorldServer, *, clock: Callable[[], float] | None = None) -> Starlette:
    """The server's routes. A request without a bot's credential is refused (401)."""
    a = _Answers(server, clock or server.clock)
    routes: list[tuple[str, Handler]] = [
        ("/api/v10/guilds/{gid}", a.guild),
        ("/api/v10/guilds/{gid}/channels", a.channels),
        ("/api/v10/guilds/{gid}/threads/active", a.active),
        ("/api/v10/guilds/{gid}/members", a.members),
        ("/api/v10/guilds/{gid}/members/{uid}", a.member),
        ("/api/v10/channels/{cid}/messages", a.messages),
        ("/api/v10/users/@me", a.me),
        ("/api/v10/channels/{cid}", a.one_channel),
        ("/api/v10/channels/{cid}/threads/archived/public", a.archived),
    ]
    return Starlette(
        routes=[
            Route("/control", a.control, methods=["POST"]),
            *(Route(path, a.checked(handler)) for path, handler in routes),
        ]
    )


def _first_of_day(msgs: Sequence[MessageRow], day: str) -> MessageRow:
    return next(m for m in msgs if m.timestamp[:10] == day)


def _param(request: Request, name: str) -> str:
    params: dict[str, str] = request.path_params
    return params[name]
