"""Every request the copy makes to Discord, at Discord's fixed address.

`DiscordClient.get` draws a token from the bot's rate budget first, in the statement that
reads Server history (`Store.draw`): off raises `FeatureOff` and nothing is asked. A budget wait,
or a 429, waits only as long as the run's deadline allows, else the run continues at the
wait's end. A 429 writes its cooldown, on the whole bot or on the route, for every taker.
Discord's answers become typed rows here, or one of these exceptions: `Gone` (10003, the
channel is gone for good), `Refused` (no answer: a 403, or one of its kinds), `NoAccess` (a
403 whose body says the bot has no access), `Missing` (a 404 that is not 10003), `Malformed`
(a 200 that is not the answer asked for) and, from the run, `NonAdvancing`. Only `Gone`
speaks of a room's end; every `Refused` holds what it was about.

A request writes nothing of the copy, so a client needs no lease: a run's client and the
planning client of `daimon sources start` are the same code. The base address is
`DISCORD_API` and no setting changes it; the deployment's bot token goes nowhere else. Tests
and the stand-in's launcher pass an `httpx` transport, never another address. The bot's own id
(`GET /users/@me`) is the budget's key, so it is asked outside the budget, with a stored
back-off of its own after a failure. A 401 on any request stops the credential for every
client (`daimon.data.copy.stop`), and every request checks that stop before it is sent:
`CredentialStopped`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Final, Literal, NoReturn

import httpx
import structlog
from daimon.core.data_store.failures import log_failure
from daimon.core.errors import DaimonError
from daimon.core.ids import BotId, TenantId
from daimon.core.limits.discord_budget import DrawClass, Wait, bot_id, route_key
from daimon.core.platform_groups import DISCORD_API
from daimon.data.connectors.discord.wire import ErrorBody, RateLimited, User
from daimon.data.copy import (
    RUN_BUDGET,
    CannotReadReason,
    ContinueAt,
    CredentialStopped,
    Deadline,
    Fingerprint,
    RefusedPage,
    Store,
    fingerprint,
)
from pydantic import BaseModel, SecretStr, TypeAdapter, ValidationError
from sqlalchemy.exc import DBAPIError

log: structlog.stdlib.BoundLogger = structlog.stdlib.get_logger(__name__)

#: Discord's code for a channel that is gone for good.
UNKNOWN_CHANNEL: Final = 10003
#: Discord's codes, on a 403, for a channel the bot has no access to.
NO_ACCESS: Final[Mapping[int, CannotReadReason]] = {
    50001: "missing_access",
    50013: "missing_permissions",
}
#: How many 429s one request meets before its run continues later.
_TRIES: Final = 5
#: How long after a failure that is not Discord's answer (a 401, a 5xx, no connection) the
#: run continues.
_LATER: Final = timedelta(minutes=1)
_OBJECT: Final[TypeAdapter[object]] = TypeAdapter(object)


class Gone(DaimonError):
    """404 with code 10003, "Unknown Channel": Discord's answer that the channel is gone."""

    code: Literal["discord_channel_gone"] = "discord_channel_gone"


class Refused(DaimonError):
    """403: the bot may not read it. Nothing is written or deleted on it."""

    code: Literal["discord_refused"] = "discord_refused"


class NoAccess(Refused):
    """403 whose body says the bot has no access: 50001 Missing Access (it cannot see it) or
    50013 Missing Permissions (it lacks one, such as Read Message History), as `reason`. Read
    from the body's code, never from the status alone."""

    def __init__(self, path: str, reason: CannotReadReason) -> None:
        super().__init__(path)
        self.reason: CannotReadReason = reason


class Missing(Refused):
    """A 404 that is not 10003: an unknown server or member, or no answer about a room;
    never evidence that a room is gone."""


class Malformed(Refused):
    """A 200 that is not the answer asked for (a field missing, the wrong shape), or a page
    of a listing that contradicts itself: no answer, never a complete one."""


class NonAdvancing(RefusedPage):
    """A message page at or before the last one: the run stops and tries again later."""


type Sleep = Callable[[float], Awaitable[None]]
"""How a client waits out a budget wait or a 429: the real clock's sleep, short in tests."""


async def wall_sleep(seconds: float) -> None:
    """The real clock's sleep."""
    await asyncio.sleep(seconds)


@dataclass
class DiscordClient:
    """Discord for one workspace, through the bot's budget and the run's deadline. `bot` is
    None until `GET /users/@me` answers. `transport` is for tests and the stand-in's launcher
    only; `sleep` waits out a budget wait or a 429 and is short in tests."""

    store: Store
    tenant: TenantId
    token: SecretStr
    deadline: Deadline
    bot: BotId | None = None
    transport: httpx.AsyncBaseTransport | None = None
    sleep: Sleep = wall_sleep
    credential: Fingerprint = field(init=False)
    """The token's fingerprint, the only name its stop is known by."""
    _http: httpx.AsyncClient | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        self.credential = fingerprint(self.token)

    def _client(self) -> httpx.AsyncClient:
        if self._http is None:
            auth = {"Authorization": f"Bot {self.token.get_secret_value()}"}
            self._http = httpx.AsyncClient(
                base_url=DISCORD_API,
                transport=self.transport,
                headers=auth,
                follow_redirects=False,
            )
        return self._http

    async def aclose(self) -> None:
        """Close the connection pool; a transport passed in is its caller's to close."""
        if self._http is not None and self.transport is None:
            await self._http.aclose()
        self._http = None

    async def bot_user_id(self) -> BotId:
        """The bot's own user id, the budget's key: asked outside the budget, once. A stopped
        credential is not asked with; after a failure, nothing is asked until the stored next
        try, which a restart keeps."""
        if self.bot is None:
            after = await self.store.bot_id_wait(self.credential)
            if after is not None:
                raise ContinueAt(after, "unavailable")
            response = await self._send_bot_id()
            if response.status_code == 429:
                # The budget's key is this answer, so no cooldown can be written for it: the
                # run waits it out itself, continuing when Discord said.
                wait = timedelta(seconds=_rate_limited(response).retry_after)
                raise ContinueAt(self.deadline.wall() + wait, "429")
            if response.status_code == 401:
                await self._stop(response.status_code)
            if response.status_code != 200:
                after = await self.store.bot_id_failed(self.credential)
                raise ContinueAt(after, "unavailable")
            self.bot = bot_id(User.model_validate_json(response.content).id)
            await self.store.bot_id_ok(self.credential)
        return self.bot

    async def _send_bot_id(self) -> httpx.Response:
        """`GET /users/@me`; a request that gets no answer counts as a failure of it."""
        try:
            return await self._send("/users/@me", None)
        except ContinueAt as err:
            after = await self.store.bot_id_failed(self.credential)
            raise ContinueAt(after, "unavailable") from err

    async def _stop(self, status: int, bot: BotId | None = None) -> NoReturn:
        """Discord refused the credential: stopped for every client, in a transaction of its
        own, before the refusal is counted on the bot's budget (`bot`, once its id is known).
        A count that fails is logged and the stop stands; either way `CredentialStopped`."""
        await self.store.stop(self.credential, status)
        if bot is not None:
            try:
                await self.store.refusal(self.tenant, bot, status)
            except DBAPIError as err:
                log_failure(log, "data.discord.refusal_not_counted", err, level="warning")
        raise CredentialStopped

    async def get(
        self, path: str, params: Mapping[str, str] | None = None, *, draw: DrawClass = "sync"
    ) -> object:
        """One answer of Discord's, as JSON values."""
        return parsed(path, _OBJECT, await self._body(path, params, draw))

    async def fetch[T: BaseModel](
        self,
        path: str,
        model: type[T],
        params: Mapping[str, str] | None = None,
        *,
        draw: DrawClass = "sync",
    ) -> T:
        """One answer of Discord's, parsed into `model`."""
        return parsed(path, TypeAdapter(model), await self._body(path, params, draw))

    async def fetch_all[T: BaseModel](
        self,
        path: str,
        model: type[T],
        params: Mapping[str, str] | None = None,
        *,
        draw: DrawClass = "sync",
    ) -> tuple[T, ...]:
        """One answer of Discord's that is a list, each item parsed into `model`."""
        adapter = TypeAdapter(tuple[model, ...])
        return parsed(path, adapter, await self._body(path, params, draw))

    async def _body(self, path: str, params: Mapping[str, str] | None, draw: DrawClass) -> bytes:
        bot = await self.bot_user_id()
        route = route_key(path)
        for _ in range(_TRIES):
            await self._take(bot, draw, route)
            response = await self._send(path, params)
            if response.status_code == 429:
                await self._limited(bot, route, response)
                continue
            return await self._answer(bot, path, response)
        raise ContinueAt(self.deadline.wall() + _LATER, "429")

    async def _take(self, bot: BotId, draw: DrawClass, route: str) -> None:
        """A token from the budget, waiting as the deadline allows."""
        while True:
            try:
                drawn = await self.store.draw(
                    self.tenant, bot, draw, route=route, credential=self.credential
                )
            except DBAPIError as err:
                raise ContinueAt(self.deadline.wall(), "unavailable") from err
            if not isinstance(drawn, Wait):
                return
            self.deadline.allow_wait(drawn.seconds, "budget")
            await self.sleep(drawn.seconds)

    async def _send(self, path: str, params: Mapping[str, str] | None) -> httpx.Response:
        try:
            return await self._client().get(
                path, params=params, timeout=self.deadline.http_timeout()
            )
        except httpx.TimeoutException as err:
            raise ContinueAt(self.deadline.wall(), "request_timeout") from err
        except httpx.TransportError as err:
            raise ContinueAt(self.deadline.wall() + _LATER, "unavailable") from err

    async def _limited(self, bot: BotId, route: str, response: httpx.Response) -> None:
        """A 429: its cooldown for every taker, global when Discord says so, else on the
        route. The next take waits it out."""
        body = _rate_limited(response)
        whole = body.global_ or response.headers.get("X-RateLimit-Scope") == "global"
        seconds = body.retry_after
        await self.store.cool(self.tenant, bot, on="global" if whole else route, seconds=seconds)
        await self.store.refusal(self.tenant, bot, 429)

    async def _answer(self, bot: BotId, path: str, response: httpx.Response) -> bytes:
        status = response.status_code
        if 200 <= status < 300:
            return response.content
        if status == 401:
            await self._stop(status, bot)
        if status == 403:
            await self.store.refusal(self.tenant, bot, status)
        error = refusal(path, response)
        if error is not None:
            raise error
        raise ContinueAt(self.deadline.wall() + _LATER, "unavailable")


def refusal(path: str, response: httpx.Response) -> Refused | Gone | None:
    """What a 403 or a 404 says, read from its body: no access is 50001 or 50013, gone is
    10003 only, any other is an ordinary refusal. None for any other answer."""
    if response.status_code == 403:
        reason = NO_ACCESS.get(_code(response))
        return Refused(path) if reason is None else NoAccess(path, reason)
    if response.status_code == 404:
        return Gone(path) if _code(response) == UNKNOWN_CHANNEL else Missing(path)
    return None


def _rate_limited(response: httpx.Response) -> RateLimited:
    """A 429's body; Discord's default wait when it cannot be read. Never less than none."""
    try:
        body = RateLimited.model_validate_json(response.content)
    except ValidationError:
        body = RateLimited()
    return body.model_copy(update={"retry_after": max(body.retry_after, 0.0)})


def parsed[T](path: str, adapter: TypeAdapter[T], body: bytes) -> T:
    """A 200's body as `adapter` reads it: one that lacks what was asked for is `Malformed`."""
    try:
        return adapter.validate_json(body)
    except ValidationError as err:
        raise Malformed(path) from err


def _code(response: httpx.Response) -> int:
    try:
        return ErrorBody.model_validate_json(response.content).code
    except ValidationError:
        return 0


def planning_client(
    store: Store,
    tenant: TenantId,
    token: SecretStr,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    sleep: Sleep = wall_sleep,
) -> DiscordClient:
    """The client of `daimon sources start`: no source and no lease, the same feature check,
    budget and a deadline as long as a run's."""
    deadline = Deadline(RUN_BUDGET, wall=lambda: datetime.now(UTC))
    return DiscordClient(store, tenant, token, deadline, transport=transport, sleep=sleep)
