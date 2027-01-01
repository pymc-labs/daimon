"""Bind the signed caller's content mark before the ASGI framework runs."""

from __future__ import annotations

import asyncio
from collections.abc import Collection
from typing import Final, cast

import jwt
from daimon.core.content_free_logs import marked
from daimon.core.mcp_auth import CONTENT_FREE_CLAIM
from daimon.core.tool_safety import UNLISTED_TOOL
from daimon.core.workflows.tool_declarations import CLOSED_TOOLS
from starlette.applications import Starlette
from starlette.datastructures import State
from starlette.routing import Match, Mount, Route, WebSocketRoute
from starlette.types import Receive, Scope, Send

REPLY_MARK_SCOPE = "daimon.content_free_reply"

#: The tools a content-free credential may call, by the name it calls them.
CLOSED_TOOL_NAMES: Final = frozenset(tool.partition("/")[2] for tool in CLOSED_TOOLS)

_NO_DECIDING_TOOL = (
    "The mail decision runs only on the managed-agents path, which offers only "
    "its two mail tools on /mcp; it cannot call this route."
)
# Every mounted route is classified here. Unknown routes are treated as token
# routes at runtime and must be added to this list before a test can pass.
ROUTE_CREDENTIALS: dict[str, tuple[str, str]] = {
    "/mcp": ("token", "The mail tool server accepts the signed step token."),
    "/bundles": ("token", "Bundle uploads read the bearer and refuse a signed step token."),
    "/mcp-identity/{name}": (
        "token",
        "Identity relay reads the bearer and refuses a signed step token.",
    ),
    "/mcp-identity/{name}/": (
        "token",
        "Identity relay reads the bearer and refuses a signed step token.",
    ),
    "/mcp/connectors/{server_key}": (
        "token",
        "Connector relay reads the bearer and refuses a signed step token.",
    ),
    "/billing/checkout": ("token", "Checkout reads the bearer and refuses a signed step token."),
    "/web/daimon-face.png": ("never", _NO_DECIDING_TOOL),
    "/web": ("never", _NO_DECIDING_TOOL),
    "/uploads/{token}": ("never", _NO_DECIDING_TOOL),
    "/helper-files/{token}/{name}": ("never", _NO_DECIDING_TOOL),
    "/skill-files/{token}": ("never", _NO_DECIDING_TOOL),
    "/coding-keys/claim": ("never", _NO_DECIDING_TOOL),
    "/healthz": ("never", _NO_DECIDING_TOOL),
    "/github/mcp": ("never", _NO_DECIDING_TOOL),
    "/eval-mcp/{item}/{server}": ("never", _NO_DECIDING_TOOL),
    "/readyz": ("never", _NO_DECIDING_TOOL),
    "/avatars/{token}/{sha12}.png": ("never", _NO_DECIDING_TOOL),
    "/webhooks/stripe": ("never", _NO_DECIDING_TOOL),
    "/billing/success": ("never", _NO_DECIDING_TOOL),
    "/billing/cancel": ("never", _NO_DECIDING_TOOL),
    "/oauth/slack/install": ("never", _NO_DECIDING_TOOL),
    "/oauth/slack/callback": ("never", _NO_DECIDING_TOOL),
    "/oauth/slack/connect": ("never", _NO_DECIDING_TOOL),
    "/slack/file/{token}": ("never", _NO_DECIDING_TOOL),
    "/oauth/mcp/start": ("never", _NO_DECIDING_TOOL),
    "/oauth/mcp/callback": ("never", _NO_DECIDING_TOOL),
    "/oauth/microsoft/start": ("never", _NO_DECIDING_TOOL),
    "/oauth/microsoft/callback": ("never", _NO_DECIDING_TOOL),
    "/oauth/github/connect/{token}": ("never", _NO_DECIDING_TOOL),
    "/oauth/github/callback": ("never", _NO_DECIDING_TOOL),
    "/oauth/github/setup": ("never", _NO_DECIDING_TOOL),
    "/oauth/github/confirm": ("never", _NO_DECIDING_TOOL),
    "/oauth/github/link/platform-callback": ("never", _NO_DECIDING_TOOL),
    "/oauth/github/link/{token}": ("never", _NO_DECIDING_TOOL),
    "/webhooks/github": ("never", _NO_DECIDING_TOOL),
    "/discord": ("never", _NO_DECIDING_TOOL),
    "/slack": ("never", _NO_DECIDING_TOOL),
    "/.well-known/oauth-authorization-server/discord": ("never", _NO_DECIDING_TOOL),
    "/.well-known/oauth-authorization-server/slack": ("never", _NO_DECIDING_TOOL),
    "/.well-known/oauth-protected-resource/discord/mcp": ("never", _NO_DECIDING_TOOL),
    "/.well-known/oauth-protected-resource/slack/mcp": ("never", _NO_DECIDING_TOOL),
    "/.well-known/openid-configuration/discord": ("never", _NO_DECIDING_TOOL),
    "/.well-known/openid-configuration/slack": ("never", _NO_DECIDING_TOOL),
}


def own_tool_names(listed: Collection[str]) -> Collection[str]:
    """The names a content-free credential may call: what its running step lists of a company
    server's (`listed`), or with none the declared ones of Daimon's own."""
    return listed or CLOSED_TOOL_NAMES


def kept_tool_name(
    name: str, *, method: str | None, content_free: bool, listed: Collection[str] = ()
) -> str:
    """The tool name a record, log line or label may keep. The model chooses the name it
    calls, and a content-free one has read the mail: its call keeps only one of
    `own_tool_names`. A listing's name is Daimon's own."""
    if not content_free or method == "tools/list" or name in own_tool_names(listed):
        return name
    return UNLISTED_TOOL


class ContentFreeRequestError(Exception):
    """Fixed error crossing out of a marked request."""


def _signal_only(error: BaseException) -> bool:
    if isinstance(error, BaseExceptionGroup):
        leaves = cast("tuple[BaseException, ...]", error.exceptions)  # pyright: ignore[reportUnknownMemberType]
        return all(_signal_only(leaf) for leaf in leaves)
    return isinstance(error, (asyncio.CancelledError, SystemExit, KeyboardInterrupt))


class ContentFreeRequest:
    """The outermost request boundary; no body or tool name is inspected.

    An unreadable bearer is marked because its claims cannot prove it is ordinary.
    The context stays bound through framework error handling. An escaping
    Exception is replaced with its class after the marked context ends.
    """

    def __init__(self, app: Starlette, *, secret: bytes | None) -> None:
        self.app = app
        self.secret = secret

    def __getattr__(self, name: str) -> object:
        # Preserve the Starlette app's routes, state and lifespan interface.
        return getattr(self.app, name)

    @property
    def state(self) -> State:
        return self.app.state

    def _caller_marks(self, scope: Scope) -> tuple[bool, bool]:
        """Return the conservative log mark and the verified signed reply mark."""
        if scope["type"] not in ("http", "websocket"):
            return False, False
        for route in self.app.routes:
            match, _ = route.matches(scope)
            if match in (Match.FULL, Match.PARTIAL):
                path = route.path if isinstance(route, (Route, Mount, WebSocketRoute)) else ""
                if ROUTE_CREDENTIALS.get(path, ("token", "unclassified"))[0] == "never":
                    return False, False
                break
        bearer = next(
            (value for key, value in scope.get("headers", []) if key.lower() == b"authorization"),
            None,
        )
        if bearer is None:
            return False, False
        prefix, _, token = bearer.partition(b" ")
        if prefix.lower() != b"bearer" or not token or self.secret is None:
            return True, False
        try:
            claims = jwt.decode(token.decode("ascii"), self.secret, algorithms=["HS256"])
        except (UnicodeError, jwt.PyJWTError):
            return True, False
        signed_mark = claims.get(CONTENT_FREE_CLAIM) is True
        return signed_mark, signed_mark

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        log_mark, reply_mark = self._caller_marks(scope)
        scope[REPLY_MARK_SCOPE] = reply_mark
        if log_mark:
            original_class: str | None = None
            with marked():
                try:
                    await self.app(scope, receive, send)
                except BaseException as exc:
                    if _signal_only(exc):
                        raise
                    original_class = exc.__class__.__name__
            if original_class is not None:
                raise ContentFreeRequestError(original_class)
        else:
            await self.app(scope, receive, send)
