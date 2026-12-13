"""The HTTP boundary every built-in integration calls its vendor through (`send`).

One client per call, no retry and no cache. `TRANSPORT` is httpx's own in production; a
test sets a fake there, and the integrations' tests refuse any request they did not fake,
so no test reaches a vendor.

- A saved key never leaves in a result or an error. The answer's text has it replaced
  before anything reads it, and `Reply.data` replaces it again in the decoded JSON, where
  an escaped copy turns back into the key. Vendor text for a person goes through `plain`,
  which hides the key before it normalises and clips.
- An answer is read as a stream and stopped at `LIMIT` decoded bytes: a larger one is
  refused (`too_large`) without being held in memory.
- A call that got no answer, or an answer too large to read, is refused here in a person's
  words. For a write, the person hears that Daimon can't tell whether it was done, and the
  integration's `check` tells the agent how to find out.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, cast

import httpx
from daimon.adapters.mcp.tools.integrations._host import refusal
from fastmcp.exceptions import ToolError

TRANSPORT: httpx.AsyncBaseTransport | None = None
"""None: httpx's own transport. Tests set a fake (`httpx.MockTransport`)."""

TIMEOUT: Final = httpx.Timeout(30.0)
HIDDEN: Final = "[hidden]"
LIMIT: Final = 2_000_000
"""The most decoded bytes of one answer Daimon reads."""


class Unreadable(ValueError):
    """The answer is not the JSON the integration expects."""


@dataclass(frozen=True)
class Reply:
    """A vendor's answer, read within `LIMIT`, with the key already hidden in `text`."""

    status: int
    headers: httpx.Headers
    text: str
    secret: str

    def data(self) -> object:
        """The decoded JSON, with the key hidden in every string; `Unreadable` if none."""
        try:
            return redact(cast(object, json.loads(self.text)), self.secret)
        except ValueError:
            raise Unreadable from None


def client(base_url: str) -> httpx.AsyncClient:
    """A client for one vendor call. Redirects are not followed: a key never goes to
    another host."""
    return httpx.AsyncClient(
        base_url=base_url, timeout=TIMEOUT, transport=TRANSPORT, follow_redirects=False
    )


async def send(
    vendor: str,
    base_url: str,
    method: str,
    path: str,
    *,
    secret: str,
    check: str,
    headers: Mapping[str, str] | None = None,
    params: Mapping[str, str | int] | None = None,
    body: Mapping[str, object] | None = None,
) -> Reply:
    """One call to `vendor`. `check` is what the agent does before a write is tried again
    after an answer that says nothing (a tool that shows whether it was done)."""
    write = method.upper() != "GET"
    try:
        async with (
            client(base_url) as http,
            http.stream(
                method,
                path,
                params=dict(params) if params else None,
                json=dict(body) if body is not None else None,
                headers=dict(headers or {}),
            ) as response,
        ):
            read = bytearray()
            async for chunk in response.aiter_bytes():
                read += chunk
                if len(read) > LIMIT:
                    raise ToolError(too_large(vendor, write, check))
            text = bytes(read).decode(response.encoding or "utf-8", errors="replace")
    except httpx.TimeoutException:
        raise ToolError(unanswered(write, check, f"{vendor} took too long to answer")) from None
    except httpx.HTTPError:
        raise ToolError(unanswered(write, check, f"{vendor} didn't answer")) from None
    return Reply(response.status_code, response.headers, hide(text, secret), secret)


def unanswered(write: bool, check: str, what: str) -> str:
    if not write:
        return f"{what}. Try again in a minute."
    return refusal(f"{what}, so Daimon can't tell whether it was done.", agent=check)


def too_large(vendor: str, write: bool, check: str) -> str:
    what = f"{vendor} sent back more than Daimon reads at once"
    if not write:
        return f"{what}. Ask for less: a shorter period, fewer groups or a smaller page."
    return refusal(f"{what}, so Daimon can't tell whether it was done.", agent=check)


def unreadable(vendor: str, write: bool, check: str) -> str:
    what = f"{vendor} sent an answer Daimon couldn't read"
    if not write:
        return f"{what}. Try again in a minute."
    return refusal(f"{what}, so Daimon can't tell whether it was done.", agent=check)


def hide(text: str, secret: str) -> str:
    """`text` with `secret` replaced."""
    return text.replace(secret, HIDDEN) if secret else text


def plain(value: object, secret: str, limit: int) -> str:
    """Vendor text for a person: the key hidden first, then on one line, then clipped, so
    no part of the key is left at the clip."""
    text = " ".join(hide(str(value), secret).split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def redact(value: object, secret: str) -> object:
    """`value` (decoded JSON) with `secret` taken out of every string in it."""
    if not secret:
        return value
    if isinstance(value, str):
        return value.replace(secret, HIDDEN)
    if isinstance(value, list):
        return [redact(item, secret) for item in cast(list[object], value)]
    if isinstance(value, dict):
        return {
            redact(k, secret): redact(v, secret)
            for k, v in cast(dict[object, object], value).items()
        }
    return value


__all__ = [
    "HIDDEN",
    "LIMIT",
    "TRANSPORT",
    "Reply",
    "Unreadable",
    "client",
    "hide",
    "plain",
    "redact",
    "send",
    "too_large",
    "unanswered",
    "unreadable",
]
