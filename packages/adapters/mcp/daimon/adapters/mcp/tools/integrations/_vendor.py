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
- A vendor gets only the headers its integration sets and httpx's own: the trace headers a
  traced process adds to every call (`TRACE_HEADERS`) are taken off before it is sent.
- A call that got no answer, or an answer too large to read, is refused here in a person's
  words. For a write, the person hears that Daimon can't tell whether it was done, and the
  integration's `check` tells the agent how to find out.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, cast

import httpx
from daimon.adapters.mcp.tools.integrations._host import refusal
from fastmcp.exceptions import ToolError

TRANSPORT: httpx.AsyncBaseTransport | None = None
"""None: httpx's own transport. Tests set a fake (`httpx.MockTransport`)."""

TIMEOUT: Final = httpx.Timeout(30.0)
HIDDEN: Final = "[hidden]"
LIMIT: Final = 2_000_000
"""The most decoded bytes of one answer Daimon reads."""
TRACE_HEADERS: Final = ("sentry-trace", "baggage", "traceparent", "tracestate")
"""Headers tracing adds to every outgoing call (Sentry's httpx integration adds the first
two, with the deployment's environment and release): never sent to a vendor."""


class Unreadable(ValueError):
    """The answer is not the JSON the integration expects."""


Secret = str | Sequence[str]
"""One saved secret, or every secret a call carries (a token, a client secret)."""


@dataclass(frozen=True)
class Reply:
    """A vendor's answer, read within `LIMIT`, with the key already hidden in `text`."""

    status: int
    headers: httpx.Headers
    text: str
    secret: Secret

    def data(self) -> object:
        """The decoded JSON, with the key hidden in every string; `Unreadable` if none."""
        try:
            return redact(cast(object, json.loads(self.text)), self.secret)
        except ValueError:
            raise Unreadable from None


async def _untraced(request: httpx.Request) -> None:
    """Takes the trace headers off a request after tracing added them, just before it goes."""
    for name in TRACE_HEADERS:
        request.headers.pop(name, None)


def client(base_url: str) -> httpx.AsyncClient:
    """A client for one vendor call. Redirects are not followed: a key never goes to
    another host. No trace header goes with it (`TRACE_HEADERS`)."""
    return httpx.AsyncClient(
        base_url=base_url,
        timeout=TIMEOUT,
        transport=TRANSPORT,
        follow_redirects=False,
        event_hooks={"request": [_untraced]},
    )


async def send(
    vendor: str,
    base_url: str,
    method: str,
    path: str,
    *,
    secret: Secret,
    check: str,
    headers: Mapping[str, str] | None = None,
    params: Mapping[str, str | int | Sequence[str]] | None = None,
    body: Mapping[str, object] | None = None,
    form: Mapping[str, str] | None = None,
    write: bool | None = None,
) -> Reply:
    """One call to `vendor`. `check` is what the agent does before a write is tried again
    after an answer that says nothing (a tool that shows whether it was done). A call is a
    write unless it is a GET; `write=False` says a POST changes nothing at the vendor (a
    token's renewal)."""
    write = method.upper() != "GET" if write is None else write
    try:
        async with (
            client(base_url) as http,
            http.stream(
                method,
                path,
                params=cast("dict[str, Any]", dict(params)) if params else None,
                json=dict(body) if body is not None else None,
                data=dict(form) if form is not None else None,
                headers=dict(headers or {}),
            ) as response,
        ):
            read = bytearray()
            async for chunk in response.aiter_bytes():
                read += chunk
                if len(read) > LIMIT:
                    raise ToolError(too_large(vendor, write, check))
            text = bytes(read).decode(response.encoding or "utf-8", errors="replace")
    except httpx.InvalidURL:  # a vendor's cursor too long to send: not an `HTTPError`
        raise ToolError(unreadable(vendor, write, check)) from None
    except httpx.TimeoutException:
        raise ToolError(unanswered(write, check, f"{vendor} took too long to answer")) from None
    except httpx.HTTPError:
        raise ToolError(unanswered(write, check, f"{vendor} didn't answer")) from None
    return Reply(response.status_code, response.headers, hide(text, secret), secret)


def refused(
    vendor: str,
    status: int,
    reason: str | None,
    *,
    write: bool,
    check: str,
    signed_in: str = "key",
    find: str | None = None,
    wait: str | None = None,
) -> str:
    """A vendor's refusal (`status` 400 or more) in a person's words. `reason` is the
    vendor's own, already through `plain`; `signed_in` names what Daimon used ("key",
    "sign-in"); `find` tells the agent where a right id comes from; `wait` is when to try
    again after a 429, as the vendor says it ("Try again tomorrow.")."""
    why = f": {reason.rstrip('.')}" if reason else ""
    nothing = " Nothing was changed." if write else ""
    if status == 401:
        return (
            f"{vendor} refused Daimon's saved {signed_in}{why}. Ask an admin to connect "
            f"{vendor} again."
        )
    if status == 403:
        return (
            f"{vendor} doesn't allow this with the saved {signed_in}{why}.{nothing} Ask an "
            f"admin to check what it may do."
        )
    if status == 404:
        return refusal(f"{vendor} has nothing by that id{why}.{nothing}", agent=find)
    if status == 429:
        again = wait or "Try again in a few minutes."
        return f"{vendor} is limiting calls right now.{nothing} {again}"
    if status >= 500:
        if write:
            return refusal(
                f"{vendor} had a problem{why}, so Daimon can't tell whether it was done.",
                agent=check,
            )
        return f"{vendor} had a problem{why}. Try again in a minute."
    return f"{vendor} refused this{why}.{nothing} Change what {vendor} names, then try again."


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


def _each(secret: Secret) -> list[str]:
    """Every secret, longest first, so one inside another is hidden whole."""
    found = [secret] if isinstance(secret, str) else list(secret)
    return sorted((s for s in found if s), key=len, reverse=True)


def hide(text: str, secret: Secret) -> str:
    """`text` with every secret replaced."""
    for one in _each(secret):
        text = text.replace(one, HIDDEN)
    return text


def plain(value: object, secret: Secret, limit: int) -> str:
    """Vendor text for a person: the key hidden first, then on one line, then clipped, so
    no part of the key is left at the clip."""
    text = " ".join(hide(str(value), secret).split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def redact(value: object, secret: Secret) -> object:
    """`value` (decoded JSON) with every secret taken out of every string in it."""
    if not _each(secret):
        return value
    if isinstance(value, str):
        return hide(value, secret)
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
    "Secret",
    "Unreadable",
    "client",
    "hide",
    "plain",
    "redact",
    "refused",
    "send",
    "too_large",
    "unanswered",
    "unreadable",
]
