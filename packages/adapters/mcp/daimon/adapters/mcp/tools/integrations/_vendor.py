"""The HTTP boundary every built-in integration calls its vendor through (`send`): core's
(`daimon.core.vendor_calls`), on this module's `TRANSPORT` and `LIMIT`, with its refusals
as the tool's error (`ToolError`). Every rule of the boundary (no redirects, no trace
headers, the key hidden in everything read, the limit on an answer) is core's; this module
holds no copy of any.

`TRANSPORT` is httpx's own in production; a test sets a fake there, and the integrations'
tests refuse any request they did not fake, so no test reaches a vendor. `boundary` is the
same call for core code an integration hands it to (a token's renewal, `token_renewal`);
`transport` is the transport for core code that calls a vendor itself (the site statistics
account's token from Google, `site_stats_token`), so a test's fake covers it too.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager

import httpx
from daimon.core import vendor_calls
from daimon.core.vendor_calls import (
    HIDDEN,
    TRACE_HEADERS,
    Refused,
    Reply,
    Secret,
    Unreadable,
    hide,
    plain,
    redact,
    refused,
    too_large,
    unanswered,
    unreadable,
)
from fastmcp.exceptions import ToolError

TRANSPORT: httpx.AsyncBaseTransport | None = None
"""None: httpx's own transport. Tests set a fake (`httpx.MockTransport`)."""
LIMIT: int = vendor_calls.LIMIT
"""The most decoded bytes of one answer Daimon reads."""


@contextmanager
def told() -> Iterator[None]:
    """A refusal from core (`vendor_calls.Refused`) becomes the tool's error, its text
    unchanged."""
    try:
        yield
    except Refused as refusal:
        raise ToolError(str(refusal)) from None


def transport() -> httpx.AsyncBaseTransport | None:
    """This module's `TRANSPORT`, read when called, for core code that makes its own calls
    on an integration's behalf (`site_stats_token`)."""
    return TRANSPORT


async def boundary(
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
    """`vendor_calls.send` on this module's `TRANSPORT` and `LIMIT`, read when called; its
    refusals stay core's (`Refused`), for core code that handles them (a renewal)."""
    return await vendor_calls.send(
        vendor, base_url, method, path,
        secret=secret, check=check, headers=headers, params=params, body=body, form=form,
        write=write, transport=TRANSPORT, limit=LIMIT,
    )  # fmt: skip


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
    """One call to `vendor` (`vendor_calls.send`), a refusal as the tool's error."""
    with told():
        return await boundary(
            vendor, base_url, method, path,
            secret=secret, check=check, headers=headers, params=params, body=body,
            form=form, write=write,
        )  # fmt: skip


__all__ = [
    "HIDDEN",
    "LIMIT",
    "TRACE_HEADERS",
    "TRANSPORT",
    "Refused",
    "Reply",
    "Secret",
    "Unreadable",
    "boundary",
    "hide",
    "plain",
    "redact",
    "refused",
    "send",
    "told",
    "too_large",
    "transport",
    "unanswered",
    "unreadable",
]
