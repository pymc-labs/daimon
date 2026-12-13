"""LinkedIn's REST API with the page's grant, through the shared boundary (`_vendor.send`).

Headers, paths and error codes follow LinkedIn's Posts API
(https://learn.microsoft.com/en-us/linkedin/marketing/community-management/shares/posts-api,
version li-lms-2026-11, read 2026-12-13). One call, and one more only after a 401, which
changed nothing, once the grant is renewed. An answer counts only with the status LinkedIn
documents for that call (`call`'s `expect`). Daimon never sends a write again on its own
after an answer that doesn't say whether it was done: LinkedIn gives a new post no key that
would make a second send harmless.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Final, cast
from urllib.parse import parse_qs, urlsplit

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _host, _vendor
from daimon.adapters.mcp.tools.integrations.linkedin import auth
from fastmcp.exceptions import ToolError

BASE: Final = "https://api.linkedin.com/rest"
VERSION: Final = "202611"
"""`Linkedin-Version`, YYYYMM: the documentation version above."""
CHECK: Final = (
    "look at the page's posts with linkedin_posts before anything else, and never send a "
    "post again before you have looked."
)
FIND: Final = "get the post's id from linkedin_posts first."
_REASON_MAX: Final = 200


@dataclass(frozen=True)
class Page:
    """One page of a LinkedIn list: its elements, and where the next page starts (None when
    LinkedIn says there is none). `known` is False when LinkedIn sent no paging to say."""

    elements: list[dict[str, object]]
    next_start: int | None
    known: bool


async def call(
    runtime: McpRuntime,
    use: _host.Use,
    method: str,
    path: str,
    *,
    expect: int = 200,
    restli: str | None = None,
    body: Mapping[str, object] | None = None,
) -> _vendor.Reply:
    """One LinkedIn call: its answer when it has `expect`, the status LinkedIn documents
    for the call (200 for a read, 201 for a new post, 204 for a change or a delete), or a
    `ToolError` in plain words. Any other answer under 400, a redirect included, is refused
    as one Daimon couldn't read: for a write, Daimon can't tell whether it was done. `path`
    is sent as written, after `BASE`."""
    write = method.upper() != "GET"
    saved, values = await auth.current(runtime, use)
    reply = await _send(values, method, path, restli, body)
    if reply.status == 401 and values.get("refresh_token") is not None:
        _, values = await auth.renew(runtime, use, saved)
        reply = await _send(values, method, path, restli, body)
    if reply.status == expect:
        return reply
    if reply.status < 400:
        raise ToolError(_vendor.unreadable(auth.NAME, write, CHECK))
    raise ToolError(
        _vendor.refused(
            auth.NAME, reply.status, _reason(reply), write=write, check=CHECK,
            signed_in="sign-in", find=FIND,
        )
    )  # fmt: skip


async def _send(
    values: Mapping[str, Any],
    method: str,
    path: str,
    restli: str | None,
    body: Mapping[str, object] | None,
) -> _vendor.Reply:
    headers = {
        "Authorization": f"Bearer {values['access_token']}",
        "Linkedin-Version": VERSION,
        "X-Restli-Protocol-Version": "2.0.0",
        **({"X-RestLi-Method": restli} if restli else {}),
    }
    return await _vendor.send(
        auth.NAME, BASE, method, path,
        secret=auth.secrets(values), check=CHECK, headers=headers, body=body,
    )  # fmt: skip


def _reason(reply: _vendor.Reply) -> str | None:
    """LinkedIn's own `message`, the grant hidden first."""
    body = _object(reply)
    said = body.get("message") if body else None
    return _vendor.plain(said, reply.secret, _REASON_MAX) if isinstance(said, str) else None


def _object(reply: _vendor.Reply) -> dict[str, object] | None:
    try:
        data = reply.data()
    except _vendor.Unreadable:
        return None
    return cast(dict[str, object], data) if isinstance(data, dict) else None


def one(reply: _vendor.Reply) -> dict[str, object]:
    """The answer as one object (a post)."""
    body = _object(reply)
    if body is None:
        raise ToolError(_vendor.unreadable(auth.NAME, False, ""))
    return body


async def company(runtime: McpRuntime, use: _host.Use) -> str:
    """The connected page's name as LinkedIn has it (`localizedName`), from the lookup that
    needs no admin role (Organization Lookup, `organizationsLookup?ids=List(<id>)`:
    https://learn.microsoft.com/en-us/linkedin/marketing/community-management/organizations/organization-lookup-api)."""
    number = auth.organization(use.key.values).rsplit(":", 1)[1]
    body = one(await call(runtime, use, "GET", f"/organizationsLookup?ids=List({number})"))
    results = body.get("results")
    found = cast(dict[str, object], results).get(number) if isinstance(results, dict) else None
    named = cast(dict[str, object], found).get("localizedName") if isinstance(found, dict) else None
    if not isinstance(named, str) or not named.strip():
        raise ToolError(_vendor.unreadable(auth.NAME, False, ""))
    return _vendor.plain(named, (), 200)


def page(reply: _vendor.Reply) -> Page:
    """The answer's `elements`, and the next page from `paging.links`: LinkedIn may send
    fewer than `count` with more to come, and names the next page only by its link."""
    body = one(reply)
    found = body.get("elements")
    items = cast(list[object], found) if isinstance(found, list) else None
    if items is None or not all(isinstance(e, dict) for e in items):
        raise ToolError(_vendor.unreadable(auth.NAME, False, ""))
    paging = body.get("paging")
    if not isinstance(paging, dict):
        return Page(cast(list[dict[str, object]], items), None, known=False)
    links = cast(dict[str, object], paging).get("links")
    following = [
        cast(dict[str, object], link).get("href")
        for link in (cast(list[object], links) if isinstance(links, list) else [])
        if isinstance(link, dict) and cast(dict[str, object], link).get("rel") == "next"
    ]
    if not following:
        return Page(cast(list[dict[str, object]], items), None, known=isinstance(links, list))
    starts = parse_qs(urlsplit(str(following[0])).query).get("start", [])
    start = starts[0] if starts else ""
    if not start.isdigit():
        raise ToolError(_vendor.unreadable(auth.NAME, False, ""))
    return Page(cast(list[dict[str, object]], items), int(start), known=True)


__all__ = ["BASE", "CHECK", "FIND", "Page", "call", "company", "one", "page"]
