"""Google site statistics' access: a Google access token for the site statistics service
account, asked for as that account, with no key held anywhere.

Daimon's own runtime identity, from the metadata server, holds the Service Account Token
Creator role on the account, and IAM Credentials `generateAccessToken` returns the
account's own token with the read-only Analytics and Search Console scopes
(`google_access.own_token`). Nothing is signed and no person's token is used.

Google authorizes Daimon's identity, not a workspace, so a workspace must not choose which
account Daimon reads as. The operator binds each workspace to the accounts it may use
(`Settings.site_stats_accounts`). The account a workspace's saved connection names is used
only when that binding lists it for the workspace; the check comes before any token is
asked for and before a kept one is used.

`token` is the one way in:

- `NOT_SET_UP` when the saved values name no service account: nothing is asked of Google.
- `NOT_ALLOWED` when the operator's binding doesn't list the account for the workspace, or
  can't be read: nothing is asked of Google.
- A token otherwise, kept until five minutes before it expires and handed out only with at
  least five minutes left.
- `NoToken` when Google won't give one: no runtime identity (Daimon isn't running on Google
  Cloud), the role missing on the account, or no answer. Its `code` names the step for a
  log line; no token or address is in it.

Requests go only to Google's fixed hosts: the metadata server and IAM Credentials. The
caller passes the transport its own Google calls use (`transport`), so a test that fakes
those fakes these too and nothing reaches Google.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable, Collection, Mapping
from typing import Final, Literal

import httpx
from daimon.core import google_access
from daimon.core.config import GOOGLE_SERVICE_ACCOUNT
from daimon.core.google_access import NoToken

NOT_SET_UP: Final = "not_set_up"
NOT_ALLOWED: Final = "not_allowed"
SERVICE_ACCOUNT: Final = re.compile(GOOGLE_SERVICE_ACCOUNT.removeprefix("^").removesuffix("$"))

Binding = Callable[[], Mapping[uuid.UUID, Collection[str]]]
"""The operator's accounts by workspace, read when called (`Settings.site_stats_accounts`);
may raise when it can't be read."""


def account(values: Mapping[str, object]) -> str | None:
    """The service account the saved values name, when it has a service account's shape."""
    found = values.get("account")
    if not isinstance(found, str):
        return None
    found = found.strip().lower()
    return found if SERVICE_ACCOUNT.fullmatch(found) else None


async def token(
    values: Mapping[str, object],
    *,
    tenant_id: uuid.UUID,
    binding: Binding,
    transport: httpx.AsyncBaseTransport | None = None,
) -> str | Literal["not_set_up", "not_allowed"]:
    """The site statistics account's own token for workspace `tenant_id`, `NOT_SET_UP` or
    `NOT_ALLOWED`; `NoToken` when Google gives none."""
    found = account(values)
    if found is None:
        return NOT_SET_UP
    got = await google_access.own_token(
        found, tenant_id=tenant_id, binding=binding, transport=transport
    )
    return NOT_ALLOWED if got is None else got


def forget(
    values: Mapping[str, object], *, transport: httpx.AsyncBaseTransport | None = None
) -> None:
    """Drop the kept token for the account the values name: Google just refused it."""
    if (found := account(values)) is not None:
        google_access.forget(account=found, transport=transport)


__all__ = [
    "NOT_ALLOWED",
    "NOT_SET_UP",
    "SERVICE_ACCOUNT",
    "Binding",
    "NoToken",
    "account",
    "forget",
    "token",
]
