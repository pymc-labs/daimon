"""Google site statistics' access: a Google access token for the site statistics service
account, asked for as that account, with no key held anywhere.

Daimon's own runtime identity, from the metadata server, holds the Service Account Token
Creator role on the account, and IAM Credentials `generateAccessToken` returns the
account's own token with the read-only Analytics and Search Console scopes
(`google_iam_signer`, use `site_stats`). Nothing is signed and no person's token is used.

Google authorizes Daimon's identity, not a workspace, so a workspace must not choose which
account Daimon reads as. The operator binds each workspace to the accounts it may use
(`Settings.site_stats_accounts`). The account a workspace's saved connection names is used
only when that binding lists it for the workspace; the check comes before any token is
asked for and before a kept one is used.

`token` is the one way in:

- `NOT_SET_UP` when the saved values name no service account: nothing is asked of Google.
- `NOT_ALLOWED` when the operator's binding doesn't list the account for the workspace, or
  can't be read: nothing is asked of Google.
- A token otherwise, kept until five minutes before it expires.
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
from typing import Final, Literal, cast

import httpx
import structlog
from daimon.core.config import GOOGLE_SERVICE_ACCOUNT
from daimon.core.google_iam_signer import Account, AuthError, GoogleIamSigner

logger = structlog.get_logger()

USE: Final = "site_stats"
"""`google_iam_signer`'s use: the read-only Analytics and Search Console scopes."""
NOT_SET_UP: Final = "not_set_up"
NOT_ALLOWED: Final = "not_allowed"
SERVICE_ACCOUNT: Final = re.compile(GOOGLE_SERVICE_ACCOUNT.removeprefix("^").removesuffix("$"))

Binding = Callable[[], Mapping[uuid.UUID, Collection[str]]]
"""The operator's accounts by workspace, read when called (`Settings.site_stats_accounts`);
may raise when it can't be read."""

_made: list[tuple[httpx.AsyncBaseTransport | None, GoogleIamSigner]] = []
"""The process's one token keeper and the transport it was made for."""


class NoToken(Exception):
    """Google gave no token; `code` names the step, for a log line."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def account(values: Mapping[str, object]) -> str | None:
    """The service account the saved values name, when it has a service account's shape."""
    found = values.get("account")
    if not isinstance(found, str):
        return None
    found = found.strip().lower()
    return found if SERVICE_ACCOUNT.fullmatch(found) else None


def allowed(binding: Binding, tenant_id: uuid.UUID, found: str) -> bool:
    """Whether the operator lets workspace `tenant_id` read as `found`; False when the
    binding can't be read."""
    try:
        listed = cast(Collection[object], binding().get(tenant_id, ()))
        return any(isinstance(a, str) and a.strip().lower() == found for a in listed)
    except Exception as failed:  # any failure to read the binding denies
        logger.warning("site_stats.binding_unreadable", error=type(failed).__name__)
        return False


def _keeper(transport: httpx.AsyncBaseTransport | None) -> GoogleIamSigner:
    """One token keeper for the process, so a token is kept between calls; a new one for a
    new transport (a test's)."""
    if not _made or _made[0][0] is not transport:
        _made[:] = [(transport, GoogleIamSigner(transport=transport))]
    return _made[0][1]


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
    if not allowed(binding, tenant_id, found):
        return NOT_ALLOWED
    try:
        return await _keeper(transport).token(Account(found), found, USE)
    except AuthError as refused:
        raise NoToken(refused.code) from None
    except httpx.HTTPError as failed:
        raise NoToken(f"no answer: {type(failed).__name__}") from None
    except (KeyError, TypeError, ValueError):
        raise NoToken("unreadable answer") from None


def forget(
    values: Mapping[str, object], *, transport: httpx.AsyncBaseTransport | None = None
) -> None:
    """Drop the kept token for the account the values name: Google just refused it."""
    if (found := account(values)) is not None:
        _keeper(transport).forget(account=found)


__all__ = [
    "NOT_ALLOWED",
    "NOT_SET_UP",
    "SERVICE_ACCOUNT",
    "USE",
    "Binding",
    "NoToken",
    "account",
    "allowed",
    "forget",
    "token",
]
