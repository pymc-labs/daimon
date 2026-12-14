"""Daimon in Google as a workspace's person, and the one check every Google token passes.

Daimon's own runtime identity holds the Service Account Token Creator role on delegation
accounts. To act as a person, IAM Credentials `signJwt` signs a domain-wide delegation
assertion as the account, with the person as `sub`, and Google's token endpoint exchanges it
(`google_iam_signer`). No key is held.

Google authorizes Daimon's identity, not a workspace, and an account with domain-wide
delegation can act as anyone in its Google domain. So the operator binds each workspace to
its accounts and its company domains (`Settings.google_delegation`), and `person_token`
asks for a token only when all of these hold, checked before a kept token is used:

- the workspace has a binding that can be read, with an account for the use: the reader
  for `"read"`, the delegate for `"write"`;
- the person, an account of this workspace, has an active company email tie made by the
  operator's import (`TIE_HOWS`), never an address the model or an admin typed;
- that email's domain is one of the workspace's, and it is no service account (never the
  reader or the delegate itself).

The scopes for each use are constants here (`USES`, `OWN_USE`), never from input or the
setting. The signer keeps a token per (account, person, use), so per scope set, with
Google's own expiry (`expires_in`, or `expireTime` for an account's own token), and hands it
out again until five minutes before it; an answer without an expiry is refused. Every token
handed out carries Google's expiry, at least `VALID_FOR` away; a shorter one is refused.

The kept tokens are not per workspace: two workspaces whose bindings list the same account
share them. Each call checks its own workspace's binding (and, for a person, the tie and
the domain) before a kept token is used, so a workspace that doesn't list the account gets
nothing from a token kept for another.

This module is the only way to the signer (no other module imports it), and its two ways
in are `person_token` and `own_token`, the site statistics account's own token. Each checks
its operator binding before any token is asked for or a kept one used. `bound` is the one
reading of a binding: one that can't be read denies.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Final, Literal, cast

import httpx
import structlog
from daimon.core.config import GoogleDelegation
from daimon.core.google_iam_signer import Account, AuthError, GoogleIamSigner
from daimon.core.stores import external_ids
from sqlalchemy.ext.asyncio import AsyncSession

logger = structlog.get_logger()

Use = Literal["read", "write"]
USES: Final[Mapping[str, str]] = {"read": "drive", "write": "files"}
"""Each use's constant scope set in the signer: `SCOPES["drive"]`, read-only, asked by the
reader; `WRITES["files"]`, asked by the delegate."""
OWN_USE: Final = "site_stats"
"""The site statistics account's own token's constant scope set in the signer:
`SCOPES["site_stats"]`, read-only."""
TIE_HOWS: Final = frozenset({external_ids.IMPORTED})
"""How an email tie Daimon may act for was made: the operator's import. A person's own
Google sign-in will add its own value here."""
VALID_FOR: Final = timedelta(minutes=5)
"""How long every token handed out is good for at least, by Google's own expiry; a token
with less left is refused (`NoToken`, not refused by Google)."""

NOT_BOUND: Final = "not_bound"
NO_EMAIL: Final = "no_email"
OUTSIDE: Final = "outside"
NoAccess = Literal["not_bound", "no_email", "outside"]
"""Why no token was asked for: the workspace has no binding for the use (or it can't be
read), the person has no company email tie Daimon may use, or it is outside the workspace's
domains."""

Delegation = Callable[[], Mapping[uuid.UUID, GoogleDelegation]]
"""The operator's delegation by workspace, read when called (`Settings.google_delegation`);
may raise when it can't be read."""

_made: list[tuple[httpx.AsyncBaseTransport | None, _Keeper]] = []
"""The process's one token keeper and the transport it was made for."""
_operator: list[Delegation] = []
"""Where this process reads the operator's delegation (`use_operator`)."""


class NoToken(Exception):
    """Google gave no token. `code` names the step, for a log line; `refused` is True when
    Google said no (a grant withdrawn, a person suspended, a role taken away) and False when
    it didn't answer, failed itself (a 5xx from the token exchange) or gave a token with too
    little life left. No token or address is in it."""

    def __init__(self, code: str, *, refused: bool) -> None:
        super().__init__(code)
        self.code = code
        self.refused = refused


@dataclass(frozen=True, slots=True)
class PersonToken:
    """A token to act in Google as one person of a workspace."""

    token: str = field(repr=False)
    email: str
    """The person's company email, in lower case: who the token acts as."""
    expires_at: datetime
    """Good until at least then, by Google's own expiry; at least `VALID_FOR` from when it
    was handed out."""


def bound[T](
    binding: Callable[[], Mapping[uuid.UUID, object]],
    tenant_id: uuid.UUID,
    pick: Callable[[object], T | None],
    *,
    what: str,
) -> T | None:
    """What workspace `tenant_id`'s entry in an operator binding allows, by `pick`; None
    when it has no entry, `pick` finds nothing, or the binding can't be read (logged as
    `what`). The one reading every Google token's workspace check makes."""
    try:
        entry = binding().get(tenant_id)
        return None if entry is None else pick(entry)
    except Exception as failed:  # any failure to read the binding denies
        logger.warning("google.binding_unreadable", binding=what, error=type(failed).__name__)
        return None


def domains(tenant_id: uuid.UUID, *, delegation: Delegation) -> frozenset[str] | None:
    """Workspace `tenant_id`'s company domains in the operator's binding, in lower case;
    None when it has no binding. Raises when the binding can't be read, so a caller that
    would remove something on None does nothing instead."""
    entry = delegation().get(tenant_id)
    if not isinstance(entry, GoogleDelegation) or not entry.domains:
        return None
    return frozenset(d.strip().lower() for d in entry.domains)


def use_operator(source: Delegation) -> None:
    """Name where this process reads the operator's delegation, `Settings.google_delegation`:
    called at start by each process that acts in Google as a person for a seam whose
    signature carries no settings (`history_copy.drive_person`, `history_copy.drive_access`).
    Until then `operator` raises, and every workspace is unbound."""
    _operator[:] = [source]


def operator() -> Mapping[uuid.UUID, GoogleDelegation]:
    """The operator's delegation by workspace, as this process named it (`use_operator`);
    raises when it named none, which `bound` reads as no binding."""
    if not _operator:
        raise LookupError("this process named no Google delegation")
    return _operator[0]()


class _Keeper(GoogleIamSigner):
    """The signer, saying how long the token it hands out is good for."""

    async def token_until(self, account: Account, subject: str, use: str) -> tuple[str, float]:
        """The signer's token and the seconds left before Google's expiry, as the signer kept
        it from Google's answer (never a lifetime it assumed)."""
        found = await self.token(account, subject, use)
        kept = self._tokens.get((account.email, subject.lower(), use))
        if kept is None or kept[1] != found:
            return found, 0.0
        return found, kept[0] - self._clock()


def _keeper(transport: httpx.AsyncBaseTransport | None) -> _Keeper:
    """The process's one token keeper, so a token is kept between calls; a new one for a new
    transport (a test's)."""
    if not _made or _made[0][0] is not transport:
        _made[:] = [(transport, _Keeper(transport=transport))]
    return _made[0][1]


async def _ask(
    account: Account, subject: str, use: str, *, transport: httpx.AsyncBaseTransport | None
) -> tuple[str, datetime]:
    """The signer's token and its expiry, its failures as `NoToken`. Only `person_token` and
    `own_token` call it, after their binding check."""
    keeper = _keeper(transport)
    try:
        found, left = await keeper.token_until(account, subject, use)
    except AuthError as refused:
        outage = refused.code.startswith("delegation refused: 5")
        raise NoToken(refused.code, refused=not outage) from None
    except httpx.HTTPError as failed:
        raise NoToken(f"no answer: {type(failed).__name__}", refused=False) from None
    except (KeyError, TypeError, ValueError, OverflowError):
        raise NoToken("unreadable answer", refused=False) from None
    if left < VALID_FOR.total_seconds():
        keeper.forget(subject=subject, account=account.email)
        raise NoToken("too little life left", refused=False)
    return found, datetime.now(UTC) + timedelta(seconds=left)


def _for(use: Use) -> Callable[[object], tuple[Account, frozenset[str]] | None]:
    """The binding's account for `use` and the workspace's domains: the reader for reads,
    the delegate for writes, never the reader for a write."""

    def pick(entry: object) -> tuple[Account, frozenset[str]] | None:
        if not isinstance(entry, GoogleDelegation) or not entry.domains:
            return None
        domains = frozenset(d.strip().lower() for d in entry.domains)
        if use == "read":
            return Account(entry.reader.strip().lower()), domains
        delegate = (entry.delegate or "").strip().lower()
        if not delegate or delegate == entry.reader.strip().lower():
            return None
        return Account(delegate, writes=True), domains

    return pick


def _person(email: str, domains: frozenset[str], account: Account) -> bool:
    """A person of the workspace's domains: never a service account, the reader or the
    delegate themselves."""
    name, _, domain = email.partition("@")
    return (
        bool(name)
        and domain in domains
        and email != account.email
        and not domain.endswith(".gserviceaccount.com")
    )


async def person_token(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    use: Use,
    delegation: Delegation,
    transport: httpx.AsyncBaseTransport | None = None,
) -> PersonToken | NoAccess:
    """A token to act in Google as person `account_id` of workspace `tenant_id`, or why
    none was asked for (`NoAccess`); `NoToken` when Google gives none."""
    found = bound(delegation, tenant_id, _for(use), what="google_delegation")
    if found is None:
        return NOT_BOUND
    account, domains = found
    tie = await external_ids.get_in(
        session, tenant_id=tenant_id, account_id=account_id, kind=external_ids.EMAIL
    )
    if tie is None or tie.status != "active" or tie.how not in TIE_HOWS:
        return NO_EMAIL
    email = tie.value.strip().lower()
    if not _person(email, domains, account):
        return OUTSIDE
    token, expires_at = await _ask(account, email, USES[use], transport=transport)
    return PersonToken(token, email, expires_at)


async def own_token(
    account: str,
    *,
    tenant_id: uuid.UUID,
    binding: Callable[[], Mapping[uuid.UUID, Collection[str]]],
    transport: httpx.AsyncBaseTransport | None = None,
) -> str | None:
    """The site statistics service account `account`'s own read-only token for workspace
    `tenant_id`; None, with nothing asked of Google, when the operator's binding doesn't list
    the account for the workspace or can't be read. `NoToken` when Google gives none."""
    found = account.strip().lower()

    def pick(listed: object) -> bool | None:
        accounts = cast(Collection[object], listed)
        return any(isinstance(a, str) and a.strip().lower() == found for a in accounts) or None

    if bound(binding, tenant_id, pick, what="site_stats_accounts") is None:
        return None
    token, _ = await _ask(Account(found), found, OWN_USE, transport=transport)
    return token


def forget(
    *,
    email: str | None = None,
    account: str | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> None:
    """Drop the kept tokens for a person or an account: Google just refused one. Names
    neither: nothing is dropped."""
    if email is None and account is None:
        return
    _keeper(transport).forget(
        subject=None if email is None else email.strip().lower(),
        account=None if account is None else account.strip().lower(),
    )


__all__ = [
    "NOT_BOUND",
    "NO_EMAIL",
    "OUTSIDE",
    "OWN_USE",
    "TIE_HOWS",
    "USES",
    "VALID_FOR",
    "Delegation",
    "NoAccess",
    "NoToken",
    "PersonToken",
    "Use",
    "bound",
    "domains",
    "forget",
    "operator",
    "own_token",
    "person_token",
    "use_operator",
]
