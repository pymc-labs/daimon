"""Operator token scopes, the promo issuing ceiling and renewal. Pure: no clock, no I/O.

An operator token lets an external integration call a fixed set of MCP
tools on behalf of one server admin. Each scope names a group of tools;
the MCP adapter tags each tool with ``scope:<name>`` and shows an operator
token only the tools of the scopes its row holds.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Literal, get_args

OperatorScope = Literal[
    "tenant:read",
    "channels:write",
    "agents:archive",
    "promo:redeem",
    "promo:create",
    "issues:read",
    "artifacts:data",
    "away:write",
    "token:renew",
]
"""``tenant:read`` reads the tenant summary and channel budgets;
``channels:write`` sets and clears per-channel settings; ``agents:archive``
archives the agent copied for an isolated channel as it closes;
``promo:redeem`` redeems a promo code for the tenant; ``promo:create`` issues,
lists and revokes promo codes for the whole deployment, so only the CLI mints it;
``issues:read`` reads the workspace's overview and its failures and warnings;
``artifacts:data`` lists pages and reads and writes their data as the minting admin,
never publishing, downloading source, deleting or transferring one;
``away:write`` replaces the away statuses a feed pushes for the workspace;
``token:renew`` lets the token swap itself for a fresh one near its expiry, and is
never held together with a deployment scope."""

OPERATOR_SCOPES: tuple[OperatorScope, ...] = get_args(OperatorScope)
DEPLOYMENT_SCOPES: frozenset[OperatorScope] = frozenset({"promo:create"})
"""Scopes that act beyond the token's tenant."""

MAX_TTL_DAYS = 90
"""A platform account's admin standing is asked of the platform on each call, and an
answer is reused for 30 seconds, so a demoted admin's token stops working within that. A
short life bounds a token whose account the platform cannot vouch for, and a leaked
token that nobody revokes."""

RENEW_WINDOW = timedelta(days=30)
"""A token renews only this close to its expiry, so a token and its successor
overlap for at most this long."""


class OperatorTokenError(ValueError):
    """Operator token terms an operator supplied are inconsistent."""


def scope_tag(scope: str) -> str:
    """The tool tag that grants ``scope``."""
    return f"scope:{scope}"


def parse_operator_scopes(raw: Iterable[str]) -> frozenset[OperatorScope]:
    """Validate requested scopes; at least one, each one known."""
    known: dict[str, OperatorScope] = {scope: scope for scope in OPERATOR_SCOPES}
    scopes: set[OperatorScope] = set()
    for value in raw:
        scope = known.get(value.strip())
        if scope is None:
            raise OperatorTokenError(
                f"unknown scope {value.strip()!r}; choose from {', '.join(OPERATOR_SCOPES)}"
            )
        scopes.add(scope)
    if not scopes:
        raise OperatorTokenError("an operator token needs at least one scope")
    return frozenset(scopes)


def validate_operator_terms(
    *, scopes: frozenset[OperatorScope], ttl_days: int, max_issued_usd: Decimal | None
) -> None:
    """Refuse a lifetime out of range, a self-renewing deployment scope, or a ceiling on a
    token that cannot issue."""
    if not 1 <= ttl_days <= MAX_TTL_DAYS:
        raise OperatorTokenError(f"ttl must be 1 to {MAX_TTL_DAYS} days")
    if "token:renew" in scopes and (scopes & DEPLOYMENT_SCOPES or max_issued_usd is not None):
        raise OperatorTokenError(
            "token:renew cannot go with a deployment scope or an issuing ceiling: "
            "deployment-wide money power must not renew itself"
        )
    if max_issued_usd is None:
        return
    if "promo:create" not in scopes:
        raise OperatorTokenError("an issuing ceiling needs the promo:create scope")
    if not max_issued_usd.is_finite() or max_issued_usd <= 0:
        raise OperatorTokenError("the issuing ceiling must be a positive dollar amount")
    exponent = max_issued_usd.normalize().as_tuple().exponent
    if not isinstance(exponent, int) or exponent < -2:
        raise OperatorTokenError("the issuing ceiling must be whole cents (2 decimal places)")


def validate_scope_narrowing(
    *, current: Iterable[str], requested: frozenset[OperatorScope]
) -> None:
    """Refuse a scope change that adds a scope: a token's scopes only ever shrink.

    Adding one would grant a live token more than it was minted with, so that
    takes a new token from ``mint-operator-token``.
    """
    added = sorted(set(requested).difference(current))
    if added:
        raise OperatorTokenError(
            "set-token-scopes only removes scopes, and this token lacks "
            f"{', '.join(added)}; mint a new token instead"
        )


def issue_refusal(
    *,
    max_issued_usd: Decimal | None,
    issued_usd: Decimal,
    amount_usd: Decimal,
    max_redemptions: int | None,
) -> str | None:
    """Why a token may not issue this code, or None when it may.

    A code can grant ``amount_usd`` to ``max_redemptions`` tenants, so that
    product is what it counts against the ceiling. A token with a ceiling
    cannot issue a code with unlimited redemptions.
    """
    if max_issued_usd is None:
        return None
    if max_redemptions is None:
        return "This token has an issuing ceiling, so max_redemptions is required"
    remaining = max_issued_usd - issued_usd
    if amount_usd * max_redemptions > remaining:
        return (
            f"This code could grant ${amount_usd * max_redemptions:.2f}, more than the "
            f"${max(remaining, Decimal(0)):.2f} left under this token's issuing ceiling"
        )
    return None


def renewal_refusal(
    *,
    scopes: Iterable[str],
    expires_at: datetime | None,
    revoked_at: datetime | None,
    now: datetime,
) -> str | None:
    """Why a token may not swap itself for a fresh one yet, or None when it may.

    It must hold ``token:renew`` and no deployment scope, be live, and be within
    ``RENEW_WINDOW`` of its expiry.
    """
    held = set(scopes)
    if "token:renew" not in held:
        return "This token does not have the token:renew scope."
    if held & DEPLOYMENT_SCOPES:
        return "A token with a deployment-wide scope cannot renew itself."
    if revoked_at is not None:
        return "This token was revoked."
    if expires_at is None:
        return "This token does not expire, so it has nothing to renew."
    if expires_at <= now:
        return "This token has expired."
    if expires_at - now > RENEW_WINDOW:
        opens = (expires_at - RENEW_WINDOW).date().isoformat()
        return (
            f"Too early: renew within {RENEW_WINDOW.days} days of expiry, after {opens}. "
            f"This token expires {expires_at.isoformat()}."
        )
    return None


def renewed_lifetime(created_at: datetime, expires_at: datetime) -> timedelta:
    """The original lifetime of a token, never more than ``MAX_TTL_DAYS``."""
    return min(expires_at - created_at, timedelta(days=MAX_TTL_DAYS))
