"""Operator token scopes, mint terms and the promo issuing ceiling (pure)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from daimon.core.operator_tokens import (
    MAX_TTL_DAYS,
    RENEW_WINDOW,
    OperatorTokenError,
    issue_refusal,
    parse_operator_scopes,
    renewal_refusal,
    renewed_lifetime,
    scope_tag,
    validate_operator_terms,
    validate_scope_narrowing,
)


def test_parse_operator_scopes_accepts_known_scopes_and_strips_spaces() -> None:
    scopes = parse_operator_scopes([" tenant:read", "promo:create", "tenant:read"])
    assert scopes == frozenset({"tenant:read", "promo:create"}), "duplicates collapse"


def test_parse_operator_scopes_refuses_unknown_scope() -> None:
    with pytest.raises(OperatorTokenError, match="unknown scope 'admin'"):
        parse_operator_scopes(["tenant:read", "admin"])


def test_parse_operator_scopes_refuses_empty_list() -> None:
    with pytest.raises(OperatorTokenError, match="at least one scope"):
        parse_operator_scopes([])


def test_scope_tag_prefixes_the_scope() -> None:
    assert scope_tag("tenant:read") == "scope:tenant:read", "tools carry scope:<name> tags"


def test_validate_operator_terms_refuses_ceiling_without_promo_create() -> None:
    with pytest.raises(OperatorTokenError, match="promo:create"):
        validate_operator_terms(
            scopes=frozenset({"tenant:read"}), ttl_days=30, max_issued_usd=Decimal("50")
        )


@pytest.mark.parametrize("ttl_days", [0, 91])
def test_validate_operator_terms_refuses_ttl_out_of_range(ttl_days: int) -> None:
    """At most 90 days: a demoted admin's token stops at its expiry at the latest."""
    with pytest.raises(OperatorTokenError, match="ttl must be 1 to 90 days"):
        validate_operator_terms(
            scopes=frozenset({"tenant:read"}), ttl_days=ttl_days, max_issued_usd=None
        )


def test_validate_operator_terms_refuses_non_positive_ceiling() -> None:
    with pytest.raises(OperatorTokenError, match="positive"):
        validate_operator_terms(
            scopes=frozenset({"promo:create"}), ttl_days=30, max_issued_usd=Decimal("0")
        )


@pytest.mark.parametrize("ceiling", ["10.005", "0.001"])
def test_validate_operator_terms_refuses_a_ceiling_finer_than_cents(ceiling: str) -> None:
    with pytest.raises(OperatorTokenError, match="whole cents"):
        validate_operator_terms(
            scopes=frozenset({"promo:create"}), ttl_days=30, max_issued_usd=Decimal(ceiling)
        )


@pytest.mark.parametrize("ceiling", ["250", "10.50", "10.500", "1E+3"])
def test_validate_operator_terms_accepts_a_ceiling_in_cents(ceiling: str) -> None:
    validate_operator_terms(
        scopes=frozenset({"promo:create"}), ttl_days=90, max_issued_usd=Decimal(ceiling)
    )


def test_validate_scope_narrowing_allows_removing_scopes() -> None:
    validate_scope_narrowing(
        current=("promo:redeem", "tenant:read"), requested=frozenset({"tenant:read"})
    )


def test_validate_scope_narrowing_refuses_adding_a_scope() -> None:
    with pytest.raises(OperatorTokenError, match="this token lacks channels:write"):
        validate_scope_narrowing(
            current=("tenant:read",), requested=frozenset({"tenant:read", "channels:write"})
        )


def test_issue_refusal_allows_anything_without_a_ceiling() -> None:
    refusal = issue_refusal(
        max_issued_usd=None, issued_usd=Decimal(0), amount_usd=Decimal(500), max_redemptions=None
    )
    assert refusal is None, "a token without a ceiling issues freely"


def test_issue_refusal_requires_max_redemptions_under_a_ceiling() -> None:
    refusal = issue_refusal(
        max_issued_usd=Decimal(100),
        issued_usd=Decimal(0),
        amount_usd=Decimal(5),
        max_redemptions=None,
    )
    assert refusal is not None and "max_redemptions" in refusal, (
        "unlimited redemptions cannot be counted against a ceiling"
    )


def test_issue_refusal_counts_amount_times_redemptions_against_what_is_left() -> None:
    at_limit = issue_refusal(
        max_issued_usd=Decimal(100),
        issued_usd=Decimal(40),
        amount_usd=Decimal(20),
        max_redemptions=3,
    )
    over = issue_refusal(
        max_issued_usd=Decimal(100),
        issued_usd=Decimal(40),
        amount_usd=Decimal("20.01"),
        max_redemptions=3,
    )
    assert at_limit is None, "issuing exactly up to the ceiling is allowed"
    assert over is not None and "$60.03" in over and "$60.00" in over, (
        "the refusal names what the code could grant and what is left"
    )


@pytest.mark.parametrize(
    ("scopes", "ceiling"),
    [
        ({"token:renew", "promo:create"}, None),
        ({"token:renew", "promo:create"}, Decimal("50")),
        ({"token:renew", "tenant:read"}, Decimal("50")),
    ],
)
def test_validate_operator_terms_refuses_renewal_with_deployment_money_power(
    scopes: set[str], ceiling: Decimal | None
) -> None:
    with pytest.raises(OperatorTokenError, match="token:renew cannot go with"):
        validate_operator_terms(
            scopes=parse_operator_scopes(scopes), ttl_days=30, max_issued_usd=ceiling
        )


def test_validate_operator_terms_accepts_renewal_with_tenant_scopes() -> None:
    validate_operator_terms(
        scopes=frozenset({"token:renew", "away:write"}), ttl_days=30, max_issued_usd=None
    )


NOW = datetime(2026, 12, 1, tzinfo=UTC)
DAY = timedelta(days=1)


def _refusal(
    *,
    scopes: tuple[str, ...] = ("token:renew", "away:write"),
    left: timedelta = 10 * DAY,
    revoked: bool = False,
) -> str | None:
    return renewal_refusal(
        scopes=scopes,
        expires_at=NOW + left,
        revoked_at=NOW - DAY if revoked else None,
        now=NOW,
    )


def test_renewal_refusal_allows_a_token_inside_the_window() -> None:
    assert _refusal(left=RENEW_WINDOW) is None, "exactly 30 days left may renew"
    assert _refusal(left=DAY) is None


def test_renewal_refusal_names_the_date_a_too_early_token_may_renew() -> None:
    refusal = _refusal(left=RENEW_WINDOW + DAY)
    assert refusal is not None and refusal.startswith("Too early: renew within 30 days"), refusal
    assert "after 2026-12-02" in refusal, "expiry is 31 days out, so the window opens tomorrow"


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"scopes": ("away:write",)}, "token:renew scope"),
        ({"scopes": ("token:renew", "promo:create")}, "deployment-wide"),
        ({"revoked": True}, "revoked"),
        ({"left": -DAY}, "expired"),
    ],
)
def test_renewal_refusal_refuses_what_it_must(kwargs: dict[str, object], match: str) -> None:
    refusal = _refusal(**kwargs)  # type: ignore[arg-type]
    assert refusal is not None and match in refusal, refusal


def test_renewal_refusal_refuses_a_token_without_an_expiry() -> None:
    refusal = renewal_refusal(scopes=("token:renew",), expires_at=None, revoked_at=None, now=NOW)
    assert refusal is not None and "does not expire" in refusal, refusal


def test_renewed_lifetime_is_the_original_one_capped_at_the_maximum() -> None:
    assert renewed_lifetime(NOW, NOW + 30 * DAY) == 30 * DAY
    assert renewed_lifetime(NOW, NOW + 400 * DAY) == MAX_TTL_DAYS * DAY
