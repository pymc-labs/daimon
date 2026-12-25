"""What the chat `billing` panels show, and the top-up hop to the MCP server.

A member gets only their own figures and the tenant balance: admin-only
figures are not read for a member rather than read and hidden. Top-ups POST
to the MCP server's `/billing/checkout`; chat adapters never import stripe.
"""

from __future__ import annotations

import dataclasses
import uuid
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

import httpx
import structlog
from daimon.core import ui
from daimon.core.allowance_limits import monthly_limit
from daimon.core.billing import month_start as month_start
from daimon.core.channel_budget import (
    ChannelBudgetStatus,
    get_channel_budget_status,
    list_channel_budget_statuses,
)
from daimon.core.config import McpSettings
from daimon.core.errors import DaimonError
from daimon.core.mcp_auth import mint_panel_mcp_token, token_jti
from daimon.core.promo_credit import ActiveTimedCredit, PromoRedeemed, get_active_timed_credit
from daimon.core.stores.mcp_tokens import revoke_mcp_token
from daimon.core.stores.platform_names import get_user_names
from daimon.core.stores.promo_codes import has_redeemable_promo_code
from daimon.core.stores.tenant_ledger import get_balance
from daimon.core.stores.usage_events import (
    cost_for_tenant_since,
    cost_for_user_in_tenant_since,
    costs_by_user_in_tenant_since,
    estimated_in_tenant_since,
    turn_count_for_tenant_since,
    turn_count_for_user_in_tenant_since,
    turns_by_user_in_tenant_since,
)
from daimon.core.windows import window_label
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

# Any other amount is refused: each must match a configured Stripe price.
TOPUP_AMOUNTS = (10, 25, 50, 100)
MEMBER_CAP = 25
# Channel budgets the admin view lists, most used first.
CHANNEL_BUDGETS_SHOWN = 5
# Rows the admin panel names under Top spenders; the rest are counted.
TOP_SPENDERS_SHOWN = 5
# Timed credits "Expiry dates" lists, soonest first; the rest are counted.
EXPIRY_SHOWN = 5
# Timed credit ending within this long turns the panel's accent amber.
EXPIRY_WARNING = timedelta(days=7)

# The words every platform's panel uses, so they read the same everywhere.
TITLE = "Billing"
YOU = "You"
ASK_ADMIN = "Ask an admin to add credit."
NOTHING_USED = "Nothing used this month"
ADD_CREDIT = "Add credit"
REDEEM_CODE = "Redeem code"
EXPIRY_DATES = "Expiry dates"
EXPIRY_INTRO = "Unused credit expires:"
LOOK_UP = "Look up a person"
CHANNEL_BUDGET = "This channel"
TOP_SPENDERS = "Top spenders"
CHANNEL_BUDGETS = "Channel budgets"
OVER_CAP = "⚠️ Over your monthly limit"
EXPIRY_ID = "billing-expiry"


@dataclasses.dataclass(frozen=True)
class MemberRow:
    platform_user_id: str
    # The person's stored name, or the one an adapter resolved; None when no
    # name is known (each adapter then shows them its own way, never by id).
    display_name: str | None
    cost_usd: float
    turn_count: int
    is_caller: bool
    estimated: bool = False
    """Whether `cost_usd` holds an estimate: a request priced before its usage was read."""


@dataclasses.dataclass(frozen=True)
class BillingPanelState:
    """One viewer's snapshot. Tenant activity fields are zero or empty for a member."""

    is_admin: bool
    caller_user_id: str
    caller_spend: float
    caller_turns: int
    caller_cap: Decimal | None
    guild_balance_usd: Decimal  # SUM(tenant_ledger.delta_usd); negative = depleted
    guild_spend: float
    guild_turns: int
    guild_distinct_members: int
    member_rows: tuple[MemberRow, ...]  # sorted, capped at MEMBER_CAP
    over_cap_count: int  # spending members beyond MEMBER_CAP
    # Live timed promo credit (both views), soonest-ending first; empty without promo codes
    timed_credit: tuple[ActiveTimedCredit, ...] = ()
    # Some code this viewer may redeem is redeemable now: any code for an admin,
    # a channel code for a member. Gates the redeem button.
    has_redeemable_promo_code: bool = False
    # The invoking channel's budget (both views); None when it has none.
    channel_budget: ChannelBudgetStatus | None = None
    # Every channel budget, by share of its limit spent (admin view only); empty for a member
    channel_budgets: tuple[ChannelBudgetStatus, ...] = ()
    # Whether `caller_spend`, or `guild_spend`, holds an estimate: a request priced before its
    # usage was read.
    caller_estimated: bool = False
    guild_estimated: bool = False


async def _has_redeemable_promo_code_or_false(
    session: AsyncSession, *, now: datetime, channel_codes_only: bool = False
) -> bool:
    """Whether a promo code is redeemable now; False when the lookup fails.

    Named boundary: a failed lookup only hides the redeem button. It runs in a
    savepoint, so the rest of the snapshot still reads.
    """
    try:
        async with session.begin_nested():
            return await has_redeemable_promo_code(
                session, now=now, channel_codes_only=channel_codes_only
            )
    except SQLAlchemyError as exc:
        log.warning("billing_panel.promo_code_lookup_failed", error=str(exc))
        return False


async def member_spend(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform_user_id: str, since: datetime
) -> tuple[float, bool]:
    """One person's spend since `since`, and whether it holds an estimate."""
    spend = await cost_for_user_in_tenant_since(
        session, tenant_id=tenant_id, platform_user_id=platform_user_id, since=since
    )
    estimated = await estimated_in_tenant_since(
        session, tenant_id=tenant_id, platform_user_ids=[platform_user_id], since=since
    )
    return spend, estimated


async def load_billing_snapshot(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform_user_id: str,
    is_admin: bool,
    since: datetime,
    now: datetime,
    platform: str | None = None,
    channel_id: str | None = None,
) -> BillingPanelState:
    """The caller's spend, turns and cap plus the balance; tenant totals only for an admin.

    ``now`` is when live timed promo credit and the budget window are measured.
    With ``platform`` and ``channel_id``, the state carries that channel's budget.
    An admin also gets every channel budget, most used first.
    """
    caller_spend, caller_estimated = await member_spend(
        session, tenant_id=tenant_id, platform_user_id=platform_user_id, since=since
    )
    state = BillingPanelState(
        is_admin=False,
        caller_user_id=platform_user_id,
        caller_spend=caller_spend,
        caller_estimated=caller_estimated,
        caller_turns=await turn_count_for_user_in_tenant_since(
            session, platform_user_id=platform_user_id, tenant_id=tenant_id, since=since
        ),
        caller_cap=await monthly_limit(
            session, tenant_id=tenant_id, platform_user_id=platform_user_id, now=now
        ),
        guild_balance_usd=await get_balance(session, tenant_id=tenant_id),
        guild_spend=0.0,
        guild_turns=0,
        guild_distinct_members=0,
        member_rows=(),
        over_cap_count=0,
        timed_credit=tuple(await get_active_timed_credit(session, tenant_id=tenant_id, now=now)),
        channel_budget=(
            None
            if platform is None or channel_id is None
            else await get_channel_budget_status(
                session, tenant_id=tenant_id, platform=platform, channel_id=channel_id, now=now
            )
        ),
    )
    if not is_admin:
        return dataclasses.replace(
            state,
            has_redeemable_promo_code=await _has_redeemable_promo_code_or_false(
                session, now=now, channel_codes_only=True
            ),
        )
    estimated: set[str | None] = set()
    costs = await costs_by_user_in_tenant_since(
        session, tenant_id=tenant_id, since=since, estimated=estimated
    )
    turns = await turns_by_user_in_tenant_since(session, tenant_id=tenant_id, since=since)
    user_ids = set(costs) | set(turns)
    rows = sorted(
        (
            MemberRow(
                platform_user_id=user_id,
                display_name=None,
                cost_usd=costs.get(user_id, 0.0),
                turn_count=turns.get(user_id, 0),
                is_caller=user_id == platform_user_id,
                estimated=user_id in estimated,
            )
            for user_id in user_ids
        ),
        key=lambda row: (-row.cost_usd, row.platform_user_id),
    )
    stored = (
        {}
        if platform is None
        else await stored_name_labels(
            session,
            tenant_id=tenant_id,
            platform=platform,
            user_ids=[row.platform_user_id for row in rows[:MEMBER_CAP]],
        )
    )
    return dataclasses.replace(
        state,
        is_admin=True,
        guild_spend=await cost_for_tenant_since(session, tenant_id=tenant_id, since=since),
        guild_estimated=await estimated_in_tenant_since(session, tenant_id=tenant_id, since=since),
        guild_turns=await turn_count_for_tenant_since(session, tenant_id=tenant_id, since=since),
        guild_distinct_members=len(user_ids),
        member_rows=tuple(
            dataclasses.replace(row, display_name=stored.get(row.platform_user_id))
            for row in rows[:MEMBER_CAP]
        ),
        over_cap_count=max(0, len(rows) - MEMBER_CAP),
        has_redeemable_promo_code=await _has_redeemable_promo_code_or_false(session, now=now),
        channel_budgets=tuple(
            await list_channel_budget_statuses(
                session, tenant_id=tenant_id, platform=platform, now=now
            )
        ),
    )


async def stored_name_labels(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, user_ids: Sequence[str]
) -> dict[str, str]:
    """Each person's stored name (`platform_user_names`), for those who have one.

    The adapter then tries the platform's live name for the rows it shows,
    which wins over this one.
    """
    known = await get_user_names(session, tenant_id=tenant_id, platform=platform, user_ids=user_ids)
    return {user_id: label for user_id, name in known.items() if (label := name.label)}


def fmt_usd(value: float | Decimal, *, estimated: bool = False) -> str:
    """`$1,234.50`; a negative amount reads `-$12.00`, and one under half a cent `<$0.01`,
    never `$0.00` (as the web app's `usd`). An `estimated` amount ends in " (estimate)"."""
    if 0 < value < Decimal("0.005"):
        text = "<$0.01"
    else:
        value = Decimal(str(value)).quantize(Decimal("0.01"), ROUND_HALF_UP)
        text = f"-${-value:,.2f}" if value < 0 else f"${value:,.2f}"
    return text + " (estimate)" if estimated else text


def redeemed_text(
    result: PromoRedeemed,
    *,
    bold: Callable[[str], str],
    when: Callable[[datetime], str],
    channel: Callable[[str], str],
    owner: str,
) -> str:
    """What a redemption did, shared by every surface. Pure.

    The surface supplies its markup: ``bold`` an amount, ``when`` a time,
    ``channel`` how to name a channel id, and ``owner`` whose credit a channel
    without a budget spends ("the server's", "the workspace's").
    """
    amount = bold(f"${result.amount_usd:,.2f}")
    if result.channel_id is not None:
        place = channel(result.channel_id)
        if result.channel_limit_usd is not None:
            limit = bold(f"${result.channel_limit_usd:,.2f}")
            return f"🎟️ Added {amount} to {place}'s budget.\n\nIts limit is now {limit}."
        balance = bold(f"${result.balance_usd:,.2f}")
        return (
            f"🎟️ Added {amount} of credit for {place}.\n\n"
            f"It has no spending limit, so it uses {owner} credit: {balance}."
        )
    if result.credit_ends_at is None:
        return f"🎟️ Added {amount} of credit.\n\nBalance: {bold(f'${result.balance_usd:,.2f}')}"
    if not result.granted and result.credit_starts_at is not None:
        return (
            f"🎟️ Credit scheduled: {amount} from {when(result.credit_starts_at)} "
            f"until {when(result.credit_ends_at)}."
        )
    return (
        f"🎟️ Added {amount} of credit.\n\n"
        "Used before credit with no expiry. Anything unused expires "
        f"{when(result.credit_ends_at)}."
    )


def credit_headline(balance: Decimal) -> tuple[str, str | None]:
    """The big figure and the words under it: `$62.40`, `total credit left`.

    At or below zero the figure is `No credit left`, with `$3.10 spent beyond it`
    under it when the balance is negative (an operator-funded tenant).
    """
    if balance > 0:
        return fmt_usd(balance), "total credit left"
    return "No credit left", (f"{fmt_usd(-balance)} spent beyond it" if balance < 0 else None)


def timed_credit_note(credits: Sequence[ActiveTimedCredit]) -> str | None:
    """`Includes $25.00 that expires. It's used first.`; None without timed credit.

    The amount is everything left in live timed credit; when each part expires
    is behind the panel's "Expiry dates" action.
    """
    if not credits:
        return None
    amount = fmt_usd(sum((credit.remaining_usd for credit in credits), Decimal("0")))
    return f"Includes {amount} that expires. It's used first."


def expiry_rows(
    credits: Sequence[ActiveTimedCredit], *, when: Callable[[datetime], str]
) -> list[str]:
    """`$20.00 on Oct 12` per timed credit, soonest first, ``EXPIRY_SHOWN`` at most, then a count.

    ``when`` renders a date in the platform's own syntax.
    """
    ordered = sorted(credits, key=lambda credit: credit.ends_at)
    rows = [
        f"{fmt_usd(credit.remaining_usd)} on {when(credit.ends_at)}"
        for credit in ordered[:EXPIRY_SHOWN]
    ]
    if (more := len(ordered) - EXPIRY_SHOWN) > 0:
        rows.append(f"+ {more} more")
    return rows


Tone = ui.Tone


def panel_tone(
    *,
    balance: Decimal,
    caller_spend: float,
    caller_cap: Decimal | None,
    credits: Sequence[ActiveTimedCredit],
    now: datetime,
) -> Tone | None:
    """The panel's state for an accent: `alert` with no credit left or the caller over
    their cap, `warning` when timed credit expires within ``EXPIRY_WARNING``, else None."""
    if balance <= 0 or spend_over_cap(caller_spend, caller_cap):
        return "alert"
    if any(credit.ends_at - now <= EXPIRY_WARNING for credit in credits):
        return "warning"
    return None


def channel_budget_phrase(status: ChannelBudgetStatus, *, now: datetime) -> str:
    """The invoking channel's budget in words, e.g. `$1.20 of $5.00 used this month`.

    A budget that has not started shows its limit and when it starts; a fixed
    one that has ended says so. An alert-only budget says it never stops the channel.
    """
    phrase = _window_phrase(status, now=now)
    return f"{phrase} (alerts only)" if status.budget.on_limit == "alert" else phrase


def _window_phrase(status: ChannelBudgetStatus, *, now: datetime) -> str:
    budget = status.budget
    spent = f"{fmt_usd(status.spent_usd)} of {fmt_usd(budget.limit_usd)} used"
    if budget.window == "monthly":
        return f"{spent} this month"
    if budget.starts_at is None:
        return f"{spent} in total"
    total = budget.window == "total" or budget.ends_at is None
    if budget.starts_at > now:
        when = window_label(budget, started=False)
        return f"{fmt_usd(budget.limit_usd)} budget {when if total else f'from {when}'}"
    if total:
        return f"{spent} {window_label(budget)}"
    ended = "" if status.is_active else " (ended)"
    return f"{spent} from {window_label(budget)}{ended}"


def channel_budget_line(status: ChannelBudgetStatus, *, label: str, now: datetime) -> str:
    """`#team-a  $4.00 of $5.00 used this month`, with the platform's channel ``label``."""
    return f"{label}  {channel_budget_phrase(status, now=now)}"


def more_channel_budgets(state: BillingPanelState) -> int:
    """Budgets past the first ``CHANNEL_BUDGETS_SHOWN``, for an "N more" line."""
    return max(0, len(state.channel_budgets) - CHANNEL_BUDGETS_SHOWN)


def month_label(since: datetime) -> str:
    """`October 2026`: the month the panel covers, and the member view's subtext."""
    return since.strftime("%B %Y")


def admin_summary(
    since: datetime, *, spend: float, people: int, estimated: bool = False
) -> tuple[str, str]:
    """The admin view's two subtitle lines: `October 2026`, `$48.17 spent by 9 people`.

    With nothing spent the second line is `Nothing used yet`.
    """
    if people == 0:
        return month_label(since), "Nothing used yet"
    who = "1 person" if people == 1 else f"{people} people"
    return month_label(since), f"{fmt_usd(spend, estimated=estimated)} spent by {who}"


def spend_over_cap(spend: float, cap: Decimal | None) -> bool:
    return cap is not None and spend > float(cap)


def caller_line(spend: float, cap: Decimal | None, turns: int, *, estimated: bool = False) -> str:
    """The member's own use: `$11.50 of your $25.00 this month`, `$11.50 used this month`."""
    if not spend and not turns:
        return NOTHING_USED
    amount = fmt_usd(spend, estimated=estimated)
    if cap is None:
        return f"{amount} used this month"
    return f"{amount} of your {fmt_usd(cap)} this month"


def lookup_line(spend: float, turns: int, *, estimated: bool = False) -> str:
    """One person's use in the admin member lookup: `$14.02 this month`."""
    if not spend and not turns:
        return NOTHING_USED
    return f"{fmt_usd(spend, estimated=estimated)} this month"


def spender_line(
    rank: int,
    name: str,
    *,
    cost: float,
    is_caller: bool,
    you: str = " (you)",
    estimated: bool = False,
) -> str:
    """`1. Maya Chen  $14.02`; ``name`` is already in the platform's safe form."""
    return f"{rank}. {name}{you if is_caller else ''}  {fmt_usd(cost, estimated=estimated)}"


def more_spenders(row_count: int, over_cap_count: int) -> int:
    """Spenders past the first ``TOP_SPENDERS_SHOWN``, for a `+ N more` line."""
    return max(0, row_count - TOP_SPENDERS_SHOWN) + over_cap_count


@dataclasses.dataclass(frozen=True)
class BillingMarks:
    """How one platform writes what the billing panel names, and its deliberate differences."""

    person: Callable[[MemberRow], str]
    channel: Callable[[str], str]
    date: Callable[[datetime], str]
    you: str = " (you)"
    # Discord's accent shows the caller over their cap, so it needs no words for it.
    accent: bool = False
    # Discord's panel points at its lookup picker under the spenders.
    more_spenders: str = ""
    # Teams lists the expiry dates in a hidden section; the others open a view of them.
    expiry_inline: bool = False


def billing_screen(
    state: BillingPanelState, *, since: datetime, now: datetime, marks: BillingMarks
) -> ui.Panel:
    """The billing panel: a member's own use, the credit, the channel's budget, and for
    an admin the top spenders and channel budgets. Pure."""
    subtitle = (
        admin_summary(
            since,
            spend=state.guild_spend,
            people=state.guild_distinct_members,
            estimated=state.guild_estimated,
        )
        if state.is_admin
        else (month_label(since),)
    )
    sections: list[ui.Section] = []
    if not state.is_admin:
        over = spend_over_cap(state.caller_spend, state.caller_cap) and not marks.accent
        own = caller_line(
            state.caller_spend,
            state.caller_cap,
            state.caller_turns,
            estimated=state.caller_estimated,
        )
        flag = OVER_CAP if over else None
        sections.append(dataclasses.replace(ui.titled(YOU, own), flag=flag))
    figure, words = credit_headline(state.guild_balance_usd)
    notes = [note] if (note := timed_credit_note(state.timed_credit)) else []
    notes += [] if state.is_admin else [ASK_ADMIN]
    credit: list[ui.Block] = [ui.Figure(figure, words)]
    sections.append(ui.Section((*credit, ui.Muted(tuple(notes))) if notes else tuple(credit)))
    if state.channel_budget is not None:
        sections.append(
            ui.titled(CHANNEL_BUDGET, channel_budget_phrase(state.channel_budget, now=now))
        )
    if state.is_admin:
        rows = [
            spender_line(
                rank,
                marks.person(row),
                cost=row.cost_usd,
                is_caller=row.is_caller,
                you=marks.you,
                estimated=row.estimated,
            )
            for rank, row in enumerate(state.member_rows[:TOP_SPENDERS_SHOWN], start=1)
        ] or [NOTHING_USED]
        overflow = more_spenders(len(state.member_rows), state.over_cap_count)
        more = f"+ {overflow} more{marks.more_spenders}" if overflow else None
        sections.append(ui.titled(TOP_SPENDERS, *rows, more=more))
    if state.is_admin and state.channel_budgets:
        lines = [
            channel_budget_line(status, label=marks.channel(status.budget.channel_id), now=now)
            for status in state.channel_budgets[:CHANNEL_BUDGETS_SHOWN]
        ]
        extra = more_channel_budgets(state)
        sections.append(
            ui.titled(CHANNEL_BUDGETS, *lines, more=f"+ {extra} more" if extra else None)
        )
    if marks.expiry_inline and state.timed_credit:
        rows = expiry_rows(state.timed_credit, when=marks.date)
        expiry = ui.titled(EXPIRY_INTRO, *rows)
        sections.append(dataclasses.replace(expiry, element_id=EXPIRY_ID, hidden=True))
    tone = panel_tone(
        balance=state.guild_balance_usd,
        caller_spend=state.caller_spend,
        caller_cap=state.caller_cap,
        credits=state.timed_credit,
        now=now,
    )
    return ui.Panel(TITLE, tuple(sections), subtitle=tuple(subtitle), tone=tone)


def expiry_screen(credits: Sequence[ActiveTimedCredit], *, marks: BillingMarks) -> ui.Panel:
    """The "Expiry dates" view: `Unused credit expires:` and `$20.00 on Oct 12` rows."""
    rows = expiry_rows(credits, when=marks.date)
    return ui.Panel(EXPIRY_DATES, (ui.Section((ui.Text((EXPIRY_INTRO, *rows)),)),))


def turns_phrase(turns: int) -> str:
    """What a top-up buys, under its amount: `about 1,250 answers`."""
    return f"about {turns:,} answers"


async def create_checkout(
    http_client: httpx.AsyncClient,
    *,
    settings: McpSettings,
    account_id: uuid.UUID,
    amount: int,
    session_factory: async_sessionmaker[AsyncSession],
) -> str:
    """POST `/billing/checkout` and return the Stripe Checkout URL.

    The token's `sub` is the clicker's account in the current tenant; the MCP
    verifier derives the tenant from it, so the body carries only the amount.
    The route never checks admin, so the token is a plain account token: an
    internal admin one would be a non-revocable admin bearer for any account.
    Raises DaimonError when the MCP url or JWT secret is unset and
    httpx.HTTPStatusError on a non-2xx answer (no billing routes mounted is a 404).
    """
    app_root_url = settings.app_root_url
    jwt_secret = settings.jwt_secret
    if app_root_url is None or jwt_secret is None:
        raise DaimonError("Top-ups need DAIMON_MCP__PUBLIC_URL and DAIMON_MCP__JWT_SECRET.")
    # Publish the registry row before the independently connected MCP verifier
    # can receive this request.
    async with session_factory.begin() as session:
        token = await mint_panel_mcp_token(
            session,
            account_id=account_id,
            secret=jwt_secret.get_secret_value().encode(),
            now=datetime.now(UTC),
        )
    jti = token_jti(token)
    try:
        response = await http_client.post(
            f"{app_root_url.rstrip('/')}/billing/checkout",
            json={"amount": amount},
            headers={"Authorization": f"Bearer {token}"},
        )
        response.raise_for_status()
        return str(response.json()["url"])
    finally:
        try:
            async with session_factory.begin() as session:
                await revoke_mcp_token(session, jti=jti, now=datetime.now(UTC))
        except Exception as exc:  # boundary: cleanup must preserve the checkout outcome
            log.warning("billing_panel.checkout_revoke_failed", error_type=type(exc).__name__)
