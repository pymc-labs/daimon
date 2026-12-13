"""Model spend: what the organization's Anthropic use cost, over a window of UTC days.

`spend_report` reads the billed cost report; `spend_keys` prices each API key's token use
at list prices, an estimate the cost report can't break down. Reads only. Each result has
the window, the days that have data, the total and breakdowns: the top groups by cost, and
the rest in one row.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Iterable, Mapping
from types import MappingProxyType
from typing import Annotated, Final, Literal, TypedDict

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _host
from daimon.adapters.mcp.tools.integrations.spend import api, calc
from daimon.adapters.mcp.tools.integrations.spend.calc import Row
from daimon.core.pricing import AGENT_PRICING_CHECKED_ON
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, Field

SPEND: Final = _host.Family("spend", "Anthropic")
DEFAULT_DAYS: Final = 7
MAX_DAYS: Final = 93
TOP: Final = 12

LAG_BILLED: Final = (
    "The cost report runs one or two days behind, so a period ending today often has no rows "
    "for today: that is the delay, not a drop in spend."
)
LAG_KEYS: Final = (
    "The usage report runs one or two days behind, so a key can look quiet when it isn't."
)
ESTIMATE: Final = (
    "These are estimates, not billed amounts: tokens times the list prices Daimon meters with "
    f"(checked {AGENT_PRICING_CHECKED_ON}). Use them to compare keys, not to match an invoice."
)
UNNAMED_NOTE: Final = "Some names couldn't be read, so those show as unnamed."


class Share(BaseModel):
    label: str
    """The group's name, or a plain label ("Unnamed key 2 of 3")."""
    usd: float
    id: str | None = None
    """The workspace's or key's id, for the agent; never shown in a label."""


class Spend(_host.Answer):
    """One window's spend: billed, or estimated per key."""

    kind: Literal["billed", "estimated"]
    since: str
    until: str
    data_from: str | None = None
    """The first day with data, when the report has fewer days than asked."""
    data_to: str | None = None
    total_usd: float
    """Of the use with a list price; `not_included` names the rest."""
    rows: int
    breakdowns: dict[str, list[Share]] = Field(default_factory=dict[str, list[Share]])
    """Per group the top groups by cost, then a "(N more)" row for the rest."""
    not_included: list[str] = Field(default_factory=list[str])
    """Models with no list price: their use is in no total or breakdown."""
    notes: list[str] = Field(default_factory=list[str])


def _today() -> dt.date:
    return dt.datetime.now(dt.UTC).date()


def _window(since: str, until: str) -> tuple[dt.date, dt.date]:
    """The days asked for: ending today (UTC) without `until`, seven days without `since`."""
    try:
        end = dt.date.fromisoformat(until) if until else _today()
        start = dt.date.fromisoformat(since) if since else end - dt.timedelta(DEFAULT_DAYS - 1)
    except ValueError:
        raise ToolError("Dates must look like 2026-01-31. Nothing was looked up.") from None
    if start > end:
        raise ToolError(
            f"The first day ({start}) is after the last ({end}). Nothing was looked up."
        )
    if (days := (end - start).days + 1) > MAX_DAYS:
        raise ToolError(
            f"That is {days} days; spend can be read for {MAX_DAYS} at most. Ask for a shorter "
            "period."
        )
    return start, end


def _labels(ids: Iterable[str], names: api.Names, unnamed: str) -> dict[str, str]:
    """Each id's name, else a plain numbered label; "" is the default workspace."""
    nameless = sorted({i for i in ids if i and i not in names.by_id})
    out = {i: " ".join(n.split()) for i, n in names.by_id.items()} | {"": "Default workspace"}
    for n, i in enumerate(nameless, 1):
        out[i] = unnamed if len(nameless) == 1 else f"{unnamed} {n} of {len(nameless)}"
    return out


def _breakdown(
    rows: list[Row], group: Callable[[Row], str], label: Mapping[str, str]
) -> list[Share]:
    """The priced rows' cost per group, largest first, the rest in one row."""
    totals: dict[str, float] = {}
    for r in rows:
        if r.usd is not None:
            totals[group(r)] = totals.get(group(r), 0.0) + r.usd
    pairs = sorted(totals.items(), key=lambda kv: (-kv[1], label.get(kv[0], kv[0])))
    shown = [
        Share(label=label.get(k, k), usd=round(v, 2), id=k if k in label and k else None)
        for k, v in pairs[:TOP]
    ]
    if len(pairs) > TOP:
        rest = round(sum(v for _, v in pairs[TOP:]), 2)
        shown.append(Share(label=f"({len(pairs) - TOP} more)", usd=rest))
    return shown


def _total(rows: list[Row]) -> float:
    return round(sum(r.usd for r in rows if r.usd is not None), 2)


class _Days(TypedDict):
    data_from: str | None
    data_to: str | None


def _days(rows: list[Row], start: dt.date, end: dt.date) -> _Days:
    days = sorted({r.day for r in rows})
    if not days or (days[0], days[-1]) == (start, end):
        return {"data_from": None, "data_to": None}
    return {"data_from": days[0].isoformat(), "data_to": days[-1].isoformat()}


Day = Annotated[str, Field(description="A day, YYYY-MM-DD (UTC), included.")]
_PLAIN: Final[Mapping[str, str]] = MappingProxyType({})


def register(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(annotations=_host.tool_annotations("spend_report"))
    async def spend_report(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, since: Day = "", until: Day = ""
    ) -> Spend:
        """The organization's billed Anthropic spend, from the provider's cost report: the
        real meter, not an estimate. The total, then cost by day, model and workspace. The
        last 7 days unless since and until are given (93 days at most; without until it
        ends today). The report runs 1-2 days behind. For you, not to pass on: for which
        API key is spending, use spend_keys."""
        use = await _host.begin(
            runtime, ctx, SPEND, "spend_report", {"since": since, "until": until}
        )
        start, end = _window(since, until)
        secret = api.admin_key(use.key)
        costs = await api.costs(secret, start, end)
        usage = await api.usage(secret, start, end, "workspace_id")
        workspaces = await api.names(secret, "workspaces")
        try:
            rows = calc.join(costs, usage)
        except ValueError:
            raise ToolError(api.unreadable()) from None
        label = _labels((r.group for r in rows), workspaces, "Unnamed workspace")
        return Spend(
            kind="billed",
            since=start.isoformat(),
            until=end.isoformat(),
            **_days(rows, start, end),
            total_usd=_total(rows),
            rows=len(rows),
            breakdowns={
                "day": _breakdown(rows, lambda r: r.day.isoformat(), _PLAIN),
                "model": _breakdown(rows, lambda r: r.model, _PLAIN),
                "workspace": _breakdown(rows, lambda r: r.group, label),
            },
            notes=[LAG_BILLED, *([] if workspaces.complete else [UNNAMED_NOTE])],
        )

    @mcp.tool(annotations=_host.tool_annotations("spend_keys"))
    async def spend_keys(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, since: Day = "", until: Day = ""
    ) -> Spend:
        """Anthropic token use per API key, priced into estimated spend: the split the
        billed report doesn't have. Answers which key is spending. The last 7 days unless
        since and until are given (93 days at most). These amounts are usage times list
        price and won't match an invoice; a model with no list price is named and left out.
        For you, not to pass on: for billed totals, use spend_report."""
        use = await _host.begin(runtime, ctx, SPEND, "spend_keys", {"since": since, "until": until})
        start, end = _window(since, until)
        secret = api.admin_key(use.key)
        usage = await api.usage(secret, start, end, "api_key_id")
        keys = await api.names(secret, "api_keys")
        rows = calc.by_key(usage)
        notes = [ESTIMATE, LAG_KEYS]
        if unpriced := calc.unpriced(rows):
            notes.append(
                f"Not included: use of {', '.join(unpriced)}. Daimon has no list price for "
                "it, so the total and the breakdowns leave it out."
            )
        if long := calc.long_prompt(rows):
            notes.append(
                f"{', '.join(long)} costs more for prompts over 100,000 tokens, and the "
                "usage report can't tell those apart, so its estimate may be low."
            )
        if not keys.complete:
            notes.append(UNNAMED_NOTE)
        named = _labels((r.group for r in rows if r.usd is not None), keys, "Unnamed key")
        return Spend(
            kind="estimated",
            since=start.isoformat(),
            until=end.isoformat(),
            **_days(rows, start, end),
            total_usd=_total(rows),
            rows=len(rows),
            breakdowns={
                "key": _breakdown(rows, lambda r: r.group, named),
                "model": _breakdown(rows, lambda r: r.model, _PLAIN),
            },
            not_included=unpriced,
            notes=notes,
        )


__all__ = ["SPEND", "Share", "Spend", "register"]
