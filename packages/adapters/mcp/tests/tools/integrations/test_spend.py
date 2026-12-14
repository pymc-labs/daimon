"""Model spend against a fake admin API: the window each report asks for, the cursor it
follows, the billed and estimated totals, and the list prices behind the estimate."""

from __future__ import annotations

import datetime as dt
from typing import Any

import httpx
import pytest
from daimon.adapters.mcp.tools.integrations import spend
from daimon.adapters.mcp.tools.integrations.spend import api, calc
from daimon.adapters.mcp.tools.integrations.spend.api import CacheCreation, Cost, Usage
from daimon.core.key_home import SavedKey
from daimon.core.pricing import AGENT_PRICING_CHECKED_ON, MODEL_PRICING
from daimon.core.token_renewal import REMOVED, UNCHECKED
from fastmcp.exceptions import ToolError

from .conftest import Rig, Vendor, after_reads, fake_vendor

SECRET = "sk-ant-admin01-0123456789abcdef"
DAY1, DAY2 = "2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z"
MILLION = 1_000_000


def _bucket(start: str, *results: dict[str, Any]) -> dict[str, Any]:
    return {"starting_at": start, "ending_at": start, "results": list(results)}


def _workspaces(request: httpx.Request) -> httpx.Response:
    """Two list pages, continued after the first page's last id."""
    assert request.url.params["include_archived"] == "true"
    if request.url.params.get("after_id") is None:
        page = {"data": [{"id": "ws1", "name": "Research"}], "has_more": True,
                "first_id": "ws1", "last_id": "ws1"}  # fmt: skip
        return httpx.Response(200, json=page)
    assert request.url.params["after_id"] == "ws1"
    page = {"data": [{"id": "ws2", "name": " Ops\nteam "}], "has_more": False,
            "first_id": "ws2", "last_id": "ws2"}  # fmt: skip
    return httpx.Response(200, json=page)


def _admin(request: httpx.Request) -> httpx.Response:
    assert request.headers["x-api-key"] == SECRET
    assert request.headers["anthropic-version"] == "2023-06-01"
    path, page = request.url.path, request.url.params.get("page")
    if path.endswith("/cost_report"):
        if page is None:
            first = _bucket(DAY1, {"amount": "151", "workspace_id": "ws1",
                                   "model": "claude-opus-5-5"},
                            {"amount": "25", "workspace_id": "ws2", "model": "claude-opus-5-5"},
                            {"amount": "5", "workspace_id": "ws9", "model": "claude-opus-5-5"})  # fmt: skip
            return httpx.Response(200, json={"data": [first], "has_more": True, "next_page": "p2"})
        assert page == "p2"
        last = _bucket(DAY2, {"amount": "50", "workspace_id": None, "model": None})
        return httpx.Response(200, json={"data": [last], "has_more": False})
    if path.endswith("/usage_report/messages"):
        rows = [
            {"workspace_id": "ws1", "api_key_id": "k1", "model": "claude-fable-5-2",
             "uncached_input_tokens": MILLION, "output_tokens": MILLION},
            {"workspace_id": "ws1", "api_key_id": "k1", "model": "claude-haiku-5-5-20261001",
             "uncached_input_tokens": MILLION},
            {"workspace_id": "ws1", "api_key_id": "k2", "model": "claude-opus-4-1",
             "uncached_input_tokens": MILLION},
        ]  # fmt: skip
        return httpx.Response(200, json={"data": [_bucket(DAY1, *rows)], "has_more": False})
    if path.endswith("/workspaces"):
        return _workspaces(request)
    if path.endswith("/api_keys"):
        return httpx.Response(500, json={})
    raise AssertionError(path)


@pytest.fixture
def admin(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> Vendor:
    monkeypatch.setattr(spend, "_today", lambda: dt.date(2026, 11, 2))
    rig.home.keys["spend"] = SavedKey(
        {"admin_key": SECRET, "organization": "Example org"}, "shared", "v1"
    )
    return fake_vendor(monkeypatch, "api.anthropic.com", _admin)


def test_prices_come_from_the_metering_table_by_exact_name() -> None:
    assert calc.rates("claude-fable-5-2") is MODEL_PRICING["claude-fable-5-2"]
    assert calc.rates("claude-haiku-4-5-20251001") is MODEL_PRICING["claude-haiku-4-5"]
    for unknown in ("claude-opus-4-1", "claude-opus-9", "claude-sonnet", "opus"):
        assert calc.rates(unknown) is None, f"{unknown} is never priced as a family"
    use = Usage(
        uncached_input_tokens=MILLION,
        cache_read_input_tokens=MILLION,
        cache_creation=CacheCreation(
            ephemeral_5m_input_tokens=MILLION, ephemeral_1h_input_tokens=MILLION
        ),
        output_tokens=MILLION,
    )
    fable = MODEL_PRICING["claude-fable-5-2"]
    assert calc.estimate("claude-fable-5-2", use) == round(
        fable.input + fable.cache_read + fable.cache_write + fable.input * 2 + fable.output, 6
    )
    assert calc.estimate("claude-opus-4-1", use) is None, "unpriced, never $0"


def test_billed_rows_join_cost_and_use_by_day_workspace_and_model() -> None:
    day = dt.date(2026, 11, 1)
    costs = [(day, Cost(amount="100", workspace_id="ws1", model="m")),
             (day, Cost(amount="50", workspace_id="ws1", model="m"))]  # fmt: skip
    usage = [(day, Usage(workspace_id=None, model="m"))]
    rows = calc.join(costs, usage)
    assert rows == [calc.Row(day, "m", "", 0.0), calc.Row(day, "m", "ws1", 1.5)]
    with pytest.raises(ValueError):
        calc.join([(day, Cost(amount="lots"))], [])


async def test_the_billed_report_follows_each_cursor_and_names_every_workspace(
    rig: Rig, admin: Vendor
) -> None:
    out = await rig.call("spend_report", {"since": "2026-11-01"})
    first = admin.calls[0].url
    assert first.path == "/v1/organizations/cost_report"
    assert first.params.get_list("group_by[]") == ["workspace_id", "description"]
    assert (first.params["starting_at"], first.params["ending_at"]) == (
        "2026-11-01T00:00:00Z",
        "2026-11-03T00:00:00Z",
    ), "the last day is included"
    assert (first.params["bucket_width"], first.params["limit"]) == ("1d", "31")
    assert admin.calls[1].url.params["page"] == "p2"
    usage = admin.calls[2].url.params.get_list("group_by[]")
    assert usage == ["workspace_id", "model"]
    assert [c.url.params.get("after_id") for c in admin.calls[3:]] == [None, "ws1"]
    assert (out["kind"], out["since"], out["until"]) == ("billed", "2026-11-01", "2026-11-02")
    assert out["total_usd"] == 2.31
    assert out["breakdowns"]["workspace"] == [
        {"label": "Research", "usd": 1.51, "id": "ws1"},
        {"label": "Default workspace", "usd": 0.5, "id": None},
        {"label": "Ops team", "usd": 0.25, "id": "ws2"},
        {"label": "Unnamed workspace", "usd": 0.05, "id": "ws9"},
    ]
    assert out["breakdowns"]["model"][1] == {"label": "Not tied to a model", "usd": 0.5, "id": None}
    assert (out["data_from"], out["data_to"]) == (None, None), "every day had data"
    assert out["notes"] == [spend.LAG_BILLED]


@pytest.mark.parametrize(
    ("failing", "said"), [(False, REMOVED), (True, UNCHECKED)], ids=["removed", "unreadable"]
)
@pytest.mark.parametrize(("reads", "sent"), [(2, 1), (5, 4)], ids=["report-page", "name-page"])
async def test_a_key_removed_or_unreadable_between_two_pages_stops_the_next(
    rig: Rig, admin: Vendor, monkeypatch: pytest.MonkeyPatch, failing: bool, said: str,
    reads: int, sent: int,
) -> None:  # fmt: skip
    """The admin key is read again before each page (`token_renewal.current`): removed, or
    unreadable, after the cost report's first page or the workspace list's first page, the
    next page is never asked for, and a name list ends the call rather than show names as
    missing."""
    after_reads(monkeypatch, rig.home, "spend", reads, failing=failing)
    with pytest.raises(ToolError) as caught:
        await rig.call("spend_report", {})
    assert str(caught.value) == said.format(name="Anthropic")
    assert len(admin.calls) == sent


@pytest.mark.parametrize("page", [{"data": [], "has_more": True}, "bound"])
async def test_a_name_list_that_can_t_be_followed_says_names_are_missing(
    rig: Rig, admin: Vendor, monkeypatch: pytest.MonkeyPatch, page: object
) -> None:
    if page == "bound":
        monkeypatch.setattr(api, "MAX_NAME_PAGES", 1)
    else:
        admin.default = lambda r: (
            httpx.Response(200, json=page) if r.url.path.endswith("/workspaces") else _admin(r)
        )
    out = await rig.call("spend_report", {})
    assert out["notes"] == [spend.LAG_BILLED, spend.UNNAMED_NOTE]
    labels = [s["label"] for s in out["breakdowns"]["workspace"]]
    assert all("ws" not in label for label in labels), labels


async def test_a_report_that_says_more_but_not_where_is_refused(rig: Rig, admin: Vendor) -> None:
    admin.reply = httpx.Response(200, json={"data": [], "has_more": True})
    with pytest.raises(ToolError, match="Anthropic"):
        await rig.call("spend_report", {})
    assert len(admin.calls) == 1


async def test_the_estimate_names_each_key_and_leaves_out_what_it_can_t_price(
    rig: Rig, admin: Vendor
) -> None:
    out = await rig.call("spend_keys", {"since": "2026-10-31"})
    assert admin.calls[0].url.params.get_list("group_by[]") == ["api_key_id", "model"]
    assert out["kind"] == "estimated" and out["total_usd"] == 48.1
    assert out["breakdowns"]["key"] == [{"label": "Unnamed key", "usd": 48.1, "id": "k1"}]
    assert out["not_included"] == ["claude-opus-4-1"]
    assert (out["data_from"], out["data_to"]) == ("2026-11-01", "2026-11-01")
    assert out["notes"] == [
        spend.ESTIMATE,
        spend.LAG_KEYS,
        "Not included: use of claude-opus-4-1. Daimon has no list price for it, so the total "
        "and the breakdowns leave it out.",
        "claude-haiku-5-5-20261001 costs more for prompts over 100,000 tokens, and the usage "
        "report can't tell those apart, so its estimate may be low.",
        spend.UNNAMED_NOTE,
    ], "the key list failed"
    assert "estimates" in out["notes"][0] and AGENT_PRICING_CHECKED_ON in out["notes"][0]


async def test_a_long_breakdown_ends_in_one_row_for_the_rest() -> None:
    day = dt.date(2026, 11, 1)
    rows = [calc.Row(day, f"m{i:02}", "x", float(i)) for i in range(15)]
    shown = spend._breakdown(rows, lambda r: r.model, {})  # pyright: ignore[reportPrivateUsage]
    assert len(shown) == 13 and shown[0].label == "m14"
    assert (shown[-1].label, shown[-1].usd) == ("(3 more)", 3.0)


@pytest.mark.parametrize(
    ("args", "says"),
    [
        ({"since": "yesterday"}, "Dates must look like 2026-01-31"),
        ({"since": "2026-11-03"}, "is after the last"),
        ({"since": "2026-01-01"}, "spend can be read for 93 at most"),
    ],
)
async def test_a_window_spend_can_t_read_is_refused_first(
    rig: Rig, admin: Vendor, args: dict[str, str], says: str
) -> None:
    with pytest.raises(ToolError, match=says):
        await rig.call("spend_report", args)
    assert admin.calls == []


async def test_only_an_admin_key_is_sent_and_it_never_comes_back(
    rig: Rig, admin: Vendor, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig.home.keys["spend"] = SavedKey({"admin_key": "sk-ant-api03-x"}, "shared", "v1")
    with pytest.raises(ToolError) as caught:
        await rig.call("spend_keys", {})
    assert str(caught.value) == api.NO_KEY_VALUE and admin.calls == []
    rig.home.keys["spend"] = SavedKey({"admin_key": SECRET}, "shared", "v1")
    admin.reply = httpx.Response(200, json={"data": [], "has_more": True, "next_page": SECRET})
    with pytest.raises(ToolError) as caught:
        await rig.call("spend_report", {})
    assert len(admin.calls) == 1, "a cursor holding the key is never sent"
    admin.reply = httpx.Response(200, json={"data": [], "has_more": True, "next_page": "n"})
    monkeypatch.setattr(api, "MAX_PAGES", 2)
    with pytest.raises(ToolError, match="more than 2 pages"):
        await rig.call("spend_report", {})
    admin.reply = httpx.Response(403, text=SECRET)
    with pytest.raises(ToolError) as caught:
        await rig.call("spend_report", {})
    assert SECRET not in str(caught.value)
    assert str(caught.value).startswith("Anthropic doesn't allow this with the saved")
