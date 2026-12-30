"""Executable record: a GPT or Gemini turn shows the same debit in every chat footer.

Discord, Slack and Teams read one core rule (`LATE_TURN_COSTS.turn_debit`), the pricing
the usage outbox settles with, markup included; a web reply shows the same debit
(`web_chat.priced`). An unpriced model, a partial reading or
usage not reported yet shows no cost. A GPT turn's usage reported after the turn ended
is edited into the footer it posted, until a later turn starts in its thread (that turn
may edit the message). A debit priced from an estimate says so; an exact report read
later replaces it, and none may come. Deliberate gaps are recorded in `DELIBERATE_GAPS`.
"""

from __future__ import annotations

import ast
import asyncio
import contextlib
import inspect
import itertools
import re
import textwrap
import uuid
from collections.abc import Callable
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from daimon.adapters.discord.lifecycle import DiscordTurnLifecycle
from daimon.adapters.slack.lifecycle import SlackTurnLifecycle
from daimon.adapters.teams.lifecycle import TeamsTurnLifecycle
from daimon.core import usage_recording
from daimon.core.pricing import ProviderPrice, provider_prices
from daimon.core.provider_turn_cost import LATE_TURN_COSTS
from daimon.core.selfhosted_usage import record_selfhosted_usage
from daimon.core.turn import run
from daimon.core.turn.outcomes import SideCost, TurnObservation
from daimon.core.turn.side_costs import count_helper_cost, follow_helper
from daimon.core.turn.state import TextBlock, ToolUseBlock, TurnState, UsageTotals
from daimon.core.usage_totals import ProviderUsageTotals
from daimon.testing.builders import plain_turn_deps
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.turn_fakes import run_prepared
from microsoft_teams.api import MessageActivityInput, SentActivity
from mux.contracts.ids import ResourceRef
from mux.contracts.usage import UsageObservation
from mux.profiles.openai import PERSISTENT_WORKSPACE
from mux.testing.drivers.anthropic.ma import sse_response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from packages.core.tests.child_thread_support import (
    FANOUT,
    FIRST,
    LEAD_MODEL,
    FanoutMA,
    prepared_fanout,
    recorded,
)

# Observation rates per 1M tokens: input 0.10, output 0.50 (gpt-6-luna);
# input 0.30, output 2.50 (gemini-3.5-flash-lite). 100k in and 10k out cost 0.015 and 0.055.
_PRICED = [("openai", "gpt-6-luna", "$0.015"), ("gemini", "gemini-3.5-flash-lite", "$0.055")]
_PLATFORMS = ["discord", "slack", "teams"]
_ROOT = Path(__file__).resolve().parents[2]
_ids = itertools.count()

#: Paths that never edit a late GPT debit into a footer, and why.
DELIBERATE_GAPS = {
    "scheduler durable re-reads": "settle in another process, which holds no footer to edit",
    "MCP edit and tidy tools": "edit in the MCP server's process; a later turn in the thread"
    " stops the late edit, but an edit from another thread's turn is not seen",
}


def _observation(
    provider: str,
    model: str,
    *,
    completeness: str = "measured",
    revision: int = 1,
    final: bool = False,
    session: str = "session",
) -> UsageObservation:
    measured = completeness != "unknown"
    return UsageObservation(
        id="usage",
        revision=revision,
        session=ResourceRef(
            id=session, kind="session", provider=provider, account_scope_id="account"
        ),
        model={"provider": provider, "id": model},
        turn_id="turn",
        grain="turn",
        basis="cumulative",
        input_tokens=100_000 if measured else None,
        input_cached_tokens=0 if measured else None,
        output_tokens=10_000 if measured else None,
        completeness=completeness,
        observed_at=datetime.now(UTC),
        final=final,
    )


def _totals(provider: str, model: str, *, completeness: str = "measured") -> ProviderUsageTotals:
    return ProviderUsageTotals().add_observation(
        _observation(provider, model, completeness=completeness)
    )


def _common(markup: Decimal = Decimal(1), model_id: str = "m") -> dict[str, Any]:
    return {"agent_name": "Agent", "markup": markup, "model_id": model_id}


async def _footer(platform: str, totals: ProviderUsageTotals, markup: Decimal = Decimal(1)) -> str:
    """The text the platform's finished-turn footer carries for the turn's cost."""
    state = TurnState(usage_totals=totals)
    if platform == "teams":
        teams = TeamsTurnLifecycle(
            sender=None, conversation_id="c", service_url=None, cancel_key="k", **_common(markup)
        )
        return await teams._summary(state) or ""
    if platform == "discord":
        lifecycle: DiscordTurnLifecycle | SlackTurnLifecycle = DiscordTurnLifecycle(
            send=None, edit=None, **_common(markup)
        )
    else:
        lifecycle = SlackTurnLifecycle(
            client=None, channel="C", thread_ts="1.0", cancel=asyncio.Event(), author_id="U",
            register=lambda *a: None, deregister=lambda *a: None, **_common(markup),
        )  # fmt: skip
    lifecycle._apply_usage(state)
    return lifecycle._state.cost_str or ""


@pytest.mark.parametrize("platform", _PLATFORMS)
@pytest.mark.parametrize(("provider", "model", "cost"), _PRICED)
async def test_priced_provider_turn_footer_shows_the_debit_on_every_platform(
    platform: str, provider: str, model: str, cost: str
) -> None:
    footer = await _footer(platform, _totals(provider, model))
    assert cost in footer, f"{platform} footer should show {cost}, got {footer!r}"


@pytest.mark.parametrize("platform", _PLATFORMS)
async def test_provider_turn_footer_shows_the_marked_up_debit(platform: str) -> None:
    footer = await _footer(platform, _totals("openai", "gpt-6-luna"), Decimal(2))
    assert "$0.03" in footer, f"{platform} footer should show the marked-up debit, got {footer!r}"


@pytest.mark.parametrize("platform", _PLATFORMS)
@pytest.mark.parametrize(
    "totals",
    [
        _totals("openai", "gpt-unpriced"),
        _totals("openai", "gpt-6-luna", completeness="partial"),
        _totals("selfhosted", "gpt-6-luna"),
        ProviderUsageTotals(),
    ],
    ids=["unpriced model", "partial reading", "unknown infrastructure", "no usage"],
)
async def test_provider_turn_footer_omits_a_cost_it_cannot_settle(
    platform: str, totals: ProviderUsageTotals
) -> None:
    footer = await _footer(platform, totals)
    assert "$" not in footer, f"{platform} footer must not guess a cost, got {footer!r}"


class _Slack:
    """Records Slack posts and updates; each post gets the next ts."""

    def __init__(self) -> None:
        self.writes: list[dict[str, Any]] = []

    async def chat_postMessage(self, **kwargs: Any) -> dict[str, str]:
        self.writes.append(kwargs)
        return {"ts": f"1.{len(self.writes)}"}

    async def chat_update(self, **kwargs: Any) -> dict[str, str]:
        self.writes.append(kwargs)
        return {"ts": kwargs["ts"]}


class _Teams:
    async def send(
        self, conversation_id: str, activity: MessageActivityInput, *, service_url: str | None
    ) -> SentActivity:
        self.writes.append(activity.model_dump_json())
        return SentActivity(id=activity.id or f"m-{len(self.writes)}", activity_params=activity)

    def __init__(self) -> None:
        self.writes: list[str] = []


async def _finish_turn(
    platform: str,
    totals: UsageTotals,
    outcome: TurnObservation | None = None,
    model_id: str = "m",
) -> Callable[[], list[str]]:
    """Run a finished turn through the platform; reads every write it made, as text."""
    with outcome.activate() if outcome else contextlib.nullcontext():
        return await _finish(platform, totals, model_id)


async def _finish(
    platform: str, totals: UsageTotals, model_id: str = "m"
) -> Callable[[], list[str]]:
    state = TurnState(content=[TextBlock(kind="text", text="The answer.")], usage_totals=totals)
    lifecycle, writes = _lifecycle(platform, model_id)
    await lifecycle.on_terminal_success(state)
    return writes


def _lifecycle(platform: str, model_id: str) -> tuple[Any, Callable[[], list[str]]]:
    """The platform's own lifecycle, and every write it made, as text."""
    if platform == "discord":
        writes: list[Any] = []

        async def send(**kwargs: Any) -> SimpleNamespace:
            writes.append(kwargs)
            return SimpleNamespace(id=next(_ids))

        async def edit(message: object, **kwargs: Any) -> None:
            writes.append(kwargs)

        discord = DiscordTurnLifecycle(
            send=send, edit=edit, in_dm=False, **_common(model_id=model_id)
        )
        # The answer's last line is its summary line (`embed.summary_line`).
        return discord, lambda: [
            str(write.get("content") or "").rsplit("\n", 1)[-1] for write in writes
        ]
    if platform == "slack":
        client = _Slack()
        slack = SlackTurnLifecycle(
            client=client, channel="C", thread_ts="1.0", cancel=asyncio.Event(), author_id="U",
            register=lambda *a: None, deregister=lambda *a: None, **_common(model_id=model_id),
        )  # fmt: skip
        return slack, lambda: [str(write["blocks"]) for write in client.writes]
    sender = _Teams()
    teams = TeamsTurnLifecycle(
        sender=sender, conversation_id="c", service_url=None, cancel_key="k",
        **_common(model_id=model_id),
    )  # fmt: skip
    return teams, lambda: list(sender.writes)


def _settle(observation: UsageObservation) -> None:
    """What the GPT recorder hands over once a revision of the turn's usage settled."""
    LATE_TURN_COSTS.settle(
        observation,
        price=provider_prices(PERSISTENT_WORKSPACE.profile_id).get(("openai", "gpt-6-luna")),
        infrastructure_usd=Decimal(0),
        markup=Decimal(1),
    )


@pytest.mark.parametrize("platform", _PLATFORMS)
async def test_late_gpt_usage_is_edited_into_the_footer_on_every_platform(platform: str) -> None:
    """Usage unknown at the end shows no cost; its measured revision edits the debit in."""
    session = f"late-{platform}"
    unknown = _observation("openai", "gpt-6-luna", completeness="unknown", session=session)
    writes = await _finish_turn(platform, ProviderUsageTotals().add_observation(unknown))
    ended = writes()
    assert ended and not any("$0.015" in write for write in ended), f"{platform}: {ended}"
    _settle(_observation("openai", "gpt-6-luna", revision=2, final=True, session=session))
    await LATE_TURN_COSTS.wait()
    late = writes()[len(ended) :]
    assert any("$0.015" in write for write in late), f"{platform} never edited it in: {late}"


async def test_a_web_reply_takes_the_late_gpt_debit(db_session) -> None:
    """Web chat prices a reply from its requests' usage whenever it is read, so usage
    reported after the reply ended shows, whichever process recorded it."""
    from daimon.core.stores import usage_events, web_chat
    from daimon.core.stores.domain import WebMessageBlocks, WebMessageRow
    from daimon.testing.factories import make_tenant

    tenant = await make_tenant(db_session)
    reply = WebMessageRow(
        id=uuid.uuid4(), tenant_id=tenant.id, thread_id=uuid.uuid4(), role="assistant",
        content="ok", blocks=WebMessageBlocks(), turn_id=None, status="done", cost_usd=None,
        duration_ms=1, feedback=None, seq=1, created_at=datetime.now(UTC),
        usage_refs=[{"session_id": "web", "event_id": "usage"}],
    )  # fmt: skip
    [ended] = await web_chat.priced(db_session, [reply], markup=Decimal(1))
    assert ended.cost_usd is None
    late = _observation("openai", "gpt-6-luna", revision=2, final=True, session="web")
    late = late.model_copy(update={"input_cache_write_tokens": 0})
    await usage_events.project_revision(
        db_session,
        tenant_id=tenant.id,
        platform_user_id=None,
        observation=late,
        initial=True,
        channel_id=None,
    )
    [read] = await web_chat.priced(db_session, [reply], markup=Decimal(1))
    assert f"${read.cost_usd:.3f}" == "$0.015" and not read.cost_estimated


@pytest.mark.parametrize("platform", _PLATFORMS)
async def test_usage_settled_before_the_footer_renders_is_shown_at_once(platform: str) -> None:
    """A re-read can beat the terminal render: the footer then takes that debit."""
    session = f"early-{platform}"
    unknown = _observation("openai", "gpt-6-luna", completeness="unknown", session=session)
    _settle(_observation("openai", "gpt-6-luna", revision=2, final=True, session=session))
    shown = (await _finish_turn(platform, ProviderUsageTotals().add_observation(unknown)))()
    assert any("$0.015" in write for write in shown), f"{platform} footer missed it: {shown}"


@pytest.mark.parametrize("platform", _PLATFORMS)
async def test_a_selfhosted_footer_shows_the_settled_debit_of_its_requests(platform: str) -> None:
    """Each request settles as it is recorded; the footer shows their sum once all did."""
    session = f"selfhosted-{platform}"
    requests = [
        _observation("selfhosted", "acme/model", session=session).model_copy(
            update={"id": f"request-{n}", "grain": "model_request", "basis": "increment"}
        )
        for n in (1, 2)
    ]
    totals = ProviderUsageTotals()
    for request in requests:
        totals = totals.add_observation(request)
    price = ProviderPrice(
        "selfhosted", "acme/model", date(2026, 1, 1), Decimal("0.1"), Decimal("0.5"), Decimal(0)
    )
    LATE_TURN_COSTS.settle(
        requests[0], price=price, infrastructure_usd=Decimal(0), markup=Decimal(1)
    )
    assert "$" not in await _footer(platform, totals), "one request is not settled yet"
    LATE_TURN_COSTS.settle(
        requests[1], price=price, infrastructure_usd=Decimal(0), markup=Decimal(1)
    )
    footer = await _footer(platform, totals)
    assert "$0.03" in footer, f"{platform} footer should show both requests, got {footer!r}"


@pytest.mark.parametrize("platform", _PLATFORMS)
async def test_an_estimated_debit_is_marked_in_every_footer_until_reported(platform: str) -> None:
    """At render, and when a late estimate is edited in; the exact report drops the mark."""
    session = f"estimate-{platform}"
    estimate = _observation("openai", "gpt-6-luna", revision=2, session=session)
    _settle(estimate.model_copy(update={"estimated": True}))
    shown = (await _finish_turn(platform, ProviderUsageTotals().add_observation(estimate)))()
    assert any("$0.015 (estimate)" in write for write in shown), f"{platform}: {shown}"
    late = f"late-estimate-{platform}"
    unknown = _observation("openai", "gpt-6-luna", completeness="unknown", session=late)
    writes = await _finish_turn(platform, ProviderUsageTotals().add_observation(unknown))
    ended = len(writes())
    guessed = _observation("openai", "gpt-6-luna", revision=2, session=late)
    _settle(guessed.model_copy(update={"estimated": True}))
    await LATE_TURN_COSTS.wait()
    assert any("$0.015 (estimate)" in w for w in writes()[ended:]), f"{platform}: {writes()}"
    ended = len(writes())
    _settle(_observation("openai", "gpt-6-luna", revision=3, final=True, session=late))
    await LATE_TURN_COSTS.wait()
    exact = writes()[ended:]
    assert exact and not any("estimate" in w for w in exact), f"{platform}: {exact}"


def _with_helpers(platform: str, *side: SideCost) -> TurnObservation:
    """A turn whose helpers used `side`, as its desk records it."""
    outcome = TurnObservation(None, None, platform, thread_id=f"helpers-{platform}")
    outcome.side_costs.update({f"ask-{n}": cost for n, cost in enumerate(side)})
    return outcome


@pytest.mark.parametrize("platform", _PLATFORMS)
async def test_every_footer_counts_what_the_helpers_used(platform: str) -> None:
    """$0.015 of its own and $0.5 of a helper's: one sum, the estimate wording while a helper
    has not reported, and no cost at all while the turn's own is unknown."""
    own = _totals("openai", "gpt-6-luna")
    exact = await _finish_turn(platform, own, _with_helpers(platform, SideCost(Decimal("0.5"))))
    assert any("$0.515" in write for write in exact()), f"{platform}: {exact()}"
    unsure = await _finish_turn(
        platform, own, _with_helpers(platform, SideCost(Decimal("0.5")), SideCost(None))
    )
    assert any("$0.515 (estimate)" in w for w in unsure()), f"{platform}: {unsure()}"
    guessed = await _finish_turn(
        platform, own, _with_helpers(platform, SideCost(Decimal("0.5"), estimated=True))
    )
    assert any("$0.515 (estimate)" in w for w in guessed()), f"{platform}: {guessed()}"
    nothing = ProviderUsageTotals()
    blank = await _finish_turn(platform, nothing, _with_helpers(platform, SideCost(Decimal("0.5"))))
    assert not any("$" in write for write in blank()), f"{platform} showed a helper alone"


@pytest.mark.parametrize("platform", _PLATFORMS)
async def test_a_late_debit_is_edited_in_with_what_the_helpers_used(platform: str) -> None:
    session = f"late-helpers-{platform}"
    unknown = _observation("openai", "gpt-6-luna", completeness="unknown", session=session)
    outcome = _with_helpers(platform, SideCost(Decimal("0.5")))
    writes = await _finish_turn(platform, ProviderUsageTotals().add_observation(unknown), outcome)
    ended = len(writes())
    _settle(_observation("openai", "gpt-6-luna", revision=2, final=True, session=session))
    await LATE_TURN_COSTS.wait()
    late = writes()[ended:]
    assert any("$0.515" in write for write in late), f"{platform} left the helpers out: {late}"


#: What a Claude turn of 100k in and 10k out costs on the model below.
_CLAUDE = "claude-sonnet-5-5"
_CLAUDE_TOTALS = UsageTotals(input_tokens=100_000, output_tokens=10_000)


def _asked(platform: str, name: str) -> tuple[TurnObservation, TurnObservation, str]:
    """A turn and the helper it asked, as the desk starts them: what the helper used is not
    known yet. The helper's own session is the third."""
    asker = TurnObservation(None, None, platform, thread_id=f"asker-{name}")
    helper = TurnObservation(None, None, platform, thread_id=f"helper-{name}")
    follow_helper(helper, asker, "ask")
    return asker, helper, f"helper-{name}"


def _luna() -> ProviderPrice:
    price = provider_prices(PERSISTENT_WORKSPACE.profile_id).get(("openai", "gpt-6-luna"))
    assert price is not None
    return price


@pytest.mark.parametrize("platform", _PLATFORMS)
async def test_a_helper_still_running_at_the_end_is_estimated_until_the_desk_counts_it(
    platform: str,
) -> None:
    """$0.3 of the turn's own on Claude, which follows no late usage of its own."""
    asker, helper, session = _asked(platform, f"running-{platform}")
    writes = await _finish_turn(platform, _CLAUDE_TOTALS, asker, model_id=_CLAUDE)
    ended = writes()
    assert any("$0.3 (estimate)" in w for w in ended), f"{platform}: {ended}"
    done = _observation("openai", "gpt-6-luna", final=True, session=session)
    helper.note_usage(done, metered=True, provider_price=_luna(), infrastructure_usd=Decimal(0))
    count_helper_cost(asker, "ask", helper, status="stopped")  # what `_Desk.stop` does
    await LATE_TURN_COSTS.wait()
    late = writes()[len(ended) :]
    assert any("$0.315" in w for w in late), f"{platform} never edited the sum in: {late}"
    assert not any("estimate" in w for w in late), f"{platform}: {late}"


@pytest.mark.parametrize("own", ["claude", "gpt-late"])
@pytest.mark.parametrize("platform", _PLATFORMS)
async def test_a_helper_whose_provider_reports_late_is_counted_when_it_does(
    platform: str, own: str
) -> None:
    name = f"{own}-{platform}"
    asker, helper, session = _asked(platform, name)
    unknown = _observation("openai", "gpt-6-luna", completeness="unknown", session=session)
    helper.note_usage(unknown, metered=True, provider_price=_luna(), infrastructure_usd=Decimal(0))
    count_helper_cost(asker, "ask", helper, status="done")  # answered, nothing reported yet
    if own == "claude":
        writes = await _finish_turn(platform, _CLAUDE_TOTALS, asker, model_id=_CLAUDE)
        ended = writes()
    else:
        mine = _observation("openai", "gpt-6-luna", completeness="unknown", session=name)
        writes = await _finish_turn(platform, ProviderUsageTotals().add_observation(mine), asker)
        _settle(_observation("openai", "gpt-6-luna", revision=2, final=True, session=name))
        await LATE_TURN_COSTS.wait()
        ended = writes()
    shown, sum_ = ("$0.3", "$0.315") if own == "claude" else ("$0.015", "$0.03")
    assert any(f"{shown} (estimate)" in w for w in ended), f"{platform}: {ended}"
    _settle(_observation("openai", "gpt-6-luna", revision=2, final=True, session=session))
    await LATE_TURN_COSTS.wait()
    late = writes()[len(ended) :]
    assert any(sum_ in w for w in late), f"{platform} never edited the sum in: {late}"
    assert not any("estimate" in w for w in late), f"{platform}: {late}"


@pytest.mark.parametrize("platform", _PLATFORMS)
async def test_a_copy_read_only_once_the_turn_ended_is_edited_into_the_footer(
    platform: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Claude's own copies are read for the last render; one that could not be is read again
    after the turn."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()

    async def costs(*, unread: bool) -> list[str]:
        """Every cost the turn's reply showed, in order."""
        ma = FanoutMA()
        ma.state.stream_scripts[FANOUT] = [sse_response(recorded("fanout"))]
        if unread:
            ma.fail = ma.until_listed_again(FIRST)
        deps = plain_turn_deps(ma.client, db_session_factory)
        lifecycle, writes = _lifecycle(platform, LEAD_MODEL)
        outcome = TurnObservation(db_session_factory, tenant.id, platform, thread_id="copies")
        with outcome.activate():
            await run_prepared(
                deps,
                prepared_fanout(deps, tenant_id=tenant.id, account_id=account.id),
                tenant_id=tenant.id,
                platform=platform,
                thread_id="copies",
                lifecycle=lifecycle,
            )
        await LATE_TURN_COSTS.wait()
        return re.findall(r"\$[\d.]+(?: \(estimate\))?", " ".join(writes()))

    exact = await costs(unread=False)
    assert exact and not any("estimate" in cost for cost in exact), f"{platform}: {exact}"
    first, *_, last = await costs(unread=True)
    assert "(estimate)" in first, f"{platform}: a copy's cost was missing"
    assert last == exact[-1], f"{platform} kept {last}"


@pytest.mark.parametrize("platform", _PLATFORMS)
async def test_a_later_turn_in_the_thread_stops_a_helpers_late_edit(platform: str) -> None:
    """Released by the asker's thread, not the helper's: the later turn may have edited it."""
    asker, helper, session = _asked(platform, f"released-{platform}")
    unknown = _observation("openai", "gpt-6-luna", completeness="unknown", session=session)
    helper.note_usage(unknown, metered=True, provider_price=_luna(), infrastructure_usd=Decimal(0))
    writes = await _finish_turn(platform, _CLAUDE_TOTALS, asker, model_id=_CLAUDE)
    ended = writes()
    LATE_TURN_COSTS.release(None, platform, f"asker-released-{platform}")
    _settle(_observation("openai", "gpt-6-luna", revision=2, final=True, session=session))
    await LATE_TURN_COSTS.wait()
    assert writes() == ended, f"{platform} edited a released footer"


def test_every_function_that_words_a_cost_adds_what_the_helpers_used() -> None:
    """Found from the code: a chat adapter function that formats a cost reads `shown_cost`."""
    missing: list[str] = []
    for platform in _PLATFORMS:
        path = _ROOT / f"packages/adapters/{platform}/daimon/adapters/{platform}/lifecycle.py"
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                names = {
                    n.func.id for n in ast.walk(node) if isinstance(n, ast.Call)
                    and isinstance(n.func, ast.Name)
                }  # fmt: skip
                if "format_cost" in names and "shown_cost" not in names:
                    missing.append(f"{platform}.{node.name}")
                if "turn_debit" in names:  # a footer waiting on late usage also follows helpers
                    for call in ast.walk(node):
                        if (
                            isinstance(call, ast.Call)
                            and isinstance(call.func, ast.Name)
                            and call.func.id == "shown_cost"
                            and "show" not in {k.arg for k in call.keywords}
                        ):
                            missing.append(f"{platform}.{node.name} (late helper cost)")
    assert not missing, f"these show a cost without its helpers: {missing}"


async def test_a_web_reply_prices_again_with_its_helpers_and_keeps_the_estimate_mark(
    db_session,
) -> None:
    """The reply lists its own requests and every helper's. Priced from all of them once each
    has a usage row; until then it keeps the cost it ended with, and the mark."""
    from daimon.core.stores import usage_events, web_chat
    from daimon.core.stores.domain import WebMessageBlocks, WebMessageRow
    from daimon.testing.factories import make_tenant

    tenant = await make_tenant(db_session)
    refs = [
        {"session_id": "web", "event_id": "usage"},
        {"session_id": "helper", "event_id": "usage"},
    ]
    reply = WebMessageRow(
        id=uuid.uuid4(), tenant_id=tenant.id, thread_id=uuid.uuid4(), role="assistant",
        content="ok", blocks=WebMessageBlocks(cost_estimated=True), turn_id=None, status="done",
        cost_usd=Decimal("0.015"), duration_ms=1, feedback=None, seq=1,
        created_at=datetime.now(UTC), usage_refs=refs,
    )  # fmt: skip
    [ended] = await web_chat.priced(db_session, [reply], markup=Decimal(1))
    assert (ended.cost_usd, ended.cost_estimated) == (Decimal("0.015"), True)
    for session in ("web", "helper"):
        reported = _observation("openai", "gpt-6-luna", revision=2, final=True, session=session)
        await usage_events.project_revision(
            db_session,
            tenant_id=tenant.id,
            platform_user_id=None,
            observation=reported.model_copy(update={"input_cache_write_tokens": 0}),
            initial=True,
            channel_id=None,
        )
    [read] = await web_chat.priced(db_session, [reply], markup=Decimal(1))
    assert (f"${read.cost_usd:.3f}", read.cost_estimated) == ("$0.030", False)


def _calls(source: str, name: str) -> bool:
    return any(
        isinstance(node, ast.Attribute) and node.attr == name
        for node in ast.walk(ast.parse(textwrap.dedent(source)))
    )


@pytest.mark.parametrize("platform", _PLATFORMS)
async def test_a_later_turn_in_the_thread_stops_the_late_edit(platform: str) -> None:
    """The later turn may have edited the message: a late debit must not overwrite it."""
    session, outcome = f"later-{platform}", TurnObservation(None, None, platform, thread_id="t")
    unknown = _observation("openai", "gpt-6-luna", completeness="unknown", session=session)
    writes = await _finish_turn(platform, ProviderUsageTotals().add_observation(unknown), outcome)
    ended = writes()
    LATE_TURN_COSTS.release(None, platform, "t")
    _settle(_observation("openai", "gpt-6-luna", revision=2, final=True, session=session))
    await LATE_TURN_COSTS.wait()
    assert writes() == ended, f"{platform} edited a released footer"


async def test_a_rewritten_slack_status_card_takes_no_late_debit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A refused edit is retried after 1, 4 and 16 s; the test needs the retries, not the waits.
    monkeypatch.setattr(LATE_TURN_COSTS, "_retry_s", (0.0, 0.0, 0.0))
    session = "rewritten-slack"
    unknown = _observation("openai", "gpt-6-luna", completeness="unknown", session=session)
    client = _Slack()
    slack = SlackTurnLifecycle(
        client=client, channel="C", thread_ts="1.0", cancel=asyncio.Event(), author_id="U",
        register=lambda *a: None, deregister=lambda *a: None, **_common(),
    )  # fmt: skip
    # A turn that only used a tool ends on the status card itself, with the footer on it.
    tool = ToolUseBlock(kind="tool_use", id="t", type="agent.tool_use", name="bash", input={})
    state = TurnState(content=[tool], usage_totals=ProviderUsageTotals().add_observation(unknown))
    await slack.on_terminal_success(state)
    assert slack._summary_posts, "the card carried no footer, so nothing here is tested"
    await slack._repair_terminal_flush("It failed.")
    ended = len(client.writes)
    _settle(_observation("openai", "gpt-6-luna", revision=2, final=True, session=session))
    await LATE_TURN_COSTS.wait()
    assert len(client.writes) == ended, "the late debit overwrote the error card"


async def test_a_late_discord_edit_keeps_the_rest_of_the_card_render() -> None:
    session, edits = "render-discord", list[dict[str, Any]]()

    async def send(**kwargs: Any) -> SimpleNamespace:
        return SimpleNamespace(id=next(_ids))

    async def edit(message: object, **kwargs: Any) -> None:
        edits.append(kwargs)

    discord = DiscordTurnLifecycle(send=send, edit=edit, in_dm=False, **_common())
    unknown = _observation("openai", "gpt-6-luna", completeness="unknown", session=session)
    await discord.on_terminal_success(
        TurnState(usage_totals=ProviderUsageTotals().add_observation(unknown))
    )
    ended = len(edits)
    _settle(_observation("openai", "gpt-6-luna", revision=2, final=True, session=session))
    await LATE_TURN_COSTS.wait()
    assert ended and edits[ended:], "the late debit was never edited in"
    assert set(edits[-1]) == set(edits[ended - 1]), (edits[ended - 1], edits[-1])


def test_every_chat_footer_takes_the_late_debit_and_every_recording_settles_it() -> None:
    """Found from the code: each lifecycle pricing a turn reads the one core rule."""
    packages = _ROOT / "packages"
    readers = {
        parts[1] if parts[0] == "adapters" else path.stem
        for path in packages.rglob("*.py")
        if "tests" not in (parts := path.relative_to(packages).parts)
        and _calls(path.read_text(), "turn_debit")
    }
    # An agent chat conversation's cost is its footer: a late GPT debit is written into it.
    assert readers == {*_PLATFORMS, "agent_chat_turns"}, f"readers of the late debit: {readers}"
    for recorder in (usage_recording.record_provider_usage, record_selfhosted_usage):
        assert _calls(inspect.getsource(recorder), "settle"), (
            f"every revision {recorder.__name__} records must reach the waiting footer"
        )
    assert _calls(inspect.getsource(run.run_prepared_turn), "release"), "a later turn stops it"
