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
from daimon.core.turn.outcomes import TurnObservation
from daimon.core.turn.state import TextBlock, ToolUseBlock, TurnState
from daimon.core.usage_totals import ProviderUsageTotals
from microsoft_teams.api import MessageActivityInput, SentActivity
from mux.contracts.ids import ResourceRef
from mux.contracts.usage import UsageObservation
from mux.profiles.openai import PERSISTENT_WORKSPACE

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


def _common(markup: Decimal = Decimal(1)) -> dict[str, Any]:
    return {"agent_name": "Agent", "markup": markup, "model_id": "m"}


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
    platform: str, totals: ProviderUsageTotals, outcome: TurnObservation | None = None
) -> Callable[[], list[str]]:
    """Run a finished GPT turn through the platform; reads every write it made, as text."""
    with outcome.activate() if outcome else contextlib.nullcontext():
        return await _finish(platform, totals)


async def _finish(platform: str, totals: ProviderUsageTotals) -> Callable[[], list[str]]:
    state = TurnState(content=[TextBlock(kind="text", text="The answer.")], usage_totals=totals)
    if platform == "discord":
        writes: list[Any] = []

        async def send(**kwargs: Any) -> SimpleNamespace:
            writes.append(kwargs)
            return SimpleNamespace(id=next(_ids))

        async def edit(message: object, **kwargs: Any) -> None:
            writes.append(kwargs)

        discord = DiscordTurnLifecycle(send=send, edit=edit, in_dm=False, **_common())
        await discord.on_terminal_success(state)
        # The answer's last line is its summary line (`embed.summary_line`).
        return lambda: [str(write.get("content") or "").rsplit("\n", 1)[-1] for write in writes]
    if platform == "slack":
        client = _Slack()
        slack = SlackTurnLifecycle(
            client=client, channel="C", thread_ts="1.0", cancel=asyncio.Event(), author_id="U",
            register=lambda *a: None, deregister=lambda *a: None, **_common(),
        )  # fmt: skip
        await slack.on_terminal_success(state)
        return lambda: [str(write["blocks"]) for write in client.writes]
    sender = _Teams()
    teams = TeamsTurnLifecycle(
        sender=sender, conversation_id="c", service_url=None, cancel_key="k", **_common()
    )
    await teams.on_terminal_success(state)
    return lambda: list(sender.writes)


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
