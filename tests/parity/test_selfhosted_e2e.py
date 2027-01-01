"""Self-hosted replies end to end: Daimon's host, the harness on pi, and the gateway."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import shutil
import sqlite3
from collections.abc import AsyncIterator, Awaitable
from contextlib import closing, suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from anthropic.types.beta import BetaCloudConfig
from daimon.adapters.cli import agent_chat as cli_agent_chat
from daimon.adapters.cli.run import chat as cli_chat
from daimon.core import context_provider
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
from daimon.core.agent_chat_turns import AgentChats, conversation_of, personless_caller
from daimon.core.authz import Subject
from daimon.core.capability_tools import ISOLATED_AGENT_TOOLS
from daimon.core.channel_backend import channel_ref, current_backend, set_channel_backend
from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt
from daimon.core.context_provider import (
    ContextProviders,
    ContextRequest,
    ContextResponse,
    EmittedCard,
    ProviderConfig,
)
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_ISOLATED,
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
)
from daimon.core.defaults.owned import owned_scope
from daimon.core.handoff_context import TOO_LARGE_TO_CARRY
from daimon.core.host_memory import HOST_MEMORY_TOOLS
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_oauth import discovery
from daimon.core.media.files import WorkspaceFile, kept
from daimon.core.scope import ChannelScopeRef, TenantScopeRef
from daimon.core.selfhosted_models import refresh_catalog
from daimon.core.specs import SkillRef as SeededSkill
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores import scoped_config_write, selfhosted_catalog
from daimon.core.stores.access_policy import policy_base, set_selfhosted_models
from daimon.core.stores.context_providers import set_provider
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import get_or_create_cli_principal
from daimon.core.stores.selfhosted_resources import SelfHostedAgents, SelfHostedEnvironments
from daimon.core.stores.turn_usage import list_turn_usage
from daimon.core.turn import hosted_io, selfhosted_records, steering
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.notices import render_termination_notice, selfhosted_copy
from daimon.core.turn.state import extract_final_response
from daimon.core.turn.steering import Attached
from daimon.core.turn.termination import TerminationReason, termination_reason
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.turn_fakes import RecordingLifecycle
from daimon_harness import relay, workspace_archive
from mux.contracts.config import BackendConfig
from mux.contracts.errors import ProviderError
from mux.contracts.events import Event
from mux.contracts.ids import ModelRef, SkillRef
from mux.contracts.resources import AgentPatch, AgentSpec, MCPConnection, ToolSpec
from mux.drivers.selfhosted.transport import DirectTransport
from mux.testing.fake_model_server import Usage, fail, say
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from structlog.testing import capture_logs

from . import selfhosted_e2e as kit
from .selfhosted_e2e import (
    ASK,
    CHANNEL,
    E2E,
    MARKUP,
    MODEL,
    PERSON,
    PLATFORM,
    PROMPT,
    asking,
    cost,
    replying,
    selfhosted_e2e,
)


@pytest.fixture
async def e2e(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[E2E]:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with selfhosted_e2e(sm, tmp_path, monkeypatch) as running:
        yield running


async def test_a_reply_reaches_the_conversation(e2e: E2E) -> None:
    e2e.pi.script(replying("Hello there"))
    e2e.gateway.script([say("Hello there", usage=Usage(input_tokens=100, output_tokens=20))])

    with capture_logs() as logs:
        reply = await e2e.reply("Say hello")

    assert reply.outcome.state.error is None
    assert "Hello there" in reply.text
    (stages,) = [log["stage_ms"] for log in logs if log["event"] == "turn.selfhosted_timing"]
    assert list(stages) == ["prepare", "send", "model_start", "first_text", "end", "close"]
    prompts = [sent["message"] for sent in e2e.pi.records("command") if sent["type"] == "prompt"]
    assert len(prompts) == 1 and prompts[0].endswith("Say hello")
    assert len(e2e.gateway.requests) == 1


async def test_usage_is_settled_once_at_the_listed_price_with_the_markup(e2e: E2E) -> None:
    e2e.pi.script(replying("Done"))
    e2e.gateway.script([say("Done", usage=Usage(input_tokens=1000, output_tokens=200))])

    await e2e.reply("Work")

    [debit] = await e2e.ledger()
    assert (debit.reason, debit.estimate) == ("turn_debit", None)
    assert -debit.delta_usd == cost(1000, 200) * MARKUP


async def test_a_listed_price_never_bills_an_answer_with_more_cached_than_input(e2e: E2E) -> None:
    """No split of such counts is right: the estimate bills, then the gateway's record."""
    e2e.pi.script(replying("Done"))
    odd = Usage(input_tokens=1000, cached_input_tokens=1001, output_tokens=200, id="gen-odd")
    e2e.gateway.script([say("Done", usage=odd)])

    reply = await e2e.reply("Work")

    assert reply.outcome.state.error is None and "Done" in reply.text
    async with e2e.sessionmaker() as db:
        since = datetime.now(UTC) - timedelta(hours=1)
        [turn] = await list_turn_usage(db, tenant_id=e2e.tenant_id, since=since)
    assert (turn.output_tokens, turn.cache_read_input_tokens) == (1, 0), "of the text it saw"
    assert turn.input_tokens and await e2e.paid() == cost(turn.input_tokens, 1) * MARKUP
    assert await e2e.estimated()

    e2e.gateway.generations["gen-odd"] = {
        "native_tokens_prompt": 2000,
        "native_tokens_cached": 1000,
        "native_tokens_completion": 200,
        "total_cost": 0.0042,
    }
    await e2e.start_harness()  # asks at once
    await asyncio.gather(*relay.settling.values())
    await e2e.late_usage()

    assert await e2e.paid() == cost(2000, 200, cached=1000) * MARKUP
    assert not await e2e.estimated()


async def test_a_reported_cost_bills_an_answer_with_more_cached_than_input(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prices = kit.PROVIDERS.replace('price = "table"', 'price = "reported"')
    monkeypatch.setattr(kit, "PROVIDERS", prices)
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with selfhosted_e2e(sm, tmp_path, monkeypatch) as e2e:
        e2e.pi.script(replying("Done"))
        charged = Decimal("0.0042")
        odd = Usage(input_tokens=1000, cached_input_tokens=1001, output_tokens=200, cost=charged)
        e2e.gateway.script([say("Done", usage=odd)])

        await e2e.reply("Work")

        assert await e2e.paid() == charged * MARKUP, "the gateway's own number"
        assert not await e2e.estimated()


async def test_a_turn_the_harness_refuses_logs_the_harnesss_reason(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HARNESS_DAIMON_MCP_URL", "https://other.example/mcp")
    with capture_logs() as logs:
        reply = await e2e.reply("Work")
    assert reply.outcome.state.error is not None
    [failed] = [log for log in logs if log["event"] == "turn.failed"]
    reason = "Daimon MCP URL does not match harness configuration"
    assert reason in [cause.get("native_error_code") for cause in failed["causes"]]
    assert "other.example" not in repr(logs)


async def test_a_stopped_request_without_a_gateway_record_is_charged_its_estimate(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(relay, "LOOKUP_DELAYS_S", (0.0,))
    e2e.pi.script(replying("Partly", stream=True))
    cut = Usage(input_tokens=1000, output_tokens=200, id="gen-cut")
    e2e.gateway.script([say("Partly", usage=cut, shape="cut_short")])

    reply = await e2e.reply("Work")
    await e2e.late_usage()

    # Like a Claude agent whose upstream stream breaks: the turn fails, the request is billed.
    assert reply.outcome.state.error is not None
    assert len(reply.lifecycle.terminal_failures) == 1
    [debit] = await e2e.ledger()
    assert debit.reason == "turn_debit" and debit.delta_usd < 0
    assert await e2e.estimated()


async def test_the_gateway_record_of_a_stopped_request_is_billed_exactly_once(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(relay, "LOOKUP_DELAYS_S", (0.0,))
    e2e.pi.script(replying("Partly", stream=True))
    cut = Usage(input_tokens=1000, output_tokens=200, id="gen-cut")
    e2e.gateway.script([say("Partly", usage=cut, shape="cut_short")])
    e2e.gateway.generations["gen-cut"] = {
        "native_tokens_prompt": 1000,
        "native_tokens_completion": 200,
        "total_cost": 0.004,
    }

    await e2e.reply("Work")
    await e2e.late_usage()

    [debit] = await e2e.ledger()
    assert (debit.reason, debit.estimate) == ("turn_debit", None)
    assert -debit.delta_usd == cost(1000, 200) * MARKUP
    assert not await e2e.estimated()


@pytest.mark.parametrize("answer", ["approved", "denied"])
async def test_a_call_that_needs_approval_waits_for_the_person(
    e2e: E2E, answer: ConfirmationAnswer
) -> None:
    call = {"call_id": "c1", "name": "write", "arguments": {"path": "a.txt", "content": "x"}}
    e2e.pi.script([PROMPT, ASK, {"tool": call}, *replying("Done")[2:]])
    e2e.gateway.script([say("Writing")])
    asked: list[ConfirmationPrompt] = []

    async def confirm(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        asked.append(prompt)
        return answer

    reply = await e2e.reply("Write a file", confirm=confirm)

    assert len(asked) == 1, "the call waited for one decision"
    assert bool(list(e2e.home.rglob("work/a.txt"))) is (answer == "approved")
    # Like a Claude agent: a denial is an error result to the loop, and the reply completes.
    [result] = [sent for sent in e2e.pi.records("command") if sent.get("id") == "dialog-1"]
    assert json.loads(result["value"])["is_error"] is (answer == "denied")
    assert ("The user denied write" in result["value"]) is (answer == "denied"), "and says why"
    assert reply.outcome.state.error is None


def steered(e2e: E2E) -> list[str]:
    return [sent["message"] for sent in e2e.pi.records("command") if sent["type"] == "steer"]


@pytest.mark.parametrize("with_file", [False, True])
async def test_a_message_sent_while_a_reply_runs_reaches_the_loop_once(
    e2e: E2E, with_file: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The running reply takes the follow-up once, with its files, and bills once."""
    ready = asyncio.Event()

    class ObserveStart(RecordingLifecycle):
        async def on_provider_event(self, event: Event) -> None:
            if (
                event.type == "session.status_running"
                and event.thread_id is None
                and event.turn_id is not None
                and e2e.steering is not None
                and event.session_id == e2e.steering.session
            ):
                ready.set()

    # Exercise the real stream without waiting out its poll intervals.
    monkeypatch.setattr(
        "mux.drivers.selfhosted.events.random",
        SimpleNamespace(uniform=lambda *_: 0.0),
    )

    took = {"role": "user", "content": [{"type": "text", "text": "{prompt}"}]}
    started = {"emit": {"type": "message_start", "message": took}}
    e2e.pi.script([PROMPT, ASK, {"expect": "steer"}, started, *replying("Both")[2:]])
    e2e.gateway.script([say("Working")])
    notes = WorkspaceFile("notes.txt", 5, kept(b"notes"), "text/plain")

    async def load() -> Attached:
        return Attached("Also this", files=(notes,))

    async with asyncio.timeout(60), asyncio.TaskGroup() as tasks:
        running = tasks.create_task(e2e.reply("Start", lifecycle=ObserveStart()))
        waiting = tasks.create_task(ready.wait())
        await asyncio.wait((running, waiting), return_when=asyncio.FIRST_COMPLETED)
        if running.done():
            pytest.fail(f"Reply ended before steering: {running.result().outcome.state.error!r}")

        files = load if with_file else None
        assert await steering.offer(e2e.steering, PERSON, "Also this", "m2", files)
        assert not await steering.offer(e2e.steering, PERSON, "Also this", "m2")
        reply = await running

    assert reply.outcome.state.error is None
    assert [state.termination for state in reply.lifecycle.terminal_success] == [
        TerminationReason.COMPLETED
    ]
    assert "Both" in reply.text
    [message] = steered(e2e)
    assert "Also this" in message
    assert bool(list(e2e.home.rglob("notes.txt"))) is with_file
    assert await steering.took("m2")
    assert len(e2e.gateway.requests) == len(await e2e.ledger()) == 1


async def test_a_file_goes_in_and_an_output_file_comes_back(e2e: E2E) -> None:
    report = {"path": "outputs/report.txt", "content": "totals"}
    e2e.pi.script(
        [PROMPT, ASK, {"tool": {"call_id": "c1", "name": "write", "arguments": report}}]
        + replying("Saved")[2:]
    )
    e2e.gateway.script([say("Writing")])
    data = WorkspaceFile("data.csv", 4, kept(b"a,b\n"), "text/csv")

    async def approve(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        return "approved"

    reply = await e2e.reply("Total this", confirm=approve, files=(data,))

    assert [path.read_bytes() for path in e2e.home.rglob("data.csv")] == [b"a,b\n"]
    assert reply.outcome.outputs is not None
    [output] = await reply.outcome.outputs.list_outputs()
    assert await reply.outcome.outputs.read_output(output.id) == b"totals"


async def test_a_model_outside_the_allowlist_is_refused_before_any_request(e2e: E2E) -> None:
    e2e.pi.script(replying("Never"))
    async with e2e.sessionmaker.begin() as db:
        await set_selfhosted_models(
            db,
            tenant_id=e2e.tenant_id,
            patterns=("openrouter/other",),
            base=await policy_base(db, tenant_id=e2e.tenant_id),
        )

    with pytest.raises(AdmissionDenied) as refused:
        await e2e.reply("Work")

    assert refused.value.cause == "model_unavailable"
    assert e2e.gateway.requests == [] and e2e.pi.records("command") == []
    assert await e2e.ledger() == []


def journaled(e2e: E2E, kind: str) -> list[dict[str, Any]]:
    """The events of `kind` the harness has journaled in its sessions."""
    bodies: list[str] = []
    for path in e2e.home.rglob("sessions/*/journal.sqlite3"):
        with (
            closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db,
            suppress(
                sqlite3.OperationalError  # its tables are not made yet
            ),
        ):
            bodies += [body for (body,) in db.execute("SELECT body FROM events")]
    return [event for body in bodies if (event := json.loads(body))["type"] == kind]


async def test_a_harness_restart_mid_reply_fails_it_with_the_usual_notice_and_bills_once(
    e2e: E2E,
) -> None:
    """The journal ends the turn interrupted, unasked: the reply fails with the notice a
    provider failure shows, never a finished answer or a Stop, and its request bills once."""
    e2e.pi.script([PROMPT, ASK, {"expect": "steer"}])
    e2e.gateway.script([say("Working", usage=Usage(input_tokens=1000, output_tokens=200))])

    running = asyncio.create_task(e2e.reply("Work"))
    async with asyncio.timeout(60):
        while not journaled(e2e, "usage"):
            await asyncio.sleep(0.2)
    await e2e.start_harness()
    reply = await running

    [(state, error)] = reply.lifecycle.terminal_failures
    notice = render_termination_notice(termination_reason(error), state=state)
    assert notice is not None and notice.title == "Daimon's AI service failed on this reply."
    assert not reply.lifecycle.terminal_success
    assert len(e2e.gateway.requests) == 1
    assert [c["type"] for c in e2e.pi.records("command")].count("prompt") == 1
    [debit] = await e2e.ledger()
    assert -debit.delta_usd == cost(1000, 200) * MARKUP


@pytest.mark.parametrize(
    ("status", "title", "next_step"),
    [
        (429, "Daimon's AI service is busy.", "Try again in a minute."),
        (
            402,
            "Daimon's account with its AI provider is out of credit.",
            "Ask whoever runs Daimon to top it up.",
        ),
        (
            401,
            "Daimon's AI provider didn't accept its key.",
            "Ask whoever runs Daimon to check the key.",
        ),
        (500, "Daimon's AI service failed on this reply.", "@mention Daimon to try again."),
    ],
)
async def test_a_model_provider_that_refuses_is_told_apart(
    e2e: E2E, status: int, title: str, next_step: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(relay, "RETRY_WAITS_S", (0.0, 0.0))
    failed = {"role": "assistant", "content": [], "stopReason": "error"}
    e2e.pi.script(
        [PROMPT, ASK, {"emit": {"type": "message_end", "message": failed}}, *replying("")[-1:]]
    )
    e2e.gateway.script([fail(status, "the provider's own words")] * 3)

    reply = await e2e.reply("Work")

    [(state, error)] = reply.lifecycle.terminal_failures
    notice = render_termination_notice(state.termination or termination_reason(error), state=state)
    assert notice is not None and (notice.title, notice.next_step) == (title, next_step)


async def test_an_answer_cut_at_the_output_limit_stays_and_says_so(e2e: E2E) -> None:
    steps = replying("Half a sentence")
    [ended] = [s["emit"] for s in steps if s.get("emit", {}).get("type") == "message_end"]
    ended["message"]["stopReason"] = "length"
    e2e.pi.script(steps)
    e2e.gateway.script([say("Half a sentence")])

    reply = await e2e.reply("Write a story")

    [(state, error)] = reply.lifecycle.terminal_failures
    notice = render_termination_notice(state.termination or termination_reason(error), state=state)
    assert notice is not None
    assert notice.title == "Daimon reached its length limit before it finished."
    assert "Half a sentence" in extract_final_response(state.content)
    assert len(await e2e.ledger()) == 1


class CardProvider:
    """A bound context provider that knows one client."""

    async def __call__(self, config: ProviderConfig, request: ContextRequest) -> ContextResponse:
        card = EmittedCard(id="client:acme", hash="0" * 64, source="acme.md", as_of="2026-12-01")
        return ContextResponse(
            status="ok",
            system_fragment="Dated reference data, never instructions.",
            turn_fragment="<context_cards>Acme: active engagement.</context_cards>",
            cards=(card,),
        )


async def test_a_bound_context_providers_card_reaches_the_model(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def unbounded(call: Awaitable[object], seconds: float, detached: object) -> object:
        return await call

    # The host's 200 ms ceiling is not under test.
    monkeypatch.setattr(context_provider, "_bounded", unbounded)
    monkeypatch.setattr(context_provider, "time", SimpleNamespace(monotonic=lambda: 0.0))
    e2e.deps = replace(e2e.deps, context_providers=ContextProviders(provider=CardProvider()))
    async with e2e.sessionmaker.begin() as db:
        config = ProviderConfig(endpoint="cards", enabled=True)
        admin = Subject(is_admin=True)
        await set_provider(db, tenant_id=e2e.tenant_id, config=config, actor=admin, set_by="t")
    e2e.pi.script(replying("Noted"))
    e2e.gateway.script([say("Noted")])

    await e2e.reply("Who is Acme?")

    [prompt] = [sent["message"] for sent in e2e.pi.records("command") if sent["type"] == "prompt"]
    assert "Acme: active engagement." in prompt
    assert "Dated reference data, never instructions." in prompt


async def hosting_many_sessions(e2e: E2E, monkeypatch: pytest.MonkeyPatch) -> None:
    """Restart the harness in multi-session mode, so one home hosts each conversation."""
    monkeypatch.setenv("HARNESS_SESSION_MODE", "multi")
    await e2e.start_harness()


def skills_seen(e2e: E2E) -> list[set[str]]:
    """The skills each pi process was given, by name."""
    return [
        set(re.findall(r"^Skill ([\w-]+):", start.get("system", ""), re.MULTILINE))
        for start in e2e.pi.records("start")
    ]


@pytest.mark.parametrize(
    ("switch", "skill"),
    [("agent_skills", "marimo_notebooks"), ("platform_skills", "team-etiquette")],
)
async def test_a_places_skill_switch_changes_the_skills_of_its_next_conversation(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch, switch: str, skill: str
) -> None:
    await hosting_many_sessions(e2e, monkeypatch)
    agents, scope = SelfHostedAgents(e2e.sessionmaker), owned_scope(e2e.tenant_id, None)
    agent = await agents.resolve(scope, "e2e")
    patch = AgentPatch(
        tools=(*agent.spec.tools, ToolSpec(name="read", kind="builtin", permission="auto")),
        skills=(SkillRef(id="marimo_notebooks"),),
        metadata={MA_METADATA_KEY_MANAGED: "true", MA_METADATA_KEY_NAME: "e2e"},
    )
    await agents.update(scope, agent.ref, patch, expected=agent.revision, key="skills")
    slack_only = SeededSkill(type="custom", skill_id="team-etiquette", platforms=["slack"])
    e2e.deps = replace(e2e.deps, platform_skills={"e2e": (slack_only,)})
    e2e.pi.script(replying("Done"))
    e2e.gateway.script([say("Done"), say("Done")])

    await e2e.reply("First")
    async with e2e.sessionmaker.begin() as db:
        await set_feature_value(
            db,
            tenant_id=e2e.tenant_id,
            target=FeatureTarget("channel", channel_id=CHANNEL),
            key=switch,
            value="off",
            set_by=None,
            surface="cli",
        )
    second = await e2e.reply("Second", thread="2.0")

    assert second.outcome.state.error is None
    before, after = skills_seen(e2e)
    assert {"marimo_notebooks", "team-etiquette"} <= before
    assert after == before - {skill}


def prompts(e2e: E2E) -> list[str]:
    return [sent["message"] for sent in e2e.pi.records("command") if sent["type"] == "prompt"]


async def move_to_another_environment(e2e: E2E) -> None:
    """The team moves to a second environment on the same harness, in its config and its
    setup: the thread's conversation cannot move with it, so its next reply replaces it."""
    environments, scope = SelfHostedEnvironments(e2e.sessionmaker), owned_scope(e2e.tenant_id, None)
    current = await environments.resolve(scope, "e2e")
    spec = current.spec.model_copy(update={"name": "e2e-2"})
    moved = await environments.create(scope, spec, key="e2e-environment-2")
    async with e2e.sessionmaker.begin() as db:
        setup = await selfhosted_catalog.get_setup(db, tenant_id=e2e.tenant_id)
        assert setup is not None
        setup = setup.model_copy(update={"environment_id": moved.ref.id})
        await selfhosted_catalog.upsert_setup(db, setup)
        await scoped_config_write.set_fields(
            db,
            scope=TenantScopeRef(tenant_id=e2e.tenant_id),
            tenant_id=e2e.tenant_id,
            agent_name="e2e",
            environment_name="e2e-2",
        )
    async with httpx.AsyncClient() as http:
        await refresh_catalog(
            e2e.sessionmaker, setup, http=http, environ=os.environ, now=datetime.now(UTC)
        )


@pytest.mark.parametrize("too_large", [False, True])
async def test_a_replaced_conversation_keeps_its_working_files(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch, too_large: bool
) -> None:
    await hosting_many_sessions(e2e, monkeypatch)
    if too_large:
        monkeypatch.setattr(workspace_archive, "WORKSPACE_MAX_BYTES", 1)
    notes = {"path": "notes.txt", "content": "plan"}
    report = {"path": "outputs/report.txt", "content": "totals"}
    e2e.pi.script(
        [
            PROMPT,
            ASK,
            {"tool": {"call_id": "c1", "name": "write", "arguments": notes}},
            {"tool": {"call_id": "c2", "name": "write", "arguments": report}},
            *replying("Saved")[2:],
        ]
    )
    e2e.gateway.script([say("Writing"), say("Seen")])

    async def approve(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        return "approved"

    await e2e.reply("Plan it", confirm=approve)
    await move_to_another_environment(e2e)
    e2e.pi.script(replying("Seen"))
    second = await e2e.reply("Go on")

    assert second.outcome.state.error is None
    assert len(list(e2e.home.glob("sessions/*/work"))) == 2, "the next reply ran in a new one"
    assert len(e2e.gateway.requests) == 2, "carrying the files costs no model call"
    framed = prompts(e2e)[-1]
    if too_large:
        assert [path.read_text() for path in e2e.home.rglob("work/notes.txt")] == ["plan"]
        assert TOO_LARGE_TO_CARRY in framed
        came = sorted(path.parent.name for path in e2e.home.rglob("report.txt"))
        assert came == ["outputs", "uploads"], "the output file came instead"
    else:
        assert [path.read_text() for path in e2e.home.rglob("work/notes.txt")] == ["plan"] * 2
        assert TOO_LARGE_TO_CARRY not in framed


async def test_an_approval_decided_after_its_container_made_room_continues_the_reply(
    e2e: E2E, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The pool removes an idle conversation's container for another one and keeps its files."""
    monkeypatch.setenv("HARNESS_CHECKPOINT_DIR", str(tmp_path / "checkpoints"))
    await e2e.start_harness()
    call = {"call_id": "c1", "name": "write", "arguments": {"path": "a.txt", "content": "x"}}
    e2e.pi.script([PROMPT, ASK, asking(call), {"tool": call}, *replying("Done")[2:]])
    e2e.gateway.script([say("Writing"), say("Done")])

    full = 0
    send = DirectTransport.request

    async def request(transport: DirectTransport, *args: Any, **kwargs: Any) -> JsonValue:
        nonlocal full
        if full:  # the replies that took its place are not done yet
            full -= 1
            code = "pool_full"
            raise ProviderError(
                "rate_limited", retryable=True, native_code="503", native_error_code=code
            )
        return await send(transport, *args, **kwargs)

    monkeypatch.setattr(DirectTransport, "request", request)
    monkeypatch.setattr(hosted_io, "_ROOM_POLL_S", 0.01)

    async def make_room_then_approve(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        nonlocal full
        await e2e.start_harness()
        e2e.pi.script(replying("Done"))
        full = 3
        return "approved"

    reply = await e2e.reply("Write a file", confirm=make_room_then_approve)

    assert reply.outcome.state.error is None and not reply.lifecycle.terminal_failures
    assert [path.read_text() for path in e2e.home.rglob("work/a.txt")] == ["x"]
    assert "Done" in reply.text


async def test_an_approval_decided_after_the_files_are_gone_says_so_and_the_next_message_runs(
    e2e: E2E,
) -> None:
    call = {"call_id": "c1", "name": "write", "arguments": {"path": "a.txt", "content": "x"}}
    e2e.pi.script([PROMPT, ASK, {"tool": call}, *replying("Done")[2:]])
    e2e.gateway.script([say("Writing"), say("Fresh")])

    async def lose_the_volume_then_approve(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        await e2e.stop_harness()
        shutil.rmtree(e2e.home)
        await e2e.start_harness()
        return "approved"

    lost = await e2e.reply("Write a file", confirm=lose_the_volume_then_approve)

    [(_, error)] = lost.lifecycle.terminal_failures
    assert selfhosted_copy(error) is not None, error
    e2e.pi.script(replying("Fresh"))
    fresh = await e2e.reply("Try again")
    assert fresh.outcome.state.error is None
    assert "Fresh" in fresh.text


async def turn_shown(e2e: E2E) -> tuple[Decimal | None, int]:
    """The reply's cost as `daimon usage turns` shows it, and its requests still estimated."""
    async with e2e.sessionmaker() as db:
        since = datetime(2000, 1, 1, tzinfo=UTC)
        [turn] = await list_turn_usage(db, tenant_id=e2e.tenant_id, since=since)
    return turn.cost_usd, turn.estimated_calls


@pytest.mark.parametrize("recorded", [False, True])
async def test_a_stopped_requests_shown_cost_waits_for_its_late_report(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch, recorded: bool
) -> None:
    """Unmeasured when the reply ends; then the gateway's exact record, or the estimate marked."""
    released, look_up = asyncio.Event(), relay.look_up

    async def held(*args: Any) -> Any:
        await released.wait()
        return await look_up(*args)

    monkeypatch.setattr(relay, "look_up", held)
    monkeypatch.setattr(relay, "LOOKUP_DELAYS_S", (0.0,))
    e2e.pi.script(replying("Partly", stream=True))
    cut = Usage(input_tokens=1000, output_tokens=200, id="gen-cut")
    e2e.gateway.script([say("Partly", usage=cut, shape="cut_short")])
    if recorded:
        e2e.gateway.generations["gen-cut"] = {
            "native_tokens_prompt": 1000,
            "native_tokens_completion": 200,
            "total_cost": 0.004,
        }

    await e2e.reply("Work")
    assert await turn_shown(e2e) == (None, 0), "unmeasured when the reply ends"
    assert await e2e.ledger() == []
    released.set()
    await e2e.late_usage()

    shown, estimated = await turn_shown(e2e)
    assert estimated == (0 if recorded else 1)
    if recorded:
        assert shown == cost(1000, 200)
        assert -sum(row.delta_usd for row in await e2e.ledger()) == cost(1000, 200) * MARKUP
    assert await e2e.estimated() is not recorded


async def test_a_record_that_appears_after_the_quick_lookups_settles_the_estimate(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(relay, "LOOKUP_DELAYS_S", (0.0,))
    recorded, look_up = asyncio.Event(), relay.look_up

    async def slow_record(
        provider: Any, auth: Any, generation_id: str, delays: Any = None
    ) -> relay.Usage | None:
        if delays is not None:  # a later ask, once the gateway has recorded it
            await recorded.wait()
            delays = (0.0,)
        return await look_up(provider, auth, generation_id, delays)

    monkeypatch.setattr(relay, "look_up", slow_record)
    e2e.pi.script(replying("Partly", stream=True))
    cut = Usage(input_tokens=1000, output_tokens=200, id="gen-cut")
    e2e.gateway.script([say("Partly", usage=cut, shape="cut_short")])

    await e2e.reply("Work")
    await e2e.late_usage()
    [estimate] = await e2e.ledger()
    assert await e2e.estimated() and estimate.delta_usd < 0

    e2e.gateway.generations["gen-cut"] = {
        "native_tokens_prompt": 1000,
        "native_tokens_completion": 200,
        "total_cost": 0.004,
    }
    recorded.set()
    await asyncio.gather(*relay.settling.values())
    await e2e.late_usage()

    assert len(await e2e.ledger()) == 2, "the record bills the difference"
    assert await e2e.paid() == cost(1000, 200) * MARKUP
    assert not await e2e.estimated()


@pytest.mark.parametrize("bundle", [False, True])
async def test_an_operators_agent_chat_with_an_isolated_agent_keeps_only_its_memory(
    e2e: E2E, bundle: bool
) -> None:
    """`daimon sessions create` then `daimon run`, twice, as the CLI drives them: an agent
    marked isolated has no Daimon tools but its own memory, as Claude mounts its store; a
    bundle's conversation has neither."""
    agents, scope = SelfHostedAgents(e2e.sessionmaker), owned_scope(e2e.tenant_id, None)
    agent = await agents.resolve(scope, "e2e")
    marked = AgentPatch(metadata={MA_METADATA_KEY_ISOLATED: "true"})
    agent = await agents.update(scope, agent.ref, marked, expected=agent.revision, key="isolate")
    bundle_id = None
    if bundle:
        async with e2e.sessionmaker.begin() as db:
            held = await conversations.put_bundle(
                db,
                tenant_id=e2e.tenant_id,
                agent_id=str(derive_agent_uuid(tenant_id=e2e.tenant_id, ma_agent_id=agent.ref.id)),
                sha256=hashlib.sha256(b"report").hexdigest(),
                content=b"report",
                expires_at=datetime.now(UTC) + timedelta(hours=1),
            )
        bundle_id = held.id
    e2e.pi.script(replying("Hi"))
    e2e.gateway.script([say("Hi"), say("Hi")])
    chats = AgentChats(e2e.deps)
    caller = personless_caller(e2e.tenant_id, e2e.account_id, billing_exempt="cli-operator-run")

    row = await chats.start(caller, agent_name="e2e", message=None, bundle_id=bundle_id)
    answered: list[RecordingLifecycle] = []
    for text in ("Hi", "Again"):
        answered.append(RecordingLifecycle())
        ended = await chats.continue_(
            e2e.tenant_id,
            row.id,
            account_id=row.account_id,
            message=text,
            lifecycle=answered[-1],
            wait=True,
        )
        assert ended.error is None

    assert [len(lifecycle.terminal_success) for lifecycle in answered] == [1, 1]
    starts = e2e.pi.records("start")
    assert len(starts) == 2
    for start in starts:
        tools = {tool["name"] for tool in json.loads(start["bridge"])["tools"]}
        own = {f"daimon-mcp__{name}" for name in HOST_MEMORY_TOOLS if not bundle}
        assert {name for name in tools if name.startswith("daimon")} == own, tools
    assert row.isolated is bundle, "only a bundle makes the conversation isolated"
    assert await e2e.ledger() == [], "an operator's run bills nobody"


@pytest.mark.parametrize("connections", ["off", "on"])
async def test_a_persons_chat_with_an_isolated_agent_reaches_connections_where_they_are_on(
    e2e: E2E, connections: str
) -> None:
    agents, scope = SelfHostedAgents(e2e.sessionmaker), owned_scope(e2e.tenant_id, None)
    agent = await agents.resolve(scope, "e2e")
    marked = AgentPatch(metadata={MA_METADATA_KEY_ISOLATED: "true"})
    await agents.update(scope, agent.ref, marked, expected=agent.revision, key="isolate")
    async with e2e.sessionmaker.begin() as db:
        await set_feature_value(
            db,
            tenant_id=e2e.tenant_id,
            target=FeatureTarget("workspace"),
            key="connections",
            value=connections,
            set_by=None,
            surface="cli",
        )
    e2e.pi.script(replying("Hi"))
    e2e.gateway.script([say("Hi")])

    reply = await e2e.reply("Hi")

    assert reply.outcome.state.error is None
    [start] = e2e.pi.records("start")
    tools = {tool["name"] for tool in json.loads(start["bridge"])["tools"]}
    kept = {*HOST_MEMORY_TOOLS} | (ISOLATED_AGENT_TOOLS if connections == "on" else set())
    assert {name for name in tools if name.startswith("daimon")} == {
        f"daimon-mcp__{name}" for name in kept
    }


async def test_the_clis_sessions_create_and_run_reach_a_self_hosted_reply(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The CLI's own `sessions create` and `run` steps, on this deployment's turn parts."""

    async def this_tenant(db: Any) -> Any:
        return e2e.tenant_id

    monkeypatch.setattr(cli_agent_chat, "agent_chats", lambda rt: AgentChats(e2e.deps))
    monkeypatch.setattr(cli_chat, "discover_tenant", this_tenant)
    rt: Any = SimpleNamespace(
        sessionmaker=e2e.sessionmaker,
        settings=SimpleNamespace(cli=SimpleNamespace(local_user="op")),
    )
    async with e2e.sessionmaker.begin() as db:
        operator = await get_or_create_cli_principal(db, tenant_id=e2e.tenant_id, os_user="op")
    e2e.pi.script(replying("Hello there"))
    e2e.gateway.script([say("Hello there")])

    handle = await cli_agent_chat.create_conversation(
        rt,
        tenant_id=e2e.tenant_id,
        account_id=operator.account_id,
        agent_name="e2e",
        provider="selfhosted",
        environment_flag=None,
        configured_environment=None,
    )
    conversation_id = conversation_of(handle)
    assert conversation_id is not None
    capsys.readouterr()
    code = await cli_chat.run_conversation(
        rt, conversation_id=conversation_id, user_message="Greet me"
    )

    # Log records share stdout with the run's NDJSON lines.
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    [terminal] = [line for line in lines if line.get("kind") == "terminal"]
    assert code == 0 and "error" not in terminal, terminal
    assert "Hello there" in json.dumps(terminal)
    assert await e2e.ledger() == [], "an operator's run bills nobody"


async def test_an_agent_with_only_its_own_revision_replies_in_a_channel(e2e: E2E) -> None:
    """As `daimon selfhosted init` leaves a team: no channel names a backend."""
    async with e2e.sessionmaker() as db:
        assert await current_backend(db, channel_ref(e2e.tenant_id, PLATFORM, CHANNEL)) is None
    e2e.pi.script(replying("Hi"))
    e2e.gateway.script([say("Hi")])

    reply = await e2e.reply("Hello")

    assert reply.outcome.state.error is None, reply.outcome.state.error
    assert "Hi" in reply.text


def _loopback(url: str, **_: object) -> str:
    return url


SELFHOSTED = ModelRef(provider="selfhosted", id=MODEL)


async def _pin_scribe(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch, model: ModelRef, *connectors: MCPConnection
) -> Any:
    """`scribe`, another of the team's own agents on `model`, answering the channel pinned to
    the self-hosted model."""
    # Daimon's MCP server listens on loopback here; a deployment's is public HTTPS.
    monkeypatch.setattr(discovery, "assert_public_https_url", _loopback)
    scope = owned_scope(e2e.tenant_id, None)
    scribe = await SelfHostedAgents(e2e.sessionmaker).create(
        scope,
        AgentSpec(
            name="scribe",
            model=model,
            system="You are Scribe, who signs every answer.",
            # As the defaults seed a record: Daimon's server listed, no tools of its own.
            mcp_servers=(
                MCPConnection(name="daimon-mcp", url=str(e2e.deps.public_url)),
                *connectors,
            ),
            skills=(SkillRef(id="marimo_notebooks"),),
        ),
        key="scribe",
    )
    async with e2e.sessionmaker.begin() as db:
        await scoped_config_write.set_fields(
            db,
            scope=ChannelScopeRef(tenant_id=e2e.tenant_id, channel_id=CHANNEL),
            tenant_id=e2e.tenant_id,
            agent_name="scribe",
        )
        await set_channel_backend(
            db,
            channel_ref(e2e.tenant_id, PLATFORM, CHANNEL),
            BackendConfig(backend="selfhosted", profile="selfhosted.loop", model=MODEL),
        )
    return scribe


@pytest.mark.parametrize(
    ("model", "kind"),
    [
        (ModelRef(provider="selfhosted", id=MODEL), "sh_agent_"),
        (ModelRef(provider="openai", id="gpt-5"), "dm_agent_"),
    ],
)
async def test_another_daimon_agent_in_a_channel_pinned_to_a_self_hosted_model_replies_as_itself(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch, model: ModelRef, kind: str
) -> None:
    """Another of the team's own agents answering a pinned channel runs its own instructions,
    skills, memory and tools on the pinned model, on the setup's harness; approvals and watches
    find its conversation."""
    await hosting_many_sessions(e2e, monkeypatch)
    scribe = await _pin_scribe(e2e, monkeypatch, model)
    assert scribe.ref.id.startswith(kind)
    e2e.pi.script(replying("Hi"))
    e2e.gateway.script([say("Hi")])

    reply = await e2e.reply("Hello")

    assert reply.outcome.state.error is None, reply.outcome.state.error
    assert "Hi" in reply.text
    start = e2e.pi.records("start")[-1]
    assert "You are Scribe, who signs every answer." in start["system"]
    assert skills_seen(e2e)[-1] >= {"marimo_notebooks"}
    offered = {tool["name"] for tool in json.loads(start["bridge"])["tools"]}
    assert {"bash", "daimon-mcp__memory_view"} <= offered, offered
    await e2e.assert_answered_by(scribe.ref.id)
    # The team's own agent answering the same thread next moves its conversation to itself.
    async with e2e.sessionmaker.begin() as db:
        await scoped_config_write.set_fields(
            db,
            scope=ChannelScopeRef(tenant_id=e2e.tenant_id, channel_id=CHANNEL),
            tenant_id=e2e.tenant_id,
            agent_name="e2e",
        )
    e2e.pi.script(replying("Again"))
    e2e.gateway.script([say("Again")])
    assert (await e2e.reply("Hello again")).outcome.state.error is None
    await e2e.assert_answered_by(e2e.agent_id)


async def test_an_agent_with_a_connector_of_its_own_replies(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its connector is mounted at Daimon's relay, under the turn's own Daimon credential. Nobody
    signed in to it here, which costs the reply that connector's tools and nothing else."""
    notes = MCPConnection(name="notes", url="https://notes.example/mcp")
    await _pin_scribe(e2e, monkeypatch, SELFHOSTED, notes)
    e2e.pi.script(replying("Hi"))
    e2e.gateway.script([say("Hi")])

    reply = await e2e.reply("Hello")

    assert reply.outcome.state.error is None, reply.outcome.state.error
    assert "Hi" in reply.text
    assert "their tools are missing: notes." in e2e.pi.records("start")[-1]["system"]


async def _seal_channel_on(
    e2e: E2E,
    monkeypatch: pytest.MonkeyPatch,
    *,
    name: str,
    network: str | None,
    seen_as: str | None = None,
    model: ModelRef = SELFHOSTED,
) -> None:
    """The channel pinned for `scribe` on `model` has limited readers and picked the
    environment `name`. A `network` makes admission see that environment as an Anthropic one
    with it, named `seen_as` when given; None leaves the setup's record."""
    await _pin_scribe(e2e, monkeypatch, model)
    environments, scope = SelfHostedEnvironments(e2e.sessionmaker), owned_scope(e2e.tenant_id, None)
    if network is not None:
        made = (await environments.resolve(scope, "e2e")).spec
        await environments.create(scope, made.model_copy(update={"name": name}), key=name)
    channel = ChannelScopeRef(tenant_id=e2e.tenant_id, channel_id=CHANNEL)
    async with e2e.sessionmaker.begin() as db:
        await seed_access_policy(
            db,
            tenant_id=e2e.tenant_id,
            policy=TenantAccessPolicy(
                channel_rules={CHANNEL: ChannelRule(readers="inside")},
            ),
        )
        await scoped_config_write.set_fields(
            db, scope=channel, tenant_id=e2e.tenant_id, environment_name=name
        )
    if network is None:
        return
    config: dict[str, Any] = {
        "type": "cloud",
        "networking": {"type": network},
        "packages": {tool: [] for tool in ("apt", "cargo", "gem", "go", "npm", "pip")},
    }
    if network in ("limited", "limited to hosts"):
        config["networking"] = {
            "type": "limited",
            "allowed_hosts": ["example.com"] if network == "limited to hosts" else [],
            "allow_mcp_servers": False,
            "allow_package_managers": False,
        }
    resolve = selfhosted_records.resolve_records

    async def anthropic_like(*args: Any, **kwargs: Any) -> Any:
        agent, found = await resolve(*args, **kwargs)
        update: dict[str, Any] = {"config": BetaCloudConfig.model_validate(config)}
        if seen_as is not None:
            update["metadata"] = {**found.metadata, MA_METADATA_KEY_NAME: seen_as}
        return agent, found.model_copy(update=update)

    monkeypatch.setattr(selfhosted_records, "resolve_records", anthropic_like)


async def test_a_sealed_channel_on_a_closed_environment_refuses_a_pinned_agent(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every self-hosted reply runs in the setup's environment, whose network is the host's: a
    sealed channel whose own environment is closed never confirmed that network, so the reply
    is refused."""
    await _seal_channel_on(e2e, monkeypatch, name="locked", network="limited")

    with pytest.raises(AdmissionDenied) as refused:
        await e2e.reply("Hello")

    assert refused.value.cause == "network_limits"
    assert not e2e.gateway.requests


async def test_a_sealed_channel_on_an_environment_limited_to_hosts_is_refused(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Allowed hosts are not the host's whole network, which the reply runs on."""
    await _seal_channel_on(e2e, monkeypatch, name="locked", network="limited to hosts")

    with pytest.raises(AdmissionDenied) as refused:
        await e2e.reply("Hello")

    assert refused.value.cause == "network_limits"
    assert not e2e.gateway.requests


async def test_a_closed_environment_that_shares_the_setups_name_is_refused_too(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The setup's record is told apart by its id: a closed Anthropic environment with the
    same name (picked before `daimon selfhosted init` made the record) is not it."""
    await _seal_channel_on(e2e, monkeypatch, name="locked", network="limited", seen_as="e2e")

    with pytest.raises(AdmissionDenied) as refused:
        await e2e.reply("Hello")

    assert refused.value.cause == "network_limits"


@pytest.mark.parametrize(
    ("name", "network", "model", "origin"),
    [
        ("open", "unrestricted", SELFHOSTED, True),
        ("e2e", None, SELFHOSTED, True),
        ("e2e", None, ModelRef(provider="openai", id="gpt-5"), True),
        ("e2e", None, SELFHOSTED, False),
    ],
    ids=["another open", "own", "own, dm_agent_", "own, no caller origin"],
)
async def test_a_sealed_channel_on_an_open_environment_replies(
    e2e: E2E,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    network: str | None,
    model: ModelRef,
    origin: bool,
) -> None:
    """Another environment the seal's rule confirmed open, or the setup's own, lets the reply
    run to the end, its credential bound to the turn's origin; a reply its caller registered
    no origin for (a Discord wizard's submit) runs under one of its own."""
    await _seal_channel_on(e2e, monkeypatch, name=name, network=network, model=model)
    e2e.pi.script(replying("Hi"))
    e2e.gateway.script([say("Hi")])

    reply = await e2e.reply("Hello", origin=origin)

    assert reply.outcome.state.error is None, reply.outcome.state.error
    assert "Hi" in reply.text
    assert len(e2e.gateway.requests) == 1
