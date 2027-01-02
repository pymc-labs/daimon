"""Scenario: dead-session recovery driven through the platform entry point.

A turn against a live `thread_sessions` row whose MA session has expired/been
GC'd (confirmed signal: 404 `not_found_error` from `events.send`) must mark
the stale row dead, create a fresh MA session + a new live row, re-run once
with full history, and bill the NEW session id -- never the dead one. This is
`run_prepared_turn`'s one-shot recovery cycle (D-08/D-09/D-10), proven here at
the real platform entry point (`DaimonBot.on_message` / `SlackApp._handle_app_mention`)
rather than only at the core unit-test level
(`packages/core/tests/turn/test_run_prepared_turn.py`).

Both platforms: Discord landed with the 06-06 cutover; the Slack scenario
below was added once Slack's own cutover (06-07) closed its dead-session gap.
The router fixture is platform-agnostic (it only fakes the `/v1/...` MA
endpoints), so both scenarios share `_build_dead_session_router`. Teams runs
the Discord half: both address a turn by its thread id alone.

Each scenario runs twice: once for a row with no record of what its session
was running, and once for a row that recorded it, vault included, on a
deployment with Daimon's own MCP server. The bind refreshes that vault before
the turn, and with the session gone the vault is gone too; the turn must still
reach the same recovery instead of failing at the bind. Only the recorded one names
the credential hold its work was made under, so only it is read for its successor;
the other starts over from the person's own message.
"""

from __future__ import annotations

import re
import uuid
from decimal import Decimal
from typing import Any, Literal

import httpx
import pytest
from daimon.core.config import McpSettings
from daimon.core.session_snapshot import (
    SessionSnapshot,
    desired_snapshot,
    fingerprint_identity,
    fingerprint_mutable,
)
from daimon.core.stores import tenant_ledger, usage_events
from daimon.core.stores.domain import ThreadSessionRow
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.thread_sessions import (
    create_thread_session,
    get_live_thread_session,
    get_thread_session_by_id,
)
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import MARouter, not_found_response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from .conftest import AGENT_ID, AGENT_TEXT, ENV_ID, MODEL_ID, build_turn_router
from .drivers.discord_driver import DiscordDriver
from .drivers.protocol import thread_ids
from .drivers.slack_driver import SlackDriver
from .drivers.teams_driver import TeamsDriver

# The chat defaults moved on; these scenarios pin the older plain card they were written for.
pytestmark = pytest.mark.usefixtures("plain_cards")

# The Discord driver's `create_session` stub always returns this fixed session
# id for the recreate call (see the `ma_session(...)` stub in
# `DiscordDriver.dispatch_turn`) -- the recovered-turn's NEW session id in
# this scenario.
_RECOVERED_SESSION_ID = "sess_parity_test"
_DEAD_SESSION_ID = "sess_dead_before_recovery"
_DEAD_VAULT_ID = "vlt_dead_before_recovery"
_MCP_PUBLIC_URL = "https://mcp.example.com/mcp"
_MCP = McpSettings.model_validate({"public_url": _MCP_PUBLIC_URL, "jwt_secret": "x" * 32})


_LOST = (
    '"session_state": {"state": "replaced", "applied": [], "lost": ["earlier conversation", '
    '"tool results", "files", "pending retry text", "hand-off summary", "carried context"]}'
)


def _build_dead_session_router(
    tenant_id_str: str, *, log_reads: list[str], sent: list[dict[str, Any]]
) -> MARouter:
    """The shared turn router with its event routes scoped to the recreated
    session, plus the OLD (already-dead) session: its SSE stream open 404s
    (the confirmed dead-session signal -- `run_turn` opens the stream before
    posting the initial user message, so the 404 surfaces there).
    """
    router = build_turn_router(
        tenant_id_str,
        session_id=_RECOVERED_SESSION_ID,
        usage_event_id="evt_parity_recover_usage",
        sent_event_bodies=sent,
    )

    def _gone_log(request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        log_reads.append(request.url.path)
        return not_found_response("session gone")

    router.add("GET", rf"/v1/sessions/{_DEAD_SESSION_ID}/events", _gone_log)
    router.add(
        "GET",
        rf"/v1/sessions/{_DEAD_SESSION_ID}/events/stream",
        lambda req, _m: not_found_response("session gone"),
    )
    # ... and retrieving it 404s too. A row with no record of what its session
    # was running reads it to learn that; a row with one reads it to refresh the
    # vaults it mounts. Either way a gone session is left to the recovery cycle
    # below rather than failing the bind.
    router.add(
        "GET",
        rf"/v1/sessions/{_DEAD_SESSION_ID}",
        lambda req, _m: not_found_response("session gone"),
    )
    # The vault the recorded session mounted went with it.
    router.add(
        "GET",
        rf"/v1/vaults/{_DEAD_VAULT_ID}/credentials",
        lambda req, _m: not_found_response("vault gone"),
    )
    return router


def _recorded_snapshot() -> SessionSnapshot:
    """What the dead session ran: this turn's configuration, plus its chat session and vault."""
    return desired_snapshot(
        ma_agent(id=AGENT_ID, model=MODEL_ID),
        hidden_mcp_server_names=frozenset(),
        environment_id=ENV_ID,
        env_sha256=None,
        repo_url=None,
        repo_branch=None,
        memory_store_id=None,
        vault_id=_DEAD_VAULT_ID,
        chat_session_id="chat_dead_before_recovery",
        tool_safety=OPEN_TOOL_SAFETY,
    )


async def _seed_dead_row(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    account_id: uuid.UUID,
    budget_channel_id: str,
    watermark: str,
    recorded: bool,
) -> ThreadSessionRow:
    """The live row a previous turn left behind, pointing at the session now gone."""
    snapshot = _recorded_snapshot() if recorded else None
    row = await create_thread_session(
        session,
        tenant_id=tenant_id,
        platform=platform,
        thread_id=thread_id,
        account_id=account_id,
        ma_session_id=_DEAD_SESSION_ID,
        ma_agent_id=AGENT_ID,
        budget_channel_id=budget_channel_id,
        watermark_message_id=watermark,
        effective_config=snapshot,
        identity_fingerprint=None if snapshot is None else fingerprint_identity(snapshot),
        mutable_fingerprint=None if snapshot is None else fingerprint_mutable(snapshot),
    )
    await session.commit()
    return row


def _assert_recovered(logs: list[dict[str, object]], live_row: ThreadSessionRow | None) -> None:
    """The turn ran through the dead-session recovery, onto a successor without the old vault."""
    finished = [entry for entry in logs if entry["event"] == "turn.finished"]
    assert [entry["recovered"] for entry in finished] == [True], (
        f"the turn must finish as recovered, got: {finished}"
    )
    assert live_row is not None and live_row.effective_config is not None, (
        "the successor's row records what it runs"
    )
    assert live_row.effective_config.vault_id != _DEAD_VAULT_ID, (
        "the successor must not mount the vault that went with the dead session"
    )


def _assert_told(
    recorded: bool,
    live_row: ThreadSessionRow | None,
    *,
    log_reads: list[str],
    sent: list[dict[str, Any]],
    own_message: str,
) -> None:
    """What the successor was given: the thread and its loss, or a start over."""
    assert live_row is not None
    (body,) = sent
    (event,) = body["events"]
    (block,) = event["content"]
    text = block["text"]
    if recorded:
        assert live_row.transfer_kind == "history", "the thread crossed; the old log was gone"
        assert "The workspace this conversation was running in was lost" in text
        return
    assert log_reads == [], "a session whose hold is unknown is not read"
    assert live_row.transfer_kind is None
    assert "The workspace this conversation was running in was lost" not in text
    assert text.startswith("<turn_controls>") and _LOST in text
    assert text.rpartition("</turn_controls>\n")[2] == own_message


@pytest.mark.parametrize("recorded", [False, True], ids=["no_snapshot", "snapshot_with_vault"])
@pytest.mark.parametrize("platform", ["discord", "teams"])
async def test_dead_session_recreates_marks_old_row_dead_and_bills_new_session(
    platform: Literal["discord", "teams"],
    recorded: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    workspace_id, user_id, _parent, thread_id = thread_ids(
        platform, workspace=900002001, user=555000222, thread=200000
    )

    tenant = await make_tenant(db_session, platform=platform, workspace_id=workspace_id)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("100.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    # Identity resolution inside admit() is idempotent get-or-create -- pre-creating
    # here just lets the test learn the account_id up front to seed the live row.
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform=platform, external_id=user_id
    )
    old_row = await _seed_dead_row(
        db_session,
        tenant_id=tenant.id,
        platform=platform,
        thread_id=thread_id,
        account_id=principal.account_id,
        budget_channel_id=_parent,
        watermark="100",
        recorded=recorded,
    )

    log_reads: list[str] = []
    sent: list[dict[str, Any]] = []
    router = _build_dead_session_router(str(tenant.id), log_reads=log_reads, sent=sent)
    driver = DiscordDriver() if platform == "discord" else TeamsDriver()
    with capture_logs() as logs:
        posted = await driver.dispatch_turn(
            sessionmaker=db_session_factory,
            router=router,
            tenant_id=tenant.id,
            workspace_id=workspace_id,
            channel_id=thread_id,
            user_id=user_id,
            text="hello after recovery",
            mcp=_MCP if recorded else None,
        )
    assert posted, f"expected the recovered turn's reply to be posted, got: {posted}"

    # A dead-session recovery adds no system line: what was lost is the
    # agent's to say, so the reply is exactly the agent's text. The agent is the
    # deployment default, so it posts under the app's own name on every platform.
    assert posted == [AGENT_TEXT], f"expected only the agent's reply, got: {posted}"

    # The stale mapping is marked dead.
    dead_row = await get_thread_session_by_id(db_session, id=old_row.id)
    assert dead_row is not None, "the pre-existing mapping row must still exist"
    assert dead_row.status == "dead", "the pre-existing mapping must be marked dead"

    # A new live row exists with a different ma_session_id.
    live_row = await get_live_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform=platform,
        thread_id=thread_id,
        account_id=principal.account_id,
    )
    assert live_row is not None, "a new live row must exist after recovery"
    assert live_row.id != old_row.id, "the new live row must be a distinct row"
    assert live_row.ma_session_id == _RECOVERED_SESSION_ID, (
        "the new live row must store the recreated session id"
    )
    assert live_row.ma_session_id != _DEAD_SESSION_ID, (
        "the new live row must NOT reuse the dead session id"
    )
    _assert_recovered(logs, live_row)
    _assert_told(
        recorded,
        live_row,
        log_reads=log_reads,
        sent=sent,
        own_message={
            "discord": "<@999> hello after recovery",
            "teams": "hello after recovery",
        }[platform],
    )

    # The turn produced a final assistant message (already asserted via `posted`
    # above, since the driver only records message.channel.send / thread.send /
    # message_ref.edit text calls).

    # usage_events must bill the NEW session id, never the dead one (the exact
    # attribution bug D-08/D-09/D-10 fixes -- RESEARCH § "Known attribution bug").
    usage_rows = await usage_events.list_for_tenant(db_session, tenant_id=tenant.id)
    assert len(usage_rows) == 1, "the recovered turn must write exactly one usage_events row"
    assert usage_rows[0].managed_session_id == _RECOVERED_SESSION_ID, (
        "usage_events must attribute the recovered turn to the NEW session id"
    )
    assert usage_rows[0].managed_session_id != _DEAD_SESSION_ID, (
        "usage_events must never attribute the recovered turn to the dead session id"
    )

    ledger_rows = await tenant_ledger.list_for_tenant(db_session, tenant_id=tenant.id)
    debit_rows = [row for row in ledger_rows if row.delta_usd < 0]
    assert len(debit_rows) == 1, "the recovered turn must write exactly one tenant_ledger debit"


@pytest.mark.parametrize("recorded", [False, True], ids=["no_snapshot", "snapshot_with_vault"])
async def test_dead_session_recreates_marks_old_row_dead_and_bills_new_session_slack(
    recorded: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The Slack half of the same scenario -- proves the D-08/D-09/D-10 recovery
    cycle at `SlackApp._handle_app_mention`, the real entry point 06-07 cut
    over onto `run_prepared_turn`. Before 06-07 this loop never terminated:
    the discarded `run_turn` return value meant a dead Slack session recreated
    on every turn but the stale mapping was never superseded by a new live row.
    """
    workspace_id = "T_DEAD_SESSION_PARITY"
    user_id = "U_DEAD_SESSION_PARITY"
    thread_id = "9000005000.000001"

    tenant = await make_tenant(db_session, platform="slack", workspace_id=workspace_id)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("100.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    # Identity resolution inside admit() is idempotent get-or-create -- pre-creating
    # here just lets the test learn the account_id up front to seed the live row.
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="slack", external_id=user_id
    )
    old_row = await _seed_dead_row(
        db_session,
        tenant_id=tenant.id,
        platform="slack",
        thread_id=thread_id,
        account_id=principal.account_id,
        budget_channel_id="C_DEAD_SESSION_PARITY",
        watermark="9000005000.000000",
        recorded=recorded,
    )

    log_reads: list[str] = []
    sent: list[dict[str, Any]] = []
    router = _build_dead_session_router(str(tenant.id), log_reads=log_reads, sent=sent)
    driver = SlackDriver()
    with capture_logs() as logs:
        posted = await driver.dispatch_turn(
            sessionmaker=db_session_factory,
            router=router,
            tenant_id=tenant.id,
            workspace_id=workspace_id,
            channel_id="C_DEAD_SESSION_PARITY",
            user_id=user_id,
            text="hello after recovery",
            mcp=_MCP if recorded else None,
            thread_ts=thread_id,
        )
    assert posted, f"expected the recovered turn's reply to be posted, got: {posted}"

    # No system line is added on recovery, matching Discord and Teams.
    replies = [text for text in posted if text != "Working on it…"]
    assert replies == [AGENT_TEXT], f"expected only the agent's reply, got: {posted}"

    # The stale mapping is marked dead.
    dead_row = await get_thread_session_by_id(db_session, id=old_row.id)
    assert dead_row is not None, "the pre-existing mapping row must still exist"
    assert dead_row.status == "dead", "the pre-existing mapping must be marked dead"

    # A new live row exists with a different ma_session_id.
    live_row = await get_live_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform="slack",
        thread_id=thread_id,
        account_id=principal.account_id,
    )
    assert live_row is not None, "a new live row must exist after recovery"
    assert live_row.id != old_row.id, "the new live row must be a distinct row"
    assert live_row.ma_session_id == _RECOVERED_SESSION_ID, (
        "the new live row must store the recreated session id"
    )
    assert live_row.ma_session_id != _DEAD_SESSION_ID, (
        "the new live row must NOT reuse the dead session id"
    )
    _assert_recovered(logs, live_row)
    _assert_told(
        recorded,
        live_row,
        log_reads=log_reads,
        sent=sent,
        own_message="<@U_BOT> hello after recovery",
    )

    # usage_events must bill the NEW session id, never the dead one -- this is
    # the exact assertion that would have caught Slack's permanent dead-session
    # loop (the discarded run_turn return value pre-06-07).
    usage_rows = await usage_events.list_for_tenant(db_session, tenant_id=tenant.id)
    assert len(usage_rows) == 1, "the recovered turn must write exactly one usage_events row"
    assert usage_rows[0].managed_session_id == _RECOVERED_SESSION_ID, (
        "usage_events must attribute the recovered turn to the NEW session id"
    )
    assert usage_rows[0].managed_session_id != _DEAD_SESSION_ID, (
        "usage_events must never attribute the recovered turn to the dead session id"
    )

    ledger_rows = await tenant_ledger.list_for_tenant(db_session, tenant_id=tenant.id)
    debit_rows = [row for row in ledger_rows if row.delta_usd < 0]
    assert len(debit_rows) == 1, "the recovered turn must write exactly one tenant_ledger debit"
