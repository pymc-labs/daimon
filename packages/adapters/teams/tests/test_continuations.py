"""Teams continuations: queued work and due wakes run as the requester, once."""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from daimon.adapters.teams import app as app_module
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.commands import fresh_start
from daimon.adapters.teams.identity import TeamsInbound
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.continuity.continuation import ContinuationRequest, ResponderChanged
from daimon.core.continuity.wakes import WakeThread, enqueue_wake, poll_wakes_once
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import TaskContinuationRow
from daimon.core.stores.platform_names import ChannelSighting
from daimon.core.stores.task_continuations import get_continuation, record_continuation
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_agent_bindings import create_binding
from daimon.core.teams_threads import new_setup_thread_id
from daimon.core.turn.admission import AdmissionDenied
from daimon.core.turn.errors import (
    SHELL_UNATTENDED,
    AdmissionDenialReason,
    SessionAgentMismatch,
    SessionBusyError,
)
from daimon.core.turn.notices import admission_refusal_text
from daimon.core.turn.prepare import ContinuityOutcome
from daimon.core.turn.slots import release_turn_slot
from daimon.core.turn_origin import HandoffNotice, build_handoff_notice
from daimon.testing.builders import provision_workspace
from daimon.testing.factories import make_account
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import (
    AAD_OBJECT_ID,
    CHANNEL_ID,
    CONVERSATION_ID,
    ENTRA_TENANT_ID,
    SERVICE_URL,
    THREAD_ID,
    FakeSender,
    bot_token,
    build_teams_runtime,
    make_inbound,
    patched_admission,
    patched_turns,
    shown_text,
    teams_settings,
)

TENANT = derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID)
_TARGET = "agt_stats"


async def _app(
    db: async_sessionmaker[AsyncSession], sender: FakeSender
) -> tuple[TeamsApp, uuid.UUID]:
    """The app over a live tenant whose MA knows the handoff target, and the requester."""
    await provision_tenant(db, platform="teams", workspace_id=ENTRA_TENANT_ID)
    async with db() as session:
        tenant = await get_tenant(session, TENANT)
        assert tenant is not None
        account = await make_account(session, tenant=tenant)
        await session.commit()
    router = MARouter()
    router.add_agent(
        ma_agent(
            id=_TARGET, name="stats-bot", model="m", tenant_id=TENANT, created_at=datetime.now(UTC)
        )
    )
    # What `patched_admission` resolves: the chat's current responder.
    router.add_agent(ma_agent(id="agent_test_id", name="daimon", model="m", tenant_id=TENANT))
    router.add_environment(ma_environment(id="env_test_id", tenant_id=TENANT))
    runtime = build_teams_runtime(db, anthropic=build_fake_anthropic(router.dispatch))
    teams = TeamsApp(
        runtime=runtime, sender=sender, commands={"new": fresh_start}, bot_token=bot_token
    )
    return teams, account.id


async def _hand_off(
    db: async_sessionmaker[AsyncSession],
    account_id: uuid.UUID,
    thread_id: str = CONVERSATION_ID,
    parent: str = CONVERSATION_ID,
    *,
    timer: bool = False,
) -> uuid.UUID:
    """What hand_off_task records mid-turn, or with `timer` what create_timer records, due."""
    request = ContinuationRequest(
        tenant_id=TENANT,
        platform="teams",
        parent_channel_id=parent,
        thread_id=thread_id,
        requester_account_id=account_id,
        requester_external_user_id=AAD_OBJECT_ID,
        target_ma_agent_id=_TARGET,
        target_name="stats-bot",
        requested_work="check the deploy" if timer else "finish the writeup",
        reason="timer" if timer else "task_handoff",
        idempotency_key=uuid.uuid4(),
    )
    if timer:
        await enqueue_wake(db, request, available_at=datetime.now(UTC) - timedelta(seconds=1))
    else:
        async with db.begin() as session:
            await record_continuation(
                session,
                **request.model_dump(exclude={"principal_platform"}),
                # On the messages' clock: the database's may be a few ms off.
                counts_from=datetime.now(UTC),
            )
    return request.idempotency_key


async def _poll(db: async_sessionmaker[AsyncSession], teams: TeamsApp) -> int:
    opened = await poll_wakes_once(
        db, platform="teams", open_thread=teams._open_wake_thread, now=datetime.now(UTC)
    )
    await asyncio.gather(*teams._tasks)
    return opened


async def _status(db: async_sessionmaker[AsyncSession], key: uuid.UUID) -> tuple[str, str | None]:
    async with db() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None
    return row.status, row.skip_reason


@pytest.mark.parametrize("in_setup", [False, True], ids=["chat", "setup"])
async def test_a_handoff_runs_after_the_turn_as_the_requester(
    db_session_factory: async_sessionmaker[AsyncSession], in_setup: bool
) -> None:
    teams, account_id = await _app(db_session_factory, FakeSender())
    setup = new_setup_thread_id(CONVERSATION_ID) if in_setup else None
    if setup is not None:
        async with db_session_factory.begin() as session:
            await create_binding(
                session,
                tenant_id=TENANT,
                platform="teams",
                parent_channel_id=CONVERSATION_ID,
                thread_id=setup,
                responder_ma_agent_id=_TARGET,
                responder_name="stats-bot",
            )
    calls: list[tuple[TeamsInbound, dict[str, Any]]] = []
    keys: list[uuid.UUID] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID, **kw: Any) -> None:
        calls.append((inbound, kw))
        if len(calls) == 1:
            keys.append(await _hand_off(db_session_factory, account_id, inbound.thread_id))

    with patch.object(TeamsApp, "_run_turn", _turn):
        await teams._orchestrate(make_inbound("hand this to stats-bot"), TENANT)

    (_, _), (follow, kw) = calls
    assert (follow.text, follow.user_id, follow.conversation_id, follow.kind) == (
        "finish the writeup",
        AAD_OBJECT_ID,
        CONVERSATION_ID,
        "dm",
    )
    assert follow.thread_id == (setup or CONVERSATION_ID), "a setup handoff stays in setup"
    assert kw["reraise"] is True
    assert kw["handoff"](ContinuityOutcome()).requested_work == "finish the writeup"
    assert await _status(db_session_factory, keys[0]) == ("delivered", None)


@pytest.mark.usefixtures("instant_output_settle")
async def test_the_receiving_agent_gets_the_handoff_note(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    teams, _ = await _app(db_session_factory, FakeSender())

    def handoff(continuity: ContinuityOutcome) -> HandoffNotice:
        return build_handoff_notice(
            from_name="research-bot",
            from_ma_agent_id="ag_research",
            requested_by="the requester",
            requested_work="finish the writeup",
            transfer_kind=continuity.transfer_kind,
        )

    with patched_turns() as turns:
        await teams._run_turn(
            make_inbound("continue the work", kind="channel", conversation=CHANNEL_ID),
            TENANT,
            handoff=handoff,
            reraise=True,
        )

    (turn,) = turns
    controls = turn["user_message"].split("<turn_controls>\n", 1)[1].split("\n", 1)[0]
    note = json.loads(controls).get("handoff", {})
    assert (note.get("from_name"), note.get("requested_work")) == (
        "research-bot",
        "finish the writeup",
    ), "the receiving agent is told who handed over what"


async def test_a_newer_message_supersedes_the_queued_work(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    teams, account_id = await _app(db_session_factory, FakeSender())
    ran: list[str] = []
    keys: list[uuid.UUID] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID, **kw: Any) -> None:
        ran.append(inbound.text)
        if len(ran) == 1:
            keys.append(await _hand_off(db_session_factory, account_id))
            await teams._orchestrate(make_inbound("actually, stop"), TENANT)

    with patch.object(TeamsApp, "_run_turn", _turn):
        await teams._orchestrate(make_inbound("hand this to stats-bot"), TENANT)

    assert ran == ["hand this to stats-bot", "actually, stop"], "the stale work never runs"
    assert await _status(db_session_factory, keys[0]) == ("skipped", "skip_superseded")


@pytest.mark.parametrize(
    "reason",
    [
        "balance_depleted",
        "allowance_exhausted",
        "cap_exceeded",
        "invoker_not_allowed",
        "runs_elsewhere",
    ],
)
async def test_a_refused_turn_tells_only_a_live_person_then_raises(
    db_session_factory: async_sessionmaker[AsyncSession], reason: AdmissionDenialReason
) -> None:
    copy = admission_refusal_text(reason, app_module.TEAMS_REFUSAL_NOUNS)
    sender = FakeSender()
    teams = TeamsApp(
        runtime=build_teams_runtime(db_session_factory),
        sender=sender,
        commands={"new": fresh_start},
        bot_token=bot_token,
    )
    denied = AsyncMock(side_effect=AdmissionDenied(reason=reason))
    with patch.object(app_module, "admit", denied), pytest.raises(AdmissionDenied):
        await teams._run_turn(make_inbound("w"), TENANT, reraise=True)
    queued = TaskContinuationRow(
        id=uuid.uuid4(),
        tenant_id=TENANT,
        platform="teams",
        thread_id=CONVERSATION_ID,
        parent_channel_id=CONVERSATION_ID,
        requester_account_id=uuid.uuid4(),
        requester_external_user_id=AAD_OBJECT_ID,
        target_ma_agent_id="agent",
        target_name="agent",
        requested_work="queued request",
        reason="task_handoff",
        attended=True,
        status="pending",
        skip_reason=None,
        idempotency_key=uuid.uuid4(),
        created_at=datetime.now(UTC),
        claimed_at=None,
        delivered_at=None,
    )
    with patch.object(app_module, "admit", denied), pytest.raises(AdmissionDenied):
        await teams._run_turn(make_inbound("w"), TENANT, reraise=True, continuation=queued)
    assert [shown_text(a) for a in sender.activities] == [copy], "queued work settles silently"


@pytest.mark.usefixtures("provisioned_tenant")
@pytest.mark.parametrize(
    "error",
    [
        SessionBusyError(pending_reasons=("agent",), retry_after=datetime.now(UTC)),
        SessionAgentMismatch(
            mapping_id=uuid.uuid4(), session_id="s", source_agent_id="a", destination_agent_id="b"
        ),
    ],
    ids=["busy", "mismatch"],
)
async def test_a_refused_bind_reaches_the_dispatcher_without_a_failure_report(
    db_session_factory: async_sessionmaker[AsyncSession], error: Exception
) -> None:
    teams = TeamsApp(
        runtime=build_teams_runtime(db_session_factory),
        sender=FakeSender(),
        commands={},
        bot_token=bot_token,
    )
    with (
        patched_admission(),
        patch.object(app_module, "bind_session", AsyncMock(side_effect=error)),
        patch.object(app_module, "capture_exception_with_scope") as sentry,
        pytest.raises(type(error)),
    ):
        await teams._run_turn(make_inbound("w"), TENANT, reraise=True)
    sentry.assert_not_called()


async def test_a_saved_input_runs_its_work_now_or_once_the_busy_turn_ends(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    teams, account_id = await _app(db_session_factory, FakeSender())
    ran: list[str] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID, **kw: Any) -> None:
        ran.append(inbound.text)

    with patch.object(TeamsApp, "_run_turn", _turn):
        idle = await _hand_off(db_session_factory, account_id)
        await teams.dispatch_after_input(TENANT, CONVERSATION_ID, SERVICE_URL)
        assert ran == ["finish the writeup"], "an idle conversation runs it at once"

        busy = await _hand_off(db_session_factory, account_id)
        teams._processing.add(CONVERSATION_ID)
        await teams.dispatch_after_input(TENANT, CONVERSATION_ID, SERVICE_URL)
        assert len(ran) == 1, "a busy conversation is not interrupted"
        teams._release(CONVERSATION_ID)
        await asyncio.gather(*teams._tasks)

    assert len(ran) == 2, "the release re-runs the deferred dispatch"
    assert await _status(db_session_factory, idle) == ("delivered", None)
    assert await _status(db_session_factory, busy) == ("delivered", None)


async def test_the_poller_opens_a_due_timer_and_runs_it_once(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    teams, account_id = await _app(db_session_factory, FakeSender())
    key = await _hand_off(db_session_factory, account_id, timer=True)
    calls: list[tuple[TeamsInbound, dict[str, Any]]] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID, **kw: Any) -> None:
        calls.append((inbound, kw))

    with patch.object(TeamsApp, "_run_turn", _turn):
        assert await _poll(db_session_factory, teams) == 1, "the chat with a due timer opens"
        assert await _poll(db_session_factory, teams) == 0, "a delivered timer is not polled again"

    [(follow, kw)] = calls
    assert "check the deploy" in follow.text and follow.user_id == AAD_OBJECT_ID
    assert follow.service_url is None, "a wake stores no service URL: the SDK default is used"
    assert kw["continuation"].idempotency_key == key and kw["reraise"] is True
    assert await _status(db_session_factory, key) == ("delivered", None)
    gone = WakeThread(
        tenant_id=uuid.uuid4(),
        platform="teams",
        parent_channel_id=CONVERSATION_ID,
        thread_id=CONVERSATION_ID,
        requester_account_id=account_id,
    )
    assert await teams._open_wake_thread(gone) is False, "a missing tenant is pushed back"
    other = await provision_workspace(db_session_factory, str(uuid.uuid4()), platform="teams")
    foreign = gone.model_copy(update={"tenant_id": other.tenant_id})
    assert await teams._open_wake_thread(foreign) is False, "another organisation's rows wait"


@pytest.mark.usefixtures("provisioned_tenant")
@pytest.mark.parametrize(
    ("denied", "words"),
    [
        (
            AdmissionDenied(reason="backend_unsupported", detail=SHELL_UNATTENDED),
            "This agent's model can't start a reply by itself.",
        ),
        (AdmissionDenied(reason="writers_none"), "Sorry, something went wrong"),
    ],
    ids=["timer_on_openai", "any_other_refusal"],
)
async def test_queued_work_refused_after_its_card_ends_that_card(
    db_session_factory: async_sessionmaker[AsyncSession], denied: AdmissionDenied, words: str
) -> None:
    """A turn refused once its card is up replaces "Working on it…" with the error, in the
    same message, and still raises so the work is settled."""
    sender = FakeSender()
    teams = TeamsApp(
        runtime=build_teams_runtime(db_session_factory),
        sender=sender,
        commands={},
        bot_token=bot_token,
    )
    with (
        patched_turns(refused=denied) as turns,
        patch.object(app_module, "capture_exception_with_scope") as sentry,
        pytest.raises(AdmissionDenied),
    ):
        await teams._run_turn(make_inbound("w"), TENANT, reraise=True)

    assert len(turns) == 1, "the turn reached its run, past its card"
    shown = [shown_text(activity) for activity in sender.activities]
    assert len(shown) == 2 and (shown[-1] or "").startswith(words), shown
    assert sender.activities[-1].id is not None, "the card is edited, no second message is posted"
    sentry.assert_not_called()


async def test_a_due_timer_waits_while_the_tenant_is_at_its_turn_cap(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Wakes count against the per-tenant cap: at the cap the timer stays due for the next poll."""
    teams, account_id = await _app(db_session_factory, FakeSender())
    key = await _hand_off(db_session_factory, account_id, timer=True)
    ran: list[TeamsInbound] = []

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID, **kw: Any) -> None:
        ran.append(inbound)

    with patch.object(TeamsApp, "_run_turn", _turn):
        held = [
            teams.turn_queue.claim(TENANT)
            for _ in range(teams._teams.max_concurrent_turns_per_tenant)
        ]
        await _poll(db_session_factory, teams)
        assert ran == [], "no wake runs over the cap"
        assert (await _status(db_session_factory, key))[0] == "pending", "the timer stays due"
        assert teams.turn_queue.depth() == 0, "a wake is retried by the next poll, not queued"
        for ticket in held:
            ticket.release()
        await _poll(db_session_factory, teams)
    assert len(ran) == 1, "the next poll under the cap runs it"
    assert await _status(db_session_factory, key) == ("delivered", None)


async def test_a_timer_whose_chat_changed_responder_says_so_and_never_runs(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    sender = FakeSender()
    teams, account_id = await _app(db_session_factory, sender)
    key = await _hand_off(db_session_factory, account_id, timer=True)

    with patched_admission():
        await _poll(db_session_factory, teams)

    notice = ResponderChanged(target_name="stats-bot", current_name="daimon").message
    assert [shown_text(a) for a in sender.activities] == [notice], "the notice, and no status card"
    assert await _status(db_session_factory, key) == ("skipped", "skip_target_changed")


async def test_a_continuation_in_a_protected_channel_settles_without_a_word(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """SYS-048: admission refuses it as writers_none; nothing is posted and
    the row still settles."""
    sender = FakeSender()
    teams, account_id = await _app(db_session_factory, sender)
    policy = TenantAccessPolicy(protected_channel_ids=(CHANNEL_ID,))
    async with db_session_factory.begin() as session:
        await set_access_policy(session, tenant_id=TENANT, policy=policy)
    key = await _hand_off(db_session_factory, account_id, THREAD_ID, parent=CHANNEL_ID)

    with patched_admission():
        await teams.dispatch_after_input(TENANT, THREAD_ID, SERVICE_URL)

    assert sender.sent == [], "a channel nobody writes to hears nothing, not even the refusal"
    assert await _status(db_session_factory, key) == (
        "skipped",
        "admission_denied:writers_none",
    )


async def test_a_wake_deferred_behind_a_turn_keeps_the_saved_input_and_the_cap(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    teams, _ = await _app(db_session_factory, FakeSender())
    teams._processing.update({CONVERSATION_ID, THREAD_ID})
    await teams.dispatch_after_input(TENANT, CONVERSATION_ID, SERVICE_URL)
    await teams.dispatch_after_input(TENANT, CONVERSATION_ID, None, capped=True)
    await teams.dispatch_after_input(TENANT, THREAD_ID, None, capped=True)
    assert teams._deferred_dispatch[CONVERSATION_ID] == (TENANT, SERVICE_URL, False), (
        "a saved input's URL survives the wake, and its resume ignores the cap"
    )
    assert teams._deferred_dispatch[THREAD_ID] == (TENANT, None, True), "a wake alone stays capped"

    ran: list[str] = []

    async def _dispatch(self: TeamsApp, thread_id: str, *_: Any) -> None:
        ran.append(thread_id)

    with patch.object(TeamsApp, "_dispatch_continuations", _dispatch):
        for _ in range(teams._teams.max_concurrent_turns_per_tenant):
            teams.turn_queue.claim(TENANT)
        teams._release(CONVERSATION_ID)
        teams._release(THREAD_ID)
        await asyncio.gather(*teams._tasks)
    assert ran == [CONVERSATION_ID], "at the cap the saved input resumes and the wake waits"


async def test_a_disabled_deployment_runs_no_wake_poller(
    db_session_factory: async_sessionmaker[AsyncSession], no_wake_poller: AsyncMock
) -> None:
    runtime = build_teams_runtime(db_session_factory, teams=teams_settings(enabled=False))
    teams = TeamsApp(runtime=runtime, sender=FakeSender(), commands={}, bot_token=bot_token)
    await teams.start()
    await teams.drain(timeout=1.0)
    no_wake_poller.assert_not_called()


async def test_start_runs_the_teams_wake_poller_until_drain(
    db_session_factory: async_sessionmaker[AsyncSession],
    no_wake_poller: AsyncMock,
    no_boot_provisioning: AsyncMock,
) -> None:
    teams = TeamsApp(
        runtime=build_teams_runtime(db_session_factory, admins=(AAD_OBJECT_ID,)),
        sender=FakeSender(),
        commands={},
        bot_token=bot_token,
    )
    await teams.start()
    kwargs = no_wake_poller.call_args.kwargs
    assert kwargs["platform"] == "teams" and kwargs["open_thread"] == teams._open_wake_thread
    assert kwargs["should_stop"]() is False, "the poller runs while the app admits turns"
    await teams.drain(timeout=1.0)
    assert no_boot_provisioning.call_args.kwargs["admin_ids"] == {AAD_OBJECT_ID}, "the owners"
    assert kwargs["should_stop"]() is True, "drain stops the poller"


@pytest.mark.parametrize(
    ("enabled", "listed"), [(True, True), (True, False), (False, True)], ids=["on", "no-sdk", "off"]
)
async def test_start_runs_the_channel_listing_only_when_enabled_and_able_until_drain(
    db_session_factory: async_sessionmaker[AsyncSession],
    no_channel_listing: AsyncMock,
    no_boot_provisioning: AsyncMock,
    enabled: bool,
    listed: bool,
) -> None:
    async def team_listing(_team_id: str) -> dict[str, ChannelSighting]:
        return {}

    teams = TeamsApp(
        runtime=build_teams_runtime(db_session_factory, teams=teams_settings(enabled=enabled)),
        sender=FakeSender(),
        commands={},
        bot_token=bot_token,
        team_listing=team_listing if listed else None,
    )
    await teams.start()
    if not (enabled and listed):
        no_channel_listing.assert_not_called()
        await teams.drain(timeout=1.0)
        return
    kwargs = no_channel_listing.call_args.kwargs
    assert kwargs["platform"] == "teams", "the round files Teams channels"
    assert kwargs["should_stop"]() is False, "the loop runs while the app admits turns"
    await teams.drain(timeout=1.0)
    assert kwargs["should_stop"]() is True, "drain stops the loop"
    assert teams._channel_listing is not None and teams._channel_listing.done(), "and ends its task"


@pytest.mark.parametrize("miss", ["queue_full", "timed_out"])
async def test_a_handoff_refused_at_re_admission_is_not_marked_delivered(
    db_session_factory: async_sessionmaker[AsyncSession], miss: str
) -> None:
    """The turn that recorded the handoff returns its slot when it ends; the
    handoff turn re-enters admission and finds no room. It never ran, so its
    row goes back to pending for the next turn, never "delivered"."""
    sender = FakeSender()
    teams, account_id = await _app(db_session_factory, sender)
    real_run_turn = TeamsApp._run_turn
    keys: list[uuid.UUID] = []
    calls = 0

    async def _turn(self: TeamsApp, inbound: TeamsInbound, tenant_id: uuid.UUID, **kw: Any) -> None:
        nonlocal calls
        calls += 1
        if calls > 1:
            await real_run_turn(self, inbound, tenant_id, **kw)
            return
        keys.append(await _hand_off(db_session_factory, account_id, inbound.thread_id))
        release_turn_slot()  # the first turn ends and returns its slot
        # Other chats take every slot meanwhile.
        for _ in range(teams._teams.max_concurrent_turns_per_tenant):
            teams.turn_queue.claim(TENANT)
        if miss == "queue_full":
            teams.turn_queue.max_queued_per_tenant = 0
        else:
            teams.turn_queue.max_wait_s = 0.01

    with (
        patched_admission(),
        # The handoff runs as its target, so admission resolves that agent.
        patch("daimon.core.turn.admission.resolve_agent", AsyncMock(return_value=_TARGET)),
        patch.object(TeamsApp, "_run_turn", _turn),
    ):
        await teams._orchestrate(make_inbound("hand this to stats-bot"), TENANT)

    assert calls == 2, "the handoff turn was attempted"
    if miss == "timed_out":
        notice = sender.activities[-1].model_dump_json(by_alias=True)
        assert "Send a message to try again." in notice, "a 1:1 chat needs no mention"
    status, _reason = await _status(db_session_factory, keys[0])
    assert status == "pending", "work that never ran is offered again, not settled delivered"
    assert teams.turn_queue.depth() == 0


@pytest.mark.usefixtures("provisioned_tenant")
async def test_turn_admin_cards_read_no_agent_source(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """An ordinary turn builds its admin cards once, and they read no agent source."""
    from daimon.core import confirmation
    from daimon.core.config import TurnSettings
    from daimon.core.turn.admission import Admission
    from daimon.core.turn.prepare import ContinuityOutcome, PreparedTurn
    from daimon.core.turn.run import RunOutcome
    from daimon.core.turn.state import TurnState

    async def _record_noop(*, event: Any) -> None:
        return None

    async def _bind(
        deps: Any,
        admission: Admission,
        *,
        tenant_id: uuid.UUID,
        platform: str,
        external_user_id: str,
        thread_id: str,
        session_account_id: uuid.UUID,
        reuse_existing: bool,
        deadline: Any,
    ) -> PreparedTurn:
        return PreparedTurn(
            admission=admission,
            ma_session_id="sess_teams_admission",
            mapping_id=None,
            watermark=None,
            reused=True,
            session_account_id=admission.account_id,
            _record=_record_noop,
            continuity=ContinuityOutcome(),
        )

    teams = TeamsApp(
        runtime=build_teams_runtime(db_session_factory),
        sender=FakeSender(),
        commands={},
        bot_token=bot_token,
    )
    teams.runtime.settings.turn = TurnSettings(channel_backends=True)

    services: list[Any] = []
    real_callbacks = confirmation.backend_switch_callbacks

    def spy_callbacks(service: Any, **kwargs: Any) -> Any:
        services.append(service)
        return real_callbacks(service, **kwargs)

    monkeypatch.setattr(confirmation, "backend_switch_callbacks", spy_callbacks)

    with (
        patched_admission(),
        patch.object(app_module, "bind_session", AsyncMock(side_effect=_bind)),
        patch.object(
            app_module,
            "run_prepared_turn",
            AsyncMock(
                return_value=RunOutcome(
                    state=TurnState(),
                    ma_session_id="sess_teams_admission",
                    mapping_id=None,
                    recovered=False,
                )
            ),
        ),
    ):
        await teams._run_turn(  # pyright: ignore[reportPrivateUsage]
            make_inbound("w", kind="channel", conversation=CHANNEL_ID), TENANT
        )

    (service,) = services
    read_only = service._read_only  # pyright: ignore[reportPrivateUsage]
    assert read_only, "an allowlist or pin card changes no agent"
    assert service._capture_source is None, "and reads no agent source"  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("attended", [False, True])
async def test_handoff_dispatch_retains_attendance(db_session_factory, attended):
    teams, account_id = await _app(db_session_factory, FakeSender())
    key = await _hand_off(db_session_factory, account_id)
    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None
    row = row.model_copy(update={"attended": attended, "target_ma_agent_id": "agent_test_id"})
    bind = AsyncMock()
    with patched_admission(), patch.object(teams, "_bind_and_run", bind):
        await teams._run_turn(
            make_inbound("finish the writeup"), TENANT, continuation=row, reraise=True
        )
    assert bind.await_args.kwargs["attended"] is attended


async def test_job_completion_fails_closed_without_output(db_session_factory):
    sender = FakeSender()
    teams, account_id = await _app(db_session_factory, sender)
    now = datetime.now(UTC)
    row = TaskContinuationRow(
        id=uuid.uuid4(),
        tenant_id=TENANT,
        platform="teams",
        parent_channel_id=CHANNEL_ID,
        thread_id=THREAD_ID,
        requester_account_id=account_id,
        requester_external_user_id=AAD_OBJECT_ID,
        target_ma_agent_id=_TARGET,
        target_name="stats-bot",
        requested_work="read job",
        reason="job_finished",
        idempotency_key=uuid.uuid4(),
        status="claimed",
        skip_reason=None,
        created_at=now,
        claimed_at=now,
        delivered_at=None,
    )
    with patch.object(teams, "_bind_and_run", new_callable=AsyncMock) as bind:
        with pytest.raises(AdmissionDenied):
            await teams._run_continuation(row, "read job", TENANT, SERVICE_URL)
        bind.assert_not_awaited()
    assert not sender.sent


async def test_queued_work_never_keeps_its_seed_as_the_persons_question(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A message asks under its activity id; queued work asks nothing and carries its row,
    so its answer goes with the question it was queued under, never its seed."""
    from daimon.core.turn.admission import Admission
    from daimon.core.turn.prepare import ContinuityOutcome, PreparedTurn
    from daimon.core.turn.run import RunOutcome
    from daimon.core.turn.state import TurnState

    async def _record_noop(*, event: Any) -> None:
        return None

    async def _bind(deps: Any, admission: Admission, **_kw: Any) -> PreparedTurn:
        return PreparedTurn(
            admission=admission,
            ma_session_id="sess_teams_seed",
            mapping_id=None,
            watermark=None,
            reused=True,
            session_account_id=admission.account_id,
            _record=_record_noop,
            continuity=ContinuityOutcome(),
        )

    teams, account_id = await _app(db_session_factory, FakeSender())
    key = await _hand_off(db_session_factory, account_id)
    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None
    row = row.model_copy(update={"target_ma_agent_id": "agent_test_id"})
    done = RunOutcome(
        state=TurnState(), ma_session_id="sess_teams_seed", mapping_id=None, recovered=False
    )
    run = AsyncMock(return_value=done)
    asked = make_inbound("is the deploy green?")
    with (
        patched_admission(),
        patch.object(app_module, "bind_session", AsyncMock(side_effect=_bind)),
        patch.object(app_module, "run_prepared_turn", run),
    ):
        await teams._run_turn(asked, TENANT, reraise=True)  # pyright: ignore[reportPrivateUsage]
        await teams._run_turn(  # pyright: ignore[reportPrivateUsage]
            make_inbound("finish the writeup"), TENANT, continuation=row, reraise=True
        )
    ask, work = (call.kwargs for call in run.await_args_list)
    assert (ask["request_text"], ask["request_ref"], ask["continues"]) == (
        "is the deploy green?",
        asked.activity_id,
        None,
    )
    assert (work["request_text"], work["request_ref"], work["continues"]) == (None, None, row)
