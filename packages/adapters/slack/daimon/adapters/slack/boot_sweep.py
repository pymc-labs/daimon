"""Boot-time reconcile sweep for Slack tenants.

Discord tenants self-heal on every bot boot (``bot.py::on_ready``); Slack
tenants were seeded at most once — the OAuth install callback provisions the
DB rows only, and the first mention's resolver miss triggers a one-time
reconcile — and then drifted forever: a ``defaults/`` edit (a prompt rewrite,
a new seeded skill) never reached an existing Slack install. This module is
the reconcile half of Discord's ``on_ready`` ported to the Slack worker:
every registered, unarchived Slack tenant is reconciled against the shipped
defaults on every boot, with bounded concurrency. An in-sync tenant costs
provider reads and zero writes — the reconcile's per-resource fingerprint
gate turns a hash match into a skip.

Deliberately NOT ported from Discord's sweep:

- guild permission checks and command-tree sync — Slack scopes and slash
  commands are fixed by the app manifest, so there is nothing to probe or
  register at boot;
- provisioning installs that arrived while the worker was down — Slack
  installs provision synchronously in the OAuth callback, so the tenant row
  always exists before this sweep can run;
- user-visible install/snag announcements — Slack has no "home channel" to
  post into (the app can only speak where it was invited), and the OAuth
  success page is the install-feedback surface. The sweep is silent; logs
  are the operator surface.

The module's second half, ``retire_orphaned_turns``, is boot-time orphan-turn
retirement: on every process start it lays to rest every Slack turn whose
render loop died with the previous container, editing the frozen status card
in place and clearing the turn marker. It shares this module with the
reconcile sweep above only because both are boot-time jobs for the Slack
worker -- the two halves have disjoint dependencies, disjoint tables, and no
call into one another.
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import time
import uuid
from collections.abc import Awaitable, Callable, Coroutine, Iterable, Sequence
from datetime import datetime
from functools import partial
from itertools import zip_longest
from pathlib import Path

import aiohttp
import anthropic as _anthropic
import structlog
from anthropic import AsyncAnthropic
from cryptography.fernet import InvalidToken
from daimon.adapters.slack.blockkit import (
    INTERRUPTED_NOTICE,
    error_blocks_from_text,
    notice_update_fields,
    to_interrupted_blocks,
)
from daimon.adapters.slack.card_recovery import (
    CardLookupStatus,
    CardRead,
    find_turn_card_by_key,
    is_transient_slack_error,
    read_turn_card,
    retry_after_of,
)
from daimon.adapters.slack.interactions import resolve_web_client
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.adapters.slack.tables import render_slack_tables
from daimon.core.access_policy import real_thread_id
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.config import Settings
from daimon.core.defaults.builtin_agent import find_agent_or_builtin
from daimon.core.defaults.provisioning import reconcile_tenant_defaults
from daimon.core.defaults.report import compose_failure_reason
from daimon.core.errors import DaimonError
from daimon.core.ma import interrupt_orphaned_session
from daimon.core.scope import DeploymentDefault
from daimon.core.slack_mrkdwn import notification_text
from daimon.core.stores.domain import ThreadSessionRow, TurnCardIntentRow
from daimon.core.stores.tenants import (
    get_tenant_liveness,
    list_tenants_by_platform,
    set_provision_status,
)
from daimon.core.stores.thread_sessions import (
    clear_active_turn_if_message_id,
    list_orphaned_turns,
    mark_dead,
)
from daimon.core.stores.turn_card_intents import (
    list_ended_cards,
    list_recoverable_turn_card_intents,
    record_turn_card_message,
    retire_turn_card_intent,
)
from daimon.core.turn.bookkeeping import orphan_scope, reconcile_found_card, retire_orphan_marker
from daimon.core.turn.orphan_card import (
    OrphanCardDecision,
    OrphanTurn,
    decide_orphan_card,
    read_orphan_turn,
)
from slack_sdk.errors import SlackApiError, SlackRequestError
from slack_sdk.http_retry.builtin_async_handlers import AsyncRateLimitErrorRetryHandler
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

_SWEEP_CONCURRENCY = 2
#: The whole orphan sweep ends here; turn admission waits for it.
_SWEEP_BUDGET_SECONDS = 20.0
#: Rows settled at once across workspaces, and the limit for stopping sessions afterwards.
_ORPHAN_SWEEP_ROWS = 6
_STOP_SESSIONS_SECONDS = 30.0
_SLACK_ATTEMPTS = 2
#: Card work does not start in the last seconds, so writes under way can end.
_FINISH_RESERVE_SECONDS = 3.0
_ORPHAN_WORKSPACE_ROWS = 2
_SLACK_RETRY_PAUSE_SECONDS = 1.0
_CARD_RECOVERY_WINDOW_SECONDS = 360.0
_CARD_RECOVERY_RETRY_DELAY_SECONDS = 60.0
_CARD_RECOVERY_MAX_ATTEMPTS = 3

# Everything a chat.update can raise. Mirrors lifecycle.py's _SLACK_SEND_ERRORS
# exactly -- no error-code branching, the same posture the rest of the Slack
# adapter takes on every send.
_SLACK_UPDATE_ERRORS = (SlackApiError, SlackRequestError, aiohttp.ClientError, TimeoutError)


async def run_boot_sweep(
    *,
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    defaults_root: Path,
    deployment_default: DeploymentDefault,
    public_url: str | None,
    settings: Settings | None,
) -> None:
    """Reconcile every registered, unarchived Slack tenant, bounded-concurrent.

    Per-tenant failures are isolated: one tenant's provider or DB error is
    logged and recorded on its row without stopping the rest of the sweep.
    """
    tenants = await list_tenants_by_platform(sessionmaker, platform="slack")
    live = [t for t in tenants if t.archived_at is None]
    if not live:
        log.info("slack.boot_sweep_skipped", reason="no unarchived slack tenants")
        return
    log.info("slack.boot_sweep_started", tenants=len(live))
    sem = asyncio.Semaphore(_SWEEP_CONCURRENCY)

    async def _bounded(tenant_id: uuid.UUID, *, was_ready: bool) -> None:
        async with sem:
            await _seed_tenant_defaults(
                anthropic=anthropic,
                sessionmaker=sessionmaker,
                defaults_root=defaults_root,
                deployment_default=deployment_default,
                public_url=public_url,
                settings=settings,
                tenant_id=tenant_id,
                was_ready=was_ready,
            )

    await asyncio.gather(*(_bounded(t.id, was_ready=t.provision_status == "ready") for t in live))
    log.info("slack.boot_sweep_complete", tenants=len(live))


async def _seed_tenant_defaults(
    *,
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    defaults_root: Path,
    deployment_default: DeploymentDefault,
    public_url: str | None,
    settings: Settings | None,
    tenant_id: uuid.UUID,
    was_ready: bool,
) -> None:
    """Reconcile one tenant and own its status flip. Mirrors the Discord
    ``_seed_tenant_defaults`` semantics, minus the guild embeds:

    - success (report clean AND the deployment's default agent resolves on
      MA): flip to ``ready`` and clear any stale failure reason;
    - failure while ``was_ready``: the tenant STAYS ready — a transient
      provider failure during a boot sweep must not take a working
      workspace's turns offline; only the reason is recorded;
    - failure while pending/failed: flip to ``failed`` with the reason.

    The roster check exists because a non-failing ``ApplyReport`` alone does
    not guarantee the configured default agent exists — ``config.yaml``'s
    ``agent_name`` can drift from every spec under ``defaults_root/agents/``.
    """
    try:
        report = await reconcile_tenant_defaults(
            anthropic,
            sessionmaker,
            defaults_root,
            tenant_id=tenant_id,
            public_url=public_url,
            settings=settings,
        )
        seed_ok = not report.is_failure()
        roster_failure_reason: str | None = None
        if seed_ok:
            agent_name = deployment_default.agent_name
            if agent_name is None:
                log.info("slack.boot_sweep_roster_check_skipped", tenant_id=str(tenant_id))
            else:
                default_agent = await find_agent_or_builtin(
                    anthropic,
                    tenant_id=tenant_id,
                    name=agent_name,
                    records=sessionmaker,
                    surface="slack_roster",
                )
                if default_agent is None:
                    seed_ok = False
                    roster_failure_reason = (
                        f"agent {agent_name!r}: default agent missing from roster after reconcile"
                    )
                    log.warning(
                        "slack.boot_sweep_default_agent_missing",
                        tenant_id=str(tenant_id),
                        agent_name=agent_name,
                    )
        if seed_ok:
            await set_provision_status(
                sessionmaker, tenant_id=tenant_id, status="ready", clear_reason=True
            )
            log.info("slack.boot_sweep_tenant_ready", tenant_id=str(tenant_id))
        else:
            reason = roster_failure_reason or compose_failure_reason(report)
            await _record_failure(
                sessionmaker, tenant_id=tenant_id, reason=reason, was_ready=was_ready
            )
    except (DaimonError, _anthropic.APIError, SQLAlchemyError) as exc:
        # Per-tenant supervisor boundary: one tenant's provider or DB error
        # must not stop the sweep over its siblings.
        log.warning(
            "slack.boot_sweep_tenant_failed",
            tenant_id=str(tenant_id),
            error=str(exc),
            causes=backend_refusal_causes(exc),
        )
        await _record_failure(
            sessionmaker,
            tenant_id=tenant_id,
            reason=f"{type(exc).__name__}: {exc}",
            was_ready=was_ready,
        )


async def _record_failure(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    reason: str | None,
    was_ready: bool,
) -> None:
    """Best-effort failure flip. A ready tenant keeps its status (reason only);
    a pending/failed one flips to ``failed``. A DB hiccup during the flip is
    swallowed so the sweep continues — the next boot's sweep is the backstop."""
    try:
        if was_ready:
            await set_provision_status(sessionmaker, tenant_id=tenant_id, reason=reason)
            log.warning(
                "slack.boot_sweep_reconcile_failed_ready_tenant",
                tenant_id=str(tenant_id),
                reason=reason,
            )
        else:
            await set_provision_status(
                sessionmaker, tenant_id=tenant_id, status="failed", reason=reason
            )
    except SQLAlchemyError:
        log.exception("slack.boot_sweep_status_flip_failed", tenant_id=str(tenant_id))


async def snapshot_slack_card_intents(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> list[TurnCardIntentRow]:
    """Snapshot unresolved Slack card intents while admission remains gated."""
    async with sessionmaker() as session:
        return await list_recoverable_turn_card_intents(session, platform="slack")


async def recover_slack_card_intents(
    runtime: SlackRuntime,
    intents: Sequence[TurnCardIntentRow],
    *,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    now: Callable[[], datetime] = lambda: datetime.now(dt.UTC),
    monotonic: Callable[[], float] = time.monotonic,
) -> None:
    """Best-effort, bounded background reconciliation for initial Slack cards.

    The caller snapshots intents inside the boot admission gate, then starts
    this function without awaiting it. Incomplete searches never retire an
    intent. NULL-ID rows require two complete no-match scans at least one
    minute apart; that confirmation is process-local, so a restart repeats it.
    A six-minute run budget bounds provider work; remaining rows stay
    recoverable for the next boot.
    """
    if not intents:
        return
    deadline = monotonic() + _CARD_RECOVERY_WINDOW_SECONDS
    no_match_at: dict[uuid.UUID, float] = {}
    last_lookup_at: dict[uuid.UUID, float] = {}
    next_delay: dict[uuid.UUID, float] = {}
    tenants = await list_tenants_by_platform(runtime.sessionmaker, platform="slack")
    team_id_by_tenant = {tenant.id: tenant.external_id for tenant in tenants}
    clients: dict[uuid.UUID, AsyncWebClient | None] = {}

    # The clients share the process's one HTTP connection pool: never close it here.
    for intent in intents:
        tenant_id = intent.tenant_id
        team_id = team_id_by_tenant.get(tenant_id)
        if team_id is None:
            log.info(
                "slack.turn_card_intent_tenant_unavailable",
                intent_id=str(intent.id),
            )
            continue
        if tenant_id not in clients:
            try:
                client = await resolve_web_client(runtime, team_id=team_id)
            except (InvalidToken, SQLAlchemyError) as error:
                log.warning(
                    "slack.turn_card_intent_client_unavailable",
                    tenant_id=str(tenant_id),
                    error=str(error),
                )
                client = None
            if client is not None:
                # A built-in 429 retry waits inside the SDK where the
                # finder cannot enforce its bounded run deadline. Keep
                # connection retries but surface rate limits and headers.
                client.retry_handlers = [
                    handler
                    for handler in client.retry_handlers
                    if not isinstance(handler, AsyncRateLimitErrorRetryHandler)
                ]
            clients[tenant_id] = client
        client = clients[tenant_id]
        if client is None:
            continue
        if intent.channel_id is None:
            log.warning(
                "slack.turn_card_intent_channel_missing",
                intent_id=str(intent.id),
            )
            continue

        for _attempt in range(_CARD_RECOVERY_MAX_ATTEMPTS):
            remaining = deadline - monotonic()
            if remaining <= 0:
                log.info("slack.turn_card_recovery_budget_exhausted")
                return
            previous_lookup_at = last_lookup_at.get(tenant_id)
            if previous_lookup_at is not None:
                elapsed = monotonic() - previous_lookup_at
                delay = max(
                    _CARD_RECOVERY_RETRY_DELAY_SECONDS,
                    next_delay.get(tenant_id, 0.0),
                )
                if elapsed < delay:
                    await sleep(min(delay - elapsed, remaining))
            remaining = deadline - monotonic()
            if remaining <= 0:
                log.info("slack.turn_card_recovery_budget_exhausted")
                return
            try:
                time_window: tuple[datetime, datetime] | None = None
                if intent.message_id is not None:
                    try:
                        known_message_time = datetime.fromtimestamp(
                            float(intent.message_id), tz=dt.UTC
                        )
                    except (ValueError, OverflowError, OSError):
                        log.warning(
                            "slack.turn_card_intent_timestamp_invalid",
                            intent_id=str(intent.id),
                        )
                        break
                    time_window = (
                        known_message_time - dt.timedelta(seconds=60),
                        known_message_time + dt.timedelta(seconds=300),
                    )
                async with asyncio.timeout(remaining):
                    lookup = await find_turn_card_by_key(
                        client,
                        channel=intent.channel_id,
                        thread_ts=real_thread_id(intent.thread_id),
                        cancel_key=intent.id.hex,
                        intent_created_at=intent.created_at,
                        sleep=sleep,
                        now=now(),
                        time_window=time_window,
                    )
            except TimeoutError:
                log.info(
                    "slack.turn_card_recovery_budget_exhausted",
                    intent_id=str(intent.id),
                )
                return
            last_lookup_at[tenant_id] = monotonic()
            next_delay[tenant_id] = lookup.retry_after_seconds or 0.0

            if lookup.status in (CardLookupStatus.FOUND, CardLookupStatus.MULTIPLE):
                timestamps = lookup.message_timestamps or (
                    (lookup.message_ts,) if lookup.message_ts is not None else ()
                )
                if not timestamps:
                    break

                async def record(message_id: str, intent: TurnCardIntentRow = intent) -> bool:
                    return await _record_card_intent_message(runtime, intent, message_id=message_id)

                async def edit(
                    intent: TurnCardIntentRow = intent,
                    timestamps: tuple[str, ...] = timestamps,
                    client: AsyncWebClient = client,
                    channel_id: str = intent.channel_id,
                ) -> bool:
                    edits_succeeded = True
                    for message_ts in timestamps:
                        try:
                            await client.chat_update(  # pyright: ignore[reportUnknownMemberType]
                                channel=channel_id,
                                ts=message_ts,
                                **notice_update_fields(
                                    INTERRUPTED_NOTICE, blocks=to_interrupted_blocks()
                                ),
                            )
                        except _SLACK_UPDATE_ERRORS as error:
                            edits_succeeded = False
                            log.warning(
                                "slack.turn_card_recovery_edit_failed",
                                intent_id=str(intent.id),
                                message_ts=message_ts,
                                error=str(error),
                            )
                    return edits_succeeded

                async def retire(message_id: str, intent: TurnCardIntentRow = intent) -> None:
                    await _retire_card_intent(runtime, intent, expected_message_id=message_id)

                await reconcile_found_card(
                    expected_message_id=intent.message_id,
                    recovered_message_id=timestamps[0],
                    record=record,
                    edit=edit,
                    retire=retire,
                )
                break

            if lookup.status is CardLookupStatus.NOT_FOUND:
                if intent.message_id is not None:
                    # The exact known card no longer has its own Cancel key,
                    # so it is terminal or gone. Leave its content as-is.
                    await _retire_card_intent(
                        runtime,
                        intent,
                        expected_message_id=intent.message_id,
                    )
                    break
                first_no_match = no_match_at.get(intent.id)
                if (
                    first_no_match is not None
                    and monotonic() - first_no_match >= _CARD_RECOVERY_RETRY_DELAY_SECONDS
                ):
                    await _retire_card_intent(runtime, intent, expected_message_id=None)
                    break
                no_match_at.setdefault(intent.id, monotonic())
                continue

            if lookup.retry_after_seconds is not None:
                next_delay[tenant_id] = max(
                    _CARD_RECOVERY_RETRY_DELAY_SECONDS,
                    lookup.retry_after_seconds,
                )


async def _retire_card_intent(
    runtime: SlackRuntime,
    intent: TurnCardIntentRow,
    *,
    expected_message_id: str | None,
) -> None:
    try:
        async with runtime.sessionmaker() as session:
            retired = await retire_turn_card_intent(
                session,
                id=intent.id,
                expected_message_id=expected_message_id,
            )
            await session.commit()
        if retired:
            log.info("slack.turn_card_intent.retired", intent_id=str(intent.id))
    except SQLAlchemyError:
        log.exception("slack.turn_card_intent.retire_failed", intent_id=str(intent.id))


async def _record_card_intent_message(
    runtime: SlackRuntime,
    intent: TurnCardIntentRow,
    *,
    message_id: str,
) -> bool:
    try:
        async with runtime.sessionmaker() as session:
            recorded = await record_turn_card_message(
                session,
                id=intent.id,
                message_id=message_id,
            )
            await session.commit()
        return recorded
    except SQLAlchemyError:
        log.exception("slack.turn_card_intent.record_failed", intent_id=str(intent.id))
        return False


async def retire_orphaned_turns(
    runtime: SlackRuntime,
    *,
    now: datetime,
    budget_seconds: float = _SWEEP_BUDGET_SECONDS,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> list[ThreadSessionRow]:
    """Lay to rest every Slack turn whose render loop died with the previous
    process, editing its frozen status card in place and clearing its marker.

    A turn's render loop lives in the process that started it, so a deploy
    mid-turn freezes the status card on "thinking" forever while MA completes
    and bills the answer server-side. The user sees a spinner that never
    stops and has no way to tell it is dead. Marking it honestly is cheap;
    a lameduck drain story that avoids this in the first place is not.

    Builds its own per-tenant AsyncWebClient rather than taking one as a
    dependency: unlike Discord's single deployment-wide bot token, Slack's
    token is per-workspace, decrypted per use via ``resolve_web_client``, and
    never cached. Rows are grouped by tenant so a workspace with
    several wedged threads decrypts once, not once per row.

    An unreachable tenant -- an uninstalled workspace (no token row), a
    Fernet key rotated out from under a stored token, or a tenant absent from
    the platform listing -- still has every one of its rows cleared. So does
    a legacy row with no channel (every orphan already in production before
    this shipped, since the column is new, nullable, and unbackfilled) and a
    row whose card edit fails for any reason (deleted message, archived
    channel, revoked token). Otherwise an unreachable or already-gone card
    would be retried on every single boot forever.

    No once-per-process guard: this function lives in a module of free
    functions with no ``self``, so a guard would need module-level mutable
    state, which ``guideline:architecture``
    rule 3 ("no global state") forbids. It is also structurally unnecessary
    here -- the spawn site in ``__main__.py`` is a straight-line statement
    inside ``main()``, and Socket Mode reconnects are handled entirely inside
    ``SocketModeClient`` (``connect()`` starts ``monitor_current_session``,
    which reconnects on its own tasks); ``main()``'s body never re-executes,
    so this function cannot run twice in one process. If this sweep is ever
    moved onto a reconnect-driven hook (an event handler that genuinely
    re-fires, the way Discord's ``on_ready`` does), the guard becomes
    mandatory again -- a marker set by the process that is currently running
    is a live turn, not an orphan.

    This function also assumes ONE Slack adapter process. With two
    overlapping instances -- a rolling deploy that starts the new process
    before the old one has stopped -- it would retire the sibling's genuinely
    live turns, because a marker set by another live process is
    indistinguishable from one left behind by a crash. The compare-and-clear
    below narrows this but does not remove it: a sibling's turn whose marker
    has not changed since this function's read still matches the predicate.
    Gate on an owner id before scaling this service out.

    ``list_orphaned_turns`` snapshots every row once, then the per-tenant,
    per-row loop is sequential with live ``chat_update`` calls. The sweep can
    take a while when many cards need edits. The entrypoint starts this task
    before ``client.connect()``, and mention/continuation turn admission waits
    for it to finish, so this process cannot register a new active marker in
    the snapshot window. A database failure is retried with capped backoff by
    ``SlackApp``, and admission stays gated until a complete pass succeeds.
    The whole sweep ends at one time budget. Rows still open when time is up have only their marker
    cleared, and their sessions are marked dead so that the next turn starts a fresh
    one; the rows returned are those whose sessions the caller should still try to stop.

    The compare-and-clear remains useful if another process updates the row
    after this sweep's snapshot: a marker written since the read survives.
    This does not make overlapping adapter processes safe, as described above;
    the sibling's old marker can still match the predicate.
    """
    async with runtime.sessionmaker() as session:
        orphans = await list_orphaned_turns(session, platform="slack")
        ended = await list_ended_cards(
            session,
            platform="slack",
            message_ids=[
                row.active_turn_message_id for row in orphans if row.active_turn_message_id
            ],
        )
    if not orphans:
        return []
    log.info("slack.turn.orphans_found", count=len(orphans))
    deadline = asyncio.get_running_loop().time() + budget_seconds
    sweep = _Sweep(deadline, sleep)
    sweep.ended = {
        row.id
        for row in orphans
        if (row.tenant_id, row.active_turn_channel_id, row.active_turn_message_id) in ended
    }
    try:
        async with asyncio.timeout_at(deadline):
            await _sweep_rows(runtime, orphans, now=now, sweep=sweep)
    except TimeoutError:
        log.warning("slack.turn.orphan_sweep_out_of_time", open_rows=len(orphans) - len(sweep.done))
    return await _clear_open_rows(runtime, [r for r in orphans if r.id not in sweep.done], sweep)


async def _sweep_rows(
    runtime: SlackRuntime, orphans: Sequence[ThreadSessionRow], *, now: datetime, sweep: _Sweep
) -> None:
    """First ask the provider about every row, then settle the cards the time allows."""
    gate = asyncio.Semaphore(_ORPHAN_SWEEP_ROWS)

    async def ask(row: ThreadSessionRow) -> None:
        async with gate:
            sweep.turns[row.id] = await read_orphan_turn(runtime.anthropic, row)

    await _all(ask(row) for row in orphans)

    tenants = await list_tenants_by_platform(runtime.sessionmaker, platform="slack")
    team_id_by_tenant = {t.id: t.external_id for t in tenants}

    by_tenant: dict[uuid.UUID, list[ThreadSessionRow]] = {}
    for row in orphans:
        by_tenant.setdefault(row.tenant_id, []).append(row)

    # A workspace alone may use every place; with others waiting it takes two.
    share = _ORPHAN_SWEEP_ROWS if len(by_tenant) == 1 else _ORPHAN_WORKSPACE_ROWS
    places = {tenant_id: asyncio.Semaphore(share) for tenant_id in by_tenant}

    async def settle(client: AsyncWebClient | None, row: ThreadSessionRow) -> None:
        async with places[row.tenant_id], gate:
            await _retire_orphan_row(runtime, client, row, now=now, sweep=sweep)

    clients: dict[uuid.UUID, AsyncWebClient | None] = {}
    for tenant_id, rows in by_tenant.items():
        client: AsyncWebClient | None = None
        team_id = team_id_by_tenant.get(tenant_id)
        if team_id is not None:
            try:
                client = await resolve_web_client(runtime, team_id=team_id)
            except (InvalidToken, SQLAlchemyError) as err:
                # Per-tenant supervisor boundary -- mirrors _seed_tenant_defaults:
                # one tenant's bad key must not stop the sweep over its siblings.
                log.warning(
                    "slack.turn.orphan_token_unusable", tenant_id=str(tenant_id), error=str(err)
                )
        if client is None:
            # Uninstalled workspace, or a key we can no longer decrypt with.
            # Not an error -- an uninstalled workspace is a normal outcome
            # (app.py:837-839 treats a missing token row the same way). Still
            # clear below so these rows are not retried forever.
            log.info(
                "slack.turn.orphan_tenant_unreachable", tenant_id=str(tenant_id), rows=len(rows)
            )
        else:
            # The SDK's own wait on a 429 would sit outside the budget. Surface it instead.
            # The connection is the process's shared one: it is never closed here.
            client.retry_handlers = [
                h
                for h in client.retry_handlers
                if not isinstance(h, AsyncRateLimitErrorRetryHandler)
            ]
        clients[tenant_id] = client
    # Workspaces take turns, so no one waits behind another's rows.
    ordered = [row for group in zip_longest(*by_tenant.values()) for row in group if row]
    await _all(settle(clients[row.tenant_id], row) for row in ordered)


async def _all(coros: Iterable[Coroutine[None, None, None]]) -> None:
    """Run them together; the first failure cancels the rest and is raised as itself."""
    try:
        async with asyncio.TaskGroup() as group:
            for coro in coros:
                group.create_task(coro)
    except ExceptionGroup as failures:
        raise failures.exceptions[0] from None


async def _clear_open_rows(
    runtime: SlackRuntime, rows: Sequence[ThreadSessionRow], sweep: _Sweep
) -> list[ThreadSessionRow]:
    """Out of time: clear the markers in one transaction.

    The provider said which turns had finished, so only a turn that may still run has its
    session marked dead, as for one that cannot be stopped: the next turn in the thread
    starts a fresh one instead of sending into the old. Those rows are returned, for
    `stop_orphan_sessions`.
    """
    to_stop: list[ThreadSessionRow] = []
    async with runtime.sessionmaker.begin() as session:
        for row in rows:
            if row.active_turn_message_id is None:  # pragma: no cover - never listed
                continue
            if not await clear_active_turn_if_message_id(
                session, id=row.id, expected_message_id=row.active_turn_message_id
            ):
                continue
            if not sweep.turns.get(row.id, _NOT_ASKED).finished:
                await mark_dead(session, id=row.id)
                to_stop.append(row)
    return to_stop


async def stop_orphan_sessions(runtime: SlackRuntime, rows: Sequence[ThreadSessionRow]) -> None:
    """Best-effort `user.interrupt` for sessions the sweep had no time for, with its own limit."""
    with contextlib.suppress(TimeoutError):
        async with asyncio.timeout(_STOP_SESSIONS_SECONDS):
            await asyncio.gather(
                *(
                    interrupt_orphaned_session(
                        runtime.anthropic,
                        session_id=row.ma_session_id,
                        scope=orphan_scope(row, platform="slack"),
                    )
                    for row in rows
                )
            )


_NOT_ASKED = OrphanTurn(finished=False, known=False)
_INCOMPLETE_RECOVERY = "The answer could not be fully delivered.\nAsk an admin or an owner."


class _Sweep:
    """One sweep's deadline, what the provider said of each turn, and the rows settled."""

    def __init__(self, deadline: float, sleep: Callable[[float], Awaitable[None]]) -> None:
        self._deadline = deadline
        self._sleep = sleep
        self.done: set[uuid.UUID] = set()
        self.turns: dict[uuid.UUID, OrphanTurn] = {}
        self.withheld: set[uuid.UUID] = set()
        #: Rows whose card already shows how its turn ended, by its stored intent.
        self.ended: set[uuid.UUID] = set()

    def has_time(self) -> bool:
        """Whether new card work may start: the last seconds are left for writes under way."""
        return self._deadline - asyncio.get_running_loop().time() > _FINISH_RESERVE_SECONDS

    async def pause(self, seconds: float) -> bool:
        """Wait `seconds` if new work could still start after; False, without waiting, if not."""
        if seconds >= self._deadline - asyncio.get_running_loop().time() - _FINISH_RESERVE_SECONDS:
            return False
        await self._sleep(seconds)
        return True


async def _retrying(sweep: _Sweep, send: Callable[[], Awaitable[object]]) -> None:
    """Send, once more after a rate limit or an outage if time allows."""
    for attempt in range(_SLACK_ATTEMPTS):
        try:
            await send()
            return
        except _SLACK_UPDATE_ERRORS as err:
            if not is_transient_slack_error(err) or attempt == _SLACK_ATTEMPTS - 1:
                raise
            if not await sweep.pause(max(_SLACK_RETRY_PAUSE_SECONDS, retry_after_of(err) or 0.0)):
                raise


async def _retire_orphan_row(
    runtime: SlackRuntime,
    client: AsyncWebClient | None,
    row: ThreadSessionRow,
    *,
    now: datetime,
    sweep: _Sweep,
) -> None:
    """Settle one orphaned turn.

    A card whose stored intent is retired already shows how its turn ended, so it is not
    read or edited, whatever the session does. Limit: with no such record, a notice on the
    card of a turn that still runs is taken for a working card and replaced. That is so
    when retiring the intent failed, or its row was pruned after seven days.

    The provider's answer (`sweep.turns`) decides about the session: a finished turn is
    never interrupted, whatever Slack says or does. A turn it says has not finished gets the
    cut-off notice, with no read of its card. Any other card (a finished turn, or no answer
    from the provider) is read first: one that already holds an answer or a notice is left as
    it is, a working one gets the finished answer or the notice, and one that is gone, or that
    Slack will not (or, in time, cannot) let us read, is never written to.
    """
    message_id = row.active_turn_message_id
    if message_id is None:  # pragma: no cover - list_orphaned_turns filters this out
        return
    channel_id = row.active_turn_channel_id
    turn = sweep.turns.get(row.id, _NOT_ASKED)
    if not turn.finished and sweep.has_time():
        # It may have finished since the first question; ask again before cutting it off.
        turn = sweep.turns[row.id] = await read_orphan_turn(runtime.anthropic, row)
    ended = row.id in sweep.ended
    if ended:
        card = CardRead.FINISHED
    elif client is None or channel_id is None:
        card = CardRead.GONE
    elif turn.known and not turn.finished:
        # Its answer cannot be on the card, so the notice goes there without a read: Slack
        # allows some apps one read a minute, and a read here would cost another card its notice.
        card = CardRead.WORKING
    elif sweep.has_time():
        card = await read_turn_card(
            client,
            channel=channel_id,
            thread_ts=real_thread_id(row.thread_id),
            message_ts=message_id,
        )
    else:
        card = CardRead.UNREADABLE

    async def known() -> OrphanTurn:
        return turn

    if card in (CardRead.GONE, CardRead.UNREADABLE, CardRead.UNKNOWN):
        # A card that cannot be read is left alone; the card recovery marks it.
        decision = OrphanCardDecision("cut_off")
    else:
        async with runtime.sessionmaker() as session:
            decision = await decide_orphan_card(
                session, row, card_is_working=card is CardRead.WORKING, read=known
            )
    interrupt = (ended or decision.action == "cut_off") and not turn.finished
    writable = card in (CardRead.WORKING, CardRead.FINISHED) and sweep.has_time()
    if writable and client is not None and channel_id is not None and decision.action != "leave":
        try:
            if (
                decision.action == "deliver"
                and decision.text
                and not await _put_answer_on_card(
                    runtime,
                    row,
                    client,
                    channel_id,
                    real_thread_id(row.thread_id),
                    message_id,
                    decision.text,
                    sweep,
                )
            ):
                decision = OrphanCardDecision("cut_off")
            if decision.action == "cut_off":
                await _retrying(
                    sweep,
                    partial(
                        client.chat_update,  # pyright: ignore[reportUnknownMemberType]
                        channel=channel_id,
                        ts=message_id,
                        **notice_update_fields(INTERRUPTED_NOTICE, blocks=to_interrupted_blocks()),
                    ),
                )
            log.info(
                (
                    "slack.turn.orphan_answer_withheld"
                    if row.id in sweep.withheld
                    else "slack.turn.orphan_resumed"
                    if decision.action == "deliver"
                    else "slack.turn.orphan_retired"
                ),
                thread_id=row.thread_id,
                channel_id=channel_id,
                status_ts=message_id,
                # How long the user stared at a spinner -- after a
                # crash this is the only surviving trace, since the
                # turn's own logs died with its container.
                frozen_for_s=(
                    (now - row.active_turn_started_at).total_seconds()
                    if row.active_turn_started_at is not None
                    else None
                ),
            )
        except _SLACK_UPDATE_ERRORS as err:
            # The card cannot be edited, now or in time: it says nothing more.
            log.warning("slack.turn.orphan_retire_failed", thread_id=row.thread_id, error=str(err))
    cleared = await retire_orphan_marker(
        runtime.sessionmaker, runtime.anthropic, row, platform="slack", interrupt=interrupt
    )
    sweep.done.add(row.id)
    if not cleared:
        log.info("slack.turn.orphan_marker_moved", thread_id=row.thread_id, message_id=message_id)


async def _put_answer_on_card(
    runtime: SlackRuntime,
    row: ThreadSessionRow,
    client: AsyncWebClient,
    channel: str,
    thread_ts: str | None,
    card_ts: str,
    text: str,
    sweep: _Sweep,
) -> bool:
    """The finished answer replaces the working card; any overflow follows in the thread.

    False, with nothing sent, when the text leaves nothing to show. Once the card holds
    the first part the row is finished: a later part that cannot be posted is logged.
    """
    deliveries = await render_slack_tables(text, enabled=False, ping_people=False)
    if not text.strip() or not deliveries:
        return False
    if len(deliveries) > 1 and not await _may_post_recovered_overflow(runtime, row):
        await _retrying(
            sweep,
            partial(  # pyright: ignore[reportUnknownVariableType]
                client.chat_update,  # pyright: ignore[reportUnknownMemberType]
                channel=channel,
                ts=card_ts,
                **notice_update_fields(
                    _INCOMPLETE_RECOVERY,
                    blocks=error_blocks_from_text(_INCOMPLETE_RECOVERY),
                ),
            ),
        )
        sweep.withheld.add(row.id)
        return True
    first, block = deliveries[0]
    await _retrying(
        sweep,
        partial(  # pyright: ignore[reportUnknownVariableType]
            client.chat_update,  # pyright: ignore[reportUnknownMemberType]
            channel=channel,
            ts=card_ts,
            blocks=[block],
            text=notification_text(first),
        ),
    )
    posted = 0
    for chunk, overflow in deliveries[1:]:
        try:
            if not await _may_post_recovered_overflow(runtime, row):
                sweep.withheld.add(row.id)
                if posted == 0:
                    await _retrying(
                        sweep,
                        partial(  # pyright: ignore[reportUnknownVariableType]
                            client.chat_update,  # pyright: ignore[reportUnknownMemberType]
                            channel=channel,
                            ts=card_ts,
                            **notice_update_fields(
                                _INCOMPLETE_RECOVERY,
                                blocks=error_blocks_from_text(_INCOMPLETE_RECOVERY),
                            ),
                        ),
                    )
                break
            await _retrying(
                sweep,
                partial(  # pyright: ignore[reportUnknownVariableType]
                    client.chat_postMessage,  # pyright: ignore[reportUnknownMemberType]
                    channel=channel,
                    thread_ts=thread_ts,
                    blocks=[overflow],
                    text=notification_text(chunk),
                ),
            )
            posted += 1
        except (*_SLACK_UPDATE_ERRORS, asyncio.CancelledError) as err:
            log.warning("slack.turn.orphan_overflow_failed", thread_id=thread_ts, error=repr(err))
            if isinstance(err, asyncio.CancelledError):
                raise
            break
    return True


async def _may_post_recovered_overflow(runtime: SlackRuntime, row: ThreadSessionRow) -> bool:
    """Use the same workspace admission rule as background delivery before a new post."""
    try:
        tenant = await get_tenant_liveness(runtime.sessionmaker, row.tenant_id)
    except SQLAlchemyError:
        log.warning("slack.turn.orphan_tenant_unreadable", tenant_id=str(row.tenant_id))
        return False
    return tenant is not None and tenant.archived_at is None and tenant.retired_at is None
