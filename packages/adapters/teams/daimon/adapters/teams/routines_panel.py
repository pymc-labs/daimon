"""The `routines` command, its card actions and its create dialog.

Mirrors Slack's `/routines` panel and its rules: a member sees only the
routines they created, an admin sees all; only an admin or the creator may
pause, resume, read the last output or delete one; only an admin may create.
Every click re-verifies the clicker and re-reads the row, so a stale card
grants nothing. Moving a routine answers at once and edits the panel with the outcome: its
publish checks outlast Teams' five-second invoke window, past which Teams sends the press
again.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import structlog
from daimon.adapters.teams.card import notice_adaptive_card
from daimon.adapters.teams.card_actions import (
    FAILED,
    Actor,
    card_actor,
    dialog,
    dialog_message,
    dialog_notice,
    edit_origin_card,
    guarded,
    replace_card,
    toast,
    web_links,
)
from daimon.adapters.teams.commands import CommandContext
from daimon.adapters.teams.identity import DENIED
from daimon.adapters.teams.lifecycle import TEAMS_SEND_ERRORS
from daimon.adapters.teams.routines_card import (
    FORM_FIELDS,
    confirm_delete_card,
    create_form,
    created_notice,
    form_values,
    output_card,
    panel_card,
)
from daimon.adapters.teams.runtime import TeamsRuntime
from daimon.core import routine_service
from daimon.core.admin_actions import DelegatedAction
from daimon.core.authz import build_subject
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.errors import StoreError
from daimon.core.posted_controls.routines import apply_routine_action
from daimon.core.routine_service import (
    InvalidSchedule,
    NewRoutine,
    RoutineCaller,
    RoutineEnv,
    RoutineNotFound,
    RoutineNotOwned,
    RoutineRefused,
    UnknownAgent,
)
from daimon.core.routines import (
    MOVED_TO_WORKFLOWS,
    can_manage_routine,
    can_read_routine_output,
    panel_rows,
    routine_for_reader,
)
from daimon.core.stores import routines as store
from daimon.core.stores.domain import RoutineRow
from daimon.core.teams_bot_framework import SERVICE_URL
from daimon.core.workflows.chat_cards import Presser, move_routine
from microsoft_teams.api import (
    AdaptiveCardInvokeActivity,
    AdaptiveCardInvokeResponse,
    MessageActivityInput,
    TaskFetchInvokeActivity,
    TaskModuleInvokeResponse,
    TaskSubmitInvokeActivity,
)
from microsoft_teams.apps import ActivityContext
from microsoft_teams.cards import AdaptiveCard

if TYPE_CHECKING:
    from daimon.adapters.teams.lifecycle import TeamsSender
    from daimon.adapters.teams.output_delivery import Spawn

log = structlog.get_logger()

GONE = "This routine no longer exists."
NOT_OWNER = "Only the routine's creator or an admin can do that."
ADMIN_ONLY = "Only an admin can create routines."
NEW_ROUTINE = "New routine"
_EVENT = "teams.routines.failed"
MOVING = "Moving..."
#: Panels whose Move press runs in this process: another press here starts nothing. Only
#: saves work: across processes the routine's row lock lets one press move it.
_moving: set[tuple[str, str]] = set()


class RoutinesPanel:
    """Handlers for the command, the panel buttons and the create dialog."""

    def __init__(self, runtime: TeamsRuntime, *, sender: TeamsSender, spawn: Spawn) -> None:
        self._runtime = runtime
        self._sender = sender
        # Tracked, so a shutdown waits for the move to finish.
        self._spawn = spawn

    async def command(self, context: CommandContext) -> None:
        user_id, is_admin = context.inbound.user_id, context.is_admin
        asked = context.asked_in or context.inbound
        await context.send_card(
            await self._panel(
                context.tenant_id,
                user_id=user_id,
                is_admin=is_admin,
                foreign=context.inbound.is_foreign,
                where=(asked.channel_id, asked.thread_id),
            )
        )

    async def on_action(
        self, ctx: ActivityContext[AdaptiveCardInvokeActivity]
    ) -> AdaptiveCardInvokeResponse:
        return await guarded(self._act(ctx.activity), toast(FAILED), _EVENT)

    async def on_dialog_open(
        self, ctx: ActivityContext[TaskFetchInvokeActivity]
    ) -> TaskModuleInvokeResponse:
        return await guarded(self._open(ctx.activity), dialog_notice(NEW_ROUTINE, FAILED), _EVENT)

    async def on_dialog_submit(
        self, ctx: ActivityContext[TaskSubmitInvokeActivity]
    ) -> TaskModuleInvokeResponse:
        return await guarded(self._submit(ctx), dialog_message(FAILED), _EVENT)

    async def _panel(
        self,
        tenant_id: uuid.UUID,
        *,
        user_id: str,
        is_admin: bool,
        notice: str | None = None,
        foreign: bool = False,
        where: tuple[str | None, str | None],
    ) -> AdaptiveCard:
        async with self._runtime.sessionmaker() as session:
            rows = await store.list_routines_for_tenant(session, tenant_id=tenant_id)
            if not is_admin:
                # A routine's label and trigger are its creator's work.
                rows = [row for row in rows if row.created_by_user_id == user_id]
            rows = [routine_for_reader(row, user_id=user_id) for row in rows]
            shown, hidden = panel_rows(rows)
            moved = await store.migrated_workflows(session, [row.id for row in shown])
        channel_id, thread_id = where
        links = await web_links(
            self._runtime,
            tenant_id,
            admin=is_admin,
            foreign=foreign,
            channel_id=channel_id,
            thread_id=thread_id,
        )
        return panel_card(
            shown,
            hidden,
            user_id=user_id,
            is_admin=is_admin,
            notice=notice,
            web_url=links.routine() if links else None,
            moved={r: links.workflow(w) if links else None for r, (w, _) in moved.items()},
        )

    def _service_caller(self, actor: Actor) -> RoutineCaller:
        return RoutineCaller(
            tenant_id=actor.tenant_id,
            subject=build_subject(
                is_admin=actor.admin_for(DelegatedAction.ROUTINES), platform_user_id=actor.user_id
            ),
            platform="teams",
            is_admin=actor.admin_for(DelegatedAction.ROUTINES),
        )

    def _service_env(self, tenant_id: uuid.UUID) -> RoutineEnv:
        """The panel sets no destination, so it brings no platform lookup."""
        return RoutineEnv(
            sessionmaker=self._runtime.sessionmaker,
            anthropic=self._runtime.anthropic,
            load_view=routine_service.isolation_view_loader(
                self._runtime.sessionmaker, self._runtime.anthropic, tenant_id
            ),
        )

    async def _act(self, activity: AdaptiveCardInvokeActivity) -> AdaptiveCardInvokeResponse:
        actor = await card_actor(self._runtime, activity)
        if actor is None:
            return toast(DENIED)
        data = activity.value.action.data
        op = data.get("op")
        notice: str | None = None
        if op != "refresh":
            try:
                routine_id = uuid.UUID(str(data.get("routine")))
            except ValueError:
                return toast(GONE)
            tenant_id = actor.tenant_id
            if op == "move":
                return self._start_move(actor, routine_id, activity)
            if op == "confirm_delete":
                try:
                    await routine_service.delete_routine(
                        self._service_env(tenant_id),
                        self._service_caller(actor),
                        routine_id,
                    )
                except RoutineNotOwned:
                    return toast(NOT_OWNER)
                except RoutineNotFound:
                    return toast(GONE)
                except RoutineRefused as refused:  # moved to Workflows after the card was shown
                    return toast(str(refused))
                notice = "🗑️ Routine deleted."
            else:
                async with self._runtime.sessionmaker.begin() as session:
                    if op in ("pause", "resume"):

                        async def allowed(row: RoutineRow) -> bool:
                            return can_manage_routine(
                                row,
                                user_id=actor.user_id,
                                is_admin=actor.admin_for(DelegatedAction.ROUTINES),
                            )

                        try:
                            result = await apply_routine_action(
                                session,
                                routine_id,
                                tenant_id=tenant_id,
                                op=op,
                                allowed=allowed,
                                load=store.get_routine,
                                pause=store.pause_routine,
                                resume=store.resume_routine,
                                now=lambda: datetime.now(UTC),
                            )
                        except StoreError as exc:
                            return toast(str(exc))
                        if result != "changed":
                            if result == "already_running":
                                return toast("This routine is already on.")
                            if result == "moved":
                                return toast(MOVED_TO_WORKFLOWS)
                            return toast(GONE if result == "gone" else NOT_OWNER)
                    else:
                        row = await store.get_routine(session, routine_id, tenant_id=tenant_id)
                        if row is None:
                            return toast(GONE)
                        if not can_manage_routine(
                            row,
                            user_id=actor.user_id,
                            is_admin=actor.admin_for(DelegatedAction.ROUTINES),
                        ):
                            return toast(NOT_OWNER)
                        if op == "output":
                            if not can_read_routine_output(row, user_id=actor.user_id):
                                return toast("Only the owner can read a private routine result.")
                            return replace_card(output_card(row))
                        if op == "delete":
                            return replace_card(confirm_delete_card(row))
        card = await self._panel(
            actor.tenant_id,
            user_id=actor.user_id,
            is_admin=actor.admin_for(DelegatedAction.ROUTINES),
            notice=notice,
            foreign=actor.foreign,
            where=actor.channel_thread,
        )
        return replace_card(card)

    def _start_move(
        self, actor: Actor, routine_id: uuid.UUID, activity: AdaptiveCardInvokeActivity
    ) -> AdaptiveCardInvokeResponse:
        """Answer at once; the panel is edited with the outcome when the move is done."""
        message_id = activity.reply_to_id
        if not message_id:
            return toast(FAILED)
        conversation_id = activity.conversation.id
        key = (conversation_id, message_id)
        if key in _moving:
            return toast(MOVING)
        _moving.add(key)

        async def move() -> None:
            try:
                refusal = await move_routine(
                    self._runtime.sessionmaker,
                    self._runtime.settings,
                    Presser(actor.tenant_id, "teams", actor.user_id),
                    routine_id,
                    client=self._runtime.anthropic,
                )
                card = await self._panel(
                    actor.tenant_id,
                    user_id=actor.user_id,
                    is_admin=actor.admin_for(DelegatedAction.ROUTINES),
                    notice=refusal,
                    foreign=actor.foreign,
                    where=actor.channel_thread,
                )
            except Exception:
                # Boundary: the panel must end with the outcome, not the press hanging.
                log.exception(_EVENT, op="move")
                card = notice_adaptive_card(FAILED)
            try:
                update = MessageActivityInput(id=message_id).add_card(card)
                await self._sender.send(conversation_id, update, service_url=SERVICE_URL)
            except TEAMS_SEND_ERRORS:
                log.warning("teams.routines.move_edit_failed")
            finally:
                _moving.discard(key)

        self._spawn(move(), name="teams.routine_move")
        return toast(MOVING)

    async def _form(
        self, actor: Actor, values: dict[str, str], error: str | None = None
    ) -> TaskModuleInvokeResponse:
        agents = await list_agents_by_tenant(
            self._runtime.anthropic, tenant_id=actor.tenant_id, records=self._runtime.sessionmaker
        )
        names = (agent.metadata.get(MA_METADATA_KEY_NAME) for agent in agents)
        form = create_form(sorted(name for name in names if name), values, error)
        return dialog(NEW_ROUTINE, form)

    async def _open(self, activity: TaskFetchInvokeActivity) -> TaskModuleInvokeResponse:
        actor = await card_actor(self._runtime, activity)
        if actor is None or not actor.admin_for(DelegatedAction.ROUTINES):
            return dialog_notice(NEW_ROUTINE, DENIED if actor is None else ADMIN_ONLY)
        return await self._form(actor, {})

    async def _submit(
        self, ctx: ActivityContext[TaskSubmitInvokeActivity]
    ) -> TaskModuleInvokeResponse:
        actor = await card_actor(self._runtime, ctx.activity)
        if actor is None or not actor.admin_for(DelegatedAction.ROUTINES):
            return dialog_message(DENIED if actor is None else ADMIN_ONLY)
        values = form_values(ctx.activity.value.data)
        error = await self._create(actor, values)
        if error is not None:
            return await self._form(actor, values, error)
        created = created_notice(values["agent"], values["cron"], values["timezone"])
        if ctx.activity.reply_to_id:
            panel = await self._panel(
                actor.tenant_id,
                user_id=actor.user_id,
                is_admin=True,
                notice=created,
                foreign=actor.foreign,
                where=actor.channel_thread,
            )
            await edit_origin_card(ctx, panel)
        return dialog_message(created)

    async def _create(self, actor: Actor, values: dict[str, str]) -> str | None:
        """Validate and write the routine; the error to show, or None once created."""
        missing = [label for field, label in FORM_FIELDS.items() if not values[field]]
        if missing:
            return f"{missing[0]} is required."
        try:
            await routine_service.create_routine(
                self._service_env(actor.tenant_id),
                self._service_caller(actor),
                NewRoutine(
                    agent_name=values["agent"],
                    cron_expr=values["cron"],
                    timezone=values["timezone"],
                    trigger_message=values["message"],
                ),
            )
        except InvalidSchedule:
            return "That schedule or time zone isn't valid.\n\nCheck both and try again."
        except UnknownAgent:
            return f"No agent named {values['agent']!r} found."
        except RoutineRefused as refused:
            return str(refused)
        log.info("teams.routines.created", tenant_id=str(actor.tenant_id), agent=values["agent"])
        return None
