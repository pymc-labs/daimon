"""Web chat turns: admitted like any chat's, run apart from the request that started them,
and streamed to whoever is watching.

One turn per chat at a time. A web chat sits in its person's own place (`place_of`),
seen only by them; its thread is `web:<chat id>`.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable, Coroutine
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Final

import anthropic
import structlog
from daimon.adapters.web.answering import answering_id, open_agent
from daimon.adapters.web.cards import WebCards
from daimon.adapters.web.control_cards import WebControlCards
from daimon.adapters.web.credential_cards import WebCredentialCards
from daimon.adapters.web.directory import AgentDirectory, principal_now, web_access
from daimon.adapters.web.files import (
    attachment_files,
    attachment_prompt,
    attachment_videos,
    keep_output,
    seal_attachment,
)
from daimon.adapters.web.lifecycle import WebTurnLifecycle
from daimon.adapters.web.refusals import (
    KEY_SAVED,
    busy,
    failed,
    nobody,
    not_read,
    not_run,
    refusal_for,
)
from daimon.adapters.web.stream import StreamRegistry, TurnStream
from daimon.adapters.web.stream_events import ReplyView
from daimon.core.anthropic_guard import guard_selfhosted_channel
from daimon.core.artifact_pages.model import page_url
from daimon.core.authz import Surface
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.config import Settings, WebSettings
from daimon.core.continuity.continuation import (
    WATCH_REASONS,
    ContinuationRequest,
    ResponderChanged,
    check_wake_responder,
    continuation_attended,
    reason_attended,
)
from daimon.core.direct_messages import bounded_turns
from daimon.core.errors import UserFacingError
from daimon.core.handoff_context import TranscriptTurn, render_previous_session
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.observability import capture_exception_with_scope
from daimon.core.output_delivery import (
    DeliverableFile,
    NoticedFiles,
    OutputPostingUnavailable,
    SkippedFile,
    render_skip_notice,
    sweep_outputs,
)
from daimon.core.output_runtime import OutputRuntime
from daimon.core.stores import artifact_pages as artifact_store
from daimon.core.stores import file_uploads
from daimon.core.stores import web_chat as chat_store
from daimon.core.stores.domain import (
    ContinuationReason,
    Role,
    TaskContinuationRow,
    WebCard,
    WebMessageBlocks,
    WebMessageRow,
    WebMessageStatus,
    WebOutputFile,
    WebPersonRow,
    WebRefusalCard,
    WebThreadRow,
)
from daimon.core.stores.tenants import get_turn_cap
from daimon.core.stores.turn_card_intents import (
    create_turn_card_intent,
    record_turn_card_message,
    retire_turn_card_intent,
)
from daimon.core.stores.web_notices import WebControlNotice, WebNotice
from daimon.core.turn import turn_deadline
from daimon.core.turn.admission import (
    Admission,
    AdmissionDenied,
    MissingTurnConfigError,
    admit,
    backend_facts,
)
from daimon.core.turn.bookkeeping import TurnMarker, release_turn_marker, write_turn_marker
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import (
    SessionAgentMismatch,
    SessionBusyError,
    SessionPreparationFailed,
    TurnNotStarted,
)
from daimon.core.turn.outcomes import (
    current_outcome,
    finish_with_error,
    observe_turn,
    record_refusal,
)
from daimon.core.turn.prepare import bind_session
from daimon.core.turn.run import run_prepared_turn
from daimon.core.turn.slots import holding, release_turn_slot, wait_for_slot
from daimon.core.turn.state import ToolUseBlock
from daimon.core.turn_origin import PageOrigin, render_turn_origin, turn_origin
from daimon.core.turn_queue import TurnQueue
from daimon.core.untrusted import render_untrusted
from daimon.core.web_identity import (
    WebPrincipal,
    place_of,
    thread_key,
    with_spend_person,
)
from daimon.core.web_roles_rules import person_still_here
from daimon.core.workflows import service
from daimon.core.workflows.access import Who
from daimon.core.workflows.catalog import tenant_agents, tenant_environments, tenant_skills
from daimon.core.workflows.context import WorkflowContext
from daimon.core.workflows.service import Env
from mux.errors import MuxError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

_BIND_REFUSALS = (SessionPreparationFailed, SessionBusyError, SessionAgentMismatch)
#: What a queued turn hands back to its dispatcher, which retries or settles the wake.
_WAKE_REFUSALS = (
    *_BIND_REFUSALS,
    TurnNotStarted,
    AdmissionDenied,
    UserFacingError,
    ResponderChanged,
)
_SPEND_SLOTS = ("balance_depleted", "cap_exceeded", "allowance_exhausted")


PAGE_ASK_ORIGIN: Final = "page"
"""An ask thread's turns (`daimon.ask`): attended, but no person's own message."""


def said(message: WebMessageRow) -> str:
    """The message as the agent reads it: a page's text arrives as untrusted page text."""
    if not message.blocks.from_page:
        return message.content
    return render_untrusted(message.content, source="artifact_page", tag="page_text")


def _attended(wake: ContinuationReason | None, queued: TaskContinuationRow | None) -> bool | None:
    """Whether a person can be there for a wake; None for a person's own message."""
    if queued is not None:
        return continuation_attended(queued)
    return None if wake is None else reason_attended(wake)


def _target_name(wake: TaskContinuationRow | ContinuationRequest, current: str | None) -> str:
    """The agent a wake is for, told apart from `current`: two agents can share a name."""
    return "another agent" if wake.target_name == current else wake.target_name


class WebTurns:
    """The web process's running turns: their streams, stop switches and slots."""

    def __init__(self, settings: Settings, web: WebSettings, deps: TurnDeps) -> None:
        self.web = web
        self.deps = deps
        self.queue = TurnQueue.from_settings(settings.turn_queue, platform="web")
        self.streams = StreamRegistry()
        self.agents = AgentDirectory()
        self.cards = WebCards(deps.sessionmaker)
        # The live reply of each thread with a running turn, for cards raised from outside.
        self.lifecycles: dict[uuid.UUID, WebTurnLifecycle] = {}
        self.credentials = WebCredentialCards(
            deps.sessionmaker, deps.anthropic, self.lifecycles.get
        )
        self.controls = WebControlCards(settings, deps, self.lifecycles.get, self.spawn)
        self.draining = False
        self._noticed = NoticedFiles()
        self._cancels: dict[uuid.UUID, asyncio.Event] = {}
        self._tasks: set[asyncio.Task[None]] = set()

    async def on_notice(self, notice: WebNotice) -> None:
        """Raise the card an MCP process's notice names."""
        if isinstance(notice, WebControlNotice):
            await self.controls.raise_card(notice)
        else:
            await self.credentials.raise_card(notice)

    @property
    def sessionmaker(self) -> async_sessionmaker[AsyncSession]:
        return self.deps.sessionmaker

    def spawn(self, coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        """Run `coro` as a task a shutdown waits for (`drain`)."""
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def start(
        self,
        *,
        person: WebPersonRow,
        principal: WebPrincipal,
        thread: WebThreadRow,
        message: WebMessageRow,
        selected_node: str | None = None,
        follow_up: ContinuationRequest | None = None,
        call_id: uuid.UUID | None = None,
        seen: str | None = None,
    ) -> TurnStream:
        """Run a turn answering `message`; its stream at once, before it is admitted.

        `selected_node` is the workflow node the person had selected, for a workflow's
        Ask Daimon chat. `follow_up` is the wake the chat apps would queue for this turn:
        `message` is then the agent's cue, no message of the person's own. `call_id` is the
        approved call this turn is to run. `seen` is the agent the person wrote to: the
        message is taken back when another one would answer it."""
        stream = self.streams.open(thread.id, message.id)
        self.spawn(
            self._run(
                person,
                principal,
                thread,
                message,
                stream,
                selected_node,
                follow_up,
                call_id=call_id,
                seen=seen,
            )
        )
        return stream

    async def run_wake(
        self,
        row: TaskContinuationRow,
        seed: str,
        *,
        person: WebPersonRow,
        principal: WebPrincipal,
        thread: WebThreadRow,
    ) -> None:
        """Run a queued turn in `thread`: a fired watch's, unattended and seeded with its
        evidence, or the person's own work that waited for a connection. A busy chat, a full
        queue or a refusal raises, so the wake is retried or settled; nothing shows in the
        chat until the turn runs."""
        cue = WebMessageRow(
            id=uuid.uuid4(),
            tenant_id=thread.tenant_id,
            thread_id=thread.id,
            role="user",
            content=seed,
            blocks=WebMessageBlocks(),
            turn_id=None,
            status="done",
            cost_usd=None,
            duration_ms=None,
            feedback=None,
            seq=2**62,  # after every message, so a reseed replays the whole chat
            created_at=datetime.now(UTC),
        )
        try:
            stream = self.streams.open(thread.id, cue.id)
        except RuntimeError:
            raise SessionBusyError(
                pending_reasons=(row.reason,), retry_after=datetime.now(UTC) + timedelta(seconds=30)
            ) from None
        await self._run(person, principal, thread, cue, stream, queued=row)

    async def stop(self, thread_id: uuid.UUID, clicker: str) -> bool:
        """Stop the running turn; a card it waits on is answered Deny so it can end."""
        cancel = self._cancels.get(thread_id)
        if cancel is None:
            return False
        cancel.set()
        await self.cards.deny_open(thread_id, clicker)
        return True

    async def drain(self, timeout_s: float, stop_grace_s: float = 10) -> None:
        """Let running turns finish, then stop the rest.

        A turn that has not stopped after `stop_grace_s` is cancelled and keeps its marker:
        its session may still run, and the next start's sweep interrupts it.
        """
        self.deps.running_turns.begin_shutdown()
        self.draining = True
        await self.cards.deny_all_open()
        if self._tasks:
            await asyncio.wait(set(self._tasks), timeout=timeout_s)
        for cancel in self._cancels.values():
            cancel.set()
        if self._tasks:
            await asyncio.wait(set(self._tasks), timeout=stop_grace_s)
        # Waited for: each releases its marker while the database is still open.
        await self.deps.running_turns.cancel_for_shutdown(self._tasks, timeout=5)

    async def _run(
        self,
        person: WebPersonRow,
        principal: WebPrincipal,
        thread: WebThreadRow,
        message: WebMessageRow,
        stream: TurnStream,
        selected_node: str | None = None,
        follow_up: ContinuationRequest | None = None,
        queued: TaskContinuationRow | None = None,
        call_id: uuid.UUID | None = None,
        seen: str | None = None,
    ) -> None:
        turn_id, key, place = uuid.uuid4(), thread_key(thread.id), place_of(thread.person_id)

        async def save(
            reply_id: uuid.UUID,
            view: ReplyView,
            status: WebMessageStatus,
            card: WebCard | None,
            ms: int | None,
            files: tuple[WebOutputFile, ...] = (),
            cost_usd: Decimal | None = None,
        ) -> WebMessageRow:
            blocks = WebMessageBlocks(
                steps=view.steps,
                files=files,
                card=card,
                artifacts=lifecycle.artifacts,
                notices=lifecycle.notices,
                agent_name=lifecycle.agent_name,
            )
            async with self.sessionmaker.begin() as session:
                row = await chat_store.upsert_assistant_message(
                    session,
                    tenant_id=thread.tenant_id,
                    thread_id=thread.id,
                    message_id=reply_id,
                    turn_id=turn_id,
                    content=view.text,
                    blocks=blocks,
                    status=status,
                    cost_usd=cost_usd,
                    duration_ms=ms,
                    usage_refs=lifecycle.usage_refs,
                )
                if row is not None:
                    [row] = await chat_store.priced(session, [row], markup=self.deps.markup)
                    await chat_store.update_thread(
                        session, thread_id=thread.id, updated_at=datetime.now(UTC)
                    )
            # The chat was deleted meanwhile: the reply is shown to whoever still watches
            # and kept nowhere, and the files stored for it go too.
            if row is None and files:
                async with self.sessionmaker.begin() as session:
                    await file_uploads.delete_unreferenced_web_uploads(
                        session, person_id=person.id, handle_ids=[file.id for file in files]
                    )
            return row or WebMessageRow(
                id=reply_id,
                tenant_id=thread.tenant_id,
                thread_id=thread.id,
                role="assistant",
                content=view.text,
                blocks=blocks,
                turn_id=turn_id,
                status=status,
                cost_usd=cost_usd,
                duration_ms=ms,
                feedback=None,
                seq=0,
                created_at=datetime.now(UTC),
            )

        refusals = _WAKE_REFUSALS if queued is not None else ()

        async def close_call() -> None:
            if call_id is not None:
                await self.controls.close_unrun(call_id, thread.id)

        lifecycle = self.lifecycles[thread.id] = WebTurnLifecycle(
            stream, save, before_end=close_call
        )
        cancel = self._cancels[thread.id] = asyncio.Event()
        try:
            if queued is None:
                await save(lifecycle.reply_id, ReplyView(), "running", None, None)
            cap = await get_turn_cap(
                self.sessionmaker,
                tenant_id=thread.tenant_id,
                default=self.web.max_concurrent_turns_per_tenant,
            )
            ticket = self.queue.admit(thread.tenant_id, cap=cap, conversation_id=key)
            if ticket is None:
                if queued is not None:
                    raise TurnNotStarted("queue_full")
                record_refusal(
                    self.sessionmaker,
                    tenant_id=thread.tenant_id,
                    platform="web",
                    channel_id=place,
                    thread_id=key,
                )
                await lifecycle.finish("done", card=busy())
                return
            with (
                holding(ticket),
                observe_turn(
                    self.sessionmaker,
                    tenant_id=thread.tenant_id,
                    platform="web",
                    channel_id=place,
                    thread_id=key,
                ),
            ):
                try:
                    async with guard_selfhosted_channel(
                        self.sessionmaker,
                        tenant_id=thread.tenant_id,
                        platform="web",
                        channel_id=place,
                        thread_id=key,
                        caller_id=principal.external_id,
                        default=self.deps.deployment_default,
                    ):
                        await self._admitted(
                            person,
                            principal,
                            thread,
                            message,
                            lifecycle,
                            cancel,
                            selected_node,
                            follow_up,
                            queued,
                            seen,
                        )
                finally:
                    release_turn_slot()
        except refusals:
            raise
        except asyncio.CancelledError:
            await asyncio.shield(self._end(lifecycle, "stopped"))
            raise
        except Exception as exc:
            if isinstance(exc, AdmissionDenied) and (
                exc.reason == "membership_unavailable" or exc.cause == "publishing_hold_unavailable"
            ):
                await self._end(lifecycle, "done", refusal_for(exc))
            else:
                log.error("web.turn.failed", thread_id=str(thread.id), exc_info=exc)
                capture_exception_with_scope(exc)
                await self._end(lifecycle, "done", failed(exc))
        finally:
            await close_call()  # for a turn that broke before its end was saved
            self._cancels.pop(thread.id, None)
            self.lifecycles.pop(thread.id, None)
            await stream.close()
            self.streams.close_later(thread.id, stream)

    async def _end(
        self,
        lifecycle: WebTurnLifecycle,
        status: WebMessageStatus,
        card: WebRefusalCard | None = None,
    ) -> None:
        if not lifecycle.finished:
            try:
                await lifecycle.finish(status, card=card)
            except Exception:
                log.exception("web.turn.finish_failed")

    async def _admitted(
        self,
        person: WebPersonRow,
        principal: WebPrincipal,
        thread: WebThreadRow,
        message: WebMessageRow,
        lifecycle: WebTurnLifecycle,
        cancel: asyncio.Event,
        selected_node: str | None,
        follow_up: ContinuationRequest | None,
        queued: TaskContinuationRow | None,
        seen: str | None,
    ) -> None:
        deps, key, tenant_id = self.deps, thread_key(thread.id), thread.tenant_id
        waited = queued or follow_up
        wake = None if waited is None else waited.reason
        place = place_of(thread.person_id)
        if follow_up is not None and not follow_up.target_ma_agent_id:
            await lifecycle.finish("done", card=not_run(KEY_SAVED))
            return
        async with self.sessionmaker() as session:
            principal = await with_spend_person(session, person, principal)
        try:
            admission = await admit(
                deps,
                event_role_ids=None,
                tenant_id=tenant_id,
                platform="web",
                external_user_id=principal.external_id,
                channel_id=place,
                thread_id=key,
                role=principal.role,
                role_ids=principal.role_ids,
                verified_membership=principal.verified_membership,
                now=datetime.now(UTC),
                requester_org=principal.org,
                requester_home_id=principal.home_id,
                surface=Surface.WEB,
                principal_platform=principal.platform,
                spend_person=principal.spend_person,
                # A page's ask is no person's own message: person-only tools refuse it.
                origin=wake or ("chat" if thread.artifact_id is None else PAGE_ASK_ORIGIN),
                attended=_attended(wake, queued),
            )
        except (
            MissingTurnConfigError,
            MAResolverMissError,
            AdmissionDenied,
            UserFacingError,
        ) as err:
            if queued is not None:
                raise
            tried, name, closed = await self._tried(person, principal, thread)
            meant = seen if follow_up is None else follow_up.target_ma_agent_id
            if meant is not None and tried is not None and tried != meant:
                if closed:
                    card = nobody()
                elif follow_up is None:
                    card = not_read(name)
                else:
                    changed = ResponderChanged(
                        target_name=_target_name(follow_up, name),
                        current_name=name or "another agent",
                        reason=follow_up.reason,
                    )
                    card = not_run(changed.message)
            else:
                admin = principal.role is Role.ADMIN and tried is not None and not closed
                card = refusal_for(err, agent=name, agent_id=tried, admin=admin)
            await lifecycle.finish("done", card=card)
            return
        agent_id, agent_name = str(admission.agent.id), admission.agent.name
        if not await self._may_use(person, agent_id):
            if queued is not None:
                raise AdmissionDenied(reason="invoker_not_allowed")
            await lifecycle.finish("done", card=nobody())
            return
        if seen is not None and agent_id != seen:
            await lifecycle.finish("done", card=not_read(agent_name))
            return
        if waited is not None:
            try:
                self._check_responder(waited, admission)
            except ResponderChanged as changed:
                if queued is not None:
                    raise
                await lifecycle.finish("done", card=not_run(changed.message))
                return
        await lifecycle.written_by(agent_name, named=admission.config.thread_binding_kind is None)
        async with self.sessionmaker.begin() as session:
            thread = await chat_store.record_agent(
                session, thread, agent_id=agent_id, agent_name=agent_name
            )
            intent = await create_turn_card_intent(
                session,
                tenant_id=tenant_id,
                platform="web",
                thread_id=key,
                turn_token=uuid.uuid4(),
                channel_id=key,
            )
            await record_turn_card_message(
                session, id=intent.id, message_id=str(lifecycle.reply_id)
            )
        marker = TurnMarker(str(lifecycle.reply_id))
        try:
            slot = await wait_for_slot(
                cancel,
                sessionmaker=self.sessionmaker,
                tenant_id=tenant_id,
                default_cap=self.web.max_concurrent_turns_per_tenant,
            )
            if queued is not None and slot != "started":
                raise AdmissionDenied(reason=slot) if slot in _SPEND_SLOTS else TurnNotStarted(slot)
            if slot == "cancelled":
                await lifecycle.finish("stopped")
            elif slot in _SPEND_SLOTS:
                await lifecycle.finish("done", card=refusal_for(AdmissionDenied(reason=slot)))
            elif slot != "started":
                record_refusal(
                    self.sessionmaker,
                    tenant_id=tenant_id,
                    platform="web",
                    channel_id=place,
                    thread_id=key,
                )
                await lifecycle.finish("done", card=busy())
            else:
                await self._bind_and_run(
                    principal,
                    thread,
                    message,
                    admission,
                    lifecycle,
                    cancel,
                    marker,
                    selected_node,
                    wake,
                    queued,
                )
        finally:
            try:
                async with self.sessionmaker.begin() as session:
                    await retire_turn_card_intent(session, id=intent.id, expected_message_id=None)
            finally:
                await release_turn_marker(
                    self.sessionmaker,
                    deps.running_turns,
                    marker,
                    turn_finished=lifecycle.turn_finished,
                )

    async def _as_now(
        self, session: AsyncSession, person: WebPersonRow
    ) -> tuple[WebPersonRow, WebPrincipal] | None:
        """The person with the role and groups they have now, which admission's waits can
        outlive; None once they are suspended or gone from the workspace."""
        found = await person_still_here(session, tenant_id=person.tenant_id, person_id=person.id)
        return None if found is None else (found, await principal_now(session, found))

    async def _may_use(self, person: WebPersonRow, agent_id: str) -> bool:
        """Whether the agent is open to the person on the web, read after admission."""
        async with self.sessionmaker() as session:
            now = await self._as_now(session, person)
            if now is None:
                return False
            person, principal = now
            allows = await web_access(
                session,
                person=person,
                admin=principal.role is Role.ADMIN,
                groups=principal.groups,
            )
        return allows(agent_id)

    async def _tried(
        self, person: WebPersonRow, principal: WebPrincipal, thread: WebThreadRow
    ) -> tuple[str | None, str | None, bool]:
        """The agent of a message admission refused: its ID, its name if admission read it and
        the person may know it, and whether it is closed to them. Another may answer by now."""
        observed = current_outcome.get()
        tried = read = None if observed is None else observed.agent_id
        async with self.sessionmaker() as session:
            now = await self._as_now(session, person)
        agent = None
        try:
            if tried is None:  # refused before an agent was read, as a pin is
                tried = await answering_id(
                    self.deps, self.agents, person=person, principal=principal, thread=thread
                )
            if tried is not None and now is not None:
                agent = await open_agent(
                    self.deps, self.agents, tried, person=now[0], principal=now[1]
                )
        except anthropic.APIError as err:
            log.info("web.refusal.agent_unknown", causes=backend_refusal_causes(err))
            return tried, None, False  # the provider is away; the refusal says "This agent"
        name = None if agent is None or read is None else agent.name
        return tried, name, agent is None

    def _check_responder(
        self, wake: TaskContinuationRow | ContinuationRequest, admission: Admission
    ) -> None:
        """Refuse a wake that another agent than its own would run."""
        current = admission.agent.name
        check_wake_responder(
            reason=wake.reason,
            target_ma_agent_id=wake.target_ma_agent_id,
            target_name=_target_name(wake, current),
            admitted_ma_agent_id=str(admission.agent.id),
            admitted_name=current,
        )

    async def _bind_and_run(
        self,
        principal: WebPrincipal,
        thread: WebThreadRow,
        message: WebMessageRow,
        admission: Admission,
        lifecycle: WebTurnLifecycle,
        cancel: asyncio.Event,
        marker: TurnMarker,
        selected_node: str | None,
        wake: ContinuationReason | None,
        queued: TaskContinuationRow | None,
    ) -> None:
        deps, key, tenant_id = self.deps, thread_key(thread.id), thread.tenant_id
        place = place_of(thread.person_id)
        deadline = turn_deadline(now=datetime.now(UTC), ceiling_s=admission.turn_ceiling_s)
        try:
            prepared = await bind_session(
                deps,
                admission,
                tenant_id=tenant_id,
                platform="web",
                external_user_id=principal.external_id,
                thread_id=key,
                session_account_id=admission.account_id,
                reuse_existing=True,
                deadline=deadline,
            )
        except _BIND_REFUSALS as error:
            if queued is not None:
                raise
            await lifecycle.finish(
                "done",
                card=refusal_for(
                    error,
                    agent=admission.agent.name,
                    agent_id=str(admission.agent.id),
                    admin=principal.role is Role.ADMIN,
                ),
            )
            return
        if prepared.mapping_id is not None:
            await write_turn_marker(
                self.sessionmaker,
                marker,
                prepared.mapping_id,
                channel_id=key,
                now=datetime.now(UTC),
                deadline=deadline,
            )
        prefix, images = await attachment_prompt(
            self.sessionmaker,
            tenant_id=tenant_id,
            person_id=thread.person_id,
            files=message.blocks.attachments,
            link=self._link_for(tenant_id),
        )
        config = admission.config
        # A page's text or a wake's cue settles none of the person's pending previews or
        # grants, briefs none of the agent's MCP servers and is not kept as their question.
        own_words = None if message.blocks.from_page or wake else message.content
        async with turn_origin(
            self.sessionmaker,
            tenant_id=tenant_id,
            account_id=admission.account_id,
            platform="web",
            parent_channel_id=place,
            thread_id=key,
            responder_ma_agent_id=str(admission.agent.id),
            responder_name=config.agent_name or admission.agent.name,
            role=principal.role,
            configuration_target_ma_agent_id=config.configuration_target_ma_agent_id,
            configuration_target_name=config.configuration_target_name,
            is_setup=config.thread_binding_kind == "setup",
            sender_foreign=admission.hold is not None and admission.hold.client,
            shared_channel=admission.shared_channel,
            attended=_attended(wake, queued) is not False,
            message_text=own_words,
            platform_channel_id=key,
            platform_message_id=str(message.id),
        ) as origin:
            continued = prepared.continuity.state == "continued"
            controls = render_turn_origin(
                origin,
                **backend_facts(admission),
                effective_is_admin=admission.is_admin,
                session_state=None if continued else prepared.continuity.session_state(),
                page=await self._page_of(thread),
                workflow=await self._workflow_context(
                    thread, admission.account_id, principal.role is Role.ADMIN, selected_node
                ),
            )

            async def reseed() -> str:
                # A new session has seen nothing: replay this chat before the message.
                async with self.sessionmaker() as session:
                    earlier = await chat_store.list_messages(session, thread_id=thread.id)
                now = admission.agent.name
                previous = [
                    TranscriptTurn("user", said(m))
                    if m.role == "user"
                    else TranscriptTurn(
                        "agent",
                        said(m),
                        name=None if m.blocks.agent_name == now else m.blocks.agent_name,
                    )
                    for m in earlier
                    # Refused before an agent took it: it may have been written to another one.
                    if m.seq < message.seq and m.content and not m.blocks.unread
                ]
                if not previous:
                    return f"{controls}\n\n{prefix}{said(message)}"
                history = render_previous_session(
                    bounded_turns(previous, admission.dm_history),
                    from_agent_name=admission.agent.name,
                )
                return f"{controls}\n{history}\n\n{prefix}{said(message)}"

            if message.blocks.unread:
                read = message.blocks.model_copy(update={"unread": False})
                async with self.sessionmaker.begin() as session:
                    await chat_store.update_blocks(session, message_id=message.id, blocks=read)
            outcome = await run_prepared_turn(
                deps,
                prepared,
                tenant_id=tenant_id,
                platform="web",
                thread_id=key,
                external_user_id=principal.external_id,
                user_message=(
                    f"{controls}\n\n{prefix}{said(message)}"
                    if prepared.reused or prepared.continuity.has_previous_session
                    else await reseed()
                ),
                request_text=None if queued is not None else own_words,
                # A watch's turn reads and reports, unattended (`watch_turn`).
                watch_row=queued if wake in WATCH_REASONS else None,
                continues=queued,
                attended=_attended(wake, queued),
                request_ref=str(message.id),
                lifecycle=lifecycle,
                cancel=cancel,
                reseed_user_message=reseed,
                recovery_lifecycle=lambda fresh: self._recover(thread.id, fresh, lifecycle),
                image_blocks=images or None,
                video_attachments=attachment_videos(
                    self.sessionmaker,
                    tenant_id=tenant_id,
                    person_id=thread.person_id,
                    files=message.blocks.attachments,
                ),
                workspace_files=attachment_files(
                    self.sessionmaker,
                    tenant_id=tenant_id,
                    person_id=thread.person_id,
                    files=message.blocks.attachments,
                ),
                render_interval_s=self.web.render_interval_s,
                deadline=deadline,
                confirm_write=self.cards.hook(
                    thread_id=thread.id, lifecycle=lambda: lifecycle, subject=principal.subject
                ),
                marker=marker,
            )
        if (observation := current_outcome.get()) is not None:
            lifecycle.cost_usd = observation.billed_cost(deps.markup)
            lifecycle.usage_refs = observation.usage_refs()
        if self._cancels.get(thread.id, cancel).is_set():
            await lifecycle.finish("stopped")
        elif outcome.state.error is not None:
            log.error(
                "web.turn.errored",
                thread_id=str(thread.id),
                kind=outcome.state.error.kind,
                exc_info=outcome.state.error,
            )
            finish_with_error(outcome.state.error)
            await lifecycle.finish("done", card=failed(outcome.state.error))
        else:
            used_tools = any(isinstance(b, ToolUseBlock) for b in outcome.state.content)
            if used_tools and outcome.outputs is not None:
                lifecycle.files = await self._outputs(
                    outcome.outputs, lifecycle, tenant_id, thread.person_id
                )
            async with self.sessionmaker() as session:
                published = await artifact_store.published_in(
                    session,
                    platform="web",
                    thread_id=key,
                    message_id=str(message.id),
                    public_url="",
                )
            lifecycle.artifacts = tuple(published)
            await lifecycle.finish("done")

    async def _page_of(self, thread: WebThreadRow) -> PageOrigin | None:
        """The page an ask thread was started from, so the agent knows who reads it."""
        if thread.artifact_id is None:
            return None
        async with self.sessionmaker() as session:
            artifact = await artifact_store.get(session, thread.artifact_id)
            if artifact is None:
                return None
            outside = await artifact_store.visible_outside_workspace(session, artifact)
        url = page_url(self.web.pages_url, artifact.public_id, artifact.slug)
        return PageOrigin(
            slug=artifact.slug, title=artifact.title, url=url, visible_outside_workspace=outside
        )

    async def _workflow_context(
        self, thread: WebThreadRow, account_id: uuid.UUID, admin: bool, selected_node: str | None
    ) -> WorkflowContext | None:
        """The workflow a subject thread is about, as its person may see it now."""
        subject = thread.subject or {}
        if subject.get("kind") != "workflow":
            return None
        try:
            workflow_id = uuid.UUID(str(subject.get("id")))
        except ValueError:
            return None
        if self.deps.settings is None:
            return None
        env = Env(
            sm=self.sessionmaker,
            settings=self.deps.settings,
            who=Who(thread.tenant_id, account_id, admin=admin),
            now=datetime.now(UTC),
            agents=tenant_agents(self.deps.anthropic, thread.tenant_id, self.deps.sessionmaker),
            skills=tenant_skills(self.deps.anthropic, thread.tenant_id),
            environments=tenant_environments(
                self.deps.anthropic, thread.tenant_id, self.deps.sessionmaker
            ),
        )
        return await service.context(env, workflow_id, selected_node)

    def _link_for(self, tenant_id: uuid.UUID) -> Callable[[str], str] | None:
        fernet = self.deps.fernet
        if fernet is None:
            return None
        base = str(self.web.public_url).rstrip("/")

        def link(handle: str) -> str:
            sealed = seal_attachment(fernet, tenant_id=tenant_id, handle=handle)
            return f"{base}/api/chat/attachments/{sealed}"

        return link

    async def _outputs(
        self,
        outputs: OutputRuntime,
        lifecycle: WebTurnLifecycle,
        tenant_id: uuid.UUID,
        person_id: uuid.UUID,
    ) -> tuple[WebOutputFile, ...]:
        """The files the turn left in its session's outputs, kept for its reply."""
        kept: list[WebOutputFile] = []

        async def post(file: DeliverableFile) -> None:
            kept.append(
                await keep_output(
                    self.sessionmaker,
                    tenant_id=tenant_id,
                    person_id=person_id,
                    file=file,
                    now=datetime.now(UTC),
                )
            )

        async def skip(file: SkippedFile) -> None:
            event = "web.output.too_large" if file.reason == "oversize" else "web.output.skipped"
            log.info(event, size=file.size_bytes, reason=file.reason)
            await lifecycle.notice(
                render_skip_notice(file, max_bytes=file_uploads.MAX_UPLOAD_BYTES)
            )

        try:
            await sweep_outputs(
                outputs,
                post=post,
                on_skip=skip,
                noticed=self._noticed,
                max_bytes=file_uploads.MAX_UPLOAD_BYTES,
                tenant_id=tenant_id,
                platform="web",
                sessions=self.sessionmaker,
            )
        except (anthropic.APIError, MuxError, OutputPostingUnavailable) as err:
            # Files missed now stay listed; the session's next tool turn sweeps them.
            # A MuxError is also a listing that another listing of the session ended.
            log.warning(
                "web.output.sweep_failed",
                err_type=type(err).__name__,
                causes=backend_refusal_causes(err),
            )
        return tuple(kept)

    def _recover(
        self, thread_id: uuid.UUID, fresh: asyncio.Event, lifecycle: WebTurnLifecycle
    ) -> WebTurnLifecycle:
        """A replaced session keeps rendering into the same reply; Stop follows it."""
        self._cancels[thread_id] = fresh
        return lifecycle
