"""WebDriver: the web chat's entry points, for the parity cases that run on the web app.

The app is built as the web adapter's own tests build it: `create_app(WebRuntime(...))` over
`httpx.ASGITransport`, each person signed in with a session cookie on a client of their own
(as each browser would be), and turns whose Managed Agents calls go to the test's
`MARouter`, which must serve the turn's agent (`build_turn_router`). The driver adds the
session create route to that router, so the product's own `create_session` runs.

One production name is patched for the driver's life: `run_prepared_turn` in the web
adapter's turns module, as every parity driver patches its turn. A confirmation prompt the
test chooses comes from the MCP process in production, never from the Managed Agents
stream, so no fake transport can raise it; replacing the patch needs `WebTurns` to take the
turn runner as a collaborator, a change to the web adapter. The scripted step hands the
prompt to the chat's confirmation hook, or raises a host call card as the MCP process's
notice does, through `WebTurns.on_notice`.

A web user id is the person's id as a UUID string: requester, presser and platform user are
all that id. A chat belongs to the person who started it, so anyone else who presses in it
is told it does not exist.

The browser draws a card's buttons from its fields (`web/src/modules/chat/Cards.tsx`), so a
web message has no `control_labels`; `native_flags` carries the card's fields as the server
sends them: `card_id`, `card_kind`, `card_state`, and `always_allowed` for an approval card.
What the server accepts is shown by pressing.

It offers what the web cases use; it is not a whole `PlatformDriver`.
"""

from __future__ import annotations

import itertools
import re
import tempfile
import uuid
from collections.abc import Mapping
from contextlib import AsyncExitStack
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import TracebackType
from typing import Literal, Self
from unittest.mock import patch

import httpx
from cryptography.fernet import Fernet
from daimon.adapters.web.app import create_app
from daimon.adapters.web.cards import CardChoice
from daimon.adapters.web.cookies import new_session_token, token_sha256
from daimon.adapters.web.runtime import WebRuntime
from daimon.adapters.web.turns import WebTurns
from daimon.core.config import McpSettings, Settings, WebSettings
from daimon.core.confirmation import ConfirmationHook, ConfirmationPrompt
from daimon.core.github_credentials import build_multifernet
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import (
    host_call_cards,
    web_identities,
    web_logins,
    web_people,
    web_roles,
    web_sessions,
)
from daimon.core.stores.domain import (
    WebApprovalCard,
    WebCard,
    WebCredentialCard,
    WebPersonRow,
    WebRefusalCard,
)
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.web_notices import WebControlNotice
from daimon.core.turn.deps import TurnDeps, build_turn_deps
from daimon.core.turn.lifecycle import TurnLifecycle
from daimon.core.turn.prepare import PreparedTurn
from daimon.core.turn.run import RunOutcome
from daimon.core.turn.state import TextBlock, TurnState
from daimon.testing.sim.vaults import Vaults
from daimon.testing.turn_router import AGENT_ID, ENV_ID
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from mux.testing.drivers.anthropic.ma_models import (
    DEFAULT_AGENT_NAME,
    DEFAULT_ENV_NAME,
    ma_session,
)
from pydantic import BaseModel, HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .protocol import CapturedMessage, NativeFlag, PressResult

_PUBLIC_URL = "https://web.example.com"
_COOKIE = "__Host-daimon_web"
_OWN_ORIGIN = {"X-Daimon-Web": "1", "Origin": _PUBLIC_URL}
_TURN_DEFAULT = DeploymentDefault(agent_name=DEFAULT_AGENT_NAME, environment_name=DEFAULT_ENV_NAME)
#: What the scripted agent says before it asks; after the answer it says the answer.
_ASKING = "Let me check with you first."
#: What it says once it has raised a host call card.
_WAITING = "Waiting for your answer."
#: What it says in the turn a press wakes, once the approved call has run.
_RAN = "It has run."
#: Upper bound for running turns to end when the driver closes; open cards are denied first.
_DRAIN_S = 10.0

HostCallAction = Literal["approve", "deny"]


@dataclass(frozen=True)
class _Ask:
    """Hand `prompt` to the chat's confirmation hook, then say what it answered."""

    prompt: ConfirmationPrompt


@dataclass(frozen=True)
class _RaiseCard:
    """Raise this host call card in the running reply, as the MCP process's notice does."""

    notice: WebControlNotice


type _Step = _Ask | _RaiseCard


class _ShownMessage(BaseModel):
    """One message of `GET /api/chat/sessions/{id}`, as the browser reads it."""

    id: str
    role: Literal["user", "assistant"]
    content: str
    streaming: bool = False
    card: WebCard | None = None


class _ShownChat(BaseModel):
    messages: list[_ShownMessage]


class _Started(BaseModel):
    id: str


class _Refusal(BaseModel):
    """A refused request's answer: a sentence, or the fields a form got wrong."""

    detail: str | list[object]


def _refusal_text(response: httpx.Response) -> str:
    detail = _Refusal.model_validate(response.json()).detail
    return detail if isinstance(detail, str) else response.text


def _answered(response: httpx.Response, changed: CapturedMessage | None) -> PressResult:
    """A press's result from the server's answer: a refusal's text below 500, the failure
    from 500 up."""
    status = response.status_code
    if status == 200:
        return PressResult(private_text=None, card_after=changed, status=status)
    if status < 500:
        return PressResult(private_text=_refusal_text(response), card_after=changed, status=status)
    return PressResult(private_text=None, card_after=changed, error=response.text, status=status)


@dataclass(frozen=True)
class _Chat:
    session_id: str
    owner_id: str


def _said(text: str) -> TurnState:
    return TurnState(content=[TextBlock(kind="text", text=text)])


def _card_lines(card: WebCard) -> tuple[str, ...]:
    match card:
        case WebApprovalCard():
            lines = (card.title, card.consequence, *card.details, card.footer)
        case WebCredentialCard():
            lines = (card.headline, card.fact)
        case WebRefusalCard():
            lines = (card.title, card.body, card.help)
    return tuple(line for line in lines if line)


def _flags(card: WebCard | None) -> Mapping[str, NativeFlag]:
    match card:
        case None:
            return {}
        case WebApprovalCard():
            return {
                "card_id": card.id,
                "card_kind": card.kind,
                "card_state": card.state,
                "always_allowed": card.always_allowed,
            }
        case _:
            return {"card_id": card.id, "card_kind": card.kind, "card_state": _state(card)}


def _state(card: WebCard) -> str:
    match card:
        case WebApprovalCard() | WebCredentialCard():
            return card.state
        case WebRefusalCard():
            return "shown"


class WebDriver:
    """Drives the web chat through its HTTP routes; open it with `async with`."""

    param_id = "web"

    def __init__(self) -> None:
        self._stack = AsyncExitStack()
        self._now: datetime | None = None
        self._sessionmaker: async_sessionmaker[AsyncSession] | None = None
        self._router: MARouter | None = None
        self._tenant_id: uuid.UUID | None = None
        self._turns: WebTurns | None = None
        self._app: httpx.ASGITransport | None = None
        self._people: dict[str, tuple[WebPersonRow, httpx.AsyncClient]] = {}
        self._steps: dict[str, _Step] = {}
        self._chats: dict[str, _Chat] = {}
        self._card_chats: dict[str, _Chat] = {}
        self._latest: dict[str, CapturedMessage] = {}
        self._captured: list[CapturedMessage] = []
        self._session_ids = itertools.count(1)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._turns is not None:
            await self._turns.drain(_DRAIN_S)
        await self._stack.aclose()

    # -- tool confirmation ----------------------------------------------------

    async def post_confirmation(
        self,
        prompt: ConfirmationPrompt,
        *,
        sessionmaker: async_sessionmaker[AsyncSession],
        router: MARouter,
        tenant_id: uuid.UUID,
        requester_id: str,
    ) -> str:
        """Start a chat as `requester_id` whose turn asks `prompt`; return the card's id.

        The turn keeps running while the card waits, which is what the card route needs:
        it answers 409 when no turn runs in the chat.
        """
        await self._open(sessionmaker, router, tenant_id)
        chat = await self._start_chat(requester_id)
        self._steps[chat.session_id] = _Ask(prompt)
        await self._send(chat, "Do it.")
        await self._capture()
        card_id = self._pending_card(chat)
        self._card_chats[card_id] = chat
        return card_id

    async def click_confirmation(
        self, handle: str, *, user_id: str, button: CardChoice
    ) -> PressResult:
        """Press `button` on the confirmation card `handle` as `user_id`.

        An answer the hook takes carries the same turn on; the press returns once it ends.
        """
        return await self._press(handle, user_id=user_id, answer=button)

    # -- host call cards -------------------------------------------------------

    async def post_host_call_card(
        self,
        *,
        sessionmaker: async_sessionmaker[AsyncSession],
        router: MARouter,
        tenant_id: uuid.UUID,
        requester_id: str,
        tool_name: str = "publish_report",
    ) -> str:
        """Record a gated call for `requester_id` and raise its card in their chat's reply.

        Returns the card id (`hcc:<record>`), which is also the record's message id.
        """
        await self._open(sessionmaker, router, tenant_id)
        chat = await self._start_chat(requester_id)
        person, _ = self._people[requester_id]
        thread_key = f"web:{chat.session_id}"
        async with sessionmaker.begin() as db:
            created = await host_call_cards.create_card(
                db,
                tenant_id=tenant_id,
                origin_id=uuid.uuid4(),
                requester_account_id=person.account_id,
                requester_platform_user_id=requester_id,
                platform="web",
                channel_id=f"web:{person.id}",
                thread_id=thread_key,
                executing_agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT_ID),
                executing_ma_agent_id=AGENT_ID,
                agent_name=DEFAULT_AGENT_NAME,
                tool_name=tool_name,
                args_digest=uuid.uuid4().hex,
                reference={"route": "daimon", "args": {}},
                expires_at=self._clock() + timedelta(minutes=10),
            )
            assert created is not None, "the call is recorded"
            card_id = f"hcc:{created.row.id}"
            await host_call_cards.mark_posted(db, card_id=created.row.id, message_id=card_id)
        notice = WebControlNotice(
            thread_id=thread_key, card_id=card_id, title=f"{DEFAULT_AGENT_NAME} wants to run it"
        )
        self._steps[chat.session_id] = _RaiseCard(notice)
        await self._send(chat, "Run it.")
        await self._capture()
        self._card_chats[card_id] = chat
        return card_id

    async def press_card(
        self, card_id: str, *, user_id: str, action: HostCallAction
    ) -> PressResult:
        """Press Approve or Deny on the host call card `card_id` as `user_id`."""
        return await self._press(card_id, user_id=user_id, answer=action)

    # -- support requests ------------------------------------------------------

    async def support_settle(
        self,
        request_id: uuid.UUID,
        *,
        sessionmaker: async_sessionmaker[AsyncSession],
        router: MARouter,
        tenant_id: uuid.UUID,
        user_id: str,
        is_admin: bool,
        charge: Decimal | None = None,
    ) -> PressResult:
        """Settle a support request from the admin page: charge `charge`, or accept its
        fixed price when None. `is_admin` is whether `user_id` holds the admin role."""
        body: dict[str, str] = {} if charge is None else {"charge": str(charge)}
        return await self._support(
            f"/api/support/requests/{request_id}/settle",
            body,
            sessionmaker=sessionmaker,
            router=router,
            tenant_id=tenant_id,
            user_id=user_id,
            is_admin=is_admin,
        )

    async def support_decline(
        self,
        request_id: uuid.UUID,
        *,
        sessionmaker: async_sessionmaker[AsyncSession],
        router: MARouter,
        tenant_id: uuid.UUID,
        user_id: str,
        is_admin: bool,
    ) -> PressResult:
        """Decline a support request from the admin page, releasing what it held."""
        return await self._support(
            f"/api/support/requests/{request_id}/decline",
            None,
            sessionmaker=sessionmaker,
            router=router,
            tenant_id=tenant_id,
            user_id=user_id,
            is_admin=is_admin,
        )

    # -- readers and the clock ---------------------------------------------------

    def captured_messages(self) -> list[CapturedMessage]:
        """Every reply posted in the driver's chats and every later change to one, in order.

        A reply is captured once it has stopped streaming; a change to it (its card
        answered) is captured again with `edit_of` set to its id.
        """
        return list(self._captured)

    def set_now(self, moment: datetime) -> None:
        """Pin the clock the web app reads (`WebRuntime.now`), as sign-in lifetimes do."""
        self._now = moment

    # -- the app -----------------------------------------------------------------

    def _clock(self) -> datetime:
        return self._now if self._now is not None else datetime.now(UTC)

    async def _open(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        router: MARouter,
        tenant_id: uuid.UUID,
    ) -> None:
        if self._turns is not None:
            assert (self._sessionmaker, self._router, self._tenant_id) == (
                sessionmaker,
                router,
                tenant_id,
            ), "one driver serves one database, router and workspace"
            return
        self._sessionmaker, self._router, self._tenant_id = sessionmaker, router, tenant_id
        settings = Settings(
            _env_file=None,  # pyright: ignore[reportCallIssue]
            database={"url": "postgresql+asyncpg://u:p@h/db"},  # pyright: ignore[reportArgumentType]
        )
        settings.defaults_root = Path(self._stack.enter_context(tempfile.TemporaryDirectory()))
        # An approved call runs only where Daimon's own server is set up.
        settings.mcp = McpSettings(
            public_url=HttpUrl("https://mcp.example.com/mcp"), jwt_secret=SecretStr("s" * 32)
        )
        for method, path, serve in Vaults().routes():
            router.add(method, path, serve)
        web = WebSettings(public_url=_PUBLIC_URL, render_interval_s=0.01)  # pyright: ignore[reportArgumentType]
        deps = build_turn_deps(
            settings,
            build_fake_anthropic(router.dispatch),
            sessionmaker,
            deployment_default=_TURN_DEFAULT,
            resolver_cache=new_resolver_cache(),
            billing_config=None,
        )
        self._turns = WebTurns(settings, web, deps)
        router.add("POST", r"/v1/sessions", self._new_session)
        self._stack.enter_context(
            patch("daimon.adapters.web.turns.run_prepared_turn", self._scripted_turn)
        )
        # Nothing the web app asks of an outside service is answered.
        outside = await self._stack.enter_async_context(
            httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(404)))
        )
        runtime = WebRuntime(
            settings=settings,
            web=web,
            sessionmaker=sessionmaker,
            http_client=outside,
            fernet=build_multifernet((Fernet.generate_key().decode(),)),
            turns=self._turns,
            now=self._clock,
        )
        self._app = httpx.ASGITransport(app=create_app(runtime))

    def _new_session(self, _request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        """Managed Agents' answer to a session create: a new session for the turn's agent."""
        made = ma_session(
            id=f"sesn_web_{next(self._session_ids)}", agent_id=AGENT_ID, environment_id=ENV_ID
        )
        return httpx.Response(200, json=made.model_dump(mode="json"))

    async def _scripted_turn(
        self,
        deps: TurnDeps,
        prepared: PreparedTurn,
        *,
        thread_id: str,
        lifecycle: TurnLifecycle,
        confirm_write: ConfirmationHook | None = None,
        **_rest: object,
    ) -> RunOutcome:
        """The model step of one turn: the step its chat was given."""
        match self._steps.pop(thread_id.removeprefix("web:"), None):
            case None:
                await self._run_approved(thread_id)
                said = _said(_RAN)
            case _Ask(prompt=prompt):
                assert confirm_write is not None, "a chat turn carries the confirmation hook"
                await lifecycle.on_render(_said(_ASKING))
                said = _said(f"{_ASKING} {await confirm_write(prompt)}")
            case _RaiseCard(notice=notice):
                assert self._turns is not None
                await self._turns.on_notice(notice)
                said = _said(_WAITING)
        await lifecycle.on_render(said)
        return RunOutcome(
            state=said,
            ma_session_id=prepared.ma_session_id,
            mapping_id=prepared.mapping_id,
            recovered=False,
        )

    async def _run_approved(self, thread_id: str) -> None:
        """Run the thread's approved call, as Daimon's own server does in the turn a press wakes."""
        assert self._sessionmaker is not None
        async with self._sessionmaker.begin() as db:
            waiting = await host_call_cards.list_unbegun(db, platform="web")
            [call] = [row for row in waiting if row.thread_id == thread_id]
            taken = await host_call_cards.consume(
                db,
                card_id=call.id,
                tool_name=call.tool_name,
                args_digest=call.args_digest,
                executing_agent_id=call.executing_agent_id,
                requester_account_id=call.requester_account_id,
                now=self._clock(),
            )
            assert taken is not None, "the approved call waits for its turn"
            await host_call_cards.finish(db, card_id=call.id, status="applied", outcome=_RAN)

    async def _client(self, user_id: str) -> httpx.AsyncClient:
        """`user_id` signed in on a client of their own, a member of the workspace."""
        assert self._app is not None
        found = self._people.get(user_id)
        if found is None:
            person = await self._sign_up(user_id)
            client = await self._stack.enter_async_context(
                httpx.AsyncClient(transport=self._app, base_url=_PUBLIC_URL, headers=_OWN_ORIGIN)
            )
            client.cookies.set(_COOKIE, await self._sign_in(person), domain="web.example.com")
            found = self._people[user_id] = (person, client)
        return found[1]

    async def _set_admin(self, user_id: str, is_admin: bool) -> None:
        """Grant or take away the workspace admin role, which the app reads per request."""
        assert self._sessionmaker is not None and self._tenant_id is not None
        person, _ = self._people[user_id]
        async with self._sessionmaker.begin() as db:
            if is_admin:
                await web_roles.set_workspace_role(
                    db,
                    tenant_id=self._tenant_id,
                    account_id=person.account_id,
                    role="admin",
                    granted_by_account_id=None,
                )
            else:
                await web_roles.delete_workspace_role(
                    db, tenant_id=self._tenant_id, account_id=person.account_id
                )

    async def _sign_up(self, user_id: str) -> WebPersonRow:
        assert self._sessionmaker is not None and self._tenant_id is not None
        async with self._sessionmaker.begin() as db:
            principal = await get_or_create_platform_principal(
                db, tenant_id=self._tenant_id, platform="web", external_id=user_id
            )
            return await web_people.upsert_member(
                db,
                tenant_id=self._tenant_id,
                account_id=principal.account_id,
                display_name=f"Person {user_id[:8]}",
                workspace_name="Acme",
                email=None,
                new_person_id=uuid.UUID(user_id),
            )

    async def _sign_in(self, person: WebPersonRow) -> str:
        """A live sign-in for `person` on a login that holds their account; its cookie."""
        assert self._sessionmaker is not None
        token = new_session_token()
        now = self._clock()
        async with self._sessionmaker.begin() as db:
            login = await web_logins.prove_account(
                db,
                provider="discord",
                subject=str(person.id),
                display_name=person.display_name,
                now=now,
            )
            await web_identities.link_identity(
                db,
                tenant_id=person.tenant_id,
                person_id=person.id,
                provider="discord",
                issuer="",
                subject=str(person.id),
                label=person.email or "",
                groups=(),
            )
            await web_sessions.create_session(
                db,
                token_sha256=token_sha256(token),
                provider="discord",
                issuer="",
                subject=str(person.id),
                people=[person],
                ttl=timedelta(days=1),
                now=now,
                login_id=login.login_id,
            )
        return token

    async def _start_chat(self, owner_id: str) -> _Chat:
        client = await self._client(owner_id)
        started = await client.post("/api/chat/sessions", json={"agent_id": AGENT_ID})
        assert started.status_code == 200, started.text
        chat = _Chat(session_id=_Started.model_validate(started.json()).id, owner_id=owner_id)
        self._chats[chat.session_id] = chat
        return chat

    async def _send(self, chat: _Chat, text: str) -> None:
        """Send `text` in `chat`; returns when its turn has ended or waits on a card."""
        client = await self._client(chat.owner_id)
        sent = await client.post(
            f"/api/chat/sessions/{chat.session_id}/messages",
            json={"id": str(uuid.uuid4()), "content": text},
        )
        assert sent.status_code == 200, sent.text
        await self._settled(chat, client, sent)

    async def _settled(
        self, chat: _Chat, client: httpx.AsyncClient, answered: httpx.Response
    ) -> None:
        """Return once the turn whose events `answered` carried has ended or waits on a card.

        A reply's events stop at its `done`, a moment before the turn lets go of the chat;
        the browser's own resume route, asked from that event, answers once it has.
        """
        if not answered.headers.get("content-type", "").startswith("text/event-stream"):
            return
        ids = [line[4:] for line in answered.text.splitlines() if line.startswith("id: ")]
        if ids:
            await client.get(
                f"/api/chat/sessions/{chat.session_id}/stream",
                headers={"Last-Event-ID": ids[-1]},
            )

    async def _press(self, card_id: str, *, user_id: str, answer: str) -> PressResult:
        chat = self._card_chats[card_id]
        before = self._card_message(card_id)
        client = await self._client(user_id)
        pressed = await client.post(
            f"/api/chat/sessions/{chat.session_id}/cards/{card_id}", json={"answer": answer}
        )
        await self._settled(chat, client, pressed)
        await self._capture()
        after = self._card_message(card_id)
        changed = None if after is None or (before and _same(before, after)) else after
        return _answered(pressed, changed)

    async def _support(
        self,
        path: str,
        body: Mapping[str, str] | None,
        *,
        sessionmaker: async_sessionmaker[AsyncSession],
        router: MARouter,
        tenant_id: uuid.UUID,
        user_id: str,
        is_admin: bool,
    ) -> PressResult:
        await self._open(sessionmaker, router, tenant_id)
        client = await self._client(user_id)
        await self._set_admin(user_id, is_admin)
        answered = await client.post(path, json=body)
        return _answered(answered, None)

    # -- what the chats show -------------------------------------------------------

    async def _capture(self) -> None:
        """Read every chat back as its owner and capture each settled reply that is new or
        changed. An owner whose sign-in has ended sees nothing, so nothing is captured."""
        for chat in self._chats.values():
            _, client = self._people[chat.owner_id]
            shown = await client.get(f"/api/chat/sessions/{chat.session_id}")
            if shown.status_code == 401:
                continue
            assert shown.status_code == 200, shown.text
            for message in _ShownChat.model_validate(shown.json()).messages:
                if message.role != "assistant" or message.streaming:
                    continue
                seen = self._latest.get(message.id)
                now = CapturedMessage(
                    kind="dm",
                    destination_id=chat.session_id,
                    recipient_id=chat.owner_id,
                    text="\n".join(
                        line
                        for line in (
                            message.content,
                            *(_card_lines(message.card) if message.card else ()),
                        )
                        if line
                    ),
                    native_flags=_flags(message.card),
                )
                if seen is not None:
                    if _same(seen, now):
                        continue
                    now = replace(now, edit_of=message.id)
                self._latest[message.id] = now
                self._captured.append(now)

    def _card_message(self, card_id: str) -> CapturedMessage | None:
        return next(
            (m for m in self._latest.values() if m.native_flags.get("card_id") == card_id), None
        )

    def _pending_card(self, chat: _Chat) -> str:
        pending = [
            m.native_flags["card_id"]
            for m in self._latest.values()
            if m.destination_id == chat.session_id and m.native_flags.get("card_state") == "pending"
        ]
        assert len(pending) == 1, f"one card waits in the chat: {pending}"
        return str(pending[0])


def _same(first: CapturedMessage, second: CapturedMessage) -> bool:
    """Whether a person would see no change between two captures of one message."""
    return (first.text, first.control_labels, dict(first.native_flags)) == (
        second.text,
        second.control_labels,
        dict(second.native_flags),
    )
