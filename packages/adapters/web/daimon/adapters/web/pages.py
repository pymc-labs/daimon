"""`/a/<public_id>/<slug>`: artifact pages, their sandboxed content and their API.

The shell is a small page on this origin that holds the sign-in and frames the page's
content in a sandbox with an opaque origin, on a ticket. Page code reaches Daimon only
through the shell's postMessage bridge, which calls `_api`; every call re-admits the
viewer and re-checks the page's capabilities. Not-found, expired and no-access answer
alike: a sign-in page to someone signed out, a not-found page to anyone else.
"""

from __future__ import annotations

import hmac
import html
import json
import secrets
import time
import uuid
from collections import deque
from datetime import timedelta
from importlib.resources import files
from string import Template
from typing import Final, Literal
from urllib.parse import quote

import structlog
from daimon.adapters.web.chat import chattable_agents, open_thread, post_message
from daimon.adapters.web.cookies import session_token
from daimon.adapters.web.runtime import WebRuntime
from daimon.adapters.web.security import SITE_SIGN_IN, content_host_of, netloc_of, site_origin
from daimon.adapters.web.viewer import PageVisitor, page_on, person_viewer, resolve_viewer
from daimon.core.artifact_pages.access import (
    Role,
    Viewer,
    admit,
    can_edit,
    is_link,
    reader_of,
    sender_of,
    shown_as,
)
from daimon.core.artifact_pages.content import SANDBOX, content_policy, inject_runtime, shell_policy
from daimon.core.artifact_pages.documents import (
    NOTES_COLLECTION,
    DocumentWrite,
    ListQuery,
    build_list_query,
    check_doc_id,
    check_list_size,
    check_page_collection,
    may_read,
    rule_of,
)
from daimon.core.artifact_pages.events import build_event, check_event_name, event_matches
from daimon.core.artifact_pages.model import ArtifactError, ErrorCode, page_url
from daimon.core.artifact_pages.tickets import Ticket, link_digest, open_ticket, seal
from daimon.core.config import ArtifactPagesSettings, origin_of
from daimon.core.continuity.page_events import sign_page_event
from daimon.core.stores import artifact_consents as consents_store
from daimon.core.stores import artifact_pages as artifact_store
from daimon.core.stores import artifact_thumbnails as thumbnails_store
from daimon.core.stores import watches as watches_store
from daimon.core.stores import web_chat as chat_store
from daimon.core.stores.domain import ArtifactRow
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import (
    HTMLResponse,
    JSONResponse,
    PlainTextResponse,
    RedirectResponse,
    Response,
)
from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)

_ASSETS: Final = files("daimon.adapters.web") / "page_assets"
_SHELL: Final = Template((_ASSETS / "shell.html").read_text(encoding="utf-8"))
_NOTICE: Final = Template((_ASSETS / "notice.html").read_text(encoding="utf-8"))
_RUNTIME_JS: Final = (_ASSETS / "runtime.js").read_text(encoding="utf-8")
# As long as a tab stays open on a page that reloads its frame; each load re-admits.
CONTENT_TTL: Final = timedelta(hours=12)
SOURCE_TTL: Final = timedelta(minutes=15)
MAX_API_BODY: Final = 256 * 1024
LINK_HEADER: Final = "x-daimon-link"
MAX_THREAD: Final = 50
_STATUS: Final[dict[ErrorCode, int]] = {
    "invalid": 422,
    "unauthenticated": 401,
    "not_found": 404,
    "forbidden": 403,
    "too_large": 413,
    "rate_limited": 429,
    "not_allowed": 403,
    "unavailable": 503,
}
_CODE_OF: Final[dict[int, ErrorCode]] = {
    401: "unauthenticated",
    403: "forbidden",
    404: "not_found",
    409: "rate_limited",
    429: "rate_limited",
    503: "unavailable",
}
_HEADERS: Final = {
    "Cache-Control": "no-store",
    "Referrer-Policy": "no-referrer",
    "X-Frame-Options": "SAMEORIGIN",
}
_WRITES: Final = frozenset({"db.set", "db.add", "db.delete"})
_NO_PAGE = "There is no page here, or you can't open it."
_NO_LINK = "This link doesn't work"
_ASK_FIRST = "Allow this page to ask first."
_OUTDATED = "Open the current version of this page before allowing it to ask."
_SIGN_IN = "Sign in to use this page."


class _Params(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class _Doc(_Params):
    path: str = Field(max_length=200)


class _List(_Params):
    collection: str = Field(max_length=64)
    orderBy: str | None = None  # the page API's name
    direction: Literal["asc", "desc"] = "asc"
    limit: int | None = None


class _Set(_Doc):
    data: dict[str, JsonValue]
    write: Literal["set", "merge", "update"] = "set"


class _Add(_Params):
    collection: str = Field(max_length=64)
    data: dict[str, JsonValue]


class _Notify(_Params):
    event: str = Field(max_length=64)
    data: JsonValue = None


class _Loaded(_Params):
    """`version` is the one on the viewer's screen. A page opened before it was sent names
    none, and only one that was never published again is sure to be the first."""

    version: int = 1


class _Ask(_Loaded):
    text: str = Field(min_length=1, max_length=100_000)


class _Consent(_Loaded):
    """`agent_id` is the agent the viewer's sheet named; None from an older page."""

    agent_id: str | None = Field(default=None, max_length=200)


type _PageCall = (
    tuple[Literal["db.get", "db.delete"], str, str]
    | tuple[Literal["db.list"], ListQuery]
    | tuple[Literal["db.set", "db.add"], str, str, DocumentWrite]
    | tuple[Literal["notify"], _Notify]
    | tuple[Literal["db.revision", "thread"]]
)


class RateLimiter:
    """A sliding one-minute window per key, in this one web process."""

    def __init__(self) -> None:
        self._hits: dict[str, deque[float]] = {}

    def allow(self, key: str, *, limit: int, now: float) -> bool:
        if len(self._hits) > 10_000:
            self._hits = {k: v for k, v in self._hits.items() if v and v[-1] > now - 60}
        hits = self._hits.setdefault(key, deque())
        while hits and hits[0] <= now - 60:
            hits.popleft()
        if len(hits) >= limit:
            return False
        hits.append(now)
        return True


def notice(
    title: str,
    text: str,
    status: int,
    *,
    next: str | None = None,
    switch: bool = False,
    app: str | None = None,
) -> HTMLResponse:
    """A card in the sign-in page's look. With `next`, it signs the reader in to land on
    `next` and the address bar's #section: at once, or after `switch` signs them out. On
    the page site (`app`: the page's address on the public URL) nothing moves by itself:
    the card offers Google sign-in, and to members, who sign in with chat, the app."""
    nonce = secrets.token_urlsafe(16)
    action = ""
    if app is not None and next is not None:
        start = html.escape(f"{SITE_SIGN_IN}?next={quote(next, safe='')}")
        label = "Use another account" if switch else "Sign in with Google"
        action = (
            f'<a class="action" href="{start}">{label}</a>'
            f'<a class="action" href="{html.escape(app)}">Open in the Daimon app</a>'
        )
        next = None
    elif switch:
        action = '<button class="action" id="switch" type="button">Use another account</button>'
    elif next is not None:
        href = html.escape(f"/signin?next={quote(next, safe='')}")
        action = f'<a class="action" href="{href}">Sign in</a>'
    body = _NOTICE.substitute(
        title=html.escape(title),
        text=html.escape(text),
        nonce=nonce,
        action=action,
        next=json.dumps(next).replace("<", "\\u003c"),
    )
    return HTMLResponse(
        body,
        status_code=status,
        headers={
            **_HEADERS,
            "Content-Security-Policy": "; ".join(
                (
                    "default-src 'none'",
                    f"script-src 'nonce-{nonce}'",
                    f"style-src 'nonce-{nonce}'",
                    "img-src 'self'",
                    "connect-src 'self'",
                    "frame-ancestors 'self'",
                    "base-uri 'none'",
                    "form-action 'none'",
                )
            ),
        },
    )


def _error(error: ArtifactError, **extra: JsonValue) -> JSONResponse:
    return JSONResponse(
        {"error": {"code": error.code, "message": str(error), **extra}},
        status_code=_STATUS[error.code],
        headers=_HEADERS,
    )


def _outdated() -> JSONResponse:
    """The viewer's tab shows another version. The shell says so itself: page code may not."""
    return _error(ArtifactError("forbidden", _OUTDATED), outdated=True)


def _capabilities(artifact: ArtifactRow) -> list[str]:
    on = (("db", artifact.data != "off"), ("events", artifact.events), ("ask", artifact.ask))
    return [name for name, enabled in on if enabled]


def _check_capability(artifact: ArtifactRow, method: str) -> None:
    """What the page may do, the same for every viewer; runtime.js refuses the same."""
    if method == "notify":
        if not artifact.events:
            raise ArtifactError("forbidden", "This page sends no events.")
    elif method in ("ask", "thread"):
        if not artifact.ask:
            raise ArtifactError("forbidden", "This page cannot ask the agent.")
    elif artifact.data == "off":
        raise ArtifactError("forbidden", "This page has no data.")
    elif method in _WRITES and artifact.data != "write":
        raise ArtifactError("forbidden", "This page's data is read-only.")


def _page_doc(path: str) -> tuple[str, str]:
    collection, slash, doc_id = path.partition("/")
    if not slash:
        raise ArtifactError("invalid", "A document path is collection/id.")
    return check_page_collection(collection), check_doc_id(doc_id)


def _prepare(method: str, body: bytes, limits: ArtifactPagesSettings) -> _PageCall:
    """Parse and validate the arguments that require no page or viewer."""
    match method:
        case "db.get" | "db.delete":
            collection, doc_id = _page_doc(_Doc.model_validate_json(body).path)
            return method, collection, doc_id
        case "db.list":
            listing = _List.model_validate_json(body)
            return method, build_list_query(
                check_page_collection(listing.collection),
                order_by=listing.orderBy,
                descending=listing.direction == "desc",
                limit=listing.limit,
                limits=limits,
            )
        case "db.set":
            doc = _Set.model_validate_json(body)
            collection, doc_id = _page_doc(doc.path)
            return method, collection, doc_id, DocumentWrite(mode=doc.write, data=doc.data)
        case "db.add":
            new = _Add.model_validate_json(body)
            return (
                method,
                check_page_collection(new.collection),
                secrets.token_hex(10),
                DocumentWrite(data=new.data),
            )
        case "notify":
            event = _Notify.model_validate_json(body)
            check_event_name(event.event)
            return method, event
        case "db.revision" | "thread":
            return (method,)
        case _:
            raise ArtifactError("not_found", f"No method {method}.")


async def _read_capped(request: Request) -> bytes:
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > MAX_API_BODY:
            raise ArtifactError("too_large", "The call is too large.")
    return bytes(body) or b"{}"


def pages_router(runtime: WebRuntime) -> APIRouter:
    router = APIRouter()
    origin = origin_of(str(runtime.web.public_url))
    site = site_origin(runtime.web)
    content_host = content_host_of(runtime.web)
    asset_hosts = runtime.web.artifact_asset_hosts
    limiter = RateLimiter()
    limits = runtime.settings.artifact_pages
    # Links to these open without asking: they are this deployment's own.
    own_hosts = [netloc_of(o) for o in (origin, site) if o is not None]

    async def opennotice(
        db: AsyncSession,
        request: Request,
        public_id: str,
        link: str | None,
        *,
        for_update: bool = False,
    ) -> tuple[ArtifactRow | None, PageVisitor, Role]:
        """The page, its viewer and their role: `none` when the page is missing, expired,
        switched off or not theirs."""
        artifact = await artifact_store.get_by_public_id(db, public_id, for_update=for_update)
        visitor = await resolve_viewer(runtime, db, request, artifact, link=link)
        if artifact is None or not await page_on(runtime, db, artifact):
            return artifact, visitor, "none"
        return artifact, visitor, admit(artifact, visitor.viewer, runtime.now())

    async def admitted(
        db: AsyncSession, request: Request, public_id: str, *, for_update: bool = False
    ) -> tuple[ArtifactRow, PageVisitor]:
        """For `_api`: the page and viewer, else the refusal everyone not let in gets."""
        artifact, visitor, role = await opennotice(
            db, request, public_id, request.headers.get(LINK_HEADER), for_update=for_update
        )
        if artifact is None or role == "none":
            if not visitor.signed_in:
                raise ArtifactError("unauthenticated", _SIGN_IN)
            raise ArtifactError("not_found", _NO_PAGE)
        return artifact, visitor

    def on_site(request: Request) -> bool:
        """Whether the request came to the page site (`PageHostsMiddleware` routes it)."""
        return site is not None and request.headers.get("host", "").lower() == netloc_of(site)

    def throttle(
        request: Request, artifact: ArtifactRow, visitor: PageVisitor, *, ask: bool
    ) -> None:
        """Per account; an anonymous viewer per page and address."""
        account = visitor.viewer.account_id
        client = request.client.host if request.client else ""
        key = str(account) if account else f"{artifact.public_id}:{client}"
        now = time.monotonic()
        allowed = limiter.allow(key, limit=limits.requests_per_minute, now=now) and (
            not ask or limiter.allow(f"ask:{key}", limit=limits.asks_per_minute, now=now)
        )
        if not allowed:
            raise ArtifactError("rate_limited", "Too many calls; slow down.")

    @router.get("/a/{public_id}/_content", response_model=None)
    async def content(public_id: str, t: str = "") -> Response:  # pyright: ignore[reportUnusedFunction]
        """On the shell's ticket, never the cookie: the frame's origin is opaque."""
        now = runtime.now()
        ticket = open_ticket(runtime.fernet, t, purpose="content", ttl=CONTENT_TTL, now=now)
        async with runtime.pages_db() as db:
            artifact = await artifact_store.get_by_public_id(db, public_id)
            if ticket is None or artifact is None or ticket.artifact_id != artifact.id:
                return notice("Page not found", _NO_PAGE, 404)
            # The link as it is now: replacing it retires the tickets minted on the old one.
            current = artifact.link_secret
            link = (
                current
                if current is not None
                and ticket.link_digest is not None
                and hmac.compare_digest(link_digest(current), ticket.link_digest)
                else None
            )
            visitor = await person_viewer(
                db,
                limits,
                artifact,
                ticket.person_id,
                link=link,
                google=ticket.org,
                google_sub=ticket.google_sub,
            )
            viewer = visitor.viewer
            version = await artifact_store.get_version(db, artifact.id, ticket.version)
            role = admit(artifact, viewer, now)
            # An older version only for those who manage the page, as the shell mints it.
            old = ticket.version != artifact.current_version and not can_edit(role)
            if version is None or role == "none" or old or not await page_on(runtime, db, artifact):
                return notice("Page not found", _NO_PAGE, 404)
        shell_origin = site if ticket.site and site is not None else origin
        capabilities = _capabilities(artifact)
        shown = artifact.access != "public" and capabilities and viewer.account_id is not None
        boot: dict[str, JsonValue] = {
            "artifact": {
                "id": artifact.public_id,
                "slug": artifact.slug,
                "title": artifact.title,
                "version": version.version,
                "data": artifact.data,
                "events": artifact.events,
                "ask": artifact.ask,
            },
            "capabilities": list(capabilities),
            "viewer": {"name": viewer.name, "email": visitor.email, "kind": sender_of(viewer)}
            if shown
            else None,
            "shellOrigin": shell_origin,
        }
        policy = content_policy(
            ancestor=shell_origin, asset_hosts=asset_hosts, content_host=content_host is not None
        )
        return HTMLResponse(
            inject_runtime(version.html, _RUNTIME_JS, boot),
            headers={
                "Cache-Control": "no-store",
                # A player sees the content host, never the ticket in the frame's address.
                "Referrer-Policy": "no-referrer" if content_host is None else "strict-origin",
                "X-DNS-Prefetch-Control": "off",
                "Content-Security-Policy": policy,
            },
        )

    @router.get("/a/{public_id}/_source", response_model=None)
    async def source(public_id: str, t: str = "") -> Response:  # pyright: ignore[reportUnusedFunction]
        """A version's HTML as text, behind the short-lived link the source tool gives."""
        now = runtime.now()
        ticket = open_ticket(runtime.fernet, t, purpose="source", ttl=SOURCE_TTL, now=now)
        async with runtime.pages_db() as db:
            artifact = await artifact_store.get_by_public_id(db, public_id)
            version = (
                None
                if ticket is None
                or artifact is None
                or ticket.artifact_id != artifact.id
                or not await page_on(runtime, db, artifact)
                else await artifact_store.get_version(db, artifact.id, ticket.version)
            )
        if version is None:
            return PlainTextResponse(
                "This link expired; ask for the source again.", 404, headers=_HEADERS
            )
        return PlainTextResponse(
            version.html,
            headers={**_HEADERS, "Content-Security-Policy": "default-src 'none'; sandbox"},
        )

    @router.post("/a/{public_id}/_api/ask", response_model=None)
    async def ask(public_id: str, request: Request) -> Response:  # pyright: ignore[reportUnusedFunction]
        """A turn as the viewer in their own thread for this page, streamed as chat is."""
        try:
            params = _Ask.model_validate_json(await _read_capped(request))
            async with runtime.pages_db() as db:
                artifact, visitor = await admitted(db, request, public_id)
                caller = visitor.caller
                consented = caller is not None and await consents_store.has_consent(
                    db, artifact, caller.person.id
                )
            _check_capability(artifact, "ask")
            if caller is None or "chat.use" not in caller.capabilities:
                raise ArtifactError("forbidden", "You can't chat here. Ask an admin.")
            throttle(request, artifact, visitor, ask=True)
            agents = await chattable_agents(runtime, caller, only=artifact.agent_id)
            if not agents:
                raise ArtifactError("forbidden", "This page's agent isn't available to you.")
            if not consented:
                if params.version != artifact.current_version:
                    return _outdated()
                # The viewer allows each version once, in the shell, outside the page's
                # reach; the shell shows them this agent's name.
                return _error(
                    ArtifactError("forbidden", _ASK_FIRST),
                    consent=agents[0].name,
                    agent_id=agents[0].id,
                )
            async with runtime.pages_db.begin() as db:
                thread = await chat_store.get_ask_thread(
                    db, person_id=caller.person.id, artifact_id=artifact.id
                )
                if thread is not None and thread.agent_id != artifact.agent_id:
                    # The page moved to another agent: the old chat keeps its own.
                    await chat_store.unlink_ask_thread(db, thread_id=thread.id)
                    thread = None
                if thread is None:
                    thread = await open_thread(
                        db, caller, agents[0], title=artifact.title, artifact_id=artifact.id
                    )
            return await post_message(
                runtime,
                caller,
                thread,
                message_id=uuid.uuid4(),
                content=params.text,
                from_page=True,
            )
        except ArtifactError as exc:
            return _error(exc)
        except ValidationError:
            return _error(ArtifactError("invalid", "Ask takes {text}."))
        except HTTPException as exc:
            return _error(ArtifactError(_CODE_OF.get(exc.status_code, "invalid"), str(exc.detail)))

    async def consent_viewer(
        db: AsyncSession, request: Request, public_id: str, *, for_update: bool = False
    ) -> tuple[ArtifactRow, uuid.UUID]:
        artifact, visitor = await admitted(db, request, public_id, for_update=for_update)
        _check_capability(artifact, "ask")
        if visitor.caller is None:
            raise ArtifactError("forbidden", "Sign in to ask the agent.")
        return artifact, visitor.caller.person.id

    @router.post("/a/{public_id}/_api/consent", response_model=None)
    async def consent(public_id: str, request: Request) -> Response:  # pyright: ignore[reportUnusedFunction]
        """The viewer's Allow on the shell's own sheet: page code has no way to call this."""
        try:
            if not session_token(request, runtime.web):
                raise ArtifactError("unauthenticated", _SIGN_IN)
            seen = _Consent.model_validate_json(await _read_capped(request))
            async with runtime.pages_db.begin() as db:
                await consent_viewer(db, request, public_id)
                artifact, person_id = await consent_viewer(db, request, public_id, for_update=True)
                if seen.version != artifact.current_version:
                    return _outdated()
                if seen.agent_id not in (None, artifact.agent_id):
                    # It moved under the sheet: the next ask opens one for its agent now.
                    raise ArtifactError("forbidden", _ASK_FIRST)
                await consents_store.record_consent(db, artifact, person_id)
            return JSONResponse({}, headers=_HEADERS)
        except ArtifactError as exc:
            return _error(exc)
        except ValidationError:
            return _error(ArtifactError("invalid", "Consent takes {agent_id, version}."))

    @router.post("/a/{public_id}/_api/{method}", response_model=None)
    async def api(public_id: str, method: str, request: Request) -> Response:  # pyright: ignore[reportUnusedFunction]
        try:
            if not (session_token(request, runtime.web) or request.headers.get(LINK_HEADER)):
                raise ArtifactError("unauthenticated", _SIGN_IN)
            operation = _prepare(method, await _read_capped(request), limits)
            async with runtime.pages_db.begin() as db:
                artifact, visitor = await admitted(db, request, public_id)
                throttle(request, artifact, visitor, ask=False)
                _check_capability(artifact, method)
                if method in _WRITES or method == "notify":
                    # The first read lets refused requests leave without a row lock.
                    # Admission and capability can change while a valid write waits.
                    artifact, visitor = await admitted(db, request, public_id, for_update=True)
                    _check_capability(artifact, method)
                return JSONResponse(await call(db, artifact, visitor, operation), headers=_HEADERS)
        except ArtifactError as exc:
            return _error(exc)
        except ValidationError as exc:
            first = exc.errors()[0]
            where = ".".join(str(p) for p in first["loc"])
            return _error(
                ArtifactError("invalid", f"Bad arguments to {method}: {where}: {first['msg']}")
            )

    async def call(
        db: AsyncSession, artifact: ArtifactRow, visitor: PageVisitor, operation: _PageCall
    ) -> dict[str, JsonValue]:
        viewer, now = visitor.viewer, runtime.now()
        role = admit(artifact, viewer, now)
        # Collection rules bind viewers, not managers; a public page's viewers are anonymous.
        bound = not can_edit(role)
        me = shown_as(artifact, viewer, role).account_id
        # Reads report the revision read with the page, before their data.
        revision = artifact.data_revision
        match operation:
            case ("db.get", collection, doc_id):
                doc = await artifact_store.get_doc(db, artifact.id, collection, doc_id)
                rule = rule_of(artifact.collection_rules, collection)
                if doc is not None and bound and not may_read(rule, doc.created_by_account_id, me):
                    doc = None
                return {
                    "id": doc_id,
                    "data": None if doc is None else doc.data,
                    "revision": revision,
                }
            case ("db.list", query):
                own = bound and rule_of(artifact.collection_rules, query.collection).read == "own"
                if own and me is None:
                    return {"docs": [], "revision": revision}
                if own:
                    query = query.model_copy(update={"created_by": me})
                docs = await artifact_store.list_docs(db, artifact.id, query, limits=limits)
                check_list_size(sum(d.size_bytes for d in docs), limits)
                return {
                    "docs": [{"id": d.doc_id, "data": d.data} for d in docs],
                    "revision": revision,
                }
            case ("db.set" | "db.add", collection, doc_id, write):
                _, revision = await artifact_store.write_doc(
                    db,
                    artifact,
                    collection,
                    doc_id,
                    write,
                    by=viewer.name,
                    account_id=viewer.account_id,
                    rule=rule_of(artifact.collection_rules, collection) if bound else None,
                    now=now,
                    limits=limits,
                )
                return {"id": doc_id, "revision": revision}
            case ("db.delete", collection, doc_id):
                rule = rule_of(artifact.collection_rules, collection) if bound else None
                return {
                    "revision": await artifact_store.delete_doc(
                        db, artifact, collection, doc_id, rule=rule, account_id=me
                    )
                }
            case ("db.revision",):
                return {"revision": revision}
            case ("notify", event):
                return {"id": await notify(db, artifact, visitor, event.event, event.data)}
            case ("thread",):
                return {"messages": await thread_of(db, artifact, visitor)}

    async def notify(
        db: AsyncSession, artifact: ArtifactRow, visitor: PageVisitor, name: str, data: JsonValue
    ) -> str:
        """Save the event, then hand it to each of the page's watches, signed with the
        key this process derives for it. A watch that refuses it is counted, not shown."""
        now = runtime.now()
        viewer = shown_as(artifact, visitor.viewer, admit(artifact, visitor.viewer, now))
        event = build_event(
            slug=artifact.slug,
            name=name,
            data=data,
            sender=sender_of(viewer),
            by=viewer.name,
            email=visitor.email if viewer.account_id and artifact.access != "public" else None,
            visible_outside_workspace=await artifact_store.visible_outside_workspace(db, artifact),
            event_id=uuid.uuid4(),
            now=now,
            max_bytes=limits.event_bytes,
        )
        await artifact_store.add_event(
            db, artifact, event, account_id=viewer.account_id, now=now, limits=limits
        )
        keys = tuple(k.get_secret_value() for k in runtime.settings.crypto.keys)
        delivered = 0
        for watch in await watches_store.page_watches(
            db, tenant_id=artifact.tenant_id, page_id=artifact.id
        ):
            if not event_matches(watch.source_state.get("where"), event.document):
                continue  # filtered out: no key, signature, queue slot or turn
            # The rule creating a watch applies: its owner must still be able to use the page.
            owner = watch.owner_account_id
            if await artifact_store.tool_role(db, artifact, owner, chat_admin=False) == "none":
                log.info("web.artifacts.event_refused", watch_id=str(watch.id), reason="owner")
                continue
            try:
                async with db.begin_nested():
                    key_id, key = await watches_store.ensure_page_key(db, watch, keys, now=now)
                    signed = sign_page_event(
                        key=key,
                        watch_id=watch.id,
                        page_id=artifact.id,
                        key_id=key_id,
                        body=event.body,
                        now=now,
                        event_id=event.id,
                    )
                    await watches_store.accept_page_event(db, signed, key=key)
                delivered += 1
            except (ValueError, DBAPIError) as exc:
                # A refused delivery (its caps, a changed watch) is logged; the event stays.
                reason = getattr(getattr(exc, "orig", None), "sqlstate", None) or str(exc)
                log.info("web.artifacts.event_refused", watch_id=str(watch.id), reason=reason)
        await artifact_store.mark_event_delivered(db, artifact.id, event.id, delivered=delivered)
        return str(event.id)

    async def thread_of(
        db: AsyncSession, artifact: ArtifactRow, visitor: PageVisitor
    ) -> list[JsonValue]:
        if visitor.caller is None:
            raise ArtifactError("forbidden", "Sign in to ask the agent.")
        thread = await chat_store.get_ask_thread(
            db, person_id=visitor.caller.person.id, artifact_id=artifact.id
        )
        if thread is None:
            return []
        messages = await chat_store.list_messages(db, thread_id=thread.id, limit=MAX_THREAD)
        return [
            {"role": m.role, "text": m.content, "at": m.created_at.isoformat()} for m in messages
        ]

    async def note_of(db: AsyncSession, artifact: ArtifactRow, viewer: Viewer) -> JsonValue:
        """The viewer's `_notes` document: under their account, or a locked page's reader's."""
        reader = None if artifact.lock is None else reader_of(artifact.lock, viewer)
        for account in (viewer.account_id, reader and reader.account_id):
            if account is not None:
                note = await artifact_store.get_doc(db, artifact.id, NOTES_COLLECTION, str(account))
                if note is not None:
                    return note.data
        return None

    def refused(
        public_id: str, slug: str | None, k: str | None, visitor: PageVisitor, *, here: bool
    ) -> Response:
        """Missing, expired and no access answer alike, so no page shows it exists: a link
        that does not work, else a sign-in, else who is signed in. `here`: on the site."""
        if k is not None:
            return notice(_NO_LINK, "Ask the owner for a new link.", 404)
        path = f"/a/{public_id}" + (f"/{slug}" if slug else "")
        app = origin + path if here else None
        if not visitor.signed_in:
            return notice("Sign in to open this page", "", 401, next=path, app=app)
        who = f"{visitor.email} can't" if visitor.email else "You can't"
        return notice("No access", f"{who} open this page.", 404, next=path, switch=True, app=app)

    @router.get("/a/{public_id}", response_model=None)
    @router.get("/a/{public_id}/{slug}", response_model=None)
    async def shell(  # pyright: ignore[reportUnusedFunction]
        public_id: str,
        request: Request,
        slug: str | None = None,
        k: str | None = None,
        v: int | None = None,
        download: str | None = None,
    ) -> Response:
        now = runtime.now()
        async with runtime.pages_db() as db:
            artifact, visitor, role = await opennotice(db, request, public_id, k)
            here = on_site(request)
            if artifact is None or role == "none":
                return refused(public_id, slug, k, visitor, here=here)
            if slug != artifact.slug:
                query = f"?{request.url.query}" if request.url.query else ""
                return RedirectResponse(
                    page_url("", public_id, artifact.slug) + query, 308, headers=_HEADERS
                )
            # An older version is for those who manage the page (its version history).
            number = v if v is not None and can_edit(role) else artifact.current_version
            version = await artifact_store.get_version(db, artifact.id, number)
            # A manager's preview captures a version's thumbnail once, and only of a page
            # that shows no data or thread: the picture is stored for everyone who can open it.
            # Never on a shared content host, whose storage holds every page's.
            capture = (
                version is not None
                and (content_host is None or content_host.per_page)
                and can_edit(role)
                and artifact.data == "off"
                and not artifact.ask
                and not await thumbnails_store.has_thumbnail(db, artifact.id, version.version)
            )
            notes = await note_of(db, artifact, visitor.viewer)
        if version is None:
            return notice("Page not found", "There is no such version.", 404)
        if download is not None:
            return Response(
                version.html,
                media_type="text/html; charset=utf-8",
                headers={
                    **_HEADERS,
                    "Content-Disposition": f'attachment; filename="{artifact.slug}.html"',
                    "Content-Security-Policy": "sandbox; default-src 'none'",
                },
            )
        link = k if is_link(artifact, k) else None
        ticket = Ticket(
            purpose="content",
            artifact_id=artifact.id,
            version=version.version,
            person_id=visitor.viewer.person_id,
            link_digest=None if link is None else link_digest(link),
            site=here,
            org=visitor.viewer.org,
            google_sub=visitor.viewer.google_sub,
        )
        shell_origin = site if here and site is not None else origin
        content_origin = shell_origin if content_host is None else content_host.origin(public_id)
        content_path = f"/a/{public_id}/_content"
        nonce = secrets.token_urlsafe(16)
        bridge = {
            "api": f"/a/{public_id}/_api/",
            "version": version.version,
            "link": link,
            "share": page_url(runtime.web.pages_url, public_id, artifact.slug, link),
            # postMessage's target: an opaque frame has no origin to name.
            "content": "*" if content_host is None else content_origin,
            "title": artifact.title,
            "thumbnail": f"/api/artifacts/{artifact.id}/versions/{version.version}/thumbnail"
            if capture
            else None,
            "hosts": own_hosts,
            "notes": notes,
        }
        body = _SHELL.substitute(
            title=html.escape(artifact.title),
            nonce=nonce,
            src=html.escape(
                f"{content_origin}{content_path}?t={seal(runtime.fernet, ticket, now=now)}"
            ),
            sandbox=SANDBOX if content_host is None else f"{SANDBOX} allow-same-origin",
            signin=html.escape(
                f"{SITE_SIGN_IN if here else '/signin'}"
                f"?next={quote(page_url('', public_id, artifact.slug), safe='')}"
            ),
            bridge=json.dumps(bridge).replace("<", "\\u003c"),
        )
        return HTMLResponse(
            body,
            headers={
                **_HEADERS,
                "Content-Security-Policy": shell_policy(nonce, content_origin + content_path),
                # Another page opened from this one cannot reach into its window.
                "Cross-Origin-Opener-Policy": "same-origin",
            },
        )

    return router
