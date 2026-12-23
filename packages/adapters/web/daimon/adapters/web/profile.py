"""`/api/profile/*`: the signed-in person's own data, for every role.

Memory, connected accounts, sign-ins, coding keys and deleting everything. The checks live
in `daimon.core.profile`, `daimon.core.coding_keys` and `daimon.core.privacy`, the ones the
chat privacy panels use; each call reads the account from the session, so none can name
another person.
"""

from __future__ import annotations

import unicodedata
import uuid
from collections.abc import Callable, Coroutine
from datetime import UTC
from typing import Annotated, Any, Literal

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import jwt as pyjwt
from anthropic import AsyncAnthropic
from daimon.adapters.web.audit import audit
from daimon.adapters.web.caller import WebCaller, current_caller, ttl_of
from daimon.adapters.web.cookies import clear_cookie, session_cookie_name
from daimon.adapters.web.runtime import WebRuntime
from daimon.core import coding_keys, profile
from daimon.core.authz import Subject
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.errors import StoreError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.personal_keys import (
    PersonalKeyRefused,
    issue_personal_key,
    protect_personal_key_management,
)
from daimon.core.platform_words import words_for
from daimon.core.privacy import (
    PurgePreview,
    account_other_providers,
    collect_purge_preview,
    deletion_scope,
    held_lines,
)
from daimon.core.purge import (
    AccountPurgeFailed,
    AccountPurgeUncertain,
    ErasureRecordingFailed,
    StalePurgeConfirmation,
    WebConfirmation,
    purge_account,
)
from daimon.core.stores import identity as identity_store
from daimon.core.stores import mcp_tokens, platform_names, tenants, web_people, web_sessions
from daimon.core.stores.domain import CHAT_PLATFORMS, Platform
from daimon.core.web_roles_rules import chat_standings, has_left
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.routing import APIRoute
from pydantic import BaseModel, Field
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

Caller = Annotated[WebCaller, Depends(current_caller)]

GONE = "That isn't here any more."
UNAVAILABLE = "This isn't available right now."
DELETE_OFF = "Deleting your data is paused. Ask an admin."
NAME_MISMATCH = "Type your name exactly to confirm."
REMOVED_AGENT = "Removed agent"

_TARGET = "Profile"


class AgentRef(BaseModel):
    id: str
    name: str


class MemoryOut(BaseModel):
    agent: AgentRef
    files: list[str]


class ConnectionOut(BaseModel):
    kind: Literal["microsoft", "slack", "mcp"]
    label: str
    agent: AgentRef | None
    key: str


class SignInOut(BaseModel):
    id: str
    provider: str
    label: str


class ChatAccountOut(BaseModel):
    platform: str
    name: str | None


class KeyOut(BaseModel):
    id: str
    agent: AgentRef | None
    created_at: str
    expires_at: str | None
    bound: bool
    client: str | None


class PersonalKeyOut(BaseModel):
    id: str
    created_at: str
    expires_at: str


class IssuedPersonalKeyOut(PersonalKeyOut):
    token: str = Field(repr=False)


class ProfileOut(BaseModel):
    name: str
    memory: list[MemoryOut]
    connections: list[ConnectionOut]
    sign_ins: list[SignInOut]
    chat_accounts: list[ChatAccountOut]
    keys: list[KeyOut]


class ForgetOut(BaseModel):
    removed: int


class DisconnectBody(BaseModel):
    kind: Literal["microsoft", "slack", "mcp"]
    agent_id: str | None = None
    key: str | None = None


class DeletePreviewOut(BaseModel):
    enabled: bool
    scope: list[str]
    held: list[str]
    kept: list[str]
    account_id: uuid.UUID
    workspace_name: str
    place_label: str
    display_name: str


class DeleteBody(BaseModel):
    confirm: str
    account_id: uuid.UUID


class DeleteReceiptOut(BaseModel):
    ok: Literal[True]
    receiver_cleanup_queued: bool


def _place_name_key(name: str) -> str:
    """Compare place names without changing the displayed spelling."""
    visible = "".join(
        c
        for c in name
        if c.isspace()
        or (
            unicodedata.category(c) not in {"Cc", "Cf"}
            and c not in "\u034f\u180b\u180c\u180d\u180f"
            and not "\ufe00" <= c <= "\ufe0f"
            and not "\U000e0100" <= c <= "\U000e01ef"
        )
    )
    return " ".join(unicodedata.normalize("NFKC", visible).split()).casefold()


def _place_label(platform: Platform) -> str:
    if platform in CHAT_PLATFORMS:
        words = words_for(platform)
        return f"{words.label} {words.space}"
    return "web app"


def _kept(preview: PurgePreview) -> list[str]:
    """What stays after deleting, as counted phrases."""
    pairs = (
        (preview.retained_shared_conversations.count, "conversation shared with other people"),
        (preview.retained_shared_operations.count, "request in a shared conversation"),
        (preview.retained_accounting_records.count, "billing record"),
    )
    return [f"{n} {label if n == 1 else label + 's'}" for n, label in pairs if n > 0]


def _is_uuid(raw: str | None) -> bool:
    try:
        uuid.UUID(raw or "")
    except ValueError:
        return False
    return True


def _uuid(raw: str) -> uuid.UUID:
    try:
        return uuid.UUID(raw)
    except ValueError:
        raise HTTPException(status_code=404, detail=GONE) from None


async def _record_profile(
    db: AsyncSession,
    caller: WebCaller,
    action: str,
    *,
    runtime: WebRuntime,
) -> None:
    await audit(
        db,
        tenant_id=caller.person.tenant_id,
        actor_account_id=caller.person.account_id,
        action=action,
        target=_TARGET,
        at=runtime.now(),
    )


class PersonalKeyRoute(APIRoute):
    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handle = super().get_route_handler()

        async def route(request: Request) -> Response:
            try:
                return await handle(request)
            except PersonalKeyRefused as refusal:
                if refusal.reason == "link":
                    raise HTTPException(
                        status_code=403,
                        detail=(
                            "Daimon can’t match this key to your workspace account. "
                            "Sign in with your workspace account."
                        ),
                    ) from refusal
                status, detail = {
                    "session": (401, "Sign in to continue."),
                    "suspended": (403, "This account is suspended."),
                    "membership": (403, "You don’t have access to company data in this workspace."),
                    "unavailable": (
                        503,
                        "The company-data connection isn’t ready. Try again later.",
                    ),
                }[refusal.reason]
                raise HTTPException(status_code=status, detail=detail) from refusal
            except (
                SQLAlchemyError,
                StoreError,
                OSError,
                TimeoutError,
                asyncpg.PostgresError,
                asyncpg.InterfaceError,
                pyjwt.exceptions.PyJWTError,
            ):
                raise HTTPException(
                    status_code=503,
                    detail="Daimon can’t check your access right now. Try again later.",
                ) from None

        return route


async def _no_personal_key_options(request: Request) -> None:
    if request.scope["query_string"]:
        raise HTTPException(status_code=400, detail="This request doesn’t take any options.")
    async for chunk in request.stream():
        if chunk:
            raise HTTPException(status_code=400, detail="This request doesn’t take any options.")


def personal_keys_router(runtime: WebRuntime) -> APIRouter:
    router = APIRouter(prefix="/api/profile/personal-keys", route_class=PersonalKeyRoute)

    @router.get("")
    async def list_personal_keys(request: Request, caller: Caller) -> list[PersonalKeyOut]:  # pyright: ignore[reportUnusedFunction]
        await _no_personal_key_options(request)
        async with runtime.sessionmaker.begin() as db:
            await db.connection(
                execution_options={
                    "isolation_level": "READ COMMITTED",
                    "postgresql_readonly": False,
                }
            )
            await protect_personal_key_management(
                db,
                web_session=caller.session,
                person=caller.person,
                session_ttl=ttl_of(runtime),
            )
            rows = await mcp_tokens.list_account_personal_keys(
                db,
                tenant_id=caller.person.tenant_id,
                account_id=caller.person.account_id,
            )
        keys: list[PersonalKeyOut] = []
        for row in rows:
            assert row.expires_at is not None
            keys.append(
                PersonalKeyOut(
                    id=str(row.jti),
                    created_at=row.created_at.astimezone(UTC).isoformat(),
                    expires_at=row.expires_at.astimezone(UTC).isoformat(),
                )
            )
        return keys

    @router.post("", status_code=201)
    async def create_personal_key(request: Request, caller: Caller) -> IssuedPersonalKeyOut:  # pyright: ignore[reportUnusedFunction]
        await _no_personal_key_options(request)
        async with runtime.sessionmaker.begin() as db:
            await db.connection(
                execution_options={
                    "isolation_level": "READ COMMITTED",
                    "postgresql_readonly": False,
                }
            )
            issued = await issue_personal_key(
                db,
                settings=runtime.settings,
                web_session=caller.session,
                person=caller.person,
                session_ttl=ttl_of(runtime),
            )
            await _record_profile(db, caller, "Created a company-data key", runtime=runtime)
        return IssuedPersonalKeyOut(
            id=str(issued.facts.jti),
            created_at=issued.facts.created_at.isoformat(),
            expires_at=issued.facts.expires_at.isoformat(),
            token=issued.token,
        )

    @router.delete("/{key_id}")
    async def revoke_personal_key(key_id: str, request: Request, caller: Caller) -> dict[str, bool]:  # pyright: ignore[reportUnusedFunction]
        await _no_personal_key_options(request)
        async with runtime.sessionmaker.begin() as db:
            await db.connection(
                execution_options={
                    "isolation_level": "READ COMMITTED",
                    "postgresql_readonly": False,
                }
            )
            await protect_personal_key_management(
                db,
                web_session=caller.session,
                person=caller.person,
                session_ttl=ttl_of(runtime),
            )
            done = await mcp_tokens.revoke_account_personal_key(
                db,
                jti=_uuid(key_id),
                tenant_id=caller.person.tenant_id,
                account_id=caller.person.account_id,
            )
            if not done:
                raise HTTPException(status_code=404, detail=GONE)
            await _record_profile(db, caller, "Revoked a company-data key", runtime=runtime)
        return {"ok": True}

    return router


def profile_router(runtime: WebRuntime) -> APIRouter:
    router = APIRouter(prefix="/api/profile")

    def client() -> AsyncAnthropic:
        found = runtime.anthropic or (runtime.turns.deps.anthropic if runtime.turns else None)
        if found is None:
            raise HTTPException(status_code=503, detail=UNAVAILABLE)
        return found

    async def acting(db: AsyncSession, caller: WebCaller) -> Subject:
        return (await caller.principal(db)).subject

    async def agent_names(caller: WebCaller) -> dict[uuid.UUID, str]:
        tenant_id = caller.person.tenant_id
        found = runtime.anthropic or (runtime.turns.deps.anthropic if runtime.turns else None)
        if found is None:
            return {}
        return {
            derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=a.id): str(
                a.metadata.get(MA_METADATA_KEY_NAME) or a.name
            )
            for a in await runtime.agents.agents(found, tenant_id, records=runtime.sessionmaker)
        }

    def ref(names: dict[uuid.UUID, str], agent_id: uuid.UUID) -> AgentRef:
        return AgentRef(id=str(agent_id), name=names.get(agent_id, REMOVED_AGENT))

    @router.get("")
    async def read(caller: Caller) -> ProfileOut:  # pyright: ignore[reportUnusedFunction]
        person = caller.person
        names = await agent_names(caller)
        found = runtime.anthropic or (runtime.turns.deps.anthropic if runtime.turns else None)
        async with runtime.sessionmaker() as db:
            subject = await acting(db, caller)
            memory = (
                await profile.list_personal_memory(
                    db,
                    found,
                    subject=subject,
                    tenant_id=person.tenant_id,
                    account_id=person.account_id,
                )
                if found is not None
                else []
            )
            connections = await profile.list_connections(
                db, subject=subject, tenant_id=person.tenant_id, account_id=person.account_id
            )
            keys = await coding_keys.list_my_coding_keys(
                db, tenant_id=person.tenant_id, account_id=person.account_id, now=runtime.now()
            )
            principals = [
                p
                for p in await identity_store.list_platform_principals_for_account(
                    db, account_id=person.account_id
                )
                if p.tenant_id == person.tenant_id
            ]
            chat_accounts: list[ChatAccountOut] = []
            for p in principals:
                names_here = await platform_names.get_user_names(
                    db, tenant_id=person.tenant_id, platform=p.platform, user_ids={p.external_id}
                )
                known = names_here.get(p.external_id)
                chat_accounts.append(
                    ChatAccountOut(platform=p.platform, name=known.label if known else None)
                )
        return ProfileOut(
            name=person.display_name,
            memory=[MemoryOut(agent=ref(names, m.agent_id), files=list(m.paths)) for m in memory],
            connections=[
                ConnectionOut(
                    kind=c.kind,
                    label=c.label,
                    agent=ref(names, c.agent_id) if c.agent_id is not None else None,
                    key=c.key,
                )
                for c in connections
            ],
            sign_ins=[
                SignInOut(id=str(i.id), provider=i.provider, label=i.label)
                for i in caller.identities
            ],
            chat_accounts=chat_accounts,
            keys=[
                KeyOut(
                    id=str(k.jti),
                    agent=ref(names, uuid.UUID(k.agent_id)) if _is_uuid(k.agent_id) else None,
                    created_at=k.created_at.isoformat(),
                    expires_at=k.expires_at.isoformat() if k.expires_at else None,
                    bound=k.bound,
                    client=k.client,
                )
                for k in keys
            ],
        )

    @router.post("/memory/{agent_id}/forget")
    async def forget(agent_id: str, caller: Caller) -> ForgetOut:  # pyright: ignore[reportUnusedFunction]
        person = caller.person
        async with runtime.sessionmaker() as db, db.begin():
            try:
                removed = await profile.forget_personal_memory(
                    db,
                    client(),
                    subject=await acting(db, caller),
                    tenant_id=person.tenant_id,
                    account_id=person.account_id,
                    agent_id=_uuid(agent_id),
                )
            except profile.ProfileRefused as err:
                raise HTTPException(status_code=404, detail=str(err)) from err
            await _record_profile(db, caller, "Forgot personal memory", runtime=runtime)
        return ForgetOut(removed=removed)

    @router.post("/connections/disconnect")
    async def disconnect(body: DisconnectBody, caller: Caller) -> dict[str, bool]:  # pyright: ignore[reportUnusedFunction]
        person = caller.person
        if body.kind == "mcp":
            if body.agent_id is None or not body.key:
                raise HTTPException(status_code=422, detail=GONE)
            async with runtime.sessionmaker() as db:
                subject = await acting(db, caller)
            gone = await profile.disconnect_mcp_sign_in(
                client(),
                sessionmaker=runtime.sessionmaker,
                subject=subject,
                tenant_id=person.tenant_id,
                account_id=person.account_id,
                agent_id=_uuid(body.agent_id),
                server_url=body.key,
            )
        else:
            async with runtime.sessionmaker() as db, db.begin():
                gone = (
                    await profile.disconnect_token(
                        db,
                        subject=await acting(db, caller),
                        tenant_id=person.tenant_id,
                        account_id=person.account_id,
                        kind=body.kind,
                    )
                    > 0
                )
        if not gone:
            raise HTTPException(status_code=404, detail=GONE)
        async with runtime.sessionmaker() as db, db.begin():
            await _record_profile(db, caller, "Disconnected an account", runtime=runtime)
        return {"ok": True}

    @router.delete("/sign-ins/{identity_id}")
    async def unlink(identity_id: str, caller: Caller) -> dict[str, bool]:  # pyright: ignore[reportUnusedFunction]
        async with runtime.sessionmaker() as db, db.begin():
            try:
                done = await profile.unlink_web_sign_in(
                    db,
                    subject=await acting(db, caller),
                    tenant_id=caller.person.tenant_id,
                    person_id=caller.person.id,
                    identity_id=_uuid(identity_id),
                )
            except profile.ProfileRefused as err:
                raise HTTPException(status_code=409, detail=str(err)) from err
            if not done:
                raise HTTPException(status_code=404, detail=GONE)
            await _record_profile(db, caller, "Removed a sign-in", runtime=runtime)
        return {"ok": True}

    @router.delete("/keys/{key_id}")
    async def revoke(key_id: str, caller: Caller) -> dict[str, bool]:  # pyright: ignore[reportUnusedFunction]
        async with runtime.sessionmaker() as db, db.begin():
            done = await coding_keys.revoke_my_coding_key(
                db,
                jti=_uuid(key_id),
                tenant_id=caller.person.tenant_id,
                account_id=caller.person.account_id,
                now=runtime.now(),
            )
            if not done:
                raise HTTPException(status_code=404, detail=GONE)
            await _record_profile(db, caller, "Revoked a coding key", runtime=runtime)
        return {"ok": True}

    @router.get("/delete")
    async def delete_preview(caller: Caller) -> DeletePreviewOut:  # pyright: ignore[reportUnusedFunction]
        person = caller.person
        account_id = person.account_id
        async with runtime.sessionmaker() as db:
            ids = await web_sessions.list_session_people(db, session_id=caller.session.id)
            people = await web_people.get_people(db, person_ids=ids)
            standings = await chat_standings(db, people)
            people = [p for p in people if not has_left(standings, p)]
            platforms = await tenants.list_platforms(
                db, {person.tenant_id, *(p.tenant_id for p in people)}
            )

        platform = platforms.get(person.tenant_id)
        if platform is None:
            raise HTTPException(status_code=404, detail=GONE)
        place_label = _place_label(platform)
        workspace_name = person.workspace_name.strip()
        key = _place_name_key(person.workspace_name)
        repeated = any(
            p.tenant_id != person.tenant_id
            and (other := platforms.get(p.tenant_id)) is not None
            and _place_label(other) == place_label
            and _place_name_key(p.workspace_name) == key
            for p in people
        )
        reference = f"#{person.tenant_id.hex[:8]}"
        if not key:
            workspace_name = reference
        elif repeated:
            workspace_name = f"{workspace_name} {reference}"

        preview = await collect_purge_preview(sm=runtime.sessionmaker, account_id=account_id)
        providers = await account_other_providers(runtime.sessionmaker, account_id=account_id)
        try:
            scope = await deletion_scope(
                runtime.sessionmaker,
                account_id=account_id,
                doors=runtime.settings.mcp_identity.doors,
                display_name="Daimon",
                providers=providers,
            )
        except StoreError as error:
            raise HTTPException(status_code=503, detail=str(error)) from error
        return DeletePreviewOut(
            enabled=runtime.settings.privacy.delete_enabled,
            scope=list(scope),
            held=held_lines(preview),
            kept=_kept(preview),
            account_id=account_id,
            workspace_name=workspace_name,
            place_label=place_label,
            display_name=person.display_name,
        )

    @router.post("/delete")
    async def delete(body: DeleteBody, caller: Caller, response: Response) -> DeleteReceiptOut:  # pyright: ignore[reportUnusedFunction]
        if not runtime.settings.privacy.delete_enabled:
            raise HTTPException(status_code=403, detail=DELETE_OFF)
        if body.account_id != caller.person.account_id:
            raise HTTPException(
                status_code=403,
                detail=GONE,
                headers={"X-Daimon-Error": "stale_delete_preview"},
            )
        if body.confirm.strip().casefold() != caller.person.display_name.strip().casefold():
            raise HTTPException(status_code=422, detail=NAME_MISMATCH)
        async with runtime.sessionmaker() as db:
            subject = await acting(db, caller)
        if subject.via_agent_key:
            raise HTTPException(status_code=403, detail=GONE)
        try:
            result = await purge_account(
                sm=runtime.sessionmaker,
                account_id=body.account_id,
                doors=runtime.settings.mcp_identity.doors,
                confirmation=WebConfirmation(
                    web_session=caller.session,
                    person=caller.person,
                    session_ttl=ttl_of(runtime),
                ),
                anthropic=runtime.anthropic,
                legacy_anthropic=runtime.legacy_anthropic,
                openai_project=runtime.settings.channel_openai_project,
            )
        except StalePurgeConfirmation as error:
            raise HTTPException(
                status_code=403,
                detail=GONE,
                headers={"X-Daimon-Error": "stale_delete_confirmation"},
            ) from error
        except AccountPurgeUncertain as error:
            raise HTTPException(
                status_code=503,
                detail=str(error),
                headers={"X-Daimon-Error": "delete_commit_uncertain"},
            ) from error
        except (ErasureRecordingFailed, AccountPurgeFailed) as error:
            raise HTTPException(status_code=503, detail=str(error)) from error
        clear_cookie(response, runtime.web, name=session_cookie_name(runtime.web))
        return DeleteReceiptOut(ok=True, receiver_cleanup_queued=result.receiver_cleanup_queued)

    return router
