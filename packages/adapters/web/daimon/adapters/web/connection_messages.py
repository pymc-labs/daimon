"""`/api/integrations/connections/messages`: which private messages about connections a person
gets, and for an admin who gets the ones admins pick. The rules are `core.connections.messages`."""

from __future__ import annotations

import uuid
from typing import Annotated

from daimon.adapters.web.caller import WebCaller
from daimon.adapters.web.connections import Manager, User
from daimon.adapters.web.runtime import WebRuntime
from daimon.core.connections import messages
from daimon.core.connections.model import ADMIN_ONLY, Actor, Done, Person, Refused
from daimon.core.panel_audit import record_panel_write
from daimon.core.stores import tenants as tenants_store
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

_SHOWN = 20


class Mine(BaseModel):
    kind: messages.Kind
    label: str
    on: bool
    shown: bool


class Chip(BaseModel):
    id: uuid.UUID
    name: str
    off: bool


class WhoGets(BaseModel):
    kind: messages.AdminKind
    label: str
    people: list[Chip]


class Settings(BaseModel):
    available: bool
    mine: list[Mine]
    who: list[WhoGets] | None


class Switch(BaseModel):
    on: bool


class Admin(BaseModel):
    id: uuid.UUID
    name: str


def connection_messages_router(runtime: WebRuntime) -> APIRouter:
    """Included before the connection routes: `/messages` is not a connection's id."""
    router = APIRouter(prefix="/api/integrations/connections/messages")

    async def actor_of(caller: WebCaller) -> Actor:
        async with runtime.sessionmaker() as db:
            tenant = await tenants_store.get_tenant(db, caller.person.tenant_id)
            principal = await caller.principal(db)
        person = Person(
            tenant_id=caller.person.tenant_id,
            account_id=caller.person.account_id,
            platform=principal.platform,
            platform_user_id=principal.external_id,
            workspace_id=tenant.external_id if tenant is not None else None,
        )
        return Actor(person, admin="integrations.manage" in caller.capabilities)

    async def shown(actor: Actor) -> Settings:
        async with runtime.sessionmaker() as db:
            found = await messages.overview(db, actor)
        if found is None:
            return Settings(available=False, mine=[], who=None)
        return Settings(
            available=True,
            mine=[Mine(kind=m.kind, label=m.label, on=m.on, shown=m.shown) for m in found.mine],
            who=None
            if found.who is None
            else [
                WhoGets(
                    kind=r.kind,
                    label=r.label,
                    people=[Chip(id=p.account_id, name=p.name, off=p.off) for p in r.people],
                )
                for r in found.who
            ],
        )

    async def settle(actor: Actor, action: str, outcome: Done | Refused) -> Settings:
        """Record the write, answer a refusal as its status, else show what is now so."""
        refused = isinstance(outcome, Refused)
        await record_panel_write(
            runtime.sessionmaker,
            tenant_id=actor.person.tenant_id,
            platform=actor.person.platform,
            platform_user_id=actor.person.platform_user_id,
            op="connection_change",
            outcome="denied" if refused else "allowed",
            reason=f"{action}:{'refused' if refused else 'done'}",
        )
        if isinstance(outcome, Refused):
            raise HTTPException(
                status_code=403 if outcome.text == ADMIN_ONLY else 422, detail=outcome.text
            )
        return await shown(actor)

    @router.get("")
    async def mine(caller: User) -> Settings:  # pyright: ignore[reportUnusedFunction]
        return await shown(await actor_of(caller))

    @router.put("/{kind}")
    async def switch(kind: messages.Kind, body: Switch, caller: User) -> Settings:  # pyright: ignore[reportUnusedFunction]
        actor = await actor_of(caller)
        async with runtime.sessionmaker.begin() as db:
            done = await messages.turn(db, actor, kind, on=body.on)
        return await settle(actor, f"messages_{'on' if body.on else 'off'}", done)

    @router.get("/{kind}/admins")
    async def admins(  # pyright: ignore[reportUnusedFunction]
        kind: messages.AdminKind, caller: Manager, q: Annotated[str, Query(max_length=100)] = ""
    ) -> list[Admin]:
        actor = await actor_of(caller)
        async with runtime.sessionmaker() as db:
            found = await messages.addable(db, actor, kind, query=q, limit=_SHOWN)
        return [Admin(id=a, name=n) for a, n in found]

    @router.put("/{kind}/people/{account_id}")
    async def pick(  # pyright: ignore[reportUnusedFunction]
        kind: messages.AdminKind, account_id: uuid.UUID, caller: Manager
    ) -> Settings:
        actor = await actor_of(caller)
        async with runtime.sessionmaker.begin() as db:
            done = await messages.pick(db, runtime.settings, actor, kind, account_id)
        return await settle(actor, "messages_pick", done)

    @router.delete("/{kind}/people/{account_id}")
    async def drop(  # pyright: ignore[reportUnusedFunction]
        kind: messages.AdminKind, account_id: uuid.UUID, caller: Manager
    ) -> Settings:
        actor = await actor_of(caller)
        async with runtime.sessionmaker.begin() as db:
            done = await messages.drop(db, actor, kind, account_id)
        return await settle(actor, "messages_drop", done)

    return router
